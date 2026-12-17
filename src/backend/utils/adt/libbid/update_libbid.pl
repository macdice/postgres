#!/usr/bin/perl
#----------------------------------------------------------------------
#
# update_libbid.pl
#    Import the parts of the Intel Decimal Floating-Point Math Library
#    that PostgreSQL needs.
#
# Usage: update_libbid.pl [--sha256=HEX] path/to/IntelRDFPMathLibXXX.tar.gz
#
# The tarball must match the pinned SHA-256 checksum below, unless a new one
# is given with --sha256 (when moving to a new release, update the pinned
# value too).  This script then:
#
#  1. compiles every BID source file in the release, and our shim
#     pg_libbid.c, with the configuration in pg_libbid_config.h;
#  2. starting from the library symbols that the shim uses, follows symbol
#     references (with nm) to find the source files needed, and then follows
#     #include directives to find the headers needed;
#  3. replaces the contents of intel/ with exactly those files, unmodified,
#     plus Intel's license;
#  4. regenerates pg_libbid_names.h (a prefix for every external symbol),
#     the wrapper files that compile Intel's sources with our configuration,
#     MANIFEST, meson.build and Makefile;
#  5. checks that the result links without unresolved library symbols.
#
# It needs a C compiler (CC, default cc), nm and tar, and is meant to be run
# by a developer on a Unix-like system.  The output doesn't depend on the
# compiler, apart from the list of system functions reported at the end.
#
# Portions Copyright (c) 1996-2026, PostgreSQL Global Development Group
#
# src/backend/utils/adt/libbid/update_libbid.pl
#
#----------------------------------------------------------------------

use strict;
use warnings FATAL => 'all';

use Cwd qw(abs_path);
use Digest::SHA;
use File::Basename qw(basename dirname);
use File::Copy qw(copy);
use File::Path qw(make_path remove_tree);
use File::Temp qw(tempdir);
use Getopt::Long;

# The release we are synced with.  See README.
my $RELEASE = 'IntelRDFPMathLib20U5.tar.gz';
my $RELEASE_SHA256 =
  '85dafd70f0fe2a8da218ade4233fca9d3228b0b04cd6d8527f7499926be01037';
my $RELEASE_URL = 'https://www.netlib.org/misc/intel/';

my $sha256_override;
GetOptions('sha256=s' => \$sha256_override) or usage();
usage() unless @ARGV == 1;
my $tarball = abs_path($ARGV[0]) or die "tarball not found: $ARGV[0]\n";
my $expected = $sha256_override // $RELEASE_SHA256;

my $cc = $ENV{CC} // 'cc';
my $nm = $ENV{NM} // 'nm';
my $here = dirname(abs_path($0));
my $intel_dir = "$here/intel";

# 0. Verify the tarball.
my $actual = Digest::SHA->new(256)->addfile($tarball, 'b')->hexdigest;
die "SHA-256 of $tarball is $actual, expected $expected\n"
  unless $actual eq $expected;

my $tmp = tempdir('libbid-XXXXXX', TMPDIR => 1, CLEANUP => 1);
run('tar', '-xzf', $tarball, '-C', "$tmp/");
my @libdirs = glob("$tmp/*/LIBRARY/src");
die "expected exactly one */LIBRARY/src in the tarball\n" unless @libdirs == 1;
my $srcdir = $libdirs[0];
my ($licence) = glob("$tmp/*/eula.txt");
die "license file eula.txt not found\n" unless defined $licence;

# 1. Compile everything in analysis mode.  The wrappers include our
# configuration first, just as in the real build; the shim includes
# "intel/...", so make that name point at the release's sources.
my $objdir = "$tmp/obj";
make_path("$objdir/cfg");
symlink($srcdir, "$objdir/cfg/intel") or die "symlink: $!\n";
copy("$here/pg_libbid_config.h", "$objdir/cfg/") or die "copy: $!\n";
copy("$here/pg_libbid.h", "$objdir/cfg/") or die "copy: $!\n";
# (Copy the shim too: compiled in place, its #include "intel/..." would find
# the previously vendored files first.)
copy("$here/pg_libbid.c", "$objdir/cfg/") or die "copy: $!\n";

my @candidates = map { basename($_, '.c') } sort glob("$srcdir/bid*.c");
die "no bid*.c files found in $srcdir\n" unless @candidates;

my (%defines, %undefs, %provider);
foreach my $unit (@candidates, 'pg_libbid')
{
	my $wrapper = "$objdir/cfg/wrap_$unit.c";
	write_file($wrapper,
		$unit eq 'pg_libbid'
		? "#include \"pg_libbid.c\"\n"
		: "#include \"pg_libbid_config.h\"\n#include \"intel/$unit.c\"\n");
	run($cc, '-c', '-O0', '-w', '-DPG_LIBBID_ANALYSIS', "-I$objdir/cfg",
		'-o', "$objdir/$unit.o", $wrapper);
	foreach my $line (capture($nm, '-P', "$objdir/$unit.o"))
	{
		my ($sym, $type) = split ' ', $line;
		next unless defined $type;
		$sym =~ s/^_// if $^O eq 'darwin';
		if ($type eq 'U')
		{
			$undefs{$unit}{$sym} = 1;
		}
		elsif ($type =~ /^[TDRBCVWS]$/)
		{
			$defines{$unit}{$sym} = 1;
			next if $unit eq 'pg_libbid';
			die "$sym is defined in both $provider{$sym} and $unit\n"
			  if exists $provider{$sym} && $type ne 'C';
			$provider{$sym} //= $unit;
		}
	}
}

# 2. Find the closure, starting from the shim's references.
my %needed;
my @queue = ('pg_libbid');
my %system_syms;
while (my $unit = shift @queue)
{
	foreach my $sym (sort keys %{ $undefs{$unit} })
	{
		if (my $p = $provider{$sym})
		{
			next if $needed{$p}++;
			push @queue, $p;
		}
		else
		{
			$system_syms{$sym} = 1;
		}
	}
}
my @sources = sort keys %needed;

my %headers;
my @hqueue = map { "$_.c" } @sources;
my %seen;
while (my $file = shift @hqueue)
{
	next if $seen{$file}++;
	open(my $fh, '<', "$srcdir/$file") or die "$srcdir/$file: $!\n";
	while (<$fh>)
	{
		next unless /^\s*#\s*include\s+"([^"]+)"/;
		my $inc = $1;
		next unless -f "$srcdir/$inc";
		$headers{$inc} = 1 if $inc =~ /\.h$/;
		push @hqueue, $inc;
	}
	close $fh;
}
my @headers = sort keys %headers;

# 3. Replace intel/ with the needed files.
remove_tree($intel_dir);
make_path($intel_dir);
foreach my $f ((map { "$_.c" } @sources), @headers)
{
	copy("$srcdir/$f", "$intel_dir/$f") or die "copy $f: $!\n";
}
copy($licence, "$intel_dir/LICENSE") or die "copy license: $!\n";

# 4. Generate the derived files.
my $generated = "Generated by update_libbid.pl from $RELEASE; do not edit.";

my @extern_syms = sort map { keys %{ $defines{$_} } } @sources;
my $names = "/*\n * pg_libbid_names.h\n *\t$generated\n *\n"
  . " * Prefix every external symbol of the vendored library.\n */\n";
$names .= "#define $_ pg_libbid_$_\n" foreach @extern_syms;
write_file("$here/pg_libbid_names.h", $names);

unlink glob("$here/wrap_*.c");
foreach my $unit (@sources)
{
	write_file("$here/wrap_$unit.c",
		    "/* $generated */\n"
		  . "#include \"pg_libbid_config.h\"\n"
		  . "#include \"intel/$unit.c\"\n");
}
my @objects = ('pg_libbid', map { "wrap_$_" } @sources);

write_file("$here/MANIFEST",
	"# $generated\n"
	  . "release: $RELEASE\n"
	  . "sha256: $actual\n"
	  . "source: $RELEASE_URL\n"
	  . "files:\n"
	  . join('', map { "  intel/$_\n" } ((map { "$_.c" } @sources), @headers, 'LICENSE')));

write_file("$here/meson.build",
	"# Copyright (c) 2026, PostgreSQL Global Development Group\n"
	  . "# $generated\n\n"
	  . "libbid_sources = files(\n"
	  . join('', map { "  '$_.c',\n" } @objects)
	  . ")\n");

write_file("$here/Makefile",
	"#-------------------------------------------------------------------------\n"
	  . "#\n# Makefile for src/backend/utils/adt/libbid\n#\n# $generated\n#\n"
	  . "#-------------------------------------------------------------------------\n\n"
	  . "subdir = src/backend/utils/adt/libbid\n"
	  . "top_builddir = ../../../../..\n"
	  . "include \$(top_builddir)/src/Makefile.global\n\n"
	  . "override CPPFLAGS := -I\$(srcdir) \$(CPPFLAGS)\n\n"
	  . "OBJS = \\\n"
	  . join(" \\\n", map { "\t$_.o" } @objects) . "\n\n"
	  . "include \$(top_srcdir)/src/backend/common.mk\n");

# 5. Check that the vendored files are complete: compile them as the build
# will (minus pg_config.h), and link with a main() that calls the shim.
my $chk = "$tmp/check";
make_path($chk);
write_file("$chk/pg_config.h", "/* stand-in for the check */\n");
my @objs;
foreach my $unit (@objects)
{
	run($cc, '-c', '-O0', '-w', "-I$chk", "-I$here", '-o', "$chk/$unit.o",
		"$here/$unit.c");
	push @objs, "$chk/$unit.o";
}
write_file("$chk/main.c",
	"#include <stdint.h>\n#include \"pg_libbid.h\"\n"
	  . "int main(void) { unsigned int f = 0;\n"
	  . "  return pg_bid64_add(0x31c0000000000001, 0x31c0000000000001, &f)"
	  . " != 0x31c0000000000002; }\n");
run($cc, "-I$chk", "-I$here", '-o', "$chk/main", "$chk/main.c", @objs, '-lm');
run("$chk/main");

printf "Vendored %d source files and %d headers from %s.\n",
  scalar(@sources), scalar(@headers), $RELEASE;
print "System functions used: ", join(' ', sort keys %system_syms), "\n";
print "Now review the changes, and update the release named in README.\n";

exit 0;

sub usage
{
	die "Usage: $0 [--sha256=HEX] path/to/IntelRDFPMathLibXXX.tar.gz\n";
}

sub run
{
	system(@_) == 0 or die "command failed: @_\n";
}

sub capture
{
	open(my $fh, '-|', @_) or die "could not run @_: $!\n";
	my @lines = <$fh>;
	close $fh or die "command failed: @_\n";
	return @lines;
}

sub write_file
{
	my ($path, $content) = @_;
	open(my $fh, '>', $path) or die "$path: $!\n";
	print $fh $content;
	close $fh or die "$path: $!\n";
}
