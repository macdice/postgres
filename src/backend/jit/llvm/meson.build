# Copyright (c) 2022-2026, PostgreSQL Global Development Group

if not llvm.found()
  subdir_done()
endif

# Build LLVM JIT backend module

llvmjit_sources = []

# Infrastructure
llvmjit_sources += files(
  'llvmjit.c',
  'llvmjit_error.cpp',
  'llvmjit_inline.cpp',
  'llvmjit_wrap.cpp',
  'SectionMemoryManager.cpp',
)

# Code generation
llvmjit_sources += files(
  'llvmjit_deform.c',
  'llvmjit_expr.c',
)

llvmjit_link_args = []

if host_system == 'windows'
  llvmjit_sources += rc_lib_gen.process(win32ver_rc, extra_args: [
    '--NAME', 'llvmjit',
    '--FILEDESC', 'llvmjit - JIT using LLVM',])
  if cc.get_id() != 'msvc'
    # LLVM built with MinGW doesn't use dllimport, because it assumes
    # --enable-auto-import.  We disable it in general so we get VS visibility
    # rules.  Enable it just for this library.
    llvmjit_link_args += '-Wl,--enable-auto-import'
  endif
endif

llvmjit = shared_module('llvmjit',
  llvmjit_sources,
  kwargs: pg_mod_args + {
    'dependencies': pg_mod_args['dependencies'] + [llvm],
    'link_args': llvmjit_link_args,
    'cpp_args': pg_mod_args['cpp_args'] + llvm.get_variable(configtool: 'cxxflags').split() + cxxflags_no_shadow,
  }
)

backend_targets += llvmjit


# Define a few bits and pieces used here and elsewhere to generate bitcode

llvm_irgen_args = [
  '-c', '-o', '@OUTPUT@', '@INPUT@',
  '-flto=thin', '-emit-llvm',
  '-MD', '-MQ', '@OUTPUT@', '-MF', '@DEPFILE@',
  '-O2',
  '-Wno-ignored-attributes',
  '-Wno-empty-body',
]

if ccache.found()
  llvm_irgen_command = ccache
  llvm_irgen_args = [clang.full_path()] + llvm_irgen_args
else
  llvm_irgen_command = clang
endif


# XXX: Need to determine proper version of the function cflags for clang
bitcode_cflags = ['-fno-strict-aliasing', '-fwrapv']

# clang is invoked via its gcc-compatible driver, which would interpret
# MSVC-style options like "/DWIN32" as input file names.  When the main
# compiler uses MSVC syntax, translate the preprocessor options and drop any
# other MSVC-only options.
foreach flag : get_option('c_args') + cppflags
  if cc.get_argument_syntax() == 'msvc' and flag.startswith('/')
    if flag.startswith('/D') or flag.startswith('/U') or flag.startswith('/I')
      bitcode_cflags += '-' + flag.substring(1)
    endif
  else
    bitcode_cflags += flag
  endif
endforeach

# XXX: Worth improving on the logic to find directories here
bitcode_cflags += '-I@BUILD_ROOT@/src/include'
bitcode_cflags += '-I@BUILD_ROOT@/src/backend/utils/misc'
# Same source include directories as the rest of the build, which includes
# platform specific ones like src/include/port/win32.
foreach incdir : postgres_inc_d
  if fs.is_absolute(incdir)
    bitcode_cflags += '-I' + incdir
  else
    bitcode_cflags += '-I@SOURCE_ROOT@/' + incdir
  endif
endforeach


# Note this is intentionally not installed to bitcodedir, as it's not for
# inlining
llvmjit_types = custom_target('llvmjit_types.bc',
  command: [llvm_irgen_command] + llvm_irgen_args + bitcode_cflags,
  input: 'llvmjit_types.c',
  output: 'llvmjit_types.bc',
  depends: [postgres],
  install: true,
  install_dir: dir_lib_pkg,
  depfile: '@BASENAME@.c.bc.d',
)
backend_targets += llvmjit_types
