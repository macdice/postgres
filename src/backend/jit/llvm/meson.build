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
llvmjit_cpp_args = []
llvmjit_override_options = []

if host_system == 'windows'
  llvmjit_sources += rc_lib_gen.process(win32ver_rc, extra_args: [
    '--NAME', 'llvmjit',
    '--FILEDESC', 'llvmjit - JIT using LLVM',])
  if cc.get_id() != 'msvc'
    # LLVM built with MinGW doesn't use dllimport, because it assumes
    # --enable-auto-import.  We disable it in general so we get VS visibility
    # rules.  Enable it just for this library.
    llvmjit_link_args += '-Wl,--enable-auto-import'
  else
    # windows.h, which postgres.h includes, defines min() and max() macros
    # that break C++ code, including LLVM's headers.
    llvmjit_cpp_args += '-DNOMINMAX'

    # The official LLVM releases for Windows are built with the static CRT
    # (/MT), and LLVMSupport may replace the CRT's malloc() (see below),
    # which only works with the static CRT.  The runtime library also has
    # to match when linking C++ code, so build llvmjit.dll with the same CRT,
    # independent of the rest of postgres.  That's OK, as no CRT objects
    # (FILE *, malloc()ed memory, errno) are passed between llvmjit.dll and
    # postgres.exe.  The release build of the CRT also means
    # _ITERATOR_DEBUG_LEVEL is 0, as in LLVM, even in debug builds.
    #
    # llvm-config can't tell us which CRT LLVM was built with, but
    # LLVMConfig.cmake can.
    llvm_cmake_dir = llvm.get_variable(configtool: 'libdir') / 'cmake' / 'llvm'
    llvm_cmake_config = llvm_cmake_dir / 'LLVMConfig.cmake'
    if fs.is_file(llvm_cmake_config)
      llvm_cmake_config_contents = fs.read(llvm_cmake_config)
      if llvm_cmake_config_contents.contains('set(CMAKE_MSVC_RUNTIME_LIBRARY MultiThreaded)')
        llvmjit_override_options += 'b_vscrt=mt'
      elif llvm_cmake_config_contents.contains('set(CMAKE_MSVC_RUNTIME_LIBRARY MultiThreadedDLL)')
        llvmjit_override_options += 'b_vscrt=md'
      endif
    endif

    # If LLVM was built with LLVM_INTEGRATED_CRT_ALLOC, LLVMSupport contains
    # a malloc() replacement, and LLVM's exported link interface uses
    # -INCLUDE:malloc to make sure that all of the malloc() family is taken
    # from it rather than from the CRT.  Do the same.
    llvm_cmake_exports = llvm_cmake_dir / 'LLVMExports.cmake'
    if fs.is_file(llvm_cmake_exports) and fs.read(llvm_cmake_exports).contains('-INCLUDE:malloc')
      llvmjit_link_args += '/INCLUDE:malloc'
    endif
  endif
endif

llvm_cxxflags = []
foreach flag : llvm.get_variable(configtool: 'cxxflags').split()
  # llvm-config's flags include the C++ standard LLVM was built with
  # (e.g. -std:c++17).  With MSVC that's not good enough, as postgres'
  # headers use designated initializers, which MSVC only accepts in C++20
  # mode (gcc and clang accept them in older modes too).  LLVM's headers
  # only need a minimum version, so use C++20 instead.  Without any option,
  # MSVC would default to C++14, which is too old for LLVM.
  if cc.get_id() == 'msvc' and (flag.startswith('-std:') or flag.startswith('/std:'))
    llvm_cxxflags += '/std:c++20'
    continue
  endif
  llvm_cxxflags += flag
endforeach

llvmjit = shared_module('llvmjit',
  llvmjit_sources,
  kwargs: pg_mod_args + {
    'dependencies': pg_mod_args['dependencies'] + [llvm],
    'link_args': llvmjit_link_args,
    'cpp_args': pg_mod_args['cpp_args'] + llvm_cxxflags + cxxflags_no_shadow + llvmjit_cpp_args,
    'override_options': llvmjit_override_options,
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
