/*
 * A small header than can be included by backported LLVM code or PostgreSQL
 * code, to control conditional compilation.
 */
#ifndef LLVMJIT_BACKPORT_H
#define LLVMJIT_BACKPORT_H

#include <llvm/Config/llvm-config.h>

/*
 * Pre-LLVM 22 RuntimeDyld can produce code that crashes on large memory ARM
 * systems, because llvm::SectionMemoryManager allocates multiple pieces of
 * memory that can be placed too far apart for the generated code.  See
 * src/backend/jit/llvm/SectionMemoryManager.cpp for the patched replacement
 * class llvm::backport::SectionMemoryManager that we use as a workaround.
 * This header controls whether we use it.
 */
#if defined(__aarch64__) && LLVM_VERSION_MAJOR < 22
#define USE_LLVM_BACKPORT_SECTION_MEMORY_MANAGER
#endif

/*
 * On Windows, RuntimeDyld resolves the IMAGE_REL_AMD64_ADDR32NB relocations
 * in the unwind tables (.pdata/.xdata) relative to the lowest section
 * address, so all sections of an object need to be within 4GB of each
 * other.  Use the same reserving memory manager as above for LLVM < 22, and
 * a Windows-specific object linking layer (see llvmjit_wrap.cpp).
 */
#if defined(_WIN32)
#define USE_LLVM_WINDOWS_OBJECT_LAYER
#if LLVM_VERSION_MAJOR < 22 && !defined(USE_LLVM_BACKPORT_SECTION_MEMORY_MANAGER)
#define USE_LLVM_BACKPORT_SECTION_MEMORY_MANAGER
#endif
#endif

#endif
