/*-------------------------------------------------------------------------
 *
 * llvmjit_wrap.cpp
 *	  Parts of the LLVM interface not (yet) exposed to C.
 *
 * Copyright (c) 2016-2026, PostgreSQL Global Development Group
 *
 * IDENTIFICATION
 *	  src/backend/lib/llvm/llvmjit_wrap.cpp
 *
 *-------------------------------------------------------------------------
 */

extern "C"
{
#include "postgres.h"
}

#ifdef kill
#undef kill
#endif

#include <llvm-c/Core.h>
#include <llvm/IR/Function.h>

#include "jit/llvmjit.h"
#include "jit/llvmjit_backport.h"

#if defined(USE_LLVM_BACKPORT_SECTION_MEMORY_MANAGER) || defined(USE_LLVM_WINDOWS_OBJECT_LAYER)
#include <llvm/ExecutionEngine/Orc/RTDyldObjectLinkingLayer.h>
#include <llvm/ExecutionEngine/SectionMemoryManager.h>
#include "jit/SectionMemoryManager.h"
#include <llvm/Support/CBindingWrapping.h>
#endif

#ifdef USE_LLVM_WINDOWS_OBJECT_LAYER
#include <vector>
#endif


/*
 * C-API extensions.
 */

LLVMTypeRef
LLVMGetFunctionReturnType(LLVMValueRef r)
{
	return llvm::wrap(llvm::unwrap<llvm::Function>(r)->getReturnType());
}

LLVMTypeRef
LLVMGetFunctionType(LLVMValueRef r)
{
	return llvm::wrap(llvm::unwrap<llvm::Function>(r)->getFunctionType());
}

#if defined(USE_LLVM_BACKPORT_SECTION_MEMORY_MANAGER) || defined(USE_LLVM_WINDOWS_OBJECT_LAYER)
DEFINE_SIMPLE_CONVERSION_FUNCTIONS(llvm::orc::ExecutionSession, LLVMOrcExecutionSessionRef)
DEFINE_SIMPLE_CONVERSION_FUNCTIONS(llvm::orc::ObjectLayer, LLVMOrcObjectLayerRef);
#endif

#ifdef USE_LLVM_BACKPORT_SECTION_MEMORY_MANAGER

LLVMOrcObjectLayerRef
LLVMOrcCreateRTDyldObjectLinkingLayerWithSafeSectionMemoryManager(LLVMOrcExecutionSessionRef ES)
{
#if LLVM_VERSION_MAJOR >= 21
	return wrap(new llvm::orc::RTDyldObjectLinkingLayer(
		*unwrap(ES), [](const llvm::MemoryBuffer&) {
			return std::make_unique<llvm::backport::SectionMemoryManager>(nullptr, true);
		}));
#else
	return wrap(new llvm::orc::RTDyldObjectLinkingLayer(
		*unwrap(ES), [] { return std::make_unique<llvm::backport::SectionMemoryManager>(nullptr, true); }));
#endif
}
#endif

#ifdef USE_LLVM_WINDOWS_OBJECT_LAYER

#ifdef USE_LLVM_BACKPORT_SECTION_MEMORY_MANAGER
typedef llvm::backport::SectionMemoryManager PGBaseSectionMemoryManager;
#else
typedef llvm::SectionMemoryManager PGBaseSectionMemoryManager;
#endif

#if defined(_M_X64) || defined(__x86_64__)
/*
 * Memory manager that registers the unwind information of JITed code with
 * Windows.
 *
 * On Windows x64, stack unwinding (as done by MSVC's longjmp(), by debuggers
 * and by crash dump generation) needs every non-leaf function to have a
 * RUNTIME_FUNCTION entry.  For JITed code those live in the object's .pdata
 * section, which RuntimeDyld hands to registerEHFrames().  The default
 * implementation passes it to __register_frame(), if that can be found in
 * the process, which expects DWARF .eh_frame data and would misinterpret
 * .pdata.  Register it with RtlAddFunctionTable() instead.
 *
 * The RVAs in .pdata are relative to a fake image base that RuntimeDyld
 * computes as the lowest load address of any section of the object.  As we
 * allocate all sections of the object, we can compute the same value.  One
 * memory manager is created per object, see
 * LLVMOrcCreateRTDyldObjectLinkingLayerForWindows().
 */
class PGWindowsSectionMemoryManager : public PGBaseSectionMemoryManager
{
public:
#if defined(USE_LLVM_BACKPORT_SECTION_MEMORY_MANAGER) || LLVM_VERSION_MAJOR >= 22
	PGWindowsSectionMemoryManager() : PGBaseSectionMemoryManager(nullptr, true) {}
#else
	PGWindowsSectionMemoryManager() : PGBaseSectionMemoryManager(nullptr) {}
#endif

	~PGWindowsSectionMemoryManager() override
	{
		/* must happen before the base class releases the memory */
		deregisterEHFrames();
	}

	uint8_t *allocateCodeSection(uintptr_t Size, unsigned Alignment,
								 unsigned SectionID,
								 llvm::StringRef SectionName) override
	{
		uint8_t    *p = PGBaseSectionMemoryManager::allocateCodeSection(Size, Alignment,
																	 SectionID, SectionName);

		noteAllocation(p, Size);
		return p;
	}

	uint8_t *allocateDataSection(uintptr_t Size, unsigned Alignment,
								 unsigned SectionID, llvm::StringRef SectionName,
								 bool IsReadOnly) override
	{
		uint8_t    *p = PGBaseSectionMemoryManager::allocateDataSection(Size, Alignment,
																	 SectionID, SectionName,
																	 IsReadOnly);

		noteAllocation(p, Size);
		return p;
	}

	void registerEHFrames(uint8_t *Addr, uint64_t LoadAddr, size_t Size) override
	{
		RUNTIME_FUNCTION *table = (RUNTIME_FUNCTION *) Addr;
		DWORD		count = (DWORD) (Size / sizeof(RUNTIME_FUNCTION));

		/* deliberately not calling the base class, see above */

		if (count == 0 || ImageBase == 0)
			return;

#ifdef USE_ASSERT_CHECKING
		for (DWORD i = 0; i < count; i++)
		{
			Assert(table[i].BeginAddress < table[i].EndAddress);
			Assert(ImageBase + table[i].EndAddress <= ImageEnd);
			Assert(ImageBase + table[i].UnwindData < ImageEnd);
		}
#endif

		if (!RtlAddFunctionTable(table, count, (DWORD64) ImageBase))
		{
			elog(WARNING, "could not register unwind information for JITed code");
			return;
		}
		RegisteredTables.push_back(table);
	}

	void deregisterEHFrames() override
	{
		for (RUNTIME_FUNCTION *table : RegisteredTables)
			RtlDeleteFunctionTable(table);
		RegisteredTables.clear();
	}

private:
	void noteAllocation(uint8_t *p, uintptr_t Size)
	{
		uintptr_t	start = (uintptr_t) p;

		if (p == nullptr)
			return;
		if (ImageBase == 0 || start < ImageBase)
			ImageBase = start;
		if (start + Size > ImageEnd)
			ImageEnd = start + Size;
	}

	uintptr_t	ImageBase = 0;
	uintptr_t	ImageEnd = 0;
	std::vector<RUNTIME_FUNCTION *> RegisteredTables;
};
#else
typedef PGBaseSectionMemoryManager PGWindowsSectionMemoryManager;
#endif

/*
 * Create an RTDyld based object linking layer configured for COFF.
 *
 * In addition to using the memory manager above, this mirrors what LLJIT
 * does for its default object linking layer on COFF targets.  As we provide
 * our own layer (to be able to register event listeners), we have to do it
 * ourselves.  COFF objects don't carry symbol flags (e.g. exported, weak)
 * the way ORC expects, so let the layer derive them from what it was asked
 * to materialize instead; otherwise symbol resolution fails.
 */
LLVMOrcObjectLayerRef
LLVMOrcCreateRTDyldObjectLinkingLayerForWindows(LLVMOrcExecutionSessionRef ES)
{
	llvm::orc::RTDyldObjectLinkingLayer *layer;

#if LLVM_VERSION_MAJOR >= 21
	layer = new llvm::orc::RTDyldObjectLinkingLayer(
		*unwrap(ES), [](const llvm::MemoryBuffer&) {
			return std::make_unique<PGWindowsSectionMemoryManager>();
		});
#else
	layer = new llvm::orc::RTDyldObjectLinkingLayer(
		*unwrap(ES), [] { return std::make_unique<PGWindowsSectionMemoryManager>(); });
#endif

	layer->setOverrideObjectFlagsWithResponsibilityFlags(true);
	layer->setAutoClaimResponsibilityForObjectSymbols(true);

	return wrap(static_cast<llvm::orc::ObjectLayer *>(layer));
}

#endif							/* USE_LLVM_WINDOWS_OBJECT_LAYER */
