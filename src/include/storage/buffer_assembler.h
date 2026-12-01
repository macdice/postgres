/*-------------------------------------------------------------------------
 *
 * buffer_assembler.h
 *	  Simple register machine for reordering streams of buffers.
 *
 * Portions Copyright (c) 1996-2026, PostgreSQL Global Development Group
 * Portions Copyright (c) 1994, Regents of the University of California
 *
 * src/include/storage/buffer_assembler.h
 *
 *-------------------------------------------------------------------------
 */
#ifndef BUFFER_ASSEMBLER
#define BUFFER_ASSEMBLER

#include "lib/simplequeue.h"
#include "storage/buf.h"

/* Reserved for future use. */
#define BUFASM_FLAGS_DEFAULT 0

/* Tuned for one-byte instructions. */
#define BUFASM_OPCODE_BITS 2
#define BUFASM_REGISTER_BITS 6

/* Special register values. */
#define BUFASM_MAX_REGISTERS (1 << BUFASM_REGISTER_BITS)
#define BUFASM_INVALID_REGISTER ((BufferAssemblerRegister) -1)

/* A type wide enough to hold a register number. */
typedef uint8_t BufferAssemblerRegister;

/* Opcodes. */
typedef enum BufferAssemblerOpcode
{
	BUFASM_OP_DUP = 0,			/* pin and return buffer in register */
	BUFASM_OP_OUT = 1,			/* return and forget buffer in register */
	BUFASM_OP_IN = 2,			/* store input buffer in register */
	BUFASM_OP_INOUT = 3,		/* return input buffer immediately */
}			BufferAssemblerOpcode;

/* Opaque type for BufferAssembler. */
typedef struct BufferAssembler BufferAssembler;

/* API for reordering buffer streams. */
extern BufferAssembler *buffer_assembler_begin(int flags);
extern bool buffer_assembler_put(BufferAssembler *ba, Buffer buffer);
extern Buffer buffer_assembler_get(BufferAssembler *ba);
extern void buffer_assembler_reset(BufferAssembler *ba);
extern void buffer_assembler_end(BufferAssembler *ba);

/* API for programming engine with reordering instructions. */
static inline void buffer_assembler_emit(BufferAssembler *ba,
										 BufferAssemblerOpcode opcode,
										 BufferAssemblerRegister reg);
static inline bool buffer_assembler_is_empty(BufferAssembler *ba);



/* Private types and inline functions follow. */

typedef struct BufferAssemblerInstruction
{
	BufferAssemblerOpcode opcode:BUFASM_OPCODE_BITS;
	BufferAssemblerRegister reg:BUFASM_REGISTER_BITS;
} BufferAssemblerInstruction;

DEFINE_ALLOCATING_SIMPLEQUEUE(buffer_assembler_queue,
							  BufferAssemblerInstruction);

/* Definition is here only to allow inlined functions to see it. */
struct BufferAssembler
{
	Buffer		buffer;
	Buffer		registers[BUFASM_MAX_REGISTERS];
	buffer_assembler_queue instructions;

	/*
	 * Support for unit testing.  In assertion builds only, these functions
	 * can be provided to replace buffer manager calls.
	 */
	struct
	{
		bool		(*buffer_is_pinned) (Buffer, void *);
		void		(*pin_buffer) (Buffer, void *);
		void		(*release_buffer) (Buffer, void *);
		void	   *data;
	}			test;
};

/*
 * Enqueue an instruction for later execution.  The caller is responsible for
 * generating a valid sequence of opcodes and managing the set of registers.
 * There are only four opcodes:
 *
 * BUFASM_OP_INOUT consumes an input buffer and produces it immediately,
 * without reordering.
 *
 * BUFASM_OP_IN consumes an input buffer and stores it in the specified
 * register for later.  The register must currently be empty.
 *
 * BUFASM_OP_DUP acquires an extra pin on a buffer in a register, which must
 * not be empty, and returns it.  This allows (and requires) the same buffer
 * to be produced more than once.  The register is considered to own one pin,
 * namely the one that it arrived into buffer_assembler_put() with.  The new
 * pin will be transferred to the caller of buffer_assembler_get() on
 * execution.
 *
 * BUFASM_OP_OUT produces the buffer from a register, which must not be empty,
 * and also clears the register.
 *
 * If this BufferAssembler is reset or shut down early, any registers still
 * holding buffers release their pins.
 */
static inline void
buffer_assembler_emit(BufferAssembler *ba,
					  BufferAssemblerOpcode opcode,
					  BufferAssemblerRegister reg)
{
	BufferAssemblerInstruction instruction = {
		.opcode = opcode,
		.reg = reg
	};

	buffer_assembler_queue_enqueue(&ba->instructions, instruction);
}

/*
 * Check if no instructions remain to be executed.
 */
static inline bool
buffer_assembler_is_empty(BufferAssembler *ba)
{
	return buffer_assembler_queue_is_empty(&ba->instructions);
}


extern void block_stream_optimizer_self_test(void);

#endif
