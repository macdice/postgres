/*-------------------------------------------------------------------------
 *
 * buffer_assembler.c
 *	  Simple register machine for reordering streams of buffers.
 *
 * Intended for use with block_sequence.c, to reverse the effects of its
 * block number reordering.
 *
 * Portions Copyright (c) 1996-2026, PostgreSQL Global Development Group
 * Portions Copyright (c) 1994, Regents of the University of California
 *
 * src/backend/storage/aio/buffer_assembler.c
 *
 *-------------------------------------------------------------------------
 */

#include "postgres.h"
#include "lib/simplequeue.h"
#include "storage/buffer_assembler.h"
#include "storage/bufmgr.h"

/*
 * A mask used to test if an opcode needs a pinned buffer from the client as
 * input before it can be executed.
 */
#define BUFASM_OP_IN_MASK 2

static_assert((BUFASM_OP_INOUT & BUFASM_OP_IN_MASK) != 0 &&
			  (BUFASM_OP_IN & BUFASM_OP_IN_MASK) != 0 &&
			  (BUFASM_OP_DUP & BUFASM_OP_IN_MASK) == 0 &&
			  (BUFASM_OP_OUT & BUFASM_OP_IN_MASK) == 0,
			  "BUFASM_OP_IN_MASK defined incorrectly");

#ifndef BUFASM_DEBUG
#define DEBUG_LOG(...) elog(LOG, __VA_ARGS__)
#else
#define DEBUG_LOG(...)
#endif

#ifdef USE_ASSERT_CHECKING
static bool
buffer_assembler_buffer_is_pinned(BufferAssembler *ba, Buffer buffer)
{
	if (ba->test.buffer_is_pinned)
		return ba->test.buffer_is_pinned(buffer, ba->test.data);

	/* Assumed to be true, but we can't call BufferIsPinned() from here. */
	return true;
}
#endif

static void
buffer_assembler_pin_buffer(BufferAssembler *ba, Buffer buffer)
{
#ifdef USE_ASSERT_CHECKING
	if (ba->test.pin_buffer)
	{
		ba->test.pin_buffer(buffer, ba->test.data);
		return;
	}
#endif
	IncrBufferRefCount(buffer);
}

static void
buffer_assembler_release_buffer(BufferAssembler *ba, Buffer buffer)
{
#ifdef USE_ASSERT_CHECKING
	if (ba->test.release_buffer)
	{
		ba->test.release_buffer(buffer, ba->test.data);
		return;
	}
#endif
	ReleaseBuffer(buffer);
}

static bool
buffer_assembler_needs_input(BufferAssemblerOpcode opcode)
{

	return opcode & BUFASM_OP_IN_MASK;
}

/*
 * Create a new BufferAssembler.
 */
BufferAssembler *
buffer_assembler_begin(int flags)
{
	BufferAssembler *ba;

	Assert(flags == BUFASM_FLAGS_DEFAULT);

	ba = palloc_object(BufferAssembler);
	ba->buffer = InvalidBuffer;
	buffer_assembler_queue_init(&ba->instructions, 16);
	for (int i = 0; i < BUFASM_MAX_REGISTERS; ++i)
		ba->registers[i] = InvalidBuffer;
	memset(&ba->test, 0, sizeof(ba->test));

	return ba;
}

/*
 * Reset a BufferAssembler, forgetting buffered instructions, clearing
 * registers and releasing pins on buffers they held.
 */
void
buffer_assembler_reset(BufferAssembler *ba)
{
	buffer_assembler_queue_reset(&ba->instructions);
	for (int i = 0; i < BUFASM_MAX_REGISTERS; ++i)
	{
		if (ba->registers[i] != InvalidBuffer)
		{
			Assert(buffer_assembler_buffer_is_pinned(ba, ba->registers[i]));
			buffer_assembler_release_buffer(ba, ba->registers[i]);
			ba->registers[i] = InvalidBuffer;
		}
	}
}

/*
 * Shut down a BufferAssembler.
 */
void
buffer_assembler_end(BufferAssembler *ba)
{
	buffer_assembler_reset(ba);
	buffer_assembler_queue_free(&ba->instructions);
	pfree(ba);
}

/*
 * Supply a pinned buffer for reordering.  If this returns false, the buffer
 * is not accepted, and block_stream_optimizer_get() must be called first to
 * consume an output buffer.
 */
bool
buffer_assembler_put(BufferAssembler *ba, Buffer buffer)
{
	/* We don't expect a buffer if we're out of instructions... */
	Assert(!buffer_assembler_queue_is_empty(&ba->instructions));

	Assert(buffer_assembler_buffer_is_pinned(ba, buffer));

	if (ba->buffer != InvalidBuffer)
		return false;

	ba->buffer = buffer;

	return true;
}

/*
 * Try to get a pinned buffer, reordered following the instructions.  If the
 * result is InvalidBuffer, another buffer is required to make progress and
 * buffer_assembler_put() should be called to provide it.
 *
 * See assemble_read_stream_buffer() for a more convenient interface.
 */
Buffer
buffer_assembler_get(BufferAssembler *ba)
{
	while (!buffer_assembler_queue_is_empty(&ba->instructions))
	{
		BufferAssemblerInstruction instruction;
		Buffer		buffer = InvalidBuffer;

		/* Need another input buffer to make progress? */
		instruction = buffer_assembler_queue_peek(&ba->instructions);
		if (buffer_assembler_needs_input(instruction.opcode))
		{
			buffer = ba->buffer;
			if (buffer == InvalidBuffer)
				return InvalidBuffer;
			ba->buffer = InvalidBuffer;
		}

		buffer_assembler_queue_dequeue(&ba->instructions);
		switch (instruction.opcode)
		{
			case BUFASM_OP_INOUT:
				DEBUG_LOG("BUFASM_OP_INOUT buffer=%u", buffer);
				return buffer;

			case BUFASM_OP_IN:
				Assert(instruction.reg < lengthof(ba->registers));
				Assert(ba->registers[instruction.reg] == InvalidBuffer);
				ba->registers[instruction.reg] = buffer;
				DEBUG_LOG("BUFASM_OP_IN buffer=%u", buffer);
				break;

			case BUFASM_OP_DUP:
				Assert(instruction.reg < lengthof(ba->registers));
				buffer = ba->registers[instruction.reg];
				Assert(buffer != InvalidBuffer);
				buffer_assembler_pin_buffer(ba, buffer);
				DEBUG_LOG("BUFASM_OP_DUP buffer=%u", buffer);
				return buffer;

			case BUFASM_OP_OUT:
				Assert(instruction.reg < lengthof(ba->registers));
				buffer = ba->registers[instruction.reg];
				Assert(buffer != InvalidBuffer);
				ba->registers[instruction.reg] = InvalidBuffer;
				DEBUG_LOG("BUFASM_OP_OUT buffer=%u", buffer);
				return buffer;
		}
	}

	return InvalidBuffer;
}
