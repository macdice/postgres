/*-------------------------------------------------------------------------
 *
 * buffer_assembler_utils.h
 *	  Convenience functions for working with BufferAssembler.
 *
 * Portions Copyright (c) 1996-2026, PostgreSQL Global Development Group
 * Portions Copyright (c) 1994, Regents of the University of California
 *
 * src/include/storage/buffer_assembler_utils.h
 *
 *-------------------------------------------------------------------------
 */
#ifndef BUFFER_ASSEMBLER_UTILS
#define BUFFER_ASSEMBLER_UTILS

#include "storage/buffer_assembler.h"
#include "storage/read_stream.h"
#include "utils/elog.h"

/*
 * Filter the buffers produced by a ReadStream, reversing the effects of a
 * BlockSequencer that filtered the stream of block numbers it read.
 */
static inline Buffer
assemble_read_stream_buffer(BufferAssembler *assembler, ReadStream *stream)
{
	Buffer		buffer;

	for (;;)
	{
		/* Got a reassembled buffer? */
		buffer = buffer_assembler_get(assembler);
		if (buffer != InvalidBuffer)
			break;

		/* Need another sequenced buffer as input. */
		buffer = read_stream_next_buffer(stream, NULL);
		if (buffer == InvalidBuffer)
		{
			if (buffer_assembler_is_empty(assembler))
				return InvalidBuffer;
			elog(ERROR, "assemble_read_stream_buffer(): unexpectedly ran out of buffers");
		}
		buffer_assembler_put(assembler, buffer);
	}

	return buffer;
}

#endif
