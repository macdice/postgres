/*-------------------------------------------------------------------------
 *
 * block_sequencer.h
 *	  Partial sort and unique for block streams.
 *
 * Portions Copyright (c) 1996-2026, PostgreSQL Global Development Group
 * Portions Copyright (c) 1994, Regents of the University of California
 *
 * src/include/storage/block_sequencer.h
 *
 *-------------------------------------------------------------------------
 */
#ifndef BLOCK_SEQUENCER
#define BLOCK_SEQUENCER

#include "storage/block.h"
#include "storage/buf.h"
#include "storage/buffer_assembler.h"

typedef struct BlockSequencer BlockSequencer;

/*
 * By default, the _put_block()/_get_block() functions should be used, and a
 * BufferAssembler can be attached.  If you don't care which order the buffers
 * are obtained and don't care about losing duplicates, a BufferAssembler
 * isn't necessary.
 */
#define BSEQ_FLAGS_DEFAULT 0

/* In buffer mode, the _put_buffer()/_get_buffer() functions should be used. */
#define BSEQ_FLAGS_BUFFER 1

/* If a stats object is provided, its counters will be updated. */
typedef struct BlockSequencerStats
{
	uint64_t	prefix;
	uint64_t	suffix;
	uint64_t	clone;
	uint64_t	merge;
} BlockSequencerStats;

typedef struct BlockSequencerOut
{
	BlockNumber block;
	bool		window_low;
}			BlockSequencerOut;

typedef struct BlockSequencerRange
{
	BlockNumber		block;
	uint8_t			size;
	bool			window_low;
} BlockSequencerRange;

extern BlockSequencer *block_sequencer_begin(int flags,
											 BufferAssembler *reassembler);
extern void block_sequencer_set_window_target(BlockSequencer *sequencer,
											  size_t window_target);
extern bool block_sequencer_put_block(BlockSequencer *sequencer,
									  BlockNumber blocknum);
//extern BlockNumber block_sequencer_get_block(BlockSequencer *sequencer);
//extern BlockSequencerRange block_sequencer_get_block_range(BlockSequencer *sequencer);
extern BlockSequencerOut block_sequencer_get_block(BlockSequencer *sequencer);
extern bool block_sequencer_is_empty(BlockSequencer *sequencer);
extern bool block_sequencer_contains(BlockSequencer *sequencer,
									BlockNumber block);
extern void block_sequencer_reset(BlockSequencer *sequencer);
extern void block_sequencer_end(BlockSequencer *sequencer);

extern void block_sequencer_enable_stats(BlockSequencer *sequencer,
										 BlockSequencerStats *stats);

extern void block_sequencer_self_test(void);
extern void block_sequencer_fuzz_test(uint64 seed);

#endif
