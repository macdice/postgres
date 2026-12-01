/*-------------------------------------------------------------------------
 *
 * read_sequencer.h
 *	  Mechanism for reading multiple relations with a ReadStream.
 *
 * Portions Copyright (c) 1996-2026, PostgreSQL Global Development Group
 * Portions Copyright (c) 1994, Regents of the University of California
 *
 * src/include/storage/read_sequencer.h
 *
 *-------------------------------------------------------------------------
 */
#ifndef READ_SEQUENCER_H
#define READ_SEQUENCER_H

#include "executor/instrument_node.h"
#include "lib/ilist.h"
#include "storage/bufmgr.h"
#include "storage/block_sequencer.h"
#include "storage/io_limiter.h"
#include "storage/lwlock.h"
#include "storage/read_stream.h"
#include "storage/smgr.h"

/*
 * Cap on the number of windows/streams allowed at once.
 *
 * XXX This could be made more flexible but for simplicity this is currently
 * used in a couple of fixed sized arrays.
 */
#define READ_SEQUENCER_MAX_WINDOWS 250

typedef struct ReadSequencer ReadSequencer;

typedef struct ReadSequencerStats
{
	RelFileLocator rlocator;
	ForkNumber	fork;
	uint64		drain_wait;
	BlockSequencerStats sequencer_stats;
	IOStats		io_stats;
}			ReadSequencerStats;

typedef struct ReadSequencerStatsStorage
{
	size_t max_windows;
	size_t windows_count;
	LWLock		flush_lock;
	ReadSequencerStats aggregate;
	ReadSequencerStats windows[FLEXIBLE_ARRAY_MEMBER];
} ReadSequencerStatsStorage;

/* Return value type for ReadSequenceBlockCB. */
typedef struct SMgrBlock
{
	SMgrRelation smgr;
	ForkNumber	fork;
	BlockNumber block;
} SMgrBlock;

/* Return value for indicating end-of-data. */
#define InvalidSMgrBlock ((SMgrBlock) {NULL, 0, InvalidBlockNumber})

/*
 * Similar to ReadStreamBlockNumberCB, but also supplies the SMgrRelation and
 * ForkNumber for every block.
 */
typedef SMgrBlock (*ReadSequencerBlockCB) (ReadSequencer *pool,
										   void *callback_private_data);

extern ReadSequencer *read_sequencer_begin(int flags,
										   int max_windows,
										   ReadSequencerBlockCB callback,
										   void *callback_private_data);
extern void read_sequencer_end(ReadSequencer *rseq);
extern bool read_sequencer_route_blocks(ReadSequencer *rseq);
extern Buffer read_sequencer_next_buffer(ReadSequencer *rseq);
extern void read_sequencer_reset(ReadSequencer *rseq);
extern bool read_sequencer_block_is_unstarted(ReadSequencer *rseq,
											  SMgrRelation smgr,
											  ForkNumber fork,
											  BlockNumber block);
extern SMgrBlock read_sequencer_pause(ReadSequencer *rseq);
extern void read_sequencer_resume(ReadSequencer *rseq);
extern void read_sequencer_set_max_windows(ReadSequencer *rseq,
										   int max_windows);
extern void read_sequencer_set_strategy(ReadSequencer *req,
										BufferAccessStrategy strategy);
extern void read_sequencer_set_stats_storage(ReadSequencer *rseq,
											 ReadSequencerStatsStorage *storage,
											 size_t max_windows);
extern void read_sequencer_enable_stats(ReadSequencer *rseq, bool enabled);
extern void read_sequencer_reset_stats(ReadSequencer *rseq);

/* Functions available to other backends. */
extern void read_sequencer_read_stats(ReadSequencerStats *stats,
									  ReadSequencerStatsStorage *storage);
extern size_t read_sequencer_read_stream_stats(ReadSequencerStats stats[],
											   ReadSequencerStatsStorage *storage);

#endif
