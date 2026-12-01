/*-------------------------------------------------------------------------
 *
 * read_stream_pool.h
 *	  Mechanism for multiplexing ReadStream objects.
 *
 *
 * Portions Copyright (c) 1996-2026, PostgreSQL Global Development Group
 * Portions Copyright (c) 1994, Regents of the University of California
 *
 * src/include/storage/read_stream_pool.h
 *
 *-------------------------------------------------------------------------
 */
#ifndef READ_STREAM_SET_H
#define READ_STREAM_SET_H

#include "executor/instrument_node.h"
#include "lib/ilist.h"
#include "storage/bufmgr.h"
#include "storage/block_sequencer.h"
#include "storage/io_limiter.h"
#include "storage/read_stream.h"
#include "storage/smgr.h"

/* Flags that can be passed through to ReadStream. */
#define READ_STREAM_POOL_IN_RECOVERY READ_STREAM_IN_RECOVERY
#define READ_STREAM_POOL_MAINTENANCE READ_STREAM_MAINTENANCE
#define READ_STREAM_POOL_USE_BATCHING READ_STREAM_USE_BATCHING

typedef struct ReadStreamPool ReadStreamPool;

/*
 * Client code can provide an array of these objects to ReadStreamPool to see
 * internal statistics.
 */
typedef struct ReadStreamPoolStats
{
	/* Current stream relation/fork. */
	RelFileLocator rlocator;
	ForkNumber	forknum;
	bool		in_use;

	/* Current stream state information. */
	bool		closed;
	bool		paused;
	bool		active;

	/* Members that are resettable. */
	uint64		switches;
	IOStats		io_stats;
	BlockSequencerStats reorder_stats;

	/* Private internal state follows. */
	uint64_t	change_counter;
	dlist_node	freelist_node;
}			ReadStreamPoolStats;

/* Return type for ReadStreamPoolNextCB. */
typedef struct SMgrBlock
{
	SMgrRelation smgr;
	ForkNumber	fork;
	BlockNumber block;
} SMgrBlock;

/*
 * Most systems can return 16-byte structs by value in registers on 64-bit
 * ABIs.  Windows/amd64 (but not Windows/aarch64) and AIX/POWER have to
 * allocate stack and emit stores and loads, but that's not worse than if we
 * did that ourselves with output parameters.
 */
static_assert(sizeof(SMgrBlock) <= 16, "unexpected size");

#define InvalidSMgrBlock ((SMgrBlock) {NULL, 0, InvalidBlockNumber})

/*
 * Similar to ReadStreamBlockNumberCB, but also supplies the smgr/forknum for
 * every block using output arguments.
 */
typedef SMgrBlock (*ReadStreamPoolBlockCB) (ReadStreamPool *pool,
											void *callback_private_data);

extern ReadStreamPool *read_stream_pool_begin(int flags,
											  int max_streams,
											  int strategy_size_kb,
											  ReadStreamPoolBlockCB callback,
											  void *callback_private_data);
extern void read_stream_pool_bind_io_limiter(ReadStreamPool *pool,
											 IOLimiter *io_limiter);
extern void read_stream_pool_end(ReadStreamPool *pool);
extern bool read_stream_pool_route_block(ReadStreamPool *pool);
extern Buffer read_stream_pool_next_buffer(ReadStreamPool *pool);
extern void read_stream_pool_reset(ReadStreamPool *pool);
extern SMgrBlock read_stream_pool_pause(ReadStreamPool *pool);
extern void read_stream_pool_resume(ReadStreamPool *pool);
extern void read_stream_pool_close_rlocator(ReadStreamPool *pool,
											RelFileLocator relocator);
extern void read_stream_pool_set_max_streams(ReadStreamPool *pool,
											 int max_stream);

extern void read_stream_pool_set_stats_storage(ReadStreamPool *pool,
											   ReadStreamPoolStats storage[],
											   size_t nstats);
extern void read_stream_pool_enable_stats(ReadStreamPool *pool, bool enabled);
extern void read_stream_pool_reset_stats(ReadStreamPool *pool);

/*
 * Stats functions that can be called by any backend with access to the stats
 * storage memory.
 */
extern size_t read_stream_pool_get_stream_stats(ReadStreamPoolStats stats_out[],
												ReadStreamPoolStats storage[],
												size_t nstats);
extern void read_stream_pool_get_aggregated_stats(ReadStreamPoolStats * stats_out,
												  ReadStreamPoolStats storage[],
												  size_t nstats);

#endif
