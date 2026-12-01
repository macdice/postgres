/*-------------------------------------------------------------------------
 *
 * read_sequencer.c
 *	  Mechanism for reading multiple relations with a ReadStream.
 *
 * A ReadSequencer manages a pool of ReadStreams with ordering filters, one
 * per recently accessed relation/fork:
 *
 * {smgr, fork} = BlockSequencer -> ReadStream -> BufferAssembler
 * {smgr, fork} = BlockSequencer -> ReadStream -> BufferAssembler
 * {smgr, fork} = BlockSequencer -> ReadStream -> BufferAssembler
 *
 * The reason for using multiple ReadStreams is to maximize I/O combining
 * opportunity when we don't yet know what the ...
 
 ReadStream and a table of BlockSequencers, to
 * multiplex reads from many relations efficiently.  It is intended for use by
 * recovery.  It has an API similar to ReadStream, except that its
 * "next-block" callback returns {smgr, fork, block} rather than just block
 * number.
 *
 * Blocks are consumed by read_sequencer_route_block(), which finds or creates
 * a ReadSequencerMember for that {smgr, fork}.  It inserts the block into its
 * BlockSequencer, and records routing information for blocks and buffers.
 *
 *  It insert the block into its BlockSequencer, and inserts its ID into the 
 *
 * XXX rewrite me...  has an interface similar to ReadStream, but the
 * user-supplied callback returns {smgr, fork, block} instead of just a block.
 * The intended user is xlogprefetcher.c, which reads interleaving patterns of
 * blocks across many relations, and regions of relations.  For that reason,
 * each ReadStream also has reordering and de-duplication filters.
 *
 * When a block is identified by the callback, it is routed to a member of the
 * rseq.  The least useful member is switched to the new relation if required,
 * without affecting IOs on the stream.  Before entering the ReadStream, the
 * block number passes through a BlockSequencer filter, which sorts and
 * deduplicates the sequence.
 *
 * When read_sequencer_next_buffer() is called, a small 'output order' queue
 * forwards the call to the appropriate stream.  The resulting buffers are
 * passed through a BufferAssembler filter, to reverse the effects of the
 * BlockSequencer.
 *
 * All of the member streams contribute to lookahead independently, consuming
 * from the common source of {smgr, fork, block} references.  This replicates
 * the behavior on the primary, where independent streams are active.  When
 * one stream's lookahead finds a reference to another relation, it routes it
 * to the appropriate BlockSequence.  Since we want to run in bounded memory,
 * per-stream lookahead is paused when any BlockSequencer it routes to would
 * overflow.  The paused stream might not be needed again and age out of the
 * set, but if it is referenced again it is resumed.
 *
 * Portions Copyright (c) 2024-2026, PostgreSQL Global Development Group
 * Portions Copyright (c) 1994, Regents of the University of California
 *
 * IDENTIFICATION
 *	  src/backend/storage/aio/read_sequencer.c
 *
 *-------------------------------------------------------------------------
 */

#include "postgres.h"

#include "catalog/pg_class.h"
#include "catalog/pg_database.h"
#include "catalog/pg_tablespace.h"
#include "common/hashfn.h"
#include "lib/simplequeue.h"
#include "miscadmin.h"
#include "port/atomics.h"
#include "port/pg_bitutils.h"
#include "storage/block_sequencer.h"
#include "storage/buffer_assembler.h"
#include "storage/buffer_assembler_utils.h"
#include "storage/read_stream.h"
#include "storage/read_sequencer.h"


/* Special messages in next_buffer_queue. */
#define RSEQ_INVAL_SMGR		(READ_SEQUENCER_MAX_WINDOWS + 0)
#define RSEQ_INVAL_WINDOW	(READ_SEQUENCER_MAX_WINDOWS + 1)

/* Identifier for ReadSequencerWindow objects. */
typedef uint8_t ReadSequencerId;

typedef struct ReadSequencerKey
{
	SMgrRelation smgr;
	ForkNumber	fork;
} ReadSequencerKey;

typedef struct ReadSequencerWindow
{
	ReadSequencerKey key;

	bool closing;
	bool paused;
	
	ReadSequencer *read_sequencer;

	BlockSequencer *sequencer;
	ReadStream *stream;
	BufferAssembler *assembler;

	dlist_node paused_windows_node;
} ReadSequencerWindow;

typedef struct ReadSequencerTableEntry
{
	ReadSequencerKey key;
	ReadSequencerWindow *window;
	int			status;
} ReadSequencerTableEntry;

typedef struct ReadSequencerRange
{
	SMgrRelation smgr;
	BlockNumber block;
	uint8_t		size;
	uint8_t		fork;
} ReadSequencerRange;

DEFINE_ALLOCATING_SIMPLEQUEUE(read_sequencer_range_queue, ReadSequencerRange);
DEFINE_ALLOCATING_SIMPLEQUEUE(read_sequencer_id_queue, ReadSequencerId);

#define SH_PREFIX read_sequencer_table
#define SH_ELEMENT_TYPE ReadSequencerTableEntry
#define SH_KEY_TYPE ReadSequencerKey
#define SH_KEY key
#define SH_EQUAL(table, a, b) ((a).smgr == (b).smgr && (a).fork == (b).fork)
#define SH_HASH_KEY(table, key) murmurhash64(((uintptr_t) (key).smgr) ^ (key).fork)
#define SH_SCOPE static inline
#define SH_DECLARE
#define SH_DEFINE
#include "lib/simplehash.h"

typedef struct ReadSequencer
{
	int			max_windows;
	int			flags;
	int			read_stream_flags;
	MemoryContext context;

	bool		stats_enabled;
	bool		paused;
	bool		eof;
	
	ReadSequencerBlockCB callback;
	void	   *callback_private_data;

	IOLimiter  *io_limiter;
	ReadSequencerStatsStorage *stats;

	struct
	{
		/*
		 * If we run out of space to route a block to sequencer, one block
		 * number can be buffered here until progress can be made.
		 */
		BlockNumber block;

		/*
		 * Reason #1 for a pending block: this window's sequencer was full,
		 * but we've already consumed a block number from the callback, so
		 * we'll try again after draining some blocks (currently 25%, see
		 * window_low flag) from the window.
		 */
		ReadSequencerWindow *full_window;
		
		/*
		 * Reason #2 for a pending block: we needed to create a new window but
		 * hit max_windows.  The first window that drains entirely will switch
		 * to this smgr/fork.
		 */
		ReadSequencerKey new_key;
	} pending;
	
	read_sequencer_id_queue next_buffer_queue;
	
	read_sequencer_table_hash *routing_table;

	dclist_head paused_windows;

	/* Window whose ReadStream callback is currently running, if any. */
	ReadSequencerWindow *in_callback;

	ReadSequencerWindow windows[READ_SEQUENCER_MAX_WINDOWS];
	ReadSequencerId	windows_count;
	ReadSequencerId	windows_closing;
} ReadSequencer;

static BlockNumber read_sequencer_next_block(ReadStream *stream,
											 void *callback_private_data,
											 void *per_buffer_data);
static void read_sequencer_process_invalidation(ReadSequencer *rseq);
static bool read_sequencer_put_block(ReadSequencer *rseq,
									 ReadSequencerWindow *window,
									 BlockNumber block);

static bool
read_sequencer_id_in_use(ReadSequencer *rseq, ReadSequencerId id)
{
	Assert(id < READ_SEQUENCER_MAX_WINDOWS);
	Assert(id < rseq->windows_count);

	return rseq->windows[id].sequencer != NULL;
}

static ReadSequencerWindow *
read_sequencer_window_for_id(ReadSequencer *rseq, ReadSequencerId id)
{
	Assert(read_sequencer_id_in_use(rseq, id));
	
	return &rseq->windows[id];
}

static ReadSequencerId
read_sequencer_window_id(ReadSequencer *rseq, ReadSequencerWindow *window)
{
	Assert(window >= &rseq->windows[0]);
	Assert(window < &rseq->windows[rseq->windows_count]);

	return window - rseq->windows;
}

static void
read_sequencer_enqueue_ptr(ReadSequencer *rseq, void *ptr)
{
	uintptr_t p = (uintptr_t) ptr;
	uintptr_t ids = sizeof(p) / sizeof(ReadSequencerId);
	size_t id_bits = sizeof(ReadSequencerId) * 8;

	for (int i = 0; i < ids; ++i)
		read_sequencer_id_queue_enqueue(&rseq->next_buffer_queue,
										p >> ((ids - i - 1) * id_bits));
}

static void *
read_sequencer_dequeue_ptr(ReadSequencer *rseq)
{
	uintptr_t p = 0;

	for (int i = 0; i < sizeof(p) / sizeof(ReadSequencerId); ++i)
	{
		p <<= sizeof(ReadSequencerId) * 8;
		p |= read_sequencer_id_queue_dequeue(&rseq->next_buffer_queue);
	}

	return (void *) p;
}

static BlockNumber
read_sequencer_pause_window(ReadSequencer *rseq,
							ReadSequencerWindow *window)
{
	Assert(!window->paused);
	window->paused = true;
	dclist_push_head(&rseq->paused_windows, &window->paused_windows_node);
	return read_stream_pause(window->stream);
}

static void
read_sequencer_resume_window(ReadSequencer *rseq,
							 ReadSequencerWindow *window)
{
	Assert(window->paused);
	window->paused = false;
	dclist_delete_from(&rseq->paused_windows, &window->paused_windows_node);
	read_stream_resume(window->stream);
}

static void
read_sequencer_accumulate_stats(ReadSequencerStats *dst,
								ReadSequencerStats *src)
{
	dst->drain_wait += src->drain_wait;
	dst->sequencer_stats.prefix += src->sequencer_stats.prefix;
	dst->sequencer_stats.suffix += src->sequencer_stats.suffix;
	dst->sequencer_stats.clone += src->sequencer_stats.clone;
	dst->sequencer_stats.merge += src->sequencer_stats.merge;
	AccumulateIOStats(&dst->io_stats, &src->io_stats);
}

static ReadSequencerStats *
read_sequencer_window_stats(ReadSequencer *rseq, ReadSequencerWindow *window)
{
	ReadSequencerId id = read_sequencer_window_id(rseq, window);

	Assert(rseq->stats);
	Assert(id < rseq->stats->max_windows);

	return &rseq->stats->windows[id];
}

static void
read_sequencer_zero_stats(ReadSequencerStats *stats)
{
	stats->drain_wait = 0;
	stats->sequencer_stats = (BlockSequencerStats) {0};
	stats->io_stats = (IOStats) {0};
}

static ReadSequencerStats *
read_sequencer_open_stats(ReadSequencer *rseq,
						  ReadSequencerWindow *window)
{
	ReadSequencerStats *stats = read_sequencer_window_stats(rseq, window);
	
	LWLockAcquire(ReadSequencerStatsResetLock, LW_EXCLUSIVE);
	Assert(read_sequencer_window_id(rseq, window) ==
		   rseq->stats->windows_count);
	rseq->stats->windows_count++;
	stats->rlocator = window->key.smgr->smgr_rlocator.locator;
	stats->fork = window->key.fork;
	LWLockRelease(ReadSequencerStatsResetLock);

	return stats;
}

static void
read_sequencer_reopen_stats(ReadSequencer *rseq,
							ReadSequencerWindow *window)
{
	ReadSequencerStats *stats = read_sequencer_window_stats(rseq, window);

	Assert(rseq->stats);

	LWLockAcquire(ReadSequencerStatsResetLock, LW_EXCLUSIVE);
	/* Keep the old relation's counters in the aggregate. */
	read_sequencer_accumulate_stats(&rseq->stats->aggregate, stats);
	read_sequencer_zero_stats(stats);
	stats->rlocator = window->key.smgr->smgr_rlocator.locator;
	stats->fork = window->key.fork;
	LWLockRelease(ReadSequencerStatsResetLock);
}

static void
read_sequencer_close_stats(ReadSequencer *rseq,
						   ReadSequencerWindow *window)
{
	ReadSequencerStats *stats = read_sequencer_window_stats(rseq, window);

	LWLockAcquire(ReadSequencerStatsResetLock, LW_EXCLUSIVE);
	read_sequencer_accumulate_stats(&rseq->stats->aggregate, stats);
	Assert(read_sequencer_window_id(rseq, window) ==
		   rseq->stats->windows_count - 1);
	rseq->stats->windows_count--;
	LWLockRelease(ReadSequencerStatsResetLock);
}

static void
read_sequencer_check_invariants(ReadSequencer *rseq)
{
#ifdef USE_ASSERT_CHECKING
	int closing = 0;
	int paused_flags = 0;
	int paused_list = 0;
	dlist_iter iter;

	/*
	 * Active IDs are densely packed [0..windows_count), and the ones in
	 * closing state are at the high end of that range with no holes.
	 */
	for (ReadSequencerId id = 0; id < rseq->windows_count; ++id)
	{
		ReadSequencerWindow *window = read_sequencer_window_for_id(rseq, id);
		ReadSequencerTableEntry *entry;

		Assert(closing == 0 || window->closing);

		if (window->closing)
		{
			closing++;

			/*
			 * Closing windows are not receiving new blocks (but another
			 * window might have the same key now).
			 */
			entry = read_sequencer_table_lookup(rseq->routing_table,
												window->key);
			Assert(entry == NULL || entry->window != window);
		}
		else
		{
			/* Otherwise, must be in the routing table. */
			entry = read_sequencer_table_lookup(rseq->routing_table,
												window->key);
			Assert(entry);
			Assert(entry->window == window);
		}

		if (window->paused)
		{
			/* Closing windows are never on the paused list. */
			Assert(!window->closing);
			paused_flags++;
		}
	}
	Assert(rseq->windows_closing == closing);

	/*
	 * If any window is in closing state, next_buffer_queue must contain
	 * RSEQ_INVAL_WINDOW commands that will destroy it, so it can't be empty.
	 */
	Assert(closing == 0 ||
		   !read_sequencer_id_queue_is_empty(&rseq->next_buffer_queue));

	/* Counts of paused windows agree. */
	dclist_foreach(iter, &rseq->paused_windows)
	{
		ReadSequencerWindow *window = dclist_container(ReadSequencerWindow,
													   paused_windows_node,
													   iter.cur);

		Assert(window->paused);
		paused_list++;
	}
	Assert(paused_flags == paused_list);
	
	/* Unused IDs have no resources. */
	for (ReadSequencerId id = rseq->windows_count;
		 id < READ_SEQUENCER_MAX_WINDOWS;
		 ++id)
	{
		ReadSequencerWindow *window = &rseq->windows[id];

		Assert(window->sequencer == NULL);
		Assert(window->stream == NULL);
		Assert(window->assembler == NULL);
	}

	if (rseq->stats)
		Assert(rseq->stats->windows_count == rseq->windows_count);
#endif
}

static bool
read_sequencer_can_open_window(ReadSequencer *rseq)
{
	/*
	 * Closing windows must remain at the high end of the ID range until
	 * they're destroyed, so we can't open new ones in the meantime.
	 */
	return rseq->windows_closing == 0 &&
		rseq->windows_count < rseq->max_windows;
}

static ReadSequencerWindow *
read_sequencer_open_window(ReadSequencer *rseq, ReadSequencerKey key)
{
	ReadSequencerTableEntry *entry;
	ReadSequencerWindow *window;
	MemoryContext old_context;
	bool found;

	Assert(read_sequencer_can_open_window(rseq));

	read_sequencer_check_invariants(rseq);

	window = &rseq->windows[rseq->windows_count];
	Assert(window->assembler == NULL);
	Assert(window->sequencer == NULL);
	Assert(window->stream == NULL);

	window->key = key;
	entry = read_sequencer_table_insert(rseq->routing_table,
										window->key,
										&found);
	entry->window = window;
	Assert(!found);

	window->read_sequencer = rseq;
	window->closing = false;
	window->paused = false;
	
	old_context = MemoryContextSwitchTo(rseq->context);	
	window->assembler = buffer_assembler_begin(BUFASM_FLAGS_DEFAULT);
	window->sequencer = block_sequencer_begin(BSEQ_FLAGS_DEFAULT,
											  window->assembler);
	window->stream = read_stream_begin_smgr_relation(rseq->read_stream_flags,
													 NULL,
													 key.smgr,
													 RELPERSISTENCE_PERMANENT,
													 key.fork,
													 read_sequencer_next_block,
													 window,
													 0);
	MemoryContextSwitchTo(old_context);	

	smgrpin(key.smgr);

	rseq->windows_count++;

	if (rseq->stats)
	{
		ReadSequencerStats *stats = read_sequencer_open_stats(rseq, window);

		if (rseq->stats_enabled)
		{
			read_stream_enable_stats(window->stream, &stats->io_stats);
			block_sequencer_enable_stats(window->sequencer,
										 &stats->sequencer_stats);
		}
	}

	return window;
}

static void
read_sequencer_reopen_window(ReadSequencer *rseq,
							 ReadSequencerWindow *window,
							 ReadSequencerKey new_key)
{
	SMgrRelation old_smgr = window->key.smgr;
	ReadSequencerTableEntry *entry;	
	bool found;

	Assert(block_sequencer_is_empty(window->sequencer));
	Assert(!window->closing);

	/* Update routing table. */
	read_sequencer_table_delete(rseq->routing_table, window->key);
	window->key = new_key;
	entry = read_sequencer_table_insert(rseq->routing_table,
										window->key,
										&found);
	entry->window = window;
	Assert(!found);

	if (rseq->stats)
		read_sequencer_reopen_stats(rseq, window);
	
	read_stream_switch_smgr_relation(window->stream,
									 window->key.smgr,
									 RELPERSISTENCE_PERMANENT,
									 window->key.fork);

	if (window->paused)
		read_sequencer_resume_window(rseq, window);

	/* Unpin old_smgr after existing dependent buffers/IOs are consumed. */
	read_sequencer_id_queue_enqueue(&rseq->next_buffer_queue, RSEQ_INVAL_SMGR);
	read_sequencer_enqueue_ptr(rseq, old_smgr);

	smgrpin(new_key.smgr);
}

/*
 * Currently windows are only closed when max_windows is adjusted.
 */
static void
read_sequencer_close_window(ReadSequencer *rseq, ReadSequencerWindow *window)
{
	Assert(!window->closing);

	/*
	 * We only close the highest window ID that isn't already closing, so that
	 * closing windows form a contiguous range at the top.
	 */
	Assert(read_sequencer_window_id(rseq, window) ==
		   rseq->windows_count - rseq->windows_closing - 1);

	/* Remove it from the routing table so it receives no more blocks. */
	read_sequencer_table_delete(rseq->routing_table, window->key);

	/* If it was waiting for space, the pending block has nowhere to go. */
	Assert(rseq->pending.full_window != window);

	/*
	 * Take it off the paused list so that read_sequencer_get_window() can't
	 * reuse it.  Its stream stays paused if it was (pending reads still get
	 * started and pinned buffers can still be consumed), and if it wasn't,
	 * read_sequencer_next_block() will end the stream once its sequencer has
	 * drained.
	 */
	if (window->paused)
	{
		dclist_delete_from(&rseq->paused_windows, &window->paused_windows_node);
		window->paused = false;
	}
	window->closing = true;

	/* Destroy window after IOs are drained. */
	read_sequencer_id_queue_enqueue(&rseq->next_buffer_queue,
									RSEQ_INVAL_WINDOW);
	read_sequencer_id_queue_enqueue(&rseq->next_buffer_queue,
									read_sequencer_window_id(rseq, window));

	rseq->windows_closing++;
}

static void
read_sequencer_destroy_window(ReadSequencer *rseq, ReadSequencerWindow *window)
{
	Assert(window->closing);
	Assert(rseq->windows_closing > 0);
	Assert(window->sequencer);
	Assert(window->assembler);
	Assert(window->stream);
	Assert(!window->paused);

	/* We only ever destroy the highest active ID. */
	Assert(read_sequencer_window_id(rseq, window) == rseq->windows_count - 1);

	/*
	 * Already removed from routing table by read_sequencer_close_window().
	 * Another window may have taken over the same key since then, so it must
	 * not be deleted here.
	 */
#ifdef USE_ASSERT_CHECKING
	{
		ReadSequencerTableEntry *entry;

		entry = read_sequencer_table_lookup(rseq->routing_table, window->key);
		Assert(entry == NULL || entry->window != window);
	}
#endif

	/*
	 * Release pins on any unconsumed buffers (normally none, because all
	 * blocks routed to this window preceded the RSEQ_INVAL_WINDOW message)
	 * and wait for any IOs.  Do this before unpinning the smgr.
	 */
	read_stream_end(window->stream);
	block_sequencer_end(window->sequencer);
	buffer_assembler_end(window->assembler);
	smgrunpin(window->key.smgr);
	if (rseq->stats)
		read_sequencer_close_stats(rseq, window);

	window->stream = NULL;
	window->sequencer = NULL;
	window->assembler = NULL;
	window->closing = false;

	rseq->windows_closing--;
	rseq->windows_count--;
}

static ReadSequencerWindow *
read_sequencer_get_window(ReadSequencer *rseq,
						  SMgrRelation smgr,
						  ForkNumber fork)
{
	ReadSequencerKey key = {smgr, fork};
	ReadSequencerTableEntry *entry;

	if (likely(entry = read_sequencer_table_lookup(rseq->routing_table, key)))
		return entry->window;

	/* Prefer to open a new window, while under max_windows. */
	if (read_sequencer_can_open_window(rseq))
		return read_sequencer_open_window(rseq, key);

	/*
	 * Otherwise reuse the least recently paused window.  Windows are pushed
	 * onto the head when paused, so the oldest is at the tail.
	 */
	if (!dclist_is_empty(&rseq->paused_windows))
	{
		ReadSequencerWindow *idle;

		idle = dclist_container(ReadSequencerWindow,
								paused_windows_node,
								dclist_tail_node(&rseq->paused_windows));
		read_sequencer_reopen_window(rseq, idle, key);
		Assert(idle->paused == false);

		return idle;
	}

	/*
	 * Failing that, any window whose sequencer is empty can be switched
	 * immediately, even if it isn't paused (for example because its stream
	 * hasn't called its callback since draining, or after a reset).  This is
	 * cheap compared to stalling the pipeline, and avoids depending on a
	 * particular stream's callback being called to make progress.
	 */
	for (ReadSequencerId id = 0; id < rseq->windows_count; ++id)
	{
		ReadSequencerWindow *window = &rseq->windows[id];

		/*
		 * Skip the window whose callback is running (it may be about to
		 * return the last block of its current relation), and any whose
		 * stream holds an 'ungot' block of its current relation.
		 */
		if (!window->closing &&
			window != rseq->in_callback &&
			block_sequencer_is_empty(window->sequencer) &&
			read_stream_can_switch_relation(window->stream))
		{
			read_sequencer_reopen_window(rseq, window, key);
			return window;
		}
	}

	return NULL;
}

static bool
read_sequencer_have_pending_block(ReadSequencer *rseq)
{
	bool result = rseq->pending.block != InvalidBlockNumber;

	if (result)
	{
		/* Only one of the two back-pressure reasons is active at a time. */
		Assert((rseq->pending.full_window != NULL) +
			   (rseq->pending.new_key.smgr != NULL) == 1);
	}
	else
	{
		/* Neither of the two back-pressure reasons is active. */
		Assert(rseq->pending.full_window == NULL &&
			   rseq->pending.new_key.smgr == NULL);
	}
	
	return result;
}

/*
 * Stop consuming block numbers and hold the given SMgrBlock until this window
 * has more space.
 */
static void
read_sequencer_begin_wait_for_space(ReadSequencer *rseq,
									ReadSequencerWindow *window,
									SMgrBlock smgr_block)
{
	Assert(smgr_block.block != InvalidBlockNumber);
	Assert(smgr_block.smgr == window->key.smgr);
	Assert(smgr_block.fork == window->key.fork);
	
	Assert(!read_sequencer_have_pending_block(rseq));
	Assert(!block_sequencer_put_block(window->sequencer, smgr_block.block));

	rseq->pending.full_window = window;
	rseq->pending.block = smgr_block.block;
}

static bool
read_sequencer_window_is_waiting_for_space(ReadSequencer *rseq,
										   ReadSequencerWindow *window)
{
	return rseq->pending.full_window == window;
}

static void
read_sequencer_end_wait_for_space(ReadSequencer *rseq,
								  ReadSequencerWindow *window)
{
	Assert(read_sequencer_have_pending_block(rseq));
	Assert(rseq->pending.full_window == window);

	rseq->pending.block = InvalidBlockNumber;
	rseq->pending.full_window = NULL;
}

/*
 * Stop consuming block numbers and hold the given SMgrBlock until a window
 * becomes empty and can switch to this smgr/fork and accept this block.
 */
static void
read_sequencer_begin_wait_for_empty_window(ReadSequencer *rseq,
										   SMgrBlock smgr_block)
{
	Assert(!read_sequencer_can_open_window(rseq));

	/* No empty windows on the paused list. */
	Assert(dclist_is_empty(&rseq->paused_windows));

	/* We can only hold one pending block at a time. */
	Assert(!read_sequencer_have_pending_block(rseq));

	Assert(smgr_block.block != InvalidBlockNumber);

	rseq->pending.new_key.smgr = smgr_block.smgr;
	rseq->pending.new_key.fork = smgr_block.fork;
	rseq->pending.block = smgr_block.block;

	/* Replay continues while we wait, so keep the SMgrRelation alive. */
	smgrpin(smgr_block.smgr);

	/* Count this bubble in the combining pipeline. */
	if (rseq->stats)
		rseq->stats->aggregate.drain_wait++;
}

static bool
read_sequencer_is_waiting_for_empty_window(ReadSequencer *rseq)
{
	if (rseq->pending.new_key.smgr)
		Assert(read_sequencer_have_pending_block(rseq));

	return rseq->pending.new_key.smgr != NULL;
}

static void
read_sequencer_end_wait_for_empty_window(ReadSequencer *rseq)
{
	Assert(read_sequencer_is_waiting_for_empty_window(rseq));

	smgrunpin(rseq->pending.new_key.smgr);
	rseq->pending.block = InvalidBlockNumber;
	rseq->pending.new_key.smgr = NULL;
}

/*
 * Try to make progress with a pending block outside any stream callback.
 * Returns true if there is no longer a pending block.
 */
static bool
read_sequencer_try_resolve_pending(ReadSequencer *rseq)
{
	if (!read_sequencer_have_pending_block(rseq))
		return true;

	if (rseq->pending.full_window)
	{
		ReadSequencerWindow *window = rseq->pending.full_window;

		if (!read_sequencer_put_block(rseq, window, rseq->pending.block))
			return false;
		read_sequencer_end_wait_for_space(rseq, window);
		if (window->paused)
			read_sequencer_resume_window(rseq, window);
	}
	else
	{
		ReadSequencerWindow *window;
		bool		ok PG_USED_FOR_ASSERTS_ONLY;

		window = read_sequencer_get_window(rseq,
										   rseq->pending.new_key.smgr,
										   rseq->pending.new_key.fork);
		if (window == NULL)
			return false;
		if (window->paused)
			read_sequencer_resume_window(rseq, window);
		ok = read_sequencer_put_block(rseq, window, rseq->pending.block);
		Assert(ok);
		read_sequencer_end_wait_for_empty_window(rseq);
	}

	return true;
}

static bool
read_sequencer_put_block(ReadSequencer *rseq,
						 ReadSequencerWindow *window,
						 BlockNumber block)
{
	if (likely(block_sequencer_put_block(window->sequencer, block)))
	{
		/* Record sequence of windows to pull buffers from. */
		read_sequencer_id_queue_enqueue(&rseq->next_buffer_queue,
										read_sequencer_window_id(rseq, window));
		return true;
	}
	return false;
}

/*
 * Consume one {smgr, fork, block} from the user's callback and push it into
 * the BlockSequencer for that {smgr, fork}.  Returns false if there is no
 * more space.
  */
static bool
read_sequencer_route_block(ReadSequencer *rseq)
{
	ReadSequencerWindow *window;
	SMgrBlock	smgr_block;

	/* Can't fetch another block if back-pressure is active. */
	Assert(!read_sequencer_have_pending_block(rseq));
	
	/* Ask the callback for its desired {smgr, fork, block}. */
	smgr_block = rseq->callback(rseq, rseq->callback_private_data);
	if (smgr_block.block == InvalidBlockNumber)
	{
		if (!rseq->paused)
			rseq->eof = true;
		return false;
	}

	/* Find a window to feed this block to. */
	window = read_sequencer_get_window(rseq, smgr_block.smgr, smgr_block.fork);
	if (unlikely(window == NULL))
	{
		read_sequencer_begin_wait_for_empty_window(rseq, smgr_block);
		return false;
	}

	if (unlikely(window->paused))
		read_sequencer_resume_window(rseq, window);

	/* Feed sequencer. */
	if (read_sequencer_put_block(rseq, window, smgr_block.block))
		return true;

	/* Sequencer is full. */
	read_sequencer_begin_wait_for_space(rseq, window, smgr_block);
	return false;
}

bool
read_sequencer_route_blocks(ReadSequencer *rseq)
{
	if (!read_sequencer_route_block(rseq))
		return false;

	/* ... and as many more as we can. */
	while (read_sequencer_route_block(rseq))
		;

	return true;
}

/*
 * Callback provided to each ReadStream.
 */
static BlockNumber read_sequencer_next_block_impl(ReadSequencerWindow *window);

/*
 * Callback provided to each ReadStream.  Records which window's callback is
 * running, so that read_sequencer_get_window() doesn't switch it.
 */
static BlockNumber
read_sequencer_next_block(ReadStream *stream,
						  void *callback_private_data,
						  void *per_buffer_data)
{
	ReadSequencerWindow *window = (ReadSequencerWindow *) callback_private_data;
	ReadSequencer *rseq = window->read_sequencer;
	ReadSequencerWindow *saved = rseq->in_callback;
	BlockNumber result;

	rseq->in_callback = window;
	result = read_sequencer_next_block_impl(window);
	rseq->in_callback = saved;

	return result;
}

static BlockNumber
read_sequencer_next_block_impl(ReadSequencerWindow *window)
{
	ReadSequencer *rseq = window->read_sequencer;
	BlockSequencerOut out;

	Assert(!window->paused);

	/* Common case: return block from window->sequencer. */
	out = block_sequencer_get_block(window->sequencer);
	if (likely(!out.window_low && out.block != InvalidBlockNumber))
		return out.block;

	/*
	 * A closing window receives no new blocks.  It just drains what's left,
	 * and then ends its stream (rather than pausing, which would put it back
	 * on the paused list for reuse).
	 */
	if (unlikely(window->closing))
		return out.block;

	/*
	 * If back-pressure was active because window filled up, it must now be
	 * under 75% full, so start filling windows again.  (It's remotely
	 * possible that it's under 75% full in terms of ranges but out of
	 * registers, in which case we'll just keep retrying.)
	 */
	if (read_sequencer_window_is_waiting_for_space(rseq, window) &&
		read_sequencer_put_block(rseq, window, rseq->pending.block))
	{
		read_sequencer_end_wait_for_space(rseq, window);
		Assert(out.block != InvalidBlockNumber);
	}

	/*
	 * If this window is empty, check if it is time to switch to another
	 * smgr/fork to process a pending block.  This happens when max_windows is
	 * too low, and causes degraded I/O combining.
	 */
	if (out.block == InvalidBlockNumber &&
		read_sequencer_is_waiting_for_empty_window(rseq))
	{
		BlockNumber block = rseq->pending.block;
		bool result;

		/* Switch to this {fork,smgr}. */
		read_sequencer_reopen_window(rseq, window, rseq->pending.new_key);

		/*
		 * Insert block and pull it back out again (needed to emit reassembly
		 * instructions).
		 */
		result = read_sequencer_put_block(rseq, window, block);
		Assert(result);
		out = block_sequencer_get_block(window->sequencer);
		Assert(out.block == block);

		read_sequencer_end_wait_for_empty_window(rseq);
	}

	/*
	 * Unless back-pressure is active, try to route more blocks into
	 * sequencers, and then try to get a block if we didn't succeed above.
	 */
	if (!read_sequencer_have_pending_block(rseq))
	{
		read_sequencer_route_blocks(rseq);
		if (out.block == InvalidBlockNumber)
			out = block_sequencer_get_block(window->sequencer);
	}

	/*
	 * If the window is still empty and the callback has not signaled EOF,
	 * tell the stream to stop looking ahead.
	 */
	if (out.block == InvalidBlockNumber && !rseq->eof)
		return read_sequencer_pause_window(rseq, window);

	/* Return block, or InvalidBlockNumber to end stream if we're at EOF. */
	return out.block;
}

ReadSequencer *
read_sequencer_begin(int flags,
					 int max_windows,
					 ReadSequencerBlockCB callback,
					 void *callback_private_data)
{
	ReadSequencer *rseq = palloc0_object(ReadSequencer);

	rseq->flags = flags;
	rseq->max_windows = max_windows;
	rseq->callback = callback;
	rseq->callback_private_data = callback_private_data;
	rseq->pending.full_window = NULL;
	rseq->pending.new_key = (ReadSequencerKey) {NULL};
	rseq->pending.block = InvalidBlockNumber;
	rseq->context = CurrentMemoryContext;
	read_sequencer_id_queue_init(&rseq->next_buffer_queue, 16);
	dclist_init(&rseq->paused_windows);
	rseq->routing_table = read_sequencer_table_create(rseq->context,
													  max_windows,
													  NULL);
	
	return rseq;
}

void
read_sequencer_end(ReadSequencer *rseq)
{
	/*
	 * Throw away all queued work, releasing pins.  This also destroys any
	 * windows that were already closing, and unpins old smgrs.
	 */
	read_sequencer_reset(rseq);
	Assert(rseq->windows_closing == 0);
	Assert(read_sequencer_id_queue_is_empty(&rseq->next_buffer_queue));

	/* Close remaining windows from the top down... */
	for (int id = rseq->windows_count - 1; id >= 0; --id)
		read_sequencer_close_window(rseq, &rseq->windows[id]);

	/* ... and destroy them by processing the messages that queued. */
	while (!read_sequencer_id_queue_is_empty(&rseq->next_buffer_queue))
		read_sequencer_process_invalidation(rseq);
	Assert(rseq->windows_count == 0);

	read_sequencer_table_destroy(rseq->routing_table);
	read_sequencer_id_queue_free(&rseq->next_buffer_queue);

	pfree(rseq);
}

static void
read_sequencer_process_invalidation(ReadSequencer *rseq)
{
	ReadSequencerId id;

	id = read_sequencer_id_queue_dequeue(&rseq->next_buffer_queue);
	Assert(id >= READ_SEQUENCER_MAX_WINDOWS);

	switch (id)
	{
	case RSEQ_INVAL_SMGR:
		smgrunpin((SMgrRelation) read_sequencer_dequeue_ptr(rseq));
		break;

	case RSEQ_INVAL_WINDOW:
		id = read_sequencer_id_queue_dequeue(&rseq->next_buffer_queue);
		read_sequencer_destroy_window(rseq, &rseq->windows[id]);
		break;

	default:
		pg_unreachable();
	}
}

Buffer
read_sequencer_next_buffer(ReadSequencer *rseq)
{
	ReadSequencerId id;
	ReadSequencerWindow *window;
	Buffer buffer;

	/*
	 * If back-pressure is active, try to resolve it here rather than relying
	 * on a particular stream's callback being called at the right time.  If
	 * we don't, the record that the pending block belongs to could reach the
	 * front of the queue with no buffer for it.
	 */
	if (unlikely(read_sequencer_have_pending_block(rseq)) &&
		read_sequencer_try_resolve_pending(rseq))
		read_sequencer_route_blocks(rseq);

	while (likely(!read_sequencer_id_queue_is_empty(&rseq->next_buffer_queue)))
	{
		id = read_sequencer_id_queue_peek(&rseq->next_buffer_queue);

		if (unlikely(id >= READ_SEQUENCER_MAX_WINDOWS))
		{
			read_sequencer_process_invalidation(rseq);
			continue;
		}

		read_sequencer_id_queue_dequeue(&rseq->next_buffer_queue);
		window = read_sequencer_window_for_id(rseq, id);

		/* XXX paused: why do I need this? */
		if (window->paused)
			read_sequencer_resume_window(rseq, window);
		buffer = assemble_read_stream_buffer(window->assembler, window->stream);

		Assert(buffer != InvalidBuffer ||
			   block_sequencer_is_empty(window->sequencer));
			
		return buffer;
	}

	return InvalidBuffer;
}

void
read_sequencer_reset(ReadSequencer *rseq)
{
	for (ReadSequencerId id = 0; id < rseq->windows_count; ++id)
	{
		ReadSequencerWindow *window = read_sequencer_window_for_id(rseq, id);

		read_stream_reset(window->stream);
		block_sequencer_reset(window->sequencer);
		buffer_assembler_reset(window->assembler);

		/* read_stream_reset() leaves the stream un-paused. */
		window->paused = false;
	}
	dclist_init(&rseq->paused_windows);

	/* Forget any pending block. */
	if (read_sequencer_is_waiting_for_empty_window(rseq))
		read_sequencer_end_wait_for_empty_window(rseq);
	else if (rseq->pending.full_window)
		read_sequencer_end_wait_for_space(rseq, rseq->pending.full_window);
	Assert(!read_sequencer_have_pending_block(rseq));

	rseq->eof = false;
	rseq->paused = false;

	/* Process invalidations, but throw everything else away. */
	while (!read_sequencer_id_queue_is_empty(&rseq->next_buffer_queue))
	{
		if (read_sequencer_id_queue_peek(&rseq->next_buffer_queue) <
			READ_SEQUENCER_MAX_WINDOWS)
			read_sequencer_id_queue_dequeue(&rseq->next_buffer_queue);
		else
			read_sequencer_process_invalidation(rseq);
	}
}

/*
 * Modify the maximum number of windows.  If
 * read_sequencer_set_stats_storage() has been called, max_windows must not
 * exceed the max_windows values provided there.
 */
void
read_sequencer_set_max_windows(ReadSequencer *rseq, int max_windows)
{

	Assert(max_windows > 0);
	Assert(max_windows <= lengthof(rseq->windows));
	Assert(rseq->stats == NULL || max_windows <= rseq->stats->max_windows);

	rseq->max_windows = max_windows;

	/*
	 * Shut down any excess windows in reverse order, to maintain the
	 * invariant that IDs [0..windows_count) are in use.
	 */
	for (int id = rseq->windows_count - 1; id >= max_windows; --id)
	{
		ReadSequencerWindow *window = read_sequencer_window_for_id(rseq, id);

		/* Closing windows are already at the top. */
		if (window->closing)
			continue;

		/* Can't close a window that a pending block is waiting for. */
		if (rseq->pending.full_window == window)
			break;

		read_sequencer_close_window(rseq, window);
	}
}

/*
 * Has this block been routed, but no read started for it yet?  That is, is
 * it in a BlockSequencer, or in a ReadStream's pending read or buffered block
 * number?
 *
 * xlogprefetcher.c uses this before calling StartLockBufferForRedo() for a
 * block that a later WAL record will initialize: if an earlier record's read
 * of the same block hasn't been started, it would be skipped because of
 * BM_RECOVERY_WILL_INIT, and the earlier record would see a page that isn't
 * valid.
 *
 * XXX This checks every window's stream, because a stream that was switched
 * to another relation can still have a pending read for the old one.  That
 * is O(windows) per call, which may be worth optimizing.
 */
bool
read_sequencer_block_is_unstarted(ReadSequencer *rseq,
								  SMgrRelation smgr,
								  ForkNumber fork,
								  BlockNumber block)
{
	ReadSequencerKey key = {smgr, fork};
	ReadSequencerTableEntry *entry;

	entry = read_sequencer_table_lookup(rseq->routing_table, key);
	if (entry && block_sequencer_contains(entry->window->sequencer, block))
		return true;

	/* The pending (back-pressure) block hasn't reached a sequencer yet. */
	if (read_sequencer_have_pending_block(rseq) &&
		rseq->pending.block == block &&
		((rseq->pending.full_window &&
		  rseq->pending.full_window->key.smgr == smgr &&
		  rseq->pending.full_window->key.fork == fork) ||
		 (rseq->pending.new_key.smgr == smgr &&
		  rseq->pending.new_key.fork == fork)))
		return true;

	for (ReadSequencerId id = 0; id < rseq->windows_count; ++id)
	{
		ReadSequencerWindow *window = &rseq->windows[id];

		if (read_stream_has_unstarted_block(window->stream, smgr, fork, block))
			return true;
	}

	return false;
}

SMgrBlock
read_sequencer_pause(ReadSequencer *rseq)
{
	rseq->paused = true;
	return InvalidSMgrBlock;
}

void
read_sequencer_resume(ReadSequencer *rseq)
{
	rseq->paused = false;
}

void
read_sequencer_reset_stats(ReadSequencer *rseq)
{
	if (!rseq->stats_enabled)
		return;

	LWLockAcquire(ReadSequencerStatsResetLock, LW_EXCLUSIVE);
	for (ReadSequencerId id = 0; id < rseq->windows_count; ++id)
	{
		ReadSequencerWindow *window;
		ReadSequencerStats *stats;

		if (!read_sequencer_id_in_use(rseq, id))
			continue;

		window = read_sequencer_window_for_id(rseq, id);
		stats = read_sequencer_window_stats(rseq, window);
		read_sequencer_zero_stats(stats);
	}
	LWLockRelease(ReadSequencerStatsResetLock);
}

void
read_sequencer_enable_stats(ReadSequencer *rseq, bool enabled)
{
	if (rseq->stats == NULL)
		return;

	rseq->stats_enabled = enabled;

	for (ReadSequencerId id = 0; id < rseq->windows_count; ++id)
	{
		ReadSequencerWindow *window;
		ReadSequencerStats *stats;

		if (!read_sequencer_id_in_use(rseq, id))
			continue;

		window = read_sequencer_window_for_id(rseq, id);
		stats = read_sequencer_window_stats(rseq, window);

		block_sequencer_enable_stats(window->sequencer,
									 enabled ? &stats->sequencer_stats : NULL);
		read_stream_enable_stats(window->stream,
								 enabled ? &stats->io_stats : NULL);
	}
}

/*
 * Provide storage memory for statistics.  This can be in shared memory,
 * allowing reading the statistics from other backends with the
 * read_sequencer_get_*_stats() functions.
 */
void
read_sequencer_set_stats_storage(ReadSequencer *rseq,
								 ReadSequencerStatsStorage *storage,
								 size_t max_windows)
{
	Assert(rseq->stats == NULL);
	Assert(rseq->windows_count == 0);

	storage->max_windows = max_windows;
	storage->windows_count = 0;
	rseq->stats = storage;
}

size_t
read_sequencer_read_stream_stats(ReadSequencerStats stats[],
								 ReadSequencerStatsStorage *storage)
{
	size_t		result;

	LWLockAcquire(ReadSequencerStatsResetLock, LW_SHARED);
	result = storage->windows_count;
	for (size_t i = 0; i < result; ++i)
		stats[i] = storage->windows[i];
	LWLockRelease(ReadSequencerStatsResetLock);

	return result;
}

void
read_sequencer_read_stats(ReadSequencerStats *stats,
						  ReadSequencerStatsStorage *storage)
{
	LWLockAcquire(ReadSequencerStatsResetLock, LW_SHARED);
	*stats = storage->aggregate;
	for (size_t i = 0; i < storage->windows_count; ++i)
		read_sequencer_accumulate_stats(stats, &storage->windows[i]);
	LWLockRelease(ReadSequencerStatsResetLock);
}
