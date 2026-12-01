/*-------------------------------------------------------------------------
 *
 * read_stream_pool.c
 *	  A pool that manages ReadStream objects, to read from any relation
 *
 * ReadStreamPool has an interface similar to ReadStream, but the
 * user-supplied callback returns {smgr, fork, block} instead of just a block.
 * The intended user is xlogprefetcher.c, which reads interleaving patterns of
 * blocks across many relations, and regions of relations.  For that reason,
 * each ReadStream also has reordering and de-duplication filters.
 *
 * When a block is identified by the callback, it is routed to a member of the
 * pool.  The least useful member is switched to the new relation if required,
 * without affecting IOs on the stream.  Before entering the ReadStream, the
 * block number passes through a BlockSequencer filter, which sorts and
 * deduplicates the sequence.
 *
 * When read_stream_pool_next_buffer() is called, a small 'output order' queue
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
 *	  src/backend/storage/aio/read_stream_pool.c
 *
 *-------------------------------------------------------------------------
 */
#include "postgres.h"

#include "catalog/pg_class.h"
#include "common/hashfn.h"
#include "lib/simplequeue.h"
#include "miscadmin.h"
#include "port/atomics.h"
#include "port/pg_bitutils.h"
#include "storage/block_sequencer.h"
#include "storage/buffer_assembler.h"
#include "storage/buffer_assembler_utils.h"
#include "storage/read_stream.h"
#include "storage/read_stream_pool.h"

/*
 * Initial queue sizes before reallocation is necessary.  These are bounded by
 * the lookahead distance.
 */
#define RSP_OUTPUT_QUEUE_SIZE				64
#define RSP_SWITCH_QUEUE_SIZE				16

/* Special value for switch queue. */
#define RSP_SWITCH_OP						InvalidBlockNumber

/*
 * The output queue remembers which stream to consume the next buffer from.
 * It also holds special instruction used to manage resource lifetimes that
 * must be sequenced with buffer consumption.
 *
 * XXX Would it be better to use (say) uint16_t for member ID, with special
 * escapes to encode the other ops?  Depends whether it's better to have a
 * queue 1/4 the size (uint16_t instructions should be enough?), or to skip an
 * array lookup.
 */
#define UINTPTR_C(n)						((uintptr_t) n)
#define RSP_OUTPUT_TAG_BITS					UINTPTR_C(2)
#define RSP_OUTPUT_TAG_MASK					((UINTPTR_C(1) << RSP_OUTPUT_TAG_BITS) - 1)
#define RSP_OUTPUT_PTR_MASK					(~RSP_OUTPUT_TAG_MASK)
#define RSP_OUTPUT_NEXT_MEMBER				UINTPTR_C(0)
#define RSP_OUTPUT_UNPIN					UINTPTR_C(1)
#define RSP_OUTPUT_DESTROY					UINTPTR_C(2)

static_assert((1 << (RSP_OUTPUT_TAG_BITS)) <= MAXIMUM_ALIGNOF,
			  "mcxt.c aligns pointers too strictly for output queue tags");

/* Shorthand for node->member. */
#define RSP_NM(x) dclist_container(ReadStreamPoolMember, node, x)

/* Queue for per-member relation switches and buffered blocks. */
DEFINE_ALLOCATING_SIMPLEQUEUE(read_stream_pool_switch, BlockNumber);

/* Queue type for read_stream_pool_next_buffer() routing and invalidation. */
DEFINE_ALLOCATING_SIMPLEQUEUE(read_stream_pool_output, uintptr_t);

typedef struct ReadStreamPoolMemberKey
{
	SMgrRelation smgr;
	ForkNumber	forknum;
} ReadStreamPoolMemberKey;

typedef struct ReadStreamPoolMember
{
	ReadStreamPoolMemberKey key;

	ReadStreamPool *pool;
	ReadStream *stream;
	BufferAccessStrategy strategy;

	dlist_node	node;
	bool		visited;
	bool		paused;
	bool		closed;

	BlockSequencer *sequencer;
	BufferAssembler *reassembler;
	read_stream_pool_switch switch_queue;

	ReadStreamPoolStats *stats;
} ReadStreamPoolMember;

typedef struct ReadStreamPoolMemberEntry
{
	ReadStreamPoolMemberKey key;
	ReadStreamPoolMember *member;
	int			status;
} ReadStreamPoolMemberEntry;

#define SH_PREFIX read_stream_pool_table
#define SH_ELEMENT_TYPE ReadStreamPoolMemberEntry
#define SH_KEY_TYPE ReadStreamPoolMemberKey
#define SH_KEY key
#define SH_EQUAL(table, a, b) ((a).smgr == (b).smgr && (a).forknum == (b).forknum)
#define SH_HASH_KEY(table, key) murmurhash64(((uintptr_t) (key).smgr) ^ (key).forknum)
#define SH_SCOPE static inline
#define SH_DECLARE
#define SH_DEFINE
#include "lib/simplehash.h"

typedef struct ReadStreamPool
{
	int			max_streams;
	int			flags;
	int			strategy_size_kb;
	MemoryContext context;

	IOLimiter  *io_limiter;

	ReadStreamPoolBlockCB callback;
	void	   *callback_private_data;

	read_stream_pool_output output_queue;

	read_stream_pool_table_hash *routing_table;
	ReadStreamPoolMember *hand;
	dclist_head open_members;
	dclist_head closed_members;
	bool		paused;
	bool		eof;

	struct
	{
		ReadStreamPoolStats *aggregated;
		ReadStreamPoolStats *storage;
		dlist_head	freelist;
		bool		enabled;
	}			stats;
} ReadStreamPool;

static BlockNumber read_stream_pool_next_block(ReadStream *stream,
											   void *callback_private_data,
											   void *per_buffer_data);

static void
read_stream_pool_member_enqueue_switch(ReadStreamPoolMember *member,
									   ReadStreamPoolMemberKey new_key)
{
	uintptr_t	smgr_value = (uintptr_t) new_key.smgr;

	read_stream_pool_switch_enqueue(&member->switch_queue, RSP_SWITCH_OP);
#if SIZEOF_VOID_P > 4
	read_stream_pool_switch_enqueue(&member->switch_queue, smgr_value >> 32);
#endif
	read_stream_pool_switch_enqueue(&member->switch_queue, smgr_value);
	read_stream_pool_switch_enqueue(&member->switch_queue, new_key.forknum);
}

static void
read_stream_pool_switch_enqueue_block(ReadStreamPoolMember *member,
									  BlockNumber blocknum)
{
	Assert(blocknum != RSP_SWITCH_OP);
	read_stream_pool_switch_enqueue(&member->switch_queue, blocknum);
}

static bool
read_stream_pool_switch_queue_is_empty(ReadStreamPoolMember *member)
{
	return read_stream_pool_switch_is_empty(&member->switch_queue);
}

static bool
read_stream_pool_switch_queue_has_block(ReadStreamPoolMember *member)
{
	Assert(!read_stream_pool_switch_queue_is_empty(member));
	return read_stream_pool_switch_peek(&member->switch_queue) !=
		RSP_SWITCH_OP;
}

static BlockNumber
read_stream_pool_switch_dequeue_block(ReadStreamPoolMember *member)
{
	Assert(read_stream_pool_switch_queue_has_block(member));
	return read_stream_pool_switch_dequeue(&member->switch_queue);
}

static ReadStreamPoolMemberKey
read_stream_pool_switch_dequeue_switch(ReadStreamPoolMember *member)
{
	ReadStreamPoolMemberKey key;
	uintptr_t	smgr_value;

	Assert(!read_stream_pool_switch_queue_has_block(member));

	read_stream_pool_switch_dequeue(&member->switch_queue);
	smgr_value = read_stream_pool_switch_dequeue(&member->switch_queue);
#if SIZEOF_VOID_P > 4
	smgr_value <<= 32;
	smgr_value |= read_stream_pool_switch_dequeue(&member->switch_queue);
#endif
	key.smgr = (SMgrRelation) smgr_value;
	key.forknum = read_stream_pool_switch_dequeue(&member->switch_queue);
	return key;
}

static void
read_stream_pool_output_enqueue_op(ReadStreamPool *pool, int tag, void *object)
{
	uintptr_t	value = (uintptr_t) object;

	/*
	 * Make sure pointer and tag bits don't stray out of their field.  That
	 * could happen with alignment/packing not from palloc(), but that isn't
	 * expected for the objects we accept here.  See also the static_assert
	 * about alignment.
	 */
	Assert((value & RSP_OUTPUT_TAG_MASK) == 0);
	Assert((tag & RSP_OUTPUT_PTR_MASK) == 0);
	value |= tag;

	read_stream_pool_output_enqueue(&pool->output_queue, value);
}

static void
read_stream_pool_output_enqueue_next_member(ReadStreamPool *pool,
											ReadStreamPoolMember *member)
{
	read_stream_pool_output_enqueue_op(pool, RSP_OUTPUT_NEXT_MEMBER, member);
}

static void
read_stream_pool_output_enqueue_unpin(ReadStreamPool *pool,
									  SMgrRelation smgr)
{
	read_stream_pool_output_enqueue_op(pool, RSP_OUTPUT_UNPIN, smgr);
}

static void
read_stream_pool_output_enqueue_destroy(ReadStreamPool *pool,
										ReadStreamPoolMember *member)
{
	read_stream_pool_output_enqueue_op(pool, RSP_OUTPUT_DESTROY, member);
}

static bool
read_stream_pool_output_queue_is_empty(ReadStreamPool *pool)
{
	return read_stream_pool_output_is_empty(&pool->output_queue);
}

static bool
read_stream_pool_output_queue_has(ReadStreamPool *pool, int tag)
{
	Assert(!read_stream_pool_output_queue_is_empty(pool));
	return (read_stream_pool_output_peek(&pool->output_queue) &
			RSP_OUTPUT_TAG_MASK) == tag;
}

static void *
read_stream_pool_output_dequeue_pointer(ReadStreamPool *pool)
{
	Assert(!read_stream_pool_output_queue_is_empty(pool));
	return (void *) (read_stream_pool_output_dequeue(&pool->output_queue) &
					 RSP_OUTPUT_PTR_MASK);
}

static ReadStreamPoolMember *
read_stream_pool_output_dequeue_next_member(ReadStreamPool *pool)
{
	Assert(read_stream_pool_output_queue_has(pool, RSP_OUTPUT_NEXT_MEMBER));
	return (ReadStreamPoolMember *) read_stream_pool_output_dequeue_pointer(pool);
}

static SMgrRelation
read_stream_pool_output_dequeue_smgr(ReadStreamPool *pool)
{
	Assert(read_stream_pool_output_queue_has(pool, RSP_OUTPUT_UNPIN));
	return (SMgrRelation) read_stream_pool_output_dequeue_pointer(pool);
}

static ReadStreamPoolMember *
read_stream_pool_output_dequeue_member(ReadStreamPool *pool)
{
	Assert(read_stream_pool_output_queue_has(pool, RSP_OUTPUT_DESTROY));
	return (ReadStreamPoolMember *)
		read_stream_pool_output_dequeue_pointer(pool);
}

static void
read_stream_pool_advance_hand(ReadStreamPool *pool)
{
	if (dclist_has_prev(&pool->open_members, &pool->hand->node))
		pool->hand = RSP_NM(dclist_prev_node(&pool->open_members,
											 &pool->hand->node));
	else
		pool->hand = RSP_NM(dclist_tail_node(&pool->open_members));
}

static ReadStreamPoolMember *
read_stream_pool_select_member(ReadStreamPool *pool)
{
	ReadStreamPoolMember *member;

	Assert(!dclist_is_empty(&pool->open_members));
	Assert(pool->hand);

	/*
	 * SIEVE replacement: Selection is like CLOCK, with different insertion
	 * location and visited flag (see read_stream_pool_add_open_member()). The
	 * distance between 'hand' and insertion point is variable, creating a
	 * probation zone that shrinks when the the pool has a high hit ratio and
	 * grows when the miss rate is high.
	 *
	 * XXX It might be better to keep an array of member pointers in an array
	 * and memmove() them to fill holes for CLOCK-like density, given the
	 * small expected size of this pool, not tested...
	 */
	while ((member = pool->hand)->visited)
	{
		member->visited = false;
		read_stream_pool_advance_hand(pool);
	}
	return member;
}

static void
read_stream_pool_add_open_member(ReadStreamPool *pool,
								 ReadStreamPoolMember *member)
{
	ReadStreamPoolMemberEntry *entry;
	bool		f;

	entry = read_stream_pool_table_insert(pool->routing_table, member->key, &f);
	Assert(!f);
	entry->member = member;

	/* SIEVE replacement: new items inserted at head with visited = false. */
	if (dclist_is_empty(&pool->open_members))
	{
		Assert(pool->hand == NULL);
		pool->hand = member;
	}
	member->visited = false;
	dclist_push_head(&pool->open_members, &member->node);
}

static void
read_stream_pool_delete_open_member(ReadStreamPool *pool,
									ReadStreamPoolMember *member)
{
	Assert(!member->closed);
	read_stream_pool_table_delete(pool->routing_table, member->key);
	dclist_delete_from(&pool->open_members, &member->node);

	if (dclist_is_empty(&pool->open_members))
		pool->hand = NULL;
	else if (pool->hand == member)
		read_stream_pool_advance_hand(pool);
}

static void
read_stream_pool_add_closed_member(ReadStreamPool *pool,
								   ReadStreamPoolMember *member)
{
	dclist_push_head(&pool->closed_members, &member->node);
	member->closed = true;
	if (member->stats)
		member->stats->closed = true;
}

static void
read_stream_pool_delete_closed_member(ReadStreamPool *pool,
									  ReadStreamPoolMember *member)
{
	Assert(member->closed);
	dclist_delete_from(&pool->closed_members, &member->node);
}

static void
read_stream_pool_aggregate_stats(ReadStreamPool *pool,
								 ReadStreamPoolStats * stats)
{
	pool->stats.aggregated->switches += stats->switches;
	pool->stats.aggregated->reorder_stats.clone += stats->reorder_stats.clone;
	AccumulateIOStats(&pool->stats.aggregated->io_stats,
					  &stats->io_stats);
}

static void
read_stream_pool_bind_stats(ReadStreamPoolMember *member,
							ReadStreamPoolStats * stats)
{
	Assert(!stats->in_use);

	member->stats = stats;

	member->stats->change_counter++;
	pg_write_barrier();

	memset(member->stats, 0, sizeof(*member->stats));
	member->stats->in_use = true;
	member->stats->rlocator = member->key.smgr->smgr_rlocator.locator;
	member->stats->forknum = member->key.forknum;
	pg_write_barrier();

	member->stats->change_counter++;
}

static void
read_stream_pool_rebind_stats(ReadStreamPool *pool,
							  ReadStreamPoolMember *member)
{
	Assert(member->stats->in_use);

	pool->stats.aggregated->change_counter++;
	member->stats->change_counter++;
	pg_write_barrier();

	/* Flush stats relating to previous relation. */
	read_stream_pool_aggregate_stats(pool, member->stats);

	memset(member->stats, 0, sizeof(*member->stats));
	member->stats->in_use = true;
	member->stats->rlocator = member->key.smgr->smgr_rlocator.locator;
	member->stats->forknum = member->key.forknum;
	pg_write_barrier();

	member->stats->change_counter++;
	pool->stats.aggregated->change_counter++;
}

static void
read_stream_pool_zero_stats(ReadStreamPoolStats * stats)
{
	stats->switches = 0;
	memset(&stats->reorder_stats, 0, sizeof(stats->reorder_stats));
	memset(&stats->io_stats, 0, sizeof(stats->io_stats));
}

static ReadStreamPoolStats *
read_stream_pool_allocate_stats(ReadStreamPool *pool)
{
	/* Client code didn't provide enough stats objects? */
	if (dlist_is_empty(&pool->stats.freelist))
		return NULL;

	return dlist_container(ReadStreamPoolStats,
						   freelist_node,
						   dlist_pop_head_node(&pool->stats.freelist));
}

static void
read_stream_pool_free_stats(ReadStreamPool *pool,
							ReadStreamPoolMember *member)
{
	pool->stats.aggregated->change_counter++;
	member->stats->change_counter++;
	pg_write_barrier();

	read_stream_pool_aggregate_stats(pool, member->stats);
	member->stats->in_use = false;
	pg_write_barrier();

	pool->stats.aggregated->change_counter++;
	member->stats->change_counter++;
	pg_write_barrier();

	dlist_push_head(&pool->stats.freelist, &member->stats->freelist_node);
}

static ReadStreamPoolMember *
read_stream_pool_open_member(ReadStreamPool *pool,
							 ReadStreamPoolMemberKey key)
{
	ReadStreamPoolMember *member;
	ReadStreamPoolStats *stats;
	MemoryContext old_context;

	/* Put the queue and the stream in the constructor context. */
	old_context = MemoryContextSwitchTo(pool->context);

	member = palloc_object(ReadStreamPoolMember);
	member->key = key;
	member->pool = pool;
	member->closed = false;
	member->paused = false;
	member->stats = NULL;
	read_stream_pool_switch_init(&member->switch_queue, RSP_SWITCH_QUEUE_SIZE);

	if (pool->strategy_size_kb < 0)
		member->strategy = NULL;
	else if (pool->strategy_size_kb == 0)
		member->strategy = GetAccessStrategy(BAS_BULKWRITE);
	else
		member->strategy = GetAccessStrategyWithSize(BAS_BULKWRITE,
													 pool->strategy_size_kb);

	member->reassembler = buffer_assembler_begin(BUFASM_FLAGS_DEFAULT);
	member->sequencer = block_sequencer_begin(BSEQ_FLAGS_DEFAULT,
											  member->reassembler);

	member->stream = read_stream_begin_smgr_relation(pool->flags,
													 member->strategy,
													 key.smgr,
													 RELPERSISTENCE_PERMANENT,
													 key.forknum,
													 read_stream_pool_next_block,
													 member,
													 0);
	if (pool->io_limiter)
		read_stream_bind_io_limiter(member->stream, pool->io_limiter);

	read_stream_pool_add_open_member(pool, member);

	/* Don't let recovery destroy it. */
	smgrpin(key.smgr);

	if ((stats = read_stream_pool_allocate_stats(pool)))
	{
		read_stream_pool_bind_stats(member, stats);
		if (pool->stats.enabled)
		{
			block_sequencer_enable_stats(member->sequencer,
										 &member->stats->reorder_stats);
			read_stream_enable_stats(member->stream, &member->stats->io_stats);
		}
	}

	MemoryContextSwitchTo(old_context);

	return member;
}

static ReadStreamPoolMember *
read_stream_pool_recycle_member(ReadStreamPool *pool,
								ReadStreamPoolMemberKey new_key)
{
	ReadStreamPoolMember *member = read_stream_pool_select_member(pool);
	ReadStreamPoolMemberKey old_key = member->key;

	/*
	 * Once currently queued input block numbers are drained, switch
	 * smgr/fork.  Block numbers inserted after this will be read from the new
	 * source.
	 */
	read_stream_pool_member_enqueue_switch(member, new_key);

	/*
	 * Once currently queued output is drained, it'll be safe to release the
	 * pin on the old smgr relation, since any in-flight I/O that needs to
	 * access that will be finished.
	 */
	read_stream_pool_output_enqueue_unpin(pool, old_key.smgr);

	/* Route future block numbers for new smgr/fork to this stream. */
	read_stream_pool_delete_open_member(pool, member);
	member->key = new_key;
	read_stream_pool_add_open_member(pool, member);

	/* Don't let recovery destroy it. */
	smgrpin(new_key.smgr);

	/*
	 * Note that the new relation/fork won't appear in the
	 * pg_stat_recovery_prefetch_streams view until the member processes the
	 * switch, and there could be more than one switch pending..
	 */

	return member;
}

static BlockNumber
read_stream_pool_pause_member(ReadStreamPoolMember *member)
{
	Assert(!member->paused);
	member->paused = true;
	if (member->stats)
		member->stats->paused = true;

	return read_stream_pause(member->stream);
}

static void
read_stream_pool_resume_member(ReadStreamPoolMember *member)
{
	Assert(member->paused);
	read_stream_resume(member->stream);
	member->paused = false;
	if (member->stats)
		member->stats->paused = false;
}

/*
 * Schedule destruction of a member after current IOs/buffers are
 * completed/consumed, and stop routing new input.
 */
static void
read_stream_pool_close_member(ReadStreamPool *pool, ReadStreamPoolMember *member)
{
	if (!member->paused)
		read_stream_pool_pause_member(member);
	read_stream_pool_output_enqueue_destroy(pool, member);
	read_stream_pool_delete_open_member(pool, member);
	read_stream_pool_add_closed_member(pool, member);
}

static void
read_stream_pool_destroy_member(ReadStreamPool *pool,
								ReadStreamPoolMember *member)
{
	Assert(member->closed);
	Assert(pool->hand != member);

	if (member->stats)
		read_stream_pool_free_stats(pool, member);
	read_stream_pool_delete_closed_member(pool, member);
	smgrunpin(member->key.smgr);
	FreeAccessStrategy(member->strategy);
	read_stream_pool_switch_free(&member->switch_queue);
	pfree(member);
}

static bool
read_stream_pool_can_open_another_member(ReadStreamPool *pool)
{
	/* Wait for closed members to be drained before allowing replacement. */
	if (dclist_count(&pool->open_members) +
		dclist_count(&pool->closed_members) < pool->max_streams)
		return true;

	/*
	 * Edge case: if the user sets max_streams to a low number while a lot of
	 * streams are in closed state waiting to be drained, there will be
	 * nothing to steal.  Guarantee progress in that case by allowing a
	 * replacement sooner.
	 */
	if (dclist_count(&pool->open_members) == 0)
		return true;

	return false;
}

static ReadStreamPoolMember *
read_stream_pool_get_member(ReadStreamPool *pool,
							SMgrRelation smgr,
							ForkNumber forknum)
{
	ReadStreamPoolMemberKey key = {smgr, forknum};
	ReadStreamPoolMemberEntry *entry;

	if (likely(entry = read_stream_pool_table_lookup(pool->routing_table, key)))
	{
		entry->member->visited = true;
		return entry->member;
	}

	if (read_stream_pool_can_open_another_member(pool))
		return read_stream_pool_open_member(pool, key);

	return read_stream_pool_recycle_member(pool, key);
}

/*
 * Consume one relation/forkn/block from the registered callback and find,
 * make or recycle a stream to route it to.  Remember the sequence of streams
 * that we eventually need to consume buffers from.
 */
bool
read_stream_pool_route_block(ReadStreamPool *pool)
{
	SMgrBlock	smgr_block;
	ReadStreamPoolMember *member;

	/* Ask the callback for a {smgr, fork, block}. */
	smgr_block = pool->callback(pool, pool->callback_private_data);
	if (smgr_block.block == InvalidBlockNumber)
	{
		if (!pool->paused)
			pool->eof = true;
		return false;
	}

	/*
	 * Find member to route this block to.  This might cause a member to
	 * switch to a new relation/fork.
	 */
	member = read_stream_pool_get_member(pool,
										 smgr_block.smgr,
										 smgr_block.fork);

	/* Tell read_stream_pool_next_buffer() to consume from this member next. */
	read_stream_pool_output_enqueue_next_member(pool, member);

	/*
	 * If we had previously paused look-ahead for this member because we ran
	 * out of data, it is time to resume.
	 */
	if (member->paused)
		read_stream_pool_resume_member(member);

	/*
	 * If no relation switch is pending, push the block directly into its
	 * sequencer.  This returns false if the sequencer window is full.
	 */
	if (likely(read_stream_pool_switch_queue_is_empty(member)))
		return block_sequencer_put_block(member->sequencer, smgr_block.block);

	/* A relation/fork switch is pending, so buffer the block after it. */
	read_stream_pool_switch_enqueue_block(member, smgr_block.block);
	return true;
}

/*
 * Callback provided to each ReadStream.
 */
static BlockNumber
read_stream_pool_next_block(ReadStream *stream,
							void *callback_private_data,
							void *per_buffer_data)
{
	ReadStreamPoolMember *member = (ReadStreamPoolMember *) callback_private_data;
	BlockSequencerOut out;

	/*
	 * In terms of flow control simplicity, it's tempting to have
	 * ReadStreamPool fill all the BlockSequencers up, and then each
	 * ReadStream could simply consume from its own BlockSequence in this
	 * callback and pause when it runs out, awaiting a refill.  Unfortunately
	 * that doesn't work as well: the BlockSequencer window shrinks, losing
	 * valuable merging and cloning opportunities.
	 *
	 * The approach taken here is to route blocks to all members, when any one
	 * member's ReadStream is trying to read ahead, pausing when any
	 * BlockSequencer is too full.
	 *
	 * This approach attempts to provide ReadStream's usual heuristics in
	 * recovery.
	 *
	 * XXX Maybe an alternative ReadStream API could help, same underlying
	 * algorithm but not based on callbacks?
	 */
	for (;;)
	{
		/*
		 * Check for switch instructions, and any blocks that are buffered
		 * behind it.  This double-buffering can be avoiding by configuring
		 * more streams.
		 */
		while (unlikely(!read_stream_pool_switch_queue_is_empty(member)))
		{
			ReadStreamPoolMemberKey new_key;
			BlockNumber block;

			/*
			 * Drain blocks for new relation/fork into the sequencer.  These
			 * blocks *follow* a switch command, but we check first because we
			 * might not have got them all last time due to space.
			 */
			while (read_stream_pool_switch_queue_has_block(member))
			{
				block = read_stream_pool_switch_dequeue_block(member);
				if (!block_sequencer_put_block(member->sequencer, block))
					break;
			}

			/*
			 * A switch instruction follows.  First, make sure we've drained
			 * the sequencer of blocks for the current relation/fork.
			 */
			block = block_sequencer_get_block(member->sequencer);
			if (block != InvalidBlockNumber)
				return block;

			/* Blocks queued after this are in the new relation/fork. */
			new_key = read_stream_pool_switch_dequeue_switch(member);
			read_stream_switch_smgr_relation(member->stream,
											 new_key.smgr,
											 RELPERSISTENCE_PERMANENT,
											 new_key.forknum);

			/* Configure stats to track new relation/fork. */
			if (member->stats)
			{
				read_stream_pool_rebind_stats(member->pool, member);
				member->stats->switches++;
			}
		}

		/* Try to consume a block from the sequencer. */
		out = block_sequencer_get_block_and_trigger(member->sequencer);

		/* Does it want more data? */
		if (unlikely(out.window_low && !member->pool->eof))
		{
			/* Feed as many sequencers as we can, but perhaps not our own. */
			elog(LOG, "BEGIN LOOP");
			while (read_stream_pool_route_block(member->pool))
				;
			elog(LOG, "END LOOP");

			/* Have to process switch commands before accepting new blocks. */
			if (out.block == InvalidBlockNumber)
			{
				if (!read_stream_pool_switch_queue_is_empty(member))
					continue;
				out = block_sequencer_get_block_and_trigger(member->sequencer);
			}
		}

		if (out.block != InvalidBlockNumber)
			return out.block;
		break;
	}

	/* Waiting for more data or space. */
	if (!member->pool->eof)
		return read_stream_pool_pause_member(member);

	return InvalidBlockNumber;
}

ReadStreamPool *
read_stream_pool_begin(int flags,
					   int max_streams,
					   int strategy_size_kb,
					   ReadStreamPoolBlockCB callback,
					   void *callback_private_data)
{
	ReadStreamPool *pool = palloc_object(ReadStreamPool);

	pool->max_streams = max_streams;
	pool->strategy_size_kb = strategy_size_kb;
	pool->callback = callback;
	pool->callback_private_data = callback_private_data;
	pool->stats.aggregated = NULL;
	pool->stats.storage = NULL;
	pool->stats.enabled = false;
	pool->context = CurrentMemoryContext;
	pool->io_limiter = NULL;
	pool->hand = NULL;
	pool->eof = false;
	read_stream_pool_output_init(&pool->output_queue, RSP_OUTPUT_QUEUE_SIZE);
	dclist_init(&pool->open_members);
	dclist_init(&pool->closed_members);
	dlist_init(&pool->stats.freelist);
	pool->routing_table = read_stream_pool_table_create(pool->context,
														max_streams,
														NULL);

	return pool;
}

void
read_stream_pool_end(ReadStreamPool *pool)
{
	dclist_head *list = &pool->open_members;

	while (!dclist_is_empty(list))
		read_stream_pool_close_member(pool, RSP_NM(dclist_head_node(list)));

	read_stream_pool_reset(pool);

	Assert(dclist_is_empty(&pool->open_members));
	Assert(dclist_is_empty(&pool->closed_members));

	read_stream_pool_table_destroy(pool->routing_table);
	read_stream_pool_output_free(&pool->output_queue);
	pfree(pool);
}

/*
 * Process invalidations that are synchronized with buffer consumptions,
 * to manage object lifetimes correctly.
 */
static void
read_stream_pool_process_invalidation(ReadStreamPool *pool)
{
	if (read_stream_pool_output_queue_has(pool, RSP_OUTPUT_DESTROY))
	{
		ReadStreamPoolMember *member;

		/* Pool is being downsized after draining this member. */
		member = read_stream_pool_output_dequeue_member(pool);
		read_stream_pool_destroy_member(pool, member);
	}
	else if (read_stream_pool_output_queue_has(pool, RSP_OUTPUT_UNPIN))
	{
		SMgrRelation smgr;

		/* No more in-progress IOs on this relation. */
		smgr = read_stream_pool_output_dequeue_smgr(pool);
		smgrunpin(smgr);
	}
	else
	{
		pg_unreachable();
	}
}

Buffer
read_stream_pool_next_buffer(ReadStreamPool *pool)
{
	ReadStreamPoolMember *member;

	while (!read_stream_pool_output_queue_is_empty(pool))
	{
		/* Which member provides the next buffer? */
		if (likely(read_stream_pool_output_queue_has(pool, RSP_OUTPUT_NEXT_MEMBER)))
		{
			member = read_stream_pool_output_dequeue_next_member(pool);
			return assemble_read_stream_buffer(member->reassembler,
											   member->stream);
		}

		/* Anything else in the queue is an invalidation command. */
		read_stream_pool_process_invalidation(pool);
	}

	return InvalidBuffer;
}

void
read_stream_pool_reset(ReadStreamPool *pool)
{
	ReadStreamPoolMember *member;
	dlist_iter	iter;

	/* Complete IOs and release buffers in all streams. */
	dclist_foreach(iter, &pool->open_members)
	{
		member = RSP_NM(iter.cur);
		read_stream_reset(member->stream);
		block_sequencer_reset(member->sequencer);
		buffer_assembler_reset(member->reassembler);
	}
	dclist_foreach(iter, &pool->closed_members)
	{
		member = RSP_NM(iter.cur);
		read_stream_reset(member->stream);
		block_sequencer_reset(member->sequencer);
		buffer_assembler_reset(member->reassembler);
	}

	/* Drain output queue, processing only invalidations. */
	while (!read_stream_pool_output_queue_is_empty(pool))
	{
		if (likely(read_stream_pool_output_queue_has(pool, RSP_OUTPUT_NEXT_MEMBER)))
			read_stream_pool_output_dequeue_next_member(pool);	/* discard */
		else
			read_stream_pool_process_invalidation(pool);
	}
}

/*
 * Bind current and future streams to an IOLimiter.
 */
void
read_stream_pool_bind_io_limiter(ReadStreamPool *pool, IOLimiter *io_limiter)
{
	ReadStreamPoolMember *member;
	dlist_iter	iter;

	pool->io_limiter = io_limiter;
	dclist_foreach(iter, &pool->open_members)
	{
		member = RSP_NM(iter.cur);
		read_stream_bind_io_limiter(member->stream, io_limiter);
	}
}

/*
 * Modify the maximum number of streams.  If set to a lower number, the least
 * recently used streams will be closed.  They won't actual be destroyed until
 * we're sure that all buffers and IOs are drained.
 */
void
read_stream_pool_set_max_streams(ReadStreamPool *pool, int max_stream)
{
	ReadStreamPoolMember *member;

	pool->max_streams = max_stream;

	while (dclist_count(&pool->open_members) > max_stream)
	{
		member = read_stream_pool_select_member(pool);
		read_stream_pool_close_member(pool, member);
	}
}

SMgrBlock
read_stream_pool_pause(ReadStreamPool *pool)
{
	/* elog(LOG, "read_stream_pool_pause()"); */
	pool->paused = true;
	return InvalidSMgrBlock;
}

void
read_stream_pool_resume(ReadStreamPool *pool)
{
	/* elog(LOG, "read_stream_pool_resume()"); */
	pool->paused = false;
}

void
read_stream_pool_reset_stats(ReadStreamPool *pool)
{
	ReadStreamPoolMember *member;
	dlist_iter	iter;

	if (!pool->stats.enabled)
		return;

	pool->stats.aggregated->change_counter++;
	pg_write_barrier();

	read_stream_pool_zero_stats(pool->stats.aggregated);

	dclist_foreach(iter, &pool->open_members)
	{
		member = RSP_NM(iter.cur);
		if (member->stats)
		{
			member->stats->change_counter++;
			pg_write_barrier();
			read_stream_pool_zero_stats(member->stats);
			pg_write_barrier();
			member->stats->change_counter++;
		}
	}
	dclist_foreach(iter, &pool->closed_members)
	{
		member = RSP_NM(iter.cur);
		if (member->stats)
		{
			member->stats->change_counter++;
			pg_write_barrier();
			read_stream_pool_zero_stats(member->stats);
			pg_write_barrier();
			member->stats->change_counter++;
		}
	}

	pg_write_barrier();
	pool->stats.aggregated->change_counter++;
}

void
read_stream_pool_enable_stats(ReadStreamPool *pool, bool enabled)
{
	ReadStreamPoolMember *member;
	dlist_iter	iter;

	Assert(!enabled || pool->stats.storage);

	pool->stats.enabled = enabled;
	dclist_foreach(iter, &pool->open_members)
	{
		member = RSP_NM(iter.cur);
		block_sequencer_enable_stats(member->sequencer,
									 enabled && member->stats ?
									 &member->stats->reorder_stats : NULL);
		read_stream_enable_stats(member->stream,
								 enabled && member->stats ?
								 &member->stats->io_stats : NULL);
	}
	dclist_foreach(iter, &pool->closed_members)
	{
		member = RSP_NM(iter.cur);
		block_sequencer_enable_stats(member->sequencer,
									 enabled && member->stats ?
									 &member->stats->reorder_stats : NULL);
		read_stream_enable_stats(member->stream,
								 enabled && member->stats ?
								 &member->stats->io_stats : NULL);
	}
}

/*
 * Register an array of stats objects to allow statistics gathering.
 * read_stream_pool_enable_stats() can then be called to turn statistics on
 * and off, and read_stream_pool_get_*_stats() can read the safely from
 * storage through shared memory.  nstats should be at least max_streams + 1.
 */
void
read_stream_pool_set_stats_storage(ReadStreamPool *pool,
								   ReadStreamPoolStats storage[],
								   size_t nstats)
{
	Assert(pool->stats.storage == NULL);

	/* Take the first one for the aggregated stats. */
	Assert(pool->stats.aggregated == NULL);
	pool->stats.aggregated = &storage[0];

	/* Put all these objects on the free list. */
	pool->stats.storage = storage;
	for (size_t i = 1; i < nstats; ++i)
	{
		storage[i].in_use = false;
		dlist_push_tail(&pool->stats.freelist, &storage[i].freelist_node);
	}

	pg_write_barrier();
}

static bool
read_stream_pool_copy_stream_stats(ReadStreamPoolStats * dst,
								   ReadStreamPoolStats * src)
{
	for (;;)
	{
		uint64_t	change_counter = src->change_counter;

		pg_read_barrier();
		*dst = *src;
		pg_read_barrier();

		if (change_counter == src->change_counter)
			break;

		CHECK_FOR_INTERRUPTS();
	}

	return dst->in_use;
}

size_t
read_stream_pool_get_stream_stats(ReadStreamPoolStats stats_out[],
								  ReadStreamPoolStats storage[],
								  size_t nstats)
{
	size_t		result = 0;

	for (size_t i = 1; i < nstats; ++i)
		if (read_stream_pool_copy_stream_stats(&stats_out[result], &storage[i]))
			result++;

	return result;
}

void
read_stream_pool_get_aggregated_stats(ReadStreamPoolStats * stats_out,
									  ReadStreamPoolStats storage[],
									  size_t nstats)
{
	for (;;)
	{
		uint64_t	change_counter = storage[0].change_counter;

		pg_read_barrier();

		/* Copy pool->stats.aggregated. */
		*stats_out = storage[0];

		/* Add the stream stats that haven't been flushed yet. */
		for (size_t i = 1; i < nstats; ++i)
		{
			ReadStreamPoolStats tmp;

			if (read_stream_pool_copy_stream_stats(&tmp, &storage[i]))
			{
				stats_out->reorder_stats.clone += tmp.reorder_stats.clone;
				AccumulateIOStats(&stats_out->io_stats, &tmp.io_stats);
			}
		}
		pg_read_barrier();

		if (storage[0].change_counter == change_counter)
			break;

		CHECK_FOR_INTERRUPTS();
	}
}
