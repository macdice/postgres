/*-------------------------------------------------------------------------
 *
 * block_sequencer.c
 *	  Partial sort and unique for block streams.
 *
 * Prepares streams of blocks for potential I/O, and removes duplicates.  It
 * sorts blocks into ranges of up to BSEQ_MAX_BLOCKS with no duplicates,
 * within a sliding window.  The size of the window increases when blocks are
 * accepted, and decreases when sequenced blocks are consumed.  The window can
 * be kept inside an ideal target size by checking return values.
 *
 * Optionally, it also feeds instructions to a BufferAssembler that will
 * perform the reverse transformation on a stream of buffers read in sequenced
 * block order.
 *
 * A simple example showing reordering and deduplication:
 *
 *   block_sequencer_put_block(): 3, 11, 10, 10, 1, 2, 2
 *	 block_sequencer_get_block(): 1, 2, 3, 10, 11
 *
 * A BufferAssembler reassembling a buffer stream to match:
 *
 *	 buffer_assembler_put(): b(1), b(2), b(3), b(10), b(11)
 *	 buffer_assembler_get(): b(3), b(11), b(10), b(1), b(2), b(2)
 *
 * Alternatively, it can work in buffer mode, in which case it sorts pinned
 * buffers from the same relation/fork by buffer:
 *
 *   block_sequencer_put_buffer(): b(3), b(11), b(10), b(1), b(2), b(3)
 *	 block_sequencer_get_buffer(): b(1), b(2), b(3), b(10), b(11)
 *
 * Input stage: _put_block()
 * =========================
 *
 * Each block is either comnined with an exist range, or forms a new one:
 *
 * - add suffix:       [.|.|*]
 * - add prefix:           [*|.|.]
 * - clone block:        [.|+|.]
 * - new range:            [*]
 *
 * If expanding a range fills a hole between existing ranges, they are merged:
 *
 * - before:           [.|.] [.|.|.]
 * - add suffix:       [.|.|*]
 * - merge:            [.|.|.|.|.|.]
 *
 * Merges always move blocks from a range that was created later to a range
 * that was created earlier, so that delay is bounded.
 *
 * When a BufferAssembler is attached, the original order is recorded in
 * reassembly.steps, and remains until _get_block() has emitted all
 * instructions relating to the block.
 *
 * Output stage: _get_block()
 * ==========================
 *
 * block_sequencer_get_block(sequencer) consumes the lowest block number from
 * the oldest range, narrowing the combining window.  If a BufferAssembler is
 * attached, this stage incrementally feeds instructions to it.
 *
 * Portions Copyright (c) 1996-2026, PostgreSQL Global Development Group
 * Portions Copyright (c) 1994, Regents of the University of California
 *
 * src/backend/storage/aio/block_sequencer.c
 *
 *-------------------------------------------------------------------------
 */

#include "postgres.h"
#include "lib/simplequeue.h"
#include "common/pg_prng.h"
#include "port/pg_bitutils.h"
#include "storage/block.h"
#include "storage/block_sequencer.h"
#include "storage/buffer_assembler.h"
#include "storage/bufmgr.h"

/*
 * Cap on the number of groups.  This includes closed groups that haven't been
 * reclaimed yet, so it should be higher than BSEQ_MAX_RANGES.
 */
#define BSEQ_MAX_GROUPS 64

/*
 * Cap on the number of ranges.  This should be a relatively small number for
 * fast searching.
 *
 * XXX When no I/O is needed, it's not great if we waste too many cycles
 * searching ranges.  On the other hand deduplication saves a lot of cycles
 * even without I/O, so it might actually be worth going bigger?
 */
#define BSEQ_MAX_RANGES 32

/*
 * Cap on the number of blocks in each group.
 *
 * A good number should be not too big, because that makes merging impossible
 * with a small number of registers, but not too small because that requires a
 * lot more ranges.
 */
#define BSEQ_MAX_BLOCKS 16

#define BSEQ_GROUPS_MASK (BSEQ_MAX_GROUPS - 1)

#define BSEQ_INVALID_GROUP ((BlockSequencerGroupIndex) -1)
#define BSEQ_INVALID_RANGE ((BlockSequencerRangeIndex) -1)
#define BSEQ_DEFERRED_REGISTER (BUFASM_INVALID_REGISTER - 1)

/* Flags accepted by block_sequencer_ensure_space(). */
#define BSEQ_RES_REGISTER		(1 << 0)
#define BSEQ_RES_GROUP			(1 << 1)
#define BSEQ_RES_RANGE			(1 << 2)

/*
 * Align dense range arrays on cache lines.  Even if we don't benefit from
 * auto-vectorization, it's better not to cross cache line boundaries.
 */
#define BSEQ_RANGE_ALIGN PG_CACHE_LINE_SIZE

/*
 * XXX None of this is tuned/tested much, just an idea...  the uncertainty of
 * code gen makes me think that it might be better to use port/simd.h?
 */
#if defined(__AVX2__)
#define BSEQ_RANGE_ROUND (256 / 8 / sizeof(BlockNumber))
#define BSEQ_BREAK_UNLESS_VECTORIZABLE
#elif defined(USE_SSE2) || defined(USE_NEON)
#define BSEQ_RANGE_ROUND (128 / 8 / sizeof(BlockNumber))
#define BSEQ_BREAK_UNLESS_VECTORIZABLE
#else
#define BSEQ_RANGE_ROUND 1
#define BSEQ_BREAK_UNLESS_VECTORIZABLE break
#endif

/* Make sure that rounding up can't read-past-end. */
static_assert(BSEQ_MAX_GROUPS % BSEQ_RANGE_ROUND == 0,
			  "BSEQ_MAX_GROUPS must be a multiple of BSEQ_RANGE_ROUND");

/* Types used for various indexes.  Deliberately narrow, for density. */
typedef uint8 BlockSequencerRangeIndex;
typedef int8 BlockSequencerGroupIndex;
typedef uint16 BlockSequencerBlockIndex;

/*
 * A group of contiguous blocks, queued in order of creation.
 */
typedef struct BlockSequencerGroup
{
	/*
	 * Range index, or BSEQ_INVALID_RANGE if this group has been closed and
	 * its blocks moved into another group.
	 */
	BlockSequencerRangeIndex range;

	/*
	 * When reassembly is active, we need space to record the register for
	 * each block so that we can reorder or clone it.  Otherwise we don't
	 * need any per-block state, since the user only wants the optimized
	 * block stream.
	 */
	BlockSequencerBlockIndex first_register;
	BufferAssemblerRegister registers[BSEQ_MAX_BLOCKS];
} BlockSequencerGroup;

/* Result of block_sequencer_combine(). */
typedef struct BlockSequencerCombineResult
{
	enum
	{
		BSEQ_COMBINE_NOT_FOUND,
		BSEQ_COMBINE_CLONE,
		BSEQ_COMBINE_PREFIX,
		BSEQ_COMBINE_SUFFIX,
	}			match;
	BlockSequencerRangeIndex range;
} BlockSequencerCombineResult;

/*
 * An entry queued at _put_block() time, to be converted to the
 * BufferAssembler instructions at _get_block() time.
 */
typedef struct BlockSequenceReassemblyStep
{
#ifdef USE_ASSERT_CHECKING
	BlockNumber block;
#endif

	BufferAssemblerRegister reg;
	
	/*
	 * If reg == BSEQ_DEFERRED_REGISTER, reassembly looks the outcome up where
	 * and releases a reference on group.
	 */
	BlockSequencerGroupIndex group;
	BlockSequencerBlockIndex index;
}			BlockSequenceReassemblyStep;

DEFINE_ALLOCATING_SIMPLEQUEUE(block_sequencer_reassembly_queue,
							  BlockSequenceReassemblyStep);

typedef struct BlockSequencer
{
	/*
	 * Queue of groups, in creation order.
	 *
	 * The append group is the newest open group, and always behind prod.
	 * Register allocation is deferred when blocks are appended to this group,
	 * because input order == projected sequencing order.  If a defererred
	 * allocation block is not reordered before _get_block() removes it from
	 * the window, no register is ever allocated, reducing register pressure
	 * in a somewhat common case.
	 *
	 * The 'cons[ume]' group is the oldest open group, from which _get_block()
	 * consumes the lowest block.
	 */
	struct
	{
		BlockSequencerGroupIndex prod;
		BlockSequencerGroupIndex append;
		BlockSequencerGroupIndex cons;
		BlockSequencerGroup data[BSEQ_MAX_GROUPS];
	}			groups;

	/*
	 * Dense arrays of block range boundaries.  Every open group has its first
	 * and final block number stored at the index identified by
	 * group_p->range, and ranges.group[range] points back to the group.  Note
	 * that range indexes change when a group is closed, to get rid of holes.
	 */
	struct
	{
		BlockSequencerRangeIndex count;
		BlockSequencerGroupIndex group[BSEQ_MAX_GROUPS];
		alignas(BSEQ_RANGE_ALIGN) BlockNumber first[BSEQ_MAX_RANGES];
		alignas(BSEQ_RANGE_ALIGN) BlockNumber final[BSEQ_MAX_RANGES];
	}			ranges;

	/*
	 * If a BufferAssembler is attached, this state is used to build
	 * instructions to feed it.
	 */
	struct
	{
		BufferAssembler *assembler;
		uint64		free_registers;
		uint64		live_registers;
		uint16		register_refs[BUFASM_MAX_REGISTERS];
		block_sequencer_reassembly_queue steps;
	}			reassembly;

	BlockSequencerStats *stats;
} BlockSequencer;

static BlockNumber
			block_sequencer_get_block_internal(BlockSequencer *sequencer);

/*
 * Create a new BlockSequencer.
 */
BlockSequencer *
block_sequencer_begin(int flags, BufferAssembler *reassembler)
{
	BlockSequencer *sequencer;

	/* Note that member over-alignment propagates to the struct. */
	sequencer = palloc_aligned(sizeof(BlockSequencer),
							   alignof(BlockSequencer),
							   0);

	sequencer->stats = NULL;
	sequencer->reassembly.assembler = reassembler;
	if (sequencer->reassembly.assembler)
		block_sequencer_reassembly_queue_init(&sequencer->reassembly.steps,
											  16);

	block_sequencer_reset(sequencer);

	return sequencer;
}

void
block_sequencer_reset(BlockSequencer *sequencer)
{
	sequencer->groups.prod = 0;
	sequencer->groups.cons = 0;
	sequencer->groups.append = 0;
	sequencer->ranges.count = 0;

	/* Group slots that have never been used must not look open. */
	for (int i = 0; i < BSEQ_MAX_GROUPS; ++i)
	{
		sequencer->groups.data[i].range = BSEQ_INVALID_RANGE;
		sequencer->ranges.group[i] = BSEQ_INVALID_GROUP;
	}

	for (BlockSequencerRangeIndex i = 0; i < BSEQ_MAX_RANGES; ++i)
	{		
		/*
		 * These must hold InvalidBlockNumber when not in use because
		 * BSEQ_RANGE_ROUND allows reading past ranges.count.
		 */
		sequencer->ranges.group[i] = BSEQ_INVALID_GROUP;
		sequencer->ranges.first[i] = InvalidBlockNumber;
		sequencer->ranges.final[i] = InvalidBlockNumber;
	}

	if (sequencer->reassembly.assembler)
	{
		sequencer->reassembly.free_registers = UINT64_MAX;
		sequencer->reassembly.live_registers = 0;
		for (int i = 0; i < BUFASM_MAX_REGISTERS; ++i)
			sequencer->reassembly.register_refs[i] = 0;
		block_sequencer_reassembly_queue_reset(&sequencer->reassembly.steps);
	}

	if (sequencer->stats)
		*sequencer->stats = (BlockSequencerStats) {0};
}

void
block_sequencer_end(BlockSequencer *sequencer)
{
	//block_sequencer_overflow_queue_free(&sequencer->overflow_queue);

	if (sequencer->reassembly.assembler)
		block_sequencer_reassembly_queue_free(&sequencer->reassembly.steps);

	pfree(sequencer);
}

static int
block_sequencer_register_count_free(BlockSequencer *sequencer)
{
	return pg_popcount64(sequencer->reassembly.free_registers);
}

static BufferAssemblerRegister
block_sequencer_register_allocate(BlockSequencer *sequencer)
{
	BufferAssemblerRegister reg;

	/* Would need to switch to an array if this is exceeded. */
	static_assert(sizeof(sequencer->reassembly.free_registers) * 8 >= BUFASM_MAX_REGISTERS,
				  "need wider bitmaps to track registers");

	Assert(sequencer->reassembly.assembler);

	/* Callers must check block_sequencer_register_count_free() first. */
	Assert(sequencer->reassembly.free_registers != 0);

	reg = pg_rightmost_one_pos64(sequencer->reassembly.free_registers);
	sequencer->reassembly.free_registers &= ~(UINT64_C(1) << reg);
	sequencer->reassembly.live_registers &= ~(UINT64_C(1) << reg);

	Assert(sequencer->reassembly.register_refs[reg] == 0);
	sequencer->reassembly.register_refs[reg] = 1;

	return reg;
}

static void
block_sequencer_register_release(BlockSequencer *sequencer,
								 BufferAssemblerRegister reg)
{
	Assert(sequencer->reassembly.register_refs[reg] > 0);
	if (--sequencer->reassembly.register_refs[reg] == 0)
	{
		sequencer->reassembly.free_registers |= UINT64_C(1) << reg;
		sequencer->reassembly.live_registers &= ~(UINT64_C(1) << reg);
	}
}

static void
block_sequencer_register_set_store_emitted(BlockSequencer *sequencer,
										   BufferAssemblerRegister reg)
{
	Assert((sequencer->reassembly.live_registers & UINT64_C(1) << reg) == 0);
	sequencer->reassembly.live_registers |= UINT64_C(1) << reg;
}

static bool
block_sequencer_register_is_store_emitted(BlockSequencer *sequencer,
										  BufferAssemblerRegister reg)
{
	Assert(reg != BUFASM_INVALID_REGISTER);
	Assert(reg != BSEQ_DEFERRED_REGISTER);

	return sequencer->reassembly.live_registers & UINT64_C(1) << reg;
}

static inline void
block_sequencer_block_ref_new(BlockSequencer *sequencer,
							  BlockSequencerGroup *group_p,
							  BlockNumber block,
							  bool out_of_order)
{
	BlockSequencerRangeIndex range = group_p->range;
	BlockNumber range_first = sequencer->ranges.first[range];
	size_t		index;
	BlockSequenceReassemblyStep step;
	BufferAssemblerRegister reg;

	Assert(sequencer->reassembly.assembler);

	/* Caller has adjusted range, and block must be one of the extremes. */
	Assert(group_p->range != BSEQ_INVALID_RANGE);
	Assert(sequencer->ranges.group[group_p->range] ==
		   group_p - sequencer->groups.data);
	Assert(block == range_first || block == sequencer->ranges.final[range]);

	index = group_p->first_register + (block - range_first);
	index &= BSEQ_MAX_BLOCKS - 1;

	if (out_of_order)
	{
		/* Register allocated eagerly. */
		reg = block_sequencer_register_allocate(sequencer);
		step.group = BSEQ_INVALID_GROUP;
		step.index = 0;
	}
	else
	{
		/*
		 * block_sequencer_emit_reassembly_code() will wait for a final result
		 * to be stored here.  Even though this block could have been moved to
		 * another group in a merge before that time, merges always allocate a
		 * register for the old group first.
		 */
		reg = BSEQ_DEFERRED_REGISTER;
		step.group = group_p - sequencer->groups.data;
		step.index = index;
	}	
	group_p->registers[index] = reg;
	step.reg = reg;

#ifdef USE_ASSERT_CHECKING
	step.block = block;
#endif

	block_sequencer_reassembly_queue_enqueue(&sequencer->reassembly.steps,
											 step);
}

static void
block_sequencer_block_ref_clone(BlockSequencer *sequencer,
								BlockSequencerGroup *group_p,
								BlockNumber block)
{
	BlockSequencerRangeIndex range = group_p->range;
	BlockNumber range_first = sequencer->ranges.first[range];
	size_t		index;
	BlockSequenceReassemblyStep step;
	BufferAssemblerRegister reg;

	Assert(sequencer->reassembly.assembler);

	/* Find register. */
	Assert(group_p->range != BSEQ_INVALID_RANGE);
	Assert(block >= sequencer->ranges.first[group_p->range]);
	Assert(block <= sequencer->ranges.final[group_p->range]);
	index = group_p->first_register + (block - range_first);
	index &= BSEQ_MAX_BLOCKS - 1;

	/*
	 * If allocation deferred, force it now.  Caller must have checked that a
	 * register is available.
	 */
	reg = group_p->registers[index];
	Assert(reg != BUFASM_INVALID_REGISTER);
	if (reg == BSEQ_DEFERRED_REGISTER)
	{
		reg = block_sequencer_register_allocate(sequencer);
		group_p->registers[index] = reg;
	}

	Assert(sequencer->reassembly.register_refs[reg] > 0);
	sequencer->reassembly.register_refs[reg]++;

	/* The step always refers to the (now definitely allocated) register. */
	step.reg = reg;
	step.group = BSEQ_INVALID_GROUP;
	step.index = 0;

#ifdef USE_ASSERT_CHECKING
	step.block = block;
#endif

	block_sequencer_reassembly_queue_enqueue(&sequencer->reassembly.steps,
											 step);
}

static BlockSequencerGroup *
block_sequencer_group_allocate(BlockSequencer *sequencer, BlockNumber block)
{
	BlockSequencerGroupIndex group = sequencer->groups.prod;
	BlockSequencerGroup *group_p = &sequencer->groups.data[group];
	BlockSequencerRangeIndex range;

	Assert(sequencer->ranges.count < BSEQ_MAX_RANGES);
	range = group_p->range = sequencer->ranges.count++;
	sequencer->ranges.first[range] = block;
	sequencer->ranges.final[range] = block;
	sequencer->ranges.group[range] = group;
	sequencer->groups.append = group;
	group_p->first_register = 0;

	if (sequencer->reassembly.assembler)
		block_sequencer_block_ref_new(sequencer, group_p, block, false);

	sequencer->groups.prod++;
	sequencer->groups.prod &= BSEQ_GROUPS_MASK;
	Assert(sequencer->groups.prod != sequencer->groups.cons);
 
	return group_p;
}

static void
block_sequencer_group_reclaim(BlockSequencer *sequencer)
{
	BlockSequencerGroup *group_p;

	while (sequencer->groups.cons != sequencer->groups.prod)
	{
		group_p = &sequencer->groups.data[sequencer->groups.cons];
		if (group_p->range != BSEQ_INVALID_RANGE)
			break;

		sequencer->groups.cons++;
		sequencer->groups.cons &= BSEQ_GROUPS_MASK;
	}
}

/*
 * If the 'append' group is closed by merging, this is called to find a new
 * append group, used by BSEQ_COMBINE_SUFFIX to know if it's appending to the
 * group currently projected to be sequenced last.
 */
static void
block_sequencer_retract_append(BlockSequencer *sequencer)
{
	BlockSequencerGroupIndex group = sequencer->groups.append;

	/*
	 * Search backwards for the newest group that is still open, stopping
	 * after examining cons.  If there is none, use prod, which can never
	 * match an open group.
	 *
	 * (Previously the loop condition tested 'append', which only changes on
	 * success, so it could loop forever; it was masked by group slots being
	 * uninitialized and looking open.)
	 */
	sequencer->groups.append = sequencer->groups.prod;
	while (group != sequencer->groups.cons)
	{
		group--;
		group &= BSEQ_GROUPS_MASK;

		if (sequencer->groups.data[group].range != BSEQ_INVALID_RANGE)
		{
			sequencer->groups.append = group;
			break;
		}
	}
}

/*
 * Remove a group from the range arrays and drop the reference created by
 * block_sequencer_group_allocate().  It is reclaimed, unless there is an
 * unprocessed BlockSequenceReassemblyStep holding a reference.
 */
static void
block_sequencer_group_close(BlockSequencer *sequencer,
							BlockSequencerGroup *group_p)
{
	BlockSequencerRangeIndex range = group_p->range;
	BlockSequencerRangeIndex top;

	Assert(range != BSEQ_INVALID_RANGE);
	Assert(range < sequencer->ranges.count);
	Assert(sequencer->ranges.group[range] == group_p - sequencer->groups.data);

	top = sequencer->ranges.count - 1;

	/* Move top element into the gap. */
	if (range != top)
	{
		BlockSequencerGroupIndex top_group = sequencer->ranges.group[top];

		sequencer->ranges.first[range] = sequencer->ranges.first[top];
		sequencer->ranges.final[range] = sequencer->ranges.final[top];
		sequencer->ranges.group[range] = top_group;
		sequencer->groups.data[top_group].range = range;
	}

	/* Must put sentinel value in unused range entry. */
	sequencer->ranges.first[top] = InvalidBlockNumber;
	sequencer->ranges.final[top] = InvalidBlockNumber;
	sequencer->ranges.group[top] = BSEQ_INVALID_GROUP;

	group_p->range = BSEQ_INVALID_RANGE;

	sequencer->ranges.count--;

	if (sequencer->groups.append == group_p - sequencer->groups.data)
		block_sequencer_retract_append(sequencer);

	block_sequencer_group_reclaim(sequencer);
}

/*
 * Make sure every referenced block has a register, or if 'dry_run' is true,
 * then just report how many registers it would take.
 */
static int
block_sequencer_group_reorder(BlockSequencer *sequencer,
							  BlockSequencerGroup *group_p,
							  bool dry_run)
{
	BlockSequencerRangeIndex range = group_p->range;
	BlockNumber first = sequencer->ranges.first[range];
	BlockNumber final = sequencer->ranges.final[range];
	size_t		index = group_p->first_register;
	int			blocks = final - first + 1;
	int			count = 0;

	Assert(sequencer->reassembly.assembler);
	Assert(group_p->range != BSEQ_INVALID_RANGE);

	for (int i = 0; i < blocks; ++i)
	{
		Assert(group_p->registers[index] != BUFASM_INVALID_REGISTER);
		if (group_p->registers[index] == BSEQ_DEFERRED_REGISTER)
		{
			if (!dry_run)
				group_p->registers[index] =
					block_sequencer_register_allocate(sequencer);
			count++;
		}

		index++;
		index &= BSEQ_MAX_BLOCKS - 1;
	}

	return count;
}

/*
 * Check if group a was created before group b.
 */
static bool
block_sequencer_group_precedes(BlockSequencer *sequencer,
							   BlockSequencerGroupIndex a,
							   BlockSequencerGroupIndex b)
{
	/*
	 * Distance from the oldest group, modulo ring size.  Must use the mask
	 * (not %, which would be modulo BSEQ_MAX_GROUPS - 1 and can go negative
	 * for the signed index type after wraparound).
	 */
	int			a_rank = (a - sequencer->groups.cons) & BSEQ_GROUPS_MASK;
	int			b_rank = (b - sequencer->groups.cons) & BSEQ_GROUPS_MASK;

	return a_rank < b_rank;
}

/*
 * Allocate registers for all blocks between (dst, src] if dst_appending, or
 * [dst, src] if not.  The existing blocks of dst are not reordered if src is
 * appended to it, only if it's prepended, so we can save some registers.
 * Returns false if we run out of registers.
 */
static bool
block_sequencer_group_span_reorder(BlockSequencer *sequencer,
								   BlockSequencerGroupIndex dst,
								   BlockSequencerGroupIndex src,
								   bool dst_appending)
{
	BlockSequencerGroupIndex first_group;
	BlockSequencerGroupIndex group;
	int count = 0;

	Assert(block_sequencer_group_precedes(sequencer, dst, src));

	/*
	 * If src is about to be appended to dst, then the existing blocks of dst
	 * are not reordered, so we can skip it and hopefully save some registers.
	 */
	first_group = (dst + dst_appending) & BSEQ_GROUPS_MASK;
	group = first_group;

	/* Count how many registers we'd need to reorder these blocks. */
	for (;;)
	{
		BlockSequencerGroup *group_p = &sequencer->groups.data[group];

		if (group_p->range != BSEQ_INVALID_RANGE)
			count += block_sequencer_group_reorder(sequencer, group_p, true);
		if (group == src)
			break;
		group = (group + 1) & BSEQ_GROUPS_MASK;
	}

	if (count > block_sequencer_register_count_free(sequencer))
		return false;

	/* Proceed, starting from the beginning again. */
	group = first_group;
	for (;;)
	{
		BlockSequencerGroup *group_p = &sequencer->groups.data[group];

		if (group_p->range != BSEQ_INVALID_RANGE)
			block_sequencer_group_reorder(sequencer, group_p, false);
		if (group == src)
			break;
		group = (group + 1) & BSEQ_GROUPS_MASK;
	}

	return true;
}

/*
 * Move the blocks from src_group to dst_group.  If dst_appending is true, src
 * extends dst to the right, and otherwise it's to the left.  Returns false if
 * there are not enough registers.
 */
static bool
block_sequencer_group_merge(BlockSequencer *sequencer,
							BlockSequencerGroupIndex dst_group,
							BlockSequencerGroupIndex src_group,
							bool dst_appending)
{
	BlockSequencerGroup *dst_group_p = &sequencer->groups.data[dst_group];
	BlockSequencerGroup *src_group_p = &sequencer->groups.data[src_group];
	BlockSequencerRangeIndex dst_range = dst_group_p->range;
	BlockSequencerRangeIndex src_range = src_group_p->range;
	BlockNumber dst_first = sequencer->ranges.first[dst_range];
	BlockNumber dst_final = sequencer->ranges.final[dst_range];
	BlockNumber src_first = sequencer->ranges.first[src_range];
	BlockNumber src_final = sequencer->ranges.final[src_range];
	size_t		dst_blocks;
	size_t		src_blocks;

	src_blocks = src_final - src_first + 1;
	dst_blocks = dst_final - dst_first + 1;

	Assert(src_group != dst_group);
	Assert(src_blocks > 0);
	Assert(dst_blocks > 0);

	if (sequencer->reassembly.assembler)
	{
		/* Give up if not enough registers. */
		if (!block_sequencer_group_span_reorder(sequencer,
												dst_group,
												src_group,
												dst_appending))
			return false;
	}

	/* Expand dst. */
	if (dst_appending)
		sequencer->ranges.final[dst_range] += src_blocks;
	else
		sequencer->ranges.first[dst_range] -= src_blocks;

	/* Support for reassembling buffers. */
	if (sequencer->reassembly.assembler)
	{
		size_t		dst_index;
		size_t		src_index;

		/*
		 * Copy registers src->dst.  Leave them in src though, because
		 * block_sequencer_emit_reassembly_code() might read them to resolve a
		 * deferred register allocation.
		 */
		if (dst_appending)
		{
			/* Ring of BSEQ_MAX_BLOCKS slots, so wrap around. */
			dst_index = (dst_group_p->first_register + dst_blocks) &
				(BSEQ_MAX_BLOCKS - 1);
		}
		else
		{
			dst_group_p->first_register -= src_blocks;
			dst_group_p->first_register &= BSEQ_MAX_BLOCKS - 1;
			dst_index = dst_group_p->first_register;
		}
		src_index = src_group_p->first_register;

		for (int i = 0; i < src_blocks; ++i)
		{
			dst_group_p->registers[dst_index] = src_group_p->registers[src_index];
			src_index = (src_index + 1) & (BSEQ_MAX_BLOCKS - 1);
			dst_index = (dst_index + 1) & (BSEQ_MAX_BLOCKS - 1);
		}
	}

	/* Close src. */
	block_sequencer_group_close(sequencer, src_group_p);

	if (sequencer->stats)
		sequencer->stats->merge++;

	return true;
}

/*
 * We added a block to range a, to the right if appended is true and otherwise
 * to the left.  See if it is now ajacent to another range.
 *
 * Returns true on success (including successfully doing nothing because there
 * is no merge opportunity), and false if there aren't enough registers.
 */
static bool
block_sequencer_try_to_merge(BlockSequencer *sequencer,
							 BlockSequencerRangeIndex a,
							 BlockNumber block,
							 bool appended)
{
	const BlockNumber needle = appended ? block + 1 : block - 1;
	const BlockNumber *restrict haystack =
		pg_assume_aligned(appended ? &sequencer->ranges.first : &sequencer->ranges.final,
						  BSEQ_RANGE_ALIGN);
	const		BlockSequencerRangeIndex count = TYPEALIGN(BSEQ_RANGE_ROUND, sequencer->ranges.count);
	BlockSequencerRangeIndex b = BSEQ_INVALID_RANGE;
	BlockSequencerGroupIndex a_group;
	BlockSequencerGroupIndex b_group;
	BlockSequencerGroupIndex dst_group;
	BlockSequencerGroupIndex src_group;
	BlockSequencerGroup *a_p;
	BlockSequencerGroup *b_p;
	bool		dst_appending;

	/*
	 * Prepending block 0 (or appending MaxBlockNumber) gives a needle of
	 * InvalidBlockNumber, which would match the sentinels in unused slots.
	 */
	if (needle == InvalidBlockNumber)
		return true;

	/* Reject mergeability as fast as possible. */
	for (BlockSequencerRangeIndex i = 0; i < count; i++)
	{
		if (haystack[i] == needle)
		{
			b = i;
			BSEQ_BREAK_UNLESS_VECTORIZABLE;
		}
	}
	if (likely(b == BSEQ_INVALID_RANGE))
		return true;

	Assert(b < sequencer->ranges.count);

	if ((sequencer->ranges.final[a] - sequencer->ranges.first[a]) + 1 +
		(sequencer->ranges.final[b] - sequencer->ranges.first[b]) + 1 > BSEQ_MAX_BLOCKS)
		return true;

	a_group = sequencer->ranges.group[a];
	b_group = sequencer->ranges.group[b];

	a_p = &sequencer->groups.data[a_group];
	b_p = &sequencer->groups.data[b_group];
	Assert(a_p->range == a);
	Assert(b_p->range == b);

	/*
	 * Always move blocks from a newer group to an older one, ie cause them to
	 * be sequenced sooner rather than later.  This avoids worrying about
	 * unbounded deferal.
	 */
	if (block_sequencer_group_precedes(sequencer, a_group, b_group))
	{
		dst_appending = appended;
		dst_group = a_group;
		src_group = b_group;
	}
	else
	{
		dst_appending = !appended;
		dst_group = b_group;
		src_group = a_group;
	}

	return block_sequencer_group_merge(sequencer,
									   dst_group,
									   src_group,
									   dst_appending);
}

static void
block_sequencer_emit_reassembly_code(BlockSequencer *sequencer,
									 BlockSequencerGroup *sequenced_group_p,
									 BlockNumber sequenced_block,
									 BufferAssemblerRegister *sequenced_reg)
{
	Assert(sequencer->reassembly.assembler);

	if (*sequenced_reg == BSEQ_DEFERRED_REGISTER)
	{
		/* A register was never assigned. */
		*sequenced_reg = BUFASM_INVALID_REGISTER;
	}
	else if (*sequenced_reg != BUFASM_INVALID_REGISTER)
	{
		/* Emit code to store the buffer in the register. */
		buffer_assembler_emit(sequencer->reassembly.assembler,
							  BUFASM_OP_IN,
							  *sequenced_reg);
		block_sequencer_register_set_store_emitted(sequencer, *sequenced_reg);
	}

	do
	{
		BlockSequenceReassemblyStep step;
		BufferAssemblerRegister reg;

		step = block_sequencer_reassembly_queue_peek(&sequencer->reassembly.steps);
		reg = step.reg;
		
		/* Still waiting for a deferred register determination? */
		if (reg == BSEQ_DEFERRED_REGISTER)
		{
			BlockSequencerGroup *group_p;

			/*
			 * Even though the group we're polling might be older that "cons",
			 * it can't be so old that "prod" clobbers it: we have at least as
			 * many groups as register, and that's the cap on out-of-order
			 * blocks.
			 */
			static_assert(BUFASM_MAX_REGISTERS <= BSEQ_MAX_GROUPS,
						  "invariant broken");
			Assert(step.group != sequencer->groups.prod);

			group_p = &sequencer->groups.data[step.group];
			reg = group_p->registers[step.index];
			if (reg == BSEQ_DEFERRED_REGISTER)
				break;
		}

		/* Still waiting for a store to be emitted first? */
		if (reg != BUFASM_INVALID_REGISTER &&
			!block_sequencer_register_is_store_emitted(sequencer, reg))
			break;

		/* Consume step, we're ready to emit code. */
		block_sequencer_reassembly_queue_dequeue(&sequencer->reassembly.steps);
		
		if (reg == BUFASM_INVALID_REGISTER)
		{
			/*
			 * _put_block() and _get_block() order match at this block, and no
			 * duplicates follow.  Emit code to return the input buffer
			 * immediately.
			 */
			Assert(step.block == sequenced_block);
			buffer_assembler_emit(sequencer->reassembly.assembler,
								  BUFASM_OP_INOUT,
								  BUFASM_INVALID_REGISTER);
		}
		else
		{
			/* Emit code to return a buffer from a register. */
			buffer_assembler_emit(sequencer->reassembly.assembler,
								  sequencer->reassembly.register_refs[reg] > 1 ?
								  BUFASM_OP_DUP :
								  BUFASM_OP_OUT,
								  reg);
			block_sequencer_register_release(sequencer, reg);
		}
	}
	while (!block_sequencer_reassembly_queue_is_empty(&sequencer->reassembly.steps));
}

static BlockNumber
block_sequencer_get_block_internal(BlockSequencer *sequencer)
{
	BlockSequencerGroup *group_p;
	BlockNumber sequenced_block;

	/* Run out of blocks? */
	if (sequencer->groups.cons == sequencer->groups.prod)
		return InvalidBlockNumber;

	/* Consume lowest block from the oldest range. */
	group_p = &sequencer->groups.data[sequencer->groups.cons];
	Assert(group_p->range != BSEQ_INVALID_RANGE);
	Assert(sequencer->ranges.group[group_p->range] == sequencer->groups.cons);
	Assert(sequencer->ranges.final[group_p->range] >= sequencer->ranges.first[group_p->range]);
	sequenced_block = sequencer->ranges.first[group_p->range];

	/* Emit buffer reassembly instructions. */
	if (sequencer->reassembly.assembler)
	{
		BufferAssemblerRegister *sequenced_block_reg_p;

		sequenced_block_reg_p = &group_p->registers[group_p->first_register];

		block_sequencer_emit_reassembly_code(sequencer,
											 group_p,
											 sequenced_block,
											 sequenced_block_reg_p);
	}

	/* Advance to the next sequenced block. */
	group_p->first_register++;
	group_p->first_register &= BSEQ_MAX_BLOCKS - 1;
	if (sequencer->ranges.first[group_p->range]++ ==
		sequencer->ranges.final[group_p->range])
		block_sequencer_group_close(sequencer, group_p);

	return sequenced_block;
}

/*
 * Interface that returns blocks, but also a level indicator that can be used
 * to replenish the window by calling block_sequencer_put_block() until it
 * returns true.
 */
BlockSequencerOut
block_sequencer_get_block(BlockSequencer *sequencer)
{
	BlockSequencerOut out;

	out.block = block_sequencer_get_block_internal(sequencer);
	out.window_low =
		sequencer->ranges.count < BSEQ_MAX_RANGES - (BSEQ_MAX_RANGES / 4);

	return out;
}

static inline BlockSequencerCombineResult
block_sequencer_combine(BlockSequencer *sequencer, BlockNumber block)
{
	const BlockNumber preceding = block - 1;
	const BlockNumber following = block + 1;
	const BlockNumber *restrict first =
		pg_assume_aligned(sequencer->ranges.first, BSEQ_RANGE_ALIGN);
	const BlockNumber *restrict final =
		pg_assume_aligned(sequencer->ranges.final, BSEQ_RANGE_ALIGN);
	const		BlockSequencerRangeIndex count =
		TYPEALIGN(BSEQ_RANGE_ROUND, sequencer->ranges.count);
	BlockSequencerCombineResult result;

	Assert(block != InvalidBlockNumber);

	result.match = BSEQ_COMBINE_NOT_FOUND;
	result.range = BSEQ_INVALID_RANGE;

#ifdef USE_ASSERT_CHECKING
	for (BlockSequencerRangeIndex i = 0; i < sequencer->ranges.count; ++i)
	{
		Assert(first[i] != InvalidBlockNumber);
		Assert(first[i] <= final[i]);
		Assert(sequencer->ranges.group[i] != BSEQ_INVALID_GROUP);
		for (BlockSequencerRangeIndex j = 0; j < sequencer->ranges.count; ++j)
			Assert(i == j || sequencer->ranges.group[j] != sequencer->ranges.group[i]);
	}

	for (BlockSequencerRangeIndex i = sequencer->ranges.count;
		 i < lengthof(sequencer->ranges.first);
		 ++i)
	{
		Assert(first[i] == InvalidBlockNumber);
		Assert(final[i] == InvalidBlockNumber);
	}
#endif

	/*
	 * Search for all three kinds of match independently, and then prioritize
	 * CLONE.  A block can be inside one range and also adjacent to another
	 * (when two neighboring ranges couldn't be merged, for example because
	 * one is already full), and in that case we must clone it, not add it to
	 * the neighbor, or it would appear in two ranges.  The result must also
	 * not depend on scan order, which differs between vectorized and
	 * non-vectorized builds.
	 */
	{
		BlockSequencerRangeIndex clone = BSEQ_INVALID_RANGE;
		BlockSequencerRangeIndex suffix = BSEQ_INVALID_RANGE;
		BlockSequencerRangeIndex prefix = BSEQ_INVALID_RANGE;

		for (BlockSequencerRangeIndex i = 0; i < count; ++i)
		{
			if (first[i] <= block && block <= final[i])
				clone = i;
			if (final[i] != InvalidBlockNumber && final[i] == preceding)
				suffix = i;
			if (first[i] != InvalidBlockNumber && first[i] == following)
				prefix = i;
		}

		if (clone != BSEQ_INVALID_RANGE)
		{
			result.match = BSEQ_COMBINE_CLONE;
			result.range = clone;
		}
		else if (suffix != BSEQ_INVALID_RANGE &&
				 (final[suffix] - first[suffix] < BSEQ_MAX_BLOCKS - 1 ||
				  prefix == BSEQ_INVALID_RANGE))
		{
			/* Prefer suffix, unless it's full and prefix is possible. */
			result.match = BSEQ_COMBINE_SUFFIX;
			result.range = suffix;
		}
		else if (prefix != BSEQ_INVALID_RANGE)
		{
			result.match = BSEQ_COMBINE_PREFIX;
			result.range = prefix;
		}
	}

	Assert(result.match == BSEQ_COMBINE_NOT_FOUND ||
		   result.range < sequencer->ranges.count);

	return result;
}

/*
 * Insert a block number.  Returns true on success, and false if the block is
 * not accepted because the sequencer is full.
 */
bool
block_sequencer_put_block(BlockSequencer *sequencer, BlockNumber block)
{
	BlockSequencerCombineResult combine;
	BlockSequencerGroupIndex group;
	BlockSequencerGroup *group_p;

	combine = block_sequencer_combine(sequencer, block);

	if (combine.match != BSEQ_COMBINE_NOT_FOUND)
	{
		group = sequencer->ranges.group[combine.range];
		group_p = &sequencer->groups.data[group];

		Assert(group != BSEQ_INVALID_GROUP);
		Assert(group_p->range == combine.range);
	}

	if (combine.match == BSEQ_COMBINE_CLONE)
	{
		if (sequencer->reassembly.assembler)
		{
			BlockSequencerGroup *clone_group_p = group_p;
			BlockNumber range_first = sequencer->ranges.first[combine.range];
			size_t		index;

			/*
			 * Cloning a block whose register allocation was deferred needs a
			 * register now.  If none are available, we can't accept the
			 * block (it can't go into a second range).
			 */
			index = (clone_group_p->first_register + (block - range_first)) &
				(BSEQ_MAX_BLOCKS - 1);
			if (clone_group_p->registers[index] == BSEQ_DEFERRED_REGISTER &&
				block_sequencer_register_count_free(sequencer) == 0)
				return false;

			block_sequencer_block_ref_clone(sequencer, clone_group_p, block);
		}
		if (sequencer->stats)
			sequencer->stats->clone++;
		return true;
	}
	else if (combine.match == BSEQ_COMBINE_SUFFIX &&
			 sequencer->ranges.final[combine.range] -
			 sequencer->ranges.first[combine.range] < BSEQ_MAX_BLOCKS - 1 &&
			 (!sequencer->reassembly.assembler ||
			  group == sequencer->groups.append ||
			  block_sequencer_register_count_free(sequencer) > 0))
	{
		/*
		 * Appending to a group other than the append group is out of order,
		 * so it needs a register (checked above).  If none is free, we fall
		 * through and create a new island instead, which is always in order.
		 */
		sequencer->ranges.final[combine.range]++;

		if (sequencer->reassembly.assembler)
			block_sequencer_block_ref_new(sequencer,
										  group_p,
										  block,
										  group != sequencer->groups.append);
		if (sequencer->stats)
			sequencer->stats->suffix++;

		block_sequencer_try_to_merge(sequencer, combine.range, block, true);
		return true;
	}
	else if (combine.match == BSEQ_COMBINE_PREFIX &&
			 sequencer->ranges.final[combine.range] -
			 sequencer->ranges.first[combine.range] < BSEQ_MAX_BLOCKS - 1 &&
			 (!sequencer->reassembly.assembler ||
			  block_sequencer_group_reorder(sequencer, group_p, true) + 1 <=
			  block_sequencer_register_count_free(sequencer)))
	{
		/*
		 * Prepending reorders the whole group, and the new block itself also
		 * needs a register, hence + 1 above.  If there aren't enough, fall
		 * through and create a new island instead.
		 */
		if (sequencer->reassembly.assembler)
			block_sequencer_group_reorder(sequencer, group_p, false);

		sequencer->ranges.first[combine.range]--;

		if (sequencer->reassembly.assembler)
		{
			group_p->first_register--;
			group_p->first_register &= BSEQ_MAX_BLOCKS - 1;
			block_sequencer_block_ref_new(sequencer, group_p, block, true);
		}
		if (sequencer->stats)
			sequencer->stats->prefix++;

		block_sequencer_try_to_merge(sequencer, combine.range, block, false);
		return true;
	}

	/* Out of ranges? */
	if (sequencer->ranges.count == BSEQ_MAX_RANGES)
		return false;

	/* Out of groups? */
	if (((sequencer->groups.prod + 1) & BSEQ_GROUPS_MASK) ==
		sequencer->groups.cons)
		return false;	

	/* Create a new island group for this block. */
	block_sequencer_group_allocate(sequencer, block);

	return true;
}

/*
 * Does the sequencer currently hold this block (not yet returned by
 * _get_block())?
 */
bool
block_sequencer_contains(BlockSequencer *sequencer, BlockNumber block)
{
	for (BlockSequencerRangeIndex i = 0; i < sequencer->ranges.count; ++i)
	{
		if (sequencer->ranges.first[i] <= block &&
			block <= sequencer->ranges.final[i])
			return true;
	}
	return false;
}

bool
block_sequencer_is_empty(BlockSequencer *sequencer)
{
	return sequencer->ranges.count == 0;
}

void
block_sequencer_enable_stats(BlockSequencer *sequencer,
							 BlockSequencerStats *stats)
{
	sequencer->stats = stats;
}

#ifdef USE_ASSERT_CHECKING
static bool
mock_buffer_is_pinned(Buffer buffer, void *data)
{
	int		   *pin_count = (int *) data;

	Assert(buffer != InvalidBuffer);
	return pin_count[buffer] > 0;
}

static void
mock_pin_buffer(Buffer buffer, void *data)
{
	int		   *pin_count = (int *) data;

	Assert(buffer != InvalidBuffer);
	pin_count[buffer]++;
}

static void
mock_release_buffer(Buffer buffer, void *data)
{
	int		   *pin_count = (int *) data;

	Assert(buffer != InvalidBuffer);
	Assert(pin_count[buffer] > 0);
	pin_count[buffer]--;
}

static Buffer
mock_read_buffer(BufferAssembler *ba, BlockNumber block)
{
	Buffer		buffer = block; /* use block number as buffer number */

	Assert(block != InvalidBlockNumber);
	mock_pin_buffer(buffer, ba->test.data);

	return buffer;
}

static BlockNumber
mock_buffer_get_block(Buffer buffer)
{
	Assert(buffer != InvalidBuffer);
	return buffer;
}

static int
mock_pincount(Buffer buffer, void *data)
{
	int		   *pin_count = (int *) data;

	return pin_count[buffer];
}

static void
expect_get_block(BlockSequencer *sequencer, BlockNumber block)
{
	BlockSequencerOut out = block_sequencer_get_block(sequencer);

	Assert(out.block == block);
}

static void
expect_get_block_reject(BlockSequencer *sequencer)
{
	expect_get_block(sequencer, InvalidBlockNumber);
}

static void
expect_put_buffer_reject(BufferAssembler *ba, BlockNumber block)
{
	Assert(buffer_assembler_put(ba, block) == false);
}

static void
expect_put_block(BlockSequencer *sequencer, BlockNumber block)
{
	bool		accepted PG_USED_FOR_ASSERTS_ONLY;

	accepted = block_sequencer_put_block(sequencer, block);
	Assert(accepted);
}

static void
expect_put_buffer(BufferAssembler *ba, BlockNumber block)
{
	Buffer		buffer = mock_read_buffer(ba, block);

	Assert(buffer_assembler_put(ba, buffer));
}

static void
expect_get_buffer_reject(BufferAssembler *ba)
{
	Assert(buffer_assembler_get(ba) == InvalidBuffer);
}

static void
expect_get_buffer(BufferAssembler *ba, BlockNumber block)
{
	Buffer		buffer = buffer_assembler_get(ba);

	Assert(mock_buffer_get_block(buffer) == block);
	Assert(mock_pincount(buffer, ba->test.data) > 0);
	mock_release_buffer(buffer, ba->test.data);
}

static void
expect_get_buffer_pinned_once(BufferAssembler *ba, BlockNumber block)
{
	Buffer		buffer = buffer_assembler_get(ba);

	Assert(mock_buffer_get_block(buffer) == block);
	Assert(mock_pincount(buffer, ba->test.data) == 1);
	mock_release_buffer(buffer, ba->test.data);
}

static void
expect_ranges(BlockSequencer *sequencer, int ranges)
{
	Assert(sequencer->ranges.count == ranges);
}

static void
expect_registers_busy(BlockSequencer *sequencer, int count)
{
	int			free = pg_popcount64(sequencer->reassembly.free_registers);
	int			busy = BUFASM_MAX_REGISTERS - free;

	Assert(busy == count);
}

static void
expect_empty_sequencer(BlockSequencer *sequencer)
{
	Assert(sequencer->groups.cons == sequencer->groups.prod);
	Assert(sequencer->ranges.count == 0);
	if (sequencer->reassembly.assembler)
	{
		Assert(sequencer->reassembly.free_registers == UINT64_MAX);
		Assert(sequencer->reassembly.live_registers == 0);
	}
}

static void
expect_empty_assembler(BufferAssembler *ba)
{
	Assert(buffer_assembler_is_empty(ba));
}

/*
 * Randomized end-to-end test: push a block stream through BlockSequencer, a
 * simulated ReadStream queue of random depth, and BufferAssembler, and check
 * that the buffers come out in exactly the input order, with no leaked pins.
 */
#ifndef BSEQ_FUZZ_BLOCKS
#define BSEQ_FUZZ_BLOCKS 1000
#endif
#ifndef BSEQ_FUZZ_INPUT
#define BSEQ_FUZZ_INPUT 20000
#endif

void
block_sequencer_fuzz_test(uint64 seed)
{
	pg_prng_state rng;
	int		   *pins;
	BlockNumber *input;
	BlockNumber cursors[8];
	BlockNumber streamq[64];
	int			stream_head = 0;
	int			stream_count = 0;
	int			stream_depth;
	int			ai = 0;
	int			oi = 0;
	int			stall = 0;
	BlockSequencer *sequencer;
	BufferAssembler *ba;

	pg_prng_seed(&rng, seed);
	/* Blocks are 0..BSEQ_FUZZ_BLOCKS-1, and buffer = block + 1. */
	pins = palloc0_array(int, BSEQ_FUZZ_BLOCKS + 1);
	input = palloc_array(BlockNumber, BSEQ_FUZZ_INPUT);

	/* Generate a mixture of WAL-like access patterns. */
	for (int i = 0; i < lengthof(cursors); ++i)
		cursors[i] = pg_prng_uint64_range(&rng, 0, BSEQ_FUZZ_BLOCKS - 1);
	for (int i = 0; i < BSEQ_FUZZ_INPUT; ++i)
	{
		BlockNumber b;

		switch (pg_prng_uint64_range(&rng, 0, 5))
		{
			case 0:
				/* hot set, lots of duplicates */
				b = pg_prng_uint64_range(&rng, 0, 40);
				break;
			case 1:
				/* uniform random */
				b = pg_prng_uint64_range(&rng, 0, BSEQ_FUZZ_BLOCKS - 1);
				break;
			case 2:
				/* repeat previous */
				b = i > 0 ? input[i - 1] : 0;
				break;
			default:
				{
					/* interleaved sequential (or reverse) scans */
					int			c = pg_prng_uint64_range(&rng, 0, lengthof(cursors) - 1);

					if (pg_prng_uint64_range(&rng, 0, 30) == 0)
						cursors[c] = pg_prng_uint64_range(&rng, 0, BSEQ_FUZZ_BLOCKS - 1);
					else if (c & 1)
						cursors[c] = cursors[c] >= BSEQ_FUZZ_BLOCKS - 1 ? 0 : cursors[c] + 1;
					else
						cursors[c] = cursors[c] == 0 ? BSEQ_FUZZ_BLOCKS - 1 : cursors[c] - 1;
					b = cursors[c];
				}
				break;
		}
		Assert(b < BSEQ_FUZZ_BLOCKS);
		input[i] = b;
	}

	ba = buffer_assembler_begin(BUFASM_FLAGS_DEFAULT);
	ba->test.buffer_is_pinned = mock_buffer_is_pinned;
	ba->test.pin_buffer = mock_pin_buffer;
	ba->test.release_buffer = mock_release_buffer;
	ba->test.data = pins;
	sequencer = block_sequencer_begin(BSEQ_FLAGS_DEFAULT, ba);
	stream_depth = 1 + pg_prng_uint64_range(&rng, 0, lengthof(streamq) - 1);

	while (oi < BSEQ_FUZZ_INPUT)
	{
		bool		progress = false;

		switch (pg_prng_uint64_range(&rng, 0, 2))
		{
			case 0:
				/* producer: route blocks until full or random stop */
				while (ai < BSEQ_FUZZ_INPUT &&
					   block_sequencer_put_block(sequencer, input[ai]))
				{
#ifdef BSEQ_FUZZ_TRACE
					fprintf(stderr, "put %u\n", input[ai]);
#endif
					ai++;
					progress = true;
					if (pg_prng_uint64_range(&rng, 0, 7) == 0)
						break;
				}
				break;
			case 1:
				/* stream lookahead: pull sequenced blocks */
				while (stream_count < stream_depth)
				{
					BlockSequencerOut out = block_sequencer_get_block(sequencer);

					if (out.block == InvalidBlockNumber)
						break;
					streamq[(stream_head + stream_count++) % lengthof(streamq)] =
						out.block;
#ifdef BSEQ_FUZZ_TRACE
					fprintf(stderr, "get %u\n", out.block);
#endif
					progress = true;
					if (pg_prng_uint64_range(&rng, 0, 3) == 0)
						break;
				}
				break;
			case 2:
				/* consumer */
				for (;;)
				{
					Buffer		b = buffer_assembler_get(ba);

					if (b != InvalidBuffer)
					{
						Assert(b == input[oi] + 1);
						mock_release_buffer(b, pins);
						oi++;
						progress = true;
						break;
					}
					if (stream_count == 0)
						break;
					b = streamq[stream_head] + 1;
					stream_head = (stream_head + 1) % lengthof(streamq);
					stream_count--;
					mock_pin_buffer(b, pins);
					if (!buffer_assembler_put(ba, b))
						elog(ERROR, "block sequencer fuzz: assembler rejected buffer");
					progress = true;
				}
				break;
		}

		if (progress)
			stall = 0;
		else if (++stall > 1000)
			elog(ERROR, "block sequencer fuzz: no progress (seed " UINT64_FORMAT
				 ", in %d, out %d)", seed, ai, oi);
	}

	Assert(ai == BSEQ_FUZZ_INPUT);
	Assert(stream_count == 0);
	expect_get_block_reject(sequencer);
	expect_get_buffer_reject(ba);
	expect_empty_assembler(ba);
	expect_empty_sequencer(sequencer);
	for (int i = 0; i <= BSEQ_FUZZ_BLOCKS; ++i)
		Assert(pins[i] == 0);

	block_sequencer_end(sequencer);
	buffer_assembler_end(ba);
	pfree(input);
	pfree(pins);
}
#endif

void
block_sequencer_self_test(void)
{
#ifdef USE_ASSERT_CHECKING
	int			pin_count[1024] = {0};
	BlockSequencer *sequencer;
	BufferAssembler *ba;
	BlockNumber in[1024];
	BlockNumber out[1024];

	/* Sequencing without buffer reassembly. */
	sequencer = block_sequencer_begin(BSEQ_FLAGS_DEFAULT, NULL);

	/* No blocks yet. */
	expect_get_block_reject(sequencer);

	/* Input order = sequenced order. */
	expect_put_block(sequencer, 1);
	expect_put_block(sequencer, 2);
	expect_put_block(sequencer, 3);
	expect_ranges(sequencer, 1);
	expect_get_block(sequencer, 1);
	expect_get_block(sequencer, 2);
	expect_get_block(sequencer, 3);
	expect_get_block_reject(sequencer);
	expect_empty_sequencer(sequencer);

	/* Merging repeatedly. */
	expect_put_block(sequencer, 1);
	expect_put_block(sequencer, 6);
	expect_ranges(sequencer, 2);	/* [1] [6] */
	expect_put_block(sequencer, 3);
	expect_ranges(sequencer, 3);	/* [1] [3] [6] */
	expect_put_block(sequencer, 2);
	expect_ranges(sequencer, 2);	/* [1..3] [6] */
	expect_put_block(sequencer, 4);
	expect_ranges(sequencer, 2);	/* [1..4] [6] */
	expect_put_block(sequencer, 5);
	expect_ranges(sequencer, 1);	/* [1..6] */
	expect_get_block(sequencer, 1);
	expect_get_block(sequencer, 2);
	expect_get_block(sequencer, 3);
	expect_get_block(sequencer, 4);
	expect_get_block(sequencer, 5);
	expect_get_block(sequencer, 6);
	expect_get_block_reject(sequencer);
	expect_empty_sequencer(sequencer);

	block_sequencer_end(sequencer);


	/* Sequencing with buffer reassembly. */
	ba = buffer_assembler_begin(BUFASM_FLAGS_DEFAULT);
	sequencer = block_sequencer_begin(BSEQ_FLAGS_DEFAULT, ba);

	ba->test.buffer_is_pinned = mock_buffer_is_pinned;
	ba->test.pin_buffer = mock_pin_buffer;
	ba->test.release_buffer = mock_release_buffer;
	ba->test.data = pin_count;

	/* No window yet. */
	expect_get_block_reject(sequencer);

	/* Input order = sequenced order. */
	expect_put_block(sequencer, 1);
	expect_put_block(sequencer, 2);
	expect_put_block(sequencer, 3);
	expect_ranges(sequencer, 1);
	expect_get_block(sequencer, 1);
	expect_get_block(sequencer, 2);
	expect_get_block(sequencer, 3);
	expect_get_block_reject(sequencer);
	expect_empty_sequencer(sequencer);
	expect_put_buffer(ba, 1);
	expect_put_buffer_reject(ba, 1);
	expect_get_buffer_pinned_once(ba, 1);
	expect_get_buffer_reject(ba);
	expect_put_buffer(ba, 2);
	expect_get_buffer_pinned_once(ba, 2);
	expect_put_buffer(ba, 3);
	expect_get_buffer_pinned_once(ba, 3);
	expect_get_buffer_reject(ba);
	expect_empty_assembler(ba);

	/* Input order backwards, sequenced order forwards. */
	expect_put_block(sequencer, 3);
	expect_put_block(sequencer, 2);
	expect_put_block(sequencer, 1);
	expect_ranges(sequencer, 1);
	expect_get_block(sequencer, 1);
	expect_get_block(sequencer, 2);
	expect_get_block(sequencer, 3);
	expect_get_block_reject(sequencer);
	expect_empty_sequencer(sequencer);
	expect_put_buffer(ba, 1);
	expect_get_buffer_reject(ba);
	expect_put_buffer(ba, 2);
	expect_get_buffer_reject(ba);
	expect_put_buffer(ba, 3);
	expect_get_buffer_pinned_once(ba, 3);
	expect_get_buffer_pinned_once(ba, 2);
	expect_get_buffer_pinned_once(ba, 1);
	expect_get_buffer_reject(ba);
	expect_empty_assembler(ba);

	/* Merging ranges. */
	expect_put_block(sequencer, 3);
	expect_put_block(sequencer, 1);
	expect_ranges(sequencer, 2);
	expect_put_block(sequencer, 2);
	expect_ranges(sequencer, 1);
	expect_get_block(sequencer, 1);
	expect_get_block(sequencer, 2);
	expect_get_block(sequencer, 3);
	expect_get_block_reject(sequencer);
	expect_empty_sequencer(sequencer);
	expect_put_buffer(ba, 1);
	expect_get_buffer_reject(ba);
	expect_put_buffer(ba, 2);
	expect_get_buffer_reject(ba);
	expect_put_buffer(ba, 3);
	expect_get_buffer_pinned_once(ba, 3);
	expect_get_buffer_pinned_once(ba, 1);
	expect_get_buffer_pinned_once(ba, 2);
	expect_get_buffer_reject(ba);
	expect_empty_assembler(ba);

	/* Merging repeatedly. */
	expect_put_block(sequencer, 1);
	expect_put_block(sequencer, 6);
	expect_ranges(sequencer, 2);	/* [1] [6] */
	expect_registers_busy(sequencer, 0);
	expect_put_block(sequencer, 3);
	expect_ranges(sequencer, 3);	/* [1] [3] [6] */
	expect_registers_busy(sequencer, 0);
	expect_put_block(sequencer, 2);
	expect_ranges(sequencer, 2);	/* [1..3] [6] */
	expect_put_block(sequencer, 4);
	expect_ranges(sequencer, 2);	/* [1..4] [6] */
	expect_put_block(sequencer, 5);
	expect_ranges(sequencer, 1);	/* [1..6] */
	expect_registers_busy(sequencer, 5);
	expect_get_block(sequencer, 1);
	expect_get_block(sequencer, 2);
	expect_get_block(sequencer, 3);
	expect_get_block(sequencer, 4);
	expect_get_block(sequencer, 5);
	expect_get_block(sequencer, 6);
	expect_get_block_reject(sequencer);
	expect_empty_sequencer(sequencer);
	expect_put_buffer(ba, 1);
	expect_get_buffer_pinned_once(ba, 1);
	expect_get_buffer_reject(ba);
	expect_put_buffer(ba, 2);
	expect_get_buffer_reject(ba);
	expect_put_buffer(ba, 3);
	expect_get_buffer_reject(ba);
	expect_put_buffer(ba, 4);
	expect_get_buffer_reject(ba);
	expect_put_buffer(ba, 5);
	expect_get_buffer_reject(ba);
	expect_put_buffer(ba, 6);
	expect_get_buffer_pinned_once(ba, 6);
	expect_get_buffer_pinned_once(ba, 3);
	expect_get_buffer_pinned_once(ba, 2);
	expect_get_buffer_pinned_once(ba, 4);
	expect_get_buffer_pinned_once(ba, 5);
	expect_get_buffer_reject(ba);
	expect_empty_assembler(ba);

	/* Cloning and merging. */
	expect_put_block(sequencer, 3);
	expect_put_block(sequencer, 3);
	expect_put_block(sequencer, 3);
	expect_put_block(sequencer, 1);
	expect_put_block(sequencer, 1);
	expect_put_block(sequencer, 1);
	expect_ranges(sequencer, 2);
	expect_put_block(sequencer, 2);
	expect_put_block(sequencer, 2);
	expect_put_block(sequencer, 2);
	expect_ranges(sequencer, 1);
	expect_get_block(sequencer, 1);
	expect_get_block(sequencer, 2);
	expect_get_block(sequencer, 3);
	expect_get_block_reject(sequencer);
	expect_empty_sequencer(sequencer);
	expect_put_buffer(ba, 1);
	expect_get_buffer_reject(ba);
	expect_put_buffer(ba, 2);
	expect_get_buffer_reject(ba);
	expect_put_buffer(ba, 3);
	expect_get_buffer(ba, 3);
	expect_get_buffer(ba, 3);
	expect_get_buffer_pinned_once(ba, 3);
	expect_get_buffer(ba, 1);
	expect_get_buffer(ba, 1);
	expect_get_buffer_pinned_once(ba, 1);
	expect_get_buffer(ba, 2);
	expect_get_buffer(ba, 2);
	expect_get_buffer_pinned_once(ba, 2);
	expect_get_buffer_reject(ba);
	expect_empty_assembler(ba);

	/* Maximum range exceeded. */
	for (int i = 0; i < BSEQ_MAX_BLOCKS; i++)
		expect_put_block(sequencer, i + 1);
	expect_ranges(sequencer, 1);
	expect_put_block(sequencer, BSEQ_MAX_BLOCKS + 1);
	expect_ranges(sequencer, 2);
	for (int i = 0; i < BSEQ_MAX_BLOCKS; i++)
		expect_get_block(sequencer, i + 1);
	expect_ranges(sequencer, 1);
	expect_get_block(sequencer, BSEQ_MAX_BLOCKS + 1);
	expect_get_block_reject(sequencer);
	expect_empty_sequencer(sequencer);
	for (int i = 0; i < BSEQ_MAX_BLOCKS; i++)
	{
		expect_put_buffer(ba, i + 1);
		expect_get_buffer_pinned_once(ba, i + 1);
	}
	expect_put_buffer(ba, BSEQ_MAX_BLOCKS + 1);
	expect_get_buffer(ba, BSEQ_MAX_BLOCKS + 1);
	expect_get_buffer_reject(ba);
	expect_empty_assembler(ba);

	/* Running out of ranges makes put fail, until we drain some. */
	for (int i = 0; i < BSEQ_MAX_RANGES; i++)
		expect_put_block(sequencer, i * 2 + 1);
	expect_ranges(sequencer, BSEQ_MAX_RANGES);
	Assert(!block_sequencer_put_block(sequencer, BSEQ_MAX_RANGES * 2 + 1));
	/* ... but a duplicate can still be accepted. */
	expect_put_block(sequencer, 1);
	expect_get_block(sequencer, 1);
	expect_put_block(sequencer, BSEQ_MAX_RANGES * 2 + 1);
	for (int i = 1; i <= BSEQ_MAX_RANGES; i++)
		expect_get_block(sequencer, i * 2 + 1);
	expect_get_block_reject(sequencer);
	expect_empty_sequencer(sequencer);
	/* Input order was 1, 3, ..., 63, 1, 65. */
	expect_put_buffer(ba, 1);
	expect_get_buffer(ba, 1);
	for (int i = 1; i < BSEQ_MAX_RANGES; i++)
	{
		expect_put_buffer(ba, i * 2 + 1);
		expect_get_buffer(ba, i * 2 + 1);
	}
	expect_get_buffer(ba, 1);
	expect_put_buffer(ba, BSEQ_MAX_RANGES * 2 + 1);
	expect_get_buffer(ba, BSEQ_MAX_RANGES * 2 + 1);
	expect_get_buffer_reject(ba);
	expect_empty_assembler(ba);
	for (int i = 0; i < lengthof(pin_count); i++)
		Assert(pin_count[i] == 0);

	/*
	 * Running out of registers (a long descending sequence needs one per
	 * out-of-order block) makes put fail or fall back to new ranges, but
	 * interleaving gets with puts always makes progress, and reassembly
	 * reproduces the input order.
	 */
	{
		int			nin = 0;
		int			nout = 0;

		for (int i = 0; i < BUFASM_MAX_REGISTERS * 4; i++)
			in[i] = 1 + BUFASM_MAX_REGISTERS * 4 - i;
		while (nout < BUFASM_MAX_REGISTERS * 4)
		{
			while (nin < BUFASM_MAX_REGISTERS * 4 &&
				   block_sequencer_put_block(sequencer, in[nin]))
				nin++;
			out[nout] = block_sequencer_get_block(sequencer).block;
			Assert(out[nout] != InvalidBlockNumber);
			nout++;
		}
		Assert(nin == BUFASM_MAX_REGISTERS * 4);
		expect_get_block_reject(sequencer);
		expect_empty_sequencer(sequencer);
		for (int i = 0, j = 0; j < BUFASM_MAX_REGISTERS * 4;)
		{
			Buffer		b;

			while ((b = buffer_assembler_get(ba)) != InvalidBuffer)
			{
				Assert(b == in[j++]);
				mock_release_buffer(b, pin_count);
			}
			if (i < BUFASM_MAX_REGISTERS * 4)
			{
				mock_pin_buffer(out[i], pin_count);
				Assert(buffer_assembler_put(ba, out[i]));
				i++;
			}
		}
		expect_get_buffer_reject(ba);
		expect_empty_assembler(ba);
		for (int i = 0; i < lengthof(pin_count); i++)
			Assert(pin_count[i] == 0);
	}

	block_sequencer_end(sequencer);
	buffer_assembler_end(ba);

	/* Randomized tests. */
	for (uint64 seed = 1; seed <= 50; ++seed)
		block_sequencer_fuzz_test(seed);
#endif
}
