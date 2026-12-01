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
 * If fixed internal space runs out because you insert too many blocks in
 * without pulling blocks out, and expandable overflow queue is used.  Blocks
 * are always accepted, but overflow can be minimized by checking the return
 * value.
 *
 * When a BufferAssembler is attached, the original order is recorded in
 * reassembly.queue, and remains until _get_block() has emitted all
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
#define BSEQ_INVALID_RANGE ((BlockSequencerRange) -1)
#define BSEQ_DEFERRED_REGISTER (BUFASM_INVALID_REGISTER - 1)

/* Flags accepted by block_sequencer_ensure_space(). */
#define BSEQ_RES_REGISTER		(1 << 0)
#define BSEQ_RES_GROUP			(1 << 1)
#define BSEQ_RES_RANGE			(1 << 2)

/*
 * block_sequencer_get_block_and_trigger() asks for a new batch of input
 * blocks when we are using less then 75% of the following three fixed-space
 * resources.
 *
 * XXX That refill policy and the use of fixed sizes are completely artbirary
 * and I just made them up.  The starting point was thinking that this should
 * probably use densely packed vector-searchable arrays for the ranges.
 *
 * Instead of testing them all the time, we set bits in
 * sequencer->triggers.low when we move through these levels.
 */
#define BSEQ_LOW_RANGE			(BSEQ_MAX_RANGES - (BSEQ_MAX_RANGES / 4))
#define BSEQ_LOW_GROUP			(BSEQ_MAX_GROUPS - (BSEQ_MAX_GROUPS / 4))
#define BSEQ_LOW_REGISTER		(BUFASM_MAX_REGISTERS - (BUFASM_MAX_REGISTERS / 4))

/*
 * Likewise for being full: if any of these flags are set, we'll need to make
 * space.  That doesn't actually stop you from calling
 * block_sequencer_put_block() if you don't consider spilling to an growable
 * overflow queue to be a problem.
 */
#define BSEQ_FULL_RANGE			BSEQ_MAX_RANGES
#define BSEQ_FULL_GROUP			(BSEQ_MAX_GROUPS - 1)
#define BSEQ_FULL_REGISTER		BUFASM_MAX_REGISTERS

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
typedef uint8 BlockSequencerRange;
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
	BlockSequencerRange range;

	/*
	 * Reference count, initially one, decremented by closing.  This prevents
	 * reclamation by tail.  Extra references are held by
	 * BlockSequenceReassemblyStep when register allocation is deferred by
	 * _put_block(), allowing the eventual register, if allocated by the time
	 * _get_block() consumes a block, to be looked up in registers[] below.
	 * They are released when all dependent instructions have been emitted.
	 */
	uint16		refcount;

	/*
	 * When a BufferAssembler is attached, we need space to manage registers
	 * for reordering and cloning blocks.  Otherwise, BSEQ_FLAGS_READ_MODE
	 * doesn't use per-block state at all, it just tracks ranges and ignores
	 * clones because the user only wants the sorted deduplicated block
	 * stream.
	 *
	 * XXX In hypothetical 'buffer mode', probably useful for reording writes,
	 * we need space to remember the associated buffer, ignore clones since
	 * there is no point in writing a buffer twice.
	 */
	union
	{
		struct
		{
			size_t		block_ref_base;
			BufferAssemblerRegister registers[BSEQ_MAX_BLOCKS];
		};

		struct
		{
			Buffer		buffers[BSEQ_MAX_BLOCKS];
		};
	};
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
	BlockSequencerRange range;
} BlockSequencerCombineResult;

/*
 * If reassembly is enabled then _put_block() stores a reassembly step for
 * every block in reassembly.queue.  _get_block() will emit instructions after
 * stores that this step depends on have been emitted.
 */
typedef struct BlockSequenceReassemblyStep
{
#ifdef USE_ASSERT_CHECKING
	/* Used for cross-checks only for now. */
	BlockNumber block;
#endif

	/* BSEQ_DEFERRED_REGISTER or a valid register. */
	BufferAssemblerRegister reg;

	/* Where to find the register if reg is BSEQ_DEFERRED_REGISTER. */
	BlockSequencerGroupIndex group;
	BlockSequencerBlockIndex index;
}			BlockSequenceReassemblyStep;

DEFINE_ALLOCATING_SIMPLEQUEUE(block_sequencer_reassembly_queue,
							  BlockSequenceReassemblyStep);
DEFINE_ALLOCATING_SIMPLEQUEUE(block_sequencer_overflow_queue, BlockNumber);

typedef struct BlockSequencer
{
	/*
	 * If too many blocks are push in without getting any out, sequenced
	 * blocks will be buffered here.
	 */
	block_sequencer_overflow_queue overflow_queue;

	/*
	 * Bitmaps showing which resources have passed a trigger threshold.  If
	 * any bit of trigger.full is set, the window is full.  If all bits of low
	 * are clear, recommend increasing the window by pushing in more blocks.
	 */
	struct
	{
		int			low;
		int			full;
	}			trigger;

	/*
	 * Queue of groups, in creation order.  Groups are allocated at head and
	 * reclaimed by tail.
	 *
	 * The append group is the newest open group, and always behind head.
	 * Register allocation is deferred when blocks are appended to this group,
	 * because input order == projected sequencing order.  If a defererred
	 * allocation block is not reordered before _get_block() removes it from
	 * the window, no register is ever allocated, reducing register pressure
	 * in a common case.
	 *
	 * The sequencing group is the oldest open group, from which _get_block()
	 * consumes the lowest block.  It is only ahead of tail while unresolved
	 * references to defererred allocations hold extra references.
	 */
	struct
	{
		BlockSequencerGroupIndex head;
		BlockSequencerGroupIndex append;
		BlockSequencerGroupIndex sequencing;
		BlockSequencerGroupIndex tail;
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
		BlockSequencerRange count;
		BlockSequencerGroupIndex group[BSEQ_MAX_GROUPS];
		alignas(BSEQ_RANGE_ALIGN) BlockNumber first[BSEQ_MAX_GROUPS];
		alignas(BSEQ_RANGE_ALIGN) BlockNumber final[BSEQ_MAX_GROUPS];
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
		block_sequencer_reassembly_queue queue;
	}			reassembly;

	BlockSequencerStats *stats;
} BlockSequencer;

static BlockNumber
			block_sequencer_get_block_internal(BlockSequencer *sequencer);

static void
block_sequencer_ensure_space(BlockSequencer *sequencer, int mask)
{
	if (likely((sequencer->trigger.full & mask) == 0))
		return;

	while (sequencer->trigger.full & mask)
	{
		BlockNumber block = block_sequencer_get_block_internal(sequencer);

		if (block == InvalidBlockNumber)
			break;
		block_sequencer_overflow_queue_enqueue(&sequencer->overflow_queue,
											   block);
	}
}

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
	block_sequencer_overflow_queue_init(&sequencer->overflow_queue, 16);
	sequencer->reassembly.assembler = reassembler;
	if (sequencer->reassembly.assembler)
		block_sequencer_reassembly_queue_init(&sequencer->reassembly.queue, 16);

	block_sequencer_reset(sequencer);

	return sequencer;
}

void
block_sequencer_reset(BlockSequencer *sequencer)
{
	block_sequencer_overflow_queue_reset(&sequencer->overflow_queue);

	sequencer->trigger.low = 0;
	sequencer->trigger.full = 0;

	sequencer->groups.head = 0;
	sequencer->groups.sequencing = 0;
	sequencer->groups.append = 0;
	sequencer->groups.tail = 0;

	sequencer->ranges.count = 0;

	for (BlockSequencerRange i = 0; i < BSEQ_MAX_GROUPS; ++i)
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
		block_sequencer_reassembly_queue_reset(&sequencer->reassembly.queue);
	}

	if (sequencer->stats)
		memset(sequencer->stats, 0, sizeof(*sequencer->stats));
}

void
block_sequencer_end(BlockSequencer *sequencer)
{
	block_sequencer_overflow_queue_free(&sequencer->overflow_queue);

	if (sequencer->reassembly.assembler)
		block_sequencer_reassembly_queue_free(&sequencer->reassembly.queue);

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

	Assert((sequencer->trigger.full & BSEQ_RES_REGISTER) == 0);

	reg = pg_rightmost_one_pos64(sequencer->reassembly.free_registers);
	sequencer->reassembly.free_registers &= ~(UINT64_C(1) << reg);
	sequencer->reassembly.live_registers &= ~(UINT64_C(1) << reg);

	Assert(sequencer->reassembly.register_refs[reg] == 0);
	sequencer->reassembly.register_refs[reg] = 1;

	if (sequencer->reassembly.free_registers == 0)
		sequencer->trigger.full |= BSEQ_RES_REGISTER;
	else if ((sequencer->trigger.low & BSEQ_RES_REGISTER) == 0 &&
			 block_sequencer_register_count_free(sequencer) <
			 BUFASM_MAX_REGISTERS - BSEQ_LOW_REGISTER)
		sequencer->trigger.low |= BSEQ_RES_REGISTER;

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

		if ((sequencer->trigger.low & BSEQ_RES_REGISTER) &&
			block_sequencer_register_count_free(sequencer) < BSEQ_LOW_REGISTER)
			sequencer->trigger.low &= ~BSEQ_RES_REGISTER;
		if (sequencer->trigger.full & BSEQ_RES_REGISTER)
			sequencer->trigger.full &= ~BSEQ_RES_REGISTER;
	}
}

/*
 * Free "some" registers to make progress after running out of them.  This
 * always makes progress, but the caller shouldn't assume that anything it has
 * computed about the current sequencing state is still valid on return.
 */
static void
block_sequencer_drain_registers(BlockSequencer *sequencer)
{
	const int	some = BUFASM_MAX_REGISTERS - BSEQ_LOW_REGISTER;

	while (block_sequencer_register_count_free(sequencer) < some)
		block_sequencer_overflow_queue_enqueue(&sequencer->overflow_queue,
											   block_sequencer_get_block_internal(sequencer));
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
	BlockSequencerRange range = group_p->range;
	BlockNumber range_first = sequencer->ranges.first[range];
	size_t		index;
	BlockSequenceReassemblyStep step;
	BufferAssemblerRegister reg;

	Assert(sequencer->reassembly.assembler);

	/* Caller has adjusted range, and block must be one of the extremes. */
	Assert(group_p->range != BSEQ_INVALID_RANGE);
	Assert(block == range_first || block == sequencer->ranges.final[range]);

	index = group_p->block_ref_base + (block - range_first);
	index &= BSEQ_MAX_BLOCKS - 1;

	if (out_of_order)
	{
		reg = block_sequencer_register_allocate(sequencer);
		step.group = 0;
		step.index = 0;
	}
	else
	{
		/*
		 * Deferred register allocations hold a reference on the group, that
		 * will be released by block_sequencer_emit_reassembly_code() once is
		 * has checked the outcome.
		 */
		reg = BSEQ_DEFERRED_REGISTER;
		step.group = group_p - sequencer->groups.data;
		step.index = index;
		group_p->refcount++;
	}

	group_p->registers[index] = reg;
	step.reg = reg;

#ifdef USE_ASSERT_CHECKING
	step.block = block;
#endif

	block_sequencer_reassembly_queue_enqueue(&sequencer->reassembly.queue, step);
}

static void
block_sequencer_block_ref_clone(BlockSequencer *sequencer,
								BlockSequencerGroup *group_p,
								BlockNumber block)
{
	BlockSequencerRange range = group_p->range;
	BlockNumber range_first = sequencer->ranges.first[range];
	size_t		index;
	BlockSequenceReassemblyStep step;
	BufferAssemblerRegister reg;

	Assert(sequencer->reassembly.assembler);

	/* Find register. */
	Assert(group_p->range != BSEQ_INVALID_RANGE);
	Assert(block >= sequencer->ranges.first[group_p->range]);
	Assert(block <= sequencer->ranges.final[group_p->range]);
	index = group_p->block_ref_base + (block - range_first);
	index &= BSEQ_MAX_BLOCKS - 1;

	/* If allocation deferred, force it now. */
	reg = group_p->registers[index];
	if (reg == BSEQ_DEFERRED_REGISTER)
	{
		reg = block_sequencer_register_allocate(sequencer);
		group_p->registers[index] = reg;
	}

	Assert(sequencer->reassembly.register_refs[reg] > 0);
	sequencer->reassembly.register_refs[reg]++;

	step.reg = reg;
	step.group = 0;
	step.index = 0;

#ifdef USE_ASSERT_CHECKING
	step.block = block;
#endif

	block_sequencer_reassembly_queue_enqueue(&sequencer->reassembly.queue, step);
}

static size_t
block_sequencer_busy_groups(BlockSequencer *sequencer)
{
	return (sequencer->groups.head - sequencer->groups.tail) & BSEQ_GROUPS_MASK;
}

static BlockSequencerGroup *
block_sequencer_group_allocate(BlockSequencer *sequencer, BlockNumber block)
{
	BlockSequencerGroupIndex group = sequencer->groups.head;
	BlockSequencerGroup *group_p = &sequencer->groups.data[group];
	BlockSequencerRange range;

	Assert((sequencer->trigger.full & (BSEQ_RES_GROUP | BSEQ_RES_RANGE)) == 0);

	Assert(sequencer->ranges.count < BSEQ_MAX_GROUPS);
	range = group_p->range = sequencer->ranges.count++;
	sequencer->ranges.first[range] = block;
	sequencer->ranges.final[range] = block;
	sequencer->ranges.group[range] = group;
	sequencer->groups.append = group;
	group_p->block_ref_base = 0;
	group_p->refcount = 1;

	if (sequencer->reassembly.assembler)
		block_sequencer_block_ref_new(sequencer, group_p, block, false);

	sequencer->groups.head++;
	sequencer->groups.head &= BSEQ_GROUPS_MASK;
	Assert(sequencer->groups.head != sequencer->groups.tail);

	if (sequencer->ranges.count == BSEQ_FULL_RANGE)
		sequencer->trigger.full |= BSEQ_RES_RANGE;
	if (sequencer->ranges.count == BSEQ_LOW_RANGE)
		sequencer->trigger.low |= BSEQ_RES_RANGE;
	if (block_sequencer_busy_groups(sequencer) == BSEQ_FULL_GROUP)
		sequencer->trigger.full |= BSEQ_RES_GROUP;
	if (block_sequencer_busy_groups(sequencer) == BSEQ_LOW_GROUP)
		sequencer->trigger.low |= BSEQ_RES_GROUP;

	return group_p;
}

static void
block_sequencer_group_reclaim(BlockSequencer *sequencer)
{
	bool		reclaimed = false;
	BlockSequencerGroup *group_p;

	/* 'sequencing' is the oldest open group, or head if empty. */
	while (sequencer->groups.sequencing != sequencer->groups.head)
	{
		group_p = &sequencer->groups.data[sequencer->groups.sequencing];
		if (group_p->range != BSEQ_INVALID_RANGE)
		{
			Assert(group_p->refcount > 0);
			break;
		}

		sequencer->groups.sequencing++;
		sequencer->groups.sequencing &= BSEQ_GROUPS_MASK;
	}

	/* 'tail' is the oldest referenced group, or head if empty. */
	while (sequencer->groups.tail != sequencer->groups.head)
	{
		group_p = &sequencer->groups.data[sequencer->groups.tail];
		if (group_p->refcount > 0)
			break;

		Assert(group_p->range == BSEQ_INVALID_RANGE);

		sequencer->groups.tail++;
		sequencer->groups.tail &= BSEQ_GROUPS_MASK;
		reclaimed = true;
	}

	if (reclaimed)
	{
		if (block_sequencer_busy_groups(sequencer) < BSEQ_FULL_GROUP)
			sequencer->trigger.full &= ~BSEQ_RES_GROUP;
		if (block_sequencer_busy_groups(sequencer) < BSEQ_LOW_GROUP)
			sequencer->trigger.low &= ~BSEQ_RES_GROUP;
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

	sequencer->groups.append = sequencer->groups.head;
	while (group != sequencer->groups.tail)
	{
		group--;
		group &= BSEQ_GROUPS_MASK;

		if (sequencer->groups.data[group].range != BSEQ_INVALID_RANGE)
			break;

		sequencer->groups.append = group;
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
	BlockSequencerRange range = group_p->range;
	BlockSequencerRange top;

	Assert(range != BSEQ_INVALID_RANGE);
	Assert(range < sequencer->ranges.count);
	Assert(sequencer->ranges.group[range] == group_p - sequencer->groups.data);

	Assert(group_p->refcount > 0);
	group_p->refcount--;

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

	if (sequencer->ranges.count == BSEQ_LOW_RANGE - 1)
		sequencer->trigger.low &= ~BSEQ_RES_RANGE;
	if (sequencer->trigger.full & BSEQ_RES_RANGE)
		sequencer->trigger.full &= ~BSEQ_RES_RANGE;

	if (sequencer->groups.append == group_p - sequencer->groups.data)
		block_sequencer_retract_append(sequencer);

	block_sequencer_group_reclaim(sequencer);
}

/*
 * Make sure every referenced block has a register.  Returns true on success,
 * and false if there aren't enough free registers.
 */
static bool
block_sequencer_group_reorder(BlockSequencer *sequencer,
							  BlockSequencerGroup *group_p)
{
	BlockSequencerRange range = group_p->range;
	BlockNumber first = sequencer->ranges.first[range];
	BlockNumber final = sequencer->ranges.final[range];
	size_t		index = group_p->block_ref_base;
	int			blocks = final - first + 1;

	Assert(sequencer->reassembly.assembler);
	Assert(group_p->range != BSEQ_INVALID_RANGE);

	for (int i = 0; i < blocks; ++i)
	{
		Assert(group_p->registers[index] != BUFASM_INVALID_REGISTER);
		if (group_p->registers[index] == BSEQ_DEFERRED_REGISTER)
		{
			if (sequencer->trigger.full & BSEQ_RES_REGISTER)
				return false;
			group_p->registers[index] =
				block_sequencer_register_allocate(sequencer);
		}

		index++;
		index &= BSEQ_MAX_BLOCKS - 1;
	}

	return true;
}

/*
 * Check if group a was created before group b.
 */
static bool
block_sequencer_group_precedes(BlockSequencer *sequencer,
							   BlockSequencerGroupIndex a,
							   BlockSequencerGroupIndex b)
{
	BlockSequencerGroupIndex a_rank = (a - sequencer->groups.tail) % BSEQ_GROUPS_MASK;
	BlockSequencerGroupIndex b_rank = (b - sequencer->groups.tail) % BSEQ_GROUPS_MASK;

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
	Assert(block_sequencer_group_precedes(sequencer, dst, src));

	/*
	 * If src is about to be appended to dst, then the existing blocks of dst
	 * are not reordered, so we can skip it and hopefully save some registers.
	 */
	dst = (dst + dst_appending) & BSEQ_GROUPS_MASK;

	for (;;)
	{
		BlockSequencerGroup *group_p = &sequencer->groups.data[dst];

		if (group_p->range == BSEQ_INVALID_RANGE)
			continue;

		if (!block_sequencer_group_reorder(sequencer, group_p))
			return false;

		if (dst == src)
			break;

		dst = (dst + 1) & BSEQ_GROUPS_MASK;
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
	BlockSequencerRange dst_range = dst_group_p->range;
	BlockSequencerRange src_range = src_group_p->range;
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
			dst_index = dst_group_p->block_ref_base + dst_blocks;
		}
		else
		{
			dst_group_p->block_ref_base -= src_blocks;
			dst_group_p->block_ref_base &= BSEQ_MAX_BLOCKS - 1;
			dst_index = dst_group_p->block_ref_base;
		}
		src_index = src_group_p->block_ref_base;

		for (int i = 0; i < src_blocks; ++i)
		{
			dst_group_p->registers[dst_index] = src_group_p->registers[src_index];
			src_index = (src_index + 1) & (BSEQ_MAX_BLOCKS - 1);
			dst_index = (dst_index + 1) & (BSEQ_MAX_BLOCKS - 1);
		}
	}

	/* Close src. */
	block_sequencer_group_close(sequencer, src_group_p);

	return true;
}

/*
 * We added a block to range a, to the right if appended is true and otherwise
 * to the left.  See if it is now ajacent to another range.
 */
static void
block_sequencer_try_to_merge(BlockSequencer *sequencer,
							 BlockSequencerRange a,
							 BlockNumber block,
							 bool appended)
{
	const BlockNumber needle = appended ? block + 1 : block - 1;
	const BlockNumber *restrict haystack =
		pg_assume_aligned(appended ? &sequencer->ranges.first : &sequencer->ranges.final,
						  BSEQ_RANGE_ALIGN);
	const		BlockSequencerRange count = TYPEALIGN(BSEQ_RANGE_ROUND, sequencer->ranges.count);
	BlockSequencerRange b = BSEQ_INVALID_RANGE;
	BlockSequencerGroupIndex a_group;
	BlockSequencerGroupIndex b_group;
	BlockSequencerGroupIndex dst_group;
	BlockSequencerGroupIndex src_group;
	BlockSequencerGroup *a_p;
	BlockSequencerGroup *b_p;
	bool		dst_appending;

	/* Reject mergeability as fast as possible. */
	for (BlockSequencerRange i = 0; i < count; i++)
	{
		if (haystack[i] == needle)
		{
			b = i;
			BSEQ_BREAK_UNLESS_VECTORIZABLE;
		}
	}
	if (likely(b == BSEQ_INVALID_RANGE))
		return;

	Assert(b < sequencer->ranges.count);

	if ((sequencer->ranges.final[a] - sequencer->ranges.first[a]) + 1 +
		(sequencer->ranges.final[b] - sequencer->ranges.first[b]) + 1 > BSEQ_MAX_BLOCKS)
		return;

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

	while (!block_sequencer_group_merge(sequencer,
										dst_group,
										src_group,
										dst_appending))
	{
		Assert(sequencer->reassembly.assembler);

		/* Ran out of registers, so free some up. */
		block_sequencer_drain_registers(sequencer);

		/* Does the merge opportunity still exist? */
		if (a_p->range != a || b_p->range != b)
			break;
		if (appended)
		{
			if (sequencer->ranges.first[b] != block + 1 ||
				sequencer->ranges.final[a] != block)
				break;
		}
		else
		{
			if (sequencer->ranges.final[b] != block - 1 ||
				sequencer->ranges.first[a] != block)
				break;
		}
	}
}

static void
block_sequencer_emit_reassembly_code(BlockSequencer *sequencer,
									 BlockSequencerGroup *sequenced_group_p,
									 BlockNumber sequenced_block,
									 BufferAssemblerRegister *sequenced_reg)
{
	Assert(sequencer->reassembly.assembler);

	/*
	 * "sequenced_block" is about to be returned by _get_block(), and
	 * disappear from the sequencing window.  Emit code to store the
	 * corresponding sequenced buffer in a register, if one has been assigned.
	 */
	if (*sequenced_reg == BSEQ_DEFERRED_REGISTER)
	{
		/* Never got one. */
		*sequenced_reg = BUFASM_INVALID_REGISTER;
	}
	else if (*sequenced_reg != BUFASM_INVALID_REGISTER)
	{
		/* Has a register.  Emit code to store the buffer for later. */
		buffer_assembler_emit(sequencer->reassembly.assembler,
							  BUFASM_OP_IN,
							  *sequenced_reg);
		block_sequencer_register_set_store_emitted(sequencer, *sequenced_reg);
	}

	/* Emit as much code as we can based on the stored emitted so far. */
	do
	{
		BlockSequenceReassemblyStep step;
		BufferAssemblerRegister reg;
		BlockSequencerGroup *group_p = NULL;

		step = block_sequencer_reassembly_queue_peek(&sequencer->reassembly.queue);

		reg = step.reg;

		if (reg == BSEQ_DEFERRED_REGISTER)
		{
			/* Find out if this block later got a register. */
			group_p = &sequencer->groups.data[step.group];
			reg = group_p->registers[step.index];

			/* No, but it hasn't been sequenced yet, so stop here. */
			if (reg == BSEQ_DEFERRED_REGISTER)
				break;
		}

		/* Stop here if store hasn't been emitted yet. */
		if (reg != BUFASM_INVALID_REGISTER &&
			!block_sequencer_register_is_store_emitted(sequencer, reg))
			break;

		/* We can make some progress. */
		block_sequencer_reassembly_queue_dequeue(&sequencer->reassembly.queue);
		if (group_p)
		{
			/* Release the deferred check's reference. */
			Assert(group_p->refcount > 0);
			if (--group_p->refcount == 0)
				block_sequencer_group_reclaim(sequencer);
		}

		if (reg == BUFASM_INVALID_REGISTER)
		{
			/* In sync, so emit code to spit a buffer straight back out. */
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
	while (!block_sequencer_reassembly_queue_is_empty(&sequencer->reassembly.queue));
}

static BlockNumber
block_sequencer_get_block_internal(BlockSequencer *sequencer)
{
	BlockSequencerGroup *group_p;
	BlockNumber sequenced_block;

	/* Run out of blocks? */
	if (sequencer->groups.sequencing == sequencer->groups.head)
		return InvalidBlockNumber;

	/* Consume lowest block from the oldest range. */
	group_p = &sequencer->groups.data[sequencer->groups.sequencing];
	Assert(group_p->range != BSEQ_INVALID_RANGE);
	Assert(group_p->refcount > 0);
	Assert(sequencer->ranges.group[group_p->range] == sequencer->groups.sequencing);
	Assert(sequencer->ranges.final[group_p->range] >= sequencer->ranges.first[group_p->range]);
	sequenced_block = sequencer->ranges.first[group_p->range];

	/* Emit buffer reassembly instructions. */
	if (sequencer->reassembly.assembler)
	{
		BufferAssemblerRegister *sequenced_block_reg_p;

		sequenced_block_reg_p = &group_p->registers[group_p->block_ref_base];

		block_sequencer_emit_reassembly_code(sequencer,
											 group_p,
											 sequenced_block,
											 sequenced_block_reg_p);
	}

	/* Advance to the next coalesced block. */
	group_p->block_ref_base++;
	group_p->block_ref_base &= BSEQ_MAX_BLOCKS - 1;
	if (sequencer->ranges.first[group_p->range]++ ==
		sequencer->ranges.final[group_p->range])
		block_sequencer_group_close(sequencer, group_p);

	return sequenced_block;
}

/*
 * Simple interface that just returns block numbers in sequenced order.
 */
BlockNumber
block_sequencer_get_block(BlockSequencer *sequencer)
{
	/*
	 * If we were forced to spill to the overflow queue due to lack of
	 * workspace in _put_block(), drain the overflow queue first.
	 */
	if (unlikely(!block_sequencer_overflow_queue_is_empty(&sequencer->overflow_queue)))
		return block_sequencer_overflow_queue_dequeue(&sequencer->overflow_queue);

	return block_sequencer_get_block_internal(sequencer);
}

/*
 * Interface that returns blocks, but also a level indicator that can be used
 * to replenish the window by calling block_sequencer_put_block() until it
 * returns true.
 */
BlockSequencerOut
block_sequencer_get_block_and_trigger(BlockSequencer *sequencer)
{
	BlockSequencerOut out;

	out.block = block_sequencer_get_block(sequencer);
	out.window_low = sequencer->trigger.low == 0;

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
	const		BlockSequencerRange count =
		TYPEALIGN(BSEQ_RANGE_ROUND, sequencer->ranges.count);
	BlockSequencerCombineResult result;

	Assert(block != InvalidBlockNumber);

	result.match = BSEQ_COMBINE_NOT_FOUND;
	result.range = BSEQ_INVALID_RANGE;

#ifdef USE_ASSERT_CHECKING
	for (BlockSequencerRange i = 0; i < sequencer->ranges.count; ++i)
	{
		Assert(first[i] != InvalidBlockNumber);
		Assert(first[i] <= final[i]);
		Assert(sequencer->ranges.group[i] != BSEQ_INVALID_GROUP);
		for (BlockSequencerRange j = 0; j < sequencer->ranges.count; ++j)
			Assert(i == j || sequencer->ranges.group[j] != sequencer->ranges.group[i]);
	}

	for (BlockSequencerRange i = sequencer->ranges.count;
		 i < lengthof(sequencer->ranges.first);
		 ++i)
	{
		Assert(first[i] == InvalidBlockNumber);
		Assert(final[i] == InvalidBlockNumber);
	}
#endif

	/* XXX Figure out how to do this... */
	for (BlockSequencerRange i = 0; i < count; ++i)
	{
		if (first[i] <= block && block <= final[i])
		{
			result.match = BSEQ_COMBINE_CLONE;
			result.range = i;
			BSEQ_BREAK_UNLESS_VECTORIZABLE;
		}

		if (final[i] != InvalidBlockNumber && final[i] == preceding)
		{
			result.match = BSEQ_COMBINE_SUFFIX;
			result.range = i;
			BSEQ_BREAK_UNLESS_VECTORIZABLE;
		}

		if (first[i] != InvalidBlockNumber && first[i] == following)
		{
			result.match = BSEQ_COMBINE_PREFIX;
			result.range = i;
			BSEQ_BREAK_UNLESS_VECTORIZABLE;
		}
	}

	Assert(result.match == BSEQ_COMBINE_NOT_FOUND ||
		   result.range < sequencer->ranges.count);

	return result;
}

/*
 * Insert a block number.
 *
 * Blocks are always accepted, but a false return value indicates that a
 * sequenced block should be consumed to avoid overflowing (see also the
 * result from block_sequencer_get_block_and_trigger()).
 */
bool
block_sequencer_put_block(BlockSequencer *sequencer, BlockNumber block)
{
	BlockSequencerGroupIndex group;
	BlockSequencerGroup *group_p;
	BlockSequencerCombineResult combine;

	block_sequencer_ensure_space(sequencer,
								 BSEQ_RES_RANGE |
								 BSEQ_RES_REGISTER |
								 BSEQ_RES_GROUP);

retry:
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
			block_sequencer_block_ref_clone(sequencer, group_p, block);
		if (sequencer->stats)
			sequencer->stats->clone++;
		return sequencer->trigger.full == 0;
	}
	else if (combine.match == BSEQ_COMBINE_SUFFIX &&
			 sequencer->ranges.final[combine.range] -
			 sequencer->ranges.first[combine.range] < BSEQ_MAX_BLOCKS - 1)
	{
		sequencer->ranges.final[combine.range]++;

		if (sequencer->reassembly.assembler)
			block_sequencer_block_ref_new(sequencer,
										  group_p,
										  block,
										  group != sequencer->groups.append);

		block_sequencer_try_to_merge(sequencer, combine.range, block, true);
		return sequencer->trigger.full == 0;
	}
	else if (combine.match == BSEQ_COMBINE_PREFIX &&
			 sequencer->ranges.final[combine.range] -
			 sequencer->ranges.first[combine.range] < BSEQ_MAX_BLOCKS - 1)
	{
		if (unlikely(sequencer->reassembly.assembler &&
					 !block_sequencer_group_reorder(sequencer, group_p)))
		{
			/* Not enough registers.  Drain and reassess. */
			block_sequencer_drain_registers(sequencer);
			goto retry;
		}

		sequencer->ranges.first[combine.range]--;

		if (sequencer->reassembly.assembler)
		{
			group_p->block_ref_base--;
			group_p->block_ref_base &= BSEQ_MAX_BLOCKS - 1;
			block_sequencer_block_ref_new(sequencer, group_p, block, true);
		}

		block_sequencer_try_to_merge(sequencer, combine.range, block, false);
		return sequencer->trigger.full == 0;
	}

	/* Create a new island group for this block. */
	block_sequencer_group_allocate(sequencer, block);
	return sequencer->trigger.full == 0;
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
	Assert(block_sequencer_get_block(sequencer) == block);
}

static void
expect_get_block_reject(BlockSequencer *sequencer)
{
	Assert(block_sequencer_get_block(sequencer) == InvalidBlockNumber);
}

static void
expect_put_buffer_reject(BufferAssembler *ba, BlockNumber block)
{
	Assert(buffer_assembler_put(ba, block) == false);
}

static void
expect_put_block(BlockSequencer *sequencer, BlockNumber block)
{
	/* currently no return code due to design with overflow queue */
	block_sequencer_put_block(sequencer, block);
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
	Assert(sequencer->groups.tail == sequencer->groups.head);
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

	/* Sequencing with no reassembly. */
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


	/* Sequencing with reassembly. */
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

	/* Running out of groups doesn't prevent progress. */
	for (int i = 0; i < BSEQ_MAX_GROUPS * 2; i++)
		expect_put_block(sequencer, i * 2 + 1);
	for (int i = 0; i < BSEQ_MAX_GROUPS * 2; i++)
		expect_get_block(sequencer, i * 2 + 1);
	expect_get_block_reject(sequencer);
	expect_empty_sequencer(sequencer);
	for (int i = 0; i < BSEQ_MAX_GROUPS * 2; i++)
	{
		expect_put_buffer(ba, i * 2 + 1);
		expect_get_buffer(ba, i * 2 + 1);
	}
	expect_get_buffer_reject(ba);
	expect_empty_assembler(ba);

	/* Running out of registers doesn't prevent progress. */
	for (int i = 0; i < BUFASM_MAX_REGISTERS * 2; i++)
	{
		in[i] = 1 + BUFASM_MAX_REGISTERS * 2 - i;
		expect_put_block(sequencer, in[i]);
	}
	for (int i = 0; i < BUFASM_MAX_REGISTERS * 2; i++)
		out[i] = block_sequencer_get_block(sequencer);
	for (int i = 0; i < BUFASM_MAX_REGISTERS * 2; i++)
		Assert(out[i] != InvalidBlockNumber);
	expect_get_block_reject(sequencer);
	expect_empty_sequencer(sequencer);
	for (int i = 0; i < BUFASM_MAX_REGISTERS * 2; i++)
		mock_pin_buffer(in[i], pin_count);
	for (int i = 0, j = 0; i < BUFASM_MAX_REGISTERS * 2;)
	{
		Buffer		b;

		if (buffer_assembler_put(ba, out[i]))
			i++;
		while ((b = buffer_assembler_get(ba)) != InvalidBuffer)
		{
			Assert(b == in[j++]);
			mock_release_buffer(b, pin_count);
		}
	}
	expect_get_buffer_reject(ba);
	expect_empty_assembler(ba);

	block_sequencer_end(sequencer);
	buffer_assembler_end(ba);
#endif
}
