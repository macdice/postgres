/*-------------------------------------------------------------------------
 *
 * xlogprefetcher.c
 *		Prefetching support for recovery.
 *
 * Portions Copyright (c) 2022-2026, PostgreSQL Global Development Group
 * Portions Copyright (c) 1994, Regents of the University of California
 *
 *
 * IDENTIFICATION
 *		src/backend/access/transam/xlogprefetcher.c
 *
 * This module provides a drop-in replacement for an XLogReader that tries to
 * minimize I/O stalls by looking ahead in the WAL.  If blocks that will be
 * accessed in the near future are not already in the buffer pool, it initiates
 * I/Os that might complete before the caller eventually needs the data.  When
 * referenced blocks are found in the buffer pool already, the buffer is
 * recorded in the decoded record so that XLogReadBufferForRedo() can try to
 * avoid a second buffer mapping table lookup.
 *
 * Currently, only the main fork is considered for prefetching.  Currently,
 * prefetching is only effective on systems where PrefetchBuffer() does
 * something useful (mainly Linux).
 *
 *-------------------------------------------------------------------------
 */

#include "postgres.h"

#include "access/xact.h"
#include "access/xlog.h"
#include "access/xlogprefetcher.h"
#include "access/xlogreader.h"
#include "catalog/pg_control.h"
#include "catalog/storage_xlog.h"
#include "commands/dbcommands_xlog.h"
#include "executor/instrument_node.h"	/* for type IOStats */
#include "funcapi.h"
#include "lib/simplequeue.h"
#include "miscadmin.h"
#include "port/atomics.h"
#include "storage/bufmgr.h"
#include "storage/fd.h"
#include "storage/read_stream_pool.h"
#include "storage/shmem.h"
#include "storage/smgr.h"
#include "storage/subsystems.h"
#include "utils/builtins.h"
#include "utils/fmgrprotos.h"
#include "utils/guc_hooks.h"
#include "utils/hsearch.h"
#include "utils/timestamp.h"
#include "utils/tuplestore.h"

/* Define to log internal debugging messages. */
/* #define XLOGPREFETCHER_DEBUG_LEVEL LOG */

/* GUCs */
int			recovery_prefetch = RECOVERY_PREFETCH_ON;
int			recovery_prefetch_streams = 8;
int			recovery_prefetch_buffers = -1;
bool		recovery_prefetch_statistics = true;

#define RecoveryPrefetchEnabled() \
		(recovery_prefetch != RECOVERY_PREFETCH_OFF)

static int	XLogPrefetchReconfigureCount = 0;

DEFINE_ALLOCATING_SIMPLEQUEUE(buffer_queue, Buffer);

/*
 * A prefetcher.  This is a mechanism that wraps an XLogReader, prefetching
 * blocks that will be soon be referenced, to try to avoid IO stalls.
 */
struct XLogPrefetcher
{
	/* WAL reader and current reading state. */
	XLogReaderState *reader;
	DecodedXLogRecord *record;
	int			next_block_id;

	/* Book-keeping to avoid accessing blocks that don't exist yet. */
	HTAB	   *filter_table;
	dlist_head	filter_queue;

	/* Book-keeping to disable prefetching temporarily. */
	XLogRecPtr	no_readahead_until;

	ReadStreamPool *stream_pool;
	IOLimiter  *io_limiter;
	buffer_queue start_lock_buffers;

	XLogRecPtr	begin_ptr;

	int			reconfigure_count;
};

/*
 * A temporary filter used to track block ranges that haven't been created
 * yet, whole relations that haven't been created yet, and whole relations
 * that (we assume) have already been dropped, or will be created by bulk WAL
 * operators.
 */
typedef struct XLogPrefetcherFilter
{
	RelFileLocator rlocator;
	XLogRecPtr	filter_until_replayed;
	BlockNumber filter_from_block;
	dlist_node	link;
} XLogPrefetcherFilter;

/*
 * Counters exposed in shared memory for pg_stat_recovery_prefetch and
 * pg_stat_recovery_prefetch_streams.
 */
typedef struct XLogPrefetchStats
{
	/* Counters */
	pg_atomic_uint64 reset_time;	/* Time of last reset. */
	pg_atomic_uint64 skip_new;	/* New/missing blocks filtered. */
	pg_atomic_uint64 sync_read; /* Fell back to syncronous (if miss). */
	pg_atomic_uint64 lock_fpi;	/* FPI restored. */
	pg_atomic_uint64 lock_init; /* Initialized. */

	/* Dynamic values */
	int			wal_distance;	/* Number of WAL bytes ahead. */

	/*
	 * This is stored in shared memory for cheap observability of pins and IOs
	 * for ReadStreamPool and the FPI/BKPBLOCK_WILL_INIT logic.
	 */
	IOLimiter	io_limiter_storage;

	/* Stream statistics (if recovery_prefetch_statistics=on). */
	ReadStreamPoolStats stats_storage[XLOGPREFETCHER_MAX_STREAMS + 1];
} XLogPrefetchStats;

static inline void XLogPrefetcherAddFilter(XLogPrefetcher *prefetcher,
										   RelFileLocator rlocator,
										   BlockNumber blockno,
										   XLogRecPtr lsn);
static inline bool XLogPrefetcherIsFiltered(XLogPrefetcher *prefetcher,
											RelFileLocator rlocator,
											BlockNumber blockno);
static inline void XLogPrefetcherCompleteFilters(XLogPrefetcher *prefetcher,
												 XLogRecPtr replaying_lsn);
static SMgrBlock XLogPrefetcherNextBlock(ReadStreamPool *stream_pool,
										 void *callback_private_data);

static XLogPrefetchStats *SharedStats;

static void XLogPrefetchShmemRequest(void *arg);
static void XLogPrefetchShmemInit(void *arg);

const ShmemCallbacks XLogPrefetchShmemCallbacks = {
	.request_fn = XLogPrefetchShmemRequest,
	.init_fn = XLogPrefetchShmemInit,
};

static void
XLogPrefetchShmemRequest(void *arg)
{
	ShmemRequestStruct(.name = "XLogPrefetchStats",
					   .size = sizeof(XLogPrefetchStats),
					   .ptr = (void **) &SharedStats,
		);
}

static void
XLogPrefetchShmemInit(void *arg)
{
	pg_atomic_init_u64(&SharedStats->reset_time, GetCurrentTimestamp());
	pg_atomic_init_u64(&SharedStats->skip_new, 0);
	pg_atomic_init_u64(&SharedStats->sync_read, 0);
	pg_atomic_init_u64(&SharedStats->lock_fpi, 0);
	pg_atomic_init_u64(&SharedStats->lock_init, 0);
}

/*
 * Reset all counters to zero.
 */
void
XLogPrefetchResetStats(void)
{
	pg_atomic_write_u64(&SharedStats->reset_time, GetCurrentTimestamp());
	pg_atomic_write_u64(&SharedStats->skip_new, 0);
	pg_atomic_write_u64(&SharedStats->sync_read, 0);
	pg_atomic_write_u64(&SharedStats->lock_fpi, 0);
	pg_atomic_write_u64(&SharedStats->lock_init, 0);
}

/*
 * Called when any GUC is changed that affects prefetching.
 */
void
XLogPrefetchReconfigure(void)
{
	XLogPrefetchReconfigureCount++;
}

/*
 * Increment a counter in shared memory.  This is equivalent to *counter++ on a
 * plain uint64 without any memory barrier or locking, except on platforms
 * where readers can't read uint64 without possibly observing a torn value.
 */
static inline void
XLogPrefetchIncrement(pg_atomic_uint64 *counter)
{
	Assert(AmStartupProcess() || !IsUnderPostmaster);
	pg_atomic_write_u64(counter, pg_atomic_read_u64(counter) + 1);
}

/*
 * Create a prefetcher that is ready to begin prefetching blocks referenced by
 * WAL records.
 */
XLogPrefetcher *
XLogPrefetcherAllocate(XLogReaderState *reader)
{
	XLogPrefetcher *prefetcher;
	HASHCTL		ctl;

	prefetcher = palloc0_object(XLogPrefetcher);
	prefetcher->reader = reader;
	prefetcher->io_limiter = &SharedStats->io_limiter_storage;

	ctl.keysize = sizeof(RelFileLocator);
	ctl.entrysize = sizeof(XLogPrefetcherFilter);
	prefetcher->filter_table = hash_create("XLogPrefetcherFilterTable", 1024,
										   &ctl, HASH_ELEM | HASH_BLOBS);
	dlist_init(&prefetcher->filter_queue);

	buffer_queue_init(&prefetcher->start_lock_buffers, 16);

	SharedStats->wal_distance = 0;

	/*
	 * Configure the I/O limits that would normally apply to a single
	 * READ_STREAM_MAINTENANCE stream.  ReadStreamPool will pass this down to
	 * all member streams.
	 *
	 * We'll also respect the pin limit while dealing directly with pages that
	 * will be initialized directly by recovery.
	 *
	 * XXX Probably need a better way to initialize this. XXX Need to pick up
	 * ALTER SYSTEM changes.
	 */
	memset(prefetcher->io_limiter, 0, sizeof(*prefetcher->io_limiter));
	prefetcher->io_limiter->max_ios = maintenance_io_concurrency;
	prefetcher->io_limiter->max_buffers =
		(maintenance_io_concurrency + 1) * io_combine_limit;

	/*
	 * XLogPrefetcherNextBlock() reads the WAL with XLogReader, which uses a
	 * callback to fetch WAL pages.  The callback used meets the requirements
	 * for READ_STREAM_USE_BATCHING environment.  (We'd need to think about
	 * that if changing the callback though, especially if it does AIO.)
	 */
	prefetcher->stream_pool = read_stream_pool_begin(READ_STREAM_POOL_IN_RECOVERY |
													 READ_STREAM_POOL_MAINTENANCE |
													 READ_STREAM_POOL_USE_BATCHING,
													 recovery_prefetch_streams,
													 recovery_prefetch_buffers,
													 XLogPrefetcherNextBlock,
													 prefetcher);
	read_stream_pool_bind_io_limiter(prefetcher->stream_pool,
									 prefetcher->io_limiter);
	read_stream_pool_set_stats_storage(prefetcher->stream_pool,
									   SharedStats->stats_storage,
									   lengthof(SharedStats->stats_storage));
	read_stream_pool_enable_stats(prefetcher->stream_pool,
								  recovery_prefetch_statistics);

	/* Change counter for GUC parameters. */
	prefetcher->reconfigure_count = XLogPrefetchReconfigureCount;

	return prefetcher;
}

/*
 * Destroy a prefetcher and release all resources.
 */
void
XLogPrefetcherFree(XLogPrefetcher *prefetcher)
{
	/*
	 * If we called StartLockForRedo() while reading ahead, but then were
	 * promoted without ever replaying the record that was expected to call
	 * CompleteLockForRedo(), cancel that.  This clears the
	 * BM_RECOVERY_WILL_INIT flags (which have no effect on a primary but it's
	 * good to be tidy), and more importanty releases the pins.
	 */
	while (!buffer_queue_is_empty(&prefetcher->start_lock_buffers))
	{
		Buffer		abandoned;

		abandoned = buffer_queue_dequeue(&prefetcher->start_lock_buffers);
		CancelLockBufferForRedo(abandoned);
		io_limiter_decrement_buffers(prefetcher->io_limiter);
	}

	/*
	 * Similarly, ReadStream shutdown waits for outstanding (abandoned) IOs
	 * and releases the pins on any unconsumed buffers.
	 */
	read_stream_pool_end(prefetcher->stream_pool);

	hash_destroy(prefetcher->filter_table);
	pfree(prefetcher);
}

/*
 * Provide access to the reader.
 */
XLogReaderState *
XLogPrefetcherGetReader(XLogPrefetcher *prefetcher)
{
	return prefetcher->reader;
}

/*
 * A ReadStreamPool callback that generates a stream of block references by
 * looking ahead in the WAL, which XLogPrefetcherReadRecord() will later
 * consume.
 */
static SMgrBlock
XLogPrefetcherNextBlock(ReadStreamPool *stream_pool,
						void *callback_private_data)
{
	XLogPrefetcher *prefetcher = (XLogPrefetcher *) callback_private_data;
	XLogReaderState *reader = prefetcher->reader;
	XLogRecPtr	replaying_lsn = reader->ReadRecPtr;

	/*
	 * We keep track of the record and block we're up to between calls with
	 * prefetcher->record and prefetcher->next_block_id.
	 */
	for (;;)
	{
		DecodedXLogRecord *record;
		uint8		rmid;
		uint8		record_type;

		/* Try to read a new future record, if we don't already have one. */
		if (prefetcher->record == NULL)
		{
			bool		nonblocking;

			/*
			 * If there are already records or an error queued up that could
			 * be replayed, we don't want to block here.  Otherwise, it's OK
			 * to block waiting for more data: presumably the caller has
			 * nothing else to do.
			 */
			nonblocking = XLogReaderHasQueuedRecordOrError(reader);

			/* Readahead is disabled until we replay past a certain point. */
			if (nonblocking && replaying_lsn <= prefetcher->no_readahead_until)
				return read_stream_pool_pause(stream_pool);

			record = XLogReadAhead(prefetcher->reader, nonblocking);
			if (record == NULL)
			{
				/*
				 * We can't read any more, due to an error or lack of data in
				 * nonblocking mode.  Don't try to read ahead again until
				 * we've replayed everything already decoded.
				 */
				if (nonblocking && prefetcher->reader->decode_queue_tail)
					prefetcher->no_readahead_until =
						prefetcher->reader->decode_queue_tail->lsn;

				return read_stream_pool_pause(stream_pool);
			}

			/* We have a new record to process. */
			SharedStats->wal_distance = record->lsn - replaying_lsn;;
			prefetcher->record = record;
			prefetcher->next_block_id = 0;

			/*
			 * If prefetching is disabled, we don't need to analyze the
			 * record.  We just needed to cause one record to be decoded, so
			 * we can give up now.
			 */
			if (!RecoveryPrefetchEnabled())
				return read_stream_pool_pause(prefetcher->stream_pool);
		}
		else
		{
			/* Continue to process from last call, or last loop. */
			record = prefetcher->record;
		}

		rmid = record->header.xl_rmid;
		record_type = record->header.xl_info & ~XLR_INFO_MASK;

		/*
		 * Check for operations that require us to filter out block ranges, or
		 * pause readahead completely.
		 */
		if (replaying_lsn < record->lsn)
		{
			if (rmid == RM_XLOG_ID)
			{
				if (record_type == XLOG_CHECKPOINT_SHUTDOWN ||
					record_type == XLOG_END_OF_RECOVERY)
				{
					/*
					 * These records might change the TLI.  Avoid potential
					 * bugs if we were to allow "read TLI" and "replay TLI" to
					 * differ without more analysis.
					 */
					prefetcher->no_readahead_until = record->lsn;

#ifdef XLOGPREFETCHER_DEBUG_LEVEL
					elog(XLOGPREFETCHER_DEBUG_LEVEL,
						 "suppressing all readahead until %X/%08X is replayed due to possible TLI change",
						 LSN_FORMAT_ARGS(record->lsn));
#endif

					/* Fall through so we move past this record. */
				}
			}
			else if (rmid == RM_DBASE_ID)
			{
				/*
				 * When databases are created with the file-copy strategy,
				 * there are no WAL records to tell us about the creation of
				 * individual relations.
				 */
				if (record_type == XLOG_DBASE_CREATE_FILE_COPY)
				{
					xl_dbase_create_file_copy_rec *xlrec =
						(xl_dbase_create_file_copy_rec *) record->main_data;
					RelFileLocator rlocator =
					{InvalidOid, xlrec->db_id, InvalidRelFileNumber};

					/*
					 * Don't try to prefetch anything in this database until
					 * it has been created, or we might confuse the blocks of
					 * different generations, if a database OID or
					 * relfilenumber is reused.  It's also more efficient than
					 * discovering that relations don't exist on disk yet with
					 * ENOENT errors.
					 */
					XLogPrefetcherAddFilter(prefetcher, rlocator, 0, record->lsn);

#ifdef XLOGPREFETCHER_DEBUG_LEVEL
					elog(XLOGPREFETCHER_DEBUG_LEVEL,
						 "suppressing prefetch in database %u until %X/%08X is replayed due to raw file copy",
						 rlocator.dbOid,
						 LSN_FORMAT_ARGS(record->lsn));
#endif

					/*
					 * Don't prefetch anything in the source database either,
					 * because FlushDatabaseBuffers() doesn't like to see any
					 * pinned buffers.
					 */
					rlocator.dbOid = xlrec->src_db_id;
					XLogPrefetcherAddFilter(prefetcher, rlocator, 0, record->lsn);

#ifdef XLOGPREFETCHER_DEBUG_LEVEL
					elog(XLOGPREFETCHER_DEBUG_LEVEL,
						 "suppressing prefetch in database %u until %X/%X is replayed due to raw file copy",
						 rlocator.dbOid,
						 LSN_FORMAT_ARGS(record->lsn));
#endif
				}
				else if (record_type == XLOG_DBASE_CREATE_WAL_LOG)
				{
					xl_dbase_create_wal_log_rec *xlrec =
						(xl_dbase_create_wal_log_rec *) record->main_data;
					RelFileLocator rlocator =
					{InvalidOid, xlrec->db_id, InvalidRelFileNumber};

					/*
					 * As above, we don't want to pin buffers on the other
					 * side of a DROP, CREATE DATABASE sequence that recycles
					 * database OIDs.
					 */
					XLogPrefetcherAddFilter(prefetcher, rlocator, 0, record->lsn);
				}
				else if (record_type == XLOG_DBASE_DROP)
				{
					xl_dbase_drop_rec *xlrec =
						(xl_dbase_drop_rec *) record->main_data;
					RelFileLocator rlocator =
					{InvalidOid, xlrec->db_id, InvalidRelFileNumber};

					/*
					 * XLOG_DBASE_DROP can be used while moving between
					 * tablespaces, and in that case it invalidates buffers
					 * from all tablespaces.  That means that we also have to
					 * wait for the drop before prefetching anything in this
					 * whole DB.
					 */
					XLogPrefetcherAddFilter(prefetcher, rlocator, 0, record->lsn);
				}
			}
			else if (rmid == RM_SMGR_ID)
			{
				if (record_type == XLOG_SMGR_CREATE)
				{
					xl_smgr_create *xlrec = (xl_smgr_create *)
						record->main_data;

					if (xlrec->forkNum == MAIN_FORKNUM)
					{
						/*
						 * Don't prefetch anything for this whole relation
						 * until it has been created.  Otherwise we might
						 * confuse the blocks of different generations, if a
						 * relfilenumber is reused.  This also avoids the need
						 * to discover the problem via extra syscalls that
						 * report ENOENT.
						 *
						 * XXX I *think* this filtering is no longer needed:
						 * any new pages will surely take the
						 * BKPBLOCK_WILL_INIT path?  Needs some analysis!
						 */
						XLogPrefetcherAddFilter(prefetcher, xlrec->rlocator, 0,
												record->lsn);

#ifdef XLOGPREFETCHER_DEBUG_LEVEL
						elog(XLOGPREFETCHER_DEBUG_LEVEL,
							 "suppressing prefetch in relation %u/%u/%u until %X/%08X is replayed, which creates the relation",
							 xlrec->rlocator.spcOid,
							 xlrec->rlocator.dbOid,
							 xlrec->rlocator.relNumber,
							 LSN_FORMAT_ARGS(record->lsn));
#endif
					}
				}
				else if (record_type == XLOG_SMGR_TRUNCATE)
				{
					xl_smgr_truncate *xlrec = (xl_smgr_truncate *)
						record->main_data;

					/*
					 * Don't consider prefetching anything in the truncated
					 * range until the truncation has been performed, because
					 * the pins would get in the way of the truncation.
					 */
					XLogPrefetcherAddFilter(prefetcher, xlrec->rlocator,
											xlrec->blkno,
											record->lsn);

#ifdef XLOGPREFETCHER_DEBUG_LEVEL
					elog(XLOGPREFETCHER_DEBUG_LEVEL,
						 "suppressing prefetch in relation %u/%u/%u from block %u until %X/%08X is replayed, which truncates the relation",
						 xlrec->rlocator.spcOid,
						 xlrec->rlocator.dbOid,
						 xlrec->rlocator.relNumber,
						 xlrec->blkno,
						 LSN_FORMAT_ARGS(record->lsn));
#endif
				}
			}
			else if (rmid == RM_XACT_ID)
			{
				/*
				 * XXX If this is a COMMIT/ABORT that drops relations, we
				 * could scan "xlocators" and tell ReadStreamPool to close
				 * them.  That doesn't seem to be strictly required for
				 * correctness: invalidation will release files the
				 * SMgrRelation holds, so if a new generation of the same
				 * relfilenode number is born fast enough to matter, we won't
				 * confuse them.  ReadStreamPool will soon unpin the
				 * SMgrRelation objects when its streams are switched to new
				 * relations.
				 */
			}
		}

		/* Scan the block references, starting where we left off last time. */
		while (prefetcher->next_block_id <= record->max_block_id)
		{
			int			block_id = prefetcher->next_block_id++;
			DecodedBkpBlock *block = &record->blocks[block_id];
			SMgrRelation reln;

			if (!block->in_use)
				continue;

			Assert(!BufferIsValid(block->prefetch_buffer));
			Assert(!block->prefetch_buffer_streamed);

			/*
			 * We only stream the main fork for now.  Other forks could
			 * benefit, but require RBM_ZERO_ON_ERROR and have unusual logging
			 * protocols.
			 */
			if (block->forknum != MAIN_FORKNUM)
				continue;

			/*
			 * FPI_FOR_HINT is special, with full_page_writes = off and
			 * wal_log_hints = true, the record is solely used to include
			 * knowledge about modified blocks in the WAL.
			 */
			if (rmid == RM_XLOG_ID && record_type == XLOG_FPI_FOR_HINT &&
				!block->has_image)
				continue;

			/* Should we skip prefetching this block due to a filter? */
			if (XLogPrefetcherIsFiltered(prefetcher, block->rlocator, block->blkno))
			{
				XLogPrefetchIncrement(&SharedStats->skip_new);
				continue;
			}

			/*
			 * We could try to have a fast path for repeated references to the
			 * same relation (with some scheme to handle invalidations
			 * safely), but for now we'll call smgropen() every time.
			 */
			reln = smgropen(block->rlocator, INVALID_PROC_NUMBER);

			/*
			 * If the relation file doesn't exist on disk, for example because
			 * we're replaying after a crash and the file will be created and
			 * then unlinked by WAL that hasn't been replayed yet, suppress
			 * further prefetching in the relation until this record is
			 * replayed.
			 */
			if (!smgrexists(reln, MAIN_FORKNUM))
			{
#ifdef XLOGPREFETCHER_DEBUG_LEVEL
				elog(XLOGPREFETCHER_DEBUG_LEVEL,
					 "suppressing all prefetch in relation %u/%u/%u until %X/%08X is replayed, because the relation does not exist on disk",
					 reln->smgr_rlocator.locator.spcOid,
					 reln->smgr_rlocator.locator.dbOid,
					 reln->smgr_rlocator.locator.relNumber,
					 LSN_FORMAT_ARGS(record->lsn));
#endif
				XLogPrefetcherAddFilter(prefetcher, block->rlocator, 0,
										record->lsn);
				XLogPrefetchIncrement(&SharedStats->skip_new);
				continue;
			}

			/*
			 * If the relation isn't big enough to contain the referenced
			 * block yet, suppress prefetching of this block and higher until
			 * this record is replayed.
			 */
			if (block->blkno >= smgrnblocks(reln, block->forknum))
			{
#ifdef XLOGPREFETCHER_DEBUG_LEVEL
				elog(XLOGPREFETCHER_DEBUG_LEVEL,
					 "suppressing prefetch in relation %u/%u/%u from block %u until %X/%08X is replayed, because the relation is too small",
					 reln->smgr_rlocator.locator.spcOid,
					 reln->smgr_rlocator.locator.dbOid,
					 reln->smgr_rlocator.locator.relNumber,
					 block->blkno,
					 LSN_FORMAT_ARGS(record->lsn));
#endif
				XLogPrefetcherAddFilter(prefetcher, block->rlocator, block->blkno,
										record->lsn);
				XLogPrefetchIncrement(&SharedStats->skip_new);
				continue;
			}

			/*
			 * If there's an FPI or redo is going to initialize the page
			 * without reading from disk, avoid reading from disk here.
			 * XLogReadBufferForRedo() will perform the second part of this.
			 *
			 * XXX How can we move this up so that it is the usual case for
			 * new blocks created in a table?
			 */
			if (block->apply_image || (block->flags & BKPBLOCK_WILL_INIT))
			{
				block->prefetch_buffer = StartLockBufferForRedo(reln,
																block->forknum,
																block->blkno,
																NULL);

				/* Remember operation, for XLogPrefetcherFree() to cancel. */
				buffer_queue_enqueue(&prefetcher->start_lock_buffers,
									 block->prefetch_buffer);

				if (block->apply_image)
					XLogPrefetchIncrement(&SharedStats->lock_fpi);
				else
					XLogPrefetchIncrement(&SharedStats->lock_init);

				/* Count this pin, and stop here if we've hit the limit. */
				if (io_limiter_increment_buffers(prefetcher->io_limiter))
					return read_stream_pool_pause(prefetcher->stream_pool);

				continue;
			}

			/*
			 * Tell XLogPrefetcherReadRecord() to call
			 * read_stream_pool_next_buffer() to obtain the buffer just before
			 * replay.
			 */
			block->prefetch_buffer_streamed = true;

			return (SMgrBlock)
			{
				reln, block->forknum, block->blkno
			};
		}

		/*
		 * Several callsites need to be able to read exactly one record
		 * without any internal readahead.  Examples: PerformWalRecovery()
		 * trying to read the first record that follows a checkpoint has emode
		 * set to PANIC, which might otherwise cause XLogPageRead() to panic
		 * on some future page, and FinishWalRecovery() determining where to
		 * start writing WAL next, which depends on the contents of the
		 * reader's internal buffer after reading one record. Therefore, don't
		 * even think about prefetching until the first record after
		 * XLogPrefetcherBeginRead() has been consumed.
		 */
		if (prefetcher->reader->decode_queue_tail &&
			prefetcher->reader->decode_queue_tail->lsn == prefetcher->begin_ptr)
			return read_stream_pool_pause(prefetcher->stream_pool);

		/* Advance to the next record. */
		prefetcher->record = NULL;
	}
	pg_unreachable();
}

/*
 * Expose statistics about recovery prefetching in one summary row.
 */
Datum
pg_stat_get_recovery_prefetch(PG_FUNCTION_ARGS)
{
#define PG_STAT_GET_RECOVERY_PREFETCH_COLS 16
	ReturnSetInfo *rsinfo = (ReturnSetInfo *) fcinfo->resultinfo;
	Datum		values[PG_STAT_GET_RECOVERY_PREFETCH_COLS];
	bool		nulls[PG_STAT_GET_RECOVERY_PREFETCH_COLS];
	int			c = 0;

	InitMaterializedSRF(fcinfo, 0);

	for (int i = 0; i < PG_STAT_GET_RECOVERY_PREFETCH_COLS; ++i)
		nulls[i] = false;

	values[c++] = TimestampTzGetDatum(pg_atomic_read_u64(&SharedStats->reset_time));
	values[c++] = Int32GetDatum(SharedStats->wal_distance);
	values[c++] = Int32GetDatum(SharedStats->io_limiter_storage.buffers);
	values[c++] = Int32GetDatum(SharedStats->io_limiter_storage.ios);
	values[c++] = Int64GetDatum(pg_atomic_read_u64(&SharedStats->skip_new));
	values[c++] = Int64GetDatum(pg_atomic_read_u64(&SharedStats->sync_read));
	values[c++] = Int64GetDatum(pg_atomic_read_u64(&SharedStats->lock_fpi));
	values[c++] = Int64GetDatum(pg_atomic_read_u64(&SharedStats->lock_init));

	if (!recovery_prefetch_statistics)
	{
		while (c < PG_STAT_GET_RECOVERY_PREFETCH_COLS)
			nulls[c++] = true;
	}
	else
	{
		ReadStreamPoolStats stats;

		read_stream_pool_get_aggregated_stats(&stats,
											  SharedStats->stats_storage,
											  lengthof(SharedStats->stats_storage));

		values[c++] = Int64GetDatum(stats.io_stats.prefetch_count -
									stats.io_stats.io_nblocks);
		values[c++] = stats.reorder_stats.clone;
		values[c++] = Int64GetDatum(stats.io_stats.io_nblocks);
		values[c++] = Int64GetDatum(stats.io_stats.io_count);
		values[c++] = Int64GetDatum(stats.io_stats.wait_count);
		if (stats.io_stats.prefetch_count == 0)
			nulls[c++] = true;
		else
			values[c++] =
				Float8GetDatum((double) stats.io_stats.distance_sum /
							   (double) stats.io_stats.prefetch_count);
		if (stats.io_stats.io_count == 0)
		{
			nulls[c++] = true;
			nulls[c++] = true;
		}
		else
		{
			values[c++] =
				Float8GetDatum((double) stats.io_stats.io_in_progress /
							   (double) stats.io_stats.io_count);
			values[c++] =
				Float8GetDatum((double) stats.io_stats.io_nblocks /
							   (double) stats.io_stats.io_count);
		}
	}
	Assert(c == lengthof(values));
	tuplestore_putvalues(rsinfo->setResult, rsinfo->setDesc, values, nulls);

	return (Datum) 0;
}

/*
 * Expose statistics about recovery prefetching streams.
 */
Datum
pg_stat_get_recovery_prefetch_streams(PG_FUNCTION_ARGS)
{
#define PG_STAT_GET_RECOVERY_PREFETCH_STREAMS_COLS 13
	ReturnSetInfo *rsinfo = (ReturnSetInfo *) fcinfo->resultinfo;
	ReadStreamPoolStats streams[lengthof(SharedStats->stats_storage)];
	size_t		count;

	count =
		read_stream_pool_get_stream_stats(streams,
										  SharedStats->stats_storage,
										  lengthof(SharedStats->stats_storage));

	InitMaterializedSRF(fcinfo, 0);

	for (int i = 0; i < count; ++i)
	{
		Datum		values[PG_STAT_GET_RECOVERY_PREFETCH_STREAMS_COLS];
		bool		nulls[lengthof(values)] = {0};
		int			c = 0;

		values[c++] = ObjectIdGetDatum(streams[i].rlocator.dbOid);
		values[c++] = ObjectIdGetDatum(streams[i].rlocator.spcOid);
		values[c++] = ObjectIdGetDatum(streams[i].rlocator.relNumber);
		values[c++] = Int32GetDatum(streams[i].forknum);
		values[c++] = Int64GetDatum(streams[i].switches);

		if (!recovery_prefetch_statistics)
		{
			while (c < PG_STAT_GET_RECOVERY_PREFETCH_STREAMS_COLS)
				nulls[c++] = true;
		}
		else
		{
			values[c++] = Int64GetDatum(streams[i].io_stats.prefetch_count -
										streams[i].io_stats.io_nblocks);
			values[c++] = streams[i].reorder_stats.clone;
			values[c++] = Int64GetDatum(streams[i].io_stats.io_nblocks);
			values[c++] = Int64GetDatum(streams[i].io_stats.io_count);
			values[c++] = Int64GetDatum(streams[i].io_stats.wait_count);
			if (streams[i].io_stats.prefetch_count == 0)
				nulls[c++] = true;
			else
				values[c++] =
					Float8GetDatum((double) streams[i].io_stats.distance_sum /
								   (double) streams[i].io_stats.prefetch_count);
			if (streams[i].io_stats.io_count == 0)
			{
				nulls[c++] = true;
				nulls[c++] = true;
			}
			else
			{
				values[c++] =
					Float8GetDatum((double) streams[i].io_stats.io_in_progress /
								   (double) streams[i].io_stats.io_count);
				values[c++] =
					Float8GetDatum((double) streams[i].io_stats.io_nblocks /
								   (double) streams[i].io_stats.io_count);
			}
			Assert(c == lengthof(values));
		}
		tuplestore_putvalues(rsinfo->setResult, rsinfo->setDesc, values, nulls);
	}

	return (Datum) 0;
}

/*
 * Don't prefetch any blocks >= 'blockno' from a given 'rlocator', until 'lsn'
 * has been replayed.
 */
static inline void
XLogPrefetcherAddFilter(XLogPrefetcher *prefetcher, RelFileLocator rlocator,
						BlockNumber blockno, XLogRecPtr lsn)
{
	XLogPrefetcherFilter *filter;
	bool		found;

	filter = hash_search(prefetcher->filter_table, &rlocator, HASH_ENTER, &found);
	if (!found)
	{
		/*
		 * Don't allow any prefetching of this block or higher until replayed.
		 */
		filter->filter_until_replayed = lsn;
		filter->filter_from_block = blockno;
		dlist_push_head(&prefetcher->filter_queue, &filter->link);
	}
	else
	{
		/*
		 * We were already filtering this rlocator.  Extend the filter's
		 * lifetime to cover this WAL record, but leave the lower of the block
		 * numbers there because we don't want to have to track individual
		 * blocks.
		 */
		filter->filter_until_replayed = lsn;
		dlist_delete(&filter->link);
		dlist_push_head(&prefetcher->filter_queue, &filter->link);
		filter->filter_from_block = Min(filter->filter_from_block, blockno);
	}
}

/*
 * Have we replayed any records that caused us to begin filtering a block
 * range?  That means that relations should have been created, extended or
 * dropped as required, so we can stop filtering out accesses to a given
 * relfilenumber.
 */
static inline void
XLogPrefetcherCompleteFilters(XLogPrefetcher *prefetcher, XLogRecPtr replaying_lsn)
{
	while (unlikely(!dlist_is_empty(&prefetcher->filter_queue)))
	{
		XLogPrefetcherFilter *filter = dlist_tail_element(XLogPrefetcherFilter,
														  link,
														  &prefetcher->filter_queue);

		if (filter->filter_until_replayed >= replaying_lsn)
			break;

		dlist_delete(&filter->link);
		hash_search(prefetcher->filter_table, filter, HASH_REMOVE, NULL);
	}
}

/*
 * Check if a given block should be skipped due to a filter.
 */
static inline bool
XLogPrefetcherIsFiltered(XLogPrefetcher *prefetcher, RelFileLocator rlocator,
						 BlockNumber blockno)
{
	/*
	 * Test for empty queue first, because we expect it to be empty most of
	 * the time and we can avoid the hash table lookup in that case.
	 */
	if (unlikely(!dlist_is_empty(&prefetcher->filter_queue)))
	{
		XLogPrefetcherFilter *filter;

		/* See if the block range is filtered. */
		filter = hash_search(prefetcher->filter_table, &rlocator, HASH_FIND, NULL);
		if (filter && filter->filter_from_block <= blockno)
		{
#ifdef XLOGPREFETCHER_DEBUG_LEVEL
			elog(XLOGPREFETCHER_DEBUG_LEVEL,
				 "prefetch of %u/%u/%u block %u suppressed; filtering until LSN %X/%08X is replayed (blocks >= %u filtered)",
				 rlocator.spcOid, rlocator.dbOid, rlocator.relNumber, blockno,
				 LSN_FORMAT_ARGS(filter->filter_until_replayed),
				 filter->filter_from_block);
#endif
			return true;
		}

		/* See if the whole database is filtered. */
		rlocator.relNumber = InvalidRelFileNumber;
		rlocator.spcOid = InvalidOid;
		filter = hash_search(prefetcher->filter_table, &rlocator, HASH_FIND, NULL);
		if (filter)
		{
#ifdef XLOGPREFETCHER_DEBUG_LEVEL
			elog(XLOGPREFETCHER_DEBUG_LEVEL,
				 "prefetch of %u/%u/%u block %u suppressed; filtering until LSN %X/%08X is replayed (whole database)",
				 rlocator.spcOid, rlocator.dbOid, rlocator.relNumber, blockno,
				 LSN_FORMAT_ARGS(filter->filter_until_replayed));
#endif
			return true;
		}
	}

	return false;
}

/*
 * A wrapper for XLogBeginRead() that also resets the prefetcher.
 */
void
XLogPrefetcherBeginRead(XLogPrefetcher *prefetcher, XLogRecPtr recPtr)
{
	/* This will complete and then forget about any in-flight IO. */
	prefetcher->reconfigure_count--;
	read_stream_pool_reset(prefetcher->stream_pool);

	/* Book-keeping to avoid readahead on first read. */
	prefetcher->begin_ptr = recPtr;

	prefetcher->no_readahead_until = InvalidXLogRecPtr;

	/* Forget the record we were examining, if any. */
	prefetcher->record = NULL;

	/* This will forget about any queued up records in the decoder. */
	XLogBeginRead(prefetcher->reader, recPtr);
}

/*
 * A wrapper for XLogReadRecord() that provides the same interface, but also
 * tries to initiate I/O for blocks referenced in future WAL records.
 */
XLogRecord *
XLogPrefetcherReadRecord(XLogPrefetcher *prefetcher, char **errmsg)
{
	DecodedXLogRecord *record;
	XLogRecPtr	replayed_up_to;

#ifdef USE_ASSERT_CHECKING

	/*
	 * Individual redo routines should have called XLogReadBufferForRedo() for
	 * all registered buffers.  If they failed to do that, then we might have
	 * buffers pinned during prefetching and now leaked.
	 *
	 * XXX Or if redo routines are allowed to ignoring blocks that were
	 * referenced in the WAL, we'll need a loop here to unpin them.  For now
	 * that doesn't seem to be the case, so this is an assertion.
	 */
	if (prefetcher->reader->record)
	{
		DecodedXLogRecord *last_record = prefetcher->reader->record;

		for (int i = 0; i <= last_record->max_block_id; ++i)
		{
			if (last_record->blocks[i].in_use &&
				BufferIsValid(last_record->blocks[i].prefetch_buffer))
				elog(ERROR,
					 "redo routine did not read buffer pinned by prefetcher, LSN %X/%X",
					 LSN_FORMAT_ARGS(last_record->lsn));
		}
	}
#endif

	/*
	 * See if it's time to reset the prefetching machinery, because a relevant
	 * GUC was changed.
	 */
	if (unlikely(XLogPrefetchReconfigureCount != prefetcher->reconfigure_count))
	{
		/* XXX adjust prefetcher->stream_pool here! */
		prefetcher->reconfigure_count = XLogPrefetchReconfigureCount;
	}

	/*
	 * Release last returned record, if there is one, as it's now been
	 * replayed.
	 */
	replayed_up_to = XLogReleasePreviousRecord(prefetcher->reader);

	/*
	 * Can we drop any filters yet?  If we were waiting for a relation to be
	 * created or extended, it is now OK to access blocks in the covered
	 * range.
	 */
	XLogPrefetcherCompleteFilters(prefetcher, replayed_up_to);

	/*
	 * If there's nothing queued yet, then start prefetching.  Normally this
	 * happens automatically, but since we need the callback to run to begin
	 * making progress we force that here.
	 */
	if (!XLogReaderHasQueuedRecordOrError(prefetcher->reader))
	{
		read_stream_pool_resume(prefetcher->stream_pool);
		read_stream_pool_route_block(prefetcher->stream_pool);
	}

	/* Read the next record. */
	record = XLogNextRecord(prefetcher->reader, errmsg);
	if (record == NULL)
		return NULL;

	/*
	 * The record we just got is the "current" one, for the benefit of the
	 * XLogRecXXX() macros.
	 */
	Assert(record == prefetcher->reader->record);

	/*
	 * If maintenance_io_concurrency is set very low, we might have started
	 * prefetching some but not all of the blocks referenced in the record
	 * we're about to return.  Forget about the rest of the blocks in this
	 * record by dropping the prefetcher's reference to it.
	 */
	if (record == prefetcher->record)
		prefetcher->record = NULL;

	/*
	 * Scan all block references for prefetching operations that need to be
	 * completed, and make the resulting buffers available to
	 * XLogReadBufferForRedo().
	 */
	for (int block_id = 0; block_id <= record->max_block_id; ++block_id)
	{
		DecodedBkpBlock *block = &record->blocks[block_id];
		Buffer		buffer;

		if (!block->in_use)
			continue;

		/* Prefetched called StartLockBufferForRedo()? */
		if (block->prefetch_buffer != InvalidBuffer)
		{
			Assert(!block->prefetch_buffer_streamed);
			Assert(block->apply_image || (block->flags & BKPBLOCK_WILL_INIT));

			/*
			 * Transfer ownership of this pinned buffer to the redo record. It
			 * must call XLogReadBufferForRedoExtended(), which will call
			 * CompleteLockBufferForRedo().
			 *
			 * (The other possibility was cancellation in XLogPrefetcherFree()
			 * if the record we analyzed was never actually replayed due to
			 * promotion, hence need for this queue.)
			 */
			Assert(!buffer_queue_is_empty(&prefetcher->start_lock_buffers));
			Assert(buffer_queue_peek(&prefetcher->start_lock_buffers) ==
				   block->prefetch_buffer);

			buffer_queue_dequeue(&prefetcher->start_lock_buffers);
			io_limiter_decrement_buffers(prefetcher->io_limiter);
			continue;
		}

		/*
		 * Not prefetched for some reason?  XLogReadBufferForRedo() will have
		 * to read the block synchronously if it's not in the buffer pool.
		 */
		if (!block->prefetch_buffer_streamed)
		{
			XLogPrefetchIncrement(&SharedStats->sync_read);
			continue;
		}

		/*
		 * Complete any IO that is still running, and store a buffer for
		 * XLogReadBufferForRedo() to return.
		 *
		 * (As with the StartLockBufferForRedo() case above, the other
		 * possibility was that the stream would release the buffer in
		 * XLogPrefetcherFree(), if we'd been promoted instead of replaying
		 * this record.)
		 */
		buffer = read_stream_pool_next_buffer(prefetcher->stream_pool);
		if (buffer == InvalidBuffer)
			elog(PANIC, "unexpectedly ran out of buffers in read stream pool");
		block->prefetch_buffer = buffer;
		block->prefetch_buffer_streamed = false;

#ifdef USE_ASSERT_CHECKING
		{
			RelFileLocator rlocator;
			ForkNumber	forknum;
			BlockNumber blocknum;

			/* It has better be for the block we expected. */
			BufferGetTag(buffer, &rlocator, &forknum, &blocknum);
			Assert(RelFileLocatorEquals(rlocator, block->rlocator));
			Assert(forknum == block->forknum);
			Assert(blocknum == block->blkno);
		}
#endif
	}

	Assert(record == prefetcher->reader->record);

	return &record->header;
}

void
assign_recovery_prefetch(int new_value, void *extra)
{
	recovery_prefetch = new_value;
	if (AmStartupProcess())
		XLogPrefetchReconfigure();
}

void
assign_recovery_prefetch_streams(int new_value, void *extra)
{
	recovery_prefetch_streams = new_value;
	if (AmStartupProcess())
		XLogPrefetchReconfigure();
}

void
assign_recovery_prefetch_statistics(bool new_value, void *extra)
{
	recovery_prefetch_statistics = new_value;
	if (AmStartupProcess())
		XLogPrefetchReconfigure();
}
