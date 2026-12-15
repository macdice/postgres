/*-------------------------------------------------------------------------
 *
 * method_overlapped.c
 *    AIO - perform AIO using Windows overlapped I/O, with shared OVERLAPPED
 *
 * Each PgAioHandle has a corresponding OVERLAPPED object in shared memory,
 * and an event object that was created by the postmaster with the
 * inheritable flag set, so that its HANDLE value is valid in every backend.
 * File handles are never associated with an I/O completion port.
 *
 * The design relies on the following behavior of the Windows I/O manager for
 * overlapped I/O on a handle that is not associated with a completion port:
 *
 * 1.  ReadFile() and friends reset the event when the I/O begins.
 *
 * 2.  When the I/O completes, the I/O manager writes the final status and
 *     byte count into the OVERLAPPED object's Internal and InternalHigh
 *     members, in the context of the issuing thread (via a special kernel
 *     APC, which runs whether or not the thread is in an alertable wait),
 *     and then sets the event.
 *
 * A consequence of 2 is that the issuing thread sees Internal and InternalHigh
 * in program order, so the submitter (which almost always ends up completing
 * its own I/Os) can detect completion with plain memory reads and claim it
 * with an uncontended compare-and-swap, without any system call.  Other
 * backends confirm with a zero-timeout wait on the event first.
 *
 * Since PostgreSQL maps shared memory at the same address in every process,
 * the OVERLAPPED object is visible to every backend, and since the event is
 * inherited, any backend can wait for it.  Therefore any backend can wait
 * for any I/O and process its completion, without asking the issuing backend
 * for help.  There is no completion "queue": completions are claimed one at
 * a time by whichever backend gets there first, using a compare-and-swap on
 * a per-handle claim word.
 *
 * The claim word holds:
 *
 *   PGAIO_OV_SUBMITTING  owner is starting the I/O, or will complete it itself
 *   <generation>         I/O is running in the kernel, and the first backend
 *                        to see it finished may claim it with a CAS from the
 *                        handle's generation to PGAIO_OV_CLAIMED
 *   PGAIO_OV_CLAIMED     some backend is running the completion callbacks
 *
 * Using the generation as the "claimable" value means that a CAS can only
 * succeed for the exact I/O the caller is waiting for, even if the handle is
 * concurrently recycled.  A handle can't be recycled while its claim word
 * holds its generation, because recycling requires completion, which
 * requires claiming.
 *
 * Portions Copyright (c) 1996-2025, PostgreSQL Global Development Group
 * Portions Copyright (c) 1994, Regents of the University of California
 *
 * IDENTIFICATION
 *    src/backend/storage/aio/method_overlapped.c
 *
 *-------------------------------------------------------------------------
 */

#include "postgres.h"

/* included early, for IOMETHOD_OVERLAPPED_ENABLED */
#include "storage/aio.h"		/* IWYU pragma: keep */

#ifdef IOMETHOD_OVERLAPPED_ENABLED

#include <windows.h>

#include "miscadmin.h"
#include "port/atomics.h"
#include "port/pg_iovec.h"
#include "storage/aio_internal.h"
#include "storage/bufmgr.h"
#include "storage/condition_variable.h"
#include "storage/fd.h"
#include "storage/proc.h"
#include "storage/shmem.h"
#include "utils/memutils.h"
#include "utils/wait_event.h"

#define PGAIO_OV_SUBMITTING		UINT64CONST(0)
#define PGAIO_OV_CLAIMED		PG_UINT64_MAX

/* Shared per-handle state, padded to avoid false sharing. */
typedef union PgAioOverlapped
{
	struct
	{
		/* Written by the kernel in the issuing backend's address space. */
		OVERLAPPED	overlapped;

		/* Inherited from the postmaster, so valid in all backends. */
		HANDLE		event;

		/* See above. */
		pg_atomic_uint64 claim;
	}			s;
	char		pad[PG_CACHE_LINE_SIZE];
} PgAioOverlapped;

StaticAssertDecl(sizeof(((PgAioOverlapped *) 0)->s) <= PG_CACHE_LINE_SIZE,
				 "PgAioOverlapped too large");

/* Entry points for IoMethodOps. */
static void pgaio_ov_shmem_request(void *arg);
static void pgaio_ov_shmem_init(void *arg);
static void pgaio_ov_init_backend(void);
static bool pgaio_ov_needs_synchronous_execution(PgAioHandle *ioh);
static int	pgaio_ov_submit(uint16 num_staged_ios, PgAioHandle **staged_ios);
static void pgaio_ov_wait_one(PgAioHandle *ioh, uint64 ref_generation);

const IoMethodOps pgaio_overlapped_ops = {
	/* Closing the last handle for a file cancels its pending I/Os. */
	.wait_on_fd_before_close = true,

	.shmem_callbacks.request_fn = pgaio_ov_shmem_request,
	.shmem_callbacks.init_fn = pgaio_ov_shmem_init,
	.init_backend = pgaio_ov_init_backend,

	.needs_synchronous_execution = pgaio_ov_needs_synchronous_execution,
	.submit = pgaio_ov_submit,
	.wait_one = pgaio_ov_wait_one,
};

/* Array of PgAioOverlapped, indexed by pgaio_io_get_id(). */
static PgAioOverlapped *pgaio_ov_slots;

/*
 * Events created by the postmaster.  Remembered across crash-restart cycles
 * so that we don't leak handles when shared memory is reinitialized.
 */
static HANDLE *pgaio_ov_postmaster_events;
static uint32 pgaio_ov_postmaster_nevents;

/*
 * Backend-local FILE_SEGMENT_ELEMENT arrays for scatter/gather I/O, one per
 * handle owned by this backend.  Only the submitting backend uses them.
 */
static FILE_SEGMENT_ELEMENT *pgaio_ov_segments;
static int	pgaio_ov_segments_per_io;


static uint32
pgaio_ov_nhandles(void)
{
	/* Must match AioProcs() * io_max_concurrency in aio_init.c. */
	return (MaxBackends + NUM_AUXILIARY_PROCS) * io_max_concurrency;
}

static void
pgaio_ov_shmem_request(void *arg)
{
	/* Child processes get pgaio_ov_slots set when they attach. */
	ShmemRequestStruct(.name = "AioOverlapped",
					   .size = mul_size(pgaio_ov_nhandles(),
										sizeof(PgAioOverlapped)),
					   .ptr = (void **) &pgaio_ov_slots,
		);
}

static void
pgaio_ov_shmem_init(void *arg)
{
	uint32		nhandles = pgaio_ov_nhandles();

	Assert(nhandles == pgaio_ctl->io_handle_count);

	/*
	 * Create the events.  This happens in the postmaster (or a standalone
	 * backend), before any child process is created, so all children inherit
	 * them with the same HANDLE values.  After a crash-restart, shared memory
	 * is initialized again but we reuse the same events.
	 */
	if (pgaio_ov_postmaster_events == NULL)
	{
		SECURITY_ATTRIBUTES sa = {
			.nLength = sizeof(sa),
			.lpSecurityDescriptor = NULL,
			.bInheritHandle = TRUE,
		};

		pgaio_ov_postmaster_events =
			MemoryContextAlloc(TopMemoryContext, sizeof(HANDLE) * nhandles);

		for (uint32 i = 0; i < nhandles; i++)
		{
			/* Manual reset, so that all waiters see it. */
			pgaio_ov_postmaster_events[i] = CreateEvent(&sa, TRUE, FALSE, NULL);
			if (pgaio_ov_postmaster_events[i] == NULL)
			{
				_dosmaperr(GetLastError());
				elog(FATAL, "could not create event for asynchronous I/O: %m");
			}
		}
		pgaio_ov_postmaster_nevents = nhandles;
	}
	Assert(pgaio_ov_postmaster_nevents == nhandles);

	for (uint32 i = 0; i < nhandles; i++)
	{
		PgAioOverlapped *slot = &pgaio_ov_slots[i];

		memset(slot, 0, sizeof(*slot));
		slot->s.event = pgaio_ov_postmaster_events[i];
		pg_atomic_init_u64(&slot->s.claim, PGAIO_OV_SUBMITTING);
	}
}

static void
pgaio_ov_init_backend(void)
{
	/* One extra for the NULL terminator. */
	pgaio_ov_segments_per_io =
		(io_max_combine_limit * BLCKSZ) / PG_WIN32_FILE_SEGMENT_SIZE + 1;
	pgaio_ov_segments =
		MemoryContextAlloc(TopMemoryContext,
						   mul_size(sizeof(FILE_SEGMENT_ELEMENT),
									mul_size(pgaio_ov_segments_per_io,
											 io_max_concurrency)));
}

static inline PgAioOverlapped *
pgaio_ov_slot(PgAioHandle *ioh)
{
	return &pgaio_ov_slots[pgaio_io_get_id(ioh)];
}

static inline FILE_SEGMENT_ELEMENT *
pgaio_ov_segments_for_io(PgAioHandle *ioh)
{
	int			local_id = pgaio_io_get_id(ioh) - pgaio_my_backend->io_handle_off;

	Assert(ioh->owner_procno == MyProcNumber);
	Assert(local_id >= 0 && local_id < io_max_concurrency);

	return &pgaio_ov_segments[local_id * pgaio_ov_segments_per_io];
}

/*
 * Convert a finished OVERLAPPED into a raw result for
 * pgaio_io_process_completion().  Works in any process: GetOverlappedResult()
 * with bWait = FALSE only reads Internal and InternalHigh, and doesn't need
 * the file handle.
 */
static int32
pgaio_ov_result(OVERLAPPED *overlapped)
{
	DWORD		transferred;

	if (GetOverlappedResult(NULL, overlapped, &transferred, FALSE))
		return (int32) transferred;

	if (GetLastError() == ERROR_HANDLE_EOF)
		return 0;

	Assert(GetLastError() != ERROR_IO_INCOMPLETE);
	_dosmaperr(GetLastError());
	return -errno;
}

/*
 * Start one I/O.  Returns TRUE if it completed synchronously, otherwise FALSE
 * with GetLastError() set (possibly to ERROR_IO_PENDING).
 */
static BOOL
pgaio_ov_start_io(PgAioHandle *ioh, OVERLAPPED *overlapped)
{
	struct iovec *iov = &pgaio_ctl->iovecs[ioh->iovec_off];
	FILE_SEGMENT_ELEMENT *segments;
	HANDLE		h;
	uint64		offset;
	int			iovcnt;
	DWORD		size;
	bool		is_read;

	switch (ioh->op)
	{
		case PGAIO_OP_READV:
			h = (HANDLE) _get_osfhandle(ioh->op_data.read.fd);
			offset = ioh->op_data.read.offset;
			iovcnt = ioh->op_data.read.iov_length;
			is_read = true;
			break;
		case PGAIO_OP_WRITEV:
			h = (HANDLE) _get_osfhandle(ioh->op_data.write.fd);
			offset = ioh->op_data.write.offset;
			iovcnt = ioh->op_data.write.iov_length;
			is_read = false;
			break;
		default:
			SetLastError(ERROR_INVALID_FUNCTION);
			return FALSE;
	}

	if (h == INVALID_HANDLE_VALUE)
	{
		SetLastError(ERROR_INVALID_HANDLE);
		return FALSE;
	}

	overlapped->Offset = (DWORD) offset;
	overlapped->OffsetHigh = (DWORD) (offset >> 32);

	if (iovcnt == 1)
	{
		if (is_read)
			return ReadFile(h, iov->iov_base, iov->iov_len, NULL, overlapped);
		else
			return WriteFile(h, iov->iov_base, iov->iov_len, NULL, overlapped);
	}

	/*
	 * Scatter/gather requires a handle opened with FILE_FLAG_NO_BUFFERING
	 * (PG_O_DIRECT).  Multi-iovec I/O on buffered handles is executed
	 * synchronously instead; see pgaio_ov_needs_synchronous_execution().
	 */
	segments = pgaio_ov_segments_for_io(ioh);
	size = pg_win32_iovec_to_file_segments(segments,
										   pgaio_ov_segments_per_io,
										   iov,
										   iovcnt);
	if (size == 0)
	{
		SetLastError(ERROR_INVALID_PARAMETER);
		return FALSE;
	}

	if (is_read)
		return ReadFileScatter(h, segments, size, NULL, overlapped);
	else
		return WriteFileGather(h, segments, size, NULL, overlapped);
}

/*
 * Windows has no scatter/gather for buffered handles.  StartReadBuffers()
 * avoids building multi-iovec reads in that case, but other callers (for
 * example test_aio's read_rel_block_ll()) might not, so run those
 * synchronously.  pg_preadv() then emulates them with one pg_pread() per
 * iovec, as on any platform without preadv().
 */
static bool
pgaio_ov_needs_synchronous_execution(PgAioHandle *ioh)
{
	int			iovcnt;

	switch (ioh->op)
	{
		case PGAIO_OP_READV:
			iovcnt = ioh->op_data.read.iov_length;
			break;
		case PGAIO_OP_WRITEV:
			iovcnt = ioh->op_data.write.iov_length;
			break;
		default:
			return false;
	}

	return iovcnt > 1 && pg_iov_emulated(io_direct_flags & IO_DIRECT_DATA);
}

static int
pgaio_ov_submit(uint16 num_staged_ios, PgAioHandle **staged_ios)
{
	Assert(CritSectionCount > 0);

	for (int i = 0; i < num_staged_ios; i++)
	{
		PgAioHandle *ioh = staged_ios[i];
		PgAioOverlapped *slot = pgaio_ov_slot(ioh);
		OVERLAPPED *overlapped = &slot->s.overlapped;
		DWORD		error;

		/*
		 * Nobody else may claim it until we say so below.  It should already
		 * be in this state, since the last claim was released by completion.
		 */
		Assert(pg_atomic_read_u64(&slot->s.claim) == PGAIO_OV_SUBMITTING ||
			   pg_atomic_read_u64(&slot->s.claim) == PGAIO_OV_CLAIMED);
		pg_atomic_write_u64(&slot->s.claim, PGAIO_OV_SUBMITTING);

		pgaio_io_prepare_submit(ioh);

		memset(overlapped, 0, sizeof(*overlapped));
		overlapped->hEvent = slot->s.event;

		if (pgaio_ov_start_io(ioh, overlapped))
		{
			/* Completed synchronously, typically a cache hit. */
			pgaio_io_process_completion(ioh, pgaio_ov_result(overlapped));
			continue;
		}

		error = GetLastError();
		if (error == ERROR_IO_PENDING)
		{
			/*
			 * Now running in the kernel.  Make it claimable by any backend
			 * once the kernel reports completion, and wake anyone who began
			 * waiting while we were in the SUBMITTING state.  The barrier
			 * orders our OVERLAPPED initialization before the claim word.
			 */
			pg_write_barrier();
			pg_atomic_write_u64(&slot->s.claim, ioh->generation);
			ConditionVariableBroadcast(&ioh->cv);
		}
		else if (error == ERROR_HANDLE_EOF)
		{
			/* Read at or past end of file, reported synchronously. */
			pgaio_io_process_completion(ioh, 0);
		}
		else
		{
			/* Failed to start. */
			_dosmaperr(error);
			pgaio_io_process_completion(ioh, -errno);
		}
	}

	return num_staged_ios;
}

/*
 * If the I/O identified by ref_generation has finished in the kernel and
 * nobody else has claimed it, claim it and run its completion callbacks.
 * Returns true if this backend completed it.
 */
static bool
pgaio_ov_try_complete(PgAioHandle *ioh, uint64 ref_generation)
{
	PgAioOverlapped *slot = pgaio_ov_slot(ioh);
	volatile OVERLAPPED *overlapped = &slot->s.overlapped;
	uint64		expected = ref_generation;

	/* Is it in flight and claimable? */
	if (pg_atomic_read_u64(&slot->s.claim) != ref_generation)
		return false;
	pg_read_barrier();

	/* Cheap check without a system call. */
	if (overlapped->Internal == STATUS_PENDING)
		return false;

	/*
	 * If we issued it, the kernel wrote Internal and InternalHigh from a
	 * special kernel APC running on this thread, so they are visible to us in
	 * program order: the fast path needs no system call and no barrier beyond
	 * the compiler barrier implied by the volatile read above.
	 *
	 * Other backends can't rely on the order in which those two members
	 * become visible.  The kernel sets the event after writing both, so a
	 * successful zero-timeout wait guarantees that we see the byte count too,
	 * not just the status.
	 */
	if (ioh->owner_procno != MyProcNumber &&
		WaitForSingleObject(slot->s.event, 0) != WAIT_OBJECT_0)
		return false;

	if (!pg_atomic_compare_exchange_u64(&slot->s.claim,
										&expected,
										PGAIO_OV_CLAIMED))
		return false;

	START_CRIT_SECTION();
	pgaio_io_process_completion(ioh, pgaio_ov_result((OVERLAPPED *) overlapped));
	END_CRIT_SECTION();

	return true;
}

/*
 * Complete any of this backend's own I/Os that have finished.  This makes no
 * system calls (see pgaio_ov_try_complete()), and lets one wait free up many
 * handles.
 */
static void
pgaio_ov_reap_own(void)
{
	dlist_mutable_iter iter;

	dclist_foreach_modify(iter, &pgaio_my_backend->in_flight_ios)
	{
		PgAioHandle *ioh = dclist_container(PgAioHandle, node, iter.cur);

		if (ioh->state == PGAIO_HS_SUBMITTED)
			pgaio_ov_try_complete(ioh, ioh->generation);
	}
}

static void
pgaio_ov_wait_one(PgAioHandle *ioh, uint64 ref_generation)
{
	PgAioOverlapped *slot = pgaio_ov_slot(ioh);
	PgAioHandleState state;

	if (ioh->owner_procno == MyProcNumber)
		pgaio_ov_reap_own();

	ConditionVariablePrepareToSleep(&ioh->cv);
	while (!pgaio_io_was_recycled(ioh, ref_generation, &state) &&
		   state == PGAIO_HS_SUBMITTED)
	{
		if (pg_atomic_read_u64(&slot->s.claim) == ref_generation)
		{
			/*
			 * Running in the kernel.  Wait for the event.  If the handle is
			 * recycled and reused concurrently, the event might be reset and
			 * we'd wait for the next I/O to finish instead, which is harmless
			 * and bounded, and we'll notice the generation change.
			 */
			if (pgaio_ov_try_complete(ioh, ref_generation))
				break;
			pgstat_report_wait_start(WAIT_EVENT_AIO_IO_COMPLETION);
			WaitForSingleObject(slot->s.event, INFINITE);
			pgstat_report_wait_end();
			if (pgaio_ov_try_complete(ioh, ref_generation))
				break;
		}
		else
		{
			/*
			 * Either the owner hasn't finished submitting it, or another
			 * backend has claimed it and is running completion callbacks.
			 * Either way, they'll broadcast the CV.
			 */
			ConditionVariableSleep(&ioh->cv, WAIT_EVENT_AIO_IO_COMPLETION);
		}
	}
	ConditionVariableCancelSleep();
}

#endif							/* IOMETHOD_OVERLAPPED_ENABLED */
