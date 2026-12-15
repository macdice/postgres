/*-------------------------------------------------------------------------
 *
 * win32pread.c
 *	  Implementation of pread(2) for Windows.
 *
 * Portions Copyright (c) 1996-2025, PostgreSQL Global Development Group
 *
 * IDENTIFICATION
 *	  src/port/win32pread.c
 *
 *-------------------------------------------------------------------------
 */


#include "c.h"
#include "port/pg_iovec.h"

#include <windows.h>

#ifndef FRONTEND
static HANDLE
completion_event(void)
{
	static HANDLE h = NULL;

	if (!h && !(h = CreateEvent(NULL, true, false, NULL)))
		errno = ENOMEM;
	return h;
}
#endif

ssize_t
pg_pread(int fd, void *buf, size_t size, pgoff_t offset)
{
	OVERLAPPED	overlapped = {0};
	HANDLE		handle;
	DWORD		result;

	handle = (HANDLE) _get_osfhandle(fd);
	if (handle == INVALID_HANDLE_VALUE)
	{
		errno = EBADF;
		return -1;
	}

	/* Avoid overflowing DWORD. */
	size = Min(size, 1024 * 1024 * 1024);

	/*
	 * Note that this changes the file position despite not using it unless
	 * opened with O_OVERLAPPED.
	 */
	overlapped.Offset = (DWORD) offset;
	overlapped.OffsetHigh = (DWORD) (offset >> 32);

#ifndef FRONTEND
	/* If not synchronously handled from cache, we may need to wait. */
	if (unlikely(!(overlapped.hEvent = completion_event())))
		return -1;
#endif

	if (!ReadFile(handle, buf, size, &result, &overlapped))
	{
#ifndef FRONTEND
		if (GetLastError() == ERROR_IO_PENDING &&
			GetOverlappedResult(handle,
								&overlapped,
								&result,
								TRUE))
			return result;
#endif

		if (GetLastError() == ERROR_HANDLE_EOF)
			return 0;

		_dosmaperr(GetLastError());
		return -1;
	}

	return result;
}

#ifndef FRONTEND
/*
 * Synchronous ReadFileScatter() on a handle opened with O_DIRECT | O_OVERLAPPED.
 * segments must be a NULL-terminated array of page-aligned page addresses,
 * and size must be a multiple of the page size.
 */
ssize_t
pg_win32_pread_file_segments(int fd, FILE_SEGMENT_ELEMENT * segments,
							  DWORD size, pgoff_t offset)
{
	OVERLAPPED	overlapped = {0};
	HANDLE		handle;
	DWORD		result;

	handle = (HANDLE) _get_osfhandle(fd);
	if (handle == INVALID_HANDLE_VALUE)
	{
		errno = EBADF;
		return -1;
	}

	overlapped.Offset = (DWORD) offset;
	overlapped.OffsetHigh = (DWORD) (offset >> 32);

	/* If not handled synchronously, we may need to wait. */
	if (unlikely(!(overlapped.hEvent = completion_event())))
		return -1;

	/*
	 * The fourth argument is reserved and must be NULL, so the number of bytes
	 * transferred always comes from GetOverlappedResult(), whether or not the
	 * I/O completed immediately.
	 */
	if (!ReadFileScatter(handle, segments, size, NULL, &overlapped) &&
		GetLastError() != ERROR_IO_PENDING)
	{
		if (GetLastError() == ERROR_HANDLE_EOF)
			return 0;
		_dosmaperr(GetLastError());
		return -1;
	}

	if (!GetOverlappedResult(handle, &overlapped, &result, TRUE))
	{
		if (GetLastError() == ERROR_HANDLE_EOF)
			return 0;
		_dosmaperr(GetLastError());
		return -1;
	}

	return result;
}

/*
 * Special emulation of preadv() that works with O_DIRECT | O_OVERLAPPED.
 * See pg_iovec.h for general emulation.
 */
ssize_t
pg_win32_direct_preadv(int fd, const struct iovec *iov, int iovcnt, pgoff_t offset)
{
	FILE_SEGMENT_ELEMENT segments[PG_WIN32_FILE_SEGMENTS_MAX];
	DWORD		size;

	size = pg_win32_iovec_to_file_segments(segments, lengthof(segments),
										   iov, iovcnt);
	if (size == 0)
	{
		errno = EINVAL;
		return -1;
	}

	return pg_win32_pread_file_segments(fd, segments, size, offset);
}
#endif
