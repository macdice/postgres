#ifndef IO_LIMITER
#define IO_LIMITER

/*
 * A simple IO and pin counter that can be used to coordinate a shared IO
 * budget among several components.
 */
typedef struct IOLimiter
{
	/* Maximum values. */
	int			max_ios;
	int			max_buffers;

	/* Current values. */
	int			ios;
	int			buffers;
} IOLimiter;

static inline bool
io_limiter_increment_buffers(IOLimiter *io_limiter)
{
	io_limiter->buffers++;
	return io_limiter->buffers >= io_limiter->max_buffers;
}

static inline void
io_limiter_decrement_buffers(IOLimiter *io_limiter)
{
	Assert(io_limiter->buffers > 0);
	io_limiter->buffers--;
}

static inline bool
io_limiter_can_start_buffer_io(IOLimiter *io_limiter)
{
	if (io_limiter->buffers >= io_limiter->max_buffers)
		return false;
	if (io_limiter->ios >= io_limiter->max_ios)
		return false;
	return true;
}

#endif
