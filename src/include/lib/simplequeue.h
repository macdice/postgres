#ifndef SIMPLEQUEUE_H
#define SIMPLEQUEUE_H

#include "port/pg_bitutils.h"

/*
 * Declare a palloc()-based queue type that reallocates to grow when full.
 * The queue object itself lives in user-supplied memory initialized in-place,
 * but the queue contents are allocated.
 */
#define DECLARE_ALLOCATING_SIMPLEQUEUE(queue_type, T)					\
	typedef struct queue_type											\
	{																	\
		int prod;														\
		int cons;														\
		int mask;														\
		T *data;														\
	} queue_type;

/*
 * Declare a fixed-sized queue type that lives entirely in user-supplied
 * memory (potentially shared memory).
 */
#define DECLARE_INPLACE_SIMPLEQUEUE(queue_type, T)						\
	typedef struct queue_type											\
	{																	\
		int prod;														\
		int cons;														\
		int mask;														\
		T data[FLEXIBLE_ARRAY_MEMBER];									\
	} queue_type;

/*
 * Define the queue_type_{init,free,enqueue,dequeue,is_empty,peek} functions
 * to work with a palloc'd memory, and declare the type too.  The size is
 * silently rounded up to the nearest power of two, and grows by doubling.
 * Allocation fail for sizes that palloc rejects.
 */
#define DEFINE_ALLOCATING_SIMPLEQUEUE(queue_type, T)					\
	DECLARE_ALLOCATING_SIMPLEQUEUE(queue_type, T);						\
	pg_attribute_unused() static inline void							\
	queue_type##_init(queue_type *queue, int initial_size)				\
	{																	\
		size_t size = pg_nextpower2_32(initial_size);					\
		T *data = palloc_array(T, size);								\
		queue->prod = 0;												\
		queue->cons = 0;												\
		queue->mask = size - 1;											\
		queue->data = data;												\
	}																	\
	pg_attribute_unused() static inline void							\
	queue_type##_free(queue_type *queue)								\
	{																	\
		pfree(queue->data);												\
	}																	\
	pg_attribute_unused() static inline void							\
	queue_type##_reset(queue_type *queue)								\
	{																	\
		queue->prod = queue->cons;										\
	}																	\
	pg_attribute_unused() static inline void							\
	queue_type##_grow(queue_type *queue)								\
	{																	\
		size_t		old_size = queue->mask + 1;							\
		size_t		new_size = old_size * 2;							\
		queue->data = repalloc_array(queue->data, T, new_size);			\
		if (queue->prod < queue->cons)									\
		{																\
			if (queue->prod > 0)										\
				memcpy(queue->data + old_size,							\
					   queue->data,										\
					   queue->prod * sizeof(T));						\
			queue->prod += old_size;									\
		}																\
		queue->mask = new_size - 1;										\
	}																	\
	pg_attribute_unused() static inline bool							\
	queue_type##_enqueue(queue_type *queue, T value)					\
	{																	\
		int			prod = queue->prod;									\
		int			new_prod = (prod + 1) & queue->mask;				\
		if (unlikely(new_prod == queue->cons))							\
		{																\
			queue_type##_grow(queue);									\
			prod = queue->prod;											\
			new_prod = (prod + 1) & queue->mask;						\
			Assert(new_prod != queue->cons);							\
		}																\
		queue->data[prod] = value;										\
		queue->prod = new_prod;											\
		return true;													\
	}																	\
	pg_attribute_unused() static inline bool							\
	queue_type##_is_empty(queue_type *queue)							\
	{																	\
		return queue->cons == queue->prod;								\
	}																	\
	pg_attribute_unused() static inline T								\
	queue_type##_peek(queue_type *queue)								\
	{																	\
		Assert(!queue_type##_is_empty(queue));							\
		return queue->data[queue->cons];								\
	}																	\
	pg_attribute_unused() static inline T *								\
	queue_type##_peek_ptr(queue_type *queue)							\
	{																	\
		Assert(!queue_type##_is_empty(queue));							\
		return &queue->data[queue->cons];								\
	}																	\
	pg_attribute_unused() static inline T								\
	queue_type##_dequeue(queue_type *queue)								\
	{																	\
		T		value;													\
		Assert(!queue_type##_is_empty(queue));							\
		value = queue->data[queue->cons];								\
		queue->cons++;													\
		queue->cons &= queue->mask;										\
		return value;													\
	}

/*
 * Define the queue_type_{size,init,enqueue,dequeue,is_empty,is_full,peek}
 * functions to work with queues in user-supplied memory.  The queue size must
 * be a power of two.
 */
#define DEFINE_INPLACE_SIMPLEQUEUE(queue_type, T)						\
	DECLARE_INPLACE_SIMPLEQUEUE(queue_type, T);							\
	pg_attribute_unused() static inline void							\
	queue_type##_init(queue_type *queue, int size)						\
	{																	\
		Assert(pg_popcount(size) == 1);									\
		queue->prod = 0;												\
		queue->cons = 0;												\
		queue->mask = size - 1;											\
	}																	\
	pg_attribute_unused() static inline void							\
	queue_type##_reset(queue_type *queue)								\
	{																	\
		queue->prod = queue->cons;										\
	}																	\
	pg_attribute_unused() static inline bool							\
	queue_type##_enqueue(queue_type *queue, T value)					\
	{																	\
		int			prod = queue->prod;									\
		int			new_prod = (prod + 1) & queue->mask;				\
		if (unlikely(new_prod == queue->cons))							\
			return false;												\
		queue->data[prod] = value;										\
		queue->prod = new_prod;											\
		return true;													\
	}																	\
	pg_attribute_unused() static inline bool							\
	queue_type##_is_empty(queue_type *queue)							\
	{																	\
		return queue->cons == queue->prod;								\
	}																	\
	pg_attribute_unused() static inline bool							\
	queue_type##_is_full(queue_type *queue)								\
	{																	\
		return (queue->prod + 1) & queue->mask == queue->cons;			\
	}																	\
	pg_attribute_unused() static inline T								\
	queue_type##_peek(queue_type *queue)								\
	{																	\
		Assert(!queue_type##_is_empty(queue));							\
		return queue->data[queue->cons];								\
	}																	\
	pg_attribute_unused() static inline T *								\
	queue_type##_peek_ptr(queue_type *queue)							\
	{																	\
		Assert(!queue_type##_is_empty(queue));							\
		return &queue->data[queue->cons];								\
	}																	\
	pg_attribute_unused() static inline T								\
	queue_type##_dequeue(queue_type *queue)								\
	{																	\
		T		value;													\
		Assert(!queue_type##_is_empty(queue));							\
		value = queue->data[queue->cons];								\
		queue->cons++;													\
		queue->cons &= queue->mask;										\
		return value;													\
	}

#endif
