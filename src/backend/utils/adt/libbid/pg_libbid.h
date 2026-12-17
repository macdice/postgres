/*-------------------------------------------------------------------------
 *
 * pg_libbid.h
 *	  Interface to the vendored Intel Decimal Floating-Point Math Library.
 *
 * This is the only part of the library that the rest of PostgreSQL sees.
 * Values are IEEE 754 decimal64 and decimal128 numbers in the binary integer
 * decimal (BID) encoding.  All operations round half to even, and report
 * IEEE 754 exception conditions by ORing PG_BID_* bits into *flags, which
 * the caller must initialize.
 *
 * This header uses only <stdint.h> types, so that it can be included both by
 * PostgreSQL code and by the shim that is compiled with Intel's headers.  The
 * includer must already have included pg_config.h, for WORDS_BIGENDIAN.
 *
 * Portions Copyright (c) 1996-2026, PostgreSQL Global Development Group
 *
 * src/backend/utils/adt/libbid/pg_libbid.h
 *
 *-------------------------------------------------------------------------
 */
#ifndef PG_LIBBID_H
#define PG_LIBBID_H

#include <stdint.h>

/*
 * A decimal128 value, with the same layout as Intel's BID_UINT128: the more
 * significant half comes first on big-endian machines.  (Intel's type is
 * 16-byte aligned, which we don't need; the shim copies.)
 */
typedef struct pg_bid128
{
	uint64_t	w[2];
} pg_bid128;

#ifdef WORDS_BIGENDIAN
#define PG_BID128_HI 0
#define PG_BID128_LO 1
#else
#define PG_BID128_HI 1
#define PG_BID128_LO 0
#endif

/* Exception flags, with the same values as Intel's DEC_FE_* macros. */
#define PG_BID_INVALID		0x01
#define PG_BID_DIVBYZERO	0x04
#define PG_BID_OVERFLOW		0x08
#define PG_BID_UNDERFLOW	0x10
#define PG_BID_INEXACT		0x20

extern uint64_t pg_bid64_add(uint64_t x, uint64_t y, unsigned int *flags);
extern uint64_t pg_bid64_sub(uint64_t x, uint64_t y, unsigned int *flags);
extern uint64_t pg_bid64_mul(uint64_t x, uint64_t y, unsigned int *flags);
extern uint64_t pg_bid64_div(uint64_t x, uint64_t y, unsigned int *flags);

extern void pg_bid128_add(pg_bid128 *result, const pg_bid128 *x,
						  const pg_bid128 *y, unsigned int *flags);
extern void pg_bid128_sub(pg_bid128 *result, const pg_bid128 *x,
						  const pg_bid128 *y, unsigned int *flags);
extern void pg_bid128_mul(pg_bid128 *result, const pg_bid128 *x,
						  const pg_bid128 *y, unsigned int *flags);
extern void pg_bid128_div(pg_bid128 *result, const pg_bid128 *x,
						  const pg_bid128 *y, unsigned int *flags);

extern void pg_bid64_to_bid128(pg_bid128 *result, uint64_t x,
							   unsigned int *flags);
extern uint64_t pg_bid128_to_bid64(const pg_bid128 *x, unsigned int *flags);
extern uint64_t pg_bid64_from_int64(int64_t x, unsigned int *flags);
extern void pg_bid128_from_int64(pg_bid128 *result, int64_t x);

#endif							/* PG_LIBBID_H */
