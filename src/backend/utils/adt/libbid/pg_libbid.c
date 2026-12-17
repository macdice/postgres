/*-------------------------------------------------------------------------
 *
 * pg_libbid.c
 *	  Shim between PostgreSQL and the vendored Intel Decimal Floating-Point
 *	  Math Library.
 *
 * This file is compiled with Intel's headers rather than PostgreSQL's, and
 * exposes the small interface declared in pg_libbid.h.  It is not generated;
 * update_libbid.pl lists the functions called here as the roots from which
 * it works out which of Intel's files to vendor.
 *
 * Portions Copyright (c) 1996-2026, PostgreSQL Global Development Group
 *
 * src/backend/utils/adt/libbid/pg_libbid.c
 *
 *-------------------------------------------------------------------------
 */
#include "pg_libbid_config.h"

#include <string.h>

#include "intel/bid_internal.h"
#include "pg_libbid.h"

/* Our definitions must match Intel's. */
_Static_assert(PG_BID_INVALID == BID_INVALID_EXCEPTION, "flag mismatch");
_Static_assert(PG_BID_DIVBYZERO == BID_ZERO_DIVIDE_EXCEPTION, "flag mismatch");
_Static_assert(PG_BID_OVERFLOW == BID_OVERFLOW_EXCEPTION, "flag mismatch");
_Static_assert(PG_BID_UNDERFLOW == BID_UNDERFLOW_EXCEPTION, "flag mismatch");
_Static_assert(PG_BID_INEXACT == BID_INEXACT_EXCEPTION, "flag mismatch");
_Static_assert(sizeof(pg_bid128) == sizeof(BID_UINT128), "size mismatch");
_Static_assert(PG_BID128_HI == BID_HIGH_128W, "word order mismatch");

static inline BID_UINT128
to_intel(const pg_bid128 *x)
{
	BID_UINT128 r;

	memcpy(&r, x, sizeof(r));
	return r;
}

static inline void
from_intel(pg_bid128 *result, BID_UINT128 x)
{
	memcpy(result, &x, sizeof(x));
}

#define RND BID_ROUNDING_TO_NEAREST

uint64_t
pg_bid64_add(uint64_t x, uint64_t y, unsigned int *flags)
{
	return bid64_add(x, y, RND, flags);
}

uint64_t
pg_bid64_sub(uint64_t x, uint64_t y, unsigned int *flags)
{
	return bid64_sub(x, y, RND, flags);
}

uint64_t
pg_bid64_mul(uint64_t x, uint64_t y, unsigned int *flags)
{
	return bid64_mul(x, y, RND, flags);
}

uint64_t
pg_bid64_div(uint64_t x, uint64_t y, unsigned int *flags)
{
	return bid64_div(x, y, RND, flags);
}

void
pg_bid128_add(pg_bid128 *result, const pg_bid128 *x, const pg_bid128 *y,
			  unsigned int *flags)
{
	from_intel(result, bid128_add(to_intel(x), to_intel(y), RND, flags));
}

void
pg_bid128_sub(pg_bid128 *result, const pg_bid128 *x, const pg_bid128 *y,
			  unsigned int *flags)
{
	from_intel(result, bid128_sub(to_intel(x), to_intel(y), RND, flags));
}

void
pg_bid128_mul(pg_bid128 *result, const pg_bid128 *x, const pg_bid128 *y,
			  unsigned int *flags)
{
	from_intel(result, bid128_mul(to_intel(x), to_intel(y), RND, flags));
}

void
pg_bid128_div(pg_bid128 *result, const pg_bid128 *x, const pg_bid128 *y,
			  unsigned int *flags)
{
	from_intel(result, bid128_div(to_intel(x), to_intel(y), RND, flags));
}

void
pg_bid64_to_bid128(pg_bid128 *result, uint64_t x, unsigned int *flags)
{
	from_intel(result, bid64_to_bid128(x, flags));
}

uint64_t
pg_bid128_to_bid64(const pg_bid128 *x, unsigned int *flags)
{
	return bid128_to_bid64(to_intel(x), RND, flags);
}

uint64_t
pg_bid64_from_int64(int64_t x, unsigned int *flags)
{
	return bid64_from_int64(x, RND, flags);
}

void
pg_bid128_from_int64(pg_bid128 *result, int64_t x)
{
	from_intel(result, bid128_from_int64(x));
}
