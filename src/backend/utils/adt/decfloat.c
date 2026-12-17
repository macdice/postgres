/*-------------------------------------------------------------------------
 *
 * decfloat.c
 *	  Functions for the SQL DECFLOAT data types.
 *
 * DECFLOAT(16) and DECFLOAT(34) are implemented by the types decfloat16 and
 * decfloat34, which hold IEEE 754 decimal64 and decimal128 values.  Like
 * IEEE binary floating point they have infinities and NaN, but they are
 * exact for decimal fractions such as 0.1, and they remember the exponent
 * that a value was written with (1.50 is distinct from, but equal to, 1.5).
 *
 * Values are stored in the IEEE 754 binary integer decimal (BID) encoding,
 * on all platforms.  Arithmetic is done by the vendored Intel Decimal
 * Floating-Point Math Library (see libbid/README), which also reports the
 * IEEE 754 exception conditions; text conversion, hashing and conversion
 * to and from other types use the routines in common/decfloat.c.
 *
 * Portions Copyright (c) 1996-2026, PostgreSQL Global Development Group
 *
 *
 * IDENTIFICATION
 *	  src/backend/utils/adt/decfloat.c
 *
 *-------------------------------------------------------------------------
 */
#include "postgres.h"

#include "access/xact.h"
#include "catalog/pg_type.h"
#include "common/decfloat.h"
#include "common/hashfn.h"
#include "common/int.h"
#include "common/shortest_dec.h"
#include "fmgr.h"
#include "libpq/pqformat.h"
#include "utils/array.h"
#include "utils/builtins.h"
#include "utils/decfloat.h"
#include "utils/float.h"
#include "utils/fmgrprotos.h"

#include "libbid/pg_libbid.h"

/* GUC variable */
int			decfloat_exceptions = DECFLOAT_EXCEPTIONS_ERROR;

/* The representations: BID-encoded bits. */
typedef uint64 DecFloat16;
typedef pg_bid128 DecFloat34;

/* Bits of the most significant word, in both formats. */
#define DECFLOAT_SIGN_BIT		(UINT64CONST(1) << 63)
#define DECFLOAT_SPECIAL_MASK	UINT64CONST(0x7C00000000000000)
#define DECFLOAT_INF_BITS		UINT64CONST(0x7800000000000000)
#define DECFLOAT_NAN_BITS		UINT64CONST(0x7C00000000000000)
#define DECFLOAT_STEERING_MASK	UINT64CONST(0x6000000000000000)

/* ----------
 * Access to the representation
 * ----------
 */

#define DatumGetDecFloat16(d)	DatumGetUInt64(d)
#define DecFloat16GetDatum(x)	UInt64GetDatum(x)

/* decfloat34 is pass-by-reference, and only 8-byte (MAXALIGN) aligned. */
static inline DecFloat34
DatumGetDecFloat34(Datum d)
{
	DecFloat34	v;

	memcpy(&v, DatumGetPointer(d), sizeof(v));
	return v;
}

static inline Datum
DecFloat34GetDatum(DecFloat34 v)
{
	DecFloat34 *p = palloc(sizeof(v));

	*p = v;
	return PointerGetDatum(p);
}

#define PG_GETARG_DECFLOAT16(n) DatumGetDecFloat16(PG_GETARG_DATUM(n))
#define PG_RETURN_DECFLOAT16(x) return DecFloat16GetDatum(x)
#define PG_GETARG_DECFLOAT34(n) DatumGetDecFloat34(PG_GETARG_DATUM(n))
#define PG_RETURN_DECFLOAT34(x) return DecFloat34GetDatum(x)

#define D34_HI(x)	((x).w[PG_BID128_HI])
#define D34_LO(x)	((x).w[PG_BID128_LO])

/* ----------
 * Classification, by looking at the bits
 * ----------
 */

static inline bool
decfloat16_isnan(DecFloat16 x)
{
	return (x & DECFLOAT_SPECIAL_MASK) == DECFLOAT_NAN_BITS;
}

static inline bool
decfloat34_isnan(DecFloat34 x)
{
	return (D34_HI(x) & DECFLOAT_SPECIAL_MASK) == DECFLOAT_NAN_BITS;
}

static inline bool
decfloat16_isinf(DecFloat16 x)
{
	return (x & DECFLOAT_SPECIAL_MASK) == DECFLOAT_INF_BITS;
}

static inline bool
decfloat34_isinf(DecFloat34 x)
{
	return (D34_HI(x) & DECFLOAT_SPECIAL_MASK) == DECFLOAT_INF_BITS;
}

static inline bool
decfloat16_signbit(DecFloat16 x)
{
	return (x & DECFLOAT_SIGN_BIT) != 0;
}

static inline bool
decfloat34_signbit(DecFloat34 x)
{
	return (D34_HI(x) & DECFLOAT_SIGN_BIT) != 0;
}

/*
 * Is a finite value zero?  Non-canonical coefficients (too large for the
 * format) count as zero, though we never produce them.
 */
static inline bool
decfloat16_iszero(DecFloat16 x)
{
	if ((x & DECFLOAT_STEERING_MASK) == DECFLOAT_STEERING_MASK)
		return (x & DECFLOAT_INF_BITS) != DECFLOAT_INF_BITS &&
			((UINT64CONST(1) << 53) | (x & ((UINT64CONST(1) << 51) - 1))) >
			UINT64CONST(9999999999999999);
	return (x & ((UINT64CONST(1) << 53) - 1)) == 0;
}

static inline bool
decfloat34_iszero(DecFloat34 x)
{
	uint64		hi = D34_HI(x) & ((UINT64CONST(1) << 49) - 1);
	uint64		lo = D34_LO(x);

	if ((D34_HI(x) & DECFLOAT_STEERING_MASK) == DECFLOAT_STEERING_MASK)
		return (D34_HI(x) & DECFLOAT_INF_BITS) != DECFLOAT_INF_BITS;
	/* 10^34 is 0x1ED09BEAD87C0 378D8E6400000000 */
	return (hi == 0 && lo == 0) ||
		hi > UINT64CONST(0x1ED09BEAD87C0) ||
		(hi == UINT64CONST(0x1ED09BEAD87C0) &&
		 lo >= UINT64CONST(0x378D8E6400000000));
}

static inline DecFloat16
decfloat16_negate(DecFloat16 x)
{
	return x ^ DECFLOAT_SIGN_BIT;
}

static inline DecFloat34
decfloat34_negate(DecFloat34 x)
{
	D34_HI(x) ^= DECFLOAT_SIGN_BIT;
	return x;
}

/* ----------
 * Conversion between the representation and decomposed values
 * ----------
 */

static inline void
decfloat16_decompose(DecFloat16 x, DecFloatParts *parts)
{
	decfloat_bid64_decode(x, parts);
}

static inline void
decfloat34_decompose(DecFloat34 x, DecFloatParts *parts)
{
	decfloat_bid128_decode(D34_HI(x), D34_LO(x), parts);
}

/* The parts must already be rounded to the format, as decfloat_parse does. */
static inline DecFloat16
decfloat16_compose(const DecFloatParts *parts)
{
	return decfloat_bid64_encode(parts);
}

static inline DecFloat34
decfloat34_compose(const DecFloatParts *parts)
{
	DecFloat34	x;

	decfloat_bid128_encode(parts, &D34_HI(x), &D34_LO(x));
	return x;
}

/* ----------
 * Arithmetic, through the library
 * ----------
 */

static inline DecFloat16
decfloat16_add(DecFloat16 a, DecFloat16 b, unsigned int *flags)
{
	return pg_bid64_add(a, b, flags);
}

static inline DecFloat16
decfloat16_sub(DecFloat16 a, DecFloat16 b, unsigned int *flags)
{
	return pg_bid64_sub(a, b, flags);
}

static inline DecFloat16
decfloat16_mul(DecFloat16 a, DecFloat16 b, unsigned int *flags)
{
	return pg_bid64_mul(a, b, flags);
}

static inline DecFloat16
decfloat16_div(DecFloat16 a, DecFloat16 b, unsigned int *flags)
{
	return pg_bid64_div(a, b, flags);
}

static inline DecFloat34
decfloat34_add(DecFloat34 a, DecFloat34 b, unsigned int *flags)
{
	DecFloat34	r;

	pg_bid128_add(&r, &a, &b, flags);
	return r;
}

static inline DecFloat34
decfloat34_sub(DecFloat34 a, DecFloat34 b, unsigned int *flags)
{
	DecFloat34	r;

	pg_bid128_sub(&r, &a, &b, flags);
	return r;
}

static inline DecFloat34
decfloat34_mul(DecFloat34 a, DecFloat34 b, unsigned int *flags)
{
	DecFloat34	r;

	pg_bid128_mul(&r, &a, &b, flags);
	return r;
}

static inline DecFloat34
decfloat34_div(DecFloat34 a, DecFloat34 b, unsigned int *flags)
{
	DecFloat34	r;

	pg_bid128_div(&r, &a, &b, flags);
	return r;
}

static inline DecFloat16
decfloat16_from_int64(int64 x)
{
	unsigned int flags = 0;

	/* rounds to 16 digits if necessary; that is not an exception for us */
	return pg_bid64_from_int64(x, &flags);
}

static inline DecFloat34
decfloat34_from_int64(int64 x)
{
	DecFloat34	r;

	pg_bid128_from_int64(&r, x);
	return r;
}

static inline DecFloat34
decfloat16_to_decfloat34(DecFloat16 x)
{
	DecFloat34	r;
	unsigned int flags = 0;

	pg_bid64_to_bid128(&r, x, &flags);
	return r;
}

static inline DecFloat34
decfloat34_to_decfloat34(DecFloat34 x)
{
	return x;
}

/* ----------
 * Reporting of IEEE 754 exception conditions
 * ----------
 */

/*
 * The exception conditions we report.  We ignore "inexact", which most
 * operations raise.
 */
typedef enum DecFloatCondition
{
	DECFLOAT_OVERFLOW,
	DECFLOAT_UNDERFLOW,
	DECFLOAT_DIVISION_BY_ZERO,
	DECFLOAT_INVALID_OPERATION,
} DecFloatCondition;

#define DECFLOAT_NUM_CONDITIONS (DECFLOAT_INVALID_OPERATION + 1)

/*
 * Report an exception condition according to decfloat_exceptions: either
 * raise an error, or issue a warning and return, so that the caller returns
 * the IEEE 754 result.  The warnings use the same SQLSTATEs as IBM Db2, and
 * like Db2 we report each kind at most once per statement, rather than for
 * every row.  (Statements sent in a single simple query message share a
 * start time, so only the first of those reports each kind.)
 */
static void
decfloat_signal(DecFloatCondition condition)
{
	static TimestampTz last_warning[DECFLOAT_NUM_CONDITIONS];
	TimestampTz now;

	if (decfloat_exceptions == DECFLOAT_EXCEPTIONS_ERROR)
	{
		switch (condition)
		{
			case DECFLOAT_OVERFLOW:
				float_overflow_error();
			case DECFLOAT_UNDERFLOW:
				float_underflow_error();
			case DECFLOAT_DIVISION_BY_ZERO:
				float_zero_divide_error();
			case DECFLOAT_INVALID_OPERATION:
				ereport(ERROR,
						(errcode(ERRCODE_NUMERIC_VALUE_OUT_OF_RANGE),
						 errmsg("invalid decimal floating-point operation"),
						 errdetail("The result is not a number (NaN).")));
		}
		pg_unreachable();
	}

	now = GetCurrentStatementStartTimestamp();
	if (last_warning[condition] == now)
		return;
	last_warning[condition] = now;

	switch (condition)
	{
		case DECFLOAT_OVERFLOW:
			ereport(WARNING,
					(errcode(ERRCODE_WARNING_DECFLOAT_OVERFLOW_OR_UNDERFLOW),
					 errmsg("decimal floating-point overflow"),
					 errdetail("The result was rounded to infinity.")));
			break;
		case DECFLOAT_UNDERFLOW:
			ereport(WARNING,
					(errcode(ERRCODE_WARNING_DECFLOAT_OVERFLOW_OR_UNDERFLOW),
					 errmsg("decimal floating-point underflow"),
					 errdetail("The result was rounded to a subnormal number or zero.")));
			break;
		case DECFLOAT_DIVISION_BY_ZERO:
			ereport(WARNING,
					(errcode(ERRCODE_WARNING_DECFLOAT_DIVISION_BY_ZERO),
					 errmsg("decimal floating-point division by zero"),
					 errdetail("The result is infinity.")));
			break;
		case DECFLOAT_INVALID_OPERATION:
			ereport(WARNING,
					(errcode(ERRCODE_WARNING_DECFLOAT_INVALID_OPERATION),
					 errmsg("invalid decimal floating-point operation"),
					 errdetail("The result is not a number (NaN).")));
			break;
	}
}

#define DECFLOAT_REPORTED_FLAGS \
	(PG_BID_INVALID | PG_BID_DIVBYZERO | PG_BID_OVERFLOW | PG_BID_UNDERFLOW)

/*
 * Report the conditions in the library's exception flags.  An underflow
 * that leaves a nonzero (subnormal) result is only reported as a warning,
 * as Db2 does; it is an error only if the result is zero.
 */
static pg_noinline void
decfloat_report_flags(unsigned int flags, bool zero_result)
{
	if (flags & PG_BID_INVALID)
		decfloat_signal(DECFLOAT_INVALID_OPERATION);
	else if (flags & PG_BID_DIVBYZERO)
		decfloat_signal(DECFLOAT_DIVISION_BY_ZERO);
	else if (flags & PG_BID_OVERFLOW)
		decfloat_signal(DECFLOAT_OVERFLOW);
	else if ((flags & PG_BID_UNDERFLOW) &&
			 (zero_result ||
			  decfloat_exceptions == DECFLOAT_EXCEPTIONS_WARNING))
		decfloat_signal(DECFLOAT_UNDERFLOW);
}

static inline void
decfloat_check_flags(unsigned int flags, bool zero_result)
{
	if (unlikely(flags & DECFLOAT_REPORTED_FLAGS))
		decfloat_report_flags(flags, zero_result);
}

/* ----------
 * Helpers for conversions
 * ----------
 */

/*
 * Hash a value so that values that compare equal hash equal: members of a
 * cohort, zeros of either sign, and all NaNs.  The result doesn't depend on
 * the type, so decfloat16 and decfloat34 values hash the same.
 */
static Datum
decfloat_hash_parts(DecFloatParts *parts, uint64 seed, bool extended)
{
	unsigned char key[6 + DECFLOAT_MAX_DIGITS];
	int			len;

	/* As for float8, zero hashes to the same as the seed would. */
	if (decfloat_is_zero(parts))
		return extended ? UInt64GetDatum(seed) : UInt32GetDatum(0);

	key[0] = (unsigned char) parts->kind;
	key[1] = parts->kind != DECFLOAT_NAN && parts->negative;
	len = 2;
	if (parts->kind == DECFLOAT_FINITE)
	{
		int32		exponent;

		decfloat_strip_trailing_zeros(parts);
		exponent = parts->exponent;
		memcpy(&key[2], &exponent, sizeof(exponent));
		memcpy(&key[6], parts->digits, parts->ndigits);
		len = 6 + parts->ndigits;
	}

	if (extended)
		return hash_any_extended(key, len, seed);
	return hash_any(key, len);
}

/*
 * Round to an integer (half to even, like rint() for float8), and convert
 * to int64.  typname is the SQL integer type, for error messages.
 */
static int64
decfloat_parts_to_int64(DecFloatParts *parts, const char *typname)
{
	int64		result = 0;

	if (parts->kind == DECFLOAT_NAN)
		ereport(ERROR,
				(errcode(ERRCODE_FEATURE_NOT_SUPPORTED),
				 errmsg("cannot convert NaN to %s", typname)));
	if (parts->kind == DECFLOAT_INFINITE)
		ereport(ERROR,
				(errcode(ERRCODE_FEATURE_NOT_SUPPORTED),
				 errmsg("cannot convert infinity to %s", typname)));

	if (parts->exponent < 0)
		decfloat_round_digits(parts, -parts->exponent);

	/* Accumulate negatively, so that PG_INT64_MIN can be represented. */
	for (int i = 0; i < parts->ndigits; i++)
	{
		if (pg_mul_s64_overflow(result, 10, &result) ||
			pg_sub_s64_overflow(result, parts->digits[i], &result))
			goto out_of_range;
	}
	for (int i = 0; i < parts->exponent && result != 0; i++)
	{
		if (pg_mul_s64_overflow(result, 10, &result))
			goto out_of_range;
	}
	if (!parts->negative && pg_neg_s64_overflow(result, &result))
		goto out_of_range;

	return result;

out_of_range:
	ereport(ERROR,
			(errcode(ERRCODE_NUMERIC_VALUE_OUT_OF_RANGE),
			 errmsg("%s out of range", typname)));
	pg_unreachable();
}

/*
 * Format a value without an exponent, for numeric_in(), which can represent
 * the whole range of decfloat34 this way.  The number of fractional digits
 * is preserved.
 */
static char *
decfloat_parts_to_plain(const DecFloatParts *parts)
{
	StringInfoData buf;
	int			e = parts->exponent;
	int			n = parts->ndigits;

	if (parts->kind == DECFLOAT_NAN)
		return pstrdup("NaN");
	if (parts->kind == DECFLOAT_INFINITE)
		return pstrdup(parts->negative ? "-Infinity" : "Infinity");

	initStringInfo(&buf);
	if (parts->negative)
		appendStringInfoChar(&buf, '-');
	if (n <= -e)
	{
		/* leading zeros */
		appendStringInfoString(&buf, "0.");
		for (int i = 0; i < -e - n; i++)
			appendStringInfoChar(&buf, '0');
	}
	for (int i = 0; i < n; i++)
	{
		if (e < 0 && i == n + e && i > 0)
			appendStringInfoChar(&buf, '.');
		appendStringInfoChar(&buf, '0' + parts->digits[i]);
	}
	/* trailing zeros */
	for (int i = 0; i < e; i++)
		appendStringInfoChar(&buf, '0');
	return buf.data;
}

/* ----------
 * Binary send/receive: the BID encoding in network byte order.  Received
 * values are canonicalized: non-canonical coefficients become zero, and
 * NaN payloads and signaling NaNs are dropped.
 * ----------
 */

static void
decfloat16_send_bits(StringInfo buf, DecFloat16 x)
{
	pq_sendint64(buf, x);
}

static DecFloat16
decfloat16_recv_bits(StringInfo buf)
{
	DecFloatParts parts;

	decfloat_bid64_decode(pq_getmsgint64(buf), &parts);
	return decfloat16_compose(&parts);
}

static void
decfloat34_send_bits(StringInfo buf, DecFloat34 x)
{
	pq_sendint64(buf, D34_HI(x));
	pq_sendint64(buf, D34_LO(x));
}

static DecFloat34
decfloat34_recv_bits(StringInfo buf)
{
	DecFloatParts parts;
	uint64		hi = pq_getmsgint64(buf);
	uint64		lo = pq_getmsgint64(buf);

	decfloat_bid128_decode(hi, lo, &parts);
	return decfloat34_compose(&parts);
}

/* ----------
 * avg() support.  The transition state is a decfloat34[] holding
 * {count, sum}, for both input types.
 * ----------
 */

static DecFloat34 *
decfloat_check_avg_array(ArrayType *transarray, const char *caller)
{
	if (ARR_NDIM(transarray) != 1 ||
		ARR_DIMS(transarray)[0] != 2 ||
		ARR_HASNULL(transarray) ||
		ARR_ELEMTYPE(transarray) != DECFLOAT34OID)
		elog(ERROR, "%s: expected 2-element decfloat34 array", caller);
	return (DecFloat34 *) ARR_DATA_PTR(transarray);
}

static Datum
decfloat_avg_result(FunctionCallInfo fcinfo, ArrayType *transarray,
					DecFloat34 count, DecFloat34 sum)
{
	/*
	 * If we're invoked as an aggregate, we can cheat and modify our first
	 * parameter in-place to reduce palloc overhead.  Otherwise we construct a
	 * new array with the updated transition data and return it.
	 */
	if (AggCheckCallContext(fcinfo, NULL))
	{
		DecFloat34 *state = (DecFloat34 *) ARR_DATA_PTR(transarray);

		memcpy(&state[0], &count, sizeof(count));
		memcpy(&state[1], &sum, sizeof(sum));
		PG_RETURN_ARRAYTYPE_P(transarray);
	}
	else
	{
		Datum		datums[2];

		datums[0] = DecFloat34GetDatum(count);
		datums[1] = DecFloat34GetDatum(sum);
		PG_RETURN_ARRAYTYPE_P(construct_array(datums, 2, DECFLOAT34OID,
											  sizeof(DecFloat34), false,
											  TYPALIGN_DOUBLE));
	}
}

static Datum
decfloat_avg_accum_internal(FunctionCallInfo fcinfo, ArrayType *transarray,
							DecFloat34 newval)
{
	DecFloat34 *state = decfloat_check_avg_array(transarray,
												 "decfloat_avg_accum");
	DecFloat34	count;
	DecFloat34	sum;
	unsigned int flags = 0;

	memcpy(&count, &state[0], sizeof(count));
	memcpy(&sum, &state[1], sizeof(sum));
	sum = decfloat34_add(sum, newval, &flags);
	decfloat_check_flags(flags, false);
	count = decfloat34_add(count, decfloat34_from_int64(1), &flags);

	return decfloat_avg_result(fcinfo, transarray, count, sum);
}

/* ----------
 * Instantiate the per-type functions.
 * ----------
 */

#define DF_NAME decfloat16
#define DF_CTYPE DecFloat16
#define DF_PRECISION DECFLOAT16_PRECISION
#define DF_EMAX DECFLOAT16_EMAX
#define DF_TYPNAME "decfloat(16)"
#define DF_GETARG(n) PG_GETARG_DECFLOAT16(n)
#define DF_RETURN(x) PG_RETURN_DECFLOAT16(x)
#include "decfloat_template.h"

#define DF_NAME decfloat34
#define DF_CTYPE DecFloat34
#define DF_PRECISION DECFLOAT34_PRECISION
#define DF_EMAX DECFLOAT34_EMAX
#define DF_TYPNAME "decfloat(34)"
#define DF_GETARG(n) PG_GETARG_DECFLOAT34(n)
#define DF_RETURN(x) PG_RETURN_DECFLOAT34(x)
#include "decfloat_template.h"

/* ----------
 * Functions involving both types
 * ----------
 */

/* Exact, preserving the exponent. */
Datum
decfloat16_decfloat34(PG_FUNCTION_ARGS)
{
	PG_RETURN_DECFLOAT34(decfloat16_to_decfloat34(PG_GETARG_DECFLOAT16(0)));
}

/* Rounds half to even if necessary. */
Datum
decfloat34_decfloat16(PG_FUNCTION_ARGS)
{
	DecFloat34	x = PG_GETARG_DECFLOAT34(0);
	unsigned int flags = 0;
	DecFloat16	result = pg_bid128_to_bid64(&x, &flags);

	decfloat_check_flags(flags, decfloat16_iszero(result));
	PG_RETURN_DECFLOAT16(result);
}

/* avg() final function */
Datum
decfloat_avg(PG_FUNCTION_ARGS)
{
	ArrayType  *transarray = PG_GETARG_ARRAYTYPE_P(0);
	DecFloat34 *state = decfloat_check_avg_array(transarray, "decfloat_avg");
	DecFloat34	count;
	DecFloat34	sum;
	unsigned int flags = 0;

	memcpy(&count, &state[0], sizeof(count));
	memcpy(&sum, &state[1], sizeof(sum));

	/* SQL defines AVG of no values to be NULL */
	if (decfloat34_iszero(count))
		PG_RETURN_NULL();

	PG_RETURN_DECFLOAT34(decfloat34_div(sum, count, &flags));
}

/* avg() combine function */
Datum
decfloat_avg_combine(PG_FUNCTION_ARGS)
{
	ArrayType  *transarray1 = PG_GETARG_ARRAYTYPE_P(0);
	ArrayType  *transarray2 = PG_GETARG_ARRAYTYPE_P(1);
	DecFloat34 *state1 = decfloat_check_avg_array(transarray1,
												  "decfloat_avg_combine");
	DecFloat34 *state2 = decfloat_check_avg_array(transarray2,
												  "decfloat_avg_combine");
	DecFloat34	count1,
				sum1,
				count2,
				sum2;
	unsigned int flags = 0;

	memcpy(&count1, &state1[0], sizeof(count1));
	memcpy(&sum1, &state1[1], sizeof(sum1));
	memcpy(&count2, &state2[0], sizeof(count2));
	memcpy(&sum2, &state2[1], sizeof(sum2));

	sum1 = decfloat34_add(sum1, sum2, &flags);
	decfloat_check_flags(flags, false);
	count1 = decfloat34_add(count1, count2, &flags);

	return decfloat_avg_result(fcinfo, transarray1, count1, sum1);
}
