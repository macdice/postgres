/*-------------------------------------------------------------------------
 *
 * decfloat_template.h
 *	  SQL-callable functions for one DECFLOAT type.
 *
 * This file is included by decfloat.c once for each of decfloat16 and
 * decfloat34, with the following macros defined:
 *
 *	DF_NAME			SQL type name, e.g. decfloat16
 *	DF_CTYPE		C type, DecFloat16 or DecFloat34
 *	DF_PRECISION	number of coefficient digits
 *	DF_EMAX			maximum exponent of the most significant digit
 *	DF_TYPNAME		type name for error messages, e.g. "decfloat(16)"
 *	DF_GETARG(n)	fetch argument n as DF_CTYPE
 *	DF_RETURN(x)	return x as a Datum
 *
 * and these functions already defined, where DF_NAME_ stands for the type's
 * name, and the arithmetic functions OR IEEE 754 exception flags into
 * *flags:
 *
 *	DF_NAME_isnan, DF_NAME_isinf, DF_NAME_iszero, DF_NAME_signbit
 *	DF_NAME_negate
 *	DF_NAME_decompose, DF_NAME_compose
 *	DF_NAME_add, DF_NAME_sub, DF_NAME_mul, DF_NAME_div
 *	DF_NAME_from_int64, DF_NAME_to_decfloat34
 *	DF_NAME_send_bits, DF_NAME_recv_bits
 *
 * All of the macros are undefined at the end.
 *
 * Portions Copyright (c) 1996-2026, PostgreSQL Global Development Group
 *
 * src/backend/utils/adt/decfloat_template.h
 *
 *-------------------------------------------------------------------------
 */

#define DF_CONCAT2(a, b) a##b
#define DF_CONCAT(a, b) DF_CONCAT2(a, b)
#define DF_FUNC(suffix) DF_CONCAT(DF_NAME, suffix)
#define DF_CONVERT_FROM(src) DF_CONCAT(src##_, DF_NAME)
#define DF_CONVERT_TO(dst) DF_CONCAT(DF_NAME, _##dst)

/* ----------
 * Internal helpers
 * ----------
 */

/*
 * Parse text into parts for this format, reporting errors softly if
 * escontext permits.
 */
static bool
DF_FUNC(_parse) (const char *str, DecFloatParts *parts, Node *escontext)
{
	switch (decfloat_parse(str, DF_PRECISION, DF_EMAX, parts))
	{
		case DECFLOAT_PARSE_OK:
			return true;
		case DECFLOAT_PARSE_SYNTAX_ERROR:
			ereturn(escontext, false,
					(errcode(ERRCODE_INVALID_TEXT_REPRESENTATION),
					 errmsg("invalid input syntax for type %s: \"%s\"",
							DF_TYPNAME, str)));
		case DECFLOAT_PARSE_OVERFLOW:
		case DECFLOAT_PARSE_UNDERFLOW:
			ereturn(escontext, false,
					(errcode(ERRCODE_NUMERIC_VALUE_OUT_OF_RANGE),
					 errmsg("\"%s\" is out of range for type %s",
							str, DF_TYPNAME)));
	}
	pg_unreachable();
}

/* Sign of a value that is neither NaN nor infinite: -1, 0 or 1. */
static inline int
DF_FUNC(_sign) (DF_CTYPE x)
{
	if (DF_FUNC(_iszero) (x))
		return 0;
	return DF_FUNC(_signbit) (x) ? -1 : 1;
}

/*
 * Total ordering consistent with float8: NaNs are equal to each other and
 * greater than all other values.  Members of a cohort (1.0 and 1.00) are
 * equal, and so are zeros of either sign.
 *
 * For finite values of the same sign we look at the sign of the difference.
 * That is never wrongly zero, because the difference of two different
 * values is at least one unit in the last place of the smaller exponent, so
 * it doesn't underflow to zero; and if it overflows, infinity has the right
 * sign.
 */
static int
DF_FUNC(_cmp_internal) (DF_CTYPE a, DF_CTYPE b)
{
	int			sa,
				sb;
	unsigned int flags = 0;
	DF_CTYPE	diff;

	if (DF_FUNC(_isnan) (a))
		return DF_FUNC(_isnan) (b) ? 0 : 1;
	if (DF_FUNC(_isnan) (b))
		return -1;
	if (DF_FUNC(_isinf) (a) || DF_FUNC(_isinf) (b))
	{
		sa = DF_FUNC(_isinf) (a) ? (DF_FUNC(_signbit) (a) ? -1 : 1) : 0;
		sb = DF_FUNC(_isinf) (b) ? (DF_FUNC(_signbit) (b) ? -1 : 1) : 0;
		return (sa > sb) - (sa < sb);
	}

	sa = DF_FUNC(_sign) (a);
	sb = DF_FUNC(_sign) (b);
	if (sa != sb || sa == 0)
		return (sa > sb) - (sa < sb);

	diff = DF_FUNC(_sub) (a, b, &flags);
	return DF_FUNC(_sign) (diff);
}

/*
 * Return an arithmetic result, after reporting any exception conditions.
 */
static inline DF_CTYPE
DF_FUNC(_check) (DF_CTYPE result, unsigned int flags)
{
	decfloat_check_flags(flags, !DF_FUNC(_isnan) (result) &&
						 !DF_FUNC(_isinf) (result) &&
						 DF_FUNC(_iszero) (result));
	return result;
}

/* ----------
 * Input/output
 * ----------
 */

Datum
DF_FUNC(in) (PG_FUNCTION_ARGS)
{
	char	   *str = PG_GETARG_CSTRING(0);
	DecFloatParts parts;

	if (!DF_FUNC(_parse) (str, &parts, fcinfo->context))
		PG_RETURN_NULL();
	DF_RETURN(DF_FUNC(_compose) (&parts));
}

Datum
DF_FUNC(out) (PG_FUNCTION_ARGS)
{
	DF_CTYPE	x = DF_GETARG(0);
	DecFloatParts parts;
	char	   *buf = palloc(DECFLOAT_MAXSTRLEN);

	DF_FUNC(_decompose) (x, &parts);
	decfloat_to_string(&parts, buf);
	PG_RETURN_CSTRING(buf);
}

/* The binary format is the IEEE 754 BID encoding, in network byte order. */
Datum
DF_FUNC(recv) (PG_FUNCTION_ARGS)
{
	StringInfo	buf = (StringInfo) PG_GETARG_POINTER(0);

	DF_RETURN(DF_FUNC(_recv_bits) (buf));
}

Datum
DF_FUNC(send) (PG_FUNCTION_ARGS)
{
	DF_CTYPE	x = DF_GETARG(0);
	StringInfoData buf;

	pq_begintypsend(&buf);
	DF_FUNC(_send_bits) (&buf, x);
	PG_RETURN_BYTEA_P(pq_endtypsend(&buf));
}

/* ----------
 * Comparison and hashing
 * ----------
 */

Datum
DF_FUNC(eq) (PG_FUNCTION_ARGS)
{
	PG_RETURN_BOOL(DF_FUNC(_cmp_internal) (DF_GETARG(0), DF_GETARG(1)) == 0);
}

Datum
DF_FUNC(ne) (PG_FUNCTION_ARGS)
{
	PG_RETURN_BOOL(DF_FUNC(_cmp_internal) (DF_GETARG(0), DF_GETARG(1)) != 0);
}

Datum
DF_FUNC(lt) (PG_FUNCTION_ARGS)
{
	PG_RETURN_BOOL(DF_FUNC(_cmp_internal) (DF_GETARG(0), DF_GETARG(1)) < 0);
}

Datum
DF_FUNC(le) (PG_FUNCTION_ARGS)
{
	PG_RETURN_BOOL(DF_FUNC(_cmp_internal) (DF_GETARG(0), DF_GETARG(1)) <= 0);
}

Datum
DF_FUNC(gt) (PG_FUNCTION_ARGS)
{
	PG_RETURN_BOOL(DF_FUNC(_cmp_internal) (DF_GETARG(0), DF_GETARG(1)) > 0);
}

Datum
DF_FUNC(ge) (PG_FUNCTION_ARGS)
{
	PG_RETURN_BOOL(DF_FUNC(_cmp_internal) (DF_GETARG(0), DF_GETARG(1)) >= 0);
}

Datum
DF_CONCAT(DF_CONCAT(bt, DF_NAME), cmp) (PG_FUNCTION_ARGS)
{
	PG_RETURN_INT32(DF_FUNC(_cmp_internal) (DF_GETARG(0), DF_GETARG(1)));
}

Datum
DF_CONCAT(hash, DF_NAME) (PG_FUNCTION_ARGS)
{
	DecFloatParts parts;

	DF_FUNC(_decompose) (DF_GETARG(0), &parts);
	return decfloat_hash_parts(&parts, 0, false);
}

Datum
DF_CONCAT(DF_CONCAT(hash, DF_NAME), extended) (PG_FUNCTION_ARGS)
{
	DecFloatParts parts;

	DF_FUNC(_decompose) (DF_GETARG(0), &parts);
	return decfloat_hash_parts(&parts, PG_GETARG_INT64(1), true);
}

/* ----------
 * Arithmetic
 * ----------
 */

/*
 * Arithmetic follows IEEE 754.  Exception conditions are reported by
 * decfloat_signal(), which raises an error or, depending on
 * decfloat_exceptions, warns and lets us return the IEEE 754 result.
 */
Datum
DF_FUNC(pl) (PG_FUNCTION_ARGS)
{
	unsigned int flags = 0;
	DF_CTYPE	result = DF_FUNC(_add) (DF_GETARG(0), DF_GETARG(1), &flags);

	DF_RETURN(DF_FUNC(_check) (result, flags));
}

Datum
DF_FUNC(mi) (PG_FUNCTION_ARGS)
{
	unsigned int flags = 0;
	DF_CTYPE	result = DF_FUNC(_sub) (DF_GETARG(0), DF_GETARG(1), &flags);

	DF_RETURN(DF_FUNC(_check) (result, flags));
}

Datum
DF_FUNC(mul) (PG_FUNCTION_ARGS)
{
	unsigned int flags = 0;
	DF_CTYPE	result = DF_FUNC(_mul) (DF_GETARG(0), DF_GETARG(1), &flags);

	DF_RETURN(DF_FUNC(_check) (result, flags));
}

Datum
DF_FUNC(div) (PG_FUNCTION_ARGS)
{
	DF_CTYPE	a = DF_GETARG(0);
	DF_CTYPE	b = DF_GETARG(1);
	unsigned int flags = 0;
	DF_CTYPE	result = DF_FUNC(_div) (a, b, &flags);

	/*
	 * IEEE 754 classifies 0 / 0 as an invalid operation, which is the warning
	 * we give, but SQL reports any division by zero as such.
	 */
	if (unlikely(flags & PG_BID_INVALID) &&
		decfloat_exceptions == DECFLOAT_EXCEPTIONS_ERROR &&
		!DF_FUNC(_isnan) (a) && !DF_FUNC(_isinf) (a) && DF_FUNC(_iszero) (a) &&
		!DF_FUNC(_isnan) (b) && !DF_FUNC(_isinf) (b) && DF_FUNC(_iszero) (b))
		flags = PG_BID_DIVBYZERO;

	DF_RETURN(DF_FUNC(_check) (result, flags));
}

Datum
DF_FUNC(um) (PG_FUNCTION_ARGS)
{
	DF_RETURN(DF_FUNC(_negate) (DF_GETARG(0)));
}

Datum
DF_FUNC(abs) (PG_FUNCTION_ARGS)
{
	DF_CTYPE	x = DF_GETARG(0);

	/* Clear the sign bit, so -0 becomes 0 without changing its exponent */
	DF_RETURN(DF_FUNC(_signbit) (x) ? DF_FUNC(_negate) (x) : x);
}

Datum
DF_FUNC(larger) (PG_FUNCTION_ARGS)
{
	DF_CTYPE	a = DF_GETARG(0);
	DF_CTYPE	b = DF_GETARG(1);

	DF_RETURN(DF_FUNC(_cmp_internal) (a, b) > 0 ? a : b);
}

Datum
DF_FUNC(smaller) (PG_FUNCTION_ARGS)
{
	DF_CTYPE	a = DF_GETARG(0);
	DF_CTYPE	b = DF_GETARG(1);

	DF_RETURN(DF_FUNC(_cmp_internal) (a, b) < 0 ? a : b);
}

/* ----------
 * Conversions from other types
 * ----------
 */

Datum
DF_CONVERT_FROM(int2) (PG_FUNCTION_ARGS)
{
	DF_RETURN(DF_FUNC(_from_int64) (PG_GETARG_INT16(0)));
}

Datum
DF_CONVERT_FROM(int4) (PG_FUNCTION_ARGS)
{
	DF_RETURN(DF_FUNC(_from_int64) (PG_GETARG_INT32(0)));
}

/* For decfloat16, integers of more than 16 digits are rounded. */
Datum
DF_CONVERT_FROM(int8) (PG_FUNCTION_ARGS)
{
	DF_RETURN(DF_FUNC(_from_int64) (PG_GETARG_INT64(0)));
}

/*
 * Binary floating point values are converted via their shortest decimal
 * representation, as float8out prints them, so that 0.1::float8 becomes 0.1
 * rather than 0.1000000000000000055511151231257827.
 */
Datum
DF_CONVERT_FROM(float4) (PG_FUNCTION_ARGS)
{
	char		buf[FLOAT_SHORTEST_DECIMAL_LEN];
	DecFloatParts parts;

	float_to_shortest_decimal_buf(PG_GETARG_FLOAT4(0), buf);
	if (decfloat_parse(buf, DF_PRECISION, DF_EMAX, &parts) != DECFLOAT_PARSE_OK)
		elog(ERROR, "unexpected float4 output \"%s\"", buf);
	DF_RETURN(DF_FUNC(_compose) (&parts));
}

Datum
DF_CONVERT_FROM(float8) (PG_FUNCTION_ARGS)
{
	char		buf[DOUBLE_SHORTEST_DECIMAL_LEN];
	DecFloatParts parts;

	double_to_shortest_decimal_buf(PG_GETARG_FLOAT8(0), buf);
	if (decfloat_parse(buf, DF_PRECISION, DF_EMAX, &parts) != DECFLOAT_PARSE_OK)
		elog(ERROR, "unexpected float8 output \"%s\"", buf);
	DF_RETURN(DF_FUNC(_compose) (&parts));
}

Datum
DF_CONVERT_FROM(numeric) (PG_FUNCTION_ARGS)
{
	char	   *str = DatumGetCString(DirectFunctionCall1(numeric_out,
														  PG_GETARG_DATUM(0)));
	DecFloatParts parts;

	if (decfloat_parse(str, DF_PRECISION, DF_EMAX, &parts) != DECFLOAT_PARSE_OK)
		ereport(ERROR,
				(errcode(ERRCODE_NUMERIC_VALUE_OUT_OF_RANGE),
				 errmsg("value out of range for type %s", DF_TYPNAME)));
	DF_RETURN(DF_FUNC(_compose) (&parts));
}

/* ----------
 * Conversions to other types
 * ----------
 */

Datum
DF_CONVERT_TO(int2) (PG_FUNCTION_ARGS)
{
	DecFloatParts parts;
	int64		result;

	DF_FUNC(_decompose) (DF_GETARG(0), &parts);
	result = decfloat_parts_to_int64(&parts, "smallint");
	if (unlikely(result < PG_INT16_MIN || result > PG_INT16_MAX))
		ereport(ERROR,
				(errcode(ERRCODE_NUMERIC_VALUE_OUT_OF_RANGE),
				 errmsg("smallint out of range")));
	PG_RETURN_INT16((int16) result);
}

Datum
DF_CONVERT_TO(int4) (PG_FUNCTION_ARGS)
{
	DecFloatParts parts;
	int64		result;

	DF_FUNC(_decompose) (DF_GETARG(0), &parts);
	result = decfloat_parts_to_int64(&parts, "integer");
	if (unlikely(result < PG_INT32_MIN || result > PG_INT32_MAX))
		ereport(ERROR,
				(errcode(ERRCODE_NUMERIC_VALUE_OUT_OF_RANGE),
				 errmsg("integer out of range")));
	PG_RETURN_INT32((int32) result);
}

Datum
DF_CONVERT_TO(int8) (PG_FUNCTION_ARGS)
{
	DecFloatParts parts;

	DF_FUNC(_decompose) (DF_GETARG(0), &parts);
	PG_RETURN_INT64(decfloat_parts_to_int64(&parts, "bigint"));
}

/*
 * Binary floating point conversion goes through the exact decimal string,
 * which the C library's strtod() and strtof() round correctly.
 */
Datum
DF_CONVERT_TO(float4) (PG_FUNCTION_ARGS)
{
	DecFloatParts parts;
	char		buf[DECFLOAT_MAXSTRLEN];

	DF_FUNC(_decompose) (DF_GETARG(0), &parts);
	decfloat_to_string(&parts, buf);
	PG_RETURN_FLOAT4(float4in_internal(buf, NULL, "real", buf, NULL));
}

Datum
DF_CONVERT_TO(float8) (PG_FUNCTION_ARGS)
{
	DecFloatParts parts;
	char		buf[DECFLOAT_MAXSTRLEN];

	DF_FUNC(_decompose) (DF_GETARG(0), &parts);
	decfloat_to_string(&parts, buf);
	PG_RETURN_FLOAT8(float8in_internal(buf, NULL, "double precision", buf,
									   NULL));
}

/* Exact, preserving trailing zeros as the numeric's scale. */
Datum
DF_CONVERT_TO(numeric) (PG_FUNCTION_ARGS)
{
	DecFloatParts parts;

	DF_FUNC(_decompose) (DF_GETARG(0), &parts);
	return DirectFunctionCall3(numeric_in,
							   CStringGetDatum(decfloat_parts_to_plain(&parts)),
							   ObjectIdGetDatum(InvalidOid),
							   Int32GetDatum(-1));
}

/* ----------
 * Aggregate support
 * ----------
 */

/* avg() transition function: the state is {count, sum} as decfloat34[]. */
Datum
DF_FUNC(_avg_accum) (PG_FUNCTION_ARGS)
{
	ArrayType  *transarray = PG_GETARG_ARRAYTYPE_P(0);

	return decfloat_avg_accum_internal(fcinfo, transarray,
									   DF_FUNC(_to_decfloat34) (DF_GETARG(1)));
}

#undef DF_CONCAT2
#undef DF_CONCAT
#undef DF_FUNC
#undef DF_CONVERT_FROM
#undef DF_CONVERT_TO
#undef DF_NAME
#undef DF_CTYPE
#undef DF_PRECISION
#undef DF_EMAX
#undef DF_TYPNAME
#undef DF_GETARG
#undef DF_RETURN
