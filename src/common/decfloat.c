/*-------------------------------------------------------------------------
 *
 * decfloat.c
 *	  Encoding-level support for IEEE 754 decimal floating point.
 *
 * This file converts between text, a decomposed representation, and the
 * IEEE 754 binary integer decimal (BID) encodings of decimal64 and
 * decimal128.  Arithmetic is done elsewhere, by the backend's copy of
 * Intel's library.  See common/decfloat.h.
 *
 * Text output follows the "to-scientific-string" conversion used by the
 * General Decimal Arithmetic Specification (and therefore by IBM Db2,
 * Python's decimal module and Java's BigDecimal), which preserves the
 * exponent: 1.50 and 1.5 print differently, and so do 100 and 1E+2.
 *
 * Portions Copyright (c) 1996-2026, PostgreSQL Global Development Group
 *
 *
 * IDENTIFICATION
 *	  src/common/decfloat.c
 *
 *-------------------------------------------------------------------------
 */
#ifndef FRONTEND
#include "postgres.h"
#else
#include "postgres_fe.h"
#endif

#include <ctype.h>

#include "common/decfloat.h"

/* Exponent biases of the interchange formats. */
#define DECFLOAT16_BIAS		(-DECFLOAT_ETINY(DECFLOAT16_PRECISION, DECFLOAT16_EMAX))
#define DECFLOAT34_BIAS		(-DECFLOAT_ETINY(DECFLOAT34_PRECISION, DECFLOAT34_EMAX))

/* Larger than any meaningful exponent, but safe from overflow in int64. */
#define DECFLOAT_EXPONENT_LIMIT 1000000000

static void
set_zero(DecFloatParts *parts, bool negative, int exponent)
{
	parts->kind = DECFLOAT_FINITE;
	parts->negative = negative;
	parts->ndigits = 1;
	parts->digits[0] = 0;
	parts->exponent = exponent;
}

/*
 * Add one unit in the last place to the coefficient, which must not be zero.
 * If that carries out of the most significant digit, the coefficient grows
 * by one digit.
 */
static void
increment_coefficient(DecFloatParts *parts)
{
	int			i;

	for (i = parts->ndigits - 1; i >= 0; i--)
	{
		if (parts->digits[i] < 9)
		{
			parts->digits[i]++;
			return;
		}
		parts->digits[i] = 0;
	}
	/* All nines: becomes 1 followed by zeros. */
	parts->digits[0] = 1;
	memset(&parts->digits[1], 0, parts->ndigits);
	parts->ndigits++;
}

/*
 * Fold an exponent that is too large for the coefficient field into the
 * coefficient, by padding with zeros (IEEE 754 "clamping").  The value must
 * not overflow.  Zero just has its exponent clamped.
 */
static void
fold_exponent(DecFloatParts *parts, int precision, int emax)
{
	int			emax_coeff = DECFLOAT_EMAX_COEFF(precision, emax);

	if (parts->kind != DECFLOAT_FINITE || parts->exponent <= emax_coeff)
		return;
	if (decfloat_is_zero(parts))
	{
		parts->exponent = emax_coeff;
		return;
	}
	while (parts->exponent > emax_coeff)
	{
		Assert(parts->ndigits < precision);
		parts->digits[parts->ndigits++] = 0;
		parts->exponent--;
	}
}

/*
 * Parse a string such as "-1.25E+3", "  0.0010 ", "NaN" or "-Infinity",
 * rounding it to the given precision using round-half-even.  Leading and
 * trailing whitespace are allowed.
 *
 * The coefficient is rounded only once, even when the value is subnormal and
 * must lose more digits than the precision alone would require, so there is
 * no double rounding.
 *
 * Returns DECFLOAT_PARSE_OVERFLOW if the value is too large in magnitude, and
 * DECFLOAT_PARSE_UNDERFLOW if a non-zero value would round to zero.
 */
DecFloatParseResult
decfloat_parse(const char *str, int precision, int emax,
			   DecFloatParts *result)
{
	const char *p = str;
	const char *mantissa;
	const char *mantissa_end;
	bool		negative = false;
	bool		seen_digit = false;
	bool		seen_point = false;
	int64		nsig = 0;		/* significant digits in the mantissa */
	int64		nfrac = 0;		/* digits after the decimal point */
	int64		exp10 = 0;		/* explicit exponent */
	int64		exponent;
	int64		ndrop;
	int64		keep;
	int64		i;
	int			etiny = DECFLOAT_ETINY(precision, emax);
	int			emax_coeff = DECFLOAT_EMAX_COEFF(precision, emax);
	int			round_digit = 0;
	bool		sticky = false;
	bool		round_up;

	Assert(precision <= DECFLOAT_MAX_DIGITS);

	while (isspace((unsigned char) *p))
		p++;
	if (*p == '+' || *p == '-')
		negative = (*p++ == '-');

	/* Special values. */
	if (pg_strncasecmp(p, "nan", 3) == 0)
	{
		result->kind = DECFLOAT_NAN;
		result->negative = false;
		p += 3;
		goto trailing;
	}
	if (pg_strncasecmp(p, "infinity", 8) == 0 ||
		pg_strncasecmp(p, "inf", 3) == 0)
	{
		result->kind = DECFLOAT_INFINITE;
		result->negative = negative;
		p += (pg_strncasecmp(p, "infinity", 8) == 0) ? 8 : 3;
		goto trailing;
	}

	/* First pass over the mantissa: check syntax and count digits. */
	mantissa = p;
	for (;; p++)
	{
		if (isdigit((unsigned char) *p))
		{
			seen_digit = true;
			if (nsig > 0 || *p != '0')
				nsig++;
			if (seen_point)
				nfrac++;
		}
		else if (*p == '.' && !seen_point)
			seen_point = true;
		else
			break;
	}
	mantissa_end = p;
	if (!seen_digit)
		return DECFLOAT_PARSE_SYNTAX_ERROR;

	if (*p == 'e' || *p == 'E')
	{
		bool		exp_negative = false;

		p++;
		if (*p == '+' || *p == '-')
			exp_negative = (*p++ == '-');
		if (!isdigit((unsigned char) *p))
			return DECFLOAT_PARSE_SYNTAX_ERROR;
		while (isdigit((unsigned char) *p))
		{
			/* saturate; anything this large overflows or underflows anyway */
			if (exp10 < DECFLOAT_EXPONENT_LIMIT)
				exp10 = exp10 * 10 + (*p - '0');
			p++;
		}
		if (exp_negative)
			exp10 = -exp10;
	}

	/* Exponent of the least significant digit, as written. */
	exponent = exp10 - nfrac;

	if (nsig == 0)
	{
		/* Zero, keeping its exponent if it fits. */
		set_zero(result, negative,
				 (int) Max(etiny, Min(emax_coeff, exponent)));
		goto trailing;
	}

	/*
	 * Decide how many trailing digits must be dropped, to fit the precision
	 * and to avoid going below the smallest exponent.
	 */
	ndrop = Max(nsig - precision, etiny - exponent);
	ndrop = Max(ndrop, 0);
	keep = nsig - ndrop;

	/* Second pass: collect the digits we keep, and rounding information. */
	result->kind = DECFLOAT_FINITE;
	result->negative = negative;
	result->ndigits = 0;
	i = 0;
	for (const char *q = mantissa; q < mantissa_end; q++)
	{
		int			d;

		if (*q == '.')
			continue;
		d = *q - '0';
		if (i == 0 && d == 0)
			continue;			/* leading zero */
		if (i < keep)
			result->digits[result->ndigits++] = d;
		else if (i == keep)
			round_digit = d;
		else if (d != 0)
			sticky = true;
		i++;
	}
	if (keep < 0)
	{
		/* Every digit is below the rounding position. */
		round_digit = 0;
		sticky = true;
	}

	/* Round half to even.  An empty coefficient is zero, which is even. */
	round_up = round_digit > 5 ||
		(round_digit == 5 &&
		 (sticky ||
		  (result->ndigits > 0 &&
		   result->digits[result->ndigits - 1] % 2 == 1)));
	if (result->ndigits == 0)
	{
		if (!round_up)
			return DECFLOAT_PARSE_UNDERFLOW;
		result->digits[result->ndigits++] = 1;
	}
	else if (round_up)
		increment_coefficient(result);

	exponent += ndrop;
	if (result->ndigits > precision)
	{
		/* Rounding carried out to a new digit, which must be a zero. */
		Assert(result->digits[result->ndigits - 1] == 0);
		result->ndigits--;
		exponent++;
	}

	/* Check for overflow, using the exponent of the most significant digit. */
	if (exponent + result->ndigits - 1 > emax)
		return DECFLOAT_PARSE_OVERFLOW;
	result->exponent = (int) exponent;
	fold_exponent(result, precision, emax);

trailing:
	while (isspace((unsigned char) *p))
		p++;
	if (*p != '\0')
		return DECFLOAT_PARSE_SYNTAX_ERROR;

	return DECFLOAT_PARSE_OK;
}

/*
 * Format a value as text, which must have room for DECFLOAT_MAXSTRLEN bytes.
 *
 * Values with a non-positive exponent and a magnitude no smaller than 1E-6
 * are written in plain notation with exactly as many fractional digits as the
 * exponent implies; others are written in scientific notation.
 */
void
decfloat_to_string(const DecFloatParts *parts, char *buf)
{
	char	   *p = buf;
	int			n = parts->ndigits;
	int			e = parts->exponent;
	int			adjusted = e + n - 1;
	int			i;

	if (parts->kind == DECFLOAT_NAN)
	{
		strcpy(buf, "NaN");
		return;
	}
	if (parts->negative)
		*p++ = '-';
	if (parts->kind == DECFLOAT_INFINITE)
	{
		strcpy(p, "Infinity");
		return;
	}

	if (e <= 0 && adjusted >= -6)
	{
		/* Plain notation. */
		if (n > -e)
		{
			for (i = 0; i < n + e; i++)
				*p++ = '0' + parts->digits[i];
			if (e < 0)
			{
				*p++ = '.';
				for (; i < n; i++)
					*p++ = '0' + parts->digits[i];
			}
		}
		else
		{
			*p++ = '0';
			*p++ = '.';
			for (i = 0; i < -e - n; i++)
				*p++ = '0';
			for (i = 0; i < n; i++)
				*p++ = '0' + parts->digits[i];
		}
		*p = '\0';
	}
	else
	{
		/* Scientific notation, with one digit before the decimal point. */
		*p++ = '0' + parts->digits[0];
		if (n > 1)
		{
			*p++ = '.';
			for (i = 1; i < n; i++)
				*p++ = '0' + parts->digits[i];
		}
		sprintf(p, "E%c%d", adjusted < 0 ? '-' : '+', abs(adjusted));
	}
}

/*
 * Remove ndrop digits from the end of a finite value's coefficient, rounding
 * half to even, and adjust the exponent to keep the same scale.
 */
void
decfloat_round_digits(DecFloatParts *parts, int ndrop)
{
	int			keep;
	int			round_digit;
	bool		sticky = false;
	bool		round_up;
	int			i;

	Assert(parts->kind == DECFLOAT_FINITE);
	if (ndrop <= 0)
		return;

	keep = parts->ndigits - ndrop;
	if (keep < 0)
	{
		/* Less than half a unit in the new last place. */
		set_zero(parts, parts->negative, parts->exponent + ndrop);
		return;
	}

	round_digit = parts->digits[keep];
	for (i = keep + 1; i < parts->ndigits; i++)
		if (parts->digits[i] != 0)
			sticky = true;
	round_up = round_digit > 5 ||
		(round_digit == 5 &&
		 (sticky || (keep > 0 && parts->digits[keep - 1] % 2 == 1)));

	parts->exponent += ndrop;
	if (keep == 0)
	{
		parts->ndigits = 1;
		parts->digits[0] = round_up ? 1 : 0;
	}
	else
	{
		parts->ndigits = keep;
		if (round_up)
			increment_coefficient(parts);
	}
}

/*
 * Remove trailing zeros from a finite value's coefficient, producing the
 * member of its cohort with the largest exponent.  Zero gets exponent 0.
 * This gives a canonical form for values that compare equal.
 */
void
decfloat_strip_trailing_zeros(DecFloatParts *parts)
{
	Assert(parts->kind == DECFLOAT_FINITE);
	if (decfloat_is_zero(parts))
	{
		parts->exponent = 0;
		return;
	}
	while (parts->ndigits > 1 && parts->digits[parts->ndigits - 1] == 0)
	{
		parts->ndigits--;
		parts->exponent++;
	}
}

bool
decfloat_is_zero(const DecFloatParts *parts)
{
	return parts->kind == DECFLOAT_FINITE &&
		parts->ndigits == 1 && parts->digits[0] == 0;
}

/*
 * Convert a digit array, which may have leading zeros, into the coefficient
 * of a finite value.
 */
static void
set_finite(DecFloatParts *parts, bool negative, int exponent,
		   const uint8 *digits, int ndigits)
{
	int			skip = 0;

	while (skip < ndigits - 1 && digits[skip] == 0)
		skip++;
	Assert(ndigits - skip <= DECFLOAT_MAX_DIGITS);
	parts->kind = DECFLOAT_FINITE;
	parts->negative = negative;
	parts->exponent = exponent;
	parts->ndigits = ndigits - skip;
	memcpy(parts->digits, digits + skip, parts->ndigits);
}

/*
 * Convert between decimal digits and a 128-bit unsigned integer held in two
 * uint64 halves, using 32-bit pieces so that no 128-bit integer type is
 * needed.
 */
static void
u128_from_digits(const uint8 *digits, int ndigits, uint64 *hi, uint64 *lo)
{
	uint32		w[4] = {0, 0, 0, 0};	/* least significant first */

	for (int i = 0; i < ndigits; i++)
	{
		uint64		carry = digits[i];

		for (int j = 0; j < 4; j++)
		{
			uint64		t = (uint64) w[j] * 10 + carry;

			w[j] = (uint32) t;
			carry = t >> 32;
		}
		Assert(carry == 0);
	}
	*hi = ((uint64) w[3] << 32) | w[2];
	*lo = ((uint64) w[1] << 32) | w[0];
}

/* Returns the number of digits written to digits[40], with leading zeros. */
static int
u128_to_digits(uint64 hi, uint64 lo, uint8 *digits)
{
	uint32		w[4];
	uint32		chunks[5];		/* base 10^9, least significant first */
	int			n = 0;

	w[3] = (uint32) (hi >> 32);
	w[2] = (uint32) hi;
	w[1] = (uint32) (lo >> 32);
	w[0] = (uint32) lo;
	for (int c = 0; c < 5; c++)
	{
		uint64		rem = 0;

		for (int j = 3; j >= 0; j--)
		{
			uint64		t = (rem << 32) | w[j];

			w[j] = (uint32) (t / 1000000000);
			rem = t % 1000000000;
		}
		chunks[c] = (uint32) rem;
	}
	Assert(w[0] == 0 && w[1] == 0 && w[2] == 0 && w[3] == 0);

	for (int c = 4; c >= 0; c--)
	{
		uint32		v = chunks[c];

		for (int k = 8; k >= 0; k--)
		{
			digits[n + k] = v % 10;
			v /= 10;
		}
		n += 9;
	}
	return n;					/* always 45 */
}

/*
 * Copy a value, folded into canonical interchange form for the given format.
 * The value must be within the range of that format.
 */
static void
prepare_encode(const DecFloatParts *in, DecFloatParts *out,
			   int precision, int emax)
{
	*out = *in;
	if (out->kind == DECFLOAT_FINITE)
	{
		Assert(out->ndigits <= precision);
		Assert(out->exponent >= DECFLOAT_ETINY(precision, emax));
		fold_exponent(out, precision, emax);
	}
}

/* ---------------------------------------------------------------------
 * Binary integer decimal (BID) encoding, which PostgreSQL uses both for
 * storage and for the binary send/receive format.
 * ---------------------------------------------------------------------
 */

void
decfloat_bid64_decode(uint64 bits, DecFloatParts *parts)
{
	bool		negative = (bits >> 63) != 0;
	int			biased;
	uint64		coeff;
	uint8		digits[20];
	int			n = 0;

	if (((bits >> 61) & 3) == 3)
	{
		if (((bits >> 59) & 0xF) == 0xF)
		{
			parts->kind = ((bits >> 58) & 1) ? DECFLOAT_NAN : DECFLOAT_INFINITE;
			parts->negative = parts->kind == DECFLOAT_INFINITE && negative;
			return;
		}
		/* Large coefficient form, with an implicit 100 prefix. */
		biased = (int) ((bits >> 51) & 0x3FF);
		coeff = (UINT64CONST(1) << 53) | (bits & ((UINT64CONST(1) << 51) - 1));
		if (coeff > UINT64CONST(9999999999999999))
			coeff = 0;			/* non-canonical, treated as zero */
	}
	else
	{
		biased = (int) ((bits >> 53) & 0x3FF);
		coeff = bits & ((UINT64CONST(1) << 53) - 1);
	}

	for (int k = 19; k >= 0; k--)
	{
		digits[k] = coeff % 10;
		coeff /= 10;
	}
	n = 20;
	set_finite(parts, negative, biased - DECFLOAT16_BIAS, digits, n);
}

uint64
decfloat_bid64_encode(const DecFloatParts *in)
{
	DecFloatParts parts;
	uint64		sign;
	uint64		coeff = 0;
	uint64		biased;

	prepare_encode(in, &parts, DECFLOAT16_PRECISION, DECFLOAT16_EMAX);
	sign = parts.negative ? (UINT64CONST(1) << 63) : 0;

	if (parts.kind == DECFLOAT_NAN)
		return UINT64CONST(0x7C00000000000000);
	if (parts.kind == DECFLOAT_INFINITE)
		return sign | UINT64CONST(0x7800000000000000);

	for (int i = 0; i < parts.ndigits; i++)
		coeff = coeff * 10 + parts.digits[i];
	biased = (uint64) (parts.exponent + DECFLOAT16_BIAS);

	if (coeff < (UINT64CONST(1) << 53))
		return sign | (biased << 53) | coeff;
	else
		return sign | (UINT64CONST(3) << 61) | (biased << 51) |
			(coeff & ((UINT64CONST(1) << 51) - 1));
}

void
decfloat_bid128_decode(uint64 hi, uint64 lo, DecFloatParts *parts)
{
	bool		negative = (hi >> 63) != 0;
	int			biased;
	uint8		digits[45];
	int			n;

	if (((hi >> 61) & 3) == 3)
	{
		if (((hi >> 59) & 0xF) == 0xF)
		{
			parts->kind = ((hi >> 58) & 1) ? DECFLOAT_NAN : DECFLOAT_INFINITE;
			parts->negative = parts->kind == DECFLOAT_INFINITE && negative;
			return;
		}
		/* The large coefficient form is always non-canonical: zero. */
		biased = (int) ((hi >> 47) & 0x3FFF);
		set_zero(parts, negative, biased - DECFLOAT34_BIAS);
		return;
	}

	biased = (int) ((hi >> 49) & 0x3FFF);
	n = u128_to_digits(hi & ((UINT64CONST(1) << 49) - 1), lo, digits);
	/* Coefficients of 10^34 or more are non-canonical, treated as zero. */
	for (int i = 0; i < n - DECFLOAT34_PRECISION; i++)
	{
		if (digits[i] != 0)
		{
			set_zero(parts, negative, biased - DECFLOAT34_BIAS);
			return;
		}
	}
	set_finite(parts, negative, biased - DECFLOAT34_BIAS, digits, n);
}

void
decfloat_bid128_encode(const DecFloatParts *in, uint64 *hi, uint64 *lo)
{
	DecFloatParts parts;
	uint64		sign;
	uint64		chi;
	uint64		clo;

	prepare_encode(in, &parts, DECFLOAT34_PRECISION, DECFLOAT34_EMAX);
	sign = parts.negative ? (UINT64CONST(1) << 63) : 0;

	*lo = 0;
	if (parts.kind == DECFLOAT_NAN)
	{
		*hi = UINT64CONST(0x7C00000000000000);
		return;
	}
	if (parts.kind == DECFLOAT_INFINITE)
	{
		*hi = sign | UINT64CONST(0x7800000000000000);
		return;
	}

	/* Coefficients below 10^34 always fit in 113 bits. */
	u128_from_digits(parts.digits, parts.ndigits, &chi, &clo);
	Assert(chi < (UINT64CONST(1) << 49));
	*hi = sign | ((uint64) (parts.exponent + DECFLOAT34_BIAS) << 49) | chi;
	*lo = clo;
}
