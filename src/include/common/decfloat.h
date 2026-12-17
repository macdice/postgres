/*-------------------------------------------------------------------------
 *
 * decfloat.h
 *	  Encoding-level support for IEEE 754 decimal floating point.
 *
 * These routines convert between text, a decomposed representation
 * (sign, coefficient digits, exponent), and the IEEE 754 binary integer
 * decimal (BID) encodings of decimal64 and decimal128, which PostgreSQL
 * uses for storage and for the binary wire format of the DECFLOAT types.
 * They are usable in frontend programs, for example to decode binary
 * results.  Arithmetic is done by the backend (utils/adt/decfloat.c).
 *
 * Portions Copyright (c) 1996-2026, PostgreSQL Global Development Group
 *
 * src/include/common/decfloat.h
 *
 *-------------------------------------------------------------------------
 */
#ifndef COMMON_DECFLOAT_H
#define COMMON_DECFLOAT_H

/* Parameters of the decimal64 format, used for decfloat16. */
#define DECFLOAT16_PRECISION	16
#define DECFLOAT16_EMAX			384

/* Parameters of the decimal128 format, used for decfloat34. */
#define DECFLOAT34_PRECISION	34
#define DECFLOAT34_EMAX			6144

#define DECFLOAT_MAX_DIGITS		DECFLOAT34_PRECISION

/*
 * Enough space for the output of decfloat_to_string() for either format,
 * including the terminating NUL: sign, 34 digits, a decimal point, and
 * either "E+6144" or up to 6 leading zeros after "0.".
 */
#define DECFLOAT_MAXSTRLEN		48

/* Smallest and largest exponents of the least significant digit. */
#define DECFLOAT_ETINY(precision, emax) (1 - (emax) - ((precision) - 1))
#define DECFLOAT_EMAX_COEFF(precision, emax) ((emax) - ((precision) - 1))

typedef enum DecFloatKind
{
	DECFLOAT_FINITE,
	DECFLOAT_INFINITE,
	DECFLOAT_NAN,
} DecFloatKind;

/*
 * A decomposed decimal floating point value.  For finite values, the value
 * is (-1)^negative * coefficient * 10^exponent, where the coefficient's
 * decimal digits are stored most significant first, without leading zeros
 * except that zero is represented by the single digit 0.  Trailing zeros are
 * significant: they distinguish members of a cohort, such as 1.0 and 1.00.
 * For NaN, the other fields are unused (payloads are not supported, and
 * signaling NaNs are treated as quiet).
 */
typedef struct DecFloatParts
{
	DecFloatKind kind;
	bool		negative;
	int			ndigits;
	int			exponent;
	uint8		digits[DECFLOAT_MAX_DIGITS + 1];	/* +1 for rounding carry */
} DecFloatParts;

typedef enum DecFloatParseResult
{
	DECFLOAT_PARSE_OK,
	DECFLOAT_PARSE_SYNTAX_ERROR,
	DECFLOAT_PARSE_OVERFLOW,
	DECFLOAT_PARSE_UNDERFLOW,
} DecFloatParseResult;

/* Text conversion. */
extern DecFloatParseResult decfloat_parse(const char *str,
										  int precision, int emax,
										  DecFloatParts *result);
extern void decfloat_to_string(const DecFloatParts *parts, char *buf);

/* Manipulation of decomposed values. */
extern void decfloat_round_digits(DecFloatParts *parts, int ndrop);
extern void decfloat_strip_trailing_zeros(DecFloatParts *parts);
extern bool decfloat_is_zero(const DecFloatParts *parts);

/* IEEE 754 interchange encodings. */
extern void decfloat_bid64_decode(uint64 bits, DecFloatParts *parts);
extern uint64 decfloat_bid64_encode(const DecFloatParts *parts);
extern void decfloat_bid128_decode(uint64 hi, uint64 lo,
								   DecFloatParts *parts);
extern void decfloat_bid128_encode(const DecFloatParts *parts,
								   uint64 *hi, uint64 *lo);

#endif							/* COMMON_DECFLOAT_H */
