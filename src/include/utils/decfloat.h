/*-------------------------------------------------------------------------
 *
 * decfloat.h
 *	  Declarations for the SQL DECFLOAT data types.
 *
 * Nothing here depends on C compiler support for decimal floating point.
 *
 * Portions Copyright (c) 1996-2026, PostgreSQL Global Development Group
 *
 * src/include/utils/decfloat.h
 *
 *-------------------------------------------------------------------------
 */
#ifndef UTILS_DECFLOAT_H
#define UTILS_DECFLOAT_H

/*
 * What to do when DECFLOAT arithmetic overflows, underflows to zero,
 * divides by zero or is invalid (such as Infinity - Infinity): raise an
 * error, or return the IEEE 754 result (such as Infinity or NaN) with a
 * warning, as IBM Db2 does.
 */
typedef enum DecFloatExceptions
{
	DECFLOAT_EXCEPTIONS_ERROR,
	DECFLOAT_EXCEPTIONS_WARNING,
} DecFloatExceptions;

extern PGDLLIMPORT int decfloat_exceptions;

#endif							/* UTILS_DECFLOAT_H */
