/*-------------------------------------------------------------------------
 *
 * pg_libbid_config.h
 *	  Build configuration for the vendored Intel Decimal Floating-Point Math
 *	  Library.
 *
 * Every vendored source file is compiled through a wrapper that includes
 * this file first.  update_libbid.pl also uses it, with PG_LIBBID_ANALYSIS
 * defined, when it works out which files to vendor, so that the analysis
 * sees the same configuration as the real build.
 *
 * Portions Copyright (c) 1996-2026, PostgreSQL Global Development Group
 *
 * src/backend/utils/adt/libbid/pg_libbid_config.h
 *
 *-------------------------------------------------------------------------
 */
#ifndef PG_LIBBID_CONFIG_H
#define PG_LIBBID_CONFIG_H

/*
 * We include only pg_config.h, not c.h, to avoid conflicts between our
 * macros and Intel's.  The analysis build doesn't have pg_config.h, and the
 * set of files needed doesn't depend on the byte order.
 */
#ifndef PG_LIBBID_ANALYSIS
#include "pg_config.h"
#endif

#ifdef WORDS_BIGENDIAN
#define BID_BIG_ENDIAN 1
#else
#define BID_BIG_ENDIAN 0
#endif

/*
 * Pass arguments by value, and the rounding mode and exception flags as
 * arguments, rather than using global variables.  This keeps the library
 * free of global state.
 */
#define DECIMAL_CALL_BY_REFERENCE 0
#define DECIMAL_GLOBAL_ROUNDING 0
#define DECIMAL_GLOBAL_EXCEPTION_FLAGS 0

/*
 * Unless <fenv.h> has already been included, as detected by one of a few
 * include guard names, bid_functions.h declares fexcept_t itself, with a
 * type that suits only some platforms, and then a later #include <fenv.h>
 * conflicts with it (for example on ARM64 and s390x Linux).  So we include
 * it first, and define the first of the guard names Intel checks, so that
 * the system's definition is used everywhere.
 */
#include <fenv.h>
#ifndef __FENV_H_INCLUDED
#define __FENV_H_INCLUDED
#endif

/* Intel's build scripts define one of these, which select printf formats. */
#if defined(_WIN32)
#ifndef WINDOWS
#define WINDOWS
#endif
#else
#ifndef LINUX
#define LINUX
#endif
#endif

/*
 * Silence warnings that Intel's code produces with the options we use.  The
 * code isn't ours to tidy; these are matters of style (variables set but
 * not used, fall-through into "default: break;", indentation left behind by
 * commented-out code, and tables defined without a separate declaration).
 */
#if defined(__clang__)
#pragma clang diagnostic ignored "-Wimplicit-fallthrough"
#pragma clang diagnostic ignored "-Wmisleading-indentation"
#pragma clang diagnostic ignored "-Wmissing-variable-declarations"
#if __has_warning("-Wunused-but-set-variable")
#pragma clang diagnostic ignored "-Wunused-but-set-variable"
#endif
#elif defined(__GNUC__)
#pragma GCC diagnostic ignored "-Wimplicit-fallthrough"
#pragma GCC diagnostic ignored "-Wmisleading-indentation"
#pragma GCC diagnostic ignored "-Wunused-but-set-variable"
#if __GNUC__ >= 14
#pragma GCC diagnostic ignored "-Wmissing-variable-declarations"
#endif
#endif

/* Give the library's external symbols a prefix, to avoid clashes. */
#ifndef PG_LIBBID_ANALYSIS
#include "pg_libbid_names.h"
#endif

#endif							/* PG_LIBBID_CONFIG_H */
