--
-- DECFLOAT
--

--
-- Type mapping
--
SELECT pg_typeof(1::decfloat), pg_typeof(1::decfloat(1)),
       pg_typeof(1::decfloat(16)), pg_typeof(1::decfloat(17)),
       pg_typeof(1::decfloat(34));
SELECT 1::decfloat(0);
SELECT 1::decfloat(35);
SELECT 1::decfloat16, 1::decfloat34;	-- the underlying type names

--
-- Input and output
--
-- Trailing zeros and exponents are preserved, so members of a cohort print
-- differently even though they are equal.
SELECT x, x::decfloat(16) AS x16
FROM (VALUES ('0'), ('-0'), ('0.000'), ('0E+10'), ('1'), ('1.0'), ('1.000'),
             ('100'), ('1E+2'), ('1.00E+2'), ('123.456'), ('-123.456'),
             ('  12.5  '), ('+7'), ('.5'), ('5.'), ('0.000001'),
             ('0.0000001'), ('123E-10'), ('1.5e3'), ('1.5E-3'),
             ('NaN'), ('nan'), ('-NaN'), ('Infinity'), ('-Infinity'),
             ('inf'), ('-INF')) AS v(x);

-- largest, smallest normal and smallest subnormal values
SELECT '9.999999999999999E384'::decfloat(16),
       '1E-383'::decfloat(16),
       '1E-398'::decfloat(16);
SELECT '9.999999999999999999999999999999999E6144'::decfloat(34),
       '1E-6143'::decfloat(34),
       '1E-6176'::decfloat(34);

-- an exponent too large for the coefficient is folded into it ("clamping")
SELECT '1E384'::decfloat(16), '1E6144'::decfloat(34);

-- rounding to the precision is half to even
SELECT x::decfloat(16)
FROM (VALUES ('1234567890123456.5'), ('1234567890123457.5'),
             ('1234567890123456.50000000001'), ('-1234567890123456.5'),
             ('9999999999999999.5'), ('12345678901234567890')) AS v(x);
SELECT x::decfloat(34)
FROM (VALUES ('1234567890123456789012345678901234.5'),
             ('1234567890123456789012345678901235.5'),
             ('9999999999999999999999999999999999.5')) AS v(x);

-- subnormal values are rounded once, to the smallest exponent
SELECT '1.5E-398'::decfloat(16), '2.5E-398'::decfloat(16),
       '1.234567890123456789E-390'::decfloat(16);

-- errors
SELECT ''::decfloat;
SELECT ' '::decfloat;
SELECT 'abc'::decfloat;
SELECT '1.2.3'::decfloat;
SELECT '1e'::decfloat;
SELECT '1 2'::decfloat;
SELECT 'sNaN'::decfloat;
SELECT '1E385'::decfloat(16);
SELECT '9.9999999999999995E384'::decfloat(16);
SELECT '1E-399'::decfloat(16);
SELECT '1E6145'::decfloat(34);
SELECT '1E-6177'::decfloat(34);
SELECT '1E1000000000000'::decfloat;

-- soft error reporting
SELECT pg_input_is_valid('34.5', 'decfloat');
SELECT pg_input_is_valid('asdf', 'decfloat');
SELECT pg_input_is_valid('1E400', 'decfloat(16)');
SELECT * FROM pg_input_error_info('1E400', 'decfloat(16)');
SELECT * FROM pg_input_error_info('x', 'decfloat');

--
-- Arithmetic
--
-- exact for decimal fractions, unlike binary floating point
SELECT 0.1::decfloat + 0.2::decfloat AS decfloat_sum,
       0.1::float8 + 0.2::float8 AS float8_sum;

-- results keep the IEEE 754 preferred exponent
SELECT a, b, a + b AS sum, a - b AS diff, a * b AS product, a / b AS quotient
FROM (VALUES ('1.10'::decfloat, '2.2'::decfloat),
             ('2.50', '4'),
             ('100', '1E+2'),
             ('1', '3'),
             ('-6', '0.2'),
             ('1E+10', '1E-10'),
             ('0.00', '7')) AS v(a, b);
SELECT 1::decfloat(16) / 3, 2::decfloat(16) / 3, 10::decfloat(16) / 4;
SELECT -'1.50'::decfloat, -'0'::decfloat, -'-0.0'::decfloat;
SELECT abs('-1.50'::decfloat), abs('-0.00'::decfloat), abs('2'::decfloat(16)),
       abs('-Infinity'::decfloat);

-- special values, without exception conditions
SELECT 'Infinity'::decfloat + 1, 'NaN'::decfloat * 0,
       1 / 'Infinity'::decfloat(16), 'Infinity'::decfloat / 0,
       'NaN'::decfloat(16) / 0, 'Infinity'::decfloat * '-1E-6000';

-- exception conditions are errors by default
SHOW decfloat_exceptions;
SELECT 1::decfloat / 0;
SELECT 0::decfloat(16) / 0;
SELECT '9E384'::decfloat(16) + '9E384'::decfloat(16);
SELECT '9E384'::decfloat(16) * 10;
SELECT '9E6144'::decfloat * '-10';
SELECT '9E6144'::decfloat / '0.1';
SELECT '1E-398'::decfloat(16) * '0.1';
SELECT '1E-6176'::decfloat / 10;
SELECT '1E-6176'::decfloat / 2;	-- rounds to 0E-6176, which is underflow
SELECT 'Infinity'::decfloat - 'Infinity'::decfloat;
SELECT 0 * '-Infinity'::decfloat(16);
SELECT 'Infinity'::decfloat / 'Infinity'::decfloat;
SELECT sum(x) FROM (VALUES ('9E6144'::decfloat), ('9E6144')) AS v(x);
SELECT avg(x) FROM (VALUES ('9E6144'::decfloat), ('9E6144')) AS v(x);

-- or, as in IBM Db2, IEEE 754 results with warnings (SQLSTATE 0168D/E/F)
SET decfloat_exceptions = warning;
\set VERBOSITY sqlstate
SELECT '1.0E1'::decfloat / 0 AS pos, '-1.0E5'::decfloat / '0.0' AS neg,
       '1.0E5'::decfloat(16) / '-0' AS neg_zero;
SELECT 0::decfloat(16) / 0;
SELECT '9E384'::decfloat(16) + '9E384'::decfloat(16),
       '9E6144'::decfloat * '-10', '9E6144'::decfloat / '0.1';
SELECT '1E-398'::decfloat(16) * '0.1', '1E-6176'::decfloat / 2;
SELECT 'Infinity'::decfloat - 'Infinity'::decfloat,
       0 * '-Infinity'::decfloat(16),
       'Infinity'::decfloat / 'Infinity'::decfloat;
SELECT sum(x), avg(x) FROM (VALUES ('9E6144'::decfloat), ('9E6144')) AS v(x);
SELECT '1E+385'::decfloat(34)::decfloat(16), '1E-399'::decfloat(34)::decfloat(16);
-- each kind of warning is reported once per statement, not once per row
SELECT count(*), max(g::decfloat / 0), max(g::decfloat(16) * '1E384')
FROM generate_series(1, 1000) g;
-- conversions to binary floating point and integers still raise errors
SELECT '1E+400'::decfloat::float8;
SELECT 'Infinity'::decfloat::int4;
\set VERBOSITY default
RESET decfloat_exceptions;

-- mixed types
SELECT pg_typeof(1::decfloat(16) + 1::decfloat(34)),
       pg_typeof(1::decfloat(16) + 1),
       pg_typeof(1::decfloat + 1.5),
       pg_typeof(1::decfloat + 1.5::float8);
SELECT 1::decfloat(16) + 1::decfloat(34), 1.10::decfloat(16) * 2,
       1::decfloat + 1.5;

--
-- Comparison
--
SELECT '1.0'::decfloat = '1.00'::decfloat AS cohort_eq,
       '0'::decfloat = '-0.000'::decfloat AS zero_eq,
       'NaN'::decfloat = 'NaN'::decfloat AS nan_eq,
       'NaN'::decfloat > 'Infinity'::decfloat AS nan_gt_inf,
       '1E+2'::decfloat(16) = 100::decfloat(16) AS exp_eq,
       '0.1'::decfloat < '0.10000000000000000000000000000001' AS lt,
       '2'::decfloat(16) >= '1.999999999999999' AS ge,
       '-1'::decfloat <> '1' AS ne;

-- sorting, including special values; members of a cohort are equal
SELECT x FROM (VALUES ('3'::decfloat), ('-Infinity'), ('NaN'), ('1E-10'),
                      ('-2.5'), ('Infinity'), ('0'), ('2.50'), ('-0.00'),
                      ('1E+3'), ('999.9')) AS v(x)
ORDER BY x, x::text;

--
-- Hashing: values that compare equal must hash equal
--
SELECT hashdecfloat34('1.0') = hashdecfloat34('1.000') AS cohort,
       hashdecfloat34('0') = hashdecfloat34('-0E+5') AS zero,
       hashdecfloat34('100') = hashdecfloat34('1E+2') AS exponent,
       hashdecfloat16('2.50') = hashdecfloat34('2.5') AS cross_type,
       hashdecfloat34extended('1.0', 7) = hashdecfloat34extended('1', 7)
         AS extended,
       hashdecfloat34('1') <> hashdecfloat34('2') AS different,
       hashdecfloat34('1') <> hashdecfloat34('-1') AS sign;
SET enable_sort = off;
SELECT x, count(*)
FROM (VALUES ('1'::decfloat), ('1.0'), ('1.00'), ('-0'), ('0.0'), ('1E+1'),
             ('10'), ('NaN'), ('nan')) AS v(x)
GROUP BY x ORDER BY x;
RESET enable_sort;

--
-- Conversions
--
-- to and from integers: decfloat to integer rounds half to even
SELECT x, x::int2 AS int2, x::int4 AS int4, x::int8 AS int8
FROM (VALUES ('0.5'::decfloat), ('1.5'), ('2.5'), ('-2.5'), ('2.500001'),
             ('-0.4'), ('1E+3'), ('32767.4'), ('-32768.5')) AS v(x);
SELECT '-9223372036854775808'::decfloat::int8,
       '9223372036854775807.4'::decfloat::int8;
SELECT 9223372036854775807::decfloat(16), 32767::int2::decfloat,
       (-2147483648)::int4::decfloat;
SELECT '32767.5'::decfloat::int2;
SELECT '2147483648'::decfloat::int4;
SELECT '9223372036854775807.5'::decfloat::int8;
SELECT '1E+6144'::decfloat::int8;
SELECT 'NaN'::decfloat::int4;
SELECT 'Infinity'::decfloat(16)::int8;

-- to and from binary floating point: from float, via the shortest
-- decimal representation
SELECT 0.1::float8::decfloat, 1e300::float8::decfloat(16),
       1.1::float4::decfloat, '-0'::float8::decfloat,
       'NaN'::float8::decfloat, '-Infinity'::float4::decfloat(16),
       5e-324::float8::decfloat(16);
SELECT '0.1'::decfloat::float8, '1.5E+300'::decfloat::float8,
       '0.1'::decfloat(16)::float4, '-Infinity'::decfloat::float8,
       'NaN'::decfloat::float4;
SELECT '1E+400'::decfloat::float8;
SELECT '1E-400'::decfloat::float8;
SELECT '1E+39'::decfloat(16)::float4;

-- to and from numeric: exact, preserving trailing zeros
SELECT x, x::numeric AS numeric
FROM (VALUES ('1.50'::decfloat), ('-0.00'), ('1E+3'), ('123.456E-10'),
             ('NaN'), ('Infinity'), ('-Infinity')) AS v(x);
SELECT length('1E+6144'::decfloat::numeric::text),
       length('1E-6176'::decfloat::numeric::text);
SELECT 1.50::numeric::decfloat, 'NaN'::numeric::decfloat(16),
       '-Infinity'::numeric::decfloat,
       12345678901234567890.123456789::numeric::decfloat(16),
       1e-500::numeric::decfloat;
SELECT 1e400::numeric::decfloat(16);
SELECT 1e-400::numeric::decfloat(16);

-- between decfloat types: widening is exact, narrowing rounds
SELECT '1.10'::decfloat(16)::decfloat(34),
       '1.234567890123456789'::decfloat(34)::decfloat(16),
       '1E+380'::decfloat(34)::decfloat(16),
       '1.5E-398'::decfloat(34)::decfloat(16);
SELECT '1E+385'::decfloat(34)::decfloat(16);
SELECT '1E-399'::decfloat(34)::decfloat(16);

-- binary I/O is the BID interchange encoding, in network byte order
SELECT decfloat16send('1.10'), decfloat16send('-Infinity'),
       decfloat16send('9.999999999999999E384'),
       decfloat34send('1.10'), decfloat34send('NaN');

--
-- Aggregates
--
SELECT sum(x), avg(x), min(x), max(x), count(x)
FROM (VALUES ('1.10'::decfloat(16)), ('2.2'), ('3.300'), (NULL)) AS v(x);
SELECT sum(x), avg(x), min(x), max(x)
FROM (VALUES ('1'::decfloat), ('NaN'), ('-Infinity')) AS v(x);
SELECT sum(x), avg(x), min(x), max(x)
FROM (SELECT 1::decfloat WHERE false) AS v(x);
SELECT pg_typeof(sum(1::decfloat(16))), pg_typeof(avg(1::decfloat(16)));
-- avg() transition functions called directly
SELECT decfloat_avg(decfloat34_avg_accum('{0,0}', 5));
SELECT decfloat_avg(decfloat_avg_combine(
         decfloat16_avg_accum('{1,2}', 4), '{2,3}'));

--
-- A table to keep, so that pg_upgrade and pg_dump tests cover these types
--
CREATE TABLE decfloat_tbl (d16 decfloat(16), d34 decfloat, a16 decfloat(16)[]);
INSERT INTO decfloat_tbl VALUES
  ('1.10', '1.10', '{1.10,2.2}'),
  ('-0.00', '-0E+10', '{}'),
  ('9.999999999999999E384', '9.999999999999999999999999999999999E6144', NULL),
  ('1E-398', '1E-6176', '{1E-398}'),
  ('-1.234567890123456E-200', '-1.234567890123456789012345678901234E+5000',
   '{-1.5}'),
  ('Infinity', '-Infinity', '{NaN,Infinity}'),
  ('NaN', 'NaN', NULL),
  (NULL, NULL, NULL);
SELECT * FROM decfloat_tbl;

-- binary COPY round trip
\getenv abs_builddir PG_ABS_BUILDDIR
\set filename :abs_builddir '/results/decfloat.data'
COPY decfloat_tbl TO :'filename' (FORMAT binary);
CREATE TEMP TABLE decfloat_copy (LIKE decfloat_tbl);
COPY decfloat_copy FROM :'filename' (FORMAT binary);
SELECT count(*) AS mismatches
FROM (SELECT d16::text, d34::text, a16::text FROM decfloat_tbl
      EXCEPT ALL
      SELECT d16::text, d34::text, a16::text FROM decfloat_copy) AS s;

-- indexes
CREATE TEMP TABLE decfloat_idx AS
  SELECT g::decfloat(16) / 10 AS d16, g::decfloat / 7 AS d34
  FROM generate_series(1, 1000) g;
INSERT INTO decfloat_idx VALUES ('NaN', 'NaN'), ('1.000', '1.000');
CREATE INDEX ON decfloat_idx (d16);
CREATE INDEX ON decfloat_idx USING hash (d34);
ANALYZE decfloat_idx;
SET enable_seqscan = off;
EXPLAIN (COSTS OFF) SELECT * FROM decfloat_idx WHERE d16 = 1;
SELECT * FROM decfloat_idx WHERE d16 = 1 ORDER BY d16::text;
SELECT count(*) FROM decfloat_idx WHERE d16 > 99.95;
EXPLAIN (COSTS OFF) SELECT * FROM decfloat_idx WHERE d34 = 1;
SELECT * FROM decfloat_idx WHERE d34 = 1 ORDER BY d34::text;
RESET enable_seqscan;

-- information_schema
CREATE TEMP TABLE decfloat_info (a decfloat(16), b decfloat);
SELECT column_name, data_type, numeric_precision, numeric_precision_radix,
       numeric_scale
FROM information_schema.columns
WHERE table_name = 'decfloat_info' ORDER BY column_name;
