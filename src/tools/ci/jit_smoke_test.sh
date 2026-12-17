#!/bin/bash
#
# Check that the LLVM JIT provider works in an installation of the given
# build directory.
#
# If the JIT provider can't be loaded, postgres silently disables JIT, and
# all tests pass without using it.  So check explicitly that JIT is available
# and that JITed code works, including raising an error from a function
# called by JITed code (which needs unwinding through JITed frames with MSVC).
#
# Written for the Windows CI jobs (MSYS2 or Git for Windows bash), but works
# elsewhere too.
#
# src/tools/ci/jit_smoke_test.sh

set -eo pipefail

build=${1:?usage: $0 builddir}
smoke=$build/jit-smoke
rm -rf $smoke
meson install -C $build --quiet --no-rebuild --destdir "$PWD/$smoke/inst"
bindir=$(dirname "$(find $smoke/inst -name 'initdb.exe' -o -name initdb -type f | head -n 1)")
export PATH="$PWD/$bindir:$PATH"
find $smoke/inst -name 'llvmjit*'

initdb --no-instructions -A trust -U postgres -D $smoke/data > $smoke/initdb.log
trap 'pg_ctl -D $smoke/data -m immediate stop || true; cat $smoke/server.log' EXIT
pg_ctl -D $smoke/data -l $smoke/server.log -w \
  -o "-p 54329 -c listen_addresses=localhost -c jit=on -c jit_above_cost=0 -c jit_optimize_above_cost=0" start

# psql is a native Windows program, strip the \r of its CRLFs
q() {
  psql -X -h localhost -p 54329 -U postgres -At -v ON_ERROR_STOP=1 -c "$1" | tr -d '\r'
}

echo "::group::pg_jit_available()"
test "$(q 'SELECT pg_jit_available()')" = t
echo "::endgroup::"

echo "::group::expressions and deforming"
q "CREATE TABLE jit_t AS SELECT g AS a, g::text AS b, NULL::int AS c FROM generate_series(1, 10000) g"
q "EXPLAIN (ANALYZE, BUFFERS OFF) SELECT sum(a), count(b) FROM jit_t WHERE a % 3 = 0" | tee $smoke/explain.out
grep -q '^JIT:' $smoke/explain.out
test "$(q 'SELECT sum(a), count(b) FROM jit_t WHERE a % 3 = 0')" = "16668333|3333"
test "$(q 'SELECT sum(a * 1.5::float8) FROM jit_t WHERE a > 0.5::float8')" = "75007500"
echo "::endgroup::"

echo "::group::error raised below JITed code"
if q "SELECT sum(1 / (a - 5000)) FROM jit_t" 2> $smoke/error.out; then
  echo "expected division by zero error"; exit 1
fi
cat $smoke/error.out
grep -q 'division by zero' $smoke/error.out
# the backend must have survived the error, and the server too
test "$(q 'SELECT count(*) FROM jit_t WHERE c IS NULL')" = 10000
echo "::endgroup::"

