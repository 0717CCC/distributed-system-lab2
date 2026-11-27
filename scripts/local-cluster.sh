#!/usr/bin/env bash
# Run the distributed MapReduce on one machine: one coordinator, N workers
# (separate data directories, so nothing is shared through files) and the
# user. Afterwards, compare the result with mrsequential.
#
#   WORKERS=3 SPECULATE=1 SLOW=20 APP=wc bash scripts/local-cluster.sh
#     WORKERS    number of workers (default 2)
#     SPECULATE  1 = coordinator runs with -speculate
#     SLOW       slowdown factor of the LAST worker (default: none)
#     APP        wc or indexer (default wc)
#     NREDUCE    number of reduce tasks (default 10)
# Logs and data stay in the printed run directory.
set -uo pipefail
ROOT="$(cd "$(dirname "$0")/.." && pwd)"
BIN="$ROOT/bin"
WORKERS="${WORKERS:-2}"; APP="${APP:-wc}"; NREDUCE="${NREDUCE:-10}"
[ -x "$BIN/mrdist-coordinator" ] || bash "$ROOT/scripts/build.sh"

RUN="$(mktemp -d /tmp/mrdist-run.XXXX)"
cp "$ROOT"/src/main/pg-*.txt "$RUN/"
cd "$RUN"
echo "run directory: $RUN"

COORD_FLAGS=(-listen :9000 -data coord-data -fresh)
[ "${SPECULATE:-0}" = 1 ] && COORD_FLAGS+=(-speculate)
"$BIN/mrdist-coordinator" "${COORD_FLAGS[@]}" > coord.log 2>&1 &
COORD=$!
trap 'kill $COORD 2>/dev/null' EXIT
sleep 1

for i in $(seq 1 "$WORKERS"); do
  EXTRA=()
  if [ "$i" = "$WORKERS" ] && [ -n "${SLOW:-}" ]; then EXTRA=(-slowdown "$SLOW"); fi
  "$BIN/mrdist-worker" -coord 127.0.0.1:9000 -listen ":$((9100 + i))" -data "w$i-data" \
      -plugin "$BIN/$APP.so" "${EXTRA[@]}" > "w$i.log" 2>&1 &
done
sleep 1

"$BIN/mrdist-user" -coord 127.0.0.1:9000 run -nreduce "$NREDUCE" -out results pg-*.txt | tee user.log

# Reference output from the sequential implementation.
"$BIN/mrsequential" "$BIN/$APP.so" pg-*.txt > /dev/null 2>&1
sort mr-out-0 > correct.txt && rm -f mr-out-0
sort results/mr-out-* | grep . > all.txt
if cmp -s all.txt correct.txt; then echo "*** output matches mrsequential"; else echo "*** OUTPUT DIFFERS"; fi

echo "--- re-executed or speculative attempts (empty if none):"
grep "attempt=" coord.log | grep -v "attempt=1" || true
