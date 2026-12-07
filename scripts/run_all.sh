#!/usr/bin/env bash
# Everything end to end on one Linux box (developed on WSL2 Ubuntu 24.04):
#   build + unit tests -> REST catalog -> reference tables -> interop -> SQL check -> benchmarks -> chaos
#
#   scripts/run_all.sh [results dir]
# Needs: a Python env with requirements.txt installed (python on PATH), Java 17+ and the REST jar
# (scripts/fetch_rest_jar.sh), cmake, g++, zlib.
set -euo pipefail
ROOT=$(cd "$(dirname "$0")/.." && pwd)
OUT=${1:-$ROOT/results}
BUILD=${BUILD:-$HOME/lc-build}
WORK=${WORK:-$HOME/lc-run}
PORT=${PORT:-8181}
QUICK=${QUICK:-0}           # 1 = smaller tables / fewer trials (CI)
S=$ROOT/scripts
CAT=http://localhost:$PORT

mkdir -p "$OUT/raw"
rm -rf "$WORK" && mkdir -p "$WORK"

cmake -S "$ROOT" -B "$BUILD" -DPYARROW_DIR="$(python -c 'import pyarrow;print(pyarrow.__path__[0])')" > /dev/null
cmake --build "$BUILD" -j"$(nproc)" 2>&1 | grep -E "error|warning" || true
"$BUILD/lake_tests" | tee "$OUT/raw/unit.log"

"$S/rest_catalog.sh" "$WORK/wh" "$PORT" > "$WORK/rest.log" 2>&1 &
REST=$!
trap 'kill $REST 2>/dev/null || true' EXIT
for _ in $(seq 60); do curl -sf "$CAT/v1/config" > /dev/null && break; sleep 1; done
curl -sf "$CAT/v1/config" > /dev/null || { cat "$WORK/rest.log"; exit 1; }

cd "$WORK"
if [ "$QUICK" = 1 ]; then BIG=200000; LOGC=250; TRIALS=1; REPS=3; else BIG=2000000; LOGC=1000; TRIALS=3; REPS=5; fi
python "$S/make_tables.py" --catalog "$CAT" --delta-root "$WORK/delta" --big-rows $BIG --log-commits $LOGC --out tables.json \
  > "$OUT/raw/make_tables.log"
PYTHONPATH="$S" python "$S/interop.py" --lakecat "$BUILD/lakecat" --tables tables.json --catalog "$CAT" --out "$OUT/interop.md" \
  2>&1 | tee "$OUT/raw/interop.log"
python "$S/sql_check.py" --lakesql "$BUILD/lakesql" --tables tables.json --reps $REPS --out "$OUT/sql.md" 2>&1 | tee "$OUT/raw/sql.log"
python "$S/bench_prune.py" --lakecat "$BUILD/lakecat" --wh "$WORK/wh" --rows $BIG --reps $REPS --out "$OUT/pruning.md" \
  2>&1 | tee "$OUT/raw/pruning.log"
python "$S/bench_delta.py" --lakecat "$BUILD/lakecat" --table "$WORK/delta/log1000" \
  --versions "$([ "$QUICK" = 1 ] && echo 50,99,100,199,249 || echo 50,99,100,150,199,500,950,999)" \
  --out "$OUT/delta_replay.md" 2>&1 | tee "$OUT/raw/delta_replay.log"
python "$S/chaos_matrix.py" --lakecat "$BUILD/lakecat" --catalog "$CAT" --trials $TRIALS --out "$OUT/commits.md" \
  2>&1 | tee "$OUT/raw/commits.log"
echo "ALL DONE -> $OUT"
