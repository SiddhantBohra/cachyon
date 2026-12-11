#!/usr/bin/env bash
# Benchmark one server with redis-benchmark and append CSV results.
#
# Usage: bench/compare.sh NAME PORT -- server command...
#
# Starts the server, runs SET and GET at pipeline depths $PIPES (default
# "1 16"), 3 runs each with FLUSHALL in between, then stops the server.
# Appends "name,test,pipeline,run,rps,p50_ms,p99_ms" to $OUT
# (default bench-out/results.csv); the server's output goes to
# bench-out/NAME.server.log.
#
# Knobs: CTHREADS (redis-benchmark --threads, default 4), N1 / N16
# (requests per run at pipeline 1 / deeper, default 3M / 20M). Keep runs
# 10 s or longer: with --threads, redis-benchmark measures time in steps of
# about 0.25 s.
set -u
NAME=$1; PORT=$2; shift 3
OUTDIR=${OUTDIR:-bench-out}
mkdir -p "$OUTDIR"
OUT=${OUT:-$OUTDIR/results.csv}
LOG=$OUTDIR/$NAME.server.log

"$@" >"$LOG" 2>&1 &
SERVER=$!
trap 'kill $SERVER 2>/dev/null; wait $SERVER 2>/dev/null' EXIT

for _ in $(seq 50); do
  redis-cli -p "$PORT" PING >/dev/null 2>&1 && break
  sleep 0.1
done
redis-cli -p "$PORT" PING >/dev/null || { echo "$NAME did not start"; cat "$LOG"; exit 1; }

for P in ${PIPES:-1 16}; do
  N=$(( P == 1 ? ${N1:-3000000} : ${N16:-20000000} ))
  for RUN in 1 2 3; do
    redis-cli -p "$PORT" FLUSHALL >/dev/null
    redis-benchmark -p "$PORT" -t set,get -n "$N" -c 50 -P "$P" -d 64 -r 1000000 \
      --threads "${CTHREADS:-4}" --csv -q 2>/dev/null \
      | awk -F'","' -v name="$NAME" -v p="$P" -v run="$RUN" 'NR>1 {
          gsub(/"/, "", $1); gsub(/"/, "", $NF);
          printf "%s,%s,%s,%s,%s,%s,%s\n", name, $1, p, run, $2, $5, $7 }' \
      | tee -a "$OUT"
  done
done
