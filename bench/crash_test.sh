#!/usr/bin/env bash
# Kill -9 the server mid-write and check that no acknowledged write is lost.
#
# Usage: bench/crash_test.sh FSYNC SECONDS   (FSYNC = everysec | always)
#
# Starts target/release/cachyon with persistence in a fresh directory and a
# 4 MB snapshot threshold (so crashes also land among snapshots), runs 4
# writer connections (bench/crash_writer.py) for SECONDS, kills the server
# with SIGKILL, restarts it on the same directory, and checks every
# acknowledged key's value and TTL (bench/crash_check.py). Exits non-zero on
# any loss.
set -u
FSYNC=$1; SECS=$2
HERE=$(cd "$(dirname "$0")" && pwd)
BIN=${BIN:-$HERE/../target/release/cachyon}
WORK=$(mktemp -d)
PORT=${PORT:-7100}

wait_up() {
  for _ in $(seq 100); do redis-cli -p "$PORT" PING >/dev/null 2>&1 && return 0; sleep 0.1; done
  return 1
}

"$BIN" --port "$PORT" --dir "$WORK/data" --appendfsync "$FSYNC" --snapshot-threshold 4m \
  >"$WORK/before.log" 2>&1 &
SERVER=$!
wait_up || { echo "server did not start"; cat "$WORK/before.log"; exit 1; }

python3 -I "$HERE/crash_writer.py" "$PORT" 4 >"$WORK/acked.json" &
WRITER=$!
sleep "$SECS"
kill -9 $SERVER
wait $SERVER 2>/dev/null
wait $WRITER
echo "acked per writer: $(cat "$WORK/acked.json")"
echo "snapshots before crash: $(grep -c 'snapshot written' "$WORK/before.log")"

"$BIN" --port "$PORT" --dir "$WORK/data" --appendfsync "$FSYNC" >"$WORK/after.log" 2>&1 &
SERVER=$!
wait_up || { echo "server did not restart"; cat "$WORK/after.log"; exit 1; }
python3 -I "$HERE/crash_check.py" "$PORT" "$(cat "$WORK/acked.json")"
RESULT=$?
kill $SERVER; wait $SERVER 2>/dev/null
rm -rf "$WORK"
exit $RESULT
