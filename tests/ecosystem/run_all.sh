#!/usr/bin/env bash
set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
REPO_ROOT="$(cd "$SCRIPT_DIR/../.." && pwd)"

echo "=== Cachyon Ecosystem E2E Compatibility Matrix ==="
echo "Repo root: $REPO_ROOT"

# 1. Build cachyon release binary (or reuse prebuilt CACHYON_BIN if provided)
if [[ -n "${CACHYON_BIN:-}" ]]; then
  echo "[1/5] Using prebuilt CACHYON_BIN=$CACHYON_BIN"
else
  echo "[1/5] Building cachyon (--release --locked --bin cachyon)..."
  cargo build --release --locked --bin cachyon --manifest-path "$REPO_ROOT/Cargo.toml"
  CACHYON_BIN="$REPO_ROOT/target/release/cachyon"
fi
if [[ ! -x "$CACHYON_BIN" ]]; then
  echo "ERROR: expected executable binary at $CACHYON_BIN" >&2
  exit 1
fi

# 2. Ensure Node.js & Python dependencies are installed
if [[ ! -d "$SCRIPT_DIR/node_modules/bullmq" || ! -d "$SCRIPT_DIR/node_modules/ioredis" ]]; then
  echo "Installing Node.js ecosystem dependencies..."
  npm --prefix "$SCRIPT_DIR" install --no-audit --no-fund
fi

PYTHON_BIN="$SCRIPT_DIR/.venv/bin/python"
if [[ ! -x "$PYTHON_BIN" ]]; then
  echo "Creating Python virtualenv and installing dependencies..."
  python3 -m venv "$SCRIPT_DIR/.venv"
  "$SCRIPT_DIR/.venv/bin/pip" install --quiet -r "$SCRIPT_DIR/requirements.txt"
fi

# 3. Allocate ephemeral temp directory and cleanup trap
TMP_DIR="$(mktemp -d "${TMPDIR:-/tmp}/cachyon-eco-XXXXXX")"
PIDS=()

cleanup() {
  local rc=$?
  set +e
  if (( ${#PIDS[@]} > 0 )); then
    for pid in "${PIDS[@]}"; do
      if kill -0 "$pid" 2>/dev/null; then
        kill -TERM "$pid" 2>/dev/null || true
      fi
    done
    for _ in $(seq 1 30); do
      local alive=0
      for pid in "${PIDS[@]}"; do
        if kill -0 "$pid" 2>/dev/null; then
          alive=1
          break
        fi
      done
      if (( alive == 0 )); then
        break
      fi
      sleep 0.1
    done
    for pid in "${PIDS[@]}"; do
      if kill -0 "$pid" 2>/dev/null; then
        kill -KILL "$pid" 2>/dev/null || true
        wait "$pid" 2>/dev/null || true
      fi
    done
  fi
  if [[ -d "$TMP_DIR" ]]; then
    rm -rf "$TMP_DIR"
  fi
  exit "$rc"
}
trap cleanup EXIT INT TERM

# Allocate 14 distinct ephemeral TCP ports:
#   [0] standalone
#   [1] kv-cache standalone (64mb allkeys-lru)
#   [2..7] 6 cluster client ports (3 primaries + 3 replicas)
#   [8..13] 6 cluster bus ports
PORTS=()
while IFS= read -r port_line; do
  PORTS+=("$port_line")
done < <(python3 - <<'PY'
import socket
socks = []
ports = []
for _ in range(14):
    s = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
    s.bind(("127.0.0.1", 0))
    ports.append(s.getsockname()[1])
    socks.append(s)
for s in socks:
    s.close()
assert len(set(ports)) == 14
for p in ports:
    print(p)
PY
)
if (( ${#PORTS[@]} != 14 )); then
  echo "ERROR: expected 14 ephemeral ports, got ${#PORTS[@]}" >&2
  exit 1
fi

STANDALONE_PORT="${PORTS[0]}"
KV_PORT="${PORTS[1]}"
CLUSTER_PORTS=("${PORTS[@]:2:6}")
CLUSTER_BUS_PORTS=("${PORTS[@]:8:6}")
CLUSTER_PORTS_CSV="$(IFS=,; echo "${CLUSTER_PORTS[*]}")"

wait_ping() {
  local port="$1"
  local label="$2"
  for _ in $(seq 1 100); do
    if python3 - "$port" <<'PY' >/dev/null 2>&1
import socket, sys
port = int(sys.argv[1])
with socket.create_connection(("127.0.0.1", port), timeout=1.0) as s:
    s.sendall(b"*1\r\n$4\r\nPING\r\n")
    data = s.recv(64)
    assert data.startswith(b"+PONG"), data
PY
    then
      return 0
    fi
    sleep 0.1
  done
  echo "ERROR: $label on port $port did not respond to PING in time" >&2
  return 1
}

# 4. Launch ephemeral Cachyon servers
echo "[2/5] Launching ephemeral Cachyon servers (standalone=$STANDALONE_PORT, kv=$KV_PORT, cluster=${CLUSTER_PORTS[*]})..."

"$CACHYON_BIN" \
  --bind 127.0.0.1 \
  --port "$STANDALONE_PORT" \
  --shards 16 \
  >"$TMP_DIR/standalone.log" 2>&1 &
PIDS+=($!)

"$CACHYON_BIN" \
  --bind 127.0.0.1 \
  --port "$KV_PORT" \
  --shards 16 \
  --maxmemory 64mb \
  --maxmemory-policy allkeys-lru \
  >"$TMP_DIR/kv.log" 2>&1 &
PIDS+=($!)

for i in 0 1 2 3 4 5; do
  NODE_DIR="$TMP_DIR/cluster-node-$i"
  mkdir -p "$NODE_DIR"
  CPORT="${CLUSTER_PORTS[$i]}"
  BPORT="${CLUSTER_BUS_PORTS[$i]}"
  "$CACHYON_BIN" \
    --bind 127.0.0.1 \
    --port "$CPORT" \
    --shards 4 \
    --cluster-enabled yes \
    --cluster-config-file "$NODE_DIR/nodes.conf" \
    --cluster-node-timeout 2000 \
    --cluster-port "$BPORT" \
    --cluster-announce-ip 127.0.0.1 \
    --cluster-announce-port "$CPORT" \
    --cluster-announce-bus-port "$BPORT" \
    >"$TMP_DIR/cluster-$i.log" 2>&1 &
  PIDS+=($!)
done

wait_ping "$STANDALONE_PORT" "standalone"
wait_ping "$KV_PORT" "kv-cache"
for i in 0 1 2 3 4 5; do
  wait_ping "${CLUSTER_PORTS[$i]}" "cluster-node-$i"
done

CLUSTER_SPECS=()
for i in 0 1 2 3 4 5; do
  CLUSTER_SPECS+=("${CLUSTER_PORTS[$i]}:${CLUSTER_BUS_PORTS[$i]}")
done
"$PYTHON_BIN" "$SCRIPT_DIR/bootstrap_cluster.py" "${CLUSTER_SPECS[@]}"

export CACHYON_STANDALONE_PORT="$STANDALONE_PORT"
export CACHYON_KV_PORT="$KV_PORT"
export CACHYON_CLUSTER_PORTS="$CLUSTER_PORTS_CSV"

# 5. Run unmodified SDK & framework suites
echo "[3/5] Running ioredis (Standalone + Cluster + live slot migration)..."
node "$SCRIPT_DIR/node/test_ioredis.mjs"

echo "[4/5] Running BullMQ (Queue + Worker + QueueEvents + FlowProducer)..."
node "$SCRIPT_DIR/node/test_bullmq.mjs"

echo "[5/5] Running redis-py (RESP2/RESP3 + CLIENT TRACKING + RedisCluster + RedisJSON) & Celery + LMCache..."
"$PYTHON_BIN" "$SCRIPT_DIR/python/test_redis_py.py"
"$PYTHON_BIN" "$SCRIPT_DIR/python/test_celery_and_lmcache.py"

echo ""
echo "=== ALL ECOSYSTEM E2E SUITES PASSED ==="
