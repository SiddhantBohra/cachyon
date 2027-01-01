#!/usr/bin/env bash
# End-to-end reproducible fair benchmark runner on Google Compute Engine.
#
# Creates two colocated VMs (server + client) with gVNIC, builds the server and
# client Docker images in parallel, measures inter-VM bandwidth with iperf3,
# runs bench/gcp/client/fair.py (streaming output to OUT_LOG), and tears down
# all GCP resources on exit.
#
# Usage:
#   PROJECT=cachyon-bench ZONE=us-central1-a bash bench/gcp/run_gcp.sh
set -euo pipefail

ROOT="$(cd "$(dirname "$0")/../.." && pwd)"
PROJECT="${PROJECT:-cachyon-bench}"
ZONE="${ZONE:-us-central1-a}"
REGION="${ZONE%-*}"
MACHINE_TYPE="${MACHINE_TYPE:-c2d-standard-16}"
SERVER_VM="${SERVER_VM:-cachyon-bench-server}"
CLIENT_VM="${CLIENT_VM:-cachyon-bench-client}"
POLICY="${POLICY:-cachyon-bench-placement}"
ROUNDS="${ROUNDS:-3}"
DURATION="${DURATION:-20}"
DRIVER="${DRIVER:-/fair.py}"
SERVERS="${SERVERS:-}"
ONLY="${ONLY:-}"
SUMMARY_SCRIPT="${SUMMARY_SCRIPT:-$ROOT/bench/gcp/summarize.py}"
KEEP_VMS="${KEEP_VMS:-0}"
OUT_LOG="${OUT_LOG:-$ROOT/bench-out/$(date +%Y-%m-%d)-fair-gcp.log}"

mkdir -p "$(dirname "$OUT_LOG")"

cleanup() {
  if [[ "$KEEP_VMS" == "1" ]]; then
    echo "KEEP_VMS=1: leaving $SERVER_VM, $CLIENT_VM, and $POLICY running."
    return
  fi
  echo "Cleaning up GCP resources..."
  gcloud compute instances delete "$SERVER_VM" "$CLIENT_VM" \
    --project="$PROJECT" --zone="$ZONE" --quiet >/dev/null 2>&1 || true
  gcloud compute resource-policies delete "$POLICY" \
    --project="$PROJECT" --region="$REGION" --quiet >/dev/null 2>&1 || true
}
trap cleanup EXIT

echo "Creating compact placement policy $POLICY in $REGION..."
gcloud compute resource-policies create group-placement "$POLICY" \
  --project="$PROJECT" --region="$REGION" --collocation=COLLOCATED --quiet \
  >/dev/null 2>&1 || true

STARTUP='#!/bin/bash
set -e
export DEBIAN_FRONTEND=noninteractive
apt-get update -qq
apt-get install -y -qq docker.io iperf3
systemctl enable --now docker
touch /var/tmp/bench-ready
'

echo "Creating $SERVER_VM and $CLIENT_VM ($MACHINE_TYPE in $ZONE)..."
gcloud compute instances create "$SERVER_VM" "$CLIENT_VM" \
  --project="$PROJECT" --zone="$ZONE" \
  --machine-type="$MACHINE_TYPE" \
  --image-family=ubuntu-2404-lts-amd64 --image-project=ubuntu-os-cloud \
  --boot-disk-size=50GB --boot-disk-type=pd-balanced \
  --network-interface=network-tier=PREMIUM,nic-type=GVNIC,subnet=default \
  --resource-policies="$POLICY" \
  --maintenance-policy=TERMINATE \
  --metadata=startup-script="$STARTUP" \
  --quiet

SERVER_IP="$(gcloud compute instances describe "$SERVER_VM" \
  --project="$PROJECT" --zone="$ZONE" \
  --format='get(networkInterfaces[0].networkIP)')"
echo "Server internal IP: $SERVER_IP"

wait_ready() {
  local vm="$1"
  echo "Waiting for Docker on $vm..."
  for _ in $(seq 1 60); do
    if gcloud compute ssh "$vm" --project="$PROJECT" --zone="$ZONE" \
         --command="test -f /var/tmp/bench-ready" --quiet >/dev/null 2>&1; then
      return 0
    fi
    sleep 5
  done
  echo "Timed out waiting for $vm" >&2
  return 1
}

wait_ready "$SERVER_VM" &
PID_S=$!
wait_ready "$CLIENT_VM" &
PID_C=$!
wait "$PID_S" "$PID_C"

echo "Uploading workspace to $SERVER_VM and client harness to $CLIENT_VM..."
TARBALL="$(mktemp /tmp/cachyon-src-XXXXXX.tgz)"
tar -C "$ROOT" --exclude=target --exclude=bench-out --exclude=.git --exclude=.claude --exclude=tests/ecosystem/node_modules --exclude=tests/ecosystem/.venv -czf "$TARBALL" .
gcloud compute scp "$TARBALL" "$SERVER_VM:/tmp/cachyon-src.tgz" --project="$PROJECT" --zone="$ZONE" --quiet &
PID_S=$!
gcloud compute scp --recurse "$ROOT/bench/gcp/client" "$CLIENT_VM:/tmp/bench-client" --project="$PROJECT" --zone="$ZONE" --quiet &
PID_C=$!
wait "$PID_S" "$PID_C"
rm -f "$TARBALL"

echo "Building server and client Docker images in parallel..."
gcloud compute ssh "$SERVER_VM" --project="$PROJECT" --zone="$ZONE" --quiet --command="
  rm -rf /tmp/src && mkdir -p /tmp/src && tar -xzf /tmp/cachyon-src.tgz -C /tmp/src
  sudo docker build -t cachyon-bench-server -f /tmp/src/bench/gcp/server/Dockerfile /tmp/src
" &
PID_S=$!
gcloud compute ssh "$CLIENT_VM" --project="$PROJECT" --zone="$ZONE" --quiet --command="
  sudo docker build -t cachyon-bench-client /tmp/bench-client
" &
PID_C=$!
wait "$PID_S" "$PID_C"

echo "Measuring inter-VM bandwidth with iperf3..."
gcloud compute ssh "$SERVER_VM" --project="$PROJECT" --zone="$ZONE" --quiet --command="
  nohup iperf3 -s -1 >/dev/null 2>&1 </dev/null &
  sleep 1
"
IPERF_JSON="$(gcloud compute ssh "$CLIENT_VM" --project="$PROJECT" --zone="$ZONE" --quiet --command="
  iperf3 -c $SERVER_IP -P 8 -t 5 -J
")"
python3 - "$IPERF_JSON" "$MACHINE_TYPE" "$ZONE" <<'PY' | tee "$OUT_LOG"
import json, sys
d = json.loads(sys.argv[1])
bps = d["end"]["sum_received"]["bits_per_second"]
print("NETWORK " + json.dumps({
    "machine_type": sys.argv[2],
    "zone": sys.argv[3],
    "iperf3_gbps": round(bps / 1e9, 2),
}, sort_keys=True), flush=True)
PY

echo "Starting server control daemon on $SERVER_VM..."
gcloud compute ssh "$SERVER_VM" --project="$PROJECT" --zone="$ZONE" --quiet --command="
  sudo docker rm -f bench-server >/dev/null 2>&1 || true
  sudo docker run -d --name bench-server --network=host \
    --security-opt seccomp=unconfined \
    --ulimit memlock=-1 --ulimit nofile=1048576:1048576 \
    cachyon-bench-server
"

echo "Running benchmark suite ($DRIVER, ROUNDS=$ROUNDS, DURATION=${DURATION}s) -> $OUT_LOG"
gcloud compute ssh "$CLIENT_VM" --project="$PROJECT" --zone="$ZONE" --quiet --command="
  sudo docker run --rm --name bench-client --network=host \
    --ulimit nofile=1048576:1048576 \
    -e SERVER_HOST=$SERVER_IP \
    -e ROUNDS=$ROUNDS \
    -e DURATION=$DURATION \
    ${RB_P1:+-e RB_P1='$RB_P1'} \
    ${RB_P64:+-e RB_P64='$RB_P64'} \
    ${CLIENT_THREADS:+-e CLIENT_THREADS='$CLIENT_THREADS'} \
    ${CONNS_PER_THREAD:+-e CONNS_PER_THREAD='$CONNS_PER_THREAD'} \
    ${SERVERS:+-e SERVERS='$SERVERS'} \
    ${ONLY:+-e ONLY='$ONLY'} \
    cachyon-bench-client python3 -u $DRIVER
" | tee -a "$OUT_LOG"

echo "Summary:"
python3 "$SUMMARY_SCRIPT" "$OUT_LOG"
