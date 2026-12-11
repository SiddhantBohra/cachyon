#!/usr/bin/env bash
# Benchmark each server over the private network, one at a time.
#
# TARGETS: space-separated name=host pairs (port 6379). Results are printed as
# "RESULT,name,test,pipeline,run,rps,p50_ms,p99_ms" lines; "BENCH DONE" marks
# the end, after which the container idles so Railway does not restart it.
#
# Settings (environment variables): PIPES (batch depths, default "1 16"),
# N1 / NP (requests per run unbatched / batched), RUNS, CLIENTS (connections),
# CTHREADS (redis-benchmark threads). The 2026-12-11 run used CLIENTS=200
# PIPES="1 64" N1=1000000 NP=30000000 RUNS=3.
set -u
TARGETS=${TARGETS:-"cachyon=cachyon.railway.internal redis-1t=redis-1t.railway.internal redis-io4=redis-io4.railway.internal valkey-io4=valkey-io4.railway.internal dragonfly=dragonfly.railway.internal"}
RUNS=${RUNS:-5}
N1=${N1:-2000000}
NP=${NP:-20000000}
CTHREADS=${CTHREADS:-4}
CLIENTS=${CLIENTS:-50}

echo "client: $(nproc) CPUs visible, $(grep -c ^processor /proc/cpuinfo) in cpuinfo"
echo "client: $(grep -m1 'model name' /proc/cpuinfo)"
echo "client: kernel $(uname -r) $(uname -m)"
echo "client: $(grep -m1 'cpu MHz' /proc/cpuinfo | tr -s '\t ' ' ')"
echo "client: $(grep -m1 'cache size' /proc/cpuinfo | tr -s '\t ' ' ')"
echo "client: threads per core $(grep -m1 'siblings' /proc/cpuinfo | awk '{print $3}') siblings / $(grep -m1 'cpu cores' /proc/cpuinfo | awk '{print $4}') cores"
echo "client: $(grep -E '^(MemTotal|MemAvailable|SwapTotal)' /proc/meminfo | tr -s ' ' | tr '\n' ' ')"
echo "client: cgroup cpu.max=$(cat /sys/fs/cgroup/cpu.max 2>/dev/null || echo n/a) memory.max=$(cat /sys/fs/cgroup/memory.max 2>/dev/null || echo n/a)"
echo "client: cpu flags $(grep -m1 '^flags' /proc/cpuinfo | grep -o -w -E 'avx512f|avx2|sse4_2|aes|hypervisor' | tr '\n' ' ')"
echo "client: hypervisor $(cat /sys/class/dmi/id/sys_vendor 2>/dev/null) $(cat /sys/class/dmi/id/product_name 2>/dev/null)"
if [ "${INFO_ONLY:-0}" = 1 ]; then
  echo "BENCH DONE (info only)"
  exec sleep infinity
fi

for t in $TARGETS; do
  name=${t%%=*}; host=${t#*=}
  for _ in $(seq 300); do
    redis-cli -h "$host" PING >/dev/null 2>&1 && break
    sleep 2
  done
  if ! redis-cli -h "$host" PING >/dev/null 2>&1; then
    echo "SKIP,$name,unreachable"
    continue
  fi
  echo "server $name: $(redis-cli -h "$host" INFO server 2>/dev/null | grep -E '^(redis_version|dragonfly_version|valkey_version|server_name)' | tr -d '\r' | tr '\n' ' ')"
  # Round-trip time, for reading the unpipelined numbers.
  echo "rtt $name: $(redis-cli -h "$host" --latency -i 1 --raw 2>/dev/null & sleep 3; kill $! 2>/dev/null)"

  for P in ${PIPES:-1 16}; do
    N=$(( P == 1 ? N1 : NP ))
    for RUN in $(seq "$RUNS"); do
      redis-cli -h "$host" FLUSHALL >/dev/null
      redis-benchmark -h "$host" -t set,get -n "$N" -c "$CLIENTS" -P "$P" -d 64 -r 1000000 \
        --threads "$CTHREADS" --csv -q 2>/dev/null \
        | awk -F'","' -v name="$name" -v p="$P" -v run="$RUN" 'NR>1 {
            gsub(/"/, "", $1); gsub(/"/, "", $NF);
            printf "RESULT,%s,%s,%s,%s,%s,%s,%s\n", name, $1, p, run, $2, $5, $7 }'
    done
  done
done

echo "BENCH DONE"
exec sleep infinity
