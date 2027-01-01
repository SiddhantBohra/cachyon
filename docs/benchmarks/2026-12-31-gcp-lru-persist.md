# GCP follow-up: `allkeys-lru` eviction overhead and NVMe persistence (`everysec`) (2026-12-31)

Two follow-up suites on `main` (`dcc8a17`, after PRs #33–#38 landed `mimalloc`,
seeded `XXH3`, 1-lookup `SET`, direct-write `GET`, growth-based snapshots,
`rustls` TLS/mTLS, and `maxmemory` eviction):

1. **Suite 1 (`allkeys-lru` overhead):** `cachyon-t16` (default `maxmemory 0`,
   `noeviction`) vs `cachyon-t16-lru` (`CONFIG SET maxmemory 46gb`,
   `CONFIG SET maxmemory-policy allkeys-lru`) across all 9 workloads, 3
   alternating rounds.
2. **Suite 2 (NVMe `everysec` persistence):** `cachyon-persist` (WAL +
   growth-based snapshots, `--appendfsync everysec`) vs `redis-aof` (Redis
   8.12.2, 8 I/O threads, AOF `everysec`) vs `valkey-aof` (Valkey 9.2.2, 8 I/O
   threads, AOF `everysec`) on a 375 GB Local NVMe SSD (`/mnt/nvme`), 3
   alternating rounds across write and mixed workloads.

## Machines

| | Server VM | Client VM |
|---|---|---|
| Provider, region | Google Cloud (`c2d-standard-16`), `us-central1-a`, compact placement (`COLLOCATED`) | same |
| CPU / RAM | AMD EPYC 7B13 (Milan), 16 vCPUs, 64 GB RAM | same |
| Local storage | 375 GB Local NVMe SSD (ext4, `/mnt/nvme`, wiped per server/round) | – |
| OS | Ubuntu 24.04 LTS, Linux `7.0.0-1022-gcp`, x86_64 | same |
| Network | GCP VPC with gVNIC (`PREMIUM` tier); ~0.06–0.09 ms median PING RTT | same |
| Software | `bench/gcp/server`: Cachyon (`dcc8a17`, Rust 1.96 LTO), Redis 8.12.2, Valkey 9.2.2, Debian 13; `--network=host -v /mnt/nvme:/mnt/nvme -e DATA_DIR=/mnt/nvme` | `bench/gcp/client`: `redis-benchmark` 8.12.2, `memtier_benchmark` 2.6.2, 16 threads, 400 connections (`25/thread`), `--network=host` |

## Method

- Same single-server-VM harness ([`control.py`](../../bench/gcp/server/control.py)
  and [`fair.py`](../../bench/gcp/client/fair.py)) as the main GCP run: 3
  alternating rounds (forward, reverse, forward), `DURATION=20s` per `memtier`
  workload, `RB_P1=2,000,000`, `RB_P64=40,000,000`.
- For Suite 2, each server's data directory under `/mnt/nvme/{cachyon,redis,valkey}`
  is deleted and recreated cleanly before every round start, and `FLUSHALL`
  runs between workloads.
- After every server in every round, 2,000 keys with known values are written
  and verified with `MGET`.
- Raw logs: [2026-12-31-gcp-lru.log](2026-12-31-gcp-lru.log) and
  [2026-12-31-gcp-persist.log](2026-12-31-gcp-persist.log).

---

## Suite 1: Default vs `maxmemory 46gb` + `allkeys-lru`

### Throughput, latency, and server CPU (median of 3 rounds)

| Workload | Default (`maxmemory 0`) | `allkeys-lru` (`46gb`) | Delta | Default p99 | LRU p99 | Server vCPU (def / LRU) |
|---|---:|---:|---:|---:|---:|---:|
| SET, unbatched, 64 B (`redis-benchmark`) | 380.2k ±2.3% | 362.8k ±0.1% | -4.6% | 1.90 ms | 1.88 ms | 7.6 / 7.4 |
| GET, unbatched, 64 B (`redis-benchmark`) | 399.3k ±0.0% | 399.5k ±2.6% | +0.1% | 2.07 ms | 2.02 ms | 7.3 / 7.4 |
| SET, batches of 64, 64 B (`redis-benchmark`) | 5,298.0k ±5.2% | 5,128.9k ±3.2% | -3.2% | 4.32 ms | 4.50 ms | 6.5 / 6.7 |
| GET, batches of 64, 64 B (`redis-benchmark`) | 5,678.6k ±4.9% | 5,130.8k ±7.5%* | -9.6%* | 4.33 ms | 4.64 ms | 6.5 / 6.2 |
| 1:10 SET:GET, unbatched, 64 B (`memtier`) | 462.5k ±0.5% | 464.6k ±0.4% | +0.5% | 3.58 ms | 3.58 ms | 9.8 / 9.8 |
| 1:10 SET:GET, batches of 16, 64 B (`memtier`) | 5,078.1k ±0.2% | 5,043.6k ±0.2% | -0.7% | 4.99 ms | 5.05 ms | 11.8 / 12.1 |
| 1:10 SET:GET, Gaussian hot keys (`memtier`) | 5,029.0k ±0.2% | 5,039.3k ±0.1% | +0.2% | 5.02 ms | 5.09 ms | 10.7 / 11.4 |
| 1:10 SET:GET, 1 KB values (`memtier`) | 2,175.4k ±0.2% | 2,166.6k ±0.3% | -0.4% | 5.86 ms | 6.08 ms | 11.6 / 11.6 |
| 1:10 SET:GET, 16 KB values (`memtier`) | 234.1k ±0.4% | 233.7k ±0.5% | -0.2% | 67.07 ms | 67.07 ms | 5.8 / 5.8 |

Reply check: 6 checks of 2,000 keys (12,000 total), 0 wrong values, 0 errors.

**Takeaways:**
- **Zero regression on default `main`:** Sustained 20 s `memtier` throughput
  matches the PR #33 post-optimization run (`5,078k` uniform, `5,029k` hot keys,
  `2,175k` 1 KB) after merging TLS/mTLS, `maxmemory` eviction, and growth-based
  snapshots.
- **< 1% `allkeys-lru` overhead on sustained workloads:** Across all five 20 s
  `memtier` workloads, enabling `maxmemory 46gb` + `allkeys-lru` stays within
  **-0.7% to +0.5%** throughput with essentially identical p99 latency and
  +0.3–0.65 server vCPU for relaxed atomic LRU timestamp updates on hot keys.
- *Quantization note on `rb-get-p64`:* Short `redis-benchmark` bursts finish
  in ~1.7–1.95 s and snap between discrete timing buckets (`5,679k / 5,122k /
  5,682k` default vs `5,131k / 5,893k / 5,126k` LRU across the 3 rounds).

---

## Suite 2: NVMe persistence (`--appendfsync everysec`)

Servers configured on `/mnt/nvme`:
- **Cachyon (`cachyon-persist`):** `cachyon --dir /mnt/nvme/cachyon --appendfsync everysec`
  (`TOKIO_WORKER_THREADS=16`, default `--snapshot-threshold 64m` with growth-based retrigger)
- **Redis (`redis-aof`):** `redis-server --save "" --appendonly yes --appendfsync everysec --io-threads 8 --dir /mnt/nvme/redis`
- **Valkey (`valkey-aof`):** `valkey-server --save "" --appendonly yes --appendfsync everysec --io-threads 8 --dir /mnt/nvme/valkey`

### Throughput (ops/sec, median of 3 rounds, ±half-range)

| Workload | Cachyon (`everysec`) | Redis 8.12 AOF (`everysec`, 8 I/O) | Valkey 9.2 AOF (`everysec`, 8 I/O) | Cachyon vs Redis / Valkey |
|---|---:|---:|---:|---:|
| SET, unbatched, 64 B (`redis-benchmark`) | **347.5k ±2.3%** | 307.3k ±5.6% | 266.4k ±8.1% | 1.13× / 1.30× |
| SET, batches of 64, 64 B (`redis-benchmark`) | **2,070.4k ±2.0%** | 767.8k ±0.7% | 725.7k ±0.9% | **2.70× / 2.85×** |
| 1:10 SET:GET, batches of 16, 64 B (`memtier`) | **4,531.7k ±1.2%** | 1,380.0k ±2.8% | 1,203.1k ±5.6% | **3.28× / 3.77×** |
| 1:1 SET:GET, batches of 16, 64 B (`memtier`) | **2,648.7k ±2.2%** | 889.5k ±1.0% | 782.1k ±4.1% | **2.98× / 3.39×** |

### Latency (ms, median of 3 rounds: p50 / p99 / p99.9)

| Workload | Cachyon (`everysec`) | Redis 8.12 AOF | Valkey 9.2 AOF |
|---|---:|---:|---:|
| SET, unbatched, 64 B (`redis-benchmark`) | **0.65 / 1.86** / – | 0.95 / 3.42 / – | 1.04 / 5.21 / – |
| SET, batches of 64, 64 B (`redis-benchmark`) | **2.67** / 379.4 / – | 29.42 / **144.8** / – | 25.18 / 281.9 / – |
| 1:10 SET:GET, batches of 16, 64 B (`memtier`) | **1.07 / 4.89 / 24.8** | 4.45 / 8.26 / 44.3 | 4.74 / 19.71 / 33.8 |
| 1:1 SET:GET, batches of 16, 64 B (`memtier`) | **1.45 / 4.22** / 307.2 | 6.30 / 31.23 / **70.7** | 5.66 / 69.12 / 97.8 |

### Server / Client CPU (vCPUs of 16, median)

| Workload | Cachyon (srv / cli) | Redis AOF (srv / cli) | Valkey AOF (srv / cli) |
|---|---:|---:|---:|
| SET, unbatched, 64 B | 9.7 / 11.7 | 7.0 / 10.9 | 7.4 / 8.9 |
| SET, batches of 64, 64 B | 5.0 / 5.0 | 2.0 / 0.6 | 6.9 / 0.5 |
| 1:10 SET:GET, batches of 16, 64 B | 12.8 / 12.5 | 3.7 / 4.8 | 8.0 / 4.1 |
| 1:1 SET:GET, batches of 16, 64 B | 9.6 / 8.0 | 3.4 / 3.5 | 7.3 / 3.0 |

Reply check: 9 checks of 2,000 keys (18,000 total), 0 wrong values, 0 errors.

**Takeaways:**
- **2.7×–3.8× higher persisted throughput:** On 1:10 mixed (`mt-1to10-p16`),
  Cachyon retains **89.2% of its no-persistence speed** (`4,532k` vs `5,078k`),
  staying **3.28×** ahead of Redis AOF (`1,380k`) and **3.77×** ahead of Valkey
  AOF (`1,203k`) with lower p50, p99, and p99.9 latency.
- **Heavy write workloads (50%–100% SET):** Cachyon sustains **2.65M ops/s** on
  1:1 SET:GET (**2.98×** Redis / **3.39×** Valkey, p99 **4.22 ms** vs 31.2 ms
  Redis / 69.1 ms Valkey) and **2.07M writes/s** on 100% batched SET
  (**2.70×** Redis / **2.85×** Valkey).
- **Compaction tail-latency caveat:** During sustained multi-million-write/sec
  storms (`rb-set-p64` and `mt-1to1-p16`), background snapshot compaction
  (default `--snapshot-threshold 64m`) causes brief write pauses visible at
  extreme tail percentiles (`rb-set-p64` p99 `379 ms`, `mt-1to1-p16` p99.9
  `307 ms`), even while median and 1:1 p99 latency stay 4×–16× lower than
  Redis/Valkey. Smoothing compaction pacing is the clearest next persistence
  improvement.
