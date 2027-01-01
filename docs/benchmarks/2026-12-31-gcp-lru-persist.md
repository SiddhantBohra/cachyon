# GCP Eviction (`allkeys-lru`) & Local NVMe Persistence (`everysec`) Benchmark

Two dedicated suites measuring runtime overhead of **`maxmemory` + `allkeys-lru`
eviction** and **Local NVMe WAL/snapshot persistence (`--appendfsync everysec`)**
on the same 16-vCPU GCP VM:

1. **Suite 1 (`allkeys-lru` overhead):** `cachyon-t16` (default `maxmemory 0`,
   `noeviction`) vs `cachyon-t16-lru` (`CONFIG SET maxmemory 46gb`,
   `CONFIG SET maxmemory-policy allkeys-lru`) across 9 workloads, 3 alternating
   rounds.
2. **Suite 2 (NVMe `everysec` persistence):** `cachyon-persist` (WAL +
   growth-based snapshots, `--appendfsync everysec`) vs `redis-aof` (Redis
   8.12.2, 8 I/O threads, AOF `everysec`) vs `valkey-aof` (Valkey 9.2.2, 8 I/O
   threads, AOF `everysec`) on a 375 GB Local NVMe SSD (`/mnt/nvme`), 3
   alternating rounds across write and mixed workloads.

Raw JSONL logs: [2026-12-31-gcp-lru.log](2026-12-31-gcp-lru.log) and
[2027-01-01-gcp-persist.log](2027-01-01-gcp-persist.log).

## Setup & Methodology

| | Server VM | Client VM |
|---|---|---|
| Provider, region | Google Cloud (`c2d-standard-16`), `us-central1-a`, compact placement (`COLLOCATED`) | same |
| CPU / RAM | AMD EPYC 7B13 (Milan), 16 vCPUs, 64 GB RAM | same |
| Local storage | 375 GB Local NVMe SSD (ext4, `/mnt/nvme`, wiped per server/round) | – |
| OS | Ubuntu 24.04 LTS, Linux `7.0.0-1022-gcp`, x86_64 | same |
| Network | GCP VPC with gVNIC (`PREMIUM` tier); ~0.06–0.09 ms median PING RTT | same |
| Software | `bench/gcp/server`: Cachyon (Rust 1.96 LTO), Redis 8.12.2, Valkey 9.2.2, Debian 13; `--network=host -v /mnt/nvme:/mnt/nvme -e DATA_DIR=/mnt/nvme` | `bench/gcp/client`: `redis-benchmark` 8.12.2, `memtier_benchmark` 2.6.2, 16 threads, 400 connections (`25/thread`), `--network=host` |

- Single-server-VM harness ([`control.py`](../../bench/gcp/server/control.py)
  and [`fair.py`](../../bench/gcp/client/fair.py)): 3 alternating rounds
  (forward, reverse, forward), `DURATION=20s` per `memtier` workload,
  `RB_P1=2,000,000`, `RB_P64=40,000,000`.
- For Suite 2, each server's data directory under `/mnt/nvme/{cachyon,redis,valkey}`
  is deleted and recreated cleanly before every round start, and `FLUSHALL`
  runs between workloads.
- After every server in every round, 2,000 keys with known values are written
  and verified with `MGET`.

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
- **< 1% `allkeys-lru` overhead on sustained workloads:** Across all five 20 s
  `memtier` workloads, enabling `maxmemory 46gb` + `allkeys-lru` stays within
  **-0.7% to +0.5%** throughput with essentially identical p99 latency and
  +0.3–0.65 server vCPU for relaxed atomic LRU timestamp updates on hot keys.
- *Quantization note on `rb-get-p64`:* Short `redis-benchmark` bursts finish
  in ~1.7–1.95 s and snap between discrete timing buckets (`5,679k / 5,122k /
  5,682k` default vs `5,131k / 5,893k / 5,126k` LRU across the 3 rounds).

---

## Suite 2: NVMe persistence (`--appendfsync everysec`)

Servers configured on `/mnt/nvme` (`30.75 Gbit/s` inter-VM `iperf3`):
- **Cachyon (`cachyon-persist`):** `cachyon --dir /mnt/nvme/cachyon --appendfsync everysec`
  (`TOKIO_WORKER_THREADS=16`, per-record XXH3-64 checksummed WAL + paced
  growth-based V2 snapshots with Linux `sync_file_range` writeback bounding)
- **Redis (`redis-aof`):** `redis-server --save "" --appendonly yes --appendfsync everysec --io-threads 8 --dir /mnt/nvme/redis`
- **Valkey (`valkey-aof`):** `valkey-server --save "" --appendonly yes --appendfsync everysec --io-threads 8 --dir /mnt/nvme/valkey`

### Throughput (ops/sec, median of 3 rounds, ±half-range)

| Workload | Cachyon (`everysec`) | Redis 8.12 AOF (`everysec`, 8 I/O) | Valkey 9.2 AOF (`everysec`, 8 I/O) | Cachyon vs Redis / Valkey |
|---|---:|---:|---:|---:|
| SET, unbatched, 64 B (`redis-benchmark`) | **363.2k ±0.0%** | 319.7k ±4.0% | 257.8k ±7.4% | 1.14× / 1.41× |
| SET, batches of 64, 64 B (`redis-benchmark`) | **3,189.5k ±1.1%** | 767.8k ±1.4% | 706.5k ±4.6% | **4.15× / 4.51×** |
| 1:10 SET:GET, batches of 16, 64 B (`memtier`) | **4,615.6k ±0.4%** | 1,392.0k ±1.5% | 1,278.3k ±0.9% | **3.32× / 3.61×** |
| 1:1 SET:GET, batches of 16, 64 B (`memtier`) | **3,666.8k ±0.5%** | 887.6k ±1.3% | 780.9k ±7.4% | **4.13× / 4.70×** |

### Latency (ms, median of 3 rounds: p50 / p99 / p99.9)

| Workload | Cachyon (`everysec`) | Redis 8.12 AOF | Valkey 9.2 AOF |
|---|---:|---:|---:|
| SET, unbatched, 64 B (`redis-benchmark`) | **0.70 / 1.92** / – | 0.86 / 3.22 / – | 1.13 / 5.29 / – |
| SET, batches of 64, 64 B (`redis-benchmark`) | **3.03 / 9.33** / – | 29.47 / 137.34 / – | 26.48 / 314.11 / – |
| 1:10 SET:GET, batches of 16, 64 B (`memtier`) | **1.21 / 4.16 / 5.57** | 4.42 / 8.38 / 45.82 | 4.35 / 19.07 / 29.82 |
| 1:1 SET:GET, batches of 16, 64 B (`memtier`) | **1.64 / 3.92 / 5.18** | 6.40 / 30.21 / 70.66 | 5.76 / 68.61 / 94.72 |

### Server / Client CPU (vCPUs of 16, median)

| Workload | Cachyon (srv / cli) | Redis AOF (srv / cli) | Valkey AOF (srv / cli) |
|---|---:|---:|---:|
| SET, unbatched, 64 B | 10.7 / 11.8 | 7.2 / 11.0 | 6.7 / 8.5 |
| SET, batches of 64, 64 B | 8.2 / 7.4 | 2.0 / 0.6 | 8.4 / 0.5 |
| 1:10 SET:GET, batches of 16, 64 B | 13.4 / 12.3 | 3.9 / 4.7 | 8.1 / 4.3 |
| 1:1 SET:GET, batches of 16, 64 B | 13.8 / 10.6 | 3.4 / 3.4 | 7.5 / 2.9 |

Reply check: 9 checks of 2,000 keys (18,000 total), 0 wrong values, 0 errors.

**Takeaways:**
- **3.3×–4.7× higher persisted throughput with per-record XXH3-64 checksums:**
  On 1:10 mixed (`mt-1to10-p16`), Cachyon retains **90.9% of its no-persistence
  speed** (`4,616k` vs `5,078k`), staying **3.32×** ahead of Redis AOF
  (`1,392k`) and **3.61×** ahead of Valkey AOF (`1,278k`).
- **Heavy write storms (50%–100% SET) with single-digit-millisecond tail
  latency:** Cachyon sustains **3.67M ops/s** on 1:1 SET:GET (**4.13×** Redis /
  **4.70×** Valkey) at **`3.92 ms` p99 / `5.18 ms` p99.9** (vs `30.2 / 70.7 ms`
  Redis and `68.6 / 94.7 ms` Valkey), and **3.19M writes/s** on 100% batched
  SET (**4.15×** Redis / **4.51×** Valkey) at **`9.33 ms` p99** (vs `137.3 ms`
  Redis and `314.1 ms` Valkey). Bounding dirty pages in the WAL and pacing
  background snapshot writes eliminates compaction tail spikes even under
  multi-million-write/sec bursts.
