# Benchmarks

Every result here comes with the machines it ran on and the method. Any
claim of beating another server has to be reproducible from these pages and
the scripts in [`bench/`](../../bench).

| Date | Where | What | Report |
|---|---|---|---|
| 2026-12-31 | GCP: **one server VM** + one client VM, 16 vCPU each (`c2d-standard-16`, 31 Gbit/s, `io_uring`) | **Main result.** Cachyon vs Redis 8.12, Valkey 9.2, Dragonfly (`io_uring`); `redis-benchmark` and `memtier`; 9 workloads × 3 rounds; Cachyon 1–16 thread sweep | [fair-gcp](2026-12-31-fair-gcp.md) ([raw log](2026-12-31-fair-gcp.log)) |
| 2026-12-31 | Same GCP pair + 375 GB Local NVMe SSD (`/mnt/nvme`) | **Post-merge (`dcc8a17`) follow-up.** `allkeys-lru` (`maxmemory 46gb`) overhead vs default, plus `everysec` NVMe persistence (`cachyon-persist` vs `redis-aof` vs `valkey-aof`, 3 rounds) | [gcp-lru-persist](2026-12-31-gcp-lru-persist.md) ([LRU log](2026-12-31-gcp-lru.log), [persist log](2026-12-31-gcp-persist.log)) |

## Headline results

### GCP fair run (2026-12-31, baseline `caef708`)

Every server ran on the same dedicated 16 vCPU VM (`c2d-standard-16`), one at
a time; colocated 16 vCPU client VM (30.9 Gbit/s measured via `iperf3`, ~0.07 ms
RTT); median of 3 rounds in alternating order. Thousands of operations per
second:

| Workload | Cachyon 16 thr | Cachyon 8 thr | Redis 1 thr | Redis 8 I/O thr | Valkey 8 I/O thr | Dragonfly 16 thr (`io_uring`) |
|---|---:|---:|---:|---:|---:|---:|
| SET, batches of 64 (`redis-benchmark`) | **5,677** | 5,127 | 1,140 | 1,342 | 1,377 | 3,195 |
| GET, batches of 64 (`redis-benchmark`) | **5,481** | 5,127 | 1,438 | 1,582 | 1,996 | 3,631 |
| 1:10 SET:GET, batches of 16 (`memtier`) | **4,941** | 4,443 | 877 | 1,589 | 1,571 | 2,794 |
| Same, Gaussian hot keys (`memtier`) | **5,037** | – | 913 | 1,648 | 1,543 | 2,904 |
| 1:10 SET:GET, 1 KB values (`memtier`) | **2,129** | – | 502 | 1,126 | 1,105 | 1,443 |
| 1:10 SET:GET, 16 KB values (`memtier`) | 243 | – | 114 | **262** | 252 | 251 |
| SET, unbatched (`redis-benchmark`) | **380** | – | 113 | 347 | 308 | 363 |
| GET, unbatched (`redis-benchmark`) | **420** | – | 118 | 363 | 399 | **420** |
| 1:10 SET:GET, unbatched (`memtier`) | **466** | – | 98 | 390 | 407 | 445 |

- Cachyon leads **8 of 9 throughput workloads**, beating Dragonfly (with native
  `io_uring` active), Valkey 9.2, and Redis 8.12 while using 2–4 fewer server
  vCPUs than Dragonfly.
- Even at **8 threads (`cachyon-t8`)**, Cachyon reaches 5.13M SET / 5.13M GET /
  4.44M mixed ops/s — 1.4×–1.6× ahead of 16-thread Dragonfly and 2.6×–3.8×
  ahead of 8-I/O-thread Redis and Valkey.
- All 54,000 checked replies (27 checks × 2,000 keys) were exact, with 0 errors.

### Follow-up: PR #33 hot-path optimizations

After the `caef708` baseline above, PR #33 (`1439f32`) landed four server
hot-path changes — `mimalloc` as global allocator, randomly seeded 64-bit
`XXH3` in place of SipHash-1-3, a 1-lookup `SET` fast path, and zero-allocation
direct-write `GET` — and re-ran Cachyon on the same GCP `c2d-standard-16` VMs
(3-round medians):

| Config | Workload | Baseline (`caef708`) | PR #33 (`1439f32`) | Change / Notes |
|---|---|---:|---:|---|
| `cachyon-t1` (1 vCPU) | `rb-set-p64` | 1,192k | **1,438k** | **+20.7%** (+26% vs Redis 1t) |
| `cachyon-t1` (1 vCPU) | `rb-get-p64` | 1,309k | **1,597k** | **+22.0%** (+11% vs Redis 1t) |
| `cachyon-t1` (1 vCPU) | `mt-1to10-p16` | 716k | **822k** | **+14.7%** |
| `cachyon-t4` | `rb-set-p64` | 3,328k | **4,437k** | **+33.3%** |
| `cachyon-t4` | `rb-get-p64` | 4,207k | **4,698k** | **+11.7%** |
| `cachyon-t4` | `mt-1to10-p16` | 2,570k | **2,788k** | **+8.5%** |
| `cachyon-t8` | `mt-1to10-p16` | 4,443k | **5,073k** | **+14.2%** |
| `cachyon-t16` | `mt-1to10-p16` | 4,941k | **5,109k** | -7% server CPU |
| `cachyon-t16` | `mt-hot-p16` | 5,037k | **5,084k** | -9% server CPU |
| `cachyon-t16` | `mt-1kb-p8` | 2,129k | **2,203k** | 18.4 Gbps |
| `cachyon-t16` | `mt-16kb-p8` | 243k | **245k** | -11% server CPU, 31.4 Gbps |

At 1 vCPU, Cachyon now beats 1-thread Redis on both batched `SET` (+26%) and
batched `GET` (+11%). At 16 threads, throughput past ~5M ops/s remains limited
by the 16-vCPU client VM (and the 31 Gbit/s NIC on 16 KB values), so the gain
shows up mainly as 7–11% lower server CPU.

### Follow-up: `allkeys-lru` overhead & NVMe persistence (`dcc8a17`)

After merging growth-based snapshots (PR #34), `rustls` TLS/mTLS (PR #35), and
`maxmemory` eviction (PR #37), we ran two 3-round suites on the same GCP
`c2d-standard-16` pair with a 375 GB Local NVMe SSD (`/mnt/nvme`). Full tables
and raw logs are in [2026-12-31-gcp-lru-persist.md](2026-12-31-gcp-lru-persist.md).

- **`allkeys-lru` (`maxmemory 46gb`) vs default (`maxmemory 0`):** Zero
  regression on default `main` (`5,078k` uniform / `5,029k` hot keys / `2,175k`
  1 KB), and **< 1% overhead** (`-0.7%` to `+0.5%`) across all sustained 20 s
  `memtier` workloads (`5,044k` uniform, `5,039k` hot keys, `2,167k` 1 KB,
  `234k` 16 KB; `12,000 / 12,000` reply checks exact).
- **Local NVMe persistence (`--appendfsync everysec`, 3-round medians, k ops/s):**

| Workload | Cachyon (`everysec`) | Redis 8.12 AOF (8 I/O) | Valkey 9.2 AOF (8 I/O) | Cachyon p99 vs Redis / Valkey |
|---|---:|---:|---:|---|
| SET, unbatched, 64 B (`redis-benchmark`) | **348k** | 307k | 266k | **1.86 ms** vs 3.42 / 5.21 ms |
| SET, batches of 64, 64 B (`redis-benchmark`) | **2,070k** | 768k | 726k | 379 ms* vs 145 / 282 ms |
| 1:10 SET:GET, batches of 16 (`memtier`) | **4,532k** | 1,380k | 1,203k | **4.89 ms** vs 8.26 / 19.7 ms |
| 1:1 SET:GET, batches of 16 (`memtier`) | **2,649k** | 890k | 782k | **4.22 ms** vs 31.2 / 69.1 ms |

Cachyon leads by **2.7×–3.8×** on batched persisted workloads (`18,000 / 18,000`
reply checks exact). *Under sustained pure-write storms (`rb-set-p64`, and at
p99.9 on 1:1 mixed), background snapshot compaction adds brief tail-latency
spikes (`379 ms` p99 on `rb-set-p64`, `307 ms` p99.9 on `mt-1to1-p16`).

## Machines

### GCP fair run (2026-12-31)

| | Server VM | Client VM |
|---|---|---|
| Provider, region | Google Cloud (`c2d-standard-16`), `us-central1-a`, compact placement (`COLLOCATED`) | same |
| CPU | AMD EPYC 7B13 (Milan), 16 vCPUs | same |
| Memory | 64 GB RAM | same |
| OS | Ubuntu 24.04 LTS, Linux `7.0.0-1022-gcp`, x86_64 | same |
| Software | `bench/gcp/server`: Cachyon (rust 1.96), Redis 8.12.2, Valkey 9.2.2, Dragonfly `v2.2.3`, Debian 13; one server runs at a time (`--network=host`, `io_uring` enabled) | `bench/gcp/client`: `redis-benchmark` 8.12.2, `memtier_benchmark` 2.6.2, 16 threads, 400 connections |
| Network | GCP VPC with gVNIC (`PREMIUM` tier); 30.9 Gbit/s measured (`iperf3 -P 8`), ~0.07 ms median PING RTT | |

Server settings: Cachyon 16 worker threads (sweep: 1, 2, 4, 8); Redis 1 thread;
Redis and Valkey 8 I/O threads; Dragonfly 16 proactor threads on native
`io_uring`. Persistence off everywhere.

## Caveats

- **Client ceiling above ~5M ops/s:** A 32-vCPU client VM (or two client VMs)
  is needed to measure Cachyon's uncapped 16-core ceiling.
- **Persistence compaction tail latency:** Under heavy sustained write storms
  with `--appendfsync everysec`, background snapshot compaction causes brief
  tail spikes (`rb-set-p64` p99 `379 ms`, `mt-1to1-p16` p99.9 `307 ms`); see
  [2026-12-31-gcp-lru-persist.md](2026-12-31-gcp-lru-persist.md).
- **Main cross-server run (`caef708`) was pre-eviction / persistence off:**
  Follow-up runs on `dcc8a17` confirm `< 1%` `allkeys-lru` overhead and measure
  NVMe `everysec` persistence head-to-head against Redis and Valkey AOF.

## Reproducing

- **GCP fair run:**
  ```sh
  PROJECT=<your-gcp-project> ZONE=us-central1-a bash bench/gcp/run_gcp.sh
  python3 bench/gcp/summarize.py bench-out/<date>-fair-gcp.log
  ```
- **Local loopback and crash testing:** [`bench/compare.sh`](../../bench/compare.sh)
  (`bench/compare.sh NAME PORT -- <server command>` per server),
  [`bench/local/fair_local.py`](../../bench/local/fair_local.py), and
  [`bench/crash_test.sh`](../../bench/crash_test.sh) (`bench/crash_test.sh everysec 5`).

## Still to do

- A 32-vCPU client VM (or two client VMs) to measure Cachyon's uncapped 16-core
  ceiling past ~5.7M ops/s.
- Smooth background snapshot compaction pacing to cut tail latency spikes
  during sustained write storms.
- Benchmark TLS (`--tls-port`) throughput overhead against Redis/Valkey TLS.
