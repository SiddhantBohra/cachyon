# Benchmarks

Every result here comes with the machines it ran on and the method. Any
claim of beating another server has to be reproducible from these pages and
the scripts in [`bench/`](../../bench).

| Date | Where | What | Report |
|---|---|---|---|
| 2026-12-31 | GCP: **one server VM** + one client VM, 16 vCPU each (`c2d-standard-16`, 31 Gbit/s, `io_uring`) | **Main result.** Cachyon vs Redis 8.12, Valkey 9.2, Dragonfly (`io_uring`); `redis-benchmark` and `memtier`; 9 workloads × 3 rounds; Cachyon 1–16 thread sweep | [fair-gcp](2026-12-31-fair-gcp.md) ([raw log](2026-12-31-fair-gcp.log)) |
| 2026-12-12 | MacBook Pro (M3 Pro), native, loopback | Local loopback and single-threaded per-core comparison | [local-macos](2026-12-12-local-macos.md) |
| 2026-12-11 | MacBook Pro (M3 Pro), one machine | Cachyon vs Redis, Valkey; persistence; `kill -9` crash test | [p1-macos](2026-12-11-p1-macos.md) |

## Headline results

### GCP, fair run (main result)

Every server on the same dedicated 16 vCPU VM (`c2d-standard-16`), one at a
time; colocated 16 vCPU client VM (30.9 Gbit/s measured via `iperf3`, ~0.07 ms
RTT); median of 3 rounds in alternating order. Thousands of operations per
second:

| Workload | Cachyon 16 thr | Redis 1 thr | Redis 8 I/O thr | Valkey 8 I/O thr | Dragonfly 16 thr (`io_uring`) |
|---|---:|---:|---:|---:|---:|
| SET, batches of 64 (`redis-benchmark`) | **5,677** | 1,140 | 1,342 | 1,377 | 3,195 |
| GET, batches of 64 (`redis-benchmark`) | **5,481** | 1,438 | 1,582 | 1,996 | 3,631 |
| 1:10 SET:GET, batches of 16 (`memtier`) | **4,941** | 877 | 1,589 | 1,571 | 2,794 |
| Same, Gaussian hot keys (`memtier`) | **5,037** | 913 | 1,648 | 1,543 | 2,904 |
| 1:10 SET:GET, 1 KB values (`memtier`) | **2,129** | 502 | 1,126 | 1,105 | 1,443 |
| 1:10 SET:GET, 16 KB values (`memtier`) | 243 | 114 | **262** | 252 | 251 |
| SET, unbatched (`redis-benchmark`) | **380** | 113 | 347 | 308 | 363 |
| GET, unbatched (`redis-benchmark`) | **420** | 118 | 363 | 399 | **420** |
| 1:10 SET:GET, unbatched (`memtier`) | **466** | 98 | 390 | 407 | 445 |

- Cachyon leads **8 of 9 throughput workloads**, beating Dragonfly (with native
  `io_uring` active), Valkey 9.2, and Redis 8.12 while using 2–4 fewer server
  vCPUs than Dragonfly.
- Even at **8 threads (`cachyon-t8`)**, Cachyon reaches 5.13M SET / 5.13M GET /
  4.44M mixed ops/s — 1.4×–1.6× ahead of 16-thread Dragonfly and 2.6×–3.8×
  ahead of 8-I/O-thread Redis and Valkey.
- All 54,000 checked replies (27 checks × 2,000 keys) were exact, with 0 errors.

### Laptop: persistence and crashes

- With the log on (`--appendfsync everysec`), the default snapshot trigger
  re-snapshots about once a second once the data outgrows 64 MB, cutting
  batched SET throughput to about 590k/sec (Redis AOF: about 900k). With
  snapshots off, the log alone does 2.05M/sec. Fix pending: a growth-based
  trigger.
- `kill -9` under load, 5 runs (`everysec` and `always`): 2.1 million
  acknowledged writes, none lost, all TTLs intact.

## Machines

### GCP fair run (2026-12-31, main result)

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

### Laptop run (2026-12-11 / 2026-12-12)

| | |
|---|---|
| Machine | MacBook Pro, Mac15,6 |
| CPU | Apple M3 Pro: 5 performance cores (16 MB L2) + 6 efficiency cores (4 MB L2) |
| Memory | 36 GB |
| OS | macOS 27.0.1 (26A434) |
| Toolchain | rustc 1.96.0; Redis 8.12.2 and Valkey 9.2.2 from Homebrew |
| Layout | Client and server on the same machine, 4 threads each, over loopback |

The laptop's client and server compete for cores, so its comparisons at high
load are unreliable. Use the GCP numbers for server-to-server comparisons.

## Reproducing

- **GCP fair run:**
  ```sh
  PROJECT=<your-gcp-project> ZONE=us-central1-a bash bench/gcp/run_gcp.sh
  python3 bench/gcp/summarize.py bench-out/<date>-fair-gcp.log
  ```
- **Laptop:** `bench/compare.sh NAME PORT -- <server command>` per server,
  `bench/local/fair_local.py`, and `bench/crash_test.sh everysec 5` for the
  crash test.

## Still to do

- A 32-vCPU client VM (or two client VMs) to measure Cachyon's uncapped 16-core
  ceiling past ~5.7M ops/s.
- Persistence benchmarks on GCP after the growth-based snapshot-trigger fix.
- Re-benchmark once `maxmemory` / eviction bookkeeping is implemented.
