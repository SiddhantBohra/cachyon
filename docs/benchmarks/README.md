# Benchmarks

Every result here comes with the machines it ran on and the method. Any
claim of beating another server has to be reproducible from these pages and
the scripts in [`bench/`](../../bench).

| Date | Where | What | Report |
|---|---|---|---|
| 2026-12-31 | GCP: **one server VM** + one client VM, 16 vCPU each (`c2d-standard-16`, 31 Gbit/s, `io_uring`) | **Main result.** Cachyon vs Redis, Valkey, Dragonfly (`io_uring`); redis-benchmark and memtier; 9 workloads × 3 rounds; Cachyon 1–16 thread sweep | [fair-gcp](2026-12-31-fair-gcp.md) ([raw log](2026-12-31-fair-gcp.log)) |
| 2026-12-11 | Railway: one server VM + one client VM, 8 vCPU each | Superseded by GCP run (1.2 Gbit/s cap, no `io_uring`) | [fair-railway](2026-12-11-fair-railway.md) ([raw log](2026-12-11-fair-railway.log)) |
| 2026-12-12 | MacBook Pro (M3 Pro), native, loopback | Same workloads without the network cap; single-threaded per-core comparison | [local-macos](2026-12-12-local-macos.md) |
| 2026-12-11 | Railway, 6 separate VMs, 4 vCPU each | Preliminary, superseded by the fair run | [p1-railway](2026-12-11-p1-railway.md) ([raw CSV](2026-12-11-p1-railway.csv)) |
| 2026-12-11 | MacBook Pro (M3 Pro), one machine | Cachyon vs Redis, Valkey; persistence; `kill -9` crash test | [p1-macos](2026-12-11-p1-macos.md) |

## Headline results

### Railway, fair run (main result)

Every server on the same 8 vCPU VM, one at a time; same client VM; median of
3 rounds in alternating order. Thousands of operations per second:

| Workload | Cachyon 8 thr | Redis 1 thr | Redis 7 I/O thr | Valkey 7 I/O thr | Dragonfly 8 thr (epoll) |
|---|---:|---:|---:|---:|---:|
| SET, batches of 64 (redis-benchmark) | **1,086** | 513 | 452 | 429 | 1,030 |
| GET, batches of 64 (redis-benchmark) | **1,132** | 611 | 631 | 580 | 950 |
| 1:10 SET:GET, batches of 16 (memtier) | **1,026** | 574 | 773 | 484 | 620 |
| Same, hot keys (memtier) | **1,062** | 604 | 771 | 452 | 598 |
| SET, unbatched (redis-benchmark) | 69 | 61 | **73** | **73** | 61 |
| GET, unbatched (redis-benchmark) | 66 | 65 | **75** | 73 | 59 |
| 1 KB / 16 KB values (memtier) | tie, network-bound | | | | |

- Batched, Cachyon is fastest with the lowest p99, and it is held back by
  Railway's network (about 1.1–1.3 Gbit/s), not its CPU.
- Unbatched, Cachyon is about 10% behind Redis and Valkey with I/O threads.
- With one thread, Cachyon is slightly behind single-threaded Redis: its
  lead comes from using more cores.
- All 48,000 checked replies were correct.

### Laptop: per core and without the network cap

- **Per core** (Cachyon 1 thread against Redis and Valkey with no I/O
  threads, each using one full core): Cachyon is 27% ahead of Redis on
  batched SETs and 32% on hot keys, level on GETs and unbatched mixed
  traffic, and 10–14% behind with 1 KB values.
- **4 threads each**: Cachyon does 5.5M SET / 5.7M GET per second in batches
  of 64, 2–2.5× the next best; it is slowest on unbatched mixed traffic.

### Laptop: persistence and crashes

- With the log on (`--appendfsync everysec`), the default snapshot trigger
  re-snapshots about once a second once the data outgrows 64 MB, cutting
  batched SET throughput to about 590k/sec (Redis AOF: about 900k). With
  snapshots off, the log alone does 2.05M/sec. Fix pending: a growth-based
  trigger.
- `kill -9` under load, 5 runs (`everysec` and `always`): 2.1 million
  acknowledged writes, none lost, all TTLs intact.

## Machines

### Railway fair run (2026-12-11, main result)

| | Server VM | Client VM |
|---|---|---|
| Provider, region | Railway (Hobby plan), `asia-southeast1` (Singapore), zone `eqsg3a` | same |
| Virtualization | Cloud Hypervisor VM | same |
| CPU | AMD EPYC 9655P (Zen 5), 8 vCPU = 8 cores, 1 thread each, 2.6 GHz, AVX-512 | same |
| Memory | 8 GB limit; guest reports 3.9 GB at boot | 8 GB limit |
| OS | Linux 6.18.60 (Railway kernel), x86_64 | same |
| Software | `bench/railway/fair/server`: Cachyon (rust 1.96), Redis 8.12.2, Valkey 9.2.2, Dragonfly (2026-12-08 image), Debian 13; one server runs at a time | `bench/railway/fair/client`: redis-benchmark 8.12.2, memtier_benchmark 2.6.2, 8 threads, 400 connections |
| Network | Private network; round trip typically about 1 ms; throughput cap about 1.1–1.3 Gbit/s | |

Server settings: Cachyon 8 worker threads (sweep: 1, 2, 4); Redis 1 thread;
Redis and Valkey 7 I/O threads; Dragonfly 8 threads on epoll (no io_uring on
Railway). Persistence off everywhere.

### Railway per-VM run (2026-12-11, preliminary)

| | Every service (5 servers + 1 client) |
|---|---|
| Provider, region | Railway (Hobby plan), `asia-southeast1` (Singapore), zone `eqsg3a` |
| Virtualization | Cloud Hypervisor VM per service; Railway does not guarantee separate hosts or dedicated cores |
| CPU | AMD EPYC 9655P (Zen 5), 4 vCPU = 4 cores, 1 thread each, reported at 2.6 GHz, AVX-512 |
| Memory | Limit 4 GB (cgroup); the guest reports 2.0 GB at boot, plus 256 MB swap |
| OS | Linux 6.18.60 (Railway kernel), x86_64 |
| Network | Railway private network (IPv6); round trip 1.5–2.2 ms average, 0.8–1.4 ms best |
| Disk | Not used (persistence off) |

| Service | Image / build | Configuration |
|---|---|---|
| cachyon | `bench/railway/cachyon.Dockerfile` (rust 1.96, Debian bookworm) | `TOKIO_WORKER_THREADS=4`, 32 shards |
| redis-1t | `redis:8` (8.12.2) | `--save "" --appendonly no` |
| redis-io4 | `redis:8` (8.12.2) | as above, `--io-threads 4` |
| valkey-io4 | `valkey/valkey:9` (9.2.2) | as above, `--io-threads 4` |
| dragonfly | `docker.dragonflydb.io/dragonflydb/dragonfly` (df-v2.2.0) | `--proactor_threads 4 --maxmemory 3gb`; epoll (no io_uring on Railway) |
| client | `bench/railway/client` (redis:8 + `run.sh`) | `redis-benchmark --threads 4`, 200 connections |

### Laptop run (2026-12-11)

| | |
|---|---|
| Machine | MacBook Pro, Mac15,6 |
| CPU | Apple M3 Pro: 5 performance cores (16 MB L2) + 6 efficiency cores (4 MB L2) |
| Memory | 36 GB |
| OS | macOS 27.0.1 (26A434) |
| Toolchain | rustc 1.96.0; Redis 8.12.2 and Valkey 9.2.2 from Homebrew |
| Layout | Client and server on the same machine, 4 threads each, over loopback |

The laptop's client and server compete for cores, so its comparisons at high
load are unreliable (see that report). Use the Railway numbers for
server-to-server comparisons.

## Reproducing

- Laptop: `bench/compare.sh NAME PORT -- <server command>` per server, and
  `bench/crash_test.sh everysec 5` for the crash test.
- Railway fair run: see "Reproducing" in [the report](2026-12-11-fair-railway.md);
  `bench/railway/fair/summarize.py` regenerates its tables from the raw log.
- Railway per-VM run: deploy the services in the table above (each 4 vCPU /
  4 GB), then the client with `CLIENTS=200 PIPES="1 64" N1=1000000
  NP=30000000 RUNS=3`; results are printed to its log as `RESULT,...` lines,
  ending with `BENCH DONE`.

## Still to do

- A network faster than about 1.2 Gbit/s (or one large VM with client and
  server on separate cores) to find Cachyon's ceiling and rank large values.
- Unbatched on Railway, Cachyon is 5–10% behind servers that keep their
  threads busy; test whether the cost of waking idle virtual CPUs is the
  cause (the laptop slowdown with 4 threads is explained in the
  [laptop report](2026-12-12-local-macos.md)).
- Why Cachyon is slower with 1 KB and larger values.
- Persistence on Railway, after the snapshot-trigger fix.
- A second region or provider, and hosts with io_uring for Dragonfly.
