# Benchmarks

Every result here comes with the machines it ran on and the method. Any
claim of beating another server has to be reproducible from these pages and
the scripts in [`bench/`](../../bench).

| Date | Where | What | Report |
|---|---|---|---|
| 2026-12-11 | Railway, 6 separate VMs | Cachyon vs Redis, Valkey, Dragonfly; in memory | [p1-railway](2026-12-11-p1-railway.md) ([raw CSV](2026-12-11-p1-railway.csv)) |
| 2026-12-11 | MacBook Pro (M3 Pro), one machine | Cachyon vs Redis, Valkey; persistence; `kill -9` crash test | [p1-macos](2026-12-11-p1-macos.md) |

## Headline results

### Railway: separate machines (best evidence so far)

64-command batches, 200 connections, 64-byte values, median of 3 runs:

| Server | SET/sec | GET/sec | SET p50 | SET p99 |
|---|---:|---:|---:|---:|
| **Cachyon** | **1.05M** | **1.14M** | **11.2 ms** | **25.0 ms** |
| Dragonfly | 849k | 927k | 12.6 ms | 50.0 ms |
| Valkey 9.2.2, 4 I/O threads | 630k | 647k | 19.0 ms | 36.7 ms |
| Redis 8.12.2, 1 thread | 509k | 559k | 23.7 ms | 41.1 ms |
| Redis 8.12.2, 4 I/O threads | 477k | 584k | 23.2 ms | 58.1 ms |

Cachyon used at most 2.6 of its 4 vCPUs, so 1.05M is a floor rather than
its ceiling. Unbatched, all five land at 53–62k ops/sec, limited by the
1.5–2 ms network round trip.

### Laptop: persistence and crashes

- With the log on (`--appendfsync everysec`), the default snapshot trigger
  re-snapshots about once a second once the data outgrows 64 MB, cutting
  batched SET throughput to about 590k/sec (Redis AOF: about 900k). With
  snapshots off, the log alone does 2.05M/sec. Fix pending: a growth-based
  trigger.
- `kill -9` under load, 5 runs (`everysec` and `always`): 2.1 million
  acknowledged writes, none lost, all TTLs intact.

## Machines

### Railway run (2026-12-11)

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
- Railway: deploy the services in the table above (each 4 vCPU / 4 GB), then
  the client with `CLIENTS=200 PIPES="1 64" N1=1000000 NP=30000000 RUNS=3`;
  results are printed to its log as `RESULT,...` lines, ending with
  `BENCH DONE`.

## Still to do

- A bigger client (or several) to find Cachyon's actual ceiling on Railway.
- Persistence on Railway, after the snapshot-trigger fix.
- A second region or provider, and hosts with io_uring for Dragonfly.
