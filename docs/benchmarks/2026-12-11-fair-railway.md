# Fair comparison on Railway: one server VM, two load generators (2026-12-11)

This run replaces the [per-VM Railway run](2026-12-11-p1-railway.md) as the
main comparison. That run put each server on its own VM, so servers differed
in host and network path (one got 2.9 ms round trips, the others 1.5–1.7 ms).
Here every server runs, one at a time, on **the same VM**, driven by the
**same client VM**, with two independent load generators.

## Machines

| | Server VM | Client VM |
|---|---|---|
| Provider, region | Railway (Hobby plan), `asia-southeast1` (Singapore), zone `eqsg3a` | same |
| Virtualization | Cloud Hypervisor VM | Cloud Hypervisor VM |
| CPU | AMD EPYC 9655P (Zen 5), 8 vCPU = 8 cores, 1 thread each, 2.6 GHz, AVX-512 | same |
| Memory | 8 GB limit; guest reports 3.9 GB at boot | 8 GB limit |
| OS | Linux 6.18.60 (Railway kernel), x86_64 | same |
| Software | Image `bench/railway/fair/server`: Cachyon (rust 1.96), Redis 8.12.2, Valkey 9.2.2, Dragonfly (latest image, 2026-12-08), all on Debian 13 | Image `bench/railway/fair/client`: redis-benchmark 8.12.2, memtier_benchmark 2.6.2 |
| Network | Railway private network. Round trip (200 PINGs on one connection, before each server) median 0.75–1.5 ms, typically about 1 ms; throughput tops out at about **1.1–1.3 Gbit/s** (see below) | |

## Servers

Each configured per its own guidance for an 8-core machine, persistence off,
port 6379:

| Name | Command |
|---|---|
| Cachyon 8 thr | `cachyon --bind ::` with `TOKIO_WORKER_THREADS=8` (64 shards) |
| Redis 1 thr | `redis-server --save "" --appendonly no` |
| Redis 7 I/O thr | as above, `--io-threads 7` (Redis advises fewer I/O threads than cores) |
| Valkey 7 I/O thr | `valkey-server`, same flags, `--io-threads 7` |
| Dragonfly 8 thr | `dragonfly --proactor_threads 8 --maxmemory 6gb`. **Railway VMs offer no io_uring, so Dragonfly ran on its slower epoll fallback.** |
| Cachyon sweep | Cachyon with 1, 2 and 4 threads, same VM |

## Method and the biases it removes

- **Same hardware and network path for every server**: one server VM; a
  control program (`control.py`) starts the next server only after the
  previous one has stopped.
- **Order effects**: 3 rounds in alternating order (forward, reverse,
  forward). Tables show the median of the 3 rounds and ±half the range.
- **Two load generators**: `redis-benchmark` (Redis project) and
  `memtier_benchmark` (Redis Ltd, also used by Dragonfly's published
  benchmarks). 8 threads, 400 connections.
- **Who was the bottleneck**: client and server CPU are recorded during every
  measurement; memtier also reports bytes moved.
- **Replies checked**: after each server's workloads, 2,000 keys with known
  values are written and read back.
- **Workloads beyond the easy case**: hot keys (Gaussian, σ = 1,000 keys out
  of 1M), 1 KB and 16 KB values, a 1:10 SET:GET mix. Data is flushed and
  prefilled before each memtier workload; memtier runs last 20 s each.
- Scripts and the raw log are in the repo; `summarize.py` regenerates every
  table below from [the raw log](2026-12-11-fair-railway.log).

## Results

### Throughput (ops/sec, median of 3 rounds, ±half-range)

| Workload | Cachyon 8 thr | Redis 1 thr | Redis 7 I/O thr | Valkey 7 I/O thr | Dragonfly 8 thr (epoll) |
|---|---:|---:|---:|---:|---:|
| SET, unbatched, 64 B (redis-benchmark) | 69k ±7% | 61k ±1% | 73k ±3% | 73k ±3% | 61k ±3% |
| GET, unbatched, 64 B (redis-benchmark) | 66k ±1% | 65k ±3% | 75k ±4% | 73k ±5% | 59k ±4% |
| SET, batches of 64, 64 B (redis-benchmark) | 1,086k ±15% | 513k ±1% | 452k ±3% | 429k ±3% | 1,030k ±8% |
| GET, batches of 64, 64 B (redis-benchmark) | 1,132k ±12% | 611k ±2% | 631k ±7% | 580k ±3% | 950k ±6% |
| 1:10 SET:GET, unbatched, 64 B, uniform keys (memtier) | 67k ±6% | 65k ±12% | 69k ±4% | 73k ±3% | 58k ±2% |
| 1:10 SET:GET, batches of 16, 64 B, uniform keys (memtier) | 1,026k ±8% | 574k ±7% | 773k ±0% | 484k ±5% | 620k ±7% |
| 1:10 SET:GET, batches of 16, 64 B, Gaussian hot keys (memtier) | 1,062k ±14% | 604k ±6% | 771k ±2% | 452k ±12% | 598k ±14% |
| 1:10 SET:GET, batches of 8, 1 KB, uniform keys (memtier) | 132k ±15% | 123k ±4% | 126k ±1% | 137k ±5% | 89k ±13% |
| 1:10 SET:GET, batches of 8, 16 KB, uniform keys (memtier) | 10k ±13% | 10k ±2% | 10k ±3% | 9k ±3% | 7k ±13% |

### p99 latency (ms, median)

| Workload | Cachyon 8 thr | Redis 1 thr | Redis 7 I/O thr | Valkey 7 I/O thr | Dragonfly 8 thr (epoll) |
|---|---:|---:|---:|---:|---:|
| SET, unbatched, 64 B (redis-benchmark) | 13.7 | 17.2 | 13.4 | 13.8 | 19.1 |
| GET, unbatched, 64 B (redis-benchmark) | 13.7 | 15.8 | 13.0 | 13.5 | 21.1 |
| SET, batches of 64, 64 B (redis-benchmark) | 60.5 | 72.9 | 92.0 | 116.0 | 90.5 |
| GET, batches of 64, 64 B (redis-benchmark) | 53.3 | 66.7 | 81.4 | 84.8 | 71.4 |
| 1:10 SET:GET, unbatched, 64 B, uniform keys (memtier) | 12.9 | 15.7 | 13.1 | 13.1 | 21.4 |
| 1:10 SET:GET, batches of 16, 64 B, uniform keys (memtier) | 14.8 | 23.8 | 21.1 | 30.0 | 37.4 |
| 1:10 SET:GET, batches of 16, 64 B, Gaussian hot keys (memtier) | 14.8 | 24.4 | 21.1 | 32.4 | 36.4 |
| 1:10 SET:GET, batches of 8, 1 KB, uniform keys (memtier) | 46.1 | 61.4 | 45.6 | 45.8 | 84.0 |
| 1:10 SET:GET, batches of 8, 16 KB, uniform keys (memtier) | 1065.0 | 1073.2 | 1179.6 | 1011.7 | 1245.2 |

### Server CPU during the measurement (vCPUs of 8, median)

| Workload | Cachyon 8 thr | Redis 1 thr | Redis 7 I/O thr | Valkey 7 I/O thr | Dragonfly 8 thr (epoll) |
|---|---:|---:|---:|---:|---:|
| SET, unbatched, 64 B (redis-benchmark) | 2.2 | 1.1 | 3.0 | 5.9 | 4.2 |
| GET, unbatched, 64 B (redis-benchmark) | 2.3 | 1.1 | 3.5 | 6.1 | 4.2 |
| SET, batches of 64, 64 B (redis-benchmark) | 4.4 | 1.3 | 6.9 | 5.7 | 6.5 |
| GET, batches of 64, 64 B (redis-benchmark) | 3.8 | 1.2 | 4.6 | 5.0 | 5.6 |
| 1:10 SET:GET, unbatched, 64 B, uniform keys (memtier) | 2.2 | 1.1 | 3.0 | 6.2 | 3.8 |
| 1:10 SET:GET, batches of 16, 64 B, uniform keys (memtier) | 3.1 | 1.1 | 3.2 | 6.3 | 4.5 |
| 1:10 SET:GET, batches of 16, 64 B, Gaussian hot keys (memtier) | 3.1 | 1.1 | 3.3 | 6.1 | 4.5 |
| 1:10 SET:GET, batches of 8, 1 KB, uniform keys (memtier) | 2.2 | 1.1 | 2.7 | 5.3 | 3.8 |
| 1:10 SET:GET, batches of 8, 16 KB, uniform keys (memtier) | 1.4 | 1.1 | 2.2 | 4.8 | 2.9 |

### Client CPU during the measurement (vCPUs of 8, median)

| Workload | Cachyon 8 thr | Redis 1 thr | Redis 7 I/O thr | Valkey 7 I/O thr | Dragonfly 8 thr (epoll) |
|---|---:|---:|---:|---:|---:|
| SET, unbatched, 64 B (redis-benchmark) | 3.0 | 2.2 | 2.5 | 2.5 | 3.0 |
| GET, unbatched, 64 B (redis-benchmark) | 2.8 | 2.0 | 2.3 | 2.2 | 3.0 |
| SET, batches of 64, 64 B (redis-benchmark) | 1.8 | 0.9 | 1.0 | 1.2 | 1.7 |
| GET, batches of 64, 64 B (redis-benchmark) | 2.1 | 1.1 | 1.4 | 1.5 | 2.0 |
| 1:10 SET:GET, unbatched, 64 B, uniform keys (memtier) | 3.2 | 2.3 | 2.9 | 2.3 | 3.1 |
| 1:10 SET:GET, batches of 16, 64 B, uniform keys (memtier) | 3.1 | 2.2 | 2.8 | 2.2 | 2.8 |
| 1:10 SET:GET, batches of 16, 64 B, Gaussian hot keys (memtier) | 3.3 | 2.2 | 2.8 | 2.2 | 2.8 |
| 1:10 SET:GET, batches of 8, 1 KB, uniform keys (memtier) | 2.6 | 2.0 | 2.5 | 2.2 | 2.5 |
| 1:10 SET:GET, batches of 8, 16 KB, uniform keys (memtier) | 1.6 | 1.6 | 1.6 | 1.6 | 1.8 |

### Network data rate (Gbit/s, memtier only, median)

| Workload | Cachyon 8 thr | Redis 1 thr | Redis 7 I/O thr | Valkey 7 I/O thr | Dragonfly 8 thr (epoll) |
|---|---:|---:|---:|---:|---:|
| 1:10 SET:GET, unbatched, 64 B, uniform keys (memtier) | 0.06 | 0.05 | 0.06 | 0.06 | 0.05 |
| 1:10 SET:GET, batches of 16, 64 B, uniform keys (memtier) | 0.84 | 0.47 | 0.64 | 0.40 | 0.51 |
| 1:10 SET:GET, batches of 16, 64 B, Gaussian hot keys (memtier) | 0.88 | 0.50 | 0.63 | 0.37 | 0.49 |
| 1:10 SET:GET, batches of 8, 1 KB, uniform keys (memtier) | 1.10 | 1.02 | 1.05 | 1.14 | 0.75 |
| 1:10 SET:GET, batches of 8, 16 KB, uniform keys (memtier) | 1.32 | 1.28 | 1.27 | 1.14 | 0.85 |

### Cachyon thread sweep: throughput (server vCPUs)

| Workload | cachyon-t1 | cachyon-t2 | cachyon-t4 | Cachyon 8 thr |
|---|---:|---:|---:|---:|
| SET, unbatched, 64 B (redis-benchmark) | – | – | – | 69k (2.2) |
| GET, unbatched, 64 B (redis-benchmark) | – | – | – | 66k (2.3) |
| SET, batches of 64, 64 B (redis-benchmark) | 474k (1.3) | 872k (2.2) | 1,209k (3.4) | 1,086k (4.4) |
| GET, batches of 64, 64 B (redis-benchmark) | 570k (1.4) | 962k (2.2) | 1,228k (3.1) | 1,132k (3.8) |
| 1:10 SET:GET, unbatched, 64 B, uniform keys (memtier) | – | – | – | 67k (2.2) |
| 1:10 SET:GET, batches of 16, 64 B, uniform keys (memtier) | 319k (1.2) | 677k (1.9) | 1,096k (2.7) | 1,026k (3.1) |
| 1:10 SET:GET, batches of 16, 64 B, Gaussian hot keys (memtier) | – | – | – | 1,062k (3.1) |
| 1:10 SET:GET, batches of 8, 1 KB, uniform keys (memtier) | – | – | – | 132k (2.2) |
| 1:10 SET:GET, batches of 8, 16 KB, uniform keys (memtier) | – | – | – | 10k (1.4) |

Reply check: 24 checks of 2000 keys, 0 wrong values.
Measurements per server: {'cachyon-t8': 27, 'redis-1t': 27, 'redis-io7': 27, 'valkey-io7': 27, 'dragonfly-t8': 27, 'cachyon-t1': 9, 'cachyon-t2': 9, 'cachyon-t4': 9}

## What the numbers say

1. **The network caps this setup at about 1.1–1.3 Gbit/s.** With 1 KB and
   16 KB values every server except Dragonfly moved 1.0–1.3 Gbit/s while
   using little CPU, and 16 KB p99 latency rose to about a second from
   queuing. Those two workloads therefore tie and do not rank servers. With
   64-byte values the cap works out to roughly 1.0–1.2M ops/sec, which is
   where Cachyon (and Dragonfly under redis-benchmark) landed.
2. **Batched small requests: Cachyon is fastest, and network-bound.**
   - redis-benchmark, batches of 64: Cachyon 1.09M SET / 1.13M GET.
     Dragonfly is close (1.03M / 950k). Redis and Valkey stay at 430–630k
     whatever their thread setting.
   - memtier 1:10 mix, batches of 16: Cachyon 1.03M, then Redis with I/O
     threads at 773k, Dragonfly 620k, Redis single-threaded 574k, Valkey
     484k. With hot keys the order is the same, and Cachyon does not slow
     down (1.06M).
   - Cachyon also has the lowest p99 in every batched workload: 14.8 ms in
     the memtier mix against 21–37 ms for the others.
   - Cachyon used only 3–4.4 of its 8 vCPUs here, so these are floors; the
     sweep below shows the network stops it at about 4 threads.
3. **Unbatched requests: Cachyon is behind the multi-threaded Redis and
   Valkey by about 10%.** Each connection has one request in flight, so
   throughput is set by the round trip plus the server's handling time.
   Cachyon did 66–69k/sec, level with Redis single-threaded (61–65k) and
   ahead of Dragonfly (58–61k), but below Redis and Valkey with I/O threads
   (69–75k). Round by round, Cachyon was lower in 17 of 18 comparisons with
   those two (by 1–20%; once it was ahead, 70k to 69k). Its p99 is level
   with the best (12.9–13.7 ms), so the difference is in median handling
   time per request. Worth investigating.
4. **Per core, Cachyon is close to Redis, slightly behind.** With one thread,
   Cachyon did 474k SET / 570k GET in batches of 64 against Redis's 513k /
   611k, and 319k against 574k in the memtier mix. So its lead comes from
   using several cores, not from doing less work per command. The memtier
   gap at one thread (Redis 1.8× Cachyon) is large and worth a look.
   On the laptop ([2026-12-12](2026-12-12-local-macos.md)) the same
   workload at one thread was Cachyon 1,646k against Redis 1,541k, so the
   gap seen here is specific to this setup.
5. **Thread scaling.** 1 → 2 threads gave 1.7–2.1×; 2 → 4 gave 1.3–1.6× and
   reached the network cap (1.1–1.2M); 8 threads measured the same as 4
   within noise. Scaling beyond 4 threads cannot be measured on this network.
6. **CPU efficiency.** Valkey's I/O threads used 5–6.3 vCPUs even when
   unbatched and slow, and Redis with I/O threads used up to 6.9 vCPUs for
   452k SETs, while Cachyon used 2.2–4.4. Dragonfly used 2.9–6.5.
7. **Client never the bottleneck.** The client used at most 3.3 of its 8
   vCPUs in any measurement.
8. **All replies correct.** 24 checks × 2,000 keys, 0 wrong values, and no
   errors in 162 measurements.

## Limits of this run

- **Network cap.** Everything above about 1.2 Gbit/s is invisible here,
  which hides Cachyon's ceiling and makes the large-value tests ties. A
  faster network (10+ Gbit/s between VMs) or a single large VM with the
  client pinned to separate cores is needed to go further.
- **Dragonfly on epoll.** Its fast path (io_uring) is unavailable on
  Railway, so these numbers understate it.
- **Cachyon is younger.** It lacks features Redis maintains on every write
  (for example eviction bookkeeping), which may cost the others some speed.
  The one-thread comparison (point 4) suggests this is not where Cachyon's
  lead comes from.
- **3 rounds, one region, shared cloud hosts.** Spread between rounds was up
  to ±15% for Cachyon and Dragonfly in the batched tests, where they sit at
  the network cap.
- **Persistence off** for every server.

## Reproducing

1. Deploy `bench/railway/fair/server/Dockerfile` (build context: repo root)
   as a service named `server`, and `bench/railway/fair/client` as a second
   service, each 8 vCPU / 8 GB, in the same Railway project.
2. Set `SERVER_HOST=server.railway.internal ROUNDS=3 DURATION=20` on the
   client. It prints `MACHINE`, `RESULT` and `VERIFY` lines and ends with
   `BENCH DONE`.
3. Save those lines and run `python3 bench/railway/fair/summarize.py <log>`.

The same images run locally on one Docker network for a quick check
(`SERVER_HOST=<server container> NO_IDLE=1 ROUNDS=1 DURATION=3`).
