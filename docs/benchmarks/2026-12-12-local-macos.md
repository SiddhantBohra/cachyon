# Same workloads on a laptop, no network or containers (2026-12-12)

The [fair Railway run](2026-12-11-fair-railway.md) was capped by Railway's
network at about 1.2 Gbit/s. This run repeats its workloads on one laptop
over loopback, with every server native (no Docker), to see past that cap.
Two parts:

1. **Multi-threaded**: each server allowed 4 threads.
2. **Single-threaded**: Cachyon with 1 thread against Redis and Valkey with
   no I/O threads. Every server used about one full core in every workload,
   so this is a like-for-like per-core comparison.

## Machine and method

| | |
|---|---|
| Machine | MacBook Pro, Mac15,6; Apple M3 Pro (5 performance + 6 efficiency cores), 36 GB |
| OS, toolchain | macOS 27.0.1 (26A434); rustc 1.96.0 |
| Servers | Cachyon (release build of this branch), Redis 8.12.2, Valkey 9.2.2 (Homebrew), on 127.0.0.1:6379, persistence off |
| Load | redis-benchmark 8.12.2 and memtier_benchmark 2.6.2 (Homebrew), 4 client threads, 200 connections |
| Runner | [`bench/local/fair_local.py`](../../bench/local/fair_local.py): same workloads and reply check as the Railway run |

- **One server at a time**: each run starts one server, measures it, checks
  replies and stops it, and refuses to start if port 6379 is taken. The logs
  show every run as a separate block, in the intended order.
- 3 rounds in alternating order (forward, reverse, forward); tables show
  medians.
- Server CPU comes from `ps`, client CPU from the benchmark processes' own
  CPU time.
- **Shared machine**: client and server compete for the same cores, and
  macOS cannot pin processes to cores. In the multi-threaded part the
  memtier client used 3.2–3.5 of its 4 threads, so memtier results there
  partly measure the client.

Raw logs: [multi-threaded](2026-12-12-local-macos-threads.log),
[single-threaded](2026-12-12-local-macos-single.log). Reply check: 27 checks
of 2,000 keys, 0 wrong; no errors.

## Single-threaded (thousands of ops/sec)

| Workload | Cachyon 1 thr | Redis 1 thr | Valkey, no I/O threads | Cachyon vs Redis |
|---|---:|---:|---:|---:|
| SET, unbatched (redis-benchmark) | **182** | 167 | 174 | +9% |
| GET, unbatched (redis-benchmark) | **182** | 174 | 178 | +5% |
| SET, batches of 64 (redis-benchmark) | **2,222** | 1,756 | 1,583 | +27% |
| GET, batches of 64 (redis-benchmark) | 2,461 | **2,498** | 2,161 | −1% |
| 1:10 SET:GET, unbatched (memtier) | 255 | **260** | **260** | −2% |
| 1:10 SET:GET, batches of 16 (memtier) | **1,646** | 1,541 | 1,486 | +7% |
| Same, Gaussian hot keys (memtier) | **2,296** | 1,743 | 1,653 | +32% |
| 1:10 SET:GET, 1 KB values, batches of 8 (memtier) | 805 | 890 | **934** | −10% |
| 1:10 SET:GET, 16 KB values, batches of 8 (memtier) | 265 | 274 | **309** | −3% |

Spread between rounds was at most ±9%. Every server used 0.9–1.0 cores.

- Per core, Cachyon is **faster on writes and hot keys**, level on GETs and
  unbatched mixed traffic.
- It is **slower with larger values**: 10–14% behind on 1 KB and 3–14% on
  16 KB. Copying or allocation per value is the likely place to look.

## Multi-threaded, 4 threads each (thousands of ops/sec)

| Workload | Cachyon 4 thr | Redis 1 thr | Redis 3 I/O thr | Valkey 3 I/O thr |
|---|---:|---:|---:|---:|
| SET, unbatched | 170 | 145 | **182** | 140 |
| GET, unbatched | 170 | 163 | **186** | 143 |
| SET, batches of 64 | **5,516** | 1,466 | 2,050 | 2,285 |
| GET, batches of 64 | **5,712** | 2,132 | 2,806 | 2,961 |
| 1:10 SET:GET, unbatched | 194 | 232 | **240** | 233 |
| 1:10 SET:GET, batches of 16 | 2,569 | 1,358 | **2,655** | 2,102 |
| Same, hot keys | **2,487** | 1,421 | 2,429 | 2,068 |
| 1 KB values | 1,326 | 710 | **1,347** | 1,143 |
| 16 KB values | 247 | 203 | 253 | **298** |

Cachyon thread sweep (quick workloads only):

| Workload | 1 thread | 2 threads | 4 threads |
|---|---:|---:|---:|
| SET, batches of 64 | 1,975 | 4,324 | 5,516 |
| GET, batches of 64 | 2,078 | 4,705 | 5,712 |
| 1:10 SET:GET, batches of 16 | 1,479 | 2,460 | 2,569 |

- With redis-benchmark's batches of 64, Cachyon is **2–2.5× the next
  best**. The client used 0.4–1.3 cores against the others and 2.4–3.2
  against Cachyon, so Cachyon's figure may be held back by the client too.
- In memtier's workloads Cachyon and Redis with I/O threads are level, but
  the memtier client was near its limit, so this does not rank them.
- **Unbatched mixed traffic**: Cachyon with 4 threads did 194k against
  232–240k for the others, while at 1 thread it was level (255k). This is a
  laptop effect, not overhead inside Cachyon; see "Why 4 threads are slower
  unbatched" below.
- One Cachyon 16 KB measurement (round 1) came out at 22k, against 260k and
  247k in rounds 2 and 3, and 265k in all three single-threaded rounds. It
  looks like a one-off (it was the first run after a build), but is worth
  watching for.
- Spread between rounds was up to ±15% for most results, higher for a few
  memtier runs of Redis 1 thr (up to ±30%) and Cachyon's 16 KB (±48%, the
  outlier above).

## Why 4 threads are slower unbatched

Investigated separately (unbatched 1:10 mix, memtier, 4 client threads,
200 connections). Thousands of ops/sec:

| Cachyon threads | Tokio's scheduler | Connections fixed to one thread (experiment) | Server CPU | Client CPU (of 4) |
|---|---:|---:|---:|---:|
| 1 | 249 | 263 | 1.0 | 1.8 |
| 2 | 264 | 262 | 1.9 | 3.8 |
| 4 | 196 | 193 | 3.6 | 3.7 |

- **Not tokio's scheduler or connections moving between threads.** A
  temporary build that kept each connection on one single-threaded runtime
  (as Redis's I/O threads and Dragonfly do) gave the same numbers.
- **Not Cachyon's own code.** A CPU profile (`sample`) of the 4-thread
  server shows workers in `recvfrom` and `sendto` about 61% of the time,
  `kevent` 7%, parked 26%, and Cachyon's code (parsing, hashing, store) a
  few percent.
- **What it is.** One request per connection means one read and one write
  system call per request whatever the design. With one busy thread, each
  wake-up finds many connections ready, so the cost is shared. With more
  threads, each wakes up for fewer requests, so CPU per request rises: about
  4 µs with 1 thread, 7 µs with 2 and 18 µs with 4. The client behaves the
  same way: its CPU doubles even though throughput doesn't rise.
- **Why that makes it slower here.** At 2 threads the client is already
  saturated (3.8 of its 4 threads), so the benchmark cannot show more. At 4,
  server and client together want about 7 cores on a laptop with 5
  performance cores, so threads spill onto efficiency cores or wait, and
  throughput drops.
- With 2 threads Cachyon did 264k at 1.9 cores, ahead of Redis (3 I/O
  threads: 240k at 2.2) and Valkey (233k at 2.4).

On Railway, where the server had its own 8-vCPU VM, Cachyon was not short
of CPU (2.2 vCPUs used). Every server took 5–6 ms per request over a 1 ms
round trip there, so throughput was set by latency. The servers that keep
their threads busy (Valkey's I/O threads at 6 vCPUs, Redis's at 3–3.5) were
about 5–10% faster. A likely cause is the cost of waking an idle virtual
CPU for each packet, but this has not been tested.

One measurement during the investigation ran for 492 s instead of about
15 s (1,464 ops/sec) and was not repeatable: the rerun did 263k in 19 s.
The cause is unknown.

## Reproducing

```
cargo build --release
brew install redis valkey memtier_benchmark
python3 bench/local/fair_local.py cachyon-t4 1        # one server, one round
FULL=1 FIRST=cachyon-t1 LOG_NAME=local-single.log \
  python3 bench/local/fair_local.py cachyon-t1 1      # single-threaded set
```

Servers: `cachyon-t4`, `cachyon-t2`, `cachyon-t1`, `redis-1t`, `redis-io3`,
`valkey-io3`, `valkey-1t`. Run each one separately, alternating the order
between rounds. Results are appended to `bench-out/`.
