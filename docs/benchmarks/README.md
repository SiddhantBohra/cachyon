# Benchmarks

Every result here comes with the machines it ran on and the method. Any
claim of beating another server has to be reproducible from these pages and
the scripts in [`bench/`](../../bench).

| Date | Where | What | Report |
|---|---|---|---|
| 2027-01-01 | GCP: **one server VM** + one client VM, 16 vCPU each (`c2d-standard-16`, 30.6 Gbit/s, `io_uring`) | **PR #48 (`a26aee1`) bottleneck follow-up.** Re-measured `EVALSHA`, `MSET 10`, single-key `SADD`, `GET 4 MB`, plus 8 non-regression anchors × 2 alternating rounds across all 5 servers (`20,000 / 20,000` verified exact, 0 errors) | [gcp-all-commands §5](2027-01-01-gcp-all-commands.md#5-follow-up-pr-48-bottleneck-fixes-a26aee1-2027-01-01) ([raw log](2027-01-01-gcp-pr48-followup.log)) |
| 2027-01-01 | GCP: **one server VM** + one client VM, 16 vCPU each (`c2d-standard-16`, 30.8 Gbit/s, `io_uring`) | **All-commands & LLM KV-Cache suite.** 44 workloads across 12 Redis command families (Strings, 16 KB–4 MB KV-Cache blobs, Hashes, Lists, Sets, ZSets, Streams, HLL/Bitmap/Geo, `JSON.*`, Vector `VSIM`, `EVALSHA`, Keyspace) × 2 alternating rounds (`cachyon-t16`, `cachyon-t8`, `redis-io8` + `rejson.so`, `valkey-io8`, `dragonfly-t16`) | [gcp-all-commands](2027-01-01-gcp-all-commands.md) ([raw log](2027-01-01-gcp-all-commands.log)) |
| 2026-12-31 | GCP: **one server VM** + one client VM, 16 vCPU each (`c2d-standard-16`, 31 Gbit/s, `io_uring`) | **Baseline fair run (`caef708`).** Cachyon vs Redis 8.12, Valkey 9.2, Dragonfly (`io_uring`); `redis-benchmark` and `memtier`; 9 workloads × 3 rounds; Cachyon 1–16 thread sweep | [fair-gcp](2026-12-31-fair-gcp.md) ([raw log](2026-12-31-fair-gcp.log)) |
| 2026-12-31 | Same GCP pair + 375 GB Local NVMe SSD (`/mnt/nvme`) | **Post-merge (`dcc8a17`) follow-up.** `allkeys-lru` (`maxmemory 46gb`) overhead vs default, plus `everysec` NVMe persistence (`cachyon-persist` vs `redis-aof` vs `valkey-aof`, 3 rounds) | [gcp-lru-persist](2026-12-31-gcp-lru-persist.md) ([LRU log](2026-12-31-gcp-lru.log), [persist log](2026-12-31-gcp-persist.log)) |

## Headline results

### GCP all-commands & LLM KV-Cache run (2027-01-01, 44 workloads × 2 rounds)

Selected medians across all 12 Redis command families on `c2d-standard-16`
(`30.75 Gbit/s` gVNIC, Linux 7.0 `io_uring`, persistence off, **20,000 / 20,000
replies verified exact**, 0 errors). Full 44-workload tables, KV-Cache CPU
efficiency, and p99 latencies are in
[2027-01-01-gcp-all-commands.md](2027-01-01-gcp-all-commands.md):

| Family / Workload | Cachyon 16 thr | Cachyon 8 thr | Redis 8.12 (8 I/O) | Valkey 9.2 (8 I/O) | Dragonfly 16 thr (`io_uring`) |
|---|---:|---:|---:|---:|---:|
| Strings: 1:10 SET:GET, p=16 | **5.22M** | 5.04M | 1.65M | 1.57M | 2.90M |
| KV-Cache: 16 KB 1:10 SET:GET | 32.2 Gbit/s (5.2 vCPU) | 32.1 Gbit/s (**4.9 vCPU**) | 33.2 Gbit/s (6.0 vCPU) | 32.3 Gbit/s (8.6 vCPU) | 33.1 Gbit/s (10.7 vCPU) |
| KV-Cache: 1 MB GET (32 conns) | **30.2 Gbit/s (0.79 vCPU)** | 30.1 Gbit/s (0.82 vCPU) | 30.1 Gbit/s (1.10 vCPU) | 30.0 Gbit/s (2.20 vCPU) | 30.2 Gbit/s (2.23 vCPU) |
| Hashes: HGET (20-field), p=16 | **4.90M** | 4.73M | 1.71M | 1.53M | 2.79M |
| Lists: 1:1 LPUSH:RPOP, p=16 | **4.25M** | 3.73M | 1.08M | 1.12M | 2.61M |
| Sets: SISMEMBER (50-member), p=16 | **5.04M** | 5.00M | 1.71M | 1.39M | 3.20M |
| ZSets: ZSCORE / ZINCRBY, p=16 | **4.87M / 3.68M** | 4.67M / 2.97M | 1.11M / 363k | 860k / 476k | 2.83M / 2.20M |
| Streams: XADD / XRANGE 50 | **2.99M / 249k** | 2.53M / **249k** | 606k / 37k | 708k / 43k | 2.01M / 139k |
| HLL / Bitmap / Geo: PFADD / BITCOUNT / GEOSEARCH | **3.95M / 5.22M / 1.04M** | 3.37M / 5.04M / 811k | 822k / 1.86M / 141k | 721k / 1.75M / 141k | 2.14M / 2.79M / 615k |
| JSON: JSON.GET `$.score` / JSON.SET | **4.61M / 2.76M** | 4.02M / 2.14M | 434k / 629k | n/a | 39k / 40k |
| Vector Sets: VSIM 32-dim k-NN, p=4 | **220k** | 170k | 12k | n/a | n/a |
| Scripting: EVALSHA atomic INCR, p=16 *(PR #48)* | **2.59M** (`5.6 ms` p99) | 2.21M (`6.9 ms` p99) | 541k | 437k | 1.11M |
| Strings: MSET 10 keys, p=8 *(PR #48)* | 304k | **477k** (`4.97` vCPU) | 232k | 264k | 442k (`13.3` vCPU) |
| Keyspace: EXISTS (LMCache lookup) | 5.12M | **5.26M** | 2.11M | 1.95M | 3.29M |

After **PR #48 (`a26aee1`)**, Cachyon leads or saturates the 30.6–30.8 Gbit/s
NIC on **42 of 44 workloads** — `EVALSHA` jumped **15.3×** to **2.59M ops/s**
(`2.3×` Dragonfly, `4.8×` Redis), `MSET 10 keys` jumped **2.26×** on 8 threads
to **477k ops/s** (#1 overall), single-key `SADD` rose **+36%** to **1.33M**
(beating Dragonfly's `1.05M`, within 5% of Redis `1.40M` and 14% of Valkey
`1.55M`), and `GET 4 MB p=1` rose **+12%** to **25.96 Gbit/s** at `0.64` server
vCPUs (vs `30.0`–`30.2 Gbit/s` for Redis/Dragonfly at `1.1`–`2.1` vCPUs). See
[2027-01-01-gcp-all-commands.md §5](2027-01-01-gcp-all-commands.md#5-follow-up-pr-48-bottleneck-fixes-a26aee1-2027-01-01)
for the full before/after and non-regression tables.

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

- **GCP all-commands & KV-Cache run (44 workloads):**
  ```sh
  PROJECT=<your-gcp-project> ZONE=us-central1-a DRIVER=/all_commands.py ROUNDS=2 DURATION=6 \
    SUMMARY_SCRIPT=bench/gcp/summarize_all.py bash bench/gcp/run_gcp.sh
  ```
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
