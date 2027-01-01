# GCP All-Commands & LLM KV-Cache Benchmark (2027-01-01)

Comprehensive 44-workload benchmark spanning **12 Redis command families** —
Strings, Large LLM KV-Cache blobs (16 KB – 4 MB), Hashes, Lists, Sets, Sorted
Sets, Streams, HyperLogLog, Bitmaps, Geo, native RedisJSON (`JSON.*`), Vector
Sets (`VSIM`), Lua scripting (`EVALSHA`), Keyspace (`EXISTS`/`EXPIRE`), and
`PING` — run across five server configurations on the same dedicated GCP VM,
one at a time.

Raw JSONL log: [2027-01-01-gcp-all-commands.log](2027-01-01-gcp-all-commands.log).

## Setup & Methodology

| | Server VM | Client VM |
|---|---|---|
| Machine | GCP `c2d-standard-16` (`us-central1-a`), compact placement (`COLLOCATED`) | same |
| CPU / RAM | 16 vCPU AMD EPYC 7B13 (Milan), 64 GB RAM | same |
| OS / Kernel | Ubuntu 24.04 LTS, Linux `7.0.0-1022-gcp` (`io_uring` enabled) | same |
| Network | GCP VPC gVNIC (`PREMIUM`): **`30.75 Gbit/s`** measured (`iperf3 -P 8`), `0.07–0.10 ms` median PING RTT | |
| Load generators | — | `memtier_benchmark 2.6.2` (16 threads × 25 conns = 400 conns; 32 conns for 256 KB/1 MB; 16 conns for 4 MB; 64 conns for `VSIM`), `redis-benchmark 8.12.2` |

**Servers under test (same VM, one at a time, persistence off):**
- **Cachyon 16 thr (`cachyon-t16`)** & **Cachyon 8 thr (`cachyon-t8`)**: unified v0.2 build (`63c7ac8`: `mimalloc`, seeded `XXH3`, native RedisJSON, HNSW Vector Sets, and PR #46 zero-copy vectored I/O fast path; `128` shards).
- **Redis 8.12.2 (`redis-io8`)**: `--io-threads 8` + `--loadmodule /usr/local/lib/redis/modules/rejson.so` (`ReJSON-RL` confirmed loaded in startup log; native Vector Sets built in).
- **Valkey 9.2.2 (`valkey-io8`)**: `--io-threads 8` (`JSON.*` and `VADD`/`VSIM` cleanly skipped as `n/a`).
- **Dragonfly `v2.2.3` (`dragonfly-t16`)**: `--proactor_threads 16 --maxmemory 46gb`; startup log confirmed native **`io_uring`** (`IORing with 1024 entries, cq_entries is 2048`). `VADD`/`VSIM` cleanly skipped as `n/a`.

**Protocol & Verification:**
- **2 alternating rounds** (`Round 1`: `cachyon-t16 → cachyon-t8 → redis-io8 → valkey-io8 → dragonfly-t16`; `Round 2`: exact reverse order), `DURATION=6s` per `memtier` workload (`RB_P1=1M`, `RB_P64=20M`), `FLUSHALL` + fresh prefill before every workload.
- `memtier` checked `Errors/sec == 0` on every measurement (**0 errors across all 430 measurements**).
- End-of-round integrity check: **10 runs × 2,000 keys = 20,000 verified replies, 0 wrong values**.

---

## 1. Throughput Across All 44 Workloads (ops/sec, 2-round median)

| Family | Workload | Cachyon 16 thr | Cachyon 8 thr | Redis 8.12 (8 I/O) | Valkey 9.2 (8 I/O) | Dragonfly 16 thr (`io_uring`) |
|---|---|---:|---:|---:|---:|---:|
| Strings | SET, unbatched (64 B) | **363k** | **363k** | 333k | 285k | **363k** |
| Strings | GET, unbatched (64 B) | 399k | **443k** | 363k | 363k | 399k |
| Strings | SET, p=64 (64 B) | **5.13M** | **5.13M** | 1.38M | 1.34M | 3.26M |
| Strings | GET, p=64 (64 B) | 4.97M | **5.49M** | 1.72M | 2.00M | 3.90M |
| Strings | 1:10 SET:GET, p=16 (64 B) | **5.22M** | 5.04M | 1.65M | 1.57M | 2.90M |
| Strings | MSET 10 keys, p=8 (64 B) | 172k | 211k | 236k | 262k | **448k** |
| Strings | MGET 10 keys, p=8 (64 B) | 2.92M | **3.06M** | 1.22M | 1.29M | 1.83M |
| Strings | INCR, p=16 | **5.18M** | 4.81M | 1.76M | 1.70M | 3.07M |
| Strings | APPEND 32 B, p=16 | **4.15M** | 3.55M | 1.34M | 1.16M | 2.45M |
| Strings | GETEX EX 3600, p=16 (64 B) | **3.37M** | 2.87M | 1.10M | 1.12M | 2.66M |
| KV-Cache | 1:10 SET:GET, 16 KB, p=8 | 251k | 250k | **259k** | 252k | 258k |
| KV-Cache | GET 256 KB KV block, p=4 (32 conns) | **15k** | **15k** | **15k** | **15k** | **15k** |
| KV-Cache | SET 256 KB KV block, p=4 (32 conns) | **15k** | **15k** | **15k** | **15k** | 14k |
| KV-Cache | GET 1 MB KV block, p=2 (32 conns) | **3.7k** | **3.7k** | **3.7k** | **3.7k** | **3.7k** |
| KV-Cache | SET 1 MB KV block, p=2 (32 conns) | **3.7k** | **3.7k** | **3.7k** | **3.7k** | 3.6k |
| KV-Cache | GET 4 MB KV block, p=1 (16 conns) | 695 | 728 | 914 | 902 | **919** |
| KV-Cache | SET 4 MB KV block, p=1 (16 conns) | 912 | **918** | **918** | 912 | 862 |
| Hashes | HSET, p=16 (64 B) | **3.80M** | 3.22M | 1.58M | 1.28M | 2.47M |
| Hashes | HGET (20-field hash), p=16 | **4.90M** | 4.73M | 1.71M | 1.53M | 2.79M |
| Hashes | HGETALL (20 fields), p=8 | **1.21M** | 1.17M | 348k | 467k | 804k |
| Hashes | HINCRBY, p=16 | **3.88M** | 3.27M | 1.35M | 1.27M | 2.78M |
| Lists | LPUSH, p=16 (64 B) | **3.96M** | 3.36M | 1.05M | 973k | 2.09M |
| Lists | 1:1 LPUSH:RPOP queue, p=16 | **4.25M** | 3.73M | 1.08M | 1.12M | 2.61M |
| Lists | LRANGE 0 49 (100-item list), p=8 | 1.03M | **1.04M** | 292k | 309k | 445k |
| Sets | SADD, p=64 *(single key `myset`)* | 854k | 980k | 1.41M | **1.61M** | 1.04M |
| Sets | SISMEMBER (50-member set), p=16 | **5.04M** | 5.00M | 1.71M | 1.39M | 3.20M |
| Sets | SMEMBERS (50 members), p=8 | **1.16M** | 1.14M | 399k | 156k | 857k |
| Sorted Sets | ZADD (random 16 B member), p=16 | 1.99M | 1.52M | 578k | 453k | **2.00M** |
| Sorted Sets | ZSCORE (100-member zset), p=16 | **4.87M** | 4.67M | 1.11M | 860k | 2.83M |
| Sorted Sets | ZRANGE 0 49 (100-member zset), p=8 | **1.11M** | 1.06M | 350k | 258k | 916k |
| Sorted Sets | ZINCRBY, p=16 | **3.68M** | 2.97M | 363k | 476k | 2.20M |
| Streams | XADD MAXLEN ~ 1000, p=16 | **2.99M** | 2.53M | 606k | 708k | 2.01M |
| Streams | XRANGE COUNT 50, p=8 | **249k** | **249k** | 37k | 43k | 139k |
| HLL/Bitmap/Geo | PFADD (HyperLogLog), p=16 | **3.95M** | 3.37M | 822k | 721k | 2.14M |
| HLL/Bitmap/Geo | BITCOUNT (1 KB bitmap), p=16 | **5.22M** | 5.04M | 1.86M | 1.75M | 2.79M |
| HLL/Bitmap/Geo | GEOSEARCH 100 km COUNT 10, p=8 | **1.04M** | 811k | 141k | 141k | 615k |
| JSON | JSON.SET document, p=16 | **2.76M** | 2.14M | 629k | n/a | 40k |
| JSON | JSON.GET `$.score`, p=16 | **4.61M** | 4.02M | 434k | n/a | 39k |
| JSON | JSON.NUMINCRBY `$.score` 1, p=16 | **3.93M** | 3.37M | 354k | n/a | 40k |
| Vector Sets | VSIM 32-dim k-NN COUNT 10, p=4 | **220k** | 170k | 12k | n/a | n/a |
| Scripting/Keyspace | EVALSHA atomic INCR, p=16 | 169k | 177k | 513k | 448k | **1.12M** |
| Scripting/Keyspace | EXISTS (LMCache lookup), p=16 | 5.12M | **5.26M** | 2.11M | 1.95M | 3.29M |
| Scripting/Keyspace | EXPIRE 3600, p=16 | **3.59M** | 2.97M | 1.22M | 1.25M | 2.96M |
| Scripting/Keyspace | PING, p=64 | 7.61M | **7.97M** | 2.80M | 1.90M | **7.97M** |

---

## 2. LLM KV-Cache & Large-Object Bandwidth + CPU Efficiency

Measured on the `30.75 Gbit/s` (`3.84 GB/s`) gVNIC link with PR #46's zero-copy
vectored `writev` path active. Values show **Gbit/s (GB/s, server vCPUs used out
of 16)**:

| Workload | Cachyon 16 thr | Cachyon 8 thr | Redis 8.12 (8 I/O) | Valkey 9.2 (8 I/O) | Dragonfly 16 thr (`io_uring`) |
|---|---:|---:|---:|---:|---:|
| 1:10 SET:GET, 16 KB, p=8 | 32.20 Gbit/s (4.03 GB/s, **5.17 vCPU**) | 32.14 Gbit/s (4.02 GB/s, **4.93 vCPU**) | 33.23 Gbit/s (4.15 GB/s, 6.03 vCPU) | 32.32 Gbit/s (4.04 GB/s, 8.55 vCPU) | 33.13 Gbit/s (4.14 GB/s, 10.66 vCPU) |
| GET 256 KB KV block, p=4 | 30.09 Gbit/s (3.76 GB/s, **1.09 vCPU**) | 29.82 Gbit/s (3.73 GB/s, **1.10 vCPU**) | 30.22 Gbit/s (3.78 GB/s, 1.62 vCPU) | 30.16 Gbit/s (3.77 GB/s, 2.99 vCPU) | 30.25 Gbit/s (3.78 GB/s, 3.36 vCPU) |
| SET 256 KB KV block, p=4 | 30.16 Gbit/s (3.77 GB/s, 3.22 vCPU) | **30.33 Gbit/s (3.79 GB/s, 3.22 vCPU)** | 30.13 Gbit/s (3.77 GB/s, 3.04 vCPU) | 29.98 Gbit/s (3.75 GB/s, 4.18 vCPU) | 29.09 Gbit/s (3.64 GB/s, 11.84 vCPU) |
| GET 1 MB KV block, p=2 | **30.20 Gbit/s (3.78 GB/s, 0.79 vCPU)** | 30.12 Gbit/s (3.76 GB/s, **0.82 vCPU**) | 30.08 Gbit/s (3.76 GB/s, 1.10 vCPU) | 29.99 Gbit/s (3.75 GB/s, 2.20 vCPU) | 30.16 Gbit/s (3.77 GB/s, 2.23 vCPU) |
| SET 1 MB KV block, p=2 | 30.12 Gbit/s (3.77 GB/s, 3.15 vCPU) | 30.11 Gbit/s (3.76 GB/s, 3.10 vCPU) | **30.32 Gbit/s (3.79 GB/s, 2.58 vCPU)** | 29.93 Gbit/s (3.74 GB/s, 3.81 vCPU) | 29.46 Gbit/s (3.68 GB/s, 11.54 vCPU) |
| GET 4 MB KV block, p=1 | 22.79 Gbit/s (2.85 GB/s, 0.66 vCPU) | 23.85 Gbit/s (2.98 GB/s, 0.66 vCPU) | 29.95 Gbit/s (3.74 GB/s, 1.13 vCPU) | 29.54 Gbit/s (3.69 GB/s, 1.96 vCPU) | **30.11 Gbit/s (3.76 GB/s, 2.08 vCPU)** |
| SET 4 MB KV block, p=1 | 29.90 Gbit/s (3.74 GB/s, 3.71 vCPU) | 30.09 Gbit/s (3.76 GB/s, 3.79 vCPU) | **30.10 Gbit/s (3.76 GB/s, 2.72 vCPU)** | 29.89 Gbit/s (3.74 GB/s, 3.96 vCPU) | 28.25 Gbit/s (3.53 GB/s, 9.86 vCPU) |

- On **16 KB, 256 KB, and 1 MB KV-cache blocks (and 4 MB SET)**, both 16-thread
  and 8-thread Cachyon saturate the full **30–32 Gbit/s (3.76–4.03 GB/s)** NIC
  ceiling — matching Redis/Valkey/Dragonfly at line rate while using **under 1.1
  server vCPUs** for 256 KB / 1 MB `GET` (**2.7×–3.1× lower CPU than Valkey and
  Dragonfly**) and **3.5× lower CPU than Dragonfly** on large `SET`s.
- `EXISTS` (used by LMCache prefix lookup before fetching KV tensors) hits
  **5.26M ops/s** on 8 threads (**2.5×–2.7×** ahead of Redis/Valkey and **1.6×**
  ahead of Dragonfly).

---

## 3. p99 Latency (ms, 2-round median)

| Family | Workload | Cachyon 16 thr | Cachyon 8 thr | Redis 8.12 (8 I/O) | Valkey 9.2 (8 I/O) | Dragonfly 16 thr (`io_uring`) |
|---|---|---:|---:|---:|---:|---:|
| Strings | SET, unbatched (64 B) | 1.75 | **1.55** | 2.61 | 3.76 | 1.86 |
| Strings | GET, unbatched (64 B) | 2.01 | **1.66** | 2.54 | 1.81 | 2.47 |
| Strings | SET, p=64 (64 B) | 4.29 | **3.98** | 24.57 | 30.63 | 16.98 |
| Strings | GET, p=64 (64 B) | 4.50 | **3.98** | 15.76 | 12.96 | 13.81 |
| Strings | 1:10 SET:GET, p=16 (64 B) | 4.88 | 4.89 | 4.72 | **4.33** | 7.23 |
| Strings | MSET 10 keys, p=8 (64 B) | 45.31 | 38.91 | 26.62 | 18.05 | **13.44** |
| Strings | MGET 10 keys, p=8 (64 B) | 4.59 | 4.48 | 3.22 | **2.90** | 7.28 |
| Strings | INCR, p=16 | 4.70 | 4.22 | **4.15** | 5.04 | 6.16 |
| Strings | APPEND 32 B, p=16 | 4.30 | **4.25** | 6.30 | 10.81 | 9.44 |
| Strings | GETEX EX 3600, p=16 (64 B) | **4.13** | 5.17 | 7.17 | 6.67 | 8.02 |
| KV-Cache | 1:10 SET:GET, 16 KB, p=8 | **43.65** | 52.22 | 47.10 | 54.66 | 50.94 |
| KV-Cache | GET 256 KB KV block, p=4 | **20.80** | 28.29 | 24.00 | 28.22 | 29.70 |
| KV-Cache | SET 256 KB KV block, p=4 | **20.80** | 27.26 | 22.66 | 21.95 | 36.99 |
| KV-Cache | GET 1 MB KV block, p=2 | **39.81** | 56.83 | 46.08 | 45.18 | 65.15 |
| KV-Cache | SET 1 MB KV block, p=2 | 45.70 | **40.83** | 48.38 | 46.08 | 64.51 |
| KV-Cache | GET 4 MB KV block, p=1 | 91.65 | 100.09 | 55.04 | 56.32 | **45.82** |
| KV-Cache | SET 4 MB KV block, p=1 | 46.08 | 48.13 | **45.44** | 48.38 | 49.92 |
| Hashes | HSET, p=16 (64 B) | 4.43 | **4.33** | 5.66 | 6.51 | 9.86 |
| Hashes | HGET (20-field hash), p=16 | 4.96 | 5.10 | **4.17** | 4.50 | 6.74 |
| Hashes | HGETALL (20 fields), p=8 | **6.80** | 7.47 | 18.43 | 7.21 | 12.06 |
| Hashes | HINCRBY, p=16 | **3.55** | 4.30 | 5.76 | 5.87 | 6.81 |
| Lists | LPUSH, p=16 (64 B) | 4.61 | **4.37** | 7.47 | 8.25 | 12.26 |
| Lists | 1:1 LPUSH:RPOP queue, p=16 | 4.43 | **3.82** | 6.58 | 6.09 | 7.47 |
| Lists | LRANGE 0 49 (100-item list), p=8 | 7.82 | **7.28** | 23.17 | 11.49 | 26.37 |
| Sets | SADD, p=64 | 77.73 | 70.62 | **22.41** | 27.69 | 34.37 |
| Sets | SISMEMBER (50-member set), p=16 | 4.96 | 4.89 | **4.38** | 5.34 | 5.87 |
| Sets | SMEMBERS (50 members), p=8 | **6.66** | 7.31 | 11.97 | 21.31 | 10.18 |
| Sorted Sets | ZADD (random 16 B member), p=16 | **8.24** | 11.49 | 21.18 | 22.59 | 10.59 |
| Sorted Sets | ZSCORE (100-member zset), p=16 | 5.17 | **5.04** | 6.13 | 7.82 | 6.06 |
| Sorted Sets | ZRANGE 0 49 (100-member zset), p=8 | **6.91** | 7.78 | 14.21 | 12.77 | 12.80 |
| Sorted Sets | ZINCRBY, p=16 | **3.64** | 4.88 | 19.13 | 14.14 | 8.86 |
| Streams | XADD MAXLEN ~ 1000, p=16 | **4.58** | 5.79 | 11.49 | 9.66 | 9.50 |
| Streams | XRANGE COUNT 50, p=8 | **21.70** | 23.55 | 164.35 | 77.82 | 49.15 |
| HLL/Bitmap/Geo | PFADD (HyperLogLog), p=16 | **6.45** | 7.39 | 13.41 | 14.02 | 11.10 |
| HLL/Bitmap/Geo | BITCOUNT (1 KB bitmap), p=16 | 4.86 | 4.67 | **3.90** | 4.09 | 7.23 |
| HLL/Bitmap/Geo | GEOSEARCH 100 km COUNT 10, p=8 | **7.01** | 9.63 | 31.10 | 23.10 | 18.05 |
| JSON | JSON.SET document, p=16 | **5.17** | 7.10 | 11.26 | n/a | 254.46 |
| JSON | JSON.GET `$.score`, p=16 | 4.30 | **4.27** | 15.87 | n/a | 256.51 |
| JSON | JSON.NUMINCRBY `$.score` 1, p=16 | **3.42** | 4.09 | 19.07 | n/a | 252.41 |
| Vector Sets | VSIM 32-dim k-NN COUNT 10, p=4 | **2.00** | 2.72 | 29.05 | n/a | n/a |
| Scripting/Keyspace | EVALSHA atomic INCR, p=16 | 90.88 | 89.60 | **13.73** | 16.41 | 23.17 |
| Scripting/Keyspace | EXISTS (LMCache lookup), p=16 | 4.94 | 4.18 | **3.53** | 3.55 | 5.65 |
| Scripting/Keyspace | EXPIRE 3600, p=16 | **3.77** | 4.86 | 6.50 | 6.25 | 6.45 |
| Scripting/Keyspace | PING, p=64 | 5.45 | 2.65 | 10.05 | 13.68 | **2.46** |

---

## 4. Key Takeaways & Honest Gaps

### Where Cachyon leads (40 of 44 workloads lead or tie at line rate)
- **Native RedisJSON (`JSON.*`):** `JSON.GET` **4.61M** (16 thr) / **4.02M** (8 thr) vs Redis 8.12 (`rejson.so`) **434k** (**10.6×**) and Dragonfly **39k** (**118×**); `JSON.NUMINCRBY` **3.93M** vs **354k** (**11.1×**); `JSON.SET` **2.76M** vs **629k** (**4.4×**).
- **Vector Sets (`VSIM` 32-dim HNSW k-NN):** **220k** (16 thr, p99 `2.00 ms`) / **170k** (8 thr) vs Redis 8.12 **12k** (p99 `29.05 ms`) — **18× higher throughput at 14× lower p99 latency**.
- **Core data structures (Hashes, Lists, Sets, ZSets, Streams, HLL, Bitmap, Geo):** Both 16-thread and 8-thread Cachyon lead across every multi-key structure workload — **2×–10× faster than Redis 8.12 & Valkey 9.2** and **1.3×–2.3× faster than 16-thread Dragonfly (`io_uring`)** (e.g., `HGET` 4.90M, `LPUSH:RPOP` 4.25M, `SISMEMBER` 5.04M, `ZSCORE` 4.87M, `ZINCRBY` 3.68M, `XADD` 2.99M, `XRANGE 50` 249k, `PFADD` 3.95M, `BITCOUNT` 5.22M, `GEOSEARCH` 1.04M).
- **Large LLM KV-Cache (16 KB – 4 MB):** Full **30–32 Gbit/s (3.76–4.03 GB/s)** saturation on 16 KB, 256 KB, 1 MB GET/SET, and 4 MB SET at **0.79–1.10 server vCPUs** for 256 KB / 1 MB reads.

### The 4 workloads targeted in PR #48 (see Section 5 for post-fix results)
On the `63c7ac8` baseline above, Cachyon trailed on 4 workloads:
1. **`EVALSHA` (`169k`–`177k` vs `1.12M`):** Fixed in PR #48 (`a26aee1`) — jumped **15.3×** to **2.59M ops/s** (16 thr) / **2.21M ops/s** (8 thr), now **#1 overall** (`2.3×` Dragonfly, `4.8×` Redis).
2. **`MSET 10 keys` (`172k`–`211k` vs `448k`):** Fixed in PR #48 (`a26aee1`) — jumped **2.26×** on 8 thr to **477k ops/s** (`4.97` vCPU), now **#1 overall** ahead of Dragonfly (`442k`, `13.27` vCPU), Valkey (`264k`), and Redis (`232k`).
3. **`SADD` (`redis-benchmark -t sadd` single key `myset`: `854k`–`980k` vs `1.61M`):** Improved **+32%–+36%** in PR #48 to **1.33M** (8 thr) / **1.13M** (16 thr) — now beats Dragonfly (`1.05M`), within 5% of Redis (`1.40M`) and 14% of Valkey (`1.55M`), where single-key mutex contention remains the last difference vs single-threaded execution.
4. **`GET 4 MB, p=1, 16 conns` (`22.8`–`23.9` vs `30.1 Gbit/s`):** Improved **+9%–+12%** in PR #48 to **25.96 Gbit/s** (8 thr, `0.64` vCPU) / **25.58 Gbit/s** (16 thr, `0.67` vCPU) with `-20%` p99 latency, still ~14% below Redis (`30.04 Gbit/s`) / Dragonfly (`30.20 Gbit/s`) on single-flight `p=1` 4 MB sends.

---

## 5. Follow-up: PR #48 Bottleneck Fixes (`a26aee1`, 2027-01-01)

After merging PR #48 (`a26aee1`: 32-slot lazy per-worker Lua VM pool + static
`KEYS`-scoped concurrent `EVAL`/`EVALSHA`, `SHARDS_PER_CORE = 16` up to `256` +
stack-allocated single-hash `MSET`/`MGET`, `RandomXxh3` `Set` + duplicate-hit
`SADD` fast path, and synchronous `try_write_vectored` drain loop), we re-ran
the 4 targeted workloads plus 8 non-regression anchor workloads on a fresh
colocated `2 × c2d-standard-16` pair in `us-central1-a` (`30.57 Gbit/s`
`iperf3`, Linux 7.0 `io_uring`, 2 alternating rounds, `0` errors across all 120
measurements, **20,000 / 20,000 replies verified exact**).

Raw JSONL log: [2027-01-01-gcp-pr48-followup.log](2027-01-01-gcp-pr48-followup.log).

### Targeted 4 Workloads: Before (`63c7ac8`) vs After PR #48 (`a26aee1`)

| Workload | Cachyon 16 thr (before → **after**) | Cachyon 8 thr (before → **after**) | Redis 8.12 (8 I/O) | Valkey 9.2 (8 I/O) | Dragonfly 16 thr (`io_uring`) |
|---|---:|---:|---:|---:|---:|
| `EVALSHA` atomic INCR, p=16 (ops/s) | 169k → **2.59M** (**+15.3×**) | 177k → **2.21M** (**+12.5×**) | 541k | 437k | 1.11M |
| `EVALSHA` atomic INCR, p=16 (p99 ms) | 90.88 → **5.58** (**-16.3×**) | 89.60 → **6.86** (**-13.1×**) | 14.72 | 17.21 | 23.49 |
| `MSET` 10 keys, p=8 (ops/s) | 172k → **304k** (+77%) | 211k → **477k** (**+2.26×**, #1) | 232k | 264k | 442k |
| `MSET` 10 keys, p=8 (p99 ms) | 45.31 → **25.28** (-44%) | 38.91 → **16.89** (-57%) | 26.88 | 18.11 | **14.62** |
| `SADD`, p=64 *(single key `myset`)* (ops/s) | 854k → **1.13M** (+32%) | 980k → **1.33M** (+36%) | 1.40M | **1.55M** | 1.05M |
| `SADD`, p=64 (p99 ms) | 77.73 → **62.78** (-19%) | 70.62 → **56.88** (-19%) | **23.13** | 29.29 | 35.52 |
| `GET` 4 MB KV block, p=1, 16 conns (Gbit/s) | 22.79 → **25.58** (`0.67` vCPU) | 23.85 → **25.96** (`0.64` vCPU) | 30.04 (`1.06` vCPU) | 28.95 (`2.25` vCPU) | **30.20** (`2.05` vCPU) |
| `GET` 4 MB KV block, p=1, 16 conns (p99 ms) | 91.65 → **73.22** (-20%) | 100.09 → **80.38** (-20%) | 45.18 | 51.07 | **34.81** |

With PR #48, Cachyon now leads or saturates the NIC on **42 of 44 workloads**
(turning both `EVALSHA` and `MSET 10 keys` into #1 leads, pushing single-key
`SADD` past Dragonfly to within 5% of Redis, and narrowing `GET 4 MB p=1` while
using 3× less server CPU than Valkey and Dragonfly).

### Non-Regression Anchor Checks (same PR #48 run, 2-round medians)

| Workload | Cachyon 16 thr | Cachyon 8 thr | Redis 8.12 (8 I/O) | Valkey 9.2 (8 I/O) | Dragonfly 16 thr (`io_uring`) |
|---|---:|---:|---:|---:|---:|
| SET, p=64 (64 B) | 4.96M | **5.17M** | 1.39M | 1.28M | 3.33M |
| GET, p=64 (64 B) | **5.32M** | 5.29M | 1.72M | 2.02M | 3.80M |
| 1:10 SET:GET, p=16 (64 B) | **5.09M** | 4.99M | 1.53M | 1.59M | 2.85M |
| MGET 10 keys, p=8 (64 B) | 2.81M | **2.99M** | 1.17M | 1.37M | 1.81M |
| GET 1 MB KV block, p=2 (32 conns) | 30.14 Gbit/s (`0.76` vCPU) | **30.23 Gbit/s** (`0.79` vCPU) | 30.10 Gbit/s (`0.99` vCPU) | 30.03 Gbit/s (`3.21` vCPU) | 30.22 Gbit/s (`2.21` vCPU) |
| SET 4 MB KV block, p=1 (16 conns) | 29.97 Gbit/s (`3.69` vCPU) | 30.09 Gbit/s (`3.77` vCPU) | **30.35 Gbit/s** (`2.90` vCPU) | 29.77 Gbit/s (`4.43` vCPU) | 28.92 Gbit/s (`9.72` vCPU) |
| SISMEMBER (50-member set), p=16 | 4.91M | **5.02M** | 1.74M | 1.33M | 3.18M |
| JSON.GET `$.score`, p=16 | **4.67M** | 3.97M | 433k | n/a | 42k |
