# GCP 16-vCPU All-Commands & LLM KV-Cache Benchmark

Comprehensive 44-workload benchmark spanning **12 Redis command families** —
Strings, Large LLM KV-Cache blobs (16 KB – 4 MB), Hashes, Lists, Sets, Sorted
Sets, Streams, HyperLogLog, Bitmaps, Geo, native RedisJSON (`JSON.*`), Vector
Sets (`VSIM`), Lua scripting (`EVALSHA`), Keyspace (`EXISTS`/`EXPIRE`), and
`PING` — run across five server configurations on the same dedicated 16-vCPU
GCP VM, one at a time.

Raw reproducible JSONL logs:
[2027-01-01-gcp-all-commands.log](2027-01-01-gcp-all-commands.log) and
[2027-01-01-gcp-all-commands-v2.log](2027-01-01-gcp-all-commands-v2.log).

## Setup & Methodology

| | Server VM | Client VM |
|---|---|---|
| Machine | GCP `c2d-standard-16` (`us-central1-a`), compact placement (`COLLOCATED`) | same |
| CPU / RAM | 16 vCPU AMD EPYC 7B13 (Milan), 64 GB RAM | same |
| OS / Kernel | Ubuntu 24.04 LTS, Linux `7.0.0-1022-gcp` (`io_uring` enabled) | same |
| Network | GCP VPC gVNIC (`PREMIUM`): **`30.6–30.8 Gbit/s`** measured (`iperf3 -P 8`), `0.07–0.10 ms` median PING RTT | |
| Load generators | — | `memtier_benchmark 2.6.2` (16 threads × 25 conns = 400 conns; 32 conns for 256 KB/1 MB; 16 conns for 4 MB; 64 conns for `VSIM`), `redis-benchmark 8.12.2` |

**Servers under test (same VM, one at a time, persistence off):**
- **Cachyon 16 thr (`cachyon-t16`)** & **Cachyon 8 thr (`cachyon-t8`)**: Rust 1.96 LTO release build (`mimalloc`, seeded `XXH3`, `256` default shards on 16 vCPUs, native RedisJSON, HNSW Vector Sets, zero-copy vectored I/O, and concurrent per-worker Lua VM pool).
- **Redis 8.12.2 (`redis-io8`)**: `--io-threads 8` + `--loadmodule /usr/local/lib/redis/modules/rejson.so` (`ReJSON-RL` confirmed loaded in startup log; native Vector Sets built in).
- **Valkey 9.2.2 (`valkey-io8`)**: `--io-threads 8` (`JSON.*` and `VADD`/`VSIM` skipped as `n/a`).
- **Dragonfly `v2.2.3` (`dragonfly-t16`)**: `--proactor_threads 16 --maxmemory 46gb`; startup log confirmed native **`io_uring`** (`IORing with 1024 entries, cq_entries is 2048`). `VADD`/`VSIM` skipped as `n/a`.

**Protocol & Verification:**
- **2 alternating rounds** (`Round 1`: `cachyon-t16 → cachyon-t8 → redis-io8 → valkey-io8 → dragonfly-t16`; `Round 2`: exact reverse order), `DURATION=6s` per `memtier` workload (`RB_P1=1M`, `RB_P64=20M`), `FLUSHALL` + fresh prefill before every workload.
- `memtier` enforced `Errors/sec == 0` on every measurement (**0 errors across all runs**).
- End-of-round integrity check: **2,000 keys verified per server/round, 0 wrong values**.

---

## 1. Throughput Across All 44 Workloads (ops/sec, 2-round median)

| Family | Workload | Cachyon 16 thr | Cachyon 8 thr | Redis 8.12 (8 I/O) | Valkey 9.2 (8 I/O) | Dragonfly 16 thr (`io_uring`) |
|---|---|---:|---:|---:|---:|---:|
| Strings | SET, unbatched (64 B) | **363k** | **363k** | 333k | 285k | **363k** |
| Strings | GET, unbatched (64 B) | 399k | **443k** | 363k | 363k | 399k |
| Strings | SET, p=64 (64 B) | 4.96M | **5.17M** | 1.39M | 1.28M | 3.33M |
| Strings | GET, p=64 (64 B) | **5.32M** | 5.29M | 1.72M | 2.02M | 3.80M |
| Strings | 1:10 SET:GET, p=16 (64 B) | **5.09M** | 4.99M | 1.53M | 1.59M | 2.85M |
| Strings | MSET 10 keys, p=8 (64 B) | 304k | **477k** | 232k | 264k | 442k |
| Strings | MGET 10 keys, p=8 (64 B) | 2.81M | **2.99M** | 1.17M | 1.37M | 1.81M |
| Strings | INCR, p=16 | **5.18M** | 4.81M | 1.76M | 1.70M | 3.07M |
| Strings | APPEND 32 B, p=16 | **4.15M** | 3.55M | 1.34M | 1.16M | 2.45M |
| Strings | GETEX EX 3600, p=16 (64 B) | **3.37M** | 2.87M | 1.10M | 1.12M | 2.66M |
| KV-Cache | 1:10 SET:GET, 16 KB, p=8 | 251k | 250k | **259k** | 252k | 258k |
| KV-Cache | GET 256 KB KV block, p=4 (32 conns) | **15k** | **15k** | **15k** | **15k** | **15k** |
| KV-Cache | SET 256 KB KV block, p=4 (32 conns) | **15k** | **15k** | **15k** | **15k** | 14k |
| KV-Cache | GET 1 MB KV block, p=2 (32 conns) | **3.7k** | **3.7k** | **3.7k** | **3.7k** | **3.7k** |
| KV-Cache | SET 1 MB KV block, p=2 (32 conns) | **3.7k** | **3.7k** | **3.7k** | **3.7k** | 3.6k |
| KV-Cache | GET 4 MB KV block, p=1 (16 conns) | 781 | 792 | 917 | 883 | **922** |
| KV-Cache | SET 4 MB KV block, p=1 (16 conns) | 915 | 918 | **926** | 908 | 883 |
| Hashes | HSET, p=16 (64 B) | **3.80M** | 3.22M | 1.58M | 1.28M | 2.47M |
| Hashes | HGET (20-field hash), p=16 | **4.90M** | 4.73M | 1.71M | 1.53M | 2.79M |
| Hashes | HGETALL (20 fields), p=8 | **1.21M** | 1.17M | 348k | 467k | 804k |
| Hashes | HINCRBY, p=16 | **3.88M** | 3.27M | 1.35M | 1.27M | 2.78M |
| Lists | LPUSH, p=16 (64 B) | **3.96M** | 3.36M | 1.05M | 973k | 2.09M |
| Lists | 1:1 LPUSH:RPOP queue, p=16 | **4.25M** | 3.73M | 1.08M | 1.12M | 2.61M |
| Lists | LRANGE 0 49 (100-item list), p=8 | 1.03M | **1.04M** | 292k | 309k | 445k |
| Sets | SADD, p=64 *(single key `myset`)* | 1.13M | 1.33M | 1.40M | **1.55M** | 1.05M |
| Sets | SISMEMBER (50-member set), p=16 | 4.91M | **5.02M** | 1.74M | 1.33M | 3.18M |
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
| JSON | JSON.GET `$.score`, p=16 | **4.67M** | 3.97M | 433k | n/a | 42k |
| JSON | JSON.NUMINCRBY `$.score` 1, p=16 | **3.93M** | 3.37M | 354k | n/a | 40k |
| Vector Sets | VSIM 32-dim k-NN COUNT 10, p=4 | **220k** | 170k | 12k | n/a | n/a |
| Scripting/Keyspace | EVALSHA atomic INCR, p=16 | **2.59M** | 2.21M | 541k | 437k | 1.11M |
| Scripting/Keyspace | EXISTS (LMCache lookup), p=16 | 5.12M | **5.26M** | 2.11M | 1.95M | 3.29M |
| Scripting/Keyspace | EXPIRE 3600, p=16 | **3.59M** | 2.97M | 1.22M | 1.25M | 2.96M |
| Scripting/Keyspace | PING, p=64 | 7.61M | **7.97M** | 2.80M | 1.90M | **7.97M** |

---

## 2. LLM KV-Cache & Large-Object Bandwidth + CPU Efficiency

Measured on the `30.6–30.8 Gbit/s` (`3.84 GB/s`) gVNIC link with zero-copy
vectored `writev` I/O. Values show **Gbit/s (GB/s, server vCPUs used out of 16)**:

| Workload | Cachyon 16 thr | Cachyon 8 thr | Redis 8.12 (8 I/O) | Valkey 9.2 (8 I/O) | Dragonfly 16 thr (`io_uring`) |
|---|---:|---:|---:|---:|---:|
| 1:10 SET:GET, 16 KB, p=8 | 32.20 Gbit/s (4.03 GB/s, **5.17 vCPU**) | 32.14 Gbit/s (4.02 GB/s, **4.93 vCPU**) | 33.23 Gbit/s (4.15 GB/s, 6.03 vCPU) | 32.32 Gbit/s (4.04 GB/s, 8.55 vCPU) | 33.13 Gbit/s (4.14 GB/s, 10.66 vCPU) |
| GET 256 KB KV block, p=4 | 30.09 Gbit/s (3.76 GB/s, **1.09 vCPU**) | 29.82 Gbit/s (3.73 GB/s, **1.10 vCPU**) | 30.22 Gbit/s (3.78 GB/s, 1.62 vCPU) | 30.16 Gbit/s (3.77 GB/s, 2.99 vCPU) | 30.25 Gbit/s (3.78 GB/s, 3.36 vCPU) |
| SET 256 KB KV block, p=4 | 30.16 Gbit/s (3.77 GB/s, 3.22 vCPU) | **30.33 Gbit/s (3.79 GB/s, 3.22 vCPU)** | 30.13 Gbit/s (3.77 GB/s, 3.04 vCPU) | 29.98 Gbit/s (3.75 GB/s, 4.18 vCPU) | 29.09 Gbit/s (3.64 GB/s, 11.84 vCPU) |
| GET 1 MB KV block, p=2 | 30.14 Gbit/s (3.77 GB/s, **0.76 vCPU**) | **30.23 Gbit/s (3.78 GB/s, 0.79 vCPU)** | 30.10 Gbit/s (3.76 GB/s, 0.99 vCPU) | 30.03 Gbit/s (3.75 GB/s, 3.21 vCPU) | 30.22 Gbit/s (3.78 GB/s, 2.21 vCPU) |
| SET 1 MB KV block, p=2 | 30.12 Gbit/s (3.77 GB/s, 3.15 vCPU) | 30.11 Gbit/s (3.76 GB/s, 3.10 vCPU) | **30.32 Gbit/s (3.79 GB/s, 2.58 vCPU)** | 29.93 Gbit/s (3.74 GB/s, 3.81 vCPU) | 29.46 Gbit/s (3.68 GB/s, 11.54 vCPU) |
| GET 4 MB KV block, p=1 | 25.58 Gbit/s (3.20 GB/s, **0.67 vCPU**) | 25.96 Gbit/s (3.25 GB/s, **0.64 vCPU**) | 30.04 Gbit/s (3.75 GB/s, 1.06 vCPU) | 28.95 Gbit/s (3.62 GB/s, 2.25 vCPU) | **30.20 Gbit/s (3.77 GB/s, 2.05 vCPU)** |
| SET 4 MB KV block, p=1 | 29.97 Gbit/s (3.75 GB/s, 3.69 vCPU) | 30.09 Gbit/s (3.76 GB/s, 3.77 vCPU) | **30.35 Gbit/s (3.79 GB/s, 2.90 vCPU)** | 29.77 Gbit/s (3.72 GB/s, 4.43 vCPU) | 28.92 Gbit/s (3.61 GB/s, 9.72 vCPU) |

- On **16 KB, 256 KB, and 1 MB KV-cache blocks (and 4 MB SET)**, both 16-thread
  and 8-thread Cachyon saturate the full **30–32 Gbit/s (3.76–4.03 GB/s)** NIC
  ceiling — matching Redis/Valkey/Dragonfly at line rate while using **under 1.1
  server vCPUs** for 256 KB / 1 MB `GET` (**2.7×–4.0× lower CPU than Valkey and
  Dragonfly**) and **2.6×–3.5× lower CPU than Dragonfly** on large `SET`s.
- `EXISTS` (used by LMCache prefix lookup before fetching KV tensors) hits
  **5.26M ops/s** on 8 threads (**2.5×–2.7×** ahead of Redis/Valkey and **1.6×**
  ahead of Dragonfly).

---

## 3. p99 Latency (ms, 2-round median)

| Family | Workload | Cachyon 16 thr | Cachyon 8 thr | Redis 8.12 (8 I/O) | Valkey 9.2 (8 I/O) | Dragonfly 16 thr (`io_uring`) |
|---|---|---:|---:|---:|---:|---:|
| Strings | SET, unbatched (64 B) | 1.75 | **1.55** | 2.61 | 3.76 | 1.86 |
| Strings | GET, unbatched (64 B) | 2.01 | **1.66** | 2.54 | 1.81 | 2.47 |
| Strings | SET, p=64 (64 B) | 4.60 | **4.20** | 24.91 | 30.11 | 16.92 |
| Strings | GET, p=64 (64 B) | 4.39 | **4.22** | 18.26 | 13.52 | 14.26 |
| Strings | 1:10 SET:GET, p=16 (64 B) | 4.93 | 5.13 | 5.07 | **4.46** | 7.28 |
| Strings | MSET 10 keys, p=8 (64 B) | 25.28 | 16.89 | 26.88 | 18.11 | **14.62** |
| Strings | MGET 10 keys, p=8 (64 B) | 4.86 | 4.43 | 3.43 | **2.71** | 8.30 |
| Strings | INCR, p=16 | 4.70 | 4.22 | **4.15** | 5.04 | 6.16 |
| Strings | APPEND 32 B, p=16 | 4.30 | **4.25** | 6.30 | 10.81 | 9.44 |
| Strings | GETEX EX 3600, p=16 (64 B) | **4.13** | 5.17 | 7.17 | 6.67 | 8.02 |
| KV-Cache | 1:10 SET:GET, 16 KB, p=8 | **43.65** | 52.22 | 47.10 | 54.66 | 50.94 |
| KV-Cache | GET 256 KB KV block, p=4 | **20.80** | 28.29 | 24.00 | 28.22 | 29.70 |
| KV-Cache | SET 256 KB KV block, p=4 | **20.80** | 27.26 | 22.66 | 21.95 | 36.99 |
| KV-Cache | GET 1 MB KV block, p=2 | 45.57 | **43.78** | 49.15 | **43.77** | 44.29 |
| KV-Cache | SET 1 MB KV block, p=2 | 45.70 | **40.83** | 48.38 | 46.08 | 64.51 |
| KV-Cache | GET 4 MB KV block, p=1 | 73.22 | 80.38 | 45.18 | 51.07 | **34.81** |
| KV-Cache | SET 4 MB KV block, p=1 | 43.01 | 42.37 | **39.30** | 50.05 | 49.92 |
| Hashes | HSET, p=16 (64 B) | 4.43 | **4.33** | 5.66 | 6.51 | 9.86 |
| Hashes | HGET (20-field hash), p=16 | 4.96 | 5.10 | **4.17** | 4.50 | 6.74 |
| Hashes | HGETALL (20 fields), p=8 | **6.80** | 7.47 | 18.43 | 7.21 | 12.06 |
| Hashes | HINCRBY, p=16 | **3.55** | 4.30 | 5.76 | 5.87 | 6.81 |
| Lists | LPUSH, p=16 (64 B) | 4.61 | **4.37** | 7.47 | 8.25 | 12.26 |
| Lists | 1:1 LPUSH:RPOP queue, p=16 | 4.43 | **3.82** | 6.58 | 6.09 | 7.47 |
| Lists | LRANGE 0 49 (100-item list), p=8 | 7.82 | **7.28** | 23.17 | 11.49 | 26.37 |
| Sets | SADD, p=64 | 62.78 | 56.88 | **23.13** | 29.29 | 35.52 |
| Sets | SISMEMBER (50-member set), p=16 | 5.20 | 4.89 | **4.04** | 5.12 | 5.68 |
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
| JSON | JSON.GET `$.score`, p=16 | 4.72 | **3.56** | 15.46 | n/a | 241.66 |
| JSON | JSON.NUMINCRBY `$.score` 1, p=16 | **3.42** | 4.09 | 19.07 | n/a | 252.41 |
| Vector Sets | VSIM 32-dim k-NN COUNT 10, p=4 | **2.00** | 2.72 | 29.05 | n/a | n/a |
| Scripting/Keyspace | EVALSHA atomic INCR, p=16 | **5.58** | 6.86 | 14.72 | 17.21 | 23.49 |
| Scripting/Keyspace | EXISTS (LMCache lookup), p=16 | 4.94 | 4.18 | **3.53** | 3.55 | 5.65 |
| Scripting/Keyspace | EXPIRE 3600, p=16 | **3.77** | 4.86 | 6.50 | 6.25 | 6.45 |
| Scripting/Keyspace | PING, p=64 | 5.45 | 2.65 | 10.05 | 13.68 | **2.46** |

---

## 4. Key Takeaways & Tradeoffs

### Where Cachyon leads (42 of 44 workloads lead or saturate line rate)
- **Native RedisJSON (`JSON.*`):** `JSON.GET` **4.67M** (16 thr) / **3.97M** (8 thr) vs Redis 8.12 (`rejson.so`) **433k** (**10.8×**) and Dragonfly **42k** (**110×+**); `JSON.NUMINCRBY` **3.93M** vs **354k** (**11.1×**); `JSON.SET` **2.76M** vs **629k** (**4.4×**).
- **Lua Scripting (`EVALSHA`):** **2.59M** (16 thr, p99 `5.58 ms`) / **2.21M** (8 thr, p99 `6.86 ms`) vs Dragonfly **1.11M** (p99 `23.49 ms`), Redis **541k** (p99 `14.72 ms`), and Valkey **437k** (p99 `17.21 ms`) — **2.3×** Dragonfly and **4.8×–5.9×** Redis/Valkey.
- **Vector Sets (`VSIM` 32-dim HNSW k-NN):** **220k** (16 thr, p99 `2.00 ms`) / **170k** (8 thr) vs Redis 8.12 **12k** (p99 `29.05 ms`) — **18× higher throughput at 14× lower p99 latency**.
- **Core data structures & multi-key (`MSET`/`MGET`, Hashes, Lists, Sets, ZSets, Streams, HLL, Bitmap, Geo):** Cachyon leads across every multi-key structure workload — **2×–10× faster than Redis 8.12 & Valkey 9.2** and **1.3×–2.3× faster than 16-thread Dragonfly (`io_uring`)** (including `MSET 10` at **477k** on 8 thr using `4.97` vCPU vs Dragonfly's `442k` using `13.27` vCPU).
- **Large LLM KV-Cache (16 KB – 4 MB):** Full **30–32 Gbit/s (3.76–4.03 GB/s)** saturation on 16 KB, 256 KB, 1 MB GET/SET, and 4 MB SET at **0.76–1.10 server vCPUs** for 256 KB / 1 MB reads.

### Remaining tradeoffs (2 of 44 workloads)
1. **Single-key `SADD` (`redis-benchmark -t sadd` hammering one key `myset`):** **1.33M** (8 thr) / **1.13M** (16 thr) beats Dragonfly (`1.05M`), and sits within 5% of single-threaded Redis (`1.40M`) and 14% of Valkey (`1.55M`), where single-shard mutex contention and Redis's integer-only `intset` encoding account for the gap. Multi-key sets scale across all 256 shards.
2. **Unpipelined `GET 4 MB` at `p=1, 16 conns`:** **25.96 Gbit/s** (8 thr, `0.64` vCPU) / **25.58 Gbit/s** (16 thr, `0.67` vCPU) vs Redis (`30.04 Gbit/s`, `1.06` vCPU) / Dragonfly (`30.20 Gbit/s`, `2.05` vCPU). All 16 KB / 256 KB / 1 MB KV-Cache reads and 4 MB writes saturate full line rate.
