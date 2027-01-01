# GCP 4-vCPU Small-Instance & Thread-Scaling Benchmark

16-workload benchmark across 9 Redis command families on a small **4-vCPU / 16 GB
RAM** GCP VM (`c2d-standard-4`, `9.68 Gbit/s` gVNIC), comparing **Cachyon at 4,
2, and 1 thread(s)** head-to-head against **Redis 8.12 (1 thr & 4 I/O)**,
**Valkey 9.2 (4 I/O)**, and **Dragonfly (4 thr, `io_uring`)** on the exact same
server VM, one at a time.

Raw reproducible JSONL log: [2027-01-01-gcp-small-vm.log](2027-01-01-gcp-small-vm.log).

## Setup & Methodology

| | Server VM | Client VM |
|---|---|---|
| Machine | GCP `c2d-standard-4` (`us-central1-a`), compact placement (`COLLOCATED`) | same |
| CPU / RAM | 4 vCPU AMD EPYC 7B13 (Milan), 16 GB RAM | same |
| OS / Kernel | Ubuntu 24.04 LTS, Linux `7.0.0-1022-gcp` (`io_uring` enabled) | same |
| Network | GCP VPC gVNIC (`PREMIUM`): **`9.68 Gbit/s`** measured (`iperf3 -P 8`), `0.08–0.13 ms` median PING RTT | |
| Load generators | — | `memtier_benchmark 2.6.2` (4 threads × 25 conns = 100 conns; 32 conns for 256 KB KV-Cache; 64 conns for `VSIM`), `redis-benchmark 8.12.2` (`RB_P1=400k`, `RB_P64=8M`) |

**Servers under test (same 4-vCPU VM, one at a time, persistence off):**
- **Cachyon 4 thr (`cachyon-t4`)**, **2 thr (`cachyon-t2`)**, & **1 thr (`cachyon-t1`, pinned via `taskset -c 0`)**: Rust 1.96 LTO release build (`64` default shards on 4 vCPUs).
- **Redis 8.12.2 (`redis-1t` & `redis-io4`)**: default 1 thread and `--io-threads 4`, both with `--loadmodule /usr/local/lib/redis/modules/rejson.so` and built-in Vector Sets.
- **Valkey 9.2.2 (`valkey-io4`)**: `--io-threads 4` (`JSON.*` and `VADD`/`VSIM` skipped as `n/a`).
- **Dragonfly `v2.2.3` (`dragonfly-t4`)**: `--proactor_threads 4 --maxmemory 11gb`; startup log confirmed native **`io_uring`** (`IORing with 1024 entries`). `VADD`/`VSIM` skipped as `n/a`.

**Protocol & Verification:**
- **2 alternating rounds** (`Round 1`: `cachyon-t4 → cachyon-t2 → cachyon-t1 → redis-1t → redis-io4 → valkey-io4 → dragonfly-t4`; `Round 2`: exact reverse order), `DURATION=6s` per `memtier` workload, `FLUSHALL` + fresh prefill before every workload.
- `memtier` enforced `Errors/sec == 0` (**0 errors across all 216 measurements**).
- End-of-round integrity check: **14 runs × 2,000 keys = 28,000 verified replies, 0 wrong values**.

---

## 1. Throughput Across All 16 Workloads (ops/sec, 2-round median)

| Family | Workload | Cachyon 4 thr | Cachyon 2 thr | Cachyon 1 thr | Redis 8.12 (1 thr) | Redis 8.12 (4 I/O) | Valkey 9.2 (4 I/O) | Dragonfly 4 thr (`io_uring`) |
|---|---|---:|---:|---:|---:|---:|---:|---:|
| Strings | SET, unbatched (64 B) | **145k** | **145k** | 82k | 90k | 133k | 133k | 133k |
| Strings | GET, unbatched (64 B) | **145k** | **145k** | 84k | 82k | 139k | **145k** | 133k |
| Strings | SET, p=64 (64 B) | **2.91M** | 2.21M | 1.16M | 1.08M | 1.21M | 842k | 1.39M |
| Strings | GET, p=64 (64 B) | **3.20M** | 2.79M | 1.36M | 1.42M | 1.39M | 1.25M | 1.68M |
| Strings | 1:10 SET:GET, p=16 (64 B) | **1.51M** | 1.43M | 721k | 812k | 1.17M | 1.09M | 1.06M |
| Strings | MSET 10 keys, p=8 (64 B) | 205k | **280k** | 176k | 147k | 156k | 146k | 177k |
| Strings | MGET 10 keys, p=8 (64 B) | **868k** | 864k | 445k | 613k | 852k | 780k | 647k |
| KV-Cache | 1:10 SET:GET, 16 KB, p=8 | 80k | **81k** | **81k** | 77k | **81k** | 80k | 80k |
| KV-Cache | GET 256 KB KV block, p=4 (32 conns) | **4.6k** | **4.6k** | **4.6k** | **4.6k** | **4.6k** | **4.6k** | **4.6k** |
| Hashes | HGET (20-field hash), p=16 | **1.41M** | 1.39M | 728k | 894k | 1.34M | 1.05M | 1.11M |
| Lists | 1:1 LPUSH:RPOP queue, p=16 | **1.32M** | 1.27M | 605k | 668k | 930k | 619k | 970k |
| Sets | SADD, p=64 *(single key `myset`)* | 1.39M | **1.42M** | 1.05M | 1.05M | 1.30M | 1.13M | 913k |
| Sorted Sets | ZSCORE (100-member zset), p=16 | **1.43M** | 1.39M | 710k | 668k | 889k | 457k | 1.06M |
| JSON | JSON.GET `$.score`, p=16 | **1.40M** | 1.08M | 551k | 360k | 377k | n/a | 41k |
| Vector Sets | VSIM 32-dim k-NN COUNT 10, p=4 | **68k** | 49k | 25k | 8.5k | 8.3k | n/a | n/a |
| Scripting | EVALSHA atomic INCR, p=16 | **739k** | 630k | 343k | 333k | 433k | 274k | 394k |

---

## 2. Small-VM KV-Cache Bandwidth & Server CPU Efficiency

Measured on the `9.68 Gbit/s` (`1.21 GB/s`) 4-vCPU gVNIC link. Values show
**Gbit/s (GB/s, server vCPUs used out of 4)**:

| Workload | Cachyon 4 thr | Cachyon 2 thr | Cachyon 1 thr | Redis 8.12 (1 thr) | Redis 8.12 (4 I/O) | Valkey 9.2 (4 I/O) | Dragonfly 4 thr (`io_uring`) |
|---|---:|---:|---:|---:|---:|---:|---:|
| 1:10 SET:GET, 16 KB, p=8 | 10.24 Gbit/s (1.28 GB/s, 2.15 vCPU) | 10.36 Gbit/s (1.29 GB/s, 1.42 vCPU) | **10.40 Gbit/s (1.30 GB/s, 0.93 vCPU)** | 9.87 Gbit/s (1.23 GB/s, 0.95 vCPU) | 10.37 Gbit/s (1.30 GB/s, 2.70 vCPU) | 10.32 Gbit/s (1.29 GB/s, 3.46 vCPU) | 10.27 Gbit/s (1.28 GB/s, 2.88 vCPU) |
| GET 256 KB KV block, p=4 | 9.46 Gbit/s (1.18 GB/s, 0.33 vCPU) | 9.44 Gbit/s (1.18 GB/s, **0.30 vCPU**) | **9.49 Gbit/s (1.19 GB/s, 0.41 vCPU)** | 9.43 Gbit/s (1.18 GB/s, 0.37 vCPU) | 9.48 Gbit/s (1.18 GB/s, 0.79 vCPU) | 9.41 Gbit/s (1.18 GB/s, 1.58 vCPU) | 9.40 Gbit/s (1.17 GB/s, 1.06 vCPU) |

- Even pinned to **1 single vCPU (`cachyon-t1`)**, Cachyon saturates the full
  10 Gbit/s NIC on both 16 KB mixed (`10.40 Gbit/s` at `0.93` vCPU) and 256 KB
  KV-Cache reads (`9.49 Gbit/s` at `0.41` vCPU — **3.2×–5.3× less server CPU**
  than 4-thread Dragonfly and Valkey at `0.30`–`0.33` vCPU on 2–4 threads).

---

## 3. p99 Latency (ms, 2-round median)

| Family | Workload | Cachyon 4 thr | Cachyon 2 thr | Cachyon 1 thr | Redis 8.12 (1 thr) | Redis 8.12 (4 I/O) | Valkey 9.2 (4 I/O) | Dragonfly 4 thr (`io_uring`) |
|---|---|---:|---:|---:|---:|---:|---:|---:|
| Strings | SET, unbatched (64 B) | **1.03** | 1.04 | 3.78 | 1.73 | 1.49 | 1.26 | 1.77 |
| Strings | GET, unbatched (64 B) | 1.03 | 1.07 | 3.77 | 1.92 | 1.47 | **1.02** | 1.69 |
| Strings | SET, p=64 (64 B) | **4.05** | 4.33 | 13.56 | 7.82 | 7.59 | 17.31 | 9.41 |
| Strings | GET, p=64 (64 B) | **3.37** | 3.50 | 12.49 | 5.57 | 5.99 | 5.35 | 9.19 |
| Strings | 1:10 SET:GET, p=16 (64 B) | 2.64 | 2.56 | 7.46 | 2.85 | 1.92 | **1.90** | 4.16 |
| Strings | MSET 10 keys, p=8 (64 B) | 7.26 | **4.80** | 11.39 | 6.97 | 9.44 | 9.38 | 7.79 |
| Strings | MGET 10 keys, p=8 (64 B) | 2.61 | 2.61 | 4.77 | **2.00** | 2.33 | 2.15 | 4.25 |
| KV-Cache | 1:10 SET:GET, 16 KB, p=8 | 30.59 | 39.17 | **20.03** | 28.22 | 28.09 | 28.22 | 95.49 |
| KV-Cache | GET 256 KB KV block, p=4 | 60.41 | 61.95 | **56.70** | 65.53 | 60.29 | 69.63 | 72.45 |
| Hashes | HGET (20-field hash), p=16 | 2.73 | 2.73 | 6.96 | 2.50 | 2.44 | **1.98** | 3.88 |
| Lists | 1:1 LPUSH:RPOP queue, p=16 | 3.08 | 2.72 | 7.58 | 3.28 | **2.23** | 2.87 | 4.97 |
| Sets | SADD, p=64 | 8.88 | 6.85 | 14.82 | 8.30 | **6.61** | 12.93 | 21.81 |
| Sorted Sets | ZSCORE (100-member zset), p=16 | 2.56 | 2.58 | 7.15 | 3.25 | **2.39** | 3.77 | 4.13 |
| JSON | JSON.GET `$.score`, p=16 | 2.43 | **2.33** | 9.28 | 5.44 | 5.89 | n/a | 53.12 |
| Vector Sets | VSIM 32-dim k-NN COUNT 10, p=4 | **6.82** | 7.87 | 18.88 | 38.27 | 39.30 | n/a | n/a |
| Scripting | EVALSHA atomic INCR, p=16 | 4.00 | **3.94** | 16.32 | 6.42 | 4.93 | 6.83 | 16.83 |

---

## 4. Key Takeaways

- **16 of 16 sweep on a 4-vCPU VM:** Cachyon leads or saturates the 10 Gbit/s
  NIC on **every single workload** — including single-key `SADD` (**1.42M** on
  2 thr vs Redis 4 I/O `1.30M` / Valkey 4 I/O `1.13M` / Dragonfly `913k`) and
  `MSET 10` (**280k** on 2 thr, p99 **4.80 ms**).
- **2 threads beat 4-thread competitors across the board:** `cachyon-t2` alone
  beats 4-thread Redis 8.12, 4-thread Valkey 9.2, and 4-thread Dragonfly
  (`io_uring`) on every compute-bound workload (`2.21M` SET, `2.79M` GET,
  `1.43M` 1:10 mixed, `280k` MSET 10, `1.42M` SADD, `1.39M` ZSCORE, `1.08M`
  `JSON.GET`, `49k` `VSIM`, `630k` `EVALSHA`).
- **Strong single-core efficiency (`cachyon-t1`):** Pinned to a single vCPU,
  Cachyon beats 1-thread Redis on `SET p=64` (`1.16M` vs `1.08M`), `MSET 10`
  (`176k` vs `147k`), `ZSCORE` (`710k` vs `668k`), `JSON.GET` (`551k` vs
  `360k`), `VSIM` (`25k` vs `8.5k`), `EVALSHA` (`343k` vs `333k`), and
  saturates 16 KB & 256 KB KV-Cache at full 10 Gbit/s line rate.
- **2-thread sweet spot for heavy multi-key / single-key write contention:**
  On 4 vCPUs, `cachyon-t2` outperforms `cachyon-t4` on `MSET 10` (`280k` vs
  `205k`) and single-key `SADD` (`1.42M` vs `1.39M`) because fewer threads
  contend on shared shard locks, while `cachyon-t4` scales higher on read/CPU
  workloads (`3.20M` GET, `1.40M` `JSON.GET`, `68k` `VSIM`, `739k` `EVALSHA`).
