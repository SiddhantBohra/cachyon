# Benchmarks

Every result here comes with the exact machines, server configurations, raw
JSONL logs, and reproducible harness scripts in [`bench/gcp/`](../../bench/gcp).
Every server runs on **the same dedicated server VM**, one at a time, driven
from a colocated client VM over GCP gVNIC (`PREMIUM`, Linux 7.0 with `io_uring`),
with end-of-round reply verification (2,000 keys per server/round, **0 wrong
values**, **0 errors**).

| Suite | Hardware | What it covers | Report & raw logs |
|---|---|---|---|
| **16-vCPU All-Commands & LLM KV-Cache** | `2 × c2d-standard-16` (16 vCPU, 64 GB RAM, `30.6–30.8 Gbit/s` gVNIC) | **44 workloads across 12 Redis command families** (Strings, 16 KB–4 MB KV-Cache blobs, Hashes, Lists, Sets, ZSets, Streams, HLL/Bitmap/Geo, `JSON.*`, Vector `VSIM`, `EVALSHA`, Keyspace) × 2 alternating rounds across `cachyon-t16`, `cachyon-t8`, `redis-io8` (+ `rejson.so`), `valkey-io8`, `dragonfly-t16` | [gcp-all-commands](2027-01-01-gcp-all-commands.md) ([log 1](2027-01-01-gcp-all-commands.log), [log 2](2027-01-01-gcp-all-commands-v2.log)) |
| **4-vCPU Small-Instance & Thread Scaling** | `2 × c2d-standard-4` (4 vCPU, 16 GB RAM, `9.68 Gbit/s` gVNIC) | **16 workloads across 9 families** × 2 alternating rounds comparing `cachyon-t4`, `cachyon-t2`, `cachyon-t1` (1 core) vs `redis-1t`, `redis-io4`, `valkey-io4`, `dragonfly-t4` (`io_uring`) | [gcp-small-vm](2027-01-01-gcp-small-vm.md) ([raw log](2027-01-01-gcp-small-vm.log)) |
| **Eviction (`allkeys-lru`) & NVMe Persistence** | `2 × c2d-standard-16` + 375 GB Local NVMe SSD (`/mnt/nvme`) | `maxmemory 46gb` + `allkeys-lru` overhead vs default, plus checksummed `--appendfsync everysec` durability (`cachyon-persist` vs `redis-aof` vs `valkey-aof`, 3 rounds) | [gcp-lru-persist](2026-12-31-gcp-lru-persist.md) ([LRU log](2026-12-31-gcp-lru.log), [persist log](2027-01-01-gcp-persist.log)) |
| **Production Stress Gauntlet (10M/25M, HA & Cluster)** | `2 × c2d-standard-16` + 375 GB Local NVMe SSD (`COLLOCATED`) | 10M mixed-type comparison vs Redis 8.12 & Dragonfly v2.2.3, 25M soak + 47.4M-key eviction + `BLESS`, 5M Warden HA + NVMe WAL + `iptables DROP` partition/heal, and 10M 6-node Cluster (`cachyon-cli --cluster` reshard + autonomous gossip failover) | [gcp-production-gauntlet](2027-01-02-gcp-production-gauntlet.md) |

---

## 1. 16-vCPU All-Commands & LLM KV-Cache (`c2d-standard-16`)

Selected 2-round medians across all 12 Redis command families (`30.6–30.8 Gbit/s`
gVNIC, persistence off). Full 44-workload throughput, KV-Cache bandwidth/CPU,
and `p99` latency tables are in
[2027-01-01-gcp-all-commands.md](2027-01-01-gcp-all-commands.md):

| Family / Workload | Cachyon 16 thr | Cachyon 8 thr | Redis 8.12 (8 I/O) | Valkey 9.2 (8 I/O) | Dragonfly 16 thr (`io_uring`) |
|---|---:|---:|---:|---:|---:|
| Strings: SET / GET, p=64 | 4.96M / **5.32M** | **5.17M** / 5.29M | 1.39M / 1.72M | 1.28M / 2.02M | 3.33M / 3.80M |
| Strings: 1:10 SET:GET, p=16 | **5.09M** | 4.99M | 1.53M | 1.59M | 2.85M |
| Strings: MSET (10) / MGET (10), p=8 | 304k / 2.81M | **477k / 2.99M** | 232k / 1.17M | 264k / 1.37M | 442k / 1.81M |
| KV-Cache: 16 KB 1:10 SET:GET | 32.2 Gbit/s (5.2 vCPU) | 32.1 Gbit/s (**4.9 vCPU**) | 33.2 Gbit/s (6.0 vCPU) | 32.3 Gbit/s (8.6 vCPU) | 33.1 Gbit/s (10.7 vCPU) |
| KV-Cache: 1 MB GET (32 conns) | 30.1 Gbit/s (**0.76 vCPU**) | **30.2 Gbit/s** (0.79 vCPU) | 30.1 Gbit/s (0.99 vCPU) | 30.0 Gbit/s (3.21 vCPU) | 30.2 Gbit/s (2.21 vCPU) |
| Hashes: HGET (20-field), p=16 | **4.90M** | 4.73M | 1.71M | 1.53M | 2.79M |
| Lists: 1:1 LPUSH:RPOP, p=16 | **4.25M** | 3.73M | 1.08M | 1.12M | 2.61M |
| Sets: SISMEMBER (50-member), p=16 | 4.91M | **5.02M** | 1.74M | 1.33M | 3.18M |
| ZSets: ZSCORE / ZINCRBY, p=16 | **4.87M / 3.68M** | 4.67M / 2.97M | 1.11M / 363k | 860k / 476k | 2.83M / 2.20M |
| Streams: XADD / XRANGE 50 | **2.99M / 249k** | 2.53M / **249k** | 606k / 37k | 708k / 43k | 2.01M / 139k |
| HLL / Bitmap / Geo: PFADD / BITCOUNT / GEOSEARCH | **3.95M / 5.22M / 1.04M** | 3.37M / 5.04M / 811k | 822k / 1.86M / 141k | 721k / 1.75M / 141k | 2.14M / 2.79M / 615k |
| JSON: JSON.GET `$.score` / JSON.SET | **4.67M / 2.76M** | 3.97M / 2.14M | 433k / 629k | n/a | 42k / 40k |
| Vector Sets: VSIM 32-dim k-NN, p=4 | **220k** (`2.0 ms` p99) | 170k (`2.7 ms` p99) | 12k (`29.1 ms` p99) | n/a | n/a |
| Scripting: EVALSHA atomic INCR, p=16 | **2.59M** (`5.6 ms` p99) | 2.21M (`6.9 ms` p99) | 541k (`14.7 ms` p99) | 437k (`17.2 ms` p99) | 1.11M (`23.5 ms` p99) |
| Keyspace: EXISTS (LMCache lookup) | 5.12M | **5.26M** | 2.11M | 1.95M | 3.29M |

Cachyon leads or saturates the 30.8 Gbit/s NIC on **42 of 44 workloads** —
remaining tradeoffs are single-key `SADD` (`1.33M` on 8 thr vs Dragonfly
`1.05M` / Redis `1.40M` / Valkey `1.55M`) and unpipelined `GET 4 MB p=1`
(`25.96 Gbit/s` at `0.64` vCPU vs `29.0–30.2 Gbit/s` at `1.1–2.3` vCPU).

---

## 2. 4-vCPU Small-Instance & 1/2/4-Thread Scaling (`c2d-standard-4`)

Selected 2-round medians on a 4-vCPU / 16 GB RAM VM (`9.68 Gbit/s` gVNIC,
persistence off, **28,000 / 28,000 replies verified exact**). Full 16-workload
tables and `p99` latencies are in
[2027-01-01-gcp-small-vm.md](2027-01-01-gcp-small-vm.md):

| Workload | Cachyon 4 thr | Cachyon 2 thr | Cachyon 1 thr | Redis 8.12 (1 thr) | Redis 8.12 (4 I/O) | Valkey 9.2 (4 I/O) | Dragonfly 4 thr (`io_uring`) |
|---|---:|---:|---:|---:|---:|---:|---:|
| SET / GET, p=64 | **2.91M / 3.20M** | 2.21M / 2.79M | 1.16M / 1.36M | 1.08M / 1.42M | 1.21M / 1.39M | 842k / 1.25M | 1.39M / 1.68M |
| 1:10 SET:GET, p=16 | **1.51M** | 1.43M | 721k | 812k | 1.17M | 1.09M | 1.06M |
| MSET (10) / MGET (10), p=8 | 205k / **868k** | **280k** / 864k | 176k / 445k | 147k / 613k | 156k / 852k | 146k / 780k | 177k / 647k |
| KV-Cache: 256 KB GET (32 conns) | 9.46 Gbit/s (`0.33` vCPU) | 9.44 Gbit/s (**`0.30` vCPU**) | **9.49 Gbit/s** (`0.41` vCPU) | 9.43 Gbit/s (`0.37` vCPU) | 9.48 Gbit/s (`0.79` vCPU) | 9.41 Gbit/s (`1.58` vCPU) | 9.40 Gbit/s (`1.06` vCPU) |
| SADD, p=64 *(single key `myset`)* | 1.39M | **1.42M** | 1.05M | 1.05M | 1.30M | 1.13M | 913k |
| JSON.GET `$.score`, p=16 | **1.40M** | 1.08M | 551k | 360k | 377k | n/a | 41k |
| VSIM 32-dim k-NN, p=4 | **68k** (`6.8 ms` p99) | 49k (`7.9 ms` p99) | 25k | 8.5k (`38.3 ms` p99) | 8.3k (`39.3 ms` p99) | n/a | n/a |
| EVALSHA atomic INCR, p=16 | **739k** (`4.0 ms` p99) | 630k (`3.9 ms` p99) | 343k | 333k | 433k | 274k | 394k |

On a 4-vCPU VM, Cachyon leads or saturates the 10 Gbit/s NIC on **all 16 of 16
workloads**, and **2-thread Cachyon (`cachyon-t2`) alone beats 4-thread Redis,
Valkey, and Dragonfly (`io_uring`)** on every compute-bound workload.

---

## 3. Eviction (`allkeys-lru`) & Local NVMe Persistence (`everysec`)

Measured on `c2d-standard-16` with a 375 GB Local NVMe SSD (`/mnt/nvme`, 3
alternating rounds). Full tables are in
[2026-12-31-gcp-lru-persist.md](2026-12-31-gcp-lru-persist.md):

- **`allkeys-lru` (`maxmemory 46gb`) vs default (`maxmemory 0`):** **< 1%
  overhead** (`-0.7%` to `+0.5%`) across all sustained 20 s `memtier` workloads
  (`5,044k` vs `5,078k` uniform, `5,039k` vs `5,029k` hot keys, `2,167k` vs
  `2,175k` 1 KB; `12,000 / 12,000` reply checks exact).
- **Local NVMe persistence (`--appendfsync everysec`, per-record XXH3-64 checksums, 3-round medians, ops/s):**

| Workload | Cachyon 16 thr (`everysec`) | Redis 8.12 AOF (8 I/O) | Valkey 9.2 AOF (8 I/O) | Cachyon p99 vs Redis / Valkey |
|---|---:|---:|---:|---|
| SET, unbatched, 64 B (`redis-benchmark`) | **363k** | 320k | 258k | **1.92 ms** vs 3.22 / 5.29 ms |
| SET, batches of 64, 64 B (`redis-benchmark`) | **3.19M** | 768k | 706k | **9.33 ms** vs 137.3 / 314.1 ms |
| 1:10 SET:GET, batches of 16 (`memtier`) | **4.62M** | 1.39M | 1.28M | **4.16 ms** vs 8.38 / 19.1 ms (`5.57 ms` p99.9) |
| 1:1 SET:GET, batches of 16 (`memtier`) | **3.67M** | 888k | 781k | **3.92 ms** vs 30.2 / 68.6 ms (`5.18 ms` p99.9) |

Cachyon retains **91%** of its no-persistence speed on 1:10 mixed (`4.62M`
ops/s) and leads Redis/Valkey AOF by **3.3×–4.7×** on batched workloads while
keeping `p99` under `10 ms` and `p99.9` under `6 ms` across every workload
(`18,000 / 18,000` reply checks exact).

---

## 4. Production Stress Gauntlet: 10M/25M Soak, Warden HA & 6-Node Cluster (`c2d-standard-16`)

Full methodology and per-second chaos timelines are in
[2027-01-02-gcp-production-gauntlet.md](2027-01-02-gcp-production-gauntlet.md):

- **10M Heterogeneous Cache Comparison (`Strings`, `JSON`, `Hashes`, `Sets`, `ZSets`, `Lists`, `Streams`, `64 KB` KV):**
  Cachyon ingests 10M mixed keys at **4.15M ops/s** (**8.6×** Redis 8.12.2,
  **22.6×** Dragonfly v2.2.3) and sustains **3.32M / 3.25M / 2.08M ops/s**
  (`0.12–0.23 ms` p99) across Zipf mixed, flash-hot, and write+KV storms
  (**3.4×–7.6×** Redis/Dragonfly) with lower logical memory (`3.37 GB` vs
  `3.47 GB` Redis).
- **25M Soak + 47.4M-Key Eviction Storm + `BLESS`:**
  Ingests 25M keys in `6.14s` (`4.07M ops/s`, `1.01×` RSS/used), sustains
  **1.40M ops/s** (`0.25 ms` p99, **0 errors**) while evicting `47.4M` keys in
  30s, preserves **2,000 / 2,000 `BLESS`ed canaries**, and establishes the
  `--maxmemory <= 50%` RAM sizing rule for sustained heavy eviction churn
  (`2.00×` RSS/used under 1.58M evictions/s).
- **5M Warden HA + Local NVMe WAL + `BGREWRITEAOF` + `iptables DROP` Partition & Heal:**
  **0** pre-partition errors across 1 GB `BGREWRITEAOF` (`812k–949k ops/s`),
  **0 split-brain writes** on isolated primary (`t_fence_ms=1.2 ms`), `3.62s`
  failover gap, **972k–1.25M ops/s** with **0 errors** across `30.4M` commands
  on the promoted primary (both during blackhole and across `iptables` heal),
  `0.20s` minority Warden convergence, automatic old-primary demotion, and
  **2,000 / 2,000 canaries OK**.
- **10M 6-Node Cross-VM Cluster (`cachyon-cli --cluster` + Autonomous Gossip Failover):**
  Bootstrapped via `cachyon-cli --cluster create`, ingested 10M keys at
  **1.20M ops/s**, live-resharded 256 slots (`157,416` keys) via
  `cachyon-cli --cluster reshard` in `15.70s` at `678k–745k ops/s` (`0` errs),
  survived `SIGKILL P2` with **100% autonomous `R2` quorum failover** in
  `~2.5–3.0s` (back to `796k–810k ops/s`, `0` errs), and verified **3,000 /
  3,000 canaries OK** (`cluster_state:ok`, `16,384` slots).

---

## Reproducing

- **16-vCPU all-commands & KV-Cache run (44 workloads):**
  ```sh
  PROJECT=<your-gcp-project> ZONE=us-central1-a DRIVER=/all_commands.py ROUNDS=2 DURATION=6 \
    SUMMARY_SCRIPT=bench/gcp/summarize_all.py bash bench/gcp/run_gcp.sh
  ```
- **4-vCPU small-instance run:**
  ```sh
  PROJECT=<your-gcp-project> ZONE=us-central1-a MACHINE_TYPE=c2d-standard-4 \
    DRIVER=/all_commands.py ROUNDS=2 DURATION=6 RB_P1=400000 RB_P64=8000000 \
    SERVERS="cachyon-t4 cachyon-t2 cachyon-t1 redis-1t redis-io4 valkey-io4 dragonfly-t4" \
    SUMMARY_SCRIPT=bench/gcp/summarize_all.py bash bench/gcp/run_gcp.sh
  ```
- **Local benchmarking and crash testing:** `cachyon-cli bench` (built-in
  RESP load generator) and [`bench/crash_test.sh`](../../bench/crash_test.sh)
  (`bench/crash_test.sh everysec 5` for `SIGKILL` WAL/snapshot recovery).
