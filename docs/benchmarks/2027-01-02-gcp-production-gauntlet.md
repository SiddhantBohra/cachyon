# GCP Production Stress Gauntlet (2027-01-02)

End-to-end production stress testing on **2 colocated GCP `c2d-standard-16` VMs**
(16 vCPU, 64 GB RAM, 375 GB Local NVMe SSD at `/mnt/nvme`, GCP gVNIC `PREMIUM`,
`COLLOCATED` group placement in `us-central1-a`), validating multi-million-key
heterogeneous workloads, sustained eviction storms, Warden HA under `iptables
DROP` network partitions with Local NVMe WAL durability, and 6-node cross-VM
Cluster Mode with `cachyon-cli --cluster` live resharding and autonomous gossip
failover.

## Hardware & Topology

- **VMs:** `2 × c2d-standard-16` (`us-central1-a`, `COLLOCATED`, Ubuntu 24.04
  LTS, 375 GB Local NVMe SSD mounted `noatime,discard` at `/mnt/nvme`)
- **Workload Mix (`prod_gauntlet`):** Realistic heterogeneous cache dataset
  spanning Strings (sessions/payloads), native RedisJSON documents (`JSON.SET` /
  `JSON.GET`), compact Hashes (`IntSet` / `SmallHash` / full Hash), Sets,
  Sorted Sets, Lists, Streams, 64 KB LLM KV-cache blobs, and 32-dim HNSW Vector
  Sets (`VADD` / `VSIM`), driven with Zipfian hot-key skew, flash-hot bursts,
  write-heavy KV churn, and cryptographic canary verification across every
  stage.

---

## 1. Stage 1A: 10M Heterogeneous Dataset Comparison (Cachyon vs Redis 8.12.2 vs Dragonfly v2.2.3)

Single dedicated server VM (`c2d-standard-16`), 192 client connections,
pipeline 16, `10,000,000` mixed keys + `5,000 × 64 KB` KV blobs + `2,000`
canaries (`allkeys-lru`, persistence off):

| Phase | Cachyon 16 thr | Redis 8.12.2 (8 I/O) | Dragonfly v2.2.3 (16 thr, `cache_mode`) |
|---|---:|---:|---:|
| **10M Ingest** | **4.15M ops/s** (2.41s, `0.03 ms` p99) | 480k ops/s (20.85s, `0.26 ms` p99) | 183k ops/s (54.59s, `0.58 ms` p99) |
| **64 KB KV Ingest** (5k blobs) | 29.0k ops/s (`3.46 ms` p99) | 28.4k ops/s (`2.82 ms` p99) | **30.0k ops/s** (`1.22 ms` p99) |
| **Storm P1: Zipf Mixed** (15s) | **3.32M ops/s** (`0.12 ms` p99, `0.19 ms` p99.9) | 669k ops/s (`0.41 ms` p99) | 737k ops/s (`0.85 ms` p99) |
| **Storm P2: Flash Hot** (15s) | **3.25M ops/s** (`0.13 ms` p99, `0.19 ms` p99.9) | 673k ops/s (`0.34 ms` p99) | 497k ops/s (`1.18 ms` p99) |
| **Storm P3: Write + 64 KB KV** (15s) | **2.08M ops/s** (`0.23 ms` p99, `0.34 ms` p99.9) | 604k ops/s (`0.86 ms` p99) | 273k ops/s (`1.86 ms` p99) |
| **Post-Ingest Memory (`used` / `RSS`)** | `3.37 GB` / `4.67 GB` | `3.47 GB` / `3.39 GB` | `3.42 GB` / `3.47 GB` |
| **Eviction Storm** (30s, `maxmemory` cut to 75%) | **1.57M ops/s** (`0.38 ms` p99, `1.15 ms` p99.9, `42.3M` evicted) | 283k ops/s (`0.66 ms` p99, `24.1 ms` p99.9, `295.5 ms` max) | 460k ops/s (`55.2M` OOM errors) |
| **Canaries (post-ingest / post-storm)** | **2,000 / 2,000** (`0` errs) | **2,000 / 2,000** (`0` errs) | **2,000 / 2,000** (`0` errs) |

Cachyon is **8.6× faster than Redis 8.12.2** and **22.6× faster than Dragonfly
v2.2.3** on 10M mixed-type ingest, and **3.4×–7.6× faster** across all three
production storm phases while keeping `p99.9 <= 0.34 ms` and using less logical
memory (`3.37 GB` vs `3.47 GB` Redis / `3.42 GB` Dragonfly) thanks to compact
small-collection encodings (`IntSet`, `SmallHash`, `SmallSet`).

---

## 2. Stage 1B: 25M Extended Soak + Vectors + `BLESS` Eviction Protection & Memory Sizing Rule

Single dedicated `c2d-standard-16`, 256 connections, pipeline 16, `25,000,000`
mixed keys + `10,000 × 64 KB` KV blobs + `6,400` 32-dim HNSW vectors + `2,000`
`BLESS`ed canaries:

| Phase | Throughput | `p50` / `p99` / `p99.9` | Errors | Memory (`used` / `RSS`) |
|---|---:|---|---:|---|
| **25M Ingest** | **4.07M ops/s** (6.14s) | `0.01` / `0.04` / `0.06 ms` | `0` | `10.55 GB` / `10.62 GB` (`1.01×`) |
| **10k × 64 KB KV Ingest** | **36.5k ops/s** (0.27s) | `0.29` / `2.30` / `3.97 ms` | `0` | — |
| **6,400 Vector `VADD`** | **14.1k ops/s** (0.45s) | `0.07` / `0.07` / `0.07 ms` | `0` | — |
| **Storm P1: Zipf Mixed** (20s) | **3.03M ops/s** | `0.08` / `0.18` / `0.24 ms` | `0` | `10.61 GB` / `10.75 GB` |
| **Storm P2: Flash Hot** (20s) | **2.95M ops/s** | `0.08` / `0.18` / `0.24 ms` | `0` | `10.66 GB` / `10.92 GB` |
| **Storm P3: Write + KV + `VSIM`** (20s) | **1.99M ops/s** | `0.12` / `0.30` / `0.40 ms` | `0` | `10.69 GB` / `11.28 GB` |
| **Eviction Storm** (30s, `maxmemory 8.02 GB`) | **1.40M ops/s** (`47.4M` evicted) | `0.08` / `0.25` / `0.98 ms` | **`0`** | `8.02 GB` / `16.04 GB` (`2.00×`) |
| **`BLESS` Canaries (post-evict)** | **2,000 / 2,000 OK** | — | **`0`** | `0` blessed keys evicted |

### Production `--maxmemory` Sizing Rule

Before eviction churn, `RSS / used_memory` is **`1.01×–1.06×`** (`10.62 GB` RSS
for `10.55 GB` logical data across 25M keys). Under extreme sustained eviction
churn (`47.4M` keys evicted in 30s = `1.58M evictions/s`), `mimalloc` segment
retention holds `RSS / used_memory` around **`2.00×`** (`16.04 GB` RSS at
`8.02 GB` `maxmemory`). Therefore:

- **Sustained eviction-churn caches:** set `--maxmemory` to **`<= 50%` of
  container/host RAM**.
- **Bounded / non-evicting datasets:** `--maxmemory` up to **`70–75%`** of
  container/host RAM is safe.

---

## 3. Stage 2: 5M Warden HA + Local NVMe WAL (`everysec`) + `BGREWRITEAOF` + `iptables DROP` Partition & Heal

2-VM HA topology:
- **`srv1` (`10.128.0.25`):** Primary (`:6379`, `/mnt/nvme/p`, `--appendonly yes --appendfsync everysec`) + Minority `Warden1` (`:26379`)
- **`srv2` (`10.128.0.26`):** Replica (`:6379`, `/mnt/nvme/r`, `--appendonly yes --appendfsync everysec`, `taskset -c 0-9`) + Majority `Warden2` (`:26379`) + `Warden3` (`:26380`) + `prod_gauntlet ha` (`5M` keys, 160 conns, 75s live chaos load, `taskset -c 10-15`)
- Warden config: `quorum=2`, `down-after-milliseconds=1500` (`quorum-lease=yes`, `lease=1200ms`), `failover-timeout=10000`.

### Measured Timeline & Verification

| Phase | Window | Throughput & Latency | Errors | Verified Outcome |
|---|---|---|---:|---|
| **5M HA Ingest + `WAIT 1`** | 13.19s | `379k ops/s`, `0.22 ms` p99 | `0` | `2,000` canaries replicated (`WAIT 1` -> `1`) |
| **Pre-Partition + 1 GB `BGREWRITEAOF`** | `t=00s..41s` | **`812k–949k ops/s`** (`max 4.38–10.41 ms`) | **`0`** | `+Background append only file rewriting started`; `1.04 GB` snapshot written (`pause_us=261`, `longest_shard_copy_us=650`) |
| **`iptables DROP` Partition + Split-Brain Writer** | `t=42s..45s` | Failover gap **`3,622 ms`** | — | Local minority writer on `srv1`: **`pre_fence_ok=0`, `post_fence_ok=0`**, `fenced_errs=2,345`, `t_fence_ms=1.2 ms` (**0 split-brain writes**) |
| **Promoted `srv2` (while `srv1`/`W1` still blackholed)** | `t=47s..69s` | **`972k–1.25M ops/s`** (23 consecutive secs) | **`0`** | `srv2` also wrote a `1.05 GB` NVMe snapshot (`pause_us=140`) with **0** lease-expiry or `READONLY` errors |
| **`iptables` Heal + Convergence + Auto-Demotion** | `t=70s..74s` | **`887k–937k ops/s`** post-heal | **`0`** on `srv2` | `W1` converged in **`0.20s`**, all 3 Wardens (`W1/W2/W3`) report `10.128.0.26:6379`, old `srv1` reached `AUTO_DEMOTED_OK` (`role:slave`, `master_link_status:up`, `master_sync_in_progress:0`) |
| **Overall 75s Chaos Load & Final Canaries** | 75.07s | **`66.5M` ops (`886k ops/s` avg)**, `0.41 ms` p99, `0.62 ms` p99.9 | **`0`** on `srv2` (`30.4M` cmds, `total_error_replies:0`) | **`2,000 / 2,000` canaries OK** |

---

## 4. Stage 3: 10M 6-Node Cross-VM Cluster (`cachyon-cli --cluster` Bootstrap, Live Reshard & Autonomous Gossip Failover)

2-VM anti-affinity 6-node cluster:
- **`srv1` (`10.128.0.25`):** `P1` (`:7001`), `P3` (`:7003`), `R2` (`:7006`, replica of `P2`)
- **`srv2` (`10.128.0.26`):** `P2` (`:7002`), `R1` (`:7005`, replica of `P1`), `R3` (`:7004`, replica of `P3`), plus `prod_gauntlet cluster` (`10M` keys, 192 conns, 60s chaos load)
- Bootstrapped directly via `cachyon-cli --cluster create ... --cluster-replicas 1 --cluster-yes` (`--cluster-node-timeout 2000`), verified via `cachyon-cli --cluster info` and `cachyon-cli -c` redirect smoke test.

### Measured Timeline & Verification

| Phase | Outcome | Throughput & Latency | Errors |
|---|---|---|---:|
| **`cachyon-cli --cluster create` + `-c` smoke** | 3 masters (`16,384` slots) + 3 cross-VM replicas, all nodes agree, `-c` `SET`/`GET`/`DEL` OK | — | `0` |
| **10M Cluster Ingest + 3k Canaries + `WAIT 1`** | All 3 shards synced (`WAIT 1` -> `1` on `P1`, `P2`, `P3`) | **`1.20M ops/s`** (8.31s, `0.13 ms` p99) | `0` |
| **Live 256-Slot Reshard (`cachyon-cli --cluster reshard`)** | Moved `256` slots (`157,416` keys) `P1 -> P2` in **`15.70s`**, `P2_WAIT_R2=1` | **`678k–745k ops/s`** continuously during migration | **`0`** |
| **100% Autonomous `R2` Gossip Failover (`SIGKILL P2`)** | **Zero manual `CLUSTER FAILOVER`** — `R2` detected `P2` `FAIL` via master quorum, won `MSG_FAILOVER_AUTH_ACK`, took over `5,717` slots at epoch `263` in **`~2.5–3.0s`** | Back to **`765k ops/s`** at `t=40s`, then **`796k–810k ops/s`** (`errs=0`) through `t=59s` | **`0`** final errs |
| **Overall 60s Cluster Chaos Load** | `43.8M` ops completed across live reshard + primary `SIGKILL` | **`730k ops/s` avg**, `0.20 ms` p50, `0.99 ms` p99, `1.76 ms` p99.9 | **`0`** (`20,964` transparent retries) |
| **Post-Chaos Canaries & Cluster State** | **`3,000 / 3,000` canaries OK** (`1,000/1,000` migrated `0..255`, `1,000/1,000` `P2` failover), `10,003,000` keys total, `cluster_state:ok`, `cluster_slots_ok:16384` | — | `0` |
