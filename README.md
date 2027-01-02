# Cachyon

An in-memory data store and cache written in Rust that speaks the Redis wire
protocol (RESP2 and RESP3), so `redis-cli` and existing Redis client libraries
work with it unchanged.

**Status (`v0.1.0`):** Production-ready for high-throughput caching, LLM
KV-cache, JSON/vector workloads, single-shard Warden HA, and multi-node Cluster
Mode — validated under 10M–25M-key GCP stress tests, `iptables DROP` partition
chaos, live slot resharding, and autonomous failover.

- **Tier 1 — Pure Cache / LLM KV-Cache / JSON / Vector / Ephemeral Store:**
  Drop-in Redis replacement (`RESP2`/`RESP3`), multi-core scaling, `allkeys-lru`
  + `BLESS` eviction protection.
- **Tier 2 — Single-Shard HA + NVMe Durability:** Primary/replica `PSYNC2` +
  **Cachyon Warden** (`--warden`) with quorum-lease primary self-fencing
  (`0` split-brain writes on network partition), decoupled lease heartbeats,
  automatic old-primary demotion, and `XXH3-64` checksummed WAL/snapshot
  persistence (`--appendfsync everysec|always`).
- **Tier 3 — Multi-Node Sharded Cluster:** 16,384-slot Redis Cluster Mode with
  built-in `cachyon-cli --cluster` management (`create`, `check`, `info`,
  `add-node`, `del-node`, `reshard`, `rebalance`, `fix`, `call`), live online
  slot migration, and autonomous master-quorum replica failover on primary loss.
- **Memory sizing guidance (`--maxmemory`):** Under steady non-evicting loads,
  `RSS / used_memory` is `1.01×–1.06×` (`--maxmemory` up to **70–75%** of
  container/host RAM). Under sustained heavy eviction churn (`> 1M`
  evictions/s), allocator segment retention reaches `~2.0×` `RSS / used_memory`
  — size `--maxmemory` to **`<= 50%` of container/host RAM** for eviction-heavy
  caches.

## What works today

338 Redis-compatible top-level commands (478 command + subcommand entries),
differential-tested against real Redis 8.12.2 (`tests/compat.rs`) in both RESP2
and RESP3:

- **Strings, counters, bitmaps and expiry:** `GET`, `SET` (with its options),
  `INCR`, `EXPIRE`, `TTL`, `MGET`, `MSET`, `APPEND`, `LCS`, `BITFIELD` and more.
- **Rich data structures & RedisJSON:** hashes (with per-field expiry and
  `HIMPORT` fieldsets: `HEXPIRE`, `HTTL`, `HGETEX`, `HSETEX`, `HIMPORT`), lists,
  sets (with per-member expiry), sorted sets, streams, HyperLogLog, Geo, sliced
  arrays (`AR*`), vector sets (`V*`, HNSW search with `FILTER` and
  `DUMP`/`RESTORE`), and native **RedisJSON** (all 25 `JSON.*` commands with
  RFC 8259 parsing, JSONPath selectors/filters, RFC 7396 `JSON.MERGE`, CBOR
  encoding, `DUMP`/`RESTORE`, WAL/snapshot persistence, and replication).
- **Key-space commands:** `DEL`, `EXISTS`, `TYPE`, `RENAME`, `COPY`, `KEYS`,
  `SCAN`, `SORT`, `DUMP`, `RESTORE`, `RESTORE-ASKING`, `MIGRATE`, `TRIMSLOTS`,
  `BLESS`, `DBSIZE`, `SELECT`, `FLUSHALL`.
- **Transactions, blocking, pub/sub and scripting:** `MULTI`/`EXEC`/`WATCH`,
  blocking commands (`BLPOP`, `BZPOPMIN`, `XREAD BLOCK`, `CLIENT UNBLOCK`),
  pub/sub (including sharded channels), Lua scripting (`EVAL`, `EVALSHA`,
  `SCRIPT`) and `FUNCTION`/`FCALL`.
- **Primary-replica replication, Warden HA & multi-node clustering:**
  streaming sliced-COW `PSYNC`/`SYNC` replication (`REPLICAOF`/`SLAVEOF`,
  `REPLCONF`, `WAIT`, `WAITAOF`, PSYNC2 partial resync, chained replicas, TLS
  replication), **Cachyon Warden** HA (`cachyon --warden [warden.conf]`,
  Redis Sentinel-compatible with `--sentinel` alias, `WARDEN`/`SENTINEL`
  commands, `__sentinel__:hello` discovery, quorum SDOWN/ODOWN + leader
  election + automatic failover + `+switch-master` Pub/Sub + **quorum-lease
  primary self-fencing** that rejects split-brain writes before failover on
  network partitions + automatic old-primary demotion), and Redis-compatible **Cluster Mode** (all 31 `CLUSTER` subcommands, `ASKING`, `READONLY`, `READWRITE`,
  CRC16-XMODEM hash slots with `{hash_tag}`, TCP cluster bus gossip,
  heartbeats & cross-node `PUBLISH`/`SPUBLISH` propagation,
  `MOVED`/`ASK`/`TRYAGAIN`/`CROSSSLOT`/`CLUSTERDOWN` routing, live online slot
  migration via `SETSLOT` + `MIGRATE`, **autonomous master-quorum gossip
  failover** (`MSG_FAILOVER_AUTH_REQUEST`/`ACK`, sibling replica
  auto-repointing, `cluster-replica-no-failover` opt-out, manual `CLUSTER
  FAILOVER`), `nodes.conf` persistence, and built-in `cachyon-cli -c` /
  `cachyon-cli --cluster` administration).
- **Security, memory limits, persistence, operability and diagnostics:**
  TLS/mTLS (`--tls-port`, `--tls-cert-file`, `--tls-key-file`,
  `--tls-ca-cert-file`, `--tls-auth-clients`), `ACL`, `AUTH`, `--requirepass`,
  `--aclfile`, `maxmemory` eviction (`noeviction`, `allkeys-lru`,
  `volatile-lru`, `allkeys-random`, `volatile-random`, `volatile-ttl` via
  `CONFIG SET`, with `BLESS` protection), `cachyon.conf` + atomic
  `CONFIG REWRITE`, Prometheus `/metrics` + `/healthz` + `/readyz` HTTP
  endpoint, Docker/Compose/systemd/Helm packaging, `CLIENT TRACKING`/`PAUSE`/
  `LIST`/`INFO`, `SAVE`, `BGSAVE`, `BGREWRITEAOF`, `LASTSAVE`, `SHUTDOWN`,
  introspection (`INFO`, `CONFIG`, `MEMORY`, `ROLE`, `LOLWUT`, `HOTKEYS`) and
  diagnostics (`SLOWLOG`, `LATENCY`, `MONITOR`, `DEBUG`).

## Architecture

- **Sharded multi-core store:** keys are partitioned across independent shards
  (default 16 per CPU core up to 256, configurable via `--shards`), each behind
  its own mutex. Multi-key commands and transactions lock involved shards in
  ascending index order for atomicity without a global lock. 16 logical
  databases (`SELECT 0`–`15`), lazy + background expiry sweeps, and `maxmemory`
  eviction are built in.
- **Compact storage and hot path:** per-shard open-addressing hash tables
  indexed by randomly seeded 64-bit `XXH3`, single-allocation compact inline
  blocks for keys and short strings (up to 512 B inline; larger values and
  collections boxed), Redis-style compact small-collection encodings
  (`IntSet` sorted `i64` slices + contiguous flat `SmallHash`/`SmallSet`
  buffers that auto-promote transparently), a 1-lookup `SET` fast path,
  zero-allocation direct-write `GET`, and `mimalloc` as the server global
  allocator.
- **Opt-in durability, native `.rdb` import/export & TLS:** per-record
  `XXH3-64` checksummed write-ahead log (WAL) plus paced growth-based snapshot
  compaction when `--dir` is set (`--appendfsync everysec` or `always` with
  startup replay and V1 backward compatibility), native Redis `.rdb` file
  import & export (`--rdb-import PATH`, automatic `dump.rdb` import on an
  empty `--dir`, `--export-rdb PATH` with CRC-64/Jones), and pure-Rust
  `rustls` TLS/mTLS via `--tls-port`.

## Planned

A semantic cache for LLM responses, durable queues, and multi-tenancy.

## Install, build and run

### Prebuilt binaries & Docker (`v0.1.0`)

Prebuilt release tarballs (`cachyon` + `cachyon-cli` + `SHA256SUMS.txt`) for
Linux (`x86_64`, `aarch64`) and macOS (`x86_64`, `aarch64`) are published on
[GitHub Releases](https://github.com/SiddhantBohra/cachyon/releases):

```sh
# Docker (multi-arch linux/amd64 + linux/arm64)
docker run --rm -p 6379:6379 -p 9121:9121 ghcr.io/siddhantbohra/cachyon:0.1.0 \
  --port 6379 --metrics-port 9121

# Or build from source
cargo build --release --locked
./target/release/cachyon --port 6379
```

Options: `--bind ADDR`, `--port PORT` (`0` with `--tls-port` for TLS-only),
`--tls-port PORT`, `--tls-cert-file PATH`, `--tls-key-file PATH`,
`--tls-ca-cert-file PATH`, `--tls-auth-clients yes|optional|no`, `--shards N`,
`--maxclients N`, `--requirepass PASSWORD`, `--aclfile PATH`,
`--cluster-enabled yes|no`, `--cluster-replica-no-failover yes|no`,
`--enable-debug-command no|local|yes`.

Persistence is off unless `--dir PATH` is given. Then every change is
appended to a write-ahead log in `PATH`, the log is compacted into a snapshot
once log growth reaches `max(--snapshot-threshold, base_snapshot_size)`
(default `64m`; `0` never compacts), and both are replayed at startup.
`--appendfsync always` replies to a write only once it is fsynced (concurrent
writes share an fsync); `--appendfsync everysec` (the default) replies once the
write is in the log file and fsyncs about once a second: as with Redis, killing
the server loses no acknowledged write, and an OS crash or power failure can
lose up to about a second of them. A data directory is locked: a second server
cannot use it at the same time.

## Configuration, Metrics & Deployment

### Configuration file (`cachyon.conf`) & `CONFIG REWRITE`

Start Cachyon with a Redis-style configuration file (see
[cachyon.conf.example](cachyon.conf.example)); CLI flags override file directives:

```sh
cachyon /etc/cachyon/cachyon.conf --port 6380 --metrics-port 9121
# or explicitly:
cachyon --config /etc/cachyon/cachyon.conf
```

Standard `#` comments, single/double-quoted strings (with `\"`, `\n`, `\r`, `\t`,
`\\`, `\xHH` escapes), `include <path>` (up to depth 16 with cycle detection),
and Redis memory units (`k`/`kb`, `m`/`mb`, `g`/`gb`) are supported. When started
with a config file, `CONFIG REWRITE` atomically persists runtime `CONFIG SET` and
`REPLICAOF` changes in place while preserving comments and unmodified lines.

### Prometheus Metrics & Health Probes

Enable the opt-in HTTP/1.1 observability endpoint with `--metrics-port PORT`
(and optional `--metrics-bind ADDR`, defaulting to `--bind`):

```sh
cachyon --port 6379 --metrics-port 9121
curl -s http://127.0.0.1:9121/metrics   # Prometheus text exposition 0.0.4
curl -s http://127.0.0.1:9121/healthz   # 200 OK liveness probe
curl -s http://127.0.0.1:9121/readyz    # 200 OK on master/synced replica, 503 on unsynced replica
```

### Docker, systemd & Kubernetes (Helm)

- **Docker / Compose:** `docker build -t cachyon .` (multi-stage non-root image
  with `cachyon` and `cachyon-cli`, ports `6379` and `9121`, `/data` volume) or
  `docker compose up` for a primary + replica pair with healthchecks and metrics.
- **systemd:** hardened unit file in
  [deploy/systemd/cachyon.service](deploy/systemd/cachyon.service).
- **Kubernetes:** starter StatefulSet Helm chart in
  [deploy/helm/cachyon/](deploy/helm/cachyon/) with `/healthz` & `/readyz` probes,
  ConfigMap config generation, PVC persistence, and Prometheus annotations.

## Command-line client

```sh
./target/release/cachyon-cli                        # interactive prompt
./target/release/cachyon-cli SET greeting hello     # one command
./target/release/cachyon-cli -c -p 7001 GET k       # follow cluster MOVED/ASK redirects
./target/release/cachyon-cli --json HGETALL user:1  # JSON output
printf 'SET a 1\nINCR a\n' | ./target/release/cachyon-cli   # commands from a pipe
```

`cachyon-cli` also ships with a built-in `--cluster` manager compatible with
`redis-cli --cluster` workflows:

```sh
cachyon-cli --cluster create 10.0.0.1:7001 10.0.0.2:7002 10.0.0.1:7003 \
  10.0.0.2:7005 10.0.0.1:7006 10.0.0.2:7004 --cluster-replicas 1 --cluster-yes
cachyon-cli --cluster check 10.0.0.1:7001
cachyon-cli --cluster info 10.0.0.1:7001
cachyon-cli --cluster reshard 10.0.0.1:7001 --cluster-from <src-id> \
  --cluster-to <dst-id> --cluster-slots 256 --cluster-pipeline 200 --cluster-yes
cachyon-cli --cluster rebalance 10.0.0.1:7001 --cluster-use-empty-masters
# Also: add-node, del-node, fix, call, help
```

`cachyon://[USER]:PASSWORD@HOST:PORT/DB` (or `redis://...`), `-a PASSWORD`,
`--user USER` and `-n DB` authenticate and select database `DB` after
connecting. The prompt completes all 338 command names with Tab, shows each
command's arguments as you type, and has `help`, `help <command>` and
`help @<group>`. Output is readable on a terminal and plain when piped;
`--raw`, `--no-raw` and `--json` choose explicitly. The exit status is 0 on
success, 1 if the server answered any command with an error, and 2 for a usage
or connection problem. Run `cachyon-cli --help` for every option.

### Measuring: `bench` and `latency`

`cachyon-cli` can load a server and time it, so you can compare Cachyon with
Redis on your own machine. Both tools speak plain RESP and work against
either server:

```sh
cachyon-cli bench                                  # 100k requests, SET:GET 1:10, 50 clients
cachyon-cli -p 6380 bench -t set,get -P 16 --duration 10
cachyon-cli bench --ratio 1:1 -d 1024 --preload --json
cachyon-cli latency                                # PING round trips, like redis-cli --latency
cachyon-cli latency -n 1000 -i 0 --json
```

`bench` reports ops/s and the average, p50, p99, p99.9 and maximum latency
for each command and overall, plus the number of error replies. It runs
`--clients` connections on `--threads` OS threads with `--pipeline` requests
in flight each, and times every request from writing it to reading its
reply. Tests are `set`, `get`, `incr`, `lpush`, `hset`, `ping` and `mixed`;
`cachyon-cli bench --help` lists every option.

The tool names are recognized only as the first word after the options and
only in lower case. To send a command, or use a key, literally named `bench`
or `latency`, end the options with `--`: `cachyon-cli -- bench`.

Run the generator on cores the server is not using (or on another machine),
and compare servers with the same options: on a shared or busy machine the
numbers say more about the machine than about the server.

## Benchmarks

Every server runs on the same dedicated GCP VM, one at a time, driven from a
colocated client VM by `redis-benchmark` and `memtier_benchmark` over GCP gVNIC
(Linux 7.0 with `io_uring`), with end-of-round reply verification (**0 errors**,
**0 wrong values**).

### 16-vCPU All-Commands & LLM KV-Cache (`c2d-standard-16`, 30.8 Gbit/s, persistence off)

2-round medians across 44 workloads spanning 12 Redis command families (full
tables & `p99` latencies in
[docs/benchmarks/2027-01-01-gcp-all-commands.md](docs/benchmarks/2027-01-01-gcp-all-commands.md)):

| Family / Workload | Cachyon 16 thr | Cachyon 8 thr | Redis 8.12 (8 I/O) | Valkey 9.2 (8 I/O) | Dragonfly 16 thr (`io_uring`) |
|---|---:|---:|---:|---:|---:|
| Strings: SET / GET, p=64 | 4.96M / **5.32M** | **5.17M** / 5.29M | 1.39M / 1.72M | 1.28M / 2.02M | 3.33M / 3.80M |
| Strings: 1:10 SET:GET, p=16 | **5.09M** | 4.99M | 1.53M | 1.59M | 2.85M |
| Strings: MSET (10) / MGET (10), p=8 | 304k / 2.81M | **477k / 2.99M** | 232k / 1.17M | 264k / 1.37M | 442k / 1.81M |
| Strings: INCR, p=16 | **5.18M** | 4.81M | 1.76M | 1.70M | 3.07M |
| KV-Cache: 16 KB 1:10 SET:GET | 32.2 Gbit/s (4.03 GB/s) | 32.1 Gbit/s (4.02 GB/s) | 33.2 Gbit/s | 32.3 Gbit/s | 33.1 Gbit/s |
| KV-Cache: 256 KB GET (32 conns) | 30.1 Gbit/s (**`1.09` vCPU**) | 29.8 Gbit/s (`1.10` vCPU) | 30.2 Gbit/s (`1.62` vCPU) | 30.2 Gbit/s (`2.99` vCPU) | 30.3 Gbit/s (`3.36` vCPU) |
| KV-Cache: 1 MB GET (32 conns) | 30.1 Gbit/s (**`0.76` vCPU**) | **30.2 Gbit/s** (`0.79` vCPU) | 30.1 Gbit/s (`0.99` vCPU) | 30.0 Gbit/s (`3.21` vCPU) | 30.2 Gbit/s (`2.21` vCPU) |
| Hashes: HGET / HGETALL (20 fields) | **4.90M / 1.21M** | 4.73M / 1.17M | 1.71M / 348k | 1.53M / 467k | 2.79M / 804k |
| Lists: 1:1 LPUSH:RPOP / LRANGE 50 | **4.25M** / 1.03M | 3.73M / **1.04M** | 1.08M / 292k | 1.12M / 309k | 2.61M / 445k |
| Sets: SISMEMBER / SMEMBERS | 4.91M / **1.16M** | **5.02M** / 1.14M | 1.74M / 399k | 1.33M / 156k | 3.18M / 857k |
| ZSets: ZSCORE / ZINCRBY | **4.87M / 3.68M** | 4.67M / 2.97M | 1.11M / 363k | 860k / 476k | 2.83M / 2.20M |
| Streams: XADD / XRANGE 50 | **2.99M / 249k** | 2.53M / **249k** | 606k / 37k | 708k / 43k | 2.01M / 139k |
| HLL / Bitmap / Geo: PFADD / BITCOUNT / GEOSEARCH | **3.95M / 5.22M / 1.04M** | 3.37M / 5.04M / 811k | 822k / 1.86M / 141k | 721k / 1.75M / 141k | 2.14M / 2.79M / 615k |
| JSON: JSON.GET `$.score` / JSON.SET | **4.67M / 2.76M** | 3.97M / 2.14M | 433k / 629k | n/a | 42k / 40k |
| Vector Sets: VSIM 32-dim k-NN | **220k** (`2.0 ms` p99) | 170k (`2.7 ms` p99) | 12k (`29.1 ms` p99) | n/a | n/a |
| Scripting: EVALSHA atomic INCR | **2.59M** (`5.6 ms` p99) | 2.21M (`6.9 ms` p99) | 541k (`14.7 ms` p99) | 437k (`17.2 ms` p99) | 1.11M (`23.5 ms` p99) |
| Keyspace: EXISTS (LMCache lookup) | 5.12M | **5.26M** | 2.11M | 1.95M | 3.29M |

Cachyon leads or saturates the 30.8 Gbit/s NIC on **42 of 44 workloads** — even
at **8 threads**, it beats 8-I/O-thread Redis 8.12 & Valkey 9.2 by **2×–11×**
across data structures, JSON, and Lua `EVALSHA`, beats Redis 8.12 Vector Sets by
**14×–18×**, beats 16-thread Dragonfly (`io_uring`) by **1.3×–2.3×** across core
data structures and `EVALSHA` (**100×+** on `JSON.*`), and saturates **30+
Gbit/s (3.76–4.03 GB/s)** on 16 KB–1 MB LLM KV-cache reads using **under 1.1
server vCPUs** (3× less CPU than Valkey and Dragonfly). Remaining tradeoffs:
single-key `SADD` (`1.33M` on 8 thr vs Dragonfly `1.05M` / Redis `1.40M` /
Valkey `1.55M`) and unpipelined `GET 4 MB p=1` (`25.96 Gbit/s` at `0.64` vCPU vs
`29.0–30.2 Gbit/s`).

### 4-vCPU Small-Instance & Thread Scaling (`c2d-standard-4`, 9.7 Gbit/s, persistence off)

2-round medians on a 4-vCPU / 16 GB RAM VM (full 16-workload report in
[docs/benchmarks/2027-01-01-gcp-small-vm.md](docs/benchmarks/2027-01-01-gcp-small-vm.md)):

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
workloads**, and **2-thread Cachyon alone beats 4-thread Redis, Valkey, and
Dragonfly (`io_uring`)** across every compute-bound workload.

### Eviction (`allkeys-lru`) & Local NVMe Persistence (`--appendfsync everysec`)

- Enabling `CONFIG SET maxmemory 46gb` + `maxmemory-policy allkeys-lru` adds
  **< 1% overhead** on sustained 20 s `memtier` workloads (`5.04M` vs `5.08M`
  ops/s uniform; `5.04M` vs `5.03M` hot keys; `2.17M` vs `2.18M` 1 KB).
- With `--appendfsync everysec` (per-record `XXH3-64` checksums) on a 375 GB
  Local NVMe SSD (`c2d-standard-16`, 3-round medians):

| Persisted workload (`everysec`) | Cachyon 16 thr | Redis 8.12 AOF (8 I/O) | Valkey 9.2 AOF (8 I/O) |
|---|---:|---:|---:|
| SET, unbatched | **363k** (`1.92 ms` p99) | 320k (`3.22 ms` p99) | 258k (`5.29 ms` p99) |
| SET, batches of 64 | **3.19M** (`9.33 ms` p99) | 768k (`137.3 ms` p99) | 706k (`314.1 ms` p99) |
| 1:10 SET:GET, batches of 16 | **4.62M** (`4.16 ms` p99) | 1.39M (`8.38 ms` p99) | 1.28M (`19.1 ms` p99) |
| 1:1 SET:GET, batches of 16 | **3.67M** (`3.92 ms` p99) | 888k (`30.2 ms` p99) | 781k (`68.6 ms` p99) |

Cachyon retains **91%** of its no-persistence speed on 1:10 mixed (`4.62M`
ops/s, `4.16 ms` p99 / `5.57 ms` p99.9) and leads Redis/Valkey AOF by
**3.3×–4.7×** on batched workloads (`3.92 ms` p99 / `5.18 ms` p99.9 on 1:1
mixed).

### Production Stress Gauntlet: 10M/25M Soak, Warden HA & 6-Node Cluster (`2 × c2d-standard-16`)

Full per-second chaos timelines and exact GCP verification logs are in
[docs/benchmarks/2027-01-02-gcp-production-gauntlet.md](docs/benchmarks/2027-01-02-gcp-production-gauntlet.md):

- **10M Heterogeneous Dataset (`Strings`, `JSON`, `Hashes`, `Sets`, `ZSets`, `Lists`, `Streams`, `64 KB` KV):**
  **4.15M ops/s** ingest (**8.6×** Redis 8.12.2, **22.6×** Dragonfly v2.2.3),
  **3.32M / 3.25M / 2.08M ops/s** (`0.12–0.23 ms` p99) across Zipf mixed,
  flash-hot, and write+KV storms (**3.4×–7.6×** Redis/Dragonfly), `3.37 GB`
  logical RAM (`<` Redis `3.47 GB`).
- **25M Soak + 47.4M-Key Eviction Storm + `BLESS`:**
  **4.07M ops/s** ingest (`1.01×` RSS/used), **1.40M ops/s** (`0.25 ms` p99,
  **0 errors**) while evicting `47.4M` keys in 30s, **2,000 / 2,000 `BLESS`ed
  canaries preserved**.
- **5M Warden HA + Local NVMe WAL + `BGREWRITEAOF` + `iptables DROP` Partition & Heal:**
  **0** errors across 1 GB `BGREWRITEAOF` (`812k–949k ops/s`), **0 split-brain
  writes** (`t_fence_ms=1.2 ms`), `3.62s` failover gap, **972k–1.25M ops/s**
  with **0 errors** across `30.4M` commands on the promoted primary (both during
  blackhole and across heal), `0.20s` minority Warden convergence, automatic
  old-primary demotion, and **2,000 / 2,000 canaries OK**.
- **10M 6-Node Cross-VM Cluster (`cachyon-cli --cluster` + Autonomous Failover):**
  Bootstrapped via `cachyon-cli --cluster create`, ingested 10M keys at
  **1.20M ops/s**, live-resharded 256 slots (`157,416` keys) via
  `cachyon-cli --cluster reshard` in `15.70s` at `678k–745k ops/s` (`0` errs),
  survived `SIGKILL P2` with **100% autonomous `R2` quorum failover** in
  `~2.5–3.0s` (back to `796k–810k ops/s`, `0` errs), and verified **3,000 /
  3,000 canaries OK**.

Full methodology, hardware specs, and raw reproducible logs are in
[docs/benchmarks/README.md](docs/benchmarks/README.md).

## Test

```sh
cargo test
# Compare replies with a real Redis:
docker run --rm -d --name cachyon-ref-compat -p 6406:6379 redis:8.12.2
CACHYON_COMPAT_REDIS=127.0.0.1:6406 cargo test --test compat -- --nocapture
docker stop cachyon-ref-compat
```

## License

[MIT](LICENSE)
