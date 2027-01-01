# Cachyon

An in-memory data store and cache written in Rust that speaks the Redis wire
protocol (RESP2 and RESP3), so `redis-cli` and existing Redis client libraries
work with it unchanged.

**Status: early development. Not ready for production use.**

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
- **Primary-replica replication & multi-node clustering:** streaming sliced-COW
  `PSYNC`/`SYNC` replication (`REPLICAOF`/`SLAVEOF`, `REPLCONF`, `WAIT`,
  `WAITAOF`, PSYNC2 partial resync, chained replicas, TLS replication) and
  Redis-compatible **Cluster Mode** (all 31 `CLUSTER` subcommands, `ASKING`,
  `READONLY`, `READWRITE`, CRC16-XMODEM hash slots with `{hash_tag}`, TCP
  cluster bus gossip & heartbeats, `MOVED`/`ASK`/`TRYAGAIN`/`CROSSSLOT`/
  `CLUSTERDOWN` routing, live online slot migration via `SETSLOT` + `MIGRATE`,
  `CLUSTER FAILOVER`, and `nodes.conf` persistence).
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
  (default 8 per CPU core, configurable via `--shards`), each behind its own
  mutex. Multi-key commands and transactions lock involved shards in ascending
  index order for atomicity without a global lock. 16 logical databases
  (`SELECT 0`–`15`), lazy + background expiry sweeps, and `maxmemory` eviction
  are built in.
- **Compact storage and hot path:** per-shard open-addressing hash tables
  indexed by randomly seeded 64-bit `XXH3`, single-allocation compact inline
  blocks for keys and short strings (up to 512 B inline; larger values and
  collections boxed), a 1-lookup `SET` fast path, zero-allocation direct-write
  `GET`, and `mimalloc` as the server global allocator.
- **Opt-in durability and TLS:** write-ahead log (WAL) plus growth-based
  snapshot compaction when `--dir` is set (`--appendfsync everysec` or `always`
  with startup replay), and pure-Rust `rustls` TLS/mTLS via `--tls-port`.

## Planned

A semantic cache for LLM responses, durable queues, and multi-tenancy. See
[PLAN.md](PLAN.md).

## Build and run

```sh
cargo build --release
./target/release/cachyon --port 6379
```

Options: `--bind ADDR`, `--port PORT` (`0` with `--tls-port` for TLS-only),
`--tls-port PORT`, `--tls-cert-file PATH`, `--tls-key-file PATH`,
`--tls-ca-cert-file PATH`, `--tls-auth-clients yes|optional|no`, `--shards N`,
`--maxclients N`, `--requirepass PASSWORD`, `--aclfile PATH`,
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
./target/release/cachyon-cli --json HGETALL user:1  # JSON output
printf 'SET a 1\nINCR a\n' | ./target/release/cachyon-cli   # commands from a pipe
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

Every server on the same 16 vCPU GCP VM (`c2d-standard-16`, AMD EPYC 7B13,
31 Gbit/s gVNIC, Linux 7.0 with `io_uring`), one at a time, driven from a
colocated 16 vCPU client VM by `redis-benchmark` and `memtier_benchmark`;
median of 3 rounds, persistence off. Thousands of operations per second
(baseline `caef708` cross-server run):

| Workload | Cachyon 16 thr | Cachyon 8 thr | Redis 8.12, 1 thr | Redis 8.12, 8 I/O thr | Valkey 9.2, 8 I/O thr | Dragonfly 16 thr (`io_uring`) |
|---|---:|---:|---:|---:|---:|---:|
| SET, batches of 64 | **5,677** | 5,127 | 1,140 | 1,342 | 1,377 | 3,195 |
| GET, batches of 64 | **5,481** | 5,127 | 1,438 | 1,582 | 1,996 | 3,631 |
| 1:10 SET:GET, batches of 16 | **4,941** | 4,443 | 877 | 1,589 | 1,571 | 2,794 |
| 1:10 SET:GET, hot keys | **5,037** | – | 913 | 1,648 | 1,543 | 2,904 |
| 1:10 SET:GET, 1 KB values | **2,129** | – | 502 | 1,126 | 1,105 | 1,443 |
| SET, unbatched | **380** | – | 113 | 347 | 308 | 363 |

Cachyon leads 8 of 9 workloads — and even at **8 threads** (`5.13M` SET / `5.13M`
GET / `4.44M` mixed baseline, rising to **`5.07M` mixed** after PR #33), it beats
8-I/O-thread Redis & Valkey by **2.6×–3.8×** and 16-thread Dragonfly (`io_uring`)
by **1.4×–1.8×**. A follow-up re-run on the same GCP VMs after PR #33 (`mimalloc`,
seeded `XXH3`, 1-lookup `SET`, zero-alloc direct `GET`) lifted 1-vCPU Cachyon
to **1,438k SET** (+26% vs 1-thread Redis) and **1,597k GET** (+11% vs 1-thread
Redis), 4-thread SET to **4,437k** (+33.3%), 8-thread mixed to **5,073k**
(+14.2%), and 16-thread mixed to **5,109k** with 7–11% lower server CPU.

**`allkeys-lru` eviction & NVMe persistence (`dcc8a17`):**
- Enabling `CONFIG SET maxmemory 46gb` + `maxmemory-policy allkeys-lru` adds
  **< 1% overhead** on sustained 20 s `memtier` workloads (`5,044k` vs `5,078k`
  ops/s uniform; `5,039k` vs `5,029k` hot keys; `2,167k` vs `2,175k` 1 KB).
- With `--appendfsync everysec` on a Local NVMe SSD (median of 3 rounds, k ops/s):

| Persisted workload (`everysec`) | Cachyon 16 thr | Redis 8.12 AOF, 8 I/O thr | Valkey 9.2 AOF, 8 I/O thr |
|---|---:|---:|---:|
| SET, unbatched | **348** | 307 | 266 |
| SET, batches of 64 | **2,070** | 768 | 726 |
| 1:10 SET:GET, batches of 16 | **4,532** | 1,380 | 1,203 |
| 1:1 SET:GET, batches of 16 | **2,649** | 890 | 782 |

Cachyon retains 89% of its no-persistence speed on 1:10 mixed (`4.53M` ops/s,
p99 `4.89 ms`) and leads Redis/Valkey AOF by **2.7×–3.8×** on batched
workloads, with the caveat that background snapshot compaction adds brief
tail-latency spikes during sustained pure-write storms.

Machines, method, every workload (including 16 KB values, the 1–16 thread
sweep, PR #33 follow-up numbers, LRU overhead, and NVMe persistence details)
are in [docs/benchmarks/README.md](docs/benchmarks/README.md),
[docs/benchmarks/2026-12-31-fair-gcp.md](docs/benchmarks/2026-12-31-fair-gcp.md),
and [docs/benchmarks/2026-12-31-gcp-lru-persist.md](docs/benchmarks/2026-12-31-gcp-lru-persist.md).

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
