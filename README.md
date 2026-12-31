# Cachyon

An in-memory data store and cache written in Rust that speaks the Redis wire
protocol (RESP2 and RESP3), so `redis-cli` and existing Redis client libraries
work with it unchanged.

**Status: early development. Not ready for production use.**

## What works today

- Strings, counters, bitmaps and expiry: `GET`, `SET` (with its options),
  `INCR`, `EXPIRE`, `TTL`, `MGET`, `MSET`, `APPEND`, `LCS`, `BITFIELD` and more.
- Hashes (with per-field expiry and `HIMPORT` fieldsets: `HEXPIRE`, `HTTL`,
  `HGETEX`, `HSETEX`, `HIMPORT`), lists, sets (with per-member expiry), sorted
  sets, streams, HyperLogLog, Geo, sliced arrays (`AR*`) and vector sets (`V*`,
  HNSW search with `FILTER` and `DUMP`/`RESTORE`).
- Key-space commands: `DEL`, `EXISTS`, `TYPE`, `RENAME`, `COPY`, `KEYS`,
  `SCAN`, `SORT`, `DUMP`, `RESTORE`, `BLESS`, `DBSIZE`, `SELECT`, `FLUSHALL`.
- Transactions (`MULTI`/`EXEC`/`WATCH`), blocking commands (`BLPOP`, `BZPOPMIN`,
  `XREAD BLOCK`, `CLIENT UNBLOCK`), pub/sub (including sharded channels), Lua
  scripting (`EVAL`, `EVALSHA`, `SCRIPT`) and `FUNCTION`/`FCALL`.
- Access control (`ACL`, `AUTH`, `--requirepass`, `--aclfile`), connection
  features (`CLIENT TRACKING`, `CLIENT PAUSE`, `CLIENT LIST`/`INFO`),
  persistence commands (`SAVE`, `BGSAVE`, `BGREWRITEAOF`, `LASTSAVE`,
  `SHUTDOWN`, `WAIT`, `WAITAOF`), introspection (`INFO`, `CONFIG`, `MEMORY`,
  `ROLE`, `LOLWUT`, `HOTKEYS`) and diagnostics (`SLOWLOG`, `LATENCY`,
  `MONITOR`, `DEBUG`).
- A sharded, multi-threaded key space with lazy and background expiry.

Replies are checked against real Redis 8.12.2 by a compatibility suite
(`tests/compat.rs`) in both RESP2 and RESP3.

## Planned

A semantic cache for LLM responses, durable queues, multi-tenancy, and
multi-node clustering/replication. See [PLAN.md](PLAN.md).

## Build and run

```sh
cargo build --release
./target/release/cachyon --port 6379
```

Options: `--bind ADDR`, `--port PORT`, `--shards N`, `--maxclients N`,
`--requirepass PASSWORD`, `--aclfile PATH`, `--enable-debug-command no|local|yes`.

Persistence is off unless `--dir PATH` is given. Then every change is
appended to a write-ahead log in `PATH`, the log is compacted into a snapshot
once it reaches `--snapshot-threshold SIZE` (default `64m`; `0` never
compacts), and both are replayed at startup. `--appendfsync always` replies
to a write only once it is fsynced (concurrent writes share an fsync);
`--appendfsync everysec` (the default) replies once the write is in the log
file and fsyncs about once a second: as with Redis, killing the server loses
no acknowledged write, and an OS crash or power failure can lose up to about
a second of them. A data
directory is locked: a second server cannot use it at the same time.

## Command-line client

```sh
./target/release/cachyon-cli                        # interactive prompt
./target/release/cachyon-cli SET greeting hello     # one command
./target/release/cachyon-cli --json HGETALL user:1  # JSON output
printf 'SET a 1\nINCR a\n' | ./target/release/cachyon-cli   # commands from a pipe
```

`cachyon://[USER]:PASSWORD@HOST:PORT/DB` (or `redis://...`), `-a PASSWORD`,
`--user USER` and `-n DB` authenticate and select database `DB` after
connecting. The prompt completes all 301 command names with Tab, shows each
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
median of 3 rounds. Thousands of operations per second:

| Workload | Cachyon 16 thr | Redis 8.12, 1 thr | Redis 8.12, 8 I/O thr | Valkey 9.2, 8 I/O thr | Dragonfly 16 thr (`io_uring`) |
|---|---:|---:|---:|---:|---:|
| SET, batches of 64 | **5,677** | 1,140 | 1,342 | 1,377 | 3,195 |
| GET, batches of 64 | **5,481** | 1,438 | 1,582 | 1,996 | 3,631 |
| 1:10 SET:GET, batches of 16 | **4,941** | 877 | 1,589 | 1,571 | 2,794 |
| 1:10 SET:GET, hot keys | **5,037** | 913 | 1,648 | 1,543 | 2,904 |
| 1:10 SET:GET, 1 KB values | **2,129** | 502 | 1,126 | 1,105 | 1,443 |
| SET, unbatched | **380** | 113 | 347 | 308 | 363 |

Cachyon leads 8 of 9 workloads — beating Dragonfly (with native `io_uring`),
Valkey 9.2, and Redis 8.12 while using less server CPU and lower p99 latency on
batched traffic. Machines, method, every workload (including 16 KB values and
the 1–16 thread sweep), caveats, and laptop/crash runs are in
[docs/benchmarks](docs/benchmarks/README.md).

## Test

```sh
cargo test
# Compare replies with a real Redis:
docker run --rm -d --name cachyon-ref-compat -p 6406:6379 redis:8.12.2
CACHYON_COMPAT_REDIS=127.0.0.1:6406 cargo test --test compat -- --nocapture
docker stop cachyon-ref-compat
```

## License

MIT
