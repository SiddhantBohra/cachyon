# Cachyon

An in-memory data store and cache written in Rust that speaks the Redis wire
protocol (RESP2), so `redis-cli` and existing Redis client libraries work
with it unchanged.

**Status: early development. Not ready for production use.** Persistence is
written but not yet wired into the server.

## What works today

- Strings, counters and expiry: `GET`, `SET` (with its options), `INCR`,
  `EXPIRE`, `TTL`, `MGET`, `MSET`, `APPEND` and more.
- Hashes, lists, sets and sorted sets.
- Key-space commands: `DEL`, `EXISTS`, `TYPE`, `RENAME`, `KEYS`, `SCAN`,
  `DBSIZE`, `FLUSHALL`, `INFO`.
- A sharded, multi-threaded key space with lazy and background expiry.

Replies are checked against real Redis 8.12.2 by a compatibility suite
(`tests/compat.rs`).

## Planned

Vector search, a semantic cache for LLM responses, durable queues and
multi-tenancy. See [PLAN.md](PLAN.md).

## Build and run

```sh
cargo build --release
./target/release/cachyon --port 6379
```

Options: `--bind ADDR`, `--port PORT`, `--shards N`, `--maxclients N`.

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

The prompt completes command names with Tab, shows each command's arguments
as you type, and has `help`, `help <command>` and `help @<group>`. Output is
readable on a terminal and plain when piped; `--raw`, `--no-raw` and `--json`
choose explicitly. The exit status is 0 on success, 1 if the server answered
any command with an error, and 2 for a usage or connection problem. Run
`cachyon-cli --help` for every option.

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
