# Cachyon

An in-memory data store and cache written in Rust that speaks the Redis wire
protocol (RESP2), so `redis-cli` and existing Redis client libraries work
with it unchanged. The engine is its own design, not a port of Redis.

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
redis-cli -p 6379 ping
```

Options: `--bind ADDR`, `--port PORT`, `--shards N`, `--maxclients N`.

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
