# Cachyon — Implementation Plan

**Status:** Approved (Dec 10, 2026)
**Owner:** handoff-ready (intended for a cheaper/other agent to execute)
**Repo:** https://github.com/SiddhantBohra/cachyon

---

## 1. Executive summary

Cachyon is an **AI-native, in-memory data store** written in Rust, shipped as a **single static binary**, speaking the **RESP2 wire protocol** (so `redis-cli` and every existing Redis client library work unchanged).

The thesis: AI agents today glue together 3–5 systems — Redis (cache/session), a vector DB (RAG/tool selection), a queue (BullMQ/Redis Streams/SQS), a semantic cache (GPTCache), and an agent-memory layer (Mem0/Zep). Cachyon collapses all of these into **one binary** with first-class commands for each, plus **multi-tenancy**. The differentiation is *unification at the storage/query engine layer*, not raw QPS.

The aim is to be the best store for this job on its own terms, not to beat any particular system.

---

## 2. Landscape (why this, why now) — verified Dec 2026

| Category | Incumbents | Notes |
|---|---|---|
| In-memory KV/cache | Redis 8.x, Valkey, Dragonfly, KeyDB, Memcached, Garnet | Redis tri-licensed (RSALv2/SSPL/AGPL); now bundles vector sets natively. Valkey is the dominant OSS fork. Dragonfly (32k★): shared-nothing + VLL lock manager + Dash table, ~25× Redis. |
| Vector DBs | Pinecone, Qdrant, Weaviate, Milvus, Chroma, LanceDB, pgvector | Every cache layer (Redis Query Engine, Dragonfly) is adding vectors too — so "has vectors" is table stakes, not a moat. |
| Agent memory / semantic cache | Mem0 (70k★), Zep, Letta/MemGPT, LangMem, GPTCache | Mem0 is an *application framework* that needs an LLM + external vector store; it does not replace cache/queue/semantic-cache. |

**Implication:** the space is crowded and converging. The open gap is the **engine underneath** agent stacks — not "another vector DB" and not "another faster cache," but a single self-hostable binary that unifies them.

---

## 3. Decisions already made (do not re-litigate)

- **Language:** Rust (single binary, real multi-core scaling, no GC pauses).
- **Wire protocol:** RESP2 (redis-cli + all clients work). Add RESP3 later if needed.
- **Embeddings:** **pluggable.** Default = client sends raw vectors (server stays a pure query engine, no ML deps, sub-ms). Optional server-side embedding behind a Cargo feature (`ort` / ONNX Runtime). Never require a model server for the default path.
- **Scope for v1:** single-node, multi-core. Multi-node is the explicit end-state (Layer 3) but NOT in the first milestone.
- **Priorities:** Core KV + RESP · Vector search + semantic cache · Durable queues/tasks · Multi-tenant namespaces.

---

## 4. Architecture (three layers)

```
┌─ Layer 3: Distribution ─────────────────────────────────────────┐
│  Raft per range · consistent hashing + vnodes · server-side     │
│  routing · cross-range multi-key · auto-rebalance               │
├─ Layer 2: AI-native primitives (the wedge) ─────────────────────┤
│  HNSW + SIMD · semantic cache · durable queues · memory ·       │
│  multi-tenancy/quotas · pluggable embeddings                    │
├─ Layer 1: Single-node engine ───────────────────────────────────┤
│  thread-per-core shards · VLL-style multi-key coherence ·       │
│  Dash-style table · WAL + fork-less snapshot · TTL · RESP2      │
└─────────────────────────────────────────────────────────────────┘
```

### 4.1 Layer 1 — single-node engine

- **Shared-nothing sharding:** N shards (N ≈ CPU cores), `shard = hash(key) % N`. Each shard owns a contiguous keyspace slice.
  - v1 implementation: each shard = `parking_lot::Mutex<HashMap<Bytes, Entry>>`. Lock is *uncontended* in the hot path (only the owning worker + occasional cross-shard commands touch it).
  - v1 alternative (acceptable): a concurrent sharded map (`dashmap`) with `with_shard_amount(cpu_count)`.
- **Multi-key atomicity:** acquire the involved shards' locks in **sorted shard-index order** (deadlock-free). This gives atomic multi-key ops *without* a global lock. Upgrade path: VLL lock manager (lock-free) in P3.
- **Data types:** string, hash, list, set, sorted set (+ vector, stream/queue in Layer 2).
- **TTL:** lazy expiry on read + background sweeper (rotating scan). Store `expires_at: Option<Instant>` per entry. (Timing wheel is a later optimization.)
- **Persistence:** append-only WAL (group commit, `--fsync always|everysec`) + logical snapshot (`SAVE`/`BGSAVE`), replay on startup.

### 4.2 Layer 2 — AI-native primitives

- **Vector index:** HNSW per tenant, metric = cosine/euc/dot. Search takes `&self` (concurrent reads), insert/delete `&mut self` (under per-tenant `RwLock`). `efConstruction`, `M`, `efSearch` configurable.
- **Semantic cache commands:**
  - `SEMSET <key> <vector> <value>` — store embedding + payload.
  - `SEMGET <vector> [threshold] [k]` — nearest cached entry within cosine-similarity threshold.
  - `SEMDEL <key>`.
  - (With server-side embedding feature: `SEMSET key "raw text" value` instead of raw vector.)
- **Durable queues:** `QPUSH` / `QPOP [lease_ms]` / `QACK` / `QNACK` / `QDLQ` / `QLEN` / `QPENDING`. At-least-once: `QPOP` issues a lease; expired leases return to available on next `QPOP`; `QNACK` retries with a cap then dead-letters.
- **Multi-tenancy:** `TENANT CREATE/DROP/LIST`, `SELECT <tenant>`, per-tenant `QUOTA` (max keys / bytes). Every key/queue/vector index is tenant-scoped.

### 4.3 Layer 3 — multi-node (end-state, NOT v1)

- **Replication:** Raft group per range (leader + followers), quorum ack = durability → **linearizable writes**.
- **Partitioning:** consistent hashing with vnodes (no 16384-slot ceiling).
- **Routing:** server-side — any node accepts any key and forwards to the range leader; no MOVED/ASK, `redis-cli` works unmodified.
- **Consistency tunability:** per-command durability level (fast/async → linearizable), group-commit batching to amortize sync-replication latency.
- **Rebalance:** automatic on node join/leave.
- Build order: routing + async replication → Raft → cross-range txns → auto-rebalance.

---

## 5. Tech choices

| Concern | v1 | Perf phase (P3) |
|---|---|---|
| Runtime / I/O | tokio + epoll | io_uring (tokio-uring / glommio) |
| Store | sharded map (dashmap / per-shard Mutex) | custom Dash-style table |
| Multi-key | sorted-shard locks | VLL lock manager |
| Snapshot | fork()+COW | userfaultfd fork-less COW |
| Vectors | HNSW, scalar kernels | SIMD (AVX-512) + int8/binary quantization |
| Replication | — | Raft (openraft or hand-rolled) |
| Embeddings | client vectors | `ort` ONNX provider (feature-gated) |

**Dependencies (already in Cargo.toml):** tokio, bytes, dashmap, parking_lot, tokio-util (codec), rand, ordered-float, tracing, tracing-subscriber, anyhow.

---

## 6. Phased roadmap

Each phase has a hard exit gate. Do not start the next phase until the gate passes.

### P0 — Benchmark harness + sharding spike (2–3 days)
- Build a minimal SET/GET benchmark that compares a single-threaded map vs. a sharded map across cores.
- **Exit:** sharded > single-threaded on a multi-core machine, in our own harness, with methodology documented.

### P1 — Single-node engine (first real milestone)
- RESP2 codec (parse + encode), TCP server (tokio + `tokio_util::codec::Framed`).
- Sharded store + TTL + WAL/snapshot.
- Commands (see §7 for the exact list).
- **Exit:** `redis-cli` talks to it; survives restart (WAL replay); local benchmark beats single-threaded Redis on SET/GET.

### P2 — AI layer
- HNSW index + `SEMSET`/`SEMGET`/`SEMDEL`.
- Durable queues (`QPUSH`…`QDLQ`).
- Multi-tenancy (`TENANT …`, `SELECT`) + quotas.
- Pluggable embeddings (client vectors now; `ort` feature scaffold).
- **Exit:** a full agent workflow (tool-call queue + memory + semantic cache) runs on one binary.

### P3 — Performance deep-dive
- VLL lock manager, Dash-style table, SIMD distance kernels, io_uring, fork-less snapshot, vector quantization.
- **Exit:** KV within striking distance of Dragonfly; vector/semantic ops ahead of it. Publish benchmarks *with* methodology + hardware.

### P4 — Multi-node
- See §4.3 build order. **Exit:** linearizable writes + cross-range multi-key — strictly stronger than Redis Cluster.

### P5 — Ecosystem
- Client SDKs, k8s operator, Prometheus metrics, docs.

---

## 7. P1 command list (exact scope for the cheaper agent)

**Core KV:** `PING`, `ECHO`, `SET`, `GET`, `DEL`, `EXISTS`, `INCR`, `DECR`, `EXPIRE`, `PEXPIRE`, `TTL`, `PTTL`, `PERSIST`, `KEYS`, `SCAN`, `DBSIZE`, `FLUSHDB`, `FLUSHALL`, `TYPE`, `RENAME`, `APPEND`, `GETSET`, `SETNX`, `MGET`, `MSET`, `INCRBY`, `DECRBY`, `SETEX`.

**Hashes:** `HSET`, `HGET`, `HMSET`, `HMGET`, `HDEL`, `HGETALL`, `HLEN`, `HEXISTS`, `HINCRBY`, `HKEYS`, `HVALS`.

**Lists:** `LPUSH`, `RPUSH`, `LPOP`, `RPOP`, `LRANGE`, `LLEN`, `LINDEX`, `LSET`, `LTRIM`.

**Sets:** `SADD`, `SREM`, `SMEMBERS`, `SISMEMBER`, `SCARD`, `SPOP`, `SRANDMEMBER`, `SUNION`, `SINTER`, `SDIFF`.

**Sorted sets:** `ZADD`, `ZREM`, `ZRANGE`, `ZREVRANGE`, `ZSCORE`, `ZCARD`, `ZRANK`, `ZINCRBY`, `ZRANGEBYSCORE`.

**Server/other:** `INFO`, `SELECT`, `CLIENT`, `SHUTDOWN`, `SAVE`, `BGSAVE`, `DBSIZE`.

**AI-native (P2, not P1):** `SEMSET`, `SEMGET`, `SEMDEL`, `QPUSH`, `QPOP`, `QACK`, `QNACK`, `QDLQ`, `QLEN`, `QPENDING`, `TENANT …`.

---

## 8. Suggested crate layout

```
cachyon/
├── Cargo.toml
├── src/
│   ├── main.rs          # server binary
│   ├── bin/cli.rs       # minimal client binary
│   ├── lib.rs           # module root + public API
│   ├── resp.rs          # RESP2 encode/parse (standalone parser: parse(buf) -> (Resp, consumed))
│   ├── value.rs         # Value enum (String/List/Hash/Set/ZSet)
│   ├── store.rs         # sharded store + TTL
│   ├── vector.rs        # HNSW + distance metrics
│   ├── semcache.rs      # semantic cache over HNSW
│   ├── queue.rs         # durable queue (leases/retries/DLQ)
│   ├── tenant.rs        # Tenant + registry + quotas
│   ├── engine.rs        # command dispatch + execution + WAL logging
│   ├── persist.rs       # WAL (group commit) + snapshot (logical dump/replay)
│   └── server.rs        # TCP server + connection loop
└── tests/integration.rs # spin up server, run RESP commands
```

---

## 9. Persistence model (v1)

Implemented in `src/persist.rs` (storage format and recovery) and `src/journal.rs` (wiring into the server); their module docs are the authority. Summary:

- **Records:** one record is one command, a RESP array of bulk strings exactly as a client would send it (no wrapper). Files are records back to back. Any command the server accepts (up to `MAX_COMMAND_ARGS` arguments, `MAX_BULK_LEN` bytes each) can be logged. No checksums: replay detects damage only where the bytes stop being valid RESP.
- **WAL:** a series of generation files `wal-<generation>.log` in the data directory. Group commit: `Wal::submit` fixes a record's place in the log, `Wal::wait` blocks until it is safe; the first waiter writes everything pending for all waiters, and a background thread writes records nobody waits for. Fsync policy `Always` (wait returns once the record is fsynced; concurrent waiters share fsyncs) or `EverySec` (returns once the record is `write()`n to the file; fsync about once a second). Fail-stop: the first failed write or fsync poisons the log for good, with no retry.
- **Snapshot:** `snapshot.resp`, a header record naming the first WAL generation it does *not* contain, the data records, and a footer record holding the record count (data records that could be mistaken for the footer are escaped). Written to `snapshot.resp.tmp`, fsynced, renamed into place, directory fsynced.
- **Taking a snapshot** (`DataDir::begin_snapshot` → `write` → `commit`): cut the log (fsync `wal-G`, start `wal-(G+1)`), write the snapshot with header `G+1`, publish it, then delete `wal-g` for `g <= G`. Commands are not idempotent, so this ordering guarantees each is applied exactly once after any crash.
- **Startup** (`DataDir::open`): take an exclusive lock on the directory; delete any `.tmp`; load the snapshot (a missing header or footer is an error); delete WAL generations it covers; replay the rest in order. A torn final record is truncated away only in the last non-empty generation; damage anywhere else is an error. Append to the highest generation.
- **Caller rules** (the module cannot check them): call `Wal::submit` while still holding the lock that ordered the apply (the shard lock), then release it and `wait`, so log order matches apply order and fsyncs are shared. Call `begin_snapshot` while holding a lock that excludes every `submit` (all shard locks), and capture the state to dump before releasing it, so the snapshot holds exactly the records accepted before the cut.
- **Server wiring:** wired into the server by `src/journal.rs`. Every command that changes the store is logged as its effect (relative expiries as absolute times, SPOP as SREM, expired-key removals as DEL); commands that change nothing are not logged. Records are submitted under the shard lock and a write is acknowledged only once its record is safe under `--appendfsync` (needs `--dir`): `always` waits for the fsync; `everysec` (the default) waits for the `write()` to the log file and fsyncs about once a second, so killing the process loses no acknowledged write and only an OS crash or power loss can lose up to about a second. A snapshot is taken in the background when the log passes `--snapshot-threshold`, with a pause of a few milliseconds.
- **Commands** (`src/commands/persistence.rs`, which is the authority): `SAVE` takes a snapshot on the spot and `BGSAVE`/`BGREWRITEAOF` ask the background thread for one, whatever the size of the log (the dump and the AOF rewrite are the same compaction here); `LASTSAVE` is when the last snapshot was written; `SHUTDOWN` takes one (unless `NOSAVE`, which loses nothing: the log is still flushed and fsynced) and stops the server as SIGTERM does; `WAITAOF 1 ...` fsyncs the log before answering. Without `--dir` nothing can be saved, and `SAVE`, `BGSAVE`, `BGREWRITEAOF` and `SHUTDOWN SAVE` say so instead of answering `OK`. `WAIT`/`WAITAOF` answer as a Redis with no replicas does.
- **Queue semantics note** (for when queues land): log `QPUSH`, `QACK`, `QNACK`; do **not** log `QPOP` (transient lease) — this yields correct at-least-once redelivery after crash.

---

## 10. Performance strategy

1. **Throughput:** sharded-by-core hot path with no global lock, so throughput grows with cores.
2. **KV engine:** adopt VLL (lock-free multi-key) + Dash-style table + fork-less snapshot in P3.
3. **Vectors:** SIMD distance kernels, int8/binary quantization, embedding-shaped memory layout.
4. **Guardrail:** never publish a benchmark without hardware + methodology. Any performance claim must be reproducible or it's marketing and will be torn apart.

---

## 11. Risks & guardrails

- **Honest scope:** P3+P4 together are a multi-year, funded-team effort (Dragonfly and CockroachDB each spent years here). Ship P1→P2 first; they are independently valuable.
- **Crowded market:** Redis/Valkey/Dragonfly are converging on AI features. The durable moat is *unification + agent primitives + multi-tenancy*, not "has vectors."
- **Distributed bug tax:** a distributed bug = a single-node bug + a timing bug. Build the single-node core solid before adding Raft/rebalance.
- **Keep the default binary small:** server-side embedding is opt-in via feature flag; never in the default build.

---

## 12. First task for the executing agent

1. Confirm `cargo --version` (Rust 1.96 present).
2. Implement `src/resp.rs` (standalone RESP2 parser + encoder, with `Incomplete` vs `Invalid` error distinction).
3. Implement `src/value.rs` (Value enum + ZSet inner).
4. Implement `src/store.rs` (sharded store + TTL with lazy expiry + sweeper).
5. Wire a minimal `src/server.rs` + `src/engine.rs` supporting `PING`, `SET`, `GET`, `DEL`, `INCR`, `EXPIRE`, `TTL`, `DBSIZE`.
6. `cargo build` + `cargo test`, then verify with `redis-cli` against the running binary.
7. Add the P0 benchmark harness and record the single-threaded-vs-sharded numbers.

**Definition of done for P1:** `redis-cli` connects, core commands work, data survives restart, benchmark shows multi-core scaling.

---

## 13. Model selection for the executing agent

Tiered model usage (from the available catalog, verified Dec 2026):

- **Boilerplate** (RESP encode/decode, the ~30 KV commands, tests, WAL plumbing) → **Claude Haiku 5.5** ($0.10/$0.50) or **GPT-6 Luna** (same price). Try the **free** models first (Muse Ember Free / Beam Contributor) — zero cost to check quality.
- **Hard algorithmic core** (HNSW insert/search, sharded multi-key locking, VLL in P3, Raft in P4) → step up to **DeepSeek V4 Pro** ($0.66/$1.98) or **MiniMax M4** ($0.80/$3.10).
- **Stuck on borrow-checker / deadlock** → escalate just that one task to a pro model; do not re-run the whole build on it.
- **Embeddings (server-side, P2):** prefer a self-hosted ONNX model (`bge-small-en` / `all-MiniLM-L6-v2` via the `ort` crate) over hosted `text-embedding-3-large`, to keep the default binary self-contained and offline-capable.

Rough cost math: even a large build (~2M in / 500K out) on Haiku is ~$0.45. Optimize for "compiles first time" and "no concurrency bugs," not the absolute cheapest model — subtle Rust errors are where the real token burn happens.
