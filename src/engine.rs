//! Command dispatch and execution.

use crate::cluster::Cluster;
use crate::commands;
use crate::diagnostics::Diagnostics;
use crate::journal::{self, Journal};
use crate::persist::Ticket;
use crate::replication::Replication;
use crate::resp::{LargeOut, Resp, LARGE_BULK_THRESHOLD};
use crate::scripting::{self, Scripting};
use crate::store::{
    now_ms, EvictOutcome, EvictionPolicy, Hooks, Shard, Store, StringView, DATABASES, INLINE_MAX,
};
use crate::value::{Value, ValueRef};
use bytes::{BufMut, Bytes, BytesMut};
use parking_lot::Mutex;
use std::path::PathBuf;
use std::sync::atomic::{AtomicU16, Ordering as AtomicOrdering};
use std::sync::{Arc, OnceLock};
use std::time::{SystemTime, UNIX_EPOCH};

/// A command either produces a reply or fails with an error reply; using
/// `Result` lets handlers bail out with `?`.
pub(crate) type Reply = Result<Resp, Resp>;

pub(crate) const WRONG_TYPE: &str = "WRONGTYPE Operation against a key holding the wrong kind of value";
pub(crate) const NOT_INTEGER: &str = "ERR value is not an integer or out of range";
pub(crate) const SYNTAX: &str = "ERR syntax error";
/// Exact Redis 8 error reply when `used_memory > maxmemory` and a
/// memory-increasing command cannot proceed.
pub(crate) const OOM: &str = "OOM command not allowed when used memory > 'maxmemory'.";

/// What Redis says when an INCRBYFLOAT operand or sum is infinite.
const INCREMENT_NOT_FINITE: &str = "ERR increment would produce NaN or Infinity";

/// What Redis says when a value INCRBYFLOAT reads is not a number.
const NOT_FLOAT: &str = "ERR value is not a valid float";

/// What Redis says when a condition is given to DELEX for a key that does
/// not hold a string.
const CONDITION_NOT_STRING: &str = "ERR Key should be of string type if conditions are specified";

/// What Redis says when INCREX is given a lower bound above its upper bound.
const BOUNDS_CROSSED: &str = "ERR LBOUND can't be greater than UBOUND";

/// Redis refuses to build a string longer than this (`proto-max-bulk-len`).
const MAX_STRING_LEN: usize = 512 * 1024 * 1024;

/// Longest command name the dispatcher can recognise. Longer names cannot
/// name a command, so they are reported as unknown without being copied.
const MAX_COMMAND_NAME: usize = 32;

/// Executes commands against a [`Store`], logging their changes to a
/// [`Journal`] if one is installed.
///
/// # Databases
///
/// A command has no connection, and so no current database, by the time it
/// reaches a command module: it is handed the [`Store`] of the database it
/// is to run in, and every lock it takes through that store opens that
/// database (see "Databases" in [`crate::store`]). The engine keeps one
/// such store per database, made once, and whoever calls it says which:
/// the server passes each connection's database
/// ([`execute_deferred_in`](Engine::execute_deferred_in),
/// [`exec_with`](Engine::exec_with)), replay passes the database a record
/// names, and a blocked command is run again in the database it was sent
/// in. Choosing the store is one array index, so a command in database 0
/// costs what it did when there was no other.
/// Composite store hook that fans out lock/unlock notifications to an
/// optional on-disk [`Journal`] and the [`Replication`] stream. Installed
/// lazily on `Store` so standalone servers with neither persistence nor
/// replicas never invoke it.
struct EngineHooks {
    journal: OnceLock<Arc<Journal>>,
    replication: Arc<Replication>,
}

impl Hooks for EngineHooks {
    fn unlocking(&self, indexes: &[usize], shards: &mut [&mut Shard]) {
        let records = journal::extract_unlock_records(shards);
        if records.is_empty() {
            return;
        }
        let lane = match indexes {
            [index] => Some(*index),
            _ => None,
        };
        let ticket = self
            .journal
            .get()
            .and_then(|journal| journal.submit_records(lane, &records));
        let repl_offset = self.replication.feed_records(&records);
        journal::note_unlock_outcome(ticket, repl_offset);
    }
}

pub struct Engine {
    /// The store of each database, by index.
    databases: Box<[Store]>,
    journal: Option<Arc<Journal>>,
    /// Composite store hooks shared by all 16 database views.
    hooks: Arc<EngineHooks>,
    /// Primary -> replica replication coordinator.
    replication: Arc<Replication>,
    /// Multi-node clustering coordinator (disabled in standalone mode).
    cluster: Arc<Cluster>,
    /// The script interpreter and what is known of the script it runs.
    scripting: Scripting,
    /// When the engine started, and whether `SHUTDOWN` has asked it to stop.
    lifecycle: commands::persistence::Lifecycle,
    /// What the server counts and can be told about itself: see
    /// [`commands::stats`].
    stats: Arc<commands::stats::ServerStats>,
    /// The slow log, the monitors and the latencies: see
    /// [`crate::diagnostics`].
    diagnostics: Diagnostics,
    /// Config file loaded at startup (for `CONFIG REWRITE`).
    config_file: Mutex<Option<PathBuf>>,
    /// Serializes concurrent `CONFIG REWRITE` calls.
    config_rewrite_lock: Mutex<()>,
    /// Configured Prometheus metrics HTTP endpoint (`0` = disabled).
    metrics_port: AtomicU16,
    metrics_bind: Mutex<String>,
}

impl Default for Engine {
    fn default() -> Engine {
        Engine::new(Store::with_default_shards())
    }
}

impl Engine {
    pub fn new(mut store: Store) -> Engine {
        let replication = Arc::new(Replication::new_with_flag(
            store.shard_count(),
            Some(store.replica_flag()),
        ));
        let hooks = Arc::new(EngineHooks {
            journal: OnceLock::new(),
            replication: Arc::clone(&replication),
        });
        store.set_lazy_hooks(Arc::clone(&hooks) as _);
        Engine {
            databases: (0..DATABASES as u32).map(|db| store.database(db)).collect(),
            journal: None,
            hooks,
            replication,
            cluster: Arc::new(Cluster::new_disabled()),
            scripting: Scripting::new(),
            lifecycle: commands::persistence::Lifecycle::new(),
            stats: Arc::default(),
            diagnostics: Diagnostics::default(),
            config_file: Mutex::new(None),
            config_rewrite_lock: Mutex::new(()),
            metrics_port: AtomicU16::new(0),
            metrics_bind: Mutex::new(String::new()),
        }
    }

    /// Record the configuration file path loaded at startup so `CONFIG REWRITE`
    /// can atomically persist runtime configuration changes.
    pub fn set_config_file(&self, path: PathBuf) {
        *self.config_file.lock() = Some(path);
    }

    /// Configuration file path loaded at startup, if any.
    pub fn config_file(&self) -> Option<PathBuf> {
        self.config_file.lock().clone()
    }

    /// Lock guard serializing concurrent `CONFIG REWRITE` operations.
    pub(crate) fn lock_config_rewrite(&self) -> parking_lot::MutexGuard<'_, ()> {
        self.config_rewrite_lock.lock()
    }

    /// Record the configured Prometheus metrics HTTP endpoint (`0` = disabled).
    pub fn set_metrics_config(&self, bind: impl Into<String>, port: u16) {
        *self.metrics_bind.lock() = bind.into();
        self.metrics_port.store(port, AtomicOrdering::Relaxed);
    }

    /// Configured Prometheus metrics HTTP port (`0` = disabled).
    pub fn metrics_port(&self) -> u16 {
        self.metrics_port.load(AtomicOrdering::Relaxed)
    }

    /// Configured Prometheus metrics HTTP bind address (empty if unset).
    pub fn metrics_bind(&self) -> String {
        self.metrics_bind.lock().clone()
    }

    /// The engine's replication coordinator: see [`crate::replication`].
    #[inline]
    pub fn replication(&self) -> &Arc<Replication> {
        &self.replication
    }

    /// The engine's cluster coordinator: see [`crate::cluster`].
    #[inline]
    pub fn cluster(&self) -> &Arc<Cluster> {
        &self.cluster
    }

    /// When the engine started, and whether `SHUTDOWN` has asked whoever
    /// serves it to stop: see [`commands::persistence`].
    pub fn lifecycle(&self) -> &commands::persistence::Lifecycle {
        &self.lifecycle
    }

    /// What `INFO` reports and `CONFIG` sets: see [`commands::stats`].
    #[inline]
    pub fn stats(&self) -> &Arc<commands::stats::ServerStats> {
        &self.stats
    }

    /// What the server can tell about itself: see [`crate::diagnostics`].
    #[inline]
    pub fn diagnostics(&self) -> &Diagnostics {
        &self.diagnostics
    }

    /// What the server keeps for scripts: see [`crate::scripting`].
    #[inline]
    pub(crate) fn scripting(&self) -> &Scripting {
        &self.scripting
    }

    /// The store of database 0.
    pub fn store(&self) -> &Store {
        &self.databases[0]
    }

    /// The store of database `db`.
    ///
    /// # Panics
    /// If there is no such database.
    pub fn database(&self, db: u32) -> &Store {
        &self.databases[db as usize]
    }

    /// From now on, log every change to `journal` (see [`crate::journal`]).
    pub fn set_journal(&mut self, journal: Arc<Journal>) {
        // A snapshot keeps the libraries of functions too.
        journal.set_libraries(self.scripting.libraries());
        let _ = self.hooks.journal.set(Arc::clone(&journal));
        self.databases[0].activate_hooks();
        self.journal = Some(journal);
    }

    pub fn journal(&self) -> Option<&Arc<Journal>> {
        self.journal.as_ref()
    }

    /// Run one command (name followed by its arguments) at the current time,
    /// in database 0. With a journal, returns once the command's changes are
    /// durable.
    pub fn execute(&self, args: &[Bytes]) -> Resp {
        self.execute_at(args, now_ms())
    }

    /// Run one command in database 0 as if the wall clock read `now`
    /// (milliseconds since the Unix epoch). With a journal, returns once the
    /// command's changes are durable.
    ///
    /// The reply is the RESP2 one: a caller of this has no connection, and
    /// so no protocol to choose. [`execute_deferred`](Engine::execute_deferred)
    /// and [`exec`](Engine::exec), which the server uses, return the reply
    /// as the command built it, to be written in either protocol (see
    /// [`crate::resp`]).
    pub fn execute_at(&self, args: &[Bytes], now: u64) -> Resp {
        self.execute_in(0, args, now)
    }

    /// [`execute_at`](Engine::execute_at) in database `db`.
    ///
    /// # Panics
    /// If there is no such database.
    pub fn execute_in(&self, db: u32, args: &[Bytes], now: u64) -> Resp {
        // A script is not logged as a command is: see `crate::scripting`.
        if let Some(kind) = args.first().and_then(|name| scripting::Kind::of(name)) {
            let (mut reply, ticket) = self.script_command(kind, db, args, false, &mut scripting::nobody, Some(now));
            if let (Some(ticket), Some(journal)) = (ticket, &self.journal) {
                journal.wait_blocking(ticket);
            }
            reply.make_resp2();
            return reply;
        }
        // Always install the stack-only TLS recording scope (zero heap
        // allocations) gated by `hooks_active_flag()`, so an in-flight write
        // that races with the first replica's `PSYNC` cut never drops its
        // mutation when `Hooks::unlocking` runs.
        let active = self.store().hooks_active_flag();
        let (mut reply, ticket, _) =
            journal::record_with(db, args, now, Some(active), || self.dispatch(db, args, now));
        if let (Some(ticket), Some(journal)) = (ticket, &self.journal) {
            journal.wait_blocking(ticket);
        }
        self.serve_blocked();
        reply.make_resp2();
        reply
    }

    /// Run one command at the current time, in database 0, without waiting
    /// for its changes to be durable: the reply must not be sent before
    /// [`durable`](Engine::durable) has returned for the ticket.
    pub fn execute_deferred(&self, args: &[Bytes]) -> (Resp, Option<Ticket>) {
        self.execute_deferred_in(0, args)
    }

    /// [`execute_deferred`](Engine::execute_deferred) in database `db`.
    ///
    /// # Panics
    /// If there is no such database.
    pub fn execute_deferred_in(&self, db: u32, args: &[Bytes]) -> (Resp, Option<Ticket>) {
        if let Some(kind) = args.first().and_then(|name| scripting::Kind::of(name)) {
            return self.script_command(kind, db, args, crate::resp::for_resp3(), &mut scripting::nobody, None);
        }
        let now = now_ms();
        let active = self.store().hooks_active_flag();
        let (reply, ticket, _) =
            journal::record_with(db, args, now, Some(active), || self.dispatch(db, args, now));
        // The command's locks are released: whoever was blocked on a key it
        // gave something is served before its own client is answered. (One
        // load when nobody is blocked; see `crate::blocking`.)
        self.serve_blocked();
        (reply, ticket)
    }

    /// Apply one replicated command from the primary at `REPLAY_NOW = 0`
    /// without blocking on WAL fsync (the caller awaits durability once per
    /// batch). Wraps `FUNCTION` and `PEXPIREAT` in `journal::record_with` so
    /// the replica's own local WAL persists them as well.
    pub(crate) fn execute_replicated_in(&self, db: u32, args: &[Bytes]) -> (Resp, Option<Ticket>) {
        let active = self.store().hooks_active_flag();
        if args
            .first()
            .is_some_and(|n| n.eq_ignore_ascii_case(b"FUNCTION"))
        {
            let (reply, ticket, _) = journal::record_with(
                db,
                args,
                journal::REPLAY_NOW,
                Some(active),
                || self.replay_function(args),
            );
            return (reply, ticket);
        }
        if let [name, key, at] = args {
            if name.eq_ignore_ascii_case(b"PEXPIREAT") {
                if let Some(at) = std::str::from_utf8(at)
                    .ok()
                    .and_then(|s| s.parse::<u64>().ok())
                {
                    let (reply, ticket, _) = journal::record_with(
                        db,
                        args,
                        journal::REPLAY_NOW,
                        Some(active),
                        || {
                            let ok = self
                                .database(db)
                                .lock(key)
                                .set_expiry(key, Some(at), journal::REPLAY_NOW);
                            Resp::Integer(i64::from(ok))
                        },
                    );
                    return (reply, ticket);
                }
            }
        }
        let (reply, ticket, _) = journal::record_with(
            db,
            args,
            journal::REPLAY_NOW,
            Some(active),
            || self.dispatch(db, args, journal::REPLAY_NOW),
        );
        self.serve_blocked();
        (reply, ticket)
    }

    /// Direct-write fast path for `GET key`: writes the RESP2 or RESP3 reply
    /// directly into `output` while holding the shard lock, avoiding the
    /// intermediate `Bytes::copy_from_slice` heap allocation and second copy.
    ///
    /// When `write` is `false` (`CLIENT REPLY OFF`/`SKIP`), the lookup still
    /// runs (updating hits/misses and lazy expiry / WAL) without appending
    /// bytes to `output`.
    #[inline]
    pub(crate) fn execute_get_into(
        &self,
        db: u32,
        args: &[Bytes],
        resp3: bool,
        write: bool,
        output: &mut BytesMut,
        large: &mut LargeOut,
    ) -> Option<Ticket> {
        debug_assert_eq!(args.len(), 2);
        let key = &args[1];
        let now = now_ms();
        let store = &self.databases[db as usize];
        let mut run = || {
            let _counting = crate::store::count_lookups();
            let mut shard = store.lock(key);
            match shard.get_string_view(key, now) {
                Ok(None) => {
                    drop(shard);
                    if write {
                        output.put_slice(if resp3 { b"_\r\n" } else { b"$-1\r\n" });
                    }
                }
                Ok(Some(StringView::Inline(value))) => {
                    if write {
                        write_bulk_slice(output, value);
                    }
                }
                Ok(Some(StringView::Bytes(value))) => {
                    // Drop the shard mutex immediately after the O(1) Bytes
                    // clone so large-object reads never hold the lock during
                    // encoding or copying.
                    drop(shard);
                    if write {
                        if value.len() >= LARGE_BULK_THRESHOLD {
                            large.push_bulk(output, value);
                        } else {
                            write_bulk_slice(output, &value);
                        }
                    }
                }
                Err(()) => {
                    drop(shard);
                    if write {
                        output.put_u8(b'-');
                        output.put_slice(WRONG_TYPE.as_bytes());
                        output.put_slice(b"\r\n");
                    }
                }
            }
        };
        let ticket = if self.journal.is_some() || self.replication.is_streaming() {
            let (_, ticket, _) = journal::record_with(db, args, now, None, || {
                run();
                Resp::Null
            });
            ticket
        } else {
            run();
            None
        };
        self.serve_blocked();
        ticket
    }

    /// Reclaim up to `limit` expired keys per shard, as of `now` (see
    /// [`Store::sweep`]), and tell those blocked on a key that went.
    pub fn sweep(&self, now: u64, limit: usize) -> usize {
        let removed = self.store().sweep_and_tell(now, limit);
        self.serve_blocked();
        removed
    }

    /// Wait until the changes behind `ticket` (from
    /// [`execute_deferred`](Engine::execute_deferred); the largest of several
    /// covers them all) are durable.
    pub async fn durable(&self, ticket: Option<Ticket>) {
        if let (Some(ticket), Some(journal)) = (ticket, &self.journal) {
            journal.wait(ticket).await;
        }
    }

    /// Run `args` in database `db` at `now`.
    pub(crate) fn dispatch(&self, db: u32, args: &[Bytes], now: u64) -> Resp {
        let Some((name, rest)) = args.split_first() else {
            return Resp::error("ERR empty command");
        };
        let store = &self.databases[db as usize];
        // Command names are short: upper-case into a stack buffer instead of
        // allocating one String per command just to dispatch it.
        let mut buffer = [0u8; MAX_COMMAND_NAME];
        let upper: &[u8] = match buffer.get_mut(..name.len()) {
            Some(slot) => {
                slot.copy_from_slice(name);
                slot.make_ascii_uppercase();
                slot
            }
            None => b"",
        };
        // Enforce `maxmemory` only when configured (> 0) and exceeded. When
        // `maxmemory == 0` (the default), this is a single relaxed load on a
        // read-only cache line. Commands arriving on a replica's master link
        // bypass maxmemory enforcement (matching Redis `replica-ignore-maxmemory yes`).
        if store.maxmemory() != 0
            && store.used_memory() > store.maxmemory()
            && !crate::replication::in_master_link()
        {
            if let Err(oom) = self.enforce_maxmemory(upper, rest, now) {
                return oom;
            }
        }
        // Only the lookups of commands that read count as hits and misses.
        let _counting = commands::stats::reads(upper).then(crate::store::count_lookups);
        let reply = match upper {
            b"PING" => self.ping(rest),
            b"ECHO" => self.echo(rest),
            b"COMMAND" => commands::command::command(rest),
            b"SET" => self.set(store, rest, now),
            b"PSETEX" => self.psetex(store, rest, now),
            b"GET" => self.get(store, rest, now),
            b"GETDEL" => self.getdel(store, rest, now),
            b"GETEX" => self.getex(store, rest, now),
            b"STRLEN" => self.strlen(store, rest, now),
            b"GETRANGE" => self.getrange(store, "getrange", rest, now),
            b"SUBSTR" => self.getrange(store, "substr", rest, now),
            b"SETRANGE" => self.setrange(store, rest, now),
            b"DEL" => self.del(store, rest, now),
            b"DELEX" => self.delex(store, rest, now),
            b"EXISTS" => self.exists(store, rest, now),
            b"MSETNX" => self.msetnx(store, rest, now),
            b"MSETEX" => self.msetex(store, rest, now),
            b"INCREX" => self.increx(store, rest, now),
            b"LCS" => self.lcs(store, rest, now),
            b"INCR" => self.incr_cmd(store, "incr", rest, 1, false, now),
            b"DECR" => self.incr_cmd(store, "decr", rest, -1, false, now),
            b"INCRBY" => self.incr_cmd(store, "incrby", rest, 1, true, now),
            b"DECRBY" => self.incr_cmd(store, "decrby", rest, -1, true, now),
            b"INCRBYFLOAT" => self.incrbyfloat(store, rest, now),
            b"EXPIRE" => self.expire(store, "expire", rest, 1000, now),
            b"PEXPIRE" => self.expire(store, "pexpire", rest, 1, now),
            b"TTL" => self.ttl(store, "ttl", rest, 1000, now),
            b"PTTL" => self.ttl(store, "pttl", rest, 1, now),
            b"PERSIST" => self.persist(store, rest, now),
            b"DBSIZE" => self.dbsize(store, rest),
            b"TIME" => self.time_(rest),
            // Only a transaction brings `SCRIPT` here: a connection's own
            // goes to `script_command`.
            b"SCRIPT" => self.script(rest, true),
            // A script holds every shard and has a record of its own, so
            // it is run by whoever can give it both: `script_command`, or
            // `EXEC`. Nothing else sends one here.
            b"EVAL" | b"EVALSHA" | b"EVAL_RO" | b"EVALSHA_RO" | b"FCALL" | b"FCALL_RO" => {
                Err(Resp::error("ERR a script cannot be run from inside another command"))
            }
            // Under the locks of whoever sends it here, and logged by it:
            // `function_command`, a transaction, or a script, which may
            // only ask for the help.
            b"FUNCTION" => self.function(rest, Some(scripting::LOAD_TIMEOUT)),
            b"INFO" | b"CONFIG" | b"MEMORY" | b"HOTKEYS" | b"ROLE" | b"LOLWUT" => {
                commands::stats::dispatch(self, store, upper, rest, now)
            }
            b"REPLICAOF" => self.replication.cmd_replicaof("replicaof", rest),
            b"SLAVEOF" => self.replication.cmd_replicaof("slaveof", rest),
            b"REPLCONF" => self.replication.cmd_replconf(None, rest),
            b"CLUSTER" => commands::cluster::cluster(self, store, rest, now),
            b"ASKING" | b"READONLY" | b"READWRITE" => {
                commands::cluster::connection_flag_fallback(self, upper, rest)
            }
            b"MIGRATE" => commands::cluster::migrate_sync(store, rest, now),
            b"TRIMSLOTS" => commands::cluster::trimslots(self, store, rest, now),
            b"PSYNC" => {
                if rest.len() < 2 {
                    Err(wrong_arity("psync"))
                } else {
                    Err(Resp::error("ERR PSYNC requires a network connection"))
                }
            }
            b"SYNC" => {
                if !rest.is_empty() {
                    Err(wrong_arity("sync"))
                } else {
                    Err(Resp::error("ERR SYNC requires a network connection"))
                }
            }
            other => commands::dispatch(store, other, rest, now)
                .or_else(|| commands::persistence::dispatch(self, other, rest, now))
                .or_else(|| crate::transaction::without_connection(other, rest))
                .unwrap_or_else(|| Err(unknown_command(name, rest))),
        };
        reply.unwrap_or_else(|error| error)
    }

    fn ping(&self, args: &[Bytes]) -> Reply {
        match args {
            [] => Ok(Resp::simple("PONG")),
            [message] => Ok(Resp::Bulk(message.clone())),
            _ => Err(wrong_arity("ping")),
        }
    }

    fn echo(&self, args: &[Bytes]) -> Reply {
        match args {
            [message] => Ok(Resp::Bulk(message.clone())),
            _ => Err(wrong_arity("echo")),
        }
    }

    /// `TIME`: the server clock as `[unix seconds, microseconds]`. It reads
    /// the clock itself rather than the command's `now`, because a client
    /// asking for the time wants the time the request was served.
    fn time_(&self, args: &[Bytes]) -> Reply {
        match args {
            [] => {
                let since = SystemTime::now().duration_since(UNIX_EPOCH).unwrap_or_default();
                Ok(Resp::Array(vec![
                    Resp::Bulk(Bytes::from(since.as_secs().to_string())),
                    Resp::Bulk(Bytes::from(since.subsec_micros().to_string())),
                ]))
            }
            _ => Err(wrong_arity("time")),
        }
    }
    /// `SET key value [NX|XX|IFEQ value|IFNE value|IFDEQ digest|IFDNE digest]
    /// [GET] [EX s|PX ms|EXAT s|PXAT ms|KEEPTTL]`
    ///
    /// The conditions (Redis 8.4) compare the current value, or its
    /// [`DIGEST`](commands::keyspace::digest), with the argument. On a missing
    /// key IFEQ and IFDEQ do not set and IFNE and IFDNE do; on a key of
    /// another type they fail with WRONGTYPE. A digest is only checked to be
    /// 16 bytes long (and only when the key holds a string); it is compared
    /// case-insensitively, so one that is not hexadecimal simply never
    /// matches.
    ///
    /// One deliberate difference: when a bad digest meets GET on an existing
    /// string, Redis 8.12.2 sends two replies (the old value, then the digest
    /// error) and so desynchronises the connection; Cachyon sends only the
    /// error.
    fn set(&self, store: &Store, args: &[Bytes], now: u64) -> Reply {
        let [key, value, options @ ..] = args else {
            return Err(wrong_arity("set"));
        };
        // Fast path for plain `SET key value`: one hash-table lookup instead
        // of three. If the key is blessed, settle any expiry first so
        // overwriting an already-expired blessed key clears `NO-EVICT` on both
        // live state and WAL replay (`is_blessed` is a single empty-set check
        // when no key in the shard is blessed).
        if options.is_empty() {
            let mut shard = store.lock(key);
            if shard.is_blessed(key) {
                shard.settle_expired(key, now);
            }
            shard.set_string(key, value, None);
            return Ok(Resp::ok());
        }
        let (mut nx, mut xx, mut get, mut keep_ttl) = (false, false, false, false);
        let mut expire: Option<(Expire, &Bytes)> = None;
        let mut condition: Option<(Condition, &Bytes)> = None;
        // As in Redis, an option may be repeated (the last expiry or
        // comparison value wins) but conflicting options are a syntax error,
        // and every option is checked before any expiry value is. Option
        // names are read as C strings: Redis ignores anything after a NUL.
        let mut options = options.iter();
        while let Some(option) = options.next() {
            let exclusive = nx || xx || condition.is_some();
            let kind = match c_str(option).to_ascii_uppercase().as_slice() {
                b"NX" if !xx && condition.is_none() => {
                    nx = true;
                    continue;
                }
                b"XX" if !nx && condition.is_none() => {
                    xx = true;
                    continue;
                }
                b"GET" => {
                    get = true;
                    continue;
                }
                b"KEEPTTL" if expire.is_none() => {
                    keep_ttl = true;
                    continue;
                }
                name @ (b"IFEQ" | b"IFNE" | b"IFDEQ" | b"IFDNE") => {
                    let kind = match name {
                        b"IFEQ" => Condition::Equal,
                        b"IFNE" => Condition::NotEqual,
                        b"IFDEQ" => Condition::DigestEqual,
                        _ => Condition::DigestNotEqual,
                    };
                    let same_kind = condition.is_some_and(|(old, _)| old == kind);
                    match options.next() {
                        Some(operand) if same_kind || !exclusive => {
                            condition = Some((kind, operand));
                            continue;
                        }
                        _ => return Err(Resp::error(SYNTAX)),
                    }
                }
                b"EX" => Expire::Ex,
                b"PX" => Expire::Px,
                b"EXAT" => Expire::ExAt,
                b"PXAT" => Expire::PxAt,
                _ => return Err(Resp::error(SYNTAX)),
            };
            let same_kind = expire.is_none_or(|(old, _)| old == kind);
            match options.next() {
                Some(amount) if same_kind && !keep_ttl => expire = Some((kind, amount)),
                _ => return Err(Resp::error(SYNTAX)),
            }
        }
        let mut expires_at = None;
        if let Some((kind, amount)) = expire {
            let amount = parse_i64(amount).ok_or_else(|| Resp::error(NOT_INTEGER))?;
            let at = match kind {
                Expire::Ex => deadline(amount, 1000, now),
                Expire::Px => deadline(amount, 1, now),
                Expire::ExAt => amount.checked_mul(1000).and_then(|ms| u64::try_from(ms).ok()),
                Expire::PxAt => u64::try_from(amount).ok(),
            };
            expires_at = Some(at.filter(|_| amount > 0).ok_or_else(|| invalid_expire("set"))?);
        }

        // Only read the current value when GET or a value/digest condition
        // needs it; only inspect existence/expiry when NX, XX, or KEEPTTL
        // needs it.
        let reads_current = get || condition.is_some();
        let immediate_expire = expires_at.is_some_and(|at| at <= now);
        // For unconditional large writes (> INLINE_MAX), allocate and copy the
        // payload before taking the shard lock so multi-megabyte copies run
        // concurrently across threads without holding the shard mutex.
        let prealloc = if value.len() > INLINE_MAX
            && !reads_current
            && !nx
            && !xx
            && !immediate_expire
        {
            Some(Box::new(Value::String(Bytes::copy_from_slice(value))))
        } else {
            None
        };

        let mut shard = store.lock(key);
        let (unset_reply, exists, allowed) = if reads_current {
            // With GET this is a read of the key, and counts as a hit or a miss.
            let _counting = get.then(crate::store::count_lookups);
            match shard.get_string_view(key, now) {
                Ok(Some(view)) => {
                    let current: &[u8] = match &view {
                        StringView::Inline(s) => s,
                        StringView::Bytes(b) => b,
                    };
                    let allowed = match condition {
                        None => true,
                        Some((Condition::Equal, operand)) => current == operand.as_ref(),
                        Some((Condition::NotEqual, operand)) => current != operand.as_ref(),
                        Some((kind @ (Condition::DigestEqual | Condition::DigestNotEqual), operand)) => {
                            if operand.len() != commands::keyspace::DIGEST_LEN {
                                return Err(Resp::error(
                                    "ERR must be exactly 16 hexadecimal characters",
                                ));
                            }
                            let same = commands::keyspace::digest(current).eq_ignore_ascii_case(operand);
                            same == (kind == Condition::DigestEqual)
                        }
                    };
                    let reply = if get {
                        Resp::Bulk(match view {
                            StringView::Inline(s) => Bytes::copy_from_slice(s),
                            StringView::Bytes(b) => b,
                        })
                    } else {
                        Resp::Null
                    };
                    (reply, true, allowed)
                }
                Err(()) => return Err(Resp::error(WRONG_TYPE)),
                Ok(None) => {
                    let allowed = match condition {
                        None => true,
                        Some((kind, _)) => matches!(kind, Condition::NotEqual | Condition::DigestNotEqual),
                    };
                    (Resp::Null, false, allowed)
                }
            }
        } else {
            (Resp::Null, false, true)
        };
        if !allowed {
            return Ok(unset_reply);
        }
        if reads_current {
            if (xx && !exists) || (nx && exists) {
                return Ok(unset_reply);
            }
            if keep_ttl && exists {
                expires_at = shard.expiry(key, now).flatten();
            }
        } else if nx || xx || keep_ttl {
            let existing = shard.expiry(key, now);
            if (xx && existing.is_none()) || (nx && existing.is_some()) {
                return Ok(Resp::Null);
            }
            if keep_ttl {
                expires_at = existing.flatten();
            }
        } else if shard.is_blessed(key) {
            shard.settle_expired(key, now);
        }
        let replaced = match expires_at {
            // An absolute time already reached: the key is set and expires at
            // once, which is the same as deleting it.
            Some(at) if at <= now => {
                shard.remove(key, now);
                None
            }
            _ => match prealloc {
                Some(boxed) => Some(shard.set_boxed(key, boxed, expires_at)),
                None => {
                    shard.set_string(key, value, expires_at);
                    None
                }
            },
        };
        drop(shard);
        drop(replaced);
        Ok(if get { unset_reply } else { Resp::ok() })
    }

    fn get(&self, store: &Store, args: &[Bytes], now: u64) -> Reply {
        let [key] = args else {
            return Err(wrong_arity("get"));
        };
        match store.lock(key).get_string_view(key, now) {
            Ok(None) => Ok(Resp::Null),
            Ok(Some(StringView::Inline(value))) => Ok(Resp::Bulk(Bytes::copy_from_slice(value))),
            Ok(Some(StringView::Bytes(value))) => Ok(Resp::Bulk(value)),
            Err(()) => Err(Resp::error(WRONG_TYPE)),
        }
    }

    /// `STRLEN key`: the length of a string value, 0 if the key is missing.
    fn strlen(&self, store: &Store, args: &[Bytes], now: u64) -> Reply {
        let [key] = args else {
            return Err(wrong_arity("strlen"));
        };
        let length = match store.lock(key).get(key, now) {
            None => 0,
            Some(ValueRef::String(value)) => value.len(),
            Some(_) => return Err(Resp::error(WRONG_TYPE)),
        };
        Ok(Resp::Integer(length as i64))
    }

    /// GETRANGE (`name` "getrange") and its alias SUBSTR (`name` "substr"):
    /// `GETRANGE key start end`, a range of bytes by inclusive index, counted
    /// from the end when negative. Both indexes are parsed before the key is
    /// looked at, and a range that starts past the end of the value, or ends
    /// before it starts, is empty. When both indexes are negative and start
    /// is the greater, the range is empty too (Redis answers that before
    /// clamping either index to 0, so `-100 -200` is not the first byte).
    fn getrange(&self, store: &Store, name: &str, args: &[Bytes], now: u64) -> Reply {
        let [key, start, end] = args else {
            return Err(wrong_arity(name));
        };
        let start = parse_i64(start).ok_or_else(|| Resp::error(NOT_INTEGER))?;
        let end = parse_i64(end).ok_or_else(|| Resp::error(NOT_INTEGER))?;
        let empty = Ok(Resp::Bulk(Bytes::new()));
        if start < 0 && end < 0 && start > end {
            return empty;
        }
        let mut shard = store.lock(key);
        let value = match shard.get(key, now) {
            None => return empty,
            Some(ValueRef::String(value)) => value,
            Some(_) => return Err(Resp::error(WRONG_TYPE)),
        };
        let length = value.len() as i64;
        let start = from_end(start, length);
        let end = from_end(end, length).min(length - 1);
        if length == 0 || start > end {
            return empty;
        }
        Ok(Resp::Bulk(Bytes::copy_from_slice(&value[start as usize..=end as usize])))
    }

    /// `SETRANGE key offset value`: writes `value` over the string at
    /// `offset`, padding the gap with zero bytes and keeping the expiry. A
    /// missing key is created, unless the value is empty, which writes
    /// nothing and reports the old length.
    fn setrange(&self, store: &Store, args: &[Bytes], now: u64) -> Reply {
        let [key, offset, value] = args else {
            return Err(wrong_arity("setrange"));
        };
        let offset = parse_i64(offset).ok_or_else(|| Resp::error(NOT_INTEGER))?;
        let offset = usize::try_from(offset)
            .map_err(|_| Resp::error("ERR offset is out of range"))?;
        let mut shard = store.lock(key);
        // The value is read after the type check, as Redis does, so an empty
        // value still reports WRONGTYPE.
        let Some(current) = shard.get_mut(key, now) else {
            if value.is_empty() {
                return Ok(Resp::Integer(0));
            }
            let length = check_string_length(offset, value.len())?;
            let mut text = vec![0; length];
            text[offset..].copy_from_slice(value);
            shard.set_string(key, &text, None);
            return Ok(Resp::Integer(length as i64));
        };
        let Value::String(current) = current else {
            return Err(Resp::error(WRONG_TYPE));
        };
        let old_length = current.len();
        if value.is_empty() {
            return Ok(Resp::Integer(old_length as i64));
        }
        let length = check_string_length(offset, value.len())?.max(old_length);
        // Grow the buffer in place when this is its only handle; a value
        // still held elsewhere (by a reply not yet written, say) is copied.
        let mut buffer = match std::mem::take(current).try_into_mut() {
            Ok(buffer) => buffer,
            Err(shared) => {
                let mut copy = BytesMut::with_capacity(length);
                copy.extend_from_slice(&shared);
                copy
            }
        };
        if buffer.len() < length {
            buffer.resize(length, 0);
        }
        buffer[offset..offset + value.len()].copy_from_slice(value);
        *current = buffer.freeze();
        shard.mark_changed();
        Ok(Resp::Integer(length as i64))
    }

    /// `GETDEL key`: the value, then the key is deleted. A key of another
    /// type is an error and survives.
    fn getdel(&self, store: &Store, args: &[Bytes], now: u64) -> Reply {
        let [key] = args else {
            return Err(wrong_arity("getdel"));
        };
        let mut shard = store.lock(key);
        let value = match shard.get_string_view(key, now) {
            Ok(None) => return Ok(Resp::Null),
            Ok(Some(StringView::Inline(value))) => Bytes::copy_from_slice(value),
            Ok(Some(StringView::Bytes(value))) => value,
            Err(()) => return Err(Resp::error(WRONG_TYPE)),
        };
        shard.remove(key, now);
        Ok(Resp::Bulk(value))
    }

    /// `GETEX key [EX s|PX ms|EXAT s|PXAT ms|PERSIST]`: the value, with the
    /// expiry changed, removed, or — for a time already reached — the key
    /// deleted. The option names are checked before the key is looked at, so
    /// `GETEX missing BOGUS` is a syntax error while `GETEX missing EX 0` is
    /// null; the amounts are only read when there is a value to reply with.
    fn getex(&self, store: &Store, args: &[Bytes], now: u64) -> Reply {
        let [key, options @ ..] = args else {
            return Err(wrong_arity("getex"));
        };
        let mut expire: Option<(Expire, &Bytes)> = None;
        let mut persist = false;
        let mut options = options.iter();
        // As in SET, one option kind may be repeated (the last wins) but
        // different kinds are a syntax error, and PERSIST excludes them all.
        while let Some(option) = options.next() {
            let kind = match c_str(option).to_ascii_uppercase().as_slice() {
                b"PERSIST" if expire.is_none() => {
                    persist = true;
                    continue;
                }
                b"EX" if !persist => Expire::Ex,
                b"PX" if !persist => Expire::Px,
                b"EXAT" if !persist => Expire::ExAt,
                b"PXAT" if !persist => Expire::PxAt,
                _ => return Err(Resp::error(SYNTAX)),
            };
            let same_kind = expire.is_none_or(|(old, _)| old == kind);
            match options.next() {
                Some(amount) if same_kind => expire = Some((kind, amount)),
                _ => return Err(Resp::error(SYNTAX)),
            }
        }

        let mut shard = store.lock(key);
        let value = match shard.get_string_view(key, now) {
            Ok(None) => return Ok(Resp::Null),
            Ok(Some(StringView::Inline(value))) => Bytes::copy_from_slice(value),
            Ok(Some(StringView::Bytes(value))) => value,
            Err(()) => return Err(Resp::error(WRONG_TYPE)),
        };
        if persist {
            shard.set_expiry(key, None, now);
            return Ok(Resp::Bulk(value));
        }
        let Some((kind, amount)) = expire else {
            return Ok(Resp::Bulk(value));
        };
        let amount = parse_i64(amount).ok_or_else(|| Resp::error(NOT_INTEGER))?;
        let at = match kind {
            Expire::Ex => deadline(amount, 1000, now),
            Expire::Px => deadline(amount, 1, now),
            Expire::ExAt => amount.checked_mul(1000).and_then(|ms| u64::try_from(ms).ok()),
            Expire::PxAt => u64::try_from(amount).ok(),
        };
        let at = at
            .filter(|_| amount > 0)
            .ok_or_else(|| invalid_expire("getex"))?;
        if at <= now {
            shard.remove(key, now);
        } else {
            shard.set_expiry(key, Some(at), now);
        }
        Ok(Resp::Bulk(value))
    }

    /// `PSETEX key milliseconds value`: SET with a millisecond expiry.
    fn psetex(&self, store: &Store, args: &[Bytes], now: u64) -> Reply {
        let [key, millis, value] = args else {
            return Err(wrong_arity("psetex"));
        };
        let millis = parse_i64(millis).ok_or_else(|| Resp::error(NOT_INTEGER))?;
        let expires_at = deadline(millis, 1, now)
            .filter(|_| millis > 0)
            .ok_or_else(|| invalid_expire("psetex"))?;
        let mut shard = store.lock(key);
        shard.settle_expired(key, now);
        shard.set_string(key, value, Some(expires_at));
        Ok(Resp::ok())
    }

    /// `INCRBYFLOAT key increment`: adds a decimal increment to the value,
    /// stores and returns the sum. The expiry is kept.
    ///
    /// Redis computes this in a C `long double`; Cachyon has no portable
    /// equivalent, so it adds exact decimals and rounds the result to the 17
    /// decimal places Redis prints, half to even. The two agree wherever the
    /// sum is a number a client can name to that precision, which is every
    /// value it can read back the same way, including the tricky ones
    /// (`0.1` + `0.2` is `0.3`, not the nearest double's 0.30000000000000004).
    /// They can differ past 17 decimal places and above about 1e4932, where
    /// Redis's own answer depends on the width of its `long double`.
    ///
    /// `INCRBYFLOAT key increment`: the sum, written back as canonical
    /// decimal text (no exponent, no trailing zeros, no `-0`), keeping any
    /// expiry. Parsing and arithmetic are decimal, so `0.1` then `0.2` gives
    /// `0.3`, not the nearest double's `0.30000000000000004`.
    ///
    /// Redis parses with `strtold`, so a hexadecimal float literal is a
    /// number too: `0x10` means 16 and `0x1p3` means 8 (see [`HexFloat`]).
    ///
    /// One deliberate difference from Redis:
    ///
    /// * **Extreme magnitudes can print different digits.** Redis computes in
    ///   C `long double`, whose precision is the platform's: 80-bit extended
    ///   on x86, IEEE binary128 on aarch64. For a value like `1e300` Redis
    ///   prints the exact decimal expansion of *its* long double, and those
    ///   digits differ between architectures. Matching it byte for byte is
    ///   therefore not a stable target: any fixed answer would be wrong on
    ///   one of the two. Cachyon prints its own exact expansion instead.
    ///   Values a client can reasonably compute with (up to 17 significant
    ///   digits) match Redis exactly.
    fn incrbyfloat(&self, store: &Store, args: &[Bytes], now: u64) -> Reply {
        let [key, increment] = args else {
            return Err(wrong_arity("incrbyfloat"));
        };
        let mut shard = store.lock(key);
        let current = match shard.get(key, now) {
            None => LongDouble::zero(),
            Some(ValueRef::String(text)) => {
                parse_long_double(text).ok_or_else(|| Resp::error(NOT_FLOAT))?
            }
            Some(_) => return Err(Resp::error(WRONG_TYPE)),
        };
        let increment = parse_long_double(increment).ok_or_else(|| Resp::error(NOT_FLOAT))?;
        let (LongDouble::Finite(current), LongDouble::Finite(increment)) = (current, increment)
        else {
            return Err(Resp::error(INCREMENT_NOT_FINITE));
        };
        let sum = current.add(&increment);
        if sum.exceeds_long_double() {
            return Err(Resp::error(INCREMENT_NOT_FINITE));
        }
        let text = sum.human_string();
        // An existing key keeps its expiry.
        let expires_at = shard.expiry(key, now).flatten();
        shard.set_string(key, text.as_bytes(), expires_at);
        Ok(Resp::Bulk(Bytes::from(text)))
    }

    fn del(&self, store: &Store, keys: &[Bytes], now: u64) -> Reply {
        if keys.is_empty() {
            return Err(wrong_arity("del"));
        }
        let mut locked = store.lock_many(keys);
        let removed = keys
            .iter()
            .filter(|key| locked.shard(key).delete(key, now))
            .count();
        Ok(Resp::Integer(removed as i64))
    }

    fn exists(&self, store: &Store, keys: &[Bytes], now: u64) -> Reply {
        if keys.is_empty() {
            return Err(wrong_arity("exists"));
        }
        let mut locked = store.lock_many(keys);
        let found = keys
            .iter()
            .filter(|key| locked.shard(key).contains(key, now))
            .count();
        Ok(Resp::Integer(found as i64))
    }

    /// `MSETNX key value [key value ...]`: sets every pair only if no key
    /// exists yet (whatever type it holds). 1 if it set them, 0 if not.
    /// Like MSET, it discards any expiry, though a new key has none anyway.
    fn msetnx(&self, store: &Store, args: &[Bytes], now: u64) -> Reply {
        if args.is_empty() || !args.len().is_multiple_of(2) {
            return Err(wrong_arity("msetnx"));
        }
        let keys: Vec<&Bytes> = args.iter().step_by(2).collect();
        let mut locked = store.lock_many(&keys);
        for key in &keys {
            if locked.shard(key).contains(key, now) {
                return Ok(Resp::Integer(0));
            }
        }
        for pair in args.chunks_exact(2) {
            locked
                .shard(&pair[0])
                .set_string(&pair[0], &pair[1], None);
        }
        Ok(Resp::Integer(1))
    }

    /// `MSETEX numkeys key value [key value ...] [NX|XX]
    /// [EX s|PX ms|EXAT s|PXAT ms|KEEPTTL]` (Redis 8.4): sets every pair, all
    /// with the same expiry, or none of them when the condition fails: NX
    /// wants no key to exist yet, XX wants them all to. 1 if it set them, 0
    /// if not.
    ///
    /// Whatever follows the `numkeys` pairs is an option, read as SET reads
    /// its own: one may be repeated (the last expiry wins), conflicting ones
    /// are a syntax error, and all are checked before the expiry value, which
    /// in turn is checked before the condition. An absolute time already
    /// reached sets the keys and expires them at once, so it deletes them.
    fn msetex(&self, store: &Store, args: &[Bytes], now: u64) -> Reply {
        let [numkeys, rest @ ..] = args else {
            return Err(wrong_arity("msetex"));
        };
        if rest.len() < 2 {
            return Err(wrong_arity("msetex"));
        }
        // Redis reads the count as a C int.
        let numkeys = parse_i64(numkeys)
            .filter(|count| (1..=i64::from(i32::MAX)).contains(count))
            .ok_or_else(|| Resp::error("ERR invalid numkeys value"))? as usize;
        if rest.len() / 2 < numkeys {
            return Err(Resp::error("ERR wrong number of key-value pairs"));
        }
        let (pairs, options) = rest.split_at(numkeys * 2);
        let (mut nx, mut xx, mut keep_ttl) = (false, false, false);
        let mut expire: Option<(Expire, &Bytes)> = None;
        let mut options = options.iter();
        while let Some(option) = options.next() {
            let kind = match c_str(option).to_ascii_uppercase().as_slice() {
                b"NX" if !xx => {
                    nx = true;
                    continue;
                }
                b"XX" if !nx => {
                    xx = true;
                    continue;
                }
                b"KEEPTTL" if expire.is_none() => {
                    keep_ttl = true;
                    continue;
                }
                b"EX" => Expire::Ex,
                b"PX" => Expire::Px,
                b"EXAT" => Expire::ExAt,
                b"PXAT" => Expire::PxAt,
                _ => return Err(Resp::error(SYNTAX)),
            };
            let same_kind = expire.is_none_or(|(old, _)| old == kind);
            match options.next() {
                Some(amount) if same_kind && !keep_ttl => expire = Some((kind, amount)),
                _ => return Err(Resp::error(SYNTAX)),
            }
        }
        let expires_at = match expire {
            Some((kind, amount)) => Some(kind.time(amount, now, "msetex")?),
            None => None,
        };

        let keys: Vec<&Bytes> = pairs.iter().step_by(2).collect();
        let mut locked = store.lock_many(&keys);
        if nx || xx {
            for key in &keys {
                // NX is stopped by a key that exists, XX by one that does not.
                if locked.shard(key).contains(key, now) == nx {
                    return Ok(Resp::Integer(0));
                }
            }
        }
        for pair in pairs.chunks_exact(2) {
            let (key, value) = (&pair[0], &pair[1]);
            let shard = locked.shard(key);
            match expires_at {
                Some(at) if at <= now => {
                    shard.remove(key, now);
                }
                _ => {
                    let expires_at = if keep_ttl {
                        shard.expiry(key, now).flatten()
                    } else {
                        shard.settle_expired(key, now);
                        expires_at
                    };
                    shard.set_string(key, value, expires_at);
                }
            }
        }
        Ok(Resp::Integer(1))
    }

    /// `INCREX key [BYINT n|BYFLOAT x] [SATURATE] [LBOUND min] [UBOUND max]
    /// [EX s|PX ms|EXAT s|PXAT ms|PERSIST] [ENX]` (Redis 8.8): adds to a
    /// number, optionally within bounds, and sets its expiry in the same
    /// step. Without an increment it adds the integer 1. The reply is the
    /// pair `[value, increment applied]`: integers with BYINT, decimal text
    /// with BYFLOAT.
    ///
    /// * A result outside `LBOUND..=UBOUND` (which default to the limits of
    ///   the type, so an integer overflow counts) is *rejected*: nothing is
    ///   written, no expiry is applied, a missing key stays missing, and the
    ///   reply is `[current value, 0]`. With SATURATE the result is clamped
    ///   to the bound it crossed instead, and the command goes through.
    /// * A command that goes through, even by zero, applies the expiry:
    ///   PERSIST removes it, the others set it, or with ENX set it only if
    ///   the key has none. Without an expiry option the key keeps its own. A
    ///   time already reached deletes the key (the reply is still the sum).
    /// * No option may be repeated. The increment is checked as it is read,
    ///   the bounds once every option has been, and then the expiry, all
    ///   before the key is looked at.
    ///
    /// BYFLOAT computes as [`incrbyfloat`](Engine::incrbyfloat) does, in
    /// exact decimals where Redis uses a C `long double`, with the same
    /// difference (digits beyond a long double's precision are kept, not
    /// rounded away). "The limits of the type" are
    /// those of the x86 80-bit long double.
    fn increx(&self, store: &Store, args: &[Bytes], now: u64) -> Reply {
        let [key, options @ ..] = args else {
            return Err(wrong_arity("increx"));
        };
        let mut by: Option<Increment> = None;
        let (mut saturate, mut enx, mut persist) = (false, false, false);
        let (mut lbound, mut ubound): (Option<&Bytes>, Option<&Bytes>) = (None, None);
        let mut expire: Option<(Expire, &Bytes)> = None;
        let mut options = options.iter();
        while let Some(option) = options.next() {
            let name = c_str(option).to_ascii_uppercase();
            let kind = match name.as_slice() {
                b"SATURATE" if !saturate => {
                    saturate = true;
                    continue;
                }
                b"PERSIST" if !persist && !enx && expire.is_none() => {
                    persist = true;
                    continue;
                }
                b"ENX" if !enx && !persist => {
                    enx = true;
                    continue;
                }
                b"BYINT" if by.is_none() => {
                    let amount = options.next().ok_or_else(|| Resp::error(SYNTAX))?;
                    let amount = parse_i64(amount).ok_or_else(|| {
                        Resp::error("ERR Increment is not an integer or out of range")
                    })?;
                    by = Some(Increment::Int(amount));
                    continue;
                }
                b"BYFLOAT" if by.is_none() => {
                    let amount = options.next().ok_or_else(|| Resp::error(SYNTAX))?;
                    by = Some(match parse_long_double(amount) {
                        Some(LongDouble::Finite(amount)) => Increment::Float(amount),
                        Some(LongDouble::Infinite) => {
                            return Err(Resp::error("ERR BYFLOAT increment cannot be Infinity"));
                        }
                        None => return Err(Resp::error("ERR Increment is not a valid float")),
                    });
                    continue;
                }
                b"LBOUND" if lbound.is_none() => {
                    lbound = Some(options.next().ok_or_else(|| Resp::error(SYNTAX))?);
                    continue;
                }
                b"UBOUND" if ubound.is_none() => {
                    ubound = Some(options.next().ok_or_else(|| Resp::error(SYNTAX))?);
                    continue;
                }
                b"EX" if expire.is_none() && !persist => Expire::Ex,
                b"PX" if expire.is_none() && !persist => Expire::Px,
                b"EXAT" if expire.is_none() && !persist => Expire::ExAt,
                b"PXAT" if expire.is_none() && !persist => Expire::PxAt,
                _ => return Err(Resp::error(SYNTAX)),
            };
            expire = Some((kind, options.next().ok_or_else(|| Resp::error(SYNTAX))?));
        }
        // The bounds are numbers of the increment's kind, so they can only
        // be read now that every option has been seen.
        let mode = match by.unwrap_or(Increment::Int(1)) {
            Increment::Int(by) => {
                let bound = |text: Option<&Bytes>, name: &str, default: i64| match text {
                    None => Ok(default),
                    Some(text) => parse_i64(text).ok_or_else(|| {
                        Resp::error(format!("ERR {name} is not an integer or out of range"))
                    }),
                };
                let lower = bound(lbound, "LBOUND", i64::MIN)?;
                let upper = bound(ubound, "UBOUND", i64::MAX)?;
                if lower > upper {
                    return Err(Resp::error(BOUNDS_CROSSED));
                }
                IncrexMode::Int { by, lower, upper }
            }
            Increment::Float(by) => {
                let bound = |text: Option<&Bytes>, name: &str| match text {
                    None => Ok(None),
                    Some(text) => match Bound::parse(text) {
                        Some(bound) => Ok(Some(bound)),
                        None => Err(Resp::error(format!("ERR {name} is not a valid float"))),
                    },
                };
                let lower = bound(lbound, "LBOUND")?;
                let upper = bound(ubound, "UBOUND")?;
                if Bound::crossed(lower.as_ref(), upper.as_ref()) {
                    return Err(Resp::error(BOUNDS_CROSSED));
                }
                IncrexMode::Float { by, lower, upper }
            }
        };
        let deadline = match expire {
            Some((kind, amount)) => Some(kind.time(amount, now, "increx")?),
            None if enx => return Err(Resp::error("ERR ENX flag requires an expiration")),
            None => None,
        };

        let mut shard = store.lock(key);
        let current = match shard.get(key, now) {
            None => None,
            Some(ValueRef::String(text)) => Some(text),
            Some(_) => return Err(Resp::error(WRONG_TYPE)),
        };
        let pair = |value: Resp, applied: Resp| Resp::Array(vec![value, applied]);
        let (text, reply) = match mode {
            IncrexMode::Int { by, lower, upper } => {
                let old = match current {
                    None => 0,
                    Some(text) => parse_i64(text).ok_or_else(|| Resp::error(NOT_INTEGER))?,
                };
                // Wide enough that neither the sum nor the difference of two
                // i64 can overflow.
                let sum = i128::from(old) + i128::from(by);
                let (lower, upper) = (i128::from(lower), i128::from(upper));
                let new = if (lower..=upper).contains(&sum) {
                    sum
                } else if saturate {
                    sum.clamp(lower, upper)
                } else {
                    return Ok(pair(Resp::Integer(old), Resp::Integer(0)));
                };
                let applied = i64::try_from(new - i128::from(old))
                    .map_err(|_| Resp::error("ERR applied increment would overflow"))?;
                // Within the bounds, so within i64.
                let new = new as i64;
                (new.to_string(), pair(Resp::Integer(new), Resp::Integer(applied)))
            }
            IncrexMode::Float { by, lower, upper } => {
                let old = match current {
                    None => Decimal::zero(),
                    Some(text) => match parse_long_double(text) {
                        Some(LongDouble::Finite(old)) => old,
                        Some(LongDouble::Infinite) => {
                            return Err(Resp::error("ERR value cannot be Infinity"));
                        }
                        None => return Err(Resp::error(NOT_FLOAT)),
                    },
                };
                let float = |number: Decimal| Resp::Double(Bytes::from(number.human_string()));
                let sum = old.add(&by);
                // A sum too large for a long double is an infinity to Redis:
                // past every bound, even an infinite one.
                let overflows = sum.beyond_long_double();
                let above = match &upper {
                    _ if overflows => !sum.negative,
                    None | Some(Bound::PlusInfinity) => false,
                    Some(Bound::MinusInfinity) => true,
                    Some(Bound::Finite(upper)) => sum.compare(upper).is_gt(),
                };
                let below = match &lower {
                    _ if overflows => sum.negative,
                    None | Some(Bound::MinusInfinity) => false,
                    Some(Bound::PlusInfinity) => true,
                    Some(Bound::Finite(lower)) => sum.compare(lower).is_lt(),
                };
                let new = if !above && !below {
                    sum
                } else if saturate {
                    let infinite = || Resp::error("ERR applied increment would be Infinity");
                    match if above { upper } else { lower } {
                        Some(Bound::Finite(bound)) => bound,
                        Some(_) => return Err(infinite()),
                        None if above => long_double_max().clone(),
                        None => long_double_max().clone().negated(),
                    }
                } else {
                    return Ok(pair(float(old), float(Decimal::zero())));
                };
                let applied = new.add(&old.negated());
                if applied.beyond_long_double() {
                    return Err(Resp::error("ERR applied increment would be Infinity"));
                }
                let text = new.human_string();
                let reply = pair(Resp::Double(Bytes::from(text.clone())), float(applied));
                (text, reply)
            }
        };
        // Redis rewrites the value even when the sum is the old number, so a
        // value written another way ("1e2") becomes canonical; one that is
        // already the same text is left alone, and so not logged.
        let unchanged = current.is_some_and(|current| current == text.as_bytes());

        let existing = shard.expiry(key, now).flatten();
        // The deadline this command sets: ENX leaves a key that has one alone.
        let applied = deadline.filter(|_| !(enx && existing.is_some()));
        // Whether ENX held decides what a deadline already reached did, and
        // the log record cannot tell from the arguments (see `journal`).
        let log_outcome = enx && deadline.is_some_and(|at| at <= now) && journal::recording();
        if applied.is_some_and(|at| at <= now) {
            if log_outcome {
                journal::set_effect(vec![vec![Bytes::from_static(b"DEL"), key.clone()]]);
            }
            shard.remove(key, now);
            return Ok(reply);
        }
        if log_outcome {
            journal::set_effect(vec![vec![
                Bytes::from_static(b"SET"),
                key.clone(),
                Bytes::copy_from_slice(text.as_bytes()),
                Bytes::from_static(b"KEEPTTL"),
            ]]);
        }
        let expires_at = if persist { None } else { applied.or(existing) };
        if !unchanged {
            shard.set_string(key, text.as_bytes(), expires_at);
        } else if expires_at != existing {
            shard.set_expiry(key, expires_at, now);
        }
        Ok(reply)
    }

    /// `LCS key1 key2 [LEN] [IDX] [MINMATCHLEN n] [WITHMATCHLEN]`: the longest
    /// common subsequence of two strings (a missing key is an empty one):
    /// the subsequence itself, with LEN its length, or with IDX the ranges of
    /// both strings that make it up, last match first, as
    /// `[matches, [[[a-start, a-end], [b-start, b-end], (length)], ...], len,
    /// n]`. MINMATCHLEN leaves out the shorter ranges and WITHMATCHLEN adds
    /// each range's length.
    ///
    /// Two strings usually have several longest subsequences; which one is
    /// reported is decided by the order the table is walked back in, which is
    /// Redis's: when neither byte matches, step back in the first string only
    /// if that keeps a strictly longer subsequence. Like Redis, the keys are
    /// checked before the options, and a table that would need more than
    /// `proto-max-bulk-len` bytes (four per cell) is refused.
    ///
    /// The strings are copied and the table filled with no lock held: the
    /// work is the product of the two lengths.
    fn lcs(&self, store: &Store, args: &[Bytes], now: u64) -> Reply {
        let [key_a, key_b, options @ ..] = args else {
            return Err(wrong_arity("lcs"));
        };
        let (a, b) = {
            let mut locked = store.lock_many(&[key_a, key_b]);
            let mut read = |key: &Bytes| match locked.shard(key).get(key, now) {
                None => Ok(Bytes::new()),
                Some(ValueRef::String(text)) => Ok(Bytes::copy_from_slice(text)),
                Some(_) => Err(Resp::error(
                    "ERR The specified keys must contain string values",
                )),
            };
            (read(key_a)?, read(key_b)?)
        };
        let (mut len, mut idx, mut with_match_len) = (false, false, false);
        let mut min_match_len = 0;
        let mut options = options.iter();
        while let Some(option) = options.next() {
            match c_str(option).to_ascii_uppercase().as_slice() {
                b"LEN" => len = true,
                b"IDX" => idx = true,
                b"WITHMATCHLEN" => with_match_len = true,
                b"MINMATCHLEN" => {
                    let least = options.next().ok_or_else(|| Resp::error(SYNTAX))?;
                    let least = parse_i64(least).ok_or_else(|| Resp::error(NOT_INTEGER))?;
                    min_match_len = least.max(0);
                }
                _ => return Err(Resp::error(SYNTAX)),
            }
        }
        if len && idx {
            return Err(Resp::error(
                "ERR If you want both the length and indexes, please just use IDX.",
            ));
        }
        let width = b.len() + 1;
        let fits = (a.len() + 1)
            .checked_mul(width)
            .and_then(|cells| cells.checked_mul(std::mem::size_of::<u32>()))
            .is_some_and(|bytes| bytes <= MAX_STRING_LEN);
        if !fits {
            return Err(Resp::error(
                "ERR Insufficient memory, transient memory for LCS exceeds proto-max-bulk-len",
            ));
        }
        if len {
            return Ok(Resp::Integer(i64::from(lcs_length(&a, &b))));
        }

        // table[i * width + j]: the length of the LCS of a[..i] and b[..j].
        let mut table = vec![0u32; (a.len() + 1) * width];
        for (i, &byte_a) in a.iter().enumerate() {
            let (above, row) = table[i * width..(i + 2) * width].split_at_mut(width);
            for (j, &byte_b) in b.iter().enumerate() {
                row[j + 1] = if byte_a == byte_b {
                    above[j] + 1
                } else {
                    above[j + 1].max(row[j])
                };
            }
        }
        let length = table[table.len() - 1];
        // Walk back from the end, collecting the subsequence backwards and
        // the runs of consecutive matches (`start..=end` in each string).
        let mut text = vec![0u8; if idx { 0 } else { length as usize }];
        let mut left = text.len();
        let mut matches = Vec::new();
        let mut run: Option<[usize; 4]> = None;
        let (mut i, mut j) = (a.len(), b.len());
        while i > 0 && j > 0 {
            let run_ends = if a[i - 1] == b[j - 1] {
                if !idx {
                    left -= 1;
                    text[left] = a[i - 1];
                }
                run = Some(match run {
                    None => [i - 1, i - 1, j - 1, j - 1],
                    Some([_, a_end, _, b_end]) => [i - 1, a_end, j - 1, b_end],
                });
                i -= 1;
                j -= 1;
                // A run that reaches the start of either string ends there.
                i == 0 || j == 0
            } else {
                if table[(i - 1) * width + j] > table[i * width + j - 1] {
                    i -= 1;
                } else {
                    j -= 1;
                }
                true
            };
            if !run_ends {
                continue;
            }
            if let Some([a_start, a_end, b_start, b_end]) = run.take() {
                let match_len = (a_end - a_start + 1) as i64;
                if idx && match_len >= min_match_len {
                    let range = |start: usize, end: usize| {
                        Resp::Array(vec![Resp::Integer(start as i64), Resp::Integer(end as i64)])
                    };
                    let mut entry = vec![range(a_start, a_end), range(b_start, b_end)];
                    if with_match_len {
                        entry.push(Resp::Integer(match_len));
                    }
                    matches.push(Resp::Array(entry));
                }
            }
        }
        if !idx {
            return Ok(Resp::Bulk(Bytes::from(text)));
        }
        Ok(Resp::Map(vec![
            Resp::Bulk(Bytes::from_static(b"matches")),
            Resp::Array(matches),
            Resp::Bulk(Bytes::from_static(b"len")),
            Resp::Integer(i64::from(length)),
        ]))
    }

    /// `DELEX key [IFEQ value|IFNE value|IFDEQ digest|IFDNE digest]`: deletes
    /// the key, returning 1 if there was one, when the condition (if any) is
    /// met. Redis only accepts the command with no condition or with exactly
    /// one condition and its operand; a missing key has no value to compare,
    /// so any condition on one is false.
    fn delex(&self, store: &Store, args: &[Bytes], now: u64) -> Reply {
        let (key, condition) = match args {
            [key] => (key, None),
            [key, name, operand] => (key, Some((name, operand))),
            _ => return Err(wrong_arity("delex")),
        };
        let mut shard = store.lock(key);
        let Some((name, operand)) = condition else {
            return Ok(Resp::Integer(shard.delete(key, now) as i64));
        };
        // The key is looked up before the condition is read: a missing key
        // meets no condition, whatever the condition says, and a key of
        // another type is refused with its own error before the name is even
        // checked.
        let current = match shard.get(key, now) {
            None => return Ok(Resp::Integer(0)),
            Some(ValueRef::String(value)) => value,
            Some(_) => return Err(Resp::error(CONDITION_NOT_STRING)),
        };
        if !Condition::from_name(name)?.met_by(current, operand)? {
            return Ok(Resp::Integer(0));
        }
        shard.delete(key, now);
        Ok(Resp::Integer(1))
    }

    /// INCR, DECR, INCRBY and DECRBY. `sign` is 1 or -1; `takes_amount` says
    /// whether the amount is an argument or the implicit 1.
    fn incr_cmd(
        &self,
        store: &Store,
        name: &str,
        args: &[Bytes],
        sign: i64,
        takes_amount: bool,
        now: u64,
    ) -> Reply {
        let (key, amount) = match (args, takes_amount) {
            ([key], false) => (key, 1),
            ([key, amount], true) => {
                (key, parse_i64(amount).ok_or_else(|| Resp::error(NOT_INTEGER))?)
            }
            _ => return Err(wrong_arity(name)),
        };
        let delta = if sign < 0 {
            amount
                .checked_neg()
                .ok_or_else(|| Resp::error("ERR decrement would overflow"))?
        } else {
            amount
        };

        let mut shard = store.lock(key);
        let current = match shard.get(key, now) {
            None => 0,
            Some(ValueRef::String(text)) => {
                parse_i64(text).ok_or_else(|| Resp::error(NOT_INTEGER))?
            }
            Some(_) => return Err(Resp::error(WRONG_TYPE)),
        };
        let next = current
            .checked_add(delta)
            .ok_or_else(|| Resp::error("ERR increment or decrement would overflow"))?;
        // An existing key keeps its expiry.
        let expires_at = shard.expiry(key, now).flatten();
        shard.set_string(key, &Bytes::from(next.to_string()), expires_at);
        Ok(Resp::Integer(next))
    }

    /// EXPIRE (`scale` 1000) and PEXPIRE (`scale` 1):
    /// `EXPIRE key amount [NX|XX|GT|LT]`.
    fn expire(&self, store: &Store, name: &str, args: &[Bytes], scale: i64, now: u64) -> Reply {
        let [key, amount, options @ ..] = args else {
            return Err(wrong_arity(name));
        };
        let (mut nx, mut xx, mut gt, mut lt) = (false, false, false, false);
        for option in options {
            match c_str(option).to_ascii_uppercase().as_slice() {
                b"NX" => nx = true,
                b"XX" => xx = true,
                b"GT" => gt = true,
                b"LT" => lt = true,
                _ => {
                    let mut message = b"ERR Unsupported option ".to_vec();
                    message.extend_from_slice(c_str(option));
                    return Err(error_from_bytes(&message));
                }
            }
        }
        if nx && (xx || gt || lt) {
            return Err(Resp::error(
                "ERR NX and XX, GT or LT options at the same time are not compatible",
            ));
        }
        if gt && lt {
            return Err(Resp::error(
                "ERR GT and LT options at the same time are not compatible",
            ));
        }
        let amount = parse_i64(amount).ok_or_else(|| Resp::error(NOT_INTEGER))?;
        // The target time may lie in the past (which deletes the key), but
        // must be computable without overflow.
        let target = amount
            .checked_mul(scale)
            .and_then(|millis| i64::try_from(now).ok()?.checked_add(millis))
            .ok_or_else(|| invalid_expire(name))?;

        let mut shard = store.lock(key);
        let Some(current) = shard.expiry(key, now) else {
            return Ok(Resp::Integer(0));
        };
        // A key with no expiry counts as living for ever, so GT never applies
        // to it and LT always does.
        let blocked = match current {
            None => xx || gt,
            Some(at) => {
                let at = i64::try_from(at).unwrap_or(i64::MAX);
                nx || (gt && target <= at) || (lt && target >= at)
            }
        };
        if blocked {
            return Ok(Resp::Integer(0));
        }
        match u64::try_from(target) {
            Ok(at) if at > now => {
                shard.set_expiry(key, Some(at), now);
            }
            _ => {
                shard.remove(key, now);
            }
        }
        Ok(Resp::Integer(1))
    }

    /// TTL (`scale` 1000) and PTTL (`scale` 1): -2 for a missing key, -1 for a
    /// key with no expiry.
    fn ttl(&self, store: &Store, name: &str, args: &[Bytes], scale: u64, now: u64) -> Reply {
        let [key] = args else {
            return Err(wrong_arity(name));
        };
        let remaining = match store.lock(key).expiry(key, now) {
            None => -2,
            Some(None) => -1,
            // Round to the nearest unit, as Redis does.
            Some(Some(at)) => ((at - now + scale / 2) / scale) as i64,
        };
        Ok(Resp::Integer(remaining))
    }

    fn persist(&self, store: &Store, args: &[Bytes], now: u64) -> Reply {
        let [key] = args else {
            return Err(wrong_arity("persist"));
        };
        let mut shard = store.lock(key);
        let had_expiry = matches!(shard.expiry(key, now), Some(Some(_)));
        if had_expiry {
            shard.set_expiry(key, None, now);
        }
        Ok(Resp::Integer(had_expiry as i64))
    }

    fn dbsize(&self, store: &Store, args: &[Bytes]) -> Reply {
        if !args.is_empty() {
            return Err(wrong_arity("dbsize"));
        }
        Ok(Resp::Integer(store.len() as i64))
    }

    /// Enforce `maxmemory` before executing a command when `used_memory >
    /// maxmemory`. Non-`denyoom` commands (reads, `DEL`, `FLUSHALL`, `CONFIG`,
    /// `INFO`, `PING`, etc.) and wrong-arity invocations are allowed through.
    #[cold]
    #[inline(never)]
    fn enforce_maxmemory(&self, upper: &[u8], rest: &[Bytes], now: u64) -> Result<(), Resp> {
        if !is_denyoom_command(upper, rest) {
            return Ok(());
        }
        let store = self.store();
        let policy = store.maxmemory_policy();
        if policy == EvictionPolicy::NoEviction {
            // Reap any already-expired keys before rejecting with OOM so dead
            // keys awaiting the background sweeper do not cause false OOMs.
            store.reap_expired_for_oom(now);
            if store.over_maxmemory() {
                return Err(Resp::error(OOM));
            }
            return Ok(());
        }
        let mut evicted_any = false;
        let mut retries = 0usize;
        let mut exhausted = false;
        while store.over_maxmemory() {
            match store.evict_one(policy, now) {
                EvictOutcome::Evicted => {
                    evicted_any = true;
                    retries = 0;
                }
                EvictOutcome::Retry => {
                    retries += 1;
                    if retries >= 64 {
                        exhausted = true;
                        break;
                    }
                }
                EvictOutcome::NoneEligible => {
                    exhausted = true;
                    break;
                }
            }
        }
        if evicted_any && store.tracking().broadcasting() {
            store.tracking().broadcast();
        }
        if exhausted && store.over_maxmemory() {
            return Err(Resp::error(OOM));
        }
        Ok(())
    }
}

/// Whether `upper` (plus optional subcommand in `rest[0]`) is a Redis
/// `denyoom` command with valid arity.
fn is_denyoom_command(upper: &[u8], rest: &[Bytes]) -> bool {
    let Some(cmd) = commands::table::lookup(upper) else {
        return false;
    };
    let resolved = if !cmd.subcommands.is_empty() {
        let Some(sub) = rest.first() else {
            return false;
        };
        let mut buf = [0u8; MAX_COMMAND_NAME * 2 + 1];
        let total = upper.len() + 1 + sub.len();
        if total > buf.len() {
            return false;
        }
        buf[..upper.len()].copy_from_slice(upper);
        buf[upper.len()] = b'|';
        let sub_dst = &mut buf[upper.len() + 1..total];
        sub_dst.copy_from_slice(sub);
        sub_dst.make_ascii_uppercase();
        let Some(subcmd) = commands::table::lookup(&buf[..total]) else {
            return false;
        };
        subcmd
    } else {
        cmd
    };
    if !resolved.flags.contains(&"denyoom") {
        return false;
    }
    let argc = (rest.len() + 1) as i32;
    if resolved.arity >= 0 {
        argc == resolved.arity
    } else {
        argc >= -resolved.arity
    }
}

/// The absolute time `amount * scale` milliseconds after `now`, or `None` on
/// overflow.
pub(crate) fn deadline(amount: i64, scale: i64, now: u64) -> Option<u64> {
    let millis = amount.checked_mul(scale)?;
    let at = i64::try_from(now).ok()?.checked_add(millis)?;
    u64::try_from(at).ok()
}

/// Parse a decimal integer the way Redis does: an optional minus sign and
/// digits, with no whitespace, plus sign or leading zeros.
pub(crate) fn parse_i64(text: &[u8]) -> Option<i64> {
    let digits = text.strip_prefix(b"-").unwrap_or(text);
    let canonical = match digits {
        [] => false,
        [b'0'] => text.len() == 1,
        [b'0', ..] => false,
        _ => digits.iter().all(u8::is_ascii_digit),
    };
    if !canonical {
        return None;
    }
    std::str::from_utf8(text).ok()?.parse().ok()
}

pub(crate) fn wrong_arity(name: &str) -> Resp {
    Resp::error(format!("ERR wrong number of arguments for '{name}' command"))
}

pub(crate) fn invalid_expire(name: &str) -> Resp {
    Resp::error(format!("ERR invalid expire time in '{name}' command"))
}

/// An error reply from raw bytes, which need not be UTF-8, cleaned up as
/// Redis's `addReplyErrorFormat` does: CR and LF at the end are dropped and
/// any others become spaces, so the reply stays one line. Client-supplied
/// pieces should be cut with [`c_str`] first, since Redis formats them with
/// `%s`.
pub(crate) fn error_from_bytes(message: &[u8]) -> Resp {
    let is_newline = |b: &u8| *b == b'\r' || *b == b'\n';
    let end = message.iter().rposition(|b| !is_newline(b)).map_or(0, |i| i + 1);
    let clean: Vec<u8> = message[..end]
        .iter()
        .map(|&b| if is_newline(&b) { b' ' } else { b })
        .collect();
    Resp::Error(Bytes::from(clean))
}

/// Encode a bulk string (`$<len>\r\n<value>\r\n`) directly from a borrowed
/// slice into `out` without an intermediate `Bytes` allocation. Identical in
/// RESP2 and RESP3.
#[inline]
fn write_bulk_slice(out: &mut BytesMut, value: &[u8]) {
    let mut digits = [0u8; 20]; // u64::MAX has 20 digits
    let mut n = value.len() as u64;
    let mut at = digits.len();
    loop {
        at -= 1;
        digits[at] = b'0' + (n % 10) as u8;
        n /= 10;
        if n == 0 {
            break;
        }
    }
    let header_digits = &digits[at..];
    out.reserve(1 + header_digits.len() + 2 + value.len() + 2);
    out.put_u8(b'$');
    out.put_slice(header_digits);
    out.put_slice(b"\r\n");
    out.put_slice(value);
    out.put_slice(b"\r\n");
}

/// The bytes before the first NUL: how Redis sees an argument it reads as a C
/// string (option names, and text it echoes in errors with `%s`).
pub(crate) fn c_str(bytes: &[u8]) -> &[u8] {
    let end = bytes.iter().position(|&b| b == 0).unwrap_or(bytes.len());
    &bytes[..end]
}

/// SET's and GETEX's expiry option kinds.
#[derive(PartialEq, Clone, Copy)]
enum Expire {
    /// `EX seconds`
    Ex,
    /// `PX milliseconds`
    Px,
    /// `EXAT unix-seconds`
    ExAt,
    /// `PXAT unix-milliseconds`
    PxAt,
}

impl Expire {
    /// The absolute time, in milliseconds, that `amount` of this kind means
    /// at `now`, or the error reply command `name` sends for an amount that
    /// is not a number, not positive or too large.
    fn time(self, amount: &[u8], now: u64, name: &str) -> Result<u64, Resp> {
        let amount = parse_i64(amount).ok_or_else(|| Resp::error(NOT_INTEGER))?;
        let at = match self {
            Expire::Ex => deadline(amount, 1000, now),
            Expire::Px => deadline(amount, 1, now),
            Expire::ExAt => amount.checked_mul(1000).and_then(|ms| u64::try_from(ms).ok()),
            Expire::PxAt => u64::try_from(amount).ok(),
        };
        at.filter(|_| amount > 0).ok_or_else(|| invalid_expire(name))
    }
}

/// INCREX's increment, as given.
enum Increment {
    /// `BYINT n`, or no increment at all (which is `BYINT 1`)
    Int(i64),
    /// `BYFLOAT x`
    Float(Decimal),
}

/// INCREX's increment with the bounds read as numbers of its kind.
enum IncrexMode {
    Int {
        by: i64,
        lower: i64,
        upper: i64,
    },
    /// A bound that was not given is the long double limit of its side.
    Float {
        by: Decimal,
        lower: Option<Bound>,
        upper: Option<Bound>,
    },
}

/// A bound of `INCREX ... BYFLOAT`. Unlike the increment, it may be infinite.
enum Bound {
    MinusInfinity,
    Finite(Decimal),
    PlusInfinity,
}

impl Bound {
    fn parse(text: &[u8]) -> Option<Bound> {
        Some(match parse_long_double(text)? {
            LongDouble::Finite(number) => Bound::Finite(number),
            LongDouble::Infinite if text.starts_with(b"-") => Bound::MinusInfinity,
            LongDouble::Infinite => Bound::PlusInfinity,
        })
    }

    /// Whether `lower` is above `upper`, where a missing bound is the long
    /// double limit of its side: finite, so below `+inf` and above `-inf`.
    fn crossed(lower: Option<&Bound>, upper: Option<&Bound>) -> bool {
        match (lower, upper) {
            (Some(Bound::PlusInfinity), Some(Bound::PlusInfinity)) => false,
            (Some(Bound::MinusInfinity), Some(Bound::MinusInfinity)) => false,
            (Some(Bound::PlusInfinity), _) | (_, Some(Bound::MinusInfinity)) => true,
            (Some(Bound::Finite(lower)), Some(Bound::Finite(upper))) => {
                lower.compare(upper).is_gt()
            }
            (Some(Bound::Finite(lower)), None) => {
                !lower.negative && lower.beyond_long_double()
            }
            (None, Some(Bound::Finite(upper))) => upper.negative && upper.beyond_long_double(),
            _ => false,
        }
    }
}

/// The length of the longest common subsequence of `a` and `b`, keeping only
/// two rows of the table LCS fills.
fn lcs_length(a: &[u8], b: &[u8]) -> u32 {
    let mut above = vec![0u32; b.len() + 1];
    let mut row = vec![0u32; b.len() + 1];
    for &byte_a in a {
        for (j, &byte_b) in b.iter().enumerate() {
            row[j + 1] = if byte_a == byte_b {
                above[j] + 1
            } else {
                above[j + 1].max(row[j])
            };
        }
        std::mem::swap(&mut above, &mut row);
    }
    above[b.len()]
}

/// An index into a string of `length` bytes, counted from the end when it is
/// negative and clamped to the start when it is still negative afterwards.
fn from_end(index: i64, length: i64) -> i64 {
    if index < 0 {
        length.saturating_add(index).max(0)
    } else {
        index
    }
}

/// The length of the string SETRANGE would build, `offset` + `value` long, or
/// the error reply Redis sends when that is longer than a string may be.
fn check_string_length(offset: usize, value_length: usize) -> Result<usize, Resp> {
    let length = offset.checked_add(value_length).filter(|&length| length <= MAX_STRING_LEN);
    length.ok_or_else(|| {
        Resp::error("ERR string exceeds maximum allowed size (proto-max-bulk-len)")
    })
}

/// The largest and smallest decimal exponent a magnitude may have and still
/// fit a C `long double`: about 1.19e4932 down to a subnormal near 1e-4966
/// (the 80-bit and 128-bit formats have the same exponent range). Redis
/// rejects anything further out, and turns a sum past the top into infinity.
const LONG_DOUBLE_MAX_EXPONENT: i32 = 4932;
const LONG_DOUBLE_MIN_EXPONENT: i32 = -4966;

/// What Redis's `string2ld` accepts: a number, or an infinity (which
/// INCRBYFLOAT then refuses). A NaN, a malformed number and a value out of
/// range are [`None`].
pub(crate) enum LongDouble {
    Finite(Decimal),
    Infinite,
}

impl LongDouble {
    fn zero() -> LongDouble {
        LongDouble::Finite(Decimal::zero())
    }
}

/// A decimal number, exactly: `(-1)^negative × digits × 10^exp`.
///
/// `digits` holds the significant digits, most significant first, with no
/// leading or trailing zero; no digits at all means zero.
#[derive(Clone)]
pub(crate) struct Decimal {
    pub(crate) negative: bool,
    pub(crate) digits: Vec<u8>,
    pub(crate) exp: i32,
}

impl Decimal {
    pub(crate) fn zero() -> Decimal {
        Decimal {
            negative: false,
            digits: Vec::new(),
            exp: 0,
        }
    }

    /// The exact sum. Adding two decimals cannot lose a digit, so the result
    /// only has to be written in the canonical form (no surrounding zeros).
    pub(crate) fn add(&self, other: &Decimal) -> Decimal {
        if self.digits.is_empty() {
            return other.clone();
        }
        if other.digits.is_empty() {
            return self.clone();
        }
        let exp = self.exp.min(other.exp);
        let (a, b) = (self.aligned(exp), other.aligned(exp));
        if self.negative == other.negative {
            let digits = add_magnitude(&a, &b);
            return Decimal {
                negative: self.negative,
                digits,
                exp,
            }
            .normalized();
        }
        let (negative, digits) = match cmp_magnitude(&a, &b) {
            std::cmp::Ordering::Equal => return Decimal::zero(),
            std::cmp::Ordering::Greater => (self.negative, sub_magnitude(&a, &b)),
            std::cmp::Ordering::Less => (other.negative, sub_magnitude(&b, &a)),
        };
        Decimal {
            negative,
            digits,
            exp,
        }
        .normalized()
    }

    /// The digits with zeros appended down to `exp`.
    fn aligned(&self, exp: i32) -> Vec<u8> {
        let mut digits = self.digits.clone();
        digits.resize(digits.len() + (self.exp - exp).max(0) as usize, 0);
        digits
    }

    /// Drop the leading zeros and move the trailing ones into the exponent, so
    /// that equal values have equal fields.
    pub(crate) fn normalized(mut self) -> Decimal {
        let start = self
            .digits
            .iter()
            .position(|&digit| digit != 0)
            .unwrap_or(self.digits.len());
        self.digits.drain(..start);
        while self.digits.last() == Some(&0) {
            self.digits.pop();
            self.exp += 1;
        }
        if self.digits.is_empty() {
            return Decimal::zero();
        }
        self
    }

    /// True if the magnitude is too large for a long double, so that Redis
    /// would have turned the sum into an infinity.
    fn exceeds_long_double(&self) -> bool {
        !self.digits.is_empty()
            && self.exp + self.digits.len() as i32 - 1 > LONG_DOUBLE_MAX_EXPONENT
    }

    /// The decimal exponent of the first digit. Meaningless for zero.
    fn leading_exponent(&self) -> i32 {
        self.exp + self.digits.len() as i32 - 1
    }

    /// The same number with the other sign.
    fn negated(mut self) -> Decimal {
        self.negative = !self.negative && !self.digits.is_empty();
        self
    }

    /// Order two numbers. Both must be in the canonical form (see
    /// [`Decimal::normalized`]), as parsed numbers and sums are.
    pub(crate) fn compare(&self, other: &Decimal) -> std::cmp::Ordering {
        match (self.negative, other.negative) {
            (false, true) => std::cmp::Ordering::Greater,
            (true, false) => std::cmp::Ordering::Less,
            (false, false) => self.compare_magnitude(other),
            (true, true) => other.compare_magnitude(self),
        }
    }

    /// Order two numbers in canonical form by absolute value: by the place
    /// of the first digit, then digit by digit (a canonical number has no
    /// trailing zeros, so one that merely continues the other is larger).
    fn compare_magnitude(&self, other: &Decimal) -> std::cmp::Ordering {
        match (self.digits.is_empty(), other.digits.is_empty()) {
            (true, true) => std::cmp::Ordering::Equal,
            (true, false) => std::cmp::Ordering::Less,
            (false, true) => std::cmp::Ordering::Greater,
            (false, false) => self
                .leading_exponent()
                .cmp(&other.leading_exponent())
                .then_with(|| self.digits.cmp(&other.digits)),
        }
    }

    /// True if the magnitude is above the largest finite long double
    /// ([`long_double_max`]), so that in Redis the number would be an
    /// infinity. Exact, unlike [`Decimal::exceeds_long_double`].
    fn beyond_long_double(&self) -> bool {
        if self.digits.is_empty() {
            return false;
        }
        match self.leading_exponent().cmp(&LONG_DOUBLE_MAX_EXPONENT) {
            std::cmp::Ordering::Less => false,
            std::cmp::Ordering::Greater => true,
            std::cmp::Ordering::Equal => self.compare_magnitude(long_double_max()).is_gt(),
        }
    }

    /// The value as Redis prints it: rounded to 17 decimal places, without an
    /// exponent, without trailing zeros, and with no minus sign on zero.
    fn human_string(mut self) -> String {
        self.round_to_decimals(17);
        if self.digits.is_empty() {
            return "0".to_string();
        }
        let mut text = String::new();
        if self.negative {
            text.push('-');
        }
        // Digits before the point: all of them, plus zeros for a positive
        // exponent.
        let integer = (self.digits.len() as i32 + self.exp).max(0) as usize;
        if integer == 0 {
            text.push('0');
        }
        for i in 0..integer {
            text.push(char::from(b'0' + self.digits.get(i).copied().unwrap_or(0)));
        }
        if self.exp < 0 {
            text.push('.');
            let fraction = self.digits.len() - integer.min(self.digits.len());
            let places = -self.exp as usize;
            for _ in fraction..places {
                text.push('0');
            }
            for &digit in &self.digits[integer.min(self.digits.len())..] {
                text.push(char::from(b'0' + digit));
            }
        }
        text
    }

    /// Round to `places` digits after the decimal point, half to even, as
    /// `printf("%.17Lf")` rounds.
    fn round_to_decimals(&mut self, places: i32) {
        let drop = -places - self.exp;
        if drop <= 0 || self.digits.is_empty() {
            return;
        }
        let drop = drop as usize;
        if drop > self.digits.len() {
            // Less than a tenth of the last place kept.
            self.digits.clear();
            self.exp = 0;
            self.negative = false;
            return;
        }
        let keep = self.digits.len() - drop;
        let first = self.digits[keep];
        let rest_is_zero = self.digits[keep + 1..].iter().all(|&digit| digit == 0);
        let up = first > 5
            || (first == 5 && (!rest_is_zero || (keep > 0 && self.digits[keep - 1] % 2 == 1)));
        self.digits.truncate(keep);
        self.exp += drop as i32;
        if up {
            // Add one at the last place, carrying left; a carry out of the top
            // grows the digit string and leaves the exponent alone.
            let mut at = self.digits.len();
            loop {
                match at.checked_sub(1) {
                    None => {
                        self.digits.insert(0, 1);
                        break;
                    }
                    Some(index) if self.digits[index] == 9 => {
                        self.digits[index] = 0;
                        at = index;
                    }
                    Some(index) => {
                        self.digits[index] += 1;
                        break;
                    }
                }
            }
        }
        // A carry can leave trailing zeros ("1.00"), which Redis prints as "1".
        while self.digits.last() == Some(&0) {
            self.digits.pop();
            self.exp += 1;
        }
        if self.digits.is_empty() {
            self.exp = 0;
            self.negative = false;
        }
    }
}

/// The largest finite x86 `long double`, (2^64 - 1) × 2^16320 (about
/// 1.19e4932): what `INCREX ... BYFLOAT SATURATE` clamps to when no bound was
/// given. Worked out once, on first use.
fn long_double_max() -> &'static Decimal {
    static MAX: std::sync::OnceLock<Decimal> = std::sync::OnceLock::new();
    MAX.get_or_init(|| {
        // Little-endian limbs in base 10^9, multiplied by 2^30 at a time
        // (16320 = 30 × 544); a limb shifted by 30 bits still fits a u64.
        const BASE: u64 = LIMB_BASE;
        let mut limbs = vec![u64::MAX % BASE, u64::MAX / BASE % BASE, u64::MAX / BASE / BASE];
        for _ in 0..16320 / 30 {
            multiply_limbs(&mut limbs, 1 << 30, 0);
        }
        Decimal {
            negative: false,
            digits: limbs_to_digits(&limbs),
            exp: 0,
        }
        .normalized()
    })
}

/// Read what C's `strtold` reads as a decimal number: digits with an optional
/// point and decimal exponent, all of `body`. The digits come back unrounded,
/// with the exponent of the last one.
fn read_decimal(body: &[u8]) -> Option<(Vec<u8>, i32)> {
    let (mut digits, mut exp) = (Vec::new(), 0i32);
    let mut point = false;
    let mut at = 0;
    while let Some(&byte) = body.get(at) {
        match byte {
            digit @ b'0'..=b'9' => {
                digits.push(digit - b'0');
                if point {
                    exp -= 1;
                }
            }
            b'.' if !point => point = true,
            _ => break,
        }
        at += 1;
    }
    if digits.is_empty() {
        return None;
    }
    let rest = &body[at..];
    if !rest.is_empty() {
        if !matches!(rest[0], b'e' | b'E') {
            return None;
        }
        let (negative, power) = match &rest[1..] {
            [b'-', power @ ..] => (true, power),
            [b'+', power @ ..] => (false, power),
            power => (false, power),
        };
        if power.is_empty() || !power.iter().all(u8::is_ascii_digit) {
            return None;
        }
        // Saturating is enough: a power this large is out of range anyway.
        let power = power.iter().fold(0i32, |acc, digit| {
            acc.saturating_mul(10).saturating_add(i32::from(digit - b'0'))
        });
        exp = if negative {
            exp.saturating_sub(power)
        } else {
            exp.saturating_add(power)
        };
    }
    Some((digits, exp))
}

/// A hexadecimal floating-point literal as C's `strtold` reads one, with the
/// sign already taken off: `0x` or `0X`, hexadecimal digits with an optional
/// point among them, and an optional `p` or `P` with a decimal power of two
/// (`0x10` is 16, `0x.8` a half, `0x1.8p1` three). Its value is
/// `digits × 2^exponent`, the digits read as one hexadecimal integer.
pub(crate) struct HexFloat {
    /// The value of each hexadecimal digit, most significant first, with no
    /// zero at either end; none at all means zero.
    pub(crate) digits: Vec<u8>,
    /// The power of two the digits are multiplied by.
    pub(crate) exponent: i64,
}

impl HexFloat {
    /// Read `body`, all of it. [`None`] if it does not begin `0x` (so that
    /// the caller reads it as a decimal) or is not a literal to its end:
    /// like `strtold`, which then stops short, and Redis refuses a number
    /// with anything after it.
    pub(crate) fn parse(body: &[u8]) -> Option<HexFloat> {
        let [b'0', b'x' | b'X', rest @ ..] = body else {
            return None;
        };
        let (mut digits, mut exponent) = (Vec::new(), 0i64);
        let (mut point, mut any) = (false, false);
        let mut at = 0;
        while let Some(&byte) = rest.get(at) {
            match byte {
                b'.' if !point => point = true,
                _ => {
                    let digit = char::from(byte).to_digit(16)? as u8;
                    any = true;
                    // A leading zero adds nothing but still moves the point.
                    if digit != 0 || !digits.is_empty() {
                        digits.push(digit);
                    }
                    if point {
                        exponent -= 4;
                    }
                }
            }
            at += 1;
            if matches!(rest.get(at), Some(b'p' | b'P')) {
                break;
            }
        }
        if !any {
            return None;
        }
        if let Some(power) = rest.get(at + 1..) {
            let (negative, power) = match power {
                [b'-', power @ ..] => (true, power),
                [b'+', power @ ..] => (false, power),
                power => (false, power),
            };
            if power.is_empty() || !power.iter().all(u8::is_ascii_digit) {
                return None;
            }
            // Saturating is enough: a power this large is out of any range.
            let power = power.iter().fold(0i64, |acc, digit| {
                acc.saturating_mul(10).saturating_add(i64::from(digit - b'0'))
            });
            exponent = if negative {
                exponent.saturating_sub(power)
            } else {
                exponent.saturating_add(power)
            };
        }
        while digits.last() == Some(&0) {
            digits.pop();
            exponent = exponent.saturating_add(4);
        }
        Some(HexFloat { digits, exponent })
    }

    /// The power of two of the value's leading bit. Meaningless for zero.
    pub(crate) fn leading_exponent(&self) -> i64 {
        let top = self.digits.first().map_or(0, |digit| i64::from(digit.ilog2()));
        (4 * (self.digits.len() as i64 - 1) + top).saturating_add(self.exponent)
    }

    /// The exact value in decimal, or [`None`] if a long double cannot hold
    /// its magnitude: 2^16384 and above, where `strtold` gives an infinity,
    /// and below the smallest subnormal, where it gives zero. Redis refuses
    /// both.
    pub(crate) fn to_decimal(&self) -> Option<Decimal> {
        /// The powers of two of the largest long double's leading bit and of
        /// the smallest subnormal (of the 128-bit format, the deeper one).
        const MAX_LEADING: i64 = 16383;
        const MIN_LEADING: i64 = -16494;
        if self.digits.is_empty() {
            return Some(Decimal::zero());
        }
        if !(MIN_LEADING..=MAX_LEADING).contains(&self.leading_exponent()) {
            return None;
        }
        let mut limbs = Vec::new();
        for &digit in &self.digits {
            multiply_limbs(&mut limbs, 16, u64::from(digit));
        }
        // A power of two is that power of ten over the same power of five:
        // m × 2^-n = m × 5^n × 10^-n.
        let (factor, step, mut left) = if self.exponent >= 0 {
            (2u64, 30, self.exponent as u32)
        } else {
            (5u64, 13, self.exponent.unsigned_abs() as u32)
        };
        while left > 0 {
            let power = left.min(step);
            multiply_limbs(&mut limbs, factor.pow(power), 0);
            left -= power;
        }
        Some(
            Decimal {
                negative: false,
                digits: limbs_to_digits(&limbs),
                exp: self.exponent.min(0) as i32,
            }
            .normalized(),
        )
    }
}

/// The base of the limbs the next two functions work on: a number is held as
/// its base-10^9 digits, least significant first.
const LIMB_BASE: u64 = 1_000_000_000;

/// Multiply a number in limbs by `factor` and add `addend`. `factor` may be
/// up to 2^30 or so: a limb times it, and a carry, must fit a `u64`.
fn multiply_limbs(limbs: &mut Vec<u64>, factor: u64, addend: u64) {
    let mut carry = addend;
    for limb in limbs.iter_mut() {
        let product = *limb * factor + carry;
        *limb = product % LIMB_BASE;
        carry = product / LIMB_BASE;
    }
    while carry > 0 {
        limbs.push(carry % LIMB_BASE);
        carry /= LIMB_BASE;
    }
}

/// The decimal digits of a number in limbs, most significant first. There
/// may be zeros in front.
fn limbs_to_digits(limbs: &[u64]) -> Vec<u8> {
    let mut digits = Vec::with_capacity(limbs.len() * 9);
    for limb in limbs.iter().rev() {
        for place in (0..9).rev() {
            digits.push((limb / 10u64.pow(place) % 10) as u8);
        }
    }
    digits
}

/// Read a number the way Redis's `string2ld` does, keeping the digits exact.
pub(crate) fn parse_long_double(text: &[u8]) -> Option<LongDouble> {
    /// Redis copies the text into a fixed buffer; anything longer is no number.
    const MAX_CHARS: usize = 5 * 1024;
    if text.is_empty() || text.len() >= MAX_CHARS || text[0].is_ascii_whitespace() {
        return None;
    }
    let (negative, body) = match text {
        [b'-', body @ ..] => (true, body),
        [b'+', body @ ..] => (false, body),
        _ => (false, text),
    };
    if body.eq_ignore_ascii_case(b"inf") || body.eq_ignore_ascii_case(b"infinity") {
        return Some(LongDouble::Infinite);
    }
    if let [b'0', b'x' | b'X', ..] = body {
        let mut decimal = HexFloat::parse(body)?.to_decimal()?;
        decimal.negative = negative && !decimal.digits.is_empty();
        return Some(LongDouble::Finite(decimal));
    }
    let (digits, exp) = read_decimal(body)?;
    let decimal = Decimal {
        negative,
        digits,
        exp,
    }
    .normalized();
    if decimal.digits.is_empty() {
        return Some(LongDouble::Finite(decimal));
    }
    let leading = decimal.exp + decimal.digits.len() as i32 - 1;
    if !(LONG_DOUBLE_MIN_EXPONENT..=LONG_DOUBLE_MAX_EXPONENT).contains(&leading) {
        return None;
    }
    Some(LongDouble::Finite(decimal))
}

/// The sum of two decimal digit strings, most significant digit first.
fn add_magnitude(a: &[u8], b: &[u8]) -> Vec<u8> {
    let mut out = vec![0; a.len().max(b.len()) + 1];
    let mut carry = 0;
    let length = out.len();
    for i in 0..length {
        let digit_a = if i < a.len() { a[a.len() - 1 - i] } else { 0 };
        let digit_b = if i < b.len() { b[b.len() - 1 - i] } else { 0 };
        let sum = digit_a + digit_b + carry;
        out[length - 1 - i] = sum % 10;
        carry = sum / 10;
    }
    out
}

/// `a - b` for two decimal digit strings with `a >= b`.
fn sub_magnitude(a: &[u8], b: &[u8]) -> Vec<u8> {
    let mut out = vec![0; a.len()];
    let mut borrow = 0i8;
    for i in 0..a.len() {
        let digit_b = if i < b.len() { b[b.len() - 1 - i] as i8 } else { 0 };
        let mut digit = a[a.len() - 1 - i] as i8 - digit_b - borrow;
        if digit < 0 {
            digit += 10;
            borrow = 1;
        } else {
            borrow = 0;
        }
        out[a.len() - 1 - i] = digit as u8;
    }
    out
}

/// Order two decimal digit strings by magnitude.
fn cmp_magnitude(a: &[u8], b: &[u8]) -> std::cmp::Ordering {
    a.len().cmp(&b.len()).then_with(|| a.cmp(b))
}

/// SET's comparison conditions, also used by DELEX.
#[derive(PartialEq, Clone, Copy)]
enum Condition {
    /// `IFEQ value`
    Equal,
    /// `IFNE value`
    NotEqual,
    /// `IFDEQ digest`
    DigestEqual,
    /// `IFDNE digest`
    DigestNotEqual,
}

impl Condition {
    /// The condition named by `name`, a C string, or the error reply Redis
    /// sends for a name it does not know.
    fn from_name(name: &[u8]) -> Result<Condition, Resp> {
        match c_str(name).to_ascii_uppercase().as_slice() {
            b"IFEQ" => Ok(Condition::Equal),
            b"IFNE" => Ok(Condition::NotEqual),
            b"IFDEQ" => Ok(Condition::DigestEqual),
            b"IFDNE" => Ok(Condition::DigestNotEqual),
            _ => Err(Resp::error(
                "ERR Invalid condition. Use IFEQ, IFNE, IFDEQ, or IFDNE",
            )),
        }
    }

    /// Whether a string holding `current` meets the condition for `operand`.
    /// A digest must be 16 bytes long, or this is an error; it is compared
    /// case-insensitively, so one that is not hexadecimal never matches.
    fn met_by(&self, current: &[u8], operand: &[u8]) -> Result<bool, Resp> {
        let digest_matches = match self {
            Condition::Equal => return Ok(current == operand),
            Condition::NotEqual => return Ok(current != operand),
            Condition::DigestEqual | Condition::DigestNotEqual => {
                if operand.len() != commands::keyspace::DIGEST_LEN {
                    return Err(Resp::error(
                        "ERR must be exactly 16 hexadecimal characters",
                    ));
                }
                commands::keyspace::digest(current).eq_ignore_ascii_case(operand)
            }
        };
        Ok(digest_matches == matches!(self, Condition::DigestEqual))
    }
}

/// Redis's "unknown command" error, reproduced byte for byte because clients
/// and tests match on it: the name is cut at 128 bytes, arguments are listed
/// until the list reaches 128 bytes, and each is cut at its first NUL.
pub(crate) fn unknown_command(name: &[u8], args: &[Bytes]) -> Resp {
    const LIMIT: usize = 128;
    fn c_str_max(bytes: &[u8], limit: usize) -> &[u8] {
        let bytes = c_str(bytes);
        &bytes[..bytes.len().min(limit)]
    }
    let mut message = b"ERR unknown command '".to_vec();
    message.extend_from_slice(c_str_max(name, LIMIT));
    message.push(b'\'');
    if !args.is_empty() {
        message.extend_from_slice(b", with args beginning with: ");
        let mut listed = Vec::new();
        for arg in args {
            if listed.len() >= LIMIT {
                break;
            }
            let room = LIMIT - listed.len();
            listed.push(b'\'');
            listed.extend_from_slice(c_str_max(arg, room));
            listed.extend_from_slice(b"' ");
        }
        message.extend_from_slice(&listed);
    }
    error_from_bytes(&message)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn engine() -> Engine {
        Engine::new(Store::new(4))
    }

    /// Run a whitespace-separated command at time `now`.
    fn run_at(engine: &Engine, now: u64, line: &str) -> Resp {
        let args: Vec<Bytes> = line
            .split_whitespace()
            .map(|part| Bytes::copy_from_slice(part.as_bytes()))
            .collect();
        engine.execute_at(&args, now)
    }

    fn run(engine: &Engine, line: &str) -> Resp {
        run_at(engine, 1_000_000, line)
    }

    fn bulk(text: &'static str) -> Resp {
        Resp::Bulk(Bytes::from_static(text.as_bytes()))
    }

    fn is_error(reply: &Resp, prefix: &str) -> bool {
        matches!(reply, Resp::Error(message) if message.starts_with(prefix.as_bytes()))
    }

    #[test]
    fn ping_and_echo() {
        let e = engine();
        assert_eq!(run(&e, "PING"), Resp::simple("PONG"));
        assert_eq!(run(&e, "ping hello"), bulk("hello"));
        assert_eq!(run(&e, "ECHO hi"), bulk("hi"));
        assert!(is_error(&run(&e, "ECHO"), "ERR wrong number of arguments for 'echo'"));
        assert!(is_error(&run(&e, "PING a b"), "ERR wrong number of arguments"));
    }

    #[test]
    fn dispatch_does_not_allocate() {
        let e = engine();
        let args: Vec<Bytes> = ["get", "missing"]
            .iter()
            .map(|part| Bytes::from_static(part.as_bytes()))
            .collect();
        let allocations = crate::resp::alloc_probe::allocations_during(|| {
            assert_eq!(e.execute_at(&args, 1_000_000), Resp::Null);
        });
        assert_eq!(allocations, 0, "{allocations} allocations");
    }

    #[test]
    fn unknown_command_is_an_error_reply() {
        let e = engine();
        let reply = run(&e, "NOPE a b");
        assert_eq!(
            reply,
            Resp::error("ERR unknown command 'NOPE', with args beginning with: 'a' 'b' ")
        );
        assert_eq!(e.execute(&[]), Resp::error("ERR empty command"));
    }

    #[test]
    fn set_get_del_exists() {
        let e = engine();
        assert_eq!(run(&e, "GET k"), Resp::Null);
        assert_eq!(run(&e, "SET k v"), Resp::ok());
        assert_eq!(run(&e, "GET k"), bulk("v"));
        assert_eq!(run(&e, "SET other w"), Resp::ok());
        assert_eq!(run(&e, "EXISTS k other missing k"), Resp::Integer(3));
        assert_eq!(run(&e, "DBSIZE"), Resp::Integer(2));
        assert_eq!(run(&e, "DEL k other missing k"), Resp::Integer(2));
        assert_eq!(run(&e, "DBSIZE"), Resp::Integer(0));
        assert!(is_error(&run(&e, "GET"), "ERR wrong number of arguments for 'get'"));
        assert!(is_error(&run(&e, "DEL"), "ERR wrong number of arguments for 'del'"));
        assert!(is_error(&run(&e, "SET k"), "ERR wrong number of arguments for 'set'"));
    }

    #[test]
    fn set_options() {
        let e = engine();
        assert_eq!(run(&e, "SET k v XX"), Resp::Null);
        assert_eq!(run(&e, "SET k v NX"), Resp::ok());
        assert_eq!(run(&e, "SET k w NX"), Resp::Null);
        assert_eq!(run(&e, "GET k"), bulk("v"));
        assert_eq!(run(&e, "SET k w xx ex 10"), Resp::ok());
        assert_eq!(run(&e, "TTL k"), Resp::Integer(10));
        assert_eq!(run(&e, "SET k x KEEPTTL"), Resp::ok());
        assert_eq!(run(&e, "PTTL k"), Resp::Integer(10_000));
        assert_eq!(run(&e, "SET k y"), Resp::ok());
        assert_eq!(run(&e, "TTL k"), Resp::Integer(-1));
        assert_eq!(run(&e, "SET k z PX 1500"), Resp::ok());
        assert_eq!(run(&e, "PTTL k"), Resp::Integer(1_500));

        assert!(is_error(&run(&e, "SET k v EX"), "ERR syntax error"));
        assert!(is_error(&run(&e, "SET k v BOGUS"), "ERR syntax error"));
        assert!(is_error(&run(&e, "SET k v NX XX"), "ERR syntax error"));
        assert!(is_error(&run(&e, "SET k v KEEPTTL EX 1"), "ERR syntax error"));
        assert!(is_error(&run(&e, "SET k v EX 1 EXAT 99999999999"), "ERR syntax error"));
        // Options are all checked before the expiry value is.
        assert!(is_error(&run(&e, "SET k v EX abc BOGUS"), "ERR syntax error"));
        assert!(is_error(&run(&e, "SET k v EX 1 PX 1"), "ERR syntax error"));
        assert!(is_error(&run(&e, "SET k v EX 1 KEEPTTL"), "ERR syntax error"));
        assert!(is_error(&run(&e, "SET k v EX abc"), NOT_INTEGER));
        assert!(is_error(&run(&e, "SET k v EX 0"), "ERR invalid expire time in 'set'"));
        assert!(is_error(&run(&e, "SET k v PX -5"), "ERR invalid expire time in 'set'"));
        assert!(is_error(
            &run(&e, "SET k v EX 9223372036854775807"),
            "ERR invalid expire time in 'set'"
        ));
        // A rejected SET leaves the old value alone.
        assert_eq!(run(&e, "GET k"), bulk("z"));
    }

    #[test]
    fn set_repeated_options_get_and_absolute_expiry() {
        let e = engine();
        assert_eq!(run(&e, "SET a v NX NX"), Resp::ok());
        assert_eq!(run(&e, "SET b v XX XX"), Resp::Null);
        assert_eq!(run(&e, "SET a v EX 10 EX 20"), Resp::ok());
        assert_eq!(run(&e, "TTL a"), Resp::Integer(20));
        assert_eq!(run(&e, "SET a v KEEPTTL KEEPTTL"), Resp::ok());
        assert_eq!(run(&e, "TTL a"), Resp::Integer(20));

        assert_eq!(run(&e, "SET g v GET"), Resp::Null);
        assert_eq!(run(&e, "SET g w GET"), bulk("v"));
        assert_eq!(run(&e, "SET g x NX GET"), bulk("w"));
        assert_eq!(run(&e, "GET g"), bulk("w"));
        assert_eq!(run(&e, "SET fresh x XX GET"), Resp::Null);
        assert_eq!(run(&e, "EXISTS fresh"), Resp::Integer(0));
        assert_eq!(run(&e, "SET fresh x NX GET"), Resp::Null);
        assert_eq!(run(&e, "GET fresh"), bulk("x"));

        // `run` executes at time 1_000_000 ms, that is 1000 s.
        assert_eq!(run(&e, "SET t v EXAT 1100"), Resp::ok());
        assert_eq!(run(&e, "TTL t"), Resp::Integer(100));
        assert_eq!(run(&e, "SET t v PXAT 1000500"), Resp::ok());
        assert_eq!(run(&e, "PTTL t"), Resp::Integer(500));
        assert_eq!(run(&e, "SET t v EXAT 5"), Resp::ok());
        assert_eq!(run(&e, "EXISTS t"), Resp::Integer(0));
        assert!(is_error(&run(&e, "SET t v EXAT 0"), "ERR invalid expire time in 'set'"));
        assert!(is_error(
            &run(&e, "SET t v EXAT 9223372036854775807"),
            "ERR invalid expire time in 'set'"
        ));
    }

    /// Run a command given as raw arguments at time 1_000_000.
    fn raw(engine: &Engine, args: &[&[u8]]) -> Resp {
        let args: Vec<Bytes> = args.iter().map(|arg| Bytes::copy_from_slice(arg)).collect();
        engine.execute_at(&args, 1_000_000)
    }

    /// SET's comparison conditions, checked against Redis 8.12.2.
    #[test]
    fn set_conditions() {
        let e = engine();
        run(&e, "SET k v");
        assert_eq!(run(&e, "SET k w IFEQ v"), Resp::ok());
        assert_eq!(run(&e, "SET k x IFNE w"), Resp::Null);
        assert_eq!(run(&e, "SET k y IFNE v GET"), bulk("w"));
        assert_eq!(run(&e, "SET k z IFEQ v GET"), bulk("y"));
        assert_eq!(run(&e, "GET k"), bulk("y"));
        assert_eq!(run(&e, "SET k z ifeq x IFEQ y"), Resp::ok());
        // A missing key: IFEQ and IFDEQ do not set, IFNE and IFDNE do.
        assert_eq!(run(&e, "SET m v IFEQ v"), Resp::Null);
        assert_eq!(run(&e, "SET m v IFDEQ 2d06800538d394c2"), Resp::Null);
        assert_eq!(run(&e, "EXISTS m"), Resp::Integer(0));
        assert_eq!(run(&e, "SET m v IFNE v GET EX 100"), Resp::Null);
        assert_eq!(run(&e, "TTL m"), Resp::Integer(100));
        assert_eq!(run(&e, "SET n v IFDNE short"), Resp::ok());
        // A successful conditional SET drops the expiry unless KEEPTTL.
        assert_eq!(run(&e, "SET m w IFEQ v KEEPTTL"), Resp::ok());
        assert_eq!(run(&e, "TTL m"), Resp::Integer(100));
        assert_eq!(run(&e, "SET m x IFEQ w"), Resp::ok());
        assert_eq!(run(&e, "TTL m"), Resp::Integer(-1));
        // An absolute time in the past deletes the key, if the condition holds.
        assert_eq!(run(&e, "SET m y IFEQ nope EXAT 1"), Resp::Null);
        assert_eq!(run(&e, "SET m y IFEQ x EXAT 1"), Resp::ok());
        assert_eq!(run(&e, "EXISTS m"), Resp::Integer(0));
        // The comparison is binary: the value is not cut at a NUL.
        assert_eq!(raw(&e, &[b"SET", b"b", b"a\0b"]), Resp::ok());
        assert_eq!(raw(&e, &[b"SET", b"b", b"c", b"IFEQ", b"a"]), Resp::Null);
        assert_eq!(raw(&e, &[b"SET", b"b", b"c", b"IFEQ\0x", b"a\0b"]), Resp::ok());

        run(&e, "RPUSH l a");
        for condition in ["IFEQ x", "IFNE x", "IFDEQ x", "IFDNE x", "IFNE x GET"] {
            assert!(is_error(&run(&e, &format!("SET l v {condition}")), WRONG_TYPE), "{condition}");
        }
        assert_eq!(run(&e, "TYPE l"), Resp::simple("list"));
    }

    #[test]
    fn set_digest_conditions() {
        let e = engine();
        run(&e, "SET k hello");
        assert_eq!(run(&e, "SET k w IFDEQ 9555E8555C62DCFD"), Resp::ok());
        run(&e, "SET k hello");
        assert_eq!(run(&e, "SET k w IFDNE 9555e8555c62dcfd"), Resp::Null);
        assert_eq!(run(&e, "SET k w IFDNE 9555e8555c62dcfe GET"), bulk("hello"));
        // Only the length is checked; anything else is just a mismatch.
        assert_eq!(run(&e, "SET k x IFDEQ g555e8555c62dcfd"), Resp::Null);
        assert_eq!(run(&e, "SET k x IFDNE gggggggggggggggg"), Resp::ok());
        let bad = Resp::error("ERR must be exactly 16 hexadecimal characters");
        assert_eq!(run(&e, "SET k v IFDEQ abc"), bad);
        assert_eq!(run(&e, "SET k v IFDNE 0123456789abcdef0"), bad);
        assert_eq!(raw(&e, &[b"SET", b"k", b"v", b"IFDEQ", b""]), bad);
        // Redis sends the old value and then this error; Cachyon one reply.
        assert_eq!(run(&e, "SET k v IFDEQ abc GET"), bad);
        assert_eq!(run(&e, "GET k"), bulk("x"));
        // The expiry is checked first, the digest only against a string.
        assert!(is_error(&run(&e, "SET k v IFDEQ zz EX abc"), NOT_INTEGER));
        assert!(is_error(&run(&e, "SET k v EX 0 IFDEQ zz"), "ERR invalid expire time"));
        run(&e, "RPUSH l a");
        assert!(is_error(&run(&e, "SET l v IFDEQ zz"), WRONG_TYPE));
    }

    #[test]
    fn set_condition_syntax() {
        let e = engine();
        run(&e, "SET k v");
        for options in [
            "IFEQ",
            "IFEQ v NX",
            "NX IFEQ v",
            "XX IFNE v",
            "IFEQ v IFNE w",
            "IFDNE 0123456789abcdef IFDEQ 0123456789abcdef",
            "IFEQ v KEEPTTL EX 1",
            "IFEQ v BOGUS",
        ] {
            assert_eq!(run(&e, &format!("SET k w {options}")), Resp::error(SYNTAX), "{options}");
        }
        assert_eq!(run(&e, "GET k"), bulk("v"));
        // Option names are C strings.
        assert_eq!(raw(&e, &[b"SET", b"k", b"w", b"nx\0zz"]), Resp::Null);
        assert_eq!(raw(&e, &[b"SET", b"t", b"w", b"EX\0", b"10"]), Resp::ok());
        assert_eq!(run(&e, "TTL t"), Resp::Integer(10));
    }

    /// The "Unsupported option" text, byte for byte as Redis 8.12.2 sends it.
    #[test]
    fn expire_unsupported_option_text() {
        let e = engine();
        run(&e, "SET k v");
        for (option, shown) in [
            (&b"k\r\n"[..], &b"k"[..]),
            (b"a\nb\n", b"a b"),
            (b"a\r\nb", b"a  b"),
            (b"\r\nab\r", b"  ab"),
            (b"\r\n", b""),
            (b"", b""),
            (b"\0\xff", b""),
            (b"ab\0cd", b"ab"),
            (b"a\r\0\n", b"a"),
            (b" a \t\n", b" a \t"),
            (b"\xc3\xa9\xff", b"\xc3\xa9\xff"),
        ] {
            let mut expected = b"ERR Unsupported option ".to_vec();
            expected.extend_from_slice(shown);
            let expected = Resp::Error(Bytes::from(expected));
            assert_eq!(raw(&e, &[b"EXPIRE", b"k", b"100", option]), expected, "{option:?}");
            assert_eq!(raw(&e, &[b"PEXPIRE", b"k", b"100", b"LT", option]), expected);
        }
        // Option names are C strings too.
        assert_eq!(raw(&e, &[b"EXPIRE", b"k", b"100", b"nx\0zz"]), Resp::Integer(1));
        assert_eq!(run(&e, "TTL k"), Resp::Integer(100));
    }

    #[test]
    fn expire_options() {
        let e = engine();
        run(&e, "SET k v");
        assert_eq!(run(&e, "EXPIRE k 100 XX"), Resp::Integer(0));
        assert_eq!(run(&e, "EXPIRE k 100 GT"), Resp::Integer(0));
        assert_eq!(run(&e, "TTL k"), Resp::Integer(-1));
        assert_eq!(run(&e, "EXPIRE k 100 LT"), Resp::Integer(1));
        assert_eq!(run(&e, "EXPIRE k 200 NX"), Resp::Integer(0));
        assert_eq!(run(&e, "EXPIRE k 200 LT"), Resp::Integer(0));
        assert_eq!(run(&e, "EXPIRE k 100 GT"), Resp::Integer(0));
        assert_eq!(run(&e, "EXPIRE k 200 gt"), Resp::Integer(1));
        assert_eq!(run(&e, "EXPIRE k 50 XX LT"), Resp::Integer(1));
        assert_eq!(run(&e, "TTL k"), Resp::Integer(50));
        assert_eq!(run(&e, "PERSIST k"), Resp::Integer(1));
        assert_eq!(run(&e, "PEXPIRE k 1500 NX"), Resp::Integer(1));
        assert_eq!(run(&e, "PTTL k"), Resp::Integer(1_500));
        assert_eq!(run(&e, "EXPIRE missing 10 NX"), Resp::Integer(0));

        assert_eq!(
            run(&e, "EXPIRE k 100 NX XX"),
            Resp::error("ERR NX and XX, GT or LT options at the same time are not compatible")
        );
        assert_eq!(
            run(&e, "EXPIRE k 100 GT LT"),
            Resp::error("ERR GT and LT options at the same time are not compatible")
        );
        assert_eq!(
            run(&e, "EXPIRE k 100 BOGUS"),
            Resp::error("ERR Unsupported option BOGUS")
        );
        assert_eq!(run(&e, "PTTL k"), Resp::Integer(1_500));
    }

    #[test]
    fn unknown_command_text_matches_redis() {
        let e = engine();
        assert_eq!(run(&e, "NOPE"), Resp::error("ERR unknown command 'NOPE'"));
        let long = "x".repeat(160);
        assert_eq!(
            run(&e, &format!("NOPE short {long} after")),
            Resp::error(format!(
                "ERR unknown command 'NOPE', with args beginning with: 'short' '{}' ",
                "x".repeat(120)
            ))
        );
        assert_eq!(
            run(&e, &format!("{long} a")),
            Resp::error(format!(
                "ERR unknown command '{}', with args beginning with: 'a' ",
                "x".repeat(128)
            ))
        );
        let reply = e.execute(&[
            Bytes::from_static(b"NOPE"),
            Bytes::from_static(b"\xff\xfe"),
            Bytes::from_static(b"a\0b"),
            Bytes::from_static(b"new\r\nline"),
        ]);
        assert_eq!(
            reply,
            Resp::Error(Bytes::from_static(
                b"ERR unknown command 'NOPE', with args beginning with: '\xff\xfe' 'a' 'new  line' "
            ))
        );
    }

    #[test]
    fn keys_expire() {
        let e = engine();
        assert_eq!(run_at(&e, 1_000, "SET k v PX 100"), Resp::ok());
        assert_eq!(run_at(&e, 1_099, "GET k"), bulk("v"));
        assert_eq!(run_at(&e, 1_100, "GET k"), Resp::Null);
        assert_eq!(run_at(&e, 1_100, "TTL k"), Resp::Integer(-2));
        // NX succeeds on a key that has expired but not been swept.
        assert_eq!(run_at(&e, 2_000, "SET j v PX 10"), Resp::ok());
        assert_eq!(run_at(&e, 3_000, "SET j w NX"), Resp::ok());
        assert_eq!(run_at(&e, 9_000, "GET j"), bulk("w"));
    }

    #[test]
    fn expire_ttl_persist() {
        let e = engine();
        assert_eq!(run(&e, "EXPIRE missing 10"), Resp::Integer(0));
        assert_eq!(run(&e, "TTL missing"), Resp::Integer(-2));
        assert_eq!(run(&e, "PERSIST missing"), Resp::Integer(0));
        run(&e, "SET k v");
        assert_eq!(run(&e, "TTL k"), Resp::Integer(-1));
        assert_eq!(run(&e, "PERSIST k"), Resp::Integer(0));
        assert_eq!(run(&e, "EXPIRE k 100"), Resp::Integer(1));
        assert_eq!(run(&e, "TTL k"), Resp::Integer(100));
        assert_eq!(run(&e, "PEXPIRE k 2499"), Resp::Integer(1));
        assert_eq!(run(&e, "PTTL k"), Resp::Integer(2_499));
        assert_eq!(run(&e, "TTL k"), Resp::Integer(2));
        assert_eq!(run(&e, "PEXPIRE k 2500"), Resp::Integer(1));
        assert_eq!(run(&e, "TTL k"), Resp::Integer(3));
        assert_eq!(run(&e, "PERSIST k"), Resp::Integer(1));
        assert_eq!(run(&e, "TTL k"), Resp::Integer(-1));

        assert_eq!(run(&e, "EXPIRE k 0"), Resp::Integer(1));
        assert_eq!(run(&e, "GET k"), Resp::Null);
        assert_eq!(run(&e, "EXPIRE k -1"), Resp::Integer(0));

        run(&e, "SET k v");
        assert!(is_error(&run(&e, "EXPIRE k abc"), NOT_INTEGER));
        assert!(is_error(
            &run(&e, "EXPIRE k 9223372036854775807"),
            "ERR invalid expire time in 'expire'"
        ));
        assert!(is_error(
            &run(&e, "PEXPIRE k 9223372036854775807"),
            "ERR invalid expire time in 'pexpire'"
        ));
        assert!(is_error(&run(&e, "EXPIRE k"), "ERR wrong number of arguments for 'expire'"));
        // A negative time that overflows is an error and leaves the key alone.
        assert!(is_error(
            &run(&e, "EXPIRE k -9223372036854775808"),
            "ERR invalid expire time in 'expire'"
        ));
        assert_eq!(run(&e, "EXISTS k"), Resp::Integer(1));
        run(&e, "SET gone v");
        assert_eq!(run(&e, "PEXPIRE gone -9223372036854775807"), Resp::Integer(1));
        assert_eq!(run(&e, "EXISTS gone"), Resp::Integer(0));
        assert_eq!(run(&e, "TTL k"), Resp::Integer(-1));
    }

    #[test]
    fn counters() {
        let e = engine();
        assert_eq!(run(&e, "INCR n"), Resp::Integer(1));
        assert_eq!(run(&e, "INCR n"), Resp::Integer(2));
        assert_eq!(run(&e, "DECR n"), Resp::Integer(1));
        assert_eq!(run(&e, "INCRBY n 41"), Resp::Integer(42));
        assert_eq!(run(&e, "DECRBY n 50"), Resp::Integer(-8));
        assert_eq!(run(&e, "INCRBY n -2"), Resp::Integer(-10));
        assert_eq!(run(&e, "GET n"), bulk("-10"));
        assert_eq!(run(&e, "DECR fresh"), Resp::Integer(-1));

        assert!(is_error(&run(&e, "INCR"), "ERR wrong number of arguments for 'incr'"));
        assert!(is_error(&run(&e, "INCR n 1"), "ERR wrong number of arguments for 'incr'"));
        assert!(is_error(&run(&e, "INCRBY n"), "ERR wrong number of arguments for 'incrby'"));
        assert!(is_error(&run(&e, "INCRBY n 1.5"), NOT_INTEGER));
    }

    #[test]
    fn counters_reject_non_integers_and_overflow() {
        let e = engine();
        for bad in ["abc", "1.0", "+1", "01", "-", "-0", "9223372036854775808"] {
            run(&e, &format!("SET s {bad}"));
            assert!(is_error(&run(&e, "INCR s"), NOT_INTEGER), "{bad}");
        }
        run(&e, "SET max 9223372036854775807");
        assert!(is_error(&run(&e, "INCR max"), "ERR increment or decrement would overflow"));
        assert_eq!(run(&e, "GET max"), bulk("9223372036854775807"));
        run(&e, "SET min -9223372036854775808");
        assert!(is_error(&run(&e, "DECR min"), "ERR increment or decrement would overflow"));
        assert!(is_error(
            &run(&e, "DECRBY min -9223372036854775808"),
            "ERR decrement would overflow"
        ));
        assert_eq!(run(&e, "INCRBY min 9223372036854775807"), Resp::Integer(-1));
    }

    #[test]
    fn incr_keeps_expiry() {
        let e = engine();
        run(&e, "SET n 5 EX 100");
        assert_eq!(run(&e, "INCR n"), Resp::Integer(6));
        assert_eq!(run(&e, "TTL n"), Resp::Integer(100));
    }

    #[test]
    fn concurrent_increments_are_not_lost() {
        let e = std::sync::Arc::new(engine());
        let threads: Vec<_> = (0..8)
            .map(|_| {
                let e = std::sync::Arc::clone(&e);
                std::thread::spawn(move || {
                    for _ in 0..5_000 {
                        run(&e, "INCR n");
                    }
                })
            })
            .collect();
        for thread in threads {
            thread.join().unwrap();
        }
        assert_eq!(run(&e, "GET n"), bulk("40000"));
    }

    /// `line` as a RESP command, with each `<long>` replaced by a 600-byte
    /// value (long enough to be stored outside the key's entry).
    fn wire(line: &str) -> Vec<u8> {
        let long = "x".repeat(600);
        let parts: Vec<&str> = line
            .split_whitespace()
            .map(|part| if part == "<long>" { long.as_str() } else { part })
            .collect();
        let mut out = format!("*{}\r\n", parts.len()).into_bytes();
        for part in parts {
            out.extend_from_slice(format!("${}\r\n{part}\r\n", part.len()).as_bytes());
        }
        out
    }

    /// Run `line` as the server does, from arguments that are slices of a
    /// read buffer, and report whether the buffer is free for reuse once
    /// the command is done: false if anything the command stored still
    /// shares it.
    fn run_from_buffer(e: &Engine, line: &str) -> bool {
        use crate::resp::CommandParser;
        use bytes::BytesMut;
        let mut parser = CommandParser::new();
        let mut input = BytesMut::with_capacity(4096);
        input.extend_from_slice(&wire(line));
        let base = input.as_ptr();
        {
            let args = parser.next(&mut input).unwrap().unwrap();
            let reply = e.execute_at(args, 1_000_000);
            assert!(!matches!(reply, Resp::Error(_)), "{line}: {reply:?}");
            reply.encode(&mut BytesMut::new());
        }
        // No command is left, so the parser lets go of the arguments.
        assert_eq!(parser.next(&mut input).unwrap(), None);
        assert!(input.is_empty());
        // The buffer is only reclaimed in place (rather than replaced) when
        // `input` is its only owner.
        input.reserve(4096);
        input.as_ptr() == base
    }

    #[test]
    fn stored_values_do_not_keep_the_command_buffer() {
        let e = engine();
        let commands = [
            "SET s v",
            "SET s <long>",
            "SET s v EX 100",
            "SET s <long> GET",
            "GETSET s w",
            "GETSET s <long>",
            "SETNX n1 v",
            "SETNX n2 <long>",
            "SETEX x 100 <long>",
            "PSETEX px1 1000 v",
            "PSETEX px2 1000 <long>",
            "SETRANGE rng1 3 <long>",
            "SETRANGE rng1 0 y",
            "MSET m1 a m2 <long>",
            "MSETNX mnx1 a mnx2 <long>",
            "INCRBYFLOAT flt1 0.5",
            "INCRBYFLOAT flt2 1e-3",
            "SET gdel1 <long>",
            "GETDEL gdel1",
            "APPEND a1 x",
            "APPEND a2 <long>",
            "APPEND a1 <long>",
            "APPEND a1 y",
            "INCR i",
            "INCRBY i 5",
            "RENAME m2 m3",
            "RPUSH l a b",
            "LPUSH l <long>",
            "LSET l 0 c",
            "LSET l 1 <long>",
            "HSET h f v",
            "HSET h f <long> g v",
            "HMSET h g v2 k <long>",
            "HINCRBY h n 1",
            "HINCRBY h n 1",
            "SADD t a b a",
            "SADD t a <long>",
            "ZADD z 1 a 2 b",
            "ZADD z 3 a 4 <long>",
            "ZADD z INCR 1 c",
            "ZINCRBY z 1 d",
            "ZINCRBY z 1 d",
            "EXPIRE l 100",
            "PERSIST l",
            "CLIENT SETNAME conn",
            "GET s",
            "HGETALL h",
            "LRANGE l 0 -1",
            "SMEMBERS t",
            "ZRANGE z 0 -1",
            "ECHO hi",
        ];
        for line in commands {
            assert!(run_from_buffer(&e, line), "{line} kept its command buffer");
        }
        let long = "x".repeat(600);
        let long = long.as_str();
        assert_eq!(run(&e, "GET s"), Resp::Bulk(Bytes::copy_from_slice(long.as_bytes())));
        assert_eq!(run(&e, "HGET h k"), Resp::Bulk(Bytes::copy_from_slice(long.as_bytes())));
        assert_eq!(run(&e, "LINDEX l 1"), Resp::Bulk(Bytes::copy_from_slice(long.as_bytes())));
    }

    #[test]
    fn time_reports_two_number_strings() {
        let e = engine();
        let Resp::Array(parts) = run(&e, "TIME") else { panic!("TIME did not return an array") };
        assert_eq!(parts.len(), 2);
        for part in parts {
            let Resp::Bulk(text) = part else { panic!("TIME element is not a bulk string") };
            let text = String::from_utf8_lossy(&text);
            assert!(text.parse::<u64>().is_ok(), "{text:?} is not a number");
        }
        assert_eq!(
            run(&e, "TIME x"),
            Resp::error("ERR wrong number of arguments for 'time' command")
        );
    }

    #[test]
    fn strlen_counts_bytes() {
        let e = engine();
        assert_eq!(run(&e, "STRLEN missing"), Resp::Integer(0));
        run(&e, "SET k hello");
        assert_eq!(run(&e, "STRLEN k"), Resp::Integer(5));
        assert_eq!(raw(&e, &[b"SET", b"empty", b""]), Resp::ok());
        assert_eq!(run(&e, "STRLEN empty"), Resp::Integer(0));
        run(&e, "RPUSH l a");
        assert!(is_error(&run(&e, "STRLEN l"), WRONG_TYPE));
        assert!(is_error(&run(&e, "STRLEN"), "ERR wrong number of arguments for 'strlen'"));
        assert!(is_error(&run(&e, "STRLEN k e"), "ERR wrong number of arguments"));
    }

    /// Checked against Redis 8.12.2 on "Hello World".
    #[test]
    fn getrange_and_substr() {
        let e = engine();
        raw(&e, &[b"SET", b"g", b"Hello World"]);
        assert_eq!(run(&e, "GETRANGE g 0 4"), bulk("Hello"));
        assert_eq!(run(&e, "GETRANGE g -5 -1"), bulk("World"));
        assert_eq!(run(&e, "GETRANGE g 0 -1"), bulk("Hello World"));
        assert_eq!(run(&e, "GETRANGE g 0 0"), bulk("H"));
        assert_eq!(run(&e, "GETRANGE g -1 -1"), bulk("d"));
        assert_eq!(run(&e, "GETRANGE g 10 10"), bulk("d"));
        assert_eq!(run(&e, "GETRANGE g -11 -11"), bulk("H"));
        assert_eq!(run(&e, "GETRANGE g -12 -1"), bulk("Hello World"));
        assert_eq!(run(&e, "GETRANGE g -100 100"), bulk("Hello World"));
        assert_eq!(run(&e, "GETRANGE g 0 -100"), bulk("H"));
        for empty in [
            "GETRANGE g 5 3",
            "GETRANGE g 100 200",
            "GETRANGE g 11 11",
            "GETRANGE g -1 -11",
            // Both negative and inverted: empty before either is clamped.
            "GETRANGE g -100 -200",
            "GETRANGE g -5 1",
            "GETRANGE missing 0 -1",
            "GETRANGE missing 0 100",
        ] {
            assert_eq!(run(&e, empty), Resp::Bulk(Bytes::new()), "{empty}");
        }
        // SUBSTR is the same command under another name.
        assert_eq!(run(&e, "SUBSTR g 0 4"), bulk("Hello"));
        assert_eq!(run(&e, "SUBSTR g -100 -200"), Resp::Bulk(Bytes::new()));
        run(&e, "RPUSH l a");
        assert!(is_error(&run(&e, "GETRANGE l 0 1"), WRONG_TYPE));
        // The indexes are read before the key is looked at.
        assert!(is_error(&run(&e, "GETRANGE missing a b"), NOT_INTEGER));
        assert!(is_error(&run(&e, "GETRANGE l a b"), NOT_INTEGER));
        assert!(is_error(&run(&e, "GETRANGE g 0"), "ERR wrong number of arguments"));
        assert!(is_error(&run(&e, "SUBSTR g 0"), "ERR wrong number of arguments for 'substr'"));
        assert!(is_error(&run(&e, "GETRANGE g 0 1 x"), "ERR wrong number of arguments"));
    }

    #[test]
    fn setrange() {
        let e = engine();
        // A missing key is created, padded with zero bytes.
        assert_eq!(run(&e, "SETRANGE s 5 hello"), Resp::Integer(10));
        assert_eq!(run(&e, "GET s"), Resp::Bulk(Bytes::from_static(b"\0\0\0\0\0hello")));
        assert_eq!(run(&e, "SETRANGE s 0 X"), Resp::Integer(10));
        assert_eq!(run(&e, "GET s"), Resp::Bulk(Bytes::from_static(b"X\0\0\0\0hello")));
        assert_eq!(run(&e, "SETRANGE s 10 !"), Resp::Integer(11));
        assert_eq!(run(&e, "STRLEN s"), Resp::Integer(11));
        // An empty value writes nothing, and does not create the key.
        assert_eq!(raw(&e, &[b"SETRANGE", b"absent", b"5", b""]), Resp::Integer(0));
        assert_eq!(run(&e, "EXISTS absent"), Resp::Integer(0));
        run(&e, "SET keep abc");
        assert_eq!(raw(&e, &[b"SETRANGE", b"keep", b"1", b""]), Resp::Integer(3));
        assert_eq!(run(&e, "GET keep"), bulk("abc"));
        // The expiry survives.
        run(&e, "SET t v EX 100");
        assert_eq!(run(&e, "SETRANGE t 1 xx"), Resp::Integer(3));
        assert_eq!(run(&e, "GET t"), bulk("vxx"));
        assert_eq!(run(&e, "TTL t"), Resp::Integer(100));

        run(&e, "RPUSH l a");
        assert!(is_error(&run(&e, "SETRANGE l 0 x"), WRONG_TYPE));
        // The type is checked before the empty value is.
        assert!(is_error(&raw(&e, &[b"SETRANGE", b"l", b"0", b""]), WRONG_TYPE));
        assert!(is_error(&run(&e, "SETRANGE s -1 x"), "ERR offset is out of range"));
        assert!(is_error(
            &raw(&e, &[b"SETRANGE", b"absent", b"-1", b""]),
            "ERR offset is out of range"
        ));
        assert!(is_error(&run(&e, "SETRANGE s abc x"), NOT_INTEGER));
        assert!(is_error(&run(&e, "SETRANGE s 1.5 x"), NOT_INTEGER));
        let too_long = "ERR string exceeds maximum allowed size (proto-max-bulk-len)";
        assert!(is_error(&run(&e, "SETRANGE s 536870912 x"), too_long));
        assert!(is_error(&run(&e, "SETRANGE absent 1000000000 x"), too_long));
        assert!(is_error(&run(&e, "SETRANGE s 9223372036854775808 x"), NOT_INTEGER));
        // An empty value on a missing key is not checked against the limit.
        assert_eq!(
            raw(&e, &[b"SETRANGE", b"absent", b"1000000000", b""]),
            Resp::Integer(0)
        );
        assert!(is_error(&run(&e, "SETRANGE s"), "ERR wrong number of arguments"));
        assert!(is_error(&run(&e, "SETRANGE s 0"), "ERR wrong number of arguments"));
        assert!(is_error(&run(&e, "SETRANGE s 0 a b"), "ERR wrong number of arguments"));
    }

    #[test]
    fn getdel() {
        let e = engine();
        assert_eq!(run(&e, "GETDEL missing"), Resp::Null);
        run(&e, "SET k v EX 100");
        assert_eq!(run(&e, "GETDEL k"), bulk("v"));
        assert_eq!(run(&e, "EXISTS k"), Resp::Integer(0));
        raw(&e, &[b"SET", b"e", b""]);
        assert_eq!(run(&e, "GETDEL e"), Resp::Bulk(Bytes::new()));
        assert_eq!(run(&e, "EXISTS e"), Resp::Integer(0));
        // A key of another type is left alone.
        run(&e, "RPUSH l a");
        assert!(is_error(&run(&e, "GETDEL l"), WRONG_TYPE));
        assert_eq!(run(&e, "EXISTS l"), Resp::Integer(1));
        assert!(is_error(&run(&e, "GETDEL"), "ERR wrong number of arguments for 'getdel'"));
        assert!(is_error(&run(&e, "GETDEL k l"), "ERR wrong number of arguments"));
    }

    /// Checked against Redis 8.12.2. `run` executes at 1_000_000 ms, that is
    /// 1000 s.
    #[test]
    fn getex() {
        let e = engine();
        assert_eq!(run(&e, "GETEX missing"), Resp::Null);
        run(&e, "SET k v EX 100");
        assert_eq!(run(&e, "GETEX k"), bulk("v"));
        assert_eq!(run(&e, "TTL k"), Resp::Integer(100));
        assert_eq!(run(&e, "GETEX k EX 50"), bulk("v"));
        assert_eq!(run(&e, "TTL k"), Resp::Integer(50));
        assert_eq!(run(&e, "GETEX k PX 1500"), bulk("v"));
        assert_eq!(run(&e, "PTTL k"), Resp::Integer(1_500));
        assert_eq!(run(&e, "GETEX k PERSIST"), bulk("v"));
        assert_eq!(run(&e, "TTL k"), Resp::Integer(-1));
        assert_eq!(run(&e, "GETEX k PERSIST PERSIST"), bulk("v"));
        assert_eq!(run(&e, "GETEX k EXAT 1100"), bulk("v"));
        assert_eq!(run(&e, "TTL k"), Resp::Integer(100));
        assert_eq!(run(&e, "GETEX k PXAT 1000500"), bulk("v"));
        assert_eq!(run(&e, "PTTL k"), Resp::Integer(500));
        // A repeated option is allowed, the last winning.
        assert_eq!(run(&e, "GETEX k EX 10 EX 20"), bulk("v"));
        assert_eq!(run(&e, "TTL k"), Resp::Integer(20));
        // A time already reached deletes the key.
        assert_eq!(run(&e, "GETEX k EXAT 5"), bulk("v"));
        assert_eq!(run(&e, "EXISTS k"), Resp::Integer(0));
        run(&e, "SET j v");
        assert_eq!(run(&e, "GETEX j PXAT 5"), bulk("v"));
        assert_eq!(run(&e, "EXISTS j"), Resp::Integer(0));

        // Option names are checked before the key, the amounts after it.
        assert_eq!(run(&e, "GETEX missing BOGUS"), Resp::error(SYNTAX));
        assert_eq!(run(&e, "GETEX missing EX 0"), Resp::Null);
        assert_eq!(run(&e, "GETEX missing EX abc"), Resp::Null);
        assert_eq!(run(&e, "GETEX missing EX"), Resp::error(SYNTAX));
        assert_eq!(run(&e, "GETEX missing EX 1 PERSIST"), Resp::error(SYNTAX));
        run(&e, "RPUSH l a");
        assert!(is_error(&run(&e, "GETEX l"), WRONG_TYPE));
        assert!(is_error(&run(&e, "GETEX l EX abc"), WRONG_TYPE));
        assert_eq!(run(&e, "GETEX l BOGUS"), Resp::error(SYNTAX));

        run(&e, "SET k v");
        for (options, expected) in [
            ("EX", Resp::error(SYNTAX)),
            ("BOGUS", Resp::error(SYNTAX)),
            ("EX abc", Resp::error(NOT_INTEGER)),
            ("EX 0", Resp::error("ERR invalid expire time in 'getex' command")),
            ("EX -1", Resp::error("ERR invalid expire time in 'getex' command")),
            ("PX 0", Resp::error("ERR invalid expire time in 'getex' command")),
            ("EXAT 0", Resp::error("ERR invalid expire time in 'getex' command")),
            ("EXAT -5", Resp::error("ERR invalid expire time in 'getex' command")),
            ("PXAT 0", Resp::error("ERR invalid expire time in 'getex' command")),
            ("EX 1 PX 2", Resp::error(SYNTAX)),
            ("EX 1 PERSIST", Resp::error(SYNTAX)),
            ("PERSIST EX 1", Resp::error(SYNTAX)),
            ("EX 5 extra", Resp::error(SYNTAX)),
        ] {
            assert_eq!(run(&e, &format!("GETEX k {options}")), expected, "{options}");
        }
        assert_eq!(run(&e, "EXISTS k"), Resp::Integer(1));
        assert!(is_error(&run(&e, "GETEX"), "ERR wrong number of arguments for 'getex'"));
        // Option names are C strings.
        assert_eq!(raw(&e, &[b"GETEX", b"k", b"ex\0zz", b"10"]), bulk("v"));
        assert_eq!(run(&e, "TTL k"), Resp::Integer(10));
    }

    /// Checked against Redis 8.12.2.
    #[test]
    fn incrbyfloat() {
        let e = engine();
        assert_eq!(run(&e, "INCRBYFLOAT f 1.5"), bulk("1.5"));
        assert_eq!(run(&e, "INCRBYFLOAT f 1"), bulk("2.5"));
        assert_eq!(run(&e, "INCRBYFLOAT f -0.5"), bulk("2"));
        // Decimal arithmetic, so this is the 0.3 a client expects, not the
        // nearest double's 0.30000000000000004.
        assert_eq!(run(&e, "INCRBYFLOAT d 0.1"), bulk("0.1"));
        assert_eq!(run(&e, "INCRBYFLOAT d 0.2"), bulk("0.3"));
        assert_eq!(run(&e, "GET d"), bulk("0.3"));
        assert_eq!(run(&e, "INCRBYFLOAT d 3.0e2"), bulk("300.3"));
        assert_eq!(run(&e, "INCRBYFLOAT d -300.3"), bulk("0"));
        assert_eq!(run(&e, "INCRBYFLOAT z -0.0"), bulk("0"));
        assert_eq!(run(&e, "INCRBYFLOAT big 1e30"), bulk("1000000000000000000000000000000"));
        assert_eq!(run(&e, "INCRBYFLOAT small 1e-17"), bulk("0.00000000000000001"));
        // Below the 17 decimal places Redis prints: rounds to zero.
        assert_eq!(run(&e, "INCRBYFLOAT tiny 1e-18"), bulk("0"));
        assert_eq!(run(&e, "GET tiny"), bulk("0"));
        // Hexadecimal literals, as C's strtold reads them. The replies are
        // the reference's.
        for (increment, sum) in [
            ("0x.8", "0.5"),
            ("0X1P3", "8.5"),
            ("0x1p+2", "12.5"),
            ("0x1.8p1", "15.5"),
            ("-0x10", "-0.5"),
            ("0x1p-2", "-0.25"),
            ("0x10e2", "4321.75"),
            ("+0x1", "4322.75"),
            ("0x1.", "4323.75"),
            ("0x0p99999", "4323.75"),
            ("0x1p-20", "4323.75000095367431641"),
        ] {
            assert_eq!(run(&e, &format!("INCRBYFLOAT hex {increment}")), bulk(sum), "{increment}");
        }
        run(&e, "SET hex 0x10");
        assert_eq!(run(&e, "INCRBYFLOAT hex 1"), bulk("17"));
        let top = run(&e, "INCRBYFLOAT top 0x1p16383");
        let Resp::Bulk(top) = top else { panic!("{top:?}") };
        assert!(top.starts_with(b"5948657476786158825428796633140035653817"), "{top:?}");
        assert_eq!(top.len(), 4932);
        // An existing value may be written in any form the parse accepts.
        raw(&e, &[b"SET", b"p", b"+1.5"]);
        assert_eq!(run(&e, "INCRBYFLOAT p 1"), bulk("2.5"));

        run(&e, "SET t 1.5 EX 100");
        assert_eq!(run(&e, "INCRBYFLOAT t 1"), bulk("2.5"));
        assert_eq!(run(&e, "TTL t"), Resp::Integer(100));

        let not_float = Resp::error("ERR value is not a valid float");
        for bad in [
            "nan", "NaN", "abc", "1e", "1.5x", " 1", "", "0x", "0x.", "0x1p", "0x1P+", "0x1p1.5",
            "0xg", "0x1..", "0x1p16384", "0x1p-20000", "x10",
        ] {
            assert_eq!(
                raw(&e, &[b"INCRBYFLOAT", b"bad", bad.as_bytes()]),
                not_float,
                "{bad}"
            );
        }
        assert_eq!(run(&e, "EXISTS bad"), Resp::Integer(0));
        for infinite in ["inf", "-inf", "+inf", "infinity", "-Infinity"] {
            assert_eq!(
                run(&e, &format!("INCRBYFLOAT f {infinite}")),
                Resp::error(INCREMENT_NOT_FINITE),
                "{infinite}"
            );
        }
        // A stored infinity only fails when the sum is taken.
        for (stored, increment, expected) in [
            ("inf", "1", INCREMENT_NOT_FINITE),
            ("-inf", "1", INCREMENT_NOT_FINITE),
            ("inf", "nan", "ERR value is not a valid float"),
            ("nan", "1", "ERR value is not a valid float"),
            ("abc", "1", "ERR value is not a valid float"),
            (" 1", "1", "ERR value is not a valid float"),
            ("", "1", "ERR value is not a valid float"),
        ] {
            raw(&e, &[b"SET", b"s", stored.as_bytes()]);
            let reply = raw(&e, &[b"INCRBYFLOAT", b"s", increment.as_bytes()]);
            assert_eq!(reply, Resp::error(expected), "{stored} + {increment}");
        }
        run(&e, "RPUSH l a");
        assert!(is_error(&run(&e, "INCRBYFLOAT l 1"), WRONG_TYPE));
        assert!(is_error(&run(&e, "INCRBYFLOAT"), "ERR wrong number of arguments"));
        assert!(is_error(&run(&e, "INCRBYFLOAT f"), "ERR wrong number of arguments"));
        assert!(is_error(&run(&e, "INCRBYFLOAT f 1 2"), "ERR wrong number of arguments"));
    }

    #[test]
    fn msetnx() {
        let e = engine();
        assert_eq!(run(&e, "MSETNX a 1 b 2"), Resp::Integer(1));
        assert_eq!(run(&e, "MGET a b"), Resp::Array(vec![bulk("1"), bulk("2")]));
        // One key existing stops the whole command.
        assert_eq!(run(&e, "MSETNX c 3 a 4"), Resp::Integer(0));
        assert_eq!(run(&e, "EXISTS c"), Resp::Integer(0));
        assert_eq!(run(&e, "GET a"), bulk("1"));
        // A repeated key within the command is set, last wins.
        assert_eq!(run(&e, "MSETNX d x d y"), Resp::Integer(1));
        assert_eq!(run(&e, "GET d"), bulk("y"));
        assert_eq!(run(&e, "TTL d"), Resp::Integer(-1));
        // Any type of value blocks it.
        run(&e, "RPUSH l a");
        assert_eq!(run(&e, "MSETNX e 5 l 6"), Resp::Integer(0));
        assert_eq!(run(&e, "EXISTS e"), Resp::Integer(0));
        assert!(is_error(&run(&e, "MSETNX"), "ERR wrong number of arguments for 'msetnx'"));
        assert!(is_error(&run(&e, "MSETNX a"), "ERR wrong number of arguments"));
        assert!(is_error(&run(&e, "MSETNX a 1 b"), "ERR wrong number of arguments"));
    }

    #[test]
    fn psetex() {
        let e = engine();
        assert_eq!(run(&e, "PSETEX k 100000 v"), Resp::ok());
        assert_eq!(run(&e, "GET k"), bulk("v"));
        assert_eq!(run(&e, "PTTL k"), Resp::Integer(100_000));
        assert_eq!(run(&e, "PSETEX k 50000 w"), Resp::ok());
        assert_eq!(run(&e, "PTTL k"), Resp::Integer(50_000));
        run(&e, "RPUSH l a");
        assert_eq!(run(&e, "PSETEX l 100000 v"), Resp::ok());
        assert_eq!(run(&e, "TYPE l"), Resp::simple("string"));
        let invalid = "ERR invalid expire time in 'psetex'";
        for bad in ["0", "-1", "9223372036854775807", "9223372036854775806"] {
            assert!(is_error(&run(&e, &format!("PSETEX k {bad} v")), invalid), "{bad}");
        }
        for bad in ["abc", "1.5", ""] {
            assert_eq!(
                raw(&e, &[b"PSETEX", b"k", bad.as_bytes(), b"v"]),
                Resp::error(NOT_INTEGER),
                "{bad}"
            );
        }
        assert!(is_error(&run(&e, "PSETEX"), "ERR wrong number of arguments for 'psetex'"));
        assert!(is_error(&run(&e, "PSETEX k"), "ERR wrong number of arguments"));
        assert!(is_error(&run(&e, "PSETEX k 10"), "ERR wrong number of arguments"));
        assert!(is_error(&run(&e, "PSETEX k 10 v x"), "ERR wrong number of arguments"));
    }

    /// Checked against Redis 8.12.2, including the two error texts Redis only
    /// uses here.
    #[test]
    fn delex() {
        let e = engine();
        assert_eq!(run(&e, "DELEX missing"), Resp::Integer(0));
        run(&e, "SET k hello");
        assert_eq!(run(&e, "DELEX k"), Resp::Integer(1));
        assert_eq!(run(&e, "EXISTS k"), Resp::Integer(0));
        // With no condition, any type goes.
        run(&e, "RPUSH l a");
        assert_eq!(run(&e, "DELEX l"), Resp::Integer(1));
        assert_eq!(run(&e, "EXISTS l"), Resp::Integer(0));

        run(&e, "SET k hello");
        assert_eq!(run(&e, "DELEX k IFEQ hello"), Resp::Integer(1));
        run(&e, "SET k hello");
        assert_eq!(run(&e, "DELEX k IFEQ nope"), Resp::Integer(0));
        assert_eq!(run(&e, "DELEX k IFNE nope"), Resp::Integer(1));
        run(&e, "SET k hello");
        assert_eq!(run(&e, "DELEX k IFNE hello"), Resp::Integer(0));
        assert_eq!(run(&e, "EXISTS k"), Resp::Integer(1));
        assert_eq!(run(&e, "DELEX k ifeq hello"), Resp::Integer(1));
        // A missing key meets no condition, so nothing is deleted.
        for condition in ["IFEQ hello", "IFNE hello", "IFDEQ 9555e8555c62dcfd"] {
            assert_eq!(run(&e, &format!("DELEX absent {condition}")), Resp::Integer(0));
        }

        run(&e, "SET k hello");
        assert_eq!(run(&e, "DELEX k IFDEQ 9555e8555c62dcfd"), Resp::Integer(1));
        run(&e, "SET k hello");
        assert_eq!(run(&e, "DELEX k IFDNE 9555e8555c62dcfd"), Resp::Integer(0));
        assert_eq!(run(&e, "DELEX k IFDNE 0000000000000000"), Resp::Integer(1));
        run(&e, "SET k hello");
        // Case-insensitive, and anything that is not hexadecimal simply does
        // not match; only the length is checked.
        assert_eq!(run(&e, "DELEX k IFDEQ 9555E8555C62DCFD"), Resp::Integer(1));
        run(&e, "SET k hello");
        assert_eq!(run(&e, "DELEX k IFDEQ gggggggggggggggg"), Resp::Integer(0));
        let bad_digest = Resp::error("ERR must be exactly 16 hexadecimal characters");
        assert_eq!(run(&e, "DELEX k IFDEQ abc"), bad_digest);
        assert_eq!(run(&e, "DELEX k IFDNE 0123456789abcdef0"), bad_digest);
        // A condition needs a string; a missing key has none to compare.
        run(&e, "RPUSH l a");
        let not_string = Resp::error(CONDITION_NOT_STRING);
        for condition in ["IFEQ a", "IFNE a", "IFDEQ 9555e8555c62dcfd", "IFDEQ abc"] {
            assert_eq!(run(&e, &format!("DELEX l {condition}")), not_string, "{condition}");
        }
        assert_eq!(run(&e, "EXISTS l"), Resp::Integer(1));
        assert_eq!(run(&e, "DELEX absent IFDEQ abc"), Resp::Integer(0));

        // Exactly one condition and its operand: anything else is arity.
        let arity = Resp::error("ERR wrong number of arguments for 'delex' command");
        assert_eq!(run(&e, "DELEX"), arity);
        assert_eq!(run(&e, "DELEX k extra"), arity);
        assert_eq!(run(&e, "DELEX k IFEQ a extra"), arity);
        assert_eq!(run(&e, "DELEX k IFEQ a IFNE b"), arity);
        assert_eq!(
            run(&e, "DELEX k BOGUS v"),
            Resp::error("ERR Invalid condition. Use IFEQ, IFNE, IFDEQ, or IFDNE")
        );
        // A missing key is answered before the condition name is read, and a
        // key of another type before that.
        assert_eq!(run(&e, "DELEX absent BOGUS v"), Resp::Integer(0));
        assert_eq!(run(&e, "DELEX l BOGUS v"), Resp::error(CONDITION_NOT_STRING));
        // Condition names are C strings, and an empty value matches one.
        assert_eq!(raw(&e, &[b"DELEX", b"k", b"ifeq\0zz", b"hello"]), Resp::Integer(1));
        raw(&e, &[b"SET", b"k", b""]);
        assert_eq!(raw(&e, &[b"DELEX", b"k", b"IFEQ", b""]), Resp::Integer(1));
        assert_eq!(run(&e, "EXISTS k"), Resp::Integer(0));
    }

    /// MSETEX, checked against Redis 8.12.2.
    #[test]
    fn msetex_sets_pairs_with_one_expiry() {
        let e = engine();
        assert_eq!(run(&e, "MSETEX 2 a 1 b 2"), Resp::Integer(1));
        assert_eq!(run(&e, "GET a"), bulk("1"));
        assert_eq!(run(&e, "TTL b"), Resp::Integer(-1));
        assert_eq!(run(&e, "MSETEX 2 a 3 b 4 EX 100"), Resp::Integer(1));
        assert_eq!(run(&e, "TTL a"), Resp::Integer(100));
        assert_eq!(run(&e, "TTL b"), Resp::Integer(100));
        assert_eq!(run(&e, "MSETEX 1 a 5 KEEPTTL"), Resp::Integer(1));
        assert_eq!(run(&e, "TTL a"), Resp::Integer(100));
        assert_eq!(run(&e, "MSETEX 1 a 6 px 1500"), Resp::Integer(1));
        assert_eq!(run(&e, "PTTL a"), Resp::Integer(1_500));
        assert_eq!(run(&e, "MSETEX 1 a 7"), Resp::Integer(1));
        assert_eq!(run(&e, "TTL a"), Resp::Integer(-1));
        // `run` executes at time 1_000_000 ms, that is 1000 s.
        assert_eq!(run(&e, "MSETEX 1 a 8 EXAT 1100"), Resp::Integer(1));
        assert_eq!(run(&e, "TTL a"), Resp::Integer(100));
        assert_eq!(run(&e, "MSETEX 1 a 8 PXAT 1000500"), Resp::Integer(1));
        assert_eq!(run(&e, "PTTL a"), Resp::Integer(500));
        // A repeated expiry: the last wins. The pairs may look like options.
        assert_eq!(run(&e, "MSETEX 1 a 9 EX 10 EX 20"), Resp::Integer(1));
        assert_eq!(run(&e, "TTL a"), Resp::Integer(20));
        assert_eq!(run(&e, "MSETEX 2 EX 10 NX 5"), Resp::Integer(1));
        assert_eq!(run(&e, "GET EX"), bulk("10"));
        assert_eq!(run(&e, "GET NX"), bulk("5"));
        assert_eq!(raw(&e, &[b"MSETEX", b"1", b"a", b"9", b"ex\0junk", b"30"]), Resp::Integer(1));
        assert_eq!(run(&e, "TTL a"), Resp::Integer(30));
        // Any type is replaced, and KEEPTTL keeps the old key's expiry.
        run(&e, "RPUSH l x");
        run(&e, "EXPIRE l 50");
        assert_eq!(run(&e, "MSETEX 1 l v KEEPTTL"), Resp::Integer(1));
        assert_eq!(run(&e, "TYPE l"), Resp::simple("string"));
        assert_eq!(run(&e, "TTL l"), Resp::Integer(50));
    }

    #[test]
    fn msetex_conditions_cover_every_key() {
        let e = engine();
        run(&e, "SET a 1");
        assert_eq!(run(&e, "MSETEX 1 a 2 NX"), Resp::Integer(0));
        assert_eq!(run(&e, "MSETEX 2 new 2 a 2 NX"), Resp::Integer(0));
        assert_eq!(run(&e, "EXISTS new"), Resp::Integer(0));
        assert_eq!(run(&e, "MSETEX 1 new 2 XX"), Resp::Integer(0));
        assert_eq!(run(&e, "MSETEX 2 a 2 new 2 XX"), Resp::Integer(0));
        assert_eq!(run(&e, "GET a"), bulk("1"));
        assert_eq!(run(&e, "MSETEX 2 a 2 a 3 XX"), Resp::Integer(1));
        assert_eq!(run(&e, "GET a"), bulk("3"));
        assert_eq!(run(&e, "MSETEX 2 n 1 n 2 NX NX"), Resp::Integer(1));
        assert_eq!(run(&e, "GET n"), bulk("2"));
        // A time already reached sets the keys and deletes them at once, but
        // only if the condition holds.
        assert_eq!(run(&e, "MSETEX 2 a x gone y XX PXAT 1"), Resp::Integer(0));
        assert_eq!(run(&e, "MSETEX 1 a x NX EXAT 1"), Resp::Integer(0));
        assert_eq!(run(&e, "EXISTS a"), Resp::Integer(1));
        assert_eq!(run(&e, "MSETEX 2 a x gone y PXAT 1"), Resp::Integer(1));
        assert_eq!(run(&e, "EXISTS a gone"), Resp::Integer(0));
    }

    #[test]
    fn msetex_errors() {
        let e = engine();
        run(&e, "SET a old");
        let arity = Resp::error("ERR wrong number of arguments for 'msetex' command");
        for line in ["MSETEX", "MSETEX 1", "MSETEX 1 a", "MSETEX 0 a", "MSETEX abc a"] {
            assert_eq!(run(&e, line), arity, "{line}");
        }
        let numkeys = Resp::error("ERR invalid numkeys value");
        for count in ["0", "-1", "abc", "1.5", "01", "+1", "2147483648", "9223372036854775807"] {
            assert_eq!(run(&e, &format!("MSETEX {count} a 1")), numkeys, "{count}");
        }
        let pairs = Resp::error("ERR wrong number of key-value pairs");
        for line in [
            "MSETEX 2 a 1", "MSETEX 2 a 1 b", "MSETEX 3 a 1 b 2", "MSETEX 2147483647 a 1",
        ] {
            assert_eq!(run(&e, line), pairs, "{line}");
        }
        for options in [
            "b", "b 2", "NX b", "BOGUS", "GET", "EX", "NX XX", "XX NX", "EX 10 PX 20",
            "EX 10 KEEPTTL", "KEEPTTL EX 10", "EX abc BOGUS",
        ] {
            assert_eq!(
                run(&e, &format!("MSETEX 1 a 1 {options}")),
                Resp::error(SYNTAX),
                "{options}"
            );
        }
        assert_eq!(run(&e, "MSETEX 1 a 1 EX abc"), Resp::error(NOT_INTEGER));
        // The expiry is checked before the condition.
        for options in [
            "EX 0", "EX -1", "PX 0", "EXAT 0", "PXAT -5", "EX 9223372036854775807",
            "EXAT 9223372036854776", "NX EX 0",
        ] {
            assert_eq!(
                run(&e, &format!("MSETEX 1 a 1 {options}")),
                invalid_expire("msetex"),
                "{options}"
            );
        }
        assert_eq!(run(&e, "MSETEX 1 missing 1 XX EX 0"), invalid_expire("msetex"));
        assert_eq!(run(&e, "GET a"), bulk("old"));
    }

    fn pair(value: Resp, applied: Resp) -> Resp {
        Resp::Array(vec![value, applied])
    }

    fn ints(value: i64, applied: i64) -> Resp {
        pair(Resp::Integer(value), Resp::Integer(applied))
    }

    fn floats(value: &'static str, applied: &'static str) -> Resp {
        pair(bulk(value), bulk(applied))
    }

    /// INCREX, checked against Redis 8.12.2.
    #[test]
    fn increx_adds_integers_within_bounds() {
        let e = engine();
        assert_eq!(run(&e, "INCREX k"), ints(1, 1));
        assert_eq!(run(&e, "INCREX k BYINT 5"), ints(6, 5));
        assert_eq!(run(&e, "increx k byint -10"), ints(-4, -10));
        assert_eq!(run(&e, "GET k"), bulk("-4"));
        assert_eq!(raw(&e, &[b"INCREX", b"k", b"byint\0x", b"14", b"saturate\0y"]), ints(10, 14));
        // Out of bounds is a rejection: the current value and no increment.
        assert_eq!(run(&e, "INCREX k BYINT 5 UBOUND 12"), ints(10, 0));
        assert_eq!(run(&e, "INCREX k BYINT 5 UBOUND 12 SATURATE"), ints(12, 2));
        assert_eq!(run(&e, "INCREX k BYINT 5 UBOUND 12 SATURATE"), ints(12, 0));
        assert_eq!(run(&e, "INCREX k BYINT -5 LBOUND 10"), ints(12, 0));
        assert_eq!(run(&e, "INCREX k BYINT -5 LBOUND 10 SATURATE"), ints(10, -2));
        assert_eq!(run(&e, "INCREX k UBOUND 10"), ints(10, 0));
        assert_eq!(run(&e, "INCREX k LBOUND 10"), ints(11, 1));
        // Only the result is checked, wherever the value started from.
        assert_eq!(run(&e, "INCREX k LBOUND 20"), ints(11, 0));
        assert_eq!(run(&e, "INCREX k LBOUND 20 SATURATE"), ints(20, 9));
        assert_eq!(run(&e, "INCREX k UBOUND 5 SATURATE"), ints(5, -15));
        assert_eq!(run(&e, "INCREX k LBOUND 5 UBOUND 5"), ints(5, 0));
        assert_eq!(run(&e, "INCREX k saturate ubound 7 lbound 0 byint 100"), ints(7, 2));
        assert_eq!(run(&e, "GET k"), bulk("7"));
        // A missing key is 0, and is only created if the command goes through.
        assert_eq!(run(&e, "INCREX m LBOUND 10"), ints(0, 0));
        assert_eq!(run(&e, "INCREX m LBOUND 10 EX 10"), ints(0, 0));
        assert_eq!(run(&e, "EXISTS m"), Resp::Integer(0));
        assert_eq!(run(&e, "INCREX m BYINT 0"), ints(0, 0));
        assert_eq!(run(&e, "GET m"), bulk("0"));
        assert_eq!(run(&e, "INCREX m2 LBOUND 10 SATURATE"), ints(10, 10));
        assert_eq!(run(&e, "INCREX m3 BYINT 5 UBOUND 0 SATURATE"), ints(0, 0));
        assert_eq!(run(&e, "GET m3"), bulk("0"));
    }

    #[test]
    fn increx_integer_overflow() {
        let e = engine();
        let (max, min) = (i64::MAX, i64::MIN);
        run(&e, "SET k 3");
        assert_eq!(run(&e, &format!("INCREX k BYINT {max}")), ints(3, 0));
        assert_eq!(run(&e, &format!("INCREX k BYINT {}", max - 3)), ints(max, max - 3));
        assert_eq!(run(&e, "INCREX k"), ints(max, 0));
        assert_eq!(run(&e, "INCREX k SATURATE"), ints(max, 0));
        assert_eq!(run(&e, "INCREX k BYINT -1 LBOUND -5 UBOUND 5"), ints(max, 0));
        // The increment applied must itself fit an integer.
        let overflow = Resp::error("ERR applied increment would overflow");
        assert_eq!(run(&e, "INCREX k BYINT -1 UBOUND -5 SATURATE"), overflow);
        assert_eq!(run(&e, "GET k"), bulk("9223372036854775807"));
        assert_eq!(run(&e, "INCREX k BYINT -1 LBOUND -5 UBOUND 5 SATURATE"), ints(5, 5 - max));
        assert_eq!(run(&e, &format!("INCREX k BYINT {min} SATURATE")), ints(min + 5, min));
        assert_eq!(run(&e, &format!("INCREX k BYINT {min} SATURATE")), ints(min, -5));
        assert_eq!(run(&e, "INCREX k BYINT -1"), ints(min, 0));
        assert_eq!(run(&e, "INCREX k BYINT 1 LBOUND 5 SATURATE"), overflow);
        assert_eq!(run(&e, &format!("INCREX k BYINT {min} SATURATE LBOUND -3")), ints(-3, max - 2));
    }

    /// Sums such as 0.6 are exact here, as for INCRBYFLOAT; a Redis whose
    /// long double is a double prints them with seventeen digits.
    #[test]
    fn increx_adds_floats_within_bounds() {
        let e = engine();
        assert_eq!(run(&e, "INCREX f BYFLOAT 0.5"), floats("0.5", "0.5"));
        assert_eq!(run(&e, "INCREX f BYFLOAT 0.1"), floats("0.6", "0.1"));
        assert_eq!(run(&e, "INCREX f BYFLOAT 1e2"), floats("100.6", "100"));
        assert_eq!(run(&e, "INCREX f BYFLOAT -100.6"), floats("0", "-100.6"));
        assert_eq!(run(&e, "INCREX f BYFLOAT -0"), floats("0", "0"));
        assert_eq!(run(&e, "INCREX f BYFLOAT +5"), floats("5", "5"));
        // An integer increment needs an integer value, a float one does not.
        assert_eq!(run(&e, "INCREX f BYFLOAT 1.5"), floats("6.5", "1.5"));
        assert_eq!(run(&e, "INCREX f"), Resp::error(NOT_INTEGER));
        assert_eq!(run(&e, "INCREX f BYINT 1"), Resp::error(NOT_INTEGER));
        assert_eq!(run(&e, "INCREX f BYFLOAT -0.5"), floats("6", "-0.5"));
        assert_eq!(run(&e, "INCREX f"), ints(7, 1));
        run(&e, "SET f 5");
        assert_eq!(run(&e, "INCREX f BYFLOAT 1 LBOUND 1.5"), floats("6", "1"));
        assert_eq!(run(&e, "INCREX f BYFLOAT 1 UBOUND 6.5"), floats("6", "0"));
        assert_eq!(run(&e, "INCREX f BYFLOAT 1 UBOUND 6.5 SATURATE"), floats("6.5", "0.5"));
        assert_eq!(run(&e, "INCREX f BYFLOAT 1 UBOUND 6.5 SATURATE"), floats("6.5", "0"));
        // The bounds are floats here, read after the options, and may be
        // infinite; a bound not given is the limit of a long double.
        assert_eq!(run(&e, "INCREX f UBOUND 100.5 BYFLOAT 1"), floats("7.5", "1"));
        assert_eq!(run(&e, "INCREX f BYFLOAT 1 UBOUND inf LBOUND -inf"), floats("8.5", "1"));
        assert_eq!(run(&e, "INCREX f BYFLOAT 1 LBOUND inf UBOUND inf"), floats("8.5", "0"));
        let infinite = Resp::error("ERR applied increment would be Infinity");
        assert_eq!(run(&e, "INCREX f BYFLOAT 1 LBOUND inf UBOUND inf SATURATE"), infinite);
        assert_eq!(run(&e, "INCREX f BYFLOAT 1 LBOUND -inf UBOUND -inf SATURATE"), infinite);
        assert_eq!(
            run(&e, "INCREX f BYFLOAT 0.25 SATURATE LBOUND 20 UBOUND 30"),
            floats("20", "11.5")
        );
        assert_eq!(run(&e, "GET f"), bulk("20"));
        assert_eq!(run(&e, "INCREX m BYFLOAT 5 UBOUND 0"), floats("0", "0"));
        assert_eq!(run(&e, "EXISTS m"), Resp::Integer(0));
        assert_eq!(run(&e, "INCREX m BYFLOAT 5 UBOUND 0 SATURATE"), floats("0", "0"));
        assert_eq!(run(&e, "GET m"), bulk("0"));
        // Going through rewrites the value in canonical form; a rejection
        // reports it that way but leaves it as it was.
        run(&e, "SET c 1.50");
        assert_eq!(run(&e, "INCREX c BYFLOAT 0 UBOUND 1"), floats("1.5", "0"));
        assert_eq!(run(&e, "GET c"), bulk("1.50"));
        assert_eq!(run(&e, "INCREX c BYFLOAT 0"), floats("1.5", "0"));
        assert_eq!(run(&e, "GET c"), bulk("1.5"));
        run(&e, "SET c inf");
        assert_eq!(run(&e, "INCREX c BYFLOAT 1"), Resp::error("ERR value cannot be Infinity"));
        run(&e, "SET c abc");
        assert_eq!(run(&e, "INCREX c BYFLOAT 1"), Resp::error(NOT_FLOAT));
    }

    /// Past the largest long double a sum is an infinity to Redis: out of
    /// every bound. (The reference used for the other tests is a build whose
    /// long double is a double, so these limits are the x86 ones by design.)
    #[test]
    fn increx_float_limits_are_the_long_double_ones() {
        let max = long_double_max();
        assert_eq!(max.leading_exponent(), LONG_DOUBLE_MAX_EXPONENT);
        // 2^64 - 1 is a multiple of 5, so the last of the 4933 digits is a 0.
        assert_eq!((max.digits.len(), max.exp), (4932, 1));
        // LDBL_MAX is 1.18973149535723176502e+4932.
        assert_eq!(
            max.digits[..21],
            [1, 1, 8, 9, 7, 3, 1, 4, 9, 5, 3, 5, 7, 2, 3, 1, 7, 6, 5, 0, 2]
        );
        assert!(!max.beyond_long_double());
        assert!(max.add(&parse_decimal("1")).beyond_long_double());
        assert!(!parse_decimal("1e4932").beyond_long_double());
        assert!(parse_decimal("-1.2e4932").beyond_long_double());

        let e = engine();
        run(&e, "SET f 1.1e4932");
        let Resp::Array(rejected) = run(&e, "INCREX f BYFLOAT 1.1e4932") else {
            panic!("not an array");
        };
        assert_eq!(rejected[1], bulk("0"));
        assert_eq!(run(&e, "GET f"), bulk("1.1e4932"));
        let infinite = Resp::error("ERR applied increment would be Infinity");
        assert_eq!(run(&e, "INCREX f BYFLOAT 1.1e4932 UBOUND inf SATURATE"), infinite);
        let Resp::Array(saturated) = run(&e, "INCREX f BYFLOAT 1.1e4932 SATURATE") else {
            panic!("not an array");
        };
        let Resp::Bulk(stored) = run(&e, "GET f") else {
            panic!("not a string");
        };
        assert_eq!(saturated[0], Resp::Bulk(stored.clone()));
        assert_eq!(stored.len(), 4933);
        assert!(stored.starts_with(b"118973149535723176502"));
        // From one end to the other is more than a long double can hold.
        run(&e, "SET f -1.1e4932");
        assert_eq!(run(&e, "INCREX f BYFLOAT 1 LBOUND 1e4932 SATURATE"), infinite);
    }

    fn parse_decimal(text: &str) -> Decimal {
        match parse_long_double(text.as_bytes()) {
            Some(LongDouble::Finite(number)) => number,
            _ => panic!("{text} is not a finite number"),
        }
    }

    #[test]
    fn decimals_compare() {
        use std::cmp::Ordering::{Equal, Greater, Less};
        for (a, b, order) in [
            ("1", "2", Less), ("2", "1", Greater), ("1.5", "1.50", Equal), ("1.2", "1.23", Less),
            ("10", "9", Greater), ("-10", "9", Less), ("-10", "-9", Less), ("-1", "-1.5", Greater),
            ("0", "-0", Equal), ("0", "0.001", Less), ("-0.001", "0", Less),
            ("1e3", "999", Greater),
            ("1e3", "1000", Equal), ("0.5", "5e-1", Equal), ("123.456", "123.4559", Greater),
        ] {
            assert_eq!(parse_decimal(a).compare(&parse_decimal(b)), order, "{a} {b}");
        }
        assert_eq!(parse_decimal("1.5").negated().human_string(), "-1.5");
        assert_eq!(parse_decimal("0").negated().human_string(), "0");
    }

    #[test]
    fn increx_expiry() {
        let e = engine();
        assert_eq!(run(&e, "INCREX k EX 100"), ints(1, 1));
        assert_eq!(run(&e, "TTL k"), Resp::Integer(100));
        // Without an option the expiry is kept.
        assert_eq!(run(&e, "INCREX k"), ints(2, 1));
        assert_eq!(run(&e, "TTL k"), Resp::Integer(100));
        assert_eq!(run(&e, "INCREX k PX 5000"), ints(3, 1));
        assert_eq!(run(&e, "PTTL k"), Resp::Integer(5_000));
        assert_eq!(run(&e, "INCREX k PERSIST"), ints(4, 1));
        assert_eq!(run(&e, "TTL k"), Resp::Integer(-1));
        // ENX sets an expiry only where there is none.
        assert_eq!(run(&e, "INCREX k EX 10 ENX"), ints(5, 1));
        assert_eq!(run(&e, "TTL k"), Resp::Integer(10));
        assert_eq!(run(&e, "INCREX k ENX EX 500"), ints(6, 1));
        assert_eq!(run(&e, "TTL k"), Resp::Integer(10));
        assert_eq!(run(&e, "INCREX fresh EX 10 ENX"), ints(1, 1));
        assert_eq!(run(&e, "TTL fresh"), Resp::Integer(10));
        // `run` executes at time 1_000_000 ms, that is 1000 s.
        assert_eq!(run(&e, "INCREX k EXAT 1100"), ints(7, 1));
        assert_eq!(run(&e, "TTL k"), Resp::Integer(100));
        assert_eq!(run(&e, "INCREX k PXAT 1000500"), ints(8, 1));
        assert_eq!(run(&e, "PTTL k"), Resp::Integer(500));
        assert_eq!(raw(&e, &[b"INCREX", b"k", b"ex\0junk", b"30"]), ints(9, 1));
        assert_eq!(run(&e, "TTL k"), Resp::Integer(30));
        // A time already reached deletes the key, unless ENX finds an expiry.
        assert_eq!(run(&e, "INCREX k PXAT 1 ENX"), ints(10, 1));
        assert_eq!(run(&e, "TTL k"), Resp::Integer(30));
        assert_eq!(run(&e, "INCREX k EXAT 1"), ints(11, 1));
        assert_eq!(run(&e, "EXISTS k"), Resp::Integer(0));
        assert_eq!(run(&e, "INCREX k PXAT 1 ENX"), ints(1, 1));
        assert_eq!(run(&e, "EXISTS k"), Resp::Integer(0));
        run(&e, "SET k 5");
        assert_eq!(run(&e, "INCREX k BYFLOAT 1.5 PXAT 1 ENX"), floats("6.5", "1.5"));
        assert_eq!(run(&e, "EXISTS k"), Resp::Integer(0));
    }

    #[test]
    fn increx_applies_the_expiry_only_if_it_goes_through() {
        let e = engine();
        run(&e, "SET k 10");
        assert_eq!(run(&e, "INCREX k BYINT 5 UBOUND 12 EX 100"), ints(10, 0));
        assert_eq!(run(&e, "TTL k"), Resp::Integer(-1));
        assert_eq!(run(&e, "INCREX k BYINT 5 UBOUND 12 PXAT 1"), ints(10, 0));
        assert_eq!(run(&e, "EXISTS k"), Resp::Integer(1));
        run(&e, "EXPIRE k 100");
        assert_eq!(run(&e, "INCREX k BYINT 5 UBOUND 12 PERSIST"), ints(10, 0));
        assert_eq!(run(&e, "TTL k"), Resp::Integer(100));
        // Saturated to no increment at all, it still goes through.
        assert_eq!(run(&e, "INCREX k BYINT 5 UBOUND 10 SATURATE PERSIST"), ints(10, 0));
        assert_eq!(run(&e, "TTL k"), Resp::Integer(-1));
        assert_eq!(run(&e, "INCREX k BYINT 0 EX 50"), ints(10, 0));
        assert_eq!(run(&e, "TTL k"), Resp::Integer(50));
        assert_eq!(run(&e, "INCREX k BYINT 0 PERSIST"), ints(10, 0));
        assert_eq!(run(&e, "TTL k"), Resp::Integer(-1));
        assert_eq!(run(&e, "INCREX k BYINT 5 UBOUND 10 SATURATE PXAT 1"), ints(10, 0));
        assert_eq!(run(&e, "EXISTS k"), Resp::Integer(0));
        assert_eq!(run(&e, "INCREX k BYINT 5 UBOUND 2 EXAT 1"), ints(0, 0));
        assert_eq!(run(&e, "INCREX k BYINT 5 EXAT 1"), ints(5, 5));
        assert_eq!(run(&e, "EXISTS k"), Resp::Integer(0));
    }

    #[test]
    fn increx_errors_in_redis_order() {
        let e = engine();
        run(&e, "RPUSH l a");
        run(&e, "SET s abc");
        assert_eq!(run(&e, "INCREX"), wrong_arity("increx"));
        // Nothing may be repeated, and conflicting options are syntax errors.
        for options in [
            "BOGUS", "BYINT", "BYFLOAT", "LBOUND", "UBOUND", "EX", "BYINT 1 extra",
            "BYINT 1 BYINT 2", "BYINT 1 BYFLOAT 2", "BYFLOAT 1 BYFLOAT 2", "BYFLOAT 1 BYINT 2",
            "BYINT 1 BYINT abc", "BOGUS BYINT abc", "SATURATE SATURATE", "LBOUND 1 LBOUND 2",
            "UBOUND 1 UBOUND 2", "EX 10 EX 20", "EX 10 PX 10", "PERSIST PERSIST",
            "PERSIST EX 10", "EX 10 PERSIST", "PERSIST ENX", "ENX PERSIST", "ENX ENX EX 30",
            "EX abc BOGUS", "PERSIST ENX BYINT abc",
        ] {
            assert_eq!(run(&e, &format!("INCREX l {options}")), Resp::error(SYNTAX), "{options}");
        }
        // The increment is checked where it stands.
        let increment = Resp::error("ERR Increment is not an integer or out of range");
        for options in [
            "BYINT abc", "BYINT 1.5", "BYINT +3", "BYINT 03", "BYINT 9223372036854775808",
            "BYINT abc BOGUS", "BYINT abc BYINT 1", "EX 0 BYINT abc", "LBOUND abc BYINT abc",
            "ENX BYINT abc",
        ] {
            assert_eq!(run(&e, &format!("INCREX l {options}")), increment, "{options}");
        }
        let float = Resp::error("ERR Increment is not a valid float");
        assert_eq!(run(&e, "INCREX l BYFLOAT abc"), float);
        assert_eq!(run(&e, "INCREX l BYFLOAT nan"), float);
        let infinity = Resp::error("ERR BYFLOAT increment cannot be Infinity");
        assert_eq!(run(&e, "INCREX l BYFLOAT inf LBOUND abc"), infinity);
        assert_eq!(run(&e, "INCREX l BYFLOAT -inf"), infinity);
        // Then the bounds, the lower one first.
        let lower = Resp::error("ERR LBOUND is not an integer or out of range");
        for options in [
            "LBOUND abc", "LBOUND 1.5", "UBOUND abc LBOUND abc", "LBOUND abc EX 0",
            "EX abc LBOUND abc", "ENX LBOUND abc", "BYINT 1 LBOUND 9223372036854775808",
        ] {
            assert_eq!(run(&e, &format!("INCREX l {options}")), lower, "{options}");
        }
        let upper = Resp::error("ERR UBOUND is not an integer or out of range");
        assert_eq!(run(&e, "INCREX l UBOUND abc"), upper);
        assert_eq!(run(&e, "INCREX l UBOUND 100.5"), upper);
        assert_eq!(
            run(&e, "INCREX l BYFLOAT 1 LBOUND nan"),
            Resp::error("ERR LBOUND is not a valid float")
        );
        assert_eq!(
            run(&e, "INCREX l BYFLOAT 1 UBOUND abc"),
            Resp::error("ERR UBOUND is not a valid float")
        );
        for options in [
            "LBOUND 10 UBOUND 5", "LBOUND 10 UBOUND 5 SATURATE", "LBOUND 5 UBOUND 1 EX 0",
            "ENX LBOUND 5 UBOUND 1", "BYFLOAT 1 LBOUND 2 UBOUND 1", "BYFLOAT 1 LBOUND inf",
            "BYFLOAT 1 UBOUND -inf SATURATE",
        ] {
            assert_eq!(
                run(&e, &format!("INCREX l {options}")),
                Resp::error(BOUNDS_CROSSED),
                "{options}"
            );
        }
        // Then ENX and the expiry.
        assert_eq!(run(&e, "INCREX l ENX"), Resp::error("ERR ENX flag requires an expiration"));
        assert_eq!(run(&e, "INCREX l EX abc ENX"), Resp::error(NOT_INTEGER));
        for options in [
            "EX 0", "EX -1", "PX 0", "EXAT 0", "ENX EX 0", "EX 9223372036854775807",
            "EXAT 9223372036854775807",
        ] {
            assert_eq!(
                run(&e, &format!("INCREX l {options}")),
                invalid_expire("increx"),
                "{options}"
            );
        }
        // Only then the key: its type, then its value.
        for options in ["", "BYFLOAT 1", "EX 10 ENX", "LBOUND 1 UBOUND 2 SATURATE"] {
            assert!(is_error(&run(&e, &format!("INCREX l {options}")), WRONG_TYPE), "{options}");
        }
        assert_eq!(run(&e, "TYPE l"), Resp::simple("list"));
        assert_eq!(run(&e, "INCREX s"), Resp::error(NOT_INTEGER));
        assert_eq!(run(&e, "INCREX s BYINT 1 SATURATE"), Resp::error(NOT_INTEGER));
        assert_eq!(run(&e, "INCREX s BYFLOAT 1"), Resp::error(NOT_FLOAT));
        assert_eq!(run(&e, "INCREX s LBOUND 10 UBOUND 5"), Resp::error(BOUNDS_CROSSED));
        assert_eq!(run(&e, "GET s"), bulk("abc"));
    }

    fn range(start: i64, end: i64) -> Resp {
        Resp::Array(vec![Resp::Integer(start), Resp::Integer(end)])
    }

    /// An `LCS ... IDX` reply from `(a-start, a-end, b-start, b-end)` runs,
    /// with each run's length if `lengths`.
    fn lcs_idx(matches: &[(i64, i64, i64, i64)], lengths: bool, len: i64) -> Resp {
        let matches = matches
            .iter()
            .map(|&(a_start, a_end, b_start, b_end)| {
                let mut entry = vec![range(a_start, a_end), range(b_start, b_end)];
                if lengths {
                    entry.push(Resp::Integer(a_end - a_start + 1));
                }
                Resp::Array(entry)
            })
            .collect();
        Resp::Array(vec![bulk("matches"), Resp::Array(matches), bulk("len"), Resp::Integer(len)])
    }

    /// LCS, checked against Redis 8.12.2.
    #[test]
    fn lcs_finds_the_subsequence_redis_does() {
        let e = engine();
        run(&e, "SET a ohmytext");
        run(&e, "SET b mynewtext");
        assert_eq!(run(&e, "LCS a b"), bulk("mytext"));
        assert_eq!(run(&e, "LCS a b LEN"), Resp::Integer(6));
        let both = [(4, 7, 5, 8), (2, 3, 0, 1)];
        assert_eq!(run(&e, "LCS a b IDX"), lcs_idx(&both, false, 6));
        assert_eq!(run(&e, "LCS a b IDX IDX MINMATCHLEN -1"), lcs_idx(&both, false, 6));
        assert_eq!(run(&e, "LCS a b idx withmatchlen"), lcs_idx(&both, true, 6));
        assert_eq!(run(&e, "LCS a b IDX MINMATCHLEN 4"), lcs_idx(&both[..1], false, 6));
        assert_eq!(run(&e, "LCS a b IDX WITHMATCHLEN MINMATCHLEN 4"), lcs_idx(&both[..1], true, 6));
        assert_eq!(run(&e, "LCS a b IDX MINMATCHLEN 1 MINMATCHLEN 5"), lcs_idx(&[], false, 6));
        // Without IDX the match options change nothing.
        assert_eq!(run(&e, "LCS a b MINMATCHLEN 4 WITHMATCHLEN"), bulk("mytext"));
        assert_eq!(run(&e, "LCS a b LEN LEN MINMATCHLEN 4"), Resp::Integer(6));
        assert_eq!(run(&e, "LCS a a"), bulk("ohmytext"));
        assert_eq!(run(&e, "LCS a a IDX"), lcs_idx(&[(0, 7, 0, 7)], false, 8));
        // Several subsequences are as long; the order of the keys decides.
        run(&e, "SET c ABCBDAB");
        run(&e, "SET d BDCABA");
        assert_eq!(run(&e, "LCS c d"), bulk("BDAB"));
        assert_eq!(run(&e, "LCS d c"), bulk("BCBA"));
        assert_eq!(run(&e, "LCS c d IDX"), lcs_idx(&[(5, 6, 3, 4), (3, 4, 0, 1)], false, 4));
        assert_eq!(
            run(&e, "LCS d c IDX WITHMATCHLEN"),
            lcs_idx(&[(5, 5, 5, 5), (4, 4, 3, 3), (2, 2, 2, 2), (0, 0, 1, 1)], true, 4)
        );
        run(&e, "SET x abcxyz");
        run(&e, "SET y xyzabc");
        assert_eq!(run(&e, "LCS x y"), bulk("xyz"));
        assert_eq!(run(&e, "LCS y x"), bulk("abc"));
        assert_eq!(run(&e, "LCS x y IDX"), lcs_idx(&[(3, 5, 0, 2)], false, 3));
        // Bytes, not text.
        raw(&e, &[b"SET", b"p", b"a\x00b\xffc"]);
        raw(&e, &[b"SET", b"q", b"\x00b\xff"]);
        assert_eq!(run(&e, "LCS p q"), Resp::Bulk(Bytes::from_static(b"\x00b\xff")));
        assert_eq!(run(&e, "LCS p q IDX"), lcs_idx(&[(1, 3, 0, 2)], false, 3));
        // A missing key is an empty string.
        assert_eq!(run(&e, "LCS a missing"), bulk(""));
        assert_eq!(run(&e, "LCS missing a LEN"), Resp::Integer(0));
        assert_eq!(run(&e, "LCS missing missing2 IDX WITHMATCHLEN"), lcs_idx(&[], false, 0));
    }

    #[test]
    fn lcs_length_matches_the_table() {
        for (a, b, length) in [
            ("", "", 0), ("a", "", 0), ("", "a", 0), ("abc", "abc", 3), ("abc", "def", 0),
            ("ABCBDAB", "BDCABA", 4), ("AGGTAB", "GXTXAYB", 4), ("ohmytext", "mynewtext", 6),
        ] {
            assert_eq!(lcs_length(a.as_bytes(), b.as_bytes()), length, "{a} {b}");
        }
    }

    #[test]
    fn lcs_errors() {
        let e = engine();
        run(&e, "SET a ohmytext");
        run(&e, "SET b mynewtext");
        run(&e, "RPUSH l x");
        assert_eq!(run(&e, "LCS"), wrong_arity("lcs"));
        assert_eq!(run(&e, "LCS a"), wrong_arity("lcs"));
        // The keys are checked before the options.
        let not_strings = Resp::error("ERR The specified keys must contain string values");
        for line in ["LCS a l", "LCS l a", "LCS l missing", "LCS a l BOGUS", "LCS a l LEN IDX"] {
            assert_eq!(run(&e, line), not_strings, "{line}");
        }
        for options in ["BOGUS", "IDX MINMATCHLEN", "LEN IDX BOGUS", "LEN BOGUS IDX"] {
            assert_eq!(run(&e, &format!("LCS a b {options}")), Resp::error(SYNTAX), "{options}");
        }
        for options in ["IDX MINMATCHLEN abc", "MINMATCHLEN abc BOGUS", "LEN IDX MINMATCHLEN 1.5"] {
            assert_eq!(
                run(&e, &format!("LCS a b {options}")),
                Resp::error(NOT_INTEGER),
                "{options}"
            );
        }
        let both = Resp::error("ERR If you want both the length and indexes, please just use IDX.");
        assert_eq!(run(&e, "LCS a b LEN IDX"), both);
        assert_eq!(run(&e, "LCS a b IDX LEN"), both);
        // The table would be 16384 x 8193 cells of four bytes: over 512 MB.
        run(&e, "SETRANGE big1 16382 x");
        run(&e, "SETRANGE big2 8191 y");
        let too_large = Resp::error(
            "ERR Insufficient memory, transient memory for LCS exceeds proto-max-bulk-len",
        );
        for options in ["", "LEN", "IDX"] {
            assert_eq!(run(&e, &format!("LCS big1 big2 {options}")), too_large, "{options}");
        }
        assert_eq!(run(&e, "LCS big1 a LEN"), Resp::Integer(1));
    }

    #[test]
    fn set_fast_path_and_optioned_semantics() {
        const NOW: u64 = 1_000_000;
        let e = engine();
        // Plain SET does not count keyspace hits or misses.
        assert_eq!(run(&e, "SET a 1"), Resp::ok());
        assert_eq!(run(&e, "SET a 2"), Resp::ok());
        assert_eq!(run(&e, "SET a 3 EX 60"), Resp::ok());
        assert_eq!(e.store().tally().hits, 0);
        assert_eq!(e.store().tally().misses, 0);

        // Plain SET overwrites non-strings (including a hash with field expiries).
        assert_eq!(run(&e, "HSET h f1 v1"), Resp::Integer(1));
        assert_eq!(run(&e, "HPEXPIRE h 100 FIELDS 1 f1"), Resp::Array(vec![Resp::Integer(1)]));
        assert_eq!(run(&e, "SET h plain"), Resp::ok());
        assert_eq!(run(&e, "GET h"), bulk("plain"));
        assert_eq!(run(&e, "PTTL h"), Resp::Integer(-1));

        // Plain SET and SET EX clear blessing on an expired blessed key,
        // while preserving blessing on a live blessed key.
        assert_eq!(run_at(&e, NOW, "SET bl_live v PX 100"), Resp::ok());
        assert_eq!(run_at(&e, NOW, "BLESS SET bl_live NO-EVICT"), Resp::Integer(1));
        assert_eq!(run_at(&e, NOW + 50, "SET bl_live v2"), Resp::ok());
        assert_eq!(run_at(&e, NOW + 50, "BLESS GET bl_live"), Resp::bulk_array(["NO-EVICT"]));

        assert_eq!(run_at(&e, NOW, "SET bl_exp1 v PX 50"), Resp::ok());
        assert_eq!(run_at(&e, NOW, "BLESS SET bl_exp1 NO-EVICT"), Resp::Integer(1));
        assert_eq!(run_at(&e, NOW + 100, "SET bl_exp1 fresh"), Resp::ok());
        assert_eq!(run_at(&e, NOW + 100, "BLESS GET bl_exp1"), Resp::Array(vec![]));

        assert_eq!(run_at(&e, NOW, "SET bl_exp2 v PX 50"), Resp::ok());
        assert_eq!(run_at(&e, NOW, "BLESS SET bl_exp2 NO-EVICT"), Resp::Integer(1));
        assert_eq!(run_at(&e, NOW + 100, "SET bl_exp2 fresh EX 60"), Resp::ok());
        assert_eq!(run_at(&e, NOW + 100, "BLESS GET bl_exp2"), Resp::Array(vec![]));

        // NX / XX / KEEPTTL without GET do not count hits/misses and do not
        // return WRONGTYPE on non-strings.
        let before = e.store().tally();
        assert_eq!(run(&e, "RPUSH lst x"), Resp::Integer(1));
        assert_eq!(run(&e, "SET lst nope NX"), Resp::Null);
        assert_eq!(run(&e, "SET lst overwritten XX"), Resp::ok());
        assert_eq!(run(&e, "GET lst"), bulk("overwritten"));
        // Only the GET above counted a hit.
        assert_eq!(e.store().tally().hits, before.hits + 1);
        assert_eq!(e.store().tally().misses, before.misses);

        // SET ... GET counts exactly 1 hit or 1 miss, even with KEEPTTL.
        let before = e.store().tally();
        assert_eq!(run_at(&e, NOW, "SET g1 v1 PX 5000"), Resp::ok());
        assert_eq!(run_at(&e, NOW, "SET g1 v2 GET KEEPTTL"), bulk("v1"));
        assert_eq!(run_at(&e, NOW, "PTTL g1"), Resp::Integer(5000));
        assert_eq!(run_at(&e, NOW, "SET g_miss v3 GET KEEPTTL"), Resp::Null);
        assert_eq!(run_at(&e, NOW, "PTTL g_miss"), Resp::Integer(-1));
        // Hits: SET g1 GET KEEPTTL (1) + PTTL g1 (1) + PTTL g_miss (1) = 3;
        // Misses: SET g_miss GET KEEPTTL (1) = 1.
        assert_eq!(e.store().tally().hits, before.hits + 3);
        assert_eq!(e.store().tally().misses, before.misses + 1);

        // SET ... GET with NX / XX / IFEQ / IFNE / IFDEQ / IFDNE / WRONGTYPE.
        assert_eq!(run(&e, "RPUSH lst2 x"), Resp::Integer(1));
        assert_eq!(run(&e, "SET lst2 v GET"), Resp::error(WRONG_TYPE));
        assert_eq!(run(&e, "SET lst2 v IFEQ x"), Resp::error(WRONG_TYPE));
        assert_eq!(run(&e, "SET g1 v_nx NX GET"), bulk("v2"));
        assert_eq!(run(&e, "GET g1"), bulk("v2"));
        assert_eq!(run(&e, "SET g_nope v_xx XX GET"), Resp::Null);
        assert_eq!(run(&e, "GET g_nope"), Resp::Null);
        assert_eq!(run(&e, "SET g1 v_eq IFEQ wrong GET"), bulk("v2"));
        assert_eq!(run(&e, "GET g1"), bulk("v2"));
        assert_eq!(run_at(&e, NOW, "SET g1 v_eq IFEQ v2 GET KEEPTTL"), bulk("v2"));
        assert_eq!(run_at(&e, NOW, "GET g1"), bulk("v_eq"));
        assert_eq!(run_at(&e, NOW, "PTTL g1"), Resp::Integer(5000));
        // Past PXAT with GET deletes and returns old value.
        assert_eq!(run_at(&e, NOW, "SET g1 gone GET PXAT 1"), bulk("v_eq"));
        assert_eq!(run_at(&e, NOW, "GET g1"), Resp::Null);
    }

    #[test]
    fn direct_get_into_refreshes_lru_and_eviction_notifies_tracking() {
        let e = Engine::new(Store::new(4));
        assert_eq!(run(&e, "CONFIG SET maxmemory-policy allkeys-lru"), Resp::ok());
        let val = "v".repeat(200);
        assert_eq!(run(&e, &format!("SET k_keep {val}")), Resp::ok());
        assert_eq!(run(&e, &format!("SET k_evict {val}")), Resp::ok());

        // Enable maxmemory before refreshing `k_keep` via the zero-alloc
        // `execute_get_into` direct-write path.
        assert_eq!(run(&e, "CONFIG SET maxmemory 300"), Resp::ok());

        // Register a tracking client on `k_evict` (default mode).
        let (mailbox, mut events) = crate::pubsub::Mailbox::new(1);
        let tracker = crate::tracking::Tracker::new(&mailbox);
        e.store().tracking().enable(&tracker, 0, None, &[]);
        e.store().remember(b"k_evict", &tracker);

        // Direct-write GET on `k_keep` refreshes its LRU clock so `k_evict` is oldest.
        let mut out = BytesMut::new();
        let mut large = LargeOut::new();
        e.execute_get_into(
            0,
            &[Bytes::from_static(b"GET"), Bytes::from_static(b"k_keep")],
            false,
            true,
            &mut out,
            &mut large,
        );
        assert!(large.is_empty());
        assert!(out.starts_with(b"$200\r\n"));

        // Writing `k_new` evicts `k_evict`, keeps `k_keep`, and notifies the tracker!
        assert_eq!(run(&e, &format!("SET k_new {val}")), Resp::ok());
        assert_eq!(run(&e, "GET k_evict"), Resp::Null);
        assert_eq!(run(&e, "GET k_keep"), Resp::bulk(val.clone()));

        let event = events
            .try_recv()
            .expect("expected tracking invalidation on eviction");
        match event {
            crate::pubsub::Event::Invalidate(Some(frame), _) => {
                assert!(
                    frame.windows(b"k_evict".len()).any(|w| w == b"k_evict"),
                    "unexpected invalidation frame: {frame:?}"
                );
            }
            other => panic!("expected Invalidate event, got {other:?}"),
        }
        e.store().tracking().disable(&tracker);
    }
}
