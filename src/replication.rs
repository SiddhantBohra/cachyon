//! Redis-compatible Primary -> Replica replication.
//!
//! # Architecture
//!
//! Every [`Engine`] owns one [`Replication`] coordinator. On a standalone
//! primary with no replicas and `min-replicas-to-write 0`, hot-path commands
//! observe only two relaxed `AtomicBool` loads on a dedicated cache line
//! (`streaming == false` and `write_guard == false`), adding zero heap
//! allocations and zero lock acquisitions.
//!
//! Once a replica connects (`PSYNC` / `SYNC`):
//!
//! 1. **Consistent snapshot (`+FULLRESYNC`)**: acquires `Store::lock_all`
//!    briefly to activate the replication backlog, record the exact cut offset
//!    `snapshot_offset`, reset the stream DB marker, enable shard change hooks,
//!    and arm per-shard copy-on-write flags (identical to [`crate::journal`]).
//!    Each shard is dumped losslessly via [`crate::journal::dump_database`]
//!    covering every data type (strings, lists, hashes with field expiry, sets
//!    with member expiry, zsets, streams, HLL, geo, arrays, vector sets,
//!    `BLESS`, Lua function libraries, all 16 databases, and absolute TTLs).
//! 2. **Live streaming & backlog ring buffer**: mutations extracted in
//!    `Hooks::unlocking` and `Running::commit` are encoded as standard RESP2
//!    command arrays (with `SELECT <db>` emitted whenever the database changes,
//!    and transactions/scripts wrapped in `MULTI`/`EXEC`), appended to the
//!    in-memory ring buffer, and broadcast to all connected replicas via a
//!    wait-free `tokio::sync::watch` offset signal.
//! 3. **Partial resync (`+CONTINUE`)**: when a replica reconnects with a
//!    matching `master_replid` (or `master_replid2` at `<= second_repl_offset`)
//!    and its requested offset still lies within the backlog ring buffer, the
//!    primary streams only the missed bytes without re-snapshotting.
//! 4. **Replica lifecycle**: `REPLICAOF <host> <port>` spawns a background task
//!    that connects (plaintext TCP or TLS), authenticates with `masterauth`,
//!    performs the `PING` / `REPLCONF` / `PSYNC` handshake, applies full
//!    snapshots atomically under a full-store shard hold, streams live commands
//!    at `REPLAY_NOW` (so expiry is driven solely by primary `DEL`/`HDEL`/`SREM`),
//!    replies immediately to `REPLCONF GETACK *`, sends periodic 1 s ACKs, and
//!    reconnects with exponential backoff on transient disconnects.

use crate::commands::command;
use crate::engine::{parse_i64, wrong_arity, Engine, Reply, NOT_INTEGER, SYNTAX};
use crate::journal::{self, TransactionLog, LIBRARY, REPLAY_NOW};
use crate::persist::SnapshotChunk;
use crate::pubsub::Mailbox;
use crate::resp::{self, CommandParser, ParseError, Resp};
use crate::store::Shard;
use bytes::{Buf, Bytes, BytesMut};
use parking_lot::Mutex;
use rustls_pki_types::ServerName;
use std::cell::Cell;
use std::collections::BTreeMap;
use std::fmt::Write as _;
use std::io::{self, Write as _};
use std::net::IpAddr;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{mpsc, Arc, Weak};
use std::time::{Duration, Instant};
use tokio::io::{AsyncRead, AsyncReadExt, AsyncWrite, AsyncWriteExt};
use tokio::net::TcpStream;
use tokio::sync::watch;
use tokio_rustls::TlsConnector;

/// Default replication backlog size: 1 MiB (matching Redis).
pub const DEFAULT_REPL_BACKLOG_SIZE: u64 = 1024 * 1024;
/// Default `min-replicas-max-lag`: 10 seconds (matching Redis).
pub const DEFAULT_MIN_REPLICAS_MAX_LAG: u64 = 10;

/// Exact Redis error reply for client writes against a read-only replica.
pub const READONLY_ERROR: &str = "READONLY You can't write against a read only replica.";
/// Exact Redis error reply when `min-replicas-to-write` is not satisfied.
pub const NOREPLICAS_ERROR: &str = "NOREPLICAS Not enough good replicas to write.";

/// Placeholder secondary replication ID before any promotion has occurred.
const EMPTY_REPLID: &str = "0000000000000000000000000000000000000000";

/// Snapshot stream framing header (RESP array of two bulk strings).
const REPL_SNAPSHOT_MAGIC: &[u8] = b"CACHYON-SNAPSHOT";
const REPL_SNAPSHOT_VERSION: &[u8] = b"1";
const REPL_SNAPSHOT_ESCAPE: &[u8] = b"CACHYON-SNAPSHOT-ESCAPED";

/// Periodic ACK interval sent by replicas to their primary.
const REPLICA_ACK_INTERVAL: Duration = Duration::from_secs(1);
/// Initial and maximum reconnect backoff on transient disconnect.
const RECONNECT_INITIAL: Duration = Duration::from_millis(50);
const RECONNECT_MAX: Duration = Duration::from_secs(2);

thread_local! {
    /// Thread-local last replication offset produced by the command currently
    /// executing on this thread (only touched when `is_streaming()` is true).
    static LAST_WRITE_OFFSET: Cell<Option<u64>> = const { Cell::new(None) };
}

/// Record that the command executing on this thread wrote up to `offset`.
#[inline]
pub(crate) fn note_last_write_offset(offset: u64) {
    LAST_WRITE_OFFSET.with(|cell| {
        let next = cell.get().map_or(offset, |prev| prev.max(offset));
        cell.set(Some(next));
    });
}

/// Take and clear the thread-local last write offset.
#[inline]
pub(crate) fn take_last_write_offset() -> Option<u64> {
    LAST_WRITE_OFFSET.with(|cell| cell.replace(None))
}

/// Generate a 40-character lowercase hexadecimal replication ID.
pub(crate) fn random_replid() -> String {
    (0..40)
        .map(|_| char::from(b"0123456789abcdef"[usize::from(rand::random::<u8>() % 16)]))
        .collect()
}

/// Encode a RESP2 multibulk command array into `out`.
pub(crate) fn encode_resp_command<B: AsRef<[u8]>>(out: &mut Vec<u8>, args: &[B]) {
    let _ = write!(out, "*{}\r\n", args.len());
    for arg in args {
        let slice = arg.as_ref();
        let _ = write!(out, "${}\r\n", slice.len());
        out.extend_from_slice(slice);
        out.extend_from_slice(b"\r\n");
    }
}

// ---------------------------------------------------------------------------
// Replication backlog ring buffer
// ---------------------------------------------------------------------------

/// Result of reading a chunk from the replication backlog at a replica's cursor.
#[derive(Debug, PartialEq, Eq)]
pub(crate) enum BacklogRead {
    /// Bytes available starting at the requested cursor, plus the new cursor.
    Data(Bytes, u64),
    /// Replica is caught up with `current_offset`.
    UpToDate,
    /// Requested cursor has been overwritten by newer writes; replica must
    /// disconnect and perform a full resync.
    Evicted,
}

#[derive(Debug)]
struct Backlog {
    buf: Vec<u8>,
    capacity: usize,
    write_pos: usize,
    histlen: usize,
    current_offset: u64,
    active: bool,
    stream_db: Option<u32>,
}

impl Backlog {
    fn new(capacity: usize) -> Backlog {
        Backlog {
            buf: Vec::new(),
            capacity: capacity.max(1),
            write_pos: 0,
            histlen: 0,
            current_offset: 0,
            active: false,
            stream_db: None,
        }
    }

    fn activate(&mut self) {
        if !self.active {
            self.buf = vec![0u8; self.capacity];
            self.write_pos = 0;
            self.histlen = 0;
            self.active = true;
            self.stream_db = None;
        }
    }

    /// 1-based Redis `repl_backlog_first_byte_offset`, or `0` when inactive.
    fn first_byte_offset(&self) -> u64 {
        if !self.active {
            0
        } else {
            self.current_offset - self.histlen as u64 + 1
        }
    }

    /// 0-based byte offset of the oldest byte still stored in `buf`.
    fn oldest_offset(&self) -> u64 {
        self.current_offset - self.histlen as u64
    }

    /// Append raw bytes to the ring buffer and advance `current_offset`.
    fn write(&mut self, data: &[u8]) -> u64 {
        if data.is_empty() {
            return self.current_offset;
        }
        if !self.active {
            self.activate();
        }
        let cap = self.capacity;
        self.current_offset = self.current_offset.wrapping_add(data.len() as u64);

        // If the write alone is >= capacity, only its trailing `cap` bytes fit.
        if data.len() >= cap {
            let tail = &data[data.len() - cap..];
            self.buf[..cap].copy_from_slice(tail);
            self.write_pos = 0;
            self.histlen = cap;
            return self.current_offset;
        }

        let first = (cap - self.write_pos).min(data.len());
        self.buf[self.write_pos..self.write_pos + first].copy_from_slice(&data[..first]);
        let rem = data.len() - first;
        if rem > 0 {
            self.buf[..rem].copy_from_slice(&data[first..]);
            self.write_pos = rem;
        } else {
            self.write_pos = (self.write_pos + first) % cap;
        }
        self.histlen = (self.histlen + data.len()).min(cap);
        self.current_offset
    }

    /// Read up to `max_bytes` starting at 0-based stream offset `from_offset`.
    fn read_chunk(&self, from_offset: u64, max_bytes: usize) -> BacklogRead {
        if !self.active {
            return BacklogRead::UpToDate;
        }
        let oldest = self.oldest_offset();
        if from_offset < oldest {
            return BacklogRead::Evicted;
        }
        if from_offset >= self.current_offset {
            return BacklogRead::UpToDate;
        }
        let cap = self.capacity;
        let avail = (self.current_offset - from_offset) as usize;
        let take = avail.min(max_bytes);
        let back = avail; // <= histlen <= cap
        let start = (self.write_pos + cap - (back % cap)) % cap;
        let mut out = Vec::with_capacity(take);
        let first = (cap - start).min(take);
        out.extend_from_slice(&self.buf[start..start + first]);
        if take > first {
            out.extend_from_slice(&self.buf[..take - first]);
        }
        BacklogRead::Data(Bytes::from(out), from_offset + take as u64)
    }

    /// Check whether a 1-based Redis `PSYNC` offset `req_offset` is still
    /// covered by the backlog; returns the 0-based cursor to resume from.
    fn can_partial_resync(&self, req_offset: i64) -> Option<u64> {
        if !self.active || req_offset < 1 {
            return None;
        }
        let req = req_offset as u64;
        if req >= self.first_byte_offset() && req <= self.current_offset + 1 {
            Some(req - 1)
        } else {
            None
        }
    }

    /// Resize the backlog buffer, preserving as many recent bytes as fit.
    fn resize(&mut self, new_capacity: usize) {
        let new_capacity = new_capacity.max(1);
        if new_capacity == self.capacity {
            return;
        }
        if !self.active {
            self.capacity = new_capacity;
            return;
        }
        let keep = self.histlen.min(new_capacity);
        let mut new_buf = vec![0u8; new_capacity];
        if keep > 0 {
            let from = self.current_offset - keep as u64;
            if let BacklogRead::Data(bytes, _) = self.read_chunk(from, keep) {
                new_buf[..keep].copy_from_slice(&bytes);
            }
        }
        self.buf = new_buf;
        self.capacity = new_capacity;
        self.histlen = keep;
        self.write_pos = keep % new_capacity;
    }

    /// Reset current offset on promotion so a promoted replica's backlog starts
    /// seamlessly at its synced offset.
    fn set_offset(&mut self, offset: u64) {
        self.current_offset = offset;
        self.histlen = 0;
        self.write_pos = 0;
        self.stream_db = None;
    }

    /// Discard stale backlog history when this node loads a full resync
    /// snapshot from a new primary (e.g. a demoted primary becoming a replica).
    fn reset_inactive(&mut self, offset: u64) {
        self.buf.clear();
        self.buf.shrink_to_fit();
        self.active = false;
        self.current_offset = offset;
        self.histlen = 0;
        self.write_pos = 0;
        self.stream_db = None;
    }
}

// ---------------------------------------------------------------------------
// Connected replica registry & WAIT/WAITAOF waiters
// ---------------------------------------------------------------------------

/// Lifecycle state of a connected replica as seen by the primary.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum ReplicaState {
    WaitBgsave,
    SendBulk,
    Online,
}

impl ReplicaState {
    fn as_str(self) -> &'static str {
        match self {
            ReplicaState::WaitBgsave => "wait_bgsave",
            ReplicaState::SendBulk => "send_bulk",
            ReplicaState::Online => "online",
        }
    }
}

/// Metadata collected from `REPLCONF` before `PSYNC` / `SYNC`.
#[derive(Clone, Debug, Default)]
pub(crate) struct ReplicaMeta {
    pub(crate) listening_port: u16,
    pub(crate) ip_address: Option<String>,
    pub(crate) capabilities: Vec<String>,
}

#[derive(Clone, Debug)]
struct ConnectedReplica {
    ip: String,
    port: u16,
    state: ReplicaState,
    ack_offset: Option<u64>,
    last_ack: Instant,
    mailbox: Arc<Mailbox>,
}

/// RAII registration for a connected replica; unregisters on drop.
pub(crate) struct ReplicaHandle {
    id: u64,
    replication: Arc<Replication>,
}

impl ReplicaHandle {
    pub(crate) fn id(&self) -> u64 {
        self.id
    }

    pub(crate) fn set_state(&self, state: ReplicaState) {
        self.replication.set_replica_state(self.id, state);
    }
}

impl Drop for ReplicaHandle {
    fn drop(&mut self) {
        self.replication.unregister_replica(self.id);
    }
}

/// Callback invoked once a `WAIT` / `WAITAOF` target offset is acknowledged.
pub(crate) type ReplWake = Box<dyn FnOnce(Resp) + Send>;

struct ReplWaiter {
    id: u64,
    target_offset: u64,
    numreplicas: usize,
    local: Option<i64>,
    on_ready: ReplWake,
}

// ---------------------------------------------------------------------------
// Role & Replica Link State
// ---------------------------------------------------------------------------

/// Link state of a replica's connection to its primary.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum LinkStatus {
    Down,
    Connecting,
    Handshake,
    Sync,
    Up,
}

impl LinkStatus {
    fn info_str(self) -> &'static str {
        match self {
            LinkStatus::Up => "up",
            _ => "down",
        }
    }

    fn role_str(self) -> &'static str {
        match self {
            LinkStatus::Down | LinkStatus::Connecting => "connect",
            LinkStatus::Handshake => "connecting",
            LinkStatus::Sync => "sync",
            LinkStatus::Up => "connected",
        }
    }
}

struct ReplicaLink {
    host: String,
    port: u16,
    link_status: LinkStatus,
    last_io: Option<Instant>,
    link_down_since: Option<Instant>,
    repl_offset: u64,
    repl_db: u32,
    has_synced: bool,
    cancel: watch::Sender<bool>,
}

enum Role {
    Master,
    Replica(ReplicaLink),
}

struct RoleState {
    role: Role,
    master_replid: String,
    master_replid2: String,
    second_repl_offset: i64,
    generation: u64,
}

/// Cache-line-isolated hot-path replication flags so standalone servers pay
/// zero false sharing on `GET`/`SET`.
#[repr(align(128))]
struct HotFlags {
    /// True once the replication backlog is active and mutations must be streamed.
    streaming: AtomicBool,
    /// True when client writes must be checked against `READONLY` or `NOREPLICAS`.
    write_guard: AtomicBool,
    /// True when this server is currently a replica.
    is_replica: AtomicBool,
    /// True while a full-resync CoW snapshot is copying shards.
    dumping: AtomicBool,
    /// Current primary replication offset (lock-free mirror of `Backlog::current_offset`).
    master_offset: AtomicU64,
}

impl Default for HotFlags {
    fn default() -> HotFlags {
        HotFlags {
            streaming: AtomicBool::new(false),
            write_guard: AtomicBool::new(false),
            is_replica: AtomicBool::new(false),
            dumping: AtomicBool::new(false),
            master_offset: AtomicU64::new(0),
        }
    }
}

/// Replication coordinator owned by an [`Engine`].
pub struct Replication {
    hot: HotFlags,
    /// Configuration parameters exposed via `CONFIG GET/SET` and CLI flags.
    masterauth: Mutex<String>,
    replica_read_only: AtomicBool,
    repl_backlog_size: AtomicU64,
    min_replicas_to_write: AtomicU64,
    min_replicas_max_lag: AtomicU64,
    tls_connector: Mutex<Option<TlsConnector>>,

    /// Role, replication IDs, and active replica link state.
    role: Mutex<RoleState>,
    /// Weak reference back to the owning `Engine` (attached by `serve_until`
    /// or `Engine::attach_replication`) so `REPLICAOF` can spawn background tasks.
    engine: Mutex<Option<Weak<Engine>>>,

    /// Replication backlog ring buffer and offset broadcaster.
    backlog: Mutex<Backlog>,
    offset_tx: watch::Sender<u64>,

    /// Connected replicas (when acting as primary).
    replicas: Mutex<BTreeMap<u64, ConnectedReplica>>,
    next_replica_id: AtomicU64,

    /// Blocked `WAIT` / `WAITAOF` callers awaiting replica ACKs.
    waiters: Mutex<Vec<ReplWaiter>>,
    next_waiter_id: AtomicU64,

    /// Per-shard copy-on-write snapshot state for `FULLRESYNC`.
    snapshotting: Mutex<()>,
    pending: Box<[AtomicBool]>,
    dumps: Mutex<Option<mpsc::Sender<io::Result<SnapshotChunk>>>>,

    /// Counters for tests and diagnostics.
    full_syncs: AtomicU64,
    partial_syncs: AtomicU64,
}

impl Replication {
    pub fn new(shard_count: usize) -> Replication {
        let (offset_tx, _) = watch::channel(0u64);
        Replication {
            hot: HotFlags::default(),
            masterauth: Mutex::new(String::new()),
            replica_read_only: AtomicBool::new(true),
            repl_backlog_size: AtomicU64::new(DEFAULT_REPL_BACKLOG_SIZE),
            min_replicas_to_write: AtomicU64::new(0),
            min_replicas_max_lag: AtomicU64::new(DEFAULT_MIN_REPLICAS_MAX_LAG),
            tls_connector: Mutex::new(None),
            role: Mutex::new(RoleState {
                role: Role::Master,
                master_replid: random_replid(),
                master_replid2: EMPTY_REPLID.to_string(),
                second_repl_offset: -1,
                generation: 0,
            }),
            engine: Mutex::new(None),
            backlog: Mutex::new(Backlog::new(DEFAULT_REPL_BACKLOG_SIZE as usize)),
            offset_tx,
            replicas: Mutex::new(BTreeMap::new()),
            next_replica_id: AtomicU64::new(1),
            waiters: Mutex::new(Vec::new()),
            next_waiter_id: AtomicU64::new(1),
            snapshotting: Mutex::new(()),
            pending: (0..shard_count.max(1))
                .map(|_| AtomicBool::new(false))
                .collect(),
            dumps: Mutex::new(None),
            full_syncs: AtomicU64::new(0),
            partial_syncs: AtomicU64::new(0),
        }
    }

    /// Attach a weak pointer to the owning `Engine` so `REPLICAOF` commands
    /// can spawn background replication tasks.
    pub fn attach_engine(&self, engine: &Arc<Engine>) {
        *self.engine.lock() = Some(Arc::downgrade(engine));
    }

    /// Weak pointer to the owning `Engine`, if attached by [`attach_engine`].
    pub(crate) fn engine_weak(&self) -> Weak<Engine> {
        self.engine
            .lock()
            .as_ref()
            .cloned()
            .unwrap_or_default()
    }

    // ---- Hot-path lock-free predicates -------------------------------------

    #[inline(always)]
    pub(crate) fn is_streaming(&self) -> bool {
        self.hot.streaming.load(Ordering::Acquire)
    }

    #[inline(always)]
    pub(crate) fn write_guard_active(&self) -> bool {
        self.hot.write_guard.load(Ordering::Relaxed)
    }

    #[inline(always)]
    pub fn is_replica(&self) -> bool {
        self.hot.is_replica.load(Ordering::Relaxed)
    }

    #[inline(always)]
    pub(crate) fn is_dumping(&self) -> bool {
        self.hot.dumping.load(Ordering::Acquire)
    }

    #[inline]
    pub fn master_offset(&self) -> u64 {
        self.hot.master_offset.load(Ordering::Acquire)
    }

    pub fn full_sync_count(&self) -> u64 {
        self.full_syncs.load(Ordering::Acquire)
    }

    pub fn partial_sync_count(&self) -> u64 {
        self.partial_syncs.load(Ordering::Acquire)
    }

    fn refresh_write_guard(&self) {
        let is_rep = self.is_replica();
        let guard = if is_rep {
            self.replica_read_only.load(Ordering::Relaxed)
        } else {
            self.min_replicas_to_write.load(Ordering::Relaxed) > 0
        };
        self.hot.write_guard.store(guard, Ordering::Release);
    }

    // ---- Configuration getters & setters -----------------------------------

    pub fn masterauth(&self) -> String {
        self.masterauth.lock().clone()
    }

    pub fn set_masterauth(&self, password: impl Into<String>) {
        *self.masterauth.lock() = password.into();
    }

    pub fn replica_read_only(&self) -> bool {
        self.replica_read_only.load(Ordering::Relaxed)
    }

    pub fn set_replica_read_only(&self, read_only: bool) {
        self.replica_read_only.store(read_only, Ordering::Release);
        self.refresh_write_guard();
    }

    pub fn repl_backlog_size(&self) -> u64 {
        self.repl_backlog_size.load(Ordering::Relaxed)
    }

    pub fn set_repl_backlog_size(&self, size: u64) {
        let size = size.max(1);
        self.repl_backlog_size.store(size, Ordering::Release);
        self.backlog.lock().resize(size as usize);
    }

    pub fn min_replicas_to_write(&self) -> u64 {
        self.min_replicas_to_write.load(Ordering::Relaxed)
    }

    pub fn set_min_replicas_to_write(&self, count: u64) {
        self.min_replicas_to_write.store(count, Ordering::Release);
        self.refresh_write_guard();
    }

    pub fn min_replicas_max_lag(&self) -> u64 {
        self.min_replicas_max_lag.load(Ordering::Relaxed)
    }

    pub fn set_min_replicas_max_lag(&self, secs: u64) {
        self.min_replicas_max_lag.store(secs, Ordering::Release);
    }

    pub fn set_tls_connector(&self, connector: Option<TlsConnector>) {
        *self.tls_connector.lock() = connector;
    }

    fn tls_connector(&self) -> Option<TlsConnector> {
        self.tls_connector.lock().clone()
    }

    // ---- Write guard enforcement (`READONLY` / `NOREPLICAS`) ---------------

    /// Check whether a client command `args` must be refused due to
    /// `replica-read-only` or `min-replicas-to-write`. Only called when
    /// [`write_guard_active`] is `true`.
    #[cold]
    #[inline(never)]
    pub(crate) fn write_refusal(&self, args: &[Bytes]) -> Option<Resp> {
        let row = command::describe(args).ok()?;
        if !command::is_write(row) {
            return None;
        }
        if self.is_replica() {
            if self.replica_read_only() {
                return Some(Resp::error(READONLY_ERROR));
            }
            return None;
        }
        let min = self.min_replicas_to_write();
        if min > 0 && self.good_replicas_count() < min {
            return Some(Resp::error(NOREPLICAS_ERROR));
        }
        None
    }

    /// Number of currently online replicas whose last ACK is within
    /// `min-replicas-max-lag` seconds.
    pub fn good_replicas_count(&self) -> u64 {
        let max_lag = self.min_replicas_max_lag();
        let replicas = self.replicas.lock();
        replicas
            .values()
            .filter(|r| {
                r.state == ReplicaState::Online
                    && r.ack_offset.is_some()
                    && r.last_ack.elapsed().as_secs() <= max_lag
            })
            .count() as u64
    }

    // ---- Backlog feeding (called from EngineHooks / Running::commit) -------

    /// Feed a list of `(SELECT db ...)`-tagged effect records into the
    /// replication backlog. Returns the resulting stream offset if any bytes
    /// were written.
    pub(crate) fn feed_records(&self, records: &[Vec<Bytes>]) -> Option<u64> {
        if records.is_empty() || !self.is_streaming() {
            return None;
        }
        let mut backlog = self.backlog.lock();
        if !backlog.active {
            return None;
        }
        let mut buf = Vec::new();
        for record in records {
            let Some((db, cmd)) = journal::database_of(record) else {
                continue;
            };
            if backlog.stream_db != Some(db) {
                let db_str = db.to_string();
                encode_resp_command(&mut buf, &[b"SELECT".as_slice(), db_str.as_bytes()]);
                backlog.stream_db = Some(db);
            }
            encode_resp_command(&mut buf, cmd);
        }
        if buf.is_empty() {
            return None;
        }
        let offset = backlog.write(&buf);
        self.hot.master_offset.store(offset, Ordering::Release);
        self.offset_tx.send_replace(offset);
        note_last_write_offset(offset);
        Some(offset)
    }

    /// Feed a transaction's recorded effects into the replication backlog,
    /// wrapped in `MULTI` / `EXEC` when multiple effects ran so the replica
    /// applies them atomically.
    pub(crate) fn feed_transaction(&self, log: &TransactionLog) -> Option<u64> {
        if log.is_empty() || !self.is_streaming() {
            return None;
        }
        let effects = log.effects();
        if effects.is_empty() {
            return None;
        }
        let mut backlog = self.backlog.lock();
        if !backlog.active {
            return None;
        }
        let wrap = effects.len() > 1;
        let mut buf = Vec::new();
        if wrap {
            encode_resp_command(&mut buf, &[b"MULTI".as_slice()]);
        }
        for effect in effects {
            let Some((db, cmd)) = journal::database_of(effect) else {
                continue;
            };
            if backlog.stream_db != Some(db) {
                let db_str = db.to_string();
                encode_resp_command(&mut buf, &[b"SELECT".as_slice(), db_str.as_bytes()]);
                backlog.stream_db = Some(db);
            }
            encode_resp_command(&mut buf, cmd);
        }
        if wrap {
            encode_resp_command(&mut buf, &[b"EXEC".as_slice()]);
        }
        if buf.is_empty() {
            return None;
        }
        let offset = backlog.write(&buf);
        self.hot.master_offset.store(offset, Ordering::Release);
        self.offset_tx.send_replace(offset);
        note_last_write_offset(offset);
        Some(offset)
    }

    /// Broadcast `REPLCONF GETACK *` through the replication stream so all
    /// online replicas promptly report their current offset.
    pub(crate) fn request_acks(&self) {
        if !self.has_replicas() {
            return;
        }
        let mut backlog = self.backlog.lock();
        if !backlog.active {
            return;
        }
        let mut buf = Vec::with_capacity(48);
        encode_resp_command(&mut buf, &[b"REPLCONF".as_slice(), b"GETACK", b"*"]);
        let offset = backlog.write(&buf);
        self.hot.master_offset.store(offset, Ordering::Release);
        self.offset_tx.send_replace(offset);
    }

    // ---- Connected replica management (Primary side) -----------------------

    pub(crate) fn register_replica(
        self: &Arc<Self>,
        ip: String,
        meta: &ReplicaMeta,
        mailbox: Arc<Mailbox>,
    ) -> ReplicaHandle {
        let id = self.next_replica_id.fetch_add(1, Ordering::Relaxed);
        let ip = meta.ip_address.clone().unwrap_or(ip);
        let replica = ConnectedReplica {
            ip,
            port: meta.listening_port,
            state: ReplicaState::WaitBgsave,
            ack_offset: None,
            last_ack: Instant::now(),
            mailbox,
        };
        self.replicas.lock().insert(id, replica);
        ReplicaHandle {
            id,
            replication: Arc::clone(self),
        }
    }

    fn set_replica_state(&self, id: u64, state: ReplicaState) {
        if let Some(r) = self.replicas.lock().get_mut(&id) {
            r.state = state;
        }
    }

    fn unregister_replica(&self, id: u64) {
        self.replicas.lock().remove(&id);
    }

    pub(crate) fn has_replicas(&self) -> bool {
        !self.replicas.lock().is_empty()
    }

    pub(crate) fn online_replica_count(&self) -> usize {
        self.replicas
            .lock()
            .values()
            .filter(|r| r.state == ReplicaState::Online)
            .count()
    }

    /// Record a `REPLCONF ACK <offset>` received from replica `id`, waking any
    /// `WAIT`/`WAITAOF` callers whose target is now satisfied.
    pub(crate) fn record_ack(&self, replica_id: u64, offset: u64) {
        let ready: Vec<(ReplWake, Resp)> = {
            let mut replicas = self.replicas.lock();
            if let Some(r) = replicas.get_mut(&replica_id) {
                r.ack_offset = Some(r.ack_offset.map_or(offset, |prev| prev.max(offset)));
                r.last_ack = Instant::now();
                if r.state == ReplicaState::SendBulk {
                    r.state = ReplicaState::Online;
                }
            }
            let mut waiters = self.waiters.lock();
            let mut satisfied = Vec::new();
            let mut i = 0;
            while i < waiters.len() {
                let acked = count_acks_locked(&replicas, waiters[i].target_offset);
                if acked >= waiters[i].numreplicas {
                    let w = waiters.swap_remove(i);
                    let reply = match w.local {
                        None => Resp::Integer(acked as i64),
                        Some(local) => Resp::Array(vec![Resp::Integer(local), Resp::Integer(acked as i64)]),
                    };
                    satisfied.push((w.on_ready, reply));
                } else {
                    i += 1;
                }
            }
            satisfied
        };
        for (wake, reply) in ready {
            wake(reply);
        }
    }

    /// Count how many online replicas have acknowledged at least `target_offset`.
    pub(crate) fn count_acks(&self, target_offset: u64) -> usize {
        let replicas = self.replicas.lock();
        count_acks_locked(&replicas, target_offset)
    }

    /// Register a `WAIT`/`WAITAOF` waiter. If already satisfied by the time the
    /// lock is acquired, invokes `on_ready` immediately and returns `None`;
    /// otherwise returns the waiter ID for later cleanup via [`remove_waiter`].
    pub(crate) fn add_waiter(
        &self,
        target_offset: u64,
        numreplicas: usize,
        local: Option<i64>,
        on_ready: ReplWake,
    ) -> Option<u64> {
        let immediate = {
            let replicas = self.replicas.lock();
            let acked = count_acks_locked(&replicas, target_offset);
            if acked >= numreplicas {
                Some(match local {
                    None => Resp::Integer(acked as i64),
                    Some(local) => Resp::Array(vec![Resp::Integer(local), Resp::Integer(acked as i64)]),
                })
            } else {
                let id = self.next_waiter_id.fetch_add(1, Ordering::Relaxed);
                self.waiters.lock().push(ReplWaiter {
                    id,
                    target_offset,
                    numreplicas,
                    local,
                    on_ready,
                });
                return Some(id);
            }
        };
        if let Some(reply) = immediate {
            on_ready(reply);
        }
        None
    }

    /// Remove a pending `WAIT`/`WAITAOF` waiter (on timeout, disconnect, or `CLIENT UNBLOCK`).
    pub(crate) fn remove_waiter(&self, id: u64) {
        let mut waiters = self.waiters.lock();
        if let Some(pos) = waiters.iter().position(|w| w.id == id) {
            waiters.swap_remove(pos);
        }
    }

    // ---- PSYNC & Snapshot capture (Primary side) ---------------------------

    /// Subscribe to monotonic backlog offset updates.
    pub(crate) fn subscribe_offset(&self) -> watch::Receiver<u64> {
        self.offset_tx.subscribe()
    }

    /// Read a chunk of bytes from the backlog starting at `cursor`.
    pub(crate) fn read_backlog_chunk(&self, cursor: u64, max_bytes: usize) -> BacklogRead {
        self.backlog.lock().read_chunk(cursor, max_bytes)
    }

    /// Attempt a partial resync for `PSYNC <req_replid> <req_offset>`.
    /// Returns `Some((master_replid, start_cursor))` if partial resync succeeds.
    pub(crate) fn try_partial_resync(
        &self,
        req_replid: &[u8],
        req_offset: i64,
    ) -> Option<(String, u64)> {
        if req_offset < 1 || req_replid == b"?" {
            return None;
        }
        let role = self.role.lock();
        let id_matches = req_replid == role.master_replid.as_bytes()
            || (req_replid == role.master_replid2.as_bytes()
                && role.second_repl_offset > 0
                && req_offset <= role.second_repl_offset);
        if !id_matches {
            return None;
        }
        let replid = role.master_replid.clone();
        drop(role);

        let backlog = self.backlog.lock();
        let cursor = backlog.can_partial_resync(req_offset)?;
        self.partial_syncs.fetch_add(1, Ordering::Relaxed);
        Some((replid, cursor))
    }

    /// Copy-on-write hook called by `EngineHooks::locked` when a shard is
    /// locked during a `FULLRESYNC` snapshot.
    pub(crate) fn locked(&self, index: usize, shard: &mut Shard) {
        if !self.hot.dumping.load(Ordering::Acquire) {
            return;
        }
        if !self.pending[index].swap(false, Ordering::AcqRel) {
            return;
        }
        let mut chunk = SnapshotChunk::new();
        let mut result = Ok(());
        shard.each_database(|db, shard| {
            if result.is_ok() {
                result = journal::dump_database(shard, db, &mut chunk);
            }
        });
        let item = match result {
            Ok(()) if chunk.is_empty() => return,
            Ok(()) => Ok(chunk),
            Err(error) => Err(error),
        };
        if let Some(dumps) = &*self.dumps.lock() {
            let _ = dumps.send(item);
        }
    }

    /// Capture a consistent lossless RESP snapshot of `engine` for `FULLRESYNC`
    /// or `SYNC`. Returns `(master_replid, snapshot_offset, payload)`.
    pub(crate) fn capture_snapshot(&self, engine: &Engine) -> io::Result<(String, u64, Vec<u8>)> {
        let _one = self.snapshotting.lock();
        let store = engine.store();
        let (sender, receiver) = mpsc::channel::<io::Result<SnapshotChunk>>();

        let (replid, snapshot_offset, libraries) = {
            let mut all = store.lock_all();
            let offset = {
                let mut backlog = self.backlog.lock();
                backlog.activate();
                backlog.stream_db = None;
                let off = backlog.current_offset;
                self.hot.master_offset.store(off, Ordering::Release);
                self.hot.streaming.store(true, Ordering::Release);
                off
            };
            if !store.hooks_active() {
                for shard in all.shards_mut() {
                    shard.set_journaled(true);
                }
                store.set_hooks_active(true);
            }
            *self.dumps.lock() = Some(sender);
            for p in self.pending.iter() {
                p.store(true, Ordering::Relaxed);
            }
            self.hot.dumping.store(true, Ordering::Release);
            let libs = (engine.scripting().libraries())();
            let replid = self.role.lock().master_replid.clone();
            (replid, offset, libs)
        };

        struct StopReplDumping<'a>(&'a Replication);
        impl Drop for StopReplDumping<'_> {
            fn drop(&mut self) {
                self.0.hot.dumping.store(false, Ordering::Release);
                *self.0.dumps.lock() = None;
            }
        }
        let _stop = StopReplDumping(self);

        let mut payload = Vec::new();
        encode_resp_command(&mut payload, &[REPL_SNAPSHOT_MAGIC, REPL_SNAPSHOT_VERSION]);
        for code in libraries {
            encode_resp_command(&mut payload, &[LIBRARY, code.as_ref()]);
        }
        for index in 0..store.shard_count() {
            drop(store.lock_shard(index));
            for chunk in receiver.try_iter() {
                let chunk = chunk?;
                payload.extend_from_slice(chunk.as_bytes());
            }
        }
        self.hot.dumping.store(false, Ordering::Release);
        *self.dumps.lock() = None;
        for chunk in receiver.try_iter() {
            let chunk = chunk?;
            payload.extend_from_slice(chunk.as_bytes());
        }
        self.full_syncs.fetch_add(1, Ordering::Relaxed);
        Ok((replid, snapshot_offset, payload))
    }

    // ---- Role transitions (`REPLICAOF`, promotion, shutdown) ---------------

    /// Configure this server to replicate from `host:port`.
    pub fn set_replicaof(&self, host: String, port: u16) -> &'static str {
        let (generation, cancel_rx) = {
            let mut state = self.role.lock();
            if let Role::Replica(link) = &state.role {
                if link.host == host && link.port == port {
                    return "OK Already connected to specified master";
                }
                let _ = link.cancel.send(true);
            }
            state.generation += 1;
            let gen = state.generation;
            let (cancel_tx, cancel_rx) = watch::channel(false);
            state.role = Role::Replica(ReplicaLink {
                host: host.clone(),
                port,
                link_status: LinkStatus::Down,
                last_io: None,
                link_down_since: Some(Instant::now()),
                repl_offset: 0,
                repl_db: 0,
                has_synced: false,
                cancel: cancel_tx,
            });
            (gen, cancel_rx)
        };
        self.hot.is_replica.store(true, Ordering::Release);
        self.refresh_write_guard();

        let engine = self.engine.lock().as_ref().and_then(Weak::upgrade);
        if let (Some(engine), Ok(handle)) = (engine, tokio::runtime::Handle::try_current()) {
            handle.spawn(run_replica_loop(engine, generation, host, port, cancel_rx));
        }
        "OK"
    }

    /// Promote this server to primary (`REPLICAOF NO ONE`).
    pub fn promote_to_master(&self) {
        let promoted_offset = {
            let mut state = self.role.lock();
            let old = std::mem::replace(&mut state.role, Role::Master);
            match old {
                Role::Master => None,
                Role::Replica(link) => {
                    let _ = link.cancel.send(true);
                    state.generation += 1;
                    if link.has_synced {
                        state.master_replid2 = std::mem::replace(&mut state.master_replid, random_replid());
                        state.second_repl_offset = link.repl_offset as i64 + 1;
                    } else {
                        state.master_replid = random_replid();
                    }
                    Some(link.repl_offset)
                }
            }
        };
        if let Some(off) = promoted_offset {
            let mut backlog = self.backlog.lock();
            backlog.set_offset(off);
            self.hot.master_offset.store(off, Ordering::Release);
            self.offset_tx.send_replace(off);
        }
        self.hot.is_replica.store(false, Ordering::Release);
        self.refresh_write_guard();
    }

    /// Stop any background replica task (called on server shutdown).
    pub fn shutdown(&self) {
        let state = self.role.lock();
        if let Role::Replica(link) = &state.role {
            let _ = link.cancel.send(true);
        }
    }

    /// Evict any downstream replicas and reset the backlog when this node loads
    /// a fresh full-resync snapshot from a primary (e.g. a demoted primary), so
    /// downstream replicas never receive mismatched offsets or stale backlog bytes.
    fn reset_after_full_resync(&self, new_offset: u64) {
        let downstream: Vec<Arc<Mailbox>> = self
            .replicas
            .lock()
            .values()
            .map(|r| Arc::clone(&r.mailbox))
            .collect();
        for mailbox in downstream {
            mailbox.kill();
        }
        {
            let mut backlog = self.backlog.lock();
            backlog.reset_inactive(new_offset);
        }
        self.hot.streaming.store(false, Ordering::Release);
        self.hot.master_offset.store(new_offset, Ordering::Release);
        self.offset_tx.send_replace(new_offset);
    }

    /// Briefly wait for connected online replicas to catch up during graceful
    /// `SHUTDOWN` (unless `SHUTDOWN NOW` was requested).
    pub(crate) fn flush_replicas_for_shutdown(&self) {
        if self.online_replica_count() == 0 {
            return;
        }
        let target = self.master_offset();
        let online = self.online_replica_count();
        if self.count_acks(target) >= online {
            return;
        }
        self.request_acks();
        let deadline = Instant::now() + Duration::from_millis(200);
        while Instant::now() < deadline {
            let current_online = self.online_replica_count();
            if current_online == 0 || self.count_acks(target) >= current_online {
                break;
            }
            std::thread::sleep(Duration::from_millis(5));
        }
    }

    // ---- Command handlers --------------------------------------------------

    /// `REPLICAOF <host> <port>` / `REPLICAOF NO ONE` (and `SLAVEOF` alias).
    pub(crate) fn cmd_replicaof(&self, name: &str, args: &[Bytes]) -> Reply {
        let [host, port] = args else {
            return Err(wrong_arity(name));
        };
        if host.eq_ignore_ascii_case(b"NO") && port.eq_ignore_ascii_case(b"ONE") {
            self.promote_to_master();
            return Ok(Resp::ok());
        }
        let port = parse_i64(port)
            .and_then(|p| u16::try_from(p).ok())
            .ok_or_else(|| Resp::error(NOT_INTEGER))?;
        let host = String::from_utf8_lossy(host).into_owned();
        let status = self.set_replicaof(host, port);
        Ok(Resp::simple(status))
    }

    /// `REPLCONF <option> <value> ...` for a normal client (pre-PSYNC) or
    /// standalone invocation.
    pub(crate) fn cmd_replconf(&self, meta: Option<&mut ReplicaMeta>, args: &[Bytes]) -> Reply {
        if args.is_empty() {
            return Ok(Resp::ok());
        }
        if !args.len().is_multiple_of(2) {
            return Err(Resp::error(SYNTAX));
        }
        let mut meta = meta;
        for pair in args.chunks_exact(2) {
            let opt = &pair[0];
            let val = &pair[1];
            if opt.eq_ignore_ascii_case(b"listening-port") {
                let port = parse_i64(val)
                    .and_then(|p| u16::try_from(p).ok())
                    .ok_or_else(|| Resp::error(NOT_INTEGER))?;
                if let Some(m) = meta.as_deref_mut() {
                    m.listening_port = port;
                }
            } else if opt.eq_ignore_ascii_case(b"ip-address") {
                if let Some(m) = meta.as_deref_mut() {
                    m.ip_address = Some(String::from_utf8_lossy(val).into_owned());
                }
            } else if opt.eq_ignore_ascii_case(b"capa") {
                if let Some(m) = meta.as_deref_mut() {
                    m.capabilities.push(String::from_utf8_lossy(val).into_owned());
                }
            } else if opt.eq_ignore_ascii_case(b"ack") {
                // Validate integer offset; no-op outside an active replica stream.
                let _ = parse_i64(val)
                    .and_then(|o| u64::try_from(o).ok())
                    .ok_or_else(|| Resp::error(NOT_INTEGER))?;
            } else if opt.eq_ignore_ascii_case(b"getack") {
                let offset = self.current_replica_or_master_offset();
                return Ok(Resp::Array(vec![
                    Resp::bulk("REPLCONF"),
                    Resp::bulk("ACK"),
                    Resp::bulk(offset.to_string()),
                ]));
            } else {
                return Err(Resp::error(format!(
                    "ERR Unrecognized REPLCONF option: {}",
                    String::from_utf8_lossy(opt)
                )));
            }
        }
        Ok(Resp::ok())
    }

    fn current_replica_or_master_offset(&self) -> u64 {
        let state = self.role.lock();
        match &state.role {
            Role::Master => self.master_offset(),
            Role::Replica(link) => link.repl_offset,
        }
    }

    // ---- INFO replication & ROLE -------------------------------------------

    /// Render the `# Replication` section of `INFO`.
    pub(crate) fn format_info(&self, out: &mut String) {
        macro_rules! line {
            ($($arg:tt)*) => {{ let _ = write!(out, $($arg)*); out.push_str("\r\n"); }};
        }

        let (
            is_replica,
            master_host,
            master_port,
            link_status,
            last_io_secs,
            link_down_secs,
            slave_offset,
            master_replid,
            master_replid2,
            second_repl_offset,
        ) = {
            let state = self.role.lock();
            match &state.role {
                Role::Master => (
                    false,
                    String::new(),
                    0u16,
                    LinkStatus::Down,
                    -1i64,
                    None,
                    0u64,
                    state.master_replid.clone(),
                    state.master_replid2.clone(),
                    state.second_repl_offset,
                ),
                Role::Replica(link) => (
                    true,
                    link.host.clone(),
                    link.port,
                    link.link_status,
                    link.last_io.map_or(-1, |t| t.elapsed().as_secs() as i64),
                    if link.link_status != LinkStatus::Up {
                        link.link_down_since.map(|t| t.elapsed().as_secs())
                    } else {
                        None
                    },
                    link.repl_offset,
                    state.master_replid.clone(),
                    state.master_replid2.clone(),
                    state.second_repl_offset,
                ),
            }
        };

        let replicas: Vec<ConnectedReplica> = self.replicas.lock().values().cloned().collect();
        let (backlog_active, backlog_size, backlog_first, backlog_histlen, master_offset) = {
            let b = self.backlog.lock();
            (
                b.active,
                self.repl_backlog_size(),
                b.first_byte_offset(),
                b.histlen as u64,
                b.current_offset,
            )
        };

        line!("# Replication");
        if is_replica {
            line!("role:slave");
            line!("master_host:{master_host}");
            line!("master_port:{master_port}");
            line!("master_link_status:{}", link_status.info_str());
            line!("master_last_io_seconds_ago:{last_io_secs}");
            line!(
                "master_sync_in_progress:{}",
                u8::from(link_status == LinkStatus::Sync)
            );
            line!("slave_read_repl_offset:{slave_offset}");
            line!("slave_repl_offset:{slave_offset}");
            line!("slave_priority:100");
            line!("slave_read_only:{}", u8::from(self.replica_read_only()));
            line!("replica_announced:1");
            if let Some(down_secs) = link_down_secs {
                line!("master_link_down_since_seconds:{down_secs}");
            }
        } else {
            line!("role:master");
        }
        line!("connected_slaves:{}", replicas.len());
        for (i, r) in replicas.iter().enumerate() {
            line!(
                "slave{i}:ip={},port={},state={},offset={},lag={}",
                r.ip,
                r.port,
                r.state.as_str(),
                r.ack_offset.unwrap_or(0),
                r.last_ack.elapsed().as_secs()
            );
        }
        line!("master_failover_state:no-failover");
        line!("master_replid:{master_replid}");
        line!("master_replid2:{master_replid2}");
        line!("master_repl_offset:{master_offset}");
        line!("second_repl_offset:{second_repl_offset}");
        line!("repl_backlog_active:{}", u8::from(backlog_active));
        line!("repl_backlog_size:{backlog_size}");
        line!("repl_backlog_first_byte_offset:{backlog_first}");
        line!("repl_backlog_histlen:{backlog_histlen}");
    }

    /// Build the reply to `ROLE`.
    pub(crate) fn role_reply(&self) -> Resp {
        let state = self.role.lock();
        match &state.role {
            Role::Master => {
                drop(state);
                let offset = self.master_offset() as i64;
                let replicas: Vec<Resp> = self
                    .replicas
                    .lock()
                    .values()
                    .map(|r| {
                        Resp::Array(vec![
                            Resp::bulk(r.ip.clone()),
                            Resp::bulk(r.port.to_string()),
                            Resp::bulk(r.ack_offset.unwrap_or(0).to_string()),
                        ])
                    })
                    .collect();
                Resp::Array(vec![
                    Resp::bulk("master"),
                    Resp::Integer(offset),
                    Resp::Array(replicas),
                ])
            }
            Role::Replica(link) => Resp::Array(vec![
                Resp::bulk("slave"),
                Resp::bulk(link.host.clone()),
                Resp::Integer(i64::from(link.port)),
                Resp::bulk(link.link_status.role_str()),
                Resp::Integer(link.repl_offset as i64),
            ]),
        }
    }

    // ---- Internal replica link state updates -------------------------------

    fn update_link<F>(&self, generation: u64, f: F) -> bool
    where
        F: FnOnce(&mut RoleState, &mut ReplicaLink),
    {
        let mut state = self.role.lock();
        if state.generation != generation {
            return false;
        }
        // Temporarily swap role to pass both `&mut RoleState` and `&mut ReplicaLink`.
        let mut role = std::mem::replace(&mut state.role, Role::Master);
        let ok = if let Role::Replica(link) = &mut role {
            f(&mut state, link);
            true
        } else {
            false
        };
        state.role = role;
        ok
    }

    fn replica_sync_cursor(&self, generation: u64) -> Option<(String, i64, u32)> {
        let state = self.role.lock();
        if state.generation != generation {
            return None;
        }
        match &state.role {
            Role::Replica(link) => {
                if link.has_synced {
                    Some((state.master_replid.clone(), link.repl_offset as i64 + 1, link.repl_db))
                } else {
                    Some(("?".to_string(), -1, 0))
                }
            }
            Role::Master => None,
        }
    }
}

fn count_acks_locked(replicas: &BTreeMap<u64, ConnectedReplica>, target_offset: u64) -> usize {
    replicas
        .values()
        .filter(|r| {
            r.state == ReplicaState::Online
                && r.ack_offset.is_some_and(|off| off >= target_offset)
        })
        .count()
}

// ---------------------------------------------------------------------------
// Replica background replication loop
// ---------------------------------------------------------------------------

async fn run_replica_loop(
    engine: Arc<Engine>,
    generation: u64,
    host: String,
    port: u16,
    mut cancel: watch::Receiver<bool>,
) {
    let mut backoff = RECONNECT_INITIAL;
    loop {
        if *cancel.borrow() || engine.lifecycle().stopping() {
            return;
        }
        if !engine.replication().update_link(generation, |_, link| {
            link.link_status = LinkStatus::Connecting;
        }) {
            return;
        }

        let res = match engine.replication().tls_connector() {
            None => connect_and_sync_tcp(&engine, generation, &host, port, &mut cancel).await,
            Some(connector) => {
                connect_and_sync_tls(&engine, generation, &host, port, connector, &mut cancel).await
            }
        };

        let synced = match res {
            Ok(was_up) => was_up,
            Err(err) => {
                tracing::debug!(%host, port, %err, "replica link error");
                false
            }
        };

        if synced {
            backoff = RECONNECT_INITIAL;
        }

        if !engine.replication().update_link(generation, |_, link| {
            link.link_status = LinkStatus::Down;
            if link.link_down_since.is_none() {
                link.link_down_since = Some(Instant::now());
            }
        }) {
            return;
        }

        if *cancel.borrow() || engine.lifecycle().stopping() {
            return;
        }

        tokio::select! {
            biased;
            _ = cancel.changed() => return,
            () = engine.lifecycle().stop_requested() => return,
            () = tokio::time::sleep(backoff) => {}
        }
        backoff = (backoff * 2).min(RECONNECT_MAX);
    }
}

async fn connect_and_sync_tcp(
    engine: &Arc<Engine>,
    generation: u64,
    host: &str,
    port: u16,
    cancel: &mut watch::Receiver<bool>,
) -> io::Result<bool> {
    let stream = tokio::select! {
        biased;
        _ = cancel.changed() => return Ok(false),
        () = engine.lifecycle().stop_requested() => return Ok(false),
        res = TcpStream::connect((host, port)) => res?,
    };
    let _ = stream.set_nodelay(true);
    sync_stream(stream, engine, generation, cancel).await
}

async fn connect_and_sync_tls(
    engine: &Arc<Engine>,
    generation: u64,
    host: &str,
    port: u16,
    connector: TlsConnector,
    cancel: &mut watch::Receiver<bool>,
) -> io::Result<bool> {
    let tcp = tokio::select! {
        biased;
        _ = cancel.changed() => return Ok(false),
        () = engine.lifecycle().stop_requested() => return Ok(false),
        res = TcpStream::connect((host, port)) => res?,
    };
    let _ = tcp.set_nodelay(true);
    let server_name = match host.parse::<IpAddr>() {
        Ok(ip) => ServerName::IpAddress(ip.into()),
        Err(_) => ServerName::try_from(host.to_string())
            .map_err(|e| io::Error::new(io::ErrorKind::InvalidInput, e.to_string()))?,
    };
    let tls = tokio::select! {
        biased;
        _ = cancel.changed() => return Ok(false),
        () = engine.lifecycle().stop_requested() => return Ok(false),
        res = connector.connect(server_name, tcp) => res?,
    };
    sync_stream(tls, engine, generation, cancel).await
}

async fn sync_stream<S: AsyncRead + AsyncWrite + Unpin>(
    mut stream: S,
    engine: &Arc<Engine>,
    generation: u64,
    cancel: &mut watch::Receiver<bool>,
) -> io::Result<bool> {
    let repl = engine.replication();
    if !repl.update_link(generation, |_, link| {
        link.link_status = LinkStatus::Handshake;
    }) {
        return Ok(false);
    }

    let mut input = BytesMut::with_capacity(64 * 1024);

    // 1. AUTH if masterauth is set.
    let auth = repl.masterauth();
    if !auth.is_empty() {
        write_command(&mut stream, &[b"AUTH".as_slice(), auth.as_bytes()]).await?;
        let reply = read_resp_reply(&mut stream, &mut input, engine, cancel).await?;
        match reply {
            Some(Resp::Simple(s)) if s.eq_ignore_ascii_case(b"OK") => {}
            Some(Resp::Error(e)) => {
                return Err(io::Error::new(
                    io::ErrorKind::PermissionDenied,
                    format!("primary AUTH failed: {}", String::from_utf8_lossy(&e)),
                ));
            }
            None => return Ok(false),
            other => {
                return Err(io::Error::new(
                    io::ErrorKind::InvalidData,
                    format!("unexpected AUTH reply: {other:?}"),
                ));
            }
        }
    }

    // 2. PING.
    write_command(&mut stream, &[b"PING".as_slice()]).await?;
    match read_resp_reply(&mut stream, &mut input, engine, cancel).await? {
        Some(Resp::Simple(s)) if s.eq_ignore_ascii_case(b"PONG") => {}
        Some(Resp::Error(e)) => {
            return Err(io::Error::other(format!(
                "primary PING failed: {}",
                String::from_utf8_lossy(&e)
            )));
        }
        None => return Ok(false),
        other => {
            return Err(io::Error::new(
                io::ErrorKind::InvalidData,
                format!("unexpected PING reply: {other:?}"),
            ));
        }
    }

    // 3. REPLCONF listening-port <port>.
    let listen_port = engine.stats().listening().map_or(0, |a| a.port()).to_string();
    write_command(
        &mut stream,
        &[b"REPLCONF".as_slice(), b"listening-port", listen_port.as_bytes()],
    )
    .await?;
    match read_resp_reply(&mut stream, &mut input, engine, cancel).await? {
        Some(Resp::Simple(_)) => {}
        None => return Ok(false),
        other => {
            return Err(io::Error::other(format!(
                "REPLCONF listening-port failed: {other:?}"
            )));
        }
    }

    // 4. REPLCONF capa psync2.
    write_command(&mut stream, &[b"REPLCONF".as_slice(), b"capa", b"psync2"]).await?;
    match read_resp_reply(&mut stream, &mut input, engine, cancel).await? {
        Some(Resp::Simple(_)) => {}
        None => return Ok(false),
        other => {
            return Err(io::Error::other(format!(
                "REPLCONF capa psync2 failed: {other:?}"
            )));
        }
    }

    // 5. PSYNC <replid> <offset>.
    let Some((req_id, req_offset, mut repl_db)) = repl.replica_sync_cursor(generation) else {
        return Ok(false);
    };
    if !repl.update_link(generation, |_, link| {
        link.link_status = LinkStatus::Sync;
    }) {
        return Ok(false);
    }
    let off_str = req_offset.to_string();
    write_command(
        &mut stream,
        &[b"PSYNC".as_slice(), req_id.as_bytes(), off_str.as_bytes()],
    )
    .await?;

    let psync_reply = match read_resp_reply(&mut stream, &mut input, engine, cancel).await? {
        Some(r) => r,
        None => return Ok(false),
    };

    let mut repl_offset: u64 = match psync_reply {
        Resp::Simple(line) => {
            let text = std::str::from_utf8(&line)
                .map_err(|_| io::Error::new(io::ErrorKind::InvalidData, "invalid PSYNC reply"))?;
            let mut parts = text.split_ascii_whitespace();
            match parts.next() {
                Some("FULLRESYNC") => {
                    let id = parts.next().ok_or_else(|| {
                        io::Error::new(io::ErrorKind::InvalidData, "missing replid in FULLRESYNC")
                    })?;
                    let off: u64 = parts
                        .next()
                        .and_then(|s| s.parse().ok())
                        .ok_or_else(|| {
                            io::Error::new(io::ErrorKind::InvalidData, "bad offset in FULLRESYNC")
                        })?;
                    let payload = read_snapshot_bulk(&mut stream, &mut input, engine, cancel).await?;
                    let Some(payload) = payload else {
                        return Ok(false);
                    };
                    // Apply snapshot atomically off async worker threads.
                    let eng = Arc::clone(engine);
                    tokio::task::spawn_blocking(move || apply_snapshot(&eng, &payload))
                        .await
                        .map_err(io::Error::other)??;
                    repl.reset_after_full_resync(off);
                    repl_db = 0;
                    if !repl.update_link(generation, |state, link| {
                        state.master_replid = id.to_string();
                        link.repl_offset = off;
                        link.repl_db = 0;
                        link.has_synced = true;
                        link.link_status = LinkStatus::Up;
                        link.last_io = Some(Instant::now());
                        link.link_down_since = None;
                    }) {
                        return Ok(false);
                    }
                    off
                }
                Some("CONTINUE") => {
                    let new_id = parts.next().map(str::to_string);
                    let current_off = (req_offset - 1).max(0) as u64;
                    if !repl.update_link(generation, |state, link| {
                        if let Some(id) = new_id {
                            state.master_replid = id;
                        }
                        link.link_status = LinkStatus::Up;
                        link.last_io = Some(Instant::now());
                        link.link_down_since = None;
                    }) {
                        return Ok(false);
                    }
                    current_off
                }
                _ => {
                    return Err(io::Error::new(
                        io::ErrorKind::InvalidData,
                        format!("unexpected PSYNC reply: {text}"),
                    ));
                }
            }
        }
        Resp::Error(e) => {
            return Err(io::Error::other(format!(
                "primary PSYNC failed: {}",
                String::from_utf8_lossy(&e)
            )));
        }
        other => {
            return Err(io::Error::new(
                io::ErrorKind::InvalidData,
                format!("unexpected PSYNC reply: {other:?}"),
            ));
        }
    };

    // Immediately ACK the synced offset so primary marks us caught up right away.
    send_ack(&mut stream, repl_offset).await?;

    // 6. Live command streaming loop.
    let mut parser = CommandParser::new();
    let mut in_multi: Option<Vec<Vec<Bytes>>> = None;
    let mut pending_multi_bytes: u64 = 0;
    let mut ack_tick = tokio::time::interval(REPLICA_ACK_INTERVAL);
    ack_tick.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
    // Consume the immediate first tick since we just sent an ACK above.
    ack_tick.tick().await;

    loop {
        // Process all complete commands buffered in `input`.
        let mut need_ack = false;
        loop {
            let before = input.len();
            match parser.next(&mut input) {
                Ok(Some(args)) => {
                    let consumed = (before - input.len()) as u64;
                    if args.is_empty() {
                        if in_multi.is_some() {
                            pending_multi_bytes += consumed;
                        } else {
                            repl_offset += consumed;
                        }
                        continue;
                    }
                    let name = &args[0];

                    // Transaction buffering so MULTI..EXEC applies atomically on the replica.
                    if let Some(queue) = in_multi.as_mut() {
                        if name.eq_ignore_ascii_case(b"EXEC") {
                            let queue = in_multi.take().unwrap();
                            let total_bytes = pending_multi_bytes + consumed;
                            pending_multi_bytes = 0;
                            let mut watches = Vec::new();
                            let _ = engine.exec_with(
                                &queue,
                                &mut watches,
                                repl_db,
                                |cmd| {
                                    if let [n, db_arg] = cmd {
                                        if n.eq_ignore_ascii_case(b"SELECT") {
                                            if let Ok(db) = crate::commands::keyspace::database_index(db_arg) {
                                                repl_db = db;
                                                return crate::transaction::Turn::Answered(Resp::ok());
                                            }
                                        }
                                    }
                                    crate::transaction::Turn::Run(repl_db)
                                },
                                REPLAY_NOW,
                            );
                            repl_offset += total_bytes;
                        } else {
                            queue.push(args.iter().map(|a| crate::commands::owned(a)).collect());
                            pending_multi_bytes += consumed;
                        }
                        continue;
                    }

                    if name.eq_ignore_ascii_case(b"MULTI") && args.len() == 1 {
                        in_multi = Some(Vec::new());
                        pending_multi_bytes = consumed;
                        continue;
                    }

                    if name.eq_ignore_ascii_case(b"REPLCONF")
                        && args.len() >= 2
                        && args[1].eq_ignore_ascii_case(b"GETACK")
                    {
                        repl_offset += consumed;
                        need_ack = true;
                        continue;
                    }

                    if name.eq_ignore_ascii_case(b"PING") {
                        repl_offset += consumed;
                        continue;
                    }

                    if name.eq_ignore_ascii_case(b"SELECT") && args.len() == 2 {
                        if let Ok(db) = crate::commands::keyspace::database_index(&args[1]) {
                            repl_db = db;
                        }
                        repl_offset += consumed;
                        continue;
                    }

                    apply_replicated_command(engine, repl_db, args);
                    repl_offset += consumed;
                }
                Ok(None) | Err(ParseError::Incomplete) => break,
                Err(ParseError::Invalid(reason)) => {
                    return Err(io::Error::new(
                        io::ErrorKind::InvalidData,
                        format!("invalid command on replication stream: {reason}"),
                    ));
                }
            }
        }

        if !repl.update_link(generation, |_, link| {
            link.repl_offset = repl_offset;
            link.repl_db = repl_db;
            link.last_io = Some(Instant::now());
        }) {
            return Ok(true);
        }

        if need_ack {
            send_ack(&mut stream, repl_offset).await?;
        }

        if input.capacity() - input.len() < 4096 {
            input.reserve(16 * 1024);
        }

        tokio::select! {
            biased;
            _ = cancel.changed() => return Ok(true),
            () = engine.lifecycle().stop_requested() => return Ok(true),
            _ = ack_tick.tick() => {
                send_ack(&mut stream, repl_offset).await?;
            }
            read = stream.read_buf(&mut input) => {
                let n = read?;
                if n == 0 {
                    return Ok(true);
                }
            }
        }
    }
}

/// Apply one replicated command on a replica at `REPLAY_NOW = 0`.
fn apply_replicated_command(engine: &Engine, db: u32, args: &[Bytes]) {
    if args.first().is_some_and(|n| n.eq_ignore_ascii_case(b"FUNCTION")) {
        let _ = engine.replay_function(args);
        return;
    }
    if let [name, key, at] = args {
        if name.eq_ignore_ascii_case(b"PEXPIREAT") {
            if let Some(at) = std::str::from_utf8(at).ok().and_then(|s| s.parse::<u64>().ok()) {
                engine.database(db).lock(key).set_expiry(key, Some(at), REPLAY_NOW);
                return;
            }
        }
    }
    let _ = engine.execute_in(db, args, REPLAY_NOW);
}

/// Apply a lossless Cachyon snapshot payload atomically onto `engine`,
/// flushing all stale keys and libraries first.
pub(crate) fn apply_snapshot(engine: &Engine, payload: &[u8]) -> io::Result<()> {
    let mut buf = BytesMut::from(payload);
    let mut parser = CommandParser::new();

    // Expect leading header record: `CACHYON-SNAPSHOT 1`.
    let header = parser
        .next(&mut buf)
        .map_err(|e| io::Error::new(io::ErrorKind::InvalidData, e.to_string()))?
        .ok_or_else(|| io::Error::new(io::ErrorKind::InvalidData, "empty replication snapshot"))?;
    if header.len() != 2
        || header[0].as_ref() != REPL_SNAPSHOT_MAGIC
        || header[1].as_ref() != REPL_SNAPSHOT_VERSION
    {
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            "invalid replication snapshot header",
        ));
    }

    let mut store_records: Vec<Vec<Bytes>> = Vec::new();
    let mut library_records: Vec<Bytes> = Vec::new();

    while !buf.is_empty() {
        let Some(raw) = parser
            .next(&mut buf)
            .map_err(|e| io::Error::new(io::ErrorKind::InvalidData, e.to_string()))?
        else {
            return Err(io::Error::new(
                io::ErrorKind::InvalidData,
                "truncated replication snapshot",
            ));
        };
        if raw.is_empty() {
            continue;
        }
        let record = if raw[0].as_ref() == REPL_SNAPSHOT_ESCAPE {
            &raw[1..]
        } else {
            raw
        };
        if let [kind, code] = record {
            if kind.as_ref() == LIBRARY {
                library_records.push(crate::commands::owned(code));
                continue;
            }
        }
        store_records.push(record.iter().map(|b| crate::commands::owned(b)).collect());
    }

    // Flush and load every shard under one full-store hold so concurrent
    // readers never see a half-loaded state.
    {
        let store = engine.store();
        let all_shards: Vec<usize> = (0..store.shard_count()).collect();
        let mut hold = store.hold(all_shards);
        hold.each(|_, shard| shard.clear_all());
        for record in &store_records {
            journal::load_record(engine, record)?;
        }
        // Discard change/expiry flags accumulated during snapshot load.
        hold.each(|_, shard| {
            shard.take_changed();
            shard.take_expired();
            shard.take_expired_fields();
        });
    }

    // Flush existing Lua function libraries and restore those from the snapshot.
    let _ = engine.execute_at(
        &[Bytes::from_static(b"FUNCTION"), Bytes::from_static(b"FLUSH")],
        REPLAY_NOW,
    );
    for code in &library_records {
        engine.restore_library(code).map_err(|e| {
            io::Error::new(
                io::ErrorKind::InvalidData,
                format!("cannot restore function library from snapshot: {e:?}"),
            )
        })?;
    }

    // If the replica has local persistence enabled, compact a fresh snapshot so
    // on-disk state matches the newly synced dataset.
    if let Some(j) = engine.journal() {
        let _ = j.snapshot(engine.store());
    }

    Ok(())
}

async fn write_command<S: AsyncWrite + Unpin>(stream: &mut S, args: &[&[u8]]) -> io::Result<()> {
    let mut buf = Vec::with_capacity(64);
    encode_resp_command(&mut buf, args);
    stream.write_all(&buf).await?;
    stream.flush().await
}

async fn send_ack<S: AsyncWrite + Unpin>(stream: &mut S, offset: u64) -> io::Result<()> {
    let off = offset.to_string();
    write_command(stream, &[b"REPLCONF", b"ACK", off.as_bytes()]).await
}

async fn read_resp_reply<S: AsyncRead + Unpin>(
    stream: &mut S,
    input: &mut BytesMut,
    engine: &Engine,
    cancel: &mut watch::Receiver<bool>,
) -> io::Result<Option<Resp>> {
    loop {
        match resp::parse(input) {
            Ok((val, used)) => {
                input.advance(used);
                return Ok(Some(val));
            }
            Err(ParseError::Incomplete) => {
                if input.capacity() - input.len() < 4096 {
                    input.reserve(16 * 1024);
                }
                let n = tokio::select! {
                    biased;
                    _ = cancel.changed() => return Ok(None),
                    () = engine.lifecycle().stop_requested() => return Ok(None),
                    res = stream.read_buf(input) => res?,
                };
                if n == 0 {
                    return Err(io::Error::new(
                        io::ErrorKind::UnexpectedEof,
                        "primary closed connection during handshake",
                    ));
                }
            }
            Err(ParseError::Invalid(reason)) => {
                return Err(io::Error::new(io::ErrorKind::InvalidData, reason));
            }
        }
    }
}

/// Read Redis's `$<len>\r\n<raw payload>` bulk payload (with NO trailing CRLF),
/// ignoring any leading `\n` keepalive bytes before `$`.
async fn read_snapshot_bulk<S: AsyncRead + Unpin>(
    stream: &mut S,
    input: &mut BytesMut,
    engine: &Engine,
    cancel: &mut watch::Receiver<bool>,
) -> io::Result<Option<Vec<u8>>> {
    // 1. Read `$<len>\r\n`.
    let len: usize = loop {
        while input.first() == Some(&b'\n') {
            input.advance(1);
        }
        if let Some(pos) = input.windows(2).position(|w| w == b"\r\n") {
            let line = &input[..pos];
            if line.first() != Some(&b'$') {
                return Err(io::Error::new(
                    io::ErrorKind::InvalidData,
                    format!(
                        "expected bulk length header after FULLRESYNC, got {:?}",
                        String::from_utf8_lossy(line)
                    ),
                ));
            }
            let len_str = std::str::from_utf8(&line[1..])
                .map_err(|_| io::Error::new(io::ErrorKind::InvalidData, "invalid bulk length"))?;
            let len: usize = len_str
                .parse()
                .map_err(|_| io::Error::new(io::ErrorKind::InvalidData, "invalid bulk length"))?;
            input.advance(pos + 2);
            break len;
        }
        if input.len() > 64 {
            return Err(io::Error::new(
                io::ErrorKind::InvalidData,
                "snapshot bulk header too long",
            ));
        }
        let n = tokio::select! {
            biased;
            _ = cancel.changed() => return Ok(None),
            () = engine.lifecycle().stop_requested() => return Ok(None),
            res = stream.read_buf(input) => res?,
        };
        if n == 0 {
            return Err(io::Error::new(
                io::ErrorKind::UnexpectedEof,
                "EOF while reading snapshot header",
            ));
        }
    };

    // 2. Read exact `len` bytes without discarding trailing live commands in `input`.
    if input.len() >= len {
        return Ok(Some(input.split_to(len).to_vec()));
    }
    let mut payload = vec![0u8; len];
    let have = input.len();
    payload[..have].copy_from_slice(&input.split_to(have));
    let mut pos = have;
    while pos < len {
        let n = tokio::select! {
            biased;
            _ = cancel.changed() => return Ok(None),
            () = engine.lifecycle().stop_requested() => return Ok(None),
            res = stream.read(&mut payload[pos..]) => res?,
        };
        if n == 0 {
            return Err(io::Error::new(
                io::ErrorKind::UnexpectedEof,
                "EOF while reading snapshot payload",
            ));
        }
        pos += n;
    }
    Ok(Some(payload))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn backlog_ring_buffer_write_wrap_evict_and_resize() {
        let mut b = Backlog::new(10);
        assert!(!b.active);
        assert_eq!(b.first_byte_offset(), 0);
        assert_eq!(b.can_partial_resync(1), None);

        b.activate();
        assert_eq!(b.first_byte_offset(), 1);
        assert_eq!(b.can_partial_resync(1), Some(0));
        assert_eq!(b.can_partial_resync(2), None);

        // Write 6 bytes: [0..6) = "abcdef"
        assert_eq!(b.write(b"abcdef"), 6);
        assert_eq!(b.first_byte_offset(), 1);
        assert_eq!(b.histlen, 6);
        assert_eq!(b.can_partial_resync(1), Some(0));
        assert_eq!(b.can_partial_resync(7), Some(6));
        assert_eq!(b.can_partial_resync(8), None);
        assert_eq!(b.read_chunk(0, 100), BacklogRead::Data(Bytes::from_static(b"abcdef"), 6));
        assert_eq!(b.read_chunk(2, 3), BacklogRead::Data(Bytes::from_static(b"cde"), 5));
        assert_eq!(b.read_chunk(6, 10), BacklogRead::UpToDate);

        // Wrap around: write 7 more bytes "ghijklm" -> total 13, last 10 kept: "defghijklm" (offsets 3..13).
        assert_eq!(b.write(b"ghijklm"), 13);
        assert_eq!(b.first_byte_offset(), 4);
        assert_eq!(b.histlen, 10);
        assert_eq!(b.can_partial_resync(3), None);
        assert_eq!(b.can_partial_resync(4), Some(3));
        assert_eq!(b.can_partial_resync(14), Some(13));
        assert_eq!(b.read_chunk(2, 10), BacklogRead::Evicted);
        assert_eq!(b.read_chunk(3, 100), BacklogRead::Data(Bytes::from_static(b"defghijklm"), 13));
        assert_eq!(b.read_chunk(5, 4), BacklogRead::Data(Bytes::from_static(b"fghi"), 9));

        // Resize smaller (5 bytes) preserves trailing "ijklm" (offsets 8..13).
        b.resize(5);
        assert_eq!(b.first_byte_offset(), 9);
        assert_eq!(b.histlen, 5);
        assert_eq!(b.read_chunk(7, 10), BacklogRead::Evicted);
        assert_eq!(b.read_chunk(8, 10), BacklogRead::Data(Bytes::from_static(b"ijklm"), 13));

        // Resize larger (20 bytes) preserves existing 5 bytes.
        b.resize(20);
        assert_eq!(b.first_byte_offset(), 9);
        assert_eq!(b.histlen, 5);
        assert_eq!(b.read_chunk(8, 10), BacklogRead::Data(Bytes::from_static(b"ijklm"), 13));

        // Single write larger than capacity keeps trailing `capacity` bytes.
        let big: Vec<u8> = (b'A'..=b'Z').collect(); // 26 bytes
        assert_eq!(b.write(&big), 39);
        assert_eq!(b.histlen, 20);
        assert_eq!(b.first_byte_offset(), 20);
        assert_eq!(
            b.read_chunk(19, 100),
            BacklogRead::Data(Bytes::copy_from_slice(&big[6..]), 39)
        );
    }

    #[test]
    fn promotion_shifts_replid_and_second_offset() {
        let repl = Replication::new(4);
        let initial_id = repl.role.lock().master_replid.clone();
        assert_eq!(initial_id.len(), 40);
        assert!(!repl.is_replica());

        // Simulate being a synced replica.
        repl.set_replicaof("127.0.0.1".into(), 6379);
        assert!(repl.is_replica());
        assert!(repl.write_guard_active());
        let gen = repl.role.lock().generation;
        let primary_id = random_replid();
        repl.update_link(gen, |state, link| {
            state.master_replid = primary_id.clone();
            link.repl_offset = 420;
            link.has_synced = true;
            link.link_status = LinkStatus::Up;
        });

        // Promote to master.
        repl.promote_to_master();
        assert!(!repl.is_replica());
        assert!(!repl.write_guard_active());
        let state = repl.role.lock();
        assert_eq!(state.master_replid2, primary_id);
        assert_eq!(state.second_repl_offset, 421);
        assert_ne!(state.master_replid, primary_id);
        assert_eq!(state.master_replid.len(), 40);
        assert_eq!(repl.master_offset(), 420);
    }
}
