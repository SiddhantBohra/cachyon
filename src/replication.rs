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
//! Once a Cachyon replica connects (`REPLCONF capa cachyon-snap1` + `PSYNC` / `SYNC`):
//!
//! 1. **Streaming sliced COW snapshot (`+FULLRESYNC`)**: acquires the shared
//!    `Store::lock_snapshot_cow` epoch lock (serializing with background disk
//!    compaction `Journal::snapshot`), `master_apply_lock`, and `Store::lock_all`
//!    briefly to activate the replication backlog, attach a bounded per-replica
//!    catchup buffer at the exact cut offset `snapshot_offset`, reset the stream
//!    DB marker, enable shard change hooks, and arm per-shard copy-on-write
//!    overlays (`Shard::begin_snapshot_cow`). Each shard is then captured
//!    losslessly in bounded slices (~256 entries / 64 KiB per shard-lock hold via
//!    [`crate::journal::capture_shard_cow_slices`]) and streamed chunk-by-chunk
//!    over `$CACHYON-STREAM`, keeping shard lock holds to tens of microseconds
//!    and avoiding 2x snapshot buffering.
//! 2. **Live streaming & backlog ring buffer**: on a primary, mutations
//!    extracted in `Hooks::unlocking` and `Running::commit` (plus `PUBLISH` /
//!    `SPUBLISH`) are encoded as standard RESP2 command arrays (with
//!    `SELECT <db>` emitted whenever the database changes, and transactions /
//!    scripts wrapped in `MULTI`/`EXEC`), appended to the in-memory ring
//!    buffer (and any active per-replica sync catchup buffers), and broadcast
//!    to connected replicas via a wait-free `tokio::sync::watch` offset signal.
//!    On a replica, upstream bytes from the master link are copied verbatim
//!    into the replica's backlog so `master_repl_offset == slave_repl_offset`
//!    at all times, enabling seamless chained replication (`A -> B -> C`),
//!    promotion without offset jumps, and PSYNC2 sibling failover.
//! 3. **Partial resync (`+CONTINUE`)**: when a replica reconnects (or switches
//!    to a newly promoted sibling) with a matching `master_replid` (or
//!    `master_replid2` at `<= second_repl_offset`) and its requested offset
//!    still lies within the backlog ring buffer, the primary streams only the
//!    missed bytes without re-snapshotting.
//! 4. **Replica lifecycle**: `REPLICAOF <host> <port>` spawns a background task
//!    that connects (plaintext TCP or TLS), authenticates with `masterauth`,
//!    performs the `PING` / `REPLCONF` (including `capa cachyon-snap1`) /
//!    `PSYNC` handshake, validates snapshot framing (detecting incompatible
//!    Redis RDB / `$EOF:` streams at `error` level with 60 s backoff), applies
//!    snapshots atomically under a generation-checked full-store hold, streams
//!    live commands at `REPLAY_NOW` bypassing `maxmemory` and awaiting local
//!    WAL durability once per batch, replies to `REPLCONF GETACK *`, sends
//!    periodic 1 s ACKs, enforces `repl-timeout`, and reconnects with backoff.

use crate::commands::command;
use crate::engine::{parse_i64, wrong_arity, Engine, Reply, NOT_INTEGER, SYNTAX};
use crate::journal::{self, LIBRARY, REPLAY_NOW};
use crate::persist::{SnapshotChunk, Ticket};
use crate::pubsub::{Hub, Kind as PubSubKind, Mailbox};
use crate::resp::{self, CommandParser, ParseError, Resp};
use crate::store::ReplicaFlag;
use crate::transaction::ReplTxEntry;
use bytes::{Buf, Bytes, BytesMut};
use parking_lot::{Condvar, Mutex};
use rustls_pki_types::ServerName;
use std::cell::Cell;
use std::collections::{BTreeMap, HashMap, VecDeque};
use std::fmt::Write as _;
use std::io::{self, Write as _};
use std::net::IpAddr;
use std::sync::atomic::{AtomicBool, AtomicU32, AtomicU64, AtomicU8, AtomicUsize, Ordering};
use std::sync::{Arc, Weak};
use std::time::{Duration, Instant};
use tokio::io::{AsyncRead, AsyncReadExt, AsyncWrite, AsyncWriteExt};
use tokio::net::TcpStream;
use tokio::sync::{mpsc, oneshot, watch};
use tokio_rustls::TlsConnector;

/// Default replication backlog size: 16 MiB (allocated incrementally on demand
/// up to capacity only when replication is active; avoids rapid ring-buffer
/// wraps under high-throughput write storms without inflating small-instance RSS).
pub const DEFAULT_REPL_BACKLOG_SIZE: u64 = 16 * 1024 * 1024;
/// Default `min-replicas-max-lag`: 10 seconds (matching Redis).
pub const DEFAULT_MIN_REPLICAS_MAX_LAG: u64 = 10;
/// Default `repl-ping-replica-period`: 10 seconds (matching Redis).
pub const DEFAULT_REPL_PING_REPLICA_PERIOD: u64 = 10;
/// Default `repl-timeout`: 60 seconds (matching Redis).
pub const DEFAULT_REPL_TIMEOUT: u64 = 60;

/// Default bounded per-replica catchup buffer during an in-flight full resync
/// (512 MiB; configurable via [`Replication::set_repl_sync_buffer_limit`]).
pub const DEFAULT_REPL_SYNC_BUFFER_LIMIT: usize = 512 * 1024 * 1024;
/// Default wire frame size for chunk-streamed snapshots (2 MiB; configurable
/// via [`Replication::set_snapshot_frame_bytes`]).
pub const DEFAULT_SNAPSHOT_FRAME_BYTES: usize = 2 * 1024 * 1024;
/// Maximum single snapshot wire frame accepted by a replica (64 MiB). There is
/// no artificial total snapshot size cap so arbitrarily large datasets replicate.
const MAX_SNAPSHOT_FRAME_BYTES: usize = 64 * 1024 * 1024;
/// Maximum in-flight snapshot chunks buffered between shard dumper and socket writer.
const SNAPSHOT_CHUNK_WINDOW: usize = 8;

/// Full-sync rate limiter: maximum full syncs allowed within `FULL_SYNC_WINDOW`.
const FULL_SYNC_BURST_LIMIT: usize = 8;
const FULL_SYNC_WINDOW: Duration = Duration::from_secs(5);

/// Minimum interval between duplicate `REPLCONF GETACK *` broadcasts covering
/// the same target offset.
const GETACK_COALESCE_INTERVAL: Duration = Duration::from_millis(50);

/// Capability required by Cachyon primaries so real Redis replicas (which
/// expect RDB snapshots) receive an explicit `-ERR` instead of corrupting
/// `dump.rdb` in a reconnect storm.
pub(crate) const REPL_CAPA_SNAP1: &str = "cachyon-snap1";
/// Leading line of Cachyon's chunk-streamed snapshot format.
pub(crate) const REPL_STREAM_HEADER: &[u8] = b"$CACHYON-STREAM";

/// Exact Redis error reply for client writes against a read-only replica.
pub const READONLY_ERROR: &str = "READONLY You can't write against a read only replica.";
/// Error reply when a Warden-managed primary's quorum lease has expired or
/// been actively fenced, preventing split-brain writes during partitions.
pub const WARDEN_FENCED_ERROR: &str =
    "READONLY Warden quorum lease expired; primary is fenced against split-brain.";
/// Exact Redis error reply when `min-replicas-to-write` is not satisfied.
pub const NOREPLICAS_ERROR: &str = "NOREPLICAS Not enough good replicas to write.";

/// Minimum Warden quorum lease duration accepted by `REPLCONF WARDEN-LEASE`.
const MIN_WARDEN_LEASE_MS: u64 = 50;
/// Exact Redis error reply when `WAIT` is executed on a replica.
pub const WAIT_ON_REPLICA_ERROR: &str = "ERR WAIT cannot be used with replica instances. Please also note that since Redis 4.0 if a replica is configured to be writable (which is not the default) writes to replicas are just local and are not propagated.";
/// Error reply when `WAITAOF` is executed on a replica.
pub const WAITAOF_ON_REPLICA_ERROR: &str = "ERR WAITAOF cannot be used with replica instances.";

/// Placeholder secondary replication ID before any promotion has occurred.
const EMPTY_REPLID: &str = "0000000000000000000000000000000000000000";

/// Snapshot stream framing header (RESP array of two bulk strings).
const REPL_SNAPSHOT_MAGIC: &[u8] = b"CACHYON-SNAPSHOT";
const REPL_SNAPSHOT_VERSION: &[u8] = b"1";
const REPL_SNAPSHOT_ESCAPE: &[u8] = b"CACHYON-SNAPSHOT-ESCAPED";
/// Auxiliary snapshot header record carrying the upstream stream's active DB
/// at the snapshot cut (equivalent to Redis's RDB aux field `repl-stream-db`),
/// so chained replicas start applying live commands in the right database.
const REPL_SNAPSHOT_STREAM_DB: &[u8] = b"REPL-STREAM-DB";

/// Periodic ACK interval sent by replicas to their primary.
const REPLICA_ACK_INTERVAL: Duration = Duration::from_secs(1);
/// Initial and maximum reconnect backoff on transient disconnect.
const RECONNECT_INITIAL: Duration = Duration::from_millis(50);
const RECONNECT_MAX: Duration = Duration::from_secs(2);
/// Backoff when connected to an incompatible primary (e.g. real Redis RDB).
const INCOMPATIBLE_BACKOFF: Duration = Duration::from_secs(60);

thread_local! {
    /// Thread-local last replication offset produced by the command currently
    /// executing on this thread (only touched when `is_streaming()` is true).
    static LAST_WRITE_OFFSET: Cell<Option<u64>> = const { Cell::new(None) };
    /// True while the current thread is applying commands received on a
    /// replica's upstream master link. Bypasses `maxmemory` enforcement and
    /// suppresses re-encoding into the replica's backlog.
    static IN_MASTER_LINK: Cell<bool> = const { Cell::new(false) };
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

/// Whether the current thread is applying commands from a replica's upstream
/// master link.
#[inline]
pub(crate) fn in_master_link() -> bool {
    IN_MASTER_LINK.with(Cell::get)
}

/// RAII scope marking the current thread as applying upstream master-link bytes.
struct MasterLinkGuard(bool);

impl MasterLinkGuard {
    #[inline]
    fn enter() -> Self {
        let prev = IN_MASTER_LINK.with(|c| c.replace(true));
        MasterLinkGuard(prev)
    }
}

impl Drop for MasterLinkGuard {
    #[inline]
    fn drop(&mut self) {
        IN_MASTER_LINK.with(|c| c.set(self.0));
    }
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
// Replication backlog ring buffer & per-replica full-sync catchup buffers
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

/// Result of draining a syncing replica's catchup buffer before handing off to
/// the shared backlog ring buffer.
#[derive(Debug, PartialEq, Eq)]
pub(crate) enum SyncBufferDrain {
    /// Buffered catchup bytes to write to the replica socket.
    Bytes(Bytes),
    /// Sync buffer is drained and detached; resume normal backlog streaming at
    /// this 0-based stream offset.
    Done(u64),
    /// Sync buffer exceeded its configured memory limit; replica must disconnect.
    Overflowed,
}

struct SyncBuffer {
    buf: Vec<u8>,
    end_offset: u64,
    limit: usize,
    overflowed: bool,
    /// Optional flag + backpressure waiter woken immediately on overflow so an
    /// in-flight `start_streaming_snapshot` aborts without pinning COW overlays.
    overflow_notify: Option<(Arc<AtomicBool>, Arc<ChunkBackpressure>)>,
}

impl std::fmt::Debug for SyncBuffer {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("SyncBuffer")
            .field("len", &self.buf.len())
            .field("end_offset", &self.end_offset)
            .field("limit", &self.limit)
            .field("overflowed", &self.overflowed)
            .finish()
    }
}

impl SyncBuffer {
    fn new(
        start_offset: u64,
        limit: usize,
        overflow_notify: Option<(Arc<AtomicBool>, Arc<ChunkBackpressure>)>,
    ) -> SyncBuffer {
        SyncBuffer {
            buf: Vec::new(),
            end_offset: start_offset,
            limit,
            overflowed: false,
            overflow_notify,
        }
    }

    fn append(&mut self, data: &[u8], new_offset: u64) {
        if self.overflowed {
            return;
        }
        if self.buf.len().saturating_add(data.len()) > self.limit {
            self.overflowed = true;
            self.buf.clear();
            self.buf.shrink_to_fit();
            if let Some((flag, bp)) = &self.overflow_notify {
                flag.store(true, Ordering::Release);
                bp.wake_all();
            }
            return;
        }
        self.buf.extend_from_slice(data);
        self.end_offset = new_offset;
    }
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
    /// Per-replica catchup buffers attached at snapshot cut until online.
    sync_buffers: BTreeMap<u64, SyncBuffer>,
    /// Offset and timestamp of the last `REPLCONF GETACK *` written into the stream.
    last_getack_offset: u64,
    last_getack_at: Option<Instant>,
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
            sync_buffers: BTreeMap::new(),
            last_getack_offset: 0,
            last_getack_at: None,
        }
    }

    fn reserve_capped(&mut self, needed_len: usize) {
        debug_assert!(needed_len <= self.capacity);
        if needed_len > self.buf.capacity() {
            let next_cap = needed_len
                .next_power_of_two()
                .max(64 * 1024)
                .min(self.capacity);
            self.buf.reserve_exact(next_cap - self.buf.len());
        }
    }

    fn activate(&mut self) {
        if !self.active {
            self.buf.clear();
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

    /// Append raw bytes to the ring buffer (and any active sync catchup
    /// buffers) and advance `current_offset`.
    fn write(&mut self, data: &[u8]) -> u64 {
        if data.is_empty() {
            return self.current_offset;
        }
        if !self.active {
            self.activate();
        }
        let cap = self.capacity;
        self.current_offset = self.current_offset.wrapping_add(data.len() as u64);

        for sb in self.sync_buffers.values_mut() {
            sb.append(data, self.current_offset);
        }

        // If the write alone is >= capacity, only its trailing `cap` bytes fit.
        if data.len() >= cap {
            let tail = &data[data.len() - cap..];
            if self.buf.len() == cap {
                self.buf[..cap].copy_from_slice(tail);
            } else {
                self.buf.clear();
                self.reserve_capped(cap);
                self.buf.extend_from_slice(tail);
            }
            self.write_pos = 0;
            self.histlen = cap;
            return self.current_offset;
        }

        if self.buf.len() < cap {
            let grow = (cap - self.buf.len()).min(data.len());
            self.reserve_capped(self.buf.len() + grow);
            self.buf.extend_from_slice(&data[..grow]);
            let rem = data.len() - grow;
            if rem > 0 {
                self.buf[..rem].copy_from_slice(&data[grow..]);
                self.write_pos = rem;
                self.histlen = cap;
            } else {
                self.histlen = self.buf.len();
                self.write_pos = self.buf.len() % cap;
            }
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
        let mut new_buf = Vec::new();
        if keep > 0 {
            let alloc_cap = keep.next_power_of_two().max(64 * 1024).min(new_capacity);
            new_buf.reserve_exact(alloc_cap);
            let from = self.current_offset - keep as u64;
            if let BacklogRead::Data(bytes, _) = self.read_chunk(from, keep) {
                new_buf.extend_from_slice(&bytes);
            }
        }
        self.buf = new_buf;
        self.capacity = new_capacity;
        self.histlen = self.buf.len();
        self.write_pos = self.histlen % new_capacity;
    }

    /// Reset current offset while keeping the ring active with empty history.
    fn reset_active(&mut self, offset: u64) {
        self.active = true;
        self.buf.clear();
        self.current_offset = offset;
        self.histlen = 0;
        self.write_pos = 0;
        self.stream_db = None;
        self.sync_buffers.clear();
        self.last_getack_offset = 0;
        self.last_getack_at = None;
    }

    fn attach_sync_buffer(
        &mut self,
        replica_id: u64,
        limit: usize,
        overflow_notify: Option<(Arc<AtomicBool>, Arc<ChunkBackpressure>)>,
    ) {
        self.sync_buffers.insert(
            replica_id,
            SyncBuffer::new(self.current_offset, limit, overflow_notify),
        );
    }

    fn is_sync_buffer_overflowed(&self, replica_id: u64) -> bool {
        self.sync_buffers
            .get(&replica_id)
            .is_some_and(|sb| sb.overflowed)
    }

    fn remove_sync_buffer(&mut self, replica_id: u64) {
        self.sync_buffers.remove(&replica_id);
    }

    fn drain_sync_buffer(&mut self, replica_id: u64) -> SyncBufferDrain {
        let oldest = self.oldest_offset();
        let active = self.active;
        let half_cap = self.capacity / 2;
        let Some(sb) = self.sync_buffers.get_mut(&replica_id) else {
            return SyncBufferDrain::Done(self.current_offset);
        };
        if sb.overflowed {
            self.sync_buffers.remove(&replica_id);
            return SyncBufferDrain::Overflowed;
        }
        let rem = sb.buf.len();
        if rem == 0 {
            let end = sb.end_offset;
            self.sync_buffers.remove(&replica_id);
            return SyncBufferDrain::Done(end);
        }
        // If all remaining bytes in `sb` are already safely within the shared
        // backlog (leaving headroom for concurrent writes), detach and hand off
        // directly to the backlog cursor so continuous write storms never trap
        // the replica in the drain loop.
        let start = sb.end_offset.saturating_sub(rem as u64);
        if active && rem <= half_cap && start >= oldest {
            self.sync_buffers.remove(&replica_id);
            return SyncBufferDrain::Done(start);
        }
        let taken = std::mem::take(&mut sb.buf);
        SyncBufferDrain::Bytes(Bytes::from(taken))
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

impl ReplicaMeta {
    pub(crate) fn has_capability(&self, capa: &str) -> bool {
        self.capabilities
            .iter()
            .any(|c| c.eq_ignore_ascii_case(capa))
    }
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
// Streaming snapshot channel with shard-producer backpressure
// ---------------------------------------------------------------------------

struct ChunkBackpressure {
    in_flight: Mutex<usize>,
    ready: Condvar,
}

impl ChunkBackpressure {
    fn new() -> Arc<Self> {
        Arc::new(ChunkBackpressure {
            in_flight: Mutex::new(0),
            ready: Condvar::new(),
        })
    }

    fn inc(&self) {
        *self.in_flight.lock() += 1;
    }

    fn dec(&self) {
        let mut n = self.in_flight.lock();
        *n = n.saturating_sub(1);
        self.ready.notify_one();
    }

    fn wait_below(&self, limit: usize, is_closed: impl Fn() -> bool) {
        let mut n = self.in_flight.lock();
        while *n >= limit && !is_closed() {
            self.ready.wait_for(&mut n, Duration::from_millis(50));
        }
    }

    fn wake_all(&self) {
        self.ready.notify_all();
    }
}

/// Metadata returned once a streaming snapshot's consistent cut is taken.
pub(crate) type SnapshotInit = (String, u64, Vec<u8>);

/// Async consumer for a streaming `FULLRESYNC` / `SYNC` snapshot.
pub(crate) struct SnapshotStream {
    init_rx: Option<oneshot::Receiver<io::Result<SnapshotInit>>>,
    chunk_rx: mpsc::UnboundedReceiver<io::Result<SnapshotChunk>>,
    bp: Arc<ChunkBackpressure>,
}

impl SnapshotStream {
    pub(crate) async fn wait_init(&mut self) -> io::Result<SnapshotInit> {
        let Some(rx) = self.init_rx.take() else {
            return Err(io::Error::other("snapshot init already consumed"));
        };
        rx.await
            .map_err(|_| io::Error::other("snapshot producer ended unexpectedly"))?
    }

    pub(crate) async fn next_chunk(&mut self) -> io::Result<Option<SnapshotChunk>> {
        match self.chunk_rx.recv().await {
            Some(res) => {
                self.bp.dec();
                res.map(Some)
            }
            None => Ok(None),
        }
    }
}

impl Drop for SnapshotStream {
    fn drop(&mut self) {
        self.chunk_rx.close();
        self.bp.wake_all();
    }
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
    last_error: Option<String>,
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

/// Bitflags for [`HotFlags::write_guard`]. Zero on standalone primaries so the
/// hot path pays a single relaxed load and a single branch-not-taken.
const GUARD_LEASE: u8 = 1 << 0;
const GUARD_SLOW: u8 = 1 << 1;

/// Cache-line-isolated hot-path replication flags so standalone servers pay
/// zero false sharing on `GET`/`SET`.
#[repr(align(128))]
struct HotFlags {
    /// True once this primary's replication backlog is active and mutations
    /// must be streamed (false on standalone primaries and on replicas, which
    /// forward verbatim upstream bytes instead of re-encoding).
    streaming: AtomicBool,
    /// Zero when no write guard applies; `GUARD_LEASE` when only a Warden
    /// quorum lease is armed (fast deadline check skips `command::describe`);
    /// `GUARD_SLOW` when `replica-read-only` or `min-replicas-to-write` applies.
    write_guard: AtomicU8,
    /// True when this server is currently a replica.
    is_replica: AtomicBool,
    /// Current primary replication offset (lock-free mirror of `Backlog::current_offset`).
    master_offset: AtomicU64,
    /// Current replica processed offset (kept equal to `master_offset` on replicas).
    replica_offset: AtomicU64,
    /// Current replica active database index, updated atomically alongside
    /// `replica_offset` under `master_apply_lock`.
    replica_db: AtomicU32,
    /// Monotonic deadline (ns since `boot_instant`) until which at least
    /// `quorum` Wardens hold valid leases. Placed in `HotFlags` so healthy
    /// Warden-armed primaries check expiry in L1 cache without calling
    /// `command::describe`.
    lease_valid_until_ns: AtomicU64,
}

impl Default for HotFlags {
    fn default() -> HotFlags {
        HotFlags {
            streaming: AtomicBool::new(false),
            write_guard: AtomicU8::new(0),
            is_replica: AtomicBool::new(false),
            master_offset: AtomicU64::new(0),
            replica_offset: AtomicU64::new(0),
            replica_db: AtomicU32::new(0),
            lease_valid_until_ns: AtomicU64::new(0),
        }
    }
}

#[derive(Default)]
struct WardenLeaseState {
    epoch: u64,
    quorum: u32,
    /// Active lease expirations per Warden ID (`warden_id -> expires_at_mono_ns`).
    holders: HashMap<String, u64>,
}

/// Replication coordinator owned by an [`Engine`].
pub struct Replication {
    hot: HotFlags,
    /// Lock-free mirror of `RoleState::generation` for fast generation checks.
    generation: AtomicU64,
    /// Deferred `promote_to_master()` when `REPLICAOF NO ONE` runs on a replica
    /// inside `MULTI`/`EXEC` while shard locks are held; executed by `EXEC`
    /// right after releasing its `Hold` before replying to the client so
    /// `master_apply_lock` and `store.activate_hooks()` run cleanly in order.
    pending_promote: AtomicBool,
    /// Store replica-mode flag so reads on a replica suppress lazy expiry deletes.
    replica_flag: Option<ReplicaFlag>,

    /// Configuration parameters exposed via `CONFIG GET/SET` and CLI flags.
    masterauth: Mutex<String>,
    replica_read_only: AtomicBool,
    repl_backlog_size: AtomicU64,
    repl_sync_buffer_limit: AtomicUsize,
    snapshot_frame_bytes: AtomicUsize,
    repl_ping_replica_period: AtomicU64,
    repl_timeout: AtomicU64,
    min_replicas_to_write: AtomicU64,
    min_replicas_max_lag: AtomicU64,
    tls_connector: Mutex<Option<TlsConnector>>,

    /// Serializes master-link command/snapshot application with role
    /// transitions (`set_replicaof`, `promote_to_master`) and chained-replica
    /// snapshot cuts so store state and backlog offset stay strictly atomic.
    master_apply_lock: Mutex<()>,

    /// Role, replication IDs, and active replica link state.
    role: Mutex<RoleState>,
    /// Weak reference back to the owning `Engine` (attached by `serve_until`)
    /// so `REPLICAOF` can spawn background tasks and `promote_to_master` can
    /// activate store hooks.
    engine: Mutex<Option<Weak<Engine>>>,
    /// Weak reference to the server's pub/sub [`Hub`] so replicated `PUBLISH`
    /// and `SPUBLISH` commands reach subscribers on replicas.
    hub: Mutex<Option<Weak<Hub>>>,

    /// Replication backlog ring buffer and offset broadcaster.
    backlog: Mutex<Backlog>,
    offset_tx: watch::Sender<u64>,

    /// Connected replicas (when acting as primary or chained replica).
    replicas: Mutex<BTreeMap<u64, ConnectedReplica>>,
    next_replica_id: AtomicU64,
    last_ping: Mutex<Instant>,

    /// Blocked `WAIT` / `WAITAOF` callers awaiting replica ACKs.
    waiters: Mutex<Vec<ReplWaiter>>,
    next_waiter_id: AtomicU64,

    /// Serializes concurrent `FULLRESYNC` snapshot tasks on this coordinator.
    snapshotting: Mutex<()>,

    /// Sliding-window timestamps for full-sync rate limiting.
    full_sync_times: Mutex<VecDeque<Instant>>,

    /// Counters for tests and diagnostics.
    full_syncs: AtomicU64,
    partial_syncs: AtomicU64,

    /// Monotonic origin for lock-free Warden quorum lease expiry checks.
    boot_instant: Instant,
    /// True once a Warden quorum has established a write lease (or actively
    /// fenced this primary). Standalone / non-Warden primaries leave this
    /// false so the hot path pays zero cost.
    lease_fencing_enabled: AtomicBool,
    /// Latest Warden configuration epoch observed on this primary.
    lease_epoch: AtomicU64,
    /// Quorum lease holder table (only locked on low-frequency Warden
    /// heartbeats, never on client read/write hot paths).
    warden_lease: Mutex<WardenLeaseState>,
}

impl Replication {
    pub fn new(_shard_count: usize) -> Replication {
        Self::new_with_flag(0, None)
    }

    pub(crate) fn new_with_flag(
        _shard_count: usize,
        replica_flag: Option<ReplicaFlag>,
    ) -> Replication {
        let (offset_tx, _) = watch::channel(0u64);
        Replication {
            hot: HotFlags::default(),
            generation: AtomicU64::new(0),
            pending_promote: AtomicBool::new(false),
            replica_flag,
            masterauth: Mutex::new(String::new()),
            replica_read_only: AtomicBool::new(true),
            repl_backlog_size: AtomicU64::new(DEFAULT_REPL_BACKLOG_SIZE),
            repl_sync_buffer_limit: AtomicUsize::new(DEFAULT_REPL_SYNC_BUFFER_LIMIT),
            snapshot_frame_bytes: AtomicUsize::new(DEFAULT_SNAPSHOT_FRAME_BYTES),
            repl_ping_replica_period: AtomicU64::new(DEFAULT_REPL_PING_REPLICA_PERIOD),
            repl_timeout: AtomicU64::new(DEFAULT_REPL_TIMEOUT),
            min_replicas_to_write: AtomicU64::new(0),
            min_replicas_max_lag: AtomicU64::new(DEFAULT_MIN_REPLICAS_MAX_LAG),
            tls_connector: Mutex::new(None),
            master_apply_lock: Mutex::new(()),
            role: Mutex::new(RoleState {
                role: Role::Master,
                master_replid: random_replid(),
                master_replid2: EMPTY_REPLID.to_string(),
                second_repl_offset: -1,
                generation: 0,
            }),
            engine: Mutex::new(None),
            hub: Mutex::new(None),
            backlog: Mutex::new(Backlog::new(DEFAULT_REPL_BACKLOG_SIZE as usize)),
            offset_tx,
            replicas: Mutex::new(BTreeMap::new()),
            next_replica_id: AtomicU64::new(1),
            last_ping: Mutex::new(Instant::now()),
            waiters: Mutex::new(Vec::new()),
            next_waiter_id: AtomicU64::new(1),
            snapshotting: Mutex::new(()),
            full_sync_times: Mutex::new(VecDeque::new()),
            full_syncs: AtomicU64::new(0),
            partial_syncs: AtomicU64::new(0),
            boot_instant: Instant::now(),
            lease_fencing_enabled: AtomicBool::new(false),
            lease_epoch: AtomicU64::new(0),
            warden_lease: Mutex::new(WardenLeaseState::default()),
        }
    }

    /// Attach a weak pointer to the owning `Engine` so `REPLICAOF` commands
    /// can spawn background replication tasks.
    pub fn attach_engine(&self, engine: &Arc<Engine>) {
        *self.engine.lock() = Some(Arc::downgrade(engine));
    }

    /// Attach a weak pointer to the server's pub/sub [`Hub`] so replicated
    /// `PUBLISH` / `SPUBLISH` commands deliver to subscribers on replicas.
    pub(crate) fn attach_hub(&self, hub: &Arc<Hub>) {
        *self.hub.lock() = Some(Arc::downgrade(hub));
    }

    /// Weak pointer to the owning `Engine`, if attached by [`attach_engine`].
    pub(crate) fn engine_weak(&self) -> Weak<Engine> {
        self.engine.lock().as_ref().cloned().unwrap_or_default()
    }

    fn set_store_replica_mode(&self, is_replica: bool) {
        if let Some(flag) = &self.replica_flag {
            flag.set(is_replica);
        }
    }

    /// Whether a `REPLICAOF NO ONE` inside `MULTI`/`EXEC` on a replica deferred
    /// promotion until `EXEC` releases its shard `Hold`.
    #[inline]
    pub(crate) fn take_pending_promote(&self) -> bool {
        self.pending_promote.swap(false, Ordering::AcqRel)
    }

    #[inline]
    fn current_generation(&self) -> u64 {
        self.generation.load(Ordering::Acquire)
    }

    // ---- Hot-path lock-free predicates -------------------------------------

    #[inline(always)]
    pub(crate) fn is_streaming(&self) -> bool {
        self.hot.streaming.load(Ordering::Acquire)
    }

    #[inline(always)]
    pub(crate) fn write_guard_active(&self) -> bool {
        self.hot.write_guard.load(Ordering::Relaxed) != 0
    }

    #[inline(always)]
    pub fn is_replica(&self) -> bool {
        self.hot.is_replica.load(Ordering::Relaxed)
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
        let mut mode = 0u8;
        if self.is_replica() {
            if self.replica_read_only.load(Ordering::Relaxed) {
                mode = GUARD_SLOW;
            }
        } else {
            if self.min_replicas_to_write.load(Ordering::Relaxed) > 0 {
                mode |= GUARD_SLOW;
            }
            if self.lease_fencing_enabled.load(Ordering::Relaxed) {
                mode |= GUARD_LEASE;
            }
        }
        self.hot.write_guard.store(mode, Ordering::Release);
    }

    #[inline]
    fn monotonic_ns_at(&self, now: Instant) -> u64 {
        u64::try_from(now.saturating_duration_since(self.boot_instant).as_nanos())
            .unwrap_or(u64::MAX)
    }

    #[inline]
    fn monotonic_ns(&self) -> u64 {
        self.monotonic_ns_at(Instant::now())
    }

    /// Whether Warden quorum-lease self-fencing is currently armed on this primary.
    #[inline]
    pub fn warden_lease_active(&self) -> bool {
        self.lease_fencing_enabled.load(Ordering::Acquire)
    }

    #[inline]
    fn is_warden_fenced_at(&self, now: Instant) -> bool {
        self.monotonic_ns_at(now) > self.hot.lease_valid_until_ns.load(Ordering::Acquire)
    }

    /// Whether this primary is currently self-fenced because its Warden quorum
    /// lease expired or was actively fenced.
    #[inline]
    pub fn is_warden_fenced(&self) -> bool {
        self.lease_fencing_enabled.load(Ordering::Acquire)
            && self.monotonic_ns() > self.hot.lease_valid_until_ns.load(Ordering::Acquire)
    }

    /// Remaining milliseconds on the active Warden quorum lease (`0` if fenced
    /// or not armed).
    pub fn warden_lease_remaining_ms(&self) -> u64 {
        if !self.warden_lease_active() {
            return 0;
        }
        self.hot
            .lease_valid_until_ns
            .load(Ordering::Acquire)
            .saturating_sub(self.monotonic_ns())
            / 1_000_000
    }

    fn reset_warden_lease(&self) {
        let mut st = self.warden_lease.lock();
        st.epoch = 0;
        st.quorum = 0;
        st.holders.clear();
        self.hot.lease_valid_until_ns.store(0, Ordering::Release);
        self.lease_epoch.store(0, Ordering::Release);
        self.lease_fencing_enabled.store(false, Ordering::Release);
    }

    fn renew_warden_lease(
        &self,
        warden_id: String,
        epoch: u64,
        quorum: u32,
        lease_ms: u64,
    ) -> Reply {
        if self.is_replica() {
            return Err(Resp::error("ERR cannot renew warden lease on a replica"));
        }
        if warden_id.is_empty() || quorum == 0 || lease_ms < MIN_WARDEN_LEASE_MS {
            return Err(Resp::error(SYNTAX));
        }
        let now_ns = self.monotonic_ns();
        let deadline_ns = now_ns.saturating_add(lease_ms.saturating_mul(1_000_000));
        let mut armed_now = false;
        {
            let mut st = self.warden_lease.lock();
            if epoch < st.epoch {
                return Err(Resp::error("ERR stale warden lease epoch"));
            }
            if epoch > st.epoch {
                st.epoch = epoch;
                st.quorum = quorum;
                st.holders.clear();
            } else {
                st.quorum = st.quorum.max(quorum);
            }
            st.holders.insert(warden_id, deadline_ns);
            st.holders.retain(|_, exp| *exp > now_ns);

            let needed = st.quorum as usize;
            if st.holders.len() >= needed {
                let mut deadlines: Vec<u64> = st.holders.values().copied().collect();
                deadlines.sort_unstable_by(|a, b| b.cmp(a));
                let quorum_deadline = deadlines[needed - 1];
                self.hot
                    .lease_valid_until_ns
                    .store(quorum_deadline, Ordering::Release);
                self.lease_epoch.store(st.epoch, Ordering::Release);
                if !self.lease_fencing_enabled.swap(true, Ordering::AcqRel) {
                    armed_now = true;
                }
            }
        }
        if armed_now {
            self.refresh_write_guard();
        }
        Ok(Resp::ok())
    }

    fn fence_warden_lease(&self, epoch: u64) -> Reply {
        if self.is_replica() {
            return Ok(Resp::ok());
        }
        let mut armed_now = false;
        {
            let mut st = self.warden_lease.lock();
            if epoch < st.epoch {
                return Err(Resp::error("ERR stale warden lease epoch"));
            }
            st.epoch = epoch;
            st.holders.clear();
            self.hot.lease_valid_until_ns.store(0, Ordering::Release);
            self.lease_epoch.store(epoch, Ordering::Release);
            if !self.lease_fencing_enabled.swap(true, Ordering::AcqRel) {
                armed_now = true;
            }
        }
        if armed_now {
            self.refresh_write_guard();
        }
        Ok(Resp::ok())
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

    /// Maximum bytes buffered per replica during an in-flight full resync
    /// before the replica is disconnected (defaults to 512 MiB).
    pub fn repl_sync_buffer_limit(&self) -> usize {
        self.repl_sync_buffer_limit.load(Ordering::Relaxed)
    }

    pub fn set_repl_sync_buffer_limit(&self, limit: usize) {
        self.repl_sync_buffer_limit
            .store(limit.max(1024), Ordering::Release);
    }

    /// Maximum wire frame size used when streaming `$CACHYON-STREAM` snapshot
    /// chunks (defaults to 2 MiB).
    pub fn snapshot_frame_bytes(&self) -> usize {
        self.snapshot_frame_bytes.load(Ordering::Relaxed)
    }

    pub fn set_snapshot_frame_bytes(&self, bytes: usize) {
        self.snapshot_frame_bytes
            .store(bytes.clamp(1024, MAX_SNAPSHOT_FRAME_BYTES), Ordering::Release);
    }

    pub fn repl_ping_replica_period(&self) -> u64 {
        self.repl_ping_replica_period.load(Ordering::Relaxed)
    }

    pub fn set_repl_ping_replica_period(&self, secs: u64) {
        self.repl_ping_replica_period
            .store(secs.max(1), Ordering::Release);
    }

    pub fn repl_timeout(&self) -> u64 {
        self.repl_timeout.load(Ordering::Relaxed)
    }

    pub fn set_repl_timeout(&self, secs: u64) {
        self.repl_timeout.store(secs.max(1), Ordering::Release);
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

    /// Hot-path write guard check reusing a caller-supplied [`Instant`].
    ///
    /// - Standalone primary (`write_guard == 0`): single relaxed load, returns `None`.
    /// - Healthy Warden-armed primary (`write_guard == GUARD_LEASE`): compares
    ///   `now` against the L1-resident `lease_valid_until_ns` deadline without
    ///   calling `command::describe` or issuing an extra `clock_gettime`.
    /// - Expired/fenced lease, replica, or `min-replicas-to-write`: delegates
    ///   to [`write_refusal_slow`].
    #[inline(always)]
    pub(crate) fn write_refusal_fast(&self, args: &[Bytes], now: Instant) -> Option<Resp> {
        let mode = self.hot.write_guard.load(Ordering::Relaxed);
        if mode == 0 {
            return None;
        }
        if mode == GUARD_LEASE && !self.is_warden_fenced_at(now) {
            return None;
        }
        self.write_refusal_slow(args, Some(now))
    }

    /// Check whether a client command `args` must be refused due to
    /// `replica-read-only`, Warden quorum-lease self-fencing, or
    /// `min-replicas-to-write`. Only called when [`write_guard_active`] is
    /// `true`.
    #[inline]
    pub(crate) fn write_refusal(&self, args: &[Bytes]) -> Option<Resp> {
        let mode = self.hot.write_guard.load(Ordering::Relaxed);
        if mode == 0 {
            return None;
        }
        let now = if mode & GUARD_LEASE != 0 {
            let t = Instant::now();
            if mode == GUARD_LEASE && !self.is_warden_fenced_at(t) {
                return None;
            }
            Some(t)
        } else {
            None
        };
        self.write_refusal_slow(args, now)
    }

    #[cold]
    #[inline(never)]
    fn write_refusal_slow(&self, args: &[Bytes], now: Option<Instant>) -> Option<Resp> {
        let row = command::describe(args).ok()?;
        if !command::is_write(row) {
            return None;
        }
        self.write_refusal_for_write_at(now)
    }

    /// Check whether a known write command (e.g. a write called from inside a
    /// Lua script or function) must be refused due to `replica-read-only`,
    /// Warden quorum-lease self-fencing, or `min-replicas-to-write`.
    #[inline(never)]
    pub(crate) fn write_refusal_for_write(&self) -> Option<Resp> {
        self.write_refusal_for_write_at(None)
    }

    #[cold]
    #[inline(never)]
    fn write_refusal_for_write_at(&self, now: Option<Instant>) -> Option<Resp> {
        if self.is_replica() {
            if self.replica_read_only() {
                return Some(Resp::error(READONLY_ERROR));
            }
            return None;
        }
        if self.lease_fencing_enabled.load(Ordering::Acquire) {
            let now_ns = now.map_or_else(|| self.monotonic_ns(), |t| self.monotonic_ns_at(t));
            if now_ns > self.hot.lease_valid_until_ns.load(Ordering::Acquire) {
                return Some(Resp::error(WARDEN_FENCED_ERROR));
            }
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
    /// were written. Never feeds on a replica (replicas forward upstream bytes
    /// verbatim via [`feed_raw_from_master`]).
    pub(crate) fn feed_records(&self, records: &[Vec<Bytes>]) -> Option<u64> {
        if records.is_empty()
            || !self.is_streaming()
            || self.is_replica()
            || in_master_link()
        {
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

    /// Feed an ordered transaction/script replication log (interleaved keyspace
    /// mutations and `PUBLISH`/`SPUBLISH` commands) into the replication
    /// backlog, wrapped in `MULTI` / `EXEC` when multiple entries ran so the
    /// replica applies them atomically in exact execution order.
    pub(crate) fn feed_repl_tx(&self, entries: &[ReplTxEntry]) -> Option<u64> {
        if entries.is_empty()
            || !self.is_streaming()
            || self.is_replica()
            || in_master_link()
        {
            return None;
        }
        let mut backlog = self.backlog.lock();
        if !backlog.active {
            return None;
        }
        let wrap = entries.len() > 1;
        let mut buf = Vec::new();
        if wrap {
            encode_resp_command(&mut buf, &[b"MULTI".as_slice()]);
        }
        for entry in entries {
            match entry {
                ReplTxEntry::Record(record) => {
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
                ReplTxEntry::Publish(cmd) => {
                    encode_resp_command(&mut buf, cmd);
                }
            }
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

    /// Propagate a `PUBLISH` or `SPUBLISH` executed on a primary to all
    /// connected replicas (matching Redis).
    pub(crate) fn feed_publish(&self, kind: PubSubKind, channel: &[u8], message: &[u8]) {
        if !self.is_streaming() || self.is_replica() || in_master_link() {
            return;
        }
        let mut backlog = self.backlog.lock();
        if !backlog.active {
            return;
        }
        let cmd: &[u8] = if kind == PubSubKind::Shard {
            b"SPUBLISH"
        } else {
            b"PUBLISH"
        };
        let mut buf = Vec::with_capacity(channel.len() + message.len() + 48);
        encode_resp_command(&mut buf, &[cmd, channel, message]);
        let offset = backlog.write(&buf);
        self.hot.master_offset.store(offset, Ordering::Release);
        self.offset_tx.send_replace(offset);
        note_last_write_offset(offset);
    }

    /// Copy raw upstream bytes received on a replica's master link verbatim
    /// into its backlog, updating `master_offset`, `replica_offset`, and
    /// `replica_db` together under `master_apply_lock` so offset and active DB
    /// never drift out of step.
    fn feed_raw_from_master(&self, raw: &[u8], db: u32) -> u64 {
        let mut backlog = self.backlog.lock();
        let offset = if backlog.active {
            backlog.write(raw)
        } else {
            backlog.current_offset = backlog.current_offset.wrapping_add(raw.len() as u64);
            backlog.current_offset
        };
        self.hot.replica_db.store(db, Ordering::Release);
        self.hot.master_offset.store(offset, Ordering::Release);
        self.hot.replica_offset.store(offset, Ordering::Release);
        self.offset_tx.send_replace(offset);
        offset
    }

    /// Deliver a replicated `PUBLISH` or `SPUBLISH` command to subscribers
    /// connected to this replica.
    fn deliver_replicated_publish(&self, kind: PubSubKind, channel: &Bytes, message: &Bytes) {
        let hub = self.hub.lock().as_ref().and_then(Weak::upgrade);
        if let Some(hub) = hub {
            match kind {
                PubSubKind::Shard => {
                    hub.publish_shard(channel, message);
                }
                _ => {
                    hub.publish(channel, message);
                }
            }
        }
    }

    /// Broadcast `REPLCONF GETACK *` through the replication stream so all
    /// online replicas promptly report their current offset. Only emitted by a
    /// real primary (never a replica), and coalesced when a recent `GETACK`
    /// already covers `target_offset`.
    pub(crate) fn request_acks(&self, target_offset: u64) {
        if self.is_replica() || !self.has_replicas() {
            return;
        }
        let mut backlog = self.backlog.lock();
        if !backlog.active {
            return;
        }
        if backlog.last_getack_offset >= target_offset
            && backlog
                .last_getack_at
                .is_some_and(|t| t.elapsed() < GETACK_COALESCE_INTERVAL)
        {
            return;
        }
        let mut buf = Vec::with_capacity(48);
        encode_resp_command(&mut buf, &[b"REPLCONF".as_slice(), b"GETACK", b"*"]);
        let offset = backlog.write(&buf);
        backlog.last_getack_offset = offset;
        backlog.last_getack_at = Some(Instant::now());
        self.hot.master_offset.store(offset, Ordering::Release);
        self.offset_tx.send_replace(offset);
    }

    /// Emit a periodic `PING` into the replication stream every
    /// `repl-ping-replica-period` seconds (primary only).
    pub(crate) fn maybe_ping_replicas(&self) {
        if self.is_replica() || !self.has_replicas() {
            return;
        }
        let period = Duration::from_secs(self.repl_ping_replica_period().max(1));
        {
            let mut last = self.last_ping.lock();
            if last.elapsed() < period {
                return;
            }
            *last = Instant::now();
        }
        let mut backlog = self.backlog.lock();
        if !backlog.active {
            return;
        }
        let mut buf = Vec::with_capacity(16);
        encode_resp_command(&mut buf, &[b"PING".as_slice()]);
        let offset = backlog.write(&buf);
        self.hot.master_offset.store(offset, Ordering::Release);
        self.offset_tx.send_replace(offset);
    }

    // ---- Full-sync rate limiting -------------------------------------------

    /// Check and record whether a new `FULLRESYNC` / `SYNC` snapshot is allowed
    /// within the sliding rate-limit window.
    pub(crate) fn try_acquire_full_sync_slot(&self) -> bool {
        self.try_acquire_full_sync_slot_at(Instant::now())
    }

    fn try_acquire_full_sync_slot_at(&self, now: Instant) -> bool {
        let mut times = self.full_sync_times.lock();
        while let Some(&oldest) = times.front() {
            if now.saturating_duration_since(oldest) >= FULL_SYNC_WINDOW {
                times.pop_front();
            } else {
                break;
            }
        }
        if times.len() >= FULL_SYNC_BURST_LIMIT {
            return false;
        }
        times.push_back(now);
        true
    }

    // ---- Connected replica management (Primary / Chained side) -------------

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
        let was_empty = {
            let mut replicas = self.replicas.lock();
            let empty = replicas.is_empty();
            replicas.insert(id, replica);
            empty
        };
        if was_empty {
            *self.last_ping.lock() = Instant::now();
        }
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

    /// Refresh a syncing replica's last-I/O timestamp during bulk transfer so
    /// legitimate slow transfers do not trip the idle `repl-timeout` check.
    pub(crate) fn touch_replica_io(&self, id: u64) {
        if let Some(r) = self.replicas.lock().get_mut(&id) {
            r.last_ack = Instant::now();
        }
    }

    /// Whether replica `id` has gone longer than `repl-timeout` without an ACK.
    pub(crate) fn is_replica_timed_out(&self, id: u64) -> bool {
        let timeout = Duration::from_secs(self.repl_timeout().max(1));
        self.replicas
            .lock()
            .get(&id)
            .is_some_and(|r| r.last_ack.elapsed() >= timeout)
    }

    fn unregister_replica(&self, id: u64) {
        self.backlog.lock().remove_sync_buffer(id);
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
                        Some(local) => {
                            Resp::Array(vec![Resp::Integer(local), Resp::Integer(acked as i64)])
                        }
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
                    Some(local) => {
                        Resp::Array(vec![Resp::Integer(local), Resp::Integer(acked as i64)])
                    }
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

    // ---- PSYNC & Streaming Snapshot capture (Primary / Chained side) -------

    /// Subscribe to monotonic backlog offset updates.
    pub(crate) fn subscribe_offset(&self) -> watch::Receiver<u64> {
        self.offset_tx.subscribe()
    }

    /// Read a chunk of bytes from the backlog starting at `cursor`.
    pub(crate) fn read_backlog_chunk(&self, cursor: u64, max_bytes: usize) -> BacklogRead {
        self.backlog.lock().read_chunk(cursor, max_bytes)
    }

    /// Drain buffered writes captured for syncing replica `replica_id` since
    /// its snapshot cut.
    pub(crate) fn drain_sync_buffer(&self, replica_id: u64) -> SyncBufferDrain {
        self.backlog.lock().drain_sync_buffer(replica_id)
    }

    /// Whether syncing replica `replica_id`'s catchup buffer has overflowed.
    pub(crate) fn is_sync_buffer_overflowed(&self, replica_id: u64) -> bool {
        self.backlog.lock().is_sync_buffer_overflowed(replica_id)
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

    /// Start a streaming lossless RESP snapshot of `engine` for `FULLRESYNC`
    /// or `SYNC` for `replica_id`. Acquires the store's shared COW snapshot
    /// epoch lock (serializing with background disk compaction), arms
    /// per-shard COW overlays under a microsecond `lock_all` cut, and streams
    /// bounded slices (~64 KiB) as each shard is captured while a bounded
    /// per-replica catchup buffer captures all concurrent writes from the cut.
    pub(crate) fn start_streaming_snapshot(
        self: &Arc<Self>,
        engine: Arc<Engine>,
        replica_id: u64,
    ) -> SnapshotStream {
        let (init_tx, init_rx) = oneshot::channel();
        let (chunk_tx, chunk_rx) = mpsc::unbounded_channel();
        let bp = ChunkBackpressure::new();
        let bp_prod = Arc::clone(&bp);
        let overflow_flag = Arc::new(AtomicBool::new(false));
        let repl = Arc::clone(self);

        tokio::task::spawn_blocking(move || {
            let _one = repl.snapshotting.lock();
            let store = engine.store();
            // Serialize COW snapshot epochs with `Journal::snapshot` so disk
            // compaction and replication full resync never overlap on shard
            // COW overlays. Lock order:
            //   snapshotting -> snapshot_cow_lock -> master_apply_lock
            //   -> store shards -> role -> backlog.
            let _cow_epoch = store.lock_snapshot_cow();

            let (replid, snapshot_offset, header_chunk) = {
                // Hold `master_apply_lock` across the cut so a chained replica
                // is guaranteed to be at a clean command boundary where store
                // state == backlog.current_offset == replica_offset and
                // `replica_db` matches the upstream stream DB.
                let _apply = repl.master_apply_lock.lock();
                let mut all = store.lock_all();
                let is_rep = repl.is_replica();
                let replid = repl.role.lock().master_replid.clone();
                let stream_db = if is_rep {
                    repl.hot.replica_db.load(Ordering::Acquire)
                } else {
                    0
                };
                let sync_buf_limit = repl.repl_sync_buffer_limit();
                let offset = {
                    let mut backlog = repl.backlog.lock();
                    backlog.activate();
                    if !is_rep {
                        backlog.stream_db = None;
                    }
                    let off = backlog.current_offset;
                    backlog.attach_sync_buffer(
                        replica_id,
                        sync_buf_limit,
                        Some((Arc::clone(&overflow_flag), Arc::clone(&bp_prod))),
                    );
                    repl.hot.master_offset.store(off, Ordering::Release);
                    if !is_rep {
                        repl.hot.streaming.store(true, Ordering::Release);
                    }
                    off
                };
                if !store.hooks_active() {
                    for shard in all.shards_mut() {
                        shard.set_journaled(true);
                    }
                    store.set_hooks_active(true);
                }
                for shard in all.shards_mut() {
                    shard.begin_snapshot_cow();
                }
                let libs = (engine.scripting().libraries())();
                let mut header = Vec::new();
                encode_resp_command(&mut header, &[REPL_SNAPSHOT_MAGIC, REPL_SNAPSHOT_VERSION]);
                if stream_db != 0 {
                    let db_str = stream_db.to_string();
                    encode_resp_command(
                        &mut header,
                        &[REPL_SNAPSHOT_STREAM_DB, db_str.as_bytes()],
                    );
                }
                for code in libs {
                    encode_resp_command(&mut header, &[LIBRARY, code.as_ref()]);
                }
                (replid, offset, header)
            };
            // However this ends (early replica disconnect, SyncBuffer overflow,
            // or error), disarm COW on every shard not yet captured before
            // `_cow_epoch` drops.
            let mut stop_cow = journal::StopCow::new(store);

            if init_tx
                .send(Ok((replid, snapshot_offset, header_chunk)))
                .is_err()
            {
                return;
            }

            let aborted = || {
                chunk_tx.is_closed()
                    || overflow_flag.load(Ordering::Acquire)
                    || repl.is_sync_buffer_overflowed(replica_id)
            };
            let mut chunk = SnapshotChunk::with_capacity(128 * 1024);
            let mut completed = true;
            for index in 0..store.shard_count() {
                let res = journal::capture_shard_cow_slices(
                    store,
                    index,
                    &mut stop_cow,
                    &mut chunk,
                    || {
                        bp_prod.wait_below(SNAPSHOT_CHUNK_WINDOW, aborted);
                        !aborted()
                    },
                    |chunk| {
                        if aborted() {
                            return Ok(false);
                        }
                        let owned =
                            std::mem::replace(chunk, SnapshotChunk::with_capacity(128 * 1024));
                        if chunk_tx.send(Ok(owned)).is_ok() {
                            bp_prod.inc();
                            Ok(true)
                        } else {
                            Ok(false)
                        }
                    },
                );
                match res {
                    Ok((_, true)) => {}
                    Ok((_, false)) => {
                        if !chunk_tx.is_closed() {
                            let _ = chunk_tx.send(Err(io::Error::other(
                                "replica sync catchup buffer overflowed during snapshot",
                            )));
                        }
                        completed = false;
                        break;
                    }
                    Err(err) => {
                        let _ = chunk_tx.send(Err(err));
                        completed = false;
                        break;
                    }
                }
            }
            drop(stop_cow);
            if completed {
                repl.full_syncs.fetch_add(1, Ordering::Relaxed);
            }
        });

        SnapshotStream {
            init_rx: Some(init_rx),
            chunk_rx,
            bp,
        }
    }

    // ---- Role transitions (`REPLICAOF`, promotion, shutdown) ---------------

    /// Configure this server to replicate from `host:port`.
    pub fn set_replicaof(&self, host: String, port: u16) -> &'static str {
        let engine = self.engine_weak().upgrade();
        let holding = engine.as_ref().is_some_and(|e| e.store().is_holding());
        let (generation, cancel_rx) = {
            let _apply = if holding {
                self.master_apply_lock.try_lock()
            } else {
                Some(self.master_apply_lock.lock())
            };
            let mut state = self.role.lock();
            let (prev_offset, prev_db, prev_synced) = match &state.role {
                Role::Replica(link) => {
                    if link.host == host && link.port == port {
                        return "OK Already connected to specified master";
                    }
                    let _ = link.cancel.send(true);
                    // Preserve replid, offset, and db together across a master
                    // switch so PSYNC2 partial resync against a newly promoted
                    // sibling works with the exact matching DB.
                    if link.has_synced {
                        let off = self
                            .hot
                            .replica_offset
                            .load(Ordering::Acquire)
                            .max(link.repl_offset);
                        let db = self.hot.replica_db.load(Ordering::Acquire);
                        (off, db, true)
                    } else {
                        (0, 0, false)
                    }
                }
                Role::Master => {
                    // A demoted primary with an active replication history
                    // PSYNCs with its own replid/offset (Redis PSYNC2), falling
                    // back to FULLRESYNC if the new primary does not recognize it.
                    let backlog = self.backlog.lock();
                    if backlog.active {
                        (backlog.current_offset, backlog.stream_db.unwrap_or(0), true)
                    } else {
                        (0, 0, false)
                    }
                }
            };
            state.generation += 1;
            let gen = state.generation;
            self.generation.store(gen, Ordering::Release);
            let (cancel_tx, cancel_rx) = watch::channel(false);
            state.role = Role::Replica(ReplicaLink {
                host: host.clone(),
                port,
                link_status: LinkStatus::Down,
                last_io: None,
                link_down_since: Some(Instant::now()),
                last_error: None,
                repl_offset: prev_offset,
                repl_db: prev_db,
                has_synced: prev_synced,
                cancel: cancel_tx,
            });
            self.hot.replica_offset.store(prev_offset, Ordering::Release);
            self.hot.replica_db.store(prev_db, Ordering::Release);
            self.hot.streaming.store(false, Ordering::Release);
            self.hot.is_replica.store(true, Ordering::Release);
            self.set_store_replica_mode(true);
            self.reset_warden_lease();
            self.refresh_write_guard();
            (gen, cancel_rx)
        };

        if let (Some(engine), Ok(handle)) = (engine, tokio::runtime::Handle::try_current()) {
            handle.spawn(run_replica_loop(engine, generation, host, port, cancel_rx));
        }
        "OK"
    }

    /// Promote this server to primary (`REPLICAOF NO ONE`).
    pub fn promote_to_master(&self) {
        // Fast path: idempotent `REPLICAOF NO ONE` on a standalone primary is
        // a strict no-op (never activates store hooks or touches locks).
        if !self.is_replica() {
            return;
        }
        let engine = self.engine_weak().upgrade();
        if engine.as_ref().is_some_and(|e| e.store().is_holding()) {
            // Defer promotion until `EXEC` drops its shard `Hold` (before
            // replying) so `master_apply_lock` and `store.activate_hooks()`
            // acquire locks cleanly without AB-BA deadlock or recording gaps.
            self.pending_promote.store(true, Ordering::Release);
            return;
        }
        let _apply = self.master_apply_lock.lock();
        let promoted = {
            let mut state = self.role.lock();
            let old = std::mem::replace(&mut state.role, Role::Master);
            match old {
                Role::Master => None,
                Role::Replica(link) => {
                    let _ = link.cancel.send(true);
                    state.generation += 1;
                    self.generation.store(state.generation, Ordering::Release);
                    let off = self
                        .hot
                        .replica_offset
                        .load(Ordering::Acquire)
                        .max(link.repl_offset);
                    if link.has_synced {
                        state.master_replid2 =
                            std::mem::replace(&mut state.master_replid, random_replid());
                        state.second_repl_offset = off as i64 + 1;
                    } else {
                        state.master_replid = random_replid();
                    }
                    Some((off, link.has_synced))
                }
            }
        };
        let Some((off, has_synced)) = promoted else {
            return;
        };
        // Only activate store hooks when promoting a synced replica so
        // standalone primaries stay hook-free until replication begins.
        if has_synced {
            if let Some(engine) = &engine {
                if !engine.store().hooks_active() {
                    engine.store().activate_hooks();
                }
            }
        }
        let evict_downstream = {
            let mut backlog = self.backlog.lock();
            if has_synced && backlog.active && backlog.current_offset == off {
                // Seamless promotion: backlog already contains verbatim
                // upstream history at the exact offset `off`, so chained
                // replicas keep streaming without disconnect and siblings
                // can PSYNC2 CONTINUE via `master_replid2`.
                backlog.stream_db = None;
                false
            } else {
                // Defense-in-depth: if offsets somehow differed (or never
                // synced), reset backlog and evict any downstream replicas.
                backlog.reset_active(off);
                true
            }
        };
        if evict_downstream {
            let downstream: Vec<Arc<Mailbox>> = self
                .replicas
                .lock()
                .values()
                .map(|r| Arc::clone(&r.mailbox))
                .collect();
            for mailbox in downstream {
                mailbox.kill();
            }
        }
        self.hot.master_offset.store(off, Ordering::Release);
        self.hot.streaming.store(has_synced, Ordering::Release);
        self.offset_tx.send_replace(off);
        self.hot.is_replica.store(false, Ordering::Release);
        self.set_store_replica_mode(false);
        self.reset_warden_lease();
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
    /// a fresh full-resync snapshot from a primary, keeping the backlog active
    /// at `new_offset` so verbatim upstream bytes are immediately retained for
    /// chained replicas and future PSYNC2 failover.
    fn reset_after_full_resync(&self, new_offset: u64) {
        // Lock order: backlog (5) -> replicas (6).
        {
            let mut backlog = self.backlog.lock();
            backlog.reset_active(new_offset);
        }
        let downstream: Vec<Arc<Mailbox>> = self
            .replicas
            .lock()
            .values()
            .map(|r| Arc::clone(&r.mailbox))
            .collect();
        for mailbox in downstream {
            mailbox.kill();
        }
        self.hot.streaming.store(false, Ordering::Release);
        self.hot.master_offset.store(new_offset, Ordering::Release);
        self.hot.replica_offset.store(new_offset, Ordering::Release);
        self.offset_tx.send_replace(new_offset);
    }

    /// Briefly wait for connected online replicas to catch up during graceful
    /// `SHUTDOWN` (unless `SHUTDOWN NOW` was requested).
    pub(crate) fn flush_replicas_for_shutdown(&self) {
        if self.is_replica() || self.online_replica_count() == 0 {
            return;
        }
        let target = self.master_offset();
        let online = self.online_replica_count();
        if self.count_acks(target) >= online {
            return;
        }
        self.request_acks(target);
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
        // Cachyon Warden quorum lease & active fencing subcommands.
        if args[0].eq_ignore_ascii_case(b"warden-lease") {
            if args.len() == 2 && args[1].eq_ignore_ascii_case(b"off") {
                self.reset_warden_lease();
                self.refresh_write_guard();
                return Ok(Resp::ok());
            }
            if args.len() != 5 {
                return Err(Resp::error(SYNTAX));
            }
            let warden_id = String::from_utf8_lossy(&args[1]).into_owned();
            let epoch = parse_i64(&args[2])
                .and_then(|v| u64::try_from(v).ok())
                .ok_or_else(|| Resp::error(NOT_INTEGER))?;
            let quorum = parse_i64(&args[3])
                .and_then(|v| u32::try_from(v).ok())
                .ok_or_else(|| Resp::error(NOT_INTEGER))?;
            let lease_ms = parse_i64(&args[4])
                .and_then(|v| u64::try_from(v).ok())
                .ok_or_else(|| Resp::error(NOT_INTEGER))?;
            return self.renew_warden_lease(warden_id, epoch, quorum, lease_ms);
        }
        if args[0].eq_ignore_ascii_case(b"warden-fence") {
            if args.len() != 2 {
                return Err(Resp::error(SYNTAX));
            }
            let epoch = parse_i64(&args[1])
                .and_then(|v| u64::try_from(v).ok())
                .ok_or_else(|| Resp::error(NOT_INTEGER))?;
            return self.fence_warden_lease(epoch);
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
                // Redis ignores `REPLCONF GETACK` from normal clients (replies
                // with `REPLCONF ACK` only over the master replication link).
                return Ok(Resp::Several(Vec::new()));
            } else {
                return Err(Resp::error(format!(
                    "ERR Unrecognized REPLCONF option: {}",
                    String::from_utf8_lossy(opt)
                )));
            }
        }
        Ok(Resp::ok())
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
            last_error,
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
                    if link.link_status != LinkStatus::Up {
                        link.last_error.clone()
                    } else {
                        None
                    },
                    self.hot.replica_offset.load(Ordering::Acquire).max(link.repl_offset),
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
            if let Some(reason) = last_error {
                line!("master_link_down_reason:{reason}");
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
        if !is_replica && self.warden_lease_active() {
            line!("warden_lease_active:1");
            line!(
                "warden_lease_epoch:{}",
                self.lease_epoch.load(Ordering::Acquire)
            );
            line!(
                "warden_lease_remaining_ms:{}",
                self.warden_lease_remaining_ms()
            );
            line!("warden_fenced:{}", u8::from(self.is_warden_fenced()));
        }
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
            Role::Replica(link) => {
                let off = self.hot.replica_offset.load(Ordering::Acquire).max(link.repl_offset);
                Resp::Array(vec![
                    Resp::bulk("slave"),
                    Resp::bulk(link.host.clone()),
                    Resp::Integer(i64::from(link.port)),
                    Resp::bulk(link.link_status.role_str()),
                    Resp::Integer(off as i64),
                ])
            }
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
        let _apply = self.master_apply_lock.lock();
        let state = self.role.lock();
        if state.generation != generation {
            return None;
        }
        match &state.role {
            Role::Replica(link) => {
                if link.has_synced {
                    let off = self
                        .hot
                        .replica_offset
                        .load(Ordering::Acquire)
                        .max(link.repl_offset);
                    let db = self.hot.replica_db.load(Ordering::Acquire);
                    Some((state.master_replid.clone(), off as i64 + 1, db))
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

#[derive(Debug)]
enum SyncError {
    /// Transient I/O, timeout, or handshake failure (warn + short backoff).
    Transient(io::Error),
    /// Primary speaks an incompatible snapshot format such as Redis RDB or
    /// `$EOF:` diskless RDB (error + 60 s backoff so we never hammer BGSAVE).
    IncompatiblePrimary(String),
}

impl From<io::Error> for SyncError {
    fn from(err: io::Error) -> Self {
        SyncError::Transient(err)
    }
}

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

        let (synced, sleep_for, reason) = match res {
            Ok(was_up) => (was_up, if was_up { RECONNECT_INITIAL } else { backoff }, None),
            Err(SyncError::IncompatiblePrimary(msg)) => {
                tracing::error!(
                    %host,
                    port,
                    reason = %msg,
                    "incompatible replication primary; backing off 60s"
                );
                (false, INCOMPATIBLE_BACKOFF, Some(msg))
            }
            Err(SyncError::Transient(err)) => {
                let msg = err.to_string();
                tracing::warn!(%host, port, %err, "replica link error");
                (false, backoff, Some(msg))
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
            if let Some(msg) = reason {
                link.last_error = Some(msg);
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
            () = tokio::time::sleep(sleep_for) => {}
        }
        if sleep_for < INCOMPATIBLE_BACKOFF {
            backoff = (backoff * 2).min(RECONNECT_MAX);
        }
    }
}

async fn connect_and_sync_tcp(
    engine: &Arc<Engine>,
    generation: u64,
    host: &str,
    port: u16,
    cancel: &mut watch::Receiver<bool>,
) -> Result<bool, SyncError> {
    let connect_timeout = Duration::from_secs(engine.replication().repl_timeout().max(1));
    let stream = tokio::select! {
        biased;
        _ = cancel.changed() => return Ok(false),
        () = engine.lifecycle().stop_requested() => return Ok(false),
        res = tokio::time::timeout(connect_timeout, TcpStream::connect((host, port))) => {
            res.map_err(|_| io::Error::new(io::ErrorKind::TimedOut, "connect to primary timed out"))??
        }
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
) -> Result<bool, SyncError> {
    let connect_timeout = Duration::from_secs(engine.replication().repl_timeout().max(1));
    let tcp = tokio::select! {
        biased;
        _ = cancel.changed() => return Ok(false),
        () = engine.lifecycle().stop_requested() => return Ok(false),
        res = tokio::time::timeout(connect_timeout, TcpStream::connect((host, port))) => {
            res.map_err(|_| io::Error::new(io::ErrorKind::TimedOut, "connect to primary timed out"))??
        }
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
        res = tokio::time::timeout(connect_timeout, connector.connect(server_name, tcp)) => {
            res.map_err(|_| io::Error::new(io::ErrorKind::TimedOut, "TLS handshake with primary timed out"))??
        }
    };
    sync_stream(tls, engine, generation, cancel).await
}

async fn sync_stream<S: AsyncRead + AsyncWrite + Unpin>(
    mut stream: S,
    engine: &Arc<Engine>,
    generation: u64,
    cancel: &mut watch::Receiver<bool>,
) -> Result<bool, SyncError> {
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
                )
                .into());
            }
            None => return Ok(false),
            other => {
                return Err(io::Error::new(
                    io::ErrorKind::InvalidData,
                    format!("unexpected AUTH reply: {other:?}"),
                )
                .into());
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
            ))
            .into());
        }
        None => return Ok(false),
        other => {
            return Err(io::Error::new(
                io::ErrorKind::InvalidData,
                format!("unexpected PING reply: {other:?}"),
            )
            .into());
        }
    }

    // 3. REPLCONF listening-port <port>.
    let listen_port = engine.stats().listening().map_or(0, |a| a.port()).to_string();
    write_command(
        &mut stream,
        &[
            b"REPLCONF".as_slice(),
            b"listening-port",
            listen_port.as_bytes(),
        ],
    )
    .await?;
    match read_resp_reply(&mut stream, &mut input, engine, cancel).await? {
        Some(Resp::Simple(_)) => {}
        None => return Ok(false),
        other => {
            return Err(io::Error::other(format!(
                "REPLCONF listening-port failed: {other:?}"
            ))
            .into());
        }
    }

    // 4. REPLCONF capa psync2 + REPLCONF capa cachyon-snap1.
    write_command(&mut stream, &[b"REPLCONF".as_slice(), b"capa", b"psync2"]).await?;
    match read_resp_reply(&mut stream, &mut input, engine, cancel).await? {
        Some(Resp::Simple(_)) => {}
        None => return Ok(false),
        other => {
            return Err(io::Error::other(format!(
                "REPLCONF capa psync2 failed: {other:?}"
            ))
            .into());
        }
    }

    write_command(
        &mut stream,
        &[b"REPLCONF".as_slice(), b"capa", REPL_CAPA_SNAP1.as_bytes()],
    )
    .await?;
    match read_resp_reply(&mut stream, &mut input, engine, cancel).await? {
        Some(Resp::Simple(_)) => {}
        None => return Ok(false),
        other => {
            return Err(io::Error::other(format!(
                "REPLCONF capa {REPL_CAPA_SNAP1} failed: {other:?}"
            ))
            .into());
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
                    let id = parts
                        .next()
                        .ok_or_else(|| {
                            io::Error::new(io::ErrorKind::InvalidData, "missing replid in FULLRESYNC")
                        })?
                        .to_string();
                    let off: u64 = parts
                        .next()
                        .and_then(|s| s.parse().ok())
                        .ok_or_else(|| {
                            io::Error::new(io::ErrorKind::InvalidData, "bad offset in FULLRESYNC")
                        })?;
                    let raw_chunks =
                        read_snapshot_stream(&mut stream, &mut input, engine, cancel).await?;
                    let Some(raw_chunks) = raw_chunks else {
                        return Ok(false);
                    };
                    // Apply snapshot atomically off async worker threads, checking
                    // `generation` under `master_apply_lock` before `clear_all` so
                    // an intervening `REPLICAOF` or promotion is never overwritten.
                    let eng = Arc::clone(engine);
                    let applied_db = tokio::task::spawn_blocking(move || {
                        apply_snapshot_for_generation(&eng, generation, id, off, raw_chunks)
                    })
                    .await
                    .map_err(io::Error::other)??;
                    let Some(stream_db) = applied_db else {
                        return Ok(false);
                    };
                    repl_db = stream_db;
                    off
                }
                Some("CONTINUE") => {
                    let new_id = parts.next().map(str::to_string);
                    let current_off = (req_offset - 1).max(0) as u64;
                    let mut disconnect_downstream = false;
                    {
                        let _apply = repl.master_apply_lock.lock();
                        if !repl.update_link(generation, |state, link| {
                            if let Some(id) = new_id {
                                if id != state.master_replid {
                                    // Match Redis PSYNC2: shift previous replid into replid2
                                    // and disconnect downstream sub-replicas so they CONTINUE
                                    // with the new replid.
                                    state.master_replid2 =
                                        std::mem::replace(&mut state.master_replid, id);
                                    state.second_repl_offset = current_off as i64 + 1;
                                    disconnect_downstream = true;
                                }
                            }
                            link.repl_offset = current_off;
                            link.repl_db = repl_db;
                            link.link_status = LinkStatus::Up;
                            link.last_io = Some(Instant::now());
                            link.link_down_since = None;
                            link.last_error = None;
                        }) {
                            return Ok(false);
                        }
                        // Ensure backlog is active at `current_off` for verbatim forwarding.
                        {
                            let mut backlog = repl.backlog.lock();
                            if !backlog.active || backlog.current_offset != current_off {
                                backlog.reset_active(current_off);
                            }
                        }
                        repl.hot.master_offset.store(current_off, Ordering::Release);
                        repl.hot.replica_offset.store(current_off, Ordering::Release);
                        repl.hot.replica_db.store(repl_db, Ordering::Release);
                    }
                    if disconnect_downstream {
                        let downstream: Vec<Arc<Mailbox>> = repl
                            .replicas
                            .lock()
                            .values()
                            .map(|r| Arc::clone(&r.mailbox))
                            .collect();
                        for mailbox in downstream {
                            mailbox.kill();
                        }
                    }
                    current_off
                }
                _ => {
                    return Err(io::Error::new(
                        io::ErrorKind::InvalidData,
                        format!("unexpected PSYNC reply: {text}"),
                    )
                    .into());
                }
            }
        }
        Resp::Error(e) => {
            let msg = String::from_utf8_lossy(&e).into_owned();
            if msg.contains("Incompatible replica") {
                return Err(SyncError::IncompatiblePrimary(msg));
            }
            return Err(io::Error::other(format!("primary PSYNC failed: {msg}")).into());
        }
        other => {
            return Err(io::Error::new(
                io::ErrorKind::InvalidData,
                format!("unexpected PSYNC reply: {other:?}"),
            )
            .into());
        }
    };

    // Immediately ACK the synced offset so primary promotes us to `online` and
    // marks us caught up right away.
    send_ack(&mut stream, repl_offset).await?;

    // 6. Live command streaming loop.
    let mut parser = CommandParser::new();
    let mut in_multi: Option<Vec<Vec<Bytes>>> = None;
    let mut pending_multi_raw: Vec<u8> = Vec::new();
    let mut last_io = Instant::now();
    let mut ack_tick = tokio::time::interval(REPLICA_ACK_INTERVAL);
    ack_tick.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
    // Consume the immediate first tick since we just sent an ACK above.
    ack_tick.tick().await;

    loop {
        // Process all complete commands buffered in `input`, collecting the
        // highest local WAL durability ticket across the whole batch.
        let mut need_ack = false;
        let mut batch_ticket: Option<Ticket> = None;
        loop {
            match parser.next_with_raw(&mut input) {
                Ok(Some((args, raw))) => {
                    if args.is_empty() {
                        if in_multi.is_some() {
                            pending_multi_raw.extend_from_slice(&raw);
                        } else {
                            let _apply = repl.master_apply_lock.lock();
                            if repl.current_generation() != generation {
                                return Ok(true);
                            }
                            repl_offset = repl.feed_raw_from_master(&raw, repl_db);
                        }
                        continue;
                    }
                    let name = &args[0];

                    // Transaction buffering so MULTI..EXEC applies atomically on the replica.
                    if let Some(queue) = in_multi.as_mut() {
                        if name.eq_ignore_ascii_case(b"EXEC") {
                            let queue = in_multi.take().unwrap();
                            pending_multi_raw.extend_from_slice(&raw);
                            let total_raw = std::mem::take(&mut pending_multi_raw);
                            let ticket = {
                                let _apply = repl.master_apply_lock.lock();
                                if repl.current_generation() != generation {
                                    return Ok(true);
                                }
                                let _guard = MasterLinkGuard::enter();
                                let mut watches = Vec::new();
                                let (reply, ticket) = engine.exec_with(
                                    &queue,
                                    &mut watches,
                                    repl_db,
                                    |cmd| {
                                        if let [n, db_arg] = cmd {
                                            if n.eq_ignore_ascii_case(b"SELECT") {
                                                if let Ok(db) =
                                                    crate::commands::keyspace::database_index(db_arg)
                                                {
                                                    repl_db = db;
                                                    return crate::transaction::Turn::Answered(
                                                        Resp::ok(),
                                                    );
                                                }
                                            }
                                        }
                                        if let [n, ch, msg] = cmd {
                                            if n.eq_ignore_ascii_case(b"PUBLISH") {
                                                repl.deliver_replicated_publish(
                                                    PubSubKind::Channel,
                                                    ch,
                                                    msg,
                                                );
                                                return crate::transaction::Turn::Answered(
                                                    Resp::Integer(0),
                                                );
                                            }
                                            if n.eq_ignore_ascii_case(b"SPUBLISH") {
                                                repl.deliver_replicated_publish(
                                                    PubSubKind::Shard,
                                                    ch,
                                                    msg,
                                                );
                                                return crate::transaction::Turn::Answered(
                                                    Resp::Integer(0),
                                                );
                                            }
                                        }
                                        crate::transaction::Turn::Run(repl_db)
                                    },
                                    REPLAY_NOW,
                                );
                                log_replicated_reply(b"EXEC", &reply);
                                repl_offset = repl.feed_raw_from_master(&total_raw, repl_db);
                                ticket
                            };
                            batch_ticket = batch_ticket.max(ticket);
                        } else {
                            queue.push(args.iter().map(|a| crate::commands::owned(a)).collect());
                            pending_multi_raw.extend_from_slice(&raw);
                        }
                        continue;
                    }

                    if name.eq_ignore_ascii_case(b"MULTI") && args.len() == 1 {
                        in_multi = Some(Vec::new());
                        pending_multi_raw.clear();
                        pending_multi_raw.extend_from_slice(&raw);
                        continue;
                    }

                    let ticket = {
                        let _apply = repl.master_apply_lock.lock();
                        if repl.current_generation() != generation {
                            return Ok(true);
                        }
                        let _guard = MasterLinkGuard::enter();
                        let ticket = if name.eq_ignore_ascii_case(b"REPLCONF")
                            && args.len() >= 2
                            && args[1].eq_ignore_ascii_case(b"GETACK")
                        {
                            need_ack = true;
                            None
                        } else if name.eq_ignore_ascii_case(b"PING") {
                            None
                        } else if name.eq_ignore_ascii_case(b"SELECT") && args.len() == 2 {
                            if let Ok(db) = crate::commands::keyspace::database_index(&args[1]) {
                                repl_db = db;
                            }
                            None
                        } else if name.eq_ignore_ascii_case(b"PUBLISH") && args.len() == 3 {
                            repl.deliver_replicated_publish(
                                PubSubKind::Channel,
                                &args[1],
                                &args[2],
                            );
                            None
                        } else if name.eq_ignore_ascii_case(b"SPUBLISH") && args.len() == 3 {
                            repl.deliver_replicated_publish(
                                PubSubKind::Shard,
                                &args[1],
                                &args[2],
                            );
                            None
                        } else {
                            let (reply, ticket) = engine.execute_replicated_in(repl_db, args);
                            log_replicated_reply(name, &reply);
                            ticket
                        };
                        repl_offset = repl.feed_raw_from_master(&raw, repl_db);
                        ticket
                    };
                    batch_ticket = batch_ticket.max(ticket);
                }
                Ok(None) | Err(ParseError::Incomplete) => break,
                Err(ParseError::Invalid(reason)) => {
                    return Err(io::Error::new(
                        io::ErrorKind::InvalidData,
                        format!("invalid command on replication stream: {reason}"),
                    )
                    .into());
                }
            }
        }

        // Await local WAL durability once per batch off the tokio worker thread
        // before acknowledging the new offset to the primary.
        if batch_ticket.is_some() {
            engine.durable(batch_ticket).await;
        }

        if !repl.update_link(generation, |_, link| {
            link.repl_offset = repl_offset;
            link.repl_db = repl_db;
            link.last_io = Some(last_io);
        }) {
            return Ok(true);
        }

        if need_ack {
            send_ack(&mut stream, repl_offset).await?;
        }

        if input.capacity() - input.len() < 4096 {
            input.reserve(16 * 1024);
        }

        let timeout = Duration::from_secs(repl.repl_timeout().max(1));
        if last_io.elapsed() >= timeout {
            return Err(io::Error::new(
                io::ErrorKind::TimedOut,
                "primary link timed out (repl-timeout)",
            )
            .into());
        }
        let remaining = timeout.saturating_sub(last_io.elapsed());

        tokio::select! {
            biased;
            _ = cancel.changed() => return Ok(true),
            () = engine.lifecycle().stop_requested() => return Ok(true),
            () = tokio::time::sleep(remaining) => {
                return Err(io::Error::new(
                    io::ErrorKind::TimedOut,
                    "primary link timed out (repl-timeout)",
                )
                .into());
            }
            _ = ack_tick.tick() => {
                send_ack(&mut stream, repl_offset).await?;
            }
            read = stream.read_buf(&mut input) => {
                let n = read?;
                if n == 0 {
                    return Ok(true);
                }
                last_io = Instant::now();
            }
        }
    }
}

fn log_replicated_reply(cmd: &[u8], reply: &Resp) {
    match reply {
        Resp::Error(e) => {
            tracing::warn!(
                command = %String::from_utf8_lossy(cmd),
                error = %String::from_utf8_lossy(e),
                "replicated command returned error on replica"
            );
        }
        Resp::Array(items) => {
            for item in items {
                if let Resp::Error(e) = item {
                    tracing::warn!(
                        command = %String::from_utf8_lossy(cmd),
                        error = %String::from_utf8_lossy(e),
                        "replicated transaction subcommand returned error on replica"
                    );
                }
            }
        }
        _ => {}
    }
}

// ---------------------------------------------------------------------------
// Incremental snapshot receiver & atomic generation-checked applier
// ---------------------------------------------------------------------------

/// Accumulates raw snapshot frames with zero per-argument cloning while
/// verifying the leading `CACHYON-SNAPSHOT 1` header (and rejecting Redis RDB
/// `REDIS` magic) as soon as the opening bytes arrive.
struct SnapshotFrameCollector {
    header_checked: bool,
    header_buf: BytesMut,
    header_parser: CommandParser,
    chunks: Vec<Bytes>,
}

impl SnapshotFrameCollector {
    fn new() -> Self {
        SnapshotFrameCollector {
            header_checked: false,
            header_buf: BytesMut::with_capacity(128),
            header_parser: CommandParser::new(),
            chunks: Vec::new(),
        }
    }

    fn push_slice(&mut self, slice: &[u8]) -> Result<(), SyncError> {
        if slice.is_empty() {
            return Ok(());
        }
        if !self.header_checked {
            self.header_buf.extend_from_slice(slice);
            if self.header_buf.len() >= 5 && self.header_buf.starts_with(b"REDIS") {
                return Err(SyncError::IncompatiblePrimary(
                    "primary sent a Redis RDB snapshot (REDIS magic), which is incompatible with Cachyon replication"
                        .to_string(),
                ));
            }
            match self.header_parser.next(&mut self.header_buf) {
                Ok(Some(raw)) => {
                    if raw.len() != 2
                        || raw[0].as_ref() != REPL_SNAPSHOT_MAGIC
                        || raw[1].as_ref() != REPL_SNAPSHOT_VERSION
                    {
                        return Err(SyncError::IncompatiblePrimary(
                            "invalid replication snapshot header (not a Cachyon snapshot)"
                                .to_string(),
                        ));
                    }
                    self.header_checked = true;
                    if !self.header_buf.is_empty() {
                        self.chunks.push(self.header_buf.split().freeze());
                    }
                }
                Ok(None) | Err(ParseError::Incomplete) => {}
                Err(ParseError::Invalid(reason)) => {
                    return Err(io::Error::new(
                        io::ErrorKind::InvalidData,
                        format!("invalid snapshot header record: {reason}"),
                    )
                    .into());
                }
            }
            return Ok(());
        }
        self.chunks.push(Bytes::copy_from_slice(slice));
        Ok(())
    }

    fn finish(self) -> Result<Vec<Bytes>, SyncError> {
        if !self.header_checked {
            return Err(io::Error::new(
                io::ErrorKind::InvalidData,
                "empty replication snapshot",
            )
            .into());
        }
        Ok(self.chunks)
    }
}

/// Apply raw lossless Cachyon snapshot frames atomically onto `engine` only if
/// `expected_generation` is still active, flushing stale keys and libraries,
/// dropping each raw frame as its records are loaded, committing a local
/// journal snapshot (if persistence is enabled) *before* publishing
/// `has_synced = true` / `LinkStatus::Up`, and returning the upstream
/// `repl_db` carried in `REPL-STREAM-DB` (or `None` if generation changed).
fn apply_snapshot_for_generation(
    engine: &Engine,
    expected_generation: u64,
    master_replid: String,
    snapshot_offset: u64,
    mut chunks: Vec<Bytes>,
) -> io::Result<Option<u32>> {
    let repl = engine.replication();
    let mut stream_db: u32 = 0;
    {
        // Lock order: snapshot_cow_lock -> master_apply_lock -> store shards.
        // Holding `_cow_epoch` prevents interleaving with a mid-slice local
        // `Journal::snapshot` or downstream `start_streaming_snapshot`, which
        // would otherwise freeze all of `D_old` into `FrozenDb` and allocate
        // `CowEntry::Absent` for every loaded key.
        let _cow_epoch = engine.store().lock_snapshot_cow();
        let _apply = repl.master_apply_lock.lock();
        if repl.current_generation() != expected_generation {
            return Ok(None);
        }

        let mut library_records: Vec<Bytes> = Vec::new();
        let mut parser = CommandParser::new();
        let mut buf = BytesMut::with_capacity(64 * 1024);

        // Flush and load every shard under one full-store hold so concurrent
        // readers never see a half-loaded state. On any mid-stream error, wipe
        // all shards before returning so no half-loaded state remains visible.
        {
            let store = engine.store();
            let all_shards: Vec<usize> = (0..store.shard_count()).collect();
            let mut hold = store.hold(all_shards);
            hold.each(|_, shard| shard.clear_all());

            let load_res: io::Result<()> = (|| {
                for chunk in chunks.drain(..) {
                    buf.extend_from_slice(&chunk);
                    drop(chunk);
                    loop {
                        match parser.next(&mut buf) {
                            Ok(Some(raw)) => {
                                if raw.is_empty() {
                                    continue;
                                }
                                let record = if raw[0].as_ref() == REPL_SNAPSHOT_ESCAPE {
                                    &raw[1..]
                                } else {
                                    raw
                                };
                                if let [kind, val] = record {
                                    if kind.as_ref() == REPL_SNAPSHOT_STREAM_DB {
                                        if let Ok(db) =
                                            crate::commands::keyspace::database_index(val)
                                        {
                                            stream_db = db;
                                        }
                                        continue;
                                    }
                                    if kind.as_ref() == LIBRARY {
                                        library_records.push(crate::commands::owned(val));
                                        continue;
                                    }
                                }
                                journal::load_record(engine, record)?;
                            }
                            Ok(None) | Err(ParseError::Incomplete) => break,
                            Err(ParseError::Invalid(reason)) => {
                                return Err(io::Error::new(
                                    io::ErrorKind::InvalidData,
                                    format!("invalid snapshot record: {reason}"),
                                ));
                            }
                        }
                    }
                }
                if !buf.is_empty() {
                    return Err(io::Error::new(
                        io::ErrorKind::InvalidData,
                        "truncated replication snapshot",
                    ));
                }
                Ok(())
            })();

            if let Err(err) = load_res {
                hold.each(|_, shard| {
                    shard.clear_all();
                    shard.take_changed();
                    shard.take_expired();
                    shard.take_expired_fields();
                });
                return Err(err);
            }
            // Discard change/expiry flags accumulated during snapshot load.
            hold.each(|_, shard| {
                shard.take_changed();
                shard.take_expired();
                shard.take_expired_fields();
            });
        }

        // Flush existing Lua function libraries (without logging a spurious
        // `FUNCTION FLUSH` record to the old WAL) and restore those from the snapshot.
        {
            let _guard = MasterLinkGuard::enter();
            engine.flush_libraries_for_snapshot();
            for code in &library_records {
                engine.restore_library(code).map_err(|e| {
                    io::Error::new(
                        io::ErrorKind::InvalidData,
                        format!("cannot restore function library from snapshot: {e:?}"),
                    )
                })?;
            }
        }

        // Reset backlog at `snapshot_offset`, evict any stale downstream
        // replicas, and record `replica_db` before releasing locks.
        repl.reset_after_full_resync(snapshot_offset);
        repl.hot.replica_db.store(stream_db, Ordering::Release);
    }

    // If the replica has local persistence enabled, compact a fresh snapshot
    // and propagate any I/O error *before* publishing `has_synced = true` and
    // `LinkStatus::Up`, so a crash or promotion after `master_link_status:up`
    // always recovers the synced dataset and failed disk writes never allow
    // live deltas to append onto an older WAL.
    if let Some(j) = engine.journal() {
        if repl.current_generation() != expected_generation {
            return Ok(None);
        }
        j.snapshot(engine.store())?;
    }

    let _apply = repl.master_apply_lock.lock();
    if !repl.update_link(expected_generation, |state, link| {
        state.master_replid = master_replid;
        link.repl_offset = snapshot_offset;
        link.repl_db = stream_db;
        link.has_synced = true;
        link.link_status = LinkStatus::Up;
        link.last_io = Some(Instant::now());
        link.link_down_since = None;
        link.last_error = None;
    }) {
        return Ok(None);
    }

    Ok(Some(stream_db))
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

async fn read_more<S: AsyncRead + Unpin>(
    stream: &mut S,
    input: &mut BytesMut,
    engine: &Engine,
    cancel: &mut watch::Receiver<bool>,
    eof_msg: &'static str,
) -> io::Result<Option<usize>> {
    if input.capacity() - input.len() < 4096 {
        input.reserve(16 * 1024);
    }
    let timeout = Duration::from_secs(engine.replication().repl_timeout().max(1));
    let n = tokio::select! {
        biased;
        _ = cancel.changed() => return Ok(None),
        () = engine.lifecycle().stop_requested() => return Ok(None),
        res = tokio::time::timeout(timeout, stream.read_buf(input)) => {
            res.map_err(|_| io::Error::new(io::ErrorKind::TimedOut, "primary read timed out (repl-timeout)"))??
        }
    };
    if n == 0 {
        return Err(io::Error::new(io::ErrorKind::UnexpectedEof, eof_msg));
    }
    Ok(Some(n))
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
                if read_more(
                    stream,
                    input,
                    engine,
                    cancel,
                    "primary closed connection during handshake",
                )
                .await?
                .is_none()
                {
                    return Ok(None);
                }
            }
            Err(ParseError::Invalid(reason)) => {
                return Err(io::Error::new(io::ErrorKind::InvalidData, reason));
            }
        }
    }
}

/// Read one CRLF-terminated header line from `input`/`stream` (ignoring
/// leading `\n` keepalive bytes).
async fn read_header_line<S: AsyncRead + Unpin>(
    stream: &mut S,
    input: &mut BytesMut,
    engine: &Engine,
    cancel: &mut watch::Receiver<bool>,
) -> io::Result<Option<Vec<u8>>> {
    loop {
        while input.first() == Some(&b'\n') {
            input.advance(1);
        }
        if let Some(pos) = input.windows(2).position(|w| w == b"\r\n") {
            let line = input[..pos].to_vec();
            input.advance(pos + 2);
            return Ok(Some(line));
        }
        if input.len() > 128 {
            return Err(io::Error::new(
                io::ErrorKind::InvalidData,
                "snapshot header line too long",
            ));
        }
        if read_more(
            stream,
            input,
            engine,
            cancel,
            "EOF while reading snapshot header",
        )
        .await?
        .is_none()
        {
            return Ok(None);
        }
    }
}

/// Read exact `len` bytes from `input`/`stream` in bounded slices, feeding
/// each slice into `on_bytes` without ever pre-allocating `len` bytes.
async fn read_exact_streaming<S: AsyncRead + Unpin>(
    stream: &mut S,
    input: &mut BytesMut,
    engine: &Engine,
    cancel: &mut watch::Receiver<bool>,
    mut remaining: usize,
    mut on_bytes: impl FnMut(&[u8]) -> Result<(), SyncError>,
) -> Result<bool, SyncError> {
    while remaining > 0 {
        if !input.is_empty() {
            let take = input.len().min(remaining);
            on_bytes(&input[..take])?;
            input.advance(take);
            remaining -= take;
            continue;
        }
        if read_more(
            stream,
            input,
            engine,
            cancel,
            "EOF while reading snapshot payload",
        )
        .await?
        .is_none()
        {
            return Ok(false);
        }
    }
    Ok(true)
}

/// Read either Cachyon's chunk-streamed snapshot (`$CACHYON-STREAM\r\n` +
/// `$<chunk_len>\r\n<bytes>` ... `$0\r\n`) or a length-prefixed snapshot
/// (`$<len>\r\n<bytes>`), rejecting Redis RDB (`REDIS` magic) and Redis
/// diskless (`$EOF:...`) immediately without trusting untrusted lengths.
/// Per-frame length is capped at [`MAX_SNAPSHOT_FRAME_BYTES`] (64 MiB), with
/// no hard total snapshot cap so large datasets replicate seamlessly.
async fn read_snapshot_stream<S: AsyncRead + Unpin>(
    stream: &mut S,
    input: &mut BytesMut,
    engine: &Engine,
    cancel: &mut watch::Receiver<bool>,
) -> Result<Option<Vec<Bytes>>, SyncError> {
    let Some(line) = read_header_line(stream, input, engine, cancel).await? else {
        return Ok(None);
    };

    if line.starts_with(b"$EOF:") {
        return Err(SyncError::IncompatiblePrimary(
            "primary sent Redis diskless RDB stream ($EOF:...), which is incompatible with Cachyon replication"
                .to_string(),
        ));
    }

    let mut collector = SnapshotFrameCollector::new();

    if line == REPL_STREAM_HEADER {
        loop {
            let Some(chunk_hdr) = read_header_line(stream, input, engine, cancel).await? else {
                return Ok(None);
            };
            if chunk_hdr.first() != Some(&b'$') {
                return Err(io::Error::new(
                    io::ErrorKind::InvalidData,
                    format!(
                        "expected snapshot chunk length header, got {:?}",
                        String::from_utf8_lossy(&chunk_hdr)
                    ),
                )
                .into());
            }
            let chunk_len: usize = std::str::from_utf8(&chunk_hdr[1..])
                .ok()
                .and_then(|s| s.parse().ok())
                .ok_or_else(|| {
                    io::Error::new(io::ErrorKind::InvalidData, "invalid snapshot chunk length")
                })?;
            if chunk_len == 0 {
                break;
            }
            if chunk_len > MAX_SNAPSHOT_FRAME_BYTES {
                return Err(io::Error::new(
                    io::ErrorKind::InvalidData,
                    format!(
                        "snapshot chunk length {chunk_len} exceeds cap {MAX_SNAPSHOT_FRAME_BYTES}"
                    ),
                )
                .into());
            }
            let ok = read_exact_streaming(stream, input, engine, cancel, chunk_len, |slice| {
                collector.push_slice(slice)
            })
            .await?;
            if !ok {
                return Ok(None);
            }
        }
        return Ok(Some(collector.finish()?));
    }

    if line.first() != Some(&b'$') {
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            format!(
                "expected bulk length header after FULLRESYNC, got {:?}",
                String::from_utf8_lossy(&line)
            ),
        )
        .into());
    }
    let len: usize = std::str::from_utf8(&line[1..])
        .ok()
        .and_then(|s| s.parse().ok())
        .ok_or_else(|| io::Error::new(io::ErrorKind::InvalidData, "invalid bulk length"))?;

    // Inspect the leading 5 bytes first (without allocating `len`) so a real
    // Redis RDB payload (`REDIS...`) is detected immediately even if huge.
    let probe_len = len.min(5);
    let mut probe = Vec::with_capacity(probe_len);
    let ok = read_exact_streaming(stream, input, engine, cancel, probe_len, |slice| {
        probe.extend_from_slice(slice);
        Ok(())
    })
    .await?;
    if !ok {
        return Ok(None);
    }
    if probe.starts_with(b"REDIS") {
        return Err(SyncError::IncompatiblePrimary(
            "primary sent a Redis RDB snapshot (REDIS magic), which is incompatible with Cachyon replication"
                .to_string(),
        ));
    }
    collector.push_slice(&probe)?;
    let ok = read_exact_streaming(stream, input, engine, cancel, len - probe_len, |slice| {
        collector.push_slice(slice)
    })
    .await?;
    if !ok {
        return Ok(None);
    }
    Ok(Some(collector.finish()?))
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
        assert_eq!(
            b.read_chunk(0, 100),
            BacklogRead::Data(Bytes::from_static(b"abcdef"), 6)
        );
        assert_eq!(
            b.read_chunk(2, 3),
            BacklogRead::Data(Bytes::from_static(b"cde"), 5)
        );
        assert_eq!(b.read_chunk(6, 10), BacklogRead::UpToDate);

        // Wrap around: write 7 more bytes "ghijklm" -> total 13, last 10 kept: "defghijklm" (offsets 3..13).
        assert_eq!(b.write(b"ghijklm"), 13);
        assert_eq!(b.first_byte_offset(), 4);
        assert_eq!(b.histlen, 10);
        assert_eq!(b.can_partial_resync(3), None);
        assert_eq!(b.can_partial_resync(4), Some(3));
        assert_eq!(b.can_partial_resync(14), Some(13));
        assert_eq!(b.read_chunk(2, 10), BacklogRead::Evicted);
        assert_eq!(
            b.read_chunk(3, 100),
            BacklogRead::Data(Bytes::from_static(b"defghijklm"), 13)
        );
        assert_eq!(
            b.read_chunk(5, 4),
            BacklogRead::Data(Bytes::from_static(b"fghi"), 9)
        );

        // Resize smaller (5 bytes) preserves trailing "ijklm" (offsets 8..13).
        b.resize(5);
        assert_eq!(b.first_byte_offset(), 9);
        assert_eq!(b.histlen, 5);
        assert_eq!(b.read_chunk(7, 10), BacklogRead::Evicted);
        assert_eq!(
            b.read_chunk(8, 10),
            BacklogRead::Data(Bytes::from_static(b"ijklm"), 13)
        );

        // Resize larger (20 bytes) preserves existing 5 bytes.
        b.resize(20);
        assert_eq!(b.first_byte_offset(), 9);
        assert_eq!(b.histlen, 5);
        assert_eq!(
            b.read_chunk(8, 10),
            BacklogRead::Data(Bytes::from_static(b"ijklm"), 13)
        );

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
    fn backlog_grows_incrementally_without_overshooting_capacity() {
        let cap = 256 * 1024;
        let mut b = Backlog::new(cap);
        b.activate();
        assert_eq!(b.buf.capacity(), 0);
        assert_eq!(b.first_byte_offset(), 1);

        // Small write allocates 64 KiB, not the full 256 KiB capacity.
        let small: Vec<u8> = (0..1024).map(|i| (i % 251) as u8).collect();
        assert_eq!(b.write(&small), 1024);
        assert_eq!(b.buf.capacity(), 64 * 1024);
        assert_eq!(
            b.read_chunk(0, 1024),
            BacklogRead::Data(Bytes::from(small.clone()), 1024)
        );

        // reset_active preserves offset semantics without pre-allocating full capacity.
        b.reset_active(5000);
        assert_eq!(b.first_byte_offset(), 5001);
        assert_eq!(b.write(&small[..100]), 5100);
        assert_eq!(b.first_byte_offset(), 5001);
        assert_eq!(
            b.read_chunk(5000, 100),
            BacklogRead::Data(Bytes::copy_from_slice(&small[..100]), 5100)
        );

        // Fill up to and wrap past capacity in chunks: Vec must never overshoot `cap`.
        let mut expected = small[..100].to_vec();
        for chunk_idx in 0..9u8 {
            let chunk = vec![chunk_idx.wrapping_add(1); 32 * 1024];
            b.write(&chunk);
            expected.extend_from_slice(&chunk);
        }
        assert_eq!(b.buf.capacity(), cap);
        assert_eq!(b.buf.len(), cap);
        assert_eq!(b.histlen, cap);

        let tail = &expected[expected.len() - cap..];
        let oldest = b.oldest_offset();
        assert_eq!(b.read_chunk(oldest - 1, 16), BacklogRead::Evicted);
        assert_eq!(
            b.read_chunk(oldest, cap),
            BacklogRead::Data(Bytes::copy_from_slice(tail), b.current_offset)
        );

        // Resizing smaller and larger preserves exact trailing bytes without overshooting.
        let half = 128 * 1024;
        b.resize(half);
        assert_eq!(b.buf.capacity(), half);
        assert_eq!(b.histlen, half);
        assert_eq!(
            b.read_chunk(b.oldest_offset(), half),
            BacklogRead::Data(Bytes::copy_from_slice(&tail[cap - half..]), b.current_offset)
        );

        let larger = 512 * 1024;
        b.resize(larger);
        assert_eq!(b.buf.capacity(), half);
        assert_eq!(b.histlen, half);
        assert_eq!(
            b.read_chunk(b.oldest_offset(), half),
            BacklogRead::Data(Bytes::copy_from_slice(&tail[cap - half..]), b.current_offset)
        );
    }

    #[test]
    fn backlog_sync_buffer_captures_writes_beyond_ring_capacity() {
        let mut b = Backlog::new(8);
        b.activate();
        b.attach_sync_buffer(1, 64, None);

        // Write 26 bytes (> ring capacity of 8, so offset 0 is evicted from ring).
        let data: Vec<u8> = (b'a'..=b'z').collect();
        assert_eq!(b.write(&data), 26);
        assert_eq!(b.read_chunk(0, 100), BacklogRead::Evicted);

        // Sync buffer retained all 26 bytes and hands off cleanly at offset 26.
        assert_eq!(
            b.drain_sync_buffer(1),
            SyncBufferDrain::Bytes(Bytes::from(data))
        );
        assert_eq!(b.drain_sync_buffer(1), SyncBufferDrain::Done(26));
        assert_eq!(b.read_chunk(26, 100), BacklogRead::UpToDate);

        // Overflowing the sync buffer limit returns Overflowed.
        b.attach_sync_buffer(2, 4, None);
        assert_eq!(b.write(b"12345"), 31);
        assert_eq!(b.drain_sync_buffer(2), SyncBufferDrain::Overflowed);
    }

    #[test]
    fn full_sync_rate_limiter_enforces_burst_and_refills() {
        let repl = Replication::new(4);
        let t0 = Instant::now();
        for _ in 0..FULL_SYNC_BURST_LIMIT {
            assert!(repl.try_acquire_full_sync_slot_at(t0));
        }
        assert!(!repl.try_acquire_full_sync_slot_at(t0 + Duration::from_secs(1)));
        assert!(repl.try_acquire_full_sync_slot_at(t0 + FULL_SYNC_WINDOW));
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
        repl.reset_after_full_resync(420);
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
        assert!(repl.is_streaming());
        let state = repl.role.lock();
        assert_eq!(state.master_replid2, primary_id);
        assert_eq!(state.second_repl_offset, 421);
        assert_ne!(state.master_replid, primary_id);
        assert_eq!(state.master_replid.len(), 40);
        assert_eq!(repl.master_offset(), 420);
    }

    #[test]
    fn stale_generation_snapshot_does_not_overwrite_promoted_master() {
        let engine = Engine::new(crate::store::Store::new(4));
        let repl = engine.replication();

        // Start as a replica (gen 1), then promote to master (gen 2) and write a key.
        repl.set_replicaof("127.0.0.1".into(), 6379);
        let stale_gen = repl.current_generation();
        repl.promote_to_master();
        assert_eq!(
            engine.execute(&[
                Bytes::from_static(b"SET"),
                Bytes::from_static(b"promoted_key"),
                Bytes::from_static(b"keep_me"),
            ]),
            Resp::ok()
        );

        // An in-flight snapshot belonging to `stale_gen` must be ignored without clearing data.
        let mut collector = SnapshotFrameCollector::new();
        let mut raw = Vec::new();
        encode_resp_command(&mut raw, &[REPL_SNAPSHOT_MAGIC, REPL_SNAPSHOT_VERSION]);
        encode_resp_command(
            &mut raw,
            &[b"SET".as_slice(), b"old_master_key", b"stale"],
        );
        collector.push_slice(&raw).unwrap();
        let chunks = collector.finish().unwrap();

        let applied = apply_snapshot_for_generation(
            &engine,
            stale_gen,
            random_replid(),
            100,
            chunks,
        )
        .unwrap();
        assert!(applied.is_none());
        assert_eq!(
            engine.execute(&[
                Bytes::from_static(b"GET"),
                Bytes::from_static(b"promoted_key"),
            ]),
            Resp::bulk("keep_me")
        );
        assert_eq!(
            engine.execute(&[
                Bytes::from_static(b"GET"),
                Bytes::from_static(b"old_master_key"),
            ]),
            Resp::Null
        );
    }

    #[test]
    fn promote_on_standalone_master_leaves_hooks_inactive() {
        let engine = Arc::new(Engine::new(crate::store::Store::new(4)));
        engine.replication().attach_engine(&engine);
        assert!(!engine.store().hooks_active());
        engine.replication().promote_to_master();
        assert!(!engine.store().hooks_active());
        assert!(!engine.replication().is_streaming());
    }

    #[test]
    fn warden_quorum_lease_arm_expire_fence_and_epoch_rules() {
        let repl = Replication::new(4);
        assert!(!repl.write_guard_active());
        assert!(!repl.warden_lease_active());
        assert!(!repl.is_warden_fenced());

        // Single Warden renewal below quorum=2 must NOT arm fencing yet.
        assert_eq!(
            repl.cmd_replconf(
                None,
                &[
                    Bytes::from_static(b"WARDEN-LEASE"),
                    Bytes::from_static(b"w1"),
                    Bytes::from_static(b"0"),
                    Bytes::from_static(b"2"),
                    Bytes::from_static(b"120"),
                ],
            ),
            Ok(Resp::ok())
        );
        assert!(!repl.warden_lease_active());
        assert!(!repl.write_guard_active());

        // Second distinct Warden satisfies quorum=2 -> lease armed, writes allowed.
        assert_eq!(
            repl.cmd_replconf(
                None,
                &[
                    Bytes::from_static(b"WARDEN-LEASE"),
                    Bytes::from_static(b"w2"),
                    Bytes::from_static(b"0"),
                    Bytes::from_static(b"2"),
                    Bytes::from_static(b"120"),
                ],
            ),
            Ok(Resp::ok())
        );
        assert!(repl.warden_lease_active());
        assert!(repl.write_guard_active());
        assert!(!repl.is_warden_fenced());
        assert_eq!(repl.write_refusal_for_write(), None);
        // Healthy Warden-armed fast path allows reads and writes without calling command::describe.
        assert_eq!(
            repl.write_refusal_fast(
                &[Bytes::from_static(b"SET"), Bytes::from_static(b"k"), Bytes::from_static(b"v")],
                Instant::now()
            ),
            None
        );

        // Minority renewal (only w1 keeps renewing while w2 stops) must NOT extend
        // the quorum deadline past w2's expiration.
        std::thread::sleep(Duration::from_millis(70));
        assert_eq!(
            repl.cmd_replconf(
                None,
                &[
                    Bytes::from_static(b"WARDEN-LEASE"),
                    Bytes::from_static(b"w1"),
                    Bytes::from_static(b"0"),
                    Bytes::from_static(b"2"),
                    Bytes::from_static(b"500"),
                ],
            ),
            Ok(Resp::ok())
        );
        std::thread::sleep(Duration::from_millis(80));
        // w2's 120ms lease has now expired even though w1 renewed for 500ms -> FENCED!
        assert!(repl.is_warden_fenced());
        assert_eq!(
            repl.write_refusal_for_write(),
            Some(Resp::error(WARDEN_FENCED_ERROR))
        );
        // Reads and unknown commands are still passed through while fenced.
        assert_eq!(
            repl.write_refusal_fast(
                &[Bytes::from_static(b"GET"), Bytes::from_static(b"k")],
                Instant::now()
            ),
            None
        );
        assert_eq!(
            repl.write_refusal_fast(&[Bytes::from_static(b"NOSUCHCMD")], Instant::now()),
            None
        );
        // Writes are refused with READONLY.
        assert_eq!(
            repl.write_refusal_fast(
                &[
                    Bytes::from_static(b"SET"),
                    Bytes::from_static(b"k"),
                    Bytes::from_static(b"v"),
                ],
                Instant::now()
            ),
            Some(Resp::error(WARDEN_FENCED_ERROR))
        );

        // Active WARDEN-FENCE advances epoch to 2 and rejects stale epoch 1 renewals.
        assert_eq!(
            repl.cmd_replconf(
                None,
                &[
                    Bytes::from_static(b"WARDEN-FENCE"),
                    Bytes::from_static(b"2"),
                ],
            ),
            Ok(Resp::ok())
        );
        assert!(repl.is_warden_fenced());
        assert!(matches!(
            repl.cmd_replconf(
                None,
                &[
                    Bytes::from_static(b"WARDEN-LEASE"),
                    Bytes::from_static(b"w1"),
                    Bytes::from_static(b"1"),
                    Bytes::from_static(b"2"),
                    Bytes::from_static(b"500"),
                ],
            ),
            Err(Resp::Error(e)) if e.starts_with(b"ERR stale warden lease epoch")
        ));

        // WARDEN-LEASE OFF disarms fencing and clears hot write_guard.
        assert_eq!(
            repl.cmd_replconf(
                None,
                &[
                    Bytes::from_static(b"WARDEN-LEASE"),
                    Bytes::from_static(b"OFF"),
                ],
            ),
            Ok(Resp::ok())
        );
        assert!(!repl.warden_lease_active());
        assert!(!repl.write_guard_active());
        assert!(!repl.is_warden_fenced());
    }
}
