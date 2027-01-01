//! On-disk persistence primitives: a write-ahead log, replay, and snapshots.
//!
//! Nothing here knows about the engine. A *record* is one command, a non-empty
//! list of byte strings, stored as a RESP array of bulk strings; a file is
//! records back to back with nothing in between.
//!
//! # Pieces
//!
//! * [`Wal`] — an append-only log with group commit. [`Wal::submit`] fixes a
//!   record's position in the log and returns a [`Ticket`]; [`Wal::wait`]
//!   blocks until that record is written to the file (under
//!   [`FsyncPolicy::EverySec`]) or written and fsynced (under
//!   [`FsyncPolicy::Always`]). The first waiter whose record is not yet
//!   written writes everything pending itself, for all waiters (the leader);
//!   the others wait for it. A background thread writes records nobody
//!   waits for and keeps the `EverySec` fsync timer. [`Wal::append`] is
//!   submit and wait together.
//! * [`replay`] — read a file of records in order; [`truncate_to`] — cut a torn
//!   tail off before appending again.
//! * [`SnapshotWriter`] / [`load_snapshot`] — a file of records that appears
//!   atomically (temp file, fsync, rename, directory fsync).
//! * [`DataDir`] — the three above combined into the crash-safe "snapshot, then
//!   drop the log records it covers" sequence described below. Most callers
//!   want only this.
//!
//! # Ordering guarantee
//!
//! Records reach the file in the order `submit` accepted them, and each record
//! is contiguous. If one `submit`/`append` call returned before another began,
//! the first record precedes the second. Calls that overlap in time are ordered
//! by which took the log's internal lock first; that order is arbitrary but is
//! the same for the file and for the tickets (a smaller ticket is earlier in
//! the file). A caller that needs log order to match the order in which it
//! applied commands to its own state must therefore call `submit` while still
//! holding whatever lock ordered the apply (for Cachyon: the shard lock), then
//! release that lock and only then call `wait`, so the fsync is shared with
//! other writers rather than serialised behind the lock.
//!
//! [`Wal::submit_to`] is the cheap form for records that need only be
//! ordered within a group: it puts the record in one of [`LANES`] staging
//! buffers under that lane's own lock, so submitters to different lanes
//! never contend, and whoever writes next moves every lane to the file in
//! one batch. Records of one lane keep their order; a plain `submit` (and
//! `sync`, `rotate`) is ordered against every lane as above; records of
//! different lanes in between may land in either order. Tickets never
//! decrease in file order, but lane records written in the same batch share
//! one.
//!
//! # Failure model
//!
//! The log is fail-stop. The first failed write or fsync poisons it for good:
//! every caller waiting on a record that was not yet durable gets the error,
//! and every later `submit`, `append`, `sync` and `rotate` gets it too. There
//! is no retry, because after a failed fsync the kernel may have dropped the
//! dirty pages and a second fsync can report success for data that is gone.
//! A record whose append returned an error may or may not be in the file after
//! a restart; a record whose append (or `wait`) returned `Ok` under `Always` is.
//! Under `EverySec` an `Ok` means "accepted": up to about a second of accepted
//! records can be lost to a power failure (not to a mere process crash once
//! they are written, which happens immediately), and an I/O error is reported
//! by whichever call comes next.
//!
//! # Snapshot + log: the crash-safe sequence
//!
//! Log records are commands, and commands such as `INCR` are not idempotent, so
//! after a restart each one must be applied exactly once: never on top of a
//! snapshot that already contains its effect. A single log file that is
//! truncated after the snapshot is renamed cannot give that (a crash between
//! the two steps replays the whole old log onto the new snapshot). Instead the
//! log is a series of *generation* files, `wal-<generation>.log`, and the
//! snapshot's header names the first generation that is **not** contained in
//! it. That generation number is the marker; [`DataDir`] manages it and the
//! caller never sees it.
//!
//! Taking a snapshot ([`DataDir::begin_snapshot`] or the two-phase
//! `prepare_snapshot` -> `enqueue_cut` -> `finish`, then [`Snapshot::write`] /
//! [`Snapshot::write_chunk`], then [`Snapshot::commit`]); `G` is the
//! generation being appended to beforehand:
//!
//! 1. **Prepare & Cut.** Under the two-phase path used by background
//!    compaction, `prepare_snapshot` reserves generation `G+1`, creates the
//!    empty `wal-(G+1)` and directory-syncs it, and creates `snapshot.resp.tmp`
//!    with its header — all outside every shard lock while `wal-G` continues
//!    taking appends. `enqueue_cut` then runs under all shard locks with zero
//!    disk I/O, queuing the rotation in memory so every pre-cut record stays in
//!    `<= G` and every post-cut record goes to `G+1`; `finish` waits outside
//!    the shard locks for the WAL writer to fsync `wal-G` and switch to the
//!    pre-opened `wal-(G+1)`. ([`DataDir::begin_snapshot`] performs those
//!    steps synchronously in one call.) **The caller must make the snapshot
//!    contain exactly the effects of the records accepted before the cut**:
//!    call `enqueue_cut` (or `begin_snapshot`) while holding a lock that
//!    excludes all `submit` calls (all shard locks), and capture or pin the
//!    state to dump before releasing it. This module cannot check that.
//! 2. **Write** the records to `snapshot.resp.tmp` with a header naming
//!    generation `G+1` and a footer holding the record count (data records
//!    that would look like the footer are escaped), then fsync it.
//! 3. **Publish**: rename it over `snapshot.resp`, fsync the directory.
//! 4. **Discard**: delete every `wal-g` with `g <= G`.
//!
//! Startup ([`DataDir::open`]) does, in this order:
//!
//! * delete `snapshot.resp.tmp` if present (never read it);
//! * load `snapshot.resp` if present and take `S` from its header (no
//!   snapshot: `S = 0`); a snapshot without a valid header and footer is an
//!   error, since a published snapshot is never partial;
//! * delete every `wal-g` with `g < S`;
//! * replay every `wal-g` with `g >= S` in ascending order. A torn final record
//!   is accepted, and truncated away, only where a crash can leave one: in a
//!   file that no later non-empty generation follows (including `wal-G` when
//!   `wal-(G+1)` was already pre-created by `prepare_snapshot` and is still
//!   empty). Anything else is an error;
//! * append to the highest generation present (or a new `wal-S`).
//!
//! What a crash at each point leaves, and why startup recovers it:
//!
//! | Crash                              | On disk                                                   | Startup                                               |
//! |------------------------------------|-----------------------------------------------------------|-------------------------------------------------------|
//! | after `prepare_snapshot`, pre-cut  | old snapshot `S`, `wal-S..=G` (may have torn tail), empty `wal-(G+1)`, `.tmp` | `.tmp` deleted; torn tail on `wal-G` cut; full state  |
//! | during cut or step 2               | old snapshot `S`, `wal-S..=G`, `wal-(G+1)`, partial `.tmp`| `.tmp` deleted; old snapshot + all logs: full state   |
//! | in step 3, rename not yet durable  | either the row above or the row below                     | either is complete and correct                        |
//! | after step 3, before/during step 4 | new snapshot `G+1`, some `wal-g <= G`                     | those logs deleted unread; new snapshot + `wal-(G+1)` |
//! | after step 4                       | new snapshot `G+1`, `wal-(G+1)`                           | new snapshot + `wal-(G+1)`                            |
//!
//! A snapshot that fails or is dropped after step 1 leaves the log cut in two
//! files; that is the first row, and the next snapshot simply covers both.
//!
//! # Checksums and V1 compatibility
//!
//! Every new record written by [`Wal`], [`SnapshotWriter`] or [`SnapshotChunk`]
//! carries a 19-byte ASCII prefix `!<16-lowercase-hex-xxh3_64>\r\n` immediately
//! before `*<N>\r\n...`, where the 64-bit XXH3 hash covers the exact encoded
//! RESP record bytes. [`replay`] verifies the checksum of every `!` record while
//! continuing to accept legacy V1 un-checksummed `*` records; [`load_snapshot`]
//! writes V2 (`"2"`) snapshots and requires every record inside a V2 snapshot
//! (header, body records, footer) to carry a valid `!` checksum frame while
//! continuing to accept legacy V1 (`"1"`) snapshots cleanly. A tail of garbage
//! that is not a valid `!` or `*` prefix is reported as corruption rather than
//! repaired.

use crate::resp::{self, ParseError};
use bytes::Bytes;
use parking_lot::{Condvar, Mutex, MutexGuard};
use std::collections::VecDeque;
use std::fmt;
use std::fs::{self, File, OpenOptions, TryLockError};
use std::io::{self, BufWriter, Read, Write};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{mpsc, Arc};
use std::thread::{self, JoinHandle};
use std::time::{Duration, Instant};

/// How long `EverySec` lets written records sit before fsyncing them.
const SYNC_INTERVAL: Duration = Duration::from_secs(1);
/// `submit` blocks while more than this many bytes are waiting for the writer,
/// so a slow disk slows clients down instead of growing the queue without bound.
const MAX_QUEUED_BYTES: usize = 64 * 1024 * 1024;
/// How much `replay` reads at a time, at least.
const READ_CHUNK: usize = 64 * 1024;

const SNAPSHOT_FILE: &str = "snapshot.resp";
const LOCK_FILE: &str = "LOCK";
const SNAPSHOT_MAGIC: &[u8] = b"CACHYON-SNAPSHOT";
const SNAPSHOT_END: &[u8] = b"CACHYON-SNAPSHOT-END";
/// Prefixed to a data record whose first element is [`SNAPSHOT_END`] or this
/// marker, so that no data record can ever be read as the footer.
const SNAPSHOT_ESCAPE: &[u8] = b"CACHYON-SNAPSHOT-ESCAPED";
const SNAPSHOT_VERSION_V1: &[u8] = b"1";
const SNAPSHOT_VERSION_V2: &[u8] = b"2";

/// Byte length of the V2 per-record checksum header `!<16-lowercase-hex>\r\n`.
const CHECKSUM_FRAME_LEN: usize = 19;
/// Non-blocking WAL writeback window (`2 MiB`) so dirty pages never pile up into
/// 100+ MiB cliffs before `fdatasync` or `Item::Rotate`.
const WAL_WRITEBACK_WINDOW: u64 = 2 * 1024 * 1024;
/// Step size (`32 MiB`) for incrementally truncating retired WAL files before
/// unlinking them in [`Snapshot::commit`].
const WAL_TRUNCATE_STEP: u64 = 32 * 1024 * 1024;

// ---------------------------------------------------------------------------
// Errors and small helpers
// ---------------------------------------------------------------------------

/// The payload of the [`io::ErrorKind::InvalidData`] errors this module returns
/// when a file is not a valid sequence of records. Get it with [`corruption`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Corruption {
    /// The damaged file.
    pub path: PathBuf,
    /// Offset of the first record that could not be read.
    pub offset: u64,
    /// What was wrong.
    pub reason: String,
}

impl fmt::Display for Corruption {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(
            f,
            "{} is corrupt at byte {}: {}",
            self.path.display(),
            self.offset,
            self.reason
        )
    }
}

impl std::error::Error for Corruption {}

/// If `err` reports a corrupt file (as opposed to an I/O failure), say where.
pub fn corruption(err: &io::Error) -> Option<&Corruption> {
    err.get_ref()?.downcast_ref()
}

fn corrupt(path: &Path, offset: u64, reason: impl Into<String>) -> io::Error {
    io::Error::new(
        io::ErrorKind::InvalidData,
        Corruption {
            path: path.to_path_buf(),
            offset,
            reason: reason.into(),
        },
    )
}

/// `io::Error` cannot be cloned; this keeps enough to hand the same failure to
/// every caller that has to hear about it.
#[derive(Debug, Clone)]
struct Failure {
    kind: io::ErrorKind,
    message: String,
}

impl Failure {
    fn of(err: &io::Error) -> Failure {
        Failure {
            kind: err.kind(),
            message: err.to_string(),
        }
    }

    fn to_error(&self) -> io::Error {
        io::Error::new(
            self.kind,
            format!("write-ahead log failed: {}", self.message),
        )
    }
}

fn closed_error() -> io::Error {
    io::Error::new(io::ErrorKind::BrokenPipe, "write-ahead log is closed")
}

fn parent_dir(path: &Path) -> &Path {
    match path.parent() {
        Some(p) if !p.as_os_str().is_empty() => p,
        _ => Path::new("."),
    }
}

/// Make a create, rename or delete inside `dir` durable.
fn sync_dir(dir: &Path) -> io::Result<()> {
    #[cfg(unix)]
    {
        File::open(dir)?.sync_all()?;
    }
    #[cfg(not(unix))]
    {
        // Directories cannot be opened for syncing here; the rename itself is
        // the best that can be done.
        let _ = dir;
    }
    #[cfg(test)]
    trace::record(trace::Event::SyncDir(dir.to_path_buf()));
    Ok(())
}

/// Fsync a file other than the log (the log's sink fsyncs itself). `path`
/// names it for the test trace only.
fn sync_file(file: &File, path: &Path) -> io::Result<()> {
    file.sync_all()?;
    #[cfg(test)]
    trace::record(trace::Event::SyncFile(path.to_path_buf()));
    #[cfg(not(test))]
    let _ = path;
    Ok(())
}

/// Create `dir` and any missing ancestors, and make each creation durable by
/// fsyncing the directory that received the new entry.
fn create_dir_durable(dir: &Path) -> io::Result<()> {
    let mut missing = Vec::new();
    let mut current = dir;
    loop {
        match fs::metadata(current) {
            Ok(_) => break,
            Err(e) if e.kind() == io::ErrorKind::NotFound => {
                missing.push(current);
                match current.parent() {
                    Some(parent) if !parent.as_os_str().is_empty() => current = parent,
                    _ => break,
                }
            }
            Err(e) => return Err(e),
        }
    }
    fs::create_dir_all(dir)?;
    // Outermost first, so each entry is durable before anything below it.
    for created in missing.iter().rev() {
        sync_dir(parent_dir(created))?;
    }
    Ok(())
}

/// Test-only record of the durability-relevant steps taken outside the log
/// sink, so tests can check that none is skipped or reordered.
#[cfg(test)]
mod trace {
    use parking_lot::Mutex;
    use std::path::{Path, PathBuf};

    #[derive(Debug, Clone, PartialEq, Eq)]
    pub(super) enum Event {
        SyncFile(PathBuf),
        SyncDir(PathBuf),
        Rename(PathBuf),
    }

    impl Event {
        fn path(&self) -> &Path {
            match self {
                Event::SyncFile(p) | Event::SyncDir(p) | Event::Rename(p) => p,
            }
        }
    }

    static EVENTS: Mutex<Vec<Event>> = Mutex::new(Vec::new());

    pub(super) fn record(event: Event) {
        EVENTS.lock().push(event);
    }

    /// Take the events whose path is inside `root` (tests run in parallel and
    /// each uses its own directory).
    pub(super) fn take(root: &Path) -> Vec<Event> {
        let mut events = EVENTS.lock();
        let (mine, others): (Vec<_>, Vec<_>) =
            events.drain(..).partition(|e| e.path().starts_with(root));
        *events = others;
        mine
    }
}

/// Check that `replay` would read `record` back.
fn check_parts<B: AsRef<[u8]>>(record: &[B]) -> io::Result<()> {
    let bad = |msg: &str| Err(io::Error::new(io::ErrorKind::InvalidInput, msg.to_string()));
    if record.is_empty() {
        return bad("a record needs at least one element");
    }
    // `replay` reads records with the command parser, so the limits are the
    // ones a client's command is held to: anything the server accepted can be
    // logged and read back.
    if record.len() as u64 > resp::MAX_COMMAND_ARGS {
        return bad("a record has too many elements");
    }
    if record.iter().any(|part| part.as_ref().len() > resp::MAX_BULK_LEN) {
        return bad("a record element is too large");
    }
    Ok(())
}

/// Check that `replay` would read `record` back.
fn check_record(record: &[Bytes]) -> io::Result<()> {
    check_parts(record)
}

fn write_resp_header(out: &mut Vec<u8>, kind: u8, n: usize) {
    let mut digits = [0u8; 20];
    let mut at = digits.len();
    let mut n = n;
    loop {
        at -= 1;
        digits[at] = b'0' + (n % 10) as u8;
        n /= 10;
        if n == 0 {
            break;
        }
    }
    out.push(kind);
    out.extend_from_slice(&digits[at..]);
    out.extend_from_slice(b"\r\n");
}

fn write_resp_bulk(out: &mut Vec<u8>, part: &[u8]) {
    write_resp_header(out, b'$', part.len());
    out.extend_from_slice(part);
    out.extend_from_slice(b"\r\n");
}

#[inline]
fn xxh3_64(input: &[u8]) -> u64 {
    crate::xxh3::xxh3_64_with_seed(input, 0)
}

/// Reserve 19 bytes at the end of `out`, run `write_resp(out)` to append the
/// encoded RESP record bytes immediately after, compute [`xxh3_64`] over those
/// RESP bytes, and backfill `!<16-lowercase-hex-xxh3_64>\r\n` in place with
/// zero extra heap allocations or copies.
#[inline]
fn frame_checksummed(
    out: &mut Vec<u8>,
    reserve_hint: usize,
    write_resp: impl FnOnce(&mut Vec<u8>),
) {
    const HEX: &[u8; 16] = b"0123456789abcdef";
    let rec_start = out.len();
    out.reserve(CHECKSUM_FRAME_LEN.saturating_add(reserve_hint));
    out.extend_from_slice(&[0u8; CHECKSUM_FRAME_LEN]);
    write_resp(out);
    let hash = xxh3_64(&out[rec_start + CHECKSUM_FRAME_LEN..]);
    let header = &mut out[rec_start..rec_start + CHECKSUM_FRAME_LEN];
    header[0] = b'!';
    for i in 0..16 {
        header[1 + i] = HEX[((hash >> (60 - 4 * i)) & 0xf) as usize];
    }
    header[17] = b'\r';
    header[18] = b'\n';
}

/// Append the checksum-framed RESP encoding of `record` (an array of bulk
/// strings) to `out`, copying the bytes: nothing of `record` is kept.
fn encode_parts_into<B: AsRef<[u8]>>(record: &[B], out: &mut Vec<u8>) {
    let size: usize = record.iter().map(|part| part.as_ref().len() + 16).sum::<usize>() + 16;
    frame_checksummed(out, size, |out| {
        write_resp_header(out, b'*', record.len());
        for part in record {
            write_resp_bulk(out, part.as_ref());
        }
    });
}

/// Append the checksum-framed RESP encoding of `record` (an array of bulk
/// strings) to `out`, copying the bytes: nothing of `record` is kept.
fn encode_into(record: &[Bytes], out: &mut Vec<u8>) {
    encode_parts_into(record, out);
}

/// Validate and append one checksum-framed snapshot data record to `out`,
/// escaping reserved leading markers so no data record can pass for the footer.
fn encode_snapshot_record<B: AsRef<[u8]>>(record: &[B], out: &mut Vec<u8>) -> io::Result<()> {
    check_parts(record)?;
    if record.first().is_some_and(|first| is_reserved(first.as_ref())) {
        if (record.len() as u64) + 1 > resp::MAX_COMMAND_ARGS {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                "a record has too many elements",
            ));
        }
        let size: usize =
            record.iter().map(|part| part.as_ref().len() + 16).sum::<usize>() + 48;
        frame_checksummed(out, size, |out| {
            write_resp_header(out, b'*', record.len() + 1);
            write_resp_bulk(out, SNAPSHOT_ESCAPE);
            for part in record {
                write_resp_bulk(out, part.as_ref());
            }
        });
    } else {
        encode_parts_into(record, out);
    }
    Ok(())
}

/// Encode one record, refusing anything `replay` would not read back.
#[cfg(test)]
fn encode_record(record: &[Bytes], out: &mut Vec<u8>) -> io::Result<()> {
    check_record(record)?;
    encode_into(record, out);
    Ok(())
}

// ---------------------------------------------------------------------------
// Write-ahead log
// ---------------------------------------------------------------------------

/// When appended records are forced to disk.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum FsyncPolicy {
    /// `append` returns only once the record is written and fsynced.
    Always,
    /// `append` returns once the record is written to the file, that is
    /// handed to the OS with `write`, and the log is fsynced about once a
    /// second. As with Redis's `appendfsync everysec`: killing or crashing
    /// the process loses no record whose `append` (or `wait`) returned;
    /// only an OS crash or power loss can lose up to about a second's worth.
    EverySec,
}

/// How far into the log a record is, from [`Wal::submit`] or
/// [`Wal::submit_to`]; [`Wal::wait`] takes it. Tickets never decrease in
/// file order: a record with a smaller ticket is earlier in the file.
/// Records from [`Wal::submit`] each get a ticket of their own, larger than
/// every ticket handed out before; records from [`Wal::submit_to`] share
/// theirs with the others written in the same batch.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct Ticket(u64);

/// Counters for monitoring and tests.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub struct WalStats {
    /// Records accepted since the log was opened.
    pub records: u64,
    /// Successful fsyncs of a log file since the log was opened.
    pub fsyncs: u64,
}

/// Where the writer thread puts bytes. A trait so tests can inject failures.
trait Sink: Send + Sync {
    fn write_all(&self, buf: &[u8]) -> io::Result<()>;
    fn sync(&self) -> io::Result<()>;
    fn hint_writeback(&self, _offset: u64, _len: u64) {}
}

impl Sink for File {
    fn write_all(&self, buf: &[u8]) -> io::Result<()> {
        Write::write_all(&mut (&*self), buf)
    }

    fn sync(&self) -> io::Result<()> {
        self.sync_data()
    }

    fn hint_writeback(&self, offset: u64, len: u64) {
        #[cfg(all(
            target_os = "linux",
            any(target_arch = "x86_64", target_arch = "aarch64", target_arch = "riscv64")
        ))]
        {
            use std::os::unix::io::AsRawFd;
            const SYNC_FILE_RANGE_WRITE: u32 = 2;
            extern "C" {
                fn sync_file_range(fd: i32, offset: i64, nbytes: i64, flags: u32) -> i32;
            }
            if len > 0 && offset <= i64::MAX as u64 && len <= i64::MAX as u64 {
                // SAFETY: `self` owns an open file descriptor;
                // `SYNC_FILE_RANGE_WRITE` initiates non-blocking background
                // writeback as a best-effort kernel hint.
                unsafe {
                    let _ = sync_file_range(
                        self.as_raw_fd(),
                        offset as i64,
                        len as i64,
                        SYNC_FILE_RANGE_WRITE,
                    );
                }
            }
        }
        #[cfg(not(all(
            target_os = "linux",
            any(target_arch = "x86_64", target_arch = "aarch64", target_arch = "riscv64")
        )))]
        {
            let _ = (offset, len);
        }
    }
}

/// Creates the sink for a rotation target.
type Opener = Box<dyn FnMut(&Path) -> io::Result<Arc<dyn Sink>> + Send>;

/// Number of lanes [`Wal::submit_to`] spreads records over.
pub const LANES: usize = 256;
/// Under `EverySec`, the shortest time between two batches of the
/// background writer while records keep coming. It only picks up records
/// nobody waits for (a caller of [`Wal::wait`] writes its own, see there),
/// so it can collect them for a moment rather than keep every lane busy.
const EVERYSEC_PACE: Duration = Duration::from_millis(2);
/// How long a [`Wal::wait`] caller watches the leader's write before it
/// sleeps until woken.
const FOLLOWER_SPIN: Duration = Duration::from_micros(50);
/// Written buffers larger than this are freed rather than reused.
const SPARE_CAPACITY: usize = 1024 * 1024;
/// Bytes a lane holds before its submitters write it out themselves.
const LANE_LIMIT: usize = MAX_QUEUED_BYTES / LANES;

/// Records submitted to one lane and not yet moved to the queue. Each lane
/// has its own lock, so submitters to different lanes never contend.
#[repr(align(128))]
#[derive(Default)]
struct Lane {
    buf: Mutex<LaneBuf>,
    /// The lane may hold records. Set (under the lane's lock) by a submitter
    /// that finds the lane empty, before it reads the epoch; cleared by a
    /// drain before it takes the lane. See [`Shared::drain`].
    pending: AtomicBool,
}

#[derive(Default)]
struct LaneBuf {
    bytes: Vec<u8>,
    /// Records ever put in this lane.
    total: u64,
}

enum Item {
    /// Encoded records; `last` is the largest ticket among them.
    Data { bytes: Vec<u8>, last: u64 },
    /// Switch to a new file once everything queued before this is durable.
    Rotate {
        path: PathBuf,
        /// Pre-opened sink (already created and directory-synced before the
        /// cut), or `None` to create it via `io.opener` during rotation.
        preopened: Option<Arc<dyn Sink>>,
        reply: mpsc::Sender<io::Result<()>>,
    },
}

struct State {
    queue: VecDeque<Item>,
    queued_bytes: usize,
    /// Records accepted by [`Wal::submit`] (lane records are counted in
    /// their lanes).
    accepted: u64,
    /// Written data is waiting for its periodic fsync, due at this time.
    sync_at: Option<Instant>,
    /// When the last fsync completed (or the log was opened).
    last_sync: Instant,
    /// Highest `Io::write_seq` whose fsync has completed (synchronized under
    /// `state` with `sync_at` so a write racing an in-flight fsync can never
    /// lose its follow-up periodic fsync schedule).
    synced_seq: u64,
    /// Empty buffers that have been written, to swap into the lanes as they
    /// are emptied, so a lane does not grow a new buffer from nothing for
    /// every batch.
    spare: Vec<Vec<u8>>,
    failed: Option<Failure>,
    closing: bool,
    path: PathBuf,
}

/// The write side of the log. Held only while handing bytes to the OS via
/// `write` (and while switching files on rotation), NEVER across a periodic or
/// explicit `fdatasync`, so `EverySec` writers never stall behind fsync.
struct Io {
    sink: Arc<dyn Sink>,
    opener: Opener,
    /// Every record with a ticket up to this has been handed to the sink.
    written: u64,
    /// Monotonic counter incremented on every `write_all`.
    write_seq: u64,
    /// Cumulative bytes written across the lifetime of this WAL.
    total_written_bytes: u64,
    /// Current byte position within the active WAL generation file.
    file_offset: u64,
    /// Per-file byte offset up to which non-blocking writeback has been initiated.
    flushed_offset: u64,
    /// Reused to join a batch's data into one write.
    joined: Vec<u8>,
}

/// The fsync side of the log. Serializes `fdatasync` calls independently of
/// [`Io`], so `write_all` under `EverySec` proceeds concurrently while an
/// fsync is in flight. Lock order: `io` -> `sync_io` -> `state`.
struct SyncIo {
    /// Highest `Io::write_seq` known to have been fsynced.
    synced_seq: u64,
    /// Highest ticket known to be fsynced.
    synced_ticket: u64,
    /// When the last fsync finished (or the log was opened).
    last_sync: Instant,
}

/// Snapshot of what a [`Shared::pump_write`] handed to the sink, passed to
/// [`Shared::sync_target`] after `io` has been dropped.
struct SyncTarget {
    sink: Arc<dyn Sink>,
    seq: u64,
    written: u64,
    total_written_bytes: u64,
}

/// Whether a [`Shared::pump`] fsyncs.
#[derive(Clone, Copy, PartialEq, Eq)]
enum Fsync {
    /// Only if something was written; `Always` and `sync` use this.
    Now,
    /// Only if the last fsync was a second ago (`EverySec`'s timer).
    IfDue,
    /// Not at all: write only (an `EverySec` waiter).
    Never,
}

struct Shared {
    state: Mutex<State>,
    io: Mutex<Io>,
    sync_io: Mutex<SyncIo>,
    /// A [`Wal::wait`] caller is writing for everyone (group commit);
    /// the others wait on `led` rather than queue on `io`, so none waits
    /// behind a write or fsync it does not need.
    leader: Mutex<bool>,
    led: Condvar,
    /// A copy of `leader`, for followers to watch without the lock.
    leading: AtomicBool,
    /// See [`Wal::on_led`].
    on_led: std::sync::OnceLock<Box<dyn Fn() + Send + Sync>>,
    /// Wakes the writer thread.
    work: Condvar,
    policy: FsyncPolicy,
    fsyncs: AtomicU64,
    lanes: Box<[Lane]>,
    /// Counts drains of the lanes and ordered submissions: tickets are
    /// values of this. Only ever increased with `fetch_add`.
    epoch: AtomicU64,
    /// Some lane may hold records: the writer thread should take them.
    lane_pending: AtomicBool,
    /// The log has failed or is closing (as in `state`), for those that do
    /// not take the `state` lock.
    stopped: AtomicBool,
    /// The writer thread is waiting, or about to wait, on `work`. Lane
    /// submitters take `state` to wake it only then.
    writer_idle: AtomicBool,
    /// Copies of `Io::written` and `SyncIo::synced_ticket`, for [`Wal::wait`].
    written: AtomicU64,
    durable: AtomicU64,
    /// Copy of `Io::write_seq`, updated under `io`.
    write_seq: AtomicU64,
    /// Cumulative bytes written to and synced from the log.
    total_written_bytes: AtomicU64,
    total_synced_bytes: AtomicU64,
}

impl Shared {
    /// Lock every lane, in index order. Taken before `state`, never after.
    fn lock_lanes(&self) -> Vec<MutexGuard<'_, LaneBuf>> {
        self.lanes.iter().map(|lane| lane.buf.lock()).collect()
    }

    /// Begin a new epoch and move everything in the lanes to the end of the
    /// queue under it, so that whatever is queued next comes after every
    /// lane record accepted so far. Returns the epoch. Call with every lane
    /// and `state` held.
    fn flush_lanes(&self, lanes: &mut [MutexGuard<'_, LaneBuf>], st: &mut State) -> u64 {
        let epoch = self.epoch.fetch_add(1, Ordering::SeqCst) + 1;
        for lane in lanes.iter_mut() {
            if !lane.bytes.is_empty() {
                let spare = st.spare.pop().unwrap_or_default();
                let bytes = std::mem::replace(&mut lane.bytes, spare);
                st.queued_bytes += bytes.len();
                st.queue.push_back(Item::Data { bytes, last: epoch });
            }
        }
        epoch
    }

    /// Move every lane that may hold records to the end of the queue, one
    /// at a time, and return the epoch begun first: every lane record with
    /// a ticket up to it is then queued. Call with `io` held (drains do not
    /// overlap), without any lane or `state`.
    ///
    /// Why the epoch covers them: a submitter that found its lane empty set
    /// the lane's `pending` flag before reading the epoch (`SeqCst` both),
    /// so if it read a value below this epoch, this drain's `fetch_add` came
    /// later and its read of the flag sees it set. A submitter that found
    /// the lane non-empty added to records that this drain, or the one
    /// before (which held `io`, so has finished), takes with it. Moving a
    /// lane to the back of the queue under its lock and `state` keeps it
    /// after any ordered record queued before (which emptied every lane)
    /// and before any queued after.
    fn drain(&self) -> u64 {
        let epoch = self.epoch.fetch_add(1, Ordering::SeqCst) + 1;
        self.lane_pending.store(false, Ordering::SeqCst);
        for lane in self.lanes.iter() {
            if !lane.pending.load(Ordering::SeqCst) {
                continue;
            }
            lane.pending.store(false, Ordering::SeqCst);
            let mut buf = lane.buf.lock();
            if buf.bytes.is_empty() {
                continue;
            }
            let mut st = self.state.lock();
            let spare = st.spare.pop().unwrap_or_default();
            let bytes = std::mem::replace(&mut buf.bytes, spare);
            st.queued_bytes += bytes.len();
            st.queue.push_back(Item::Data { bytes, last: epoch });
        }
        epoch
    }

    /// Wake callers waiting on `led` / `on_led` after releasing `io`.
    fn notify_io_done(&self) {
        self.led.notify_all();
        if let Some(hook) = self.on_led.get() {
            hook();
        }
    }

    /// Write out everything accepted so far under `io`, returning a
    /// [`SyncTarget`] that may be fsynced after `io` is dropped. Fails (and
    /// poisons the log) if the sink does.
    fn pump_write(&self, io: &mut Io) -> io::Result<SyncTarget> {
        if self.stopped.load(Ordering::Acquire) {
            if let Some(failure) = &self.state.lock().failed {
                return Err(failure.to_error());
            }
        }
        let epoch = self.drain();
        let mut batch = {
            let mut st = self.state.lock();
            if let Some(failure) = &st.failed {
                return Err(failure.to_error());
            }
            st.queued_bytes = 0;
            std::mem::take(&mut st.queue)
        };
        let prev_write_seq = io.write_seq;
        let mut spare = Vec::new();
        let outcome = self.process(io, &mut batch, &mut spare);
        let wrote_data = io.write_seq > prev_write_seq;
        if !spare.is_empty() || wrote_data {
            let mut st = self.state.lock();
            for mut bytes in spare {
                if st.spare.len() < LANES {
                    bytes.clear();
                    st.spare.push(bytes);
                }
            }
            // Schedule the periodic `EverySec` fsync under `state` after
            // `write_all` has updated `io.write_seq` / `self.write_seq`. Even
            // if a concurrent `sync_target` cleared `st.sync_at` while our
            // `write_all` was in flight, `io.write_seq > st.synced_seq` holds
            // here so the follow-up fsync is always scheduled and `Writer`
            // woken.
            if wrote_data && io.write_seq > st.synced_seq && st.sync_at.is_none() {
                st.sync_at = Some(st.last_sync + SYNC_INTERVAL);
                self.work.notify_one();
            }
        }
        if let Err(e) = outcome {
            self.fail(&e);
            // Dropped only now, so a waiting `rotate` hears of the failure.
            drop(batch);
            return Err(e);
        }
        io.written = io.written.max(epoch);
        self.written.store(io.written, Ordering::Release);
        Ok(SyncTarget {
            sink: Arc::clone(&io.sink),
            seq: io.write_seq,
            written: io.written,
            total_written_bytes: io.total_written_bytes,
        })
    }

    /// Write out everything accepted so far (holding `io` only for `write`),
    /// notify any waiting async callers, and then fsync outside `io` if
    /// `fsync` says so.
    fn pump_full(&self, fsync: Fsync) -> io::Result<()> {
        let target = {
            let mut io = self.io.lock();
            let res = self.pump_write(&mut io);
            drop(io);
            self.notify_io_done();
            res?
        };
        if fsync != Fsync::Never {
            self.sync_target(target, fsync)?;
        }
        Ok(())
    }

    /// Fsync `target` under `sync_io` (without holding `io`), if `fsync` says
    /// it is due and `target.seq` has not already been synced.
    fn sync_target(&self, target: SyncTarget, fsync: Fsync) -> io::Result<()> {
        let mut sync_st = self.sync_io.lock();
        if self.stopped.load(Ordering::Acquire) {
            if let Some(failure) = &self.state.lock().failed {
                return Err(failure.to_error());
            }
        }
        let due = match fsync {
            Fsync::Now => true,
            Fsync::IfDue => sync_st.last_sync.elapsed() >= SYNC_INTERVAL,
            Fsync::Never => false,
        };
        if sync_st.synced_seq < target.seq {
            if !due {
                return Ok(());
            }
            if let Err(e) = target.sink.sync() {
                self.fail(&e);
                return Err(e);
            }
            self.fsyncs.fetch_add(1, Ordering::Relaxed);
            sync_st.synced_seq = target.seq;
            sync_st.last_sync = Instant::now();
            self.total_synced_bytes
                .store(target.total_written_bytes, Ordering::Release);
            let mut st = self.state.lock();
            st.last_sync = sync_st.last_sync;
            st.synced_seq = sync_st.synced_seq;
            if self.write_seq.load(Ordering::Acquire) == sync_st.synced_seq {
                st.sync_at = None;
            } else {
                st.sync_at = Some(sync_st.last_sync + SYNC_INTERVAL);
            }
        }
        if target.written > sync_st.synced_ticket {
            sync_st.synced_ticket = target.written;
            self.durable.store(sync_st.synced_ticket, Ordering::Release);
        }
        Ok(())
    }

    /// Fsync `io.sink` while holding `io` (for `Item::Rotate`, which must
    /// ensure the old generation is completely durable before switching to
    /// the new one). Lock order: `io` -> `sync_io` -> `state`.
    fn sync_under_io(&self, io: &mut Io) -> io::Result<()> {
        let mut sync_st = self.sync_io.lock();
        if sync_st.synced_seq < io.write_seq {
            io.sink.sync()?;
            self.fsyncs.fetch_add(1, Ordering::Relaxed);
            sync_st.synced_seq = io.write_seq;
            sync_st.last_sync = Instant::now();
            self.total_synced_bytes
                .store(io.total_written_bytes, Ordering::Release);
            let mut st = self.state.lock();
            st.last_sync = sync_st.last_sync;
            st.synced_seq = sync_st.synced_seq;
            st.sync_at = None;
        }
        if io.written > sync_st.synced_ticket {
            sync_st.synced_ticket = io.written;
            self.durable.store(sync_st.synced_ticket, Ordering::Release);
        }
        Ok(())
    }

    fn process(
        &self,
        io: &mut Io,
        batch: &mut VecDeque<Item>,
        spare: &mut Vec<Vec<u8>>,
    ) -> io::Result<()> {
        while let Some(item) = batch.pop_front() {
            match item {
                Item::Data { bytes, last } => {
                    // One write for a run of data items.
                    let mut last = last;
                    let mut buffers = vec![bytes];
                    while let Some(Item::Data { .. }) = batch.front() {
                        let Some(Item::Data { bytes, last: tag }) = batch.pop_front() else {
                            unreachable!()
                        };
                        buffers.push(bytes);
                        last = last.max(tag);
                    }
                    let written_len = if let [only] = buffers.as_slice() {
                        io.sink.write_all(only)?;
                        only.len()
                    } else {
                        io.joined.clear();
                        for bytes in &buffers {
                            io.joined.extend_from_slice(bytes);
                        }
                        io.sink.write_all(&io.joined)?;
                        io.joined.len()
                    };
                    spare.extend(
                        buffers
                            .into_iter()
                            .filter(|bytes| bytes.capacity() <= SPARE_CAPACITY),
                    );
                    io.write_seq += 1;
                    self.write_seq.store(io.write_seq, Ordering::Release);
                    io.total_written_bytes = io.total_written_bytes.saturating_add(written_len as u64);
                    self.total_written_bytes
                        .store(io.total_written_bytes, Ordering::Release);
                    io.file_offset = io.file_offset.saturating_add(written_len as u64);
                    if io.file_offset.saturating_sub(io.flushed_offset) >= WAL_WRITEBACK_WINDOW {
                        io.sink.hint_writeback(
                            io.flushed_offset,
                            io.file_offset - io.flushed_offset,
                        );
                        io.flushed_offset = io.file_offset;
                    }
                    io.written = io.written.max(last);
                }
                Item::Rotate {
                    path,
                    preopened,
                    reply,
                } => {
                    // The old file must be complete on disk before the new one
                    // can receive records: startup relies on that.
                    if let Err(e) = self.sync_under_io(io) {
                        // Poison the log before the caller can hear about
                        // it: once `rotate` has returned this error, no
                        // `submit` may be accepted (under `EverySec` its
                        // `Ok` would be a lie, as the record is discarded).
                        self.fail(&e);
                        let _ = reply.send(Err(Failure::of(&e).to_error()));
                        return Err(e);
                    }
                    let outcome = match preopened {
                        Some(sink) => {
                            io.sink = sink;
                            io.file_offset = 0;
                            io.flushed_offset = 0;
                            self.state.lock().path = path;
                            Ok(())
                        }
                        None => (io.opener)(&path).map(|sink| {
                            io.sink = sink;
                            io.file_offset = 0;
                            io.flushed_offset = 0;
                            self.state.lock().path = path;
                        }),
                    };
                    let _ = reply.send(outcome);
                }
            }
        }
        Ok(())
    }

    /// Poison the log (keeping the first failure).
    fn fail(&self, err: &io::Error) {
        let mut st = self.state.lock();
        if st.failed.is_none() {
            st.failed = Some(Failure::of(err));
        }
        self.stopped.store(true, Ordering::Release);
        self.work.notify_all();
    }

    /// The error for a refused submission.
    fn refusal(&self) -> io::Error {
        match &self.state.lock().failed {
            Some(failure) => failure.to_error(),
            None => closed_error(),
        }
    }
}

/// An append-only log of records. See the module documentation for ordering
/// and failure rules.
///
/// Only one `Wal` may be open on a file at a time; [`DataDir`] enforces that
/// with a lock file, a bare `Wal` does not. Opening does not inspect existing
/// contents: if the file may end in a torn record, [`replay`] it and
/// [`truncate_to`] the valid length first, or the next record will be glued to
/// the torn one.
pub struct Wal {
    shared: Arc<Shared>,
    thread: Mutex<Option<JoinHandle<()>>>,
}

impl Wal {
    /// Open `path` for appending, creating it (durably) if it does not exist.
    pub fn open(path: impl AsRef<Path>, policy: FsyncPolicy) -> io::Result<Wal> {
        let path = path.as_ref();
        let file = OpenOptions::new().append(true).create(true).open(path)?;
        let initial_len = file.metadata().map_or(0, |m| m.len());
        // The file may be new: without this a crash could lose the directory
        // entry along with every fsynced record in it.
        sync_dir(parent_dir(path))?;
        let opener: Opener = Box::new(|new_path| {
            let file = OpenOptions::new()
                .append(true)
                .create_new(true)
                .open(new_path)?;
            if let Err(e) = sync_dir(parent_dir(new_path)) {
                let _ = fs::remove_file(new_path);
                return Err(e);
            }
            Ok(Arc::new(file) as Arc<dyn Sink>)
        });
        Wal::start(path.to_path_buf(), Arc::new(file), initial_len, opener, policy)
    }

    fn start(
        path: PathBuf,
        sink: Arc<dyn Sink>,
        initial_len: u64,
        opener: Opener,
        policy: FsyncPolicy,
    ) -> io::Result<Wal> {
        let now = Instant::now();
        let shared = Arc::new(Shared {
            state: Mutex::new(State {
                queue: VecDeque::new(),
                queued_bytes: 0,
                accepted: 0,
                sync_at: None,
                last_sync: now,
                synced_seq: 0,
                spare: Vec::new(),
                failed: None,
                closing: false,
                path,
            }),
            io: Mutex::new(Io {
                sink,
                opener,
                written: 0,
                write_seq: 0,
                total_written_bytes: 0,
                file_offset: initial_len,
                flushed_offset: initial_len,
                joined: Vec::new(),
            }),
            sync_io: Mutex::new(SyncIo {
                synced_seq: 0,
                synced_ticket: 0,
                last_sync: now,
            }),
            leader: Mutex::new(false),
            led: Condvar::new(),
            leading: AtomicBool::new(false),
            on_led: std::sync::OnceLock::new(),
            work: Condvar::new(),
            policy,
            fsyncs: AtomicU64::new(0),
            lanes: (0..LANES).map(|_| Lane::default()).collect(),
            epoch: AtomicU64::new(0),
            lane_pending: AtomicBool::new(false),
            stopped: AtomicBool::new(false),
            writer_idle: AtomicBool::new(false),
            written: AtomicU64::new(0),
            durable: AtomicU64::new(0),
            write_seq: AtomicU64::new(0),
            total_written_bytes: AtomicU64::new(0),
            total_synced_bytes: AtomicU64::new(0),
        });
        let writer = Writer {
            shared: Arc::clone(&shared),
            last_batch: Instant::now(),
        };
        let thread = thread::Builder::new()
            .name("cachyon-wal".into())
            .spawn(move || writer.run())?;
        Ok(Wal {
            shared,
            thread: Mutex::new(Some(thread)),
        })
    }

    /// The fsync policy this log was opened with.
    pub fn policy(&self) -> FsyncPolicy {
        self.shared.policy
    }

    /// The file currently being appended to (it changes on [`Wal::rotate`]).
    pub fn path(&self) -> PathBuf {
        self.shared.state.lock().path.clone()
    }

    /// Counters since the log was opened.
    pub fn stats(&self) -> WalStats {
        let lanes: u64 = self.shared.lanes.iter().map(|lane| lane.buf.lock().total).sum();
        WalStats {
            records: self.shared.state.lock().accepted + lanes,
            fsyncs: self.shared.fsyncs.load(Ordering::Relaxed),
        }
    }

    /// Queue one record and return its position. Does not wait for the disk.
    /// The record's place in the log is fixed when this returns: after every
    /// record any `submit` or [`submit_to`](Wal::submit_to) call that returned
    /// before this one began, and before every record of a call that begins
    /// after this one returns. Every lane is locked for a moment; for many
    /// records that need only be ordered within a group,
    /// [`submit_to`](Wal::submit_to) is cheaper.
    ///
    /// Fails if the record is empty or too large to be read back, if the log
    /// has failed, or if it is closed.
    pub fn submit(&self, record: &[Bytes]) -> io::Result<Ticket> {
        check_record(record)?;
        let mut encoded = Vec::new();
        encode_into(record, &mut encoded);
        let queued = self.shared.state.lock().queued_bytes;
        if queued >= MAX_QUEUED_BYTES {
            // Far behind: write the backlog out first.
            self.pump(Fsync::Never)?;
        }
        let mut lanes = self.shared.lock_lanes();
        let mut st = self.shared.state.lock();
        if let Some(failure) = &st.failed {
            return Err(failure.to_error());
        }
        if st.closing {
            return Err(closed_error());
        }
        // Everything submitted to a lane so far goes first.
        let epoch = self.shared.flush_lanes(&mut lanes, &mut st);
        st.accepted += 1;
        st.queued_bytes += encoded.len();
        st.queue.push_back(Item::Data {
            bytes: encoded,
            last: epoch,
        });
        self.shared.work.notify_one();
        Ok(Ticket(epoch))
    }

    /// Queue one record in lane `lane` (any number; it is reduced modulo
    /// [`LANES`]) and return its ticket, without taking any lock shared by
    /// all submitters: the record is encoded straight into the lane's buffer
    /// under that lane's own lock, so submitters to different lanes run in
    /// parallel.
    ///
    /// Ordering: records of one lane reach the file in the order this
    /// accepted them, and a [`submit`](Wal::submit) is ordered against every
    /// lane as described there; records of *different* lanes submitted
    /// between two such points may reach the file in either order. So a
    /// caller must give every record that has to stay in order relative to
    /// another the same lane (Cachyon: one lane per shard, submitted under
    /// the shard's lock), and use `submit` for a record that must be ordered
    /// against several lanes.
    ///
    /// Fails as [`submit`](Wal::submit) does.
    pub fn submit_to(&self, lane: usize, record: &[Bytes]) -> io::Result<Ticket> {
        check_record(record)?;
        let shared = &*self.shared;
        let lane = &shared.lanes[lane % LANES];
        let ticket = loop {
            let mut buf = lane.buf.lock();
            if shared.stopped.load(Ordering::Acquire) {
                drop(buf);
                return Err(shared.refusal());
            }
            if buf.bytes.len() >= LANE_LIMIT {
                drop(buf);
                self.pump(Fsync::Never)?;
                continue;
            }
            if buf.bytes.is_empty() {
                // Before reading the epoch: see `Shared::drain`.
                lane.pending.store(true, Ordering::SeqCst);
            }
            encode_into(record, &mut buf.bytes);
            buf.total += 1;
            // No drain that has begun is sure to see this record: the next
            // one will.
            break shared.epoch.load(Ordering::SeqCst) + 1;
        };
        if !shared.lane_pending.load(Ordering::Relaxed) {
            shared.lane_pending.store(true, Ordering::SeqCst);
            // Pairs with the writer's store of `writer_idle` and load of
            // `lane_pending` (all `SeqCst`): either it sees this record
            // pending, or this sees it idle and wakes it. Under `state`, so
            // it cannot be between its check and its wait.
            if shared.writer_idle.load(Ordering::SeqCst) {
                let _st = shared.state.lock();
                shared.work.notify_one();
            }
        }
        Ok(Ticket(ticket))
    }

    /// Write and fsync as `fsync` says.
    fn pump(&self, fsync: Fsync) -> io::Result<()> {
        self.shared.pump_full(fsync)
    }

    /// Bytes written to the OS since the last completed fsync.
    pub(crate) fn unsynced_bytes(&self) -> u64 {
        self.shared
            .total_written_bytes
            .load(Ordering::Acquire)
            .saturating_sub(self.shared.total_synced_bytes.load(Ordering::Acquire))
    }

    /// Return once the record behind `ticket` is as safe as the policy
    /// promises, or with the error that prevented it:
    ///
    /// * `Always`: written and fsynced;
    /// * `EverySec`: written to the file (handed to the OS with `write`), so
    ///   it survives the process being killed; fsynced within about a second.
    ///
    /// If the record is not there yet, the caller writes it (with everything
    /// else pending) itself, or waits for whoever is doing so: callers that
    /// wait together share one `write` and, under `Always`, one fsync.
    pub fn wait(&self, ticket: Ticket) -> io::Result<()> {
        while !self.wait_step(ticket, true)? {}
        Ok(())
    }

    /// [`wait`](Wal::wait) without sleeping: `Ok(true)` once the record is
    /// as safe as the policy promises (writing it, and fsyncing under
    /// `Always`, if nobody else is), `Ok(false)` if another caller is
    /// writing for everyone meanwhile. Call again after the hook given to
    /// [`on_led`](Wal::on_led) next runs. For async callers, which must not
    /// block their thread while another writes.
    pub fn try_wait(&self, ticket: Ticket) -> io::Result<bool> {
        self.wait_step(ticket, false)
    }

    /// Run `hook` each time a caller of [`wait`](Wal::wait) or
    /// [`try_wait`](Wal::try_wait) finishes writing for the others (whether
    /// it succeeded or not). Set once; later calls are ignored.
    pub fn on_led(&self, hook: impl Fn() + Send + Sync + 'static) {
        let _ = self.shared.on_led.set(Box::new(hook));
    }

    fn wait_step(&self, ticket: Ticket, block: bool) -> io::Result<bool> {
        let shared = &*self.shared;
        let (reached, fsync) = match shared.policy {
            FsyncPolicy::Always => (&shared.durable, Fsync::Now),
            FsyncPolicy::EverySec => (&shared.written, Fsync::Never),
        };
        let done = || reached.load(Ordering::Acquire) >= ticket.0;
        loop {
            if done() {
                return Ok(true);
            }
            // A leader's write takes a few microseconds: watching for it is
            // cheaper than sleeping and being woken.
            if block && shared.leading.load(Ordering::Acquire) {
                let began = Instant::now();
                while shared.leading.load(Ordering::Acquire)
                    && !done()
                    && began.elapsed() < FOLLOWER_SPIN
                {
                    std::hint::spin_loop();
                }
            }
            let io_guard = {
                let mut leading = shared.leader.lock();
                if done() {
                    return Ok(true);
                }
                if *leading {
                    if !block {
                        return Ok(false);
                    }
                    // Follow: the leader's batch may hold this record, and
                    // if not, the next leader's will.
                    shared.led.wait(&mut leading);
                    continue;
                }
                if !block {
                    // Non-blocking (async EverySec): yield rather than block a
                    // runtime worker if `Writer` or `rotate` currently holds
                    // `io`. Whoever holds `io` wakes `on_led` on release.
                    let Some(io) = shared.io.try_lock() else {
                        return Ok(false);
                    };
                    *leading = true;
                    shared.leading.store(true, Ordering::Release);
                    Some(io)
                } else {
                    *leading = true;
                    shared.leading.store(true, Ordering::Release);
                    None
                }
            };
            let outcome = match io_guard {
                Some(mut io) => {
                    let res = shared.pump_write(&mut io);
                    drop(io);
                    match res {
                        Ok(target) if fsync != Fsync::Never => shared.sync_target(target, fsync),
                        Ok(_) => Ok(()),
                        Err(e) => Err(e),
                    }
                }
                None => shared.pump_full(fsync),
            };
            {
                let mut leading = shared.leader.lock();
                *leading = false;
                shared.leading.store(false, Ordering::Release);
            }
            shared.notify_io_done();
            outcome?;
        }
    }

    /// [`Wal::submit`] then [`Wal::wait`].
    pub fn append(&self, record: &[Bytes]) -> io::Result<()> {
        let ticket = self.submit(record)?;
        self.wait(ticket)
    }

    /// Return once every record accepted so far is written and fsynced,
    /// whatever the policy.
    pub fn sync(&self) -> io::Result<()> {
        self.pump(Fsync::Now)
    }

    /// Atomically continue the log in a fresh file.
    ///
    /// Every record accepted before this call is written and fsynced to the
    /// current file; `new_path` is then created (it must not exist), made
    /// durable, and receives every record accepted afterwards. Records
    /// submitted concurrently land wholly on one side or the other, in order.
    /// Returns once the switch is done.
    ///
    /// If the new file cannot be created the log carries on in the current
    /// file and only this call fails. If the current file cannot be fsynced
    /// the log fails as a whole.
    pub fn rotate(&self, new_path: impl AsRef<Path>) -> io::Result<()> {
        let pending = self.enqueue_rotate_inner(new_path.as_ref().to_path_buf(), None)?;
        self.finish_rotate(pending)
    }

    /// Queue a rotation to a pre-opened, directory-synced file in memory
    /// without performing any disk I/O. Every record accepted before this call
    /// stays in the current generation; every record accepted after lands in
    /// `new_path`. Call [`Wal::finish_rotate`] outside any global lock to
    /// drive the rotation to completion.
    pub(crate) fn enqueue_rotate_preopened(
        &self,
        new_path: PathBuf,
        file: File,
    ) -> io::Result<PendingRotate> {
        self.enqueue_rotate_inner(new_path, Some(Arc::new(file)))
    }

    fn enqueue_rotate_inner(
        &self,
        path: PathBuf,
        preopened: Option<Arc<dyn Sink>>,
    ) -> io::Result<PendingRotate> {
        let (reply, result) = mpsc::channel();
        {
            let mut lanes = self.shared.lock_lanes();
            let mut st = self.shared.state.lock();
            if let Some(failure) = &st.failed {
                return Err(failure.to_error());
            }
            if st.closing {
                return Err(closed_error());
            }
            self.shared.flush_lanes(&mut lanes, &mut st);
            st.queue.push_back(Item::Rotate {
                path,
                preopened,
                reply,
            });
            self.shared.work.notify_one();
        }
        Ok(PendingRotate(result))
    }

    /// Complete a rotation queued by [`Wal::enqueue_rotate_preopened`].
    pub(crate) fn finish_rotate(&self, pending: PendingRotate) -> io::Result<()> {
        // Takes the rotation (or finds that another pump already did).
        self.pump(Fsync::Never)?;
        match pending.0.recv() {
            Ok(outcome) => outcome,
            // The request was dropped: the log failed underneath it.
            Err(_) => Err(self.shared.refusal()),
        }
    }

    /// Write and fsync everything accepted, stop the writer thread, and report
    /// whether the log ever failed. Later appends are refused. Calling it again
    /// is harmless; dropping the `Wal` does the same and logs the error.
    pub fn close(&self) -> io::Result<()> {
        {
            let mut st = self.shared.state.lock();
            st.closing = true;
            self.shared.stopped.store(true, Ordering::Release);
            self.shared.work.notify_all();
        }
        {
            // Held across the join so a second caller waits for the first.
            let mut thread = self.thread.lock();
            if let Some(handle) = thread.take() {
                let _ = handle.join();
            }
        }
        match &self.shared.state.lock().failed {
            Some(failure) => Err(failure.to_error()),
            None => Ok(()),
        }
    }
}

impl Drop for Wal {
    fn drop(&mut self) {
        if let Err(e) = self.close() {
            tracing::error!("closing write-ahead log: {e}");
        }
    }
}

impl fmt::Debug for Wal {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Wal")
            .field("path", &self.path())
            .field("policy", &self.shared.policy)
            .finish()
    }
}

/// The background writer: writes records nobody waits for, keeps the
/// `EverySec` fsync timer, and flushes everything on close.
struct Writer {
    shared: Arc<Shared>,
    /// When it last took a batch.
    last_batch: Instant,
}

/// Marks the log failed if the writer thread dies without saying why, so that
/// nobody waits for it for ever.
struct ExitGuard {
    shared: Arc<Shared>,
    clean: bool,
}

impl Drop for ExitGuard {
    fn drop(&mut self) {
        let dropped;
        {
            let mut st = self.shared.state.lock();
            if !self.clean && st.failed.is_none() {
                st.failed = Some(Failure {
                    kind: io::ErrorKind::Other,
                    message: "the log writer thread stopped unexpectedly".into(),
                });
            }
            st.closing = true;
            self.shared.stopped.store(true, Ordering::Release);
            st.queued_bytes = 0;
            dropped = std::mem::take(&mut st.queue);
        }
        // Dropping queued rotations wakes their callers; do it unlocked.
        drop(dropped);
    }
}

impl Writer {
    fn run(mut self) {
        let mut guard = ExitGuard {
            shared: Arc::clone(&self.shared),
            clean: false,
        };
        loop {
            let Some(fsync) = self.next() else {
                guard.clean = true;
                return;
            };
            let closing = fsync == Fsync::Now && self.shared.stopped.load(Ordering::Acquire);
            let outcome = self.shared.pump_full(fsync);
            if let Err(e) = outcome {
                tracing::error!("write-ahead log stopped: {e}");
                guard.clean = true;
                return;
            }
            if closing && self.shared.state.lock().closing {
                guard.clean = true;
                return;
            }
        }
    }

    /// Wait for something to do and say how to fsync; `None` once the log
    /// has failed.
    fn next(&mut self) -> Option<Fsync> {
        let shared = Arc::clone(&self.shared);
        let mut st = shared.state.lock();
        let fsync = loop {
            shared.writer_idle.store(true, Ordering::SeqCst);
            if st.failed.is_some() {
                return None;
            }
            if st.closing {
                break Fsync::Now;
            }
            if !st.queue.is_empty() || shared.lane_pending.load(Ordering::SeqCst) {
                break match shared.policy {
                    FsyncPolicy::Always => Fsync::Now,
                    FsyncPolicy::EverySec => Fsync::IfDue,
                };
            }
            match st.sync_at {
                Some(due) if Instant::now() >= due => break Fsync::IfDue,
                Some(due) => {
                    shared.work.wait_until(&mut st, due);
                }
                None => shared.work.wait(&mut st),
            }
        };
        shared.writer_idle.store(false, Ordering::Relaxed);
        if fsync == Fsync::IfDue {
            // Collect what nobody waits for a little before taking it.
            let next = self.last_batch + EVERYSEC_PACE;
            while !st.closing && st.failed.is_none() && Instant::now() < next {
                shared.work.wait_until(&mut st, next);
            }
        }
        self.last_batch = Instant::now();
        Some(if st.closing { Fsync::Now } else { fsync })
    }
}

// ---------------------------------------------------------------------------
// Replay
// ---------------------------------------------------------------------------

/// What [`replay`] found.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub struct ReplayReport {
    /// Complete records read (and passed to the callback).
    pub records: u64,
    /// Length of the prefix of the file made of complete records.
    pub valid_len: u64,
    /// Length of the file.
    pub file_len: u64,
}

impl ReplayReport {
    /// Bytes of an incomplete final record after `valid_len`.
    pub fn torn_bytes(&self) -> u64 {
        self.file_len - self.valid_len
    }

    /// Whether the file ends in an incomplete record.
    pub fn is_torn(&self) -> bool {
        self.torn_bytes() > 0
    }
}

/// Read the records in `path` in order, calling `apply` for each.
///
/// A missing file is an empty log. If the file ends partway through a record
/// (the process died mid-write) replay stops there and says so in the report:
/// `valid_len < file_len`; pass `valid_len` to [`truncate_to`] before appending
/// to the file again. Bytes that are not a valid record or a valid prefix of
/// one are an error ([`io::ErrorKind::InvalidData`], see [`corruption`]);
/// records before the damage have already been applied by then. An error from
/// `apply` stops replay and is returned as is.
///
/// The file is not modified, and is read in pieces rather than loaded whole
/// (though one record must fit in memory).
/// Parse and validate a 19-byte `!<16-lowercase-hex>\r\n` checksum frame
/// prefix at the start of `pending` (`pending[0] == b'!'`).
///
/// * `Ok(Some(expected_hash))` — all 19 header bytes are present and valid.
/// * `Ok(None)` — `pending` has `< 19` bytes and every byte seen so far is a
///   valid prefix of `!<16-lowercase-hex>\r\n` (incomplete / torn tail at EOF).
/// * `Err(reason)` — a non-lowercase-hex byte or bad `\r\n` terminator has
///   already arrived (immediate corruption, never a torn tail).
fn parse_checksum_header(pending: &[u8]) -> Result<Option<u64>, &'static str> {
    debug_assert_eq!(pending.first(), Some(&b'!'));
    let hex_end = pending.len().min(17);
    let mut hash = 0u64;
    for &b in &pending[1..hex_end] {
        let digit = match b {
            b'0'..=b'9' => b - b'0',
            b'a'..=b'f' => b - b'a' + 10,
            _ => return Err("invalid record checksum header"),
        };
        hash = (hash << 4) | u64::from(digit);
    }
    if pending.len() < 17 {
        return Ok(None);
    }
    match pending.get(17) {
        None => return Ok(None),
        Some(&b'\r') => {}
        Some(_) => return Err("invalid record checksum header"),
    }
    match pending.get(18) {
        None => return Ok(None),
        Some(&b'\n') => {}
        Some(_) => return Err("invalid record checksum header"),
    }
    Ok(Some(hash))
}

pub fn replay<F>(path: impl AsRef<Path>, mut apply: F) -> io::Result<ReplayReport>
where
    F: FnMut(Vec<Bytes>) -> io::Result<()>,
{
    replay_with_meta(path.as_ref(), |_offset, _is_checksummed, record| apply(record))
}

/// Read the records in `path` in order, passing `(offset, is_checksummed,
/// record)` to `apply` for each complete record.
fn replay_with_meta<F>(path: &Path, mut apply: F) -> io::Result<ReplayReport>
where
    F: FnMut(u64, bool, Vec<Bytes>) -> io::Result<()>,
{
    let mut file = match File::open(path) {
        Ok(file) => file,
        Err(e) if e.kind() == io::ErrorKind::NotFound => return Ok(ReplayReport::default()),
        Err(e) => return Err(e),
    };

    let mut buf: Vec<u8> = Vec::new();
    let mut pos = 0; // start of the next record within `buf`
    let mut offset = 0u64; // the same position within the file
    let mut eof = false;
    let mut records = 0u64;

    loop {
        let pending = &buf[pos..];
        if !pending.is_empty() {
            match pending[0] {
                b'!' => match parse_checksum_header(pending) {
                    Ok(Some(expected_hash)) => {
                        let resp_pending = &pending[CHECKSUM_FRAME_LEN..];
                        if !resp_pending.is_empty() {
                            if resp_pending[0] != b'*' {
                                return Err(corrupt(
                                    path,
                                    offset,
                                    "record does not start with '*'",
                                ));
                            }
                            match resp::parse_command(resp_pending) {
                                Ok((record, resp_used)) => {
                                    let actual_hash = xxh3_64(&resp_pending[..resp_used]);
                                    if actual_hash != expected_hash {
                                        return Err(corrupt(
                                            path,
                                            offset,
                                            "record checksum mismatch",
                                        ));
                                    }
                                    if record.is_empty() {
                                        return Err(corrupt(path, offset, "empty record"));
                                    }
                                    apply(offset, true, record)?;
                                    let used = CHECKSUM_FRAME_LEN + resp_used;
                                    pos += used;
                                    offset += used as u64;
                                    records += 1;
                                    continue;
                                }
                                Err(ParseError::Invalid(reason)) => {
                                    return Err(corrupt(path, offset, reason))
                                }
                                Err(ParseError::Incomplete) => {}
                            }
                        }
                    }
                    Ok(None) => {}
                    Err(reason) => return Err(corrupt(path, offset, reason)),
                },
                b'*' => match resp::parse_command(pending) {
                    Ok((record, used)) => {
                        if record.is_empty() {
                            return Err(corrupt(path, offset, "empty record"));
                        }
                        apply(offset, false, record)?;
                        pos += used;
                        offset += used as u64;
                        records += 1;
                        continue;
                    }
                    Err(ParseError::Invalid(reason)) => {
                        return Err(corrupt(path, offset, reason))
                    }
                    Err(ParseError::Incomplete) => {}
                },
                _ => {
                    // `parse_command` also accepts the inline (telnet) form; a
                    // log never contains it, so anything not starting a `!`
                    // checksum frame or `*` array is damage.
                    return Err(corrupt(
                        path,
                        offset,
                        "record does not start with '!' or '*'",
                    ));
                }
            }
        }
        if eof {
            break;
        }
        // Need more bytes. Reading at least as much as is already buffered
        // keeps re-parsing a large incomplete record cheap overall.
        buf.drain(..pos);
        pos = 0;
        let have = buf.len();
        buf.resize(have + have.max(READ_CHUNK), 0);
        let got = loop {
            match file.read(&mut buf[have..]) {
                Ok(n) => break n,
                Err(e) if e.kind() == io::ErrorKind::Interrupted => continue,
                Err(e) => return Err(e),
            }
        };
        buf.truncate(have + got);
        eof = got == 0;
    }

    Ok(ReplayReport {
        records,
        valid_len: offset,
        file_len: offset + (buf.len() - pos) as u64,
    })
}

/// Cut `path` down to `len` bytes and fsync it. Used to drop the torn tail
/// that [`replay`] reported. Refuses to make the file longer.
pub fn truncate_to(path: impl AsRef<Path>, len: u64) -> io::Result<()> {
    let path = path.as_ref();
    let file = OpenOptions::new().write(true).open(path)?;
    let current = file.metadata()?.len();
    if len > current {
        return Err(io::Error::new(
            io::ErrorKind::InvalidInput,
            format!("cannot truncate a {current}-byte file to {len} bytes"),
        ));
    }
    if len < current {
        file.set_len(len)?;
    }
    sync_file(&file, path)
}

// ---------------------------------------------------------------------------
// Snapshots
// ---------------------------------------------------------------------------

/// The temporary file a snapshot at `path` is built in (same directory, so the
/// final rename is atomic).
fn snapshot_tmp_path(path: &Path) -> PathBuf {
    let mut name = path.file_name().unwrap_or_default().to_os_string();
    name.push(".tmp");
    path.with_file_name(name)
}

/// Writes a snapshot file that appears at its final path all at once.
///
/// Records go to `<path>.tmp`; [`commit`](SnapshotWriter::commit) fsyncs that
/// file, renames it over `path` and fsyncs the directory. Until then `path` is
/// untouched, and dropping the writer without committing removes the temporary
/// file. A leftover temporary file from a crashed writer is overwritten. At
/// most one writer per path may exist at a time ([`DataDir`] enforces this).
///
/// The file holds a header record, the caller's records, and a footer record;
/// [`load_snapshot`] checks and strips the two. A caller's record whose first
/// element is the footer's marker (`CACHYON-SNAPSHOT-END`) or the escape
/// marker (`CACHYON-SNAPSHOT-ESCAPED`) is stored with the escape marker
/// prepended, so no record can pass for the footer; `load_snapshot` removes
/// it again. (Plain [`replay`] reads the file too, and yields header, footer
/// and escaped records as they are stored.) Such a record therefore cannot
/// have the maximum number of elements.
fn parse_wire_len_header(buf: &[u8], mut at: usize, expected_prefix: u8) -> (usize, usize) {
    debug_assert_eq!(buf[at], expected_prefix);
    at += 1;
    let mut n = 0usize;
    while buf[at] != b'\r' {
        n = n * 10 + usize::from(buf[at] - b'0');
        at += 1;
    }
    debug_assert_eq!(buf[at + 1], b'\n');
    (n, at + 2)
}

fn resp_multibulk_wire_len(buf: &[u8]) -> usize {
    let (count, mut at) = parse_wire_len_header(buf, 0, b'*');
    for _ in 0..count {
        let (bulk_len, body_at) = parse_wire_len_header(buf, at, b'$');
        at = body_at + bulk_len + 2;
    }
    at
}

/// Strip the 19-byte `!<16-hex>\r\n` prefix before each RESP record in `framed`
/// to yield pure RESP multibulk records for V1 network replication streams.
fn strip_checksum_frames(framed: &[u8]) -> Vec<u8> {
    let mut raw = Vec::with_capacity(framed.len());
    let mut pos = 0;
    while pos < framed.len() {
        debug_assert!(
            framed.len() >= pos + CHECKSUM_FRAME_LEN && framed[pos] == b'!',
            "SnapshotChunk record must start with checksum frame"
        );
        let resp_start = pos + CHECKSUM_FRAME_LEN;
        let resp_len = resp_multibulk_wire_len(&framed[resp_start..]);
        raw.extend_from_slice(&framed[resp_start..resp_start + resp_len]);
        pos = resp_start + resp_len;
    }
    raw
}

/// Pre-encoded checksum-framed snapshot records ready to be written into a
/// [`Snapshot`] or [`SnapshotWriter`] in one contiguous write, avoiding
/// per-record allocations while copying shards.
#[derive(Default)]
pub struct SnapshotChunk {
    bytes: Vec<u8>,
    records: u64,
    /// Lazily populated raw (unframed) RESP view for V1 replication streaming
    /// (`SnapshotChunk::as_bytes`); never allocated on the on-disk V2 snapshot
    /// path (`SnapshotWriter::write_chunk`).
    raw_resp: std::sync::OnceLock<Vec<u8>>,
}

impl SnapshotChunk {
    pub fn new() -> SnapshotChunk {
        SnapshotChunk::default()
    }

    pub fn with_capacity(bytes: usize) -> SnapshotChunk {
        SnapshotChunk {
            bytes: Vec::with_capacity(bytes),
            records: 0,
            raw_resp: std::sync::OnceLock::new(),
        }
    }

    pub fn is_empty(&self) -> bool {
        self.records == 0
    }

    pub fn records(&self) -> u64 {
        self.records
    }

    pub fn bytes_len(&self) -> usize {
        self.bytes.len()
    }

    /// Clear all records while keeping the underlying byte buffer for reuse
    /// across shards (capping retained capacity to avoid holding onto a
    /// one-off spike from an oversized shard).
    pub fn clear(&mut self) {
        const MAX_RETAINED_CAPACITY: usize = 16 * 1024 * 1024;
        self.bytes.clear();
        self.records = 0;
        let _ = self.raw_resp.take();
        if self.bytes.capacity() > MAX_RETAINED_CAPACITY {
            self.bytes.shrink_to(MAX_RETAINED_CAPACITY);
        }
    }

    /// Raw (unframed) encoded RESP snapshot records accumulated in this chunk
    /// (used by the V1 replication snapshot stream; on-disk V2 snapshots write
    /// the checksum-framed buffer directly via [`SnapshotWriter::write_chunk`]).
    pub fn as_bytes(&self) -> &[u8] {
        self.raw_resp
            .get_or_init(|| strip_checksum_frames(&self.bytes))
    }

    /// Append one record, applying the same validation, escaping, and in-place
    /// checksum framing as [`SnapshotWriter::write`].
    pub fn push<B: AsRef<[u8]>>(&mut self, record: &[B]) -> io::Result<()> {
        encode_snapshot_record(record, &mut self.bytes)?;
        let _ = self.raw_resp.take();
        self.records += 1;
        Ok(())
    }

    /// Append one record made of `prefix` followed by `tail`, applying the
    /// same validation, escaping, and in-place checksum framing as
    /// [`SnapshotWriter::write`].
    pub fn push_prefixed<B: AsRef<[u8]>>(&mut self, prefix: &[&[u8]], tail: &[B]) -> io::Result<()> {
        let len = prefix.len().saturating_add(tail.len());
        let bad = |msg: &str| Err(io::Error::new(io::ErrorKind::InvalidInput, msg.to_string()));
        if len == 0 {
            return bad("a record needs at least one element");
        }
        let first = prefix
            .first()
            .copied()
            .or_else(|| tail.first().map(AsRef::as_ref));
        let escaped = first.is_some_and(is_reserved);
        let total = len as u64 + u64::from(escaped);
        if total > resp::MAX_COMMAND_ARGS {
            return bad("a record has too many elements");
        }
        if prefix.iter().any(|p| p.len() > resp::MAX_BULK_LEN)
            || tail.iter().any(|p| p.as_ref().len() > resp::MAX_BULK_LEN)
        {
            return bad("a record element is too large");
        }
        let size: usize = prefix.iter().map(|p| p.len() + 16).sum::<usize>()
            + tail.iter().map(|p| p.as_ref().len() + 16).sum::<usize>()
            + if escaped { 48 } else { 16 };
        frame_checksummed(&mut self.bytes, size, |out| {
            write_resp_header(out, b'*', total as usize);
            if escaped {
                write_resp_bulk(out, SNAPSHOT_ESCAPE);
            }
            for part in prefix {
                write_resp_bulk(out, part);
            }
            for part in tail {
                write_resp_bulk(out, part.as_ref());
            }
        });
        let _ = self.raw_resp.take();
        self.records += 1;
        Ok(())
    }

    /// Fast path for encoding a `STRING` snapshot record (`[SELECT db,] STRING
    /// key expiry value`), avoiding reserved-marker checks and slice-of-slices
    /// overhead on the 99% string case.
    pub fn push_string_record(
        &mut self,
        db_bytes: Option<&[u8]>,
        key: &[u8],
        expiry: &[u8],
        value: &[u8],
    ) -> io::Result<()> {
        if key.len() > resp::MAX_BULK_LEN || value.len() > resp::MAX_BULK_LEN {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                "a record element is too large",
            ));
        }
        let extra = db_bytes.map_or(0, |d| d.len() + 32);
        let size = key.len() + expiry.len() + value.len() + extra + 64;
        frame_checksummed(&mut self.bytes, size, |out| {
            if let Some(db) = db_bytes {
                out.extend_from_slice(b"*6\r\n$6\r\nSELECT\r\n");
                write_resp_bulk(out, db);
                out.extend_from_slice(b"$6\r\nSTRING\r\n");
            } else {
                out.extend_from_slice(b"*4\r\n$6\r\nSTRING\r\n");
            }
            write_resp_bulk(out, key);
            write_resp_bulk(out, expiry);
            write_resp_bulk(out, value);
        });
        let _ = self.raw_resp.take();
        self.records += 1;
        Ok(())
    }
}

/// Flush & initiate background page-cache writeback of `snapshot.resp.tmp`
/// every 1 MiB so dirty pages stay bounded (~2 MiB max) and the final `fsync`
/// does not saturate the NVMe queue or stall WAL writes.
const SNAPSHOT_SYNC_WINDOW: u64 = 1024 * 1024;

// `POSIX_FADV_DONTNEED` is 4 on all Linux architectures except s390x (where it
// is 6), so restrict this best-effort hint to 64-bit targets where 4 is exact.
#[cfg(all(
    target_os = "linux",
    any(target_arch = "x86_64", target_arch = "aarch64", target_arch = "riscv64")
))]
fn sync_range_and_evict(file: &File, prev_start: u64, prev_end: u64, cur_end: u64) {
    use std::os::unix::io::AsRawFd;
    const SYNC_FILE_RANGE_WAIT_BEFORE: u32 = 1;
    const SYNC_FILE_RANGE_WRITE: u32 = 2;
    const SYNC_FILE_RANGE_WAIT_AFTER: u32 = 4;
    const POSIX_FADV_DONTNEED: i32 = 4;
    extern "C" {
        fn sync_file_range(fd: i32, offset: i64, nbytes: i64, flags: u32) -> i32;
        fn posix_fadvise(fd: i32, offset: i64, len: i64, advice: i32) -> i32;
    }
    let fd = file.as_raw_fd();
    // SAFETY: `fd` is an open file descriptor owned by `file`. Both calls are
    // best-effort writeback/cache hints; durability still comes from the final
    // `sync_file()` in `commit_bytes()`.
    unsafe {
        if cur_end > prev_end {
            let _ = sync_file_range(
                fd,
                prev_end as i64,
                (cur_end - prev_end) as i64,
                SYNC_FILE_RANGE_WRITE,
            );
        }
        if prev_end > prev_start {
            let len = (prev_end - prev_start) as i64;
            let _ = sync_file_range(
                fd,
                prev_start as i64,
                len,
                SYNC_FILE_RANGE_WAIT_BEFORE | SYNC_FILE_RANGE_WRITE | SYNC_FILE_RANGE_WAIT_AFTER,
            );
            let _ = posix_fadvise(fd, prev_start as i64, len, POSIX_FADV_DONTNEED);
        }
    }
}

pub struct SnapshotWriter {
    out: Option<BufWriter<File>>,
    tmp: PathBuf,
    path: PathBuf,
    records: u64,
    bytes: u64,
    /// Offset up to which background writeback has already been waited on and
    /// evicted from the page cache.
    synced_offset: u64,
    /// Offset up to which background writeback has been initiated.
    flushed_offset: u64,
    scratch: Vec<u8>,
}

impl SnapshotWriter {
    /// Start a snapshot destined for `path`. `wal_generation` is stored in the
    /// header and returned by [`load_snapshot`]: the first log generation whose
    /// records are *not* reflected in this snapshot.
    pub fn create(path: impl AsRef<Path>, wal_generation: u64) -> io::Result<SnapshotWriter> {
        let path = path.as_ref().to_path_buf();
        let tmp = snapshot_tmp_path(&path);
        let file = File::create(&tmp)?;
        let mut writer = SnapshotWriter {
            out: Some(BufWriter::with_capacity(256 * 1024, file)),
            tmp,
            path,
            records: 0,
            bytes: 0,
            synced_offset: 0,
            flushed_offset: 0,
            scratch: Vec::new(),
        };
        writer.put(&[
            Bytes::from_static(SNAPSHOT_MAGIC),
            Bytes::from_static(SNAPSHOT_VERSION_V2),
            Bytes::from(wal_generation.to_string()),
        ])?;
        Ok(writer)
    }

    /// Initiate smooth background writeback when enough new bytes have
    /// accumulated since the last window, preventing huge dirty-page bursts at
    /// `commit` time.
    fn maybe_pace_writeback(&mut self) -> io::Result<()> {
        if self.bytes.saturating_sub(self.flushed_offset) < SNAPSHOT_SYNC_WINDOW {
            return Ok(());
        }
        let Some(out) = self.out.as_mut() else {
            return Ok(());
        };
        out.flush()?;
        #[cfg(all(
            target_os = "linux",
            any(target_arch = "x86_64", target_arch = "aarch64", target_arch = "riscv64")
        ))]
        sync_range_and_evict(out.get_ref(), self.synced_offset, self.flushed_offset, self.bytes);
        self.synced_offset = self.flushed_offset;
        self.flushed_offset = self.bytes;
        Ok(())
    }

    fn put(&mut self, record: &[Bytes]) -> io::Result<()> {
        check_record(record)?;
        self.scratch.clear();
        encode_into(record, &mut self.scratch);
        match &mut self.out {
            Some(out) => {
                out.write_all(&self.scratch)?;
                self.bytes += self.scratch.len() as u64;
                Ok(())
            }
            None => Err(closed_error()),
        }
    }

    /// Add one record.
    pub fn write(&mut self, record: &[Bytes]) -> io::Result<()> {
        self.scratch.clear();
        encode_snapshot_record(record, &mut self.scratch)?;
        match &mut self.out {
            Some(out) => {
                out.write_all(&self.scratch)?;
                self.bytes += self.scratch.len() as u64;
                self.records += 1;
            }
            None => return Err(closed_error()),
        }
        self.maybe_pace_writeback()
    }

    /// Write every record previously encoded into `chunk`.
    pub fn write_chunk(&mut self, chunk: &SnapshotChunk) -> io::Result<()> {
        if chunk.is_empty() {
            return Ok(());
        }
        match &mut self.out {
            Some(out) => {
                out.write_all(&chunk.bytes)?;
                self.bytes += chunk.bytes.len() as u64;
                self.records += chunk.records;
            }
            None => return Err(closed_error()),
        }
        self.maybe_pace_writeback()
    }

    /// Records written so far.
    pub fn records(&self) -> u64 {
        self.records
    }

    /// Bytes written so far (including the snapshot header).
    pub fn bytes(&self) -> u64 {
        self.bytes
    }

    /// Finish the file and publish it at its final path. On error the previous
    /// snapshot (if any) is still in place, with one exception: if the rename
    /// happened but the directory fsync failed, the new file is in place but
    /// could be replaced by the old one after a power failure.
    pub fn commit(self) -> io::Result<()> {
        self.commit_bytes().map(|_| ())
    }

    fn commit_bytes(mut self) -> io::Result<u64> {
        self.put(&[
            Bytes::from_static(SNAPSHOT_END),
            Bytes::from(self.records.to_string()),
        ])?;
        let total_bytes = self.bytes;
        let out = self.out.take().ok_or_else(closed_error)?;
        let result = (|| {
            let file = out.into_inner().map_err(|e| e.into_error())?;
            sync_file(&file, &self.tmp)?;
            drop(file);
            fs::rename(&self.tmp, &self.path)?;
            #[cfg(test)]
            trace::record(trace::Event::Rename(self.path.clone()));
            sync_dir(parent_dir(&self.path))
        })();
        if result.is_err() {
            let _ = fs::remove_file(&self.tmp);
        }
        result.map(|()| total_bytes)
    }
}

impl Drop for SnapshotWriter {
    fn drop(&mut self) {
        if self.out.take().is_some() {
            let _ = fs::remove_file(&self.tmp);
        }
    }
}

/// What [`load_snapshot`] read from a snapshot's header and footer.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct SnapshotInfo {
    /// The generation given to [`SnapshotWriter::create`].
    pub wal_generation: u64,
    /// Records in the snapshot (not counting header and footer).
    pub records: u64,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum SnapshotVersion {
    V1,
    V2,
}

/// Read the snapshot at `path`, calling `apply` for each record in order.
/// Returns `None` if there is no snapshot.
///
/// A snapshot is published whole or not at all, so a missing header, a missing
/// or mismatched footer, anything after the footer, or a torn tail is
/// corruption, not a crash artefact. That is only known at the end of the
/// file: on error, discard whatever `apply` built.
pub fn load_snapshot<F>(path: impl AsRef<Path>, mut apply: F) -> io::Result<Option<SnapshotInfo>>
where
    F: FnMut(Vec<Bytes>) -> io::Result<()>,
{
    let path = path.as_ref();
    match fs::metadata(path) {
        Ok(_) => {}
        Err(e) if e.kind() == io::ErrorKind::NotFound => return Ok(None),
        Err(e) => return Err(e),
    }

    let mut header_info: Option<(SnapshotVersion, u64)> = None;
    // The footer is recognised by its marker, which no data record carries
    // unescaped (see `SnapshotWriter`), not by its position.
    let mut footer: Option<u64> = None;
    let mut applied = 0u64;
    let report = replay_with_meta(path, |at, is_checksummed, mut record| {
        let Some((version, _)) = header_info else {
            let (ver, gen) = parse_header(&record)
                .ok_or_else(|| corrupt(path, at, "missing or unsupported snapshot header"))?;
            if ver == SnapshotVersion::V2 && !is_checksummed {
                return Err(corrupt(
                    path,
                    at,
                    "v2 snapshot record is missing checksum frame",
                ));
            }
            header_info = Some((ver, gen));
            return Ok(());
        };
        if version == SnapshotVersion::V2 && !is_checksummed {
            return Err(corrupt(
                path,
                at,
                "v2 snapshot record is missing checksum frame",
            ));
        }
        if footer.is_some() {
            return Err(corrupt(path, at, "record after the snapshot footer"));
        }
        let first = record[0].as_ref();
        if first == SNAPSHOT_END {
            footer = Some(
                parse_footer(&record)
                    .ok_or_else(|| corrupt(path, at, "malformed snapshot footer"))?,
            );
            return Ok(());
        }
        if first == SNAPSHOT_ESCAPE {
            // Canonical form only: escaped exactly when the writer escapes.
            if record.len() < 2 || !is_reserved(&record[1]) {
                return Err(corrupt(path, at, "malformed escaped record"));
            }
            record.remove(0);
        }
        apply(record)?;
        applied += 1;
        Ok(())
    })?;

    if report.is_torn() {
        return Err(corrupt(path, report.valid_len, "snapshot is truncated"));
    }
    let Some((_, wal_generation)) = header_info else {
        return Err(corrupt(path, 0, "missing snapshot header"));
    };
    if footer != Some(applied) {
        return Err(corrupt(
            path,
            report.valid_len,
            "snapshot footer is missing or does not match its contents",
        ));
    }
    Ok(Some(SnapshotInfo {
        wal_generation,
        records: applied,
    }))
}

/// A data record with this first element is stored escaped.
fn is_reserved(first: &[u8]) -> bool {
    first == SNAPSHOT_END || first == SNAPSHOT_ESCAPE
}

/// A number in the one form the writer produces: decimal digits, no sign, no
/// leading zero (except `0` itself), within `u64`.
fn parse_decimal(bytes: &[u8]) -> Option<u64> {
    let canonical = !bytes.is_empty()
        && bytes.iter().all(u8::is_ascii_digit)
        && (bytes[0] != b'0' || bytes.len() == 1);
    if !canonical {
        return None;
    }
    std::str::from_utf8(bytes).ok()?.parse().ok()
}

fn parse_header(record: &[Bytes]) -> Option<(SnapshotVersion, u64)> {
    match record {
        [magic, version, generation] if magic.as_ref() == SNAPSHOT_MAGIC => {
            let ver = match version.as_ref() {
                SNAPSHOT_VERSION_V1 => SnapshotVersion::V1,
                SNAPSHOT_VERSION_V2 => SnapshotVersion::V2,
                _ => return None,
            };
            Some((ver, parse_decimal(generation)?))
        }
        _ => None,
    }
}

fn parse_footer(record: &[Bytes]) -> Option<u64> {
    match record {
        [magic, count] if magic.as_ref() == SNAPSHOT_END => parse_decimal(count),
        _ => None,
    }
}

// ---------------------------------------------------------------------------
// Data directory: snapshot + generations of log
// ---------------------------------------------------------------------------

/// The snapshot file inside a data directory.
pub fn snapshot_path(dir: impl AsRef<Path>) -> PathBuf {
    dir.as_ref().join(SNAPSHOT_FILE)
}

/// The log file for `generation` inside a data directory.
pub fn wal_path(dir: impl AsRef<Path>, generation: u64) -> PathBuf {
    dir.as_ref().join(format!("wal-{generation:020}.log"))
}

fn parse_wal_name(name: &str) -> Option<u64> {
    let digits = name.strip_prefix("wal-")?.strip_suffix(".log")?;
    if digits.len() == 20 && digits.bytes().all(|b| b.is_ascii_digit()) {
        digits.parse().ok()
    } else {
        None
    }
}

/// Generations with a log file in `dir`, ascending.
fn wal_generations(dir: &Path) -> io::Result<Vec<u64>> {
    let mut generations = Vec::new();
    for entry in fs::read_dir(dir)? {
        if let Some(generation) = entry?.file_name().to_str().and_then(parse_wal_name) {
            generations.push(generation);
        }
    }
    generations.sort_unstable();
    Ok(generations)
}

/// Where a record handed to the [`DataDir::open`] callback came from.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Source {
    /// The snapshot file. These come first.
    Snapshot,
    /// A log file. These come second, oldest first.
    Wal,
}

/// What [`DataDir::open`] found and did.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub struct Recovery {
    /// Records applied from the snapshot.
    pub snapshot_records: u64,
    /// Records applied from log files.
    pub wal_records: u64,
    /// Bytes of torn final record removed from the log.
    pub truncated_bytes: u64,
    /// The log generation now being appended to.
    pub wal_generation: u64,
}

struct DirState {
    /// Highest generation ever asked for, so a failed rotation's name is not
    /// reused.
    last_generation: u64,
    snapshotting: bool,
}

struct DirInner {
    dir: PathBuf,
    wal: Wal,
    state: Mutex<DirState>,
    /// Size in bytes of the most recently published `snapshot.resp`, or 0 if
    /// no snapshot exists yet.
    snapshot_bytes: AtomicU64,
    /// Total size in bytes of surviving log files older than the current
    /// generation (0 in normal operation; non-zero after a mid-snapshot crash
    /// or an abandoned/failed snapshot).
    prior_wal_bytes: AtomicU64,
    /// Held for its advisory lock. Last, so the log is closed before the lock
    /// is released.
    _lock: DirLock,
}

/// The data directory's lock file, locked; dropping it unlocks explicitly.
///
/// Closing the descriptor is not enough. The lock belongs to the open file
/// description, and a process being spawned by any thread holds a copy of
/// every descriptor of its parent (close-on-exec ones included: `std` opens
/// all files with `O_CLOEXEC`) until its `exec` completes. If that copy is the
/// last one, the lock outlives the close and an immediate re-open reports the
/// directory busy. Unlocking acts on the description itself, so the lock is
/// free as soon as the handle is dropped whatever children hold.
struct DirLock(File);

impl Drop for DirLock {
    fn drop(&mut self) {
        if let Err(e) = self.0.unlock() {
            tracing::warn!("unlocking the data directory: {e}");
        }
    }
}

/// A directory holding one snapshot and the log generations that follow it.
/// Implements the crash-safe sequence in the module documentation.
pub struct DataDir {
    inner: Arc<DirInner>,
}

impl DataDir {
    /// Recover the directory's contents and open it for appending.
    ///
    /// Creates the directory if needed and takes an exclusive lock on it (a
    /// second `open`, from this or another process, fails). Then `apply` is
    /// called for every snapshot record and after that for every surviving log
    /// record, in order, exactly once each. A torn final log record is
    /// truncated away. Log files that the snapshot already covers are deleted.
    ///
    /// If this returns an error, whatever `apply` built is incomplete and must
    /// be thrown away. An error from `apply` aborts recovery and is returned.
    pub fn open<F>(
        dir: impl AsRef<Path>,
        policy: FsyncPolicy,
        mut apply: F,
    ) -> io::Result<(DataDir, Recovery)>
    where
        F: FnMut(Source, Vec<Bytes>) -> io::Result<()>,
    {
        let dir = dir.as_ref().to_path_buf();
        create_dir_durable(&dir)?;
        let lock = OpenOptions::new()
            .write(true)
            .create(true)
            .truncate(false)
            .open(dir.join(LOCK_FILE))?;
        let lock = match lock.try_lock() {
            Ok(()) => DirLock(lock),
            Err(TryLockError::WouldBlock) => {
                return Err(io::Error::new(
                    io::ErrorKind::ResourceBusy,
                    format!("{} is in use by another instance", dir.display()),
                ))
            }
            Err(TryLockError::Error(e)) => return Err(e),
        };

        let snapshot = snapshot_path(&dir);
        match fs::remove_file(snapshot_tmp_path(&snapshot)) {
            Ok(()) => {}
            Err(e) if e.kind() == io::ErrorKind::NotFound => {}
            Err(e) => return Err(e),
        }

        let mut recovery = Recovery::default();
        let info = load_snapshot(&snapshot, |record| apply(Source::Snapshot, record))?;
        let snapshot_bytes = if info.is_some() {
            fs::metadata(&snapshot)?.len()
        } else {
            0
        };
        let base = info.map_or(0, |i| i.wal_generation);
        recovery.snapshot_records = info.map_or(0, |i| i.records);

        let mut generations = wal_generations(&dir)?;
        if info.is_none() && generations.first().is_some_and(|&first| first != 0) {
            // Generation 0 is deleted only once a snapshot covering it is
            // durable, so this is a snapshot that has gone missing.
            return Err(corrupt(
                &snapshot,
                0,
                "snapshot is missing but the log does not start at generation 0",
            ));
        }
        let mut removed = false;
        for &generation in generations.iter().filter(|&&g| g < base) {
            fs::remove_file(wal_path(&dir, generation))?;
            removed = true;
        }
        if removed {
            sync_dir(&dir)?;
        }
        generations.retain(|&g| g >= base);

        let mut prior_wal_bytes = 0u64;
        for (index, &generation) in generations.iter().enumerate() {
            let path = wal_path(&dir, generation);
            let report = replay(&path, |record| apply(Source::Wal, record))?;
            recovery.wal_records += report.records;
            if index + 1 < generations.len() {
                prior_wal_bytes = prior_wal_bytes.saturating_add(report.valid_len);
            }
            if !report.is_torn() {
                continue;
            }
            // A crash tears only the file being appended to. A later file may
            // exist if a rotation had just created it (or failed to remove it),
            // but then it is empty.
            for &later in &generations[index + 1..] {
                if fs::metadata(wal_path(&dir, later))?.len() != 0 {
                    return Err(corrupt(
                        &path,
                        report.valid_len,
                        "incomplete record in a log file that is followed by later records",
                    ));
                }
            }
            truncate_to(&path, report.valid_len)?;
            recovery.truncated_bytes += report.torn_bytes();
        }

        let current = generations.last().copied().unwrap_or(base);
        recovery.wal_generation = current;
        let wal = Wal::open(wal_path(&dir, current), policy)?;
        let inner = Arc::new(DirInner {
            dir,
            wal,
            state: Mutex::new(DirState {
                last_generation: current,
                snapshotting: false,
            }),
            snapshot_bytes: AtomicU64::new(snapshot_bytes),
            prior_wal_bytes: AtomicU64::new(prior_wal_bytes),
            _lock: lock,
        });
        Ok((DataDir { inner }, recovery))
    }

    /// The directory.
    pub fn path(&self) -> &Path {
        &self.inner.dir
    }

    /// The log, for `submit` / `wait` / `append` / `sync`. Do not call
    /// [`Wal::rotate`] on it yourself.
    pub fn wal(&self) -> &Wal {
        &self.inner.wal
    }

    /// Size in bytes of the most recently published snapshot, or `0` if none
    /// exists yet.
    pub fn snapshot_bytes(&self) -> u64 {
        self.inner.snapshot_bytes.load(Ordering::Acquire)
    }

    /// Total size in bytes of the uncompacted write-ahead log (the current
    /// generation plus any older generations that have not yet been covered
    /// by a committed snapshot).
    pub fn wal_bytes(&self) -> u64 {
        let current = fs::metadata(self.inner.wal.path()).map_or(0, |m| m.len());
        self.inner.prior_wal_bytes.load(Ordering::Acquire).saturating_add(current)
    }

    /// Cut the log and start a snapshot of the state as of that cut (steps 1
    /// and 2 of the module documentation).
    ///
    /// Call this while holding a lock that keeps every `submit` out, and
    /// capture (or keep locked) the state to dump before letting writers back
    /// in: the snapshot must hold exactly the effects of the records accepted
    /// before this call. Writing the records and committing can then happen on
    /// any thread. Only one snapshot can be in progress at a time.
    ///
    /// Blocks until the log written so far is fsynced. If it fails, or the
    /// returned [`Snapshot`] is dropped or fails to commit, nothing is lost:
    /// the old snapshot and all log files stay.
    pub fn begin_snapshot(&self) -> io::Result<Snapshot> {
        let mut st = self.inner.state.lock();
        if st.snapshotting {
            return Err(io::Error::new(
                io::ErrorKind::ResourceBusy,
                "a snapshot is already in progress",
            ));
        }
        // Refuse rather than wrap: a wrapped generation would sort before the
        // ones it follows and make recovery apply records twice.
        let generation = st.last_generation.checked_add(1).ok_or_else(|| {
            io::Error::other("the log generation counter is exhausted; no further snapshot is possible")
        })?;
        st.last_generation = generation;
        self.inner.wal.rotate(wal_path(&self.inner.dir, generation))?;
        let writer = SnapshotWriter::create(snapshot_path(&self.inner.dir), generation)?;
        st.snapshotting = true;
        Ok(Snapshot {
            dir: Arc::clone(&self.inner),
            writer: Some(writer),
            generation,
            committed: false,
        })
    }

    /// Prepare a snapshot outside any global store lock: reserves the next
    /// WAL generation, creates and directory-syncs the new empty WAL file, and
    /// creates `snapshot.resp.tmp` with its header.
    ///
    /// Call [`PreparedSnapshot::enqueue_cut`] while holding all shard locks
    /// (pure in-memory, zero disk I/O), release all shard locks, and then call
    /// [`CutSnapshot::finish`] to complete the WAL rotation and obtain the
    /// [`Snapshot`] writer.
    pub(crate) fn prepare_snapshot(&self) -> io::Result<PreparedSnapshot> {
        let generation = {
            let mut st = self.inner.state.lock();
            if st.snapshotting {
                return Err(io::Error::new(
                    io::ErrorKind::ResourceBusy,
                    "a snapshot is already in progress",
                ));
            }
            let generation = st.last_generation.checked_add(1).ok_or_else(|| {
                io::Error::other(
                    "the log generation counter is exhausted; no further snapshot is possible",
                )
            })?;
            st.last_generation = generation;
            st.snapshotting = true;
            generation
        };
        let next_wal_path = wal_path(&self.inner.dir, generation);
        let setup = (|| -> io::Result<(File, SnapshotWriter)> {
            let wal_file = OpenOptions::new()
                .append(true)
                .create_new(true)
                .open(&next_wal_path)?;
            if let Err(e) = sync_dir(parent_dir(&next_wal_path)) {
                drop(wal_file);
                let _ = fs::remove_file(&next_wal_path);
                return Err(e);
            }
            let writer = SnapshotWriter::create(snapshot_path(&self.inner.dir), generation)?;
            Ok((wal_file, writer))
        })();
        match setup {
            Ok((wal_file, writer)) => Ok(PreparedSnapshot {
                dir: Arc::clone(&self.inner),
                generation,
                next_wal_path,
                wal_file: Some(wal_file),
                writer: Some(writer),
                handed_off: false,
            }),
            Err(e) => {
                self.inner.state.lock().snapshotting = false;
                Err(e)
            }
        }
    }

    /// Flush, fsync and close the log. See [`Wal::close`].
    pub fn close(&self) -> io::Result<()> {
        self.inner.wal.close()
    }
}

impl fmt::Debug for DataDir {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("DataDir").field("dir", &self.inner.dir).finish()
    }
}

/// Handle for a WAL rotation queued in memory by
/// [`Wal::enqueue_rotate_preopened`].
pub(crate) struct PendingRotate(mpsc::Receiver<io::Result<()>>);

/// A snapshot whose next WAL file and `.tmp` file have been created outside
/// any global store lock. Call [`PreparedSnapshot::enqueue_cut`] under the
/// global cut lock (zero disk I/O), then [`CutSnapshot::finish`] after
/// releasing it.
pub(crate) struct PreparedSnapshot {
    dir: Arc<DirInner>,
    generation: u64,
    next_wal_path: PathBuf,
    wal_file: Option<File>,
    writer: Option<SnapshotWriter>,
    handed_off: bool,
}

impl PreparedSnapshot {
    /// Queue the WAL cut in memory (zero disk I/O). Call while holding all
    /// shard locks so every pre-cut write stays in the old generation and
    /// every post-cut write goes to the new generation.
    pub(crate) fn enqueue_cut(mut self) -> io::Result<CutSnapshot> {
        let wal_file = self.wal_file.take().ok_or_else(closed_error)?;
        let pending = self
            .dir
            .wal
            .enqueue_rotate_preopened(self.next_wal_path.clone(), wal_file)?;
        let writer = self.writer.take().ok_or_else(closed_error)?;
        let dir = Arc::clone(&self.dir);
        let generation = self.generation;
        self.handed_off = true;
        Ok(CutSnapshot {
            dir,
            generation,
            writer: Some(writer),
            pending: Some(pending),
            handed_off: false,
        })
    }
}

impl Drop for PreparedSnapshot {
    fn drop(&mut self) {
        if self.handed_off {
            return;
        }
        self.writer = None;
        self.wal_file = None;
        let _ = fs::remove_file(&self.next_wal_path);
        self.dir.state.lock().snapshotting = false;
    }
}

/// A snapshot whose WAL cut has been queued in memory and is awaiting
/// completion outside the global store lock.
pub(crate) struct CutSnapshot {
    dir: Arc<DirInner>,
    generation: u64,
    writer: Option<SnapshotWriter>,
    pending: Option<PendingRotate>,
    handed_off: bool,
}

impl CutSnapshot {
    /// Complete the queued WAL rotation (fsyncing the previous WAL generation
    /// and switching to the pre-opened file) and return the [`Snapshot`].
    pub(crate) fn finish(mut self) -> io::Result<Snapshot> {
        let pending = self.pending.take().ok_or_else(closed_error)?;
        self.dir.wal.finish_rotate(pending)?;
        let writer = self.writer.take().ok_or_else(closed_error)?;
        let dir = Arc::clone(&self.dir);
        let generation = self.generation;
        self.handed_off = true;
        Ok(Snapshot {
            dir,
            writer: Some(writer),
            generation,
            committed: false,
        })
    }
}

impl Drop for CutSnapshot {
    fn drop(&mut self) {
        if self.handed_off {
            return;
        }
        self.writer = None;
        self.pending = None;
        // Refresh prior WAL bytes if rotation had already switched files.
        let current_gen = self
            .dir
            .wal
            .path()
            .file_name()
            .and_then(|n| n.to_str())
            .and_then(parse_wal_name)
            .unwrap_or(0);
        let prior = wal_generations(&self.dir.dir).map_or(0, |gens| {
            gens.into_iter()
                .filter(|&g| g < current_gen)
                .map(|g| fs::metadata(wal_path(&self.dir.dir, g)).map_or(0, |m| m.len()))
                .sum()
        });
        self.dir.prior_wal_bytes.store(prior, Ordering::Release);
        self.dir.state.lock().snapshotting = false;
    }
}

/// A snapshot being written; from [`DataDir::begin_snapshot`]. Dropping it
/// without [`commit`](Snapshot::commit) abandons it.
pub struct Snapshot {
    dir: Arc<DirInner>,
    writer: Option<SnapshotWriter>,
    generation: u64,
    committed: bool,
}

/// Incrementally shrink a retired WAL file larger than `step` (`32 MiB`) in
/// `step`-sized steps before unlinking it, bounding per-transaction extent-free
/// metadata work in the filesystem allocator. Best-effort: open, permission or
/// truncate errors (e.g. on read-only test directories) are ignored so
/// `fs::remove_file` proceeds normally.
fn incremental_truncate_before_unlink(path: &Path) {
    incremental_truncate_with_step(path, WAL_TRUNCATE_STEP);
}

fn incremental_truncate_with_step(path: &Path, step: u64) {
    if step == 0 {
        return;
    }
    let Ok(len) = fs::metadata(path).map(|m| m.len()) else {
        return;
    };
    if len <= step {
        return;
    }
    let Ok(file) = OpenOptions::new().write(true).open(path) else {
        return;
    };
    let mut target = len - step;
    loop {
        if file.set_len(target).is_err() {
            break;
        }
        if target == 0 {
            break;
        }
        if target <= step {
            let _ = file.set_len(0);
            break;
        }
        target -= step;
        thread::yield_now();
    }
}

impl Snapshot {
    /// Add one record.
    pub fn write(&mut self, record: &[Bytes]) -> io::Result<()> {
        match &mut self.writer {
            Some(writer) => writer.write(record),
            None => Err(closed_error()),
        }
    }

    /// Write every record previously encoded into `chunk`.
    pub fn write_chunk(&mut self, chunk: &SnapshotChunk) -> io::Result<()> {
        match &mut self.writer {
            Some(writer) => writer.write_chunk(chunk),
            None => Err(closed_error()),
        }
    }

    /// Bytes written so far (including the snapshot header).
    pub fn bytes(&self) -> u64 {
        self.writer.as_ref().map_or(0, SnapshotWriter::bytes)
    }

    /// Publish the snapshot durably, then delete the log files it covers
    /// (steps 3 and 4). An error means the snapshot was not published (or, if
    /// only the final directory fsync failed, may not survive a power cut); in
    /// both cases no log file has been deleted.
    pub fn commit(mut self) -> io::Result<()> {
        let writer = self.writer.take().ok_or_else(closed_error)?;
        let bytes = writer.commit_bytes()?;
        self.committed = true;
        self.dir.snapshot_bytes.store(bytes, Ordering::Release);
        // From here on the snapshot is durable and failures only leave files
        // behind that the next startup removes.
        let dir = &self.dir.dir;
        let mut remaining_prior = 0u64;
        match wal_generations(dir) {
            Ok(generations) => {
                for generation in generations.into_iter().filter(|&g| g < self.generation) {
                    let path = wal_path(dir, generation);
                    incremental_truncate_before_unlink(&path);
                    if let Err(e) = fs::remove_file(&path) {
                        tracing::warn!("removing log generation {generation}: {e}");
                        remaining_prior = remaining_prior
                            .saturating_add(fs::metadata(&path).map_or(0, |m| m.len()));
                    }
                }
                if let Err(e) = sync_dir(dir) {
                    tracing::warn!("syncing {}: {e}", dir.display());
                }
            }
            Err(e) => tracing::warn!("listing {}: {e}", dir.display()),
        }
        self.dir.prior_wal_bytes.store(remaining_prior, Ordering::Release);
        Ok(())
    }
}

impl Drop for Snapshot {
    fn drop(&mut self) {
        // Remove the temporary file (if not committed) before letting the
        // next snapshot start.
        self.writer = None;
        if !self.committed {
            // The log was rotated in `begin_snapshot`, so the previous
            // generation(s) remain uncompacted on disk.
            let prior = wal_generations(&self.dir.dir).map_or(0, |gens| {
                gens.into_iter()
                    .filter(|&g| g < self.generation)
                    .map(|g| fs::metadata(wal_path(&self.dir.dir, g)).map_or(0, |m| m.len()))
                    .sum()
            });
            self.dir.prior_wal_bytes.store(prior, Ordering::Release);
        }
        self.dir.state.lock().snapshotting = false;
    }
}

// ---------------------------------------------------------------------------
// Tests that need to inject I/O failures (the rest are in tests/persist.rs)
// ---------------------------------------------------------------------------

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::atomic::AtomicBool;

    /// What the fake disk has seen, and what it should do next.
    #[derive(Default)]
    struct Disk {
        written: Mutex<Vec<u8>>,
        /// Length of `written` at the last successful sync.
        synced_len: AtomicU64,
        syncs: AtomicU64,
        fail_writes: AtomicBool,
        fail_syncs: AtomicBool,
        sync_delay_ms: AtomicU64,
        /// While set, `sync` waits (after counting itself in `syncs_entered`).
        hold_syncs: AtomicBool,
        syncs_entered: AtomicU64,
        /// While set, `write_all` waits (after counting itself in `writes_entered`).
        hold_writes: AtomicBool,
        writes_entered: AtomicU64,
        /// `(offset, len)` ranges passed to `Sink::hint_writeback`.
        writeback_hints: Mutex<Vec<(u64, u64)>>,
    }

    struct FakeSink(Arc<Disk>);

    impl Sink for FakeSink {
        fn write_all(&self, buf: &[u8]) -> io::Result<()> {
            self.0.writes_entered.fetch_add(1, Ordering::SeqCst);
            while self.0.hold_writes.load(Ordering::SeqCst) {
                thread::sleep(Duration::from_millis(1));
            }
            if self.0.fail_writes.load(Ordering::SeqCst) {
                return Err(io::Error::new(io::ErrorKind::StorageFull, "disk full"));
            }
            self.0.written.lock().extend_from_slice(buf);
            Ok(())
        }

        fn sync(&self) -> io::Result<()> {
            self.0.syncs_entered.fetch_add(1, Ordering::SeqCst);
            while self.0.hold_syncs.load(Ordering::SeqCst) {
                thread::sleep(Duration::from_millis(1));
            }
            let delay = self.0.sync_delay_ms.load(Ordering::SeqCst);
            if delay > 0 {
                thread::sleep(Duration::from_millis(delay));
            }
            if self.0.fail_syncs.load(Ordering::SeqCst) {
                return Err(io::Error::other("fsync failed"));
            }
            self.0.syncs.fetch_add(1, Ordering::SeqCst);
            let len = self.0.written.lock().len() as u64;
            self.0.synced_len.store(len, Ordering::SeqCst);
            Ok(())
        }

        fn hint_writeback(&self, offset: u64, len: u64) {
            self.0.writeback_hints.lock().push((offset, len));
        }
    }

    /// A log on a fake disk. Rotation targets are fake disks too, pushed onto
    /// the returned list; `fail_rotate` makes creating one fail.
    struct Rig {
        wal: Arc<Wal>,
        disk: Arc<Disk>,
        rotated: Arc<Mutex<Vec<Arc<Disk>>>>,
        fail_rotate: Arc<AtomicBool>,
    }

    fn rig(policy: FsyncPolicy) -> Rig {
        let disk = Arc::new(Disk::default());
        let rotated = Arc::new(Mutex::new(Vec::new()));
        let fail_rotate = Arc::new(AtomicBool::new(false));
        let (list, fail) = (Arc::clone(&rotated), Arc::clone(&fail_rotate));
        let opener: Opener = Box::new(move |_path| {
            if fail.load(Ordering::SeqCst) {
                return Err(io::Error::new(io::ErrorKind::PermissionDenied, "read-only"));
            }
            let next = Arc::new(Disk::default());
            list.lock().push(Arc::clone(&next));
            Ok(Arc::new(FakeSink(next)) as Arc<dyn Sink>)
        });
        let wal = Wal::start(
            PathBuf::from("fake"),
            Arc::new(FakeSink(Arc::clone(&disk))),
            0,
            opener,
            policy,
        )
        .unwrap();
        Rig {
            wal: Arc::new(wal),
            disk,
            rotated,
            fail_rotate,
        }
    }

    fn rec(parts: &[&str]) -> Vec<Bytes> {
        parts.iter().map(|p| Bytes::copy_from_slice(p.as_bytes())).collect()
    }

    fn decode(bytes: &[u8]) -> Vec<Vec<Bytes>> {
        let mut out = Vec::new();
        let mut pos = 0;
        while pos < bytes.len() {
            let expected = parse_checksum_header(&bytes[pos..])
                .expect("valid checksum header")
                .expect("complete checksum header");
            let resp_start = pos + CHECKSUM_FRAME_LEN;
            let (record, used) = resp::parse_command(&bytes[resp_start..]).unwrap();
            assert_eq!(
                xxh3_64(&bytes[resp_start..resp_start + used]),
                expected,
                "checksum mismatch in FakeSink buffer at offset {pos}"
            );
            out.push(record);
            pos = resp_start + used;
        }
        out
    }

    fn wait_until(what: &str, mut done: impl FnMut() -> bool) {
        let deadline = Instant::now() + Duration::from_secs(10);
        while !done() {
            assert!(Instant::now() < deadline, "timed out waiting for {what}");
            thread::sleep(Duration::from_millis(5));
        }
    }

    #[test]
    fn always_returns_only_after_the_record_is_synced() {
        let r = rig(FsyncPolicy::Always);
        for i in 0..20 {
            r.wal.append(&rec(&["SET", "k", &i.to_string()])).unwrap();
            let len = r.disk.written.lock().len() as u64;
            assert_eq!(r.disk.synced_len.load(Ordering::SeqCst), len);
            assert_eq!(decode(&r.disk.written.lock()).len(), i + 1);
        }
        assert_eq!(r.wal.stats(), WalStats { records: 20, fsyncs: 20 });
    }

    #[test]
    fn concurrent_appenders_share_fsyncs() {
        let r = rig(FsyncPolicy::Always);
        r.disk.sync_delay_ms.store(5, Ordering::SeqCst);
        let (threads, each) = (16, 25);
        let handles: Vec<_> = (0..threads)
            .map(|t| {
                let wal = Arc::clone(&r.wal);
                thread::spawn(move || {
                    for i in 0..each {
                        wal.append(&rec(&["R", &t.to_string(), &i.to_string()])).unwrap();
                    }
                })
            })
            .collect();
        for h in handles {
            h.join().unwrap();
        }
        let total = (threads * each) as u64;
        assert_eq!(decode(&r.disk.written.lock()).len() as u64, total);
        let syncs = r.disk.syncs.load(Ordering::SeqCst);
        // One fsync per record would be `total`; with every thread blocked on
        // a 5 ms fsync, each fsync must carry several records.
        assert!(syncs <= total / 4, "{syncs} fsyncs for {total} records");
    }

    #[test]
    fn failed_fsync_fails_every_waiter_and_poisons_the_log() {
        let r = rig(FsyncPolicy::Always);
        r.wal.append(&rec(&["ok"])).unwrap();
        r.disk.fail_syncs.store(true, Ordering::SeqCst);
        r.disk.sync_delay_ms.store(50, Ordering::SeqCst);
        let handles: Vec<_> = (0..8)
            .map(|t| {
                let wal = Arc::clone(&r.wal);
                thread::spawn(move || wal.append(&rec(&["lost", &t.to_string()])))
            })
            .collect();
        for h in handles {
            let err = h.join().unwrap().unwrap_err();
            assert!(err.to_string().contains("fsync failed"), "{err}");
        }
        // Even if the disk recovers, the log does not carry on.
        r.disk.fail_syncs.store(false, Ordering::SeqCst);
        let before = r.disk.written.lock().len();
        assert!(r.wal.append(&rec(&["after"])).is_err());
        assert!(r.wal.submit(&rec(&["after"])).is_err());
        assert!(r.wal.sync().is_err());
        assert!(r.wal.rotate("elsewhere").is_err());
        assert!(r.wal.close().is_err());
        assert_eq!(r.disk.written.lock().len(), before);
        assert_eq!(r.disk.syncs.load(Ordering::SeqCst), 1);
    }

    #[test]
    fn failed_write_is_reported_under_always() {
        let r = rig(FsyncPolicy::Always);
        r.disk.fail_writes.store(true, Ordering::SeqCst);
        let err = r.wal.append(&rec(&["x"])).unwrap_err();
        assert_eq!(err.kind(), io::ErrorKind::StorageFull);
        assert!(r.wal.append(&rec(&["y"])).is_err());
        // A ticket that did become durable earlier still reports success.
        let r = rig(FsyncPolicy::Always);
        let ticket = r.wal.submit(&rec(&["x"])).unwrap();
        r.wal.wait(ticket).unwrap();
        r.disk.fail_writes.store(true, Ordering::SeqCst);
        assert!(r.wal.append(&rec(&["y"])).is_err());
        r.wal.wait(ticket).unwrap();
    }

    #[test]
    fn everysec_returns_before_fsync_and_syncs_within_about_a_second() {
        let r = rig(FsyncPolicy::EverySec);
        let start = Instant::now();
        for i in 0..100 {
            r.wal.append(&rec(&["SET", "k", &i.to_string()])).unwrap();
        }
        assert!(start.elapsed() < Duration::from_millis(500));
        assert_eq!(r.disk.syncs.load(Ordering::SeqCst), 0);
        // Written straight away, without waiting for the timer.
        wait_until("records to be written", || decode(&r.disk.written.lock()).len() == 100);
        assert!(start.elapsed() < Duration::from_millis(900));
        assert_eq!(r.disk.syncs.load(Ordering::SeqCst), 0);
        wait_until("the periodic fsync", || r.disk.syncs.load(Ordering::SeqCst) == 1);
        let elapsed = start.elapsed();
        assert!(elapsed >= Duration::from_millis(900), "{elapsed:?}");
        assert!(elapsed < Duration::from_millis(3000), "{elapsed:?}");
        let len = r.disk.written.lock().len() as u64;
        assert_eq!(r.disk.synced_len.load(Ordering::SeqCst), len);
        // Nothing new: no more fsyncs.
        thread::sleep(Duration::from_millis(1200));
        assert_eq!(r.disk.syncs.load(Ordering::SeqCst), 1);
    }

    #[test]
    fn everysec_sync_and_close_force_an_fsync() {
        let r = rig(FsyncPolicy::EverySec);
        r.wal.append(&rec(&["a"])).unwrap();
        r.wal.sync().unwrap();
        assert_eq!(r.disk.syncs.load(Ordering::SeqCst), 1);
        r.wal.append(&rec(&["b"])).unwrap();
        r.wal.close().unwrap();
        assert_eq!(r.disk.syncs.load(Ordering::SeqCst), 2);
        let len = r.disk.written.lock().len() as u64;
        assert_eq!(r.disk.synced_len.load(Ordering::SeqCst), len);
        assert_eq!(decode(&r.disk.written.lock()), vec![rec(&["a"]), rec(&["b"])]);
        // Closed: no more appends, and closing again is fine.
        let err = r.wal.append(&rec(&["c"])).unwrap_err();
        assert_eq!(err.kind(), io::ErrorKind::BrokenPipe);
        r.wal.close().unwrap();
        r.wal.sync().unwrap();
    }

    #[test]
    fn everysec_reports_a_write_error_to_later_appends() {
        let r = rig(FsyncPolicy::EverySec);
        r.disk.fail_writes.store(true, Ordering::SeqCst);
        // Accepted before the writer has touched the disk.
        let ticket = r.wal.submit(&rec(&["x"])).unwrap();
        wait_until("the failure to surface", || r.wal.append(&rec(&["y"])).is_err());
        let err = r.wal.append(&rec(&["z"])).unwrap_err();
        assert_eq!(err.kind(), io::ErrorKind::StorageFull);
        assert!(r.wal.wait(ticket).is_err());
        assert!(r.wal.sync().is_err());
        assert!(r.wal.close().is_err());
    }

    #[test]
    fn everysec_reports_an_fsync_error_to_later_appends() {
        let r = rig(FsyncPolicy::EverySec);
        r.disk.fail_syncs.store(true, Ordering::SeqCst);
        r.wal.append(&rec(&["x"])).unwrap();
        wait_until("the failure to surface", || r.wal.append(&rec(&["y"])).is_err());
        assert!(r.wal.append(&rec(&["z"])).unwrap_err().to_string().contains("fsync failed"));
    }

    #[test]
    fn rotation_syncs_the_old_file_and_splits_records_in_order() {
        let r = rig(FsyncPolicy::EverySec);
        r.wal.append(&rec(&["a"])).unwrap();
        r.wal.append(&rec(&["b"])).unwrap();
        r.wal.rotate("next").unwrap();
        // The old file was fsynced as part of the switch, despite `EverySec`.
        assert_eq!(decode(&r.disk.written.lock()), vec![rec(&["a"]), rec(&["b"])]);
        let len = r.disk.written.lock().len() as u64;
        assert_eq!(r.disk.synced_len.load(Ordering::SeqCst), len);
        assert_eq!(r.wal.path(), PathBuf::from("next"));
        r.wal.append(&rec(&["c"])).unwrap();
        r.wal.close().unwrap();
        let next = Arc::clone(&r.rotated.lock()[0]);
        assert_eq!(decode(&next.written.lock()), vec![rec(&["c"])]);
        assert_eq!(decode(&r.disk.written.lock()).len(), 2);
    }

    #[test]
    fn rotation_that_cannot_create_the_file_leaves_the_log_working() {
        let r = rig(FsyncPolicy::Always);
        r.wal.append(&rec(&["a"])).unwrap();
        r.fail_rotate.store(true, Ordering::SeqCst);
        let err = r.wal.rotate("next").unwrap_err();
        assert_eq!(err.kind(), io::ErrorKind::PermissionDenied);
        assert_eq!(r.wal.path(), PathBuf::from("fake"));
        r.wal.append(&rec(&["b"])).unwrap();
        assert_eq!(decode(&r.disk.written.lock()), vec![rec(&["a"]), rec(&["b"])]);
    }

    #[test]
    fn rotation_fails_the_log_if_the_old_file_cannot_be_synced() {
        let r = rig(FsyncPolicy::EverySec);
        r.wal.append(&rec(&["a"])).unwrap();
        r.disk.fail_syncs.store(true, Ordering::SeqCst);
        assert!(r.wal.rotate("next").unwrap_err().to_string().contains("fsync failed"));
        assert!(r.rotated.lock().is_empty());
        assert!(r.wal.append(&rec(&["b"])).is_err());
    }

    /// Once `rotate` has reported a failed fsync, no `submit` may be accepted:
    /// under `EverySec` an accepted record's append returns `Ok`, and the
    /// failed writer then discards it. So the log must be marked failed before
    /// the reply goes out. Deterministic: the test holds the state lock (which
    /// marking the log failed needs) while the writer's fsync fails, so a
    /// writer that replies first is caught replying with the log unmarked.
    #[test]
    fn failed_rotation_poisons_the_log_before_rotate_returns() {
        let r = rig(FsyncPolicy::EverySec);
        r.wal.append(&rec(&["a"])).unwrap();
        r.disk.hold_syncs.store(true, Ordering::SeqCst);
        r.disk.fail_syncs.store(true, Ordering::SeqCst);
        let (tx, rx) = mpsc::channel();
        let rotator = {
            let wal = Arc::clone(&r.wal);
            thread::spawn(move || tx.send(wal.rotate("next")).unwrap())
        };
        wait_until("the rotation's fsync", || r.disk.syncs_entered.load(Ordering::SeqCst) >= 1);
        {
            let st = r.wal.shared.state.lock();
            r.disk.hold_syncs.store(false, Ordering::SeqCst);
            // A writer that replies before poisoning the log is not blocked by
            // `st` and answers well within this time.
            if let Ok(outcome) = rx.recv_timeout(Duration::from_millis(500)) {
                panic!(
                    "rotate returned {outcome:?} while the log was not marked failed (failed: {})",
                    st.failed.is_some()
                );
            }
        }
        let err = rx.recv().unwrap().unwrap_err();
        assert!(err.to_string().contains("fsync failed"), "{err}");
        rotator.join().unwrap();
        assert!(r.wal.submit(&rec(&["b"])).is_err());
        assert!(r.wal.append(&rec(&["b"])).is_err());
        assert!(r.rotated.lock().is_empty());
    }

    // -----------------------------------------------------------------------
    // Fsyncs outside the log sink, checked through the `trace` hook
    // -----------------------------------------------------------------------

    use trace::Event::{Rename, SyncDir, SyncFile};

    struct TempDir(PathBuf);

    impl TempDir {
        fn new(tag: &str) -> TempDir {
            static NEXT: AtomicU64 = AtomicU64::new(0);
            let path = std::env::temp_dir().join(format!(
                "cachyon-unit-{tag}-{}-{}",
                std::process::id(),
                NEXT.fetch_add(1, Ordering::Relaxed)
            ));
            let _ = fs::remove_dir_all(&path);
            fs::create_dir_all(&path).unwrap();
            trace::take(&path);
            TempDir(path)
        }
    }

    impl Drop for TempDir {
        fn drop(&mut self) {
            let _ = fs::remove_dir_all(&self.0);
            trace::take(&self.0);
        }
    }

    fn encode(record: &[Bytes]) -> Vec<u8> {
        let mut out = Vec::new();
        encode_record(record, &mut out).unwrap();
        out
    }

    #[test]
    fn snapshot_commit_fsyncs_the_file_before_the_rename_and_the_directory_after() {
        let tmp = TempDir::new("snapsync");
        let path = tmp.0.join("snap");
        let mut writer = SnapshotWriter::create(&path, 1).unwrap();
        writer.write(&rec(&["a"])).unwrap();
        assert_eq!(trace::take(&tmp.0), vec![]);
        writer.commit().unwrap();
        assert_eq!(
            trace::take(&tmp.0),
            vec![SyncFile(snapshot_tmp_path(&path)), Rename(path.clone()), SyncDir(tmp.0.clone())]
        );
        // An abandoned snapshot fsyncs nothing.
        let writer = SnapshotWriter::create(&path, 2).unwrap();
        drop(writer);
        assert_eq!(trace::take(&tmp.0), vec![]);
    }

    #[test]
    fn truncate_to_fsyncs_the_file() {
        let tmp = TempDir::new("truncsync");
        let path = tmp.0.join("log");
        fs::write(&path, b"*1\r\n$1\r\na\r\n*1\r\n$").unwrap();
        truncate_to(&path, 11).unwrap();
        assert_eq!(fs::read(&path).unwrap(), b"*1\r\n$1\r\na\r\n");
        // Also when there is nothing to cut: a previous cut may not be durable.
        truncate_to(&path, 11).unwrap();
        assert_eq!(trace::take(&tmp.0), vec![SyncFile(path.clone()), SyncFile(path)]);
    }

    #[test]
    fn opening_a_new_data_dir_fsyncs_every_created_parent() {
        let tmp = TempDir::new("mkdirsync");
        let (a, b, data) = (tmp.0.join("a"), tmp.0.join("a/b"), tmp.0.join("a/b/data"));
        let (dir, _) = DataDir::open(&data, FsyncPolicy::Always, |_, _| Ok(())).unwrap();
        assert_eq!(
            trace::take(&tmp.0),
            vec![
                // Each new directory's entry, outermost first.
                SyncDir(tmp.0.clone()),
                SyncDir(a.clone()),
                SyncDir(b.clone()),
                // The new log file's entry.
                SyncDir(data.clone()),
            ]
        );
        drop(dir);
        // Reopening creates nothing, so syncs only for the (existing) log.
        let (dir, _) = DataDir::open(&data, FsyncPolicy::Always, |_, _| Ok(())).unwrap();
        assert_eq!(trace::take(&tmp.0), vec![SyncDir(data.clone())]);
        drop(dir);
    }

    #[test]
    fn data_dir_fsyncs_every_step_of_snapshot_and_recovery() {
        let tmp = TempDir::new("dirsync");
        let data = tmp.0.join("data");
        let snapshot = snapshot_path(&data);
        let (dir, _) = DataDir::open(&data, FsyncPolicy::Always, |_, _| Ok(())).unwrap();
        dir.wal().append(&rec(&["a"])).unwrap();
        trace::take(&tmp.0);

        // Cut (the new log file's entry), write, publish, discard.
        let mut snap = dir.begin_snapshot().unwrap();
        assert_eq!(trace::take(&tmp.0), vec![SyncDir(data.clone())]);
        snap.write(&rec(&["a"])).unwrap();
        snap.commit().unwrap();
        assert_eq!(
            trace::take(&tmp.0),
            vec![
                SyncFile(snapshot_tmp_path(&snapshot)),
                Rename(snapshot.clone()),
                SyncDir(data.clone()),
                // After deleting the covered log generation.
                SyncDir(data.clone()),
            ]
        );
        assert!(!wal_path(&data, 0).exists());
        drop(dir);

        // Recovery: covered generations left behind by a crash are deleted
        // durably, and a torn tail is cut durably.
        fs::write(wal_path(&data, 0), encode(&rec(&["old"]))).unwrap();
        let torn = [encode(&rec(&["b"])), b"*1\r\n$".to_vec()].concat();
        fs::write(wal_path(&data, 1), torn).unwrap();
        let mut seen = Vec::new();
        let (dir, recovery) = DataDir::open(&data, FsyncPolicy::Always, |_, r| {
            seen.push(r);
            Ok(())
        })
        .unwrap();
        assert_eq!(seen, vec![rec(&["a"]), rec(&["b"])]);
        assert_eq!(recovery.truncated_bytes, 5);
        assert_eq!(
            trace::take(&tmp.0),
            vec![
                SyncDir(data.clone()),            // wal-0 deleted
                SyncFile(wal_path(&data, 1)),     // torn tail cut
                SyncDir(data.clone()),            // log opened for appending
            ]
        );
        drop(dir);
    }

    #[test]
    fn invalid_records_are_refused_without_harming_the_log() {
        let r = rig(FsyncPolicy::Always);
        let err = r.wal.append(&[]).unwrap_err();
        assert_eq!(err.kind(), io::ErrorKind::InvalidInput);
        r.wal.append(&rec(&["fine"])).unwrap();
        assert_eq!(r.wal.stats().records, 1);
    }

    /// Anything the server accepts as one command (up to
    /// `MAX_COMMAND_ARGS` arguments) can be logged, snapshotted and read
    /// back; in particular more than `MAX_ARRAY_LEN`, the cap on nested
    /// replies, which once capped records too.
    #[test]
    fn records_with_more_elements_than_a_reply_array_round_trip() {
        let tmp = TempDir::new("bigrecord");
        let mut record = vec![Bytes::from_static(b"SADD"), Bytes::from_static(b"s")];
        record.extend((0..resp::MAX_ARRAY_LEN).map(|i| Bytes::from(i.to_string())));
        assert!(record.len() > resp::MAX_ARRAY_LEN);
        assert!(record.len() as u64 <= resp::MAX_COMMAND_ARGS);

        let log = tmp.0.join("log");
        let wal = Wal::open(&log, FsyncPolicy::Always).unwrap();
        wal.append(&record).unwrap();
        wal.close().unwrap();
        let mut seen = Vec::new();
        replay(&log, |r| {
            seen.push(r);
            Ok(())
        })
        .unwrap();
        assert!(seen == [record.clone()]);

        let snap = tmp.0.join("snap");
        let mut writer = SnapshotWriter::create(&snap, 7).unwrap();
        writer.write(&record).unwrap();
        writer.commit().unwrap();
        let mut seen = Vec::new();
        let info = load_snapshot(&snap, |r| {
            seen.push(r);
            Ok(())
        })
        .unwrap();
        assert_eq!(info, Some(SnapshotInfo { wal_generation: 7, records: 1 }));
        assert!(seen == [record]);
    }

    #[test]
    fn wal_file_names_round_trip() {
        let path = wal_path("d", 42);
        let name = path.file_name().unwrap().to_str().unwrap();
        assert_eq!(parse_wal_name(name), Some(42));
        assert_eq!(parse_wal_name(&format!("wal-{:020}.log", u64::MAX)), Some(u64::MAX));
        assert_eq!(parse_wal_name("wal-1.log"), None);
        assert_eq!(parse_wal_name("snapshot.resp"), None);
        assert_eq!(parse_wal_name("wal-0000000000000000000x.log"), None);
    }

    #[test]
    fn snapshot_chunk_round_trips_and_escapes_reserved_markers() {
        let tmp = TempDir::new("chunk");
        let snap = tmp.0.join("snapshot.resp");

        let mut chunk = SnapshotChunk::new();
        assert!(chunk.is_empty());
        chunk.push(&[b"STRING".as_slice(), b"k1", b"", b"v1"]).unwrap();
        chunk.push_prefixed(&[b"LIST", b"l1", b""], &[b"a", b"b", b"c"]).unwrap();
        // Reserved markers must be escaped identically to `SnapshotWriter::write`.
        chunk.push(&[SNAPSHOT_END, b"fake"]).unwrap();
        chunk.push_prefixed(&[SNAPSHOT_ESCAPE], &[b"inner"]).unwrap();
        // Invalid empty record is rejected without mutating the chunk.
        let len_before = chunk.bytes_len();
        assert!(chunk.push::<&[u8]>(&[]).is_err());
        assert!(chunk.push_prefixed::<&[u8]>(&[], &[]).is_err());
        assert_eq!(chunk.bytes_len(), len_before);
        assert_eq!(chunk.records(), 4);

        let mut writer = SnapshotWriter::create(&snap, 3).unwrap();
        writer.write_chunk(&chunk).unwrap();
        let written = writer.commit_bytes().unwrap();
        assert_eq!(written, fs::metadata(&snap).unwrap().len());

        let mut seen = Vec::new();
        let info = load_snapshot(&snap, |r| {
            seen.push(r);
            Ok(())
        })
        .unwrap();
        assert_eq!(info, Some(SnapshotInfo { wal_generation: 3, records: 4 }));
        assert_eq!(
            seen,
            vec![
                rec(&["STRING", "k1", "", "v1"]),
                rec(&["LIST", "l1", "", "a", "b", "c"]),
                vec![Bytes::from_static(SNAPSHOT_END), Bytes::from_static(b"fake")],
                vec![Bytes::from_static(SNAPSHOT_ESCAPE), Bytes::from_static(b"inner")],
            ]
        );
    }

    #[test]
    fn data_dir_tracks_snapshot_and_wal_bytes_across_commits_abandons_and_reopen() {
        let tmp = TempDir::new("sizes");
        let data = tmp.0.join("data");
        let (dir, _) = DataDir::open(&data, FsyncPolicy::Always, |_, _| Ok(())).unwrap();
        assert_eq!(dir.snapshot_bytes(), 0);
        assert_eq!(dir.wal_bytes(), 0);

        dir.wal().append(&rec(&["SET", "k1", "value1"])).unwrap();
        let wal0_len = fs::metadata(wal_path(&data, 0)).unwrap().len();
        assert_eq!(dir.wal_bytes(), wal0_len);
        assert!(wal0_len > 0);

        // An abandoned snapshot rotates the WAL to generation 1; `wal_bytes`
        // must still account for generation 0 on disk until a snapshot commits.
        {
            let mut abandoned = dir.begin_snapshot().unwrap();
            abandoned.write(&rec(&["STRING", "k1", "", "value1"])).unwrap();
        }
        assert_eq!(dir.snapshot_bytes(), 0);
        assert_eq!(dir.wal_bytes(), wal0_len);
        dir.wal().append(&rec(&["SET", "k2", "value2"])).unwrap();
        let wal1_len = fs::metadata(wal_path(&data, 1)).unwrap().len();
        assert_eq!(dir.wal_bytes(), wal0_len + wal1_len);

        // Reopening with two uncompacted generations preserves `wal_bytes`.
        drop(dir);
        let (dir, _) = DataDir::open(&data, FsyncPolicy::Always, |_, _| Ok(())).unwrap();
        assert_eq!(dir.snapshot_bytes(), 0);
        assert_eq!(dir.wal_bytes(), wal0_len + wal1_len);

        // Committing a snapshot publishes its size and clears prior WAL bytes.
        let mut snap = dir.begin_snapshot().unwrap();
        snap.write(&rec(&["STRING", "k1", "", "value1"])).unwrap();
        snap.write(&rec(&["STRING", "k2", "", "value2"])).unwrap();
        snap.commit().unwrap();
        let snap_len = fs::metadata(snapshot_path(&data)).unwrap().len();
        assert_eq!(dir.snapshot_bytes(), snap_len);
        assert_eq!(dir.wal_bytes(), 0);

        // Reopening initializes `snapshot_bytes` from disk.
        drop(dir);
        let (dir, _) = DataDir::open(&data, FsyncPolicy::Always, |_, _| Ok(())).unwrap();
        assert_eq!(dir.snapshot_bytes(), snap_len);
        assert_eq!(dir.wal_bytes(), 0);
        drop(dir);
    }

    /// Under `EverySec`, a slow in-flight `fdatasync` (e.g. periodic 1s fsync
    /// or pre-snapshot `wal.sync()`) must NEVER block `EverySec` `write()` /
    /// `append()` / `try_wait()` callers.
    #[test]
    fn everysec_writes_do_not_block_behind_in_flight_fsync() {
        let r = rig(FsyncPolicy::EverySec);
        r.wal.append(&rec(&["SET", "init", "1"])).unwrap();

        // Stall the next fsync indefinitely until we explicitly release it.
        r.disk.hold_syncs.store(true, Ordering::SeqCst);
        let syncer = {
            let wal = Arc::clone(&r.wal);
            thread::spawn(move || wal.sync().unwrap())
        };
        wait_until("fsync to enter", || {
            r.disk.syncs_entered.load(Ordering::SeqCst) >= 1
        });

        // While `fdatasync` is stalled, `EverySec` writers (both `append` and
        // `submit_to` + `try_wait`) must keep completing immediately!
        let started = Instant::now();
        for i in 0..200u32 {
            let t = r
                .wal
                .submit_to(i as usize, &rec(&["SET", "k", &i.to_string()]))
                .unwrap();
            while !r.wal.try_wait(t).unwrap() {
                thread::yield_now();
            }
        }
        r.wal.append(&rec(&["SET", "after", "sync_blocked"])).unwrap();
        assert!(
            started.elapsed() < Duration::from_secs(2),
            "EverySec writes stalled behind in-flight fsync: {:?}",
            started.elapsed()
        );

        // Release the stalled fsync and verify everything lands cleanly.
        r.disk.hold_syncs.store(false, Ordering::SeqCst);
        syncer.join().unwrap();
        r.wal.close().unwrap();
        assert_eq!(decode(&r.disk.written.lock()).len(), 202);
    }

    /// Deterministically exercises the exact race where an `EverySec`
    /// `pump_write` drains its batch and is inside `write_all` (before
    /// updating `self.write_seq`) when a concurrent periodic `sync_target`
    /// completes and clears `st.sync_at`. The follow-up periodic fsync MUST
    /// still fire without any additional write arriving.
    #[test]
    fn everysec_write_racing_in_flight_periodic_fsync_schedules_followup_fsync() {
        let r = rig(FsyncPolicy::EverySec);
        r.wal.append(&rec(&["SET", "k", "first"])).unwrap();
        assert_eq!(r.disk.writes_entered.load(Ordering::SeqCst), 1);

        // Hold periodic fsync #1 in flight once the 1s timer triggers it.
        r.disk.hold_syncs.store(true, Ordering::SeqCst);
        wait_until("periodic fsync #1 to enter", || {
            r.disk.syncs_entered.load(Ordering::SeqCst) >= 1
        });

        // Hold the next `write_all` inside `process()`, BEFORE `write_seq` is
        // incremented, and launch a concurrent `EverySec` append.
        r.disk.hold_writes.store(true, Ordering::SeqCst);
        let writer = {
            let wal = Arc::clone(&r.wal);
            thread::spawn(move || wal.append(&rec(&["SET", "k", "during_fsync"])).unwrap())
        };
        wait_until("concurrent EverySec write to enter write_all", || {
            r.disk.writes_entered.load(Ordering::SeqCst) >= 2
        });

        // Let periodic fsync #1 finish while write #2 is still inside
        // `write_all` (before `self.write_seq` advances).
        r.disk.hold_syncs.store(false, Ordering::SeqCst);
        wait_until("periodic fsync #1 to finish", || {
            r.disk.syncs.load(Ordering::SeqCst) >= 1
        });

        // Now let write #2 finish `write_all` and complete. No further writes
        // arrive; the background writer must still fire follow-up fsync #2.
        r.disk.hold_writes.store(false, Ordering::SeqCst);
        writer.join().unwrap();

        let total_len = r.disk.written.lock().len() as u64;
        wait_until("follow-up periodic fsync #2", || {
            r.disk.syncs.load(Ordering::SeqCst) >= 2
                && r.disk.synced_len.load(Ordering::SeqCst) == total_len
        });
        r.wal.close().unwrap();
    }

    /// If `PreparedSnapshot::enqueue_cut` fails (e.g. after the WAL is
    /// closed), dropping `PreparedSnapshot` must still remove the pre-created
    /// empty `wal-(G+1)` file and `snapshot.resp.tmp` and clear `snapshotting`.
    #[test]
    fn prepared_snapshot_cleans_up_precreated_wal_on_enqueue_cut_failure() {
        let tmp = TempDir::new("prepfail");
        let data = tmp.0.join("data");
        let (dir, _) = DataDir::open(&data, FsyncPolicy::EverySec, |_, _| Ok(())).unwrap();
        let prepared = dir.prepare_snapshot().unwrap();
        let next_wal = wal_path(&data, 1);
        let tmp_snap = snapshot_tmp_path(&snapshot_path(&data));
        assert!(next_wal.exists());
        assert!(tmp_snap.exists());

        // Closing the WAL forces `enqueue_cut` to fail after taking `wal_file`.
        dir.close().unwrap();
        let err = prepared.enqueue_cut().err().expect("closed WAL must refuse cut");
        assert_eq!(err.kind(), io::ErrorKind::BrokenPipe);

        assert!(!next_wal.exists(), "empty pre-created WAL file leaked on failed cut");
        assert!(!tmp_snap.exists(), "snapshot.resp.tmp leaked on failed cut");
        assert!(!dir.inner.state.lock().snapshotting);
    }

    /// Crash-recovery verification at every stage of the two-phase
    /// `prepare_snapshot` -> `enqueue_cut` -> `finish` -> `write`/`write_chunk`
    /// -> `commit` path, asserting exact record sequence with no loss or
    /// duplication at every crash point.
    #[test]
    fn prepared_snapshot_crash_at_every_stage() {
        let tmp = TempDir::new("prep-crash");
        let live = tmp.0.join("live");
        let copy_dir = |from: &Path, to: &Path| {
            fs::create_dir_all(to).unwrap();
            for entry in fs::read_dir(from).unwrap() {
                let entry = entry.unwrap();
                if entry.file_name() == LOCK_FILE {
                    continue;
                }
                fs::copy(entry.path(), to.join(entry.file_name())).unwrap();
            }
        };
        let recover = |path: &Path| -> (Recovery, Vec<Vec<Bytes>>, Vec<Vec<Bytes>>) {
            let mut snap_recs = Vec::new();
            let mut wal_recs = Vec::new();
            let (d, rec_info) = DataDir::open(path, FsyncPolicy::Always, |src, r| {
                match src {
                    Source::Snapshot => snap_recs.push(r),
                    Source::Wal => wal_recs.push(r),
                }
                Ok(())
            })
            .unwrap();
            drop(d);
            (rec_info, snap_recs, wal_recs)
        };

        let before: Vec<Vec<Bytes>> = (0..12).map(|i| rec(&["before", &i.to_string()])).collect();
        let pre_cut: Vec<Vec<Bytes>> = (0..5).map(|i| rec(&["precut", &i.to_string()])).collect();
        let post_cut: Vec<Vec<Bytes>> = (0..6).map(|i| rec(&["postcut", &i.to_string()])).collect();
        let after: Vec<Vec<Bytes>> = (0..4).map(|i| rec(&["after", &i.to_string()])).collect();

        let (dir, _) = DataDir::open(&live, FsyncPolicy::EverySec, |_, _| Ok(())).unwrap();
        for r in &before {
            dir.wal().append(r).unwrap();
        }

        // Stage 1: `prepare_snapshot` creates empty `wal-1` + `snapshot.resp.tmp`,
        // while `wal-0` is still taking appends.
        let prepared = dir.prepare_snapshot().unwrap();
        assert!(wal_path(&live, 1).exists());
        assert_eq!(fs::metadata(wal_path(&live, 1)).unwrap().len(), 0);
        assert!(snapshot_tmp_path(&snapshot_path(&live)).exists());
        for r in &pre_cut {
            dir.wal().append(r).unwrap();
        }
        dir.wal().sync().unwrap();
        // `wal-1` must still be empty because the cut has not been enqueued yet.
        assert_eq!(fs::metadata(wal_path(&live, 1)).unwrap().len(), 0);

        let all_pre_cut = [before.clone(), pre_cut.clone()].concat();

        // Crash copy 1a: clean `wal-0` + empty `wal-1` + `.tmp`.
        let c1a = tmp.0.join("c1a");
        copy_dir(&live, &c1a);
        let (rec1a, s1a, w1a) = recover(&c1a);
        assert!(s1a.is_empty());
        assert_eq!(w1a, all_pre_cut);
        assert_eq!(rec1a.truncated_bytes, 0);
        assert!(!snapshot_tmp_path(&snapshot_path(&c1a)).exists());

        // Crash copy 1b: `wal-0` has a torn final record alongside empty `wal-1` + `.tmp`.
        let c1b = tmp.0.join("c1b");
        copy_dir(&live, &c1b);
        {
            let f = OpenOptions::new().append(true).open(wal_path(&c1b, 0)).unwrap();
            f.write_all(b"*2\r\n$3\r\nSET\r\n$").unwrap();
        }
        let (rec1b, s1b, w1b) = recover(&c1b);
        assert!(s1b.is_empty());
        assert_eq!(w1b, all_pre_cut);
        assert_eq!(rec1b.truncated_bytes, 14);

        // Stage 2: `enqueue_cut` + `finish`, followed by post-cut appends to `wal-1`.
        let cut = prepared.enqueue_cut().unwrap();
        // Appends submitted after `enqueue_cut` must land in `wal-1`, not `wal-0`.
        let first_post = dir.wal().submit(&post_cut[0]).unwrap();
        let mut snapshot = cut.finish().unwrap();
        dir.wal().wait(first_post).unwrap();
        for r in &post_cut[1..3] {
            dir.wal().append(r).unwrap();
        }
        dir.wal().sync().unwrap();
        assert!(fs::metadata(wal_path(&live, 1)).unwrap().len() > 0);

        let c2 = tmp.0.join("c2");
        copy_dir(&live, &c2);
        let (_, s2, w2) = recover(&c2);
        assert!(s2.is_empty());
        assert_eq!(w2, [all_pre_cut.clone(), post_cut[..3].to_vec()].concat());

        // Stage 3: partial snapshot writes (`write_chunk` + `write`) racing more
        // post-cut appends to `wal-1`.
        let mut chunk = SnapshotChunk::new();
        for r in &all_pre_cut[..8] {
            chunk.push(r).unwrap();
        }
        snapshot.write_chunk(&chunk).unwrap();
        for r in &post_cut[3..] {
            dir.wal().append(r).unwrap();
        }
        dir.wal().sync().unwrap();

        let c3 = tmp.0.join("c3");
        copy_dir(&live, &c3);
        let (_, s3, w3) = recover(&c3);
        assert!(s3.is_empty());
        assert_eq!(w3, [all_pre_cut.clone(), post_cut.clone()].concat());

        // Finish writing the remaining snapshot records.
        for r in &all_pre_cut[8..] {
            snapshot.write(r).unwrap();
        }

        // Snapshot copy right before `commit` so we can simulate Stage 4 (rename
        // succeeded, crash before old `wal-0` was deleted).
        let c4 = tmp.0.join("c4");
        copy_dir(&live, &c4);

        snapshot.commit().unwrap();
        assert!(snapshot_path(&live).exists());
        assert!(!wal_path(&live, 0).exists());
        assert!(wal_path(&live, 1).exists());

        // Stage 4: committed `snapshot.resp` alongside still-present `wal-0` and `wal-1`.
        fs::remove_file(snapshot_tmp_path(&snapshot_path(&c4))).unwrap();
        fs::copy(snapshot_path(&live), snapshot_path(&c4)).unwrap();
        assert!(wal_path(&c4, 0).exists());
        assert!(wal_path(&c4, 1).exists());
        let (rec4, s4, w4) = recover(&c4);
        assert_eq!(s4, all_pre_cut);
        assert_eq!(w4, post_cut);
        assert_eq!(rec4.wal_generation, 1);
        assert!(!wal_path(&c4, 0).exists(), "covered wal-0 must be deleted on recovery");

        // Post-commit appends + clean close + reopen.
        for r in &after {
            dir.wal().append(r).unwrap();
        }
        dir.close().unwrap();
        drop(dir);
        let (rec5, s5, w5) = recover(&live);
        assert_eq!(s5, all_pre_cut);
        assert_eq!(w5, [post_cut, after].concat());
        assert_eq!(rec5.wal_generation, 1);
    }

    #[test]
    fn wal_triggers_writeback_hints_every_2mb_and_resets_on_rotate() {
        let r = rig(FsyncPolicy::EverySec);
        let chunk_512k = Bytes::from(vec![b'w'; 512 * 1024]);
        let record = vec![
            Bytes::from_static(b"SET"),
            Bytes::from_static(b"big"),
            chunk_512k,
        ];

        // 3 writes (~1.5 MiB) stay below WAL_WRITEBACK_WINDOW (2 MiB).
        for _ in 0..3 {
            r.wal.append(&record).unwrap();
        }
        assert!(r.disk.writeback_hints.lock().is_empty());

        // 4th write crosses 2 MiB -> first non-blocking writeback hint from 0.
        r.wal.append(&record).unwrap();
        let first_hints = r.disk.writeback_hints.lock().clone();
        assert_eq!(first_hints.len(), 1);
        assert_eq!(first_hints[0].0, 0);
        assert!(first_hints[0].1 >= WAL_WRITEBACK_WINDOW);
        let first_end = first_hints[0].0 + first_hints[0].1;

        // Next 4 writes cross 4 MiB -> second contiguous writeback hint.
        for _ in 0..4 {
            r.wal.append(&record).unwrap();
        }
        let hints = r.disk.writeback_hints.lock().clone();
        assert_eq!(hints.len(), 2);
        assert_eq!(hints[1].0, first_end);
        assert!(hints[1].1 >= WAL_WRITEBACK_WINDOW);

        // A failed rotation keeps the old sink and its flushed_offset intact.
        r.fail_rotate.store(true, Ordering::SeqCst);
        assert!(r.wal.rotate("denied").is_err());
        r.fail_rotate.store(false, Ordering::SeqCst);

        // A successful rotation resets per-file offset & flushed_offset to 0.
        r.wal.rotate("next").unwrap();
        for _ in 0..4 {
            r.wal.append(&record).unwrap();
        }
        let next_disk = Arc::clone(&r.rotated.lock()[0]);
        let next_hints = next_disk.writeback_hints.lock().clone();
        assert_eq!(next_hints.len(), 1);
        assert_eq!(next_hints[0].0, 0);
        assert!(next_hints[0].1 >= WAL_WRITEBACK_WINDOW);
        r.wal.close().unwrap();

        // Reopening an existing non-empty WAL starts writeback hints at initial_len.
        let reopen_disk = Arc::new(Disk::default());
        let initial_len = 3_000_000u64;
        let opener: Opener = Box::new(|_| unreachable!());
        let reopened = Wal::start(
            PathBuf::from("reopened"),
            Arc::new(FakeSink(Arc::clone(&reopen_disk))),
            initial_len,
            opener,
            FsyncPolicy::EverySec,
        )
        .unwrap();
        for _ in 0..4 {
            reopened.append(&record).unwrap();
        }
        let reopen_hints = reopen_disk.writeback_hints.lock().clone();
        assert_eq!(reopen_hints.len(), 1);
        assert_eq!(reopen_hints[0].0, initial_len);
        assert!(reopen_hints[0].1 >= WAL_WRITEBACK_WINDOW);
        reopened.close().unwrap();
    }

    #[test]
    fn incremental_truncate_shrinks_large_retired_wal_and_preserves_trace() {
        let tmp = TempDir::new("inctrunc");
        // Small file (<= step) is left untouched by incremental_truncate_with_step.
        let small = tmp.0.join("small.log");
        fs::write(&small, vec![b'a'; 1024]).unwrap();
        incremental_truncate_with_step(&small, 2048);
        assert_eq!(fs::metadata(&small).unwrap().len(), 1024);

        // Large file (> step) is truncated down to 0 bytes in bounded steps.
        let large = tmp.0.join("large.log");
        let f = File::create(&large).unwrap();
        f.set_len(10_000).unwrap();
        drop(f);
        incremental_truncate_with_step(&large, 3_000);
        assert_eq!(fs::metadata(&large).unwrap().len(), 0);

        // Full DataDir snapshot commit retiring a > 32 MiB WAL generation (> WAL_TRUNCATE_STEP)
        // removes it cleanly without emitting extra SyncFile events on the retired WAL.
        let data = tmp.0.join("data");
        let snapshot = snapshot_path(&data);
        let (dir, _) = DataDir::open(&data, FsyncPolicy::EverySec, |_, _| Ok(())).unwrap();
        dir.wal().append(&rec(&["SET", "k", "v"])).unwrap();
        dir.wal().sync().unwrap();
        let mut snap = dir.begin_snapshot().unwrap();
        // Inflate retired wal-0 past 32 MiB (35 MiB sparse tail after cut) before commit.
        {
            let wal0 = OpenOptions::new().write(true).open(wal_path(&data, 0)).unwrap();
            wal0.set_len(WAL_TRUNCATE_STEP + 3 * 1024 * 1024).unwrap();
        }
        trace::take(&tmp.0);
        snap.write(&rec(&["STRING", "k", "", "v"])).unwrap();
        snap.commit().unwrap();
        assert!(!wal_path(&data, 0).exists());
        assert_eq!(dir.wal_bytes(), 0);
        assert_eq!(
            trace::take(&tmp.0),
            vec![
                SyncFile(snapshot_tmp_path(&snapshot)),
                Rename(snapshot),
                SyncDir(data.clone()),
                SyncDir(data),
            ]
        );
        dir.close().unwrap();
    }

    #[test]
    fn snapshot_chunk_frames_in_place_without_allocating_raw_resp_until_requested() {
        let mut chunk = SnapshotChunk::with_capacity(512);
        chunk
            .push_string_record(None, b"k1", b"", b"val!with\r\n*2\r\n$3\r\n\0")
            .unwrap();
        chunk
            .push_string_record(Some(b"3"), b"k2", b"99999", b"v2")
            .unwrap();
        chunk.push(&[SNAPSHOT_END, b"0"]).unwrap();
        chunk
            .push_prefixed(&[b"LIST", b"l1", b""], &[b"a", b"b"])
            .unwrap();

        // On-disk snapshot path never initializes `raw_resp` (zero extra allocation).
        assert!(chunk.raw_resp.get().is_none());
        assert_eq!(chunk.records(), 4);
        assert_eq!(chunk.bytes[0], b'!');

        let tmp = TempDir::new("chunk-inplace");
        let snap_path = tmp.0.join("snapshot.resp");
        let mut writer = SnapshotWriter::create(&snap_path, 9).unwrap();
        writer.write_chunk(&chunk).unwrap();
        assert!(
            chunk.raw_resp.get().is_none(),
            "write_chunk must write framed bytes directly without initializing raw_resp"
        );
        writer.commit().unwrap();

        // V1 replication path (`as_bytes()`) strips the 19-byte checksum prefixes
        // into pure RESP multibulk commands.
        let raw = chunk.as_bytes();
        assert_eq!(
            raw.len(),
            chunk.bytes_len() - (chunk.records() as usize) * CHECKSUM_FRAME_LEN
        );
        let mut pos = 0;
        let mut parsed = Vec::new();
        while pos < raw.len() {
            assert_eq!(raw[pos], b'*');
            let (cmd, used) = resp::parse_command(&raw[pos..]).unwrap();
            parsed.push(cmd);
            pos += used;
        }
        assert_eq!(parsed.len(), 4);
        assert_eq!(parsed[0][1].as_ref(), b"k1");
        assert_eq!(parsed[1][0].as_ref(), b"SELECT");
        assert_eq!(parsed[2][0].as_ref(), SNAPSHOT_ESCAPE);

        // Appending another record invalidates the cached `raw_resp` view.
        chunk.push(&[b"STRING".as_slice(), b"k3", b"", b"v3"]).unwrap();
        assert!(chunk.raw_resp.get().is_none());
        assert_eq!(
            chunk.as_bytes().len(),
            chunk.bytes_len() - 5 * CHECKSUM_FRAME_LEN
        );
        chunk.clear();
        assert!(chunk.raw_resp.get().is_none());
    }
}
