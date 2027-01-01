//! Persistence wired into the engine: every change is logged to the
//! write-ahead log of a [`DataDir`] while the shard locks that ordered it are
//! held, the log is compacted into a snapshot when it grows, and both are
//! replayed at startup. The file formats and crash safety live in
//! [`crate::persist`]; this module decides *what* to log and when.
//!
//! # What is logged
//!
//! The log holds *effects*: commands that, replayed in log order against the
//! replayed state, give exactly the state the server had. A command is logged
//! as itself when that is already true, and rewritten when replaying it could
//! give a different result:
//!
//! * **Relative expiry becomes absolute.** `SET ... EX/PX` becomes
//!   `SET key value PXAT t`, `SETEX` becomes `SET key value PXAT t`, and
//!   `EXPIRE`/`PEXPIRE` become `PEXPIREAT key t` (a record only the replayer
//!   understands). A time that had already passed deleted the key, so it is
//!   logged as `DEL key`. `SET`'s conditions (`NX`, `XX`, `IFEQ`, ...) and
//!   `GET` are dropped: the command is logged only if it changed something,
//!   so the condition held. `MSETEX` is treated the same way (`MSETEX n
//!   pairs PXAT t`, or `DEL` of its keys), and so is `INCREX`, which keeps
//!   its increment, bounds and `ENX` and gets `PXAT t` (or `DEL key`). An
//!   `INCREX ... ENX` whose time had already passed deleted the key only if
//!   the key had no expiry, which the arguments do not say, so the engine
//!   reports that outcome itself (`DEL key`, or `SET key sum KEEPTTL`).
//! * **Randomness is logged as its outcome.** `SPOP` is logged as `SREM` of
//!   the members it popped (an `SPOP` whose count takes the whole set is
//!   deterministic and logged as itself); `SRANDMEMBER` writes nothing.
//! * **Everything else is logged unchanged**, because it is deterministic:
//!   `INCR`/`INCRBY`/... are kept as themselves (the expiry they keep is
//!   already an absolute time in the replayed state), as are `APPEND`,
//!   `GETSET`, `SETNX`, `MSET`, `RENAME`, `PERSIST`, `DEL`, `FLUSHALL`, and
//!   the hash, list, set and sorted-set writes.
//! * **Commands that change nothing are not logged**: a failed `NX`, a `DEL`
//!   of a missing key, an `EXPIRE` blocked by `GT`, an `HINCRBY` on a
//!   non-number, an `LSET` out of range, a type error, an `SREM` of a missing
//!   member, ... "Changed" is judged by the store, not the reply: the store's
//!   own setters and removers mark their shard, and a command that changes a
//!   value it borrowed with `get_mut`/`get_or_insert_with` marks it with
//!   [`Shard::mark_changed`] only when it really did (see
//!   [`Shard::take_changed`]). Since a failed command changes nothing, a
//!   logged command cannot fail on replay, and replay refuses to start if
//!   one does.
//!
//! # Expiry
//!
//! Every key removed because it expired (lazily, by any command that met it,
//! or by the background sweeper) is logged as `DEL`, under the same lock and
//! before the command that met it; replay then runs with the clock at zero,
//! so it never expires anything itself. This is what Redis does, and it is
//! the choice that is exact here. The alternative, replaying with absolute
//! times against some clock and dropping keys already expired, goes wrong
//! whenever the replay clock disagrees with the clock a command saw: replay
//! at wall-clock time drops a list between `EXPIRE l 1` and a later
//! `PERSIST l`; replay at the original time of each command still diverges
//! when a command read the clock, waited for its shard lock, and meanwhile
//! another thread with a later clock removed a key it then wrote. Logging
//! the deletes makes the log alone decide when a key stops existing.
//! Keys that expired but were never removed survive replay with their
//! absolute expiry in the past, and are simply expired once the server runs.
//!
//! The fields of a hash that have an expiry of their own are treated the
//! same way. Every field taken out of its hash because it expired (by a
//! command that met the hash, or by the sweeper) is logged as `HDEL key
//! field...`, under the same lock and before the command that met it; the
//! hash that loses its last field so goes with that `HDEL`, on replay as it
//! did here. The commands that give fields an expiry are logged with the
//! absolute time and without their conditions: `HEXPIRE`, `HPEXPIRE`,
//! `HEXPIREAT` and `HPEXPIREAT` as `HPEXPIREAT key t FIELDS n field...` of
//! the fields they changed, `HGETEX` with a time likewise, and `HSETEX` as
//! `HSETEX key [PXAT t|KEEPTTL] FIELDS n field value...`. A time that had
//! already passed removed the fields, so it is logged as `HDEL` of them. At
//! the replay clock no time has passed, so none of these removes a field
//! again or differently. The commands report these effects themselves
//! ([`set_effect`]), since which fields they changed is not in their
//! arguments.
//!
//! The members of a set that have an expiry of their own go the same way:
//! a member taken out because it expired is logged as `SREM key
//! member...`, `SEXPIRE` and its kin as `SPEXPIREAT key t MEMBERS n
//! member...` of the members they changed, `SADDEX` as `SADDEX key [PXAT
//! t|KEEPTTL] MEMBERS n member...`, and what a time already passed removed
//! as `SREM`.
//!
//! # Databases
//!
//! A record says which database it is about, because nothing else can: the
//! records of different shards may land in the file in either order, and
//! connections in different databases write side by side, so there is no
//! "current database" for a reader of the log to follow. A record about
//! database 0 is the effect itself, as it was before there were other
//! databases (and so an older log, which knows only database 0, reads as it
//! always did). One about another database is the effect behind two more
//! elements, [`DATABASE`] and the database's number: `SELECT 3 SET k v`.
//! Only the replayer understands that; as a command `SELECT` takes one
//! argument. This holds for every kind of record: a command's effect, the
//! `DEL` and `HDEL` of what was found expired, each effect inside a
//! transaction's record (a transaction that `SELECT`s has effects in
//! several databases, and each says its own), and a snapshot's records.
//!
//! The commands that reach across databases are deterministic and logged
//! as themselves, in the database they were sent in: `MOVE key db`,
//! `COPY ... DB db`, `SWAPDB a b`, and `FLUSHDB` (which the tag makes the
//! flush of that database) next to `FLUSHALL`.
//!
//! # Ordering and durability
//!
//! The store calls [`Hooks::unlocking`] before releasing a command's locks,
//! and the log record is submitted there, so log order is the order in which
//! commands applied to each key, across shards; a multi-key command
//! (`MSET`, `RENAME`, `DEL k1 k2`) holds all its shards and is one record.
//! A record that changed one shard goes to that shard's WAL lane
//! ([`Wal::submit_to`](crate::persist::Wal::submit_to)): only the records of
//! a key need to stay in order, and they share its shard, so submitters on
//! different shards never meet. A multi-shard record is submitted ordered
//! against every lane.
//! The caller replies only after [`Journal::wait`] (group commit: many
//! waiters share one fsync under `always`).
//!
//! Any persistence error is fatal: the process logs it and exits at once
//! ([`fail_stop`]), so no client is told that a write it cannot keep
//! succeeded.
//!
//! # Transactions
//!
//! `EXEC` is all or nothing after a crash, so a transaction is logged as
//! **one** record, [`TRANSACTION`]: the name, then for each effect its number
//! of elements followed by the elements, in the order they happened. An
//! effect is what any command logs: the `DEL` of keys a queued command found
//! expired, then that command's own effect (itself, its rewrite at the
//! transaction's one `now`, or what it reported with [`set_effect`]). Queued
//! commands that changed nothing add nothing, and a transaction that
//! changed nothing is not logged at all. A record is one contiguous unit of
//! the log, and a torn final record is dropped at startup, so replay sees
//! the whole transaction or none of it; replay applies the effects in order.
//!
//! The record is built by [`Journal::step`], which `EXEC` calls for each
//! queued command while it holds the transaction's shards
//! ([`Store::hold`]): the commands' own locks are borrowed from that hold
//! and call no hook, so the step collects from the held shards what
//! [`Hooks::unlocking`] would have. [`Journal::commit`] submits the record
//! before the hold is released, which orders it against every other change
//! to those shards and keeps a snapshot's cut exact: the cut locks every
//! shard, so it falls before the transaction's first change or after its
//! record, never between.
//!
//! The record is held to the limits of any record ([`crate::persist`]): at
//! most 2^31 - 1 elements of at most 512 MB each. `EXEC` refuses beforehand
//! a transaction whose queued commands alone would not fit
//! ([`transaction_fits`]); one that outgrows the limit only through its
//! effects (billions of expired keys) fails as every persistence error
//! does, by stopping the server before anyone is told it succeeded.
//!
//! # Snapshots
//!
//! When the write-ahead log passes the growth-based trigger, a background
//! thread compacts. The trigger is `max(threshold, base_snapshot_size)`, where
//! `threshold` is the configured minimum size (`0` disables automatic
//! compaction) and `base_snapshot_size` is the byte size of the last published
//! snapshot (`0` before the first snapshot). Because cutting the log starts a
//! fresh 0-byte log file, this mirrors Redis's `auto-aof-rewrite-min-size`
//! plus `auto-aof-rewrite-percentage 100`: once a dataset grows past
//! `threshold`, automatic compaction waits until the log grows by at least
//! 100% of the snapshot's size rather than re-snapshotting on every
//! `threshold` bytes.
//!
//! To compact, the background thread creates the next log file and pre-fsyncs
//! the current log outside every shard lock (repeating until the unsynced tail
//! is small), then briefly locks every shard purely in memory (zero disk I/O)
//! to queue the log cut and arm per-shard copy-on-write (COW) preservation.
//! Outside the shard locks, the WAL writer performs a brief rotation fsync of
//! the tiny remaining pre-cut tail under the WAL `io` lock before switching to
//! the new log generation (under `EverySec`, that single short rotation fsync
//! can briefly delay writers once per snapshot). After the cut, readers pay
//! zero overhead and post-cut writers preserve only the individual key they
//! are about to mutate (O(1) per key, moving replaced/removed blocks without
//! cloning when possible; note that the first post-cut in-place mutation of a
//! large collection via `get_mut`/`get_or_insert_with` deep-clones that key
//! under its shard lock — inherent to key-level COW). `SWAPDB` is O(1) via a
//! database permutation map, and retained overlay memory is reported as
//! `used_memory_cow` in `INFO memory` (the in-process equivalent of Linux
//! fork-COW pages). Meanwhile the snapshot thread captures each shard in
//! bounded slices (yielding the shard lock fairly between slices while COW
//! stays armed) and encodes each shard's COW overlay and writes chunks to disk
//! with paced writeback outside the shard lock.
//!
//! The snapshot holds the physical contents, expired-but-unswept keys
//! included, each with its absolute expiry, and is loaded as-is.
//!
//! A client can ask for one whatever the size of the log: `SAVE` takes it
//! on the spot ([`Journal::snapshot`]), `BGSAVE` and `BGREWRITEAOF` ask the
//! background thread ([`Journal::request_snapshot`]), and `LASTSAVE` tells
//! when the last one was written ([`Journal::last_save`]). See
//! [`crate::commands::persistence`].
//!
//! # Libraries of functions
//!
//! The libraries `FUNCTION LOAD` keeps are not in the store, and outlive a
//! restart all the same. `FUNCTION LOAD`, `DELETE`, `FLUSH` and `RESTORE`
//! are logged as themselves when they changed the libraries: each does the
//! same again to the same libraries (the text of a library decides alone
//! what loading it does). They change the libraries under the lock of
//! shard 0 and mark that shard changed, which is all it takes for them to
//! be logged like any command, in a record of their own or in a
//! transaction's, and in the order they happened. A snapshot asks for the
//! libraries at its cut ([`Journal::set_libraries`]), when every shard is
//! locked and so no library can change, and holds each as one record.
//! Replay loads a library without the time limit a client's `FUNCTION
//! LOAD` has: it loaded once.

use crate::commands::owned;
use crate::engine::Engine;
use crate::persist::{DataDir, FsyncPolicy, Recovery, SnapshotChunk, Source, Ticket};
use crate::resp::Resp;
use crate::store::{
    CaptureSlice, CowOverlay, Hold, Hooks, Reaped, Shard, ShardCapture, Store, DATABASES,
};
use crate::value::{Hash, Set, Value, ValueRef, ZSet};
use bytes::Bytes;
use parking_lot::{Condvar, Mutex};
use std::cell::RefCell;
use std::io;
use std::path::Path;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::Arc;
use std::thread::JoinHandle;
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

/// Most elements put in one snapshot record or one logged `DEL`/`SREM`;
/// far below what a record may hold.
const CHUNK: usize = 1024;

/// How often the snapshot thread checks the size of the log.
const CHECK_EVERY: Duration = Duration::from_millis(100);

/// Default size the log may reach before it is compacted into a snapshot.
pub const DEFAULT_SNAPSHOT_THRESHOLD: u64 = 64 * 1024 * 1024;

/// Initial unthrottled burst (`4 MiB`) for background compaction so small
/// snapshots in unit and integration tests pay `0 ms` pacing sleep.
const SNAPSHOT_PACE_BURST_BYTES: u64 = 4 * 1024 * 1024;
/// Byte cadence (`256 KiB`) between pacing checks once past the initial burst.
const SNAPSHOT_PACE_WINDOW_BYTES: u64 = 256 * 1024;
/// Steady background snapshot write rate (`128 MiB/s`) after the initial burst,
/// leaving ample NVMe bandwidth for concurrent WAL appends and `fdatasync`.
const SNAPSHOT_PACE_BYTES_PER_SEC: u64 = 128 * 1024 * 1024;
/// Cap (`2 ms`) on any single pacing sleep between `256 KiB` chunks.
const SNAPSHOT_PACE_MAX_SLEEP: Duration = Duration::from_millis(2);

/// Smooth I/O rate pacer for background snapshot compaction (`run_snapshots`).
struct SnapshotPacer {
    enabled: bool,
    written_bytes: u64,
    burst_base_bytes: u64,
    last_check_bytes: u64,
    burst_ended_at: Option<Instant>,
}

impl SnapshotPacer {
    fn new(enabled: bool) -> Self {
        Self {
            enabled,
            written_bytes: 0,
            burst_base_bytes: 0,
            last_check_bytes: 0,
            burst_ended_at: None,
        }
    }

    /// Record `chunk_bytes` written to the snapshot file and return a brief
    /// (`<= 2 ms`) sleep duration when ahead of the `128 MiB/s` steady pace
    /// after the initial `4 MiB` burst. Always called outside all shard locks.
    fn on_write(&mut self, chunk_bytes: u64, now: Instant) -> Option<Duration> {
        if !self.enabled || chunk_bytes == 0 {
            return None;
        }
        self.written_bytes = self.written_bytes.saturating_add(chunk_bytes);
        if self.written_bytes <= SNAPSHOT_PACE_BURST_BYTES {
            return None;
        }
        let Some(started) = self.burst_ended_at else {
            self.burst_ended_at = Some(now);
            self.burst_base_bytes = self.written_bytes;
            self.last_check_bytes = self.written_bytes;
            return None;
        };
        if self.written_bytes.saturating_sub(self.last_check_bytes) < SNAPSHOT_PACE_WINDOW_BYTES {
            return None;
        }
        self.last_check_bytes = self.written_bytes;
        let throttled_bytes = self.written_bytes.saturating_sub(self.burst_base_bytes);
        let target_ns = (u128::from(throttled_bytes) * 1_000_000_000u128)
            / u128::from(SNAPSHOT_PACE_BYTES_PER_SEC);
        let target = Duration::from_nanos(target_ns.min(u128::from(u64::MAX)) as u64);
        let elapsed = now.saturating_duration_since(started);
        if target > elapsed {
            let ahead = (target - elapsed).min(SNAPSHOT_PACE_MAX_SLEEP);
            if !ahead.is_zero() {
                return Some(ahead);
            }
        }
        None
    }
}

/// The clock replay runs at: before every expiry, so replay never expires a
/// key itself (the log says when keys were removed).
pub(crate) const REPLAY_NOW: u64 = 0;

/// The wall clock, in seconds since the Unix epoch.
fn unix_seconds() -> u64 {
    SystemTime::now().duration_since(UNIX_EPOCH).map_or(0, |since| since.as_secs())
}

/// Log and exit. Called on any persistence error: carrying on could tell a
/// client that a write it cannot keep has succeeded.
pub fn fail_stop(what: &str, error: &io::Error) -> ! {
    tracing::error!("{what}: {error}; stopping, since persistence can no longer be trusted");
    eprintln!("cachyon: {what}: {error}");
    std::process::exit(1)
}

// ---------------------------------------------------------------------------
// The command being executed on this thread
// ---------------------------------------------------------------------------

/// What the store's unlock hook needs to log the running command.
///
/// The hook is called by the store, which knows nothing of commands, deep
/// inside whatever command module is running; passing the arguments down to
/// it would mean threading them through every store call. So
/// [`Journal::record`] parks them here instead, as a raw pointer, since a
/// thread-local cannot hold a borrow.
///
/// # Invariant
///
/// `args` points to the slice `record` was given, which outlives the call;
/// `CURRENT` is `Some` only while that call is running, on its own thread:
///
/// * `record` sets it on entry and a [`ClearCurrent`] guard clears it on
///   every exit, panics included;
/// * `execute` is a plain synchronous `FnOnce`, so there is no `.await`
///   between set and clear: the command cannot be suspended and resumed on
///   another thread, nor another command run on this one meanwhile;
/// * `record` is not re-entrant (a debug assertion checks nothing is set on
///   entry), so an inner call cannot clear the outer one's context early.
///
/// The pointer is only read in [`Hooks::unlocking`], called synchronously
/// from inside `execute`; outside `record` the hook finds `None` and logs
/// nothing. `journal::tests::current_is_cleared_even_if_the_command_panics`
/// checks the clearing.
struct Current {
    /// The command's arguments (see the invariant above).
    args: *const [Bytes],
    /// The database the command runs in.
    db: u32,
    now: u64,
    /// Records to log instead of the rewritten command (see [`set_effect`]).
    effect: Option<Vec<Vec<Bytes>>>,
    /// The command's record has been submitted.
    logged: bool,
    /// The last record submitted for this command.
    ticket: Option<Ticket>,
    /// The replication stream offset after feeding this command's effects, if
    /// replication is streaming.
    repl_offset: Option<u64>,
    /// Optional flag indicating whether hooks (journal or replication) are
    /// active. `None` means unconditionally active (`Journal::record` /
    /// `step_log`). `Some(ptr)` points to `Store::hooks_active_flag()` which
    /// outlives `record_with`.
    active: Option<*const AtomicBool>,
}

thread_local! {
    static CURRENT: RefCell<Option<Current>> = const { RefCell::new(None) };
}

/// Whether a command on this thread is being journaled or replicated, so it
/// should report its effect with [`set_effect`] if it has to.
pub fn recording() -> bool {
    CURRENT.with(|current| {
        current.borrow().as_ref().is_some_and(|c| match c.active {
            None => true,
            // SAFETY: `flag` outlives `record_with`, matching `args`.
            Some(flag) => unsafe { (*flag).load(Ordering::Relaxed) },
        })
    })
}

/// Log `records` for the running command instead of the command itself.
/// Call it while holding the locks the command changes the store under.
pub fn set_effect(records: Vec<Vec<Bytes>>) {
    CURRENT.with(|current| {
        if let Some(current) = current.borrow_mut().as_mut() {
            current.effect = Some(records);
        }
    });
}

/// Run `execute` inside a thread-local recording scope so [`Hooks::unlocking`]
/// can capture deterministic effects for both the WAL and replication.
///
/// When `active` is `Some(flag)`, [`recording`] checks `flag` dynamically
/// (while the command holds its shard lock) so standalone servers skip
/// `set_effect` allocations while concurrent writes racing with the first
/// replica's `PSYNC` cut never miss `CURRENT`.
pub(crate) fn record_with<R>(
    db: u32,
    args: &[Bytes],
    now: u64,
    active: Option<&AtomicBool>,
    execute: impl FnOnce() -> R,
) -> (R, Option<Ticket>, Option<u64>) {
    CURRENT.with(|current| {
        let mut current = current.borrow_mut();
        debug_assert!(current.is_none(), "record_with is not re-entrant");
        *current = Some(Current {
            args: args as *const [Bytes],
            db,
            now,
            effect: None,
            logged: false,
            ticket: None,
            repl_offset: None,
            active: active.map(|f| f as *const AtomicBool),
        });
    });
    let clear = ClearCurrent;
    let reply = execute();
    let (ticket, repl_offset) = CURRENT.with(|current| {
        current
            .borrow()
            .as_ref()
            .map_or((None, None), |c| (c.ticket, c.repl_offset))
    });
    drop(clear);
    (reply, ticket, repl_offset)
}

/// Extract all deterministic mutation records (expired subkeys, expired keys,
/// and the running command's own effect, if any) from `shards` while their
/// locks are still held, using the active [`CURRENT`] scope.
pub(crate) fn extract_unlock_records(shards: &mut [&mut Shard]) -> Vec<Vec<Bytes>> {
    let mut changed = false;
    let mut expired = Vec::new();
    let mut expired_fields = Vec::new();
    for shard in shards.iter_mut() {
        changed |= shard.take_changed();
        expired.append(&mut shard.take_expired());
        expired_fields.append(&mut shard.take_expired_fields());
    }
    let mut out = field_deletes(&expired_fields);
    out.extend(key_deletes(&expired));
    CURRENT.with(|current| {
        let mut current = current.borrow_mut();
        let Some(current) = current.as_mut() else {
            if changed {
                tracing::debug!("a change outside any command was not logged");
            }
            return;
        };
        if changed && !current.logged {
            current.logged = true;
            // SAFETY: `args` is valid while `CURRENT` is set; see `record_with`.
            let args = unsafe { &*current.args };
            let db = current.db;
            match current.effect.take() {
                Some(records) => {
                    for record in records {
                        out.push(in_database(db, record));
                    }
                }
                None => match effect_of(args, current.now) {
                    Some(record) => out.push(in_database(db, record)),
                    None => out.push(in_database(db, args.to_vec())),
                },
            }
        } else if changed {
            tracing::error!("a command changed the store under two separate locks");
        }
    });
    out
}

/// Record the durability ticket and replication offset produced for the
/// current command's unlock hook.
pub(crate) fn note_unlock_outcome(ticket: Option<Ticket>, repl_offset: Option<u64>) {
    CURRENT.with(|current| {
        if let Some(current) = current.borrow_mut().as_mut() {
            current.ticket = ticket.or(current.ticket);
            if let Some(off) = repl_offset {
                current.repl_offset = Some(current.repl_offset.map_or(off, |prev| prev.max(off)));
            }
        }
    });
}

/// Like [`Journal::step`], without requiring a [`Journal`] instance (used when
/// replication is streaming with or without on-disk persistence).
pub(crate) fn step_log(
    mut log: Option<&mut TransactionLog>,
    mut repl_log: Option<&mut Vec<crate::transaction::ReplTxEntry>>,
    hold: &mut Hold<'_>,
    db: u32,
    args: &[Bytes],
    now: u64,
    execute: impl FnOnce() -> Resp,
) -> Resp {
    CURRENT.with(|current| {
        let mut current = current.borrow_mut();
        debug_assert!(current.is_none(), "step_log is not re-entrant");
        *current = Some(Current {
            args: args as *const [Bytes],
            db,
            now,
            effect: None,
            logged: false,
            ticket: None,
            repl_offset: None,
            active: None,
        });
    });
    let clear = ClearCurrent;
    let outcome = std::panic::catch_unwind(std::panic::AssertUnwindSafe(execute));
    let effect = CURRENT.with(|current| current.borrow_mut().as_mut().and_then(|c| c.effect.take()));
    drop(clear);

    let mut changed = false;
    let mut expired = Vec::new();
    let mut expired_fields = Vec::new();
    hold.each(|_, shard| {
        changed |= shard.take_changed();
        expired.append(&mut shard.take_expired());
        expired_fields.append(&mut shard.take_expired_fields());
    });
    let mut push_record = |record: Vec<Bytes>| {
        if let Some(jlog) = log.as_deref_mut() {
            jlog.push(&record);
        }
        if let Some(rlog) = repl_log.as_deref_mut() {
            rlog.push(crate::transaction::ReplTxEntry::Record(record));
        }
    };
    for record in field_deletes(&expired_fields) {
        push_record(record);
    }
    for record in key_deletes(&expired) {
        push_record(record);
    }
    if changed {
        match effect {
            Some(records) => {
                for record in records {
                    push_record(in_database(db, record));
                }
            }
            None => match effect_of(args, now) {
                Some(rewritten) => push_record(in_database(db, rewritten)),
                None if db == 0 => {
                    if let Some(jlog) = log {
                        jlog.push(args);
                    }
                    if let Some(rlog) = repl_log {
                        rlog.push(crate::transaction::ReplTxEntry::Record(args.to_vec()));
                    }
                }
                None => push_record(in_database(db, args.to_vec())),
            },
        }
    }
    match outcome {
        Ok(reply) => reply,
        Err(panic) => std::panic::resume_unwind(panic),
    }
}

/// Clears [`CURRENT`] even if the command panics.
struct ClearCurrent;

impl Drop for ClearCurrent {
    fn drop(&mut self) {
        CURRENT.with(|current| current.borrow_mut().take());
    }
}

// ---------------------------------------------------------------------------
// The journal
// ---------------------------------------------------------------------------

/// How the server persists: the data directory, plus the snapshot machinery.
pub struct Journal {
    dir: DataDir,
    policy: FsyncPolicy,
    /// Minimum log size that triggers an automatic snapshot; 0 means never.
    threshold: u64,
    /// Size in bytes of the most recently published snapshot (`snapshot.resp`),
    /// or 0 before any snapshot exists. Automatic compaction triggers once the
    /// log reaches `max(threshold, base_snapshot_size)`.
    base_snapshot_size: AtomicU64,
    /// Number of snapshots completed since this journal was opened.
    snapshots: AtomicU64,
    /// Set at shutdown: later changes (a sweep still finishing) are not
    /// logged.
    closed: AtomicBool,
    /// One snapshot at a time.
    snapshotting: Mutex<()>,
    /// A snapshot has been asked of the snapshot thread (`BGSAVE`) and is
    /// not finished: see [`Journal::request_snapshot`].
    requested: AtomicBool,
    /// When the last snapshot was written, in seconds since the Unix epoch;
    /// until there is one, when the journal was opened (`LASTSAVE`).
    last_save: AtomicU64,
    stop: Mutex<bool>,
    wake: Condvar,
    thread: Mutex<Option<JoinHandle<()>>>,
    /// Woken each time a waiter has written the log for the others: see
    /// [`Journal::wait`].
    led: Arc<tokio::sync::Notify>,
    /// Gives the texts of the libraries of functions: see
    /// [`Journal::set_libraries`].
    libraries: Mutex<Option<Libraries>>,
}

/// What gives a snapshot the libraries of functions.
type Libraries = Box<dyn Fn() -> Vec<Bytes> + Send + Sync>;

/// What [`Journal::snapshot`] did.
#[derive(Debug, Clone, Copy)]
pub struct SnapshotStats {
    /// How long every shard was locked at once.
    pub pause: Duration,
    /// The longest a single shard was locked to be copied.
    pub longest_copy: Duration,
    /// The whole snapshot, from start to commit.
    pub total: Duration,
    /// Records written.
    pub records: u64,
    /// Size of the published snapshot file, in bytes.
    pub bytes: u64,
}

impl Journal {
    /// Open `dir`, recovering its contents into `engine` (which must be
    /// empty and not yet journaled), and return the journal to install with
    /// [`Engine::set_journal`]. If this fails, `engine` holds partial state
    /// and must be thrown away.
    pub fn open(
        engine: &Engine,
        dir: impl AsRef<Path>,
        policy: FsyncPolicy,
        snapshot_threshold: u64,
    ) -> io::Result<(Arc<Journal>, Recovery)> {
        let (dir, recovery) = DataDir::open(dir, policy, |source, record| match source {
            Source::Snapshot => load_record(engine, &record),
            Source::Wal => {
                // Only commands that changed something are logged, and a
                // command that fails changes nothing: replayed against the
                // same state, a logged command cannot fail.
                match replay(engine, &record) {
                    Resp::Error(message) => {
                        Err(corrupt_record(&String::from_utf8_lossy(&message)))
                    }
                    _ => Ok(()),
                }
            }
        })?;
        let base_snapshot_size = dir.snapshot_bytes();
        let journal = Journal {
            dir,
            policy,
            threshold: snapshot_threshold,
            base_snapshot_size: AtomicU64::new(base_snapshot_size),
            snapshots: AtomicU64::new(0),
            closed: AtomicBool::new(false),
            snapshotting: Mutex::new(()),
            requested: AtomicBool::new(false),
            last_save: AtomicU64::new(unix_seconds()),
            stop: Mutex::new(false),
            wake: Condvar::new(),
            thread: Mutex::new(None),
            led: Arc::new(tokio::sync::Notify::new()),
            libraries: Mutex::new(None),
        };
        let led = Arc::clone(&journal.led);
        journal.dir.wal().on_led(move || led.notify_waiters());
        Ok((Arc::new(journal), recovery))
    }

    pub fn policy(&self) -> FsyncPolicy {
        self.policy
    }

    /// From now on a snapshot also holds the libraries of functions
    /// (`FUNCTION LOAD`), which are not in the store: `libraries` gives
    /// their texts. It is called at the snapshot's cut, with every shard
    /// locked; the libraries are only changed under the lock of a shard
    /// (see [`crate::scripting`]), so it gives those there are at the cut.
    pub fn set_libraries(&self, libraries: impl Fn() -> Vec<Bytes> + Send + Sync + 'static) {
        *self.libraries.lock() = Some(Box::new(libraries));
    }

    pub fn dir(&self) -> &DataDir {
        &self.dir
    }

    /// Run `execute` (one command, `args`, in database `db` at time `now`)
    /// with its changes logged. Returns its reply and the ticket to
    /// [`wait`](Journal::wait) for before sending the reply, if it logged
    /// anything.
    pub fn record(
        &self,
        db: u32,
        args: &[Bytes],
        now: u64,
        execute: impl FnOnce() -> Resp,
    ) -> (Resp, Option<Ticket>) {
        let (reply, ticket, _) = record_with(db, args, now, None, execute);
        (reply, ticket)
    }

    /// [`record`](Journal::record) for one command of a transaction: run
    /// `execute` (the command `args`, in database `db` at the transaction's
    /// time `now`) under `hold`, and add what it changed to `log`. Nothing is submitted until
    /// [`commit`](Journal::commit).
    ///
    /// The command's locks are borrowed from `hold`, so no unlock hook runs
    /// for them; what the hook would have taken from the shards (the changed
    /// flag and the keys found expired) is taken here instead, once
    /// `execute` has returned and its guards are gone.
    ///
    /// If `execute` panics, what it had changed by then is added to `log`
    /// all the same (as the unlock hook logs a command that panics), and
    /// the panic goes on; whoever owns `log` should still commit it, since
    /// the commands before this one have changed the store.
    pub fn step(
        &self,
        log: &mut TransactionLog,
        hold: &mut Hold<'_>,
        db: u32,
        args: &[Bytes],
        now: u64,
        execute: impl FnOnce() -> Resp,
    ) -> Resp {
        step_log(Some(log), None, hold, db, args, now, execute)
    }

    /// Log the transaction `log` as one record, while `hold` still holds
    /// the shards it changed. Returns the ticket to wait for before
    /// replying, or `None` if the transaction changed nothing.
    pub fn commit(&self, log: TransactionLog, hold: &Hold<'_>) -> Option<Ticket> {
        self.commit_ref(&log, hold)
    }

    /// Like [`Journal::commit`], borrowing `log` so callers can also feed
    /// the same effects to replication.
    pub(crate) fn commit_ref(&self, log: &TransactionLog, hold: &Hold<'_>) -> Option<Ticket> {
        if log.record.is_empty() {
            return None;
        }
        let lane = match hold.indexes().as_slice() {
            [index] => Some(*index),
            _ => None,
        };
        self.submit(lane, &log.record)
    }

    /// Block until the record behind `ticket` is as durable as the fsync
    /// policy promises. Exits the process if it never can be.
    pub fn wait_blocking(&self, ticket: Ticket) {
        if let Err(error) = self.dir.wal().wait(ticket) {
            fail_stop("write-ahead log", &error);
        }
    }

    /// [`wait_blocking`](Journal::wait_blocking) without blocking an async
    /// worker, so other connections keep running and join the same group
    /// commit. Under `everysec` the caller writes the log itself (a `write`
    /// of whatever is pending, a few microseconds) unless another caller
    /// is doing so, in which case it yields until that one is done. Under
    /// `always` the wait (usually a shared fsync) runs on the blocking pool.
    pub async fn wait(self: &Arc<Self>, ticket: Ticket) {
        match self.policy {
            FsyncPolicy::EverySec => loop {
                // Registered before looking, so a wake-up in between is kept.
                let led = self.led.notified();
                tokio::pin!(led);
                led.as_mut().enable();
                match self.dir.wal().try_wait(ticket) {
                    Ok(true) => return,
                    Ok(false) => led.await,
                    Err(error) => fail_stop("write-ahead log", &error),
                }
            },
            FsyncPolicy::Always => {
                let journal = Arc::clone(self);
                let waited =
                    tokio::task::spawn_blocking(move || journal.wait_blocking(ticket)).await;
                if let Err(error) = waited {
                    fail_stop("waiting for the write-ahead log", &io::Error::other(error));
                }
            }
        }
    }

    /// Submit already-extracted records on `lane` and return the final ticket.
    pub(crate) fn submit_records(&self, lane: Option<usize>, records: &[Vec<Bytes>]) -> Option<Ticket> {
        let mut ticket = None;
        for record in records {
            ticket = self.submit(lane, record).or(ticket);
        }
        ticket
    }

    /// Log `record`. `lane` is the shard it changed, if it changed only
    /// one: records of one shard are submitted under its lock, so they need
    /// only stay in order among themselves, which a WAL lane does at no
    /// shared cost. A record that spans shards is ordered against all of
    /// them.
    fn submit(&self, lane: Option<usize>, record: &[Bytes]) -> Option<Ticket> {
        let wal = self.dir.wal();
        let submitted = match lane {
            Some(lane) => wal.submit_to(lane, record),
            None => wal.submit(record),
        };
        match submitted {
            Ok(ticket) => Some(ticket),
            // A sweep that was still running when the server stopped.
            Err(_) if self.closed.load(Ordering::Acquire) => None,
            Err(error) => fail_stop("write-ahead log", &error),
        }
    }

    // ---- background snapshots ----------------------------------------------

    /// Start the thread that snapshots `engine`'s store whenever the log
    /// passes the threshold.
    pub fn start(self: &Arc<Self>, engine: Arc<Engine>) -> io::Result<()> {
        let journal = Arc::clone(self);
        let thread = std::thread::Builder::new()
            .name("cachyon-snapshot".into())
            .spawn(move || journal.run_snapshots(&engine))?;
        *self.thread.lock() = Some(thread);
        Ok(())
    }

    /// Ask the snapshot thread for a snapshot now, whatever the size of the
    /// log (`BGSAVE`, `BGREWRITEAOF`), and return at once. `false` means
    /// there is no such thread ([`Journal::start`] was not called, or the
    /// journal is closing) and nothing was asked.
    ///
    /// Like a snapshot the thread takes by itself, one that fails stops the
    /// server.
    pub fn request_snapshot(&self) -> bool {
        // Under the lock the thread sleeps with, so that it sees the
        // request either before it sleeps or as it is woken.
        let stop = self.stop.lock();
        if *stop || self.thread.lock().is_none() {
            return false;
        }
        self.requested.store(true, Ordering::Release);
        self.wake.notify_all();
        true
    }

    /// Whether a snapshot is being written, or has been asked for
    /// ([`Journal::request_snapshot`]) and is not finished.
    pub fn saving(&self) -> bool {
        self.requested.load(Ordering::Acquire) || self.snapshotting.is_locked()
    }

    /// When the last snapshot was written, in seconds since the Unix epoch;
    /// until there is one, when the journal was opened.
    pub fn last_save(&self) -> u64 {
        self.last_save.load(Ordering::Relaxed)
    }

    /// Configured minimum log size before automatic compaction; `0` disables
    /// automatic snapshots.
    pub fn snapshot_threshold(&self) -> u64 {
        self.threshold
    }

    /// Size in bytes of the most recently published snapshot (`0` if none).
    pub fn base_snapshot_size(&self) -> u64 {
        self.base_snapshot_size.load(Ordering::Acquire)
    }

    /// The log size (in bytes) at which the next automatic snapshot triggers,
    /// or `0` if automatic compaction is disabled.
    ///
    /// After a snapshot of size `S` completes, the new log starts at 0 bytes
    /// and the next automatic snapshot waits until the log grows to
    /// `max(threshold, S)`.
    pub fn effective_snapshot_threshold(&self) -> u64 {
        if self.threshold == 0 {
            0
        } else {
            self.threshold.max(self.base_snapshot_size.load(Ordering::Acquire))
        }
    }

    /// Number of snapshots completed since this journal was opened.
    pub fn snapshots(&self) -> u64 {
        self.snapshots.load(Ordering::Acquire)
    }

    fn run_snapshots(&self, engine: &Engine) {
        loop {
            {
                let mut stop = self.stop.lock();
                if !*stop && !self.requested.load(Ordering::Acquire) {
                    self.wake.wait_for(&mut stop, CHECK_EVERY);
                }
                if *stop {
                    self.requested.store(false, Ordering::Release);
                    return;
                }
            }
            let size = self.dir.wal_bytes();
            let asked = self.requested.load(Ordering::Acquire);
            let trigger = self.effective_snapshot_threshold();
            if !asked && (trigger == 0 || size < trigger) {
                continue;
            }
            let taken = self.snapshot_inner(engine.store(), true);
            // Only now: until the snapshot is written it is in progress.
            if asked {
                self.requested.store(false, Ordering::Release);
            }
            match taken {
                Ok(stats) => tracing::info!(
                    log_bytes = size,
                    snapshot_bytes = stats.bytes,
                    next_threshold = self.effective_snapshot_threshold(),
                    records = stats.records,
                    pause_us = stats.pause.as_micros() as u64,
                    longest_shard_copy_us = stats.longest_copy.as_micros() as u64,
                    total_ms = stats.total.as_millis() as u64,
                    "snapshot written"
                ),
                Err(error) => fail_stop("snapshot", &error),
            }
        }
    }

    /// Write a snapshot of `store` (which must be the store this journal is
    /// installed on) and drop the log it covers. See the module docs.
    pub fn snapshot(&self, store: &Store) -> io::Result<SnapshotStats> {
        self.snapshot_inner(store, false)
    }

    fn snapshot_inner(&self, store: &Store, pace_io: bool) -> io::Result<SnapshotStats> {
        let _one = self.snapshotting.lock();
        let started = Instant::now();
        // Pre-create and directory-sync the next WAL generation and the
        // temporary snapshot file outside every shard lock.
        let prepared = self.dir.prepare_snapshot()?;
        // Fsync the current WAL outside every shard lock (and without blocking
        // `EverySec` writers) until the unsynced tail is small (<= 256 KB,
        // capped at 4 rounds) so the post-cut rotation fsync is minimal.
        const PRE_SYNC_TARGET: u64 = 256 * 1024;
        const MAX_PRE_SYNCS: usize = 4;
        for _ in 0..MAX_PRE_SYNCS {
            self.dir.wal().sync()?;
            if self.dir.wal().unsynced_bytes() <= PRE_SYNC_TARGET {
                break;
            }
        }

        // Serialize COW snapshot epochs with any concurrent replication
        // full-resync snapshot on the same `Store` (released right after all
        // shards are disarmed, before `snapshot.commit()` fsync).
        let cow_epoch = store.lock_snapshot_cow();
        let cut = Instant::now();
        let (cut_snapshot, libraries) = {
            let mut all = store.lock_all();
            let libraries = self
                .libraries
                .lock()
                .as_ref()
                .map_or_else(Vec::new, |libraries| libraries());
            let cut_snapshot = prepared.enqueue_cut()?;
            for shard in all.shards_mut() {
                shard.begin_snapshot_cow();
            }
            (cut_snapshot, libraries)
        };
        let pause = cut.elapsed();
        // However this ends, disarm COW on any shards not yet captured.
        let mut stop_cow = StopCow::new(store);

        let mut snapshot = cut_snapshot.finish()?;
        let mut pacer = SnapshotPacer::new(pace_io);
        let mut prev_bytes = snapshot.bytes();
        let mut records = 0u64;
        let mut longest_copy = Duration::ZERO;
        for code in libraries {
            snapshot.write(&[Bytes::from_static(LIBRARY), code])?;
            records += 1;
            let cur_bytes = snapshot.bytes();
            if let Some(sleep_for) = pacer.on_write(cur_bytes.saturating_sub(prev_bytes), Instant::now()) {
                std::thread::sleep(sleep_for);
            }
            prev_bytes = cur_bytes;
        }
        let mut chunk = SnapshotChunk::with_capacity(256 * 1024);
        for index in 0..store.shard_count() {
            let (hold, _) = capture_shard_cow_slices(
                store,
                index,
                &mut stop_cow,
                &mut chunk,
                || true,
                |chunk| {
                    // Called outside every shard lock.
                    let chunk_bytes = chunk.bytes_len() as u64;
                    snapshot.write_chunk(chunk)?;
                    records += chunk.records();
                    if let Some(sleep_for) = pacer.on_write(chunk_bytes, Instant::now()) {
                        std::thread::sleep(sleep_for);
                    }
                    Ok(true)
                },
            )?;
            longest_copy = longest_copy.max(hold);
        }
        drop(stop_cow);
        drop(cow_epoch);
        snapshot.commit()?;
        let bytes = self.dir.snapshot_bytes();
        self.base_snapshot_size.store(bytes, Ordering::Release);
        self.snapshots.fetch_add(1, Ordering::Release);
        self.last_save.store(unix_seconds(), Ordering::Relaxed);
        Ok(SnapshotStats {
            pause,
            longest_copy,
            total: started.elapsed(),
            records,
            bytes,
        })
    }

    /// Stop the snapshot thread (letting a snapshot in progress finish),
    /// then flush, fsync and close the log. Call once no command can run.
    pub fn close(&self) -> io::Result<()> {
        *self.stop.lock() = true;
        self.wake.notify_all();
        if let Some(thread) = self.thread.lock().take() {
            if thread.join().is_err() {
                tracing::error!("the snapshot thread panicked");
            }
        }
        self.closed.store(true, Ordering::Release);
        self.dir.close()
    }
}

/// Disarms copy-on-write snapshot overlays on any remaining shards if a
/// snapshot aborts early.
/// Guard that disarms snapshot COW on any shard not yet captured if a
/// snapshot (disk compaction or replication full resync) exits early.
pub(crate) struct StopCow<'a> {
    store: &'a Store,
    next: usize,
}

impl<'a> StopCow<'a> {
    pub(crate) fn new(store: &'a Store) -> Self {
        StopCow { store, next: 0 }
    }
}

impl Drop for StopCow<'_> {
    fn drop(&mut self) {
        if self.next < self.store.shard_count() {
            self.store.disarm_snapshot_cow(self.next);
        }
    }
}

/// Capture one shard's live entries and COW overlay in bounded slices
/// (`SLICE_ENTRIES = 256`, `SLICE_BYTES = 64 KiB`), releasing the shard lock
/// between slices so concurrent writers never stall for milliseconds at a time.
///
/// `before_slice` runs outside the shard lock before each slice (and before
/// dumping the overlay); returning `false` aborts early so `stop_cow` disarms
/// any remaining shards. `emit` receives each non-empty chunk outside the
/// shard lock; returning `Ok(false)` likewise aborts early.
pub(crate) fn capture_shard_cow_slices(
    store: &Store,
    index: usize,
    stop_cow: &mut StopCow<'_>,
    chunk: &mut SnapshotChunk,
    mut before_slice: impl FnMut() -> bool,
    mut emit: impl FnMut(&mut SnapshotChunk) -> io::Result<bool>,
) -> io::Result<(Duration, bool)> {
    const SLICE_ENTRIES: usize = 256;
    const SLICE_BYTES: usize = 64 * 1024;
    let mut longest_copy = Duration::ZERO;
    let mut capture = ShardCapture::new();
    let cow = loop {
        if !before_slice() {
            return Ok((longest_copy, false));
        }
        let (slice_res, hold) = store.with_shard_for_snapshot(index, |shard| {
            let copy = Instant::now();
            let mut db_cache: Option<(u32, Decimal)> = None;
            let res = shard.capture_snapshot_slice(
                &mut capture,
                SLICE_ENTRIES,
                |pre_cut_db, key, value, expiry, blessed| {
                    let db_bytes = if pre_cut_db == 0 {
                        None
                    } else {
                        if db_cache.as_ref().is_none_or(|(d, _)| *d != pre_cut_db) {
                            db_cache = Some((
                                pre_cut_db,
                                Decimal::from_u64(u64::from(pre_cut_db)),
                            ));
                        }
                        db_cache.as_ref().map(|(_, dec)| dec.as_bytes())
                    };
                    dump_entry(db_bytes, key, value, expiry, blessed, chunk)?;
                    Ok(chunk.bytes_len() < SLICE_BYTES)
                },
            );
            (res, copy.elapsed())
        });
        longest_copy = longest_copy.max(hold);
        let slice = slice_res?;
        if matches!(slice, CaptureSlice::Done(_)) {
            stop_cow.next = index + 1;
        }
        if !chunk.is_empty() {
            let cont = emit(chunk)?;
            chunk.clear();
            if !cont {
                return Ok((longest_copy, false));
            }
        }
        if let CaptureSlice::Done(cow) = slice {
            break cow;
        }
    };
    if let Some(cow) = cow {
        if !before_slice() {
            return Ok((longest_copy, false));
        }
        let cont = dump_cow_overlay_sliced(*cow, chunk, SLICE_BYTES, &mut before_slice, &mut emit)?;
        if !cont {
            return Ok((longest_copy, false));
        }
    }
    Ok((longest_copy, true))
}

impl std::fmt::Debug for Journal {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Journal")
            .field("dir", &self.dir)
            .field("policy", &self.policy)
            .field("threshold", &self.threshold)
            .field("base_snapshot_size", &self.base_snapshot_size())
            .finish()
    }
}

impl Hooks for Journal {
    fn unlocking(&self, indexes: &[usize], shards: &mut [&mut Shard]) {
        let lane = match indexes {
            [index] => Some(*index),
            _ => None,
        };
        let mut changed = false;
        let mut expired = Vec::new();
        let mut expired_fields = Vec::new();
        for shard in shards.iter_mut() {
            changed |= shard.take_changed();
            expired.append(&mut shard.take_expired());
            expired_fields.append(&mut shard.take_expired_fields());
        }
        let mut ticket = None;
        // Fields and keys a command found expired were gone before it ran.
        for record in field_deletes(&expired_fields) {
            ticket = self.submit(lane, &record).or(ticket);
        }
        for record in key_deletes(&expired) {
            ticket = self.submit(lane, &record).or(ticket);
        }
        CURRENT.with(|current| {
            let mut current = current.borrow_mut();
            let Some(current) = current.as_mut() else {
                if changed {
                    tracing::debug!("a change outside any command was not logged");
                }
                return;
            };
            if changed && !current.logged {
                current.logged = true;
                // SAFETY: `args` is valid while `CURRENT` is set; see
                // `Journal::record`.
                let args = unsafe { &*current.args };
                let db = current.db;
                match current.effect.take() {
                    Some(records) => {
                        for record in records {
                            ticket = self.submit(lane, &in_database(db, record)).or(ticket);
                        }
                    }
                    None => {
                        let rewritten = effect_of(args, current.now);
                        ticket = match (rewritten, db) {
                            (None, 0) => self.submit(lane, args),
                            (None, _) => self.submit(lane, &in_database(db, args.to_vec())),
                            (Some(record), _) => self.submit(lane, &in_database(db, record)),
                        }
                        .or(ticket);
                    }
                }
            } else if changed {
                tracing::error!("a command changed the store under two separate locks");
            }
            current.ticket = ticket.or(current.ticket);
        });
    }
}

/// The records that remove `expired`, the fields a shard took out of their
/// hashes and the members it took out of their sets because they had
/// expired (see [`Shard::take_expired_fields`]): `HDEL key field...` or
/// `SREM key member...`, at most [`CHUNK`] names to a record, each in its
/// database.
fn field_deletes(expired: &[Reaped]) -> Vec<Vec<Bytes>> {
    let mut records = Vec::new();
    for reaped in expired {
        for names in reaped.names.chunks(CHUNK) {
            let mut record = Vec::with_capacity(names.len() + 2);
            record.push(Bytes::from_static(if reaped.set { b"SREM" } else { b"HDEL" }));
            record.push(reaped.key.clone());
            record.extend_from_slice(names);
            records.push(in_database(reaped.db, record));
        }
    }
    records
}

/// The records that remove `expired`, the keys a shard removed because they
/// had expired (see [`Shard::take_expired`]): `DEL key...`, at most
/// [`CHUNK`] keys to a record, each in its database.
fn key_deletes(expired: &[(u32, Bytes)]) -> Vec<Vec<Bytes>> {
    let mut records = Vec::new();
    for run in expired.chunk_by(|a, b| a.0 == b.0) {
        for keys in run.chunks(CHUNK) {
            let mut record = Vec::with_capacity(keys.len() + 1);
            record.push(Bytes::from_static(b"DEL"));
            record.extend(keys.iter().map(|(_, key)| key.clone()));
            records.push(in_database(run[0].0, record));
        }
    }
    records
}

// ---------------------------------------------------------------------------
// Databases
// ---------------------------------------------------------------------------

/// The first element of a record about a database other than 0; the
/// second is the database's number, and the rest is the record. See
/// "Databases" in the module docs.
pub const DATABASE: &[u8] = b"SELECT";

/// How many elements [`in_database`] puts before a record.
const DATABASE_TAG: usize = 2;

/// `record` as it is logged for database `db`: itself for database 0.
fn in_database(db: u32, record: Vec<Bytes>) -> Vec<Bytes> {
    if db == 0 {
        return record;
    }
    let mut tagged = Vec::with_capacity(record.len() + DATABASE_TAG);
    tagged.push(Bytes::from_static(DATABASE));
    tagged.push(bytes(&db.to_string()));
    tagged.extend(record);
    tagged
}

/// The database `record` is about and the record itself, undoing
/// [`in_database`]. `None` if it names a database there is not, or nothing
/// after it.
pub(crate) fn database_of(record: &[Bytes]) -> Option<(u32, &[Bytes])> {
    match record {
        [name, db, rest @ ..] if name.as_ref() == DATABASE => {
            let db = std::str::from_utf8(db).ok()?.parse::<u32>().ok()?;
            ((db as usize) < DATABASES && !rest.is_empty()).then_some((db, rest))
        }
        _ => Some((0, record)),
    }
}

// ---------------------------------------------------------------------------
// Transactions
// ---------------------------------------------------------------------------

/// The first element of the record a transaction is logged as; see the
/// module docs. Only the replayer understands it: as a command, `EXEC`
/// takes no argument.
pub const TRANSACTION: &[u8] = b"EXEC";

/// The effects of a transaction so far, as the one record they will be
/// logged as. Filled by [`Journal::step`].
#[derive(Debug, Default)]
pub struct TransactionLog {
    /// Empty until the first effect; then [`TRANSACTION`] followed by the
    /// effects, each behind its length.
    record: Vec<Bytes>,
}

impl TransactionLog {
    pub fn new() -> TransactionLog {
        TransactionLog::default()
    }

    fn push<'a>(&mut self, effect: impl IntoIterator<Item = &'a Bytes>) {
        if self.record.is_empty() {
            self.record.push(Bytes::from_static(TRANSACTION));
        }
        let length_at = self.record.len();
        self.record.push(Bytes::new());
        self.record.extend(effect.into_iter().cloned());
        self.record[length_at] = bytes(&(self.record.len() - length_at - 1).to_string());
    }
}

/// Whether a transaction of these queued commands can be logged as one
/// record if every one of them is logged as itself: the record has one
/// element per argument, one more per command, and its name, and may hold
/// at most [`crate::resp::MAX_COMMAND_ARGS`] of them. `elsewhere` says
/// that some of the commands may run in a database other than 0; each is
/// then counted with the two elements that name its database.
pub fn transaction_fits(queue: &[Vec<Bytes>], elsewhere: bool) -> bool {
    let tag = if elsewhere { DATABASE_TAG } else { 0 };
    fits(queue.iter().map(|command| command.len() + tag), crate::resp::MAX_COMMAND_ARGS)
}

fn fits(commands: impl Iterator<Item = usize>, limit: u64) -> bool {
    let mut elements = 1u64;
    for arguments in commands {
        elements = elements.saturating_add(arguments as u64).saturating_add(1);
    }
    elements <= limit
}

/// Apply a [`TRANSACTION`] record: each effect in turn.
fn replay_transaction(engine: &Engine, mut effects: &[Bytes]) -> Resp {
    while let Some((length, rest)) = effects.split_first() {
        let length = std::str::from_utf8(length).ok().and_then(|n| n.parse::<usize>().ok());
        let Some(length) = length.filter(|n| (1..=rest.len()).contains(n)) else {
            return Resp::error("ERR bad transaction record (bad effect length)");
        };
        let (effect, rest) = rest.split_at(length);
        if let Resp::Error(message) = replay(engine, effect) {
            return Resp::Error(message);
        }
        effects = rest;
    }
    Resp::ok()
}

// ---------------------------------------------------------------------------
// Rewriting commands into effects
// ---------------------------------------------------------------------------

fn bytes(text: &str) -> Bytes {
    Bytes::copy_from_slice(text.as_bytes())
}

/// The record to log for `args`, which ran at `now` and changed the store,
/// if it is not `args` itself.
fn effect_of(args: &[Bytes], now: u64) -> Option<Vec<Bytes>> {
    let (name, rest) = args.split_first()?;
    let is = |command: &[u8]| name.eq_ignore_ascii_case(command);
    if is(b"SET") {
        rewrite_set(rest, now)
    } else if is(b"SETEX") {
        match rest {
            [key, seconds, value] => crate::engine::parse_i64(seconds)
                .and_then(|seconds| crate::engine::deadline(seconds, 1000, now))
                .map(|at| set_at(key, value, at, now)),
            _ => None,
        }
    } else if is(b"EXPIRE") {
        rewrite_expire(rest, 1000, now)
    } else if is(b"PEXPIRE") {
        rewrite_expire(rest, 1, now)
    } else if is(b"PSETEX") {
        match rest {
            [key, millis, value] => crate::engine::parse_i64(millis)
                .and_then(|millis| crate::engine::deadline(millis, 1, now))
                .map(|at| set_at(key, value, at, now)),
            _ => None,
        }
    } else if is(b"GETEX") {
        rewrite_getex(rest, now)
    } else if is(b"MSETEX") {
        rewrite_msetex(rest, now)
    } else if is(b"INCREX") {
        rewrite_increx(rest, now)
    } else {
        None
    }
}

/// `SET key value PXAT at`, or `DEL key` if `at` had already passed.
fn set_at(key: &Bytes, value: &Bytes, at: u64, now: u64) -> Vec<Bytes> {
    if at <= now {
        vec![Bytes::from_static(b"DEL"), key.clone()]
    } else {
        vec![
            Bytes::from_static(b"SET"),
            key.clone(),
            value.clone(),
            Bytes::from_static(b"PXAT"),
            bytes(&at.to_string()),
        ]
    }
}

/// `SET key value [options]` that took effect: `SET key value` with an
/// absolute expiry, `KEEPTTL`, or nothing.
fn rewrite_set(args: &[Bytes], now: u64) -> Option<Vec<Bytes>> {
    let [key, value, options @ ..] = args else {
        return None;
    };
    if options.is_empty() {
        return None;
    }
    let mut keep_ttl = false;
    // (milliseconds per unit, relative to now?, amount)
    let mut expire: Option<(i64, bool, &Bytes)> = None;
    let mut options = options.iter();
    // The same walk as the engine's; the options were valid, since the
    // command changed something.
    while let Some(option) = options.next() {
        let name = crate::engine::c_str(option).to_ascii_uppercase();
        match name.as_slice() {
            b"KEEPTTL" => keep_ttl = true,
            b"IFEQ" | b"IFNE" | b"IFDEQ" | b"IFDNE" => {
                options.next();
            }
            b"EX" => expire = Some((1000, true, options.next()?)),
            b"PX" => expire = Some((1, true, options.next()?)),
            b"EXAT" => expire = Some((1000, false, options.next()?)),
            b"PXAT" => expire = Some((1, false, options.next()?)),
            _ => {}
        }
    }
    let Some((scale, relative, amount)) = expire else {
        let mut record = vec![Bytes::from_static(b"SET"), key.clone(), value.clone()];
        if keep_ttl {
            record.push(Bytes::from_static(b"KEEPTTL"));
        }
        return Some(record);
    };
    let amount = crate::engine::parse_i64(amount)?;
    let at = if relative {
        crate::engine::deadline(amount, scale, now)?
    } else {
        u64::try_from(amount.checked_mul(scale)?).ok()?
    };
    Some(set_at(key, value, at, now))
}

/// `EXPIRE`/`PEXPIRE key amount [options]` that took effect: the absolute
/// time, or `DEL key` if it had already passed.
fn rewrite_expire(args: &[Bytes], scale: i64, now: u64) -> Option<Vec<Bytes>> {
    let [key, amount, ..] = args else {
        return None;
    };
    let target = crate::engine::parse_i64(amount)?
        .checked_mul(scale)
        .and_then(|millis| i64::try_from(now).ok()?.checked_add(millis))?;
    Some(match u64::try_from(target) {
        Ok(at) => expire_at(key, at, now),
        Err(_) => vec![Bytes::from_static(b"DEL"), key.clone()],
    })
}

/// `PEXPIREAT key at`, or `DEL key` if `at` had already passed.
fn expire_at(key: &Bytes, at: u64, now: u64) -> Vec<Bytes> {
    if at <= now {
        vec![Bytes::from_static(b"DEL"), key.clone()]
    } else {
        vec![
            Bytes::from_static(b"PEXPIREAT"),
            key.clone(),
            bytes(&at.to_string()),
        ]
    }
}

/// `GETEX key [EX s|PX ms|EXAT s|PXAT ms|PERSIST]` that changed the expiry, as
/// an absolute deadline. Relative expiries must not be logged as they are: a
/// replay would apply them again, at a later time, and drift.
fn rewrite_getex(args: &[Bytes], now: u64) -> Option<Vec<Bytes>> {
    let [key, options @ ..] = args else {
        return None;
    };
    // As in the engine, a repeated option is accepted and the last one wins,
    // and every option name is read as a C string.
    let mut effect = None;
    let mut options = options.iter();
    while let Some(option) = options.next() {
        let name = crate::engine::c_str(option).to_ascii_uppercase();
        let (scale, relative) = match name.as_slice() {
            b"PERSIST" => {
                effect = Some(vec![Bytes::from_static(b"PERSIST"), key.clone()]);
                continue;
            }
            b"EX" => (1000, true),
            b"PX" => (1, true),
            b"EXAT" => (1000, false),
            b"PXAT" => (1, false),
            _ => return None,
        };
        let amount = crate::engine::parse_i64(options.next()?)?;
        let at = if relative {
            crate::engine::deadline(amount, scale, now)?
        } else {
            u64::try_from(amount.checked_mul(scale)?).ok()?
        };
        effect = Some(expire_at(key, at, now));
    }
    effect
}

/// The absolute time an expiry option (`name`, upper-cased, and its
/// `amount`) meant at `now`; `None` if `name` is not an expiry option.
fn absolute_expiry(name: &[u8], amount: &[u8], now: u64) -> Option<u64> {
    let (scale, relative) = match name {
        b"EX" => (1000, true),
        b"PX" => (1, true),
        b"EXAT" => (1000, false),
        b"PXAT" => (1, false),
        _ => return None,
    };
    let amount = crate::engine::parse_i64(amount)?;
    if relative {
        crate::engine::deadline(amount, scale, now)
    } else {
        u64::try_from(amount.checked_mul(scale)?).ok()
    }
}

/// `MSETEX numkeys key value ... [NX|XX] [EX s|PX ms|EXAT s|PXAT ms|KEEPTTL]`
/// that took effect: the same pairs with an absolute expiry, `KEEPTTL`, or
/// nothing, and no condition (it held); or `DEL` of the keys if the expiry
/// had already passed.
fn rewrite_msetex(args: &[Bytes], now: u64) -> Option<Vec<Bytes>> {
    let [numkeys, rest @ ..] = args else {
        return None;
    };
    let count = usize::try_from(crate::engine::parse_i64(numkeys)?).ok()?;
    let pairs = rest.get(..count.checked_mul(2)?)?;
    let mut options = rest[pairs.len()..].iter();
    if options.len() == 0 {
        return None;
    }
    let mut keep_ttl = false;
    let mut at = None;
    // The same walk as the engine's: the last expiry given wins.
    while let Some(option) = options.next() {
        let name = crate::engine::c_str(option).to_ascii_uppercase();
        match name.as_slice() {
            b"KEEPTTL" => keep_ttl = true,
            b"EX" | b"PX" | b"EXAT" | b"PXAT" => {
                at = Some(absolute_expiry(&name, options.next()?, now)?);
            }
            _ => {}
        }
    }
    if at.is_some_and(|at| at <= now) {
        let mut record = vec![Bytes::from_static(b"DEL")];
        record.extend(pairs.iter().step_by(2).cloned());
        return Some(record);
    }
    let mut record = Vec::with_capacity(pairs.len() + 4);
    record.push(Bytes::from_static(b"MSETEX"));
    record.push(numkeys.clone());
    record.extend_from_slice(pairs);
    if let Some(at) = at {
        record.push(Bytes::from_static(b"PXAT"));
        record.push(bytes(&at.to_string()));
    } else if keep_ttl {
        record.push(Bytes::from_static(b"KEEPTTL"));
    }
    Some(record)
}

/// `INCREX key [options]` that took effect with `EX`, `PX`, `EXAT` or
/// `PXAT`: the same command with the expiry as `PXAT`, every other option
/// kept (the bounds, and `ENX`, decide the same way against the replayed
/// state); or `DEL key` if the expiry had already passed. Without an expiry
/// option the command is deterministic and logged as it is.
///
/// One case cannot be told from the arguments: an expiry already passed
/// with `ENX` deleted the key only if it had no expiry of its own. The
/// engine reports what happened there itself, with [`set_effect`], so this
/// function is not asked.
fn rewrite_increx(args: &[Bytes], now: u64) -> Option<Vec<Bytes>> {
    let [key, options @ ..] = args else {
        return None;
    };
    let mut record = vec![Bytes::from_static(b"INCREX"), key.clone()];
    let mut at = None;
    let mut options = options.iter();
    while let Some(option) = options.next() {
        let name = crate::engine::c_str(option).to_ascii_uppercase();
        match name.as_slice() {
            b"EX" | b"PX" | b"EXAT" | b"PXAT" => {
                at = Some(absolute_expiry(&name, options.next()?, now)?);
            }
            // Options with an operand, which might look like an option.
            b"BYINT" | b"BYFLOAT" | b"LBOUND" | b"UBOUND" => {
                record.push(option.clone());
                record.push(options.next()?.clone());
            }
            _ => record.push(option.clone()),
        }
    }
    let at = at?;
    if at <= now {
        return Some(vec![Bytes::from_static(b"DEL"), key.clone()]);
    }
    record.push(Bytes::from_static(b"PXAT"));
    record.push(bytes(&at.to_string()));
    Some(record)
}

// ---------------------------------------------------------------------------
// Replay
// ---------------------------------------------------------------------------

fn corrupt_record(what: &str) -> io::Error {
    io::Error::new(io::ErrorKind::InvalidData, format!("bad record: {what}"))
}

/// Apply one logged record.
fn replay(engine: &Engine, record: &[Bytes]) -> Resp {
    if let [name, effects @ ..] = record {
        if name.as_ref() == TRANSACTION {
            return replay_transaction(engine, effects);
        }
    }
    let Some((db, record)) = database_of(record) else {
        return Resp::error("ERR bad record (no such database, or nothing in it)");
    };
    // A library is loaded again however long that takes.
    if record.first().is_some_and(|name| name.as_ref() == b"FUNCTION") {
        return engine.replay_function(record);
    }
    if let [name, key, at] = record {
        if name.as_ref() == b"PEXPIREAT" {
            let at = std::str::from_utf8(at).ok().and_then(|at| at.parse::<u64>().ok());
            let store = engine.database(db);
            return match at {
                Some(at) if store.lock(key).set_expiry(key, Some(at), REPLAY_NOW) => Resp::ok(),
                _ => Resp::error("ERR bad PEXPIREAT record (bad time or missing key)"),
            };
        }
    }
    engine.execute_in(db, record, REPLAY_NOW)
}

// ---------------------------------------------------------------------------
// Snapshot records
// ---------------------------------------------------------------------------
//
// One key is one or more records `[type, key, expiry, data...]`, where the
// expiry is empty for none or absolute milliseconds, and a collection's
// elements are split over records of at most `CHUNK` elements, each adding
// to the key the previous ones made:
//
//   STRING key expiry value
//   LIST   key expiry item...            (front to back)
//   HASH   key expiry field value...
//   HASHX  key expiry field value field-expiry...
//                                        (a hash that has held a field with
//                                        an expiry: the field's is empty for
//                                        none or absolute milliseconds)
//   SET    key expiry member...
//   SETX   key expiry member member-expiry...
//                                        (a set that has held a member with
//                                        an expiry, as HASHX)
//   ZSET   key expiry member score-bits...  (f64::to_bits, in decimal)
//   STREAM key expiry kind ...           (see `commands::streams::dump`)
//
// A key protected by `BLESS SET key NO-EVICT` is followed by one record
// `BLESS SET key NO-EVICT`.
//
// A record of a database other than 0 has `SELECT db` before all that (see
// "Databases" in the module docs).
//
// A library of functions is one record, `LIBRARY code`, which is about no
// database and no key: it is told from the others by having two elements.

/// The first element of the snapshot record that holds a library of
/// functions; the second is the library's text.
pub(crate) const LIBRARY: &[u8] = b"LIBRARY";

/// Stack-formatted decimal `u64` (or empty when `start == 20`).
struct Decimal {
    bytes: [u8; 20],
    start: usize,
}

impl Decimal {
    fn empty() -> Decimal {
        Decimal { bytes: [0; 20], start: 20 }
    }

    fn from_u64(mut n: u64) -> Decimal {
        let mut bytes = [0u8; 20];
        let mut at = bytes.len();
        loop {
            at -= 1;
            bytes[at] = b'0' + (n % 10) as u8;
            n /= 10;
            if n == 0 {
                break;
            }
        }
        Decimal { bytes, start: at }
    }

    fn as_bytes(&self) -> &[u8] {
        &self.bytes[self.start..]
    }
}

/// Encode into `chunk` every pre-cut entry preserved in `cow` (called outside
/// the shard lock), flushing periodically whenever `chunk` reaches `slice_bytes`
/// so a large `FrozenDb` (e.g. after `FLUSHALL`) never builds an unbounded
/// chunk buffer. `cow` is dropped when this returns, releasing the overlay
/// blocks and decrementing `used_memory_cow`.
fn dump_cow_overlay_sliced(
    cow: CowOverlay,
    chunk: &mut SnapshotChunk,
    slice_bytes: usize,
    before_flush: &mut impl FnMut() -> bool,
    emit: &mut impl FnMut(&mut SnapshotChunk) -> io::Result<bool>,
) -> io::Result<bool> {
    for (db, cow_db) in cow.iter_dbs() {
        let db_num = (db != 0).then(|| Decimal::from_u64(u64::from(db)));
        let db_bytes: Option<&[u8]> = db_num.as_ref().map(Decimal::as_bytes);
        if let Some(frozen) = &cow_db.frozen {
            let filter = (!cow_db.keys.is_empty()).then_some(&cow_db.keys);
            for (key, value, expiry, blessed) in frozen.iter_all() {
                if filter.is_some_and(|keys| keys.contains_key(key)) {
                    continue;
                }
                dump_entry(db_bytes, key, value, expiry, blessed, chunk)?;
                if chunk.bytes_len() >= slice_bytes {
                    if !before_flush() {
                        chunk.clear();
                        return Ok(false);
                    }
                    let cont = emit(chunk)?;
                    chunk.clear();
                    if !cont {
                        return Ok(false);
                    }
                }
            }
        }
        for entry in cow_db.keys.values() {
            if let Some((key, value, expiry, blessed)) = entry.as_present() {
                dump_entry(db_bytes, key, value, expiry, blessed, chunk)?;
                if chunk.bytes_len() >= slice_bytes {
                    if !before_flush() {
                        chunk.clear();
                        return Ok(false);
                    }
                    let cont = emit(chunk)?;
                    chunk.clear();
                    if !cont {
                        return Ok(false);
                    }
                }
            }
        }
    }
    if !chunk.is_empty() {
        if !before_flush() {
            chunk.clear();
            return Ok(false);
        }
        let cont = emit(chunk)?;
        chunk.clear();
        if !cont {
            return Ok(false);
        }
    }
    Ok(true)
}

/// Encode one key's snapshot record(s) (and optional `BLESS`) into `chunk`.
fn dump_entry(
    db_bytes: Option<&[u8]>,
    key: &[u8],
    value: ValueRef<'_>,
    expiry: Option<u64>,
    blessed: bool,
    chunk: &mut SnapshotChunk,
) -> io::Result<()> {
    let exp_num = expiry.map_or_else(Decimal::empty, Decimal::from_u64);
    let exp = exp_num.as_bytes();
    let make_prefix = |kind: &'static [u8]| -> ([&[u8]; 5], usize) {
        if let Some(db_str) = db_bytes {
            ([DATABASE, db_str, kind, key, exp], 5)
        } else {
            ([kind, key, exp, b"", b""], 3)
        }
    };

    match value {
        ValueRef::String(text) => {
            chunk.push_string_record(db_bytes, key, exp, text)?;
        }
            ValueRef::List(list) => {
                let (prefix, plen) = make_prefix(b"LIST");
                let mut tail: Vec<&[u8]> = Vec::with_capacity(list.len().min(CHUNK));
                for item in list {
                    tail.push(item.as_ref());
                    if tail.len() >= CHUNK {
                        chunk.push_prefixed(&prefix[..plen], &tail)?;
                        tail.clear();
                    }
                }
                if !tail.is_empty() {
                    chunk.push_prefixed(&prefix[..plen], &tail)?;
                }
            }
            ValueRef::Hash(hash) if hash.tracks_expiry() => {
                // In threes, so no record is cut inside one.
                let (prefix, plen) = make_prefix(b"HASHX");
                let mut triples: Vec<(&[u8], &[u8], Decimal)> =
                    Vec::with_capacity(hash.len().min(CHUNK / 3));
                for (field, value) in hash {
                    let at = hash.expiry_of(&field).map_or_else(Decimal::empty, Decimal::from_u64);
                    triples.push((field.as_bytes(), value.as_bytes(), at));
                    if triples.len() * 3 + 3 > CHUNK {
                        let mut tail: Vec<&[u8]> = Vec::with_capacity(triples.len() * 3);
                        for (f, v, at) in &triples {
                            tail.push(f);
                            tail.push(v);
                            tail.push(at.as_bytes());
                        }
                        chunk.push_prefixed(&prefix[..plen], &tail)?;
                        triples.clear();
                    }
                }
                if !triples.is_empty() {
                    let mut tail: Vec<&[u8]> = Vec::with_capacity(triples.len() * 3);
                    for (f, v, at) in &triples {
                        tail.push(f);
                        tail.push(v);
                        tail.push(at.as_bytes());
                    }
                    chunk.push_prefixed(&prefix[..plen], &tail)?;
                }
            }
            ValueRef::Hash(hash) => {
                let (prefix, plen) = make_prefix(b"HASH");
                let mut tail: Vec<&[u8]> = Vec::with_capacity((hash.len() * 2).min(CHUNK));
                for (f, v) in hash {
                    tail.push(f.as_bytes());
                    tail.push(v.as_bytes());
                    if tail.len() >= CHUNK {
                        chunk.push_prefixed(&prefix[..plen], &tail)?;
                        tail.clear();
                    }
                }
                if !tail.is_empty() {
                    chunk.push_prefixed(&prefix[..plen], &tail)?;
                }
            }
            ValueRef::Set(set) if set.tracks_expiry() => {
                // In pairs, so no record is cut inside one.
                let (prefix, plen) = make_prefix(b"SETX");
                let mut pairs: Vec<(crate::value::SetMember<'_>, Decimal)> =
                    Vec::with_capacity(set.len().min(CHUNK / 2));
                for member in set {
                    let at = set.expiry_of(&member).map_or_else(Decimal::empty, Decimal::from_u64);
                    pairs.push((member, at));
                    if pairs.len() * 2 + 2 > CHUNK {
                        let mut tail: Vec<&[u8]> = Vec::with_capacity(pairs.len() * 2);
                        for (m, at) in &pairs {
                            tail.push(m.as_bytes());
                            tail.push(at.as_bytes());
                        }
                        chunk.push_prefixed(&prefix[..plen], &tail)?;
                        pairs.clear();
                    }
                }
                if !pairs.is_empty() {
                    let mut tail: Vec<&[u8]> = Vec::with_capacity(pairs.len() * 2);
                    for (m, at) in &pairs {
                        tail.push(m.as_bytes());
                        tail.push(at.as_bytes());
                    }
                    chunk.push_prefixed(&prefix[..plen], &tail)?;
                }
            }
            ValueRef::Set(set) => {
                let (prefix, plen) = make_prefix(b"SET");
                let mut members: Vec<crate::value::SetMember<'_>> =
                    Vec::with_capacity(set.len().min(CHUNK));
                for member in set {
                    members.push(member);
                    if members.len() >= CHUNK {
                        let tail: Vec<&[u8]> = members.iter().map(|m| m.as_bytes()).collect();
                        chunk.push_prefixed(&prefix[..plen], &tail)?;
                        members.clear();
                    }
                }
                if !members.is_empty() {
                    let tail: Vec<&[u8]> = members.iter().map(|m| m.as_bytes()).collect();
                    chunk.push_prefixed(&prefix[..plen], &tail)?;
                }
            }
            ValueRef::ZSet(zset) => {
                let (prefix, plen) = make_prefix(b"ZSET");
                let mut pairs: Vec<(&[u8], Decimal)> =
                    Vec::with_capacity(zset.len().min(CHUNK / 2));
                for (member, score) in zset.iter() {
                    pairs.push((member.as_ref(), Decimal::from_u64(score.to_bits())));
                    if pairs.len() * 2 >= CHUNK {
                        let mut tail: Vec<&[u8]> = Vec::with_capacity(pairs.len() * 2);
                        for (m, bits) in &pairs {
                            tail.push(m);
                            tail.push(bits.as_bytes());
                        }
                        chunk.push_prefixed(&prefix[..plen], &tail)?;
                        pairs.clear();
                    }
                }
                if !pairs.is_empty() {
                    let mut tail: Vec<&[u8]> = Vec::with_capacity(pairs.len() * 2);
                    for (m, bits) in &pairs {
                        tail.push(m);
                        tail.push(bits.as_bytes());
                    }
                    chunk.push_prefixed(&prefix[..plen], &tail)?;
                }
            }
            ValueRef::Stream(stream) => {
                let (prefix, plen) = make_prefix(b"STREAM");
                let mut err = None;
                crate::commands::streams::dump(stream, CHUNK, &mut |items| {
                    if err.is_some() {
                        return;
                    }
                    if let Err(e) = chunk.push_prefixed(&prefix[..plen], &items) {
                        err = Some(e);
                    }
                });
                if let Some(e) = err {
                    return Err(e);
                }
            }
            ValueRef::Array(array) => {
                let (prefix, plen) = make_prefix(b"ARRAY");
                let mut err = None;
                crate::commands::arrays::dump(array, CHUNK, &mut |items| {
                    if err.is_some() {
                        return;
                    }
                    if let Err(e) = chunk.push_prefixed(&prefix[..plen], &items) {
                        err = Some(e);
                    }
                });
                if let Some(e) = err {
                    return Err(e);
                }
            }
            ValueRef::VectorSet(set) => {
                let (prefix, plen) = make_prefix(b"VECTORSET");
                let mut err = None;
                crate::commands::vectors::dump(set, CHUNK, &mut |items| {
                    if err.is_some() {
                        return;
                    }
                    if let Err(e) = chunk.push_prefixed(&prefix[..plen], &items) {
                        err = Some(e);
                    }
                });
                if let Some(e) = err {
                    return Err(e);
                }
            }
            ValueRef::Json(doc) => {
                let (prefix, plen) = make_prefix(b"JSON");
                let encoded = doc.to_json_string();
                chunk.push_prefixed(&prefix[..plen], &[encoded.as_bytes()])?;
            }
        }
        if blessed {
            if let Some(db_str) = db_bytes {
                chunk.push(&[DATABASE, db_str, b"BLESS", b"SET", key, b"NO-EVICT"])?;
            } else {
                chunk.push(&[b"BLESS".as_slice(), b"SET", key, b"NO-EVICT"])?;
            }
        }
    Ok(())
}

/// Apply one snapshot record to `engine`'s store (not yet journaled).
pub(crate) fn load_record(engine: &Engine, record: &[Bytes]) -> io::Result<()> {
    if let [kind, code] = record {
        if kind.as_ref() == LIBRARY {
            return engine.restore_library(code).map_err(|refused| match refused {
                Resp::Error(message) => corrupt_record(&String::from_utf8_lossy(&message)),
                _ => corrupt_record("library"),
            });
        }
    }
    let (db, record) = database_of(record).ok_or_else(|| corrupt_record("no such database"))?;
    let store = engine.database(db);
    if let [kind, sub, key, flag] = record {
        if kind.as_ref() == b"BLESS" {
            if sub.eq_ignore_ascii_case(b"SET") && flag.eq_ignore_ascii_case(b"NO-EVICT") {
                if store.lock(key).bless_loaded(key) {
                    return Ok(());
                }
                return Err(corrupt_record("blessed key missing"));
            }
            return Err(corrupt_record("bless"));
        }
    }
    let [kind, key, expiry, data @ ..] = record else {
        return Err(corrupt_record("too short"));
    };
    let expiry = if expiry.is_empty() {
        None
    } else {
        let at = std::str::from_utf8(expiry).ok().and_then(|at| at.parse::<u64>().ok());
        Some(at.ok_or_else(|| corrupt_record("bad expiry"))?)
    };
    let mut shard = store.lock(key);
    let existing = shard.get_mut(key, REPLAY_NOW);
    match (kind.as_ref(), existing) {
        (b"STRING", None) => match data {
            [value] => shard.set_string(key, value, expiry),
            _ => return Err(corrupt_record("string")),
        },
        (b"LIST", None) => {
            shard.set(key, Value::List(data.iter().map(|e| owned(e)).collect()), expiry);
        }
        (b"LIST", Some(Value::List(list))) => list.extend(data.iter().map(|e| owned(e))),
        (b"HASH", existing) => {
            if data.len() % 2 != 0 {
                return Err(corrupt_record("hash"));
            }
            let pairs = data.chunks(2).map(|pair| (owned(&pair[0]), owned(&pair[1])));
            match existing {
                None => shard.set(key, Value::Hash(pairs.collect::<Hash>()), expiry),
                Some(Value::Hash(hash)) => hash.extend(pairs),
                Some(_) => return Err(corrupt_record("hash after another type")),
            }
        }
        (b"HASHX", existing) => {
            if data.len() % 3 != 0 {
                return Err(corrupt_record("hash with field expiries"));
            }
            let mut fresh = Hash::new();
            let hash = match existing {
                None => &mut fresh,
                Some(Value::Hash(hash)) => hash,
                Some(_) => return Err(corrupt_record("hash after another type")),
            };
            hash.track_expiry();
            for triple in data.chunks(3) {
                hash.insert(owned(&triple[0]), owned(&triple[1]));
                if !triple[2].is_empty() {
                    let at = std::str::from_utf8(&triple[2])
                        .ok()
                        .and_then(|at| at.parse::<u64>().ok())
                        .ok_or_else(|| corrupt_record("field expiry"))?;
                    hash.set_expiry(&triple[0], at);
                }
            }
            if fresh.is_empty() {
                shard.refile_fields(key);
            } else {
                shard.set(key, Value::Hash(fresh), expiry);
            }
        }
        (b"SETX", existing) => {
            if data.len() % 2 != 0 {
                return Err(corrupt_record("set with member expiries"));
            }
            let mut fresh = Set::new();
            let set = match existing {
                None => &mut fresh,
                Some(Value::Set(set)) => set,
                Some(_) => return Err(corrupt_record("set after another type")),
            };
            set.track_expiry();
            for pair in data.chunks(2) {
                set.insert(owned(&pair[0]));
                if !pair[1].is_empty() {
                    let at = std::str::from_utf8(&pair[1])
                        .ok()
                        .and_then(|at| at.parse::<u64>().ok())
                        .ok_or_else(|| corrupt_record("member expiry"))?;
                    set.set_expiry(&pair[0], at);
                }
            }
            if fresh.is_empty() {
                shard.refile_fields(key);
            } else {
                shard.set(key, Value::Set(fresh), expiry);
            }
        }
        (b"SET", None) => shard.set(key, Value::Set(data.iter().map(|e| owned(e)).collect::<Set>()), expiry),
        (b"SET", Some(Value::Set(set))) => set.extend(data.iter().map(|e| owned(e))),
        (b"ZSET", existing) => {
            if data.len() % 2 != 0 {
                return Err(corrupt_record("zset"));
            }
            let mut fresh = ZSet::new();
            let zset = match existing {
                None => &mut fresh,
                Some(Value::ZSet(zset)) => zset,
                Some(_) => return Err(corrupt_record("zset after another type")),
            };
            for pair in data.chunks(2) {
                let bits = std::str::from_utf8(&pair[1])
                    .ok()
                    .and_then(|bits| bits.parse::<u64>().ok())
                    .ok_or_else(|| corrupt_record("zset score"))?;
                zset.insert(owned(&pair[0]), f64::from_bits(bits));
            }
            if !fresh.is_empty() {
                shard.set(key, Value::ZSet(Box::new(fresh)), expiry);
            }
        }
        (b"STREAM", existing) => {
            // The header record makes the stream; the others add to it.
            let stream = match (existing, data.first().map(|kind| kind.as_ref())) {
                (None, Some(b"H")) => {
                    shard.set(key, Value::Stream(Box::default()), expiry);
                    shard.get_mut(key, REPLAY_NOW)
                }
                (existing, _) => existing,
            };
            let Some(Value::Stream(stream)) = stream else {
                return Err(corrupt_record("stream without its header, or after another type"));
            };
            crate::commands::streams::load(stream, data).map_err(corrupt_record)?;
        }
        (b"ARRAY", existing) => {
            // The header record makes the array; the others add to it.
            let array = match (existing, data.first().map(|kind| kind.as_ref())) {
                (None, Some(b"H")) => {
                    shard.set(key, Value::Array(Box::default()), expiry);
                    shard.get_mut(key, REPLAY_NOW)
                }
                (existing, _) => existing,
            };
            let Some(Value::Array(array)) = array else {
                return Err(corrupt_record("array without its header, or after another type"));
            };
            crate::commands::arrays::load(array, data).map_err(corrupt_record)?;
        }
        (b"VECTORSET", existing) => {
            // The header record makes the set; the others add its nodes.
            match (existing, data.first().map(|kind| kind.as_ref())) {
                (None, Some(b"H")) => {
                    let set = crate::commands::vectors::load_header(data).map_err(corrupt_record)?;
                    shard.set(key, Value::VectorSet(Box::new(set)), expiry);
                }
                (Some(Value::VectorSet(set)), _) => {
                    crate::commands::vectors::load(set, data).map_err(corrupt_record)?;
                }
                _ => return Err(corrupt_record("vector set without its header, or after another type")),
            }
        }
        (b"JSON", None) => match data {
            [raw] => {
                let doc = crate::json::JsonValue::parse(raw).map_err(|_| corrupt_record("json"))?;
                shard.set(key, Value::Json(Box::new(doc)), expiry);
            }
            _ => return Err(corrupt_record("json")),
        },
        _ => return Err(corrupt_record("unknown type, or a key repeated")),
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    /// The context `record` parks for the unlock hook (a raw pointer to the
    /// arguments) must not outlive the call, even when the command panics:
    /// otherwise the next change on this thread would read freed arguments.
    #[test]
    fn current_is_cleared_even_if_the_command_panics() {
        let dir = std::env::temp_dir().join(format!(
            "cachyon-journal-current-{}-{:?}",
            std::process::id(),
            std::thread::current().id()
        ));
        let _ = std::fs::remove_dir_all(&dir);
        let mut engine = Engine::new(crate::store::Store::new(4));
        let (journal, _) = Journal::open(&engine, &dir, FsyncPolicy::EverySec, 0).unwrap();
        engine.set_journal(Arc::clone(&journal));
        let records = || journal.dir().wal().stats().records;

        let panicked = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
            let args = args("SET k v");
            journal.record(0, &args, 0, || {
                assert!(recording());
                panic!("a command panics");
            })
        }));
        assert!(panicked.is_err());
        assert!(!recording());

        // A change outside any command finds no context and logs nothing.
        {
            let mut shard = engine.store().lock(b"k");
            shard.set_string(b"k", b"v", None);
        }
        assert_eq!(records(), 0);

        // The next command logs its own arguments.
        assert_eq!(engine.execute_at(&args("SET a b"), 0), Resp::ok());
        assert_eq!(records(), 1);
        assert!(!recording());
        drop(engine);
        journal.close().unwrap();
        drop(journal);
        let _ = std::fs::remove_dir_all(&dir);
    }

    fn args(line: &str) -> Vec<Bytes> {
        line.split_whitespace().map(bytes).collect()
    }

    #[test]
    fn a_transaction_record_is_its_effects_behind_their_lengths() {
        let mut log = TransactionLog::new();
        assert!(log.record.is_empty());
        log.push(&args("SET k v"));
        log.push(&args("DEL a b c"));
        log.push(&args("PEXPIREAT k 5"));
        assert_eq!(log.record, args("EXEC 3 SET k v 4 DEL a b c 3 PEXPIREAT k 5"));

        let engine = Engine::new(crate::store::Store::new(4));
        engine.execute_at(&args("MSET a 1 b 2 x 3"), 0);
        assert_eq!(replay(&engine, &log.record), Resp::ok());
        assert_eq!(engine.execute_at(&args("MGET k a b x"), 0), Resp::Array(vec![
            Resp::bulk("v"),
            Resp::Null,
            Resp::Null,
            Resp::bulk("3"),
        ]));
        // The synthetic PEXPIREAT set the time without expiring the key.
        assert_eq!(engine.execute_at(&args("PEXPIRETIME k"), 0), Resp::Integer(5));
        // A record that does not add up is refused, not half applied
        // silently; recovery stops on it.
        for bad in ["EXEC 0", "EXEC x SET k v", "EXEC 4 SET k v", "EXEC 3 SET k v 2 DEL", "EXEC -1 SET"] {
            assert!(matches!(replay(&engine, &args(bad)), Resp::Error(_)), "{bad}");
        }
        assert_eq!(replay(&engine, &args("EXEC")), Resp::ok());
    }

    #[test]
    fn a_transaction_too_long_for_one_record_does_not_fit() {
        // One element for the name, and one more than its arguments for
        // each command.
        assert!(fits([3, 2].into_iter(), 8));
        assert!(!fits([3, 2].into_iter(), 7));
        assert!(fits(std::iter::empty(), 1));
        assert!(!fits([usize::MAX, usize::MAX].into_iter(), u64::MAX - 1));
        let queue = vec![args("SET k v"); 1_000];
        assert!(transaction_fits(&queue, false));
        assert!(transaction_fits(&queue, true));
    }

    #[test]
    fn a_record_names_its_database_unless_it_is_database_0() {
        // Database 0 is logged as it was before there were others.
        assert_eq!(in_database(0, args("SET k v")), args("SET k v"));
        assert_eq!(in_database(3, args("SET k v")), args("SELECT 3 SET k v"));
        assert_eq!(in_database(15, args("DEL a b")), args("SELECT 15 DEL a b"));
        for (record, db, rest) in [
            ("SET k v", 0, "SET k v"),
            ("SELECT 3 SET k v", 3, "SET k v"),
            ("SELECT 0 SET k v", 0, "SET k v"),
            ("SELECT 15 FLUSHDB", 15, "FLUSHDB"),
        ] {
            let record = args(record);
            assert_eq!(database_of(&record), Some((db, &args(rest)[..])), "{record:?}");
        }
        for bad in ["SELECT 16 SET k v", "SELECT x SET k v", "SELECT -1 SET k v", "SELECT 3"] {
            assert_eq!(database_of(&args(bad)), None, "{bad}");
        }

        // Replay puts each record where it says, in or out of a transaction.
        let engine = Engine::new(Store::new(2));
        for record in [
            "SET k zero",
            "SELECT 3 SET k three",
            "SELECT 3 PEXPIREAT k 5",
            "EXEC 3 SET t zero 5 SELECT 4 SET t four 4 SELECT 4 DEL k",
        ] {
            assert_eq!(replay(&engine, &args(record)), Resp::ok(), "{record}");
        }
        assert_eq!(engine.execute_in(0, &args("MGET k t"), 0), Resp::Array(vec![
            Resp::bulk("zero"),
            Resp::bulk("zero"),
        ]));
        assert_eq!(engine.execute_in(3, &args("PEXPIRETIME k"), 0), Resp::Integer(5));
        assert_eq!(engine.execute_in(4, &args("MGET k t"), 0), Resp::Array(vec![
            Resp::Null,
            Resp::bulk("four"),
        ]));
        // A transaction's record is not itself in a database: its effects
        // are, one by one.
        for bad in [
            "SELECT 16 SET k v",
            "SELECT 3",
            "SELECT",
            "EXEC 5 SELECT 99 SET k v",
            "SELECT 5 EXEC 3 SET inner five",
        ] {
            assert!(matches!(replay(&engine, &args(bad)), Resp::Error(_)), "{bad}");
        }
    }

    fn effect(line: &str, now: u64) -> String {
        let args = args(line);
        let record = effect_of(&args, now).unwrap_or(args);
        let parts: Vec<String> = record
            .iter()
            .map(|part| String::from_utf8_lossy(part).into_owned())
            .collect();
        parts.join(" ")
    }

    #[test]
    fn relative_expiries_become_absolute() {
        assert_eq!(effect("SET k v EX 10", 1_000), "SET k v PXAT 11000");
        assert_eq!(effect("set k v px 10 nx get", 1_000), "SET k v PXAT 1010");
        assert_eq!(effect("SET k v EXAT 5", 1_000), "SET k v PXAT 5000");
        assert_eq!(effect("SET k v PXAT 999", 1_000), "DEL k");
        assert_eq!(effect("SET k v KEEPTTL XX", 1_000), "SET k v KEEPTTL");
        assert_eq!(effect("SET k v IFEQ old", 1_000), "SET k v");
        // An operand that looks like an option is still an operand.
        assert_eq!(effect("SET k v IFEQ EX PX 5", 1_000), "SET k v PXAT 1005");
        assert_eq!(effect("SETEX k 3 v", 1_000), "SET k v PXAT 4000");
        assert_eq!(effect("EXPIRE k 2 GT", 1_000), "PEXPIREAT k 3000");
        assert_eq!(effect("PEXPIRE k 2", 1_000), "PEXPIREAT k 1002");
        assert_eq!(effect("EXPIRE k 0", 1_000), "DEL k");
        assert_eq!(effect("PEXPIRE k -9223372036854775807", 1_000), "DEL k");
        // GETEX and PSETEX take relative expiries too, so they must not be
        // logged as they are: a replay would apply them again and drift.
        assert_eq!(effect("PSETEX k 3 v", 1_000), "SET k v PXAT 1003");
        assert_eq!(effect("PSETEX k 0 v", 1_000), "DEL k");
        assert_eq!(effect("GETEX k EX 2", 1_000), "PEXPIREAT k 3000");
        assert_eq!(effect("GETEX k PX 2", 1_000), "PEXPIREAT k 1002");
        assert_eq!(effect("getex k ex 2", 1_000), "PEXPIREAT k 3000");
        assert_eq!(effect("GETEX k EXAT 5", 1_000), "PEXPIREAT k 5000");
        assert_eq!(effect("GETEX k PXAT 5", 1_000), "DEL k");
        assert_eq!(effect("GETEX k PERSIST", 1_000), "PERSIST k");
        // No option, or a repeated one where the last wins.
        assert_eq!(effect("GETEX k", 1_000), "GETEX k");
        assert_eq!(effect("GETEX k EX 2 PERSIST", 1_000), "PERSIST k");
        assert_eq!(effect("GETEX k PERSIST EX 2", 1_000), "PEXPIREAT k 3000");
        // MSETEX is logged only if its condition held, so the condition goes.
        assert_eq!(effect("MSETEX 2 a 1 b 2 EX 10", 1_000), "MSETEX 2 a 1 b 2 PXAT 11000");
        assert_eq!(effect("msetex 2 a 1 b 2 nx px 10", 1_000), "MSETEX 2 a 1 b 2 PXAT 1010");
        assert_eq!(effect("MSETEX 1 a 1 EXAT 5 XX", 1_000), "MSETEX 1 a 1 PXAT 5000");
        assert_eq!(effect("MSETEX 1 a 1 EX 5 EX 7", 1_000), "MSETEX 1 a 1 PXAT 8000");
        assert_eq!(effect("MSETEX 2 a 1 b 2 PXAT 999", 1_000), "DEL a b");
        assert_eq!(effect("MSETEX 2 a 1 b 2 XX PXAT 1000", 1_000), "DEL a b");
        assert_eq!(effect("MSETEX 1 a 1 NX KEEPTTL", 1_000), "MSETEX 1 a 1 KEEPTTL");
        assert_eq!(effect("MSETEX 1 a 1 XX", 1_000), "MSETEX 1 a 1");
        assert_eq!(effect("MSETEX 2 a 1 b 2", 1_000), "MSETEX 2 a 1 b 2");
        // Keys and values that look like options are still keys and values.
        assert_eq!(effect("MSETEX 2 EX 10 NX 5 PX 5", 1_000), "MSETEX 2 EX 10 NX 5 PXAT 1005");
        // INCREX keeps every other option: they decide the same way again.
        assert_eq!(effect("INCREX k EX 10", 1_000), "INCREX k PXAT 11000");
        assert_eq!(
            effect("INCREX k BYINT 5 UBOUND 9 SATURATE EX 10 ENX", 1_000),
            "INCREX k BYINT 5 UBOUND 9 SATURATE ENX PXAT 11000"
        );
        assert_eq!(
            effect("increx k px 10 byfloat 1.5 lbound -inf", 1_000),
            "INCREX k byfloat 1.5 lbound -inf PXAT 1010"
        );
        assert_eq!(effect("INCREX k EXAT 5 BYINT 2", 1_000), "INCREX k BYINT 2 PXAT 5000");
        assert_eq!(effect("INCREX k PXAT 999", 1_000), "DEL k");
        assert_eq!(effect("INCREX k BYINT 3 PXAT 1000", 1_000), "DEL k");
        assert_eq!(effect("INCREX k", 1_000), "INCREX k");
        assert_eq!(effect("INCREX k PERSIST", 1_000), "INCREX k PERSIST");
        assert_eq!(effect("INCREX k BYINT 2 LBOUND 0", 1_000), "INCREX k BYINT 2 LBOUND 0");
    }

    #[test]
    fn deterministic_commands_are_logged_unchanged() {
        for line in ["INCR n", "INCRBY n 5", "RPUSH l a b", "HSET h f v", "MSET a 1 b 2", "DEL a"] {
            assert_eq!(effect(line, 1_000), line);
        }
    }

    #[test]
    fn himport_set_logs_self_contained_effects_and_replays_without_session_state() {
        use crate::commands::hashes::{FieldsetScope, Fieldsets};
        use crate::transaction::Turn;

        let dir = std::env::temp_dir().join(format!(
            "cachyon-journal-himport-{}-{:?}",
            std::process::id(),
            std::thread::current().id()
        ));
        let _ = std::fs::remove_dir_all(&dir);

        let now = 1_700_000_000_000u64;
        {
            let mut engine = Engine::new(Store::new(4));
            let (journal, _) = Journal::open(&engine, &dir, FsyncPolicy::Always, 0).unwrap();
            engine.set_journal(Arc::clone(&journal));
            let records = || journal.dir().wal().stats().records;

            let fieldsets = Fieldsets::new();
            let _scope = FieldsetScope::enter(Some(fieldsets));

            // PREPARE, DISCARD, DISCARDALL and failed SETs write nothing to the WAL.
            assert_eq!(engine.execute_at(&args("HIMPORT PREPARE tmp a"), now), Resp::ok());
            assert_eq!(engine.execute_at(&args("HIMPORT DISCARD tmp"), now), Resp::Integer(1));
            assert_eq!(engine.execute_at(&args("HIMPORT PREPARE fs b a c"), now), Resp::ok());
            assert!(matches!(
                engine.execute_at(&args("HIMPORT SET h nosuch 1"), now),
                Resp::Error(_)
            ));
            assert!(matches!(
                engine.execute_at(&args("HIMPORT SET h fs 1"), now),
                Resp::Error(_)
            ));
            assert_eq!(records(), 0);

            // HIMPORT SET on a missing key logs one self-contained HSET record.
            assert_eq!(engine.execute_at(&args("HIMPORT SET h_new fs 10 20 30"), now), Resp::ok());
            assert_eq!(records(), 1);

            // Overwriting an existing hash with extra fields, key TTL, and field TTL
            // logs [DEL, HSET] so old fields and TTLs are cleared on replay.
            assert_eq!(engine.execute_at(&args("HSET h_over old 99 b 1"), now), Resp::Integer(2));
            assert_eq!(engine.execute_at(&args("EXPIRE h_over 100"), now), Resp::Integer(1));
            assert_eq!(
                engine.execute_at(&args("HEXPIRE h_over 100 FIELDS 1 old"), now),
                Resp::Array(vec![Resp::Integer(1)])
            );
            let before_over = records();
            assert_eq!(engine.execute_at(&args("HIMPORT SET h_over fs 1 2 3"), now), Resp::ok());
            assert_eq!(records(), before_over + 2);

            // Non-zero database (db 3).
            assert_eq!(engine.execute_in(3, &args("HSET h_db3 stale 5"), now), Resp::Integer(1));
            assert_eq!(engine.execute_in(3, &args("EXPIRE h_db3 50"), now), Resp::Integer(1));
            assert_eq!(engine.execute_in(3, &args("HIMPORT SET h_db3 fs 7 8 9"), now), Resp::ok());

            // Inside MULTI / EXEC transaction (with PREPARE + SET + DISCARD).
            let mut watches = Vec::new();
            let queue = vec![
                args("HIMPORT PREPARE txfs f2 f1"),
                args("HIMPORT SET h_tx txfs x y"),
                args("HIMPORT DISCARD txfs"),
            ];
            let (tx_reply, tx_ticket) =
                engine.exec_with(&queue, &mut watches, 2, |_| Turn::Run(2), now);
            if let Some(ticket) = tx_ticket {
                journal.wait_blocking(ticket);
            }
            assert_eq!(
                tx_reply,
                Resp::Array(vec![Resp::ok(), Resp::ok(), Resp::Integer(1)])
            );

            // Inside Lua EVAL script.
            let eval_cmd = [
                bytes("EVAL"),
                bytes(
                    "redis.call('HIMPORT','PREPARE','lfs','la','lb'); \
                     return redis.call('HIMPORT','SET','h_lua','lfs','11','22')",
                ),
                bytes("0"),
            ];
            assert_eq!(engine.execute_at(&eval_cmd, now), Resp::ok());

            assert_eq!(engine.execute_at(&args("HIMPORT DISCARDALL"), now), Resp::Integer(1));
            journal.close().unwrap();
        }

        // Reopen into a fresh Engine with NO session fieldsets: WAL replay must
        // reconstruct every hash, clear old fields/TTLs, and succeed cleanly.
        {
            let mut recovered = Engine::new(Store::new(4));
            let (journal, _) = Journal::open(&recovered, &dir, FsyncPolicy::EverySec, 0).unwrap();
            recovered.set_journal(Arc::clone(&journal));

            assert_eq!(
                recovered.execute_at(&args("HMGET h_new b a c"), now),
                Resp::Array(vec![Resp::bulk("10"), Resp::bulk("20"), Resp::bulk("30")])
            );
            assert_eq!(
                recovered.execute_at(&args("HMGET h_over b a c old"), now),
                Resp::Array(vec![Resp::bulk("1"), Resp::bulk("2"), Resp::bulk("3"), Resp::Null])
            );
            assert_eq!(recovered.execute_at(&args("TTL h_over"), now), Resp::Integer(-1));
            assert_eq!(
                recovered.execute_at(&args("HTTL h_over FIELDS 2 b a"), now),
                Resp::Array(vec![Resp::Integer(-1), Resp::Integer(-1)])
            );
            assert_eq!(
                recovered.execute_in(3, &args("HMGET h_db3 b a c stale"), now),
                Resp::Array(vec![Resp::bulk("7"), Resp::bulk("8"), Resp::bulk("9"), Resp::Null])
            );
            assert_eq!(recovered.execute_in(3, &args("TTL h_db3"), now), Resp::Integer(-1));
            assert_eq!(
                recovered.execute_in(2, &args("HMGET h_tx f2 f1"), now),
                Resp::Array(vec![Resp::bulk("x"), Resp::bulk("y")])
            );
            assert_eq!(
                recovered.execute_at(&args("HMGET h_lua la lb"), now),
                Resp::Array(vec![Resp::bulk("11"), Resp::bulk("22")])
            );

            // Compact into a snapshot and reopen once more to verify snapshot round-trip.
            journal.snapshot(recovered.store()).unwrap();
            journal.close().unwrap();
        }
        {
            let snapped = Engine::new(Store::new(4));
            let (journal, _) = Journal::open(&snapped, &dir, FsyncPolicy::EverySec, 0).unwrap();
            assert_eq!(
                snapped.execute_at(&args("HMGET h_over b a c old"), now),
                Resp::Array(vec![Resp::bulk("1"), Resp::bulk("2"), Resp::bulk("3"), Resp::Null])
            );
            assert_eq!(
                snapped.execute_in(2, &args("HMGET h_tx f2 f1"), now),
                Resp::Array(vec![Resp::bulk("x"), Resp::bulk("y")])
            );
            journal.close().unwrap();
        }
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn snapshot_pacer_skips_initial_4mb_burst_and_paces_at_128mb_per_sec() {
        let t0 = Instant::now();

        // Disabled pacer (foreground `SAVE`) never sleeps regardless of volume.
        let mut off = SnapshotPacer::new(false);
        for step in 0..200u64 {
            assert_eq!(off.on_write(256 * 1024, t0 + Duration::from_micros(step)), None);
        }

        // Enabled pacer (background compaction): first 4 MiB burst pays 0 ms sleep.
        let mut pacer = SnapshotPacer::new(true);
        for _ in 0..64 {
            assert_eq!(pacer.on_write(64 * 1024, t0), None);
        }
        assert_eq!(pacer.written_bytes, SNAPSHOT_PACE_BURST_BYTES);

        // First chunk crossing 4 MiB arms `burst_ended_at` with 0 ms sleep.
        assert_eq!(pacer.on_write(64 * 1024, t0), None);

        // Next three 64 KiB slices (< 256 KiB window) pay 0 ms sleep.
        for _ in 0..3 {
            assert_eq!(pacer.on_write(64 * 1024, t0), None);
        }

        // 4th 64 KiB slice reaches 256 KiB past burst_base_bytes at t0 -> sleeps ~1.953 ms (<= 2 ms).
        let sleep1 = pacer
            .on_write(64 * 1024, t0)
            .expect("ahead of 128 MiB/s pace must sleep");
        assert!(
            sleep1 >= Duration::from_micros(1_900) && sleep1 <= SNAPSHOT_PACE_MAX_SLEEP,
            "unexpected pacing sleep: {sleep1:?}"
        );

        // If 256 KiB more is written after 3 ms have already elapsed (slower than 128 MiB/s),
        // no sleep is needed.
        assert_eq!(
            pacer.on_write(256 * 1024, t0 + Duration::from_millis(5)),
            None
        );

        // Even an oversized single chunk caps individual sleep at SNAPSHOT_PACE_MAX_SLEEP (2 ms).
        let capped = pacer
            .on_write(8 * 1024 * 1024, t0 + Duration::from_millis(5))
            .expect("oversized burst past 4 MiB must pace");
        assert_eq!(capped, SNAPSHOT_PACE_MAX_SLEEP);
    }
}
