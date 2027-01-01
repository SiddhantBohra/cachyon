//! The commands about persistence and the server's life: `SAVE`, `BGSAVE`,
//! `BGREWRITEAOF`, `LASTSAVE`, `SHUTDOWN`, `WAIT` and `WAITAOF`.
//!
//! Redis has two ways to persist, a dump (`SAVE`, `BGSAVE`) and an
//! append-only file that is rewritten now and then (`BGREWRITEAOF`). Cachyon
//! has one, and only when it is started with `--dir`: a write-ahead log that
//! is compacted into a snapshot (see [`crate::journal`]). So here the dump
//! and the rewrite are the same thing, a snapshot taken now whatever the
//! size of the log, and the append-only file is the log, which is on
//! whenever there is a data directory.
//!
//! # With a data directory (`--dir`)
//!
//! * `SAVE` writes a snapshot and answers `OK` once it is on disk. Unlike
//!   on the reference the other connections are served meanwhile: writers
//!   pause only for the cut (see [`crate::journal`]).
//! * `BGSAVE [SCHEDULE]` asks the snapshot thread for one and answers at
//!   once, `Background saving started`. `BGREWRITEAOF` does the same and
//!   answers `Background append only file rewriting started`. Inside `EXEC`
//!   both answer `... scheduled`, as on the reference.
//! * While a snapshot is being written or waited for, `SAVE` and `BGSAVE`
//!   are refused with `ERR Background save already in progress`, and
//!   `BGREWRITEAOF` with `ERR Background append only file rewriting already
//!   in progress`, as the reference refuses a second child of the same
//!   kind. `SCHEDULE` changes nothing: what is in progress is a save, and
//!   the reference too refuses `BGSAVE SCHEDULE` during a save.
//! * `LASTSAVE` is when the last snapshot was written, taken by a command
//!   or by the log reaching `--snapshot-threshold`; until there is one,
//!   when the server started (which is what the reference answers too).
//! * `WAITAOF 1 ...` fsyncs the log before it answers, so its `1` is true
//!   under either `--appendfsync`.
//!
//! # Without one
//!
//! Nothing can be saved, and the commands say so instead of answering `OK`
//! for a save that did not happen: `SAVE`, `BGSAVE` and `BGREWRITEAOF` are
//! refused ([`NOT_PERSISTENT`]). This differs from the reference, which
//! always has a directory to write to. `LASTSAVE` answers when the server
//! started, and `WAITAOF 1 ...` is refused in the reference's words for a
//! server whose append-only file is off.
//!
//! # `SHUTDOWN [NOSAVE|SAVE] [NOW] [FORCE] [ABORT]`
//!
//! Stops the server as SIGTERM does: no new connections, every connection
//! finishes the command it is running, the log is flushed and fsynced, and
//! the process exits with status 0. The connection that sent it gets no
//! reply and is closed, as on the reference.
//!
//! * With a data directory a snapshot is written first, unless `NOSAVE`.
//!   `NOSAVE` loses nothing: every acknowledged write is in the log, which
//!   is still flushed and fsynced; the next start replays it instead of
//!   loading a snapshot. (The reference likewise fsyncs its append-only
//!   file whatever `NOSAVE` says.)
//! * Without one, `SHUTDOWN` and `SHUTDOWN NOSAVE` just stop (as the
//!   reference does with no save point configured), and `SHUTDOWN SAVE`,
//!   which cannot save, is refused as the reference refuses when its save
//!   fails: `ERR Errors trying to SHUTDOWN. Check logs.`
//! * `FORCE` stops the server even if the snapshot cannot be written.
//! * `NOW` is accepted and changes nothing: it tells the reference not to
//!   wait for replicas, and there are none.
//! * `ABORT` answers `ERR No shutdown in progress.`: a shutdown here never
//!   waits for anything a client could interrupt.
//! * While a script has made the server busy only `SHUTDOWN NOSAVE` is
//!   accepted, as on the reference, and it stops the server on the spot
//!   ([`exit_now`]): the script may never end, so nothing can wait for it.
//!   The log is fsynced first, so every write that was acknowledged is
//!   kept; the script itself is all or nothing (it is one record, written
//!   when it ends), and so is gone, as on the reference.
//!
//! # `WAIT` and `WAITAOF`
//!
//! This server has no replicas, and answers as a Redis without replicas
//! does. `WAIT numreplicas timeout` answers `0`: at once when no replica is
//! asked for, and otherwise when the timeout has passed (never, if it is 0)
//! or `CLIENT UNBLOCK` ends the wait. `WAITAOF numlocal numreplicas timeout`
//! answers `[local, 0]` on the same terms, where `local` is 1 if there is a
//! log (it is fsynced first) and 0 if not. The reference keeps the number
//! of replicas in 32 bits, so a number whose low 32 bits are not a positive
//! `int` asks for none; so it is here.
//!
//! A connection waits only for a command it sends by itself: inside `EXEC`
//! or a script both answer at once, as on the reference. The waiting is the
//! server's ([`crate::server`]); this module has the arguments and the
//! answers.

use crate::engine::{parse_i64, wrong_arity, Engine, Reply, NOT_INTEGER, SYNTAX};
use crate::journal;
use crate::resp::Resp;
use bytes::Bytes;
use std::io;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::{SystemTime, UNIX_EPOCH};
use tokio::sync::Notify;

/// What `SAVE`, `BGSAVE` and `BGREWRITEAOF` answer on a server that keeps
/// nothing on disk.
pub(crate) const NOT_PERSISTENT: &str =
    "ERR persistence is off: nothing is saved unless the server is started with --dir";

const SAVE_IN_PROGRESS: &str = "ERR Background save already in progress";
const REWRITE_IN_PROGRESS: &str = "ERR Background append only file rewriting already in progress";

/// What an engine keeps about its own life: when it started, and whether it
/// has been asked to stop (`SHUTDOWN`).
#[derive(Debug)]
pub struct Lifecycle {
    /// Seconds since the Unix epoch.
    started: u64,
    stopping: AtomicBool,
    stop: Notify,
}

impl Default for Lifecycle {
    fn default() -> Lifecycle {
        Lifecycle::new()
    }
}

impl Lifecycle {
    pub fn new() -> Lifecycle {
        let started = SystemTime::now().duration_since(UNIX_EPOCH).map_or(0, |since| since.as_secs());
        Lifecycle { started, stopping: AtomicBool::new(false), stop: Notify::new() }
    }

    /// When the engine was made, in seconds since the Unix epoch.
    pub fn started(&self) -> u64 {
        self.started
    }

    /// Ask whoever serves this engine to stop ([`Lifecycle::stop_requested`]).
    /// The request is remembered: it is seen even by one who starts
    /// listening for it later.
    pub fn request_stop(&self) {
        self.stopping.store(true, Ordering::Release);
        self.stop.notify_waiters();
    }

    /// Whether [`request_stop`](Lifecycle::request_stop) has been called.
    pub fn stopping(&self) -> bool {
        self.stopping.load(Ordering::Acquire)
    }

    /// Completes once [`request_stop`](Lifecycle::request_stop) has been
    /// called, before or after this.
    pub async fn stop_requested(&self) {
        loop {
            // Registered before looking, so a request in between is seen.
            let asked = self.stop.notified();
            tokio::pin!(asked);
            asked.as_mut().enable();
            if self.stopping() {
                return;
            }
            asked.await;
        }
    }
}

/// Run `work`, which may keep the thread for long (a snapshot, an fsync),
/// without keeping a runtime's worker from its other connections.
fn off_worker<T>(work: impl FnOnce() -> T) -> T {
    let on_worker = tokio::runtime::Handle::try_current()
        .is_ok_and(|runtime| runtime.runtime_flavor() == tokio::runtime::RuntimeFlavor::MultiThread);
    if on_worker {
        tokio::task::block_in_place(work)
    } else {
        work()
    }
}

/// Whether the command was sent by a connection on its own, or is run where
/// nothing may wait and no lock may be taken: by `EXEC`, or by an engine
/// with no connection.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Sent {
    Alone,
    Queued,
}

/// These commands as an engine answers them by itself (`name` in upper
/// case; `None` if it is not one of them): what `EXEC` and a script get,
/// neither of which waits. A connection's own are the server's.
pub(crate) fn dispatch(engine: &Engine, name: &[u8], args: &[Bytes], now: u64) -> Option<Reply> {
    Some(match name {
        b"SAVE" => save(engine, args),
        b"BGSAVE" => bgsave(engine, args, Sent::Queued),
        b"BGREWRITEAOF" => bgrewriteaof(engine, args, Sent::Queued),
        b"LASTSAVE" => lastsave(engine, args),
        b"WAIT" => Wait::parse(args, now).and_then(|_| {
            if engine.replication().is_replica() {
                return Err(Resp::error(crate::replication::WAIT_ON_REPLICA_ERROR));
            }
            let off = engine.replication().master_offset();
            Ok(Resp::Integer(engine.replication().count_acks(off) as i64))
        }),
        b"WAITAOF" => WaitAof::parse(engine, args, now).and_then(|wait| {
            if engine.replication().is_replica() {
                return Err(Resp::error(crate::replication::WAITAOF_ON_REPLICA_ERROR));
            }
            let off = engine.replication().master_offset();
            let acked = engine.replication().count_acks(off) as i64;
            Ok(wait.reply_with_replicas(engine, acked))
        }),
        // There is no connection to close: the answer says it was heard.
        b"SHUTDOWN" => shutdown(engine, args).map(|()| Resp::ok()),
        _ => return None,
    })
}

/// `SAVE`: write a snapshot now, and answer once it is on disk.
pub(crate) fn save(engine: &Engine, args: &[Bytes]) -> Reply {
    if !args.is_empty() {
        return Err(wrong_arity("save"));
    }
    let journal = engine.journal().ok_or_else(|| Resp::error(NOT_PERSISTENT))?;
    if journal.saving() {
        return Err(Resp::error(SAVE_IN_PROGRESS));
    }
    match off_worker(|| journal.snapshot(engine.store())) {
        Ok(_) => Ok(Resp::ok()),
        Err(error) => {
            tracing::error!(%error, "SAVE could not write the snapshot");
            Err(Resp::error(format!("ERR the snapshot could not be written: {error}")))
        }
    }
}

/// Ask the snapshot thread for a snapshot. A connection's own command falls
/// back on taking it itself where there is no such thread; a queued one
/// cannot (it may hold shards), and is refused.
fn snapshot_in_background(engine: &Engine, sent: Sent, busy: &str) -> Result<(), Resp> {
    let journal = engine.journal().ok_or_else(|| Resp::error(NOT_PERSISTENT))?;
    if journal.saving() {
        return Err(Resp::error(busy));
    }
    if journal.request_snapshot() {
        return Ok(());
    }
    if sent == Sent::Queued {
        return Err(Resp::error("ERR no snapshot thread is running to save in the background"));
    }
    off_worker(|| journal.snapshot(engine.store())).map(drop).map_err(|error| {
        tracing::error!(%error, "the snapshot could not be written");
        Resp::error(format!("ERR the snapshot could not be written: {error}"))
    })
}

/// `BGSAVE [SCHEDULE]`.
pub(crate) fn bgsave(engine: &Engine, args: &[Bytes], sent: Sent) -> Reply {
    match args {
        [] => {}
        [schedule] if schedule.eq_ignore_ascii_case(b"SCHEDULE") => {}
        _ => return Err(Resp::error(SYNTAX)),
    }
    snapshot_in_background(engine, sent, SAVE_IN_PROGRESS)?;
    Ok(Resp::simple(match sent {
        Sent::Alone => "Background saving started",
        Sent::Queued => "Background saving scheduled",
    }))
}

/// `BGREWRITEAOF`: compacting the log is taking a snapshot.
pub(crate) fn bgrewriteaof(engine: &Engine, args: &[Bytes], sent: Sent) -> Reply {
    if !args.is_empty() {
        return Err(wrong_arity("bgrewriteaof"));
    }
    snapshot_in_background(engine, sent, REWRITE_IN_PROGRESS)?;
    Ok(Resp::simple(match sent {
        Sent::Alone => "Background append only file rewriting started",
        Sent::Queued => "Background append only file rewriting scheduled",
    }))
}

/// `LASTSAVE`: when the last snapshot was written, or the server started.
fn lastsave(engine: &Engine, args: &[Bytes]) -> Reply {
    if !args.is_empty() {
        return Err(wrong_arity("lastsave"));
    }
    let at = engine.journal().map_or(engine.lifecycle().started(), |journal| journal.last_save());
    Ok(Resp::Integer(i64::try_from(at).unwrap_or(i64::MAX)))
}

/// The timeout of `WAIT` and `WAITAOF`, in milliseconds (0: for ever),
/// refused as the reference refuses it.
fn timeout(text: &[u8], now: u64) -> Result<u64, Resp> {
    let timeout = parse_i64(text)
        .ok_or_else(|| Resp::error("ERR timeout is not an integer or out of range"))?;
    let Ok(wait) = u64::try_from(timeout) else {
        return Err(Resp::error("ERR timeout is negative"));
    };
    // The reference adds it to its clock, which is a signed 64-bit one.
    let ends = i64::try_from(now).ok().and_then(|now| now.checked_add(timeout));
    if ends.is_none() {
        return Err(Resp::error("ERR timeout is out of range"));
    }
    Ok(wait)
}

/// How many replicas the reference would wait for: it keeps the number in an
/// `int`, and waits when that is positive.
fn requested_replicas(replicas: i64) -> usize {
    let n = replicas as i32;
    if n > 0 { n as usize } else { 0 }
}

/// `WAIT numreplicas timeout`, checked.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct Wait {
    /// Whether the command asks for at least one replica.
    pub(crate) waits: bool,
    /// Number of replicas requested (0 if non-positive in 32-bit signed range).
    pub(crate) numreplicas: usize,
    /// In milliseconds; 0 is for ever.
    pub(crate) timeout: u64,
}

impl Wait {
    /// `args` are the command's arguments, `now` the clock in milliseconds.
    pub(crate) fn parse(args: &[Bytes], now: u64) -> Result<Wait, Resp> {
        let [replicas, wait] = args else {
            return Err(wrong_arity("wait"));
        };
        let replicas = parse_i64(replicas).ok_or_else(|| Resp::error(NOT_INTEGER))?;
        let timeout = timeout(wait, now)?;
        let numreplicas = requested_replicas(replicas);
        Ok(Wait { waits: numreplicas > 0, numreplicas, timeout })
    }
}

/// `WAITAOF numlocal numreplicas timeout`, checked.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct WaitAof {
    /// As [`Wait::waits`].
    pub(crate) waits: bool,
    /// As [`Wait::numreplicas`].
    pub(crate) numreplicas: usize,
    /// As [`Wait::timeout`].
    pub(crate) timeout: u64,
}

impl WaitAof {
    /// `args` are the command's arguments, `now` the clock in milliseconds.
    /// The checks are the reference's, in its order.
    pub(crate) fn parse(engine: &Engine, args: &[Bytes], now: u64) -> Result<WaitAof, Resp> {
        let [local, replicas, wait] = args else {
            return Err(wrong_arity("waitaof"));
        };
        let local = parse_i64(local).ok_or_else(|| Resp::error(NOT_INTEGER))?;
        if !(0..=1).contains(&local) {
            return Err(Resp::error("ERR value is out of range, value must between 0 and 1"));
        }
        let replicas = parse_i64(replicas)
            .filter(|replicas| *replicas >= 0)
            .ok_or_else(|| Resp::error("ERR value is out of range, must be positive"))?;
        let timeout = timeout(wait, now)?;
        if local == 1 && engine.journal().is_none() {
            return Err(Resp::error(
                "ERR WAITAOF cannot be used when numlocal is set but appendonly is disabled.",
            ));
        }
        let numreplicas = requested_replicas(replicas);
        Ok(WaitAof { waits: numreplicas > 0, numreplicas, timeout })
    }

    /// Sync the local WAL if persistence is enabled and return `1` or `0`.
    pub(crate) fn sync_local(&self, engine: &Engine) -> i64 {
        match engine.journal() {
            None => 0,
            Some(journal) => {
                if let Err(error) = off_worker(|| journal.dir().wal().sync()) {
                    journal::fail_stop("write-ahead log", &error);
                }
                1
            }
        }
    }

    /// The answer `[local, replicas]`, fsyncing the local log first if enabled.
    pub(crate) fn reply_with_replicas(&self, engine: &Engine, replicas: i64) -> Resp {
        let local = self.sync_local(engine);
        Resp::Array(vec![Resp::Integer(local), Resp::Integer(replicas)])
    }
}

/// `SHUTDOWN`'s arguments.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
struct Shutdown {
    save: bool,
    nosave: bool,
    now: bool,
    force: bool,
    abort: bool,
}

impl Shutdown {
    fn parse(args: &[Bytes]) -> Result<Shutdown, Resp> {
        let mut how = Shutdown::default();
        for arg in args {
            let is = |word: &[u8]| arg.eq_ignore_ascii_case(word);
            if is(b"NOSAVE") {
                how.nosave = true;
            } else if is(b"SAVE") {
                how.save = true;
            } else if is(b"NOW") {
                how.now = true;
            } else if is(b"FORCE") {
                how.force = true;
            } else if is(b"ABORT") {
                how.abort = true;
            } else {
                return Err(Resp::error(SYNTAX));
            }
        }
        let others = how.save || how.nosave || how.force || how.now;
        if (how.abort && others) || (how.save && how.nosave) {
            return Err(Resp::error(SYNTAX));
        }
        Ok(how)
    }
}

/// Stop the process at once, for `SHUTDOWN NOSAVE` on a server that a
/// script keeps busy. The orderly way (every connection finishes its
/// command, then the log is closed) would wait for the script, which may
/// never end; and going on without waiting would close the log under a
/// script that may yet end and be answered for writes nobody kept.
///
/// What was acknowledged is safe: the log is fsynced here, and a record is
/// acknowledged only once it is at least written to the file, which
/// outlives the process. What was not acknowledged may or may not be kept,
/// as when the process is killed. A failed fsync stops the server too, the
/// other way ([`journal::fail_stop`]).
fn exit_now(engine: &Engine) -> ! {
    if let Some(journal) = engine.journal() {
        if let Err(error) = journal.dir().wal().sync() {
            journal::fail_stop("write-ahead log", &error);
        }
    }
    tracing::info!("received SHUTDOWN NOSAVE while a script is running: stopping at once");
    std::process::exit(0)
}

/// `SHUTDOWN [NOSAVE|SAVE] [NOW] [FORCE] [ABORT]`: save as the arguments
/// say, then ask the server to stop ([`Lifecycle::request_stop`]). `Ok`
/// means it will; the connection that asked is then closed with no reply.
pub(crate) fn shutdown(engine: &Engine, args: &[Bytes]) -> Result<(), Resp> {
    let how = Shutdown::parse(args)?;
    if how.abort {
        return Err(Resp::error("ERR No shutdown in progress."));
    }
    if let Some(busy) = engine.scripting().busy() {
        if !how.nosave {
            // The script holds every shard: nothing can be saved until it
            // ends.
            return Err(Resp::error(busy));
        }
        exit_now(engine);
    }
    if !how.now {
        off_worker(|| engine.replication().flush_replicas_for_shutdown());
    }
    let saved = match engine.journal() {
        Some(journal) if !how.nosave => off_worker(|| journal.snapshot(engine.store())).map(drop),
        None if how.save => Err(io::Error::other("there is no data directory to save to (see --dir)")),
        _ => Ok(()),
    };
    if let Err(error) = saved {
        if !how.force {
            tracing::error!(%error, "SHUTDOWN could not save, so the server keeps running");
            return Err(Resp::error("ERR Errors trying to SHUTDOWN. Check logs."));
        }
        tracing::warn!(%error, "SHUTDOWN FORCE: could not save, shutting down all the same");
    }
    tracing::info!("received SHUTDOWN, shutting down");
    engine.lifecycle().request_stop();
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::commands::testutil::{engine, run};
    use crate::journal::Journal;
    use crate::persist::FsyncPolicy;
    use crate::store::Store;
    use std::sync::Arc;

    fn error(text: &str) -> Resp {
        Resp::error(text)
    }

    #[test]
    fn nothing_is_saved_without_a_data_directory() {
        let e = engine();
        for line in ["SAVE", "BGSAVE", "BGSAVE SCHEDULE", "BGREWRITEAOF"] {
            assert_eq!(run(&e, line), error(NOT_PERSISTENT), "{line}");
        }
        // The arguments are checked first, as on the reference.
        assert_eq!(run(&e, "SAVE x"), error("ERR wrong number of arguments for 'save' command"));
        assert_eq!(run(&e, "BGSAVE x"), error(SYNTAX));
        assert_eq!(run(&e, "BGSAVE SCHEDULE x"), error(SYNTAX));
        assert_eq!(
            run(&e, "BGREWRITEAOF x"),
            error("ERR wrong number of arguments for 'bgrewriteaof' command")
        );
        assert_eq!(run(&e, "LASTSAVE x"), error("ERR wrong number of arguments for 'lastsave' command"));
        let started = i64::try_from(e.lifecycle().started()).unwrap();
        assert_eq!(run(&e, "LASTSAVE"), Resp::Integer(started));
        let now = SystemTime::now().duration_since(UNIX_EPOCH).unwrap().as_secs() as i64;
        assert!((now - 5..=now).contains(&started), "{started} is not about {now}");
    }

    #[test]
    fn wait_answers_as_a_server_without_replicas() {
        let e = engine();
        for line in ["WAIT 0 0", "WAIT 1 10", "WAIT -1 0", "WAIT 9223372036854775807 0", "WAIT 2147483648 5"] {
            assert_eq!(run(&e, line), Resp::Integer(0), "{line}");
        }
        for (line, reply) in [
            ("WAIT", "ERR wrong number of arguments for 'wait' command"),
            ("WAIT 0", "ERR wrong number of arguments for 'wait' command"),
            ("WAIT 0 0 0", "ERR wrong number of arguments for 'wait' command"),
            ("WAIT a 0", NOT_INTEGER),
            ("WAIT +1 0", NOT_INTEGER),
            ("WAIT a -1", NOT_INTEGER),
            ("WAIT 99999999999999999999 0", NOT_INTEGER),
            ("WAIT 0 a", "ERR timeout is not an integer or out of range"),
            ("WAIT 0 1.5", "ERR timeout is not an integer or out of range"),
            ("WAIT 0 -1", "ERR timeout is negative"),
            ("WAIT 0 9223372036854775807", "ERR timeout is out of range"),
        ] {
            assert_eq!(run(&e, line), error(reply), "{line}");
        }
    }

    #[test]
    fn the_number_of_replicas_is_read_as_the_reference_reads_it() {
        let waits = |line: &str| {
            let args: Vec<Bytes> = line.split(' ').map(|part| Bytes::copy_from_slice(part.as_bytes())).collect();
            Wait::parse(&args, 1_000).unwrap().waits
        };
        assert!(waits("1 0"));
        assert!(waits("2147483647 0"));
        assert!(waits("4294967297 0"));
        assert!(!waits("0 0"));
        assert!(!waits("-1 0"));
        assert!(!waits("2147483648 0"));
        assert!(!waits("4294967296 0"));
        assert!(!waits("9223372036854775807 0"));
        assert!(!waits("-9223372036854775808 0"));
    }

    #[test]
    fn waitaof_checks_its_arguments_in_the_reference_order() {
        let e = engine();
        let nothing = Resp::Array(vec![Resp::Integer(0), Resp::Integer(0)]);
        for line in ["WAITAOF 0 0 0", "WAITAOF 0 1 10", "WAITAOF 0 2147483648 1"] {
            assert_eq!(run(&e, line), nothing, "{line}");
        }
        let range = "ERR value is out of range, value must between 0 and 1";
        let positive = "ERR value is out of range, must be positive";
        let off = "ERR WAITAOF cannot be used when numlocal is set but appendonly is disabled.";
        for (line, reply) in [
            ("WAITAOF 0 0", "ERR wrong number of arguments for 'waitaof' command"),
            ("WAITAOF 0 0 0 0", "ERR wrong number of arguments for 'waitaof' command"),
            ("WAITAOF a 0 0", NOT_INTEGER),
            ("WAITAOF a b c", NOT_INTEGER),
            ("WAITAOF +0 +0 +0", NOT_INTEGER),
            ("WAITAOF 2 0 0", range),
            ("WAITAOF -1 0 0", range),
            ("WAITAOF 2 a b", range),
            ("WAITAOF 0 a 0", positive),
            ("WAITAOF 0 -1 0", positive),
            ("WAITAOF 1 a b", positive),
            ("WAITAOF 0 0 a", "ERR timeout is not an integer or out of range"),
            ("WAITAOF 1 0 a", "ERR timeout is not an integer or out of range"),
            ("WAITAOF 0 0 -1", "ERR timeout is negative"),
            ("WAITAOF 0 0 9223372036854775807", "ERR timeout is out of range"),
            ("WAITAOF 1 0 0", off),
            ("WAITAOF 1 1 0", off),
        ] {
            assert_eq!(run(&e, line), error(reply), "{line}");
        }
    }

    #[test]
    fn shutdown_checks_its_arguments_and_asks_the_server_to_stop() {
        let e = engine();
        for line in [
            "SHUTDOWN bogus",
            "SHUTDOWN NOSAVE SAVE",
            "SHUTDOWN ABORT NOW",
            "SHUTDOWN NOW ABORT",
            "SHUTDOWN SAVE SAVE x",
            "SHUTDOWN NOSAVE NOSAVE ABORT",
        ] {
            assert_eq!(run(&e, line), error(SYNTAX), "{line}");
        }
        assert_eq!(run(&e, "SHUTDOWN ABORT"), error("ERR No shutdown in progress."));
        assert_eq!(run(&e, "shutdown abort abort"), error("ERR No shutdown in progress."));
        // Nowhere to save to: refused, unless forced.
        assert_eq!(run(&e, "SHUTDOWN SAVE"), error("ERR Errors trying to SHUTDOWN. Check logs."));
        assert!(!e.lifecycle().stopping());
        assert_eq!(run(&e, "SHUTDOWN SAVE FORCE"), Resp::ok());
        assert!(e.lifecycle().stopping());

        for line in ["SHUTDOWN", "SHUTDOWN NOSAVE", "shutdown now nosave force"] {
            let e = engine();
            assert_eq!(run(&e, line), Resp::ok(), "{line}");
            assert!(e.lifecycle().stopping(), "{line}");
        }
    }

    #[tokio::test]
    async fn a_request_to_stop_is_seen_whenever_it_is_waited_for() {
        let life = Lifecycle::new();
        life.request_stop();
        life.stop_requested().await;
        life.stop_requested().await;

        let life = Arc::new(Lifecycle::new());
        let waiting = tokio::spawn({
            let life = Arc::clone(&life);
            async move { life.stop_requested().await }
        });
        tokio::task::yield_now().await;
        assert!(!waiting.is_finished());
        life.request_stop();
        waiting.await.unwrap();
    }

    /// A directory under the system's temporary one, removed when dropped.
    struct TempDir(std::path::PathBuf);

    impl TempDir {
        fn new(tag: &str) -> TempDir {
            let dir = std::env::temp_dir().join(format!("cachyon-persistence-{tag}-{}", std::process::id()));
            let _ = std::fs::remove_dir_all(&dir);
            TempDir(dir)
        }
    }

    impl Drop for TempDir {
        fn drop(&mut self) {
            let _ = std::fs::remove_dir_all(&self.0);
        }
    }

    fn journaled(dir: &TempDir) -> (Arc<Engine>, Arc<Journal>) {
        let mut engine = Engine::new(Store::new(4));
        let (journal, _) = Journal::open(&engine, &dir.0, FsyncPolicy::EverySec, 0).unwrap();
        engine.set_journal(Arc::clone(&journal));
        (Arc::new(engine), journal)
    }

    #[test]
    fn save_writes_a_snapshot_that_a_restart_loads() {
        let dir = TempDir::new("save");
        {
            let (e, journal) = journaled(&dir);
            assert_eq!(run(&e, "SET k v"), Resp::ok());
            assert_eq!(run(&e, "RPUSH l a b c"), Resp::Integer(3));
            assert!(!crate::persist::snapshot_path(&dir.0).exists());
            assert_eq!(run(&e, "SAVE"), Resp::ok());
            assert!(crate::persist::snapshot_path(&dir.0).exists());
            assert_eq!(run(&e, "LASTSAVE"), Resp::Integer(journal.last_save() as i64));
            assert_eq!(run(&e, "WAITAOF 1 0 0"), Resp::Array(vec![Resp::Integer(1), Resp::Integer(0)]));
            assert_eq!(run(&e, "WAITAOF 0 0 0"), Resp::Array(vec![Resp::Integer(1), Resp::Integer(0)]));
            // No snapshot thread was started: a queued BGSAVE has nobody
            // to ask.
            assert!(matches!(run(&e, "BGSAVE"), Resp::Error(_)));
            assert_eq!(run(&e, "SET after save"), Resp::ok());
            journal.close().unwrap();
        }
        let (e, journal) = journaled(&dir);
        assert_eq!(run(&e, "GET k"), Resp::Bulk(Bytes::from("v")));
        assert_eq!(run(&e, "LLEN l"), Resp::Integer(3));
        assert_eq!(run(&e, "GET after"), Resp::Bulk(Bytes::from("save")));
        journal.close().unwrap();
    }

    #[test]
    fn bgsave_asks_the_snapshot_thread() {
        let dir = TempDir::new("bgsave");
        let (e, journal) = journaled(&dir);
        journal.start(Arc::clone(&e)).unwrap();
        assert_eq!(run(&e, "SET k v"), Resp::ok());
        assert_eq!(bgsave(&e, &[], Sent::Alone), Ok(Resp::simple("Background saving started")));
        let wait_until_saved = || {
            let deadline = std::time::Instant::now() + std::time::Duration::from_secs(10);
            while journal.saving() {
                assert!(std::time::Instant::now() < deadline, "the snapshot was never written");
                std::thread::sleep(std::time::Duration::from_millis(5));
            }
        };
        wait_until_saved();
        assert!(crate::persist::snapshot_path(&dir.0).exists());
        std::fs::remove_file(crate::persist::snapshot_path(&dir.0)).unwrap();
        assert_eq!(run(&e, "BGREWRITEAOF"), Resp::simple("Background append only file rewriting scheduled"));
        wait_until_saved();
        assert!(crate::persist::snapshot_path(&dir.0).exists());
        assert_eq!(run(&e, "BGSAVE SCHEDULE"), Resp::simple("Background saving scheduled"));
        wait_until_saved();
        // With the log shut, there is nobody to ask any more.
        journal.close().unwrap();
        assert!(!journal.request_snapshot());
    }

    #[test]
    fn shutdown_saves_unless_told_not_to() {
        for (line, saved) in [("SHUTDOWN", true), ("SHUTDOWN SAVE", true), ("SHUTDOWN NOSAVE", false)] {
            let dir = TempDir::new("shutdown");
            let (e, journal) = journaled(&dir);
            assert_eq!(run(&e, "SET k v"), Resp::ok());
            assert_eq!(run(&e, line), Resp::ok(), "{line}");
            assert!(e.lifecycle().stopping(), "{line}");
            assert_eq!(crate::persist::snapshot_path(&dir.0).exists(), saved, "{line}");
            journal.close().unwrap();
        }
    }
}
