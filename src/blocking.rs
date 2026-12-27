//! Commands that wait: `BLPOP`, `BRPOP`, `BLMOVE`, `BRPOPLPUSH`, `BLMPOP`,
//! `BLMOVEM`, `BZPOPMIN`, `BZPOPMAX`, `BZMPOP`, `BZMOVE`, and `XREAD` and
//! `XREADGROUP` with `BLOCK`.
//!
//! # A blocking command is its plain command, run again
//!
//! Each of these is written like any other command (in
//! [`crate::commands`]): it does its work if it can, and if it finds
//! nothing it answers what it answers where it may not wait (inside `EXEC`,
//! or from an engine with no connection) and says, with [`would_block`],
//! that it would rather have waited. Only [`Engine::block`], which the
//! server calls for a connection that may wait, listens to that: it then
//! lists the connection as a [`Waiter`] under each of the command's keys.
//!
//! A waiter is served the way Redis serves it: by running its command
//! again, from the top, when one of its keys has been given something. So a
//! waiter on several keys takes the first of them, in its own order, that
//! has data, whichever was written first; a `BLMOVE` whose destination has
//! become something else fails as `LMOVE` would; an `XREADGROUP` whose
//! stream or group is gone is told so.
//!
//! # Who serves, and when
//!
//! The command that gave the key something does, on its own thread, after
//! it has released its locks and before its client is answered
//! ([`Engine::serve_blocked`], called by every entry point of the engine).
//! By the time `RPUSH` is answered the waiter has its element and the list
//! is as the waiter left it, as on Redis, where both happen in one step of
//! the event loop. A transaction serves once, after `EXEC` has run all of
//! it, so a key pushed to and emptied again by the same transaction serves
//! nobody.
//!
//! Under its locks a writer only notes the key ([`Shard::signal`]: a key in
//! a list of its thread). Afterwards, for each such key in turn, it takes
//! the waiters on it first come first, for as long as the key holds
//! something for the next of them, and for each locks the shards of *that
//! waiter's* keys and runs its command there. A waiter that still finds
//! nothing keeps its place in its queues, as on Redis, and is not tried
//! again for that signal. Serving one waiter may make another key ready
//! (`BLMOVE` pushes), which is served in the same loop.
//!
//! A waiter is queued under the keys it waits for, which for a command that
//! moves (`BLMOVE`, `BRPOPLPUSH`, `BLMOVEM`, `BZMOVE`) is the source alone:
//! nothing done to the destination wakes it.
//!
//! As on Redis, a key is worth a look when it is created, set over or
//! pushed to, and a waiter is tried only if the key now holds its type:
//! `SET` over a key leaves a `BLPOP` on it blocked. `XREADGROUP` alone is
//! also tried when the key is gone or holds something else, and fails
//! then.
//!
//! # Databases
//!
//! A waiter waits in the database its connection had selected when it sent
//! the command, and is queued under its keys in that database alone
//! (`Waiter::db`): a push to a key of the same name in another
//! database does not signal it, and whoever serves it runs its command in
//! its database, whichever database the server's own connection is in. A
//! key that `MOVE` or `SWAPDB` brings into a database is signalled there
//! like one that is created, and those waiting for it are served.
//!
//! # Locks
//!
//! The order is: **the shards of the waiter's keys, ascending; then the
//! journal.** Nothing else is ever taken with them, and no shard lock is
//! held while a reply is handed to a connection.
//!
//! * A waiter's command and its place in the queues are one step under the
//!   locks of all its keys ([`Store::hold`], the mechanism of `EXEC`): the
//!   first try and the listing; each later try and, if it is served, the
//!   removal; and [`Engine::unblock`], which takes a waiter out for a
//!   timeout, `CLIENT UNBLOCK`, `CLIENT KILL` or a connection that went
//!   away. A push signals under the lock of its key's shard. So a push and
//!   the start of a wait cannot miss each other: either the try sees what
//!   was pushed, or the push sees the waiter and its thread looks again.
//! * A connection's note of the waiter it is blocked as (the server's, for
//!   `CLIENT LIST` and `CLIENT UNBLOCK`) is a lock of its own, taken under
//!   the shards when the waiter is listed and otherwise alone; nobody locks
//!   a shard while holding it.
//! * [`Waiter::done`] changes only under those locks, and whoever sets it
//!   owes the connection its one answer: a serve calls the waiter's `wake`
//!   (the server's: a message in the connection's mailbox, which never
//!   blocks), after the locks are released; a caller of `unblock` that got
//!   `true` answers in its own way.
//! * The journal record of a served waiter is written under the same hold,
//!   as a transaction's is, so the log has the push before the pop and the
//!   pop before anything later on those keys. What is logged is the plain
//!   command that did the work (`LPOP key`, `LMOVE ...`, the stream
//!   records), never the blocking one.
//!
//! A thread never serves while it holds anything: `serve_blocked` runs
//! after the command's guards, its hold and its journal record are gone.
//!
//! [`Shard::signal`]: crate::store::Shard::signal
//! [`Store::hold`]: crate::store::Store::hold

use crate::commands::command;
use crate::commands::owned;
use crate::commands::streams::{self, ReadRequest};
use crate::engine::{Engine, Reply};
use crate::persist::Ticket;
use crate::resp::{ProtocolScope, Resp};
use crate::store::{now_ms, take_ready};
use crate::transaction::Running;
use crate::value::ValueRef;
use bytes::Bytes;
use parking_lot::Mutex;
use std::cell::Cell;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;

/// What a served connection is handed: the reply to its command, and the
/// journal ticket to wait for before sending it. Called with no lock held;
/// must not block.
pub(crate) type Wake = Box<dyn Fn(Resp, Option<Ticket>) + Send + Sync>;

/// The type a key must hold for a waiter on it to be tried.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Kind {
    List,
    ZSet,
    Stream,
}

/// How a command waits.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
struct Waits {
    kind: Kind,
    /// It is also tried when its key is missing or of another type
    /// (`XREADGROUP`, which then fails).
    on_missing: bool,
    /// It waits for its first key alone; its second is where it moves what
    /// it takes (`BLMOVE`), and nothing done to that wakes it.
    source_only: bool,
}

impl Kind {
    /// How `name` waits; `None` if it never does.
    fn of(name: &[u8]) -> Option<Waits> {
        let mut buffer = [0u8; 12];
        let upper = buffer.get_mut(..name.len())?;
        upper.copy_from_slice(name);
        upper.make_ascii_uppercase();
        let waits = |kind, on_missing, source_only| Waits { kind, on_missing, source_only };
        Some(match &*upper {
            b"BLPOP" | b"BRPOP" | b"BLMPOP" => waits(Kind::List, false, false),
            b"BLMOVE" | b"BRPOPLPUSH" | b"BLMOVEM" => waits(Kind::List, false, true),
            b"BZPOPMIN" | b"BZPOPMAX" | b"BZMPOP" => waits(Kind::ZSet, false, false),
            b"BZMOVE" => waits(Kind::ZSet, false, true),
            b"XREAD" => waits(Kind::Stream, false, false),
            b"XREADGROUP" => waits(Kind::Stream, true, false),
            _ => return None,
        })
    }

    /// The kind of waiter `value` can serve, if any.
    fn held_by(value: &ValueRef<'_>) -> Option<Kind> {
        match value {
            ValueRef::List(_) => Some(Kind::List),
            ValueRef::ZSet(_) => Some(Kind::ZSet),
            ValueRef::Stream(_) => Some(Kind::Stream),
            _ => None,
        }
    }
}

/// Whether `name` is a command that may wait. (`XREAD` and `XREADGROUP`
/// only do with `BLOCK`, which [`Engine::block`] finds out.)
pub(crate) fn may_block(name: &[u8]) -> bool {
    Kind::of(name).is_some()
}

/// A connection blocked in a command. See the module documentation.
pub(crate) struct Waiter {
    /// The database the command was sent in, and waits in.
    db: u32,
    /// The command, name and all, in allocations of its own.
    args: Vec<Bytes>,
    /// The keys of the command, each once, in the command's order: what is
    /// locked to run it.
    keys: Vec<Bytes>,
    /// How many of them, from the first, it waits for: all, or only the
    /// source of a command that moves.
    waited: usize,
    kind: Kind,
    /// Tried even when the key that became ready is gone or retyped.
    on_missing: bool,
    /// Whether the connection speaks RESP3 (see [`crate::resp::for_resp3`]).
    resp3: bool,
    /// For `XREAD` and `XREADGROUP`: the request, which remembers what the
    /// first try made of `$`. Locked only under the hold of the keys.
    request: Mutex<Option<ReadRequest>>,
    /// Served or taken out. Changed only under the locks of all the keys'
    /// shards.
    done: AtomicBool,
    /// Someone means to take it out ([`Waiter::revoke`]) and has not been
    /// able to lock yet: it is no longer served.
    revoked: AtomicBool,
    wake: Wake,
    /// What the connection is answered when the wait ends with nothing, if
    /// that is not the null array of the commands that wait for a key: see
    /// [`Engine::wait_for_nothing`].
    nothing: Option<Resp>,
}

impl Waiter {
    /// The name of the command, as the client sent it.
    pub(crate) fn command(&self) -> &[u8] {
        &self.args[0]
    }

    /// The whole command, name first.
    pub(crate) fn args(&self) -> &[Bytes] {
        &self.args
    }

    /// The keys it is queued under.
    fn waited_keys(&self) -> &[Bytes] {
        &self.keys[..self.waited]
    }

    /// Whether it is tried even when the key that was signalled is gone or
    /// holds another type (`XREADGROUP`, which then fails).
    pub(crate) fn tried_anyway(&self) -> bool {
        self.on_missing
    }

    /// Keep this waiter from being served from now on, without a lock: for
    /// one who will [`Engine::unblock`] it but cannot lock yet (`CLIENT
    /// UNBLOCK` inside `EXEC`, whose thread holds shards).
    pub(crate) fn revoke(&self) {
        self.revoked.store(true, Ordering::Release);
    }

    /// What the connection is answered when the wait ends with nothing: its
    /// time ran out, or `CLIENT UNBLOCK` ended it.
    pub(crate) fn timeout_reply(&self) -> Resp {
        self.nothing.clone().unwrap_or(Resp::NullArray)
    }
}

impl std::fmt::Debug for Waiter {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Waiter").field("args", &self.args).field("done", &self.done).finish()
    }
}

/// What [`Engine::block`] made of a command.
pub(crate) enum Attempt {
    /// It ran: the reply, and the ticket to wait for before sending it.
    Done(Resp, Option<Ticket>),
    /// It found nothing and waits, for `timeout` milliseconds (0: for as
    /// long as it takes). The caller owes the waiter an
    /// [`Engine::unblock`] unless its `wake` is called first.
    Blocked { waiter: Arc<Waiter>, timeout: u64 },
}

thread_local! {
    /// Set by a command that found nothing and would wait: for how many
    /// milliseconds (0: for ever).
    static WOULD_BLOCK: Cell<Option<u64>> = const { Cell::new(None) };
}

/// For a blocking command that found nothing: note that it would wait
/// `timeout` milliseconds (0: for ever), and answer `reply`, which is what
/// its client gets where it cannot wait (inside `EXEC`).
pub(crate) fn would_block(timeout: u64, reply: Resp) -> Reply {
    WOULD_BLOCK.set(Some(timeout));
    Ok(reply)
}

/// The timeout of `BLPOP` and the like: seconds, as C's `strtold` reads
/// them, turned into milliseconds rounded up; 0 waits for ever. Refused as
/// Redis refuses it: when it is not a number, is negative, or is more
/// milliseconds than a signed 64-bit clock has left.
///
/// (Redis counts that clock from when the machine started, so the last few
/// days' worth of representable timeouts are refused there and how many
/// depends on its uptime; here the clock is the server's own uptime.)
pub(crate) fn parse_timeout(text: &[u8]) -> Result<u64, Resp> {
    static STARTED: std::sync::LazyLock<std::time::Instant> =
        std::sync::LazyLock::new(std::time::Instant::now);
    let uptime = u64::try_from(STARTED.elapsed().as_millis()).unwrap_or(u64::MAX);
    timeout_millis(text, uptime)
}

/// [`parse_timeout`] with the clock reading `clock` milliseconds.
fn timeout_millis(text: &[u8], clock: u64) -> Result<u64, Resp> {
    let out_of_range = || Resp::error("ERR timeout is out of range");
    let (seconds, overflowed) = crate::commands::zsets::strtod(text)
        .ok_or_else(|| Resp::error("ERR timeout is not a float or out of range"))?;
    let below_zero = text.first() == Some(&b'-');
    let millis = if seconds == 0.0 && overflowed {
        // Too small for a double, but not zero: a `long double` keeps it,
        // and rounding up makes a millisecond of it, or of its negative
        // nothing.
        if below_zero { 0.0 } else { 1.0 }
    } else {
        (seconds * 1000.0).ceil()
    };
    if millis < 0.0 {
        return Err(Resp::error("ERR timeout is negative"));
    }
    if millis >= i64::MAX as f64 {
        return Err(out_of_range());
    }
    let millis = millis as u64;
    if millis > (i64::MAX as u64).saturating_sub(clock) {
        return Err(out_of_range());
    }
    Ok(millis)
}

/// One try at a command that may wait.
struct Job<'a> {
    /// The database the command runs in.
    db: u32,
    args: &'a [Bytes],
    request: Option<&'a mut ReadRequest>,
    resp3: bool,
    /// For a waiter that is served: the key that was signalled, which must
    /// hold this (or, if the flag is set, may hold anything or be gone) for
    /// the command to be run at all.
    ready: Option<(&'a Bytes, Kind, bool)>,
}

enum Outcome {
    Reply(Resp),
    /// Nothing there; the command would wait this many milliseconds.
    WouldBlock(u64),
    /// Not run: the key that was signalled does not hold what it waits for.
    Skipped,
}

/// `keys` without its repeats, in order, each in an allocation of its own.
fn distinct(keys: impl Iterator<Item = Bytes>) -> Vec<Bytes> {
    let mut distinct: Vec<Bytes> = Vec::new();
    for key in keys {
        if !distinct.contains(&key) {
            distinct.push(owned(&key));
        }
    }
    distinct
}

impl Engine {
    /// Run `args`, in database `db`, for a connection that can wait: if it
    /// is a blocking command and finds nothing, the connection is listed as waiting on
    /// its keys, with the `wake` that `make_wake` returns (not called
    /// otherwise), and stays so until it is served (`wake` is then called,
    /// once, from another thread) or [`Engine::unblock`] takes it out.
    /// `listed` is called with the waiter as it is listed, before anyone
    /// can serve it, under the locks of its keys: it must take none but a
    /// lock of its own that is never held while a shard is locked.
    ///
    /// `resp3` is the connection's protocol. The caller must not be inside
    /// a transaction: there a blocking command is run like any other and
    /// does not wait.
    pub(crate) fn block(
        &self,
        db: u32,
        args: &[Bytes],
        resp3: bool,
        make_wake: impl FnOnce() -> Wake,
        listed: impl FnOnce(&Arc<Waiter>),
    ) -> Attempt {
        let now = now_ms();
        let plain = || {
            let (reply, ticket) = self.execute_deferred_in(db, args);
            Attempt::Done(reply, ticket)
        };
        let Some(Waits { kind, on_missing, source_only }) = args.first().and_then(|name| Kind::of(name))
        else {
            return plain();
        };
        // A command that cannot say what its keys are is wrong in some way
        // it will report itself, and will not wait.
        let mut owned_args = None;
        let mut request = None;
        let keys = if kind == Kind::Stream {
            let block = |arg: &Bytes| arg.eq_ignore_ascii_case(b"BLOCK");
            if !args.iter().any(block) {
                return plain();
            }
            // The request outlives the command if it waits, so it is made
            // of copies and not of slices of the connection's read buffer.
            let copies: Vec<Bytes> = args.iter().map(|arg| owned(arg)).collect();
            match ReadRequest::parse(on_missing, &copies[1..], now) {
                Err(error) => return Attempt::Done(error, None),
                Ok(parsed) if parsed.block().is_none() => return plain(),
                Ok(parsed) => {
                    let keys = distinct(parsed.keys().cloned());
                    request = Some(parsed);
                    owned_args = Some(copies);
                    keys
                }
            }
        } else {
            let named = command::describe(args).ok().and_then(|row| command::keys(row, args).ok());
            match named {
                Some(keys) if !keys.is_empty() => distinct(keys.into_iter().cloned()),
                _ => return plain(),
            }
        };

        let mut running = self.hold_keys(&keys);
        let mut job = Job { db, args, request: request.as_mut(), resp3, ready: None };
        let attempt = match self.run_held(&mut running, &mut job, now) {
            Outcome::Reply(reply) => Attempt::Done(reply, running.commit()),
            // (Only a waiter that is served is ever skipped.)
            Outcome::Skipped => Attempt::Done(Resp::NullArray, running.commit()),
            Outcome::WouldBlock(timeout) => {
                let waiter = Arc::new(Waiter {
                    db,
                    args: owned_args
                        .unwrap_or_else(|| args.iter().map(|arg| owned(arg)).collect()),
                    waited: if source_only { 1 } else { keys.len() },
                    keys,
                    kind,
                    on_missing,
                    resp3,
                    request: Mutex::new(request),
                    done: AtomicBool::new(false),
                    revoked: AtomicBool::new(false),
                    wake: make_wake(),
                    nothing: None,
                });
                listed(&waiter);
                // Before the shards know: see `Store::count_blocked`.
                self.store().count_blocked(true);
                for key in waiter.waited_keys() {
                    if let Some(shard) = running.hold.shard(db, key) {
                        shard.wait(key, &waiter);
                    }
                }
                // What the try changed all the same (an `XREADGROUP` that
                // made its consumer) is logged; nobody waits for it.
                running.commit();
                Attempt::Blocked { waiter, timeout }
            }
        };
        drop(running);
        // The command may have given another key something (`BLMOVE`).
        self.serve_blocked();
        attempt
    }

    /// List a connection as blocked in `args` (sent in database `db`) for
    /// something no key will ever give it: `WAIT` and `WAITAOF`, which wait
    /// for replicas this server does not have. Nothing serves the waiter;
    /// its wait ends when its time runs out or `CLIENT UNBLOCK` ends it,
    /// with `nothing` for a reply ([`Waiter::timeout_reply`]), or when the
    /// connection goes. The caller owes it an [`Engine::unblock`], as it
    /// does any waiter.
    pub(crate) fn wait_for_nothing(&self, db: u32, args: &[Bytes], nothing: Resp) -> Arc<Waiter> {
        let waiter = Arc::new(Waiter {
            db,
            args: args.iter().map(|arg| owned(arg)).collect(),
            keys: Vec::new(),
            waited: 0,
            kind: Kind::List,
            on_missing: false,
            resp3: false,
            request: Mutex::new(None),
            done: AtomicBool::new(false),
            revoked: AtomicBool::new(false),
            wake: Box::new(|_, _| {}),
            nothing: Some(nothing),
        });
        // Counted as every waiter is, since `unblock` counts it out.
        self.store().count_blocked(true);
        waiter
    }

    /// Take `waiter` out of the queues, if it has not been served or taken
    /// out already. `true` means it was waiting until now and will not be
    /// served: its `wake` is never called, and the caller answers the
    /// connection. `false` means someone else has, or is about to.
    ///
    /// Must not be called by a thread that holds shards (inside `EXEC`):
    /// see [`Waiter::revoke`].
    pub(crate) fn unblock(&self, waiter: &Arc<Waiter>) -> bool {
        let mut locked = self.database(waiter.db).lock_many(&waiter.keys);
        if waiter.done.swap(true, Ordering::AcqRel) {
            return false;
        }
        for key in waiter.waited_keys() {
            locked.shard(key).stop_waiting(key, waiter);
        }
        drop(locked);
        // After the shards have forgotten it: see `Store::count_blocked`.
        self.store().count_blocked(false);
        true
    }

    /// Serve the connections blocked on the keys this thread's commands
    /// have signalled since it last did. Every entry point of the engine
    /// ends with this, once its own locks are released; see the module
    /// documentation.
    #[inline]
    pub(crate) fn serve_blocked(&self) {
        if self.store().has_blocked() {
            self.serve_ready();
        }
    }

    #[cold]
    #[inline(never)]
    fn serve_ready(&self) {
        // Serving may signal further keys, which join the end of the list.
        while let Some((db, key)) = take_ready() {
            // Those tried for this signal and waiting still, in their
            // places: each waiter gets one try.
            let mut tried: Vec<Arc<Waiter>> = Vec::new();
            loop {
                // The next in line that the key now holds something for.
                // Looked up again after each, under the key's lock alone:
                // one push to a list with a thousand waiters looks at the
                // first of them, and at nobody once the list is empty.
                let next = {
                    let mut shard = self.database(db).lock(&key);
                    let holds = shard.get(&key, now_ms()).and_then(|value| Kind::held_by(&value));
                    shard.first_waiter(&key, holds.is_none(), |waiter| {
                        (waiter.on_missing || Some(waiter.kind) == holds)
                            && !tried.iter().any(|other| Arc::ptr_eq(other, waiter))
                    })
                };
                let Some(waiter) = next else {
                    break;
                };
                if !self.serve(&waiter, &key) {
                    tried.push(waiter);
                }
            }
        }
    }

    /// Run `waiter`'s command again because `ready`, one of its keys, was
    /// signalled; hand it the reply if that served it. `false` if it waits
    /// still.
    fn serve(&self, waiter: &Arc<Waiter>, ready: &Bytes) -> bool {
        let now = now_ms();
        let mut running = self.hold_keys(&waiter.keys);
        if waiter.done.load(Ordering::Acquire) {
            return true;
        }
        if waiter.revoked.load(Ordering::Acquire) {
            return false;
        }
        let mut request = waiter.request.lock();
        let mut job = Job {
            db: waiter.db,
            args: &waiter.args,
            request: request.as_mut(),
            resp3: waiter.resp3,
            ready: Some((ready, waiter.kind, waiter.on_missing)),
        };
        let outcome = self.run_held(&mut running, &mut job, now);
        drop(request);
        // One that waits still keeps its place in every queue, as on Redis.
        let Outcome::Reply(reply) = outcome else {
            return false;
        };
        for key in waiter.waited_keys() {
            if let Some(shard) = running.hold.shard(waiter.db, key) {
                shard.stop_waiting(key, waiter);
            }
        }
        waiter.done.store(true, Ordering::Release);
        let ticket = running.commit();
        drop(running);
        self.store().count_blocked(false);
        (waiter.wake)(reply, ticket);
        true
    }

    /// The shards of `keys`, held as a transaction holds its own, with the
    /// record of what is done under them if there is a journal.
    fn hold_keys(&self, keys: &[Bytes]) -> Running<'_> {
        let store = self.store();
        let indexes = keys.iter().map(|key| store.shard_index(key)).collect();
        self.running(store.hold(indexes))
    }

    /// One try at `job` under the hold of its keys.
    fn run_held(&self, running: &mut Running<'_>, job: &mut Job<'_>, now: u64) -> Outcome {
        // The thread may be serving for a connection of the other protocol.
        let _protocol = ProtocolScope::set(job.resp3);
        WOULD_BLOCK.set(None);
        let db = job.db;
        let args = job.args;
        let request = &mut job.request;
        let ready = job.ready;
        let skipped = Cell::new(false);
        let mut run = || {
            if let Some((key, kind, on_missing)) = ready {
                // Looked at inside the step, so that a key found expired
                // here is logged as gone.
                let worth_a_try = match self.database(db).lock(key).get(key, now) {
                    Some(value) => on_missing || Kind::held_by(&value) == Some(kind),
                    None => on_missing,
                };
                if !worth_a_try {
                    skipped.set(true);
                    return Resp::NullArray;
                }
            }
            match request {
                Some(request) => streams::read_or_wait(self.database(db), request, now),
                None => self.dispatch_held(db, args, now),
            }
        };
        let reply = match running.log.as_mut() {
            Some((journal, log)) => journal.step(log, &mut running.hold, db, args, now, run),
            None => run(),
        };
        if skipped.get() {
            return Outcome::Skipped;
        }
        match WOULD_BLOCK.take() {
            Some(timeout) => Outcome::WouldBlock(timeout),
            None => Outcome::Reply(reply),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn timeouts_are_read_as_redis_reads_them() {
        let ok = |text: &str| timeout_millis(text.as_bytes(), 1_000_000);
        let error = |text: &str| match ok(text) {
            Err(Resp::Error(message)) => String::from_utf8_lossy(&message).into_owned(),
            other => panic!("{text}: {other:?}"),
        };
        for (text, millis) in [
            ("0", 0),
            ("1", 1000),
            ("+1", 1000),
            ("1.", 1000),
            (".5", 500),
            ("0.01", 10),
            ("0.0001", 1),
            ("0.0015", 2),
            ("1e2", 100_000),
            ("0x10", 16_000),
            ("0X10", 16_000),
            ("0x1p-2", 250),
            ("-0", 0),
            ("-0.0", 0),
            ("-0.0001", 0),
            ("1e-400", 1),
            ("-1e-400", 0),
            ("1e15", 1_000_000_000_000_000_000),
        ] {
            assert_eq!(ok(text).ok(), Some(millis), "{text}");
        }
        // (To the precision of a double, which is all that such a wait needs.)
        assert!(ok("9223372035000000").is_ok());
        for text in ["", "x", " 1", "1 ", "nan", "NAN", "1e", "0x", "1_0", "1\0"] {
            assert_eq!(error(text), "ERR timeout is not a float or out of range", "{text:?}");
        }
        for text in ["-1", "-0.5", "-inf", "-1e400"] {
            assert_eq!(error(text), "ERR timeout is negative", "{text}");
        }
        for text in
            ["inf", "infinity", "1e400", "1e16", "9223372036854775807", "9223372036854775", "9223372036854775.8"]
        {
            assert_eq!(error(text), "ERR timeout is out of range", "{text}");
        }
    }
}
