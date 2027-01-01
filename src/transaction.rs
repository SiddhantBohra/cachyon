//! Transactions: what `MULTI`/`EXEC` and `WATCH` need from the engine.
//!
//! The queue, the "this transaction has failed" flag and the list of watched
//! keys belong to a connection and live in the server (`server::Client`).
//! The engine provides the three things that need the store:
//!
//! * [`Engine::watch`] and [`Engine::unwatch`], which register a
//!   connection's interest in keys with the shards that own them;
//! * [`Engine::exec`], which runs a queue of commands as one atomic step.
//!
//! # How `EXEC` is atomic
//!
//! Commands lock the shards of their keys themselves, one command at a time,
//! which is no good for a transaction: another client could run between two
//! of its commands. So `EXEC` works out which shards the queued commands
//! name ([`commands::command::shards`], from the reference's key
//! specifications), locks them all first, in ascending order like every
//! multi-key command, and keeps them with [`Store::hold`]; while the hold
//! lasts, the locks the commands ask for are answered from it. Nothing else
//! runs on those shards from the first queued command to the last, and
//! readers that lock several of them (`MGET`) see the transaction's keys
//! before it or after it, never half way.
//!
//! The watched keys' shards are locked along with the rest, so "was a
//! watched key touched?" is answered under the same locks the transaction
//! then runs under: no change can slip in between the check and the first
//! command.
//!
//! With persistence the whole transaction is one log record; see
//! [`crate::journal`], "Transactions".
//!
//! # Databases
//!
//! A key is watched in the database the connection had selected when it
//! sent `WATCH`, and a write to a key of the same name in another database
//! leaves it alone. A queued command runs in the database the connection
//! has selected when its turn comes: `SELECT` is queued like any other
//! command, so the ones after it run in the database it names, and the
//! connection is left there when `EXEC` returns. The connection says which
//! database each command runs in ([`Turn::Run`]), since it is the one that
//! knows. None of this changes which shards are held: a key has the same
//! shard in every database.
//!
//! [`Store::hold`]: crate::store::Store::hold

use crate::commands::command::{self, Shards};
use crate::engine::{wrong_arity, Engine, Reply};
use crate::journal::{transaction_fits, Journal, TransactionLog};
use crate::persist::Ticket;
use crate::pubsub::Kind as PubSubKind;
use crate::resp::Resp;
use crate::scripting::{self, Kind, Outside};
use crate::store::{now_ms, Hold, UnheldShard, Watch};
use bytes::Bytes;
use std::cell::RefCell;
use std::panic::{catch_unwind, resume_unwind, AssertUnwindSafe};

/// One ordered entry in a transaction's or script's replication stream.
/// Keyspace mutations are also written to the on-disk [`TransactionLog`];
/// `PUBLISH`/`SPUBLISH` entries are replicated in exact execution order without
/// polluting the persistent WAL.
pub(crate) enum ReplTxEntry {
    Record(Vec<Bytes>),
    Publish(Vec<Bytes>),
}

thread_local! {
    /// Captures `PUBLISH`/`SPUBLISH` executed inside an active [`Running`]
    /// transaction or script so they are appended to the replication stream in
    /// exact order with surrounding keyspace writes.
    static RUNNING_PUBLISHES: RefCell<Option<Vec<Vec<Bytes>>>> = const { RefCell::new(None) };
}

/// If the current thread is executing inside a streaming [`Running`] scope
/// (`MULTI`/`EXEC` or a Lua script), record `PUBLISH`/`SPUBLISH` in order and
/// return `true` so the caller does not emit it prematurely out of order.
pub(crate) fn note_running_publish(kind: PubSubKind, channel: &[u8], message: &[u8]) -> bool {
    RUNNING_PUBLISHES.with(|cell| {
        let mut guard = cell.borrow_mut();
        let Some(buf) = guard.as_mut() else {
            return false;
        };
        let cmd = if kind == PubSubKind::Shard {
            Bytes::from_static(b"SPUBLISH")
        } else {
            Bytes::from_static(b"PUBLISH")
        };
        buf.push(vec![
            cmd,
            Bytes::copy_from_slice(channel),
            Bytes::copy_from_slice(message),
        ]);
        true
    })
}

struct RunningPublishScope {
    prev: Option<Vec<Vec<Bytes>>>,
}

impl RunningPublishScope {
    fn enter() -> Self {
        let prev = RUNNING_PUBLISHES.with(|cell| cell.borrow_mut().replace(Vec::new()));
        RunningPublishScope { prev }
    }

    fn finish(mut self) -> Vec<Vec<Bytes>> {
        let captured = RUNNING_PUBLISHES
            .with(|cell| cell.borrow_mut().take())
            .unwrap_or_default();
        let prev = self.prev.take();
        std::mem::forget(self);
        RUNNING_PUBLISHES.with(|cell| *cell.borrow_mut() = prev);
        captured
    }
}

impl Drop for RunningPublishScope {
    fn drop(&mut self) {
        let prev = self.prev.take();
        RUNNING_PUBLISHES.with(|cell| *cell.borrow_mut() = prev);
    }
}

/// What `EXEC` replies when a queued command was refused at queue time.
pub(crate) const EXEC_ABORT: &str = "EXECABORT Transaction discarded because of previous errors.";

/// What `EXEC` replies, with persistence on, to a transaction too large to
/// be logged as one record; nothing of it is run.
const TOO_LARGE: &str =
    "EXECABORT Transaction discarded because it is too large to be logged as one record";

/// What the connection behind a transaction makes of one queued command
/// (see [`Engine::exec_with`]).
pub enum Turn {
    /// The command was the connection's own (HELLO, CLIENT, SELECT, ...):
    /// this is its reply.
    Answered(Resp),
    /// The command is the engine's, to be run in this database: the one
    /// the connection has selected now.
    Run(u32),
}

impl Engine {
    /// `WATCH key [key ...]` in database 0: see [`Engine::watch_in`].
    pub fn watch(&self, keys: &[Bytes], watches: &mut Vec<Watch>) {
        self.watch_in(0, keys, watches);
    }

    /// `WATCH key [key ...]` in database `db` for a connection whose
    /// watched keys so far are `watches`: the new ones are added to it.
    /// The connection must hand the list to [`Engine::exec`] or
    /// [`Engine::unwatch`] before it goes away.
    pub fn watch_in(&self, db: u32, keys: &[Bytes], watches: &mut Vec<Watch>) {
        self.database(db).watch(keys, now_ms(), watches);
        // Watching removes a key that has expired, which those blocked on
        // it may have to hear of.
        self.serve_blocked();
    }

    /// Forget every watched key in `watches` (`UNWATCH`, `DISCARD`, `RESET`,
    /// or the connection closing).
    pub fn unwatch(&self, watches: &mut Vec<Watch>) {
        self.store().unwatch(watches);
    }

    /// `EXEC`: run the commands of `queue` as one atomic step, unless a key
    /// in `watches` was touched since it was watched. Either way `watches`
    /// is emptied.
    ///
    /// The reply is the array of the commands' replies (an error in one of
    /// them is that command's reply; the others still run), or the null
    /// array if a watched key was touched, in which case nothing ran. The
    /// ticket is to be waited for before replying, as with
    /// [`Engine::execute_deferred`].
    ///
    /// `connection` gets each command first and answers the ones that
    /// belong to the connection rather than the store (HELLO, CLIENT, ...);
    /// the engine runs those it returns `None` for, in database 0. Every
    /// command must have passed
    /// [`commands::command::check`](crate::commands::command::check).
    pub fn exec(
        &self,
        queue: &[Vec<Bytes>],
        watches: &mut Vec<Watch>,
        connection: impl FnMut(&[Bytes]) -> Option<Resp> + Send,
    ) -> (Resp, Option<Ticket>) {
        self.exec_at(queue, watches, connection, now_ms())
    }

    /// [`Engine::exec`] with the clock supplied: `now`, in milliseconds
    /// since the epoch, is the time of every command of the transaction.
    pub fn exec_at(
        &self,
        queue: &[Vec<Bytes>],
        watches: &mut Vec<Watch>,
        mut connection: impl FnMut(&[Bytes]) -> Option<Resp> + Send,
        now: u64,
    ) -> (Resp, Option<Ticket>) {
        self.exec_with(queue, watches, 0, |args| connection(args).map_or(Turn::Run(0), Turn::Answered), now)
    }

    /// [`Engine::exec_at`] for a connection that has databases, and is in
    /// database `db` when it sends `EXEC`: for each command `connection`
    /// either answers it or says which database the engine is to run it in
    /// ([`Turn`]), which a `SELECT` earlier in the same transaction may
    /// have changed.
    pub fn exec_with(
        &self,
        queue: &[Vec<Bytes>],
        watches: &mut Vec<Watch>,
        db: u32,
        connection: impl FnMut(&[Bytes]) -> Turn + Send,
        now: u64,
    ) -> (Resp, Option<Ticket>) {
        self.exec_for(queue, watches, db, connection, &mut scripting::nobody, now)
    }

    /// [`Engine::exec_with`] for a connection of a server: `outside`
    /// answers what a queued script calls that only the server can answer
    /// (see [`Outside`]).
    pub fn exec_for(
        &self,
        queue: &[Vec<Bytes>],
        watches: &mut Vec<Watch>,
        db: u32,
        connection: impl FnMut(&[Bytes]) -> Turn + Send,
        outside: Outside<'_>,
        now: u64,
    ) -> (Resp, Option<Ticket>) {
        let run = move || {
            let done = self.exec_held(queue, watches, db, connection, outside, now);
            // Once the transaction is over and its shards are released,
            // those blocked on keys it wrote to are served: see
            // `crate::blocking`.
            self.serve_blocked();
            done
        };
        // A queued script runs on the thread that holds the shards, which
        // must then have the stack for it.
        let scripted = queue.iter().any(|args| args.first().is_some_and(|name| Kind::runs_script(name)));
        if scripted {
            scripting::on_script_stack(run)
        } else {
            run()
        }
    }

    /// [`Engine::exec_at`], up to the release of the shards.
    fn exec_held(
        &self,
        queue: &[Vec<Bytes>],
        watches: &mut Vec<Watch>,
        db: u32,
        mut connection: impl FnMut(&[Bytes]) -> Turn,
        outside: Outside<'_>,
        now: u64,
    ) -> (Resp, Option<Ticket>) {
        let store = self.store();
        // Whether any command may run outside database 0, and so be logged
        // with its database before it.
        let elsewhere = db != 0
            || queue.iter().any(|args| args.first().is_some_and(|name| name.eq_ignore_ascii_case(b"SELECT")));
        if self.journal().is_some() && !transaction_fits(queue, elsewhere) {
            store.unwatch(watches);
            return (Resp::error(TOO_LARGE), None);
        }

        // The shards of every key named, and of every key watched.
        let mut indexes: Vec<usize> = watches
            .iter()
            .map(|watch| store.shard_index(watch.key()))
            .collect();
        let mut all = false;
        for args in queue {
            match command::shards(args) {
                Shards::None => {}
                Shards::Of(keys) => indexes.extend(keys.iter().map(|key| store.shard_index(key))),
                Shards::All => all = true,
            }
        }
        if all {
            indexes = (0..store.shard_count()).collect();
        }
        let mut running = self.running(store.hold(indexes));

        if running.hold.end_watches(watches, now) {
            return (Resp::NullArray, None);
        }

        let mut replies = Vec::with_capacity(queue.len());
        for args in queue {
            // Asked before the step, so that the step knows the database
            // of what it logs. Wrap in `run_outside` so connection-handled
            // `PUBLISH`/`SPUBLISH` commands record into `repl_log` in exact
            // transaction order rather than flushing ahead of earlier writes.
            let turn = running.run_outside(|| connection(args));
            let db = match &turn {
                Turn::Run(db) => *db,
                Turn::Answered(_) => 0,
            };
            // A script logs each command it calls as a step of its own, in
            // this transaction's record.
            if let Turn::Run(db) = &turn {
                let resp3 = crate::resp::for_resp3();
                match args.first().and_then(|name| Kind::of(name)) {
                    Some(Kind::Run(runner)) => {
                        replies.push(self.run_script(&mut running, runner, *db, args, resp3, &mut *outside, now));
                        continue;
                    }
                    Some(Kind::Call(caller)) => {
                        replies.push(self.run_function(&mut running, caller, *db, args, resp3, &mut *outside, now));
                        continue;
                    }
                    // `SCRIPT` and `FUNCTION` are run as any command is.
                    _ => {}
                }
            }
            let run = || match turn {
                Turn::Answered(reply) => reply,
                Turn::Run(db) => self.dispatch_held(db, args, now),
            };
            replies.push(running.step(db, args, now, run));
        }
        let (ticket, repl_offset) = running.commit_with_offset();
        if let Some(off) = repl_offset {
            crate::replication::note_last_write_offset(off);
        }
        (Resp::Array(replies), ticket)
    }

    /// What is run under `hold`, with its record if there is a journal or
    /// active replication stream.
    pub(crate) fn running<'a>(&'a self, hold: Hold<'a>) -> Running<'a> {
        let journal = self.journal().map(|journal| &**journal);
        let replication = self.replication();
        let repl_stream = replication.is_streaming() && !replication.is_replica();
        Running {
            hold,
            journal,
            replication,
            log: journal.map(|_| TransactionLog::new()),
            repl_log: repl_stream.then(Vec::new),
        }
    }

    /// Run one queued command, in database `db`, under the transaction's
    /// hold.
    ///
    /// A command that asks for a shard the hold could not give it (see
    /// [`Store::hold`](crate::store::Store::hold)) has not run: it asked
    /// before changing anything. It gets an error for its reply and the
    /// transaction carries on, like any command that fails inside `EXEC`.
    pub(crate) fn dispatch_held(&self, db: u32, args: &[Bytes], now: u64) -> Resp {
        match catch_unwind(AssertUnwindSafe(|| self.dispatch(db, args, now))) {
            Ok(reply) => reply,
            Err(panic) if panic.is::<UnheldShard>() => {
                tracing::error!(
                    command = %String::from_utf8_lossy(args.first().map_or(&b""[..], |name| name)),
                    "a command in a transaction needed a shard that was not locked for it \
                     and could not be locked safely; it was not run"
                );
                Resp::error(
                    "ERR this command needed a key the transaction had not locked; it was not run",
                )
            }
            Err(panic) => resume_unwind(panic),
        }
    }
}

/// A transaction being run: the shards it holds, and with persistence the
/// record of what it has changed so far.
///
/// The record is logged before the shards are released, like any command's.
/// That is true however the transaction ends: if one of its commands panics,
/// the ones before it have changed the store, so dropping this logs them (and
/// whatever the one that panicked had done), keeping the log in step with
/// the store.
///
/// A blocking command that is tried or served runs the same way, as a
/// transaction of one command (see [`crate::blocking`]).
pub(crate) struct Running<'a> {
    pub(crate) hold: Hold<'a>,
    journal: Option<&'a Journal>,
    replication: &'a crate::replication::Replication,
    pub(crate) log: Option<TransactionLog>,
    repl_log: Option<Vec<ReplTxEntry>>,
}

impl Running<'_> {
    /// Run one command under this hold, capturing its deterministic effects if
    /// persistence or replication is active.
    pub(crate) fn step(
        &mut self,
        db: u32,
        args: &[Bytes],
        now: u64,
        execute: impl FnOnce() -> Resp,
    ) -> Resp {
        if self.log.is_none() && self.repl_log.is_none() {
            return execute();
        }
        let pub_scope = self.repl_log.is_some().then(RunningPublishScope::enter);
        let reply = crate::journal::step_log(
            self.log.as_mut(),
            self.repl_log.as_mut(),
            &mut self.hold,
            db,
            args,
            now,
            execute,
        );
        if let Some(scope) = pub_scope {
            let publishes = scope.finish();
            if let Some(rlog) = self.repl_log.as_mut() {
                for cmd in publishes {
                    rlog.push(ReplTxEntry::Publish(cmd));
                }
            }
        }
        reply
    }

    /// Run a server-level helper called by a script (such as `PUBLISH` /
    /// `SPUBLISH`) while capturing any pub/sub commands in exact order with
    /// surrounding keyspace writes in this transaction's replication log.
    pub(crate) fn run_outside<R>(&mut self, f: impl FnOnce() -> R) -> R {
        let pub_scope = self.repl_log.is_some().then(RunningPublishScope::enter);
        let reply = f();
        if let Some(scope) = pub_scope {
            let publishes = scope.finish();
            if let Some(rlog) = self.repl_log.as_mut() {
                for cmd in publishes {
                    rlog.push(ReplTxEntry::Publish(cmd));
                }
            }
        }
        reply
    }

    /// Log and replicate the transaction; returns the durability ticket if any.
    pub(crate) fn commit(&mut self) -> Option<Ticket> {
        self.commit_with_offset().0
    }

    /// Log and replicate the transaction, returning both the durability ticket
    /// and the resulting replication stream offset.
    pub(crate) fn commit_with_offset(&mut self) -> (Option<Ticket>, Option<u64>) {
        let ticket = self
            .log
            .take()
            .and_then(|log| self.journal.and_then(|j| j.commit_ref(&log, &self.hold)));
        let repl_offset = self
            .repl_log
            .take()
            .and_then(|entries| self.replication.feed_repl_tx(&entries));
        (ticket, repl_offset)
    }
}

impl Drop for Running<'_> {
    fn drop(&mut self) {
        self.commit();
        // `hold` is dropped after this, releasing the shards.
    }
}

/// The transaction commands as an engine with no connection behind it can
/// answer them (`None` if `name`, in upper case, is not one of them).
///
/// A transaction is a connection's state, and [`Engine::execute`] has no
/// connection: the server handles these commands itself and never sends them
/// here, except a queued `UNWATCH` (whose watches `EXEC` has already
/// dropped by then). Asked directly, the engine checks the arguments as
/// Redis does and then tells the truth: nothing is being queued, so `EXEC`
/// and `DISCARD` have no `MULTI`; nothing is watched, so `UNWATCH` has
/// nothing to do; and `MULTI` and `WATCH`, which could only pretend, are
/// refused. `QUIT` has no connection to close.
pub(crate) fn without_connection(name: &[u8], args: &[Bytes]) -> Option<Reply> {
    let no_arguments = |name: &str, reply: Reply| {
        if args.is_empty() {
            reply
        } else {
            Err(wrong_arity(name))
        }
    };
    let needs_connection = |name: &str| {
        Err(Resp::error(format!(
            "ERR {name} needs a connection: transactions are kept per connection"
        )))
    };
    Some(match name {
        b"MULTI" => no_arguments("multi", needs_connection("MULTI")),
        b"WATCH" if args.is_empty() => Err(wrong_arity("watch")),
        b"WATCH" => needs_connection("WATCH"),
        b"EXEC" if !args.is_empty() => Err(exec_abort(&wrong_arity("exec"))),
        b"EXEC" => Err(Resp::error("ERR EXEC without MULTI")),
        b"DISCARD" => no_arguments("discard", Err(Resp::error("ERR DISCARD without MULTI"))),
        b"UNWATCH" => no_arguments("unwatch", Ok(Resp::ok())),
        b"QUIT" => Ok(Resp::ok()),
        _ => return None,
    })
}

/// What `EXEC` replies when it is itself refused (wrong arguments): the
/// transaction is discarded, and the reply says why, without the refusal's
/// `ERR `.
pub(crate) fn exec_abort(refusal: &Resp) -> Resp {
    let reason: &[u8] = match refusal {
        Resp::Error(message) => message.strip_prefix(b"ERR ").unwrap_or(message),
        _ => b"",
    };
    Resp::Error(Bytes::from(
        [b"EXECABORT Transaction discarded because of: ", reason].concat(),
    ))
}
