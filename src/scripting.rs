//! Scripts: `EVAL`, `EVALSHA` and their read-only forms, and `SCRIPT`.
//!
//! The interpreter, the `redis` table and the conversions between Lua
//! values and replies are [`crate::lua`]'s. This module is what stands
//! between them and the store: how a script holds the key space, what its
//! `redis.call`s may run and how they are logged, where a script runs, and
//! what the rest of the server may know of a script that takes long.
//!
//! # How a script is atomic
//!
//! A script is a transaction whose commands are not known beforehand, so
//! it runs the way `EXEC` runs ([`crate::transaction`]) with every shard
//! held: [`Store::hold`](crate::store::Store::hold) on all of them before
//! the first line, each `redis.call` dispatched under that hold in the
//! script's own database (the caller's, until the script calls `SELECT`,
//! which never changes the caller's), one clock reading for the whole
//! script. Nothing else touches the key space from the script's first
//! command to its last, whatever keys it names, declared in `KEYS` or not,
//! and whatever it calls (`KEYS`, `FLUSHALL`, `SWAPDB`, `SCAN`).
//!
//! The cost is that of `FLUSHALL` on every script: one lock per shard
//! (eight per core by default), and every other command of the server
//! waits while a script runs, as on the reference, where a script is the
//! only thing that runs. A script that declares its keys could hold only
//! their shards, as a transaction does. That is not built: a script may
//! name other keys at any point, and by then it may have written, which
//! cannot be undone when the shard it needs cannot be locked in order. The
//! place to add it is [`Engine::script_command`], where the shards are
//! chosen, for scripts that promise (by a flag, say) to keep to `KEYS`.
//!
//! # The journal
//!
//! What a script changes is logged as the effects of the commands it ran,
//! all in **one** record, the one a transaction writes
//! ([`Journal::step`](crate::journal::Journal::step) for each `redis.call`,
//! [`Running::commit`] at the end): the keys and hash fields a command
//! found expired, then the command's own effect, in order. The script
//! itself is never logged and never replayed. A script that fails half way
//! has changed what it changed, as on the reference, and that much is
//! logged. Inside `MULTI` a script's effects go into the transaction's
//! record.
//!
//! # Locks
//!
//! The order is: **the shards, ascending; then the interpreter; then the
//! journal.** `EXEC` holds its shards before it knows a queued `EVAL` needs
//! the interpreter, so a script on its own takes them in that order too.
//! A script on its own first waits for its turn among scripts
//! ([`Scripting::turn`]), which nothing that holds a lock ever waits for.
//! `SCRIPT LOAD`, `EXISTS` and `FLUSH` take the interpreter alone. `SCRIPT
//! KILL` takes nothing: it changes [`Scripting::state`], which the running
//! script looks at now and then.
//!
//! # Where a script runs
//!
//! On the thread of the connection that sent it, since the hold, the
//! journal's notes and the list of keys made ready for blocked clients all
//! belong to a thread. The interpreter recurses on that thread's stack and
//! wants [`STACK_NEEDED`] bytes of it. The server gives every thread of its
//! runtime such a stack and says so ([`this_thread_runs_scripts`]); a
//! script then runs in place. On any other thread (a test, an embedder's
//! own runtime) the script, or the whole `EXEC` that has one queued, runs
//! on a scoped thread made for it with that stack, while the calling thread
//! waits: correct anywhere, at the price of a thread per script.
//!
//! # A script that takes long
//!
//! Past the time limit (`lua-time-limit`, 5 seconds) the script goes on,
//! and the server is *busy*: see `server::while_script_runs`, which answers
//! the other connections as the reference does. `SCRIPT KILL` stops a busy
//! script that has not called a command that writes; one that has is left
//! to finish, since half of it cannot be taken back.
//!
//! The script keeps its thread, which is one of the runtime's, and a
//! runtime whose other threads are all asleep does not look at its sockets
//! while one thread is kept: so a script that has run for a while (its
//! first look at the clock, [`CHECK_EVERY`] instructions in) wakes another
//! thread of the runtime, once ([`wake_the_runtime`]). From then on the
//! other connections are read and answered while the script runs.

use crate::commands::command::{self, Refused};
use crate::commands::keyspace::database_index;
use crate::engine::{error_from_bytes, wrong_arity, Engine, Reply, NOT_INTEGER};
use crate::lua::script::{hex, Limits, ScriptEnv, ScriptHost};
use crate::lua::STACK_NEEDED;
use crate::persist::Ticket;
use crate::resp::{ProtocolScope, Resp};
use crate::store::{now_ms, patiently};
use crate::transaction::Running;
use bytes::Bytes;
use parking_lot::{Mutex, MutexGuard};
use std::cell::Cell;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::{Duration, Instant};

/// What a script's connection answers of the commands the script calls:
/// those only a server with connections can (`PUBLISH`, `SPUBLISH` and
/// `PUBSUB`, which are about its subscribers, and `CLIENT HELP`). `None`
/// leaves the command to the engine.
pub type Outside<'a> = &'a mut (dyn FnMut(&[Bytes]) -> Option<Resp> + Send);

/// An [`Outside`] for an engine with no connections behind it.
pub(crate) fn nobody(_: &[Bytes]) -> Option<Resp> {
    None
}

/// How long a script may run before the server is busy (`lua-time-limit`).
pub const TIME_LIMIT: Duration = Duration::from_millis(5000);

/// Instructions between two looks at the clock and at `SCRIPT KILL`, as on
/// the reference.
const CHECK_EVERY: u32 = 100_000;

/// How long a script waits for its turn without sleeping: see
/// [`Scripting::turn`]. A few times what a short script takes; measured
/// with fifty connections sending `EVAL`, longer waits (100 microseconds, a
/// millisecond) were slower than none.
const TURN_AWAKE: Duration = Duration::from_micros(10);

const NO_SCRIPT: &str = "NOSCRIPT No matching script. Please use EVAL.";
const NOT_BUSY: &str = "NOTBUSY No scripts in execution right now.";
const UNKILLABLE: &str = "UNKILLABLE Sorry the script already executed write commands against the dataset. \
                          You can either wait the script termination or kill the server in a hard way using the \
                          SHUTDOWN NOSAVE command.";
/// What a busy server answers while the script is one `EVAL` runs, and
/// while it is a function.
const BUSY_SCRIPT: &str = "BUSY Redis is busy running a script. You can only call SCRIPT KILL or SHUTDOWN NOSAVE.";
const BUSY_FUNCTION: &str = "BUSY Redis is busy running a script. You can only call FUNCTION KILL or SHUTDOWN NOSAVE.";
const WRITE_FLAG_ON_RO: &str = "ERR Can not execute a script with write flag using *_ro command.";

/// What `SCRIPT HELP` prints.
const SCRIPT_HELP: &[&str] = &[
    "SCRIPT <subcommand> [<arg> [value] [opt] ...]. Subcommands are:",
    "DEBUG (YES|SYNC|NO)",
    "    Set the debug mode for subsequent scripts executed.",
    "EXISTS <sha1> [<sha1> ...]",
    "    Return information about the existence of the scripts in the script cache.",
    "FLUSH [ASYNC|SYNC]",
    "    Flush the Lua scripts cache. Very dangerous on replicas.",
    "    When called without the optional mode argument, the behavior is determined by the",
    "    lazyfree-lazy-user-flush configuration directive. Valid modes are:",
    "    * ASYNC: Asynchronously flush the scripts cache.",
    "    * SYNC: Synchronously flush the scripts cache.",
    "KILL",
    "    Kill the currently executing Lua script.",
    "LOAD <script>",
    "    Load a script into the scripts cache without executing it.",
    "HELP",
    "    Print this help.",
];

// ---------------------------------------------------------------------------
// The commands
// ---------------------------------------------------------------------------

/// One of the commands that run a script.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct Runner {
    /// The script is named by its SHA-1 (`EVALSHA`).
    by_sha: bool,
    /// The command promises that the script writes nothing (`EVAL_RO`).
    read_only: bool,
    /// The command's name as the reference spells it in its errors.
    spelling: &'static str,
}

/// The command of this module that `name` is, if any.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Kind {
    /// It runs a script.
    Run(Runner),
    /// `SCRIPT`.
    Script,
}

impl Kind {
    /// Nearly every command is none of these, and most are told apart by
    /// their length alone.
    #[inline]
    pub(crate) fn of(name: &[u8]) -> Option<Kind> {
        let is = |command: &[u8]| name.eq_ignore_ascii_case(command);
        let run = |by_sha, read_only, spelling| Some(Kind::Run(Runner { by_sha, read_only, spelling }));
        match name.len() {
            4 if is(b"EVAL") => run(false, false, "eval"),
            6 if is(b"SCRIPT") => Some(Kind::Script),
            7 if is(b"EVALSHA") => run(true, false, "evalsha"),
            7 if is(b"EVAL_RO") => run(false, true, "eval_ro"),
            10 if is(b"EVALSHA_RO") => run(true, true, "evalsha_ro"),
            _ => None,
        }
    }

    /// Whether `name` is a command that runs a script.
    pub(crate) fn runs_script(name: &[u8]) -> bool {
        matches!(Kind::of(name), Some(Kind::Run(_)))
    }
}

/// What a command that runs a script was given, checked as the reference
/// checks it before it looks for the script.
struct Request<'a> {
    /// The script, or its SHA-1 in hexadecimal.
    script: &'a Bytes,
    keys: &'a [Bytes],
    args: &'a [Bytes],
}

impl Runner {
    fn request<'a>(&self, args: &'a [Bytes]) -> Result<Request<'a>, Resp> {
        let [_, script, numkeys, rest @ ..] = args else {
            return Err(wrong_arity(self.spelling));
        };
        // A SHA-1 of another length is no script's, whatever else is wrong.
        if self.by_sha && script.len() != 40 {
            return Err(Resp::error(NO_SCRIPT));
        }
        let numkeys = crate::engine::parse_i64(numkeys).ok_or_else(|| Resp::error(NOT_INTEGER))?;
        if numkeys > rest.len() as i64 {
            return Err(Resp::error("ERR Number of keys can't be greater than number of args"));
        }
        if numkeys < 0 {
            return Err(Resp::error("ERR Number of keys can't be negative"));
        }
        let (keys, args) = rest.split_at(numkeys as usize);
        Ok(Request { script, keys, args })
    }
}

/// The twenty bytes that forty hexadecimal digits, in either case, spell.
fn sha_of(text: &[u8]) -> Option<[u8; 20]> {
    if text.len() != 40 {
        return None;
    }
    let digit = |c: u8| (c as char).to_digit(16).map(|d| d as u8);
    let mut sha = [0u8; 20];
    for (byte, pair) in sha.iter_mut().zip(text.chunks(2)) {
        *byte = digit(pair[0])? << 4 | digit(pair[1])?;
    }
    Some(sha)
}

// ---------------------------------------------------------------------------
// What the server keeps for scripts
// ---------------------------------------------------------------------------

/// A script is running.
const RUNNING: u64 = 1;
/// It has looked at the clock, and woken the runtime: see
/// [`wake_the_runtime`].
const AWAKE: u64 = 2;
/// It has called a command that writes.
const WROTE: u64 = 4;
/// It has been told to stop.
const KILLED: u64 = 8;
/// It is a function, not a script `EVAL` runs.
const FUNCTION: u64 = 16;
/// The bits of [`Scripting::state`] above these say when the script
/// started.
const FLAG_BITS: u32 = 8;

/// The interpreter and its scripts, which belong to the server and not to
/// a connection, and what other threads may know of the script that is
/// running.
pub(crate) struct Scripting {
    /// Locked for as long as a script runs. Taken after the shards.
    env: Mutex<ScriptEnv>,
    /// Zero when no script runs. Otherwise [`RUNNING`] and the other flags
    /// in the low [`FLAG_BITS`] bits, and above them when the script
    /// started, in microseconds since `epoch`. One word, so that whoever
    /// kills a script kills the one it looked at, and so that a connection
    /// reads one word before each of its commands.
    state: AtomicU64,
    epoch: Instant,
    /// [`TIME_LIMIT`], in milliseconds, unless a test has set another.
    time_limit: AtomicU64,
    /// Woken when a script ends.
    changed: tokio::sync::Notify,
    /// Held by the script whose turn it is to take the shards: see
    /// [`Scripting::turn`].
    turn: Mutex<()>,
}

impl Scripting {
    pub(crate) fn new() -> Scripting {
        let mut env = ScriptEnv::new();
        env.set_limits(Limits { time: None, memory: None, check_every: Some(CHECK_EVERY) });
        Scripting {
            env: Mutex::new(env),
            state: AtomicU64::new(0),
            epoch: Instant::now(),
            time_limit: AtomicU64::new(TIME_LIMIT.as_millis() as u64),
            changed: tokio::sync::Notify::new(),
            turn: Mutex::new(()),
        }
    }

    /// Wait for this script's turn to take the shards.
    ///
    /// Scripts exclude each other by the shards they all hold, and that
    /// alone would be enough. This is only faster: scripts that arrive on
    /// many connections at once queue here, on one lock of their own, and
    /// wait for it a moment without sleeping ([`TURN_AWAKE`]) before they
    /// sleep, instead of all sleeping on the first shard, where the commands
    /// that are not scripts wait too. Measured with fifty connections, that
    /// ran a fifth to two fifths more scripts a second.
    ///
    /// Taken before every other lock and by nothing that holds one (a script
    /// queued in a transaction runs under the transaction's hold and takes
    /// no turn), so it adds nothing to the order of locks.
    fn turn(&self) -> MutexGuard<'_, ()> {
        if let Some(turn) = self.turn.try_lock() {
            return turn;
        }
        let waiting = Instant::now();
        while waiting.elapsed() < TURN_AWAKE {
            for _ in 0..32 {
                std::hint::spin_loop();
            }
            if let Some(turn) = self.turn.try_lock() {
                return turn;
            }
        }
        patiently(&self.turn)
    }

    fn micros(&self) -> u64 {
        self.epoch.elapsed().as_micros() as u64
    }

    /// How long the script of `state` has run, if `state` is one's.
    fn run_of(&self, state: u64) -> Option<Duration> {
        (state != 0).then(|| Duration::from_micros(self.micros().saturating_sub(state >> FLAG_BITS)))
    }

    fn limit(&self) -> Duration {
        Duration::from_millis(self.time_limit.load(Ordering::Relaxed))
    }

    /// A script is running. This is what every command of every connection
    /// asks first.
    #[inline]
    pub(crate) fn running(&self) -> bool {
        self.state.load(Ordering::Relaxed) != 0
    }

    /// How long the running script has run, if one is.
    pub(crate) fn running_for(&self) -> Option<Duration> {
        self.run_of(self.state.load(Ordering::Acquire))
    }

    /// What a busy server answers to a command it will not run, if it is
    /// busy, which is when a script has run for longer than the time limit:
    /// the text depends on what the script is.
    pub(crate) fn busy(&self) -> Option<&'static str> {
        let state = self.state.load(Ordering::Acquire);
        let busy = self.run_of(state)? >= self.limit();
        busy.then_some(if state & FUNCTION != 0 { BUSY_FUNCTION } else { BUSY_SCRIPT })
    }

    /// Wait until no script runs, or the one that does has made the server
    /// busy; `true` for busy.
    ///
    /// The time limit is waited for with a timer of the waiter's own. The
    /// script could tell the waiters, but a task woken by the thread the
    /// script keeps may be left for that thread to run, which it will not
    /// do before the script ends.
    pub(crate) async fn settled(&self) -> bool {
        loop {
            // Registered before looking, so a wake-up in between is kept.
            let changed = self.changed.notified();
            tokio::pin!(changed);
            changed.as_mut().enable();
            let Some(run) = self.running_for() else {
                return false;
            };
            let limit = self.limit();
            if run >= limit {
                return true;
            }
            tokio::select! {
                _ = &mut changed => {}
                _ = tokio::time::sleep(limit - run) => {}
            }
        }
    }

    /// Wait until no script runs.
    pub(crate) async fn idle(&self) {
        loop {
            let changed = self.changed.notified();
            tokio::pin!(changed);
            changed.as_mut().enable();
            if !self.running() {
                return;
            }
            changed.await;
        }
    }

    /// A script starts; it ends when what this returns is dropped, however
    /// it ends.
    fn begin(&self, function: bool) -> Began<'_> {
        let flags = if function { RUNNING | FUNCTION } else { RUNNING };
        self.state.store(self.micros() << FLAG_BITS | flags, Ordering::Release);
        Began(self)
    }

    /// The running script looks at `SCRIPT KILL`: `true` if it has been
    /// killed. The first look of a script also wakes the runtime.
    fn poll(&self) -> bool {
        let state = self.state.load(Ordering::Acquire);
        if state & AWAKE == 0 {
            self.state.fetch_or(AWAKE, Ordering::AcqRel);
            wake_the_runtime();
        }
        state & KILLED != 0
    }

    /// The running script is about to call its first command that writes.
    /// `false` if it has been killed meanwhile: then it must not write,
    /// since whoever killed it was told that it had not.
    fn writes(&self) -> bool {
        self.state
            .fetch_update(Ordering::AcqRel, Ordering::Acquire, |state| {
                (state & KILLED == 0).then_some(state | WROTE)
            })
            .is_ok()
    }

    /// `SCRIPT KILL`, or `FUNCTION KILL` if `function`. Only a script that
    /// has made the server busy is killed: until then the reference does
    /// not so much as read the command.
    pub(crate) fn kill(&self, function: bool) -> Resp {
        let limit = self.limit();
        let busy = |state: u64| self.run_of(state).is_some_and(|run| run >= limit);
        let killed = self.state.fetch_update(Ordering::AcqRel, Ordering::Acquire, |state| {
            let killable = busy(state) && state & WROTE == 0 && (state & FUNCTION != 0) == function;
            killable.then_some(state | KILLED)
        });
        match killed {
            Ok(_) => Resp::ok(),
            Err(state) if !busy(state) => Resp::error(NOT_BUSY),
            Err(state) if state & WROTE != 0 => Resp::error(UNKILLABLE),
            // The other kind of script is the one that runs.
            Err(state) => Resp::error(if state & FUNCTION != 0 { BUSY_FUNCTION } else { BUSY_SCRIPT }),
        }
    }
}

/// Wake a thread of the runtime that sleeps, from a thread that is about
/// to be kept for long (the one a script runs on, or the one that waits
/// for it).
///
/// A multi-threaded runtime has one of its sleeping threads wait on the
/// sockets and the timers. The thread that wakes for a connection's
/// command and then runs a script for seconds was that one, and unless it
/// leaves other work behind, nobody takes its place: every other
/// connection would go unread until the script ends. A task sent from
/// outside the runtime's own threads wakes one of them, which runs it,
/// finds nothing else, and goes to sleep on the sockets. (A task spawned
/// from this thread would stay in this thread's own queue.)
fn wake_the_runtime() {
    let Ok(runtime) = tokio::runtime::Handle::try_current() else {
        return;
    };
    if runtime.runtime_flavor() != tokio::runtime::RuntimeFlavor::MultiThread {
        return;
    }
    let spawner = runtime.clone();
    runtime.spawn_blocking(move || {
        spawner.spawn(async {});
    });
}

/// A script that is running; dropped when it ends.
struct Began<'a>(&'a Scripting);

impl Drop for Began<'_> {
    fn drop(&mut self) {
        self.0.state.store(0, Ordering::Release);
        self.0.changed.notify_waiters();
    }
}

// ---------------------------------------------------------------------------
// Threads
// ---------------------------------------------------------------------------

thread_local! {
    /// This thread has the stack a script needs.
    static ROOMY: Cell<bool> = const { Cell::new(false) };
}

/// The stack to give a thread that is to run scripts in place: what the
/// interpreter needs ([`STACK_NEEDED`]) and room for what is on the stack
/// when a script starts.
pub const THREAD_STACK: usize = STACK_NEEDED + (1 << 20);

/// Says that the calling thread has a stack of [`THREAD_STACK`] bytes, so
/// scripts sent on it run on it. The server calls this on each thread of
/// its runtime; a thread that has not said so hands each script to a
/// thread made for it.
pub fn this_thread_runs_scripts() {
    ROOMY.set(true);
}

/// Run `work`, which runs a script, where there is stack for one: here if
/// this thread has it, and otherwise on a scoped thread while this one
/// waits. Either way `work` runs on one thread from start to end, which is
/// what a hold of shards needs.
pub(crate) fn on_script_stack<R: Send>(work: impl FnOnce() -> R + Send) -> R {
    if ROOMY.get() {
        return work();
    }
    let resp3 = crate::resp::for_resp3();
    // The runtime of the calling thread, for `wake_the_runtime`.
    let runtime = tokio::runtime::Handle::try_current().ok();
    let done = std::thread::scope(|scope| {
        std::thread::Builder::new()
            .name("cachyon-script".to_string())
            .stack_size(STACK_NEEDED)
            .spawn_scoped(scope, move || {
                ROOMY.set(true);
                let _runtime = runtime.as_ref().map(|runtime| runtime.enter());
                // The protocol of the connection is this thread's to know.
                let _protocol = ProtocolScope::set(resp3);
                let done = work();
                (done, crate::store::hold_stats())
            })
            .expect("a thread to run a script on")
            .join()
    });
    match done {
        Ok((done, stats)) => {
            // For whoever asks this thread what its last hold lent.
            crate::store::note_hold_stats(stats);
            done
        }
        Err(panic) => std::panic::resume_unwind(panic),
    }
}

// ---------------------------------------------------------------------------
// Running a script
// ---------------------------------------------------------------------------

/// What a running script calls its commands through: the hold it runs
/// under, with the record of what it has changed.
struct Held<'a, 'e> {
    engine: &'e Engine,
    running: &'a mut Running<'e>,
    outside: Outside<'a>,
    /// The database the script's commands run in.
    db: u32,
    /// The time of every command of the script.
    now: u64,
    read_only: bool,
    /// The script has called a command that writes.
    wrote: bool,
}

impl ScriptHost for Held<'_, '_> {
    fn command(&mut self, args: &[Bytes], resp3: bool) -> Resp {
        let (row, writes) = match command::from_script(args, self.read_only) {
            Ok(found) => found,
            Err(refused) => return Resp::error(refused.message()),
        };
        if writes && !self.wrote {
            if !self.engine.scripting().writes() {
                // Killed between two looks: the script hears of it here.
                return Resp::error("ERR Script killed by user with SCRIPT KILL...");
            }
            self.wrote = true;
        }
        match row.name {
            // The script's own database from here on; the caller's stays.
            "SELECT" => {
                return match database_index(&args[1]) {
                    Ok(db) => {
                        self.db = db;
                        Resp::ok()
                    }
                    Err(error) => error,
                }
            }
            // What only a server with connections can answer.
            name if name.starts_with("PUB") || name == "SPUBLISH" || name == "CLIENT|HELP" => {
                if let Some(reply) = (self.outside)(args) {
                    return reply;
                }
            }
            _ => {}
        }
        // The few commands whose work depends on the protocol are told the
        // script's.
        let _protocol = ProtocolScope::set(resp3);
        let (engine, db, now) = (self.engine, self.db, self.now);
        let run = || engine.dispatch_held(db, args, now);
        match self.running.log.as_mut() {
            Some((journal, log)) => journal.step(log, &mut self.running.hold, db, args, now, run),
            None => run(),
        }
    }

    fn killed(&mut self) -> bool {
        self.engine.scripting().poll()
    }

    fn permitted(&mut self, args: &[Bytes]) -> Result<bool, &'static str> {
        // There are no users: whatever exists may be run.
        match command::lookup(args) {
            Ok(_) => Ok(true),
            Err(Refused::Arity) => Err("ERR Wrong number of args for redis.acl_check_cmd()"),
            Err(_) => Err("ERR Invalid command passed to redis.acl_check_cmd()"),
        }
    }
}

impl Engine {
    /// Run `args`, one of this module's commands ([`Kind::of`] says which),
    /// for a connection in database `db` that speaks RESP3 or not. The
    /// reply may be sent once the ticket, if any, is durable.
    ///
    /// A script's time is `now`, or if that is `None` what the clock reads
    /// once the script holds the store.
    pub(crate) fn script_command(
        &self,
        kind: Kind,
        db: u32,
        args: &[Bytes],
        resp3: bool,
        outside: Outside<'_>,
        now: Option<u64>,
    ) -> (Resp, Option<Ticket>) {
        let runner = match kind {
            Kind::Run(runner) => runner,
            Kind::Script => return (self.script(&args[1..], false).unwrap_or_else(|error| error), None),
        };
        // What is wrong with the command itself is said without stopping
        // the server for it.
        if let Err(error) = runner.request(args) {
            return (error, None);
        }
        on_script_stack(move || {
            let store = self.store();
            let turn = self.scripting().turn();
            let mut running = self.running(store.hold((0..store.shard_count()).collect()));
            let now = now.unwrap_or_else(now_ms);
            let reply = self.run_script(&mut running, runner, db, args, resp3, outside, now);
            let ticket = running.commit();
            drop(running);
            drop(turn);
            // Once the script is over and the shards are released, those
            // blocked on keys it gave something are served.
            self.serve_blocked();
            (reply, ticket)
        })
    }

    /// Run the script `args` asks for under `running`, which holds every
    /// shard: on its own, or as one command of a transaction.
    #[allow(clippy::too_many_arguments)]
    pub(crate) fn run_script<'e>(
        &'e self,
        running: &mut Running<'e>,
        runner: Runner,
        db: u32,
        args: &[Bytes],
        resp3: bool,
        outside: Outside<'_>,
        now: u64,
    ) -> Resp {
        let request = match runner.request(args) {
            Ok(request) => request,
            Err(error) => return error,
        };
        let scripting = self.scripting();
        let mut env = patiently(&scripting.env);
        let sha = if runner.by_sha {
            match sha_of(request.script).filter(|sha| env.exists(sha)) {
                Some(sha) => sha,
                None => return Resp::error(NO_SCRIPT),
            }
        } else {
            match env.prepare(request.script) {
                Ok(sha) => sha,
                Err(error) => return error,
            }
        };
        let flags = env.flags(&sha).unwrap_or_default();
        if runner.read_only && flags.shebang && !flags.no_writes {
            return Resp::error(WRITE_FLAG_ON_RO);
        }
        let mut host = Held {
            engine: self,
            running,
            outside,
            db,
            now,
            read_only: runner.read_only || flags.no_writes,
            wrote: false,
        };
        let _began = scripting.begin(false);
        env.run_sha(&sha, request.keys, request.args, resp3, &mut host)
            .unwrap_or_else(|| Resp::error(NO_SCRIPT))
    }

    /// `SCRIPT LOAD script | EXISTS sha1 [sha1 ...] | FLUSH [ASYNC|SYNC] |
    /// KILL | DEBUG YES|SYNC|NO | HELP`. `args` is what follows the name.
    ///
    /// The scripts are the server's: every connection finds what any of
    /// them loaded, until `SCRIPT FLUSH` or a restart. `SCRIPT DEBUG` is
    /// answered as the reference answers it, and there is no debugger: a
    /// script run after `SCRIPT DEBUG YES` runs as it always does. The
    /// reference refuses `SCRIPT DEBUG` to a connection it still owes
    /// replies, which is always so in a transaction (`queued`); that it also
    /// refuses the later commands of a pipeline is not done here.
    pub(crate) fn script(&self, args: &[Bytes], queued: bool) -> Reply {
        let whole: Vec<Bytes> = std::iter::once(Bytes::from_static(b"SCRIPT")).chain(args.iter().cloned()).collect();
        let row = command::describe(&whole)?;
        let rest = &args[1..];
        let scripting = self.scripting();
        match row.name {
            "SCRIPT|LOAD" => {
                let sha = patiently(&scripting.env).load(&rest[0])?;
                Ok(Resp::Bulk(Bytes::from(hex(&sha))))
            }
            "SCRIPT|EXISTS" => {
                let env = patiently(&scripting.env);
                let known = |text: &Bytes| sha_of(text).is_some_and(|sha| env.exists(&sha));
                Ok(Resp::Array(rest.iter().map(|text| Resp::Integer(known(text) as i64)).collect()))
            }
            "SCRIPT|FLUSH" => {
                match rest {
                    [] => {}
                    [mode] if mode.eq_ignore_ascii_case(b"SYNC") || mode.eq_ignore_ascii_case(b"ASYNC") => {}
                    _ => return Err(Resp::error("ERR SCRIPT FLUSH only support SYNC|ASYNC option")),
                }
                patiently(&scripting.env).flush();
                Ok(Resp::ok())
            }
            "SCRIPT|KILL" => Ok(scripting.kill(false)),
            "SCRIPT|DEBUG" if queued => Err(Resp::error("ERR SCRIPT DEBUG must be called outside a pipeline")),
            "SCRIPT|DEBUG" => {
                let mode = &rest[0];
                if [&b"YES"[..], b"SYNC", b"NO"].iter().any(|known| mode.eq_ignore_ascii_case(known)) {
                    Ok(Resp::ok())
                } else {
                    Err(Resp::error("ERR Use SCRIPT DEBUG YES/SYNC/NO"))
                }
            }
            "SCRIPT|HELP" => Ok(Resp::Array(SCRIPT_HELP.iter().map(|line| Resp::simple(line)).collect())),
            _ => Err(error_from_bytes(b"ERR unknown subcommand")),
        }
    }

    /// Change how long a script may run before the server is busy
    /// ([`TIME_LIMIT`] unless this is called). For tests, which cannot
    /// wait five seconds for each case.
    pub fn set_script_time_limit(&self, limit: Duration) {
        self.scripting().time_limit.store(limit.as_millis() as u64, Ordering::Relaxed);
    }
}
