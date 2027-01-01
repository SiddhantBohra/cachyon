//! Scripts: `EVAL`, `EVALSHA` and their read-only forms, and `SCRIPT`;
//! and functions: `FCALL`, `FCALL_RO` and `FUNCTION`.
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
//! # Functions
//!
//! A function is a script the server keeps under a name: `FUNCTION LOAD`
//! runs a library once, which registers its functions, and `FCALL` calls
//! one. A call runs exactly as a script does, under the same hold, with the
//! same journal and the same limits. The libraries have an interpreter of
//! their own ([`crate::lua::functions`]), since what a library keeps
//! between calls is not for `EVAL` to see, nor the other way around.
//!
//! Unlike the scripts of `EVAL`, the libraries are data: they outlive a
//! restart. So the commands that change them (`FUNCTION LOAD`, `DELETE`,
//! `FLUSH` and `RESTORE`) are logged, as themselves, since each does the
//! same again to the same libraries; and a snapshot holds the libraries
//! there were at its cut ([`Journal::set_libraries`](crate::journal::Journal::set_libraries)).
//! For both, the libraries are only ever changed **under the lock of shard
//! 0**, which stands for them: that lock orders the records of the changes
//! among themselves, it is one of those a transaction that queued such a
//! command holds, so that the change is part of the transaction's record,
//! and it is one of those a snapshot's cut holds, so that the cut falls
//! before a change or after it. `FLUSHALL` leaves the libraries alone, as
//! on the reference.
//!
//! # Locks
//!
//! The order is: **the shards, ascending; then the interpreter; then the
//! journal.** `EXEC` holds its shards before it knows a queued `EVAL` needs
//! the interpreter, so a script on its own takes them in that order too.
//! A script on its own first waits for its turn among scripts
//! ([`Scripting::turn`]), which nothing that holds a lock ever waits for.
//! `SCRIPT LOAD`, `EXISTS` and `FLUSH` take the interpreter alone, and so
//! do `FUNCTION LIST` and `DUMP` that of the functions; the commands that
//! change the libraries take shard 0 and then it. `SCRIPT KILL`, `FUNCTION
//! KILL` and `FUNCTION STATS` take nothing a script holds: they read or
//! change [`Scripting::state`], which the running script looks at now and
//! then, and what else `FUNCTION STATS` says is kept beside the
//! interpreter for it.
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
use crate::commands::keyspace::{database_index, glob_match};
use crate::engine::{error_from_bytes, wrong_arity, Engine, Reply, NOT_INTEGER};
use crate::lua::functions::{FunctionEnv, Restore};
use crate::lua::script::{hex, sha1, Flags, Limits, Recent, ScriptEnv, ScriptHost, EVAL_SCRIPTS};
use crate::lua::STACK_NEEDED;
use crate::persist::Ticket;
use crate::resp::{ProtocolScope, Resp};
use crate::store::{now_ms, patiently};
use crate::transaction::Running;
use crate::xxh3::RandomXxh3;
use bytes::Bytes;
use parking_lot::{Mutex, MutexGuard, RwLock};
use std::cell::Cell;
use std::collections::HashMap;
use std::sync::atomic::{AtomicU64, AtomicUsize, Ordering};
use std::sync::Arc;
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

/// How long a library may take to load (`FUNCTION LOAD`), as on the
/// reference.
pub(crate) const LOAD_TIMEOUT: Duration = Duration::from_millis(500);

/// What `FUNCTION HELP` prints.
const FUNCTION_HELP: &[&str] = &[
    "FUNCTION <subcommand> [<arg> [value] [opt] ...]. Subcommands are:",
    "LOAD [REPLACE] <FUNCTION CODE>",
    "    Create a new library with the given library name and code.",
    "DELETE <LIBRARY NAME>",
    "    Delete the given library.",
    "LIST [LIBRARYNAME PATTERN] [WITHCODE]",
    "    Return general information on all the libraries:",
    "    * Library name",
    "    * The engine used to run the Library",
    "    * Functions list",
    "    * Library code (if WITHCODE is given)",
    "    It also possible to get only function that matches a pattern using LIBRARYNAME argument.",
    "STATS",
    "    Return information about the current function running:",
    "    * Function name",
    "    * Command used to run the function",
    "    * Duration in MS that the function is running",
    "    If no function is running, return nil",
    "    In addition, returns a list of available engines.",
    "KILL",
    "    Kill the current running function.",
    "FLUSH [ASYNC|SYNC]",
    "    Delete all the libraries.",
    "    When called without the optional mode argument, the behavior is determined by the",
    "    lazyfree-lazy-user-flush configuration directive. Valid modes are:",
    "    * ASYNC: Asynchronously flush the libraries.",
    "    * SYNC: Synchronously flush the libraries.",
    "DUMP",
    "    Return a serialized payload representing the current libraries, can be restored using FUNCTION RESTORE command",
    "RESTORE <PAYLOAD> [FLUSH|APPEND|REPLACE]",
    "    Restore the libraries represented by the given payload, it is possible to give a restore policy to",
    "    control how to handle existing libraries (default APPEND):",
    "    * FLUSH: delete all existing libraries.",
    "    * APPEND: appends the restored libraries to the existing libraries. On collision, abort.",
    "    * REPLACE: appends the restored libraries to the existing libraries, On collision, replace the old",
    "      libraries with the new libraries (notice that even on this option there is a chance of failure",
    "      in case of functions name collision with another library).",
    "HELP",
    "    Print this help.",
];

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

/// One of the commands that call a function.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct Caller {
    /// The command promises that the function writes nothing (`FCALL_RO`).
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
    /// It calls a function.
    Call(Caller),
    /// `FUNCTION`.
    Function,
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
            5 if is(b"FCALL") => Some(Kind::Call(Caller { read_only: false, spelling: "fcall" })),
            6 if is(b"SCRIPT") => Some(Kind::Script),
            7 if is(b"EVALSHA") => run(true, false, "evalsha"),
            7 if is(b"EVAL_RO") => run(false, true, "eval_ro"),
            8 if is(b"FCALL_RO") => Some(Kind::Call(Caller { read_only: true, spelling: "fcall_ro" })),
            8 if is(b"FUNCTION") => Some(Kind::Function),
            10 if is(b"EVALSHA_RO") => run(true, true, "evalsha_ro"),
            _ => None,
        }
    }

    /// Whether `name` is a command that may run a script, a function or
    /// the text of a library (`FUNCTION LOAD` and `RESTORE` do), and so
    /// needs the stack for one.
    pub(crate) fn runs_script(name: &[u8]) -> bool {
        matches!(Kind::of(name), Some(Kind::Run(_) | Kind::Call(_) | Kind::Function))
    }
}

/// Whether `args`, a `FUNCTION` command, is one that runs the text of a
/// library.
fn runs_a_library(args: &[Bytes]) -> bool {
    args.get(1).is_some_and(|subcommand| {
        subcommand.eq_ignore_ascii_case(b"LOAD") || subcommand.eq_ignore_ascii_case(b"RESTORE")
    })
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

/// Number of per-worker Lua VM slots in [`Scripting::vms`]. Sized above
/// typical core counts so each Tokio worker gets a dedicated, cache-line-
/// isolated VM with zero cross-core lock contention.
const VM_SLOTS: usize = 32;

/// Maximum script length eligible for static `KEYS`-scoped concurrent analysis.
const FAST_SCRIPT_MAX_BYTES: usize = 4096;

/// Maximum `KEYS[k]` index eligible for the stack-allocated concurrent hold.
const FAST_MAX_KEYS: usize = 16;

/// Authoritative catalog entry for a loaded or `EVAL`-compiled script.
struct CatalogEntry {
    code: Bytes,
    flags: Flags,
    /// `Some(max_k)` when [`classify_fast_keys`] proved the script is acyclic,
    /// bounded, and accesses only declared `KEYS[1..=max_k]` through
    /// single-key or all-key commands; `None` requires [`Store::hold`] on all
    /// shards (`FullHold`).
    fast_max_key: Option<usize>,
    /// Place in [`ScriptCatalog::recent`] when compiled by `EVAL`; `None` when
    /// loaded by `SCRIPT LOAD` (kept until `SCRIPT FLUSH`).
    place: Option<u32>,
}

/// Authoritative server-wide catalog of scripts (`SCRIPT LOAD`/`EXISTS`/`FLUSH`
/// and the 500-entry `EVAL` LRU). Always a strict leaf lock: never acquire any
/// shard, VM, `turn`, or journal lock while holding `catalog`.
struct ScriptCatalog {
    scripts: HashMap<[u8; 20], CatalogEntry, RandomXxh3>,
    recent: Recent,
    /// Incremented on every `SCRIPT FLUSH` so worker VMs flush lazily on next
    /// use without taking all VM locks up front.
    generation: u64,
}

impl ScriptCatalog {
    fn new() -> Self {
        Self {
            scripts: HashMap::with_hasher(RandomXxh3::default()),
            recent: Recent::new(),
            generation: 0,
        }
    }
}

/// One worker thread's compiled Lua environment.
struct WorkerVm {
    env: ScriptEnv,
    generation: u64,
}

/// Cache-line-isolated VM mutex so worker threads never false-share locks.
#[repr(align(128))]
struct PaddedVm(Mutex<Option<WorkerVm>>);

/// Copy-only metadata returned by [`Engine::resolve_catalog_script`].
#[derive(Clone, Copy)]
struct ResolvedScript {
    sha: [u8; 20],
    flags: Flags,
    fast_max_key: Option<usize>,
    generation: u64,
}

static NEXT_VM_SLOT: AtomicUsize = AtomicUsize::new(0);

thread_local! {
    static MY_VM_SLOT: Cell<usize> = const { Cell::new(usize::MAX) };
}

/// The interpreter pool and its script catalog, which belong to the server and
/// not to a connection, and what other threads may know of a full-hold script
/// that is running.
pub(crate) struct Scripting {
    /// Authoritative script catalog (strict leaf lock).
    catalog: RwLock<ScriptCatalog>,
    /// Lazy per-worker Lua VMs for `EVAL`/`EVALSHA`. Taken after the shards
    /// when running a script.
    vms: [PaddedVm; VM_SLOTS],
    /// Zero when no full-hold script or function runs. Otherwise [`RUNNING`]
    /// and the other flags in the low [`FLAG_BITS`] bits, and above them when
    /// the script started, in microseconds since `epoch`. One word, so that
    /// whoever kills a script kills the one it looked at, and so that a
    /// connection reads one word before each of its commands.
    state: AtomicU64,
    epoch: Instant,
    /// [`TIME_LIMIT`], in milliseconds, unless a test has set another.
    time_limit: AtomicU64,
    /// Woken when a script ends.
    changed: tokio::sync::Notify,
    /// Held by the full-hold script or function whose turn it is to take all
    /// shards: see [`Scripting::turn`].
    turn: Mutex<()>,
    /// The libraries of functions and their interpreter. Locked for as
    /// long as a function runs, and taken after the shards; changed only
    /// under the lock of shard 0 (see "Functions" in the module docs).
    /// Shared with the journal, whose snapshots read the libraries.
    functions: Arc<Mutex<FunctionEnv>>,
    /// How many libraries there are and how many functions, for `FUNCTION
    /// STATS`, which must not wait for the interpreter.
    libraries: AtomicUsize,
    registered: AtomicUsize,
    /// The function that is running: its name and the command that called
    /// it, for `FUNCTION STATS`.
    calling: Mutex<Option<(Bytes, Vec<Bytes>)>>,
    /// Prepared `HIMPORT` fieldsets for `EVAL` scripts and `FCALL` functions.
    eval_fieldsets: crate::commands::hashes::Fieldsets,
    func_fieldsets: crate::commands::hashes::Fieldsets,
}

impl Scripting {
    pub(crate) fn new() -> Scripting {
        let limits = Limits { time: None, memory: None, check_every: Some(CHECK_EVERY) };
        let mut functions = FunctionEnv::new();
        functions.set_limits(limits);
        Scripting {
            catalog: RwLock::new(ScriptCatalog::new()),
            vms: std::array::from_fn(|_| PaddedVm(Mutex::new(None))),
            functions: Arc::new(Mutex::new(functions)),
            libraries: AtomicUsize::new(0),
            registered: AtomicUsize::new(0),
            calling: Mutex::new(None),
            eval_fieldsets: crate::commands::hashes::Fieldsets::default(),
            func_fieldsets: crate::commands::hashes::Fieldsets::default(),
            state: AtomicU64::new(0),
            epoch: Instant::now(),
            time_limit: AtomicU64::new(TIME_LIMIT.as_millis() as u64),
            changed: tokio::sync::Notify::new(),
            turn: Mutex::new(()),
        }
    }

    fn lock_vm(&self) -> MutexGuard<'_, Option<WorkerVm>> {
        let slot = MY_VM_SLOT.with(|cell| {
            let s = cell.get();
            if s < VM_SLOTS {
                s
            } else {
                let assigned = NEXT_VM_SLOT.fetch_add(1, Ordering::Relaxed) % VM_SLOTS;
                cell.set(assigned);
                assigned
            }
        });
        if let Some(guard) = self.vms[slot].0.try_lock() {
            return guard;
        }
        for offset in 1..VM_SLOTS {
            let idx = (slot + offset) % VM_SLOTS;
            if let Some(guard) = self.vms[idx].0.try_lock() {
                return guard;
            }
        }
        patiently(&self.vms[slot].0)
    }

    fn ensure_vm_ready(slot: &mut Option<WorkerVm>, generation: u64) -> &mut WorkerVm {
        let vm = slot.get_or_insert_with(|| {
            let mut env = ScriptEnv::new();
            env.set_limits(Limits {
                time: None,
                memory: None,
                check_every: Some(CHECK_EVERY),
            });
            WorkerVm { env, generation }
        });
        if vm.generation != generation {
            vm.env.flush();
            vm.generation = generation;
        }
        vm
    }

    /// Run a resolved script in a worker VM, compiling it into this VM once if
    /// needed (fetching source from the leaf catalog lock).
    fn run_resolved_in_vm(
        &self,
        resolved: ResolvedScript,
        keys: &[Bytes],
        args: &[Bytes],
        resp3: bool,
        host: &mut dyn ScriptHost,
    ) -> Resp {
        let mut guard = self.lock_vm();
        let vm = Self::ensure_vm_ready(&mut guard, resolved.generation);
        if !vm.env.exists(&resolved.sha) {
            let fetched = {
                let cat = self.catalog.read();
                cat.scripts
                    .get(&resolved.sha)
                    .map(|entry| (entry.code.clone(), entry.place.is_some(), cat.generation))
            };
            let Some((code, is_recent, gen_now)) = fetched else {
                return Resp::error(NO_SCRIPT);
            };
            if vm.generation != gen_now {
                vm.env.flush();
                vm.generation = gen_now;
            }
            let compile = if is_recent {
                vm.env.prepare(&code)
            } else {
                vm.env.load(&code)
            };
            if let Err(err) = compile {
                return err;
            }
        }
        vm.env
            .run_sha(&resolved.sha, keys, args, resp3, host)
            .unwrap_or_else(|| Resp::error(NO_SCRIPT))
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
        let (function, _) = self.busy_for()?;
        Some(if function { BUSY_FUNCTION } else { BUSY_SCRIPT })
    }

    /// If the server is busy: whether with a function, and how long what
    /// it is busy with has run.
    fn busy_for(&self) -> Option<(bool, Duration)> {
        let state = self.state.load(Ordering::Acquire);
        let run = self.run_of(state)?;
        (run >= self.limit()).then_some((state & FUNCTION != 0, run))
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

    /// The libraries were changed: note how many there are now.
    fn count(&self, functions: &FunctionEnv) {
        let (libraries, registered) = functions.counts();
        self.libraries.store(libraries, Ordering::Release);
        self.registered.store(registered, Ordering::Release);
    }

    /// The texts of the libraries, in the order of their names: what a
    /// snapshot keeps of them. To be called with shard 0 locked.
    pub(crate) fn libraries(&self) -> impl Fn() -> Vec<Bytes> + Send + Sync + 'static {
        let functions = Arc::clone(&self.functions);
        move || patiently(&functions).libraries().map(|library| library.code.clone()).collect()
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
    let caller = crate::acl::caller();
    let fieldsets = crate::commands::hashes::current_fieldsets();
    let cluster_flags = crate::cluster::current_client_flags();
    // Whose command this is, for `crate::tracking`.
    let tracking = crate::tracking::context();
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
                // And the user the script runs for.
                let _user = crate::acl::Scope::enter(caller);
                let _fieldsets = crate::commands::hashes::FieldsetScope::enter(fieldsets);
                let _cluster_flags =
                    crate::cluster::ClientFlagsScope::enter(cluster_flags.0, cluster_flags.1);
                let (done, written) = crate::tracking::adopted(tracking, work);
                (done, written, crate::store::hold_stats())
            })
            .expect("a thread to run a script on")
            .join()
    });
    match done {
        Ok((done, written, stats)) => {
            crate::tracking::rejoin(written);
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
    /// Hash slot locked in by the script's declared keys (in cluster mode).
    cluster_slot: Option<u16>,
    /// True when running on the concurrent `KEYS`-scoped fast path (does not
    /// touch [`Scripting::state`]).
    fast_path: bool,
}

impl ScriptHost for Held<'_, '_> {
    fn command(&mut self, args: &[Bytes], resp3: bool) -> Resp {
        let (row, writes) = match command::from_script(args, self.read_only) {
            Ok(found) => found,
            Err(refused) => return Resp::error(refused.message()),
        };
        // What the script's caller may not run, the script may not either.
        if let Some(refusal) = crate::acl::refused_in_script(row, args) {
            return refusal;
        }
        self.engine.stats().scripted();
        // It runs from here on, and is timed, logged and shown to the
        // monitors as a command of its own: see `crate::diagnostics`.
        let started = std::time::Instant::now();
        let reply = self.run(row, writes, args, resp3);
        self.engine.diagnostics().called_by_script(row, self.db, args, started);
        reply
    }

    fn killed(&mut self) -> bool {
        if self.fast_path {
            return false;
        }
        self.engine.scripting().poll()
    }

    fn permitted(&mut self, args: &[Bytes]) -> Result<bool, &'static str> {
        match command::lookup(args) {
            Ok(row) => Ok(crate::acl::permitted_in_script(row, args)),
            Err(Refused::Arity) => Err("ERR Wrong number of args for redis.acl_check_cmd()"),
            Err(_) => Err("ERR Invalid command passed to redis.acl_check_cmd()"),
        }
    }
}

impl Held<'_, '_> {
    /// Run `args`, which is the command `row` and may be called.
    fn run(&mut self, row: &crate::commands::table::Command, writes: bool, args: &[Bytes], resp3: bool) -> Resp {
        if writes && self.engine.replication().write_guard_active() {
            if let Some(refusal) = self.engine.replication().write_refusal_for_write() {
                return refusal;
            }
        }
        if writes && !self.wrote {
            if !self.fast_path && !self.engine.scripting().writes() {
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
                        if self.engine.cluster().is_enabled() && db != 0 {
                            return Resp::error("ERR SELECT is not allowed in cluster mode");
                        }
                        self.db = db;
                        Resp::ok()
                    }
                    Err(error) => error,
                }
            }
            // The clock does not move while a script runs, on the reference
            // either: it is the script's one reading of it.
            "TIME" => {
                let part = |number: u64| Resp::Bulk(Bytes::from(number.to_string()));
                return Resp::Array(vec![part(self.now / 1000), part(self.now % 1000 * 1000)]);
            }
            // What the engine keeps of its own, and no command module has.
            name if name.starts_with("SLOWLOG|") => {
                return self.engine.diagnostics().slowlog(args).unwrap_or_else(|error| error);
            }
            "LATENCY|HELP" => return self.engine.diagnostics().latency(args).unwrap_or_else(|error| error),
            // What only a server with connections can answer.
            name if name.starts_with("PUB") || name == "SPUBLISH" || name == "CLIENT|HELP" || name == "ACL|HELP" => {
                if let Some(reply) = self.running.run_outside(|| (self.outside)(args)) {
                    return reply;
                }
            }
            _ => {}
        }
        if self.engine.cluster().is_enabled() && !row.key_specs.is_empty() {
            if let Ok(keys) = command::keys(row, args) {
                if !keys.is_empty() {
                    let is_write = !command::has_flag(row, "readonly");
                    let is_restore_asking = row.name == "RESTORE-ASKING";
                    let (client_readonly, client_asking) = crate::cluster::current_client_flags();
                    match self.engine.cluster().check_keys(
                        self.engine,
                        &keys,
                        is_write,
                        is_restore_asking,
                        client_readonly,
                        client_asking,
                    ) {
                        Ok(slot) => {
                            if let Some(prev) = self.cluster_slot {
                                if prev != slot {
                                    return Resp::error(
                                        "CROSSSLOT Keys in request don't hash to the same slot",
                                    );
                                }
                            } else {
                                self.cluster_slot = Some(slot);
                            }
                        }
                        Err(err) => return err,
                    }
                }
            }
        }
        // What the script reads is remembered for a connection that tracks.
        crate::tracking::remember_in_script(self.engine.store(), row, args);
        // The few commands whose work depends on the protocol are told the
        // script's.
        let _protocol = ProtocolScope::set(resp3);
        let (engine, db, now) = (self.engine, self.db, self.now);
        let run = || engine.dispatch_held(db, args, now);
        self.running.step(db, args, now, run)
    }
}

impl Engine {
    /// Resolve `script` (source or 40-hex SHA-1) in [`Scripting::catalog`],
    /// compiling new `EVAL` scripts in a worker VM without holding `catalog`
    /// or any shard lock.
    fn resolve_catalog_script(&self, runner: Runner, script: &Bytes) -> Result<ResolvedScript, Resp> {
        let scripting = self.scripting();
        if runner.by_sha {
            let Some(sha) = sha_of(script) else {
                return Err(Resp::error(NO_SCRIPT));
            };
            let hit = {
                let cat = scripting.catalog.read();
                cat.scripts
                    .get(&sha)
                    .map(|e| (e.flags, e.fast_max_key, cat.generation, e.place.is_some()))
            };
            let Some((flags, fast_max_key, generation, is_recent)) = hit else {
                return Err(Resp::error(NO_SCRIPT));
            };
            if !is_recent {
                return Ok(ResolvedScript { sha, flags, fast_max_key, generation });
            }
            let mut cat = scripting.catalog.write();
            let Some((flags, fast_max_key, place)) = cat
                .scripts
                .get(&sha)
                .map(|e| (e.flags, e.fast_max_key, e.place))
            else {
                return Err(Resp::error(NO_SCRIPT));
            };
            if let Some(place) = place {
                cat.recent.touch(place);
            }
            return Ok(ResolvedScript { sha, flags, fast_max_key, generation: cat.generation });
        }

        let sha = sha1(script);
        let hit = {
            let cat = scripting.catalog.read();
            cat.scripts
                .get(&sha)
                .map(|e| (e.flags, e.fast_max_key, cat.generation, e.place.is_some()))
        };
        if let Some((flags, fast_max_key, generation, is_recent)) = hit {
            if !is_recent {
                return Ok(ResolvedScript { sha, flags, fast_max_key, generation });
            }
            let mut cat = scripting.catalog.write();
            if let Some((flags, fast_max_key, place)) = cat
                .scripts
                .get(&sha)
                .map(|e| (e.flags, e.fast_max_key, e.place))
            {
                if let Some(place) = place {
                    cat.recent.touch(place);
                }
                return Ok(ResolvedScript { sha, flags, fast_max_key, generation: cat.generation });
            }
        }

        // Cold `EVAL`: compile and validate in a worker VM first (so a syntax
        // or shebang error pushes nothing out of `catalog.recent`).
        let gen_before = scripting.catalog.read().generation;
        let flags = {
            let mut guard = scripting.lock_vm();
            let vm = Scripting::ensure_vm_ready(&mut guard, gen_before);
            vm.env.prepare(script)?;
            vm.env.flags(&sha).unwrap_or_default()
        };
        let fast_max_key = classify_fast_keys(script, flags);

        let mut cat = scripting.catalog.write();
        if let Some((flags, fast_max_key, place)) = cat
            .scripts
            .get(&sha)
            .map(|e| (e.flags, e.fast_max_key, e.place))
        {
            if let Some(place) = place {
                cat.recent.touch(place);
            }
            return Ok(ResolvedScript { sha, flags, fast_max_key, generation: cat.generation });
        }
        while cat.recent.len() >= EVAL_SCRIPTS {
            let Some(old) = cat.recent.take_oldest() else {
                break;
            };
            cat.scripts.remove(&old);
        }
        let place = cat.recent.add(sha);
        let generation = cat.generation;
        cat.scripts.insert(
            sha,
            CatalogEntry {
                code: script.clone(),
                flags,
                fast_max_key,
                place: Some(place),
            },
        );
        Ok(ResolvedScript { sha, flags, fast_max_key, generation })
    }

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
        // What is wrong with the command itself is said without stopping
        // the server for it.
        let refused = match kind {
            Kind::Run(runner) => runner.request(args).err(),
            Kind::Call(caller) => (args.len() < 3).then(|| wrong_arity(caller.spelling)),
            Kind::Script => return (self.script(&args[1..], false).unwrap_or_else(|error| error), None),
            Kind::Function => return self.function_command(db, args, now),
        };
        if let Some(error) = refused {
            return (error, None);
        }
        let (reply, ticket, repl_offset) = on_script_stack(move || {
            let store = self.store();
            match kind {
                Kind::Call(caller) => {
                    let turn = self.scripting().turn();
                    let mut running = self.running(store.hold((0..store.shard_count()).collect()));
                    let now = now.unwrap_or_else(now_ms);
                    let reply = self.run_function(&mut running, caller, db, args, resp3, outside, now);
                    let (ticket, repl_offset) = running.commit_with_offset();
                    drop(running);
                    drop(turn);
                    self.serve_blocked();
                    (reply, ticket, repl_offset)
                }
                Kind::Run(runner) => {
                    let request = runner.request(args).expect("checked above");
                    let resolved = match self.resolve_catalog_script(runner, request.script) {
                        Ok(resolved) => resolved,
                        Err(error) => return (error, None, None),
                    };
                    if runner.read_only && resolved.flags.shebang && !resolved.flags.no_writes {
                        return (Resp::error(WRITE_FLAG_ON_RO), None, None);
                    }
                    let scripting = self.scripting();
                    let use_fast = resolved
                        .fast_max_key
                        .is_some_and(|max_k| {
                            request.keys.len() >= max_k && request.keys.len() <= FAST_MAX_KEYS
                        })
                        && !scripting.running();
                    if use_fast {
                        let mut running = self.running(store.hold_keys(request.keys));
                        let now = now.unwrap_or_else(now_ms);
                        let cluster_slot = if self.cluster().is_enabled() && !request.keys.is_empty() {
                            let key_refs: Vec<&Bytes> = request.keys.iter().collect();
                            let (client_readonly, client_asking) =
                                crate::cluster::current_client_flags();
                            match self.cluster().check_keys(
                                self,
                                &key_refs,
                                !(runner.read_only || resolved.flags.no_writes),
                                false,
                                client_readonly,
                                client_asking,
                            ) {
                                Ok(slot) => Some(slot),
                                Err(err) => {
                                    drop(running);
                                    return (err, None, None);
                                }
                            }
                        } else {
                            None
                        };
                        let mut host = Held {
                            engine: self,
                            running: &mut running,
                            outside,
                            db,
                            now,
                            read_only: runner.read_only || resolved.flags.no_writes,
                            wrote: false,
                            cluster_slot,
                            fast_path: true,
                        };
                        let reply = scripting.run_resolved_in_vm(
                            resolved,
                            request.keys,
                            request.args,
                            resp3,
                            &mut host,
                        );
                        let (ticket, repl_offset) = running.commit_with_offset();
                        drop(running);
                        self.serve_blocked();
                        (reply, ticket, repl_offset)
                    } else {
                        let turn = scripting.turn();
                        let mut running =
                            self.running(store.hold((0..store.shard_count()).collect()));
                        let now = now.unwrap_or_else(now_ms);
                        let reply = self.run_resolved_full_hold(
                            &mut running,
                            runner,
                            resolved,
                            request,
                            db,
                            resp3,
                            outside,
                            now,
                        );
                        let (ticket, repl_offset) = running.commit_with_offset();
                        drop(running);
                        drop(turn);
                        // Once the script is over and the shards are released, those
                        // blocked on keys it gave something are served.
                        self.serve_blocked();
                        (reply, ticket, repl_offset)
                    }
                }
                Kind::Script | Kind::Function => unreachable!("answered above"),
            }
        });
        if let Some(off) = repl_offset {
            crate::replication::note_last_write_offset(off);
        }
        (reply, ticket)
    }

    #[allow(clippy::too_many_arguments)]
    fn run_resolved_full_hold<'e>(
        &'e self,
        running: &mut Running<'e>,
        runner: Runner,
        resolved: ResolvedScript,
        request: Request<'_>,
        db: u32,
        resp3: bool,
        outside: Outside<'_>,
        now: u64,
    ) -> Resp {
        if runner.read_only && resolved.flags.shebang && !resolved.flags.no_writes {
            return Resp::error(WRITE_FLAG_ON_RO);
        }
        let cluster_slot = if self.cluster().is_enabled() && !request.keys.is_empty() {
            let key_refs: Vec<&Bytes> = request.keys.iter().collect();
            let (client_readonly, client_asking) = crate::cluster::current_client_flags();
            match self.cluster().check_keys(
                self,
                &key_refs,
                !(runner.read_only || resolved.flags.no_writes),
                false,
                client_readonly,
                client_asking,
            ) {
                Ok(slot) => Some(slot),
                Err(err) => return err,
            }
        } else {
            None
        };
        let scripting = self.scripting();
        let mut host = Held {
            engine: self,
            running,
            outside,
            db,
            now,
            read_only: runner.read_only || resolved.flags.no_writes,
            wrote: false,
            cluster_slot,
            fast_path: false,
        };
        let _fieldsets =
            crate::commands::hashes::FieldsetScope::enter(Some(scripting.eval_fieldsets.clone()));
        let _began = scripting.begin(false);
        scripting.run_resolved_in_vm(resolved, request.keys, request.args, resp3, &mut host)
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
        let resolved = match self.resolve_catalog_script(runner, request.script) {
            Ok(resolved) => resolved,
            Err(error) => return error,
        };
        self.run_resolved_full_hold(running, runner, resolved, request, db, resp3, outside, now)
    }

    /// Call the function `args` asks for (`FCALL` or `FCALL_RO`) under
    /// `running`, which holds every shard: on its own, or as one command
    /// of a transaction.
    #[allow(clippy::too_many_arguments)]
    pub(crate) fn run_function<'e>(
        &'e self,
        running: &mut Running<'e>,
        caller: Caller,
        db: u32,
        args: &[Bytes],
        resp3: bool,
        outside: Outside<'_>,
        now: u64,
    ) -> Resp {
        let [_, name, numkeys, rest @ ..] = args else {
            return wrong_arity(caller.spelling);
        };
        let scripting = self.scripting();
        let mut env = patiently(&scripting.functions);
        // The function is looked for before anything else is read.
        let Some(function) = env.function(name) else {
            return Resp::error("ERR Function not found");
        };
        let (spelling, flags) = (function.name.clone(), function.flags);
        let Some(numkeys) = crate::engine::parse_i64(numkeys) else {
            return Resp::error("ERR Bad number of keys provided");
        };
        if numkeys > rest.len() as i64 {
            return Resp::error("ERR Number of keys can't be greater than number of args");
        }
        if numkeys < 0 {
            return Resp::error("ERR Number of keys can't be negative");
        }
        if caller.read_only && !flags.no_writes {
            return Resp::error(WRITE_FLAG_ON_RO);
        }
        let (keys, arguments) = rest.split_at(numkeys as usize);
        let cluster_slot = if self.cluster().is_enabled() && !keys.is_empty() {
            let key_refs: Vec<&Bytes> = keys.iter().collect();
            let (client_readonly, client_asking) = crate::cluster::current_client_flags();
            match self.cluster().check_keys(
                self,
                &key_refs,
                !(caller.read_only || flags.no_writes),
                false,
                client_readonly,
                client_asking,
            ) {
                Ok(slot) => Some(slot),
                Err(err) => return err,
            }
        } else {
            None
        };
        let mut host = Held {
            engine: self,
            running,
            outside,
            db,
            now,
            read_only: caller.read_only || flags.no_writes,
            wrote: false,
            cluster_slot,
            fast_path: false,
        };
        *scripting.calling.lock() = Some((spelling, args.to_vec()));
        let _fieldsets =
            crate::commands::hashes::FieldsetScope::enter(Some(scripting.func_fieldsets.clone()));
        let began = scripting.begin(true);
        let reply = env.call(name, keys, arguments, resp3, &mut host);
        drop(began);
        *scripting.calling.lock() = None;
        reply.unwrap_or_else(|| Resp::error("ERR Function not found"))
    }

    /// Run `args`, a `FUNCTION` command, for a connection in database `db`:
    /// as any command that is logged by what it changed is run, and where
    /// there is the stack for a library if it runs one.
    fn function_command(&self, db: u32, args: &[Bytes], now: Option<u64>) -> (Resp, Option<Ticket>) {
        let run = move || {
            let now = now.unwrap_or_else(now_ms);
            let active = self.store().hooks_active_flag();
            crate::journal::record_with(db, args, now, Some(active), || {
                self.dispatch(db, args, now)
            })
        };
        let (reply, ticket, repl_offset) = if runs_a_library(args) {
            on_script_stack(run)
        } else {
            run()
        };
        if let Some(off) = repl_offset {
            crate::replication::note_last_write_offset(off);
        }
        (reply, ticket)
    }

    /// A `FUNCTION` command read back from the log, which must do again
    /// what it did, however long it takes.
    pub(crate) fn replay_function(&self, args: &[Bytes]) -> Resp {
        on_script_stack(|| self.function(&args[1..], None).unwrap_or_else(|error| error))
    }

    /// Flush every Lua function library without marking shard 0 changed
    /// (used when replacing state from a replication snapshot before
    /// compacting the local journal).
    pub(crate) fn flush_libraries_for_snapshot(&self) {
        let scripting = self.scripting();
        let _libraries = self.store().lock_shard(0);
        let mut env = patiently(&scripting.functions);
        scripting.func_fieldsets.clear();
        if env.counts().0 != 0 {
            env.flush();
            scripting.count(&env);
        }
    }

    /// The library `code`, read back from a snapshot.
    pub(crate) fn restore_library(&self, code: &Bytes) -> Result<(), Resp> {
        on_script_stack(|| {
            let scripting = self.scripting();
            let _libraries = self.store().lock_shard(0);
            let mut env = patiently(&scripting.functions);
            env.load(code, true, None)?;
            scripting.count(&env);
            Ok(())
        })
    }

    /// `FUNCTION LOAD [REPLACE] code | DELETE name | FLUSH [ASYNC|SYNC] |
    /// LIST [LIBRARYNAME pattern] [WITHCODE] | STATS | KILL | DUMP |
    /// RESTORE payload [FLUSH|APPEND|REPLACE] | HELP`. `args` is what
    /// follows the name. A library may take `timeout` to load.
    ///
    /// The commands that change the libraries do it under the lock of
    /// shard 0, which they mark as changed, so that whoever runs them logs
    /// them: see "Functions" in the module docs. Whoever calls this for
    /// `LOAD` or `RESTORE` has the stack for a script.
    pub(crate) fn function(&self, args: &[Bytes], timeout: Option<Duration>) -> Reply {
        let whole: Vec<Bytes> = std::iter::once(Bytes::from_static(b"FUNCTION")).chain(args.iter().cloned()).collect();
        let row = command::describe(&whole)?;
        let rest = &args[1..];
        let scripting = self.scripting();
        let too_many = |subcommand: &str| {
            let text = format!(
                "ERR unknown subcommand or wrong number of arguments for '{subcommand}'. Try FUNCTION HELP."
            );
            Err(Resp::Error(Bytes::from(text)))
        };
        match row.name {
            "FUNCTION|LOAD" => {
                let (code, options) = rest.split_last().expect("the table asks for the code");
                if let Some(unknown) = options.iter().find(|option| !option.eq_ignore_ascii_case(b"REPLACE")) {
                    return Err(error_from_bytes(&[b"ERR Unknown option given: ", &unknown[..]].concat()));
                }
                let mut libraries = self.store().lock_shard(0);
                let mut env = patiently(&scripting.functions);
                let name = env.load(code, !options.is_empty(), timeout)?;
                scripting.count(&env);
                libraries.mark_changed();
                Ok(Resp::Bulk(name))
            }
            "FUNCTION|DELETE" => {
                let mut libraries = self.store().lock_shard(0);
                let mut env = patiently(&scripting.functions);
                if !env.delete(&rest[0]) {
                    return Err(Resp::error("ERR Library not found"));
                }
                scripting.count(&env);
                libraries.mark_changed();
                Ok(Resp::ok())
            }
            "FUNCTION|FLUSH" => {
                match rest {
                    [] => {}
                    [mode] if mode.eq_ignore_ascii_case(b"SYNC") || mode.eq_ignore_ascii_case(b"ASYNC") => {}
                    [_] => return Err(Resp::error("ERR FUNCTION FLUSH only supports SYNC|ASYNC option")),
                    _ => return too_many("FLUSH"),
                }
                let mut libraries = self.store().lock_shard(0);
                let mut env = patiently(&scripting.functions);
                scripting.func_fieldsets.clear();
                if env.counts().0 != 0 {
                    env.flush();
                    scripting.count(&env);
                    libraries.mark_changed();
                }
                Ok(Resp::ok())
            }
            "FUNCTION|RESTORE" => {
                let policy = match rest {
                    [_] => Restore::Append,
                    [_, policy] => {
                        let is = |name: &[u8]| policy.eq_ignore_ascii_case(name);
                        match () {
                            () if is(b"FLUSH") => Restore::Flush,
                            () if is(b"APPEND") => Restore::Append,
                            () if is(b"REPLACE") => Restore::Replace,
                            () => {
                                return Err(Resp::error(
                                    "ERR Wrong restore policy given, value should be either FLUSH, APPEND or REPLACE.",
                                ))
                            }
                        }
                    }
                    _ => return too_many("RESTORE"),
                };
                // Locked before the payload is so much as looked at: a
                // command that may change the libraries always asks for
                // their lock.
                let mut libraries = self.store().lock_shard(0);
                let codes = crate::commands::dump::dumped_libraries(&rest[0]).map_err(Resp::error)?;
                let mut env = patiently(&scripting.functions);
                let before = env.counts().0;
                env.restore(&codes, policy, timeout)?;
                scripting.count(&env);
                if before != 0 || !codes.is_empty() {
                    libraries.mark_changed();
                }
                Ok(Resp::ok())
            }
            "FUNCTION|LIST" => {
                let mut with_code = false;
                let mut pattern: Option<Vec<u8>> = None;
                let mut options = rest.iter();
                while let Some(option) = options.next() {
                    if !with_code && option.eq_ignore_ascii_case(b"WITHCODE") {
                        with_code = true;
                    } else if pattern.is_none() && option.eq_ignore_ascii_case(b"LIBRARYNAME") {
                        match options.next() {
                            // Names are told apart by case and found without.
                            Some(given) => pattern = Some(given.to_ascii_lowercase()),
                            None => return Err(Resp::error("ERR library name argument was not given")),
                        }
                    } else {
                        return Err(error_from_bytes(&[b"ERR Unknown argument ", &option[..]].concat()));
                    }
                }
                let env = patiently(&scripting.functions);
                let wanted = |name: &[u8]| {
                    pattern.as_ref().is_none_or(|pattern| glob_match(pattern, &name.to_ascii_lowercase()))
                };
                let libraries = env.libraries().filter(|library| wanted(&library.name)).map(|library| {
                    let functions = library.functions.iter().map(|function| {
                        Resp::Map(vec![
                            Resp::bulk("name"),
                            Resp::Bulk(function.name.clone()),
                            Resp::bulk("description"),
                            function.description.clone().map_or(Resp::Null, Resp::Bulk),
                            Resp::bulk("flags"),
                            Resp::Set(function.flag_names().into_iter().map(Resp::simple).collect()),
                        ])
                    });
                    let mut described = vec![
                        Resp::bulk("library_name"),
                        Resp::Bulk(library.name.clone()),
                        Resp::bulk("engine"),
                        Resp::bulk("LUA"),
                        Resp::bulk("functions"),
                        Resp::Array(functions.collect()),
                    ];
                    if with_code {
                        described.extend([Resp::bulk("library_code"), Resp::Bulk(library.code.clone())]);
                    }
                    Resp::Map(described)
                });
                Ok(Resp::Array(libraries.collect()))
            }
            "FUNCTION|STATS" => {
                // Said without the interpreter, which a function that runs
                // holds: this is answered while the server is busy.
                let running = match scripting.busy_for() {
                    // The server is busy with a script of `EVAL`.
                    Some((false, _)) => return Err(Resp::error(BUSY_SCRIPT)),
                    Some((true, run)) => scripting.calling.lock().clone().map(|(name, command)| {
                        Resp::Map(vec![
                            Resp::bulk("name"),
                            Resp::Bulk(name),
                            Resp::bulk("command"),
                            Resp::Array(command.into_iter().map(Resp::Bulk).collect()),
                            Resp::bulk("duration_ms"),
                            Resp::Integer(run.as_millis() as i64),
                        ])
                    }),
                    // Nothing runs, or what runs has not been at it for
                    // long: the reference would answer once it is over.
                    None => None,
                };
                let count = |counter: &AtomicUsize| Resp::Integer(counter.load(Ordering::Acquire) as i64);
                let engine = Resp::Map(vec![
                    Resp::bulk("libraries_count"),
                    count(&scripting.libraries),
                    Resp::bulk("functions_count"),
                    count(&scripting.registered),
                ]);
                Ok(Resp::Map(vec![
                    Resp::bulk("running_script"),
                    running.unwrap_or(Resp::Null),
                    Resp::bulk("engines"),
                    Resp::Map(vec![Resp::bulk("LUA"), engine]),
                ]))
            }
            "FUNCTION|KILL" => Ok(scripting.kill(true)),
            "FUNCTION|DUMP" => {
                let env = patiently(&scripting.functions);
                let payload = crate::commands::dump::dump_libraries(env.libraries().map(|library| &library.code[..]));
                Ok(Resp::Bulk(Bytes::from(payload)))
            }
            "FUNCTION|HELP" => Ok(Resp::Array(FUNCTION_HELP.iter().map(|line| Resp::simple(line)).collect())),
            _ => Err(error_from_bytes(b"ERR unknown subcommand")),
        }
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
                let code = &rest[0];
                let sha = sha1(code);
                if scripting.catalog.read().scripts.contains_key(&sha) {
                    return Ok(Resp::Bulk(Bytes::from(hex(&sha))));
                }
                let gen_before = scripting.catalog.read().generation;
                let flags = on_script_stack(|| {
                    let mut guard = scripting.lock_vm();
                    let vm = Scripting::ensure_vm_ready(&mut guard, gen_before);
                    vm.env.load(code)?;
                    Ok::<Flags, Resp>(vm.env.flags(&sha).unwrap_or_default())
                })?;
                let fast_max_key = classify_fast_keys(code, flags);
                let mut cat = scripting.catalog.write();
                cat.scripts.entry(sha).or_insert_with(|| CatalogEntry {
                    code: code.clone(),
                    flags,
                    fast_max_key,
                    place: None,
                });
                Ok(Resp::Bulk(Bytes::from(hex(&sha))))
            }
            "SCRIPT|EXISTS" => {
                let cat = scripting.catalog.read();
                let known = |text: &Bytes| sha_of(text).is_some_and(|sha| cat.scripts.contains_key(&sha));
                Ok(Resp::Array(rest.iter().map(|text| Resp::Integer(known(text) as i64)).collect()))
            }
            "SCRIPT|FLUSH" => {
                match rest {
                    [] => {}
                    [mode] if mode.eq_ignore_ascii_case(b"SYNC") || mode.eq_ignore_ascii_case(b"ASYNC") => {}
                    _ => return Err(Resp::error("ERR SCRIPT FLUSH only support SYNC|ASYNC option")),
                }
                let new_gen = {
                    let mut cat = scripting.catalog.write();
                    cat.scripts.clear();
                    cat.recent.clear();
                    cat.generation += 1;
                    cat.generation
                };
                scripting.eval_fieldsets.clear();
                for slot in &scripting.vms {
                    if let Some(mut guard) = slot.0.try_lock() {
                        if let Some(vm) = guard.as_mut() {
                            if vm.generation != new_gen {
                                vm.env.flush();
                                vm.generation = new_gen;
                            }
                        }
                    }
                }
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

    /// How long a script may run before the server is busy
    /// (`lua-time-limit`).
    pub fn script_time_limit(&self) -> Duration {
        self.scripting().limit()
    }

    /// Change how long a script may run before the server is busy
    /// ([`TIME_LIMIT`] unless this is called): `CONFIG SET lua-time-limit`,
    /// and tests, which cannot wait five seconds for each case.
    pub fn set_script_time_limit(&self, limit: Duration) {
        self.scripting().time_limit.store(limit.as_millis() as u64, Ordering::Relaxed);
    }
}

// ---------------------------------------------------------------------------
// Static KEYS-scoped fast-path analyzer
// ---------------------------------------------------------------------------

#[derive(Debug, PartialEq, Eq)]
enum Tok<'a> {
    Ident(&'a [u8]),
    Int(usize),
    OtherNum,
    PlainStr(&'a [u8]),
    OtherStr,
    Op2,
    Punct(u8),
}

/// Match a Lua long bracket `[=[` starting at `bytes[start] == b'['`.
/// Returns `Some((eq_count, body_start))` if valid.
fn match_long_bracket(bytes: &[u8], start: usize) -> Option<(usize, usize)> {
    if bytes.get(start) != Some(&b'[') {
        return None;
    }
    let mut i = start + 1;
    while bytes.get(i) == Some(&b'=') {
        i += 1;
    }
    if bytes.get(i) == Some(&b'[') {
        Some((i - start - 1, i + 1))
    } else {
        None
    }
}

/// Find the closing `]=...=]` matching `eq_count` equals signs starting from `from`.
/// Returns `Some((body_end, after_close))`.
fn find_long_close(bytes: &[u8], from: usize, eq_count: usize) -> Option<(usize, usize)> {
    let mut i = from;
    while i < bytes.len() {
        if bytes[i] == b']' {
            let mut j = i + 1;
            let mut eq = 0;
            while eq < eq_count && bytes.get(j) == Some(&b'=') {
                eq += 1;
                j += 1;
            }
            if eq == eq_count && bytes.get(j) == Some(&b']') {
                return Some((i, j + 1));
            }
        }
        i += 1;
    }
    None
}

fn lex_lua_for_fast_keys(script: &[u8]) -> Option<Vec<Tok<'_>>> {
    if script.len() > FAST_SCRIPT_MAX_BYTES || script.contains(&0) {
        return None;
    }
    let body = if script.starts_with(b"#!") {
        let nl = script.iter().position(|&b| b == b'\n')?;
        &script[nl + 1..]
    } else {
        script
    };
    let mut tokens = Vec::with_capacity(64);
    let mut i = 0usize;
    while i < body.len() {
        let b = body[i];
        if matches!(b, b' ' | b'\t' | b'\r' | b'\n' | 0x0b | 0x0c) {
            i += 1;
            continue;
        }
        // Comments: `--` or `--[=[...]=]`
        if b == b'-' && body.get(i + 1) == Some(&b'-') {
            i += 2;
            if let Some((eq, start)) = match_long_bracket(body, i) {
                let (_, after) = find_long_close(body, start, eq)?;
                i = after;
            } else {
                while i < body.len() && body[i] != b'\n' {
                    i += 1;
                }
            }
            continue;
        }
        // Long string `[=[...]=]`
        if b == b'[' {
            if let Some((eq, mut start)) = match_long_bracket(body, i) {
                let (end, after) = find_long_close(body, start, eq)?;
                if start < end && body[start] == b'\n' {
                    start += 1;
                }
                tokens.push(Tok::PlainStr(&body[start..end]));
                i = after;
                continue;
            }
            tokens.push(Tok::Punct(b'['));
            i += 1;
            continue;
        }
        // Quoted string `'...'` or `"..."`
        if b == b'\'' || b == b'"' {
            let quote = b;
            let start = i + 1;
            i += 1;
            let mut escaped = false;
            loop {
                if i >= body.len() {
                    return None;
                }
                let c = body[i];
                if c == quote {
                    if escaped {
                        tokens.push(Tok::OtherStr);
                    } else {
                        tokens.push(Tok::PlainStr(&body[start..i]));
                    }
                    i += 1;
                    break;
                }
                if c == b'\n' || c == b'\r' {
                    return None;
                }
                if c == b'\\' {
                    escaped = true;
                    i += 1;
                    if i >= body.len() {
                        return None;
                    }
                    let next = body[i];
                    if (next == b'\r' && body.get(i + 1) == Some(&b'\n'))
                        || (next == b'\n' && body.get(i + 1) == Some(&b'\r'))
                    {
                        i += 2;
                    } else if next.is_ascii_digit() {
                        i += 1;
                        for _ in 0..2 {
                            if body.get(i).is_some_and(u8::is_ascii_digit) {
                                i += 1;
                            } else {
                                break;
                            }
                        }
                    } else {
                        i += 1;
                    }
                    continue;
                }
                i += 1;
            }
            continue;
        }
        // Identifiers
        if b.is_ascii_alphabetic() || b == b'_' {
            let start = i;
            i += 1;
            while i < body.len() && (body[i].is_ascii_alphanumeric() || body[i] == b'_') {
                i += 1;
            }
            tokens.push(Tok::Ident(&body[start..i]));
            continue;
        }
        // Numbers
        if b.is_ascii_digit() || (b == b'.' && body.get(i + 1).is_some_and(u8::is_ascii_digit)) {
            let start = i;
            if b == b'0' && matches!(body.get(i + 1), Some(b'x' | b'X')) {
                i += 2;
                while i < body.len() && body[i].is_ascii_hexdigit() {
                    i += 1;
                }
                tokens.push(Tok::OtherNum);
                continue;
            }
            let mut pure_int = b.is_ascii_digit();
            while i < body.len() && body[i].is_ascii_digit() {
                i += 1;
            }
            if body.get(i) == Some(&b'.') && body.get(i + 1) != Some(&b'.') {
                pure_int = false;
                i += 1;
                while i < body.len() && body[i].is_ascii_digit() {
                    i += 1;
                }
            }
            if matches!(body.get(i), Some(b'e' | b'E')) {
                pure_int = false;
                i += 1;
                if matches!(body.get(i), Some(b'+' | b'-')) {
                    i += 1;
                }
                while i < body.len() && body[i].is_ascii_digit() {
                    i += 1;
                }
            }
            if body
                .get(i)
                .is_some_and(|c| c.is_ascii_alphabetic() || *c == b'_')
            {
                return None;
            }
            if pure_int {
                match std::str::from_utf8(&body[start..i]).ok().and_then(|s| s.parse::<usize>().ok()) {
                    Some(n) => tokens.push(Tok::Int(n)),
                    None => tokens.push(Tok::OtherNum),
                }
            } else {
                tokens.push(Tok::OtherNum);
            }
            continue;
        }
        // Two- and three-char operators
        let next = body.get(i + 1).copied();
        if matches!(
            (b, next),
            (b'=', Some(b'='))
                | (b'~', Some(b'='))
                | (b'<', Some(b'='))
                | (b'>', Some(b'='))
        ) {
            tokens.push(Tok::Op2);
            i += 2;
            continue;
        }
        if b == b'.' && next == Some(b'.') {
            i += if body.get(i + 2) == Some(&b'.') { 3 } else { 2 };
            tokens.push(Tok::Op2);
            continue;
        }
        if matches!(
            b,
            b'[' | b']'
                | b'('
                | b')'
                | b'{'
                | b'}'
                | b','
                | b'.'
                | b':'
                | b';'
                | b'='
                | b'+'
                | b'-'
                | b'*'
                | b'/'
                | b'%'
                | b'^'
                | b'#'
                | b'<'
                | b'>'
        ) {
            tokens.push(Tok::Punct(b));
            i += 1;
            continue;
        }
        return None;
    }
    Some(tokens)
}

fn is_single_key_arg1_command(cmd: &[u8]) -> bool {
    let mut upper = [0u8; 24];
    if cmd.is_empty() || cmd.len() > upper.len() {
        return false;
    }
    for (dst, &src) in upper.iter_mut().zip(cmd.iter()) {
        *dst = src.to_ascii_uppercase();
    }
    matches!(
        &upper[..cmd.len()],
        b"GET"
            | b"SET"
            | b"SETNX"
            | b"SETEX"
            | b"PSETEX"
            | b"GETSET"
            | b"GETDEL"
            | b"GETEX"
            | b"APPEND"
            | b"STRLEN"
            | b"SUBSTR"
            | b"GETRANGE"
            | b"SETRANGE"
            | b"INCR"
            | b"DECR"
            | b"INCRBY"
            | b"DECRBY"
            | b"INCRBYFLOAT"
            | b"TTL"
            | b"PTTL"
            | b"EXPIRE"
            | b"PEXPIRE"
            | b"EXPIREAT"
            | b"PEXPIREAT"
            | b"EXPIRETIME"
            | b"PEXPIRETIME"
            | b"PERSIST"
            | b"TYPE"
            | b"HGET"
            | b"HSET"
            | b"HSETNX"
            | b"HMSET"
            | b"HMGET"
            | b"HDEL"
            | b"HEXISTS"
            | b"HLEN"
            | b"HKEYS"
            | b"HVALS"
            | b"HGETALL"
            | b"HINCRBY"
            | b"HINCRBYFLOAT"
            | b"HSTRLEN"
            | b"HRANDFIELD"
            | b"LPUSH"
            | b"RPUSH"
            | b"LPUSHX"
            | b"RPUSHX"
            | b"LPOP"
            | b"RPOP"
            | b"LLEN"
            | b"LINDEX"
            | b"LRANGE"
            | b"LSET"
            | b"LTRIM"
            | b"LINSERT"
            | b"LREM"
            | b"LPOS"
            | b"SADD"
            | b"SREM"
            | b"SISMEMBER"
            | b"SMISMEMBER"
            | b"SCARD"
            | b"SMEMBERS"
            | b"SRANDMEMBER"
            | b"SPOP"
            | b"ZADD"
            | b"ZREM"
            | b"ZINCRBY"
            | b"ZSCORE"
            | b"ZMSCORE"
            | b"ZRANK"
            | b"ZREVRANK"
            | b"ZCARD"
            | b"ZCOUNT"
            | b"ZLEXCOUNT"
            | b"ZPOPMIN"
            | b"ZPOPMAX"
            | b"ZRANGE"
            | b"ZREVRANGE"
            | b"ZRANGEBYSCORE"
            | b"ZREVRANGEBYSCORE"
            | b"ZRANGEBYLEX"
            | b"ZREVRANGEBYLEX"
            | b"PFADD"
            | b"SETBIT"
            | b"GETBIT"
            | b"BITCOUNT"
            | b"BITPOS"
            | b"BITFIELD"
            | b"BITFIELD_RO"
            | b"JSON.GET"
            | b"JSON.SET"
            | b"JSON.DEL"
            | b"JSON.FORGET"
            | b"JSON.NUMINCRBY"
            | b"JSON.NUMMULTBY"
            | b"JSON.TYPE"
            | b"JSON.STRLEN"
            | b"JSON.STRAPPEND"
            | b"JSON.ARRLEN"
            | b"JSON.ARRAPPEND"
            | b"JSON.ARRINDEX"
            | b"JSON.ARRINSERT"
            | b"JSON.ARRPOP"
            | b"JSON.ARRTRIM"
            | b"JSON.OBJLEN"
            | b"JSON.OBJKEYS"
            | b"JSON.TOGGLE"
            | b"JSON.CLEAR"
            | b"JSON.MERGE"
            | b"XADD"
            | b"XLEN"
            | b"XRANGE"
            | b"XREVRANGE"
    )
}

fn is_all_args_keys_command(cmd: &[u8]) -> bool {
    let mut upper = [0u8; 16];
    if cmd.is_empty() || cmd.len() > upper.len() {
        return false;
    }
    for (dst, &src) in upper.iter_mut().zip(cmd.iter()) {
        *dst = src.to_ascii_uppercase();
    }
    matches!(
        &upper[..cmd.len()],
        b"DEL" | b"UNLINK" | b"EXISTS" | b"TOUCH" | b"MGET" | b"PFCOUNT" | b"SUNION" | b"SINTER" | b"SDIFF"
    )
}

/// Sound static analysis determining whether `script` can execute concurrently
/// holding only its declared `KEYS[1..=max_k]` shards (without `turn()` or a
/// full-store hold).
///
/// Returns `Some(max_k)` (with `1 <= max_k <= FAST_MAX_KEYS`) only when the
/// script is provably acyclic, bounded, does not mutate `KEYS`, and invokes
/// Redis only through single-key or all-key commands whose key arguments are
/// literal `KEYS[k]` slots. Any doubt returns `None` (`FullHold`).
pub(crate) fn classify_fast_keys(script: &[u8], flags: Flags) -> Option<usize> {
    // `no-cluster` flag bit is 4 in `Flags::others`.
    if flags.others & 4 != 0 {
        return None;
    }
    let tokens = lex_lua_for_fast_keys(script)?;
    let mut max_key = 0usize;

    let parse_key_slot = |at: usize| -> Option<usize> {
        match (
            tokens.get(at),
            tokens.get(at + 1),
            tokens.get(at + 2),
            tokens.get(at + 3),
        ) {
            (
                Some(Tok::Ident(b"KEYS")),
                Some(Tok::Punct(b'[')),
                Some(Tok::Int(k)),
                Some(Tok::Punct(b']')),
            ) if (1..=FAST_MAX_KEYS).contains(k) => Some(*k),
            _ => None,
        }
    };

    for (i, tok) in tokens.iter().enumerate() {
        let Tok::Ident(id) = tok else {
            continue;
        };
        let is_redis_pcall = *id == b"pcall"
            && i >= 2
            && matches!(
                (&tokens[i - 2], &tokens[i - 1]),
                (Tok::Ident(b"redis"), Tok::Punct(b'.'))
            );
        if matches!(
            *id,
            b"for"
                | b"while"
                | b"repeat"
                | b"function"
                | b"goto"
                | b"_G"
                | b"load"
                | b"loadstring"
                | b"coroutine"
                | b"debug"
                | b"xpcall"
                | b"setmetatable"
                | b"getmetatable"
                | b"rawset"
                | b"rawget"
                | b"setfenv"
                | b"getfenv"
                | b"rep"
                | b"find"
                | b"match"
                | b"gmatch"
                | b"gsub"
        ) || (*id == b"pcall" && !is_redis_pcall)
        {
            return None;
        }

        if *id == b"KEYS" {
            if i > 0 && matches!(tokens[i - 1], Tok::Punct(b'.' | b':')) {
                return None;
            }
            let k = parse_key_slot(i)?;
            if matches!(tokens.get(i + 4), Some(Tok::Punct(b'='))) {
                return None;
            }
            max_key = max_key.max(k);
            continue;
        }

        if *id == b"redis" {
            if i > 0 && matches!(tokens[i - 1], Tok::Punct(b'.' | b':')) {
                return None;
            }
            let (Some(Tok::Punct(b'.')), Some(Tok::Ident(method)), Some(Tok::Punct(b'('))) =
                (tokens.get(i + 1), tokens.get(i + 2), tokens.get(i + 3))
            else {
                return None;
            };
            match *method {
                b"error_reply" | b"status_reply" | b"sha1hex" | b"log" | b"setresp" => {}
                b"call" | b"pcall" => {
                    let (Some(Tok::PlainStr(cmd)), Some(Tok::Punct(b','))) =
                        (tokens.get(i + 4), tokens.get(i + 5))
                    else {
                        return None;
                    };
                    if is_single_key_arg1_command(cmd) {
                        let k = parse_key_slot(i + 6)?;
                        if !matches!(tokens.get(i + 10), Some(Tok::Punct(b',' | b')'))) {
                            return None;
                        }
                        max_key = max_key.max(k);
                    } else if is_all_args_keys_command(cmd) {
                        let mut pos = i + 6;
                        loop {
                            let k = parse_key_slot(pos)?;
                            max_key = max_key.max(k);
                            pos += 4;
                            match tokens.get(pos) {
                                Some(Tok::Punct(b',')) => pos += 1,
                                Some(Tok::Punct(b')')) => break,
                                _ => return None,
                            }
                        }
                    } else {
                        return None;
                    }
                }
                _ => return None,
            }
        }
    }

    (max_key >= 1).then_some(max_key)
}

#[cfg(test)]
mod fast_path_tests {
    use super::*;
    use crate::store::Store;

    #[test]
    fn classify_fast_keys_positive_and_negative_cases() {
        let plain = Flags::default();
        let ro = Flags { shebang: true, no_writes: true, others: 0 };
        let no_cluster = Flags { shebang: true, no_writes: false, others: 4 };

        // Positive cases: provably KEYS-scoped, acyclic, bounded.
        assert_eq!(
            classify_fast_keys(b"return redis.call('set', KEYS[1], ARGV[1])", plain),
            Some(1)
        );
        assert_eq!(
            classify_fast_keys(b"return redis.call('GET', KEYS[1])", ro),
            Some(1)
        );
        assert_eq!(
            classify_fast_keys(
                b"if redis.call('get', KEYS[1]) == ARGV[1] then return redis.call('del', KEYS[1]) else return 0 end",
                plain
            ),
            Some(1)
        );
        assert_eq!(
            classify_fast_keys(
                b"local c = redis.call('INCR', KEYS[1]); if tonumber(c) == 1 then redis.call('EXPIRE', KEYS[1], ARGV[1]) end; return c",
                plain
            ),
            Some(1)
        );
        assert_eq!(
            classify_fast_keys(
                b"local a = redis.call('GET', KEYS[1]); local b = redis.call('GET', KEYS[2]); redis.call('SET', KEYS[1], b or ''); redis.call('SET', KEYS[2], a or ''); return redis.call('MGET', KEYS[1], KEYS[2])",
                plain
            ),
            Some(2)
        );
        assert_eq!(
            classify_fast_keys(
                b"#!lua flags=no-writes\n-- comment\nreturn redis.pcall('JSON.GET', KEYS[1], '$')",
                ro
            ),
            Some(1)
        );

        // Negative cases: MUST fall back to FullHold (None).
        let rejected: &[(&str, &[u8], Flags)] = &[
            (
                "undeclared literal key (PRODUCE pattern)",
                b"redis.call('SET', KEYS[1], ARGV[1]); return redis.call('INCR', 'ss:produced')",
                plain,
            ),
            (
                "key concatenation suffix",
                b"return redis.call('GET', KEYS[1] .. ':suffix')",
                plain,
            ),
            (
                "for loop",
                b"for i = 1, 5 do redis.call('INCR', KEYS[1]) end; return 1",
                plain,
            ),
            (
                "while loop",
                b"while true do end",
                plain,
            ),
            (
                "repeat loop",
                b"repeat until true; return redis.call('GET', KEYS[1])",
                plain,
            ),
            (
                "function definition",
                b"local function f() return redis.call('GET', KEYS[1]) end return f()",
                plain,
            ),
            (
                "global pcall",
                b"return pcall(tonumber, KEYS[1])",
                plain,
            ),
            (
                "mutate KEYS table",
                b"KEYS = {'other'}; return redis.call('GET', KEYS[1])",
                plain,
            ),
            (
                "mutate KEYS slot",
                b"KEYS[1] = 'other'; return redis.call('GET', KEYS[1])",
                plain,
            ),
            (
                "pass KEYS table to table.insert",
                b"table.insert(KEYS, 'other'); return redis.call('GET', KEYS[1])",
                plain,
            ),
            (
                "SELECT command",
                b"redis.call('SELECT', 1); return redis.call('GET', KEYS[1])",
                plain,
            ),
            (
                "PUBLISH command",
                b"redis.call('PUBLISH', KEYS[1], ARGV[1])",
                plain,
            ),
            (
                "FLUSHALL command",
                b"redis.call('FLUSHALL'); return redis.call('GET', KEYS[1])",
                plain,
            ),
            (
                "HIMPORT command",
                b"return redis.call('HIMPORT', KEYS[1], ARGV[1])",
                plain,
            ),
            (
                "no-cluster flag",
                b"return redis.call('GET', KEYS[1])",
                no_cluster,
            ),
            (
                "zero KEYS referenced",
                b"return 1",
                plain,
            ),
            (
                "KEYS index out of range",
                b"return redis.call('GET', KEYS[17])",
                plain,
            ),
            (
                "indirect redis alias",
                b"local r = redis; return r.call('GET', KEYS[1])",
                plain,
            ),
        ];
        for &(name, code, flags) in rejected {
            assert_eq!(
                classify_fast_keys(code, flags),
                None,
                "expected None for {name}"
            );
        }
    }

    #[test]
    fn concurrent_evalsha_fast_path_and_full_hold_interleaving() {
        let engine = Arc::new(Engine::new(Store::new(32)));
        let incr_script = b"return redis.call('INCR', KEYS[1])";
        let Resp::Bulk(incr_sha) = engine.execute(&[
            Bytes::from_static(b"SCRIPT"),
            Bytes::from_static(b"LOAD"),
            Bytes::from_static(incr_script),
        ]) else {
            panic!("expected SHA from SCRIPT LOAD");
        };
        let full_script = b"local x = 0; for i = 1, 2 do x = redis.call('INCR', KEYS[1]) end; return x";
        let Resp::Bulk(full_sha) = engine.execute(&[
            Bytes::from_static(b"SCRIPT"),
            Bytes::from_static(b"LOAD"),
            Bytes::from_static(full_script),
        ]) else {
            panic!("expected SHA from SCRIPT LOAD");
        };

        const THREADS: usize = 16;
        const ITERS: usize = 200;
        let mut handles = Vec::with_capacity(THREADS);
        for t in 0..THREADS {
            let e = Arc::clone(&engine);
            let incr_sha = incr_sha.clone();
            let full_sha = full_sha.clone();
            handles.push(std::thread::spawn(move || {
                let own_key = Bytes::from(format!("own:{t}"));
                let shared_key = Bytes::from_static(b"shared:counter");
                for i in 0..ITERS {
                    let (reply, _) = e.script_command(
                        Kind::of(b"EVALSHA").unwrap(),
                        0,
                        &[
                            Bytes::from_static(b"EVALSHA"),
                            incr_sha.clone(),
                            Bytes::from_static(b"1"),
                            own_key.clone(),
                        ],
                        false,
                        &mut nobody,
                        None,
                    );
                    assert_eq!(reply, Resp::Integer((i + 1) as i64));

                    // Interleave concurrent Fast Path on a shared key and FullHold scripts.
                    let sha = if i % 20 == 0 { &full_sha } else { &incr_sha };
                    let (reply, _) = e.script_command(
                        Kind::of(b"EVALSHA").unwrap(),
                        0,
                        &[
                            Bytes::from_static(b"EVALSHA"),
                            sha.clone(),
                            Bytes::from_static(b"1"),
                            shared_key.clone(),
                        ],
                        false,
                        &mut nobody,
                        None,
                    );
                    assert!(matches!(reply, Resp::Integer(n) if n > 0));
                }
            }));
        }
        for h in handles {
            h.join().unwrap();
        }
        // Each thread ran 10 full_sha (+2 each = 20) and 190 incr_sha (+1 each = 190) = 210 per thread.
        let expected = (THREADS * (10 * 2 + 190)) as i64;
        assert_eq!(
            engine.execute(&[Bytes::from_static(b"GET"), Bytes::from_static(b"shared:counter")]),
            Resp::Bulk(Bytes::from(expected.to_string()))
        );
        // Scripting::state must stay idle after fast-path writes.
        assert!(!engine.scripting().running());

        // SCRIPT FLUSH invalidates every worker VM cleanly.
        assert_eq!(
            engine.execute(&[Bytes::from_static(b"SCRIPT"), Bytes::from_static(b"FLUSH")]),
            Resp::ok()
        );
        let (reply, _) = engine.script_command(
            Kind::of(b"EVALSHA").unwrap(),
            0,
            &[
                Bytes::from_static(b"EVALSHA"),
                incr_sha,
                Bytes::from_static(b"1"),
                Bytes::from_static(b"k"),
            ],
            false,
            &mut nobody,
            None,
        );
        assert!(matches!(reply, Resp::Error(ref e) if e.starts_with(b"NOSCRIPT")));
    }

    #[test]
    fn eval_lru_eviction_and_numkeys_shortfall() {
        let engine = Engine::new(Store::new(8));
        // numkeys < max_k must safely fall back (not panic or misroute).
        let (reply, _) = engine.script_command(
            Kind::of(b"EVAL").unwrap(),
            0,
            &[
                Bytes::from_static(b"EVAL"),
                Bytes::from_static(b"return redis.call('GET', KEYS[1])"),
                Bytes::from_static(b"0"),
            ],
            false,
            &mut nobody,
            None,
        );
        assert!(matches!(reply, Resp::Error(_)));

        // Exceed EVAL_SCRIPTS (500) and verify the oldest script is evicted from catalog.
        let first_code = Bytes::from_static(b"return redis.call('GET', KEYS[1]) -- 0");
        let first_sha = hex(&sha1(&first_code));
        for i in 0..=EVAL_SCRIPTS {
            let code = Bytes::from(format!("return redis.call('GET', KEYS[1]) -- {i}"));
            let (r, _) = engine.script_command(
                Kind::of(b"EVAL").unwrap(),
                0,
                &[
                    Bytes::from_static(b"EVAL"),
                    code,
                    Bytes::from_static(b"1"),
                    Bytes::from_static(b"k"),
                ],
                false,
                &mut nobody,
                None,
            );
            assert_eq!(r, Resp::Null);
        }
        assert_eq!(
            engine.execute(&[
                Bytes::from_static(b"SCRIPT"),
                Bytes::from_static(b"EXISTS"),
                Bytes::from(first_sha),
            ]),
            Resp::Array(vec![Resp::Integer(0)])
        );
    }
}
