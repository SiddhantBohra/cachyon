//! What the server can tell about itself: `SLOWLOG`, `LATENCY`, `MONITOR`
//! and `DEBUG`.
//!
//! # What is observed, and when
//!
//! Every command a connection has run is timed ([`Diagnostics::observe`]),
//! and so is every command a transaction or a script runs. As on the
//! reference, a command that was refused before it ran (it does not exist,
//! has the wrong number of arguments, was only queued by `MULTI`) is not
//! observed at all: it is in no histogram, no slow log and no monitor's
//! feed. A command that ran and failed (`WRONGTYPE`, `SELECT 99`) is.
//!
//! What is timed is the command itself, from when the server starts on it
//! to when its reply is made. Reading it from the socket, writing the reply
//! and waiting for the log to be durable are not in it, and neither is the
//! time a blocked command (`BLPOP`) waits: only its first attempt is timed.
//!
//! # The cost on the hot path
//!
//! A plain `GET` pays two readings of the monotonic clock, one comparison of
//! its name with the last name this connection sent ([`Seen`]), one counter
//! increment in memory that only its own thread writes ([`Latency`]), and
//! two loads of values nobody is writing (the slow log's threshold and the
//! number of monitors). Everything else (looking a command up, taking the
//! slow log's lock, formatting a line for the monitors) happens only when
//! there is something to say.
//!
//! # State
//!
//! A [`Diagnostics`] belongs to an [`Engine`], never to the process: tests
//! run several servers side by side. It lives in the engine and not in the
//! server because a script's commands are run, and so observed, there.

use crate::commands::command;
use crate::commands::owned;
use crate::commands::table::{Command, COMMANDS};
use crate::engine::{error_from_bytes, parse_i64, Engine, Reply};
use crate::pubsub::Mailbox;
use crate::resp::Resp;
use crate::store::now_ms;
use bytes::{BufMut, Bytes, BytesMut};
use parking_lot::Mutex;
use std::cell::Cell;
use std::collections::VecDeque;
use std::sync::atomic::{AtomicBool, AtomicI64, AtomicU64, AtomicU8, AtomicUsize, Ordering};
use std::sync::{Arc, OnceLock};
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

/// `slowlog-log-slower-than` as the reference starts with it: commands that
/// take at least this many microseconds are logged.
const DEFAULT_SLOWER_THAN: i64 = 10_000;
/// `slowlog-max-len` as the reference starts with it.
const DEFAULT_MAX_LEN: u64 = 128;
/// `slowlog-entry-max-argc` as the reference starts with it: the arguments
/// kept of a logged command. Of a longer command the last one kept says how
/// many were left out.
const DEFAULT_ENTRY_MAX_ARGC: u64 = 32;
/// `slowlog-entry-max-string-len` as the reference starts with it: the
/// bytes kept of a logged argument.
const DEFAULT_ENTRY_MAX_STRING: u64 = 128;
/// What stands for an argument that is a secret.
const REDACTED: &[u8] = b"(redacted)";

/// Who ran a command, for the slow log and the monitors.
#[derive(Clone, Copy)]
pub(crate) struct Caller<'a> {
    /// The client's end of the connection (`ip:port`).
    pub(crate) addr: &'a str,
    /// `CLIENT SETNAME`, as it is once the command has run.
    pub(crate) name: Option<&'a Bytes>,
    /// The database the connection is in once the command has run.
    pub(crate) db: u32,
}

/// Everything this module keeps for one server.
pub struct Diagnostics {
    /// `slowlog-log-slower-than`, in microseconds; negative logs nothing.
    slower_than: AtomicI64,
    /// `slowlog-max-len`; 0 logs nothing.
    max_len: AtomicU64,
    /// `slowlog-entry-max-argc`.
    entry_max_argc: AtomicU64,
    /// `slowlog-entry-max-string-len`.
    entry_max_string: AtomicU64,
    slowlog: Mutex<Slowlog>,
    monitors: Arc<Monitors>,
    latency: Latency,
    /// `DEBUG SET-ACTIVE-EXPIRE`: whether expired keys are reclaimed in the
    /// background.
    active_expire: AtomicBool,
    /// `enable-debug-command`, as a [`DebugCommand`].
    debug_command: AtomicU8,
}

impl Default for Diagnostics {
    fn default() -> Diagnostics {
        Diagnostics {
            slower_than: AtomicI64::new(DEFAULT_SLOWER_THAN),
            max_len: AtomicU64::new(DEFAULT_MAX_LEN),
            entry_max_argc: AtomicU64::new(DEFAULT_ENTRY_MAX_ARGC),
            entry_max_string: AtomicU64::new(DEFAULT_ENTRY_MAX_STRING),
            slowlog: Mutex::new(Slowlog::default()),
            monitors: Arc::new(Monitors::default()),
            latency: Latency::new(),
            active_expire: AtomicBool::new(true),
            debug_command: AtomicU8::new(DebugCommand::Yes as u8),
        }
    }
}

// ---------------------------------------------------------------------------
// Observing commands
// ---------------------------------------------------------------------------

/// A row of the command table, as far as this module cares.
#[derive(Clone, Copy)]
pub(crate) struct Row {
    /// Its place in [`COMMANDS`].
    index: u16,
    flags: u8,
}

/// Not shown to monitors: the reference finds these too dangerous to show.
const ADMIN: u8 = 1;
/// Never in the slow log (`EXEC`: its commands are, one by one).
const SKIP_SLOWLOG: u8 = 2;
/// Shown to monitors by whoever runs it, before the commands it calls
/// (`EVAL`, `FCALL` and their like).
const SKIP_MONITOR: u8 = 4;

impl Row {
    fn at(index: usize) -> Row {
        let has = |flag: &str| COMMANDS[index].flags.contains(&flag);
        let mut flags = 0;
        if has("admin") {
            flags |= ADMIN;
        }
        if has("skip_slowlog") {
            flags |= SKIP_SLOWLOG;
        }
        if has("skip_monitor") {
            flags |= SKIP_MONITOR;
        }
        Row { index: index as u16, flags }
    }

    /// The row of `command`.
    fn of(command: &Command) -> Option<Row> {
        index_of(command.name.as_bytes()).map(Row::at)
    }

    /// The row of the command `args` invokes: a subcommand's if the command
    /// has them and names one, the command's own otherwise. The second
    /// value says that the first argument alone decides it.
    fn find(args: &[Bytes]) -> Option<(Row, bool)> {
        let name = args.first()?;
        let mut upper = [0u8; LONGEST_NAME];
        let length = name.len();
        upper.get_mut(..length)?.copy_from_slice(name);
        upper[..length].make_ascii_uppercase();
        let index = index_of(&upper[..length])?;
        if COMMANDS[index].subcommands.is_empty() {
            return Some((Row::at(index), true));
        }
        let subcommand = args.get(1).and_then(|subcommand| {
            let end = length + 1 + subcommand.len();
            let full = upper.get_mut(..end)?;
            full[length] = b'|';
            full[length + 1..].copy_from_slice(subcommand);
            full[length + 1..].make_ascii_uppercase();
            index_of(&upper[..end])
        });
        Some((Row::at(subcommand.unwrap_or(index)), false))
    }
}

/// Longest `CONTAINER|SUBCOMMAND` looked up; a longer name names nothing.
const LONGEST_NAME: usize = 64;

/// Where the command called `name` (in upper case) is in [`COMMANDS`].
fn index_of(name: &[u8]) -> Option<usize> {
    COMMANDS.binary_search_by(|command| command.name.as_bytes().cmp(name)).ok()
}

/// Longest command name a connection remembers the row of.
const SEEN_NAME: usize = 15;

/// The last command a connection sent whose name alone says which row it
/// is, so that a connection sending `GET` after `GET` looks nothing up.
/// The name is compared as it was spelled: a client that changes case from
/// one command to the next only pays the lookup again.
pub(crate) struct Seen {
    name: [u8; SEEN_NAME],
    /// The length of the name, or more than [`SEEN_NAME`] for none.
    length: u8,
    row: Row,
}

impl Default for Seen {
    fn default() -> Seen {
        Seen { name: [0; SEEN_NAME], length: u8::MAX, row: Row { index: 0, flags: 0 } }
    }
}

impl Seen {
    #[inline]
    fn row(&mut self, args: &[Bytes]) -> Option<Row> {
        let name = args.first()?;
        if name.len() == usize::from(self.length) && name[..] == self.name[..name.len()] {
            return Some(self.row);
        }
        self.look_up(args)
    }

    #[cold]
    #[inline(never)]
    fn look_up(&mut self, args: &[Bytes]) -> Option<Row> {
        let (row, by_name) = Row::find(args)?;
        let name = &args[0];
        if by_name && name.len() <= SEEN_NAME {
            self.name[..name.len()].copy_from_slice(name);
            self.length = name.len() as u8;
            self.row = row;
        }
        Some(row)
    }
}

/// The whole microseconds from `started` to now.
#[inline]
fn micros_since(started: Instant) -> u64 {
    let elapsed = started.elapsed();
    elapsed.as_secs().saturating_mul(1_000_000).saturating_add(u64::from(elapsed.subsec_micros()))
}

impl Diagnostics {
    /// A command of a connection has been answered with `reply`, having
    /// been started on at `started`: count it, log it if it was slow and
    /// show it to the monitors, unless it was refused without being run.
    ///
    /// Not for a command a transaction only queued; see [`Diagnostics::ran`]
    /// for when it runs.
    #[inline]
    pub(crate) fn observe(
        &self,
        seen: &mut Seen,
        args: &[Bytes],
        reply: &Resp,
        started: Instant,
        caller: Caller<'_>,
    ) {
        if let Resp::Error(message) = reply {
            if refused(args, message) {
                return;
            }
        }
        self.ran(seen, args, started, caller);
    }

    /// A command has run, from `started` to now.
    #[inline]
    pub(crate) fn ran(&self, seen: &mut Seen, args: &[Bytes], started: Instant, caller: Caller<'_>) {
        let micros = micros_since(started);
        let Some(row) = seen.row(args) else { return };
        self.latency.record(row.index, micros);
        let slower_than = self.slower_than.load(Ordering::Relaxed);
        if slower_than >= 0 && micros >= slower_than as u64 && row.flags & SKIP_SLOWLOG == 0 {
            self.log(micros, args, caller.addr, caller.name);
        }
        if self.monitors.any() && row.flags & (ADMIN | SKIP_MONITOR) == 0 {
            self.monitors.feed(caller.db, caller.addr, args);
        }
    }

    /// A script has called `command` with `args` (it was not refused), from
    /// `started` to now, and is now in database `db`. The reference logs
    /// such a command as nobody's, and shows it as `lua`'s.
    pub(crate) fn called_by_script(&self, command: &Command, db: u32, args: &[Bytes], started: Instant) {
        let micros = micros_since(started);
        let Some(row) = Row::of(command) else { return };
        self.latency.record(row.index, micros);
        let slower_than = self.slower_than.load(Ordering::Relaxed);
        if slower_than >= 0 && micros >= slower_than as u64 && row.flags & SKIP_SLOWLOG == 0 {
            self.log(micros, args, "", None);
        }
        if self.monitors.any() && row.flags & (ADMIN | SKIP_MONITOR) == 0 {
            self.monitors.feed(db, "lua", args);
        }
    }

    /// Show `args` to the monitors whatever the command is: for the
    /// commands that run a script, which are shown before what the script
    /// calls, and for an `EXEC` that was refused, which the reference
    /// shows so that the `MULTI` shown before it is seen to end.
    #[cold]
    pub(crate) fn show(&self, args: &[Bytes], caller: Caller<'_>) {
        if self.monitors.any() {
            self.monitors.feed(caller.db, caller.addr, args);
        }
    }

    /// [`Diagnostics::show`] `args` if it is a command that runs a script.
    #[cold]
    pub(crate) fn show_script(&self, args: &[Bytes], caller: Caller<'_>) {
        if command::describe(args).is_ok_and(|row| row.flags.contains(&"skip_monitor")) {
            self.show(args, caller);
        }
    }

    /// Whether anybody is monitoring: one load.
    #[inline]
    pub(crate) fn monitored(&self) -> bool {
        self.monitors.any()
    }

    /// The monitors of this server, for a connection that becomes one.
    pub(crate) fn monitors(&self) -> &Arc<Monitors> {
        &self.monitors
    }

    /// `DEBUG SET-ACTIVE-EXPIRE`: whether the background sweep is to run.
    #[inline]
    pub(crate) fn active_expire(&self) -> bool {
        self.active_expire.load(Ordering::Relaxed)
    }
}

/// Whether the error `message`, which `args` was answered with, is one of
/// those a command is refused with before it runs. Told from the text
/// first, since nearly every error is another, and then as the reference
/// tells: by the command table.
#[cold]
#[inline(never)]
fn refused(args: &[Bytes], message: &[u8]) -> bool {
    const BEFORE_RUNNING: [&[u8]; 4] = [
        b"ERR unknown command",
        b"ERR unknown subcommand '",
        b"ERR wrong number of arguments for '",
        b"ERR DEBUG command not allowed.",
    ];
    if !BEFORE_RUNNING.iter().any(|prefix| message.starts_with(prefix)) {
        return false;
    }
    message.starts_with(BEFORE_RUNNING[3]) || command::describe(args).is_err()
}

// ---------------------------------------------------------------------------
// SLOWLOG
// ---------------------------------------------------------------------------

struct Entry {
    id: u64,
    /// When it was logged, in seconds since the epoch.
    time: u64,
    micros: u64,
    /// The arguments as they are shown: cut short, and without secrets.
    args: Vec<Bytes>,
    /// How many arguments the command had.
    argc: usize,
    addr: Bytes,
    name: Bytes,
}

#[derive(Default)]
struct Slowlog {
    /// Newest first.
    entries: VecDeque<Entry>,
    next_id: u64,
}

/// Whether argument `at` of `args` is a secret, which neither the slow log
/// nor a monitor is shown: every argument of `AUTH`, and the user and the
/// password `HELLO` is given after `AUTH`.
fn secret(args: &[Bytes], at: usize) -> bool {
    let Some(name) = args.first() else { return false };
    if name.eq_ignore_ascii_case(b"AUTH") {
        return at > 0;
    }
    if !name.eq_ignore_ascii_case(b"HELLO") {
        return false;
    }
    // As HELLO reads its options: AUTH takes two arguments, SETNAME one.
    let mut option = 2;
    while option < args.len() {
        let more = args.len() - option - 1;
        if args[option].eq_ignore_ascii_case(b"AUTH") && more >= 2 {
            if at == option + 1 || at == option + 2 {
                return true;
            }
            option += 3;
        } else if args[option].eq_ignore_ascii_case(b"SETNAME") && more >= 1 {
            option += 2;
        } else {
            break;
        }
    }
    false
}

/// `args` as the slow log keeps them: at most `max_argc` of them, each of
/// at most `max_string` bytes, with a note of what was cut, and copied out
/// of the connection's read buffer.
fn logged_arguments(args: &[Bytes], max_argc: usize, max_string: usize) -> Vec<Bytes> {
    let kept = args.len().min(max_argc);
    (0..kept)
        .map(|at| {
            let arg = &args[at];
            if kept != args.len() && at == kept - 1 {
                Bytes::from(format!("... ({} more arguments)", args.len() - kept + 1))
            } else if secret(args, at) {
                Bytes::from_static(REDACTED)
            } else if arg.len() > max_string {
                let mut cut = arg[..max_string].to_vec();
                cut.extend_from_slice(format!("... ({} more bytes)", arg.len() - max_string).as_bytes());
                Bytes::from(cut)
            } else {
                owned(arg)
            }
        })
        .collect()
}

/// What `SLOWLOG HELP` prints.
const SLOWLOG_HELP: &[&str] = &[
    "SLOWLOG <subcommand> [<arg> [value] [opt] ...]. Subcommands are:",
    "GET [<count>]",
    "    Return top <count> entries from the slowlog (default: 10, -1 mean all).",
    "    Entries are made of:",
    "    id, timestamp, time in microseconds, arguments array, client IP and port,",
    "    client name, total argument count, upper-bound estimate of CPU time in",
    "    microseconds",
    "    (0 when not measured: blocked, shorter than 10 milliseconds, or",
    "    off-cpu-tracking is off)",
    "LEN",
    "    Return the length of the slowlog.",
    "RESET",
    "    Reset the slowlog.",
    "HELP",
    "    Print this help.",
];

fn help(lines: &[&'static str]) -> Resp {
    Resp::Array(lines.iter().copied().map(Resp::simple).collect())
}

/// The reference's reply to a subcommand given arguments it cannot take.
fn subcommand_syntax_error(subcommand: &[u8], container: &str) -> Resp {
    let subcommand = crate::engine::c_str(subcommand);
    let subcommand = &subcommand[..subcommand.len().min(128)];
    let message = [
        b"ERR unknown subcommand or wrong number of arguments for '",
        subcommand,
        b"'. Try ",
        container.as_bytes(),
        b" HELP.",
    ]
    .concat();
    error_from_bytes(&message)
}

impl Diagnostics {
    /// Put a command that took `micros` in the slow log.
    #[cold]
    #[inline(never)]
    fn log(&self, micros: u64, args: &[Bytes], addr: &str, name: Option<&Bytes>) {
        let max_len = self.max_len.load(Ordering::Relaxed);
        // As on the reference, a log that may hold nothing is left alone:
        // what it held stays, and no id is used up.
        if max_len == 0 {
            return;
        }
        let entry = Entry {
            id: 0,
            time: now_ms() / 1000,
            micros,
            args: logged_arguments(
                args,
                usize::try_from(self.entry_max_argc.load(Ordering::Relaxed)).unwrap_or(usize::MAX),
                usize::try_from(self.entry_max_string.load(Ordering::Relaxed)).unwrap_or(usize::MAX),
            ),
            argc: args.len(),
            addr: Bytes::copy_from_slice(addr.as_bytes()),
            name: name.map(|name| owned(name)).unwrap_or_default(),
        };
        let mut slowlog = self.slowlog.lock();
        let id = slowlog.next_id;
        slowlog.next_id += 1;
        slowlog.entries.push_front(Entry { id, ..entry });
        while slowlog.entries.len() as u64 > max_len {
            slowlog.entries.pop_back();
        }
    }

    /// `SLOWLOG GET [count] | LEN | RESET | HELP`. `args` is the whole
    /// command.
    pub(crate) fn slowlog(&self, args: &[Bytes]) -> Reply {
        let row = command::describe(args)?;
        let rest = &args[2..];
        match row.name {
            "SLOWLOG|HELP" => Ok(help(SLOWLOG_HELP)),
            "SLOWLOG|LEN" => Ok(Resp::Integer(self.slowlog.lock().entries.len() as i64)),
            "SLOWLOG|RESET" => {
                // Dropped once the lock is released.
                let old = std::mem::take(&mut self.slowlog.lock().entries);
                drop(old);
                Ok(Resp::ok())
            }
            _ => {
                let count = match rest {
                    [] => 10,
                    [count] => match parse_i64(count) {
                        Some(-1) => usize::MAX,
                        Some(count) if count >= 0 => usize::try_from(count).unwrap_or(usize::MAX),
                        _ => return Err(Resp::error("ERR count should be greater than or equal to -1")),
                    },
                    _ => return Err(subcommand_syntax_error(&args[1], "SLOWLOG")),
                };
                let slowlog = self.slowlog.lock();
                let integer = |number: u64| Resp::Integer(i64::try_from(number).unwrap_or(i64::MAX));
                let entries = slowlog
                    .entries
                    .iter()
                    .take(count)
                    .map(|entry| {
                        Resp::Array(vec![
                            integer(entry.id),
                            integer(entry.time),
                            integer(entry.micros),
                            Resp::Array(entry.args.iter().cloned().map(Resp::Bulk).collect()),
                            Resp::Bulk(entry.addr.clone()),
                            Resp::Bulk(entry.name.clone()),
                            integer(entry.argc as u64),
                            // The CPU time the command took, which is not
                            // measured: the reference's value for that.
                            Resp::Integer(0),
                        ])
                    })
                    .collect();
                Ok(Resp::Array(entries))
            }
        }
    }
}

// ---------------------------------------------------------------------------
// The settings CONFIG reads and writes
// ---------------------------------------------------------------------------

/// A setting of this module, as `CONFIG SET` is to change it.
pub(crate) struct Setting {
    /// Its place in [`SETTINGS`].
    which: usize,
    value: i64,
}

/// The settings `CONFIG SET` changes here, with the least and the most each
/// may be, in the order the reference's `CONFIG GET slowlog*` lists them.
const RANGES: [(&str, i64, i64); 4] = [
    ("slowlog-entry-max-string-len", 1, i64::MAX),
    ("slowlog-max-len", 0, i64::MAX),
    ("slowlog-log-slower-than", -1, i64::MAX),
    ("slowlog-entry-max-argc", 2, i32::MAX as i64),
];

/// The names of the settings `CONFIG SET` changes here.
pub(crate) const SETTINGS: [&str; 4] = [RANGES[0].0, RANGES[1].0, RANGES[2].0, RANGES[3].0];

impl Setting {
    /// The setting called `name` (in lower case) with `value`, or what
    /// `CONFIG SET` says is wrong with the value. `None` if this module has
    /// no such setting.
    pub(crate) fn parse(name: &[u8], value: &[u8]) -> Option<Result<Setting, String>> {
        let which = RANGES.iter().position(|(setting, ..)| setting.as_bytes() == name)?;
        let (_, least, most) = RANGES[which];
        let Some(value) = parse_i64(value) else {
            return Some(Err("argument couldn't be parsed into an integer".to_string()));
        };
        if value < least || value > most {
            return Some(Err(format!("argument must be between {least} and {most} inclusive")));
        }
        Some(Ok(Setting { which, value }))
    }

    /// `slowlog-log-slower-than` of `micros`, for a test that wants nothing
    /// logged (-1) or everything (0).
    #[cfg(test)]
    pub(crate) fn slower_than(micros: i64) -> Setting {
        Setting { which: 2, value: micros }
    }
}

impl Diagnostics {
    /// What `CONFIG GET` reports of this module, as (name, value).
    pub(crate) fn settings(&self) -> [(&'static str, String); 4] {
        [
            (SETTINGS[0], self.entry_max_string.load(Ordering::Relaxed).to_string()),
            (SETTINGS[1], self.max_len.load(Ordering::Relaxed).to_string()),
            (SETTINGS[2], self.slower_than.load(Ordering::Relaxed).to_string()),
            (SETTINGS[3], self.entry_max_argc.load(Ordering::Relaxed).to_string()),
        ]
    }

    /// `CONFIG SET` of one setting. The command that sets it is then
    /// observed under the new value, as on the reference.
    pub(crate) fn set(&self, setting: Setting) {
        // (Checked by `Setting::parse`: only the threshold may be negative.)
        let unsigned = setting.value.max(0) as u64;
        match setting.which {
            0 => self.entry_max_string.store(unsigned, Ordering::Relaxed),
            1 => self.max_len.store(unsigned, Ordering::Relaxed),
            2 => self.slower_than.store(setting.value, Ordering::Relaxed),
            _ => self.entry_max_argc.store(unsigned, Ordering::Relaxed),
        }
    }
}

// ---------------------------------------------------------------------------
// MONITOR
// ---------------------------------------------------------------------------

/// The connections that are monitoring.
#[derive(Default)]
pub(crate) struct Monitors {
    /// How many there are: what every command loads to find out that there
    /// is nobody to show itself to.
    count: AtomicUsize,
    mailboxes: Mutex<Vec<Arc<Mailbox>>>,
}

impl Monitors {
    #[inline]
    fn any(&self) -> bool {
        self.count.load(Ordering::Relaxed) != 0
    }

    /// From now on `mailbox` is sent a line for every command that runs.
    pub(crate) fn join(&self, mailbox: &Arc<Mailbox>) {
        let mut mailboxes = self.mailboxes.lock();
        mailboxes.push(Arc::clone(mailbox));
        self.count.store(mailboxes.len(), Ordering::Relaxed);
    }

    /// `mailbox` stops monitoring.
    pub(crate) fn leave(&self, mailbox: &Arc<Mailbox>) {
        let mut mailboxes = self.mailboxes.lock();
        mailboxes.retain(|monitor| !Arc::ptr_eq(monitor, mailbox));
        self.count.store(mailboxes.len(), Ordering::Relaxed);
    }

    /// Send every monitor the line for `args`, run in database `db` by
    /// `source`. Never blocks: see [`Mailbox`].
    #[cold]
    #[inline(never)]
    fn feed(&self, db: u32, source: &str, args: &[Bytes]) {
        let line = monitor_line(db, source, args);
        for monitor in self.mailboxes.lock().iter() {
            monitor.line(&line);
        }
    }
}

/// One line of a monitor's feed, as the reference writes it: the time, the
/// database and who ran the command, then each argument in quotes.
///
/// ```text
/// +1798290646.180616 [5 192.168.65.1:40892] "SET" "k" "1"
/// ```
fn monitor_line(db: u32, source: &str, args: &[Bytes]) -> Bytes {
    let now = SystemTime::now().duration_since(UNIX_EPOCH).unwrap_or_default();
    let mut line = BytesMut::with_capacity(64 + args.iter().map(|arg| arg.len() + 3).sum::<usize>());
    line.put_slice(format!("+{}.{:06} [{db} {source}]", now.as_secs(), now.subsec_micros()).as_bytes());
    for (at, arg) in args.iter().enumerate() {
        line.put_u8(b' ');
        if secret(args, at) {
            quote(REDACTED, &mut line);
        } else {
            quote(arg, &mut line);
        }
    }
    line.put_slice(b"\r\n");
    line.freeze()
}

/// `text` in double quotes, with everything that is not printable ASCII
/// escaped as the reference escapes it (`sdscatrepr`).
fn quote(text: &[u8], out: &mut BytesMut) {
    out.put_u8(b'"');
    for &byte in text {
        match byte {
            b'\\' => out.put_slice(b"\\\\"),
            b'"' => out.put_slice(b"\\\""),
            b'\n' => out.put_slice(b"\\n"),
            b'\r' => out.put_slice(b"\\r"),
            b'\t' => out.put_slice(b"\\t"),
            0x07 => out.put_slice(b"\\a"),
            0x08 => out.put_slice(b"\\b"),
            0x20..=0x7e => out.put_u8(byte),
            _ => out.put_slice(format!("\\x{byte:02x}").as_bytes()),
        }
    }
    out.put_u8(b'"');
}

/// The commands a monitoring connection may not send, as on the reference,
/// where a monitor is a kind of replica and "can't interact with the
/// keyspace": those that read or write keys, and those that may replicate
/// without writing (scripts, and publishing). `None` if `args` may run.
///
/// As on the reference, a command that does not exist or has the wrong
/// number of arguments is told that first.
pub(crate) fn monitor_may_not(args: &[Bytes]) -> Option<Resp> {
    let row = match command::describe(args) {
        Ok(row) => row,
        Err(refusal) => return Some(refusal),
    };
    let has = |flag: &str| row.flags.contains(&flag);
    let may_replicate = has("script_runner") || matches!(row.name, "PUBLISH" | "SPUBLISH");
    (has("write") || has("readonly") || may_replicate)
        .then(|| Resp::error("ERR Replica can't interact with the keyspace"))
}

// ---------------------------------------------------------------------------
// LATENCY
// ---------------------------------------------------------------------------

/// Buckets of a command's histogram of latencies.
///
/// The reference keeps an HDR histogram of nanoseconds (of two significant
/// digits, up to one second) and reports it at the levels 1024, 2048, 4096
/// ... nanoseconds, each as the count of calls that took no longer than the
/// level's bucket reaches, under the label of that reach in microseconds:
/// 1, 2, 4, 8, 16, 33, 66, 132 and so on. A call falls under level `k` if
/// it took less than `1032 * 2^k` nanoseconds, which is all that has to be
/// kept to report exactly as the reference does: one counter per level.
const BUCKETS: usize = 21;

/// The label of bucket `k`: the longest time it counts, in microseconds.
fn bucket_label(k: usize) -> i64 {
    if k + 1 == BUCKETS {
        // The histogram's last bucket ends where its range does, at 2^30
        // nanoseconds; a call that took longer is counted as one second.
        return 1_073_741;
    }
    ((1032i64 << k) - 1) / 1000
}

/// The bucket of a call that took `micros`. (The reference measures in
/// microseconds too, and counts them as that many thousand nanoseconds.)
#[inline]
fn bucket_of(micros: u64) -> usize {
    let levels = micros.saturating_mul(1000) / 1032;
    ((u64::BITS - levels.leading_zeros()) as usize).min(BUCKETS - 1)
}

/// The calls of one command counted by one thread, by bucket.
struct Counts([AtomicU64; BUCKETS]);

/// What one thread has counted, by row of the command table.
struct Stripe(Box<[OnceLock<Box<Counts>>]>);

/// Threads that count apart: more threads than this share.
const STRIPES: usize = 64;

/// How long every command took, as `LATENCY HISTOGRAM` reports it.
///
/// Counting must cost a `GET` next to nothing, and a counter that every
/// core writes would cost it a cache miss each time. So each thread counts
/// in memory of its own (a [`Stripe`], made when the thread first counts,
/// of [`Counts`] made when it first counts that command), and whoever asks
/// adds the threads up.
struct Latency {
    stripes: Box<[OnceLock<Stripe>]>,
}

thread_local! {
    /// The stripe this thread counts in, or `usize::MAX` before it has one.
    static STRIPE: Cell<usize> = const { Cell::new(usize::MAX) };
}

/// Hands the stripes out in turn.
static NEXT_STRIPE: AtomicUsize = AtomicUsize::new(0);

#[inline]
fn stripe_of_this_thread() -> usize {
    let stripe = STRIPE.get();
    if stripe != usize::MAX {
        return stripe;
    }
    let stripe = NEXT_STRIPE.fetch_add(1, Ordering::Relaxed) % STRIPES;
    STRIPE.set(stripe);
    stripe
}

impl Latency {
    fn new() -> Latency {
        Latency { stripes: (0..STRIPES).map(|_| OnceLock::new()).collect() }
    }

    #[inline]
    fn record(&self, index: u16, micros: u64) {
        let stripe = self.stripes[stripe_of_this_thread()]
            .get_or_init(|| Stripe((0..COMMANDS.len()).map(|_| OnceLock::new()).collect()));
        let counts = stripe.0[usize::from(index)]
            .get_or_init(|| Box::new(Counts(std::array::from_fn(|_| AtomicU64::new(0)))));
        counts.0[bucket_of(micros)].fetch_add(1, Ordering::Relaxed);
    }

    /// The calls of the command at `index`, by bucket.
    fn counts(&self, index: usize) -> [u64; BUCKETS] {
        let mut total = [0u64; BUCKETS];
        for stripe in self.stripes.iter().filter_map(OnceLock::get) {
            if let Some(counts) = stripe.0[index].get() {
                for (sum, count) in total.iter_mut().zip(&counts.0) {
                    *sum += count.load(Ordering::Relaxed);
                }
            }
        }
        total
    }

    /// The entry of `LATENCY HISTOGRAM` for the command at `index`, if it
    /// has been called: its name, then its calls and their distribution,
    /// which names only the buckets that add calls, each with the calls up
    /// to it.
    fn entry(&self, index: usize, out: &mut Vec<Resp>) {
        let counts = self.counts(index);
        let calls: u64 = counts.iter().sum();
        if calls == 0 {
            return;
        }
        let mut distribution = Vec::new();
        let mut so_far = 0;
        for (k, count) in counts.iter().enumerate().filter(|(_, count)| **count > 0) {
            so_far += count;
            distribution.push(Resp::Integer(bucket_label(k)));
            distribution.push(Resp::Integer(so_far as i64));
        }
        out.push(Resp::bulk(COMMANDS[index].spelling));
        out.push(Resp::Map(vec![
            Resp::bulk("calls"),
            Resp::Integer(calls as i64),
            Resp::bulk("histogram_usec"),
            Resp::Map(distribution),
        ]));
    }
}

/// What `LATENCY HELP` prints.
const LATENCY_HELP: &[&str] = &[
    "LATENCY <subcommand> [<arg> [value] [opt] ...]. Subcommands are:",
    "DOCTOR",
    "    Return a human readable latency analysis report.",
    "GRAPH <event>",
    "    Return an ASCII latency graph for the <event> class.",
    "HISTORY <event>",
    "    Return time-latency samples for the <event> class.",
    "LATEST",
    "    Return the latest latency samples for all events.",
    "RESET [<event> ...]",
    "    Reset latency data of one or more <event> classes.",
    "    (default: reset all data for all event classes)",
    "HISTOGRAM [COMMAND ...]",
    "    Return a cumulative distribution of latencies in the format of a histogram for the specified command names.",
    "    If no commands are specified then all histograms are replied.",
    "HELP",
    "    Print this help.",
];

/// What `LATENCY DOCTOR` says on a server that does not watch for latency
/// spikes, in the reference's words.
const NO_LATENCY_MONITOR: &str = "I'm sorry, Dave, I can't do that. Latency monitoring is disabled in \
    this Redis instance. You may use \"CONFIG SET latency-monitor-threshold <milliseconds>.\" in order \
    to enable it. If we weren't in a deep space mission I'd suggest to take a look at \
    https://redis.io/docs/latest/operate/oss_and_stack/management/optimization/latency-monitor.\n";

impl Diagnostics {
    /// `LATENCY LATEST | HISTORY event | RESET [event ...] | GRAPH event |
    /// DOCTOR | HISTOGRAM [command ...] | HELP`. `args` is the whole
    /// command.
    ///
    /// The reference's latency monitor records the spikes of a few events
    /// (a slow command, a fork, an expiry cycle) once
    /// `latency-monitor-threshold` is set, and it starts at 0: off. Here it
    /// is always off, so `LATEST`, `HISTORY`, `RESET`, `GRAPH` and `DOCTOR`
    /// answer as the reference does while it has recorded nothing, which is
    /// true. `HISTOGRAM` is not part of that monitor: it reports what every
    /// command took ([`Latency`]).
    pub(crate) fn latency(&self, args: &[Bytes]) -> Reply {
        let row = command::describe(args)?;
        let rest = &args[2..];
        match row.name {
            "LATENCY|HELP" => Ok(help(LATENCY_HELP)),
            "LATENCY|LATEST" | "LATENCY|HISTORY" => Ok(Resp::Array(Vec::new())),
            "LATENCY|RESET" => Ok(Resp::Integer(0)),
            "LATENCY|GRAPH" => {
                let event = crate::engine::c_str(&rest[0]);
                let message = [b"ERR No samples available for event '", event, b"'"].concat();
                Err(error_from_bytes(&message))
            }
            "LATENCY|DOCTOR" => Ok(Resp::Verbatim(Bytes::from_static(NO_LATENCY_MONITOR.as_bytes()))),
            _ => Ok(self.histogram(rest)),
        }
    }

    /// `LATENCY HISTOGRAM [command ...]`: every command that has been
    /// called, or those named. A name with subcommands stands for each of
    /// them, `client|id` for one, and a name that is no command for nothing.
    fn histogram(&self, names: &[Bytes]) -> Resp {
        let mut entries = Vec::new();
        if names.is_empty() {
            for index in 0..COMMANDS.len() {
                self.latency.entry(index, &mut entries);
            }
        }
        for name in names {
            let mut upper = name.to_vec();
            upper.make_ascii_uppercase();
            let Some(index) = index_of(&upper) else { continue };
            self.latency.entry(index, &mut entries);
            for subcommand in COMMANDS[index].subcommands {
                if let Some(index) = index_of(subcommand.as_bytes()) {
                    self.latency.entry(index, &mut entries);
                }
            }
        }
        Resp::Map(entries)
    }
}

// ---------------------------------------------------------------------------
// DEBUG
// ---------------------------------------------------------------------------

/// `enable-debug-command`: who may send `DEBUG`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub enum DebugCommand {
    /// Nobody, as the reference starts.
    #[default]
    No = 0,
    /// Connections from this machine.
    Local = 1,
    /// Everybody.
    Yes = 2,
}

/// What `DEBUG` is answered with when it may not be sent.
const DEBUG_NOT_ALLOWED: &str = "ERR DEBUG command not allowed. If the enable-debug-command option is \
    set to \"local\", you can run it from a local connection, otherwise you need to set this option \
    in the configuration file, and then restart the server.";

/// What `DEBUG HELP` prints: the subcommands there are here, in the
/// reference's words where they are true of this server.
const DEBUG_HELP: &[&str] = &[
    "DEBUG <subcommand> [<arg> [value] [opt] ...]. Subcommands are:",
    "ERROR <string>",
    "    Return a Redis protocol error with <string> as message. Useful for clients",
    "    unit tests to simulate Redis errors.",
    "LOG <message>",
    "    Write <message> to the server log.",
    "OBJECT <key>",
    "    Show low level info about `key` and associated value.",
    "POPULATE <count> [<prefix>] [<size>]",
    "    Create <count> string keys named key:<num>. If <prefix> is specified then",
    "    it is used instead of the 'key' prefix. Keys that exist are left alone.",
    "    Not allowed in a transaction.",
    "PROTOCOL <type>",
    "    Reply with a test value of the specified type. <type> can be: string,",
    "    integer, double, bignum, null, array, set, map, attrib, push, verbatim,",
    "    true, false.",
    "SET-ACTIVE-EXPIRE <0|1>",
    "    Setting it to 0 disables expiring keys (and hash-fields) in background ",
    "    when they are not accessed (otherwise the Redis behavior). Setting it",
    "    to 1 reenables back the default.",
    "SLEEP <seconds>",
    "    Hold every key of the server for <seconds>: commands that read or write",
    "    keys wait. Decimals allowed.",
    "HELP",
    "    Print this help.",
];

/// The subcommands of the reference that end the server on purpose. They
/// are refused in so many words instead of as unknown ones: a test that
/// sends one expects the connection to drop, and should be told why it did
/// not.
const CRASHERS: &[&str] = &["SEGFAULT", "PANIC", "OOM", "ASSERT", "CRASH-AND-RECOVER", "RESTART"];

/// A number as C's `atof` and `atoi` read one: the longest prefix that is
/// a number, after blanks, and 0 if there is none.
fn leading_number(text: &[u8]) -> f64 {
    let text = text.trim_ascii_start();
    let text = std::str::from_utf8(&text[..text.len().min(64)]).unwrap_or("");
    (1..=text.len())
        .rev()
        .filter(|&end| text.is_char_boundary(end))
        .find_map(|end| text[..end].parse::<f64>().ok())
        .unwrap_or(0.0)
}

/// Run `work`, which may take long, telling the runtime so if this is one
/// of its workers: the worker's other connections are then served by
/// another thread meanwhile.
fn taking_long<R>(work: impl FnOnce() -> R) -> R {
    let on_worker = tokio::runtime::Handle::try_current()
        .is_ok_and(|runtime| runtime.runtime_flavor() == tokio::runtime::RuntimeFlavor::MultiThread);
    if on_worker {
        tokio::task::block_in_place(work)
    } else {
        work()
    }
}

impl Diagnostics {
    /// Apply `enable-debug-command`. An engine that was told nothing runs
    /// `DEBUG` for whoever calls it; a server tells it what its options say,
    /// which is [`DebugCommand::No`] unless they say otherwise.
    pub fn enable_debug_command(&self, who: DebugCommand) {
        self.debug_command.store(who as u8, Ordering::Relaxed);
    }

    /// What a connection that sends `DEBUG` is refused with, if it is:
    /// `local` says whether it comes from this machine.
    fn debug_refused(&self, local: bool) -> Option<Resp> {
        let who = self.debug_command.load(Ordering::Relaxed);
        let allowed = who == DebugCommand::Yes as u8 || (who == DebugCommand::Local as u8 && local);
        (!allowed).then(|| Resp::error(DEBUG_NOT_ALLOWED))
    }
}

/// What `args` is refused with if it is a `DEBUG` that the connection may
/// not send (`local`: whether it comes from this machine). The reference
/// refuses it before it looks at where it was sent from: a transaction that
/// was to queue it is spoiled, and a connection that may send only a few
/// commands is told this and not that.
pub(crate) fn debug_refused(engine: &Engine, args: &[Bytes], local: bool) -> Option<Resp> {
    match args {
        [name, _, ..] if name.eq_ignore_ascii_case(b"DEBUG") => engine.diagnostics().debug_refused(local),
        _ => None,
    }
}

/// `DEBUG subcommand [argument ...]`, for a connection in database `db`
/// that comes from this machine or not (`local`), and is running a
/// transaction or not (`in_exec`). `args` is the whole command.
///
/// Only what is true of this server is here; see [`DEBUG_HELP`]. A
/// subcommand of the reference that is about its own insides (its
/// encodings, its allocator, its replication) is answered as an unknown
/// one, which here it is.
pub(crate) fn debug(engine: &Engine, db: u32, args: &[Bytes], local: bool, in_exec: bool) -> Reply {
    let [_, subcommand, rest @ ..] = args else {
        return Err(crate::engine::wrong_arity("debug"));
    };
    let diagnostics = engine.diagnostics();
    if let Some(refusal) = diagnostics.debug_refused(local) {
        return Err(refusal);
    }
    let mut name = subcommand.to_vec();
    name.make_ascii_uppercase();
    match (name.as_slice(), rest) {
        (b"HELP", []) => Ok(help(DEBUG_HELP)),
        (b"SLEEP", [seconds]) => {
            let seconds = leading_number(seconds);
            let time = Duration::try_from_secs_f64(seconds).unwrap_or(if seconds > 0.0 {
                Duration::MAX
            } else {
                Duration::ZERO
            });
            // Every shard, of every database: the databases share them.
            let all = engine.store().lock_all();
            if !time.is_zero() {
                taking_long(|| std::thread::sleep(time));
            }
            drop(all);
            Ok(Resp::ok())
        }
        (b"OBJECT", [key]) => debug_object(engine, db, key),
        (b"SET-ACTIVE-EXPIRE", [flag]) => {
            diagnostics.active_expire.store(leading_number(flag) as i64 != 0, Ordering::Relaxed);
            Ok(Resp::ok())
        }
        (b"ERROR", [message]) => Err(error_from_bytes(message)),
        (b"LOG", [message]) => {
            tracing::warn!("DEBUG LOG: {}", String::from_utf8_lossy(message));
            Ok(Resp::ok())
        }
        (b"PROTOCOL", [kind]) => debug_protocol(kind),
        (b"POPULATE", [count, options @ ..]) if options.len() <= 2 => {
            if in_exec {
                return Err(Resp::error("ERR DEBUG POPULATE is not allowed in a transaction"));
            }
            debug_populate(engine, db, count, options)
        }
        (name, _) if CRASHERS.iter().any(|crasher| crasher.as_bytes() == name) => Err(Resp::error(format!(
            "ERR DEBUG {} is not supported: this server does not crash on request",
            String::from_utf8_lossy(name)
        ))),
        _ => Err(subcommand_syntax_error(subcommand, "DEBUG")),
    }
}

/// `DEBUG OBJECT key`, in the reference's format:
///
/// ```text
/// Value at:0xffff94143560 refcount:1 encoding:embstr serializedlength:2 lru:3128803 lru_seconds_idle:2
/// ```
///
/// The address is where the value is in this server's memory; `refcount`,
/// `encoding` and the idle time are what `OBJECT` reports (when a key was
/// last read is not recorded, so every key counts as just used, and `lru`
/// is the reference's clock for now); and `serializedlength` is the length
/// of the value as `DUMP` serializes it, without `DUMP`'s footer.
fn debug_object(engine: &Engine, db: u32, key: &Bytes) -> Reply {
    use crate::value::ValueRef;
    let no_such_key = || Resp::error("ERR no such key");
    let now = now_ms();
    let at = {
        let mut shard = engine.database(db).lock(key);
        match shard.get(key, now).ok_or_else(no_such_key)? {
            ValueRef::String(text) => format!("{:p}", text.as_ptr()),
            ValueRef::List(list) => format!("{list:p}"),
            ValueRef::Hash(hash) => format!("{hash:p}"),
            ValueRef::Set(set) => format!("{set:p}"),
            ValueRef::ZSet(zset) => format!("{zset:p}"),
            ValueRef::Stream(stream) => format!("{stream:p}"),
            ValueRef::Array(array) => format!("{array:p}"),
            ValueRef::VectorSet(set) => format!("{set:p}"),
            ValueRef::Json(doc) => format!("{doc:p}"),
        }
    };
    let ask = |command: &[&'static str]| {
        let mut args: Vec<Bytes> = command.iter().map(|part| Bytes::from_static(part.as_bytes())).collect();
        args.push(key.clone());
        engine.dispatch(db, &args, now)
    };
    let Resp::Bulk(encoding) = ask(&["OBJECT", "ENCODING"]) else {
        return Err(no_such_key());
    };
    let Resp::Bulk(dump) = ask(&["DUMP"]) else {
        return Err(no_such_key());
    };
    // A payload is the value's type, the value, and ten bytes of version
    // and checksum.
    let serialized = dump.len().saturating_sub(11);
    let lru = (now / 1000) & 0xff_ffff;
    Ok(Resp::Simple(Bytes::from(format!(
        "Value at:{at} refcount:1 encoding:{} serializedlength:{serialized} lru:{lru} lru_seconds_idle:0",
        String::from_utf8_lossy(&encoding)
    ))))
}

/// `DEBUG PROTOCOL type`: the reference's sample reply of each type, as
/// the connection's protocol writes it.
fn debug_protocol(kind: &[u8]) -> Reply {
    let resp3 = crate::resp::for_resp3();
    let wire = |resp2: &'static str, resp3_wire: &'static str| {
        Resp::Wire(Bytes::from_static(if resp3 { resp3_wire } else { resp2 }.as_bytes()))
    };
    let numbers = || (0..3).map(Resp::Integer).collect::<Vec<_>>();
    let mut name = kind.to_vec();
    name.make_ascii_lowercase();
    Ok(match name.as_slice() {
        b"string" => Resp::bulk("Hello World"),
        b"integer" => Resp::Integer(12345),
        b"double" => Resp::Double(Bytes::from_static(b"3.141")),
        b"bignum" => wire(
            "$37\r\n1234567999999999999999999999999999999\r\n",
            "(1234567999999999999999999999999999999\r\n",
        ),
        b"null" => Resp::Null,
        b"array" => Resp::Array(numbers()),
        b"set" => Resp::Set(numbers()),
        b"map" => wire("*6\r\n:0\r\n:0\r\n:1\r\n:1\r\n:2\r\n:0\r\n", "%3\r\n:0\r\n#f\r\n:1\r\n#t\r\n:2\r\n#f\r\n"),
        b"attrib" => wire(
            "$39\r\nSome real reply following the attribute\r\n",
            "|1\r\n$14\r\nkey-popularity\r\n*2\r\n$7\r\nkey:123\r\n:90\r\n\
             $39\r\nSome real reply following the attribute\r\n",
        ),
        b"push" if !resp3 => return Err(Resp::error("ERR RESP2 is not supported by this command")),
        b"push" => Resp::Wire(Bytes::from_static(
            b"$40\r\nSome real reply following the push reply\r\n>2\r\n$16\r\nserver-cpu-usage\r\n:42\r\n",
        )),
        b"verbatim" => Resp::Verbatim(Bytes::from_static(b"This is a verbatim\nstring")),
        b"true" => wire(":1\r\n", "#t\r\n"),
        b"false" => wire(":0\r\n", "#f\r\n"),
        _ => {
            return Err(Resp::error(
                "ERR Wrong protocol type name. Please use one of the following: \
                 string|integer|double|bignum|null|array|set|map|attrib|push|verbatim|true|false",
            ))
        }
    })
}

/// `DEBUG POPULATE count [prefix] [size]`: create the string keys
/// `prefix:0` to `prefix:count-1` that do not exist yet, each holding
/// `value:N`, or with a size its first `size` bytes, filled up with zero
/// bytes. Each is set as `SET key value NX` is, and logged as one.
fn debug_populate(engine: &Engine, db: u32, count: &[u8], options: &[Bytes]) -> Reply {
    let positive = |text: &[u8]| {
        parse_i64(text)
            .filter(|number| *number >= 0)
            .ok_or_else(|| Resp::error("ERR value is out of range, must be positive"))
    };
    let count = positive(count)?;
    let prefix: &[u8] = options.first().map_or(b"key", |prefix| &prefix[..]);
    let size = match options.get(1) {
        Some(size) => usize::try_from(positive(size)?).unwrap_or(usize::MAX),
        None => 0,
    };
    let latest = taking_long(|| {
        let mut latest = None;
        for number in 0..count {
            let key = [prefix, b":", number.to_string().as_bytes()].concat();
            let mut value = format!("value:{number}").into_bytes();
            if size != 0 {
                value.resize(size, 0);
            }
            let set = [Bytes::from_static(b"SET"), Bytes::from(key), Bytes::from(value), Bytes::from_static(b"NX")];
            let (_, ticket) = engine.execute_deferred_in(db, &set);
            latest = latest.max(ticket);
        }
        latest
    });
    // The reply follows the keys onto the disk.
    if let (Some(ticket), Some(journal)) = (latest, engine.journal()) {
        taking_long(|| journal.wait_blocking(ticket));
    }
    Ok(Resp::ok())
}

#[cfg(test)]
mod tests {
    use super::*;

    fn args(parts: &[&str]) -> Vec<Bytes> {
        parts.iter().map(|part| Bytes::copy_from_slice(part.as_bytes())).collect()
    }

    fn kept(args: &[Bytes]) -> Vec<Bytes> {
        logged_arguments(args, DEFAULT_ENTRY_MAX_ARGC as usize, DEFAULT_ENTRY_MAX_STRING as usize)
    }

    #[test]
    fn buckets_are_the_reference_s() {
        // The labels the reference has been seen to print.
        let labels: Vec<i64> = (0..BUCKETS).map(bucket_label).collect();
        assert_eq!(
            labels,
            [
                1, 2, 4, 8, 16, 33, 66, 132, 264, 528, 1056, 2113, 4227, 8454, 16908, 33816, 67633, 135266,
                270532, 541065, 1073741
            ]
        );
        // A call is counted under the first label it does not exceed, in
        // thousands of nanoseconds against 1032 * 2^k.
        for (micros, label) in [(0, 1), (1, 1), (2, 2), (3, 4), (4, 4), (5, 8), (8, 8), (9, 16), (16, 16), (17, 33),
            (33, 33), (34, 66), (66, 66), (67, 132), (20_000, 33816), (1_200_000, 1_073_741), (u64::MAX, 1_073_741)]
        {
            assert_eq!(bucket_label(bucket_of(micros)), label, "{micros}");
        }
    }

    #[test]
    fn arguments_are_cut_as_the_reference_cuts_them() {
        let long = "x".repeat(200);
        let logged = kept(&args(&["SET", "k", &long]));
        assert_eq!(logged[2], Bytes::from(format!("{}... (72 more bytes)", "x".repeat(128))));
        let exact = "y".repeat(128);
        assert_eq!(kept(&args(&["SET", "k", &exact]))[2], Bytes::from(exact));

        let many: Vec<String> = (0..42).map(|number| number.to_string()).collect();
        let many: Vec<&str> = many.iter().map(String::as_str).collect();
        let logged = kept(&args(&many));
        assert_eq!(logged.len(), 32);
        assert_eq!(logged[30], Bytes::from("30"));
        assert_eq!(logged[31], Bytes::from("... (11 more arguments)"));
        assert_eq!(kept(&args(&many[..32])).last(), Some(&Bytes::from("31")));
        assert_eq!(kept(&args(&many[..33])).last(), Some(&Bytes::from("... (2 more arguments)")));
        // As the reference logs `RPUSH lll abcdef b c d` when told to keep
        // three arguments of one byte.
        let shown: Vec<Bytes> = logged_arguments(&args(&["RPUSH", "lll", "abcdef", "b", "c", "d"]), 3, 1);
        assert_eq!(shown, ["R... (4 more bytes)", "l... (2 more bytes)", "... (4 more arguments)"]);
    }

    #[test]
    fn secrets_are_not_shown() {
        let shown = |parts: &[&str]| -> Vec<String> {
            kept(&args(parts)).iter().map(|arg| String::from_utf8_lossy(arg).into_owned()).collect()
        };
        assert_eq!(shown(&["AUTH", "pw"]), ["AUTH", "(redacted)"]);
        assert_eq!(shown(&["auth", "user", "pw"]), ["auth", "(redacted)", "(redacted)"]);
        assert_eq!(
            shown(&["HELLO", "3", "AUTH", "user", "pw", "SETNAME", "x"]),
            ["HELLO", "3", "AUTH", "(redacted)", "(redacted)", "SETNAME", "x"]
        );
        assert_eq!(
            shown(&["HELLO", "3", "SETNAME", "AUTH", "auth", "u", "p"]),
            ["HELLO", "3", "SETNAME", "AUTH", "auth", "(redacted)", "(redacted)"]
        );
        assert_eq!(shown(&["HELLO", "3", "AUTH", "user"]), ["HELLO", "3", "AUTH", "user"]);
        assert_eq!(shown(&["SET", "AUTH", "a", "b"]), ["SET", "AUTH", "a", "b"]);
    }

    #[test]
    fn a_monitor_s_line_quotes_as_the_reference_does() {
        let line = monitor_line(5, "10.0.0.1:1234", &[
            Bytes::from_static(b"SET"),
            Bytes::from_static(b"k y"),
            Bytes::from_static(b"v\x00\x01\"\\n\r\t\x07\x08\x7f\xff z"),
        ]);
        let line = String::from_utf8(line.to_vec()).unwrap();
        let (time, rest) = line.split_once(' ').unwrap();
        let (seconds, micros) = time.strip_prefix('+').unwrap().split_once('.').unwrap();
        assert!(seconds.parse::<u64>().unwrap() > 1_600_000_000);
        assert_eq!(micros.len(), 6);
        assert_eq!(rest, "[5 10.0.0.1:1234] \"SET\" \"k y\" \"v\\x00\\x01\\\"\\\\n\\r\\t\\a\\b\\x7f\\xff z\"\r\n");
    }

    #[test]
    fn numbers_are_read_as_c_reads_them() {
        for (text, number) in [("0", 0.0), ("0.01", 0.01), ("abc", 0.0), ("-1", -1.0), (" 2x", 2.0), ("1.5e1z", 15.0), ("", 0.0)] {
            assert_eq!(leading_number(text.as_bytes()), number, "{text:?}");
        }
    }

    #[test]
    fn a_row_is_found_by_name_and_subcommand() {
        let name = |parts: &[&str]| Row::find(&args(parts)).map(|(row, by_name)| (COMMANDS[row.index as usize].name, by_name));
        assert_eq!(name(&["get", "k"]), Some(("GET", true)));
        assert_eq!(name(&["client", "id"]), Some(("CLIENT|ID", false)));
        assert_eq!(name(&["COMMAND"]), Some(("COMMAND", false)));
        assert_eq!(name(&["slowlog", "get", "1", "2"]), Some(("SLOWLOG|GET", false)));
        assert_eq!(name(&["nosuch"]), None);
        let mut seen = Seen::default();
        assert!(seen.row(&args(&[""])).is_none());
        let first = seen.row(&args(&["GET", "a"])).unwrap();
        assert_eq!(seen.length, 3);
        assert_eq!(seen.row(&args(&["GET", "b"])).unwrap().index, first.index);
        assert_ne!(seen.row(&args(&["SET", "b", "c"])).unwrap().index, first.index);
        assert_eq!(seen.row(&args(&["get", "b"])).unwrap().index, first.index);
    }
}
