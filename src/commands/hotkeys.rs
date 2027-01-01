//! `HOTKEYS START|STOP|GET|RESET|HELP`: which keys the commands spend their
//! time and their bytes on.
//!
//! While a session is tracking, every command a connection sends that names
//! keys is measured ([`Hotkeys::ran`]): how long it ran, and how many bytes
//! it and its reply took on the wire. Both are shared out evenly among the
//! keys the command names, as Redis shares them. `HOTKEYS GET` reports the
//! keys that got the most.
//!
//! Tracking costs the commands one read of a flag while no session is
//! active (see [`super::stats`]), and a lock shared by every connection
//! while one is: that is the price of asking, and it ends with `HOTKEYS
//! STOP` or the session's `DURATION`.
//!
//! # Where this differs from Redis
//!
//! * Redis keeps an approximate top-K (a sketch that may drop a key whose
//!   share is small); Cachyon counts every key exactly, up to
//!   [`MOST_KEYS`] of them, past which the half with the least is let go.
//! * The time is how long the command took from the connection's point of
//!   view, lock waits included. The commands a script or a transaction
//!   runs are part of the `EVAL` or the `EXEC` that ran them, and go to its
//!   keys (an `EXEC` names none, so its commands are not tracked).
//! * `total-cpu-time-user-ms` and `total-cpu-time-sys-ms` are the process's
//!   own CPU time during the session, which Cachyon can read on Linux
//!   only; elsewhere the two fields are left out.

use super::command;
use super::info::cpu_times;
use crate::engine::{error_from_bytes, parse_i64, wrong_arity, Engine, Reply, SYNTAX};
use crate::resp::Resp;
use crate::store::now_ms;
use bytes::Bytes;
use parking_lot::Mutex;
use std::collections::HashMap;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::{Duration, Instant};

/// Most keys a session keeps counts for.
const MOST_KEYS: usize = 65_536;

const HELP: &[&str] = &[
    "HOTKEYS <subcommand> [<arg> [value] [opt] ...]. Subcommands are:",
    "START <METRICS count [CPU] [NET]> [COUNT k] [DURATION duration] [SAMPLE ratio] [SLOTS count slot...]",
    "    Starts hotkeys tracking with specified metrics.",
    "    * METRICS count [CPU] [NET]",
    "        Specify count of metrics and choose amongst:",
    "        - CPU: Track hotkeys by CPU time percentage",
    "        - NET: Track hotkeys by network bytes percentage",
    "    * COUNT k",
    "        Specifies the value of K for the top-K hotkeys tracking. Default: 10",
    "    * DURATION duration",
    "        Specifies tracking duration in seconds. 0 means tracking will continue until manually stopped. Default: 0",
    "    * SAMPLE ratio",
    "        Keys are tracked with probability 1/ratio. Default: 1 (tracks every key)",
    "    * SLOTS count slot...",
    "        Specify which slots to track keys from. Only available in cluster mode. Default: empty (track all slots)",
    "STOP",
    "    Stop hotkeys tracking. Results are still available via GET",
    "GET",
    "    Get results from hotkeys tracking.",
    "RESET",
    "    Reset memory used for hotkeys tracking. Tracking must have been stopped.",
    "    Results will no longer be available after this command.",
    "HELP",
    "    Print this help.",
];

/// The server's tracking session, if it has one.
#[derive(Default)]
pub struct Hotkeys {
    /// Whether the session is tracking: what every command reads.
    pub(crate) active: AtomicBool,
    session: Mutex<Option<Session>>,
}

/// What `HOTKEYS START` asked for.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
struct Plan {
    cpu: bool,
    net: bool,
    /// How many keys `GET` reports for each metric.
    count: usize,
    /// Seconds after which tracking stops by itself; 0 for never.
    duration: u64,
    /// One command in this many is tracked.
    sample: u64,
}

struct Session {
    plan: Plan,
    started: Instant,
    started_unix_ms: u64,
    /// How long the session tracked, once it has stopped.
    tracked: Option<Duration>,
    /// The process's CPU time (user and system, in milliseconds) when the
    /// session started, and how much it had used when it stopped.
    cpu_start: Option<(u64, u64)>,
    cpu_used: Option<(u64, u64)>,
    /// Microseconds and bytes of every command that named a key, sampled
    /// or not.
    all_micros: u64,
    all_bytes: u64,
    /// Bytes given to keys.
    net_bytes: u64,
    /// For each key, the microseconds and the bytes it was given.
    keys: HashMap<Bytes, (u64, u64)>,
    /// State of the generator that picks the sampled commands.
    seed: u64,
}

impl Session {
    fn new(plan: Plan) -> Session {
        Session {
            plan,
            started: Instant::now(),
            started_unix_ms: now_ms(),
            tracked: None,
            cpu_start: cpu_times(),
            cpu_used: None,
            all_micros: 0,
            all_bytes: 0,
            net_bytes: 0,
            keys: HashMap::new(),
            seed: now_ms() | 1,
        }
    }

    /// The time the session set itself has run out, if it set one.
    fn expired(&self) -> bool {
        self.plan.duration > 0 && self.started.elapsed() >= Duration::from_secs(self.plan.duration)
    }

    fn stop(&mut self) {
        if self.tracked.is_none() {
            let mut tracked = self.started.elapsed();
            if self.plan.duration > 0 {
                tracked = tracked.min(Duration::from_secs(self.plan.duration));
            }
            self.tracked = Some(tracked);
            self.cpu_used = self.cpu_now();
        }
    }

    /// The CPU time the process has used since the session started.
    fn cpu_now(&self) -> Option<(u64, u64)> {
        let (user, system) = self.cpu_start?;
        let (user_now, system_now) = cpu_times()?;
        Some((user_now.saturating_sub(user), system_now.saturating_sub(system)))
    }

    /// Whether the next command is one of those tracked.
    fn sampled(&mut self) -> bool {
        if self.plan.sample <= 1 {
            return true;
        }
        // xorshift64
        self.seed ^= self.seed << 13;
        self.seed ^= self.seed >> 7;
        self.seed ^= self.seed << 17;
        self.seed.is_multiple_of(self.plan.sample)
    }

    fn record(&mut self, keys: &[&Bytes], micros: u64, bytes: u64) {
        self.all_micros += micros;
        self.all_bytes += bytes;
        if !self.sampled() {
            return;
        }
        let share = keys.len() as u64;
        for key in keys {
            let entry = match self.keys.get_mut(*key) {
                Some(entry) => entry,
                None => self.keys.entry(Bytes::copy_from_slice(key)).or_default(),
            };
            entry.0 += micros / share;
            entry.1 += bytes / share;
            self.net_bytes += bytes / share;
        }
        if self.keys.len() > MOST_KEYS {
            self.forget_the_least();
        }
    }

    /// Let go of the half of the keys that were given the least.
    fn forget_the_least(&mut self) {
        let weight = |&(micros, bytes): &(u64, u64)| if self.plan.cpu { micros } else { bytes };
        let mut weights: Vec<u64> = self.keys.values().map(weight).collect();
        let middle = weights.len() / 2;
        let (_, &mut median, _) = weights.select_nth_unstable(middle);
        let cpu = self.plan.cpu;
        self.keys.retain(|_, &mut (micros, bytes)| if cpu { micros } else { bytes } > median);
    }

    /// The `count` keys with the most of what `metric` picks, most first
    /// (and by name among equals), as key, amount, key, amount.
    fn top(&self, metric: fn(&(u64, u64)) -> u64) -> Resp {
        let mut keys: Vec<(&Bytes, u64)> = self.keys.iter().map(|(key, given)| (key, metric(given))).collect();
        keys.retain(|&(_, amount)| amount > 0);
        keys.sort_unstable_by(|a, b| b.1.cmp(&a.1).then_with(|| a.0.cmp(b.0)));
        keys.truncate(self.plan.count);
        Resp::Array(
            keys.into_iter()
                .flat_map(|(key, amount)| [Resp::Bulk(key.clone()), Resp::Integer(amount as i64)])
                .collect(),
        )
    }

    fn report(&self, active: bool) -> Resp {
        let integer = |value: u64| Resp::Integer(i64::try_from(value).unwrap_or(i64::MAX));
        let tracked = self.tracked.unwrap_or_else(|| self.started.elapsed());
        let mut fields = vec![
            Resp::bulk("tracking-active"),
            Resp::Integer(i64::from(active)),
            Resp::bulk("sample-ratio"),
            integer(self.plan.sample),
            Resp::bulk("selected-slots"),
            Resp::Array(vec![Resp::Array(vec![Resp::Integer(0), Resp::Integer(16383)])]),
            Resp::bulk("all-commands-all-slots-us"),
            integer(self.all_micros),
            Resp::bulk("net-bytes-all-commands-all-slots"),
            integer(self.all_bytes),
            Resp::bulk("collection-start-time-unix-ms"),
            integer(self.started_unix_ms),
            Resp::bulk("collection-duration-ms"),
            integer(tracked.as_millis() as u64),
        ];
        if self.plan.cpu {
            if let Some((user, system)) = self.cpu_used.or_else(|| self.cpu_now()) {
                fields.extend([
                    Resp::bulk("total-cpu-time-user-ms"),
                    integer(user),
                    Resp::bulk("total-cpu-time-sys-ms"),
                    integer(system),
                ]);
            }
        }
        if self.plan.net {
            fields.extend([Resp::bulk("total-net-bytes"), integer(self.net_bytes)]);
        }
        if self.plan.cpu {
            fields.extend([Resp::bulk("by-cpu-time-us"), self.top(|given| given.0)]);
        }
        if self.plan.net {
            fields.extend([Resp::bulk("by-net-bytes"), self.top(|given| given.1)]);
        }
        Resp::Array(vec![Resp::Map(fields)])
    }
}

impl Hotkeys {
    /// A connection's command `args` ran for `elapsed` and was answered
    /// with `written_len` bytes, while the session was tracking.
    pub(crate) fn ran(&self, args: &[Bytes], elapsed: Duration, written_len: usize) {
        let Ok(row) = command::describe(args) else {
            return;
        };
        let Ok(keys) = command::keys(row, args) else {
            return;
        };
        if keys.is_empty() {
            return;
        }
        // What the command took on the wire, sent as an array of bulk
        // strings.
        let sent: usize = digits(args.len()) + 3 + args.iter().map(|arg| digits(arg.len()) + arg.len() + 5).sum::<usize>();
        let mut session = self.session.lock();
        let Some(session) = session.as_mut() else {
            return;
        };
        if session.tracked.is_some() {
            return;
        }
        if session.expired() {
            session.stop();
            self.active.store(false, Ordering::Relaxed);
            return;
        }
        session.record(&keys, elapsed.as_micros() as u64, (sent + written_len) as u64);
    }

    /// Whether there is a session, and whether it is tracking: what `INFO`
    /// says under `# Hotkeys`.
    pub(crate) fn state(&self) -> Option<bool> {
        let mut session = self.session.lock();
        let session = session.as_mut()?;
        Some(self.settle(session))
    }

    /// Stop `session` if its time has run out, and say whether it is
    /// still tracking.
    fn settle(&self, session: &mut Session) -> bool {
        if session.tracked.is_none() && session.expired() {
            session.stop();
            self.active.store(false, Ordering::Relaxed);
        }
        session.tracked.is_none()
    }
}

/// The number of decimal digits of `n`.
fn digits(n: usize) -> usize {
    n.checked_ilog10().map_or(1, |log| log as usize + 1)
}

pub(crate) fn hotkeys(engine: &Engine, args: &[Bytes]) -> Reply {
    let [subcommand, rest @ ..] = args else {
        return Err(wrong_arity("hotkeys"));
    };
    let hotkeys = &engine.stats().hotkeys;
    let no_arguments = |name: &str| if rest.is_empty() { Ok(()) } else { Err(wrong_arity(name)) };
    match subcommand.to_ascii_uppercase().as_slice() {
        b"HELP" => {
            no_arguments("hotkeys|help")?;
            Ok(Resp::Array(HELP.iter().map(|line| Resp::simple(line)).collect()))
        }
        b"START" => {
            let mut session = hotkeys.session.lock();
            if session.as_mut().is_some_and(|session| hotkeys.settle(session)) {
                return Err(Resp::error("ERR hotkey tracking session already in progress"));
            }
            *session = Some(Session::new(plan(rest)?));
            hotkeys.active.store(true, Ordering::Relaxed);
            Ok(Resp::ok())
        }
        b"STOP" => {
            no_arguments("hotkeys|stop")?;
            let mut session = hotkeys.session.lock();
            let Some(session) = session.as_mut() else {
                return Ok(Resp::Null);
            };
            if !hotkeys.settle(session) {
                return Ok(Resp::Null);
            }
            session.stop();
            hotkeys.active.store(false, Ordering::Relaxed);
            Ok(Resp::ok())
        }
        b"GET" => {
            no_arguments("hotkeys|get")?;
            let mut session = hotkeys.session.lock();
            Ok(match session.as_mut() {
                Some(session) => {
                    let active = hotkeys.settle(session);
                    session.report(active)
                }
                None => Resp::Null,
            })
        }
        b"RESET" => {
            no_arguments("hotkeys|reset")?;
            let mut session = hotkeys.session.lock();
            if session.as_mut().is_some_and(|session| hotkeys.settle(session)) {
                return Err(Resp::error("ERR hotkey tracking session in progress, stop tracking first"));
            }
            *session = None;
            Ok(Resp::ok())
        }
        _ => {
            let name = crate::engine::c_str(subcommand);
            let name = &name[..name.len().min(128)];
            Err(error_from_bytes(&[b"ERR unknown subcommand '", name, b"'. Try HOTKEYS HELP."].concat()))
        }
    }
}

/// What the arguments of `HOTKEYS START` ask for, refused as Redis refuses
/// them.
fn plan(args: &[Bytes]) -> Result<Plan, Resp> {
    let is = |arg: &Bytes, word: &[u8]| arg.eq_ignore_ascii_case(word);
    let [metrics, count, rest @ ..] = args else {
        return Err(Resp::error("ERR METRICS parameter is required"));
    };
    if !is(metrics, b"METRICS") {
        return Err(Resp::error("ERR METRICS parameter is required"));
    }
    let count = match parse_i64(count) {
        Some(count @ 1..=2) => count as usize,
        _ => return Err(Resp::error("ERR METRICS count must be > 0 and <= 2")),
    };
    if rest.len() < count {
        return Err(Resp::error("ERR METRICS count does not match number of metric types provided"));
    }
    let (names, mut options) = rest.split_at(count);
    let mut plan = Plan { cpu: false, net: false, count: 10, duration: 0, sample: 1 };
    // A word that names no metric is passed over, as Redis passes over
    // it, as long as another does.
    for name in names {
        let (chosen, word) = if is(name, b"CPU") {
            (&mut plan.cpu, "CPU")
        } else if is(name, b"NET") {
            (&mut plan.net, "NET")
        } else {
            continue;
        };
        if std::mem::replace(chosen, true) {
            return Err(Resp::error(format!("ERR METRICS {word} defined more than once!")));
        }
    }
    if !plan.cpu && !plan.net {
        return Err(Resp::error("ERR METRICS no valid metrics passed. Supported: CPU|NET"));
    }
    while let [option, more @ ..] = options {
        let [value, more @ ..] = more else {
            return Err(Resp::error(SYNTAX));
        };
        if is(option, b"SLOTS") {
            return Err(Resp::error("ERR SLOTS parameter cannot be used in non-cluster mode"));
        }
        let value = parse_i64(value);
        if is(option, b"COUNT") {
            match value {
                Some(count @ 1..=64) => plan.count = count as usize,
                _ => return Err(Resp::error("ERR COUNT must be between 1 and 64")),
            }
        } else if is(option, b"DURATION") {
            match value {
                Some(duration @ 0..=1_000_000) => plan.duration = duration as u64,
                _ => return Err(Resp::error("ERR DURATION must be between 0 and 1000000")),
            }
        } else if is(option, b"SAMPLE") {
            match value {
                Some(sample @ 1..=0x7fff_ffff) => plan.sample = sample as u64,
                _ => return Err(Resp::error("ERR SAMPLE ratio must be positive")),
            }
        } else {
            return Err(Resp::error(SYNTAX));
        }
        options = more;
    }
    Ok(plan)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::commands::testutil::{engine, run};

    fn error(reply: Resp) -> String {
        match reply {
            Resp::Error(message) => String::from_utf8_lossy(&message).into_owned(),
            other => panic!("not an error: {other:?}"),
        }
    }

    #[test]
    fn start_reads_its_arguments_as_redis_does() {
        let plan = |line: &str| {
            let args: Vec<Bytes> = line.split(' ').map(|word| Bytes::copy_from_slice(word.as_bytes())).collect();
            super::plan(&args).map_err(error)
        };
        assert_eq!(
            plan("METRICS 2 net CPU count 3 DURATION 5 SAMPLE 7 COUNT 4"),
            Ok(Plan { cpu: true, net: true, count: 4, duration: 5, sample: 7 })
        );
        assert_eq!(plan("METRICS 2 CPU COUNT"), Ok(Plan { cpu: true, net: false, count: 10, duration: 0, sample: 1 }));
        for (line, refusal) in [
            ("METRICS", "ERR METRICS parameter is required"),
            ("COUNT 3 METRICS 1 NET", "ERR METRICS parameter is required"),
            ("METRICS 0 CPU", "ERR METRICS count must be > 0 and <= 2"),
            ("METRICS x CPU", "ERR METRICS count must be > 0 and <= 2"),
            ("METRICS 2 CPU", "ERR METRICS count does not match number of metric types provided"),
            ("METRICS 2 CPU CPU", "ERR METRICS CPU defined more than once!"),
            ("METRICS 1 FOO", "ERR METRICS no valid metrics passed. Supported: CPU|NET"),
            ("METRICS 1 CPU NET", "ERR syntax error"),
            ("METRICS 1 CPU COUNT", "ERR syntax error"),
            ("METRICS 1 CPU COUNT 65", "ERR COUNT must be between 1 and 64"),
            ("METRICS 1 CPU DURATION -1", "ERR DURATION must be between 0 and 1000000"),
            ("METRICS 1 CPU SAMPLE 0", "ERR SAMPLE ratio must be positive"),
            ("METRICS 1 CPU SAMPLE 2147483648", "ERR SAMPLE ratio must be positive"),
            ("METRICS 1 CPU SLOTS", "ERR syntax error"),
            ("METRICS 1 CPU SLOTS x", "ERR SLOTS parameter cannot be used in non-cluster mode"),
            ("METRICS 1 CPU SLOTS 1 5", "ERR SLOTS parameter cannot be used in non-cluster mode"),
        ] {
            assert_eq!(plan(line), Err(refusal.to_string()), "{line}");
        }
    }

    #[test]
    fn a_session_starts_stops_and_is_reset() {
        let e = engine();
        assert_eq!(run(&e, "HOTKEYS GET"), Resp::Null);
        assert_eq!(run(&e, "HOTKEYS STOP"), Resp::Null);
        assert_eq!(run(&e, "HOTKEYS RESET"), Resp::ok());
        assert_eq!(run(&e, "HOTKEYS START METRICS 1 NET"), Resp::ok());
        assert!(e.stats().hotkeys.active.load(Ordering::Relaxed));
        assert_eq!(
            error(run(&e, "HOTKEYS START METRICS 1 CPU")),
            "ERR hotkey tracking session already in progress"
        );
        assert_eq!(
            error(run(&e, "HOTKEYS RESET")),
            "ERR hotkey tracking session in progress, stop tracking first"
        );
        assert_eq!(run(&e, "HOTKEYS STOP"), Resp::ok());
        assert!(!e.stats().hotkeys.active.load(Ordering::Relaxed));
        assert_eq!(run(&e, "HOTKEYS STOP"), Resp::Null);
        assert!(matches!(run(&e, "HOTKEYS GET"), Resp::Array(sessions) if sessions.len() == 1));
        // A stopped session gives way to a new one.
        assert_eq!(run(&e, "HOTKEYS START METRICS 1 CPU"), Resp::ok());
        assert_eq!(run(&e, "HOTKEYS STOP"), Resp::ok());
        assert_eq!(run(&e, "HOTKEYS RESET"), Resp::ok());
        assert_eq!(run(&e, "HOTKEYS GET"), Resp::Null);
    }

    /// The fields of the one session `HOTKEYS GET` reports.
    fn fields(e: &Engine) -> Vec<Resp> {
        match run(e, "HOTKEYS GET") {
            Resp::Array(mut sessions) => match sessions.pop() {
                Some(Resp::Array(fields)) => fields,
                other => panic!("{other:?}"),
            },
            other => panic!("{other:?}"),
        }
    }

    fn field(fields: &[Resp], name: &str) -> Resp {
        let at = fields.iter().position(|field| *field == Resp::bulk(name.to_string())).expect(name);
        fields[at + 1].clone()
    }

    #[test]
    fn keys_are_given_what_their_commands_took() {
        let e = engine();
        run(&e, "HOTKEYS START METRICS 2 CPU NET COUNT 2");
        let command = |line: &str| -> Vec<Bytes> {
            line.split(' ').map(|word| Bytes::copy_from_slice(word.as_bytes())).collect()
        };
        let hotkeys = &e.stats().hotkeys;
        // `SET a 1` is 27 bytes and `+OK` 5; `MSET x 1 y 2` is 42 and 5,
        // shared by two keys; PING names no key.
        hotkeys.ran(&command("SET a 1"), Duration::from_micros(10), b"+OK\r\n".len());
        hotkeys.ran(&command("SET a 1"), Duration::from_micros(10), b"+OK\r\n".len());
        hotkeys.ran(&command("MSET x 1 y 2"), Duration::from_micros(9), b"+OK\r\n".len());
        hotkeys.ran(&command("PING"), Duration::from_micros(100), b"+PONG\r\n".len());
        let fields = fields(&e);
        assert_eq!(field(&fields, "tracking-active"), Resp::Integer(1));
        assert_eq!(field(&fields, "sample-ratio"), Resp::Integer(1));
        assert_eq!(field(&fields, "all-commands-all-slots-us"), Resp::Integer(29));
        assert_eq!(field(&fields, "net-bytes-all-commands-all-slots"), Resp::Integer(111));
        assert_eq!(field(&fields, "total-net-bytes"), Resp::Integer(110));
        assert_eq!(
            field(&fields, "by-cpu-time-us"),
            Resp::Array(vec![Resp::bulk("a"), Resp::Integer(20), Resp::bulk("x"), Resp::Integer(4)])
        );
        assert_eq!(
            field(&fields, "by-net-bytes"),
            Resp::Array(vec![Resp::bulk("a"), Resp::Integer(64), Resp::bulk("x"), Resp::Integer(23)])
        );
        // Nothing is counted once the session has stopped.
        run(&e, "HOTKEYS STOP");
        hotkeys.ran(&command("SET a 1"), Duration::from_micros(10), b"+OK\r\n".len());
        let fields = self::fields(&e);
        assert_eq!(field(&fields, "tracking-active"), Resp::Integer(0));
        assert_eq!(field(&fields, "all-commands-all-slots-us"), Resp::Integer(29));
    }

    #[test]
    fn the_least_keys_are_forgotten_past_the_limit() {
        let mut session = Session::new(Plan { cpu: false, net: true, count: 3, duration: 0, sample: 1 });
        for i in 0..=MOST_KEYS {
            let key = Bytes::from(format!("key{i}"));
            session.record(&[&key], 1, 1 + (i as u64 % 7));
        }
        assert!(session.keys.len() <= MOST_KEYS / 2 + MOST_KEYS / 7 + 1, "{}", session.keys.len());
        assert!(session.keys.values().all(|&(_, bytes)| bytes > 1));
    }

    #[test]
    fn one_command_in_so_many_is_sampled() {
        let mut session = Session::new(Plan { cpu: true, net: false, count: 3, duration: 0, sample: 4 });
        let key = Bytes::from("k");
        for _ in 0..4_000 {
            session.record(&[&key], 1, 1);
        }
        assert_eq!(session.all_micros, 4_000);
        let sampled = session.keys[&key].0;
        assert!((700..1_300).contains(&sampled), "{sampled}");
    }
}
