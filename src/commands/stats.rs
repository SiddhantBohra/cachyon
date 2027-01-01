//! What a server knows about itself: the counters `INFO` reports, the
//! settings `CONFIG` reads and changes, and the session `HOTKEYS` tracks.
//!
//! All of it belongs to one [`Engine`] ([`Engine::stats`]), not to the
//! process, so that several engines in one process (tests, say) do not count
//! each other's work. The commands themselves are in the modules next to
//! this one ([`super::info`], [`super::config`], [`super::memory`],
//! [`super::hotkeys`]); [`dispatch`] sends each to its own.
//!
//! # What counting costs
//!
//! Nothing here is written by two connections on the path of an ordinary
//! command:
//!
//! * what the store counts (hits, misses, expired keys) is a plain number in
//!   each shard, moved on under the lock the command already holds
//!   ([`crate::store::Tally`]);
//! * what a connection counts (commands, bytes) is in its own [`Meter`], on
//!   cache lines no other connection writes; `INFO` adds the meters up;
//! * whether `HOTKEYS` is tracking is one flag that is read, and written
//!   only by `HOTKEYS` itself.
//!
//! Everything shared and written (the error counts, the tracking session)
//! is behind those: a command that succeeds while nothing is tracked never
//! reaches it.

use super::hotkeys::Hotkeys;
use crate::engine::{wrong_arity, Engine, Reply};
use crate::resp::Resp;
use crate::store::{now_ms, Store};
use bytes::Bytes;
use parking_lot::Mutex;
use std::collections::BTreeMap;
use std::net::SocketAddr;
use std::sync::atomic::{AtomicU64, AtomicUsize, Ordering};
use std::sync::Arc;
use std::time::Instant;

/// What one connection has counted. Written by its own connection only,
/// read by `INFO`.
#[derive(Default)]
#[repr(align(128))]
pub struct Meter {
    commands: AtomicU64,
    input: AtomicU64,
    output: AtomicU64,
}

impl Meter {
    /// One more to a counter only this connection writes: a load and a
    /// store, with no need for the two to be one step.
    #[inline]
    fn add(counter: &AtomicU64, more: u64) {
        counter.store(counter.load(Ordering::Relaxed).wrapping_add(more), Ordering::Relaxed);
    }

    /// `bytes` were read from the client.
    #[inline]
    pub fn read(&self, bytes: usize) {
        Meter::add(&self.input, bytes as u64);
    }
}

/// A connection's place among the connected clients, with its [`Meter`].
/// Dropping it is the connection ending: its counts are kept in the
/// server's totals.
pub struct Connected {
    stats: Arc<ServerStats>,
    meter: Arc<Meter>,
    /// When the command being run started, if `HOTKEYS` wants to know.
    started: Option<Instant>,
}

impl Connected {
    #[inline]
    pub fn meter(&self) -> &Meter {
        &self.meter
    }

    /// A command is about to run.
    #[inline]
    pub fn begin(&mut self) {
        if self.stats.hotkeys.active.load(Ordering::Relaxed) {
            self.started = Some(Instant::now());
        }
    }

    /// The command `args` has run and `written` (plus `extra_bytes` queued
    /// for zero-copy vectored writes) is what it was answered with (nothing,
    /// if it is not answered yet, or never); `queued` says whether the
    /// connection was in a transaction when it was sent.
    #[inline]
    pub fn end(&mut self, args: &[Bytes], written: &[u8], extra_bytes: usize, queued: bool) {
        Meter::add(&self.meter.output, (written.len() + extra_bytes) as u64);
        if written.first() == Some(&b'-') || queued || self.started.is_some() {
            return self.end_unusual(args, written, extra_bytes, queued);
        }
        Meter::add(&self.meter.commands, 1);
    }

    /// [`Connected::end`] for a command that failed, was sent inside a
    /// transaction, or ran while hot keys are tracked.
    #[cold]
    #[inline(never)]
    fn end_unusual(&mut self, args: &[Bytes], written: &[u8], extra_bytes: usize, queued: bool) {
        if let Some(started) = self.started.take() {
            self.stats.hotkeys.ran(args, started.elapsed(), written.len() + extra_bytes);
        }
        let is = |name: &[u8]| args.first().is_some_and(|sent| sent.eq_ignore_ascii_case(name));
        let ran = if written.first() == Some(&b'-') {
            let error = written[1..].split(|&byte| byte == b'\r').next().unwrap_or_default();
            self.stats.failed(error);
            // Redis counts a command when it runs, and one it refuses
            // before that (no such command, or not these arguments) never
            // does.
            u64::from(!REFUSALS.iter().any(|refusal| error.starts_with(refusal)))
        } else if queued && written == b"+QUEUED\r\n" {
            // Counted by the EXEC that runs it.
            0
        } else if queued && is(b"EXEC") && written.first() == Some(&b'*') {
            // EXEC and each of the commands it ran.
            let length = written[1..].split(|&byte| byte == b'\r').next().unwrap_or_default();
            1 + std::str::from_utf8(length).ok().and_then(|text| text.parse::<u64>().ok()).unwrap_or(0)
        } else {
            1
        };
        Meter::add(&self.meter.commands, ran);
    }
}

impl Drop for Connected {
    fn drop(&mut self) {
        let mut live = self.stats.live.lock();
        live.retain(|meter| !Arc::ptr_eq(meter, &self.meter));
        // Under the lock, so that `INFO` sees the connection's counts
        // once: in its meter, or in the totals.
        for (total, counter) in [
            (&self.stats.retired.commands, &self.meter.commands),
            (&self.stats.retired.input, &self.meter.input),
            (&self.stats.retired.output, &self.meter.output),
        ] {
            total.fetch_add(counter.load(Ordering::Relaxed), Ordering::Relaxed);
        }
    }
}

/// How the replies start that refuse a command before it runs.
const REFUSALS: [&[u8]; 3] = [
    b"ERR unknown command",
    b"ERR unknown subcommand",
    b"ERR wrong number of arguments",
];

/// Most different error codes counted one by one (as in Redis, which stops
/// telling them apart past this many so that a client cannot fill the
/// server's memory with invented codes).
const ERROR_CODES: usize = 128;

/// What the connections have counted, added up.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct Traffic {
    pub commands: u64,
    pub input: u64,
    pub output: u64,
}

/// See the module documentation.
pub struct ServerStats {
    /// When the engine was made.
    pub(crate) started: Instant,
    /// Forty random hex digits that tell this run of the server from any
    /// other (`run_id`).
    pub(crate) run_id: String,
    /// `maxclients`.
    max_clients: AtomicUsize,
    /// Where the server listens, once it does.
    listening: Mutex<Option<SocketAddr>>,
    /// Connections accepted, and refused for being one too many.
    received: AtomicU64,
    rejected: AtomicU64,
    /// The meter of every connection there is.
    live: Mutex<Vec<Arc<Meter>>>,
    /// What the connections that are gone had counted.
    retired: Meter,
    /// Error replies sent, by their code (the first word), and all together.
    errors: Mutex<BTreeMap<Vec<u8>, u64>>,
    error_replies: AtomicU64,
    /// `CONFIG RESETSTAT` cannot empty the meters of other connections
    /// without writing to them, so it remembers what they read when it
    /// ran, and `INFO` takes that off.
    baseline: Mutex<Traffic>,
    pub(crate) hotkeys: Hotkeys,
}

impl Default for ServerStats {
    fn default() -> ServerStats {
        ServerStats {
            started: Instant::now(),
            run_id: (0..40).map(|_| char::from(b"0123456789abcdef"[usize::from(rand::random::<u8>() % 16)])).collect(),
            max_clients: AtomicUsize::new(crate::server::DEFAULT_MAX_CLIENTS),
            listening: Mutex::new(None),
            received: AtomicU64::new(0),
            rejected: AtomicU64::new(0),
            live: Mutex::new(Vec::new()),
            retired: Meter::default(),
            errors: Mutex::new(BTreeMap::new()),
            error_replies: AtomicU64::new(0),
            baseline: Mutex::new(Traffic::default()),
            hotkeys: Hotkeys::default(),
        }
    }
}

impl ServerStats {
    /// A connection was accepted.
    pub fn connect(self: &Arc<Self>) -> Connected {
        let meter = Arc::new(Meter::default());
        self.received.fetch_add(1, Ordering::Relaxed);
        self.live.lock().push(Arc::clone(&meter));
        Connected { stats: Arc::clone(self), meter, started: None }
    }

    /// A script ran a command: one more command processed, as in Redis.
    /// (Counted with the connections that are gone, which is where a
    /// count that belongs to no connection's meter is kept.)
    #[inline]
    pub fn scripted(&self) {
        self.retired.commands.fetch_add(1, Ordering::Relaxed);
    }

    /// A connection was refused: `maxclients` were connected already.
    pub fn refused(&self) {
        self.rejected.fetch_add(1, Ordering::Relaxed);
    }

    /// The server listens on `address`.
    pub fn listen(&self, address: SocketAddr) {
        *self.listening.lock() = Some(address);
    }

    pub fn listening(&self) -> Option<SocketAddr> {
        *self.listening.lock()
    }

    #[inline]
    pub fn max_clients(&self) -> usize {
        self.max_clients.load(Ordering::Relaxed)
    }

    pub fn set_max_clients(&self, max: usize) {
        self.max_clients.store(max, Ordering::Relaxed);
    }

    /// Connections there are now.
    pub fn connected(&self) -> usize {
        self.live.lock().len()
    }

    /// Connections accepted, and connections refused.
    pub fn connections(&self) -> (u64, u64) {
        (self.received.load(Ordering::Relaxed), self.rejected.load(Ordering::Relaxed))
    }

    /// An error was sent as a reply. `error` is its text, code first.
    pub fn failed(&self, error: &[u8]) {
        self.error_replies.fetch_add(1, Ordering::Relaxed);
        let code = error.split(|&byte| byte == b' ').next().unwrap_or_default();
        let mut errors = self.errors.lock();
        if let Some(count) = errors.get_mut(code) {
            *count += 1;
        } else if errors.len() < ERROR_CODES {
            errors.insert(code.to_vec(), 1);
        }
    }

    /// Error replies sent, and how many of each code.
    pub fn errors(&self) -> (u64, Vec<(Vec<u8>, u64)>) {
        let errors = self.errors.lock();
        (
            self.error_replies.load(Ordering::Relaxed),
            errors.iter().map(|(code, &count)| (code.clone(), count)).collect(),
        )
    }

    /// What every connection, here or gone, has counted since the server
    /// started.
    fn traffic_ever(&self) -> Traffic {
        let live = self.live.lock();
        let sum = |counter: fn(&Meter) -> &AtomicU64| {
            live.iter()
                .map(|meter| counter(meter).load(Ordering::Relaxed))
                .fold(counter(&self.retired).load(Ordering::Relaxed), u64::wrapping_add)
        };
        Traffic {
            commands: sum(|meter| &meter.commands),
            input: sum(|meter| &meter.input),
            output: sum(|meter| &meter.output),
        }
    }

    /// What the connections have counted since `CONFIG RESETSTAT` last ran.
    pub fn traffic(&self) -> Traffic {
        let ever = self.traffic_ever();
        let baseline = self.baseline.lock();
        Traffic {
            commands: ever.commands.wrapping_sub(baseline.commands),
            input: ever.input.wrapping_sub(baseline.input),
            output: ever.output.wrapping_sub(baseline.output),
        }
    }

    /// `CONFIG RESETSTAT`: every count starts again from nothing. (The
    /// connections accepted so far are forgotten too, as in Redis; those
    /// connected now stay counted as connected.)
    pub fn reset(&self, store: &Store) {
        store.reset_tally();
        self.received.store(0, Ordering::Relaxed);
        self.rejected.store(0, Ordering::Relaxed);
        self.error_replies.store(0, Ordering::Relaxed);
        self.errors.lock().clear();
        *self.baseline.lock() = self.traffic_ever();
    }

    /// Seconds since the engine was made.
    pub fn uptime(&self) -> u64 {
        self.started.elapsed().as_secs()
    }
}

/// Whether the lookups of the command `name` (already upper-cased) count as
/// `keyspace_hits` and `keyspace_misses`: whether it reads the keys it
/// names, as Redis sees it.
///
/// These are the commands the reference's table flags `readonly` and that
/// name a key, and the four that change a key after reading it as a reader
/// does (`GETDEL`, `GETEX`, `GETSET`, `SORT`). `MEMORY USAGE` and the
/// scripts that only read are flagged so too and count nothing themselves;
/// `COPY` and `SET ... GET` count the one lookup that is a read where they
/// make it. A command added to Cachyon that reads goes here; until it does
/// its lookups are not counted.
#[inline]
pub(crate) fn reads(name: &[u8]) -> bool {
    matches!(
        name,
        b"GET" | b"TTL"
            | b"LCS" | b"MGET" | b"PTTL" | b"TYPE" | b"DUMP" | b"HGET" | b"HLEN" | b"LLEN" | b"LPOS" | b"STTL"
            | b"HTTL" | b"XLEN" | b"SORT"
            | b"HKEYS" | b"HMGET" | b"HPTTL" | b"HSCAN" | b"HVALS" | b"SCARD" | b"SDIFF" | b"SPTTL" | b"SSCAN"
            | b"TOUCH" | b"XREAD" | b"ZCARD" | b"ZDIFF" | b"ZRANK" | b"ZSCAN" | b"GETEX" | b"XINFO"
            | b"BITPOS" | b"DIGEST" | b"EXISTS" | b"GEOPOS" | b"GETBIT" | b"LINDEX" | b"LRANGE" | b"OBJECT"
            | b"SINTER" | b"STRLEN" | b"SUBSTR" | b"SUNION" | b"XRANGE" | b"ZCOUNT" | b"ZINTER" | b"ZRANGE"
            | b"ZSCORE" | b"ZUNION" | b"GETDEL" | b"GETSET"
            | b"GEODIST" | b"GEOHASH" | b"HEXISTS" | b"HGETALL" | b"HSTRLEN" | b"PFCOUNT" | b"SORT_RO" | b"ZMSCORE"
            | b"BITCOUNT" | b"GETRANGE" | b"SMEMBERS" | b"XPENDING" | b"ZREVRANK"
            | b"GEOSEARCH" | b"SDIFFCARD" | b"SISMEMBER" | b"XREVRANGE" | b"ZLEXCOUNT" | b"ZREVRANGE"
            | b"EXPIRETIME" | b"HRANDFIELD" | b"SINTERCARD" | b"SMISMEMBER" | b"SUNIONCARD" | b"ZINTERCARD"
            | b"BITFIELD_RO" | b"HEXPIRETIME" | b"PEXPIRETIME" | b"SEXPIRETIME" | b"SRANDMEMBER" | b"ZRANDMEMBER"
            | b"ZRANGEBYLEX"
            | b"GEORADIUS_RO" | b"HPEXPIRETIME" | b"SPEXPIRETIME"
            | b"ZRANGEBYSCORE" | b"ZREVRANGEBYLEX"
            | b"BITRANGEINTARRAY" | b"ZREVRANGEBYSCORE"
            | b"GEORADIUSBYMEMBER_RO"
    )
}

/// Run `name` (already upper-cased) if it is one of the commands about the
/// server itself.
pub(crate) fn dispatch(engine: &Engine, store: &Store, name: &[u8], args: &[Bytes], now: u64) -> Reply {
    match name {
        b"INFO" => super::info::info(engine, args, now),
        b"CONFIG" => super::config::config(engine, args),
        b"MEMORY" => super::memory::memory(engine, store, args, now),
        b"HOTKEYS" => super::hotkeys::hotkeys(engine, args),
        b"ROLE" => role(engine, args),
        _ => lolwut(args),
    }
}

/// `ROLE`: current replication role (`master` or `slave`), offset, and peer
/// details in Redis's exact format.
fn role(engine: &Engine, args: &[Bytes]) -> Reply {
    if !args.is_empty() {
        return Err(wrong_arity("role"));
    }
    Ok(engine.replication().role_reply())
}

/// `LOLWUT [VERSION version] [argument ...]`: Redis draws a piece of
/// computer art, differently for some versions, and signs it with its own
/// version. Cachyon signs and does not draw, which is what Redis itself
/// answers for a version that has no piece of its own.
fn lolwut(args: &[Bytes]) -> Reply {
    if let [option, version, ..] = args {
        if option.eq_ignore_ascii_case(b"VERSION") && crate::engine::parse_i64(version).is_none() {
            return Err(Resp::error(crate::engine::NOT_INTEGER));
        }
    }
    Ok(Resp::Verbatim(Bytes::from(format!("Redis ver. {}\n", super::keyspace::REDIS_VERSION))))
}

/// The time, for the lines of `INFO` that report it.
pub(crate) fn unix_micros() -> u128 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map_or(u128::from(now_ms()) * 1000, |since| since.as_micros())
}
