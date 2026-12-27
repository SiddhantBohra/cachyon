//! `cachyon-cli bench`: a closed-loop load generator.
//!
//! Each OS thread owns some of the connections and drives them in turn with
//! blocking sockets: write a batch of `--pipeline` requests, later read all
//! of its replies, then write the next batch on that connection. Requests
//! are encoded once into templates; a batch is the templates copied into a
//! reused buffer with the key digits patched in place, so the hot loop
//! allocates nothing. Replies are skipped over in place, not parsed into
//! values.
//!
//! A request's latency runs from just before its batch is written to the
//! moment the read that completed its reply returned, so under pipelining
//! each request in a batch gets its own time. A thread reads one connection
//! at a time, so a reply that arrives while the thread is busy with another
//! connection is timed when the thread gets to it: more threads (up to one
//! per client) make the timing tighter.

use crate::client::encode;
use crate::histogram::Histogram;
use crate::Target;
use std::io::{self, Read, Write};
use std::net::TcpStream;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Barrier;
use std::time::{Duration, Instant};

pub const USAGE: &str = "\
Usage: cachyon-cli [-h HOST] [-p PORT] bench [OPTIONS]

Load the server from many connections and report throughput and latency
per command: ops/s, then average, p50, p99, p99.9 and maximum latency in
milliseconds. Latency is measured from writing a request to reading its
reply. The load is closed-loop: each connection waits for all replies of a
batch before sending the next, as redis-benchmark does.

Workload:
  -t, --test LIST       comma-separated tests to run one after another:
                        set, get, incr, lpush, hset, ping, mixed
                        (default: mixed)
      --ratio SET:GET   the mix of SET and GET in the mixed test
                        (default: 1:10)
  -k, --keys N          pick keys at random from N (default: 100000)
  -d, --data-size BYTES size of each value (default: 3)
      --ttl SECS        give every SET key a TTL (SET ... EX SECS)
      --preload         SET every key once before the tests, so GETs hit

Load:
  -c, --clients C       connections (default: 50)
  -T, --threads T       OS threads sharing the connections (default: 4,
                        or C if fewer); each reads its connections in
                        turn, so more threads time replies more tightly
  -P, --pipeline P      requests in flight per connection (default: 1)
  -n, --requests N      requests per test, over all connections
                        (default: 100000)
      --duration SECS   run each test for SECS instead of a request count

Output:
      --json            one line of JSON instead of a table
      --help            show this help

Also accepted here: -h/--host, -p/--port, -u/--url, -a/--pass, --user,
--connect-timeout.

Keys are key:N for SET and GET, counter:N for INCR, list:N for LPUSH and
hash:N for HSET, with N zero-padded so every request of a kind has the same
size. The exit status is 1 if the server answered any request with an error.

Examples:
  cachyon-cli bench
  cachyon-cli -p 7000 bench -t set,get -c 100 -T 4 -P 16 --duration 10
  cachyon-cli bench --ratio 1:1 -d 1024 --preload --json
";

#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub enum Kind {
    Set,
    Get,
    Incr,
    Lpush,
    Hset,
    Ping,
}

const KINDS: [Kind; 6] = [Kind::Set, Kind::Get, Kind::Incr, Kind::Lpush, Kind::Hset, Kind::Ping];

impl Kind {
    fn name(self) -> &'static str {
        match self {
            Kind::Set => "SET",
            Kind::Get => "GET",
            Kind::Incr => "INCR",
            Kind::Lpush => "LPUSH",
            Kind::Hset => "HSET",
            Kind::Ping => "PING",
        }
    }
}

#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub enum Test {
    Only(Kind),
    Mixed,
}

impl Test {
    fn name(self) -> String {
        match self {
            Test::Only(kind) => kind.name().to_ascii_lowercase(),
            Test::Mixed => "mixed".into(),
        }
    }
}

#[derive(Clone, Copy, PartialEq, Debug)]
pub enum Limit {
    Requests(u64),
    Duration(Duration),
}

#[derive(Debug)]
pub struct Config {
    pub tests: Vec<Test>,
    /// SETs and GETs per cycle of the mixed test.
    pub ratio: (u32, u32),
    pub keys: u64,
    pub data_size: usize,
    pub pipeline: usize,
    pub clients: usize,
    pub threads: usize,
    pub limit: Limit,
    pub ttl: Option<u64>,
    pub preload: bool,
    pub json: bool,
}

fn whole<T: std::str::FromStr + PartialOrd + Default>(name: &str, text: &str) -> Result<T, String> {
    text.parse::<T>()
        .ok()
        .filter(|n| *n > T::default())
        .ok_or_else(|| format!("{name} needs a positive whole number, not {text:?}"))
}

/// Threads when `--threads` is not given: without pipelining, each request
/// costs a write and a read system call, so one thread cannot keep a fast
/// server busy.
const DEFAULT_THREADS: usize = 4;

/// Parse the arguments after `bench`. `Ok(None)` means help was printed.
pub fn parse(args: Vec<Vec<u8>>, target: &mut Target, json: bool) -> Result<Option<Config>, String> {
    let mut config = Config {
        tests: vec![Test::Mixed],
        ratio: (1, 10),
        keys: 100_000,
        data_size: 3,
        pipeline: 1,
        clients: 50,
        threads: 0,
        limit: Limit::Requests(100_000),
        ttl: None,
        preload: false,
        json,
    };
    let mut requests = None;
    let mut duration = None;
    let mut args = args.into_iter();
    while let Some(arg) = args.next() {
        let text = String::from_utf8_lossy(&arg).into_owned();
        let mut value = || -> Result<String, String> {
            args.next()
                .map(|v| String::from_utf8_lossy(&v).into_owned())
                .ok_or_else(|| format!("{text} needs a value"))
        };
        if crate::target_option(target, &text, &mut value)? {
            continue;
        }
        match text.as_str() {
            "--help" => {
                print!("{USAGE}");
                return Ok(None);
            }
            "-t" | "--test" => config.tests = parse_tests(&value()?)?,
            "--ratio" => config.ratio = parse_ratio(&value()?)?,
            "-k" | "--keys" => config.keys = whole(&text, &value()?)?,
            "-d" | "--data-size" => {
                let v = value()?;
                config.data_size = v
                    .parse::<usize>()
                    .ok()
                    .filter(|&n| n <= cachyon::resp::MAX_BULK_LEN)
                    .ok_or_else(|| format!("{text} needs a size in bytes, not {v:?}"))?;
            }
            "--ttl" => config.ttl = Some(whole(&text, &value()?)?),
            "--preload" => config.preload = true,
            "-c" | "--clients" => config.clients = whole(&text, &value()?)?,
            "-T" | "--threads" => config.threads = whole(&text, &value()?)?,
            "-P" | "--pipeline" => config.pipeline = whole(&text, &value()?)?,
            "-n" | "--requests" => requests = Some(whole(&text, &value()?)?),
            "--duration" => {
                let v = value()?;
                let d = crate::parse_seconds(&text, &v)?;
                if d.is_zero() {
                    return Err(format!("{text} needs more than 0 seconds"));
                }
                duration = Some(d);
            }
            "--json" => config.json = true,
            _ => return Err(format!("unknown option {text}")),
        }
    }
    config.limit = match (requests, duration) {
        (Some(_), Some(_)) => return Err("give --requests or --duration, not both".into()),
        (Some(n), None) => Limit::Requests(n),
        (None, Some(d)) => Limit::Duration(d),
        (None, None) => config.limit,
    };
    if config.threads == 0 {
        config.threads = config.clients.min(DEFAULT_THREADS);
    } else if config.threads > config.clients {
        return Err(format!(
            "--threads ({}) cannot exceed --clients ({})",
            config.threads, config.clients
        ));
    }
    Ok(Some(config))
}

fn parse_tests(text: &str) -> Result<Vec<Test>, String> {
    text.split(',')
        .map(|name| {
            Ok(match name.trim().to_ascii_lowercase().as_str() {
                "set" => Test::Only(Kind::Set),
                "get" => Test::Only(Kind::Get),
                "incr" => Test::Only(Kind::Incr),
                "lpush" => Test::Only(Kind::Lpush),
                "hset" => Test::Only(Kind::Hset),
                "ping" => Test::Only(Kind::Ping),
                "mixed" => Test::Mixed,
                _ => {
                    return Err(format!(
                        "unknown test {name:?}; choose from set, get, incr, lpush, hset, ping, mixed"
                    ))
                }
            })
        })
        .collect()
}

fn parse_ratio(text: &str) -> Result<(u32, u32), String> {
    let bad = || format!("--ratio needs SET:GET, two whole numbers such as 1:10, not {text:?}");
    let (set, get) = text.split_once(':').ok_or_else(bad)?;
    let set: u32 = set.parse().map_err(|_| bad())?;
    let get: u32 = get.parse().map_err(|_| bad())?;
    if set == 0 && get == 0 || set.checked_add(get).is_none() {
        return Err(bad());
    }
    Ok((set, get))
}

/// One request encoded once, with the place its key's digits go.
struct Template {
    wire: Vec<u8>,
    key_at: Option<usize>,
}

fn template(kind: Kind, width: usize, value: &[u8], ttl: Option<u64>) -> Template {
    let digits = "0".repeat(width);
    let key = |prefix: &str| format!("{prefix}{digits}").into_bytes();
    let ttl = ttl.map(|t| t.to_string().into_bytes());
    let args: Vec<Vec<u8>> = match kind {
        Kind::Set => {
            let mut args = vec![b"SET".to_vec(), key("key:"), value.to_vec()];
            if let Some(ttl) = ttl {
                args.extend([b"EX".to_vec(), ttl]);
            }
            args
        }
        Kind::Get => vec![b"GET".to_vec(), key("key:")],
        Kind::Incr => vec![b"INCR".to_vec(), key("counter:")],
        Kind::Lpush => vec![b"LPUSH".to_vec(), key("list:"), value.to_vec()],
        Kind::Hset => vec![b"HSET".to_vec(), key("hash:"), b"field".to_vec(), value.to_vec()],
        Kind::Ping => vec![b"PING".to_vec()],
    };
    let mut wire = Vec::new();
    encode(args.iter().map(Vec::as_slice), &mut wire);
    // The key is the second argument: skip the array header, the command
    // name and the key's length line, then its prefix.
    let key_at = (kind != Kind::Ping).then(|| {
        let mut lines = 0;
        let mut at = 0;
        while lines < 4 {
            at += wire[at..].iter().position(|&b| b == b'\n').unwrap() + 1;
            lines += 1;
        }
        let prefix = args[1].len() - width;
        at + prefix
    });
    Template { wire, key_at }
}

/// Write `n` as exactly `out.len()` zero-padded digits.
fn write_digits(out: &mut [u8], mut n: u64) {
    for byte in out.iter_mut().rev() {
        *byte = b'0' + (n % 10) as u8;
        n /= 10;
    }
}

fn invalid(what: &str) -> io::Error {
    io::Error::new(io::ErrorKind::InvalidData, format!("bad reply from server: {what}"))
}

fn number(text: &[u8]) -> io::Result<i64> {
    let (negative, digits) = match text.split_first() {
        Some((b'-', rest)) => (true, rest),
        _ => (false, text),
    };
    if digits.is_empty() || digits.len() > 18 {
        return Err(invalid("bad length"));
    }
    let mut n: i64 = 0;
    for &d in digits {
        if !d.is_ascii_digit() {
            return Err(invalid("bad length"));
        }
        n = n * 10 + (d - b'0') as i64;
    }
    Ok(if negative { -n } else { n })
}

/// The length of the first complete reply in `buf` and whether it is an
/// error, or `None` if `buf` does not hold all of it yet. Nothing is copied.
pub fn skip_reply(buf: &[u8]) -> io::Result<Option<(usize, bool)>> {
    let is_error = buf.first() == Some(&b'-');
    let mut pos = 0;
    // Values still to read: an array adds its elements.
    let mut pending: u64 = 1;
    while pending > 0 {
        let Some(newline) = buf[pos..].iter().position(|&b| b == b'\n') else {
            return Ok(None);
        };
        let line = buf[pos..pos + newline]
            .strip_suffix(b"\r")
            .ok_or_else(|| invalid("line without CR"))?;
        let (&kind, rest) = line.split_first().ok_or_else(|| invalid("empty line"))?;
        pos += newline + 1;
        pending -= 1;
        match kind {
            b'+' | b'-' | b':' => {}
            b'$' => {
                let len = number(rest)?;
                if len >= 0 {
                    let end = pos + len as usize;
                    if buf.len() < end + 2 {
                        return Ok(None);
                    }
                    if &buf[end..end + 2] != b"\r\n" {
                        return Err(invalid("bulk string not followed by CRLF"));
                    }
                    pos = end + 2;
                }
            }
            b'*' => pending += number(rest)?.max(0) as u64,
            _ => return Err(invalid("unknown type byte")),
        }
    }
    Ok(Some((pos, is_error)))
}

/// One connection and its reused buffers.
struct Conn {
    stream: TcpStream,
    input: Vec<u8>,
    start: usize,
    end: usize,
    wire: Vec<u8>,
    kinds: Vec<Kind>,
    /// Replies to the batch in flight read so far.
    received: usize,
    rng: u64,
    sent_at: Instant,
}

impl Conn {
    fn next_random(&mut self) -> u64 {
        // xorshift64*
        self.rng ^= self.rng >> 12;
        self.rng ^= self.rng << 25;
        self.rng ^= self.rng >> 27;
        self.rng.wrapping_mul(0x2545_f491_4f6c_dd1d)
    }

    /// A random number below `n`.
    fn below(&mut self, n: u64) -> u64 {
        ((self.next_random() as u128 * n as u128) >> 64) as u64
    }

    fn all_received(&self) -> bool {
        self.received == self.kinds.len()
    }

    /// Account for every complete reply buffered, timing each as of `stamp`.
    fn take_replies(&mut self, stats: &mut Stats, stamp: Instant) -> io::Result<()> {
        while !self.all_received() {
            let Some((len, error)) = skip_reply(&self.input[self.start..self.end])? else {
                break;
            };
            let kind = self.kinds[self.received] as usize;
            let nanos = stamp.saturating_duration_since(self.sent_at).as_nanos();
            stats.latency[kind].record(nanos as u64);
            stats.errors[kind] += u64::from(error);
            self.start += len;
            self.received += 1;
        }
        if self.start == self.end {
            self.start = 0;
            self.end = 0;
        }
        Ok(())
    }

    /// Read more bytes after the buffered ones, keeping a partial reply at
    /// the front and growing the buffer if one fills it.
    fn fill(&mut self) -> io::Result<()> {
        if self.start > 0 {
            self.input.copy_within(self.start..self.end, 0);
            self.end -= self.start;
            self.start = 0;
        }
        if self.end == self.input.len() {
            let len = self.input.len() * 2;
            self.input.resize(len, 0);
        }
        let n = self.stream.read(&mut self.input[self.end..])?;
        if n == 0 {
            return Err(io::Error::new(
                io::ErrorKind::UnexpectedEof,
                "server closed the connection",
            ));
        }
        self.end += n;
        Ok(())
    }

    /// Write a batch too large to trust to the socket buffers. A blocking
    /// write could wait forever for a server that is itself waiting for us
    /// to read its replies, so take in replies whenever the socket is full.
    fn write_while_reading(&mut self, stats: &mut Stats) -> io::Result<()> {
        self.stream.set_nonblocking(true)?;
        let mut written = 0;
        let result = loop {
            if written == self.wire.len() {
                break Ok(());
            }
            match self.stream.write(&self.wire[written..]) {
                Ok(0) => break Err(io::ErrorKind::WriteZero.into()),
                Ok(n) => {
                    written += n;
                    continue;
                }
                Err(e) if e.kind() == io::ErrorKind::WouldBlock => {}
                Err(e) if e.kind() == io::ErrorKind::Interrupted => continue,
                Err(e) => break Err(e),
            }
            match self.fill() {
                Ok(()) => {
                    if let Err(e) = self.take_replies(stats, Instant::now()) {
                        break Err(e);
                    }
                }
                Err(e) if e.kind() == io::ErrorKind::WouldBlock => std::thread::yield_now(),
                Err(e) if e.kind() == io::ErrorKind::Interrupted => {}
                Err(e) => break Err(e),
            }
        };
        self.stream.set_nonblocking(false)?;
        result
    }
}

/// Batches up to this size are written with one blocking call: socket
/// buffers hold them, so the server always reads them in full.
const SMALL_BATCH: usize = 64 * 1024;

#[derive(Clone, Copy)]
enum Pick {
    Only(Kind),
    Ratio(u32, u32),
}

/// What one test sends.
struct Phase<'a> {
    templates: &'a [Template],
    pick: Pick,
    /// Keys 0, 1, 2, ... in order instead of at random (for preloading).
    sequential: bool,
    keys: u64,
    width: usize,
    pipeline: u64,
    limit: Limit,
    issued: AtomicU64,
}

impl Phase<'_> {
    /// Claim the next batch: its first request number and size.
    fn claim(&self, now: Instant, deadline: Option<Instant>) -> Option<(u64, u64)> {
        match self.limit {
            Limit::Requests(total) => {
                let first = self.issued.fetch_add(self.pipeline, Ordering::Relaxed);
                (first < total).then(|| (first, self.pipeline.min(total - first)))
            }
            Limit::Duration(_) => {
                if deadline.is_some_and(|d| now >= d) {
                    return None;
                }
                Some((self.issued.fetch_add(self.pipeline, Ordering::Relaxed), self.pipeline))
            }
        }
    }

    fn send(&self, conn: &mut Conn, first: u64, count: u64, stats: &mut Stats) -> io::Result<()> {
        conn.wire.clear();
        conn.kinds.clear();
        conn.received = 0;
        for i in 0..count {
            let kind = match self.pick {
                Pick::Only(kind) => kind,
                Pick::Ratio(set, get) => {
                    if conn.below((set + get) as u64) < set as u64 {
                        Kind::Set
                    } else {
                        Kind::Get
                    }
                }
            };
            let template = &self.templates[kind as usize];
            let at = conn.wire.len();
            conn.wire.extend_from_slice(&template.wire);
            if let Some(key_at) = template.key_at {
                let key = if self.sequential {
                    first + i
                } else {
                    conn.below(self.keys)
                };
                let digits = at + key_at;
                write_digits(&mut conn.wire[digits..digits + self.width], key);
            }
            conn.kinds.push(kind);
        }
        conn.sent_at = Instant::now();
        if conn.wire.len() <= SMALL_BATCH {
            conn.stream.write_all(&conn.wire)
        } else {
            conn.write_while_reading(stats)
        }
    }
}

/// Read the rest of the replies to the batch in flight on `conn`, timing
/// each by the read that completed it.
fn receive(conn: &mut Conn, stats: &mut Stats) -> io::Result<()> {
    conn.take_replies(stats, Instant::now())?;
    while !conn.all_received() {
        conn.fill()?;
        conn.take_replies(stats, Instant::now())?;
    }
    Ok(())
}

struct Stats {
    latency: Vec<Histogram>,
    errors: [u64; KINDS.len()],
}

impl Default for Stats {
    fn default() -> Self {
        Stats {
            latency: vec![Histogram::default(); KINDS.len()],
            errors: [0; KINDS.len()],
        }
    }
}

impl Stats {
    fn merge(&mut self, other: &Stats) {
        for (a, b) in self.latency.iter_mut().zip(&other.latency) {
            a.merge(b);
        }
        for (a, b) in self.errors.iter_mut().zip(other.errors) {
            *a += b;
        }
    }
}

/// Drive `conns` until the phase runs out of work; returns when it finished.
fn worker(conns: &mut [Conn], phase: &Phase, start: Instant) -> io::Result<(Stats, Instant)> {
    let mut stats = Stats::default();
    let deadline = match phase.limit {
        Limit::Duration(d) => Some(start + d),
        Limit::Requests(_) => None,
    };
    let mut busy = vec![false; conns.len()];
    for (conn, busy) in conns.iter_mut().zip(busy.iter_mut()) {
        if let Some((first, count)) = phase.claim(start, deadline) {
            phase.send(conn, first, count, &mut stats)?;
            *busy = true;
        }
    }
    loop {
        let mut any = false;
        for (conn, busy) in conns.iter_mut().zip(busy.iter_mut()) {
            if !*busy {
                continue;
            }
            any = true;
            receive(conn, &mut stats)?;
            *busy = false;
            if let Some((first, count)) = phase.claim(Instant::now(), deadline) {
                phase.send(conn, first, count, &mut stats)?;
                *busy = true;
            }
        }
        if !any {
            return Ok((stats, Instant::now()));
        }
    }
}

/// Run one phase over every connection; returns the merged stats and the
/// wall time from the common start to the last thread finishing.
fn run_phase(conns: &mut [Conn], threads: usize, phase: &Phase) -> io::Result<(Stats, Duration)> {
    let barrier = Barrier::new(threads + 1);
    let clients = conns.len();
    std::thread::scope(|scope| {
        let mut rest = conns;
        let mut handles = Vec::with_capacity(threads);
        for t in 0..threads {
            let n = clients / threads + usize::from(t < clients % threads);
            let (group, tail) = rest.split_at_mut(n);
            rest = tail;
            let barrier = &barrier;
            handles.push(scope.spawn(move || {
                barrier.wait();
                worker(group, phase, Instant::now())
            }));
        }
        barrier.wait();
        let start = Instant::now();
        let mut stats = Stats::default();
        let mut end = start;
        let mut failure = None;
        for handle in handles {
            match handle.join().expect("bench thread panicked") {
                Ok((s, finished)) => {
                    stats.merge(&s);
                    end = end.max(finished);
                }
                Err(error) => failure = Some(error),
            }
        }
        match failure {
            Some(error) => Err(error),
            None => Ok((stats, end.duration_since(start))),
        }
    })
}

fn digits_for(keys: u64) -> usize {
    (keys - 1).max(1).ilog10() as usize + 1
}

pub fn run(target: &Target, config: &Config) -> i32 {
    let mut conns = Vec::with_capacity(config.clients);
    for i in 0..config.clients {
        match target.connect_stream() {
            Ok(stream) => conns.push(Conn {
                stream,
                input: vec![0; 64 * 1024],
                start: 0,
                end: 0,
                wire: Vec::new(),
                kinds: Vec::with_capacity(config.pipeline),
                received: 0,
                rng: 0x9e37_79b9_7f4a_7c15 ^ (i as u64 + 1).wrapping_mul(0xbf58_476d_1ce4_e5b9),
                sent_at: Instant::now(),
            }),
            Err(error) => {
                eprintln!("{}", target.connect_error(&error));
                return error.exit_code();
            }
        }
    }
    let width = digits_for(config.keys);
    let value = vec![b'x'; config.data_size];
    let templates: Vec<Template> = KINDS
        .iter()
        .map(|&kind| template(kind, width, &value, config.ttl))
        .collect();
    let phase = |pick, sequential, limit| Phase {
        templates: &templates,
        pick,
        sequential,
        keys: config.keys,
        width,
        pipeline: config.pipeline as u64,
        limit,
        issued: AtomicU64::new(0),
    };
    let lost = |error: io::Error| {
        eprintln!("cachyon-cli: bench: connection lost: {error}");
        2
    };

    if config.preload {
        let preload = phase(Pick::Only(Kind::Set), true, Limit::Requests(config.keys));
        match run_phase(&mut conns, config.threads, &preload) {
            Ok((stats, elapsed)) => {
                if stats.errors[Kind::Set as usize] > 0 {
                    eprintln!("cachyon-cli: bench: the server refused some preload SETs");
                    return 1;
                }
                if !config.json {
                    println!("Preloaded {} keys in {:.2} s\n", config.keys, elapsed.as_secs_f64());
                }
            }
            Err(error) => return lost(error),
        }
    }

    let mut reports = Vec::new();
    let mut errors = 0;
    for &test in &config.tests {
        let pick = match test {
            Test::Only(kind) => Pick::Only(kind),
            Test::Mixed => Pick::Ratio(config.ratio.0, config.ratio.1),
        };
        let (stats, elapsed) = match run_phase(&mut conns, config.threads, &phase(pick, false, config.limit)) {
            Ok(result) => result,
            Err(error) => return lost(error),
        };
        errors += stats.errors.iter().sum::<u64>();
        let report = Report::new(test, config, &stats, elapsed);
        if !config.json {
            print!("{}", report.text());
        }
        reports.push(report);
    }
    if config.json {
        let tests: Vec<String> = reports.iter().map(Report::json).collect();
        println!("{{\"tests\":[{}]}}", tests.join(","));
    }
    i32::from(errors > 0)
}

struct Row {
    name: &'static str,
    requests: u64,
    ops: f64,
    min: f64,
    avg: f64,
    p50: f64,
    p99: f64,
    p999: f64,
    max: f64,
    errors: u64,
}

impl Row {
    fn new(name: &'static str, h: &Histogram, errors: u64, seconds: f64) -> Row {
        let ms = |nanos: u64| nanos as f64 / 1e6;
        Row {
            name,
            requests: h.count(),
            ops: if seconds > 0.0 { h.count() as f64 / seconds } else { 0.0 },
            min: ms(h.min()),
            avg: h.mean() / 1e6,
            p50: ms(h.percentile(0.50)),
            p99: ms(h.percentile(0.99)),
            p999: ms(h.percentile(0.999)),
            max: ms(h.max()),
            errors,
        }
    }

    fn json(&self) -> String {
        format!(
            "{{\"command\":\"{}\",\"requests\":{},\"ops_per_sec\":{:.1},\"min_ms\":{:.4},\
             \"avg_ms\":{:.4},\"p50_ms\":{:.4},\"p99_ms\":{:.4},\"p999_ms\":{:.4},\"max_ms\":{:.4},\"errors\":{}}}",
            self.name, self.requests, self.ops, self.min, self.avg, self.p50, self.p99, self.p999, self.max, self.errors
        )
    }
}

struct Report {
    test: Test,
    ratio: (u32, u32),
    seconds: f64,
    clients: usize,
    threads: usize,
    pipeline: usize,
    data_size: usize,
    keys: u64,
    rows: Vec<Row>,
    overall: Row,
}

impl Report {
    fn new(test: Test, config: &Config, stats: &Stats, elapsed: Duration) -> Report {
        let seconds = elapsed.as_secs_f64();
        let mut all = Histogram::default();
        let mut rows = Vec::new();
        for kind in KINDS {
            let h = &stats.latency[kind as usize];
            all.merge(h);
            if h.count() > 0 {
                rows.push(Row::new(kind.name(), h, stats.errors[kind as usize], seconds));
            }
        }
        let overall = Row::new("ALL", &all, stats.errors.iter().sum(), seconds);
        Report {
            test,
            ratio: config.ratio,
            seconds,
            clients: config.clients,
            threads: config.threads,
            pipeline: config.pipeline,
            data_size: config.data_size,
            keys: config.keys,
            rows,
            overall,
        }
    }

    fn text(&self) -> String {
        let mut title = self.test.name();
        if self.test == Test::Mixed {
            title += &format!(" (SET:GET {}:{})", self.ratio.0, self.ratio.1);
        }
        let mut out = format!(
            "== {title} ==\n{} requests in {:.2} s: {} client{} on {} thread{}, pipeline {}, \
             {}-byte values, {} keys\n",
            self.overall.requests,
            self.seconds,
            self.clients,
            if self.clients == 1 { "" } else { "s" },
            self.threads,
            if self.threads == 1 { "" } else { "s" },
            self.pipeline,
            self.data_size,
            self.keys,
        );
        out += &format!(
            "{:<8}{:>12}{:>10}{:>10}{:>10}{:>10}{:>10}{:>9}\n",
            "", "ops/s", "avg ms", "p50 ms", "p99 ms", "p99.9 ms", "max ms", "errors"
        );
        let line = |row: &Row| {
            format!(
                "{:<8}{:>12}{:>10.3}{:>10.3}{:>10.3}{:>10.3}{:>10.3}{:>9}\n",
                row.name,
                thousands(row.ops.round() as u64),
                row.avg,
                row.p50,
                row.p99,
                row.p999,
                row.max,
                row.errors
            )
        };
        for row in &self.rows {
            out += &line(row);
        }
        if self.rows.len() > 1 {
            out += &line(&self.overall);
        }
        out.push('\n');
        out
    }

    fn json(&self) -> String {
        let rows: Vec<String> = self.rows.iter().map(Row::json).collect();
        format!(
            "{{\"test\":\"{}\",\"seconds\":{:.4},\"clients\":{},\"threads\":{},\"pipeline\":{},\
             \"data_size\":{},\"keys\":{},\"commands\":[{}],\"overall\":{}}}",
            self.test.name(),
            self.seconds,
            self.clients,
            self.threads,
            self.pipeline,
            self.data_size,
            self.keys,
            rows.join(","),
            self.overall.json()
        )
    }
}

fn thousands(n: u64) -> String {
    let digits = n.to_string();
    let mut out = String::new();
    for (i, c) in digits.chars().enumerate() {
        if i > 0 && (digits.len() - i).is_multiple_of(3) {
            out.push(',');
        }
        out.push(c);
    }
    out
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn templates_put_the_key_where_the_digits_go() {
        let t = template(Kind::Set, 4, b"vv", Some(60));
        assert_eq!(t.wire, b"*5\r\n$3\r\nSET\r\n$8\r\nkey:0000\r\n$2\r\nvv\r\n$2\r\nEX\r\n$2\r\n60\r\n");
        let mut wire = t.wire.clone();
        let at = t.key_at.unwrap();
        write_digits(&mut wire[at..at + 4], 42);
        assert!(wire.windows(8).any(|w| w == b"key:0042"));
        let t = template(Kind::Hset, 2, b"v", None);
        assert_eq!(&t.wire[t.key_at.unwrap() - 5..t.key_at.unwrap() + 2], b"hash:00");
        assert_eq!(template(Kind::Ping, 2, b"v", None).key_at, None);
    }

    #[test]
    fn key_widths() {
        assert_eq!(digits_for(1), 1);
        assert_eq!(digits_for(10), 1);
        assert_eq!(digits_for(11), 2);
        assert_eq!(digits_for(100_000), 5);
        assert_eq!(digits_for(100_001), 6);
    }

    #[test]
    fn skips_every_reply_type_split_at_every_byte() {
        let replies: [&[u8]; 8] = [
            b"+OK\r\n",
            b"-ERR wrong\r\n",
            b":12345\r\n",
            b"$5\r\nhe\r\no\r\n",
            b"$-1\r\n",
            b"*-1\r\n",
            b"*0\r\n",
            b"*3\r\n$1\r\na\r\n*2\r\n:1\r\n+x\r\n$-1\r\n",
        ];
        for reply in replies {
            for cut in 0..reply.len() {
                assert_eq!(skip_reply(&reply[..cut]).unwrap(), None, "{reply:?} cut at {cut}");
            }
            let mut two = reply.to_vec();
            two.extend_from_slice(b"+NEXT\r\n");
            assert_eq!(
                skip_reply(&two).unwrap(),
                Some((reply.len(), reply[0] == b'-')),
                "{reply:?}"
            );
        }
        assert!(skip_reply(b"?\r\n").is_err());
        assert!(skip_reply(b"$2\r\nabcd").is_err());
        assert!(skip_reply(b":1\n").is_err());
    }

    #[test]
    fn options() {
        let mut target = Target::default();
        let args = |list: &[&str]| list.iter().map(|a| a.as_bytes().to_vec()).collect::<Vec<_>>();
        let config = parse(
            args(&["-p", "7000", "-t", "set,GET,mixed", "--ratio", "3:1", "-c", "8", "-T", "2", "--duration", "1.5"]),
            &mut target,
            false,
        )
        .unwrap()
        .unwrap();
        assert_eq!(target.port, 7000);
        assert_eq!(config.tests, vec![Test::Only(Kind::Set), Test::Only(Kind::Get), Test::Mixed]);
        assert_eq!(config.ratio, (3, 1));
        assert_eq!(config.limit, Limit::Duration(Duration::from_millis(1500)));
        let fails = |list: &[&str]| parse(args(list), &mut Target::default(), false).is_err();
        assert!(fails(&["-t", "nope"]));
        assert!(fails(&["--ratio", "0:0"]));
        assert!(fails(&["--ratio", "1"]));
        assert!(fails(&["-c", "2", "-T", "3"]));
        assert!(fails(&["-n", "5", "--duration", "1"]));
        assert!(fails(&["-P", "0"]));
        assert!(fails(&["--bogus"]));
    }

    #[test]
    fn thousands_separators() {
        assert_eq!(thousands(0), "0");
        assert_eq!(thousands(999), "999");
        assert_eq!(thousands(1000), "1,000");
        assert_eq!(thousands(1234567), "1,234,567");
    }
}
