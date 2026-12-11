//! Compatibility suite: Cachyon must reply exactly as real Redis does.
//!
//! Every script under `tests/compat/` is run, command by command, against a
//! reference Redis and against a Cachyon server started in-process. Both start
//! empty. The raw RESP replies are compared; every difference is printed with
//! its file, line, command and both replies.
//!
//! Differences that are known and accepted for now (a feature not built yet, or
//! a deliberate divergence) are listed, with the reason, in
//! `tests/compat/known_mismatches.list`. The test fails on any difference not
//! listed there, and also on a listed one that no longer differs, so the list
//! stays exact: a change that makes a line match deletes its entry.
//!
//! # Running
//!
//! ```text
//! docker run --rm -d --name cachyon-ref-compat -p 6406:6379 redis:8.12.2
//! CACHYON_COMPAT_REDIS=127.0.0.1:6406 cargo test --test compat -- --nocapture
//! docker stop cachyon-ref-compat
//! ```
//!
//! The reference is Redis 8.12.2 as built in the official Debian image
//! (`redis:8.12.2`, glibc). The tag is exact on purpose: `redis:8` and
//! `redis:8-alpine` move with every release. The Debian build is the reference
//! because glibc is what most deployments run. The Alpine image
//! (`redis:8.12.2-alpine`, musl) is the same Redis version, and every script
//! line gets the same reply from both (checked on linux/arm64 with
//! `CACHYON_COMPAT_TARGET`), so no line needs an annotation for the libc. The
//! two builds do differ outside the scripts, in sorted-set scores written as
//! hexadecimal floats: musl turns one that overflows a double into `inf` and
//! many that underflow into `0`, where glibc rejects them with `ERR value is
//! not a valid float`, and musl can round a subnormal one the wrong way
//! (`0xFcA8acdAfp-1079`). Do not add such scores to a script without checking
//! it against both images.
//!
//! * `CACHYON_COMPAT_REDIS` is the address of the reference Redis. When it is
//!   not set, the suite prints a notice and passes without comparing anything,
//!   so a plain `cargo test` needs no Redis. When it is set but Redis cannot be
//!   reached, the suite fails.
//! * `CACHYON_COMPAT_ONLY=strings,hashes` (optional) runs only those scripts.
//! * `CACHYON_COMPAT_TARGET=host:port` (optional) compares Redis with the server
//!   at that address instead of an in-process Cachyon. Pointing it at a second
//!   Redis is how the scripts themselves are checked: that run must show no
//!   mismatch, otherwise a script depends on ordering, timing or chance.
//!
//! The reference Redis (and the target, if one is given) is sent `FLUSHALL`
//! before each script: never point these variables at a server whose data
//! matters.
//!
//! # Script syntax
//!
//! One command per line. Blank lines and lines whose first non-blank character
//! is `#` are ignored (there are no trailing comments, `#` may appear in
//! values).
//!
//! Arguments are separated by spaces or tabs. An argument is either
//!
//! * a bare word: any run of non-blank bytes without a `"`, taken literally, or
//! * a quoted string `"..."`, which may be empty, may contain spaces, and
//!   understands the escapes `\\`, `\"`, `\n`, `\r`, `\t`, `\0` and `\xHH` (one
//!   byte given as two hex digits, for binary data).
//!
//! A line may start with one annotation saying how the two replies are
//! compared. Without one they must be identical byte for byte.
//!
//! | annotation   | comparison                                                   |
//! |--------------|--------------------------------------------------------------|
//! | `@unordered` | arrays are compared as multisets, at every nesting level     |
//! |              | (SMEMBERS, KEYS, HKEYS, SCAN)                                |
//! | `@pairs`     | a flat array is read as pairs and compared as a multiset of  |
//! |              | pairs (HGETALL)                                              |
//! | `@within=N`  | two non-negative integer replies may differ by up to N       |
//! |              | (TTL, PTTL); negative ones (-1, -2) must still be identical  |
//! | `@type`      | only the reply type must agree: status, error, integer,      |
//! |              | bulk, null, array or null array (INFO, CLIENT ID)            |
//! | `@skip`      | the command runs on both servers, the replies are not        |
//! |              | compared (SPOP, SRANDMEMBER)                                 |
//!
//! When a reply does not have the shape an annotation needs (say `@pairs` on an
//! error), the replies must be identical. A server that closes the connection
//! or does not answer within a few seconds never matches one that replies,
//! whatever the annotation.
//!
//! One directive is not a command: `@sleep MS` waits that many milliseconds,
//! for scripts that let keys expire.
//!
//! To send a command whose name starts with `@`, quote it.

use cachyon::engine::Engine;
use cachyon::server;
use cachyon::store::Store;
use std::collections::BTreeMap;
use std::fmt::Write as _;
use std::io::Write as _;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::Duration;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream};

const REDIS_ENV: &str = "CACHYON_COMPAT_REDIS";
const ONLY_ENV: &str = "CACHYON_COMPAT_ONLY";
const TARGET_ENV: &str = "CACHYON_COMPAT_TARGET";
/// Accepted differences, in `tests/compat/`. Not a `.txt`, so not a script.
const KNOWN_FILE: &str = "known_mismatches.list";
/// How long one server may take to answer one command.
const REPLY_TIMEOUT: Duration = Duration::from_secs(5);

// ---------------------------------------------------------------------------
// Scripts
// ---------------------------------------------------------------------------

/// How the two replies to one command are compared.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Mode {
    Exact,
    Unordered,
    Pairs,
    Within(i64),
    Type,
    Skip,
}

#[derive(Debug, PartialEq, Eq)]
enum Step {
    Command { mode: Mode, args: Vec<Vec<u8>> },
    Sleep(u64),
}

#[derive(Debug, PartialEq, Eq)]
struct Line {
    number: usize,
    text: String,
    step: Step,
}

/// Split one script line into arguments (see the module documentation).
fn tokenize(line: &str) -> Result<Vec<Vec<u8>>, String> {
    let bytes = line.as_bytes();
    let blank = |b: u8| b == b' ' || b == b'\t';
    let mut args = Vec::new();
    let mut at = 0;
    while at < bytes.len() {
        if blank(bytes[at]) {
            at += 1;
            continue;
        }
        let mut arg = Vec::new();
        if bytes[at] != b'"' {
            while at < bytes.len() && !blank(bytes[at]) {
                if bytes[at] == b'"' {
                    return Err("a quote inside a bare word; quote the whole argument".into());
                }
                arg.push(bytes[at]);
                at += 1;
            }
            args.push(arg);
            continue;
        }
        at += 1;
        loop {
            let Some(&byte) = bytes.get(at) else {
                return Err("unterminated quoted string".into());
            };
            at += 1;
            match byte {
                b'"' => break,
                b'\\' => {
                    let Some(&escape) = bytes.get(at) else {
                        return Err("unterminated quoted string".into());
                    };
                    at += 1;
                    match escape {
                        b'\\' | b'"' => arg.push(escape),
                        b'n' => arg.push(b'\n'),
                        b'r' => arg.push(b'\r'),
                        b't' => arg.push(b'\t'),
                        b'0' => arg.push(0),
                        b'x' => {
                            let hex = line.get(at..at + 2).unwrap_or("");
                            let value = u8::from_str_radix(hex, 16)
                                .ok()
                                .filter(|_| hex.bytes().all(|b| b.is_ascii_hexdigit()))
                                .ok_or("\\x needs two hex digits")?;
                            arg.push(value);
                            at += 2;
                        }
                        other => return Err(format!("unknown escape \\{}", other as char)),
                    }
                }
                other => arg.push(other),
            }
        }
        if bytes.get(at).is_some_and(|&b| !blank(b)) {
            return Err("a closing quote must be followed by a space".into());
        }
        args.push(arg);
    }
    Ok(args)
}

/// Parse a whole script. Errors name the line.
fn parse_script(source: &str) -> Result<Vec<Line>, String> {
    let mut lines = Vec::new();
    for (index, raw) in source.lines().enumerate() {
        let number = index + 1;
        let text = raw.trim();
        if text.is_empty() || text.starts_with('#') {
            continue;
        }
        let step = parse_step(text).map_err(|error| format!("line {number}: {error}"))?;
        lines.push(Line {
            number,
            text: text.to_owned(),
            step,
        });
    }
    Ok(lines)
}

fn parse_step(text: &str) -> Result<Step, String> {
    let (mode, rest) = match text.strip_prefix('@') {
        None => (Mode::Exact, text),
        Some(after) => {
            let (word, rest) = after
                .split_once([' ', '\t'])
                .map_or((after, ""), |(word, rest)| (word, rest));
            if word == "sleep" {
                let millis = rest
                    .trim()
                    .parse()
                    .map_err(|_| "@sleep needs milliseconds")?;
                return Ok(Step::Sleep(millis));
            }
            let mode = match word {
                "unordered" => Mode::Unordered,
                "pairs" => Mode::Pairs,
                "type" => Mode::Type,
                "skip" => Mode::Skip,
                other => match other.strip_prefix("within=").map(str::parse::<i64>) {
                    Some(Ok(slack)) if slack >= 0 => Mode::Within(slack),
                    _ => return Err(format!("unknown annotation @{other}")),
                },
            };
            (mode, rest)
        }
    };
    let args = tokenize(rest)?;
    if args.is_empty() {
        return Err("no command".into());
    }
    Ok(Step::Command { mode, args })
}

// ---------------------------------------------------------------------------
// Replies
// ---------------------------------------------------------------------------

/// One parsed RESP2 reply. Integers keep their text, so that `:07` and `:7`
/// never look alike.
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord)]
enum Reply {
    Simple(Vec<u8>),
    Error(Vec<u8>),
    Integer(Vec<u8>),
    Bulk(Vec<u8>),
    Null,
    Array(Vec<Reply>),
    NullArray,
}

impl Reply {
    fn kind(&self) -> u8 {
        match self {
            Reply::Simple(_) => 0,
            Reply::Error(_) => 1,
            Reply::Integer(_) => 2,
            Reply::Bulk(_) => 3,
            Reply::Null => 4,
            Reply::Array(_) => 5,
            Reply::NullArray => 6,
        }
    }

    /// The same reply with every array sorted, at every depth.
    fn sorted(&self) -> Reply {
        match self {
            Reply::Array(items) => {
                let mut items: Vec<Reply> = items.iter().map(Reply::sorted).collect();
                items.sort();
                Reply::Array(items)
            }
            other => other.clone(),
        }
    }

    fn non_negative(&self) -> Option<i64> {
        match self {
            Reply::Integer(text) => std::str::from_utf8(text).ok()?.parse().ok(),
            _ => None,
        }
        .filter(|value| *value >= 0)
    }

    fn sorted_pairs(&self) -> Option<Vec<&[Reply]>> {
        match self {
            Reply::Array(items) if items.len() % 2 == 0 => {
                let mut pairs: Vec<&[Reply]> = items.chunks(2).collect();
                pairs.sort();
                Some(pairs)
            }
            _ => None,
        }
    }
}

enum Parsed {
    Done(Reply, usize),
    Incomplete,
    Invalid,
}

/// Parse one reply from the front of `buf`. Deliberately independent of
/// `cachyon::resp`, which is part of what is being tested.
fn parse_reply(buf: &[u8]) -> Parsed {
    let Some(line_end) = buf.windows(2).position(|pair| pair == b"\r\n") else {
        return Parsed::Incomplete;
    };
    let (Some(&marker), body) = (buf.first(), &buf[1.min(line_end)..line_end]) else {
        return Parsed::Incomplete;
    };
    let after_line = line_end + 2;
    let length = || std::str::from_utf8(body).ok()?.parse::<i64>().ok();
    match marker {
        b'+' => Parsed::Done(Reply::Simple(body.to_vec()), after_line),
        b'-' => Parsed::Done(Reply::Error(body.to_vec()), after_line),
        b':' => Parsed::Done(Reply::Integer(body.to_vec()), after_line),
        b'$' => match length() {
            Some(-1) => Parsed::Done(Reply::Null, after_line),
            Some(length) if length >= 0 => {
                let end = after_line + length as usize;
                match buf.get(end..end + 2) {
                    None => Parsed::Incomplete,
                    Some(b"\r\n") => {
                        Parsed::Done(Reply::Bulk(buf[after_line..end].to_vec()), end + 2)
                    }
                    Some(_) => Parsed::Invalid,
                }
            }
            _ => Parsed::Invalid,
        },
        b'*' => match length() {
            Some(-1) => Parsed::Done(Reply::NullArray, after_line),
            Some(length) if length >= 0 => {
                let mut items = Vec::new();
                let mut at = after_line;
                for _ in 0..length {
                    match parse_reply(&buf[at..]) {
                        Parsed::Done(item, used) => {
                            items.push(item);
                            at += used;
                        }
                        other => return other,
                    }
                }
                Parsed::Done(Reply::Array(items), at)
            }
            _ => Parsed::Invalid,
        },
        _ => Parsed::Invalid,
    }
}

/// What a server did in answer to one command.
#[derive(Debug, Clone, PartialEq, Eq)]
enum Outcome {
    Reply {
        raw: Vec<u8>,
        reply: Reply,
    },
    /// Bytes that are not RESP2.
    Garbage(Vec<u8>),
    Closed,
    Timeout,
}

impl Outcome {
    #[cfg(test)]
    fn of(raw: &[u8]) -> Outcome {
        match parse_reply(raw) {
            Parsed::Done(reply, used) if used == raw.len() => Outcome::Reply {
                raw: raw.to_vec(),
                reply,
            },
            _ => panic!("not exactly one reply: {}", escape(raw)),
        }
    }

    fn show(&self) -> String {
        match self {
            Outcome::Reply { raw, .. } => escape(raw),
            Outcome::Garbage(raw) => format!("<not RESP> {}", escape(raw)),
            Outcome::Closed => "<connection closed without a reply>".into(),
            Outcome::Timeout => format!("<no reply within {REPLY_TIMEOUT:?}>"),
        }
    }
}

/// Printable form of raw bytes, long replies shortened.
fn escape(raw: &[u8]) -> String {
    const LIMIT: usize = 600;
    let mut out = String::new();
    for &byte in raw.iter().take(LIMIT) {
        match byte {
            b'\r' => out.push_str("\\r"),
            b'\n' => out.push_str("\\n"),
            b'\t' => out.push_str("\\t"),
            b'\\' => out.push_str("\\\\"),
            0x20..=0x7e => out.push(byte as char),
            other => write!(out, "\\x{other:02x}").unwrap(),
        }
    }
    if raw.len() > LIMIT {
        write!(out, "... ({} bytes in all)", raw.len()).unwrap();
    }
    out
}

/// Do the two outcomes agree under `mode`?
fn matches(mode: Mode, expected: &Outcome, actual: &Outcome) -> bool {
    let (
        Outcome::Reply {
            raw: raw_a,
            reply: a,
        },
        Outcome::Reply {
            raw: raw_b,
            reply: b,
        },
    ) = (expected, actual)
    else {
        return expected == actual;
    };
    let exact = raw_a == raw_b;
    match mode {
        Mode::Exact => exact,
        Mode::Skip => true,
        Mode::Type => a.kind() == b.kind(),
        Mode::Unordered => a.sorted() == b.sorted(),
        Mode::Pairs => match (a.sorted_pairs(), b.sorted_pairs()) {
            (Some(a), Some(b)) => a == b,
            _ => exact,
        },
        Mode::Within(slack) => match (a.non_negative(), b.non_negative()) {
            (Some(a), Some(b)) => a.abs_diff(b) <= slack as u64,
            _ => exact,
        },
    }
}

// ---------------------------------------------------------------------------
// Connections
// ---------------------------------------------------------------------------

/// A client connection that never panics: every failure becomes an [`Outcome`]
/// and the next command reconnects.
struct Conn {
    addr: String,
    stream: Option<TcpStream>,
}

impl Conn {
    fn new(addr: impl Into<String>) -> Conn {
        Conn {
            addr: addr.into(),
            stream: None,
        }
    }

    async fn run(&mut self, args: &[Vec<u8>]) -> Outcome {
        let outcome = tokio::time::timeout(REPLY_TIMEOUT, self.exchange(args))
            .await
            .unwrap_or(Outcome::Timeout);
        if !matches!(outcome, Outcome::Reply { .. }) {
            // Whatever is left on that connection cannot be trusted.
            self.stream = None;
        }
        outcome
    }

    async fn exchange(&mut self, args: &[Vec<u8>]) -> Outcome {
        if self.stream.is_none() {
            match TcpStream::connect(&self.addr).await {
                Ok(stream) => self.stream = Some(stream),
                Err(_) => return Outcome::Closed,
            }
        }
        let stream = self.stream.as_mut().unwrap();
        let mut wire = format!("*{}\r\n", args.len()).into_bytes();
        for arg in args {
            wire.extend_from_slice(format!("${}\r\n", arg.len()).as_bytes());
            wire.extend_from_slice(arg);
            wire.extend_from_slice(b"\r\n");
        }
        if stream.write_all(&wire).await.is_err() {
            return Outcome::Closed;
        }
        let mut buffer = Vec::new();
        loop {
            match parse_reply(&buffer) {
                // One command, one reply: anything after it would desynchronise
                // the following commands, so it counts as garbage.
                Parsed::Done(reply, used) if used == buffer.len() => {
                    return Outcome::Reply { raw: buffer, reply };
                }
                Parsed::Done(..) | Parsed::Invalid => return Outcome::Garbage(buffer),
                Parsed::Incomplete => {}
            }
            match stream.read_buf(&mut buffer).await {
                Ok(0) | Err(_) if buffer.is_empty() => return Outcome::Closed,
                Ok(0) | Err(_) => return Outcome::Garbage(buffer),
                Ok(_) => {}
            }
        }
    }
}

/// Start an empty Cachyon on a random local port.
async fn start_cachyon() -> String {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let engine = Arc::new(Engine::new(Store::new(4)));
    tokio::spawn(server::sweep_expired(Arc::clone(&engine)));
    tokio::spawn(server::serve(listener, engine));
    addr.to_string()
}

// ---------------------------------------------------------------------------
// Running
// ---------------------------------------------------------------------------

#[derive(Debug)]
struct Mismatch {
    line: usize,
    text: String,
    /// Upper-cased command name, for the per-command summary.
    command: String,
    expected: Outcome,
    actual: Outcome,
}

#[derive(Debug, Default)]
struct ScriptResult {
    commands: usize,
    mismatches: Vec<Mismatch>,
}

/// Run a script on both servers. `expected` is the reference.
async fn run_script(lines: &[Line], expected: &mut Conn, actual: &mut Conn) -> ScriptResult {
    let mut result = ScriptResult::default();
    for line in lines {
        match &line.step {
            Step::Sleep(millis) => tokio::time::sleep(Duration::from_millis(*millis)).await,
            Step::Command { mode, args } => {
                result.commands += 1;
                let (want, got) = tokio::join!(expected.run(args), actual.run(args));
                if !matches(*mode, &want, &got) {
                    result.mismatches.push(Mismatch {
                        line: line.number,
                        text: line.text.clone(),
                        command: command_name(&args[0]),
                        expected: want,
                        actual: got,
                    });
                }
            }
        }
    }
    result
}

/// The command name as the per-command summary shows it.
fn command_name(arg: &[u8]) -> String {
    let name = escape(&arg[..arg.len().min(24)]).to_ascii_uppercase();
    format!("{name}{}", if arg.len() > 24 { "..." } else { "" })
}

fn script_dir() -> PathBuf {
    Path::new(env!("CARGO_MANIFEST_DIR")).join("tests/compat")
}

/// Every script, sorted by name, parsed. Panics on a syntax error.
fn load_scripts() -> Vec<(String, Vec<Line>)> {
    let mut paths: Vec<PathBuf> = std::fs::read_dir(script_dir())
        .expect("tests/compat must exist")
        .map(|entry| entry.unwrap().path())
        .filter(|path| path.extension().is_some_and(|ext| ext == "txt"))
        .collect();
    paths.sort();
    paths
        .iter()
        .map(|path| {
            let name = path.file_name().unwrap().to_string_lossy().into_owned();
            let source = std::fs::read_to_string(path).unwrap();
            let lines = parse_script(&source)
                .unwrap_or_else(|error| panic!("tests/compat/{name}: {error}"));
            (name, lines)
        })
        .collect()
}

/// Accepted differences: (script, line number) to the script line's text.
type Known = BTreeMap<(String, usize), String>;

/// Parse the known-differences list: `<script>:<line> <text>` per entry.
fn parse_known(source: &str) -> Result<Known, String> {
    let mut known = Known::new();
    for (index, line) in source.lines().enumerate() {
        let line = line.trim_end();
        if line.trim().is_empty() || line.trim_start().starts_with('#') {
            continue;
        }
        let error = |what: &str| format!("line {}: {what}: {line}", index + 1);
        let (place, text) = line
            .split_once(' ')
            .ok_or_else(|| error("expected `<script>:<line> <text>`"))?;
        let (script, number) = place
            .rsplit_once(':')
            .ok_or_else(|| error("expected `<script>:<line>`"))?;
        let number = number
            .parse::<usize>()
            .map_err(|_| error("bad line number"))?;
        if known
            .insert((script.to_owned(), number), text.to_owned())
            .is_some()
        {
            return Err(error("listed twice"));
        }
    }
    Ok(known)
}

/// The known-differences list, checked against the scripts: every entry must
/// name an existing script line with exactly the text given.
fn load_known(scripts: &[(String, Vec<Line>)]) -> Known {
    let source = std::fs::read_to_string(script_dir().join(KNOWN_FILE))
        .unwrap_or_else(|error| panic!("tests/compat/{KNOWN_FILE}: {error}"));
    let known = parse_known(&source)
        .unwrap_or_else(|error| panic!("tests/compat/{KNOWN_FILE}: {error}"));
    for ((script, number), text) in &known {
        let line = scripts
            .iter()
            .find(|(name, _)| name == script)
            .and_then(|(_, lines)| lines.iter().find(|line| line.number == *number));
        match line {
            Some(line) if line.text.trim() == text.trim() => {}
            Some(line) => panic!(
                "tests/compat/{KNOWN_FILE}: {script}:{number} is now `{}`, not `{text}`; \
                 update the entry",
                line.text
            ),
            None => panic!(
                "tests/compat/{KNOWN_FILE}: {script}:{number} is not a command line \
                 of a script; update the entry"
            ),
        }
    }
    known
}

/// Connect to an external server and empty it. Panics if that fails: without
/// an empty reference there is nothing to compare with.
async fn flushed(addr: &str) -> Conn {
    let mut conn = Conn::new(addr);
    let reply = conn.run(&[b"FLUSHALL".to_vec()]).await;
    assert!(
        matches!(&reply, Outcome::Reply { raw, .. } if raw == b"+OK\r\n"),
        "compat: FLUSHALL on the server at {addr} failed: {}",
        reply.show()
    );
    conn
}

/// Write straight to stderr: the test harness would hide `println!` output of
/// a passing test, and the notice below must be seen.
fn say(text: &str) {
    let _ = writeln!(std::io::stderr(), "{text}");
}

#[tokio::test]
async fn replies_match_redis() {
    let Ok(redis_addr) = std::env::var(REDIS_ENV) else {
        say(&format!(
            "\ncompat: {REDIS_ENV} is not set, so nothing was compared with Redis. \
             See the top of tests/compat.rs for how to run this suite.\n"
        ));
        return;
    };
    let only: Option<Vec<String>> = std::env::var(ONLY_ENV)
        .ok()
        .map(|list| list.split(',').map(|name| name.trim().to_owned()).collect());
    let target = std::env::var(TARGET_ENV).ok();
    let label = if target.is_some() {
        "target:  "
    } else {
        "cachyon:"
    };

    let scripts = load_scripts();
    // Comparing Redis with another server checks the scripts themselves:
    // there every difference counts.
    let known = if target.is_none() {
        load_known(&scripts)
    } else {
        Known::new()
    };
    let mut summary = String::new();
    let mut by_command: BTreeMap<String, usize> = BTreeMap::new();
    let mut unexpected = 0;
    let mut accepted = 0;
    let mut stale = Vec::new();
    let mut ran = 0;
    for (name, lines) in scripts {
        let stem = name.trim_end_matches(".txt");
        if only
            .as_ref()
            .is_some_and(|only| !only.iter().any(|o| o == stem))
        {
            continue;
        }
        ran += 1;
        let mut redis = flushed(&redis_addr).await;
        let mut cachyon = match &target {
            Some(addr) => flushed(addr).await,
            None => Conn::new(start_cachyon().await),
        };

        let result = run_script(&lines, &mut redis, &mut cachyon).await;
        let mut accepted_here = 0;
        for mismatch in &result.mismatches {
            if known.contains_key(&(name.clone(), mismatch.line)) {
                accepted_here += 1;
                continue;
            }
            say(&format!(
                "MISMATCH tests/compat/{name}:{}: {}\n    redis:    {}\n    {label} {}",
                mismatch.line,
                mismatch.text,
                mismatch.expected.show(),
                mismatch.actual.show()
            ));
            *by_command.entry(mismatch.command.clone()).or_default() += 1;
        }
        for ((script, number), text) in known.range((name.clone(), 0)..=(name.clone(), usize::MAX)) {
            if !result.mismatches.iter().any(|m| m.line == *number) {
                stale.push(format!("{script}:{number} {text}"));
            }
        }
        let new_here = result.mismatches.len() - accepted_here;
        unexpected += new_here;
        accepted += accepted_here;
        writeln!(
            summary,
            "  {name:<20} {new_here:>4} new, {accepted_here:>3} known, in {:>4} commands",
            result.commands
        )
        .unwrap();
    }

    say(&format!("\ncompat: mismatches per script\n{summary}"));
    if accepted > 0 {
        say(&format!(
            "compat: {accepted} known differences accepted (tests/compat/{KNOWN_FILE})\n"
        ));
    }
    for entry in &stale {
        say(&format!(
            "STALE tests/compat/{KNOWN_FILE}: `{entry}` now matches Redis; delete the entry"
        ));
    }
    if !by_command.is_empty() {
        let counts: Vec<String> = by_command
            .iter()
            .map(|(command, count)| format!("{command} {count}"))
            .collect();
        say(&format!(
            "compat: mismatches per command\n  {}\n",
            counts.join(", ")
        ));
    }
    assert!(ran > 0, "compat: no script matches {ONLY_ENV}");
    assert!(
        unexpected == 0,
        "{unexpected} replies differ from Redis and are not in tests/compat/{KNOWN_FILE} \
         (details above)\n{summary}"
    );
    assert!(
        stale.is_empty(),
        "{} entries of tests/compat/{KNOWN_FILE} now match Redis; delete them:\n  {}",
        stale.len(),
        stale.join("\n  ")
    );
}

#[test]
fn known_list_parses_and_names_real_script_lines() {
    let scripts = load_scripts();
    let known = load_known(&scripts);
    assert!(!known.is_empty());
    assert!(parse_known("# c\n\nzsets.txt:3 ZADD k 1 a\n").unwrap().len() == 1);
    assert!(parse_known("zsets.txt ZADD").is_err());
    assert!(parse_known("zsets.txt:x ZADD").is_err());
    assert!(parse_known("a.txt:1 X\na.txt:1 X").is_err());
}

// ---------------------------------------------------------------------------
// Tests of the harness itself; none of these needs Redis.
// ---------------------------------------------------------------------------

#[test]
fn every_script_parses() {
    let scripts = load_scripts();
    assert!(!scripts.is_empty(), "no scripts found in tests/compat");
    for (name, lines) in scripts {
        assert!(!lines.is_empty(), "{name} has no commands");
    }
}

fn words(line: &str) -> Vec<Vec<u8>> {
    tokenize(line).unwrap()
}

#[test]
fn tokenizer_handles_quoting() {
    assert_eq!(words("SET  k\tv"), [&b"SET"[..], b"k", b"v"]);
    assert_eq!(words(r#"SET k """#), [&b"SET"[..], b"k", b""]);
    assert_eq!(
        words(r#"SET "a key" "two  words""#)[1..],
        [&b"a key"[..], b"two  words"]
    );
    assert_eq!(
        words(r#"ECHO "q\" b\\ n\n r\r t\t z\0 \xff\x00\x7F""#)[1],
        b"q\" b\\ n\n r\r t\t z\0 \xff\x00\x7f"
    );
    // Bare words are literal: no escapes, and '#' and '@' are ordinary bytes.
    assert_eq!(words(r"ECHO a\n#@"), [&b"ECHO"[..], br"a\n#@"]);
    assert_eq!(words("ECHO héllo")[1], "héllo".as_bytes());
    assert_eq!(words("   "), Vec::<Vec<u8>>::new());
}

#[test]
fn tokenizer_rejects_bad_quoting() {
    for bad in [
        r#"SET k "open"#,
        r#"SET k "open\"#,
        r#"SET k "a"b"#,
        r#"SET k a"b""#,
        r#"SET k "\q""#,
        r#"SET k "\x4""#,
        r#"SET k "\x+4""#,
        r#"SET k "\xé""#,
    ] {
        assert!(tokenize(bad).is_err(), "accepted: {bad}");
    }
}

#[test]
fn script_parser_reads_annotations() {
    let script = "# comment\n\n  SET k v\n@unordered KEYS *\n@pairs HGETALL h\n\
                  @within=2 TTL k\n@type INFO\n@skip SPOP s\n@sleep 30\n\"@odd\" x\n";
    let steps: Vec<(usize, Step)> = parse_script(script)
        .unwrap()
        .into_iter()
        .map(|line| (line.number, line.step))
        .collect();
    let command = |mode, line: &str| Step::Command {
        mode,
        args: words(line),
    };
    assert_eq!(
        steps,
        [
            (3, command(Mode::Exact, "SET k v")),
            (4, command(Mode::Unordered, "KEYS *")),
            (5, command(Mode::Pairs, "HGETALL h")),
            (6, command(Mode::Within(2), "TTL k")),
            (7, command(Mode::Type, "INFO")),
            (8, command(Mode::Skip, "SPOP s")),
            (9, Step::Sleep(30)),
            (10, command(Mode::Exact, "@odd x")),
        ]
    );
    for bad in [
        "@nonsense GET k",
        "@unordered",
        "@within=x TTL k",
        "@within=-1 TTL k",
        "@sleep",
        "@sleep soon",
    ] {
        let error = parse_script(&format!("PING\n{bad}\n")).unwrap_err();
        assert!(error.starts_with("line 2: "), "{bad}: {error}");
    }
}

#[test]
fn reply_parser_reads_resp2() {
    let done = |raw: &[u8]| match parse_reply(raw) {
        Parsed::Done(reply, used) => (reply, used),
        _ => panic!("did not parse: {}", escape(raw)),
    };
    assert_eq!(done(b"+OK\r\n"), (Reply::Simple(b"OK".to_vec()), 5));
    assert_eq!(done(b"-ERR x\r\n+"), (Reply::Error(b"ERR x".to_vec()), 8));
    assert_eq!(done(b":-12\r\n"), (Reply::Integer(b"-12".to_vec()), 6));
    assert_eq!(done(b"$-1\r\n"), (Reply::Null, 5));
    assert_eq!(done(b"*-1\r\n"), (Reply::NullArray, 5));
    assert_eq!(done(b"$0\r\n\r\n"), (Reply::Bulk(Vec::new()), 6));
    assert_eq!(
        done(b"$4\r\na\r\nb\r\n"),
        (Reply::Bulk(b"a\r\nb".to_vec()), 10)
    );
    assert_eq!(
        done(b"*3\r\n:1\r\n*1\r\n$1\r\nx\r\n$-1\r\n"),
        (
            Reply::Array(vec![
                Reply::Integer(b"1".to_vec()),
                Reply::Array(vec![Reply::Bulk(b"x".to_vec())]),
                Reply::Null,
            ]),
            24
        )
    );
    for partial in [
        &b""[..],
        b"+O",
        b"+OK\r",
        b"$3\r\nab",
        b"$3\r\nabc\r",
        b"*2\r\n:1\r\n",
    ] {
        assert!(
            matches!(parse_reply(partial), Parsed::Incomplete),
            "{}",
            escape(partial)
        );
    }
    for invalid in [
        &b"?what\r\n"[..],
        b"$x\r\n",
        b"$3\r\nabcde\r\n",
        b"*-2\r\n",
        b"*1\r\n!\r\n",
    ] {
        assert!(
            matches!(parse_reply(invalid), Parsed::Invalid),
            "{}",
            escape(invalid)
        );
    }
}

#[test]
fn comparison_modes() {
    let same = |mode, a: &[u8], b: &[u8]| matches(mode, &Outcome::of(a), &Outcome::of(b));
    let abc = b"*3\r\n$1\r\na\r\n$1\r\nb\r\n$1\r\nc\r\n";
    let cab = b"*3\r\n$1\r\nc\r\n$1\r\na\r\n$1\r\nb\r\n";
    let abb = b"*3\r\n$1\r\na\r\n$1\r\nb\r\n$1\r\nb\r\n";
    let aab = b"*3\r\n$1\r\na\r\n$1\r\na\r\n$1\r\nb\r\n";

    assert!(same(Mode::Exact, abc, abc));
    assert!(!same(Mode::Exact, abc, cab));
    assert!(!same(Mode::Exact, b"+OK\r\n", b"$2\r\nOK\r\n"));
    assert!(!same(Mode::Exact, b"$-1\r\n", b"*-1\r\n"));

    assert!(same(Mode::Unordered, abc, cab));
    assert!(!same(Mode::Unordered, abb, aab), "multiset, not set");
    assert!(!same(Mode::Unordered, abc, b"*2\r\n$1\r\na\r\n$1\r\nb\r\n"));
    assert!(same(
        Mode::Unordered,
        b"*2\r\n$1\r\n0\r\n*2\r\n$1\r\na\r\n$1\r\nb\r\n",
        b"*2\r\n$1\r\n0\r\n*2\r\n$1\r\nb\r\n$1\r\na\r\n"
    ));
    assert!(!same(Mode::Unordered, b"*0\r\n", b"*-1\r\n"));
    assert!(!same(Mode::Unordered, b"-ERR a\r\n", b"-ERR b\r\n"));

    let f1_a_f2_b = b"*4\r\n$2\r\nf1\r\n$1\r\na\r\n$2\r\nf2\r\n$1\r\nb\r\n";
    let f2_b_f1_a = b"*4\r\n$2\r\nf2\r\n$1\r\nb\r\n$2\r\nf1\r\n$1\r\na\r\n";
    let f1_b_f2_a = b"*4\r\n$2\r\nf1\r\n$1\r\nb\r\n$2\r\nf2\r\n$1\r\na\r\n";
    assert!(same(Mode::Pairs, f1_a_f2_b, f2_b_f1_a));
    assert!(
        !same(Mode::Pairs, f1_a_f2_b, f1_b_f2_a),
        "values must stay with their fields"
    );
    assert!(
        same(Mode::Unordered, f1_a_f2_b, f1_b_f2_a),
        "which is why @pairs exists"
    );
    assert!(
        !same(Mode::Pairs, abc, cab),
        "odd length falls back to exact"
    );
    assert!(same(Mode::Pairs, abc, abc));
    assert!(!same(Mode::Pairs, b"-ERR a\r\n", b"-ERR b\r\n"));

    assert!(same(Mode::Within(2), b":100\r\n", b":98\r\n"));
    assert!(same(Mode::Within(2), b":98\r\n", b":100\r\n"));
    assert!(!same(Mode::Within(2), b":100\r\n", b":97\r\n"));
    assert!(
        !same(Mode::Within(2), b":-1\r\n", b":-2\r\n"),
        "no expiry is not no key"
    );
    assert!(!same(Mode::Within(2), b":0\r\n", b":-1\r\n"));
    assert!(same(Mode::Within(2), b":-2\r\n", b":-2\r\n"));
    assert!(!same(Mode::Within(2), b":1\r\n", b"$1\r\n1\r\n"));

    assert!(same(Mode::Type, b"$3\r\nabc\r\n", b"$1\r\nz\r\n"));
    assert!(same(Mode::Type, b"-ERR a\r\n", b"-WRONGTYPE b\r\n"));
    assert!(!same(
        Mode::Type,
        b"$3\r\nabc\r\n",
        b"-ERR unknown command\r\n"
    ));
    assert!(!same(Mode::Type, b"$-1\r\n", b"$0\r\n\r\n"));
    assert!(!same(Mode::Type, b"*0\r\n", b"*-1\r\n"));

    assert!(same(Mode::Skip, b"$1\r\na\r\n", b"-ERR nope\r\n"));
    let reply = Outcome::of(b"+OK\r\n");
    for mode in [
        Mode::Exact,
        Mode::Skip,
        Mode::Type,
        Mode::Unordered,
        Mode::Pairs,
        Mode::Within(9),
    ] {
        assert!(!matches(mode, &reply, &Outcome::Closed), "{mode:?}");
        assert!(!matches(mode, &Outcome::Timeout, &reply), "{mode:?}");
        assert!(
            !matches(mode, &Outcome::Garbage(b"+OK\r\n".to_vec()), &reply),
            "{mode:?}"
        );
    }
}

#[test]
fn replies_are_printed_escaped() {
    assert_eq!(escape(b"$3\r\na\tb\r\n"), r"$3\r\na\tb\r\n");
    assert_eq!(escape(b"\x00\xff\\ ~"), r"\x00\xff\\ ~");
    assert!(escape(&[b'x'; 5000]).ends_with("... (5000 bytes in all)"));
}

/// The whole pipeline without Redis: two Cachyon servers stand in for the two
/// sides, first in the same state, then deliberately not.
#[tokio::test]
async fn harness_finds_differences_between_two_servers() {
    let script = parse_script(
        "SET k \"a b\"\nGET k\nINCR n\nSET t v EX 100\n@within=1 TTL t\n\
         @sleep 5\nGET missing\nNOSUCHCOMMAND x\nDBSIZE\nEXISTS k seeded\n@skip GET seeded\n",
    )
    .unwrap();

    let mut left = Conn::new(start_cachyon().await);
    let mut right = Conn::new(start_cachyon().await);
    let result = run_script(&script, &mut left, &mut right).await;
    assert_eq!(result.commands, 10);
    assert!(result.mismatches.is_empty(), "{:?}", result.mismatches);

    let mut left = Conn::new(start_cachyon().await);
    let mut right = Conn::new(start_cachyon().await);
    let seed = words("SET seeded 1");
    assert_eq!(right.run(&seed).await, Outcome::of(b"+OK\r\n"));
    let result = run_script(&script, &mut left, &mut right).await;
    let found: Vec<(usize, &str, String, String)> = result
        .mismatches
        .iter()
        .map(|m| {
            (
                m.line,
                m.command.as_str(),
                m.expected.show(),
                m.actual.show(),
            )
        })
        .collect();
    assert_eq!(
        found,
        [
            (9, "DBSIZE", r":3\r\n".to_owned(), r":4\r\n".to_owned()),
            (10, "EXISTS", r":1\r\n".to_owned(), r":2\r\n".to_owned()),
        ]
    );
}

/// A server that hangs up, sends nonsense or says nothing is reported, and the
/// commands after it still run.
#[tokio::test]
async fn harness_survives_a_misbehaving_server() {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap().to_string();
    tokio::spawn(async move {
        // First connection: hang up. Second: not RESP.
        for answer in [&b""[..], b"hello\r\n"] {
            let (mut socket, _) = listener.accept().await.unwrap();
            let mut request = [0u8; 64];
            let _ = socket.read(&mut request).await;
            let _ = socket.write_all(answer).await;
        }
    });
    let mut bad = Conn::new(addr);
    let ping = words("PING");
    assert_eq!(bad.run(&ping).await, Outcome::Closed);
    assert_eq!(
        bad.run(&ping).await,
        Outcome::Garbage(b"hello\r\n".to_vec())
    );
    // Nothing listens any more.
    assert_eq!(bad.run(&ping).await, Outcome::Closed);
}
