//! Compatibility suite: Cachyon must reply exactly as real Redis does.
//!
//! Every script under `tests/compat/` is run, command by command, against a
//! reference Redis and against a Cachyon server started in-process. Both start
//! empty. The raw RESP replies are compared; every difference is printed with
//! its file, line, command and both replies.
//!
//! Every script is run twice: once as it is, over RESP2, and once with every
//! connection it opens saying `HELLO 3` first, over RESP3, where many replies
//! have another shape (maps, sets, doubles, nulls, pushes). The two runs are
//! reported apart. A script that sends `HELLO` or `RESET` itself changes the
//! protocol of that connection from there on, on both servers alike.
//!
//! Differences that are known and accepted for now (a feature not built yet, or
//! a deliberate divergence) are listed, with the reason, in
//! `tests/compat/known_mismatches.list`. An entry accepts its line in both
//! runs. The test fails on any difference not listed there, and also on a
//! listed line that no longer differs in either run, so the list stays exact:
//! a change that makes a line match deletes its entry.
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
//! * `CACHYON_COMPAT_RESP=2` or `=3` (optional) makes only that run.
//! * `CACHYON_COMPAT_TARGET=host:port` (optional) compares Redis with the server
//!   at that address instead of an in-process Cachyon. Pointing it at a second
//!   Redis is how the scripts themselves are checked: that run must show no
//!   mismatch, otherwise a script depends on ordering, timing or chance.
//!
//! The reference Redis (and the target, if one is given) is sent `FLUSHALL`,
//! `SCRIPT FLUSH` and `FUNCTION FLUSH` before each script: never point these
//! variables at a server whose data, scripts or functions matter.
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
//! | `@unordered` | arrays, sets, maps and pushes are compared as multisets (a   |
//! |              | map as one of entries), at every nesting level (SMEMBERS,    |
//! |              | KEYS, HKEYS, SCAN)                                           |
//! | `@pairs`     | a flat array is read as pairs and compared as a multiset of  |
//! |              | pairs, and a map as a multiset of entries (HGETALL)          |
//! | `@within=N`  | two non-negative integer replies may differ by up to N       |
//! |              | (TTL, PTTL); negative ones (-1, -2) must still be identical. |
//! |              | In an array every element is compared so (HTTL)              |
//! | `@type`      | only the reply type must agree: status, error, integer,      |
//! |              | bulk, null, array or null array, and in RESP3 double,        |
//! |              | verbatim string, boolean, big number, map, set or push       |
//! |              | (INFO, CLIENT ID)                                            |
//! | `@skip`      | the command runs on both servers, the replies are not        |
//! |              | compared (SPOP, SRANDMEMBER)                                 |
//!
//! When a reply does not have the shape an annotation needs (say `@pairs` on an
//! error), the replies must be identical. A server that closes the connection
//! or does not answer within a few seconds never matches one that replies,
//! whatever the annotation.
//!
//! Two more annotations say where the command goes and how much comes back.
//! They may be combined with each other and with one of the annotations
//! above, in any order (`@conn=2 @unordered KEYS *`); none may be given twice.
//!
//! | annotation   | meaning                                                      |
//! |--------------|--------------------------------------------------------------|
//! | `@conn=N`    | the command is sent on connection N of each server instead   |
//! |              | of the first (WATCH on one connection, a write on another).  |
//! |              | Connection 1 is the one every other line uses; any other     |
//! |              | number (up to 99) is opened when first used and lives until  |
//! |              | the end of the script                                        |
//! | `@replies=N` | the command is answered by N replies instead of one:         |
//! |              | `SUBSCRIBE a b` gets two. Each is compared as the line says, |
//! |              | and the two servers must send the same number. With          |
//! |              | `@replies=0` nothing is read (`CLIENT REPLY OFF`): a server  |
//! |              | that answers all the same is found out by the next line of   |
//! |              | that connection, which gets that answer for its own          |
//!
//! Lines run strictly one after the other, whatever their connections: a line
//! is sent only after the line before it has been answered on both servers.
//!
//! Every reply must be accounted for. Bytes that follow the replies a command
//! was to get, or that are waiting unread when a command is sent, are a
//! difference (reported as `<not RESP>` with the bytes), and that connection is
//! closed and reopened by its next command, losing whatever state it had.
//!
//! Two directives are not commands:
//!
//! * `@sleep MS` waits that many milliseconds, for scripts that let keys
//!   expire.
//! * `@read N` sends nothing and reads N replies (N >= 1) that the servers
//!   send unasked, such as the messages of a subscription. It takes the
//!   annotations a command takes, except `@replies`: `@conn=2 @read 1`.
//!   Replies that have arrived beyond the N stay for the next `@read` of that
//!   connection. A server that sends fewer than N within a few seconds has
//!   timed out, which differs from one that sends them; if neither server
//!   sends them the line matches, but both connections are closed.
//!
//! Two servers that fail a line alike (both close the connection, or neither
//! answers in time) match on it, and that proves little: a line may be meant
//! to find the connection closed, but two replies cut short at different
//! places would pass too. Every such line is printed, marked `UNANSWERED`,
//! for whoever writes a script to check that it is one that was meant.
//!
//! An argument that is exactly `@id=N` is sent as the id each server gave
//! its connection N (`CLIENT ID`), which the two servers number differently:
//! `CLIENT UNBLOCK @id=2`. The connection is opened if it is not open yet.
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
const RESP_ENV: &str = "CACHYON_COMPAT_RESP";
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

/// The connection a line uses unless it says `@conn=N`.
const MAIN_CONN: u32 = 1;
/// The highest `N` of `@conn=N`: a typo should not open a thousand sockets.
const MAX_CONN: u32 = 99;

#[derive(Debug, PartialEq, Eq)]
enum Step {
    /// Send `args` on connection `conn` and read `replies` replies.
    Command {
        mode: Mode,
        conn: u32,
        replies: usize,
        args: Vec<Vec<u8>>,
    },
    /// Send nothing; read `replies` replies from connection `conn`.
    Read { mode: Mode, conn: u32, replies: usize },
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
    let mut mode = None;
    let mut conn = None;
    let mut replies = None;
    let mut rest = text;
    // Annotations, then a directive or the command.
    while let Some(after) = rest.strip_prefix('@') {
        let (word, tail) = after
            .split_once([' ', '\t'])
            .map_or((after, ""), |(word, tail)| (word, tail.trim_start()));
        fn once<T>(slot: &mut Option<T>, value: T, what: &str) -> Result<(), String> {
            match slot.replace(value) {
                None => Ok(()),
                Some(_) => Err(format!("{what} given twice")),
            }
        }
        let number = |prefix: &str| word.strip_prefix(prefix).map(str::parse::<u32>);
        match word {
            "sleep" => {
                if mode.is_some() || conn.is_some() || replies.is_some() {
                    return Err("@sleep takes no annotation".into());
                }
                let millis = tail.parse().map_err(|_| "@sleep needs milliseconds")?;
                return Ok(Step::Sleep(millis));
            }
            "read" => {
                if replies.is_some() {
                    return Err("@read takes its count itself, not @replies".into());
                }
                let replies = match tail.parse::<usize>() {
                    Ok(replies) if replies >= 1 => replies,
                    _ => return Err("@read needs a number of replies, at least 1".into()),
                };
                return Ok(Step::Read {
                    mode: mode.unwrap_or(Mode::Exact),
                    conn: conn.unwrap_or(MAIN_CONN),
                    replies,
                });
            }
            "unordered" => once(&mut mode, Mode::Unordered, "a comparison")?,
            "pairs" => once(&mut mode, Mode::Pairs, "a comparison")?,
            "type" => once(&mut mode, Mode::Type, "a comparison")?,
            "skip" => once(&mut mode, Mode::Skip, "a comparison")?,
            other => {
                if let Some(slack) = other.strip_prefix("within=").map(str::parse::<i64>) {
                    match slack {
                        Ok(slack) if slack >= 0 => once(&mut mode, Mode::Within(slack), "a comparison")?,
                        _ => return Err(format!("unknown annotation @{other}")),
                    }
                } else if let Some(number) = number("conn=") {
                    match number {
                        Ok(number) if (1..=MAX_CONN).contains(&number) => {
                            once(&mut conn, number, "@conn")?
                        }
                        _ => return Err(format!("@conn needs a number from 1 to {MAX_CONN}")),
                    }
                } else if let Some(number) = number("replies=") {
                    match number {
                        Ok(number) => once(&mut replies, number as usize, "@replies")?,
                        _ => return Err("@replies needs a number".into()),
                    }
                } else {
                    return Err(format!("unknown annotation @{other}"));
                }
            }
        }
        rest = tail;
    }
    let args = tokenize(rest)?;
    if args.is_empty() {
        return Err("no command".into());
    }
    Ok(Step::Command {
        mode: mode.unwrap_or(Mode::Exact),
        conn: conn.unwrap_or(MAIN_CONN),
        replies: replies.unwrap_or(1),
        args,
    })
}

// ---------------------------------------------------------------------------
// Replies
// ---------------------------------------------------------------------------

/// One parsed reply, RESP2 or RESP3. Numbers keep their text, so that `:07`
/// and `:7` (or `,1` and `,1.0`) never look alike.
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord)]
enum Reply {
    Simple(Vec<u8>),
    Error(Vec<u8>),
    Integer(Vec<u8>),
    Bulk(Vec<u8>),
    /// `$-1` in RESP2, `_` in RESP3.
    Null,
    Array(Vec<Reply>),
    /// `*-1`, which RESP3 does not have.
    NullArray,
    /// `,1.5`
    Double(Vec<u8>),
    /// `=7\r\ntxt:abc`, with its three-letter format.
    Verbatim(Vec<u8>),
    /// `#t` or `#f`
    Boolean(bool),
    /// `(123`
    BigNumber(Vec<u8>),
    /// `%2`: keys and values in turn.
    Map(Vec<Reply>),
    /// `~2`
    Set(Vec<Reply>),
    /// `>3`
    Push(Vec<Reply>),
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
            Reply::Double(_) => 7,
            Reply::Verbatim(_) => 8,
            Reply::Boolean(_) => 9,
            Reply::BigNumber(_) => 10,
            Reply::Map(_) => 11,
            Reply::Set(_) => 12,
            Reply::Push(_) => 13,
        }
    }

    /// The same reply with every array, set and push sorted, and the entries
    /// of every map, at every depth.
    fn sorted(&self) -> Reply {
        let sort = |items: &[Reply]| {
            let mut items: Vec<Reply> = items.iter().map(Reply::sorted).collect();
            items.sort();
            items
        };
        match self {
            Reply::Array(items) => Reply::Array(sort(items)),
            Reply::Set(items) => Reply::Set(sort(items)),
            Reply::Push(items) => Reply::Push(sort(items)),
            Reply::Map(items) => {
                let items: Vec<Reply> = items.iter().map(Reply::sorted).collect();
                let mut entries: Vec<&[Reply]> = items.chunks(2).collect();
                entries.sort();
                Reply::Map(entries.concat())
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

    /// Are the two replies the same but for non-negative integers that
    /// differ by at most `slack`, at the top or inside arrays (HTTL)?
    fn within(&self, other: &Reply, slack: u64) -> bool {
        match (self, other) {
            (Reply::Array(a), Reply::Array(b)) => {
                a.len() == b.len() && a.iter().zip(b).all(|(a, b)| a.within(b, slack))
            }
            _ => match (self.non_negative(), other.non_negative()) {
                (Some(a), Some(b)) => a.abs_diff(b) <= slack,
                _ => self == other,
            },
        }
    }

    fn sorted_pairs(&self) -> Option<Vec<&[Reply]>> {
        match self {
            Reply::Array(items) | Reply::Map(items) if items.len() % 2 == 0 => {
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
    // A string of `length` bytes after the first line, and its CRLF.
    let string = |length: i64, reply: fn(Vec<u8>) -> Reply| {
        let end = after_line + length as usize;
        match buf.get(end..end + 2) {
            None => Parsed::Incomplete,
            Some(b"\r\n") => Parsed::Done(reply(buf[after_line..end].to_vec()), end + 2),
            Some(_) => Parsed::Invalid,
        }
    };
    // `count` replies after the first line.
    let aggregate = |count: i64, reply: fn(Vec<Reply>) -> Reply| {
        let mut items = Vec::new();
        let mut at = after_line;
        for _ in 0..count {
            match parse_reply(&buf[at..]) {
                Parsed::Done(item, used) => {
                    items.push(item);
                    at += used;
                }
                other => return other,
            }
        }
        Parsed::Done(reply(items), at)
    };
    match marker {
        b'+' => Parsed::Done(Reply::Simple(body.to_vec()), after_line),
        b'-' => Parsed::Done(Reply::Error(body.to_vec()), after_line),
        b':' => Parsed::Done(Reply::Integer(body.to_vec()), after_line),
        b'$' => match length() {
            Some(-1) => Parsed::Done(Reply::Null, after_line),
            Some(length) if length >= 0 => string(length, Reply::Bulk),
            _ => Parsed::Invalid,
        },
        b'*' => match length() {
            Some(-1) => Parsed::Done(Reply::NullArray, after_line),
            Some(length) if length >= 0 => aggregate(length, Reply::Array),
            _ => Parsed::Invalid,
        },
        // RESP3.
        b'_' if body.is_empty() => Parsed::Done(Reply::Null, after_line),
        b',' => Parsed::Done(Reply::Double(body.to_vec()), after_line),
        b'(' => Parsed::Done(Reply::BigNumber(body.to_vec()), after_line),
        b'#' if body == b"t" => Parsed::Done(Reply::Boolean(true), after_line),
        b'#' if body == b"f" => Parsed::Done(Reply::Boolean(false), after_line),
        b'=' => match length() {
            Some(length) if length >= 4 => string(length, Reply::Verbatim),
            _ => Parsed::Invalid,
        },
        b'%' => match length() {
            Some(length) if length >= 0 => aggregate(length * 2, Reply::Map),
            _ => Parsed::Invalid,
        },
        b'~' => match length() {
            Some(length) if length >= 0 => aggregate(length, Reply::Set),
            _ => Parsed::Invalid,
        },
        b'>' => match length() {
            Some(length) if length >= 0 => aggregate(length, Reply::Push),
            _ => Parsed::Invalid,
        },
        _ => Parsed::Invalid,
    }
}

/// What a server did in answer to one line of a script.
#[derive(Debug, Clone, PartialEq, Eq)]
enum Outcome {
    Reply {
        raw: Vec<u8>,
        reply: Reply,
    },
    /// Bytes that are not RESP, or replies nobody was to get.
    Garbage(Vec<u8>),
    Closed,
    Timeout,
    /// What a line that reads several replies got (`@replies=N`, `@read N`
    /// with N above 1): the replies in order, ending early with whatever
    /// went wrong.
    Several(Vec<Outcome>),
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
            Outcome::Several(outcomes) => {
                let shown: Vec<String> = outcomes.iter().map(Outcome::show).collect();
                shown.join(" | ")
            }
        }
    }

    fn is_replies(&self) -> bool {
        match self {
            Outcome::Reply { .. } => true,
            Outcome::Several(outcomes) => outcomes.iter().all(Outcome::is_replies),
            _ => false,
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
    if let (Outcome::Several(expected), Outcome::Several(actual)) = (expected, actual) {
        return expected.len() == actual.len()
            && expected.iter().zip(actual).all(|(a, b)| matches(mode, a, b));
    }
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
            (Some(pairs_a), Some(pairs_b)) if a.kind() == b.kind() => pairs_a == pairs_b,
            _ => exact,
        },
        Mode::Within(slack) => exact || a.within(b, slack as u64),
    }
}

// ---------------------------------------------------------------------------
// Connections
// ---------------------------------------------------------------------------

/// A client connection that never panics: every failure becomes an [`Outcome`]
/// and the next command reconnects.
struct Conn {
    addr: String,
    /// 3 if the connection says `HELLO 3` whenever it is opened, else 2.
    protocol: u8,
    stream: Option<TcpStream>,
    /// Bytes received and not yet read as a reply. Only a `@read` leaves any.
    unread: Vec<u8>,
    /// Ask the server for the connection's id whenever it is opened: set for
    /// the connections of a script with an `@id=N` in it.
    learn_id: bool,
    /// The id the server gave the connection, if it was asked.
    id: Option<Vec<u8>>,
}

impl Conn {
    fn new(addr: impl Into<String>) -> Conn {
        Conn {
            addr: addr.into(),
            protocol: 2,
            stream: None,
            unread: Vec::new(),
            learn_id: false,
            id: None,
        }
    }

    /// The same connection, speaking RESP `protocol` (2 or 3).
    fn speaking(mut self, protocol: u8) -> Conn {
        self.protocol = protocol;
        // What is open speaks the protocol it was opened with.
        self.stream = None;
        self.unread.clear();
        self
    }

    /// Open the connection, and say `HELLO 3` if it is to speak RESP3. The
    /// answer must be the map RESP3 answers with; it is not otherwise looked
    /// at, since it names the server.
    async fn open(&mut self) -> Result<(), Outcome> {
        self.unread.clear();
        let mut stream = TcpStream::connect(&self.addr).await.map_err(|_| Outcome::Closed)?;
        if self.protocol == 3 {
            let hello = b"*2\r\n$5\r\nHELLO\r\n$1\r\n3\r\n";
            stream.write_all(hello).await.map_err(|_| Outcome::Closed)?;
            let mut answer = Vec::new();
            loop {
                match parse_reply(&answer) {
                    Parsed::Done(Reply::Map(_), used) if used == answer.len() => break,
                    Parsed::Incomplete => {}
                    _ => return Err(Outcome::Garbage(answer)),
                }
                match stream.read_buf(&mut answer).await {
                    Ok(0) | Err(_) => return Err(Outcome::Closed),
                    Ok(_) => {}
                }
            }
        }
        self.id = None;
        if self.learn_id {
            let ask = b"*2\r\n$6\r\nCLIENT\r\n$2\r\nID\r\n";
            stream.write_all(ask).await.map_err(|_| Outcome::Closed)?;
            let mut answer = Vec::new();
            loop {
                match parse_reply(&answer) {
                    Parsed::Done(Reply::Integer(id), used) if used == answer.len() => {
                        self.id = Some(id);
                        break;
                    }
                    Parsed::Incomplete => {}
                    _ => return Err(Outcome::Garbage(answer)),
                }
                match stream.read_buf(&mut answer).await {
                    Ok(0) | Err(_) => return Err(Outcome::Closed),
                    Ok(_) => {}
                }
            }
        }
        self.stream = Some(stream);
        Ok(())
    }

    /// The id the server gave this connection, which is opened if it is
    /// not open; `?` if the server would not say.
    async fn id(&mut self) -> Vec<u8> {
        self.learn_id = true;
        if self.stream.is_none() || self.id.is_none() {
            // (Reopening loses nothing a script could count on: a
            // connection of a script with ids in it learns its own when it
            // is opened, so this one was closed or never open.)
            let _ = self.open().await;
        }
        self.id.clone().unwrap_or_else(|| b"?".to_vec())
    }

    /// Send one command and read its one reply.
    async fn run(&mut self, args: &[Vec<u8>]) -> Outcome {
        self.step(Some(args), 1).await
    }

    /// One line of a script: send `args` if there are any, then read
    /// `replies` replies. One reply is returned as itself, more as
    /// [`Outcome::Several`].
    async fn step(&mut self, args: Option<&[Vec<u8>]>, replies: usize) -> Outcome {
        let mut outcomes = Vec::with_capacity(replies);
        let finished = tokio::time::timeout(REPLY_TIMEOUT, self.exchange(args, replies, &mut outcomes))
            .await
            .is_ok();
        if !finished {
            outcomes.push(Outcome::Timeout);
        }
        let outcome = if replies == 1 {
            outcomes.pop().expect("an exchange ends with an outcome")
        } else {
            Outcome::Several(outcomes)
        };
        if !outcome.is_replies() {
            // Whatever is left on that connection cannot be trusted.
            self.stream = None;
            self.unread.clear();
        }
        outcome
    }

    /// Fills `outcomes` with the replies as they come, so that a timeout
    /// keeps the ones that did.
    async fn exchange(&mut self, args: Option<&[Vec<u8>]>, replies: usize, outcomes: &mut Vec<Outcome>) {
        if self.stream.is_none() {
            if let Err(outcome) = self.open().await {
                return outcomes.push(outcome);
            }
        }
        let stream = self.stream.as_mut().unwrap();
        if let Some(args) = args {
            if !self.unread.is_empty() {
                // Replies nobody read: the command's own would be taken for
                // them, or they for it.
                return outcomes.push(Outcome::Garbage(std::mem::take(&mut self.unread)));
            }
            let mut wire = format!("*{}\r\n", args.len()).into_bytes();
            for arg in args {
                wire.extend_from_slice(format!("${}\r\n", arg.len()).as_bytes());
                wire.extend_from_slice(arg);
                wire.extend_from_slice(b"\r\n");
            }
            if stream.write_all(&wire).await.is_err() {
                return outcomes.push(Outcome::Closed);
            }
        }
        while outcomes.len() < replies {
            match parse_reply(&self.unread) {
                Parsed::Done(reply, used) => {
                    let raw: Vec<u8> = self.unread.drain(..used).collect();
                    outcomes.push(Outcome::Reply { raw, reply });
                    continue;
                }
                Parsed::Invalid => {
                    return outcomes.push(Outcome::Garbage(std::mem::take(&mut self.unread)));
                }
                Parsed::Incomplete => {}
            }
            match stream.read_buf(&mut self.unread).await {
                Ok(0) | Err(_) if self.unread.is_empty() => return outcomes.push(Outcome::Closed),
                Ok(0) | Err(_) => {
                    return outcomes.push(Outcome::Garbage(std::mem::take(&mut self.unread)));
                }
                Ok(_) => {}
            }
        }
        // A command gets the replies it was to get and no more: anything
        // after them would desynchronise the following commands, so it
        // counts as garbage (with the reply it follows, to show both).
        if args.is_some() && !self.unread.is_empty() {
            let mut raw = match outcomes.pop() {
                Some(Outcome::Reply { raw, .. }) => raw,
                _ => Vec::new(),
            };
            raw.append(&mut self.unread);
            outcomes.push(Outcome::Garbage(raw));
        }
    }
}

/// One of the two servers being compared, with the connections a script has
/// to it: the first, which every line uses unless it says otherwise, and
/// those opened by `@conn=N`.
struct Side {
    main: Conn,
    others: BTreeMap<u32, Conn>,
}

impl Side {
    fn new(main: Conn) -> Side {
        Side {
            main,
            others: BTreeMap::new(),
        }
    }

    fn conn(&mut self, number: u32) -> &mut Conn {
        if number == MAIN_CONN {
            return &mut self.main;
        }
        let (addr, protocol, learn_id) = (&self.main.addr, self.main.protocol, self.main.learn_id);
        self.others.entry(number).or_insert_with(|| {
            let mut conn = Conn::new(addr.clone()).speaking(protocol);
            conn.learn_id = learn_id;
            conn
        })
    }

    /// `args` as this server is sent them: each `@id=N` replaced by the id
    /// of its connection N.
    async fn with_ids(&mut self, args: &[Vec<u8>]) -> Vec<Vec<u8>> {
        let mut sent = Vec::with_capacity(args.len());
        for arg in args {
            match named_conn(arg) {
                Some(number) => sent.push(self.conn(number).id().await),
                None => sent.push(arg.clone()),
            }
        }
        sent
    }
}

/// The N of an argument `@id=N`.
fn named_conn(arg: &[u8]) -> Option<u32> {
    let number = std::str::from_utf8(arg.strip_prefix(b"@id=")?).ok()?;
    number.parse().ok().filter(|number| (1..=MAX_CONN).contains(number))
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
    /// The lines that neither server answered with replies, and alike: each
    /// with its number, its text and what happened.
    unanswered: Vec<(usize, String, String)>,
}

/// Run a script on both servers. `expected` is the reference. The
/// connections a script opens with `@conn=N` are closed when it ends.
async fn run_script(lines: &[Line], expected: Conn, actual: Conn) -> ScriptResult {
    let (mut expected, mut actual) = (Side::new(expected), Side::new(actual));
    let mut result = ScriptResult::default();
    let names_ids = |line: &Line| match &line.step {
        Step::Command { args, .. } => args.iter().any(|arg| named_conn(arg).is_some()),
        _ => false,
    };
    if lines.iter().any(names_ids) {
        // The first connection is open already, and is asked when its id is
        // wanted; the others ask as they are opened.
        expected.main.learn_id = true;
        actual.main.learn_id = true;
        if expected.main.stream.is_some() {
            expected.main.stream = None;
            actual.main.stream = None;
        }
    }
    for line in lines {
        let (mode, conn, replies, args) = match &line.step {
            Step::Sleep(millis) => {
                tokio::time::sleep(Duration::from_millis(*millis)).await;
                continue;
            }
            Step::Command { mode, conn, replies, args } => (*mode, *conn, *replies, Some(&args[..])),
            Step::Read { mode, conn, replies } => (*mode, *conn, *replies, None),
        };
        result.commands += 1;
        let (want, got) = if names_ids(line) {
            let args = args.expect("only a command names ids");
            let (to_expected, to_actual) = (expected.with_ids(args).await, actual.with_ids(args).await);
            tokio::join!(
                expected.conn(conn).step(Some(&to_expected), replies),
                actual.conn(conn).step(Some(&to_actual), replies)
            )
        } else {
            tokio::join!(expected.conn(conn).step(args, replies), actual.conn(conn).step(args, replies))
        };
        if !matches(mode, &want, &got) {
            result.mismatches.push(Mismatch {
                line: line.number,
                text: line.text.clone(),
                command: args.map_or("@READ".to_owned(), |args| command_name(&args[0])),
                expected: want,
                actual: got,
            });
        } else if !want.is_replies() {
            result.unanswered.push((line.number, line.text.clone(), want.show()));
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
    // The keys, the scripts the server has cached and the libraries of
    // functions it keeps (which FLUSHALL leaves): a script must find the
    // server as a new one, whatever ran before it.
    for flush in [&["FLUSHALL"][..], &["SCRIPT", "FLUSH"], &["FUNCTION", "FLUSH"]] {
        let command: Vec<Vec<u8>> = flush.iter().map(|word| word.as_bytes().to_vec()).collect();
        let reply = conn.run(&command).await;
        assert!(
            matches!(&reply, Outcome::Reply { raw, .. } if raw == b"+OK\r\n"),
            "compat: {} on the server at {addr} failed: {}",
            flush.join(" "),
            reply.show()
        );
    }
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
    let protocols: Vec<u8> = match std::env::var(RESP_ENV).ok().as_deref() {
        None => vec![2, 3],
        Some("2") => vec![2],
        Some("3") => vec![3],
        Some(other) => panic!("compat: {RESP_ENV} must be 2 or 3, not {other}"),
    };
    let mut summaries = String::new();
    let mut by_command: BTreeMap<String, usize> = BTreeMap::new();
    let mut unexpected = 0;
    let mut ran = 0;
    // The listed lines that differed, in any run.
    let mut still_differ: std::collections::BTreeSet<(String, usize)> = Default::default();
    for &protocol in &protocols {
        let mut summary = String::new();
        let mut accepted = 0;
        for (name, lines) in &scripts {
            let stem = name.trim_end_matches(".txt");
            if only
                .as_ref()
                .is_some_and(|only| !only.iter().any(|o| o == stem))
            {
                continue;
            }
            ran += 1;
            let redis = flushed(&redis_addr).await.speaking(protocol);
            let cachyon = match &target {
                Some(addr) => flushed(addr).await,
                None => Conn::new(start_cachyon().await),
            }
            .speaking(protocol);

            let result = run_script(lines, redis, cachyon).await;
            let mut accepted_here = 0;
            for mismatch in &result.mismatches {
                if known.contains_key(&(name.clone(), mismatch.line)) {
                    accepted_here += 1;
                    still_differ.insert((name.clone(), mismatch.line));
                    continue;
                }
                say(&format!(
                    "MISMATCH tests/compat/{name}:{} (RESP{protocol}): {}\n    redis:    {}\n    {label} {}",
                    mismatch.line,
                    mismatch.text,
                    mismatch.expected.show(),
                    mismatch.actual.show()
                ));
                *by_command.entry(mismatch.command.clone()).or_default() += 1;
            }
            for (number, text, outcome) in &result.unanswered {
                say(&format!(
                    "UNANSWERED tests/compat/{name}:{number} (RESP{protocol}), alike on both: \
                     {text}\n    {outcome}"
                ));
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
        writeln!(summaries, "compat: mismatches per script, RESP{protocol}\n{summary}").unwrap();
        if accepted > 0 {
            writeln!(
                summaries,
                "compat: {accepted} known differences accepted in RESP{protocol} \
                 (tests/compat/{KNOWN_FILE})\n"
            )
            .unwrap();
        }
    }
    // An entry is stale when its line differed in none of the runs made.
    let stale: Vec<String> = known
        .iter()
        .filter(|((script, _), _)| {
            let stem = script.trim_end_matches(".txt");
            only.as_ref().is_none_or(|only| only.iter().any(|o| o == stem))
        })
        .filter(|(place, _)| !still_differ.contains(place))
        .map(|((script, number), text)| format!("{script}:{number} {text}"))
        .collect();

    say(&format!("\n{summaries}"));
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
         (details above)\n{summaries}"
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
        conn: MAIN_CONN,
        replies: 1,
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
fn script_parser_reads_connections_and_reply_counts() {
    let script = "@conn=2 WATCH k\n@replies=2 SUBSCRIBE a b\n\
                  @conn=3 @unordered @replies=2 SUBSCRIBE a b\n@unordered\t@conn=3  KEYS *\n\
                  @read 1\n@conn=2 @type @read 3\n@conn=1 GET \"@conn=2\"\n@skip @conn=99 PING\n";
    let steps: Vec<Step> = parse_script(script).unwrap().into_iter().map(|line| line.step).collect();
    let command = |mode, conn, replies, line: &str| Step::Command {
        mode,
        conn,
        replies,
        args: words(line),
    };
    assert_eq!(
        steps,
        [
            command(Mode::Exact, 2, 1, "WATCH k"),
            command(Mode::Exact, 1, 2, "SUBSCRIBE a b"),
            command(Mode::Unordered, 3, 2, "SUBSCRIBE a b"),
            command(Mode::Unordered, 3, 1, "KEYS *"),
            Step::Read { mode: Mode::Exact, conn: 1, replies: 1 },
            Step::Read { mode: Mode::Type, conn: 2, replies: 3 },
            command(Mode::Exact, 1, 1, "GET @conn=2"),
            command(Mode::Skip, 99, 1, "PING"),
        ]
    );
    for bad in [
        "@conn=2",
        "@conn=0 PING",
        "@conn=100 PING",
        "@conn=x PING",
        "@conn=2 @conn=3 PING",
        "@replies=-1 PING",
        "@replies=-1 PING",
        "@replies=2 @replies=2 PING",
        "@unordered @pairs KEYS *",
        "@within=1 @within=1 TTL k",
        "@read",
        "@read 0",
        "@read many",
        "@replies=2 @read 2",
        "@conn=2 @sleep 5",
        "@conn=2 @nonsense PING",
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
fn reply_parser_reads_resp3() {
    let done = |raw: &[u8]| match parse_reply(raw) {
        Parsed::Done(reply, used) => (reply, used),
        _ => panic!("did not parse: {}", escape(raw)),
    };
    let bulk = |text: &str| Reply::Bulk(text.as_bytes().to_vec());
    assert_eq!(done(b"_\r\n"), (Reply::Null, 3));
    assert_eq!(done(b",1.5\r\n"), (Reply::Double(b"1.5".to_vec()), 6));
    assert_eq!(done(b",inf\r\n"), (Reply::Double(b"inf".to_vec()), 6));
    assert_eq!(done(b"#t\r\n"), (Reply::Boolean(true), 4));
    assert_eq!(done(b"#f\r\n"), (Reply::Boolean(false), 4));
    assert_eq!(done(b"(123\r\n"), (Reply::BigNumber(b"123".to_vec()), 6));
    assert_eq!(
        done(b"=7\r\ntxt:a\r\n\r\n"),
        (Reply::Verbatim(b"txt:a\r\n".to_vec()), 13)
    );
    assert_eq!(
        done(b"%1\r\n$1\r\nk\r\n~2\r\n:1\r\n_\r\n"),
        (
            Reply::Map(vec![
                bulk("k"),
                Reply::Set(vec![Reply::Integer(b"1".to_vec()), Reply::Null]),
            ]),
            22
        )
    );
    assert_eq!(
        done(b">2\r\n$1\r\na\r\n:1\r\n+OK\r\n"),
        (Reply::Push(vec![bulk("a"), Reply::Integer(b"1".to_vec())]), 15)
    );
    assert_eq!(done(b"%0\r\n"), (Reply::Map(Vec::new()), 4));
    for partial in [&b"%1\r\n$1\r\nk\r\n"[..], b"~1\r\n", b">1\r\n", b"=7\r\ntxt:a", b",1.5"] {
        assert!(
            matches!(parse_reply(partial), Parsed::Incomplete),
            "{}",
            escape(partial)
        );
    }
    for invalid in [&b"_x\r\n"[..], b"#x\r\n", b"%-1\r\n", b"~x\r\n", b">-1\r\n", b"=2\r\nab\r\n"] {
        assert!(
            matches!(parse_reply(invalid), Parsed::Invalid),
            "{}",
            escape(invalid)
        );
    }
}

#[test]
fn comparison_modes_in_resp3() {
    let same = |mode, a: &[u8], b: &[u8]| matches(mode, &Outcome::of(a), &Outcome::of(b));
    let ab = b"~2\r\n$1\r\na\r\n$1\r\nb\r\n";
    let ba = b"~2\r\n$1\r\nb\r\n$1\r\na\r\n";
    assert!(!same(Mode::Exact, ab, ba));
    assert!(same(Mode::Unordered, ab, ba));
    assert!(
        !same(Mode::Unordered, ab, b"*2\r\n$1\r\na\r\n$1\r\nb\r\n"),
        "a set is not an array"
    );
    let f1_a_f2_b = b"%2\r\n$2\r\nf1\r\n$1\r\na\r\n$2\r\nf2\r\n$1\r\nb\r\n";
    let f2_b_f1_a = b"%2\r\n$2\r\nf2\r\n$1\r\nb\r\n$2\r\nf1\r\n$1\r\na\r\n";
    let f1_b_f2_a = b"%2\r\n$2\r\nf1\r\n$1\r\nb\r\n$2\r\nf2\r\n$1\r\na\r\n";
    for mode in [Mode::Pairs, Mode::Unordered] {
        assert!(same(mode, f1_a_f2_b, f2_b_f1_a), "{mode:?}");
        assert!(
            !same(mode, f1_a_f2_b, f1_b_f2_a),
            "{mode:?}: a map's values stay with their keys"
        );
    }
    assert!(!same(
        Mode::Pairs,
        f1_a_f2_b,
        b"*4\r\n$2\r\nf1\r\n$1\r\na\r\n$2\r\nf2\r\n$1\r\nb\r\n"
    ));
    assert!(same(Mode::Type, b",1.5\r\n", b",2\r\n"));
    assert!(!same(Mode::Type, b",1.5\r\n", b"$3\r\n1.5\r\n"));
    assert!(same(Mode::Type, b"%0\r\n", f1_a_f2_b));
    assert!(!same(Mode::Type, b"%0\r\n", b"*0\r\n"));
    assert!(!same(Mode::Type, b"~0\r\n", b"*0\r\n"));
    assert!(!same(Mode::Type, b">0\r\n", b"*0\r\n"));
    assert!(same(Mode::Type, b"=5\r\ntxt:a\r\n", b"=6\r\ntxt:bc\r\n"));
    assert!(same(Mode::Type, b"_\r\n", b"_\r\n"));
    assert!(!same(Mode::Exact, b"_\r\n", b"$-1\r\n"), "the bytes differ");
}

/// A connection that is to speak RESP3 says so each time it is opened, and
/// the connections a script opens speak what its first does.
#[tokio::test]
async fn harness_speaks_resp3_on_every_connection() {
    let lines = parse_script(
        "GET missing\n@conn=2 GET missing\n@type HELLO 2\nGET missing\n@conn=2 GET missing\n\
         @replies=2 SUBSCRIBE a b\n@conn=2 PUBLISH a m\n@read 1\nQUIT\nGET missing\n",
    )
    .unwrap();
    let (one, two) = (start_cachyon().await, start_cachyon().await);
    let result = run_script(&lines, Conn::new(one).speaking(3), Conn::new(two.clone()).speaking(3)).await;
    assert!(result.mismatches.is_empty(), "{:?}", result.mismatches);
    let mut conn = Conn::new(two.clone()).speaking(3);
    assert_eq!(conn.run(&words("GET missing")).await.show(), "_\\r\\n");
    assert_eq!(conn.run(&words("QUIT")).await.show(), "+OK\\r\\n");
    assert_eq!(conn.run(&words("GET missing")).await, Outcome::Closed);
    assert_eq!(conn.run(&words("GET missing")).await.show(), "_\\r\\n", "reconnected");
    let mut conn = Conn::new(two);
    assert_eq!(conn.run(&words("GET missing")).await.show(), "$-1\\r\\n");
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
    assert!(same(Mode::Within(1), b"*3\r\n:100\r\n:-1\r\n:7\r\n", b"*3\r\n:99\r\n:-1\r\n:8\r\n"));
    assert!(!same(Mode::Within(1), b"*2\r\n:100\r\n:-1\r\n", b"*2\r\n:98\r\n:-1\r\n"));
    assert!(!same(Mode::Within(1), b"*2\r\n:100\r\n:-1\r\n", b"*2\r\n:100\r\n:-2\r\n"));
    assert!(!same(Mode::Within(1), b"*2\r\n:100\r\n:-1\r\n", b"*1\r\n:100\r\n"));
    assert!(!same(Mode::Within(1), b"*1\r\n$1\r\na\r\n", b"*1\r\n$1\r\nb\r\n"));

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
fn several_replies_are_compared_one_by_one() {
    let several = |raws: &[&[u8]]| Outcome::Several(raws.iter().map(|raw| Outcome::of(raw)).collect());
    let ab = b"*2\r\n$1\r\na\r\n$1\r\nb\r\n";
    let ba = b"*2\r\n$1\r\nb\r\n$1\r\na\r\n";
    assert!(matches(Mode::Exact, &several(&[b":1\r\n", ab]), &several(&[b":1\r\n", ab])));
    assert!(!matches(Mode::Exact, &several(&[b":1\r\n", ab]), &several(&[b":1\r\n", ba])));
    assert!(matches(Mode::Unordered, &several(&[ab, ba]), &several(&[ba, ba])));
    // The same replies in another order are not the same.
    assert!(!matches(Mode::Unordered, &several(&[b":1\r\n", ab]), &several(&[ab, b":1\r\n"])));
    assert!(matches(Mode::Type, &several(&[b":1\r\n", ab]), &several(&[b":7\r\n", b"*0\r\n"])));
    assert!(!matches(Mode::Type, &several(&[b":1\r\n", ab]), &several(&[ab, b":1\r\n"])));
    // Nor is a different number of them, whatever the annotation.
    for mode in [Mode::Exact, Mode::Skip, Mode::Type, Mode::Unordered] {
        assert!(!matches(mode, &several(&[ab, ab]), &several(&[ab])), "{mode:?}");
        assert!(!matches(mode, &several(&[ab]), &Outcome::of(ab)), "{mode:?}");
        let cut_short = Outcome::Several(vec![Outcome::of(ab), Outcome::Timeout]);
        assert!(!matches(mode, &several(&[ab, ab]), &cut_short), "{mode:?}");
    }
    // Two servers that fail alike are alike.
    let cut_short = || Outcome::Several(vec![Outcome::of(ab), Outcome::Timeout]);
    assert!(matches(Mode::Exact, &cut_short(), &cut_short()));
    assert_eq!(several(&[b":1\r\n", b"+OK\r\n"]).show(), r":1\r\n | +OK\r\n");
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

    let left = Conn::new(start_cachyon().await);
    let right = Conn::new(start_cachyon().await);
    let result = run_script(&script, left, right).await;
    assert_eq!(result.commands, 10);
    assert!(result.mismatches.is_empty(), "{:?}", result.mismatches);

    let left = Conn::new(start_cachyon().await);
    let mut right = Conn::new(start_cachyon().await);
    let seed = words("SET seeded 1");
    assert_eq!(right.run(&seed).await, Outcome::of(b"+OK\r\n"));
    let result = run_script(&script, left, right).await;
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

/// A server that answers the n-th request of each connection with the n-th of
/// `answers`, whatever was asked: the chunks of the answer are sent a tenth
/// of a second apart, so that the later ones arrive like messages nobody
/// asked for.
async fn start_scripted(answers: Vec<Vec<&'static [u8]>>) -> String {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap().to_string();
    tokio::spawn(async move {
        loop {
            let (mut socket, _) = listener.accept().await.unwrap();
            let answers = answers.clone();
            tokio::spawn(async move {
                for chunks in answers {
                    let mut request = [0u8; 64];
                    if !matches!(socket.read(&mut request).await, Ok(n) if n > 0) {
                        return;
                    }
                    for (index, chunk) in chunks.iter().enumerate() {
                        if index > 0 {
                            tokio::time::sleep(Duration::from_millis(100)).await;
                        }
                        let _ = socket.write_all(chunk).await;
                    }
                }
                // Keep the connection open until the client goes.
                let _ = socket.read(&mut [0u8; 64]).await;
            });
        }
    });
    addr
}

/// `@replies=N` reads exactly N replies, and `@read N` reads replies that
/// come unasked; a reply too many is reported, not left to confuse the next
/// command.
#[tokio::test]
async fn harness_reads_as_many_replies_as_a_line_says() {
    let ping = words("PING");
    let reply = Outcome::of;
    let several = |raws: &[&[u8]]| Outcome::Several(raws.iter().map(|raw| Outcome::of(raw)).collect());

    let addr = start_scripted(vec![
        vec![b"+a\r\n:2\r\n"],
        vec![b"+b\r\n", b"*1\r\n$1\r\nx\r\n", b":3\r\n:4\r\n:5\r\n"],
        vec![b"+c\r\n"],
        vec![b"+one\r\n+extra\r\n"],
    ])
    .await;
    let mut conn = Conn::new(addr.clone());
    // Two replies to one command, whether they come together or apart.
    assert_eq!(conn.step(Some(&ping), 2).await, several(&[b"+a\r\n", b":2\r\n"]));
    assert_eq!(conn.step(Some(&ping), 2).await, several(&[b"+b\r\n", b"*1\r\n$1\r\nx\r\n"]));
    // Replies nobody asked for, read one line at a time: what arrived
    // beyond the count waits for the next read.
    assert_eq!(conn.step(None, 1).await, reply(b":3\r\n"));
    assert_eq!(conn.step(None, 2).await, several(&[b":4\r\n", b":5\r\n"]));
    assert_eq!(conn.step(Some(&ping), 1).await, reply(b"+c\r\n"));
    // One reply too many for a command.
    assert_eq!(conn.run(&ping).await, Outcome::Garbage(b"+one\r\n+extra\r\n".to_vec()));
    // That closed the connection; the next command starts another.
    assert_eq!(conn.step(Some(&ping), 2).await, several(&[b"+a\r\n", b":2\r\n"]));

    // Replies left unread when a command is sent are reported, not taken
    // for the command's own.
    let mut conn = Conn::new(start_scripted(vec![vec![b"+a\r\n", b":1\r\n:2\r\n"]]).await);
    assert_eq!(conn.run(&ping).await, reply(b"+a\r\n"));
    assert_eq!(conn.step(None, 1).await, reply(b":1\r\n"));
    assert_eq!(conn.run(&ping).await, Outcome::Garbage(b":2\r\n".to_vec()));

    // Fewer replies than the line says: the ones that came, then the timeout.
    let mut conn = Conn::new(start_scripted(vec![vec![b"+only\r\n"]]).await);
    assert_eq!(
        conn.step(Some(&ping), 2).await,
        Outcome::Several(vec![reply(b"+only\r\n"), Outcome::Timeout])
    );
    // A server that hangs up half way.
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let mut conn = Conn::new(listener.local_addr().unwrap().to_string());
    tokio::spawn(async move {
        let (mut socket, _) = listener.accept().await.unwrap();
        let _ = socket.read(&mut [0u8; 64]).await;
        let _ = socket.write_all(b"+first\r\n").await;
    });
    assert_eq!(
        conn.step(Some(&ping), 3).await,
        Outcome::Several(vec![reply(b"+first\r\n"), Outcome::Closed])
    );
}

/// `@conn=N` really is another connection, to the same server, with its own
/// state, and lines on different connections run in the order written.
#[tokio::test]
async fn harness_runs_lines_on_other_connections() {
    let mut side = Side::new(Conn::new(start_cachyon().await));
    assert_eq!(side.conn(2).run(&words("CLIENT SETNAME second")).await, Outcome::of(b"+OK\r\n"));
    assert_eq!(side.conn(1).run(&words("CLIENT GETNAME")).await, Outcome::of(b"$-1\r\n"));
    assert_eq!(side.conn(3).run(&words("CLIENT GETNAME")).await, Outcome::of(b"$-1\r\n"));
    assert_eq!(side.conn(2).run(&words("CLIENT GETNAME")).await, Outcome::of(b"$6\r\nsecond\r\n"));
    // The same server: what one connection writes the other reads.
    assert_eq!(side.conn(2).run(&words("SET k v")).await, Outcome::of(b"+OK\r\n"));
    assert_eq!(side.conn(1).run(&words("GET k")).await, Outcome::of(b"$1\r\nv\r\n"));

    let script = parse_script(
        "SET k 1\nWATCH k\n@conn=2 CLIENT SETNAME other\n@conn=2 INCR k\nMULTI\nINCR k\nEXEC\n\
         GET k\nCLIENT GETNAME\n@conn=2 CLIENT GETNAME\n@conn=2 MULTI\n@conn=2 @unordered KEYS *\n\
         PING\n@conn=2 EXEC\n",
    )
    .unwrap();
    let left = Conn::new(start_cachyon().await);
    let right = Conn::new(start_cachyon().await);
    let result = run_script(&script, left, right).await;
    assert_eq!(result.commands, 14);
    assert!(result.mismatches.is_empty(), "{:?}", result.mismatches);

    // A difference on a second connection is found, and named by its line.
    let left = Conn::new(start_cachyon().await);
    let mut right = Conn::new(start_cachyon().await);
    assert_eq!(right.run(&words("SET k 5")).await, Outcome::of(b"+OK\r\n"));
    let script = parse_script("PING\n@conn=2 INCR k\n@conn=2 PING\nINCR k\n").unwrap();
    let result = run_script(&script, left, right).await;
    let found: Vec<(usize, String, String)> =
        result.mismatches.iter().map(|m| (m.line, m.expected.show(), m.actual.show())).collect();
    assert_eq!(
        found,
        [
            (2, r":1\r\n".to_owned(), r":6\r\n".to_owned()),
            (4, r":2\r\n".to_owned(), r":7\r\n".to_owned()),
        ]
    );
}
