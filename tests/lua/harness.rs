//! What every Lua implementation's corpus test shares: reading
//! `tests/lua/corpus.txt`, a stand-in for the server behind `redis.call`,
//! asking the reference Redis, and comparing.
//!
//! A test names its implementation and gives a closure that runs one case and
//! returns the reply as RESP bytes, in the protocol the case's caller speaks:
//!
//! ```text
//! #[path = "lua/harness.rs"]
//! mod harness;
//!
//! harness::run("mlua", &mut |case, server| { ... });
//! ```
//!
//! * `CACHYON_COMPAT_REDIS=host:port` — also send every case to that Redis
//!   with `EVAL`. Its reply must be the one recorded in the corpus, and the
//!   implementation's reply is compared with it. Without the variable the
//!   implementation is compared with the recorded reply.
//! * `CACHYON_LUA_RECORD=1` (with the variable above) — write the reference's
//!   replies into the corpus instead of comparing.
//! * `CACHYON_LUA_ONLY=text` — run only the cases whose name contains `text`.
//!
//! # One reply for each architecture
//!
//! Some replies follow the processor the reference was built for: what a C
//! cast makes of a NaN or of a number too large for the integer, the sign of
//! a NaN the processor produced, the last bits of `%`. A build of Cachyon for
//! an architecture is to answer as Redis built for that architecture does,
//! so such a case carries more than one reply:
//!
//! ```text
//! === conv/nan-is-zero
//! return 0/0
//! => :0\r\n
//! =>[x86_64] :-9223372036854775808\r\n
//! ```
//!
//! The `=> ` line is the reply on AArch64, where the corpus was first
//! recorded, and on every architecture without a line of its own. A line
//! `=>[arch] ` after it is the reply on that architecture, named as
//! `std::env::consts::ARCH` names it. A test uses the reply of the
//! architecture it was built for, in both modes: with a reference, the
//! reference is taken to be of that architecture too and must give that
//! reply. Recording on AArch64 rewrites the `=> ` lines and leaves the
//! others alone; recording elsewhere leaves the `=> ` lines alone and
//! writes, or removes, that architecture's line according to whether the
//! reference's reply differs from the `=> ` one.
//!
//! Differences that are known and accepted are listed, each with its reason,
//! in `tests/lua/known_<implementation>.list`, one `name | reason` per line.
//! The run fails on a difference that is not listed and on a listed case
//! that no longer differs.
//!
//! The reference is only ever sent `DEL` for a case's own keys and `EVAL`.

#![allow(dead_code)]

use std::collections::{BTreeMap, HashMap};
use std::io::{BufRead, BufReader, Read, Write};
use std::net::TcpStream;
use std::path::PathBuf;
use std::time::Duration;

use bytes::Bytes;
use cachyon::resp::Resp;

/// One case of the corpus.
#[derive(Debug, Clone)]
pub struct Case {
    pub name: String,
    /// The line of the corpus its `===` is on.
    pub line: usize,
    pub keys: Vec<Vec<u8>>,
    pub args: Vec<Vec<u8>>,
    /// Whether the calling connection speaks RESP3.
    pub resp3: bool,
    /// Whether the reply depends on C Lua's table traversal order.
    pub order: bool,
    pub script: Vec<u8>,
    /// The recorded reply, as RESP bytes: the one for the architecture this
    /// test was built for.
    pub expected: Vec<u8>,
}

/// The architecture whose replies the untagged `=> ` lines hold.
pub const RECORDED_ON: &str = "aarch64";

/// The architecture this test was built for, as the `=>[arch] ` lines name
/// it.
pub fn architecture() -> &'static str {
    std::env::consts::ARCH
}

/// Splits a line `=>[arch] reply` into the architecture and the reply.
pub fn tagged_reply(line: &str) -> Option<(&str, &str)> {
    let (arch, reply) = line.strip_prefix("=>[")?.split_once(']')?;
    Some((arch, reply.strip_prefix(' ').unwrap_or(reply)))
}

pub fn directory() -> PathBuf {
    PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("tests").join("lua")
}

/// Write bytes as the corpus does: printable ASCII as it is, the rest
/// escaped.
pub fn escape(bytes: &[u8]) -> String {
    let mut text = String::new();
    for &byte in bytes {
        match byte {
            b'\r' => text.push_str("\\r"),
            b'\n' => text.push_str("\\n"),
            b'\t' => text.push_str("\\t"),
            b'\\' => text.push_str("\\\\"),
            0x20..=0x7e => text.push(byte as char),
            _ => text.push_str(&format!("\\x{byte:02x}")),
        }
    }
    text
}

/// The reverse of [`escape`].
pub fn unescape(text: &str) -> Vec<u8> {
    let bytes = text.as_bytes();
    let mut out = Vec::new();
    let mut at = 0;
    while at < bytes.len() {
        if bytes[at] != b'\\' {
            out.push(bytes[at]);
            at += 1;
            continue;
        }
        match bytes.get(at + 1) {
            Some(b'r') => out.push(b'\r'),
            Some(b'n') => out.push(b'\n'),
            Some(b't') => out.push(b'\t'),
            Some(b'\\') => out.push(b'\\'),
            Some(b'x') => {
                let digits = std::str::from_utf8(&bytes[at + 2..at + 4]).expect("two hex digits after \\x");
                out.push(u8::from_str_radix(digits, 16).expect("two hex digits after \\x"));
                at += 2;
            }
            other => panic!("unknown escape {other:?} in a corpus reply"),
        }
        at += 2;
    }
    out
}

/// Read the cases of a corpus file, each with the reply recorded for the
/// architecture this test was built for.
pub fn parse_corpus(text: &str) -> Vec<Case> {
    parse_corpus_for(text, architecture())
}

/// Read the cases of a corpus file, each with the reply recorded for `arch`.
pub fn parse_corpus_for(text: &str, arch: &str) -> Vec<Case> {
    let mut cases = Vec::new();
    let mut lines = text.lines().enumerate().peekable();
    while let Some((number, line)) = lines.next() {
        let Some(name) = line.strip_prefix("=== ") else {
            assert!(
                line.is_empty() || line.starts_with('#'),
                "corpus line {}: expected `=== name`, a comment or a blank line",
                number + 1
            );
            continue;
        };
        let mut case = Case {
            name: name.to_string(),
            line: number + 1,
            keys: Vec::new(),
            args: Vec::new(),
            resp3: false,
            order: false,
            script: Vec::new(),
            expected: Vec::new(),
        };
        let words = |rest: &str| rest.split(' ').map(|word| word.as_bytes().to_vec()).collect::<Vec<_>>();
        while let Some((_, next)) = lines.peek() {
            if let Some(rest) = next.strip_prefix("@keys ") {
                case.keys = words(rest);
            } else if let Some(rest) = next.strip_prefix("@args ") {
                case.args = words(rest);
            } else if *next == "@resp3" {
                case.resp3 = true;
            } else if *next == "@order" {
                case.order = true;
            } else {
                break;
            }
            lines.next();
        }
        let mut script: Vec<&str> = Vec::new();
        loop {
            let (number, next) = lines.next().unwrap_or_else(|| panic!("case `{name}` has no `=> ` line"));
            if let Some(reply) = next.strip_prefix("=> ") {
                case.expected = unescape(reply);
                break;
            }
            assert!(!next.starts_with("=== "), "corpus line {}: case `{name}` has no `=> ` line", number + 1);
            script.push(next);
        }
        // The replies of particular architectures; this one's replaces the
        // general one.
        let mut tagged: Vec<&str> = Vec::new();
        while let Some((of, reply)) = lines.peek().and_then(|(_, next)| tagged_reply(next)) {
            assert!(!tagged.contains(&of), "case `{name}` has two replies for {of}");
            assert!(of != RECORDED_ON, "case `{name}`: the reply for {of} is the `=> ` line");
            tagged.push(of);
            if of == arch {
                case.expected = unescape(reply);
            }
            lines.next();
        }
        case.script = script.join("\n").into_bytes();
        cases.push(case);
    }
    let mut seen = HashMap::new();
    for case in &cases {
        if let Some(first) = seen.insert(case.name.clone(), case.line) {
            panic!("corpus: `{}` is the name of two cases (lines {first} and {})", case.name, case.line);
        }
    }
    cases
}

/// The cases of a file of `tests/lua/` written like the corpus.
pub fn cases_of(file: &str) -> Vec<Case> {
    let path = directory().join(file);
    parse_corpus(&std::fs::read_to_string(&path).unwrap_or_else(|e| panic!("{}: {e}", path.display())))
}

/// The cases of `tests/lua/corpus.txt`.
pub fn corpus() -> Vec<Case> {
    cases_of("corpus.txt")
}

// ---------------------------------------------------------------------------
// The stand-in server
// ---------------------------------------------------------------------------

enum Entry {
    String(Vec<u8>),
    List(Vec<Vec<u8>>),
    /// Fields in the order they were first set, as a small Redis hash keeps
    /// them.
    Hash(Vec<(Vec<u8>, Vec<u8>)>),
    Set(Vec<Vec<u8>>),
    SortedSet(Vec<(Vec<u8>, Vec<u8>)>),
}

/// The few commands the corpus uses, answered as Redis answers them. Replies
/// use the RESP3 shapes (map, set, double, null); the interpreter under test
/// turns them into what a RESP2 script sees.
#[derive(Default)]
pub struct FakeServer {
    keys: HashMap<Vec<u8>, Entry>,
}

const WRONG_TYPE: &str = "WRONGTYPE Operation against a key holding the wrong kind of value";

impl FakeServer {
    pub fn new() -> FakeServer {
        FakeServer::default()
    }

    /// Run one command, its name first.
    pub fn call(&mut self, command: &[&[u8]]) -> Resp {
        let error = |text: &str| Resp::Error(Bytes::copy_from_slice(text.as_bytes()));
        let bulk = |bytes: &[u8]| Resp::Bulk(Bytes::copy_from_slice(bytes));
        let name = command[0].to_ascii_uppercase();
        let args = &command[1..];
        let arity = |ok: bool| -> Result<(), Resp> {
            if ok {
                return Ok(());
            }
            Err(error("ERR Wrong number of args calling Redis command from script"))
        };
        let run = |keys: &mut HashMap<Vec<u8>, Entry>| -> Result<Resp, Resp> {
            Ok(match &name[..] {
                b"PING" => {
                    arity(args.len() <= 1)?;
                    match args.first() {
                        Some(text) => bulk(text),
                        None => Resp::Simple(Bytes::from_static(b"PONG")),
                    }
                }
                b"ECHO" => {
                    arity(args.len() == 1)?;
                    bulk(args[0])
                }
                b"SET" => {
                    arity(args.len() == 2)?;
                    keys.insert(args[0].to_vec(), Entry::String(args[1].to_vec()));
                    Resp::Simple(Bytes::from_static(b"OK"))
                }
                b"GET" => {
                    arity(args.len() == 1)?;
                    match keys.get(args[0]) {
                        None => Resp::Null,
                        Some(Entry::String(value)) => bulk(value),
                        Some(_) => return Err(error(WRONG_TYPE)),
                    }
                }
                b"DEL" => {
                    arity(!args.is_empty())?;
                    Resp::Integer(args.iter().filter(|key| keys.remove(**key).is_some()).count() as i64)
                }
                b"EXISTS" => {
                    arity(!args.is_empty())?;
                    Resp::Integer(args.iter().filter(|key| keys.contains_key(**key)).count() as i64)
                }
                b"INCR" | b"INCRBY" => {
                    arity(args.len() == if name == b"INCR" { 1 } else { 2 })?;
                    let not_integer = || error("ERR value is not an integer or out of range");
                    let number = |bytes: &[u8]| -> Result<i64, Resp> {
                        std::str::from_utf8(bytes).ok().and_then(|text| text.parse().ok()).ok_or_else(not_integer)
                    };
                    let by = if name == b"INCR" { 1 } else { number(args[1])? };
                    let current = match keys.get(args[0]) {
                        None => 0,
                        Some(Entry::String(value)) => number(value)?,
                        Some(_) => return Err(error(WRONG_TYPE)),
                    };
                    let next = current.checked_add(by).ok_or_else(not_integer)?;
                    keys.insert(args[0].to_vec(), Entry::String(next.to_string().into_bytes()));
                    Resp::Integer(next)
                }
                b"RPUSH" => {
                    arity(args.len() >= 2)?;
                    match keys.entry(args[0].to_vec()).or_insert_with(|| Entry::List(Vec::new())) {
                        Entry::List(list) => {
                            list.extend(args[1..].iter().map(|item| item.to_vec()));
                            Resp::Integer(list.len() as i64)
                        }
                        _ => return Err(error(WRONG_TYPE)),
                    }
                }
                b"LLEN" => {
                    arity(args.len() == 1)?;
                    match keys.get(args[0]) {
                        None => Resp::Integer(0),
                        Some(Entry::List(list)) => Resp::Integer(list.len() as i64),
                        Some(_) => return Err(error(WRONG_TYPE)),
                    }
                }
                // Only the whole list: `LRANGE key 0 -1`.
                b"LRANGE" => {
                    arity(args.len() == 3)?;
                    match keys.get(args[0]) {
                        None => Resp::Array(Vec::new()),
                        Some(Entry::List(list)) => Resp::Array(list.iter().map(|item| bulk(item)).collect()),
                        Some(_) => return Err(error(WRONG_TYPE)),
                    }
                }
                b"HSET" => {
                    arity(args.len() >= 3 && args.len() % 2 == 1)?;
                    match keys.entry(args[0].to_vec()).or_insert_with(|| Entry::Hash(Vec::new())) {
                        Entry::Hash(fields) => {
                            let mut added = 0;
                            for pair in args[1..].chunks(2) {
                                match fields.iter_mut().find(|(field, _)| field == pair[0]) {
                                    Some(slot) => slot.1 = pair[1].to_vec(),
                                    None => {
                                        fields.push((pair[0].to_vec(), pair[1].to_vec()));
                                        added += 1;
                                    }
                                }
                            }
                            Resp::Integer(added)
                        }
                        _ => return Err(error(WRONG_TYPE)),
                    }
                }
                b"HGET" => {
                    arity(args.len() == 2)?;
                    match keys.get(args[0]) {
                        None => Resp::Null,
                        Some(Entry::Hash(fields)) => match fields.iter().find(|(field, _)| field == args[1]) {
                            Some((_, value)) => bulk(value),
                            None => Resp::Null,
                        },
                        Some(_) => return Err(error(WRONG_TYPE)),
                    }
                }
                b"HGETALL" => {
                    arity(args.len() == 1)?;
                    match keys.get(args[0]) {
                        None => Resp::Map(Vec::new()),
                        Some(Entry::Hash(fields)) => {
                            Resp::Map(fields.iter().flat_map(|(field, value)| [bulk(field), bulk(value)]).collect())
                        }
                        Some(_) => return Err(error(WRONG_TYPE)),
                    }
                }
                b"SADD" => {
                    arity(args.len() >= 2)?;
                    match keys.entry(args[0].to_vec()).or_insert_with(|| Entry::Set(Vec::new())) {
                        Entry::Set(members) => {
                            let mut added = 0;
                            for member in &args[1..] {
                                if !members.iter().any(|have| have == member) {
                                    members.push(member.to_vec());
                                    added += 1;
                                }
                            }
                            Resp::Integer(added)
                        }
                        _ => return Err(error(WRONG_TYPE)),
                    }
                }
                b"SMEMBERS" => {
                    arity(args.len() == 1)?;
                    match keys.get(args[0]) {
                        None => Resp::Set(Vec::new()),
                        Some(Entry::Set(members)) => Resp::Set(members.iter().map(|member| bulk(member)).collect()),
                        Some(_) => return Err(error(WRONG_TYPE)),
                    }
                }
                // Only `ZADD key score member`, the score kept as written.
                b"ZADD" => {
                    arity(args.len() == 3)?;
                    match keys.entry(args[0].to_vec()).or_insert_with(|| Entry::SortedSet(Vec::new())) {
                        Entry::SortedSet(members) => {
                            members.push((args[2].to_vec(), args[1].to_vec()));
                            Resp::Integer(1)
                        }
                        _ => return Err(error(WRONG_TYPE)),
                    }
                }
                b"ZSCORE" => {
                    arity(args.len() == 2)?;
                    match keys.get(args[0]) {
                        None => Resp::Null,
                        Some(Entry::SortedSet(members)) => match members.iter().find(|(member, _)| member == args[1]) {
                            Some((_, score)) => Resp::Double(Bytes::copy_from_slice(score)),
                            None => Resp::Null,
                        },
                        Some(_) => return Err(error(WRONG_TYPE)),
                    }
                }
                _ => return Err(error("ERR Unknown Redis command called from script")),
            })
        };
        run(&mut self.keys).unwrap_or_else(|reply| reply)
    }
}

// ---------------------------------------------------------------------------
// The reference
// ---------------------------------------------------------------------------

/// A connection to the reference Redis.
pub struct Reference {
    reader: BufReader<TcpStream>,
}

impl Reference {
    pub fn connect(address: &str, resp3: bool) -> Reference {
        let stream = TcpStream::connect(address).unwrap_or_else(|e| panic!("reference Redis at {address}: {e}"));
        stream.set_read_timeout(Some(Duration::from_secs(10))).expect("read timeout");
        let mut reference = Reference { reader: BufReader::new(stream) };
        if resp3 {
            reference.command(&[b"HELLO", b"3"]);
        }
        reference
    }

    /// Send one command and read its reply, as raw bytes.
    pub fn command(&mut self, args: &[&[u8]]) -> Vec<u8> {
        let mut request = format!("*{}\r\n", args.len()).into_bytes();
        for arg in args {
            request.extend_from_slice(format!("${}\r\n", arg.len()).as_bytes());
            request.extend_from_slice(arg);
            request.extend_from_slice(b"\r\n");
        }
        self.reader.get_mut().write_all(&request).expect("writing to the reference");
        let mut reply = Vec::new();
        self.read_value(&mut reply, 0);
        reply
    }

    fn read_value(&mut self, out: &mut Vec<u8>, depth: usize) {
        assert!(depth < 2000, "the reference's reply nests too deep");
        let mut line = Vec::new();
        self.reader.read_until(b'\n', &mut line).expect("reading from the reference (is a script stuck?)");
        assert!(line.ends_with(b"\r\n"), "the reference closed the connection");
        out.extend_from_slice(&line);
        let number = || -> i64 { std::str::from_utf8(&line[1..line.len() - 2]).unwrap().parse().unwrap() };
        match line[0] {
            b'$' | b'=' | b'!' => {
                let length = number();
                if length >= 0 {
                    let mut body = vec![0; length as usize + 2];
                    self.reader.read_exact(&mut body).expect("reading from the reference");
                    out.extend_from_slice(&body);
                }
            }
            b'*' | b'~' | b'>' => {
                for _ in 0..number().max(0) {
                    self.read_value(out, depth + 1);
                }
            }
            b'%' => {
                for _ in 0..number().max(0) * 2 {
                    self.read_value(out, depth + 1);
                }
            }
            _ => {}
        }
    }

    /// Delete the case's keys, then run it with `EVAL`.
    pub fn eval(&mut self, case: &Case) -> Vec<u8> {
        if !case.keys.is_empty() {
            let mut del: Vec<&[u8]> = vec![b"DEL"];
            del.extend(case.keys.iter().map(|key| &key[..]));
            self.command(&del);
        }
        let count = case.keys.len().to_string();
        let mut eval: Vec<&[u8]> = vec![b"EVAL", &case.script, count.as_bytes()];
        eval.extend(case.keys.iter().map(|key| &key[..]));
        eval.extend(case.args.iter().map(|arg| &arg[..]));
        self.command(&eval)
    }
}

/// The address in `CACHYON_COMPAT_REDIS`, if any.
pub fn reference_address() -> Option<String> {
    std::env::var("CACHYON_COMPAT_REDIS").ok().filter(|address| !address.is_empty())
}

// ---------------------------------------------------------------------------
// Running
// ---------------------------------------------------------------------------

/// Read `known_<implementation>.list`: case name to reason.
fn known_mismatches(implementation: &str) -> BTreeMap<String, String> {
    let path = directory().join(format!("known_{implementation}.list"));
    let text = std::fs::read_to_string(&path).unwrap_or_default();
    let mut known = BTreeMap::new();
    for line in text.lines() {
        if line.is_empty() || line.starts_with('#') {
            continue;
        }
        let (name, reason) = line.split_once(" | ").unwrap_or_else(|| panic!("{}: `{line}` is not `name | reason`", path.display()));
        known.insert(name.to_string(), reason.to_string());
    }
    known
}

/// Rewrite a file written like the corpus with the replies given, by case
/// name, as replies of the architecture this test was built for.
pub fn record(file: &str, replies: &HashMap<String, Vec<u8>>) {
    let path = directory().join(file);
    let text = std::fs::read_to_string(&path).expect("reading the corpus");
    std::fs::write(&path, recorded(&text, replies, architecture())).expect("writing the corpus");
}

/// The text of a corpus with the replies given, by case name, written in as
/// the replies of `arch`: into the `=> ` lines when that is the architecture
/// those hold, into `=>[arch] ` lines where they differ from the `=> ` ones
/// otherwise. The lines of other architectures stay as they are.
pub fn recorded(text: &str, replies: &HashMap<String, Vec<u8>>, arch: &str) -> String {
    let mut out = String::new();
    let mut current: Option<&str> = None;
    // Whether the line before was one of the current case's replies.
    let mut in_replies = false;
    for line in text.lines() {
        if let Some(name) = line.strip_prefix("=== ") {
            current = Some(name);
        }
        let reply = current.and_then(|name| replies.get(name));
        let general = line.strip_prefix("=> ");
        let tag = if in_replies { tagged_reply(line).map(|(tag, _)| tag) } else { None };
        in_replies = general.is_some() || tag.is_some();
        match (reply, general, tag) {
            (Some(reply), Some(_), _) if arch == RECORDED_ON => out.push_str(&format!("=> {}\n", escape(reply))),
            (Some(reply), Some(general), _) => {
                out.push_str(line);
                out.push('\n');
                if unescape(general) != *reply {
                    out.push_str(&format!("=>[{arch}] {}\n", escape(reply)));
                }
            }
            // Replaced by the line written after the `=> ` one, if any.
            (Some(_), None, Some(tag)) if tag == arch => {}
            _ => {
                out.push_str(line);
                out.push('\n');
            }
        }
    }
    out
}

/// Run the corpus through `eval` and compare, as the module's documentation
/// says. Panics when something differs that is not a known mismatch.
pub fn run(implementation: &str, eval: &mut dyn FnMut(&Case, &mut FakeServer) -> Vec<u8>) {
    let only = std::env::var("CACHYON_LUA_ONLY").ok();
    let cases: Vec<Case> = corpus()
        .into_iter()
        .filter(|case| only.as_ref().is_none_or(|text| case.name.contains(&text[..])))
        .collect();
    let known = known_mismatches(implementation);
    let address = reference_address();
    let recording = std::env::var("CACHYON_LUA_RECORD").is_ok_and(|value| value == "1");
    assert!(!recording || address.is_some(), "CACHYON_LUA_RECORD needs CACHYON_COMPAT_REDIS");
    let mut connections = address.as_ref().map(|address| (Reference::connect(address, false), Reference::connect(address, true)));

    let mut stale_corpus = Vec::new();
    let mut unexpected = Vec::new();
    let mut fixed = Vec::new();
    let mut accepted = 0;
    let mut matched = 0;
    let mut recorded = HashMap::new();
    for case in &cases {
        let mut expected = case.expected.clone();
        if let Some((resp2, resp3)) = connections.as_mut() {
            let reply = if case.resp3 { resp3.eval(case) } else { resp2.eval(case) };
            if recording {
                recorded.insert(case.name.clone(), reply.clone());
            } else if reply != case.expected {
                stale_corpus.push(format!(
                    "{} (line {})\n    corpus:    {}\n    reference: {}",
                    case.name,
                    case.line,
                    escape(&case.expected),
                    escape(&reply)
                ));
            }
            expected = reply;
        }
        let ours = eval(case, &mut FakeServer::new());
        match (ours == expected, known.get(&case.name)) {
            (true, None) => matched += 1,
            (true, Some(_)) => fixed.push(case.name.clone()),
            (false, Some(_)) => accepted += 1,
            (false, None) => unexpected.push(format!(
                "{} (line {})\n    expected: {}\n    {implementation}: {}",
                case.name,
                case.line,
                escape(&expected),
                escape(&ours)
            )),
        }
    }
    if recording {
        record("corpus.txt", &recorded);
        println!("lua corpus: recorded {} replies from the reference", recorded.len());
    }
    let against = match &address {
        Some(address) => format!("the reference at {address}"),
        None => "the recorded replies (CACHYON_COMPAT_REDIS is not set)".to_string(),
    };
    println!(
        "lua corpus [{implementation}]: {} cases against {against}: {matched} match, {accepted} known mismatches, {} unexpected",
        cases.len(),
        unexpected.len()
    );
    let unknown: Vec<&String> = known.keys().filter(|name| !cases.iter().any(|case| &case.name == *name)).collect();
    let mut problems = Vec::new();
    if !stale_corpus.is_empty() {
        problems.push(format!("the reference no longer gives the recorded reply:\n  {}", stale_corpus.join("\n  ")));
    }
    if !unexpected.is_empty() {
        problems.push(format!("{} unexpected differences:\n  {}", unexpected.len(), unexpected.join("\n  ")));
    }
    if !fixed.is_empty() {
        problems.push(format!("listed as known mismatches but matching now: {}", fixed.join(", ")));
    }
    if !unknown.is_empty() && only.is_none() {
        problems.push(format!("listed as known mismatches but not in the corpus: {unknown:?}"));
    }
    assert!(problems.is_empty(), "lua corpus [{implementation}]:\n{}", problems.join("\n"));
}
