//! What `EVAL` needs around the interpreter: the `redis` table, the
//! conversions between Lua values and replies, the script cache and the
//! limits. Nothing here touches the server; a command a script calls is
//! handed to a closure the caller gives.
//!
//! ```
//! use cachyon::lua::script::ScriptEnv;
//! use cachyon::resp::Resp;
//!
//! let mut env = ScriptEnv::new();
//! let keys: &[&[u8]] = &[b"k"];
//! let args: &[&[u8]] = &[];
//! let reply = env.eval(b"return redis.call('GET', KEYS[1])", keys, args, false, &mut |command| {
//!     assert_eq!(command, [&b"GET"[..], &b"k"[..]]);
//!     Resp::Bulk(bytes::Bytes::from_static(b"v"))
//! });
//! assert_eq!(reply, Resp::Bulk(bytes::Bytes::from_static(b"v")));
//! ```

use std::collections::HashMap;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;
use std::time::{Duration, Instant};

use bytes::Bytes;

use super::number;
use super::{HookAction, Host, Lua, ScriptError, TableId, Value};
use crate::resp::Resp;

/// The order the reference's `pairs` walks the `redis` table in.
const REDIS_ORDER: &[&str] = &[
    "log", "LOG_WARNING", "error_reply", "REPL_AOF", "call", "REPL_ALL", "REDIS_VERSION_NUM", "REPL_SLAVE", "pcall",
    "LOG_NOTICE", "set_repl", "debug", "LOG_DEBUG", "sha1hex", "REDIS_VERSION", "status_reply", "acl_check_cmd",
    "REPL_REPLICA", "breakpoint", "setresp", "replicate_commands", "LOG_VERBOSE", "REPL_NONE",
];

const F_CALL: u32 = 1;
const F_PCALL: u32 = 2;
const F_ERROR_REPLY: u32 = 3;
const F_STATUS_REPLY: u32 = 4;
const F_SHA1HEX: u32 = 5;
const F_LOG: u32 = 6;
const F_SETRESP: u32 = 7;
const F_SET_REPL: u32 = 8;
const F_REPLICATE_COMMANDS: u32 = 9;
const F_BREAKPOINT: u32 = 10;
const F_DEBUG: u32 = 11;
const F_ACL_CHECK_CMD: u32 = 12;
/// `redis.register_function`, which only a library that is loading has:
/// see [`super::functions`].
pub(super) const F_REGISTER_FUNCTION: u32 = 13;

/// How deep a reply may nest before the conversion gives up.
const MAX_REPLY_DEPTH: usize = 1000;

/// What a script may use before it is stopped.
#[derive(Debug, Clone, Default)]
pub struct Limits {
    /// Running time of one script.
    pub time: Option<Duration>,
    /// Bytes the interpreter may hold.
    pub memory: Option<usize>,
    /// Instructions between two looks at the clock and the kill switch.
    /// Without it neither is looked at.
    pub check_every: Option<u32>,
}

/// How many scripts that `EVAL` compiled are kept, as the reference keeps
/// them: the 500 run most lately.
pub(crate) const EVAL_SCRIPTS: usize = 500;

/// A compiled script that is kept.
struct Kept {
    /// The pin that holds its function.
    pin: u32,
    /// Its place among the scripts `EVAL` compiled; none for a script that
    /// came by `SCRIPT LOAD`, which is kept until a flush.
    place: Option<u32>,
    /// What its first line says it may do.
    flags: Flags,
}

const NOWHERE: u32 = u32::MAX;

struct Place {
    sha: [u8; 20],
    older: u32,
    newer: u32,
}

/// The scripts `EVAL` compiled, in the order they were last run: a doubly
/// linked list laid out in a vector, so that a run moves its script to the
/// newest end in constant time.
pub(crate) struct Recent {
    places: Vec<Place>,
    free: Vec<u32>,
    oldest: u32,
    newest: u32,
    len: usize,
}

impl Recent {
    pub(crate) fn new() -> Recent {
        Recent { places: Vec::new(), free: Vec::new(), oldest: NOWHERE, newest: NOWHERE, len: 0 }
    }

    pub(crate) fn len(&self) -> usize {
        self.len
    }

    fn link_newest(&mut self, at: u32) {
        let newest = self.newest;
        let place = &mut self.places[at as usize];
        place.older = newest;
        place.newer = NOWHERE;
        match newest {
            NOWHERE => self.oldest = at,
            n => self.places[n as usize].newer = at,
        }
        self.newest = at;
    }

    fn unlink(&mut self, at: u32) {
        let (older, newer) = {
            let place = &self.places[at as usize];
            (place.older, place.newer)
        };
        match older {
            NOWHERE => self.oldest = newer,
            o => self.places[o as usize].newer = newer,
        }
        match newer {
            NOWHERE => self.newest = older,
            n => self.places[n as usize].older = older,
        }
    }

    /// Adds a script as the newest; gives its place.
    pub(crate) fn add(&mut self, sha: [u8; 20]) -> u32 {
        let place = Place { sha, older: NOWHERE, newer: NOWHERE };
        let at = match self.free.pop() {
            Some(at) => {
                self.places[at as usize] = place;
                at
            }
            None => {
                self.places.push(place);
                (self.places.len() - 1) as u32
            }
        };
        self.link_newest(at);
        self.len += 1;
        at
    }

    /// The script at `at` was run: it is the newest now.
    pub(crate) fn touch(&mut self, at: u32) {
        if self.newest != at {
            self.unlink(at);
            self.link_newest(at);
        }
    }

    /// Takes the script run longest ago out of the list.
    pub(crate) fn take_oldest(&mut self) -> Option<[u8; 20]> {
        let at = self.oldest;
        if at == NOWHERE {
            return None;
        }
        self.unlink(at);
        self.free.push(at);
        self.len -= 1;
        Some(self.places[at as usize].sha)
    }

    pub(crate) fn clear(&mut self) {
        *self = Recent::new();
    }
}

/// One interpreter with the `redis` table installed and its compiled
/// scripts. It is meant to be kept: scripts are compiled once and found
/// again by their SHA-1.
///
/// The scripts are kept as the reference keeps them. One that came by
/// [`ScriptEnv::load`] stays until [`ScriptEnv::flush`]. Of those
/// [`ScriptEnv::eval`] compiled, the 500 run most lately stay: compiling
/// one more forgets the one whose last run, by its text or by its SHA-1,
/// is the longest ago. So a caller that sends a different script every
/// time does not make the environment grow.
pub struct ScriptEnv {
    lua: Lua,
    scripts: HashMap<[u8; 20], Kept>,
    recent: Recent,
    limits: Limits,
    kill: Arc<AtomicBool>,
}

impl Default for ScriptEnv {
    fn default() -> ScriptEnv {
        ScriptEnv::new()
    }
}

/// The SHA-1 of `data`.
pub fn sha1(data: &[u8]) -> [u8; 20] {
    fn compress(h: &mut [u32; 5], blocks: &[u8]) {
        for block in blocks.chunks_exact(64) {
            let mut w = [0u32; 80];
            for (i, word) in block.chunks_exact(4).enumerate() {
                w[i] = u32::from_be_bytes([word[0], word[1], word[2], word[3]]);
            }
            for i in 16..80 {
                w[i] = (w[i - 3] ^ w[i - 8] ^ w[i - 14] ^ w[i - 16]).rotate_left(1);
            }
            let [mut a, mut b, mut c, mut d, mut e] = *h;
            for (i, wi) in w.iter().enumerate() {
                let (f, k) = match i {
                    0..=19 => ((b & c) | (!b & d), 0x5A827999),
                    20..=39 => (b ^ c ^ d, 0x6ED9EBA1),
                    40..=59 => ((b & c) | (b & d) | (c & d), 0x8F1BBCDC),
                    _ => (b ^ c ^ d, 0xCA62C1D6u32),
                };
                let t = a
                    .rotate_left(5)
                    .wrapping_add(f)
                    .wrapping_add(e)
                    .wrapping_add(k)
                    .wrapping_add(*wi);
                e = d;
                d = c;
                c = b.rotate_left(30);
                b = a;
                a = t;
            }
            for (x, y) in h.iter_mut().zip([a, b, c, d, e]) {
                *x = x.wrapping_add(y);
            }
        }
    }

    let mut h: [u32; 5] = [0x67452301, 0xEFCDAB89, 0x98BADCFE, 0x10325476, 0xC3D2E1F0];
    let bit_len = ((data.len() as u64) * 8).to_be_bytes();
    if data.len() <= 119 {
        let mut buf = [0u8; 128];
        let padded_len = if data.len() <= 55 { 64 } else { 128 };
        buf[..data.len()].copy_from_slice(data);
        buf[data.len()] = 0x80;
        buf[padded_len - 8..padded_len].copy_from_slice(&bit_len);
        compress(&mut h, &buf[..padded_len]);
    } else {
        let mut msg = Vec::with_capacity((data.len() + 9).div_ceil(64) * 64);
        msg.extend_from_slice(data);
        msg.push(0x80);
        while msg.len() % 64 != 56 {
            msg.push(0);
        }
        msg.extend_from_slice(&bit_len);
        compress(&mut h, &msg);
    }
    let mut out = [0u8; 20];
    for (i, x) in h.iter().enumerate() {
        out[i * 4..i * 4 + 4].copy_from_slice(&x.to_be_bytes());
    }
    out
}

/// Forty lowercase hexadecimal digits.
pub fn hex(sha: &[u8; 20]) -> String {
    sha.iter().map(|b| format!("{:02x}", b)).collect()
}

/// A number as a command argument: a whole number that fits is written as
/// an integer, any other the way the reference's shortest-digits routine
/// writes it. That routine writes a NaN with its sign, which is the
/// processor's when the processor made the NaN.
fn number_argument(n: f64) -> Vec<u8> {
    const LIMIT: f64 = 4_611_686_018_427_387_904.0;
    if (-LIMIT..=LIMIT).contains(&n) && n == n.trunc() {
        // Within the range every cast agrees.
        return (n as i64).to_string().into_bytes();
    }
    if n.is_nan() {
        return if n.is_sign_negative() { b"-nan".to_vec() } else { b"nan".to_vec() };
    }
    crate::commands::zsets::format_score(n).into_bytes()
}

/// What a script was written to be allowed: the flags of its first line,
/// `#!lua flags=no-writes,allow-stale`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub struct Flags {
    /// The script begins with `#!lua`. One that does not is run the way
    /// scripts were before there were flags: it may write, unless the
    /// command that runs it says otherwise (`EVAL_RO`).
    pub shebang: bool,
    /// `no-writes`: the script calls no command that writes.
    pub no_writes: bool,
    /// `allow-oom`, `allow-stale`, `no-cluster` and
    /// `allow-cross-slot-keys`, which are accepted and change nothing here.
    pub others: u8,
}

/// The flags a shebang line may name, in the reference's order, with the
/// bit each has in [`Flags::others`] (`no-writes` has a field of its own).
pub(super) const FLAG_NAMES: &[(&str, u8)] =
    &[("no-writes", 0), ("allow-oom", 1), ("allow-stale", 2), ("no-cluster", 4), ("allow-cross-slot-keys", 8)];

/// The flags of `script`'s first line and where what is compiled begins:
/// at the end of that line, so that the lines keep their numbers. The
/// error is the reference's, without its `ERR `.
fn shebang(script: &[u8]) -> Result<(Flags, usize), String> {
    if !script.starts_with(b"#!") {
        return Ok((Flags::default(), 0));
    }
    // The reference reads the script as a C string here.
    let text = match script.iter().position(|&b| b == 0) {
        Some(nul) => &script[..nul],
        None => script,
    };
    let Some(end) = text.iter().position(|&b| b == b'\n') else {
        return Err("Invalid script shebang".to_string());
    };
    let parts = match crate::resp::split_inline(&text[..end]) {
        Ok(parts) if !parts.is_empty() => parts,
        _ => return Err("Invalid engine in script shebang".to_string()),
    };
    if &parts[0][..] != b"#!lua" {
        return Err(format!("Unexpected engine in script shebang: {}", String::from_utf8_lossy(&parts[0])));
    }
    let mut flags = Flags { shebang: true, ..Flags::default() };
    for part in &parts[1..] {
        let Some(list) = part.strip_prefix(b"flags=") else {
            return Err(format!("Unknown lua shebang option: {}", String::from_utf8_lossy(part)));
        };
        if list.is_empty() {
            continue;
        }
        for name in list.split(|&b| b == b',') {
            match FLAG_NAMES.iter().find(|(known, _)| known.as_bytes() == name) {
                Some((_, 0)) => flags.no_writes = true,
                Some((_, bit)) => flags.others |= bit,
                None => return Err(format!("Unexpected flag in script shebang: {}", String::from_utf8_lossy(name))),
            }
        }
    }
    Ok((flags, end))
}

/// What a running script needs of whoever runs it: the server, or a test.
pub trait ScriptHost {
    /// Runs a command for `redis.call` or `redis.pcall`, its name first. An
    /// error reply is raised in the script (`call`) or handed to it
    /// (`pcall`). `resp3` is the protocol the script has chosen with
    /// `redis.setresp`, which is the one its commands are run for.
    fn command(&mut self, args: &[Bytes], resp3: bool) -> Resp;

    /// Asked every `check_every` instructions ([`Limits`]): whether the
    /// script has been killed (`SCRIPT KILL`). Once it answers `true` it is
    /// not asked again for this run.
    fn killed(&mut self) -> bool {
        false
    }

    /// `redis.acl_check_cmd`: whether the script's caller may run this
    /// command, or the error to raise.
    fn permitted(&mut self, _args: &[Bytes]) -> Result<bool, &'static str> {
        Ok(true)
    }
}

/// A host that is a closure taking the command as slices: what
/// [`ScriptEnv::eval`] is given.
struct ByClosure<'a>(&'a mut dyn FnMut(&[&[u8]]) -> Resp);

impl ScriptHost for ByClosure<'_> {
    fn command(&mut self, args: &[Bytes], _resp3: bool) -> Resp {
        // Up to eight arguments are passed without a vector of their own.
        let mut small: [&[u8]; 8] = [&[]; 8];
        if args.len() <= small.len() {
            for (slot, b) in small.iter_mut().zip(args) {
                *slot = b;
            }
            (self.0)(&small[..args.len()])
        } else {
            let refs: Vec<&[u8]> = args.iter().map(|b| &b[..]).collect();
            (self.0)(&refs)
        }
    }
}

/// What the reference raises in a script that `SCRIPT KILL` stops.
const KILLED: &[u8] = b"ERR Script killed by user with SCRIPT KILL...";

/// The state of one run: where commands go, and the script's protocol.
pub(super) struct Run<'a> {
    pub(super) host: &'a mut dyn ScriptHost,
    pub(super) resp3: bool,
    pub(super) deadline: Option<Instant>,
    /// What the run is stopped with once the deadline has passed.
    pub(super) late: &'static str,
    pub(super) kill: &'a AtomicBool,
    pub(super) stopped: Option<&'static str>,
    /// Set once the script has been killed: where each function on the
    /// call stack was when the kill was last raised or looked for. See
    /// [`Run::tick`].
    pub(super) killed: Option<Vec<Option<(u32, i32)>>>,
    /// The functions a library that is loading has registered so far;
    /// `None` for anything else that runs.
    pub(super) registering: Option<&'a mut Vec<super::functions::Registered>>,
}

impl<'a> Run<'a> {
    /// A run of a script or a function for `host`, with nothing yet
    /// decided by the script.
    pub(super) fn new(host: &'a mut dyn ScriptHost, kill: &'a AtomicBool) -> Run<'a> {
        Run {
            host,
            resp3: false,
            deadline: None,
            late: "ERR Script exceeded its time limit",
            kill,
            stopped: None,
            killed: None,
            registering: None,
        }
    }
}

pub(super) fn error_table(lua: &mut Lua, msg: &[u8]) -> Value {
    let t = lua.new_table(0, 1);
    let s = lua.new_string(msg);
    lua.raw_set_str(t, "err", s);
    Value::Table(t)
}

/// The error a failed command raises: its message, and the mark that keeps
/// the server from counting it twice.
fn command_error(lua: &mut Lua, msg: &[u8]) -> Value {
    let v = error_table(lua, msg);
    if let Value::Table(t) = v {
        lua.raw_set_str(t, "ignore_error_stats_update", Value::Bool(true));
    }
    v
}

fn status_table(lua: &mut Lua, msg: &[u8]) -> Value {
    let t = lua.new_table(0, 1);
    let s = lua.new_string(msg);
    lua.raw_set_str(t, "ok", s);
    Value::Table(t)
}

/// A reply as the script sees it, in the protocol the script chose.
fn resp_to_lua(lua: &mut Lua, r: &Resp, resp3: bool) -> Value {
    let array = |lua: &mut Lua, items: &[Resp]| -> Value {
        let t = lua.new_table(items.len(), 0);
        for (i, item) in items.iter().enumerate() {
            let v = resp_to_lua(lua, item, resp3);
            lua.raw_seti(t, i as i32 + 1, v);
        }
        Value::Table(t)
    };
    let wrapped = |lua: &mut Lua, field: &str, inner: TableId| -> Value {
        let t = lua.new_table(0, 1);
        lua.raw_set_str(t, field, Value::Table(inner));
        Value::Table(t)
    };
    let pairs = |lua: &mut Lua, items: &[Resp]| -> Value {
        let t = lua.new_table(items.len() / 2, 0);
        for (i, pair) in items.chunks(2).enumerate() {
            let v = array(lua, pair);
            lua.raw_seti(t, i as i32 + 1, v);
        }
        Value::Table(t)
    };
    let map = |lua: &mut Lua, items: &[Resp]| -> Value {
        let inner = lua.new_table(0, items.len() / 2);
        for pair in items.chunks(2) {
            let k = resp_to_lua(lua, &pair[0], resp3);
            let v = match pair.get(1) {
                Some(v) => resp_to_lua(lua, v, resp3),
                None => Value::Nil,
            };
            lua.raw_set(inner, k, v);
        }
        wrapped(lua, "map", inner)
    };
    match r {
        Resp::Simple(s) => status_table(lua, s),
        Resp::Error(e) => error_table(lua, e),
        Resp::Integer(i) => Value::Num(*i as f64),
        Resp::Bulk(b) => lua.new_string_bytes(b.clone()),
        Resp::Null | Resp::NullArray => {
            if resp3 {
                Value::Nil
            } else {
                Value::Bool(false)
            }
        }
        Resp::Array(items) | Resp::Push(items) | Resp::Several(items) => array(lua, items),
        Resp::Map(items) => {
            if resp3 {
                map(lua, items)
            } else {
                array(lua, items)
            }
        }
        Resp::Set(items) => {
            if resp3 {
                let inner = lua.new_table(0, items.len());
                for item in items {
                    let k = resp_to_lua(lua, item, resp3);
                    lua.raw_set(inner, k, Value::Bool(true));
                }
                wrapped(lua, "set", inner)
            } else {
                array(lua, items)
            }
        }
        Resp::Pairs(items) => {
            if resp3 {
                pairs(lua, items)
            } else {
                array(lua, items)
            }
        }
        Resp::Keyed(items) => {
            if resp3 {
                map(lua, items)
            } else {
                pairs(lua, items)
            }
        }
        Resp::Double(text) => {
            if resp3 {
                let t = lua.new_table(0, 1);
                let n = number::str2d(text).unwrap_or(f64::NAN);
                lua.raw_set_str(t, "double", Value::Num(n));
                Value::Table(t)
            } else {
                lua.new_string_bytes(text.clone())
            }
        }
        Resp::BigNumber(text) => {
            if resp3 {
                let t = lua.new_table(0, 1);
                let s = lua.new_string_bytes(text.clone());
                lua.raw_set_str(t, "big_number", s);
                Value::Table(t)
            } else {
                lua.new_string_bytes(text.clone())
            }
        }
        Resp::Verbatim(text) => {
            if resp3 {
                let inner = lua.new_table(0, 2);
                let s = lua.new_string_bytes(text.clone());
                lua.raw_set_str(inner, "string", s);
                let f = lua.new_string(b"txt");
                lua.raw_set_str(inner, "format", f);
                wrapped(lua, "verbatim_string", inner)
            } else {
                lua.new_string_bytes(text.clone())
            }
        }
        Resp::Wire(bytes) => lua.new_string_bytes(bytes.clone()),
        Resp::Boolean(yes) => {
            if resp3 {
                Value::Bool(*yes)
            } else {
                Value::Num(f64::from(u8::from(*yes)))
            }
        }
        Resp::Either(forms) => resp_to_lua(lua, if resp3 { &forms.1 } else { &forms.0 }, resp3),
    }
}

/// A line of a status or error reply: line breaks become spaces.
pub(super) fn one_line(b: &[u8]) -> Bytes {
    Bytes::from(b.iter().map(|&c| if c == b'\r' || c == b'\n' { b' ' } else { c }).collect::<Vec<u8>>())
}

fn str_field(lua: &mut Lua, t: TableId, name: &str) -> Option<Bytes> {
    match lua.raw_get_str(t, name) {
        v @ Value::Str(_) => lua.to_bytes(v),
        _ => None,
    }
}

/// A script's return value as a reply. `script3` is the protocol the
/// script chose with `redis.setresp`, `caller3` the one its caller speaks.
pub(super) fn lua_to_resp(lua: &mut Lua, v: Value, script3: bool, caller3: bool, depth: usize) -> Result<Resp, Resp> {
    Ok(match v {
        Value::Str(_) => Resp::Bulk(lua.to_bytes(v).unwrap_or_default()),
        Value::Num(n) => Resp::Integer(number::to_i64(n)),
        Value::Bool(b) => {
            if !script3 {
                if b {
                    Resp::Integer(1)
                } else {
                    Resp::Null
                }
            } else if caller3 {
                Resp::Wire(Bytes::from_static(if b { b"#t\r\n" } else { b"#f\r\n" }))
            } else {
                Resp::Integer(b as i64)
            }
        }
        Value::Table(t) => {
            if depth >= MAX_REPLY_DEPTH {
                return Err(Resp::Error(Bytes::from_static(b"ERR reached lua stack limit")));
            }
            if let Some(e) = str_field(lua, t, "err") {
                return Ok(Resp::Error(one_line(&e)));
            }
            if let Some(s) = str_field(lua, t, "ok") {
                return Ok(Resp::Simple(one_line(&s)));
            }
            if let Value::Num(n) = lua.raw_get_str(t, "double") {
                let text = if n.is_nan() { "nan".to_string() } else { crate::commands::zsets::format_score(n) };
                return Ok(Resp::Double(Bytes::from(text)));
            }
            if let Value::Table(m) = lua.raw_get_str(t, "map") {
                let mut items = Vec::new();
                let mut key = Value::Nil;
                while let Some((k, val)) = lua.next(m, key) {
                    key = k;
                    items.push(lua_to_resp(lua, k, script3, caller3, depth + 1)?);
                    items.push(lua_to_resp(lua, val, script3, caller3, depth + 1)?);
                }
                return Ok(Resp::Map(items));
            }
            if let Value::Table(m) = lua.raw_get_str(t, "set") {
                let mut items = Vec::new();
                let mut key = Value::Nil;
                while let Some((k, _)) = lua.next(m, key) {
                    key = k;
                    items.push(lua_to_resp(lua, k, script3, caller3, depth + 1)?);
                }
                return Ok(Resp::Set(items));
            }
            if let Some(n) = str_field(lua, t, "big_number") {
                if !caller3 {
                    return Ok(Resp::Bulk(n));
                }
                let mut wire = b"(".to_vec();
                wire.extend_from_slice(&one_line(&n));
                wire.extend_from_slice(b"\r\n");
                return Ok(Resp::Wire(Bytes::from(wire)));
            }
            if let Value::Table(vt) = lua.raw_get_str(t, "verbatim_string") {
                if let (Some(s), Some(f)) = (str_field(lua, vt, "string"), str_field(lua, vt, "format")) {
                    if !caller3 {
                        return Ok(Resp::Bulk(s));
                    }
                    let mut format = f.to_vec();
                    format.resize(3, b' ');
                    let mut wire = format!("={}\r\n", s.len() + 4).into_bytes();
                    wire.extend_from_slice(&format);
                    wire.push(b':');
                    wire.extend_from_slice(&s);
                    wire.extend_from_slice(b"\r\n");
                    return Ok(Resp::Wire(Bytes::from(wire)));
                }
            }
            let mut items = Vec::new();
            let mut i = 1;
            loop {
                let item = lua.raw_geti(t, i);
                if item.is_nil() {
                    break;
                }
                items.push(lua_to_resp(lua, item, script3, caller3, depth + 1)?);
                i += 1;
            }
            Resp::Array(items)
        }
        _ => Resp::Null,
    })
}

impl Run<'_> {
    /// `redis.call` and `redis.pcall`: the reply, or the error table.
    fn command(&mut self, lua: &mut Lua, args: &[Value]) -> Result<Value, Value> {
        if args.is_empty() {
            return Err(error_table(lua, b"ERR Please specify at least one argument for this redis lib call"));
        }
        let mut owned: Vec<Bytes> = Vec::with_capacity(args.len());
        for a in args {
            match a {
                Value::Str(_) => owned.push(lua.to_bytes(*a).unwrap_or_default()),
                Value::Num(n) => owned.push(Bytes::from(number_argument(*n))),
                _ => return Err(error_table(lua, b"ERR Lua redis lib command arguments must be strings or integers")),
            }
        }
        let reply = self.host.command(&owned, self.resp3);
        match &reply {
            Resp::Error(e) => Err(command_error(lua, e)),
            other => Ok(resp_to_lua(lua, other, self.resp3)),
        }
    }
}

impl Host for Run<'_> {
    fn call(&mut self, lua: &mut Lua, id: u32, args: &[Value], rets: &mut Vec<Value>) -> Result<(), Value> {
        let wrong = b"ERR wrong number or type of arguments";
        match id {
            F_CALL => rets.push(self.command(lua, args)?),
            F_PCALL => match self.command(lua, args) {
                Ok(v) | Err(v) => rets.push(v),
            },
            F_ERROR_REPLY => match args {
                [v @ Value::Str(_)] => {
                    let b = lua.to_bytes(*v).unwrap_or_default();
                    // A leading dash is dropped; a message of one word gets
                    // the generic code.
                    let text = b.strip_prefix(b"-").unwrap_or(&b);
                    let mut msg = Vec::new();
                    if !text.contains(&b' ') {
                        msg.extend_from_slice(b"ERR ");
                    }
                    msg.extend_from_slice(text);
                    rets.push(error_table(lua, &msg));
                }
                _ => rets.push(error_table(lua, wrong)),
            },
            F_STATUS_REPLY => match args {
                [v @ Value::Str(_)] => {
                    let b = lua.to_bytes(*v).unwrap_or_default();
                    rets.push(status_table(lua, &b));
                }
                _ => rets.push(error_table(lua, wrong)),
            },
            F_SHA1HEX => {
                if args.len() != 1 {
                    return Err(error_table(lua, b"ERR wrong number of arguments"));
                }
                let data = match args[0] {
                    Value::Str(_) => lua.to_bytes(args[0]).unwrap_or_default(),
                    Value::Num(n) => Bytes::from(number::fmt_number(n)),
                    _ => Bytes::new(),
                };
                rets.push(lua.new_string(hex(&sha1(&data)).as_bytes()));
            }
            F_LOG => {
                if args.len() < 2 {
                    return Err(error_table(lua, b"ERR redis.log() requires two arguments or more."));
                }
                let level = match args[0] {
                    Value::Num(n) => n,
                    Value::Str(_) => match lua.as_bytes(args[0]).and_then(number::str2d) {
                        Some(n) => n,
                        None => return Err(error_table(lua, b"ERR First argument must be a number (log level).")),
                    },
                    _ => return Err(error_table(lua, b"ERR First argument must be a number (log level).")),
                };
                // The level is kept in a C `int` and that is what is checked.
                if !(0..=3).contains(&number::to_i32(level)) {
                    return Err(error_table(lua, b"ERR Invalid log level."));
                }
                let mut line = Vec::new();
                for a in &args[1..] {
                    if let Value::Str(_) | Value::Num(_) = a {
                        line.extend_from_slice(&lua.display(*a));
                    }
                }
                tracing::info!(target: "script", "{}", String::from_utf8_lossy(&line));
            }
            F_SETRESP => {
                if args.len() != 1 {
                    return Err(error_table(lua, b"ERR redis.setresp() requires one argument."));
                }
                let n = match args[0] {
                    Value::Num(n) => n,
                    Value::Str(_) => lua.as_bytes(args[0]).and_then(number::str2d).unwrap_or(0.0),
                    _ => 0.0,
                };
                // The version is kept in a C `int`: 2.5 is 2.
                let n = number::to_i32(n);
                if n != 2 && n != 3 {
                    return Err(error_table(lua, b"ERR RESP version must be 2 or 3."));
                }
                self.resp3 = n == 3;
            }
            F_SET_REPL => {
                if args.len() != 1 {
                    return Err(error_table(lua, b"ERR redis.set_repl() requires one argument."));
                }
                let n = match args[0] {
                    Value::Num(n) => n,
                    Value::Str(_) => lua.as_bytes(args[0]).and_then(number::str2d).unwrap_or(0.0),
                    _ => 0.0,
                };
                // The flags are kept in a C `int` of which only the two
                // lowest bits may be set.
                if number::to_i32(n) & !3 != 0 {
                    return Err(error_table(lua, b"ERR Invalid replication flags. Use REPL_AOF, REPL_REPLICA, REPL_ALL or REPL_NONE."));
                }
            }
            F_REPLICATE_COMMANDS => rets.push(Value::Bool(true)),
            F_BREAKPOINT => rets.push(Value::Bool(false)),
            F_DEBUG => {}
            F_REGISTER_FUNCTION => match self.registering.as_deref_mut() {
                Some(registered) => super::functions::register(lua, args, registered)?,
                None => {
                    return Err(error_table(lua, b"ERR redis.register_function can only be called on FUNCTION LOAD command"))
                }
            },
            F_ACL_CHECK_CMD => {
                if args.is_empty() {
                    return Err(error_table(lua, b"ERR Please specify at least one argument for this redis lib call"));
                }
                let mut owned: Vec<Bytes> = Vec::with_capacity(args.len());
                for a in args {
                    match a {
                        Value::Str(_) => owned.push(lua.to_bytes(*a).unwrap_or_default()),
                        Value::Num(n) => owned.push(Bytes::from(number_argument(*n))),
                        _ => {
                            return Err(error_table(lua, b"ERR Lua redis lib command arguments must be strings or integers"))
                        }
                    }
                }
                match self.host.permitted(&owned) {
                    Ok(allowed) => rets.push(Value::Bool(allowed)),
                    Err(message) => return Err(error_table(lua, message.as_bytes())),
                }
            }
            _ => {}
        }
        Ok(())
    }

    /// The clock and the kill switch.
    ///
    /// A kill is an error the script can catch, as on the reference, which
    /// from then on raises it again each time the script comes to another
    /// line: when a function is entered, on a jump backwards, and when the
    /// instruction about to run is of another line than the one before it
    /// (Lua's line hook). So from the kill on this is called before every
    /// instruction, and tells those three apart by where each function on
    /// the call stack was the last time.
    fn tick(&mut self, lua: &mut Lua) -> HookAction {
        if let Some(seen) = &mut self.killed {
            let places = lua.places();
            let top = places.len() - 1;
            let event = match (places[top], seen.get(top).copied().flatten()) {
                (Some((pc, line)), Some((last_pc, last_line))) => pc <= last_pc || line != last_line,
                (Some(_), None) => true,
                (None, _) => false,
            };
            *seen = places;
            return if event { HookAction::Error(error_table(lua, KILLED)) } else { HookAction::Continue };
        }
        if self.kill.load(Ordering::Relaxed) || self.host.killed() {
            self.killed = Some(lua.places());
            lua.set_hook(1);
            return HookAction::Error(error_table(lua, KILLED));
        }
        if self.deadline.is_some_and(|d| Instant::now() >= d) {
            self.stopped = Some(self.late);
        }
        match self.stopped {
            Some(msg) => HookAction::Abort(lua.new_string(msg.as_bytes())),
            None => HookAction::Continue,
        }
    }
}

/// A read-only `redis` table with the fields `order` names, which `pairs`
/// walks in that order: the functions of this module, the levels of
/// `redis.log`, the replication flags and the version.
pub(super) fn redis_table(lua: &mut Lua, order: &[&str]) -> TableId {
    let redis = lua.new_table(0, order.len());
    let funcs: &[(&str, u32)] = &[
        ("call", F_CALL),
        ("pcall", F_PCALL),
        ("error_reply", F_ERROR_REPLY),
        ("status_reply", F_STATUS_REPLY),
        ("sha1hex", F_SHA1HEX),
        ("log", F_LOG),
        ("setresp", F_SETRESP),
        ("set_repl", F_SET_REPL),
        ("replicate_commands", F_REPLICATE_COMMANDS),
        ("breakpoint", F_BREAKPOINT),
        ("debug", F_DEBUG),
        ("acl_check_cmd", F_ACL_CHECK_CMD),
        ("register_function", F_REGISTER_FUNCTION),
    ];
    for (name, id) in funcs {
        if order.contains(name) {
            let f = lua.host_function(*id);
            lua.raw_set_str(redis, name, f);
        }
    }
    let numbers: &[(&str, f64)] = &[
        ("LOG_DEBUG", 0.0),
        ("LOG_VERBOSE", 1.0),
        ("LOG_NOTICE", 2.0),
        ("LOG_WARNING", 3.0),
        ("REPL_NONE", 0.0),
        ("REPL_AOF", 1.0),
        ("REPL_SLAVE", 2.0),
        ("REPL_REPLICA", 2.0),
        ("REPL_ALL", 3.0),
        ("REDIS_VERSION_NUM", 527362.0),
    ];
    for (name, n) in numbers {
        if order.contains(name) {
            lua.raw_set_str(redis, name, Value::Num(*n));
        }
    }
    if order.contains(&"REDIS_VERSION") {
        let version = lua.new_string(b"8.12.2");
        lua.raw_set_str(redis, "REDIS_VERSION", version);
    }
    lua.set_iteration_order(redis, order);
    lua.set_readonly(redis, true);
    redis
}

/// The reply for a script or a function that failed: the message, then
/// what failed (`label`: a script's SHA-1 in hexadecimal, a function's
/// name) and the line that raised it.
pub(super) fn error_reply(lua: &mut Lua, label: &[u8], e: &ScriptError) -> Resp {
    if e.aborted {
        return Resp::Error(lua.display(e.value));
    }
    let mut msg = error_message(lua, e);
    if let Some((source, line)) = &e.position {
        msg.extend_from_slice(b" script: ");
        msg.extend_from_slice(label);
        msg.extend_from_slice(b", on ");
        msg.extend_from_slice(source);
        msg.extend_from_slice(format!(":{}.", line).as_bytes());
    }
    Resp::Error(one_line(&msg))
}

/// What an error a script raised says: the `err` of an error table, and
/// anything else behind the generic code.
pub(super) fn error_message(lua: &mut Lua, e: &ScriptError) -> Vec<u8> {
    match e.value {
        Value::Table(t) => match lua.raw_get_str(t, "err") {
            v @ (Value::Str(_) | Value::Num(_)) => lua.display(v).to_vec(),
            _ => b"ERR unknown error".to_vec(),
        },
        other => {
            let mut m = b"ERR ".to_vec();
            m.extend_from_slice(&lua.display(other));
            m
        }
    }
}

impl ScriptEnv {
    /// A fresh interpreter with the sandbox and the `redis` table.
    pub fn new() -> ScriptEnv {
        let mut lua = Lua::new();
        let redis = redis_table(&mut lua, REDIS_ORDER);
        lua.set_global("redis", Value::Table(redis));
        ScriptEnv { lua, scripts: HashMap::new(), recent: Recent::new(), limits: Limits::default(), kill: Arc::new(AtomicBool::new(false)) }
    }

    /// The interpreter, for what this type has no method for.
    pub fn lua(&mut self) -> &mut Lua {
        &mut self.lua
    }

    /// Sets what a script may use from now on.
    pub fn set_limits(&mut self, limits: Limits) {
        self.lua.set_memory_limit(limits.memory);
        self.lua.set_hook(limits.check_every.unwrap_or(0));
        self.limits = limits;
    }

    /// A flag another thread can set to stop the running script. It is
    /// looked at every `check_every` instructions and stays set until
    /// cleared.
    pub fn kill_switch(&self) -> Arc<AtomicBool> {
        self.kill.clone()
    }

    /// Bytes the interpreter holds.
    pub fn used_memory(&self) -> usize {
        self.lua.memory_used()
    }

    /// How many scripts are compiled and kept.
    pub fn cached_scripts(&self) -> usize {
        self.scripts.len()
    }

    /// Forgets every compiled script (`SCRIPT FLUSH`).
    pub fn flush(&mut self) {
        for (_, kept) in self.scripts.drain() {
            self.lua.unpin(kept.pin);
        }
        self.recent.clear();
    }

    /// Compiles and keeps a script (`SCRIPT LOAD`). The error is the reply
    /// to send. The script stays until a flush, unless `EVAL` compiled it
    /// before: then it is known already and nothing changes for it, which
    /// is what the reference does.
    pub fn load(&mut self, script: &[u8]) -> Result<[u8; 20], Resp> {
        self.keep(script, false)
    }

    /// Finds the script, or compiles and keeps it: among the scripts of
    /// `EVAL` (`recent`), of which only so many stay, or for good. A script
    /// that does not compile pushes nothing out.
    fn keep(&mut self, script: &[u8], recent: bool) -> Result<[u8; 20], Resp> {
        let sha = sha1(script);
        if self.scripts.contains_key(&sha) {
            return Ok(sha);
        }
        let (flags, from) = match shebang(script) {
            Ok(found) => found,
            Err(message) => return Err(Resp::Error(one_line(format!("ERR {message}").as_bytes()))),
        };
        let f = match self.lua.load(&script[from..], b"@user_script") {
            Ok(f) => f,
            Err(msg) => {
                let mut e = b"ERR Error compiling script (new function): ".to_vec();
                e.extend_from_slice(&msg);
                return Err(Resp::Error(one_line(&e)));
            }
        };
        let pin = self.lua.pin(f);
        let place = if recent {
            while self.recent.len >= EVAL_SCRIPTS {
                let Some(old) = self.recent.take_oldest() else { break };
                if let Some(kept) = self.scripts.remove(&old) {
                    // Its function is garbage from here on, and the next
                    // collection takes it.
                    self.lua.unpin(kept.pin);
                }
            }
            Some(self.recent.add(sha))
        } else {
            None
        };
        self.scripts.insert(sha, Kept { pin, place, flags });
        Ok(sha)
    }

    /// The function of a kept script that is about to run, which makes it
    /// the script run most lately.
    fn function(&mut self, sha: &[u8; 20]) -> Option<Value> {
        let kept = self.scripts.get(sha)?;
        if let Some(place) = kept.place {
            self.recent.touch(place);
        }
        Some(self.lua.pinned(kept.pin))
    }

    /// Whether a script with this SHA-1 is kept (`SCRIPT EXISTS`).
    pub fn exists(&self, sha: &[u8; 20]) -> bool {
        self.scripts.contains_key(sha)
    }

    /// Finds the script `EVAL` was given, or compiles and keeps it as one
    /// of the scripts `EVAL` compiled. The error is the reply to send.
    pub fn prepare(&mut self, script: &[u8]) -> Result<[u8; 20], Resp> {
        self.keep(script, true)
    }

    /// The flags of a kept script; `None` when there is none.
    pub fn flags(&self, sha: &[u8; 20]) -> Option<Flags> {
        self.scripts.get(sha).map(|kept| kept.flags)
    }

    /// Runs a script (`EVAL`). `resp3` says which protocol the caller
    /// speaks; `call` runs a command for `redis.call`, its name first.
    pub fn eval<K: AsRef<[u8]>, A: AsRef<[u8]>>(
        &mut self,
        script: &[u8],
        keys: &[K],
        args: &[A],
        resp3: bool,
        call: &mut dyn FnMut(&[&[u8]]) -> Resp,
    ) -> Resp {
        match self.keep(script, true) {
            Ok(sha) => self.eval_sha(&sha, keys, args, resp3, call).unwrap_or(Resp::Null),
            Err(e) => e,
        }
    }

    /// Runs a kept script (`EVALSHA`); `None` when there is none.
    pub fn eval_sha<K: AsRef<[u8]>, A: AsRef<[u8]>>(
        &mut self,
        sha: &[u8; 20],
        keys: &[K],
        args: &[A],
        resp3: bool,
        call: &mut dyn FnMut(&[&[u8]]) -> Resp,
    ) -> Option<Resp> {
        let f = self.function(sha)?;
        let keys: Vec<Bytes> = keys.iter().map(|k| Bytes::copy_from_slice(k.as_ref())).collect();
        let args: Vec<Bytes> = args.iter().map(|a| Bytes::copy_from_slice(a.as_ref())).collect();
        Some(self.run(sha, f, &keys, &args, resp3, &mut ByClosure(call)))
    }

    /// Like [`ScriptEnv::eval_sha`] with the keys and arguments already
    /// held as `Bytes`, which the script then shares instead of copying.
    pub fn eval_sha_bytes(&mut self, sha: &[u8; 20], keys: &[Bytes], args: &[Bytes], resp3: bool, call: &mut dyn FnMut(&[&[u8]]) -> Resp) -> Option<Resp> {
        let f = self.function(sha)?;
        Some(self.run(sha, f, keys, args, resp3, &mut ByClosure(call)))
    }

    /// Runs a kept script for `host`, which is given the commands the
    /// script calls as they are, and is asked whether the script has been
    /// killed; `None` when there is no such script.
    pub fn run_sha(&mut self, sha: &[u8; 20], keys: &[Bytes], args: &[Bytes], resp3: bool, host: &mut dyn ScriptHost) -> Option<Resp> {
        let f = self.function(sha)?;
        Some(self.run(sha, f, keys, args, resp3, host))
    }

    fn run(&mut self, sha: &[u8; 20], f: Value, keys: &[Bytes], args: &[Bytes], resp3: bool, host: &mut dyn ScriptHost) -> Resp {
        self.lua.set_keys_argv(keys, args);
        let mut run = Run::new(host, &self.kill);
        run.deadline = self.limits.time.map(|t| Instant::now() + t);
        let result = self.lua.call(&mut run, f, &[]);
        let script3 = run.resp3;
        if run.killed.is_some() {
            // The kill made the hook run before every instruction.
            self.lua.set_hook(self.limits.check_every.unwrap_or(0));
        }
        match result {
            Ok(values) => {
                let v = values.first().copied().unwrap_or(Value::Nil);
                match lua_to_resp(&mut self.lua, v, script3, resp3, 0) {
                    Ok(r) | Err(r) => r,
                }
            }
            Err(e) => error_reply(&mut self.lua, hex(sha).as_bytes(), &e),
        }
    }
}
