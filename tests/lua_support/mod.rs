//! Shared by the Lua tests: running a snippet in Cachyon's interpreter,
//! running it with `EVAL` on a reference Redis, and bringing both results
//! to one textual form so they can be compared directly.
//!
//! The text form of a reply:
//!
//! | reply            | text                                  |
//! |------------------|---------------------------------------|
//! | integer          | `:42`                                 |
//! | bulk string      | `$text`, bytes outside printable ASCII as `\xHH`, `\` as `\\` |
//! | null             | `_`                                   |
//! | status           | `+OK`                                 |
//! | error            | `-ERR message`                        |
//! | array            | `[a, b, c]`                           |
//!
//! The SHA1 Redis puts into a failed script's error (`script: <40 hex>`) is
//! replaced by `script: SHA` on both sides.

#![allow(dead_code)]

use std::io::{BufRead, BufReader, Read, Write};
use std::net::TcpStream;
use std::time::Duration;

use bytes::Bytes;
use cachyon::lua::{Host, Lua, ScriptError, TableId, Value};

/// A RESP2 reply.
#[derive(Debug, Clone, PartialEq)]
pub enum Reply {
    Int(i64),
    Bulk(Vec<u8>),
    Null,
    Status(Vec<u8>),
    Error(Vec<u8>),
    Array(Vec<Reply>),
}

fn escape(out: &mut String, b: &[u8]) {
    for &c in b {
        match c {
            b'\\' => out.push_str("\\\\"),
            0x20..=0x7e => out.push(c as char),
            _ => out.push_str(&format!("\\x{:02x}", c)),
        }
    }
}

/// Replaces the script's SHA1 in an error message.
fn mask_sha(b: &[u8]) -> Vec<u8> {
    let key = b"script: ";
    let mut out = Vec::new();
    let mut i = 0;
    while i < b.len() {
        if b[i..].starts_with(key) && b.len() >= i + key.len() + 40 && b[i + key.len()..i + key.len() + 40].iter().all(|c| c.is_ascii_hexdigit()) {
            out.extend_from_slice(b"script: SHA");
            i += key.len() + 40;
        } else {
            out.push(b[i]);
            i += 1;
        }
    }
    out
}

impl Reply {
    pub fn text(&self) -> String {
        let mut s = String::new();
        self.write(&mut s);
        s
    }

    fn write(&self, out: &mut String) {
        match self {
            Reply::Int(i) => out.push_str(&format!(":{}", i)),
            Reply::Bulk(b) => {
                out.push('$');
                escape(out, b);
            }
            Reply::Null => out.push('_'),
            Reply::Status(b) => {
                out.push('+');
                escape(out, b);
            }
            Reply::Error(b) => {
                out.push('-');
                escape(out, &mask_sha(b));
            }
            Reply::Array(items) => {
                out.push('[');
                for (i, r) in items.iter().enumerate() {
                    if i > 0 {
                        out.push_str(", ");
                    }
                    r.write(out);
                }
                out.push(']');
            }
        }
    }
}

/// Redis's conversion of a script's return value to a RESP2 reply: a number
/// is truncated to an integer (by a C cast, so a NaN or a number too large
/// becomes what the processor makes of it), `true` is 1, `false` and `nil`
/// are null, a table with a string `err` or `ok` field is an error or
/// status, any other table is the array of its elements up to the first nil.
pub fn to_reply(lua: &Lua, v: Value, depth: usize) -> Reply {
    match v {
        Value::Num(n) => Reply::Int(cachyon::lua::reply_integer(n)),
        Value::Str(_) => Reply::Bulk(lua.as_bytes(v).unwrap_or_default().to_vec()),
        Value::Bool(true) => Reply::Int(1),
        Value::Bool(false) | Value::Nil => Reply::Null,
        Value::Table(t) => {
            if depth > 100 {
                return Reply::Error(b"ERR reached lua stack limit".to_vec());
            }
            if let Some(e) = field(lua, t, b"err") {
                return Reply::Error(e);
            }
            if let Some(s) = field(lua, t, b"ok") {
                return Reply::Status(s);
            }
            let mut items = Vec::new();
            let mut i = 1;
            loop {
                let x = lua.raw_geti(t, i);
                if x.is_nil() {
                    break;
                }
                items.push(to_reply(lua, x, depth + 1));
                i += 1;
            }
            Reply::Array(items)
        }
        _ => Reply::Null,
    }
}

/// The string field `name` of a table, found by walking it (the public API
/// needs `&mut` to intern a name, and this conversion only reads).
fn field(lua: &Lua, t: TableId, name: &[u8]) -> Option<Vec<u8>> {
    let mut k = Value::Nil;
    while let Some((key, val)) = lua.next(t, k) {
        if lua.as_bytes(key) == Some(name) {
            return lua.as_bytes(val).map(|b| b.to_vec());
        }
        k = key;
    }
    None
}

/// The host of the tests: the few `redis.*` functions that need no server.
pub struct TestHost {
    /// When set, the hook aborts the script after this many ticks.
    pub abort_after: Option<u32>,
    pub ticks: u32,
}

impl TestHost {
    pub fn new() -> TestHost {
        TestHost { abort_after: None, ticks: 0 }
    }
}

pub const H_ERROR_REPLY: u32 = 1;
pub const H_STATUS_REPLY: u32 = 2;

impl Host for TestHost {
    fn call(&mut self, lua: &mut Lua, id: u32, args: &[Value], rets: &mut Vec<Value>) -> Result<(), Value> {
        let name = match id {
            H_ERROR_REPLY => "err",
            H_STATUS_REPLY => "ok",
            _ => return Err(lua.new_string(b"unknown host function")),
        };
        let arg = args.first().copied().unwrap_or(Value::Nil);
        if args.len() != 1 || lua.as_bytes(arg).is_none() {
            // Redis's own message, raised as a plain Lua error.
            return Err(lua.new_string(b"wrong number or type of arguments"));
        }
        let t = lua.new_table(0, 1);
        lua.raw_set_str(t, name, arg);
        rets.push(Value::Table(t));
        Ok(())
    }

    fn tick(&mut self, lua: &mut Lua) -> cachyon::lua::HookAction {
        self.ticks += 1;
        match self.abort_after {
            Some(n) if self.ticks >= n => cachyon::lua::HookAction::Abort(lua.new_string(b"aborted")),
            _ => cachyon::lua::HookAction::Continue,
        }
    }
}

/// A fresh interpreter set up like the reference's as far as the tests go:
/// a `redis` table with `error_reply` and `status_reply`.
pub fn new_lua() -> Lua {
    let mut lua = Lua::new();
    let redis = lua.new_table(0, 2);
    let f = lua.host_function(H_ERROR_REPLY);
    lua.raw_set_str(redis, "error_reply", f);
    let f = lua.host_function(H_STATUS_REPLY);
    lua.raw_set_str(redis, "status_reply", f);
    lua.set_readonly(redis, true);
    lua.set_global("redis", Value::Table(redis));
    lua
}

/// Runs `script` as `EVAL script 0` would and gives the reply Redis would
/// send.
pub fn run_local(lua: &mut Lua, script: &[u8], keys: &[Bytes], argv: &[Bytes]) -> Reply {
    let f = match lua.load(script, b"@user_script") {
        Ok(f) => f,
        Err(msg) => {
            let mut m = b"ERR Error compiling script (new function): ".to_vec();
            m.extend_from_slice(&msg);
            return Reply::Error(m);
        }
    };
    lua.set_keys_argv(keys, argv);
    let mut host = TestHost::new();
    match lua.call(&mut host, f, &[]) {
        Ok(rets) => match rets.first() {
            Some(v) => to_reply(lua, *v, 0),
            None => Reply::Null,
        },
        Err(e) => error_reply(lua, &e),
    }
}

/// The error reply Redis builds from a failed script: the message, then
/// the script's identity and the place the error was raised.
pub fn error_reply(lua: &mut Lua, e: &ScriptError) -> Reply {
    let mut msg: Vec<u8> = match e.value {
        Value::Table(t) => match field(lua, t, b"err") {
            Some(m) => m,
            None => b"ERR unknown error".to_vec(),
        },
        Value::Str(_) => {
            let b = lua.as_bytes(e.value).unwrap_or_default();
            let mut m = b"ERR ".to_vec();
            m.extend_from_slice(b);
            m
        }
        other => {
            let mut m = b"ERR ".to_vec();
            m.extend_from_slice(&lua.display(other));
            m
        }
    };
    if let Some((source, line)) = &e.position {
        msg.extend_from_slice(b" script: SHA, on ");
        msg.extend_from_slice(source);
        msg.extend_from_slice(format!(":{}.", line).as_bytes());
    }
    Reply::Error(msg)
}

/// A connection to the reference Redis.
pub struct Reference {
    stream: BufReader<TcpStream>,
}

impl Reference {
    /// Connects to the address in `CACHYON_COMPAT_REDIS`, if it is set.
    /// Panics when it is set but nothing answers there.
    pub fn from_env() -> Option<Reference> {
        let addr = std::env::var("CACHYON_COMPAT_REDIS").ok()?;
        let stream = TcpStream::connect(&addr).unwrap_or_else(|e| panic!("reference Redis at {}: {}", addr, e));
        stream.set_read_timeout(Some(Duration::from_secs(20))).unwrap();
        stream.set_write_timeout(Some(Duration::from_secs(20))).unwrap();
        Some(Reference { stream: BufReader::new(stream) })
    }

    pub fn command(&mut self, args: &[&[u8]]) -> Reply {
        let mut out = format!("*{}\r\n", args.len()).into_bytes();
        for a in args {
            out.extend_from_slice(format!("${}\r\n", a.len()).as_bytes());
            out.extend_from_slice(a);
            out.extend_from_slice(b"\r\n");
        }
        self.stream.get_mut().write_all(&out).expect("write to the reference");
        self.read()
    }

    fn line(&mut self) -> Vec<u8> {
        let mut l = Vec::new();
        self.stream.read_until(b'\n', &mut l).expect("the reference answers in time");
        assert!(l.ends_with(b"\r\n"), "the reference closed the connection");
        l.truncate(l.len() - 2);
        l
    }

    fn read(&mut self) -> Reply {
        let l = self.line();
        let rest = &l[1..];
        let num = || -> i64 { std::str::from_utf8(rest).unwrap().parse().unwrap() };
        match l[0] {
            b'+' => Reply::Status(rest.to_vec()),
            b'-' => Reply::Error(rest.to_vec()),
            b':' => Reply::Int(num()),
            b'$' => {
                let n = num();
                if n < 0 {
                    return Reply::Null;
                }
                let mut buf = vec![0u8; n as usize + 2];
                self.stream.read_exact(&mut buf).expect("the reference answers in time");
                buf.truncate(n as usize);
                Reply::Bulk(buf)
            }
            b'*' => {
                let n = num();
                if n < 0 {
                    return Reply::Null;
                }
                Reply::Array((0..n).map(|_| self.read()).collect())
            }
            other => panic!("unexpected reply type {:?}", other as char),
        }
    }

    /// `EVAL script numkeys keys... argv...`.
    pub fn eval(&mut self, script: &[u8], keys: &[Bytes], argv: &[Bytes]) -> Reply {
        let nk = keys.len().to_string();
        let mut args: Vec<&[u8]> = vec![b"EVAL", script, nk.as_bytes()];
        for k in keys {
            args.push(k);
        }
        for a in argv {
            args.push(a);
        }
        self.command(&args)
    }
}

/// Runs `f` on a thread with the stack the interpreter asks for, which is
/// enough for the deepest recursion it allows, in a debug build too.
pub fn with_big_stack<T: Send + 'static>(f: impl FnOnce() -> T + Send + 'static) -> T {
    std::thread::Builder::new().stack_size(cachyon::lua::STACK_NEEDED).spawn(f).expect("spawn").join().expect("the test thread panicked")
}
