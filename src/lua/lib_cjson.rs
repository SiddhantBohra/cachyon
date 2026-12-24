//! The `cjson` library: JSON encoding and decoding as the reference's
//! bundled encoder does them, quirks included.
//!
//! Each instance (`cjson` itself and whatever `cjson.new()` returns) has
//! its own settings. They live in a small Lua table that every function of
//! the instance holds as an upvalue.

use super::lib_base::upvalue;
use super::number::{self, Spec};
use super::state::Lua;
use super::value::{TableId, Value};
use super::vm::{Ctl, NativeFn, Vm, R};

const ORDER: &[&str] = &[
    "decode_array_with_array_mt",
    "_NAME",
    "encode",
    "decode_max_depth",
    "_VERSION",
    "decode_invalid_numbers",
    "encode_keep_buffer",
    "null",
    "encode_number_precision",
    "new",
    "encode_max_depth",
    "encode_invalid_numbers",
    "decode",
    "encode_sparse_array",
];

// Slots of the settings table.
const SPARSE_CONVERT: i32 = 1;
const SPARSE_RATIO: i32 = 2;
const SPARSE_SAFE: i32 = 3;
const ENCODE_MAX_DEPTH: i32 = 4;
const DECODE_MAX_DEPTH: i32 = 5;
const ENCODE_INVALID: i32 = 6;
const DECODE_INVALID: i32 = 7;
const KEEP_BUFFER: i32 = 8;
const PRECISION: i32 = 9;
const ARRAY_MT: i32 = 10;

pub(crate) fn open(l: &mut Lua) {
    let t = new_instance(l);
    l.set_readonly(t, true);
    l.set_global("cjson", Value::Table(t));
}

/// A library table with default settings.
fn new_instance(l: &mut Lua) -> TableId {
    let cfg = l.new_table(10, 0);
    let defaults = [
        (SPARSE_CONVERT, 0.0),
        (SPARSE_RATIO, 2.0),
        (SPARSE_SAFE, 10.0),
        (ENCODE_MAX_DEPTH, 1000.0),
        (DECODE_MAX_DEPTH, 1000.0),
        (ENCODE_INVALID, 0.0),
        (DECODE_INVALID, 1.0),
        (KEEP_BUFFER, 1.0),
        (PRECISION, 14.0),
        (ARRAY_MT, 0.0),
    ];
    for (k, v) in defaults {
        l.raw_seti(cfg, k, Value::Num(v));
    }
    let funcs: &[(&str, NativeFn)] = &[
        ("encode", json_encode),
        ("decode", json_decode),
        ("encode_sparse_array", cfg_sparse_array),
        ("encode_max_depth", cfg_encode_max_depth),
        ("decode_max_depth", cfg_decode_max_depth),
        ("encode_number_precision", cfg_precision),
        ("encode_keep_buffer", cfg_keep_buffer),
        ("encode_invalid_numbers", cfg_encode_invalid),
        ("decode_invalid_numbers", cfg_decode_invalid),
        ("decode_array_with_array_mt", cfg_array_mt),
        ("new", json_new),
    ];
    let t = l.new_table(0, ORDER.len());
    for (name, f) in funcs {
        let v = l.native_with(*f, vec![Value::Table(cfg)]);
        l.raw_set_str(t, name, v);
    }
    l.raw_set_str(t, "null", Value::LightUd(0));
    let name = l.new_string(b"cjson");
    l.raw_set_str(t, "_NAME", name);
    let version = l.new_string(b"2.1.0");
    l.raw_set_str(t, "_VERSION", version);
    l.set_iteration_order(t, ORDER);
    t
}

fn cfg_table(vm: &Vm) -> TableId {
    match upvalue(vm, 0) {
        Value::Table(t) => t,
        _ => unreachable!("a cjson function holds its settings"),
    }
}

/// Is `t` marked as an array by its metatable? Decoding can mark the
/// arrays it makes so that an empty one is written back as `[]`.
fn is_marked_array(l: &mut Lua, t: TableId) -> bool {
    match l.t(t).meta {
        Some(m) => !matches!(l.raw_get_str(m, "__is_cjson_array"), Value::Nil | Value::Bool(false)),
        None => false,
    }
}

fn cfg_get(vm: &Vm, slot: i32) -> i64 {
    match vm.l.t(cfg_table(vm)).get_int(slot) {
        // A setting: a whole number this library stored.
        Value::Num(n) => n as i64,
        _ => 0,
    }
}

fn cfg_set(vm: &mut Vm, slot: i32, v: i64) {
    let t = cfg_table(vm);
    vm.l.raw_seti(t, slot, Value::Num(v as f64));
}

fn json_new(vm: &mut Vm) -> R<usize> {
    let t = new_instance(vm.l);
    vm.push(Value::Table(t));
    Ok(1)
}

// ----- settings -----

fn arg_init(vm: &mut Vm, args: usize) -> R<()> {
    if vm.nargs() > args {
        return Err(vm.arg_error(args + 1, "found too many arguments"));
    }
    // Missing arguments become nil.
    vm.settop(args);
    Ok(())
}

/// An integer setting: sets it when an argument is given, returns it.
fn integer_option(vm: &mut Vm, idx: usize, slot: i32, min: i64, max: i64) -> R<()> {
    if !vm.arg(idx).is_nil() {
        // The reference keeps the integer in an `int` before it looks at
        // the range: only the low 32 bits count.
        let v = vm.check_i32(idx)? as i64;
        if !(min <= v && v <= max) {
            // The reference blames the first argument whichever it was.
            let m = format!("expected integer between {} and {}", min, max);
            return Err(vm.arg_error(1, &m));
        }
        cfg_set(vm, slot, v);
    }
    let v = cfg_get(vm, slot);
    vm.push(Value::Num(v as f64));
    Ok(())
}

/// An on/off setting, or one with named choices where `on` is choice 1.
fn enum_option(vm: &mut Vm, idx: usize, slot: i32, options: &[&str]) -> R<()> {
    let a = vm.arg(idx);
    if !a.is_nil() {
        let v = if let Value::Bool(b) = a {
            b as i64
        } else {
            let s = vm.check_str(idx)?;
            let name = vm.l.s(s).to_vec();
            match options.iter().position(|o| o.as_bytes() == &name[..]) {
                Some(p) => p as i64,
                None => {
                    let mut m = b"invalid option '".to_vec();
                    m.extend_from_slice(&name);
                    m.push(b'\'');
                    return Err(vm.arg_error_b(idx, &m));
                }
            }
        };
        cfg_set(vm, slot, v);
    }
    let v = cfg_get(vm, slot);
    if v == 0 || v == 1 {
        vm.push(Value::Bool(v == 1));
    } else {
        vm.push_str(options[v as usize].as_bytes());
    }
    Ok(())
}

const ON_OFF: &[&str] = &["off", "on"];

fn cfg_sparse_array(vm: &mut Vm) -> R<usize> {
    arg_init(vm, 3)?;
    enum_option(vm, 1, SPARSE_CONVERT, ON_OFF)?;
    integer_option(vm, 2, SPARSE_RATIO, 0, i32::MAX as i64)?;
    integer_option(vm, 3, SPARSE_SAFE, 0, i32::MAX as i64)?;
    Ok(3)
}

fn cfg_encode_max_depth(vm: &mut Vm) -> R<usize> {
    arg_init(vm, 1)?;
    integer_option(vm, 1, ENCODE_MAX_DEPTH, 1, i32::MAX as i64)?;
    Ok(1)
}

fn cfg_decode_max_depth(vm: &mut Vm) -> R<usize> {
    arg_init(vm, 1)?;
    integer_option(vm, 1, DECODE_MAX_DEPTH, 1, i32::MAX as i64)?;
    Ok(1)
}

fn cfg_precision(vm: &mut Vm) -> R<usize> {
    arg_init(vm, 1)?;
    integer_option(vm, 1, PRECISION, 1, 14)?;
    Ok(1)
}

fn cfg_keep_buffer(vm: &mut Vm) -> R<usize> {
    arg_init(vm, 1)?;
    enum_option(vm, 1, KEEP_BUFFER, ON_OFF)?;
    Ok(1)
}

fn cfg_encode_invalid(vm: &mut Vm) -> R<usize> {
    arg_init(vm, 1)?;
    enum_option(vm, 1, ENCODE_INVALID, &["off", "on", "null"])?;
    Ok(1)
}

fn cfg_decode_invalid(vm: &mut Vm) -> R<usize> {
    arg_init(vm, 1)?;
    enum_option(vm, 1, DECODE_INVALID, ON_OFF)?;
    Ok(1)
}

fn cfg_array_mt(vm: &mut Vm) -> R<usize> {
    arg_init(vm, 1)?;
    enum_option(vm, 1, ARRAY_MT, ON_OFF)?;
    Ok(1)
}

// ----- encoding -----

struct Encoder {
    sparse_convert: bool,
    sparse_ratio: i64,
    sparse_safe: i64,
    max_depth: i64,
    invalid: i64,
    precision: usize,
    out: Vec<u8>,
}

fn encode_exception(vm: &mut Vm, v: Value, reason: &str) -> Ctl {
    vm.lib_err(&format!("Cannot serialise {}: {}", v.type_name(), reason))
}

fn append_string(out: &mut Vec<u8>, s: &[u8]) {
    out.push(b'"');
    for &c in s {
        match c {
            8 => out.extend_from_slice(b"\\b"),
            9 => out.extend_from_slice(b"\\t"),
            10 => out.extend_from_slice(b"\\n"),
            12 => out.extend_from_slice(b"\\f"),
            13 => out.extend_from_slice(b"\\r"),
            b'"' => out.extend_from_slice(b"\\\""),
            b'\\' => out.extend_from_slice(b"\\\\"),
            b'/' => out.extend_from_slice(b"\\/"),
            0..=31 | 127 => out.extend_from_slice(format!("\\u{:04x}", c).as_bytes()),
            _ => out.push(c),
        }
    }
    out.push(b'"');
}

/// What is being written at one level of nesting.
enum Frame {
    /// An array: the table, the next index and its length.
    Arr(TableId, i64, i64),
    /// An object: the table and the key last written.
    Obj(TableId, Value, bool),
}

impl Encoder {
    fn append_number(&mut self, vm: &mut Vm, v: Value, n: f64) -> R<()> {
        if self.invalid == 0 {
            if n.is_infinite() || n.is_nan() {
                return Err(encode_exception(vm, v, "must not be NaN or Inf"));
            }
        } else if self.invalid == 1 {
            if n.is_nan() {
                self.out.extend_from_slice(b"nan");
                return Ok(());
            }
        } else if n.is_infinite() || n.is_nan() {
            self.out.extend_from_slice(b"null");
            return Ok(());
        }
        let spec = Spec { prec: Some(self.precision), ..Spec::default() };
        self.out.extend_from_slice(&number::format_float(&spec, b'g', n));
        Ok(())
    }

    /// The length to encode table `t` as an array with, or -1 for an
    /// object.
    fn array_length(&mut self, vm: &mut Vm, t: TableId) -> R<i64> {
        let mut max: i64 = 0;
        let mut items: i64 = 0;
        let mut key = Value::Nil;
        while let Ok(Some((k, _))) = vm.l.t(t).next(key) {
            key = k;
            if let Value::Num(n) = k {
                if n.floor() == n && n >= 1.0 {
                    if n > max as f64 {
                        // Stored in an `int`: a key too large for one is
                        // the largest `int` on AArch64 and the smallest,
                        // a negative length, on x86-64.
                        max = number::to_i32(n) as i64;
                    }
                    items += 1;
                    continue;
                }
            }
            return Ok(-1);
        }
        if self.sparse_ratio > 0 && max > items * self.sparse_ratio && max > self.sparse_safe {
            if !self.sparse_convert {
                return Err(encode_exception(vm, Value::Table(t), "excessively sparse array"));
            }
            return Ok(-1);
        }
        Ok(max)
    }

    /// Writes a scalar, or opens a table and returns its frame.
    fn begin(&mut self, vm: &mut Vm, v: Value, depth: i64) -> R<Option<Frame>> {
        match v {
            Value::Str(s) => append_string(&mut self.out, vm.l.s(s)),
            Value::Num(n) => self.append_number(vm, v, n)?,
            Value::Bool(b) => self.out.extend_from_slice(if b { b"true" } else { b"false" }),
            Value::Nil | Value::LightUd(0) => self.out.extend_from_slice(b"null"),
            Value::Table(t) => {
                if depth > self.max_depth {
                    return Err(vm.lib_err(&format!("Cannot serialise, excessive nesting ({})", depth)));
                }
                if is_marked_array(vm.l, t) {
                    self.out.push(b'[');
                    let len = vm.l.t(t).len() as i64;
                    return Ok(Some(Frame::Arr(t, 1, len)));
                }
                let len = self.array_length(vm, t)?;
                if len > 0 {
                    self.out.push(b'[');
                    return Ok(Some(Frame::Arr(t, 1, len)));
                }
                self.out.push(b'{');
                return Ok(Some(Frame::Obj(t, Value::Nil, true)));
            }
            _ => return Err(encode_exception(vm, v, "type not supported")),
        }
        Ok(None)
    }

    /// Encodes `v`. Nesting is kept on an explicit stack, so a deep value
    /// costs memory and not Rust stack.
    fn encode(&mut self, vm: &mut Vm, v: Value) -> R<()> {
        let mut stack: Vec<Frame> = Vec::new();
        if let Some(f) = self.begin(vm, v, 1)? {
            stack.push(f);
        }
        while let Some(frame) = stack.pop() {
            let depth = stack.len() as i64 + 2;
            match frame {
                Frame::Arr(t, i, len) => {
                    if i > len {
                        self.out.push(b']');
                        continue;
                    }
                    if i > 1 {
                        self.out.push(b',');
                    }
                    let item = vm.l.t(t).get_int(i as i32);
                    stack.push(Frame::Arr(t, i + 1, len));
                    if let Some(f) = self.begin(vm, item, depth)? {
                        stack.push(f);
                    }
                }
                Frame::Obj(t, key, first) => {
                    let (k, val) = match vm.l.t(t).next(key) {
                        Ok(Some(kv)) => kv,
                        _ => {
                            self.out.push(b'}');
                            continue;
                        }
                    };
                    if !first {
                        self.out.push(b',');
                    }
                    match k {
                        Value::Num(n) => {
                            self.out.push(b'"');
                            self.append_number(vm, k, n)?;
                            self.out.extend_from_slice(b"\":");
                        }
                        Value::Str(s) => {
                            append_string(&mut self.out, vm.l.s(s));
                            self.out.push(b':');
                        }
                        _ => return Err(encode_exception(vm, k, "table key must be a number or string")),
                    }
                    stack.push(Frame::Obj(t, k, false));
                    if let Some(f) = self.begin(vm, val, depth)? {
                        stack.push(f);
                    }
                }
            }
        }
        Ok(())
    }
}

fn json_encode(vm: &mut Vm) -> R<usize> {
    if vm.nargs() != 1 {
        return Err(vm.arg_error(1, "expected 1 argument"));
    }
    let mut enc = Encoder {
        sparse_convert: cfg_get(vm, SPARSE_CONVERT) != 0,
        sparse_ratio: cfg_get(vm, SPARSE_RATIO),
        sparse_safe: cfg_get(vm, SPARSE_SAFE),
        max_depth: cfg_get(vm, ENCODE_MAX_DEPTH),
        invalid: cfg_get(vm, ENCODE_INVALID),
        precision: cfg_get(vm, PRECISION) as usize,
        out: Vec::new(),
    };
    let v = vm.arg(1);
    enc.encode(vm, v)?;
    vm.check_alloc(enc.out.len())?;
    vm.push_vec(enc.out);
    Ok(1)
}

// ----- decoding -----

#[derive(Clone, Copy, PartialEq, Eq)]
enum Tok {
    ObjBegin,
    ObjEnd,
    ArrBegin,
    ArrEnd,
    Str,
    Number,
    Boolean,
    Null,
    Colon,
    Comma,
    End,
    Error,
}

struct Token {
    ty: Tok,
    index: usize,
    num: f64,
    boolean: bool,
    text: Vec<u8>,
    error: &'static str,
}

struct Decoder<'a> {
    data: &'a [u8],
    ptr: usize,
    depth: i64,
    max_depth: i64,
    invalid_numbers: bool,
    use_array_mt: bool,
}

fn hex4(s: &[u8]) -> Option<u32> {
    if s.len() < 4 {
        return None;
    }
    let mut v = 0u32;
    for &c in &s[..4] {
        let d = match c {
            b'0'..=b'9' => c - b'0',
            b'a'..=b'f' => c - b'a' + 10,
            b'A'..=b'F' => c - b'A' + 10,
            _ => return None,
        };
        v = v * 16 + d as u32;
    }
    Some(v)
}

fn push_utf8(out: &mut Vec<u8>, cp: u32) {
    if cp <= 0x7f {
        out.push(cp as u8);
    } else if cp <= 0x7ff {
        out.push(0xc0 | (cp >> 6) as u8);
        out.push(0x80 | (cp & 0x3f) as u8);
    } else if cp <= 0xffff {
        out.push(0xe0 | (cp >> 12) as u8);
        out.push(0x80 | ((cp >> 6) & 0x3f) as u8);
        out.push(0x80 | (cp & 0x3f) as u8);
    } else {
        out.push(0xf0 | (cp >> 18) as u8);
        out.push(0x80 | ((cp >> 12) & 0x3f) as u8);
        out.push(0x80 | ((cp >> 6) & 0x3f) as u8);
        out.push(0x80 | (cp & 0x3f) as u8);
    }
}

fn starts_ci(s: &[u8], word: &[u8]) -> bool {
    s.len() >= word.len() && s[..word.len()].eq_ignore_ascii_case(word)
}

/// What is being read at one level of nesting.
enum Open {
    /// An array and the index the next element gets.
    Arr(TableId, i32),
    /// An object and the key whose value is being read.
    Obj(TableId, Value),
}

impl<'a> Decoder<'a> {
    /// The byte at `i`; 0 past the end, like the C string's terminator.
    fn at(&self, i: usize) -> u8 {
        self.data.get(i).copied().unwrap_or(0)
    }

    fn from(&self, i: usize) -> &'a [u8] {
        &self.data[i.min(self.data.len())..]
    }

    fn error(&self, msg: &'static str) -> Token {
        Token { ty: Tok::Error, index: self.ptr, num: 0.0, boolean: false, text: Vec::new(), error: msg }
    }

    fn simple(&self, ty: Tok, index: usize) -> Token {
        Token { ty, index, num: 0.0, boolean: false, text: Vec::new(), error: "" }
    }

    /// Does a number the JSON grammar does not allow start here: a leading
    /// `+`, hexadecimal, leading zeros, infinity or NaN?
    fn is_invalid_number(&self) -> bool {
        let mut p = self.ptr;
        if self.at(p) == b'+' {
            return true;
        }
        if self.at(p) == b'-' {
            p += 1;
        }
        let c = self.at(p);
        if c == b'0' {
            let c2 = self.at(p + 1);
            return (c2 | 0x20) == b'x' || c2.is_ascii_digit();
        } else if c <= b'9' {
            return false;
        }
        let r = self.from(p);
        starts_ci(r, b"inf") || starts_ci(r, b"nan")
    }

    fn number_token(&mut self, index: usize) -> Token {
        let (v, used) = number::strtod(self.from(self.ptr));
        if used == 0 {
            return self.error("invalid number");
        }
        self.ptr += used;
        Token { ty: Tok::Number, index, num: v, boolean: false, text: Vec::new(), error: "" }
    }

    fn string_token(&mut self, index: usize) -> Token {
        let mut out = Vec::new();
        self.ptr += 1;
        loop {
            let ch = self.at(self.ptr);
            if ch == b'"' {
                break;
            }
            if ch == 0 {
                return self.error("unexpected end of string");
            }
            if ch != b'\\' {
                out.push(ch);
                self.ptr += 1;
                continue;
            }
            let e = self.at(self.ptr + 1);
            let c = match e {
                b'"' | b'\\' | b'/' => e,
                b'b' => 8,
                b'f' => 12,
                b'n' => 10,
                b'r' => 13,
                b't' => 9,
                b'u' => {
                    let mut cp = match hex4(self.from(self.ptr + 2)) {
                        Some(c) => c,
                        None => return self.error("invalid unicode escape code"),
                    };
                    let mut len = 6;
                    if cp & 0xf800 == 0xd800 {
                        // A surrogate pair: the high half, then the low.
                        if cp & 0x400 != 0 || self.at(self.ptr + 6) != b'\\' || self.at(self.ptr + 7) != b'u' {
                            return self.error("invalid unicode escape code");
                        }
                        let low = match hex4(self.from(self.ptr + 8)) {
                            Some(c) if c & 0xfc00 == 0xdc00 => c,
                            _ => return self.error("invalid unicode escape code"),
                        };
                        cp = (((cp & 0x3ff) << 10) | (low & 0x3ff)) + 0x10000;
                        len = 12;
                    }
                    push_utf8(&mut out, cp);
                    self.ptr += len;
                    continue;
                }
                _ => return self.error("invalid escape code"),
            };
            out.push(c);
            self.ptr += 2;
        }
        self.ptr += 1;
        Token { ty: Tok::Str, index, num: 0.0, boolean: false, text: out, error: "" }
    }

    fn next_token(&mut self) -> Token {
        while self.ptr < self.data.len() && matches!(self.data[self.ptr], b' ' | b'\t' | b'\n' | b'\r') {
            self.ptr += 1;
        }
        let index = self.ptr;
        let ch = self.at(self.ptr);
        let single = match ch {
            b'{' => Some(Tok::ObjBegin),
            b'}' => Some(Tok::ObjEnd),
            b'[' => Some(Tok::ArrBegin),
            b']' => Some(Tok::ArrEnd),
            b',' => Some(Tok::Comma),
            b':' => Some(Tok::Colon),
            _ => None,
        };
        if let Some(ty) = single {
            self.ptr += 1;
            return self.simple(ty, index);
        }
        match ch {
            // A zero byte ends the text wherever it is.
            0 => self.simple(Tok::End, index),
            b'"' => self.string_token(index),
            b'-' | b'0'..=b'9' => {
                if !self.invalid_numbers && self.is_invalid_number() {
                    return self.error("invalid number");
                }
                self.number_token(index)
            }
            b'+' | b'f' | b'i' | b'I' | b'n' | b'N' | b't' => {
                let r = self.from(self.ptr);
                if r.starts_with(b"true") {
                    self.ptr += 4;
                    Token { ty: Tok::Boolean, index, num: 0.0, boolean: true, text: Vec::new(), error: "" }
                } else if r.starts_with(b"false") {
                    self.ptr += 5;
                    self.simple(Tok::Boolean, index)
                } else if r.starts_with(b"null") {
                    self.ptr += 4;
                    self.simple(Tok::Null, index)
                } else if self.invalid_numbers && self.is_invalid_number() {
                    self.number_token(index)
                } else {
                    self.error("invalid token")
                }
            }
            _ => self.error("invalid token"),
        }
    }

    fn parse_error(&self, vm: &mut Vm, expected: &str, tok: &Token) -> Ctl {
        let found = match tok.ty {
            Tok::ObjBegin => "T_OBJ_BEGIN",
            Tok::ObjEnd => "T_OBJ_END",
            Tok::ArrBegin => "T_ARR_BEGIN",
            Tok::ArrEnd => "T_ARR_END",
            Tok::Str => "T_STRING",
            Tok::Number => "T_NUMBER",
            Tok::Boolean => "T_BOOLEAN",
            Tok::Null => "T_NULL",
            Tok::Colon => "T_COLON",
            Tok::Comma => "T_COMMA",
            Tok::End => "T_END",
            Tok::Error => tok.error,
        };
        vm.lib_err(&format!("Expected {} but found {} at character {}", expected, found, tok.index + 1))
    }

    fn descend(&mut self, vm: &mut Vm) -> R<()> {
        self.depth += 1;
        if self.depth <= self.max_depth && vm.check_cstack(3, "").is_ok() {
            return Ok(());
        }
        Err(vm.lib_err(&format!("Found too many nested data structures ({}) at character {}", self.depth, self.ptr)))
    }

    /// Decodes the value that starts with `tok`. Containers being filled
    /// are kept on an explicit stack rather than by recursion, and on the
    /// Lua stack too, where an error leaves them for the collector.
    fn process_value(&mut self, vm: &mut Vm, tok: Token) -> R<Value> {
        let mut open: Vec<Open> = Vec::new();
        let mut tok = tok;
        loop {
            // Read one value: a scalar, an empty container, or the opening
            // of a container, which goes round again for its first member.
            let mut value = match tok.ty {
                Tok::Str => Some(Value::Str(vm.l.intern(&tok.text))),
                Tok::Number => Some(Value::Num(tok.num)),
                Tok::Boolean => Some(Value::Bool(tok.boolean)),
                Tok::Null => Some(Value::LightUd(0)),
                Tok::ObjBegin => {
                    self.descend(vm)?;
                    let t = vm.l.new_table(0, 0);
                    vm.push(Value::Table(t));
                    let k = self.next_token();
                    if k.ty == Tok::ObjEnd {
                        Some(self.close(vm, t))
                    } else {
                        let key = self.object_key(vm, k)?;
                        open.push(Open::Obj(t, key));
                        tok = self.next_token();
                        None
                    }
                }
                Tok::ArrBegin => {
                    self.descend(vm)?;
                    let t = vm.l.new_table(0, 0);
                    if self.use_array_mt {
                        // Each array gets a marker metatable of its own.
                        let mt = vm.l.new_table(0, 1);
                        vm.l.raw_set_str(mt, "__is_cjson_array", Value::Bool(true));
                        vm.l.set_readonly(mt, true);
                        vm.l.set_metatable(t, Some(mt));
                    }
                    vm.push(Value::Table(t));
                    let k = self.next_token();
                    if k.ty == Tok::ArrEnd {
                        Some(self.close(vm, t))
                    } else {
                        open.push(Open::Arr(t, 1));
                        tok = k;
                        None
                    }
                }
                _ => return Err(self.parse_error(vm, "value", &tok)),
            };
            // Store a finished value into its container, and close every
            // container that ends here.
            while let Some(v) = value.take() {
                match open.pop() {
                    None => return Ok(v),
                    Some(Open::Arr(t, i)) => {
                        vm.rawseti(t, i, v)?;
                        let n = self.next_token();
                        if n.ty == Tok::ArrEnd {
                            value = Some(self.close(vm, t));
                        } else if n.ty != Tok::Comma {
                            return Err(self.parse_error(vm, "comma or array end", &n));
                        } else {
                            open.push(Open::Arr(t, i + 1));
                            tok = self.next_token();
                        }
                    }
                    Some(Open::Obj(t, key)) => {
                        vm.rawset(t, key, v)?;
                        let n = self.next_token();
                        if n.ty == Tok::ObjEnd {
                            value = Some(self.close(vm, t));
                        } else if n.ty != Tok::Comma {
                            return Err(self.parse_error(vm, "comma or object end", &n));
                        } else {
                            let k = self.next_token();
                            let key = self.object_key(vm, k)?;
                            open.push(Open::Obj(t, key));
                            tok = self.next_token();
                        }
                    }
                }
            }
        }
    }

    fn close(&mut self, vm: &mut Vm, t: TableId) -> Value {
        self.depth -= 1;
        vm.pop();
        Value::Table(t)
    }

    /// The key of an object member, and the colon after it.
    fn object_key(&mut self, vm: &mut Vm, k: Token) -> R<Value> {
        if k.ty != Tok::Str {
            return Err(self.parse_error(vm, "object key string", &k));
        }
        let key = Value::Str(vm.l.intern(&k.text));
        let colon = self.next_token();
        if colon.ty != Tok::Colon {
            return Err(self.parse_error(vm, "colon", &colon));
        }
        Ok(key)
    }
}

fn json_decode(vm: &mut Vm) -> R<usize> {
    if vm.nargs() != 1 {
        return Err(vm.arg_error(1, "expected 1 argument"));
    }
    let s = vm.check_str(1)?;
    let data = vm.l.strs.bytes_of(s).clone();
    if data.len() >= 2 && (data[0] == 0 || data[1] == 0) {
        return Err(vm.lib_err("JSON parser does not support UTF-16 or UTF-32"));
    }
    let mut d = Decoder {
        data: &data,
        ptr: 0,
        depth: 0,
        max_depth: cfg_get(vm, DECODE_MAX_DEPTH),
        invalid_numbers: cfg_get(vm, DECODE_INVALID) != 0,
        use_array_mt: cfg_get(vm, ARRAY_MT) != 0,
    };
    let tok = d.next_token();
    let v = d.process_value(vm, tok)?;
    let end = d.next_token();
    if end.ty != Tok::End {
        return Err(d.parse_error(vm, "the end", &end));
    }
    vm.push(v);
    Ok(1)
}
