//! Pure-Rust RFC 8259 JSON DOM, parser, serializer, JSONPath engine,
//! RFC 7396 merge patch, and CBOR codec for RedisJSON (`JSON.*`) commands.

use std::cmp::Ordering;
use std::fmt::Write as _;

/// Maximum nesting depth accepted by the JSON parser and CBOR decoder
/// (matches RedisJSON's default limit of 128).
pub const MAX_JSON_DEPTH: usize = 128;

// ---------------------------------------------------------------------------
// DOM
// ---------------------------------------------------------------------------

/// A JSON value stored in memory.
///
/// Objects keep entries in insertion order (`Vec<(String, JsonValue)>`),
/// matching RedisJSON's key order for `JSON.GET` and `JSON.OBJKEYS`.
/// Integers distinguish `Int(i64)` and `UInt(u64)` (strictly `> i64::MAX`)
/// from `Float(f64)` so `JSON.TYPE` (`"integer"` vs `"number"`),
/// `JSON.ARRINDEX` (`1 != 1.0`), and `DUMP`/`RESTORE` match Redis 8.12.2.
#[derive(Debug, Clone, PartialEq)]
pub enum JsonValue {
    Null,
    Bool(bool),
    Int(i64),
    /// Positive integers strictly greater than `i64::MAX as u64`.
    UInt(u64),
    Float(f64),
    String(String),
    Array(Vec<JsonValue>),
    Object(Vec<(String, JsonValue)>),
}

/// Deterministic 16-byte-aligned heap allocation size estimate (including
/// allocator header metadata) derived strictly from `len()` so `MEMORY USAGE`
/// stays exact across `shrink_to_fit` and field additions/deletions.
#[inline]
fn alloc_bytes(n: usize) -> usize {
    if n == 0 {
        0
    } else {
        ((n + 15) & !15) + 16
    }
}

impl JsonValue {
    /// RedisJSON type name reported by `JSON.TYPE`.
    pub fn type_name(&self) -> &'static str {
        match self {
            JsonValue::Null => "null",
            JsonValue::Bool(_) => "boolean",
            JsonValue::Int(_) | JsonValue::UInt(_) => "integer",
            JsonValue::Float(_) => "number",
            JsonValue::String(_) => "string",
            JsonValue::Array(_) => "array",
            JsonValue::Object(_) => "object",
        }
    }

    /// Recursive heap bytes owned by this value beyond its inline slot.
    pub fn heap_bytes(&self) -> usize {
        match self {
            JsonValue::Null
            | JsonValue::Bool(_)
            | JsonValue::Int(_)
            | JsonValue::UInt(_)
            | JsonValue::Float(_) => 0,
            JsonValue::String(s) => alloc_bytes(s.len()),
            JsonValue::Array(items) => {
                alloc_bytes(items.len() * size_of::<JsonValue>())
                    + items.iter().map(JsonValue::heap_bytes).sum::<usize>()
            }
            JsonValue::Object(entries) => {
                alloc_bytes(entries.len() * size_of::<(String, JsonValue)>())
                    + entries
                        .iter()
                        .map(|(k, v)| alloc_bytes(k.len()) + v.heap_bytes())
                        .sum::<usize>()
            }
        }
    }

    /// Estimated memory footprint of this JSON node and all descendants.
    pub fn memory_usage(&self) -> usize {
        size_of::<JsonValue>() + self.heap_bytes()
    }

    /// Value as `f64`, if numeric.
    pub fn as_f64(&self) -> Option<f64> {
        match *self {
            JsonValue::Int(i) => Some(i as f64),
            JsonValue::UInt(u) => Some(u as f64),
            JsonValue::Float(f) => Some(f),
            _ => None,
        }
    }

    /// Structural JSON equality as used by `JSON.ARRINDEX`:
    /// integers do NOT equal floats (`1 != 1.0`), and objects compare
    /// independent of key order.
    pub fn json_eq(&self, other: &JsonValue) -> bool {
        match (self, other) {
            (JsonValue::Null, JsonValue::Null) => true,
            (JsonValue::Bool(a), JsonValue::Bool(b)) => a == b,
            (JsonValue::Int(a), JsonValue::Int(b)) => a == b,
            (JsonValue::UInt(a), JsonValue::UInt(b)) => a == b,
            (JsonValue::Float(a), JsonValue::Float(b)) => a == b,
            (JsonValue::String(a), JsonValue::String(b)) => a == b,
            (JsonValue::Array(a), JsonValue::Array(b)) => {
                a.len() == b.len() && a.iter().zip(b.iter()).all(|(x, y)| x.json_eq(y))
            }
            (JsonValue::Object(a), JsonValue::Object(b)) => {
                a.len() == b.len()
                    && a.iter().all(|(k, v)| {
                        b.iter()
                            .find(|(bk, _)| bk == k)
                            .is_some_and(|(_, bv)| v.json_eq(bv))
                    })
            }
            _ => false,
        }
    }

    /// Filter-expression equality: numbers compare numerically (`1 == 1.0`).
    pub fn filter_eq(&self, other: &JsonValue) -> bool {
        match (self, other) {
            (
                JsonValue::Int(_) | JsonValue::UInt(_) | JsonValue::Float(_),
                JsonValue::Int(_) | JsonValue::UInt(_) | JsonValue::Float(_),
            ) => compare_numbers(self, other) == Some(Ordering::Equal),
            _ => self.json_eq(other),
        }
    }

    /// Look up a field by name if `self` is an object.
    pub fn obj_get(&self, key: &str) -> Option<&JsonValue> {
        let JsonValue::Object(entries) = self else {
            return None;
        };
        entries.iter().find(|(k, _)| k == key).map(|(_, v)| v)
    }

    /// Look up a mutable field by name if `self` is an object.
    pub fn obj_get_mut(&mut self, key: &str) -> Option<&mut JsonValue> {
        let JsonValue::Object(entries) = self else {
            return None;
        };
        entries.iter_mut().find(|(k, _)| k == key).map(|(_, v)| v)
    }

    /// Insert or update a field in an object, preserving insertion order.
    /// Returns `true` if the key already existed.
    pub fn obj_set(&mut self, key: String, value: JsonValue) -> bool {
        let JsonValue::Object(entries) = self else {
            return false;
        };
        if let Some((_, existing)) = entries.iter_mut().find(|(k, _)| k == &key) {
            *existing = value;
            true
        } else {
            entries.push((key, value));
            false
        }
    }

    /// Remove a field from an object. Returns `true` if present.
    pub fn obj_remove(&mut self, key: &str) -> bool {
        let JsonValue::Object(entries) = self else {
            return false;
        };
        if let Some(pos) = entries.iter().position(|(k, _)| k == key) {
            entries.remove(pos);
            true
        } else {
            false
        }
    }

    /// Parse a JSON document from UTF-8 bytes per RFC 8259.
    pub fn parse(input: &[u8]) -> Result<JsonValue, String> {
        let text = std::str::from_utf8(input).map_err(|_| "invalid UTF-8".to_string())?;
        let mut parser = JsonParser::new(text);
        let value = parser.parse_value(0)?;
        parser.skip_ws();
        if parser.pos < parser.bytes.len() {
            return Err(parser.err("trailing characters"));
        }
        Ok(value)
    }

    /// Compact RFC 8259 JSON serialization.
    pub fn to_json_string(&self) -> String {
        let mut out = String::new();
        self.write_compact(&mut out);
        out
    }

    /// Formatted JSON serialization with `INDENT`, `NEWLINE`, and `SPACE`.
    pub fn to_formatted_string(&self, opts: &FormatOptions<'_>) -> String {
        if opts.is_compact() {
            return self.to_json_string();
        }
        let mut out = String::new();
        self.write_formatted(&mut out, opts, 0);
        out
    }

    pub fn write_compact(&self, out: &mut String) {
        match self {
            JsonValue::Null => out.push_str("null"),
            JsonValue::Bool(true) => out.push_str("true"),
            JsonValue::Bool(false) => out.push_str("false"),
            JsonValue::Int(i) => {
                let _ = write!(out, "{i}");
            }
            JsonValue::UInt(u) => {
                let _ = write!(out, "{u}");
            }
            JsonValue::Float(f) => format_json_float(*f, out),
            JsonValue::String(s) => write_json_string(s, out),
            JsonValue::Array(items) => {
                out.push('[');
                for (i, item) in items.iter().enumerate() {
                    if i > 0 {
                        out.push(',');
                    }
                    item.write_compact(out);
                }
                out.push(']');
            }
            JsonValue::Object(entries) => {
                out.push('{');
                for (i, (k, v)) in entries.iter().enumerate() {
                    if i > 0 {
                        out.push(',');
                    }
                    write_json_string(k, out);
                    out.push(':');
                    v.write_compact(out);
                }
                out.push('}');
            }
        }
    }

    pub fn write_formatted(&self, out: &mut String, opts: &FormatOptions<'_>, depth: usize) {
        match self {
            JsonValue::Array(items) => {
                if items.is_empty() {
                    out.push_str("[]");
                    return;
                }
                out.push('[');
                for (i, item) in items.iter().enumerate() {
                    if i > 0 {
                        out.push(',');
                    }
                    out.push_str(opts.newline);
                    for _ in 0..=depth {
                        out.push_str(opts.indent);
                    }
                    item.write_formatted(out, opts, depth + 1);
                }
                out.push_str(opts.newline);
                for _ in 0..depth {
                    out.push_str(opts.indent);
                }
                out.push(']');
            }
            JsonValue::Object(entries) => {
                if entries.is_empty() {
                    out.push_str("{}");
                    return;
                }
                out.push('{');
                for (i, (k, v)) in entries.iter().enumerate() {
                    if i > 0 {
                        out.push(',');
                    }
                    out.push_str(opts.newline);
                    for _ in 0..=depth {
                        out.push_str(opts.indent);
                    }
                    write_json_string(k, out);
                    out.push(':');
                    out.push_str(opts.space);
                    v.write_formatted(out, opts, depth + 1);
                }
                out.push_str(opts.newline);
                for _ in 0..depth {
                    out.push_str(opts.indent);
                }
                out.push('}');
            }
            _ => self.write_compact(out),
        }
    }
}

/// Formatting options for `JSON.GET`.
#[derive(Debug, Clone, Copy, Default)]
pub struct FormatOptions<'a> {
    pub indent: &'a str,
    pub newline: &'a str,
    pub space: &'a str,
}

impl FormatOptions<'_> {
    pub fn is_compact(&self) -> bool {
        self.indent.is_empty() && self.newline.is_empty() && self.space.is_empty()
    }
}

/// Format an `f64` for JSON serialization, matching serde_json/ryu:
/// finite numbers always contain either `.` or `e`.
pub fn format_json_float(f: f64, out: &mut String) {
    if f == 0.0 {
        if f.is_sign_negative() {
            out.push_str("-0.0");
        } else {
            out.push_str("0.0");
        }
        return;
    }
    let abs = f.abs();
    if !(1e-4..1e16).contains(&abs) {
        let _ = write!(out, "{f:e}");
    } else {
        let start = out.len();
        let _ = write!(out, "{f}");
        if !out[start..].contains(['.', 'e', 'E']) {
            out.push_str(".0");
        }
    }
}

/// Format an `f64` for `JSON.RESP` / RESP3 double replies.
pub fn format_resp_float(f: f64) -> String {
    if f == 0.0 {
        return if f.is_sign_negative() {
            "-0".to_string()
        } else {
            "0".to_string()
        };
    }
    let abs = f.abs();
    if !(1e-4..1e16).contains(&abs) {
        let s = format!("{f:e}");
        if let Some((mant, exp)) = s.split_once('e') {
            if let Some(rest) = exp.strip_prefix('-') {
                format!("{mant}e-{rest}")
            } else {
                format!("{mant}e+{exp}")
            }
        } else {
            s
        }
    } else {
        format!("{f}")
    }
}

/// Write a JSON-escaped quoted string into `out`.
pub fn write_json_string(s: &str, out: &mut String) {
    out.push('"');
    for ch in s.chars() {
        match ch {
            '"' => out.push_str("\\\""),
            '\\' => out.push_str("\\\\"),
            '\x08' => out.push_str("\\b"),
            '\x0c' => out.push_str("\\f"),
            '\n' => out.push_str("\\n"),
            '\r' => out.push_str("\\r"),
            '\t' => out.push_str("\\t"),
            c if (c as u32) < 0x20 => {
                let _ = write!(out, "\\u{:04x}", c as u32);
            }
            c => out.push(c),
        }
    }
    out.push('"');
}

/// Compare two numeric `JsonValue`s accurately across `Int`, `UInt`, `Float`.
fn compare_numbers(a: &JsonValue, b: &JsonValue) -> Option<Ordering> {
    match (a, b) {
        (JsonValue::Int(x), JsonValue::Int(y)) => Some(x.cmp(y)),
        (JsonValue::UInt(x), JsonValue::UInt(y)) => Some(x.cmp(y)),
        (JsonValue::Int(x), JsonValue::UInt(y)) => {
            if *x < 0 {
                Some(Ordering::Less)
            } else {
                Some((*x as u64).cmp(y))
            }
        }
        (JsonValue::UInt(x), JsonValue::Int(y)) => {
            if *y < 0 {
                Some(Ordering::Greater)
            } else {
                Some(x.cmp(&(*y as u64)))
            }
        }
        (a, b) => {
            let fa = a.as_f64()?;
            let fb = b.as_f64()?;
            fa.partial_cmp(&fb)
        }
    }
}

// ---------------------------------------------------------------------------
// RFC 8259 Parser
// ---------------------------------------------------------------------------

struct JsonParser<'a> {
    src: &'a str,
    bytes: &'a [u8],
    pos: usize,
}

impl<'a> JsonParser<'a> {
    fn new(src: &'a str) -> Self {
        Self {
            src,
            bytes: src.as_bytes(),
            pos: 0,
        }
    }

    fn err(&self, msg: &str) -> String {
        let mut line = 1usize;
        let mut col = 1usize;
        for &b in &self.bytes[..self.pos.min(self.bytes.len())] {
            if b == b'\n' {
                line += 1;
                col = 1;
            } else {
                col += 1;
            }
        }
        format!("{msg} at line {line} column {col}")
    }

    fn skip_ws(&mut self) {
        while let Some(&b) = self.bytes.get(self.pos) {
            if matches!(b, b' ' | b'\t' | b'\r' | b'\n') {
                self.pos += 1;
            } else {
                break;
            }
        }
    }

    fn peek(&self) -> Option<u8> {
        self.bytes.get(self.pos).copied()
    }

    fn parse_value(&mut self, depth: usize) -> Result<JsonValue, String> {
        if depth > MAX_JSON_DEPTH {
            return Err("ERR max JSON depth exceeded".to_string());
        }
        self.skip_ws();
        let Some(b) = self.peek() else {
            return Err(self.err("EOF while parsing a value"));
        };
        match b {
            b'n' => self.parse_null(),
            b't' => self.parse_true(),
            b'f' => self.parse_false(),
            b'"' => self.parse_string().map(JsonValue::String),
            b'[' => self.parse_array(depth + 1),
            b'{' => self.parse_object(depth + 1),
            b'-' | b'0'..=b'9' => self.parse_number(),
            _ => Err(self.err("expected value")),
        }
    }

    fn parse_null(&mut self) -> Result<JsonValue, String> {
        if self.bytes[self.pos..].starts_with(b"null") {
            self.pos += 4;
            Ok(JsonValue::Null)
        } else {
            Err(self.err("expected ident"))
        }
    }

    fn parse_true(&mut self) -> Result<JsonValue, String> {
        if self.bytes[self.pos..].starts_with(b"true") {
            self.pos += 4;
            Ok(JsonValue::Bool(true))
        } else {
            Err(self.err("expected ident"))
        }
    }

    fn parse_false(&mut self) -> Result<JsonValue, String> {
        if self.bytes[self.pos..].starts_with(b"false") {
            self.pos += 5;
            Ok(JsonValue::Bool(false))
        } else {
            Err(self.err("expected ident"))
        }
    }

    fn parse_number(&mut self) -> Result<JsonValue, String> {
        let start = self.pos;
        let negative = if self.peek() == Some(b'-') {
            self.pos += 1;
            true
        } else {
            false
        };
        match self.peek() {
            Some(b'0') => {
                self.pos += 1;
            }
            Some(b'1'..=b'9') => {
                self.pos += 1;
                while matches!(self.peek(), Some(b'0'..=b'9')) {
                    self.pos += 1;
                }
            }
            _ => return Err(self.err("invalid number")),
        }
        let mut is_float = false;
        if self.peek() == Some(b'.') {
            is_float = true;
            self.pos += 1;
            if !matches!(self.peek(), Some(b'0'..=b'9')) {
                return Err(self.err("invalid number"));
            }
            while matches!(self.peek(), Some(b'0'..=b'9')) {
                self.pos += 1;
            }
        }
        if matches!(self.peek(), Some(b'e' | b'E')) {
            is_float = true;
            self.pos += 1;
            if matches!(self.peek(), Some(b'+' | b'-')) {
                self.pos += 1;
            }
            if !matches!(self.peek(), Some(b'0'..=b'9')) {
                return Err(self.err("invalid number"));
            }
            while matches!(self.peek(), Some(b'0'..=b'9')) {
                self.pos += 1;
            }
        }
        let slice = &self.src[start..self.pos];
        if !is_float {
            if negative {
                if slice == "-0" {
                    return Ok(JsonValue::Int(0));
                }
                if let Ok(i) = slice.parse::<i64>() {
                    return Ok(JsonValue::Int(i));
                }
            } else {
                if let Ok(i) = slice.parse::<i64>() {
                    return Ok(JsonValue::Int(i));
                }
                if let Ok(u) = slice.parse::<u64>() {
                    return Ok(JsonValue::UInt(u));
                }
            }
        }
        let f = slice
            .parse::<f64>()
            .map_err(|_| self.err("number out of range"))?;
        if !f.is_finite() {
            return Err(self.err("number out of range"));
        }
        Ok(JsonValue::Float(f))
    }

    fn parse_hex4(&mut self) -> Result<u16, String> {
        let Some(hex) = self.bytes.get(self.pos..self.pos + 4) else {
            return Err(self.err("EOF while parsing unicode escape"));
        };
        let mut val = 0u16;
        for &b in hex {
            let d = match b {
                b'0'..=b'9' => (b - b'0') as u16,
                b'a'..=b'f' => (b - b'a' + 10) as u16,
                b'A'..=b'F' => (b - b'A' + 10) as u16,
                _ => return Err(self.err("invalid unicode escape")),
            };
            val = (val << 4) | d;
        }
        self.pos += 4;
        Ok(val)
    }

    fn parse_string(&mut self) -> Result<String, String> {
        debug_assert_eq!(self.peek(), Some(b'"'));
        self.pos += 1;
        let mut out = String::new();
        let mut chunk_start = self.pos;
        while let Some(&b) = self.bytes.get(self.pos) {
            match b {
                b'"' => {
                    let end = self.pos;
                    self.pos += 1;
                    if out.is_empty() {
                        return Ok(self.src[chunk_start..end].to_owned());
                    }
                    out.push_str(&self.src[chunk_start..end]);
                    out.shrink_to_fit();
                    return Ok(out);
                }
                b'\\' => {
                    out.push_str(&self.src[chunk_start..self.pos]);
                    self.pos += 1;
                    let Some(&esc) = self.bytes.get(self.pos) else {
                        return Err(self.err("EOF while parsing a string"));
                    };
                    self.pos += 1;
                    match esc {
                        b'"' => out.push('"'),
                        b'\\' => out.push('\\'),
                        b'/' => out.push('/'),
                        b'b' => out.push('\x08'),
                        b'f' => out.push('\x0c'),
                        b'n' => out.push('\n'),
                        b'r' => out.push('\r'),
                        b't' => out.push('\t'),
                        b'u' => {
                            let code = self.parse_hex4()?;
                            if (0xD800..=0xDBFF).contains(&code) {
                                // High surrogate: must be followed by \uDC00..=DFFF.
                                if self.bytes.get(self.pos..self.pos + 2) != Some(b"\\u") {
                                    return Err(self.err("lone leading surrogate in hex escape"));
                                }
                                self.pos += 2;
                                let low = self.parse_hex4()?;
                                if !(0xDC00..=0xDFFF).contains(&low) {
                                    return Err(self.err("unexpected trailing surrogate"));
                                }
                                let cp = 0x10000
                                    + (((code as u32 - 0xD800) << 10) | (low as u32 - 0xDC00));
                                let ch = char::from_u32(cp)
                                    .ok_or_else(|| self.err("invalid unicode scalar"))?;
                                out.push(ch);
                            } else if (0xDC00..=0xDFFF).contains(&code) {
                                return Err(self.err("lone trailing surrogate in hex escape"));
                            } else {
                                let ch = char::from_u32(code as u32)
                                    .ok_or_else(|| self.err("invalid unicode scalar"))?;
                                out.push(ch);
                            }
                        }
                        _ => return Err(self.err("invalid escape")),
                    }
                    chunk_start = self.pos;
                }
                0x00..=0x1F => {
                    return Err(self.err("control character found while parsing a string"));
                }
                _ => {
                    self.pos += 1;
                }
            }
        }
        Err(self.err("EOF while parsing a string"))
    }

    fn parse_array(&mut self, depth: usize) -> Result<JsonValue, String> {
        debug_assert_eq!(self.peek(), Some(b'['));
        self.pos += 1;
        let mut items = Vec::new();
        self.skip_ws();
        if self.peek() == Some(b']') {
            self.pos += 1;
            return Ok(JsonValue::Array(items));
        }
        loop {
            items.push(self.parse_value(depth)?);
            self.skip_ws();
            match self.peek() {
                Some(b',') => {
                    self.pos += 1;
                }
                Some(b']') => {
                    self.pos += 1;
                    items.shrink_to_fit();
                    return Ok(JsonValue::Array(items));
                }
                _ => return Err(self.err("expected `,` or `]`")),
            }
        }
    }

    fn parse_object(&mut self, depth: usize) -> Result<JsonValue, String> {
        debug_assert_eq!(self.peek(), Some(b'{'));
        self.pos += 1;
        let mut obj = JsonValue::Object(Vec::new());
        self.skip_ws();
        if self.peek() == Some(b'}') {
            self.pos += 1;
            return Ok(obj);
        }
        loop {
            self.skip_ws();
            if self.peek() != Some(b'"') {
                return Err(self.err("key must be a string"));
            }
            let key = self.parse_string()?;
            self.skip_ws();
            if self.peek() != Some(b':') {
                return Err(self.err("expected `:`"));
            }
            self.pos += 1;
            let value = self.parse_value(depth)?;
            obj.obj_set(key, value);
            self.skip_ws();
            match self.peek() {
                Some(b',') => {
                    self.pos += 1;
                }
                Some(b'}') => {
                    self.pos += 1;
                    if let JsonValue::Object(entries) = &mut obj {
                        entries.shrink_to_fit();
                    }
                    return Ok(obj);
                }
                _ => return Err(self.err("expected `,` or `}`")),
            }
        }
    }
}

// ---------------------------------------------------------------------------
// Numeric operations (NUMINCRBY, NUMMULTBY, NUMPOWBY)
// ---------------------------------------------------------------------------

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum NumError {
    Overflow,
    NotANumber,
}

impl NumError {
    pub fn message(self) -> &'static str {
        match self {
            NumError::Overflow => "ERR numeric overflow",
            NumError::NotANumber => "ERR result is not a number",
        }
    }
}

pub fn json_num_add(target: &JsonValue, by: &JsonValue) -> Result<JsonValue, NumError> {
    match (target, by) {
        (JsonValue::Int(a), JsonValue::Int(b)) => a
            .checked_add(*b)
            .map(JsonValue::Int)
            .ok_or(NumError::Overflow),
        (JsonValue::UInt(a), JsonValue::Int(b)) => {
            if *b >= 0 {
                a.checked_add(*b as u64)
                    .map(from_u64)
                    .ok_or(NumError::Overflow)
            } else {
                let diff = (*a as i128) + (*b as i128);
                from_i128(diff).ok_or(NumError::Overflow)
            }
        }
        (JsonValue::Int(a), JsonValue::UInt(b)) => {
            let sum = (*a as i128) + (*b as i128);
            from_i128(sum).ok_or(NumError::Overflow)
        }
        (JsonValue::UInt(a), JsonValue::UInt(b)) => a
            .checked_add(*b)
            .map(from_u64)
            .ok_or(NumError::Overflow),
        _ => {
            let a = target.as_f64().ok_or(NumError::NotANumber)?;
            let b = by.as_f64().ok_or(NumError::NotANumber)?;
            let res = a + b;
            if !res.is_finite() {
                return Err(NumError::NotANumber);
            }
            Ok(JsonValue::Float(res))
        }
    }
}

pub fn json_num_mul(target: &JsonValue, by: &JsonValue) -> Result<JsonValue, NumError> {
    match (target, by) {
        (JsonValue::Int(a), JsonValue::Int(b)) => a
            .checked_mul(*b)
            .map(JsonValue::Int)
            .ok_or(NumError::Overflow),
        (JsonValue::UInt(a), JsonValue::UInt(b)) => a
            .checked_mul(*b)
            .map(from_u64)
            .ok_or(NumError::Overflow),
        (JsonValue::UInt(a), JsonValue::Int(b)) | (JsonValue::Int(b), JsonValue::UInt(a)) => {
            let prod = (*a as i128).checked_mul(*b as i128).ok_or(NumError::Overflow)?;
            from_i128(prod).ok_or(NumError::Overflow)
        }
        _ => {
            let a = target.as_f64().ok_or(NumError::NotANumber)?;
            let b = by.as_f64().ok_or(NumError::NotANumber)?;
            let res = a * b;
            if !res.is_finite() {
                return Err(NumError::NotANumber);
            }
            Ok(JsonValue::Float(res))
        }
    }
}

pub fn json_num_pow(target: &JsonValue, by: &JsonValue) -> Result<JsonValue, NumError> {
    match (target, by) {
        (JsonValue::Int(a), JsonValue::Int(b)) if *b >= 0 => {
            if let Ok(exp) = u32::try_from(*b) {
                if let Some(res) = a.checked_pow(exp) {
                    return Ok(JsonValue::Int(res));
                }
            }
            Err(NumError::Overflow)
        }
        (JsonValue::UInt(a), JsonValue::Int(b)) if *b >= 0 => {
            if let Ok(exp) = u32::try_from(*b) {
                if let Some(res) = a.checked_pow(exp) {
                    return Ok(from_u64(res));
                }
            }
            Err(NumError::Overflow)
        }
        _ => {
            let a = target.as_f64().ok_or(NumError::NotANumber)?;
            let b = by.as_f64().ok_or(NumError::NotANumber)?;
            let res = a.powf(b);
            if !res.is_finite() {
                return Err(NumError::NotANumber);
            }
            Ok(JsonValue::Float(res))
        }
    }
}

fn from_u64(u: u64) -> JsonValue {
    if u <= i64::MAX as u64 {
        JsonValue::Int(u as i64)
    } else {
        JsonValue::UInt(u)
    }
}

fn from_i128(v: i128) -> Option<JsonValue> {
    if let Ok(i) = i64::try_from(v) {
        Some(JsonValue::Int(i))
    } else if let Ok(u) = u64::try_from(v) {
        Some(from_u64(u))
    } else {
        None
    }
}

// ---------------------------------------------------------------------------
// RFC 7396 Merge Patch
// ---------------------------------------------------------------------------

/// Apply an RFC 7396 JSON Merge Patch in place.
/// Returns `true` if `target` was modified.
pub fn merge_patch(target: &mut JsonValue, patch: JsonValue) -> bool {
    match patch {
        JsonValue::Object(patch_entries) => {
            let mut changed = false;
            if !matches!(target, JsonValue::Object(_)) {
                *target = JsonValue::Object(Vec::new());
                changed = true;
            }
            if let JsonValue::Object(target_entries) = target {
                for (k, v) in patch_entries {
                    if matches!(v, JsonValue::Null) {
                        if let Some(pos) = target_entries.iter().position(|(tk, _)| tk == &k) {
                            target_entries.remove(pos);
                            changed = true;
                        }
                    } else if let Some((_, existing)) =
                        target_entries.iter_mut().find(|(tk, _)| tk == &k)
                    {
                        if merge_patch(existing, v) {
                            changed = true;
                        }
                    } else {
                        let mut new_val = JsonValue::Object(Vec::new());
                        merge_patch(&mut new_val, v);
                        target_entries.push((k, new_val));
                        changed = true;
                    }
                }
            }
            changed
        }
        other => {
            if *target == other {
                false
            } else {
                *target = other;
                true
            }
        }
    }
}

// ---------------------------------------------------------------------------
// JSONPath Parser & Evaluator
// ---------------------------------------------------------------------------

/// A compiled JSONPath or legacy RedisJSON path.
#[derive(Debug, Clone)]
pub struct JsonPath {
    /// `true` if the path started with `$` (JSONPath v2 array-wrapped semantics).
    pub is_v2: bool,
    pub segments: Vec<Segment>,
}

#[derive(Debug, Clone)]
pub enum Segment {
    Child(String),
    Index(isize),
    Wildcard,
    UnionKeys(Vec<String>),
    UnionIndices(Vec<isize>),
    Slice {
        start: Option<isize>,
        end: Option<isize>,
        step: usize,
    },
    RecursiveChild(String),
    RecursiveWildcard,
    RecursiveBracket(Box<Segment>),
    Filter(FilterExpr),
}

#[derive(Debug, Clone)]
pub enum FilterExpr {
    Or(Box<FilterExpr>, Box<FilterExpr>),
    And(Box<FilterExpr>, Box<FilterExpr>),
    Not(Box<FilterExpr>),
    Compare(CmpOp, Box<FilterExpr>, Box<FilterExpr>),
    Arith(ArithOp, Box<FilterExpr>, Box<FilterExpr>),
    UnaryNeg(Box<FilterExpr>),
    Current(Vec<Segment>),
    Root(Vec<Segment>),
    Literal(JsonValue),
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum CmpOp {
    Eq,
    Ne,
    Lt,
    Le,
    Gt,
    Ge,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ArithOp {
    Add,
    Sub,
    Mul,
    Div,
    Rem,
}

/// One concrete step from the root of a JSON document to a specific node.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum PathStep {
    Key(String),
    Index(usize),
}

impl JsonPath {
    /// Parse a RedisJSON path (either JSONPath starting with `$`, or legacy).
    pub fn parse(raw: &str) -> Result<JsonPath, String> {
        if raw.is_empty() || raw == "." {
            return Ok(JsonPath {
                is_v2: false,
                segments: Vec::new(),
            });
        }
        if raw == "$" {
            return Ok(JsonPath {
                is_v2: true,
                segments: Vec::new(),
            });
        }
        let (is_v2, normalized);
        let slice = if let Some(rest) = raw.strip_prefix('$') {
            is_v2 = true;
            if rest.is_empty() {
                return Ok(JsonPath {
                    is_v2: true,
                    segments: Vec::new(),
                });
            }
            if !rest.starts_with('.') && !rest.starts_with('[') {
                return Err(format!("ERR invalid path: {raw}"));
            }
            rest
        } else {
            is_v2 = false;
            if raw.starts_with('.') || raw.starts_with('[') {
                raw
            } else {
                normalized = format!(".{raw}");
                normalized.as_str()
            }
        };
        let mut parser = PathParser::new(slice);
        let segments = parser.parse_segments()?;
        if parser.pos < parser.bytes.len() {
            return Err(format!(
                "Error occurred at position {}, unexpected character",
                parser.pos + usize::from(is_v2)
            ));
        }
        Ok(JsonPath { is_v2, segments })
    }

    pub fn is_root(&self) -> bool {
        self.segments.is_empty()
    }

    /// True if every segment names a single deterministic child key or index
    /// (required by `JSON.SET ... NX`).
    pub fn is_static(&self) -> bool {
        self.segments
            .iter()
            .all(|s| matches!(s, Segment::Child(_) | Segment::Index(_)))
    }

    /// Select references to all matching nodes in traversal order.
    pub fn select<'a>(&self, root: &'a JsonValue) -> Vec<&'a JsonValue> {
        let mut out = Vec::new();
        eval_segments(root, root, &self.segments, &mut out);
        out
    }

    /// Select concrete paths to all matching nodes in traversal order.
    pub fn select_paths(&self, root: &JsonValue) -> Vec<Vec<PathStep>> {
        let mut out = Vec::new();
        let mut current_path = Vec::new();
        eval_segment_paths(root, root, &self.segments, &mut current_path, &mut out);
        out
    }
}

/// Resolve a concrete path to an immutable reference.
pub fn get_at<'a>(root: &'a JsonValue, path: &[PathStep]) -> Option<&'a JsonValue> {
    let mut cur = root;
    for step in path {
        match step {
            PathStep::Key(k) => cur = cur.obj_get(k)?,
            PathStep::Index(i) => {
                let JsonValue::Array(arr) = cur else {
                    return None;
                };
                cur = arr.get(*i)?;
            }
        }
    }
    Some(cur)
}

/// Resolve a concrete path to a mutable reference.
pub fn get_mut_at<'a>(root: &'a mut JsonValue, path: &[PathStep]) -> Option<&'a mut JsonValue> {
    let mut cur = root;
    for step in path {
        match step {
            PathStep::Key(k) => cur = cur.obj_get_mut(k)?,
            PathStep::Index(i) => {
                let JsonValue::Array(arr) = cur else {
                    return None;
                };
                cur = arr.get_mut(*i)?;
            }
        }
    }
    Some(cur)
}

/// Delete a concrete non-empty path from `root`. Returns `true` if deleted.
pub fn delete_at(root: &mut JsonValue, path: &[PathStep]) -> bool {
    let Some((last, parent)) = path.split_last() else {
        return false;
    };
    let Some(container) = get_mut_at(root, parent) else {
        return false;
    };
    match last {
        PathStep::Key(k) => container.obj_remove(k),
        PathStep::Index(i) => {
            if let JsonValue::Array(arr) = container {
                if *i < arr.len() {
                    arr.remove(*i);
                    return true;
                }
            }
            false
        }
    }
}

/// Sort and deduplicate concrete paths in safe reverse-deletion order:
/// deeper paths and higher array indices come first, and descendants of
/// another deleted path are dropped so deletions never double-count or shift
/// earlier indices.
pub fn normalize_delete_paths(mut paths: Vec<Vec<PathStep>>) -> Vec<Vec<PathStep>> {
    // Drop any path whose strict prefix is also in `paths`.
    paths.sort_by_key(Vec::len);
    let mut kept: Vec<Vec<PathStep>> = Vec::with_capacity(paths.len());
    'outer: for p in paths {
        for existing in &kept {
            if p.len() >= existing.len() && p[..existing.len()] == existing[..] {
                continue 'outer;
            }
        }
        kept.push(p);
    }
    // Order deepest first, and for identical prefixes put higher array indices first.
    kept.sort_by(|a, b| {
        for (sa, sb) in a.iter().zip(b.iter()) {
            if sa != sb {
                return match (sa, sb) {
                    (PathStep::Index(ia), PathStep::Index(ib)) => ib.cmp(ia),
                    (PathStep::Key(ka), PathStep::Key(kb)) => kb.cmp(ka),
                    (PathStep::Index(_), PathStep::Key(_)) => Ordering::Less,
                    (PathStep::Key(_), PathStep::Index(_)) => Ordering::Greater,
                };
            }
        }
        b.len().cmp(&a.len())
    });
    kept
}

// ---------------------------------------------------------------------------
// JSONPath Parser implementation
// ---------------------------------------------------------------------------

struct PathParser<'a> {
    src: &'a str,
    bytes: &'a [u8],
    pos: usize,
    depth: usize,
}

impl<'a> PathParser<'a> {
    fn new(src: &'a str) -> Self {
        Self {
            src,
            bytes: src.as_bytes(),
            pos: 0,
            depth: 0,
        }
    }

    fn with_depth<T>(&mut self, f: impl FnOnce(&mut Self) -> Result<T, String>) -> Result<T, String> {
        if self.depth >= MAX_JSON_DEPTH {
            return Err("ERR max JSONPath filter depth exceeded".to_string());
        }
        self.depth += 1;
        let res = f(self);
        self.depth -= 1;
        res
    }

    fn peek(&self) -> Option<u8> {
        self.bytes.get(self.pos).copied()
    }

    fn skip_ws(&mut self) {
        while matches!(self.peek(), Some(b' ' | b'\t' | b'\r' | b'\n')) {
            self.pos += 1;
        }
    }

    fn parse_segments(&mut self) -> Result<Vec<Segment>, String> {
        let mut segs = Vec::new();
        while let Some(b) = self.peek() {
            match b {
                b'.' => {
                    self.pos += 1;
                    if self.peek() == Some(b'.') {
                        self.pos += 1;
                        match self.peek() {
                            Some(b'*') => {
                                self.pos += 1;
                                segs.push(Segment::RecursiveWildcard);
                            }
                            Some(b'[') => {
                                let inner = self.parse_bracket()?;
                                segs.push(Segment::RecursiveBracket(Box::new(inner)));
                            }
                            _ => {
                                let ident = self.parse_ident()?;
                                segs.push(Segment::RecursiveChild(ident));
                            }
                        }
                    } else if self.peek() == Some(b'*') {
                        self.pos += 1;
                        segs.push(Segment::Wildcard);
                    } else if self.peek() == Some(b'[') {
                        // Tolerate `.[...]`
                        segs.push(self.parse_bracket()?);
                    } else {
                        let ident = self.parse_ident()?;
                        segs.push(Segment::Child(ident));
                    }
                }
                b'[' => {
                    segs.push(self.parse_bracket()?);
                }
                _ => break,
            }
        }
        Ok(segs)
    }

    fn parse_ident(&mut self) -> Result<String, String> {
        let start = self.pos;
        while let Some(&b) = self.bytes.get(self.pos) {
            if b.is_ascii_alphanumeric() || b == b'_' || b == b'-' || b >= 0x80 {
                self.pos += 1;
            } else {
                break;
            }
        }
        if self.pos == start {
            return Err(format!(
                "Error occurred at position {}, expected identifier",
                self.pos
            ));
        }
        Ok(self.src[start..self.pos].to_string())
    }

    fn parse_quoted_string(&mut self, quote: u8) -> Result<String, String> {
        debug_assert_eq!(self.peek(), Some(quote));
        self.pos += 1;
        let mut out = String::new();
        while let Some(&b) = self.bytes.get(self.pos) {
            if b == quote {
                self.pos += 1;
                return Ok(out);
            }
            if b == b'\\' {
                self.pos += 1;
                let Some(&esc) = self.bytes.get(self.pos) else {
                    return Err("unterminated escape in path".to_string());
                };
                self.pos += 1;
                match esc {
                    b'\'' => out.push('\''),
                    b'"' => out.push('"'),
                    b'\\' => out.push('\\'),
                    b'/' => out.push('/'),
                    b'n' => out.push('\n'),
                    b'r' => out.push('\r'),
                    b't' => out.push('\t'),
                    b'b' => out.push('\x08'),
                    b'f' => out.push('\x0c'),
                    b'u' => {
                        let Some(hex) = self.bytes.get(self.pos..self.pos + 4) else {
                            return Err("invalid unicode escape in path".to_string());
                        };
                        let s = std::str::from_utf8(hex).map_err(|_| "invalid unicode escape")?;
                        let cp = u32::from_str_radix(s, 16)
                            .map_err(|_| "invalid unicode escape")?;
                        self.pos += 4;
                        let ch = char::from_u32(cp).ok_or("invalid unicode scalar")?;
                        out.push(ch);
                    }
                    other => out.push(other as char),
                }
            } else {
                let ch = self.src[self.pos..]
                    .chars()
                    .next()
                    .ok_or("unterminated string in path")?;
                out.push(ch);
                self.pos += ch.len_utf8();
            }
        }
        Err("unterminated quoted string in path".to_string())
    }

    fn parse_isize(&mut self) -> Result<isize, String> {
        let start = self.pos;
        if self.peek() == Some(b'-') {
            self.pos += 1;
        }
        let digits_start = self.pos;
        while matches!(self.peek(), Some(b'0'..=b'9')) {
            self.pos += 1;
        }
        if self.pos == digits_start {
            return Err(format!(
                "Error occurred at position {}, expected integer",
                self.pos
            ));
        }
        self.src[start..self.pos]
            .parse::<isize>()
            .map_err(|_| "integer out of range in path".to_string())
    }

    fn parse_bracket(&mut self) -> Result<Segment, String> {
        debug_assert_eq!(self.peek(), Some(b'['));
        self.pos += 1;
        self.skip_ws();
        match self.peek() {
            Some(b'*') => {
                self.pos += 1;
                self.skip_ws();
                if self.peek() != Some(b']') {
                    return Err("expected `]` after `*`".to_string());
                }
                self.pos += 1;
                Ok(Segment::Wildcard)
            }
            Some(b'?') => {
                self.pos += 1;
                self.skip_ws();
                let has_paren = self.peek() == Some(b'(');
                if has_paren {
                    self.pos += 1;
                }
                let expr = self.with_depth(Self::parse_filter_or)?;
                self.skip_ws();
                if has_paren {
                    if self.peek() != Some(b')') {
                        return Err("expected `)` in filter expression".to_string());
                    }
                    self.pos += 1;
                    self.skip_ws();
                }
                if self.peek() != Some(b']') {
                    return Err("expected `]` after filter expression".to_string());
                }
                self.pos += 1;
                Ok(Segment::Filter(expr))
            }
            Some(q @ (b'\'' | b'"')) => {
                let first = self.parse_quoted_string(q)?;
                self.skip_ws();
                if self.peek() == Some(b']') {
                    self.pos += 1;
                    return Ok(Segment::Child(first));
                }
                let mut keys = vec![first];
                while self.peek() == Some(b',') {
                    self.pos += 1;
                    self.skip_ws();
                    let Some(nq @ (b'\'' | b'"')) = self.peek() else {
                        return Err("expected quoted key in union".to_string());
                    };
                    keys.push(self.parse_quoted_string(nq)?);
                    self.skip_ws();
                }
                if self.peek() != Some(b']') {
                    return Err("expected `]`".to_string());
                }
                self.pos += 1;
                Ok(Segment::UnionKeys(keys))
            }
            Some(b':') => self.parse_slice(None),
            Some(b'-' | b'0'..=b'9') => {
                let first = self.parse_isize()?;
                self.skip_ws();
                match self.peek() {
                    Some(b']') => {
                        self.pos += 1;
                        Ok(Segment::Index(first))
                    }
                    Some(b':') => self.parse_slice(Some(first)),
                    Some(b',') => {
                        let mut indices = vec![first];
                        while self.peek() == Some(b',') {
                            self.pos += 1;
                            self.skip_ws();
                            indices.push(self.parse_isize()?);
                            self.skip_ws();
                        }
                        if self.peek() != Some(b']') {
                            return Err("expected `]`".to_string());
                        }
                        self.pos += 1;
                        Ok(Segment::UnionIndices(indices))
                    }
                    _ => Err("expected `]`, `:`, or `,` in bracket selector".to_string()),
                }
            }
            _ => Err(format!(
                "Error occurred at position {}, invalid bracket selector",
                self.pos
            )),
        }
    }

    fn parse_slice(&mut self, start: Option<isize>) -> Result<Segment, String> {
        debug_assert_eq!(self.peek(), Some(b':'));
        self.pos += 1;
        self.skip_ws();
        let end = if matches!(self.peek(), Some(b'-' | b'0'..=b'9')) {
            let v = self.parse_isize()?;
            self.skip_ws();
            Some(v)
        } else {
            None
        };
        let step = if self.peek() == Some(b':') {
            self.pos += 1;
            self.skip_ws();
            if matches!(self.peek(), Some(b'0'..=b'9')) {
                let v = self.parse_isize()?;
                self.skip_ws();
                if v <= 0 {
                    return Err(format!(
                        "Error occurred at position {}, expected positive step",
                        self.pos
                    ));
                }
                v as usize
            } else if self.peek() == Some(b']') {
                1
            } else {
                return Err(format!(
                    "Error occurred at position {}, expected positive step",
                    self.pos
                ));
            }
        } else {
            1
        };
        if self.peek() != Some(b']') {
            return Err("expected `]` after slice".to_string());
        }
        self.pos += 1;
        Ok(Segment::Slice { start, end, step })
    }

    // --- Filter expression parser ---

    fn parse_filter_or(&mut self) -> Result<FilterExpr, String> {
        let mut left = self.parse_filter_and()?;
        loop {
            self.skip_ws();
            if self.bytes[self.pos..].starts_with(b"||") {
                self.pos += 2;
                let right = self.parse_filter_and()?;
                left = FilterExpr::Or(Box::new(left), Box::new(right));
            } else {
                break;
            }
        }
        Ok(left)
    }

    fn parse_filter_and(&mut self) -> Result<FilterExpr, String> {
        let mut left = self.parse_filter_not()?;
        loop {
            self.skip_ws();
            if self.bytes[self.pos..].starts_with(b"&&") {
                self.pos += 2;
                let right = self.parse_filter_not()?;
                left = FilterExpr::And(Box::new(left), Box::new(right));
            } else {
                break;
            }
        }
        Ok(left)
    }

    fn parse_filter_not(&mut self) -> Result<FilterExpr, String> {
        self.skip_ws();
        if self.peek() == Some(b'!') && !self.bytes[self.pos..].starts_with(b"!=") {
            self.pos += 1;
            let inner = self.with_depth(Self::parse_filter_not)?;
            return Ok(FilterExpr::Not(Box::new(inner)));
        }
        self.parse_filter_cmp()
    }

    fn parse_filter_cmp(&mut self) -> Result<FilterExpr, String> {
        let left = self.parse_filter_add()?;
        self.skip_ws();
        let rest = &self.bytes[self.pos..];
        let op = if rest.starts_with(b"==") {
            self.pos += 2;
            Some(CmpOp::Eq)
        } else if rest.starts_with(b"!=") {
            self.pos += 2;
            Some(CmpOp::Ne)
        } else if rest.starts_with(b"<=") {
            self.pos += 2;
            Some(CmpOp::Le)
        } else if rest.starts_with(b">=") {
            self.pos += 2;
            Some(CmpOp::Ge)
        } else if rest.starts_with(b"<") {
            self.pos += 1;
            Some(CmpOp::Lt)
        } else if rest.starts_with(b">") {
            self.pos += 1;
            Some(CmpOp::Gt)
        } else {
            None
        };
        if let Some(op) = op {
            let right = self.parse_filter_add()?;
            Ok(FilterExpr::Compare(op, Box::new(left), Box::new(right)))
        } else {
            Ok(left)
        }
    }

    fn parse_filter_add(&mut self) -> Result<FilterExpr, String> {
        let mut left = self.parse_filter_mul()?;
        loop {
            self.skip_ws();
            match self.peek() {
                Some(b'+') => {
                    self.pos += 1;
                    let right = self.parse_filter_mul()?;
                    left = FilterExpr::Arith(ArithOp::Add, Box::new(left), Box::new(right));
                }
                Some(b'-') => {
                    self.pos += 1;
                    let right = self.parse_filter_mul()?;
                    left = FilterExpr::Arith(ArithOp::Sub, Box::new(left), Box::new(right));
                }
                _ => break,
            }
        }
        Ok(left)
    }

    fn parse_filter_mul(&mut self) -> Result<FilterExpr, String> {
        let mut left = self.parse_filter_unary()?;
        loop {
            self.skip_ws();
            match self.peek() {
                Some(b'*') => {
                    self.pos += 1;
                    let right = self.parse_filter_unary()?;
                    left = FilterExpr::Arith(ArithOp::Mul, Box::new(left), Box::new(right));
                }
                Some(b'/') => {
                    self.pos += 1;
                    let right = self.parse_filter_unary()?;
                    left = FilterExpr::Arith(ArithOp::Div, Box::new(left), Box::new(right));
                }
                Some(b'%') => {
                    self.pos += 1;
                    let right = self.parse_filter_unary()?;
                    left = FilterExpr::Arith(ArithOp::Rem, Box::new(left), Box::new(right));
                }
                _ => break,
            }
        }
        Ok(left)
    }

    fn parse_filter_unary(&mut self) -> Result<FilterExpr, String> {
        self.skip_ws();
        if self.peek() == Some(b'-') && !matches!(self.bytes.get(self.pos + 1), Some(b'0'..=b'9'))
        {
            self.pos += 1;
            let inner = self.with_depth(Self::parse_filter_unary)?;
            return Ok(FilterExpr::UnaryNeg(Box::new(inner)));
        }
        if self.peek() == Some(b'+') {
            self.pos += 1;
            return self.with_depth(Self::parse_filter_unary);
        }
        self.parse_filter_primary()
    }

    fn parse_filter_primary(&mut self) -> Result<FilterExpr, String> {
        self.skip_ws();
        match self.peek() {
            Some(b'(') => {
                self.pos += 1;
                let expr = self.with_depth(Self::parse_filter_or)?;
                self.skip_ws();
                if self.peek() != Some(b')') {
                    return Err("expected `)` in filter".to_string());
                }
                self.pos += 1;
                Ok(expr)
            }
            Some(b'@') => {
                self.pos += 1;
                let segs = self.with_depth(Self::parse_segments)?;
                Ok(FilterExpr::Current(segs))
            }
            Some(b'$') => {
                self.pos += 1;
                let segs = self.with_depth(Self::parse_segments)?;
                Ok(FilterExpr::Root(segs))
            }
            Some(q @ (b'\'' | b'"')) => {
                let s = self.parse_quoted_string(q)?;
                Ok(FilterExpr::Literal(JsonValue::String(s)))
            }
            Some(b'-' | b'0'..=b'9') => {
                let start = self.pos;
                if self.peek() == Some(b'-') {
                    self.pos += 1;
                }
                while matches!(self.peek(), Some(b'0'..=b'9')) {
                    self.pos += 1;
                }
                let mut is_float = false;
                if self.peek() == Some(b'.') {
                    is_float = true;
                    self.pos += 1;
                    while matches!(self.peek(), Some(b'0'..=b'9')) {
                        self.pos += 1;
                    }
                }
                if matches!(self.peek(), Some(b'e' | b'E')) {
                    is_float = true;
                    self.pos += 1;
                    if matches!(self.peek(), Some(b'+' | b'-')) {
                        self.pos += 1;
                    }
                    while matches!(self.peek(), Some(b'0'..=b'9')) {
                        self.pos += 1;
                    }
                }
                let slice = &self.src[start..self.pos];
                let val = if !is_float {
                    if let Ok(i) = slice.parse::<i64>() {
                        JsonValue::Int(i)
                    } else if let Ok(u) = slice.parse::<u64>() {
                        JsonValue::UInt(u)
                    } else {
                        let f = slice
                            .parse::<f64>()
                            .map_err(|_| "invalid number in filter")?;
                        JsonValue::Float(f)
                    }
                } else {
                    let f = slice
                        .parse::<f64>()
                        .map_err(|_| "invalid number in filter")?;
                    JsonValue::Float(f)
                };
                Ok(FilterExpr::Literal(val))
            }
            _ => {
                let rest = &self.src[self.pos..];
                if rest.starts_with("true")
                    && !rest.as_bytes().get(4).is_some_and(|b| b.is_ascii_alphanumeric() || *b == b'_')
                {
                    self.pos += 4;
                    Ok(FilterExpr::Literal(JsonValue::Bool(true)))
                } else if rest.starts_with("false")
                    && !rest.as_bytes().get(5).is_some_and(|b| b.is_ascii_alphanumeric() || *b == b'_')
                {
                    self.pos += 5;
                    Ok(FilterExpr::Literal(JsonValue::Bool(false)))
                } else if rest.starts_with("null")
                    && !rest.as_bytes().get(4).is_some_and(|b| b.is_ascii_alphanumeric() || *b == b'_')
                {
                    self.pos += 4;
                    Ok(FilterExpr::Literal(JsonValue::Null))
                } else {
                    Err(format!(
                        "Error occurred at position {}, unexpected token in filter",
                        self.pos
                    ))
                }
            }
        }
    }
}

// ---------------------------------------------------------------------------
// JSONPath Evaluator
// ---------------------------------------------------------------------------

fn resolve_index(len: usize, idx: isize) -> Option<usize> {
    let i = if idx < 0 { len as isize + idx } else { idx };
    if i >= 0 && (i as usize) < len {
        Some(i as usize)
    } else {
        None
    }
}

fn resolve_slice(len: usize, start: Option<isize>, end: Option<isize>, step: usize) -> Vec<usize> {
    if step == 0 || len == 0 {
        return Vec::new();
    }
    let len_i = len as isize;
    let s = match start {
        Some(v) if v < 0 => (len_i + v).max(0) as usize,
        Some(v) => (v as usize).min(len),
        None => 0,
    };
    let e = match end {
        Some(v) if v < 0 => (len_i + v).max(0) as usize,
        Some(v) => (v as usize).min(len),
        None => len,
    };
    if s >= e {
        return Vec::new();
    }
    (s..e).step_by(step).collect()
}

fn eval_segments<'a>(
    root: &'a JsonValue,
    node: &'a JsonValue,
    segs: &[Segment],
    out: &mut Vec<&'a JsonValue>,
) {
    let Some((first, rest)) = segs.split_first() else {
        out.push(node);
        return;
    };
    match first {
        Segment::Child(key) => {
            if let Some(child) = node.obj_get(key) {
                eval_segments(root, child, rest, out);
            }
        }
        Segment::Index(idx) => {
            if let JsonValue::Array(arr) = node {
                if let Some(i) = resolve_index(arr.len(), *idx) {
                    eval_segments(root, &arr[i], rest, out);
                }
            }
        }
        Segment::Wildcard => match node {
            JsonValue::Array(arr) => {
                for item in arr {
                    eval_segments(root, item, rest, out);
                }
            }
            JsonValue::Object(entries) => {
                for (_, v) in entries {
                    eval_segments(root, v, rest, out);
                }
            }
            _ => {}
        },
        Segment::UnionKeys(keys) => {
            if let JsonValue::Object(_) = node {
                for k in keys {
                    if let Some(child) = node.obj_get(k) {
                        eval_segments(root, child, rest, out);
                    }
                }
            }
        }
        Segment::UnionIndices(indices) => {
            if let JsonValue::Array(arr) = node {
                for &idx in indices {
                    if let Some(i) = resolve_index(arr.len(), idx) {
                        eval_segments(root, &arr[i], rest, out);
                    }
                }
            }
        }
        Segment::Slice { start, end, step } => {
            if let JsonValue::Array(arr) = node {
                for i in resolve_slice(arr.len(), *start, *end, *step) {
                    eval_segments(root, &arr[i], rest, out);
                }
            }
        }
        Segment::Filter(expr) => match node {
            JsonValue::Array(arr) => {
                for item in arr {
                    if eval_filter_bool(expr, root, item) {
                        eval_segments(root, item, rest, out);
                    }
                }
            }
            JsonValue::Object(entries) => {
                for (_, v) in entries {
                    if eval_filter_bool(expr, root, v) {
                        eval_segments(root, v, rest, out);
                    }
                }
            }
            _ => {}
        },
        Segment::RecursiveChild(key) => {
            visit_descendants(node, &mut |cur| {
                if let Some(child) = cur.obj_get(key) {
                    eval_segments(root, child, rest, out);
                }
            });
        }
        Segment::RecursiveWildcard => {
            visit_descendants(node, &mut |cur| match cur {
                JsonValue::Array(arr) => {
                    for item in arr {
                        eval_segments(root, item, rest, out);
                    }
                }
                JsonValue::Object(entries) => {
                    for (_, v) in entries {
                        eval_segments(root, v, rest, out);
                    }
                }
                _ => {}
            });
        }
        Segment::RecursiveBracket(inner) => {
            let one = [inner.as_ref().clone()];
            visit_descendants(node, &mut |cur| {
                let mut matched = Vec::new();
                eval_segments(root, cur, &one, &mut matched);
                for m in matched {
                    eval_segments(root, m, rest, out);
                }
            });
        }
    }
}

fn visit_descendants<'a>(node: &'a JsonValue, f: &mut impl FnMut(&'a JsonValue)) {
    f(node);
    match node {
        JsonValue::Array(arr) => {
            for item in arr {
                visit_descendants(item, f);
            }
        }
        JsonValue::Object(entries) => {
            for (_, v) in entries {
                visit_descendants(v, f);
            }
        }
        _ => {}
    }
}

fn eval_segment_paths(
    root: &JsonValue,
    node: &JsonValue,
    segs: &[Segment],
    prefix: &mut Vec<PathStep>,
    out: &mut Vec<Vec<PathStep>>,
) {
    let Some((first, rest)) = segs.split_first() else {
        out.push(prefix.clone());
        return;
    };
    match first {
        Segment::Child(key) => {
            if let Some(child) = node.obj_get(key) {
                prefix.push(PathStep::Key(key.clone()));
                eval_segment_paths(root, child, rest, prefix, out);
                prefix.pop();
            }
        }
        Segment::Index(idx) => {
            if let JsonValue::Array(arr) = node {
                if let Some(i) = resolve_index(arr.len(), *idx) {
                    prefix.push(PathStep::Index(i));
                    eval_segment_paths(root, &arr[i], rest, prefix, out);
                    prefix.pop();
                }
            }
        }
        Segment::Wildcard => match node {
            JsonValue::Array(arr) => {
                for (i, item) in arr.iter().enumerate() {
                    prefix.push(PathStep::Index(i));
                    eval_segment_paths(root, item, rest, prefix, out);
                    prefix.pop();
                }
            }
            JsonValue::Object(entries) => {
                for (k, v) in entries {
                    prefix.push(PathStep::Key(k.clone()));
                    eval_segment_paths(root, v, rest, prefix, out);
                    prefix.pop();
                }
            }
            _ => {}
        },
        Segment::UnionKeys(keys) => {
            if let JsonValue::Object(_) = node {
                for k in keys {
                    if let Some(child) = node.obj_get(k) {
                        prefix.push(PathStep::Key(k.clone()));
                        eval_segment_paths(root, child, rest, prefix, out);
                        prefix.pop();
                    }
                }
            }
        }
        Segment::UnionIndices(indices) => {
            if let JsonValue::Array(arr) = node {
                for &idx in indices {
                    if let Some(i) = resolve_index(arr.len(), idx) {
                        prefix.push(PathStep::Index(i));
                        eval_segment_paths(root, &arr[i], rest, prefix, out);
                        prefix.pop();
                    }
                }
            }
        }
        Segment::Slice { start, end, step } => {
            if let JsonValue::Array(arr) = node {
                for i in resolve_slice(arr.len(), *start, *end, *step) {
                    prefix.push(PathStep::Index(i));
                    eval_segment_paths(root, &arr[i], rest, prefix, out);
                    prefix.pop();
                }
            }
        }
        Segment::Filter(expr) => match node {
            JsonValue::Array(arr) => {
                for (i, item) in arr.iter().enumerate() {
                    if eval_filter_bool(expr, root, item) {
                        prefix.push(PathStep::Index(i));
                        eval_segment_paths(root, item, rest, prefix, out);
                        prefix.pop();
                    }
                }
            }
            JsonValue::Object(entries) => {
                for (k, v) in entries {
                    if eval_filter_bool(expr, root, v) {
                        prefix.push(PathStep::Key(k.clone()));
                        eval_segment_paths(root, v, rest, prefix, out);
                        prefix.pop();
                    }
                }
            }
            _ => {}
        },
        Segment::RecursiveChild(key) => {
            visit_descendant_paths(node, prefix, &mut |cur, p| {
                if let Some(child) = cur.obj_get(key) {
                    p.push(PathStep::Key(key.clone()));
                    eval_segment_paths(root, child, rest, p, out);
                    p.pop();
                }
            });
        }
        Segment::RecursiveWildcard => {
            visit_descendant_paths(node, prefix, &mut |cur, p| match cur {
                JsonValue::Array(arr) => {
                    for (i, item) in arr.iter().enumerate() {
                        p.push(PathStep::Index(i));
                        eval_segment_paths(root, item, rest, p, out);
                        p.pop();
                    }
                }
                JsonValue::Object(entries) => {
                    for (k, v) in entries {
                        p.push(PathStep::Key(k.clone()));
                        eval_segment_paths(root, v, rest, p, out);
                        p.pop();
                    }
                }
                _ => {}
            });
        }
        Segment::RecursiveBracket(inner) => {
            let one = [inner.as_ref().clone()];
            visit_descendant_paths(node, prefix, &mut |cur, p| {
                let mut sub = Vec::new();
                eval_segment_paths(root, cur, &one, p, &mut sub);
                for mut sp in sub {
                    if let Some(target) = get_at(root, &sp) {
                        eval_segment_paths(root, target, rest, &mut sp, out);
                    }
                }
            });
        }
    }
}

fn visit_descendant_paths(
    node: &JsonValue,
    prefix: &mut Vec<PathStep>,
    f: &mut impl FnMut(&JsonValue, &mut Vec<PathStep>),
) {
    f(node, prefix);
    match node {
        JsonValue::Array(arr) => {
            for (i, item) in arr.iter().enumerate() {
                prefix.push(PathStep::Index(i));
                visit_descendant_paths(item, prefix, f);
                prefix.pop();
            }
        }
        JsonValue::Object(entries) => {
            for (k, v) in entries {
                prefix.push(PathStep::Key(k.clone()));
                visit_descendant_paths(v, prefix, f);
                prefix.pop();
            }
        }
        _ => {}
    }
}

enum FilterVal<'a> {
    Missing,
    Ref(&'a JsonValue),
    Owned(JsonValue),
}

impl FilterVal<'_> {
    fn as_ref(&self) -> Option<&JsonValue> {
        match self {
            FilterVal::Missing => None,
            FilterVal::Ref(v) => Some(v),
            FilterVal::Owned(v) => Some(v),
        }
    }

    fn is_truthy(&self) -> bool {
        match self.as_ref() {
            None => false,
            Some(JsonValue::Null) => false,
            Some(JsonValue::Bool(b)) => *b,
            Some(_) => true,
        }
    }
}

fn eval_filter_bool(expr: &FilterExpr, root: &JsonValue, current: &JsonValue) -> bool {
    match expr {
        FilterExpr::Or(a, b) => {
            eval_filter_bool(a, root, current) || eval_filter_bool(b, root, current)
        }
        FilterExpr::And(a, b) => {
            eval_filter_bool(a, root, current) && eval_filter_bool(b, root, current)
        }
        FilterExpr::Not(inner) => !eval_filter_bool(inner, root, current),
        FilterExpr::Compare(op, a, b) => {
            let va = eval_filter_val(a, root, current);
            let vb = eval_filter_val(b, root, current);
            let (Some(la), Some(rb)) = (va.as_ref(), vb.as_ref()) else {
                return false;
            };
            match op {
                CmpOp::Eq => la.filter_eq(rb),
                CmpOp::Ne => !la.filter_eq(rb),
                CmpOp::Lt | CmpOp::Le | CmpOp::Gt | CmpOp::Ge => {
                    let ord = match (la, rb) {
                        (
                            JsonValue::Int(_) | JsonValue::UInt(_) | JsonValue::Float(_),
                            JsonValue::Int(_) | JsonValue::UInt(_) | JsonValue::Float(_),
                        ) => compare_numbers(la, rb),
                        (JsonValue::String(s1), JsonValue::String(s2)) => Some(s1.cmp(s2)),
                        _ => None,
                    };
                    matches!(
                        (op, ord),
                        (CmpOp::Lt, Some(Ordering::Less))
                            | (CmpOp::Le, Some(Ordering::Less | Ordering::Equal))
                            | (CmpOp::Gt, Some(Ordering::Greater))
                            | (CmpOp::Ge, Some(Ordering::Greater | Ordering::Equal))
                    )
                }
            }
        }
        _ => eval_filter_val(expr, root, current).is_truthy(),
    }
}

fn eval_filter_val<'a>(
    expr: &'a FilterExpr,
    root: &'a JsonValue,
    current: &'a JsonValue,
) -> FilterVal<'a> {
    match expr {
        FilterExpr::Literal(v) => FilterVal::Ref(v),
        FilterExpr::Current(segs) => {
            let mut matched = Vec::new();
            eval_segments(root, current, segs, &mut matched);
            match matched.first() {
                Some(&v) => FilterVal::Ref(v),
                None => FilterVal::Missing,
            }
        }
        FilterExpr::Root(segs) => {
            let mut matched = Vec::new();
            eval_segments(root, root, segs, &mut matched);
            match matched.first() {
                Some(&v) => FilterVal::Ref(v),
                None => FilterVal::Missing,
            }
        }
        FilterExpr::UnaryNeg(inner) => {
            let Some(v) = eval_filter_val(inner, root, current).as_ref().and_then(JsonValue::as_f64)
            else {
                return FilterVal::Missing;
            };
            FilterVal::Owned(JsonValue::Float(-v))
        }
        FilterExpr::Arith(op, a, b) => {
            let Some(la) = eval_filter_val(a, root, current).as_ref().and_then(JsonValue::as_f64)
            else {
                return FilterVal::Missing;
            };
            let Some(rb) = eval_filter_val(b, root, current).as_ref().and_then(JsonValue::as_f64)
            else {
                return FilterVal::Missing;
            };
            let res = match op {
                ArithOp::Add => la + rb,
                ArithOp::Sub => la - rb,
                ArithOp::Mul => la * rb,
                ArithOp::Div => {
                    if rb == 0.0 {
                        return FilterVal::Missing;
                    }
                    la / rb
                }
                ArithOp::Rem => {
                    if rb == 0.0 {
                        return FilterVal::Missing;
                    }
                    la % rb
                }
            };
            if res.is_finite() {
                FilterVal::Owned(JsonValue::Float(res))
            } else {
                FilterVal::Missing
            }
        }
        FilterExpr::Or(..) | FilterExpr::And(..) | FilterExpr::Not(..) | FilterExpr::Compare(..) => {
            FilterVal::Owned(JsonValue::Bool(eval_filter_bool(expr, root, current)))
        }
    }
}

// ---------------------------------------------------------------------------
// CBOR Codec for Redis 8.12.2 ReJSON-RL RDB Module Type 7 (encver 4)
// ---------------------------------------------------------------------------

/// Encode a `JsonValue` as CBOR bytes (RFC 8949), matching Redis 8.12.2's
/// `ReJSON-RL` encver 4 payload.
pub fn encode_cbor(value: &JsonValue, out: &mut Vec<u8>) {
    match value {
        JsonValue::Null => out.push(0xf6),
        JsonValue::Bool(false) => out.push(0xf4),
        JsonValue::Bool(true) => out.push(0xf5),
        JsonValue::Int(i) if *i >= 0 => write_cbor_head(out, 0, *i as u64),
        JsonValue::Int(i) => {
            let n = (-1_i128 - (*i as i128)) as u64;
            write_cbor_head(out, 1, n);
        }
        JsonValue::UInt(u) => write_cbor_head(out, 0, *u),
        JsonValue::Float(f) => write_cbor_float(out, *f),
        JsonValue::String(s) => {
            write_cbor_head(out, 3, s.len() as u64);
            out.extend_from_slice(s.as_bytes());
        }
        JsonValue::Array(items) => {
            write_cbor_head(out, 4, items.len() as u64);
            for item in items {
                encode_cbor(item, out);
            }
        }
        JsonValue::Object(entries) => {
            write_cbor_head(out, 5, entries.len() as u64);
            for (k, v) in entries {
                write_cbor_head(out, 3, k.len() as u64);
                out.extend_from_slice(k.as_bytes());
                encode_cbor(v, out);
            }
        }
    }
}

fn write_cbor_head(out: &mut Vec<u8>, major: u8, val: u64) {
    let tag = major << 5;
    if val < 24 {
        out.push(tag | (val as u8));
    } else if val <= u8::MAX as u64 {
        out.push(tag | 24);
        out.push(val as u8);
    } else if val <= u16::MAX as u64 {
        out.push(tag | 25);
        out.extend_from_slice(&(val as u16).to_be_bytes());
    } else if val <= u32::MAX as u64 {
        out.push(tag | 26);
        out.extend_from_slice(&(val as u32).to_be_bytes());
    } else {
        out.push(tag | 27);
        out.extend_from_slice(&val.to_be_bytes());
    }
}

/// Write an IEEE 754 float in its shortest exact CBOR representation (f16, f32, or f64),
/// matching Redis 8.12.2's `ReJSON-RL` serializer.
fn write_cbor_float(out: &mut Vec<u8>, f: f64) {
    if let Some(h) = f64_to_f16_exact(f) {
        out.push(0xf9);
        out.extend_from_slice(&h.to_be_bytes());
        return;
    }
    let f32_val = f as f32;
    if f32_val.is_finite()
        && (f32_val as f64) == f
        && f32_val.is_sign_negative() == f.is_sign_negative()
    {
        out.push(0xfa);
        out.extend_from_slice(&f32_val.to_bits().to_be_bytes());
        return;
    }
    out.push(0xfb);
    out.extend_from_slice(&f.to_bits().to_be_bytes());
}

fn f64_to_f16_exact(f: f64) -> Option<u16> {
    let bits = f.to_bits();
    let sign = ((bits >> 63) as u16) << 15;
    let exp = ((bits >> 52) & 0x7ff) as i32;
    let frac = bits & ((1u64 << 52) - 1);
    if exp == 0 && frac == 0 {
        return Some(sign);
    }
    if exp == 0x7ff {
        return None;
    }
    let unbiased = exp - 1023;
    if (-14..=15).contains(&unbiased) {
        if (frac & ((1u64 << 42) - 1)) != 0 {
            return None;
        }
        let h_exp = ((unbiased + 15) as u16) << 10;
        let h_frac = (frac >> 42) as u16;
        let h = sign | h_exp | h_frac;
        if decode_f16(h).to_bits() == bits {
            return Some(h);
        }
    } else if (-24..=-15).contains(&unbiased) {
        let shift = (-14 - unbiased) as u32;
        let mant = (1u64 << 52) | frac;
        let keep_shift = 42 + shift;
        if (mant & ((1u64 << keep_shift) - 1)) != 0 {
            return None;
        }
        let h = sign | ((mant >> keep_shift) as u16);
        if decode_f16(h).to_bits() == bits {
            return Some(h);
        }
    }
    None
}

fn decode_f16(bits: u16) -> f64 {
    let sign = if (bits & 0x8000) != 0 { -1.0 } else { 1.0 };
    let exp = (bits >> 10) & 0x1f;
    let frac = bits & 0x03ff;
    if exp == 0 {
        if frac == 0 {
            sign * 0.0
        } else {
            sign * (frac as f64) * 2.0_f64.powi(-24)
        }
    } else if exp == 31 {
        if frac == 0 {
            sign * f64::INFINITY
        } else {
            f64::NAN
        }
    } else {
        sign * (1.0 + (frac as f64) / 1024.0) * 2.0_f64.powi(exp as i32 - 15)
    }
}

/// Error returned when a CBOR payload is malformed or unsupported.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct CborError;

/// Decode CBOR bytes (RFC 8949 + RFC 8746 typed arrays used by Redis 8.12.2)
/// into a `JsonValue`. Rejects malformed, truncated, over-deep, or non-finite data.
pub fn decode_cbor(data: &[u8]) -> Result<JsonValue, CborError> {
    let mut dec = CborDecoder { data, pos: 0 };
    let value = dec.read_value(0).map_err(|()| CborError)?;
    if dec.pos != dec.data.len() {
        return Err(CborError);
    }
    Ok(value)
}

struct CborDecoder<'a> {
    data: &'a [u8],
    pos: usize,
}

impl<'a> CborDecoder<'a> {
    fn read_u8(&mut self) -> Result<u8, ()> {
        let &b = self.data.get(self.pos).ok_or(())?;
        self.pos += 1;
        Ok(b)
    }

    fn read_bytes(&mut self, n: usize) -> Result<&'a [u8], ()> {
        let end = self.pos.checked_add(n).ok_or(())?;
        let slice = self.data.get(self.pos..end).ok_or(())?;
        self.pos = end;
        Ok(slice)
    }

    fn read_arg(&mut self, ai: u8) -> Result<u64, ()> {
        match ai {
            0..=23 => Ok(ai as u64),
            24 => Ok(self.read_u8()? as u64),
            25 => {
                let b = self.read_bytes(2)?;
                Ok(u16::from_be_bytes([b[0], b[1]]) as u64)
            }
            26 => {
                let b = self.read_bytes(4)?;
                Ok(u32::from_be_bytes([b[0], b[1], b[2], b[3]]) as u64)
            }
            27 => {
                let b = self.read_bytes(8)?;
                Ok(u64::from_be_bytes([
                    b[0], b[1], b[2], b[3], b[4], b[5], b[6], b[7],
                ]))
            }
            _ => Err(()),
        }
    }

    fn read_value(&mut self, depth: usize) -> Result<JsonValue, ()> {
        if depth > MAX_JSON_DEPTH {
            return Err(());
        }
        let head = self.read_u8()?;
        let major = head >> 5;
        let ai = head & 0x1f;
        match major {
            0 => {
                let v = self.read_arg(ai)?;
                Ok(from_u64(v))
            }
            1 => {
                let v = self.read_arg(ai)?;
                if v <= i64::MAX as u64 {
                    Ok(JsonValue::Int((-1_i128 - (v as i128)) as i64))
                } else {
                    Err(())
                }
            }
            3 => self.read_text_string(ai).map(JsonValue::String),
            4 => {
                if ai == 31 {
                    let mut items = Vec::new();
                    while self.data.get(self.pos) != Some(&0xff) {
                        items.push(self.read_value(depth + 1)?);
                    }
                    self.pos += 1;
                    Ok(JsonValue::Array(items))
                } else {
                    let len = usize::try_from(self.read_arg(ai)?).map_err(|_| ())?;
                    // Each element takes at least 1 byte in CBOR.
                    if len > self.data.len() - self.pos {
                        return Err(());
                    }
                    let mut items = Vec::with_capacity(len);
                    for _ in 0..len {
                        items.push(self.read_value(depth + 1)?);
                    }
                    Ok(JsonValue::Array(items))
                }
            }
            5 => {
                if ai == 31 {
                    let mut obj = JsonValue::Object(Vec::new());
                    while self.data.get(self.pos) != Some(&0xff) {
                        let k_head = self.read_u8()?;
                        if (k_head >> 5) != 3 {
                            return Err(());
                        }
                        let k = self.read_text_string(k_head & 0x1f)?;
                        let v = self.read_value(depth + 1)?;
                        obj.obj_set(k, v);
                    }
                    self.pos += 1;
                    Ok(obj)
                } else {
                    let len = usize::try_from(self.read_arg(ai)?).map_err(|_| ())?;
                    // Each entry takes at least 2 bytes.
                    if len.saturating_mul(2) > self.data.len() - self.pos {
                        return Err(());
                    }
                    let mut obj = JsonValue::Object(Vec::with_capacity(len));
                    for _ in 0..len {
                        let k_head = self.read_u8()?;
                        if (k_head >> 5) != 3 {
                            return Err(());
                        }
                        let k = self.read_text_string(k_head & 0x1f)?;
                        let v = self.read_value(depth + 1)?;
                        obj.obj_set(k, v);
                    }
                    Ok(obj)
                }
            }
            6 => {
                let tag = self.read_arg(ai)?;
                if (64..=87).contains(&tag) {
                    self.read_typed_array(tag)
                } else {
                    // Other tags: decode wrapped value.
                    self.read_value(depth + 1)
                }
            }
            7 => match ai {
                20 => Ok(JsonValue::Bool(false)),
                21 => Ok(JsonValue::Bool(true)),
                22 => Ok(JsonValue::Null),
                25 => {
                    let b = self.read_bytes(2)?;
                    let f = decode_f16(u16::from_be_bytes([b[0], b[1]]));
                    if !f.is_finite() {
                        return Err(());
                    }
                    Ok(JsonValue::Float(f))
                }
                26 => {
                    let b = self.read_bytes(4)?;
                    let f = f32::from_be_bytes([b[0], b[1], b[2], b[3]]) as f64;
                    if !f.is_finite() {
                        return Err(());
                    }
                    Ok(JsonValue::Float(f))
                }
                27 => {
                    let b = self.read_bytes(8)?;
                    let f = f64::from_be_bytes([
                        b[0], b[1], b[2], b[3], b[4], b[5], b[6], b[7],
                    ]);
                    if !f.is_finite() {
                        return Err(());
                    }
                    Ok(JsonValue::Float(f))
                }
                _ => Err(()),
            },
            _ => Err(()),
        }
    }

    fn read_text_string(&mut self, ai: u8) -> Result<String, ()> {
        if ai == 31 {
            let mut out = String::new();
            while self.data.get(self.pos) != Some(&0xff) {
                let h = self.read_u8()?;
                if (h >> 5) != 3 || (h & 0x1f) == 31 {
                    return Err(());
                }
                let len = usize::try_from(self.read_arg(h & 0x1f)?).map_err(|_| ())?;
                let bytes = self.read_bytes(len)?;
                let s = std::str::from_utf8(bytes).map_err(|_| ())?;
                out.push_str(s);
            }
            self.pos += 1;
            Ok(out)
        } else {
            let len = usize::try_from(self.read_arg(ai)?).map_err(|_| ())?;
            let bytes = self.read_bytes(len)?;
            std::str::from_utf8(bytes)
                .map(str::to_string)
                .map_err(|_| ())
        }
    }

    fn read_byte_string(&mut self) -> Result<Vec<u8>, ()> {
        let head = self.read_u8()?;
        if (head >> 5) != 2 {
            return Err(());
        }
        let ai = head & 0x1f;
        if ai == 31 {
            let mut out = Vec::new();
            while self.data.get(self.pos) != Some(&0xff) {
                let h = self.read_u8()?;
                if (h >> 5) != 2 || (h & 0x1f) == 31 {
                    return Err(());
                }
                let len = usize::try_from(self.read_arg(h & 0x1f)?).map_err(|_| ())?;
                out.extend_from_slice(self.read_bytes(len)?);
            }
            self.pos += 1;
            Ok(out)
        } else {
            let len = usize::try_from(self.read_arg(ai)?).map_err(|_| ())?;
            Ok(self.read_bytes(len)?.to_vec())
        }
    }

    /// Decode RFC 8746 CBOR Typed Arrays (tags 64..=87), which Redis 8.12.2's
    /// `ReJSON-RL` module emits for homogeneous numeric arrays.
    fn read_typed_array(&mut self, tag: u64) -> Result<JsonValue, ()> {
        let raw = self.read_byte_string()?;
        let items = match tag {
            // u8 / u8 clamped
            64 | 68 => raw.into_iter().map(|b| JsonValue::Int(b as i64)).collect(),
            // u16 BE / LE
            65 | 69 => {
                if raw.len() % 2 != 0 {
                    return Err(());
                }
                raw.chunks_exact(2)
                    .map(|c| {
                        let v = if tag == 65 {
                            u16::from_be_bytes([c[0], c[1]])
                        } else {
                            u16::from_le_bytes([c[0], c[1]])
                        };
                        JsonValue::Int(v as i64)
                    })
                    .collect()
            }
            // u32 BE / LE
            66 | 70 => {
                if raw.len() % 4 != 0 {
                    return Err(());
                }
                raw.chunks_exact(4)
                    .map(|c| {
                        let v = if tag == 66 {
                            u32::from_be_bytes([c[0], c[1], c[2], c[3]])
                        } else {
                            u32::from_le_bytes([c[0], c[1], c[2], c[3]])
                        };
                        JsonValue::Int(v as i64)
                    })
                    .collect()
            }
            // u64 BE / LE
            67 | 71 => {
                if raw.len() % 8 != 0 {
                    return Err(());
                }
                raw.chunks_exact(8)
                    .map(|c| {
                        let arr = [c[0], c[1], c[2], c[3], c[4], c[5], c[6], c[7]];
                        let v = if tag == 67 {
                            u64::from_be_bytes(arr)
                        } else {
                            u64::from_le_bytes(arr)
                        };
                        from_u64(v)
                    })
                    .collect()
            }
            // i8
            72 => raw
                .into_iter()
                .map(|b| JsonValue::Int((b as i8) as i64))
                .collect(),
            // i16 BE / LE
            73 | 77 => {
                if raw.len() % 2 != 0 {
                    return Err(());
                }
                raw.chunks_exact(2)
                    .map(|c| {
                        let v = if tag == 73 {
                            i16::from_be_bytes([c[0], c[1]])
                        } else {
                            i16::from_le_bytes([c[0], c[1]])
                        };
                        JsonValue::Int(v as i64)
                    })
                    .collect()
            }
            // i32 BE / LE
            74 | 78 => {
                if raw.len() % 4 != 0 {
                    return Err(());
                }
                raw.chunks_exact(4)
                    .map(|c| {
                        let v = if tag == 74 {
                            i32::from_be_bytes([c[0], c[1], c[2], c[3]])
                        } else {
                            i32::from_le_bytes([c[0], c[1], c[2], c[3]])
                        };
                        JsonValue::Int(v as i64)
                    })
                    .collect()
            }
            // i64 BE / LE
            75 | 79 => {
                if raw.len() % 8 != 0 {
                    return Err(());
                }
                raw.chunks_exact(8)
                    .map(|c| {
                        let arr = [c[0], c[1], c[2], c[3], c[4], c[5], c[6], c[7]];
                        let v = if tag == 75 {
                            i64::from_be_bytes(arr)
                        } else {
                            i64::from_le_bytes(arr)
                        };
                        JsonValue::Int(v)
                    })
                    .collect()
            }
            // f16 BE / LE
            80 | 84 => {
                if raw.len() % 2 != 0 {
                    return Err(());
                }
                let mut out = Vec::with_capacity(raw.len() / 2);
                for c in raw.chunks_exact(2) {
                    let bits = if tag == 80 {
                        u16::from_be_bytes([c[0], c[1]])
                    } else {
                        u16::from_le_bytes([c[0], c[1]])
                    };
                    let f = decode_f16(bits);
                    if !f.is_finite() {
                        return Err(());
                    }
                    out.push(JsonValue::Float(f));
                }
                out
            }
            // f32 BE / LE
            81 | 85 => {
                if raw.len() % 4 != 0 {
                    return Err(());
                }
                let mut out = Vec::with_capacity(raw.len() / 4);
                for c in raw.chunks_exact(4) {
                    let arr = [c[0], c[1], c[2], c[3]];
                    let f = if tag == 81 {
                        f32::from_be_bytes(arr) as f64
                    } else {
                        f32::from_le_bytes(arr) as f64
                    };
                    if !f.is_finite() {
                        return Err(());
                    }
                    out.push(JsonValue::Float(f));
                }
                out
            }
            // f64 BE / LE
            82 | 86 => {
                if raw.len() % 8 != 0 {
                    return Err(());
                }
                let mut out = Vec::with_capacity(raw.len() / 8);
                for c in raw.chunks_exact(8) {
                    let arr = [c[0], c[1], c[2], c[3], c[4], c[5], c[6], c[7]];
                    let f = if tag == 82 {
                        f64::from_be_bytes(arr)
                    } else {
                        f64::from_le_bytes(arr)
                    };
                    if !f.is_finite() {
                        return Err(());
                    }
                    out.push(JsonValue::Float(f));
                }
                out
            }
            _ => return Err(()),
        };
        Ok(JsonValue::Array(items))
    }
}
