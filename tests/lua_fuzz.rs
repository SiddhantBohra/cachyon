//! A seeded, deterministic fuzzer for the Lua interpreter: scripts generated
//! from a seed are run by `cachyon::lua::script::ScriptEnv` and, with
//! `EVAL`, by the reference Redis, and the two replies must be the same
//! bytes.
//!
//! ```text
//! CACHYON_COMPAT_REDIS=127.0.0.1:6433 cargo test --release --test lua_fuzz -- --nocapture
//! ```
//!
//! * Without `CACHYON_COMPAT_REDIS` there is nothing to compare with and
//!   the test only says so.
//! * `CACHYON_LUA_FUZZ_SEEDS=from..to` chooses the seeds (default `0..60`).
//! * `CACHYON_LUA_FUZZ_ONLY=name` runs one generator (see [`GENERATORS`]).
//! * `CACHYON_LUA_FUZZ_REDIS2=host:port` names a second reference. A case
//!   the two references answer differently is counted as dependent on the
//!   platform and does not fail the run.
//!
//! Each seed gives one script per generator. A script is a list of small
//! independent cases, each run under `pcall` and adding one string to the
//! array the script returns, so error messages are compared as well as
//! values. Every script is bounded: no generated loop runs more than a few
//! hundred times, token soup is only compiled and never run, and no reply
//! is larger than a few kilobytes. A script that differs is written to
//! `target/lua_fuzz/` so it can be replayed.
//!
//! What the generators cover:
//!
//! * `tables` — one table taken through a random sequence of stores,
//!   deletions, `table.insert`/`remove`, loops and constructor shapes, with
//!   `#t` and the full `pairs` order written out along the way.
//! * `sort` — `table.sort` with comparators that record how often and with
//!   what they are called.
//! * `expr` — arithmetic, comparison, concatenation and logic over values
//!   of every type, as locals, upvalues, fields and constants.
//! * `convert` — strings to numbers and back.
//! * `format` — `string.format` with random specifications and arguments.
//! * `pattern` — `find`, `match`, `gmatch` and `gsub` with random patterns.
//! * `strings` — the other string functions with random arguments.
//! * `logic` — `and`/`or`/`not` with operands that log their evaluation, in
//!   every statement position.
//! * `multi` — argument lists, multiple results, varargs and assignment.
//! * `syntax` — token soup and mutated programs, compiled only.
//! * `bit`, `cjson`, `struct`, `cmsgpack` — the libraries of the sandbox.
//! * `meta` — operators, indexing and calls on tables with random sets of
//!   metamethods that log how they are called.
//! * `coro` — coroutine bodies put together from yields, errors, nested
//!   coroutines and yields across calls that cannot be yielded across.
//! * `closure` — nested blocks, loops and functions whose closures share
//!   or do not share the locals they capture.
//! * `errors` — failing chunks with line breaks anywhere: what a message
//!   calls the value at fault, and the line it names.

use std::fmt::Write as _;
use std::time::{Duration, Instant};

use bytes::BytesMut;
use cachyon::lua::script::{Limits, ScriptEnv};
use cachyon::resp::Resp;

#[path = "lua/harness.rs"]
mod harness;

use harness::Reference;

// ---------------------------------------------------------------------------
// Random numbers
// ---------------------------------------------------------------------------

/// SplitMix64: small, and the same on every platform.
struct Rng(u64);

impl Rng {
    fn new(seed: u64, stream: u64) -> Rng {
        let mut r = Rng(seed.wrapping_mul(0x9E37_79B9_7F4A_7C15) ^ stream.wrapping_mul(0xD1B5_4A32_D192_ED03));
        r.next();
        r
    }

    fn next(&mut self) -> u64 {
        self.0 = self.0.wrapping_add(0x9E37_79B9_7F4A_7C15);
        let mut z = self.0;
        z = (z ^ (z >> 30)).wrapping_mul(0xBF58_476D_1CE4_E5B9);
        z = (z ^ (z >> 27)).wrapping_mul(0x94D0_49BB_1331_11EB);
        z ^ (z >> 31)
    }

    fn below(&mut self, n: usize) -> usize {
        (self.next() % n as u64) as usize
    }

    /// A number in `lo..=hi`.
    fn range(&mut self, lo: i64, hi: i64) -> i64 {
        lo + (self.next() % (hi - lo + 1) as u64) as i64
    }

    fn chance(&mut self, percent: u64) -> bool {
        self.next() % 100 < percent
    }

    fn pick<'a>(&mut self, items: &[&'a str]) -> &'a str {
        items[self.below(items.len())]
    }
}

// ---------------------------------------------------------------------------
// Scripts
// ---------------------------------------------------------------------------

/// What every script starts with, on one line: the array of results, and
/// the functions that write a value so that it reads the same wherever it
/// was computed.
const PREAMBLE: &str = "local out = {} \
local function R(v) local ty = type(v) if ty == 'number' then if v ~= v then return 'nan' end return string.format('%.17g', v) elseif ty == 'string' then return '\"' .. v .. '\"' elseif ty == 'boolean' or ty == 'nil' then return tostring(v) else return ty end end \
local function P(ok, ...) local n = select('#', ...) local s = (ok and 'ok' or 'err') .. n for i = 1, n do s = s .. ' ' .. R((select(i, ...))) end return s end \
local function A(...) out[#out + 1] = P(...) end";

struct Script {
    source: String,
    /// What produced each element of the reply, for the report.
    parts: Vec<String>,
}

/// A script made of independent cases.
struct Batch {
    lines: Vec<String>,
    parts: Vec<String>,
}

impl Batch {
    fn new(setup: &str) -> Batch {
        let mut lines = vec![PREAMBLE.to_string()];
        if !setup.is_empty() {
            lines.push(setup.to_string());
        }
        Batch { lines, parts: Vec::new() }
    }

    /// A case: the body of a function, called under `pcall`.
    fn case(&mut self, body: String) {
        self.lines.push(format!("A(pcall(function(...) {body} end))"));
        self.parts.push(body);
    }

    /// A case with statements of its own around the protected call.
    fn case_with(&mut self, before: &str, body: String) {
        self.lines.push(format!("do {before} A(pcall(function(...) {body} end)) end"));
        self.parts.push(format!("{before} | {body}"));
    }

    fn finish(mut self) -> Script {
        self.lines.push("return out".to_string());
        Script { source: self.lines.join("\n"), parts: self.parts }
    }
}

/// A Lua string literal for these bytes.
fn quote(bytes: &[u8]) -> String {
    let mut s = String::from("\"");
    for &b in bytes {
        match b {
            b'"' => s.push_str("\\\""),
            b'\\' => s.push_str("\\\\"),
            0x20..=0x7e => s.push(b as char),
            _ => write!(s, "\\{b:03}").unwrap(),
        }
    }
    s.push('"');
    s
}

fn letters(r: &mut Rng, alphabet: &[u8], min: usize, max: usize) -> Vec<u8> {
    let n = r.range(min as i64, max as i64) as usize;
    (0..n).map(|_| alphabet[r.below(alphabet.len())]).collect()
}

// ---------------------------------------------------------------------------
// tables
// ---------------------------------------------------------------------------

fn table_key(r: &mut Rng) -> String {
    match r.below(100) {
        0..=29 => r.range(1, 20).to_string(),
        30..=39 => r.range(1, 70).to_string(),
        40..=45 => r.range(-5, 0).to_string(),
        46..=50 => r.pick(&["2^24", "2^26", "2^26+1", "2^31-1", "2^31", "2^32", "2^53", "-2^31", "2^31+1", "-2^31-1", "1e15"]).to_string(),
        51..=57 => {
            let k = r.range(1, 12);
            let d = r.range(-1, 1);
            format!("{}", (1i64 << k) + d)
        }
        58..=64 => r.pick(&["0.5", "1.5", "2.5", "-1.5", "1e100", "1/3", "2^0.5", "1e300*1e10", "-1e300*1e10", "2^-1074", "-0", "0.1"]).to_string(),
        65..=69 => r.pick(&["6/2", "2^3", "10.0", "1e1", "4/4", "2^4", "0.5+0.5", "100/10"]).to_string(),
        70..=84 => quote(&letters(r, b"abcxyz_", 1, 3)),
        85..=88 => quote(r.pick(&["1", "2", "10", "0", "-1", "1.0"]).as_bytes()),
        89..=92 => quote(&letters(r, b"abcdefghijklmnopqrstuvwxyz0123456789", 30, 90)),
        // Long keys that differ in a few bytes only: the reference hashes
        // every byte of a string, stock Lua 5.1 only some.
        93..=94 => {
            let unit = quote(&letters(r, b"ab", 1, 3));
            let tail = quote(&letters(r, b"abc", 0, 2));
            format!("string.rep({unit}, {}) .. {tail} .. string.rep('z', {})", r.range(15, 200), r.range(0, 60))
        }
        95..=97 => "true".to_string(),
        _ => "false".to_string(),
    }
}

fn table_value(r: &mut Rng) -> String {
    match r.below(10) {
        0..=4 => r.range(-9, 99).to_string(),
        5..=6 => quote(&letters(r, b"abc", 1, 3)),
        7 => "true".to_string(),
        8 => "false".to_string(),
        _ => r.pick(&["0.5", "1e100", "-0", "2^53"]).to_string(),
    }
}

/// A table constructor: positional items, keyed items and names in any
/// order, sometimes with holes, sometimes long enough to be flushed in
/// several steps, sometimes ending in a call or `...`.
fn constructor(r: &mut Rng, keys: &[String]) -> String {
    let n = match r.below(10) {
        0 => 0,
        1..=6 => r.range(1, 12),
        7..=8 => r.range(13, 60),
        _ => r.range(45, 130),
    };
    let keyed = r.below(4) * 15;
    let mut items = Vec::new();
    for _ in 0..n {
        if r.chance(keyed as u64) {
            if r.chance(40) {
                items.push(format!("{} = {}", String::from_utf8(letters(r, b"abcxyz_", 1, 3)).unwrap(), table_value(r)));
            } else {
                items.push(format!("[{}] = {}", keys[r.below(keys.len())], table_value(r)));
            }
        } else if r.chance(6) {
            items.push("nil".to_string());
        } else {
            items.push(table_value(r));
        }
    }
    match r.below(8) {
        0 => items.push(format!("F({})", r.range(0, 9))),
        1 => items.push("...".to_string()),
        _ => {}
    }
    let fill = (0..r.range(0, 6)).map(|_| table_value(r)).collect::<Vec<_>>().join(", ");
    format!("(function(...) return {{{}}} end)({fill})", items.join(", "))
}

fn gen_tables(r: &mut Rng) -> Script {
    let keys: Vec<String> = (0..r.range(8, 30)).map(|_| table_key(r)).collect();
    let mut lines = vec![
        PREAMBLE.to_string(),
        "local function K(k) local ty = type(k) if ty == 'number' then return string.format('%.17g', k) elseif ty == 'string' then if #k > 12 then return '<' .. #k .. k:sub(1, 6) .. '>' end return '\"' .. k .. '\"' else return tostring(k) end end \
local function D(t) local p = {} local h = 0 for k, v in pairs(t) do local e = K(k) .. '=' .. K(v) p[#p + 1] = e h = (h * 31 + #e * 7 + e:byte(1) + e:byte(#e) * 3 + e:byte(math.ceil(#e / 2))) % 1000003 end \
if #p > 100 then out[#out + 1] = #t .. '|' .. #p .. '|' .. h .. '|' .. table.concat(p, ' ', 1, 50) .. ' ... ' .. table.concat(p, ' ', #p - 29) else out[#out + 1] = #t .. '|' .. table.concat(p, ' ') end end \
local function F(n) if n == 0 then return end return n, F(n - 1) end"
            .to_string(),
    ];
    let mut parts = Vec::new();
    lines.push(format!("local t = {}", constructor(r, &keys)));
    lines.push("D(t)".to_string());
    parts.push("after the constructor".to_string());
    let ops = r.range(20, 110);
    let mut since = 0;
    for _ in 0..ops {
        let key = keys[r.below(keys.len())].clone();
        let val = table_value(r);
        let reported = |lines: &mut Vec<String>, parts: &mut Vec<String>, line: String| {
            parts.push(line.clone());
            lines.push(line);
        };
        match r.below(100) {
            0..=27 => lines.push(format!("t[{key}] = {val}")),
            28..=42 => lines.push(format!("t[{key}] = nil")),
            43..=50 => lines.push(format!("t[#t + 1] = {val}")),
            51..=54 => lines.push("t[#t] = nil".to_string()),
            55..=59 => lines.push(format!("if #t < 300 then table.insert(t, {val}) end")),
            60..=63 => lines.push(format!("if #t < 300 then table.insert(t, {}, {val}) end", r.range(-1, 12))),
            64..=67 => lines.push("if #t < 300 then table.remove(t) end".to_string()),
            68..=70 => lines.push(format!("if #t < 300 then table.remove(t, {}) end", r.range(-1, 12))),
            71..=76 => {
                let a = r.range(-2, 40);
                let b = a + r.range(0, 40);
                match r.below(4) {
                    0 => lines.push(format!("for i = {a}, {b} do t[i] = i end")),
                    1 => lines.push(format!("for i = {b}, {a}, -1 do t[i] = i end")),
                    2 => lines.push(format!("for i = {a}, {b} do t[i] = nil end")),
                    _ => lines.push(format!("for i = {a}, {b}, 2 do t[i + 0.5] = i t['k' .. i] = i end")),
                }
            }
            77..=79 => lines.push(
                r.pick(&[
                    "for k, v in pairs(t) do if type(k) == 'number' and k % 2 == 0 then t[k] = nil end end",
                    "for k, v in pairs(t) do if type(k) == 'string' then t[k] = nil end end",
                    "for k, v in pairs(t) do t[k] = v end",
                    "for k, v in pairs(t) do if type(v) == 'number' then t[k] = v + 1 else t[k] = nil end end",
                    "for k in pairs(t) do t[k] = nil end",
                ])
                .to_string(),
            ),
            80..=82 => reported(&mut lines, &mut parts, format!("A(pcall(next, t, {key}))")),
            83..=84 => reported(&mut lines, &mut parts, "A(pcall(function() if #t < 300 then return select('#', unpack(t)) end end))".to_string()),
            85..=86 => reported(&mut lines, &mut parts, "A(pcall(function() if #t < 300 then return table.concat(t, ',') end end))".to_string()),
            87..=88 => reported(&mut lines, &mut parts, "A(pcall(function() return table.maxn(t), table.getn(t), (next(t)) end))".to_string()),
            89..=90 => reported(&mut lines, &mut parts, "A(pcall(function() if #t < 300 then table.sort(t) end end))".to_string()),
            91..=92 => {
                lines.push(format!("t = {}", constructor(r, &keys)));
                since = 100;
            }
            93..=94 => reported(&mut lines, &mut parts, format!("A(pcall(function() return t[{key}], rawget(t, {key}), #t end))")),
            95..=96 => lines.push(format!("rawset(t, {key}, {val})")),
            _ => lines.push(format!("t[{key}], t[{}] = {val}, {}", keys[r.below(keys.len())], table_value(r))),
        }
        since += 1;
        if since > r.range(3, 14) {
            lines.push("D(t)".to_string());
            parts.push(format!("the table after line {}", lines.len() - 1));
            since = 0;
        }
    }
    lines.push("D(t)".to_string());
    parts.push("the table at the end".to_string());
    lines.push("return out".to_string());
    Script { source: lines.join("\n"), parts }
}

// ---------------------------------------------------------------------------
// sort
// ---------------------------------------------------------------------------

fn gen_sort(r: &mut Rng) -> Script {
    let mut b = Batch::new("");
    for _ in 0..12 {
        let n = match r.below(10) {
            0 => r.range(0, 3),
            1..=6 => r.range(4, 30),
            7..=8 => r.range(31, 80),
            _ => r.range(81, 200),
        };
        let spread = *[2i64, 5, 50, 1000].get(r.below(4)).unwrap();
        let mut vals: Vec<i64> = (0..n).map(|_| r.range(0, spread)).collect();
        match r.below(6) {
            0 => vals.sort(),
            1 => {
                vals.sort();
                vals.reverse();
            }
            2 => {
                // Sorted but for a few swaps.
                vals.sort();
                for _ in 0..3 {
                    if !vals.is_empty() {
                        let (i, j) = (r.below(vals.len()), r.below(vals.len()));
                        vals.swap(i, j);
                    }
                }
            }
            _ => {}
        }
        let list = vals.iter().map(|v| v.to_string()).collect::<Vec<_>>().join(", ");
        match r.below(10) {
            0 => {
                // The library's own comparison, on strings.
                let strs = (0..n.min(40)).map(|_| quote(&letters(r, b"abAB01\0 ", 0, 4))).collect::<Vec<_>>().join(", ");
                b.case(format!("local t = {{{strs}}} table.sort(t) return table.concat(t, ',')"));
            }
            1 => {
                // Mixed types: which pair the error names depends on the algorithm.
                let mixed = vals.iter().map(|v| if r.chance(15) { format!("'{v}'") } else { v.to_string() }).collect::<Vec<_>>().join(", ");
                b.case(format!("local t = {{{mixed}}} local ok, e = pcall(table.sort, t) local s = '' for i = 1, #t do s = s .. type(t[i]):sub(1, 1) .. t[i] .. ' ' end return ok, e, s"));
            }
            2 => b.case(format!("local t = {{{list}}} table.sort(t) return table.concat(t, ',')")),
            _ => {
                let cmp = r.pick(&["a < b", "a < b", "a < b", "a > b", "a > b", "a <= b", "true", "false", "a % 3 < b % 3", "a ~= b", "b < a + 2"]);
                b.case(format!(
                    "local t = {{{list}}} local n, h = 0, 0 local ok, e = pcall(table.sort, t, function(a, b) n = n + 1 h = (h * 31 + (a or -1) * 7 + (b or -2)) % 1000003 return {cmp} end) return ok, e, n, h, table.concat(t, ',')"
                ));
            }
        }
    }
    b.finish()
}

// ---------------------------------------------------------------------------
// expr
// ---------------------------------------------------------------------------

const NUMS: &[&str] = &[
    "0", "1", "-1", "2", "3", "7", "10", "0.5", "-0.5", "1e15", "1e16", "1e100", "2^53", "123456789012", "0.1", "(1/3)", "1e-7",
    "5e-324", "1.7976931348623157e308", "math.huge", "-math.huge", "(0/0)", "-0", "0x10", "0xff", "255", "1e308", "2^31", "-2^31",
    "2^63", "100", "1e14", "123456.789", "-2^2", "2^-1", "2^3^2", "- -2", "3.0", "1e2", ".5", "5.", "0x0", "1E+2", "08", "1e-2",
];
const STRS: &[&str] = &[
    "'10'", "'0x10'", "' 5 '", "'1e2'", "'abc'", "''", "'5.'", "'.5'", "'0x'", "'1 2'", "'inf'", "'nan'", "'-0'", "'1e'", "'0x1p4'", "'a'",
    "'b'", "'ab'", "'A'", "'a\\0b'", "'a\\0c'", "'10 '", "'\\t7\\n'", "'-7'", "'+7'", "'1e400'", "'0x7fffffffffffffff'", "'Z'", "'aa'", "' '",
    "'3'", "'-0x10'", "'1e1'", "'0.5'",
];
const OTHERS: &[&str] = &["nil", "true", "false", "{}", "KEYS", "math.floor", "M", "M2", "N1", "N2", "(function() end)", "{1, 2, 3}", "'x'", "S1"];

/// Values with metamethods, for the expression generators.
const META: &str = "local mt = {__add = function(a, b) return 'add' end, __sub = function(a, b) return type(a) .. '-' .. type(b) end, __concat = function(a, b) return 'cat' end, __eq = function() return true end, __lt = function() return true end, __le = function() return false end, __unm = function() return 'unm' end, __len = function() return 42 end, __call = function(self, x) return x end, __index = function(t, k) return k end, __mod = function() return 1, 2 end, __pow = function() end} \
local M = setmetatable({}, mt) local M2 = setmetatable({}, mt) \
local N1 = setmetatable({}, {__lt = function() return false end, __eq = function() return false end, __index = {7, 8, k = 'v'}, __tostring = function() return 'n1' end}) \
local N2 = setmetatable({}, {__le = function(a, b) return 1 end, __div = function(a, b) return a end, __newindex = function() end}) \
local S1 = 'meta'";

/// The token separator of the expression generators: a space or, now and
/// then, a line break, so that the line an error is laid on is compared.
const SEP: &str = "\u{1}";

fn operand(r: &mut Rng, vars: &[&str]) -> String {
    match r.below(100) {
        0..=34 => r.pick(NUMS).to_string(),
        35..=54 => r.pick(STRS).to_string(),
        55..=69 => r.pick(OTHERS).to_string(),
        _ if vars.is_empty() => r.pick(NUMS).to_string(),
        _ => r.pick(vars).to_string(),
    }
}

fn expr(r: &mut Rng, depth: u32, vars: &[&str]) -> String {
    if depth == 0 || r.chance(20) {
        return operand(r, vars);
    }
    let sub = |r: &mut Rng| {
        let e = expr(r, depth - 1, vars);
        if r.chance(35) {
            format!("({SEP}{e}{SEP})")
        } else {
            e
        }
    };
    match r.below(100) {
        0..=54 => {
            let op = r.pick(&["+", "-", "*", "/", "%", "^", "..", "..", "==", "~=", "<", "<=", ">", ">=", "+", "-", "*"]);
            let (x, y) = (sub(r), sub(r));
            format!("{x}{SEP}{op}{SEP}{y}")
        }
        55..=64 => {
            let op = r.pick(&["-", "not", "#"]);
            format!("{op}{SEP}({SEP}{}{SEP})", expr(r, depth - 1, vars))
        }
        65..=69 => {
            let op = r.pick(&["- ", "not ", "#"]);
            let x = operand(r, vars);
            if x.starts_with('-') {
                format!("{op}({x})")
            } else {
                format!("{op}{x}")
            }
        }
        70..=84 => {
            let op = r.pick(&["and", "or"]);
            let (x, y) = (sub(r), sub(r));
            format!("{x}{SEP}{op}{SEP}{y}")
        }
        85..=92 => {
            let f = r.pick(&["tostring", "tonumber", "type", "math.abs", "string.len", "math.floor", "rawequal", "select", "next", "unpack", "getmetatable"]);
            let (x, y) = (expr(r, depth - 1, vars), expr(r, depth - 1, vars));
            if r.chance(50) {
                format!("{f}({SEP}{x}{SEP})")
            } else {
                format!("{f}({SEP}{x},{SEP}{y}{SEP})")
            }
        }
        _ => {
            let (x, y) = (expr(r, depth - 1, vars), expr(r, depth - 1, vars));
            match r.below(4) {
                0 => format!("({SEP}{x}{SEP})[{SEP}{y}{SEP}]"),
                1 => format!("({SEP}{x}{SEP}).f"),
                2 => format!("({SEP}{x}{SEP})({SEP}{y}{SEP})"),
                _ => format!("({SEP}{x}{SEP}):len({SEP})"),
            }
        }
    }
}

/// Replaces the separators: all spaces, or a few of them line breaks.
fn spaced(r: &mut Rng, text: &str) -> String {
    let breaks = r.chance(12);
    let mut out = String::new();
    for c in text.chars() {
        if c == '\u{1}' {
            out.push(if breaks && r.chance(25) { '\n' } else { ' ' });
        } else {
            out.push(c);
        }
    }
    out
}

fn gen_expr(r: &mut Rng) -> Script {
    let mut b = Batch::new(META);
    let vars = ["a", "b", "c", "u", "v", "r.x", "r.y", "r[1]", "r.z", "..."];
    for _ in 0..40 {
        let none: [&str; 0] = [];
        let (u, v) = (operand(r, &none), operand(r, &none));
        let (a, bb, c) = (operand(r, &none), operand(r, &none), operand(r, &none));
        let (x, y, z) = (operand(r, &none), operand(r, &none), operand(r, &none));
        let depth = 1 + r.below(4) as u32;
        let e = expr(r, depth, &vars);
        let e2 = if r.chance(20) { format!(", {}", expr(r, 2, &vars)) } else { String::new() };
        let body = spaced(r, &format!("local a, b, c = {a}, {bb}, {c} local r = {{x = {x}, y = {y}, {z}}} return{SEP}{e}{e2}"));
        b.case_with(&format!("local u, v = {u}, {v}"), body);
    }
    b.finish()
}

// ---------------------------------------------------------------------------
// convert
// ---------------------------------------------------------------------------

fn numeric_string(r: &mut Rng) -> Vec<u8> {
    let digits = |r: &mut Rng, max: i64| letters(r, b"0123456789", 1, max as usize);
    let mut s = Vec::new();
    let pad = |r: &mut Rng, s: &mut Vec<u8>| {
        if r.chance(15) {
            s.extend_from_slice(r.pick(&[" ", "\t", "\n", "  ", "\x0b", "\x0c", "\r", "\0"]).as_bytes());
        }
    };
    match r.below(10) {
        0..=3 => {
            pad(r, &mut s);
            if r.chance(30) {
                s.extend_from_slice(r.pick(&["-", "+", "--", "- "]).as_bytes());
            }
            if r.chance(85) {
                s.extend(digits(r, 18));
            }
            if r.chance(40) {
                s.push(b'.');
                if r.chance(80) {
                    s.extend(digits(r, 18));
                }
            }
            if r.chance(30) {
                s.extend_from_slice(r.pick(&["e", "E"]).as_bytes());
                s.extend_from_slice(r.pick(&["", "", "-", "+"]).as_bytes());
                if r.chance(90) {
                    s.extend(digits(r, 3));
                }
            }
            pad(r, &mut s);
        }
        4..=5 => {
            pad(r, &mut s);
            if r.chance(25) {
                s.extend_from_slice(r.pick(&["-", "+"]).as_bytes());
            }
            s.extend_from_slice(r.pick(&["0x", "0X"]).as_bytes());
            s.extend(letters(r, b"0123456789abcdefABCDEF", 0, 18));
            if r.chance(20) {
                s.push(b'.');
                s.extend(letters(r, b"0123456789abcdef", 0, 4));
            }
            if r.chance(20) {
                s.extend_from_slice(r.pick(&["p", "P"]).as_bytes());
                s.extend_from_slice(r.pick(&["", "-", "+"]).as_bytes());
                s.extend(digits(r, 3));
            }
            pad(r, &mut s);
        }
        6 => s.extend_from_slice(
            r.pick(&["inf", "-inf", "nan", "NaN", "Infinity", "INF", "nan(1)", "infinit", "+inf", " inf ", "1e309", "-1e309", "1e-400", "0x", "0x.", "e5", ".", "", " ", "1_0", "1,0", "１"])
                .as_bytes(),
        ),
        _ => s.extend(letters(r, b"0123456789.eExX+- pP\tabfz", 1, 8)),
    }
    s
}

fn random_number(r: &mut Rng) -> String {
    match r.below(10) {
        0..=2 => format!("{}e{}", r.range(-999_999_999_999_999, 999_999_999_999_999), r.range(-30, 30)),
        3 => format!("{}", r.range(-1000, 1000)),
        4 => format!("{}.{}", r.range(-1000, 1000), r.range(0, 999_999)),
        5 => format!("2^{}", r.range(-80, 80)),
        6 => format!("{}/{}", r.range(-50, 50), r.range(1, 50)),
        7 => format!("{}e{}", r.range(1, 99), r.range(-330, 310)),
        8 => format!("{}", r.next() >> r.below(64)),
        _ => r.pick(NUMS).to_string(),
    }
}

fn gen_convert(r: &mut Rng) -> Script {
    let mut b = Batch::new("");
    for _ in 0..50 {
        let s = quote(&numeric_string(r));
        let n = random_number(r);
        match r.below(16) {
            0..=2 => b.case(format!("return tonumber({s})")),
            3..=4 => b.case(format!("return tonumber({s}, {})", r.pick(&["2", "8", "10", "16", "36", "1", "37", "3", "11", "10.5", "'16'", "nil"]))),
            5 => b.case(format!("return {s} + 0, -{s}, {s} * '2'")),
            6 => b.case(format!("return {s} == {n}, {s} .. 1, #{s}")),
            7..=9 => b.case(format!("return tostring({n}), ({n}) .. '', string.format('%.14g', {n})")),
            10 => b.case(format!("local x = {n} return math.floor(x), math.ceil(x), x % 1, math.fmod(x, 3), math.modf(x)")),
            11 => b.case(format!("local x = {n} return math.abs(x), math.max(x, 1), math.min(x, 1, -1), x % 7, x % -7, -x % 7")),
            12 => b.case(format!("return tonumber({n}), tonumber(tostring({n})) == {n}, tostring(tonumber({s}))")),
            13 => b.case(format!("local t = {{}} t[{n}] = 1 t[tostring({n})] = 2 local n = 0 for k in pairs(t) do n = n + 1 end return n, t[{n}], t[tonumber(tostring({n}))]")),
            14 => b.case(format!("return math.ldexp({n}, {}), math.frexp({n})", r.range(-60, 60))),
            _ => b.case(format!("for i = {s}, {s} do return i end return 'none'")),
        }
    }
    b.finish()
}

// ---------------------------------------------------------------------------
// format
// ---------------------------------------------------------------------------

fn format_spec(r: &mut Rng) -> String {
    let mut s = String::from("%");
    let flags = match r.below(10) {
        0..=4 => 0,
        5..=7 => 1,
        8 => 2,
        _ => r.range(3, 6),
    };
    for _ in 0..flags {
        s.push_str(r.pick(&["-", "+", " ", "#", "0"]));
    }
    match r.below(10) {
        0..=4 => {}
        5..=7 => write!(s, "{}", r.range(1, 20)).unwrap(),
        8 => write!(s, "{}", r.range(21, 99)).unwrap(),
        _ => write!(s, "{}", r.range(100, 300)).unwrap(),
    }
    if r.chance(40) {
        s.push('.');
        match r.below(10) {
            0 => {}
            1..=6 => write!(s, "{}", r.range(0, 20)).unwrap(),
            7..=8 => write!(s, "{}", r.range(21, 99)).unwrap(),
            _ => write!(s, "{}", r.range(100, 300)).unwrap(),
        }
    }
    s.push_str(r.pick(&[
        "d", "d", "i", "u", "c", "x", "X", "o", "e", "E", "f", "f", "g", "g", "G", "q", "s", "s", "%", "a", "A", "k", "n", "p", "l", "ld", "F", "h", "*", "",
    ]));
    s
}

fn format_arg(r: &mut Rng) -> String {
    match r.below(20) {
        0..=3 => r.range(-300, 300).to_string(),
        4..=6 => random_number(r),
        7..=8 => r.pick(NUMS).to_string(),
        9 => r.pick(&["2^31", "2^32", "2^53", "-2^53", "2^62", "-2^62", "2^31 - 1", "-2^31", "65", "0", "255", "256", "-1", "97.9"]).to_string(),
        10..=13 => quote(&letters(r, b"ab \"\\\n\r\0\t%z1", 0, 12)),
        14 => quote(&letters(r, b"abc", 95, 110)),
        15 => r.pick(STRS).to_string(),
        16 => r.pick(&["nil", "true", "{}", "math.floor"]).to_string(),
        _ => r.range(0, 127).to_string(),
    }
}

fn gen_format(r: &mut Rng) -> Script {
    let mut b = Batch::new("");
    for _ in 0..50 {
        let specs = match r.below(10) {
            0..=6 => 1,
            7..=8 => 2,
            _ => 3,
        };
        let mut fmt = String::new();
        let mut args = Vec::new();
        for _ in 0..specs {
            fmt.push_str(r.pick(&["", "", "x", " ", "[", "%%", "a b"]));
            fmt.push_str(&format_spec(r));
            if !r.chance(4) {
                args.push(format_arg(r));
            }
        }
        if r.chance(5) {
            fmt.push('%');
        }
        if r.chance(5) {
            args.push(format_arg(r));
        }
        let call = if args.is_empty() { format!("string.format({})", quote(fmt.as_bytes())) } else { format!("string.format({}, {})", quote(fmt.as_bytes()), args.join(", ")) };
        b.case(format!("return {call}"));
    }
    b.finish()
}

// ---------------------------------------------------------------------------
// pattern
// ---------------------------------------------------------------------------

fn pattern(r: &mut Rng) -> Vec<u8> {
    let mut p = Vec::new();
    if r.chance(15) {
        p.push(b'^');
    }
    let items = r.range(0, 6);
    let mut quantified = 0;
    let mut open = 0;
    for _ in 0..items {
        let single = match r.below(100) {
            0..=24 => {
                p.extend_from_slice(r.pick(&["a", "b", "1", " ", "_", "c", "x"]).as_bytes());
                true
            }
            25..=34 => {
                p.push(b'.');
                true
            }
            35..=54 => {
                p.extend_from_slice(r.pick(&["%a", "%d", "%s", "%w", "%l", "%u", "%p", "%x", "%c", "%A", "%D", "%S", "%W", "%.", "%%", "%(", "%z", "%Z", "%g", "%b", "%1", "%2", "%0", "%9"]).as_bytes());
                true
            }
            55..=69 => {
                p.extend_from_slice(
                    r.pick(&["[ab]", "[^a]", "[a-c]", "[%d_]", "[%a%d]", "[^%s]", "[]]", "[^]]", "[a-]", "[%]]", "[a", "[]", "[^", "[b-a]", "[%w_.]", "[a-c1-3]", "[-a]", "[%-]", "[^%]]"])
                        .as_bytes(),
                );
                true
            }
            70..=79 => {
                p.push(b'(');
                open += 1;
                false
            }
            80..=87 => {
                if open > 0 || r.chance(10) {
                    p.push(b')');
                    open -= 1;
                }
                false
            }
            88..=91 => {
                p.extend_from_slice(b"()");
                false
            }
            92..=95 => {
                p.extend_from_slice(r.pick(&["%b()", "%bab", "%b", "%bxx", "%b(", "%b[]"]).as_bytes());
                false
            }
            _ => {
                p.extend_from_slice(r.pick(&["%f[%a]", "%f[^%a]", "%f[ab]", "%f", "%fa", "%f[%s]", "%f[^%z]"]).as_bytes());
                false
            }
        };
        if single && quantified < 4 && r.chance(40) {
            p.extend_from_slice(r.pick(&["*", "+", "-", "?"]).as_bytes());
            quantified += 1;
        }
    }
    while open > 0 && !r.chance(10) {
        p.push(b')');
        open -= 1;
    }
    if r.chance(15) {
        p.push(b'$');
    }
    if r.chance(4) {
        p.push(b'%');
    }
    p
}

fn gen_pattern(r: &mut Rng) -> Script {
    let mut b = Batch::new("");
    for _ in 0..50 {
        let subject = quote(&letters(r, b"ab1 (.)_cx%A\n", 0, 14));
        let pat = quote(&pattern(r));
        match r.below(12) {
            0..=2 => b.case(format!("return string.find({subject}, {pat})")),
            3 => b.case(format!("return string.find({subject}, {pat}, {}, {})", r.range(-16, 16), r.pick(&["true", "false", "nil", "1"]))),
            4..=5 => b.case(format!("return string.match({subject}, {pat})")),
            6 => b.case(format!("return string.match({subject}, {pat}, {})", r.range(-16, 16))),
            7 => b.case(format!(
                "local n, s = 0, '' for x, y in string.gmatch({subject}, {pat}) do n = n + 1 s = s .. tostring(x) .. '/' .. tostring(y) .. ';' if n > 30 then break end end return s"
            )),
            _ => {
                let repl = match r.below(10) {
                    0..=4 => {
                        let n = r.range(0, 4);
                        let mut s = String::new();
                        for _ in 0..n {
                            s.push_str(r.pick(&["%0", "%1", "%2", "x", "%%", "%", "-", "%9", "%a", "ab"]));
                        }
                        quote(s.as_bytes())
                    }
                    5 => "{a = 'X', b = false, ['1'] = 1, [' '] = true, ab = {}, c = 2.5}".to_string(),
                    6 => "function(x, y) return x .. '!' end".to_string(),
                    7 => r.pick(&["function(x) return nil end", "function(x) return false end", "function(x) return 7 end", "function(x) return {} end", "function(x, y) return y end", "function(...) return select('#', ...) end"])
                        .to_string(),
                    8 => r.pick(&["nil", "true", "12", "string.upper", "string.len", "tostring"]).to_string(),
                    _ => "string.upper".to_string(),
                };
                let limit = if r.chance(30) { format!(", {}", r.pick(&["0", "1", "2", "-1", "100", "1.5", "'2'", "nil"])) } else { String::new() };
                b.case(format!("return string.gsub({subject}, {pat}, {repl}{limit})"));
            }
        }
    }
    // Long patterns, for the limit on how deep a match may nest ("pattern
    // too complex") and what counts against it. Every item may match
    // nothing, so a match never fails and never backtracks: these stay
    // linear however long they are.
    for _ in 0..6 {
        let n = *[40usize, 90, 130, 190, 198, 202, 260].get(r.below(7)).unwrap() + r.below(8);
        let mut pat = String::new();
        let mut subject = String::new();
        let mut captures = 0;
        for i in 0..n {
            let ch = [b'a', b'b', b'c'][i % 3] as char;
            let item = match r.below(14) {
                0..=6 => format!("{ch}?"),
                7 => format!("{ch}*"),
                8 => format!("{ch}-"),
                9 => format!("[{ch}]?"),
                10 => "%d?".to_string(),
                11 if captures < 30 => {
                    captures += 1;
                    format!("({ch}?)")
                }
                12 if captures < 30 => {
                    captures += 1;
                    "()".to_string()
                }
                _ => format!(".?{ch}?"),
            };
            pat.push_str(&item);
            if r.chance(85) {
                subject.push(ch);
            }
        }
        let call = match r.below(4) {
            0 => format!("return string.find('{subject}', '{pat}')"),
            1 => format!("return string.match('{subject}', '{pat}')"),
            2 => format!("return string.gsub('{subject}', '{pat}', 'x')"),
            _ => format!("local n = 0 for w in string.gmatch('{subject}', '{pat}') do n = n + 1 end return n"),
        };
        b.case(call);
    }
    b.finish()
}

// ---------------------------------------------------------------------------
// strings
// ---------------------------------------------------------------------------

fn gen_strings(r: &mut Rng) -> Script {
    let mut b = Batch::new("");
    for _ in 0..50 {
        let s = quote(&letters(r, b"abcXYZ019 \0\n\xff\x80_", 0, 12));
        let s2 = quote(&letters(r, b"abcXYZ019 \0\n\xff\x80_", 0, 6));
        let (i, j) = (r.range(-15, 15), r.range(-15, 15));
        let small = |r: &mut Rng| r.pick(&["0", "1", "2", "3", "-1", "-2", "1.5", "2.9", "'2'", "nil", "true", "''", "2^31", "-2^31", "2^53", "1e100", "-1e100", "0/0"]).to_string();
        match r.below(20) {
            0..=1 => b.case(format!("return string.sub({s}, {i}, {j}), ({s}):sub({i})")),
            2 => b.case(format!("return string.sub({s}, {}, {})", small(r), small(r))),
            3..=4 => b.case(format!("return string.byte({s}, {i}, {j})")),
            5 => b.case(format!("return string.byte({s}, {}), string.byte({s})", small(r))),
            6 => b.case(format!("return string.char({}, {}, {})", r.range(-5, 260), r.range(0, 255), small(r))),
            // Never a large count: the reference would build the string.
            7 => b.case(format!("return string.rep({s2}, {}), string.rep({s2}, {})", r.range(-2, 6), r.pick(&["0", "1", "2.9", "-1", "'2'", "nil", "true", "''", "-2^31", "-1e100", "0/0", "1.5"]))),
            8 => b.case(format!("return string.upper({s}), string.lower({s}), string.reverse({s}), string.len({s}), #{s}")),
            9 => b.case(format!("return {s} < {s2}, {s} <= {s2}, {s} == {s2}, {s} > {s2}, {s} .. {s2}")),
            10 => b.case(format!("return string.find({s}, {s2}, {i}, true), string.find({s}, {s2}, 1, true)")),
            11 => b.case(format!("return ({s}):len(), ({s}).len, ({s})[1], #({s} .. {s2})")),
            12 => b.case(format!("return table.concat({{{s}, {s2}, {i}, {}}}, {s2}, {}, {})", small(r), r.range(-1, 5), r.range(-1, 6))),
            13 => b.case(format!("return tostring({s}), tostring({}), tostring(nil), tostring(true), type({s})", small(r))),
            14 => b.case(format!("return string.format('%q', {s}), string.format('%s|%5s|%-5s|%.2s', {s2}, {s2}, {s2}, {s2})")),
            15 => b.case(format!("return select({}, {s}, {s2}, {i})", r.pick(&["1", "2", "3", "4", "-1", "-3", "-4", "0", "'#'", "'2'", "1.9", "nil", "'x'"]))),
            16 => b.case(format!("return unpack({{{s}, {s2}, {i}, {j}}}, {}, {})", small(r), small(r))),
            17 => b.case(format!("return math.max({i}, {}), math.min({j}, {}), math.abs({})", small(r), small(r), small(r))),
            18 => b.case(format!("return string.{}({})", r.pick(&["len", "upper", "rep", "sub", "byte", "char", "reverse", "lower", "format", "find", "gsub", "gmatch", "match"]), small(r))),
            _ => b.case(format!("return {}({}, {})", r.pick(&["tostring", "tonumber", "type", "rawequal", "rawget", "rawset", "next", "ipairs", "pairs", "unpack", "select", "assert", "error", "pcall", "setmetatable", "getmetatable", "math.floor", "math.fmod", "math.pow", "table.concat", "table.insert", "table.remove", "table.sort", "table.maxn", "xpcall", "loadstring", "rawlen", "newproxy", "getfenv", "setfenv"]), small(r), small(r))),
        }
    }
    b.finish()
}

// ---------------------------------------------------------------------------
// logic
// ---------------------------------------------------------------------------

struct Logic {
    next_id: usize,
}

impl Logic {
    fn id(&mut self) -> char {
        let ids = b"0123456789abcdefghijklmnopqrstuvwxyzABCDEFGHIJKLMNOPQRSTUVWXYZ";
        let c = ids[self.next_id % ids.len()] as char;
        self.next_id += 1;
        c
    }

    fn atom(&mut self, r: &mut Rng) -> String {
        match r.below(20) {
            0..=3 => format!("T('{}')", self.id()),
            4..=7 => format!("F('{}')", self.id()),
            8..=9 => format!("N('{}')", self.id()),
            10..=12 => format!("V({})", r.range(1, 3)),
            13 => "true".to_string(),
            14 => "false".to_string(),
            15 => "nil".to_string(),
            16 => r.pick(&["1", "'s'", "0", "''"]).to_string(),
            17 => "x".to_string(),
            18 => "y".to_string(),
            _ => "z".to_string(),
        }
    }

    fn expr(&mut self, r: &mut Rng, depth: u32) -> String {
        if depth == 0 || r.chance(20) {
            return self.atom(r);
        }
        match r.below(100) {
            0..=34 => {
                let (a, b) = (self.sub(r, depth), self.sub(r, depth));
                format!("{a} and {b}")
            }
            35..=69 => {
                let (a, b) = (self.sub(r, depth), self.sub(r, depth));
                format!("{a} or {b}")
            }
            70..=81 => format!("not {}", self.sub(r, depth)),
            82..=89 => {
                let op = r.pick(&["==", "~=", "==", "~="]);
                let (a, b) = (self.sub(r, depth), self.sub(r, depth));
                format!("{a} {op} {b}")
            }
            90..=94 => {
                let op = r.pick(&["<", "<=", ">", ">=", "+", ".."]);
                format!("V({}) {op} V({})", r.range(1, 3), r.range(1, 3))
            }
            _ => format!("({})", self.expr(r, depth - 1)),
        }
    }

    fn sub(&mut self, r: &mut Rng, depth: u32) -> String {
        let e = self.expr(r, depth - 1);
        if r.chance(30) {
            format!("({e})")
        } else {
            e
        }
    }
}

fn gen_logic(r: &mut Rng) -> Script {
    let mut b = Batch::new(
        "local LOG = '' local function T(n) LOG = LOG .. n return true end local function F(n) LOG = LOG .. n return false end local function N(n) LOG = LOG .. n return nil end local function V(n) LOG = LOG .. 'v' .. n return n end",
    );
    for _ in 0..40 {
        let mut l = Logic { next_id: 0 };
        let depth = 1 + r.below(4) as u32;
        let e = l.expr(r, depth);
        let e2 = l.expr(r, 2);
        let e3 = l.expr(r, 1);
        let (x, y, z) = (r.pick(&["true", "false", "nil", "1"]), r.pick(&["true", "false", "nil", "'y'"]), r.pick(&["true", "false", "nil", "0"]));
        let head = format!("LOG = '' local x, y, z = {x}, {y}, {z} local r = 0 local t = {{}}");
        let rest = match r.below(20) {
            0..=2 => format!("r = {e} return LOG, r"),
            3 => format!("local q = {e} return LOG, q"),
            4..=5 => format!("if {e} then r = 1 else r = 2 end return LOG, r"),
            6 => format!("if {e} then r = 1 elseif {e2} then r = 2 else r = 3 end return LOG, r"),
            7 => format!("while {e} do r = r + 1 if r > 2 then break end end return LOG, r"),
            8 => format!("repeat r = r + 1 until {e} or r > 2 return LOG, r"),
            9 => format!("repeat local w = {e2} r = r + 1 until w or r > 2 return LOG, r"),
            10 => format!("local function g() return {e} end local q = g() return LOG, q"),
            11 => format!("local q = {{{e}, {e2}; n = {e3}}} return LOG, q[1], q[2], q.n"),
            12 => format!("local p, q = {e}, {e2} return LOG, p, q"),
            13 => format!("x = {e} y = x and {e2} return LOG, x, y"),
            14 => format!("t.f = {e} t[1] = {e2} return LOG, t.f, t[1]"),
            15 => format!("for i = 1, 2 do if {e} then r = r + i end end return LOG, r"),
            16 => format!("r = select('#', {e}, {e2}) return LOG, r, ({e3})"),
            17 => format!("x, y = y, {e} z = not ({e2}) return LOG, x, y, z"),
            18 => format!("local q = ({e}) == ({e2}) local p = not {e3} return LOG, p, q"),
            _ => format!("local function g(...) return ... end return LOG, g({e}, {e2}, {e3})"),
        };
        b.case(format!("{head} {rest}"));
    }
    b.finish()
}

// ---------------------------------------------------------------------------
// multi
// ---------------------------------------------------------------------------

fn value_list(r: &mut Rng) -> String {
    let n = r.range(0, 4);
    (0..n)
        .map(|_| r.pick(&["r0()", "r1()", "r2()", "r3()", "(r3())", "(r0())", "nil", "7", "id(r2())", "id(r3(), r2())", "...", "(...)", "id(...)", "'s'", "r2(), r0()", "W(1)", "W(2)", "W(3)"]).to_string())
        .collect::<Vec<_>>()
        .join(", ")
}

fn gen_multi(r: &mut Rng) -> Script {
    let mut b = Batch::new(
        "local LOG = '' local function r0() end local function r1() return 1 end local function r2() return 1, 2 end local function r3() return 1, 2, 3 end local function id(...) return ... end local function cnt(...) return select('#', ...) end local function W(n) LOG = LOG .. n return n end",
    );
    for _ in 0..40 {
        let list = value_list(r);
        let list2 = value_list(r);
        let outer = value_list(r).replace("...", "9");
        let body = match r.below(22) {
            0..=1 => format!("return cnt({list})"),
            2..=3 => format!("local a, b, c, d = {} return a, b, c, d", if list.is_empty() { "nil" } else { &list }),
            4 => format!("local t = {{{list}}} return #t, t[1], t[2], t[3], t[4], t[5]"),
            5 => format!("return id({list})"),
            6 => format!("return (id({list}))"),
            7 => format!("local a, b a, b = {} return a, b", if list.is_empty() { "nil" } else { &list }),
            8 => format!("return cnt(unpack({{{list}}})), unpack({{{list2}}}, {}, {})", r.range(-1, 3), r.range(0, 5)),
            9 => format!("return select({}, {})", r.pick(&["1", "2", "3", "-1", "-2", "'#'", "0", "5"]), if list.is_empty() { "nil" } else { &list }),
            10 => format!("local t = {{}} local i = 1 i, t[i] = i + 1, 20 return i, t[1], t[2], {}", if list.is_empty() { "nil" } else { &list }),
            11 => format!("local a, b, c = 1, 2, 3 a, b, c = c, a return a, b, c, cnt({list})"),
            12 => "LOG = '' local t = {} t[W(1)], t[W(2)] = W(3), W(4) return LOG, t[1], t[2]".to_string(),
            13 => format!("LOG = '' local t = {{[W(1)] = W(2), W(3), [W(4)] = W(5), W(6)}} return LOG, cnt({list})"),
            14 => "LOG = '' local x = W(1) + W(2) * W(3) .. W(4) .. W(5) return LOG, x, id(W(6), W(7))".to_string(),
            15 => format!("local function f(a, b, ...) return a, b, cnt(...), ... end return f({list})"),
            16 => format!("local function f(...) local a, b = ... return a, b, cnt(...), cnt(..., ...) end return f({list})"),
            17 => format!("local function f(...) local t = {{...}} return #t, cnt(unpack(t)), (...) end return f({list})"),
            18 => format!("local function f(n, ...) if n == 0 then return ... end return f(n - 1, n, ...) end return f({}, {})", r.range(0, 5), if list.is_empty() { "nil" } else { &list }),
            19 => format!("local s = '' for a, b, c in (function(...) local n = 0 local m = cnt(...) return function() n = n + 1 if n <= 3 then return n, {} end end end)({list}) do s = s .. tostring(a) .. tostring(b) .. tostring(c) .. ';' end return s", if list2.is_empty() { "nil".to_string() } else { list2.replace("...", "m") }),
            20 => format!("local ok, a, b, c = pcall(id, {}) return ok, a, b, c, cnt(pcall(error))", if list.is_empty() { "nil" } else { &list }),
            _ => format!("local co = coroutine.wrap(function(...) local a, b = coroutine.yield({list}) return a, b, cnt(...) end) local p, q = co({list2}) return p, q, co({})", if list.is_empty() { "nil" } else { &list }),
        };
        // The case's own function is the vararg one the lists read `...` of.
        b.lines.push(format!("A(pcall(function(...) {body} end, {}))", if outer.is_empty() { "nil".to_string() } else { outer.clone() }));
        b.parts.push(format!("{body} | called with {outer}"));
    }
    b.finish()
}

// ---------------------------------------------------------------------------
// syntax
// ---------------------------------------------------------------------------

const TOKENS: &[&str] = &[
    "and", "break", "do", "else", "elseif", "end", "false", "for", "function", "if", "in", "local", "nil", "not", "or", "repeat", "return",
    "then", "true", "until", "while", "+", "-", "*", "/", "%", "^", "#", "==", "~=", "<=", ">=", "<", ">", "=", "(", ")", "{", "}", "[", "]",
    ";", ":", ",", ".", "..", "...", "x", "y", "f", "1", "2.5", "0x1F", "'s'", "\"q\"", "[[long]]", "--c\n", "--[[c]]", "\n", "x", "x", "(",
    ")", "=", "1", "end", "..", "1e", "3x", "0x", "'unterminated", "[==[", "~", "!", "@", "\\", "[=", "'\\999'", "'\\q'", "'a\nb'", "--[==[",
    "goto", "::", "x", "=", "f", "(", ")", "local", "x", "=", "1", "do", "end", "then", "function", "return", "[=[a]=]", "'\\65\\10'", "$", "&",
    "0x", "1..2", ".5", "5.", "1e+", "a.b", "a:b", "'\\\n'", "\"\\0\"", "[[\n]]", "]]", "--[[", "'", "\"", "`", "?", "x.y.z", "f()", "{}", "\r", "\r\n",
    "\0", "\u{7f}", "é", "_G", "self", "f{}", "f''", "(f)", "#x", "-x", "not x", "function f() end", "local function f() end", "for i = 1, 2 do end",
    "for k in x do end", "while x do end", "repeat until x", "if x then end", "x = 1", "x, y = 1", "return x", "break",
];

const PROGRAMS: &[&str] = &[
    "local x = 1 if x then x = x + 1 else x = 0 end return x",
    "local t = { 1 , 2 , a = 3 , [ 4 ] = 5 ; 6 } return t . a , t [ 1 ]",
    "for i = 1 , 10 , 2 do local y = i * 2 end for k , v in pairs ( t ) do end",
    "local function f ( a , b , ... ) return a + b , ... end return f ( 1 , 2 )",
    "while x < 10 do x = x + 1 if x == 5 then break end end repeat x = x - 1 until x == 0",
    "function a . b . c : d ( x ) return self , x end a . b = function ( ... ) return ... end",
    "local s = 'a' .. \"b\" .. [[c]] .. 1 .. 2.5 return # s , - s , not s , s : len ( ) , s { } , s 'x'",
    "do local a , b = 1 , 2 a , b = b , a end return ( f ( ) ) , { f ( ) , f ( ) } , f ( ) ( ) [ 1 ] . x",
    "return 1 + 2 * 3 ^ 4 ^ 5 / 6 % 7 .. 8 == 9 ~= 10 < 11 <= 12 > 13 >= 14 and 15 or 16",
    "local a = function ( ) return function ( ) return a end end if a then elseif b then else end",
];

fn gen_syntax(r: &mut Rng) -> Script {
    let mut b = Batch::new("local function C(src, name) local f, e = loadstring(src, name) if f then return 'compiled' end return e end");
    for _ in 0..60 {
        let src: String = match r.below(20) {
            0..=7 => {
                let n = r.range(1, 12);
                let glue = if r.chance(15) { "" } else { " " };
                (0..n).map(|_| r.pick(TOKENS)).collect::<Vec<_>>().join(glue)
            }
            8..=15 => {
                let mut toks: Vec<String> = r.pick(PROGRAMS).split(' ').map(|s| s.to_string()).collect();
                for _ in 0..r.range(1, 2) {
                    let at = r.below(toks.len());
                    match r.below(5) {
                        0 => {
                            toks.remove(at);
                        }
                        1 => {
                            let dup = toks[at].clone();
                            toks.insert(at, dup);
                        }
                        2 => toks[at] = r.pick(TOKENS).to_string(),
                        3 => toks.insert(at, r.pick(TOKENS).to_string()),
                        _ => {
                            let other = r.below(toks.len());
                            toks.swap(at, other);
                        }
                    }
                    if toks.is_empty() {
                        break;
                    }
                }
                toks.join(if r.chance(10) { "\n" } else { " " })
            }
            _ => {
                // Depth and count limits, around where they bite.
                let n = *[1usize, 20, 100].get(r.below(3)).unwrap() + r.below(12) + if r.chance(50) { 180 } else { 0 };
                match r.below(16) {
                    0 => format!("return {}1{}", "(".repeat(n), ")".repeat(n)),
                    1 => format!("return {}{}", "{".repeat(n), "}".repeat(n)),
                    2 => format!("return {}1", "- ".repeat(n)),
                    3 => format!("return {}1", "not ".repeat(n)),
                    4 => format!("return 1{}", " .. 1".repeat(n)),
                    5 => format!("return 1{}", " + 1".repeat(n)),
                    6 => format!("return 2{}", " ^ 2".repeat(n)),
                    7 => format!("local {} = 1", (0..n).map(|i| format!("a{i}")).collect::<Vec<_>>().join(", ")),
                    8 => format!("{} return 1 {}", "do ".repeat(n), "end ".repeat(n)),
                    9 => format!("{} return 1 {}", "if x then ".repeat(n), "end ".repeat(n)),
                    10 => format!("return {} 1 {}", "function() return ".repeat(n), "end ".repeat(n)),
                    11 => format!("return f{}", "()".repeat(n)),
                    12 => format!("return x{}", ".y".repeat(n)),
                    13 => format!("{} local function f() return {} end", (0..n).map(|i| format!("local a{i} = 1")).collect::<Vec<_>>().join(" "), (0..n).map(|i| format!("a{i}")).collect::<Vec<_>>().join(" + ")),
                    14 => format!("x = {{{}}}", (0..n).map(|i| format!("{i}")).collect::<Vec<_>>().join(", ")),
                    _ => format!("{} = 1", (0..n).map(|i| format!("a{i}")).collect::<Vec<_>>().join(", ")),
                }
            }
        };
        let name = match r.below(12) {
            0 => ", '=name'".to_string(),
            1 => ", '@file.lua'".to_string(),
            2 => format!(", {}", quote(&letters(r, b"abc\n =@", 50, 80))),
            3 => format!(", {}", quote(&letters(r, b"abc\n =@[]\".", 0, 12))),
            _ => String::new(),
        };
        b.case(format!("return C({}{name})", quote(src.as_bytes())));
    }
    // A chunk's name in a runtime error, which has less room than in a
    // compile error. Only these fixed chunks are run: all of them fail at
    // once.
    for _ in 0..8 {
        let src = r.pick(&[
            "error('m')",
            "\n\nerror('m', 1)",
            "local function f() error('m', 2) end\nf()",
            "local x = nil + 1",
            "local t\nt.x = 1",
            "return #nil",
            "string.rep()",
            "return {} .. 'x'",
            "return 1 < 'x'",
            "undeclared()",
        ]);
        let name = match r.below(8) {
            0 => quote(&letters(r, b"abc =@", 40, 100)),
            1 => quote(&[b"=".as_slice(), &letters(r, b"abc ", 40, 100)].concat()),
            2 => quote(&[b"@".as_slice(), &letters(r, b"abc/.", 40, 100)].concat()),
            3 => quote(&letters(r, b"abc\n\r\0 =@[]\".", 0, 70)),
            4 => quote(&[letters(r, b"ab", 30, 60), b"\n".to_vec(), letters(r, b"cd", 0, 30)].concat()),
            5 => "'=name'".to_string(),
            6 => "'@file.lua'".to_string(),
            _ => "nil".to_string(),
        };
        b.case(format!("return select(2, pcall(loadstring({}, {name})))", quote(src.as_bytes())));
    }
    b.finish()
}

// ---------------------------------------------------------------------------
// The libraries of the sandbox
// ---------------------------------------------------------------------------

fn gen_bit(r: &mut Rng) -> Script {
    let mut b = Batch::new("");
    for _ in 0..50 {
        let arg = |r: &mut Rng| match r.below(12) {
            0..=3 => r.range(-70000, 70000).to_string(),
            4..=5 => format!("0x{:x}", r.next() >> r.below(64).max(11)),
            6 => r.pick(&["2^31", "2^32", "-2^31", "2^31 - 1", "2^32 - 1", "2^53", "-2^53", "2^52 + 0.5", "1e100", "-1e100", "0/0", "math.huge", "-math.huge", "2^63", "2^64"]).to_string(),
            7 => format!("{}.{}", r.range(-100, 100), r.range(0, 99)),
            8 => r.pick(&["'10'", "'0x10'", "'x'", "nil", "true", "{}", "''"]).to_string(),
            _ => r.range(0, 40).to_string(),
        };
        let f = r.pick(&["tobit", "bnot", "band", "bor", "bxor", "lshift", "rshift", "arshift", "rol", "ror", "bswap", "tohex", "band", "bor", "bxor"]);
        let n = r.range(0, 4);
        let args = (0..n).map(|_| arg(r)).collect::<Vec<_>>().join(", ");
        b.case(format!("return bit.{f}({args})"));
    }
    b.finish()
}

fn json_value(r: &mut Rng, depth: u32) -> String {
    match r.below(if depth == 0 { 9 } else { 13 }) {
        0 => r.range(-1000, 1000).to_string(),
        1 => random_number(r),
        2 => quote(&letters(r, b"ab\"\\/\n\t\0\x7f\x1f\xc3\xa9 ", 0, 8)),
        3 => "true".to_string(),
        4 => "false".to_string(),
        5 => "cjson.null".to_string(),
        6 => r.pick(&["0/0", "math.huge", "-math.huge", "2^53", "1e15", "1e-5", "0.1", "-0", "1e100", "123456789012345", "1e14", "1e16"]).to_string(),
        7 => "{}".to_string(),
        8 => r.pick(&["nil", "math.floor", "'x'", "''"]).to_string(),
        9..=10 => {
            let n = r.range(0, 5);
            format!("{{{}}}", (0..n).map(|_| json_value(r, depth - 1)).collect::<Vec<_>>().join(", "))
        }
        _ => {
            let n = r.range(1, 4);
            let items: Vec<String> = (0..n)
                .map(|_| {
                    let k = match r.below(8) {
                        0..=4 => quote(&letters(r, b"abc_", 1, 3)),
                        5 => r.range(-2, 12).to_string(),
                        6 => r.pick(&["1.5", "true", "2^53", "1e100", "0.1"]).to_string(),
                        _ => quote(&letters(r, b"\"\\\n ", 1, 2)),
                    };
                    format!("[{k}] = {}", json_value(r, depth - 1))
                })
                .collect();
            format!("{{{}}}", items.join(", "))
        }
    }
}

fn json_text(r: &mut Rng, depth: u32) -> String {
    match r.below(if depth == 0 { 10 } else { 14 }) {
        0 => r.range(-1000, 1000).to_string(),
        1 => String::from_utf8(numeric_string(r)).unwrap_or_default().replace(['\0', '\n', '\t'], " "),
        2 => format!(
            "\"{}\"",
            (0..r.range(0, 5))
                .map(|_| r.pick(&["a", "b", " ", "\\n", "\\\"", "\\\\", "\\/", "\\u0041", "\\u00e9", "\\ud83d\\ude00", "\\ud83d", "\\u0000", "\\x", "\\u12", "é", "\\b\\f\\r\\t", "\\udc00", "\\uD834\\uDD1E", "'"]))
                .collect::<String>()
        ),
        3 => "true".to_string(),
        4 => "false".to_string(),
        5 => "null".to_string(),
        6 => r.pick(&["NaN", "Infinity", "-Infinity", "nan", "inf", "0x10", "1e5", "-0", "01", "+1", ".5", "1.", "1e", "-", "tru", "nul", "True", "1e400", "-1e400", "0.1e-2", "12345678901234567890", "0x", "1 2", "--1", "- 1"]).to_string(),
        7 => "[]".to_string(),
        8 => "{}".to_string(),
        9 => r.pick(&["", " ", "[", "]", "{", "}", ",", ":", "\"", "\"a", "[1,]", "[,1]", "{\"a\"}", "{\"a\":}", "{1:2}", "{\"a\":1,}", "[1 2]", "/*c*/1", "//c\n1", "'a'", "[1]x", "\u{feff}1", "{\"a\":1,\"a\":2}", "\t\n\r [ 1 ] "]).to_string(),
        10..=11 => {
            let n = r.range(0, 4);
            let sep = r.pick(&[",", ",", ", ", " ,", ",\n"]);
            format!("[{}]", (0..n).map(|_| json_text(r, depth - 1)).collect::<Vec<_>>().join(sep))
        }
        _ => {
            let n = r.range(0, 3);
            let items: Vec<String> = (0..n).map(|_| format!("\"{}\":{}", r.pick(&["a", "b", "c", "1", "", "a b", "\\n"]), json_text(r, depth - 1))).collect();
            format!("{{{}}}", items.join(","))
        }
    }
}

fn gen_cjson(r: &mut Rng) -> Script {
    let mut b = Batch::new(
        "local function show(v, d) d = d or 0 if d > 8 then return '...' end if v == cjson.null then return 'NULL' end if type(v) ~= 'table' then return R(v) end local keys = {} for k in pairs(v) do keys[#keys + 1] = k end local s = '{' for _, k in ipairs(keys) do s = s .. R(k) .. '=' .. show(v[k], d + 1) .. ',' end return s .. '}#' .. #v end",
    );
    for _ in 0..40 {
        match r.below(10) {
            0..=3 => {
                let v = json_value(r, 3);
                b.case(format!("return cjson.encode({v})"));
            }
            4..=7 => {
                let depth = r.below(4) as u32;
                let text = json_text(r, depth);
                b.case(format!("return show(cjson.decode({}))", quote(text.as_bytes())));
            }
            8 => {
                let v = json_value(r, 2);
                b.case(format!("return show(cjson.decode(cjson.encode({v})))"));
            }
            _ => {
                let n = r.range(1, 40) + if r.chance(30) { 990 } else { 0 };
                match r.below(4) {
                    0 => b.case(format!("return #cjson.encode(cjson.decode(string.rep('[', {n}) .. string.rep(']', {n})))")),
                    1 => b.case(format!("local t = {{}} local u = t for i = 1, {n} do u[1] = {{}} u = u[1] end return #cjson.encode(t)")),
                    2 => b.case(format!("local t = {{}} for i = 1, {} do t[i * {}] = i end return cjson.encode(t)", r.range(1, 6), r.range(1, 12))),
                    _ => b.case(format!("local t = {{}} t[{}] = 1 return cjson.encode(t)", r.range(1, 30))),
                }
            }
        }
    }
    b.finish()
}

fn gen_struct(r: &mut Rng) -> Script {
    let mut b = Batch::new("local function hex(s) return (string.gsub(s, '.', function(c) return string.format('%02x', string.byte(c)) end)) end");
    for _ in 0..40 {
        let n = r.range(1, 5);
        let mut fmt = String::new();
        let mut args = Vec::new();
        for _ in 0..n {
            if r.chance(25) {
                fmt.push_str(r.pick(&["<", ">", "!", "!2", "!4", "!8", "!1", "!3", "!16", "!17", " ", "x", "="]));
            }
            let code = r.pick(&["b", "B", "h", "H", "l", "L", "T", "i", "I", "i1", "i2", "i3", "i4", "i8", "I1", "I2", "I4", "I8", "i16", "i17", "I0", "f", "d", "s", "z", "c0", "c1", "c3", "c5", "c", "s1", "s2", "s4", "y", "i9", "I32", "i33"]);
            fmt.push_str(code);
            let first = code.as_bytes()[0];
            args.push(match first {
                b's' | b'z' | b'c' => {
                    if r.chance(90) {
                        quote(&letters(r, b"ab\0c", 0, 6))
                    } else {
                        r.range(0, 99).to_string()
                    }
                }
                b'f' | b'd' => random_number(r),
                _ => match r.below(8) {
                    0..=3 => r.range(-300, 300).to_string(),
                    4 => r.pick(&["2^31", "2^32", "2^53", "-2^53", "2^63", "-2^63", "2^64", "1e100", "-1", "0.5", "-0.5", "255", "256", "65535", "65536", "2^31 - 1", "-2^31", "0/0", "math.huge"]).to_string(),
                    5 => format!("{}", r.next() >> r.below(64).max(11)),
                    6 => r.pick(&["'7'", "'x'", "nil", "true"]).to_string(),
                    _ => r.range(-70000, 70000).to_string(),
                },
            });
        }
        let fq = quote(fmt.as_bytes());
        match r.below(8) {
            0..=3 => b.case(format!("return hex(struct.pack({fq}, {}))", args.join(", "))),
            4..=5 => b.case(format!("local p = struct.pack({fq}, {}) return struct.unpack({fq}, p)", args.join(", "))),
            6 => b.case(format!("return struct.size({fq})")),
            _ => {
                let data = quote(&letters(r, b"\0\x01\x7f\x80\xffab", 0, 20));
                b.case(format!("return struct.unpack({fq}, {data}, {})", r.pick(&["1", "1", "2", "0", "-1", "5", "30", "nil"])));
            }
        }
    }
    b.finish()
}

fn gen_cmsgpack(r: &mut Rng) -> Script {
    let mut b = Batch::new(
        "local function hex(s) return (string.gsub(s, '.', function(c) return string.format('%02x', string.byte(c)) end)) end \
local function show(v, d) d = d or 0 if d > 8 then return '...' end if type(v) ~= 'table' then return R(v) end local keys = {} for k in pairs(v) do keys[#keys + 1] = k end local s = '{' for _, k in ipairs(keys) do s = s .. show(k, d + 1) .. '=' .. show(v[k], d + 1) .. ',' end return s .. '}#' .. #v end \
local function all(...) local s = select('#', ...) .. ':' for i = 1, select('#', ...) do s = s .. show((select(i, ...))) .. ';' end return s end",
    );
    for _ in 0..40 {
        match r.below(10) {
            0..=4 => {
                let n = r.range(0, 3);
                let vals = (0..n).map(|_| json_value(r, 2).replace("cjson.null", "nil")).collect::<Vec<_>>().join(", ");
                b.case(format!("return hex(cmsgpack.pack({vals}))"));
            }
            5..=6 => {
                let v = json_value(r, 2).replace("cjson.null", "false");
                b.case(format!("return all(cmsgpack.unpack(cmsgpack.pack({v}, {})))", r.range(-5, 5)));
            }
            7 => {
                let v = match r.below(6) {
                    0 => format!("{}", r.range(-70000, 70000)),
                    1 => format!("{}", (r.next() >> r.below(64)) as i64),
                    2 => format!("-{}", r.next() >> r.below(64).max(1)),
                    3 => random_number(r),
                    4 => format!("string.rep('x', {})", r.pick(&["31", "32", "255", "256", "65535", "65536"])),
                    _ => format!("(function() local t = {{}} for i = 1, {} do t[i] = i end return t end)()", r.pick(&["15", "16", "17", "0", "1"])),
                };
                b.case(format!("local p = cmsgpack.pack({v}) return #p, hex(p:sub(1, 12)), all(cmsgpack.unpack(p)):sub(1, 60)"));
            }
            _ => {
                let lead = r.pick(&[
                    "\\192", "\\194", "\\195", "\\202", "\\203", "\\204", "\\205", "\\206", "\\207", "\\208", "\\209", "\\210", "\\211", "\\217", "\\218", "\\219", "\\220", "\\221",
                    "\\222", "\\223", "\\160", "\\161", "\\165", "\\144", "\\145", "\\147", "\\128", "\\129", "\\130", "\\0", "\\127", "\\255", "\\224", "\\193", "\\196", "\\197", "\\198",
                    "\\199", "\\200", "\\201", "\\212", "\\213", "\\214", "\\215", "\\216",
                ]);
                let tail = letters(r, b"\0\x01\x02\x7f\x80\xa1\x91\xffab\xc0", 0, 12);
                let tail = quote(&tail);
                let f = r.pick(&["unpack", "unpack", "unpack", "unpack_one", "unpack_limit"]);
                let extra = match f {
                    "unpack_one" => format!(", {}", r.range(-1, 4)),
                    "unpack_limit" => format!(", {}, {}", r.range(-1, 3), r.range(-1, 4)),
                    _ => String::new(),
                };
                b.case(format!("return all(cmsgpack.{f}(\"{lead}\" .. {tail}{extra}))"));
            }
        }
    }
    b.finish()
}

// ---------------------------------------------------------------------------
// metatables
// ---------------------------------------------------------------------------

/// A metamethod: mostly a function that logs what it was called with, now
/// and then something that cannot be called.
fn meta_handler(r: &mut Rng, event: &str) -> String {
    if r.chance(8) {
        return r.pick(&["5", "'str'", "{}", "true", "c"]).to_string();
    }
    let ret = r.pick(&["1", "'r'", "nil", "true", "false", "x", "y", "1, 2", "{}", "K(x) .. K(y)", "", "0", "'10'"]);
    format!("function(x, y, z) L('{event}:' .. K(x) .. ',' .. K(y) .. ',' .. K(z)) return {ret} end")
}

fn metatable(r: &mut Rng) -> String {
    let mut fields = Vec::new();
    for event in ["add", "sub", "mul", "div", "mod", "pow", "unm", "concat", "len", "call"] {
        if r.chance(35) {
            fields.push(format!("__{event} = {}", meta_handler(r, event)));
        }
    }
    // `__eq` only applies when both operands have the same function.
    for (event, shared) in [("eq", "EQ"), ("lt", "LT"), ("le", "LE")] {
        match r.below(5) {
            0 | 1 => fields.push(format!("__{event} = {shared}")),
            2 => fields.push(format!("__{event} = {}", meta_handler(r, event))),
            _ => {}
        }
    }
    match r.below(8) {
        0..=2 => fields.push(format!("__index = {}", meta_handler(r, "index"))),
        3 => fields.push("__index = {k = 1, method = function(self, x) L('method:' .. K(self)) return x end}".to_string()),
        4 => fields.push("__index = c".to_string()),
        _ => {}
    }
    match r.below(8) {
        0..=2 => fields.push(format!("__newindex = {}", meta_handler(r, "newindex"))),
        3 => fields.push("__newindex = c".to_string()),
        _ => {}
    }
    if r.chance(20) {
        let f = r.pick(&["function(x) L('tostring') return 'S' end", "function(x) return 5 end", "function(x) end", "'str'", "function(x) return K(x) end"]);
        fields.push(format!("__tostring = {f}"));
    }
    if r.chance(12) {
        fields.push(format!("__metatable = {}", r.pick(&["'locked'", "false", "c", "0"])));
    }
    format!("{{{}}}", fields.join(", "))
}

const META_OPS: &[&str] = &[
    "a + b", "a + 1", "1 + a", "a - c", "c * a", "a / 'x'", "a % nil", "a ^ b", "-a", "a + b + c", "-(-a)", "'10' + a", "a - a",
    "a .. b", "a .. 'x'", "'x' .. a", "1 .. a", "a .. c", "'x' .. 'y' .. a", "a .. 'x' .. 'y'", "'p' .. a .. 'q' .. b", "a .. b .. c", "(a + b) .. (a .. b)",
    "a == b", "a ~= b", "a == c", "a == a", "a == 1", "b == a", "not (a == b)", "c ~= b",
    "a < b", "a <= b", "a > b", "a >= b", "a < c", "a < 1", "1 <= a", "a < 'x'", "c <= a", "a < a", "a <= a", "(a < b) == (b > a)",
    "#a", "#a + #b", "not a", "a and b == a", "type(a)",
    "a.k", "a[1]", "a.name", "a.k.z", "a[a]", "b.k", "c.k", "a.method", "a[nil]",
    "a(1, 2)", "a()", "a:method(3)", "b.k(4)", "select('#', a(1))", "a(a)", "c()", "a(1)(2)",
    "tostring(a):sub(1, 6)", "tostring(b) == tostring(b)", "tostring(c):sub(1, 6)",
    "getmetatable(a) == m1", "getmetatable(a)", "getmetatable(b) == m2", "setmetatable(a, nil) == a", "setmetatable(a, m2) == a", "setmetatable(b, {}) == b", "getmetatable(c)",
    "rawequal(a, b)", "rawequal(a, a)", "rawget(a, 'k')", "rawset(a, 'k', 1) == a",
    "(function() a.k = 5 return rawget(a, 'k'), rawget(c, 'k') end)()",
    "(function() a[1] = 5 a.name = 'z' return rawget(a, 1), a.name end)()",
    "(function() b.q = 7 return rawget(b, 'q'), rawget(c, 'q') end)()",
    "(function() a.k = nil a.k = 1 a.k = 2 return rawget(a, 'k') end)()",
    "(function() c.z = 1 return rawget(c, 'z') end)()",
    "next(a)", "unpack(a)", "table.concat({a, b})", "math.max(a, 1)", "string.len(a)", "tonumber(a)", "#tostring(a) > 0", "table.getn(a)", "string.rep(a, 2)", "a.name .. b.name",
    "(function() local n = 0 for k, v in pairs(a) do n = n + 1 end return n end)()",
    "(function() local n = 0 for i, v in ipairs(a) do n = n + 1 end return n end)()",
    "(function() table.insert(a, 'v') return rawget(a, 1), #a end)()",
    "(function() table.sort({a, b, c}) return 'sorted' end)()",
    "(function() table.sort({a, b}, function(x, y) return x < y end) return 'sorted' end)()",
];

fn gen_meta(r: &mut Rng) -> Script {
    let mut b = Batch::new(
        "local LOG = '' local function L(s) LOG = LOG .. s .. ' ' end local function K(v) local ty = type(v) if ty == 'table' then return tostring(rawget(v, 'name') or 'tbl') elseif ty == 'function' then return 'fn' end return tostring(v) end",
    );
    for _ in 0..40 {
        let shared = |r: &mut Rng, event: &str| {
            let ret = r.pick(&["true", "false", "nil", "1", "'s'", "x", "0"]);
            format!("function(x, y) L('{event}:' .. K(x) .. ',' .. K(y)) return {ret} end")
        };
        let mut before = format!(
            "LOG = '' local c = {{name = 'c'}} local EQ = {} local LT = {} local LE = {} local m1 = {} local m2 = {}",
            shared(r, "EQ"),
            shared(r, "LT"),
            shared(r, "LE"),
            metatable(r),
            metatable(r)
        );
        write!(before, " local a = setmetatable({{name = 'a'}}, m1) local b = setmetatable({{name = 'b'}}, {})", if r.chance(50) { "m1" } else { "m2" }).unwrap();
        if r.chance(20) {
            before.push_str(" setmetatable(c, m2)");
        }
        let op = r.pick(META_OPS);
        b.case_with(&before, format!("local r = P(pcall(function() return {op} end)) return r, LOG"));
    }
    b.finish()
}

// ---------------------------------------------------------------------------
// coroutines
// ---------------------------------------------------------------------------

/// What the body of a coroutine is put together from. `p` and `q` are what
/// it was last resumed with, `co` the coroutine itself.
const CORO_STEPS: &[&str] = &[
    "L('in:' .. R(p) .. R(q))",
    "p = coroutine.yield()",
    "p, q = coroutine.yield(p)",
    "p, q = coroutine.yield(1, 'two', nil)",
    "L(P(true, coroutine.yield(q, p)))",
    "L(coroutine.status(co))",
    "L(R(coroutine.running() == co))",
    "L(P(coroutine.resume(co)))",
    "L(P(pcall(coroutine.yield, 'in pcall')))",
    "L(P(pcall(function() return coroutine.yield(5) end)))",
    "L(P(pcall(string.gsub, 'ab', '.', function(ch) coroutine.yield(ch) end)))",
    "L(P(pcall(table.sort, {3, 1, 2}, function(x, y) coroutine.yield('s') return x < y end)))",
    "do local inner = coroutine.wrap(function(x) local y = coroutine.yield(x * 2) return y + 1 end) L(R(inner(3))) L(R(inner(4))) L(P(pcall(inner))) end",
    "do local t = setmetatable({}, {__index = function(t, k) return coroutine.yield(k) end}) L(P(pcall(function() return t.x end))) end",
    "p = coroutine.yield(coroutine.yield('nested'))",
    "L(P(coroutine.resume(coroutine.create(function() return coroutine.resume(co) end))))",
    "L(P(coroutine.resume(coroutine.create(function() return coroutine.status(co), coroutine.yield(coroutine.status(co)) end))))",
    "for i = 1, 3 do q = coroutine.yield(i, q) end",
    "do local function rec(n) if n == 0 then return coroutine.yield('deep') end return 1 + (rec(n - 1) or 0) end L(R(rec(20))) end",
    "(function(...) p = coroutine.yield(...) end)(1, 2, 3)",
    "error('boom')",
    "error({code = 1})",
    "error('lvl', 2)",
    "error()",
    "do local x = nil + p end",
    "do return 1, 2, 3 end",
    "do return coroutine.yield('tail') end",
    "do return end",
    "if p == 2 then return 'early' end",
    "L(P(pcall(coroutine.resume, coroutine.wrap(function() end))))",
    "L(P(pcall(coroutine.wrap(function() error('w') end))))",
    "L(P(pcall(coroutine.wrap(function() error({}) end))))",
    "L(coroutine.status(coroutine.create(function() end)))",
    "while true do p = coroutine.yield(p) if p == nil or p > 3 then break end end",
    "L(P(pcall(coroutine.wrap(function() return coroutine.status(co), coroutine.resume(co) end))))",
    "L(select('#', coroutine.yield()))",
    "do local w = coroutine.wrap(function(...) return select('#', ...), coroutine.yield(...) end) L(P(pcall(w, 1, nil))) L(P(pcall(w))) L(P(pcall(w))) end",
];

const CORO_CALLS: &[&str] = &[
    "coroutine.create(1)", "coroutine.create(string.len)", "coroutine.create()", "coroutine.resume(1)", "coroutine.resume()", "coroutine.status(nil)", "coroutine.wrap(nil)", "coroutine.wrap(string.len)",
    "coroutine.yield(1)", "coroutine.yield()", "coroutine.running()", "coroutine.resume(coroutine.create(function() end), 1, 2)", "coroutine.status(coroutine.create(function() end))",
    "select('#', coroutine.resume(coroutine.create(function(...) return ... end), 1, nil, nil))", "coroutine.wrap(function() return 1 end)()", "type(coroutine.create(function() end))",
    "coroutine.resume(coroutine.create(function() return coroutine.yield(coroutine.yield()) end))", "coroutine.wrap(function(...) return ... end)(1, 2, 3)",
    "coroutine.resume(coroutine.create(function() return coroutine.running() == nil, coroutine.status(coroutine.running()) end))",
    "coroutine.wrap(function() return pcall(coroutine.yield) end)()", "coroutine.wrap(coroutine.yield)(1, 2)", "coroutine.resume(coroutine.create(coroutine.yield), 1, 2)",
    "(function() local co = coroutine.create(function() end) coroutine.resume(co) return coroutine.resume(co) end)()",
    "(function() local co = coroutine.create(function() error('x') end) coroutine.resume(co) return coroutine.status(co), coroutine.resume(co) end)()",
    "(function() local co = coroutine.wrap(function() end) co() return co() end)()",
    "(function() local co = coroutine.wrap(function() error('x', 0) end) pcall(co) return co() end)()",
    "(function() local co co = coroutine.wrap(function() return co() end) return co() end)()",
    "(function() local co co = coroutine.create(function() return coroutine.resume(co) end) return coroutine.resume(co) end)()",
    "(function() local n = 0 for v in coroutine.wrap(function() for i = 1, 4 do coroutine.yield(i) end end) do n = n + v end return n end)()",
    "(function() local gen = coroutine.wrap(function() for i = 1, 3 do coroutine.yield(i, i * 2) end return 'done' end) return gen(), gen(), gen(), gen() end)()",
];

fn gen_coro(r: &mut Rng) -> Script {
    let mut b = Batch::new("local LOG = '' local function L(s) LOG = LOG .. tostring(s) .. ' ' end");
    for _ in 0..30 {
        if r.chance(25) {
            b.case(format!("return {}", r.pick(CORO_CALLS)));
            continue;
        }
        let steps = (0..r.range(1, 5)).map(|_| r.pick(CORO_STEPS)).collect::<Vec<_>>().join(" ");
        let body = format!("function(...) local p, q = ... {steps} end");
        let n = r.range(1, 6);
        let arg = r.pick(&[", i, 'a' .. i", ", i", "", ", 's'", ", i, nil, i", ", nil"]);
        let script = match r.below(4) {
            0 | 1 => format!("LOG = '' local co co = coroutine.create({body}) for i = 1, {n} do L(P(coroutine.resume(co{arg}))) L(coroutine.status(co)) end return LOG"),
            2 => format!("LOG = '' local co = coroutine.create(function() end) local f = coroutine.wrap({body}) for i = 1, {n} do L(P(pcall(f{arg}))) end return LOG"),
            _ => format!("LOG = '' local co co = coroutine.create({body}) local outer = coroutine.wrap(function() for i = 1, {n} do L(P(coroutine.resume(co{arg}))) L(coroutine.status(co)) coroutine.yield() end end) for i = 1, {n} do outer() end return LOG"),
        };
        b.case(script);
    }
    b.finish()
}

// ---------------------------------------------------------------------------
// closures
// ---------------------------------------------------------------------------

/// A random program of nested blocks, loops and functions whose closures
/// read and write the locals in scope: which closures share a variable and
/// when a loop gives each round its own.
struct Closures {
    budget: i32,
    names: usize,
}

impl Closures {
    fn fresh(&mut self, prefix: &str) -> String {
        self.names += 1;
        format!("{prefix}{}", self.names)
    }

    fn block(&mut self, r: &mut Rng, depth: u32, mut visible: Vec<String>, out: &mut String) {
        for _ in 0..r.range(2, 5) {
            if self.budget <= 0 {
                break;
            }
            self.budget -= 1;
            let v = visible[r.below(visible.len())].clone();
            let w = visible[r.below(visible.len())].clone();
            match r.below(if depth >= 3 { 7 } else { 14 }) {
                0 => {
                    let n = self.fresh("v");
                    write!(out, "local {n} = {} ", r.range(0, 9)).unwrap();
                    visible.push(n);
                }
                1 => write!(out, "{v} = {v} + {} ", r.range(1, 3)).unwrap(),
                2 | 3 => write!(out, "fs[#fs + 1] = function() {v} = {v} + {} return {v} end ", r.range(1, 3)).unwrap(),
                4 => write!(out, "fs[#fs + 1] = function(d) {v} = {w} + (d or 1) return {v} + {w} end ").unwrap(),
                5 => write!(out, "L({v}) ").unwrap(),
                6 => write!(out, "if #fs > 0 then L(fs[{} % #fs + 1]()) end ", r.range(0, 30)).unwrap(),
                7 => {
                    out.push_str("do ");
                    self.block(r, depth + 1, visible.clone(), out);
                    out.push_str("end ");
                }
                8 => {
                    let i = self.fresh("i");
                    write!(out, "for {i} = 1, {} do ", r.range(2, 3)).unwrap();
                    let mut inner = visible.clone();
                    inner.push(i.clone());
                    self.block(r, depth + 1, inner, out);
                    if r.chance(30) {
                        write!(out, "if {i} == 2 then break end ").unwrap();
                    }
                    out.push_str("end ");
                }
                9 => {
                    let n = self.fresh("n");
                    // The counter is not among the variables the block may
                    // assign to: the loop must end.
                    write!(out, "local {n} = 0 while {n} < {} do {n} = {n} + 1 ", r.range(1, 3)).unwrap();
                    self.block(r, depth + 1, visible.clone(), out);
                    out.push_str("end ");
                }
                10 => {
                    let n = self.fresh("v");
                    write!(out, "repeat local {n} = {} ", r.range(0, 9)).unwrap();
                    let mut inner = visible.clone();
                    inner.push(n.clone());
                    self.block(r, depth + 1, inner, out);
                    write!(out, "until {n} > -100 ").unwrap();
                }
                11 => {
                    write!(out, "if {v} % 2 == 0 then ").unwrap();
                    self.block(r, depth + 1, visible.clone(), out);
                    out.push_str("else ");
                    self.block(r, depth + 1, visible.clone(), out);
                    out.push_str("end ");
                }
                12 => {
                    let g = self.fresh("g");
                    let p = self.fresh("p");
                    write!(out, "local function {g}({p}) ").unwrap();
                    let mut inner = visible.clone();
                    inner.push(p.clone());
                    self.block(r, depth + 1, inner, out);
                    write!(out, "return {p} end L({g}({})) ", r.range(0, 9)).unwrap();
                    if r.chance(50) {
                        write!(out, "L({g}({v})) ").unwrap();
                    }
                }
                _ => {
                    let k = self.fresh("k");
                    let e = self.fresh("e");
                    write!(out, "for {k}, {e} in ipairs({{10, 20, 30}}) do ").unwrap();
                    let mut inner = visible.clone();
                    inner.push(k);
                    inner.push(e);
                    self.block(r, depth + 1, inner, out);
                    out.push_str("end ");
                }
            }
        }
    }
}

fn gen_closure(r: &mut Rng) -> Script {
    let mut b = Batch::new("local LOG = '' local function L(s) LOG = LOG .. tostring(s) .. ' ' end");
    for _ in 0..12 {
        let mut c = Closures { budget: r.range(8, 40) as i32, names: 0 };
        let mut body = String::from("LOG = '' local fs = {} local v0 = 1 ");
        c.block(r, 0, vec!["v0".to_string()], &mut body);
        c.budget += 6;
        c.block(r, 0, vec!["v0".to_string()], &mut body);
        body.push_str("local s = 0 for i = 1, #fs do local x = fs[i]() s = s + x * i if i <= 30 then L(x) end end for i = #fs, 1, -1 do s = s + fs[i](i) end return LOG .. '#' .. #fs .. ' ' .. s");
        b.case(body);
    }
    b.finish()
}

// ---------------------------------------------------------------------------
// runtime errors
// ---------------------------------------------------------------------------

/// Chunks that fail, written with a space between any two tokens so that
/// line breaks can be put anywhere: what a message calls the value at
/// fault, and which line it names.
const FAILING: &[&str] = &[
    "local t = { } return t . a . b",
    "local t = { a = { } } return t . a . b . c",
    "local a , b = 1 return a + b",
    "local a = { } return a .. 'x'",
    "local function f ( x ) return x . y end return f ( nil )",
    "local u local function f ( ) return u ( ) end return f ( )",
    "return undefinedglobal ( 1 , 2 )",
    "undefinedglobal = 1",
    "local s = 'x' return s : nomethod ( 1 , 2 )",
    "local t = { } t . x . y = 1",
    "local t = { } return t . f ( 1 , 2 )",
    "local t = { } return t : m ( 1 , 2 )",
    "local a , b = { } , 2 return a < b",
    "local a , b = { } , { } return a <= b",
    "local a = 'x' return a < 1",
    "local a = 'x' return 1 >= a",
    "for i = 1 , 'x' do end",
    "for i = { } , 2 do end",
    "for i = 1 , 2 , 'z' do end",
    "for i = 1 , 2 , 0 do return i end",
    "for k in nil do end",
    "for k in 5 do end",
    "for k , v in pairs ( nil ) do end",
    "local function f ( ) error ( 'm' ) end f ( )",
    "local function f ( ) error ( 'm' , 2 ) end f ( )",
    "local function f ( ) error ( 'm' , 2 ) end return f ( )",
    "local function f ( ) error ( 'm' , 3 ) end local function g ( ) f ( ) end g ( )",
    "local function f ( ) error ( 'm' , 3 ) end local function g ( ) return f ( ) end g ( )",
    "local function f ( ) local x = nil + 1 end local function g ( ) return f ( ) end return ( g ( ) )",
    "local function f ( ... ) return ... + 1 end return f ( )",
    "local function f ( ... ) local a , b = ... return a .. b end return f ( 1 )",
    "return # nil",
    "return - { }",
    "return nil .. 'x'",
    "return 1 .. { }",
    "return ( 1 ) ( )",
    "return ( 'x' ) ( )",
    "return ( nil ) . x",
    "return ( 'abc' ) . x . y",
    "return ( 5 ) . x",
    "return ( { } ) . x . y",
    "local t = setmetatable ( { } , { __index = function ( t , k ) return k . z . w end } ) return t . q",
    "local t = setmetatable ( { } , { __add = function ( a , b ) return a . x . y end } ) return t + 1",
    "local t = setmetatable ( { } , { __call = function ( self , a ) return a . x end } ) return t ( 1 )",
    "local t = setmetatable ( { } , { __index = function ( t , k ) error ( 'idx' , 2 ) end } ) return t . q",
    "string . rep ( )",
    "local s = string s . rep ( { } , 1 )",
    "( 'x' ) : rep ( { } )",
    "( 'x' ) : bad ( )",
    "string . format ( '%d' , 'x' )",
    "math . floor ( { } )",
    "tostring ( )",
    "setmetatable ( 1 , { } )",
    "ipairs ( )",
    "table . concat ( { { } } )",
    "table . insert ( 1 , 2 )",
    "table . insert ( { } , 1 , 2 , 3 )",
    "select ( 0 )",
    "unpack ( )",
    "tonumber ( )",
    "tonumber ( 1 , 99 )",
    "next ( { } , 'nokey' )",
    "assert ( false )",
    "assert ( nil , 'msg' )",
    "assert ( false , { } )",
    "assert ( 1 == 2 , 'a' .. 'b' )",
    "error ( )",
    "error ( nil )",
    "error ( { } )",
    "error ( 'm' , 0 )",
    "error ( 'm' , 1 )",
    "error ( 'm' , 2 )",
    "error ( 12 )",
    "local a = 1 a . b = 2",
    "local a = 1 return a . b . c",
    "local a = true return a [ 1 ]",
    "upv . x = 1",
    "return upv . x",
    "return upv ( )",
    "return upv + 1",
    "return 1 + uptab . x",
    "return uptab . x . y",
    "return uptab : m ( )",
    "uptab . x ( )",
    "local t = { 1 , 2 } t [ nil ] = 1",
    "local t = { } t [ 0 / 0 ] = 1",
    "local a = { } local b = a . x + a . y",
    "local a = { x = 1 } return a . x + a . y * 2",
    "local a = { } return a . x . y . z",
    "local a , b , c = 1 , nil , 3 return a + b + c",
    "local a , b , c = 1 , 2 return a * b - c",
    "local a = { } return - a . x",
    "local a = { } return # a . x",
    "local a = { } return a . x .. 'k'",
    "local a = { } return 'k' .. a . x .. 'j'",
    "local a = { } return a [ 1 ] [ 2 ]",
    "local a , k = { } , 'key' return a [ k ] [ k ]",
    "local a , k = { } , 'key' return a [ k ] . z + 1",
    "local a = { } return a [ 'not_an_id' ] ( )",
    "local a = { } return a [ 1.5 ] ( )",
    "local a = { } return a [ true ] ( )",
    "local a = { } a . b . c . d = 1",
    "local a = { } a . b ( ) . c = 1",
    "local a = { } return a . b ( a . c , a . d . e )",
    "local a = { } return { a . x . y }",
    "local a = { } return { k = a . x . y , 1 , 2 }",
    "local a = { } local b = { a . x ( ) }",
    "local a = { } if a . x . y then end",
    "local a = { } while a . x > 1 do end",
    "local a = { } repeat until a . x . y",
    "local a = { } if a . x < a . y then end",
    "local a = { } if not a . x . y then end",
    "local a = { } return a . x and a . y . z",
    "local a = { } return a . x or a . y . z",
    "local a = { } return a . x == a . y . z",
    "local a , b = { } local c = a . x , b . y",
    "local a = 'str' return a . x . y",
    "local a = 'str' return a + 1",
    "local a = 'str' return a ( )",
    "local a = 'str' return # a . len . x",
    "local a = 5 return a : x ( )",
    "local a = 5 return a ( )",
    "local function f ( ) end return f ( ) . x",
    "local function f ( ) end return f ( ) ( )",
    "local function f ( ) end return f . x . y",
    "local function f ( ) end return f + 1",
    "local function f ( ) return f < f end return f ( )",
    "return math . nofunc ( 1 )",
    "return math . pi ( )",
    "return math . floor . x . y",
    "return string . x . y",
    "math . x = 1",
    "string . len = nil",
    "return # math . floor",
    "return math . huge .. { }",
    "return KEYS . x . y",
    "return ARGV [ 1 ] . x",
    "return redis . nofunc ( )",
];

fn gen_errors(r: &mut Rng) -> Script {
    let mut b = Batch::new("local upv local uptab = {}");
    for _ in 0..50 {
        let toks: Vec<&str> = r.pick(FAILING).split(' ').collect();
        let breaks = *[0u64, 10, 30, 60].get(r.below(4)).unwrap();
        let mut body = String::new();
        if r.chance(20) {
            body.push_str("\n\n");
        }
        for (i, t) in toks.iter().enumerate() {
            if i > 0 {
                // A line may not start with the parenthesis of a call.
                body.push(if *t != "(" && r.chance(breaks) { '\n' } else { ' ' });
            }
            body.push_str(t);
        }
        if r.chance(20) {
            body.push('\n');
        }
        b.case(body);
    }
    b.finish()
}

// ---------------------------------------------------------------------------
// Running
// ---------------------------------------------------------------------------

type Generator = fn(&mut Rng) -> Script;

const GENERATORS: &[(&str, Generator)] = &[
    ("tables", gen_tables),
    ("sort", gen_sort),
    ("expr", gen_expr),
    ("convert", gen_convert),
    ("format", gen_format),
    ("pattern", gen_pattern),
    ("strings", gen_strings),
    ("logic", gen_logic),
    ("multi", gen_multi),
    ("syntax", gen_syntax),
    ("bit", gen_bit),
    ("cjson", gen_cjson),
    ("struct", gen_struct),
    ("cmsgpack", gen_cmsgpack),
    ("meta", gen_meta),
    ("coro", gen_coro),
    ("closure", gen_closure),
    ("errors", gen_errors),
];

/// The elements of a reply that is an array of bulk strings.
fn elements(reply: &[u8]) -> Option<Vec<Vec<u8>>> {
    let line_end = |from: usize| reply[from..].windows(2).position(|w| w == b"\r\n").map(|p| from + p);
    if reply.first() != Some(&b'*') {
        return None;
    }
    let end = line_end(0)?;
    let count: usize = std::str::from_utf8(&reply[1..end]).ok()?.parse().ok()?;
    let mut at = end + 2;
    let mut out = Vec::with_capacity(count);
    for _ in 0..count {
        if reply.get(at) != Some(&b'$') {
            return None;
        }
        let end = line_end(at)?;
        let length: usize = std::str::from_utf8(&reply[at + 1..end]).ok()?.parse().ok()?;
        out.push(reply.get(end + 2..end + 2 + length)?.to_vec());
        at = end + 2 + length + 2;
    }
    Some(out)
}

fn seeds() -> (u64, u64) {
    match std::env::var("CACHYON_LUA_FUZZ_SEEDS") {
        Ok(text) => {
            let (from, to) = text.split_once("..").expect("CACHYON_LUA_FUZZ_SEEDS is from..to");
            (from.parse().expect("a seed"), to.parse().expect("a seed"))
        }
        Err(_) => (0, 60),
    }
}

/// An environment that stops a script the generators got wrong, one that
/// does not end, before it is sent anywhere.
fn bounded_env() -> ScriptEnv {
    let mut env = ScriptEnv::new();
    env.set_limits(Limits { time: Some(TOO_LONG * 4), memory: Some(512 << 20), check_every: Some(10_000) });
    env
}

/// Longer than any generated script should run here. One that does is not
/// sent to the reference, which is a shared server.
const TOO_LONG: Duration = Duration::from_millis(500);

fn run_ours(env: &mut ScriptEnv, script: &[u8]) -> Vec<u8> {
    let none: &[&[u8]] = &[];
    let reply = env.eval(script, none, none, false, &mut |_| Resp::Null);
    let mut out = BytesMut::new();
    reply.encode(&mut out);
    out.to_vec()
}

/// The script as generated, and the test's own generators, are the same for
/// a seed on every run.
#[test]
fn generators_are_deterministic() {
    for (index, (name, generate)) in GENERATORS.iter().enumerate() {
        let first = generate(&mut Rng::new(7, index as u64));
        let second = generate(&mut Rng::new(7, index as u64));
        assert_eq!(first.source, second.source, "{name}");
        let other = generate(&mut Rng::new(8, index as u64));
        assert_ne!(first.source, other.source, "{name}");
    }
}

/// Every generated script runs here without the reference: nothing panics,
/// nothing hangs, and a script that is run twice answers the same.
#[test]
fn generated_scripts_run() {
    run_on_big_stack(|| {
        let mut env = bounded_env();
        for seed in 0..25 {
            for (index, (name, generate)) in GENERATORS.iter().enumerate() {
                let script = generate(&mut Rng::new(seed, index as u64));
                let started = Instant::now();
                let first = run_ours(&mut env, script.source.as_bytes());
                assert!(started.elapsed() < TOO_LONG, "{name} seed {seed} runs for {:?}", started.elapsed());
                let again = run_ours(&mut bounded_env(), script.source.as_bytes());
                assert_eq!(harness::escape(&first), harness::escape(&again), "{name} seed {seed}");
                assert!(elements(&first).is_some(), "{name} seed {seed} does not return its array: {}", harness::escape(&first));
            }
            env.flush();
        }
    });
}

fn run_on_big_stack(f: impl FnOnce() + Send + 'static) {
    std::thread::Builder::new().stack_size(cachyon::lua::STACK_NEEDED).spawn(f).expect("spawn").join().expect("the fuzzing thread panicked");
}

/// A tool for looking into a difference: runs the script in the file
/// `CACHYON_LUA_PROBE` names, here and on the reference, and prints both
/// replies. `generator:seed` in place of a file name stands for the script
/// that generator writes for that seed, which is printed too.
#[test]
#[ignore = "a tool: CACHYON_LUA_PROBE=file cargo test --test lua_fuzz probe -- --ignored --nocapture"]
fn probe() {
    let path = std::env::var("CACHYON_LUA_PROBE").expect("CACHYON_LUA_PROBE names a file");
    let generated = path.split_once(':').and_then(|(name, seed)| {
        let index = GENERATORS.iter().position(|(n, _)| *n == name)?;
        Some(GENERATORS[index].1(&mut Rng::new(seed.parse().ok()?, index as u64)).source.into_bytes())
    });
    let source = match generated {
        Some(source) => {
            println!("{}", String::from_utf8_lossy(&source));
            source
        }
        None => std::fs::read(&path).expect("read the script"),
    };
    run_on_big_stack(move || {
        let show = |reply: &[u8]| match elements(reply) {
            Some(items) => items.iter().enumerate().map(|(i, item)| format!("  {i}: {}", harness::escape(item))).collect::<Vec<_>>().join("\n"),
            None => format!("  {}", harness::escape(reply)),
        };
        let started = Instant::now();
        let ours = run_ours(&mut bounded_env(), &source);
        println!("here:\n{}", show(&ours));
        if started.elapsed() >= TOO_LONG {
            println!("runs for {:?} here: not sent to the reference", started.elapsed());
            return;
        }
        if let Some(address) = harness::reference_address() {
            let theirs = Reference::connect(&address, false).command(&[b"EVAL", &source, b"0"]);
            println!("reference:\n{}", show(&theirs));
            println!("{}", if ours == theirs { "the same" } else { "DIFFERENT" });
        }
    });
}

#[test]
fn fuzz_matches_reference() {
    let Some(address) = harness::reference_address() else {
        println!("lua fuzz: CACHYON_COMPAT_REDIS is not set, nothing to compare with");
        return;
    };
    run_on_big_stack(move || fuzz(&address));
}

fn fuzz(address: &str) {
    let (from, to) = seeds();
    let only = std::env::var("CACHYON_LUA_FUZZ_ONLY").ok();
    let mut reference = Reference::connect(address, false);
    let mut second = std::env::var("CACHYON_LUA_FUZZ_REDIS2").ok().map(|a| Reference::connect(&a, false));
    let mut env = bounded_env();
    let directory = std::path::PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("target").join("lua_fuzz");
    let mut failures: Vec<String> = Vec::new();
    let mut platforms: Vec<String> = Vec::new();
    let (mut scripts, mut cases, mut differing, mut platform) = (0u64, 0u64, 0u64, 0u64);
    let mut per_generator = vec![(0u64, 0u64); GENERATORS.len()];
    for seed in from..to {
        for (index, (name, generate)) in GENERATORS.iter().enumerate() {
            if only.as_ref().is_some_and(|o| o != name) {
                continue;
            }
            let script = generate(&mut Rng::new(seed, index as u64));
            let source = script.source.as_bytes();
            let started = Instant::now();
            let ours = run_ours(&mut env, source);
            if started.elapsed() >= TOO_LONG {
                failures.push(format!("{name} seed {seed}: runs for {:?} here and was not sent to the reference", started.elapsed()));
                continue;
            }
            let theirs = reference.command(&[b"EVAL", source, b"0"]);
            scripts += 1;
            let Some(want) = elements(&theirs) else {
                // The generator wrote a script that does not run to its end.
                failures.push(format!("{name} seed {seed}: the reference does not return the array: {}", harness::escape(&theirs[..theirs.len().min(300)])));
                continue;
            };
            cases += want.len() as u64;
            per_generator[index].0 += want.len() as u64;
            if ours == theirs {
                continue;
            }
            let other = second.as_mut().map(|s| s.command(&[b"EVAL", source, b"0"])).and_then(|reply| elements(&reply));
            let got = elements(&ours);
            let mut report = String::new();
            let mut real = 0;
            match &got {
                None => {
                    real += 1;
                    writeln!(report, "  our reply is not the array: {}", harness::escape(&ours[..ours.len().min(400)])).unwrap();
                }
                Some(got) => {
                    if got.len() != want.len() {
                        real += 1;
                        writeln!(report, "  {} elements here, {} on the reference", got.len(), want.len()).unwrap();
                    }
                    for (i, (g, w)) in got.iter().zip(&want).enumerate() {
                        if g == w {
                            continue;
                        }
                        if let Some(o) = other.as_ref().filter(|o| o.get(i) != Some(w)) {
                            // The two references do not agree with each
                            // other here: said, and not held against us.
                            platform += 1;
                            if platforms.len() < 25 {
                                let part = script.parts.get(i).map(String::as_str).unwrap_or("?");
                                let second = o.get(i).map(|e| harness::escape(e)).unwrap_or_default();
                                platforms.push(format!("{name} seed {seed} element {i}: {}\n    reference: {}\n    second:    {}\n    here:      {}", part.replace('\n', "\\n"), harness::escape(w), second, harness::escape(g)));
                            }
                            continue;
                        }
                        real += 1;
                        if real <= 3 {
                            let part = script.parts.get(i).map(String::as_str).unwrap_or("?");
                            writeln!(report, "  element {i}: {}\n    reference: {}\n    here:      {}", part.replace('\n', "\\n"), harness::escape(w), harness::escape(g)).unwrap();
                        }
                    }
                }
            }
            if real == 0 {
                continue;
            }
            differing += real;
            per_generator[index].1 += real;
            let _ = std::fs::create_dir_all(&directory);
            let path = directory.join(format!("{name}_{seed}.lua"));
            let _ = std::fs::write(&path, source);
            if failures.len() < 25 {
                failures.push(format!("{name} seed {seed}: {real} differ ({})\n{report}", path.display()));
            }
        }
        // Nothing is flushed between seeds: the environment forgets old
        // EVAL scripts by itself, as the reference does.
    }
    println!("lua fuzz: seeds {from}..{to}, {scripts} scripts, {cases} cases, {differing} differ, {platform} differ between the two references");
    for ((name, _), (cases, differ)) in GENERATORS.iter().zip(&per_generator) {
        if *cases > 0 {
            println!("  {name:<9} {cases:>8} cases, {differ} differ");
        }
    }
    for p in &platforms {
        println!("the references differ: {p}");
    }
    if !failures.is_empty() {
        for f in &failures {
            println!("{f}");
        }
        panic!("{} generated scripts differ from the reference", failures.len());
    }
}
