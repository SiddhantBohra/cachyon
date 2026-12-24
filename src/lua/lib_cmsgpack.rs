//! The `cmsgpack` library: MessagePack as the reference's bundled encoder
//! writes and reads it.
//!
//! The choices that show in the bytes are the reference's: a number that
//! is a whole 64-bit integer is packed as the smallest integer that holds
//! it, any other as a 32-bit float when that loses nothing and a double
//! otherwise; a table is an array when its keys are exactly 1..n; tables
//! nested deeper than 16 levels become nil. The reader knows the classic
//! formats only (no bin or ext).

use super::lib_base::{install, make_lib};
use super::number;
use super::state::Lua;
use super::value::{TableId, Value};
use super::vm::{NativeFn, Vm, R};

const ORDER: &[&str] = &["_DESCRIPTION", "pack", "_NAME", "unpack", "_COPYRIGHT", "_VERSION", "unpack_one", "unpack_limit"];

const MAX_NESTING: usize = 16;

pub(crate) fn open(l: &mut Lua) {
    let funcs: &[(&str, NativeFn)] = &[("pack", mp_pack), ("unpack", mp_unpack), ("unpack_one", mp_unpack_one), ("unpack_limit", mp_unpack_limit)];
    let t = make_lib(l, funcs, ORDER);
    let fields: &[(&str, &[u8])] = &[
        ("_NAME", b"cmsgpack"),
        ("_VERSION", b"lua-cmsgpack 0.4.0"),
        ("_COPYRIGHT", b"Copyright (C) 2012, Salvatore Sanfilippo"),
        ("_DESCRIPTION", b"MessagePack C implementation for Lua"),
    ];
    for (k, v) in fields {
        let s = l.new_string(v);
        l.raw_set_str(t, k, s);
    }
    install(l, "cmsgpack", t);
}

// ----- packing -----

fn encode_bytes(out: &mut Vec<u8>, s: &[u8]) {
    let len = s.len();
    if len < 32 {
        out.push(0xa0 | len as u8);
    } else if len <= 0xff {
        out.push(0xd9);
        out.push(len as u8);
    } else if len <= 0xffff {
        out.push(0xda);
        out.extend_from_slice(&(len as u16).to_be_bytes());
    } else {
        out.push(0xdb);
        out.extend_from_slice(&(len as u32).to_be_bytes());
    }
    out.extend_from_slice(s);
}

fn encode_int(out: &mut Vec<u8>, n: i64) {
    if n >= 0 {
        if n <= 127 {
            out.push(n as u8);
        } else if n <= 0xff {
            out.push(0xcc);
            out.push(n as u8);
        } else if n <= 0xffff {
            out.push(0xcd);
            out.extend_from_slice(&(n as u16).to_be_bytes());
        } else if n <= 0xffff_ffff {
            out.push(0xce);
            out.extend_from_slice(&(n as u32).to_be_bytes());
        } else {
            out.push(0xcf);
            out.extend_from_slice(&(n as u64).to_be_bytes());
        }
    } else if n >= -32 {
        out.push(n as u8);
    } else if n >= -128 {
        out.push(0xd0);
        out.push(n as u8);
    } else if n >= -32768 {
        out.push(0xd1);
        out.extend_from_slice(&(n as i16).to_be_bytes());
    } else if n >= -2147483648 {
        out.push(0xd2);
        out.extend_from_slice(&(n as i32).to_be_bytes());
    } else {
        out.push(0xd3);
        out.extend_from_slice(&n.to_be_bytes());
    }
}

fn encode_number(out: &mut Vec<u8>, n: f64) {
    // A whole number is one that survives a cast to `int64_t` and back.
    // The cast is the processor's: 2^63 comes back as itself on AArch64,
    // where it was held to the largest integer, and is packed as that
    // integer; on x86-64 it comes back as -2^63 and is packed as a float.
    if !n.is_infinite() && number::to_i64(n) as f64 == n {
        encode_int(out, number::to_i64(n));
    } else {
        let f = n as f32;
        if f as f64 == n {
            out.push(0xca);
            out.extend_from_slice(&f.to_be_bytes());
        } else {
            out.push(0xcb);
            out.extend_from_slice(&n.to_be_bytes());
        }
    }
}

/// An array is a table whose keys are exactly the integers 1..n.
fn table_is_an_array(l: &Lua, t: TableId) -> bool {
    let mut count: i64 = 0;
    let mut max: i64 = 0;
    let mut key = Value::Nil;
    while let Ok(Some((k, _))) = l.t(t).next(key) {
        key = k;
        match k {
            // A cast to `int` and back; whichever way the processor
            // answers for a number too large, it is not that number.
            Value::Num(n) if n > 0.0 && number::to_i32(n) as f64 == n => {
                let n = number::to_i32(n) as i64;
                if n > max {
                    max = n;
                }
                count += 1;
            }
            _ => return false,
        }
    }
    max == count
}

/// Packs `v`. A table being packed stays on the Lua stack: reading an
/// array's elements honours `__index`, which may run a script.
fn encode_value(vm: &mut Vm, out: &mut Vec<u8>, v: Value, level: usize) -> R<()> {
    match v {
        Value::Str(s) => encode_bytes(out, vm.l.s(s)),
        Value::Bool(b) => out.push(if b { 0xc3 } else { 0xc2 }),
        Value::Num(n) => encode_number(out, n),
        Value::Table(t) if level < MAX_NESTING => {
            vm.check_cstack(2, "in function mp_encode_lua_table")?;
            vm.push(v);
            if table_is_an_array(vm.l, t) {
                let len = vm.l.t(t).len().max(0) as usize;
                if len <= 15 {
                    out.push(0x90 | len as u8);
                } else if len <= 0xffff {
                    out.push(0xdc);
                    out.extend_from_slice(&(len as u16).to_be_bytes());
                } else {
                    out.push(0xdd);
                    out.extend_from_slice(&(len as u32).to_be_bytes());
                }
                for j in 1..=len {
                    let item = vm.gettable(v, Value::Num(j as f64), None)?;
                    encode_value(vm, out, item, level + 1)?;
                }
            } else {
                let mut len = 0usize;
                let mut key = Value::Nil;
                while let Ok(Some((k, _))) = vm.l.t(t).next(key) {
                    key = k;
                    len += 1;
                }
                if len <= 15 {
                    out.push(0x80 | len as u8);
                } else if len <= 0xffff {
                    out.push(0xde);
                    out.extend_from_slice(&(len as u16).to_be_bytes());
                } else {
                    out.push(0xdf);
                    out.extend_from_slice(&(len as u32).to_be_bytes());
                }
                let mut key = Value::Nil;
                while let Ok(Some((k, val))) = vm.l.t(t).next(key) {
                    key = k;
                    encode_value(vm, out, k, level + 1)?;
                    encode_value(vm, out, val, level + 1)?;
                }
            }
            vm.pop();
        }
        // nil, and everything MessagePack has no form for.
        _ => out.push(0xc0),
    }
    Ok(())
}

fn mp_pack(vm: &mut Vm) -> R<usize> {
    let nargs = vm.nargs();
    if nargs == 0 {
        return Err(vm.arg_error(0, "MessagePack pack needs input."));
    }
    let mut out = Vec::new();
    for i in 1..=nargs {
        let v = vm.arg(i);
        encode_value(vm, &mut out, v, 0)?;
    }
    vm.check_alloc(out.len())?;
    vm.push_vec(out);
    Ok(1)
}

// ----- unpacking -----

enum DecodeError {
    Eof,
    BadFormat,
}

struct Cursor<'a> {
    data: &'a [u8],
    pos: usize,
}

impl<'a> Cursor<'a> {
    fn left(&self) -> usize {
        self.data.len() - self.pos
    }

    /// The next `n` bytes, consumed.
    fn take(&mut self, n: usize) -> Result<&'a [u8], DecodeError> {
        if self.left() < n {
            return Err(DecodeError::Eof);
        }
        let s = &self.data[self.pos..self.pos + n];
        self.pos += n;
        Ok(s)
    }

    /// An item's head byte and `n` bytes of big-endian size or payload,
    /// as an integer.
    fn head(&mut self, n: usize) -> Result<u64, DecodeError> {
        if self.left() < n + 1 {
            return Err(DecodeError::Eof);
        }
        let mut v = 0u64;
        for &b in &self.data[self.pos + 1..self.pos + 1 + n] {
            v = (v << 8) | b as u64;
        }
        self.pos += n + 1;
        Ok(v)
    }
}

/// A container being filled; it sits on the Lua stack.
enum Frame {
    /// Elements left and the index of the one being read.
    Arr(u64, u32),
    /// Pairs left; then whether the key has been read.
    Map(u64, bool),
}

/// What one item turned out to be.
enum Item {
    Scalar(Value),
    Array(u64),
    Map(u64),
}

fn read_item(vm: &mut Vm, c: &mut Cursor) -> Result<Item, DecodeError> {
    if c.left() < 1 {
        return Err(DecodeError::Eof);
    }
    let b = c.data[c.pos];
    let num = |n: f64| Ok(Item::Scalar(Value::Num(n)));
    match b {
        0xcc => num(c.head(1)? as f64),
        0xd0 => num(c.head(1)? as u8 as i8 as f64),
        0xcd => num(c.head(2)? as f64),
        0xd1 => num(c.head(2)? as u16 as i16 as f64),
        0xce => num(c.head(4)? as f64),
        0xd2 => num(c.head(4)? as u32 as i32 as f64),
        // The reference hands a 64-bit unsigned value over as a signed one.
        0xcf => num(c.head(8)? as i64 as f64),
        0xd3 => num(c.head(8)? as i64 as f64),
        0xc0 => {
            c.pos += 1;
            Ok(Item::Scalar(Value::Nil))
        }
        0xc3 => {
            c.pos += 1;
            Ok(Item::Scalar(Value::Bool(true)))
        }
        0xc2 => {
            c.pos += 1;
            Ok(Item::Scalar(Value::Bool(false)))
        }
        0xca => num(f32::from_bits(c.head(4)? as u32) as f64),
        0xcb => num(f64::from_bits(c.head(8)?)),
        0xd9..=0xdb => {
            let size = match b {
                0xd9 => 1,
                0xda => 2,
                _ => 4,
            };
            let start = c.pos;
            let len = c.head(size)? as usize;
            match c.take(len) {
                Ok(s) => Ok(Item::Scalar(Value::Str(vm.l.intern(s)))),
                Err(e) => {
                    c.pos = start;
                    Err(e)
                }
            }
        }
        0xdc => Ok(Item::Array(c.head(2)?)),
        0xdd => Ok(Item::Array(c.head(4)?)),
        0xde => Ok(Item::Map(c.head(2)?)),
        0xdf => Ok(Item::Map(c.head(4)?)),
        _ => {
            if b & 0x80 == 0 {
                c.pos += 1;
                num(b as f64)
            } else if b & 0xe0 == 0xe0 {
                c.pos += 1;
                num(b as i8 as f64)
            } else if b & 0xe0 == 0xa0 {
                let len = (b & 0x1f) as usize;
                if c.left() < 1 + len {
                    return Err(DecodeError::Eof);
                }
                c.pos += 1;
                let s = c.take(len)?;
                Ok(Item::Scalar(Value::Str(vm.l.intern(s))))
            } else if b & 0xf0 == 0x90 {
                c.pos += 1;
                Ok(Item::Array((b & 0x0f) as u64))
            } else if b & 0xf0 == 0x80 {
                c.pos += 1;
                Ok(Item::Map((b & 0x0f) as u64))
            } else {
                Err(DecodeError::BadFormat)
            }
        }
    }
}

/// Reads one value and leaves it on the Lua stack. Containers are filled
/// in place on that stack, without recursion, so nesting is bounded by
/// the Lua stack limit exactly as in the reference.
fn decode_value(vm: &mut Vm, c: &mut Cursor) -> R<Result<(), DecodeError>> {
    let mut frames: Vec<Frame> = Vec::new();
    loop {
        vm.check_cstack(1, "too many return values at once; use unpack_one or unpack_limit instead.")?;
        let item = match read_item(vm, c) {
            Ok(i) => i,
            Err(e) => return Ok(Err(e)),
        };
        let mut complete = match item {
            Item::Scalar(v) => {
                vm.push(v);
                true
            }
            Item::Array(len) => {
                let t = vm.l.new_table(0, 0);
                vm.push(Value::Table(t));
                vm.check_cstack(1, "in function mp_decode_to_lua_array")?;
                if len > 0 {
                    frames.push(Frame::Arr(len, 1));
                    vm.push(Value::Num(1.0));
                }
                len == 0
            }
            Item::Map(len) => {
                let t = vm.l.new_table(0, 0);
                vm.push(Value::Table(t));
                if len > 0 {
                    frames.push(Frame::Map(len, false));
                }
                len == 0
            }
        };
        // A finished value goes into the container around it, which may
        // finish that one too.
        while complete {
            let top = vm.l.cur.top;
            match frames.last_mut() {
                None => return Ok(Ok(())),
                Some(Frame::Arr(left, index)) => {
                    let (t, k, v) = (vm.l.cur.stack[top - 3], vm.l.cur.stack[top - 2], vm.l.cur.stack[top - 1]);
                    *left -= 1;
                    *index += 1;
                    let (left, index) = (*left, *index);
                    vm.l.cur.top -= 2;
                    if let Value::Table(t) = t {
                        vm.rawset(t, k, v)?;
                    }
                    if left > 0 {
                        vm.push(Value::Num(index as f64));
                        complete = false;
                    } else {
                        frames.pop();
                    }
                }
                Some(Frame::Map(left, have_key)) => {
                    if !*have_key {
                        *have_key = true;
                        complete = false;
                    } else {
                        let (t, k, v) = (vm.l.cur.stack[top - 3], vm.l.cur.stack[top - 2], vm.l.cur.stack[top - 1]);
                        *left -= 1;
                        *have_key = false;
                        let left = *left;
                        vm.l.cur.top -= 2;
                        if let Value::Table(t) = t {
                            vm.rawset(t, k, v)?;
                        }
                        if left > 0 {
                            complete = false;
                        } else {
                            frames.pop();
                        }
                    }
                }
            }
        }
    }
}

fn unpack_full(vm: &mut Vm, limit: i64, offset: i64) -> R<usize> {
    let decode_all = limit == 0 && offset == 0;
    let s = vm.check_str(1)?;
    let data = vm.l.strs.bytes_of(s).clone();
    let len = data.len();
    if offset < 0 || limit < 0 {
        return Err(vm.lib_err(&format!("Invalid request to unpack with offset of {} and limit of {}.", offset as i32, len as i32)));
    } else if offset as usize > len {
        return Err(vm.lib_err(&format!("Start offset {} greater than input length {}.", offset as i32, len as i32)));
    }
    let limit = if decode_all { i64::MAX } else { limit };
    let mut c = Cursor { data: &data, pos: offset as usize };
    let first = vm.l.cur.top;
    let mut cnt: i64 = 0;
    while c.left() > 0 && cnt < limit {
        match decode_value(vm, &mut c)? {
            Ok(()) => {}
            Err(DecodeError::Eof) => return Err(vm.lib_err("Missing bytes in input.")),
            Err(DecodeError::BadFormat) => return Err(vm.lib_err("Bad data format in input.")),
        }
        cnt += 1;
    }
    if !decode_all {
        // The offset to go on from comes first; -1 when nothing is left.
        vm.check_cstack(1, "in function mp_unpack_full")?;
        let next = if c.left() == 0 { -1.0 } else { c.pos as f64 };
        vm.push(Value::Nil);
        let top = vm.l.cur.top;
        vm.l.cur.stack.copy_within(first..top - 1, first + 1);
        vm.l.cur.stack[first] = Value::Num(next);
        cnt += 1;
    }
    Ok(cnt as usize)
}

fn mp_unpack(vm: &mut Vm) -> R<usize> {
    unpack_full(vm, 0, 0)
}

fn mp_unpack_one(vm: &mut Vm) -> R<usize> {
    let offset = vm.opt_int(2, 0)?;
    if vm.nargs() > 1 {
        vm.settop(1);
    }
    unpack_full(vm, 1, offset)
}

fn mp_unpack_limit(vm: &mut Vm) -> R<usize> {
    let limit = vm.check_int(2)?;
    let offset = vm.opt_int(3, 0)?;
    if vm.nargs() > 1 {
        vm.settop(1);
    }
    unpack_full(vm, limit, offset)
}
