//! The `string` library.

use super::lib_base::{install, make_lib, upvalue};
use super::lpattern::{memfind, CapValue, MatchState};
use super::number::{self, Spec};
use super::parse::Proto;
use super::state::{Closure, Lua};
use super::value::{LStr, Value};
use super::vm::{NativeFn, Vm, R};

const ORDER: &[&str] = &[
    "sub", "upper", "len", "gfind", "rep", "find", "match", "char", "dump", "gmatch", "reverse", "byte", "format", "gsub",
    "lower",
];

pub(crate) fn open(l: &mut Lua) {
    let funcs: &[(&str, NativeFn)] = &[
        ("byte", str_byte),
        ("char", str_char),
        ("dump", str_dump),
        ("find", str_find),
        ("format", str_format),
        ("gfind", str_gmatch),
        ("gmatch", str_gmatch),
        ("gsub", str_gsub),
        ("len", str_len),
        ("lower", str_lower),
        ("match", str_match),
        ("rep", str_rep),
        ("reverse", str_reverse),
        ("sub", str_sub),
        ("upper", str_upper),
    ];
    let t = make_lib(l, funcs, ORDER);
    // `gfind` is the old name of `gmatch`: one function under two keys.
    let gmatch = l.raw_get_str(t, "gmatch");
    l.raw_set_str(t, "gfind", gmatch);
    install(l, "string", t);
    // Every string indexes into the library: `s:upper()`.
    let mt = l.new_table(0, 1);
    l.raw_set_str(mt, "__index", Value::Table(t));
    l.set_readonly(mt, true);
    l.string_meta = Some(mt);
}

/// A position counted from the end when negative, as the reference does.
fn posrelat(pos: i64, len: usize) -> i64 {
    let pos = if pos < 0 { pos.wrapping_add(len as i64 + 1) } else { pos };
    pos.max(0)
}

fn str_len(vm: &mut Vm) -> R<usize> {
    let s = vm.check_str(1)?;
    let n = vm.l.strs.len(s);
    vm.push(Value::Num(n as f64));
    Ok(1)
}

fn str_sub(vm: &mut Vm) -> R<usize> {
    let s = vm.check_str(1)?;
    let l = vm.l.strs.len(s);
    let mut start = posrelat(vm.check_int(2)?, l);
    let mut end = posrelat(vm.opt_int(3, -1)?, l);
    if start < 1 {
        start = 1;
    }
    if end > l as i64 {
        end = l as i64;
    }
    if start <= end {
        let b = vm.l.strs.bytes_of(s).slice(start as usize - 1..end as usize);
        let v = Value::Str(vm.l.intern_bytes(b));
        vm.push(v);
    } else {
        vm.push(Value::Str(vm.l.names.empty));
    }
    Ok(1)
}

fn str_reverse(vm: &mut Vm) -> R<usize> {
    let s = vm.check_str(1)?;
    let mut b = vm.l.s(s).to_vec();
    b.reverse();
    vm.push_vec(b);
    Ok(1)
}

fn str_lower(vm: &mut Vm) -> R<usize> {
    let s = vm.check_str(1)?;
    let b = vm.l.s(s).to_ascii_lowercase();
    vm.push_vec(b);
    Ok(1)
}

fn str_upper(vm: &mut Vm) -> R<usize> {
    let s = vm.check_str(1)?;
    let b = vm.l.s(s).to_ascii_uppercase();
    vm.push_vec(b);
    Ok(1)
}

fn str_rep(vm: &mut Vm) -> R<usize> {
    let s = vm.check_str(1)?;
    let n = vm.check_i32(2)?;
    let l = vm.l.strs.len(s);
    if n <= 0 || l == 0 {
        vm.push(Value::Str(vm.l.names.empty));
        return Ok(1);
    }
    vm.check_alloc(l.saturating_mul(n as usize))?;
    let b = vm.l.s(s).repeat(n as usize);
    vm.push_vec(b);
    Ok(1)
}

fn str_byte(vm: &mut Vm) -> R<usize> {
    let s = vm.check_str(1)?;
    let l = vm.l.strs.len(s);
    let mut posi = posrelat(vm.opt_int(2, 1)?, l);
    let mut pose = posrelat(vm.opt_int(3, posi)?, l);
    if posi <= 0 {
        posi = 1;
    }
    if pose as u64 > l as u64 {
        pose = l as i64;
    }
    if posi > pose {
        return Ok(0);
    }
    let n = (pose - posi + 1) as usize;
    vm.check_cstack(n, "string slice too long")?;
    for i in 0..n {
        let c = vm.l.s(s)[posi as usize - 1 + i];
        vm.push(Value::Num(c as f64));
    }
    Ok(n)
}

fn str_char(vm: &mut Vm) -> R<usize> {
    let n = vm.nargs();
    let mut b = Vec::with_capacity(n);
    for i in 1..=n {
        let c = vm.check_i32(i)?;
        if !(0..=255).contains(&c) {
            return Err(vm.arg_error(i, "invalid value"));
        }
        b.push(c as u8);
    }
    vm.push_vec(b);
    Ok(1)
}

// ----- string.dump -----

fn dump_string(out: &mut Vec<u8>, s: Option<&[u8]>) {
    match s {
        None => out.extend_from_slice(&0u64.to_le_bytes()),
        Some(b) => {
            out.extend_from_slice(&(b.len() as u64 + 1).to_le_bytes());
            out.extend_from_slice(b);
            out.push(0);
        }
    }
}

fn dump_int(out: &mut Vec<u8>, i: i32) {
    out.extend_from_slice(&i.to_le_bytes());
}

fn dump_function(l: &Lua, out: &mut Vec<u8>, p: &Proto, parent: Option<LStr>) {
    dump_string(out, if parent == Some(p.source) { None } else { Some(l.s(p.source)) });
    dump_int(out, p.linedefined);
    dump_int(out, p.lastlinedefined);
    out.push(p.nups);
    out.push(p.numparams);
    out.push(p.is_vararg);
    out.push(p.maxstacksize);
    dump_int(out, p.code.len() as i32);
    for i in &p.code {
        out.extend_from_slice(&i.to_le_bytes());
    }
    dump_int(out, p.k.len() as i32);
    for k in &p.k {
        match k {
            Value::Nil => out.push(0),
            Value::Bool(b) => {
                out.push(1);
                out.push(*b as u8);
            }
            Value::Num(n) => {
                out.push(3);
                out.extend_from_slice(&n.to_le_bytes());
            }
            Value::Str(s) => {
                out.push(4);
                dump_string(out, Some(l.s(*s)));
            }
            _ => out.push(0),
        }
    }
    dump_int(out, p.p.len() as i32);
    for c in &p.p {
        dump_function(l, out, c, Some(p.source));
    }
    dump_int(out, p.lineinfo.len() as i32);
    for line in &p.lineinfo {
        dump_int(out, *line);
    }
    dump_int(out, p.locvars.len() as i32);
    for lv in &p.locvars {
        dump_string(out, Some(l.s(lv.name)));
        dump_int(out, lv.startpc);
        dump_int(out, lv.endpc);
    }
    dump_int(out, p.upvalues.len() as i32);
    for u in &p.upvalues {
        dump_string(out, Some(l.s(*u)));
    }
}

/// The function as a Lua 5.1 binary chunk (64-bit little-endian layout).
/// Nothing here can load one back, and neither can the reference; the
/// compiler follows the reference closely enough that the bytes agree.
fn str_dump(vm: &mut Vm) -> R<usize> {
    let f = match vm.arg(1) {
        Value::Func(f) => f,
        _ => return Err(vm.type_error_arg(1, "function")),
    };
    let proto = match &vm.l.funcs[f.0 as usize].c {
        Closure::Lua { proto, .. } => proto.clone(),
        _ => return Err(vm.lib_err("unable to dump given function")),
    };
    let mut out = vec![0x1b, b'L', b'u', b'a', 0x51, 0, 1, 4, 8, 4, 8, 0];
    dump_function(vm.l, &mut out, &proto, None);
    vm.push_vec(out);
    Ok(1)
}

// ----- pattern matching -----

const SPECIALS: &[u8] = b"^$*+?.([%-";

fn push_capture(vm: &mut Vm, c: Result<CapValue, &'static str>) -> R<()> {
    match c {
        Ok(CapValue::Str(b)) => {
            let v = Value::Str(vm.l.intern(b));
            vm.push(v);
            Ok(())
        }
        Ok(CapValue::Pos(p)) => {
            vm.push(Value::Num(p as f64));
            Ok(())
        }
        Err(m) => Err(vm.lib_err(m)),
    }
}

/// Pushes the captures of a match (the whole match if there are none and
/// `whole` is set) and returns how many.
fn push_captures(vm: &mut Vm, ms: &MatchState, s: usize, e: usize, whole: bool) -> R<usize> {
    let n = ms.ncaptures(whole);
    vm.check_cstack(n, "too many captures")?;
    for i in 0..n {
        push_capture(vm, ms.get_capture(i, s, e))?;
    }
    Ok(n)
}

fn str_find_aux(vm: &mut Vm, find: bool) -> R<usize> {
    let s = vm.check_str(1)?;
    let p = vm.check_str(2)?;
    let src = vm.l.strs.bytes_of(s).clone();
    let pat = vm.l.strs.bytes_of(p).clone();
    let l1 = src.len();
    let mut init = posrelat(vm.opt_int(3, 1)?, l1) - 1;
    if init < 0 {
        init = 0;
    } else if init as usize > l1 {
        init = l1 as i64;
    }
    let init = init as usize;
    // The reference looks for specials in the pattern as a C string.
    let cpat = &pat[..pat.iter().position(|&c| c == 0).unwrap_or(pat.len())];
    if find && (vm.arg(4).truthy() || !cpat.iter().any(|c| SPECIALS.contains(c))) {
        if let Some(pos) = memfind(&src[init..], &pat) {
            vm.push(Value::Num((init + pos + 1) as f64));
            vm.push(Value::Num((init + pos + pat.len()) as f64));
            return Ok(2);
        }
    } else {
        let anchor = cpat.first() == Some(&b'^');
        let pstart = anchor as usize;
        let mut ms = MatchState::new(&src, &pat);
        let mut s1 = init;
        loop {
            ms.level = 0;
            let r = match ms.do_match(s1, pstart) {
                Ok(r) => r,
                Err(m) => return Err(vm.lib_err(m)),
            };
            if let Some(e) = r {
                if find {
                    vm.push(Value::Num((s1 + 1) as f64));
                    vm.push(Value::Num(e as f64));
                    return Ok(push_captures(vm, &ms, s1, e, false)? + 2);
                }
                return push_captures(vm, &ms, s1, e, true);
            }
            s1 += 1;
            if s1 > l1 || anchor {
                break;
            }
        }
    }
    vm.push(Value::Nil);
    Ok(1)
}

fn str_find(vm: &mut Vm) -> R<usize> {
    str_find_aux(vm, true)
}

fn str_match(vm: &mut Vm) -> R<usize> {
    str_find_aux(vm, false)
}

fn set_upvalue(vm: &mut Vm, i: usize, v: Value) {
    let ci = &vm.l.cur.ci[vm.l.cur.ci.len() - 1];
    if let Value::Func(f) = vm.l.cur.stack[ci.func as usize] {
        if let Closure::Native { upvals, .. } = &mut vm.l.funcs[f.0 as usize].c {
            upvals[i] = v;
        }
    }
}

fn gmatch_aux(vm: &mut Vm) -> R<usize> {
    let (s, p, pos) = match (upvalue(vm, 0), upvalue(vm, 1), upvalue(vm, 2)) {
        // The position is one this function stored: a small whole number.
        (Value::Str(s), Value::Str(p), Value::Num(n)) => (s, p, n as usize),
        _ => return Ok(0),
    };
    let src = vm.l.strs.bytes_of(s).clone();
    let pat = vm.l.strs.bytes_of(p).clone();
    let mut ms = MatchState::new(&src, &pat);
    let mut at = pos;
    while at <= src.len() {
        ms.level = 0;
        let r = match ms.do_match(at, 0) {
            Ok(r) => r,
            Err(m) => return Err(vm.lib_err(m)),
        };
        if let Some(e) = r {
            // An empty match still moves on by one.
            let newstart = if e == at { e + 1 } else { e };
            set_upvalue(vm, 2, Value::Num(newstart as f64));
            return push_captures(vm, &ms, at, e, true);
        }
        at += 1;
    }
    Ok(0)
}

fn str_gmatch(vm: &mut Vm) -> R<usize> {
    let s = vm.check_str(1)?;
    let p = vm.check_str(2)?;
    let f = vm.l.native_with(gmatch_aux, vec![Value::Str(s), Value::Str(p), Value::Num(0.0)]);
    vm.push(f);
    Ok(1)
}

/// Appends the replacement string of `gsub`, with its `%0`..`%9`.
fn add_s(vm: &mut Vm, out: &mut Vec<u8>, ms: &MatchState, s: usize, e: usize, news: &[u8]) -> R<()> {
    let mut i = 0;
    while i < news.len() {
        if news[i] != b'%' {
            out.push(news[i]);
        } else {
            i += 1;
            // Past the end the C code reads the terminating NUL.
            let c = news.get(i).copied().unwrap_or(0);
            if !c.is_ascii_digit() {
                out.push(c);
            } else if c == b'0' {
                out.extend_from_slice(&ms.src[s..e]);
            } else {
                match ms.get_capture((c - b'1') as usize, s, e) {
                    Ok(CapValue::Str(b)) => out.extend_from_slice(b),
                    Ok(CapValue::Pos(p)) => out.extend_from_slice(number::fmt_number(p as f64).as_bytes()),
                    Err(m) => return Err(vm.lib_err(m)),
                }
            }
        }
        i += 1;
    }
    Ok(())
}

fn str_gsub(vm: &mut Vm) -> R<usize> {
    let s = vm.check_str(1)?;
    let p = vm.check_str(2)?;
    let src = vm.l.strs.bytes_of(s).clone();
    let pat = vm.l.strs.bytes_of(p).clone();
    let repl = vm.arg(3);
    let max_s = if vm.arg(4).is_nil() { src.len() as i64 + 1 } else { vm.check_i32(4)? as i64 };
    let repl_str = match repl {
        Value::Num(_) | Value::Str(_) => {
            let r = vm.check_str(3)?;
            Some(vm.l.strs.bytes_of(r).clone())
        }
        Value::Func(_) | Value::Table(_) => None,
        _ => return Err(vm.arg_error(3, "string/function/table expected")),
    };
    let cpat_len = pat.iter().position(|&c| c == 0).unwrap_or(pat.len());
    let anchor = cpat_len > 0 && pat[0] == b'^';
    let pstart = anchor as usize;
    let mut ms = MatchState::new(&src, &pat);
    let mut out: Vec<u8> = Vec::new();
    let mut at = 0usize;
    let mut n = 0i64;
    while n < max_s {
        ms.level = 0;
        let r = match ms.do_match(at, pstart) {
            Ok(r) => r,
            Err(m) => return Err(vm.lib_err(m)),
        };
        if let Some(e) = r {
            n += 1;
            match (&repl_str, repl) {
                (Some(news), _) => add_s(vm, &mut out, &ms, at, e, news)?,
                (None, _) => {
                    let v = if let Value::Func(_) = repl {
                        let func = vm.l.cur.top;
                        vm.push(repl);
                        let nc = push_captures(vm, &ms, at, e, true)?;
                        let _ = nc;
                        vm.call(func, 1)?;
                        vm.pop()
                    } else {
                        let key = match ms.get_capture(0, at, e) {
                            Ok(CapValue::Str(b)) => Value::Str(vm.l.intern(b)),
                            Ok(CapValue::Pos(p)) => Value::Num(p as f64),
                            Err(m) => return Err(vm.lib_err(m)),
                        };
                        vm.gettable(repl, key, None)?
                    };
                    if !v.truthy() {
                        out.extend_from_slice(&src[at..e]);
                    } else {
                        match vm.tostr(v) {
                            Some(sv) => out.extend_from_slice(vm.l.s(sv)),
                            None => {
                                return Err(vm.lib_err(&format!("invalid replacement value (a {})", v.type_name())));
                            }
                        }
                    }
                }
            }
        }
        match r {
            Some(e) if e > at => at = e,
            _ => {
                if at < src.len() {
                    out.push(src[at]);
                    at += 1;
                } else {
                    break;
                }
            }
        }
        if anchor {
            break;
        }
    }
    out.extend_from_slice(&src[at.min(src.len())..]);
    vm.check_alloc(out.len())?;
    vm.push_vec(out);
    vm.push(Value::Num(n as f64));
    Ok(2)
}

// ----- string.format -----

fn add_quoted(out: &mut Vec<u8>, s: &[u8]) {
    out.push(b'"');
    for &c in s {
        match c {
            b'"' | b'\\' | b'\n' => {
                out.push(b'\\');
                out.push(c);
            }
            b'\r' => out.extend_from_slice(b"\\r"),
            0 => out.extend_from_slice(b"\\000"),
            _ => out.push(c),
        }
    }
    out.push(b'"');
}

/// What C's `strlen` would leave of a formatted item.
fn cstr(b: &[u8]) -> &[u8] {
    &b[..b.iter().position(|&c| c == 0).unwrap_or(b.len())]
}

fn str_format(vm: &mut Vm) -> R<usize> {
    let fs = vm.check_str(1)?;
    let fmt = vm.l.strs.bytes_of(fs).clone();
    let mut out: Vec<u8> = Vec::new();
    let mut arg = 1usize;
    let mut i = 0usize;
    let at = |i: usize| -> u8 { fmt.get(i).copied().unwrap_or(0) };
    while i < fmt.len() {
        if fmt[i] != b'%' {
            out.push(fmt[i]);
            i += 1;
            continue;
        }
        i += 1;
        if at(i) == b'%' {
            out.push(b'%');
            i += 1;
            continue;
        }
        arg += 1;
        if arg > vm.nargs() {
            return Err(vm.arg_error(arg, "no value"));
        }
        // Flags, at most two digits of width, at most two of precision.
        let mut spec = Spec::default();
        let start = i;
        while i < fmt.len() && b"-+ #0".contains(&fmt[i]) {
            match fmt[i] {
                b'-' => spec.minus = true,
                b'+' => spec.plus = true,
                b' ' => spec.space = true,
                b'#' => spec.alt = true,
                _ => spec.zero = true,
            }
            i += 1;
        }
        if i - start >= 6 {
            return Err(vm.lib_err("invalid format (repeated flags)"));
        }
        let mut width = 0usize;
        for _ in 0..2 {
            if at(i).is_ascii_digit() {
                width = width * 10 + (at(i) - b'0') as usize;
                i += 1;
            }
        }
        spec.width = width;
        let mut has_dot = false;
        if at(i) == b'.' {
            has_dot = true;
            i += 1;
            let mut prec = 0usize;
            for _ in 0..2 {
                if at(i).is_ascii_digit() {
                    prec = prec * 10 + (at(i) - b'0') as usize;
                    i += 1;
                }
            }
            spec.prec = Some(prec);
        }
        if at(i).is_ascii_digit() {
            return Err(vm.lib_err("invalid format (width or precision too long)"));
        }
        let conv = at(i);
        i += 1;
        match conv {
            b'c' => {
                // The reference casts the number to a C `int`, and `%c`
                // keeps the low byte of that.
                let c = number::to_i32(vm.check_num(arg)?) as u8;
                let item = number::format_bytes(&Spec { prec: None, zero: false, ..spec }, &[c]);
                out.extend_from_slice(cstr(&item));
            }
            b'd' | b'i' => {
                let v = number::to_i64(vm.check_num(arg)?);
                out.extend_from_slice(&number::format_signed(&spec, v));
            }
            b'o' | b'u' | b'x' | b'X' => {
                let v = number::to_u64(vm.check_num(arg)?);
                out.extend_from_slice(&number::format_unsigned(&spec, conv, v));
            }
            b'e' | b'E' | b'f' | b'g' | b'G' => {
                let v = vm.check_num(arg)?;
                out.extend_from_slice(&number::format_float(&spec, conv, v));
            }
            b'q' => {
                let s = vm.check_str(arg)?;
                let b = vm.l.strs.bytes_of(s).clone();
                add_quoted(&mut out, &b);
            }
            b's' => {
                let s = vm.check_str(arg)?;
                let b = vm.l.strs.bytes_of(s).clone();
                if !has_dot && b.len() >= 100 {
                    // Too long to format: taken as it is.
                    out.extend_from_slice(&b);
                } else {
                    out.extend_from_slice(&number::format_bytes(&Spec { zero: false, ..spec }, cstr(&b)));
                }
            }
            other => {
                let mut m = b"invalid option '%".to_vec();
                // At the end of the format the option is the C string's
                // NUL, which the reference's message cannot show.
                if other != 0 {
                    m.push(other);
                }
                m.extend_from_slice(b"' to 'format'");
                return Err(vm.lib_error(&m));
            }
        }
    }
    vm.check_alloc(out.len())?;
    vm.push_vec(out);
    Ok(1)
}
