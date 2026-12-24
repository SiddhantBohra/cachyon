//! The `struct` library: packing values into binary strings and back,
//! behaving as the one bundled with the reference does.
//!
//! A format is a string of one-letter options. `b B h H l L T i I` are
//! integers (`i`/`I` take an optional byte count up to 32), `f` and `d`
//! floats, `s` a zero-terminated string, `c` a fixed-size one (`c0`: the
//! whole string when packing, a length taken from the previous result when
//! unpacking), `x` a padding byte; `<`, `>` and `!` set the byte order and
//! the alignment, and a space does nothing. The sizes are those of the
//! reference's 64-bit build.
//!
//! The oddities are kept as they are: a format ends at its first zero
//! byte, integers wider than eight bytes carry only 64 bits, and the sign
//! of such an integer is found with a shift whose count wraps at 64.

use super::lib_base::{install, make_lib};
use super::number;
use super::state::Lua;
use super::value::Value;
use super::vm::{NativeFn, Vm, MAXCSTACK, R};

const ORDER: &[&str] = &["pack", "size", "unpack"];

/// The widest integer `i`/`I` may ask for, in bytes.
const MAXINTSIZE: i32 = 32;
/// The alignment a bare `!` stands for.
const MAXALIGN: i32 = 8;

pub(crate) fn open(l: &mut Lua) {
    let funcs: &[(&str, NativeFn)] = &[("pack", st_pack), ("unpack", st_unpack), ("size", st_size)];
    let t = make_lib(l, funcs, ORDER);
    install(l, "struct", t);
}

/// The settings the control options change.
struct Header {
    little: bool,
    align: u64,
}

impl Header {
    fn new() -> Header {
        Header { little: true, align: 1 }
    }
}

/// The format argument, up to its first zero byte.
fn format_arg(vm: &mut Vm) -> R<Vec<u8>> {
    let s = vm.check_str(1)?;
    let b = vm.l.s(s);
    let end = b.iter().position(|&c| c == 0).unwrap_or(b.len());
    Ok(b[..end].to_vec())
}

/// The decimal number at `fmt[*i..]`, or `df` when there is none.
fn getnum(vm: &mut Vm, fmt: &[u8], i: &mut usize, df: i32) -> R<i32> {
    if *i >= fmt.len() || !fmt[*i].is_ascii_digit() {
        return Ok(df);
    }
    let mut a: i32 = 0;
    while *i < fmt.len() && fmt[*i].is_ascii_digit() {
        let d = (fmt[*i] - b'0') as i32;
        if a > i32::MAX / 10 || a * 10 > i32::MAX - d {
            return Err(vm.lib_err("integral size overflow"));
        }
        a = a * 10 + d;
        *i += 1;
    }
    Ok(a)
}

/// How many bytes option `opt` stands for; 0 for the ones without a fixed
/// size and for anything that is not a data option.
fn optsize(vm: &mut Vm, opt: u8, fmt: &[u8], i: &mut usize) -> R<u64> {
    Ok(match opt {
        b'B' | b'b' => 1,
        b'H' | b'h' => 2,
        b'L' | b'l' | b'T' => 8,
        b'f' => 4,
        b'd' => 8,
        b'x' => 1,
        b'c' => getnum(vm, fmt, i, 1)? as u64,
        b'i' | b'I' => {
            let sz = getnum(vm, fmt, i, 4)?;
            if sz > MAXINTSIZE {
                return Err(vm.lib_err(&format!("integral size {} is larger than limit of {}", sz, MAXINTSIZE)));
            }
            sz as u64
        }
        _ => 0,
    })
}

/// The padding before an item of `size` bytes at offset `len`.
fn gettoalign(len: u64, h: &Header, opt: u8, size: u64) -> u64 {
    if size == 0 || opt == b'c' {
        return 0;
    }
    let size = size.min(h.align);
    size.wrapping_sub(len & (size - 1)) & (size - 1)
}

/// An option that is not a data option: a setting, or an error.
fn controloptions(vm: &mut Vm, opt: u8, fmt: &[u8], i: &mut usize, h: &mut Header) -> R<()> {
    match opt {
        b' ' => {}
        b'>' => h.little = false,
        b'<' => h.little = true,
        b'!' => {
            let a = getnum(vm, fmt, i, MAXALIGN)?;
            if a <= 0 || a & (a - 1) != 0 {
                return Err(vm.lib_err(&format!("alignment {} is not a power of 2", a)));
            }
            h.align = a as u64;
        }
        _ => {
            let mut msg = b"invalid format option '".to_vec();
            msg.push(opt);
            msg.push(b'\'');
            return Err(vm.arg_error_b(1, &msg));
        }
    }
    Ok(())
}

/// A number argument of `pack`. The reference pushes a nil after the
/// arguments before it reads them, so a missing one is "nil", not "no
/// value".
fn pack_num(vm: &mut Vm, arg: usize, nargs: usize) -> R<f64> {
    if arg > nargs {
        return Err(vm.arg_error(arg, "number expected, got nil"));
    }
    vm.check_num(arg)
}

fn st_pack(vm: &mut Vm) -> R<usize> {
    let fmt = format_arg(vm)?;
    let nargs = vm.nargs();
    let mut h = Header::new();
    let mut arg = 2usize;
    let mut total: u64 = 0;
    let mut out: Vec<u8> = Vec::new();
    let mut i = 0usize;
    while i < fmt.len() {
        let opt = fmt[i];
        i += 1;
        let mut size = optsize(vm, opt, &fmt, &mut i)?;
        let toalign = gettoalign(total, &h, opt, size);
        total = total.wrapping_add(toalign);
        out.resize(out.len() + toalign as usize, 0);
        match opt {
            b'b' | b'B' | b'h' | b'H' | b'l' | b'L' | b'T' | b'i' | b'I' => {
                let n = pack_num(vm, arg, nargs)?;
                arg += 1;
                // Only 64 bits of the value exist, however wide the field.
                // A negative number is cast to `long`, any other (a NaN is
                // not negative) to `unsigned long`.
                let mut value: u64 = if n < 0.0 { number::to_i64(n) as u64 } else { number::to_u64(n) };
                let start = out.len();
                for _ in 0..size {
                    out.push(value as u8);
                    value >>= 8;
                }
                if !h.little {
                    out[start..].reverse();
                }
            }
            b'x' => out.push(0),
            b'f' => {
                let f = pack_num(vm, arg, nargs)? as f32;
                arg += 1;
                if h.little {
                    out.extend_from_slice(&f.to_le_bytes());
                } else {
                    out.extend_from_slice(&f.to_be_bytes());
                }
            }
            b'd' => {
                let d = pack_num(vm, arg, nargs)?;
                arg += 1;
                if h.little {
                    out.extend_from_slice(&d.to_le_bytes());
                } else {
                    out.extend_from_slice(&d.to_be_bytes());
                }
            }
            b'c' | b's' => {
                if arg > nargs {
                    return Err(vm.arg_error(arg, "string expected, got nil"));
                }
                let s = vm.check_str(arg)?;
                arg += 1;
                let l = vm.l.s(s).len() as u64;
                if size == 0 {
                    size = l;
                }
                if l < size {
                    // Reported against the argument after the string.
                    return Err(vm.arg_error(arg, "string too short"));
                }
                vm.check_alloc(out.len() + size as usize)?;
                out.extend_from_slice(&vm.l.s(s)[..size as usize]);
                if opt == b's' {
                    out.push(0);
                    size += 1;
                }
            }
            _ => controloptions(vm, opt, &fmt, &mut i, &mut h)?,
        }
        total = total.wrapping_add(size);
    }
    vm.push_vec(out);
    Ok(1)
}

/// The integer of `size` bytes at the start of `b`. Bytes beyond eight
/// fall off the top of the 64 bits it is gathered in.
fn getinteger(b: &[u8], little: bool, signed: bool, size: u64) -> f64 {
    let mut l: u64 = 0;
    if little {
        for &c in b.iter().rev() {
            l = (l << 8) | c as u64;
        }
    } else {
        for &c in b {
            l = (l << 8) | c as u64;
        }
    }
    if !signed {
        return l as f64;
    }
    // The shift count wraps at 64, as the reference's processor has it.
    let mask = u64::MAX << ((size * 8).wrapping_sub(1) & 63);
    if l & mask != 0 {
        l |= mask;
    }
    l as i64 as f64
}

fn st_unpack(vm: &mut Vm) -> R<usize> {
    let fmt = format_arg(vm)?;
    let ds = vm.check_str(2)?;
    let data = vm.l.strs.bytes_of(ds).clone();
    let ld = data.len() as u64;
    // The position is unsigned: a negative one is a huge one.
    let mut pos = vm.opt_int(3, 1)? as u64;
    if pos == 0 {
        return Err(vm.arg_error(3, "offset must be 1 or greater"));
    }
    pos -= 1;
    let mut h = Header::new();
    let mut n = 0usize;
    let mut i = 0usize;
    while i < fmt.len() {
        let opt = fmt[i];
        i += 1;
        let mut size = optsize(vm, opt, &fmt, &mut i)?;
        pos = pos.wrapping_add(gettoalign(pos, &h, opt, size));
        if !(size <= ld && pos <= ld - size) {
            return Err(vm.arg_error(2, "data string too short"));
        }
        if vm.nargs() + 2 > MAXCSTACK {
            return Err(vm.lib_err("stack overflow (too many results)"));
        }
        let p = pos as usize;
        match opt {
            b'b' | b'B' | b'h' | b'H' | b'l' | b'L' | b'T' | b'i' | b'I' => {
                let v = getinteger(&data[p..p + size as usize], h.little, opt.is_ascii_lowercase(), size);
                vm.push(Value::Num(v));
                n += 1;
            }
            b'x' => {}
            b'f' => {
                let b: [u8; 4] = [data[p], data[p + 1], data[p + 2], data[p + 3]];
                let f = if h.little { f32::from_le_bytes(b) } else { f32::from_be_bytes(b) };
                vm.push(Value::Num(f as f64));
                n += 1;
            }
            b'd' => {
                let mut b = [0u8; 8];
                b.copy_from_slice(&data[p..p + 8]);
                let d = if h.little { f64::from_le_bytes(b) } else { f64::from_be_bytes(b) };
                vm.push(Value::Num(d));
                n += 1;
            }
            b'c' => {
                if size == 0 {
                    // The length is the previous result, which is taken
                    // back; a string that reads as a number will do.
                    let prev = if n == 0 { None } else { vm.tonumber(vm.arg(vm.nargs())) };
                    let len = match prev {
                        Some(x) => x,
                        None => return Err(vm.lib_err("format 'c0' needs a previous size")),
                    };
                    // A number stored in a `size_t`.
                    size = number::to_u64(len);
                    vm.pop();
                    n -= 1;
                    if !(size <= ld && pos <= ld - size) {
                        return Err(vm.arg_error(2, "data string too short"));
                    }
                }
                vm.push_str(&data[p..p + size as usize]);
                n += 1;
            }
            b's' => {
                let e = match data[p..].iter().position(|&c| c == 0) {
                    Some(e) => e,
                    None => return Err(vm.lib_err("unfinished string in data")),
                };
                vm.push_str(&data[p..p + e]);
                size = e as u64 + 1;
                n += 1;
            }
            _ => controloptions(vm, opt, &fmt, &mut i, &mut h)?,
        }
        pos = pos.wrapping_add(size);
    }
    vm.push(Value::Num(pos.wrapping_add(1) as i64 as f64));
    Ok(n + 1)
}

fn st_size(vm: &mut Vm) -> R<usize> {
    let fmt = format_arg(vm)?;
    let mut h = Header::new();
    let mut pos: u64 = 0;
    let mut i = 0usize;
    while i < fmt.len() {
        let opt = fmt[i];
        i += 1;
        let size = optsize(vm, opt, &fmt, &mut i)?;
        pos = pos.wrapping_add(gettoalign(pos, &h, opt, size));
        if opt == b's' {
            return Err(vm.arg_error(1, "option 's' has no fixed size"));
        } else if opt == b'c' && size == 0 {
            return Err(vm.arg_error(1, "option 'c0' has no fixed size"));
        }
        // Letters and digits that are not options are passed over.
        if !opt.is_ascii_alphanumeric() {
            controloptions(vm, opt, &fmt, &mut i, &mut h)?;
        }
        pos = pos.wrapping_add(size);
    }
    vm.push(Value::Num(pos as i64 as f64));
    Ok(1)
}
