//! The `bit` library: bitwise operations on 32-bit integers, behaving as
//! the one bundled with the reference does.
//!
//! Every argument goes through one conversion and every result is a signed
//! 32-bit number. The conversion is not a truncation: the number is added
//! to 2^52 + 2^51 and the low 32 bits of the sum's bit pattern are taken.
//! That rounds halves to even, wraps large values modulo 2^32 and turns
//! infinities and NaN into 0, all of which scripts can see.

use super::lib_base::{install, make_lib};
use super::state::Lua;
use super::value::Value;
use super::vm::{NativeFn, Vm, R};

const ORDER: &[&str] = &["band", "rshift", "bor", "bnot", "bswap", "bxor", "tobit", "ror", "lshift", "tohex", "rol", "arshift"];

pub(crate) fn open(l: &mut Lua) {
    let funcs: &[(&str, NativeFn)] = &[
        ("tobit", bit_tobit),
        ("bnot", bit_bnot),
        ("band", bit_band),
        ("bor", bit_bor),
        ("bxor", bit_bxor),
        ("lshift", bit_lshift),
        ("rshift", bit_rshift),
        ("arshift", bit_arshift),
        ("rol", bit_rol),
        ("ror", bit_ror),
        ("bswap", bit_bswap),
        ("tohex", bit_tohex),
    ];
    let t = make_lib(l, funcs, ORDER);
    install(l, "bit", t);
}

/// The 32 bits a number stands for.
fn to_bits32(n: f64) -> u32 {
    (n + 6755399441055744.0).to_bits() as u32
}

/// Argument `i` as 32 bits; anything that is not a number (or a string
/// that reads as one) is an error.
fn barg(vm: &mut Vm, i: usize) -> R<u32> {
    Ok(to_bits32(vm.check_num(i)?))
}

fn ret(vm: &mut Vm, b: u32) -> R<usize> {
    vm.push(Value::Num(b as i32 as f64));
    Ok(1)
}

fn bit_tobit(vm: &mut Vm) -> R<usize> {
    let b = barg(vm, 1)?;
    ret(vm, b)
}

fn bit_bnot(vm: &mut Vm) -> R<usize> {
    let b = barg(vm, 1)?;
    ret(vm, !b)
}

/// The first argument is checked first, the rest from the last one down.
fn fold(vm: &mut Vm, op: fn(u32, u32) -> u32) -> R<usize> {
    let mut b = barg(vm, 1)?;
    let mut i = vm.nargs();
    while i > 1 {
        b = op(b, barg(vm, i)?);
        i -= 1;
    }
    ret(vm, b)
}

fn bit_band(vm: &mut Vm) -> R<usize> {
    fold(vm, |a, b| a & b)
}

fn bit_bor(vm: &mut Vm) -> R<usize> {
    fold(vm, |a, b| a | b)
}

fn bit_bxor(vm: &mut Vm) -> R<usize> {
    fold(vm, |a, b| a ^ b)
}

/// A shift: the count is converted like any argument and only its low
/// five bits matter.
fn shift(vm: &mut Vm, op: fn(u32, u32) -> u32) -> R<usize> {
    let b = barg(vm, 1)?;
    let n = barg(vm, 2)? & 31;
    ret(vm, op(b, n))
}

fn bit_lshift(vm: &mut Vm) -> R<usize> {
    shift(vm, |b, n| b << n)
}

fn bit_rshift(vm: &mut Vm) -> R<usize> {
    shift(vm, |b, n| b >> n)
}

fn bit_arshift(vm: &mut Vm) -> R<usize> {
    shift(vm, |b, n| ((b as i32) >> n) as u32)
}

fn bit_rol(vm: &mut Vm) -> R<usize> {
    shift(vm, |b, n| b.rotate_left(n))
}

fn bit_ror(vm: &mut Vm) -> R<usize> {
    shift(vm, |b, n| b.rotate_right(n))
}

fn bit_bswap(vm: &mut Vm) -> R<usize> {
    let b = barg(vm, 1)?;
    ret(vm, b.swap_bytes())
}

/// `tohex(x [, n])`: the last `|n|` hex digits of `x` (8 by default and at
/// most), in upper case when `n` is negative. An explicit nil is not "no
/// argument".
fn bit_tohex(vm: &mut Vm) -> R<usize> {
    let mut b = barg(vm, 1)?;
    let mut n: i32 = if vm.has_arg(2) { barg(vm, 2)? as i32 } else { 8 };
    let mut digits: &[u8; 16] = b"0123456789abcdef";
    if n < 0 {
        // The most negative count has no positive counterpart; it gives
        // all eight digits like any other large one.
        n = n.checked_neg().unwrap_or(8);
        digits = b"0123456789ABCDEF";
    }
    if n > 8 {
        n = 8;
    }
    let mut buf = [0u8; 8];
    let mut i = n as usize;
    while i > 0 {
        i -= 1;
        buf[i] = digits[(b & 15) as usize];
        b >>= 4;
    }
    vm.push_str(&buf[..n as usize]);
    Ok(1)
}
