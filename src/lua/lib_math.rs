//! The `math` library, with the reference's own deterministic `random`.

use super::lib_base::{install, make_lib};
use super::number;
use super::state::Lua;
use super::value::Value;
use super::vm::{NativeFn, Vm, R};

const ORDER: &[&str] = &[
    "log", "max", "acos", "huge", "ldexp", "pi", "cos", "tanh", "pow", "deg", "tan", "cosh", "sinh", "random", "randomseed",
    "frexp", "ceil", "floor", "rad", "abs", "sqrt", "modf", "asin", "min", "mod", "fmod", "log10", "atan2", "exp", "sin",
    "atan",
];

pub(crate) fn open(l: &mut Lua) {
    let funcs: &[(&str, NativeFn)] = &[
        ("abs", |vm| unary(vm, f64::abs)),
        ("acos", |vm| unary(vm, f64::acos)),
        ("asin", |vm| unary(vm, f64::asin)),
        ("atan", |vm| unary(vm, f64::atan)),
        ("atan2", |vm| binary(vm, f64::atan2)),
        ("ceil", |vm| unary(vm, f64::ceil)),
        ("cos", |vm| unary(vm, f64::cos)),
        ("cosh", |vm| unary(vm, f64::cosh)),
        ("deg", |vm| unary(vm, |x| x / (std::f64::consts::PI / 180.0))),
        ("exp", |vm| unary(vm, f64::exp)),
        ("floor", |vm| unary(vm, f64::floor)),
        ("fmod", |vm| binary(vm, |a, b| a % b)),
        ("frexp", math_frexp),
        ("ldexp", math_ldexp),
        ("log", |vm| unary(vm, f64::ln)),
        ("log10", |vm| unary(vm, f64::log10)),
        ("max", |vm| min_max(vm, |d, best| d > best)),
        ("min", |vm| min_max(vm, |d, best| d < best)),
        ("mod", |vm| binary(vm, |a, b| a % b)),
        ("modf", math_modf),
        ("pow", |vm| binary(vm, f64::powf)),
        ("rad", |vm| unary(vm, |x| x * (std::f64::consts::PI / 180.0))),
        ("random", math_random),
        ("randomseed", math_randomseed),
        ("sin", |vm| unary(vm, f64::sin)),
        ("sinh", |vm| unary(vm, f64::sinh)),
        ("sqrt", |vm| unary(vm, f64::sqrt)),
        ("tan", |vm| unary(vm, f64::tan)),
        ("tanh", |vm| unary(vm, f64::tanh)),
    ];
    let t = make_lib(l, funcs, ORDER);
    // `mod` is the old name of `fmod`: one function under two keys.
    let fmod = l.raw_get_str(t, "fmod");
    l.raw_set_str(t, "mod", fmod);
    l.raw_set_str(t, "pi", Value::Num(std::f64::consts::PI));
    l.raw_set_str(t, "huge", Value::Num(f64::INFINITY));
    install(l, "math", t);
}

fn unary(vm: &mut Vm, f: fn(f64) -> f64) -> R<usize> {
    let x = vm.check_num(1)?;
    vm.push(Value::Num(f(x)));
    Ok(1)
}

/// Whether a C call's arguments are evaluated last first. The reference
/// checks both arguments of `fmod`, `pow`, `atan2` and `ldexp` inside the
/// call of the C function, an order C leaves to the compiler: its x86-64
/// build takes the second first, its AArch64 build the first. It shows when
/// both are wrong, in which of them the error names.
const LAST_ARGUMENT_FIRST: bool = cfg!(target_arch = "x86_64");

fn binary(vm: &mut Vm, f: fn(f64, f64) -> f64) -> R<usize> {
    let (x, y) = if LAST_ARGUMENT_FIRST {
        let y = vm.check_num(2)?;
        (vm.check_num(1)?, y)
    } else {
        let x = vm.check_num(1)?;
        (x, vm.check_num(2)?)
    };
    vm.push(Value::Num(f(x, y)));
    Ok(1)
}

fn min_max(vm: &mut Vm, better: fn(f64, f64) -> bool) -> R<usize> {
    let n = vm.nargs();
    let mut best = vm.check_num(1)?;
    for i in 2..=n {
        let d = vm.check_num(i)?;
        if better(d, best) {
            best = d;
        }
    }
    vm.push(Value::Num(best));
    Ok(1)
}

fn math_modf(vm: &mut Vm) -> R<usize> {
    let x = vm.check_num(1)?;
    let ip = if x.is_infinite() { x } else { x.trunc() };
    let fp = if x.is_infinite() { 0.0f64.copysign(x) } else { (x - ip).copysign(x) };
    vm.push(Value::Num(ip));
    vm.push(Value::Num(if x.is_nan() { x } else { fp }));
    Ok(2)
}

fn math_frexp(vm: &mut Vm) -> R<usize> {
    let x = vm.check_num(1)?;
    let (m, e) = number::frexp(x);
    vm.push(Value::Num(m));
    vm.push(Value::Num(e as f64));
    Ok(2)
}

fn math_ldexp(vm: &mut Vm) -> R<usize> {
    let (x, e) = if LAST_ARGUMENT_FIRST {
        let e = vm.check_i32(2)?;
        (vm.check_num(1)?, e)
    } else {
        let x = vm.check_num(1)?;
        (x, vm.check_i32(2)?)
    };
    vm.push(Value::Num(number::ldexp(x, e)));
    Ok(1)
}

/// The reference replaces the C library's generator with its own 48-bit
/// one so that scripts see the same numbers on every platform.
fn math_random(vm: &mut Vm) -> R<usize> {
    const MAX: i32 = i32::MAX;
    let r = (vm.l.rng.next() % MAX) as f64 / MAX as f64;
    match vm.nargs() {
        0 => vm.push(Value::Num(r)),
        1 => {
            let u = vm.check_i32(1)?;
            if 1 > u {
                return Err(vm.arg_error(1, "interval is empty"));
            }
            vm.push(Value::Num((r * u as f64).floor() + 1.0));
        }
        2 => {
            let l = vm.check_i32(1)?;
            let u = vm.check_i32(2)?;
            if l > u {
                return Err(vm.arg_error(2, "interval is empty"));
            }
            let span = u.wrapping_sub(l).wrapping_add(1);
            vm.push(Value::Num((r * span as f64).floor() + l as f64));
        }
        _ => return Err(vm.lib_err("wrong number of arguments")),
    }
    Ok(1)
}

fn math_randomseed(vm: &mut Vm) -> R<usize> {
    let seed = vm.check_i32(1)?;
    vm.l.rng.seed(seed);
    Ok(0)
}
