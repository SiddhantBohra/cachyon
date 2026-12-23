//! The `os` library: the sandbox keeps only `clock`.

use super::lib_base::{install, make_lib};
use super::state::Lua;
use super::value::Value;
use super::vm::{NativeFn, Vm, R};

pub(crate) fn open(l: &mut Lua) {
    let funcs: &[(&str, NativeFn)] = &[("clock", os_clock)];
    let t = make_lib(l, funcs, &["clock"]);
    install(l, "os", t);
}

/// Seconds since the interpreter was made. The reference reports processor
/// time; either way a script can only take differences.
fn os_clock(vm: &mut Vm) -> R<usize> {
    let t = vm.l.started.elapsed().as_secs_f64();
    vm.push(Value::Num(t));
    Ok(1)
}
