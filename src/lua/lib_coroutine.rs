//! The `coroutine` library.
//!
//! Each coroutine owns a stack and a call chain (`Exec`). The running one's
//! lives in `Lua::cur`; `resume` swaps the caller's out and the
//! coroutine's in, and runs the interpreter loop on it. `yield` is a
//! built-in that returns `Ctl::Yield`, which unwinds the Rust stack back to
//! that `resume` and leaves the coroutine's frames as they are, to be
//! picked up again. As in the reference, a coroutine cannot yield across a
//! call made from a built-in (`pcall`, a metamethod, an iterator).

use super::lib_base::{install, make_lib, upvalue};
use super::state::{Closure, CoStatus, Exec, Lua};
use super::value::{ThreadId, Value};
use super::vm::{Ctl, NativeFn, Vm, MAXCCALLS, R};

pub(crate) fn open(l: &mut Lua) {
    let funcs: &[(&str, NativeFn)] = &[
        ("create", co_create),
        ("resume", co_resume),
        ("running", co_running),
        ("status", co_status),
        ("wrap", co_wrap),
        ("yield", co_yield),
    ];
    let t = make_lib(l, funcs, &["resume", "yield", "status", "wrap", "create", "running"]);
    install(l, "coroutine", t);
}

fn status_name(vm: &Vm, co: ThreadId) -> &'static str {
    if co.0 == vm.l.cur_thread {
        return "running";
    }
    match vm.l.threads[co.0 as usize].status {
        CoStatus::Suspended => "suspended",
        CoStatus::Running => "running",
        CoStatus::Normal => "normal",
        CoStatus::Dead => "dead",
    }
}

fn check_thread(vm: &mut Vm, i: usize) -> R<ThreadId> {
    match vm.arg(i) {
        Value::Thread(t) => Ok(t),
        _ => Err(vm.arg_error(i, "coroutine expected")),
    }
}

fn new_coroutine(vm: &mut Vm) -> R<ThreadId> {
    let f = vm.arg(1);
    let is_lua = match f {
        Value::Func(id) => matches!(vm.l.funcs[id.0 as usize].c, Closure::Lua { .. }),
        _ => false,
    };
    if !is_lua {
        return Err(vm.arg_error(1, "Lua function expected"));
    }
    let co = vm.l.alloc_thread();
    let st = &mut vm.l.threads[co.0 as usize].st;
    st.stack[1] = f;
    st.top = 2;
    Ok(co)
}

/// Runs coroutine `co` until it yields, returns or fails. `Ok(Ok(values))`
/// carries what it yielded or returned, `Ok(Err(e))` its error.
fn resume(vm: &mut Vm, co: ThreadId, args: &[Value]) -> R<Result<Vec<Value>, Value>> {
    let name = status_name(vm, co);
    if name != "suspended" {
        let m = format!("cannot resume {} coroutine", name);
        return Ok(Err(Value::Str(vm.l.intern(m.as_bytes()))));
    }
    if vm.l.rust_depth >= MAXCCALLS {
        return Ok(Err(Value::Str(vm.l.intern(b"C stack overflow"))));
    }
    let prev = vm.l.cur_thread as usize;
    let c = co.0 as usize;
    // The caller's stack goes to its thread object, the coroutine's
    // becomes the running one.
    let incoming = std::mem::replace(&mut vm.l.threads[c].st, Exec::empty());
    let outgoing = std::mem::replace(&mut vm.l.cur, incoming);
    vm.l.threads[prev].st = outgoing;
    vm.l.threads[prev].status = CoStatus::Normal;
    vm.l.threads[c].status = CoStatus::Running;
    vm.l.cur_thread = co.0;
    vm.l.rust_depth += 1;
    vm.l.cur.n_ccalls = 1;
    vm.l.cur.base_ccalls = 1;

    vm.ensure_stack(args.len() + 1);
    let first = vm.l.cur.top;
    for a in args {
        vm.push(*a);
    }
    let r = if vm.l.cur.ci.len() == 1 {
        // First run: call the body.
        match vm.precall(first - 1, -1) {
            Ok(true) => vm.execute(1),
            Ok(false) => Ok(()),
            Err(e) => Err(e),
        }
    } else {
        // Finish the `yield` call that suspended it: the arguments of
        // this resume are its results.
        if vm.poscall(first) {
            let n = vm.l.cur.ci.len() - 1;
            vm.l.cur.top = vm.l.cur.ci[n].top as usize;
        }
        vm.execute(1)
    };
    let mut abort = None;
    let (out, status) = match r {
        Ok(()) => (Ok(vm.l.cur.stack[1..vm.l.cur.top].to_vec()), CoStatus::Dead),
        Err(Ctl::Yield) => {
            let base = vm.base();
            (Ok(vm.l.cur.stack[base..vm.l.cur.top].to_vec()), CoStatus::Suspended)
        }
        Err(Ctl::Error(v)) => (Err(v), CoStatus::Dead),
        Err(Ctl::Abort(v)) => {
            abort = Some(v);
            (Err(v), CoStatus::Dead)
        }
    };
    if status == CoStatus::Dead {
        vm.l.close_upvals(0);
    }
    vm.l.cur.n_ccalls = 0;
    vm.l.cur.base_ccalls = 0;
    vm.l.rust_depth -= 1;
    let back = std::mem::replace(&mut vm.l.threads[prev].st, Exec::empty());
    let done = std::mem::replace(&mut vm.l.cur, back);
    vm.l.threads[c].st = if status == CoStatus::Dead { Exec::empty() } else { done };
    vm.l.threads[c].status = status;
    vm.l.threads[prev].status = CoStatus::Running;
    vm.l.cur_thread = prev as u32;
    match abort {
        Some(v) => Err(Ctl::Abort(v)),
        None => Ok(out),
    }
}

fn co_create(vm: &mut Vm) -> R<usize> {
    let co = new_coroutine(vm)?;
    vm.push(Value::Thread(co));
    Ok(1)
}

fn co_resume(vm: &mut Vm) -> R<usize> {
    let co = check_thread(vm, 1)?;
    let base = vm.base();
    let args: Vec<Value> = vm.l.cur.stack[(base + 1).min(vm.l.cur.top)..vm.l.cur.top].to_vec();
    match resume(vm, co, &args)? {
        Ok(vals) => {
            vm.check_cstack(vals.len() + 1, "too many results to resume")?;
            vm.push(Value::Bool(true));
            for v in &vals {
                vm.push(*v);
            }
            Ok(vals.len() + 1)
        }
        Err(e) => {
            vm.push(Value::Bool(false));
            vm.push(e);
            Ok(2)
        }
    }
}

fn co_wrap_call(vm: &mut Vm) -> R<usize> {
    let co = match upvalue(vm, 0) {
        Value::Thread(t) => t,
        _ => return Ok(0),
    };
    let base = vm.base();
    let args: Vec<Value> = vm.l.cur.stack[base..vm.l.cur.top].to_vec();
    match resume(vm, co, &args)? {
        Ok(vals) => {
            vm.check_cstack(vals.len(), "too many results to resume")?;
            for v in &vals {
                vm.push(*v);
            }
            Ok(vals.len())
        }
        Err(e) => {
            // A message gains the position of the caller.
            if let Value::Str(s) = e {
                let mut m = vm.where_(1);
                m.extend_from_slice(vm.l.s(s));
                let v = Value::Str(vm.l.intern(&m));
                return Err(vm.throw(v));
            }
            if let Value::Num(_) = e {
                if let Some(s) = vm.tostr(e) {
                    let mut m = vm.where_(1);
                    m.extend_from_slice(vm.l.s(s));
                    let v = Value::Str(vm.l.intern(&m));
                    return Err(vm.throw(v));
                }
            }
            Err(vm.throw(e))
        }
    }
}

fn co_wrap(vm: &mut Vm) -> R<usize> {
    let co = new_coroutine(vm)?;
    let f = vm.l.native_with(co_wrap_call, vec![Value::Thread(co)]);
    vm.push(f);
    Ok(1)
}

fn co_yield(vm: &mut Vm) -> R<usize> {
    if vm.l.cur.n_ccalls > vm.l.cur.base_ccalls || vm.l.cur_thread == 0 {
        return Err(vm.rt_error(b"attempt to yield across metamethod/C-call boundary"));
    }
    Err(Ctl::Yield)
}

fn co_status(vm: &mut Vm) -> R<usize> {
    let co = check_thread(vm, 1)?;
    let name = status_name(vm, co);
    vm.push_str(name.as_bytes());
    Ok(1)
}

fn co_running(vm: &mut Vm) -> R<usize> {
    if vm.l.cur_thread == 0 {
        vm.push(Value::Nil);
    } else {
        let t = Value::Thread(ThreadId(vm.l.cur_thread));
        vm.push(t);
    }
    Ok(1)
}
