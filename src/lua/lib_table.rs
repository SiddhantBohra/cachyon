//! The `table` library.

use super::lib_base::{install, make_lib};
use super::state::Lua;
use super::value::{TableId, Value};
use super::vm::{NativeFn, Vm, R};

const ORDER: &[&str] = &["setn", "insert", "getn", "foreachi", "maxn", "foreach", "concat", "sort", "remove"];

pub(crate) fn open(l: &mut Lua) {
    let funcs: &[(&str, NativeFn)] = &[
        ("concat", tconcat),
        ("foreach", foreach),
        ("foreachi", foreachi),
        ("getn", getn),
        ("maxn", maxn),
        ("insert", tinsert),
        ("remove", tremove),
        ("setn", setn),
        ("sort", sort),
    ];
    let t = make_lib(l, funcs, ORDER);
    install(l, "table", t);
}

fn foreachi(vm: &mut Vm) -> R<usize> {
    let t = vm.check_table(1)?;
    let n = vm.l.t(t).len();
    let f = vm.arg(2);
    if !matches!(f, Value::Func(_)) {
        return Err(vm.type_error_arg(2, "function"));
    }
    for i in 1..=n {
        let v = vm.l.t(t).get_int(i);
        let r = vm.call1(f, &[Value::Num(i as f64), v])?;
        if !r.is_nil() {
            vm.push(r);
            return Ok(1);
        }
    }
    Ok(0)
}

fn foreach(vm: &mut Vm) -> R<usize> {
    let t = vm.check_table(1)?;
    let f = vm.arg(2);
    if !matches!(f, Value::Func(_)) {
        return Err(vm.type_error_arg(2, "function"));
    }
    // The key stays on the stack between calls, as in the reference.
    vm.push(Value::Nil);
    let keyslot = vm.l.cur.top - 1;
    loop {
        let key = vm.l.cur.stack[keyslot];
        let (k, v) = match vm.l.t(t).next(key) {
            Ok(Some(kv)) => kv,
            Ok(None) => return Ok(0),
            Err(()) => return Err(vm.rt_error(b"invalid key to 'next'")),
        };
        vm.l.cur.stack[keyslot] = k;
        let r = vm.call1(f, &[k, v])?;
        if !r.is_nil() {
            vm.push(r);
            return Ok(1);
        }
    }
}

fn maxn(vm: &mut Vm) -> R<usize> {
    let t = vm.check_table(1)?;
    let m = vm.l.t(t).maxn();
    vm.push(Value::Num(m));
    Ok(1)
}

fn getn(vm: &mut Vm) -> R<usize> {
    let t = vm.check_table(1)?;
    let n = vm.l.t(t).len();
    vm.push(Value::Num(n as f64));
    Ok(1)
}

fn setn(vm: &mut Vm) -> R<usize> {
    vm.check_table(1)?;
    Err(vm.lib_err("'setn' is obsolete"))
}

fn tinsert(vm: &mut Vm) -> R<usize> {
    let t = vm.check_table(1)?;
    let mut e = vm.l.t(t).len().wrapping_add(1);
    let pos;
    match vm.nargs() {
        2 => pos = e,
        3 => {
            pos = vm.check_i32(2)?;
            if pos > e {
                e = pos;
            }
            let mut i = e;
            while i > pos {
                let v = vm.l.t(t).get_int(i - 1);
                vm.rawseti(t, i, v)?;
                i -= 1;
            }
        }
        _ => return Err(vm.lib_err("wrong number of arguments to 'insert'")),
    }
    let v = vm.arg(vm.nargs());
    vm.rawseti(t, pos, v)?;
    Ok(0)
}

fn tremove(vm: &mut Vm) -> R<usize> {
    let t = vm.check_table(1)?;
    let e = vm.l.t(t).len();
    let mut pos = if vm.arg(2).is_nil() { e } else { vm.check_i32(2)? };
    if !(1 <= pos && pos <= e) {
        return Ok(0);
    }
    let removed = vm.l.t(t).get_int(pos);
    while pos < e {
        let v = vm.l.t(t).get_int(pos + 1);
        vm.rawseti(t, pos, v)?;
        pos += 1;
    }
    vm.rawseti(t, e, Value::Nil)?;
    vm.push(removed);
    Ok(1)
}

fn tconcat(vm: &mut Vm) -> R<usize> {
    let sep = match vm.opt_str(2)? {
        Some(s) => vm.l.strs.bytes_of(s).clone(),
        None => bytes::Bytes::new(),
    };
    let t = vm.check_table(1)?;
    let mut i = vm.opt_int(3, 1)? as i32;
    let last = if vm.arg(4).is_nil() { vm.l.t(t).len() } else { vm.check_i32(4)? };
    let mut out: Vec<u8> = Vec::new();
    let add = |vm: &mut Vm, out: &mut Vec<u8>, i: i32| -> R<()> {
        let v = vm.l.t(t).get_int(i);
        match vm.tostr(v) {
            Some(s) => {
                out.extend_from_slice(vm.l.s(s));
                Ok(())
            }
            None => Err(vm.lib_err(&format!("invalid value ({}) at index {} in table for 'concat'", v.type_name(), i))),
        }
    };
    while i < last {
        add(vm, &mut out, i)?;
        out.extend_from_slice(&sep);
        i += 1;
    }
    if i == last {
        add(vm, &mut out, i)?;
    }
    vm.check_alloc(out.len())?;
    vm.push_vec(out);
    Ok(1)
}

// ----- sort: the reference's quicksort, comparison for comparison -----
//
// The order in which elements are compared is visible to a comparison
// function, and decides the result when that function is inconsistent, so
// the algorithm is the reference's: median of three, the pivot parked at
// u-1, recursion into the smaller half. Like the reference, the values
// being compared live on the Lua stack, where the collector sees them.

fn sort_comp(vm: &mut Vm, a: Value, b: Value) -> R<bool> {
    let f = vm.arg(2);
    if !f.is_nil() {
        Ok(vm.call1(f, &[a, b])?.truthy())
    } else {
        vm.lessthan(a, b)
    }
}

/// Stack slot `n` below the top (1 is the top).
fn top(vm: &Vm, n: usize) -> Value {
    vm.l.cur.stack[vm.l.cur.top - n]
}

fn geti(vm: &mut Vm, t: TableId, i: i32) {
    let v = vm.l.t(t).get_int(i);
    vm.push(v);
}

/// Pops two values: the top goes to `t[i]`, the next to `t[j]`.
fn set2(vm: &mut Vm, t: TableId, i: i32, j: i32) -> R<()> {
    let a = vm.pop();
    vm.rawseti(t, i, a)?;
    let b = vm.pop();
    vm.rawseti(t, j, b)
}

fn auxsort(vm: &mut Vm, t: TableId, mut l: i32, mut u: i32) -> R<()> {
    while l < u {
        // Sort a[l], a[(l+u)/2] and a[u].
        geti(vm, t, l);
        geti(vm, t, u);
        if sort_comp(vm, top(vm, 1), top(vm, 2))? {
            set2(vm, t, l, u)?;
        } else {
            vm.l.cur.top -= 2;
        }
        if u - l == 1 {
            break;
        }
        let mut i = (l + u) / 2;
        geti(vm, t, i);
        geti(vm, t, l);
        if sort_comp(vm, top(vm, 2), top(vm, 1))? {
            set2(vm, t, i, l)?;
        } else {
            vm.l.cur.top -= 1;
            geti(vm, t, u);
            if sort_comp(vm, top(vm, 1), top(vm, 2))? {
                set2(vm, t, i, u)?;
            } else {
                vm.l.cur.top -= 2;
            }
        }
        if u - l == 2 {
            break;
        }
        // The pivot goes to a[u-1] and a copy of it stays on the stack.
        geti(vm, t, i);
        let p = top(vm, 1);
        vm.push(p);
        geti(vm, t, u - 1);
        set2(vm, t, i, u - 1)?;
        i = l;
        let mut j = u - 1;
        loop {
            // Invariant: a[l..i] <= P <= a[j..u].
            loop {
                i += 1;
                geti(vm, t, i);
                if !sort_comp(vm, top(vm, 1), top(vm, 2))? {
                    break;
                }
                if i > u {
                    return Err(vm.lib_err("invalid order function for sorting"));
                }
                vm.l.cur.top -= 1;
            }
            loop {
                j -= 1;
                geti(vm, t, j);
                if !sort_comp(vm, top(vm, 3), top(vm, 1))? {
                    break;
                }
                if j < l {
                    return Err(vm.lib_err("invalid order function for sorting"));
                }
                vm.l.cur.top -= 1;
            }
            if j < i {
                vm.l.cur.top -= 3;
                break;
            }
            set2(vm, t, i, j)?;
        }
        geti(vm, t, u - 1);
        geti(vm, t, i);
        set2(vm, t, u - 1, i)?;
        // Recurse into the smaller half, loop on the larger.
        if i - l < u - i {
            j = l;
            i -= 1;
            l = i + 2;
        } else {
            j = i + 1;
            i = u;
            u = j - 2;
        }
        auxsort(vm, t, j, i)?;
    }
    Ok(())
}

fn sort(vm: &mut Vm) -> R<usize> {
    let t = vm.check_table(1)?;
    let n = vm.l.t(t).len();
    vm.check_cstack(40, "")?;
    if !vm.arg(2).is_nil() && !matches!(vm.arg(2), Value::Func(_)) {
        return Err(vm.type_error_arg(2, "function"));
    }
    vm.settop(2);
    auxsort(vm, t, 1, n)?;
    Ok(0)
}
