//! The base library and the layout of the sandbox's global table.

use super::number;
use super::state::{Closure, Lua};
use super::table::Table;
use super::value::{TableId, Value};
use super::vm::{Ctl, NativeFn, Vm, MAXCCALLS, R};

/// Builds a read-only library table: `funcs` are its functions, `order` is
/// the order the reference's `pairs` walks all of its keys in.
pub(crate) fn make_lib(l: &mut Lua, funcs: &[(&str, NativeFn)], order: &[&str]) -> TableId {
    let t = l.alloc_table(Table::with_sizes(0, order.len().max(funcs.len())));
    for (name, f) in funcs {
        let v = l.native(*f);
        l.raw_set_str(t, name, v);
    }
    l.set_iteration_order(t, order);
    t
}

/// Marks a finished library table read-only and installs it as a global.
pub(crate) fn install(l: &mut Lua, name: &str, t: TableId) {
    l.set_readonly(t, true);
    l.set_global(name, Value::Table(t));
}

const GLOBAL_ORDER: &[&str] = &[
    "string", "xpcall", "__redis__err__handler", "tostring", "_VERSION", "os", "unpack", "setmetatable", "next", "assert",
    "tonumber", "rawequal", "collectgarbage", "struct", "getmetatable", "ARGV", "_G", "cjson", "math", "pcall", "KEYS",
    "redis", "type", "bit", "cmsgpack", "select", "rawset", "rawget", "loadstring", "gcinfo", "coroutine", "table", "pairs",
    "ipairs", "error", "load",
];

pub(crate) fn open(l: &mut Lua) {
    let g = l.globals;
    let funcs: &[(&str, NativeFn)] = &[
        ("assert", base_assert),
        ("collectgarbage", base_collectgarbage),
        ("error", base_error),
        ("gcinfo", base_gcinfo),
        ("getmetatable", base_getmetatable),
        ("load", base_load),
        ("loadstring", base_loadstring),
        ("next", base_next),
        ("pcall", base_pcall),
        ("rawequal", base_rawequal),
        ("rawget", base_rawget),
        ("rawset", base_rawset),
        ("select", base_select),
        ("setmetatable", base_setmetatable),
        ("tonumber", base_tonumber),
        ("tostring", base_tostring),
        ("type", base_type),
        ("unpack", base_unpack),
        ("xpcall", base_xpcall),
        ("__redis__err__handler", base_err_handler),
    ];
    for (name, f) in funcs {
        let v = l.native(*f);
        l.raw_set_str(g, name, v);
    }
    // `pairs` and `ipairs` carry their iterator as an upvalue.
    let next = l.native(base_next);
    let pairs = l.native_with(base_pairs, vec![next]);
    l.raw_set_str(g, "pairs", pairs);
    let aux = l.native(ipairs_aux);
    let ipairs = l.native_with(base_ipairs, vec![aux]);
    l.raw_set_str(g, "ipairs", ipairs);
    let version = l.new_string(b"Lua 5.1");
    l.raw_set_str(g, "_VERSION", version);
    l.raw_set_str(g, "_G", Value::Table(g));
    for name in ["KEYS", "ARGV"] {
        let t = l.new_table(0, 0);
        l.raw_set_str(g, name, Value::Table(t));
    }

    super::lib_string::open(l);
    super::lib_table::open(l);
    super::lib_math::open(l);
    super::lib_os::open(l);
    super::lib_coroutine::open(l);
    super::lib_bit::open(l);
    super::lib_struct::open(l);
    super::lib_cjson::open(l);
    super::lib_cmsgpack::open(l);

    // Reading a global that does not exist is an error, and so is any
    // store into the global table.
    guard(l, g);
    l.set_iteration_order(g, GLOBAL_ORDER);
}

/// Makes `t` a table of globals as scripts know them: reading a field it
/// does not have is an error that names the field as a global variable,
/// and nothing can be stored into it.
pub(crate) fn guard(l: &mut Lua, t: TableId) {
    let mt = l.new_table(0, 1);
    let index = l.native(global_index);
    l.raw_set_str(mt, "__index", index);
    l.set_readonly(mt, true);
    l.set_metatable(t, Some(mt));
    l.set_readonly(t, true);
}

fn global_index(vm: &mut Vm) -> R<usize> {
    let key = vm.arg(2);
    let name = vm.tostring_basic(key);
    let mut msg = b"Script attempted to access nonexistent global variable '".to_vec();
    msg.extend_from_slice(vm.l.s(name));
    msg.push(b'\'');
    Err(vm.lib_error(&msg))
}

fn base_assert(vm: &mut Vm) -> R<usize> {
    let v = vm.check_any(1)?;
    if !v.truthy() {
        let msg = match vm.opt_str(2)? {
            Some(s) => vm.l.s(s).to_vec(),
            None => b"assertion failed!".to_vec(),
        };
        return Err(vm.lib_error(&msg));
    }
    Ok(vm.nargs())
}

fn base_collectgarbage(vm: &mut Vm) -> R<usize> {
    const OPTS: [&str; 7] = ["stop", "restart", "collect", "count", "step", "setpause", "setstepmul"];
    let o = match vm.opt_str(1)? {
        None => 2,
        Some(s) => {
            let name = vm.l.s(s).to_vec();
            match OPTS.iter().position(|o| o.as_bytes() == &name[..]) {
                Some(i) => i,
                None => {
                    let mut m = b"invalid option '".to_vec();
                    m.extend_from_slice(&name);
                    m.push(b'\'');
                    return Err(vm.arg_error_b(1, &m));
                }
            }
        }
    };
    vm.opt_int(2, 0)?;
    match o {
        2 => {
            // Every value this function could lose is on the stack.
            vm.l.collect_garbage();
            vm.push(Value::Num(0.0));
        }
        3 => {
            let kb = vm.l.mem as f64 / 1024.0;
            vm.push(Value::Num(kb));
        }
        4 => {
            vm.l.collect_garbage();
            vm.push(Value::Bool(true));
        }
        5 | 6 => vm.push(Value::Num(200.0)),
        _ => vm.push(Value::Num(0.0)),
    }
    Ok(1)
}

fn base_gcinfo(vm: &mut Vm) -> R<usize> {
    let kb = (vm.l.mem / 1024) as f64;
    vm.push(Value::Num(kb));
    Ok(1)
}

fn base_error(vm: &mut Vm) -> R<usize> {
    // The level is a C `int`: a number too large for one wraps around.
    let level = vm.opt_int(2, 1)? as i32;
    let v = vm.arg(1);
    let v = match v {
        Value::Str(_) | Value::Num(_) if level > 0 => {
            let s = vm.tostr(v).expect("a string or a number");
            let mut msg = vm.where_(level as usize);
            msg.extend_from_slice(vm.l.s(s));
            Value::Str(vm.l.intern_vec(msg))
        }
        other => other,
    };
    Err(vm.throw(v))
}

fn base_getmetatable(vm: &mut Vm) -> R<usize> {
    let v = vm.check_any(1)?;
    match vm.l.metatable_of(v) {
        None => vm.push(Value::Nil),
        Some(mt) => {
            let protected = vm.l.t(mt).get_str(vm.l.names.metatable);
            if protected.is_nil() {
                vm.push(Value::Table(mt));
            } else {
                vm.push(protected);
            }
        }
    }
    Ok(1)
}

fn base_setmetatable(vm: &mut Vm) -> R<usize> {
    let mt = vm.arg(2);
    let t = vm.check_table(1)?;
    let mt = match mt {
        Value::Nil => None,
        Value::Table(m) => Some(m),
        _ => return Err(vm.arg_error(2, "nil or table expected")),
    };
    if let Some(old) = vm.l.t(t).meta {
        if !vm.l.t(old).get_str(vm.l.names.metatable).is_nil() {
            return Err(vm.lib_err("cannot change a protected metatable"));
        }
    }
    if vm.l.t(t).readonly {
        return Err(vm.rt_error(b"Attempt to modify a readonly table"));
    }
    vm.l.tm(t).meta = mt;
    vm.push(Value::Table(t));
    Ok(1)
}

/// Compiles a chunk for `load`/`loadstring` and pushes the function, or
/// nil and the message.
fn load_aux(vm: &mut Vm, code: &[u8], name: &[u8]) -> R<usize> {
    let depth = vm.l.cur.n_ccalls;
    match vm.l.load_at(code, name, depth) {
        Ok(f) => {
            vm.push(f);
            Ok(1)
        }
        Err(msg) => {
            vm.push(Value::Nil);
            vm.push_str(&msg);
            Ok(2)
        }
    }
}

fn base_loadstring(vm: &mut Vm) -> R<usize> {
    let s = vm.check_str(1)?;
    let code = vm.l.strs.bytes_of(s).clone();
    let name = match vm.opt_str(2)? {
        Some(n) => vm.l.strs.bytes_of(n).clone(),
        None => code.clone(),
    };
    load_aux(vm, &code, &name)
}

fn base_load(vm: &mut Vm) -> R<usize> {
    let f = vm.arg(1);
    if !matches!(f, Value::Func(_)) {
        return Err(vm.type_error_arg(1, "function"));
    }
    let name = match vm.opt_str(2)? {
        Some(n) => vm.l.s(n).to_vec(),
        None => b"=(load)".to_vec(),
    };
    let mut code: Vec<u8> = Vec::new();
    loop {
        let piece = vm.call1(f, &[])?;
        match piece {
            Value::Nil => break,
            Value::Str(_) | Value::Num(_) => {
                let s = vm.tostr(piece).expect("a string or a number");
                if vm.l.strs.len(s) == 0 {
                    break;
                }
                code.extend_from_slice(vm.l.s(s));
            }
            _ => return Err(vm.lib_err("reader function must return a string")),
        }
    }
    load_aux(vm, &code, &name)
}

fn base_next(vm: &mut Vm) -> R<usize> {
    let t = vm.check_table(1)?;
    let key = vm.arg(2);
    match vm.l.t(t).next(key) {
        Ok(Some((k, v))) => {
            vm.push(k);
            vm.push(v);
            Ok(2)
        }
        Ok(None) => {
            vm.push(Value::Nil);
            Ok(1)
        }
        Err(()) => Err(vm.rt_error(b"invalid key to 'next'")),
    }
}

/// The values a built-in closure was created with.
pub(crate) fn upvalue(vm: &Vm, i: usize) -> Value {
    let ci = &vm.l.cur.ci[vm.l.cur.ci.len() - 1];
    match vm.l.cur.stack[ci.func as usize] {
        Value::Func(f) => match &vm.l.funcs[f.0 as usize].c {
            Closure::Native { upvals, .. } => upvals.get(i).copied().unwrap_or(Value::Nil),
            _ => Value::Nil,
        },
        _ => Value::Nil,
    }
}

fn base_pairs(vm: &mut Vm) -> R<usize> {
    let t = vm.check_table(1)?;
    let next = upvalue(vm, 0);
    vm.push(next);
    vm.push(Value::Table(t));
    vm.push(Value::Nil);
    Ok(3)
}

fn base_ipairs(vm: &mut Vm) -> R<usize> {
    let t = vm.check_table(1)?;
    let aux = upvalue(vm, 0);
    vm.push(aux);
    vm.push(Value::Table(t));
    vm.push(Value::Num(0.0));
    Ok(3)
}

fn ipairs_aux(vm: &mut Vm) -> R<usize> {
    let i = vm.check_i32(2)?;
    let t = vm.check_table(1)?;
    let i = i.wrapping_add(1);
    let v = vm.l.t(t).get_int(i);
    if v.is_nil() {
        return Ok(0);
    }
    vm.push(Value::Num(i as f64));
    vm.push(v);
    Ok(2)
}

fn base_pcall(vm: &mut Vm) -> R<usize> {
    if vm.nargs() == 0 {
        // The reference's `pcall` does not ask for an argument; without
        // one it ends up calling a boolean, and says so.
        vm.push(Value::Bool(false));
        vm.push_str(b"attempt to call a boolean value");
        return Ok(2);
    }
    let base = vm.base();
    match vm.pcall(base, -1) {
        Ok(()) => {
            vm.ensure_stack(1);
            let top = vm.l.cur.top;
            vm.l.cur.stack.copy_within(base..top, base + 1);
            vm.l.cur.stack[base] = Value::Bool(true);
            vm.l.cur.top = top + 1;
            Ok(vm.l.cur.top - base)
        }
        Err(Ctl::Error(v)) => {
            vm.push(Value::Bool(false));
            vm.push(v);
            // The reference's own addition: an error table gives way to its
            // `err` field when that is a string or a number, which is how a
            // failed `redis.call` reads as a message here. Any other field
            // value is left behind as a third result.
            if let Value::Table(_) = v {
                let key = Value::Str(vm.l.names.err);
                let field = vm.gettable(v, key, None)?;
                if let Value::Str(_) | Value::Num(_) = field {
                    vm.pop();
                    vm.push(field);
                } else {
                    vm.push(field);
                    return Ok(3);
                }
            }
            Ok(2)
        }
        Err(e) => Err(e),
    }
}

fn base_xpcall(vm: &mut Vm) -> R<usize> {
    if !vm.has_arg(2) {
        return Err(vm.arg_error(2, "value expected"));
    }
    vm.settop(2);
    let base = vm.base();
    let handler = vm.arg(2);
    // The handler sits under the function being called.
    let f = vm.arg(1);
    vm.l.cur.stack[base] = handler;
    vm.l.cur.stack[base + 1] = f;
    match vm.pcall(base + 1, -1) {
        Ok(()) => {
            vm.l.cur.stack[base] = Value::Bool(true);
            Ok(vm.l.cur.top - base)
        }
        Err(Ctl::Error(v)) => {
            // The reference runs the handler where the error was raised,
            // on top of the frames that failed; here it runs once they have
            // been unwound. What a script can tell of the difference is how
            // deep in nested calls the handler finds itself, so it is run
            // at the depth of the raise. A handler that fails is, like
            // there, called again with its own error, one level deeper each
            // time, until the nesting limit and its slack are used up.
            let entry = vm.l.cur.n_ccalls;
            let slack = MAXCCALLS + (MAXCCALLS >> 3);
            let mut err = v;
            let mut depth = vm.l.err_ccalls.max(entry);
            let r = loop {
                if !matches!(handler, Value::Func(_)) || depth + 1 >= slack {
                    break Value::Str(vm.l.intern(b"error in error handling"));
                }
                let func = vm.l.cur.top;
                vm.push(handler);
                vm.push(err);
                vm.l.cur.n_ccalls = depth;
                let r = vm.pcall(func, 1);
                vm.l.cur.n_ccalls = entry;
                match r {
                    Ok(()) => break vm.pop(),
                    Err(Ctl::Error(e)) => {
                        err = e;
                        depth = vm.l.err_ccalls.max(depth + 1);
                    }
                    Err(e) => return Err(e),
                }
            };
            vm.l.cur.stack[base] = Value::Bool(false);
            vm.l.cur.top = base + 1;
            vm.push(r);
            Ok(2)
        }
        Err(e) => Err(e),
    }
}

fn base_rawequal(vm: &mut Vm) -> R<usize> {
    let a = vm.check_any(1)?;
    let b = vm.check_any(2)?;
    vm.push(Value::Bool(a == b));
    Ok(1)
}

fn base_rawget(vm: &mut Vm) -> R<usize> {
    let t = vm.check_table(1)?;
    let k = vm.check_any(2)?;
    let v = vm.l.t(t).get(k);
    vm.push(v);
    Ok(1)
}

fn base_rawset(vm: &mut Vm) -> R<usize> {
    let t = vm.check_table(1)?;
    let k = vm.check_any(2)?;
    let v = vm.check_any(3)?;
    vm.rawset(t, k, v)?;
    vm.push(Value::Table(t));
    Ok(1)
}

fn base_select(vm: &mut Vm) -> R<usize> {
    let n = vm.nargs() as i64;
    if let Value::Str(s) = vm.arg(1) {
        if vm.l.s(s).first() == Some(&b'#') {
            vm.push(Value::Num((n - 1) as f64));
            return Ok(1);
        }
    }
    let mut i = vm.check_i32(1)? as i64;
    if i < 0 {
        i += n;
    } else if i > n {
        i = n;
    }
    if i < 1 {
        return Err(vm.arg_error(1, "index out of range"));
    }
    Ok((n - i) as usize)
}

fn base_tonumber(vm: &mut Vm) -> R<usize> {
    let base = vm.opt_int(2, 10)? as i32;
    if base == 10 {
        let v = vm.check_any(1)?;
        match vm.tonumber(v) {
            Some(n) => vm.push(Value::Num(n)),
            None => vm.push(Value::Nil),
        }
    } else {
        let s = vm.check_str(1)?;
        if !(2..=36).contains(&base) {
            return Err(vm.arg_error(2, "base out of range"));
        }
        match number::str2ul(vm.l.s(s), base as u32) {
            Some(n) => vm.push(Value::Num(n)),
            None => vm.push(Value::Nil),
        }
    }
    Ok(1)
}

/// `tostring(v)`, with `__tostring`.
pub(crate) fn tostring_meta(vm: &mut Vm, v: Value) -> R<Value> {
    if let Some(mt) = vm.l.metatable_of(v) {
        let h = vm.l.t(mt).get_str(vm.l.names.tostring);
        if !h.is_nil() {
            return vm.call1(h, &[v]);
        }
    }
    Ok(Value::Str(vm.tostring_basic(v)))
}

fn base_tostring(vm: &mut Vm) -> R<usize> {
    let v = vm.check_any(1)?;
    let s = tostring_meta(vm, v)?;
    vm.push(s);
    Ok(1)
}

fn base_type(vm: &mut Vm) -> R<usize> {
    let v = vm.check_any(1)?;
    let idx = match v {
        Value::Nil => 0,
        Value::Bool(_) => 1,
        Value::Num(_) => 2,
        Value::Str(_) => 3,
        Value::Table(_) => 4,
        Value::Func(_) => 5,
        Value::Thread(_) => 6,
        Value::LightUd(_) => 7,
    };
    let name = vm.l.names.type_names[idx];
    vm.push(Value::Str(name));
    Ok(1)
}

fn base_unpack(vm: &mut Vm) -> R<usize> {
    let t = vm.check_table(1)?;
    let i = vm.opt_int(2, 1)? as i32;
    let e = if vm.arg(3).is_nil() { vm.l.t(t).len() } else { vm.check_i32(3)? };
    if i > e {
        return Ok(0);
    }
    let n = e as i64 - i as i64 + 1;
    if n <= 0 || n >= i32::MAX as i64 || vm.nargs() + n as usize > super::vm::MAXCSTACK {
        return Err(vm.lib_err("too many results to unpack"));
    }
    vm.ensure_stack(n as usize);
    for k in i..=e {
        let v = vm.l.t(t).get_int(k);
        vm.push(v);
    }
    Ok(n as usize)
}

/// Redis's error handler: turns an error value into the table its replies
/// are made from.
fn base_err_handler(vm: &mut Vm) -> R<usize> {
    let v = vm.arg(1);
    if let Value::Table(_) = v {
        vm.push(v);
        return Ok(1);
    }
    let t = vm.l.new_table(0, 3);
    let msg = match v {
        Value::Str(_) | Value::Num(_) => {
            let s = vm.tostr(v).expect("a string or a number");
            let b = vm.l.s(s);
            if b.first() == Some(&b'-') {
                b[1..].to_vec()
            } else {
                let mut m = b"ERR ".to_vec();
                m.extend_from_slice(b);
                m
            }
        }
        _ => b"ERR unknown error".to_vec(),
    };
    let msg = vm.l.new_string(&msg);
    vm.l.raw_set_str(t, "err", msg);
    // Where: the caller of this handler.
    let n = vm.l.cur.ci.len();
    if n >= 2 && vm.l.cur.ci[n - 2].is_lua {
        let w = vm.where_(1);
        if let Value::Func(f) = vm.l.cur.stack[vm.l.cur.ci[n - 2].func as usize] {
            if let Closure::Lua { proto, .. } = &vm.l.funcs[f.0 as usize].c {
                let src = Value::Str(proto.source);
                vm.l.raw_set_str(t, "source", src);
            }
        }
        // `where_` gives "chunk:LINE: "; the line is its last number.
        let line = w
            .rsplit(|&c| c == b':')
            .nth(1)
            .and_then(|d| std::str::from_utf8(d).ok())
            .and_then(|d| d.parse::<f64>().ok())
            .unwrap_or(-1.0);
        vm.l.raw_set_str(t, "line", Value::Num(line));
    }
    vm.push(Value::Table(t));
    Ok(1)
}
