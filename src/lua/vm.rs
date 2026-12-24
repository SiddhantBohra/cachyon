//! The bytecode loop, calls, metamethods and error reporting.
//!
//! Lua-to-Lua calls do not recurse in Rust: the loop pushes an activation
//! record and carries on, so recursion depth in a script is bounded by the
//! reference's limit of 20000 records ("stack overflow"), not by the Rust
//! stack, and a coroutine can yield by simply returning from the loop. Rust
//! recursion happens only where a built-in calls back into Lua (`pcall`,
//! metamethods, a `table.sort` comparator...), and that depth is counted
//! and capped at the reference's 200 ("C stack overflow").

use std::sync::Arc;

use super::lex::{chunkid, SRC_RUNTIME};
use super::number;
use super::opcode::*;
use super::parse::{Proto, VARARG_NEEDSARG};
use super::state::{CallInfo, Closure, Host, HookAction, Lua, Tm, UpVal, MIN_STACK};
use super::table::{fb2int, Table};
use super::value::{LStr, TableId, Value};

/// A built-in function. Its arguments are `vm.arg(1)..`; it pushes its
/// results and returns how many.
pub(crate) type NativeFn = for<'a, 'b> fn(&'a mut Vm<'b>) -> Result<usize, Ctl>;

/// Why execution is unwinding.
pub(crate) enum Ctl {
    /// A Lua error with its value.
    Error(Value),
    /// A coroutine is yielding; the values are on its stack.
    Yield,
    /// The host stopped the script; nothing catches this.
    Abort(Value),
}

pub(crate) type R<T> = Result<T, Ctl>;

/// The interpreter at work: the state plus the embedder's host.
pub(crate) struct Vm<'a> {
    pub(crate) l: &'a mut Lua,
    pub(crate) host: &'a mut dyn Host,
}

const MAXCALLS: usize = 20000;
pub(crate) const MAXCCALLS: u32 = 200;
const MAXTAGLOOP: usize = 100;
/// Most stack slots a built-in may ask for.
pub(crate) const MAXCSTACK: usize = 8000;

impl<'a> Vm<'a> {
    // ----- stack access for built-ins -----

    #[inline]
    pub(crate) fn base(&self) -> usize {
        self.l.cur.ci[self.l.cur.ci.len() - 1].base as usize
    }

    #[inline]
    pub(crate) fn nargs(&self) -> usize {
        self.l.cur.top - self.base()
    }

    /// Argument `i` (from 1), or nil when there is none.
    #[inline]
    pub(crate) fn arg(&self, i: usize) -> Value {
        let idx = self.base() + i - 1;
        if idx < self.l.cur.top {
            self.l.cur.stack[idx]
        } else {
            Value::Nil
        }
    }

    #[inline]
    pub(crate) fn has_arg(&self, i: usize) -> bool {
        self.base() + i - 1 < self.l.cur.top
    }

    #[inline]
    pub(crate) fn set_arg(&mut self, i: usize, v: Value) {
        let idx = self.base() + i - 1;
        self.l.cur.stack[idx] = v;
    }

    #[inline]
    pub(crate) fn push(&mut self, v: Value) {
        if self.l.cur.top >= self.l.cur.stack.len() {
            let n = (self.l.cur.stack.len() * 2).max(64);
            self.l.cur.stack.resize(n, Value::Nil);
        }
        self.l.cur.stack[self.l.cur.top] = v;
        self.l.cur.top += 1;
    }

    pub(crate) fn push_str(&mut self, s: &[u8]) {
        let v = Value::Str(self.l.intern(s));
        self.push(v);
    }

    pub(crate) fn push_vec(&mut self, s: Vec<u8>) {
        let v = Value::Str(self.l.intern_vec(s));
        self.push(v);
    }

    #[inline]
    pub(crate) fn pop(&mut self) -> Value {
        self.l.cur.top -= 1;
        self.l.cur.stack[self.l.cur.top]
    }

    /// Sets the number of values in the current built-in's frame.
    pub(crate) fn settop(&mut self, n: usize) {
        let newtop = self.base() + n;
        self.ensure_stack_to(newtop);
        for i in self.l.cur.top..newtop {
            self.l.cur.stack[i] = Value::Nil;
        }
        self.l.cur.top = newtop;
    }

    #[inline]
    fn ensure_stack_to(&mut self, need: usize) {
        if need > self.l.cur.stack.len() {
            let n = need.max(self.l.cur.stack.len() * 2);
            self.l.cur.stack.resize(n, Value::Nil);
        }
    }

    /// Makes room for `n` more values above the top.
    #[inline]
    pub(crate) fn ensure_stack(&mut self, n: usize) {
        let need = self.l.cur.top + n;
        self.ensure_stack_to(need);
    }

    // ----- errors -----

    /// Remembers where the error being raised comes from, for the
    /// embedder: the function on top, or its caller when that is a
    /// built-in.
    fn note_err_pos(&mut self) {
        let n = self.l.cur.ci.len();
        let mut i = n - 1;
        if !self.l.cur.ci[i].is_lua && i > 0 {
            i -= 1;
        }
        self.l.err_pos = None;
        if i > 0 && self.l.cur.ci[i].is_lua {
            if let Some(p) = self.proto_of(i) {
                let line = self.current_line_in(&p, i);
                self.l.err_pos = Some((p.source, line));
            }
        } else if i > 0 {
            // A built-in called by a built-in: the reference names it so.
            let c = self.l.intern(b"=[C]");
            self.l.err_pos = Some((c, -1));
        }
    }

    /// Raises `v` as an error.
    pub(crate) fn throw(&mut self, v: Value) -> Ctl {
        self.note_err_pos();
        self.l.err_ccalls = self.l.cur.n_ccalls;
        Ctl::Error(v)
    }

    fn proto_of(&self, ci: usize) -> Option<Arc<Proto>> {
        let c = &self.l.cur.ci[ci];
        if !c.is_lua {
            return None;
        }
        match self.l.cur.stack[c.func as usize] {
            Value::Func(f) => match &self.l.funcs[f.0 as usize].c {
                Closure::Lua { proto, .. } => Some(proto.clone()),
                _ => None,
            },
            _ => None,
        }
    }

    fn current_pc(&self, ci: usize) -> usize {
        (self.l.cur.ci[ci].savedpc as usize).saturating_sub(1)
    }

    fn current_line_in(&self, p: &Proto, ci: usize) -> i32 {
        p.lineinfo.get(self.current_pc(ci)).copied().unwrap_or(0)
    }

    /// `chunk:line: ` for the function `level` calls up (1 is the caller of
    /// the running built-in), or nothing when that is not a Lua function.
    pub(crate) fn where_(&self, level: usize) -> Vec<u8> {
        let mut level = level as i64;
        let mut ci = self.l.cur.ci.len() - 1;
        while level > 0 && ci > 0 {
            level -= 1;
            if self.l.cur.ci[ci].is_lua {
                level -= self.l.cur.ci[ci].tailcalls as i64;
            }
            ci -= 1;
        }
        if level == 0 && ci > 0 {
            if let Some(p) = self.proto_of(ci) {
                let line = self.current_line_in(&p, ci);
                if line > 0 {
                    let mut out = chunkid::<SRC_RUNTIME>(self.l.s(p.source));
                    out.extend_from_slice(format!(":{}: ", line).as_bytes());
                    return out;
                }
            }
        }
        Vec::new()
    }

    /// An error raised by the interpreter itself: prefixed with the
    /// position when a Lua function is running.
    pub(crate) fn rt_error(&mut self, msg: &[u8]) -> Ctl {
        let ci = self.l.cur.ci.len() - 1;
        let mut out = Vec::new();
        if let Some(p) = self.proto_of(ci) {
            out = chunkid::<SRC_RUNTIME>(self.l.s(p.source));
            out.extend_from_slice(format!(":{}: ", self.current_line_in(&p, ci)).as_bytes());
        }
        out.extend_from_slice(msg);
        let v = Value::Str(self.l.intern_vec(out));
        self.throw(v)
    }

    /// An error raised by a built-in: prefixed with its caller's position.
    pub(crate) fn lib_error(&mut self, msg: &[u8]) -> Ctl {
        let mut out = self.where_(1);
        out.extend_from_slice(msg);
        let v = Value::Str(self.l.intern_vec(out));
        self.throw(v)
    }

    pub(crate) fn lib_err(&mut self, msg: &str) -> Ctl {
        self.lib_error(msg.as_bytes())
    }

    /// "bad argument #n to 'f' (msg)".
    pub(crate) fn arg_error(&mut self, narg: usize, extra: &str) -> Ctl {
        self.arg_error_b(narg, extra.as_bytes())
    }

    pub(crate) fn arg_error_b(&mut self, narg: usize, extra: &[u8]) -> Ctl {
        let ci = self.l.cur.ci.len() - 1;
        let mut narg = narg;
        let mut msg: Vec<u8>;
        match self.getfuncname(ci) {
            Some((kind, name)) => {
                if kind == "method" {
                    narg -= 1;
                    if narg == 0 {
                        msg = b"calling '".to_vec();
                        msg.extend_from_slice(&name);
                        msg.extend_from_slice(b"' on bad self (");
                        msg.extend_from_slice(extra);
                        msg.push(b')');
                        return self.lib_error(&msg);
                    }
                }
                msg = format!("bad argument #{} to '", narg).into_bytes();
                msg.extend_from_slice(&name);
            }
            None => {
                msg = format!("bad argument #{} to '?", narg).into_bytes();
            }
        }
        msg.extend_from_slice(b"' (");
        msg.extend_from_slice(extra);
        msg.push(b')');
        self.lib_error(&msg)
    }

    /// "bad argument #n to 'f' (X expected, got Y)".
    pub(crate) fn type_error_arg(&mut self, narg: usize, expected: &str) -> Ctl {
        let got = if self.has_arg(narg) { self.arg(narg).type_name() } else { "no value" };
        self.arg_error(narg, &format!("{} expected, got {}", expected, got))
    }

    // ----- argument checks -----

    pub(crate) fn check_any(&mut self, i: usize) -> R<Value> {
        if !self.has_arg(i) {
            return Err(self.arg_error(i, "value expected"));
        }
        Ok(self.arg(i))
    }

    pub(crate) fn check_num(&mut self, i: usize) -> R<f64> {
        match self.arg(i) {
            Value::Num(n) => Ok(n),
            Value::Str(s) => match number::str2d(self.l.s(s)) {
                Some(n) => Ok(n),
                None => Err(self.type_error_arg(i, "number")),
            },
            _ => Err(self.type_error_arg(i, "number")),
        }
    }

    /// A number argument as a C `lua_Integer` (`luaL_checkinteger`).
    pub(crate) fn check_int(&mut self, i: usize) -> R<i64> {
        Ok(number::to_i64(self.check_num(i)?))
    }

    pub(crate) fn opt_int(&mut self, i: usize, def: i64) -> R<i64> {
        if self.arg(i).is_nil() {
            Ok(def)
        } else {
            self.check_int(i)
        }
    }

    /// A number argument as a C `int` the way `luaL_checkint` makes one:
    /// the `lua_Integer` cut to its low 32 bits, which is not what a cast
    /// of the number to `int` would give.
    pub(crate) fn check_i32(&mut self, i: usize) -> R<i32> {
        Ok(self.check_int(i)? as i32)
    }

    /// A string argument; a number is converted (and replaced in place).
    pub(crate) fn check_str(&mut self, i: usize) -> R<LStr> {
        match self.arg(i) {
            Value::Str(s) => Ok(s),
            Value::Num(n) => {
                let s = self.l.intern(number::fmt_number(n).as_bytes());
                self.set_arg(i, Value::Str(s));
                Ok(s)
            }
            _ => Err(self.type_error_arg(i, "string")),
        }
    }

    pub(crate) fn opt_str(&mut self, i: usize) -> R<Option<LStr>> {
        if self.arg(i).is_nil() {
            Ok(None)
        } else {
            Ok(Some(self.check_str(i)?))
        }
    }

    pub(crate) fn check_table(&mut self, i: usize) -> R<TableId> {
        match self.arg(i) {
            Value::Table(t) => Ok(t),
            _ => Err(self.type_error_arg(i, "table")),
        }
    }

    /// Fails with "stack overflow (msg)" unless `n` more values fit.
    pub(crate) fn check_cstack(&mut self, n: usize, msg: &str) -> R<()> {
        if self.nargs() + n > MAXCSTACK {
            return Err(self.lib_err(&format!("stack overflow ({})", msg)));
        }
        self.ensure_stack(n);
        Ok(())
    }

    // ----- conversions -----

    /// The number a value stands for in arithmetic.
    #[inline]
    pub(crate) fn tonumber(&self, v: Value) -> Option<f64> {
        match v {
            Value::Num(n) => Some(n),
            Value::Str(s) => number::str2d(self.l.s(s)),
            _ => None,
        }
    }

    /// The string a value stands for in concatenation.
    #[inline]
    pub(crate) fn tostr(&mut self, v: Value) -> Option<LStr> {
        match v {
            Value::Str(s) => Some(s),
            Value::Num(n) => Some(self.l.intern(number::fmt_number(n).as_bytes())),
            _ => None,
        }
    }

    /// What `tostring` gives without consulting `__tostring`.
    pub(crate) fn tostring_basic(&mut self, v: Value) -> LStr {
        match v {
            Value::Str(s) => s,
            Value::Num(n) => self.l.intern(number::fmt_number(n).as_bytes()),
            Value::Nil => self.l.intern(b"nil"),
            Value::Bool(true) => self.l.intern(b"true"),
            Value::Bool(false) => self.l.intern(b"false"),
            // The sandbox never shows addresses.
            other => self.l.intern(format!("{}: <opaque>", other.type_name()).as_bytes()),
        }
    }

    // ----- names for error messages -----

    fn local_name(p: &Proto, mut local_number: usize, pc: usize) -> Option<LStr> {
        for lv in &p.locvars {
            if lv.startpc as usize > pc {
                break;
            }
            if pc < lv.endpc as usize {
                local_number -= 1;
                if local_number == 0 {
                    return Some(lv.name);
                }
            }
        }
        None
    }

    /// The instruction that last wrote register `reg` before `lastpc`.
    fn symbexec(p: &Proto, lastpc: usize, reg: usize) -> u32 {
        let mut last = p.code.len() - 1;
        let mut pc = 0usize;
        while pc < lastpc {
            let i = p.code[pc];
            let o = op(i);
            let ra = a(i);
            let sets_a = !matches!(
                o,
                OP_SETGLOBAL | OP_SETUPVAL | OP_SETTABLE | OP_JMP | OP_EQ | OP_LT | OP_LE | OP_RETURN | OP_TFORLOOP | OP_SETLIST | OP_CLOSE
            );
            if sets_a && ra == reg {
                last = pc;
            }
            match o {
                OP_LOADNIL => {
                    if ra <= reg && reg <= b(i) {
                        last = pc;
                    }
                }
                OP_SELF => {
                    if reg == ra + 1 {
                        last = pc;
                    }
                }
                OP_TFORLOOP => {
                    if reg >= ra + 2 {
                        last = pc;
                    }
                }
                OP_FORLOOP | OP_FORPREP | OP_JMP => {
                    let dest = pc as i64 + 1 + sbx(i) as i64;
                    if (pc as i64) < dest && dest <= lastpc as i64 {
                        pc = (pc as i64 + sbx(i) as i64) as usize;
                    }
                }
                OP_CALL | OP_TAILCALL => {
                    if reg >= ra {
                        last = pc;
                    }
                }
                OP_SETLIST => {
                    if c(i) == 0 {
                        pc += 1;
                    }
                }
                OP_CLOSURE => {
                    pc += p.p[bx(i)].nups as usize;
                }
                _ => {}
            }
            pc += 1;
        }
        p.code[last]
    }

    fn kname(&self, p: &Proto, c: usize) -> Vec<u8> {
        if isk(c) {
            if let Some(Value::Str(s)) = p.k.get(c & 0xff) {
                // The reference prints the name as a C string: a NUL in
                // the key ends it.
                let s = self.l.s(*s);
                return s[..s.iter().position(|&c| c == 0).unwrap_or(s.len())].to_vec();
            }
        }
        b"?".to_vec()
    }

    /// What register `reg` of frame `ci` is called in the source, if the
    /// bytecode tells: ("local" | "global" | "field" | "upvalue" |
    /// "method", name).
    fn getobjname(&self, ci: usize, reg: usize) -> Option<(&'static str, Vec<u8>)> {
        let p = self.proto_of(ci)?;
        let pc = self.current_pc(ci);
        if let Some(n) = Self::local_name(&p, reg + 1, pc) {
            return Some(("local", self.l.s(n).to_vec()));
        }
        let i = Self::symbexec(&p, pc, reg);
        match op(i) {
            OP_GETGLOBAL => match p.k[bx(i)] {
                Value::Str(s) => Some(("global", self.l.s(s).to_vec())),
                _ => None,
            },
            OP_MOVE => {
                if b(i) < a(i) {
                    self.getobjname(ci, b(i))
                } else {
                    None
                }
            }
            OP_GETTABLE => Some(("field", self.kname(&p, c(i)))),
            OP_GETUPVAL => {
                let n = p.upvalues.get(b(i)).map(|s| self.l.s(*s).to_vec()).unwrap_or_else(|| b"?".to_vec());
                Some(("upvalue", n))
            }
            OP_SELF => Some(("method", self.kname(&p, c(i)))),
            _ => None,
        }
    }

    /// The name the function running in frame `ci` was called by.
    fn getfuncname(&self, ci: usize) -> Option<(&'static str, Vec<u8>)> {
        if ci == 0 {
            return None;
        }
        let c = &self.l.cur.ci[ci];
        if (c.is_lua && c.tailcalls > 0) || !self.l.cur.ci[ci - 1].is_lua {
            return None;
        }
        let p = self.proto_of(ci - 1)?;
        let i = *p.code.get(self.current_pc(ci - 1))?;
        if matches!(op(i), OP_CALL | OP_TAILCALL | OP_TFORLOOP) {
            self.getobjname(ci - 1, a(i))
        } else {
            None
        }
    }

    /// "attempt to <op> <kind> '<name>' (a <type> value)". `reg` is the
    /// operand's register in the running Lua frame, if it has one.
    pub(crate) fn type_error(&mut self, v: Value, reg: Option<usize>, what: &str) -> Ctl {
        let ci = self.l.cur.ci.len() - 1;
        let t = v.type_name();
        let named = match reg {
            Some(r) if self.l.cur.ci[ci].is_lua => self.getobjname(ci, r),
            _ => None,
        };
        let msg = match named {
            Some((kind, name)) => {
                let mut m = format!("attempt to {} {} '", what, kind).into_bytes();
                m.extend_from_slice(&name);
                m.extend_from_slice(format!("' (a {} value)", t).as_bytes());
                m
            }
            None => format!("attempt to {} a {} value", what, t).into_bytes(),
        };
        self.rt_error(&msg)
    }

    fn order_error(&mut self, l: Value, r: Value) -> Ctl {
        let t1 = l.type_name();
        let t2 = r.type_name();
        let msg = if t1.as_bytes()[2] == t2.as_bytes()[2] {
            format!("attempt to compare two {} values", t1)
        } else {
            format!("attempt to compare {} with {}", t1, t2)
        };
        self.rt_error(msg.as_bytes())
    }

    // ----- calls -----

    /// Prepares the call of the value at stack index `func` with the
    /// arguments above it up to the top. A built-in is run to completion
    /// (`Ok(false)`); for a Lua function the new frame is pushed and the
    /// caller must run it (`Ok(true)`).
    pub(crate) fn precall(&mut self, func: usize, nresults: i32) -> R<bool> {
        let mut fv = self.l.cur.stack[func];
        if !matches!(fv, Value::Func(_)) {
            // Not a function: its `__call` metamethod is called with it as
            // the first argument.
            let tm = self.l.tm_of(fv, Tm::Call);
            if !matches!(tm, Value::Func(_)) {
                let base = self.base();
                let reg = if func >= base { Some(func - base) } else { None };
                return Err(self.type_error(fv, reg, "call"));
            }
            self.ensure_stack(1);
            let top = self.l.cur.top;
            self.l.cur.stack.copy_within(func..top, func + 1);
            self.l.cur.top += 1;
            self.l.cur.stack[func] = tm;
            fv = tm;
        }
        let fid = match fv {
            Value::Func(f) => f,
            _ => unreachable!(),
        };
        if self.l.cur.ci.len() >= MAXCALLS {
            return Err(self.rt_error(b"stack overflow"));
        }
        enum Kind {
            Lua(u8, u8, u8),
            Native(NativeFn),
            Host(u32),
        }
        let kind = match &self.l.funcs[fid.0 as usize].c {
            Closure::Lua { proto, .. } => Kind::Lua(proto.numparams, proto.is_vararg, proto.maxstacksize),
            Closure::Native { f, .. } => Kind::Native(*f),
            Closure::Host { id } => Kind::Host(*id),
            Closure::Free => return Err(self.rt_error(b"attempt to call a dead function")),
        };
        match kind {
            Kind::Lua(numparams, is_vararg, maxstack) => {
                let numparams = numparams as usize;
                let base;
                if is_vararg == 0 {
                    base = func + 1;
                    if self.l.cur.top > base + numparams {
                        self.l.cur.top = base + numparams;
                    }
                    self.ensure_stack_to(base + maxstack as usize + 1);
                } else {
                    let mut actual = self.l.cur.top - func - 1;
                    self.ensure_stack(numparams * 2 + maxstack as usize + 3);
                    while actual < numparams {
                        let t = self.l.cur.top;
                        self.l.cur.stack[t] = Value::Nil;
                        self.l.cur.top += 1;
                        actual += 1;
                    }
                    let mut htab = None;
                    if is_vararg & VARARG_NEEDSARG != 0 {
                        // The old-style `arg` table of the extra arguments.
                        let nvar = actual - numparams;
                        let mut t = Table::with_sizes(nvar, 1);
                        let top = self.l.cur.top;
                        for i in 0..nvar {
                            t.set_int((i + 1) as i32, self.l.cur.stack[top - nvar + i]);
                        }
                        t.set_str(self.l.names.n, Value::Num(nvar as f64));
                        htab = Some(self.l.alloc_table(t));
                    }
                    let fixed = self.l.cur.top - actual;
                    base = self.l.cur.top;
                    for i in 0..numparams {
                        let t = self.l.cur.top;
                        self.l.cur.stack[t] = self.l.cur.stack[fixed + i];
                        self.l.cur.stack[fixed + i] = Value::Nil;
                        self.l.cur.top += 1;
                    }
                    if let Some(h) = htab {
                        let t = self.l.cur.top;
                        self.l.cur.stack[t] = Value::Table(h);
                        self.l.cur.top += 1;
                    }
                    self.ensure_stack_to(base + maxstack as usize + 1);
                }
                let citop = base + maxstack as usize;
                for i in self.l.cur.top..citop {
                    self.l.cur.stack[i] = Value::Nil;
                }
                self.l.cur.top = citop;
                self.l.cur.ci.push(CallInfo {
                    func: func as u32,
                    base: base as u32,
                    top: citop as u32,
                    nresults,
                    savedpc: 0,
                    tailcalls: 0,
                    is_lua: true,
                });
                Ok(true)
            }
            Kind::Native(f) => {
                self.ensure_stack(MIN_STACK);
                let top = self.l.cur.top;
                self.l.cur.ci.push(CallInfo {
                    func: func as u32,
                    base: (func + 1) as u32,
                    top: (top + MIN_STACK) as u32,
                    nresults,
                    savedpc: 0,
                    tailcalls: 0,
                    is_lua: false,
                });
                let n = f(self)?;
                let first = self.l.cur.top - n;
                self.poscall(first);
                Ok(false)
            }
            Kind::Host(id) => {
                self.ensure_stack(MIN_STACK);
                let top = self.l.cur.top;
                self.l.cur.ci.push(CallInfo {
                    func: func as u32,
                    base: (func + 1) as u32,
                    top: (top + MIN_STACK) as u32,
                    nresults,
                    savedpc: 0,
                    tailcalls: 0,
                    is_lua: false,
                });
                let args: Vec<Value> = self.l.cur.stack[func + 1..top].to_vec();
                let mut rets = Vec::new();
                match self.host.call(self.l, id, &args, &mut rets) {
                    Ok(()) => {}
                    Err(v) => return Err(self.throw(v)),
                }
                let n = rets.len();
                for v in rets {
                    self.push(v);
                }
                let first = self.l.cur.top - n;
                self.poscall(first);
                Ok(false)
            }
        }
    }

    /// Ends the running frame: moves its results (from `first` to the top)
    /// to where the caller wants them. True when the caller asked for a
    /// fixed number of results.
    pub(crate) fn poscall(&mut self, first: usize) -> bool {
        let ci = self.l.cur.ci.pop().expect("a frame is active");
        let mut res = ci.func as usize;
        let wanted = ci.nresults;
        let top = self.l.cur.top;
        let mut first = first;
        let mut i = wanted;
        while i != 0 && first < top {
            self.l.cur.stack[res] = self.l.cur.stack[first];
            res += 1;
            first += 1;
            i -= 1;
        }
        if i > 0 {
            self.ensure_stack_to(res + i as usize);
            while i > 0 {
                self.l.cur.stack[res] = Value::Nil;
                res += 1;
                i -= 1;
            }
        }
        self.l.cur.top = res;
        wanted != -1
    }

    /// Calls the value at stack index `func` with the arguments above it;
    /// the results replace it. This is a call made from Rust, so it counts
    /// against the nesting limit.
    pub(crate) fn call(&mut self, func: usize, nresults: i32) -> R<()> {
        self.l.cur.n_ccalls += 1;
        self.l.rust_depth += 1;
        let depth = self.l.cur.n_ccalls;
        if depth >= MAXCCALLS || self.l.rust_depth >= MAXCCALLS {
            // Like the reference, the limit itself is an error and the
            // levels just past it are not: an `xpcall` handler that runs
            // because of the overflow needs them. Past that slack nothing
            // more is called.
            let slack = MAXCCALLS + (MAXCCALLS >> 3);
            let e = if depth == MAXCCALLS || self.l.rust_depth >= MAXCCALLS {
                Some(self.rt_error(b"C stack overflow"))
            } else if depth >= slack {
                let v = Value::Str(self.l.intern(b"error in error handling"));
                Some(self.throw(v))
            } else {
                None
            };
            if let Some(e) = e {
                self.l.cur.n_ccalls -= 1;
                self.l.rust_depth -= 1;
                return Err(e);
            }
        }
        let r = match self.precall(func, nresults) {
            Ok(true) => {
                let stop = self.l.cur.ci.len() - 1;
                self.execute(stop)
            }
            Ok(false) => Ok(()),
            Err(e) => Err(e),
        };
        self.l.cur.n_ccalls -= 1;
        self.l.rust_depth -= 1;
        r
    }

    /// Calls `f` with `args` and returns its first result.
    pub(crate) fn call1(&mut self, f: Value, args: &[Value]) -> R<Value> {
        self.ensure_stack(args.len() + 1);
        let func = self.l.cur.top;
        self.push(f);
        for a in args {
            self.push(*a);
        }
        self.call(func, 1)?;
        Ok(self.pop())
    }

    /// Calls the value at `func` and catches a Lua error: on failure the
    /// frames it left are discarded, the top is put back at `func` and the
    /// error value returned.
    pub(crate) fn pcall(&mut self, func: usize, nresults: i32) -> Result<(), Ctl> {
        let ci_depth = self.l.cur.ci.len();
        let n_ccalls = self.l.cur.n_ccalls;
        let rust_depth = self.l.rust_depth;
        match self.call(func, nresults) {
            Ok(()) => Ok(()),
            Err(e) => {
                if let Ctl::Error(_) = e {
                    self.l.close_upvals(func);
                    self.l.cur.ci.truncate(ci_depth);
                    self.l.cur.n_ccalls = n_ccalls;
                    self.l.rust_depth = rust_depth;
                    self.l.cur.top = func;
                }
                Err(e)
            }
        }
    }

    // ----- metamethod plumbing -----

    fn call_tm_res(&mut self, f: Value, p1: Value, p2: Value) -> R<Value> {
        self.ensure_stack(4);
        let func = self.l.cur.top;
        self.l.cur.stack[func] = f;
        self.l.cur.stack[func + 1] = p1;
        self.l.cur.stack[func + 2] = p2;
        self.l.cur.top = func + 3;
        self.call(func, 1)?;
        self.l.cur.top -= 1;
        Ok(self.l.cur.stack[self.l.cur.top])
    }

    fn call_tm(&mut self, f: Value, p1: Value, p2: Value, p3: Value) -> R<()> {
        self.ensure_stack(5);
        let func = self.l.cur.top;
        self.l.cur.stack[func] = f;
        self.l.cur.stack[func + 1] = p1;
        self.l.cur.stack[func + 2] = p2;
        self.l.cur.stack[func + 3] = p3;
        self.l.cur.top = func + 4;
        self.call(func, 0)
    }

    /// `t[key]` with metamethods. `reg` is `t`'s register, for the error.
    pub(crate) fn gettable(&mut self, t: Value, key: Value, reg: Option<usize>) -> R<Value> {
        let mut t = t;
        let mut reg = reg;
        for _ in 0..MAXTAGLOOP {
            let tm;
            if let Value::Table(h) = t {
                let res = self.l.tables[h.0 as usize].get(key);
                if !res.is_nil() {
                    return Ok(res);
                }
                let mt = self.l.tables[h.0 as usize].meta;
                tm = self.l.fasttm(mt, Tm::Index);
                if tm.is_nil() {
                    return Ok(res);
                }
            } else {
                tm = self.l.tm_of(t, Tm::Index);
                if tm.is_nil() {
                    return Err(self.type_error(t, reg, "index"));
                }
            }
            if let Value::Func(_) = tm {
                return self.call_tm_res(tm, t, key);
            }
            t = tm;
            reg = None;
        }
        Err(self.rt_error(b"loop in gettable"))
    }

    /// `t[key] = val` with metamethods.
    pub(crate) fn settable(&mut self, t: Value, key: Value, val: Value, reg: Option<usize>) -> R<()> {
        let mut t = t;
        let mut reg = reg;
        for _ in 0..MAXTAGLOOP {
            let tm;
            if let Value::Table(h) = t {
                if self.l.tables[h.0 as usize].readonly {
                    return Err(self.rt_error(b"Attempt to modify a readonly table"));
                }
                if self.l.tables[h.0 as usize].order.is_some() {
                    // A recorded walk order holds only while a table is
                    // as it was built.
                    self.l.tables[h.0 as usize].order = None;
                }
                let slot = match self.l.tables[h.0 as usize].slot(key) {
                    Ok(s) => s,
                    Err(e) => return Err(self.rt_error(e.message().as_bytes())),
                };
                self.l.account_table(h);
                let old = self.l.tables[h.0 as usize].slot_value(slot);
                if !old.is_nil() {
                    self.l.tables[h.0 as usize].set_slot(slot, val);
                    return Ok(());
                }
                let mt = self.l.tables[h.0 as usize].meta;
                tm = self.l.fasttm(mt, Tm::NewIndex);
                if tm.is_nil() {
                    self.l.tables[h.0 as usize].set_slot(slot, val);
                    return Ok(());
                }
            } else {
                tm = self.l.tm_of(t, Tm::NewIndex);
                if tm.is_nil() {
                    return Err(self.type_error(t, reg, "index"));
                }
            }
            if let Value::Func(_) = tm {
                return self.call_tm(tm, t, key, val);
            }
            t = tm;
            reg = None;
        }
        Err(self.rt_error(b"loop in settable"))
    }

    /// A raw store that honours read-only tables, for built-ins.
    pub(crate) fn rawset(&mut self, t: TableId, key: Value, val: Value) -> R<()> {
        if self.l.tables[t.0 as usize].readonly {
            return Err(self.rt_error(b"Attempt to modify a readonly table"));
        }
        self.l.tables[t.0 as usize].order = None;
        if let Err(e) = self.l.tables[t.0 as usize].set(key, val) {
            return Err(self.rt_error(e.message().as_bytes()));
        }
        self.l.account_table(t);
        Ok(())
    }

    pub(crate) fn rawseti(&mut self, t: TableId, key: i32, val: Value) -> R<()> {
        if self.l.tables[t.0 as usize].readonly {
            return Err(self.rt_error(b"Attempt to modify a readonly table"));
        }
        self.l.tables[t.0 as usize].order = None;
        self.l.tables[t.0 as usize].set_int(key, val);
        self.l.account_table(t);
        Ok(())
    }

    fn bin_tm(&mut self, p1: Value, p2: Value, e: Tm) -> R<Option<Value>> {
        let mut tm = self.l.tm_of(p1, e);
        if tm.is_nil() {
            tm = self.l.tm_of(p2, e);
        }
        if tm.is_nil() {
            return Ok(None);
        }
        Ok(Some(self.call_tm_res(tm, p1, p2)?))
    }

    #[inline]
    fn arith_num(e: Tm, x: f64, y: f64) -> f64 {
        match e {
            Tm::Add => x + y,
            Tm::Sub => x - y,
            Tm::Mul => x * y,
            Tm::Div => x / y,
            Tm::Mod => super::number::nummod(x, y),
            Tm::Pow => x.powf(y),
            _ => -x,
        }
    }

    /// Arithmetic on operands that are not both numbers: strings that read
    /// as numbers are converted, else the metamethod decides.
    pub(crate) fn arith(&mut self, e: Tm, x: Value, y: Value, rx: Option<usize>, ry: Option<usize>) -> R<Value> {
        if let (Some(a), Some(b)) = (self.tonumber(x), self.tonumber(y)) {
            return Ok(Value::Num(Self::arith_num(e, a, b)));
        }
        if let Some(v) = self.bin_tm(x, y, e)? {
            return Ok(v);
        }
        // The first operand that is not a number takes the blame.
        if self.tonumber(x).is_none() {
            Err(self.type_error(x, rx, "perform arithmetic on"))
        } else {
            Err(self.type_error(y, ry, "perform arithmetic on"))
        }
    }

    fn order_tm(&mut self, p1: Value, p2: Value, e: Tm) -> R<Option<bool>> {
        let tm1 = self.l.tm_of(p1, e);
        if tm1.is_nil() {
            return Ok(None);
        }
        let tm2 = self.l.tm_of(p2, e);
        if tm1 != tm2 {
            return Ok(None);
        }
        Ok(Some(self.call_tm_res(tm1, p1, p2)?.truthy()))
    }

    pub(crate) fn lessthan(&mut self, l: Value, r: Value) -> R<bool> {
        match (l, r) {
            (Value::Num(a), Value::Num(b)) => Ok(a < b),
            (Value::Str(a), Value::Str(b)) => Ok(self.l.s(a) < self.l.s(b)),
            _ => {
                if std::mem::discriminant(&l) != std::mem::discriminant(&r) {
                    return Err(self.order_error(l, r));
                }
                match self.order_tm(l, r, Tm::Lt)? {
                    Some(b) => Ok(b),
                    None => Err(self.order_error(l, r)),
                }
            }
        }
    }

    pub(crate) fn lessequal(&mut self, l: Value, r: Value) -> R<bool> {
        match (l, r) {
            (Value::Num(a), Value::Num(b)) => Ok(a <= b),
            (Value::Str(a), Value::Str(b)) => Ok(self.l.s(a) <= self.l.s(b)),
            _ => {
                if std::mem::discriminant(&l) != std::mem::discriminant(&r) {
                    return Err(self.order_error(l, r));
                }
                if let Some(b) = self.order_tm(l, r, Tm::Le)? {
                    return Ok(b);
                }
                if let Some(b) = self.order_tm(r, l, Tm::Lt)? {
                    return Ok(!b);
                }
                Err(self.order_error(l, r))
            }
        }
    }

    /// `==` with the `__eq` metamethod.
    pub(crate) fn equalobj(&mut self, a: Value, b: Value) -> R<bool> {
        if a == b {
            return Ok(true);
        }
        if let (Value::Table(x), Value::Table(y)) = (a, b) {
            let mt1 = self.l.tables[x.0 as usize].meta;
            let mt2 = self.l.tables[y.0 as usize].meta;
            let tm1 = self.l.fasttm(mt1, Tm::Eq);
            if tm1.is_nil() {
                return Ok(false);
            }
            if mt1 != mt2 {
                let tm2 = self.l.fasttm(mt2, Tm::Eq);
                if tm2.is_nil() || tm1 != tm2 {
                    return Ok(false);
                }
            }
            return Ok(self.call_tm_res(tm1, a, b)?.truthy());
        }
        Ok(false)
    }

    /// Concatenates the `total` values ending at stack index `last` into
    /// the first of them.
    fn concat(&mut self, total: usize, last: usize) -> R<()> {
        let mut total = total;
        let mut last = last;
        let base = self.base();
        while total > 1 {
            let top = last + 1;
            let x = self.l.cur.stack[top - 2];
            let y = self.l.cur.stack[top - 1];
            let mut n = 2;
            let xs = matches!(x, Value::Str(_) | Value::Num(_));
            let ys = if xs { self.tostr(y) } else { None };
            let Some(ys) = ys else {
                match self.bin_tm(x, y, Tm::Concat)? {
                    Some(v) => self.l.cur.stack[top - 2] = v,
                    None => {
                        // A string or number on the left means the right
                        // operand is the bad one.
                        let (bad, reg) = if xs { (y, top - 1) } else { (x, top - 2) };
                        return Err(self.type_error(bad, Some(reg - base), "concatenate"));
                    }
                }
                total -= n - 1;
                last -= n - 1;
                continue;
            };
            {
                self.l.cur.stack[top - 1] = Value::Str(ys);
                if self.l.strs.len(ys) == 0 {
                    let xs = self.tostr(x).expect("checked above");
                    self.l.cur.stack[top - 2] = Value::Str(xs);
                } else {
                    // Take as many strings as there are in a row.
                    let mut tl = self.l.strs.len(ys);
                    n = 1;
                    while n < total {
                        let v = self.l.cur.stack[top - n - 1];
                        match self.tostr(v) {
                            Some(s) => {
                                self.l.cur.stack[top - n - 1] = Value::Str(s);
                                tl += self.l.strs.len(s);
                            }
                            None => break,
                        }
                        n += 1;
                    }
                    self.check_alloc(tl)?;
                    let mut buf = Vec::with_capacity(tl);
                    for i in (1..=n).rev() {
                        if let Value::Str(s) = self.l.cur.stack[top - i] {
                            buf.extend_from_slice(self.l.strs.get(s));
                        }
                    }
                    self.l.cur.stack[top - n] = Value::Str(self.l.intern_vec(buf));
                }
            }
            total -= n - 1;
            last -= n - 1;
        }
        Ok(())
    }

    /// Fails with "not enough memory" if `n` more bytes would pass the
    /// memory limit.
    pub(crate) fn check_alloc(&mut self, n: usize) -> R<()> {
        const HARD_CAP: usize = 1 << 30;
        let over = match self.l.mem_limit {
            Some(lim) => self.l.mem.saturating_add(n) > lim,
            None => false,
        };
        if over || n > HARD_CAP {
            let v = Value::Str(self.l.intern(b"not enough memory"));
            return Err(self.throw(v));
        }
        Ok(())
    }

    /// A safe point: collects if enough has been allocated, and enforces
    /// the memory limit.
    #[inline]
    pub(crate) fn check_gc(&mut self) -> R<()> {
        if self.l.mem >= self.l.gc_threshold || self.l.gc_stress {
            self.gc_slow()?;
        }
        Ok(())
    }

    #[cold]
    fn gc_slow(&mut self) -> R<()> {
        self.l.collect_garbage();
        if let Some(lim) = self.l.mem_limit {
            if self.l.mem > lim {
                let v = Value::Str(self.l.intern(b"not enough memory"));
                return Err(self.throw(v));
            }
        }
        Ok(())
    }

    #[cold]
    fn run_hook(&mut self) -> R<()> {
        if self.l.hook_count == 0 {
            self.l.hook_left = i64::MAX;
            return Ok(());
        }
        self.l.hook_left = self.l.hook_count as i64;
        match self.host.tick(self.l) {
            HookAction::Continue => Ok(()),
            HookAction::Error(v) => Err(self.throw(v)),
            HookAction::Abort(v) => {
                self.note_err_pos();
                Err(Ctl::Abort(v))
            }
        }
    }

    fn for_error(&mut self, what: &str) -> Ctl {
        self.rt_error(format!("'for' {} must be a number", what).as_bytes())
    }

    // ----- the loop -----

    /// Runs the Lua function in the top frame, and whatever Lua functions
    /// it calls, until the call chain is back down to `stop` frames.
    pub(crate) fn execute(&mut self, stop: usize) -> R<()> {
        // The prototypes of the functions run lately, so that entering a
        // frame (on every call and every return) does not have to take a
        // counted reference to one: a loop calls the same few functions.
        let mut protos: [Option<Arc<Proto>>; 8] = Default::default();
        'frame: loop {
            let ci_idx = self.l.cur.ci.len() - 1;
            let (base, mut pc, fid) = {
                let ci = &self.l.cur.ci[ci_idx];
                let fid = match self.l.cur.stack[ci.func as usize] {
                    Value::Func(f) => f,
                    _ => unreachable!("a frame's function is a function"),
                };
                (ci.base as usize, ci.savedpc as usize, fid)
            };
            let proto: &Proto = match &self.l.funcs[fid.0 as usize].c {
                Closure::Lua { proto, .. } => {
                    let slot = &mut protos[(Arc::as_ptr(proto) as usize >> 6) & 7];
                    if !slot.as_ref().is_some_and(|held| Arc::ptr_eq(held, proto)) {
                        *slot = Some(proto.clone());
                    }
                    slot.as_deref().expect("just filled")
                }
                _ => unreachable!("a Lua frame runs a Lua function"),
            };
            let code: &[u32] = &proto.code;
            let k: &[Value] = &proto.k;

            macro_rules! save_pc {
                () => {
                    self.l.cur.ci[ci_idx].savedpc = pc as u32
                };
            }
            macro_rules! reg {
                ($i:expr) => {
                    self.l.cur.stack[base + $i]
                };
            }
            macro_rules! rk {
                ($x:expr) => {{
                    let x = $x;
                    if isk(x) {
                        k[x & 0xff]
                    } else {
                        self.l.cur.stack[base + x]
                    }
                }};
            }
            macro_rules! rkreg {
                ($x:expr) => {{
                    let x = $x;
                    if isk(x) {
                        None
                    } else {
                        Some(x)
                    }
                }};
            }
            macro_rules! arith {
                ($i:expr, $tm:expr, $f:expr) => {{
                    let i = $i;
                    let x = rk!(b(i));
                    let y = rk!(c(i));
                    if let (Value::Num(p), Value::Num(q)) = (x, y) {
                        let f: fn(f64, f64) -> f64 = $f;
                        reg!(a(i)) = Value::Num(f(p, q));
                    } else {
                        save_pc!();
                        let v = self.arith($tm, x, y, rkreg!(b(i)), rkreg!(c(i)))?;
                        reg!(a(i)) = v;
                    }
                }};
            }

            loop {
                // The common cases of the simple instructions, run in a
                // loop of their own that holds the stack and the tables
                // directly: nothing in it calls out, raises or collects.
                // Whatever it does not take (another instruction, operands
                // that need a metamethod or raise an error, the instruction
                // budget used up) is left, untouched, to the general code
                // below, which handles every instruction in full.
                let mut collect = false;
                {
                    let lua = &mut *self.l;
                    let mut left = lua.hook_left;
                    let stack = &mut lua.cur.stack[..];
                    let tables = &mut lua.tables;
                    macro_rules! frk {
                        ($x:expr) => {{
                            let x = $x;
                            if isk(x) {
                                k[x & 0xff]
                            } else {
                                stack[base + x]
                            }
                        }};
                    }
                    macro_rules! farith {
                        ($i:expr, $f:expr) => {{
                            if let (Value::Num(p), Value::Num(q)) = (frk!(b($i)), frk!(c($i))) {
                                let f: fn(f64, f64) -> f64 = $f;
                                stack[base + a($i)] = Value::Num(f(p, q));
                                pc += 1;
                            } else {
                                break;
                            }
                        }};
                    }
                    // A read of `t[key]` that needs no call: the value is
                    // there, or the table has no metatable, or its `__index`
                    // is a table that has the value.
                    macro_rules! fget {
                        ($t:expr, $key:expr) => {{
                            match $t {
                                Value::Table(h) => {
                                    let tb = &tables[h.0 as usize];
                                    let v = tb.get($key);
                                    if !v.is_nil() {
                                        Some(v)
                                    } else {
                                        match tb.meta {
                                            None => Some(v),
                                            Some(mt) => match tables[mt.0 as usize].get_str(lua.names.tm[Tm::Index as usize]) {
                                                Value::Table(ix) => {
                                                    let v = tables[ix.0 as usize].get($key);
                                                    if v.is_nil() {
                                                        None
                                                    } else {
                                                        Some(v)
                                                    }
                                                }
                                                _ => None,
                                            },
                                        }
                                    }
                                }
                                _ => None,
                            }
                        }};
                    }
                    while left > 1 {
                        let i = code[pc];
                        match op(i) {
                            OP_MOVE => {
                                stack[base + a(i)] = stack[base + b(i)];
                                pc += 1;
                            }
                            OP_LOADK => {
                                stack[base + a(i)] = k[bx(i)];
                                pc += 1;
                            }
                            OP_LOADBOOL => {
                                stack[base + a(i)] = Value::Bool(b(i) != 0);
                                pc += if c(i) != 0 { 2 } else { 1 };
                            }
                            OP_GETUPVAL | OP_SETUPVAL => {
                                let id = match &lua.funcs[fid.0 as usize].c {
                                    Closure::Lua { upvals, .. } => upvals[b(i)],
                                    _ => unreachable!(),
                                };
                                let get = op(i) == OP_GETUPVAL;
                                match lua.upvals[id as usize].v {
                                    UpVal::Closed(v) => {
                                        if get {
                                            stack[base + a(i)] = v;
                                        } else {
                                            lua.upvals[id as usize].v = UpVal::Closed(stack[base + a(i)]);
                                        }
                                    }
                                    UpVal::Open { thread, idx } if thread == lua.cur_thread => {
                                        if get {
                                            stack[base + a(i)] = stack[idx as usize];
                                        } else {
                                            stack[idx as usize] = stack[base + a(i)];
                                        }
                                    }
                                    _ => break,
                                }
                                pc += 1;
                            }
                            OP_GETGLOBAL => {
                                let v = match k[bx(i)] {
                                    Value::Str(s) => tables[lua.globals.0 as usize].get_str(s),
                                    _ => Value::Nil,
                                };
                                if v.is_nil() {
                                    break;
                                }
                                stack[base + a(i)] = v;
                                pc += 1;
                            }
                            OP_GETTABLE => match fget!(stack[base + b(i)], frk!(c(i))) {
                                Some(v) => {
                                    stack[base + a(i)] = v;
                                    pc += 1;
                                }
                                None => break,
                            },
                            OP_SELF => {
                                let t = stack[base + b(i)];
                                match fget!(t, frk!(c(i))) {
                                    Some(v) => {
                                        stack[base + a(i) + 1] = t;
                                        stack[base + a(i)] = v;
                                        pc += 1;
                                    }
                                    None => break,
                                }
                            }
                            OP_SETTABLE => {
                                // A table that is not read-only and has no
                                // recorded walk order; with a metatable,
                                // only a key that is there already, which
                                // no `__newindex` is asked about.
                                let Value::Table(h) = stack[base + a(i)] else { break };
                                let tb = &mut tables[h.0 as usize];
                                if tb.readonly || tb.order.is_some() {
                                    break;
                                }
                                if tb.meta.is_some() {
                                    if !tb.replace(frk!(b(i)), frk!(c(i))) {
                                        break;
                                    }
                                    pc += 1;
                                    left -= 1;
                                    continue;
                                }
                                if tb.set(frk!(b(i)), frk!(c(i))).is_err() {
                                    break;
                                }
                                pc += 1;
                                if tb.dirty {
                                    tb.dirty = false;
                                    let now = tb.mem();
                                    let before = tb.acct;
                                    tb.acct = now;
                                    lua.mem = (lua.mem + now).saturating_sub(before);
                                }
                                if lua.mem >= lua.gc_threshold || lua.gc_stress {
                                    // The store is a safe point.
                                    left -= 1;
                                    collect = true;
                                    break;
                                }
                            }
                            OP_ADD => farith!(i, |x, y| x + y),
                            OP_SUB => farith!(i, |x, y| x - y),
                            OP_MUL => farith!(i, |x, y| x * y),
                            OP_DIV => farith!(i, |x, y| x / y),
                            OP_MOD => farith!(i, super::number::nummod),
                            OP_UNM => {
                                let Value::Num(n) = stack[base + b(i)] else { break };
                                stack[base + a(i)] = Value::Num(-n);
                                pc += 1;
                            }
                            OP_NOT => {
                                stack[base + a(i)] = Value::Bool(!stack[base + b(i)].truthy());
                                pc += 1;
                            }
                            OP_LEN => {
                                let n = match stack[base + b(i)] {
                                    Value::Table(h) => tables[h.0 as usize].len() as f64,
                                    Value::Str(s) => lua.strs.len(s) as f64,
                                    _ => break,
                                };
                                stack[base + a(i)] = Value::Num(n);
                                pc += 1;
                            }
                            OP_JMP => {
                                pc = (pc as i64 + 1 + sbx(i) as i64) as usize;
                            }
                            OP_EQ | OP_LT | OP_LE => {
                                let x = frk!(b(i));
                                let y = frk!(c(i));
                                let r = match (op(i), x, y) {
                                    (OP_LT, Value::Num(p), Value::Num(q)) => p < q,
                                    (OP_LE, Value::Num(p), Value::Num(q)) => p <= q,
                                    // Two different tables may have an `__eq`.
                                    (OP_EQ, Value::Table(_), Value::Table(_)) if x != y => break,
                                    (OP_EQ, _, _) => x == y,
                                    _ => break,
                                };
                                pc += 1;
                                if r == (a(i) != 0) {
                                    pc = (pc as i64 + sbx(code[pc]) as i64) as usize;
                                }
                                pc += 1;
                            }
                            OP_TEST => {
                                pc += 1;
                                if stack[base + a(i)].truthy() == (c(i) != 0) {
                                    pc = (pc as i64 + sbx(code[pc]) as i64) as usize;
                                }
                                pc += 1;
                            }
                            OP_TESTSET => {
                                let v = stack[base + b(i)];
                                pc += 1;
                                if v.truthy() == (c(i) != 0) {
                                    stack[base + a(i)] = v;
                                    pc = (pc as i64 + sbx(code[pc]) as i64) as usize;
                                }
                                pc += 1;
                            }
                            OP_FORLOOP => {
                                let ra = base + a(i);
                                let (Value::Num(idx), Value::Num(limit), Value::Num(step)) = (stack[ra], stack[ra + 1], stack[ra + 2]) else { break };
                                pc += 1;
                                let idx = idx + step;
                                if if 0.0 < step { idx <= limit } else { limit <= idx } {
                                    pc = (pc as i64 + sbx(i) as i64) as usize;
                                    stack[ra] = Value::Num(idx);
                                    stack[ra + 3] = Value::Num(idx);
                                }
                            }
                            _ => break,
                        }
                        left -= 1;
                    }
                    lua.hook_left = left;
                }
                if collect {
                    save_pc!();
                    self.check_gc()?;
                    continue;
                }
                let i = code[pc];
                pc += 1;
                self.l.hook_left -= 1;
                if self.l.hook_left <= 0 {
                    save_pc!();
                    self.run_hook()?;
                }
                match op(i) {
                    OP_MOVE => {
                        reg!(a(i)) = reg!(b(i));
                    }
                    OP_LOADK => {
                        reg!(a(i)) = k[bx(i)];
                    }
                    OP_LOADBOOL => {
                        reg!(a(i)) = Value::Bool(b(i) != 0);
                        if c(i) != 0 {
                            pc += 1;
                        }
                    }
                    OP_LOADNIL => {
                        for r in a(i)..=b(i) {
                            reg!(r) = Value::Nil;
                        }
                    }
                    OP_GETUPVAL => {
                        let id = match &self.l.funcs[fid.0 as usize].c {
                            Closure::Lua { upvals, .. } => upvals[b(i)],
                            _ => unreachable!(),
                        };
                        reg!(a(i)) = self.l.upval_get(id);
                    }
                    OP_GETGLOBAL => {
                        let key = k[bx(i)];
                        let g = self.l.globals;
                        let v = match key {
                            Value::Str(s) => self.l.tables[g.0 as usize].get_str(s),
                            _ => Value::Nil,
                        };
                        if !v.is_nil() {
                            reg!(a(i)) = v;
                        } else {
                            save_pc!();
                            let v = self.gettable(Value::Table(g), key, None)?;
                            reg!(a(i)) = v;
                        }
                    }
                    OP_GETTABLE => {
                        let t = reg!(b(i));
                        let key = rk!(c(i));
                        if let Value::Table(h) = t {
                            let tb = &self.l.tables[h.0 as usize];
                            let v = tb.get(key);
                            if !v.is_nil() || tb.meta.is_none() {
                                reg!(a(i)) = v;
                                continue;
                            }
                        }
                        save_pc!();
                        let v = self.gettable(t, key, Some(b(i)))?;
                        reg!(a(i)) = v;
                    }
                    OP_SETGLOBAL => {
                        save_pc!();
                        let g = self.l.globals;
                        let v = reg!(a(i));
                        self.settable(Value::Table(g), k[bx(i)], v, None)?;
                        self.check_gc()?;
                    }
                    OP_SETUPVAL => {
                        let id = match &self.l.funcs[fid.0 as usize].c {
                            Closure::Lua { upvals, .. } => upvals[b(i)],
                            _ => unreachable!(),
                        };
                        let v = reg!(a(i));
                        self.l.upval_set(id, v);
                    }
                    OP_SETTABLE => {
                        let t = reg!(a(i));
                        let key = rk!(b(i));
                        let val = rk!(c(i));
                        save_pc!();
                        self.settable(t, key, val, Some(a(i)))?;
                        // A store can grow its table, and a loop may hold
                        // nothing else that allocates.
                        self.check_gc()?;
                    }
                    OP_NEWTABLE => {
                        let t = Table::with_sizes(fb2int(b(i) as u32) as usize, fb2int(c(i) as u32) as usize);
                        let id = self.l.alloc_table(t);
                        reg!(a(i)) = Value::Table(id);
                        save_pc!();
                        self.check_gc()?;
                    }
                    OP_SELF => {
                        let t = reg!(b(i));
                        reg!(a(i) + 1) = t;
                        let key = rk!(c(i));
                        save_pc!();
                        let v = self.gettable(t, key, Some(b(i)))?;
                        reg!(a(i)) = v;
                    }
                    OP_ADD => arith!(i, Tm::Add, |x, y| x + y),
                    OP_SUB => arith!(i, Tm::Sub, |x, y| x - y),
                    OP_MUL => arith!(i, Tm::Mul, |x, y| x * y),
                    OP_DIV => arith!(i, Tm::Div, |x, y| x / y),
                    OP_MOD => arith!(i, Tm::Mod, super::number::nummod),
                    OP_POW => arith!(i, Tm::Pow, |x, y| x.powf(y)),
                    OP_UNM => {
                        let x = reg!(b(i));
                        if let Value::Num(n) = x {
                            reg!(a(i)) = Value::Num(-n);
                        } else {
                            save_pc!();
                            let v = self.arith(Tm::Unm, x, x, Some(b(i)), Some(b(i)))?;
                            reg!(a(i)) = v;
                        }
                    }
                    OP_NOT => {
                        let v = !reg!(b(i)).truthy();
                        reg!(a(i)) = Value::Bool(v);
                    }
                    OP_LEN => {
                        let x = reg!(b(i));
                        match x {
                            Value::Table(h) => {
                                reg!(a(i)) = Value::Num(self.l.tables[h.0 as usize].len() as f64);
                            }
                            Value::Str(s) => {
                                reg!(a(i)) = Value::Num(self.l.strs.len(s) as f64);
                            }
                            _ => {
                                save_pc!();
                                match self.bin_tm(x, Value::Nil, Tm::Len)? {
                                    Some(v) => reg!(a(i)) = v,
                                    None => return Err(self.type_error(x, Some(b(i)), "get length of")),
                                }
                            }
                        }
                    }
                    OP_CONCAT => {
                        let (bb, cc) = (b(i), c(i));
                        save_pc!();
                        self.concat(cc - bb + 1, base + cc)?;
                        reg!(a(i)) = reg!(bb);
                        self.check_gc()?;
                    }
                    OP_JMP => {
                        pc = (pc as i64 + sbx(i) as i64) as usize;
                    }
                    OP_EQ => {
                        let x = rk!(b(i));
                        let y = rk!(c(i));
                        let eq = if x == y {
                            true
                        } else if let (Value::Table(_), Value::Table(_)) = (x, y) {
                            save_pc!();
                            self.equalobj(x, y)?
                        } else {
                            false
                        };
                        if eq == (a(i) != 0) {
                            pc = (pc as i64 + sbx(code[pc]) as i64) as usize;
                        }
                        pc += 1;
                    }
                    OP_LT => {
                        let x = rk!(b(i));
                        let y = rk!(c(i));
                        let r = if let (Value::Num(p), Value::Num(q)) = (x, y) {
                            p < q
                        } else {
                            save_pc!();
                            self.lessthan(x, y)?
                        };
                        if r == (a(i) != 0) {
                            pc = (pc as i64 + sbx(code[pc]) as i64) as usize;
                        }
                        pc += 1;
                    }
                    OP_LE => {
                        let x = rk!(b(i));
                        let y = rk!(c(i));
                        let r = if let (Value::Num(p), Value::Num(q)) = (x, y) {
                            p <= q
                        } else {
                            save_pc!();
                            self.lessequal(x, y)?
                        };
                        if r == (a(i) != 0) {
                            pc = (pc as i64 + sbx(code[pc]) as i64) as usize;
                        }
                        pc += 1;
                    }
                    OP_TEST => {
                        if reg!(a(i)).truthy() == (c(i) != 0) {
                            pc = (pc as i64 + sbx(code[pc]) as i64) as usize;
                        }
                        pc += 1;
                    }
                    OP_TESTSET => {
                        let v = reg!(b(i));
                        if v.truthy() == (c(i) != 0) {
                            reg!(a(i)) = v;
                            pc = (pc as i64 + sbx(code[pc]) as i64) as usize;
                        }
                        pc += 1;
                    }
                    OP_CALL => {
                        let ra = base + a(i);
                        let nb = b(i);
                        let nresults = c(i) as i32 - 1;
                        if nb != 0 {
                            self.l.cur.top = ra + nb;
                        }
                        save_pc!();
                        if self.precall(ra, nresults)? {
                            continue 'frame;
                        }
                        if nresults >= 0 {
                            self.l.cur.top = self.l.cur.ci[ci_idx].top as usize;
                        }
                        self.check_gc()?;
                    }
                    OP_TAILCALL => {
                        let ra = base + a(i);
                        let nb = b(i);
                        if nb != 0 {
                            self.l.cur.top = ra + nb;
                        }
                        save_pc!();
                        if self.precall(ra, -1)? {
                            // Put the new frame in place of this one.
                            let new = self.l.cur.ci.pop().expect("the frame just pushed");
                            let func = self.l.cur.ci[ci_idx].func as usize;
                            let pfunc = new.func as usize;
                            self.l.close_upvals(base);
                            let newbase = func + (new.base as usize - pfunc);
                            let top = self.l.cur.top;
                            self.l.cur.stack.copy_within(pfunc..top, func);
                            let newtop = func + (top - pfunc);
                            let ci = &mut self.l.cur.ci[ci_idx];
                            ci.base = newbase as u32;
                            ci.top = newtop as u32;
                            ci.savedpc = 0;
                            ci.tailcalls += 1;
                            self.l.cur.top = newtop;
                            continue 'frame;
                        }
                        self.check_gc()?;
                    }
                    OP_RETURN => {
                        let ra = base + a(i);
                        let nb = b(i);
                        if nb != 0 {
                            self.l.cur.top = ra + nb - 1;
                        }
                        if !self.l.cur.open.is_empty() {
                            self.l.close_upvals(base);
                        }
                        let fixed = self.poscall(ra);
                        if self.l.cur.ci.len() <= stop {
                            return Ok(());
                        }
                        if fixed {
                            let n = self.l.cur.ci.len() - 1;
                            self.l.cur.top = self.l.cur.ci[n].top as usize;
                        }
                        continue 'frame;
                    }
                    OP_FORLOOP => {
                        let ra = base + a(i);
                        if let (Value::Num(idx), Value::Num(limit), Value::Num(step)) =
                            (self.l.cur.stack[ra], self.l.cur.stack[ra + 1], self.l.cur.stack[ra + 2])
                        {
                            let idx = idx + step;
                            if if 0.0 < step { idx <= limit } else { limit <= idx } {
                                pc = (pc as i64 + sbx(i) as i64) as usize;
                                self.l.cur.stack[ra] = Value::Num(idx);
                                self.l.cur.stack[ra + 3] = Value::Num(idx);
                            }
                        }
                    }
                    OP_FORPREP => {
                        let ra = base + a(i);
                        save_pc!();
                        let init = match self.tonumber(self.l.cur.stack[ra]) {
                            Some(n) => n,
                            None => return Err(self.for_error("initial value")),
                        };
                        let limit = match self.tonumber(self.l.cur.stack[ra + 1]) {
                            Some(n) => n,
                            None => return Err(self.for_error("limit")),
                        };
                        let step = match self.tonumber(self.l.cur.stack[ra + 2]) {
                            Some(n) => n,
                            None => return Err(self.for_error("step")),
                        };
                        self.l.cur.stack[ra] = Value::Num(init - step);
                        self.l.cur.stack[ra + 1] = Value::Num(limit);
                        self.l.cur.stack[ra + 2] = Value::Num(step);
                        pc = (pc as i64 + sbx(i) as i64) as usize;
                    }
                    OP_TFORLOOP => {
                        let ra = base + a(i);
                        let cb = ra + 3;
                        self.ensure_stack_to(cb + 3);
                        self.l.cur.stack[cb + 2] = self.l.cur.stack[ra + 2];
                        self.l.cur.stack[cb + 1] = self.l.cur.stack[ra + 1];
                        self.l.cur.stack[cb] = self.l.cur.stack[ra];
                        self.l.cur.top = cb + 3;
                        save_pc!();
                        self.call(cb, c(i) as i32)?;
                        self.l.cur.top = self.l.cur.ci[ci_idx].top as usize;
                        let v = self.l.cur.stack[cb];
                        if !v.is_nil() {
                            self.l.cur.stack[cb - 1] = v;
                            pc = (pc as i64 + sbx(code[pc]) as i64) as usize;
                        }
                        pc += 1;
                        self.check_gc()?;
                    }
                    OP_SETLIST => {
                        let ra = base + a(i);
                        let mut n = b(i);
                        let mut cc = c(i);
                        if n == 0 {
                            n = self.l.cur.top - ra - 1;
                            self.l.cur.top = self.l.cur.ci[ci_idx].top as usize;
                        }
                        if cc == 0 {
                            cc = code[pc] as usize;
                            pc += 1;
                        }
                        if let Value::Table(h) = self.l.cur.stack[ra] {
                            let mut last = (cc - 1) * FIELDS_PER_FLUSH as usize + n;
                            let tb = &mut self.l.tables[h.0 as usize];
                            if last > tb.arr.len() {
                                tb.resize_array(last as u32);
                            }
                            while n > 0 {
                                let v = self.l.cur.stack[ra + n];
                                self.l.tables[h.0 as usize].set_int(last as i32, v);
                                last -= 1;
                                n -= 1;
                            }
                            self.l.account_table(h);
                        }
                    }
                    OP_CLOSE => {
                        self.l.close_upvals(base + a(i));
                    }
                    OP_CLOSURE => {
                        let p = proto.p[bx(i)].clone();
                        let nup = p.nups as usize;
                        let mut ups = Vec::with_capacity(nup);
                        for _ in 0..nup {
                            let u = code[pc];
                            pc += 1;
                            if op(u) == OP_GETUPVAL {
                                let id = match &self.l.funcs[fid.0 as usize].c {
                                    Closure::Lua { upvals, .. } => upvals[b(u)],
                                    _ => unreachable!(),
                                };
                                ups.push(id);
                            } else {
                                ups.push(self.l.find_upval(base + b(u)));
                            }
                        }
                        let f = self.l.alloc_func(Closure::Lua { proto: p, upvals: ups.into_boxed_slice() });
                        reg!(a(i)) = Value::Func(f);
                        save_pc!();
                        self.check_gc()?;
                    }
                    OP_VARARG => {
                        let ra = base + a(i);
                        let func = self.l.cur.ci[ci_idx].func as usize;
                        let n = (base - func) as i64 - proto.numparams as i64 - 1;
                        let n = n.max(0) as usize;
                        let mut want = b(i) as i64 - 1;
                        if want < 0 {
                            self.ensure_stack_to(ra + n + 1);
                            want = n as i64;
                            self.l.cur.top = ra + n;
                        }
                        for j in 0..want as usize {
                            self.l.cur.stack[ra + j] = if j < n { self.l.cur.stack[base - n + j] } else { Value::Nil };
                        }
                    }
                    _ => {
                        save_pc!();
                        return Err(self.rt_error(b"malformed bytecode"));
                    }
                }
            }
        }
    }
}
