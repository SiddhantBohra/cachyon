//! The interpreter state: the arenas every heap object lives in, the
//! running coroutine's stack, and the collector.
//!
//! # Garbage
//!
//! Strings, tables, functions, upvalues and coroutines live in arenas
//! (`Vec`s with free lists) and are named by index, so a [`Value`] is plain
//! `Copy` data and cycles need no special care. A stop-the-world
//! mark-and-sweep collector runs when the bytes allocated since the last
//! collection pass a threshold (twice what survived it). It runs only at
//! safe points of the bytecode loop, where every live value is on a Lua
//! stack, in a table, or pinned; built-in functions never trigger it while
//! they hold values in Rust locals. Whatever a script leaves behind when it
//! ends is unreachable and is reclaimed by a later collection, so memory
//! cannot grow without bound over many runs.

use std::sync::atomic::Ordering;
use std::sync::Arc;

use bytes::Bytes;

use super::parse::Proto;
use super::table::Table;
use super::value::{FuncId, LStr, StrPool, TableId, ThreadId, Value};
use super::vm::NativeFn;

/// A function object.
pub(crate) enum Closure {
    Lua { proto: Arc<Proto>, upvals: Box<[u32]> },
    Native { f: NativeFn, upvals: Box<[Value]> },
    /// A function of the embedder, told apart by `id`.
    Host { id: u32 },
    Free,
}

pub(crate) struct FuncObj {
    pub(crate) c: Closure,
    mark: bool,
}

/// A captured local: still on a stack, or moved out when its block ended.
#[derive(Clone, Copy)]
pub(crate) enum UpVal {
    Open { thread: u32, idx: u32 },
    Closed(Value),
    Free,
}

pub(crate) struct UpObj {
    pub(crate) v: UpVal,
    mark: bool,
}

/// One activation record.
#[derive(Clone)]
pub(crate) struct CallInfo {
    /// Stack index of the function being called.
    pub(crate) func: u32,
    /// Stack index of its first argument or register.
    pub(crate) base: u32,
    /// One past its last register.
    pub(crate) top: u32,
    /// Results the caller wants, or -1 for all.
    pub(crate) nresults: i32,
    /// Index of the next instruction (Lua functions).
    pub(crate) savedpc: u32,
    /// Tail calls this frame has absorbed.
    pub(crate) tailcalls: u32,
    pub(crate) is_lua: bool,
}

#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub(crate) enum CoStatus {
    /// Not started, or waiting in `yield`.
    Suspended,
    Running,
    /// Has resumed another coroutine.
    Normal,
    Dead,
}

/// The stack and call chain of one coroutine.
pub(crate) struct Exec {
    pub(crate) stack: Vec<Value>,
    pub(crate) top: usize,
    pub(crate) ci: Vec<CallInfo>,
    /// Open upvalues into this stack, by rising stack index.
    pub(crate) open: Vec<u32>,
    /// Depth of nested calls made from Rust (built-ins calling Lua).
    pub(crate) n_ccalls: u32,
    pub(crate) base_ccalls: u32,
}

impl Exec {
    pub(crate) fn new() -> Exec {
        let base = CallInfo { func: 0, base: 1, top: 1 + MIN_STACK as u32, nresults: 0, savedpc: 0, tailcalls: 0, is_lua: false };
        Exec { stack: vec![Value::Nil; 64], top: 1, ci: vec![base], open: Vec::new(), n_ccalls: 0, base_ccalls: 0 }
    }
    pub(crate) fn empty() -> Exec {
        Exec { stack: Vec::new(), top: 0, ci: Vec::new(), open: Vec::new(), n_ccalls: 0, base_ccalls: 0 }
    }
}

pub(crate) struct ThreadObj {
    /// The coroutine's stack while it is not the running one.
    pub(crate) st: Exec,
    pub(crate) status: CoStatus,
    mark: bool,
    live: bool,
}

/// Stack slots a built-in function may use without asking.
pub(crate) const MIN_STACK: usize = 20;

/// Metamethod events, in the reference's order. The first five are cached
/// in a metatable's `flags` when absent.
#[derive(Clone, Copy, PartialEq, Eq)]
#[repr(u8)]
pub(crate) enum Tm {
    Index,
    NewIndex,
    /// Never looked up (nothing here has finalizers); it keeps the
    /// numbering.
    #[allow(dead_code)]
    Gc,
    Mode,
    Eq,
    Add,
    Sub,
    Mul,
    Div,
    Mod,
    Pow,
    Unm,
    Len,
    Lt,
    Le,
    Concat,
    Call,
}

const TM_NAMES: [&str; 17] = [
    "__index", "__newindex", "__gc", "__mode", "__eq", "__add", "__sub", "__mul", "__div", "__mod", "__pow", "__unm",
    "__len", "__lt", "__le", "__concat", "__call",
];

/// What the embedder supplies while a script runs.
pub trait Host {
    /// A function made with [`Lua::host_function`] was called. `args` are
    /// its arguments; results go into `rets`. An `Err` is raised as a Lua
    /// error with that value, which `pcall` can catch.
    fn call(&mut self, lua: &mut Lua, id: u32, args: &[Value], rets: &mut Vec<Value>) -> Result<(), Value>;

    /// Called every N bytecode instructions when [`Lua::set_hook`] is on.
    fn tick(&mut self, _lua: &mut Lua) -> HookAction {
        HookAction::Continue
    }
}

/// What a [`Host::tick`] asks the interpreter to do.
pub enum HookAction {
    Continue,
    /// Raise a Lua error with this value; `pcall` can catch it.
    Error(Value),
    /// Stop the script with this value; nothing in the script can catch it.
    Abort(Value),
}

/// A host for scripts that call no host functions.
pub struct NoHost;

impl Host for NoHost {
    fn call(&mut self, lua: &mut Lua, _id: u32, _args: &[Value], _rets: &mut Vec<Value>) -> Result<(), Value> {
        Err(lua.new_string(b"no host function is available"))
    }
}

/// The state of Redis's replacement for `math.random`: the 48-bit linear
/// congruential generator of `drand48`.
#[derive(Clone, Copy)]
pub(crate) struct Rand48 {
    /// The 48-bit state.
    pub(crate) x: u64,
}

impl Rand48 {
    pub(crate) fn new() -> Rand48 {
        Rand48 { x: 0x1234_ABCD_330E }
    }
    pub(crate) fn seed(&mut self, seed: i32) {
        self.x = ((seed as u32 as u64) << 16) | 0x330E;
    }
    /// The next value in `0..2^31`.
    pub(crate) fn next(&mut self) -> i32 {
        self.x = self.x.wrapping_mul(0x5_DEEC_E66D).wrapping_add(0xB) & 0xFFFF_FFFF_FFFF;
        (self.x >> 17) as i32
    }
}

/// The names the libraries look up often, interned once.
pub(crate) struct Names {
    pub(crate) tm: [LStr; 17],
    pub(crate) tostring: LStr,
    pub(crate) metatable: LStr,
    pub(crate) n: LStr,
    pub(crate) empty: LStr,
    pub(crate) type_names: [LStr; 8],
    pub(crate) err: LStr,
    pub(crate) ok: LStr,
}

/// A Lua 5.1 interpreter with the library set of Redis's scripting
/// sandbox. See the [module documentation](super) for how to embed it.
pub struct Lua {
    pub(crate) strs: StrPool,
    pub(crate) tables: Vec<Table>,
    free_tables: Vec<u32>,
    pub(crate) funcs: Vec<FuncObj>,
    free_funcs: Vec<u32>,
    pub(crate) upvals: Vec<UpObj>,
    free_upvals: Vec<u32>,
    pub(crate) threads: Vec<ThreadObj>,
    free_threads: Vec<u32>,

    /// The running coroutine's stack and call chain.
    pub(crate) cur: Exec,
    pub(crate) cur_thread: u32,
    /// Rust-level nesting of the bytecode loop, over all coroutines.
    pub(crate) rust_depth: u32,

    pub(crate) globals: TableId,
    pub(crate) string_meta: Option<TableId>,
    pub(crate) names: Names,
    pins: Vec<Value>,
    free_pins: Vec<u32>,

    /// Bytes allocated, as far as the accounting knows.
    pub(crate) mem: usize,
    pub(crate) gc_threshold: usize,
    pub(crate) gc_stress: bool,
    gc_epoch: u32,
    pub(crate) gc_runs: u64,
    pub(crate) mem_limit: Option<usize>,

    /// Instructions between two calls of the hook; 0 turns it off.
    pub(crate) hook_count: u32,
    pub(crate) hook_left: i64,

    pub(crate) rng: Rand48,
    /// Chunk source and line of the Lua function that raised the last
    /// error.
    pub(crate) err_pos: Option<(LStr, i32)>,
    /// How deep in nested calls from built-ins the last error was raised.
    pub(crate) err_ccalls: u32,
    pub(crate) started: std::time::Instant,
}

const GC_MIN_THRESHOLD: usize = 256 * 1024;

impl Default for Lua {
    fn default() -> Lua {
        Lua::new()
    }
}

impl Lua {
    /// A fresh interpreter with the sandbox's libraries loaded and its
    /// global table protected.
    pub fn new() -> Lua {
        let mut strs = StrPool::new();
        let tm = TM_NAMES.map(|n| strs.intern(n.as_bytes()));
        let type_names =
            ["nil", "boolean", "number", "string", "table", "function", "thread", "userdata"].map(|n| strs.intern(n.as_bytes()));
        let names = Names {
            tm,
            tostring: strs.intern(b"__tostring"),
            metatable: strs.intern(b"__metatable"),
            n: strs.intern(b"n"),
            empty: strs.intern(b""),
            type_names,
            err: strs.intern(b"err"),
            ok: strs.intern(b"ok"),
        };
        let mut l = Lua {
            strs,
            tables: Vec::new(),
            free_tables: Vec::new(),
            funcs: Vec::new(),
            free_funcs: Vec::new(),
            upvals: Vec::new(),
            free_upvals: Vec::new(),
            threads: Vec::new(),
            free_threads: Vec::new(),
            cur: Exec::new(),
            cur_thread: 0,
            rust_depth: 0,
            globals: TableId(0),
            string_meta: None,
            names,
            pins: Vec::new(),
            free_pins: Vec::new(),
            mem: 0,
            gc_threshold: GC_MIN_THRESHOLD,
            gc_stress: false,
            gc_epoch: 1,
            gc_runs: 0,
            mem_limit: None,
            hook_count: 0,
            hook_left: i64::MAX,
            rng: Rand48::new(),
            err_pos: None,
            err_ccalls: 0,
            started: std::time::Instant::now(),
        };
        // Thread 0 is the main coroutine; its stack is `cur` while it runs.
        l.threads.push(ThreadObj { st: Exec::empty(), status: CoStatus::Running, mark: false, live: true });
        l.globals = l.alloc_table(Table::new());
        super::lib_base::open(&mut l);
        l
    }

    // ----- allocation -----

    pub(crate) fn alloc_table(&mut self, mut t: Table) -> TableId {
        t.acct = t.mem();
        t.dirty = false;
        self.mem += t.acct;
        match self.free_tables.pop() {
            Some(i) => {
                self.tables[i as usize] = t;
                TableId(i)
            }
            None => {
                self.tables.push(t);
                TableId((self.tables.len() - 1) as u32)
            }
        }
    }

    /// Brings the memory count up to date after a table changed size.
    #[inline]
    pub(crate) fn account_table(&mut self, t: TableId) {
        let tb = &mut self.tables[t.0 as usize];
        if tb.dirty {
            tb.dirty = false;
            let now = tb.mem();
            let before = tb.acct;
            tb.acct = now;
            self.mem = (self.mem + now).saturating_sub(before);
        }
    }

    pub(crate) fn alloc_func(&mut self, c: Closure) -> FuncId {
        self.mem += 64 + match &c {
            Closure::Lua { upvals, .. } => upvals.len() * 4,
            Closure::Native { upvals, .. } => upvals.len() * 16,
            _ => 0,
        };
        let o = FuncObj { c, mark: false };
        match self.free_funcs.pop() {
            Some(i) => {
                self.funcs[i as usize] = o;
                FuncId(i)
            }
            None => {
                self.funcs.push(o);
                FuncId((self.funcs.len() - 1) as u32)
            }
        }
    }

    pub(crate) fn alloc_upval(&mut self, v: UpVal) -> u32 {
        self.mem += 24;
        let o = UpObj { v, mark: false };
        match self.free_upvals.pop() {
            Some(i) => {
                self.upvals[i as usize] = o;
                i
            }
            None => {
                self.upvals.push(o);
                (self.upvals.len() - 1) as u32
            }
        }
    }

    pub(crate) fn alloc_thread(&mut self) -> ThreadId {
        self.mem += 1200;
        let o = ThreadObj { st: Exec::new(), status: CoStatus::Suspended, mark: false, live: true };
        match self.free_threads.pop() {
            Some(i) => {
                self.threads[i as usize] = o;
                ThreadId(i)
            }
            None => {
                self.threads.push(o);
                ThreadId((self.threads.len() - 1) as u32)
            }
        }
    }

    pub(crate) fn native(&mut self, f: NativeFn) -> Value {
        Value::Func(self.alloc_func(Closure::Native { f, upvals: Box::new([]) }))
    }

    pub(crate) fn native_with(&mut self, f: NativeFn, upvals: Vec<Value>) -> Value {
        Value::Func(self.alloc_func(Closure::Native { f, upvals: upvals.into_boxed_slice() }))
    }

    // ----- strings -----

    #[inline]
    pub(crate) fn intern(&mut self, s: &[u8]) -> LStr {
        let before = self.strs.bytes;
        let r = self.strs.intern(s);
        self.mem += self.strs.bytes - before;
        r
    }

    #[inline]
    pub(crate) fn intern_vec(&mut self, s: Vec<u8>) -> LStr {
        let before = self.strs.bytes;
        let r = self.strs.intern_vec(s);
        self.mem += self.strs.bytes - before;
        r
    }

    #[inline]
    pub(crate) fn intern_bytes(&mut self, s: Bytes) -> LStr {
        let before = self.strs.bytes;
        let r = self.strs.intern_bytes(s);
        self.mem += self.strs.bytes - before;
        r
    }

    #[inline]
    pub(crate) fn s(&self, s: LStr) -> &[u8] {
        self.strs.get(s)
    }

    // ----- tables -----

    #[inline]
    pub(crate) fn t(&self, t: TableId) -> &Table {
        &self.tables[t.0 as usize]
    }

    #[inline]
    pub(crate) fn tm(&mut self, t: TableId) -> &mut Table {
        &mut self.tables[t.0 as usize]
    }

    /// The metatable of any value.
    #[inline]
    pub(crate) fn metatable_of(&self, v: Value) -> Option<TableId> {
        match v {
            Value::Table(t) => self.tables[t.0 as usize].meta,
            Value::Str(_) => self.string_meta,
            _ => None,
        }
    }

    /// The metamethod `e` in metatable `mt`, with the absent-cache for the
    /// first five events.
    #[inline]
    pub(crate) fn fasttm(&mut self, mt: Option<TableId>, e: Tm) -> Value {
        let mt = match mt {
            Some(m) => m,
            None => return Value::Nil,
        };
        let name = self.names.tm[e as usize];
        let t = &mut self.tables[mt.0 as usize];
        let bit = 1u8 << (e as u8);
        if (e as u8) < 5 && t.flags & bit != 0 {
            return Value::Nil;
        }
        let v = t.get_str(name);
        if v.is_nil() && (e as u8) < 5 {
            t.flags |= bit;
        }
        v
    }

    /// The metamethod `e` of any value.
    #[inline]
    pub(crate) fn tm_of(&mut self, v: Value, e: Tm) -> Value {
        let mt = self.metatable_of(v);
        match mt {
            Some(m) => {
                let name = self.names.tm[e as usize];
                self.tables[m.0 as usize].get_str(name)
            }
            None => Value::Nil,
        }
    }

    // ----- upvalues -----

    #[inline]
    pub(crate) fn upval_get(&self, id: u32) -> Value {
        match self.upvals[id as usize].v {
            UpVal::Closed(v) => v,
            UpVal::Open { thread, idx } => {
                if thread == self.cur_thread {
                    self.cur.stack[idx as usize]
                } else {
                    self.threads[thread as usize].st.stack[idx as usize]
                }
            }
            UpVal::Free => Value::Nil,
        }
    }

    #[inline]
    pub(crate) fn upval_set(&mut self, id: u32, v: Value) {
        match self.upvals[id as usize].v {
            UpVal::Closed(_) => self.upvals[id as usize].v = UpVal::Closed(v),
            UpVal::Open { thread, idx } => {
                if thread == self.cur_thread {
                    self.cur.stack[idx as usize] = v;
                } else {
                    self.threads[thread as usize].st.stack[idx as usize] = v;
                }
            }
            UpVal::Free => {}
        }
    }

    /// The open upvalue for stack slot `idx` of the running coroutine,
    /// made if there is none yet.
    pub(crate) fn find_upval(&mut self, idx: usize) -> u32 {
        let mut pos = self.cur.open.len();
        while pos > 0 {
            let id = self.cur.open[pos - 1];
            if let UpVal::Open { idx: i, .. } = self.upvals[id as usize].v {
                if i as usize == idx {
                    return id;
                }
                if (i as usize) < idx {
                    break;
                }
            }
            pos -= 1;
        }
        let id = self.alloc_upval(UpVal::Open { thread: self.cur_thread, idx: idx as u32 });
        self.cur.open.insert(pos, id);
        id
    }

    /// Closes every open upvalue of the running coroutine at or above
    /// stack slot `level`.
    pub(crate) fn close_upvals(&mut self, level: usize) {
        while let Some(&id) = self.cur.open.last() {
            match self.upvals[id as usize].v {
                UpVal::Open { idx, .. } if idx as usize >= level => {
                    let v = self.cur.stack[idx as usize];
                    self.upvals[id as usize].v = UpVal::Closed(v);
                    self.cur.open.pop();
                }
                _ => break,
            }
        }
    }

    // ----- the collector -----

    /// Runs a full collection.
    pub fn collect_garbage(&mut self) {
        self.gc_runs += 1;
        self.gc_epoch = self.gc_epoch.wrapping_add(1);
        if self.gc_epoch == 0 {
            self.gc_epoch = 1;
        }
        let mut gray: Vec<Value> = Vec::new();
        let mut weak: Vec<TableId> = Vec::new();

        // Roots.
        self.mark_value(Value::Table(self.globals), &mut gray);
        if let Some(m) = self.string_meta {
            self.mark_value(Value::Table(m), &mut gray);
        }
        for i in 0..self.pins.len() {
            let v = self.pins[i];
            self.mark_value(v, &mut gray);
        }
        let names: Vec<LStr> = self
            .names
            .tm
            .iter()
            .chain(self.names.type_names.iter())
            .copied()
            .chain([self.names.tostring, self.names.metatable, self.names.n, self.names.empty, self.names.err, self.names.ok])
            .collect();
        for n in names {
            self.strs.mark(n);
        }
        if let Some((s, _)) = self.err_pos {
            self.strs.mark(s);
        }
        // The running coroutine's stack, then everything reachable.
        Self::clear_above(&mut self.cur);
        for i in 0..self.cur.stack.len() {
            let v = self.cur.stack[i];
            self.mark_value(v, &mut gray);
        }
        self.threads[self.cur_thread as usize].mark = true;
        // The main coroutine and any coroutine that is resuming another are
        // alive whatever points at them.
        for i in 0..self.threads.len() {
            if self.threads[i].live && (i == 0 || self.threads[i].status == CoStatus::Normal) {
                self.mark_value(Value::Thread(ThreadId(i as u32)), &mut gray);
            }
        }
        while let Some(v) = gray.pop() {
            self.traverse(v, &mut gray, &mut weak);
        }
        // Weak tables drop entries whose key or value did not survive.
        for t in weak {
            self.clear_weak(t);
        }
        self.sweep();
    }

    /// Nils the stack slots no frame can see, so stale values keep nothing
    /// alive and name nothing that was freed.
    fn clear_above(x: &mut Exec) {
        let mut lim = x.top;
        for ci in &x.ci {
            lim = lim.max(ci.top as usize);
        }
        let lim = lim.min(x.stack.len());
        for v in &mut x.stack[lim..] {
            *v = Value::Nil;
        }
    }

    #[inline]
    fn mark_value(&mut self, v: Value, gray: &mut Vec<Value>) {
        match v {
            Value::Str(s) => self.strs.mark(s),
            Value::Table(t) => {
                let tb = &mut self.tables[t.0 as usize];
                if !tb.mark {
                    tb.mark = true;
                    gray.push(v);
                }
            }
            Value::Func(f) => {
                let fo = &mut self.funcs[f.0 as usize];
                if !fo.mark {
                    fo.mark = true;
                    gray.push(v);
                }
            }
            Value::Thread(t) => {
                let th = &mut self.threads[t.0 as usize];
                if !th.mark {
                    th.mark = true;
                    gray.push(v);
                }
            }
            _ => {}
        }
    }

    fn mark_proto(&mut self, p: &Arc<Proto>) {
        if p.gc_epoch.swap(self.gc_epoch, Ordering::Relaxed) == self.gc_epoch {
            return;
        }
        self.strs.mark(p.source);
        for k in &p.k {
            if let Value::Str(s) = k {
                self.strs.mark(*s);
            }
        }
        for lv in &p.locvars {
            self.strs.mark(lv.name);
        }
        for u in &p.upvalues {
            self.strs.mark(*u);
        }
        for c in &p.p {
            self.mark_proto(c);
        }
    }

    fn traverse(&mut self, v: Value, gray: &mut Vec<Value>, weak: &mut Vec<TableId>) {
        match v {
            Value::Table(t) => {
                let meta = self.tables[t.0 as usize].meta;
                let mut weakk = false;
                let mut weakv = false;
                if let Some(m) = meta {
                    self.mark_value(Value::Table(m), gray);
                    let mode = self.tables[m.0 as usize].get_str(self.names.tm[Tm::Mode as usize]);
                    if let Value::Str(s) = mode {
                        let b = self.strs.get(s);
                        weakk = b.contains(&b'k');
                        weakv = b.contains(&b'v');
                    }
                }
                if weakk || weakv {
                    weak.push(t);
                }
                let n = self.tables[t.0 as usize].arr.len();
                if !weakv {
                    for i in 0..n {
                        let x = self.tables[t.0 as usize].arr[i];
                        self.mark_value(x, gray);
                    }
                }
                let n = self.tables[t.0 as usize].node.len();
                for i in 0..n {
                    let node = self.tables[t.0 as usize].node[i];
                    // A key stays even when its value is nil: `next` may
                    // still be asked to continue from it.
                    if !weakk || matches!(node.key, Value::Str(_)) {
                        self.mark_value(node.key, gray);
                    }
                    if !weakv || matches!(node.val, Value::Str(_)) {
                        self.mark_value(node.val, gray);
                    }
                }
                if let Some(order) = self.tables[t.0 as usize].order.take() {
                    for k in order.iter() {
                        self.mark_value(*k, gray);
                    }
                    self.tables[t.0 as usize].order = Some(order);
                }
            }
            Value::Func(f) => {
                let (proto, ups, nvals): (Option<Arc<Proto>>, Vec<u32>, Vec<Value>) = match &self.funcs[f.0 as usize].c {
                    Closure::Lua { proto, upvals } => (Some(proto.clone()), upvals.to_vec(), Vec::new()),
                    Closure::Native { upvals, .. } => (None, Vec::new(), upvals.to_vec()),
                    _ => (None, Vec::new(), Vec::new()),
                };
                if let Some(p) = proto {
                    self.mark_proto(&p);
                }
                for u in ups {
                    let uo = &mut self.upvals[u as usize];
                    if !uo.mark {
                        uo.mark = true;
                        if let UpVal::Closed(v) = uo.v {
                            self.mark_value(v, gray);
                        }
                    }
                }
                for v in nvals {
                    self.mark_value(v, gray);
                }
            }
            Value::Thread(t) => {
                if t.0 == self.cur_thread {
                    return;
                }
                Self::clear_above(&mut self.threads[t.0 as usize].st);
                let n = self.threads[t.0 as usize].st.stack.len();
                for i in 0..n {
                    let x = self.threads[t.0 as usize].st.stack[i];
                    self.mark_value(x, gray);
                }
            }
            _ => {}
        }
    }

    fn is_dead(&self, v: Value) -> bool {
        match v {
            Value::Table(t) => !self.tables[t.0 as usize].mark,
            Value::Func(f) => !self.funcs[f.0 as usize].mark,
            Value::Thread(t) => !self.threads[t.0 as usize].mark,
            _ => false,
        }
    }

    fn clear_weak(&mut self, t: TableId) {
        let n = self.tables[t.0 as usize].arr.len();
        for i in 0..n {
            if self.is_dead(self.tables[t.0 as usize].arr[i]) {
                self.tables[t.0 as usize].arr[i] = Value::Nil;
            }
        }
        let n = self.tables[t.0 as usize].node.len();
        for i in 0..n {
            let node = self.tables[t.0 as usize].node[i];
            if node.val.is_nil() {
                continue;
            }
            if self.is_dead(node.key) || self.is_dead(node.val) {
                self.tables[t.0 as usize].node[i].val = Value::Nil;
            }
        }
        // Keys of emptied nodes may name freed objects: keep them from
        // being mistaken for live ones.
        for i in 0..n {
            let node = self.tables[t.0 as usize].node[i];
            if node.val.is_nil() && self.is_dead(node.key) {
                self.tables[t.0 as usize].node[i].key = Value::LightUd(u32::MAX);
            }
        }
    }

    fn sweep(&mut self) {
        // A coroutine that dies with captured locals hands them over first.
        for i in 0..self.threads.len() {
            if self.threads[i].live && !self.threads[i].mark {
                let open = std::mem::take(&mut self.threads[i].st.open);
                for id in open {
                    if let UpVal::Open { idx, .. } = self.upvals[id as usize].v {
                        let v = self.threads[i].st.stack[idx as usize];
                        self.upvals[id as usize].v = UpVal::Closed(v);
                        // The value was on a dead stack, so nothing marked
                        // it; keep the upvalue's content alive by brute
                        // force: it is rare, and the next collection sorts
                        // it out.
                        self.revive(v);
                    }
                }
            }
        }
        self.strs.sweep();
        let mut mem = self.strs.bytes;
        for (i, t) in self.tables.iter_mut().enumerate() {
            if !t.live {
                continue;
            }
            if t.mark {
                t.mark = false;
                t.acct = t.mem();
                t.dirty = false;
                mem += t.acct;
            } else {
                *t = Table::new();
                t.live = false;
                self.free_tables.push(i as u32);
            }
        }
        for (i, f) in self.funcs.iter_mut().enumerate() {
            if matches!(f.c, Closure::Free) {
                continue;
            }
            if f.mark {
                f.mark = false;
                mem += 64;
            } else {
                f.c = Closure::Free;
                self.free_funcs.push(i as u32);
            }
        }
        for (i, u) in self.upvals.iter_mut().enumerate() {
            if matches!(u.v, UpVal::Free) {
                continue;
            }
            // An open upvalue belongs to a live stack even when no closure
            // was marked through it yet.
            if u.mark || matches!(u.v, UpVal::Open { .. }) {
                u.mark = false;
                mem += 24;
            } else {
                u.v = UpVal::Free;
                self.free_upvals.push(i as u32);
            }
        }
        for (i, t) in self.threads.iter_mut().enumerate() {
            if !t.live {
                continue;
            }
            if t.mark {
                t.mark = false;
                mem += 1200 + t.st.stack.len() * 16;
            } else {
                t.st = Exec::empty();
                t.live = false;
                t.status = CoStatus::Dead;
                self.free_threads.push(i as u32);
            }
        }
        // Open upvalues of the stacks that remain must be forgotten where
        // the upvalue itself was not kept; they all were (see above).
        self.mem = mem;
        self.gc_threshold = (mem * 2).max(GC_MIN_THRESHOLD);
        if let Some(lim) = self.mem_limit {
            self.gc_threshold = self.gc_threshold.min(lim.max(mem + 4096));
        }
    }

    /// Marks a value found too late for the normal mark phase, so the sweep
    /// in progress keeps it (and what it holds) for one more cycle.
    fn revive(&mut self, v: Value) {
        let mut gray = Vec::new();
        let mut weak = Vec::new();
        self.mark_value(v, &mut gray);
        while let Some(x) = gray.pop() {
            self.traverse(x, &mut gray, &mut weak);
        }
    }

    // ----- pins -----

    /// Keeps `v` alive until [`Lua::unpin`]; returns the handle to give
    /// back.
    pub fn pin(&mut self, v: Value) -> u32 {
        match self.free_pins.pop() {
            Some(i) => {
                self.pins[i as usize] = v;
                i
            }
            None => {
                self.pins.push(v);
                (self.pins.len() - 1) as u32
            }
        }
    }

    /// The value a pin holds.
    pub fn pinned(&self, pin: u32) -> Value {
        self.pins.get(pin as usize).copied().unwrap_or(Value::Nil)
    }

    pub fn unpin(&mut self, pin: u32) {
        if let Some(p) = self.pins.get_mut(pin as usize) {
            *p = Value::Nil;
            self.free_pins.push(pin);
        }
    }

    /// Counts of live objects: strings, tables, functions, coroutines.
    pub fn object_counts(&self) -> (usize, usize, usize, usize) {
        (
            self.strs.count(),
            self.tables.len() - self.free_tables.len(),
            self.funcs.len() - self.free_funcs.len(),
            self.threads.len() - self.free_threads.len(),
        )
    }
}
