//! A Lua 5.1 interpreter, written for Cachyon's scripting commands.
//!
//! It runs the language and the library set that Redis 8 gives a script:
//! the base functions, `string`, `table`, `math` (with Redis's own
//! `math.random`), `os.clock`, `coroutine`, `bit`, `struct`, `cjson` and
//! `cmsgpack`, inside a protected global table. Whatever a script can
//! observe is meant to be what real Lua 5.1 inside Redis shows it: error
//! messages with their `chunk:line:` positions, number formatting, and the
//! order in which `pairs` walks a table (see `table.rs`).
//!
//! This module is the interpreter only. It knows nothing about Redis
//! commands: `redis.call` and friends are *host functions* the embedder
//! registers.
//!
//! # Embedding
//!
//! ```
//! use bytes::Bytes;
//! use cachyon::lua::{Host, Lua, Value};
//!
//! struct Server;
//! impl Host for Server {
//!     fn call(&mut self, lua: &mut Lua, id: u32, args: &[Value], rets: &mut Vec<Value>) -> Result<(), Value> {
//!         match id {
//!             // redis.echo(s): give the argument back, sharing its bytes.
//!             0 => match args.first().and_then(|v| lua.to_bytes(*v)) {
//!                 Some(b) => rets.push(lua.new_string_bytes(b)),
//!                 None => return Err(lua.new_string(b"ERR wrong type")),
//!             },
//!             _ => {}
//!         }
//!         Ok(())
//!     }
//! }
//!
//! let mut lua = Lua::new();
//! // A table of host functions, installed as the global `redis`.
//! let redis = lua.new_table(0, 1);
//! let echo = lua.host_function(0);
//! lua.raw_set_str(redis, "echo", echo);
//! lua.set_global("redis", Value::Table(redis));
//!
//! // Compile once; pin the function so it survives collections.
//! let f = lua.load(b"return redis.echo(KEYS[1] .. ARGV[1])", b"@user_script").unwrap();
//! let pin = lua.pin(f);
//!
//! // Each run: set KEYS and ARGV, call, convert the results.
//! lua.set_keys_argv(&[Bytes::from_static(b"k")], &[Bytes::from_static(b"v")]);
//! let rets = lua.call(&mut Server, lua.pinned(pin), &[]).unwrap();
//! assert_eq!(lua.to_bytes(rets[0]).unwrap(), Bytes::from_static(b"kv"));
//! ```
//!
//! * [`Lua::new`] builds a state. It is `Send`, holds no thread-local
//!   state, and is meant to be kept and reused: one state serves any number
//!   of script runs.
//! * [`Lua::load`] compiles a chunk under a chunk name (`@user_script` shows
//!   as `user_script:LINE:` in messages, like the reference). The result is
//!   a function value; [`Lua::pin`] it to keep it across runs.
//! * [`Lua::call`] runs a function. A failure is a [`ScriptError`]: the
//!   error *value* (a script may raise a table), plus the chunk and line of
//!   the Lua function that raised it, which Redis appends to its replies.
//! * [`Lua::host_function`] makes a function value that, when called, hands
//!   control to [`Host::call`] with the id it was made with. The host gets
//!   `&mut Lua`, so it can read its arguments and build results (strings,
//!   tables) directly. Strings are byte strings held as [`bytes::Bytes`]:
//!   [`Lua::to_bytes`] and [`Lua::new_string_bytes`] pass them in and out
//!   without copying.
//! * [`Lua::set_hook`] makes the interpreter call [`Host::tick`] every N
//!   instructions; the host may let the script go on, raise an error in it,
//!   or abort it (a script cannot catch an abort). That is the tool for
//!   time limits and `SCRIPT KILL`.
//! * [`Lua::memory_used`] and [`Lua::set_memory_limit`] are the memory
//!   accounting: past the limit, allocation fails with Lua's "not enough
//!   memory" error.
//!
//! A [`Value`] is a small `Copy` handle. Values handed to or returned by
//! the calls above stay valid until the interpreter next runs code or
//! collects; to keep one longer, pin it.
//!
//! The interpreter recurses on the Rust stack where a built-in calls back
//! into Lua and in the parser (at most 200 levels between them, the
//! reference's own limit), in the pattern matcher (another 200) and when
//! a deeply nested reply is converted (1,000 levels). Run scripts on a
//! thread with a stack of [`STACK_NEEDED`] bytes: 4 MiB in an optimised
//! build, 16 MiB in a debug build. A thread with less can overflow its
//! stack, which Rust answers by ending the process.
//!
//! # Garbage
//!
//! See `state.rs`: arenas with a mark-and-sweep collector. No `unsafe`
//! anywhere in the module tree.

pub mod functions;
mod lex;
mod lib_base;
mod lib_bit;
mod lib_cjson;
mod lib_cmsgpack;
mod lib_coroutine;
mod lib_math;
mod lib_os;
mod lib_string;
mod lib_struct;
mod lib_table;
mod lpattern;
pub(crate) mod number;
mod opcode;
mod parse;
pub mod script;
mod state;
mod table;
mod value;
mod vm;

use bytes::Bytes;

pub use state::{HookAction, Host, Lua, NoHost};
pub use value::{FuncId, LStr, TableId, ThreadId, Value};

use state::Closure;
use table::Table;
use vm::{Ctl, Vm};

/// The stack, in bytes, that the thread running scripts should have.
///
/// The deepest nesting the interpreter allows was measured to use 0.7 MiB
/// of stack in an optimised build and 5.2 MiB in a debug build (on
/// AArch64; `tests/lua_stack.rs` measures it and checks that every such
/// script runs on a thread of this size). This is that with room to spare.
pub const STACK_NEEDED: usize = if cfg!(debug_assertions) { 16 << 20 } else { 4 << 20 };

/// The integer the reference makes of a script's number when it replies
/// with it: a C cast to `long long`. The number is truncated; what a NaN
/// or a number too large becomes is the processor's choice, and this gives
/// the choice of the architecture it is built for (see `number.rs`): on
/// AArch64 the nearest integer there is and 0 for a NaN, on x86-64 -2^63
/// for all of them.
pub fn reply_integer(n: f64) -> i64 {
    number::to_i64(n)
}

/// Why a script stopped.
#[derive(Debug, Clone)]
pub struct ScriptError {
    /// The error value: usually a string, but a script may raise anything.
    pub value: Value,
    /// The chunk name (as given to [`Lua::load`]) and line of the Lua
    /// function that raised the error, when there is one.
    pub position: Option<(Bytes, i32)>,
    /// The host aborted the script from its hook.
    pub aborted: bool,
}

impl Lua {
    /// Compiles `code`. `chunkname` is how messages name the chunk: with a
    /// leading `@` it reads as a file name. On a syntax error the message
    /// comes back as the `Err`.
    pub fn load(&mut self, code: &[u8], chunkname: &[u8]) -> Result<Value, Bytes> {
        self.load_at(code, chunkname, 0)
    }

    /// [`Lua::load`] for a chunk compiled from inside a running script,
    /// `depth` nested calls from built-ins down.
    pub(crate) fn load_at(&mut self, code: &[u8], chunkname: &[u8], depth: u32) -> Result<Value, Bytes> {
        let before = self.strs.bytes;
        let r = parse::compile(code, chunkname, &mut self.strs, depth);
        self.mem += self.strs.bytes.saturating_sub(before);
        match r {
            Ok(proto) => {
                let f = self.alloc_func(Closure::Lua { proto, upvals: Box::new([]) });
                Ok(Value::Func(f))
            }
            Err(msg) => Err(Bytes::from(msg)),
        }
    }

    /// Calls `f` with `args` and returns all its results.
    pub fn call(&mut self, host: &mut dyn Host, f: Value, args: &[Value]) -> Result<Vec<Value>, ScriptError> {
        // Whatever an earlier failed run left behind is dropped.
        self.reset_stack();
        let mut vm = Vm { l: self, host };
        vm.ensure_stack(args.len() + 1);
        let func = vm.l.cur.top;
        vm.push(f);
        for a in args {
            vm.push(*a);
        }
        let r = vm.call(func, -1);
        match r {
            Ok(()) => {
                let out = self.cur.stack[func..self.cur.top].to_vec();
                self.cur.top = func;
                Ok(out)
            }
            Err(ctl) => {
                let (value, aborted) = match ctl {
                    Ctl::Error(v) => (v, false),
                    Ctl::Abort(v) => (v, true),
                    Ctl::Yield => (Value::Nil, false),
                };
                let position = self.err_pos.map(|(s, line)| (self.strs.bytes_of(s).clone(), line));
                self.reset_stack();
                Err(ScriptError { value, position, aborted })
            }
        }
    }

    fn reset_stack(&mut self) {
        if self.cur_thread != 0 {
            // A coroutine was cut short: go back to the main stack.
            let cur = self.cur_thread as usize;
            std::mem::swap(&mut self.cur, &mut self.threads[cur].st);
            self.threads[cur].status = state::CoStatus::Dead;
            std::mem::swap(&mut self.cur, &mut self.threads[0].st);
            self.cur_thread = 0;
            for t in self.threads.iter_mut() {
                if t.status == state::CoStatus::Normal || t.status == state::CoStatus::Running {
                    t.status = state::CoStatus::Dead;
                }
            }
            self.threads[0].status = state::CoStatus::Running;
        }
        self.close_upvals(0);
        self.cur.ci.truncate(1);
        self.cur.top = 1;
        // The base frame's own slots are never cleared by the collector,
        // so what the last run left in them is dropped here.
        let n = self.cur.stack.len().min(2 + state::MIN_STACK);
        for v in &mut self.cur.stack[1..n] {
            *v = Value::Nil;
        }
        self.cur.n_ccalls = 0;
        self.cur.base_ccalls = 0;
        self.rust_depth = 0;
    }

    // ----- values -----

    /// A Lua string with these bytes (copied).
    pub fn new_string(&mut self, s: &[u8]) -> Value {
        Value::Str(self.intern(s))
    }

    /// A Lua string that shares `s` instead of copying it.
    pub fn new_string_bytes(&mut self, s: Bytes) -> Value {
        Value::Str(self.intern_bytes(s))
    }

    /// The bytes of a string value (a cheap, shared handle), or `None` for
    /// any other type.
    pub fn to_bytes(&self, v: Value) -> Option<Bytes> {
        match v {
            Value::Str(s) => Some(self.strs.bytes_of(s).clone()),
            _ => None,
        }
    }

    /// The bytes of a string value, borrowed.
    pub fn as_bytes(&self, v: Value) -> Option<&[u8]> {
        match v {
            Value::Str(s) => Some(self.strs.get(s)),
            _ => None,
        }
    }

    /// A new table with room for `narr` array slots and `nrec` other keys.
    pub fn new_table(&mut self, narr: usize, nrec: usize) -> TableId {
        self.alloc_table(Table::with_sizes(narr, nrec))
    }

    /// `t[k]` without metamethods.
    pub fn raw_get(&self, t: TableId, k: Value) -> Value {
        self.tables[t.0 as usize].get(k)
    }

    /// `t[i]` without metamethods.
    pub fn raw_geti(&self, t: TableId, i: i32) -> Value {
        self.tables[t.0 as usize].get_int(i)
    }

    /// `t[name]` without metamethods.
    pub fn raw_get_str(&mut self, t: TableId, name: &str) -> Value {
        let k = self.intern(name.as_bytes());
        self.tables[t.0 as usize].get_str(k)
    }

    /// `t[k] = v` without metamethods and regardless of read-only
    /// protection (the embedder is allowed to). False if `k` is nil or NaN.
    pub fn raw_set(&mut self, t: TableId, k: Value, v: Value) -> bool {
        let ok = self.tables[t.0 as usize].set(k, v).is_ok();
        self.account_table(t);
        ok
    }

    /// `t[i] = v`, as [`Lua::raw_set`].
    pub fn raw_seti(&mut self, t: TableId, i: i32, v: Value) {
        self.tables[t.0 as usize].set_int(i, v);
        self.account_table(t);
    }

    /// `t[name] = v`, as [`Lua::raw_set`].
    pub fn raw_set_str(&mut self, t: TableId, name: &str, v: Value) {
        let k = self.intern(name.as_bytes());
        self.tables[t.0 as usize].set_str(k, v);
        self.account_table(t);
    }

    /// `#t`.
    pub fn raw_len(&self, t: TableId) -> i32 {
        self.tables[t.0 as usize].len()
    }

    /// The entry after `k` in the table's own order (`Nil` starts), or
    /// `None` at the end or when `k` is not a key.
    pub fn next(&self, t: TableId, k: Value) -> Option<(Value, Value)> {
        self.tables[t.0 as usize].next(k).ok().flatten()
    }

    /// Makes a table refuse every store from scripts, raw or not.
    pub fn set_readonly(&mut self, t: TableId, readonly: bool) {
        self.tables[t.0 as usize].readonly = readonly;
    }

    /// Fixes the order `pairs` walks a table in to `keys`, whatever its
    /// layout. For read-only tables whose order must match a reference.
    pub fn set_iteration_order(&mut self, t: TableId, keys: &[&str]) {
        let order: Vec<Value> = keys.iter().map(|k| Value::Str(self.intern(k.as_bytes()))).collect();
        self.tables[t.0 as usize].order = Some(order.into_boxed_slice());
    }

    pub fn set_metatable(&mut self, t: TableId, mt: Option<TableId>) {
        self.tables[t.0 as usize].meta = mt;
    }

    /// The table of globals.
    pub fn globals(&self) -> TableId {
        self.globals
    }

    /// Sets a global, protection notwithstanding.
    pub fn set_global(&mut self, name: &str, v: Value) {
        let g = self.globals;
        self.raw_set_str(g, name, v);
    }

    pub fn get_global(&mut self, name: &str) -> Value {
        let g = self.globals;
        self.raw_get_str(g, name)
    }

    /// Replaces the globals `KEYS` and `ARGV` with fresh tables of these
    /// strings, sharing their bytes.
    pub fn set_keys_argv(&mut self, keys: &[Bytes], argv: &[Bytes]) {
        for (name, list) in [("KEYS", keys), ("ARGV", argv)] {
            let t = self.alloc_table(Table::new());
            for (i, b) in list.iter().enumerate() {
                let s = self.intern_bytes(b.clone());
                self.tables[t.0 as usize].set_int(i as i32 + 1, Value::Str(s));
            }
            self.account_table(t);
            self.set_global(name, Value::Table(t));
        }
    }

    /// A function value that calls [`Host::call`] with `id`.
    pub fn host_function(&mut self, id: u32) -> Value {
        Value::Func(self.alloc_func(Closure::Host { id }))
    }

    // ----- limits and accounting -----

    /// Calls [`Host::tick`] every `count` instructions; 0 turns it off.
    pub fn set_hook(&mut self, count: u32) {
        self.hook_count = count;
        self.hook_left = if count == 0 { i64::MAX } else { count as i64 };
    }

    /// Where each function on the running coroutine's call stack is, the
    /// base frame first: for a Lua function the index of its next
    /// instruction and the line of the one it is at, `None` for a
    /// built-in. For a [`Host::tick`] that has to tell when the script
    /// comes to another line, as Lua's line hook does.
    pub fn places(&self) -> Vec<Option<(u32, i32)>> {
        self.cur
            .ci
            .iter()
            .map(|ci| {
                if !ci.is_lua {
                    return None;
                }
                let Value::Func(f) = self.cur.stack[ci.func as usize] else {
                    return None;
                };
                match &self.funcs[f.0 as usize].c {
                    Closure::Lua { proto, .. } => {
                        let at = (ci.savedpc as usize).saturating_sub(1);
                        Some((ci.savedpc, proto.lineinfo.get(at).copied().unwrap_or(0)))
                    }
                    _ => None,
                }
            })
            .collect()
    }

    /// Bytes the interpreter holds, as it accounts them (strings, tables,
    /// functions, coroutine stacks). Exact after a collection, an
    /// overestimate between two.
    pub fn memory_used(&self) -> usize {
        self.mem
    }

    /// Makes allocations past `limit` bytes fail with "not enough memory".
    pub fn set_memory_limit(&mut self, limit: Option<usize>) {
        self.mem_limit = limit;
        if let Some(l) = limit {
            self.gc_threshold = self.gc_threshold.min(l);
        }
    }

    /// Collects at every safe point. Slow; for testing the collector.
    pub fn set_gc_stress(&mut self, on: bool) {
        self.gc_stress = on;
    }

    /// Collections run so far.
    pub fn gc_runs(&self) -> u64 {
        self.gc_runs
    }

    /// Seeds `math.random` the way `math.randomseed(seed)` does.
    pub fn seed_random(&mut self, seed: i32) {
        self.rng.seed(seed);
    }

    /// The 48-bit state of `math.random`'s generator, to save or share.
    pub fn random_state(&self) -> u64 {
        self.rng.x
    }

    pub fn set_random_state(&mut self, x: u64) {
        self.rng.x = x & 0xFFFF_FFFF_FFFF;
    }

    /// What `tostring(v)` gives, without consulting `__tostring`.
    pub fn display(&mut self, v: Value) -> Bytes {
        let mut host = NoHost;
        let mut vm = Vm { l: self, host: &mut host };
        let s = vm.tostring_basic(v);
        self.strs.bytes_of(s).clone()
    }
}
