//! What `FUNCTION` and `FCALL` need around the interpreter: libraries of
//! functions. A library is a text that begins with `#!lua name=<name>` and
//! registers its functions when it is loaded, with
//! `redis.register_function`; a function is called by its name with keys
//! and arguments, as `EVAL` calls a script.
//!
//! The functions have an interpreter of their own, which shares nothing
//! with the one of `EVAL`'s scripts, and nothing here touches the server:
//! as in [`super::script`], a command a function calls is handed to a host
//! the caller gives.
//!
//! ```
//! use cachyon::lua::functions::FunctionEnv;
//! use cachyon::lua::script::ScriptHost;
//! use cachyon::resp::Resp;
//!
//! struct Nothing;
//! impl ScriptHost for Nothing {
//!     fn command(&mut self, _: &[bytes::Bytes], _: bool) -> Resp {
//!         Resp::Null
//!     }
//! }
//!
//! let mut env = FunctionEnv::new();
//! let code = b"#!lua name=mylib\nredis.register_function('hello', function(keys, args) return args[1] end)";
//! assert_eq!(&env.load(code, false, None).unwrap()[..], b"mylib");
//! let args = [bytes::Bytes::from_static(b"world")];
//! let reply = env.call(b"HELLO", &[], &args, false, &mut Nothing);
//! assert_eq!(reply, Some(Resp::Bulk(bytes::Bytes::from_static(b"world"))));
//! ```

use std::collections::{BTreeMap, HashMap};
use std::sync::atomic::AtomicBool;
use std::time::{Duration, Instant};

use bytes::Bytes;

use super::script::{
    error_message, error_reply, error_table, lua_to_resp, one_line, redis_table, Flags, Limits, Run, ScriptHost,
    FLAG_NAMES,
};
use super::{lib_base, Lua, TableId, Value};
use crate::resp::Resp;

/// The order the reference's `pairs` walks the `redis` table of a function
/// in: that of a script's, without what only `EVAL` has.
const REDIS_ORDER: &[&str] = &[
    "log", "LOG_WARNING", "error_reply", "REPL_AOF", "call", "REPL_ALL", "REDIS_VERSION_NUM", "REPL_SLAVE", "pcall",
    "LOG_NOTICE", "set_repl", "LOG_DEBUG", "sha1hex", "REDIS_VERSION", "status_reply", "REPL_REPLICA", "setresp",
    "acl_check_cmd", "LOG_VERBOSE", "REPL_NONE",
];

/// The `redis` table of a library while it loads: it can register
/// functions and log, and nothing else.
const LOADING_REDIS: &[&str] = &[
    "register_function", "log", "LOG_DEBUG", "LOG_VERBOSE", "LOG_NOTICE", "LOG_WARNING", "REDIS_VERSION",
    "REDIS_VERSION_NUM",
];

/// The order the reference's `pairs` walks the globals of a function in:
/// those of a script, without `KEYS`, `ARGV` and the error handler.
const GLOBAL_ORDER: &[&str] = &[
    "string", "xpcall", "tostring", "_VERSION", "os", "unpack", "setmetatable", "next", "assert", "tonumber",
    "rawequal", "collectgarbage", "struct", "getmetatable", "_G", "cjson", "math", "pcall", "redis", "type", "bit",
    "cmsgpack", "select", "rawset", "rawget", "loadstring", "gcinfo", "coroutine", "table", "pairs", "ipairs",
    "error", "load",
];

/// What the reference says of a name, a library's or a function's, that is
/// not one.
const NAME_RULE: &str =
    "Library names can only contain letters, numbers, or underscores(_) and must be at least one character long";

/// What a library that takes too long to load is stopped with.
const LOAD_TIMEOUT: &str = "FUNCTION LOAD timeout";

/// The chunk name of every library, which the reference's messages show.
const CHUNK: &[u8] = b"@user_function";

/// No function is killed through this module: the host is asked.
static NEVER: AtomicBool = AtomicBool::new(false);

/// A function of a library.
pub struct Function {
    /// Its name, as the library spelled it.
    pub name: Bytes,
    pub description: Option<Bytes>,
    /// What it said it may do; `shebang` is always set, since a function
    /// is always run by its flags.
    pub flags: Flags,
    /// The pin that holds its callback.
    pin: u32,
}

impl Function {
    /// The names of its flags, in the reference's order.
    pub fn flag_names(&self) -> Vec<&'static str> {
        FLAG_NAMES
            .iter()
            .filter(|(_, bit)| if *bit == 0 { self.flags.no_writes } else { self.flags.others & bit != 0 })
            .map(|(name, _)| *name)
            .collect()
    }
}

/// A library: its name, the text it was loaded from, and its functions in
/// the order it registered them.
pub struct Library {
    pub name: Bytes,
    pub code: Bytes,
    pub functions: Vec<Function>,
}

/// A function a library registered while it was loading.
pub(super) struct Registered {
    name: Bytes,
    description: Option<Bytes>,
    flags: Flags,
    pin: u32,
}

/// A library that has been run and is not yet kept.
struct Loaded {
    name: Bytes,
    code: Bytes,
    functions: Vec<Registered>,
}

/// What `FUNCTION RESTORE` does about the libraries there are.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Restore {
    /// Forgets them all.
    Flush,
    /// Keeps them, and refuses a dump that has one of them.
    Append,
    /// Keeps them, but for those the dump has too.
    Replace,
}

fn function_exists(name: &[u8]) -> Resp {
    Resp::Error(Bytes::from(format!("ERR Function {} already exists", String::from_utf8_lossy(name))))
}

/// What the first line of a library says.
struct Metadata {
    /// The engine, as written after `#!`.
    engine: Bytes,
    name: Bytes,
    /// Where what is compiled begins: at the end of the first line, so
    /// that the lines keep their numbers.
    body: usize,
}

/// Whether `name` may name a library or a function.
fn valid_name(name: &[u8]) -> bool {
    !name.is_empty() && name.iter().all(|b| b.is_ascii_alphanumeric() || *b == b'_')
}

/// Function names are found whatever their case.
fn folded(name: &[u8]) -> Vec<u8> {
    name.to_ascii_lowercase()
}

/// The first line of a library, checked as the reference checks it. The
/// error is the reference's, without its `ERR `.
fn metadata(code: &[u8]) -> Result<Metadata, String> {
    if !code.starts_with(b"#!") {
        return Err("Missing library metadata".to_string());
    }
    // The reference reads the library as a C string here.
    let text = match code.iter().position(|&b| b == 0) {
        Some(nul) => &code[..nul],
        None => code,
    };
    let invalid = || "Invalid library metadata".to_string();
    let end = text.iter().position(|&b| b == b'\n').ok_or_else(invalid)?;
    let parts = match crate::resp::split_inline(&text[..end]) {
        Ok(parts) if !parts.is_empty() => parts,
        _ => return Err(invalid()),
    };
    let engine = parts[0].slice(2.min(parts[0].len())..);
    let mut name = None;
    for part in &parts[1..] {
        if part.len() >= 5 && part[..5].eq_ignore_ascii_case(b"name=") {
            if name.is_some() {
                return Err("Invalid metadata value, name argument was given multiple times".to_string());
            }
            name = Some(part.slice(5..));
            continue;
        }
        return Err(format!("Invalid metadata value given: {}", String::from_utf8_lossy(part)));
    }
    let name = name.ok_or_else(|| "Library name was not given".to_string())?;
    Ok(Metadata { engine, name, body: end })
}

/// A string as the reference's C interface sees one: a string, or a
/// number, which is then read as its text.
fn text_of(lua: &mut Lua, v: Value) -> Option<Bytes> {
    match v {
        Value::Str(_) => lua.to_bytes(v),
        Value::Num(_) => Some(lua.display(v)),
        _ => None,
    }
}

/// The flags of a function, from the table a library gave: its entries
/// from the first on, up to the first that is nil.
fn read_flags(lua: &mut Lua, table: TableId) -> Option<Flags> {
    let mut flags = Flags { shebang: true, ..Flags::default() };
    let mut i = 1;
    loop {
        let entry = lua.raw_geti(table, i);
        if entry.is_nil() {
            return Some(flags);
        }
        let name = text_of(lua, entry)?;
        match FLAG_NAMES.iter().find(|(known, _)| known.as_bytes().eq_ignore_ascii_case(&name)) {
            Some((_, 0)) => flags.no_writes = true,
            Some((_, bit)) => flags.others |= bit,
            None => return None,
        }
        i += 1;
    }
}

/// `redis.register_function`, called by a library that is loading: either
/// `(name, callback)` or one table of named arguments (`function_name`,
/// `callback`, `description`, `flags`). The errors are the reference's. A
/// name the library has registered already, in any case, is registered
/// anew: the last one is the function.
pub(super) fn register(lua: &mut Lua, args: &[Value], registered: &mut Vec<Registered>) -> Result<(), Value> {
    fn fail<T>(lua: &mut Lua, text: &str) -> Result<T, Value> {
        Err(error_table(lua, format!("ERR {text}").as_bytes()))
    }
    let mut name = None;
    let mut callback = None;
    let mut description = None;
    let mut flags = Flags { shebang: true, ..Flags::default() };
    match args {
        [Value::Table(named)] => {
            let mut key = Value::Nil;
            while let Some((k, v)) = lua.next(*named, key) {
                key = k;
                let Some(field) = text_of(lua, k) else {
                    return fail(lua, "named argument key given to redis.register_function is not a string");
                };
                let is = |known: &str| field.eq_ignore_ascii_case(known.as_bytes());
                if is("function_name") {
                    match text_of(lua, v) {
                        Some(text) => name = Some(text),
                        None => {
                            return fail(lua, "function_name argument given to redis.register_function must be a string")
                        }
                    }
                } else if is("description") {
                    match text_of(lua, v) {
                        Some(text) => description = Some(text),
                        None => {
                            return fail(lua, "description argument given to redis.register_function must be a string")
                        }
                    }
                } else if is("callback") {
                    match v {
                        Value::Func(_) => callback = Some(v),
                        _ => return fail(lua, "callback argument given to redis.register_function must be a function"),
                    }
                } else if is("flags") {
                    let Value::Table(given) = v else {
                        return fail(
                            lua,
                            "flags argument to redis.register_function must be a table representing function flags",
                        );
                    };
                    match read_flags(lua, given) {
                        Some(read) => flags = read,
                        None => return fail(lua, "unknown flag given"),
                    }
                } else {
                    return fail(lua, "unknown argument given to redis.register_function");
                }
            }
            if name.is_none() {
                return fail(lua, "redis.register_function must get a function name argument");
            }
            if callback.is_none() {
                return fail(lua, "redis.register_function must get a callback argument");
            }
        }
        [_] => {
            return fail(
                lua,
                "calling redis.register_function with a single argument is only applicable to Lua table \
                 (representing named arguments).",
            )
        }
        [first, second] => {
            match text_of(lua, *first) {
                Some(text) => name = Some(text),
                None => return fail(lua, "first argument to redis.register_function must be a string"),
            }
            match second {
                Value::Func(_) => callback = Some(*second),
                _ => return fail(lua, "second argument to redis.register_function must be a function"),
            }
        }
        _ => return fail(lua, "wrong number of arguments to redis.register_function"),
    }
    let (Some(name), Some(callback)) = (name, callback) else {
        return fail(lua, "wrong number of arguments to redis.register_function");
    };
    if !valid_name(&name) {
        return fail(lua, NAME_RULE);
    }
    // Held from here on: nothing else keeps the callback from the collector.
    let pin = lua.pin(callback);
    let function = Registered { name, description, flags, pin };
    match registered.iter_mut().find(|known| known.name.eq_ignore_ascii_case(&function.name)) {
        Some(known) => {
            lua.unpin(known.pin);
            *known = function;
        }
        None => registered.push(function),
    }
    Ok(())
}

/// A host for a library that is loading: it can call no command, since it
/// has no `redis.call` to call one with.
struct Loading;

impl ScriptHost for Loading {
    fn command(&mut self, _args: &[Bytes], _resp3: bool) -> Resp {
        Resp::error("ERR This Redis command is not allowed from script")
    }
}

/// One interpreter with the libraries loaded into it. It is meant to be
/// kept: a library is compiled and run once, when it is loaded, and what
/// its functions keep between calls (their upvalues) lives as long as it
/// does.
pub struct FunctionEnv {
    lua: Lua,
    libraries: BTreeMap<Bytes, Library>,
    /// The library of each function, by the function's name in lower case.
    owners: HashMap<Vec<u8>, Bytes>,
    limits: Limits,
    /// The pins of the two tables of globals: the one functions run with,
    /// and the one a library sees while it loads.
    globals: u32,
    loading: u32,
}

impl Default for FunctionEnv {
    fn default() -> FunctionEnv {
        FunctionEnv::new()
    }
}

impl FunctionEnv {
    /// A fresh interpreter with the sandbox, the `redis` table of
    /// functions and no library.
    pub fn new() -> FunctionEnv {
        let mut lua = Lua::new();
        let globals = lua.globals();
        // What only a script of `EVAL` has.
        for name in ["KEYS", "ARGV", "__redis__err__handler"] {
            lua.set_global(name, Value::Nil);
        }
        let redis = redis_table(&mut lua, REDIS_ORDER);
        lua.set_global("redis", Value::Table(redis));
        lua.set_iteration_order(globals, GLOBAL_ORDER);

        // While a library loads its globals are these: `redis`, with what
        // registers functions and what logs. Anything else is a global
        // that does not exist, the libraries of the language included.
        let api = redis_table(&mut lua, LOADING_REDIS);
        lib_base::guard(&mut lua, api);
        let loading = lua.new_table(0, 1);
        lua.raw_set_str(loading, "redis", Value::Table(api));
        lib_base::guard(&mut lua, loading);

        FunctionEnv {
            globals: lua.pin(Value::Table(globals)),
            loading: lua.pin(Value::Table(loading)),
            lua,
            libraries: BTreeMap::new(),
            owners: HashMap::new(),
            limits: Limits::default(),
        }
    }

    /// Sets what a function may use from now on. The time limit is not
    /// kept: a function runs until it ends or its host says it is killed.
    pub fn set_limits(&mut self, limits: Limits) {
        self.lua.set_memory_limit(limits.memory);
        self.lua.set_hook(limits.check_every.unwrap_or(0));
        self.limits = limits;
    }

    /// Bytes the interpreter holds.
    pub fn used_memory(&self) -> usize {
        self.lua.memory_used()
    }

    /// The libraries, in the order of their names.
    pub fn libraries(&self) -> impl Iterator<Item = &Library> {
        self.libraries.values()
    }

    /// How many libraries there are, and how many functions in all.
    pub fn counts(&self) -> (usize, usize) {
        (self.libraries.len(), self.owners.len())
    }

    /// The function called `name`, in any case.
    pub fn function(&self, name: &[u8]) -> Option<&Function> {
        let library = self.libraries.get(self.owners.get(&folded(name))?)?;
        library.functions.iter().find(|function| function.name.eq_ignore_ascii_case(name))
    }

    /// Loads a library (`FUNCTION LOAD`): compiles `code`, runs it so that
    /// it registers its functions, and keeps them. Gives the library's
    /// name, or the reply to send. With `replace` a library of that name
    /// that is already loaded is replaced; one that fails to load leaves
    /// everything as it was, the library it was to replace included.
    ///
    /// A library that has not finished running after `timeout` is stopped
    /// and not loaded, if the instructions are counted (see
    /// [`Limits::check_every`]).
    pub fn load(&mut self, code: &[u8], replace: bool, timeout: Option<Duration>) -> Result<Bytes, Resp> {
        let loaded = self.prepare(code, timeout, &|env: &FunctionEnv, name: &[u8]| {
            env.libraries.contains_key(name) && !replace
        })?;
        // A function's name is its own among all the libraries, but for
        // the library this one replaces.
        let taken = loaded.functions.iter().find(|function| {
            self.owners.get(&folded(&function.name)).is_some_and(|owner| *owner != loaded.name)
        });
        if let Some(function) = taken {
            let reply = function_exists(&function.name);
            self.forget(&loaded.functions);
            return Err(reply);
        }
        Ok(self.install(loaded))
    }

    /// Loads the libraries of a dump (`FUNCTION RESTORE`), all of them or
    /// none: `codes` are their texts. [`Restore::Flush`] forgets the
    /// libraries there were, [`Restore::Append`] refuses a dump with a
    /// library that is loaded already, and [`Restore::Replace`] replaces
    /// that one; a function's name must be free in every case.
    pub fn restore(&mut self, codes: &[Bytes], policy: Restore, timeout: Option<Duration>) -> Result<(), Resp> {
        if policy == Restore::Flush {
            // Into an interpreter of its own, which takes the place of this
            // one if every library loads.
            let mut fresh = FunctionEnv::new();
            fresh.set_limits(self.limits.clone());
            fresh.restore(codes, Restore::Append, timeout)?;
            *self = fresh;
            return Ok(());
        }
        // The dump first, as if nothing else were loaded: that is how the
        // reference reads one, and what its errors are about.
        let mut dumped: Vec<Loaded> = Vec::new();
        let mut failure = None;
        for code in codes {
            let known = |_: &FunctionEnv, name: &[u8]| dumped.iter().any(|library| library.name == name);
            let loaded = match self.prepare(code, timeout, &known) {
                Ok(loaded) => loaded,
                Err(reply) => {
                    failure = Some(reply);
                    break;
                }
            };
            let twice = loaded.functions.iter().find(|function| {
                dumped.iter().flat_map(|library| &library.functions).any(|other| other.name.eq_ignore_ascii_case(&function.name))
            });
            if let Some(function) = twice {
                failure = Some(function_exists(&function.name));
            }
            dumped.push(loaded);
            if failure.is_some() {
                break;
            }
        }
        // Then against what is loaded.
        if failure.is_none() && policy == Restore::Append {
            if let Some(library) = dumped.iter().find(|library| self.libraries.contains_key(&library.name)) {
                let text = format!("ERR Library {} already exists", String::from_utf8_lossy(&library.name));
                failure = Some(Resp::Error(Bytes::from(text)));
            }
        }
        if failure.is_none() {
            // A library of the dump takes the place of its namesake, whose
            // functions are then no longer in the way.
            let taken = dumped.iter().flat_map(|library| &library.functions).find(|function| {
                self.owners
                    .get(&folded(&function.name))
                    .is_some_and(|owner| !dumped.iter().any(|library| library.name == *owner))
            });
            failure = taken.map(|function| function_exists(&function.name));
        }
        if let Some(reply) = failure {
            for library in &dumped {
                self.forget(&library.functions);
            }
            return Err(reply);
        }
        for library in dumped {
            self.install(library);
        }
        Ok(())
    }

    /// Compiles and runs a library without keeping it: what it would be.
    /// `known` says whether a library of its name stands in its way.
    fn prepare(
        &mut self,
        code: &[u8],
        timeout: Option<Duration>,
        known: &dyn Fn(&FunctionEnv, &[u8]) -> bool,
    ) -> Result<Loaded, Resp> {
        let error = |text: &str| Resp::Error(one_line(format!("ERR {text}").as_bytes()));
        let meta = metadata(code).map_err(|text| error(&text))?;
        if !valid_name(&meta.name) {
            return Err(error(NAME_RULE));
        }
        if !meta.engine.eq_ignore_ascii_case(b"lua") {
            return Err(error(&format!("Engine '{}' not found", String::from_utf8_lossy(&meta.engine))));
        }
        if known(self, &meta.name) {
            return Err(error(&format!("Library '{}' already exists", String::from_utf8_lossy(&meta.name))));
        }
        let chunk = match self.lua.load(&code[meta.body..], CHUNK) {
            Ok(chunk) => chunk,
            Err(message) => {
                let mut text = b"ERR Error compiling function: ".to_vec();
                text.extend_from_slice(&message);
                return Err(Resp::Error(one_line(&text)));
            }
        };

        let mut registered = Vec::new();
        let mut host = Loading;
        let mut run = Run::new(&mut host, &NEVER);
        run.deadline = timeout.map(|timeout| Instant::now() + timeout);
        run.late = LOAD_TIMEOUT;
        run.registering = Some(&mut registered);
        let Value::Table(globals) = self.lua.pinned(self.globals) else { unreachable!("the globals are pinned") };
        let Value::Table(loading) = self.lua.pinned(self.loading) else { unreachable!("the globals are pinned") };
        self.lua.globals = loading;
        let ran = self.lua.call(&mut run, chunk, &[]);
        self.lua.globals = globals;

        if let Err(raised) = ran {
            self.forget(&registered);
            let mut text = b"ERR Error registering functions: ".to_vec();
            if raised.aborted {
                // Stopped from outside: it took too long.
                text.extend_from_slice(b"ERR ");
                text.extend_from_slice(&self.lua.display(raised.value));
            } else {
                text.extend_from_slice(&error_message(&mut self.lua, &raised));
            }
            return Err(Resp::Error(one_line(&text)));
        }
        if registered.is_empty() {
            return Err(error("No functions registered"));
        }
        Ok(Loaded { name: meta.name, code: Bytes::copy_from_slice(code), functions: registered })
    }

    /// Lets go of the callbacks of functions that are not to be kept.
    fn forget(&mut self, functions: &[Registered]) {
        for function in functions {
            self.lua.unpin(function.pin);
        }
    }

    /// Keeps a library, in the place of the one of its name if there is
    /// one. Gives its name.
    fn install(&mut self, loaded: Loaded) -> Bytes {
        self.delete(&loaded.name);
        let functions: Vec<Function> = loaded
            .functions
            .into_iter()
            .map(|Registered { name, description, flags, pin }| Function { name, description, flags, pin })
            .collect();
        for function in &functions {
            self.owners.insert(folded(&function.name), loaded.name.clone());
        }
        let library = Library { name: loaded.name.clone(), code: loaded.code, functions };
        self.libraries.insert(loaded.name.clone(), library);
        loaded.name
    }

    /// The name `code` gives its library, if its first line is one a
    /// library may begin with.
    pub fn name_of(code: &[u8]) -> Option<Bytes> {
        metadata(code).ok().map(|meta| meta.name)
    }

    /// Forgets the library `name` (`FUNCTION DELETE`); `false` if there is
    /// none.
    pub fn delete(&mut self, name: &[u8]) -> bool {
        let Some(library) = self.libraries.remove(name) else {
            return false;
        };
        for function in &library.functions {
            self.owners.remove(&folded(&function.name));
            // Its callback is garbage from here on, and the next
            // collection takes it.
            self.lua.unpin(function.pin);
        }
        true
    }

    /// Forgets every library (`FUNCTION FLUSH`), and with them whatever
    /// their functions kept: the interpreter is a new one.
    pub fn flush(&mut self) {
        let limits = self.limits.clone();
        *self = FunctionEnv::new();
        self.set_limits(limits);
    }

    /// Calls the function `name` (`FCALL`) with its keys and arguments,
    /// each as a table. `resp3` says which protocol the caller speaks;
    /// `host` runs the commands the function calls and is asked whether
    /// the function has been killed. `None` when there is no such
    /// function.
    pub fn call(&mut self, name: &[u8], keys: &[Bytes], args: &[Bytes], resp3: bool, host: &mut dyn ScriptHost) -> Option<Resp> {
        let function = self.function(name)?;
        let (label, callback) = (function.name.clone(), self.lua.pinned(function.pin));
        let mut tables = [Value::Nil; 2];
        for (table, list) in tables.iter_mut().zip([keys, args]) {
            let t = self.lua.new_table(list.len(), 0);
            for (i, text) in list.iter().enumerate() {
                let text = self.lua.new_string_bytes(text.clone());
                self.lua.raw_seti(t, i as i32 + 1, text);
            }
            *table = Value::Table(t);
        }
        let mut run = Run::new(host, &NEVER);
        let result = self.lua.call(&mut run, callback, &tables);
        let function3 = run.resp3;
        if run.killed.is_some() {
            // The kill made the hook run before every instruction.
            self.lua.set_hook(self.limits.check_every.unwrap_or(0));
        }
        Some(match result {
            Ok(values) => {
                let v = values.first().copied().unwrap_or(Value::Nil);
                match lua_to_resp(&mut self.lua, v, function3, resp3, 0) {
                    Ok(reply) | Err(reply) => reply,
                }
            }
            Err(raised) => error_reply(&mut self.lua, &label, &raised),
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    struct Nothing;
    impl ScriptHost for Nothing {
        fn command(&mut self, _: &[Bytes], _: bool) -> Resp {
            Resp::Null
        }
    }

    fn text(reply: &Resp) -> String {
        match reply {
            Resp::Error(text) | Resp::Bulk(text) | Resp::Simple(text) => String::from_utf8_lossy(text).into_owned(),
            other => format!("{other:?}"),
        }
    }

    fn loaded(env: &mut FunctionEnv, code: &str) -> String {
        match env.load(code.as_bytes(), false, None) {
            Ok(name) => String::from_utf8_lossy(&name).into_owned(),
            Err(reply) => text(&reply),
        }
    }

    #[test]
    fn the_first_line_is_checked_in_the_references_order() {
        let mut env = FunctionEnv::new();
        let cases = [
            ("return 1", "ERR Missing library metadata"),
            ("#!lua name=x", "ERR Invalid library metadata"),
            ("#!lua\nx", "ERR Library name was not given"),
            ("#!python\nx", "ERR Library name was not given"),
            ("#!python name=bad-name\nx", &format!("ERR {NAME_RULE}")),
            ("#!python name=ok\nx", "ERR Engine 'python' not found"),
            ("#! name=x\nx", "ERR Engine '' not found"),
            ("#!lua name=x name=y\nx", "ERR Invalid metadata value, name argument was given multiple times"),
            ("#!lua foo=1 name=x\nx", "ERR Invalid metadata value given: foo=1"),
            ("#!lua name=\"x\nx", "ERR Invalid library metadata"),
            ("#!lua name=ok\n+", "ERR Error compiling function: user_function:2: unexpected symbol near '+'"),
            ("#!lua name=ok\nlocal x = 1", "ERR No functions registered"),
        ];
        for (code, expected) in cases {
            assert_eq!(loaded(&mut env, code), expected, "{code:?}");
        }
        assert_eq!(env.counts(), (0, 0));
        assert_eq!(loaded(&mut env, "#!LUA NAME=a 'name2'\nx"), "ERR Invalid metadata value given: name2");
        assert_eq!(loaded(&mut env, "#!LUA NAME=a \r\nredis.register_function('f', function() end)"), "a");
    }

    #[test]
    fn a_library_that_loads_sees_only_what_registers_functions() {
        let mut env = FunctionEnv::new();
        let prefix = "ERR Error registering functions: ERR user_function:2: ";
        for (body, missing) in [("local x = pairs", "pairs"), ("local x = redis.call", "call"), ("local x = _G", "_G")] {
            let code = format!("#!lua name=l\n{body}");
            let expected = format!("{prefix}Script attempted to access nonexistent global variable '{missing}'");
            assert_eq!(loaded(&mut env, &code), expected);
        }
        for body in ["x = 1", "redis = 1", "redis.x = 1"] {
            let code = format!("#!lua name=l\n{body}");
            assert_eq!(loaded(&mut env, &code), format!("{prefix}Attempt to modify a readonly table"));
        }
        // And afterwards the functions see what a script sees.
        let code = "#!lua name=l\nlocal reg = redis.register_function\n\
                    reg('globals', function() return {type(pairs), type(redis.call), type(redis.register_function)} end)\n\
                    reg('again', function() return reg('late', function() end) end)";
        assert_eq!(loaded(&mut env, code), "l");
        let reply = env.call(b"globals", &[], &[], false, &mut Nothing).unwrap();
        let Resp::Array(types) = reply else { panic!("{reply:?}") };
        assert_eq!(types.iter().map(text).collect::<Vec<_>>(), ["function", "function", "nil"]);
        let reply = env.call(b"again", &[], &[], false, &mut Nothing).unwrap();
        assert_eq!(
            text(&reply),
            "ERR redis.register_function can only be called on FUNCTION LOAD command script: again, on @user_function:4."
        );
    }

    #[test]
    fn a_name_is_registered_once_whatever_its_case_and_the_last_wins() {
        let mut env = FunctionEnv::new();
        let code = "#!lua name=l\nredis.register_function('Fn', function() return 1 end)\n\
                    redis.register_function{function_name='fn', callback=function() return 2 end, flags={'NO-WRITES'}}";
        assert_eq!(loaded(&mut env, code), "l");
        assert_eq!(env.counts(), (1, 1));
        let function = env.function(b"FN").unwrap();
        assert_eq!((&function.name[..], function.flag_names()), (&b"fn"[..], vec!["no-writes"]));
        assert_eq!(env.call(b"FN", &[], &[], false, &mut Nothing), Some(Resp::Integer(2)));

        // Taken by another library, and a library that fails changes nothing.
        let other = "#!lua name=other\nredis.register_function('free', function() end)\n\
                     redis.register_function('FN', function() end)";
        assert_eq!(loaded(&mut env, other), "ERR Function FN already exists");
        assert!(env.function(b"free").is_none());
        assert_eq!(loaded(&mut env, code), "ERR Library 'l' already exists");
        // Replaced by itself with other functions: the old ones are gone.
        let replaced = env.load(b"#!lua name=l\nredis.register_function('new', function() return 3 end)", true, None);
        assert_eq!(replaced.unwrap(), "l");
        assert!(env.function(b"fn").is_none());
        assert_eq!(env.call(b"new", &[], &[], false, &mut Nothing), Some(Resp::Integer(3)));
        assert!(env.delete(b"l"));
        assert!(!env.delete(b"l"));
        assert_eq!(env.counts(), (0, 0));
    }

    #[test]
    fn a_function_keeps_what_it_closed_over_until_the_flush() {
        let mut env = FunctionEnv::new();
        let code = "#!lua name=l\nlocal n = 0\nredis.register_function('count', function() n = n + 1 return n end)";
        assert_eq!(loaded(&mut env, code), "l");
        assert_eq!(env.call(b"count", &[], &[], false, &mut Nothing), Some(Resp::Integer(1)));
        assert_eq!(env.call(b"count", &[], &[], false, &mut Nothing), Some(Resp::Integer(2)));
        env.flush();
        assert_eq!(env.call(b"count", &[], &[], false, &mut Nothing), None);
        assert_eq!(loaded(&mut env, code), "l");
        assert_eq!(env.call(b"count", &[], &[], false, &mut Nothing), Some(Resp::Integer(1)));
    }

    #[test]
    fn a_dump_is_restored_whole_or_not_at_all() {
        let library = |name: &str, function: &str| {
            Bytes::from(format!("#!lua name={name}\nredis.register_function('{function}', function() return '{name}' end)"))
        };
        let restored = |env: &mut FunctionEnv, codes: &[Bytes], policy: Restore| match env.restore(codes, policy, None) {
            Ok(()) => "OK".to_string(),
            Err(reply) => text(&reply),
        };
        let call = |env: &mut FunctionEnv, name: &str| env.call(name.as_bytes(), &[], &[], false, &mut Nothing).map(|r| text(&r));
        let mut env = FunctionEnv::new();
        let (a, b) = (library("a", "af"), library("b", "bf"));
        assert_eq!(restored(&mut env, std::slice::from_ref(&a), Restore::Append), "OK");
        // There already, and the dump is not to replace it: nothing of the
        // dump is kept.
        assert_eq!(restored(&mut env, &[b.clone(), a.clone()], Restore::Append), "ERR Library a already exists");
        assert_eq!(env.counts(), (1, 1));
        assert_eq!(restored(&mut env, &[b.clone(), a.clone()], Restore::Replace), "OK");
        assert_eq!(env.counts(), (2, 2));
        // The dump is read as if nothing were loaded: its own libraries
        // and functions get in each other's way.
        assert_eq!(restored(&mut env, &[a.clone(), a.clone()], Restore::Replace), "ERR Library 'a' already exists");
        let clash = [library("c", "same"), library("d", "SAME")];
        assert_eq!(restored(&mut env, &clash, Restore::Replace), "ERR Function SAME already exists");
        // A function of a library the dump does not replace is in the way,
        // and one of a library it replaces is not.
        assert_eq!(restored(&mut env, &[library("c", "af")], Restore::Replace), "ERR Function af already exists");
        assert_eq!(restored(&mut env, &[library("a", "bf")], Restore::Replace), "ERR Function bf already exists");
        assert_eq!(restored(&mut env, &[library("a", "moved"), library("b", "af")], Restore::Replace), "OK");
        assert_eq!(call(&mut env, "af").as_deref(), Some("b"));
        assert_eq!(call(&mut env, "moved").as_deref(), Some("a"));
        assert_eq!(call(&mut env, "bf"), None);
        // Flushed only if the dump is good.
        let bad = [library("z", "zf"), Bytes::from("#!lua name=bad\n+")];
        assert!(restored(&mut env, &bad, Restore::Flush).starts_with("ERR Error compiling function"));
        assert_eq!(env.counts(), (2, 2));
        assert_eq!(restored(&mut env, &[library("z", "zf")], Restore::Flush), "OK");
        assert_eq!(env.counts(), (1, 1));
        assert_eq!(call(&mut env, "zf").as_deref(), Some("z"));
        assert_eq!(restored(&mut env, &[], Restore::Flush), "OK");
        assert_eq!(env.counts(), (0, 0));
    }

    #[test]
    fn a_library_that_takes_too_long_to_load_is_stopped() {
        let mut env = FunctionEnv::new();
        env.set_limits(Limits { time: None, memory: None, check_every: Some(1000) });
        let code = b"#!lua name=slow\nlocal i = 0 while true do i = i + 1 end";
        let reply = env.load(code, false, Some(Duration::from_millis(20))).unwrap_err();
        assert_eq!(text(&reply), "ERR Error registering functions: ERR FUNCTION LOAD timeout");
        assert_eq!(env.counts(), (0, 0));
        assert_eq!(loaded(&mut env, "#!lua name=ok\nredis.register_function('f', function() return 1 end)"), "ok");
    }
}
