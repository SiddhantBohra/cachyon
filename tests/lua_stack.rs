//! How much of the Rust stack the Lua interpreter uses at its deepest.
//!
//! The interpreter recurses on the Rust stack where a built-in calls back
//! into Lua (at most 200 levels, like the reference's C stack), in the
//! parser (the same 200 levels), in the pattern matcher and in the decoders
//! of `cjson` and `cmsgpack`, each of which has a limit of its own. The
//! scripts below drive each of these to its limit, alone and at the bottom
//! of the deepest chain of calls, and must run on a thread with the stack
//! the module documentation asks for.
//!
//! ```text
//! cargo test [--release] --test lua_stack stack_need -- --ignored --nocapture
//! ```
//!
//! measures what each script needs: it runs this test binary again and
//! again with smaller and larger stacks (an overflow kills the process, so
//! it cannot be tried in place).

use bytes::BytesMut;
use cachyon::lua::script::ScriptEnv;
use cachyon::resp::Resp;

/// The stack the module documentation tells an embedder to give the thread
/// that runs scripts.
const DOCUMENTED: usize = cachyon::lua::STACK_NEEDED;

/// What runs at the bottom of a chain of calls in the combined cases.
const DEEP: &[(&str, &str)] = &[
    ("nothing", "return 1"),
    ("parser-parens", "return loadstring('return ' .. string.rep('(', 199) .. '1' .. string.rep(')', 199))"),
    ("parser-tables", "return loadstring('return ' .. string.rep('{', 199) .. string.rep('}', 199))"),
    ("parser-functions", "return loadstring('return ' .. string.rep('function() return ', 199) .. '1 ' .. string.rep('end ', 199))"),
    ("parser-concat", "return loadstring('return 1' .. string.rep(' .. 1', 199))"),
    ("parser-blocks", "return loadstring(string.rep('do ', 199) .. string.rep('end ', 199))"),
    ("parser-unary", "return loadstring('return ' .. string.rep('- ', 199) .. '1')"),
    ("pattern", "return pcall(string.find, string.rep('a', 199), string.rep('a?', 199))"),
    ("pattern-overflow", "return pcall(string.find, string.rep('a', 300), string.rep('a?', 300))"),
    ("pattern-captures", "return pcall(string.find, string.rep('a', 300), string.rep('(a?)', 32) .. string.rep('a?', 100))"),
    ("gsub-pattern", "return pcall(string.gsub, string.rep('ab', 99), string.rep('a-b', 99), '%0')"),
    ("cjson-decode", "return pcall(cjson.decode, string.rep('[', 1100) .. string.rep(']', 1100))"),
    ("cjson-decode-objects", "return pcall(cjson.decode, string.rep('{\"a\":', 1100) .. '1' .. string.rep('}', 1100))"),
    ("cjson-encode", "local t = {} local c = t for i = 1, 1100 do c[1] = {} c = c[1] end return pcall(cjson.encode, t)"),
    ("cmsgpack-unpack", "return pcall(cmsgpack.unpack, string.rep('\\145', 9000) .. '\\1')"),
    ("cmsgpack-unpack-maps", "return pcall(cmsgpack.unpack, string.rep('\\129\\1', 9000) .. '\\1')"),
    ("cmsgpack-pack", "local t = {} local c = t for i = 1, 40 do c[1] = {} c = c[1] end return pcall(cmsgpack.pack, t)"),
    ("reply", "local t = {} local c = t for i = 1, 2000 do c[1] = {} c = c[1] end return t"),
];

/// Ways for a script to nest calls from built-ins as deep as they go. `%s`
/// is where the deepest level runs something.
const CHAINS: &[(&str, &str)] = &[
    ("flat", "local function bottom() %s end return bottom()"),
    ("pcall", "local function bottom() %s end local function f(d) if d == 0 then return bottom() end return pcall(f, d - 1) end return f(197)"),
    ("gsub", "local function bottom() %s end local function f(d) if d == 0 then bottom() return 'x' end return (string.gsub('a', 'a', function() return f(d - 1) end)) end return f(197)"),
    (
        "index",
        "local function bottom() %s end local d = 197 local t t = setmetatable({}, {__index = function(_, k) d = d - 1 if d == 0 then bottom() return 1 end return t[k] end}) return t.x",
    ),
    (
        "concat",
        "local function bottom() %s end local d = 197 local t t = setmetatable({}, {__concat = function(a, b) d = d - 1 if d == 0 then bottom() return 'x' end return t .. 'y' end}) return t .. 'z'",
    ),
    ("lt", "local function bottom() %s end local d = 197 local t t = setmetatable({}, {__lt = function(a, b) d = d - 1 if d == 0 then bottom() return true end return t < t end}) return t < t"),
    ("call", "local function bottom() %s end local d = 197 local t t = setmetatable({}, {__call = function(self) d = d - 1 if d == 0 then bottom() return 1 end local r = self() return r end}) return t()"),
    ("tostring", "local function bottom() %s end local d = 197 local t t = setmetatable({}, {__tostring = function() d = d - 1 if d == 0 then bottom() return 'x' end return tostring(t) end}) return tostring(t)"),
    ("sort", "local function bottom() %s end local function f(d) if d == 0 then bottom() return end table.sort({2, 1}, function(a, b) f(d - 1) return a < b end) end return f(197)"),
    ("coroutine", "local function bottom() %s end local function f(d) if d == 0 then return bottom() end return coroutine.resume(coroutine.create(f), d - 1) end return f(197)"),
    ("xpcall", "local function bottom() %s end local function f(d) if d == 0 then return bottom() end return xpcall(function() return f(d - 1) end, function(m) return m end) end return f(197)"),
    ("loadstring", "local function bottom() %s end local function f(d) if d == 0 then return bottom() end return pcall(loadstring('return ...'), f(d - 1)) end return f(197)"),
    // The same, never stopping: these end in the reference's own errors.
    ("pcall-overflow", "local function bottom() %s end local n = 0 local function f() n = n + 1 if n == 196 then bottom() end local ok, e = pcall(f) return e end return f()"),
    ("gsub-overflow", "local function bottom() %s end local n = 0 local function f() n = n + 1 if n == 196 then bottom() end return (string.gsub('a', 'a', f)) end return pcall(f)"),
    (
        "coroutine-overflow",
        "local function bottom() %s end local n = 0 local function f() n = n + 1 if n == 194 then bottom() end local ok, e = coroutine.resume(coroutine.create(f)) if not ok then error(e, 0) end return e end return pcall(f)",
    ),
    ("xpcall-handler", "local function bottom() %s end local n = 0 return xpcall(function() error('x') end, function(m) n = n + 1 if n == 150 then bottom() end error('y') end)"),
];

fn cases() -> Vec<(String, String)> {
    let mut all = Vec::new();
    for (chain, shape) in CHAINS {
        for (deep, body) in DEEP {
            all.push((format!("{chain}/{deep}"), shape.replace("%s", body)));
        }
    }
    all
}

fn run(script: &str) -> Vec<u8> {
    let none: &[&[u8]] = &[];
    let reply = ScriptEnv::new().eval(script.as_bytes(), none, none, false, &mut |_| Resp::Null);
    let mut out = BytesMut::new();
    reply.encode(&mut out);
    out.to_vec()
}

fn run_with_stack(stack: usize, script: String) -> Vec<u8> {
    std::thread::Builder::new().stack_size(stack).spawn(move || run(&script)).expect("spawn").join().expect("the script thread panicked")
}

/// Every case runs to its end on the documented stack, and no case is a
/// script the interpreter fails to compile.
#[test]
fn deepest_nesting_fits_the_documented_stack() {
    for (name, script) in cases() {
        let reply = run_with_stack(DOCUMENTED, script);
        assert!(!reply.starts_with(b"-ERR Error compiling"), "{name}: {}", String::from_utf8_lossy(&reply));
    }
}

/// One case on one stack, for [`stack_need`]: `CACHYON_LUA_STACK_CASE` is
/// the index of the case and `CACHYON_LUA_STACK` the size in bytes.
#[test]
#[ignore = "run by stack_need"]
fn stack_child() {
    let index: usize = std::env::var("CACHYON_LUA_STACK_CASE").expect("a case").parse().expect("an index");
    let stack: usize = std::env::var("CACHYON_LUA_STACK").expect("a size").parse().expect("bytes");
    let (_, script) = cases().swap_remove(index);
    run_with_stack(stack, script);
}

/// Prints the smallest stack, to 16 KiB, on which each case runs.
#[test]
#[ignore = "a tool: cargo test --test lua_stack stack_need -- --ignored --nocapture"]
fn stack_need() {
    let exe = std::env::current_exe().expect("the test binary");
    let survives = |index: usize, stack: usize| {
        std::process::Command::new(&exe)
            .args(["stack_child", "--ignored", "--exact"])
            .env("CACHYON_LUA_STACK_CASE", index.to_string())
            .env("CACHYON_LUA_STACK", stack.to_string())
            .stdout(std::process::Stdio::null())
            .stderr(std::process::Stdio::null())
            .status()
            .expect("run the test binary")
            .success()
    };
    let step = 16 << 10;
    let mut worst = (0, String::new());
    let mut by_chain: Vec<(String, usize)> = Vec::new();
    for (index, (name, _)) in cases().into_iter().enumerate() {
        let (mut low, mut high) = (0usize, 64usize << 20);
        assert!(survives(index, high), "{name} does not run on {high} bytes");
        while high - low > step {
            let middle = (low + high) / 2;
            if survives(index, middle) {
                high = middle;
            } else {
                low = middle;
            }
        }
        if high > worst.0 {
            worst = (high, name.clone());
        }
        let chain = name.split('/').next().unwrap_or("").to_string();
        match by_chain.last_mut() {
            Some((last, most)) if *last == chain => *most = (*most).max(high),
            _ => by_chain.push((chain, high)),
        }
        println!("{:>8} KiB  {name}", high >> 10);
    }
    println!();
    for (chain, most) in by_chain {
        println!("{:>8} KiB  {chain}/*", most >> 10);
    }
    println!("the most: {} KiB for {} ({} build); documented: {} KiB", worst.0 >> 10, worst.1, if cfg!(debug_assertions) { "debug" } else { "release" }, DOCUMENTED >> 10);
}
