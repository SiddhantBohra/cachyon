//! The shared Lua corpus (`tests/lua/corpus.txt`) run through Cachyon's own
//! interpreter, `cachyon::lua`, by way of `cachyon::lua::script::ScriptEnv`.
//! How the corpus is written, compared and recorded is said in
//! `tests/lua/harness.rs` and at the top of the corpus.
//!
//! ```text
//! CACHYON_COMPAT_REDIS=127.0.0.1:6433 cargo test --test lua_corpus -- --nocapture
//! ```

use bytes::BytesMut;
use cachyon::lua::script::{hex, Limits, ScriptEnv};
use cachyon::resp::Resp;

#[path = "lua/harness.rs"]
mod harness;

use harness::{Case, FakeServer};

/// The reply as the case's caller would be sent it.
fn wire(reply: &Resp, resp3: bool) -> Vec<u8> {
    let mut out = BytesMut::new();
    match resp3 {
        true => reply.encode3(&mut out),
        false => reply.encode(&mut out),
    }
    out.to_vec()
}

fn eval(env: &mut ScriptEnv, case: &Case, server: &mut FakeServer) -> Vec<u8> {
    let reply = env.eval(&case.script, &case.keys, &case.args, case.resp3, &mut |command| server.call(command));
    wire(&reply, case.resp3)
}

/// Every case in an environment of its own.
#[test]
fn corpus_matches_reference() {
    harness::run("native", &mut |case, server| eval(&mut ScriptEnv::new(), case, server));
}

/// A case holds the reply of each architecture that answers in a way of
/// its own; reading takes the one asked for, and recording writes only the
/// lines of the architecture recorded on.
#[test]
fn a_case_carries_a_reply_for_each_architecture() {
    let text = "# A comment.\n=== nan\nreturn 0/0\n=> :0\\r\\n\n=>[x86_64] :-9223372036854775808\\r\\n\n=== one\nreturn 1\n=> :1\\r\\n\n";
    let reply = |arch: &str, case: usize| harness::escape(&harness::parse_corpus_for(text, arch)[case].expected);
    assert_eq!(reply("aarch64", 0), ":0\\r\\n");
    assert_eq!(reply("x86_64", 0), ":-9223372036854775808\\r\\n");
    assert_eq!(reply("riscv64", 0), ":0\\r\\n");
    assert_eq!(reply("x86_64", 1), ":1\\r\\n");
    assert_eq!(harness::parse_corpus(text)[0].expected, harness::parse_corpus_for(text, harness::architecture())[0].expected);

    let replies = |nan: &str, one: &str| {
        std::collections::HashMap::from([("nan".to_string(), nan.as_bytes().to_vec()), ("one".to_string(), one.as_bytes().to_vec())])
    };
    // What is there already, recorded again, changes nothing.
    assert_eq!(harness::recorded(text, &replies(":0\r\n", ":1\r\n"), "aarch64"), text);
    assert_eq!(harness::recorded(text, &replies(":-9223372036854775808\r\n", ":1\r\n"), "x86_64"), text);
    // On the architecture of the `=> ` lines those are rewritten and the
    // others kept.
    assert_eq!(harness::recorded(text, &replies(":7\r\n", ":1\r\n"), "aarch64"), text.replace("=> :0", "=> :7"));
    // On another one the `=> ` lines are kept; a reply that is the `=> `
    // one loses its line and one that is not gains it.
    assert_eq!(
        harness::recorded(text, &replies(":0\r\n", ":2\r\n"), "x86_64"),
        "# A comment.\n=== nan\nreturn 0/0\n=> :0\\r\\n\n=== one\nreturn 1\n=> :1\\r\\n\n=>[x86_64] :2\\r\\n\n"
    );
    assert_eq!(
        harness::recorded(text, &replies(":5\r\n", ":1\r\n"), "riscv64"),
        text.replace("=>[x86_64]", "=>[riscv64] :5\\r\\n\n=>[x86_64]")
    );
}

/// No case of the corpus says twice what one line says: a reply for an
/// architecture is there only where it is not the `=> ` one.
#[test]
fn no_architecture_repeats_the_general_reply() {
    let text = std::fs::read_to_string(harness::directory().join("corpus.txt")).expect("reading the corpus");
    let mut general = "";
    for (number, line) in text.lines().enumerate() {
        if let Some(reply) = line.strip_prefix("=> ") {
            general = reply;
        } else if let Some((arch, reply)) = harness::tagged_reply(line) {
            assert_ne!(reply, general, "corpus line {}: the reply for {arch} is the `=> ` one", number + 1);
        }
    }
}

/// One environment for the whole corpus gives the same replies as a fresh
/// one per case: nothing a script does outlives it, because the sandbox
/// refuses every write to what is shared.
#[test]
fn reused_environment_gives_the_same_replies() {
    let mut shared = ScriptEnv::new();
    let mut differing = Vec::new();
    for case in harness::corpus() {
        let fresh = eval(&mut ScriptEnv::new(), &case, &mut FakeServer::new());
        let reused = eval(&mut shared, &case, &mut FakeServer::new());
        if fresh != reused {
            differing.push(format!("{}\n    fresh:  {}\n    reused: {}", case.name, harness::escape(&fresh), harness::escape(&reused)));
        }
    }
    assert!(differing.is_empty(), "a reused environment answers differently:\n  {}", differing.join("\n  "));
}

/// The corpus again with a collection at every safe point: a value the
/// collector could lose while in use shows as a wrong reply.
#[test]
fn corpus_survives_constant_collection() {
    let mut env = ScriptEnv::new();
    env.lua().set_gc_stress(true);
    let mut differing = Vec::new();
    for case in harness::corpus() {
        // Left out: the few cases whose loops make this take minutes.
        if case.script.len() > 4000 {
            continue;
        }
        let stressed = eval(&mut env, &case, &mut FakeServer::new());
        let plain = eval(&mut ScriptEnv::new(), &case, &mut FakeServer::new());
        if stressed != plain {
            differing.push(format!("{}\n    plain:    {}\n    stressed: {}", case.name, harness::escape(&plain), harness::escape(&stressed)));
        }
    }
    assert!(differing.is_empty(), "constant collection changes replies:\n  {}", differing.join("\n  "));
}

fn run(env: &mut ScriptEnv, script: &str) -> String {
    let reply = env.eval(script.as_bytes(), &[] as &[&[u8]], &[] as &[&[u8]], false, &mut |_| Resp::Null);
    harness::escape(&wire(&reply, false))
}

/// A script that runs past its time is stopped, whatever it wraps its loop
/// in, and the environment runs the next script.
#[test]
fn time_limit_stops_a_script() {
    let mut env = ScriptEnv::new();
    env.set_limits(Limits { time: Some(std::time::Duration::from_millis(50)), memory: None, check_every: Some(10_000) });
    let endless = [
        "while true do end",
        "while true do pcall(function() while true do end end) end",
        "while true do xpcall(function() while true do end end, function(e) return e end) end",
        "while true do local co = coroutine.create(function() while true do end end) coroutine.resume(co) end",
        "local co = coroutine.wrap(function() while true do end end) while true do pcall(co) end",
        "local function spin() while true do end end while true do pcall(string.gsub, 'a', 'a', spin) end",
        "local function f() return f() end return f()",
        "local t = setmetatable({}, {__index = function(t, k) while true do end end}) return t.x",
        "table.sort({3, 2, 1}, function(a, b) while true do end end)",
    ];
    for script in endless {
        let started = std::time::Instant::now();
        let reply = run(&mut env, script);
        assert!(reply.starts_with("-ERR Script exceeded its time limit"), "{script}: {reply}");
        assert!(started.elapsed() < std::time::Duration::from_secs(5), "{script} took {:?}", started.elapsed());
    }
    assert_eq!(run(&mut env, "return 1 + 1"), ":2\\r\\n");
    // Without limits nothing is checked: a bounded loop runs to its end.
    env.set_limits(Limits::default());
    assert_eq!(run(&mut env, "local n = 0 for i = 1, 1000000 do n = n + 1 end return n"), ":1000000\\r\\n");
}

/// The kill switch stops a script from another thread.
#[test]
fn kill_switch_stops_a_script() {
    let mut env = ScriptEnv::new();
    env.set_limits(Limits { time: None, memory: None, check_every: Some(10_000) });
    let switch = env.kill_switch();
    let killer = std::thread::spawn(move || {
        std::thread::sleep(std::time::Duration::from_millis(50));
        switch.store(true, std::sync::atomic::Ordering::Relaxed);
    });
    let reply = run(&mut env, "while true do pcall(function() while true do end end) end");
    killer.join().unwrap();
    // The error is one a script can catch, and it is raised again at the
    // next line the script comes to: here the outer loop's.
    assert!(reply.starts_with("-ERR Script killed by user with SCRIPT KILL... script: "), "{reply}");
    env.kill_switch().store(false, std::sync::atomic::Ordering::Relaxed);
    assert_eq!(run(&mut env, "return 'alive'"), "$5\\r\\nalive\\r\\n");
}

/// A script that allocates past the memory limit fails, and the environment
/// runs the next script.
#[test]
fn memory_limit_stops_a_script() {
    let mut env = ScriptEnv::new();
    let limit = env.used_memory() + 4 * 1024 * 1024;
    env.set_limits(Limits { time: None, memory: Some(limit), check_every: None });
    for script in [
        "local t = {} for i = 1, 10000000 do t[i] = tostring(i) end return #t",
        "local s = 'x' for i = 1, 40 do s = s .. s end return #s",
        "local t = {} pcall(function() for i = 1, 10000000 do t[i] = tostring(i) end end) for i = 1, 10000000 do t[#t + 1] = {} end",
        "return #string.rep('x', 100000000)",
        "local t = {} for i = 1, 10000000 do t[i] = i end return #t",
        "local t = {} for i = 1, 10000000 do t[i + 0.5] = i end return 1",
        "local t = {} for i = 1, 10000000 do t[-i] = true end return 1",
        "local t = {} for i = 1, 10000000 do table.insert(t, i) end return #t",
        "local t = {} for i = 1, 10000000 do rawset(t, i, i) end return #t",
        "local t = {} for i = 1, 10000000 do t[i] = {i, i, i, i} end return #t",
        "local t = {} local function f(...) return ... end for i = 1, 10000000 do t[i] = {f(i, i, i, i)} end return #t",
        "local t = {} for i = 1, 10000000 do t[i] = function() return i end end return #t",
        "local t = {} for i = 1, 10000000 do t[i] = coroutine.create(function() end) end return #t",
        "local s = string.rep('x', 1000) local t = {} for i = 1, 10000000 do t[i] = s .. i end return #t",
        "local t = setmetatable({}, {__newindex = function(t, k, v) rawset(t, k, v) end}) for i = 1, 10000000 do t[i] = i end return 1",
    ] {
        let reply = run(&mut env, script);
        assert!(reply.starts_with("-ERR") && reply.contains("not enough memory"), "{script}: {reply}");
        env.lua().collect_garbage();
        assert!(env.used_memory() <= limit, "{script}: {} bytes used", env.used_memory());
    }
    assert_eq!(run(&mut env, "return 'alive'"), "$5\\r\\nalive\\r\\n");
    // A script within the limit is not disturbed.
    assert_eq!(run(&mut env, "local t = {} for i = 1, 1000 do t[i] = i end return #t"), ":1000\\r\\n");
}

/// Scripts are compiled once and found again by their SHA-1.
#[test]
fn scripts_are_cached_by_sha() {
    let mut env = ScriptEnv::new();
    let sha = env.load(b"return ARGV[1]").unwrap();
    assert_eq!(hex(&sha), "098e0f0d1448c0a81dafe820f66d460eb09263da".to_string());
    let keys: &[&[u8]] = &[];
    let reply = env.eval_sha(&sha, keys, &[b"x"], false, &mut |_| Resp::Null).unwrap();
    assert_eq!(wire(&reply, false), b"$1\r\nx\r\n");
    env.eval(b"return ARGV[1]", keys, &[b"y"], false, &mut |_| Resp::Null);
    assert_eq!(env.cached_scripts(), 1);
    assert!(env.eval_sha(&[0; 20], keys, keys, false, &mut |_| Resp::Null).is_none());
    assert!(env.load(b"return +").is_err());
    assert_eq!(env.cached_scripts(), 1);
}

/// Thousands of runs leave nothing behind: whatever a script allocates is
/// collected, so neither the memory in use nor the number of live objects
/// grows with the number of runs.
#[test]
fn runs_do_not_accumulate() {
    let mut env = ScriptEnv::new();
    let scripts: [&[u8]; 6] = [
        b"local t = {} for i = 1, 200 do t[i] = {i, tostring(i), function() return t end} end return #t",
        b"local t = {} t.self = t local u = setmetatable({}, {__index = t}) t.u = u return 1",
        b"local co = coroutine.wrap(function() local big = {} for i = 1, 100 do big[i] = ('x'):rep(i) end coroutine.yield(1) end) return co()",
        b"return {pcall(function() local t = {} for i = 1, 100 do t[i] = {} end error({t}) end)}",
        b"local s = '' for i = 1, 200 do s = s .. i end return cjson.encode(cjson.decode('[1,[2,[3]],{\"a\":\"b\"}]'))",
        b"local f = loadstring('return ' .. ARGV[1]) return f()",
    ];
    let keys: &[&[u8]] = &[];
    let mut baseline = None;
    for round in 0..3000u32 {
        for script in scripts {
            let arg = round.to_string();
            env.eval(script, keys, &[arg.as_bytes()], false, &mut |_| Resp::Null);
        }
        if round % 500 == 499 {
            env.lua().collect_garbage();
            let now = (env.used_memory(), env.lua().object_counts());
            match &baseline {
                None => baseline = Some(now),
                Some(first) => {
                    assert!(now.0 <= first.0 + 4096, "memory grew from {} to {} bytes by round {}", first.0, now.0, round);
                    assert_eq!(now.1, first.1, "live objects changed by round {round}");
                }
            }
        }
    }
    assert_eq!(env.cached_scripts(), scripts.len());
}

/// A caller that sends a different script every time does not make the
/// environment grow either: of the scripts `EVAL` compiled only the 500 run
/// most lately are kept, and what the others held is collected.
#[test]
fn distinct_scripts_do_not_accumulate() {
    let mut env = ScriptEnv::new();
    let keys: &[&[u8]] = &[];
    let args: &[&[u8]] = &[];
    let mut baseline = None;
    for round in 0..20_000u32 {
        let script = format!("local t = {{}} for i = 1, 20 do t[i] = 'script {round} ' .. i end return #t + {round}");
        let reply = env.eval(script.as_bytes(), keys, args, false, &mut |_| Resp::Null);
        assert_eq!(reply, Resp::Integer(20 + round as i64));
        if round % 2000 == 1999 {
            assert_eq!(env.cached_scripts(), 500);
            env.lua().collect_garbage();
            let now = (env.used_memory(), env.lua().object_counts());
            match &baseline {
                None => baseline = Some(now),
                Some(first) => {
                    // The scripts' own texts differ in length by a digit.
                    assert!(now.0 <= first.0 + 16 * 1024, "memory grew from {} to {} bytes by round {}", first.0, now.0, round);
                    assert_eq!(now.1, first.1, "live objects changed by round {round}");
                }
            }
        }
    }
}

/// Which scripts are kept and which forgotten, step for step as the
/// reference was seen to do it (Redis 8.12.2, `SCRIPT EXISTS` after each
/// step; the outcomes are in the comments).
#[test]
fn eval_keeps_the_scripts_the_reference_keeps() {
    let mut env = ScriptEnv::new();
    let keys: &[&[u8]] = &[];
    let args: &[&[u8]] = &[];
    let body = |i: u32| format!("return 'kept-{i}'").into_bytes();
    let sha = |i: u32| cachyon::lua::script::sha1(&body(i));
    fn run(env: &mut ScriptEnv, script: &[u8]) -> Resp {
        let keys: &[&[u8]] = &[];
        env.eval(script, keys, keys, false, &mut |_| Resp::Null)
    }
    let exists = |env: &ScriptEnv, ids: &[u32]| ids.iter().map(|i| if env.exists(&sha(*i)) { '1' } else { '0' }).collect::<String>();

    // 500 scripts fit; the 501st pushes out the first.
    for i in 0..500 {
        run(&mut env, &body(i));
    }
    assert_eq!(exists(&env, &[0, 1, 499]), "111");
    assert_eq!(env.cached_scripts(), 500);
    run(&mut env, &body(500));
    assert_eq!(exists(&env, &[0, 1, 2, 500]), "0111");
    // A run by the text makes a script the newest: the next goes instead.
    run(&mut env, &body(1));
    run(&mut env, &body(501));
    assert_eq!(exists(&env, &[1, 2, 3]), "101");
    // So does a run by the SHA-1.
    assert_eq!(env.eval_sha(&sha(3), keys, args, false, &mut |_| Resp::Null), Some(Resp::Bulk(bytes::Bytes::from_static(b"kept-3"))));
    run(&mut env, &body(502));
    assert_eq!(exists(&env, &[3, 4, 5]), "101");
    // Asking whether it exists does not.
    run(&mut env, &body(503));
    assert_eq!(exists(&env, &[5, 6]), "01");
    // SCRIPT LOAD of a script EVAL compiled changes nothing for it.
    assert_eq!(env.load(&body(6)).unwrap(), sha(6));
    run(&mut env, &body(504));
    assert_eq!(exists(&env, &[6, 7, 8]), "011");
    run(&mut env, &body(505));
    assert_eq!(exists(&env, &[6, 7, 8]), "001");
    assert_eq!(env.cached_scripts(), 500);
    // A script that came by SCRIPT LOAD is kept for good, run by its text
    // or not, and takes none of the 500 places.
    assert_eq!(env.load(&body(900)).unwrap(), sha(900));
    assert_eq!(env.cached_scripts(), 501);
    run(&mut env, &body(900));
    for i in 1000..1505 {
        run(&mut env, &body(i));
    }
    assert_eq!(exists(&env, &[900, 1000, 1004, 1005, 1504]), "10011");
    assert_eq!(env.cached_scripts(), 501);
    // A forgotten script is not found by its SHA-1.
    assert_eq!(env.eval_sha(&sha(0), keys, args, false, &mut |_| Resp::Null), None);
    // A script that does not compile pushes nothing out and is not kept,
    // by EVAL or by SCRIPT LOAD; one that raises is kept like any other.
    let bad = b"return 'kept' +";
    assert!(matches!(run(&mut env, bad), Resp::Error(_)));
    assert!(env.load(bad).is_err());
    assert_eq!(exists(&env, &[1005, 1006]), "11");
    assert!(!env.exists(&cachyon::lua::script::sha1(bad)));
    let raises = b"error('kept')";
    assert!(matches!(run(&mut env, raises), Resp::Error(_)));
    assert_eq!(exists(&env, &[1005, 1006]), "01");
    assert!(env.exists(&cachyon::lua::script::sha1(raises)));
    assert_eq!(env.cached_scripts(), 501);
    // A flush forgets them all, the loaded one too.
    env.flush();
    assert_eq!(env.cached_scripts(), 0);
    run(&mut env, &body(1));
    assert_eq!(exists(&env, &[1, 900]), "10");
}

/// An unknown SHA-1 and a flushed cache.
#[test]
fn flush_forgets_scripts() {
    let mut env = ScriptEnv::new();
    let sha = env.load(b"return 1").unwrap();
    assert!(env.exists(&sha));
    env.flush();
    assert!(!env.exists(&sha));
    assert_eq!(env.cached_scripts(), 0);
}
