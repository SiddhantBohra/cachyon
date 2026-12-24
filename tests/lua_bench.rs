//! Timings of Cachyon's own Lua interpreter (`cachyon::lua`) on the scripts of
//! `tests/lua/bench_scripts.txt`. Ignored by default; run it with
//!
//! ```text
//! cargo test --release --test lua_bench -- --ignored --nocapture
//! ```
//!
//! With `CACHYON_COMPAT_REDIS=host:port` the same scripts are also timed on
//! that Redis through `EVAL`, the round trip of a `PING` subtracted, to give
//! the numbers a scale. `CACHYON_LUA_BENCH_REDIS2=host:port` times a second
//! one next to it.
//!
//! For each script the table has: the time to compile it; the median time of
//! a run in an environment that is kept (the script compiled once, as
//! `EVALSHA` finds it); the same in an environment made for that run alone;
//! and for scripts that say `-- calls: N`, the time of a run divided by N.

use std::collections::HashMap;
use std::time::{Duration, Instant};

use bytes::{Bytes, BytesMut};
use cachyon::resp::Resp;
use cachyon::lua::script::{Limits, ScriptEnv};

#[path = "lua/harness.rs"]
mod harness;

use harness::{Case, Reference};

/// The host of the benchmark: GET, SET and DEL on a hash map.
#[derive(Default)]
struct Store {
    map: HashMap<Vec<u8>, Bytes>,
}

impl Store {
    fn call(&mut self, command: &[&[u8]]) -> Resp {
        match command[0] {
            b"GET" => match self.map.get(command[1]) {
                Some(value) => Resp::Bulk(value.clone()),
                None => Resp::Null,
            },
            b"SET" => {
                let value = Bytes::copy_from_slice(command[2]);
                match self.map.get_mut(command[1]) {
                    Some(slot) => *slot = value,
                    None => {
                        self.map.insert(command[1].to_vec(), value);
                    }
                }
                Resp::Simple(Bytes::from_static(b"OK"))
            }
            b"DEL" => Resp::Integer(command[1..].iter().filter(|key| self.map.remove(**key).is_some()).count() as i64),
            _ => Resp::Error(Bytes::from_static(b"ERR Unknown Redis command called from script")),
        }
    }
}

fn wire(reply: &Resp) -> Vec<u8> {
    let mut out = BytesMut::new();
    reply.encode(&mut out);
    out.to_vec()
}

fn median(mut times: Vec<Duration>) -> Duration {
    times.sort();
    times[times.len() / 2]
}

/// Time `run` until it has taken `budget` in all, at least 5 and at most 300
/// times, and give the median.
fn measure(budget: Duration, mut run: impl FnMut()) -> Duration {
    let mut times = Vec::new();
    let started = Instant::now();
    while times.len() < 5 || (started.elapsed() < budget && times.len() < 300) {
        let before = Instant::now();
        run();
        times.push(before.elapsed());
    }
    median(times)
}

fn show(time: Duration) -> String {
    let nanos = time.as_nanos() as f64;
    match nanos {
        n if n < 1e3 => format!("{n:.0} ns"),
        n if n < 1e6 => format!("{:.2} us", n / 1e3),
        n => format!("{:.2} ms", n / 1e6),
    }
}

/// How many `redis.call`s the script says it makes.
fn calls(case: &Case) -> Option<u32> {
    let text = String::from_utf8_lossy(&case.script);
    text.lines().find_map(|line| line.strip_prefix("-- calls: ")?.trim().parse().ok())
}

fn eval(env: &mut ScriptEnv, case: &Case, store: &mut Store) -> Resp {
    env.eval(&case.script, &case.keys, &case.args, false, &mut |command| store.call(command))
}

/// The median time of `EVAL` on a reference for each case, less the round
/// trip of a `PING`.
fn reference_times(address: &str, cases: &[Case]) -> (Duration, Vec<Duration>) {
    let mut reference = Reference::connect(address, false);
    let round_trip = measure(Duration::from_millis(200), || {
        reference.command(&[b"PING"]);
    });
    let times = cases
        .iter()
        .map(|case| {
            let reply = reference.eval(case);
            assert_eq!(harness::escape(&reply), harness::escape(&case.expected), "{} on {address}", case.name);
            measure(Duration::from_millis(400), || {
                reference.eval(case);
            })
            .saturating_sub(round_trip)
        })
        .collect();
    (round_trip, times)
}

#[test]
#[ignore = "a benchmark: run it with --release -- --ignored --nocapture"]
fn bench() {
    let cases = harness::cases_of("bench_scripts.txt");
    let address = harness::reference_address();

    if std::env::var("CACHYON_LUA_RECORD").is_ok_and(|value| value == "1") {
        let mut reference = Reference::connect(address.as_deref().expect("CACHYON_COMPAT_REDIS"), false);
        let replies = cases.iter().map(|case| (case.name.clone(), reference.eval(case))).collect();
        harness::record("bench_scripts.txt", &replies);
        println!("recorded {} replies", cases.len());
        return;
    }

    // The environment itself.
    let create = measure(Duration::from_millis(300), || {
        std::hint::black_box(ScriptEnv::new());
    });
    let memory = ScriptEnv::new().used_memory();
    println!("\nScriptEnv::new(): {} (median), {memory} bytes of Lua memory", show(create));

    let references: Vec<(String, (Duration, Vec<Duration>))> = [address, std::env::var("CACHYON_LUA_BENCH_REDIS2").ok()]
        .into_iter()
        .flatten()
        .map(|address| {
            let times = reference_times(&address, &cases);
            (address, times)
        })
        .collect();
    for (address, (round_trip, _)) in &references {
        println!("reference {address}: PING round trip {} (subtracted below)", show(*round_trip));
    }

    let mut header = format!(
        "\n{:<26} {:>10} {:>11} {:>11} {:>10}",
        "script", "compile", "run/kept", "run/fresh", "per call"
    );
    for (address, _) in &references {
        header.push_str(&format!(" {:>16} {:>10}", format!("EVAL {address}"), "per call"));
    }
    println!("{header}");

    let budget = Duration::from_millis(400);
    for (index, case) in cases.iter().enumerate() {
        // Every compilation is of a script the cache has not seen.
        let mut env = ScriptEnv::new();
        let mut serial = 0;
        let compile = measure(Duration::from_millis(50), || {
            serial += 1;
            let mut script = case.script.clone();
            script.extend_from_slice(format!("\n-- {serial}").as_bytes());
            env.load(&script).unwrap();
        });

        let mut env = ScriptEnv::new();
        let mut store = Store::default();
        let reply = eval(&mut env, case, &mut store);
        assert_eq!(harness::escape(&wire(&reply)), harness::escape(&case.expected), "{}", case.name);
        let kept = measure(budget, || {
            std::hint::black_box(eval(&mut env, case, &mut store));
        });
        let fresh = measure(budget, || {
            std::hint::black_box(eval(&mut ScriptEnv::new(), case, &mut store));
        });
        let per_call = |time: Duration| match calls(case) {
            Some(calls) => show(time / calls),
            None => String::new(),
        };
        let mut line = format!(
            "{:<26} {:>10} {:>11} {:>11} {:>10}",
            case.name,
            show(compile),
            show(kept),
            show(fresh),
            per_call(kept)
        );
        for (_, (_, times)) in &references {
            line.push_str(&format!(" {:>16} {:>10}", show(times[index]), per_call(times[index])));
        }
        println!("{line}");
    }

    // What a run costs before the script does anything.
    let empty = cases.iter().find(|case| case.name == "empty").expect("empty");
    let mut env = ScriptEnv::new();
    let sha = env.load(&empty.script).unwrap();
    let mut store = Store::default();
    let by_sha = measure(budget, || {
        for _ in 0..1000 {
            std::hint::black_box(env.eval_sha(&sha, &empty.keys, &empty.args, false, &mut |command| store.call(command)));
        }
    });
    let by_text = measure(budget, || {
        for _ in 0..1000 {
            std::hint::black_box(eval(&mut env, empty, &mut store));
        }
    });
    println!("\n`return 1` in a kept environment: {} by SHA-1, {} by text", show(by_sha / 1000), show(by_text / 1000));

    // What a redis.call costs apart from the command: the same scripts with
    // a host that does nothing, and the host's own work without Lua.
    let get = cases.iter().find(|case| case.name == "redis-get").expect("redis-get");
    let count = calls(get).unwrap();
    let mut env = ScriptEnv::new();
    let idle = measure(budget, || {
        let reply = env.eval(&get.script, &get.keys, &get.args, false, &mut |_| Resp::Bulk(Bytes::from_static(b"value")));
        std::hint::black_box(reply);
    });
    let mut store = Store::default();
    store.call(&[b"SET", b"luabench:get", b"value"]);
    let host_alone = measure(budget, || {
        for _ in 0..count {
            std::hint::black_box(store.call(std::hint::black_box(&[b"GET", b"luabench:get"])));
        }
    });
    println!("\nredis-get with a host that only returns a constant: {} per call", show(idle / count));
    println!("the hash-map host's GET called from Rust, no Lua:    {} per call", show(host_alone / count));

    // What the instruction hook costs.
    let numeric = cases.iter().find(|case| case.name == "numeric-loop").expect("numeric-loop");
    let mut store = Store::default();
    for every in [None, Some(100_000), Some(10_000), Some(1_000), Some(100)] {
        let mut env = ScriptEnv::new();
        env.set_limits(Limits { time: Some(Duration::from_secs(5)), memory: None, check_every: every });
        let time = measure(budget, || {
            std::hint::black_box(eval(&mut env, numeric, &mut store));
        });
        match every {
            None => println!("\nnumeric-loop without a hook:                  {}", show(time)),
            Some(every) => println!("numeric-loop, clock read every {every:>6} instr.: {}", show(time)),
        }
    }

    // What the memory limit costs.
    let hash = cases.iter().find(|case| case.name == "table-hash").expect("table-hash");
    for limit in [None, Some(256 * 1024 * 1024)] {
        let mut env = ScriptEnv::new();
        env.set_limits(Limits { time: None, memory: limit, check_every: None });
        let time = measure(budget, || {
            std::hint::black_box(eval(&mut env, hash, &mut store));
        });
        println!("table-hash, memory limit {:>10}: {}", limit.map_or("none".to_string(), |l| l.to_string()), show(time));
    }
}
