//! Review of the command implementations and the store.
//!
//! The `#[ignore]`d tests each demonstrate a defect and fail on the current
//! code; run them with
//! `cargo test --release --test review_commands -- --ignored`.
//! The others are checks that pass.

use bytes::Bytes;
use larderdb::engine::Engine;
use larderdb::resp::Resp;
use larderdb::store::Store;
use std::collections::BTreeMap;
use std::time::{Duration, Instant};

const NOW: u64 = 1_000_000;

fn run_at(engine: &Engine, now: u64, args: &[&str]) -> Resp {
    let args: Vec<Bytes> = args
        .iter()
        .map(|arg| Bytes::copy_from_slice(arg.as_bytes()))
        .collect();
    engine.execute_at(&args, now)
}

fn run(engine: &Engine, args: &[&str]) -> Resp {
    run_at(engine, NOW, args)
}

fn bulk(text: &str) -> Resp {
    Resp::Bulk(Bytes::copy_from_slice(text.as_bytes()))
}

/// Average time of one call of `command`, over `rounds` calls.
fn time_of(engine: &Engine, command: &[&str], rounds: u32) -> Duration {
    let started = Instant::now();
    for _ in 0..rounds {
        std::hint::black_box(run(engine, command));
    }
    started.elapsed() / rounds
}

fn fill_zset(engine: &Engine, key: &str, members: usize) {
    for chunk in (0..members).collect::<Vec<_>>().chunks(1_000) {
        let mut args = vec!["ZADD".to_string(), key.to_string()];
        for i in chunk {
            args.push(i.to_string());
            args.push(format!("m{i:07}"));
        }
        let args: Vec<&str> = args.iter().map(String::as_str).collect();
        run(engine, &args);
    }
}

// ------------------------------------------------------------- defects

/// `ZSet::rank` counts every element below the member
/// (`self.ordered.range(..upto).count()`, src/value.rs:113), and `zrange`
/// reaches its start with `iter().skip(start)` (src/commands/zsets.rs:262),
/// so both are O(n) under the shard lock where Redis is O(log n).
/// Measured on the release server with 1,000,000 members: ZRANK of the last
/// member 5.4 ms and `ZRANGE z -1 -1` 5.3 ms, against 0.13 ms in Redis 8.
#[test]
#[ignore = "ZRANK and ZRANGE with a high start rank cost O(n), not O(log n)"]
fn zrank_and_zrange_cost_does_not_grow_with_the_rank() {
    let engine = Engine::new(Store::new(4));
    fill_zset(&engine, "z", 300_000);
    assert_eq!(run(&engine, &["ZRANK", "z", "m0299999"]), Resp::Integer(299_999));
    let first = time_of(&engine, &["ZRANK", "z", "m0000000"], 200);
    let last = time_of(&engine, &["ZRANK", "z", "m0299999"], 200);
    assert!(
        last < first * 50 + Duration::from_micros(50),
        "ZRANK of the first member takes {first:?}, of the last {last:?}"
    );
    let head = time_of(&engine, &["ZRANGE", "z", "0", "0"], 200);
    let tail = time_of(&engine, &["ZRANGE", "z", "-1", "-1"], 200);
    assert!(
        tail < head * 50 + Duration::from_micros(50),
        "ZRANGE z 0 0 takes {head:?}, ZRANGE z -1 -1 takes {tail:?}"
    );
}

/// `SPOP key count` and `SRANDMEMBER key count` clone a handle to every
/// member to pick a few (`set.iter().cloned().choose_multiple`,
/// src/commands/sets.rs:163 and :198), and the forms without a count walk the
/// set (`iter().choose`, :150 and :190). Measured on the release server with
/// 1,000,000 members: `SRANDMEMBER t 1` 23.6 ms and `SPOP t 1` 21.9 ms,
/// against 0.4 ms and 0.2 ms in Redis 8.
#[test]
#[ignore = "SPOP/SRANDMEMBER of one member cost O(set size)"]
fn picking_one_member_does_not_cost_the_whole_set() {
    let engine = Engine::new(Store::new(4));
    for (key, members) in [("small", 1_000), ("large", 300_000)] {
        for chunk in (0..members).collect::<Vec<_>>().chunks(1_000) {
            let mut args = vec!["SADD".to_string(), key.to_string()];
            args.extend(chunk.iter().map(|i| format!("m{i:07}")));
            let args: Vec<&str> = args.iter().map(String::as_str).collect();
            run(&engine, &args);
        }
    }
    let small = time_of(&engine, &["SRANDMEMBER", "small", "1"], 50);
    let large = time_of(&engine, &["SRANDMEMBER", "large", "1"], 50);
    assert!(
        large < small * 30 + Duration::from_micros(50),
        "SRANDMEMBER key 1 takes {small:?} on 1,000 members and {large:?} on 300,000"
    );
}

/// APPEND builds a new buffer and copies the whole old value every time
/// (src/commands/keyspace.rs:61-64), so appending one byte costs O(length)
/// and building a string by repeated APPEND is quadratic; Redis grows the
/// string in place. Measured on the release server: one byte appended to a
/// 64 MB value takes 2.6 ms, against 0.12 ms in Redis 8.
#[test]
#[ignore = "APPEND copies the whole existing value on every call"]
fn append_does_not_copy_the_existing_value() {
    let engine = Engine::new(Store::new(4));
    run(&engine, &["SET", "small", &"x".repeat(1024)]);
    run(&engine, &["SET", "large", &"x".repeat(32 * 1024 * 1024)]);
    let small = time_of(&engine, &["APPEND", "small", "y"], 50);
    let large = time_of(&engine, &["APPEND", "large", "y"], 50);
    assert!(
        large < small * 100 + Duration::from_micros(50),
        "APPEND of one byte takes {small:?} on 1 KB and {large:?} on 32 MB"
    );
}

/// Redis reads the SCAN cursor with `strtoull` once its strict integer
/// parser has refused the text, so leading whitespace is accepted (and text
/// after a NUL byte ignored). Checked against Redis 8.12.2:
/// `SCAN " 0" COUNT 100` walks from the start; LarderDB answers
/// `ERR invalid cursor` (`parse_cursor`, src/commands/keyspace.rs:266).
#[test]
#[ignore = "SCAN refuses a cursor with leading whitespace, which Redis accepts"]
fn scan_cursor_may_have_leading_whitespace() {
    let engine = Engine::new(Store::new(4));
    run(&engine, &["SET", "k", "v"]);
    assert_eq!(
        run(&engine, &["SCAN", " 0", "COUNT", "100"]),
        Resp::Array(vec![bulk("0"), Resp::Array(vec![bulk("k")])])
    );
}

/// In Redis a sorted set that has outgrown its compact encoding (more than
/// 128 members by default) keeps the sign of a `-0` score: `ZSCORE` answers
/// `-0`. LarderDB always stores `0` (`score + 0.0`,
/// src/commands/zsets.rs:125), which matches Redis only for small sets.
/// Checked against Redis 8.12.2 with a 2,000-member set.
#[test]
#[ignore = "a -0 score in a large sorted set reads back as 0; Redis answers -0"]
fn negative_zero_score_in_a_large_sorted_set() {
    let engine = Engine::new(Store::new(4));
    fill_zset(&engine, "z", 200);
    run(&engine, &["ZADD", "z", "-0.0", "zero"]);
    assert_eq!(run(&engine, &["ZSCORE", "z", "zero"]), bulk("-0"));
}

// ------------------------------------------------------ passing checks

/// A tiny deterministic generator, so the test needs no new dependency.
struct Rng(u64);

impl Rng {
    fn next(&mut self) -> u64 {
        self.0 ^= self.0 << 13;
        self.0 ^= self.0 >> 7;
        self.0 ^= self.0 << 17;
        self.0
    }

    fn below(&mut self, n: u64) -> u64 {
        self.next() % n
    }
}

/// Random SET/EXPIRE/PERSIST/DEL/RENAME traffic with a moving clock and
/// occasional sweeps, checked after every step against a model: the live
/// keys reported by KEYS, a full SCAN, INFO's counts and TTL must all agree,
/// whether or not expired keys have been swept.
#[test]
fn key_space_views_agree_with_a_model_as_keys_expire() {
    for shards in [1, 3, 8] {
        let engine = Engine::new(Store::new(shards));
        // key -> expiry
        let mut model: BTreeMap<String, Option<u64>> = BTreeMap::new();
        let mut rng = Rng(0x9e37_79b9_7f4a_7c15 ^ shards as u64);
        let mut now = NOW;
        for step in 0..6_000 {
            now += rng.below(40);
            model.retain(|_, expiry| expiry.is_none_or(|at| at > now));
            let key = format!("k{}", rng.below(60));
            let other = format!("k{}", rng.below(60));
            let ms = 1 + rng.below(400);
            match rng.below(8) {
                0 | 1 => {
                    run_at(&engine, now, &["SET", &key, "v", "PX", &ms.to_string()]);
                    model.insert(key.clone(), Some(now + ms));
                }
                2 => {
                    run_at(&engine, now, &["SET", &key, "v"]);
                    model.insert(key.clone(), None);
                }
                3 => {
                    let reply = run_at(&engine, now, &["PEXPIRE", &key, &ms.to_string()]);
                    assert_eq!(reply, Resp::Integer(model.contains_key(&key) as i64));
                    if let Some(expiry) = model.get_mut(&key) {
                        *expiry = Some(now + ms);
                    }
                }
                4 => {
                    run_at(&engine, now, &["PERSIST", &key]);
                    if let Some(expiry) = model.get_mut(&key) {
                        *expiry = None;
                    }
                }
                5 => {
                    let reply = run_at(&engine, now, &["DEL", &key]);
                    assert_eq!(reply, Resp::Integer(model.remove(&key).is_some() as i64));
                }
                6 => {
                    let reply = run_at(&engine, now, &["RENAME", &key, &other]);
                    match model.get(&key).copied() {
                        None => assert_eq!(reply, Resp::error("ERR no such key")),
                        Some(expiry) => {
                            assert_eq!(reply, Resp::ok());
                            model.remove(&key);
                            model.insert(other, expiry);
                        }
                    }
                }
                _ => {
                    engine.store().sweep(now, 1 + rng.below(5) as usize);
                }
            }

            let expected: Vec<Bytes> = model.keys().map(|key| Bytes::from(key.clone())).collect();
            let mut keys = engine.store().keys(now, |_, _| true);
            keys.sort();
            assert_eq!(keys, expected, "KEYS at step {step}");
            let expiring = model.values().filter(|expiry| expiry.is_some()).count();
            assert_eq!(engine.store().key_counts(now), (model.len(), expiring), "step {step}");
            if step % 7 == 0 {
                let budget = 1 + rng.below(9) as usize;
                let (mut cursor, mut seen) = (0, Vec::new());
                loop {
                    let (next, found) = engine.store().scan(cursor, budget, now, |_, _| true);
                    seen.extend(found);
                    if next == 0 {
                        break;
                    }
                    cursor = next;
                }
                seen.sort();
                assert_eq!(seen, expected, "SCAN at step {step}");
            }
            let expected_ttl = match model.get(&key) {
                None => -2,
                Some(None) => -1,
                Some(Some(at)) => (at - now) as i64,
            };
            assert_eq!(run_at(&engine, now, &["PTTL", &key]), Resp::Integer(expected_ttl));
        }
        // Once everything has expired, a sweep leaves only the persistent keys.
        let end = now + 1_000;
        while engine.store().sweep(end, 1_000) > 0 {}
        let persistent = model.values().filter(|expiry| expiry.is_none()).count();
        assert_eq!(engine.store().len(), persistent);
    }
}

/// Every command that takes an integer, a float or a count, run with extreme
/// arguments against keys of every type. Nothing may panic (integer overflow
/// panics in a debug build) and no command may leave an empty collection or
/// change a key of the wrong type.
#[test]
fn extreme_arguments_never_panic_or_corrupt_a_key() {
    let engine = Engine::new(Store::new(4));
    let numbers = [
        "0", "1", "-1", "2", "-2", "9223372036854775807", "-9223372036854775808",
        "9223372036854775806", "-9223372036854775807", "9223372036854775808", "abc", "", "-0",
        "1.5", "inf", "-inf", "nan", "1e308", "-1e308", "5e-324", "(1", "(", "0x1p-1074", "1e400",
    ];
    let reset = |engine: &Engine| {
        run(engine, &["FLUSHALL"]);
        run(engine, &["SET", "s", "5"]);
        run(engine, &["RPUSH", "l", "a", "b", "c"]);
        run(engine, &["HSET", "h", "f", "5", "g", "x"]);
        run(engine, &["SADD", "t", "a", "b", "c"]);
        run(engine, &["ZADD", "z", "-inf", "lo", "1", "a", "2", "b", "inf", "hi"]);
    };
    let types = [("s", "string"), ("l", "list"), ("h", "hash"), ("t", "set"), ("z", "zset")];
    for key in ["s", "l", "h", "t", "z", "missing"] {
        for a in numbers {
            for b in numbers {
                let commands: Vec<Vec<&str>> = vec![
                    vec!["INCRBY", key, a],
                    vec!["DECRBY", key, a],
                    vec!["SETEX", "tmp", a, "v"],
                    vec!["EXPIRE", "tmp", b],
                    vec!["SET", "tmp", "v", "PX", "50"],
                    vec!["PEXPIRE", "tmp", a, "GT"],
                    vec!["PEXPIRE", "tmp", b, "LT"],
                    vec!["SET", "tmp", "v", "EX", a],
                    vec!["SET", "tmp", "v", "PXAT", a],
                    vec!["SET", "tmp", "v", "EXAT", a],
                    vec!["TTL", "tmp"],
                    vec!["PTTL", key],
                    vec!["LRANGE", key, a, b],
                    vec!["LINDEX", key, a],
                    vec!["LSET", key, a, "v"],
                    vec!["LTRIM", key, a, b],
                    vec!["LPOP", key, a],
                    vec!["RPOP", key, b],
                    vec!["HINCRBY", key, "f", a],
                    vec!["HINCRBY", key, "new", b],
                    vec!["SPOP", key, a],
                    vec!["SRANDMEMBER", key, if a.starts_with("-9") { "-3" } else { a }],
                    vec!["ZADD", key, a, "m", b, "n"],
                    vec!["ZADD", key, "INCR", a, "hi"],
                    vec!["ZINCRBY", key, a, "lo"],
                    vec!["ZINCRBY", key, b, "m"],
                    vec!["ZRANGE", key, a, b, "WITHSCORES"],
                    vec!["ZREVRANGE", key, a, b],
                    vec!["ZRANGEBYSCORE", key, a, b, "LIMIT", b, a],
                    vec!["ZRANGEBYSCORE", key, a, b, "WITHSCORES"],
                    vec!["SCAN", a, "COUNT", b],
                ];
                for command in &commands {
                    // Each command starts from the same keys, so a key that
                    // changes type was changed by this command alone.
                    reset(&engine);
                    run(&engine, command);
                    for (name, kind) in types {
                        let now_kind = run(&engine, &["TYPE", name]);
                        assert!(
                            now_kind == Resp::simple(kind) || now_kind == Resp::simple("none"),
                            "{name} became {now_kind:?} after {command:?}"
                        );
                    }
                    // A collection that still exists has at least one element.
                    for (command, name) in [("LLEN", "l"), ("HLEN", "h"), ("SCARD", "t"), ("ZCARD", "z")]
                    {
                        if run(&engine, &["EXISTS", name]) == Resp::Integer(1) {
                            let Resp::Integer(len) = run(&engine, &[command, name]) else {
                                panic!("{command} {name} is not an integer");
                            };
                            assert!(len > 0, "{name} is empty but exists after {command:?}");
                        }
                    }
                }
            }
        }
    }
}
