//! Exhaustive tests and RAM measurements for compact small-collection encodings:
//! - `Set`: `IntSet(Vec<i64>)` -> `SmallSet` (flat buffer) -> `TableSet` (boxed)
//! - `Hash`: `SmallHash` (flat buffer) -> `TableHash` (boxed)

use bytes::Bytes;
use cachyon::commands::hashes::{FieldsetScope, Fieldsets};
use cachyon::engine::Engine;
use cachyon::resp::Resp;
use cachyon::store::Store;
use cachyon::value::{Hash, Set, Value, ValueRef};
use std::collections::{BTreeMap, BTreeSet};

const NOW: u64 = 1_000_000;

fn engine() -> Engine {
    Engine::new(Store::new(4))
}

fn run(e: &Engine, line: &str) -> Resp {
    run_at(e, NOW, line)
}

fn run_at(e: &Engine, now: u64, line: &str) -> Resp {
    let args: Vec<Bytes> = line
        .split_whitespace()
        .map(|part| Bytes::copy_from_slice(part.as_bytes()))
        .collect();
    e.execute_at(&args, now)
}

fn raw(e: &Engine, args: &[&[u8]]) -> Resp {
    let owned: Vec<Bytes> = args.iter().map(|a| Bytes::copy_from_slice(a)).collect();
    e.execute_at(&owned, NOW)
}

fn bulk(s: &str) -> Resp {
    Resp::Bulk(Bytes::copy_from_slice(s.as_bytes()))
}

fn int_reply(r: Resp) -> i64 {
    match r {
        Resp::Integer(n) => n,
        other => panic!("expected integer, got {other:?}"),
    }
}

fn bulk_bytes(r: Resp) -> Bytes {
    match r {
        Resp::Bulk(b) => b,
        other => panic!("expected bulk, got {other:?}"),
    }
}

fn set_members(e: &Engine, key: &str) -> BTreeSet<Bytes> {
    match run(e, &format!("SMEMBERS {key}")) {
        Resp::Set(items) | Resp::Array(items) => items.into_iter().map(bulk_bytes).collect(),
        other => panic!("expected set reply, got {other:?}"),
    }
}

fn hash_entries(e: &Engine, key: &str) -> BTreeMap<Bytes, Bytes> {
    match run(e, &format!("HGETALL {key}")) {
        Resp::Map(items) | Resp::Array(items) => items
            .chunks_exact(2)
            .map(|pair| (bulk_bytes(pair[0].clone()), bulk_bytes(pair[1].clone())))
            .collect(),
        other => panic!("expected map reply, got {other:?}"),
    }
}

fn process_rss_bytes() -> Option<u64> {
    #[cfg(target_os = "linux")]
    {
        let status = std::fs::read_to_string("/proc/self/status").ok()?;
        let line = status.lines().find(|l| l.starts_with("VmRSS:"))?;
        let kb: u64 = line.split_whitespace().nth(1)?.parse().ok()?;
        return Some(kb * 1024);
    }
    #[cfg(all(unix, not(target_os = "linux")))]
    {
        let pid = std::process::id().to_string();
        let output = std::process::Command::new("ps")
            .args(["-o", "rss=", "-p", &pid])
            .output()
            .ok()?;
        let kb: u64 = std::str::from_utf8(&output.stdout).ok()?.trim().parse().ok()?;
        Some(kb * 1024)
    }
    #[cfg(not(unix))]
    {
        None
    }
}

fn with_set<R>(e: &Engine, key: &[u8], f: impl FnOnce(&Set) -> R) -> R {
    let mut shard = e.store().lock(key);
    match shard.get(key, NOW) {
        Some(ValueRef::Set(set)) => f(set),
        other => panic!("expected Set under {:?}, got {other:?}", String::from_utf8_lossy(key)),
    }
}

fn with_hash<R>(e: &Engine, key: &[u8], f: impl FnOnce(&Hash) -> R) -> R {
    let mut shard = e.store().lock(key);
    match shard.get(key, NOW) {
        Some(ValueRef::Hash(hash)) => f(hash),
        other => panic!("expected Hash under {:?}, got {other:?}", String::from_utf8_lossy(key)),
    }
}

#[test]
fn compact_handle_sizes_are_small() {
    assert!(std::mem::size_of::<Hash>() <= 32, "Hash size: {}", std::mem::size_of::<Hash>());
    assert!(std::mem::size_of::<Set>() <= 32, "Set size: {}", std::mem::size_of::<Set>());
    assert!(std::mem::size_of::<Value>() <= 40, "Value size: {}", std::mem::size_of::<Value>());
}

#[test]
fn intset_canonical_integer_boundaries_and_non_canonical_promotion() {
    let e = engine();

    // Canonical i64 extremes stay in IntSet.
    let min_str = i64::MIN.to_string();
    let max_str = i64::MAX.to_string();
    assert_eq!(
        raw(
            &e,
            &[
                b"SADD",
                b"ints",
                min_str.as_bytes(),
                b"-1",
                b"0",
                b"1",
                b"42",
                max_str.as_bytes(),
            ]
        ),
        Resp::Integer(6)
    );
    with_set(&e, b"ints", |s| {
        assert!(s.is_intset());
        assert_eq!(s.len(), 6);
    });
    assert_eq!(run(&e, "OBJECT ENCODING ints"), bulk("intset"));
    assert_eq!(raw(&e, &[b"SISMEMBER", b"ints", min_str.as_bytes()]), Resp::Integer(1));
    assert_eq!(raw(&e, &[b"SISMEMBER", b"ints", max_str.as_bytes()]), Resp::Integer(1));
    assert_eq!(raw(&e, &[b"SISMEMBER", b"ints", b"0"]), Resp::Integer(1));
    assert_eq!(raw(&e, &[b"SISMEMBER", b"ints", b"-0"]), Resp::Integer(0));
    assert_eq!(raw(&e, &[b"SISMEMBER", b"ints", b"01"]), Resp::Integer(0));
    assert_eq!(raw(&e, &[b"SISMEMBER", b"ints", b"+1"]), Resp::Integer(0));
    assert_eq!(raw(&e, &[b"SISMEMBER", b"ints", b" 1"]), Resp::Integer(0));

    // Re-adding existing canonical ints returns 0 and stays IntSet.
    assert_eq!(
        raw(&e, &[b"SADD", b"ints", b"0", min_str.as_bytes(), max_str.as_bytes()]),
        Resp::Integer(0)
    );
    with_set(&e, b"ints", |s| assert!(s.is_intset()));

    // Every non-canonical integer spelling promotes IntSet -> SmallSet without colliding with canonical ones.
    for (idx, non_canonical) in [
        &b"-0"[..],
        b"00",
        b"01",
        b"-01",
        b"+1",
        b"+0",
        b" 1",
        b"1 ",
        b"",
        b"-",
        b"9223372036854775808",
        b"-9223372036854775809",
    ]
    .iter()
    .enumerate()
    {
        let key = format!("nc:{idx}");
        assert_eq!(raw(&e, &[b"SADD", key.as_bytes(), b"0", b"1", b"-1"]), Resp::Integer(3));
        with_set(&e, key.as_bytes(), |s| assert!(s.is_intset(), "key {key}"));

        assert_eq!(raw(&e, &[b"SADD", key.as_bytes(), non_canonical]), Resp::Integer(1));
        with_set(&e, key.as_bytes(), |s| {
            assert!(s.is_small(), "non-canonical {non_canonical:?} should promote to SmallSet");
            assert_eq!(s.len(), 4);
        });
        assert_eq!(run(&e, &format!("OBJECT ENCODING {key}")), bulk("listpack"));
        assert_eq!(raw(&e, &[b"SISMEMBER", key.as_bytes(), non_canonical]), Resp::Integer(1));
        assert_eq!(raw(&e, &[b"SISMEMBER", key.as_bytes(), b"0"]), Resp::Integer(1));
        assert_eq!(raw(&e, &[b"SISMEMBER", key.as_bytes(), b"1"]), Resp::Integer(1));
        assert_eq!(raw(&e, &[b"SISMEMBER", key.as_bytes(), b"-1"]), Resp::Integer(1));

        // Removing the non-canonical member restores OBJECT ENCODING "intset" parity.
        assert_eq!(raw(&e, &[b"SREM", key.as_bytes(), non_canonical]), Resp::Integer(1));
        assert_eq!(run(&e, &format!("OBJECT ENCODING {key}")), bulk("intset"));
    }
}

#[test]
fn intset_512_to_513_and_direct_to_table_promotions() {
    let e = engine();

    // 512 integers stay IntSet.
    for i in 0..512i64 {
        assert_eq!(run(&e, &format!("SADD big_int {i}")), Resp::Integer(1));
    }
    with_set(&e, b"big_int", |s| {
        assert!(s.is_intset());
        assert_eq!(s.len(), 512);
    });
    assert_eq!(run(&e, "OBJECT ENCODING big_int"), bulk("intset"));

    // Duplicate at 512 stays IntSet.
    assert_eq!(run(&e, "SADD big_int 0 255 511"), Resp::Integer(0));
    with_set(&e, b"big_int", |s| assert!(s.is_intset()));

    // 513th integer promotes IntSet -> Table directly.
    let mem_512 = int_reply(run(&e, "MEMORY USAGE big_int"));
    assert_eq!(run(&e, "SADD big_int 512"), Resp::Integer(1));
    with_set(&e, b"big_int", |s| {
        assert!(s.is_table());
        assert_eq!(s.len(), 513);
    });
    assert_eq!(run(&e, "OBJECT ENCODING big_int"), bulk("hashtable"));
    let mem_513 = int_reply(run(&e, "MEMORY USAGE big_int"));
    assert!(mem_513 > mem_512, "promotion should increase MEMORY USAGE: {mem_512} -> {mem_513}");
    for i in 0..=512 {
        assert_eq!(run(&e, &format!("SISMEMBER big_int {i}")), Resp::Integer(1));
    }

    // 63 ints + 1 short string -> SmallSet (64 members).
    for i in 0..63 {
        run(&e, &format!("SADD i63 {i}"));
    }
    with_set(&e, b"i63", |s| assert!(s.is_intset()));
    assert_eq!(run(&e, "SADD i63 hello"), Resp::Integer(1));
    with_set(&e, b"i63", |s| {
        assert!(s.is_small());
        assert_eq!(s.len(), 64);
    });
    assert_eq!(run(&e, "OBJECT ENCODING i63"), bulk("listpack"));

    // 64 ints + 1 short string -> Table directly (65 > 64).
    for i in 0..64 {
        run(&e, &format!("SADD i64 {i}"));
    }
    with_set(&e, b"i64", |s| assert!(s.is_intset()));
    assert_eq!(run(&e, "SADD i64 hello"), Resp::Integer(1));
    with_set(&e, b"i64", |s| {
        assert!(s.is_table());
        assert_eq!(s.len(), 65);
    });
    // Redis still reports listpack up to 128 short entries!
    assert_eq!(run(&e, "OBJECT ENCODING i64"), bulk("listpack"));

    // 1 int + 65-byte string -> Table directly.
    run(&e, "SADD ilong 1");
    with_set(&e, b"ilong", |s| assert!(s.is_intset()));
    let s65 = "a".repeat(65);
    assert_eq!(run(&e, &format!("SADD ilong {s65}")), Resp::Integer(1));
    with_set(&e, b"ilong", |s| assert!(s.is_table()));
    assert_eq!(run(&e, "OBJECT ENCODING ilong"), bulk("hashtable"));
}

#[test]
fn smallset_64_entry_and_64_byte_boundaries() {
    let e = engine();

    // 64 entries of up to 64 bytes stay SmallSet.
    let s64 = "x".repeat(64);
    assert_eq!(run(&e, &format!("SADD ss {s64}")), Resp::Integer(1));
    for i in 1..64 {
        assert_eq!(run(&e, &format!("SADD ss m{i}")), Resp::Integer(1));
    }
    with_set(&e, b"ss", |s| {
        assert!(s.is_small());
        assert_eq!(s.len(), 64);
    });
    assert_eq!(run(&e, "OBJECT ENCODING ss"), bulk("listpack"));

    // Re-adding existing member at 64 stays SmallSet.
    assert_eq!(run(&e, &format!("SADD ss {s64} m1 m63")), Resp::Integer(0));
    with_set(&e, b"ss", |s| assert!(s.is_small()));

    // 65th entry promotes SmallSet -> Table.
    assert_eq!(run(&e, "SADD ss m64"), Resp::Integer(1));
    with_set(&e, b"ss", |s| {
        assert!(s.is_table());
        assert_eq!(s.len(), 65);
    });
    assert_eq!(run(&e, "OBJECT ENCODING ss"), bulk("listpack"));
    assert_eq!(run(&e, &format!("SISMEMBER ss {s64}")), Resp::Integer(1));
    assert_eq!(run(&e, "SISMEMBER ss m64"), Resp::Integer(1));

    // 65-byte value promotes SmallSet -> Table immediately.
    run(&e, "SADD ss2 alpha beta");
    with_set(&e, b"ss2", |s| assert!(s.is_small()));
    let s65 = "y".repeat(65);
    assert_eq!(run(&e, &format!("SADD ss2 {s65}")), Resp::Integer(1));
    with_set(&e, b"ss2", |s| {
        assert!(s.is_table());
        assert_eq!(s.len(), 3);
    });
    assert_eq!(run(&e, "OBJECT ENCODING ss2"), bulk("hashtable"));
}

#[test]
fn smallhash_boundaries_and_in_place_overwrites() {
    let e = engine();

    // Empty field and empty value in SmallHash.
    assert_eq!(raw(&e, &[b"HSET", b"h", b"", b""]), Resp::Integer(1));
    assert_eq!(raw(&e, &[b"HGET", b"h", b""]), Resp::Bulk(Bytes::new()));
    assert_eq!(raw(&e, &[b"HSTRLEN", b"h", b""]), Resp::Integer(0));
    with_hash(&e, b"h", |h| assert!(h.is_small()));

    // Overwrite in-place: grow from empty, same len, shrink, grow again, shrink to empty.
    assert_eq!(raw(&e, &[b"HSET", b"h", b"f1", b"abc", b"f2", b"12345", b"f3", b"z"]), Resp::Integer(3));
    // Same length on middle entry.
    assert_eq!(raw(&e, &[b"HSET", b"h", b"f2", b"98765"]), Resp::Integer(0));
    // Shrink middle entry.
    assert_eq!(raw(&e, &[b"HSET", b"h", b"f2", b"9"]), Resp::Integer(0));
    // Grow middle entry to 64 bytes.
    let v64 = "v".repeat(64);
    assert_eq!(raw(&e, &[b"HSET", b"h", b"f2", v64.as_bytes()]), Resp::Integer(0));
    // Grow first entry (empty field).
    assert_eq!(raw(&e, &[b"HSET", b"h", b"", b"nonempty"]), Resp::Integer(0));
    // Shrink last entry to empty.
    assert_eq!(raw(&e, &[b"HSET", b"h", b"f3", b""]), Resp::Integer(0));
    with_hash(&e, b"h", |h| {
        assert!(h.is_small());
        assert_eq!(h.len(), 4);
    });
    assert_eq!(
        hash_entries(&e, "h"),
        BTreeMap::from([
            (Bytes::from_static(b""), Bytes::from_static(b"nonempty")),
            (Bytes::from_static(b"f1"), Bytes::from_static(b"abc")),
            (Bytes::from_static(b"f2"), Bytes::from(v64.clone())),
            (Bytes::from_static(b"f3"), Bytes::new()),
        ])
    );

    // HDEL first, middle, last on SmallHash.
    assert_eq!(raw(&e, &[b"HDEL", b"h", b"f1", b""]), Resp::Integer(2));
    with_hash(&e, b"h", |h| {
        assert!(h.is_small());
        assert_eq!(h.len(), 2);
    });
    assert_eq!(raw(&e, &[b"HGET", b"h", b"f2"]), bulk(&v64));
    assert_eq!(raw(&e, &[b"HGET", b"h", b"f3"]), Resp::Bulk(Bytes::new()));

    // 64-entry and 64-byte boundaries on SmallHash.
    let f64 = "k".repeat(64);
    assert_eq!(run(&e, &format!("HSET h64 {f64} {v64}")), Resp::Integer(1));
    for i in 1..64 {
        assert_eq!(run(&e, &format!("HSET h64 k{i} v{i}")), Resp::Integer(1));
    }
    with_hash(&e, b"h64", |h| {
        assert!(h.is_small());
        assert_eq!(h.len(), 64);
    });
    assert_eq!(run(&e, "OBJECT ENCODING h64"), bulk("listpack"));

    // Overwriting an existing field at len == 64 stays SmallHash.
    assert_eq!(run(&e, "HSET h64 k1 updated_value"), Resp::Integer(0));
    with_hash(&e, b"h64", |h| {
        assert!(h.is_small());
        assert_eq!(h.len(), 64);
    });

    // Adding 65th field promotes SmallHash -> Table.
    let mem_64 = int_reply(run(&e, "MEMORY USAGE h64"));
    assert_eq!(run(&e, "HSET h64 k64 v64"), Resp::Integer(1));
    with_hash(&e, b"h64", |h| {
        assert!(h.is_table());
        assert_eq!(h.len(), 65);
    });
    assert_eq!(run(&e, "OBJECT ENCODING h64"), bulk("listpack"));
    let mem_65 = int_reply(run(&e, "MEMORY USAGE h64"));
    assert!(mem_65 > mem_64, "promotion should increase MEMORY USAGE: {mem_64} -> {mem_65}");
    assert_eq!(run(&e, &format!("HGET h64 {f64}")), bulk(&v64));
    assert_eq!(run(&e, "HGET h64 k1"), bulk("updated_value"));
    assert_eq!(run(&e, "HGET h64 k64"), bulk("v64"));

    // 65-byte value on existing field promotes SmallHash -> Table.
    run(&e, "HSET hv f1 small");
    with_hash(&e, b"hv", |h| assert!(h.is_small()));
    let v65 = "w".repeat(65);
    assert_eq!(run(&e, &format!("HSET hv f1 {v65}")), Resp::Integer(0));
    with_hash(&e, b"hv", |h| assert!(h.is_table()));
    assert_eq!(run(&e, "OBJECT ENCODING hv"), bulk("hashtable"));
    assert_eq!(run(&e, "HGET hv f1"), bulk(&v65));

    // 65-byte field name promotes SmallHash -> Table.
    run(&e, "HSET hf f1 small");
    with_hash(&e, b"hf", |h| assert!(h.is_small()));
    let f65 = "f".repeat(65);
    assert_eq!(run(&e, &format!("HSET hf {f65} ok")), Resp::Integer(1));
    with_hash(&e, b"hf", |h| assert!(h.is_table()));
    assert_eq!(run(&e, "OBJECT ENCODING hf"), bulk("hashtable"));
    assert_eq!(run(&e, &format!("HGET hf {f65}")), bulk("ok"));
}

#[test]
fn hincrby_and_hincrbyfloat_across_tiers() {
    let e = engine();

    assert_eq!(run(&e, "HINCRBY h cnt 10"), Resp::Integer(10));
    assert_eq!(run(&e, "HINCRBY h cnt -15"), Resp::Integer(-5));
    assert_eq!(run(&e, "HINCRBYFLOAT h flt 1.25"), bulk("1.25"));
    assert_eq!(run(&e, "HINCRBYFLOAT h flt 2.5"), bulk("3.75"));
    with_hash(&e, b"h", |h| {
        assert!(h.is_small());
        assert_eq!(h.len(), 2);
    });
    assert_eq!(run(&e, "HGET h cnt"), bulk("-5"));
    assert_eq!(run(&e, "HGET h flt"), bulk("3.75"));

    // Promote to Table and verify HINCRBY / HINCRBYFLOAT still work identically.
    let big_field = "b".repeat(65);
    assert_eq!(run(&e, &format!("HINCRBY h {big_field} 7")), Resp::Integer(7));
    with_hash(&e, b"h", |h| assert!(h.is_table()));
    assert_eq!(run(&e, "HINCRBY h cnt 5"), Resp::Integer(0));
    assert_eq!(run(&e, "HINCRBYFLOAT h flt -3.75"), bulk("0"));
}

#[test]
fn spop_and_srandmember_across_all_three_tiers() {
    let e = engine();

    // Tier 1: IntSet
    for i in 0..20 {
        run(&e, &format!("SADD t_int {i}"));
    }
    with_set(&e, b"t_int", |s| assert!(s.is_intset()));

    // Tier 2: SmallSet
    for i in 0..20 {
        run(&e, &format!("SADD t_small item:{i}"));
    }
    with_set(&e, b"t_small", |s| assert!(s.is_small()));

    // Tier 3: TableSet
    for i in 0..80 {
        run(&e, &format!("SADD t_table item:{i}"));
    }
    with_set(&e, b"t_table", |s| assert!(s.is_table()));

    for (key, initial_len) in [("t_int", 20usize), ("t_small", 20), ("t_table", 80)] {
        let orig = set_members(&e, key);
        assert_eq!(orig.len(), initial_len);

        // SRANDMEMBER single, positive, negative
        let one = bulk_bytes(run(&e, &format!("SRANDMEMBER {key}")));
        assert!(orig.contains(&one));

        let Resp::Array(distinct) = run(&e, &format!("SRANDMEMBER {key} 5")) else {
            panic!("expected array");
        };
        let distinct_set: BTreeSet<Bytes> = distinct.into_iter().map(bulk_bytes).collect();
        assert_eq!(distinct_set.len(), 5);
        assert!(distinct_set.is_subset(&orig));

        let Resp::Array(repeated) = run(&e, &format!("SRANDMEMBER {key} -15")) else {
            panic!("expected array");
        };
        assert_eq!(repeated.len(), 15);
        for item in repeated {
            assert!(orig.contains(&bulk_bytes(item)));
        }

        // SPOP single
        let mut popped = BTreeSet::new();
        let p1 = bulk_bytes(run(&e, &format!("SPOP {key}")));
        assert!(orig.contains(&p1));
        assert!(popped.insert(p1));
        assert_eq!(run(&e, &format!("SCARD {key}")), Resp::Integer((initial_len - 1) as i64));

        // SPOP count < len
        let (Resp::Set(batch) | Resp::Array(batch)) = run(&e, &format!("SPOP {key} 5")) else {
            panic!("expected set/array reply");
        };
        assert_eq!(batch.len(), 5);
        for item in batch {
            let b = bulk_bytes(item);
            assert!(orig.contains(&b));
            assert!(popped.insert(b));
        }
        assert_eq!(run(&e, &format!("SCARD {key}")), Resp::Integer((initial_len - 6) as i64));

        // SPOP count >= len drains remaining and deletes key
        let (Resp::Set(rest) | Resp::Array(rest)) = run(&e, &format!("SPOP {key} 1000")) else {
            panic!("expected set/array reply");
        };
        for item in rest {
            let b = bulk_bytes(item);
            assert!(orig.contains(&b));
            assert!(popped.insert(b));
        }
        assert_eq!(popped, orig);
        assert_eq!(run(&e, &format!("EXISTS {key}")), Resp::Integer(0));
    }
}

#[test]
fn expiry_promotions_and_himport_template_parity() {
    let e = engine();

    // SEXPIRE on non-existent member does NOT promote IntSet or SmallSet.
    run(&e, "SADD si 1 2 3");
    run(&e, "SADD ss a b c");
    assert_eq!(run(&e, "SEXPIRE si 100 MEMBERS 1 999"), Resp::Array(vec![Resp::Integer(-2)]));
    assert_eq!(run(&e, "SEXPIRE ss 100 MEMBERS 1 zzz"), Resp::Array(vec![Resp::Integer(-2)]));
    with_set(&e, b"si", |s| assert!(s.is_intset() && !s.tracks_expiry()));
    with_set(&e, b"ss", |s| assert!(s.is_small() && !s.tracks_expiry()));

    // SEXPIRE on live member promotes to Table and sets listpackex.
    assert_eq!(run(&e, "SEXPIRE si 100 MEMBERS 1 2"), Resp::Array(vec![Resp::Integer(1)]));
    assert_eq!(run(&e, "SEXPIRE ss 100 MEMBERS 1 b"), Resp::Array(vec![Resp::Integer(1)]));
    with_set(&e, b"si", |s| assert!(s.is_table() && s.tracks_expiry()));
    with_set(&e, b"ss", |s| assert!(s.is_table() && s.tracks_expiry()));
    assert_eq!(run(&e, "OBJECT ENCODING si"), bulk("listpackex"));
    assert_eq!(run(&e, "OBJECT ENCODING ss"), bulk("listpackex"));
    assert_eq!(run_at(&e, NOW + 100_000, "SCARD si"), Resp::Integer(2));
    assert_eq!(run_at(&e, NOW + 100_000, "SCARD ss"), Resp::Integer(2));

    // HEXPIRE promotes SmallHash -> Table and reports listpackex.
    run(&e, "HSET hh f1 v1 f2 v2");
    with_hash(&e, b"hh", |h| assert!(h.is_small() && !h.tracks_expiry()));
    assert_eq!(run(&e, "HEXPIRE hh 50 FIELDS 1 f1"), Resp::Array(vec![Resp::Integer(1)]));
    with_hash(&e, b"hh", |h| assert!(h.is_table() && h.tracks_expiry()));
    assert_eq!(run(&e, "OBJECT ENCODING hh"), bulk("listpackex"));
    assert_eq!(run_at(&e, NOW + 50_000, "HGET hh f1"), Resp::Null);
    assert_eq!(run_at(&e, NOW + 50_000, "HGET hh f2"), bulk("v2"));

    // HIMPORT SET stays SmallHash (<= 64 fields) with template-listpack,
    // and preserves template-listpack across Small -> Table promotion at 65 fields!
    let _scope = FieldsetScope::enter(Some(Fieldsets::new()));
    let fields: Vec<String> = (0..64).map(|i| format!("f{i}")).collect();
    let vals: Vec<String> = (0..64).map(|i| format!("v{i}")).collect();
    assert_eq!(run(&e, &format!("HIMPORT PREPARE fs64 {}", fields.join(" "))), Resp::ok());
    assert_eq!(run(&e, &format!("HIMPORT SET ht fs64 {}", vals.join(" "))), Resp::ok());
    with_hash(&e, b"ht", |h| assert!(h.is_small()));
    assert_eq!(run(&e, "OBJECT ENCODING ht"), bulk("template-listpack"));
    // Adding 65th short field promotes to Table while keeping template-listpack!
    assert_eq!(run(&e, "HSET ht f64 v64"), Resp::Integer(1));
    with_hash(&e, b"ht", |h| assert!(h.is_table()));
    assert_eq!(run(&e, "OBJECT ENCODING ht"), bulk("template-listpack"));
    // Adding a > 64 B value clears template-listpack -> hashtable.
    let long = "z".repeat(65);
    assert_eq!(run(&e, &format!("HSET ht f64 {long}")), Resp::Integer(0));
    assert_eq!(run(&e, "OBJECT ENCODING ht"), bulk("hashtable"));
}

#[test]
fn dump_restore_roundtrip_across_all_tiers() {
    let e = engine();

    // Build all tiers.
    run(&e, "SADD s_int -100 0 42 9223372036854775807");
    run(&e, "SADD s_small alpha beta gamma");
    for i in 0..80 {
        run(&e, &format!("SADD s_table m{i}"));
    }
    run(&e, "SADD s_exp x y");
    run(&e, "SEXPIRE s_exp 500 MEMBERS 1 x");

    run(&e, "HSET h_small a 1 b 2 c 3");
    for i in 0..80 {
        run(&e, &format!("HSET h_table k{i} v{i}"));
    }
    run(&e, "HSET h_exp p 1 q 2");
    run(&e, "HEXPIRE h_exp 500 FIELDS 1 p");

    // Round-trip sets.
    for key in ["s_int", "s_small", "s_table", "s_exp"] {
        let payload = bulk_bytes(run(&e, &format!("DUMP {key}")));
        let dst = format!("{key}_restored");
        assert_eq!(
            raw(&e, &[b"RESTORE", dst.as_bytes(), b"0", &payload]),
            Resp::ok()
        );
        assert_eq!(set_members(&e, key), set_members(&e, &dst));
        assert_eq!(
            run(&e, &format!("OBJECT ENCODING {key}")),
            run(&e, &format!("OBJECT ENCODING {dst}"))
        );
    }
    with_set(&e, b"s_int_restored", |s| assert!(s.is_intset()));
    with_set(&e, b"s_small_restored", |s| assert!(s.is_small()));
    with_set(&e, b"s_table_restored", |s| assert!(s.is_table()));
    with_set(&e, b"s_exp_restored", |s| assert!(s.is_table() && s.tracks_expiry()));

    // Round-trip hashes.
    for key in ["h_small", "h_table", "h_exp"] {
        let payload = bulk_bytes(run(&e, &format!("DUMP {key}")));
        let dst = format!("{key}_restored");
        assert_eq!(
            raw(&e, &[b"RESTORE", dst.as_bytes(), b"0", &payload]),
            Resp::ok()
        );
        assert_eq!(hash_entries(&e, key), hash_entries(&e, &dst));
        assert_eq!(
            run(&e, &format!("OBJECT ENCODING {key}")),
            run(&e, &format!("OBJECT ENCODING {dst}"))
        );
    }
    with_hash(&e, b"h_small_restored", |h| assert!(h.is_small()));
    with_hash(&e, b"h_table_restored", |h| assert!(h.is_table()));
    with_hash(&e, b"h_exp_restored", |h| assert!(h.is_table() && h.tracks_expiry()));
}

#[test]
fn used_memory_stays_exact_across_promotions_and_deletions() {
    let e = engine();
    assert_eq!(e.store().used_memory(), 0);

    // IntSet -> SmallSet -> TableSet
    run(&e, "SADD s 1 2 3");
    assert_eq!(e.store().used_memory(), int_reply(run(&e, "MEMORY USAGE s")) as u64);

    run(&e, "SADD s hello");
    with_set(&e, b"s", |s| assert!(s.is_small()));
    assert_eq!(e.store().used_memory(), int_reply(run(&e, "MEMORY USAGE s")) as u64);

    let big = "z".repeat(65);
    run(&e, &format!("SADD s {big}"));
    with_set(&e, b"s", |s| assert!(s.is_table()));
    assert_eq!(e.store().used_memory(), int_reply(run(&e, "MEMORY USAGE s")) as u64);

    // SmallHash -> TableHash
    run(&e, "HSET h a 1 b 2");
    with_hash(&e, b"h", |h| assert!(h.is_small()));
    let expected =
        int_reply(run(&e, "MEMORY USAGE s")) as u64 + int_reply(run(&e, "MEMORY USAGE h")) as u64;
    assert_eq!(e.store().used_memory(), expected);

    run(&e, &format!("HSET h a {big}"));
    with_hash(&e, b"h", |h| assert!(h.is_table()));
    let expected =
        int_reply(run(&e, "MEMORY USAGE s")) as u64 + int_reply(run(&e, "MEMORY USAGE h")) as u64;
    assert_eq!(e.store().used_memory(), expected);

    // Delete both -> exact 0.
    run(&e, "DEL s h");
    assert_eq!(e.store().used_memory(), 0);
}

#[test]
fn ram_footprint_50k_small_hashes_and_50k_int_sets() {
    let e = engine();
    let count = 50_000usize;

    let rss_before = process_rss_bytes();

    // 50,000 tiny 3-field hashes.
    for i in 0..count {
        let key = format!("user:{i:05}");
        let name = format!("u{i}");
        let args = [
            Bytes::from_static(b"HSET"),
            Bytes::from(key),
            Bytes::from_static(b"name"),
            Bytes::from(name),
            Bytes::from_static(b"role"),
            Bytes::from_static(b"member"),
            Bytes::from_static(b"tier"),
            Bytes::from_static(b"gold"),
        ];
        assert_eq!(e.execute_at(&args, NOW), Resp::Integer(3));
    }
    let hash_sample_usage = int_reply(run(&e, "MEMORY USAGE user:25000"));
    let used_after_hashes = e.store().used_memory();
    let rss_after_hashes = process_rss_bytes();

    // Verify all sampled hashes are compact SmallHash and < 160 B each.
    with_hash(&e, b"user:00000", |h| assert!(h.is_small()));
    with_hash(&e, b"user:25000", |h| assert!(h.is_small()));
    with_hash(&e, b"user:49999", |h| assert!(h.is_small()));
    assert!(
        hash_sample_usage < 160,
        "expected 3-field SmallHash MEMORY USAGE < 160 B, got {hash_sample_usage} B"
    );
    let avg_hash_used = used_after_hashes / count as u64;
    assert!(
        avg_hash_used < 160,
        "expected avg used_memory per 3-field hash < 160 B, got {avg_hash_used} B"
    );

    // 50,000 10-element integer sets.
    for i in 0..count {
        let key = format!("iset:{i:05}");
        let base = (i as i64) * 10;
        let mut args = Vec::with_capacity(12);
        args.push(Bytes::from_static(b"SADD"));
        args.push(Bytes::from(key));
        for j in 0..10i64 {
            args.push(Bytes::from((base + j).to_string()));
        }
        assert_eq!(e.execute_at(&args, NOW), Resp::Integer(10));
    }
    let set_sample_usage = int_reply(run(&e, "MEMORY USAGE iset:25000"));
    let used_after_both = e.store().used_memory();
    let set_total_used = used_after_both - used_after_hashes;
    let avg_set_used = set_total_used / count as u64;
    let rss_after_both = process_rss_bytes();

    with_set(&e, b"iset:00000", |s| assert!(s.is_intset()));
    with_set(&e, b"iset:25000", |s| assert!(s.is_intset()));
    with_set(&e, b"iset:49999", |s| assert!(s.is_intset()));
    assert!(
        set_sample_usage < 180,
        "expected 10-int IntSet MEMORY USAGE < 180 B, got {set_sample_usage} B"
    );
    assert!(
        avg_set_used < 180,
        "expected avg used_memory per 10-int set < 180 B, got {avg_set_used} B"
    );

    if let (Some(before), Some(after_h), Some(after_all)) = (rss_before, rss_after_hashes, rss_after_both) {
        let rss_hash_delta = after_h.saturating_sub(before);
        let rss_set_delta = after_all.saturating_sub(after_h);
        let rss_total_delta = after_all.saturating_sub(before);
        // Combined 100k collections (50k 3-field hashes + 50k 10-int sets) must fit well under 40 MiB RSS
        // (compared to ~90+ MiB previously with HashMap + per-element Bytes allocations).
        assert!(
            rss_total_delta < 40 * 1024 * 1024,
            "expected combined RSS delta < 40 MiB, got {:.2} MiB",
            rss_total_delta as f64 / (1024.0 * 1024.0)
        );
        eprintln!(
            "RAM measurement (50k 3-field hashes + 50k 10-int sets):\n\
             - 3-field SmallHash: MEMORY USAGE = {hash_sample_usage} B, avg used_memory = {avg_hash_used} B, total used = {:.2} MiB, RSS delta = {:.2} MiB ({} B/key)\n\
             - 10-int IntSet:     MEMORY USAGE = {set_sample_usage} B, avg used_memory = {avg_set_used} B, total used = {:.2} MiB, RSS delta = {:.2} MiB ({} B/key)\n\
             - Combined:          used_memory = {:.2} MiB, RSS delta = {:.2} MiB",
            used_after_hashes as f64 / (1024.0 * 1024.0),
            rss_hash_delta as f64 / (1024.0 * 1024.0),
            rss_hash_delta / count as u64,
            set_total_used as f64 / (1024.0 * 1024.0),
            rss_set_delta as f64 / (1024.0 * 1024.0),
            rss_set_delta / count as u64,
            used_after_both as f64 / (1024.0 * 1024.0),
            rss_total_delta as f64 / (1024.0 * 1024.0),
        );
    } else {
        eprintln!(
            "RAM measurement (50k 3-field hashes + 50k 10-int sets):\n\
             - 3-field SmallHash: MEMORY USAGE = {hash_sample_usage} B, avg used_memory = {avg_hash_used} B, total used = {:.2} MiB\n\
             - 10-int IntSet:     MEMORY USAGE = {set_sample_usage} B, avg used_memory = {avg_set_used} B, total used = {:.2} MiB\n\
             - Combined:          used_memory = {:.2} MiB",
            used_after_hashes as f64 / (1024.0 * 1024.0),
            set_total_used as f64 / (1024.0 * 1024.0),
            used_after_both as f64 / (1024.0 * 1024.0),
        );
    }

    // Spot-check data integrity and flush cleanly to 0.
    assert_eq!(run(&e, "HGET user:25000 name"), bulk("u25000"));
    assert_eq!(run(&e, "HGET user:25000 role"), bulk("member"));
    assert_eq!(run(&e, "SISMEMBER iset:25000 250009"), Resp::Integer(1));
    assert_eq!(run(&e, "SISMEMBER iset:25000 250010"), Resp::Integer(0));
    assert_eq!(run(&e, "FLUSHALL"), Resp::ok());
    assert_eq!(e.store().used_memory(), 0);
}
