//! Integration tests for `maxmemory`, memory accounting, LRU/random/TTL
//! eviction policies, `BLESS` (`NO-EVICT`) protection, watcher/tracking
//! notifications, multi-DB/transaction behavior, and WAL persistence recovery.

use bytes::Bytes;
use cachyon::engine::Engine;
use cachyon::journal::Journal;
use cachyon::persist::FsyncPolicy;
use cachyon::resp::Resp;
use cachyon::store::{Store, Watch};
use std::path::PathBuf;
use std::sync::Arc;

const NOW: u64 = 1_000_000;
const OOM_ERROR: &str = "OOM command not allowed when used memory > 'maxmemory'.";

fn args(line: &str) -> Vec<Bytes> {
    line.split_whitespace()
        .map(|part| Bytes::copy_from_slice(part.as_bytes()))
        .collect()
}

fn run(engine: &Engine, line: &str) -> Resp {
    engine.execute_at(&args(line), NOW)
}

fn run_in(engine: &Engine, db: u32, now: u64, line: &str) -> Resp {
    engine.execute_in(db, &args(line), now)
}

fn set_bytes(engine: &Engine, key: &str, value_len: usize, now: u64) -> Resp {
    let val = vec![b'x'; value_len];
    engine.execute_at(
        &[
            Bytes::from_static(b"SET"),
            Bytes::copy_from_slice(key.as_bytes()),
            Bytes::from(val),
        ],
        now,
    )
}

fn set_bytes_ex(engine: &Engine, key: &str, value_len: usize, ex_secs: i64, now: u64) -> Resp {
    let val = vec![b'x'; value_len];
    engine.execute_at(
        &[
            Bytes::from_static(b"SET"),
            Bytes::copy_from_slice(key.as_bytes()),
            Bytes::from(val),
            Bytes::from_static(b"EX"),
            Bytes::from(ex_secs.to_string()),
        ],
        now,
    )
}

fn info_field(engine: &Engine, section: &str, field: &str) -> String {
    let text = match run(engine, &format!("INFO {section}")) {
        Resp::Bulk(b) | Resp::Verbatim(b) => String::from_utf8(b.to_vec()).unwrap(),
        other => panic!("unexpected INFO reply: {other:?}"),
    };
    text.lines()
        .find_map(|line| line.strip_prefix(field)?.strip_prefix(':'))
        .unwrap_or_else(|| panic!("missing {field} in {text}"))
        .to_string()
}

fn info_u64(engine: &Engine, section: &str, field: &str) -> u64 {
    info_field(engine, section, field).parse().unwrap()
}

fn is_oom(reply: &Resp) -> bool {
    matches!(reply, Resp::Error(msg) if msg.as_ref() == OOM_ERROR.as_bytes())
}

fn temp_dir(name: &str) -> PathBuf {
    let dir = std::env::temp_dir().join(format!(
        "cachyon-eviction-{name}-{}-{}",
        std::process::id(),
        rand::random::<u64>()
    ));
    std::fs::create_dir_all(&dir).unwrap();
    dir
}

struct TempDir(PathBuf);

impl Drop for TempDir {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.0);
    }
}

#[test]
fn config_maxmemory_and_policy_roundtrip() {
    let e = Engine::new(Store::new(4));

    // Defaults: maxmemory=0 (unlimited), maxmemory-policy=noeviction.
    assert_eq!(info_u64(&e, "memory", "maxmemory"), 0);
    assert_eq!(info_field(&e, "memory", "maxmemory_human"), "0B");
    assert_eq!(info_field(&e, "memory", "maxmemory_policy"), "noeviction");
    assert_eq!(info_u64(&e, "stats", "evicted_keys"), 0);

    for (raw, expected_bytes) in [
        ("2048", 2048u64),
        ("10k", 10_000),
        ("10kb", 10_240),
        ("2m", 2_000_000),
        ("2mb", 2_097_152),
        ("1g", 1_000_000_000),
        ("1gb", 1_073_741_824),
        ("0", 0),
    ] {
        assert_eq!(run(&e, &format!("CONFIG SET maxmemory {raw}")), Resp::ok());
        assert_eq!(info_u64(&e, "memory", "maxmemory"), expected_bytes);
        assert_eq!(
            run(&e, "CONFIG GET maxmemory"),
            Resp::Array(vec![
                Resp::bulk("maxmemory"),
                Resp::bulk(expected_bytes.to_string()),
            ])
        );
    }

    for policy in [
        "allkeys-lru",
        "volatile-lru",
        "allkeys-random",
        "volatile-random",
        "volatile-ttl",
        "noeviction",
    ] {
        assert_eq!(
            run(&e, &format!("CONFIG SET maxmemory-policy {policy}")),
            Resp::ok()
        );
        assert_eq!(info_field(&e, "memory", "maxmemory_policy"), policy);
        assert_eq!(
            run(&e, "CONFIG GET maxmemory-policy"),
            Resp::Array(vec![Resp::bulk("maxmemory-policy"), Resp::bulk(policy)])
        );
    }

    assert!(matches!(
        run(&e, "CONFIG SET maxmemory -10"),
        Resp::Error(_)
    ));
    assert!(matches!(
        run(&e, "CONFIG SET maxmemory-policy invalid-policy"),
        Resp::Error(_)
    ));
}

#[test]
fn memory_accounting_tracks_all_types_and_returns_to_zero() {
    let e = Engine::new(Store::new(4));
    assert_eq!(info_u64(&e, "memory", "used_memory"), 0);

    // Inline string.
    assert_eq!(run(&e, "SET s hello"), Resp::ok());
    let after_inline = info_u64(&e, "memory", "used_memory");
    assert!(after_inline >= 24 + 1 + 5);

    // Same-size inline overwrite keeps used_memory identical.
    assert_eq!(run(&e, "SET s world"), Resp::ok());
    assert_eq!(info_u64(&e, "memory", "used_memory"), after_inline);

    // Boxed string (>512B).
    assert_eq!(set_bytes(&e, "big", 2048, NOW), Resp::ok());
    let after_big = info_u64(&e, "memory", "used_memory");
    assert!(after_big >= after_inline + 2048);

    // Collections mutated in place via get_or_insert_with / get_mut.
    assert_eq!(run(&e, "RPUSH list a b c d"), Resp::Integer(4));
    let after_list = info_u64(&e, "memory", "used_memory");
    assert!(after_list > after_big);

    assert_eq!(run(&e, "HSET hash f1 val1 f2 val2"), Resp::Integer(2));
    let after_hash = info_u64(&e, "memory", "used_memory");
    assert!(after_hash > after_list);

    assert_eq!(run(&e, "SADD set m1 m2 m3"), Resp::Integer(3));
    let after_set = info_u64(&e, "memory", "used_memory");
    assert!(after_set > after_hash);

    assert_eq!(run(&e, "ZADD zset 1 a 2 b"), Resp::Integer(2));
    let after_zset = info_u64(&e, "memory", "used_memory");
    assert!(after_zset > after_set);

    assert_eq!(
        run(&e, "SETRANGE grow 1000 end"),
        Resp::Integer(1003)
    );
    let after_setrange = info_u64(&e, "memory", "used_memory");
    assert!(after_setrange >= after_zset + 1000);

    // Second database accounting + FLUSHDB isolation.
    assert_eq!(run_in(&e, 2, NOW, "SET db2key somevalue"), Resp::ok());
    let with_db2 = info_u64(&e, "memory", "used_memory");
    assert!(with_db2 > after_setrange);

    // FLUSHDB on db 0 leaves db 2 accounted.
    assert_eq!(run(&e, "FLUSHDB"), Resp::ok());
    let only_db2 = info_u64(&e, "memory", "used_memory");
    assert!(only_db2 > 0 && only_db2 < with_db2);

    // FLUSHALL brings used_memory back to exactly 0.
    assert_eq!(run(&e, "FLUSHALL"), Resp::ok());
    assert_eq!(info_u64(&e, "memory", "used_memory"), 0);
}

#[test]
fn noeviction_rejects_writes_with_exact_oom_and_allows_reads_and_del() {
    let e = Engine::new(Store::new(4));
    assert_eq!(run(&e, "CONFIG SET maxmemory 400"), Resp::ok());
    assert_eq!(run(&e, "CONFIG SET maxmemory-policy noeviction"), Resp::ok());

    // Fill until used_memory exceeds 400 bytes.
    assert_eq!(set_bytes(&e, "k1", 200, NOW), Resp::ok());
    assert_eq!(set_bytes(&e, "k2", 200, NOW), Resp::ok());
    assert!(e.store().used_memory() > 400);

    // Every memory-increasing (denyoom) command must fail with the exact Redis 8 OOM error.
    for cmd in [
        "SET k3 value",
        "MSET a 1 b 2",
        "APPEND k1 more",
        "INCR counter",
        "HSET h f v",
        "LPUSH l x",
        "SADD s x",
        "ZADD z 1 x",
        "XADD stream * f v",
        "BLESS SET k1 NO-EVICT",
    ] {
        let reply = run(&e, cmd);
        assert!(is_oom(&reply), "{cmd} expected OOM, got {reply:?}");
    }

    // Wrong-arity SET still returns arity error rather than OOM.
    assert_eq!(
        run(&e, "SET"),
        Resp::error("ERR wrong number of arguments for 'set' command")
    );

    // Read-only, admin, expiry, and freeing commands MUST succeed at OOM.
    assert!(matches!(run(&e, "GET k1"), Resp::Bulk(_)));
    assert!(matches!(run(&e, "MGET k1 k2"), Resp::Array(_)));
    assert_eq!(run(&e, "EXISTS k1 k2"), Resp::Integer(2));
    assert_eq!(run(&e, "TTL k1"), Resp::Integer(-1));
    assert_eq!(run(&e, "DBSIZE"), Resp::Integer(2));
    assert_eq!(run(&e, "PING"), Resp::simple("PONG"));
    assert!(matches!(
        run(&e, "INFO memory"),
        Resp::Bulk(_) | Resp::Verbatim(_)
    ));
    assert!(matches!(run(&e, "CONFIG GET maxmemory"), Resp::Array(_)));
    assert_eq!(run(&e, "EXPIRE k1 60"), Resp::Integer(1));

    // Nothing was evicted under noeviction.
    assert_eq!(info_u64(&e, "stats", "evicted_keys"), 0);

    // DEL frees memory so writes succeed again.
    assert_eq!(run(&e, "DEL k1"), Resp::Integer(1));
    assert!(e.store().used_memory() <= 400);
    assert_eq!(run(&e, "SET k3 small"), Resp::ok());

    // FLUSHALL also works at OOM.
    assert_eq!(set_bytes(&e, "k4", 500, NOW), Resp::ok());
    assert!(is_oom(&run(&e, "SET k5 x")));
    assert_eq!(run(&e, "FLUSHALL"), Resp::ok());
    assert_eq!(e.store().used_memory(), 0);
    assert_eq!(run(&e, "SET k5 x"), Resp::ok());
}

#[test]
fn allkeys_lru_evicts_least_recently_used_and_tracks_evicted_keys() {
    let e = Engine::new(Store::new(4));
    assert_eq!(run(&e, "CONFIG SET maxmemory-policy allkeys-lru"), Resp::ok());

    // Insert 4 keys (~226B each -> ~904B total).
    for i in 1..=4 {
        assert_eq!(set_bytes(&e, &format!("k{i}"), 200, NOW), Resp::ok());
    }
    let four_keys_mem = e.store().used_memory();
    let per_key = four_keys_mem / 4;

    // Limit to hold ~3 keys, then refresh k1 and k2 with GET so k3 is oldest.
    let limit = per_key * 3 + per_key / 2;
    assert_eq!(run(&e, &format!("CONFIG SET maxmemory {limit}")), Resp::ok());
    assert!(matches!(run(&e, "GET k1"), Resp::Bulk(_)));
    assert!(matches!(run(&e, "GET k2"), Resp::Bulk(_)));
    assert!(matches!(run(&e, "GET k4"), Resp::Bulk(_)));

    // Writing k5 triggers eviction: k3 is the least recently used.
    assert_eq!(set_bytes(&e, "k5", 200, NOW), Resp::ok());
    assert_eq!(run(&e, "GET k3"), Resp::Null, "oldest key k3 should be evicted");
    assert!(matches!(run(&e, "GET k1"), Resp::Bulk(_)));
    assert!(matches!(run(&e, "GET k2"), Resp::Bulk(_)));
    assert!(matches!(run(&e, "GET k4"), Resp::Bulk(_)));
    assert!(matches!(run(&e, "GET k5"), Resp::Bulk(_)));
    assert_eq!(info_u64(&e, "stats", "evicted_keys"), 1);

    // CONFIG RESETSTAT resets evicted_keys back to 0.
    assert_eq!(run(&e, "CONFIG RESETSTAT"), Resp::ok());
    assert_eq!(info_u64(&e, "stats", "evicted_keys"), 0);
}

#[test]
fn volatile_lru_evicts_only_expiring_keys_and_ooms_when_none_remain() {
    let e = Engine::new(Store::new(4));
    assert_eq!(run(&e, "CONFIG SET maxmemory-policy volatile-lru"), Resp::ok());

    // Two persistent keys + two volatile keys (~230B each).
    assert_eq!(set_bytes(&e, "p1", 200, NOW), Resp::ok());
    assert_eq!(set_bytes(&e, "p2", 200, NOW), Resp::ok());
    let persist_mem = e.store().used_memory();

    assert_eq!(set_bytes_ex(&e, "v1", 200, 600, NOW), Resp::ok());
    assert_eq!(set_bytes_ex(&e, "v2", 200, 600, NOW), Resp::ok());

    // Set maxmemory slightly below persistent-only footprint so all volatile
    // keys get evicted before OOM, while persistent keys must survive.
    let limit = persist_mem - 10;
    assert_eq!(run(&e, &format!("CONFIG SET maxmemory {limit}")), Resp::ok());

    // Refresh v1 so v2 is strictly older; first write tries to evict below limit:
    // v2 is evicted first, then v1 is evicted, still over limit (only p1, p2 left) -> OOM!
    assert!(matches!(run(&e, "GET v1"), Resp::Bulk(_)));
    let reply = set_bytes(&e, "k_new", 200, NOW);
    assert!(is_oom(&reply), "expected OOM once no volatile keys remain, got {reply:?}");

    assert_eq!(run(&e, "GET v1"), Resp::Null);
    assert_eq!(run(&e, "GET v2"), Resp::Null);
    assert!(matches!(run(&e, "GET p1"), Resp::Bulk(_)));
    assert!(matches!(run(&e, "GET p2"), Resp::Bulk(_)));
    assert_eq!(info_u64(&e, "stats", "evicted_keys"), 2);

    // Now test single-key volatile-lru ordering where limit allows keeping one volatile key.
    assert_eq!(run(&e, "FLUSHALL"), Resp::ok());
    assert_eq!(run(&e, "CONFIG SET maxmemory 0"), Resp::ok());
    assert_eq!(set_bytes(&e, "p1", 200, NOW), Resp::ok());
    assert_eq!(set_bytes_ex(&e, "v_old", 200, 600, NOW), Resp::ok());
    assert_eq!(set_bytes_ex(&e, "v_new", 200, 600, NOW), Resp::ok());
    let three_mem = e.store().used_memory();
    assert_eq!(
        run(&e, &format!("CONFIG SET maxmemory {}", three_mem - 50)),
        Resp::ok()
    );
    assert!(matches!(run(&e, "GET v_new"), Resp::Bulk(_)));
    assert_eq!(set_bytes(&e, "p2", 200, NOW), Resp::ok());
    assert_eq!(run(&e, "GET v_old"), Resp::Null, "v_old should be evicted");
    assert!(matches!(run(&e, "GET v_new"), Resp::Bulk(_)));
    assert!(matches!(run(&e, "GET p1"), Resp::Bulk(_)));
    assert!(matches!(run(&e, "GET p2"), Resp::Bulk(_)));
}

#[test]
fn allkeys_random_bounds_memory_under_load() {
    let e = Engine::new(Store::new(8));
    assert_eq!(run(&e, "CONFIG SET maxmemory-policy allkeys-random"), Resp::ok());
    assert_eq!(run(&e, "CONFIG SET maxmemory 2000"), Resp::ok());

    for i in 0..50 {
        assert_eq!(set_bytes(&e, &format!("rk{i}"), 200, NOW), Resp::ok());
    }
    let evicted = info_u64(&e, "stats", "evicted_keys");
    assert!(evicted >= 35, "expected substantial evictions, got {evicted}");
    // Bounded to at most maxmemory + one newly inserted key (~230B).
    assert!(
        e.store().used_memory() <= 2300,
        "used_memory={} exceeded bound",
        e.store().used_memory()
    );
}

#[test]
fn volatile_random_evicts_only_expiring_keys() {
    let e = Engine::new(Store::new(4));
    assert_eq!(
        run(&e, "CONFIG SET maxmemory-policy volatile-random"),
        Resp::ok()
    );

    for i in 0..4 {
        assert_eq!(set_bytes(&e, &format!("perm{i}"), 200, NOW), Resp::ok());
    }
    let perm_mem = e.store().used_memory();
    for i in 0..6 {
        assert_eq!(set_bytes_ex(&e, &format!("vol{i}"), 200, 300, NOW), Resp::ok());
    }

    assert_eq!(
        run(&e, &format!("CONFIG SET maxmemory {}", perm_mem + 100)),
        Resp::ok()
    );
    assert_eq!(set_bytes(&e, "extra", 50, NOW), Resp::ok());

    // All persistent keys must survive.
    for i in 0..4 {
        assert!(
            matches!(run(&e, &format!("GET perm{i}")), Resp::Bulk(_)),
            "persistent key perm{i} was wrongly evicted"
        );
    }
    assert!(info_u64(&e, "stats", "evicted_keys") >= 5);

    // Lowering maxmemory below persistent keys must OOM without touching them.
    assert_eq!(
        run(&e, &format!("CONFIG SET maxmemory {}", perm_mem - 100)),
        Resp::ok()
    );
    assert!(is_oom(&set_bytes(&e, "fail", 50, NOW)));
    for i in 0..4 {
        assert!(matches!(run(&e, &format!("GET perm{i}")), Resp::Bulk(_)));
    }
}

#[test]
fn volatile_ttl_evicts_soonest_expiring_keys_first() {
    let e = Engine::new(Store::new(4));
    assert_eq!(run(&e, "CONFIG SET maxmemory-policy volatile-ttl"), Resp::ok());

    assert_eq!(set_bytes(&e, "persist", 200, NOW), Resp::ok());
    assert_eq!(set_bytes_ex(&e, "ttl_far", 200, 1000, NOW), Resp::ok());
    assert_eq!(set_bytes_ex(&e, "ttl_mid", 200, 100, NOW), Resp::ok());
    assert_eq!(set_bytes_ex(&e, "ttl_soon", 200, 10, NOW), Resp::ok());
    assert_eq!(set_bytes_ex(&e, "ttl_sooner", 200, 5, NOW), Resp::ok());

    let five_mem = e.store().used_memory();
    let per_key = five_mem / 5;
    // Allow 4 keys (~per_key * 4 + margin): evicting 1 key brings us under limit.
    let limit = five_mem - per_key / 2;
    assert_eq!(run(&e, &format!("CONFIG SET maxmemory {limit}")), Resp::ok());

    // First write evicts ttl_sooner (EX 5).
    assert_eq!(set_bytes_ex(&e, "new1", 200, 2000, NOW), Resp::ok());
    assert_eq!(run(&e, "GET ttl_sooner"), Resp::Null);
    assert!(matches!(run(&e, "GET ttl_soon"), Resp::Bulk(_)));
    assert!(matches!(run(&e, "GET ttl_mid"), Resp::Bulk(_)));
    assert!(matches!(run(&e, "GET ttl_far"), Resp::Bulk(_)));
    assert!(matches!(run(&e, "GET persist"), Resp::Bulk(_)));

    // Second write evicts ttl_soon (EX 10).
    assert_eq!(set_bytes_ex(&e, "new2", 200, 2000, NOW), Resp::ok());
    assert_eq!(run(&e, "GET ttl_soon"), Resp::Null);
    assert!(matches!(run(&e, "GET ttl_mid"), Resp::Bulk(_)));
    assert!(matches!(run(&e, "GET ttl_far"), Resp::Bulk(_)));
    assert!(matches!(run(&e, "GET persist"), Resp::Bulk(_)));
    assert_eq!(info_u64(&e, "stats", "evicted_keys"), 2);
}

#[test]
fn bless_no_evict_protects_keys_under_every_policy() {
    for policy in [
        "allkeys-lru",
        "volatile-lru",
        "allkeys-random",
        "volatile-random",
        "volatile-ttl",
    ] {
        let e = Engine::new(Store::new(4));
        assert_eq!(
            run(&e, &format!("CONFIG SET maxmemory-policy {policy}")),
            Resp::ok()
        );

        // Insert blessed key FIRST (oldest LRU) with the SHORTEST TTL (EX 2),
        // making it the #1 candidate for every policy unless BLESS protects it.
        assert_eq!(set_bytes_ex(&e, "blessed", 200, 2, NOW), Resp::ok());
        assert_eq!(run(&e, "BLESS SET blessed NO-EVICT"), Resp::Integer(1));

        // Insert two unblessed volatile keys with longer TTL and newer LRU.
        assert_eq!(set_bytes_ex(&e, "sac1", 200, 500, NOW), Resp::ok());
        assert_eq!(set_bytes_ex(&e, "sac2", 200, 600, NOW), Resp::ok());

        let blessed_only = 300u64;
        assert_eq!(
            run(&e, &format!("CONFIG SET maxmemory {blessed_only}")),
            Resp::ok()
        );

        // Writing a new key must evict sac1 & sac2, NEVER blessed!
        assert_eq!(set_bytes(&e, "trigger", 50, NOW), Resp::ok(), "{policy}");
        assert!(
            matches!(run(&e, "GET blessed"), Resp::Bulk(_)),
            "{policy}: blessed key was evicted!"
        );
        assert_eq!(run(&e, "GET sac1"), Resp::Null, "{policy}");
        assert_eq!(run(&e, "GET sac2"), Resp::Null, "{policy}");

        // Now make blessed alone exceed maxmemory -> must OOM instead of evicting blessed!
        assert_eq!(run(&e, "DEL trigger"), Resp::Integer(1));
        assert_eq!(run(&e, "CONFIG SET maxmemory 100"), Resp::ok());
        assert!(
            is_oom(&set_bytes(&e, "blocked", 50, NOW)),
            "{policy}: expected OOM when only blessed key remains"
        );
        assert!(
            matches!(run(&e, "GET blessed"), Resp::Bulk(_)),
            "{policy}: blessed key disappeared on OOM"
        );

        // BLESS CLEAR is allowed at OOM and makes the key evictable again.
        assert_eq!(run(&e, "BLESS CLEAR blessed NO-EVICT"), Resp::Integer(1));
        assert_eq!(set_bytes(&e, "after_clear", 50, NOW), Resp::ok(), "{policy}");
        assert_eq!(run(&e, "GET blessed"), Resp::Null, "{policy}");
    }
}

#[test]
fn eviction_invalidates_watch_and_works_inside_multi_exec() {
    let e = Engine::new(Store::new(4));
    assert_eq!(run(&e, "CONFIG SET maxmemory-policy allkeys-lru"), Resp::ok());

    assert_eq!(set_bytes(&e, "watched", 200, NOW), Resp::ok());
    assert_eq!(set_bytes(&e, "newer", 200, NOW), Resp::ok());

    let mut watches: Vec<Watch> = Vec::new();
    e.watch(&[Bytes::from_static(b"watched")], &mut watches);

    // Lower maxmemory and trigger eviction of `watched`.
    assert_eq!(run(&e, "CONFIG SET maxmemory 300"), Resp::ok());
    assert_eq!(set_bytes(&e, "trigger", 200, NOW), Resp::ok());
    assert_eq!(run(&e, "GET watched"), Resp::Null);

    // EXEC must abort (NullArray) because the watched key was evicted.
    let (reply, _) = e.exec_at(
        &[args("SET other 1")],
        &mut watches,
        |_| None,
        NOW,
    );
    assert_eq!(reply, Resp::NullArray);
    assert_eq!(run(&e, "GET other"), Resp::Null);

    // Running a write inside MULTI/EXEC when over maxmemory must not deadlock
    // or panic (evicts from held shards or returns OOM cleanly).
    let (reply, _) = e.exec_at(
        &[args("SET trigger updated"), args("GET trigger")],
        &mut watches,
        |_| None,
        NOW,
    );
    assert!(matches!(reply, Resp::Array(ref items) if items.len() == 2));
}

#[test]
fn multi_db_eviction_and_wal_persistence_recovery() {
    let dir = TempDir(temp_dir("wal"));
    let mut e = Engine::new(Store::new(4));
    let (journal, _) = Journal::open(&e, &dir.0, FsyncPolicy::Always, 0).unwrap();
    e.set_journal(Arc::clone(&journal));

    assert_eq!(run(&e, "CONFIG SET maxmemory-policy allkeys-lru"), Resp::ok());

    // Populate db 0 and db 2 with a mix of blessed and unblessed keys.
    assert_eq!(set_bytes(&e, "db0_old", 200, NOW), Resp::ok());
    assert_eq!(
        e.execute_in(
            2,
            &[
                Bytes::from_static(b"SET"),
                Bytes::from_static(b"db2_old"),
                Bytes::from(vec![b'y'; 200]),
            ],
            NOW,
        ),
        Resp::ok()
    );
    assert_eq!(set_bytes(&e, "db0_blessed", 200, NOW), Resp::ok());
    assert_eq!(run(&e, "BLESS SET db0_blessed NO-EVICT"), Resp::Integer(1));
    assert_eq!(set_bytes(&e, "db0_hot", 200, NOW), Resp::ok());

    // Keep db0_hot fresh, then set maxmemory so db0_old and db2_old get evicted.
    assert!(matches!(run(&e, "GET db0_hot"), Resp::Bulk(_)));
    assert_eq!(run(&e, "CONFIG SET maxmemory 550"), Resp::ok());
    assert_eq!(set_bytes(&e, "db0_new", 200, NOW), Resp::ok());
    assert!(info_u64(&e, "stats", "evicted_keys") >= 2);
    assert_eq!(run(&e, "GET db0_old"), Resp::Null);
    assert_eq!(run_in(&e, 2, NOW, "GET db2_old"), Resp::Null);
    assert!(matches!(run(&e, "GET db0_blessed"), Resp::Bulk(_)));

    // Also test partial eviction followed by OOM: lift limit briefly to bless
    // everything left and add one unblessed key, then set tiny maxmemory and
    // write -> evicts the unblessed key (must be logged to WAL!) and fails
    // with OOM!
    assert_eq!(run(&e, "CONFIG SET maxmemory 0"), Resp::ok());
    assert_eq!(run(&e, "BLESS SET db0_hot NO-EVICT"), Resp::Integer(1));
    assert_eq!(run(&e, "BLESS SET db0_new NO-EVICT"), Resp::Integer(1));
    assert_eq!(set_bytes(&e, "partial_victim", 200, NOW), Resp::ok());
    assert_eq!(run(&e, "CONFIG SET maxmemory 100"), Resp::ok());
    assert!(is_oom(&set_bytes(&e, "oom_write", 50, NOW)));
    assert_eq!(run(&e, "GET partial_victim"), Resp::Null);

    // Capture exact live state before closing.
    let live_db0: Vec<(String, Resp, Resp)> = [
        "db0_old",
        "db0_blessed",
        "db0_hot",
        "db0_new",
        "partial_victim",
        "oom_write",
    ]
    .iter()
    .map(|k| {
        (
            (*k).to_string(),
            run(&e, &format!("GET {k}")),
            run(&e, &format!("BLESS GET {k}")),
        )
    })
    .collect();
    let live_db2 = run_in(&e, 2, NOW, "GET db2_old");

    journal.close().unwrap();
    drop(e);
    drop(journal);

    // Recover from WAL into a brand-new Engine and verify 100% identical state.
    let recovered = Engine::new(Store::new(4));
    let (recovered_journal, _) =
        Journal::open(&recovered, &dir.0, FsyncPolicy::Always, 0).unwrap();

    for (k, expected_val, expected_bless) in &live_db0 {
        assert_eq!(
            &run(&recovered, &format!("GET {k}")),
            expected_val,
            "recovered db0 value mismatch for {k}"
        );
        assert_eq!(
            &run(&recovered, &format!("BLESS GET {k}")),
            expected_bless,
            "recovered db0 bless mismatch for {k}"
        );
    }
    assert_eq!(run_in(&recovered, 2, NOW, "GET db2_old"), live_db2);

    recovered_journal.close().unwrap();
}

#[test]
fn expired_keys_are_reaped_before_oom() {
    for policy in ["noeviction", "allkeys-lru"] {
        let e = Engine::new(Store::new(4));
        assert_eq!(
            run(&e, &format!("CONFIG SET maxmemory-policy {policy}")),
            Resp::ok()
        );
        assert_eq!(set_bytes_ex(&e, "e1", 200, 5, NOW), Resp::ok());
        assert_eq!(set_bytes_ex(&e, "e2", 200, 5, NOW), Resp::ok());
        assert_eq!(run(&e, "CONFIG SET maxmemory 300"), Resp::ok());

        // Still alive at NOW + 1000: noeviction rejects.
        if policy == "noeviction" {
            assert!(is_oom(&set_bytes(&e, "fresh", 100, NOW + 1_000)));
        }
        // Past expiry at NOW + 10_000: dead keys are reaped as expired (not evicted).
        assert_eq!(set_bytes(&e, "fresh", 100, NOW + 10_000), Resp::ok(), "{policy}");
        assert_eq!(info_u64(&e, "stats", "evicted_keys"), 0, "{policy}");
        assert!(info_u64(&e, "stats", "expired_keys") >= 1, "{policy}");
    }
}

#[test]
fn lua_script_writes_respect_maxmemory_and_eviction() {
    let e = Engine::new(Store::new(4));
    assert_eq!(run(&e, "CONFIG SET maxmemory-policy noeviction"), Resp::ok());
    assert_eq!(set_bytes(&e, "a", 200, NOW), Resp::ok());
    assert_eq!(set_bytes(&e, "b", 200, NOW), Resp::ok());
    assert_eq!(run(&e, "CONFIG SET maxmemory 300"), Resp::ok());

    // A Lua write under noeviction returns the OOM error.
    let script_write = e.execute_at(
        &[
            Bytes::from_static(b"EVAL"),
            Bytes::from_static(b"return redis.call('SET', 'c', 'val')"),
            Bytes::from_static(b"0"),
        ],
        NOW,
    );
    assert!(
        matches!(&script_write, Resp::Error(msg) if String::from_utf8_lossy(msg).contains("OOM")),
        "expected OOM from EVAL write, got {script_write:?}"
    );

    // Switching to allkeys-lru lets the Lua write evict and succeed cleanly
    // while holding all shards.
    assert_eq!(run(&e, "CONFIG SET maxmemory-policy allkeys-lru"), Resp::ok());
    let script_write_ok = e.execute_at(
        &[
            Bytes::from_static(b"EVAL"),
            Bytes::from_static(b"return redis.call('SET', 'c', 'val')"),
            Bytes::from_static(b"0"),
        ],
        NOW,
    );
    assert_eq!(script_write_ok, Resp::ok());
    assert_eq!(run(&e, "GET c"), Resp::bulk("val"));
    assert!(info_u64(&e, "stats", "evicted_keys") >= 1);
}

#[test]
fn concurrent_allkeys_lru_avoids_false_oom_and_respects_blessed() {
    use std::sync::atomic::{AtomicUsize, Ordering};
    use std::sync::Arc;

    let e = Arc::new(Engine::new(Store::new(16)));
    assert_eq!(run(&e, "CONFIG SET maxmemory-policy allkeys-lru"), Resp::ok());
    // Seed 200 keys (~400 B each) and set maxmemory tight enough to force constant eviction.
    for i in 0..200 {
        run(&e, &format!("SET seed:{i} {}", "s".repeat(256)));
    }
    let target = (e.store().used_memory() * 3 / 4).max(16_384);
    assert_eq!(
        run(&e, &format!("CONFIG SET maxmemory {target}")),
        Resp::ok()
    );

    let ooms = Arc::new(AtomicUsize::new(0));
    let mut threads = Vec::new();
    let payload = "p".repeat(256);
    for tid in 0..16 {
        let e = Arc::clone(&e);
        let ooms = Arc::clone(&ooms);
        let payload = payload.clone();
        threads.push(std::thread::spawn(move || {
            for i in 0..200 {
                let k = format!("w:{tid}:{i}");
                let r = e.execute_at(
                    &[
                        Bytes::from_static(b"SET"),
                        Bytes::from(k),
                        Bytes::from(payload.clone()),
                    ],
                    NOW + i as u64,
                );
                if is_oom(&r) {
                    ooms.fetch_add(1, Ordering::Relaxed);
                } else {
                    assert_eq!(r, Resp::ok());
                }
            }
        }));
    }
    for t in threads {
        t.join().unwrap();
    }
    assert_eq!(
        ooms.load(Ordering::Relaxed),
        0,
        "concurrent allkeys-lru with evictable keys should not return false OOM"
    );

    // When only BLESSed keys remain above maxmemory, writes must still return OOM.
    let e2 = Engine::new(Store::new(4));
    assert_eq!(run(&e2, "CONFIG SET maxmemory-policy allkeys-lru"), Resp::ok());
    assert_eq!(run(&e2, &format!("SET pinned {}", "b".repeat(4096))), Resp::ok());
    assert_eq!(run(&e2, "BLESS SET pinned NO-EVICT"), Resp::Integer(1));
    assert_eq!(run(&e2, "CONFIG SET maxmemory 1024"), Resp::ok());
    assert!(is_oom(&run(&e2, "SET blocked x")));
    assert_eq!(run(&e2, "GET pinned"), Resp::bulk("b".repeat(4096)));
}
