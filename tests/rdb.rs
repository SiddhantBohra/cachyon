//! Unit, integration, corruption, CLI, and live Redis 8.12.2 bidirectional E2E
//! tests for native Redis `.rdb` import and export (`src/rdb.rs`).

use bytes::{Buf, Bytes, BytesMut};
use cachyon::config_file;
use cachyon::engine::Engine;
use cachyon::journal::{Journal, DEFAULT_SNAPSHOT_THRESHOLD};
use cachyon::persist::FsyncPolicy;
use cachyon::rdb::{
    load_rdb_bytes, load_rdb_file, save_rdb_bytes, save_rdb_bytes_with_stats, save_rdb_file,
    RdbError, WRITE_RDB_VERSION,
};
use cachyon::resp::{parse, ParseError, Resp};
use cachyon::store::{now_ms, Store};
use std::fs;
use std::io::{BufRead, BufReader, Read, Write};
use std::net::{TcpListener, TcpStream};
use std::path::{Path, PathBuf};
use std::process::{Child, Command, Stdio};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::mpsc;
use std::sync::Arc;
use std::time::{Duration, Instant};

struct TempDir(PathBuf);

impl TempDir {
    fn new(tag: &str) -> TempDir {
        static NEXT: AtomicU64 = AtomicU64::new(0);
        let name = format!(
            "cachyon-rdb-{tag}-{}-{}",
            std::process::id(),
            NEXT.fetch_add(1, Ordering::Relaxed)
        );
        let path = std::env::temp_dir().join(name);
        let _ = fs::remove_dir_all(&path);
        fs::create_dir_all(&path).unwrap();
        TempDir(path)
    }

    fn path(&self) -> &Path {
        &self.0
    }
}

impl Drop for TempDir {
    fn drop(&mut self) {
        let _ = fs::remove_dir_all(&self.0);
    }
}

fn cmd(engine: &Engine, db: u32, parts: &[&[u8]], now: u64) -> Resp {
    let args: Vec<Bytes> = parts.iter().map(|p| Bytes::copy_from_slice(p)).collect();
    engine.execute_in(db, &args, now)
}

fn cmd_s(engine: &Engine, db: u32, parts: &[&str], now: u64) -> Resp {
    let args: Vec<Bytes> = parts
        .iter()
        .map(|p| Bytes::copy_from_slice(p.as_bytes()))
        .collect();
    engine.execute_in(db, &args, now)
}

fn bulk_bytes(resp: &Resp) -> &[u8] {
    match resp {
        Resp::Bulk(b) => b.as_ref(),
        other => panic!("expected Bulk, got {other:?}"),
    }
}

fn int_val(resp: &Resp) -> i64 {
    match resp {
        Resp::Integer(n) => *n,
        other => panic!("expected Integer, got {other:?}"),
    }
}

fn populate_rich_dataset(engine: &Engine, now: u64, include_json_and_array: bool) {
    // Strings: empty, plain, integers (i8, i16, i32, i64), binary, LZF-compressible
    assert_eq!(cmd(engine, 0, &[b"SET", b"str:empty", b""], now), Resp::ok());
    assert_eq!(
        cmd(engine, 0, &[b"SET", b"str:plain", b"hello world"], now),
        Resp::ok()
    );
    assert_eq!(cmd(engine, 0, &[b"SET", b"str:i8", b"-42"], now), Resp::ok());
    assert_eq!(
        cmd(engine, 0, &[b"SET", b"str:i16", b"12345"], now),
        Resp::ok()
    );
    assert_eq!(
        cmd(engine, 0, &[b"SET", b"str:i32", b"1000000"], now),
        Resp::ok()
    );
    assert_eq!(
        cmd(engine, 0, &[b"SET", b"str:i64", b"9223372036854775807"], now),
        Resp::ok()
    );
    let bin = b"\x00\x01\x02hello\xff\xfe\x00";
    assert_eq!(cmd(engine, 0, &[b"SET", b"str:bin", bin], now), Resp::ok());
    let lzf = "cachyon-redis-rdb-lzf-pattern-".repeat(64);
    assert_eq!(
        cmd(engine, 0, &[b"SET", b"str:lzf", lzf.as_bytes()], now),
        Resp::ok()
    );

    // Expiring string (live) and already-expired string (expires at now + 10ms)
    let live_exp = (now + 600_000).to_string();
    assert_eq!(
        cmd_s(engine, 0, &["SET", "str:ttl", "alive", "PXAT", &live_exp], now),
        Resp::ok()
    );

    // Lists: small listpack + large multi-node quicklist with plain >8KB element
    assert_eq!(
        cmd_s(engine, 0, &["RPUSH", "list:small", "one", "two", "3"], now),
        Resp::Integer(3)
    );
    let big_elem = "L".repeat(9000);
    assert_eq!(
        cmd_s(engine, 0, &["RPUSH", "list:large", "head", &big_elem, "tail"], now),
        Resp::Integer(3)
    );

    // Hashes: listpack, hashtable (>64B value), listpackex (field expiry), hashtable metadata (field expiry)
    assert_eq!(
        cmd_s(engine, 0, &["HSET", "hash:lp", "f1", "v1", "f2", "42"], now),
        Resp::Integer(2)
    );
    let long_val = "V".repeat(100);
    assert_eq!(
        cmd_s(engine, 0, &["HSET", "hash:ht", "big", &long_val, "k", "v"], now),
        Resp::Integer(2)
    );
    assert_eq!(
        cmd_s(
            engine,
            0,
            &["HSET", "hash:ex_lp", "ephem", "val1", "perm", "val2"],
            now
        ),
        Resp::Integer(2)
    );
    let field_exp = (now + 300_000).to_string();
    assert!(matches!(
        cmd_s(
            engine,
            0,
            &["HPEXPIREAT", "hash:ex_lp", &field_exp, "FIELDS", "1", "ephem"],
            now
        ),
        Resp::Array(_)
    ));
    assert_eq!(
        cmd_s(
            engine,
            0,
            &["HSET", "hash:ex_ht", "bigfield", &long_val, "stay", "ok"],
            now
        ),
        Resp::Integer(2)
    );
    assert!(matches!(
        cmd_s(
            engine,
            0,
            &[
                "HPEXPIREAT",
                "hash:ex_ht",
                &field_exp,
                "FIELDS",
                "1",
                "bigfield"
            ],
            now
        ),
        Resp::Array(_)
    ));

    // Sets: intset, listpack, hashtable, listpackex (member expiry), set metadata (member expiry)
    assert_eq!(
        cmd_s(engine, 0, &["SADD", "set:int", "-10", "0", "42", "99999"], now),
        Resp::Integer(4)
    );
    assert_eq!(
        cmd_s(engine, 0, &["SADD", "set:lp", "alpha", "beta", "gamma"], now),
        Resp::Integer(3)
    );
    let long_member = "M".repeat(100);
    assert_eq!(
        cmd_s(engine, 0, &["SADD", "set:ht", &long_member, "short"], now),
        Resp::Integer(2)
    );
    assert_eq!(
        cmd_s(engine, 0, &["SADD", "set:ex_lp", "m_exp", "m_perm"], now),
        Resp::Integer(2)
    );
    let mem_exp = (now + 400_000).to_string();
    assert!(matches!(
        cmd_s(
            engine,
            0,
            &["SPEXPIREAT", "set:ex_lp", &mem_exp, "MEMBERS", "1", "m_exp"],
            now
        ),
        Resp::Array(_)
    ));
    assert_eq!(
        cmd_s(engine, 0, &["SADD", "set:ex_ht", &long_member, "keep"], now),
        Resp::Integer(2)
    );
    assert!(matches!(
        cmd_s(
            engine,
            0,
            &[
                "SPEXPIREAT",
                "set:ex_ht",
                &mem_exp,
                "MEMBERS",
                "1",
                &long_member
            ],
            now
        ),
        Resp::Array(_)
    ));

    // ZSets: listpack + binary-score (>64B member) + infinities
    assert_eq!(
        cmd_s(
            engine,
            0,
            &["ZADD", "zset:lp", "-inf", "neg", "1.5", "mid", "+inf", "pos"],
            now
        ),
        Resp::Integer(3)
    );
    assert_eq!(
        cmd_s(
            engine,
            0,
            &["ZADD", "zset:bin", "3.25", &long_member, "-2.5", "small"],
            now
        ),
        Resp::Integer(2)
    );

    // Stream: entries, deleted entry, consumer group, pending delivery
    assert_eq!(
        cmd_s(engine, 0, &["XADD", "stream:1", "1000-0", "k", "v1"], now),
        Resp::bulk("1000-0")
    );
    assert_eq!(
        cmd_s(engine, 0, &["XADD", "stream:1", "1000-1", "k", "v2"], now),
        Resp::bulk("1000-1")
    );
    assert_eq!(
        cmd_s(engine, 0, &["XADD", "stream:1", "1000-2", "k", "v3"], now),
        Resp::bulk("1000-2")
    );
    assert_eq!(
        cmd_s(engine, 0, &["XDEL", "stream:1", "1000-1"], now),
        Resp::Integer(1)
    );
    assert_eq!(
        cmd_s(engine, 0, &["XGROUP", "CREATE", "stream:1", "grp1", "0"], now),
        Resp::ok()
    );
    assert!(matches!(
        cmd_s(
            engine,
            0,
            &[
                "XREADGROUP",
                "GROUP",
                "grp1",
                "c1",
                "COUNT",
                "1",
                "STREAMS",
                "stream:1",
                ">"
            ],
            now
        ),
        Resp::Array(_)
    ));

    // HyperLogLog
    assert_eq!(
        cmd_s(engine, 0, &["PFADD", "hll:1", "a", "b", "c", "d", "e"], now),
        Resp::Integer(1)
    );

    // Geo
    assert_eq!(
        cmd_s(
            engine,
            0,
            &[
                "GEOADD",
                "geo:1",
                "13.361389",
                "38.115556",
                "Palermo",
                "15.087269",
                "37.502669",
                "Catania"
            ],
            now
        ),
        Resp::Integer(2)
    );

    // VectorSet
    assert_eq!(
        cmd_s(
            engine,
            0,
            &[
                "VADD",
                "vec:1",
                "VALUES",
                "3",
                "1.0",
                "0.0",
                "0.0",
                "e1",
                "SETATTR",
                r#"{"tag":"a"}"#
            ],
            now
        ),
        Resp::Integer(1)
    );
    assert_eq!(
        cmd_s(
            engine,
            0,
            &[
                "VADD",
                "vec:1",
                "VALUES",
                "3",
                "0.0",
                "1.0",
                "0.0",
                "e2",
                "SETATTR",
                r#"{"tag":"b"}"#
            ],
            now
        ),
        Resp::Integer(1)
    );

    // Multi-DB keys
    assert_eq!(
        cmd_s(engine, 3, &["SET", "db3:key", "in-db-3"], now),
        Resp::ok()
    );
    assert_eq!(
        cmd_s(engine, 15, &["SET", "db15:key", "in-db-15"], now),
        Resp::ok()
    );

    // Lua Function library
    let lua_lib = "#!lua name=rdbtestlib\nredis.register_function('add_pair', function(keys, args) return tonumber(args[1]) + tonumber(args[2]) end)";
    assert_eq!(
        cmd_s(engine, 0, &["FUNCTION", "LOAD", "REPLACE", lua_lib], now),
        Resp::bulk("rdbtestlib")
    );

    if include_json_and_array {
        // JSON document
        assert_eq!(
            cmd_s(
                engine,
                0,
                &["JSON.SET", "json:1", "$", r#"{"a":1,"b":[true,"hi"]}"#],
                now
            ),
            Resp::ok()
        );
        // Cachyon-only Array (skipped gracefully during RDB export)
        assert_eq!(
            cmd_s(engine, 0, &["ARSET", "arr:1", "0", "hello"], now),
            Resp::Integer(1)
        );
    }
}

#[test]
fn round_trip_all_types_multidb_ttls_and_functions() {
    let now = 1_750_000_000_000u64;
    let src = Engine::new(Store::new(4));
    populate_rich_dataset(&src, now, true);

    let (rdb_bytes, save_stats) = save_rdb_bytes_with_stats(&src, now);
    assert_eq!(save_stats.rdb_version, WRITE_RDB_VERSION);
    assert_eq!(save_stats.skipped_unsupported, 1); // arr:1 skipped
    assert_eq!(save_stats.functions_saved, 1);
    assert_eq!(save_stats.databases, 3); // db 0, 3, 15
    assert_eq!(save_stats.bytes as usize, rdb_bytes.len());
    assert!(rdb_bytes.starts_with(b"REDIS0017"));

    let dst = Engine::new(Store::new(4));
    let load_stats = load_rdb_bytes(&dst, &rdb_bytes, now).unwrap();
    assert_eq!(load_stats.rdb_version, WRITE_RDB_VERSION);
    assert_eq!(load_stats.keys_loaded, save_stats.keys_saved);
    assert_eq!(load_stats.expired_skipped, 0);
    assert_eq!(load_stats.functions_loaded, 1);
    assert_eq!(load_stats.databases, 3);

    // Verify Strings
    assert_eq!(cmd_s(&dst, 0, &["GET", "str:empty"], now), Resp::bulk(""));
    assert_eq!(
        cmd_s(&dst, 0, &["GET", "str:plain"], now),
        Resp::bulk("hello world")
    );
    assert_eq!(cmd_s(&dst, 0, &["GET", "str:i8"], now), Resp::bulk("-42"));
    assert_eq!(
        cmd_s(&dst, 0, &["GET", "str:i16"], now),
        Resp::bulk("12345")
    );
    assert_eq!(
        cmd_s(&dst, 0, &["GET", "str:i32"], now),
        Resp::bulk("1000000")
    );
    assert_eq!(
        cmd_s(&dst, 0, &["GET", "str:i64"], now),
        Resp::bulk("9223372036854775807")
    );
    assert_eq!(
        bulk_bytes(&cmd_s(&dst, 0, &["GET", "str:bin"], now)),
        b"\x00\x01\x02hello\xff\xfe\x00"
    );
    assert_eq!(
        bulk_bytes(&cmd_s(&dst, 0, &["GET", "str:lzf"], now)),
        "cachyon-redis-rdb-lzf-pattern-".repeat(64).as_bytes()
    );
    assert_eq!(
        cmd_s(&dst, 0, &["GET", "str:ttl"], now),
        Resp::bulk("alive")
    );
    assert_eq!(
        cmd_s(&dst, 0, &["PEXPIRETIME", "str:ttl"], now),
        Resp::Integer((now + 600_000) as i64)
    );

    // Verify Lists
    assert_eq!(
        cmd_s(&dst, 0, &["LRANGE", "list:small", "0", "-1"], now),
        Resp::Array(vec![Resp::bulk("one"), Resp::bulk("two"), Resp::bulk("3")])
    );
    assert_eq!(
        cmd_s(&dst, 0, &["LRANGE", "list:large", "0", "-1"], now),
        Resp::Array(vec![
            Resp::bulk("head"),
            Resp::bulk("L".repeat(9000)),
            Resp::bulk("tail")
        ])
    );

    // Verify Hashes + field expiries
    assert_eq!(
        cmd_s(&dst, 0, &["HGET", "hash:lp", "f1"], now),
        Resp::bulk("v1")
    );
    assert_eq!(
        cmd_s(&dst, 0, &["HGET", "hash:lp", "f2"], now),
        Resp::bulk("42")
    );
    assert_eq!(
        cmd_s(&dst, 0, &["HGET", "hash:ht", "big"], now),
        Resp::bulk("V".repeat(100))
    );
    assert_eq!(
        cmd_s(&dst, 0, &["HPEXPIRETIME", "hash:ex_lp", "FIELDS", "2", "ephem", "perm"], now),
        Resp::Array(vec![
            Resp::Integer((now + 300_000) as i64),
            Resp::Integer(-1)
        ])
    );
    assert_eq!(
        cmd_s(&dst, 0, &["HPEXPIRETIME", "hash:ex_ht", "FIELDS", "2", "bigfield", "stay"], now),
        Resp::Array(vec![
            Resp::Integer((now + 300_000) as i64),
            Resp::Integer(-1)
        ])
    );

    // Verify Sets + member expiries
    assert_eq!(cmd_s(&dst, 0, &["SCARD", "set:int"], now), Resp::Integer(4));
    assert_eq!(
        cmd_s(&dst, 0, &["SISMEMBER", "set:int", "-10"], now),
        Resp::Integer(1)
    );
    assert_eq!(cmd_s(&dst, 0, &["SCARD", "set:lp"], now), Resp::Integer(3));
    assert_eq!(cmd_s(&dst, 0, &["SCARD", "set:ht"], now), Resp::Integer(2));
    assert_eq!(
        cmd_s(
            &dst,
            0,
            &["SPEXPIRETIME", "set:ex_lp", "MEMBERS", "2", "m_exp", "m_perm"],
            now
        ),
        Resp::Array(vec![
            Resp::Integer((now + 400_000) as i64),
            Resp::Integer(-1)
        ])
    );
    let long_member = "M".repeat(100);
    assert_eq!(
        cmd_s(
            &dst,
            0,
            &["SPEXPIRETIME", "set:ex_ht", "MEMBERS", "2", &long_member, "keep"],
            now
        ),
        Resp::Array(vec![
            Resp::Integer((now + 400_000) as i64),
            Resp::Integer(-1)
        ])
    );

    // Verify ZSets
    assert_eq!(
        cmd_s(&dst, 0, &["ZSCORE", "zset:lp", "neg"], now),
        Resp::bulk("-inf")
    );
    assert_eq!(
        cmd_s(&dst, 0, &["ZSCORE", "zset:lp", "mid"], now),
        Resp::bulk("1.5")
    );
    assert_eq!(
        cmd_s(&dst, 0, &["ZSCORE", "zset:lp", "pos"], now),
        Resp::bulk("inf")
    );
    assert_eq!(
        cmd_s(&dst, 0, &["ZSCORE", "zset:bin", &long_member], now),
        Resp::bulk("3.25")
    );

    // Verify Stream + consumer group + pending
    assert_eq!(
        cmd_s(&dst, 0, &["XLEN", "stream:1"], now),
        Resp::Integer(2)
    );
    let pending = cmd_s(&dst, 0, &["XPENDING", "stream:1", "grp1"], now);
    match pending {
        Resp::Array(items) => assert_eq!(items[0], Resp::Integer(1)),
        other => panic!("unexpected XPENDING reply: {other:?}"),
    }

    // Verify HyperLogLog, Geo, VectorSet, JSON
    assert_eq!(
        cmd_s(&dst, 0, &["PFCOUNT", "hll:1"], now),
        Resp::Integer(5)
    );
    assert!(matches!(
        cmd_s(&dst, 0, &["GEOPOS", "geo:1", "Palermo", "Catania"], now),
        Resp::Array(ref a) if a.len() == 2 && matches!(a[0], Resp::Array(_))
    ));
    assert_eq!(
        cmd_s(&dst, 0, &["VCARD", "vec:1"], now),
        Resp::Integer(2)
    );
    assert_eq!(
        cmd_s(&dst, 0, &["VGETATTR", "vec:1", "e1"], now),
        Resp::bulk(r#"{"tag":"a"}"#)
    );
    assert_eq!(
        cmd_s(&dst, 0, &["JSON.GET", "json:1", "$.a"], now),
        Resp::bulk("[1]")
    );
    // Cachyon-only Array was skipped
    assert_eq!(cmd_s(&dst, 0, &["EXISTS", "arr:1"], now), Resp::Integer(0));

    // Verify Multi-DB isolation
    assert_eq!(cmd_s(&dst, 0, &["GET", "db3:key"], now), Resp::Null);
    assert_eq!(
        cmd_s(&dst, 3, &["GET", "db3:key"], now),
        Resp::bulk("in-db-3")
    );
    assert_eq!(
        cmd_s(&dst, 15, &["GET", "db15:key"], now),
        Resp::bulk("in-db-15")
    );

    // Verify Lua function
    assert_eq!(
        cmd_s(&dst, 0, &["FCALL", "add_pair", "0", "19", "23"], now),
        Resp::Integer(42)
    );

    // Verify expired key skipping when loading at a future `now`
    let future = Engine::new(Store::new(4));
    let stats_future = load_rdb_bytes(&future, &rdb_bytes, now + 1_000_000).unwrap();
    assert_eq!(stats_future.expired_skipped, 1);
    assert_eq!(
        cmd_s(&future, 0, &["GET", "str:ttl"], now + 1_000_000),
        Resp::Null
    );
}

/// Build a synthetic RDB buffer with `header`, `body`, `0xFF`, and CRC64 (or 0).
fn make_rdb(header: &[u8], body: &[u8], zero_crc: bool) -> Vec<u8> {
    let mut out = Vec::new();
    out.extend_from_slice(header);
    out.extend_from_slice(body);
    out.push(0xFF);
    let crc = if zero_crc { 0u64 } else { crc64(&out) };
    out.extend_from_slice(&crc.to_le_bytes());
    out
}

fn crc64(data: &[u8]) -> u64 {
    const POLY: u64 = 0x95ac_9329_ac4b_c9b5;
    let mut crc = 0u64;
    for &byte in data {
        crc ^= u64::from(byte);
        for _ in 0..8 {
            crc = if crc & 1 == 1 {
                (crc >> 1) ^ POLY
            } else {
                crc >> 1
            };
        }
    }
    crc
}

#[test]
fn handles_opcodes_expiretime_idle_freq_module_aux_slot_info_and_versions() {
    let now = 1_750_000_000_000u64;
    let live_secs: u32 = ((now / 1000) + 600) as u32;
    let past_secs: u32 = ((now / 1000) - 60) as u32;

    let mut body = Vec::new();
    // AUX
    body.extend_from_slice(&[0xFA, 0x03, b'f', b'o', b'o', 0x03, b'b', b'a', b'r']);
    // MODULE_AUX (0xF7): module_id=42, when_opcode=UINT(2), when=1, SINT(1)=7, FLOAT(3)=1.0, DOUBLE(4)=2.0, STRING(5)="hi", EOF(0)
    body.push(0xF7);
    body.push(42); // module_id (6-bit len)
    body.push(2); // MODULE_OPCODE_UINT
    body.push(1); // when = AUX_BEFORE_RDB
    body.push(1); // SINT
    body.push(7); // val
    body.push(3); // FLOAT
    body.extend_from_slice(&1.0f32.to_le_bytes());
    body.push(4); // DOUBLE
    body.extend_from_slice(&2.0f64.to_le_bytes());
    body.push(5); // STRING
    body.extend_from_slice(&[2, b'h', b'i']);
    body.push(0); // MODULE_OPCODE_EOF
    // SELECTDB 2, RESIZEDB 2 2, SLOT_INFO 10 2 2
    body.extend_from_slice(&[0xFE, 2, 0xFB, 2, 2, 0xF4, 10, 2, 2]);
    // Key 1: EXPIRETIME (live) + IDLE + FREQ + STRING k1=v1
    body.push(0xFD);
    body.extend_from_slice(&live_secs.to_le_bytes());
    body.extend_from_slice(&[0xF8, 12]); // IDLE = 12
    body.extend_from_slice(&[0xF9, 5]); // FREQ = 5
    body.extend_from_slice(&[0x00, 2, b'k', b'1', 2, b'v', b'1']);
    // Key 2: EXPIRETIME (expired) + STRING k2=v2
    body.push(0xFD);
    body.extend_from_slice(&past_secs.to_le_bytes());
    body.extend_from_slice(&[0x00, 2, b'k', b'2', 2, b'v', b'2']);

    for header in [
        b"REDIS0007",
        b"REDIS0009",
        b"REDIS0011",
        b"REDIS0012",
        b"REDIS0017",
    ] {
        for zero_crc in [false, true] {
            let rdb = make_rdb(header, &body, zero_crc);
            let engine = Engine::new(Store::new(4));
            let stats = load_rdb_bytes(&engine, &rdb, now).unwrap();
            assert_eq!(stats.keys_loaded, 1);
            assert_eq!(stats.expired_skipped, 1);
            assert_eq!(stats.databases, 1);
            assert_eq!(cmd_s(&engine, 2, &["GET", "k1"], now), Resp::bulk("v1"));
            assert_eq!(
                cmd_s(&engine, 2, &["PEXPIRETIME", "k1"], now),
                Resp::Integer(i64::from(live_secs) * 1000)
            );
            assert_eq!(cmd_s(&engine, 2, &["GET", "k2"], now), Resp::Null);
        }
    }
}

#[test]
fn rejects_corrupt_rdb_files_cleanly_without_mutating_engine() {
    let now = 1_750_000_000_000u64;
    let src = Engine::new(Store::new(4));
    assert_eq!(cmd_s(&src, 0, &["SET", "a", "1"], now), Resp::ok());
    assert_eq!(cmd_s(&src, 0, &["SET", "b", "hello"], now), Resp::ok());
    let valid = save_rdb_bytes(&src, now);

    // 1. Bad magic
    let engine = Engine::new(Store::new(4));
    assert!(matches!(
        load_rdb_bytes(&engine, b"", now),
        Err(RdbError::InvalidMagic)
    ));
    assert!(matches!(
        load_rdb_bytes(&engine, b"NOTRDB0011", now),
        Err(RdbError::InvalidMagic)
    ));
    assert!(matches!(
        load_rdb_bytes(&engine, b"REDISabcd", now),
        Err(RdbError::InvalidMagic)
    ));

    // 2. Unsupported version
    let v4 = make_rdb(b"REDIS0004", &[], false);
    assert!(matches!(
        load_rdb_bytes(&engine, &v4, now),
        Err(RdbError::UnsupportedVersion(4))
    ));
    let v99 = make_rdb(b"REDIS0099", &[], false);
    assert!(matches!(
        load_rdb_bytes(&engine, &v99, now),
        Err(RdbError::UnsupportedVersion(99))
    ));

    // 3. Flipped CRC64 byte
    let mut bad_crc = valid.clone();
    let last = bad_crc.len() - 1;
    bad_crc[last] ^= 0x01;
    assert!(matches!(
        load_rdb_bytes(&engine, &bad_crc, now),
        Err(RdbError::ChecksumMismatch { .. })
    ));
    assert_eq!(engine.store().len_of_all(), 0);

    // 4. Flipped payload byte
    let mut bad_payload = valid.clone();
    bad_payload[valid.len() - 12] ^= 0x01;
    assert!(matches!(
        load_rdb_bytes(&engine, &bad_payload, now),
        Err(RdbError::ChecksumMismatch { .. })
    ));
    assert_eq!(engine.store().len_of_all(), 0);

    // 5. Trailing garbage after EOF + CRC64
    let mut trailing = valid.clone();
    trailing.push(0x42);
    assert!(matches!(
        load_rdb_bytes(&engine, &trailing, now),
        Err(RdbError::TrailingBytes(1))
    ));
    assert_eq!(engine.store().len_of_all(), 0);

    // 6. Truncated at every prefix length
    for cut in 0..valid.len() {
        let res = load_rdb_bytes(&engine, &valid[..cut], now);
        assert!(res.is_err(), "truncated length {cut} should have failed");
        assert_eq!(engine.store().len_of_all(), 0);
    }

    // 7. Out-of-range DB index
    let bad_db = make_rdb(b"REDIS0011", &[0xFE, 16], false);
    assert!(matches!(
        load_rdb_bytes(&engine, &bad_db, now),
        Err(RdbError::InvalidDatabase(16))
    ));

    // 8. Pre-GA function opcode (0xF6)
    let pre_ga = make_rdb(b"REDIS0010", &[0xF6], false);
    assert!(matches!(
        load_rdb_bytes(&engine, &pre_ga, now),
        Err(RdbError::UnsupportedFeature(_))
    ));

    // 9. Dangling EXPIRETIMEMS before EOF
    let mut dangling = vec![0xFC];
    dangling.extend_from_slice(&(now + 1000).to_le_bytes());
    let bad_dangling = make_rdb(b"REDIS0011", &dangling, false);
    assert!(matches!(
        load_rdb_bytes(&engine, &bad_dangling, now),
        Err(RdbError::Malformed(_))
    ));
}

#[test]
fn imported_rdb_persists_through_journal_restart() {
    let tmp = TempDir::new("journal");
    let rdb_path = tmp.path().join("seed.rdb");
    let data_dir = tmp.path().join("data");
    let now = now_ms();

    // Seed an RDB file from a source engine.
    let src = Engine::new(Store::new(4));
    populate_rich_dataset(&src, now, false);
    save_rdb_file(&src, &rdb_path, now).unwrap();

    // Open a journaled engine and import the RDB file.
    {
        let mut engine = Engine::new(Store::new(4));
        let (journal, _) =
            Journal::open(&engine, &data_dir, FsyncPolicy::Always, DEFAULT_SNAPSHOT_THRESHOLD)
                .unwrap();
        engine.set_journal(Arc::clone(&journal));
        let stats = load_rdb_file(&engine, &rdb_path, now).unwrap();
        assert!(stats.keys_loaded > 10);
        assert_eq!(stats.functions_loaded, 1);
        journal.close().unwrap();
    }

    // Reopen from `data_dir` alone and verify everything survived restart.
    {
        let engine = Engine::new(Store::new(4));
        let (journal, recovery) =
            Journal::open(&engine, &data_dir, FsyncPolicy::Always, DEFAULT_SNAPSHOT_THRESHOLD)
                .unwrap();
        assert!(recovery.snapshot_records > 0);
        assert_eq!(
            cmd_s(&engine, 0, &["GET", "str:plain"], now),
            Resp::bulk("hello world")
        );
        assert_eq!(
            cmd_s(&engine, 3, &["GET", "db3:key"], now),
            Resp::bulk("in-db-3")
        );
        assert_eq!(
            cmd_s(&engine, 0, &["FCALL", "add_pair", "0", "20", "22"], now),
            Resp::Integer(42)
        );
        journal.close().unwrap();
    }
}

#[test]
fn config_file_parses_dbfilename() {
    let parsed = config_file::parse_str("test.conf", "dir /var/lib/cachyon\ndbfilename custom.rdb\n")
        .unwrap();
    assert_eq!(parsed.dbfilename.as_deref(), Some("custom.rdb"));
    let disabled = config_file::parse_str("test.conf", "dbfilename \"\"\n").unwrap();
    assert_eq!(disabled.dbfilename.as_deref(), Some(""));
}

// ---------------------------------------------------------------------------
// Minimal RESP TCP client for CLI and live Redis 8.12.2 E2E tests
// ---------------------------------------------------------------------------

struct RespClient {
    stream: TcpStream,
    buf: BytesMut,
}

impl RespClient {
    fn connect(port: u16) -> RespClient {
        let stream = TcpStream::connect(("127.0.0.1", port)).unwrap();
        stream
            .set_read_timeout(Some(Duration::from_secs(10)))
            .unwrap();
        stream
            .set_write_timeout(Some(Duration::from_secs(10)))
            .unwrap();
        RespClient {
            stream,
            buf: BytesMut::with_capacity(4096),
        }
    }

    fn send(&mut self, args: &[&[u8]]) -> Resp {
        let mut wire = Vec::new();
        write!(wire, "*{}\r\n", args.len()).unwrap();
        for arg in args {
            write!(wire, "${}\r\n", arg.len()).unwrap();
            wire.extend_from_slice(arg);
            wire.extend_from_slice(b"\r\n");
        }
        self.stream.write_all(&wire).unwrap();
        self.read_reply()
    }

    fn send_s(&mut self, args: &[&str]) -> Resp {
        let bytes: Vec<&[u8]> = args.iter().map(|s| s.as_bytes()).collect();
        self.send(&bytes)
    }

    fn read_reply(&mut self) -> Resp {
        let mut tmp = [0u8; 4096];
        loop {
            match parse(&self.buf) {
                Ok((frame, used)) => {
                    self.buf.advance(used);
                    return frame;
                }
                Err(ParseError::Incomplete) => {
                    let n = self.stream.read(&mut tmp).unwrap();
                    assert!(n > 0, "unexpected EOF reading RESP reply");
                    self.buf.extend_from_slice(&tmp[..n]);
                }
                Err(err) => panic!("RESP parse error: {err:?}"),
            }
        }
    }
}

fn plain(line: &str) -> String {
    let mut out = String::new();
    let mut chars = line.chars();
    while let Some(c) = chars.next() {
        if c == '\x1b' {
            for c in chars.by_ref() {
                if c.is_ascii_alphabetic() {
                    break;
                }
            }
        } else {
            out.push(c);
        }
    }
    out
}

#[cfg(unix)]
struct CachyonProc {
    child: Child,
    port: u16,
    log: mpsc::Receiver<String>,
    lines: Vec<String>,
}

#[cfg(unix)]
impl CachyonProc {
    fn start(args: &[&str]) -> CachyonProc {
        let mut child = Command::new(env!("CARGO_BIN_EXE_cachyon"))
            .args(args)
            .env("NO_COLOR", "1")
            .env("RUST_LOG", "info")
            .stdout(Stdio::piped())
            .stderr(Stdio::piped())
            .spawn()
            .unwrap();
        let (tx, log) = mpsc::channel();
        for stream in [
            Box::new(child.stdout.take().unwrap()) as Box<dyn Read + Send>,
            Box::new(child.stderr.take().unwrap()),
        ] {
            let tx = tx.clone();
            std::thread::spawn(move || {
                for line in BufReader::new(stream).lines() {
                    let Ok(line) = line else { break };
                    if tx.send(plain(&line)).is_err() {
                        break;
                    }
                }
            });
        }
        let mut proc = CachyonProc {
            child,
            port: 0,
            log,
            lines: Vec::new(),
        };
        let deadline = Instant::now() + Duration::from_secs(15);
        while Instant::now() < deadline {
            match proc.log.recv_timeout(Duration::from_millis(50)) {
                Ok(line) => {
                    proc.lines.push(line.clone());
                    if let Some(addr) = line.split("addr=").nth(1) {
                        if line.contains("cachyon listening") {
                            let port: String = addr
                                .split(':')
                                .nth(1)
                                .unwrap()
                                .chars()
                                .take_while(|c| c.is_ascii_digit())
                                .collect();
                            proc.port = port.parse().unwrap();
                            return proc;
                        }
                    }
                }
                Err(mpsc::RecvTimeoutError::Timeout) => {}
                Err(mpsc::RecvTimeoutError::Disconnected) => break,
            }
        }
        panic!("cachyon failed to start; logs:\n{}", proc.lines.join("\n"));
    }

    fn stop(mut self) {
        let _ = Command::new("kill")
            .args(["-TERM", &self.child.id().to_string()])
            .status();
        let status = self.child.wait().unwrap();
        assert!(status.success(), "cachyon exited with {status}");
    }
}

#[cfg(unix)]
impl Drop for CachyonProc {
    fn drop(&mut self) {
        let _ = self.child.kill();
        let _ = self.child.wait();
    }
}

#[cfg(unix)]
#[test]
fn cli_rdb_import_auto_dir_import_and_export_e2e() {
    let tmp = TempDir::new("cli-e2e");
    let now = now_ms();

    // Create a seed dump.rdb file
    let seed_rdb = tmp.path().join("seed.rdb");
    let seed_engine = Engine::new(Store::new(4));
    assert_eq!(
        cmd_s(&seed_engine, 0, &["SET", "greeting", "hello-from-rdb"], now),
        Resp::ok()
    );
    assert_eq!(
        cmd_s(&seed_engine, 2, &["SET", "db2k", "db2v"], now),
        Resp::ok()
    );
    let exp = (now + 600_000).to_string();
    assert_eq!(
        cmd_s(&seed_engine, 0, &["SET", "temp", "val", "PXAT", &exp], now),
        Resp::ok()
    );
    save_rdb_file(&seed_engine, &seed_rdb, now).unwrap();

    // 1. Explicit --rdb-import with --dir, then restart without --rdb-import
    let dir1 = tmp.path().join("dir1");
    let proc1 = CachyonProc::start(&[
        "--port",
        "0",
        "--shards",
        "4",
        "--dir",
        dir1.to_str().unwrap(),
        "--rdb-import",
        seed_rdb.to_str().unwrap(),
    ]);
    {
        let mut c = RespClient::connect(proc1.port);
        assert_eq!(
            c.send_s(&["GET", "greeting"]),
            Resp::bulk("hello-from-rdb")
        );
        assert_eq!(c.send_s(&["SELECT", "2"]), Resp::ok());
        assert_eq!(c.send_s(&["GET", "db2k"]), Resp::bulk("db2v"));
    }
    proc1.stop();

    // Restart on dir1 without --rdb-import: data must still be there.
    let proc1b = CachyonProc::start(&[
        "--port",
        "0",
        "--shards",
        "4",
        "--dir",
        dir1.to_str().unwrap(),
    ]);
    {
        let mut c = RespClient::connect(proc1b.port);
        assert_eq!(
            c.send_s(&["GET", "greeting"]),
            Resp::bulk("hello-from-rdb")
        );
        assert_eq!(c.send_s(&["SET", "added", "after-import"]), Resp::ok());
    }
    proc1b.stop();

    // 2. Offline --export-rdb from dir1 (includes WAL write `added`)
    let exported_rdb = tmp.path().join("exported.rdb");
    let out = Command::new(env!("CARGO_BIN_EXE_cachyon"))
        .args([
            "--shards",
            "4",
            "--dir",
            dir1.to_str().unwrap(),
            "--export-rdb",
            exported_rdb.to_str().unwrap(),
        ])
        .output()
        .unwrap();
    assert!(
        out.status.success(),
        "export failed: {}",
        String::from_utf8_lossy(&out.stderr)
    );
    let check_engine = Engine::new(Store::new(4));
    load_rdb_file(&check_engine, &exported_rdb, now_ms()).unwrap();
    assert_eq!(
        cmd_s(&check_engine, 0, &["GET", "greeting"], now_ms()),
        Resp::bulk("hello-from-rdb")
    );
    assert_eq!(
        cmd_s(&check_engine, 0, &["GET", "added"], now_ms()),
        Resp::bulk("after-import")
    );
    assert_eq!(
        cmd_s(&check_engine, 2, &["GET", "db2k"], now_ms()),
        Resp::bulk("db2v")
    );

    // 3. Drop-in auto-import when --dir has dump.rdb and no snapshot.resp / wal-*.log
    let dir2 = tmp.path().join("dir2");
    fs::create_dir_all(&dir2).unwrap();
    fs::copy(&seed_rdb, dir2.join("dump.rdb")).unwrap();
    let proc2 = CachyonProc::start(&[
        "--port",
        "0",
        "--shards",
        "4",
        "--dir",
        dir2.to_str().unwrap(),
    ]);
    assert!(
        proc2.lines.iter().any(|l| l.contains("imported Redis RDB")),
        "expected auto-import log line, got:\n{}",
        proc2.lines.join("\n")
    );
    {
        let mut c = RespClient::connect(proc2.port);
        assert_eq!(
            c.send_s(&["GET", "greeting"]),
            Resp::bulk("hello-from-rdb")
        );
        // Overwrite `greeting` so we can verify restart does NOT re-import dump.rdb
        assert_eq!(c.send_s(&["SET", "greeting", "updated-live"]), Resp::ok());
    }
    proc2.stop();

    let proc2b = CachyonProc::start(&[
        "--port",
        "0",
        "--shards",
        "4",
        "--dir",
        dir2.to_str().unwrap(),
    ]);
    assert!(
        !proc2b.lines.iter().any(|l| l.contains("imported Redis RDB")),
        "dump.rdb should not be re-imported once Cachyon state exists"
    );
    {
        let mut c = RespClient::connect(proc2b.port);
        assert_eq!(c.send_s(&["GET", "greeting"]), Resp::bulk("updated-live"));
    }
    proc2b.stop();
}

// ---------------------------------------------------------------------------
// Live Redis 8.12.2 bidirectional E2E test
// ---------------------------------------------------------------------------

fn find_redis_server() -> Option<PathBuf> {
    let out = Command::new("which").arg("redis-server").output().ok()?;
    if !out.status.success() {
        return None;
    }
    let path = PathBuf::from(String::from_utf8_lossy(&out.stdout).trim());
    if path.exists() {
        Some(path)
    } else {
        None
    }
}

fn free_port() -> u16 {
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    listener.local_addr().unwrap().port()
}

struct RedisProc {
    child: Option<Child>,
    port: u16,
}

impl RedisProc {
    fn start(bin: &Path, dir: &Path) -> RedisProc {
        let port = free_port();
        let child = Command::new(bin)
            .args([
                "--bind",
                "127.0.0.1",
                "--port",
                &port.to_string(),
                "--dir",
                dir.to_str().unwrap(),
                "--dbfilename",
                "dump.rdb",
                "--save",
                "",
                "--appendonly",
                "no",
                "--daemonize",
                "no",
                "--loglevel",
                "notice",
            ])
            .stdout(Stdio::piped())
            .stderr(Stdio::piped())
            .spawn()
            .expect("spawn redis-server");

        let proc = RedisProc {
            child: Some(child),
            port,
        };

        let deadline = Instant::now() + Duration::from_secs(10);
        while Instant::now() < deadline {
            if let Ok(mut stream) = TcpStream::connect(("127.0.0.1", port)) {
                let _ = stream.set_read_timeout(Some(Duration::from_secs(2)));
                if stream.write_all(b"*1\r\n$4\r\nPING\r\n").is_ok() {
                    let mut buf = [0u8; 32];
                    if let Ok(n) = stream.read(&mut buf) {
                        if &buf[..n] == b"+PONG\r\n" {
                            return proc;
                        }
                    }
                }
            }
            std::thread::sleep(Duration::from_millis(30));
        }
        panic!("redis-server on port {port} did not become ready in time");
    }

    fn stop_and_collect_logs(mut self) -> String {
        let mut child = self.child.take().unwrap();
        let _ = child.kill();
        let out = child.wait_with_output().unwrap();
        format!(
            "{}{}",
            String::from_utf8_lossy(&out.stdout),
            String::from_utf8_lossy(&out.stderr)
        )
    }
}

impl Drop for RedisProc {
    fn drop(&mut self) {
        if let Some(mut child) = self.child.take() {
            let _ = child.kill();
            let _ = child.wait();
        }
    }
}

#[test]
fn live_redis_8_12_bidirectional_rdb_compat() {
    let Some(redis_bin) = find_redis_server() else {
        eprintln!("skipping live_redis_8_12_bidirectional_rdb_compat: redis-server not found");
        return;
    };

    // =========================================================================
    // Direction A: Real Redis 8.12.2 SAVE -> dump.rdb -> Cachyon load_rdb_file
    // =========================================================================
    let dir_a = TempDir::new("redis-to-cachyon");
    let redis_a = RedisProc::start(&redis_bin, dir_a.path());
    let mut rc = RespClient::connect(redis_a.port);

    let lzf_val = "redis-to-cachyon-lzf-".repeat(40);
    let long_val = "H".repeat(100);
    let long_member = "S".repeat(100);
    let big_elem = "Q".repeat(9000);
    let lua_lib = "#!lua name=livefunclib\nredis.register_function('mul2', function(keys, args) return tonumber(args[1]) * 2 end)";

    assert_eq!(rc.send_s(&["SET", "k:plain", "hello"]), Resp::ok());
    assert_eq!(rc.send_s(&["SET", "k:int", "-12345"]), Resp::ok());
    assert_eq!(rc.send(&[b"SET", b"k:bin", b"\x00\xffabc\x00"]), Resp::ok());
    assert_eq!(rc.send_s(&["SET", "k:lzf", &lzf_val]), Resp::ok());
    assert_eq!(
        rc.send_s(&["SET", "k:ttl", "with-ttl", "PX", "600000"]),
        Resp::ok()
    );
    assert_eq!(
        rc.send_s(&["RPUSH", "k:list", "a", "b", &big_elem, "c"]),
        Resp::Integer(4)
    );
    assert_eq!(
        rc.send_s(&["HSET", "k:hash_lp", "f1", "v1", "f2", "2"]),
        Resp::Integer(2)
    );
    assert_eq!(
        rc.send_s(&["HSET", "k:hash_ht", "big", &long_val, "f", "v"]),
        Resp::Integer(2)
    );
    assert_eq!(
        rc.send_s(&["HSET", "k:hash_ex", "ef", "ev", "pf", "pv"]),
        Resp::Integer(2)
    );
    assert!(matches!(
        rc.send_s(&["HPEXPIRE", "k:hash_ex", "500000", "FIELDS", "1", "ef"]),
        Resp::Array(_)
    ));
    assert_eq!(
        rc.send_s(&["SADD", "k:set_int", "1", "2", "300000"]),
        Resp::Integer(3)
    );
    assert_eq!(
        rc.send_s(&["SADD", "k:set_lp", "x", "y", "z"]),
        Resp::Integer(3)
    );
    assert_eq!(
        rc.send_s(&["SADD", "k:set_ht", &long_member, "tiny"]),
        Resp::Integer(2)
    );
    assert_eq!(
        rc.send_s(&["SADD", "k:set_ex", "me", "mp"]),
        Resp::Integer(2)
    );
    assert!(matches!(
        rc.send_s(&["SPEXPIRE", "k:set_ex", "500000", "MEMBERS", "1", "me"]),
        Resp::Array(_)
    ));
    assert_eq!(
        rc.send_s(&["ZADD", "k:zset_lp", "-inf", "a", "2.5", "b", "+inf", "c"]),
        Resp::Integer(3)
    );
    assert_eq!(
        rc.send_s(&["ZADD", "k:zset_bin", "10.5", &long_member, "-1.25", "m"]),
        Resp::Integer(2)
    );
    assert_eq!(
        rc.send_s(&["XADD", "k:stream", "1000-0", "f", "v1"]),
        Resp::bulk("1000-0")
    );
    assert_eq!(
        rc.send_s(&["XADD", "k:stream", "1000-1", "f", "v2"]),
        Resp::bulk("1000-1")
    );
    assert_eq!(
        rc.send_s(&["XGROUP", "CREATE", "k:stream", "g1", "0"]),
        Resp::ok()
    );
    assert!(matches!(
        rc.send_s(&[
            "XREADGROUP",
            "GROUP",
            "g1",
            "consumer1",
            "COUNT",
            "1",
            "STREAMS",
            "k:stream",
            ">"
        ]),
        Resp::Array(_)
    ));
    assert_eq!(
        rc.send_s(&["PFADD", "k:hll", "u1", "u2", "u3", "u4"]),
        Resp::Integer(1)
    );
    assert_eq!(
        rc.send_s(&["GEOADD", "k:geo", "13.361389", "38.115556", "Palermo"]),
        Resp::Integer(1)
    );
    assert_eq!(
        rc.send_s(&[
            "VADD",
            "k:vec",
            "VALUES",
            "3",
            "1.0",
            "2.0",
            "3.0",
            "v1",
            "SETATTR",
            r#"{"k":1}"#
        ]),
        Resp::Integer(1)
    );
    assert_eq!(
        rc.send_s(&["FUNCTION", "LOAD", "REPLACE", lua_lib]),
        Resp::bulk("livefunclib")
    );
    assert_eq!(rc.send_s(&["SELECT", "3"]), Resp::ok());
    assert_eq!(rc.send_s(&["SET", "db3:only", "from-redis-db3"]), Resp::ok());
    assert_eq!(rc.send_s(&["SAVE"]), Resp::ok());
    drop(rc);
    let _logs_a = redis_a.stop_and_collect_logs();

    // Load Redis 8.12.2's dump.rdb directly into Cachyon
    let now = now_ms();
    let cachyon_a = Engine::new(Store::new(4));
    let stats_a = load_rdb_file(&cachyon_a, dir_a.path().join("dump.rdb"), now).unwrap();
    assert_eq!(stats_a.rdb_version, 17);
    assert_eq!(stats_a.functions_loaded, 1);
    assert_eq!(stats_a.databases, 2);
    assert_eq!(stats_a.keys_loaded, 20);

    assert_eq!(
        cmd_s(&cachyon_a, 0, &["GET", "k:plain"], now),
        Resp::bulk("hello")
    );
    assert_eq!(
        cmd_s(&cachyon_a, 0, &["GET", "k:int"], now),
        Resp::bulk("-12345")
    );
    assert_eq!(
        bulk_bytes(&cmd_s(&cachyon_a, 0, &["GET", "k:bin"], now)),
        b"\x00\xffabc\x00"
    );
    assert_eq!(
        cmd_s(&cachyon_a, 0, &["GET", "k:lzf"], now),
        Resp::bulk(lzf_val.clone())
    );
    assert!(int_val(&cmd_s(&cachyon_a, 0, &["PTTL", "k:ttl"], now)) > 500_000);
    assert_eq!(
        cmd_s(&cachyon_a, 0, &["LRANGE", "k:list", "0", "-1"], now),
        Resp::Array(vec![
            Resp::bulk("a"),
            Resp::bulk("b"),
            Resp::bulk(big_elem.clone()),
            Resp::bulk("c"),
        ])
    );
    assert_eq!(
        cmd_s(&cachyon_a, 0, &["HGET", "k:hash_lp", "f1"], now),
        Resp::bulk("v1")
    );
    assert_eq!(
        cmd_s(&cachyon_a, 0, &["HGET", "k:hash_ht", "big"], now),
        Resp::bulk(long_val.clone())
    );
    match cmd_s(&cachyon_a, 0, &["HPTTL", "k:hash_ex", "FIELDS", "2", "ef", "pf"], now) {
        Resp::Array(vals) => {
            assert!(int_val(&vals[0]) > 400_000);
            assert_eq!(vals[1], Resp::Integer(-1));
        }
        other => panic!("unexpected HPTTL: {other:?}"),
    }
    assert_eq!(
        cmd_s(&cachyon_a, 0, &["SCARD", "k:set_int"], now),
        Resp::Integer(3)
    );
    assert_eq!(
        cmd_s(&cachyon_a, 0, &["SCARD", "k:set_lp"], now),
        Resp::Integer(3)
    );
    assert_eq!(
        cmd_s(&cachyon_a, 0, &["SCARD", "k:set_ht"], now),
        Resp::Integer(2)
    );
    match cmd_s(&cachyon_a, 0, &["SPTTL", "k:set_ex", "MEMBERS", "2", "me", "mp"], now) {
        Resp::Array(vals) => {
            assert!(int_val(&vals[0]) > 400_000);
            assert_eq!(vals[1], Resp::Integer(-1));
        }
        other => panic!("unexpected SPTTL: {other:?}"),
    }
    assert_eq!(
        cmd_s(&cachyon_a, 0, &["ZSCORE", "k:zset_lp", "b"], now),
        Resp::bulk("2.5")
    );
    assert_eq!(
        cmd_s(&cachyon_a, 0, &["ZSCORE", "k:zset_bin", &long_member], now),
        Resp::bulk("10.5")
    );
    assert_eq!(
        cmd_s(&cachyon_a, 0, &["XLEN", "k:stream"], now),
        Resp::Integer(2)
    );
    assert_eq!(
        cmd_s(&cachyon_a, 0, &["PFCOUNT", "k:hll"], now),
        Resp::Integer(4)
    );
    assert_eq!(
        cmd_s(&cachyon_a, 0, &["VCARD", "k:vec"], now),
        Resp::Integer(1)
    );
    assert_eq!(
        cmd_s(&cachyon_a, 0, &["VGETATTR", "k:vec", "v1"], now),
        Resp::bulk(r#"{"k":1}"#)
    );
    assert_eq!(
        cmd_s(&cachyon_a, 3, &["GET", "db3:only"], now),
        Resp::bulk("from-redis-db3")
    );
    assert_eq!(
        cmd_s(&cachyon_a, 0, &["FCALL", "mul2", "0", "21"], now),
        Resp::Integer(42)
    );

    // =========================================================================
    // Direction B: Cachyon save_rdb_file -> dump.rdb -> Real Redis 8.12.2 boots
    // =========================================================================
    let dir_b = TempDir::new("cachyon-to-redis");
    let now_b = now_ms();
    let cachyon_b = Engine::new(Store::new(4));
    populate_rich_dataset(&cachyon_b, now_b, false);
    // Also add a Cachyon-only Array key to verify Redis boots cleanly without it
    assert_eq!(
        cmd_s(&cachyon_b, 0, &["ARSET", "cachyon:arr", "0", "skip-me"], now_b),
        Resp::Integer(1)
    );
    let save_stats = save_rdb_file(&cachyon_b, dir_b.path().join("dump.rdb"), now_b).unwrap();
    assert_eq!(save_stats.skipped_unsupported, 1);

    let redis_b = RedisProc::start(&redis_bin, dir_b.path());
    let mut rb = RespClient::connect(redis_b.port);

    assert_eq!(rb.send_s(&["GET", "str:empty"]), Resp::bulk(""));
    assert_eq!(rb.send_s(&["GET", "str:plain"]), Resp::bulk("hello world"));
    assert_eq!(rb.send_s(&["GET", "str:i8"]), Resp::bulk("-42"));
    assert_eq!(rb.send_s(&["GET", "str:i16"]), Resp::bulk("12345"));
    assert_eq!(rb.send_s(&["GET", "str:i32"]), Resp::bulk("1000000"));
    assert_eq!(
        rb.send_s(&["GET", "str:i64"]),
        Resp::bulk("9223372036854775807")
    );
    assert_eq!(
        bulk_bytes(&rb.send_s(&["GET", "str:bin"])),
        b"\x00\x01\x02hello\xff\xfe\x00"
    );
    assert_eq!(
        bulk_bytes(&rb.send_s(&["GET", "str:lzf"])),
        "cachyon-redis-rdb-lzf-pattern-".repeat(64).as_bytes()
    );
    assert_eq!(rb.send_s(&["GET", "str:ttl"]), Resp::bulk("alive"));
    assert!(int_val(&rb.send_s(&["PTTL", "str:ttl"])) > 500_000);

    assert_eq!(
        rb.send_s(&["LRANGE", "list:small", "0", "-1"]),
        Resp::Array(vec![Resp::bulk("one"), Resp::bulk("two"), Resp::bulk("3")])
    );
    assert_eq!(rb.send_s(&["LLEN", "list:large"]), Resp::Integer(3));
    assert_eq!(
        rb.send_s(&["LINDEX", "list:large", "1"]),
        Resp::bulk("L".repeat(9000))
    );

    assert_eq!(rb.send_s(&["HGET", "hash:lp", "f1"]), Resp::bulk("v1"));
    assert_eq!(
        rb.send_s(&["HGET", "hash:ht", "big"]),
        Resp::bulk("V".repeat(100))
    );
    match rb.send_s(&["HPTTL", "hash:ex_lp", "FIELDS", "2", "ephem", "perm"]) {
        Resp::Array(vals) => {
            assert!(int_val(&vals[0]) > 200_000);
            assert_eq!(vals[1], Resp::Integer(-1));
        }
        other => panic!("unexpected HPTTL on Redis: {other:?}"),
    }
    match rb.send_s(&["HPTTL", "hash:ex_ht", "FIELDS", "2", "bigfield", "stay"]) {
        Resp::Array(vals) => {
            assert!(int_val(&vals[0]) > 200_000);
            assert_eq!(vals[1], Resp::Integer(-1));
        }
        other => panic!("unexpected HPTTL on Redis: {other:?}"),
    }

    assert_eq!(rb.send_s(&["SCARD", "set:int"]), Resp::Integer(4));
    assert_eq!(rb.send_s(&["SCARD", "set:lp"]), Resp::Integer(3));
    assert_eq!(rb.send_s(&["SCARD", "set:ht"]), Resp::Integer(2));
    match rb.send_s(&["SPTTL", "set:ex_lp", "MEMBERS", "2", "m_exp", "m_perm"]) {
        Resp::Array(vals) => {
            assert!(int_val(&vals[0]) > 300_000);
            assert_eq!(vals[1], Resp::Integer(-1));
        }
        other => panic!("unexpected SPTTL on Redis: {other:?}"),
    }

    assert_eq!(rb.send_s(&["ZSCORE", "zset:lp", "neg"]), Resp::bulk("-inf"));
    assert_eq!(rb.send_s(&["ZSCORE", "zset:lp", "mid"]), Resp::bulk("1.5"));
    assert_eq!(rb.send_s(&["ZSCORE", "zset:lp", "pos"]), Resp::bulk("inf"));
    assert_eq!(
        rb.send_s(&["ZSCORE", "zset:bin", &"M".repeat(100)]),
        Resp::bulk("3.25")
    );

    assert_eq!(rb.send_s(&["XLEN", "stream:1"]), Resp::Integer(2));
    match rb.send_s(&["XPENDING", "stream:1", "grp1"]) {
        Resp::Array(items) => assert_eq!(items[0], Resp::Integer(1)),
        other => panic!("unexpected XPENDING on Redis: {other:?}"),
    }

    assert_eq!(rb.send_s(&["PFCOUNT", "hll:1"]), Resp::Integer(5));
    assert!(matches!(
        rb.send_s(&["GEOPOS", "geo:1", "Palermo"]),
        Resp::Array(ref a) if a.len() == 1 && matches!(a[0], Resp::Array(_))
    ));
    assert_eq!(rb.send_s(&["VCARD", "vec:1"]), Resp::Integer(2));
    assert_eq!(
        rb.send_s(&["VGETATTR", "vec:1", "e1"]),
        Resp::bulk(r#"{"tag":"a"}"#)
    );
    assert_eq!(rb.send_s(&["EXISTS", "cachyon:arr"]), Resp::Integer(0));

    assert_eq!(
        rb.send_s(&["FCALL", "add_pair", "0", "17", "25"]),
        Resp::Integer(42)
    );

    assert_eq!(rb.send_s(&["SELECT", "3"]), Resp::ok());
    assert_eq!(rb.send_s(&["GET", "db3:key"]), Resp::bulk("in-db-3"));
    assert_eq!(rb.send_s(&["SELECT", "15"]), Resp::ok());
    assert_eq!(rb.send_s(&["GET", "db15:key"]), Resp::bulk("in-db-15"));

    drop(rb);
    let logs_b = redis_b.stop_and_collect_logs();
    assert!(
        !logs_b.contains("Short read") && !logs_b.contains("CRC error") && !logs_b.contains("Can't handle RDB"),
        "redis-server logged RDB errors:\n{logs_b}"
    );
    assert!(
        logs_b.contains("DB loaded from disk"),
        "expected Redis to log 'DB loaded from disk', got:\n{logs_b}"
    );
}
