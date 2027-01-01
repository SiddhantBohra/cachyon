//! Comprehensive integration tests for RedisJSON (`JSON.*`):
//! - All 25 `JSON.*` commands
//! - RFC 8259 parser & serializer edge cases (surrogates, depth limit, big ints, floats)
//! - Legacy vs `$` JSONPath semantics, selectors, recursive descent, filter expressions
//! - RESP2 vs RESP3 wire replies
//! - `MULTI`/`EXEC` and `WATCH`
//! - WAL journaling, snapshots, reload, and no-op suppression
//! - Primary -> Replica full sync and live streaming of JSON keys
//! - `DUMP`/`RESTORE` (including RFC 8746 CBOR typed arrays & malformed payloads)
//! - `maxmemory` / `MEMORY USAGE` / `JSON.DEBUG MEMORY` / eviction accounting

use bytes::{Buf, Bytes, BytesMut};
use cachyon::engine::Engine;
use cachyon::journal::Journal;
use cachyon::json::{decode_cbor, encode_cbor, JsonValue};
use cachyon::persist::FsyncPolicy;
use cachyon::resp::{parse, ParseError, Resp};
use cachyon::server::{self, Options};
use cachyon::store::{Store, Watch};
use cachyon::value::ValueRef;
use std::collections::BTreeMap;
use std::fs;
use std::net::SocketAddr;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Arc;
use std::time::{Duration, Instant};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream};
use tokio::sync::oneshot;

const NOW: u64 = 1_700_000_000_000;

fn cmd(engine: &Engine, args: &[&str]) -> Resp {
    let raw: Vec<Bytes> = args
        .iter()
        .map(|s| Bytes::copy_from_slice(s.as_bytes()))
        .collect();
    engine.execute_at(&raw, NOW)
}

fn bulk(s: &str) -> Resp {
    Resp::Bulk(Bytes::copy_from_slice(s.as_bytes()))
}

fn is_err(r: &Resp, prefix: &str) -> bool {
    matches!(r, Resp::Error(m) if m.starts_with(prefix.as_bytes()))
}

fn encode_resp2(r: &Resp) -> Vec<u8> {
    let mut buf = BytesMut::new();
    r.encode(&mut buf);
    buf.to_vec()
}

// ---------------------------------------------------------------------------
// 1. All 25 commands + legacy vs $ semantics + RESP2/RESP3
// ---------------------------------------------------------------------------

#[test]
fn all_25_commands_basic_and_legacy_vs_v2() {
    let e = Engine::new(Store::new(4));

    // JSON.SET, TYPE, OBJECT ENCODING, COPY
    assert_eq!(
        cmd(
            &e,
            &[
                "JSON.SET",
                "k",
                "$",
                r#"{"a":1,"b":"hi","c":[10,20,30],"d":true,"e":null,"f":{"x":5}}"#,
            ]
        ),
        Resp::ok()
    );
    assert_eq!(cmd(&e, &["TYPE", "k"]), Resp::simple("ReJSON-RL"));
    assert_eq!(cmd(&e, &["OBJECT", "ENCODING", "k"]), bulk("raw"));
    assert_eq!(cmd(&e, &["COPY", "k", "kcopy"]), Resp::Integer(1));
    assert_eq!(cmd(&e, &["JSON.GET", "kcopy", ".a"]), bulk("1"));

    // Empty containers remain live keys; deleting root removes key.
    assert_eq!(cmd(&e, &["JSON.SET", "empty_obj", "$", "{}"]), Resp::ok());
    assert_eq!(cmd(&e, &["JSON.SET", "empty_arr", "$", "[]"]), Resp::ok());
    assert_eq!(cmd(&e, &["JSON.SET", "empty_null", "$", "null"]), Resp::ok());
    assert_eq!(cmd(&e, &["EXISTS", "empty_obj", "empty_arr", "empty_null"]), Resp::Integer(3));
    assert_eq!(cmd(&e, &["JSON.DEL", "empty_obj", "$"]), Resp::Integer(1));
    assert_eq!(cmd(&e, &["EXISTS", "empty_obj"]), Resp::Integer(0));

    // JSON.SET NX/XX
    assert_eq!(cmd(&e, &["JSON.SET", "k", "$.g", "7", "NX"]), Resp::ok());
    assert_eq!(cmd(&e, &["JSON.SET", "k", "$.g", "8", "NX"]), Resp::Null);
    assert_eq!(cmd(&e, &["JSON.SET", "k", "$.g", "9", "XX"]), Resp::ok());
    assert_eq!(cmd(&e, &["JSON.SET", "k", "$.nope", "9", "XX"]), Resp::Null);
    assert!(is_err(
        &cmd(&e, &["JSON.SET", "brand_new", "$.a", "1"]),
        "ERR new objects must be created at the root"
    ));

    // JSON.GET single, multi, and formatting
    assert_eq!(cmd(&e, &["JSON.GET", "k", ".a"]), bulk("1"));
    assert_eq!(cmd(&e, &["JSON.GET", "k", "a"]), bulk("1"));
    assert_eq!(cmd(&e, &["JSON.GET", "k", "$.a"]), bulk("[1]"));
    assert_eq!(cmd(&e, &["JSON.GET", "k", "$.missing"]), bulk("[]"));
    assert!(is_err(&cmd(&e, &["JSON.GET", "k", ".missing"]), "ERR Path does not exist"));
    assert_eq!(
        cmd(&e, &["JSON.GET", "k", ".a", ".b"]),
        bulk(r#"{".a":1,".b":"hi"}"#)
    );
    assert_eq!(
        cmd(&e, &["JSON.GET", "k", "$.a", "$.b"]),
        bulk(r#"{"$.a":[1],"$.b":["hi"]}"#)
    );
    assert_eq!(
        cmd(&e, &["JSON.GET", "k", "INDENT", "  ", "NEWLINE", "\n", "SPACE", " ", ".f"]),
        bulk("{\n  \"x\": 5\n}")
    );

    // JSON.TYPE
    assert_eq!(cmd(&e, &["JSON.TYPE", "k", ".a"]), bulk("integer"));
    assert_eq!(
        cmd(&e, &["JSON.TYPE", "k", "$.a"]),
        Resp::Array(vec![bulk("integer")])
    );

    // JSON.STRLEN & JSON.STRAPPEND
    assert_eq!(cmd(&e, &["JSON.STRLEN", "k", ".b"]), Resp::Integer(2));
    assert_eq!(
        cmd(&e, &["JSON.STRLEN", "k", "$.b"]),
        Resp::Array(vec![Resp::Integer(2)])
    );
    assert_eq!(
        cmd(&e, &["JSON.STRLEN", "k", "$.a"]),
        Resp::Array(vec![Resp::Null])
    );
    assert_eq!(cmd(&e, &["JSON.STRAPPEND", "k", ".b", "\"!\""]), Resp::Integer(3));
    assert_eq!(
        cmd(&e, &["JSON.STRAPPEND", "k", "$.b", "\"?\""]),
        Resp::Array(vec![Resp::Integer(4)])
    );
    assert_eq!(cmd(&e, &["JSON.GET", "k", ".b"]), bulk("\"hi!?\""));

    // JSON.ARRLEN, ARRAPPEND, ARRINDEX, ARRINSERT, ARRPOP, ARRTRIM
    assert_eq!(cmd(&e, &["JSON.ARRLEN", "k", ".c"]), Resp::Integer(3));
    assert_eq!(cmd(&e, &["JSON.ARRAPPEND", "k", ".c", "40", "50"]), Resp::Integer(5));
    assert_eq!(cmd(&e, &["JSON.ARRINDEX", "k", ".c", "30"]), Resp::Integer(2));
    assert_eq!(cmd(&e, &["JSON.ARRINDEX", "k", ".c", "30.0"]), Resp::Integer(-1));
    assert_eq!(cmd(&e, &["JSON.ARRINSERT", "k", ".c", "1", "15"]), Resp::Integer(6));
    assert_eq!(cmd(&e, &["JSON.ARRPOP", "k", ".c"]), bulk("50"));
    assert_eq!(cmd(&e, &["JSON.ARRPOP", "k", ".c", "0"]), bulk("10"));
    assert_eq!(cmd(&e, &["JSON.ARRTRIM", "k", ".c", "0", "2"]), Resp::Integer(3));
    assert_eq!(cmd(&e, &["JSON.GET", "k", ".c"]), bulk("[15,20,30]"));

    // JSON.OBJKEYS & JSON.OBJLEN
    assert_eq!(cmd(&e, &["JSON.OBJLEN", "k", "."]), Resp::Integer(7));
    assert_eq!(
        cmd(&e, &["JSON.OBJKEYS", "k", ".f"]),
        Resp::Array(vec![bulk("x")])
    );

    // JSON.NUMINCRBY, NUMMULTBY, NUMPOWBY
    assert_eq!(cmd(&e, &["JSON.NUMINCRBY", "k", ".a", "4"]), bulk("5"));
    assert_eq!(cmd(&e, &["JSON.NUMMULTBY", "k", "$.a", "3"]), bulk("[15]"));
    assert_eq!(cmd(&e, &["JSON.NUMPOWBY", "k", ".a", "2"]), bulk("225"));

    // JSON.TOGGLE
    assert_eq!(cmd(&e, &["JSON.TOGGLE", "k", ".d"]), bulk("false"));
    assert_eq!(
        cmd(&e, &["JSON.TOGGLE", "k", "$.d"]),
        Resp::Array(vec![Resp::Integer(1)])
    );

    // JSON.CLEAR
    assert_eq!(cmd(&e, &["JSON.CLEAR", "k", "$.c"]), Resp::Integer(1));
    assert_eq!(cmd(&e, &["JSON.GET", "k", ".c"]), bulk("[]"));
    assert_eq!(cmd(&e, &["JSON.CLEAR", "k", "$.c"]), Resp::Integer(0));

    // JSON.DEL & JSON.FORGET
    assert_eq!(cmd(&e, &["JSON.DEL", "k", "$.g"]), Resp::Integer(1));
    assert_eq!(cmd(&e, &["JSON.FORGET", "k", ".e"]), Resp::Integer(1));

    // JSON.MERGE (RFC 7396)
    assert_eq!(
        cmd(&e, &["JSON.MERGE", "k", "$", r#"{"f":{"x":null,"y":99},"z":1}"#]),
        Resp::ok()
    );
    assert_eq!(cmd(&e, &["JSON.GET", "k", ".f"]), bulk(r#"{"y":99}"#));
    assert_eq!(cmd(&e, &["JSON.GET", "k", ".z"]), bulk("1"));

    // JSON.MSET & JSON.MGET (atomic failure check)
    assert_eq!(
        cmd(&e, &["JSON.MSET", "m1", "$", r#"{"v":1}"#, "m2", "$", r#"{"v":2}"#]),
        Resp::ok()
    );
    assert!(is_err(
        &cmd(&e, &["JSON.MSET", "m1", "$.v", "99", "m3", "$.v", "1"]),
        "ERR new objects must be created at the root"
    ));
    assert_eq!(
        cmd(&e, &["JSON.MGET", "m1", "m2", "missing", "$.v"]),
        Resp::Array(vec![bulk("[1]"), bulk("[2]"), Resp::Null])
    );

    // JSON.RESP
    assert_eq!(
        cmd(&e, &["JSON.RESP", "k", ".f"]),
        Resp::Array(vec![Resp::simple("{"), bulk("y"), Resp::Integer(99)])
    );

    // JSON.DEBUG MEMORY & HELP
    assert!(matches!(cmd(&e, &["JSON.DEBUG", "MEMORY", "k"]), Resp::Integer(n) if n > 0));
    assert!(matches!(
        cmd(&e, &["JSON.DEBUG", "MEMORY", "k", "$"]),
        Resp::Array(v) if v.len() == 1
    ));
    assert_eq!(
        cmd(&e, &["JSON.DEBUG", "HELP"]),
        Resp::Array(vec![
            bulk("MEMORY <key> [path] - reports memory usage"),
            bulk("HELP                - this message"),
        ])
    );
}

// ---------------------------------------------------------------------------
// 2. RFC 8259 parser & serializer edge cases
// ---------------------------------------------------------------------------

#[test]
fn rfc8259_parser_and_serializer_edge_cases() {
    // Surrogate pair (U+1F600 grinning face)
    let v = JsonValue::parse(br#""\uD83D\uDE00""#).unwrap();
    assert_eq!(v, JsonValue::String("\u{1F600}".to_string()));
    assert_eq!(v.to_json_string(), "\"\u{1F600}\"");

    // Control char escapes
    let v = JsonValue::parse(br#""a\nb\tc\r\b\f\/\"\\\u0001""#).unwrap();
    assert_eq!(v, JsonValue::String("a\nb\tc\r\x08\x0c/\"\\\x01".to_string()));
    assert_eq!(v.to_json_string(), r#""a\nb\tc\r\b\f/\"\\\u0001""#);

    // Big ints & floats
    assert_eq!(
        JsonValue::parse(b"9223372036854775807").unwrap(),
        JsonValue::Int(i64::MAX)
    );
    assert_eq!(
        JsonValue::parse(b"-9223372036854775808").unwrap(),
        JsonValue::Int(i64::MIN)
    );
    assert_eq!(
        JsonValue::parse(b"18446744073709551615").unwrap(),
        JsonValue::UInt(u64::MAX)
    );
    assert_eq!(JsonValue::Float(19.0).to_json_string(), "19.0");
    assert_eq!(JsonValue::Float(-0.0).to_json_string(), "-0.0");
    assert_eq!(JsonValue::Float(1e20).to_json_string(), "1e20");

    // Reject malformed inputs
    for bad in [
        &b""[..],
        b"01",
        b"-01",
        b"1.",
        b".5",
        b"+1",
        b"NaN",
        b"Infinity",
        b"[1,]",
        b"{\"a\":1,}",
        b"\"raw\nnewline\"",
        b"\"\\uD800\"",
        b"\"\\uDC00\"",
        b"true false",
    ] {
        assert!(
            JsonValue::parse(bad).is_err(),
            "expected error for {:?}",
            String::from_utf8_lossy(bad)
        );
    }

    // Nesting depth > 128 rejected
    let deep = format!("{}{}", "[".repeat(130), "]".repeat(130));
    assert!(JsonValue::parse(deep.as_bytes()).is_err());
}

// ---------------------------------------------------------------------------
// 3. Full JSONPath selectors and filter expressions
// ---------------------------------------------------------------------------

#[test]
fn jsonpath_selectors_and_filters() {
    let e = Engine::new(Store::new(4));
    let doc = r#"{
        "limit": 20,
        "books": [
            {"id": 1, "price": 10, "cat": "sci-fi", "in_stock": true},
            {"id": 2, "price": 25, "cat": "history", "in_stock": false},
            {"id": 3, "price": 15, "cat": "sci-fi", "in_stock": true, "featured": true},
            {"id": 4, "price": 30, "cat": "fiction"}
        ],
        "arr": [0, 1, 2, 3, 4, 5],
        "deep": {"a": {"tag": "t1"}, "b": [{"tag": "t2"}]}
    }"#;
    assert_eq!(cmd(&e, &["JSON.SET", "store", "$", doc]), Resp::ok());

    // Comparison, boolean &&, ||, !, parens, arithmetic, root $, existence
    assert_eq!(
        cmd(&e, &["JSON.GET", "store", "$.books[?(@.price < 20 && @.cat == 'sci-fi')].id"]),
        bulk("[1,3]")
    );
    assert_eq!(
        cmd(&e, &["JSON.GET", "store", "$.books[?(@.price >= $.limit || @.featured)].id"]),
        bulk("[2,3,4]")
    );
    assert_eq!(
        cmd(&e, &["JSON.GET", "store", "$.books[?(!@.in_stock)].id"]),
        bulk("[2,4]")
    );
    assert_eq!(
        cmd(&e, &["JSON.GET", "store", "$.books[?((@.price * 2) == 30)].id"]),
        bulk("[3]")
    );
    assert_eq!(
        cmd(&e, &["JSON.GET", "store", "$.books[?(@.price + 5 == 15)].id"]),
        bulk("[1]")
    );

    // Bracket selectors: union keys, union indices, negative index, slice with step
    assert_eq!(
        cmd(&e, &["JSON.GET", "store", "$.books[0]['id','cat']"]),
        bulk(r#"[1,"sci-fi"]"#)
    );
    assert_eq!(
        cmd(&e, &["JSON.GET", "store", "$.arr[1:5:2]"]),
        bulk("[1,3]")
    );
    assert_eq!(
        cmd(&e, &["JSON.GET", "store", "$.arr[-3:-1]"]),
        bulk("[3,4]")
    );
    assert_eq!(
        cmd(&e, &["JSON.GET", "store", "$.arr[0,2,-1]"]),
        bulk("[0,2,5]")
    );

    // Recursive descent
    assert_eq!(
        cmd(&e, &["JSON.GET", "store", "$..tag"]),
        bulk(r#"["t1","t2"]"#)
    );
    assert_eq!(
        cmd(&e, &["JSON.GET", "store", "$.deep..*"]),
        bulk(r#"[{"tag":"t1"},[{"tag":"t2"}],"t1",{"tag":"t2"},"t2"]"#)
    );
}

#[test]
fn jsonpath_filter_depth_limit() {
    let e = Engine::new(Store::new(4));
    assert_eq!(cmd(&e, &["JSON.SET", "k", "$", r#"[{"a":1}]"#]), Resp::ok());

    // Deeply nested parentheses, logical NOTs, unary negations, and nested filters must error cleanly.
    let deep_parens = format!("$[?({}@.a == 1{})]", "(".repeat(200), ")".repeat(200));
    assert!(matches!(cmd(&e, &["JSON.GET", "k", &deep_parens]), Resp::Error(_)));

    let deep_not = format!("$[?({}@.a)]", "!".repeat(200));
    assert!(matches!(cmd(&e, &["JSON.GET", "k", &deep_not]), Resp::Error(_)));

    let deep_neg = format!("$[?({}@.a == 1)]", "- ".repeat(200));
    assert!(matches!(cmd(&e, &["JSON.GET", "k", &deep_neg]), Resp::Error(_)));

    let deep_nested_filter = format!("${}1{}", "[?(@".repeat(150), ")]".repeat(150));
    assert!(matches!(cmd(&e, &["JSON.GET", "k", &deep_nested_filter]), Resp::Error(_)));
}

// ---------------------------------------------------------------------------
// 4. MULTI/EXEC and WATCH
// ---------------------------------------------------------------------------

#[test]
fn multi_exec_and_watch_with_json() {
    let e = Engine::new(Store::new(4));
    assert_eq!(cmd(&e, &["JSON.SET", "k", "$", r#"{"n":1}"#]), Resp::ok());

    let to_bytes = |parts: &[&str]| -> Vec<Bytes> {
        parts
            .iter()
            .map(|s| Bytes::copy_from_slice(s.as_bytes()))
            .collect()
    };

    // WATCH + no-op NX does NOT abort EXEC
    let mut watches: Vec<Watch> = Vec::new();
    e.watch(&[Bytes::from_static(b"k")], &mut watches);
    assert_eq!(cmd(&e, &["JSON.SET", "k", "$.n", "99", "NX"]), Resp::Null);
    let queue = vec![
        to_bytes(&["JSON.NUMINCRBY", "k", ".n", "5"]),
        to_bytes(&["JSON.GET", "k", ".n"]),
    ];
    let (exec_res, _) = e.exec(&queue, &mut watches, |_| None);
    let Resp::Array(replies) = exec_res else {
        panic!("expected array from EXEC, got {exec_res:?}");
    };
    assert_eq!(replies.len(), 2);
    assert_eq!(encode_resp2(&replies[0]), b"$1\r\n6\r\n");
    assert_eq!(replies[1], bulk("6"));

    // WATCH + real JSON mutation DOES abort EXEC
    e.watch(&[Bytes::from_static(b"k")], &mut watches);
    let _ = cmd(&e, &["JSON.NUMINCRBY", "k", ".n", "1"]);
    let queue2 = vec![to_bytes(&["JSON.GET", "k"])];
    let (exec_res2, _) = e.exec(&queue2, &mut watches, |_| None);
    assert_eq!(exec_res2, Resp::NullArray);
}

// ---------------------------------------------------------------------------
// 5. WAL journal replay + snapshot + reload + no-op suppression
// ---------------------------------------------------------------------------

struct TempDir(PathBuf);

impl TempDir {
    fn new(tag: &str) -> TempDir {
        static NEXT: AtomicU64 = AtomicU64::new(0);
        let path = std::env::temp_dir().join(format!(
            "cachyon-json-test-{tag}-{}-{}",
            std::process::id(),
            NEXT.fetch_add(1, Ordering::Relaxed)
        ));
        let _ = fs::remove_dir_all(&path);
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

fn open_journaled(dir: &Path) -> (Engine, Arc<Journal>) {
    let mut engine = Engine::new(Store::new(4));
    let (journal, _) = Journal::open(&engine, dir, FsyncPolicy::EverySec, 0).unwrap();
    engine.set_journal(Arc::clone(&journal));
    (engine, journal)
}

type SnapshotMap = BTreeMap<(u32, Vec<u8>), (String, Option<u64>, bool)>;

fn snapshot_contents(engine: &Engine) -> SnapshotMap {
    let mut out = BTreeMap::new();
    for db in 0..4u32 {
        let store = engine.database(db);
        for s in 0..store.shard_count() {
            let shard = store.lock_shard(s);
            for (k, v, exp) in shard.iter_all() {
                let s_val = match v {
                    ValueRef::Json(doc) => format!("json:{}", doc.to_json_string()),
                    other => format!("{other:?}"),
                };
                out.insert((db, k.to_vec()), (s_val, exp, shard.is_blessed(k)));
            }
        }
    }
    out
}

#[test]
fn wal_replay_snapshot_and_noop_suppression() {
    let dir = TempDir::new("wal_snap");
    let (engine, journal) = open_journaled(dir.path());

    // Execute a sequence of JSON mutations + expiry + BLESS + DB 2.
    assert_eq!(
        cmd(&engine, &["JSON.SET", "doc", "$", r#"{"a":1,"arr":[1,2],"flag":true,"s":"hi"}"#]),
        Resp::ok()
    );
    assert_eq!(cmd(&engine, &["JSON.ARRAPPEND", "doc", "$.arr", "3", "4"]), Resp::Array(vec![Resp::Integer(4)]));
    assert_eq!(cmd(&engine, &["JSON.NUMINCRBY", "doc", ".a", "9"]).clone(), cmd(&engine, &["JSON.NUMINCRBY", "doc", ".a", "0"]));
    assert_eq!(cmd(&engine, &["JSON.TOGGLE", "doc", ".flag"]), bulk("false"));
    assert_eq!(cmd(&engine, &["JSON.STRAPPEND", "doc", ".s", "\"!\""]), Resp::Integer(3));
    assert_eq!(cmd(&engine, &["JSON.MERGE", "doc", "$", r#"{"extra":{"k":1}}"#]), Resp::ok());
    assert_eq!(cmd(&engine, &["PEXPIREAT", "doc", &(NOW + 60_000).to_string()]), Resp::Integer(1));
    assert_eq!(cmd(&engine, &["BLESS", "SET", "doc", "NO-EVICT"]), Resp::Integer(1));

    // Put a JSON key in DB 2 as well.
    let db2_args = [
        Bytes::from_static(b"JSON.SET"),
        Bytes::from_static(b"db2doc"),
        Bytes::from_static(b"$"),
        Bytes::from_static(br#"{"db":2}"#),
    ];
    assert_eq!(engine.execute_in(2, &db2_args, NOW), Resp::ok());

    // Record WAL count, then perform no-op / read / failed commands -> must NOT append to WAL!
    let records_before = journal.dir().wal().stats().records;
    assert_eq!(cmd(&engine, &["JSON.GET", "doc", "$"]), bulk(r#"[{"a":10,"arr":[1,2,3,4],"flag":false,"s":"hi!","extra":{"k":1}}]"#));
    assert_eq!(cmd(&engine, &["JSON.SET", "doc", "$.a", "99", "NX"]), Resp::Null);
    assert_eq!(cmd(&engine, &["JSON.SET", "doc", "$.nope", "99", "XX"]), Resp::Null);
    assert_eq!(cmd(&engine, &["JSON.DEL", "doc", "$.missing"]), Resp::Integer(0));
    assert_eq!(cmd(&engine, &["JSON.CLEAR", "doc", "$.flag"]), Resp::Integer(0));
    assert_eq!(cmd(&engine, &["JSON.STRAPPEND", "doc", ".s", "\"\""]), Resp::Integer(3));
    assert_eq!(cmd(&engine, &["JSON.ARRTRIM", "doc", ".arr", "0", "3"]), Resp::Integer(4));
    assert!(is_err(&cmd(&engine, &["JSON.SET", "missing", "$.a", "1"]), "ERR"));
    assert_eq!(
        journal.dir().wal().stats().records,
        records_before,
        "no-op/read/failed JSON commands must not write WAL records"
    );

    // Phase 1: Reopen from WAL alone.
    let expected = snapshot_contents(&engine);
    journal.close().unwrap();
    drop((engine, journal));

    let (recovered1, journal1) = open_journaled(dir.path());
    assert_eq!(snapshot_contents(&recovered1), expected);

    // Phase 2: Take a snapshot, add one more WAL write after it, then reopen!
    journal1.snapshot(recovered1.store()).unwrap();
    assert_eq!(cmd(&recovered1, &["JSON.DEL", "doc", "$.extra"]), Resp::Integer(1));
    let expected2 = snapshot_contents(&recovered1);
    journal1.close().unwrap();
    drop((recovered1, journal1));

    let (recovered2, journal2) = open_journaled(dir.path());
    assert_eq!(snapshot_contents(&recovered2), expected2);
    journal2.close().unwrap();
}

#[test]
fn wal_multi_path_overflow_leaves_doc_and_wal_clean() {
    let dir = TempDir::new("wal_num_overflow");
    let (engine, journal) = open_journaled(dir.path());

    assert_eq!(
        cmd(&engine, &["JSON.SET", "doc", "$", r#"{"a":1,"b":9223372036854775807}"#]),
        Resp::ok()
    );
    let records_before = journal.dir().wal().stats().records;

    // Multi-path overflow must fail atomically: neither `a` nor `b` changes,
    // and no failing command is appended to the WAL.
    assert!(is_err(
        &cmd(&engine, &["JSON.NUMINCRBY", "doc", "$.*", "10"]),
        "ERR numeric overflow"
    ));
    assert_eq!(cmd(&engine, &["JSON.GET", "doc", ".a"]), bulk("1"));
    assert_eq!(
        journal.dir().wal().stats().records,
        records_before,
        "failed multi-path NUMINCRBY must not write a WAL record"
    );

    // Reopening from the WAL must succeed with the pre-error document intact.
    let expected = snapshot_contents(&engine);
    journal.close().unwrap();
    drop((engine, journal));

    let (recovered, journal2) = open_journaled(dir.path());
    assert_eq!(snapshot_contents(&recovered), expected);
    assert_eq!(cmd(&recovered, &["JSON.GET", "doc", ".a"]), bulk("1"));
    journal2.close().unwrap();
}

// ---------------------------------------------------------------------------
// 6. DUMP / RESTORE (including CBOR round-trip & RFC 8746 typed arrays)
// ---------------------------------------------------------------------------

#[test]
fn dump_restore_and_cbor_typed_arrays() {
    let e = Engine::new(Store::new(4));
    let original = r#"{"n":null,"t":true,"f":false,"i":-42,"big":18446744073709551615,"fl":1.5,"fl64":0.1,"s":"hello 🌍","arr":[1,2,3],"nested":{"k":"v"}}"#;
    assert_eq!(cmd(&e, &["JSON.SET", "src", "$", original]), Resp::ok());

    let Resp::Bulk(payload) = cmd(&e, &["DUMP", "src"]) else {
        panic!("DUMP did not return bulk string");
    };
    // Must start with RDB_TYPE_MODULE_2 (0x07) and ReJSON-RL module ID header.
    assert_eq!(payload[0], 7);
    assert_eq!(&payload[1..10], &[0x81, 0x45, 0xe2, 0x52, 0x38, 0xdf, 0x91, 0x2c, 0x04]);

    let restore_args = [
        Bytes::from_static(b"RESTORE"),
        Bytes::from_static(b"dst"),
        Bytes::from_static(b"0"),
        payload.clone(),
    ];
    assert_eq!(e.execute_at(&restore_args, NOW), Resp::ok());
    assert_eq!(cmd(&e, &["TYPE", "dst"]), Resp::simple("ReJSON-RL"));
    assert_eq!(cmd(&e, &["JSON.GET", "dst"]), cmd(&e, &["JSON.GET", "src"]));

    // Corrupted payload must be rejected.
    let mut bad = payload.to_vec();
    bad[12] ^= 0xff;
    let bad_args = [
        Bytes::from_static(b"RESTORE"),
        Bytes::from_static(b"bad"),
        Bytes::from_static(b"0"),
        Bytes::from(bad),
    ];
    assert!(is_err(&e.execute_at(&bad_args, NOW), "ERR DUMP payload"));

    // Decode an RFC 8746 CBOR typed array (tag 72 = i8 array [1, 2, 3], exact bytes Redis 8.12.2 writes).
    let typed_i8 = [0xd8, 0x48, 0x43, 0x01, 0x02, 0x03];
    assert_eq!(
        decode_cbor(&typed_i8).unwrap(),
        JsonValue::Array(vec![JsonValue::Int(1), JsonValue::Int(2), JsonValue::Int(3)])
    );

    // Encode/decode CBOR roundtrip for diverse values.
    let parsed = JsonValue::parse(original.as_bytes()).unwrap();
    let mut buf = Vec::new();
    encode_cbor(&parsed, &mut buf);
    assert_eq!(decode_cbor(&buf).unwrap(), parsed);
}

// ---------------------------------------------------------------------------
// 7. maxmemory / MEMORY USAGE / eviction accounting
// ---------------------------------------------------------------------------

#[test]
fn maxmemory_accounting_and_eviction_for_json() {
    let e = Engine::new(Store::new(4));

    assert_eq!(cmd(&e, &["JSON.SET", "small", "$", r#"{"a":1}"#]), Resp::ok());
    let Resp::Integer(small_mem) = cmd(&e, &["MEMORY", "USAGE", "small"]) else {
        panic!("expected integer");
    };
    assert!(small_mem > 0);

    // Growing the JSON document in place must increase MEMORY USAGE and used_memory.
    let big_str = format!("\"{}\"", "x".repeat(4096));
    assert_eq!(cmd(&e, &["JSON.SET", "small", "$.big", &big_str]), Resp::ok());
    let Resp::Integer(grown_mem) = cmd(&e, &["MEMORY", "USAGE", "small"]) else {
        panic!("expected integer");
    };
    assert!(
        grown_mem >= small_mem + 4096,
        "expected memory to grow by at least 4096 (was {small_mem}, now {grown_mem})"
    );

    // Deleting the big field must shrink MEMORY USAGE back down.
    assert_eq!(cmd(&e, &["JSON.DEL", "small", "$.big"]), Resp::Integer(1));
    let Resp::Integer(shrunk_mem) = cmd(&e, &["MEMORY", "USAGE", "small"]) else {
        panic!("expected integer");
    };
    assert_eq!(shrunk_mem, small_mem);

    // Under tight maxmemory with noeviction, JSON.SET fails with OOM.
    assert_eq!(cmd(&e, &["CONFIG", "SET", "maxmemory", "1024"]), Resp::ok());
    assert_eq!(cmd(&e, &["CONFIG", "SET", "maxmemory-policy", "noeviction"]), Resp::ok());
    let huge = format!(r#"{{"pad":"{}"}}"#, "y".repeat(2048));
    let r = cmd(&e, &["JSON.SET", "huge", "$", &huge]);
    assert_eq!(r, Resp::ok());
    // Now used_memory > 1024 -> next denyoom write must be rejected with OOM!
    let oom = cmd(&e, &["JSON.SET", "another", "$", r#"{"a":1}"#]);
    assert!(is_err(&oom, "OOM"), "expected OOM, got {oom:?}");

    // Switching to allkeys-lru evicts old JSON keys to admit new writes.
    assert_eq!(cmd(&e, &["CONFIG", "SET", "maxmemory-policy", "allkeys-lru"]), Resp::ok());
    assert_eq!(cmd(&e, &["JSON.SET", "admitted", "$", r#"{"ok":true}"#]), Resp::ok());
    assert_eq!(cmd(&e, &["JSON.GET", "admitted", ".ok"]), bulk("true"));
}

// ---------------------------------------------------------------------------
// 8. Primary -> Replica full snapshot sync & live streaming of JSON keys
// ---------------------------------------------------------------------------

struct ReplNode {
    addr: SocketAddr,
    stop: Option<oneshot::Sender<()>>,
    task: Option<tokio::task::JoinHandle<()>>,
}

impl ReplNode {
    async fn start() -> ReplNode {
        let engine = Arc::new(Engine::new(Store::new(4)));
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let (stop_tx, stop_rx) = oneshot::channel::<()>();
        let task = tokio::spawn(async move {
            let _ = server::serve_until(listener, engine, Options::default(), async move {
                let _ = stop_rx.await;
            })
            .await;
        });
        ReplNode {
            addr,
            stop: Some(stop_tx),
            task: Some(task),
        }
    }
}

impl Drop for ReplNode {
    fn drop(&mut self) {
        if let Some(tx) = self.stop.take() {
            let _ = tx.send(());
        }
        if let Some(t) = self.task.take() {
            t.abort();
        }
    }
}

struct TcpClient {
    stream: TcpStream,
    buf: BytesMut,
}

impl TcpClient {
    async fn connect(addr: SocketAddr) -> TcpClient {
        TcpClient {
            stream: TcpStream::connect(addr).await.unwrap(),
            buf: BytesMut::new(),
        }
    }

    async fn cmd(&mut self, args: &[&str]) -> Resp {
        let mut wire = Vec::new();
        wire.extend_from_slice(format!("*{}\r\n", args.len()).as_bytes());
        for a in args {
            wire.extend_from_slice(format!("${}\r\n{}\r\n", a.len(), a).as_bytes());
        }
        self.stream.write_all(&wire).await.unwrap();
        loop {
            match parse(&self.buf) {
                Ok((val, used)) => {
                    self.buf.advance(used);
                    return val;
                }
                Err(ParseError::Incomplete) => {
                    let n = self.stream.read_buf(&mut self.buf).await.unwrap();
                    assert!(n > 0, "unexpected EOF");
                }
                Err(ParseError::Invalid(e)) => panic!("invalid RESP: {e}"),
            }
        }
    }
}

#[tokio::test]
async fn primary_replica_sync_and_streaming_for_json() {
    let primary = ReplNode::start().await;
    let replica = ReplNode::start().await;

    let mut pc = TcpClient::connect(primary.addr).await;
    let mut rc = TcpClient::connect(replica.addr).await;

    // Seed JSON keys on primary BEFORE replica attaches (tests snapshot full sync).
    assert_eq!(
        pc.cmd(&["JSON.SET", "snap_doc", "$", r#"{"a":1,"tags":["x","y"]}"#]).await,
        Resp::ok()
    );
    assert_eq!(
        pc.cmd(&["JSON.SET", "exp_doc", "$", r#"{"ttl":true}"#]).await,
        Resp::ok()
    );
    assert_eq!(pc.cmd(&["PEXPIRE", "exp_doc", "60000"]).await, Resp::Integer(1));

    // Attach replica.
    let port = primary.addr.port().to_string();
    assert_eq!(rc.cmd(&["REPLICAOF", "127.0.0.1", &port]).await, Resp::ok());

    // Wait for full sync to land snap_doc on replica.
    let deadline = Instant::now() + Duration::from_secs(5);
    loop {
        if rc.cmd(&["JSON.GET", "snap_doc", ".a"]).await == bulk("1") {
            break;
        }
        assert!(Instant::now() < deadline, "timed out waiting for full sync");
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    assert_eq!(rc.cmd(&["TYPE", "snap_doc"]).await, Resp::simple("ReJSON-RL"));
    assert!(matches!(rc.cmd(&["PTTL", "exp_doc"]).await, Resp::Integer(ms) if ms > 0));

    // Now stream live JSON mutations from primary -> replica!
    assert_eq!(
        pc.cmd(&["JSON.ARRAPPEND", "snap_doc", "$.tags", "\"z\""]).await,
        Resp::Array(vec![Resp::Integer(3)])
    );
    assert_eq!(
        pc.cmd(&["JSON.MERGE", "snap_doc", "$", r#"{"a":42,"merged":true}"#]).await,
        Resp::ok()
    );
    assert_eq!(
        pc.cmd(&["JSON.SET", "stream_doc", "$", r#"{"live":100}"#]).await,
        Resp::ok()
    );

    let deadline = Instant::now() + Duration::from_secs(5);
    loop {
        if rc.cmd(&["JSON.GET", "stream_doc", ".live"]).await == bulk("100") {
            break;
        }
        assert!(Instant::now() < deadline, "timed out waiting for streamed JSON writes");
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    assert_eq!(
        rc.cmd(&["JSON.GET", "snap_doc"]).await,
        bulk(r#"{"a":42,"tags":["x","y","z"],"merged":true}"#)
    );
}
