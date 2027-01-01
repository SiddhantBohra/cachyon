//! End-to-end integration tests for `O(budget)` `SCAN` and bounded
//! `CLIENT TRACKING` (`tracking-table-max-keys`).

use bytes::{Buf, Bytes, BytesMut};
use cachyon::engine::Engine;
use cachyon::resp::Resp;
use cachyon::server;
use cachyon::store::Store;
use std::collections::HashSet;
use std::io::{BufRead, BufReader, Read, Write};
use std::net::SocketAddr;
use std::path::{Path, PathBuf};
use std::process::{Child, Command, Stdio};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{mpsc, Arc};
use std::time::{Duration, Instant};
use tokio::io::{AsyncRead, AsyncReadExt, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream};

async fn start_server(shards: usize) -> (SocketAddr, Arc<Engine>) {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let engine = Arc::new(Engine::new(Store::new(shards)));
    tokio::spawn(server::serve(listener, Arc::clone(&engine)));
    (addr, engine)
}

struct Client {
    socket: TcpStream,
    buffer: BytesMut,
}

impl Client {
    async fn connect(addr: SocketAddr) -> Client {
        Client {
            socket: TcpStream::connect(addr).await.unwrap(),
            buffer: BytesMut::new(),
        }
    }

    async fn send_args(&mut self, args: &[&str]) {
        let wire = Resp::bulk_array(args.iter().map(|s| s.as_bytes().to_vec())).to_bytes();
        self.socket.write_all(&wire).await.unwrap();
    }

    async fn read(&mut self) -> Option<Resp> {
        read_reply(&mut self.socket, &mut self.buffer).await
    }

    async fn read_timeout(&mut self, dur: Duration) -> Option<Resp> {
        tokio::time::timeout(dur, self.read()).await.ok().flatten()
    }

    async fn run(&mut self, args: &[&str]) -> Resp {
        self.send_args(args).await;
        self.read().await.expect("connection closed")
    }

    /// Run a command on a RESP3 tracking connection, collecting any
    /// interleaved push frames that arrive before the command reply.
    async fn run_collecting_pushes(&mut self, args: &[&str], pushes: &mut Vec<Resp>) -> Resp {
        self.send_args(args).await;
        loop {
            let reply = self.read().await.expect("connection closed");
            if matches!(reply, Resp::Push(_)) {
                pushes.push(reply);
            } else {
                return reply;
            }
        }
    }

    /// Drain all push frames currently queued or arriving within `wait`.
    async fn drain_pushes(&mut self, wait: Duration) -> Vec<Resp> {
        let mut out = Vec::new();
        while let Some(msg) = self.read_timeout(wait).await {
            out.push(msg);
        }
        out
    }
}

/// Parse a single RESP2 or RESP3 frame from `buf`, returning `Ok(Some((resp, used)))`,
/// `Ok(None)` if incomplete, or `Err` on malformed input.
fn parse_resp(buf: &[u8]) -> Result<Option<(Resp, usize)>, String> {
    fn line(buf: &[u8]) -> Option<(&[u8], usize)> {
        let pos = buf.windows(2).position(|w| w == b"\r\n")?;
        Some((&buf[..pos], pos + 2))
    }

    if buf.is_empty() {
        return Ok(None);
    }
    let Some((head, mut used)) = line(&buf[1..]) else {
        return Ok(None);
    };
    used += 1;
    let head_str = || std::str::from_utf8(head).map_err(|e| e.to_string());
    match buf[0] {
        b'+' => Ok(Some((Resp::Simple(Bytes::copy_from_slice(head)), used))),
        b'-' => Ok(Some((Resp::Error(Bytes::copy_from_slice(head)), used))),
        b':' => {
            let n: i64 = head_str()?.parse().map_err(|e| format!("bad int: {e}"))?;
            Ok(Some((Resp::Integer(n), used)))
        }
        b'_' => Ok(Some((Resp::Null, used))),
        b'$' => {
            let len: i64 = head_str()?.parse().map_err(|e| format!("bad bulk len: {e}"))?;
            if len < 0 {
                return Ok(Some((Resp::Null, used)));
            }
            let len = len as usize;
            if buf.len() < used + len + 2 {
                return Ok(None);
            }
            let body = Bytes::copy_from_slice(&buf[used..used + len]);
            Ok(Some((Resp::Bulk(body), used + len + 2)))
        }
        b'*' | b'>' | b'~' => {
            let tag = buf[0];
            let count: i64 = head_str()?.parse().map_err(|e| format!("bad array len: {e}"))?;
            if count < 0 {
                return Ok(Some((Resp::Null, used)));
            }
            let mut items = Vec::with_capacity(count as usize);
            for _ in 0..count {
                let Some((item, n)) = parse_resp(&buf[used..])? else {
                    return Ok(None);
                };
                used += n;
                items.push(item);
            }
            let resp = match tag {
                b'>' => Resp::Push(items),
                b'~' => Resp::Set(items),
                _ => Resp::Array(items),
            };
            Ok(Some((resp, used)))
        }
        b'%' => {
            let pairs: i64 = head_str()?.parse().map_err(|e| format!("bad map len: {e}"))?;
            if pairs < 0 {
                return Ok(Some((Resp::Null, used)));
            }
            let mut items = Vec::with_capacity((pairs as usize) * 2);
            for _ in 0..(pairs * 2) {
                let Some((item, n)) = parse_resp(&buf[used..])? else {
                    return Ok(None);
                };
                used += n;
                items.push(item);
            }
            Ok(Some((Resp::Map(items), used)))
        }
        other => Err(format!("unknown RESP type byte '{}'", other as char)),
    }
}

async fn read_reply<R: AsyncRead + Unpin>(reader: &mut R, buffer: &mut BytesMut) -> Option<Resp> {
    loop {
        match parse_resp(buffer) {
            Ok(Some((reply, used))) => {
                buffer.advance(used);
                return Some(reply);
            }
            Ok(None) => {}
            Err(error) => panic!("server sent invalid RESP: {error}"),
        }
        if reader.read_buf(buffer).await.unwrap() == 0 {
            assert!(buffer.is_empty(), "connection closed inside a reply");
            return None;
        }
    }
}

fn bulk(s: &str) -> Resp {
    Resp::bulk(s.to_owned())
}

fn error_text(reply: Resp) -> String {
    match reply {
        Resp::Error(b) => String::from_utf8_lossy(&b).into_owned(),
        other => panic!("expected error, got {other:?}"),
    }
}

fn extract_invalidated_keys(resp: &Resp) -> Option<Vec<String>> {
    match resp {
        // RESP3 push: >2 $10 invalidate *N ...
        Resp::Push(items) if items.len() == 2 => {
            if items[0] != bulk("invalidate") {
                return None;
            }
            match &items[1] {
                Resp::Array(keys) => Some(
                    keys.iter()
                        .map(|k| match k {
                            Resp::Bulk(b) => String::from_utf8_lossy(b).into_owned(),
                            other => panic!("unexpected key in invalidate push: {other:?}"),
                        })
                        .collect(),
                ),
                _ => None,
            }
        }
        // RESP2 pubsub message: *3 $7 message $20 __redis__:invalidate *N ...
        Resp::Array(items) if items.len() == 3 => {
            if items[0] != bulk("message") || items[1] != bulk("__redis__:invalidate") {
                return None;
            }
            match &items[2] {
                Resp::Array(keys) => Some(
                    keys.iter()
                        .map(|k| match k {
                            Resp::Bulk(b) => String::from_utf8_lossy(b).into_owned(),
                            other => panic!("unexpected key in pubsub invalidate: {other:?}"),
                        })
                        .collect(),
                ),
                _ => None,
            }
        }
        _ => None,
    }
}

async fn full_scan(client: &mut Client, extra: &[&str]) -> Vec<String> {
    let mut cursor = "0".to_string();
    let mut out = Vec::new();
    loop {
        let mut args = vec!["SCAN", &cursor];
        args.extend_from_slice(extra);
        let Resp::Array(pair) = client.run(&args).await else {
            panic!("SCAN did not return array");
        };
        assert_eq!(pair.len(), 2);
        let Resp::Bulk(next) = &pair[0] else {
            panic!("cursor not bulk");
        };
        let Resp::Array(keys) = &pair[1] else {
            panic!("keys not array");
        };
        for k in keys {
            let Resp::Bulk(b) = k else {
                panic!("key not bulk");
            };
            out.push(String::from_utf8_lossy(b).into_owned());
        }
        cursor = String::from_utf8_lossy(next).into_owned();
        if cursor == "0" {
            break;
        }
    }
    out
}

#[tokio::test]
async fn scan_e2e_complete_walk_filters_and_subexpiry() {
    let (addr, _engine) = start_server(4).await;
    let mut c = Client::connect(addr).await;

    let mut expected_all = HashSet::new();
    for i in 0..400 {
        let k = format!("str:{i:04}");
        assert_eq!(c.run(&["SET", &k, "v"]).await, Resp::ok());
        expected_all.insert(k);
    }
    for i in 0..40 {
        let k = format!("lst:{i:02}");
        assert_eq!(c.run(&["RPUSH", &k, "a"]).await, Resp::Integer(1));
        expected_all.insert(k);
    }
    // Add an already-expired key (PX 1) and a hash whose sole field expires.
    assert_eq!(c.run(&["SET", "exp:gone", "v", "PX", "1"]).await, Resp::ok());
    assert_eq!(
        c.run(&["HSET", "h:gone", "f1", "v1"]).await,
        Resp::Integer(1)
    );
    assert_eq!(
        c.run(&["HPEXPIRE", "h:gone", "1", "FIELDS", "1", "f1"])
            .await,
        Resp::Array(vec![Resp::Integer(1)])
    );
    tokio::time::sleep(Duration::from_millis(20)).await;

    for count in ["1", "7", "10", "50", "500"] {
        let keys = full_scan(&mut c, &["COUNT", count]).await;
        let uniq: HashSet<String> = keys.iter().cloned().collect();
        assert_eq!(keys.len(), uniq.len(), "duplicates with COUNT {count}");
        assert_eq!(uniq, expected_all, "mismatch with COUNT {count}");
    }

    let matched = full_scan(&mut c, &["MATCH", "lst:*", "COUNT", "5"]).await;
    assert_eq!(matched.len(), 40);
    assert!(matched.iter().all(|k| k.starts_with("lst:")));

    let typed = full_scan(&mut c, &["TYPE", "list", "COUNT", "5"]).await;
    assert_eq!(typed.len(), 40);
    assert!(typed.iter().all(|k| k.starts_with("lst:")));
}

#[tokio::test]
async fn scan_e2e_mid_walk_mutations_and_resizes() {
    let (addr, _engine) = start_server(4).await;
    let mut c = Client::connect(addr).await;

    let mut stable = HashSet::new();
    for i in 0..250 {
        let k = format!("stable:{i:04}");
        assert_eq!(c.run(&["SET", &k, "v"]).await, Resp::ok());
        stable.insert(k);
    }

    let mut cursor = "0".to_string();
    let mut seen_stable = Vec::new();
    let mut round = 0usize;
    loop {
        let Resp::Array(pair) = c.run(&["SCAN", &cursor, "COUNT", "5"]).await else {
            panic!("SCAN did not return array");
        };
        let Resp::Bulk(next) = &pair[0] else { panic!() };
        let Resp::Array(keys) = &pair[1] else { panic!() };
        for k in keys {
            let Resp::Bulk(b) = k else { panic!() };
            let s = String::from_utf8_lossy(b).into_owned();
            if s.starts_with("stable:") {
                seen_stable.push(s);
            }
        }
        cursor = String::from_utf8_lossy(next).into_owned();
        if cursor == "0" {
            break;
        }
        // Trigger resizes via insertions and removals between steps.
        for j in 0..30 {
            let k = format!("churn:{round}:{j}");
            assert_eq!(c.run(&["SET", &k, "x"]).await, Resp::ok());
        }
        if round >= 2 {
            for j in 0..30 {
                let k = format!("churn:{}:{j}", round - 2);
                let _ = c.run(&["DEL", &k]).await;
            }
        }
        round += 1;
    }

    let uniq: HashSet<String> = seen_stable.iter().cloned().collect();
    assert_eq!(seen_stable.len(), uniq.len(), "stable key seen twice");
    assert_eq!(uniq, stable);
}

#[tokio::test]
async fn config_tracking_table_max_keys_get_set_and_errors() {
    let (addr, engine) = start_server(4).await;
    let mut c = Client::connect(addr).await;

    assert_eq!(
        c.run(&["CONFIG", "GET", "tracking-table-max-keys"]).await,
        Resp::Array(vec![bulk("tracking-table-max-keys"), bulk("1000000")])
    );
    assert_eq!(engine.store().tracking_table_max_keys(), 1_000_000);

    // Exact Redis 8.12.2 error messages for invalid/out-of-range values.
    assert_eq!(
        error_text(
            c.run(&["CONFIG", "SET", "tracking-table-max-keys", "-1"])
                .await
        ),
        "ERR CONFIG SET failed (possibly related to argument 'tracking-table-max-keys') - argument must be between 0 and 9223372036854775807 inclusive"
    );
    for bad in ["abc", "1k", "+5", "012", "9223372036854775808"] {
        assert_eq!(
            error_text(
                c.run(&["CONFIG", "SET", "tracking-table-max-keys", bad])
                    .await
            ),
            "ERR CONFIG SET failed (possibly related to argument 'tracking-table-max-keys') - argument couldn't be parsed into an integer",
            "bad={bad}"
        );
    }

    // Valid edge values: 0 (unlimited), 1, i64::MAX, default.
    for val in ["0", "1", "9223372036854775807", "1000000"] {
        assert_eq!(
            c.run(&["CONFIG", "SET", "tracking-table-max-keys", val])
                .await,
            Resp::ok()
        );
        assert_eq!(
            c.run(&["CONFIG", "GET", "tracking-table-max-keys"]).await,
            Resp::Array(vec![bulk("tracking-table-max-keys"), bulk(val)])
        );
    }
}

#[tokio::test]
async fn tracking_eviction_on_remember_resp3_and_noloop() {
    let (addr, engine) = start_server(4).await;
    let mut admin = Client::connect(addr).await;
    let mut c1 = Client::connect(addr).await;

    assert_eq!(
        admin
            .run(&["CONFIG", "SET", "tracking-table-max-keys", "3"])
            .await,
        Resp::ok()
    );
    let _ = c1.run(&["HELLO", "3"]).await;
    // NOLOOP suppresses write self-invalidations, NOT cap evictions (matches Redis 8.12.2).
    assert_eq!(
        c1.run(&["CLIENT", "TRACKING", "ON", "NOLOOP"]).await,
        Resp::ok()
    );

    let mut pushes = Vec::new();
    for i in 0..6 {
        let key = format!("k{i}");
        let reply = c1.run_collecting_pushes(&["GET", &key], &mut pushes).await;
        assert_eq!(reply, Resp::Null);
    }
    pushes.extend(c1.drain_pushes(Duration::from_millis(100)).await);

    let evicted: Vec<String> = pushes
        .iter()
        .filter_map(extract_invalidated_keys)
        .flatten()
        .collect();
    assert_eq!(evicted.len(), 3, "expected 3 evictions, got {evicted:?}");
    assert_eq!(engine.store().tracking_total_keys(), 3);
    // Most recently read key (`k5`) should still be tracked (not evicted).
    assert!(!evicted.contains(&"k5".to_string()));
    assert_eq!(admin.run(&["SET", "k5", "new"]).await, Resp::ok());
    let after_write = c1.drain_pushes(Duration::from_millis(100)).await;
    let write_inv: Vec<String> = after_write
        .iter()
        .filter_map(extract_invalidated_keys)
        .flatten()
        .collect();
    assert_eq!(write_inv, vec!["k5".to_string()]);
    assert_eq!(engine.store().tracking_total_keys(), 2);

    // Self-write with NOLOOP still suppresses write invalidation.
    assert_eq!(c1.run(&["GET", "selfk"]).await, Resp::Null);
    assert_eq!(c1.run(&["SET", "selfk", "1"]).await, Resp::ok());
    assert!(c1.drain_pushes(Duration::from_millis(50)).await.is_empty());
}

#[tokio::test]
async fn tracking_eviction_on_dynamic_config_set_lowering_and_unlimited() {
    let (addr, engine) = start_server(8).await;
    let mut admin = Client::connect(addr).await;
    let mut c1 = Client::connect(addr).await;

    assert_eq!(
        admin
            .run(&["CONFIG", "SET", "tracking-table-max-keys", "20"])
            .await,
        Resp::ok()
    );
    let _ = c1.run(&["HELLO", "3"]).await;
    assert_eq!(
        c1.run(&["CLIENT", "TRACKING", "ON", "NOLOOP"]).await,
        Resp::ok()
    );

    let mut pushes = Vec::new();
    for i in 0..10 {
        let key = format!("dyn:{i}");
        let reply = c1.run_collecting_pushes(&["GET", &key], &mut pushes).await;
        assert_eq!(reply, Resp::Null);
    }
    assert!(pushes.is_empty());
    assert_eq!(engine.store().tracking_total_keys(), 10);

    // Lower cap from 20 to 3: must evict 7 keys immediately and push invalidations.
    assert_eq!(
        admin
            .run(&["CONFIG", "SET", "tracking-table-max-keys", "3"])
            .await,
        Resp::ok()
    );
    assert_eq!(engine.store().tracking_total_keys(), 3);

    let drained = c1.drain_pushes(Duration::from_millis(150)).await;
    let evicted: HashSet<String> = drained
        .iter()
        .filter_map(extract_invalidated_keys)
        .flatten()
        .collect();
    assert_eq!(evicted.len(), 7, "expected 7 distinct evictions, got {evicted:?}");

    // Setting cap to 0 disables eviction (unlimited).
    assert_eq!(
        admin
            .run(&["CONFIG", "SET", "tracking-table-max-keys", "0"])
            .await,
        Resp::ok()
    );
    let mut pushes2 = Vec::new();
    for i in 0..15 {
        let key = format!("unlim:{i}");
        let reply = c1.run_collecting_pushes(&["GET", &key], &mut pushes2).await;
        assert_eq!(reply, Resp::Null);
    }
    pushes2.extend(c1.drain_pushes(Duration::from_millis(50)).await);
    assert!(pushes2.is_empty(), "cap=0 must not evict: {pushes2:?}");
    assert_eq!(engine.store().tracking_total_keys(), 18);

    // FLUSHALL clears tracked keys and zeroes total_keys.
    assert_eq!(admin.run(&["FLUSHALL"]).await, Resp::ok());
    assert_eq!(engine.store().tracking_total_keys(), 0);
}

#[tokio::test]
async fn tracking_eviction_redirect_and_broken_redirect() {
    let (addr, engine) = start_server(4).await;
    let mut admin = Client::connect(addr).await;
    let mut sub = Client::connect(addr).await;
    let mut reader = Client::connect(addr).await;

    assert_eq!(
        admin
            .run(&["CONFIG", "SET", "tracking-table-max-keys", "2"])
            .await,
        Resp::ok()
    );
    let Resp::Integer(sub_id) = sub.run(&["CLIENT", "ID"]).await else {
        panic!("CLIENT ID did not return integer");
    };
    let sub_id_str = sub_id.to_string();
    let _ = sub.run(&["SUBSCRIBE", "__redis__:invalidate"]).await;

    let _ = reader.run(&["HELLO", "3"]).await;
    assert_eq!(
        reader
            .run(&["CLIENT", "TRACKING", "ON", "REDIRECT", &sub_id_str, "NOLOOP"])
            .await,
        Resp::ok()
    );

    for i in 0..4 {
        let key = format!("redir:{i}");
        assert_eq!(reader.run(&["GET", &key]).await, Resp::Null);
    }
    assert_eq!(engine.store().tracking_total_keys(), 2);

    let sub_msgs = sub.drain_pushes(Duration::from_millis(150)).await;
    let evicted: Vec<String> = sub_msgs
        .iter()
        .filter_map(extract_invalidated_keys)
        .flatten()
        .collect();
    assert_eq!(
        evicted.len(),
        2,
        "expected 2 redirected eviction invalidations, got {evicted:?}"
    );

    // Disconnect redirect target and trigger another eviction: reader gets broken redirect.
    drop(sub);
    tokio::time::sleep(Duration::from_millis(50)).await;
    let mut reader_pushes = Vec::new();
    let _ = reader
        .run_collecting_pushes(&["GET", "redir:after1"], &mut reader_pushes)
        .await;
    let _ = reader
        .run_collecting_pushes(&["GET", "redir:after2"], &mut reader_pushes)
        .await;
    reader_pushes.extend(reader.drain_pushes(Duration::from_millis(100)).await);
    assert!(
        reader_pushes.iter().any(|p| matches!(
            p,
            Resp::Push(items) if items.len() == 2 && items[0] == bulk("tracking-redir-broken")
        )),
        "expected tracking-redir-broken push, got {reader_pushes:?}"
    );
}

#[tokio::test]
async fn tracking_shared_key_counts_as_one_and_invalidates_both_readers() {
    let (addr, engine) = start_server(4).await;
    let mut admin = Client::connect(addr).await;
    let mut a = Client::connect(addr).await;
    let mut b = Client::connect(addr).await;

    assert_eq!(
        admin
            .run(&["CONFIG", "SET", "tracking-table-max-keys", "1"])
            .await,
        Resp::ok()
    );
    let _ = a.run(&["HELLO", "3"]).await;
    let _ = b.run(&["HELLO", "3"]).await;
    assert_eq!(a.run(&["CLIENT", "TRACKING", "ON"]).await, Resp::ok());
    assert_eq!(b.run(&["CLIENT", "TRACKING", "ON"]).await, Resp::ok());

    assert_eq!(a.run(&["GET", "shared"]).await, Resp::Null);
    assert_eq!(b.run(&["GET", "shared"]).await, Resp::Null);
    assert_eq!(engine.store().tracking_total_keys(), 1);
    assert!(a.drain_pushes(Duration::from_millis(50)).await.is_empty());
    assert!(b.drain_pushes(Duration::from_millis(50)).await.is_empty());

    // Reading a second distinct key evicts `shared` and notifies BOTH readers.
    let mut a_pushes = Vec::new();
    let reply = a
        .run_collecting_pushes(&["GET", "other"], &mut a_pushes)
        .await;
    assert_eq!(reply, Resp::Null);
    a_pushes.extend(a.drain_pushes(Duration::from_millis(100)).await);
    let b_pushes = b.drain_pushes(Duration::from_millis(100)).await;

    let a_inv: Vec<String> = a_pushes
        .iter()
        .filter_map(extract_invalidated_keys)
        .flatten()
        .collect();
    let b_inv: Vec<String> = b_pushes
        .iter()
        .filter_map(extract_invalidated_keys)
        .flatten()
        .collect();
    assert_eq!(a_inv, vec!["shared".to_string()]);
    assert_eq!(b_inv, vec!["shared".to_string()]);
    assert_eq!(engine.store().tracking_total_keys(), 1);
}

#[tokio::test]
async fn tracking_cap_inside_multi_exec_and_lua_never_deadlocks() {
    let (addr, engine) = start_server(8).await;
    let mut admin = Client::connect(addr).await;
    let mut c = Client::connect(addr).await;

    assert_eq!(
        admin
            .run(&["CONFIG", "SET", "tracking-table-max-keys", "2"])
            .await,
        Resp::ok()
    );
    let _ = c.run(&["HELLO", "3"]).await;
    assert_eq!(c.run(&["CLIENT", "TRACKING", "ON"]).await, Resp::ok());

    let mut pushes = Vec::new();
    assert_eq!(
        c.run_collecting_pushes(&["MULTI"], &mut pushes).await,
        Resp::ok()
    );
    for i in 0..8 {
        let key = format!("tx:{i}");
        assert_eq!(
            c.run_collecting_pushes(&["GET", &key], &mut pushes).await,
            Resp::simple("QUEUED")
        );
    }
    let exec_reply = c.run_collecting_pushes(&["EXEC"], &mut pushes).await;
    assert!(matches!(exec_reply, Resp::Array(ref items) if items.len() == 8));
    assert!(engine.store().tracking_total_keys() <= 2);

    // Lua script reading 10 keys across shards under cap=2.
    let lua_reply = c
        .run_collecting_pushes(
            &[
                "EVAL",
                "for i=1,#KEYS do redis.call('GET', KEYS[i]) end return 'ok'",
                "10",
                "lua:0",
                "lua:1",
                "lua:2",
                "lua:3",
                "lua:4",
                "lua:5",
                "lua:6",
                "lua:7",
                "lua:8",
                "lua:9",
            ],
            &mut pushes,
        )
        .await;
    assert_eq!(lua_reply, bulk("ok"));
    assert!(engine.store().tracking_total_keys() <= 2);

    pushes.extend(c.drain_pushes(Duration::from_millis(100)).await);
    let evicted: Vec<String> = pushes
        .iter()
        .filter_map(extract_invalidated_keys)
        .flatten()
        .collect();
    assert!(
        evicted.len() >= 16,
        "expected >= 16 eviction invalidations across tx + lua, got {}",
        evicted.len()
    );
}

#[tokio::test]
async fn tracking_bcast_unaffected_and_optin_respected() {
    let (addr, engine) = start_server(4).await;
    let mut admin = Client::connect(addr).await;
    let mut bcast = Client::connect(addr).await;
    let mut optin = Client::connect(addr).await;

    assert_eq!(
        admin
            .run(&["CONFIG", "SET", "tracking-table-max-keys", "2"])
            .await,
        Resp::ok()
    );
    let _ = bcast.run(&["HELLO", "3"]).await;
    assert_eq!(
        bcast
            .run(&["CLIENT", "TRACKING", "ON", "BCAST", "PREFIX", "bc:"])
            .await,
        Resp::ok()
    );
    for i in 0..5 {
        let key = format!("bc:{i}");
        assert_eq!(bcast.run(&["GET", &key]).await, Resp::Null);
    }
    assert_eq!(engine.store().tracking_total_keys(), 0);

    let _ = optin.run(&["HELLO", "3"]).await;
    assert_eq!(
        optin.run(&["CLIENT", "TRACKING", "ON", "OPTIN"]).await,
        Resp::ok()
    );
    // Without CLIENT CACHING YES, reads are not remembered.
    assert_eq!(optin.run(&["GET", "skip1"]).await, Resp::Null);
    assert_eq!(optin.run(&["GET", "skip2"]).await, Resp::Null);
    assert_eq!(engine.store().tracking_total_keys(), 0);

    let mut pushes = Vec::new();
    for i in 0..3 {
        let key = format!("opt:{i}");
        assert_eq!(
            optin
                .run_collecting_pushes(&["CLIENT", "CACHING", "YES"], &mut pushes)
                .await,
            Resp::ok()
        );
        assert_eq!(
            optin
                .run_collecting_pushes(&["GET", &key], &mut pushes)
                .await,
            Resp::Null
        );
    }
    pushes.extend(optin.drain_pushes(Duration::from_millis(100)).await);
    assert_eq!(engine.store().tracking_total_keys(), 2);
    let evicted: Vec<String> = pushes
        .iter()
        .filter_map(extract_invalidated_keys)
        .flatten()
        .collect();
    assert_eq!(evicted.len(), 1);
}

// ---------------------------------------------------------------------------
// Process-level E2E: cachyon.conf + CONFIG REWRITE round-trip
// ---------------------------------------------------------------------------

static TMP_ID: AtomicU64 = AtomicU64::new(0);

struct TempDir {
    path: PathBuf,
}

impl TempDir {
    fn new(prefix: &str) -> TempDir {
        let id = TMP_ID.fetch_add(1, Ordering::Relaxed);
        let path = std::env::temp_dir().join(format!(
            "cachyon-scan-tracking-{prefix}-{}-{id}",
            std::process::id()
        ));
        let _ = std::fs::remove_dir_all(&path);
        std::fs::create_dir_all(&path).unwrap();
        TempDir { path }
    }

    fn write(&self, name: &str, content: &str) -> PathBuf {
        let p = self.path.join(name);
        std::fs::write(&p, content).unwrap();
        p
    }
}

impl Drop for TempDir {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.path);
    }
}

struct SpawnedServer {
    child: Child,
    port: u16,
    _logs: mpsc::Receiver<String>,
}

impl SpawnedServer {
    fn start(args: &[String]) -> SpawnedServer {
        let mut child = Command::new(env!("CARGO_BIN_EXE_cachyon"))
            .args(args)
            .env("NO_COLOR", "1")
            .env("RUST_LOG", "info")
            .stdout(Stdio::piped())
            .stderr(Stdio::piped())
            .spawn()
            .expect("failed to spawn cachyon");

        let (tx, rx) = mpsc::channel();
        for stream in [
            Box::new(child.stdout.take().unwrap()) as Box<dyn Read + Send>,
            Box::new(child.stderr.take().unwrap()),
        ] {
            let tx = tx.clone();
            std::thread::spawn(move || {
                for line in BufReader::new(stream).lines().map_while(Result::ok) {
                    let _ = tx.send(line);
                }
            });
        }

        let deadline = Instant::now() + Duration::from_secs(10);
        let mut seen = Vec::new();
        let port = loop {
            let remaining = deadline.saturating_duration_since(Instant::now());
            match rx.recv_timeout(remaining) {
                Ok(line) => {
                    if line.contains("cachyon listening") {
                        if let Some(p) = line
                            .split("addr=")
                            .nth(1)
                            .and_then(|s| s.split_whitespace().next())
                            .and_then(|s| s.rsplit(':').next())
                            .and_then(|s| s.parse().ok())
                        {
                            break p;
                        }
                    }
                    seen.push(line);
                }
                Err(_) => {
                    let _ = child.kill();
                    panic!("cachyon failed to start; logs:\n{}", seen.join("\n"));
                }
            }
        };

        SpawnedServer {
            child,
            port,
            _logs: rx,
        }
    }

    fn stop(mut self) {
        let _ = self.child.kill();
        let _ = self.child.wait();
    }
}

impl Drop for SpawnedServer {
    fn drop(&mut self) {
        let _ = self.child.kill();
        let _ = self.child.wait();
    }
}

fn free_port() -> u16 {
    std::net::TcpListener::bind(("127.0.0.1", 0))
        .unwrap()
        .local_addr()
        .unwrap()
        .port()
}

fn sync_cmd(stream: &mut std::net::TcpStream, buf: &mut BytesMut, args: &[&str]) -> Resp {
    let wire = Resp::bulk_array(args.iter().map(|s| s.as_bytes().to_vec())).to_bytes();
    stream.write_all(&wire).unwrap();
    stream.flush().unwrap();
    loop {
        match parse_resp(buf) {
            Ok(Some((reply, used))) => {
                buf.advance(used);
                return reply;
            }
            Ok(None) => {
                let mut tmp = [0u8; 4096];
                let n = stream.read(&mut tmp).unwrap();
                assert!(n > 0, "server closed connection");
                buf.extend_from_slice(&tmp[..n]);
            }
            Err(err) => panic!("invalid RESP: {err}"),
        }
    }
}

#[test]
fn tracking_table_max_keys_config_file_and_rewrite_roundtrip() {
    let tmp = TempDir::new("conf");
    let port = free_port();
    let conf_path: PathBuf = tmp.write(
        "cachyon.conf",
        &format!(
            "bind 127.0.0.1\nport {port}\nshards 4\ntracking-table-max-keys 42\n"
        ),
    );

    let srv = SpawnedServer::start(&[conf_path.display().to_string()]);
    let mut stream = std::net::TcpStream::connect(("127.0.0.1", srv.port)).unwrap();
    stream
        .set_read_timeout(Some(Duration::from_secs(5)))
        .unwrap();
    let mut buf = BytesMut::new();

    assert_eq!(
        sync_cmd(&mut stream, &mut buf, &["CONFIG", "GET", "tracking-table-max-keys"]),
        Resp::Array(vec![bulk("tracking-table-max-keys"), bulk("42")])
    );
    assert_eq!(
        sync_cmd(&mut stream, &mut buf, &["CONFIG", "SET", "tracking-table-max-keys", "17"]),
        Resp::ok()
    );
    assert_eq!(
        sync_cmd(&mut stream, &mut buf, &["CONFIG", "REWRITE"]),
        Resp::ok()
    );
    drop(stream);
    srv.stop();

    let rewritten = std::fs::read_to_string(&conf_path).unwrap();
    assert!(
        rewritten.contains("tracking-table-max-keys 17"),
        "rewritten conf missing updated value:\n{rewritten}"
    );
    let parsed = cachyon::config_file::parse_file(Path::new(&conf_path)).unwrap();
    assert_eq!(parsed.tracking_table_max_keys, Some(17));

    // Restart with the rewritten config file and verify value persists.
    let port2 = free_port();
    let srv2 = SpawnedServer::start(&[
        conf_path.display().to_string(),
        "--port".into(),
        port2.to_string(),
    ]);
    let mut stream2 = std::net::TcpStream::connect(("127.0.0.1", srv2.port)).unwrap();
    stream2
        .set_read_timeout(Some(Duration::from_secs(5)))
        .unwrap();
    let mut buf2 = BytesMut::new();
    assert_eq!(
        sync_cmd(&mut stream2, &mut buf2, &["CONFIG", "GET", "tracking-table-max-keys"]),
        Resp::Array(vec![bulk("tracking-table-max-keys"), bulk("17")])
    );
    drop(stream2);
    srv2.stop();
}
