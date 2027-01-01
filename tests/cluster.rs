//! End-to-end integration tests for Redis-compatible multi-node clustering,
//! TCP cluster bus gossip, slot routing, live slot migration, replica
//! READONLY/FAILOVER, TRIMSLOTS, and `nodes.conf` persistence.

use bytes::{Buf, Bytes, BytesMut};
use cachyon::cluster::{key_hash_slot, ClusterConfig};
use cachyon::engine::Engine;
use cachyon::resp::{parse, ParseError, Resp};
use cachyon::server::{self, Options};
use cachyon::store::Store;
use std::net::SocketAddr;
use std::path::PathBuf;
use std::sync::Arc;
use std::time::{Duration, Instant};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream};
use tokio::sync::oneshot;

// ----------------------------------------------------------------- Test harness

struct ClusterNodeHandle {
    addr: SocketAddr,
    bus_port: u16,
    engine: Arc<Engine>,
    config_file: PathBuf,
    stop: Option<oneshot::Sender<()>>,
    task: Option<tokio::task::JoinHandle<()>>,
    cleanup_dir: Option<PathBuf>,
}

impl ClusterNodeHandle {
    async fn start(tag: &str, timeout_ms: u64) -> Self {
        let dir = std::env::temp_dir().join(format!(
            "cachyon-cluster-test-{tag}-{}-{}",
            std::process::id(),
            rand::random::<u32>()
        ));
        std::fs::create_dir_all(&dir).unwrap();
        let config_file = dir.join("nodes.conf");
        Self::start_with_config(config_file, Some(dir), timeout_ms, None).await
    }

    async fn start_with_config(
        config_file: PathBuf,
        cleanup_dir: Option<PathBuf>,
        timeout_ms: u64,
        requirepass: Option<String>,
    ) -> Self {
        let engine = Arc::new(Engine::new(Store::new(4)));
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let cfg = ClusterConfig {
            enabled: true,
            config_file: config_file.clone(),
            node_timeout_ms: timeout_ms,
            cluster_port: Some(0), // ephemeral bus port
            announce_ip: Some("127.0.0.1".to_string()),
            announce_port: Some(addr.port()),
            announce_bus_port: None,
            require_full_coverage: true,
        };
        let options = Options {
            cluster: Some(cfg),
            requirepass,
            ..Options::default()
        };
        let (stop_tx, stop_rx) = oneshot::channel::<()>();
        let eng = Arc::clone(&engine);
        let task = tokio::spawn(async move {
            let _ = server::serve_until(listener, eng, options, async move {
                let _ = stop_rx.await;
            })
            .await;
        });
        // Wait until cluster mode is enabled and bus port is bound.
        let deadline = Instant::now() + Duration::from_secs(5);
        while !engine.cluster().is_enabled() || engine.cluster().bus_port() == 0 {
            assert!(Instant::now() < deadline, "cluster node did not initialize");
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
        let bus_port = engine.cluster().bus_port();
        Self {
            addr,
            bus_port,
            engine,
            config_file,
            stop: Some(stop_tx),
            task: Some(task),
            cleanup_dir,
        }
    }

    async fn start_standalone(requirepass: Option<String>) -> Self {
        let engine = Arc::new(Engine::new(Store::new(4)));
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let options = Options {
            requirepass,
            ..Options::default()
        };
        let (stop_tx, stop_rx) = oneshot::channel::<()>();
        let eng = Arc::clone(&engine);
        let task = tokio::spawn(async move {
            let _ = server::serve_until(listener, eng, options, async move {
                let _ = stop_rx.await;
            })
            .await;
        });
        Self {
            addr,
            bus_port: 0,
            engine,
            config_file: PathBuf::new(),
            stop: Some(stop_tx),
            task: Some(task),
            cleanup_dir: None,
        }
    }

    async fn client(&self) -> TestClient {
        TestClient::connect(self.addr).await
    }

    async fn shutdown(mut self) {
        if let Some(tx) = self.stop.take() {
            let _ = tx.send(());
        }
        if let Some(task) = self.task.take() {
            let _ = tokio::time::timeout(Duration::from_secs(3), task).await;
        }
        if let Some(dir) = self.cleanup_dir.take() {
            let _ = std::fs::remove_dir_all(dir);
        }
    }

    async fn stop_keep_files(mut self) -> PathBuf {
        if let Some(tx) = self.stop.take() {
            let _ = tx.send(());
        }
        if let Some(task) = self.task.take() {
            let _ = tokio::time::timeout(Duration::from_secs(3), task).await;
        }
        // Prevent Drop from deleting the directory.
        self.cleanup_dir = None;
        self.config_file.clone()
    }
}

impl Drop for ClusterNodeHandle {
    fn drop(&mut self) {
        if let Some(tx) = self.stop.take() {
            let _ = tx.send(());
        }
        if let Some(dir) = self.cleanup_dir.take() {
            let _ = std::fs::remove_dir_all(dir);
        }
    }
}

struct TestClient {
    stream: TcpStream,
    buf: BytesMut,
}

impl TestClient {
    async fn connect(addr: SocketAddr) -> Self {
        let stream = TcpStream::connect(addr).await.unwrap();
        let _ = stream.set_nodelay(true);
        Self {
            stream,
            buf: BytesMut::with_capacity(4096),
        }
    }

    async fn cmd(&mut self, args: &[&str]) -> Resp {
        let mut wire = Vec::new();
        wire.extend_from_slice(format!("*{}\r\n", args.len()).as_bytes());
        for arg in args {
            wire.extend_from_slice(format!("${}\r\n", arg.len()).as_bytes());
            wire.extend_from_slice(arg.as_bytes());
            wire.extend_from_slice(b"\r\n");
        }
        self.stream.write_all(&wire).await.unwrap();
        self.read_reply().await
    }

    async fn cmd_bytes(&mut self, args: &[&[u8]]) -> Resp {
        let mut wire = Vec::new();
        wire.extend_from_slice(format!("*{}\r\n", args.len()).as_bytes());
        for arg in args {
            wire.extend_from_slice(format!("${}\r\n", arg.len()).as_bytes());
            wire.extend_from_slice(arg);
            wire.extend_from_slice(b"\r\n");
        }
        self.stream.write_all(&wire).await.unwrap();
        self.read_reply().await
    }

    async fn read_reply(&mut self) -> Resp {
        loop {
            match parse(&self.buf) {
                Ok((reply, consumed)) => {
                    self.buf.advance(consumed);
                    return reply;
                }
                Err(ParseError::Incomplete) => {
                    let n = tokio::time::timeout(
                        Duration::from_secs(5),
                        self.stream.read_buf(&mut self.buf),
                    )
                    .await
                    .expect("timed out reading reply")
                    .unwrap();
                    assert!(n > 0, "connection closed unexpectedly");
                }
                Err(e) => panic!("parse error: {e:?}"),
            }
        }
    }
}

fn bulk_str(r: &Resp) -> String {
    match r {
        Resp::Bulk(b) | Resp::Simple(b) | Resp::Verbatim(b) => {
            String::from_utf8_lossy(b).into_owned()
        }
        other => panic!("expected bulk/simple string, got {other:?}"),
    }
}

fn err_str(r: &Resp) -> String {
    match r {
        Resp::Error(b) => String::from_utf8_lossy(b).into_owned(),
        other => panic!("expected error, got {other:?}"),
    }
}

async fn wait_until<F, Fut>(timeout: Duration, desc: &str, mut cond: F)
where
    F: FnMut() -> Fut,
    Fut: std::future::Future<Output = bool>,
{
    let deadline = Instant::now() + timeout;
    while Instant::now() < deadline {
        if cond().await {
            return;
        }
        tokio::time::sleep(Duration::from_millis(30)).await;
    }
    panic!("timed out waiting for: {desc}");
}

/// Find a key name whose hash slot falls within `[start, end]`.
fn key_in_range(prefix: &str, start: u16, end: u16) -> String {
    for i in 0..100_000 {
        let candidate = format!("{prefix}:{i}");
        let slot = key_hash_slot(candidate.as_bytes());
        if slot >= start && slot <= end {
            return candidate;
        }
    }
    panic!("could not find key in range {start}..={end}");
}

// ----------------------------------------------------------------- Tests

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn standalone_cluster_disabled_and_migrate_trimslots_restore_asking() {
    let src = ClusterNodeHandle::start_standalone(None).await;
    let dst = ClusterNodeHandle::start_standalone(Some("s3cr3t".to_string())).await;
    let mut sc = src.client().await;
    let mut dc = dst.client().await;

    // Cluster commands disabled in standalone mode
    for cmd in [
        vec!["CLUSTER", "INFO"],
        vec!["CLUSTER", "NODES"],
        vec!["CLUSTER", "KEYSLOT", "foo"],
        vec!["ASKING"],
        vec!["READONLY"],
        vec!["READWRITE"],
    ] {
        let r = sc.cmd(&cmd).await;
        assert_eq!(err_str(&r), "ERR This instance has cluster support disabled");
    }

    // INFO reports cluster_enabled:0 and redis_mode:standalone
    let info = bulk_str(&sc.cmd(&["INFO", "server", "cluster"]).await);
    assert!(info.contains("redis_mode:standalone"));
    assert!(info.contains("cluster_enabled:0"));

    // RESTORE-ASKING works in standalone mode
    assert_eq!(sc.cmd(&["SET", "ra:k", "val123"]).await, Resp::ok());
    let Resp::Bulk(payload) = sc.cmd(&["DUMP", "ra:k"]).await else {
        panic!("expected DUMP bulk");
    };
    assert_eq!(
        sc.cmd_bytes(&[b"RESTORE-ASKING", b"ra:copy", b"0", payload.as_ref()])
            .await,
        Resp::ok()
    );
    assert_eq!(sc.cmd(&["GET", "ra:copy"]).await, Resp::bulk("val123"));

    // MIGRATE with COPY, AUTH, REPLACE, KEYS, and TTL preservation
    assert_eq!(
        sc.cmd(&["SET", "m:k1", "v1", "PX", "60000"]).await,
        Resp::ok()
    );
    assert_eq!(sc.cmd(&["HSET", "m:h1", "f1", "v2"]).await, Resp::Integer(1));
    let dst_port = dst.addr.port().to_string();

    // Missing key returns NOKEY
    assert_eq!(
        sc.cmd(&["MIGRATE", "127.0.0.1", &dst_port, "no_such", "0", "2000"])
            .await,
        Resp::simple("NOKEY")
    );
    // Without AUTH fails against password-protected target
    let auth_err = err_str(
        &sc.cmd(&["MIGRATE", "127.0.0.1", &dst_port, "m:k1", "0", "2000"])
            .await,
    );
    assert!(auth_err.contains("NOAUTH"), "got {auth_err}");
    assert_eq!(sc.cmd(&["GET", "m:k1"]).await, Resp::bulk("v1")); // untouched on error

    // COPY preserves source key
    assert_eq!(
        sc.cmd(&[
            "MIGRATE",
            "127.0.0.1",
            &dst_port,
            "m:k1",
            "0",
            "2000",
            "COPY",
            "AUTH",
            "s3cr3t"
        ])
        .await,
        Resp::ok()
    );
    assert_eq!(sc.cmd(&["GET", "m:k1"]).await, Resp::bulk("v1"));
    assert_eq!(dc.cmd(&["AUTH", "s3cr3t"]).await, Resp::ok());
    assert_eq!(dc.cmd(&["GET", "m:k1"]).await, Resp::bulk("v1"));
    let Resp::Integer(pttl) = dc.cmd(&["PTTL", "m:k1"]).await else {
        panic!("expected PTTL integer");
    };
    assert!(pttl > 1000 && pttl <= 60_000, "unexpected pttl {pttl}");

    // Without REPLACE fails with BUSYKEY
    let busy = err_str(
        &sc.cmd(&[
            "MIGRATE",
            "127.0.0.1",
            &dst_port,
            "m:k1",
            "0",
            "2000",
            "AUTH",
            "s3cr3t",
        ])
        .await,
    );
    assert!(busy.contains("BUSYKEY"), "got {busy}");

    // Multi-key MIGRATE with REPLACE deletes source keys
    assert_eq!(
        sc.cmd(&[
            "MIGRATE",
            "127.0.0.1",
            &dst_port,
            "",
            "0",
            "2000",
            "REPLACE",
            "AUTH",
            "s3cr3t",
            "KEYS",
            "m:k1",
            "m:h1"
        ])
        .await,
        Resp::ok()
    );
    assert_eq!(sc.cmd(&["GET", "m:k1"]).await, Resp::Null);
    assert_eq!(sc.cmd(&["HGET", "m:h1", "f1"]).await, Resp::Null);
    assert_eq!(dc.cmd(&["GET", "m:k1"]).await, Resp::bulk("v1"));
    assert_eq!(dc.cmd(&["HGET", "m:h1", "f1"]).await, Resp::bulk("v2"));

    // MIGRATE with failing SELECT (out-of-range DB) must NOT restore into DB 0 or delete source key
    assert_eq!(sc.cmd(&["SET", "m:keep", "safe"]).await, Resp::ok());
    let sel_err = err_str(
        &sc.cmd(&[
            "MIGRATE",
            "127.0.0.1",
            &dst_port,
            "m:keep",
            "99",
            "2000",
            "AUTH",
            "s3cr3t",
        ])
        .await,
    );
    assert!(sel_err.contains("Target instance replied with error"), "got {sel_err}");
    assert_eq!(sc.cmd(&["GET", "m:keep"]).await, Resp::bulk("safe"));
    assert_eq!(dc.cmd(&["GET", "m:keep"]).await, Resp::Null);

    // TRIMSLOTS in standalone mode returns cluster-disabled error (matching Redis 8.12.2)
    assert_eq!(
        err_str(&sc.cmd(&["TRIMSLOTS", "RANGES", "1", "0", "5000"]).await),
        "ERR This instance has cluster support disabled"
    );

    src.shutdown().await;
    dst.shutdown().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn three_primary_one_replica_mesh_routing_migration_and_failover() {
    let n1 = ClusterNodeHandle::start("mesh1", 2000).await;
    let n2 = ClusterNodeHandle::start("mesh2", 2000).await;
    let n3 = ClusterNodeHandle::start("mesh3", 2000).await;
    let rep = ClusterNodeHandle::start("meshrep", 2000).await;

    let mut c1 = n1.client().await;
    let mut c2 = n2.client().await;
    let mut c3 = n3.client().await;
    let mut cr = rep.client().await;

    // Verify cluster INFO, HELLO, CONFIG GET/SET, SELECT rejection
    let info1 = bulk_str(&c1.cmd(&["INFO", "server", "cluster"]).await);
    assert!(info1.contains("redis_mode:cluster"));
    assert!(info1.contains("cluster_enabled:1"));

    let hello = c1.cmd(&["HELLO", "2"]).await;
    let hello_dbg = format!("{hello:?}");
    assert!(hello_dbg.contains("cluster"), "HELLO should report cluster mode: {hello_dbg}");

    assert_eq!(c1.cmd(&["SELECT", "0"]).await, Resp::ok());
    assert_eq!(
        err_str(&c1.cmd(&["SELECT", "1"]).await),
        "ERR SELECT is not allowed in cluster mode"
    );

    assert_eq!(
        c1.cmd(&["CONFIG", "GET", "cluster-enabled"]).await,
        Resp::Array(vec![Resp::bulk("cluster-enabled"), Resp::bulk("yes")])
    );
    assert_eq!(
        c1.cmd(&["CONFIG", "SET", "cluster-node-timeout", "2500"])
            .await,
        Resp::ok()
    );
    assert_eq!(
        c1.cmd(&["CONFIG", "GET", "cluster-node-timeout"]).await,
        Resp::Array(vec![
            Resp::bulk("cluster-node-timeout"),
            Resp::bulk("2500")
        ])
    );

    // Incomplete cluster returns CLUSTERDOWN when full coverage is required
    assert_eq!(
        err_str(&c1.cmd(&["GET", "anykey"]).await),
        "CLUSTERDOWN The cluster is down"
    );

    // Set initial epochs before MEET
    assert_eq!(
        c1.cmd(&["CLUSTER", "SET-CONFIG-EPOCH", "1"]).await,
        Resp::ok()
    );
    assert_eq!(
        c2.cmd(&["CLUSTER", "SET-CONFIG-EPOCH", "2"]).await,
        Resp::ok()
    );
    assert_eq!(
        c3.cmd(&["CLUSTER", "SET-CONFIG-EPOCH", "3"]).await,
        Resp::ok()
    );

    // Assign all 16,384 slots across the 3 primaries
    assert_eq!(
        c1.cmd(&["CLUSTER", "ADDSLOTSRANGE", "0", "5460"]).await,
        Resp::ok()
    );
    assert_eq!(
        c2.cmd(&["CLUSTER", "ADDSLOTSRANGE", "5461", "10922"]).await,
        Resp::ok()
    );
    assert_eq!(
        c3.cmd(&["CLUSTER", "ADDSLOTSRANGE", "10923", "16383"]).await,
        Resp::ok()
    );

    // Chain MEET: n1 -> n2, n2 -> n3, rep -> n1; gossip must converge all 4!
    assert_eq!(
        c1.cmd(&[
            "CLUSTER",
            "MEET",
            "127.0.0.1",
            &n2.addr.port().to_string(),
            &n2.bus_port.to_string(),
        ])
        .await,
        Resp::ok()
    );
    assert_eq!(
        c2.cmd(&[
            "CLUSTER",
            "MEET",
            "127.0.0.1",
            &n3.addr.port().to_string(),
            &n3.bus_port.to_string(),
        ])
        .await,
        Resp::ok()
    );
    assert_eq!(
        cr.cmd(&[
            "CLUSTER",
            "MEET",
            "127.0.0.1",
            &n1.addr.port().to_string(),
            &n1.bus_port.to_string(),
        ])
        .await,
        Resp::ok()
    );

    // Wait for full mesh convergence and cluster_state:ok on all 4 nodes
    wait_until(Duration::from_secs(6), "all 4 nodes converge to cluster_state:ok", || async {
        for node in [&n1, &n2, &n3, &rep] {
            let st = node.engine.cluster().state_read();
            let known = st.nodes.values().filter(|n| !n.handshake).count();
            let (assigned, ok, _, fail, state_ok) = st.slot_health(true);
            if known < 4 || assigned != 16384 || ok != 16384 || fail != 0 || !state_ok {
                return false;
            }
        }
        true
    })
    .await;

    let id1 = bulk_str(&c1.cmd(&["CLUSTER", "MYID"]).await);
    let id2 = bulk_str(&c2.cmd(&["CLUSTER", "MYID"]).await);
    let id3 = bulk_str(&c3.cmd(&["CLUSTER", "MYID"]).await);
    let idr = bulk_str(&cr.cmd(&["CLUSTER", "MYID"]).await);
    assert_eq!(id1.len(), 40);
    assert_ne!(id1, id2);
    assert_ne!(id2, id3);

    // Attach replica to n1
    assert_eq!(cr.cmd(&["CLUSTER", "REPLICATE", &id1]).await, Resp::ok());
    // Wait for n1 to learn replica & replication link to come online
    wait_until(Duration::from_secs(5), "replica visible in CLUSTER REPLICAS", || async {
        let st = n1.engine.cluster().state_read();
        st.nodes
            .get(&idr)
            .is_some_and(|n| n.master_id() == Some(id1.as_str()))
    })
    .await;

    // Verify CLUSTER INFO / NODES / SLOTS / SHARDS / REPLICAS / SLAVES / LINKS / HELP
    let ci = bulk_str(&c1.cmd(&["CLUSTER", "INFO"]).await);
    assert!(ci.contains("cluster_state:ok"), "{ci}");
    assert!(ci.contains("cluster_slots_assigned:16384"), "{ci}");
    assert!(ci.contains("cluster_known_nodes:4"), "{ci}");
    assert!(ci.contains("cluster_size:3"), "{ci}");

    let nodes_txt = bulk_str(&c1.cmd(&["CLUSTER", "NODES"]).await);
    assert!(nodes_txt.contains("myself,master"), "{nodes_txt}");
    assert!(nodes_txt.contains(&id2), "{nodes_txt}");
    assert!(nodes_txt.contains(&id3), "{nodes_txt}");
    assert!(nodes_txt.contains(&idr), "{nodes_txt}");

    let Resp::Array(slots_arr) = c1.cmd(&["CLUSTER", "SLOTS"]).await else {
        panic!("expected CLUSTER SLOTS array");
    };
    assert_eq!(slots_arr.len(), 3);

    let Resp::Array(shards_arr) = c1.cmd(&["CLUSTER", "SHARDS"]).await else {
        panic!("expected CLUSTER SHARDS array");
    };
    assert_eq!(shards_arr.len(), 3);

    let Resp::Array(reps) = c1.cmd(&["CLUSTER", "REPLICAS", &id1]).await else {
        panic!("expected CLUSTER REPLICAS array");
    };
    assert_eq!(reps.len(), 1);
    let Resp::Array(slaves) = c1.cmd(&["CLUSTER", "SLAVES", &id1]).await else {
        panic!("expected CLUSTER SLAVES array");
    };
    assert_eq!(slaves.len(), 1);

    let Resp::Array(help) = c1.cmd(&["CLUSTER", "HELP"]).await else {
        panic!("expected CLUSTER HELP array");
    };
    assert!(!help.is_empty());

    // Routing: write to n1's slot, read on n2 -> MOVED to n1
    let k1 = key_in_range("slot1", 0, 5460);
    let s1 = key_hash_slot(k1.as_bytes());
    let k2 = key_in_range("slot2", 5461, 10922);
    let s2 = key_hash_slot(k2.as_bytes());

    assert_eq!(c1.cmd(&["SET", &k1, "hello1"]).await, Resp::ok());
    assert_eq!(c1.cmd(&["GET", &k1]).await, Resp::bulk("hello1"));
    assert_eq!(
        err_str(&c2.cmd(&["GET", &k1]).await),
        format!("MOVED {s1} 127.0.0.1:{}", n1.addr.port())
    );
    assert_eq!(
        err_str(&c1.cmd(&["SET", &k2, "hello2"]).await),
        format!("MOVED {s2} 127.0.0.1:{}", n2.addr.port())
    );

    // CROSSSLOT on multi-key command, MULTI/EXEC, and EVAL
    assert_eq!(
        err_str(&c1.cmd(&["MGET", &k1, &k2]).await),
        "CROSSSLOT Keys in request don't hash to the same slot"
    );

    // Same-slot MULTI/EXEC works, cross-slot MULTI/EXEC fails
    let tag_a = format!("{{{k1}}}:a");
    let tag_b = format!("{{{k1}}}:b");
    assert_eq!(c1.cmd(&["MULTI"]).await, Resp::ok());
    assert_eq!(c1.cmd(&["SET", &tag_a, "1"]).await, Resp::simple("QUEUED"));
    assert_eq!(c1.cmd(&["SET", &tag_b, "2"]).await, Resp::simple("QUEUED"));
    assert_eq!(
        c1.cmd(&["EXEC"]).await,
        Resp::Array(vec![Resp::ok(), Resp::ok()])
    );
    assert_eq!(
        c1.cmd(&["MGET", &tag_a, &tag_b]).await,
        Resp::Array(vec![Resp::bulk("1"), Resp::bulk("2")])
    );

    // Cross-slot in MULTI
    assert_eq!(c1.cmd(&["MULTI"]).await, Resp::ok());
    assert_eq!(c1.cmd(&["SET", &tag_a, "3"]).await, Resp::simple("QUEUED"));
    let other_slot_key = key_in_range("other", 0, 5460);
    // Find a key in a DIFFERENT slot also owned by n1
    let mut k1_diff = other_slot_key;
    for i in 0..10_000 {
        let cand = format!("diffslot:{i}");
        let sc = key_hash_slot(cand.as_bytes());
        if sc <= 5460 && sc != s1 {
            k1_diff = cand;
            break;
        }
    }
    assert_eq!(
        err_str(&c1.cmd(&["SET", &k1_diff, "4"]).await),
        "CROSSSLOT Keys in request don't hash to the same slot"
    );
    assert_eq!(c1.cmd(&["DISCARD"]).await, Resp::ok());

    // WATCH + MULTI across slots fails with CROSSSLOT
    assert_eq!(c1.cmd(&["WATCH", &tag_a]).await, Resp::ok());
    assert_eq!(c1.cmd(&["MULTI"]).await, Resp::ok());
    assert_eq!(
        err_str(&c1.cmd(&["SET", &k1_diff, "cross"]).await),
        "CROSSSLOT Keys in request don't hash to the same slot"
    );
    assert_eq!(c1.cmd(&["DISCARD"]).await, Resp::ok());
    // Second WATCH on different slot also fails with CROSSSLOT
    assert_eq!(c1.cmd(&["WATCH", &tag_a]).await, Resp::ok());
    assert_eq!(
        err_str(&c1.cmd(&["WATCH", &k1_diff]).await),
        "CROSSSLOT Keys in request don't hash to the same slot"
    );
    assert_eq!(c1.cmd(&["UNWATCH"]).await, Resp::ok());

    // Lua EVAL same-slot works, cross-slot fails, SELECT 1 fails
    assert_eq!(
        c1.cmd(&[
            "EVAL",
            "return redis.call('MGET', KEYS[1], KEYS[2])",
            "2",
            &tag_a,
            &tag_b,
        ])
        .await,
        Resp::Array(vec![Resp::bulk("1"), Resp::bulk("2")])
    );
    assert_eq!(
        err_str(
            &c1.cmd(&["EVAL", "return 1", "2", &tag_a, &k1_diff])
                .await
        ),
        "CROSSSLOT Keys in request don't hash to the same slot"
    );
    let eval_sel = err_str(
        &c1.cmd(&["EVAL", "return redis.call('SELECT', 1)", "1", &tag_a])
            .await,
    );
    assert!(
        eval_sel.starts_with("ERR SELECT is not allowed in cluster mode"),
        "got {eval_sel}"
    );

    // Replica READONLY / READWRITE
    wait_until(Duration::from_secs(5), "key replicated to replica", || async {
        rep.engine.store().contains_key(k1.as_bytes(), u64::MAX / 2)
            || rep
                .engine
                .execute(&[Bytes::from_static(b"GET"), Bytes::from(k1.clone())])
                == Resp::bulk("hello1")
    })
    .await;

    // Without READONLY -> MOVED to n1
    assert_eq!(
        err_str(&cr.cmd(&["GET", &k1]).await),
        format!("MOVED {s1} 127.0.0.1:{}", n1.addr.port())
    );
    // Load a read-only Lua function on primary (n1); it replicates to replica (rep).
    assert_eq!(
        c1.cmd(&[
            "FUNCTION",
            "LOAD",
            "REPLACE",
            "#!lua name=ro_lib\nredis.register_function{function_name='ro_get', callback=function(keys) return redis.call('GET', keys[1]) end, flags={'no-writes'}}",
        ])
        .await,
        Resp::bulk("ro_lib")
    );
    // With READONLY -> GET, EVAL_RO, and replicated FCALL_RO work on replica; SET still MOVED
    assert_eq!(cr.cmd(&["READONLY"]).await, Resp::ok());
    assert_eq!(cr.cmd(&["GET", &k1]).await, Resp::bulk("hello1"));
    assert_eq!(
        cr.cmd(&["EVAL_RO", "return redis.call('GET', KEYS[1])", "1", &k1])
            .await,
        Resp::bulk("hello1")
    );
    wait_until(Duration::from_secs(5), "function replicated to replica", || async {
        rep.engine.execute(&[
            Bytes::from_static(b"FUNCTION"),
            Bytes::from_static(b"LIST"),
        ]) != Resp::Array(Vec::new())
    })
    .await;
    assert_eq!(
        cr.cmd(&["FCALL_RO", "ro_get", "1", &k1]).await,
        Resp::bulk("hello1")
    );
    assert_eq!(
        err_str(&cr.cmd(&["SET", &k1, "nope"]).await),
        format!("MOVED {s1} 127.0.0.1:{}", n1.addr.port())
    );
    // READWRITE restores MOVED for reads
    assert_eq!(cr.cmd(&["READWRITE"]).await, Resp::ok());
    assert_eq!(
        err_str(&cr.cmd(&["GET", &k1]).await),
        format!("MOVED {s1} 127.0.0.1:{}", n1.addr.port())
    );

    // ---------------- Live Online Slot Migration (n1 -> n2) ----------------
    let mig_tag = key_in_range("mig", 0, 5460);
    let mig_slot = key_hash_slot(mig_tag.as_bytes());
    let mig_slot_str = mig_slot.to_string();
    let mk1 = format!("{{{mig_tag}}}:1");
    let mk2 = format!("{{{mig_tag}}}:2");
    let mk_missing = format!("{{{mig_tag}}}:missing");

    assert_eq!(c1.cmd(&["SET", &mk1, "mv1"]).await, Resp::ok());
    assert_eq!(c1.cmd(&["SET", &mk2, "mv2"]).await, Resp::ok());
    assert_eq!(
        c1.cmd(&["CLUSTER", "COUNTKEYSINSLOT", &mig_slot_str]).await,
        Resp::Integer(2)
    );
    let Resp::Array(slot_keys) = c1
        .cmd(&["CLUSTER", "GETKEYSINSLOT", &mig_slot_str, "10"])
        .await
    else {
        panic!("expected GETKEYSINSLOT array");
    };
    assert_eq!(slot_keys.len(), 2);

    // CLUSTER SLOT-STATS
    let Resp::Array(slot_stats) = c1
        .cmd(&["CLUSTER", "SLOT-STATS", "SLOTSRANGE", &mig_slot_str, &mig_slot_str])
        .await
    else {
        panic!("expected SLOT-STATS array");
    };
    assert_eq!(slot_stats.len(), 1);

    // Put slot in IMPORTING on n2 and MIGRATING on n1
    assert_eq!(
        c2.cmd(&["CLUSTER", "SETSLOT", &mig_slot_str, "IMPORTING", &id1])
            .await,
        Resp::ok()
    );
    assert_eq!(
        c1.cmd(&["CLUSTER", "SETSLOT", &mig_slot_str, "MIGRATING", &id2])
            .await,
        Resp::ok()
    );

    // Existing key on n1 still works
    assert_eq!(c1.cmd(&["GET", &mk1]).await, Resp::bulk("mv1"));
    // Missing key on n1 returns ASK to n2
    assert_eq!(
        err_str(&c1.cmd(&["GET", &mk_missing]).await),
        format!("ASK {mig_slot} 127.0.0.1:{}", n2.addr.port())
    );
    // Partial multi-key on migrating slot returns TRYAGAIN
    assert_eq!(
        err_str(&c1.cmd(&["MGET", &mk1, &mk_missing]).await),
        "TRYAGAIN Multiple keys request during rehashing of slot"
    );

    // On n2 (IMPORTING): without ASKING -> MOVED; with one-shot ASKING -> allowed!
    assert_eq!(
        err_str(&c2.cmd(&["SET", &mk_missing, "on_n2"]).await),
        format!("MOVED {mig_slot} 127.0.0.1:{}", n1.addr.port())
    );
    assert_eq!(c2.cmd(&["ASKING"]).await, Resp::ok());
    assert_eq!(c2.cmd(&["SET", &mk_missing, "on_n2"]).await, Resp::ok());
    // ASKING + EVAL on importing slot works too!
    assert_eq!(c2.cmd(&["ASKING"]).await, Resp::ok());
    assert_eq!(
        c2.cmd(&["EVAL", "return redis.call('GET', KEYS[1])", "1", &mk_missing])
            .await,
        Resp::bulk("on_n2")
    );
    // ASKING is one-shot: next command without ASKING gets MOVED again!
    assert_eq!(
        err_str(&c2.cmd(&["GET", &mk_missing]).await),
        format!("MOVED {mig_slot} 127.0.0.1:{}", n1.addr.port())
    );

    // WATCH key on source before slot moves -> EXEC after slot moves returns MOVED
    assert_eq!(c1.cmd(&["WATCH", &mk1]).await, Resp::ok());
    assert_eq!(c1.cmd(&["MULTI"]).await, Resp::ok());
    assert_eq!(c1.cmd(&["GET", &mk1]).await, Resp::simple("QUEUED"));

    // Migrate remaining keys from n1 to n2 via MIGRATE ... KEYS (from separate client)
    let mut c1_admin = n1.client().await;
    let n2_port = n2.addr.port().to_string();
    assert_eq!(
        c1_admin
            .cmd(&[
                "MIGRATE",
                "127.0.0.1",
                &n2_port,
                "",
                "0",
                "5000",
                "KEYS",
                &mk1,
                &mk2,
            ])
            .await,
        Resp::ok()
    );
    assert_eq!(
        c1_admin
            .cmd(&["CLUSTER", "COUNTKEYSINSLOT", &mig_slot_str])
            .await,
        Resp::Integer(0)
    );

    // Finalize slot ownership on n2 (bumps epoch + broadcasts) and inside MULTI/EXEC on n1
    assert_eq!(
        c2.cmd(&["CLUSTER", "SETSLOT", &mig_slot_str, "NODE", &id2])
            .await,
        Resp::ok()
    );
    assert_eq!(c1_admin.cmd(&["MULTI"]).await, Resp::ok());
    assert_eq!(
        c1_admin
            .cmd(&["CLUSTER", "SETSLOT", &mig_slot_str, "NODE", &id2])
            .await,
        Resp::simple("QUEUED")
    );
    assert_eq!(
        c1_admin.cmd(&["EXEC"]).await,
        Resp::Array(vec![Resp::ok()])
    );

    // Watched EXEC on c1 now redirects MOVED because mig_slot moved to n2
    assert_eq!(
        err_str(&c1.cmd(&["EXEC"]).await),
        format!("MOVED {mig_slot} 127.0.0.1:{}", n2.addr.port())
    );

    // Wait for n3 to learn the updated owner of mig_slot via gossip
    wait_until(Duration::from_secs(5), "n3 learns migrated slot owner", || async {
        n3.engine.cluster().state_read().slot_owners[usize::from(mig_slot)].as_deref()
            == Some(id2.as_str())
    })
    .await;

    // n2 now serves all migrated keys directly without ASKING, and n1 redirects MOVED
    assert_eq!(c2.cmd(&["GET", &mk1]).await, Resp::bulk("mv1"));
    assert_eq!(c2.cmd(&["GET", &mk2]).await, Resp::bulk("mv2"));
    assert_eq!(c2.cmd(&["GET", &mk_missing]).await, Resp::bulk("on_n2"));
    assert_eq!(
        err_str(&c1.cmd(&["GET", &mk1]).await),
        format!("MOVED {mig_slot} 127.0.0.1:{}", n2.addr.port())
    );

    // ---------------- CLUSTER FAILOVER ----------------
    assert_eq!(cr.cmd(&["CLUSTER", "FAILOVER"]).await, Resp::ok());

    // Wait for n2 and n3 to recognize rep as the new owner of s1
    wait_until(Duration::from_secs(5), "peers recognize promoted replica", || async {
        let s2_ok = n2.engine.cluster().state_read().slot_owners[usize::from(s1)].as_deref()
            == Some(idr.as_str());
        let s3_ok = n3.engine.cluster().state_read().slot_owners[usize::from(s1)].as_deref()
            == Some(idr.as_str());
        s2_ok && s3_ok
    })
    .await;

    // Promoted replica now accepts writes directly for s1!
    assert_eq!(cr.cmd(&["SET", &k1, "after_failover"]).await, Resp::ok());
    assert_eq!(cr.cmd(&["GET", &k1]).await, Resp::bulk("after_failover"));
    assert_eq!(
        err_str(&c2.cmd(&["GET", &k1]).await),
        format!("MOVED {s1} 127.0.0.1:{}", rep.addr.port())
    );

    n1.shutdown().await;
    n2.shutdown().await;
    n3.shutdown().await;
    rep.shutdown().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn nodes_conf_persists_across_restart_and_admin_commands() {
    let dir = std::env::temp_dir().join(format!(
        "cachyon-cluster-persist-{}-{}",
        std::process::id(),
        rand::random::<u32>()
    ));
    std::fs::create_dir_all(&dir).unwrap();
    let conf_path = dir.join("nodes.conf");

    let node = ClusterNodeHandle::start_with_config(conf_path.clone(), Some(dir.clone()), 5000, None).await;
    let mut c = node.client().await;
    let original_id = bulk_str(&c.cmd(&["CLUSTER", "MYID"]).await);

    assert_eq!(
        c.cmd(&["CLUSTER", "ADDSLOTSRANGE", "0", "16383"]).await,
        Resp::ok()
    );
    let bumped = bulk_str(&c.cmd(&["CLUSTER", "BUMPEPOCH"]).await);
    assert!(bumped.starts_with("BUMPED "), "{bumped}");
    assert_eq!(c.cmd(&["CLUSTER", "SAVECONFIG"]).await, Resp::ok());
    assert!(conf_path.exists());

    // Verify cluster commands work inside MULTI/EXEC when cluster-enabled yes
    assert_eq!(c.cmd(&["SET", "k:tx", "v"]).await, Resp::ok());
    let tx_slot = key_hash_slot(b"k:tx").to_string();
    assert_eq!(c.cmd(&["MULTI"]).await, Resp::ok());
    assert_eq!(
        c.cmd(&["CLUSTER", "COUNTKEYSINSLOT", &tx_slot]).await,
        Resp::simple("QUEUED")
    );
    assert_eq!(
        c.cmd(&["CLUSTER", "GETKEYSINSLOT", &tx_slot, "5"]).await,
        Resp::simple("QUEUED")
    );
    assert_eq!(
        c.cmd(&["EXEC"]).await,
        Resp::Array(vec![
            Resp::Integer(1),
            Resp::Array(vec![Resp::bulk("k:tx")]),
        ])
    );

    // Stop node keeping nodes.conf, then restart with same config file
    let _ = node.stop_keep_files().await;

    let restarted =
        ClusterNodeHandle::start_with_config(conf_path.clone(), Some(dir), 5000, None).await;
    let mut c2 = restarted.client().await;
    assert_eq!(bulk_str(&c2.cmd(&["CLUSTER", "MYID"]).await), original_id);
    let ci = bulk_str(&c2.cmd(&["CLUSTER", "INFO"]).await);
    assert!(ci.contains("cluster_state:ok"), "{ci}");
    assert!(ci.contains("cluster_slots_assigned:16384"), "{ci}");
    assert!(ci.contains("cluster_my_epoch:1"), "{ci}");

    // Test DELSLOTS / DELSLOTSRANGE / FLUSHSLOTS / RESET
    assert_eq!(c2.cmd(&["CLUSTER", "DELSLOTS", "0"]).await, Resp::ok());
    assert_eq!(
        c2.cmd(&["CLUSTER", "DELSLOTSRANGE", "1", "10"]).await,
        Resp::ok()
    );
    assert_eq!(c2.cmd(&["CLUSTER", "FLUSHSLOTS"]).await, Resp::ok());
    let ci2 = bulk_str(&c2.cmd(&["CLUSTER", "INFO"]).await);
    assert!(ci2.contains("cluster_slots_assigned:0"), "{ci2}");
    assert!(ci2.contains("cluster_state:fail"), "{ci2}");

    // CLUSTER RESET HARD changes node ID
    assert_eq!(c2.cmd(&["CLUSTER", "RESET", "HARD"]).await, Resp::ok());
    let new_id = bulk_str(&c2.cmd(&["CLUSTER", "MYID"]).await);
    assert_ne!(new_id, original_id);

    // Partial coverage mode: CONFIG SET cluster-require-full-coverage no
    assert_eq!(
        c2.cmd(&["CLUSTER", "ADDSLOTS", "0", "1", "2"]).await,
        Resp::ok()
    );
    assert_eq!(
        err_str(&c2.cmd(&["GET", "anykey"]).await),
        "CLUSTERDOWN The cluster is down"
    );
    assert_eq!(
        c2.cmd(&["CONFIG", "SET", "cluster-require-full-coverage", "no"])
            .await,
        Resp::ok()
    );
    let k0 = key_in_range("cov", 0, 2);
    let k_unowned = key_in_range("unowned", 100, 200);
    assert_eq!(c2.cmd(&["SET", &k0, "ok"]).await, Resp::ok());
    assert_eq!(c2.cmd(&["GET", &k0]).await, Resp::bulk("ok"));
    assert_eq!(
        err_str(&c2.cmd(&["GET", &k_unowned]).await),
        "CLUSTERDOWN Hash slot not served"
    );

    // TRIMSLOTS in cluster mode
    assert_eq!(
        c2.cmd(&["TRIMSLOTS", "RANGES", "1", "0", "2"]).await,
        Resp::ok()
    );
    assert_eq!(c2.cmd(&["GET", &k0]).await, Resp::Null);

    // CLUSTER MIGRATION IMPORT / STATUS / CANCEL and SYNCSLOTS
    let task_id = bulk_str(
        &c2.cmd(&["CLUSTER", "MIGRATION", "IMPORT", "100", "200"])
            .await,
    );
    assert_eq!(task_id.len(), 40);
    let Resp::Array(status) = c2.cmd(&["CLUSTER", "MIGRATION", "STATUS", "ALL"]).await else {
        panic!("expected MIGRATION STATUS array");
    };
    assert_eq!(status.len(), 1);
    assert_eq!(
        c2.cmd(&["CLUSTER", "MIGRATION", "CANCEL", "ID", &task_id])
            .await,
        Resp::ok()
    );
    assert_eq!(
        c2.cmd(&["CLUSTER", "SYNCSLOTS", "SYNC"]).await,
        Resp::ok()
    );

    restarted.shutdown().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn cluster_forget_and_links_and_failure_reports() {
    let n1 = ClusterNodeHandle::start("fgt1", 1000).await;
    let n2 = ClusterNodeHandle::start("fgt2", 1000).await;
    let mut c1 = n1.client().await;
    let mut c2 = n2.client().await;

    let id2 = bulk_str(&c2.cmd(&["CLUSTER", "MYID"]).await);
    assert_eq!(
        c1.cmd(&[
            "CLUSTER",
            "MEET",
            "127.0.0.1",
            &n2.addr.port().to_string(),
            &n2.bus_port.to_string(),
        ])
        .await,
        Resp::ok()
    );

    wait_until(Duration::from_secs(5), "n1 knows n2", || async {
        n1.engine.cluster().state_read().nodes.contains_key(&id2)
    })
    .await;

    assert_eq!(
        c1.cmd(&["CLUSTER", "COUNT-FAILURE-REPORTS", &id2]).await,
        Resp::Integer(0)
    );
    let Resp::Array(links) = c1.cmd(&["CLUSTER", "LINKS"]).await else {
        panic!("expected CLUSTER LINKS array");
    };
    assert!(!links.is_empty(), "expected at least one bus link");
    let info_clients = bulk_str(&c1.cmd(&["INFO", "clients"]).await);
    assert!(
        info_clients.contains(&format!("cluster_connections:{}", links.len())),
        "INFO clients cluster_connections should match CLUSTER LINKS ({}): {info_clients}",
        links.len()
    );

    // Forget n2 and verify it is removed and cluster_connections drops to 0
    assert_eq!(c1.cmd(&["CLUSTER", "FORGET", &id2]).await, Resp::ok());
    assert!(!n1.engine.cluster().state_read().nodes.contains_key(&id2));
    let info_after = bulk_str(&c1.cmd(&["INFO", "clients"]).await);
    assert!(
        info_after.contains("cluster_connections:0"),
        "expected cluster_connections:0 after FORGET: {info_after}"
    );

    n1.shutdown().await;
    n2.shutdown().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn failure_detection_pfail_fail_and_takeover() {
    let n1 = ClusterNodeHandle::start("fail1", 300).await;
    let n2 = ClusterNodeHandle::start("fail2", 300).await;
    let n3 = ClusterNodeHandle::start("fail3", 300).await;
    let rep = ClusterNodeHandle::start("failrep", 300).await;

    let mut c1 = n1.client().await;
    let mut c2 = n2.client().await;
    let mut c3 = n3.client().await;
    let mut cr = rep.client().await;

    assert_eq!(
        c1.cmd(&["CLUSTER", "ADDSLOTSRANGE", "0", "5460"]).await,
        Resp::ok()
    );
    assert_eq!(
        c2.cmd(&["CLUSTER", "ADDSLOTSRANGE", "5461", "10922"]).await,
        Resp::ok()
    );
    assert_eq!(
        c3.cmd(&["CLUSTER", "ADDSLOTSRANGE", "10923", "16383"]).await,
        Resp::ok()
    );

    assert_eq!(
        c1.cmd(&[
            "CLUSTER",
            "MEET",
            "127.0.0.1",
            &n2.addr.port().to_string(),
            &n2.bus_port.to_string(),
        ])
        .await,
        Resp::ok()
    );
    assert_eq!(
        c2.cmd(&[
            "CLUSTER",
            "MEET",
            "127.0.0.1",
            &n3.addr.port().to_string(),
            &n3.bus_port.to_string(),
        ])
        .await,
        Resp::ok()
    );
    assert_eq!(
        cr.cmd(&[
            "CLUSTER",
            "MEET",
            "127.0.0.1",
            &n1.addr.port().to_string(),
            &n1.bus_port.to_string(),
        ])
        .await,
        Resp::ok()
    );

    wait_until(Duration::from_secs(5), "4-node convergence", || async {
        for node in [&n1, &n2, &n3, &rep] {
            let st = node.engine.cluster().state_read();
            if st.nodes.values().filter(|n| !n.handshake).count() < 4 || !st.slot_health(true).4 {
                return false;
            }
        }
        true
    })
    .await;

    let id1 = bulk_str(&c1.cmd(&["CLUSTER", "MYID"]).await);
    assert_eq!(cr.cmd(&["CLUSTER", "REPLICATE", &id1]).await, Resp::ok());
    wait_until(Duration::from_secs(3), "replica role propagates", || async {
        n2.engine
            .cluster()
            .state_read()
            .nodes
            .values()
            .any(|n| n.master_id() == Some(id1.as_str()))
    })
    .await;

    // Shut down n1 -> remaining peers should detect PFAIL / FAIL on id1
    n1.shutdown().await;
    wait_until(Duration::from_secs(5), "peers mark n1 FAIL", || async {
        let st = n2.engine.cluster().state_read();
        st.nodes.get(&id1).is_some_and(|n| n.fail)
    })
    .await;

    // Normal failover fails because master is down; TAKEOVER promotes replica!
    let err = err_str(&cr.cmd(&["CLUSTER", "FAILOVER"]).await);
    assert!(err.contains("FORCE"), "expected FORCE hint, got {err}");
    assert_eq!(
        cr.cmd(&["CLUSTER", "FAILOVER", "TAKEOVER"]).await,
        Resp::ok()
    );

    // Wait for cluster to recover to cluster_state:ok with rep owning 0..5460
    wait_until(Duration::from_secs(5), "cluster recovers after takeover", || async {
        let st = n2.engine.cluster().state_read();
        st.slot_health(true).4
    })
    .await;

    n2.shutdown().await;
    n3.shutdown().await;
    rep.shutdown().await;
}
