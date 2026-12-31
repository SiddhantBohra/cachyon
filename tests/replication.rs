//! End-to-end integration tests for Primary -> Replica replication.

use bytes::{Buf, BytesMut};
use cachyon::engine::Engine;
use cachyon::journal::Journal;
use cachyon::persist::FsyncPolicy;
use cachyon::resp::{parse, ParseError, Resp};
use cachyon::server::{self, Listeners, Options};
use cachyon::store::Store;
use cachyon::tls::{self, ClientAuth};
use rcgen::{
    BasicConstraints, CertificateParams, DistinguishedName, DnType, ExtendedKeyUsagePurpose, IsCa,
    Issuer, KeyPair, KeyUsagePurpose, SanType,
};
use std::io::{BufRead, BufReader, Read};
use std::net::{IpAddr, Ipv4Addr, SocketAddr};
use std::process::{Command, Stdio};
use std::sync::mpsc;
use std::sync::Arc;
use std::time::{Duration, Instant};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream};
use tokio::sync::oneshot;

// ----------------------------------------------------------------- Test harness

struct TestNode {
    addr: SocketAddr,
    engine: Arc<Engine>,
    stop: Option<oneshot::Sender<()>>,
    task: Option<tokio::task::JoinHandle<()>>,
    sweeper: Option<tokio::task::JoinHandle<()>>,
    journal: Option<Arc<Journal>>,
    _tempdir: Option<std::path::PathBuf>,
}

impl TestNode {
    async fn start(options: Options) -> TestNode {
        let engine = Arc::new(Engine::new(Store::new(4)));
        Self::start_with_engine(engine, options, None, None).await
    }

    async fn start_journaled(tag: &str, options: Options) -> TestNode {
        let dir = std::env::temp_dir().join(format!(
            "cachyon-repl-test-{tag}-{}-{}",
            std::process::id(),
            rand::random::<u32>()
        ));
        let _ = std::fs::remove_dir_all(&dir);
        let mut engine = Engine::new(Store::new(4));
        let (journal, _) = Journal::open(&engine, &dir, FsyncPolicy::EverySec, 0).unwrap();
        engine.set_journal(Arc::clone(&journal));
        let engine = Arc::new(engine);
        Self::start_with_engine(engine, options, Some(journal), Some(dir)).await
    }

    async fn start_with_engine(
        engine: Arc<Engine>,
        options: Options,
        journal: Option<Arc<Journal>>,
        tempdir: Option<std::path::PathBuf>,
    ) -> TestNode {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let (stop_tx, stop_rx) = oneshot::channel::<()>();
        let eng = Arc::clone(&engine);
        let sweeper = tokio::spawn(server::sweep_expired(Arc::clone(&engine)));
        let task = tokio::spawn(async move {
            let _ = server::serve_until(listener, eng, options, async move {
                let _ = stop_rx.await;
            })
            .await;
        });
        TestNode {
            addr,
            engine,
            stop: Some(stop_tx),
            task: Some(task),
            sweeper: Some(sweeper),
            journal,
            _tempdir: tempdir,
        }
    }

    async fn start_tls(
        acceptor: tokio_rustls::TlsAcceptor,
        options: Options,
    ) -> (TestNode, SocketAddr) {
        let engine = Arc::new(Engine::new(Store::new(4)));
        let tcp = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let tcp_addr = tcp.local_addr().unwrap();
        let tls = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let tls_addr = tls.local_addr().unwrap();
        let (stop_tx, stop_rx) = oneshot::channel::<()>();
        let eng = Arc::clone(&engine);
        let task = tokio::spawn(async move {
            let _ = server::serve_until(
                Listeners::both(tcp, tls, acceptor),
                eng,
                options,
                async move {
                    let _ = stop_rx.await;
                },
            )
            .await;
        });
        let node = TestNode {
            addr: tcp_addr,
            engine,
            stop: Some(stop_tx),
            task: Some(task),
            sweeper: None,
            journal: None,
            _tempdir: None,
        };
        (node, tls_addr)
    }

    async fn client(&self) -> Client {
        Client::connect(self.addr).await
    }

    async fn shutdown(mut self) {
        if let Some(stop) = self.stop.take() {
            let _ = stop.send(());
        }
        if let Some(task) = self.task.take() {
            let _ = tokio::time::timeout(Duration::from_secs(3), task).await;
        }
        if let Some(sweeper) = self.sweeper.take() {
            sweeper.abort();
            let _ = sweeper.await;
        }
        if let Some(j) = self.journal.take() {
            let _ = j.close();
        }
        if let Some(dir) = self._tempdir.take() {
            let _ = std::fs::remove_dir_all(dir);
        }
    }
}

impl Drop for TestNode {
    fn drop(&mut self) {
        if let Some(stop) = self.stop.take() {
            let _ = stop.send(());
        }
        if let Some(sweeper) = self.sweeper.take() {
            sweeper.abort();
        }
        if let Some(dir) = self._tempdir.take() {
            let _ = std::fs::remove_dir_all(dir);
        }
    }
}

struct Client {
    stream: TcpStream,
    buf: BytesMut,
}

impl Client {
    async fn connect(addr: SocketAddr) -> Client {
        let stream = TcpStream::connect(addr).await.unwrap();
        stream.set_nodelay(true).unwrap();
        Client {
            stream,
            buf: BytesMut::with_capacity(8192),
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

    async fn read_reply(&mut self) -> Resp {
        loop {
            match parse(&self.buf) {
                Ok((val, used)) => {
                    self.buf.advance(used);
                    return val;
                }
                Err(ParseError::Incomplete) => {
                    let n = tokio::time::timeout(
                        Duration::from_secs(10),
                        self.stream.read_buf(&mut self.buf),
                    )
                    .await
                    .expect("timed out waiting for reply")
                    .unwrap();
                    assert!(n > 0, "server closed connection unexpectedly");
                }
                Err(ParseError::Invalid(e)) => panic!("protocol error: {e}"),
            }
        }
    }
}

fn as_str(resp: &Resp) -> String {
    match resp {
        Resp::Simple(b) | Resp::Bulk(b) | Resp::Verbatim(b) | Resp::Error(b) => {
            String::from_utf8_lossy(b).into_owned()
        }
        other => panic!("expected text reply, got {other:?}"),
    }
}

fn info_field(info: &str, key: &str) -> Option<String> {
    info.lines()
        .find_map(|line| line.strip_prefix(key)?.strip_prefix(':'))
        .map(str::to_string)
}

async fn wait_until<F, Fut>(timeout: Duration, mut pred: F)
where
    F: FnMut() -> Fut,
    Fut: std::future::Future<Output = bool>,
{
    let deadline = Instant::now() + timeout;
    loop {
        if pred().await {
            return;
        }
        assert!(Instant::now() < deadline, "condition not met within {timeout:?}");
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
}

async fn wait_link_up(replica_client: &mut Client) {
    let deadline = Instant::now() + Duration::from_secs(5);
    loop {
        let info = as_str(&replica_client.cmd(&["INFO", "replication"]).await);
        if info_field(&info, "master_link_status").as_deref() == Some("up") {
            return;
        }
        assert!(
            Instant::now() < deadline,
            "replica link did not come up in time; INFO:\n{info}"
        );
        tokio::time::sleep(Duration::from_millis(25)).await;
    }
}

// ----------------------------------------------------------------- Tests

#[tokio::test]
async fn full_resync_replicates_all_types_ttls_and_multiple_dbs_atomically() {
    let primary = TestNode::start(Options::default()).await;
    let replica = TestNode::start(Options::default()).await;
    let mut pc = primary.client().await;
    let mut rc = replica.client().await;

    // Seed stale data on replica that must be flushed by FULLRESYNC.
    assert_eq!(rc.cmd(&["SET", "stale_key", "old"]).await, Resp::ok());
    assert_eq!(rc.cmd(&["SELECT", "3"]).await, Resp::ok());
    assert_eq!(rc.cmd(&["SET", "stale_db3", "old3"]).await, Resp::ok());
    assert_eq!(rc.cmd(&["SELECT", "0"]).await, Resp::ok());

    // Populate primary across diverse types and databases BEFORE connecting replica.
    assert_eq!(pc.cmd(&["SET", "str", "hello"]).await, Resp::ok());
    assert_eq!(pc.cmd(&["SET", "ttl_key", "ephemeral", "PX", "60000"]).await, Resp::ok());
    assert_eq!(pc.cmd(&["HSET", "hash", "f1", "v1", "f2", "v2"]).await, Resp::Integer(2));
    assert_eq!(
        pc.cmd(&["HPEXPIRE", "hash", "60000", "FIELDS", "1", "f1"]).await,
        Resp::Array(vec![Resp::Integer(1)])
    );
    assert_eq!(pc.cmd(&["RPUSH", "list", "a", "b", "c"]).await, Resp::Integer(3));
    assert_eq!(pc.cmd(&["SADD", "set", "m1", "m2"]).await, Resp::Integer(2));
    assert_eq!(
        pc.cmd(&["SPEXPIRE", "set", "60000", "MEMBERS", "1", "m1"]).await,
        Resp::Array(vec![Resp::Integer(1)])
    );
    assert_eq!(pc.cmd(&["ZADD", "zset", "1.5", "alpha", "2.5", "beta"]).await, Resp::Integer(2));
    let stream_id = as_str(&pc.cmd(&["XADD", "stream", "100-1", "k", "v"]).await);
    assert_eq!(stream_id, "100-1");
    assert_eq!(pc.cmd(&["XGROUP", "CREATE", "stream", "grp", "0"]).await, Resp::ok());
    assert_eq!(pc.cmd(&["PFADD", "hll", "a", "b", "c"]).await, Resp::Integer(1));
    assert_eq!(pc.cmd(&["GEOADD", "geo", "13.361389", "38.115556", "Palermo"]).await, Resp::Integer(1));
    assert_eq!(pc.cmd(&["ARSET", "arr", "0", "42"]).await, Resp::Integer(1));
    assert_eq!(pc.cmd(&["VADD", "vset", "VALUES", "2", "1.0", "0.0", "vec1"]).await, Resp::Integer(1));

    // Also populate DB 3 and DB 15.
    assert_eq!(pc.cmd(&["SELECT", "3"]).await, Resp::ok());
    assert_eq!(pc.cmd(&["SET", "db3_key", "val3"]).await, Resp::ok());
    assert_eq!(pc.cmd(&["SELECT", "15"]).await, Resp::ok());
    assert_eq!(pc.cmd(&["SET", "db15_key", "val15"]).await, Resp::ok());
    assert_eq!(pc.cmd(&["SELECT", "0"]).await, Resp::ok());

    // Attach replica -> triggers FULLRESYNC.
    let port_str = primary.addr.port().to_string();
    assert_eq!(rc.cmd(&["REPLICAOF", "127.0.0.1", &port_str]).await, Resp::ok());
    wait_link_up(&mut rc).await;

    // Stale keys are gone.
    assert_eq!(rc.cmd(&["GET", "stale_key"]).await, Resp::Null);

    // Every type & TTL replicated cleanly.
    assert_eq!(rc.cmd(&["GET", "str"]).await, Resp::bulk("hello"));
    assert_eq!(rc.cmd(&["GET", "ttl_key"]).await, Resp::bulk("ephemeral"));
    let Resp::Integer(pttl) = rc.cmd(&["PTTL", "ttl_key"]).await else { panic!() };
    assert!(pttl > 1000 && pttl <= 60000, "unexpected pttl: {pttl}");

    assert_eq!(rc.cmd(&["HGET", "hash", "f1"]).await, Resp::bulk("v1"));
    assert_eq!(rc.cmd(&["HGET", "hash", "f2"]).await, Resp::bulk("v2"));
    let Resp::Array(hpttl) = rc.cmd(&["HPTTL", "hash", "FIELDS", "2", "f1", "f2"]).await else {
        panic!()
    };
    let Resp::Integer(f1_ttl) = hpttl[0] else { panic!() };
    assert!(f1_ttl > 1000 && f1_ttl <= 60000, "f1_ttl={f1_ttl}");
    assert_eq!(hpttl[1], Resp::Integer(-1));

    assert_eq!(
        rc.cmd(&["LRANGE", "list", "0", "-1"]).await,
        Resp::Array(vec![Resp::bulk("a"), Resp::bulk("b"), Resp::bulk("c")])
    );
    assert_eq!(rc.cmd(&["SISMEMBER", "set", "m1"]).await, Resp::Integer(1));
    assert_eq!(rc.cmd(&["SISMEMBER", "set", "m2"]).await, Resp::Integer(1));
    let Resp::Array(spttl) = rc.cmd(&["SPTTL", "set", "MEMBERS", "2", "m1", "m2"]).await else {
        panic!()
    };
    let Resp::Integer(m1_ttl) = spttl[0] else { panic!() };
    assert!(m1_ttl > 1000 && m1_ttl <= 60000, "m1_ttl={m1_ttl}");
    assert_eq!(spttl[1], Resp::Integer(-1));

    assert_eq!(rc.cmd(&["ZSCORE", "zset", "alpha"]).await, Resp::bulk("1.5"));
    assert_eq!(rc.cmd(&["ZSCORE", "zset", "beta"]).await, Resp::bulk("2.5"));
    assert_eq!(rc.cmd(&["XLEN", "stream"]).await, Resp::Integer(1));
    let Resp::Array(groups) = rc.cmd(&["XINFO", "GROUPS", "stream"]).await else { panic!() };
    assert_eq!(groups.len(), 1);
    assert_eq!(rc.cmd(&["PFCOUNT", "hll"]).await, Resp::Integer(3));
    let Resp::Array(geopos) = rc.cmd(&["GEOPOS", "geo", "Palermo"]).await else { panic!() };
    assert!(matches!(geopos[0], Resp::Array(_)));
    assert_eq!(rc.cmd(&["ARGET", "arr", "0"]).await, Resp::bulk("42"));
    assert_eq!(rc.cmd(&["VCARD", "vset"]).await, Resp::Integer(1));

    // Check DB 3 (stale gone, real replicated) and DB 15.
    assert_eq!(rc.cmd(&["SELECT", "3"]).await, Resp::ok());
    assert_eq!(rc.cmd(&["GET", "stale_db3"]).await, Resp::Null);
    assert_eq!(rc.cmd(&["GET", "db3_key"]).await, Resp::bulk("val3"));
    assert_eq!(rc.cmd(&["SELECT", "15"]).await, Resp::ok());
    assert_eq!(rc.cmd(&["GET", "db15_key"]).await, Resp::bulk("val15"));

    assert_eq!(primary.engine.replication().full_sync_count(), 1);
    assert_eq!(primary.engine.replication().partial_sync_count(), 0);

    replica.shutdown().await;
    primary.shutdown().await;
}

#[tokio::test]
async fn live_streaming_transactions_expiries_del_and_flushdb() {
    let primary = TestNode::start(Options::default()).await;
    let replica = TestNode::start(Options::default()).await;
    let mut pc = primary.client().await;
    let mut rc = replica.client().await;

    let port_str = primary.addr.port().to_string();
    assert_eq!(rc.cmd(&["REPLICAOF", "127.0.0.1", &port_str]).await, Resp::ok());
    wait_link_up(&mut rc).await;

    // 1. Plain writes + WAIT.
    assert_eq!(pc.cmd(&["SET", "live1", "val1"]).await, Resp::ok());
    assert_eq!(pc.cmd(&["INCRBY", "counter", "7"]).await, Resp::Integer(7));
    assert_eq!(pc.cmd(&["WAIT", "1", "5000"]).await, Resp::Integer(1));
    assert_eq!(rc.cmd(&["GET", "live1"]).await, Resp::bulk("val1"));
    assert_eq!(rc.cmd(&["GET", "counter"]).await, Resp::bulk("7"));

    // 2. MULTI / EXEC transaction spanning two DBs.
    assert_eq!(pc.cmd(&["MULTI"]).await, Resp::ok());
    assert_eq!(pc.cmd(&["SET", "tx_a", "1"]).await, Resp::simple("QUEUED"));
    assert_eq!(pc.cmd(&["INCR", "counter"]).await, Resp::simple("QUEUED"));
    assert_eq!(pc.cmd(&["SELECT", "2"]).await, Resp::simple("QUEUED"));
    assert_eq!(pc.cmd(&["SET", "tx_db2", "2"]).await, Resp::simple("QUEUED"));
    assert_eq!(pc.cmd(&["SELECT", "0"]).await, Resp::simple("QUEUED"));
    let Resp::Array(exec_replies) = pc.cmd(&["EXEC"]).await else { panic!() };
    assert_eq!(exec_replies.len(), 5);
    assert_eq!(pc.cmd(&["WAIT", "1", "5000"]).await, Resp::Integer(1));

    assert_eq!(rc.cmd(&["GET", "tx_a"]).await, Resp::bulk("1"));
    assert_eq!(rc.cmd(&["GET", "counter"]).await, Resp::bulk("8"));
    assert_eq!(rc.cmd(&["SELECT", "2"]).await, Resp::ok());
    assert_eq!(rc.cmd(&["GET", "tx_db2"]).await, Resp::bulk("2"));
    assert_eq!(rc.cmd(&["SELECT", "0"]).await, Resp::ok());

    // 3. Short-lived expiry swept on primary replicates DEL to replica.
    assert_eq!(pc.cmd(&["SET", "short_lived", "bye", "PX", "80"]).await, Resp::ok());
    assert_eq!(pc.cmd(&["WAIT", "1", "5000"]).await, Resp::Integer(1));
    tokio::time::sleep(Duration::from_millis(250)).await;
    assert_eq!(pc.cmd(&["GET", "short_lived"]).await, Resp::Null);
    assert_eq!(pc.cmd(&["WAIT", "1", "5000"]).await, Resp::Integer(1));
    assert_eq!(rc.cmd(&["GET", "short_lived"]).await, Resp::Null);

    // 4. DEL and FLUSHDB.
    assert_eq!(pc.cmd(&["DEL", "live1"]).await, Resp::Integer(1));
    assert_eq!(pc.cmd(&["WAIT", "1", "5000"]).await, Resp::Integer(1));
    assert_eq!(rc.cmd(&["GET", "live1"]).await, Resp::Null);

    assert_eq!(pc.cmd(&["FLUSHDB"]).await, Resp::ok());
    assert_eq!(pc.cmd(&["WAIT", "1", "5000"]).await, Resp::Integer(1));
    assert_eq!(rc.cmd(&["DBSIZE"]).await, Resp::Integer(0));
    // DB 2 untouched by DB 0 FLUSHDB.
    assert_eq!(rc.cmd(&["SELECT", "2"]).await, Resp::ok());
    assert_eq!(rc.cmd(&["GET", "tx_db2"]).await, Resp::bulk("2"));

    replica.shutdown().await;
    primary.shutdown().await;
}

#[tokio::test]
async fn partial_resync_continue_after_disconnect_and_fallback_on_backlog_eviction() {
    let primary = TestNode::start(Options::default()).await;
    let replica = TestNode::start(Options::default()).await;
    let mut pc = primary.client().await;
    let mut rc = replica.client().await;

    let port_str = primary.addr.port().to_string();
    assert_eq!(rc.cmd(&["REPLICAOF", "127.0.0.1", &port_str]).await, Resp::ok());
    wait_link_up(&mut rc).await;

    assert_eq!(pc.cmd(&["SET", "before_drop", "v1"]).await, Resp::ok());
    assert_eq!(pc.cmd(&["WAIT", "1", "5000"]).await, Resp::Integer(1));
    assert_eq!(rc.cmd(&["GET", "before_drop"]).await, Resp::bulk("v1"));
    assert_eq!(primary.engine.replication().full_sync_count(), 1);
    assert_eq!(primary.engine.replication().partial_sync_count(), 0);

    // Force-disconnect the replica link on the primary to simulate a transient network drop.
    let killed = pc.cmd(&["CLIENT", "KILL", "TYPE", "replica"]).await;
    assert_eq!(killed, Resp::Integer(1));

    // Write keys while replica is briefly disconnected (fits well inside 1 MiB backlog).
    for i in 0..20 {
        let k = format!("missed_{i}");
        let v = format!("val_{i}");
        assert_eq!(pc.cmd(&["SET", &k, &v]).await, Resp::ok());
    }

    // Wait for replica to auto-reconnect and catch up via partial resync (+CONTINUE).
    wait_until(Duration::from_secs(5), || async {
        primary.engine.replication().partial_sync_count() >= 1
    })
    .await;
    assert_eq!(pc.cmd(&["WAIT", "1", "5000"]).await, Resp::Integer(1));

    // Verify zero additional full resyncs occurred and every missed write arrived!
    assert_eq!(primary.engine.replication().full_sync_count(), 1);
    assert!(primary.engine.replication().partial_sync_count() >= 1);
    for i in 0..20 {
        let k = format!("missed_{i}");
        let v = format!("val_{i}");
        assert_eq!(rc.cmd(&["GET", &k]).await, Resp::bulk(v));
    }

    // Now shrink backlog so a big write burst evicts the replica's offset -> forces FULLRESYNC.
    assert_eq!(pc.cmd(&["CONFIG", "SET", "repl-backlog-size", "128"]).await, Resp::ok());
    let _ = pc.cmd(&["CLIENT", "KILL", "TYPE", "replica"]).await;
    let big_val = "x".repeat(512);
    assert_eq!(pc.cmd(&["SET", "overflow_key", &big_val]).await, Resp::ok());

    wait_until(Duration::from_secs(5), || async {
        primary.engine.replication().full_sync_count() >= 2
    })
    .await;
    assert_eq!(pc.cmd(&["WAIT", "1", "5000"]).await, Resp::Integer(1));
    assert_eq!(rc.cmd(&["GET", "overflow_key"]).await, Resp::bulk(big_val));

    replica.shutdown().await;
    primary.shutdown().await;
}

#[tokio::test]
async fn replica_read_only_enforcement_and_dynamic_toggle() {
    let primary = TestNode::start(Options::default()).await;
    let replica = TestNode::start(Options::default()).await;
    let mut pc = primary.client().await;
    let mut rc = replica.client().await;

    let port_str = primary.addr.port().to_string();
    assert_eq!(rc.cmd(&["REPLICAOF", "127.0.0.1", &port_str]).await, Resp::ok());
    wait_link_up(&mut rc).await;

    assert_eq!(pc.cmd(&["SET", "k", "from_primary"]).await, Resp::ok());
    assert_eq!(pc.cmd(&["WAIT", "1", "5000"]).await, Resp::Integer(1));

    // Reads work on replica; client writes are rejected with READONLY.
    assert_eq!(rc.cmd(&["GET", "k"]).await, Resp::bulk("from_primary"));
    let err = rc.cmd(&["SET", "k", "client_write"]).await;
    assert_eq!(
        err,
        Resp::error("READONLY You can't write against a read only replica.")
    );
    assert_eq!(
        rc.cmd(&["DEL", "k"]).await,
        Resp::error("READONLY You can't write against a read only replica.")
    );
    // Inside MULTI/EXEC, writes are rejected at EXEC time while reads still run.
    assert_eq!(rc.cmd(&["MULTI"]).await, Resp::ok());
    assert_eq!(rc.cmd(&["GET", "k"]).await, Resp::simple("QUEUED"));
    assert_eq!(rc.cmd(&["SET", "k", "tx_write"]).await, Resp::simple("QUEUED"));
    assert_eq!(
        rc.cmd(&["EXEC"]).await,
        Resp::Array(vec![
            Resp::bulk("from_primary"),
            Resp::error("READONLY You can't write against a read only replica."),
        ])
    );

    // Replication stream writes still succeed while replica is read-only.
    assert_eq!(pc.cmd(&["SET", "k", "from_primary_2"]).await, Resp::ok());
    assert_eq!(pc.cmd(&["WAIT", "1", "5000"]).await, Resp::Integer(1));
    assert_eq!(rc.cmd(&["GET", "k"]).await, Resp::bulk("from_primary_2"));

    // Disable read-only mode via CONFIG SET replica-read-only no.
    assert_eq!(rc.cmd(&["CONFIG", "SET", "replica-read-only", "no"]).await, Resp::ok());
    assert_eq!(rc.cmd(&["SET", "local_only", "ok"]).await, Resp::ok());
    assert_eq!(rc.cmd(&["GET", "local_only"]).await, Resp::bulk("ok"));

    // Re-enable via slave-read-only alias.
    assert_eq!(rc.cmd(&["CONFIG", "SET", "slave-read-only", "yes"]).await, Resp::ok());
    assert_eq!(
        rc.cmd(&["SET", "local_only", "blocked"]).await,
        Resp::error("READONLY You can't write against a read only replica.")
    );

    replica.shutdown().await;
    primary.shutdown().await;
}

#[tokio::test]
async fn wait_and_waitaof_succeed_on_ack_and_timeout_cleanly() {
    let primary = TestNode::start_journaled("waitaof", Options::default()).await;
    let replica = TestNode::start(Options::default()).await;
    let mut pc = primary.client().await;
    let mut rc = replica.client().await;

    // With 0 replicas connected, WAIT 1 120 times out and returns 0.
    assert_eq!(pc.cmd(&["SET", "k0", "v0"]).await, Resp::ok());
    let start = Instant::now();
    assert_eq!(pc.cmd(&["WAIT", "1", "120"]).await, Resp::Integer(0));
    assert!(start.elapsed() >= Duration::from_millis(90));

    // Connect 1 replica.
    let port_str = primary.addr.port().to_string();
    assert_eq!(rc.cmd(&["REPLICAOF", "127.0.0.1", &port_str]).await, Resp::ok());
    wait_link_up(&mut rc).await;

    // WAIT 1 5000 succeeds promptly after a write.
    assert_eq!(pc.cmd(&["SET", "k1", "v1"]).await, Resp::ok());
    let t0 = Instant::now();
    assert_eq!(pc.cmd(&["WAIT", "1", "5000"]).await, Resp::Integer(1));
    assert!(t0.elapsed() < Duration::from_secs(2));
    assert_eq!(rc.cmd(&["GET", "k1"]).await, Resp::bulk("v1"));

    // WAITAOF 1 1 5000 succeeds promptly with [1, 1].
    assert_eq!(pc.cmd(&["SET", "k2", "v2"]).await, Resp::ok());
    let t1 = Instant::now();
    assert_eq!(
        pc.cmd(&["WAITAOF", "1", "1", "5000"]).await,
        Resp::Array(vec![Resp::Integer(1), Resp::Integer(1)])
    );
    assert!(t1.elapsed() < Duration::from_secs(2));
    assert_eq!(rc.cmd(&["GET", "k2"]).await, Resp::bulk("v2"));

    // Requesting more replicas than connected times out cleanly and returns actual count (1).
    let t2 = Instant::now();
    assert_eq!(pc.cmd(&["WAIT", "3", "120"]).await, Resp::Integer(1));
    assert!(t2.elapsed() >= Duration::from_millis(90));

    let t3 = Instant::now();
    assert_eq!(
        pc.cmd(&["WAITAOF", "1", "3", "120"]).await,
        Resp::Array(vec![Resp::Integer(1), Resp::Integer(1)])
    );
    assert!(t3.elapsed() >= Duration::from_millis(90));

    replica.shutdown().await;
    primary.shutdown().await;
}

#[tokio::test]
async fn promotion_info_replication_role_and_slaveof_alias() {
    let primary = TestNode::start(Options::default()).await;
    let replica = TestNode::start(Options::default()).await;
    let mut pc = primary.client().await;
    let mut rc = replica.client().await;

    // Attach using legacy SLAVEOF alias.
    let port_str = primary.addr.port().to_string();
    assert_eq!(rc.cmd(&["SLAVEOF", "127.0.0.1", &port_str]).await, Resp::ok());
    wait_link_up(&mut rc).await;

    assert_eq!(pc.cmd(&["SET", "promo_key", "before"]).await, Resp::ok());
    assert_eq!(pc.cmd(&["WAIT", "1", "5000"]).await, Resp::Integer(1));

    // Verify INFO replication on primary.
    let p_info = as_str(&pc.cmd(&["INFO", "replication"]).await);
    assert_eq!(info_field(&p_info, "role").as_deref(), Some("master"));
    assert_eq!(info_field(&p_info, "connected_slaves").as_deref(), Some("1"));
    let slave0 = info_field(&p_info, "slave0").expect("missing slave0");
    assert!(slave0.contains("state=online"), "slave0={slave0}");
    let p_replid = info_field(&p_info, "master_replid").expect("missing master_replid");
    assert_eq!(p_replid.len(), 40);
    assert_eq!(info_field(&p_info, "repl_backlog_active").as_deref(), Some("1"));
    let p_off: i64 = info_field(&p_info, "master_repl_offset").unwrap().parse().unwrap();
    assert!(p_off > 0);

    // Verify ROLE on primary.
    let Resp::Array(p_role) = pc.cmd(&["ROLE"]).await else { panic!() };
    assert_eq!(p_role[0], Resp::bulk("master"));
    assert!(matches!(p_role[1], Resp::Integer(n) if n > 0));
    let Resp::Array(p_slaves) = &p_role[2] else { panic!() };
    assert_eq!(p_slaves.len(), 1);

    // Verify INFO replication & ROLE & HELLO on replica.
    let r_info = as_str(&rc.cmd(&["INFO", "replication"]).await);
    assert_eq!(info_field(&r_info, "role").as_deref(), Some("slave"));
    assert_eq!(info_field(&r_info, "master_host").as_deref(), Some("127.0.0.1"));
    assert_eq!(info_field(&r_info, "master_port").as_deref(), Some(port_str.as_str()));
    assert_eq!(info_field(&r_info, "master_link_status").as_deref(), Some("up"));
    assert_eq!(info_field(&r_info, "slave_read_only").as_deref(), Some("1"));
    let r_off: i64 = info_field(&r_info, "slave_repl_offset").unwrap().parse().unwrap();
    assert!(r_off > 0);

    let Resp::Array(r_role) = rc.cmd(&["ROLE"]).await else { panic!() };
    assert_eq!(r_role[0], Resp::bulk("slave"));
    assert_eq!(r_role[1], Resp::bulk("127.0.0.1"));
    assert_eq!(r_role[2], Resp::Integer(i64::from(primary.addr.port())));
    assert_eq!(r_role[3], Resp::bulk("connected"));
    assert_eq!(r_role[4], Resp::Integer(r_off));

    let Resp::Array(hello) = rc.cmd(&["HELLO", "2"]).await else { panic!() };
    let role_pos = hello.iter().position(|v| *v == Resp::bulk("role")).unwrap();
    assert_eq!(hello[role_pos + 1], Resp::bulk("replica"));

    // Promote replica with REPLICAOF NO ONE.
    assert_eq!(rc.cmd(&["REPLICAOF", "NO", "ONE"]).await, Resp::ok());

    let promoted_info = as_str(&rc.cmd(&["INFO", "replication"]).await);
    assert_eq!(info_field(&promoted_info, "role").as_deref(), Some("master"));
    let new_replid = info_field(&promoted_info, "master_replid").unwrap();
    assert_ne!(new_replid, p_replid);
    assert_eq!(info_field(&promoted_info, "master_replid2").as_deref(), Some(p_replid.as_str()));
    assert_eq!(
        info_field(&promoted_info, "second_repl_offset").as_deref(),
        Some((r_off + 1).to_string().as_str())
    );

    // Promoted node now accepts client writes cleanly.
    assert_eq!(rc.cmd(&["SET", "promo_key", "after"]).await, Resp::ok());
    assert_eq!(rc.cmd(&["GET", "promo_key"]).await, Resp::bulk("after"));

    // Primary observes replica disconnect.
    wait_until(Duration::from_secs(3), || {
        let addr = primary.addr;
        async move {
            let mut c = Client::connect(addr).await;
            let info = as_str(&c.cmd(&["INFO", "replication"]).await);
            info_field(&info, "connected_slaves").as_deref() == Some("0")
        }
    })
    .await;

    replica.shutdown().await;
    primary.shutdown().await;
}

#[tokio::test]
async fn masterauth_and_min_replicas_to_write_protection() {
    let primary_opts = Options {
        requirepass: Some("topsecret".to_string()),
        ..Options::default()
    };
    let primary = TestNode::start(primary_opts).await;
    let replica = TestNode::start(Options::default()).await;
    let mut pc = primary.client().await;
    let mut rc = replica.client().await;

    assert_eq!(pc.cmd(&["AUTH", "topsecret"]).await, Resp::ok());
    assert_eq!(pc.cmd(&["SET", "auth_key", "secret_val"]).await, Resp::ok());

    // Without masterauth, replica cannot authenticate.
    let port_str = primary.addr.port().to_string();
    assert_eq!(rc.cmd(&["REPLICAOF", "127.0.0.1", &port_str]).await, Resp::ok());
    tokio::time::sleep(Duration::from_millis(200)).await;
    let info_down = as_str(&rc.cmd(&["INFO", "replication"]).await);
    assert_eq!(info_field(&info_down, "master_link_status").as_deref(), Some("down"));

    // Configure masterauth dynamically -> replica connects and syncs!
    assert_eq!(rc.cmd(&["CONFIG", "SET", "masterauth", "topsecret"]).await, Resp::ok());
    wait_link_up(&mut rc).await;
    assert_eq!(rc.cmd(&["GET", "auth_key"]).await, Resp::bulk("secret_val"));

    // Configure min-replicas-to-write = 2 with only 1 connected replica -> NOREPLICAS.
    assert_eq!(pc.cmd(&["CONFIG", "SET", "min-replicas-to-write", "2"]).await, Resp::ok());
    assert_eq!(
        pc.cmd(&["SET", "guarded", "nope"]).await,
        Resp::error("NOREPLICAS Not enough good replicas to write.")
    );
    // Reads still work on primary.
    assert_eq!(pc.cmd(&["GET", "auth_key"]).await, Resp::bulk("secret_val"));

    // Lower min-replicas-to-write to 1 -> writes succeed!
    assert_eq!(pc.cmd(&["CONFIG", "SET", "min-replicas-to-write", "1"]).await, Resp::ok());
    assert_eq!(pc.cmd(&["SET", "guarded", "allowed"]).await, Resp::ok());
    assert_eq!(pc.cmd(&["WAIT", "1", "5000"]).await, Resp::Integer(1));
    assert_eq!(rc.cmd(&["GET", "guarded"]).await, Resp::bulk("allowed"));

    // Disconnect replica -> primary drops below min-replicas-to-write -> NOREPLICAS again.
    assert_eq!(rc.cmd(&["REPLICAOF", "NO", "ONE"]).await, Resp::ok());
    wait_until(Duration::from_secs(3), || {
        let addr = primary.addr;
        async move {
            let mut c = Client::connect(addr).await;
            let _ = c.cmd(&["AUTH", "topsecret"]).await;
            let info = as_str(&c.cmd(&["INFO", "replication"]).await);
            info_field(&info, "connected_slaves").as_deref() == Some("0")
        }
    })
    .await;
    assert_eq!(
        pc.cmd(&["SET", "guarded2", "blocked"]).await,
        Resp::error("NOREPLICAS Not enough good replicas to write.")
    );

    replica.shutdown().await;
    primary.shutdown().await;
}

#[tokio::test]
async fn tls_primary_to_replica_full_and_live_sync() {
    // Generate self-signed CA + server certificate for localhost / 127.0.0.1.
    let ca_key = KeyPair::generate().unwrap();
    let mut ca_params = CertificateParams::default();
    ca_params.is_ca = IsCa::Ca(BasicConstraints::Unconstrained);
    ca_params.key_usages = vec![KeyUsagePurpose::KeyCertSign, KeyUsagePurpose::CrlSign];
    let mut dn = DistinguishedName::new();
    dn.push(DnType::CommonName, "Cachyon Replication Test CA");
    ca_params.distinguished_name = dn;
    let ca_cert = ca_params.self_signed(&ca_key).unwrap();
    let ca_issuer = Issuer::new(ca_params, ca_key);

    let srv_key = KeyPair::generate().unwrap();
    let mut srv_params = CertificateParams::default();
    srv_params.is_ca = IsCa::NoCa;
    srv_params.key_usages = vec![KeyUsagePurpose::DigitalSignature];
    srv_params.extended_key_usages = vec![ExtendedKeyUsagePurpose::ServerAuth];
    srv_params.subject_alt_names = vec![
        SanType::DnsName("localhost".try_into().unwrap()),
        SanType::IpAddress(IpAddr::V4(Ipv4Addr::LOCALHOST)),
    ];
    let srv_cert = srv_params.signed_by(&srv_key, &ca_issuer).unwrap();

    let acceptor = tls::build_acceptor_from_pem(
        srv_cert.pem().as_bytes(),
        srv_key.serialize_pem().as_bytes(),
        None,
        ClientAuth::No,
    )
    .unwrap();
    let connector = tls::build_connector_from_pem(ca_cert.pem().as_bytes(), None, None).unwrap();

    let (primary, tls_addr) = TestNode::start_tls(acceptor, Options::default()).await;
    let replica = TestNode::start(Options {
        tls_connector: Some(connector),
        ..Options::default()
    })
    .await;

    let mut pc = primary.client().await;
    let mut rc = replica.client().await;

    assert_eq!(pc.cmd(&["SET", "tls_init", "encrypted"]).await, Resp::ok());

    let tls_port = tls_addr.port().to_string();
    assert_eq!(rc.cmd(&["REPLICAOF", "127.0.0.1", &tls_port]).await, Resp::ok());
    wait_link_up(&mut rc).await;
    assert_eq!(rc.cmd(&["GET", "tls_init"]).await, Resp::bulk("encrypted"));

    assert_eq!(pc.cmd(&["SET", "tls_live", "streamed"]).await, Resp::ok());
    assert_eq!(pc.cmd(&["WAIT", "1", "5000"]).await, Resp::Integer(1));
    assert_eq!(rc.cmd(&["GET", "tls_live"]).await, Resp::bulk("streamed"));

    replica.shutdown().await;
    primary.shutdown().await;
}

#[tokio::test]
async fn legacy_sync_streams_snapshot_and_live_commands() {
    let primary = TestNode::start(Options::default()).await;
    let mut pc = primary.client().await;
    assert_eq!(pc.cmd(&["SET", "pre_sync", "yes"]).await, Resp::ok());

    let mut raw = TcpStream::connect(primary.addr).await.unwrap();
    raw.write_all(b"*1\r\n$4\r\nSYNC\r\n").await.unwrap();

    // Read `$<len>\r\n<payload>`.
    let mut buf = BytesMut::with_capacity(4096);
    let len: usize = loop {
        if let Some(pos) = buf.windows(2).position(|w| w == b"\r\n") {
            assert_eq!(buf[0], b'$');
            let n: usize = std::str::from_utf8(&buf[1..pos]).unwrap().parse().unwrap();
            buf.advance(pos + 2);
            break n;
        }
        let n = raw.read_buf(&mut buf).await.unwrap();
        assert!(n > 0);
    };
    while buf.len() < len {
        let n = raw.read_buf(&mut buf).await.unwrap();
        assert!(n > 0);
    }
    let snapshot = buf.split_to(len);
    assert!(
        snapshot.windows(b"pre_sync".len()).any(|w| w == b"pre_sync"),
        "snapshot did not contain pre_sync"
    );

    // Live write on primary streams over the SYNC socket.
    assert_eq!(pc.cmd(&["SET", "post_sync", "live"]).await, Resp::ok());
    let deadline = Instant::now() + Duration::from_secs(3);
    while !buf.windows(b"post_sync".len()).any(|w| w == b"post_sync") {
        assert!(Instant::now() < deadline, "did not receive live post_sync");
        let n = tokio::time::timeout(Duration::from_secs(2), raw.read_buf(&mut buf))
            .await
            .unwrap()
            .unwrap();
        assert!(n > 0);
    }

    drop(raw);
    primary.shutdown().await;
}

#[cfg(unix)]
#[tokio::test]
async fn cli_flags_replicaof_and_masterauth_work_end_to_end() {
    fn spawn_bin(args: &[&str]) -> (std::process::Child, u16) {
        let mut child = Command::new(env!("CARGO_BIN_EXE_cachyon"))
            .args(args)
            .env("NO_COLOR", "1")
            .env("RUST_LOG", "info")
            .stdout(Stdio::piped())
            .stderr(Stdio::piped())
            .spawn()
            .unwrap();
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
        let port = loop {
            let rem = deadline.saturating_duration_since(Instant::now());
            let line = rx.recv_timeout(rem).expect("server did not start listening");
            if line.contains("cachyon listening") {
                if let Some(rest) = line.split("addr=127.0.0.1:").nth(1) {
                    let p: u16 = rest
                        .split_whitespace()
                        .next()
                        .unwrap()
                        .parse()
                        .unwrap();
                    break p;
                }
            }
        };
        (child, port)
    }

    let (mut primary, p_port) =
        spawn_bin(&["--port", "0", "--shards", "4", "--requirepass", "clipass"]);
    let p_port_str = p_port.to_string();
    let (mut replica, r_port) = spawn_bin(&[
        "--port",
        "0",
        "--shards",
        "4",
        "--replicaof",
        "127.0.0.1",
        &p_port_str,
        "--masterauth",
        "clipass",
    ]);

    let mut pc = Client::connect(SocketAddr::from(([127, 0, 0, 1], p_port))).await;
    let mut rc = Client::connect(SocketAddr::from(([127, 0, 0, 1], r_port))).await;

    assert_eq!(pc.cmd(&["AUTH", "clipass"]).await, Resp::ok());
    wait_link_up(&mut rc).await;

    assert_eq!(pc.cmd(&["SET", "cli_key", "cli_val"]).await, Resp::ok());
    assert_eq!(pc.cmd(&["WAIT", "1", "5000"]).await, Resp::Integer(1));
    assert_eq!(rc.cmd(&["GET", "cli_key"]).await, Resp::bulk("cli_val"));

    let _ = replica.kill();
    let _ = replica.wait();
    let _ = primary.kill();
    let _ = primary.wait();
}

#[tokio::test]
async fn concurrent_writes_during_first_replica_psync_never_diverge() {
    // Non-journaled primary: hooks_active starts `false`, exercising the exact
    // transition window where the first replica's PSYNC activates hooks.
    let primary = TestNode::start(Options::default()).await;
    let replica = TestNode::start(Options::default()).await;

    let p_addr = primary.addr;
    let r_addr = replica.addr;

    // 4 concurrent writers hammering SET, INCR, SPOP, HSET, and MULTI/EXEC.
    let mut writers = Vec::new();
    for w in 0..4usize {
        writers.push(tokio::spawn(async move {
            let mut c = Client::connect(p_addr).await;
            for i in 0..150usize {
                let k = format!("race:{w}:{i}");
                let v = format!("val:{w}:{i}");
                assert_eq!(c.cmd(&["SET", &k, &v]).await, Resp::ok());
                let ctr = format!("ctr:{w}");
                let _ = c.cmd(&["INCR", &ctr]).await;
                if i % 10 == 0 {
                    let sk = format!("set:{w}:{i}");
                    let _ = c.cmd(&["SADD", &sk, "a", "b", "c"]).await;
                    let _ = c.cmd(&["SPOP", &sk, "1"]).await;
                }
                if i % 15 == 0 {
                    assert_eq!(c.cmd(&["MULTI"]).await, Resp::ok());
                    let tk = format!("tx:{w}:{i}");
                    assert_eq!(c.cmd(&["SET", &tk, "ok"]).await, Resp::simple("QUEUED"));
                    assert_eq!(c.cmd(&["INCR", &ctr]).await, Resp::simple("QUEUED"));
                    let _ = c.cmd(&["EXEC"]).await;
                }
            }
        }));
    }

    // Trigger the first replica's REPLICAOF/PSYNC right in the middle of the storm.
    tokio::time::sleep(Duration::from_millis(10)).await;
    let mut rc = Client::connect(r_addr).await;
    let port_str = p_addr.port().to_string();
    assert_eq!(rc.cmd(&["REPLICAOF", "127.0.0.1", &port_str]).await, Resp::ok());

    for handle in writers {
        handle.await.unwrap();
    }
    wait_link_up(&mut rc).await;

    // Write a final sentinel on primary and wait for replica ACK.
    let mut pc = Client::connect(p_addr).await;
    assert_eq!(pc.cmd(&["SET", "race:sentinel", "done"]).await, Resp::ok());
    assert_eq!(pc.cmd(&["WAIT", "1", "5000"]).await, Resp::Integer(1));

    // Exact keyspace equality between primary and replica!
    let p_dbsize = pc.cmd(&["DBSIZE"]).await;
    let r_dbsize = rc.cmd(&["DBSIZE"]).await;
    assert_eq!(p_dbsize, r_dbsize, "DBSIZE diverged: primary={p_dbsize:?} replica={r_dbsize:?}");

    for w in 0..4usize {
        let ctr = format!("ctr:{w}");
        assert_eq!(pc.cmd(&["GET", &ctr]).await, rc.cmd(&["GET", &ctr]).await, "mismatch on {ctr}");
        for i in 0..150usize {
            let k = format!("race:{w}:{i}");
            assert_eq!(pc.cmd(&["GET", &k]).await, rc.cmd(&["GET", &k]).await, "mismatch on {k}");
            if i % 10 == 0 {
                let sk = format!("set:{w}:{i}");
                let Resp::Array(mut pm) = pc.cmd(&["SMEMBERS", &sk]).await else { panic!() };
                let Resp::Array(mut rm) = rc.cmd(&["SMEMBERS", &sk]).await else { panic!() };
                pm.sort_by_key(|x| format!("{x:?}"));
                rm.sort_by_key(|x| format!("{x:?}"));
                assert_eq!(pm, rm, "mismatch on set {sk}");
            }
            if i % 15 == 0 {
                let tk = format!("tx:{w}:{i}");
                assert_eq!(pc.cmd(&["GET", &tk]).await, rc.cmd(&["GET", &tk]).await, "mismatch on {tk}");
            }
        }
    }
    assert_eq!(rc.cmd(&["GET", "race:sentinel"]).await, Resp::bulk("done"));

    replica.shutdown().await;
    primary.shutdown().await;
}

#[tokio::test]
async fn serve_replica_closes_on_malformed_resp() {
    let primary = TestNode::start(Options::default()).await;
    let mut raw = TcpStream::connect(primary.addr).await.unwrap();
    raw.write_all(b"*3\r\n$5\r\nPSYNC\r\n$1\r\n?\r\n$2\r\n-1\r\n")
        .await
        .unwrap();

    // Drain `+FULLRESYNC ...\r\n` and `$<len>\r\n<payload>`.
    let mut buf = BytesMut::with_capacity(4096);
    let line_end = loop {
        if let Some(pos) = buf.windows(2).position(|w| w == b"\r\n") {
            break pos;
        }
        let n = raw.read_buf(&mut buf).await.unwrap();
        assert!(n > 0);
    };
    assert!(buf[..line_end].starts_with(b"+FULLRESYNC "));
    buf.advance(line_end + 2);

    let payload_len: usize = loop {
        if let Some(pos) = buf.windows(2).position(|w| w == b"\r\n") {
            assert_eq!(buf[0], b'$');
            let n: usize = std::str::from_utf8(&buf[1..pos]).unwrap().parse().unwrap();
            buf.advance(pos + 2);
            break n;
        }
        let n = raw.read_buf(&mut buf).await.unwrap();
        assert!(n > 0);
    };
    while buf.len() < payload_len {
        let n = raw.read_buf(&mut buf).await.unwrap();
        assert!(n > 0);
    }
    buf.advance(payload_len);

    // Send malformed RESP on the replica feedback stream -> primary must close connection.
    raw.write_all(b"*notanumber\r\n").await.unwrap();
    let mut tmp = [0u8; 64];
    let n = tokio::time::timeout(Duration::from_secs(3), raw.read(&mut tmp))
        .await
        .expect("primary did not close malformed replica stream")
        .unwrap();
    assert_eq!(n, 0, "expected EOF after malformed RESP");

    // Primary unregisters the closed replica.
    wait_until(Duration::from_secs(3), || {
        let addr = primary.addr;
        async move {
            let mut c = Client::connect(addr).await;
            let info = as_str(&c.cmd(&["INFO", "replication"]).await);
            info_field(&info, "connected_slaves").as_deref() == Some("0")
        }
    })
    .await;

    primary.shutdown().await;
}

#[tokio::test]
async fn demoting_primary_resets_backlog_and_evicts_downstream_replicas() {
    let node_a = TestNode::start(Options::default()).await;
    let node_b = TestNode::start(Options::default()).await;
    let node_c = TestNode::start(Options::default()).await;

    let mut ca = node_a.client().await;
    let mut cb = node_b.client().await;
    let mut cc = node_c.client().await;

    assert_eq!(ca.cmd(&["SET", "from_a", "alpha"]).await, Resp::ok());
    assert_eq!(cb.cmd(&["SET", "from_b", "beta"]).await, Resp::ok());

    // Attach C as replica of B -> B activates backlog and has 1 downstream replica.
    let b_port = node_b.addr.port().to_string();
    assert_eq!(cc.cmd(&["REPLICAOF", "127.0.0.1", &b_port]).await, Resp::ok());
    wait_link_up(&mut cc).await;
    assert_eq!(cc.cmd(&["GET", "from_b"]).await, Resp::bulk("beta"));

    let b_info_before = as_str(&cb.cmd(&["INFO", "replication"]).await);
    assert_eq!(info_field(&b_info_before, "connected_slaves").as_deref(), Some("1"));
    assert_eq!(info_field(&b_info_before, "repl_backlog_active").as_deref(), Some("1"));

    // Demote B to become a replica of A -> B loads A's snapshot, resets backlog,
    // and evicts C so C re-syncs cleanly from B's new dataset (never stale offsets).
    let a_port = node_a.addr.port().to_string();
    assert_eq!(cb.cmd(&["REPLICAOF", "127.0.0.1", &a_port]).await, Resp::ok());
    wait_link_up(&mut cb).await;
    assert_eq!(cb.cmd(&["GET", "from_a"]).await, Resp::bulk("alpha"));
    assert_eq!(cb.cmd(&["GET", "from_b"]).await, Resp::Null);

    // C auto-reconnects to B and receives A's dataset cleanly via full resync.
    wait_until(Duration::from_secs(5), || {
        let addr = node_c.addr;
        async move {
            let mut c = Client::connect(addr).await;
            c.cmd(&["GET", "from_a"]).await == Resp::bulk("alpha")
                && c.cmd(&["GET", "from_b"]).await == Resp::Null
        }
    })
    .await;

    node_c.shutdown().await;
    node_b.shutdown().await;
    node_a.shutdown().await;
}

#[tokio::test]
async fn client_unblock_timeout_and_error_on_wait() {
    let primary = TestNode::start(Options::default()).await;
    let replica = TestNode::start(Options::default()).await;
    let mut pc1 = primary.client().await;
    let mut pc2 = primary.client().await;
    let mut rc = replica.client().await;

    let port_str = primary.addr.port().to_string();
    assert_eq!(rc.cmd(&["REPLICAOF", "127.0.0.1", &port_str]).await, Resp::ok());
    wait_link_up(&mut rc).await;

    let Resp::Integer(cid1) = pc1.cmd(&["CLIENT", "ID"]).await else { panic!() };
    assert_eq!(pc1.cmd(&["SET", "u1", "v1"]).await, Resp::ok());
    // Ensure replica catches up to u1 first.
    assert_eq!(pc1.cmd(&["WAIT", "1", "5000"]).await, Resp::Integer(1));

    // Now block pc1 on `WAIT 2 0` (waiting forever for 2 replicas when only 1 exists).
    let wait_task = tokio::spawn(async move {
        let reply = pc1.cmd(&["WAIT", "2", "0"]).await;
        (pc1, reply)
    });

    let cid1_str = cid1.to_string();
    wait_until(Duration::from_secs(3), || {
        let addr = primary.addr;
        let cid = cid1_str.clone();
        async move {
            let mut c = Client::connect(addr).await;
            let list = as_str(&c.cmd(&["CLIENT", "LIST", "ID", &cid]).await);
            list.contains("flags=b")
        }
    })
    .await;

    // CLIENT UNBLOCK <id> TIMEOUT returns real ACK count (1, not 0).
    assert_eq!(pc2.cmd(&["CLIENT", "UNBLOCK", &cid1_str, "TIMEOUT"]).await, Resp::Integer(1));
    let (mut pc1, reply) = wait_task.await.unwrap();
    assert_eq!(reply, Resp::Integer(1));

    // CLIENT UNBLOCK <id> ERROR returns -UNBLOCKED error.
    let wait_task2 = tokio::spawn(async move {
        let reply = pc1.cmd(&["WAIT", "2", "0"]).await;
        (pc1, reply)
    });
    wait_until(Duration::from_secs(3), || {
        let addr = primary.addr;
        let cid = cid1_str.clone();
        async move {
            let mut c = Client::connect(addr).await;
            let list = as_str(&c.cmd(&["CLIENT", "LIST", "ID", &cid]).await);
            list.contains("flags=b")
        }
    })
    .await;
    assert_eq!(pc2.cmd(&["CLIENT", "UNBLOCK", &cid1_str, "ERROR"]).await, Resp::Integer(1));
    let (_pc1, reply2) = wait_task2.await.unwrap();
    assert!(
        matches!(&reply2, Resp::Error(e) if e.starts_with(b"UNBLOCKED")),
        "expected UNBLOCKED error, got {reply2:?}"
    );

    replica.shutdown().await;
    primary.shutdown().await;
}
