//! End-to-end integration tests for Primary -> Replica replication.

use bytes::{Buf, Bytes, BytesMut};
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
    // Inside MULTI/EXEC, writes are rejected at queue time with READONLY so
    // EXEC aborts with EXECABORT (matching Redis).
    assert_eq!(rc.cmd(&["MULTI"]).await, Resp::ok());
    assert_eq!(rc.cmd(&["GET", "k"]).await, Resp::simple("QUEUED"));
    assert_eq!(
        rc.cmd(&["SET", "k", "tx_write"]).await,
        Resp::error("READONLY You can't write against a read only replica.")
    );
    assert!(
        matches!(rc.cmd(&["EXEC"]).await, Resp::Error(ref e) if e.starts_with(b"EXECABORT")),
        "expected EXECABORT after READONLY queue error"
    );

    // Read-only EVAL/FCALL succeed on a read-only replica; writes inside them get READONLY.
    assert_eq!(
        rc.cmd(&["EVAL", "return redis.call('GET', KEYS[1])", "1", "k"]).await,
        Resp::bulk("from_primary")
    );
    let lua_write_err = rc
        .cmd(&["EVAL", "return redis.call('SET', KEYS[1], 'nope')", "1", "k"])
        .await;
    assert!(
        matches!(&lua_write_err, Resp::Error(e) if String::from_utf8_lossy(e).contains("READONLY")),
        "expected READONLY from write inside EVAL on replica, got {lua_write_err:?}"
    );
    let lib = "#!lua name=rolib\n\
               redis.register_function('ro_get', function(keys, args) return redis.call('GET', keys[1]) end)\n\
               redis.register_function('ro_set', function(keys, args) return redis.call('SET', keys[1], args[1]) end)";
    assert_eq!(pc.cmd(&["FUNCTION", "LOAD", lib]).await, Resp::bulk("rolib"));
    assert_eq!(pc.cmd(&["WAIT", "1", "5000"]).await, Resp::Integer(1));
    assert_eq!(
        rc.cmd(&["FCALL", "ro_get", "1", "k"]).await,
        Resp::bulk("from_primary")
    );
    let fcall_write_err = rc.cmd(&["FCALL", "ro_set", "1", "k", "nope"]).await;
    assert!(
        matches!(&fcall_write_err, Resp::Error(e) if String::from_utf8_lossy(e).contains("READONLY")),
        "expected READONLY from write inside FCALL on replica, got {fcall_write_err:?}"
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
    raw.write_all(b"*3\r\n$8\r\nREPLCONF\r\n$4\r\ncapa\r\n$13\r\ncachyon-snap1\r\n*1\r\n$4\r\nSYNC\r\n")
        .await
        .unwrap();

    // Read `+OK\r\n`, `$CACHYON-STREAM\r\n`, then `$<len>\r\n<chunk>` ... `$0\r\n`.
    let mut buf = BytesMut::with_capacity(4096);
    let ok_line = read_crlf_line(&mut raw, &mut buf).await;
    assert_eq!(ok_line, b"+OK");
    let hdr_line = read_crlf_line(&mut raw, &mut buf).await;
    assert_eq!(hdr_line, b"$CACHYON-STREAM");
    let mut snapshot = Vec::new();
    loop {
        let len_line = read_crlf_line(&mut raw, &mut buf).await;
        assert_eq!(len_line[0], b'$');
        let n: usize = std::str::from_utf8(&len_line[1..]).unwrap().parse().unwrap();
        if n == 0 {
            break;
        }
        while buf.len() < n {
            let r = raw.read_buf(&mut buf).await.unwrap();
            assert!(r > 0);
        }
        snapshot.extend_from_slice(&buf.split_to(n));
    }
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
    raw.write_all(
        b"*3\r\n$8\r\nREPLCONF\r\n$4\r\ncapa\r\n$13\r\ncachyon-snap1\r\n*3\r\n$5\r\nPSYNC\r\n$1\r\n?\r\n$2\r\n-1\r\n",
    )
    .await
    .unwrap();

    // Drain `+OK\r\n`, `+FULLRESYNC ...\r\n`, and `$CACHYON-STREAM\r\n` chunks.
    let mut buf = BytesMut::with_capacity(4096);
    assert_eq!(read_crlf_line(&mut raw, &mut buf).await, b"+OK");
    let full = read_crlf_line(&mut raw, &mut buf).await;
    assert!(full.starts_with(b"+FULLRESYNC "));
    assert_eq!(read_crlf_line(&mut raw, &mut buf).await, b"$CACHYON-STREAM");
    loop {
        let len_line = read_crlf_line(&mut raw, &mut buf).await;
        assert_eq!(len_line[0], b'$');
        let n: usize = std::str::from_utf8(&len_line[1..]).unwrap().parse().unwrap();
        if n == 0 {
            break;
        }
        while buf.len() < n {
            let r = raw.read_buf(&mut buf).await.unwrap();
            assert!(r > 0);
        }
        buf.advance(n);
    }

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

async fn read_crlf_line(stream: &mut TcpStream, buf: &mut BytesMut) -> Vec<u8> {
    loop {
        if let Some(pos) = buf.windows(2).position(|w| w == b"\r\n") {
            let line = buf[..pos].to_vec();
            buf.advance(pos + 2);
            return line;
        }
        let n = tokio::time::timeout(Duration::from_secs(5), stream.read_buf(buf))
            .await
            .expect("timed out reading CRLF line")
            .unwrap();
        assert!(n > 0, "unexpected EOF reading CRLF line");
    }
}

#[tokio::test]
async fn chained_replica_promotion_preserves_offsets_and_replicates_ttl_and_functions() {
    let a = TestNode::start(Options::default()).await;
    let b = TestNode::start_journaled("chain-b", Options::default()).await;
    let c = TestNode::start(Options::default()).await;
    let mut ca = a.client().await;
    let mut cb = b.client().await;
    let mut cc = c.client().await;

    assert_eq!(
        cb.cmd(&["REPLICAOF", "127.0.0.1", &a.addr.port().to_string()]).await,
        Resp::ok()
    );
    wait_link_up(&mut cb).await;
    assert_eq!(
        cc.cmd(&["REPLICAOF", "127.0.0.1", &b.addr.port().to_string()]).await,
        Resp::ok()
    );
    wait_link_up(&mut cc).await;

    // WAIT / WAITAOF on a replica must return an error like Redis and never perturb offsets.
    assert!(
        matches!(cb.cmd(&["WAIT", "1", "50"]).await, Resp::Error(ref e) if String::from_utf8_lossy(e).contains("replica")),
        "WAIT on replica must error"
    );
    assert!(
        matches!(cb.cmd(&["WAITAOF", "1", "1", "50"]).await, Resp::Error(ref e) if String::from_utf8_lossy(e).contains("replica")),
        "WAITAOF on replica must error"
    );

    // Replicate key + EXPIRE + FUNCTION LOAD through A -> B -> C.
    assert_eq!(ca.cmd(&["SET", "t", "v"]).await, Resp::ok());
    assert_eq!(ca.cmd(&["EXPIRE", "t", "1000"]).await, Resp::Integer(1));
    let lib = "#!lua name=chainlib\nredis.register_function('chainf', function(keys, args) return 42 end)";
    assert_eq!(ca.cmd(&["FUNCTION", "LOAD", lib]).await, Resp::bulk("chainlib"));
    assert_eq!(ca.cmd(&["SET", "sentinel", "1"]).await, Resp::ok());

    wait_until(Duration::from_secs(5), || {
        let addr = c.addr;
        async move { Client::connect(addr).await.cmd(&["GET", "sentinel"]).await == Resp::bulk("1") }
    })
    .await;

    let ttl_c = cc.cmd(&["TTL", "t"]).await;
    assert!(
        matches!(ttl_c, Resp::Integer(secs) if secs > 500),
        "C lost TTL: {ttl_c:?}"
    );
    assert_eq!(
        cc.cmd(&["FCALL", "chainf", "0"]).await,
        Resp::Integer(42),
        "C lost function library"
    );

    // B's master_repl_offset and slave_repl_offset must remain strictly identical.
    let info_b = as_str(&cb.cmd(&["INFO", "replication"]).await);
    assert_eq!(
        info_field(&info_b, "master_repl_offset"),
        info_field(&info_b, "slave_repl_offset"),
        "B offsets diverged: {info_b}"
    );

    // Promote B while C is attached, then write a value containing an embedded RESP command.
    assert_eq!(cb.cmd(&["REPLICAOF", "NO", "ONE"]).await, Resp::ok());
    let mut payload = "z".repeat(26);
    payload.push_str("*3\r\n$3\r\nSET\r\n$6\r\nhacked\r\n$3\r\nyes\r\n");
    payload.push_str("PING");
    assert_eq!(cb.cmd(&["SET", "x", &payload]).await, Resp::ok());
    assert_eq!(cb.cmd(&["WAIT", "1", "5000"]).await, Resp::Integer(1));

    assert_eq!(cc.cmd(&["GET", "hacked"]).await, Resp::Null);
    assert_eq!(cc.cmd(&["GET", "x"]).await, Resp::bulk(payload));

    c.shutdown().await;
    b.shutdown().await;
    a.shutdown().await;
}

#[tokio::test]
async fn psync2_sibling_failover_continues_without_full_resync() {
    let a = TestNode::start(Options::default()).await;
    let b = TestNode::start(Options::default()).await;
    let c = TestNode::start(Options::default()).await;
    let mut ca = a.client().await;
    let mut cb = b.client().await;
    let mut cc = c.client().await;

    let a_port = a.addr.port().to_string();
    assert_eq!(cb.cmd(&["REPLICAOF", "127.0.0.1", &a_port]).await, Resp::ok());
    assert_eq!(cc.cmd(&["REPLICAOF", "127.0.0.1", &a_port]).await, Resp::ok());
    wait_link_up(&mut cb).await;
    wait_link_up(&mut cc).await;

    assert_eq!(ca.cmd(&["SET", "shared", "from_a"]).await, Resp::ok());
    assert_eq!(ca.cmd(&["WAIT", "2", "5000"]).await, Resp::Integer(2));

    // Promote B and accept writes on B before C switches over.
    assert_eq!(cb.cmd(&["REPLICAOF", "NO", "ONE"]).await, Resp::ok());
    assert_eq!(cb.cmd(&["SET", "post_failover", "from_b"]).await, Resp::ok());

    // Switch C from A to newly promoted B -> must partial-resync via replid2 (+CONTINUE).
    let b_port = b.addr.port().to_string();
    assert_eq!(cc.cmd(&["REPLICAOF", "127.0.0.1", &b_port]).await, Resp::ok());
    wait_link_up(&mut cc).await;
    assert_eq!(cb.cmd(&["WAIT", "1", "5000"]).await, Resp::Integer(1));

    assert_eq!(b.engine.replication().partial_sync_count(), 1);
    assert_eq!(b.engine.replication().full_sync_count(), 0);
    assert_eq!(cc.cmd(&["GET", "shared"]).await, Resp::bulk("from_a"));
    assert_eq!(cc.cmd(&["GET", "post_failover"]).await, Resp::bulk("from_b"));

    c.shutdown().await;
    b.shutdown().await;
    a.shutdown().await;
}

#[tokio::test]
async fn replica_lazy_expiry_does_not_delete_before_primary_ttl_extension() {
    let primary = TestNode::start(Options {
        requirepass: Some("pw".into()),
        ..Options::default()
    })
    .await;
    let replica = TestNode::start(Options {
        masterauth: Some("pw".into()),
        ..Options::default()
    })
    .await;
    let mut pc = primary.client().await;
    assert_eq!(pc.cmd(&["AUTH", "pw"]).await, Resp::ok());
    let mut rc = replica.client().await;
    let port = primary.addr.port().to_string();
    assert_eq!(rc.cmd(&["REPLICAOF", "127.0.0.1", &port]).await, Resp::ok());
    wait_link_up(&mut rc).await;

    assert_eq!(pc.cmd(&["SET", "sess", "v", "PX", "400"]).await, Resp::ok());
    assert_eq!(pc.cmd(&["WAIT", "1", "5000"]).await, Resp::Integer(1));

    // Partition replica, then extend TTL on primary (sliding session).
    assert_eq!(rc.cmd(&["CONFIG", "SET", "masterauth", "wrong"]).await, Resp::ok());
    let _ = pc.cmd(&["CLIENT", "KILL", "TYPE", "replica"]).await;
    assert_eq!(pc.cmd(&["PEXPIRE", "sess", "100000"]).await, Resp::Integer(1));
    tokio::time::sleep(Duration::from_millis(550)).await;

    // Replica read past old TTL returns Null (logically expired) WITHOUT deleting the key.
    assert_eq!(rc.cmd(&["GET", "sess"]).await, Resp::Null);

    // Heal partition: partial resync delivers PEXPIREAT and key is live again on replica.
    assert_eq!(rc.cmd(&["CONFIG", "SET", "masterauth", "pw"]).await, Resp::ok());
    wait_link_up(&mut rc).await;
    assert_eq!(pc.cmd(&["WAIT", "1", "5000"]).await, Resp::Integer(1));
    assert_eq!(primary.engine.replication().partial_sync_count(), 1);
    assert_eq!(rc.cmd(&["GET", "sess"]).await, Resp::bulk("v"));

    replica.shutdown().await;
    primary.shutdown().await;
}

#[tokio::test]
async fn replica_ignores_maxmemory_for_replicated_writes() {
    let primary = TestNode::start(Options::default()).await;
    let replica = TestNode::start(Options::default()).await;
    let mut pc = primary.client().await;
    let mut rc = replica.client().await;

    assert_eq!(rc.cmd(&["CONFIG", "SET", "maxmemory", "100kb"]).await, Resp::ok());
    let port = primary.addr.port().to_string();
    assert_eq!(rc.cmd(&["REPLICAOF", "127.0.0.1", &port]).await, Resp::ok());
    wait_link_up(&mut rc).await;

    let big = "x".repeat(1024);
    for i in 0..400 {
        assert_eq!(pc.cmd(&["SET", &format!("k{i}"), &big]).await, Resp::ok());
    }
    assert_eq!(pc.cmd(&["WAIT", "1", "5000"]).await, Resp::Integer(1));
    assert_eq!(pc.cmd(&["DBSIZE"]).await, Resp::Integer(400));
    assert_eq!(rc.cmd(&["DBSIZE"]).await, Resp::Integer(400));

    replica.shutdown().await;
    primary.shutdown().await;
}

#[tokio::test]
async fn rejects_non_cachyon_replica_and_detects_redis_rdb_primary() {
    // 1. Primary rejects PSYNC/SYNC without `REPLCONF capa cachyon-snap1`.
    let primary = TestNode::start(Options::default()).await;
    let mut raw = TcpStream::connect(primary.addr).await.unwrap();
    raw.write_all(b"*3\r\n$5\r\nPSYNC\r\n$1\r\n?\r\n$2\r\n-1\r\n")
        .await
        .unwrap();
    let mut buf = BytesMut::with_capacity(512);
    let reply = read_crlf_line(&mut raw, &mut buf).await;
    let text = String::from_utf8_lossy(&reply);
    assert!(
        text.starts_with("-ERR") && text.contains("cachyon-snap1"),
        "expected incompatible replica error, got: {text}"
    );
    raw.write_all(b"*1\r\n$4\r\nSYNC\r\n").await.unwrap();
    let sync_reply = read_crlf_line(&mut raw, &mut buf).await;
    assert!(
        String::from_utf8_lossy(&sync_reply).starts_with("-ERR"),
        "expected SYNC error without capability"
    );
    assert_eq!(primary.engine.replication().full_sync_count(), 0);
    drop(raw);

    // 2. Replica with `capa cachyon-snap1` stays `state=send_bulk` until first ACK.
    let mut raw2 = TcpStream::connect(primary.addr).await.unwrap();
    raw2.write_all(
        b"*3\r\n$8\r\nREPLCONF\r\n$4\r\ncapa\r\n$13\r\ncachyon-snap1\r\n*3\r\n$5\r\nPSYNC\r\n$1\r\n?\r\n$2\r\n-1\r\n",
    )
    .await
    .unwrap();
    let mut buf2 = BytesMut::with_capacity(4096);
    assert_eq!(read_crlf_line(&mut raw2, &mut buf2).await, b"+OK");
    assert!(read_crlf_line(&mut raw2, &mut buf2).await.starts_with(b"+FULLRESYNC "));
    assert_eq!(read_crlf_line(&mut raw2, &mut buf2).await, b"$CACHYON-STREAM");
    loop {
        let l = read_crlf_line(&mut raw2, &mut buf2).await;
        let n: usize = std::str::from_utf8(&l[1..]).unwrap().parse().unwrap();
        if n == 0 {
            break;
        }
        while buf2.len() < n {
            assert!(raw2.read_buf(&mut buf2).await.unwrap() > 0);
        }
        buf2.advance(n);
    }
    let mut pc = primary.client().await;
    let info_before_ack = as_str(&pc.cmd(&["INFO", "replication"]).await);
    assert!(
        info_before_ack.contains("state=send_bulk"),
        "replica must remain send_bulk before first ACK: {info_before_ack}"
    );
    raw2.write_all(b"*3\r\n$8\r\nREPLCONF\r\n$3\r\nACK\r\n$1\r\n0\r\n")
        .await
        .unwrap();
    wait_until(Duration::from_secs(3), || {
        let addr = primary.addr;
        async move {
            as_str(&Client::connect(addr).await.cmd(&["INFO", "replication"]).await)
                .contains("state=online")
        }
    })
    .await;
    drop(raw2);
    primary.shutdown().await;

    // 3. Cachyon replica detects real Redis RDB (`REDIS` magic) and reports reason in INFO.
    let fake_redis = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let fake_port = fake_redis.local_addr().unwrap().port();
    let fake_task = tokio::spawn(async move {
        let (mut sock, _) = fake_redis.accept().await.unwrap();
        let mut rbuf = [0u8; 1024];
        // PING -> +PONG, REPLCONF x3 -> +OK, PSYNC -> +FULLRESYNC + REDIS RDB
        for reply in [
            b"+PONG\r\n".as_slice(),
            b"+OK\r\n",
            b"+OK\r\n",
            b"+OK\r\n",
            b"+FULLRESYNC 0123456789abcdef0123456789abcdef01234567 0\r\n$12\r\nREDIS0011xxx",
        ] {
            let _ = sock.read(&mut rbuf).await;
            let _ = sock.write_all(reply).await;
        }
        tokio::time::sleep(Duration::from_secs(2)).await;
    });

    let replica = TestNode::start(Options::default()).await;
    let mut rc = replica.client().await;
    assert_eq!(
        rc.cmd(&["REPLICAOF", "127.0.0.1", &fake_port.to_string()]).await,
        Resp::ok()
    );
    wait_until(Duration::from_secs(3), || {
        let addr = replica.addr;
        async move {
            let info = as_str(&Client::connect(addr).await.cmd(&["INFO", "replication"]).await);
            info_field(&info, "master_link_down_reason")
                .is_some_and(|r| r.contains("REDIS magic"))
        }
    })
    .await;
    replica.shutdown().await;
    fake_task.abort();
}

#[tokio::test]
async fn blmove_served_write_covered_by_wait() {
    let primary = TestNode::start(Options::default()).await;
    let replica = TestNode::start(Options::default()).await;
    let mut pc1 = primary.client().await;
    let mut pc2 = primary.client().await;
    let mut rc = replica.client().await;

    assert_eq!(
        rc.cmd(&["REPLICAOF", "127.0.0.1", &primary.addr.port().to_string()]).await,
        Resp::ok()
    );
    wait_link_up(&mut rc).await;

    // Client 1 blocks on BLMOVE, then immediately runs WAIT 1 5000 upon waking.
    let waiter = tokio::spawn(async move {
        let popped = pc1
            .cmd(&["BLMOVE", "src", "dst", "LEFT", "RIGHT", "5"])
            .await;
        let waited = pc1.cmd(&["WAIT", "1", "5000"]).await;
        (popped, waited)
    });

    wait_until(Duration::from_secs(3), || {
        let addr = primary.addr;
        async move {
            as_str(&Client::connect(addr).await.cmd(&["CLIENT", "LIST"]).await)
                .contains("flags=b")
        }
    })
    .await;

    assert_eq!(pc2.cmd(&["LPUSH", "src", "item"]).await, Resp::Integer(1));
    let (popped, waited) = waiter.await.unwrap();
    assert_eq!(popped, Resp::bulk("item"));
    assert_eq!(waited, Resp::Integer(1));

    // Replica must already reflect the BLMOVE (src empty, dst contains item).
    assert_eq!(rc.cmd(&["LRANGE", "src", "0", "-1"]).await, Resp::Array(vec![]));
    assert_eq!(
        rc.cmd(&["LRANGE", "dst", "0", "-1"]).await,
        Resp::Array(vec![Resp::bulk("item")])
    );

    replica.shutdown().await;
    primary.shutdown().await;
}

#[tokio::test]
async fn full_sync_sync_buffer_handles_writes_exceeding_backlog_size() {
    let primary = TestNode::start(Options::default()).await;
    let replica = TestNode::start(Options::default()).await;
    let mut pc = primary.client().await;
    let mut rc = replica.client().await;

    // Tiny 256-byte backlog, plus seed data so full sync does real work while
    // concurrent writes far exceed the 256-byte backlog ring.
    assert_eq!(pc.cmd(&["CONFIG", "SET", "repl-backlog-size", "256"]).await, Resp::ok());
    for i in 0..200 {
        assert_eq!(
            pc.cmd(&["SET", &format!("seed:{i}"), &"v".repeat(128)]).await,
            Resp::ok()
        );
    }

    let p_addr = primary.addr;
    let writer = tokio::spawn(async move {
        let mut c = Client::connect(p_addr).await;
        for i in 0..200 {
            assert_eq!(
                c.cmd(&["SET", &format!("live:{i}"), &"w".repeat(128)]).await,
                Resp::ok()
            );
        }
    });

    assert_eq!(
        rc.cmd(&["REPLICAOF", "127.0.0.1", &primary.addr.port().to_string()]).await,
        Resp::ok()
    );
    writer.await.unwrap();
    wait_link_up(&mut rc).await;
    assert_eq!(pc.cmd(&["WAIT", "1", "5000"]).await, Resp::Integer(1));
    assert_eq!(rc.cmd(&["DBSIZE"]).await, Resp::Integer(400));

    replica.shutdown().await;
    primary.shutdown().await;
}

#[tokio::test]
async fn keepalive_ping_and_repl_timeout_drop_dead_replica_and_half_open_master() {
    // 1. Primary drops a replica that never ACKs within repl-timeout.
    let primary = TestNode::start(Options::default()).await;
    let mut pc = primary.client().await;
    assert_eq!(pc.cmd(&["CONFIG", "SET", "repl-timeout", "1"]).await, Resp::ok());
    let mut silent_replica = TcpStream::connect(primary.addr).await.unwrap();
    silent_replica
        .write_all(
            b"*3\r\n$8\r\nREPLCONF\r\n$4\r\ncapa\r\n$13\r\ncachyon-snap1\r\n*3\r\n$5\r\nPSYNC\r\n$1\r\n?\r\n$2\r\n-1\r\n",
        )
        .await
        .unwrap();
    let mut buf = BytesMut::with_capacity(4096);
    assert_eq!(read_crlf_line(&mut silent_replica, &mut buf).await, b"+OK");
    assert!(read_crlf_line(&mut silent_replica, &mut buf).await.starts_with(b"+FULLRESYNC "));
    assert_eq!(read_crlf_line(&mut silent_replica, &mut buf).await, b"$CACHYON-STREAM");
    loop {
        let l = read_crlf_line(&mut silent_replica, &mut buf).await;
        let n: usize = std::str::from_utf8(&l[1..]).unwrap().parse().unwrap();
        if n == 0 {
            break;
        }
        while buf.len() < n {
            assert!(silent_replica.read_buf(&mut buf).await.unwrap() > 0);
        }
        buf.advance(n);
    }
    wait_until(Duration::from_secs(4), || {
        let addr = primary.addr;
        async move {
            let info = as_str(&Client::connect(addr).await.cmd(&["INFO", "replication"]).await);
            info_field(&info, "connected_slaves").as_deref() == Some("0")
        }
    })
    .await;
    drop(silent_replica);
    primary.shutdown().await;

    // 2. Replica drops a half-open primary that stops sending data within repl-timeout.
    let fake_primary = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let fake_port = fake_primary.local_addr().unwrap().port();
    let fake_task = tokio::spawn(async move {
        let (mut sock, _) = fake_primary.accept().await.unwrap();
        let mut rbuf = [0u8; 1024];
        let mut snap = Vec::new();
        snap.extend_from_slice(b"+FULLRESYNC 0123456789abcdef0123456789abcdef01234567 0\r\n");
        snap.extend_from_slice(b"$CACHYON-STREAM\r\n");
        let hdr = b"*2\r\n$16\r\nCACHYON-SNAPSHOT\r\n$1\r\n1\r\n";
        snap.extend_from_slice(format!("${}\r\n", hdr.len()).as_bytes());
        snap.extend_from_slice(hdr);
        snap.extend_from_slice(b"$0\r\n");
        for reply in [
            b"+PONG\r\n".as_slice(),
            b"+OK\r\n",
            b"+OK\r\n",
            b"+OK\r\n",
            snap.as_slice(),
        ] {
            let _ = sock.read(&mut rbuf).await;
            let _ = sock.write_all(reply).await;
        }
        // Keep socket open but silent (simulating half-open link).
        tokio::time::sleep(Duration::from_secs(10)).await;
    });

    let replica = TestNode::start(Options::default()).await;
    let mut rc = replica.client().await;
    assert_eq!(rc.cmd(&["CONFIG", "SET", "repl-timeout", "1"]).await, Resp::ok());
    assert_eq!(
        rc.cmd(&["REPLICAOF", "127.0.0.1", &fake_port.to_string()]).await,
        Resp::ok()
    );
    wait_link_up(&mut rc).await;
    // Within ~2s the replica must detect the silent link and mark it down.
    wait_until(Duration::from_secs(4), || {
        let addr = replica.addr;
        async move {
            let info = as_str(&Client::connect(addr).await.cmd(&["INFO", "replication"]).await);
            info_field(&info, "master_link_status").as_deref() == Some("down")
        }
    })
    .await;
    replica.shutdown().await;
    fake_task.abort();
}

#[tokio::test]
async fn publish_and_spublish_replicate_to_replica_subscribers() {
    let primary = TestNode::start(Options::default()).await;
    let replica = TestNode::start(Options::default()).await;
    let mut pc = primary.client().await;
    let mut rc = replica.client().await;
    let mut sub = replica.client().await;

    assert_eq!(
        rc.cmd(&["REPLICAOF", "127.0.0.1", &primary.addr.port().to_string()]).await,
        Resp::ok()
    );
    wait_link_up(&mut rc).await;

    let _ = sub.cmd(&["SUBSCRIBE", "news"]).await;
    let _ = sub.cmd(&["SSUBSCRIBE", "snews"]).await;

    assert_eq!(pc.cmd(&["PUBLISH", "news", "hello"]).await, Resp::Integer(0));
    assert_eq!(pc.cmd(&["SPUBLISH", "snews", "world"]).await, Resp::Integer(0));
    assert_eq!(
        pc.cmd(&["EVAL", "return redis.call('PUBLISH', 'news', 'from_lua')", "0"])
            .await,
        Resp::Integer(0)
    );

    assert_eq!(
        sub.read_reply().await,
        Resp::Array(vec![
            Resp::bulk("message"),
            Resp::bulk("news"),
            Resp::bulk("hello"),
        ])
    );
    assert_eq!(
        sub.read_reply().await,
        Resp::Array(vec![
            Resp::bulk("smessage"),
            Resp::bulk("snews"),
            Resp::bulk("world"),
        ])
    );
    assert_eq!(
        sub.read_reply().await,
        Resp::Array(vec![
            Resp::bulk("message"),
            Resp::bulk("news"),
            Resp::bulk("from_lua"),
        ])
    );

    replica.shutdown().await;
    primary.shutdown().await;
}

#[tokio::test]
async fn replconf_getack_from_normal_client_is_ignored() {
    let primary = TestNode::start(Options::default()).await;
    let mut c = primary.client().await;
    // Send REPLCONF GETACK * pipelined with PING: GETACK emits no reply, so the
    // first reply read must be PONG.
    c.stream
        .write_all(b"*3\r\n$8\r\nREPLCONF\r\n$6\r\nGETACK\r\n$1\r\n*\r\n*1\r\n$4\r\nPING\r\n")
        .await
        .unwrap();
    assert_eq!(c.read_reply().await, Resp::simple("PONG"));
    primary.shutdown().await;
}

#[tokio::test]
async fn replica_appendfsync_always_batches_durability_without_blocking() {
    let dir = std::env::temp_dir().join(format!(
        "cachyon-repl-always-{}-{}",
        std::process::id(),
        rand::random::<u32>()
    ));
    let _ = std::fs::remove_dir_all(&dir);
    let mut rep_engine = Engine::new(Store::new(4));
    let (journal, _) = Journal::open(&rep_engine, &dir, FsyncPolicy::Always, 0).unwrap();
    rep_engine.set_journal(Arc::clone(&journal));
    let replica = TestNode::start_with_engine(
        Arc::new(rep_engine),
        Options::default(),
        Some(journal),
        Some(dir),
    )
    .await;
    let primary = TestNode::start(Options::default()).await;
    let mut pc = primary.client().await;
    let mut rc = replica.client().await;

    assert_eq!(
        rc.cmd(&["REPLICAOF", "127.0.0.1", &primary.addr.port().to_string()]).await,
        Resp::ok()
    );
    wait_link_up(&mut rc).await;

    for i in 0..50 {
        assert_eq!(pc.cmd(&["SET", &format!("a:{i}"), "ok"]).await, Resp::ok());
    }
    assert_eq!(pc.cmd(&["WAIT", "1", "5000"]).await, Resp::Integer(1));
    assert_eq!(rc.cmd(&["DBSIZE"]).await, Resp::Integer(50));

    replica.shutdown().await;
    primary.shutdown().await;
}

#[tokio::test]
async fn single_shard_large_dataset_and_small_frames_full_resync() {
    // Seed an ~83 MB single-shard dataset (80,000 x 1 KiB values) exceeding the
    // 64 MiB per-frame cap if unchunked, and verify chunked `$CACHYON-STREAM`
    // replicates it cleanly to a replica with zero frame-cap failure.
    let engine = Arc::new(Engine::new(Store::new(1)));
    {
        let store = engine.store();
        let val = vec![b'x'; 1024];
        let mut shard = store.lock_shard(0);
        for i in 0..80_000usize {
            let key = format!("big:{i}");
            shard.set_string(key.as_bytes(), &val, None);
        }
    }
    let primary = TestNode::start_with_engine(engine, Options::default(), None, None).await;
    let replica = TestNode::start(Options::default()).await;
    let mut pc = primary.client().await;
    let mut rc = replica.client().await;

    assert_eq!(
        rc.cmd(&["REPLICAOF", "127.0.0.1", &primary.addr.port().to_string()]).await,
        Resp::ok()
    );
    wait_until(Duration::from_secs(30), || {
        let addr = replica.addr;
        async move {
            let info = as_str(&Client::connect(addr).await.cmd(&["INFO", "replication"]).await);
            info_field(&info, "master_link_status").as_deref() == Some("up")
        }
    })
    .await;
    assert_eq!(pc.cmd(&["DBSIZE"]).await, Resp::Integer(80_000));
    assert_eq!(rc.cmd(&["DBSIZE"]).await, Resp::Integer(80_000));
    assert_eq!(rc.cmd(&["GET", "big:0"]).await, Resp::bulk("x".repeat(1024)));
    assert_eq!(rc.cmd(&["GET", "big:79999"]).await, Resp::bulk("x".repeat(1024)));

    // Also verify explicit small frame splitting (4 KiB frames).
    let replica2 = TestNode::start(Options::default()).await;
    primary.engine.replication().set_snapshot_frame_bytes(4096);
    let mut rc2 = replica2.client().await;
    let mut pc2 = primary.client().await;
    assert_eq!(pc2.cmd(&["FLUSHALL"]).await, Resp::ok());
    for i in 0..200 {
        assert_eq!(
            pc2.cmd(&["SET", &format!("sf:{i}"), &"y".repeat(256)]).await,
            Resp::ok()
        );
    }
    assert_eq!(
        rc2.cmd(&["REPLICAOF", "127.0.0.1", &primary.addr.port().to_string()]).await,
        Resp::ok()
    );
    wait_link_up(&mut rc2).await;
    assert_eq!(rc2.cmd(&["DBSIZE"]).await, Resp::Integer(200));

    replica2.shutdown().await;
    replica.shutdown().await;
    primary.shutdown().await;
}

#[tokio::test]
async fn chained_full_sync_preserves_upstream_stream_db() {
    let a = TestNode::start(Options::default()).await;
    let b = TestNode::start(Options::default()).await;
    let c = TestNode::start(Options::default()).await;
    let mut ca = a.client().await;
    let mut cb = b.client().await;
    let mut cc = c.client().await;

    assert_eq!(
        cb.cmd(&["REPLICAOF", "127.0.0.1", &a.addr.port().to_string()]).await,
        Resp::ok()
    );
    wait_link_up(&mut cb).await;

    assert_eq!(ca.cmd(&["SELECT", "3"]).await, Resp::ok());
    assert_eq!(ca.cmd(&["SET", "x", "1"]).await, Resp::ok());
    assert_eq!(ca.cmd(&["WAIT", "1", "5000"]).await, Resp::Integer(1));

    // C full-syncs from B while A's active stream DB is 3 (no fresh SELECT emitted).
    assert_eq!(
        cc.cmd(&["REPLICAOF", "127.0.0.1", &b.addr.port().to_string()]).await,
        Resp::ok()
    );
    wait_link_up(&mut cc).await;

    assert_eq!(ca.cmd(&["SET", "y", "2"]).await, Resp::ok());
    assert_eq!(ca.cmd(&["WAIT", "1", "5000"]).await, Resp::Integer(1));
    wait_until(Duration::from_secs(5), || {
        let addr = c.addr;
        async move {
            let mut client = Client::connect(addr).await;
            let _ = client.cmd(&["SELECT", "3"]).await;
            client.cmd(&["GET", "y"]).await == Resp::bulk("2")
        }
    })
    .await;

    assert_eq!(cc.cmd(&["GET", "y"]).await, Resp::Null);
    assert_eq!(cc.cmd(&["SELECT", "3"]).await, Resp::ok());
    assert_eq!(cc.cmd(&["GET", "x"]).await, Resp::bulk("1"));
    assert_eq!(cc.cmd(&["GET", "y"]).await, Resp::bulk("2"));

    c.shutdown().await;
    b.shutdown().await;
    a.shutdown().await;
}

#[tokio::test]
async fn publish_inside_multi_and_lua_arrives_after_keyspace_writes_on_replica() {
    let primary = TestNode::start(Options::default()).await;
    let replica = TestNode::start(Options::default()).await;
    let mut pc = primary.client().await;
    let mut rc = replica.client().await;
    let mut sub = replica.client().await;

    assert_eq!(
        rc.cmd(&["REPLICAOF", "127.0.0.1", &primary.addr.port().to_string()]).await,
        Resp::ok()
    );
    wait_link_up(&mut rc).await;

    let _ = sub.cmd(&["SUBSCRIBE", "ord"]).await;

    // 1. MULTI; SET; PUBLISH; EXEC -> subscriber on replica must observe the SET already applied.
    assert_eq!(pc.cmd(&["MULTI"]).await, Resp::ok());
    assert_eq!(pc.cmd(&["SET", "ord:tx", "ready"]).await, Resp::simple("QUEUED"));
    assert_eq!(
        pc.cmd(&["PUBLISH", "ord", "tx_done"]).await,
        Resp::simple("QUEUED")
    );
    assert_eq!(
        pc.cmd(&["EXEC"]).await,
        Resp::Array(vec![Resp::ok(), Resp::Integer(0)])
    );
    assert_eq!(
        sub.read_reply().await,
        Resp::Array(vec![
            Resp::bulk("message"),
            Resp::bulk("ord"),
            Resp::bulk("tx_done"),
        ])
    );
    assert_eq!(rc.cmd(&["GET", "ord:tx"]).await, Resp::bulk("ready"));

    // 2. Lua script SET + PUBLISH -> subscriber on replica must observe the SET already applied.
    assert_eq!(
        pc.cmd(&[
            "EVAL",
            "redis.call('SET', 'ord:lua', 'ready'); return redis.call('PUBLISH', 'ord', 'lua_done')",
            "0",
        ])
        .await,
        Resp::Integer(0)
    );
    assert_eq!(
        sub.read_reply().await,
        Resp::Array(vec![
            Resp::bulk("message"),
            Resp::bulk("ord"),
            Resp::bulk("lua_done"),
        ])
    );
    assert_eq!(rc.cmd(&["GET", "ord:lua"]).await, Resp::bulk("ready"));

    // 3. Assert exact raw wire order on the primary's replication stream for
    //    both MULTI/EXEC and Lua (SET must strictly precede PUBLISH inside MULTI..EXEC).
    let mut raw = TcpStream::connect(primary.addr).await.unwrap();
    raw.write_all(
        b"*3\r\n$8\r\nREPLCONF\r\n$4\r\ncapa\r\n$13\r\ncachyon-snap1\r\n*3\r\n$5\r\nPSYNC\r\n$1\r\n?\r\n$2\r\n-1\r\n",
    )
    .await
    .unwrap();
    let mut buf = BytesMut::with_capacity(8192);
    assert_eq!(read_crlf_line(&mut raw, &mut buf).await, b"+OK");
    assert!(read_crlf_line(&mut raw, &mut buf).await.starts_with(b"+FULLRESYNC "));
    assert_eq!(read_crlf_line(&mut raw, &mut buf).await, b"$CACHYON-STREAM");
    loop {
        let l = read_crlf_line(&mut raw, &mut buf).await;
        let n: usize = std::str::from_utf8(&l[1..]).unwrap().parse().unwrap();
        if n == 0 {
            break;
        }
        while buf.len() < n {
            assert!(raw.read_buf(&mut buf).await.unwrap() > 0);
        }
        buf.advance(n);
    }

    assert_eq!(pc.cmd(&["MULTI"]).await, Resp::ok());
    assert_eq!(pc.cmd(&["SET", "kmulti", "v"]).await, Resp::simple("QUEUED"));
    assert_eq!(pc.cmd(&["PUBLISH", "chmulti", "m"]).await, Resp::simple("QUEUED"));
    assert_eq!(
        pc.cmd(&["EXEC"]).await,
        Resp::Array(vec![Resp::ok(), Resp::Integer(0)])
    );
    assert_eq!(
        pc.cmd(&[
            "EVAL",
            "redis.call('SET', 'klua', 'v'); return redis.call('PUBLISH', 'chlua', 'm')",
            "0",
        ])
        .await,
        Resp::Integer(0)
    );

    let deadline = Instant::now() + Duration::from_secs(3);
    while !buf.windows(b"chlua".len()).any(|w| w == b"chlua")
        || !buf.windows(b"EXEC".len()).skip(1).any(|w| w == b"EXEC")
    {
        assert!(Instant::now() < deadline, "did not receive raw stream commands");
        let n = tokio::time::timeout(Duration::from_secs(2), raw.read_buf(&mut buf))
            .await
            .unwrap()
            .unwrap();
        assert!(n > 0);
    }
    let stream_text = String::from_utf8_lossy(&buf);
    let multi_pos = stream_text.find("MULTI").expect("missing MULTI");
    let kmulti_pos = stream_text.find("kmulti").expect("missing kmulti");
    let chmulti_pos = stream_text.find("chmulti").expect("missing chmulti");
    let exec_pos = stream_text.find("EXEC").expect("missing EXEC");
    assert!(
        multi_pos < kmulti_pos && kmulti_pos < chmulti_pos && chmulti_pos < exec_pos,
        "wrong MULTI/EXEC stream order: {stream_text:?}"
    );
    let klua_pos = stream_text.find("klua").expect("missing klua");
    let chlua_pos = stream_text.find("chlua").expect("missing chlua");
    assert!(
        exec_pos < klua_pos && klua_pos < chlua_pos,
        "wrong Lua stream order: {stream_text:?}"
    );
    drop(raw);

    replica.shutdown().await;
    primary.shutdown().await;
}

#[tokio::test]
async fn replicaof_no_one_on_standalone_master_is_noop_and_safe_in_exec() {
    let primary = TestNode::start(Options::default()).await;
    let mut pc = primary.client().await;

    assert_eq!(pc.cmd(&["REPLICAOF", "NO", "ONE"]).await, Resp::ok());

    assert_eq!(pc.cmd(&["MULTI"]).await, Resp::ok());
    assert_eq!(pc.cmd(&["SET", "k", "v"]).await, Resp::simple("QUEUED"));
    assert_eq!(
        pc.cmd(&["REPLICAOF", "NO", "ONE"]).await,
        Resp::simple("QUEUED")
    );
    assert_eq!(
        pc.cmd(&["EXEC"]).await,
        Resp::Array(vec![Resp::ok(), Resp::ok()])
    );
    assert_eq!(pc.cmd(&["GET", "k"]).await, Resp::bulk("v"));

    primary.shutdown().await;
}

#[tokio::test]
async fn demoted_primary_partial_resyncs_with_promoted_replica() {
    let a = TestNode::start(Options::default()).await;
    let b = TestNode::start(Options::default()).await;
    let mut ca = a.client().await;
    let mut cb = b.client().await;

    assert_eq!(
        cb.cmd(&["REPLICAOF", "127.0.0.1", &a.addr.port().to_string()]).await,
        Resp::ok()
    );
    wait_link_up(&mut cb).await;

    assert_eq!(ca.cmd(&["SET", "before", "1"]).await, Resp::ok());
    assert_eq!(ca.cmd(&["WAIT", "1", "5000"]).await, Resp::Integer(1));

    // Promote B and accept a new write on B.
    assert_eq!(cb.cmd(&["REPLICAOF", "NO", "ONE"]).await, Resp::ok());
    assert_eq!(cb.cmd(&["SET", "after", "2"]).await, Resp::ok());

    // Demote old primary A to replicate from newly promoted B -> must PSYNC2 CONTINUE.
    assert_eq!(
        ca.cmd(&["REPLICAOF", "127.0.0.1", &b.addr.port().to_string()]).await,
        Resp::ok()
    );
    wait_link_up(&mut ca).await;
    assert_eq!(cb.cmd(&["WAIT", "1", "5000"]).await, Resp::Integer(1));

    assert_eq!(b.engine.replication().partial_sync_count(), 1);
    assert_eq!(b.engine.replication().full_sync_count(), 0);
    assert_eq!(ca.cmd(&["GET", "before"]).await, Resp::bulk("1"));
    assert_eq!(ca.cmd(&["GET", "after"]).await, Resp::bulk("2"));

    b.shutdown().await;
    a.shutdown().await;
}

#[tokio::test]
async fn concurrent_disk_compaction_and_psync_full_resync_stay_exact() {
    let dir = std::env::temp_dir().join(format!(
        "cachyon-repl-compact-{}-{}",
        std::process::id(),
        rand::random::<u32>()
    ));
    let _ = std::fs::remove_dir_all(&dir);

    let mut primary_engine = Engine::new(Store::new(4));
    // Low threshold (64 KiB) so automatic background compactions run repeatedly
    // alongside concurrent PSYNC full resyncs.
    let (journal, _) = Journal::open(&primary_engine, &dir, FsyncPolicy::EverySec, 64 * 1024).unwrap();
    primary_engine.set_journal(Arc::clone(&journal));
    let primary_engine = Arc::new(primary_engine);
    journal.start(Arc::clone(&primary_engine)).unwrap();

    let primary = TestNode::start_with_engine(
        Arc::clone(&primary_engine),
        Options::default(),
        Some(Arc::clone(&journal)),
        None,
    )
    .await;

    // Seed initial dataset across DB 0 and DB 1.
    let mut pc = primary.client().await;
    for i in 0..300usize {
        assert_eq!(
            pc.cmd(&["SET", &format!("seed:{i}"), &"s".repeat(128)]).await,
            Resp::ok()
        );
    }
    assert_eq!(pc.cmd(&["SELECT", "1"]).await, Resp::ok());
    for i in 0..50usize {
        assert_eq!(
            pc.cmd(&["HSET", &format!("db1:h:{i}"), "f1", "v1", "f2", "v2"]).await,
            Resp::Integer(2)
        );
    }
    assert_eq!(pc.cmd(&["SELECT", "0"]).await, Resp::ok());

    // 4 concurrent writers driving mutations + periodic BGSAVE compactions.
    let p_addr = primary.addr;
    let mut writers = Vec::new();
    for w in 0..4usize {
        writers.push(tokio::spawn(async move {
            let mut c = Client::connect(p_addr).await;
            for i in 0..150usize {
                let k = format!("storm:{w}:{i}");
                let v = format!("v:{w}:{i}:{}", "p".repeat(128));
                assert_eq!(c.cmd(&["SET", &k, &v]).await, Resp::ok());
                let ctr = format!("storm:ctr:{w}");
                let _ = c.cmd(&["INCR", &ctr]).await;
                if i % 25 == 0 {
                    // Delete some seeded keys and trigger explicit BGSAVE
                    // concurrently with automatic threshold compactions.
                    let _ = c.cmd(&["DEL", &format!("seed:{}", w * 50 + i / 25)]).await;
                    let _ = c.cmd(&["BGSAVE"]).await;
                }
                if i % 15 == 0 {
                    assert_eq!(c.cmd(&["MULTI"]).await, Resp::ok());
                    assert_eq!(
                        c.cmd(&["SET", &format!("storm:tx:{w}:{i}"), "ok"]).await,
                        Resp::simple("QUEUED")
                    );
                    assert_eq!(c.cmd(&["INCR", &ctr]).await, Resp::simple("QUEUED"));
                    let _ = c.cmd(&["EXEC"]).await;
                }
            }
        }));
    }

    // Attach two replicas right in the middle of active writes + compactions
    // so Journal::snapshot and Replication::start_streaming_snapshot collide.
    let replica1 = TestNode::start(Options::default()).await;
    let replica2 = TestNode::start(Options::default()).await;
    let mut rc1 = replica1.client().await;
    let mut rc2 = replica2.client().await;
    let port_str = primary.addr.port().to_string();

    tokio::time::sleep(Duration::from_millis(15)).await;
    assert_eq!(rc1.cmd(&["REPLICAOF", "127.0.0.1", &port_str]).await, Resp::ok());
    tokio::time::sleep(Duration::from_millis(15)).await;
    assert_eq!(rc2.cmd(&["REPLICAOF", "127.0.0.1", &port_str]).await, Resp::ok());

    for h in writers {
        h.await.unwrap();
    }
    wait_link_up(&mut rc1).await;
    wait_link_up(&mut rc2).await;

    assert_eq!(pc.cmd(&["SET", "storm:sentinel", "done"]).await, Resp::ok());
    assert_eq!(pc.cmd(&["WAIT", "2", "5000"]).await, Resp::Integer(2));

    // Wait for any in-flight background compaction to finish before checking
    // `cow_memory() == 0`, and confirm at least 1 real disk compaction ran.
    wait_until(Duration::from_secs(5), || {
        let j = Arc::clone(&journal);
        async move { !j.saving() && j.snapshots() >= 1 }
    })
    .await;
    assert_eq!(
        primary.engine.store().cow_memory(),
        0,
        "COW overlay memory must return to 0 after snapshots finish"
    );

    // 1. Exact equality across primary, replica1, and replica2.
    let p_dbsize = pc.cmd(&["DBSIZE"]).await;
    assert_eq!(rc1.cmd(&["DBSIZE"]).await, p_dbsize);
    assert_eq!(rc2.cmd(&["DBSIZE"]).await, p_dbsize);
    for w in 0..4usize {
        let ctr = format!("storm:ctr:{w}");
        let expected = pc.cmd(&["GET", &ctr]).await;
        assert_eq!(rc1.cmd(&["GET", &ctr]).await, expected);
        assert_eq!(rc2.cmd(&["GET", &ctr]).await, expected);
        for i in 0..150usize {
            let k = format!("storm:{w}:{i}");
            let expected = pc.cmd(&["GET", &k]).await;
            assert_eq!(rc1.cmd(&["GET", &k]).await, expected);
            assert_eq!(rc2.cmd(&["GET", &k]).await, expected);
        }
    }
    assert_eq!(rc1.cmd(&["SELECT", "1"]).await, Resp::ok());
    assert_eq!(rc2.cmd(&["SELECT", "1"]).await, Resp::ok());
    assert_eq!(rc1.cmd(&["DBSIZE"]).await, Resp::Integer(50));
    assert_eq!(rc2.cmd(&["DBSIZE"]).await, Resp::Integer(50));
    assert_eq!(rc1.cmd(&["HGET", "db1:h:42", "f2"]).await, Resp::bulk("v2"));
    assert_eq!(rc2.cmd(&["HGET", "db1:h:42", "f2"]).await, Resp::bulk("v2"));

    // 2. Shut down primary and recover its data directory into a fresh Engine,
    //    verifying disk snapshot + WAL recovery matches replica1 exactly.
    drop(pc);
    drop(journal);
    drop(primary_engine);
    primary.shutdown().await;

    let mut recovered = Engine::new(Store::new(4));
    let (rec_journal, _) = Journal::open(&recovered, &dir, FsyncPolicy::EverySec, 0).unwrap();
    recovered.set_journal(Arc::clone(&rec_journal));
    let recovered = Arc::new(recovered);
    let rec_node =
        TestNode::start_with_engine(recovered, Options::default(), Some(rec_journal), Some(dir))
            .await;
    let mut rec_c = rec_node.client().await;
    assert_eq!(rc1.cmd(&["SELECT", "0"]).await, Resp::ok());
    assert_eq!(rec_c.cmd(&["DBSIZE"]).await, p_dbsize);
    assert_eq!(rec_c.cmd(&["GET", "storm:sentinel"]).await, Resp::bulk("done"));
    for w in 0..4usize {
        let ctr = format!("storm:ctr:{w}");
        assert_eq!(rec_c.cmd(&["GET", &ctr]).await, rc1.cmd(&["GET", &ctr]).await);
        for i in 0..150usize {
            let k = format!("storm:{w}:{i}");
            assert_eq!(rec_c.cmd(&["GET", &k]).await, rc1.cmd(&["GET", &k]).await);
        }
    }
    assert_eq!(rec_c.cmd(&["SELECT", "1"]).await, Resp::ok());
    assert_eq!(rec_c.cmd(&["DBSIZE"]).await, Resp::Integer(50));
    assert_eq!(rec_c.cmd(&["HGET", "db1:h:42", "f2"]).await, Resp::bulk("v2"));

    rec_node.shutdown().await;
    replica2.shutdown().await;
    replica1.shutdown().await;
}

#[tokio::test]
async fn journaled_replica_full_resync_crash_recovery_and_corrupt_snapshot_wipe() {
    // Part A: Immediately upon `master_link_status:up`, a hard-crash copy of a
    // journaled replica's `--dir` must recover the primary's exact multi-DB
    // dataset + Lua library (no stale keys or stale library left on disk).
    let rep_dir = std::env::temp_dir().join(format!(
        "cachyon-repl-crashsrc-{}-{}",
        std::process::id(),
        rand::random::<u32>()
    ));
    let crash_dir = std::env::temp_dir().join(format!(
        "cachyon-repl-crashcopy-{}-{}",
        std::process::id(),
        rand::random::<u32>()
    ));
    let _ = std::fs::remove_dir_all(&rep_dir);
    let _ = std::fs::remove_dir_all(&crash_dir);

    let mut rep_engine = Engine::new(Store::new(4));
    let (rep_journal, _) =
        Journal::open(&rep_engine, &rep_dir, FsyncPolicy::EverySec, 32 * 1024).unwrap();
    rep_engine.set_journal(Arc::clone(&rep_journal));
    let rep_engine = Arc::new(rep_engine);
    rep_journal.start(Arc::clone(&rep_engine)).unwrap();

    let replica = TestNode::start_with_engine(
        Arc::clone(&rep_engine),
        Options::default(),
        Some(Arc::clone(&rep_journal)),
        None,
    )
    .await;
    let primary = TestNode::start(Options::default()).await;
    let mut pc = primary.client().await;
    let mut rc = replica.client().await;

    // Seed stale data + stale library on the journaled replica and kick off a compaction.
    for i in 0..80usize {
        assert_eq!(
            rc.cmd(&["SET", &format!("stale:{i}"), &"z".repeat(256)]).await,
            Resp::ok()
        );
    }
    let stale_lib =
        "#!lua name=stalelib\nredis.register_function('stalef', function(k, a) return 1 end)";
    assert_eq!(rc.cmd(&["FUNCTION", "LOAD", stale_lib]).await, Resp::bulk("stalelib"));
    let _ = rc.cmd(&["BGSAVE"]).await;

    // Seed primary across DB 0 and DB 2 + primary Lua library.
    for i in 0..40usize {
        assert_eq!(
            pc.cmd(&["SET", &format!("prim:{i}"), &format!("val:{i}")]).await,
            Resp::ok()
        );
    }
    assert_eq!(pc.cmd(&["SELECT", "2"]).await, Resp::ok());
    assert_eq!(pc.cmd(&["SET", "db2key", "db2val"]).await, Resp::ok());
    assert_eq!(pc.cmd(&["SELECT", "0"]).await, Resp::ok());
    let prim_lib =
        "#!lua name=primlib\nredis.register_function('primf', function(k, a) return 99 end)";
    assert_eq!(pc.cmd(&["FUNCTION", "LOAD", prim_lib]).await, Resp::bulk("primlib"));

    // Full-resync replica while replica compaction may be active.
    assert_eq!(
        rc.cmd(&["REPLICAOF", "127.0.0.1", &primary.addr.port().to_string()]).await,
        Resp::ok()
    );
    wait_link_up(&mut rc).await;

    // Immediately copy `--dir` (excluding LOCK) without shutting down the replica,
    // simulating a power loss the instant `master_link_status:up` is observed.
    std::fs::create_dir_all(&crash_dir).unwrap();
    for entry in std::fs::read_dir(&rep_dir).unwrap() {
        let entry = entry.unwrap();
        let name = entry.file_name();
        if name == "LOCK" {
            continue;
        }
        std::fs::copy(entry.path(), crash_dir.join(name)).unwrap();
    }

    let mut recovered = Engine::new(Store::new(4));
    let (rec_journal, _) = Journal::open(&recovered, &crash_dir, FsyncPolicy::EverySec, 0).unwrap();
    recovered.set_journal(Arc::clone(&rec_journal));
    assert_eq!(
        recovered.execute(&[Bytes::from_static(b"DBSIZE")]),
        Resp::Integer(40)
    );
    assert_eq!(
        recovered.execute(&[Bytes::from_static(b"GET"), Bytes::from_static(b"stale:0")]),
        Resp::Null
    );
    assert_eq!(
        recovered.execute(&[Bytes::from_static(b"GET"), Bytes::from_static(b"prim:17")]),
        Resp::bulk("val:17")
    );
    assert_eq!(
        recovered.execute_in(
            2,
            &[Bytes::from_static(b"GET"), Bytes::from_static(b"db2key")],
            0
        ),
        Resp::bulk("db2val")
    );
    assert_eq!(
        recovered.execute(&[
            Bytes::from_static(b"FCALL"),
            Bytes::from_static(b"primf"),
            Bytes::from_static(b"0"),
        ]),
        Resp::Integer(99)
    );
    assert!(matches!(
        recovered.execute(&[
            Bytes::from_static(b"FCALL"),
            Bytes::from_static(b"stalef"),
            Bytes::from_static(b"0"),
        ]),
        Resp::Error(_)
    ));

    let _ = rec_journal.close();
    drop(recovered);
    drop(rc);
    drop(rep_journal);
    drop(rep_engine);
    replica.shutdown().await;
    primary.shutdown().await;
    let _ = std::fs::remove_dir_all(&rep_dir);
    let _ = std::fs::remove_dir_all(&crash_dir);

    // Part B: A corrupt mid-stream snapshot record must wipe the partially loaded
    // store clean and keep `master_link_status:down`.
    let bad_primary = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let bad_port = bad_primary.local_addr().unwrap().port();
    let bad_task = tokio::spawn(async move {
        let (mut sock, _) = bad_primary.accept().await.unwrap();
        let mut rbuf = [0u8; 1024];
        let mut snap = Vec::new();
        snap.extend_from_slice(b"+FULLRESYNC 0123456789abcdef0123456789abcdef01234567 10\r\n");
        snap.extend_from_slice(b"$CACHYON-STREAM\r\n");
        let body = b"*2\r\n$16\r\nCACHYON-SNAPSHOT\r\n$1\r\n1\r\n\
                     *4\r\n$6\r\nSTRING\r\n$11\r\npartial_key\r\n$0\r\n\r\n$6\r\nleaked\r\n\
                     *notanumber\r\n";
        snap.extend_from_slice(format!("${}\r\n", body.len()).as_bytes());
        snap.extend_from_slice(body);
        snap.extend_from_slice(b"$0\r\n");
        for reply in [
            b"+PONG\r\n".as_slice(),
            b"+OK\r\n",
            b"+OK\r\n",
            b"+OK\r\n",
            snap.as_slice(),
        ] {
            let _ = sock.read(&mut rbuf).await;
            let _ = sock.write_all(reply).await;
        }
        tokio::time::sleep(Duration::from_secs(2)).await;
    });

    let victim = TestNode::start(Options::default()).await;
    let mut vc = victim.client().await;
    assert_eq!(
        vc.cmd(&["REPLICAOF", "127.0.0.1", &bad_port.to_string()]).await,
        Resp::ok()
    );
    wait_until(Duration::from_secs(3), || {
        let addr = victim.addr;
        async move {
            let info = as_str(&Client::connect(addr).await.cmd(&["INFO", "replication"]).await);
            info_field(&info, "master_link_down_reason")
                .is_some_and(|r| r.contains("invalid snapshot record"))
        }
    })
    .await;
    assert_eq!(vc.cmd(&["DBSIZE"]).await, Resp::Integer(0));
    assert_eq!(vc.cmd(&["GET", "partial_key"]).await, Resp::Null);
    let info = as_str(&vc.cmd(&["INFO", "replication"]).await);
    assert_eq!(info_field(&info, "master_link_status").as_deref(), Some("down"));

    victim.shutdown().await;
    bad_task.abort();
}

#[tokio::test]
async fn stalled_replica_sync_buffer_overflow_aborts_snapshot_and_releases_cow() {
    let dir = std::env::temp_dir().join(format!(
        "cachyon-repl-overflow-{}-{}",
        std::process::id(),
        rand::random::<u32>()
    ));
    let _ = std::fs::remove_dir_all(&dir);

    let mut primary_engine = Engine::new(Store::new(4));
    let (journal, _) = Journal::open(&primary_engine, &dir, FsyncPolicy::EverySec, 0).unwrap();
    primary_engine.set_journal(Arc::clone(&journal));
    // Seed ~12 MB across 4 shards so snapshot streaming fills the socket send
    // buffer and pauses on backpressure when the peer stops reading.
    {
        let store = primary_engine.store();
        let payload = vec![b'a'; 1024];
        for i in 0..12_000usize {
            let key = format!("ov:{i}");
            store.lock(key.as_bytes()).set_string(key.as_bytes(), &payload, None);
        }
    }
    primary_engine.replication().set_repl_sync_buffer_limit(4096);
    primary_engine.replication().set_snapshot_frame_bytes(4096);
    let primary_engine = Arc::new(primary_engine);

    let primary = TestNode::start_with_engine(
        Arc::clone(&primary_engine),
        Options::default(),
        Some(Arc::clone(&journal)),
        None,
    )
    .await;

    // Connect a raw PSYNC peer that never reads the snapshot stream (socket stays open!).
    let mut stalled = TcpStream::connect(primary.addr).await.unwrap();
    stalled
        .write_all(
            b"*3\r\n$8\r\nREPLCONF\r\n$4\r\ncapa\r\n$13\r\ncachyon-snap1\r\n*3\r\n$5\r\nPSYNC\r\n$1\r\n?\r\n$2\r\n-1\r\n",
        )
        .await
        .unwrap();

    // Wait briefly for the snapshot cut to arm COW and attach the SyncBuffer.
    wait_until(Duration::from_secs(3), || {
        let addr = primary.addr;
        async move {
            let info = as_str(&Client::connect(addr).await.cmd(&["INFO", "replication"]).await);
            info_field(&info, "connected_slaves").as_deref() == Some("1")
        }
    })
    .await;

    // Drive writes exceeding the 4 KiB SyncBuffer limit while the stalled socket stays open.
    let mut pc = primary.client().await;
    let big = "w".repeat(1024);
    for i in 0..20usize {
        assert_eq!(pc.cmd(&["SET", &format!("ov:{i}"), &big]).await, Resp::ok());
    }

    // Even with `stalled` still open (and `repl-timeout` still 60s), the
    // SyncBuffer overflow must abort `start_streaming_snapshot`, disarm all
    // COW overlays (`cow_memory == 0`), and unblock `Journal::snapshot` promptly.
    wait_until(Duration::from_secs(3), || {
        let eng = Arc::clone(&primary_engine);
        async move { eng.store().cow_memory() == 0 }
    })
    .await;

    let j = Arc::clone(&journal);
    let eng = Arc::clone(&primary_engine);
    tokio::time::timeout(
        Duration::from_secs(3),
        tokio::task::spawn_blocking(move || j.snapshot(eng.store())),
    )
    .await
    .expect("Journal::snapshot stalled behind doomed SyncBuffer-overflowed PSYNC")
    .unwrap()
    .unwrap();
    assert_eq!(primary_engine.store().cow_memory(), 0);

    // Drain everything the primary sent on `stalled` until EOF and verify that
    // the aborted snapshot stream NEVER emitted the valid `$0\r\n` terminator.
    let mut drained = Vec::new();
    let mut tmp = [0u8; 16 * 1024];
    loop {
        let n = tokio::time::timeout(Duration::from_secs(5), stalled.read(&mut tmp))
            .await
            .expect("primary did not close overflowed replica socket")
            .unwrap();
        if n == 0 {
            break;
        }
        drained.extend_from_slice(&tmp[..n]);
    }
    assert!(
        !drained.ends_with(b"$0\r\n"),
        "aborted SyncBuffer-overflowed snapshot must never emit a valid $0\\r\\n terminator"
    );

    drop(stalled);
    drop(pc);
    drop(journal);
    drop(primary_engine);
    primary.shutdown().await;
    let _ = std::fs::remove_dir_all(&dir);
}
