//! Unified multi-process end-to-end integration test exercising all three v0.2
//! tracks together:
//! - Track 1: `cachyon.conf` configuration files, `CONFIG REWRITE`, WAL/snapshot
//!   persistence, and HTTP `/metrics` + `/healthz` + `/readyz` probes.
//! - Track 2: Native RedisJSON (`JSON.SET`/`JSON.GET`/`JSON.NUMINCRBY`/
//!   `JSON.ARRAPPEND`) with persistence, replication, and `MIGRATE` (`DUMP`/
//!   `RESTORE-ASKING`).
//! - Track 4: Multi-node Redis Cluster (3 primaries + 1 replica), TCP cluster
//!   bus gossip, `-MOVED`/`CROSSSLOT`/`-ASK`/`ASKING`, live online slot
//!   migration, replica `READONLY`, `nodes.conf` restart persistence, and
//!   `CLUSTER FAILOVER`.

use bytes::{Buf, BytesMut};
use cachyon::cluster::key_hash_slot;
use cachyon::resp::{parse, ParseError, Resp};
use std::net::{SocketAddr, TcpListener as StdTcpListener};
use std::path::PathBuf;
use std::process::{Child, Command, Stdio};
use std::time::{Duration, Instant};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpStream;

// ----------------------------------------------------------------- Process harness

struct BinaryNode {
    name: String,
    port: u16,
    bus_port: u16,
    metrics_port: u16,
    conf_path: PathBuf,
    nodes_conf_path: PathBuf,
    data_dir: PathBuf,
    root_dir: PathBuf,
    child: Option<Child>,
}

impl BinaryNode {
    fn new(name: &str, root_dir: PathBuf, port: u16, bus_port: u16, metrics_port: u16) -> Self {
        let node_dir = root_dir.join(name);
        let data_dir = node_dir.join("data");
        std::fs::create_dir_all(&data_dir).unwrap();
        let conf_path = node_dir.join("cachyon.conf");
        let nodes_conf_path = node_dir.join("nodes.conf");

        let conf = format!(
            "# {name} cluster node configuration\n\
             bind 127.0.0.1\n\
             port {port}\n\
             shards 4\n\
             dir {}\n\
             appendonly yes\n\
             appendfsync everysec\n\
             cluster-enabled yes\n\
             cluster-config-file {}\n\
             cluster-node-timeout 800\n\
             cluster-port {bus_port}\n\
             cluster-announce-ip 127.0.0.1\n\
             cluster-announce-port {port}\n\
             cluster-announce-bus-port {bus_port}\n\
             cluster-require-full-coverage yes\n\
             metrics-port {metrics_port}\n\
             metrics-bind 127.0.0.1\n",
            data_dir.display(),
            nodes_conf_path.display(),
        );
        std::fs::write(&conf_path, conf).unwrap();

        Self {
            name: name.to_string(),
            port,
            bus_port,
            metrics_port,
            conf_path,
            nodes_conf_path,
            data_dir,
            root_dir: node_dir,
            child: None,
        }
    }

    async fn start(&mut self) {
        assert!(self.child.is_none(), "{} already running", self.name);
        let bin = env!("CARGO_BIN_EXE_cachyon");
        let child = Command::new(bin)
            .arg(&self.conf_path)
            .stdout(Stdio::null())
            .stderr(Stdio::null())
            .spawn()
            .unwrap_or_else(|e| panic!("failed to spawn {}: {e}", self.name));
        self.child = Some(child);

        // Wait until RESP port answers PING.
        let addr: SocketAddr = format!("127.0.0.1:{}", self.port).parse().unwrap();
        let deadline = Instant::now() + Duration::from_secs(10);
        loop {
            if let Some(child) = self.child.as_mut() {
                if let Ok(Some(status)) = child.try_wait() {
                    panic!("{} exited prematurely with {status}", self.name);
                }
            }
            if let Ok(Ok(stream)) =
                tokio::time::timeout(Duration::from_millis(200), TcpStream::connect(addr)).await
            {
                let mut client = RespClient::from_stream(stream);
                if client.cmd(&["PING"]).await == Resp::simple("PONG") {
                    break;
                }
            }
            assert!(
                Instant::now() < deadline,
                "{} did not become ready on port {}",
                self.name,
                self.port
            );
            tokio::time::sleep(Duration::from_millis(30)).await;
        }
    }

    async fn stop_gracefully(&mut self) {
        if let Some(mut child) = self.child.take() {
            // Try clean SHUTDOWN over RESP first so WAL flushes cleanly.
            let addr: SocketAddr = format!("127.0.0.1:{}", self.port).parse().unwrap();
            if let Ok(Ok(mut stream)) =
                tokio::time::timeout(Duration::from_millis(500), TcpStream::connect(addr)).await
            {
                let _ = stream
                    .write_all(b"*2\r\n$8\r\nSHUTDOWN\r\n$6\r\nNOSAVE\r\n")
                    .await;
            }
            let deadline = Instant::now() + Duration::from_secs(5);
            loop {
                match child.try_wait() {
                    Ok(Some(_)) => return,
                    Ok(None) if Instant::now() < deadline => {
                        tokio::time::sleep(Duration::from_millis(25)).await;
                    }
                    _ => {
                        let _ = child.kill();
                        let _ = child.wait();
                        return;
                    }
                }
            }
        }
    }

    async fn client(&self) -> RespClient {
        let addr: SocketAddr = format!("127.0.0.1:{}", self.port).parse().unwrap();
        RespClient::connect(addr).await
    }

    async fn http_get(&self, path: &str) -> (u16, String) {
        let addr: SocketAddr = format!("127.0.0.1:{}", self.metrics_port).parse().unwrap();
        let mut stream = TcpStream::connect(addr).await.unwrap();
        let req = format!("GET {path} HTTP/1.1\r\nHost: 127.0.0.1\r\nConnection: close\r\n\r\n");
        stream.write_all(req.as_bytes()).await.unwrap();
        let mut raw = Vec::new();
        stream.read_to_end(&mut raw).await.unwrap();
        let text = String::from_utf8_lossy(&raw).into_owned();
        let (head, body) = text.split_once("\r\n\r\n").unwrap_or((&text, ""));
        let status: u16 = head
            .lines()
            .next()
            .and_then(|l| l.split_whitespace().nth(1))
            .and_then(|s| s.parse().ok())
            .unwrap_or(0);
        (status, body.to_string())
    }
}

impl Drop for BinaryNode {
    fn drop(&mut self) {
        if let Some(mut child) = self.child.take() {
            let _ = child.kill();
            let _ = child.wait();
        }
        let _ = std::fs::remove_dir_all(&self.root_dir);
    }
}

struct RespClient {
    stream: TcpStream,
    buf: BytesMut,
}

impl RespClient {
    async fn connect(addr: SocketAddr) -> Self {
        let stream = TcpStream::connect(addr).await.unwrap();
        Self::from_stream(stream)
    }

    fn from_stream(stream: TcpStream) -> Self {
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
                Err(e) => panic!("RESP parse error: {e:?}"),
            }
        }
    }
}

fn bulk_str(r: &Resp) -> String {
    match r {
        Resp::Bulk(b) | Resp::Simple(b) | Resp::Verbatim(b) => {
            String::from_utf8_lossy(b).into_owned()
        }
        other => panic!("expected string reply, got {other:?}"),
    }
}

fn err_str(r: &Resp) -> String {
    match r {
        Resp::Error(b) => String::from_utf8_lossy(b).into_owned(),
        other => panic!("expected error reply, got {other:?}"),
    }
}

fn reserve_free_ports(count: usize) -> Vec<u16> {
    let mut listeners = Vec::with_capacity(count);
    let mut ports = Vec::with_capacity(count);
    for _ in 0..count {
        let l = StdTcpListener::bind("127.0.0.1:0").unwrap();
        ports.push(l.local_addr().unwrap().port());
        listeners.push(l);
    }
    drop(listeners);
    ports
}

fn key_in_range(prefix: &str, start: u16, end: u16) -> String {
    for i in 0..100_000 {
        let cand = format!("{prefix}:{i}");
        let s = key_hash_slot(cand.as_bytes());
        if s >= start && s <= end {
            return cand;
        }
    }
    panic!("no key found in {start}..={end}");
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
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    panic!("timed out waiting for: {desc}");
}

// ----------------------------------------------------------------- E2E Test

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn v02_unified_cluster_json_persistence_config_rewrite_and_metrics_e2e() {
    let root = std::env::temp_dir().join(format!(
        "cachyon-e2e-full-{}-{}",
        std::process::id(),
        rand::random::<u32>()
    ));
    std::fs::create_dir_all(&root).unwrap();

    // Reserve 12 distinct free TCP ports (3 per node: client, cluster bus, metrics).
    let ports = reserve_free_ports(12);
    let mut p1 = BinaryNode::new("primary1", root.clone(), ports[0], ports[1], ports[2]);
    let mut p2 = BinaryNode::new("primary2", root.clone(), ports[3], ports[4], ports[5]);
    let mut p3 = BinaryNode::new("primary3", root.clone(), ports[6], ports[7], ports[8]);
    let mut r1 = BinaryNode::new("replica1", root.clone(), ports[9], ports[10], ports[11]);

    // 1. Boot all 4 real `cachyon` binaries from `cachyon.conf`.
    p1.start().await;
    p2.start().await;
    p3.start().await;
    r1.start().await;

    let mut c1 = p1.client().await;
    let mut c2 = p2.client().await;
    let mut c3 = p3.client().await;
    let mut cr = r1.client().await;

    let id1 = bulk_str(&c1.cmd(&["CLUSTER", "MYID"]).await);
    let id2 = bulk_str(&c2.cmd(&["CLUSTER", "MYID"]).await);
    let id3 = bulk_str(&c3.cmd(&["CLUSTER", "MYID"]).await);

    // 2. Assign all 16,384 slots across 3 primaries and converge the 4-node mesh.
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
            &p2.port.to_string(),
            &p2.bus_port.to_string(),
        ])
        .await,
        Resp::ok()
    );
    assert_eq!(
        c2.cmd(&[
            "CLUSTER",
            "MEET",
            "127.0.0.1",
            &p3.port.to_string(),
            &p3.bus_port.to_string(),
        ])
        .await,
        Resp::ok()
    );
    assert_eq!(
        cr.cmd(&[
            "CLUSTER",
            "MEET",
            "127.0.0.1",
            &p1.port.to_string(),
            &p1.bus_port.to_string(),
        ])
        .await,
        Resp::ok()
    );

    // Wait for all 4 nodes to converge to cluster_state:ok.
    wait_until(Duration::from_secs(10), "4-node cluster_state:ok", || async {
        for port in [p1.port, p2.port, p3.port, r1.port] {
            let mut cli = RespClient::connect(format!("127.0.0.1:{port}").parse().unwrap()).await;
            let info = bulk_str(&cli.cmd(&["CLUSTER", "INFO"]).await);
            if !info.contains("cluster_state:ok")
                || !info.contains("cluster_known_nodes:4")
                || !info.contains("cluster_slots_assigned:16384")
            {
                return false;
            }
        }
        true
    })
    .await;

    // Attach replica1 to primary1.
    assert_eq!(cr.cmd(&["CLUSTER", "REPLICATE", &id1]).await, Resp::ok());

    // 3. Store & query strings, hashes, vector sets, and JSON.* across all 3 shards.
    let s1_str = key_in_range("s1:str", 0, 5460);
    let s1_json = key_in_range("s1:json", 0, 5460);
    let s2_hash = key_in_range("s2:hash", 5461, 10922);
    let s2_json = key_in_range("s2:json", 5461, 10922);
    let s3_str = key_in_range("s3:str", 10923, 16383);
    let s3_hash = key_in_range("s3:hash", 10923, 16383);
    let s3_vec = key_in_range("s3:vec", 10923, 16383);
    let s3_json = key_in_range("s3:json", 10923, 16383);

    assert_eq!(c1.cmd(&["SET", &s1_str, "alpha"]).await, Resp::ok());
    assert_eq!(
        c1.cmd(&[
            "JSON.SET",
            &s1_json,
            "$",
            r#"{"user":"alice","score":10,"tags":["rust"]}"#,
        ])
        .await,
        Resp::ok()
    );
    assert_eq!(
        c1.cmd(&["JSON.NUMINCRBY", &s1_json, "$.score", "5"]).await,
        Resp::bulk("[15]")
    );
    assert_eq!(
        c1.cmd(&["JSON.ARRAPPEND", &s1_json, "$.tags", "\"cachyon\""])
            .await,
        Resp::Array(vec![Resp::Integer(2)])
    );

    assert_eq!(
        c2.cmd(&["HSET", &s2_hash, "role", "shard2"]).await,
        Resp::Integer(1)
    );
    assert_eq!(
        c2.cmd(&["JSON.SET", &s2_json, "$", r#"{"shard":2,"ok":true}"#])
            .await,
        Resp::ok()
    );

    assert_eq!(c3.cmd(&["SET", &s3_str, "gamma"]).await, Resp::ok());
    assert_eq!(
        c3.cmd(&["HSET", &s3_hash, "k", "v3"]).await,
        Resp::Integer(1)
    );
    assert_eq!(
        c3.cmd(&["VADD", &s3_vec, "VALUES", "2", "1.0", "0.0", "elem1"])
            .await,
        Resp::Integer(1)
    );
    assert_eq!(
        c3.cmd(&["JSON.SET", &s3_json, "$", r#"{"persist":true,"n":42}"#])
            .await,
        Resp::ok()
    );

    // Verify -MOVED and CROSSSLOT for both KV and JSON.*.
    let slot_s1_json = key_hash_slot(s1_json.as_bytes());
    assert_eq!(
        err_str(&c2.cmd(&["JSON.GET", &s1_json, "$.user"]).await),
        format!("MOVED {slot_s1_json} 127.0.0.1:{}", p1.port)
    );
    assert_eq!(
        err_str(&c1.cmd(&["MGET", &s1_str, &s3_str]).await),
        "CROSSSLOT Keys in request don't hash to the same slot"
    );

    // Verify replica READONLY reads of BOTH KV and JSON.* keys.
    assert_eq!(cr.cmd(&["READONLY"]).await, Resp::ok());
    wait_until(
        Duration::from_secs(6),
        "replica replicates KV and JSON.* keys",
        || async {
            let mut cli = r1.client().await;
            let _ = cli.cmd(&["READONLY"]).await;
            let kv_ok = cli.cmd(&["GET", &s1_str]).await == Resp::bulk("alpha");
            let json_ok = cli.cmd(&["JSON.GET", &s1_json, "$.score"]).await == Resp::bulk("[15]");
            let tags_ok =
                cli.cmd(&["JSON.GET", &s1_json, "$.tags"]).await == Resp::bulk(r#"[["rust","cachyon"]]"#);
            kv_ok && json_ok && tags_ok
        },
    )
    .await;
    assert_eq!(
        cr.cmd(&["JSON.GET", &s1_json, "$.tags"]).await,
        Resp::bulk(r#"[["rust","cachyon"]]"#)
    );

    // Verify replica /healthz, /readyz (once local snapshot sync finishes), and /metrics before failover.
    let (r_health, _) = r1.http_get("/healthz").await;
    assert_eq!(r_health, 200);
    wait_until(
        Duration::from_secs(5),
        "replica /readyz becomes 200 after snapshot sync",
        || async { r1.http_get("/readyz").await.0 == 200 },
    )
    .await;
    let (r_mstatus, r_metrics) = r1.http_get("/metrics").await;
    assert_eq!(r_mstatus, 200);
    assert!(r_metrics.contains("cachyon_instance_role{role=\"slave\"} 1"));
    assert!(r_metrics.contains("cachyon_cluster_enabled 1"));
    assert!(r_metrics.contains("cachyon_cluster_state 1"));
    assert!(r_metrics.contains("cachyon_cluster_slots_assigned 16384"));

    // 4. Live online slot migration of BOTH string (with TTL) and JSON.* keys from primary1 -> primary2.
    let mig_tag = key_in_range("mig", 0, 5460);
    let mig_slot = key_hash_slot(mig_tag.as_bytes());
    let mig_slot_str = mig_slot.to_string();
    let mig_str = format!("{{{mig_tag}}}:str");
    let mig_json = format!("{{{mig_tag}}}:doc");
    let mig_new = format!("{{{mig_tag}}}:newdoc");

    assert_eq!(
        c1.cmd(&["SET", &mig_str, "migrated-val", "PX", "60000"])
            .await,
        Resp::ok()
    );
    assert_eq!(
        c1.cmd(&[
            "JSON.SET",
            &mig_json,
            "$",
            r#"{"migrated":true,"count":7,"items":[1,2]}"#,
        ])
        .await,
        Resp::ok()
    );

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

    // Missing key on migrating slot returns -ASK; ASKING + JSON.SET succeeds on target.
    assert_eq!(
        err_str(&c1.cmd(&["JSON.GET", &mig_new, "$"]).await),
        format!("ASK {mig_slot} 127.0.0.1:{}", p2.port)
    );
    assert_eq!(c2.cmd(&["ASKING"]).await, Resp::ok());
    assert_eq!(
        c2.cmd(&["JSON.SET", &mig_new, "$", r#"{"created":"on-p2"}"#])
            .await,
        Resp::ok()
    );

    // MIGRATE both string + JSON.* key in one batch!
    assert_eq!(
        c1.cmd(&[
            "MIGRATE",
            "127.0.0.1",
            &p2.port.to_string(),
            "",
            "0",
            "5000",
            "KEYS",
            &mig_str,
            &mig_json,
        ])
        .await,
        Resp::ok()
    );
    assert_eq!(
        c1.cmd(&["CLUSTER", "COUNTKEYSINSLOT", &mig_slot_str]).await,
        Resp::Integer(0)
    );

    // Finalize slot ownership on p2 and p1.
    assert_eq!(
        c2.cmd(&["CLUSTER", "SETSLOT", &mig_slot_str, "NODE", &id2])
            .await,
        Resp::ok()
    );
    assert_eq!(
        c1.cmd(&["CLUSTER", "SETSLOT", &mig_slot_str, "NODE", &id2])
            .await,
        Resp::ok()
    );

    // Verify both migrated string (with TTL) and JSON.* doc on p2, and -MOVED on p1.
    assert_eq!(c2.cmd(&["GET", &mig_str]).await, Resp::bulk("migrated-val"));
    let Resp::Integer(pttl) = c2.cmd(&["PTTL", &mig_str]).await else {
        panic!("expected PTTL integer");
    };
    assert!(pttl > 1000 && pttl <= 60_000, "unexpected pttl {pttl}");
    assert_eq!(
        c2.cmd(&["JSON.GET", &mig_json, "$.count"]).await,
        Resp::bulk("[7]")
    );
    assert_eq!(
        c2.cmd(&["JSON.NUMINCRBY", &mig_json, "$.count", "3"]).await,
        Resp::bulk("[10]")
    );
    assert_eq!(
        c2.cmd(&["JSON.GET", &mig_new, "$.created"]).await,
        Resp::bulk(r#"["on-p2"]"#)
    );
    assert_eq!(
        err_str(&c1.cmd(&["JSON.GET", &mig_json, "$"]).await),
        format!("MOVED {mig_slot} 127.0.0.1:{}", p2.port)
    );

    // 5. CONFIG SET + CONFIG REWRITE on primary3, restart from rewritten cachyon.conf,
    //    verify config, nodes.conf topology, and persisted KV + hash + vector + JSON.* data.
    assert_eq!(
        c3.cmd(&["CONFIG", "SET", "maxmemory", "104857600"]).await,
        Resp::ok()
    );
    assert_eq!(
        c3.cmd(&["CONFIG", "SET", "maxmemory-policy", "allkeys-lru"])
            .await,
        Resp::ok()
    );
    assert_eq!(
        c3.cmd(&["CONFIG", "SET", "cluster-node-timeout", "1200"])
            .await,
        Resp::ok()
    );
    assert_eq!(c3.cmd(&["CONFIG", "REWRITE"]).await, Resp::ok());
    assert_eq!(c3.cmd(&["SAVE"]).await, Resp::ok());

    let rewritten = std::fs::read_to_string(&p3.conf_path).unwrap();
    assert!(rewritten.contains("maxmemory 104857600"), "{rewritten}");
    assert!(
        rewritten.contains("maxmemory-policy allkeys-lru"),
        "{rewritten}"
    );
    assert!(
        rewritten.contains("cluster-node-timeout 1200"),
        "{rewritten}"
    );
    assert!(p3.nodes_conf_path.exists());
    assert!(p3.data_dir.exists());

    drop(c3);
    p3.stop_gracefully().await;
    p3.start().await;
    let mut c3 = p3.client().await;

    assert_eq!(bulk_str(&c3.cmd(&["CLUSTER", "MYID"]).await), id3);
    assert_eq!(
        c3.cmd(&["CONFIG", "GET", "maxmemory"]).await,
        Resp::Array(vec![Resp::bulk("maxmemory"), Resp::bulk("104857600")])
    );
    assert_eq!(
        c3.cmd(&["CONFIG", "GET", "maxmemory-policy"]).await,
        Resp::Array(vec![
            Resp::bulk("maxmemory-policy"),
            Resp::bulk("allkeys-lru")
        ])
    );
    assert_eq!(
        c3.cmd(&["CONFIG", "GET", "cluster-node-timeout"]).await,
        Resp::Array(vec![
            Resp::bulk("cluster-node-timeout"),
            Resp::bulk("1200")
        ])
    );
    // Persisted KV, hash, vector set, and JSON.* data recovered intact!
    assert_eq!(c3.cmd(&["GET", &s3_str]).await, Resp::bulk("gamma"));
    assert_eq!(c3.cmd(&["HGET", &s3_hash, "k"]).await, Resp::bulk("v3"));
    assert_eq!(c3.cmd(&["VCARD", &s3_vec]).await, Resp::Integer(1));
    assert_eq!(
        c3.cmd(&["JSON.GET", &s3_json, "$.n"]).await,
        Resp::bulk("[42]")
    );

    // 6. Stop primary1 and trigger CLUSTER FAILOVER TAKEOVER on replica1.
    drop(c1);
    p1.stop_gracefully().await;
    assert_eq!(
        cr.cmd(&["CLUSTER", "FAILOVER", "TAKEOVER"]).await,
        Resp::ok()
    );

    // Wait for cluster to recover to cluster_state:ok on p2, p3, and promoted r1.
    wait_until(
        Duration::from_secs(8),
        "cluster recovers after replica1 takeover",
        || async {
            for port in [p2.port, p3.port, r1.port] {
                let mut cli =
                    RespClient::connect(format!("127.0.0.1:{port}").parse().unwrap()).await;
                let info = bulk_str(&cli.cmd(&["CLUSTER", "INFO"]).await);
                if !info.contains("cluster_state:ok") {
                    return false;
                }
            }
            true
        },
    )
    .await;

    // Promoted replica1 now accepts both KV and JSON.* writes directly!
    assert_eq!(cr.cmd(&["GET", &s1_str]).await, Resp::bulk("alpha"));
    assert_eq!(
        cr.cmd(&["JSON.NUMINCRBY", &s1_json, "$.score", "10"]).await,
        Resp::bulk("[25]")
    );
    assert_eq!(
        err_str(&c2.cmd(&["JSON.GET", &s1_json, "$.score"]).await),
        format!("MOVED {slot_s1_json} 127.0.0.1:{}", r1.port)
    );

    // 7. Scrape HTTP /metrics, /healthz, and /readyz across all 3 live primaries.
    for node in [&p2, &p3, &r1] {
        let (h_status, h_body) = node.http_get("/healthz").await;
        assert_eq!(h_status, 200, "{} /healthz", node.name);
        assert_eq!(h_body.trim(), "ok");

        let (r_status, r_body) = node.http_get("/readyz").await;
        assert_eq!(r_status, 200, "{} /readyz", node.name);
        assert_eq!(r_body.trim(), "ready");

        let (m_status, body) = node.http_get("/metrics").await;
        assert_eq!(m_status, 200, "{} /metrics", node.name);
        for expected in [
            "cachyon_up 1",
            "cachyon_cluster_enabled 1",
            "cachyon_cluster_state 1",
            "cachyon_cluster_slots_assigned 16384",
            "cachyon_persistence_enabled 1",
            "cachyon_instance_role{role=\"master\"} 1",
            "cachyon_used_memory_bytes ",
            "cachyon_db_keys{db=\"db0\"} ",
            "cachyon_master_repl_offset ",
        ] {
            assert!(
                body.contains(expected),
                "{} /metrics missing '{expected}':\n{body}",
                node.name
            );
        }
    }

    // Clean graceful shutdown of remaining nodes.
    p2.stop_gracefully().await;
    p3.stop_gracefully().await;
    r1.stop_gracefully().await;
    let _ = std::fs::remove_dir_all(&root);
}
