//! End-to-end integration tests for Redis Sentinel HA Mode (`src/sentinel.rs` & `cachyon --sentinel`).

use bytes::{Buf, Bytes, BytesMut};
use cachyon::engine::Engine;
use cachyon::resp::{parse, ParseError, Resp};
use cachyon::sentinel::{
    parse_sentinel_conf, serve_sentinel, write_sentinel_conf, MonitoredMasterConfig, SentinelConfig,
};
use cachyon::server::{self, Options};
use cachyon::store::Store;
use std::collections::HashMap;
use std::net::SocketAddr;
use std::path::PathBuf;
use std::process::{Command, Stdio};
use std::sync::Arc;
use std::time::{Duration, Instant};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream};
use tokio::sync::oneshot;

// ----------------------------------------------------------------- Test harness

struct DataNode {
    addr: SocketAddr,
    stop: Option<oneshot::Sender<()>>,
    task: Option<tokio::task::JoinHandle<()>>,
    sweeper: Option<tokio::task::JoinHandle<()>>,
}

impl DataNode {
    async fn start(options: Options) -> Self {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        Self::start_on(listener, options).await
    }

    async fn start_on_addr(addr: SocketAddr, options: Options) -> Self {
        let listener = TcpListener::bind(addr).await.unwrap();
        Self::start_on(listener, options).await
    }

    async fn start_on(listener: TcpListener, options: Options) -> Self {
        let addr = listener.local_addr().unwrap();
        let engine = Arc::new(Engine::new(Store::new(4)));
        let (stop_tx, stop_rx) = oneshot::channel::<()>();
        let eng = Arc::clone(&engine);
        let sweeper = tokio::spawn(server::sweep_expired(Arc::clone(&engine)));
        let task = tokio::spawn(async move {
            let _ = server::serve_until(listener, eng, options, async move {
                let _ = stop_rx.await;
            })
            .await;
        });
        Self {
            addr,
            stop: Some(stop_tx),
            task: Some(task),
            sweeper: Some(sweeper),
        }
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
    }
}

impl Drop for DataNode {
    fn drop(&mut self) {
        if let Some(stop) = self.stop.take() {
            let _ = stop.send(());
        }
        if let Some(sweeper) = self.sweeper.take() {
            sweeper.abort();
        }
    }
}

struct SentinelNode {
    addr: SocketAddr,
    conf_path: Option<PathBuf>,
    stop: Option<oneshot::Sender<()>>,
    task: Option<tokio::task::JoinHandle<()>>,
}

impl SentinelNode {
    async fn start(mut cfg: SentinelConfig) -> Self {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        cfg.port = addr.port();
        cfg.bind = "127.0.0.1".to_string();
        let conf_path = cfg.config_file.clone();
        if let Some(path) = &conf_path {
            write_sentinel_conf(path, &cfg).unwrap();
        }
        let (stop_tx, stop_rx) = oneshot::channel::<()>();
        let task = tokio::spawn(async move {
            let _ = serve_sentinel(listener, cfg, async move {
                let _ = stop_rx.await;
            })
            .await;
        });
        Self {
            addr,
            conf_path,
            stop: Some(stop_tx),
            task: Some(task),
        }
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
    }
}

impl Drop for SentinelNode {
    fn drop(&mut self) {
        if let Some(stop) = self.stop.take() {
            let _ = stop.send(());
        }
    }
}

struct Client {
    stream: TcpStream,
    buf: BytesMut,
}

impl Client {
    async fn connect(addr: SocketAddr) -> Self {
        let stream = TcpStream::connect(addr).await.unwrap();
        let _ = stream.set_nodelay(true);
        Self {
            stream,
            buf: BytesMut::with_capacity(4096),
        }
    }

    async fn send(&mut self, args: &[&str]) -> Resp {
        let mut wire = Vec::new();
        encode_cmd(&mut wire, args);
        self.stream.write_all(&wire).await.unwrap();
        self.read_reply(Duration::from_secs(5)).await
    }

    async fn read_reply(&mut self, timeout: Duration) -> Resp {
        tokio::time::timeout(timeout, async {
            loop {
                match parse(&self.buf) {
                    Ok((val, used)) => {
                        self.buf.advance(used);
                        return val;
                    }
                    Err(ParseError::Incomplete) => {
                        let n = self.stream.read_buf(&mut self.buf).await.unwrap();
                        assert!(n > 0, "unexpected EOF while waiting for reply");
                    }
                    Err(ParseError::Invalid(msg)) => panic!("RESP parse error: {msg}"),
                }
            }
        })
        .await
        .expect("timed out waiting for RESP reply")
    }

    async fn read_raw_chunk(&mut self, timeout: Duration) -> Bytes {
        let n = tokio::time::timeout(timeout, self.stream.read_buf(&mut self.buf))
            .await
            .expect("timed out reading raw bytes")
            .unwrap();
        assert!(n > 0, "unexpected EOF");
        self.buf.split().freeze()
    }
}

fn encode_cmd(out: &mut Vec<u8>, args: &[&str]) {
    use std::io::Write as _;
    let _ = write!(out, "*{}\r\n", args.len());
    for arg in args {
        let _ = write!(out, "${}\r\n", arg.len());
        out.extend_from_slice(arg.as_bytes());
        out.extend_from_slice(b"\r\n");
    }
}

fn temp_dir(tag: &str) -> PathBuf {
    let dir = std::env::temp_dir().join(format!(
        "cachyon-sentinel-test-{tag}-{}-{}",
        std::process::id(),
        rand::random::<u32>()
    ));
    std::fs::create_dir_all(&dir).unwrap();
    dir
}

fn resp_to_kv_map(resp: Resp) -> HashMap<String, String> {
    let Resp::Array(items) = resp else {
        panic!("expected flat key-value array, got {resp:?}");
    };
    assert_eq!(items.len() % 2, 0);
    let mut map = HashMap::new();
    for pair in items.chunks_exact(2) {
        let k = match &pair[0] {
            Resp::Bulk(b) => String::from_utf8_lossy(b).into_owned(),
            other => panic!("expected bulk key, got {other:?}"),
        };
        let v = match &pair[1] {
            Resp::Bulk(b) => String::from_utf8_lossy(b).into_owned(),
            Resp::Integer(n) => n.to_string(),
            Resp::Array(a) => format!("array({})", a.len()),
            other => panic!("expected bulk/int/array value for {k}, got {other:?}"),
        };
        map.insert(k, v);
    }
    map
}

fn parse_master_addr(resp: Resp) -> Option<(String, u16)> {
    match resp {
        Resp::Null | Resp::NullArray => None,
        Resp::Array(items) if items.len() == 2 => {
            let Resp::Bulk(ip) = &items[0] else {
                return None;
            };
            let Resp::Bulk(port) = &items[1] else {
                return None;
            };
            Some((
                String::from_utf8_lossy(ip).into_owned(),
                String::from_utf8_lossy(port).parse().ok()?,
            ))
        }
        other => panic!("unexpected GET-MASTER-ADDR-BY-NAME reply: {other:?}"),
    }
}

macro_rules! wait_until {
    ($timeout:expr, $desc:expr, $body:expr) => {{
        let deadline = Instant::now() + $timeout;
        loop {
            if ($body) {
                break;
            }
            assert!(Instant::now() < deadline, "timed out waiting for: {}", $desc);
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
    }};
}

// ----------------------------------------------------------------- Test 1

#[tokio::test]
async fn sentinel_commands_and_config_rewrite() {
    let dir = temp_dir("commands");
    let conf_path = dir.join("sentinel.conf");
    let primary = DataNode::start(Options::default()).await;

    let cfg = SentinelConfig {
        config_file: Some(conf_path.clone()),
        ..SentinelConfig::default()
    };
    let sentinel = SentinelNode::start(cfg).await;
    let mut c = sentinel.client().await;

    // Basic utility & introspection commands.
    assert_eq!(c.send(&["PING"]).await, Resp::simple("PONG"));
    assert_eq!(c.send(&["PING", "hello"]).await, Resp::bulk("hello"));
    assert_eq!(c.send(&["CLIENT", "SETNAME", "probe"]).await, Resp::ok());
    assert_eq!(c.send(&["CLIENT", "GETNAME"]).await, Resp::bulk("probe"));
    assert_eq!(c.send(&["CLIENT", "SETINFO", "LIB-NAME", "redis-py"]).await, Resp::ok());
    assert!(matches!(c.send(&["CLIENT", "ID"]).await, Resp::Integer(n) if n >= 1));
    assert!(matches!(c.send(&["CLIENT", "INFO"]).await, Resp::Bulk(b) if String::from_utf8_lossy(&b).contains("name=probe")));
    assert!(matches!(c.send(&["COMMAND"]).await, Resp::Array(_)));
    assert!(matches!(c.send(&["COMMAND", "DOCS"]).await, Resp::Array(_)));

    // MYID is 40-char hex.
    let Resp::Bulk(myid_bytes) = c.send(&["SENTINEL", "MYID"]).await else {
        panic!("expected bulk MYID");
    };
    let myid = String::from_utf8(myid_bytes.to_vec()).unwrap();
    assert_eq!(myid.len(), 40);
    assert!(myid.bytes().all(|b| b.is_ascii_hexdigit()));

    // Unknown master -> Null.
    assert_eq!(
        c.send(&["SENTINEL", "GET-MASTER-ADDR-BY-NAME", "missing"]).await,
        Resp::Null
    );

    // MONITOR & query commands.
    let port_s = primary.addr.port().to_string();
    assert_eq!(
        c.send(&["SENTINEL", "MONITOR", "mymaster", "127.0.0.1", &port_s, "1"]).await,
        Resp::ok()
    );
    assert_eq!(
        parse_master_addr(c.send(&["SENTINEL", "GET-MASTER-ADDR-BY-NAME", "mymaster"]).await),
        Some(("127.0.0.1".to_string(), primary.addr.port()))
    );

    // SET options and check MASTER / MASTERS dicts.
    assert_eq!(
        c.send(&[
            "SENTINEL",
            "SET",
            "mymaster",
            "down-after-milliseconds",
            "1500",
            "failover-timeout",
            "12000",
            "parallel-syncs",
            "2",
        ])
        .await,
        Resp::ok()
    );
    let master_map = resp_to_kv_map(c.send(&["SENTINEL", "MASTER", "mymaster"]).await);
    assert_eq!(master_map.get("name").map(String::as_str), Some("mymaster"));
    assert_eq!(master_map.get("ip").map(String::as_str), Some("127.0.0.1"));
    assert_eq!(master_map.get("port").map(String::as_str), Some(port_s.as_str()));
    assert_eq!(master_map.get("down-after-milliseconds").map(String::as_str), Some("1500"));
    assert_eq!(master_map.get("failover-timeout").map(String::as_str), Some("12000"));
    assert_eq!(master_map.get("parallel-syncs").map(String::as_str), Some("2"));
    assert_eq!(master_map.get("quorum").map(String::as_str), Some("1"));
    assert!(master_map.contains_key("flags"));
    assert!(master_map.contains_key("config-epoch"));
    assert!(master_map.contains_key("num-slaves"));
    assert!(master_map.contains_key("num-other-sentinels"));

    let Resp::Array(masters) = c.send(&["SENTINEL", "MASTERS"]).await else {
        panic!("expected MASTERS array");
    };
    assert_eq!(masters.len(), 1);

    // CKQUORUM, ROLE, INFO, HELP.
    let Resp::Simple(ck) = c.send(&["SENTINEL", "CKQUORUM", "mymaster"]).await else {
        panic!("expected OK CKQUORUM");
    };
    assert!(String::from_utf8_lossy(&ck).starts_with("OK 1 usable Sentinels."));

    assert_eq!(
        c.send(&["ROLE"]).await,
        Resp::Array(vec![
            Resp::bulk("sentinel"),
            Resp::Array(vec![Resp::bulk("mymaster")])
        ])
    );

    let Resp::Bulk(info_raw) = c.send(&["INFO"]).await else {
        panic!("expected bulk INFO");
    };
    let info_str = String::from_utf8_lossy(&info_raw);
    assert!(info_str.contains("redis_mode:sentinel"));
    assert!(info_str.contains("sentinel_masters:1"));
    assert!(info_str.contains("master0:name=mymaster"));

    assert!(matches!(c.send(&["SENTINEL", "HELP"]).await, Resp::Array(v) if !v.is_empty()));

    // Raft one-vote-per-epoch check on IS-MASTER-DOWN-BY-ADDR.
    let vote1 = c
        .send(&[
            "SENTINEL",
            "IS-MASTER-DOWN-BY-ADDR",
            "127.0.0.1",
            &port_s,
            "1",
            "1111111111111111111111111111111111111111",
        ])
        .await;
    assert_eq!(
        vote1,
        Resp::Array(vec![
            Resp::Integer(0),
            Resp::bulk("1111111111111111111111111111111111111111"),
            Resp::Integer(1),
        ])
    );
    // Second candidate in the SAME epoch 1 must still see candidate 1's vote!
    let vote2 = c
        .send(&[
            "SENTINEL",
            "IS-MASTER-DOWN-BY-ADDR",
            "127.0.0.1",
            &port_s,
            "1",
            "2222222222222222222222222222222222222222",
        ])
        .await;
    assert_eq!(
        vote2,
        Resp::Array(vec![
            Resp::Integer(0),
            Resp::bulk("1111111111111111111111111111111111111111"),
            Resp::Integer(1),
        ])
    );

    // HELLO 2 & HELLO 3 negotiation.
    let h2 = resp_to_kv_map(c.send(&["HELLO", "2"]).await);
    assert_eq!(h2.get("mode").map(String::as_str), Some("sentinel"));
    assert_eq!(h2.get("role").map(String::as_str), Some("sentinel"));
    assert_eq!(h2.get("proto").map(String::as_str), Some("2"));

    // Verify HELLO 3 returns a RESP3 map (`%7\r\n...`).
    let mut c3 = sentinel.client().await;
    let mut wire = Vec::new();
    encode_cmd(&mut wire, &["HELLO", "3"]);
    c3.stream.write_all(&wire).await.unwrap();
    let raw = c3.read_raw_chunk(Duration::from_secs(2)).await;
    assert!(raw.starts_with(b"%7\r\n"), "expected RESP3 map, got {:?}", String::from_utf8_lossy(&raw));

    // FLUSHCONFIG and reload round-trip.
    assert_eq!(c.send(&["SENTINEL", "FLUSHCONFIG"]).await, Resp::ok());
    let reloaded = parse_sentinel_conf(&conf_path).unwrap();
    assert_eq!(reloaded.myid, myid);
    assert_eq!(reloaded.current_epoch, 1);
    assert_eq!(reloaded.masters.len(), 1);
    assert_eq!(reloaded.masters[0].down_after_ms, 1500);
    assert_eq!(reloaded.masters[0].failover_timeout_ms, 12000);
    assert_eq!(reloaded.masters[0].parallel_syncs, 2);

    // RESET & REMOVE.
    assert_eq!(c.send(&["SENTINEL", "RESET", "my*"]).await, Resp::Integer(1));
    assert_eq!(c.send(&["SENTINEL", "REMOVE", "mymaster"]).await, Resp::ok());
    assert_eq!(
        c.send(&["SENTINEL", "GET-MASTER-ADDR-BY-NAME", "mymaster"]).await,
        Resp::Null
    );

    sentinel.shutdown().await;
    primary.shutdown().await;
    let _ = std::fs::remove_dir_all(&dir);
}

// ----------------------------------------------------------------- Test 2

#[tokio::test]
async fn three_sentinel_discovery_and_quorum_automatic_failover() {
    let dir = temp_dir("quorum-failover");

    // 1. Start Primary + 2 Replicas (real Cachyon replication).
    let primary = DataNode::start(Options::default()).await;
    let primary_addr = primary.addr;

    let replica1 = DataNode::start(Options {
        replicaof: Some(("127.0.0.1".to_string(), primary_addr.port())),
        ..Options::default()
    })
    .await;
    let replica2 = DataNode::start(Options {
        replicaof: Some(("127.0.0.1".to_string(), primary_addr.port())),
        ..Options::default()
    })
    .await;

    // Wait for both replicas to connect and sync.
    let mut pc = primary.client().await;
    wait_until!(Duration::from_secs(5), "both replicas online", {
        match pc.send(&["INFO", "replication"]).await {
            Resp::Bulk(info) => {
                let s = String::from_utf8_lossy(&info);
                s.contains("connected_slaves:2")
                    && s.contains(&format!("port={},state=online", replica1.addr.port()))
                    && s.contains(&format!("port={},state=online", replica2.addr.port()))
            }
            _ => false,
        }
    });

    // Write data and WAIT 2 so both replicas hold all baseline keys.
    assert_eq!(pc.send(&["SET", "ha:key1", "v1"]).await, Resp::ok());
    assert_eq!(pc.send(&["SET", "ha:key2", "v2"]).await, Resp::ok());
    let Resp::Integer(acked) = pc.send(&["WAIT", "2", "5000"]).await else {
        panic!("expected WAIT integer");
    };
    assert_eq!(acked, 2);

    // 2. Start 3 Sentinels monitoring `mymaster` with quorum=2, down-after-milliseconds=500.
    let mut sentinels = Vec::new();
    for i in 0..3 {
        let mut m = MonitoredMasterConfig::new("mymaster", "127.0.0.1", primary_addr.port(), 2);
        m.down_after_ms = 500;
        m.failover_timeout_ms = 5000;
        m.parallel_syncs = 1;
        let cfg = SentinelConfig {
            config_file: Some(dir.join(format!("sentinel-{i}.conf"))),
            masters: vec![m],
            ..SentinelConfig::default()
        };
        sentinels.push(SentinelNode::start(cfg).await);
    }

    // 3. Verify automatic replica discovery + peer Sentinel discovery via __sentinel__:hello + CKQUORUM.
    for (idx, s) in sentinels.iter().enumerate() {
        let mut sc = s.client().await;
        wait_until!(
            Duration::from_secs(6),
            format!("sentinel {idx} discovers 2 replicas and 2 peers"),
            {
                let reps_ok = matches!(
                    sc.send(&["SENTINEL", "REPLICAS", "mymaster"]).await,
                    Resp::Array(reps) if reps.len() == 2
                );
                let peers_ok = matches!(
                    sc.send(&["SENTINEL", "SENTINELS", "mymaster"]).await,
                    Resp::Array(peers) if peers.len() == 2
                );
                reps_ok && peers_ok
            }
        );

        let Resp::Simple(ck) = sc.send(&["SENTINEL", "CKQUORUM", "mymaster"]).await else {
            panic!("expected OK CKQUORUM on sentinel {idx}");
        };
        assert!(
            String::from_utf8_lossy(&ck).starts_with("OK 3 usable Sentinels."),
            "unexpected CKQUORUM: {}",
            String::from_utf8_lossy(&ck)
        );
    }

    // 4. Subscribe a client to `+switch-master` on sentinel 0 before killing primary.
    let mut sub = sentinels[0].client().await;
    let sub_ack = sub.send(&["SUBSCRIBE", "+switch-master"]).await;
    assert_eq!(
        sub_ack,
        Resp::Array(vec![
            Resp::bulk("subscribe"),
            Resp::bulk("+switch-master"),
            Resp::Integer(1),
        ])
    );

    // 5. Kill the Primary!
    drop(pc);
    primary.shutdown().await;

    // 6. Verify `+switch-master` event arrives on the subscriber client!
    let switch_msg = sub.read_reply(Duration::from_secs(10)).await;
    let Resp::Array(parts) = switch_msg else {
        panic!("expected pubsub message array, got {switch_msg:?}");
    };
    assert_eq!(parts.len(), 3);
    assert_eq!(parts[0], Resp::bulk("message"));
    assert_eq!(parts[1], Resp::bulk("+switch-master"));
    let Resp::Bulk(payload_bytes) = &parts[2] else {
        panic!("expected bulk payload");
    };
    let payload = String::from_utf8_lossy(payload_bytes).into_owned();
    let tokens: Vec<&str> = payload.split_whitespace().collect();
    assert_eq!(tokens.len(), 5, "unexpected +switch-master payload: {payload}");
    assert_eq!(tokens[0], "mymaster");
    assert_eq!(tokens[1], "127.0.0.1");
    assert_eq!(tokens[2], primary_addr.port().to_string());
    assert_eq!(tokens[3], "127.0.0.1");
    let new_master_port: u16 = tokens[4].parse().unwrap();
    assert!(
        new_master_port == replica1.addr.port() || new_master_port == replica2.addr.port(),
        "promoted port {new_master_port} is neither replica1 ({}) nor replica2 ({})",
        replica1.addr.port(),
        replica2.addr.port()
    );
    let sibling_port = if new_master_port == replica1.addr.port() {
        replica2.addr.port()
    } else {
        replica1.addr.port()
    };

    // 7. All 3 Sentinels must agree on the new master address & persisted sentinel.conf!
    for (idx, s) in sentinels.iter().enumerate() {
        let mut sc = s.client().await;
        wait_until!(
            Duration::from_secs(6),
            format!("sentinel {idx} agrees on new master {new_master_port}"),
            {
                parse_master_addr(
                    sc.send(&["SENTINEL", "GET-MASTER-ADDR-BY-NAME", "mymaster"])
                        .await,
                ) == Some(("127.0.0.1".to_string(), new_master_port))
            }
        );

        let conf = parse_sentinel_conf(s.conf_path.as_ref().unwrap()).unwrap();
        assert_eq!(conf.masters[0].port, new_master_port);
        assert!(conf.masters[0].config_epoch >= 1);
    }

    // 8. Verify writes succeed on new primary and replicate to the sibling replica!
    let mut new_primary_client =
        Client::connect(SocketAddr::from(([127, 0, 0, 1], new_master_port))).await;
    let mut sibling_client =
        Client::connect(SocketAddr::from(([127, 0, 0, 1], sibling_port))).await;

    assert_eq!(
        new_primary_client.send(&["GET", "ha:key1"]).await,
        Resp::bulk("v1")
    );
    assert_eq!(
        new_primary_client.send(&["SET", "ha:after_failover", "promoted!"]).await,
        Resp::ok()
    );

    let catchup_deadline = Instant::now() + Duration::from_secs(6);
    loop {
        if sibling_client.send(&["GET", "ha:after_failover"]).await == Resp::bulk("promoted!") {
            break;
        }
        if Instant::now() >= catchup_deadline {
            let s_info = sibling_client.send(&["INFO", "replication"]).await;
            let p_info = new_primary_client.send(&["INFO", "replication"]).await;
            let mut masters = Vec::new();
            for s in &sentinels {
                let mut sc = s.client().await;
                masters.push(resp_to_kv_map(sc.send(&["WARDEN", "MASTER", "mymaster"]).await));
            }
            panic!(
                "sibling replica not caught up!\nnew_primary={new_master_port} sibling={sibling_port}\nprimary_info={p_info:?}\nsibling_info={s_info:?}\nsentinels={masters:?}"
            );
        }
        tokio::time::sleep(Duration::from_millis(25)).await;
    }

    // 9. Restart the old primary on its original port as a fresh master -> Sentinels
    //    must detect role:master mismatch and automatically demote it to replicate
    //    the new primary (split-brain prevention)!
    let restarted_old_primary = DataNode::start_on_addr(primary_addr, Options::default()).await;
    let mut old_client = restarted_old_primary.client().await;

    wait_until!(
        Duration::from_secs(6),
        "restarted old primary automatically demoted and synced",
        {
            match old_client.send(&["INFO", "replication"]).await {
                Resp::Bulk(info) => {
                    let s = String::from_utf8_lossy(&info);
                    s.contains("role:slave")
                        && s.contains(&format!("master_port:{new_master_port}"))
                        && s.contains("master_link_status:up")
                        && old_client.send(&["GET", "ha:after_failover"]).await
                            == Resp::bulk("promoted!")
                }
                _ => false,
            }
        }
    );

    for s in sentinels {
        s.shutdown().await;
    }
    restarted_old_primary.shutdown().await;
    replica1.shutdown().await;
    replica2.shutdown().await;
    let _ = std::fs::remove_dir_all(&dir);
}

// ----------------------------------------------------------------- Test 3

#[tokio::test]
async fn sentinel_manual_failover_command() {
    let dir = temp_dir("manual-failover");
    let primary = DataNode::start(Options::default()).await;
    let replica = DataNode::start(Options {
        replicaof: Some(("127.0.0.1".to_string(), primary.addr.port())),
        ..Options::default()
    })
    .await;

    let mut pc = primary.client().await;
    wait_until!(Duration::from_secs(5), "replica online", {
        match pc.send(&["INFO", "replication"]).await {
            Resp::Bulk(info) => String::from_utf8_lossy(&info).contains("connected_slaves:1"),
            _ => false,
        }
    });
    assert_eq!(pc.send(&["SET", "manual:before", "ok"]).await, Resp::ok());
    let _ = pc.send(&["WAIT", "1", "3000"]).await;

    // 3 Sentinels monitoring healthy primary.
    let mut sentinels = Vec::new();
    for i in 0..3 {
        let mut m = MonitoredMasterConfig::new("mymaster", "127.0.0.1", primary.addr.port(), 2);
        m.down_after_ms = 1000;
        m.failover_timeout_ms = 5000;
        let cfg = SentinelConfig {
            config_file: Some(dir.join(format!("sentinel-{i}.conf"))),
            masters: vec![m],
            ..SentinelConfig::default()
        };
        sentinels.push(SentinelNode::start(cfg).await);
    }

    // Wait for topology & peer discovery.
    for s in &sentinels {
        let mut sc = s.client().await;
        wait_until!(Duration::from_secs(6), "discover replica and peers", {
            let reps_ok = matches!(
                sc.send(&["SENTINEL", "REPLICAS", "mymaster"]).await,
                Resp::Array(reps) if reps.len() == 1
            );
            let peers_ok = matches!(
                sc.send(&["SENTINEL", "SENTINELS", "mymaster"]).await,
                Resp::Array(peers) if peers.len() == 2
            );
            reps_ok && peers_ok
        });
    }

    // Trigger manual failover while primary is completely healthy!
    let mut sc0 = sentinels[0].client().await;
    assert_eq!(
        sc0.send(&["SENTINEL", "FAILOVER", "mymaster"]).await,
        Resp::ok()
    );

    // All 3 Sentinels switch to the replica as the new master.
    for s in &sentinels {
        let mut sc = s.client().await;
        wait_until!(Duration::from_secs(8), "switch to replica", {
            parse_master_addr(
                sc.send(&["SENTINEL", "GET-MASTER-ADDR-BY-NAME", "mymaster"])
                    .await,
            ) == Some(("127.0.0.1".to_string(), replica.addr.port()))
        });
    }

    // Write on the newly promoted primary (former replica) and confirm former
    // primary was demoted and receives the write!
    let mut new_master = replica.client().await;
    assert_eq!(
        new_master.send(&["SET", "manual:after", "switched"]).await,
        Resp::ok()
    );
    wait_until!(
        Duration::from_secs(6),
        "old primary demoted to replica and synced",
        {
            match pc.send(&["INFO", "replication"]).await {
                Resp::Bulk(info) => {
                    let s = String::from_utf8_lossy(&info);
                    s.contains("role:slave")
                        && s.contains(&format!("master_port:{}", replica.addr.port()))
                        && pc.send(&["GET", "manual:after"]).await == Resp::bulk("switched")
                }
                _ => false,
            }
        }
    );

    for s in sentinels {
        s.shutdown().await;
    }
    primary.shutdown().await;
    replica.shutdown().await;
    let _ = std::fs::remove_dir_all(&dir);
}

// ----------------------------------------------------------------- Test 4

#[tokio::test]
async fn sentinel_auth_pass_and_minority_no_failover() {
    let dir = temp_dir("auth-minority");

    // Part A: Authenticated Primary + Replica + Sentinel with requirepass + auth-pass.
    let data_pass = "super-secret-data";
    let sent_pass = "super-secret-sentinel";

    let primary = DataNode::start(Options {
        requirepass: Some(data_pass.to_string()),
        masterauth: Some(data_pass.to_string()),
        ..Options::default()
    })
    .await;
    let primary_port = primary.addr.port();
    let replica = DataNode::start(Options {
        requirepass: Some(data_pass.to_string()),
        replicaof: Some(("127.0.0.1".to_string(), primary_port)),
        masterauth: Some(data_pass.to_string()),
        ..Options::default()
    })
    .await;

    let mut pc = primary.client().await;
    assert_eq!(pc.send(&["AUTH", data_pass]).await, Resp::ok());
    wait_until!(Duration::from_secs(5), "auth replica online", {
        match pc.send(&["INFO", "replication"]).await {
            Resp::Bulk(info) => String::from_utf8_lossy(&info).contains("connected_slaves:1"),
            _ => false,
        }
    });
    assert_eq!(pc.send(&["SET", "auth:k", "v"]).await, Resp::ok());
    let _ = pc.send(&["WAIT", "1", "3000"]).await;

    // Single isolated Sentinel with quorum=2 (minority!) + requirepass + auth-pass.
    let mut m = MonitoredMasterConfig::new("authmaster", "127.0.0.1", primary_port, 2);
    m.down_after_ms = 400;
    m.auth_pass = Some(data_pass.to_string());
    let cfg = SentinelConfig {
        config_file: Some(dir.join("sentinel-auth.conf")),
        requirepass: Some(sent_pass.to_string()),
        masters: vec![m],
        ..SentinelConfig::default()
    };
    let sentinel = SentinelNode::start(cfg).await;
    let mut sc = sentinel.client().await;

    // Unauthenticated client must receive NOAUTH.
    assert!(matches!(
        sc.send(&["SENTINEL", "MASTERS"]).await,
        Resp::Error(e) if e.starts_with(b"NOAUTH")
    ));
    assert!(matches!(
        sc.send(&["AUTH", "wrong"]).await,
        Resp::Error(e) if e.starts_with(b"WRONGPASS")
    ));
    assert_eq!(sc.send(&["AUTH", sent_pass]).await, Resp::ok());

    // Sentinel authenticates to primary with auth-pass and discovers the replica.
    wait_until!(Duration::from_secs(5), "auth sentinel discovers replica", {
        matches!(
            sc.send(&["SENTINEL", "REPLICAS", "authmaster"]).await,
            Resp::Array(reps) if reps.len() == 1
        )
    });

    // CKQUORUM must report NOQUORUM because quorum=2 and only 1 sentinel exists.
    assert!(matches!(
        sc.send(&["SENTINEL", "CKQUORUM", "authmaster"]).await,
        Resp::Error(e) if e.starts_with(b"NOQUORUM")
    ));

    // Kill the primary: isolated sentinel must mark SDOWN only, NEVER ODOWN, and NEVER promote!
    drop(pc);
    primary.shutdown().await;

    wait_until!(Duration::from_secs(4), "master enters s_down", {
        let map = resp_to_kv_map(sc.send(&["SENTINEL", "MASTER", "authmaster"]).await);
        map.get("flags").is_some_and(|f| f.contains("s_down"))
    });

    // Wait well beyond down-after-milliseconds (400ms) and verify NO o_down and NO promotion!
    tokio::time::sleep(Duration::from_millis(900)).await;
    let map = resp_to_kv_map(sc.send(&["SENTINEL", "MASTER", "authmaster"]).await);
    let flags = map.get("flags").unwrap();
    assert!(flags.contains("s_down"), "expected s_down, got {flags}");
    assert!(!flags.contains("o_down"), "isolated minority must NOT mark o_down: {flags}");
    assert_eq!(
        parse_master_addr(
            sc.send(&["SENTINEL", "GET-MASTER-ADDR-BY-NAME", "authmaster"])
                .await
        ),
        Some(("127.0.0.1".to_string(), primary_port)),
        "isolated minority must NOT fail over"
    );

    // Replica must still be a slave (never promoted).
    let mut rc = replica.client().await;
    assert_eq!(rc.send(&["AUTH", data_pass]).await, Resp::ok());
    let Resp::Bulk(rinfo) = rc.send(&["INFO", "replication"]).await else {
        panic!("expected INFO");
    };
    assert!(String::from_utf8_lossy(&rinfo).contains("role:slave"));

    // Now lower quorum to 1 dynamically via SENTINEL SET -> authenticated failover succeeds!
    assert_eq!(
        sc.send(&["SENTINEL", "SET", "authmaster", "quorum", "1"]).await,
        Resp::ok()
    );
    wait_until!(
        Duration::from_secs(6),
        "authenticated failover promotes replica once quorum=1",
        {
            parse_master_addr(
                sc.send(&["SENTINEL", "GET-MASTER-ADDR-BY-NAME", "authmaster"])
                    .await,
            ) == Some(("127.0.0.1".to_string(), replica.addr.port()))
        }
    );
    assert_eq!(rc.send(&["SET", "auth:promoted", "yes"]).await, Resp::ok());
    assert_eq!(rc.send(&["GET", "auth:k"]).await, Resp::bulk("v"));

    sentinel.shutdown().await;
    replica.shutdown().await;
    let _ = std::fs::remove_dir_all(&dir);
}

// ----------------------------------------------------------------- Test 5

#[tokio::test]
async fn sentinel_cli_binary_flag_and_conf_startup() {
    let dir = temp_dir("cli-binary");
    let conf_path = dir.join("sentinel.conf");
    let primary = DataNode::start(Options::default()).await;

    // Pick a free ephemeral port for the sentinel subprocess.
    let probe = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let sentinel_port = probe.local_addr().unwrap().port();
    drop(probe);

    std::fs::write(
        &conf_path,
        format!(
            "bind 127.0.0.1\n\
             port 26379\n\
             sentinel monitor climaster 127.0.0.1 {} 1\n\
             sentinel down-after-milliseconds climaster 1000\n",
            primary.addr.port()
        ),
    )
    .unwrap();

    let bin = env!("CARGO_BIN_EXE_cachyon");
    let mut child = Command::new(bin)
        .arg("--sentinel")
        .arg(&conf_path)
        .arg("--port")
        .arg(sentinel_port.to_string())
        .arg("--bind")
        .arg("127.0.0.1")
        .stdout(Stdio::null())
        .stderr(Stdio::null())
        .spawn()
        .expect("spawn cachyon --sentinel");

    let addr = SocketAddr::from(([127, 0, 0, 1], sentinel_port));
    let connect_deadline = Instant::now() + Duration::from_secs(5);
    let mut client = loop {
        match TcpStream::connect(addr).await {
            Ok(stream) => {
                break Client {
                    stream,
                    buf: BytesMut::with_capacity(4096),
                };
            }
            Err(_) => {
                assert!(
                    Instant::now() < connect_deadline,
                    "timed out connecting to cachyon --sentinel on {addr}"
                );
                tokio::time::sleep(Duration::from_millis(30)).await;
            }
        }
    };

    assert_eq!(client.send(&["PING"]).await, Resp::simple("PONG"));
    assert_eq!(
        client.send(&["ROLE"]).await,
        Resp::Array(vec![
            Resp::bulk("sentinel"),
            Resp::Array(vec![Resp::bulk("climaster")])
        ])
    );
    assert_eq!(
        parse_master_addr(
            client
                .send(&["SENTINEL", "GET-MASTER-ADDR-BY-NAME", "climaster"])
                .await
        ),
        Some(("127.0.0.1".to_string(), primary.addr.port()))
    );

    // Clean shutdown via SHUTDOWN command.
    let _ = client.send(&["SHUTDOWN"]).await;
    let status = tokio::task::spawn_blocking(move || child.wait())
        .await
        .unwrap()
        .unwrap();
    assert!(status.success(), "sentinel binary did not exit cleanly: {status}");

    primary.shutdown().await;
    let _ = std::fs::remove_dir_all(&dir);
}

// ----------------------------------------------------------------- Test 6

#[tokio::test]
async fn warden_cli_flag_warden_conf_and_warden_commands() {
    let dir = temp_dir("warden-cli");
    let conf_path = dir.join("warden.conf");
    let primary = DataNode::start(Options::default()).await;

    let probe = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let warden_port = probe.local_addr().unwrap().port();
    drop(probe);

    std::fs::write(
        &conf_path,
        format!(
            "bind 127.0.0.1\n\
             port 26379\n\
             warden monitor primary-a 127.0.0.1 {} 1\n\
             warden down-after-milliseconds primary-a 1000\n",
            primary.addr.port()
        ),
    )
    .unwrap();

    let bin = env!("CARGO_BIN_EXE_cachyon");
    let mut child = Command::new(bin)
        .arg("--warden")
        .arg(&conf_path)
        .arg("--port")
        .arg(warden_port.to_string())
        .arg("--bind")
        .arg("127.0.0.1")
        .stdout(Stdio::null())
        .stderr(Stdio::null())
        .spawn()
        .expect("spawn cachyon --warden");

    let addr = SocketAddr::from(([127, 0, 0, 1], warden_port));
    let connect_deadline = Instant::now() + Duration::from_secs(5);
    let mut client = loop {
        match TcpStream::connect(addr).await {
            Ok(stream) => {
                break Client {
                    stream,
                    buf: BytesMut::with_capacity(4096),
                };
            }
            Err(_) => {
                assert!(
                    Instant::now() < connect_deadline,
                    "timed out connecting to cachyon --warden on {addr}"
                );
                tokio::time::sleep(Duration::from_millis(30)).await;
            }
        }
    };

    assert_eq!(client.send(&["PING"]).await, Resp::simple("PONG"));
    // Both WARDEN and SENTINEL wire commands work seamlessly.
    assert_eq!(
        parse_master_addr(
            client
                .send(&["WARDEN", "GET-MASTER-ADDR-BY-NAME", "primary-a"])
                .await
        ),
        Some(("127.0.0.1".to_string(), primary.addr.port()))
    );
    assert_eq!(
        parse_master_addr(
            client
                .send(&["SENTINEL", "GET-MASTER-ADDR-BY-NAME", "primary-a"])
                .await
        ),
        Some(("127.0.0.1".to_string(), primary.addr.port()))
    );

    let _ = client.send(&["SHUTDOWN"]).await;
    let status = tokio::task::spawn_blocking(move || child.wait())
        .await
        .unwrap()
        .unwrap();
    assert!(status.success(), "warden binary did not exit cleanly: {status}");

    primary.shutdown().await;
    let _ = std::fs::remove_dir_all(&dir);
}

// ----------------------------------------------------------------- Test 7: Level 1 Quorum Lease Self-Fencing

/// Controllable TCP proxy used to simulate an asymmetric network partition
/// between Wardens and the Primary while a direct minority client can still
/// reach the isolated Primary.
struct PartitionProxy {
    addr: SocketAddr,
    blackhole: tokio::sync::watch::Sender<bool>,
    task: tokio::task::JoinHandle<()>,
}

impl PartitionProxy {
    async fn start(target: SocketAddr) -> Self {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let (blackhole_tx, mut blackhole_rx) = tokio::sync::watch::channel(false);
        let task = tokio::spawn(async move {
            loop {
                let Ok((mut inbound, _)) = listener.accept().await else {
                    break;
                };
                if *blackhole_rx.borrow() {
                    drop(inbound);
                    continue;
                }
                let mut rx = blackhole_rx.clone();
                tokio::spawn(async move {
                    let Ok(mut outbound) = TcpStream::connect(target).await else {
                        return;
                    };
                    tokio::select! {
                        _ = tokio::io::copy_bidirectional(&mut inbound, &mut outbound) => {}
                        _ = async {
                            while rx.changed().await.is_ok() {
                                if *rx.borrow() {
                                    break;
                                }
                            }
                        } => {}
                    }
                });
                let _ = &mut blackhole_rx;
            }
        });
        Self {
            addr,
            blackhole: blackhole_tx,
            task,
        }
    }

    fn set_blackhole(&self, blocked: bool) {
        let _ = self.blackhole.send(blocked);
    }
}

impl Drop for PartitionProxy {
    fn drop(&mut self) {
        self.task.abort();
    }
}

#[tokio::test]
async fn warden_quorum_lease_prevents_split_brain_writes_on_partition() {
    let dir = temp_dir("quorum-lease-partition");

    // 1. Start Primary + 2 Replicas + controllable TCP partition proxy in front
    //    of Primary for the Warden links.
    let primary = DataNode::start(Options::default()).await;
    let proxy = PartitionProxy::start(primary.addr).await;
    let replica1 = DataNode::start(Options {
        replicaof: Some(("127.0.0.1".to_string(), primary.addr.port())),
        ..Options::default()
    })
    .await;
    let replica2 = DataNode::start(Options {
        replicaof: Some(("127.0.0.1".to_string(), primary.addr.port())),
        ..Options::default()
    })
    .await;

    // Minority client connects directly to primary (survives the Warden partition).
    let mut minority_client = primary.client().await;
    wait_until!(Duration::from_secs(5), "both replicas online", {
        match minority_client.send(&["INFO", "replication"]).await {
            Resp::Bulk(info) => String::from_utf8_lossy(&info).contains("connected_slaves:2"),
            _ => false,
        }
    });
    assert_eq!(
        minority_client.send(&["SET", "lease:seed", "v0"]).await,
        Resp::ok()
    );
    assert_eq!(
        minority_client.send(&["WAIT", "2", "3000"]).await,
        Resp::Integer(2)
    );

    // 2. Start 3 Wardens (quorum=2, down_after_ms=800 -> lease_ms=640) monitoring
    //    Primary via the partition proxy.
    let mut wardens = Vec::new();
    for i in 0..3 {
        let mut m = MonitoredMasterConfig::new("mymaster", "127.0.0.1", proxy.addr.port(), 2);
        m.down_after_ms = 800;
        m.failover_timeout_ms = 5000;
        m.parallel_syncs = 1;
        let cfg = SentinelConfig {
            config_file: Some(dir.join(format!("warden-{i}.conf"))),
            masters: vec![m],
            ..SentinelConfig::default()
        };
        wardens.push(SentinelNode::start(cfg).await);
    }

    // Wait for topology discovery AND quorum lease arming on Primary.
    for (idx, w) in wardens.iter().enumerate() {
        let mut wc = w.client().await;
        wait_until!(
            Duration::from_secs(6),
            format!("warden {idx} discovers 2 replicas and 2 peers"),
            {
                let reps_ok = matches!(
                    wc.send(&["WARDEN", "REPLICAS", "mymaster"]).await,
                    Resp::Array(reps) if reps.len() == 2
                );
                let peers_ok = matches!(
                    wc.send(&["WARDEN", "SENTINELS", "mymaster"]).await,
                    Resp::Array(peers) if peers.len() == 2
                );
                reps_ok && peers_ok
            }
        );
    }

    wait_until!(Duration::from_secs(4), "primary arms Warden quorum lease", {
        match minority_client.send(&["INFO", "replication"]).await {
            Resp::Bulk(info) => {
                let s = String::from_utf8_lossy(&info);
                s.contains("warden_lease_active:1") && s.contains("warden_fenced:0")
            }
            _ => false,
        }
    });
    assert_eq!(
        minority_client.send(&["SET", "lease:armed", "ok"]).await,
        Resp::ok()
    );

    // Subscribe to +switch-master on Warden 0 to timestamp exact promotion.
    let mut sub = wardens[0].client().await;
    assert!(matches!(
        sub.send(&["SUBSCRIBE", "+switch-master"]).await,
        Resp::Array(_)
    ));

    // 3. Simulate an asymmetric partition: blackhole all 3 Wardens from Primary
    //    while ALSO having a simulated minority-side 1-of-3 Warden keep trying
    //    to renew Primary's lease (1 < quorum 2) AND a minority client hammering
    //    writes directly against Primary!
    let stop_minority_renew = Arc::new(std::sync::atomic::AtomicBool::new(false));
    let renew_flag = Arc::clone(&stop_minority_renew);
    let primary_addr = primary.addr;
    let minority_renewer = tokio::spawn(async move {
        let mut c = Client::connect(primary_addr).await;
        while !renew_flag.load(std::sync::atomic::Ordering::Relaxed) {
            let _ = c
                .send(&["REPLCONF", "WARDEN-LEASE", "minority-warden", "0", "2", "640"])
                .await;
            tokio::time::sleep(Duration::from_millis(120)).await;
        }
    });

    proxy.set_blackhole(true);

    let (fence_tx, fence_rx) = oneshot::channel::<Instant>();
    let post_fence_accepted = Arc::new(std::sync::atomic::AtomicUsize::new(0));
    let post_fence_counter = Arc::clone(&post_fence_accepted);
    let stop_writer = Arc::new(std::sync::atomic::AtomicBool::new(false));
    let writer_flag = Arc::clone(&stop_writer);

    let writer_task = tokio::spawn(async move {
        let mut fence_tx = Some(fence_tx);
        let mut fenced = false;
        let mut seq = 0u64;
        while !writer_flag.load(std::sync::atomic::Ordering::Relaxed) {
            let key = format!("split:{seq}");
            let reply = minority_client.send(&["SET", &key, "v"]).await;
            seq += 1;
            match reply {
                Resp::Error(e) if e.starts_with(b"READONLY Warden quorum lease expired") => {
                    if !fenced {
                        fenced = true;
                        if let Some(tx) = fence_tx.take() {
                            let _ = tx.send(Instant::now());
                        }
                    }
                }
                Resp::Simple(s) if s == b"OK".as_slice() => {
                    if fenced {
                        post_fence_counter.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
                    }
                }
                other => panic!("unexpected reply from partitioned primary: {other:?}"),
            }
            tokio::time::sleep(Duration::from_millis(15)).await;
        }
        minority_client
    });

    // Wait for +switch-master from Warden 0 and record promotion timestamp.
    let switch_msg = sub.read_reply(Duration::from_secs(10)).await;
    let t_promote = Instant::now();
    let t_fence = tokio::time::timeout(Duration::from_secs(2), fence_rx)
        .await
        .expect("primary must self-fence on partition")
        .expect("fence timestamp channel");

    // Fundamental split-brain invariant: old primary self-fenced strictly BEFORE promotion!
    assert!(
        t_fence < t_promote,
        "split-brain violation: primary fenced {:?} AFTER promotion",
        t_fence.saturating_duration_since(t_promote)
    );
    // Keep hammering for 250ms after promotion to verify zero post-fence writes sneak through.
    tokio::time::sleep(Duration::from_millis(250)).await;
    stop_writer.store(true, std::sync::atomic::Ordering::Relaxed);
    stop_minority_renew.store(true, std::sync::atomic::Ordering::Relaxed);
    let mut minority_client = writer_task.await.unwrap();
    let _ = minority_renewer.await;
    assert_eq!(
        post_fence_accepted.load(std::sync::atomic::Ordering::Relaxed),
        0,
        "isolated old primary must accept ZERO writes after fencing"
    );

    // Reads on the fenced old primary still work cleanly, and INFO reports warden_fenced:1.
    assert_eq!(
        minority_client.send(&["GET", "lease:seed"]).await,
        Resp::bulk("v0")
    );
    let Resp::Bulk(fenced_info) = minority_client.send(&["INFO", "replication"]).await else {
        panic!("expected INFO");
    };
    let fenced_info_str = String::from_utf8_lossy(&fenced_info);
    assert!(fenced_info_str.contains("warden_lease_active:1"));
    assert!(fenced_info_str.contains("warden_fenced:1"));

    // Extract newly promoted master port from +switch-master.
    let Resp::Array(parts) = switch_msg else {
        panic!("expected pubsub message array, got {switch_msg:?}");
    };
    let Resp::Bulk(payload_bytes) = &parts[2] else {
        panic!("expected bulk payload");
    };
    let payload = String::from_utf8_lossy(payload_bytes).into_owned();
    let tokens: Vec<&str> = payload.split_whitespace().collect();
    let new_master_port: u16 = tokens[4].parse().unwrap();
    assert!(
        new_master_port == replica1.addr.port() || new_master_port == replica2.addr.port(),
        "unexpected promoted port {new_master_port}"
    );

    // 4. Verify the newly promoted primary accepts writes and arms its own quorum lease!
    let mut new_primary_client =
        Client::connect(SocketAddr::from(([127, 0, 0, 1], new_master_port))).await;
    assert_eq!(
        new_primary_client
            .send(&["SET", "after:partition", "new_primary_ok"])
            .await,
        Resp::ok()
    );
    wait_until!(
        Duration::from_secs(6),
        "newly promoted primary arms Warden quorum lease at epoch >= 1",
        {
            match new_primary_client.send(&["INFO", "replication"]).await {
                Resp::Bulk(info) => {
                    let s = String::from_utf8_lossy(&info);
                    s.contains("warden_lease_active:1")
                        && s.contains("warden_fenced:0")
                        && !s.contains("warden_lease_epoch:0")
                }
                _ => false,
            }
        }
    );

    // 5. Heal the network partition -> Wardens automatically demote the old
    //    primary to replicate the new primary and converge its data.
    proxy.set_blackhole(false);
    wait_until!(
        Duration::from_secs(6),
        "healed old primary automatically demoted and synced",
        {
            match minority_client.send(&["INFO", "replication"]).await {
                Resp::Bulk(info) => {
                    let s = String::from_utf8_lossy(&info);
                    s.contains("role:slave")
                        && s.contains(&format!("master_port:{new_master_port}"))
                        && s.contains("master_link_status:up")
                        && minority_client.send(&["GET", "after:partition"]).await
                            == Resp::bulk("new_primary_ok")
                }
                _ => false,
            }
        }
    );

    for w in wardens {
        w.shutdown().await;
    }
    drop(proxy);
    primary.shutdown().await;
    replica1.shutdown().await;
    replica2.shutdown().await;
    let _ = std::fs::remove_dir_all(&dir);
}

#[tokio::test]
async fn warden_quorum_lease_config_and_dynamic_toggle() {
    let dir = temp_dir("quorum-lease-toggle");
    let primary = DataNode::start(Options::default()).await;
    let mut pc = primary.client().await;

    // Start single Warden (quorum=1, down_after_ms=600) with quorum-lease enabled by default.
    let mut m = MonitoredMasterConfig::new("toggle-master", "127.0.0.1", primary.addr.port(), 1);
    m.down_after_ms = 600;
    let conf_path = dir.join("warden.conf");
    let cfg = SentinelConfig {
        config_file: Some(conf_path.clone()),
        masters: vec![m],
        ..SentinelConfig::default()
    };
    let warden = SentinelNode::start(cfg).await;
    let mut wc = warden.client().await;

    wait_until!(Duration::from_secs(4), "quorum lease armed on primary", {
        match pc.send(&["INFO", "replication"]).await {
            Resp::Bulk(info) => String::from_utf8_lossy(&info).contains("warden_lease_active:1"),
            _ => false,
        }
    });

    // Dynamically disable quorum-lease -> Warden persists `warden quorum-lease ... no`
    // and disarms the primary's lease so writes stay allowed without renewals.
    assert_eq!(
        wc.send(&["WARDEN", "SET", "toggle-master", "quorum-lease", "no"])
            .await,
        Resp::ok()
    );
    let parsed = parse_sentinel_conf(&conf_path).unwrap();
    assert!(!parsed.masters[0].quorum_lease);

    wait_until!(Duration::from_secs(4), "primary lease disarmed", {
        match pc.send(&["INFO", "replication"]).await {
            Resp::Bulk(info) => !String::from_utf8_lossy(&info).contains("warden_lease_active"),
            _ => false,
        }
    });
    assert_eq!(pc.send(&["SET", "after:off", "ok"]).await, Resp::ok());

    // Re-enable quorum-lease dynamically -> primary re-arms.
    assert_eq!(
        wc.send(&["WARDEN", "SET", "toggle-master", "quorum-lease", "yes"])
            .await,
        Resp::ok()
    );
    let parsed = parse_sentinel_conf(&conf_path).unwrap();
    assert!(parsed.masters[0].quorum_lease);

    wait_until!(Duration::from_secs(4), "primary lease re-armed", {
        match pc.send(&["INFO", "replication"]).await {
            Resp::Bulk(info) => {
                let s = String::from_utf8_lossy(&info);
                s.contains("warden_lease_active:1") && s.contains("warden_fenced:0")
            }
            _ => false,
        }
    });

    warden.shutdown().await;
    primary.shutdown().await;
    let _ = std::fs::remove_dir_all(&dir);
}

#[tokio::test]
async fn healed_minority_warden_never_demotes_promoted_primary_and_converges_immediately() {
    let dir = temp_dir("minority-warden-heal");

    // 1. Start Primary P, partition proxy p_proxy -> P, and Replica R replicating P via p_proxy.
    let primary = DataNode::start(Options::default()).await;
    let p_proxy = PartitionProxy::start(primary.addr).await;
    let replica = DataNode::start(Options {
        replicaof: Some(("127.0.0.1".to_string(), p_proxy.addr.port())),
        ..Options::default()
    })
    .await;

    let mut pc = primary.client().await;
    let mut rc = replica.client().await;
    wait_until!(Duration::from_secs(5), "replica online on primary", {
        match pc.send(&["INFO", "replication"]).await {
            Resp::Bulk(info) => String::from_utf8_lossy(&info).contains("connected_slaves:1"),
            _ => false,
        }
    });
    assert_eq!(pc.send(&["SET", "heal:seed", "v0"]).await, Resp::ok());
    assert_eq!(pc.send(&["WAIT", "1", "3000"]).await, Resp::Integer(1));

    // 2. Start 3 Wardens (W0, W1, W2; quorum=2, down_after_ms=600) monitoring P via p_proxy.
    let mut wardens = Vec::new();
    for i in 0..3 {
        let mut m = MonitoredMasterConfig::new("mymaster", "127.0.0.1", p_proxy.addr.port(), 2);
        m.down_after_ms = 600;
        m.failover_timeout_ms = 5000;
        m.parallel_syncs = 1;
        let cfg = SentinelConfig {
            config_file: Some(dir.join(format!("warden-{i}.conf"))),
            masters: vec![m],
            ..SentinelConfig::default()
        };
        wardens.push(SentinelNode::start(cfg).await);
    }

    for (idx, w) in wardens.iter().enumerate() {
        let mut wc = w.client().await;
        wait_until!(
            Duration::from_secs(6),
            format!("warden {idx} discovers replica and 2 peers"),
            {
                let reps_ok = matches!(
                    wc.send(&["WARDEN", "REPLICAS", "mymaster"]).await,
                    Resp::Array(reps) if reps.len() == 1
                );
                let peers_ok = matches!(
                    wc.send(&["WARDEN", "SENTINELS", "mymaster"]).await,
                    Resp::Array(peers) if peers.len() == 2
                );
                reps_ok && peers_ok
            }
        );
    }

    wait_until!(Duration::from_secs(4), "primary arms Warden quorum lease", {
        match pc.send(&["INFO", "replication"]).await {
            Resp::Bulk(info) => {
                let s = String::from_utf8_lossy(&info);
                s.contains("warden_lease_active:1") && s.contains("warden_fenced:0")
            }
            _ => false,
        }
    });

    // Save W2's stale pre-partition config (config_epoch=0, knows P + R + peers W0/W1),
    // pointing its monitored master directly at P's real port (modeling Minority Warden
    // colocated with P on the isolated side of the partition).
    let w2_stale_conf_path = wardens[2].conf_path.clone().unwrap();
    let mut w2_stale_cfg = parse_sentinel_conf(&w2_stale_conf_path).unwrap();
    assert_eq!(w2_stale_cfg.masters[0].config_epoch, 0);
    w2_stale_cfg.masters[0].ip = "127.0.0.1".to_string();
    w2_stale_cfg.masters[0].port = primary.addr.port();

    // Isolate W2 (shut down during partition so it stays frozen at config_epoch=0 while
    // majority W0 & W1 promote R) and blackhole p_proxy.
    let w2_old = wardens.pop().unwrap();
    w2_old.shutdown().await;
    p_proxy.set_blackhole(true);

    // 3. Majority W0 & W1 promote R at config_epoch >= 1 and arm R's Warden quorum lease.
    wait_until!(Duration::from_secs(8), "majority W0 promotes R", {
        let mut w0c = wardens[0].client().await;
        parse_master_addr(
            w0c.send(&["WARDEN", "GET-MASTER-ADDR-BY-NAME", "mymaster"])
                .await,
        ) == Some(("127.0.0.1".to_string(), replica.addr.port()))
    });
    wait_until!(Duration::from_secs(5), "promoted R arms lease at epoch >= 1", {
        match rc.send(&["INFO", "replication"]).await {
            Resp::Bulk(info) => {
                let s = String::from_utf8_lossy(&info);
                s.contains("role:master")
                    && s.contains("warden_lease_active:1")
                    && !s.contains("warden_lease_epoch:0")
            }
            _ => false,
        }
    });

    // 4. Start continuous writes hammering promoted R while we heal the partition and
    //    reconnect the stale minority Warden (config_epoch=0, seeing P healthy on Side A)!
    let stop_writer = Arc::new(std::sync::atomic::AtomicBool::new(false));
    let writer_stop = Arc::clone(&stop_writer);
    let write_errors = Arc::new(std::sync::atomic::AtomicUsize::new(0));
    let writer_errs = Arc::clone(&write_errors);
    let writes_ok = Arc::new(std::sync::atomic::AtomicUsize::new(0));
    let writer_ok = Arc::clone(&writes_ok);
    let r_addr = replica.addr;
    let writer = tokio::spawn(async move {
        let mut c = Client::connect(r_addr).await;
        let mut seq = 0u64;
        while !writer_stop.load(std::sync::atomic::Ordering::Relaxed) {
            let k = format!("heal:live:{seq}");
            let v = seq.to_string();
            match c.send(&["SET", &k, &v]).await {
                Resp::Simple(ok) if ok == b"OK".as_slice() => {
                    writer_ok.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
                }
                other => {
                    eprintln!("promoted primary write failed at seq {seq}: {other:?}");
                    writer_errs.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
                }
            }
            seq += 1;
            tokio::time::sleep(Duration::from_millis(2)).await;
        }
        seq
    });

    // Also test an isolated stale minority Warden with unreachable peers: it MUST NOT
    // demote R even though P is reachable on its side and peers are unreachable.
    let mut isolated_cfg = w2_stale_cfg.clone();
    isolated_cfg.config_file = Some(dir.join("warden-isolated.conf"));
    isolated_cfg.myid = "f".repeat(40);
    isolated_cfg.masters[0].known_sentinels = vec![
        ("127.0.0.1".to_string(), 1, "a".repeat(40)),
        ("127.0.0.1".to_string(), 2, "b".repeat(40)),
    ];
    let isolated_w = SentinelNode::start(isolated_cfg).await;
    tokio::time::sleep(Duration::from_millis(500)).await;
    isolated_w.shutdown().await;

    // Now reconnect the healed minority Warden W2 (with real W0/W1 peers) AND heal p_proxy!
    w2_stale_cfg.config_file = Some(dir.join("warden-2-healed.conf"));
    let w2_healed = SentinelNode::start(w2_stale_cfg).await;
    p_proxy.set_blackhole(false);

    // Minority W2 must converge quickly to promoted R without ever demoting R!
    wait_until!(Duration::from_secs(4), "healed minority W2 converges to R", {
        let mut w2c = w2_healed.client().await;
        parse_master_addr(
            w2c.send(&["WARDEN", "GET-MASTER-ADDR-BY-NAME", "mymaster"])
                .await,
        ) == Some(("127.0.0.1".to_string(), replica.addr.port()))
    });

    // Wait for old Primary P to auto-demote to role:slave replicating R.
    wait_until!(Duration::from_secs(6), "old P auto-demotes and syncs from R", {
        match pc.send(&["INFO", "replication"]).await {
            Resp::Bulk(info) => {
                let s = String::from_utf8_lossy(&info);
                s.contains("role:slave")
                    && s.contains(&format!("master_port:{}", replica.addr.port()))
                    && s.contains("master_link_status:up")
            }
            _ => false,
        }
    });

    // Let live writes continue a bit longer post-heal, then verify ZERO write errors!
    tokio::time::sleep(Duration::from_millis(300)).await;
    stop_writer.store(true, std::sync::atomic::Ordering::Relaxed);
    let total_sent = writer.await.unwrap();
    assert!(
        writes_ok.load(std::sync::atomic::Ordering::Relaxed) >= 50,
        "expected continuous writes during heal, got {total_sent}"
    );
    assert_eq!(
        write_errors.load(std::sync::atomic::Ordering::Relaxed),
        0,
        "promoted primary must suffer ZERO READONLY/demotion errors during partition heal"
    );

    // Final write on R replicates cleanly to demoted old P.
    assert_eq!(rc.send(&["SET", "heal:final", "converged"]).await, Resp::ok());
    assert_eq!(rc.send(&["WAIT", "1", "3000"]).await, Resp::Integer(1));
    assert_eq!(pc.send(&["GET", "heal:final"]).await, Resp::bulk("converged"));
    assert_eq!(pc.send(&["GET", "heal:seed"]).await, Resp::bulk("v0"));

    w2_healed.shutdown().await;
    for w in wardens {
        w.shutdown().await;
    }
    drop(p_proxy);
    primary.shutdown().await;
    replica.shutdown().await;
    let _ = std::fs::remove_dir_all(&dir);
}

/// TCP proxy that models `iptables DROP`: when blackholed, existing streams stop
/// forwarding bytes and newly accepted connections are held silently open (no
/// reply, no EOF) until the partition heals, forcing callers to wait their full
/// RPC timeout.
struct SilentBlackholeProxy {
    addr: SocketAddr,
    blackhole: tokio::sync::watch::Sender<bool>,
    task: tokio::task::JoinHandle<()>,
}

impl SilentBlackholeProxy {
    async fn start(target: SocketAddr) -> Self {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let (blackhole_tx, blackhole_rx) = tokio::sync::watch::channel(false);
        let task = tokio::spawn(async move {
            loop {
                let Ok((mut inbound, _)) = listener.accept().await else {
                    break;
                };
                let mut rx = blackhole_rx.clone();
                if *rx.borrow() {
                    // Hold socket silently open without responding until healed.
                    tokio::spawn(async move {
                        let _hold = inbound;
                        while rx.changed().await.is_ok() {
                            if !*rx.borrow() {
                                break;
                            }
                        }
                    });
                    continue;
                }
                tokio::spawn(async move {
                    let Ok(mut outbound) = TcpStream::connect(target).await else {
                        return;
                    };
                    tokio::select! {
                        _ = tokio::io::copy_bidirectional(&mut inbound, &mut outbound) => {}
                        _ = async {
                            while rx.changed().await.is_ok() {
                                if *rx.borrow() {
                                    break;
                                }
                            }
                        } => {
                            // Keep inbound silently stalled until healed so open
                            // connections also hit full RPC timeout.
                            drop(outbound);
                            let _hold = inbound;
                            while rx.changed().await.is_ok() {
                                if !*rx.borrow() {
                                    break;
                                }
                            }
                        }
                    }
                });
            }
        });
        Self {
            addr,
            blackhole: blackhole_tx,
            task,
        }
    }

    fn set_blackhole(&self, blocked: bool) {
        let _ = self.blackhole.send(blocked);
    }
}

impl Drop for SilentBlackholeProxy {
    fn drop(&mut self) {
        self.task.abort();
    }
}

#[tokio::test]
async fn blackholed_minority_peer_and_old_primary_never_stall_quorum_lease_on_promoted_primary() {
    let dir = temp_dir("blackhole-lease-renewal");

    // 1. Primary P behind SilentBlackholeProxy p_proxy; Replica R replicating P via p_proxy.
    let primary = DataNode::start(Options::default()).await;
    let p_proxy = SilentBlackholeProxy::start(primary.addr).await;
    let replica = DataNode::start(Options {
        replicaof: Some(("127.0.0.1".to_string(), p_proxy.addr.port())),
        ..Options::default()
    })
    .await;

    let mut pc = primary.client().await;
    let mut rc = replica.client().await;
    wait_until!(Duration::from_secs(5), "replica online on primary", {
        match pc.send(&["INFO", "replication"]).await {
            Resp::Bulk(info) => String::from_utf8_lossy(&info).contains("connected_slaves:1"),
            _ => false,
        }
    });
    assert_eq!(pc.send(&["SET", "bh:seed", "v0"]).await, Resp::ok());
    assert_eq!(pc.send(&["WAIT", "1", "3000"]).await, Resp::Integer(1));

    // 2. Start Minority Warden W0 behind SilentBlackholeProxy w0_proxy so W1 & W2
    //    probe W0 via w0_proxy (announcing w0_proxy's port).
    let w0_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let w0_real_addr = w0_listener.local_addr().unwrap();
    drop(w0_listener);
    let w0_proxy = SilentBlackholeProxy::start(w0_real_addr).await;

    let mut m0 = MonitoredMasterConfig::new("mymaster", "127.0.0.1", p_proxy.addr.port(), 2);
    m0.down_after_ms = 600;
    m0.failover_timeout_ms = 5000;
    m0.parallel_syncs = 1;
    let w0_cfg = SentinelConfig {
        port: w0_real_addr.port(),
        announce_ip: Some("127.0.0.1".to_string()),
        announce_port: Some(w0_proxy.addr.port()),
        config_file: Some(dir.join("warden-0.conf")),
        masters: vec![m0],
        ..SentinelConfig::default()
    };
    let w0 = SentinelNode::start(w0_cfg).await;

    let mut majority_wardens = Vec::new();
    for i in 1..=2 {
        let mut m = MonitoredMasterConfig::new("mymaster", "127.0.0.1", p_proxy.addr.port(), 2);
        m.down_after_ms = 600;
        m.failover_timeout_ms = 5000;
        m.parallel_syncs = 1;
        let cfg = SentinelConfig {
            config_file: Some(dir.join(format!("warden-{i}.conf"))),
            masters: vec![m],
            ..SentinelConfig::default()
        };
        majority_wardens.push(SentinelNode::start(cfg).await);
    }

    for (label, w) in [("W0", &w0), ("W1", &majority_wardens[0]), ("W2", &majority_wardens[1])] {
        let mut wc = w.client().await;
        wait_until!(
            Duration::from_secs(6),
            format!("{label} discovers replica and 2 peers"),
            {
                let reps_ok = matches!(
                    wc.send(&["WARDEN", "REPLICAS", "mymaster"]).await,
                    Resp::Array(reps) if reps.len() == 1
                );
                let peers_ok = matches!(
                    wc.send(&["WARDEN", "SENTINELS", "mymaster"]).await,
                    Resp::Array(peers) if peers.len() == 2
                );
                reps_ok && peers_ok
            }
        );
    }

    wait_until!(Duration::from_secs(4), "primary arms Warden quorum lease", {
        match pc.send(&["INFO", "replication"]).await {
            Resp::Bulk(info) => {
                let s = String::from_utf8_lossy(&info);
                s.contains("warden_lease_active:1") && s.contains("warden_fenced:0")
            }
            _ => false,
        }
    });

    // 3. Silently blackhole BOTH p_proxy (old Primary) and w0_proxy (Minority Warden W0).
    //    With down_after_ms=600, lease_ms=480ms and rpc_timeout=300ms: if probe_peers
    //    (300ms) + probe_replicas (300ms) blocked primary lease renewal, promoted R's
    //    480ms lease would expire every ~750ms!
    p_proxy.set_blackhole(true);
    w0_proxy.set_blackhole(true);

    wait_until!(Duration::from_secs(8), "majority promotes R to master", {
        let mut w1c = majority_wardens[0].client().await;
        parse_master_addr(
            w1c.send(&["WARDEN", "GET-MASTER-ADDR-BY-NAME", "mymaster"])
                .await,
        ) == Some(("127.0.0.1".to_string(), replica.addr.port()))
    });
    wait_until!(Duration::from_secs(5), "promoted R arms Warden quorum lease", {
        match rc.send(&["INFO", "replication"]).await {
            Resp::Bulk(info) => {
                let s = String::from_utf8_lossy(&info);
                s.contains("role:master")
                    && s.contains("warden_lease_active:1")
                    && s.contains("warden_fenced:0")
            }
            _ => false,
        }
    });

    // 4. Hammer promoted R every 25ms for 2,500ms (> 5 full 480ms lease windows) while
    //    BOTH p_proxy and w0_proxy remain silently blackholed. Every SET must return +OK!
    let mut seq = 0u64;
    let bh_deadline = Instant::now() + Duration::from_millis(2500);
    while Instant::now() < bh_deadline {
        let k = format!("bh:live:{seq}");
        let v = seq.to_string();
        let reply = rc.send(&["SET", &k, &v]).await;
        assert_eq!(
            reply,
            Resp::ok(),
            "promoted R suffered lease expiration / error during blackhole at seq {seq}: {reply:?}"
        );
        seq += 1;
        tokio::time::sleep(Duration::from_millis(25)).await;
    }
    assert!(seq >= 40, "expected >= 40 continuous writes during blackhole, got {seq}");

    // 5. Heal both blackholes while continuing writes for 1,500ms; verify 0 errors across heal.
    p_proxy.set_blackhole(false);
    w0_proxy.set_blackhole(false);
    let heal_deadline = Instant::now() + Duration::from_millis(1500);
    while Instant::now() < heal_deadline {
        let k = format!("bh:heal:{seq}");
        let v = seq.to_string();
        let reply = rc.send(&["SET", &k, &v]).await;
        assert_eq!(
            reply,
            Resp::ok(),
            "promoted R suffered error across partition heal at seq {seq}: {reply:?}"
        );
        seq += 1;
        tokio::time::sleep(Duration::from_millis(25)).await;
    }

    // 6. All 3 Wardens converge on R and old P auto-demotes to role:slave of R.
    for (label, w) in [("W0", &w0), ("W1", &majority_wardens[0]), ("W2", &majority_wardens[1])] {
        let mut wc = w.client().await;
        wait_until!(
            Duration::from_secs(6),
            format!("{label} converges on promoted R"),
            parse_master_addr(
                wc.send(&["WARDEN", "GET-MASTER-ADDR-BY-NAME", "mymaster"])
                    .await,
            ) == Some(("127.0.0.1".to_string(), replica.addr.port()))
        );
    }
    wait_until!(Duration::from_secs(6), "old P auto-demotes and syncs from R", {
        match pc.send(&["INFO", "replication"]).await {
            Resp::Bulk(info) => {
                let s = String::from_utf8_lossy(&info);
                s.contains("role:slave")
                    && s.contains(&format!("master_port:{}", replica.addr.port()))
                    && s.contains("master_link_status:up")
            }
            _ => false,
        }
    });

    assert_eq!(rc.send(&["SET", "bh:final", "ok"]).await, Resp::ok());
    assert_eq!(rc.send(&["WAIT", "1", "3000"]).await, Resp::Integer(1));
    assert_eq!(pc.send(&["GET", "bh:final"]).await, Resp::bulk("ok"));
    assert_eq!(pc.send(&["GET", "bh:seed"]).await, Resp::bulk("v0"));

    w0.shutdown().await;
    for w in majority_wardens {
        w.shutdown().await;
    }
    drop(w0_proxy);
    drop(p_proxy);
    primary.shutdown().await;
    replica.shutdown().await;
    let _ = std::fs::remove_dir_all(&dir);
}
