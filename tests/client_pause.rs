//! Real-TCP integration tests for `CLIENT PAUSE`, `CLIENT UNPAUSE`, and
//! truthful `CLIENT LIST` / `CLIENT INFO` fields.

use cachyon::engine::Engine;
use cachyon::server;
use cachyon::store::Store;
use std::collections::HashMap;
use std::net::SocketAddr;
use std::sync::Arc;
use std::time::{Duration, Instant};
use tokio::io::{AsyncBufReadExt, AsyncWriteExt, BufReader};
use tokio::net::{TcpListener, TcpStream};
use tokio::sync::oneshot;
use tokio::task::JoinHandle;

struct Server {
    addr: SocketAddr,
    stop: oneshot::Sender<()>,
    serving: JoinHandle<()>,
}

impl Server {
    async fn start() -> Server {
        let engine = Arc::new(Engine::new(Store::new(4)));
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let (stop, stopped) = oneshot::channel::<()>();
        let serving = tokio::spawn(async move {
            let _ = server::serve_until(listener, engine, server::Options::default(), async move {
                let _ = stopped.await;
            })
            .await;
        });
        Server { addr, stop, serving }
    }

    async fn shutdown(self) {
        let _ = self.stop.send(());
        let _ = self.serving.await;
    }
}

struct Conn {
    reader: BufReader<tokio::net::tcp::OwnedReadHalf>,
    writer: tokio::net::tcp::OwnedWriteHalf,
}

impl Conn {
    async fn connect(addr: SocketAddr) -> Conn {
        let stream = TcpStream::connect(addr).await.unwrap();
        stream.set_nodelay(true).unwrap();
        let (read, write) = stream.into_split();
        Conn {
            reader: BufReader::new(read),
            writer: write,
        }
    }

    async fn send(&mut self, args: &[&str]) {
        let mut wire = format!("*{}\r\n", args.len()).into_bytes();
        for arg in args {
            wire.extend_from_slice(format!("${}\r\n", arg.len()).as_bytes());
            wire.extend_from_slice(arg.as_bytes());
            wire.extend_from_slice(b"\r\n");
        }
        self.writer.write_all(&wire).await.unwrap();
        self.writer.flush().await.unwrap();
    }

    async fn read_line(&mut self) -> String {
        let mut line = String::new();
        let n = self.reader.read_line(&mut line).await.unwrap();
        assert!(n > 0, "server closed connection unexpectedly");
        line
    }

    async fn read_simple(&mut self) -> String {
        let line = self.read_line().await;
        let line = line.strip_suffix("\r\n").unwrap_or(&line);
        line.to_string()
    }

    async fn read_bulk(&mut self) -> String {
        let header = self.read_line().await;
        let len: isize = header
            .strip_prefix('$')
            .and_then(|s| s.strip_suffix("\r\n"))
            .unwrap_or_else(|| panic!("expected bulk string header, got {header:?}"))
            .parse()
            .unwrap();
        assert!(len >= 0, "unexpected null bulk string");
        let mut buf = vec![0u8; len as usize + 2];
        tokio::io::AsyncReadExt::read_exact(&mut self.reader, &mut buf)
            .await
            .unwrap();
        assert_eq!(&buf[len as usize..], b"\r\n");
        String::from_utf8(buf[..len as usize].to_vec()).unwrap()
    }

    async fn read_reply(&mut self) -> String {
        let line = self.read_line().await;
        if let Some(rest) = line.strip_prefix('$') {
            let len: isize = rest.trim_end().parse().unwrap();
            if len < 0 {
                return "<nil>".into();
            }
            let mut buf = vec![0u8; len as usize + 2];
            tokio::io::AsyncReadExt::read_exact(&mut self.reader, &mut buf)
                .await
                .unwrap();
            return String::from_utf8(buf[..len as usize].to_vec()).unwrap();
        }
        line.trim_end().to_string()
    }

    async fn cmd_simple(&mut self, args: &[&str]) -> String {
        self.send(args).await;
        self.read_simple().await
    }

    async fn cmd_bulk(&mut self, args: &[&str]) -> String {
        self.send(args).await;
        self.read_bulk().await
    }

    async fn cmd_skip_array(&mut self, args: &[&str]) {
        self.send(args).await;
        let header = self.read_line().await;
        let count: usize = header
            .strip_prefix('*')
            .and_then(|s| s.strip_suffix("\r\n"))
            .unwrap_or_else(|| panic!("expected array, got {header:?}"))
            .parse()
            .unwrap();
        for _ in 0..count {
            let _ = self.read_reply().await;
        }
    }

    async fn cmd_skip_resp3_hello(&mut self) {
        self.send(&["HELLO", "3"]).await;
        let header = self.read_line().await;
        let pairs: usize = header
            .strip_prefix('%')
            .and_then(|s| s.strip_suffix("\r\n"))
            .unwrap_or_else(|| panic!("expected RESP3 map, got {header:?}"))
            .parse()
            .unwrap();
        for _ in 0..pairs * 2 {
            let line = self.read_line().await;
            if let Some(rest) = line.strip_prefix('$') {
                let len: isize = rest.trim_end().parse().unwrap();
                if len >= 0 {
                    let mut buf = vec![0u8; len as usize + 2];
                    tokio::io::AsyncReadExt::read_exact(&mut self.reader, &mut buf)
                        .await
                        .unwrap();
                }
            } else if let Some(rest) = line.strip_prefix('*') {
                let len: usize = rest.trim_end().parse().unwrap();
                assert_eq!(len, 0);
            }
        }
    }
}

fn parse_client_line(line: &str) -> HashMap<String, String> {
    line.split_whitespace()
        .filter_map(|pair| pair.split_once('='))
        .map(|(k, v)| (k.to_string(), v.to_string()))
        .collect()
}

fn find_client(list: &str, name: &str) -> HashMap<String, String> {
    list.lines()
        .map(parse_client_line)
        .find(|fields| fields.get("name").map(String::as_str) == Some(name))
        .unwrap_or_else(|| panic!("client {name:?} not found in:\n{list}"))
}

#[tokio::test]
async fn client_pause_write_holds_writes_and_allows_reads_until_unpause() {
    let srv = Server::start().await;
    let mut admin = Conn::connect(srv.addr).await;
    let mut reader = Conn::connect(srv.addr).await;
    let mut writer = Conn::connect(srv.addr).await;

    assert_eq!(admin.cmd_simple(&["SET", "k", "before"]).await, "+OK");
    assert_eq!(admin.cmd_simple(&["CLIENT", "PAUSE", "5000", "WRITE"]).await, "+OK");

    // Reads continue immediately during WRITE pause.
    let read_start = Instant::now();
    assert_eq!(reader.cmd_bulk(&["GET", "k"]).await, "before");
    assert_eq!(reader.cmd_simple(&["PING"]).await, "+PONG");
    assert!(read_start.elapsed() < Duration::from_millis(500));

    // A write must wait while the WRITE pause is active.
    let write_start = Instant::now();
    writer.send(&["SET", "k", "after"]).await;
    let waiting = tokio::time::timeout(Duration::from_millis(150), writer.read_simple()).await;
    assert!(waiting.is_err(), "write should be paused during CLIENT PAUSE WRITE");

    // CLIENT UNPAUSE releases the paused writer promptly.
    assert_eq!(admin.cmd_simple(&["CLIENT", "UNPAUSE"]).await, "+OK");
    let reply = tokio::time::timeout(Duration::from_millis(500), writer.read_simple())
        .await
        .expect("writer should resume after CLIENT UNPAUSE");
    assert_eq!(reply, "+OK");
    assert!(write_start.elapsed() >= Duration::from_millis(120));
    assert_eq!(reader.cmd_bulk(&["GET", "k"]).await, "after");

    srv.shutdown().await;
}

#[tokio::test]
async fn client_pause_all_holds_reads_and_unpause_until_timeout() {
    let srv = Server::start().await;
    let mut admin = Conn::connect(srv.addr).await;
    let mut reader = Conn::connect(srv.addr).await;

    assert_eq!(admin.cmd_simple(&["SET", "k", "v"]).await, "+OK");

    let start = Instant::now();
    assert_eq!(admin.cmd_simple(&["CLIENT", "PAUSE", "250", "ALL"]).await, "+OK");

    // A read is held under ALL mode.
    reader.send(&["GET", "k"]).await;
    let early = tokio::time::timeout(Duration::from_millis(120), reader.read_bulk()).await;
    assert!(early.is_err(), "read should be paused during CLIENT PAUSE ALL");

    // CLIENT UNPAUSE is also held under ALL mode until the timeout expires.
    admin.send(&["CLIENT", "UNPAUSE"]).await;
    let value = tokio::time::timeout(Duration::from_millis(600), reader.read_bulk())
        .await
        .expect("read should complete once ALL pause expires");
    assert_eq!(value, "v");
    let unpause_reply = tokio::time::timeout(Duration::from_millis(600), admin.read_simple())
        .await
        .expect("unpause should complete once ALL pause expires");
    assert_eq!(unpause_reply, "+OK");
    assert!(start.elapsed() >= Duration::from_millis(220));

    srv.shutdown().await;
}

#[tokio::test]
async fn client_pause_write_releases_on_timeout_and_holds_exec_with_writes() {
    let srv = Server::start().await;
    let mut admin = Conn::connect(srv.addr).await;
    let mut tx = Conn::connect(srv.addr).await;

    // Queue a write before the pause; EXEC must wait for the pause.
    assert_eq!(tx.cmd_simple(&["MULTI"]).await, "+OK");
    assert_eq!(tx.cmd_simple(&["SET", "txk", "1"]).await, "+QUEUED");

    let start = Instant::now();
    assert_eq!(admin.cmd_simple(&["CLIENT", "PAUSE", "250", "WRITE"]).await, "+OK");
    tx.send(&["EXEC"]).await;
    let early = tokio::time::timeout(Duration::from_millis(120), tx.read_line()).await;
    assert!(early.is_err(), "EXEC containing a write should be paused");

    let header = tokio::time::timeout(Duration::from_millis(600), tx.read_line())
        .await
        .expect("EXEC should finish when pause expires");
    assert_eq!(header, "*1\r\n");
    assert_eq!(tx.read_simple().await, "+OK");
    assert!(start.elapsed() >= Duration::from_millis(220));
    assert_eq!(admin.cmd_bulk(&["GET", "txk"]).await, "1");

    srv.shutdown().await;
}

#[tokio::test]
async fn client_list_reports_live_fields() {
    let srv = Server::start().await;
    let mut observer = Conn::connect(srv.addr).await;
    let mut worker = Conn::connect(srv.addr).await;
    let mut sub = Conn::connect(srv.addr).await;
    let mut target = Conn::connect(srv.addr).await;

    assert_eq!(observer.cmd_simple(&["CLIENT", "SETNAME", "observer"]).await, "+OK");
    assert_eq!(worker.cmd_simple(&["CLIENT", "SETNAME", "worker"]).await, "+OK");
    assert_eq!(sub.cmd_simple(&["CLIENT", "SETNAME", "sub"]).await, "+OK");
    assert_eq!(target.cmd_simple(&["CLIENT", "SETNAME", "target"]).await, "+OK");

    let target_id = target.cmd_simple(&["CLIENT", "ID"]).await;
    let target_id = target_id.strip_prefix(':').unwrap();

    // Put worker in DB 2, RESP3, tracking with redirect to target, and run a command.
    assert_eq!(worker.cmd_simple(&["SELECT", "2"]).await, "+OK");
    worker.cmd_skip_resp3_hello().await;
    assert_eq!(
        worker
            .cmd_simple(&["CLIENT", "TRACKING", "ON", "REDIRECT", target_id])
            .await,
        "+OK"
    );
    assert_eq!(worker.cmd_simple(&["PING"]).await, "+PONG");

    // Subscribe sub to channel, pattern, and shard channel.
    sub.cmd_skip_array(&["SUBSCRIBE", "ch1"]).await;
    sub.cmd_skip_array(&["SUBSCRIBE", "ch2"]).await;
    sub.cmd_skip_array(&["PSUBSCRIBE", "p*"]).await;
    sub.cmd_skip_array(&["SSUBSCRIBE", "s1"]).await;

    // Wait >1s so age and idle advance truthfully.
    tokio::time::sleep(Duration::from_millis(1150)).await;

    let list = observer.cmd_bulk(&["CLIENT", "LIST"]).await;
    let w = find_client(&list, "worker");
    let s = find_client(&list, "sub");
    let o = find_client(&list, "observer");

    // age & idle
    let w_age: u64 = w["age"].parse().unwrap();
    let w_idle: u64 = w["idle"].parse().unwrap();
    assert!(w_age >= 1, "expected worker age >= 1, got {w:?}");
    assert!(w_idle >= 1, "expected worker idle >= 1, got {w:?}");
    assert_eq!(o["idle"], "0");

    // flags, db, cmd, redir, resp
    assert!(w["flags"].contains('t'), "expected tracking flag 't', got {:?}", w["flags"]);
    assert_eq!(w["db"], "2");
    assert_eq!(w["cmd"], "ping");
    assert_eq!(w["redir"], target_id);
    assert_eq!(w["resp"], "3");
    assert!(w["tot-net-in"].parse::<u64>().unwrap() > 0, "{w:?}");
    assert!(w["tot-net-out"].parse::<u64>().unwrap() > 0, "{w:?}");
    assert!(w["tot-cmds"].parse::<u64>().unwrap() >= 4, "{w:?}");

    // sub/psub/ssub and pubsub flag
    assert!(s["flags"].contains('P'), "expected pubsub flag 'P', got {:?}", s["flags"]);
    assert_eq!(s["sub"], "2");
    assert_eq!(s["psub"], "1");
    assert_eq!(s["ssub"], "1");
    assert_eq!(s["resp"], "2");
    assert_eq!(s["redir"], "-1");

    // Buffer/memory fields are present and well-formed integers (currently 0).
    for key in ["qbuf", "obl", "oll", "omem"] {
        assert_eq!(w[key].parse::<u64>().unwrap(), 0, "field {key} in {w:?}");
    }

    // Observer sees itself running client|list.
    assert_eq!(o["cmd"], "client|list");
    assert_eq!(o["db"], "0");
    assert_eq!(o["flags"], "N");

    srv.shutdown().await;
}
