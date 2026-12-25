//! End-to-end tests: a real server on a real socket.

use bytes::{Buf, BytesMut};
use cachyon::engine::Engine;
use cachyon::resp::{parse, ParseError, Resp};
use cachyon::server;
use cachyon::store::Store;
use std::net::SocketAddr;
use std::sync::Arc;
use std::time::{Duration, Instant};
use tokio::io::{AsyncRead, AsyncReadExt, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream};
use tokio::sync::oneshot;
use tokio::task::JoinHandle;

async fn start_server() -> SocketAddr {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let engine = Arc::new(Engine::new(Store::new(4)));
    tokio::spawn(server::sweep_expired(Arc::clone(&engine)));
    tokio::spawn(server::serve(listener, engine));
    addr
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

    async fn send_raw(&mut self, bytes: &[u8]) {
        self.socket.write_all(bytes).await.unwrap();
    }

    async fn send(&mut self, line: &str) {
        let wire = Resp::bulk_array(line.split_whitespace().map(str::to_owned)).to_bytes();
        self.send_raw(&wire).await;
    }

    /// Read one reply; `None` if the server closed the connection first.
    async fn read(&mut self) -> Option<Resp> {
        read_reply(&mut self.socket, &mut self.buffer).await
    }

    async fn run(&mut self, line: &str) -> Resp {
        self.send(line).await;
        self.read().await.expect("connection closed")
    }
}

/// Read one reply from `reader`, keeping unused bytes in `buffer`; `None` if
/// the connection closed first. A connection that closes in the middle of a
/// reply is a failure.
async fn read_reply<R: AsyncRead + Unpin>(reader: &mut R, buffer: &mut BytesMut) -> Option<Resp> {
    loop {
        match parse(buffer) {
            Ok((reply, used)) => {
                buffer.advance(used);
                return Some(reply);
            }
            Err(ParseError::Incomplete) => {}
            Err(error) => panic!("server sent invalid RESP: {error}"),
        }
        if reader.read_buf(buffer).await.unwrap() == 0 {
            assert!(buffer.is_empty(), "connection closed inside a reply");
            return None;
        }
    }
}

fn bulk(text: &str) -> Resp {
    Resp::bulk(text.to_owned())
}

#[tokio::test]
async fn basic_commands_over_tcp() {
    let mut client = Client::connect(start_server().await).await;
    assert_eq!(client.run("PING").await, Resp::simple("PONG"));
    assert_eq!(client.run("SET greeting hello").await, Resp::ok());
    assert_eq!(client.run("GET greeting").await, bulk("hello"));
    assert_eq!(client.run("INCR counter").await, Resp::Integer(1));
    assert_eq!(client.run("EXPIRE greeting 100").await, Resp::Integer(1));
    assert_eq!(client.run("TTL greeting").await, Resp::Integer(100));
    assert_eq!(client.run("DBSIZE").await, Resp::Integer(2));
    assert_eq!(client.run("DEL greeting counter").await, Resp::Integer(2));
    assert_eq!(client.run("GET greeting").await, Resp::Null);
}

#[tokio::test]
async fn unknown_command_keeps_connection_open() {
    let mut client = Client::connect(start_server().await).await;
    assert!(matches!(client.run("NOSUCH").await, Resp::Error(_)));
    assert_eq!(client.run("PING").await, Resp::simple("PONG"));
}

#[tokio::test]
async fn pipelined_commands_reply_in_order() {
    let mut client = Client::connect(start_server().await).await;
    // Small requests with large replies: a single read of requests produces
    // many times the server's 64 KiB reply-flush threshold, so replies are
    // flushed in the middle of a batch, and any reply sent twice or lost
    // there breaks the INCR sequence below.
    let value = "v".repeat(2_000);
    assert_eq!(client.run(&format!("SET big {value}")).await, Resp::ok());
    let rounds = 5_000;
    let mut batch = Vec::new();
    for i in 0..rounds {
        batch.extend_from_slice(&Resp::bulk_array(["INCR", "n"]).to_bytes());
        batch.extend_from_slice(&Resp::bulk_array(["GET", "big"]).to_bytes());
        if i % 100 == 0 {
            batch.extend_from_slice(b"PING\r\n");
        }
    }
    // Send and read at the same time, so neither side waits on the other.
    let (mut reader, mut writer) = client.socket.split();
    let send = async { writer.write_all(&batch).await.unwrap() };
    let receive = async {
        let mut buffer = BytesMut::new();
        for i in 0..rounds {
            let reply = read_reply(&mut reader, &mut buffer).await;
            assert_eq!(reply, Some(Resp::Integer(i + 1)));
            assert_eq!(
                read_reply(&mut reader, &mut buffer).await,
                Some(bulk(&value))
            );
            if i % 100 == 0 {
                let reply = read_reply(&mut reader, &mut buffer).await;
                assert_eq!(reply, Some(Resp::simple("PONG")));
            }
        }
    };
    tokio::join!(send, receive);
}

async fn start_server_with(
    options: server::Options,
) -> (SocketAddr, oneshot::Sender<()>, JoinHandle<()>) {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let engine = Arc::new(Engine::new(Store::new(4)));
    let (stop, stopped) = oneshot::channel::<()>();
    let shutdown = async {
        let _ = stopped.await;
    };
    let server = tokio::spawn(async move {
        server::serve_until(listener, engine, options, shutdown)
            .await
            .unwrap();
    });
    (addr, stop, server)
}

#[tokio::test]
async fn clients_over_maxclients_are_told_and_closed() {
    let options = server::Options {
        max_clients: 2,
        ..server::Options::default()
    };
    let (addr, _stop, _server) = start_server_with(options).await;
    let mut first = Client::connect(addr).await;
    let mut second = Client::connect(addr).await;
    assert_eq!(first.run("PING").await, Resp::simple("PONG"));
    assert_eq!(second.run("PING").await, Resp::simple("PONG"));

    let mut third = Client::connect(addr).await;
    assert_eq!(
        third.read().await,
        Some(Resp::error("ERR max number of clients reached"))
    );
    assert_eq!(third.read().await, None);
    // The refused client did not take a place, and the others still work.
    assert_eq!(second.run("PING").await, Resp::simple("PONG"));

    // Once a client leaves, its place can be taken.
    drop(first);
    let deadline = Instant::now() + Duration::from_secs(5);
    loop {
        let mut next = Client::connect(addr).await;
        next.send("PING").await;
        match next.read().await {
            Some(reply) if reply == Resp::simple("PONG") => break,
            Some(Resp::Error(_)) if Instant::now() < deadline => {
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
            other => panic!("expected a free place, got {other:?}"),
        }
    }
}

#[tokio::test]
async fn shutdown_finishes_the_running_command_and_its_reply() {
    let options = server::Options {
        shutdown_grace: Duration::from_secs(10),
        ..server::Options::default()
    };
    let (addr, stop, server) = start_server_with(options).await;
    let mut idle = Client::connect(addr).await;
    assert_eq!(idle.run("PING").await, Resp::simple("PONG"));
    let mut busy = Client::connect(addr).await;
    let big = vec![b'x'; 8 * 1024 * 1024];
    let set = Resp::bulk_array([b"SET".to_vec(), b"big".to_vec(), big.clone()]).to_bytes();
    busy.send_raw(&set).await;
    assert_eq!(busy.read().await, Some(Resp::ok()));

    // Ask for the value three times, and read only the start of the first
    // reply: the server is now in the middle of sending it, far more than
    // socket buffers hold.
    for _ in 0..3 {
        busy.send("GET big").await;
    }
    while busy.buffer.len() < 1024 {
        busy.socket.read_buf(&mut busy.buffer).await.unwrap();
    }
    stop.send(()).unwrap();

    // The idle client is closed at once, without a reply.
    let closed = tokio::time::timeout(Duration::from_secs(5), idle.read()).await;
    assert_eq!(closed.expect("idle client not closed"), None);
    // The busy client receives the whole reply it was being sent, then the
    // connection closes; no reply is cut short.
    assert_eq!(busy.read().await, Some(Resp::bulk(big.clone())));
    let mut replies = 1;
    while let Some(reply) = busy.read().await {
        assert_eq!(reply, Resp::bulk(big.clone()));
        replies += 1;
    }
    assert!(replies <= 3);
    tokio::time::timeout(Duration::from_secs(5), server)
        .await
        .expect("server did not stop")
        .unwrap();
    // No longer accepting.
    assert!(TcpStream::connect(addr).await.is_err());
}

#[tokio::test]
async fn shutdown_does_not_wait_forever_for_a_client_that_never_reads() {
    let options = server::Options {
        shutdown_grace: Duration::from_millis(200),
        ..server::Options::default()
    };
    let (addr, stop, server) = start_server_with(options).await;
    let mut stuck = Client::connect(addr).await;
    let big = vec![b'x'; 8 * 1024 * 1024];
    let set = Resp::bulk_array([b"SET".to_vec(), b"big".to_vec(), big]).to_bytes();
    stuck.send_raw(&set).await;
    assert_eq!(stuck.read().await, Some(Resp::ok()));
    stuck.send("GET big").await;
    tokio::time::sleep(Duration::from_millis(100)).await;
    stop.send(()).unwrap();
    tokio::time::timeout(Duration::from_secs(5), server)
        .await
        .expect("server waited past its grace period")
        .unwrap();
}

/// The real binary, started on a free port.
#[cfg(unix)]
mod binary {
    use std::io::{BufRead, BufReader, Read, Write};
    use std::net::TcpStream;
    use std::process::{Child, Command, ExitStatus, Stdio};
    use std::sync::mpsc;
    use std::time::{Duration, Instant};

    struct Server {
        child: Child,
        port: u16,
        log: mpsc::Receiver<String>,
        lines: Vec<String>,
    }

    /// Drop ANSI colour sequences from a log line.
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

    impl Server {
        fn start() -> Server {
            Server::start_with(&[])
        }

        /// A server started with these environment variables as well.
        fn start_with(environment: &[(&str, &str)]) -> Server {
            let mut child = Command::new(env!("CARGO_BIN_EXE_cachyon"))
                .args(["--port", "0", "--shards", "2"])
                .env("NO_COLOR", "1")
                .env("RUST_LOG", "info")
                .envs(environment.iter().copied())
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
            let mut server = Server {
                child,
                port: 0,
                log,
                lines: Vec::new(),
            };
            let line = server.wait_for_log("cachyon listening");
            let addr = line.split("addr=").nth(1).expect("no address logged");
            let port: String = addr
                .split(':')
                .nth(1)
                .unwrap()
                .chars()
                .take_while(char::is_ascii_digit)
                .collect();
            server.port = port.parse().unwrap();
            server
        }

        fn wait_for_log(&mut self, text: &str) -> String {
            let deadline = Instant::now() + Duration::from_secs(10);
            loop {
                if let Some(line) = self.lines.iter().find(|line| line.contains(text)) {
                    return line.clone();
                }
                let left = deadline.saturating_duration_since(Instant::now());
                match self.log.recv_timeout(left) {
                    Ok(line) => self.lines.push(line),
                    Err(_) => panic!("no log line containing {text:?}; got {:?}", self.lines),
                }
            }
        }

        fn signal(&self, name: &str) {
            let status = Command::new("kill")
                .args([&format!("-{name}"), &self.child.id().to_string()])
                .status()
                .unwrap();
            assert!(status.success());
        }

        fn wait(&mut self) -> ExitStatus {
            let deadline = Instant::now() + Duration::from_secs(10);
            loop {
                if let Some(status) = self.child.try_wait().unwrap() {
                    return status;
                }
                if Instant::now() > deadline {
                    self.child.kill().unwrap();
                    panic!("server did not exit");
                }
                std::thread::sleep(Duration::from_millis(10));
            }
        }
    }

    fn command(parts: &[&[u8]]) -> Vec<u8> {
        let mut wire = format!("*{}\r\n", parts.len()).into_bytes();
        for part in parts {
            wire.extend_from_slice(format!("${}\r\n", part.len()).as_bytes());
            wire.extend_from_slice(part);
            wire.extend_from_slice(b"\r\n");
        }
        wire
    }

    /// SIGTERM and SIGINT both let the reply being sent finish, then exit 0.
    #[test]
    fn signals_shut_down_cleanly() {
        for signal in ["TERM", "INT"] {
            let mut server = Server::start();
            let mut client = TcpStream::connect(("127.0.0.1", server.port)).unwrap();
            let big = vec![b'x'; 8 * 1024 * 1024];
            client.write_all(&command(&[b"SET", b"big", &big])).unwrap();
            let mut ok = [0u8; 5];
            client.read_exact(&mut ok).unwrap();
            assert_eq!(&ok, b"+OK\r\n");

            for _ in 0..3 {
                client.write_all(&command(&[b"GET", b"big"])).unwrap();
            }
            let mut received = vec![0u8; 1024];
            client.read_exact(&mut received).unwrap();
            server.signal(signal);
            client.read_to_end(&mut received).unwrap();

            let mut expected_reply = format!("${}\r\n", big.len()).into_bytes();
            expected_reply.extend_from_slice(&big);
            expected_reply.extend_from_slice(b"\r\n");
            assert!(
                !received.is_empty() && received.len().is_multiple_of(expected_reply.len()),
                "SIG{signal}: {} bytes received, not a whole number of replies",
                received.len()
            );
            assert!(received
                .chunks(expected_reply.len())
                .all(|reply| reply == expected_reply));

            let status = server.wait();
            assert_eq!(status.code(), Some(0), "SIG{signal}: {status}");
            server.wait_for_log(&format!("received SIG{signal}, shutting down"));
            server.wait_for_log("cachyon stopped");
        }
    }

    /// A script that never ends can be stopped from another connection even
    /// when the runtime was asked for one worker thread: the server keeps a
    /// second, or nothing would be left to read `SCRIPT KILL`.
    #[test]
    fn a_runaway_script_is_killed_with_one_worker_asked_for() {
        fn run(port: u16) -> Result<(), String> {
            let wait = Some(Duration::from_secs(10));
            let mut script = TcpStream::connect(("127.0.0.1", port)).unwrap();
            script.set_read_timeout(wait).unwrap();
            script.write_all(&command(&[b"EVAL", b"while true do end", b"0"])).unwrap();

            let mut other = TcpStream::connect(("127.0.0.1", port)).unwrap();
            other.set_read_timeout(wait).unwrap();
            let mut reply = [0u8; 128];
            let deadline = Instant::now() + Duration::from_secs(10);
            loop {
                other.write_all(&command(&[b"SCRIPT", b"KILL"])).unwrap();
                let read = other
                    .read(&mut reply)
                    .map_err(|error| format!("SCRIPT KILL was not answered: {error}"))?;
                // The script may not have started yet.
                if reply[..read].starts_with(b"-NOTBUSY") && Instant::now() < deadline {
                    std::thread::sleep(Duration::from_millis(20));
                    continue;
                }
                if &reply[..read] != b"+OK\r\n" {
                    return Err(format!("SCRIPT KILL answered {:?}", String::from_utf8_lossy(&reply[..read])));
                }
                break;
            }
            let read = script
                .read(&mut reply)
                .map_err(|error| format!("the killed script was not answered: {error}"))?;
            if !reply[..read].starts_with(b"-ERR Script killed by user with SCRIPT KILL") {
                return Err(format!("the script answered {:?}", String::from_utf8_lossy(&reply[..read])));
            }
            other.write_all(&command(&[b"PING"])).unwrap();
            let read = other.read(&mut reply).map_err(|error| format!("PING was not answered: {error}"))?;
            if &reply[..read] != b"+PONG\r\n" {
                return Err(format!("PING answered {:?}", String::from_utf8_lossy(&reply[..read])));
            }
            Ok(())
        }

        let mut server = Server::start_with(&[("TOKIO_WORKER_THREADS", "1")]);
        if let Err(problem) = run(server.port) {
            // Not left behind running its script.
            server.child.kill().unwrap();
            panic!("{problem}");
        }
        server.signal("TERM");
        assert_eq!(server.wait().code(), Some(0));
    }

    /// A client still pipelining when SIGTERM arrives receives whole replies
    /// and then a clean end of stream, not a reset.
    #[test]
    fn sigterm_while_a_client_keeps_pipelining() {
        use std::sync::atomic::{AtomicBool, Ordering};
        use std::sync::Arc;

        let mut server = Server::start();
        let mut client = TcpStream::connect(("127.0.0.1", server.port)).unwrap();
        let value = vec![b'y'; 64 * 1024];
        client.write_all(&command(&[b"SET", b"v", &value])).unwrap();
        let mut ok = [0u8; 5];
        client.read_exact(&mut ok).unwrap();
        assert_eq!(&ok, b"+OK\r\n");

        // Keep sending until the server's end of stream has been seen, as a
        // client would, then close the sending side.
        let done = Arc::new(AtomicBool::new(false));
        let mut writer = client.try_clone().unwrap();
        let writer = std::thread::spawn({
            let done = Arc::clone(&done);
            move || {
                let get = command(&[b"GET", b"v"]);
                let mut sent = 0usize;
                while !done.load(Ordering::Acquire) {
                    if writer.write_all(&get).is_err() {
                        break;
                    }
                    sent += 1;
                }
                let _ = writer.shutdown(std::net::Shutdown::Write);
                sent
            }
        });

        let mut expected_reply = format!("${}\r\n", value.len()).into_bytes();
        expected_reply.extend_from_slice(&value);
        expected_reply.extend_from_slice(b"\r\n");
        let mut received = Vec::new();
        let mut chunk = vec![0u8; 256 * 1024];
        let mut signalled = false;
        loop {
            let n = client
                .read(&mut chunk)
                .expect("reset instead of a clean close");
            if n == 0 {
                break;
            }
            received.extend_from_slice(&chunk[..n]);
            if !signalled && received.len() > 10 * expected_reply.len() {
                server.signal("TERM");
                signalled = true;
            }
        }
        done.store(true, Ordering::Release);
        let sent = writer.join().unwrap();

        assert!(signalled, "the server closed before it was signalled");
        assert!(
            received.len().is_multiple_of(expected_reply.len()),
            "a reply was cut short"
        );
        let replies = received.len() / expected_reply.len();
        assert!(replies >= 10 && replies <= sent);
        assert!(received
            .chunks(expected_reply.len())
            .all(|reply| reply == expected_reply));
        assert_eq!(server.wait().code(), Some(0));
        server.wait_for_log("cachyon stopped");
    }

    #[test]
    fn idle_server_stops_at_once_on_sigterm() {
        let mut server = Server::start();
        let _idle = TcpStream::connect(("127.0.0.1", server.port)).unwrap();
        let started = Instant::now();
        server.signal("TERM");
        assert_eq!(server.wait().code(), Some(0));
        assert!(
            started.elapsed() < Duration::from_secs(1),
            "took {:?}",
            started.elapsed()
        );
    }

    #[test]
    fn out_of_range_options_are_rejected() {
        for (args, message) in [
            (
                &["--shards", "100000"][..],
                "--shards must be between 1 and 1024",
            ),
            (&["--shards", "0"], "--shards must be between 1 and 1024"),
            (&["--maxclients", "0"], "--maxclients must be at least 1"),
        ] {
            let output = Command::new(env!("CARGO_BIN_EXE_cachyon"))
                .args(args)
                .args(["--port", "0"])
                .output()
                .unwrap();
            assert!(!output.status.success(), "{args:?} was accepted");
            let stderr = String::from_utf8_lossy(&output.stderr);
            assert!(stderr.contains(message), "{args:?}: {stderr}");
        }
    }
}

#[tokio::test]
async fn command_split_across_packets() {
    let mut client = Client::connect(start_server().await).await;
    let wire = b"*3\r\n$3\r\nSET\r\n$3\r\nkey\r\n$6\r\nva\r\nue\r\n";
    for byte in wire.iter() {
        client.send_raw(&[*byte]).await;
        client.socket.flush().await.unwrap();
    }
    assert_eq!(client.read().await, Some(Resp::ok()));
    assert_eq!(client.run("GET key").await, Resp::bulk(&b"va\r\nue"[..]));
}

#[tokio::test]
async fn large_value_round_trips() {
    let mut client = Client::connect(start_server().await).await;
    let big = vec![b'x'; 4 * 1024 * 1024];
    let wire = Resp::bulk_array([b"SET".to_vec(), b"big".to_vec(), big.clone()]).to_bytes();
    client.send_raw(&wire).await;
    assert_eq!(client.read().await, Some(Resp::ok()));
    assert_eq!(client.run("GET big").await, Resp::bulk(big));
}

#[tokio::test]
async fn protocol_error_closes_connection() {
    let mut client = Client::connect(start_server().await).await;
    client.send_raw(b"*1\r\n$abc\r\n").await;
    match client.read().await {
        Some(Resp::Error(message)) => assert!(message.starts_with(b"ERR Protocol error")),
        other => panic!("expected a protocol error, got {other:?}"),
    }
    assert_eq!(client.read().await, None);
}

#[tokio::test]
async fn quit_closes_connection() {
    let mut client = Client::connect(start_server().await).await;
    assert_eq!(client.run("quit").await, Resp::ok());
    assert_eq!(client.read().await, None);
}

#[tokio::test]
async fn keys_expire_and_are_swept() {
    let mut client = Client::connect(start_server().await).await;
    assert_eq!(client.run("SET temp v PX 50").await, Resp::ok());
    assert_eq!(client.run("SET keep v").await, Resp::ok());
    tokio::time::sleep(std::time::Duration::from_millis(400)).await;
    // DBSIZE counts unswept keys, so 1 shows the sweeper removed `temp`.
    assert_eq!(client.run("DBSIZE").await, Resp::Integer(1));
    assert_eq!(client.run("GET temp").await, Resp::Null);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn many_clients_share_one_counter() {
    let addr = start_server().await;
    let mut tasks = Vec::new();
    for _ in 0..16 {
        tasks.push(tokio::spawn(async move {
            let mut client = Client::connect(addr).await;
            for _ in 0..500 {
                assert!(matches!(client.run("INCR shared").await, Resp::Integer(_)));
            }
        }));
    }
    for task in tasks {
        task.await.unwrap();
    }
    let mut client = Client::connect(addr).await;
    assert_eq!(client.run("GET shared").await, bulk("8000"));
}
