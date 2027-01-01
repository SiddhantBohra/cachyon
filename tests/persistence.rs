//! End-to-end persistence tests: the real binary, started with `--dir`,
//! stopped (cleanly or with SIGKILL) and started again on the same data.
#![cfg(unix)]

use bytes::{Buf, BytesMut};
use cachyon::resp::{parse, ParseError, Resp};
use std::fs;
use std::io::{BufRead, BufReader, Read, Write};
use std::net::TcpStream;
use std::path::{Path, PathBuf};
use std::process::{Child, Command, ExitStatus, Stdio};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::mpsc;
use std::time::{Duration, Instant};

struct TempDir(PathBuf);

impl TempDir {
    fn new(tag: &str) -> TempDir {
        static NEXT: AtomicU64 = AtomicU64::new(0);
        let name = format!(
            "cachyon-e2e-{tag}-{}-{}",
            std::process::id(),
            NEXT.fetch_add(1, Ordering::Relaxed)
        );
        let path = std::env::temp_dir().join(name);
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

/// Strip ANSI colour codes from a log line.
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

struct Server {
    child: Child,
    port: u16,
    log: mpsc::Receiver<String>,
    lines: Vec<String>,
}

impl Server {
    fn spawn(dir: &Path, extra: &[&str]) -> Server {
        let mut args: Vec<std::ffi::OsString> =
            ["--port", "0", "--shards", "4", "--dir"].iter().map(Into::into).collect();
        args.push(dir.into());
        args.extend(extra.iter().map(Into::into));
        Server::spawn_with(&args)
    }

    /// The server with exactly these arguments.
    fn spawn_with(args: &[std::ffi::OsString]) -> Server {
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
        Server {
            child,
            port: 0,
            log,
            lines: Vec::new(),
        }
    }

    /// Start a server on `dir` and wait until it listens.
    fn start(dir: &Path, extra: &[&str]) -> Server {
        Server::spawn(dir, extra).listening()
    }

    /// Wait until the server listens, and note its port.
    fn listening(mut self) -> Server {
        let server = &mut self;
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
        self
    }

    fn wait_for_log(&mut self, text: &str) -> String {
        let deadline = Instant::now() + Duration::from_secs(20);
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

    fn drain_logs(&mut self, duration: Duration) {
        let deadline = Instant::now() + duration;
        loop {
            let left = deadline.saturating_duration_since(Instant::now());
            if left.is_zero() {
                break;
            }
            match self.log.recv_timeout(left) {
                Ok(line) => self.lines.push(line),
                Err(_) => break,
            }
        }
    }

    fn log_count(&self, text: &str) -> usize {
        self.lines.iter().filter(|line| line.contains(text)).count()
    }

    fn wait_for_log_count(&mut self, text: &str, count: usize) {
        let deadline = Instant::now() + Duration::from_secs(20);
        while self.log_count(text) < count {
            let left = deadline.saturating_duration_since(Instant::now());
            match self.log.recv_timeout(left) {
                Ok(line) => self.lines.push(line),
                Err(_) => panic!(
                    "expected at least {count} log lines containing {text:?}, got {}: {:?}",
                    self.log_count(text),
                    self.lines
                ),
            }
        }
    }

    fn client(&self) -> Client {
        Client::connect(self.port)
    }

    fn wait(&mut self) -> ExitStatus {
        let deadline = Instant::now() + Duration::from_secs(20);
        loop {
            if let Some(status) = self.child.try_wait().unwrap() {
                return status;
            }
            assert!(Instant::now() < deadline, "the server did not exit");
            std::thread::sleep(Duration::from_millis(10));
        }
    }

    /// SIGTERM, and expect a clean exit.
    fn stop(mut self) {
        let status = Command::new("kill")
            .args(["-TERM", &self.child.id().to_string()])
            .status()
            .unwrap();
        assert!(status.success());
        let status = self.wait();
        assert!(status.success(), "exit {status:?}; log {:?}", self.lines);
    }

    /// SIGKILL: no chance to flush anything.
    fn kill(mut self) {
        self.child.kill().unwrap();
        self.child.wait().unwrap();
    }

    /// Wait for the process to exit by itself and return its status and log.
    fn exit(mut self) -> (ExitStatus, String) {
        let status = self.wait();
        while let Ok(line) = self.log.recv_timeout(Duration::from_millis(500)) {
            self.lines.push(line);
        }
        (status, self.lines.join("\n"))
    }
}

impl Drop for Server {
    fn drop(&mut self) {
        let _ = self.child.kill();
        let _ = self.child.wait();
    }
}

struct Client {
    socket: TcpStream,
    buffer: BytesMut,
}

impl Client {
    fn connect(port: u16) -> Client {
        let socket = TcpStream::connect(("127.0.0.1", port)).unwrap();
        socket.set_read_timeout(Some(Duration::from_secs(20))).unwrap();
        Client {
            socket,
            buffer: BytesMut::new(),
        }
    }

    fn try_run(&mut self, line: &str) -> std::io::Result<Resp> {
        let wire = Resp::bulk_array(line.split_whitespace().map(str::to_owned)).to_bytes();
        self.socket.write_all(&wire)?;
        loop {
            match parse(&self.buffer) {
                Ok((reply, used)) => {
                    self.buffer.advance(used);
                    return Ok(reply);
                }
                Err(ParseError::Incomplete) => {}
                Err(error) => panic!("invalid reply: {error}"),
            }
            let mut chunk = [0u8; 64 * 1024];
            let n = self.socket.read(&mut chunk)?;
            if n == 0 {
                return Err(std::io::ErrorKind::UnexpectedEof.into());
            }
            self.buffer.extend_from_slice(&chunk[..n]);
        }
    }

    fn run(&mut self, line: &str) -> Resp {
        self.try_run(line).unwrap()
    }

    fn int(&mut self, line: &str) -> i64 {
        match self.run(line) {
            Resp::Integer(n) => n,
            other => panic!("{line}: {other:?}"),
        }
    }

    /// The bulk strings of an array reply, sorted.
    fn sorted(&mut self, line: &str) -> Vec<String> {
        let mut items = self.strings(line);
        items.sort();
        items
    }

    fn strings(&mut self, line: &str) -> Vec<String> {
        match self.run(line) {
            Resp::Array(items) => items
                .into_iter()
                .map(|item| match item {
                    Resp::Bulk(text) => String::from_utf8(text.to_vec()).unwrap(),
                    other => panic!("{line}: {other:?}"),
                })
                .collect(),
            other => panic!("{line}: {other:?}"),
        }
    }
}

fn bulk(text: &str) -> Resp {
    Resp::bulk(text.to_owned())
}

fn wal_files(dir: &Path) -> Vec<PathBuf> {
    let mut files: Vec<PathBuf> = fs::read_dir(dir)
        .unwrap()
        .map(|entry| entry.unwrap().path())
        .filter(|path| path.file_name().unwrap().to_string_lossy().starts_with("wal-"))
        .collect();
    files.sort();
    files
}

fn append_to(path: &Path, bytes: &[u8]) {
    let mut file = fs::OpenOptions::new().append(true).open(path).unwrap();
    file.write_all(bytes).unwrap();
}

#[test]
fn every_type_and_ttl_survives_a_restart() {
    let dir = TempDir::new("types");
    let server = Server::start(dir.path(), &[]);
    let mut c = server.client();
    assert_eq!(c.run("SET s hello"), Resp::ok());
    assert_eq!(c.run("SET ttl v EX 100"), Resp::ok());
    assert_eq!(c.run("SETEX setex 200 v"), Resp::ok());
    assert_eq!(c.run("SET gone v PX 1"), Resp::ok());
    assert_eq!(c.int("INCRBY n 42"), 42);
    assert_eq!(c.int("RPUSH l a b c"), 3);
    assert_eq!(c.int("LPUSH l z"), 4);
    assert_eq!(c.int("HSET h f1 v1 f2 v2"), 2);
    assert_eq!(c.int("HINCRBY h n 7"), 7);
    assert_eq!(c.int("SADD set a b c"), 3);
    assert_eq!(c.int("ZADD z 1.5 a 2 b -inf c"), 3);
    assert_eq!(c.int("EXPIRE l 300"), 1);
    assert_eq!(c.int("PEXPIRE h 400000"), 1);
    assert_eq!(c.run("MSET m1 x m2 y"), Resp::ok());
    assert_eq!(c.run("RENAME m2 m3"), Resp::ok());
    assert_eq!(c.int("DEL m1"), 1);
    std::thread::sleep(Duration::from_millis(5));
    server.stop();

    let server = Server::start(dir.path(), &[]);
    let mut c = server.client();
    assert_eq!(c.run("GET s"), bulk("hello"));
    assert_eq!(c.run("GET n"), bulk("42"));
    assert_eq!(c.strings("LRANGE l 0 -1"), ["z", "a", "b", "c"]);
    assert_eq!(c.sorted("HGETALL h"), ["7", "f1", "f2", "n", "v1", "v2"]);
    assert_eq!(c.sorted("SMEMBERS set"), ["a", "b", "c"]);
    assert_eq!(
        c.strings("ZRANGE z 0 -1 WITHSCORES"),
        ["c", "-inf", "a", "1.5", "b", "2"]
    );
    assert_eq!(c.run("GET gone"), Resp::Null);
    assert_eq!(c.run("GET m1"), Resp::Null);
    assert_eq!(c.run("GET m3"), bulk("y"));
    for (key, max) in [("ttl", 100), ("setex", 200), ("l", 300), ("h", 400)] {
        let ttl = c.int(&format!("TTL {key}"));
        assert!(ttl > max - 10 && ttl <= max, "TTL {key} = {ttl}");
    }
    assert_eq!(c.int("TTL s"), -1);
    server.stop();
}

/// With `always`, every write that was acknowledged before SIGKILL is there
/// afterwards, and what each connection wrote is a gap-free prefix of what
/// it sent.
#[test]
fn kill_9_keeps_every_acknowledged_write() {
    kill_9_keeps_every_acknowledged_write_under("always");
}

/// The same with `everysec`: an acknowledged write has been handed to the
/// OS, so killing the process loses none (only an OS crash or power loss
/// may lose up to about a second).
#[test]
fn kill_9_keeps_every_acknowledged_write_under_everysec() {
    kill_9_keeps_every_acknowledged_write_under("everysec");
}

fn kill_9_keeps_every_acknowledged_write_under(policy: &str) {
    let dir = TempDir::new("kill9");
    let server = Server::start(dir.path(), &["--appendfsync", policy]);
    let port = server.port;
    let writers: Vec<_> = (0..8)
        .map(|w| {
            std::thread::spawn(move || {
                let mut c = Client::connect(port);
                let mut acked = 0u64;
                loop {
                    let list = c.try_run(&format!("RPUSH list{w} {acked}"));
                    let counter = list.and_then(|_| c.try_run(&format!("INCR counter{w}")));
                    match counter {
                        Ok(Resp::Integer(n)) => {
                            assert_eq!(n as u64, acked + 1);
                            acked += 1;
                        }
                        Ok(other) => panic!("{other:?}"),
                        Err(_) => return acked,
                    }
                }
            })
        })
        .collect();
    std::thread::sleep(Duration::from_millis(700));
    server.kill();
    let acked: Vec<u64> = writers.into_iter().map(|w| w.join().unwrap()).collect();

    let server = Server::start(dir.path(), &["--appendfsync", policy]);
    let mut c = server.client();
    for (w, &acked) in acked.iter().enumerate() {
        assert!(acked > 0, "writer {w} never got a reply");
        let items = c.strings(&format!("LRANGE list{w} 0 -1"));
        let expected: Vec<String> = (0..items.len() as u64).map(|i| i.to_string()).collect();
        assert_eq!(items, expected, "writer {w}: not a gap-free prefix");
        // Acknowledged pushes are all there; at most one more (sent, then
        // the server died before replying) may be.
        let pushed = items.len() as u64;
        assert!(pushed >= acked && pushed <= acked + 1, "writer {w}: {pushed} vs {acked}");
        let counter = match c.run(&format!("GET counter{w}")) {
            Resp::Bulk(n) => std::str::from_utf8(&n).unwrap().parse::<u64>().unwrap(),
            Resp::Null => 0,
            other => panic!("{other:?}"),
        };
        assert!(counter >= acked && counter <= pushed, "writer {w}: counter {counter}");
    }
    server.stop();
}

/// SPOP is replayed as what it popped, and relative expiries count from when
/// they were set, not from the restart.
#[test]
fn spop_and_relative_expiry_replay_deterministically() {
    let dir = TempDir::new("determinism");
    let server = Server::start(dir.path(), &[]);
    let mut c = server.client();
    let members: Vec<String> = (0..100).map(|i| format!("m{i}")).collect();
    assert_eq!(c.int(&format!("SADD s {}", members.join(" "))), 100);
    for _ in 0..5 {
        assert!(matches!(c.run("SPOP s"), Resp::Bulk(_)));
    }
    assert_eq!(c.strings("SPOP s 10").len(), 10);
    let left = c.sorted("SMEMBERS s");
    assert_eq!(left.len(), 85);
    assert_eq!(c.run("SET ex v EX 100"), Resp::ok());
    assert_eq!(c.run("SET px v PX 100000"), Resp::ok());
    assert_eq!(c.run("SET k v"), Resp::ok());
    assert_eq!(c.int("EXPIRE k 100"), 1);
    std::thread::sleep(Duration::from_millis(1_500));
    server.kill();

    let server = Server::start(dir.path(), &[]);
    let mut c = server.client();
    assert_eq!(c.sorted("SMEMBERS s"), left);
    for key in ["ex", "px", "k"] {
        let pttl = c.int(&format!("PTTL {key}"));
        assert!(pttl > 90_000 && pttl <= 98_500, "PTTL {key} = {pttl}");
    }
    server.stop();
}

#[test]
fn snapshot_then_more_writes_then_restart() {
    let dir = TempDir::new("snapshot");
    let args = ["--appendfsync", "always", "--snapshot-threshold", "16k"];
    let mut server = Server::start(dir.path(), &args);
    let mut c = server.client();
    for i in 0..1_000 {
        assert_eq!(c.run(&format!("SET key{i} value{i}")), Resp::ok());
    }
    assert_eq!(c.int("RPUSH list a b c"), 3);
    server.wait_for_log("snapshot written");
    assert!(dir.path().join("snapshot.resp").exists());
    // After the snapshot: changes to keys it holds, and new keys.
    assert_eq!(c.int("DEL key0"), 1);
    assert_eq!(c.run("SET key1 changed"), Resp::ok());
    assert_eq!(c.run("LPOP list"), bulk("a"));
    assert_eq!(c.run("SET new v"), Resp::ok());
    server.kill();

    let server = Server::start(dir.path(), &args);
    let mut c = server.client();
    assert_eq!(c.run("GET key0"), Resp::Null);
    assert_eq!(c.run("GET key1"), bulk("changed"));
    assert_eq!(c.run("GET key999"), bulk("value999"));
    assert_eq!(c.strings("LRANGE list 0 -1"), ["b", "c"]);
    assert_eq!(c.run("GET new"), bulk("v"));
    assert_eq!(c.int("DBSIZE"), 1_001);
    server.stop();
}

/// With `--snapshot-threshold 16k`, once the dataset outgrows 16 KB,
/// automatic compaction backs off to the snapshot size instead of
/// re-snapshotting on every 16 KB of WAL, and SIGKILL recovery across
/// multiple compactions loses 0 acknowledged writes and preserves TTLs.
#[test]
fn growth_based_snapshot_trigger_end_to_end() {
    let dir = TempDir::new("growth");
    let args = ["--appendfsync", "everysec", "--snapshot-threshold", "16k"];
    let mut server = Server::start(dir.path(), &args);
    let mut c = server.client();

    // Load ~150 KB of data with TTLs on every 5th key.
    let val = "x".repeat(700);
    for i in 0..200u32 {
        let cmd = if i % 5 == 0 {
            format!("SET key{i:04} {val} EX 300")
        } else {
            format!("SET key{i:04} {val}")
        };
        assert_eq!(c.run(&cmd), Resp::ok());
    }
    assert_eq!(c.run("WAITAOF 1 0 0"), Resp::Array(vec![Resp::Integer(1), Resp::Integer(0)]));
    server.wait_for_log("snapshot written");
    // Let any in-flight background compaction settle, then ensure the full
    // dataset is in `snapshot.resp` with a fresh WAL.
    server.drain_logs(Duration::from_millis(300));
    let snap_path = dir.path().join("snapshot.resp");
    if fs::metadata(&snap_path).unwrap().len() < 100_000 {
        assert_eq!(c.run("SAVE"), Resp::ok());
    }
    let snap_size = fs::metadata(&snap_path).unwrap().len();
    assert!(snap_size >= 100_000, "expected snapshot >= 100 KB, got {snap_size}");
    let snaps_before = server.log_count("snapshot written");

    // Write ~40 KB of overwrites (> 2x the 16 KB threshold, < snap_size).
    // Automatic compaction must NOT trigger.
    let val2 = "y".repeat(700);
    for i in 0..55u32 {
        let cmd = if i % 5 == 0 {
            format!("SET key{i:04} {val2} EX 400")
        } else {
            format!("SET key{i:04} {val2}")
        };
        assert_eq!(c.run(&cmd), Resp::ok());
    }
    assert_eq!(c.run("WAITAOF 1 0 0"), Resp::Array(vec![Resp::Integer(1), Resp::Integer(0)]));
    let wal_len: u64 = wal_files(dir.path())
        .iter()
        .map(|p| fs::metadata(p).unwrap().len())
        .sum();
    assert!(
        wal_len > 32 * 1024 && wal_len < snap_size,
        "WAL size {wal_len} should be between 32 KB and snapshot size {snap_size}"
    );
    server.drain_logs(Duration::from_millis(350));
    assert_eq!(
        server.log_count("snapshot written"),
        snaps_before,
        "auto-compaction re-triggered before WAL reached snapshot size {snap_size}"
    );

    // Push WAL past `snap_size` -> a growth-based automatic compaction triggers.
    let val3 = "z".repeat(700);
    for i in 55..250u32 {
        let idx = i % 200;
        let cmd = if idx % 5 == 0 {
            format!("SET key{idx:04} {val3} EX 500")
        } else {
            format!("SET key{idx:04} {val3}")
        };
        assert_eq!(c.run(&cmd), Resp::ok());
    }
    assert_eq!(c.run("WAITAOF 1 0 0"), Resp::Array(vec![Resp::Integer(1), Resp::Integer(0)]));
    server.wait_for_log_count("snapshot written", snaps_before + 1);

    // Post-compaction writes before SIGKILL.
    assert_eq!(c.run("SET after_compaction alive EX 600"), Resp::ok());
    assert_eq!(c.int("DEL key0001"), 1);
    server.kill();

    let server = Server::start(dir.path(), &args);
    let mut c = server.client();
    assert_eq!(c.int("DBSIZE"), 200);
    assert_eq!(c.run("GET key0001"), Resp::Null);
    assert_eq!(c.run("GET key0000"), bulk(&val3));
    assert_eq!(c.run("GET key0054"), bulk(&val2));
    assert_eq!(c.run("GET after_compaction"), bulk("alive"));
    let ttl_after = c.int("TTL after_compaction");
    assert!(ttl_after > 550 && ttl_after <= 600, "TTL after_compaction = {ttl_after}");
    let ttl_k0 = c.int("TTL key0000");
    assert!(ttl_k0 > 450 && ttl_k0 <= 500, "TTL key0000 = {ttl_k0}");
    let ttl_k50 = c.int("TTL key0050");
    assert!(ttl_k50 > 350 && ttl_k50 <= 400, "TTL key0050 = {ttl_k50}");
    server.stop();
}

/// `--snapshot-threshold 0` disables automatic compaction while keeping manual
/// `SAVE` working.
#[test]
fn snapshot_threshold_zero_never_auto_compacts_end_to_end() {
    let dir = TempDir::new("threshold-zero");
    let args = ["--appendfsync", "everysec", "--snapshot-threshold", "0"];
    let mut server = Server::start(dir.path(), &args);
    let mut c = server.client();

    let val = "a".repeat(1024);
    for i in 0..120u32 {
        assert_eq!(c.run(&format!("SET k{i} {val}")), Resp::ok());
    }
    assert_eq!(c.run("WAITAOF 1 0 0"), Resp::Array(vec![Resp::Integer(1), Resp::Integer(0)]));
    server.drain_logs(Duration::from_millis(350));
    assert!(!dir.path().join("snapshot.resp").exists());
    assert_eq!(server.log_count("snapshot written"), 0);

    // Manual SAVE still writes a snapshot; writing more data afterwards still
    // does not trigger automatic compaction.
    assert_eq!(c.run("SAVE"), Resp::ok());
    assert!(dir.path().join("snapshot.resp").exists());
    for i in 120..260u32 {
        assert_eq!(c.run(&format!("SET k{i} {val}")), Resp::ok());
    }
    assert_eq!(c.run("WAITAOF 1 0 0"), Resp::Array(vec![Resp::Integer(1), Resp::Integer(0)]));
    server.drain_logs(Duration::from_millis(350));
    assert_eq!(server.log_count("snapshot written"), 0);
    server.stop();

    let server = Server::start(dir.path(), &args);
    let mut c = server.client();
    assert_eq!(c.int("DBSIZE"), 260);
    assert_eq!(c.run("GET k259"), bulk(&val));
    server.stop();
}

#[test]
fn a_torn_log_tail_is_cut_but_garbage_refuses_to_start() {
    let dir = TempDir::new("tail");
    let server = Server::start(dir.path(), &[]);
    let mut c = server.client();
    assert_eq!(c.run("SET a 1"), Resp::ok());
    assert_eq!(c.run("SET b 2"), Resp::ok());
    server.stop();

    // A crash in the middle of writing a record leaves part of it.
    let wal = wal_files(dir.path()).pop().unwrap();
    append_to(&wal, b"*3\r\n$3\r\nSET\r\n$1\r\nc\r\n$5\r\nhal");
    let mut server = Server::start(dir.path(), &[]);
    server.wait_for_log("truncated_bytes=");
    assert!(server.lines.iter().any(|l| l.contains("recovered") && !l.contains("truncated_bytes=0")));
    let mut c = server.client();
    assert_eq!(c.run("GET a"), bulk("1"));
    assert_eq!(c.run("GET c"), Resp::Null);
    // Writing after the cut works, and survives.
    assert_eq!(c.run("SET c 3"), Resp::ok());
    server.stop();
    let server = Server::start(dir.path(), &[]);
    let mut c = server.client();
    assert_eq!(c.run("GET c"), bulk("3"));
    server.stop();

    // Bytes that are not RESP at all are damage, not a torn write.
    let wal = wal_files(dir.path()).pop().unwrap();
    append_to(&wal, b"this is not a record\r\n");
    let (status, log) = Server::spawn(dir.path(), &[]).exit();
    assert!(!status.success());
    assert!(log.contains("cannot recover") && log.contains("corrupt"), "{log}");
}

#[test]
fn v2_checksummed_torn_tail_recovers_while_bit_flip_refuses_to_start() {
    let dir = TempDir::new("v2-e2e-checksum");
    let server = Server::start(dir.path(), &[]);
    let mut c = server.client();
    assert_eq!(c.run("SET keep_me intact_value"), Resp::ok());
    assert_eq!(c.run("SAVE"), Resp::ok());
    assert_eq!(c.run("SET wal_key wal_value_12345"), Resp::ok());
    server.stop();

    // Torn `!` checksum prefix at the end of the active WAL is trimmed on startup.
    let wal = wal_files(dir.path()).pop().unwrap();
    append_to(&wal, b"!0123456789ab");
    let mut server = Server::start(dir.path(), &[]);
    server.wait_for_log("truncated_bytes=13");
    let mut c = server.client();
    assert_eq!(c.run("GET keep_me"), bulk("intact_value"));
    assert_eq!(c.run("GET wal_key"), bulk("wal_value_12345"));
    server.stop();

    // Non-hex `!zzzz` tail at EOF is immediate corruption, never mistaken for a torn tail.
    let wal = wal_files(dir.path()).pop().unwrap();
    let clean_wal = fs::read(&wal).unwrap();
    append_to(&wal, b"!zzzz");
    let (status, log) = Server::spawn(dir.path(), &[]).exit();
    assert!(!status.success());
    assert!(log.contains("cannot recover") && log.contains("corrupt"), "{log}");
    fs::write(&wal, &clean_wal).unwrap();

    // Single-bit flip inside the WAL payload ("wal_value_12345") refuses to start.
    let mut damaged_wal = clean_wal.clone();
    let payload_idx = clean_wal
        .windows(b"wal_value_12345".len())
        .position(|w| w == b"wal_value_12345")
        .unwrap();
    damaged_wal[payload_idx + 2] ^= 0x01;
    fs::write(&wal, &damaged_wal).unwrap();
    let (status, log) = Server::spawn(dir.path(), &[]).exit();
    assert!(!status.success());
    assert!(log.contains("checksum mismatch"), "{log}");
    fs::write(&wal, &clean_wal).unwrap();

    // Single-bit flip inside `snapshot.resp` payload ("intact_value") refuses to start.
    let snap = dir.path().join("snapshot.resp");
    let mut damaged_snap = fs::read(&snap).unwrap();
    let snap_idx = damaged_snap
        .windows(b"intact_value".len())
        .position(|w| w == b"intact_value")
        .unwrap();
    damaged_snap[snap_idx + 1] ^= 0x01;
    fs::write(&snap, &damaged_snap).unwrap();
    let (status, log) = Server::spawn(dir.path(), &[]).exit();
    assert!(!status.success());
    assert!(log.contains("checksum mismatch"), "{log}");
}

#[test]
fn a_second_server_refuses_the_same_dir() {
    let dir = TempDir::new("lock");
    let server = Server::start(dir.path(), &[]);
    let (status, log) = Server::spawn(dir.path(), &[]).exit();
    assert!(!status.success());
    assert!(log.contains("in use by another instance"), "{log}");
    // The first is unaffected.
    let mut c = server.client();
    assert_eq!(c.run("SET k v"), Resp::ok());
    server.stop();
}

#[test]
fn persistence_flags_are_checked() {
    for (args, message) in [
        (&["--appendfsync", "sometimes"][..], "--appendfsync must be always or everysec"),
        (&["--snapshot-threshold", "lots"], "invalid --snapshot-threshold"),
        (&["--appendfsync", "always"], "--appendfsync needs --dir"),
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

/// Rough end-to-end write throughput and latency over TCP with persistence
/// off, `everysec` and `always`: `PROBE_CLIENTS` connections (default
/// 1,8,32), each sending one SET and waiting for its reply, as a client
/// without pipelining does. Run with `cargo test --release --test
/// persistence -- --ignored --nocapture server_throughput`.
#[test]
#[ignore]
fn server_throughput_by_fsync_policy() {
    let clients_list: Vec<usize> = std::env::var("PROBE_CLIENTS")
        .map(|t| t.split(',').map(|n| n.parse().unwrap()).collect())
        .unwrap_or_else(|_| vec![1, 8, 32]);
    let run_for = Duration::from_secs(2);
    for clients in clients_list {
        for policy in ["off", "everysec", "always"] {
            let dir = TempDir::new("probe");
            let mut args: Vec<std::ffi::OsString> = vec!["--port".into(), "0".into()];
            if policy != "off" {
                args.extend(["--dir".into(), dir.path().into()]);
                args.extend(["--appendfsync".into(), policy.into()]);
            }
            let server = Server::spawn_with(&args).listening();
            let port = server.port;
            let started = Instant::now();
            let workers: Vec<_> = (0..clients)
                .map(|w| {
                    std::thread::spawn(move || {
                        let mut c = Client::connect(port);
                        let mut latencies = Vec::new();
                        let mut done = 0u64;
                        while started.elapsed() < run_for {
                            let began = Instant::now();
                            let reply = c.try_run(&format!("SET k{w}:{} some-value-of-moderate-size", done % 10_000));
                            assert_eq!(reply.unwrap(), Resp::ok());
                            latencies.push(began.elapsed().as_nanos() as u64);
                            done += 1;
                        }
                        latencies
                    })
                })
                .collect();
            let mut latencies: Vec<u64> =
                workers.into_iter().flat_map(|w| w.join().unwrap()).collect();
            let rate = latencies.len() as f64 / started.elapsed().as_secs_f64();
            latencies.sort_unstable();
            let at = |q: f64| latencies[((latencies.len() - 1) as f64 * q) as usize] as f64 / 1000.0;
            println!(
                "{clients:>3} clients {policy:<8}: {rate:>8.0} writes/s, p50 {:.1} us p99 {:.1} us p99.9 {:.1} us",
                at(0.5),
                at(0.99),
                at(0.999)
            );
            server.stop();
        }
    }
}
