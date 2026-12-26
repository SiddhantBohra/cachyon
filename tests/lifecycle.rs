//! The persistence and lifecycle commands against the real binary: `SAVE`,
//! `BGSAVE`, `BGREWRITEAOF` and `LASTSAVE` really write a snapshot that a
//! restart loads, `SHUTDOWN` really stops the server and nothing it had
//! acknowledged is lost, and `WAIT` and `WAITAOF` really wait. What the
//! commands answer where the reference answers the same is in
//! `tests/compat/persistence.txt`.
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
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

// ---- the harness of tests/persistence.rs ---------------------------------

struct TempDir(PathBuf);

impl TempDir {
    fn new(tag: &str) -> TempDir {
        static NEXT: AtomicU64 = AtomicU64::new(0);
        let name = format!(
            "cachyon-lifecycle-{tag}-{}-{}",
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

    /// The next reply, to a command that was sent already.
    fn try_run_reading(&mut self) -> Resp {
        loop {
            match parse(&self.buffer) {
                Ok((reply, used)) => {
                    self.buffer.advance(used);
                    return reply;
                }
                Err(ParseError::Incomplete) => {}
                Err(error) => panic!("invalid reply: {error}"),
            }
            let mut chunk = [0u8; 64 * 1024];
            let n = self.socket.read(&mut chunk).unwrap();
            assert!(n > 0, "the server closed the connection");
            self.buffer.extend_from_slice(&chunk[..n]);
        }
    }

    fn int(&mut self, line: &str) -> i64 {
        match self.run(line) {
            Resp::Integer(n) => n,
            other => panic!("{line}: {other:?}"),
        }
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


// ---- helpers of this file ------------------------------------------------

/// A server that keeps nothing on disk.
fn without_dir() -> Server {
    let args: Vec<std::ffi::OsString> = ["--port", "0", "--shards", "4"].iter().map(Into::into).collect();
    Server::spawn_with(&args).listening()
}

fn error(text: &str) -> Resp {
    Resp::error(text)
}

fn unix_seconds() -> i64 {
    SystemTime::now().duration_since(UNIX_EPOCH).unwrap().as_secs() as i64
}

fn snapshot(dir: &TempDir) -> PathBuf {
    dir.path().join("snapshot.resp")
}

/// The generations of the write-ahead log files in `dir`.
fn generations(dir: &TempDir) -> Vec<u64> {
    let mut found: Vec<u64> = fs::read_dir(dir.path())
        .unwrap()
        .filter_map(|entry| {
            let name = entry.unwrap().file_name().into_string().unwrap();
            name.strip_prefix("wal-")?.strip_suffix(".log")?.parse().ok()
        })
        .collect();
    found.sort_unstable();
    found
}

/// The size of the log file of `generation`.
fn wal_len(dir: &TempDir, generation: u64) -> u64 {
    fs::metadata(dir.path().join(format!("wal-{generation:020}.log"))).unwrap().len()
}

/// Wait until `done` holds.
fn eventually(what: &str, mut done: impl FnMut() -> bool) {
    let deadline = Instant::now() + Duration::from_secs(20);
    while !done() {
        assert!(Instant::now() < deadline, "never happened: {what}");
        std::thread::sleep(Duration::from_millis(10));
    }
}

/// How many records of each kind the server said it recovered.
fn recovered(server: &mut Server) -> (u64, u64) {
    let line = server.wait_for_log("recovered");
    let field = |name: &str| -> u64 {
        let value = line.split(&format!("{name}=")).nth(1).unwrap_or_else(|| panic!("no {name} in {line}"));
        value.chars().take_while(char::is_ascii_digit).collect::<String>().parse().unwrap()
    };
    (field("snapshot_records"), field("log_records"))
}

/// Send `line` and expect the server to close the connection without a
/// reply, as `SHUTDOWN` does.
fn closes(client: &mut Client, line: &str) {
    match client.try_run(line) {
        Err(error) => assert!(
            matches!(
                error.kind(),
                std::io::ErrorKind::UnexpectedEof | std::io::ErrorKind::ConnectionReset | std::io::ErrorKind::BrokenPipe
            ),
            "{line}: {error}"
        ),
        Ok(reply) => panic!("{line} was answered: {reply:?}"),
    }
}

fn two(first: i64, second: i64) -> Resp {
    Resp::Array(vec![Resp::Integer(first), Resp::Integer(second)])
}

// ---- SAVE, BGSAVE, BGREWRITEAOF, LASTSAVE --------------------------------

#[test]
fn save_writes_a_snapshot_that_a_restart_loads() {
    let dir = TempDir::new("save");
    // The log never compacts by itself: every snapshot here was asked for.
    let args = ["--snapshot-threshold", "0"];
    let before = unix_seconds();
    let mut server = Server::start(dir.path(), &args);
    assert_eq!(recovered(&mut server), (0, 0));
    let mut c = server.client();
    for i in 0..200 {
        assert_eq!(c.run(&format!("SET key{i} value{i}")), Resp::ok());
    }
    assert_eq!(c.int("RPUSH list a b c"), 3);
    assert_eq!(c.int("HSET hash f v"), 1);
    assert_eq!(c.run("SET fleeting v PX 600000"), Resp::ok());
    // Until something is saved, LASTSAVE is when the server started.
    let started = c.int("LASTSAVE");
    assert!((before..=unix_seconds()).contains(&started), "{started}");
    assert!(!snapshot(&dir).exists());
    let first = generation(&dir);
    assert!(wal_len(&dir, first) > 0);

    assert_eq!(c.run("SAVE"), Resp::ok());
    assert!(snapshot(&dir).exists());
    // The snapshot replaces the log it covers.
    assert_eq!(generations(&dir), [first + 1]);
    assert_eq!(wal_len(&dir, first + 1), 0);
    let saved = c.int("LASTSAVE");
    assert!((started..=unix_seconds()).contains(&saved), "{saved}");
    assert_eq!(c.run("SAVE x"), error("ERR wrong number of arguments for 'save' command"));

    // After the snapshot: changes to what it holds, and something new.
    assert_eq!(c.int("DEL key0"), 1);
    assert_eq!(c.run("SET key1 changed"), Resp::ok());
    assert_eq!(c.run("SET new v"), Resp::ok());
    server.kill();

    let mut server = Server::start(dir.path(), &args);
    let (from_snapshot, from_log) = recovered(&mut server);
    assert!(from_snapshot > 0, "nothing was loaded from the snapshot");
    assert_eq!(from_log, 3);
    let mut c = server.client();
    assert_eq!(c.run("GET key0"), Resp::Null);
    assert_eq!(c.run("GET key1"), bulk("changed"));
    assert_eq!(c.run("GET key199"), bulk("value199"));
    assert_eq!(c.strings("LRANGE list 0 -1"), ["a", "b", "c"]);
    assert_eq!(c.run("HGET hash f"), bulk("v"));
    assert_eq!(c.run("GET new"), bulk("v"));
    let ttl = c.int("PTTL fleeting");
    assert!((1..=600_000).contains(&ttl), "{ttl}");
    assert_eq!(c.int("DBSIZE"), 203);
    // A second save, of a server that loaded the first.
    assert_eq!(c.run("SAVE"), Resp::ok());
    server.kill();

    let mut server = Server::start(dir.path(), &args);
    let (_, from_log) = recovered(&mut server);
    assert_eq!(from_log, 0);
    assert_eq!(server.client().int("DBSIZE"), 203);
    server.stop();
}

/// Wait until no snapshot is in progress: `SAVE` is refused while one is,
/// and otherwise takes one of its own, which is over when it answers.
fn settled(c: &mut Client) {
    eventually("the snapshot in progress to end", || c.run("SAVE") == Resp::ok());
}

/// The one generation of the log there is, between snapshots: each
/// snapshot starts a new one and deletes those before it.
fn generation(dir: &TempDir) -> u64 {
    let found = generations(dir);
    assert_eq!(found.len(), 1, "{found:?}");
    found[0]
}

#[test]
fn bgsave_and_bgrewriteaof_compact_the_log_in_the_background() {
    let dir = TempDir::new("bgsave");
    let args = ["--snapshot-threshold", "0"];
    let server = Server::start(dir.path(), &args);
    let mut c = server.client();
    for i in 0..100 {
        assert_eq!(c.run(&format!("SET key{i} value{i}")), Resp::ok());
    }
    let started = c.int("LASTSAVE");
    let first = generation(&dir);
    assert!(!snapshot(&dir).exists());
    assert_eq!(c.run("BGSAVE"), Resp::simple("Background saving started"));
    // The log before the snapshot is deleted once the snapshot is there.
    eventually("the snapshot BGSAVE asked for", || generations(&dir) == [first + 1]);
    assert!(snapshot(&dir).exists());
    assert!(c.int("LASTSAVE") >= started);

    for (line, reply) in [
        ("BGREWRITEAOF", "Background append only file rewriting started"),
        ("bgsave schedule", "Background saving started"),
    ] {
        settled(&mut c);
        let before = generation(&dir);
        assert_eq!(c.run("SET after save"), Resp::ok());
        assert_eq!(c.run(line), Resp::simple(reply));
        eventually(line, || generations(&dir) == [before + 1]);
    }

    // Inside a transaction they are only scheduled, in the reference's
    // words, and happen all the same.
    for (line, reply) in [
        ("BGSAVE", "Background saving scheduled"),
        ("BGSAVE SCHEDULE", "Background saving scheduled"),
        ("BGREWRITEAOF", "Background append only file rewriting scheduled"),
    ] {
        settled(&mut c);
        let before = generation(&dir);
        assert_eq!(c.run("MULTI"), Resp::ok());
        assert_eq!(c.run("SET in transaction"), Resp::simple("QUEUED"));
        assert_eq!(c.run(line), Resp::simple("QUEUED"));
        assert_eq!(c.run("EXEC"), Resp::Array(vec![Resp::ok(), Resp::simple(reply)]), "{line}");
        eventually(line, || generations(&dir) == [before + 1]);
    }

    assert_eq!(c.run("BGSAVE x"), error("ERR syntax error"));
    assert_eq!(c.run("BGSAVE SCHEDULE x"), error("ERR syntax error"));
    assert_eq!(
        c.run("BGREWRITEAOF x"),
        error("ERR wrong number of arguments for 'bgrewriteaof' command")
    );
    // Not from a script.
    let refused = c.run("EVAL return(redis.call('bgsave')) 0");
    assert!(
        matches!(&refused, Resp::Error(message) if message.starts_with(b"ERR This Redis command is not allowed from script")),
        "{refused:?}"
    );
    settled(&mut c);
    server.kill();

    let mut server = Server::start(dir.path(), &args);
    let (from_snapshot, from_log) = recovered(&mut server);
    assert!(from_snapshot > 0);
    assert_eq!(from_log, 0);
    let mut c = server.client();
    assert_eq!(c.int("DBSIZE"), 102);
    assert_eq!(c.run("GET in"), bulk("transaction"));
    assert_eq!(c.run("GET key99"), bulk("value99"));
    server.stop();
}

/// While one snapshot is being written, a second is refused as the
/// reference refuses a second child of the same kind.
#[test]
fn a_save_in_progress_refuses_another() {
    let dir = TempDir::new("busy");
    let server = Server::start(dir.path(), &["--snapshot-threshold", "0"]);
    let mut c = server.client();
    let value = "v".repeat(1024);
    for i in 0..500 {
        assert_eq!(c.run(&format!("SET big{i} {value}")), Resp::ok());
    }
    let in_progress = "ERR Background save already in progress";
    let rewriting = "ERR Background append only file rewriting already in progress";
    let expected = [error(in_progress), error(in_progress), error(in_progress), error(rewriting)];
    // Sent on the heels of a BGSAVE these find it in progress, unless the
    // snapshot was written before they arrived: so, a few tries.
    let mut refused = false;
    for _ in 0..50 {
        settled(&mut c);
        assert_eq!(c.run("BGSAVE"), Resp::simple("Background saving started"));
        let mut wire = Vec::new();
        for line in ["BGSAVE", "SAVE", "BGSAVE SCHEDULE", "BGREWRITEAOF"] {
            wire.extend_from_slice(&Resp::bulk_array(line.split(' ').map(str::to_owned)).to_bytes());
        }
        c.socket.write_all(&wire).unwrap();
        let replies = [(); 4].map(|()| c.try_run_reading());
        if replies == expected {
            refused = true;
            break;
        }
    }
    assert!(refused, "no snapshot was ever found in progress");
    settled(&mut c);
    assert_eq!(c.int("DBSIZE"), 500);
    server.stop();
}

#[test]
fn without_a_data_directory_nothing_is_saved_and_the_commands_say_so() {
    let server = without_dir();
    let mut c = server.client();
    let off = "ERR persistence is off: nothing is saved unless the server is started with --dir";
    for line in ["SAVE", "BGSAVE", "BGSAVE SCHEDULE", "BGREWRITEAOF"] {
        assert_eq!(c.run(line), error(off), "{line}");
    }
    assert_eq!(c.run("MULTI"), Resp::ok());
    assert_eq!(c.run("BGSAVE"), Resp::simple("QUEUED"));
    assert_eq!(c.run("BGREWRITEAOF"), Resp::simple("QUEUED"));
    assert_eq!(c.run("EXEC"), Resp::Array(vec![error(off), error(off)]));
    let started = c.int("LASTSAVE");
    assert!((unix_seconds() - 60..=unix_seconds()).contains(&started), "{started}");
    assert_eq!(
        c.run("WAITAOF 1 0 0"),
        error("ERR WAITAOF cannot be used when numlocal is set but appendonly is disabled.")
    );
    assert_eq!(c.run("WAITAOF 0 0 0"), two(0, 0));
    server.stop();
}

// ---- SHUTDOWN -------------------------------------------------------------

#[test]
fn shutdown_saves_stops_the_server_and_loses_nothing() {
    for (line, saves) in [("SHUTDOWN", true), ("SHUTDOWN SAVE", true), ("shutdown now force", true), ("SHUTDOWN NOSAVE", false), ("SHUTDOWN NOSAVE NOW", false)] {
        let dir = TempDir::new("shutdown");
        let args = ["--snapshot-threshold", "0"];
        let server = Server::start(dir.path(), &args);
        let mut c = server.client();
        let mut idle = server.client();
        assert_eq!(idle.run("PING"), Resp::simple("PONG"));
        for i in 0..50 {
            assert_eq!(c.run(&format!("SET key{i} value{i}")), Resp::ok());
        }
        // The arguments are checked, and a refused SHUTDOWN changes nothing.
        assert_eq!(c.run("SHUTDOWN bogus"), error("ERR syntax error"), "{line}");
        assert_eq!(c.run("SHUTDOWN SAVE NOSAVE"), error("ERR syntax error"), "{line}");
        assert_eq!(c.run("SHUTDOWN ABORT NOW"), error("ERR syntax error"), "{line}");
        assert_eq!(c.run("SHUTDOWN ABORT"), error("ERR No shutdown in progress."), "{line}");
        assert_eq!(c.run("MULTI"), Resp::ok());
        assert_eq!(c.run("SHUTDOWN"), error("ERR Command not allowed inside a transaction"));
        assert_eq!(c.run("DISCARD"), Resp::ok());
        let from_script = c.run("EVAL return(redis.call('shutdown')) 0");
        assert!(matches!(from_script, Resp::Error(_)), "{from_script:?}");
        assert_eq!(c.run("PING"), Resp::simple("PONG"));
        assert!(!snapshot(&dir).exists());

        // No reply: the connection is closed, and what was sent behind the
        // command on it is not run.
        let mut wire = Resp::bulk_array(line.split_whitespace().map(str::to_owned)).to_bytes().to_vec();
        wire.extend_from_slice(&Resp::bulk_array(["SET", "behind", "shutdown"].map(str::to_owned)).to_bytes());
        c.socket.write_all(&wire).unwrap();
        let mut rest = Vec::new();
        let _ = c.socket.read_to_end(&mut rest);
        assert!(rest.is_empty(), "{line} was answered: {:?}", String::from_utf8_lossy(&rest));
        // The other connections are closed too.
        eventually("the idle connection to be closed", || idle.try_run("PING").is_err());
        let (status, log) = server.exit();
        assert!(status.success(), "{line}: exit {status:?}; log:\n{log}");
        assert!(log.contains("received SHUTDOWN"), "{log}");
        assert!(log.contains("cachyon stopped"), "{log}");
        assert_eq!(snapshot(&dir).exists(), saves, "{line}");

        let mut server = Server::start(dir.path(), &args);
        let (from_snapshot, from_log) = recovered(&mut server);
        if saves {
            assert!(from_snapshot > 0, "{line}");
            assert_eq!(from_log, 0, "{line}");
        } else {
            // Nothing was lost for it: the log has every write.
            assert_eq!((from_snapshot, from_log), (0, 50), "{line}");
        }
        let mut c = server.client();
        assert_eq!(c.int("DBSIZE"), 50, "{line}");
        assert_eq!(c.run("GET key49"), bulk("value49"), "{line}");
        assert_eq!(c.run("GET behind"), Resp::Null, "{line}");
        server.stop();
    }
}

#[test]
fn shutdown_without_a_data_directory() {
    // Asked to save with nowhere to save to, it refuses and keeps running.
    let server = without_dir();
    let mut c = server.client();
    assert_eq!(c.run("SET k v"), Resp::ok());
    assert_eq!(c.run("SHUTDOWN SAVE"), error("ERR Errors trying to SHUTDOWN. Check logs."));
    assert_eq!(c.run("SHUTDOWN SAVE NOW"), error("ERR Errors trying to SHUTDOWN. Check logs."));
    assert_eq!(c.run("GET k"), bulk("v"));
    // Unless it is told to stop whatever happens.
    closes(&mut c, "SHUTDOWN SAVE FORCE");
    let (status, log) = server.exit();
    assert!(status.success(), "exit {status:?}; log:\n{log}");

    for line in ["SHUTDOWN", "SHUTDOWN NOSAVE", "SHUTDOWN NOW", "shutdown force"] {
        let server = without_dir();
        let mut c = server.client();
        assert_eq!(c.run("SET k v"), Resp::ok());
        closes(&mut c, line);
        let (status, log) = server.exit();
        assert!(status.success(), "{line}: exit {status:?}; log:\n{log}");
        assert!(log.contains("cachyon stopped"), "{line}: {log}");
    }
}

/// A connection blocked in a command does not keep the server from
/// stopping.
#[test]
fn shutdown_ends_the_connections_that_wait() {
    let dir = TempDir::new("waiting");
    let server = Server::start(dir.path(), &[]);
    let mut c = server.client();
    let mut waits = server.client();
    let mut pops = server.client();
    waits.socket.write_all(&Resp::bulk_array(["WAIT", "1", "0"].map(str::to_owned)).to_bytes()).unwrap();
    pops.socket.write_all(&Resp::bulk_array(["BLPOP", "nothing", "0"].map(str::to_owned)).to_bytes()).unwrap();
    eventually("both connections to be blocked", || {
        let Resp::Bulk(list) = c.run("CLIENT LIST") else { panic!("CLIENT LIST") };
        let list = String::from_utf8_lossy(&list).into_owned();
        list.lines().filter(|line| line.contains(" flags=b ")).count() == 2
    });
    assert_eq!(c.run("SET k v"), Resp::ok());
    let asked = Instant::now();
    closes(&mut c, "SHUTDOWN");
    let (status, log) = server.exit();
    assert!(status.success(), "exit {status:?}; log:\n{log}");
    assert!(asked.elapsed() < Duration::from_secs(10), "{:?}", asked.elapsed());
    for blocked in [&mut waits, &mut pops] {
        let mut rest = Vec::new();
        let _ = blocked.socket.read_to_end(&mut rest);
        assert!(rest.is_empty(), "{:?}", String::from_utf8_lossy(&rest));
    }
    let server = Server::start(dir.path(), &[]);
    assert_eq!(server.client().run("GET k"), bulk("v"));
    server.stop();
}

/// A server that a script keeps busy tells its clients to send `SHUTDOWN
/// NOSAVE`, so that must stop it, though the script never ends: at once,
/// keeping what was acknowledged and nothing of the script.
#[test]
fn shutdown_nosave_stops_a_server_that_a_script_keeps_busy() {
    let dir = TempDir::new("busy-script");
    let server = Server::start(dir.path(), &[]);
    let mut c = server.client();
    assert_eq!(c.run("SET kept v"), Resp::ok());
    let mut looping = server.client();
    let script = "redis.call('SET','unfinished','v') while true do end";
    looping
        .socket
        .write_all(&Resp::bulk_array(["EVAL", script, "0"].map(str::to_owned)).to_bytes())
        .unwrap();
    let busy = |reply: &Resp| matches!(reply, Resp::Error(message) if message.starts_with(b"BUSY"));
    eventually("the server to be busy", || busy(&c.run("PING")));
    // Saving needs the shards the script holds.
    assert!(busy(&c.run("SHUTDOWN")));
    assert!(busy(&c.run("SHUTDOWN SAVE")));
    assert!(busy(&c.run("SHUTDOWN NOW FORCE")));
    assert_eq!(c.run("SHUTDOWN ABORT"), error("ERR No shutdown in progress."));
    assert_eq!(c.run("SHUTDOWN NOSAVE SAVE"), error("ERR syntax error"));
    let asked = Instant::now();
    closes(&mut c, "SHUTDOWN NOSAVE");
    let (status, log) = server.exit();
    assert!(status.success(), "exit {status:?}; log:\n{log}");
    assert!(asked.elapsed() < Duration::from_secs(5), "{:?}", asked.elapsed());
    assert!(log.contains("stopping at once"), "{log}");
    // The script was never answered.
    let mut rest = Vec::new();
    let _ = looping.socket.read_to_end(&mut rest);
    assert!(rest.is_empty(), "{:?}", String::from_utf8_lossy(&rest));

    let server = Server::start(dir.path(), &[]);
    let mut c = server.client();
    assert_eq!(c.run("GET kept"), bulk("v"));
    assert_eq!(c.run("GET unfinished"), Resp::Null);
    server.stop();
}

/// A script that is running when the server is told to stop, and has not
/// made it busy, is waited for; and whatever the timing, a script that was
/// answered is a script whose writes were kept.
#[test]
fn a_script_answered_during_shutdown_is_kept() {
    for (how, spins) in [("SHUTDOWN NOSAVE", 3_000_000u64), ("SHUTDOWN", 3_000_000), ("TERM", 3_000_000), ("SHUTDOWN NOSAVE", 300_000_000)] {
        let dir = TempDir::new("late-script");
        let server = Server::start(dir.path(), &[]);
        let mut c = server.client();
        let mut slow = server.client();
        let script = format!("redis.call('SET','late','v') for i=1,{spins} do end return 'done'");
        slow.socket
            .write_all(&Resp::bulk_array(["EVAL".to_owned(), script, "0".to_owned()]).to_bytes())
            .unwrap();
        // Sent while the script runs, if it is still running.
        std::thread::sleep(Duration::from_millis(20));
        if how == "TERM" {
            let status = Command::new("kill").args(["-TERM", &server.child.id().to_string()]).status().unwrap();
            assert!(status.success());
        } else {
            // Closed without a reply, or refused because the script has
            // made the server busy meanwhile (then NOSAVE stops it).
            match c.try_run(how) {
                Err(_) => {}
                Ok(Resp::Error(message)) if message.starts_with(b"BUSY") => closes(&mut c, "SHUTDOWN NOSAVE"),
                Ok(reply) => panic!("{how}: {reply:?}"),
            }
        }
        let mut answer = Vec::new();
        let _ = slow.socket.read_to_end(&mut answer);
        let (status, log) = server.exit();
        assert!(status.success(), "{how}: exit {status:?}; log:\n{log}");
        let answered = match answer.as_slice() {
            b"$4\r\ndone\r\n" => true,
            b"" => false,
            other => panic!("{how}: the script was answered {:?}", String::from_utf8_lossy(other)),
        };

        let server = Server::start(dir.path(), &[]);
        let kept = server.client().run("GET late") == bulk("v");
        assert!(kept || !answered, "{how}, {spins} spins: the script was answered and its write is gone");
        // A short script has ended long before the grace period has.
        if spins < 10_000_000 {
            assert!(answered && kept, "{how}: answered {answered}, kept {kept}");
        }
        server.stop();
    }
}

// ---- WAIT, WAITAOF --------------------------------------------------------

#[test]
fn wait_and_waitaof_wait_for_the_replicas_there_are_not() {
    let dir = TempDir::new("wait");
    for fsync in ["everysec", "always"] {
        let server = Server::start(dir.path(), &["--appendfsync", fsync]);
        let mut c = server.client();
        assert_eq!(c.run("SET k v"), Resp::ok());

        // Nothing to wait for: at once.
        let asked = Instant::now();
        assert_eq!(c.int("WAIT 0 0"), 0);
        assert_eq!(c.int("WAIT 0 60000"), 0);
        // The log is the append-only file, and it is fsynced by the time
        // WAITAOF says so.
        assert_eq!(c.run("WAITAOF 1 0 0"), two(1, 0), "{fsync}");
        assert_eq!(c.run("WAITAOF 0 0 0"), two(1, 0), "{fsync}");
        assert_eq!(c.run("WAITAOF 1 0 60000"), two(1, 0), "{fsync}");
        assert!(asked.elapsed() < Duration::from_secs(5), "{:?}", asked.elapsed());

        // A replica is asked for: the answer comes when the time is up.
        for (line, reply) in [("WAIT 1 300", Resp::Integer(0)), ("WAITAOF 1 1 300", two(1, 0)), ("WAITAOF 0 2 300", two(1, 0))] {
            let asked = Instant::now();
            assert_eq!(c.run(line), reply, "{line}");
            let took = asked.elapsed();
            assert!(took >= Duration::from_millis(300), "{line} took {took:?}");
            assert!(took < Duration::from_secs(10), "{line} took {took:?}");
        }

        // With no timeout it waits until someone ends the wait, and is
        // listed as blocked in its command meanwhile.
        let mut other = server.client();
        let id = c.int("CLIENT ID");
        for (line, name, reply) in [("WAIT 1 0", "wait", Resp::Integer(0)), ("WAITAOF 1 1 0", "waitaof", two(1, 0))] {
            c.socket.write_all(&Resp::bulk_array(line.split(' ').map(str::to_owned)).to_bytes()).unwrap();
            eventually("the connection to be blocked", || {
                let Resp::Bulk(list) = other.run("CLIENT LIST") else { panic!("CLIENT LIST") };
                let list = String::from_utf8_lossy(&list).into_owned();
                list.lines().any(|client| {
                    client.starts_with(&format!("id={id} "))
                        && client.contains(" flags=b ")
                        && client.contains(&format!(" cmd={name} "))
                })
            });
            // Still waiting a moment later.
            c.socket.set_read_timeout(Some(Duration::from_millis(200))).unwrap();
            let mut byte = [0u8; 1];
            assert!(c.socket.read(&mut byte).is_err(), "{line} was answered by itself");
            c.socket.set_read_timeout(Some(Duration::from_secs(20))).unwrap();
            assert_eq!(other.int(&format!("CLIENT UNBLOCK {id}")), 1);
            assert_eq!(c.try_run_reading(), reply, "{line}");
            assert_eq!(other.int(&format!("CLIENT UNBLOCK {id}")), 0);
        }
        c.socket.write_all(&Resp::bulk_array(["WAIT", "1", "0"].map(str::to_owned)).to_bytes()).unwrap();
        eventually("the connection to be blocked", || other.int(&format!("CLIENT UNBLOCK {id} ERROR")) == 1);
        assert_eq!(c.try_run_reading(), error("UNBLOCKED client unblocked via CLIENT UNBLOCK"));

        // A connection that goes away while it waits is forgotten.
        let mut gone = server.client();
        gone.socket.write_all(&Resp::bulk_array(["WAIT", "1", "0"].map(str::to_owned)).to_bytes()).unwrap();
        let blocked = |other: &mut Client| {
            let Resp::Bulk(list) = other.run("CLIENT LIST") else { panic!("CLIENT LIST") };
            String::from_utf8_lossy(&list).lines().filter(|client| client.contains(" flags=b ")).count()
        };
        eventually("the connection to be blocked", || blocked(&mut other) == 1);
        drop(gone);
        eventually("the connection to be forgotten", || blocked(&mut other) == 0);

        // Nothing waits inside a transaction or a script.
        assert_eq!(c.run("MULTI"), Resp::ok());
        assert_eq!(c.run("WAIT 1 0"), Resp::simple("QUEUED"));
        assert_eq!(c.run("WAITAOF 1 1 0"), Resp::simple("QUEUED"));
        assert_eq!(c.run("EXEC"), Resp::Array(vec![Resp::Integer(0), two(1, 0)]));
        assert_eq!(c.run("EVAL return(redis.call('wait',1,0)) 0"), Resp::Integer(0));
        assert_eq!(c.run("EVAL return(redis.call('waitaof',1,1,0)) 0"), two(1, 0));
        server.stop();
    }
}
