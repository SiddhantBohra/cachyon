//! `SLOWLOG`, `LATENCY`, `MONITOR` and `DEBUG` on a real server: what the
//! compat script cannot show.
//!
//! `tests/compat/diagnostics.txt` compares replies with Redis, but not the
//! ones that hold a time or an address, and not `DEBUG`, which the reference
//! refuses unless it was started with `enable-debug-command`. Here are those:
//! what an entry of the slow log and a line of a monitor's feed hold, byte
//! for byte where the reference's bytes are known, and what `DEBUG` does once
//! it is allowed. The replies quoted are those of Redis 8.12.2, the last
//! started with `--enable-debug-command yes`.

use cachyon::diagnostics::DebugCommand;
use cachyon::engine::Engine;
use cachyon::server::{self, Options};
use cachyon::store::Store;
use std::net::SocketAddr;
use std::sync::Arc;
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream};
use tokio::sync::oneshot;
use tokio::task::JoinHandle;

struct Server {
    addr: SocketAddr,
    engine: Arc<Engine>,
    _stop: oneshot::Sender<()>,
    _serving: JoinHandle<()>,
    sweeping: JoinHandle<()>,
}

impl Drop for Server {
    fn drop(&mut self) {
        self.sweeping.abort();
    }
}

impl Server {
    /// A server that lets `who` send `DEBUG`.
    async fn start(who: DebugCommand) -> Server {
        let engine = Arc::new(Engine::new(Store::new(4)));
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let (stop, stopped) = oneshot::channel::<()>();
        let sweeping = tokio::spawn(server::sweep_expired(Arc::clone(&engine)));
        let engine_ref = Arc::clone(&engine);
        let serving = tokio::spawn(async move {
            let options = Options {
                shutdown_grace: Duration::from_millis(100),
                enable_debug_command: who,
                ..Options::default()
            };
            let stopped = async {
                let _ = stopped.await;
            };
            server::serve_until(listener, engine, options, stopped).await.unwrap();
        });
        Server { addr, engine: engine_ref, _stop: stop, _serving: serving, sweeping }
    }

    async fn connect(&self) -> Client {
        let socket = TcpStream::connect(self.addr).await.unwrap();
        socket.set_nodelay(true).unwrap();
        let addr = socket.local_addr().unwrap().to_string();
        Client { socket, buffer: Vec::new(), addr }
    }
}

/// A connection that sees replies as the bytes they are.
struct Client {
    socket: TcpStream,
    buffer: Vec<u8>,
    /// Its own end, as the server names it.
    addr: String,
}

/// The length of the first whole RESP value in `bytes`, if there is one.
fn frame(bytes: &[u8]) -> Option<usize> {
    let line = bytes.windows(2).position(|pair| pair == b"\r\n")? + 2;
    let number = || std::str::from_utf8(&bytes[1..line - 2]).ok()?.parse::<i64>().ok();
    let mut values = match bytes[0] {
        b'$' | b'=' => {
            let length = number()?;
            if length < 0 {
                return Some(line);
            }
            let end = line + length as usize + 2;
            return (bytes.len() >= end).then_some(end);
        }
        b'*' | b'~' | b'>' => number()?.max(0),
        b'%' => number()? * 2,
        // An attribute comes before the value it is about.
        b'|' => number()? * 2 + 1,
        _ => return Some(line),
    };
    let mut end = line;
    while values > 0 {
        end += frame(&bytes[end..])?;
        values -= 1;
    }
    Some(end)
}

impl Client {
    async fn send(&mut self, args: &[&[u8]]) {
        let mut wire = format!("*{}\r\n", args.len()).into_bytes();
        for arg in args {
            wire.extend_from_slice(format!("${}\r\n", arg.len()).as_bytes());
            wire.extend_from_slice(arg);
            wire.extend_from_slice(b"\r\n");
        }
        self.socket.write_all(&wire).await.unwrap();
    }

    /// One reply, as text; `None` if the server closed the connection or
    /// sent nothing for five seconds.
    async fn try_read(&mut self) -> Option<String> {
        loop {
            if let Some(end) = frame(&self.buffer) {
                let reply: Vec<u8> = self.buffer.drain(..end).collect();
                return Some(String::from_utf8_lossy(&reply).into_owned());
            }
            let read = tokio::time::timeout(Duration::from_secs(5), self.socket.read_buf(&mut self.buffer));
            match read.await {
                Ok(Ok(read)) if read > 0 => {}
                _ => return None,
            }
        }
    }

    async fn read(&mut self) -> String {
        self.try_read().await.expect("a reply")
    }

    /// Send a command of words and read its reply.
    async fn run(&mut self, line: &str) -> String {
        let args: Vec<&[u8]> = line.split_whitespace().map(str::as_bytes).collect();
        self.send(&args).await;
        self.read().await
    }

    /// Whether nothing comes within `wait`.
    async fn silent(&mut self, wait: Duration) -> bool {
        if frame(&self.buffer).is_some() {
            return false;
        }
        !matches!(
            tokio::time::timeout(wait, self.socket.read_buf(&mut self.buffer)).await,
            Ok(Ok(read)) if read > 0
        )
    }
}

fn now_seconds() -> u64 {
    SystemTime::now().duration_since(UNIX_EPOCH).unwrap().as_secs()
}

/// The entries of a `SLOWLOG GET` reply, each as its eight fields: the
/// arguments are one field, their words joined by spaces.
fn entries(reply: &str) -> Vec<Vec<String>> {
    let mut lines = reply.split("\r\n");
    let count: usize = lines.next().unwrap().strip_prefix('*').unwrap().parse().unwrap();
    let bulk = |lines: &mut std::str::Split<'_, &str>| -> String {
        let header = lines.next().unwrap();
        assert!(header.starts_with('$'), "{header:?} in {reply:?}");
        lines.next().unwrap().to_string()
    };
    let integer = |lines: &mut std::str::Split<'_, &str>| -> String {
        lines.next().unwrap().strip_prefix(':').unwrap().to_string()
    };
    (0..count)
        .map(|_| {
            assert_eq!(lines.next(), Some("*8"), "{reply:?}");
            let mut entry = vec![integer(&mut lines), integer(&mut lines), integer(&mut lines)];
            let argc: usize = lines.next().unwrap().strip_prefix('*').unwrap().parse().unwrap();
            let args: Vec<String> = (0..argc).map(|_| bulk(&mut lines)).collect();
            entry.push(args.join(" "));
            entry.push(bulk(&mut lines));
            entry.push(bulk(&mut lines));
            entry.push(integer(&mut lines));
            entry.push(integer(&mut lines));
            entry
        })
        .collect()
}

// ------------------------------------------------------------------ SLOWLOG

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_slow_command_is_logged_with_who_sent_it_and_how_long_it_took() {
    let server = Server::start(DebugCommand::Yes).await;
    let mut client = server.connect().await;
    assert_eq!(client.run("CONFIG SET slowlog-log-slower-than 50000").await, "+OK\r\n");
    assert_eq!(client.run("CLIENT SETNAME slowpoke").await, "+OK\r\n");
    assert_eq!(client.run("SET k v").await, "+OK\r\n");
    let before = now_seconds();
    assert_eq!(client.run("DEBUG SLEEP 0.2").await, "+OK\r\n");
    assert_eq!(client.run("GET k").await, "$1\r\nv\r\n");

    let log = entries(&client.run("SLOWLOG GET").await);
    let slow: Vec<&Vec<String>> = log.iter().filter(|entry| entry[3] == "DEBUG SLEEP 0.2").collect();
    assert_eq!(slow.len(), 1, "{log:?}");
    let entry = slow[0];
    let time: u64 = entry[1].parse().unwrap();
    assert!((before..=now_seconds()).contains(&time), "{entry:?}");
    let micros: u64 = entry[2].parse().unwrap();
    assert!((200_000..5_000_000).contains(&micros), "{entry:?}");
    assert_eq!(entry[4], client.addr);
    assert_eq!(entry[5], "slowpoke");
    assert_eq!(entry[6], "3");
    assert_eq!(entry[7], "0");
    // What was fast is not there.
    assert!(log.iter().all(|entry| !entry[3].starts_with("SET") && !entry[3].starts_with("GET")), "{log:?}");
    assert_eq!(client.run("SLOWLOG RESET").await, "+OK\r\n");
    assert_eq!(client.run("SLOWLOG LEN").await, ":0\r\n");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn entries_are_newest_first_cut_short_and_without_secrets() {
    let server = Server::start(DebugCommand::No).await;
    let mut client = server.connect().await;
    assert_eq!(client.run("CONFIG SET slowlog-log-slower-than 0").await, "+OK\r\n");
    assert_eq!(client.run("SLOWLOG RESET").await, "+OK\r\n");

    let long = "x".repeat(200);
    client.run(&format!("SET k {long}")).await;
    let many: Vec<String> = (0..40).map(|number| number.to_string()).collect();
    client.run(&format!("RPUSH l {}", many.join(" "))).await;
    client.run("AUTH secret").await;
    client.run("AUTH user secret").await;
    client.run("HELLO 2 AUTH user secret SETNAME me").await;
    client.send(&[b"EVAL", b"redis.call('set','a','b') return 1", b"0"]).await;
    client.read().await;
    client.run("CLIENT SETNAME named").await;
    client.run("MULTI").await;
    client.run("INCR n").await;
    client.run("EXEC").await;

    let log = entries(&client.run("SLOWLOG GET -1").await);
    let shown: Vec<(&str, &str, &str, &str)> = log
        .iter()
        .rev()
        .map(|entry| (entry[3].as_str(), entry[4].as_str(), entry[5].as_str(), entry[6].as_str()))
        .collect();
    let me = client.addr.as_str();
    let cut = format!("SET k {}... (72 more bytes)", "x".repeat(128));
    let first: Vec<String> = (0..29).map(|number| number.to_string()).collect();
    let pushed = format!("RPUSH l {} ... (11 more arguments)", first.join(" "));
    assert_eq!(shown[0], ("SLOWLOG RESET", me, "", "2"));
    assert_eq!(shown[1], (cut.as_str(), me, "", "3"));
    assert_eq!(shown[2], (pushed.as_str(), me, "", "42"));
    assert_eq!(shown[3], ("AUTH (redacted)", me, "", "2"));
    assert_eq!(shown[4], ("AUTH (redacted) (redacted)", me, "", "3"));
    assert_eq!(shown[5], ("HELLO 2 AUTH (redacted) (redacted) SETNAME me", me, "", "7"));
    // What a script calls is nobody's, and comes before the script.
    assert_eq!(shown[6], ("set a b", "", "", "3"));
    assert_eq!(shown[7], ("EVAL redis.call('set','a','b') return 1 0", me, "", "3"));
    // The name is the one the connection has once the command has run.
    assert_eq!(shown[8], ("CLIENT SETNAME named", me, "named", "3"));
    assert_eq!(shown[9], ("MULTI", me, "named", "1"));
    assert_eq!(shown[10], ("INCR n", me, "named", "2"));
    // EXEC is not logged: the next entry is the SLOWLOG GET of this test.
    assert_eq!(shown.len(), 11, "{shown:?}");
    // Ids count up from the start of the server, newest first.
    let ids: Vec<u64> = log.iter().map(|entry| entry[0].parse().unwrap()).collect();
    assert!(ids.windows(2).all(|pair| pair[0] == pair[1] + 1), "{ids:?}");
    // The same in RESP3.
    client.run("HELLO 3").await;
    assert!(client.run("SLOWLOG GET 1").await.starts_with("*1\r\n*8\r\n:"));
}

// ------------------------------------------------------------------ MONITOR

/// A line of a monitor's feed without its time, which is checked to be now.
fn untimed(line: &str) -> &str {
    let (time, rest) = line.strip_prefix('+').expect(line).split_once(' ').expect(line);
    let (seconds, micros) = time.split_once('.').expect(line);
    assert!(now_seconds().abs_diff(seconds.parse().unwrap()) <= 5, "{line:?}");
    assert!(micros.len() == 6 && micros.bytes().all(|digit| digit.is_ascii_digit()), "{line:?}");
    rest
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_monitor_is_sent_every_command_as_the_reference_writes_it() {
    let server = Server::start(DebugCommand::Yes).await;
    for resp3 in [false, true] {
        let mut monitor = server.connect().await;
        if resp3 {
            assert!(monitor.run("HELLO 3").await.starts_with("%7\r\n"));
        }
        assert_eq!(monitor.run("MONITOR").await, "+OK\r\n");
        let mut client = server.connect().await;
        let me = client.addr.clone();
        let mut expect = Vec::new();
        let mut shown = |line: &str| expect.push(line.replace("ME", &me));

        client.run("SELECT 5").await;
        shown("[5 ME] \"SELECT\" \"5\"\r\n");
        client.send(&[b"SET", b"k y", b"v\x00\x01\"\\\n\r\t\x07\x08\x7f\xff z"]).await;
        client.read().await;
        shown("[5 ME] \"SET\" \"k y\" \"v\\x00\\x01\\\"\\\\\\n\\r\\t\\a\\b\\x7f\\xff z\"\r\n");
        client.run("AUTH secret").await;
        shown("[5 ME] \"AUTH\" \"(redacted)\"\r\n");
        client.run("HELLO 2 AUTH user secret").await;
        shown("[5 ME] \"HELLO\" \"2\" \"AUTH\" \"(redacted)\" \"(redacted)\"\r\n");
        // Not shown: the administrator's commands, and what did not run.
        client.run("CONFIG GET maxclients").await;
        client.run("SLOWLOG LEN").await;
        client.run("LATENCY LATEST").await;
        client.run("DEBUG SLEEP 0").await;
        client.run("NOSUCHCOMMAND").await;
        client.run("GET").await;
        // A transaction is shown as it runs, and EXEC after it.
        client.run("MULTI").await;
        shown("[5 ME] \"MULTI\"\r\n");
        client.run("SET a 1").await;
        client.run("SELECT 6").await;
        client.run("GET a").await;
        client.run("EXEC").await;
        shown("[5 ME] \"SET\" \"a\" \"1\"\r\n");
        shown("[6 ME] \"SELECT\" \"6\"\r\n");
        shown("[6 ME] \"GET\" \"a\"\r\n");
        shown("[6 ME] \"EXEC\"\r\n");
        // A script is shown before what it calls, which is lua's.
        client.send(&[b"EVAL", b"redis.call('SET','a','b') return redis.call('get','a')", b"0"]).await;
        client.read().await;
        shown("[6 ME] \"EVAL\" \"redis.call('SET','a','b') return redis.call('get','a')\" \"0\"\r\n");
        shown("[6 lua] \"SET\" \"a\" \"b\"\r\n");
        shown("[6 lua] \"get\" \"a\"\r\n");
        client.run("QUIT").await;
        shown("[6 ME] \"QUIT\"\r\n");

        for line in &expect {
            assert_eq!(untimed(&monitor.read().await), line, "resp3: {resp3}");
        }
        assert!(monitor.silent(Duration::from_millis(100)).await);
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_monitor_sees_its_own_commands_and_may_not_touch_keys() {
    let server = Server::start(DebugCommand::No).await;
    let mut monitor = server.connect().await;
    assert_eq!(monitor.run("MONITOR x").await, "-ERR wrong number of arguments for 'monitor' command\r\n");
    assert_eq!(monitor.run("MONITOR").await, "+OK\r\n");
    let me = monitor.addr.clone();
    // The reply, then the line.
    assert_eq!(monitor.run("PING").await, "+PONG\r\n");
    assert_eq!(untimed(&monitor.read().await), format!("[0 {me}] \"PING\"\r\n"));
    // A second MONITOR is not answered, and not shown.
    monitor.send(&[b"MONITOR"]).await;
    assert!(monitor.silent(Duration::from_millis(100)).await);

    let replica = "-ERR Replica can't interact with the keyspace\r\n";
    for refused in ["GET k", "SET k v", "DEL k", "DBSIZE", "KEYS *", "EVAL return 0", "PUBLISH c m", "FLUSHALL"] {
        assert_eq!(monitor.run(refused).await, replica, "{refused}");
    }
    assert_eq!(monitor.run("GET").await, "-ERR wrong number of arguments for 'get' command\r\n");
    assert!(monitor.silent(Duration::from_millis(100)).await);
    // Such a command spoils a transaction.
    assert_eq!(monitor.run("MULTI").await, "+OK\r\n");
    assert_eq!(untimed(&monitor.read().await), format!("[0 {me}] \"MULTI\"\r\n"));
    assert_eq!(monitor.run("GET k").await, replica);
    assert_eq!(
        monitor.run("EXEC").await,
        "-EXECABORT Transaction discarded because of previous errors.\r\n"
    );
    assert_eq!(untimed(&monitor.read().await), format!("[0 {me}] \"EXEC\"\r\n"));

    // It is listed as one.
    let mut other = server.connect().await;
    let list = other.run("CLIENT LIST").await;
    assert_eq!(list.matches(" flags=O ").count(), 1, "{list}");
    assert_eq!(list.matches(" flags=N ").count(), 1, "{list}");
    // (CLIENT LIST is one of the commands a monitor is not shown.)

    // RESET ends it: nothing more is shown, and keys may be read again.
    assert_eq!(monitor.run("RESET").await, "+RESET\r\n");
    assert_eq!(other.run("SET k v").await, "+OK\r\n");
    assert_eq!(monitor.run("GET k").await, "$1\r\nv\r\n");
    assert!(monitor.silent(Duration::from_millis(100)).await);
    assert!(!other.run("CLIENT LIST").await.contains(" flags=O "));

    // It may start again, and QUIT ends it with the connection.
    assert_eq!(monitor.run("MONITOR").await, "+OK\r\n");
    assert_eq!(monitor.run("QUIT").await, "+OK\r\n");
    assert_eq!(monitor.try_read().await, None);
    assert_eq!(other.run("SET k w").await, "+OK\r\n");
    let list = other.run("CLIENT LIST").await;
    assert!(!list.contains(" flags=O ") && list.matches(" addr=").count() == 1, "{list}");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_monitor_that_was_told_to_be_silent_is_sent_nothing() {
    let server = Server::start(DebugCommand::No).await;
    let mut monitor = server.connect().await;
    assert_eq!(monitor.run("MONITOR").await, "+OK\r\n");
    monitor.send(&[b"CLIENT", b"REPLY", b"OFF"]).await;
    // Wait until the server has actually processed `CLIENT REPLY OFF` before
    // `other` sends commands, avoiding a 2-vCPU CI scheduling race.
    let deadline = Instant::now() + Duration::from_secs(2);
    while server.engine.stats().traffic().commands < 2 {
        assert!(Instant::now() < deadline, "timed out waiting for CLIENT REPLY OFF");
        tokio::time::sleep(Duration::from_millis(1)).await;
    }
    let mut other = server.connect().await;
    other.run("SET k 1").await;
    other.run("SET k 2").await;
    assert!(monitor.silent(Duration::from_millis(200)).await);
    assert_eq!(monitor.run("CLIENT REPLY ON").await, "+OK\r\n");
    assert_eq!(untimed(&monitor.read().await), format!("[0 {}] \"CLIENT\" \"REPLY\" \"ON\"\r\n", monitor.addr));
    other.run("SET k 3").await;
    assert_eq!(untimed(&monitor.read().await), format!("[0 {}] \"SET\" \"k\" \"3\"\r\n", other.addr));
}

// ------------------------------------------------------------------ LATENCY

/// `LATENCY HISTOGRAM name` over RESP2, as (calls, [(label, count)]).
async fn histogram(client: &mut Client, name: &str) -> Option<(i64, Vec<(i64, i64)>)> {
    let reply = client.run(&format!("LATENCY HISTOGRAM {name}")).await;
    if reply == "*0\r\n" {
        return None;
    }
    let lines: Vec<&str> = reply.split("\r\n").collect();
    let lower = name.to_ascii_lowercase();
    assert_eq!(&lines[..6], ["*2", &format!("${}", lower.len()), &lower, "*4", "$5", "calls"], "{reply:?}");
    let calls: i64 = lines[6][1..].parse().unwrap();
    assert_eq!(&lines[7..9], ["$14", "histogram_usec"], "{reply:?}");
    let count: usize = lines[9][1..].parse().unwrap();
    let numbers: Vec<i64> = lines[10..10 + count].iter().map(|line| line[1..].parse().unwrap()).collect();
    assert_eq!(lines.len(), 11 + count, "{reply:?}");
    Some((calls, numbers.chunks(2).map(|pair| (pair[0], pair[1])).collect()))
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn histograms_count_every_command_that_ran_by_how_long_it_took() {
    /// The labels the reference gives its buckets.
    const LABELS: [i64; 21] = [
        1, 2, 4, 8, 16, 33, 66, 132, 264, 528, 1056, 2113, 4227, 8454, 16908, 33816, 67633, 135266, 270532,
        541065, 1073741,
    ];
    let server = Server::start(DebugCommand::Yes).await;
    let mut client = server.connect().await;
    assert_eq!(histogram(&mut client, "set").await, None);
    for _ in 0..5 {
        client.run("SET k v").await;
    }
    // Refused before it ran: not counted.
    client.run("SET k").await;
    let (calls, buckets) = histogram(&mut client, "SET").await.unwrap();
    assert_eq!(calls, 5);
    // Only the buckets that add calls, each with the calls up to it.
    assert!(buckets.iter().all(|(label, _)| LABELS.contains(label)), "{buckets:?}");
    assert!(buckets.windows(2).all(|pair| pair[0].0 < pair[1].0 && pair[0].1 < pair[1].1), "{buckets:?}");
    assert_eq!(buckets.last().unwrap().1, 5);
    assert_eq!(histogram(&mut client, "get").await, None);

    // A command that took 30 milliseconds is in a bucket that reaches that
    // far, and no further than one that took a second.
    client.run("DEBUG SLEEP 0.03").await;
    let (calls, buckets) = histogram(&mut client, "debug").await.unwrap();
    assert_eq!((calls, buckets.len()), (1, 1));
    assert!((33_816..1_073_741).contains(&buckets[0].0), "{buckets:?}");
    client.run("DEBUG SLEEP 1.1").await;
    let (calls, buckets) = histogram(&mut client, "debug").await.unwrap();
    assert_eq!(calls, 2);
    assert_eq!(buckets.last(), Some(&(1_073_741, 2)));

    // What a script calls and what a transaction runs is counted, each as
    // the command it is.
    client.send(&[b"EVAL", b"redis.call('incr','n') redis.call('incr','n') return 1", b"0"]).await;
    client.read().await;
    client.run("MULTI").await;
    client.run("INCR n").await;
    client.run("EXEC").await;
    assert_eq!(histogram(&mut client, "incr").await.unwrap().0, 3);
    assert_eq!(histogram(&mut client, "eval").await.unwrap().0, 1);
    assert_eq!(histogram(&mut client, "multi").await.unwrap().0, 1);
    assert_eq!(histogram(&mut client, "exec").await.unwrap().0, 1);

    // A command with subcommands stands for those that were called; they
    // are named as COMMAND names them.
    client.run("CLIENT GETNAME").await;
    client.run("CLIENT GETNAME").await;
    assert_eq!(histogram(&mut client, "client|getname").await.unwrap().0, 2);
    let all = client.run("LATENCY HISTOGRAM client").await;
    assert!(all.starts_with("*2\r\n$14\r\nclient|getname\r\n*4\r\n$5\r\ncalls\r\n:2\r\n"), "{all:?}");
    // Every command at once, and as a map in RESP3.
    let all = client.run("LATENCY HISTOGRAM").await;
    for name in ["$3\r\nset\r\n", "$4\r\nincr\r\n", "$5\r\ndebug\r\n", "$17\r\nlatency|histogram\r\n"] {
        assert!(all.contains(name), "{name:?} in {all:?}");
    }
    client.run("HELLO 3").await;
    let reply = client.run("LATENCY HISTOGRAM multi").await;
    assert!(
        reply.starts_with("%1\r\n$5\r\nmulti\r\n%2\r\n$5\r\ncalls\r\n:1\r\n$14\r\nhistogram_usec\r\n%1\r\n:"),
        "{reply:?}"
    );
}

// -------------------------------------------------------------------- DEBUG

const NOT_ALLOWED: &str = "-ERR DEBUG command not allowed. If the enable-debug-command option is set to \
    \"local\", you can run it from a local connection, otherwise you need to set this option in the \
    configuration file, and then restart the server.\r\n";

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn debug_is_refused_unless_the_server_was_told_to_allow_it() {
    let server = Server::start(DebugCommand::No).await;
    let mut client = server.connect().await;
    assert_eq!(client.run("DEBUG").await, "-ERR wrong number of arguments for 'debug' command\r\n");
    for refused in ["DEBUG SLEEP 0", "DEBUG OBJECT k", "DEBUG HELP", "DEBUG NOSUCH", "debug segfault"] {
        assert_eq!(client.run(refused).await, NOT_ALLOWED, "{refused}");
    }
    // Refused before a transaction queues it.
    assert_eq!(client.run("MULTI").await, "+OK\r\n");
    assert_eq!(client.run("DEBUG SLEEP 0").await, NOT_ALLOWED);
    assert_eq!(client.run("EXEC").await, "-EXECABORT Transaction discarded because of previous errors.\r\n");
    // And not counted as a command that ran.
    assert_eq!(client.run("LATENCY HISTOGRAM debug").await, "*0\r\n");

    // These tests connect from this machine.
    let server = Server::start(DebugCommand::Local).await;
    let mut client = server.connect().await;
    assert_eq!(client.run("DEBUG SLEEP 0").await, "+OK\r\n");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn debug_answers_as_the_reference_does_or_says_that_it_does_not() {
    let server = Server::start(DebugCommand::Yes).await;
    let mut client = server.connect().await;
    let unknown = |subcommand: &str| {
        format!("-ERR unknown subcommand or wrong number of arguments for '{subcommand}'. Try DEBUG HELP.\r\n")
    };
    // What this server has nothing true to say about is no subcommand of it.
    for (line, named) in [
        ("DEBUG NOSUCH", "NOSUCH"),
        ("DEBUG nosuch a b", "nosuch"),
        ("DEBUG JMAP", "JMAP"),
        ("DEBUG STRINGMATCH-LEN a* abc", "STRINGMATCH-LEN"),
        ("DEBUG LISTPACK k", "LISTPACK"),
        ("DEBUG QUICKLIST-PACKED-THRESHOLD 100", "QUICKLIST-PACKED-THRESHOLD"),
        ("DEBUG CHANGE-REPL-ID", "CHANGE-REPL-ID"),
        ("DEBUG RELOAD", "RELOAD"),
        ("DEBUG DIGEST", "DIGEST"),
        ("DEBUG HELP x", "HELP"),
        ("DEBUG SLEEP", "SLEEP"),
        ("DEBUG SLEEP 0 0", "SLEEP"),
        ("DEBUG OBJECT", "OBJECT"),
        ("DEBUG OBJECT k x", "OBJECT"),
        ("DEBUG SET-ACTIVE-EXPIRE", "SET-ACTIVE-EXPIRE"),
        ("DEBUG ERROR", "ERROR"),
        ("DEBUG LOG", "LOG"),
        ("DEBUG PROTOCOL", "PROTOCOL"),
        ("DEBUG POPULATE", "POPULATE"),
        ("DEBUG POPULATE 1 a 2 b", "POPULATE"),
    ] {
        assert_eq!(client.run(line).await, unknown(named), "{line}");
    }
    // What would end the server is refused, and the server goes on.
    for crasher in ["SEGFAULT", "PANIC", "OOM", "ASSERT", "RESTART 0", "CRASH-AND-RECOVER", "segfault"] {
        let reply = client.run(&format!("DEBUG {crasher}")).await;
        assert!(reply.starts_with("-ERR DEBUG ") && reply.contains("does not crash on request"), "{reply:?}");
    }
    assert_eq!(client.run("PING").await, "+PONG\r\n");
    assert!(client.run("DEBUG HELP").await.starts_with("*25\r\n+DEBUG <subcommand> "));

    // SLEEP and SET-ACTIVE-EXPIRE read their number as C does.
    for line in ["DEBUG SLEEP 0", "DEBUG SLEEP abc", "DEBUG SLEEP -1", "debug sleep 0.001"] {
        assert_eq!(client.run(line).await, "+OK\r\n", "{line}");
    }
    for line in ["DEBUG SET-ACTIVE-EXPIRE 0", "DEBUG SET-ACTIVE-EXPIRE abc", "DEBUG SET-ACTIVE-EXPIRE 1"] {
        assert_eq!(client.run(line).await, "+OK\r\n", "{line}");
    }
    client.send(&[b"DEBUG", b"ERROR", b"MYERR some text"]).await;
    assert_eq!(client.read().await, "-MYERR some text\r\n");
    assert_eq!(client.run("DEBUG LOG hello").await, "+OK\r\n");

    // It may be queued, and may not be called by a script.
    assert_eq!(client.run("MULTI").await, "+OK\r\n");
    assert_eq!(client.run("DEBUG SLEEP 0").await, "+QUEUED\r\n");
    assert_eq!(client.run("DEBUG PROTOCOL integer").await, "+QUEUED\r\n");
    assert_eq!(client.run("DEBUG POPULATE 1").await, "+QUEUED\r\n");
    let reply = client.run("EXEC").await;
    assert_eq!(reply, "*3\r\n+OK\r\n:12345\r\n-ERR DEBUG POPULATE is not allowed in a transaction\r\n");
    client.send(&[b"EVAL", b"return redis.call('debug','sleep','0')", b"0"]).await;
    assert!(client.read().await.starts_with("-ERR This Redis command is not allowed from script"));
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn debug_protocol_sends_the_reference_s_sample_of_each_type() {
    let server = Server::start(DebugCommand::Yes).await;
    let mut client = server.connect().await;
    let wrong = "-ERR Wrong protocol type name. Please use one of the following: \
        string|integer|double|bignum|null|array|set|map|attrib|push|verbatim|true|false\r\n";
    for (kind, resp2, resp3) in [
        ("string", "$11\r\nHello World\r\n", "$11\r\nHello World\r\n"),
        ("integer", ":12345\r\n", ":12345\r\n"),
        ("double", "$5\r\n3.141\r\n", ",3.141\r\n"),
        (
            "bignum",
            "$37\r\n1234567999999999999999999999999999999\r\n",
            "(1234567999999999999999999999999999999\r\n",
        ),
        ("null", "$-1\r\n", "_\r\n"),
        ("array", "*3\r\n:0\r\n:1\r\n:2\r\n", "*3\r\n:0\r\n:1\r\n:2\r\n"),
        ("set", "*3\r\n:0\r\n:1\r\n:2\r\n", "~3\r\n:0\r\n:1\r\n:2\r\n"),
        ("map", "*6\r\n:0\r\n:0\r\n:1\r\n:1\r\n:2\r\n:0\r\n", "%3\r\n:0\r\n#f\r\n:1\r\n#t\r\n:2\r\n#f\r\n"),
        (
            "attrib",
            "$39\r\nSome real reply following the attribute\r\n",
            "|1\r\n$14\r\nkey-popularity\r\n*2\r\n$7\r\nkey:123\r\n:90\r\n$39\r\nSome real reply following the attribute\r\n",
        ),
        ("verbatim", "$25\r\nThis is a verbatim\nstring\r\n", "=29\r\ntxt:This is a verbatim\nstring\r\n"),
        ("true", ":1\r\n", "#t\r\n"),
        ("false", ":0\r\n", "#f\r\n"),
        ("TRUE", ":1\r\n", "#t\r\n"),
        ("nosuch", wrong, wrong),
    ] {
        client.run("HELLO 2").await;
        assert_eq!(client.run(&format!("DEBUG PROTOCOL {kind}")).await, resp2, "{kind} in RESP2");
        client.run("HELLO 3").await;
        assert_eq!(client.run(&format!("DEBUG PROTOCOL {kind}")).await, resp3, "{kind} in RESP3");
    }
    // A push has no place in RESP2; in RESP3 it follows the reply.
    client.run("HELLO 2").await;
    assert_eq!(client.run("DEBUG PROTOCOL push").await, "-ERR RESP2 is not supported by this command\r\n");
    client.run("HELLO 3").await;
    assert_eq!(client.run("DEBUG PROTOCOL push").await, "$40\r\nSome real reply following the push reply\r\n");
    assert_eq!(client.read().await, ">2\r\n$16\r\nserver-cpu-usage\r\n:42\r\n");
    assert_eq!(client.run("PING").await, "+PONG\r\n");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn debug_object_describes_the_value_of_a_key() {
    let server = Server::start(DebugCommand::Yes).await;
    let mut client = server.connect().await;
    assert_eq!(client.run("DEBUG OBJECT nokey").await, "-ERR no such key\r\n");
    let big = "x".repeat(80);
    for (make, key, encoding, serialized) in [
        // The lengths are those the reference reports for these values.
        ("SET k v".to_string(), "k", "embstr", 2),
        ("SET n 12345".to_string(), "n", "int", 3),
        (format!("SET big {big}"), "big", "raw", 13),
        ("RPUSH l a b c".to_string(), "l", "listpack", 19),
        ("HSET h f v".to_string(), "h", "listpack", 14),
        ("SADD s 1 2 3".to_string(), "s", "intset", 15),
        ("SADD s2 a b".to_string(), "s2", "listpack", 14),
        ("ZADD z 1 a".to_string(), "z", "listpack", 13),
        ("XADD x 1-1 f v".to_string(), "x", "stream", 64),
    ] {
        client.run(&make).await;
        let reply = client.run(&format!("DEBUG OBJECT {key}")).await;
        let words: Vec<&str> = reply.trim_end().split(' ').collect();
        assert_eq!(words.len(), 7, "{reply:?}");
        assert_eq!(words[0], "+Value");
        let address = words[1].strip_prefix("at:0x").expect(&reply);
        assert!(!address.is_empty() && address.bytes().all(|digit| digit.is_ascii_hexdigit()), "{reply:?}");
        assert_eq!(words[2], "refcount:1");
        assert_eq!(words[3], format!("encoding:{encoding}"), "{key}");
        assert_eq!(words[4], format!("serializedlength:{serialized}"), "{key}");
        let lru: u64 = words[5].strip_prefix("lru:").expect(&reply).parse().unwrap();
        assert!(lru < 1 << 24, "{reply:?}");
        assert_eq!(words[6], "lru_seconds_idle:0");
    }
    // In the database of the connection.
    client.run("SELECT 1").await;
    assert_eq!(client.run("debug object k").await, "-ERR no such key\r\n");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn debug_populate_makes_the_keys_that_are_not_there() {
    let server = Server::start(DebugCommand::Yes).await;
    let mut client = server.connect().await;
    assert_eq!(client.run("SET key:1 mine").await, "+OK\r\n");
    assert_eq!(client.run("DEBUG POPULATE 3").await, "+OK\r\n");
    assert_eq!(client.run("DBSIZE").await, ":3\r\n");
    assert_eq!(client.run("MGET key:0 key:1 key:2 key:3").await, "*4\r\n$7\r\nvalue:0\r\n$4\r\nmine\r\n$7\r\nvalue:2\r\n$-1\r\n");
    assert_eq!(client.run("DEBUG POPULATE 2 pre 5").await, "+OK\r\n");
    assert_eq!(client.run("MGET pre:0 pre:1").await, "*2\r\n$5\r\nvalue\r\n$5\r\nvalue\r\n");
    assert_eq!(client.run("DEBUG POPULATE 1 wide 10").await, "+OK\r\n");
    assert_eq!(client.run("GET wide:0").await, "$10\r\nvalue:0\0\0\0\r\n");
    assert_eq!(client.run("DEBUG POPULATE 0").await, "+OK\r\n");
    for line in ["DEBUG POPULATE abc", "DEBUG POPULATE -1", "DEBUG POPULATE 1 p -1"] {
        assert_eq!(client.run(line).await, "-ERR value is out of range, must be positive\r\n", "{line}");
    }
    assert_eq!(client.run("DBSIZE").await, ":6\r\n");
    // In the database of the connection.
    client.run("SELECT 2").await;
    assert_eq!(client.run("DEBUG POPULATE 2").await, "+OK\r\n");
    assert_eq!(client.run("DBSIZE").await, ":2\r\n");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn debug_sleep_makes_whoever_wants_a_key_wait() {
    let server = Server::start(DebugCommand::Yes).await;
    let mut sleeper = server.connect().await;
    let mut other = server.connect().await;
    assert_eq!(other.run("SET k v").await, "+OK\r\n");
    let started = Instant::now();
    sleeper.send(&[b"DEBUG", b"SLEEP", b"0.4"]).await;
    tokio::time::sleep(Duration::from_millis(100)).await;
    assert_eq!(other.run("GET k").await, "$1\r\nv\r\n");
    let waited = started.elapsed();
    assert!(waited >= Duration::from_millis(350), "GET was answered after {waited:?}");
    assert_eq!(sleeper.read().await, "+OK\r\n");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn debug_set_active_expire_stops_and_starts_the_sweep() {
    let server = Server::start(DebugCommand::Yes).await;
    let mut client = server.connect().await;
    assert_eq!(client.run("DEBUG SET-ACTIVE-EXPIRE 0").await, "+OK\r\n");
    assert_eq!(client.run("SET k v PX 20").await, "+OK\r\n");
    tokio::time::sleep(Duration::from_millis(600)).await;
    // Gone for whoever reads it, and still held: nothing has swept it.
    assert_eq!(client.run("DBSIZE").await, ":1\r\n");
    assert_eq!(client.run("DEBUG SET-ACTIVE-EXPIRE 1").await, "+OK\r\n");
    let swept = async {
        while client.run("DBSIZE").await != ":0\r\n" {
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    };
    tokio::time::timeout(Duration::from_secs(5), swept).await.expect("the key to be swept");
}
