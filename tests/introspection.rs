//! INFO, CONFIG SET and HOTKEYS over real connections: what they report must
//! be true of the server the connections are talking to.
//!
//! The replies whose text is the same on any machine are compared with Redis
//! in `tests/compat/introspection.txt`. What is here cannot be compared: the
//! numbers depend on who is connected and on what was sent.

use cachyon::engine::Engine;
use cachyon::server;
use cachyon::store::Store;
use std::io::{BufRead, BufReader, Read, Write};
use std::net::{SocketAddr, TcpStream};
use std::sync::Arc;
use std::time::{Duration, Instant};

/// A server of its own, on its own runtime, for one test.
fn start_server() -> SocketAddr {
    let (sender, receiver) = std::sync::mpsc::channel();
    std::thread::spawn(move || {
        let runtime = tokio::runtime::Builder::new_multi_thread().worker_threads(2).enable_all().build().unwrap();
        runtime.block_on(async move {
            let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
            sender.send(listener.local_addr().unwrap()).unwrap();
            let engine = Arc::new(Engine::new(Store::new(4)));
            server::serve(listener, engine).await.unwrap();
        });
    });
    receiver.recv().unwrap()
}

#[derive(Clone, Debug, PartialEq)]
enum Value {
    Simple(String),
    Error(String),
    Integer(i64),
    Bulk(Vec<u8>),
    Null,
    Array(Vec<Value>),
}

impl Value {
    fn text(&self) -> String {
        match self {
            Value::Bulk(bytes) => String::from_utf8(bytes.clone()).unwrap(),
            Value::Simple(text) | Value::Error(text) => text.clone(),
            other => panic!("not text: {other:?}"),
        }
    }

    fn items(&self) -> &[Value] {
        match self {
            Value::Array(items) => items,
            other => panic!("not an array: {other:?}"),
        }
    }
}

/// A RESP2 connection that counts the bytes it sends and receives.
struct Client {
    reader: BufReader<TcpStream>,
    sent: u64,
    received: u64,
}

impl Client {
    fn connect(address: SocketAddr) -> Client {
        let socket = TcpStream::connect(address).unwrap();
        socket.set_read_timeout(Some(Duration::from_secs(10))).unwrap();
        socket.set_nodelay(true).unwrap();
        Client { reader: BufReader::new(socket), sent: 0, received: 0 }
    }

    fn send(&mut self, line: &str) {
        let words: Vec<&str> = line.split(' ').collect();
        self.send_words(&words);
    }

    fn send_words(&mut self, words: &[&str]) {
        let mut request = format!("*{}\r\n", words.len()).into_bytes();
        for word in words {
            request.extend(format!("${}\r\n{word}\r\n", word.len()).into_bytes());
        }
        self.sent += request.len() as u64;
        self.reader.get_mut().write_all(&request).unwrap();
    }

    fn line(&mut self) -> String {
        let mut line = String::new();
        self.reader.read_line(&mut line).unwrap();
        self.received += line.len() as u64;
        assert!(line.ends_with("\r\n"), "the server closed the connection: {line:?}");
        line.truncate(line.len() - 2);
        line
    }

    fn read(&mut self) -> Value {
        let line = self.line();
        let (kind, rest) = line.split_at(1);
        match kind {
            "+" => Value::Simple(rest.to_string()),
            "-" => Value::Error(rest.to_string()),
            ":" => Value::Integer(rest.parse().unwrap()),
            "$" if rest == "-1" => Value::Null,
            "$" => {
                let mut bytes = vec![0; rest.parse::<usize>().unwrap() + 2];
                self.reader.read_exact(&mut bytes).unwrap();
                self.received += bytes.len() as u64;
                bytes.truncate(bytes.len() - 2);
                Value::Bulk(bytes)
            }
            "*" if rest == "-1" => Value::Null,
            "*" => Value::Array((0..rest.parse::<usize>().unwrap()).map(|_| self.read()).collect()),
            other => panic!("unexpected reply type {other:?} in {line:?}"),
        }
    }

    fn run(&mut self, line: &str) -> Value {
        self.send(line);
        self.read()
    }

    fn ok(&mut self, line: &str) {
        assert_eq!(self.run(line), Value::Simple("OK".into()), "{line}");
    }

    /// The number `INFO` gives for `field`.
    fn info(&mut self, field: &str) -> u64 {
        let text = self.run("INFO").text();
        number(&text, field)
    }
}

/// The number on the line `field:<number>` of an `INFO` reply.
fn number(info: &str, field: &str) -> u64 {
    let line = info
        .split("\r\n")
        .find_map(|line| line.strip_prefix(field).and_then(|rest| rest.strip_prefix(':')))
        .unwrap_or_else(|| panic!("INFO has no {field}: {info}"));
    line.parse().unwrap_or_else(|_| panic!("{field} is not a number: {line}"))
}

/// Wait for `check` to hold: for what the server learns of a little after
/// the client does, such as a connection that has closed.
fn eventually(what: &str, mut check: impl FnMut() -> bool) {
    let deadline = Instant::now() + Duration::from_secs(10);
    while !check() {
        assert!(Instant::now() < deadline, "never happened: {what}");
        std::thread::sleep(Duration::from_millis(5));
    }
}

#[test]
fn clients_and_connections_are_counted() {
    let address = start_server();
    let mut first = Client::connect(address);
    assert_eq!(first.info("connected_clients"), 1);
    assert_eq!(first.info("total_connections_received"), 1);
    let mut others: Vec<Client> = (0..3).map(|_| Client::connect(address)).collect();
    for other in &mut others {
        assert_eq!(other.run("PING"), Value::Simple("PONG".into()));
    }
    assert_eq!(first.info("connected_clients"), 4);
    assert_eq!(first.info("total_connections_received"), 4);
    assert_eq!(first.info("blocked_clients"), 0);
    // One that waits for a list is blocked, until it is served.
    others[0].send("BLPOP waited 0");
    eventually("the client blocks", || first.info("blocked_clients") == 1);
    assert_eq!(first.run("RPUSH waited x"), Value::Integer(1));
    assert_eq!(others[0].read().items().len(), 2);
    assert_eq!(first.info("blocked_clients"), 0);
    // Those that leave are no longer connected, and stay received.
    drop(others);
    eventually("the clients are gone", || first.info("connected_clients") == 1);
    assert_eq!(first.info("total_connections_received"), 4);
    assert_eq!(first.info("rejected_connections"), 0);
}

#[test]
fn commands_and_bytes_are_counted() {
    let address = start_server();
    let mut client = Client::connect(address);
    assert_eq!(client.info("total_commands_processed"), 0);
    client.ok("SET k v");
    assert_eq!(client.run("GET k"), Value::Bulk(b"v".to_vec()));
    assert_eq!(client.run("GET missing"), Value::Null);
    // (The INFO before this one is a command that had been processed.)
    assert_eq!(client.info("total_commands_processed"), 4);
    // What the server never ran is not counted: no such command, the wrong
    // number of arguments, no such subcommand.
    for refused in ["NOSUCHCOMMAND", "GET", "CONFIG NOPE", "OBJECT NOPE k"] {
        assert!(matches!(client.run(refused), Value::Error(_)), "{refused}");
    }
    assert_eq!(client.info("total_commands_processed"), 5);
    // A command that ran and failed is.
    client.ok("SET text abc");
    assert!(matches!(client.run("INCR text"), Value::Error(_)));
    assert_eq!(client.info("total_commands_processed"), 8);
    // The commands of a transaction are counted when EXEC runs them, with
    // MULTI and EXEC themselves.
    client.ok("MULTI");
    for _ in 0..3 {
        assert_eq!(client.run("INCR n"), Value::Simple("QUEUED".into()));
    }
    assert_eq!(client.run("EXEC").items().len(), 3);
    assert_eq!(client.info("total_commands_processed"), 9 + 5);
    // So are those a script runs, with the EVAL.
    client.send("EVAL redis.call('INCR',KEYS[1]);redis.call('INCR',KEYS[1]) 1 n");
    assert_eq!(client.read(), Value::Null);
    assert_eq!(client.info("total_commands_processed"), 15 + 3);
    // Another connection's commands are in the same total, and stay in it
    // when the connection is gone.
    let mut other = Client::connect(address);
    other.ok("SET other 1");
    assert_eq!(client.info("total_commands_processed"), 19 + 1);
    drop(other);
    eventually("the other client is gone", || client.info("connected_clients") == 1);
    let processed = client.info("total_commands_processed");
    assert_eq!(client.info("total_commands_processed"), processed + 1);

    // Every byte either way is counted. INFO has been sent when it reads
    // the totals, and its own reply has not.
    let (sent, received) = (client.sent, client.received);
    let text = client.run("INFO").text();
    let request = client.sent - sent;
    let other_sent = "*3\r\n$3\r\nSET\r\n$5\r\nother\r\n$1\r\n1\r\n".len() as u64;
    assert_eq!(number(&text, "total_net_input_bytes"), sent + request + other_sent);
    assert_eq!(number(&text, "total_net_output_bytes"), received + "+OK\r\n".len() as u64);

    // CONFIG RESETSTAT starts them all again; it is itself a command.
    client.ok("CONFIG RESETSTAT");
    let text = client.run("INFO").text();
    assert_eq!(number(&text, "total_commands_processed"), 1);
    assert_eq!(number(&text, "total_connections_received"), 0);
    assert_eq!(number(&text, "total_error_replies"), 0);
    assert_eq!(number(&text, "keyspace_hits"), 0);
    assert_eq!(number(&text, "keyspace_misses"), 0);
    assert_eq!(number(&text, "connected_clients"), 1);
    assert_eq!(number(&text, "total_net_output_bytes"), "+OK\r\n".len() as u64);
}

#[test]
fn lookups_expiries_and_errors_are_counted() {
    let address = start_server();
    let mut client = Client::connect(address);
    client.ok("SET k v");
    client.ok("SET brief v PX 1");
    for _ in 0..5 {
        client.run("GET k");
    }
    for _ in 0..3 {
        client.run("GET missing");
    }
    std::thread::sleep(Duration::from_millis(20));
    // Read before or after the sweeper has taken it, an expired key is one
    // expired key and one miss.
    assert_eq!(client.run("GET brief"), Value::Null);
    let text = client.run("INFO stats").text();
    assert_eq!(number(&text, "keyspace_hits"), 5);
    assert_eq!(number(&text, "keyspace_misses"), 4);
    assert_eq!(number(&text, "expired_keys"), 1);
    assert_eq!(number(&text, "total_error_replies"), 0);
    // Writes look keys up too, and are neither hits nor misses.
    client.ok("SET k w");
    client.run("INCR n");
    client.run("DEL missing");
    assert_eq!(client.info("keyspace_hits"), 5);
    assert_eq!(client.info("keyspace_misses"), 4);

    client.run("LPUSH k x");
    client.run("LPUSH k x");
    client.run("NOSUCHCOMMAND");
    let text = client.run("INFO").text();
    assert_eq!(number(&text, "total_error_replies"), 3);
    assert!(text.contains("\r\nerrorstat_ERR:count=1\r\n"), "{text}");
    assert!(text.contains("\r\nerrorstat_WRONGTYPE:count=2\r\n"), "{text}");

    // The same from inside a transaction and from a script.
    client.ok("MULTI");
    client.run("INFO stats");
    let replies = client.run("EXEC");
    assert_eq!(number(&replies.items()[0].text(), "keyspace_hits"), 5);
    client.send("EVAL return(redis.call('INFO','stats')) 0");
    assert_eq!(number(&client.read().text(), "keyspace_misses"), 4);
}

#[test]
fn keyspace_reports_the_average_time_to_live() {
    let address = start_server();
    let mut client = Client::connect(address);
    client.ok("SET a 1 EX 100");
    client.ok("SET b 1 EX 300");
    client.ok("SET c 1");
    let text = client.run("INFO keyspace").text();
    let line = text.split("\r\n").nth(1).unwrap();
    let Some(rest) = line.strip_prefix("db0:keys=3,expires=2,avg_ttl=") else {
        panic!("{text}");
    };
    let average: u64 = rest.split(',').next().unwrap().parse().unwrap();
    // 200 seconds, less the little that has passed.
    assert!((190_000..=200_000).contains(&average), "{text}");
}

#[test]
fn maxclients_is_enforced_as_it_is_set() {
    let address = start_server();
    let mut first = Client::connect(address);
    let mut second = Client::connect(address);
    assert_eq!(second.run("PING"), Value::Simple("PONG".into()));
    assert_eq!(first.info("maxclients"), 10_000);
    first.ok("CONFIG SET maxclients 2");
    assert_eq!(first.info("maxclients"), 2);
    assert_eq!(first.run("CONFIG GET maxclients").items()[1], Value::Bulk(b"2".to_vec()));
    // A third is told why and let go.
    let mut third = Client::connect(address);
    assert_eq!(third.read(), Value::Error("ERR max number of clients reached".into()));
    assert_eq!(first.info("rejected_connections"), 1);
    assert_eq!(first.info("connected_clients"), 2);
    // Those connected stay, when the limit falls below their number.
    first.ok("CONFIG SET maxclients 1");
    assert_eq!(second.run("PING"), Value::Simple("PONG".into()));
    let mut fourth = Client::connect(address);
    assert_eq!(fourth.read(), Value::Error("ERR max number of clients reached".into()));
    assert_eq!(first.info("rejected_connections"), 2);
    // And a place is free again when the limit is raised, or one leaves.
    first.ok("CONFIG SET maxclients 3");
    let mut fifth = Client::connect(address);
    assert_eq!(fifth.run("PING"), Value::Simple("PONG".into()));
    assert_eq!(first.info("connected_clients"), 3);
    assert_eq!(first.info("total_connections_received"), 3);
}

#[test]
fn the_script_time_limit_is_the_one_set() {
    let address = start_server();
    let mut client = Client::connect(address);
    client.ok("CONFIG SET lua-time-limit 50");
    assert_eq!(client.run("CONFIG GET busy-reply-threshold").items()[1], Value::Bulk(b"50".to_vec()));
    let mut looping = Client::connect(address);
    looping.send_words(&["EVAL", "while true do end", "0"]);
    // Well before the five seconds of the default, the server says it is
    // busy, and the script can be stopped.
    let started = Instant::now();
    eventually("the script is found slow", || match client.run("PING") {
        Value::Error(error) => error.starts_with("BUSY"),
        _ => false,
    });
    assert!(started.elapsed() < Duration::from_secs(3), "{:?}", started.elapsed());
    client.ok("SCRIPT KILL");
    assert!(matches!(looping.read(), Value::Error(_)));
    eventually("the server answers again", || client.run("PING") == Value::Simple("PONG".into()));
}

/// The value of `name` in the flat map `HOTKEYS GET` replies with.
fn field(reply: &Value, name: &str) -> Value {
    let fields = reply.items()[0].items();
    let at = fields
        .iter()
        .position(|field| *field == Value::Bulk(name.as_bytes().to_vec()))
        .unwrap_or_else(|| panic!("no {name} in {fields:?}"));
    fields[at + 1].clone()
}

#[test]
fn hot_keys_are_those_the_connections_use() {
    let address = start_server();
    let mut client = Client::connect(address);
    let mut other = Client::connect(address);
    assert_eq!(client.run("HOTKEYS GET"), Value::Null);
    client.ok("SET before 1");
    client.ok("HOTKEYS START METRICS 2 CPU NET COUNT 2");
    assert!(client.run("INFO hotkeys").text().contains("hotkeys-tracking-active:1"));
    // A key that is set three times; one that another connection reads
    // twice; one that is used once; and a command that names no key, which
    // is no key's.
    for _ in 0..3 {
        client.ok("SET hot 1");
    }
    for _ in 0..2 {
        assert_eq!(other.run("GET warm"), Value::Null);
    }
    client.run("GET cold");
    client.run("PING");
    // Two keys share what one command takes.
    assert_eq!(client.run("MGET hot warm").items().len(), 2);
    client.ok("HOTKEYS STOP");
    client.ok("SET hot 1");
    let reply = client.run("HOTKEYS GET");
    assert_eq!(field(&reply, "tracking-active"), Value::Integer(0));
    assert_eq!(field(&reply, "sample-ratio"), Value::Integer(1));
    let set = "*3\r\n$3\r\nSET\r\n$3\r\nhot\r\n$1\r\n1\r\n+OK\r\n".len() as i64;
    let get = "*2\r\n$3\r\nGET\r\n$4\r\nwarm\r\n$-1\r\n".len() as i64;
    let cold = "*2\r\n$3\r\nGET\r\n$4\r\ncold\r\n$-1\r\n".len() as i64;
    let mget = "*3\r\n$4\r\nMGET\r\n$3\r\nhot\r\n$4\r\nwarm\r\n*2\r\n$1\r\n1\r\n$-1\r\n".len() as i64;
    assert_eq!(
        field(&reply, "by-net-bytes"),
        Value::Array(vec![
            Value::Bulk(b"hot".to_vec()),
            Value::Integer(3 * set + mget / 2),
            Value::Bulk(b"warm".to_vec()),
            Value::Integer(2 * get + mget / 2),
        ])
    );
    // (The total is of what the keys were given: a byte two keys could not
    // share is lost, as it is in Redis.)
    assert_eq!(mget % 2, 1);
    assert_eq!(field(&reply, "total-net-bytes"), Value::Integer(3 * set + 2 * get + cold + mget - 1));
    assert_eq!(
        field(&reply, "net-bytes-all-commands-all-slots"),
        Value::Integer(3 * set + 2 * get + cold + mget)
    );
    // The keys that took the most time are among those that were used.
    let by_time = field(&reply, "by-cpu-time-us");
    let by_time = by_time.items();
    assert_eq!(by_time.len(), 4, "{by_time:?}");
    for pair in by_time.chunks(2) {
        assert!(["hot", "warm", "cold"].contains(&pair[0].text().as_str()), "{by_time:?}");
        assert!(matches!(pair[1], Value::Integer(0..)), "{by_time:?}");
    }
    assert!(matches!(field(&reply, "collection-duration-ms"), Value::Integer(0..=10_000)));
    assert!(client.run("INFO hotkeys").text().contains("hotkeys-tracking-active:0"));
    client.ok("HOTKEYS RESET");
    assert_eq!(client.run("HOTKEYS GET"), Value::Null);
    assert_eq!(client.run("INFO hotkeys").text(), "# Hotkeys\r\n");
}

#[test]
fn a_hot_key_session_ends_after_its_duration() {
    let address = start_server();
    let mut client = Client::connect(address);
    client.ok("HOTKEYS START METRICS 1 NET DURATION 1");
    client.ok("SET early 1");
    eventually("the session ends by itself", || {
        field(&client.run("HOTKEYS GET"), "tracking-active") == Value::Integer(0)
    });
    client.ok("SET late 1");
    let reply = client.run("HOTKEYS GET");
    let keys = field(&reply, "by-net-bytes");
    assert_eq!(keys.items().len(), 2, "{keys:?}");
    assert_eq!(keys.items()[0], Value::Bulk(b"early".to_vec()));
    // Stopped, it can be reset and started again.
    client.ok("HOTKEYS RESET");
    client.ok("HOTKEYS START METRICS 1 CPU");
    client.ok("HOTKEYS STOP");
}
