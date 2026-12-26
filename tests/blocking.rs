//! Blocking commands on a real server: what the compat scripts cannot show.
//!
//! `tests/compat/blocking.txt` compares replies with Redis. Here are the
//! things that have no reply to compare: how a blocked connection is listed,
//! that one that goes away leaves its queues, that what a served waiter did
//! is in the journal, and a stress run of producers, blocked consumers,
//! kills and unblocks in which nothing may be lost, duplicated or left
//! waiting, and `PING` must stay fast.

use bytes::{Buf, BytesMut};
use cachyon::engine::Engine;
use cachyon::journal::Journal;
use cachyon::persist::FsyncPolicy;
use cachyon::resp::{parse, ParseError, Resp};
use cachyon::server::{self, Options};
use cachyon::store::{Store, DATABASES};
use rand::rngs::StdRng;
use rand::{RngExt, SeedableRng};
use std::collections::{BTreeMap, HashMap};
use std::fs;
use std::net::SocketAddr;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream};
use tokio::sync::oneshot;
use tokio::task::JoinHandle;

struct TempDir(PathBuf);

impl TempDir {
    fn new(tag: &str) -> TempDir {
        static NEXT: AtomicU64 = AtomicU64::new(0);
        let name = format!(
            "cachyon-blocking-{tag}-{}-{}",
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

/// A server that can be stopped, on an engine that may be journaled.
struct Server {
    addr: SocketAddr,
    engine: Arc<Engine>,
    journal: Option<Arc<Journal>>,
    stop: oneshot::Sender<()>,
    serving: JoinHandle<()>,
    sweeping: JoinHandle<()>,
}

impl Server {
    async fn start(dir: Option<&Path>) -> Server {
        let mut engine = Engine::new(Store::new(4));
        let journal = dir.map(|dir| {
            let (journal, _) = Journal::open(&engine, dir, FsyncPolicy::EverySec, 0).unwrap();
            engine.set_journal(Arc::clone(&journal));
            journal
        });
        let engine = Arc::new(engine);
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let (stop, stopped) = oneshot::channel::<()>();
        let sweeping = tokio::spawn(server::sweep_expired(Arc::clone(&engine)));
        let serving = tokio::spawn({
            let engine = Arc::clone(&engine);
            let options = Options { shutdown_grace: Duration::from_secs(2), ..Options::default() };
            async move {
                let stopped = async {
                    let _ = stopped.await;
                };
                server::serve_until(listener, engine, options, stopped).await.unwrap();
            }
        });
        Server { addr, engine, journal, stop, serving, sweeping }
    }

    /// Stop the server and return its engine, which nothing else holds then.
    async fn stop(self) -> (Engine, Option<Arc<Journal>>) {
        let _ = self.stop.send(());
        self.serving.await.unwrap();
        self.sweeping.abort();
        let _ = self.sweeping.await;
        let mut engine = self.engine;
        let engine = loop {
            match Arc::try_unwrap(engine) {
                Ok(engine) => break engine,
                Err(shared) => {
                    engine = shared;
                    tokio::time::sleep(Duration::from_millis(10)).await;
                }
            }
        };
        (engine, self.journal)
    }
}

struct Client {
    socket: TcpStream,
    buffer: BytesMut,
}

impl Client {
    async fn connect(addr: SocketAddr) -> Client {
        let socket = TcpStream::connect(addr).await.unwrap();
        socket.set_nodelay(true).unwrap();
        Client { socket, buffer: BytesMut::new() }
    }

    async fn send(&mut self, line: &str) -> bool {
        let wire = Resp::bulk_array(line.split_whitespace().map(str::to_owned)).to_bytes();
        self.socket.write_all(&wire).await.is_ok()
    }

    /// Read one reply; `None` if the server closed the connection first.
    async fn read(&mut self) -> Option<Resp> {
        loop {
            match parse(&self.buffer) {
                Ok((reply, used)) => {
                    self.buffer.advance(used);
                    return Some(reply);
                }
                Err(ParseError::Incomplete) => {}
                Err(error) => panic!("server sent invalid RESP: {error}"),
            }
            match self.socket.read_buf(&mut self.buffer).await {
                Ok(0) | Err(_) => return None,
                Ok(_) => {}
            }
        }
    }

    /// `None` if the connection was closed before the reply came.
    async fn try_run(&mut self, line: &str) -> Option<Resp> {
        if !self.send(line).await {
            return None;
        }
        self.read().await
    }

    async fn run(&mut self, line: &str) -> Resp {
        self.try_run(line).await.unwrap_or_else(|| panic!("connection closed during {line}"))
    }

    async fn id(&mut self) -> i64 {
        match self.run("CLIENT ID").await {
            Resp::Integer(id) => id,
            other => panic!("CLIENT ID gave {other:?}"),
        }
    }

    /// Whatever the server sends within `wait`, as text.
    async fn read_raw(&mut self, wait: Duration) -> String {
        let mut bytes = std::mem::take(&mut self.buffer);
        while let Ok(Ok(read)) = tokio::time::timeout(wait, self.socket.read_buf(&mut bytes)).await {
            if read == 0 {
                break;
            }
        }
        String::from_utf8_lossy(&bytes).into_owned()
    }
}

fn bulk(text: &str) -> Resp {
    Resp::bulk(text.to_owned())
}

fn text(reply: &Resp) -> String {
    match reply {
        Resp::Bulk(bytes) | Resp::Simple(bytes) | Resp::Error(bytes) => {
            String::from_utf8_lossy(bytes).into_owned()
        }
        other => panic!("not a string: {other:?}"),
    }
}

fn strings(reply: &Resp) -> Vec<String> {
    match reply {
        Resp::Array(items) => items.iter().map(text).collect(),
        other => panic!("not an array: {other:?}"),
    }
}

/// The `CLIENT LIST` line of connection `id`, as `asker` is told it.
async fn client_line(asker: &mut Client, id: i64) -> String {
    text(&asker.run(&format!("CLIENT LIST ID {id}")).await)
}

fn field<'a>(line: &'a str, name: &str) -> &'a str {
    line.split_whitespace()
        .find_map(|part| part.strip_prefix(name)?.strip_prefix('='))
        .unwrap_or_else(|| panic!("no {name} in {line}"))
}

/// Wait until connection `id` is listed as blocked.
async fn blocked(asker: &mut Client, id: i64) {
    let started = Instant::now();
    while !field(&client_line(asker, id).await, "flags").contains('b') {
        if started.elapsed() > Duration::from_secs(5) {
            panic!("connection {id} never blocked: {}", client_line(asker, id).await);
        }
        tokio::time::sleep(Duration::from_millis(2)).await;
    }
}

/// Everything the store holds in every database, in a comparable form: by
/// the database's number and the key.
fn contents(engine: &Engine) -> BTreeMap<Vec<u8>, (String, Option<u64>)> {
    let mut all = BTreeMap::new();
    for db in 0..DATABASES as u32 {
        let store = engine.database(db);
        for index in 0..store.shard_count() {
            let shard = store.lock_shard(index);
            for (key, value, expiry) in shard.iter_all() {
                let mut name = format!("{db}/").into_bytes();
                name.extend_from_slice(key);
                all.insert(name, (format!("{value:?}"), expiry));
            }
        }
    }
    all
}

/// Close the journal of a stopped server, recover its directory into a new
/// engine and check that it holds what the server held.
fn replay_matches(dir: &Path, engine: Engine, journal: Arc<Journal>) {
    let before = contents(&engine);
    journal.close().unwrap();
    drop((engine, journal));
    let mut recovered = Engine::new(Store::new(4));
    let (journal, _) = Journal::open(&recovered, dir, FsyncPolicy::EverySec, 0).unwrap();
    recovered.set_journal(Arc::clone(&journal));
    journal.close().unwrap();
    let after = contents(&recovered);
    for (key, value) in &before {
        let name = String::from_utf8_lossy(key);
        let Some(other) = after.get(key) else { panic!("key {name} is missing after replay") };
        assert_eq!(other.1, value.1, "expiry of {name} after replay");
        if other.0 != value.0 {
            let (a, b) = (other.0.as_bytes(), value.0.as_bytes());
            let at = a.iter().zip(b).position(|(x, y)| x != y).unwrap_or(a.len().min(b.len()));
            let from = at.saturating_sub(200);
            panic!(
                "key {name} differs after replay at byte {at}:\n replayed: ...{}\n   served: ...{}",
                String::from_utf8_lossy(&a[from..a.len().min(at + 200)]),
                String::from_utf8_lossy(&b[from..b.len().min(at + 200)])
            );
        }
    }
    assert_eq!(after.len(), before.len(), "keys after replay");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_blocked_connection_is_listed_as_blocked() {
    let server = Server::start(None).await;
    let mut asker = Client::connect(server.addr).await;
    let mut waiter = Client::connect(server.addr).await;
    let id = waiter.id().await;
    assert_eq!(field(&client_line(&mut asker, id).await, "flags"), "N");

    // As Redis lists it: `flags=b`, and the command it waits in.
    for (line, cmd) in [
        ("BLPOP bk:list 0", "blpop"),
        ("brpop bk:list 0", "brpop"),
        ("BLMOVE bk:list bk:other LEFT RIGHT 0", "blmove"),
        ("BZPOPMIN bk:zset 0", "bzpopmin"),
        ("XREAD BLOCK 0 STREAMS bk:stream $", "xread"),
    ] {
        assert!(waiter.send(line).await);
        blocked(&mut asker, id).await;
        let listed = client_line(&mut asker, id).await;
        assert_eq!(field(&listed, "flags"), "b", "{line}");
        assert_eq!(field(&listed, "cmd"), cmd, "{line}");
        assert_eq!(asker.run(&format!("CLIENT UNBLOCK {id}")).await, Resp::Integer(1));
        assert_eq!(waiter.read().await, Some(Resp::NullArray), "{line}");
        let listed = client_line(&mut asker, id).await;
        assert_eq!(field(&listed, "flags"), "N", "{line}");
        assert_eq!(asker.run(&format!("CLIENT UNBLOCK {id}")).await, Resp::Integer(0));
    }

    // One that timed out or was served is not blocked either.
    assert_eq!(waiter.run("BLPOP bk:list 0.01").await, Resp::NullArray);
    assert_eq!(field(&client_line(&mut asker, id).await, "flags"), "N");
    assert!(waiter.send("BLPOP bk:list 0").await);
    blocked(&mut asker, id).await;
    assert_eq!(asker.run("RPUSH bk:list v").await, Resp::Integer(1));
    assert_eq!(waiter.read().await, Some(Resp::Array(vec![bulk("bk:list"), bulk("v")])));
    assert_eq!(field(&client_line(&mut asker, id).await, "flags"), "N");
    assert_eq!(asker.run("EXISTS bk:list").await, Resp::Integer(0));

    // A RESP3 connection with a subscription is both, and gets its messages
    // while it is blocked.
    let mut both = Client::connect(server.addr).await;
    assert!(both.send("HELLO 3").await);
    assert!(both.read_raw(Duration::from_millis(100)).await.starts_with("%7\r\n"));
    assert!(both.send("CLIENT ID").await);
    let id: i64 = both.read_raw(Duration::from_millis(100)).await.trim()[1..].parse().unwrap();
    assert!(both.send("SUBSCRIBE bk:chan").await);
    assert_eq!(
        both.read_raw(Duration::from_millis(100)).await,
        ">3\r\n$9\r\nsubscribe\r\n$7\r\nbk:chan\r\n:1\r\n"
    );
    assert!(both.send("BLPOP bk:list 0").await);
    blocked(&mut asker, id).await;
    assert_eq!(field(&client_line(&mut asker, id).await, "flags"), "Pb");
    assert_eq!(asker.run("PUBLISH bk:chan hello").await, Resp::Integer(1));
    assert_eq!(
        both.read_raw(Duration::from_millis(100)).await,
        ">3\r\n$7\r\nmessage\r\n$7\r\nbk:chan\r\n$5\r\nhello\r\n"
    );
    assert_eq!(field(&client_line(&mut asker, id).await, "flags"), "Pb");
    assert_eq!(asker.run("RPUSH bk:list v").await, Resp::Integer(1));
    assert_eq!(both.read_raw(Duration::from_millis(100)).await, "*2\r\n$7\r\nbk:list\r\n$1\r\nv\r\n");
    assert_eq!(field(&client_line(&mut asker, id).await, "flags"), "P");
    server.stop().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_connection_that_goes_away_leaves_its_queues() {
    let server = Server::start(None).await;
    let mut asker = Client::connect(server.addr).await;

    // Closed by its client while it waits.
    let mut gone = Client::connect(server.addr).await;
    let id = gone.id().await;
    assert!(gone.send("BLPOP bk:q 0").await);
    blocked(&mut asker, id).await;
    drop(gone);
    let started = Instant::now();
    while !text(&asker.run("CLIENT LIST").await).lines().all(|line| !field(line, "flags").contains('b')) {
        assert!(started.elapsed() < Duration::from_secs(5), "the closed connection stays blocked");
        tokio::time::sleep(Duration::from_millis(2)).await;
    }

    // Killed while it waits: out of the queue before CLIENT KILL is answered.
    let mut killed = Client::connect(server.addr).await;
    let id = killed.id().await;
    assert!(killed.send("BLPOP bk:q 0").await);
    blocked(&mut asker, id).await;
    assert_eq!(asker.run(&format!("CLIENT KILL ID {id}")).await, Resp::Integer(1));
    assert_eq!(asker.run("RPUSH bk:q kept").await, Resp::Integer(1));
    assert_eq!(killed.read().await, None);

    // Killed from a transaction that also pushes: it does not get the element
    // pushed after the kill.
    let mut killed = Client::connect(server.addr).await;
    let id = killed.id().await;
    assert!(killed.send("BLPOP bk:q2 0").await);
    blocked(&mut asker, id).await;
    assert_eq!(asker.run("MULTI").await, Resp::ok());
    asker.run(&format!("CLIENT KILL ID {id}")).await;
    asker.run("RPUSH bk:q2 kept").await;
    assert_eq!(asker.run("EXEC").await, Resp::Array(vec![Resp::Integer(1), Resp::Integer(1)]));
    assert_eq!(killed.read().await, None);
    assert_eq!(asker.run("LRANGE bk:q2 0 -1").await, Resp::Array(vec![bulk("kept")]));

    // The one waiter left gets what is pushed now; the element pushed for
    // nobody is still first.
    let mut waiter = Client::connect(server.addr).await;
    let id = waiter.id().await;
    assert_eq!(waiter.run("BLPOP bk:q 0").await, Resp::Array(vec![bulk("bk:q"), bulk("kept")]));
    assert!(waiter.send("BLPOP bk:q 0").await);
    blocked(&mut asker, id).await;
    assert_eq!(asker.run("RPUSH bk:q next").await, Resp::Integer(1));
    assert_eq!(waiter.read().await, Some(Resp::Array(vec![bulk("bk:q"), bulk("next")])));

    // Stopping the server ends a wait.
    assert!(waiter.send("BLPOP bk:q 0").await);
    blocked(&mut asker, id).await;
    let stopping = Instant::now();
    server.stop().await;
    assert!(stopping.elapsed() < Duration::from_secs(1), "a blocked connection held up shutdown");
    assert_eq!(waiter.read().await, None);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn what_a_served_waiter_did_is_replayed_from_the_journal() {
    let dir = TempDir::new("journal");
    let server = Server::start(Some(dir.path())).await;
    let mut pusher = Client::connect(server.addr).await;
    pusher.run("XGROUP CREATE bk:s grp $ MKSTREAM").await;

    // Each waits, is served by the push that follows, and leaves the rest.
    let scenes: [(&str, &[&str]); 13] = [
        ("BLPOP bk:a bk:b 0", &["RPUSH bk:b 1 2 3"]),
        ("BRPOP bk:a2 bk:a 0", &["RPUSH bk:a 1 2 3"]),
        ("BLMOVE bk:c bk:d LEFT RIGHT 0", &["RPUSH bk:c 1 2 3"]),
        ("BRPOPLPUSH bk:e bk:f 0", &["RPUSH bk:e 1 2 3"]),
        ("BLMPOP 0 2 bk:g bk:h RIGHT COUNT 2", &["RPUSH bk:h 1 2 3"]),
        ("BLMOVEM bk:i bk:j LEFT RIGHT 0 COUNT 2 OBO", &["RPUSH bk:i 1 2 3"]),
        ("BLMOVEM bk:k bk:l RIGHT LEFT 0 EXACTLY 2 OBO", &["RPUSH bk:k 1", "RPUSH bk:k 2 3"]),
        ("BZPOPMIN bk:m bk:n 0", &["ZADD bk:n 1 a 2 b 3 c"]),
        ("BZPOPMAX bk:m2 bk:m 0", &["ZADD bk:m 1 a 2 b 3 c"]),
        ("BZMPOP 0 2 bk:o bk:p MAX COUNT 2", &["ZADD bk:p 1 a 2 b 3 c"]),
        ("BZMOVE bk:q bk:r MAX 0 COUNT 2", &["ZADD bk:q 1 a 2 b 3 c"]),
        ("XREADGROUP GROUP grp one BLOCK 0 STREAMS bk:s >", &["XADD bk:s * f v", "XADD bk:s * f w"]),
        ("XREAD BLOCK 0 STREAMS bk:s $", &["XADD bk:s * f x"]),
    ];
    for (line, pushes) in scenes {
        let mut waiter = Client::connect(server.addr).await;
        let id = waiter.id().await;
        assert!(waiter.send(line).await, "{line}");
        if let Ok(early) = tokio::time::timeout(Duration::from_millis(100), waiter.read()).await {
            panic!("{line} did not wait: {early:?}");
        }
        blocked(&mut pusher, id).await;
        for push in pushes {
            assert!(!matches!(pusher.run(push).await, Resp::Error(_)), "{push}");
        }
        let reply = waiter.read().await.unwrap_or_else(|| panic!("{line} was not answered"));
        assert!(matches!(reply, Resp::Array(_) | Resp::Bulk(_)), "{line} gave {reply:?}");
    }
    // A chain: the element moved by one waiter serves the next.
    let mut last = Client::connect(server.addr).await;
    let mut middle = Client::connect(server.addr).await;
    let (last_id, middle_id) = (last.id().await, middle.id().await);
    assert!(last.send("BLPOP bk:z 0").await);
    blocked(&mut pusher, last_id).await;
    assert!(middle.send("BLMOVE bk:y bk:z LEFT RIGHT 0").await);
    blocked(&mut pusher, middle_id).await;
    assert_eq!(pusher.run("RPUSH bk:y chained other").await, Resp::Integer(2));
    assert_eq!(middle.read().await, Some(bulk("chained")));
    assert_eq!(last.read().await, Some(Resp::Array(vec![bulk("bk:z"), bulk("chained")])));
    // One that only made its consumer, and waits still when the server stops.
    let rest = pusher.run("XREADGROUP GROUP grp one STREAMS bk:s >").await;
    assert!(matches!(rest, Resp::Array(_)), "{rest:?}");
    let mut waiting = Client::connect(server.addr).await;
    let id = waiting.id().await;
    assert!(waiting.send("XREADGROUP GROUP grp late BLOCK 0 STREAMS bk:s >").await);
    blocked(&mut pusher, id).await;

    assert_eq!(strings(&pusher.run("LRANGE bk:b 0 -1").await), ["2", "3"]);
    assert_eq!(strings(&pusher.run("LRANGE bk:a 0 -1").await), ["1", "2"]);
    assert_eq!(strings(&pusher.run("LRANGE bk:d 0 -1").await), ["1"]);
    assert_eq!(strings(&pusher.run("LRANGE bk:f 0 -1").await), ["3"]);
    assert_eq!(strings(&pusher.run("LRANGE bk:h 0 -1").await), ["1"]);
    assert_eq!(strings(&pusher.run("LRANGE bk:j 0 -1").await), ["1", "2"]);
    assert_eq!(strings(&pusher.run("LRANGE bk:l 0 -1").await), ["2", "3"]);
    assert_eq!(strings(&pusher.run("LRANGE bk:k 0 -1").await), ["1"]);
    assert_eq!(strings(&pusher.run("ZRANGE bk:n 0 -1").await), ["b", "c"]);
    assert_eq!(strings(&pusher.run("ZRANGE bk:m 0 -1").await), ["a", "b"]);
    assert_eq!(strings(&pusher.run("ZRANGE bk:p 0 -1").await), ["a"]);
    assert_eq!(strings(&pusher.run("ZRANGE bk:r 0 -1").await), ["b", "c"]);
    assert_eq!(strings(&pusher.run("ZRANGE bk:q 0 -1").await), ["a"]);
    assert_eq!(strings(&pusher.run("LRANGE bk:y 0 -1").await), ["other"]);
    assert_eq!(pusher.run("EXISTS bk:z").await, Resp::Integer(0));
    assert_eq!(pusher.run("XLEN bk:s").await, Resp::Integer(3));

    let (engine, journal) = server.stop().await;
    replay_matches(dir.path(), engine, journal.unwrap());
}

/// A waiter waits in the database its connection had selected: a push to
/// the same name elsewhere passes it by, and what brings the key into its
/// database serves it, be that a push, a `MOVE`, a `COPY ... DB`, a
/// `SWAPDB` or a transaction that selects it. What it then does is logged
/// in its database, whoever served it, and replays.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn waiters_in_other_databases_are_served_and_replayed() {
    let dir = TempDir::new("journal-databases");
    let server = Server::start(Some(dir.path())).await;
    let mut pusher = Client::connect(server.addr).await;
    let mut waiter = Client::connect(server.addr).await;
    let id = waiter.id().await;
    assert_eq!(waiter.run("SELECT 1").await, Resp::ok());
    assert_eq!(field(&client_line(&mut pusher, id).await, "db"), "1");
    assert_eq!(field(&client_line(&mut waiter, id).await, "db"), "1");

    // A push in database 0, and then one in database 1.
    assert!(waiter.send("BLPOP bd:a 0").await);
    blocked(&mut pusher, id).await;
    assert_eq!(pusher.run("RPUSH bd:a zero").await, Resp::Integer(1));
    if let Ok(early) = tokio::time::timeout(Duration::from_millis(100), waiter.read()).await {
        panic!("a push in database 0 served a waiter in database 1: {early:?}");
    }
    assert_eq!(field(&client_line(&mut pusher, id).await, "flags"), "b");
    assert_eq!(pusher.run("SELECT 1").await, Resp::ok());
    assert_eq!(pusher.run("RPUSH bd:a one").await, Resp::Integer(1));
    assert_eq!(waiter.read().await, Some(Resp::Array(vec![bulk("bd:a"), bulk("one")])));
    assert_eq!(pusher.run("SELECT 0").await, Resp::ok());
    assert_eq!(strings(&pusher.run("LRANGE bd:a 0 -1").await), ["zero"]);

    // MOVE brings the list; the waiter moves an element on, in database 1.
    assert!(waiter.send("BLMOVE bd:b bd:c LEFT RIGHT 0").await);
    blocked(&mut pusher, id).await;
    assert_eq!(pusher.run("RPUSH bd:b m1 m2").await, Resp::Integer(2));
    assert_eq!(pusher.run("MOVE bd:b 1").await, Resp::Integer(1));
    assert_eq!(waiter.read().await, Some(bulk("m1")));
    assert_eq!(pusher.run("EXISTS bd:b bd:c").await, Resp::Integer(0));

    // COPY ... DB.
    assert!(waiter.send("BRPOP bd:d 0").await);
    blocked(&mut pusher, id).await;
    assert_eq!(pusher.run("RPUSH bd:src c1 c2").await, Resp::Integer(2));
    assert_eq!(pusher.run("COPY bd:src bd:d DB 1").await, Resp::Integer(1));
    assert_eq!(waiter.read().await, Some(Resp::Array(vec![bulk("bd:d"), bulk("c2")])));

    // SWAPDB: the waiter stays in database 1 and finds database 0's keys.
    assert!(waiter.send("BZPOPMIN bd:z 0").await);
    blocked(&mut pusher, id).await;
    assert_eq!(pusher.run("ZADD bd:z 1 a 2 b").await, Resp::Integer(2));
    assert_eq!(pusher.run("SWAPDB 0 1").await, Resp::ok());
    assert_eq!(waiter.read().await, Some(Resp::Array(vec![bulk("bd:z"), bulk("a"), bulk("1")])));
    assert_eq!(pusher.run("SWAPDB 1 0").await, Resp::ok());
    assert_eq!(strings(&pusher.run("ZRANGE bd:z 0 -1").await), ["b"]);

    // A transaction that selects the waiter's database on its way.
    assert_eq!(waiter.run("SELECT 2").await, Resp::ok());
    pusher.run("XGROUP CREATE bd:s grp $ MKSTREAM").await;
    assert_eq!(pusher.run("MOVE bd:s 2").await, Resp::Integer(1));
    assert!(waiter.send("XREADGROUP GROUP grp one BLOCK 0 STREAMS bd:s >").await);
    blocked(&mut pusher, id).await;
    assert_eq!(pusher.run("MULTI").await, Resp::ok());
    for line in ["XADD bd:s 1-1 f zero", "SELECT 2", "XADD bd:s 2-1 f two", "SELECT 3", "SET bd:three 3"] {
        assert_eq!(text(&pusher.run(line).await), "QUEUED", "{line}");
    }
    let reply = pusher.run("EXEC").await;
    assert!(matches!(reply, Resp::Array(ref replies) if replies.len() == 5), "{reply:?}");
    let reply = waiter.read().await.unwrap();
    let Resp::Array(streams) = &reply else { panic!("{reply:?}") };
    assert_eq!(streams.len(), 1, "{reply:?}");
    // The pusher is left in database 3, where its transaction ended.
    assert_eq!(pusher.run("GET bd:three").await, bulk("3"));
    assert_eq!(field(&client_line(&mut waiter, pusher.id().await).await, "db"), "3");

    // What is where, before the server stops.
    assert_eq!(waiter.run("SELECT 1").await, Resp::ok());
    assert_eq!(strings(&waiter.run("LRANGE bd:b 0 -1").await), ["m2"]);
    assert_eq!(strings(&waiter.run("LRANGE bd:c 0 -1").await), ["m1"]);
    assert_eq!(strings(&waiter.run("LRANGE bd:d 0 -1").await), ["c1"]);
    assert_eq!(waiter.run("SELECT 2").await, Resp::ok());
    let pending = waiter.run("XPENDING bd:s grp").await;
    assert!(matches!(pending, Resp::Array(ref summary) if summary[0] == Resp::Integer(1)), "{pending:?}");
    assert_eq!(waiter.run("SELECT 0").await, Resp::ok());
    assert_eq!(waiter.run("XLEN bd:s").await, Resp::Integer(1));

    let (engine, journal) = server.stop().await;
    replay_matches(dir.path(), engine, journal.unwrap());
}

/// What the tasks of the stress run share.
#[derive(Default)]
struct Shared {
    /// Producers push while this is unset; consumers leave once it is set
    /// and they find nothing.
    draining: AtomicBool,
    /// The connection each consumer has now, by the consumer's name.
    ids: Mutex<HashMap<String, i64>>,
    pushed: Mutex<Vec<String>>,
    popped: Mutex<Vec<String>>,
    added: Mutex<Vec<String>>,
    scored: Mutex<Vec<String>>,
    kills: AtomicU64,
    unblocks: AtomicU64,
    served: AtomicU64,
    timeouts: AtomicU64,
    unblocked: AtomicU64,
}

const MOVED_FROM: [&str; 3] = ["st:src0", "st:src1", "st:src2"];
const POPPED_FROM: [&str; 3] = ["st:pop0", "st:pop1", "st:pop2"];
const SCORED_IN: [&str; 2] = ["st:z0", "st:z1"];
const STREAM: &str = "st:stream";
const RUN_FOR: Duration = Duration::from_secs(11);

/// A timeout in seconds: mostly short, now and then for ever.
fn some_timeout(rng: &mut StdRng) -> String {
    match rng.random_range(0..10) {
        0 => "0".to_owned(),
        1..=4 => "0.002".to_owned(),
        _ => format!("0.{:03}", rng.random_range(5..120)),
    }
}

/// Push unique values to the lists, members to the sorted sets and entries
/// to the stream, alone and in transactions, until the run drains.
async fn producer(addr: SocketAddr, shared: Arc<Shared>, number: usize) {
    let mut rng = StdRng::seed_from_u64(1000 + number as u64);
    let mut client = Client::connect(addr).await;
    let mut next = 0u64;
    let mut value = |kind: &str| {
        next += 1;
        format!("{kind}{number}-{next}")
    };
    while !shared.draining.load(Ordering::Relaxed) {
        let count = rng.random_range(1..4);
        match rng.random_range(0..10) {
            0..=2 => {
                let values: Vec<String> = (0..count).map(|_| value("m")).collect();
                let key = MOVED_FROM[rng.random_range(0..MOVED_FROM.len())];
                let push = if rng.random_bool(0.5) { "RPUSH" } else { "LPUSH" };
                let reply = client.run(&format!("{push} {key} {}", values.join(" "))).await;
                assert!(matches!(reply, Resp::Integer(_)), "{reply:?}");
                shared.pushed.lock().unwrap().extend(values);
            }
            3..=5 => {
                let values: Vec<String> = (0..count).map(|_| value("p")).collect();
                let key = POPPED_FROM[rng.random_range(0..POPPED_FROM.len())];
                let reply = client.run(&format!("RPUSH {key} {}", values.join(" "))).await;
                assert!(matches!(reply, Resp::Integer(_)), "{reply:?}");
                shared.popped.lock().unwrap().extend(values);
            }
            6 => {
                // A transaction that pushes to two kinds of key at once.
                let (moved, popped) = (value("m"), value("p"));
                client.run("MULTI").await;
                client.run(&format!("RPUSH {} {moved}", MOVED_FROM[0])).await;
                client.run(&format!("LPUSH {} {popped}", POPPED_FROM[1])).await;
                let reply = client.run("EXEC").await;
                assert!(matches!(&reply, Resp::Array(replies) if replies.len() == 2), "{reply:?}");
                shared.pushed.lock().unwrap().push(moved);
                shared.popped.lock().unwrap().push(popped);
            }
            7..=8 => {
                let members: Vec<String> = (0..count).map(|_| value("z")).collect();
                let key = SCORED_IN[rng.random_range(0..SCORED_IN.len())];
                let scored: Vec<String> =
                    members.iter().map(|member| format!("{} {member}", rng.random_range(0..1000))).collect();
                let reply = client.run(&format!("ZADD {key} {}", scored.join(" "))).await;
                assert_eq!(reply, Resp::Integer(count as i64));
                shared.scored.lock().unwrap().extend(members);
            }
            _ => {
                let entry = value("x");
                let reply = client.run(&format!("XADD {STREAM} * v {entry}")).await;
                assert!(matches!(reply, Resp::Bulk(_)), "{reply:?}");
                shared.added.lock().unwrap().push(entry);
            }
        }
        if rng.random_range(0..4) == 0 {
            tokio::time::sleep(Duration::from_micros(rng.random_range(50..600))).await;
        }
    }
}

/// Note how a wait ended; `true` if it was served.
fn count_outcome(shared: &Shared, line: &str, reply: &Resp) -> bool {
    match reply {
        Resp::Null | Resp::NullArray => {
            shared.timeouts.fetch_add(1, Ordering::Relaxed);
            false
        }
        Resp::Error(message) => {
            assert!(message.starts_with(b"UNBLOCKED "), "{line} gave {reply:?}");
            shared.unblocked.fetch_add(1, Ordering::Relaxed);
            false
        }
        _ => {
            shared.served.fetch_add(1, Ordering::Relaxed);
            true
        }
    }
}

/// Move elements from the source lists to a list of its own, blocking. It
/// may be killed at any time: what it moved is in its list whether or not it
/// was told, so nothing it does is counted from its replies.
async fn mover(addr: SocketAddr, shared: Arc<Shared>, number: usize) {
    let mut rng = StdRng::seed_from_u64(2000 + number as u64);
    let name = format!("mover{number}");
    let mine = format!("st:dst{number}");
    'connection: loop {
        let mut client = Client::connect(addr).await;
        let Some(Resp::Integer(id)) = client.try_run("CLIENT ID").await else {
            continue;
        };
        shared.ids.lock().unwrap().insert(name.clone(), id);
        loop {
            let draining = shared.draining.load(Ordering::Relaxed);
            let source = MOVED_FROM[rng.random_range(0..MOVED_FROM.len())];
            let timeout = if draining { "0.02".to_owned() } else { some_timeout(&mut rng) };
            let line = match rng.random_range(0..4) {
                0 => format!("BLMOVE {source} {mine} LEFT RIGHT {timeout}"),
                1 => format!("BRPOPLPUSH {source} {mine} {timeout}"),
                2 => format!("BLMOVEM {source} {mine} RIGHT LEFT {timeout} COUNT 3 BULK"),
                _ => format!("BLMOVE {source} {mine} RIGHT LEFT {timeout}"),
            };
            let Some(reply) = client.try_run(&line).await else {
                // Killed. (Never while draining.)
                continue 'connection;
            };
            if !count_outcome(&shared, &line, &reply) && draining {
                // Nothing in that list; leave once none has anything.
                let mut empty = true;
                for source in MOVED_FROM {
                    let moved = client.try_run(&format!("LMOVE {source} {mine} LEFT RIGHT")).await;
                    empty &= matches!(moved, Some(Resp::Null));
                }
                if empty {
                    return;
                }
            }
        }
    }
}

/// Pop from the lists and the sorted sets, blocking on several keys at
/// once. Never killed, so every element it is told of is counted, and must
/// have been pushed once.
async fn popper(addr: SocketAddr, shared: Arc<Shared>, number: usize) -> (Vec<String>, Vec<String>) {
    let mut rng = StdRng::seed_from_u64(3000 + number as u64);
    let mut client = Client::connect(addr).await;
    let id = client.id().await;
    shared.ids.lock().unwrap().insert(format!("popper{number}"), id);
    let (mut popped, mut scored) = (Vec::new(), Vec::new());
    let mut lists = POPPED_FROM;
    loop {
        let draining = shared.draining.load(Ordering::Relaxed);
        let timeout = if draining { "0.02".to_owned() } else { some_timeout(&mut rng) };
        lists.rotate_left(rng.random_range(0..3));
        let keys = lists.join(" ");
        let zsets = if rng.random_bool(0.5) { "st:z0 st:z1" } else { "st:z1 st:z0" };
        let kind = if draining { rng.random_range(0..5) } else { rng.random_range(0..6) };
        let line = match kind {
            0 => format!("BLPOP {keys} {timeout}"),
            1 => format!("BRPOP {keys} {timeout}"),
            2 => format!("BLMPOP {timeout} 3 {keys} LEFT COUNT 2"),
            3 => format!("BZPOPMIN {zsets} {timeout}"),
            4 => format!("BZMPOP {timeout} 2 {zsets} MAX COUNT 2"),
            _ => format!("BLPOP {} {timeout}", lists[0]),
        };
        let reply = client.run(&line).await;
        if !count_outcome(&shared, &line, &reply) {
            if draining {
                let mut empty = true;
                for key in POPPED_FROM {
                    empty &= client.run(&format!("LLEN {key}")).await == Resp::Integer(0);
                }
                for key in SCORED_IN {
                    empty &= client.run(&format!("ZCARD {key}")).await == Resp::Integer(0);
                }
                if empty {
                    return (popped, scored);
                }
            }
            continue;
        }
        let Resp::Array(parts) = reply else { panic!("{line} gave {reply:?}") };
        match (kind, parts.as_slice()) {
            (0 | 1 | 5, [_, value]) => popped.push(text(value)),
            (2, [_, values]) => popped.extend(strings(values)),
            (3, [_, member, _]) => scored.push(text(member)),
            (4, [_, Resp::Array(pairs)]) => {
                scored.extend(pairs.iter().map(|pair| strings(pair)[0].clone()));
            }
            _ => panic!("{line} gave {parts:?}"),
        }
    }
}

/// Read the stream as a consumer of the group, blocking. Never killed.
async fn reader(addr: SocketAddr, shared: Arc<Shared>, number: usize) -> Vec<String> {
    let mut rng = StdRng::seed_from_u64(4000 + number as u64);
    let mut client = Client::connect(addr).await;
    let id = client.id().await;
    shared.ids.lock().unwrap().insert(format!("reader{number}"), id);
    let mut read = Vec::new();
    loop {
        let draining = shared.draining.load(Ordering::Relaxed);
        let block = if draining { 20 } else { [0, 2, 2, 30, 80][rng.random_range(0..5)] };
        let line = format!("XREADGROUP GROUP grp c{number} COUNT 3 BLOCK {block} NOACK STREAMS {STREAM} >");
        let reply = client.run(&line).await;
        if !count_outcome(&shared, &line, &reply) {
            if draining {
                return read;
            }
            continue;
        }
        // [[stream, [[id, [v, value]], ...]]]
        let Resp::Array(streams) = &reply else { panic!("{reply:?}") };
        let Resp::Array(stream) = &streams[0] else { panic!("{reply:?}") };
        let Resp::Array(entries) = &stream[1] else { panic!("{reply:?}") };
        for entry in entries {
            let Resp::Array(entry) = entry else { panic!("{reply:?}") };
            read.push(strings(&entry[1])[1].clone());
        }
    }
}

/// Kill the movers and unblock everybody, at random, alone and from
/// transactions, until the run drains. Afterwards, unblock only: whoever
/// waits for ever must leave.
async fn chaos(addr: SocketAddr, shared: Arc<Shared>, done: Arc<AtomicBool>) {
    let mut rng = StdRng::seed_from_u64(5000);
    let mut client = Client::connect(addr).await;
    while !done.load(Ordering::Relaxed) {
        let draining = shared.draining.load(Ordering::Relaxed);
        let picked = {
            let ids = shared.ids.lock().unwrap();
            let at = rng.random_range(0..ids.len().max(1));
            ids.iter().nth(at).map(|(name, id)| (name.clone(), *id))
        };
        let Some((name, id)) = picked else {
            tokio::time::sleep(Duration::from_millis(1)).await;
            continue;
        };
        let line = match rng.random_range(0..6) {
            0 | 1 if !draining && name.starts_with("mover") => format!("CLIENT KILL ID {id}"),
            2 => format!("CLIENT UNBLOCK {id} ERROR"),
            _ => format!("CLIENT UNBLOCK {id}"),
        };
        let done_one = if rng.random_range(0..4) == 0 {
            client.run("MULTI").await;
            client.run(&line).await;
            client.run(&format!("RPUSH {} filler", "st:filler")).await;
            client.run("LPOP st:filler").await;
            match client.run("EXEC").await {
                Resp::Array(replies) => replies[0] == Resp::Integer(1),
                other => panic!("EXEC gave {other:?}"),
            }
        } else {
            client.run(&line).await == Resp::Integer(1)
        };
        if done_one {
            let count = if line.starts_with("CLIENT KILL") { &shared.kills } else { &shared.unblocks };
            count.fetch_add(1, Ordering::Relaxed);
        }
        tokio::time::sleep(Duration::from_micros(rng.random_range(200..3000))).await;
    }
}

/// `PING` every millisecond; the time each took, in microseconds.
async fn pinger(addr: SocketAddr, done: Arc<AtomicBool>) -> Vec<u64> {
    let mut client = Client::connect(addr).await;
    let mut took = Vec::new();
    while !done.load(Ordering::Relaxed) {
        let started = Instant::now();
        assert_eq!(client.run("PING").await, Resp::simple("PONG"));
        took.push(started.elapsed().as_micros() as u64);
        tokio::time::sleep(Duration::from_millis(1)).await;
    }
    took
}

fn sorted(mut values: Vec<String>) -> Vec<String> {
    values.sort();
    values
}

/// Fail with the first value that is in one list and not the other, or
/// there twice.
fn assert_same(what: &str, got: Vec<String>, sent: Vec<String>) {
    let (got, sent) = (sorted(got), sorted(sent));
    if let Some(pair) = got.windows(2).find(|pair| pair[0] == pair[1]) {
        panic!("{what}: {} came twice", pair[0]);
    }
    if let Some(lost) = sent.iter().find(|value| got.binary_search(value).is_err()) {
        panic!("{what}: {lost} was lost ({} sent, {} came)", sent.len(), got.len());
    }
    if let Some(extra) = got.iter().find(|value| sent.binary_search(value).is_err()) {
        panic!("{what}: {extra} was never sent");
    }
    assert_eq!(got.len(), sent.len(), "{what}");
}

/// Producers and blocked consumers of every kind for eleven seconds, with
/// connections killed and unblocked all the while, on a journaled server.
///
/// * Every element pushed to a source list is in exactly one of the movers'
///   lists or still in a source list at the end (the movers are the ones
///   killed, so their replies are not trusted, only the lists).
/// * Every element pushed for the poppers, every sorted-set member and every
///   stream entry was handed to exactly one consumer.
/// * Nobody is left waiting: every consumer leaves once the producers have
///   stopped, and a last batch of waiters is served by one push.
/// * `PING` on a connection of its own stays fast throughout.
/// * The journal replays to the same store.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn producers_and_blocked_consumers_lose_nothing() {
    let dir = TempDir::new("stress");
    let server = Server::start(Some(dir.path())).await;
    let addr = server.addr;
    let shared = Arc::new(Shared::default());
    let done = Arc::new(AtomicBool::new(false));
    let mut main = Client::connect(addr).await;
    assert_eq!(main.run(&format!("XGROUP CREATE {STREAM} grp $ MKSTREAM")).await, Resp::ok());

    let whole = async {
        let pinging = tokio::spawn(pinger(addr, Arc::clone(&done)));
        let movers: Vec<_> = (0..10).map(|n| tokio::spawn(mover(addr, Arc::clone(&shared), n))).collect();
        let poppers: Vec<_> = (0..10).map(|n| tokio::spawn(popper(addr, Arc::clone(&shared), n))).collect();
        let readers: Vec<_> = (0..4).map(|n| tokio::spawn(reader(addr, Arc::clone(&shared), n))).collect();
        let producers: Vec<_> = (0..6).map(|n| tokio::spawn(producer(addr, Arc::clone(&shared), n))).collect();
        let disturbing = tokio::spawn(chaos(addr, Arc::clone(&shared), Arc::clone(&done)));

        tokio::time::sleep(RUN_FOR).await;
        shared.draining.store(true, Ordering::Relaxed);
        for producer in producers {
            producer.await.unwrap();
        }
        // Chaos goes on unblocking, which is what gets those who wait for
        // ever to look at `draining`.
        let (mut popped, mut scored, mut read) = (Vec::new(), Vec::new(), Vec::new());
        for mover in movers {
            mover.await.unwrap();
        }
        for popper in poppers {
            let (lists, zsets) = popper.await.unwrap();
            popped.extend(lists);
            scored.extend(zsets);
        }
        for reader in readers {
            read.extend(reader.await.unwrap());
        }
        done.store(true, Ordering::Relaxed);
        disturbing.await.unwrap();
        (popped, scored, read, pinging.await.unwrap())
    };
    let (popped, scored, mut read, mut pings) = tokio::time::timeout(Duration::from_secs(90), whole)
        .await
        .expect("somebody was left waiting: the run did not end");

    // Lists: moved or still there, once.
    let mut moved = Vec::new();
    for number in 0..10 {
        moved.extend(strings(&main.run(&format!("LRANGE st:dst{number} 0 -1")).await));
    }
    for source in MOVED_FROM {
        assert_eq!(main.run(&format!("LLEN {source}")).await, Resp::Integer(0), "{source}");
    }
    assert_same("moved", moved, std::mem::take(&mut *shared.pushed.lock().unwrap()));
    assert_same("popped", popped, std::mem::take(&mut *shared.popped.lock().unwrap()));
    assert_same("sorted-set members", scored, std::mem::take(&mut *shared.scored.lock().unwrap()));
    // The stream: what no reader was given is still undelivered.
    let mut rest = Client::connect(addr).await;
    loop {
        let line = format!("XREADGROUP GROUP grp rest COUNT 100 NOACK STREAMS {STREAM} >");
        let Resp::Array(streams) = rest.run(&line).await else { break };
        let Resp::Array(stream) = &streams[0] else { panic!() };
        let Resp::Array(entries) = &stream[1] else { panic!() };
        for entry in entries {
            let Resp::Array(entry) = entry else { panic!() };
            read.push(strings(&entry[1])[1].clone());
        }
    }
    assert_same("stream entries", read, std::mem::take(&mut *shared.added.lock().unwrap()));

    // Nobody is blocked now, and a queue of waiters is still served in full.
    let list = text(&main.run("CLIENT LIST").await);
    assert!(list.lines().all(|line| !field(line, "flags").contains('b')), "{list}");
    let mut last = Vec::new();
    for _ in 0..16 {
        let mut waiter = Client::connect(addr).await;
        let id = waiter.id().await;
        assert!(waiter.send("BLPOP st:last 0").await);
        blocked(&mut main, id).await;
        last.push(waiter);
    }
    let values: Vec<String> = (0..16).map(|n| format!("last{n}")).collect();
    assert_eq!(main.run(&format!("RPUSH st:last {}", values.join(" "))).await, Resp::Integer(16));
    for (waiter, value) in last.iter_mut().zip(&values) {
        let reply = tokio::time::timeout(Duration::from_secs(5), waiter.read()).await.expect("a waiter was not served");
        assert_eq!(reply, Some(Resp::Array(vec![bulk("st:last"), bulk(value)])));
    }
    assert_eq!(main.run("EXISTS st:last").await, Resp::Integer(0));

    pings.sort_unstable();
    let at = |part: f64| pings[((pings.len() - 1) as f64 * part) as usize];
    let load = |count: &AtomicU64| count.load(Ordering::Relaxed);
    println!(
        "blocking stress: {} waits served, {} timed out, {} ended by CLIENT UNBLOCK ERROR; \
         {} connections killed, {} unblocked; {} pings: p50 {} us, p99 {} us, p99.9 {} us, max {} us",
        load(&shared.served),
        load(&shared.timeouts),
        load(&shared.unblocked),
        load(&shared.kills),
        load(&shared.unblocks),
        pings.len(),
        at(0.5),
        at(0.99),
        at(0.999),
        at(1.0),
    );
    assert!(load(&shared.served) > 1000, "too little was served for the run to mean anything");
    assert!(load(&shared.timeouts) > 100 && load(&shared.kills) > 20 && load(&shared.unblocks) > 20);
    // Loose enough for a busy machine; a server held up by its blocked
    // connections would be far beyond both.
    assert!(at(0.99) < 50_000, "p99 of PING was {} us", at(0.99));
    assert!(at(1.0) < 1_000_000, "the slowest PING took {} us", at(1.0));

    // A read that finds nothing notes when the consumer was seen and logs
    // nothing (as it did before any could wait), so the readers' last looks
    // are not in the journal: the consumers go, and the rest must match.
    for consumer in ["c0", "c1", "c2", "c3", "rest"] {
        main.run(&format!("XGROUP DELCONSUMER {STREAM} grp {consumer}")).await;
    }
    drop((main, rest, last));
    let (engine, journal) = server.stop().await;
    replay_matches(dir.path(), engine, journal.unwrap());
}
