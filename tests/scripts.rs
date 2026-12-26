//! Scripts on a real server: what the compat scripts cannot show.
//!
//! `tests/compat/eval.txt` compares replies with Redis. Here are the things
//! that take time or more than one connection at once: a script that runs
//! past the time limit and what the other connections are told meanwhile
//! (the texts are the reference's, learned from it by hand, since a compat
//! script may not hold a reference busy), `SCRIPT KILL`, the same for a
//! function and `FUNCTION KILL`, and a stress run of scripts, functions,
//! transactions, plain writers and blocked clients on the same keys, in
//! which what a script does must never be seen half done.

use bytes::{Buf, Bytes, BytesMut};
use cachyon::engine::Engine;
use cachyon::journal::Journal;
use cachyon::persist::FsyncPolicy;
use cachyon::resp::{parse, ParseError, Resp};
use cachyon::scripting;
use cachyon::server::{self, Options};
use cachyon::store::{Store, DATABASES};
use rand::rngs::StdRng;
use rand::{RngExt, SeedableRng};
use std::collections::BTreeMap;
use std::fs;
use std::future::Future;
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
        let name =
            format!("cachyon-scripts-{tag}-{}-{}", std::process::id(), NEXT.fetch_add(1, Ordering::Relaxed));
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

/// Run `test` on a runtime made as the server's own is (`src/main.rs`):
/// every thread has the stack a script needs and says so, so scripts run on
/// the thread of their connection.
fn on_the_servers_runtime<F: Future<Output = ()>>(test: F) {
    tokio::runtime::Builder::new_multi_thread()
        .worker_threads(4)
        .enable_all()
        .thread_stack_size(scripting::THREAD_STACK)
        .on_thread_start(scripting::this_thread_runs_scripts)
        .build()
        .unwrap()
        .block_on(test)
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

    /// Send a command given argument by argument (a script has spaces).
    async fn send(&mut self, args: &[&str]) {
        let wire = Resp::bulk_array(args.iter().map(|arg| arg.to_string())).to_bytes();
        self.socket.write_all(&wire).await.unwrap();
    }

    async fn read(&mut self) -> Resp {
        loop {
            match parse(&self.buffer) {
                Ok((reply, used)) => {
                    self.buffer.advance(used);
                    return reply;
                }
                Err(ParseError::Incomplete) => {}
                Err(error) => panic!("server sent invalid RESP: {error}"),
            }
            match self.socket.read_buf(&mut self.buffer).await {
                Ok(0) | Err(_) => panic!("the server closed the connection"),
                Ok(_) => {}
            }
        }
    }

    async fn call(&mut self, args: &[&str]) -> Resp {
        self.send(args).await;
        self.read().await
    }

    /// A command without spaces in its arguments.
    async fn run(&mut self, line: &str) -> Resp {
        let args: Vec<&str> = line.split_whitespace().collect();
        self.call(&args).await
    }

    /// `run`, with a limit on how long the reply may take.
    async fn soon(&mut self, line: &str) -> Resp {
        tokio::time::timeout(Duration::from_secs(2), self.run(line))
            .await
            .unwrap_or_else(|_| panic!("{line} was not answered while a script ran"))
    }

    async fn eval(&mut self, script: &str, keys: &[&str], args: &[&str]) -> Resp {
        let count = keys.len().to_string();
        let mut all = vec!["EVAL", script, &count];
        all.extend_from_slice(keys);
        all.extend_from_slice(args);
        self.call(&all).await
    }
}

fn bulk(text: &str) -> Resp {
    Resp::bulk(text.to_owned())
}

fn error(text: &str) -> Resp {
    Resp::error(text)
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

fn integer(reply: &Resp) -> i64 {
    match reply {
        Resp::Integer(n) => *n,
        Resp::Bulk(bytes) => String::from_utf8_lossy(bytes).parse().unwrap(),
        other => panic!("not a number: {other:?}"),
    }
}

/// Everything the store holds in every database, in a comparable form,
/// and the libraries of functions with their texts.
fn contents(engine: &Engine) -> BTreeMap<Vec<u8>, (String, Option<u64>)> {
    let mut all = BTreeMap::new();
    let libraries = engine.execute(&[Bytes::from("FUNCTION"), Bytes::from("LIST"), Bytes::from("WITHCODE")]);
    all.insert(b"the libraries".to_vec(), (format!("{libraries:?}"), None));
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
        assert_eq!(other, value, "{name} after replay");
    }
    assert_eq!(after.len(), before.len(), "keys after replay");
}

const BUSY: &str = "BUSY Redis is busy running a script. You can only call SCRIPT KILL or SHUTDOWN NOSAVE.";
const UNKILLABLE: &str = "UNKILLABLE Sorry the script already executed write commands against the dataset. \
                          You can either wait the script termination or kill the server in a hard way using the \
                          SHUTDOWN NOSAVE command.";
const NOT_BUSY: &str = "NOTBUSY No scripts in execution right now.";
const BUSY_FUNCTION: &str = "BUSY Redis is busy running a script. You can only call FUNCTION KILL or SHUTDOWN NOSAVE.";

/// A loop that ends by itself after `seconds` (`os.clock` is the time since
/// the server started here), and in any case after a number of turns:
/// nothing here may run for ever.
fn spin(seconds: f64) -> String {
    format!("local s = os.clock() local i = 0 while os.clock() - s < {seconds} and i < 400000000 do i = i + 1 end")
}

/// What the other connections are told while a script runs past the time
/// limit, and `SCRIPT KILL`. Every reply here is the one Redis 8.12.2 gave
/// to the same command at the same point.
async fn busy_and_killed() {
    let server = Server::start(None).await;
    server.engine.set_script_time_limit(Duration::from_millis(300));
    let mut script = Client::connect(server.addr).await;
    let mut other = Client::connect(server.addr).await;
    assert_eq!(other.run("SET kept before").await, Resp::ok());
    assert_eq!(other.run("SCRIPT KILL").await, error(NOT_BUSY));

    let started = Instant::now();
    script.send(&["EVAL", &format!("{} return 'done'", spin(20.0)), "0"]).await;
    tokio::time::sleep(Duration::from_millis(50)).await;
    // Sent before the limit: answered once the script has passed it, and
    // not before.
    assert_eq!(other.soon("PING").await, error(BUSY));
    assert!(started.elapsed() >= Duration::from_millis(290), "told busy after {:?}", started.elapsed());
    for line in ["GET kept", "SET kept v", "CLIENT ID", "SCRIPT EXISTS abc", "COMMAND COUNT", "INFO", "DBSIZE"] {
        assert_eq!(other.soon(line).await, error(BUSY), "{line}");
    }
    assert_eq!(other.call(&["EVAL", "return 1", "0"]).await, error(BUSY));
    assert_eq!(other.call(&["EVALSHA", "e0e1f9fabfc9d4800c877a703b823ac0578ff8db", "0"]).await, error(BUSY));
    // What is wrong with a command is said before that the server is busy.
    assert_eq!(other.soon("NOSUCH").await, error("ERR unknown command 'NOSUCH'"));
    assert_eq!(other.soon("GET").await, error("ERR wrong number of arguments for 'get' command"));
    assert_eq!(other.soon("SCRIPT FOO").await, error("ERR unknown subcommand 'FOO'. Try SCRIPT HELP."));
    assert_eq!(
        other.soon("SCRIPT KILL x").await,
        error("ERR wrong number of arguments for 'script|kill' command")
    );
    // A transaction can be started, and is spoiled by what is refused.
    assert_eq!(other.soon("MULTI").await, Resp::ok());
    assert_eq!(other.soon("PING").await, error(BUSY));
    assert_eq!(
        other.soon("EXEC").await,
        error(&format!("EXECABORT Transaction discarded because of: {BUSY}"))
    );
    assert_eq!(other.soon("DISCARD").await, error("ERR DISCARD without MULTI"));
    assert_eq!(other.soon("MULTI").await, Resp::ok());
    assert_eq!(other.soon("DISCARD").await, Resp::ok());
    assert!(matches!(other.soon("HELLO").await, Resp::Array(_)));
    assert!(text(&other.soon("AUTH x").await).starts_with("ERR AUTH <password> called without any password"));
    assert_eq!(other.soon("UNWATCH").await, Resp::ok());
    assert_eq!(other.soon("RESET").await, Resp::simple("RESET"));
    // A connection made now is served as the others are.
    let mut late = Client::connect(server.addr).await;
    assert_eq!(late.soon("PING").await, error(BUSY));

    assert_eq!(other.soon("SCRIPT KILL").await, Resp::ok());
    let reply = text(&script.read().await);
    let rest = reply
        .strip_prefix("ERR Script killed by user with SCRIPT KILL... script: ")
        .unwrap_or_else(|| panic!("{reply}"));
    let (sha, place) = rest.split_once(", on ").unwrap();
    assert!(sha.len() == 40 && sha.bytes().all(|byte| byte.is_ascii_hexdigit()), "{reply}");
    assert_eq!(place, "@user_script:1.");
    assert!(started.elapsed() < Duration::from_secs(15), "the script was not stopped");

    assert_eq!(other.run("SCRIPT KILL").await, error(NOT_BUSY));
    assert_eq!(other.run("PING").await, Resp::simple("PONG"));
    assert_eq!(other.run("GET kept").await, bulk("before"));
    assert_eq!(script.eval("return 'next'", &[], &[]).await, bulk("next"));
    server.stop().await;
}

#[test]
fn a_long_script_makes_the_server_busy_until_it_is_killed() {
    on_the_servers_runtime(busy_and_killed());
}

/// The same on a runtime whose threads do not have the stack of a script,
/// where each script gets a thread of its own.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_long_script_on_a_thread_of_its_own_is_killed_too() {
    busy_and_killed().await;
}

/// A script that has written is not killed: it ends by itself, and what it
/// wrote is there and in the journal. One that only read can catch the kill
/// once, and is then stopped at its next line.
#[test]
fn a_script_that_wrote_cannot_be_killed_and_a_kill_can_be_caught() {
    on_the_servers_runtime(async {
        let dir = TempDir::new("unkillable");
        let server = Server::start(Some(dir.path())).await;
        server.engine.set_script_time_limit(Duration::from_millis(200));
        let mut script = Client::connect(server.addr).await;
        let mut other = Client::connect(server.addr).await;

        let body = format!("redis.call('SET', KEYS[1], 'written') {} return 'done'", spin(3.0));
        script.send(&["EVAL", &body, "1", "sk:w"]).await;
        tokio::time::sleep(Duration::from_millis(50)).await;
        assert_eq!(other.soon("GET sk:w").await, error(BUSY));
        assert_eq!(other.soon("SCRIPT KILL").await, error(UNKILLABLE));
        assert_eq!(other.soon("SCRIPT KILL").await, error(UNKILLABLE));
        assert_eq!(other.soon("PING").await, error(BUSY));
        assert_eq!(script.read().await, bulk("done"));
        assert_eq!(other.run("GET sk:w").await, bulk("written"));
        assert_eq!(other.run("SCRIPT KILL").await, error(NOT_BUSY));

        // Caught by `pcall`: the script goes on to the end of its line.
        let body = format!("local ok, e = pcall(function() {} end) return {{tostring(ok), tostring(e)}}", spin(20.0));
        script.send(&["EVAL_RO", &body, "0"]).await;
        tokio::time::sleep(Duration::from_millis(50)).await;
        assert_eq!(other.soon("PING").await, error(BUSY));
        assert_eq!(other.soon("SCRIPT KILL").await, Resp::ok());
        assert_eq!(strings(&script.read().await), ["false", "ERR Script killed by user with SCRIPT KILL..."]);

        // Caught, and then the script comes to another line: stopped there,
        // before the command of that line runs.
        let body = format!(
            "local ok = pcall(function() {} end)\nredis.call('SET', KEYS[1], 'after the kill')\nreturn 'not reached'",
            spin(20.0)
        );
        script.send(&["EVAL", &body, "1", "sk:after"]).await;
        tokio::time::sleep(Duration::from_millis(50)).await;
        assert_eq!(other.soon("PING").await, error(BUSY));
        assert_eq!(other.soon("SCRIPT KILL").await, Resp::ok());
        let reply = text(&script.read().await);
        assert!(reply.starts_with("ERR Script killed by user with SCRIPT KILL... script: "), "{reply}");
        assert!(reply.ends_with(", on @user_script:2."), "{reply}");
        assert_eq!(other.run("EXISTS sk:after").await, Resp::Integer(0));

        let (engine, journal) = server.stop().await;
        replay_matches(dir.path(), engine, journal.unwrap());
    });
}

/// A function that runs past the time limit: what the other connections
/// are told, `FUNCTION STATS`, which says what runs, and `FUNCTION KILL`.
/// Every reply here is the one Redis 8.12.2 gave to the same command at the
/// same point (but for the time the function has run).
#[test]
fn a_long_function_makes_the_server_busy_until_it_is_killed() {
    on_the_servers_runtime(async {
        let dir = TempDir::new("function");
        let server = Server::start(Some(dir.path())).await;
        server.engine.set_script_time_limit(Duration::from_millis(300));
        let mut caller = Client::connect(server.addr).await;
        let mut other = Client::connect(server.addr).await;
        let library = "#!lua name=busylib\n\
            local function spin(seconds) local s = os.clock() local i = 0 \
            while os.clock() - s < seconds and i < 400000000 do i = i + 1 end return 'done' end\n\
            redis.register_function('busy_loop', function(keys, args) return spin(tonumber(args[1])) end)\n\
            redis.register_function('busy_write', function(keys, args) redis.call('SET', keys[1], '1') \
            return spin(tonumber(args[1])) end)\n\
            redis.register_function('caught', function(keys, args) local ok, e = pcall(spin, tonumber(args[1])) \
            return {tostring(ok), e} end)";
        assert_eq!(other.call(&["FUNCTION", "LOAD", library]).await, bulk("busylib"));
        assert_eq!(other.run("FUNCTION KILL").await, error(NOT_BUSY));
        let idle = other.run("FUNCTION STATS").await;
        let Resp::Array(stats) = &idle else { panic!("{idle:?}") };
        assert_eq!(stats[..3], [bulk("running_script"), Resp::Null, bulk("engines")]);

        let started = Instant::now();
        caller.send(&["FCALL", "busy_loop", "0", "20"]).await;
        tokio::time::sleep(Duration::from_millis(50)).await;
        assert_eq!(other.soon("PING").await, error(BUSY_FUNCTION));
        assert!(started.elapsed() >= Duration::from_millis(290), "told busy after {:?}", started.elapsed());
        for line in ["GET k", "SCRIPT KILL", "FUNCTION LIST", "FUNCTION DUMP", "FUNCTION FLUSH", "FCALL busy_loop 0 0"] {
            assert_eq!(other.soon(line).await, error(BUSY_FUNCTION), "{line}");
        }
        assert_eq!(other.call(&["EVAL", "return 1", "0"]).await, error(BUSY_FUNCTION));
        assert_eq!(
            other.soon("FUNCTION KILL x").await,
            error("ERR wrong number of arguments for 'function|kill' command")
        );
        // What runs, the command that called it, and for how long.
        let stats = other.soon("FUNCTION STATS").await;
        let Resp::Array(fields) = &stats else { panic!("{stats:?}") };
        assert_eq!(fields[0], bulk("running_script"));
        let Resp::Array(running) = &fields[1] else { panic!("{stats:?}") };
        assert_eq!(running[..2], [bulk("name"), bulk("busy_loop")]);
        assert_eq!(running[2], bulk("command"));
        assert_eq!(strings(&running[3]), ["FCALL", "busy_loop", "0", "20"]);
        assert_eq!(running[4], bulk("duration_ms"));
        assert!((300..15_000).contains(&integer(&running[5])), "{stats:?}");
        assert_eq!(fields[2], bulk("engines"));
        let Resp::Array(engines) = &fields[3] else { panic!("{stats:?}") };
        assert_eq!(engines[0], bulk("LUA"));
        assert_eq!(
            engines[1],
            Resp::Array(vec![bulk("libraries_count"), Resp::Integer(1), bulk("functions_count"), Resp::Integer(3)])
        );

        assert_eq!(other.soon("FUNCTION KILL").await, Resp::ok());
        assert_eq!(
            text(&caller.read().await),
            "ERR Script killed by user with SCRIPT KILL... script: busy_loop, on @user_function:2."
        );
        assert!(started.elapsed() < Duration::from_secs(15), "the function was not stopped");
        assert_eq!(other.run("FUNCTION KILL").await, error(NOT_BUSY));
        assert_eq!(other.run("PING").await, Resp::simple("PONG"));
        assert_eq!(other.run("FUNCTION STATS").await, idle);

        // One that wrote is left to finish, whoever asks.
        caller.send(&["FCALL", "busy_write", "1", "fk:w", "3"]).await;
        tokio::time::sleep(Duration::from_millis(50)).await;
        assert_eq!(other.soon("GET fk:w").await, error(BUSY_FUNCTION));
        assert_eq!(other.soon("FUNCTION KILL").await, error(UNKILLABLE));
        assert_eq!(other.soon("SCRIPT KILL").await, error(UNKILLABLE));
        let stats = other.soon("FUNCTION STATS").await;
        let Resp::Array(fields) = &stats else { panic!("{stats:?}") };
        let Resp::Array(running) = &fields[1] else { panic!("{stats:?}") };
        assert_eq!(strings(&running[3]), ["FCALL", "busy_write", "1", "fk:w", "3"]);
        assert_eq!(caller.read().await, bulk("done"));
        assert_eq!(other.run("GET fk:w").await, bulk("1"));

        // A kill can be caught, as a script's.
        caller.send(&["FCALL", "caught", "0", "20"]).await;
        tokio::time::sleep(Duration::from_millis(50)).await;
        assert_eq!(other.soon("PING").await, error(BUSY_FUNCTION));
        assert_eq!(other.soon("FUNCTION KILL").await, Resp::ok());
        assert_eq!(strings(&caller.read().await), ["false", "ERR Script killed by user with SCRIPT KILL..."]);

        // The other kind of script is not this command's to kill, nor to
        // tell of.
        caller.send(&["EVAL", &format!("{} return 'done'", spin(20.0)), "0"]).await;
        tokio::time::sleep(Duration::from_millis(50)).await;
        assert_eq!(other.soon("PING").await, error(BUSY));
        assert_eq!(other.soon("FUNCTION KILL").await, error(BUSY));
        assert_eq!(other.soon("FUNCTION STATS").await, error(BUSY));
        assert_eq!(other.soon("SCRIPT KILL").await, Resp::ok());
        assert!(text(&caller.read().await).starts_with("ERR Script killed by user with SCRIPT KILL..."));

        let (engine, journal) = server.stop().await;
        replay_matches(dir.path(), engine, journal.unwrap());
    });
}

/// While a script runs, the connections that need what it holds wait, and
/// nothing else does: a blocked client whose time is up, a watcher that
/// hangs up, a command sent as the script started. The server goes on
/// answering the others, and every one of them is done with once the script
/// ends.
#[test]
fn those_who_wait_for_a_long_script_do_not_stop_the_server() {
    on_the_servers_runtime(async {
        let server = Server::start(None).await;
        server.engine.set_script_time_limit(Duration::from_millis(200));
        let mut script = Client::connect(server.addr).await;
        let mut other = Client::connect(server.addr).await;
        let mut blocked = Vec::new();
        for n in 0..8 {
            let mut waiter = Client::connect(server.addr).await;
            waiter.send(&["BLPOP", &format!("sw:q{n}"), "0.3"]).await;
            blocked.push(waiter);
        }
        let mut watchers = Vec::new();
        for n in 0..8 {
            let mut watcher = Client::connect(server.addr).await;
            assert_eq!(watcher.run(&format!("WATCH sw:k{n} sw:q{n}")).await, Resp::ok());
            watchers.push(watcher);
        }
        tokio::time::sleep(Duration::from_millis(20)).await;

        let started = Instant::now();
        script.send(&["EVAL", &format!("{} return redis.call('RPUSH', 'sw:q0', 'late')", spin(20.0)), "0"]).await;
        // Sent as the script starts: these wait for it, or are told busy.
        let mut early = Vec::new();
        for n in 0..8 {
            let mut client = Client::connect(server.addr).await;
            client.send(&["INCR", &format!("sw:n{n}")]).await;
            early.push(client);
        }
        // The watchers hang up, and the blocked clients' time runs out,
        // while the script holds their keys.
        drop(watchers);
        tokio::time::sleep(Duration::from_millis(400)).await;
        for _ in 0..20 {
            let asked = Instant::now();
            assert_eq!(other.soon("PING").await, error(BUSY));
            assert!(asked.elapsed() < Duration::from_millis(500), "PING took {:?}", asked.elapsed());
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
        assert_eq!(other.soon("SCRIPT KILL").await, Resp::ok());

        let reply = script.read().await;
        assert!(text(&reply).starts_with("ERR Script killed by user"), "{reply:?}");
        assert!(started.elapsed() < Duration::from_secs(15));
        for waiter in &mut blocked {
            let reply = tokio::time::timeout(Duration::from_secs(5), waiter.read()).await.expect("a waiter is stuck");
            assert_eq!(reply, Resp::NullArray);
        }
        for client in &mut early {
            let reply = tokio::time::timeout(Duration::from_secs(5), client.read()).await.expect("a command is stuck");
            assert!(reply == Resp::Integer(1) || reply == error(BUSY), "{reply:?}");
        }
        assert_eq!(other.run("PING").await, Resp::simple("PONG"));
        assert_eq!(other.run("EXISTS sw:q0").await, Resp::Integer(0));
        server.stop().await;
    });
}

// ---------------------------------------------------------------------------
// The stress run
// ---------------------------------------------------------------------------

const ACCOUNTS: usize = 8;
const OPENING: i64 = 1000;
const QUEUES: [&str; 3] = ["ss:q0", "ss:q1", "ss:q2"];
const RUN_FOR: Duration = Duration::from_secs(11);

/// Move `ARGV[1]` from one account to another, if the first has it.
const TRANSFER: &str = "local have = tonumber(redis.call('GET', KEYS[1])) local n = tonumber(ARGV[1]) \
                        if have < n then return 0 end \
                        redis.call('DECRBY', KEYS[1], n) redis.call('INCRBY', KEYS[2], n) return 1";
/// The same, by the names of keys the script was not told of.
const TRANSFER_UNDECLARED: &str = "local from, to = 'ss:acct:' .. ARGV[2], 'ss:acct:' .. ARGV[3] \
                                   local have = tonumber(redis.call('GET', from)) local n = tonumber(ARGV[1]) \
                                   if have < n then return 0 end \
                                   redis.call('DECRBY', from, n) redis.call('INCRBY', to, n) return 1";
/// A transfer that fails once it is made: it stays made.
const TRANSFER_THEN_FAIL: &str = "redis.call('DECRBY', KEYS[1], ARGV[1]) redis.call('INCRBY', KEYS[2], ARGV[1]) \
                                  redis.call('INCR', 'ss:failed') error('after the transfer') \
                                  redis.call('INCR', 'ss:never')";
const TOTAL: &str = "local sum = 0 for i = 0, 7 do sum = sum + redis.call('GET', 'ss:acct:' .. i) end return sum";
/// The same number written in two databases, and read from both.
const BOTH_DATABASES: &str = "redis.call('SELECT', 1) local a = redis.call('INCR', 'ss:twin') \
                              redis.call('SELECT', 2) local b = redis.call('INCR', 'ss:twin') return {a, b}";
const READ_BOTH: &str = "redis.call('SELECT', 1) local a = redis.call('GET', 'ss:twin') \
                         redis.call('SELECT', 2) local b = redis.call('GET', 'ss:twin') return {a, b}";
/// Two keys that always hold the same value.
const PAIR: &str = "redis.call('SET', 'ss:pair:a', ARGV[1]) redis.call('SET', 'ss:pair:b', ARGV[1]) return 1";
/// Push to two queues and count what was pushed.
const PRODUCE: &str = "redis.call('RPUSH', KEYS[1], ARGV[1]) redis.call('LPUSH', KEYS[2], ARGV[2]) \
                       return redis.call('INCRBY', 'ss:produced', 2)";
/// Take from a queue without waiting (a blocking command does not wait in
/// a script).
const CONSUME: &str = "local got = redis.call('BLPOP', KEYS[1], KEYS[2], 0) if got then return got[2] end return false";

/// The transfers again, as functions the server keeps. `round` is the
/// number of times the library has been loaded, which changes nothing in
/// what its functions do.
fn bank(round: u64) -> String {
    format!(
        "#!lua name=bank\n-- loaded {round} times\n\
         redis.register_function('transfer', function(keys, args) \
         local have = tonumber(redis.call('GET', keys[1])) local n = tonumber(args[1]) \
         if have < n then return 0 end \
         redis.call('DECRBY', keys[1], n) redis.call('INCRBY', keys[2], n) return 1 end)\n\
         redis.register_function('transfer_then_fail', function(keys, args) \
         redis.call('DECRBY', keys[1], args[1]) redis.call('INCRBY', keys[2], args[1]) \
         redis.call('INCR', 'ss:failed') error('after the transfer') redis.call('INCR', 'ss:never') end)\n\
         redis.register_function{{function_name='total', callback=function() local sum = 0 \
         for i = 0, 7 do sum = sum + redis.call('GET', 'ss:acct:' .. i) end return sum end, flags={{'no-writes'}}}}"
    )
}

#[derive(Default)]
struct Shared {
    draining: AtomicBool,
    produced: Mutex<Vec<String>>,
    scripts: AtomicU64,
    transactions: AtomicU64,
    aborted: AtomicU64,
    failed: AtomicU64,
    twins: AtomicU64,
    checks: AtomicU64,
    served: AtomicU64,
    called: AtomicU64,
    loaded: AtomicU64,
}

fn account(n: usize) -> String {
    format!("ss:acct:{n}")
}

fn two_accounts(rng: &mut StdRng) -> (usize, usize) {
    let from = rng.random_range(0..ACCOUNTS);
    let to = (from + rng.random_range(1..ACCOUNTS)) % ACCOUNTS;
    (from, to)
}

/// Transfers between the accounts by every means there is: a script with
/// its keys declared and one without, a script that fails after it wrote, a
/// transaction, a transaction with a script in it, and a transaction that
/// reads first and relies on `WATCH`.
async fn teller(addr: SocketAddr, shared: Arc<Shared>, number: usize) {
    let mut rng = StdRng::seed_from_u64(100 + number as u64);
    let mut client = Client::connect(addr).await;
    while !shared.draining.load(Ordering::Relaxed) {
        let (from, to) = two_accounts(&mut rng);
        let (from_key, to_key) = (account(from), account(to));
        let amount = rng.random_range(1..40).to_string();
        match rng.random_range(0..13) {
            0..=2 => {
                let reply = client.eval(TRANSFER, &[&from_key, &to_key], &[&amount]).await;
                assert!(matches!(reply, Resp::Integer(0 | 1)), "{reply:?}");
                shared.scripts.fetch_add(1, Ordering::Relaxed);
            }
            // The same by a function, by one that fails after it wrote, and
            // in a transaction that also asks a function for the total.
            10 => {
                let reply = client.call(&["FCALL", "transfer", "2", &from_key, &to_key, &amount]).await;
                assert!(matches!(reply, Resp::Integer(0 | 1)), "{reply:?}");
                shared.called.fetch_add(1, Ordering::Relaxed);
            }
            11 => {
                let reply = client.call(&["FCALL", "transfer_then_fail", "2", &from_key, &to_key, "1"]).await;
                assert!(text(&reply).starts_with("ERR user_function:4: after the transfer"), "{reply:?}");
                shared.failed.fetch_add(1, Ordering::Relaxed);
            }
            12 => {
                client.run("MULTI").await;
                client.run(&format!("DECRBY {from_key} 2")).await;
                client.call(&["FCALL", "transfer", "2", &to_key, &from_key, &amount]).await;
                client.run(&format!("INCRBY {to_key} 2")).await;
                client.run("FCALL_RO total 0").await;
                // Now and then the library is loaded over itself, between
                // two calls of its functions.
                let reload = rng.random_range(0..20) == 0;
                if reload {
                    let round = shared.loaded.fetch_add(1, Ordering::Relaxed) + 1;
                    client.call(&["FUNCTION", "LOAD", "REPLACE", &bank(round)]).await;
                    client.run("FCALL total 0").await;
                }
                let reply = client.run("EXEC").await;
                let Resp::Array(replies) = &reply else { panic!("{reply:?}") };
                assert_eq!(replies.len(), if reload { 6 } else { 4 }, "{reply:?}");
                assert_eq!(replies[3], Resp::Integer(ACCOUNTS as i64 * OPENING), "{reply:?}");
                if reload {
                    assert_eq!(replies[4], bulk("bank"), "{reply:?}");
                    assert_eq!(replies[5], Resp::Integer(ACCOUNTS as i64 * OPENING), "{reply:?}");
                }
                shared.transactions.fetch_add(1, Ordering::Relaxed);
                shared.called.fetch_add(1, Ordering::Relaxed);
            }
            3 => {
                let (from, to) = (from.to_string(), to.to_string());
                let reply = client.eval(TRANSFER_UNDECLARED, &[], &[&amount, &from, &to]).await;
                assert!(matches!(reply, Resp::Integer(0 | 1)), "{reply:?}");
                shared.scripts.fetch_add(1, Ordering::Relaxed);
            }
            4 => {
                let reply = client.eval(TRANSFER_THEN_FAIL, &[&from_key, &to_key], &["1"]).await;
                assert!(text(&reply).starts_with("ERR user_script:1: after the transfer"), "{reply:?}");
                shared.failed.fetch_add(1, Ordering::Relaxed);
            }
            5 => {
                client.run("MULTI").await;
                client.run(&format!("DECRBY {from_key} 1")).await;
                client.run(&format!("INCRBY {to_key} 1")).await;
                let reply = client.run("EXEC").await;
                assert!(matches!(&reply, Resp::Array(replies) if replies.len() == 2), "{reply:?}");
                shared.transactions.fetch_add(1, Ordering::Relaxed);
            }
            6 => {
                // A script and plain commands in one transaction.
                client.run("MULTI").await;
                client.run(&format!("DECRBY {from_key} 2")).await;
                let queued = client.eval(TRANSFER, &[&to_key, &from_key], &[&amount]).await;
                assert_eq!(text(&queued), "QUEUED");
                client.run(&format!("INCRBY {to_key} 2")).await;
                client.call(&["EVAL", TOTAL, "0"]).await;
                let reply = client.run("EXEC").await;
                let Resp::Array(replies) = &reply else { panic!("{reply:?}") };
                assert_eq!(replies.len(), 4, "{reply:?}");
                assert_eq!(replies[3], Resp::Integer(ACCOUNTS as i64 * OPENING), "{reply:?}");
                shared.transactions.fetch_add(1, Ordering::Relaxed);
            }
            _ => {
                // Read, then write what was read: sound only if a write by
                // anybody else in between, a script's included, spoils the
                // EXEC.
                client.run(&format!("WATCH {from_key} {to_key}")).await;
                let have = integer(&client.run(&format!("GET {from_key}")).await);
                let other = integer(&client.run(&format!("GET {to_key}")).await);
                if rng.random_range(0..3) == 0 {
                    tokio::time::sleep(Duration::from_micros(rng.random_range(20..400))).await;
                }
                client.run("MULTI").await;
                client.run(&format!("SET {from_key} {}", have - 3)).await;
                client.run(&format!("SET {to_key} {}", other + 3)).await;
                match client.run("EXEC").await {
                    Resp::Array(replies) => {
                        assert_eq!(replies.len(), 2);
                        shared.transactions.fetch_add(1, Ordering::Relaxed);
                    }
                    Resp::NullArray | Resp::Null => {
                        shared.aborted.fetch_add(1, Ordering::Relaxed);
                    }
                    other => panic!("EXEC gave {other:?}"),
                }
            }
        }
    }
}

/// Look at what the tellers keep true, by a script, by a transaction and by
/// one plain command, and fail at the first look that finds it broken.
async fn auditor(addr: SocketAddr, shared: Arc<Shared>, number: usize) {
    let mut rng = StdRng::seed_from_u64(200 + number as u64);
    let mut client = Client::connect(addr).await;
    let accounts: Vec<String> = (0..ACCOUNTS).map(account).collect();
    let all = accounts.join(" ");
    let expected = ACCOUNTS as i64 * OPENING;
    while !shared.draining.load(Ordering::Relaxed) {
        match rng.random_range(0..6) {
            0 => assert_eq!(client.call(&["EVAL", TOTAL, "0"]).await, Resp::Integer(expected)),
            1 => assert_eq!(client.call(&["EVAL_RO", TOTAL, "0"]).await, Resp::Integer(expected)),
            2 => {
                let reply = client.run(&format!("MGET {all}")).await;
                let Resp::Array(values) = &reply else { panic!("{reply:?}") };
                assert_eq!(values.iter().map(integer).sum::<i64>(), expected, "{reply:?}");
            }
            3 => {
                client.run("MULTI").await;
                for key in &accounts {
                    client.run(&format!("GET {key}")).await;
                }
                let reply = client.run("EXEC").await;
                let Resp::Array(values) = &reply else { panic!("{reply:?}") };
                assert_eq!(values.iter().map(integer).sum::<i64>(), expected, "{reply:?}");
            }
            4 => {
                let reply = client.run("MGET ss:pair:a ss:pair:b").await;
                let Resp::Array(values) = &reply else { panic!("{reply:?}") };
                assert_eq!(values[0], values[1], "a script's two writes were seen apart");
            }
            _ => {
                let reply = client.call(&["EVAL", READ_BOTH, "0"]).await;
                let Resp::Array(values) = &reply else { panic!("{reply:?}") };
                assert_eq!(values[0], values[1], "a script's writes in two databases were seen apart");
            }
        }
        shared.checks.fetch_add(1, Ordering::Relaxed);
    }
}

/// Write the pair and the twins, and plain keys of its own, which nothing
/// else touches and no script may lose a write to.
async fn writer(addr: SocketAddr, shared: Arc<Shared>, number: usize) -> u64 {
    let mut rng = StdRng::seed_from_u64(300 + number as u64);
    let mut client = Client::connect(addr).await;
    let mine = format!("ss:plain:{number}");
    let mut written = 0;
    while !shared.draining.load(Ordering::Relaxed) {
        match rng.random_range(0..6) {
            0 => {
                let value = rng.random_range(0..1_000_000).to_string();
                assert_eq!(client.eval(PAIR, &[], &[&value]).await, Resp::Integer(1));
            }
            1 => {
                let reply = client.call(&["EVAL", BOTH_DATABASES, "0"]).await;
                let Resp::Array(values) = &reply else { panic!("{reply:?}") };
                assert_eq!(values[0], values[1], "{reply:?}");
                shared.twins.fetch_add(1, Ordering::Relaxed);
            }
            _ => {
                written += 1;
                assert_eq!(client.run(&format!("INCR {mine}")).await, Resp::Integer(written as i64));
            }
        }
    }
    written
}

/// Push unique values to the queues: by a script that pushes two, by a
/// transaction with such a script in it, and plainly.
async fn producer(addr: SocketAddr, shared: Arc<Shared>, number: usize) {
    let mut rng = StdRng::seed_from_u64(400 + number as u64);
    let mut client = Client::connect(addr).await;
    let mut next = 0u64;
    let mut value = || {
        next += 1;
        format!("v{number}-{next}")
    };
    while !shared.draining.load(Ordering::Relaxed) {
        let (first, second) = (value(), value());
        let one = QUEUES[rng.random_range(0..QUEUES.len())];
        let two = QUEUES[rng.random_range(0..QUEUES.len())];
        match rng.random_range(0..4) {
            0 | 1 => {
                let reply = client.eval(PRODUCE, &[one, two], &[&first, &second]).await;
                assert!(matches!(reply, Resp::Integer(_)), "{reply:?}");
            }
            2 => {
                client.run("MULTI").await;
                client.eval(PRODUCE, &[one, two], &[&first, &second]).await;
                client.run("INCR ss:in-transactions").await;
                let reply = client.run("EXEC").await;
                assert!(matches!(&reply, Resp::Array(replies) if replies.len() == 2), "{reply:?}");
            }
            _ => {
                client.run(&format!("RPUSH {one} {first}")).await;
                client.run(&format!("RPUSH {two} {second}")).await;
                client.run("INCRBY ss:produced 2").await;
            }
        }
        shared.produced.lock().unwrap().extend([first, second]);
        if rng.random_range(0..3) == 0 {
            tokio::time::sleep(Duration::from_micros(rng.random_range(50..500))).await;
        }
    }
}

/// Take from the queues: blocked on several of them, or by a script.
async fn consumer(addr: SocketAddr, shared: Arc<Shared>, number: usize) -> Vec<String> {
    let mut rng = StdRng::seed_from_u64(500 + number as u64);
    let mut client = Client::connect(addr).await;
    let mut got = Vec::new();
    let mut queues = QUEUES;
    loop {
        let draining = shared.draining.load(Ordering::Relaxed);
        queues.rotate_left(rng.random_range(0..3));
        let reply = if rng.random_range(0..4) == 0 {
            match client.eval(CONSUME, &[queues[0], queues[1]], &[]).await {
                Resp::Bulk(value) => Some(String::from_utf8_lossy(&value).into_owned()),
                Resp::Null => None,
                other => panic!("{other:?}"),
            }
        } else {
            let timeout = if draining { "0.02" } else { ["0", "0.002", "0.05"][rng.random_range(0..3)] };
            // One that waits for ever is woken by the push that ends the run.
            let line = format!("BLPOP {} {timeout}", queues.join(" "));
            match client.run(&line).await {
                Resp::Array(parts) => Some(text(&parts[1])),
                Resp::NullArray => None,
                other => panic!("{other:?}"),
            }
        };
        match reply {
            Some(value) if value == "stop" => return got,
            Some(value) => {
                shared.served.fetch_add(1, Ordering::Relaxed);
                got.push(value);
            }
            None if draining => {
                let mut empty = true;
                for queue in QUEUES {
                    empty &= client.run(&format!("LLEN {queue}")).await == Resp::Integer(0);
                }
                if empty {
                    return got;
                }
            }
            None => {}
        }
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

/// Scripts, transactions, plain writers and blocked clients on the same
/// keys for eleven seconds, on a journaled server.
///
/// * The accounts always add up, whoever looks and however: no look ever
///   falls between the two writes of a script or of a transaction, and no
///   `EXEC` goes through after a script wrote a key it watched (the money
///   that would make or lose shows in the sum).
/// * What a script writes to two keys, or in two databases, is never seen
///   half written.
/// * A script that fails after writing has written, every time.
/// * Every value a script or anybody pushed was handed to exactly one
///   consumer, and nobody is left waiting.
/// * `PING` on a connection of its own stays fast throughout.
/// * The journal replays to the same store.
#[test]
fn scripts_transactions_and_blocked_clients_keep_what_is_atomic_whole() {
    on_the_servers_runtime(async {
        let dir = TempDir::new("stress");
        let server = Server::start(Some(dir.path())).await;
        let addr = server.addr;
        let shared = Arc::new(Shared::default());
        let done = Arc::new(AtomicBool::new(false));
        let mut main = Client::connect(addr).await;
        for n in 0..ACCOUNTS {
            assert_eq!(main.run(&format!("SET {} {OPENING}", account(n))).await, Resp::ok());
        }
        main.eval(PAIR, &[], &["0"]).await;
        main.call(&["EVAL", BOTH_DATABASES, "0"]).await;
        assert_eq!(main.call(&["FUNCTION", "LOAD", &bank(0)]).await, bulk("bank"));

        let whole = async {
            let pinging = tokio::spawn(pinger(addr, Arc::clone(&done)));
            let tellers: Vec<_> = (0..8).map(|n| tokio::spawn(teller(addr, Arc::clone(&shared), n))).collect();
            let auditors: Vec<_> = (0..4).map(|n| tokio::spawn(auditor(addr, Arc::clone(&shared), n))).collect();
            let writers: Vec<_> = (0..4).map(|n| tokio::spawn(writer(addr, Arc::clone(&shared), n))).collect();
            let producers: Vec<_> = (0..4).map(|n| tokio::spawn(producer(addr, Arc::clone(&shared), n))).collect();
            let consumers: Vec<_> = (0..8).map(|n| tokio::spawn(consumer(addr, Arc::clone(&shared), n))).collect();

            tokio::time::sleep(RUN_FOR).await;
            shared.draining.store(true, Ordering::Relaxed);
            for task in tellers.into_iter().chain(auditors).chain(producers) {
                task.await.unwrap();
            }
            let mut written = Vec::new();
            for writer in writers {
                written.push(writer.await.unwrap());
            }
            // Those who wait for ever are woken by a script, one each.
            let mut waker = Client::connect(addr).await;
            let mut got = Vec::new();
            let mut left = consumers;
            while !left.is_empty() {
                tokio::time::sleep(Duration::from_millis(50)).await;
                let (finished, waiting): (Vec<_>, Vec<_>) = left.into_iter().partition(|task| task.is_finished());
                for task in finished {
                    got.extend(task.await.unwrap());
                }
                left = waiting;
                if !left.is_empty() {
                    // Only once the queues are empty, so that no value is
                    // left behind a "stop".
                    let mut empty = true;
                    for queue in QUEUES {
                        empty &= waker.run(&format!("LLEN {queue}")).await == Resp::Integer(0);
                    }
                    if empty {
                        waker.eval("return redis.call('RPUSH', KEYS[1], 'stop')", &[QUEUES[0]], &[]).await;
                    }
                }
            }
            done.store(true, Ordering::Relaxed);
            (got, written, pinging.await.unwrap())
        };
        let (mut got, written, mut pings) = tokio::time::timeout(Duration::from_secs(90), whole)
            .await
            .expect("somebody was left waiting: the run did not end");

        // A "stop" nobody needed may be left; nothing else is.
        for queue in QUEUES {
            let rest = strings(&main.run(&format!("LRANGE {queue} 0 -1")).await);
            assert!(rest.iter().all(|value| value == "stop"), "{queue} still holds {rest:?}");
            main.run(&format!("DEL {queue}")).await;
        }
        let mut produced = std::mem::take(&mut *shared.produced.lock().unwrap());
        got.sort();
        produced.sort();
        if let Some(pair) = got.windows(2).find(|pair| pair[0] == pair[1]) {
            panic!("{} was handed out twice", pair[0]);
        }
        assert_eq!(got.len(), produced.len(), "values handed out, of those pushed");
        assert_eq!(got, produced);
        assert_eq!(integer(&main.run("GET ss:produced").await), produced.len() as i64);

        let load = |count: &AtomicU64| count.load(Ordering::Relaxed);
        assert_eq!(main.call(&["EVAL", TOTAL, "0"]).await, Resp::Integer(ACCOUNTS as i64 * OPENING));
        assert_eq!(main.run("FCALL_RO total 0").await, Resp::Integer(ACCOUNTS as i64 * OPENING));
        // The library is one of those that were loaded over the first.
        let listed = format!("{:?}", main.run("FUNCTION LIST WITHCODE").await);
        let round = listed.split("loaded ").nth(1).and_then(|rest| rest.split(' ').next()).and_then(|n| n.parse().ok());
        assert!(round.is_some_and(|round: u64| (1..=load(&shared.loaded)).contains(&round)), "{listed}");
        assert_eq!(integer(&main.run("GET ss:failed").await), load(&shared.failed) as i64);
        assert_eq!(main.run("EXISTS ss:never").await, Resp::Integer(0));
        for (number, written) in written.iter().enumerate() {
            assert_eq!(integer(&main.run(&format!("GET ss:plain:{number}")).await), *written as i64);
        }
        let twins = strings(&main.call(&["EVAL", READ_BOTH, "0"]).await);
        assert_eq!(twins, [(load(&shared.twins) + 1).to_string(), (load(&shared.twins) + 1).to_string()]);
        assert_eq!(main.run("EXISTS ss:twin").await, Resp::Integer(0), "the twins are in databases 1 and 2");

        pings.sort_unstable();
        let at = |part: f64| pings[((pings.len() - 1) as f64 * part) as usize];
        println!(
            "script stress: {} scripted transfers, {} by a function, {} loads of the library, \
             {} that failed after writing, {} transactions, {} EXECs \
             spoiled by a watched key; {} looks at the invariants; {} values through the queues; \
             {} pings: p50 {} us, p99 {} us, p99.9 {} us, max {} us",
            load(&shared.scripts),
            load(&shared.called),
            load(&shared.loaded),
            load(&shared.failed),
            load(&shared.transactions),
            load(&shared.aborted),
            load(&shared.checks),
            load(&shared.served),
            pings.len(),
            at(0.5),
            at(0.99),
            at(0.999),
            at(1.0),
        );
        assert!(load(&shared.scripts) > 1000 && load(&shared.transactions) > 500, "too little ran");
        assert!(load(&shared.called) > 500 && load(&shared.loaded) > 5, "too few functions ran");
        assert!(load(&shared.failed) > 100 && load(&shared.checks) > 1000 && load(&shared.served) > 500);
        assert!(load(&shared.aborted) > 0, "no EXEC was ever spoiled: the watched keys were never contended");
        // Loose enough for a busy machine; a server held up by its scripts
        // would be far beyond both.
        assert!(at(0.99) < 50_000, "p99 of PING was {} us", at(0.99));
        assert!(at(1.0) < 1_000_000, "the slowest PING took {} us", at(1.0));

        drop(main);
        let (engine, journal) = server.stop().await;
        replay_matches(dir.path(), engine, journal.unwrap());
    });
}

/// What it costs to give each script a thread of its own, against running
/// it on a thread that has the stack for it: the reason the server's own
/// threads are made with that stack. Prints, checks nothing.
///
/// `cargo test --release --test scripts -- --ignored --nocapture where_a_script_runs`
#[test]
#[ignore = "a measurement"]
fn where_a_script_runs() {
    const SCRIPTS: usize = 200_000;
    let run = |label: &str| {
        let engine = Engine::new(Store::new(64));
        let args =
            [Bytes::from("EVAL"), Bytes::from("return redis.call('GET', KEYS[1])"), Bytes::from("1"), Bytes::from("k")];
        engine.execute(&[Bytes::from("SET"), Bytes::from("k"), Bytes::from("v")]);
        for _ in 0..1_000 {
            engine.execute(&args);
        }
        let started = Instant::now();
        for _ in 0..SCRIPTS {
            assert_eq!(engine.execute(&args), bulk("v"));
        }
        let each = started.elapsed().as_nanos() as f64 / SCRIPTS as f64;
        println!("{label}: {each:.0} ns a script");
    };
    // This thread has not said that it has the stack: a thread per script.
    run("a thread made for each script");
    std::thread::Builder::new()
        .stack_size(scripting::THREAD_STACK)
        .spawn(move || {
            scripting::this_thread_runs_scripts();
            run("on the calling thread          ");
        })
        .unwrap()
        .join()
        .unwrap();
}
