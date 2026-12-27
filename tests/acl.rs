//! Users over the wire: a password asked for at startup, the ACL file
//! across a restart, and what the security log keeps. (What each rule and
//! each refusal says, word for word, is `tests/compat/acl.txt`'s to check
//! against the reference.)

use bytes::{Buf, BytesMut};
use cachyon::engine::Engine;
use cachyon::resp::{parse, ParseError, Resp};
use cachyon::server;
use cachyon::store::Store;
use std::net::SocketAddr;
use std::path::PathBuf;
use std::sync::Arc;
use std::time::Duration;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream};
use tokio::sync::oneshot;
use tokio::task::JoinHandle;

struct Client {
    socket: TcpStream,
    buffer: BytesMut,
}

impl Client {
    async fn connect(addr: SocketAddr) -> Client {
        Client { socket: TcpStream::connect(addr).await.unwrap(), buffer: BytesMut::new() }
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
                Err(error) => panic!("bad reply: {error:?}"),
            }
            if self.socket.read_buf(&mut self.buffer).await.unwrap() == 0 {
                return None;
            }
        }
    }

    async fn run(&mut self, line: &str) -> Resp {
        let wire = Resp::bulk_array(line.split_whitespace().map(str::to_owned)).to_bytes();
        self.socket.write_all(&wire).await.unwrap();
        self.read().await.expect("connection closed")
    }

    /// The reply to `line`, which must be an error: its text.
    async fn error(&mut self, line: &str) -> String {
        match self.run(line).await {
            Resp::Error(message) => String::from_utf8_lossy(&message).into_owned(),
            other => panic!("{line}: expected an error, got {other:?}"),
        }
    }
}

struct Server {
    addr: SocketAddr,
    stop: oneshot::Sender<()>,
    task: JoinHandle<()>,
}

impl Server {
    async fn start(options: server::Options) -> Server {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let engine = Arc::new(Engine::new(Store::new(4)));
        let (stop, stopped) = oneshot::channel::<()>();
        let task = tokio::spawn(async move {
            let shutdown = async {
                let _ = stopped.await;
            };
            server::serve_until(listener, engine, options, shutdown).await.unwrap();
        });
        Server { addr, stop, task }
    }

    async fn stop(self) {
        let _ = self.stop.send(());
        self.task.await.unwrap();
    }
}

fn options() -> server::Options {
    server::Options { shutdown_grace: Duration::from_secs(2), ..server::Options::default() }
}

/// A file name of this test's own in the temporary directory.
fn scratch(name: &str) -> PathBuf {
    std::env::temp_dir().join(format!("cachyon-acl-{}-{name}", std::process::id()))
}

fn bulk(text: &str) -> Resp {
    Resp::bulk(text.to_owned())
}

const NOAUTH: &str = "NOAUTH Authentication required.";
const WRONGPASS: &str = "WRONGPASS invalid username-password pair or user is disabled.";

#[tokio::test]
async fn requirepass_at_startup_asks_every_connection_for_the_password() {
    let server =
        Server::start(server::Options { requirepass: Some("s3cret".to_owned()), ..options() }).await;
    let mut client = Client::connect(server.addr).await;
    // Nothing runs before AUTH, but a command that does not exist is still
    // told so, and HELLO says how to authenticate with it.
    assert_eq!(client.error("PING").await, NOAUTH);
    assert_eq!(client.error("SET k v").await, NOAUTH);
    assert_eq!(client.error("ACL WHOAMI").await, NOAUTH);
    assert_eq!(client.error("NOSUCH").await, "ERR unknown command 'NOSUCH'");
    assert!(client.error("HELLO 3").await.starts_with("NOAUTH HELLO must be called"));
    assert_eq!(client.error("AUTH wrong").await, WRONGPASS);
    assert_eq!(client.error("AUTH default wrong").await, WRONGPASS);
    assert_eq!(client.error("HELLO 2 AUTH default wrong").await, WRONGPASS);
    assert_eq!(client.error("PING").await, NOAUTH);
    assert_eq!(client.run("AUTH s3cret").await, Resp::ok());
    assert_eq!(client.run("SET k v").await, Resp::ok());
    assert_eq!(client.run("ACL WHOAMI").await, bulk("default"));
    assert_eq!(
        client.run("CONFIG GET requirepass").await,
        Resp::Array(vec![bulk("requirepass"), bulk("s3cret")])
    );
    // RESET makes it a newcomer again; HELLO can authenticate too.
    assert_eq!(client.run("RESET").await, Resp::simple("RESET"));
    assert_eq!(client.error("GET k").await, NOAUTH);
    assert!(matches!(client.run("HELLO 2 AUTH default s3cret").await, Resp::Array(_)));
    assert_eq!(client.run("GET k").await, bulk("v"));

    // A second connection is asked on its own account.
    let mut other = Client::connect(server.addr).await;
    assert_eq!(other.error("GET k").await, NOAUTH);
    assert_eq!(other.run("AUTH default s3cret").await, Resp::ok());
    assert_eq!(other.run("GET k").await, bulk("v"));

    // The password taken away: nobody is asked any more.
    assert_eq!(client.run("CONFIG SET requirepass ").await, Resp::error("ERR wrong number of arguments for 'config|set' command"));
    let wire = Resp::bulk_array(["CONFIG", "SET", "requirepass", ""].map(str::to_owned)).to_bytes();
    client.socket.write_all(&wire).await.unwrap();
    assert_eq!(client.read().await, Some(Resp::ok()));
    let mut third = Client::connect(server.addr).await;
    assert_eq!(third.run("GET k").await, bulk("v"));
    server.stop().await;
}

#[tokio::test]
async fn the_acl_file_brings_the_users_back_after_a_restart() {
    let file = scratch("users.acl");
    let _ = std::fs::remove_file(&file);
    let with_file = || server::Options { aclfile: Some(file.clone()), ..options() };

    // A server may start before its file exists; ACL LOAD then has nothing
    // to read, and ACL SAVE makes the file.
    let server = Server::start(with_file()).await;
    let mut admin = Client::connect(server.addr).await;
    assert!(admin.error("ACL LOAD").await.starts_with("ERR Error loading ACLs, opening file"));
    assert_eq!(admin.run("ACL SETUSER alice on >wonder ~a:* &news +get +set (~b:* +del)").await, Resp::ok());
    assert_eq!(admin.run("ACL SETUSER bob off nopass +@all -@dangerous %R~*").await, Resp::ok());
    assert_eq!(admin.run("ACL SETUSER default >rootpw").await, Resp::ok());
    assert_eq!(admin.run("ACL SAVE").await, Resp::ok());
    let Resp::Array(saved) = admin.run("ACL LIST").await else { panic!("ACL LIST") };
    let text = std::fs::read_to_string(&file).unwrap();
    let lines: Vec<Resp> = text.lines().map(bulk).collect();
    assert_eq!(lines, saved);
    assert!(text.contains("user alice on sanitize-payload #"));
    assert!(text.contains(" ~a:* resetchannels &news -@all +get +set (~b:* resetchannels -@all +del)\n"));
    assert!(!text.contains("wonder"), "a password is never written as it was given");

    // What is changed after the save is undone by a load; a user that is
    // not in the file is no more, and its connection is closed.
    assert_eq!(admin.run("ACL SETUSER alice -get").await, Resp::ok());
    assert_eq!(admin.run("ACL SETUSER carol on nopass +@all ~*").await, Resp::ok());
    let mut alice = Client::connect(server.addr).await;
    assert_eq!(alice.run("AUTH alice wonder").await, Resp::ok());
    let mut carol = Client::connect(server.addr).await;
    assert_eq!(carol.run("AUTH carol x").await, Resp::ok());
    assert_eq!(alice.error("GET a:1").await, "NOPERM User alice has no permissions to run the 'get' command");
    assert_eq!(admin.run("ACL LOAD").await, Resp::ok());
    assert_eq!(admin.run("ACL LIST").await, Resp::Array(saved.clone()));
    assert_eq!(alice.run("GET a:1").await, Resp::Null);
    let wire = Resp::bulk_array(["PING"].map(str::to_owned)).to_bytes();
    carol.socket.write_all(&wire).await.unwrap();
    assert_eq!(carol.read().await, None);
    server.stop().await;

    // The same users after a restart, the default user's password among them.
    let server = Server::start(with_file()).await;
    let mut client = Client::connect(server.addr).await;
    assert_eq!(client.error("ACL LIST").await, NOAUTH);
    assert_eq!(client.error("AUTH alice wrong").await, WRONGPASS);
    assert_eq!(client.error("AUTH bob x").await, WRONGPASS);
    assert_eq!(client.run("AUTH alice wonder").await, Resp::ok());
    assert_eq!(client.run("SET a:1 v").await, Resp::ok());
    assert_eq!(client.error("SET c:1 v").await, "NOPERM No permissions to access a key");
    assert_eq!(client.run("DEL b:1").await, Resp::Integer(0));
    assert_eq!(client.run("AUTH rootpw").await, Resp::ok());
    assert_eq!(client.run("ACL LIST").await, Resp::Array(saved));

    // A file with a mistake in it changes nothing, and says where.
    std::fs::write(&file, "user dave on nopass +@all\nuser erin +nosuch\nnot a user\n").unwrap();
    let error = client.error("ACL LOAD").await;
    assert!(error.contains(":2: Unknown command or category name in ACL. "), "{error}");
    assert!(error.contains(":3 should start with user keyword followed by the username. "), "{error}");
    assert!(error.ends_with("no change to the previously active ACL rules was performed"), "{error}");
    assert_eq!(client.run("ACL GETUSER dave").await, Resp::Null);
    assert_eq!(client.run("AUTH alice wonder").await, Resp::ok());
    server.stop().await;
    let _ = std::fs::remove_file(&file);
}

/// The value under `field` of a reply made of field and value in turn.
fn field<'a>(entry: &'a Resp, field: &str) -> &'a Resp {
    let Resp::Array(items) = entry else { panic!("not an entry: {entry:?}") };
    let at = items.iter().position(|item| *item == bulk(field)).unwrap_or_else(|| panic!("no {field}"));
    &items[at + 1]
}

#[tokio::test]
async fn the_security_log_keeps_what_was_refused() {
    let server = Server::start(options()).await;
    let mut admin = Client::connect(server.addr).await;
    assert_eq!(admin.run("ACL SETUSER eve on >pw ~k* &ch +get +multi +exec +eval +publish").await, Resp::ok());
    let mut eve = Client::connect(server.addr).await;
    assert_eq!(eve.error("AUTH eve wrong").await, WRONGPASS);
    assert_eq!(eve.run("AUTH eve pw").await, Resp::ok());
    eve.error("SET k1 v").await;
    eve.error("GET other").await;
    eve.error("GET other").await;
    eve.error("PUBLISH elsewhere m").await;
    assert_eq!(eve.run("MULTI").await, Resp::ok());
    eve.error("DEL k1").await;
    eve.error("EXEC").await;
    eve.error("EVAL return(redis.call('del','k1')) 0").await;

    let Resp::Array(entries) = admin.run("ACL LOG").await else { panic!("ACL LOG") };
    let seen: Vec<(String, String, String, String, i64)> = entries
        .iter()
        .map(|entry| {
            let text = |name: &str| match field(entry, name) {
                Resp::Bulk(text) => String::from_utf8_lossy(text).into_owned(),
                other => panic!("{name}: {other:?}"),
            };
            let Resp::Integer(count) = field(entry, "count") else { panic!("count") };
            (text("reason"), text("context"), text("object"), text("username"), *count)
        })
        .collect();
    let entry = |reason: &str, context: &str, object: &str, count: i64| {
        (reason.to_owned(), context.to_owned(), object.to_owned(), "eve".to_owned(), count)
    };
    // The latest first; the same refusal twice is one entry, counted twice.
    assert_eq!(
        seen,
        vec![
            entry("command", "lua", "del", 1),
            entry("command", "multi", "del", 1),
            entry("channel", "toplevel", "elsewhere", 1),
            entry("key", "toplevel", "other", 2),
            entry("command", "toplevel", "set", 1),
            entry("auth", "toplevel", "AUTH", 1),
        ]
    );
    let key = &entries[3];
    let Resp::Bulk(info) = field(key, "client-info") else { panic!("client-info") };
    let info = String::from_utf8_lossy(info);
    assert!(info.contains(" cmd=get user=eve ") && !info.ends_with('\n'), "{info}");
    let (Resp::Integer(created), Resp::Integer(updated)) =
        (field(key, "timestamp-created"), field(key, "timestamp-last-updated"))
    else {
        panic!("timestamps")
    };
    assert!(created <= updated);
    assert!(matches!(field(key, "entry-id"), Resp::Integer(_)));
    assert!(matches!(field(key, "age-seconds"), Resp::Bulk(_)));

    // ACL LOG count, and RESET.
    let Resp::Array(two) = admin.run("ACL LOG 2").await else { panic!("ACL LOG 2") };
    assert_eq!(two.len(), 2);
    assert_eq!(admin.run("ACL LOG RESET").await, Resp::ok());
    assert_eq!(admin.run("ACL LOG").await, Resp::Array(Vec::new()));

    // CLIENT LIST names each connection's user.
    let Resp::Bulk(list) = admin.run("CLIENT LIST").await else { panic!("CLIENT LIST") };
    let list = String::from_utf8_lossy(&list);
    assert_eq!(list.matches(" user=eve ").count(), 1, "{list}");
    assert_eq!(list.matches(" user=default ").count(), 1, "{list}");
    server.stop().await;
}
