//! End-to-end tests: a real server on a real socket.

use bytes::{Buf, BytesMut};
use larderdb::engine::Engine;
use larderdb::resp::{parse, ParseError, Resp};
use larderdb::server;
use larderdb::store::Store;
use std::net::SocketAddr;
use std::sync::Arc;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream};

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
        loop {
            match parse(&self.buffer) {
                Ok((reply, used)) => {
                    self.buffer.advance(used);
                    return Some(reply);
                }
                Err(ParseError::Incomplete) => {}
                Err(error) => panic!("server sent invalid RESP: {error}"),
            }
            if self.socket.read_buf(&mut self.buffer).await.unwrap() == 0 {
                return None;
            }
        }
    }

    async fn run(&mut self, line: &str) -> Resp {
        self.send(line).await;
        self.read().await.expect("connection closed")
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
    let mut batch = Vec::new();
    for i in 0..1_000 {
        batch.extend_from_slice(&Resp::bulk_array(["INCR", "n"]).to_bytes());
        if i % 100 == 0 {
            batch.extend_from_slice(b"PING\r\n");
        }
    }
    client.send_raw(&batch).await;
    let mut expected = 0;
    for i in 0..1_000 {
        expected += 1;
        assert_eq!(client.read().await, Some(Resp::Integer(expected)));
        if i % 100 == 0 {
            assert_eq!(client.read().await, Some(Resp::simple("PONG")));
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
