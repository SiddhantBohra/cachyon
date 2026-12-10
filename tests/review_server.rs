//! Defects found while reviewing the network-facing layer (`src/resp.rs`,
//! `src/server.rs`). Every test here fails on the code as reviewed and is
//! therefore ignored; run them with
//!
//! ```text
//! cargo test --test review_server -- --ignored
//! ```
//!
//! What real Redis (8.x) does with the same bytes is noted on each test.

use bytes::Bytes;
use larderdb::engine::Engine;
use larderdb::resp::{parse_command, ParseError, MAX_LINE_LEN};
use larderdb::server;
use larderdb::store::Store;
use std::net::SocketAddr;
use std::sync::Arc;
use std::time::{Duration, Instant};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream};

fn args(parts: &[&'static [u8]]) -> Vec<Bytes> {
    parts.iter().map(|part| Bytes::from_static(part)).collect()
}

async fn start_server(shards: usize) -> SocketAddr {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let engine = Arc::new(Engine::new(Store::new(shards)));
    tokio::spawn(server::sweep_expired(Arc::clone(&engine)));
    tokio::spawn(server::serve(listener, engine));
    addr
}

/// Send `PING` and wait for `+PONG\r\n`.
async fn ping(socket: &mut TcpStream) {
    socket.write_all(b"*1\r\n$4\r\nPING\r\n").await.unwrap();
    let mut reply = [0u8; 7];
    socket.read_exact(&mut reply).await.unwrap();
    assert_eq!(&reply, b"+PONG\r\n");
}

/// Read one `\r\n`-terminated line.
async fn read_line(socket: &mut TcpStream) -> Vec<u8> {
    let mut line = Vec::new();
    while !line.ends_with(b"\r\n") {
        line.push(socket.read_u8().await.unwrap());
    }
    line
}

// ------------------------------------------------------------------ parser

/// `resp.rs:109` rejects an unterminated inline line once it is longer than
/// `MAX_LINE_LEN`, but `resp.rs:114` accepts a terminated one up to
/// `MAX_LINE_LEN + 1` bytes before the LF. So the same 65,538 bytes are a
/// valid command if they arrive in one read and a protocol error if the final
/// LF arrives in a later read: "Incomplete" is not a prefix-closed answer.
#[test]
#[ignore = "inline length limit depends on how the bytes are split across reads"]
fn inline_limit_does_not_depend_on_read_boundaries() {
    let mut line = vec![b'a'; MAX_LINE_LEN + 1];
    let without_lf = parse_command(&line);
    line.push(b'\n');
    let with_lf = parse_command(&line);
    assert!(with_lf.is_ok(), "the complete line is accepted: {with_lf:?}");
    assert_eq!(
        without_lf,
        Err(ParseError::Incomplete),
        "a strict prefix of an accepted command must be Incomplete"
    );
}

/// Redis: `SET k "a b"` typed inline stores `a b`; `"\x41\n"` is `A\n`; `''`
/// and `""` are empty arguments. LarderDB splits on whitespace only, so the
/// quotes are kept as data and `SET k "a b"` becomes a four-argument SET
/// (reply `-ERR syntax error`).
#[test]
#[ignore = "inline commands do not understand quotes (resp.rs:119)"]
fn inline_command_honours_quotes() {
    let (parsed, _) = parse_command(b"SET k \"a b\"\r\n").unwrap();
    assert_eq!(parsed, args(&[b"SET", b"k", b"a b"]));
    let (parsed, _) = parse_command(b"SET k 'a b'\r\n").unwrap();
    assert_eq!(parsed, args(&[b"SET", b"k", b"a b"]));
    let (parsed, _) = parse_command(b"SET k \"\\x41\\n\"\r\n").unwrap();
    assert_eq!(parsed, args(&[b"SET", b"k", b"A\n"]));
    let (parsed, _) = parse_command(b"SET k \"\"\r\n").unwrap();
    assert_eq!(parsed, args(&[b"SET", b"k", b""]));
}

/// Redis: `-ERR Protocol error: unbalanced quotes in request` and the
/// connection is closed. LarderDB runs the line as a command.
#[test]
#[ignore = "unbalanced quotes in an inline command are not a protocol error"]
fn inline_command_rejects_unbalanced_quotes() {
    assert!(matches!(
        parse_command(b"SET k \"a b\r\n"),
        Err(ParseError::Invalid(_))
    ));
}

/// Redis rejects `*2\r\n:1\r\n` at the `:` (`expected '$', got ':'`).
/// `parse_command` (resp.rs:82) first runs the general parser, which accepts
/// any RESP value as an element, and only checks for bulk strings once the
/// whole array has arrived. Until then the answer is `Incomplete`, so a
/// client can make the server buffer (and re-parse on every read) an
/// arbitrarily large tree of integers or nested arrays that can never become
/// a command.
#[test]
#[ignore = "a non-bulk array element is only rejected once the whole array has arrived"]
fn non_bulk_element_is_rejected_as_soon_as_it_is_seen() {
    for wire in [
        &b"*2\r\n:1\r\n"[..],
        b"*2\r\n+PING\r\n",
        b"*2\r\n*1048576\r\n",
        b"*3\r\n$4\r\nPING\r\n-x",
    ] {
        assert!(
            matches!(parse_command(wire), Err(ParseError::Invalid(_))),
            "{:?} gave {:?}",
            wire.escape_ascii().to_string(),
            parse_command(wire)
        );
    }
}

/// Redis accepts up to 2,147,483,647 arguments (checked: `*1048577\r\n` and
/// `*2147483647\r\n` are left open waiting for arguments, and an `MSET` with
/// 600,000 pairs succeeds). LarderDB closes the connection with
/// `invalid multibulk length` for anything above 1,048,576 (resp.rs:236), so
/// e.g. `MSET` with more than 524,287 pairs or `DEL`/`SADD` with more than
/// 1,048,575 keys cannot be sent.
#[test]
#[ignore = "commands with more than 1,048,576 arguments are a protocol error"]
fn command_may_have_more_than_a_million_arguments() {
    assert_eq!(parse_command(b"*1048577\r\n"), Err(ParseError::Incomplete));
}

/// Redis: any multibulk length <= 0 is an empty command and is skipped
/// (`*-2\r\n` followed by PING answers `+PONG`). LarderDB accepts only `*-1`
/// and `*0` and closes the connection for `*-2`.
#[test]
#[ignore = "a negative multibulk length other than -1 closes the connection"]
fn negative_multibulk_length_is_an_empty_command() {
    assert_eq!(parse_command(b"*-2\r\n"), Ok((vec![], 5)));
}

/// Redis rejects all of these with `invalid multibulk length` /
/// `invalid bulk length`; LarderDB runs them (resp.rs:147 uses `str::parse`,
/// which takes leading zeros and `-0`).
#[test]
#[ignore = "length headers with leading zeros or -0 are accepted"]
fn length_headers_must_be_canonical_integers() {
    for wire in [
        &b"*01\r\n$4\r\nPING\r\n"[..],
        b"*1\r\n$04\r\nPING\r\n",
        b"*-0\r\n",
        b"*2\r\n$4\r\nECHO\r\n$-0\r\n\r\n",
    ] {
        assert!(
            matches!(parse_command(wire), Err(ParseError::Invalid(_))),
            "{:?} gave {:?}",
            wire.escape_ascii().to_string(),
            parse_command(wire)
        );
    }
}

// ------------------------------------------------------------- server loop

/// Time 50 single-byte writes that extend an incomplete command which already
/// has `buffered_args` complete one-byte arguments in the input buffer. The
/// runtime is single-threaded, so the PING round trip on a second connection
/// after each byte makes the server take the byte before the next is sent.
async fn trickle_cost(addr: SocketAddr, buffered_args: usize) -> Duration {
    let mut attacker = TcpStream::connect(addr).await.unwrap();
    let mut victim = TcpStream::connect(addr).await.unwrap();
    attacker.set_nodelay(true).unwrap();
    victim.set_nodelay(true).unwrap();

    let mut head = format!("*{}\r\n$3\r\nDEL\r\n", buffered_args + 2).into_bytes();
    for _ in 0..buffered_args {
        head.extend_from_slice(b"$1\r\na\r\n");
    }
    // The last argument is declared but never completed.
    head.extend_from_slice(b"$100000\r\n");
    attacker.write_all(&head).await.unwrap();
    // Let the server read all of it.
    for _ in 0..20 {
        tokio::time::sleep(Duration::from_millis(20)).await;
        ping(&mut victim).await;
    }

    let started = Instant::now();
    for _ in 0..50 {
        attacker.write_all(b"x").await.unwrap();
        tokio::time::sleep(Duration::from_millis(1)).await;
        ping(&mut victim).await;
    }
    started.elapsed()
}

/// `handle` (server.rs:60) calls `parse_command` on the whole input buffer
/// after every read, and the parser starts again from byte 0, re-walking and
/// re-copying every argument that has already arrived. The work per read is
/// therefore proportional to the bytes buffered so far, and the work to
/// receive one command is quadratic in its size. Redis keeps its position and
/// does constant work per byte.
///
/// Measured on the release build: with 1,000,000 one-byte arguments buffered
/// (7 MB), each further byte costs about 30 ms of server CPU; 16 such
/// connections sending one byte every 20 ms pinned 8 cores and raised another
/// client's PING latency from 0.05 ms to 100 ms (p50). Redis: 0.15 ms.
#[tokio::test]
#[ignore = "every read re-parses the whole buffered command: cost per byte grows with the buffer"]
async fn cost_of_one_more_byte_does_not_grow_with_the_buffered_command() {
    let addr = start_server(4).await;
    let small = trickle_cost(addr, 10_000).await;
    let large = trickle_cost(addr, 400_000).await;
    assert!(
        large < small * 5,
        "50 bytes took {small:?} behind 10,000 buffered arguments but {large:?} behind 400,000"
    );
}

/// The sweeper (server.rs:17-19) removes at most 1,000 expired keys per shard
/// every 100 ms whatever the backlog, i.e. 10,000 keys per second per shard.
/// Here 50,000 keys on one shard expire together; a second later 40,000 of
/// them are still held in memory. Measured on the release build with
/// `--shards 1`: 1,000,000 keys that expired together took 102 s to reclaim
/// (Redis: under 14 s), and `INFO keyspace` took up to 24 ms while the
/// backlog lasted because it walks every unswept key under all shard locks.
#[tokio::test]
#[ignore = "sweeper reclaims a fixed 10,000 keys/s per shard regardless of backlog"]
async fn sweeper_clears_a_burst_of_expired_keys_within_a_second() {
    let addr = start_server(1).await;
    let mut client = TcpStream::connect(addr).await.unwrap();
    let keys = 50_000;
    let mut batch = Vec::new();
    for i in 0..keys {
        let key = format!("key:{i}");
        batch.extend_from_slice(
            format!("*5\r\n$3\r\nSET\r\n${}\r\n{key}\r\n$1\r\nv\r\n$2\r\nPX\r\n$1\r\n1\r\n", key.len())
                .as_bytes(),
        );
    }
    let (mut reader, mut writer) = client.split();
    let send = async {
        writer.write_all(&batch).await.unwrap();
    };
    let receive = async {
        let mut replies = vec![0u8; keys * 5];
        reader.read_exact(&mut replies).await.unwrap();
    };
    tokio::join!(send, receive);

    tokio::time::sleep(Duration::from_secs(1)).await;
    client.write_all(b"*1\r\n$6\r\nDBSIZE\r\n").await.unwrap();
    // DBSIZE counts expired keys that have not been reclaimed yet.
    assert_eq!(read_line(&mut client).await, b":0\r\n");
}
