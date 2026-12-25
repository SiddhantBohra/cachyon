//! `DUMP` and `RESTORE` across servers: what Cachyon dumps, Redis must
//! restore to the same value, and the other way round; and where the
//! documentation of `src/commands/dump.rs` promises the very bytes Redis
//! writes, the two dumps must be equal.
//!
//! Like `tests/compat.rs`, this needs a real Redis to compare against and is
//! skipped unless `CACHYON_COMPAT_REDIS` names one (`host:port`; a disposable
//! one: the keys `k`, `k2`, `s`, `x`, `x2`, `x3`, `src` and `dst` are overwritten, and
//! `sanitize-dump-payload` is set to `yes` for a while and then to `no`):
//!
//! ```text
//! CACHYON_COMPAT_REDIS=127.0.0.1:6379 cargo test --release --test dump_compat -- --nocapture
//! ```
//!
//! Four tests:
//!
//! * `dumps_cross_restore`: several thousand values of every type, built by
//!   the same commands on both servers. Each server's dump is restored on the
//!   other and all four keys are read back and compared. Dumps that are
//!   promised identical are compared byte for byte.
//! * `strings_dump_identically`: many more strings of every size and
//!   compressibility, dump against dump. This is what holds the LZF
//!   compressor to liblzf's exact output.
//! * `streams_dump_and_cross_restore`: streams built by random histories of
//!   commands on both servers. Without consumers the two dumps must be equal
//!   byte for byte. With them the dumps hold each server's own clock, so
//!   each dump is restored on both servers, where it must dump again as
//!   itself and read the same.
//! * `corrupt_payloads_are_judged_alike`: valid payloads with bytes changed
//!   or cut off (and the checksum made right again), sent to both servers
//!   with the reference's `sanitize-dump-payload` set to `yes`. Both must
//!   accept or both refuse, and what both accept must read back equal. (At
//!   the reference's default `no` it accepts some corrupt listpacks and
//!   intsets and may crash reading them back, which is why nothing is
//!   compared in that mode: a set with member expiries whose listpack has
//!   an odd number of elements is restored there, and `SMEMBERS` of it
//!   ends the server.) Sets with member expiries (types 34 and 35) are not
//!   corrupted at random: they are sent as some fifty payloads made up
//!   with one fault each, all of which the reference has been seen to
//!   survive. Streams are held to less: Cachyon refuses some
//!   that Redis takes (see `src/commands/dump.rs`), so there what Redis
//!   refuses Cachyon must refuse, and what Cachyon accepts Redis must accept
//!   and read the same.

use cachyon::engine::Engine;
use cachyon::server;
use cachyon::store::Store;
use std::io::{Read, Write};
use std::net::{SocketAddr, TcpStream};
use std::sync::Arc;
use std::time::Duration;
use tokio::net::TcpListener;

/// A RESP2 reply.
#[derive(Clone, Debug, PartialEq)]
enum Resp {
    Simple(Vec<u8>),
    Error(Vec<u8>),
    Integer(i64),
    Bulk(Vec<u8>),
    Null,
    Array(Vec<Resp>),
}

impl Resp {
    fn ok() -> Resp {
        Resp::Simple(b"OK".to_vec())
    }

    /// The reply flattened into bytes that tell any two replies apart.
    fn to_bytes(&self) -> Vec<u8> {
        match self {
            Resp::Simple(text) => [b"+", text.as_slice(), b"\r\n"].concat(),
            Resp::Error(text) => [b"-", text.as_slice(), b"\r\n"].concat(),
            Resp::Integer(n) => format!(":{n}\r\n").into_bytes(),
            Resp::Bulk(data) => [format!("${}\r\n", data.len()).as_bytes(), data, b"\r\n"].concat(),
            Resp::Null => b"$-1\r\n".to_vec(),
            Resp::Array(items) => {
                let mut out = format!("*{}\r\n", items.len()).into_bytes();
                items.iter().for_each(|item| out.extend(item.to_bytes()));
                out
            }
        }
    }
}

/// The reply at the start of `buf` and its length, or `None` if it is not
/// all there yet.
fn parse_reply(buf: &[u8]) -> Option<(Resp, usize)> {
    let end = buf.windows(2).position(|pair| pair == b"\r\n")?;
    let (kind, line) = (*buf.first()?, &buf[1..end]);
    let number = || std::str::from_utf8(line).unwrap().parse::<i64>().expect("a number in a reply");
    let after = end + 2;
    Some(match kind {
        b'+' => (Resp::Simple(line.to_vec()), after),
        b'-' => (Resp::Error(line.to_vec()), after),
        b':' => (Resp::Integer(number()), after),
        b'$' if number() < 0 => (Resp::Null, after),
        b'$' => {
            let len = number() as usize;
            let data = buf.get(after..after + len)?;
            buf.get(after + len..after + len + 2)?;
            (Resp::Bulk(data.to_vec()), after + len + 2)
        }
        b'*' if number() < 0 => (Resp::Null, after),
        b'*' => {
            let mut items = Vec::new();
            let mut at = after;
            for _ in 0..number() {
                let (item, used) = parse_reply(&buf[at..])?;
                items.push(item);
                at += used;
            }
            (Resp::Array(items), at)
        }
        other => panic!("unreadable reply starting with {other:#04x}"),
    })
}

/// A synchronous client: the servers are compared one command at a time.
struct Client {
    stream: TcpStream,
    buf: Vec<u8>,
}

impl Client {
    fn connect(addr: &str) -> Client {
        let stream = TcpStream::connect(addr).unwrap_or_else(|err| panic!("cannot connect to {addr}: {err}"));
        stream.set_read_timeout(Some(Duration::from_secs(30))).unwrap();
        stream.set_nodelay(true).unwrap();
        Client { stream, buf: Vec::new() }
    }

    fn call(&mut self, args: &[&[u8]]) -> Resp {
        let mut request = format!("*{}\r\n", args.len()).into_bytes();
        for arg in args {
            request.extend_from_slice(format!("${}\r\n", arg.len()).as_bytes());
            request.extend_from_slice(arg);
            request.extend_from_slice(b"\r\n");
        }
        self.stream.write_all(&request).unwrap();
        loop {
            if let Some((reply, used)) = parse_reply(&self.buf) {
                self.buf.drain(..used);
                return reply;
            }
            let mut chunk = [0u8; 65536];
            let n = self.stream.read(&mut chunk).expect("the server did not reply");
            assert!(n > 0, "the server closed the connection");
            self.buf.extend_from_slice(&chunk[..n]);
        }
    }

    fn ok(&mut self, args: &[&[u8]]) {
        let reply = self.call(args);
        assert!(!matches!(reply, Resp::Error(_)), "{:?} to {:?}", reply, lossy(args[0]));
    }

    fn dump(&mut self, key: &[u8]) -> Vec<u8> {
        match self.call(&[b"DUMP", key]) {
            Resp::Bulk(payload) => payload,
            other => panic!("DUMP replied {other:?}"),
        }
    }

    /// The value under `key` as commands show it, sets and hashes sorted,
    /// and each field of a hash and member of a set with the time it
    /// expires at.
    fn contents(&mut self, key: &[u8]) -> Vec<Vec<u8>> {
        let mut kind = self.call(&[b"TYPE", key]).to_bytes();
        // Redis still has, for a moment, a hash whose every field has
        // expired, or a set whose every member has; it shows nothing of it.
        if kind.as_slice() == b"+hash\r\n" && self.call(&[b"HGETALL", key]) == Resp::Array(Vec::new()) {
            kind = b"+none\r\n".to_vec();
        }
        if kind.as_slice() == b"+set\r\n" && self.call(&[b"SMEMBERS", key]) == Resp::Array(Vec::new()) {
            kind = b"+none\r\n".to_vec();
        }
        let reply = match kind.as_slice() {
            b"+string\r\n" => self.call(&[b"GET", key]),
            b"+list\r\n" => self.call(&[b"LRANGE", key, b"0", b"-1"]),
            b"+set\r\n" => self.call(&[b"SMEMBERS", key]),
            b"+hash\r\n" => self.call(&[b"HGETALL", key]),
            b"+zset\r\n" => self.call(&[b"ZRANGE", key, b"0", b"-1", b"WITHSCORES"]),
            _ => Resp::Null,
        };
        let width = if kind.as_slice() == b"+hash\r\n" { 2 } else { 1 };
        let mut rows: Vec<Vec<u8>> = match reply {
            Resp::Array(items) => {
                items.chunks(width).map(|row| row.iter().flat_map(Resp::to_bytes).collect()).collect()
            }
            other => vec![other.to_bytes()],
        };
        if kind.as_slice() == b"+hash\r\n" {
            for row in &mut rows {
                let Some((Resp::Bulk(field), _)) = parse_reply(row) else { panic!("a field of a hash") };
                row.extend(self.call(&[b"HPEXPIRETIME", key, b"FIELDS", b"1", &field]).to_bytes());
            }
        }
        if kind.as_slice() == b"+set\r\n" {
            let members: Vec<Vec<u8>> = rows
                .iter()
                .map(|row| match parse_reply(row) {
                    Some((Resp::Bulk(member), _)) => member,
                    _ => panic!("a member of a set"),
                })
                .collect();
            let count = members.len().to_string();
            let mut args: Vec<&[u8]> = vec![b"SPEXPIRETIME", key, b"MEMBERS", count.as_bytes()];
            args.extend(members.iter().map(Vec::as_slice));
            let Resp::Array(times) = self.call(&args) else { panic!("SPEXPIRETIME of {} members", members.len()) };
            assert_eq!(times.len(), rows.len());
            for (row, time) in rows.iter_mut().zip(times) {
                row.extend(time.to_bytes());
            }
        }
        if matches!(kind.as_slice(), b"+set\r\n" | b"+hash\r\n") {
            rows.sort();
        }
        rows.insert(0, kind);
        rows
    }
}

fn lossy(bytes: &[u8]) -> String {
    String::from_utf8_lossy(&bytes[..bytes.len().min(60)]).into_owned()
}

fn hex(bytes: &[u8]) -> String {
    bytes.iter().take(96).map(|byte| format!("{byte:02x}")).collect()
}

/// Where two payloads first differ, and what each has from a little before.
fn difference(ours: &[u8], theirs: &[u8]) -> String {
    let at = ours.iter().zip(theirs).position(|(a, b)| a != b).unwrap_or(ours.len().min(theirs.len()));
    let from = at.saturating_sub(24);
    format!(
        "first difference at byte {at}\n cachyon {} bytes, from byte {from}: {}\n   redis {} bytes, from byte {from}: {}",
        ours.len(),
        hex(&ours[from..]),
        theirs.len(),
        hex(&theirs[from..])
    )
}

/// A Cachyon server on a free port, and a client of it and of the reference.
struct Pair {
    cachyon: Client,
    redis: Client,
}

/// `None` (and a note on stderr) when no reference server was named.
async fn pair() -> Option<Pair> {
    let Ok(redis_addr) = std::env::var("CACHYON_COMPAT_REDIS") else {
        eprintln!("skipped: set CACHYON_COMPAT_REDIS=host:port to compare DUMP and RESTORE with a real Redis");
        return None;
    };
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr: SocketAddr = listener.local_addr().unwrap();
    tokio::spawn(server::serve(listener, Arc::new(Engine::new(Store::new(8)))));
    // No FLUSHALL: the tests run at the same time, each on keys of its own.
    let redis = Client::connect(&redis_addr);
    Some(Pair { cachyon: Client::connect(&addr.to_string()), redis })
}

/// A small deterministic generator (xorshift).
struct Rng(u64);

impl Rng {
    fn next(&mut self) -> u64 {
        self.0 ^= self.0 << 13;
        self.0 ^= self.0 >> 7;
        self.0 ^= self.0 << 17;
        self.0
    }

    fn below(&mut self, bound: usize) -> usize {
        (self.next() % bound as u64) as usize
    }

    fn pick<T: Copy>(&mut self, choices: &[T]) -> T {
        choices[self.below(choices.len())]
    }

    fn bytes(&mut self, len: usize, alphabet: &[u8]) -> Vec<u8> {
        (0..len).map(|_| self.pick(alphabet)).collect()
    }

    /// A string of one of several characters: runs, words, noise, numbers.
    fn text(&mut self) -> Vec<u8> {
        const LENS: &[usize] = &[
            0, 1, 4, 5, 11, 19, 20, 21, 22, 23, 24, 25, 31, 32, 33, 40, 63, 64, 65, 100, 200, 263, 264, 265, 266, 300,
            500, 1000, 5000, 8191, 8192, 8193, 8200, 20000, 70000,
        ];
        const INTEGERS: &[i64] = &[
            0, 1, -1, 12, 127, 128, -128, -129, 32767, 32768, -32768, -32769, 2147483647, 2147483648, -2147483648,
            -2147483649, i64::MAX, i64::MIN, 99999999999, -9999999999,
        ];
        let all: Vec<u8> = (0..=255).collect();
        let alphabets: [&[u8]; 8] = [b"a", b"ab", b"abc", b"abcdefgh", b"abcdefghijklmnopqrstuvwxyz", &all, b"\x00\x01", b"0123456789"];
        let alphabet = alphabets[self.below(alphabets.len())];
        let len = if self.below(4) == 0 { self.below(300) } else { self.pick(LENS) };
        match self.below(6) {
            // Repeated chunks with noise between them.
            0 => {
                let chunk_len = 1 + self.below(40);
                let chunk = self.bytes(chunk_len, alphabet);
                let mut out = Vec::new();
                while out.len() < len {
                    if self.below(5) == 0 {
                        let noise_len = 1 + self.below(10);
                        out.extend(self.bytes(noise_len, &all));
                    } else {
                        out.extend_from_slice(&chunk);
                    }
                }
                out.truncate(len);
                out
            }
            // Words from a small vocabulary.
            1 => {
                let count = 2 + self.below(50);
                let words: Vec<Vec<u8>> = (0..count)
                    .map(|_| {
                        let word_len = 1 + self.below(12);
                        self.bytes(word_len, b"abcdefghijklmnopqrstuvwxyz")
                    })
                    .collect();
                let mut out = Vec::new();
                while out.len() < len {
                    let word = self.below(words.len());
                    out.extend_from_slice(&words[word]);
                    out.push(b' ');
                }
                out.truncate(len);
                out
            }
            2 => self.pick(INTEGERS).to_string().into_bytes(),
            3 => ((self.next() as i64) >> self.below(64)).to_string().into_bytes(),
            _ => self.bytes(len, alphabet),
        }
    }

    fn score(&mut self) -> Vec<u8> {
        // No -0: ZADD here stores it as 0, which Redis does only in a
        // listpack. (RESTORE keeps it where Redis does; see below.)
        const SCORES: &[&str] = &[
            "0", "1", "-1", "1.5", "-2.25", "inf", "-inf", "1e20", "1e21", "0.1", "3.0000000000000004",
            "4503599627370496", "-4503599627370497", "1e-5", "1e-7", "123456789.125", "9007199254740993", "1e17",
            "1.5e300", "4.9e-324", "1.7976931348623157e308", "9223372036854775807", "4611686018427387904",
            "4611686018427387905", "1e19", "0.30000000000000004", "1e23", "5e-324", "2.5e-8", "-1e22",
            "123456789012345680000", "0.000001", "0.0000001", "17", "17.000000000000004",
        ];
        match self.below(4) {
            0 => ((self.next() % 2_000_000) as i64 - 1_000_000).to_string().into_bytes(),
            1 => {
                let mantissa = (self.next() % 1_000_000_007) as f64 / 1_000_000_007.0;
                let exponent = self.below(50) as i32 - 20;
                format!("{:e}", mantissa * 10f64.powi(exponent)).into_bytes()
            }
            _ => self.pick(SCORES).as_bytes().to_vec(),
        }
    }
}

/// What is expected of the two servers' dumps of one value.
#[derive(Clone, Copy, PartialEq, Debug)]
enum Expect {
    /// Byte for byte the same.
    Identical,
    /// Only that each restores on the other server as the same value.
    RoundTrip,
}

struct Tally {
    cases: usize,
    identical: usize,
    promised: usize,
}

/// Build the same value on both servers with `commands` (the key is put in
/// after each command's name), cross-restore the dumps and compare.
fn case(pair: &mut Pair, tally: &mut Tally, label: &str, expect: Expect, commands: &[Vec<Vec<u8>>]) {
    for client in [&mut pair.cachyon, &mut pair.redis] {
        client.ok(&[b"DEL", b"k", b"k2"]);
        for command in commands {
            let mut args: Vec<&[u8]> = vec![&command[0], b"k"];
            args.extend(command[1..].iter().map(Vec::as_slice));
            client.ok(&args);
        }
    }
    let ours = pair.cachyon.dump(b"k");
    let theirs = pair.redis.dump(b"k");
    tally.cases += 1;
    tally.identical += usize::from(ours == theirs);
    if expect == Expect::Identical {
        tally.promised += 1;
        assert!(ours == theirs, "{label}: dumps differ, {}", difference(&ours, &theirs));
    }
    assert_eq!(ours[0], theirs[0], "{label}: the encodings differ");
    let reply = pair.redis.call(&[b"RESTORE", b"k2", b"0", &ours]);
    assert_eq!(reply, Resp::ok(), "{label}: Redis refused Cachyon's dump {}", hex(&ours));
    let reply = pair.cachyon.call(&[b"RESTORE", b"k2", b"0", &theirs]);
    assert_eq!(reply, Resp::ok(), "{label}: Cachyon refused Redis's dump {}", hex(&theirs));
    let value = pair.redis.contents(b"k");
    assert_eq!(pair.redis.contents(b"k2"), value, "{label}: Redis read Cachyon's dump differently");
    assert_eq!(pair.cachyon.contents(b"k"), value, "{label}: the servers built different values");
    assert_eq!(pair.cachyon.contents(b"k2"), value, "{label}: Cachyon read Redis's dump differently");
}

fn command(name: &str, args: &[Vec<u8>]) -> Vec<Vec<u8>> {
    let mut command = vec![name.as_bytes().to_vec()];
    command.extend_from_slice(args);
    command
}

fn one_each(name: &str, args: &[Vec<u8>]) -> Vec<Vec<Vec<u8>>> {
    args.iter().map(|arg| command(name, std::slice::from_ref(arg))).collect()
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn dumps_cross_restore() {
    let Some(mut pair) = pair().await else { return };
    let pair = &mut pair;
    let mut tally = Tally { cases: 0, identical: 0, promised: 0 };
    let tally = &mut tally;
    let mut rng = Rng(0x9e37_79b9_7f4a_7c15);
    use Expect::*;

    // Strings.
    for _ in 0..400 {
        let value = rng.text();
        case(pair, tally, &format!("string of {} bytes {:?}", value.len(), lossy(&value)), Identical, &[command("SET", &[value])]);
    }

    // Lists: pushed at the tail one element at a time (identical), all at
    // once, and at the head.
    for round in 0..120 {
        let count = rng.pick(&[1usize, 2, 5, 30, 200, 1500]);
        let longest = rng.pick(&[5usize, 50, 300, 3000, 9000]);
        let elements: Vec<Vec<u8>> = (0..count)
            .map(|_| {
                let mut element = rng.text();
                element.truncate(longest);
                element
            })
            .collect();
        let label = format!("list {round} of {count} up to {longest} bytes");
        case(pair, tally, &format!("{label}, RPUSH one at a time"), Identical, &one_each("RPUSH", &elements));
        case(pair, tally, &format!("{label}, one RPUSH"), RoundTrip, &[command("RPUSH", &elements)]);
        case(pair, tally, &format!("{label}, LPUSH one at a time"), RoundTrip, &one_each("LPUSH", &elements));
    }
    // Around the limits of a listpack node.
    let sizes: &[&[usize]] = &[
        &[8185], &[8186], &[8192], &[8193], &[4090, 4091], &[4090, 4092], &[4090, 4096], &[1, 8190, 1],
        &[1, 8100, 1], &[9000, 1, 1], &[1, 9000], &[8184, 1], &[8183, 1], &[8183, 2], &[0, 0, 0], &[9000, 9000],
        &[8192, 8192, 1], &[4000, 4000, 4000, 4000], &[8170, 1, 1, 1, 1, 1, 1, 1, 1, 1],
    ];
    for sizes in sizes {
        let elements: Vec<Vec<u8>> = sizes.iter().map(|&size| vec![b'x'; size]).collect();
        case(pair, tally, &format!("list of sizes {sizes:?}"), Identical, &one_each("RPUSH", &elements));
    }
    for (size, count) in [(100, 200), (9, 3000), (1, 9000), (3, 4000), (0, 9000), (63, 500), (64, 500), (4095, 9), (4096, 9)] {
        let elements = vec![vec![b'x'; size]; count];
        case(pair, tally, &format!("list of {count} of {size} bytes"), Identical, &one_each("RPUSH", &elements));
    }
    for (label, numbers) in [
        ("small", (0..5000i64).collect::<Vec<_>>()),
        ("large", (0..5000i64).map(|i| i * 7919 - 10_000_000).collect()),
        ("huge", (0..3000i64).map(|i| i * 3_000_000_000_000_007 - (1 << 62)).collect()),
    ] {
        let elements: Vec<Vec<u8>> = numbers.iter().map(|n| n.to_string().into_bytes()).collect();
        case(pair, tally, &format!("list of {label} integers"), Identical, &one_each("RPUSH", &elements));
    }

    // Sets of integers: an intset (sorted, so identical) up to 512 members.
    for (count, low, span) in [
        (1usize, 0i64, 10u64), (3, -5, 10), (100, -30_000, 60_000), (512, -30_000, 60_000), (513, -30_000, 60_000),
        (10, -70_000, 140_000), (10, -(1 << 40), 1 << 41), (2, 1 << 62, 1 << 62), (512, -(1 << 62), 1 << 63), (300, 0, 400),
    ] {
        let mut members: Vec<i64> = Vec::new();
        while members.len() < count {
            let member = low + (rng.next() % span) as i64;
            if !members.contains(&member) {
                members.push(member);
            }
        }
        let members: Vec<Vec<u8>> = members.iter().map(|n| n.to_string().into_bytes()).collect();
        let expect = if count <= 512 { Identical } else { RoundTrip };
        case(pair, tally, &format!("set of {count} integers from {low}"), expect, &[command("SADD", &members)]);
        case(pair, tally, &format!("set of {count} integers from {low}, one at a time"), expect, &one_each("SADD", &members));
    }
    // Listpack sets: in insertion order while nothing is removed.
    for count in [1usize, 2, 5, 64, 128] {
        let members: Vec<Vec<u8>> = (0..count).map(|i| format!("member-{i}").into_bytes()).collect();
        case(pair, tally, &format!("set of {count} strings"), Identical, &[command("SADD", &members)]);
        case(pair, tally, &format!("set of {count} strings, one at a time"), Identical, &one_each("SADD", &members));
    }
    let mixed: Vec<Vec<u8>> = ["b", "7", "a", "-70000", "c", "12345678901", "007", ""].iter().map(|m| m.as_bytes().to_vec()).collect();
    case(pair, tally, "set of strings and integers", Identical, &one_each("SADD", &mixed));
    case(pair, tally, "set with a member of 64 bytes", Identical, &[command("SADD", &[vec![b'x'; 64], b"b".to_vec()])]);
    case(pair, tally, "set of one long member", Identical, &[command("SADD", &[vec![b'x'; 65]])]);
    // In whatever order: an intset turned listpack, a removal, hash tables.
    let text = |items: &[&str]| -> Vec<Vec<u8>> { items.iter().map(|item| item.as_bytes().to_vec()).collect() };
    case(pair, tally, "set of integers, then a string", RoundTrip, &[command("SADD", &text(&["3", "1", "2"])), command("SADD", &text(&["a"]))]);
    case(pair, tally, "set after a removal", RoundTrip, &[command("SADD", &text(&["a", "b", "c", "d"])), command("SREM", &text(&["a"]))]);
    let many: Vec<Vec<u8>> = (0..129).map(|i| format!("member-{i}").into_bytes()).collect();
    case(pair, tally, "set of 129 strings", RoundTrip, &[command("SADD", &many)]);
    case(pair, tally, "set with a long member", RoundTrip, &[command("SADD", &[vec![b'x'; 65], b"b".to_vec(), b"12".to_vec()])]);
    let big: Vec<Vec<u8>> = (0..3000).map(|_| rng.text()).map(|mut m| { m.truncate(200); m }).collect();
    case(pair, tally, "set of 3000 strings", RoundTrip, &[command("SADD", &big)]);

    // Hashes: one field is identical, more are in no particular order.
    for value in [b"v".to_vec(), b"12345".to_vec(), vec![b'v'; 64], vec![b'v'; 65], b"abcdefghijklmnopqrstuvwxyz".repeat(40)] {
        case(pair, tally, &format!("hash of one field of {} bytes", value.len()), Identical, &[command("HSET", &[b"f".to_vec(), value])]);
    }
    case(pair, tally, "hash of one long field", Identical, &[command("HSET", &[vec![b'f'; 65], b"v".to_vec()])]);
    for count in [2usize, 5, 100, 512, 513, 2000] {
        for longest in [3usize, 64, 65, 500] {
            let mut pairs = Vec::new();
            for i in 0..count {
                pairs.push(format!("field-{i}").into_bytes());
                let mut value = rng.text();
                value.truncate(longest);
                pairs.push(value);
            }
            case(pair, tally, &format!("hash of {count} fields up to {longest} bytes"), RoundTrip, &[command("HSET", &pairs)]);
        }
    }

    // Hashes with field expiries. One field is identical, whether it has an
    // expiry or lost it again; so is a hash built one field at a time with
    // ever later expiries, which is the order Redis keeps it in.
    let at = |seconds: u64| (4_000_000_000 + seconds).to_string().into_bytes();
    let expire = |seconds: u64, fields: &[Vec<u8>]| {
        let mut args = vec![at(seconds), b"FIELDS".to_vec(), fields.len().to_string().into_bytes()];
        args.extend_from_slice(fields);
        command("HEXPIREAT", &args)
    };
    let fields_word = |count: usize| vec![b"FIELDS".to_vec(), count.to_string().into_bytes()];
    for value in [b"v".to_vec(), b"12345".to_vec(), vec![b'v'; 64], vec![b'v'; 65], b"abcdefghijklmnopqrstuvwxyz".repeat(40)] {
        let label = format!("hash of one expiring field of {} bytes", value.len());
        let set = command("HSET", &[b"f".to_vec(), value]);
        case(pair, tally, &label, Identical, &[set.clone(), expire(7, &[b"f".to_vec()])]);
        let persist = command("HPERSIST", &[fields_word(1), vec![b"f".to_vec()]].concat());
        case(pair, tally, &format!("{label}, made to stay"), RoundTrip, &[set, expire(7, &[b"f".to_vec()]), persist]);
    }
    let mut setex = vec![b"PXAT".to_vec(), b"4000000000123".to_vec()];
    setex.extend(fields_word(1));
    setex.extend([b"f".to_vec(), b"v".to_vec()]);
    case(pair, tally, "hash of one field set with its expiry", Identical, &[command("HSETEX", &setex)]);
    let mut ascending = Vec::new();
    for i in 0..20u64 {
        let field = format!("field-{i}").into_bytes();
        ascending.push(command("HSET", &[field.clone(), format!("value-{i}").into_bytes()]));
        ascending.push(expire(i * 10, &[field]));
    }
    case(pair, tally, "hash of fields with ever later expiries", Identical, &ascending);
    for count in [2usize, 5, 100, 512, 513, 2000] {
        for longest in [3usize, 64, 65, 500] {
            let mut pairs = Vec::new();
            let mut some = Vec::new();
            for i in 0..count {
                let field = format!("field-{i}").into_bytes();
                if rng.below(3) != 0 {
                    some.push(field.clone());
                }
                pairs.push(field);
                let mut value = rng.text();
                value.truncate(longest);
                pairs.push(value);
            }
            let all: Vec<Vec<u8>> = pairs.iter().step_by(2).cloned().collect();
            let label = format!("hash of {count} fields up to {longest} bytes");
            let set = command("HSET", &pairs);
            case(pair, tally, &format!("{label}, all expiring"), RoundTrip, &[set.clone(), expire(5, &all)]);
            if !some.is_empty() {
                let mut builds = vec![set.clone(), expire(50, &some)];
                // Other times for some of them, and none again for a few.
                for (round, field) in some.iter().enumerate().filter(|(round, _)| round % 3 == 0).take(40) {
                    builds.push(expire(round as u64, std::slice::from_ref(field)));
                }
                let stay: Vec<Vec<u8>> = some.iter().step_by(7).cloned().collect();
                builds.push(command("HPERSIST", &[fields_word(stay.len()), stay].concat()));
                case(pair, tally, &format!("{label}, some expiring"), RoundTrip, &builds);
                // Every expiry taken away again: Redis remembers there were some.
                let persist = command("HPERSIST", &[fields_word(some.len()), some.clone()].concat());
                case(pair, tally, &format!("{label}, none expiring any more"), RoundTrip, &[set, expire(50, &some), persist]);
            }
        }
    }

    // Sets with member expiries. Identical while no two members have the
    // same expiry, those without one were added in order, and none was
    // removed or had an expiry before: Redis keeps the members soonest
    // first, then those with none as they came.
    let expire = |seconds: u64, members: &[Vec<u8>]| {
        let mut args = vec![at(seconds), b"MEMBERS".to_vec(), members.len().to_string().into_bytes()];
        args.extend_from_slice(members);
        command("SEXPIREAT", &args)
    };
    let members_word = |count: usize| vec![b"MEMBERS".to_vec(), count.to_string().into_bytes()];
    for member in [b"m".to_vec(), b"12345".to_vec(), b"-7".to_vec(), vec![b'm'; 64], vec![b'm'; 65], b"abcdefghijklmnopqrstuvwxyz".repeat(40)] {
        let label = format!("set of one expiring member of {} bytes", member.len());
        let add = command("SADD", std::slice::from_ref(&member));
        case(pair, tally, &label, Identical, &[add.clone(), expire(7, std::slice::from_ref(&member))]);
        let persist = command("SPERSIST", &[members_word(1), vec![member.clone()]].concat());
        case(pair, tally, &format!("{label}, made to stay"), Identical, &[add, expire(7, std::slice::from_ref(&member)), persist]);
        let mut addex = vec![b"PXAT".to_vec(), b"4000000000123".to_vec()];
        addex.extend(members_word(1));
        addex.push(member);
        case(pair, tally, &format!("{label}, added with it"), Identical, &[command("SADDEX", &addex)]);
    }
    let mut ascending = Vec::new();
    for i in 0..20u64 {
        let member = format!("member-{i}").into_bytes();
        ascending.push(command("SADD", std::slice::from_ref(&member)));
        ascending.push(expire(i * 10, &[member]));
    }
    case(pair, tally, "set of members with ever later expiries", Identical, &ascending);
    let ten: Vec<Vec<u8>> = (0..10).map(|i| format!("member-{i}").into_bytes()).collect();
    let mut some_of_ten = vec![command("SADD", &ten)];
    for (seconds, index) in [(50, 7usize), (10, 2), (30, 9), (20, 0)] {
        some_of_ten.push(expire(seconds, &ten[index..=index]));
    }
    case(pair, tally, "set of ten members, four expiring", Identical, &some_of_ten);
    case(pair, tally, "set of integers, one expiring", Identical, &[
        command("SADD", &text(&["5", "-7", "300"])),
        expire(3, &text(&["-7"])),
    ]);
    for count in [2usize, 5, 100, 128, 129, 600] {
        for longest in [12usize, 64, 65] {
            let mut all = Vec::new();
            let mut some = Vec::new();
            for i in 0..count {
                let mut member = format!("member-{i}-").into_bytes();
                member.extend(rng.text());
                member.truncate(longest);
                if rng.below(3) != 0 {
                    some.push(member.clone());
                }
                all.push(member);
            }
            let label = format!("set of {count} members up to {longest} bytes");
            let add = command("SADD", &all);
            case(pair, tally, &format!("{label}, all expiring"), RoundTrip, &[add.clone(), expire(5, &all)]);
            if !some.is_empty() {
                let mut builds = vec![add.clone(), expire(50, &some)];
                // Other times for some of them, and none again for a few.
                for (round, member) in some.iter().enumerate().filter(|(round, _)| round % 3 == 0).take(40) {
                    builds.push(expire(round as u64, std::slice::from_ref(member)));
                }
                let stay: Vec<Vec<u8>> = some.iter().step_by(7).cloned().collect();
                builds.push(command("SPERSIST", &[members_word(stay.len()), stay].concat()));
                case(pair, tally, &format!("{label}, some expiring"), RoundTrip, &builds);
                // Carried into a set made from this one.
                builds.push(command("SUNIONSTORE", &[b"k".to_vec()]));
                case(pair, tally, &format!("{label}, some expiring, stored"), RoundTrip, &builds);
                // Every expiry taken away again: Redis remembers there were some.
                let persist = command("SPERSIST", &[members_word(some.len()), some.clone()].concat());
                case(pair, tally, &format!("{label}, none expiring any more"), RoundTrip, &[add, expire(50, &some), persist]);
            }
        }
    }
    // Sets of integers, which stop being intsets.
    for count in [3usize, 128, 129, 512] {
        let numbers: Vec<Vec<u8>> = (0..count).map(|i| (i as i64 * 7919 - 100_000).to_string().into_bytes()).collect();
        let timed: Vec<Vec<u8>> = numbers.iter().step_by(5).cloned().collect();
        let label = format!("set of {count} integers, some expiring");
        case(pair, tally, &label, RoundTrip, &[command("SADD", &numbers), expire(9, &timed)]);
    }

    // Sorted sets: ordered by score in both encodings, so always identical.
    for count in [1usize, 3, 20, 128, 129, 400, 3000] {
        for longest in [10usize, 64, 65] {
            let mut pairs = Vec::new();
            for i in 0..count {
                pairs.push(rng.score());
                let mut member = format!("m{i}-").into_bytes();
                member.extend(rng.text());
                member.truncate(longest);
                pairs.push(member);
            }
            let label = format!("sorted set of {count} members up to {longest} bytes");
            case(pair, tally, &label, Identical, &[command("ZADD", &pairs)]);
            if count <= 400 {
                let singly: Vec<Vec<Vec<u8>>> = pairs.chunks(2).map(|pair| command("ZADD", pair)).collect();
                case(pair, tally, &format!("{label}, one at a time"), Identical, &singly);
            }
        }
    }
    case(pair, tally, "sorted set of integer members", Identical, &[command("ZADD", &text(&["1", "10", "2", "-5", "3", "007", "1", "9"]))]);
    case(pair, tally, "sorted set after updates and removals", Identical, &[
        command("ZADD", &text(&["1", "a", "2", "b", "3", "c", "4", "d"])),
        command("ZADD", &text(&["0.5", "c"])),
        command("ZREM", &text(&["a"])),
        command("ZINCRBY", &text(&["2.25", "d"])),
    ]);

    // Payloads no command here builds: scores of -0, which Redis keeps in a
    // large sorted set and in a listpack that spells them out, and turns
    // into 0 where it packs the set into a listpack itself; and the types
    // Redis wrote before version 7.
    let negative_zero = (-0f64).to_le_bytes();
    let long = [&b"\x40\x41"[..], &[b'x'; 65]].concat();
    let bodies: [(&str, Vec<u8>); 7] = [
        ("binary -0, small", [&b"\x05\x02\x01a"[..], &negative_zero, b"\x01b", &negative_zero].concat()),
        ("binary -0, long member", [&b"\x05\x02"[..], &long, &negative_zero, b"\x01b", &negative_zero].concat()),
        ("text -0, small", b"\x03\x02\x01a\x02-0\x01b\x02-0".to_vec()),
        ("text -0, long member", [&b"\x03\x02"[..], &long, b"\x02-0\x01b\x02-0"].concat()),
        ("listpack -0", b"\x11\x14\x14\x00\x00\x00\x04\x00\x81a\x02\x82-0\x03\x81b\x02\x810\x02\xff".to_vec()),
        ("old list", b"\x01\x03\x01a\xc0\x07\x00".to_vec()),
        ("old sorted set", b"\x03\x04\x01a\x031.5\x01b\xff\x01c\xfe\x01d\x041e30".to_vec()),
    ];
    for (label, body) in bodies {
        let payload = sealed(&body);
        for client in [&mut pair.cachyon, &mut pair.redis] {
            client.ok(&[b"DEL", b"k"]);
            assert_eq!(client.call(&[b"RESTORE", b"k", b"0", &payload]), Resp::ok(), "{label}");
        }
        assert_eq!(pair.cachyon.contents(b"k"), pair.redis.contents(b"k"), "{label}");
    }

    eprintln!(
        "dumps_cross_restore: {} values cross-restored; {} dumps byte-identical, {} of them promised",
        tally.cases, tally.identical, tally.promised
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn strings_dump_identically() {
    let Some(mut pair) = pair().await else { return };
    let mut rng = Rng(0x0123_4567_89ab_cdef);
    let mut compressed = 0;
    let total = 6000;
    for round in 0..total {
        let value = rng.text();
        pair.cachyon.ok(&[b"SET", b"s", &value]);
        pair.redis.ok(&[b"SET", b"s", &value]);
        let ours = pair.cachyon.dump(b"s");
        let theirs = pair.redis.dump(b"s");
        compressed += usize::from(theirs[1] == 0xc3);
        assert!(
            ours == theirs,
            "string {round} of {} bytes {:?}: dumps differ, {}",
            value.len(),
            lossy(&value),
            difference(&ours, &theirs)
        );
    }
    assert!(compressed > total / 4, "only {compressed} strings were compressed");
    eprintln!("strings_dump_identically: {total} strings, {compressed} of them LZF-compressed");
}

fn words(line: &str) -> Vec<Vec<u8>> {
    line.split(' ').map(|word| word.as_bytes().to_vec()).collect()
}

/// A random history of one stream, key `x`, as commands. Without `groups`
/// it has no consumer in it, so nothing of it depends on a clock.
fn stream_history(rng: &mut Rng, groups: bool) -> Vec<Vec<Vec<u8>>> {
    // Far in the future, so that an idempotent message stays remembered.
    let base: u64 = if groups { 99_999_999_990_000 } else { 0 };
    let (mut ms, mut seq) = (base + 1 + rng.below(4) as u64, 0u64);
    let mut ops: Vec<Vec<Vec<u8>>> = Vec::new();
    let mut ids: Vec<String> = Vec::new();
    let mut made: Vec<&str> = Vec::new();
    let large = rng.below(10) < 3;
    let policies = ["KEEPREF", "DELREF", "ACKED"];
    let names = ["g1", "g2", "7", "gggggggggggggggggggggggggggggg"];
    let consumers = ["alice", "bob", "12", "cccccccccccccccccccccccccccccccccccccccc"];
    let steps = rng.pick(&[3usize, 10, 40, 150, 320]);
    for _ in 0..steps {
        let roll = rng.below(100);
        let some = |rng: &mut Rng, ids: &[String]| ids[rng.below(ids.len())].clone();
        if roll < 45 || ids.is_empty() {
            if rng.below(2) == 0 {
                ms += 1 + rng.below(3) as u64;
                seq = rng.below(3) as u64;
            } else {
                seq += 1 + rng.below(2) as u64;
            }
            let id = format!("{ms}-{seq}");
            let mut op = words("XADD x");
            if rng.below(12) == 0 {
                if rng.below(3) == 0 {
                    op.push(rng.pick(&policies).as_bytes().to_vec());
                }
                let trim = match rng.below(5) {
                    0 => format!("MAXLEN {}", rng.below(30)),
                    1 => format!("MAXLEN ~ {}", rng.below(120)),
                    2 => format!("MINID {}-0", ms.saturating_sub(rng.below(30) as u64)),
                    3 => format!("MINID ~ {}-0", ms.saturating_sub(rng.below(30) as u64)),
                    _ => "MAXLEN ~ 50 LIMIT 10".to_string(),
                };
                op.extend(words(&trim));
            }
            op.push(id.clone().into_bytes());
            match rng.below(8) {
                0 | 1 => op.extend(words("a 1")),
                2 => op.extend(words("a 2 b x")),
                3 => op.extend(words(&format!("f{} {}", rng.below(3), rng.below(3000) as i64 - 5))),
                4 => op.extend([b"k".to_vec(), vec![b'v'; rng.below(70)]]),
                5 => op.extend(words("a 1 a 2")),
                6 => op.extend([Vec::new(), Vec::new()]),
                _ => op.extend(words(&format!("n {}", rng.next() as i64 >> rng.below(64)))),
            }
            if large && rng.below(2) == 0 {
                op.truncate(op.len() - 2);
                op.extend([b"blob".to_vec(), vec![b'z'; 100 + rng.below(1400)]]);
            }
            ops.push(op);
            ids.push(id);
        } else if roll < 53 {
            let mut op = words("XDEL x");
            for _ in 0..1 + rng.below(3) {
                op.push(some(rng, &ids).into_bytes());
            }
            ops.push(op);
        } else if roll < 58 {
            let line = match rng.below(4) {
                0 => format!("XTRIM x MAXLEN {}", rng.below(60)),
                1 => format!("XTRIM x MAXLEN ~ {}", rng.below(200)),
                2 => format!("XTRIM x MINID {}-0", ms.saturating_sub(rng.below(40) as u64)),
                _ => format!("XTRIM x MAXLEN {} {}", rng.below(60), rng.pick(&policies)),
            };
            ops.push(words(&line));
        } else if roll < 64 {
            let name = rng.pick(&names);
            let from = match rng.below(3) {
                0 => "0".to_string(),
                1 => "$".to_string(),
                _ => format!("{}-0", base + rng.below((ms - base) as usize + 2) as u64),
            };
            let read = if rng.below(3) == 0 { format!(" ENTRIESREAD {}", rng.below(20)) } else { String::new() };
            ops.push(words(&format!("XGROUP CREATE x {name} {from}{read}")));
            made.push(name);
        } else if roll < 67 {
            let last = format!("{}-{seq}", ms + rng.below(3) as u64);
            ms = last.split('-').next().and_then(|ms| ms.parse().ok()).unwrap();
            let counters = match rng.below(2) {
                0 => format!(" ENTRIESADDED {} MAXDELETEDID {}-0", rng.below(500), base + rng.below((ms - base) as usize + 1) as u64),
                _ => String::new(),
            };
            ops.push(words(&format!("XSETID x {last}{counters}")));
        } else if roll < 69 {
            ops.push(words(&format!("XDELEX x {} IDS 1 {}", rng.pick(&policies), some(rng, &ids))));
        } else if roll < 71 {
            ops.push(words(&format!("XCFGSET x IDMP-DURATION {} IDMP-MAXSIZE {}", 1000 + rng.below(500), 1 + rng.below(6))));
        } else if made.is_empty() {
            continue;
        } else if roll < 74 {
            let from = if rng.below(2) == 0 { "0" } else { "$" };
            ops.push(words(&format!("XGROUP SETID x {} {from}", rng.pick(&made))));
        } else if roll < 75 {
            ops.push(words(&format!("XGROUP DESTROY x {}", rng.pick(&made))));
        } else if !groups {
            continue;
        } else if roll < 84 {
            let count = 1 + rng.below(5);
            ops.push(words(&format!("XREADGROUP GROUP {} {} COUNT {count} STREAMS x >", rng.pick(&made), rng.pick(&consumers))));
        } else if roll < 87 {
            ops.push(words(&format!("XACK x {} {} {}", rng.pick(&made), some(rng, &ids), some(rng, &ids))));
        } else if roll < 91 {
            let mut line = format!("XCLAIM x {} {} 0 {} {}", rng.pick(&made), rng.pick(&consumers), some(rng, &ids), some(rng, &ids));
            if rng.below(5) < 3 {
                line += &format!(" TIME {}", 1 + rng.below(9000));
            }
            if rng.below(5) < 2 {
                line += &format!(" RETRYCOUNT {}", rng.below(9));
            }
            if rng.below(5) < 2 {
                line += " FORCE";
            }
            if rng.below(3) == 0 {
                line += " JUSTID";
            }
            ops.push(words(&line));
        } else if roll < 95 {
            let how = rng.pick(&["SILENT", "FAIL", "FATAL"]);
            let mut line = format!("XNACK x {} {how} IDS 2 {} {}", rng.pick(&made), some(rng, &ids), some(rng, &ids));
            if rng.below(5) < 2 {
                line += &format!(" RETRYCOUNT {}", rng.below(9));
            }
            if rng.below(3) == 0 {
                line += " FORCE";
            }
            ops.push(words(&line));
        } else if roll < 96 {
            ops.push(words(&format!("XACKDEL x {} {} IDS 1 {}", rng.pick(&made), rng.pick(&policies), some(rng, &ids))));
        } else if roll < 97 {
            let what = rng.pick(&["CREATECONSUMER", "DELCONSUMER"]);
            ops.push(words(&format!("XGROUP {what} x {} {}", rng.pick(&made), rng.pick(&consumers))));
        } else if roll < 98 {
            let just = if rng.below(2) == 0 { " JUSTID" } else { "" };
            ops.push(words(&format!("XAUTOCLAIM x {} {} 0 0 COUNT {}{just}", rng.pick(&made), rng.pick(&consumers), 1 + rng.below(4))));
        } else {
            let producer = rng.pick(&["p1", "p2", "33", "qqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqq"]);
            let iid = match rng.below(3) {
                0 => format!("i{}", rng.below(8)),
                1 => rng.below(200_000).to_string(),
                _ => "x".repeat(40),
            };
            ops.push(words(&format!("XIDMPRECORD x {producer} {iid} {}", some(rng, &ids))));
        }
    }
    ops
}

/// What a `CLAIM` read handed over, without the idle times in it.
fn claimed(reply: &Resp) -> Vec<Vec<u8>> {
    let mut rows = Vec::new();
    if let Resp::Array(streams) = reply {
        for stream in streams {
            let Resp::Array(parts) = stream else { continue };
            let Some(Resp::Array(entries)) = parts.get(1) else { continue };
            for entry in entries {
                let Resp::Array(fields) = entry else { continue };
                rows.push(fields.iter().take(2).chain(fields.get(3)).flat_map(Resp::to_bytes).collect());
            }
        }
    } else {
        rows.push(reply.to_bytes());
    }
    rows
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn streams_dump_and_cross_restore() {
    let Some(mut pair) = pair().await else { return };
    let pair = &mut pair;
    let mut rng = Rng(0x00dd_57ea_40f5_eed5);
    let (mut identical, mut nodes, mut pending) = (0, 0, 0);
    let rounds = 500;
    for round in 0..rounds {
        let groups = round % 2 == 1;
        let history = stream_history(&mut rng, groups);
        for client in [&mut pair.cachyon, &mut pair.redis] {
            client.ok(&[b"DEL", b"x", b"x2", b"x3"]);
        }
        for (step, op) in history.iter().enumerate() {
            let args: Vec<&[u8]> = op.iter().map(Vec::as_slice).collect();
            let (theirs, ours) = (pair.redis.call(&args), pair.cachyon.call(&args));
            let line: Vec<String> = args.iter().map(|arg| lossy(arg)).collect();
            assert_eq!(ours, theirs, "stream {round}, step {step}: {}", line.join(" "));
        }
        let label = format!("stream {round} of {} commands", history.len());
        let (theirs, ours) = (pair.redis.dump(b"x"), pair.cachyon.dump(b"x"));
        if !groups {
            assert!(ours == theirs, "{label}: dumps differ, {}", difference(&ours, &theirs));
            identical += 1;
        }
        // Nothing of these depends on when a consumer was served.
        for view in ["XINFO STREAM x", "XRANGE x - +", "XINFO GROUPS x", "XLEN x"] {
            let args = words(view);
            let args: Vec<&[u8]> = args.iter().map(Vec::as_slice).collect();
            assert_eq!(pair.cachyon.call(&args), pair.redis.call(&args), "{label}: {view}");
        }
        if let Resp::Array(info) = pair.redis.call(&[b"XINFO", b"STREAM", b"x"]) {
            if let Some(Resp::Integer(keys)) = info.get(3) {
                nodes += keys;
            }
        }
        // Each server's dump, restored on both, dumps again as itself and
        // reads the same on both.
        for (key, payload, whose) in [(&b"x2"[..], &theirs, "Redis's"), (b"x3", &ours, "Cachyon's")] {
            let reply = pair.redis.call(&[b"RESTORE", key, b"0", payload]);
            assert_eq!(reply, Resp::ok(), "{label}: Redis refused {whose} dump {}", hex(payload));
            let reply = pair.cachyon.call(&[b"RESTORE", key, b"0", payload]);
            assert_eq!(reply, Resp::ok(), "{label}: Cachyon refused {whose} dump {}", hex(payload));
            let again = pair.redis.dump(key);
            assert!(again == *payload, "{label}: Redis dumps {whose} dump otherwise, {}", difference(&again, payload));
            let again = pair.cachyon.dump(key);
            assert!(again == *payload, "{label}: Cachyon dumps {whose} dump otherwise, {}", difference(&again, payload));
            for view in [&[&b"XINFO"[..], b"STREAM", key, b"FULL"][..], &[b"XRANGE", key, b"-", b"+"], &[b"XREVRANGE", key, b"+", b"-"]] {
                assert_eq!(pair.cachyon.call(view), pair.redis.call(view), "{label}: {whose} dump read back");
            }
            if groups {
                // Who is offered what to claim, and in which order.
                for group in ["g1", "g2", "7", "gggggggggggggggggggggggggggggg"] {
                    let read: [&[u8]; 11] =
                        [b"XREADGROUP", b"GROUP", group.as_bytes(), b"zed", b"COUNT", b"7", b"CLAIM", b"0", b"STREAMS", key, b">"];
                    let (theirs, ours) = (pair.redis.call(&read), pair.cachyon.call(&read));
                    assert_eq!(claimed(&ours), claimed(&theirs), "{label}: claiming from {group} of {whose} dump");
                    let summary: [&[u8]; 3] = [b"XPENDING", key, group.as_bytes()];
                    let (theirs, ours) = (pair.redis.call(&summary), pair.cachyon.call(&summary));
                    assert_eq!(ours, theirs, "{label}: pending in {group} of {whose} dump");
                    if let Resp::Array(parts) = theirs {
                        if let Some(Resp::Integer(count)) = parts.first() {
                            pending += count;
                        }
                    }
                }
            } else {
                // The nodes go on being filled and cut alike.
                for step in 0..rng.pick(&[0u64, 5, 130]) {
                    let line = match rng.below(6) {
                        0 => format!("XTRIM x2 MAXLEN ~ {}", rng.below(150)),
                        _ => format!("XADD x2 999999999999-{} a {step}", step + 1),
                    };
                    let args = words(&line.replace("x2", &lossy(key)));
                    let args: Vec<&[u8]> = args.iter().map(Vec::as_slice).collect();
                    assert_eq!(pair.cachyon.call(&args), pair.redis.call(&args), "{label}: {line}");
                }
                let (theirs, ours) = (pair.redis.dump(key), pair.cachyon.dump(key));
                assert!(ours == theirs, "{label}: dumps differ after more commands, {}", difference(&ours, &theirs));
            }
        }
    }
    assert!(identical == rounds / 2 && nodes > 300 && pending > 500, "{identical} identical, {nodes} nodes, {pending} pending");
    eprintln!(
        "streams_dump_and_cross_restore: {rounds} streams of {nodes} nodes; {identical} dumps byte-identical, \
         the rest (with {pending} pending entries) restored on both servers and dumped back unchanged"
    );
}

/// CRC-64/Jones, as in `src/commands/dump.rs`.
fn crc64(data: &[u8]) -> u64 {
    data.iter().fold(0u64, |mut crc, &byte| {
        crc ^= u64::from(byte);
        for _ in 0..8 {
            crc = if crc & 1 == 1 { (crc >> 1) ^ 0x95ac_9329_ac4b_c9b5 } else { crc >> 1 };
        }
        crc
    })
}

fn sealed(body: &[u8]) -> Vec<u8> {
    let mut payload = body.to_vec();
    payload.extend_from_slice(&[17, 0]);
    let crc = crc64(&payload);
    payload.extend_from_slice(&crc.to_le_bytes());
    payload
}

/// An element of a listpack to be written.
enum Packed {
    Number(i64),
    Text(Vec<u8>),
}

/// A listpack of `elements`, each in the shortest encoding it has.
fn listpack(elements: &[Packed]) -> Vec<u8> {
    let mut body = Vec::new();
    for element in elements {
        let start = body.len();
        match element {
            Packed::Number(n @ 0..=127) => body.push(*n as u8),
            Packed::Number(n @ -4096..=4095) => {
                let bits = (*n as u16) & 0x1fff;
                body.extend([0xc0 | (bits >> 8) as u8, bits as u8]);
            }
            Packed::Number(n @ -32768..=32767) => {
                body.push(0xf1);
                body.extend(&(*n as i16).to_le_bytes());
            }
            Packed::Number(n @ -8_388_608..=8_388_607) => {
                body.push(0xf2);
                body.extend(&n.to_le_bytes()[..3]);
            }
            Packed::Number(n @ -2_147_483_648..=2_147_483_647) => {
                body.push(0xf3);
                body.extend(&(*n as i32).to_le_bytes());
            }
            Packed::Number(n) => {
                body.push(0xf4);
                body.extend(&n.to_le_bytes());
            }
            Packed::Text(text) => {
                match text.len() {
                    len @ 0..=63 => body.push(0x80 | len as u8),
                    len => body.extend([0xe0 | (len >> 8) as u8, len as u8]),
                }
                body.extend(text);
            }
        }
        let len = body.len() - start;
        if len < 128 {
            body.push(len as u8);
        } else {
            body.extend([(len >> 7) as u8, (len & 0x7f) as u8 | 0x80]);
        }
    }
    let mut pack = ((6 + body.len() + 1) as u32).to_le_bytes().to_vec();
    pack.extend((elements.len() as u16).to_le_bytes());
    pack.extend(body);
    pack.push(0xff);
    pack
}

/// A length as RDB writes it.
fn rdb_len(len: u64) -> Vec<u8> {
    match len {
        0..=63 => vec![len as u8],
        64..=16383 => vec![0x40 | (len >> 8) as u8, len as u8],
        _ if len < 1 << 32 => [&[0x80][..], &(len as u32).to_be_bytes()].concat(),
        _ => [&[0x81][..], &len.to_be_bytes()].concat(),
    }
}

/// Payloads of sets with member expiries (types 34 and 35), each with one
/// thing wrong or one thing unusual about it. The reference, sanitizing,
/// refuses the first kind and reads the second.
fn made_up_sets() -> Vec<(&'static str, Vec<u8>)> {
    use Packed::{Number, Text};
    const T: i64 = 4_000_000_000_000;
    let text = |text: &str| Text(text.as_bytes().to_vec());
    // 34: the soonest expiry, then a listpack of members and expiries.
    let pack = |kind: u8, soonest: u64, elements: Vec<Packed>| {
        let blob = listpack(&elements);
        [&[kind][..], &soonest.to_le_bytes(), &rdb_len(blob.len() as u64), &blob].concat()
    };
    let small = |soonest: i64, elements: Vec<Packed>| pack(34, soonest as u64, elements);
    // 35: the soonest expiry, a count, then each member behind its expiry
    // counted from the soonest, plus one.
    let table_of = |kind: u8, soonest: u64, count: u64, members: &[(u64, &[u8])]| {
        let mut body = vec![kind];
        body.extend(soonest.to_le_bytes());
        body.extend(rdb_len(count));
        for (offset, member) in members {
            body.extend(rdb_len(*offset));
            body.extend(rdb_len(member.len() as u64));
            body.extend_from_slice(member);
        }
        body
    };
    let table = |soonest: u64, members: &[(u64, &[u8])]| table_of(35, soonest, members.len() as u64, members);
    let t = T as u64;
    let many: Vec<Packed> = (0..129i64).flat_map(|i| [Text(format!("m{i}").into_bytes()), Number(T + 1 + i)]).collect();
    let mut integer_member = table(t, &[(1, b"a")]);
    integer_member.truncate(integer_member.len() - 2);
    integer_member.extend([0xc0, 0x0c]);
    vec![
        ("34 as it should be", small(T + 1, vec![text("a"), Number(T + 1), text("b"), Number(T + 5), text("c"), Number(0)])),
        ("34 with no expiry at all", small(0, vec![text("a"), Number(0), text("b"), Number(0)])),
        ("34 with no soonest, but expiries", small(0, vec![text("a"), Number(T + 1), text("b"), Number(0)])),
        ("34 with a soonest too late", small(T + 9, vec![text("a"), Number(T + 1), text("b"), Number(0)])),
        ("34 with a soonest too soon", small(T - 9, vec![text("a"), Number(T + 1), text("b"), Number(0)])),
        ("34 with a soonest and no expiries", small(T, vec![text("a"), Number(0), text("b"), Number(0)])),
        ("34 with a huge soonest", pack(34, u64::MAX, vec![text("a"), Number(T + 1), text("b"), Number(0)])),
        ("34 later first", small(T + 1, vec![text("a"), Number(T + 5), text("b"), Number(T + 1)])),
        ("34 none first", small(T + 1, vec![text("a"), Number(0), text("b"), Number(T + 1)])),
        ("34 equal expiries", small(T + 1, vec![text("a"), Number(T + 1), text("b"), Number(T + 1)])),
        ("34 of three elements", small(T + 1, vec![text("a"), Number(T + 1), text("b")])),
        ("34 of one element", small(0, vec![text("a")])),
        ("34 empty", small(0, vec![])),
        ("34 a member twice", small(0, vec![text("a"), Number(0), text("a"), Number(0)])),
        ("34 a member twice, with expiries", small(T + 1, vec![text("a"), Number(T + 1), text("a"), Number(T + 2)])),
        ("34 an expiry that is text", small(0, vec![text("a"), text("x")])),
        ("34 an expiry that is the text of a number", small(T + 1, vec![text("a"), text("4000000000001")])),
        ("34 an expiry that is the text 0", small(0, vec![text("a"), text("0")])),
        ("34 a negative expiry", small(0, vec![text("a"), Number(-5)])),
        ("34 an expiry of 48 bits", pack(34, (1 << 48) - 1, vec![text("a"), Number((1 << 48) - 1)])),
        ("34 an expiry of 49 bits", pack(34, 1 << 48, vec![text("a"), Number(1 << 48)])),
        ("34 an expiry of 2^46", pack(34, 1 << 46, vec![text("a"), Number(1 << 46)])),
        ("34 an expiry in the past", small(1000, vec![text("a"), Number(1000), text("b"), Number(0)])),
        ("34 every expiry in the past", small(1000, vec![text("a"), Number(1000)])),
        ("34 members that are integers", small(T + 1, vec![Number(12), Number(T + 1), Number(-7), Number(0)])),
        ("34 an integer and its text", small(0, vec![Number(12), Number(0), text("12"), Number(0)])),
        ("34 a member that is the text of a number", small(0, vec![text("12"), Number(0)])),
        ("34 a member of 65 bytes", small(T + 1, vec![Text(vec![b'x'; 65]), Number(T + 1), text("b"), Number(0)])),
        ("34 of 129 members", small(T + 1, many)),
        ("34 an empty member", small(T + 1, vec![text(""), Number(T + 1)])),
        ("35 as it should be", table(t, &[(1, b"a"), (6, b"b"), (0, b"c")])),
        ("35 counted from 0", table(0, &[(1, b"a"), (6, b"b"), (0, b"c")])),
        ("35 with no expiry and no soonest", table(0, &[(0, b"a"), (0, b"b")])),
        ("35 with no expiry and a soonest", table(t, &[(0, b"a"), (0, b"b")])),
        ("35 without the soonest", table(t, &[(3, b"a"), (6, b"b")])),
        ("35 of no members", table(0, &[])),
        ("35 of no members, with a soonest", table(t, &[])),
        ("35 a member twice", table(t, &[(1, b"a"), (2, b"a")])),
        ("35 fewer members than it says", table_of(35, t, 2, &[(1, b"a")])),
        ("35 more members than it says", table_of(35, t, 1, &[(1, b"a"), (2, b"b")])),
        ("35 an expiry of 48 bits", table(t, &[((1 << 48) - t, b"a")])),
        ("35 an expiry of 49 bits", table(t, &[((1 << 48) - t + 1, b"a")])),
        ("35 a soonest of 49 bits", table(1 << 48, &[(1, b"a")])),
        ("35 a huge expiry", table(t, &[(u64::MAX, b"a")])),
        ("35 an expiry in the past", table(1000, &[(1, b"a"), (0, b"b")])),
        ("35 every expiry in the past", table(1000, &[(1, b"a")])),
        ("35 a member written as an integer", integer_member),
        ("35 a long member", table(t, &[(1, b"a"), (0, &[b'y'; 70])])),
        ("36 with the body of 34", pack(36, t + 1, vec![text("a"), Number(T + 1)])),
        ("37 with the body of 35", table_of(37, t, 1, &[(1, b"a")])),
        ("20 with the body of 34", pack(20, t + 1, vec![text("a"), Number(T + 1)])),
    ]
}

/// Sets the reference's `sanitize-dump-payload` back to `no` when dropped,
/// also when the test fails.
struct Sanitizing {
    addr: String,
}

impl Drop for Sanitizing {
    fn drop(&mut self) {
        Client::connect(&self.addr).call(&[b"CONFIG", b"SET", b"sanitize-dump-payload", b"no"]);
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn corrupt_payloads_are_judged_alike() {
    let Some(mut pair) = pair().await else { return };
    let pair = &mut pair;
    // Without this the reference accepts corrupt listpacks and intsets, and
    // reading them back can crash it.
    let reply = pair.redis.call(&[b"CONFIG", b"SET", b"sanitize-dump-payload", b"yes"]);
    if reply != Resp::ok() {
        eprintln!("skipped: the reference would not set sanitize-dump-payload: {reply:?}");
        return;
    }
    let _restore = Sanitizing { addr: std::env::var("CACHYON_COMPAT_REDIS").unwrap() };

    let text = |items: &[&str]| -> Vec<Vec<u8>> { items.iter().map(|item| item.as_bytes().to_vec()).collect() };
    let long = "x".repeat(65);
    let builds: Vec<Vec<Vec<u8>>> = vec![
        command("SET", &text(&["hello"])),
        command("SET", &text(&["12345"])),
        command("SET", &[vec![b'a'; 40]]),
        command("SET", &[b"abcdefghij".repeat(5)]),
        command("RPUSH", &text(&["a", "b", "c"])),
        command("RPUSH", &text(&["1", "-5", "4095", "70000", "9999999999", "hello", &"x".repeat(70)])),
        command("RPUSH", &[b"a".to_vec(), vec![b'x'; 9000], b"b".to_vec()]),
        command("RPUSH", &vec![b"a".to_vec(); 40]),
        command("RPUSH", &[vec![b'x'; 5000], vec![b'y'; 300]]),
        command("SADD", &text(&["1", "2", "3"])),
        command("SADD", &text(&["1", "70000", "-3"])),
        command("SADD", &text(&["1", "9999999999"])),
        command("SADD", &text(&["a", "b", "c"])),
        command("SADD", &text(&[&long, "b"])),
        command("SADD", &text(&["a", "1", "bb"])),
        command("HSET", &text(&["f1", "v1", "f2", "2"])),
        command("HSET", &text(&["f1", &long, "f2", "3"])),
        command("HSETEX", &text(&["PXAT", "4000000000123", "FIELDS", "2", "f1", "v1", "f2", "2"])),
        command("HSETEX", &text(&["PXAT", "4000000000123", "FIELDS", "2", "f1", &long, "f2", "3"])),
        command("ZADD", &text(&["1", "a", "2.5", "b", "-3", "c"])),
        command("ZADD", &text(&["1.5", &long, "-inf", "b", "inf", "c"])),
        command("ZADD", &text(&["1", "a", "1", "b", "inf", "c", "1e30", "d"])),
    ];
    let mut rng = Rng(0x5eed_5eed_5eed_5eed);
    let (mut total, mut accepted, mut unordered) = (0, 0, 0);
    for build in &builds {
        pair.redis.ok(&[b"DEL", b"src"]);
        let mut args: Vec<&[u8]> = vec![&build[0], b"src"];
        args.extend(build[1..].iter().map(Vec::as_slice));
        pair.redis.ok(&args);
        let payload = pair.redis.dump(b"src");
        let body = &payload[..payload.len() - 10];

        let mut corrupted: Vec<(String, Vec<u8>)> = Vec::new();
        for len in 0..body.len() {
            corrupted.push((format!("cut to {len} bytes"), body[..len].to_vec()));
        }
        let positions: Vec<usize> =
            if body.len() < 80 { (0..body.len()).collect() } else { (0..80).map(|_| rng.below(body.len())).collect() };
        for at in positions {
            let old = body[at];
            let values: Vec<u8> = if body.len() < 40 {
                (0..=255).collect()
            } else {
                vec![0, 1, 2, 0x7f, 0x80, 0xff, old ^ 1, old ^ 0x80, old.wrapping_add(1), rng.next() as u8]
            };
            for value in values {
                if value != old {
                    let mut bytes = body.to_vec();
                    bytes[at] = value;
                    corrupted.push((format!("byte {at} set to {value:#04x}"), bytes));
                }
            }
        }

        for (change, bytes) in corrupted {
            // A set whose members have an expiry of their own (34 and 35),
            // which a hash with field expiries reads as when its type byte
            // is changed, is left to the payloads made up for it below.
            // And a stream, which has its own rule below.
            if matches!(bytes.first(), Some(34 | 35 | 15 | 19 | 21 | 26 | 27)) {
                continue;
            }
            let label = format!("{} {:?}, {change}: {}", lossy(&build[0]), lossy(&build[1]), hex(&bytes));
            let payload = sealed(&bytes);
            pair.redis.ok(&[b"DEL", b"dst"]);
            pair.cachyon.ok(&[b"DEL", b"dst"]);
            let theirs = pair.redis.call(&[b"RESTORE", b"dst", b"0", &payload]);
            let ours = pair.cachyon.call(&[b"RESTORE", b"dst", b"0", &payload]);
            assert_eq!(ours, theirs, "{label}");
            total += 1;
            if ours != Resp::ok() {
                continue;
            }
            accepted += 1;
            // The one accepted payload the servers read differently: a
            // listpack sorted set whose entries are out of score order.
            // Redis keeps the listpack as it is; here it is sorted.
            if bytes.first() == Some(&17) {
                let ascending = pair.cachyon.call(&[b"ZRANGE", b"dst", b"0", b"-1"]);
                let kept = pair.redis.call(&[b"ZRANGE", b"dst", b"0", b"-1"]);
                if ascending != kept {
                    unordered += 1;
                    continue;
                }
            }
            assert_eq!(pair.cachyon.contents(b"dst"), pair.redis.contents(b"dst"), "{label}");
        }
    }
    assert!(total > 20_000 && accepted > 1_000, "{total} payloads, {accepted} accepted");
    eprintln!(
        "corrupt_payloads_are_judged_alike: {total} corrupted payloads, {accepted} accepted by both, \
         {unordered} of those sorted sets out of order"
    );

    // Sets with member expiries: payloads made up one fault at a time, and
    // a few without fault that no `DUMP` writes.
    let cases = made_up_sets();
    let (total, mut accepted) = (cases.len(), 0);
    for (label, body) in cases {
        let payload = sealed(&body);
        pair.redis.ok(&[b"DEL", b"dst"]);
        pair.cachyon.ok(&[b"DEL", b"dst"]);
        let theirs = pair.redis.call(&[b"RESTORE", b"dst", b"0", &payload]);
        let ours = pair.cachyon.call(&[b"RESTORE", b"dst", b"0", &payload]);
        assert_eq!(ours, theirs, "{label}: {}", hex(&body));
        if ours == Resp::ok() {
            accepted += 1;
            assert_eq!(pair.cachyon.contents(b"dst"), pair.redis.contents(b"dst"), "{label}");
        }
    }
    assert!(accepted > 10 && total - accepted > 10, "{total} payloads, {accepted} accepted");
    eprintln!(
        "corrupt_payloads_are_judged_alike: {total} made-up payloads of sets with member expiries, \
         {accepted} accepted by both and read alike, the others refused by both"
    );

    // Streams: what Redis refuses is refused, and what is accepted here
    // Redis accepts and reads the same. Redis also takes streams that no
    // commands could have built, which are refused here.
    let far = "99999999999990";
    let streams: Vec<Vec<String>> = vec![
        vec!["XADD src 1-1 a 1".into(), "XADD src 2-1 a 2 b x".into(), "XADD src 3-1 a 3".into(), "XDEL src 2-1".into()],
        vec![
            format!("XADD src {far}-1 a 1"),
            format!("XADD src {far}-2 a 2"),
            format!("XADD src {far}-3 a 3"),
            "XGROUP CREATE src g 0".into(),
            "XGROUP CREATE src h $".into(),
            "XREADGROUP GROUP g alice COUNT 2 STREAMS src >".into(),
            "XREADGROUP GROUP g bob COUNT 1 STREAMS src >".into(),
            format!("XNACK src g FAIL IDS 1 {far}-2"),
            format!("XIDMPRECORD src p first {far}-1"),
            format!("XIDMPRECORD src q second {far}-2"),
        ],
        vec!["XGROUP CREATE src g $ MKSTREAM".into()],
    ];
    let (mut total, mut accepted, mut stricter) = (0, 0, 0);
    for build in &streams {
        pair.redis.ok(&[b"DEL", b"src"]);
        for line in build {
            let args = words(line);
            let args: Vec<&[u8]> = args.iter().map(Vec::as_slice).collect();
            pair.redis.ok(&args);
        }
        let payload = pair.redis.dump(b"src");
        let body = &payload[..payload.len() - 10];
        let mut corrupted: Vec<(String, Vec<u8>)> = Vec::new();
        for len in 0..body.len() {
            corrupted.push((format!("cut to {len} bytes"), body[..len].to_vec()));
        }
        for at in 0..body.len() {
            let old = body[at];
            for value in [0, 1, 2, 0x7f, 0x80, 0xff, old ^ 1, old ^ 0x80, old.wrapping_add(1), rng.next() as u8] {
                if value != old {
                    let mut bytes = body.to_vec();
                    bytes[at] = value;
                    corrupted.push((format!("byte {at} set to {value:#04x}"), bytes));
                }
            }
        }
        for (change, bytes) in corrupted {
            let label = format!("stream, {change}: {}", hex(&bytes));
            let payload = sealed(&bytes);
            pair.redis.ok(&[b"DEL", b"dst"]);
            pair.cachyon.ok(&[b"DEL", b"dst"]);
            let theirs = pair.redis.call(&[b"RESTORE", b"dst", b"0", &payload]);
            let ours = pair.cachyon.call(&[b"RESTORE", b"dst", b"0", &payload]);
            total += 1;
            if theirs != Resp::ok() {
                assert_eq!(ours, theirs, "{label}");
                continue;
            }
            if ours != Resp::ok() {
                assert_eq!(ours, Resp::Error(b"ERR Bad data format".to_vec()), "{label}");
                stricter += 1;
                continue;
            }
            accepted += 1;
            let full: [&[u8]; 4] = [b"XINFO", b"STREAM", b"dst", b"FULL"];
            assert_eq!(pair.cachyon.call(&full), pair.redis.call(&full), "{label}");
            assert!(pair.cachyon.dump(b"dst") == pair.redis.dump(b"dst"), "{label}: dumps differ");
        }
    }
    assert!(total > 3_000 && accepted > 500, "{total} stream payloads, {accepted} accepted");
    eprintln!(
        "corrupt_payloads_are_judged_alike: {total} corrupted stream payloads, {accepted} accepted by both \
         and read alike, {stricter} accepted by Redis alone, none by Cachyon alone"
    );
}
