//! `DUMP` and `RESTORE` across servers: what Cachyon dumps, Redis must
//! restore to the same value, and the other way round; and where the
//! documentation of `src/commands/dump.rs` promises the very bytes Redis
//! writes, the two dumps must be equal.
//!
//! Like `tests/compat.rs`, this needs a real Redis to compare against and is
//! skipped unless `CACHYON_COMPAT_REDIS` names one (`host:port`; a disposable
//! one: the keys `k`, `k2`, `s`, `src` and `dst` are overwritten, and
//! `sanitize-dump-payload` is set to `yes` for a while and then to `no`):
//!
//! ```text
//! CACHYON_COMPAT_REDIS=127.0.0.1:6379 cargo test --release --test dump_compat -- --nocapture
//! ```
//!
//! Three tests:
//!
//! * `dumps_cross_restore`: several thousand values of every type, built by
//!   the same commands on both servers. Each server's dump is restored on the
//!   other and all four keys are read back and compared. Dumps that are
//!   promised identical are compared byte for byte.
//! * `strings_dump_identically`: many more strings of every size and
//!   compressibility, dump against dump. This is what holds the LZF
//!   compressor to liblzf's exact output.
//! * `corrupt_payloads_are_judged_alike`: valid payloads with bytes changed
//!   or cut off (and the checksum made right again), sent to both servers
//!   with the reference's `sanitize-dump-payload` set to `yes`. Both must
//!   accept or both refuse, and what both accept must read back equal. (At
//!   the reference's default `no` it accepts some corrupt listpacks and
//!   intsets and may crash reading them back, which is why nothing is
//!   compared in that mode.)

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
    /// and each field of a hash with the time it expires at.
    fn contents(&mut self, key: &[u8]) -> Vec<Vec<u8>> {
        let mut kind = self.call(&[b"TYPE", key]).to_bytes();
        // Redis still has, for a moment, a hash whose every field has
        // expired; it shows no field of it.
        if kind.as_slice() == b"+hash\r\n" && self.call(&[b"HGETALL", key]) == Resp::Array(Vec::new()) {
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
            // which Redis 8.12 has and Cachyon does not: a hash with field
            // expiries reads as one when its type byte is changed.
            if matches!(bytes.first(), Some(34 | 35)) {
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
}
