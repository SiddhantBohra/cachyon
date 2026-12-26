//! `ARGREP ... RE` against a real Redis: random patterns and random texts,
//! judged by the reference (through `ARGREP`) and by `cachyon::regex`, which
//! must agree on which texts match and on every error message.
//!
//! Like `tests/compat.rs`, this needs a real Redis 8.12.2 and is skipped
//! unless `CACHYON_COMPAT_REDIS` names one (`host:port`; a disposable one:
//! the key `re:fuzz` of database 9 is overwritten):
//!
//! ```text
//! CACHYON_COMPAT_REDIS=127.0.0.1:6379 cargo test --release --test regex_compat -- --nocapture
//! ```
//!
//! * `CACHYON_REGEX_SEED=n` (optional) starts from another seed; a failure
//!   prints the seed of its round.
//! * `CACHYON_REGEX_ROUNDS=n` (optional) runs that many rounds of 200
//!   patterns over 48 texts (default 100).
//!
//! The generator never writes the settings of TRE's approximate matching
//! inside `{}` (`{~1}`, `{+1}`, `{1i}`...) and keeps counted repeats small:
//! `a{1,2~1}` and `((a{255}){255}){255}` end the reference's process.
//!
//! Two kinds of difference are counted but not failed, because the
//! reference answers some patterns without its regex library and the shapes
//! it does that for are only partly known (see `src/regex.rs`):
//!
//! * a text with a zero byte in it and a pattern with `$`: whether the zero
//!   byte is an end of text;
//! * `NOCASE` and a pattern with an escaped letter or a `\x` escape: whether
//!   that letter matches in either case.
//!
//! A third is set aside because the reference's answer is not defined: a
//! pattern that ends inside a class name (`[[:alpha:`) makes it read past
//! the end of the pattern.

use cachyon::regex::{Regex, RegexError};
use std::io::{Read, Write};
use std::net::TcpStream;
use std::time::Duration;

/// What `ARGREP` answered: the indexes that matched, or an error.
#[derive(Debug, PartialEq)]
enum Answer {
    Matches(Vec<usize>),
    Error(String),
}

struct Client {
    stream: TcpStream,
    buffer: Vec<u8>,
}

impl Client {
    fn connect(address: &str) -> Client {
        let stream = TcpStream::connect(address).expect("the reference Redis cannot be reached");
        stream.set_read_timeout(Some(Duration::from_secs(20))).expect("timeout");
        Client { stream, buffer: Vec::new() }
    }

    fn send(&mut self, args: &[&[u8]]) {
        let mut out = format!("*{}\r\n", args.len()).into_bytes();
        for arg in args {
            out.extend_from_slice(format!("${}\r\n", arg.len()).as_bytes());
            out.extend_from_slice(arg);
            out.extend_from_slice(b"\r\n");
        }
        self.stream.write_all(&out).expect("write to the reference");
    }

    fn line(&mut self) -> Vec<u8> {
        loop {
            if let Some(end) = self.buffer.windows(2).position(|pair| pair == b"\r\n") {
                let line = self.buffer[..end].to_vec();
                self.buffer.drain(..end + 2);
                return line;
            }
            let mut chunk = [0u8; 4096];
            let read = self.stream.read(&mut chunk).expect("read from the reference");
            assert!(read > 0, "the reference closed the connection (did a pattern end its process?)");
            self.buffer.extend_from_slice(&chunk[..read]);
        }
    }

    /// A reply made of a status, an error, an integer or an array of
    /// integers.
    fn answer(&mut self) -> Answer {
        let line = self.line();
        let text = String::from_utf8_lossy(&line[1..]).into_owned();
        match line[0] {
            b'-' => Answer::Error(text),
            b'+' | b':' => Answer::Matches(Vec::new()),
            b'*' => {
                let count: usize = text.parse().expect("array length");
                let indexes = (0..count)
                    .map(|_| {
                        let line = self.line();
                        assert_eq!(line[0], b':', "an index was expected");
                        String::from_utf8_lossy(&line[1..]).parse().expect("index")
                    })
                    .collect();
                Answer::Matches(indexes)
            }
            other => panic!("unexpected reply type {:?}", char::from(other)),
        }
    }

    fn command(&mut self, args: &[&[u8]]) -> Answer {
        self.send(args);
        self.answer()
    }
}

/// A small deterministic generator (xorshift64*).
struct Rng(u64);

impl Rng {
    fn next(&mut self) -> u64 {
        self.0 ^= self.0 >> 12;
        self.0 ^= self.0 << 25;
        self.0 ^= self.0 >> 27;
        self.0.wrapping_mul(0x2545_F491_4F6C_DD1D)
    }

    fn below(&mut self, bound: usize) -> usize {
        (self.next() % bound as u64) as usize
    }

    fn chance(&mut self, percent: usize) -> bool {
        self.below(100) < percent
    }

    fn pick(&mut self, from: &[u8]) -> u8 {
        from[self.below(from.len())]
    }
}

/// The bytes texts are made of: few, so that patterns hit them.
const TEXT_BYTES: &[u8] = b"aabbABcZ019 _-.\n\t\x00\xc3\xa9\xff()[]{}|*+?^$\\,xyE";

fn text(rng: &mut Rng) -> Vec<u8> {
    let length = if rng.chance(10) { 0 } else { rng.below(7) };
    (0..length).map(|_| rng.pick(TEXT_BYTES)).collect()
}

struct Generator<'a> {
    rng: &'a mut Rng,
    /// Whether the pattern already has a large counted repeat.
    large: bool,
}

impl Generator<'_> {
    fn pattern(&mut self) -> Vec<u8> {
        let mut out = Vec::new();
        self.re(&mut out, 0);
        // Now and then damage it: cut it short or drop a byte.
        if self.rng.chance(8) && !out.is_empty() {
            let at = self.rng.below(out.len());
            out.truncate(at);
        } else if self.rng.chance(8) && !out.is_empty() {
            let at = self.rng.below(out.len());
            out.remove(at);
        }
        out
    }

    fn re(&mut self, out: &mut Vec<u8>, depth: usize) {
        let branches = if self.rng.chance(25) { 2 + self.rng.below(2) } else { 1 };
        for branch in 0..branches {
            if branch > 0 {
                out.push(b'|');
            }
            let pieces = if self.rng.chance(6) { 0 } else { 1 + self.rng.below(4) };
            for _ in 0..pieces {
                self.piece(out, depth);
            }
        }
    }

    fn piece(&mut self, out: &mut Vec<u8>, depth: usize) {
        self.atom(out, depth);
        // `\x{` with up to eight digits is a character by number, and a
        // large number ends the reference's process: no `{` after `\x`.
        let most = if out.ends_with(b"\\x") { 7 } else { 10 };
        let mut postfixes = 0;
        while self.rng.chance(if postfixes == 0 { 30 } else { 12 }) {
            postfixes += 1;
            match self.rng.below(most) {
                0..=2 => out.push(b'*'),
                3..=4 => out.push(b'+'),
                5..=6 => out.push(b'?'),
                _ => self.bound(out),
            }
        }
    }

    /// A `{...}`, well formed or not, of digits, commas, spaces and `x`
    /// only: never the settings of approximate matching.
    fn bound(&mut self, out: &mut Vec<u8>) {
        out.push(b'{');
        match self.rng.below(12) {
            0..=4 => out.extend_from_slice(self.count().as_bytes()),
            5..=6 => {
                let (low, high) = (self.count(), self.count());
                out.extend_from_slice(format!("{low},{high}").as_bytes());
            }
            7 => out.extend_from_slice(format!("{},", self.count()).as_bytes()),
            8 => out.extend_from_slice(format!(",{}", self.count()).as_bytes()),
            9 => out.push(b','),
            _ => {
                for _ in 0..self.rng.below(4) {
                    out.push(self.rng.pick(b"0123, x"));
                }
            }
        }
        if !self.rng.chance(4) {
            out.push(b'}');
        }
    }

    fn count(&mut self) -> String {
        if !self.large && self.rng.chance(4) {
            self.large = true;
            return ["255", "256", "300", "99999999999", "00002", "17"][self.rng.below(6)].to_string();
        }
        self.rng.below(4).to_string()
    }

    fn atom(&mut self, out: &mut Vec<u8>, depth: usize) {
        match self.rng.below(100) {
            0..=39 => out.push(self.rng.pick(b"aabbABcZ019 _-,xyE")),
            40..=45 => out.push(b'.'),
            46..=49 => out.push(b'^'),
            50..=54 => out.push(b'$'),
            55..=66 => self.escape(out),
            67..=76 => self.bracket(out),
            77..=86 if depth < 3 => {
                out.extend_from_slice(match self.rng.below(10) {
                    0..=5 => b"(",
                    6..=7 => b"(?:",
                    8 => b"(?i:",
                    _ => b"(?-i:",
                });
                self.re(out, depth + 1);
                out.push(b')');
            }
            87..=91 => {
                const FLAGS: &[&[u8]] = &[
                    b"(?i)", b"(?-i)", b"(?n)", b"(?U)", b"(?r)", b"(?in)", b"(?i-n)", b"(?)", b"(?#c)", b"(?#", b"(?x)",
                    b"(?i", b"(?",
                ];
                out.extend_from_slice(FLAGS[self.rng.below(FLAGS.len())]);
            }
            92..=94 => {
                out.extend_from_slice(b"\\Q");
                for _ in 0..self.rng.below(4) {
                    out.push(self.rng.pick(b"ab.*()[|\\E$^+?"));
                }
                if self.rng.chance(70) {
                    out.extend_from_slice(b"\\E");
                }
            }
            // Characters with a meaning, where they may have none.
            _ => out.push(self.rng.pick(b")|*+?]}\x00\xff\n")),
        }
    }

    fn escape(&mut self, out: &mut Vec<u8>) {
        out.push(b'\\');
        match self.rng.below(10) {
            0..=6 => out.push(self.rng.pick(b"wWsSdDbB<>tnrfeaAZzEyu.()[]|*+?^$-_\\ 0129")),
            7 => {
                out.push(b'x');
                for _ in 0..self.rng.below(4) {
                    out.push(self.rng.pick(b"0123456789abcdefABCDEFg"));
                }
            }
            8 => {
                out.extend_from_slice(b"x{");
                for _ in 0..self.rng.below(4) {
                    out.push(self.rng.pick(b"0146aAfg"));
                }
                if !self.rng.chance(10) {
                    out.push(b'}');
                }
            }
            _ => {}
        }
    }

    fn bracket(&mut self, out: &mut Vec<u8>) {
        out.push(b'[');
        if self.rng.chance(25) {
            out.push(b'^');
        }
        if self.rng.chance(8) {
            out.push(b']');
        }
        for _ in 0..1 + self.rng.below(4) {
            match self.rng.below(20) {
                0..=8 => out.push(self.rng.pick(b"aabbABcZ019 _.,xyE\\^$*()|\n\x00\xff\xc3")),
                9..=12 => {
                    let (low, high) = (self.rng.pick(b"aAZ09 -b\x7f"), self.rng.pick(b"zcZ9b-a\xff"));
                    out.extend_from_slice(&[low, b'-', high]);
                }
                13..=16 => {
                    const CLASSES: &[&str] = &[
                        "alnum", "alpha", "blank", "cntrl", "digit", "graph", "lower", "print", "punct", "space",
                        "upper", "xdigit", "word", "", "ALPHA",
                    ];
                    out.extend_from_slice(format!("[:{}:]", CLASSES[self.rng.below(CLASSES.len())]).as_bytes());
                }
                17 => out.push(b'-'),
                18 => out.extend_from_slice([&b"[."[..], b"[=", b"[:", b"["][self.rng.below(4)]),
                _ => out.push(b']'),
            }
        }
        if !self.rng.chance(5) {
            out.push(b']');
        }
    }
}

fn ours(pattern: &[u8], nocase: bool, texts: &[Vec<u8>]) -> Answer {
    match Regex::new(pattern, nocase) {
        Err(RegexError::Invalid(message)) => Answer::Error(format!("ERR invalid regular expression: {message}")),
        Err(RegexError::BackReference) => {
            Answer::Error("ERR regular expression backreferences are not supported".to_string())
        }
        Ok(regex) => {
            Answer::Matches((0..texts.len()).filter(|&index| regex.is_match(&texts[index])).collect())
        }
    }
}

fn show(bytes: &[u8]) -> String {
    bytes.iter().flat_map(|&byte| std::ascii::escape_default(byte)).map(char::from).collect()
}

/// True if a difference on this pattern and text is one of the two kinds
/// the header of this file sets aside.
fn set_aside(pattern: &[u8], nocase: bool, text: &[u8]) -> bool {
    let end_of_text = text.contains(&0) && pattern.contains(&b'$');
    let escaped_letter = nocase && pattern.windows(2).any(|pair| pair[0] == b'\\' && pair[1].is_ascii_alphabetic());
    end_of_text || escaped_letter
}

/// True if the pattern ends inside a class name, right after its second
/// colon (`[[:alpha:`): the reference then reads past the end of the
/// pattern, and its answer is not its own.
fn cut_off_class(pattern: &[u8]) -> bool {
    pattern.ends_with(b":") && pattern.windows(2).any(|pair| pair == b"[:")
}

#[test]
fn random_patterns_match_the_reference() {
    let Ok(address) = std::env::var("CACHYON_COMPAT_REDIS") else {
        println!("regex compat: CACHYON_COMPAT_REDIS is not set, nothing to compare with");
        return;
    };
    let first_seed: u64 = std::env::var("CACHYON_REGEX_SEED").ok().and_then(|seed| seed.parse().ok()).unwrap_or(1);
    let rounds: u64 = std::env::var("CACHYON_REGEX_ROUNDS").ok().and_then(|rounds| rounds.parse().ok()).unwrap_or(100);
    let mut client = Client::connect(&address);
    client.command(&[b"SELECT", b"9"]);
    let key: &[u8] = b"re:fuzz";
    let (mut compared, mut errors, mut aside) = (0u64, 0u64, 0u64);
    let mut failures = Vec::new();
    for round in 0..rounds {
        let seed = first_seed + round;
        let mut rng = Rng(seed.wrapping_mul(0x9E37_79B9_7F4A_7C15) | 1);
        let texts: Vec<Vec<u8>> = (0..48).map(|_| text(&mut rng)).collect();
        client.command(&[b"DEL", key]);
        let mut set: Vec<&[u8]> = vec![b"ARSET", key, b"0"];
        set.extend(texts.iter().map(Vec::as_slice));
        client.command(&set);
        for _ in 0..200 {
            let pattern = Generator { rng: &mut rng, large: false }.pattern();
            if pattern.is_empty() {
                continue;
            }
            let nocase = rng.chance(30);
            let mut args: Vec<&[u8]> = vec![b"ARGREP", key, b"-", b"+", b"RE", &pattern];
            if nocase {
                args.push(b"NOCASE");
            }
            let theirs = client.command(&args);
            let mine = ours(&pattern, nocase, &texts);
            compared += 1;
            if matches!(theirs, Answer::Error(_)) {
                errors += 1;
            }
            if theirs == mine {
                continue;
            }
            if let (Answer::Matches(theirs), Answer::Matches(mine)) = (&theirs, &mine) {
                let differing: Vec<usize> = (0..texts.len())
                    .filter(|index| theirs.contains(index) != mine.contains(index))
                    .collect();
                if cut_off_class(&pattern) || differing.iter().all(|&index| set_aside(&pattern, nocase, &texts[index])) {
                    aside += 1;
                    continue;
                }
                let index = differing[0];
                failures.push(format!(
                    "seed {seed}: pattern \"{}\"{} on \"{}\": reference {}, cachyon {}",
                    show(&pattern),
                    if nocase { " NOCASE" } else { "" },
                    show(&texts[index]),
                    theirs.contains(&index),
                    mine.contains(&index)
                ));
            } else {
                if cut_off_class(&pattern) {
                    aside += 1;
                    continue;
                }
                failures.push(format!(
                    "seed {seed}: pattern \"{}\"{}: reference {theirs:?}, cachyon {mine:?}",
                    show(&pattern),
                    if nocase { " NOCASE" } else { "" },
                ));
            }
        }
        if failures.len() >= 40 {
            break;
        }
    }
    client.command(&[b"DEL", key]);
    println!(
        "regex compat: {compared} patterns compared ({errors} refused by the reference), \
         {aside} differences set aside, {} failures",
        failures.len()
    );
    for failure in &failures {
        println!("  {failure}");
    }
    assert!(failures.is_empty(), "{} patterns differ from the reference", failures.len());
}
