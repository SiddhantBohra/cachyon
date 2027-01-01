//! The RESP wire protocol: a standalone RESP2 parser, and an encoder for
//! RESP2 and RESP3.
//!
//! # Replies in two protocols
//!
//! A connection speaks RESP2 until it says `HELLO 3`, and some replies have
//! a different shape in each protocol: `HGETALL` is a flat array in RESP2
//! and a map in RESP3, a sorted-set score is a bulk string in one and a
//! double in the other. A command does not know which protocol its
//! connection speaks. It builds one [`Resp`] that says what the reply *is*
//! ([`Resp::Map`], [`Resp::Set`], [`Resp::Double`], ...), and the connection
//! writes it with [`Resp::encode`] (RESP2) or [`Resp::encode3`] (RESP3).
//! Each of those variants holds exactly what RESP2 sends (but for
//! [`Resp::Keyed`], which holds what RESP3 does), so encoding RESP2 is the
//! same work it was before RESP3 existed, and nothing is converted or
//! allocated at write time in either protocol.
//!
//! [`parse`] never blocks and never consumes input: it looks at a byte slice and
//! either returns one complete value plus the number of bytes it occupied, or
//! says why it could not. [`ParseError::Incomplete`] means "valid so far, read
//! more bytes"; [`ParseError::Invalid`] means the stream is corrupt and the
//! connection should be closed.

use bytes::{BufMut, Bytes, BytesMut};
use std::fmt;

/// Largest bulk string we accept (matches Redis' default `proto-max-bulk-len`).
pub const MAX_BULK_LEN: usize = 512 * 1024 * 1024;
/// Largest number of elements in one array.
pub const MAX_ARRAY_LEN: usize = 1024 * 1024;
/// Deepest array nesting we accept.
pub const MAX_DEPTH: usize = 32;
/// Longest line (simple string, error, integer, or length header).
pub const MAX_LINE_LEN: usize = 64 * 1024;

/// One RESP value: something [`parse`] read (the first seven variants), or
/// a reply to be written in either protocol (all of them).
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Resp {
    /// `+OK\r\n`
    Simple(Bytes),
    /// `-ERR message\r\n`
    Error(Bytes),
    /// `:42\r\n`
    Integer(i64),
    /// `$3\r\nfoo\r\n`
    Bulk(Bytes),
    /// `$-1\r\n`; in RESP3 `_\r\n`
    Null,
    /// `*2\r\n...`
    Array(Vec<Resp>),
    /// `*-1\r\n`; in RESP3 `_\r\n`
    NullArray,
    /// A map, held as key, value, key, value: a flat array (`*4`) in RESP2,
    /// a map (`%2`) in RESP3.
    Map(Vec<Resp>),
    /// A set: an array (`*2`) in RESP2, a set (`~2`) in RESP3.
    Set(Vec<Resp>),
    /// Pairs, held as a, b, a, b: a flat array (`*4`) in RESP2, an array of
    /// two-element arrays (`*2` of `*2`) in RESP3. What `WITHSCORES` and
    /// `WITHVALUES` reply with.
    Pairs(Vec<Resp>),
    /// A map whose entries RESP2 keeps apart, held as key, value, key,
    /// value: an array of two-element arrays (`*2` of `*2`) in RESP2, a map
    /// (`%2`) in RESP3. The other way around from [`Resp::Pairs`]; what
    /// `XREAD` and `XREADGROUP` reply with, a stream's name and its entries.
    Keyed(Vec<Resp>),
    /// A floating point number, already formatted: a bulk string in RESP2,
    /// a double (`,1.5`) in RESP3. Both protocols send the same digits.
    Double(Bytes),
    /// An integer too large for [`Resp::Integer`], as its decimal digits: a
    /// bulk string in RESP2, a big number (`(18446744073709551615`) in RESP3.
    BigNumber(Bytes),
    /// Text meant for people: a bulk string in RESP2, a verbatim string
    /// (`=7\r\ntxt:abc`) in RESP3.
    Verbatim(Bytes),
    /// Something the client did not ask for (a pub/sub message, or the
    /// confirmation of a subscription): an array (`*3`) in RESP2, a push
    /// (`>3`) in RESP3.
    Push(Vec<Resp>),
    /// Several replies to one command, written one after the other with
    /// nothing around them: `SUBSCRIBE a b` is answered twice. Empty, it is
    /// no reply at all.
    Several(Vec<Resp>),
    /// A reply already in its wire form, written as it is in either
    /// protocol.
    Wire(Bytes),
    /// A truth value: an integer (`:1` or `:0`) in RESP2, a boolean (`#t`
    /// or `#f`) in RESP3. What the vector set commands reply with.
    Boolean(bool),
    /// A reply whose two protocols share no shape that the other variants
    /// know: the RESP2 one, then the RESP3 one (`VSIM ... WITHSCORES
    /// WITHATTRIBS` is flat in RESP2 and a map of arrays in RESP3).
    Either(Box<(Resp, Resp)>),
}

/// Why [`parse`] did not return a value.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ParseError {
    /// The buffer holds a valid prefix of a value; more bytes are needed.
    Incomplete,
    /// The buffer can never become a valid value.
    Invalid(String),
}

impl fmt::Display for ParseError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            ParseError::Incomplete => write!(f, "incomplete RESP value"),
            ParseError::Invalid(msg) => write!(f, "Protocol error: {msg}"),
        }
    }
}

impl std::error::Error for ParseError {}

fn invalid<T>(msg: impl Into<String>) -> Result<T, ParseError> {
    Err(ParseError::Invalid(msg.into()))
}

/// Parse one RESP2 value from the front of `buf`.
///
/// On success returns the value and how many bytes it used, so the caller can
/// advance past it and parse the next pipelined value.
pub fn parse(buf: &[u8]) -> Result<(Resp, usize), ParseError> {
    parse_at(buf, 0, 0)
}

/// Parse a client command from the front of `buf`.
///
/// Accepts both the normal form (an array of bulk strings) and the inline form
/// (`PING\r\n`, as typed into telnet). Returns the arguments and the bytes used.
/// An empty array or blank inline line yields an empty argument list, which the
/// caller should skip.
///
/// This starts from scratch on every call. A server reading a stream should
/// keep a [`CommandParser`] per connection instead, so that bytes already
/// examined are not examined again when more arrive.
pub fn parse_command(buf: &[u8]) -> Result<(Vec<Bytes>, usize), ParseError> {
    match CommandParser::new().parse(buf)? {
        (Some(args), used) => Ok((args, used)),
        (None, _) => Err(ParseError::Incomplete),
    }
}

/// Most arguments one command may have (Redis: `INT_MAX`).
pub const MAX_COMMAND_ARGS: u64 = i32::MAX as u64;
/// Most bytes that may precede the LF of an inline command: a
/// [`MAX_LINE_LEN`] line plus its CR.
pub const MAX_INLINE_LEN: usize = MAX_LINE_LEN + 1;

/// Argument slots [`CommandParser::next`] keeps for reuse between commands
/// once no command is ready; more are given back.
const MAX_KEPT_ARGS: usize = 1024;

/// Incremental parser for the commands arriving on one connection.
///
/// The parser never consumes the buffer it is given: it remembers how far it
/// got, so feeding it the same command again with more bytes appended examines
/// every byte a bounded number of times, however large the command and however
/// the bytes are split across reads. [`CommandParser::next`] takes a finished
/// command out of a [`BytesMut`] once and hands its arguments out as slices of
/// that single allocation, so nothing is copied.
///
/// Protocol errors match Redis: a non-bulk element is rejected as soon as its
/// type byte is seen, length headers must be canonical integers, a
/// multibulk length of zero or less is an empty command, and inline commands
/// are split with Redis' quoting rules.
#[derive(Debug, Default)]
pub struct CommandParser {
    state: State,
    /// Bytes of the command being read already examined.
    pos: usize,
    /// Bodies of the arguments read so far, as ranges from the command start.
    ranges: Vec<(usize, usize)>,
    /// Arguments of the last command, reused for the next one.
    args: Vec<Bytes>,
}

#[derive(Debug, Default)]
enum State {
    /// At the start of a command.
    #[default]
    Start,
    /// Reading the `*N\r\n` header.
    ArrayLen(LenLine),
    /// Reading the `$N\r\n` header of the next argument; `remaining` arguments
    /// (this one included) are still to come.
    BulkLen { remaining: u64, line: LenLine },
    /// Waiting for `len` bytes of argument data and its CRLF.
    Body { remaining: u64, len: usize },
    /// Reading an inline command; `scanned` bytes hold no LF, and `nul` says
    /// whether they hold a NUL byte.
    Inline { scanned: usize, nul: bool },
}

/// Progress through a length header (`*N\r\n` or `$N\r\n`), kept between
/// reads so no byte of it is looked at twice.
#[derive(Debug, Default, Clone, Copy)]
struct LenLine {
    /// Bytes after the type byte already examined.
    scanned: usize,
    negative: bool,
    digits: usize,
    value: u64,
}

/// What a [`LenLine`] is allowed to hold.
struct LenRules {
    /// Largest accepted value.
    max: u64,
    /// Whether a negative value is accepted (`*` yes, `$` no).
    negative: bool,
    error: &'static str,
}

const ARRAY_LEN: LenRules = LenRules {
    max: MAX_COMMAND_ARGS,
    negative: true,
    error: "invalid multibulk length",
};
const BULK_LEN: LenRules = LenRules {
    max: MAX_BULK_LEN as u64,
    negative: false,
    error: "invalid bulk length",
};

impl LenLine {
    /// Continue reading the header at the front of `buf` (type byte at index
    /// 0). Returns the header's value and size once its CRLF has arrived.
    /// Junk is rejected as soon as it is seen, so a header never grows beyond
    /// a couple of dozen bytes.
    fn advance(
        &mut self,
        buf: &[u8],
        rules: &LenRules,
    ) -> Result<Option<(i64, usize)>, ParseError> {
        loop {
            let at = 1 + self.scanned;
            let Some(&byte) = buf.get(at) else {
                return Ok(None);
            };
            match byte {
                b'-' if self.scanned == 0 && rules.negative => self.negative = true,
                b'0'..=b'9' => {
                    // Like Redis' `string2ll`: no leading zeros and no `-0`.
                    let leading_zero = self.digits > 0 && self.value == 0;
                    let minus_zero = self.negative && self.digits == 0 && byte == b'0';
                    if leading_zero || minus_zero {
                        return invalid(rules.error);
                    }
                    self.value = self
                        .value
                        .saturating_mul(10)
                        .saturating_add(u64::from(byte - b'0'));
                    self.digits += 1;
                    let limit = if self.negative { 1 << 63 } else { rules.max };
                    if self.value > limit {
                        return invalid(rules.error);
                    }
                }
                b'\r' if self.digits > 0 => {
                    return match buf.get(at + 1) {
                        None => Ok(None),
                        Some(b'\n') => {
                            let value = if self.negative {
                                (self.value as i64).wrapping_neg()
                            } else {
                                self.value as i64
                            };
                            Ok(Some((value, at + 2)))
                        }
                        Some(_) => invalid("expected CRLF line ending"),
                    };
                }
                _ => return invalid(rules.error),
            }
            self.scanned += 1;
        }
    }
}

/// How a finished command ended.
enum Complete {
    /// A multibulk command; its argument bodies are the recorded ranges.
    Multibulk { used: usize },
    /// An inline command: the `line_end` bytes before the LF hold the line.
    Inline { used: usize, line_end: usize },
}

impl CommandParser {
    pub fn new() -> CommandParser {
        CommandParser::default()
    }

    /// If the parser is waiting for the body of a bulk string, return how many
    /// additional bytes are needed to finish it (including its trailing CRLF),
    /// or `0` otherwise.
    #[inline]
    pub fn needed_bytes(&self, buf_len: usize) -> usize {
        match self.state {
            State::Body { len, .. } => self
                .pos
                .saturating_add(len)
                .saturating_add(2)
                .saturating_sub(buf_len),
            _ => 0,
        }
    }

    /// Parse the command at the front of `buf`, which must start at the
    /// command's first byte and hold everything received of it so far.
    ///
    /// Nothing is consumed until the command is complete, so the same buffer
    /// (with more bytes appended) can be fed again; the returned `used` is the
    /// command's length once it is complete, and 0 until then.
    fn advance(&mut self, buf: &[u8]) -> Result<Option<Complete>, ParseError> {
        loop {
            match &mut self.state {
                State::Start => match buf.get(self.pos) {
                    None => return Ok(None),
                    Some(b'*') => self.state = State::ArrayLen(LenLine::default()),
                    Some(_) => {
                        self.state = State::Inline {
                            scanned: 0,
                            nul: false,
                        }
                    }
                },
                State::ArrayLen(line) => {
                    let Some((len, used)) = line.advance(&buf[self.pos..], &ARRAY_LEN)? else {
                        return Ok(None);
                    };
                    self.pos += used;
                    if len <= 0 {
                        let used = self.finish();
                        return Ok(Some(Complete::Multibulk { used }));
                    }
                    self.state = State::BulkLen {
                        remaining: len as u64,
                        line: LenLine::default(),
                    };
                }
                State::BulkLen { remaining, line } => {
                    let Some(&first) = buf.get(self.pos) else {
                        return Ok(None);
                    };
                    if first != b'$' {
                        return invalid(format!("expected '$', got '{}'", char::from(first)));
                    }
                    let Some((len, used)) = line.advance(&buf[self.pos..], &BULK_LEN)? else {
                        return Ok(None);
                    };
                    self.pos += used;
                    self.state = State::Body {
                        remaining: *remaining,
                        len: len as usize,
                    };
                }
                State::Body { remaining, len } => {
                    let len = *len;
                    let Some(rest) = buf.get(self.pos..) else {
                        return Ok(None);
                    };
                    // Check whatever part of the trailing CRLF has arrived, so
                    // a bad terminator is reported as soon as it is visible.
                    if rest.get(len).is_some_and(|&b| b != b'\r')
                        || rest.get(len + 1).is_some_and(|&b| b != b'\n')
                    {
                        return invalid("expected CRLF after bulk string");
                    }
                    if rest.len() < len + 2 {
                        return Ok(None);
                    }
                    self.ranges.push((self.pos, self.pos + len));
                    self.pos += len + 2;
                    let remaining = *remaining - 1;
                    if remaining == 0 {
                        let used = self.finish();
                        return Ok(Some(Complete::Multibulk { used }));
                    }
                    self.state = State::BulkLen {
                        remaining,
                        line: LenLine::default(),
                    };
                }
                State::Inline { scanned, nul } => {
                    let rest = &buf[self.pos..];
                    // Like Redis, accept a bare LF as well as CRLF here, so
                    // that `echo PING | nc host port` works. Redis looks for
                    // the LF with `strchr`, which stops at a NUL byte: a line
                    // with a NUL before its LF never ends, and is rejected
                    // once it is too long.
                    let tail = rest.get(*scanned..).unwrap_or_default();
                    let found = if *nul {
                        None
                    } else {
                        tail.iter().position(|&b| b == b'\n' || b == 0)
                    };
                    let found = match found {
                        Some(i) if rest[*scanned + i] == 0 => {
                            *nul = true;
                            None
                        }
                        other => other,
                    };
                    let Some(found) = found else {
                        if rest.len() > MAX_INLINE_LEN {
                            return invalid("too big inline request");
                        }
                        *scanned = rest.len();
                        return Ok(None);
                    };
                    let end = *scanned + found;
                    if end > MAX_INLINE_LEN {
                        return invalid("too big inline request");
                    }
                    let used = self.pos + end + 1;
                    let line_end = self.pos + end;
                    self.pos = 0;
                    self.state = State::Start;
                    return Ok(Some(Complete::Inline { used, line_end }));
                }
            }
        }
    }

    /// End the current command, returning its length.
    fn finish(&mut self) -> usize {
        let used = self.pos;
        self.pos = 0;
        self.state = State::Start;
        used
    }

    /// Take the next command out of `input`, if one has arrived.
    ///
    /// The command's bytes leave `input` as one allocation, and the returned
    /// arguments are slices of it: nothing is copied. The slice is valid until
    /// the next call. An empty slice is a blank line or an empty array, which
    /// the caller should skip. After an error the parser must not be used
    /// again.
    ///
    /// The arguments share the allocation of `input` itself, so anything that
    /// keeps one keeps all of `input`'s buffer alive, and `input` cannot reuse
    /// its buffer in place while any is held: a command that stores an
    /// argument must store a copy (see `commands::owned`). When no
    /// command is complete the parser lets go of the last one's arguments, so
    /// once the caller has dropped its own handles `input` is again the
    /// buffer's only owner.
    pub fn next(&mut self, input: &mut BytesMut) -> Result<Option<&[Bytes]>, ParseError> {
        match self.advance(input)? {
            None => {
                self.args.clear();
                // A command with very many arguments grows these vectors;
                // give that room back rather than keep it for the life of
                // the connection.
                if self.args.capacity() > MAX_KEPT_ARGS {
                    self.args = Vec::new();
                }
                if self.ranges.is_empty() && self.ranges.capacity() > MAX_KEPT_ARGS {
                    self.ranges = Vec::new();
                }
                Ok(None)
            }
            Some(Complete::Multibulk { used }) => {
                let command = input.split_to(used).freeze();
                self.args.clear();
                for (start, end) in self.ranges.drain(..) {
                    self.args.push(command.slice(start..end));
                }
                Ok(Some(&self.args))
            }
            Some(Complete::Inline { used, line_end }) => {
                let command = input.split_to(used).freeze();
                let line = &command[..line_end];
                let line = line.strip_suffix(b"\r").unwrap_or(line);
                split_inline_into(line, &mut self.args)?;
                Ok(Some(&self.args))
            }
        }
    }

    /// Like [`CommandParser::next`], also returning the exact raw bytes
    /// consumed from `input` for this command (zero-copy slice of `input`).
    pub fn next_with_raw(
        &mut self,
        input: &mut BytesMut,
    ) -> Result<Option<(&[Bytes], Bytes)>, ParseError> {
        match self.advance(input)? {
            None => {
                self.args.clear();
                if self.args.capacity() > MAX_KEPT_ARGS {
                    self.args = Vec::new();
                }
                if self.ranges.is_empty() && self.ranges.capacity() > MAX_KEPT_ARGS {
                    self.ranges = Vec::new();
                }
                Ok(None)
            }
            Some(Complete::Multibulk { used }) => {
                let command = input.split_to(used).freeze();
                self.args.clear();
                for (start, end) in self.ranges.drain(..) {
                    self.args.push(command.slice(start..end));
                }
                Ok(Some((&self.args, command)))
            }
            Some(Complete::Inline { used, line_end }) => {
                let command = input.split_to(used).freeze();
                let line = &command[..line_end];
                let line = line.strip_suffix(b"\r").unwrap_or(line);
                split_inline_into(line, &mut self.args)?;
                Ok(Some((&self.args, command)))
            }
        }
    }

    /// Continue parsing the command at the front of `buf`.
    ///
    /// Returns the command's arguments once it is complete (empty for a blank
    /// line or an empty array, which the caller should skip), and the number
    /// of bytes it used. `buf` must start at the command's first byte and hold
    /// everything received of it so far; nothing is consumed until the
    /// command is complete, so `used` is 0 until then. After an error the
    /// parser must not be used again.
    ///
    /// Arguments are copied into their own allocations. Use
    /// [`CommandParser::next`] to parse a connection's stream without
    /// copying.
    pub fn parse(&mut self, buf: &[u8]) -> Result<(Option<Vec<Bytes>>, usize), ParseError> {
        match self.advance(buf)? {
            None => Ok((None, 0)),
            Some(Complete::Multibulk { used }) => {
                let args = self
                    .ranges
                    .drain(..)
                    .map(|(start, end)| Bytes::copy_from_slice(&buf[start..end]))
                    .collect();
                Ok((Some(args), used))
            }
            Some(Complete::Inline { used, line_end }) => {
                let line = &buf[..line_end];
                let line = line.strip_suffix(b"\r").unwrap_or(line);
                Ok((Some(split_inline(line)?), used))
            }
        }
    }
}

/// `isspace` in the C locale, which Redis uses to skip blanks between inline
/// arguments (it includes vertical tab, unlike `u8::is_ascii_whitespace`).
fn is_c_space(b: u8) -> bool {
    matches!(b, b' ' | b'\t' | b'\n' | b'\x0b' | b'\x0c' | b'\r')
}

fn hex_value(b: u8) -> Option<u8> {
    (b as char).to_digit(16).map(|d| d as u8)
}

/// Split an inline command into arguments the way Redis does
/// (`sdssplitargs`): arguments are separated by blanks; `"..."` may contain
/// blanks and understands `\xHH`, `\n`, `\r`, `\t`, `\b`, `\a` and `\<any>`;
/// `'...'` may contain blanks and understands only `\'`; a closing quote must
/// be followed by a blank or the end of the line; an unterminated quote is a
/// protocol error.
pub fn split_inline(line: &[u8]) -> Result<Vec<Bytes>, ParseError> {
    let mut args = Vec::new();
    split_inline_into(line, &mut args)?;
    Ok(args)
}

/// [`split_inline`], appending to `args` (which is cleared first).
fn split_inline_into(line: &[u8], args: &mut Vec<Bytes>) -> Result<(), ParseError> {
    args.clear();
    // Redis splits a C string, so a NUL byte ends the line.
    let line = match line.iter().position(|&b| b == 0) {
        Some(nul) => &line[..nul],
        None => line,
    };
    let at = |i: usize| line.get(i).copied();
    let unbalanced = || invalid("unbalanced quotes in request");
    let mut p = 0;
    loop {
        while at(p).is_some_and(is_c_space) {
            p += 1;
        }
        if p >= line.len() {
            return Ok(());
        }
        let mut current = Vec::new();
        let (mut in_double, mut in_single, mut done) = (false, false, false);
        while !done {
            let c = at(p);
            if in_double {
                match c {
                    None => return unbalanced(),
                    Some(b'\\') if at(p + 1) == Some(b'x') => {
                        match (at(p + 2).and_then(hex_value), at(p + 3).and_then(hex_value)) {
                            (Some(high), Some(low)) => {
                                current.push(high * 16 + low);
                                p += 3;
                            }
                            _ => {
                                current.push(b'x');
                                p += 1;
                            }
                        }
                    }
                    Some(b'\\') if at(p + 1).is_some() => {
                        p += 1;
                        current.push(match line[p] {
                            b'n' => b'\n',
                            b'r' => b'\r',
                            b't' => b'\t',
                            b'b' => b'\x08',
                            b'a' => b'\x07',
                            other => other,
                        });
                    }
                    Some(b'"') => {
                        if at(p + 1).is_some_and(|b| !is_c_space(b)) {
                            return unbalanced();
                        }
                        done = true;
                    }
                    Some(b) => current.push(b),
                }
            } else if in_single {
                match c {
                    None => return unbalanced(),
                    Some(b'\\') if at(p + 1) == Some(b'\'') => {
                        p += 1;
                        current.push(b'\'');
                    }
                    Some(b'\'') => {
                        if at(p + 1).is_some_and(|b| !is_c_space(b)) {
                            return unbalanced();
                        }
                        done = true;
                    }
                    Some(b) => current.push(b),
                }
            } else {
                match c {
                    None | Some(b' ' | b'\n' | b'\r' | b'\t') => done = true,
                    Some(b'"') => in_double = true,
                    Some(b'\'') => in_single = true,
                    Some(b) => current.push(b),
                }
            }
            if p < line.len() {
                p += 1;
            }
        }
        args.push(Bytes::from(current));
    }
}

/// Turn a parsed value into command arguments. Only an array of bulk strings
/// (what every client sends) is accepted.
pub fn into_command(value: Resp) -> Result<Vec<Bytes>, ParseError> {
    match value {
        Resp::Array(items) => items
            .into_iter()
            .map(|item| match item {
                Resp::Bulk(b) => Ok(b),
                _ => invalid("expected '$', got something else"),
            })
            .collect(),
        Resp::NullArray => Ok(Vec::new()),
        _ => invalid("expected an array of bulk strings"),
    }
}

/// Read one CRLF-terminated line starting at `pos`. Returns the line without
/// its terminator and the position just past the terminator.
fn read_line(buf: &[u8], pos: usize) -> Result<(&[u8], usize), ParseError> {
    let rest = &buf[pos..];
    // A line ends at the first CR, which must be followed at once by LF. A
    // bare CR or bare LF inside a line is never valid.
    match rest.iter().position(|&b| b == b'\r' || b == b'\n') {
        Some(end) if end > MAX_LINE_LEN => invalid("line too long"),
        Some(end) if rest[end] == b'\n' => invalid("expected CRLF line ending"),
        Some(end) => match rest.get(end + 1) {
            Some(b'\n') => Ok((&rest[..end], pos + end + 2)),
            Some(_) => invalid("expected CRLF line ending"),
            None => Err(ParseError::Incomplete),
        },
        None if rest.len() > MAX_LINE_LEN => invalid("line too long"),
        None => Err(ParseError::Incomplete),
    }
}

/// Parse a signed decimal integer with no surrounding whitespace.
fn parse_int(line: &[u8]) -> Result<i64, ParseError> {
    let text = std::str::from_utf8(line).ok();
    let ok = text.filter(|t| {
        let digits = t.strip_prefix('-').unwrap_or(t);
        !digits.is_empty() && digits.bytes().all(|b| b.is_ascii_digit())
    });
    match ok.and_then(|t| t.parse::<i64>().ok()) {
        Some(n) => Ok(n),
        None => invalid("invalid integer"),
    }
}

/// A partially entered line must already look like an integer, so that junk
/// such as `$abc` is rejected at once rather than waiting for a CRLF.
fn check_int_prefix(buf: &[u8], pos: usize) -> Result<(), ParseError> {
    let rest = &buf[pos..];
    let body = match rest.last() {
        Some(b'\r') => &rest[..rest.len() - 1],
        _ => rest,
    };
    let digits = body.strip_prefix(b"-").unwrap_or(body);
    if digits.iter().all(|b| b.is_ascii_digit()) {
        Ok(())
    } else {
        invalid("invalid integer")
    }
}

fn read_int_line(buf: &[u8], pos: usize) -> Result<(i64, usize), ParseError> {
    match read_line(buf, pos) {
        Ok((line, next)) => Ok((parse_int(line)?, next)),
        Err(ParseError::Incomplete) => {
            check_int_prefix(buf, pos)?;
            Err(ParseError::Incomplete)
        }
        Err(e) => Err(e),
    }
}

fn parse_at(buf: &[u8], pos: usize, depth: usize) -> Result<(Resp, usize), ParseError> {
    let Some(&kind) = buf.get(pos) else {
        return Err(ParseError::Incomplete);
    };
    let body = pos + 1;
    match kind {
        b'+' => {
            let (line, next) = read_line(buf, body)?;
            Ok((Resp::Simple(Bytes::copy_from_slice(line)), next))
        }
        b'-' => {
            let (line, next) = read_line(buf, body)?;
            Ok((Resp::Error(Bytes::copy_from_slice(line)), next))
        }
        b':' => {
            let (n, next) = read_int_line(buf, body)?;
            Ok((Resp::Integer(n), next))
        }
        b'$' => {
            let (len, next) = read_int_line(buf, body)?;
            if len == -1 {
                return Ok((Resp::Null, next));
            }
            if len < 0 || len as u64 > MAX_BULK_LEN as u64 {
                return invalid("invalid bulk length");
            }
            let len = len as usize;
            let end = next + len;
            // Check whatever part of the trailing CRLF has arrived, so a bad
            // terminator is reported as soon as it is visible.
            if let Some(&b) = buf.get(end) {
                if b != b'\r' {
                    return invalid("expected CRLF after bulk string");
                }
            }
            if let Some(&b) = buf.get(end + 1) {
                if b != b'\n' {
                    return invalid("expected CRLF after bulk string");
                }
            }
            if buf.len() < end + 2 {
                return Err(ParseError::Incomplete);
            }
            Ok((Resp::Bulk(Bytes::copy_from_slice(&buf[next..end])), end + 2))
        }
        b'*' => {
            let (len, mut next) = read_int_line(buf, body)?;
            if len == -1 {
                return Ok((Resp::NullArray, next));
            }
            if len < 0 || len as u64 > MAX_ARRAY_LEN as u64 {
                return invalid("invalid multibulk length");
            }
            if depth >= MAX_DEPTH {
                return invalid("arrays nested too deeply");
            }
            // The length comes from the peer: do not pre-allocate from it.
            let mut items = Vec::new();
            for _ in 0..len {
                let (item, after) = parse_at(buf, next, depth + 1)?;
                items.push(item);
                next = after;
            }
            Ok((Resp::Array(items), next))
        }
        other => invalid(format!("unknown type byte '{}'", other.escape_ascii())),
    }
}

impl Resp {
    /// `+OK\r\n`
    pub fn ok() -> Resp {
        Resp::Simple(Bytes::from_static(b"OK"))
    }

    /// A simple (status) string.
    pub fn simple(s: &'static str) -> Resp {
        Resp::Simple(Bytes::from_static(s.as_bytes()))
    }

    /// An error reply. CR and LF are replaced with spaces so the reply stays
    /// one line.
    pub fn error(msg: impl AsRef<str>) -> Resp {
        let clean: String = msg
            .as_ref()
            .chars()
            .map(|c| if c == '\r' || c == '\n' { ' ' } else { c })
            .collect();
        Resp::Error(Bytes::from(clean))
    }

    /// A bulk string.
    pub fn bulk(data: impl Into<Bytes>) -> Resp {
        Resp::Bulk(data.into())
    }

    /// An array of bulk strings.
    pub fn bulk_array<I, B>(items: I) -> Resp
    where
        I: IntoIterator<Item = B>,
        B: Into<Bytes>,
    {
        Resp::Array(items.into_iter().map(|b| Resp::Bulk(b.into())).collect())
    }

    /// Append the RESP2 wire form of this value to `out`.
    pub fn encode(&self, out: &mut BytesMut) {
        match self {
            Resp::Simple(s) => put_line(out, b'+', s),
            Resp::Error(s) => put_line(out, b'-', s),
            Resp::Integer(n) => put_number(out, b':', *n < 0, n.unsigned_abs()),
            Resp::Bulk(b) | Resp::Double(b) | Resp::Verbatim(b) | Resp::BigNumber(b) => {
                put_number(out, b'$', false, b.len() as u64);
                out.put_slice(b);
                out.put_slice(b"\r\n");
            }
            Resp::Null => out.put_slice(b"$-1\r\n"),
            Resp::Array(items)
            | Resp::Map(items)
            | Resp::Set(items)
            | Resp::Pairs(items)
            | Resp::Push(items) => {
                put_number(out, b'*', false, items.len() as u64);
                for item in items {
                    item.encode(out);
                }
            }
            Resp::Keyed(items) => {
                put_number(out, b'*', false, (items.len() / 2) as u64);
                for entry in items.chunks(2) {
                    out.put_slice(b"*2\r\n");
                    for item in entry {
                        item.encode(out);
                    }
                }
            }
            Resp::NullArray => out.put_slice(b"*-1\r\n"),
            Resp::Several(items) => {
                for item in items {
                    item.encode(out);
                }
            }
            Resp::Wire(bytes) => out.put_slice(bytes),
            Resp::Boolean(yes) => out.put_slice(if *yes { b":1\r\n" } else { b":0\r\n" }),
            Resp::Either(forms) => forms.0.encode(out),
        }
    }

    /// Append the RESP3 wire form of this value to `out`.
    pub fn encode3(&self, out: &mut BytesMut) {
        let all = |out: &mut BytesMut, items: &[Resp]| {
            for item in items {
                item.encode3(out);
            }
        };
        match self {
            Resp::Simple(s) => put_line(out, b'+', s),
            Resp::Error(s) => put_line(out, b'-', s),
            Resp::Integer(n) => put_number(out, b':', *n < 0, n.unsigned_abs()),
            Resp::Bulk(b) => {
                put_number(out, b'$', false, b.len() as u64);
                out.put_slice(b);
                out.put_slice(b"\r\n");
            }
            Resp::Null | Resp::NullArray => out.put_slice(b"_\r\n"),
            Resp::Array(items) => {
                put_number(out, b'*', false, items.len() as u64);
                all(out, items);
            }
            Resp::Map(items) | Resp::Keyed(items) => {
                put_number(out, b'%', false, (items.len() / 2) as u64);
                all(out, items);
            }
            Resp::Set(items) => {
                put_number(out, b'~', false, items.len() as u64);
                all(out, items);
            }
            Resp::Pairs(items) => {
                put_number(out, b'*', false, (items.len() / 2) as u64);
                for pair in items.chunks(2) {
                    out.put_slice(b"*2\r\n");
                    all(out, pair);
                }
            }
            Resp::Double(text) => put_line(out, b',', text),
            Resp::BigNumber(text) => put_line(out, b'(', text),
            Resp::Verbatim(text) => {
                put_number(out, b'=', false, text.len() as u64 + 4);
                out.put_slice(b"txt:");
                out.put_slice(text);
                out.put_slice(b"\r\n");
            }
            Resp::Push(items) => {
                put_number(out, b'>', false, items.len() as u64);
                all(out, items);
            }
            Resp::Several(items) => all(out, items),
            Resp::Wire(bytes) => out.put_slice(bytes),
            Resp::Boolean(yes) => out.put_slice(if *yes { b"#t\r\n" } else { b"#f\r\n" }),
            Resp::Either(forms) => forms.1.encode3(out),
        }
    }

    /// Append the RESP2 wire form of this value to `out`, deferring large bulk
    /// payloads (`>= LARGE_BULK_THRESHOLD`) into `large` for zero-copy
    /// vectored writes (`writev`).
    pub fn encode_vectored(&self, out: &mut BytesMut, large: &mut LargeOut) {
        match self {
            Resp::Simple(s) => put_line(out, b'+', s),
            Resp::Error(s) => put_line(out, b'-', s),
            Resp::Integer(n) => put_number(out, b':', *n < 0, n.unsigned_abs()),
            Resp::Bulk(b) if b.len() >= LARGE_BULK_THRESHOLD => {
                large.push_bulk(out, b.clone());
            }
            Resp::Bulk(b) | Resp::Double(b) | Resp::Verbatim(b) | Resp::BigNumber(b) => {
                put_number(out, b'$', false, b.len() as u64);
                out.put_slice(b);
                out.put_slice(b"\r\n");
            }
            Resp::Null => out.put_slice(b"$-1\r\n"),
            Resp::Array(items)
            | Resp::Map(items)
            | Resp::Set(items)
            | Resp::Pairs(items)
            | Resp::Push(items) => {
                put_number(out, b'*', false, items.len() as u64);
                for item in items {
                    item.encode_vectored(out, large);
                }
            }
            Resp::Keyed(items) => {
                put_number(out, b'*', false, (items.len() / 2) as u64);
                for entry in items.chunks(2) {
                    out.put_slice(b"*2\r\n");
                    for item in entry {
                        item.encode_vectored(out, large);
                    }
                }
            }
            Resp::NullArray => out.put_slice(b"*-1\r\n"),
            Resp::Several(items) => {
                for item in items {
                    item.encode_vectored(out, large);
                }
            }
            Resp::Wire(bytes) => out.put_slice(bytes),
            Resp::Boolean(yes) => out.put_slice(if *yes { b":1\r\n" } else { b":0\r\n" }),
            Resp::Either(forms) => forms.0.encode_vectored(out, large),
        }
    }

    /// Append the RESP3 wire form of this value to `out`, deferring large bulk
    /// payloads (`>= LARGE_BULK_THRESHOLD`) into `large` for zero-copy
    /// vectored writes (`writev`).
    pub fn encode3_vectored(&self, out: &mut BytesMut, large: &mut LargeOut) {
        let all = |out: &mut BytesMut, large: &mut LargeOut, items: &[Resp]| {
            for item in items {
                item.encode3_vectored(out, large);
            }
        };
        match self {
            Resp::Simple(s) => put_line(out, b'+', s),
            Resp::Error(s) => put_line(out, b'-', s),
            Resp::Integer(n) => put_number(out, b':', *n < 0, n.unsigned_abs()),
            Resp::Bulk(b) if b.len() >= LARGE_BULK_THRESHOLD => {
                large.push_bulk(out, b.clone());
            }
            Resp::Bulk(b) => {
                put_number(out, b'$', false, b.len() as u64);
                out.put_slice(b);
                out.put_slice(b"\r\n");
            }
            Resp::Null | Resp::NullArray => out.put_slice(b"_\r\n"),
            Resp::Array(items) => {
                put_number(out, b'*', false, items.len() as u64);
                all(out, large, items);
            }
            Resp::Map(items) | Resp::Keyed(items) => {
                put_number(out, b'%', false, (items.len() / 2) as u64);
                all(out, large, items);
            }
            Resp::Set(items) => {
                put_number(out, b'~', false, items.len() as u64);
                all(out, large, items);
            }
            Resp::Pairs(items) => {
                put_number(out, b'*', false, (items.len() / 2) as u64);
                for pair in items.chunks(2) {
                    out.put_slice(b"*2\r\n");
                    all(out, large, pair);
                }
            }
            Resp::Double(text) => put_line(out, b',', text),
            Resp::BigNumber(text) => put_line(out, b'(', text),
            Resp::Verbatim(text) => {
                put_number(out, b'=', false, text.len() as u64 + 4);
                out.put_slice(b"txt:");
                out.put_slice(text);
                out.put_slice(b"\r\n");
            }
            Resp::Push(items) => {
                put_number(out, b'>', false, items.len() as u64);
                all(out, large, items);
            }
            Resp::Several(items) => all(out, large, items),
            Resp::Wire(bytes) => out.put_slice(bytes),
            Resp::Boolean(yes) => out.put_slice(if *yes { b"#t\r\n" } else { b"#f\r\n" }),
            Resp::Either(forms) => forms.1.encode3_vectored(out, large),
        }
    }

    /// Turn this value into the one RESP2 sends for it, in place: maps, sets,
    /// pairs and pushes become arrays, doubles and verbatim strings become
    /// bulk strings. Nothing is copied, but for the small arrays a keyed
    /// map's entries become. (Several replies stay several, and wire bytes
    /// stay what they are: neither is one RESP2 value.)
    pub fn make_resp2(&mut self) {
        match self {
            Resp::Array(items) | Resp::Several(items) => {
                items.iter_mut().for_each(Resp::make_resp2);
            }
            Resp::Map(items) | Resp::Set(items) | Resp::Pairs(items) | Resp::Push(items) => {
                items.iter_mut().for_each(Resp::make_resp2);
                *self = Resp::Array(std::mem::take(items));
            }
            Resp::Keyed(items) => {
                items.iter_mut().for_each(Resp::make_resp2);
                let mut entries = Vec::with_capacity(items.len() / 2);
                let mut items = std::mem::take(items).into_iter();
                while let (Some(key), Some(value)) = (items.next(), items.next()) {
                    entries.push(Resp::Array(vec![key, value]));
                }
                *self = Resp::Array(entries);
            }
            Resp::Double(text) | Resp::Verbatim(text) | Resp::BigNumber(text) => {
                *self = Resp::Bulk(std::mem::take(text));
            }
            Resp::Boolean(yes) => *self = Resp::Integer(i64::from(*yes)),
            Resp::Either(forms) => {
                let mut resp2 = std::mem::replace(&mut forms.0, Resp::Null);
                resp2.make_resp2();
                *self = resp2;
            }
            _ => {}
        }
    }

    /// The RESP2 wire form of this value as a fresh buffer.
    pub fn to_bytes(&self) -> Bytes {
        let mut out = BytesMut::new();
        self.encode(&mut out);
        out.freeze()
    }

    /// The RESP3 wire form of this value as a fresh buffer.
    pub fn to_bytes3(&self) -> Bytes {
        let mut out = BytesMut::new();
        self.encode3(&mut out);
        out.freeze()
    }
}

/// Minimum bulk-string payload size (bytes) that bypasses copying into the
/// connection's `output` buffer and is written directly via vectored I/O
/// (`writev`). Below this threshold copying into `output` is cheaper than
/// adding an `IoSlice` entry.
pub const LARGE_BULK_THRESHOLD: usize = 4096;

/// Deferred large bulk payloads interleaved into a connection's `output`
/// buffer so they can be sent via vectored I/O (`writev`) without copying
/// their bytes into `output`.
///
/// Each entry `(offset, data)` inserts `data` immediately before
/// `output[offset..]`. Offsets are monotonically non-decreasing. When no large
/// bulk reply is queued, `chunks` stays empty (zero heap allocations on the
/// small-key hot path).
#[derive(Default)]
pub struct LargeOut {
    chunks: Vec<(usize, Bytes)>,
    bytes: usize,
}

impl LargeOut {
    #[inline]
    pub fn new() -> Self {
        Self::default()
    }

    #[inline]
    pub fn is_empty(&self) -> bool {
        self.chunks.is_empty()
    }

    #[inline]
    pub fn len(&self) -> usize {
        self.chunks.len()
    }

    #[inline]
    pub fn bytes(&self) -> usize {
        self.bytes
    }

    #[inline]
    pub fn chunks(&self) -> &[(usize, Bytes)] {
        &self.chunks
    }

    /// Encode `$<len>\r\n<data>\r\n` with zero payload copy: only the length
    /// header and trailing CRLF are written into `output`, and `(offset, data)`
    /// is queued for vectored output.
    #[inline]
    pub fn push_bulk(&mut self, output: &mut BytesMut, data: Bytes) {
        put_number(output, b'$', false, data.len() as u64);
        let offset = output.len();
        self.bytes += data.len();
        self.chunks.push((offset, data));
        output.put_slice(b"\r\n");
    }

    /// Clear all queued chunks, shrinking the backing vector if a huge reply
    /// grew it past 64 entries.
    #[inline]
    pub fn clear(&mut self) {
        self.chunks.clear();
        self.bytes = 0;
        if self.chunks.capacity() > 64 {
            self.chunks = Vec::new();
        }
    }
}

fn put_line(out: &mut BytesMut, kind: u8, body: &[u8]) {
    out.put_u8(kind);
    out.put_slice(body);
    out.put_slice(b"\r\n");
}

/// A line holding a number, formatted on the stack: replies carry a length
/// or an integer, and formatting one should not cost an allocation.
fn put_number(out: &mut BytesMut, kind: u8, negative: bool, mut magnitude: u64) {
    let mut digits = [0u8; 20]; // u64::MAX has 20 digits
    let mut at = digits.len();
    loop {
        at -= 1;
        digits[at] = b'0' + (magnitude % 10) as u8;
        magnitude /= 10;
        if magnitude == 0 {
            break;
        }
    }
    out.put_u8(kind);
    if negative {
        out.put_u8(b'-');
    }
    out.put_slice(&digits[at..]);
    out.put_slice(b"\r\n");
}

/// Records the largest allocation made by the current thread, so tests can
/// check that a declared length is not trusted for pre-allocation.
#[cfg(test)]
pub(crate) mod alloc_probe {
    use std::alloc::{GlobalAlloc, Layout, System};
    use std::cell::Cell;

    thread_local! {
        static LARGEST: Cell<usize> = const { Cell::new(0) };
        static COUNT: Cell<usize> = const { Cell::new(0) };
    }

    fn note(size: usize) {
        let _ = LARGEST.try_with(|largest| largest.set(largest.get().max(size)));
        let _ = COUNT.try_with(|count| count.set(count.get() + 1));
    }

    pub struct Probe;

    // SAFETY: every call is forwarded unchanged to the system allocator.
    unsafe impl GlobalAlloc for Probe {
        unsafe fn alloc(&self, layout: Layout) -> *mut u8 {
            note(layout.size());
            System.alloc(layout)
        }

        unsafe fn alloc_zeroed(&self, layout: Layout) -> *mut u8 {
            note(layout.size());
            System.alloc_zeroed(layout)
        }

        unsafe fn dealloc(&self, ptr: *mut u8, layout: Layout) {
            System.dealloc(ptr, layout)
        }

        unsafe fn realloc(&self, ptr: *mut u8, layout: Layout, new_size: usize) -> *mut u8 {
            note(new_size);
            System.realloc(ptr, layout, new_size)
        }
    }

    #[global_allocator]
    static PROBE: Probe = Probe;

    /// The largest single allocation `f` made on this thread.
    pub fn largest_allocation_during(f: impl FnOnce()) -> usize {
        LARGEST.with(|largest| largest.set(0));
        f();
        LARGEST.with(Cell::get)
    }

    /// How many allocations (and reallocations) `f` made on this thread.
    pub fn allocations_during(f: impl FnOnce()) -> usize {
        COUNT.with(|count| count.set(0));
        f();
        COUNT.with(Cell::get)
    }
}

thread_local! {
    /// Whether the command this thread is running is for a RESP3 connection.
    static FOR_RESP3: std::cell::Cell<bool> = const { std::cell::Cell::new(false) };
}

/// Whether the command being run on this thread will be answered in RESP3.
///
/// A reply is written in its connection's protocol when it is sent, so a
/// command need not know; this is for the rare one whose work depends on
/// the bytes its reply will take (`XREAD ... MAXSIZE`). It is `false`
/// outside a [`Resp3Scope`], and so for everything a plain connection runs.
pub(crate) fn for_resp3() -> bool {
    FOR_RESP3.with(|flag| flag.get())
}

/// While one of these lives, [`for_resp3`] is `true` on its thread.
pub(crate) struct Resp3Scope(());

impl Resp3Scope {
    pub(crate) fn enter() -> Resp3Scope {
        FOR_RESP3.with(|flag| flag.set(true));
        Resp3Scope(())
    }
}

impl Drop for Resp3Scope {
    fn drop(&mut self) {
        FOR_RESP3.with(|flag| flag.set(false));
    }
}

/// While one of these lives, [`for_resp3`] is what it was made with on its
/// thread; then it is again what it was before. For a thread that runs a
/// command on behalf of another connection (see [`crate::blocking`]).
pub(crate) struct ProtocolScope(bool);

impl ProtocolScope {
    pub(crate) fn set(resp3: bool) -> ProtocolScope {
        ProtocolScope(FOR_RESP3.with(|flag| flag.replace(resp3)))
    }
}

impl Drop for ProtocolScope {
    fn drop(&mut self) {
        FOR_RESP3.with(|flag| flag.set(self.0));
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn b(s: &'static [u8]) -> Bytes {
        Bytes::from_static(s)
    }

    /// Every valid message used by the prefix and round-trip tests.
    fn samples() -> Vec<(&'static [u8], Resp)> {
        vec![
            (b"+OK\r\n", Resp::Simple(b(b"OK"))),
            (b"+\r\n", Resp::Simple(b(b""))),
            (b"-ERR bad thing\r\n", Resp::Error(b(b"ERR bad thing"))),
            (b":0\r\n", Resp::Integer(0)),
            (b":-42\r\n", Resp::Integer(-42)),
            (b":9223372036854775807\r\n", Resp::Integer(i64::MAX)),
            (b"$3\r\nfoo\r\n", Resp::Bulk(b(b"foo"))),
            (b"$0\r\n\r\n", Resp::Bulk(b(b""))),
            (b"$-1\r\n", Resp::Null),
            (b"$4\r\na\r\nb\r\n", Resp::Bulk(b(b"a\r\nb"))),
            (b"*0\r\n", Resp::Array(vec![])),
            (b"*-1\r\n", Resp::NullArray),
            (
                b"*2\r\n$3\r\nGET\r\n$3\r\nkey\r\n",
                Resp::Array(vec![Resp::Bulk(b(b"GET")), Resp::Bulk(b(b"key"))]),
            ),
            (
                b"*3\r\n:1\r\n*1\r\n+x\r\n$-1\r\n",
                Resp::Array(vec![
                    Resp::Integer(1),
                    Resp::Array(vec![Resp::Simple(b(b"x"))]),
                    Resp::Null,
                ]),
            ),
        ]
    }

    #[test]
    fn parses_complete_values() {
        for (wire, expected) in samples() {
            assert_eq!(
                parse(wire),
                Ok((expected, wire.len())),
                "{:?}",
                wire.escape_ascii().to_string()
            );
        }
    }

    #[test]
    fn every_strict_prefix_is_incomplete() {
        for (wire, _) in samples() {
            for cut in 0..wire.len() {
                assert_eq!(
                    parse(&wire[..cut]),
                    Err(ParseError::Incomplete),
                    "prefix {:?}",
                    wire[..cut].escape_ascii().to_string()
                );
            }
        }
    }

    #[test]
    fn trailing_bytes_are_not_consumed() {
        for (wire, expected) in samples() {
            let mut buf = wire.to_vec();
            buf.extend_from_slice(b"*1\r\n$4\r\nPI");
            assert_eq!(parse(&buf), Ok((expected, wire.len())));
        }
    }

    #[test]
    fn encode_round_trips() {
        for (wire, value) in samples() {
            assert_eq!(&value.to_bytes()[..], wire);
        }
    }

    #[test]
    fn pipelined_values_parse_one_at_a_time() {
        let buf = b"+OK\r\n:7\r\n$2\r\nhi\r\n";
        let (first, n1) = parse(buf).unwrap();
        let (second, n2) = parse(&buf[n1..]).unwrap();
        let (third, n3) = parse(&buf[n1 + n2..]).unwrap();
        assert_eq!(first, Resp::Simple(b(b"OK")));
        assert_eq!(second, Resp::Integer(7));
        assert_eq!(third, Resp::Bulk(b(b"hi")));
        assert_eq!(n1 + n2 + n3, buf.len());
    }

    #[test]
    fn rejects_invalid_input() {
        let cases: &[&[u8]] = &[
            b"?what\r\n",
            b"$-2\r\n",
            b"*-2\r\n",
            b"$abc\r\n",
            b"$a",
            b"$1x",
            b":12a\r\n",
            b":\r\n",
            b":-\r\n",
            b":+5\r\n",
            b": 5\r\n",
            b":99999999999999999999\r\n",
            b"$3\r\nfooXY",
            b"$3\r\nfooX",
            b"$3\r\nfoo\rX",
            b"+OK\n",
            b"+O\rK\r\n",
            b"+O\rK",
            b"$999999999999\r\n",
            b"*999999999999\r\n",
        ];
        for case in cases {
            assert!(
                matches!(parse(case), Err(ParseError::Invalid(_))),
                "{:?} gave {:?}",
                case.escape_ascii().to_string(),
                parse(case)
            );
        }
    }

    #[test]
    fn rejects_deep_nesting() {
        let mut buf = Vec::new();
        for _ in 0..=MAX_DEPTH {
            buf.extend_from_slice(b"*1\r\n");
        }
        buf.extend_from_slice(b":1\r\n");
        assert!(matches!(parse(&buf), Err(ParseError::Invalid(_))));

        let mut ok = Vec::new();
        for _ in 0..MAX_DEPTH {
            ok.extend_from_slice(b"*1\r\n");
        }
        ok.extend_from_slice(b":1\r\n");
        assert!(parse(&ok).is_ok());
    }

    #[test]
    fn huge_declared_array_does_not_allocate() {
        // A header with no body must just be incomplete, and must not make
        // the parser reserve room for what the header declares.
        let largest = alloc_probe::largest_allocation_during(|| {
            assert_eq!(parse(b"*1048576\r\n"), Err(ParseError::Incomplete));
        });
        assert!(largest < 64 * 1024, "parse allocated {largest} bytes");
        let largest = alloc_probe::largest_allocation_during(|| {
            assert_eq!(
                parse_command(b"*2147483647\r\n"),
                Err(ParseError::Incomplete)
            );
            let mut parser = CommandParser::new();
            assert_eq!(
                parser.parse(b"*2147483647\r\n$1\r\na\r\n").unwrap(),
                (None, 0)
            );
        });
        assert!(
            largest < 64 * 1024,
            "parse_command allocated {largest} bytes"
        );
    }

    #[test]
    fn overlong_line_is_invalid() {
        let mut buf = vec![b'+'];
        buf.resize(MAX_LINE_LEN + 10, b'a');
        assert!(matches!(parse(&buf), Err(ParseError::Invalid(_))));
    }

    #[test]
    fn line_of_exactly_the_maximum_length_is_accepted() {
        let mut longest = vec![b'+'];
        longest.resize(1 + MAX_LINE_LEN, b'a');
        longest.extend_from_slice(b"\r\n");
        let (value, used) = parse(&longest).unwrap();
        assert_eq!(value, Resp::Simple(Bytes::from(vec![b'a'; MAX_LINE_LEN])));
        assert_eq!(used, longest.len());
        // Every prefix of it, the CR included, is merely incomplete.
        for cut in [MAX_LINE_LEN, MAX_LINE_LEN + 1, MAX_LINE_LEN + 2] {
            assert_eq!(
                parse(&longest[..cut]),
                Err(ParseError::Incomplete),
                "cut at {cut}"
            );
        }
        // One byte more is invalid, terminated or not.
        let mut too_long = vec![b'+'];
        too_long.resize(2 + MAX_LINE_LEN, b'a');
        assert!(matches!(parse(&too_long), Err(ParseError::Invalid(_))));
        too_long.extend_from_slice(b"\r\n");
        assert!(matches!(parse(&too_long), Err(ParseError::Invalid(_))));
    }

    #[test]
    fn inline_line_of_exactly_the_maximum_length_is_accepted() {
        let mut longest = vec![b'a'; MAX_INLINE_LEN];
        assert_eq!(parse_command(&longest), Err(ParseError::Incomplete));
        longest.push(b'\n');
        assert_eq!(parse_command(&longest).unwrap().1, MAX_INLINE_LEN + 1);
        let mut too_long = vec![b'a'; MAX_INLINE_LEN + 1];
        assert!(matches!(
            parse_command(&too_long),
            Err(ParseError::Invalid(_))
        ));
        too_long.push(b'\n');
        assert!(matches!(
            parse_command(&too_long),
            Err(ParseError::Invalid(_))
        ));
    }

    /// Commands, valid and invalid, used by the incremental-parser tests.
    fn command_samples() -> Vec<&'static [u8]> {
        vec![
            b"*3\r\n$3\r\nSET\r\n$1\r\nk\r\n$1\r\nv\r\n",
            b"*1\r\n$4\r\nPING\r\n",
            b"*2\r\n$4\r\nECHO\r\n$0\r\n\r\n",
            b"*2\r\n$4\r\nECHO\r\n$4\r\na\r\nb\r\n",
            b"*0\r\n",
            b"*-1\r\n",
            b"*-2\r\n",
            b"*-9223372036854775808\r\n",
            b"*12\r\n$1\r\na\r\n$1\r\na\r\n$1\r\na\r\n$1\r\na\r\n$1\r\na\r\n$1\r\na\r\n\
              $1\r\na\r\n$1\r\na\r\n$1\r\na\r\n$1\r\na\r\n$1\r\na\r\n$10\r\n0123456789\r\n",
            b"PING\r\n",
            b"SET k \"a b\" 'c d'\n",
            b"\r\n",
            b"*2\r\n:1\r\n",
            b"*01\r\n",
            b"*-0\r\n",
            b"*1\r\n$-1\r\n",
            b"*1\r\n$04\r\nPING\r\n",
            b"*1\r\n$3\r\nfooXY",
            b"*1\r\n$3\r\nfoo\rX",
            b"*1x",
            b"*2147483648\r\n",
            b"*1\r\n$536870913\r\n",
            b"*-9223372036854775809\r\n",
            b"SET k \"a\r\n",
            b"ECHO a\x00b\r\nPING\r\n",
        ]
    }

    /// Feed `wire` to one parser in the given pieces, dropping consumed bytes
    /// as a server would. Returns the first command or error.
    fn feed_in_pieces(wire: &[u8], cuts: &[usize]) -> Result<(Vec<Bytes>, usize), ParseError> {
        let mut parser = CommandParser::new();
        let mut consumed = 0;
        for &cut in cuts.iter().chain(std::iter::once(&wire.len())) {
            match parser.parse(&wire[consumed..cut])? {
                (Some(args), used) => return Ok((args, consumed + used)),
                (None, used) => consumed += used,
            }
        }
        Err(ParseError::Incomplete)
    }

    #[test]
    fn incremental_parse_does_not_depend_on_read_boundaries() {
        for wire in command_samples() {
            let whole = parse_command(wire);
            let shown = wire.escape_ascii().to_string();
            for cut in 0..=wire.len() {
                let piecewise = feed_in_pieces(wire, &[cut]);
                match (&whole, &piecewise) {
                    (Err(ParseError::Invalid(_)), Err(ParseError::Invalid(_))) => {}
                    _ => assert_eq!(piecewise, whole, "{shown} cut at {cut}"),
                }
            }
            let every_byte: Vec<usize> = (0..wire.len()).collect();
            match (&whole, feed_in_pieces(wire, &every_byte)) {
                (Err(ParseError::Invalid(_)), Err(ParseError::Invalid(_))) => {}
                (_, piecewise) => assert_eq!(piecewise, whole, "{shown} byte by byte"),
            }
        }
    }

    #[test]
    fn every_strict_prefix_of_a_command_is_incomplete() {
        for wire in command_samples() {
            if let Ok((_, used)) = parse_command(wire) {
                for cut in 0..used {
                    assert_eq!(parse_command(&wire[..cut]), Err(ParseError::Incomplete));
                }
            }
        }
    }

    #[test]
    fn parser_keeps_its_place_between_reads() {
        let mut parser = CommandParser::new();
        // Nothing is consumed until the command is complete: each read gets
        // the whole command so far, and the bytes already examined are not
        // examined again.
        assert_eq!(
            parser.parse(b"*2\r\n$4\r\nECHO\r\n$5\r\nhel").unwrap(),
            (None, 0)
        );
        assert_eq!(
            parser.parse(b"*2\r\n$4\r\nECHO\r\n$5\r\nhello").unwrap(),
            (None, 0)
        );
        assert_eq!(
            parser.parse(b"*2\r\n$4\r\nECHO\r\n$5\r\nhello\r\n*1").unwrap(),
            (Some(vec![b(b"ECHO"), b(b"hello")]), 25)
        );
        assert_eq!(parser.parse(b"*1").unwrap(), (None, 0));
    }

    #[test]
    fn next_shares_the_command_allocation() {
        let wire = b"*2\r\n$4\r\nECHO\r\n$5\r\nhello\r\n*1\r\n$4\r\nPING\r\n";
        let mut input = BytesMut::from(&wire[..]);
        let mut parser = CommandParser::new();
        {
            let args = parser.next(&mut input).unwrap().unwrap();
            assert_eq!(args, [b(b"ECHO"), b(b"hello")]);
            // Both arguments point into the one command allocation.
            assert_eq!(args[1].as_ptr() as usize - args[0].as_ptr() as usize, 10);
        }
        assert_eq!(&input[..], b"*1\r\n$4\r\nPING\r\n");
        assert_eq!(parser.next(&mut input).unwrap().unwrap(), [b(b"PING")]);
        assert!(input.is_empty());
        assert_eq!(parser.next(&mut input).unwrap(), None);
    }

    #[test]
    fn next_parses_inline_commands() {
        let mut input = BytesMut::from(&b"SET k \"a b\"\r\nPING\r\n"[..]);
        let mut parser = CommandParser::new();
        assert_eq!(
            parser.next(&mut input).unwrap().unwrap(),
            [b(b"SET"), b(b"k"), b(b"a b")]
        );
        assert_eq!(parser.next(&mut input).unwrap().unwrap(), [b(b"PING")]);
        assert_eq!(parser.next(&mut input).unwrap(), None);
    }

    #[test]
    fn next_does_not_depend_on_read_boundaries() {
        let wire = b"*3\r\n$3\r\nSET\r\n$1\r\nk\r\n$1\r\nv\r\n";
        let mut input = BytesMut::new();
        let mut parser = CommandParser::new();
        for (i, &byte) in wire.iter().enumerate() {
            input.extend_from_slice(&[byte]);
            let got = parser.next(&mut input).unwrap().map(|args| args.to_vec());
            if i + 1 < wire.len() {
                assert_eq!(got, None, "cut at {}", i + 1);
            } else {
                assert_eq!(got, Some(vec![b(b"SET"), b(b"k"), b(b"v")]));
            }
        }
    }

    #[test]
    fn numbers_encode_as_decimal() {
        for n in [0, 1, -1, 9, 10, -10, 1234567890, i64::MAX, i64::MIN] {
            assert_eq!(Resp::Integer(n).to_bytes(), format!(":{n}\r\n").as_bytes());
        }
        let mut out = BytesMut::new();
        put_number(&mut out, b'$', false, u64::MAX);
        assert_eq!(&out[..], format!("${}\r\n", u64::MAX).as_bytes());
        assert_eq!(Resp::Bulk(b(b"hello")).to_bytes(), &b"$5\r\nhello\r\n"[..]);
        assert_eq!(Resp::Array(Vec::new()).to_bytes(), &b"*0\r\n"[..]);
    }

    #[test]
    fn next_gives_back_room_for_many_arguments() {
        let mut wire = b"*100000\r\n".to_vec();
        for _ in 0..100_000 {
            wire.extend_from_slice(b"$1\r\na\r\n");
        }
        let mut input = BytesMut::from(&wire[..]);
        let mut parser = CommandParser::new();
        assert_eq!(parser.next(&mut input).unwrap().unwrap().len(), 100_000);
        assert_eq!(parser.next(&mut input).unwrap(), None);
        assert!(parser.args.capacity() <= MAX_KEPT_ARGS);
        assert!(parser.ranges.capacity() <= MAX_KEPT_ARGS);
    }

    #[test]
    fn next_does_not_allocate_once_warm() {
        let wire = b"*3\r\n$3\r\nSET\r\n$1\r\nk\r\n$1\r\nv\r\n";
        let mut input = BytesMut::with_capacity(wire.len() * 2);
        input.extend_from_slice(wire);
        let mut parser = CommandParser::new();
        // The first command grows the vectors the parser reuses.
        let _ = parser.next(&mut input).unwrap();
        input.extend_from_slice(wire);
        let allocations = alloc_probe::allocations_during(|| {
            let args = parser.next(&mut input).unwrap().unwrap();
            assert_eq!(args, [b(b"SET"), b(b"k"), b(b"v")]);
        });
        assert_eq!(allocations, 0, "{allocations} allocations");
    }

    #[test]
    fn command_errors_match_redis() {
        let cases: &[(&[u8], &str)] = &[
            (b"*2\r\n:1\r\n", "expected '$', got ':'"),
            (b"*3\r\n$4\r\nPING\r\n-x", "expected '$', got '-'"),
            (b"*01\r\n", "invalid multibulk length"),
            (b"*-0\r\n", "invalid multibulk length"),
            (b"*+1\r\n", "invalid multibulk length"),
            (b"*\r\n", "invalid multibulk length"),
            (b"*1 \r\n", "invalid multibulk length"),
            (b"*2147483648\r\n", "invalid multibulk length"),
            (b"*1\r\n$04\r\n", "invalid bulk length"),
            (b"*1\r\n$-1\r\n", "invalid bulk length"),
            (b"*1\r\n$-0\r\n", "invalid bulk length"),
            (b"*1\r\n$\r\n", "invalid bulk length"),
            (b"*1\r\n$536870913\r\n", "invalid bulk length"),
            (b"SET k \"a b\r\n", "unbalanced quotes in request"),
        ];
        for (wire, message) in cases {
            assert_eq!(
                parse_command(wire),
                Err(ParseError::Invalid(message.to_string())),
                "{}",
                wire.escape_ascii()
            );
        }
        assert_eq!(
            parse_command(b"*2147483647\r\n"),
            Err(ParseError::Incomplete)
        );
        assert_eq!(parse_command(b"*-2\r\nPING"), Ok((vec![], 5)));
        assert_eq!(parse_command(b"*-10\r\n"), Ok((vec![], 6)));
    }

    #[test]
    fn inline_arguments_are_split_like_redis() {
        let cases: &[(&[u8], &[&[u8]])] = &[
            (b"ECHO \"a b\"", &[b"ECHO", b"a b"]),
            (b"ECHO 'a b'", &[b"ECHO", b"a b"]),
            (b"ECHO \"\\x41\\n\"", &[b"ECHO", b"A\n"]),
            (b"ECHO \"\" ''", &[b"ECHO", b"", b""]),
            (b"ECHO ab\"cd\"", &[b"ECHO", b"abcd"]),
            (b"ECHO a'b'", &[b"ECHO", b"ab"]),
            (b"ECHO a\x0bb", &[b"ECHO", b"a\x0bb"]),
            (b"ECHO a\x0cb", &[b"ECHO", b"a\x0cb"]),
            (b"\x0b\x0cECHO x\t", &[b"ECHO", b"x"]),
            (b"ECHO a\rb", &[b"ECHO", b"a", b"b"]),
            (b"ECHO \"a\"\x0bb", &[b"ECHO", b"a", b"b"]),
            (b"ECHO 'it\\'s'", &[b"ECHO", b"it's"]),
            (b"ECHO 'a\\nb'", &[b"ECHO", b"a\\nb"]),
            (b"ECHO \"\\xZZ\"", &[b"ECHO", b"xZZ"]),
            (b"ECHO \"\\x4\"", &[b"ECHO", b"x4"]),
            (b"ECHO \"\\X41\"", &[b"ECHO", b"X41"]),
            (
                b"ECHO \"\\q\\b\\a\\r\\t\\\\\\\"\"",
                &[b"ECHO", b"q\x08\x07\r\t\\\""],
            ),
            (b"ECHO a\x00b c", &[b"ECHO", b"a"]),
            (b"ECHO \"a\x00b\"", &[]),
            (b"", &[]),
            (b"   ", &[]),
        ];
        for (line, expected) in cases {
            let expected: Vec<Bytes> = expected.iter().map(|a| Bytes::copy_from_slice(a)).collect();
            match split_inline(line) {
                Ok(args) => assert_eq!(args, expected, "{}", line.escape_ascii()),
                // A NUL inside quotes leaves them unterminated.
                Err(e) => assert!(
                    expected.is_empty() && line.contains(&0),
                    "{}: {e}",
                    line.escape_ascii()
                ),
            }
        }
        for bad in [
            &b"ECHO \"a b"[..],
            b"ECHO \"a\"b",
            b"ECHO 'a'b",
            b"ECHO \"a\\\"",
            b"ECHO 'a",
        ] {
            assert!(split_inline(bad).is_err(), "{}", bad.escape_ascii());
        }
    }

    #[test]
    fn parses_commands() {
        let wire = b"*3\r\n$3\r\nSET\r\n$1\r\nk\r\n$1\r\nv\r\nrest";
        let (args, used) = parse_command(wire).unwrap();
        assert_eq!(args, vec![b(b"SET"), b(b"k"), b(b"v")]);
        assert_eq!(used, wire.len() - 4);
    }

    #[test]
    fn parses_inline_commands() {
        let (args, used) = parse_command(b"SET  k   v\r\nPING\r\n").unwrap();
        assert_eq!(args, vec![b(b"SET"), b(b"k"), b(b"v")]);
        assert_eq!(used, 12);
        assert_eq!(parse_command(b"\r\n"), Ok((vec![], 2)));
        assert_eq!(parse_command(b"PING\n"), Ok((vec![b(b"PING")], 5)));
        assert_eq!(parse_command(b"PIN"), Err(ParseError::Incomplete));
        assert_eq!(parse_command(b"PING\r"), Err(ParseError::Incomplete));
        assert_eq!(parse_command(b""), Err(ParseError::Incomplete));
    }

    #[test]
    fn command_must_be_bulk_strings() {
        assert!(matches!(
            parse_command(b"*1\r\n:1\r\n"),
            Err(ParseError::Invalid(_))
        ));
        assert_eq!(parse_command(b"*0\r\n"), Ok((vec![], 4)));
        assert_eq!(parse_command(b"*-1\r\n"), Ok((vec![], 5)));
    }

    #[test]
    fn error_replies_stay_on_one_line() {
        assert_eq!(&Resp::error("ERR a\r\nb").to_bytes()[..], b"-ERR a  b\r\n");
    }

    #[test]
    fn replies_take_the_shape_of_their_protocol() {
        let bulk = |text: &'static str| Resp::Bulk(b(text.as_bytes()));
        let double = |text: &'static str| Resp::Double(b(text.as_bytes()));
        // (value, RESP2, RESP3)
        let cases: Vec<(Resp, &[u8], &[u8])> = vec![
            (Resp::Null, b"$-1\r\n", b"_\r\n"),
            (Resp::NullArray, b"*-1\r\n", b"_\r\n"),
            (
                Resp::Map(vec![bulk("a"), Resp::Integer(1), bulk("b"), Resp::Null]),
                b"*4\r\n$1\r\na\r\n:1\r\n$1\r\nb\r\n$-1\r\n",
                b"%2\r\n$1\r\na\r\n:1\r\n$1\r\nb\r\n_\r\n",
            ),
            (Resp::Map(Vec::new()), b"*0\r\n", b"%0\r\n"),
            (
                Resp::Set(vec![bulk("a"), bulk("b")]),
                b"*2\r\n$1\r\na\r\n$1\r\nb\r\n",
                b"~2\r\n$1\r\na\r\n$1\r\nb\r\n",
            ),
            (Resp::Set(Vec::new()), b"*0\r\n", b"~0\r\n"),
            (
                Resp::Pairs(vec![bulk("a"), double("1"), bulk("b"), double("inf")]),
                b"*4\r\n$1\r\na\r\n$1\r\n1\r\n$1\r\nb\r\n$3\r\ninf\r\n",
                b"*2\r\n*2\r\n$1\r\na\r\n,1\r\n*2\r\n$1\r\nb\r\n,inf\r\n",
            ),
            (Resp::Pairs(Vec::new()), b"*0\r\n", b"*0\r\n"),
            (
                Resp::Keyed(vec![bulk("a"), Resp::Array(vec![bulk("x")]), bulk("b"), Resp::Null]),
                b"*2\r\n*2\r\n$1\r\na\r\n*1\r\n$1\r\nx\r\n*2\r\n$1\r\nb\r\n$-1\r\n",
                b"%2\r\n$1\r\na\r\n*1\r\n$1\r\nx\r\n$1\r\nb\r\n_\r\n",
            ),
            (Resp::Keyed(Vec::new()), b"*0\r\n", b"%0\r\n"),
            (double("-1.5"), b"$4\r\n-1.5\r\n", b",-1.5\r\n"),
            (Resp::Verbatim(b(b"a\r\nb")), b"$4\r\na\r\nb\r\n", b"=8\r\ntxt:a\r\nb\r\n"),
            (
                Resp::Push(vec![bulk("message"), bulk("c"), bulk("m")]),
                b"*3\r\n$7\r\nmessage\r\n$1\r\nc\r\n$1\r\nm\r\n",
                b">3\r\n$7\r\nmessage\r\n$1\r\nc\r\n$1\r\nm\r\n",
            ),
            (Resp::Several(vec![Resp::Integer(1), Resp::Null]), b":1\r\n$-1\r\n", b":1\r\n_\r\n"),
            (Resp::Several(Vec::new()), b"", b""),
            (Resp::Wire(b(b"$-1\r\n")), b"$-1\r\n", b"$-1\r\n"),
            (
                Resp::Array(vec![Resp::Set(vec![double("2")]), Resp::Null]),
                b"*2\r\n*1\r\n$1\r\n2\r\n$-1\r\n",
                b"*2\r\n~1\r\n,2\r\n_\r\n",
            ),
        ];
        for (value, resp2, resp3) in cases {
            assert_eq!(&value.to_bytes()[..], resp2, "{value:?}");
            assert_eq!(&value.to_bytes3()[..], resp3, "{value:?}");
            // What RESP2 sends for it parses back as its RESP2 value,
            // unless it is not one value.
            let mut plain = value.clone();
            plain.make_resp2();
            assert_eq!(&plain.to_bytes()[..], resp2, "{value:?}");
            if !matches!(value, Resp::Several(_) | Resp::Wire(_)) {
                assert_eq!(parse(resp2), Ok((plain, resp2.len())), "{value:?}");
            }
        }
        // The values RESP2 has are sent alike in both, nulls apart.
        for (wire, value) in samples() {
            if !wire.windows(2).any(|pair| pair == b"-1") {
                assert_eq!(&value.to_bytes3()[..], wire);
            }
        }
    }

    #[test]
    fn a_reply_is_no_larger_for_having_two_protocols() {
        // Replies are built and dropped for every command: the variants
        // RESP3 added must not have grown them.
        assert_eq!(std::mem::size_of::<Resp>(), std::mem::size_of::<Bytes>() + 8);
    }

    #[test]
    fn helpers_build_expected_values() {
        assert_eq!(&Resp::ok().to_bytes()[..], b"+OK\r\n");
        assert_eq!(
            &Resp::bulk_array(vec!["a", "bc"]).to_bytes()[..],
            b"*2\r\n$1\r\na\r\n$2\r\nbc\r\n"
        );
    }
}
