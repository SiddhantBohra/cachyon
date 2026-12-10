//! RESP2 wire protocol: a standalone parser and encoder.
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

/// One RESP2 value.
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
    /// `$-1\r\n`
    Null,
    /// `*2\r\n...`
    Array(Vec<Resp>),
    /// `*-1\r\n`
    NullArray,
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
pub fn parse_command(buf: &[u8]) -> Result<(Vec<Bytes>, usize), ParseError> {
    match buf.first() {
        None => Err(ParseError::Incomplete),
        Some(b'*') => {
            let (value, used) = parse(buf)?;
            Ok((into_command(value)?, used))
        }
        Some(_) => parse_inline(buf),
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

fn parse_inline(buf: &[u8]) -> Result<(Vec<Bytes>, usize), ParseError> {
    // Like Redis, accept a bare LF as well as CRLF here, so that
    // `echo PING | nc host port` works.
    let Some(end) = buf.iter().position(|&b| b == b'\n') else {
        if buf.len() > MAX_LINE_LEN {
            return invalid("too big inline request");
        }
        return Err(ParseError::Incomplete);
    };
    if end > MAX_LINE_LEN + 1 {
        return invalid("too big inline request");
    }
    let line = &buf[..end];
    let line = line.strip_suffix(b"\r").unwrap_or(line);
    let args = line
        .split(|b| b.is_ascii_whitespace())
        .filter(|part| !part.is_empty())
        .map(Bytes::copy_from_slice)
        .collect();
    Ok((args, end + 1))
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

    /// Append the wire form of this value to `out`.
    pub fn encode(&self, out: &mut BytesMut) {
        match self {
            Resp::Simple(s) => put_line(out, b'+', s),
            Resp::Error(s) => put_line(out, b'-', s),
            Resp::Integer(n) => put_line(out, b':', n.to_string().as_bytes()),
            Resp::Bulk(b) => {
                put_line(out, b'$', b.len().to_string().as_bytes());
                out.put_slice(b);
                out.put_slice(b"\r\n");
            }
            Resp::Null => out.put_slice(b"$-1\r\n"),
            Resp::Array(items) => {
                put_line(out, b'*', items.len().to_string().as_bytes());
                for item in items {
                    item.encode(out);
                }
            }
            Resp::NullArray => out.put_slice(b"*-1\r\n"),
        }
    }

    /// The wire form of this value as a fresh buffer.
    pub fn to_bytes(&self) -> Bytes {
        let mut out = BytesMut::new();
        self.encode(&mut out);
        out.freeze()
    }
}

fn put_line(out: &mut BytesMut, kind: u8, body: &[u8]) {
    out.put_u8(kind);
    out.put_slice(body);
    out.put_slice(b"\r\n");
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
            assert_eq!(parse(wire), Ok((expected, wire.len())), "{:?}", wire.escape_ascii().to_string());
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
        // A million-element header with no body must just be incomplete.
        assert_eq!(parse(b"*1048576\r\n"), Err(ParseError::Incomplete));
    }

    #[test]
    fn overlong_line_is_invalid() {
        let mut buf = vec![b'+'];
        buf.resize(MAX_LINE_LEN + 10, b'a');
        assert!(matches!(parse(&buf), Err(ParseError::Invalid(_))));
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
    fn helpers_build_expected_values() {
        assert_eq!(&Resp::ok().to_bytes()[..], b"+OK\r\n");
        assert_eq!(
            &Resp::bulk_array(vec!["a", "bc"]).to_bytes()[..],
            b"*2\r\n$1\r\na\r\n$2\r\nbc\r\n"
        );
    }
}
