//! Reading RESP2 replies from a stream.
//!
//! The server's parser (`cachyon::resp::parse`) caps arrays at a million
//! elements and starts over on every call, both right for a server reading
//! untrusted commands but wrong for a client reading one large reply (`KEYS *`
//! on a big data set). This reader consumes the stream as it goes, so a reply
//! of any size is read in one pass.

use std::io::{self, BufRead, Read};

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Reply {
    Simple(Vec<u8>),
    Error(Vec<u8>),
    Integer(i64),
    Bulk(Vec<u8>),
    Nil,
    Array(Vec<Reply>),
}

impl Reply {
    pub fn is_error(&self) -> bool {
        matches!(self, Reply::Error(_))
    }
}

/// Deepest nesting accepted; the server never nests more than two levels.
const MAX_DEPTH: usize = 128;
/// Longest status, error or length line accepted.
const MAX_LINE: usize = 1024 * 1024;

fn invalid(what: impl Into<String>) -> io::Error {
    io::Error::new(io::ErrorKind::InvalidData, what.into())
}

/// Read one reply.
pub fn read_reply(input: &mut impl BufRead) -> io::Result<Reply> {
    read_at(input, 0)
}

fn read_at(input: &mut impl BufRead, depth: usize) -> io::Result<Reply> {
    if depth > MAX_DEPTH {
        return Err(invalid("reply nested too deeply"));
    }
    let line = read_line(input)?;
    let (&kind, rest) = line
        .split_first()
        .ok_or_else(|| invalid("empty reply line"))?;
    match kind {
        b'+' => Ok(Reply::Simple(rest.to_vec())),
        b'-' => Ok(Reply::Error(rest.to_vec())),
        b':' => Ok(Reply::Integer(number(rest)?)),
        b'$' => {
            let len = number(rest)?;
            if len < 0 {
                return Ok(Reply::Nil);
            }
            let len = len as u64;
            let mut data = Vec::new();
            // `take` grows the buffer as bytes arrive instead of trusting the
            // announced length up front.
            let got = input.by_ref().take(len).read_to_end(&mut data)?;
            if (got as u64) < len {
                return Err(io::ErrorKind::UnexpectedEof.into());
            }
            let mut crlf = [0; 2];
            input.read_exact(&mut crlf)?;
            if crlf != *b"\r\n" {
                return Err(invalid("bulk string not followed by CRLF"));
            }
            Ok(Reply::Bulk(data))
        }
        b'*' => {
            let len = number(rest)?;
            if len < 0 {
                return Ok(Reply::Nil);
            }
            let mut items = Vec::with_capacity((len as usize).min(4096));
            for _ in 0..len {
                items.push(read_at(input, depth + 1)?);
            }
            Ok(Reply::Array(items))
        }
        other => Err(invalid(format!(
            "unexpected reply type byte {:?}",
            char::from(other)
        ))),
    }
}

/// One line without its CRLF.
fn read_line(input: &mut impl BufRead) -> io::Result<Vec<u8>> {
    let mut line = Vec::new();
    let read = input
        .by_ref()
        .take(MAX_LINE as u64 + 2)
        .read_until(b'\n', &mut line)?;
    if read == 0 {
        return Err(io::Error::new(
            io::ErrorKind::UnexpectedEof,
            "server closed the connection",
        ));
    }
    match line.strip_suffix(b"\r\n") {
        Some(body) => {
            let len = body.len();
            line.truncate(len);
            Ok(line)
        }
        None if line.len() > MAX_LINE => Err(invalid("reply line too long")),
        None => Err(io::ErrorKind::UnexpectedEof.into()),
    }
}

fn number(text: &[u8]) -> io::Result<i64> {
    std::str::from_utf8(text)
        .ok()
        .and_then(|t| t.parse().ok())
        .ok_or_else(|| invalid(format!("bad number {:?}", String::from_utf8_lossy(text))))
}

#[cfg(test)]
mod tests {
    use super::*;

    fn read(wire: &[u8]) -> io::Result<Reply> {
        read_reply(&mut &wire[..])
    }

    #[test]
    fn reads_every_type() {
        assert_eq!(read(b"+OK\r\n").unwrap(), Reply::Simple(b"OK".to_vec()));
        assert_eq!(read(b"-ERR no\r\n").unwrap(), Reply::Error(b"ERR no".to_vec()));
        assert_eq!(read(b":-7\r\n").unwrap(), Reply::Integer(-7));
        assert_eq!(read(b"$3\r\na\r\n\r\n").unwrap(), Reply::Bulk(b"a\r\n".to_vec()));
        assert_eq!(read(b"$0\r\n\r\n").unwrap(), Reply::Bulk(Vec::new()));
        assert_eq!(read(b"$-1\r\n").unwrap(), Reply::Nil);
        assert_eq!(read(b"*-1\r\n").unwrap(), Reply::Nil);
        assert_eq!(read(b"*0\r\n").unwrap(), Reply::Array(Vec::new()));
        assert_eq!(
            read(b"*2\r\n*1\r\n:1\r\n$1\r\nx\r\n").unwrap(),
            Reply::Array(vec![
                Reply::Array(vec![Reply::Integer(1)]),
                Reply::Bulk(b"x".to_vec())
            ])
        );
    }

    #[test]
    fn reads_consecutive_replies_from_one_stream() {
        let wire = b"+A\r\n:2\r\n";
        let mut input = &wire[..];
        assert_eq!(read_reply(&mut input).unwrap(), Reply::Simple(b"A".to_vec()));
        assert_eq!(read_reply(&mut input).unwrap(), Reply::Integer(2));
        assert_eq!(
            read_reply(&mut input).unwrap_err().kind(),
            io::ErrorKind::UnexpectedEof
        );
    }

    #[test]
    fn reads_an_array_larger_than_the_server_accepts() {
        let n = 1_100_000;
        let mut wire = format!("*{n}\r\n").into_bytes();
        for _ in 0..n {
            wire.extend_from_slice(b"$1\r\nk\r\n");
        }
        match read(&wire).unwrap() {
            Reply::Array(items) => assert_eq!(items.len(), n),
            other => panic!("{other:?}"),
        }
    }

    #[test]
    fn rejects_truncated_and_malformed_replies() {
        assert!(read(b"$5\r\nab").is_err());
        assert!(read(b"$2\r\nabXY").is_err());
        assert!(read(b":12").is_err());
        assert!(read(b":x\r\n").is_err());
        assert!(read(b"?\r\n").is_err());
        assert!(read(b"*1\r\n").is_err());
    }

    #[test]
    fn a_huge_announced_length_does_not_allocate_it() {
        // Only the bytes that arrive are buffered; this fails fast.
        assert!(read(b"$999999999999\r\nab").is_err());
    }
}
