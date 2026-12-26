//! A blocking connection to a server.

use crate::reply::{read_reply, Reply};
use std::io::{self, BufReader, BufWriter, Write};
use std::net::{TcpStream, ToSocketAddrs};
use std::time::Duration;

pub struct Client {
    reader: BufReader<TcpStream>,
    writer: TcpStream,
}

impl Client {
    /// Connect to `host:port`, trying each address it resolves to.
    pub fn connect(host: &str, port: u16, timeout: Duration) -> io::Result<Client> {
        let stream = connect_stream(host, port, timeout)?;
        Client::from_stream(stream)
    }

    /// Wrap an already-connected stream.
    pub fn from_stream(stream: TcpStream) -> io::Result<Client> {
        let writer = stream.try_clone()?;
        Ok(Client {
            reader: BufReader::with_capacity(64 * 1024, stream),
            writer,
        })
    }

    /// Recover the underlying stream. Only call when no unread reply bytes
    /// remain buffered in the reader.
    pub fn into_stream(self) -> TcpStream {
        drop(self.writer);
        self.reader.into_inner()
    }

    /// Send commands without waiting for their replies.
    pub fn send<'a, A>(&mut self, commands: impl IntoIterator<Item = A>) -> io::Result<()>
    where
        A: IntoIterator<Item = &'a [u8]>,
        A::IntoIter: ExactSizeIterator,
    {
        let mut wire = Vec::new();
        for args in commands {
            encode(args, &mut wire);
        }
        self.writer.write_all(&wire)
    }

    /// Read the next reply.
    pub fn read(&mut self) -> io::Result<Reply> {
        read_reply(&mut self.reader)
    }

    /// Separate halves for sending commands and reading replies, so they can
    /// run on different threads.
    pub fn split(self) -> (Sender, Receiver) {
        (
            Sender {
                writer: BufWriter::with_capacity(64 * 1024, self.writer),
            },
            Receiver {
                reader: self.reader,
            },
        )
    }

    /// Send one command and wait for its reply.
    pub fn call<'a, A>(&mut self, args: A) -> io::Result<Reply>
    where
        A: IntoIterator<Item = &'a [u8]>,
        A::IntoIter: ExactSizeIterator,
    {
        self.send([args])?;
        self.read()
    }
}

/// The sending half of a [`Client`]: buffered, so call [`Sender::flush`].
pub struct Sender {
    writer: BufWriter<TcpStream>,
}

impl Sender {
    pub fn send<'a>(
        &mut self,
        args: impl IntoIterator<Item = &'a [u8], IntoIter: ExactSizeIterator>,
    ) -> io::Result<()> {
        let mut wire = Vec::new();
        encode(args, &mut wire);
        self.writer.write_all(&wire)
    }

    pub fn flush(&mut self) -> io::Result<()> {
        self.writer.flush()
    }
}

/// The receiving half of a [`Client`].
pub struct Receiver {
    reader: BufReader<TcpStream>,
}

impl Receiver {
    pub fn read(&mut self) -> io::Result<Reply> {
        read_reply(&mut self.reader)
    }

    /// Close the connection both ways, so a sender blocked on a full socket
    /// fails instead of waiting for replies nobody will read.
    pub fn close(&self) {
        let _ = self.reader.get_ref().shutdown(std::net::Shutdown::Both);
    }
}

/// A socket to `host:port` with Nagle's algorithm off, trying each address
/// the name resolves to.
pub fn connect_stream(host: &str, port: u16, timeout: Duration) -> io::Result<TcpStream> {
    let mut last = None;
    for addr in (host, port).to_socket_addrs()? {
        match TcpStream::connect_timeout(&addr, timeout) {
            Ok(stream) => {
                stream.set_nodelay(true)?;
                return Ok(stream);
            }
            Err(error) => last = Some(error),
        }
    }
    Err(last.unwrap_or_else(|| {
        io::Error::new(io::ErrorKind::NotFound, "the host name resolves to no address")
    }))
}

/// A command as a RESP array of bulk strings: arguments go through byte for
/// byte, whatever they contain.
pub fn encode<'a>(args: impl IntoIterator<Item = &'a [u8], IntoIter: ExactSizeIterator>, out: &mut Vec<u8>) {
    let args = args.into_iter();
    out.extend_from_slice(format!("*{}\r\n", args.len()).as_bytes());
    for arg in args {
        out.extend_from_slice(format!("${}\r\n", arg.len()).as_bytes());
        out.extend_from_slice(arg);
        out.extend_from_slice(b"\r\n");
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn encodes_arguments_verbatim() {
        let mut out = Vec::new();
        let args: [&[u8]; 3] = [b"SET", b"k", b"a b\r\n"];
        encode(args, &mut out);
        assert_eq!(out, b"*3\r\n$3\r\nSET\r\n$1\r\nk\r\n$5\r\na b\r\n\r\n");
    }
}
