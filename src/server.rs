//! The TCP server: accepts connections and runs each client's commands.

use crate::engine::Engine;
use crate::resp::{parse_command, ParseError, Resp};
use crate::store::now_ms;
use bytes::{Buf, BytesMut};
use std::io;
use std::sync::Arc;
use std::time::Duration;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream};

/// Replies are flushed once this many bytes are waiting, so a long pipeline
/// cannot grow the reply buffer without bound.
const FLUSH_AT: usize = 64 * 1024;

/// Expired keys reclaimed from each shard per sweep.
const SWEEP_LIMIT: usize = 1_000;
const SWEEP_EVERY: Duration = Duration::from_millis(100);

/// Accept connections on `listener` forever, running commands on `engine`.
pub async fn serve(listener: TcpListener, engine: Arc<Engine>) -> io::Result<()> {
    loop {
        let (socket, peer) = match listener.accept().await {
            Ok(accepted) => accepted,
            Err(error) => {
                // Usually a per-connection failure or a file-descriptor limit;
                // back off briefly instead of spinning or giving up.
                tracing::warn!(%error, "accept failed");
                tokio::time::sleep(Duration::from_millis(50)).await;
                continue;
            }
        };
        let engine = Arc::clone(&engine);
        tokio::spawn(async move {
            if let Err(error) = handle(socket, &engine).await {
                tracing::debug!(%peer, %error, "connection ended with an error");
            }
        });
    }
}

/// Reclaim expired keys in the background, forever.
pub async fn sweep_expired(engine: Arc<Engine>) {
    let mut tick = tokio::time::interval(SWEEP_EVERY);
    loop {
        tick.tick().await;
        engine.store().sweep(now_ms(), SWEEP_LIMIT);
    }
}

async fn handle(mut socket: TcpStream, engine: &Engine) -> io::Result<()> {
    socket.set_nodelay(true)?;
    let mut input = BytesMut::with_capacity(16 * 1024);
    let mut output = BytesMut::with_capacity(16 * 1024);
    loop {
        // Run every complete command already received, then send the replies
        // together: a pipelined batch costs one write.
        loop {
            match parse_command(&input) {
                Ok((args, used)) => {
                    input.advance(used);
                    let Some(name) = args.first() else { continue };
                    if name.eq_ignore_ascii_case(b"QUIT") {
                        Resp::ok().encode(&mut output);
                        socket.write_all(&output).await?;
                        return Ok(());
                    }
                    engine.execute(&args).encode(&mut output);
                    if output.len() >= FLUSH_AT {
                        socket.write_all(&output).await?;
                        output.clear();
                    }
                }
                Err(ParseError::Incomplete) => break,
                Err(ParseError::Invalid(reason)) => {
                    Resp::error(format!("ERR Protocol error: {reason}")).encode(&mut output);
                    socket.write_all(&output).await?;
                    return Ok(());
                }
            }
        }
        if !output.is_empty() {
            socket.write_all(&output).await?;
            output.clear();
        }
        if socket.read_buf(&mut input).await? == 0 {
            return Ok(());
        }
    }
}
