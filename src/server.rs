//! The TCP server: accepts connections and runs each client's commands.

use crate::engine::Engine;
use crate::resp::{CommandParser, ParseError, Resp};
use crate::store::now_ms;
use bytes::BytesMut;
use std::future::Future;
use std::io;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::Arc;
use std::time::Duration;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream};
use tokio::sync::watch;
use tokio::task::JoinSet;

/// Replies are flushed once this many bytes are waiting, so a long pipeline
/// cannot grow the reply buffer without bound.
const FLUSH_AT: usize = 64 * 1024;

/// Expired keys reclaimed from each shard per sweep.
const SWEEP_LIMIT: usize = 1_000;
const SWEEP_EVERY: Duration = Duration::from_millis(100);

/// Default limit on connected clients (as in Redis).
pub const DEFAULT_MAX_CLIENTS: usize = 10_000;
/// Default time connections get to finish their work at shutdown.
pub const DEFAULT_SHUTDOWN_GRACE: Duration = Duration::from_secs(2);

/// Sent, as Redis does, to a client that connects while `max_clients` are
/// already connected; the connection is then closed.
const MAX_CLIENTS_REPLY: &[u8] = b"-ERR max number of clients reached\r\n";

/// How a server runs.
#[derive(Debug, Clone)]
pub struct Options {
    /// Most clients connected at once; further clients are refused.
    pub max_clients: usize,
    /// At shutdown, how long connections may take to finish the command they
    /// are running and send their pending replies before they are dropped.
    pub shutdown_grace: Duration,
}

impl Default for Options {
    fn default() -> Options {
        Options {
            max_clients: DEFAULT_MAX_CLIENTS,
            shutdown_grace: DEFAULT_SHUTDOWN_GRACE,
        }
    }
}

/// Accept connections on `listener` forever, running commands on `engine`.
pub async fn serve(listener: TcpListener, engine: Arc<Engine>) -> io::Result<()> {
    serve_until(listener, engine, Options::default(), std::future::pending()).await
}

/// Accept connections on `listener`, running commands on `engine`, until
/// `shutdown` completes. Then stop accepting, let every connection finish the
/// command it is running and send the replies it owes (for at most
/// `options.shutdown_grace`), close them all and return.
pub async fn serve_until(
    listener: TcpListener,
    engine: Arc<Engine>,
    options: Options,
    shutdown: impl Future<Output = ()>,
) -> io::Result<()> {
    let (stop_tx, stop_rx) = watch::channel(false);
    let clients = Arc::new(AtomicUsize::new(0));
    let mut connections = JoinSet::new();
    tokio::pin!(shutdown);
    loop {
        tokio::select! {
            () = &mut shutdown => break,
            accepted = listener.accept() => {
                let (socket, peer) = match accepted {
                    Ok(accepted) => accepted,
                    Err(error) => {
                        // Usually a per-connection failure or a file-descriptor
                        // limit; back off briefly instead of spinning or giving up.
                        tracing::warn!(%error, "accept failed");
                        tokio::time::sleep(Duration::from_millis(50)).await;
                        continue;
                    }
                };
                let Some(slot) = ClientSlot::claim(&clients, options.max_clients) else {
                    tracing::debug!(%peer, "refusing client: max number of clients reached");
                    connections.spawn(refuse(socket));
                    continue;
                };
                let engine = Arc::clone(&engine);
                let stop = stop_rx.clone();
                connections.spawn(async move {
                    let _slot = slot;
                    let mut socket = socket;
                    match handle(&mut socket, &engine, stop).await {
                        Ok(how) => close(socket, how).await,
                        Err(error) => {
                            tracing::debug!(%peer, %error, "connection ended with an error");
                        }
                    }
                });
            }
            // Reap finished connections so the set does not grow.
            Some(_) = connections.join_next(), if !connections.is_empty() => {}
        }
    }

    drop(listener);
    stop_tx.send_replace(true);
    let finish = async { while connections.join_next().await.is_some() {} };
    if tokio::time::timeout(options.shutdown_grace, finish)
        .await
        .is_err()
    {
        tracing::warn!(
            connections = connections.len(),
            "closing connections that did not finish in time"
        );
        connections.shutdown().await;
    }
    Ok(())
}

/// One place in the `max_clients` budget, given back when dropped.
struct ClientSlot(Arc<AtomicUsize>);

impl ClientSlot {
    fn claim(clients: &Arc<AtomicUsize>, max: usize) -> Option<ClientSlot> {
        clients
            .fetch_update(Ordering::AcqRel, Ordering::Acquire, |n| {
                (n < max).then_some(n + 1)
            })
            .ok()
            .map(|_| ClientSlot(Arc::clone(clients)))
    }
}

impl Drop for ClientSlot {
    fn drop(&mut self) {
        self.0.fetch_sub(1, Ordering::AcqRel);
    }
}

/// Tell a client over the `max_clients` limit why it is being closed.
async fn refuse(mut socket: TcpStream) {
    let sent = tokio::time::timeout(LINGER, socket.write_all(MAX_CLIENTS_REPLY)).await;
    if matches!(sent, Ok(Ok(()))) {
        close(socket, Close::Linger).await;
    }
}

/// Longest a closing connection waits for its peer to stop sending.
const LINGER: Duration = Duration::from_secs(1);
/// Most unread input discarded when closing a connection at once.
const DISCARD_AT_CLOSE: usize = 1024 * 1024;

/// How a connection that has sent its last reply is closed.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Close {
    /// The peer was not in the middle of sending: discard any input already
    /// received and close.
    Now,
    /// The peer may still be sending (we stopped it mid-batch, or it quit or
    /// broke the protocol): wait up to [`LINGER`] for it to finish.
    Linger,
}

/// Close a connection without losing the replies still on their way.
///
/// Closing a socket whose input has not all been read makes the kernel send
/// RST instead of FIN, and the peer may then discard replies it has not read
/// yet. So send FIN after the replies, then discard input: what has already
/// arrived, and with [`Close::Linger`] whatever arrives until the peer closes
/// its side or [`LINGER`] has passed.
async fn close(mut socket: TcpStream, how: Close) {
    if socket.shutdown().await.is_err() {
        return;
    }
    let mut sink = [0u8; 16 * 1024];
    match how {
        Close::Now => {
            let mut discarded = 0;
            while discarded < DISCARD_AT_CLOSE {
                match socket.try_read(&mut sink) {
                    Ok(n) if n > 0 => discarded += n,
                    _ => break,
                }
            }
        }
        Close::Linger => {
            let drain = async { while matches!(socket.read(&mut sink).await, Ok(n) if n > 0) {} };
            let _ = tokio::time::timeout(LINGER, drain).await;
        }
    }
}

/// Reclaim expired keys in the background, forever.
///
/// One sweep may run for up to the store's time budget (25 ms), so it runs on
/// the blocking thread pool: run on an async worker it would stall every
/// connection scheduled on that worker for the whole budget.
pub async fn sweep_expired(engine: Arc<Engine>) {
    let mut tick = tokio::time::interval(SWEEP_EVERY);
    tick.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
    loop {
        tick.tick().await;
        let engine = Arc::clone(&engine);
        let sweep = tokio::task::spawn_blocking(move || {
            engine.store().sweep(now_ms(), SWEEP_LIMIT);
        });
        if sweep.await.is_err() {
            tracing::error!("expiry sweep panicked");
        }
    }
}

/// Serve one client until it disconnects, quits, breaks the protocol or the
/// server shuts down. Returns `Ok` when the replies owed have all been
/// written and the connection should be closed.
async fn handle(
    socket: &mut TcpStream,
    engine: &Engine,
    mut stop: watch::Receiver<bool>,
) -> io::Result<Close> {
    socket.set_nodelay(true)?;
    // The parser keeps its place between reads and consumes each argument as
    // soon as it is complete, so `input` only ever holds the unfinished part
    // of one command plus whatever follows it.
    let mut parser = CommandParser::new();
    let mut input = BytesMut::with_capacity(16 * 1024);
    let mut output = BytesMut::with_capacity(16 * 1024);
    loop {
        // Run every complete command already received, then send the replies
        // together: a pipelined batch costs one write.
        loop {
            // At shutdown, finish only the command that was running. The
            // flag is only ever set once, so "changed" means "stopping"; this
            // is a single atomic load.
            if stop.has_changed().unwrap_or(true) {
                socket.write_all(&output).await?;
                return Ok(Close::Linger);
            }
            match parser.next(&mut input) {
                Ok(Some(args)) => {
                    let Some(name) = args.first() else { continue };
                    if name.eq_ignore_ascii_case(b"QUIT") {
                        Resp::ok().encode(&mut output);
                        socket.write_all(&output).await?;
                        return Ok(Close::Linger);
                    }
                    engine.execute(args).encode(&mut output);
                    if output.len() >= FLUSH_AT {
                        socket.write_all(&output).await?;
                        output.clear();
                    }
                }
                Ok(None) => break,
                // `next` reports a partial command as `Ok(None)`, but a
                // future implementation might not.
                Err(ParseError::Incomplete) => break,
                Err(ParseError::Invalid(reason)) => {
                    Resp::error(format!("ERR Protocol error: {reason}")).encode(&mut output);
                    socket.write_all(&output).await?;
                    return Ok(Close::Linger);
                }
            }
        }
        if !output.is_empty() {
            socket.write_all(&output).await?;
            output.clear();
        }
        tokio::select! {
            read = socket.read_buf(&mut input) => {
                if read? == 0 {
                    return Ok(Close::Now);
                }
            }
            // Shutting down while waiting for a client: nothing is running
            // and every reply has been sent.
            _ = stop.wait_for(|&stopping| stopping) => return Ok(Close::Now),
        }
    }
}
