//! The TCP server: accepts connections and runs each client's commands.
//!
//! # What a connection is, besides its commands
//!
//! The engine knows nothing about connections, so everything that is about
//! one lives here, in its [`Client`]: its name, the protocol it speaks, its
//! transaction, what it is subscribed to. Three things reach across
//! connections, and they belong to the server ([`Shared`]), not the process:
//! the pub/sub [`Hub`], the list of connections `CLIENT LIST` and `CLIENT
//! KILL` read, and each connection's [`Mailbox`], through which the others
//! reach it.
//!
//! # The protocol, and the cost of having two
//!
//! A connection speaks RESP2 until `HELLO 3`. Replies say what they are and
//! are written in the connection's protocol when they leave (see
//! [`crate::resp`]), so no command knows or cares.
//!
//! Almost every connection is a *plain* one: RESP2, subscribed to nothing,
//! replies on. Everything else a connection can be is one bit of
//! [`Client::mode`], so the common path pays one comparison of that byte to
//! zero before a command and one after ([`answer`]), and everything unusual
//! (RESP3 encoding, delivering messages between replies, the commands a
//! subscribed RESP2 connection may not send, `CLIENT REPLY`) happens behind
//! them, in [`answer_special`].
//!
//! # Messages
//!
//! `PUBLISH` puts a message in the mailbox of each subscriber and returns: a
//! publisher never waits for a subscriber, and may publish from inside
//! `EXEC`, where shard locks are held and nothing may be awaited. A
//! connection takes its mail out while it waits for input (the first arm of
//! the `select!` in [`handle`]), and, when it is subscribed to something,
//! around each of its own commands, so that what it published to itself
//! follows the reply, as it does on Redis.

mod access;

use crate::acl::Acl;
use crate::blocking::{may_block, Attempt, Waiter};
use crate::cluster::{ClusterConfig, CLUSTER_DISABLED_ERR};
use crate::commands::command;
use crate::commands::keyspace::{
    attribute_error, database_index, is_library_attribute, is_plain_token, token_error, REDIS_VERSION,
};
use crate::commands::owned;
use crate::diagnostics::{self, Caller, DebugCommand, Monitors, Seen as DiagSeen};
use crate::engine::{c_str, error_from_bytes, parse_i64, wrong_arity, Reply, NOT_INTEGER, SYNTAX};
use crate::engine::Engine;
use crate::pause::{self, Pause};
use crate::persist::Ticket;
use crate::pubsub::{Event, Hub, Kind, Mailbox};
use crate::replication::{
    BacklogRead, ReplicaMeta, ReplicaState, SyncBufferDrain, REPL_CAPA_SNAP1, REPL_STREAM_HEADER,
};
use crate::resp::{CommandParser, LargeOut, ParseError, Resp};
use crate::scripting;
use crate::store::{now_ms, Watch};
use crate::tracking::{self, Tracker};
use crate::transaction::{exec_abort, Turn, EXEC_ABORT};
use bytes::{BufMut, Bytes, BytesMut};
use parking_lot::Mutex;
use std::collections::BTreeMap;
use std::future::Future;
use std::io;
use std::sync::atomic::{AtomicI64, AtomicU64, AtomicUsize, Ordering};
use std::sync::{Arc, Weak};
use std::time::{Duration, Instant};
use tokio::io::{AsyncRead, AsyncReadExt, AsyncWrite, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream};
use tokio::sync::mpsc::UnboundedReceiver;
use tokio::sync::watch;
use tokio::task::JoinSet;
use tokio_rustls::TlsAcceptor;

mod lifecycle;

/// Replies are flushed once this many bytes are waiting, so a long pipeline
/// cannot grow the reply buffer without bound.
const FLUSH_AT: usize = 64 * 1024;
/// Deferred zero-copy bulk payloads are flushed once this many bytes (or
/// [`FLUSH_LARGE_CHUNKS`] chunks) are queued, letting pipelined 16–32 KiB
/// reads coalesce into one `writev` while bounding in-flight memory on
/// multi-megabyte reads.
const FLUSH_LARGE_AT: usize = 256 * 1024;
const FLUSH_LARGE_CHUNKS: usize = 24;
/// Initial read-ahead cap for a bulk body before enough bytes have arrived
/// from the peer to justify larger reservations.
const INITIAL_READ_AHEAD: usize = 64 * 1024;
/// Maximum additional room reserved at once while reading a large bulk body.
const MAX_READ_AHEAD: usize = 2 * 1024 * 1024;

/// Starting size of a connection's read buffer.
const READ_BUFFER: usize = 16 * 1024;
/// A read is only made with at least this much free room in the buffer.
const MIN_READ: usize = 4 * 1024;
/// Starting size of a connection's reply buffer.
const WRITE_BUFFER: usize = 16 * 1024;
/// A read buffer grown past this (by a command larger than the default
/// buffer) is replaced with a default-size one once the command is done.
/// Ordinary traffic never grows it: finished commands are reclaimed in place.
const MAX_IDLE_READ_BUFFER: usize = 64 * 1024;
/// A reply buffer grown past this (by a large reply) is replaced with a
/// default-size one once it has been written. Pipelined small replies grow
/// it to about twice [`FLUSH_AT`], so the limit sits above that.
const MAX_IDLE_WRITE_BUFFER: usize = 4 * FLUSH_AT;

/// Expired keys reclaimed from each shard per sweep.
const SWEEP_LIMIT: usize = 1_000;
const SWEEP_EVERY: Duration = Duration::from_millis(100);

/// Default limit on connected clients (as in Redis).
pub const DEFAULT_MAX_CLIENTS: usize = 10_000;
/// Default time connections get to finish their work at shutdown.
pub const DEFAULT_SHUTDOWN_GRACE: Duration = Duration::from_secs(2);
/// Default time a TLS client gets to complete the handshake before being dropped.
pub const DEFAULT_TLS_HANDSHAKE_TIMEOUT: Duration = Duration::from_secs(10);

/// Sent, as Redis does, to a client that connects while `max_clients` are
/// already connected; the connection is then closed.
const MAX_CLIENTS_REPLY: &[u8] = b"-ERR max number of clients reached\r\n";

/// Plaintext TCP and/or TLS listeners served together by [`serve_until`].
///
/// Both listeners share the same [`Engine`], pub/sub hub, ACL table, client
/// registry, `max_clients` budget, and graceful shutdown signal.
pub struct Listeners {
    /// Plaintext TCP listener, if enabled.
    pub tcp: Option<TcpListener>,
    /// TLS TCP listener and acceptor, if enabled.
    pub tls: Option<(TcpListener, TlsAcceptor)>,
}

impl Listeners {
    /// Serve plaintext TCP connections only.
    pub fn tcp(listener: TcpListener) -> Listeners {
        Listeners { tcp: Some(listener), tls: None }
    }

    /// Serve TLS connections only.
    pub fn tls(listener: TcpListener, acceptor: TlsAcceptor) -> Listeners {
        Listeners { tcp: None, tls: Some((listener, acceptor)) }
    }

    /// Serve both plaintext TCP and TLS connections simultaneously.
    pub fn both(tcp: TcpListener, tls: TcpListener, acceptor: TlsAcceptor) -> Listeners {
        Listeners { tcp: Some(tcp), tls: Some((tls, acceptor)) }
    }
}

impl From<TcpListener> for Listeners {
    fn from(listener: TcpListener) -> Listeners {
        Listeners::tcp(listener)
    }
}

/// How a server runs.
#[derive(Clone)]
pub struct Options {
    /// Most clients connected at once; further clients are refused.
    pub max_clients: usize,
    /// At shutdown, how long connections may take to finish the command they
    /// are running and send their pending replies before they are dropped.
    pub shutdown_grace: Duration,
    /// How long a TLS client has to complete its TLS handshake before the
    /// connection is dropped (protects against slowloris / non-TLS peers).
    pub tls_handshake_timeout: Duration,
    /// The password of the `default` user (`--requirepass`): a connection
    /// must `AUTH` with it before anything else. `None` asks for none.
    pub requirepass: Option<String>,
    /// Where `ACL SAVE` writes the users and `ACL LOAD` reads them
    /// (`--aclfile`); read at startup if it exists.
    pub aclfile: Option<std::path::PathBuf>,
    /// Who may send `DEBUG` (`enable-debug-command`): nobody, unless this
    /// says otherwise, as on the reference.
    pub enable_debug_command: DebugCommand,
    /// Start as a replica of `(host, port)` (`--replicaof`).
    pub replicaof: Option<(String, u16)>,
    /// Password used to authenticate with the primary (`--masterauth`).
    pub masterauth: Option<String>,
    /// Optional TLS connector for outbound replica -> primary TLS connections.
    pub tls_connector: Option<tokio_rustls::TlsConnector>,
    /// Multi-node cluster configuration (`None` = standalone mode).
    pub cluster: Option<ClusterConfig>,
}

impl std::fmt::Debug for Options {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Options")
            .field("max_clients", &self.max_clients)
            .field("shutdown_grace", &self.shutdown_grace)
            .field("tls_handshake_timeout", &self.tls_handshake_timeout)
            .field("requirepass", &self.requirepass.as_ref().map(|_| "<redacted>"))
            .field("aclfile", &self.aclfile)
            .field("enable_debug_command", &self.enable_debug_command)
            .field("replicaof", &self.replicaof)
            .field("masterauth", &self.masterauth.as_ref().map(|_| "<redacted>"))
            .field("tls_connector", &self.tls_connector.is_some())
            .field("cluster", &self.cluster)
            .finish()
    }
}

impl Default for Options {
    fn default() -> Options {
        Options {
            max_clients: DEFAULT_MAX_CLIENTS,
            shutdown_grace: DEFAULT_SHUTDOWN_GRACE,
            tls_handshake_timeout: DEFAULT_TLS_HANDSHAKE_TIMEOUT,
            requirepass: None,
            aclfile: None,
            enable_debug_command: DebugCommand::No,
            replicaof: None,
            masterauth: None,
            tls_connector: None,
            cluster: None,
        }
    }
}

/// Accept connections on `listener` forever, running commands on `engine`.
pub async fn serve(listener: TcpListener, engine: Arc<Engine>) -> io::Result<()> {
    serve_until(listener, engine, Options::default(), std::future::pending()).await
}

async fn accept_opt(
    listener: Option<&TcpListener>,
) -> io::Result<(TcpStream, std::net::SocketAddr)> {
    match listener {
        Some(listener) => listener.accept().await,
        None => std::future::pending().await,
    }
}

/// Accept connections on `listeners` (plaintext TCP, TLS, or both), running
/// commands on `engine`, until `shutdown` completes or a client sends
/// `SHUTDOWN` ([`crate::commands::persistence`]). Then stop accepting, let
/// every connection finish the command it is running and send the replies it
/// owes (for at most `options.shutdown_grace`), close them all and return.
pub async fn serve_until(
    listeners: impl Into<Listeners>,
    engine: Arc<Engine>,
    options: Options,
    shutdown: impl Future<Output = ()>,
) -> io::Result<()> {
    let listeners = listeners.into();
    if listeners.tcp.is_none() && listeners.tls.is_none() {
        return Err(io::Error::new(
            io::ErrorKind::InvalidInput,
            "at least one TCP or TLS listener is required",
        ));
    }
    let tcp_listener = listeners.tcp;
    let tls_pair = listeners.tls;

    let (stop_tx, stop_rx) = watch::channel(false);
    let clients = Arc::new(AtomicUsize::new(0));
    let acl = Acl::new(options.requirepass.as_deref(), options.aclfile.clone())
        .map_err(io::Error::other)?;
    let shared = Arc::new(Shared { acl: Arc::new(acl), ..Shared::default() });
    // What INFO and CONFIG report of the server, and CONFIG SET changes.
    let stats = Arc::clone(engine.stats());
    stats.set_max_clients(options.max_clients);
    let mut listen_addr: Option<std::net::SocketAddr> = None;
    if let Some(Ok(address)) = tcp_listener.as_ref().map(TcpListener::local_addr) {
        stats.listen(address);
        listen_addr = Some(address);
    } else if let Some(Ok(address)) = tls_pair.as_ref().map(|(l, _)| l.local_addr()) {
        stats.listen(address);
        listen_addr = Some(address);
    }
    engine.diagnostics().enable_debug_command(options.enable_debug_command);
    engine.replication().attach_engine(&engine);
    engine.replication().attach_hub(&shared.hub);
    engine.cluster().attach_hub(&shared.hub);
    if let Some(pw) = options.masterauth.clone() {
        engine.replication().set_masterauth(pw);
    }
    if let Some(connector) = options.tls_connector.clone() {
        engine.replication().set_tls_connector(Some(connector));
    }
    let cluster_bus = if let Some(cluster_cfg) = options.cluster.as_ref().filter(|c| c.enabled) {
        let addr = listen_addr.unwrap_or_else(|| "127.0.0.1:6379".parse().unwrap());
        let bind_ip = addr.ip().to_string();
        let bus_listener =
            crate::cluster::bind_bus_listener(&bind_ip, addr.port(), false, cluster_cfg).await?;
        let actual_bus_port = bus_listener.local_addr()?.port();
        engine
            .cluster()
            .enable(cluster_cfg, addr, actual_bus_port, &engine)?;
        Some(crate::cluster::spawn_bus(
            Arc::clone(&engine),
            bus_listener,
            stop_rx.clone(),
        ))
    } else {
        None
    };
    if let Some((host, port)) = options.replicaof.clone() {
        engine.replication().set_replicaof(host, port);
    }
    let handshake_timeout = options.tls_handshake_timeout;
    let mut connections = JoinSet::new();
    tokio::pin!(shutdown);
    loop {
        tokio::select! {
            () = &mut shutdown => break,
            // A client sent SHUTDOWN.
            () = engine.lifecycle().stop_requested() => break,
            accepted = accept_opt(tcp_listener.as_ref()), if tcp_listener.is_some() => {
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
                let Some(slot) = ClientSlot::claim(&clients, stats.max_clients()) else {
                    tracing::debug!(%peer, "refusing client: max number of clients reached");
                    stats.refused();
                    connections.spawn(refuse(socket));
                    continue;
                };
                let engine = Arc::clone(&engine);
                let shared = Arc::clone(&shared);
                let stop = stop_rx.clone();
                connections.spawn(async move {
                    let _slot = slot;
                    match handle(socket, &engine, &shared, stop).await {
                        Ok(Some((socket, how))) => close(socket, how).await,
                        Ok(None) => {}
                        Err(error) => {
                            tracing::debug!(%peer, %error, "connection ended with an error");
                        }
                    }
                });
            }
            accepted = accept_opt(tls_pair.as_ref().map(|(l, _)| l)), if tls_pair.is_some() => {
                let (socket, peer) = match accepted {
                    Ok(accepted) => accepted,
                    Err(error) => {
                        tracing::warn!(%error, "TLS accept failed");
                        tokio::time::sleep(Duration::from_millis(50)).await;
                        continue;
                    }
                };
                let acceptor = tls_pair
                    .as_ref()
                    .expect("tls_pair checked by select guard")
                    .1
                    .clone();
                let Some(slot) = ClientSlot::claim(&clients, stats.max_clients()) else {
                    tracing::debug!(%peer, "refusing TLS client: max number of clients reached");
                    stats.refused();
                    connections.spawn(refuse_tls(socket, acceptor));
                    continue;
                };
                let engine = Arc::clone(&engine);
                let shared = Arc::clone(&shared);
                let stop = stop_rx.clone();
                // Always run the TLS handshake inside the spawned connection
                // task so slowloris or plaintext peers never stall the accept loop.
                connections.spawn(async move {
                    let _slot = slot;
                    if let Err(error) = socket.set_nodelay(true) {
                        tracing::debug!(%peer, %error, "cannot set TCP_NODELAY on TLS socket");
                        return;
                    }
                    let mut stop_wait = stop.clone();
                    let handshake = acceptor.accept(socket);
                    let stream = tokio::select! {
                        biased;
                        _ = stop_wait.wait_for(|&stopping| stopping) => {
                            tracing::debug!(%peer, "server shutting down during TLS handshake");
                            return;
                        }
                        result = tokio::time::timeout(handshake_timeout, handshake) => match result {
                            Ok(Ok(stream)) => stream,
                            Ok(Err(error)) => {
                                tracing::debug!(%peer, %error, "TLS handshake failed");
                                return;
                            }
                            Err(_) => {
                                tracing::debug!(%peer, "TLS handshake timed out");
                                return;
                            }
                        }
                    };
                    match handle(stream, &engine, &shared, stop).await {
                        Ok(Some((stream, how))) => close(stream, how).await,
                        Ok(None) => {}
                        Err(error) => {
                            tracing::debug!(%peer, %error, "TLS connection ended with an error");
                        }
                    }
                });
            }
            // Reap finished connections so the set does not grow.
            Some(_) = connections.join_next(), if !connections.is_empty() => {}
        }
    }

    drop(tcp_listener);
    drop(tls_pair);
    engine.replication().shutdown();
    stop_tx.send_replace(true);
    if let Some(bus) = cluster_bus {
        let _ = tokio::time::timeout(Duration::from_secs(1), bus).await;
    }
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

/// Return segment `idx` of the interleaved `(buf, chunks)` byte stream:
/// even indices are slices of `buf` between chunk offsets; odd indices are
/// the deferred `Bytes` payloads themselves.
#[inline]
fn vectored_segment<'a>(buf: &'a [u8], chunks: &'a [(usize, Bytes)], idx: usize) -> &'a [u8] {
    if idx.is_multiple_of(2) {
        let i = idx / 2;
        let start = if i == 0 { 0 } else { chunks[i - 1].0 };
        let end = if i < chunks.len() { chunks[i].0 } else { buf.len() };
        &buf[start..end]
    } else {
        &chunks[idx / 2].1
    }
}

/// Static transport abstraction for [`handle`], [`Blocking`], [`refuse`], and
/// [`close`]. Monomorphized separately for [`TcpStream`] (zero overhead on
/// plaintext) and [`tokio_rustls::server::TlsStream<TcpStream>`].
trait ConnectionStream: AsyncRead + AsyncWrite + Unpin {
    fn tcp_ref(&self) -> &TcpStream;

    fn write_reply<'a>(
        &'a mut self,
        buf: &'a [u8],
    ) -> impl Future<Output = io::Result<()>> + Send + 'a;

    fn write_vectored_reply<'a>(
        &'a mut self,
        buf: &'a [u8],
        large: &'a LargeOut,
    ) -> impl Future<Output = io::Result<()>> + Send + 'a;

    fn discard_ready(&self, sink: &mut [u8]) {
        let tcp = self.tcp_ref();
        let mut discarded = 0;
        while discarded < DISCARD_AT_CLOSE {
            match tcp.try_read(sink) {
                Ok(n) if n > 0 => discarded += n,
                _ => break,
            }
        }
    }
}

impl ConnectionStream for TcpStream {
    #[inline]
    fn tcp_ref(&self) -> &TcpStream {
        self
    }

    #[inline]
    fn write_reply<'a>(
        &'a mut self,
        buf: &'a [u8],
    ) -> impl Future<Output = io::Result<()>> + Send + 'a {
        self.write_all(buf)
    }

    async fn write_vectored_reply(&mut self, buf: &[u8], large: &LargeOut) -> io::Result<()> {
        if large.is_empty() {
            return self.write_all(buf).await;
        }
        const MAX_IOV: usize = 64;
        let chunks = large.chunks();
        let total_segs = chunks.len() * 2 + 1;
        let mut seg_idx = 0usize;
        let mut seg_off = 0usize;
        while seg_idx < total_segs {
            let outcome = {
                let mut small = [io::IoSlice::new(&[]); 4];
                let mut big;
                let slices: &mut [io::IoSlice<'_>] = if total_segs - seg_idx <= 4 {
                    &mut small
                } else {
                    big = [io::IoSlice::new(&[]); MAX_IOV];
                    &mut big
                };
                let cap = slices.len();
                let mut count = 0usize;
                let mut scan_idx = seg_idx;
                let mut scan_off = seg_off;
                while scan_idx < total_segs && count < cap {
                    let s = vectored_segment(buf, chunks, scan_idx);
                    if scan_off < s.len() {
                        slices[count] = io::IoSlice::new(&s[scan_off..]);
                        count += 1;
                    }
                    scan_idx += 1;
                    scan_off = 0;
                }
                if count == 0 {
                    break;
                }
                if count == 1 {
                    self.try_write(&slices[0])
                } else {
                    self.try_write_vectored(&slices[..count])
                }
            };
            match outcome {
                Ok(0) => {
                    return Err(io::Error::new(
                        io::ErrorKind::WriteZero,
                        "write zero byte into vectored writer",
                    ));
                }
                Ok(n) => {
                    let mut rem = n;
                    while rem > 0 && seg_idx < total_segs {
                        let s = vectored_segment(buf, chunks, seg_idx);
                        let avail = s.len() - seg_off;
                        if rem >= avail {
                            rem -= avail;
                            seg_idx += 1;
                            seg_off = 0;
                        } else {
                            seg_off += rem;
                            rem = 0;
                        }
                    }
                }
                Err(ref e) if e.kind() == io::ErrorKind::Interrupted => continue,
                Err(ref e) if e.kind() == io::ErrorKind::WouldBlock => {
                    self.writable().await?;
                }
                Err(e) => return Err(e),
            }
        }
        Ok(())
    }
}

impl ConnectionStream for tokio_rustls::server::TlsStream<TcpStream> {
    #[inline]
    fn tcp_ref(&self) -> &TcpStream {
        self.get_ref().0
    }

    #[inline]
    async fn write_reply(&mut self, buf: &[u8]) -> io::Result<()> {
        self.write_all(buf).await?;
        self.flush().await
    }

    async fn write_vectored_reply(&mut self, buf: &[u8], large: &LargeOut) -> io::Result<()> {
        if large.is_empty() {
            self.write_all(buf).await?;
            return self.flush().await;
        }
        let chunks = large.chunks();
        let total_segs = chunks.len() * 2 + 1;
        for idx in 0..total_segs {
            let s = vectored_segment(buf, chunks, idx);
            if !s.is_empty() {
                self.write_all(s).await?;
            }
        }
        self.flush().await
    }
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
async fn refuse<S: ConnectionStream + Send>(mut socket: S) {
    let sent = tokio::time::timeout(LINGER, socket.write_reply(MAX_CLIENTS_REPLY)).await;
    if matches!(sent, Ok(Ok(()))) {
        close(socket, Close::Linger).await;
    }
}

/// Complete a brief TLS handshake (bounded by [`LINGER`]) so a TLS client over
/// the `max_clients` limit receives `-ERR max number of clients reached`.
async fn refuse_tls(socket: TcpStream, acceptor: TlsAcceptor) {
    let _ = socket.set_nodelay(true);
    let Ok(Ok(stream)) = tokio::time::timeout(LINGER, acceptor.accept(socket)).await else {
        return;
    };
    refuse(stream).await;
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
async fn close<S: ConnectionStream + Send>(mut socket: S, how: Close) {
    if socket.shutdown().await.is_err() {
        return;
    }
    let mut sink = [0u8; 16 * 1024];
    match how {
        Close::Now => {
            socket.discard_ready(&mut sink);
        }
        Close::Linger => {
            let drain = async { while matches!(socket.read(&mut sink).await, Ok(n) if n > 0) {} };
            let _ = tokio::time::timeout(LINGER, drain).await;
        }
    }
}

/// Make sure `input` has room for a read of at least [`MIN_READ`] bytes.
///
/// Finished commands are split off the front of `input` and share its
/// buffer, so its free room shrinks with every command. Once they are all
/// dropped (no command stores an argument without copying it) `input` owns
/// the buffer again, and reserving moves the unfinished command to the front
/// of the same buffer instead of allocating a new one.
///
/// Only a command larger than the buffer makes it grow, and only here (a
/// read never has to). `grown` is set once the room past `input`'s start
/// exceeds [`MAX_IDLE_READ_BUFFER`]; right after growing that room is at
/// least half the new buffer, so a buffer over twice the limit is always
/// noticed.
fn make_room(input: &mut BytesMut, grown: &mut bool, needed: usize) {
    let want = if needed > MIN_READ {
        // Bound read-ahead proportionally to bytes already received (floor
        // 64 KiB, ceiling 2 MiB) so large bulk SETs read in big syscalls while
        // a forged `$536870912` header cannot trigger a huge allocation.
        let limit = input.len().clamp(INITIAL_READ_AHEAD, MAX_READ_AHEAD);
        needed.min(limit)
    } else {
        MIN_READ
    };
    if input.capacity() - input.len() < want {
        input.reserve(want);
    }
    if input.capacity() > MAX_IDLE_READ_BUFFER {
        *grown = true;
    }
}

/// Once a large command is done, give its grown buffer back: move what is
/// left (at most part of a small command) into a default-size buffer.
/// Called between batches, so a command still arriving keeps its buffer.
fn shrink_input(input: &mut BytesMut, grown: &mut bool) {
    if *grown && input.len() <= READ_BUFFER / 2 {
        let mut fresh = BytesMut::with_capacity(READ_BUFFER);
        fresh.extend_from_slice(input);
        *input = fresh;
        *grown = false;
    }
}

/// Empty `output` once its contents are written, giving back the room a
/// large reply made it grow to.
fn clear_output(output: &mut BytesMut) {
    if output.capacity() > MAX_IDLE_WRITE_BUFFER {
        *output = BytesMut::with_capacity(WRITE_BUFFER);
    } else {
        output.clear();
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
        // `DEBUG SET-ACTIVE-EXPIRE 0`: keys expire only when they are read.
        // Replicas never actively expire keys; the primary replicates `DEL`s.
        if !engine.diagnostics().active_expire() || engine.replication().is_replica() {
            continue;
        }
        let engine = Arc::clone(&engine);
        let sweep = tokio::task::spawn_blocking(move || {
            engine.sweep(now_ms(), SWEEP_LIMIT);
        });
        if sweep.await.is_err() {
            tracing::error!("expiry sweep panicked");
        }
    }
}

/// Serve one client until it disconnects, quits, breaks the protocol,
/// transitions to a replica stream (`PSYNC`/`SYNC`), or the server shuts down.
/// Returns `Ok(Some((socket, how)))` when the connection should be closed after
/// `Session` and `Connected` drop, or `Ok(None)` when `serve_replica` already
/// consumed and closed the socket.
async fn handle<S: ConnectionStream + Send + 'static>(
    mut socket: S,
    engine: &Arc<Engine>,
    shared: &Arc<Shared>,
    stop: watch::Receiver<bool>,
) -> io::Result<Option<(S, Close)>> {
    socket.tcp_ref().set_nodelay(true)?;
    // The parser keeps its place between reads; each finished command leaves
    // `input` as a shared slice of its buffer, so `input` holds the
    // unfinished command (from its first byte) plus whatever follows it.
    let mut parser = CommandParser::new();
    let mut input = BytesMut::with_capacity(READ_BUFFER);
    let mut input_grown = false;
    let mut output = BytesMut::with_capacity(WRITE_BUFFER);
    let mut large = LargeOut::new();
    // The latest log record behind a reply in `output`: replies may only be
    // sent once it is durable (always `None` without persistence).
    let mut unsynced = None;
    // What the connection commands (HELLO, AUTH, RESET, CLIENT, SUBSCRIBE)
    // answer from, and the connection's transaction. Dropped however this
    // function ends (an error, or the task being aborted at shutdown), which
    // is when the keys the connection still watches are let go, and its
    // subscriptions with them.
    let mut session = Session {
        engine,
        client: Client::connect(shared, Some(socket.tcp_ref())),
    };
    // What INFO counts of this connection (see `commands::stats`).
    let mut counted = engine.stats().connect();
    // Waits for shutdown while the connection waits for input. Created once
    // and reused: waiting registers the connection with the shutdown signal,
    // whose waiter list is shared by every connection behind one lock, so
    // creating it for every read would take that lock twice per request.
    let mut stop_wait = stop.clone();
    let stopping = stop_wait.wait_for(|&stopping| stopping);
    tokio::pin!(stopping);
    let close_how = loop {
        // Run every complete command already received, then send the replies
        // together: a pipelined batch costs one write.
        loop {
            // At shutdown, finish only the command that was running. The
            // flag is only ever set once, so "changed" means "stopping"; this
            // is a single atomic load.
            if stop.has_changed().unwrap_or(true) {
                // Only linger if this connection had unread input or queued
                // replies (stopped mid-batch); an idle connection that never
                // sent anything closes at once instead of waiting `LINGER`.
                let had_data = !input.is_empty() || !output.is_empty() || !large.is_empty();
                engine.durable(unsynced.take()).await;
                if !output.is_empty() || !large.is_empty() {
                    socket.write_vectored_reply(&output, &large).await?;
                }
                let how = if had_data { Close::Linger } else { Close::Now };
                return Ok(Some((socket, how)));
            }
            match parser.next(&mut input) {
                Ok(Some(args)) => {
                    let Some(name) = args.first() else { continue };
                    // One load, unless the server is paused: then the
                    // command may have to wait for the end of that, once
                    // the replies before it are sent.
                    if shared.pause.active() && session.client.paused(args) {
                        engine.durable(unsynced.take()).await;
                        socket.write_vectored_reply(&output, &large).await?;
                        session.client.wrote(&mut output, &mut large);
                        session.client.publish();
                        if while_paused(&mut session.client, args, &mut output, &mut stopping).await {
                            socket.write_reply(&output).await?;
                            return Ok(Some((socket, Close::Now)));
                        }
                    }
                    if name.eq_ignore_ascii_case(b"QUIT") {
                        session.client.ran(engine, args, Instant::now());
                        if session.client.mode & SILENT == 0 {
                            Resp::ok().encode(&mut output);
                        }
                        // Before the answer, so that whoever is told the
                        // connection quit no longer finds it subscribed.
                        session.client.leave_all();
                        engine.durable(unsynced.take()).await;
                        socket.write_vectored_reply(&output, &large).await?;
                        return Ok(Some((socket, Close::Linger)));
                    }
                    // `PSYNC <replid> <offset>` or legacy `SYNC` outside MULTI:
                    // hand this connection over to the replica streaming loop.
                    if session.client.multi.is_none()
                        && ((name.len() == 5 && name.eq_ignore_ascii_case(b"PSYNC"))
                            || (name.len() == 4 && name.eq_ignore_ascii_case(b"SYNC")))
                    {
                        let is_psync = name.len() == 5;
                        let mut refused = if !session.client.access.free() {
                            access::gate(engine, &mut session.client, args)
                        } else {
                            None
                        };
                        let mut psync_req: Option<(Bytes, i64)> = None;
                        if refused.is_none() {
                            if is_psync {
                                if args.len() < 3 {
                                    refused = Some(wrong_arity("psync"));
                                } else if let Some(off) = parse_i64(&args[2]) {
                                    psync_req = Some((owned(&args[1]), off));
                                } else {
                                    refused = Some(Resp::error(NOT_INTEGER));
                                }
                            } else if args.len() != 1 {
                                refused = Some(wrong_arity("sync"));
                            }
                        }
                        if refused.is_none()
                            && !session.client.replica_meta.has_capability(REPL_CAPA_SNAP1)
                        {
                            refused = Some(Resp::error(
                                "ERR Incompatible replica: Cachyon replication requires 'REPLCONF capa cachyon-snap1' (Redis RDB snapshots are not supported)",
                            ));
                        }
                        if let Some(err) = refused {
                            let next = session.client.answered(&err, &mut output, &mut large);
                            if next == Next::Close {
                                engine.durable(unsynced.take()).await;
                                socket.write_vectored_reply(&output, &large).await?;
                                return Ok(Some((socket, Close::Linger)));
                            }
                            continue;
                        }
                        if !output.is_empty() || !large.is_empty() {
                            engine.durable(unsynced.take()).await;
                            socket.write_vectored_reply(&output, &large).await?;
                            session.client.wrote(&mut output, &mut large);
                        }
                        serve_replica(
                            socket,
                            engine,
                            &mut session.client,
                            is_psync,
                            psync_req,
                            input,
                            parser,
                            &mut stopping,
                        )
                        .await?;
                        return Ok(None);
                    }
                    // Async `MIGRATE` outside `MULTI` so TCP I/O to the target
                    // instance never blocks a Tokio worker thread.
                    if session.client.multi.is_none()
                        && session.client.mode & (RESTRICTED | MONITOR) == 0
                        && name.len() == 7
                        && name.eq_ignore_ascii_case(b"MIGRATE")
                    {
                        let started = Instant::now();
                        session.client.traffic.command(args);
                        let (reply, ticket) = if !session.client.access.free() {
                            if let Some(refusal) = access::gate(engine, &mut session.client, args) {
                                (refusal, None)
                            } else if engine.replication().write_guard_active() {
                                if let Some(refusal) = engine.replication().write_refusal(args) {
                                    (refusal, None)
                                } else {
                                    crate::commands::cluster::migrate_async(
                                        engine,
                                        session.client.db,
                                        args.get(1..).unwrap_or(&[]),
                                    )
                                    .await
                                }
                            } else {
                                crate::commands::cluster::migrate_async(
                                    engine,
                                    session.client.db,
                                    args.get(1..).unwrap_or(&[]),
                                )
                                .await
                            }
                        } else if engine.replication().write_guard_active() {
                            if let Some(refusal) = engine.replication().write_refusal(args) {
                                (refusal, None)
                            } else {
                                crate::commands::cluster::migrate_async(
                                    engine,
                                    session.client.db,
                                    args.get(1..).unwrap_or(&[]),
                                )
                                .await
                            }
                        } else {
                            crate::commands::cluster::migrate_async(
                                engine,
                                session.client.db,
                                args.get(1..).unwrap_or(&[]),
                            )
                            .await
                        };
                        if let Resp::Error(refusal) = &reply {
                            session.client.traffic.refused(refusal);
                        }
                        engine.diagnostics().observe(
                            &mut session.client.seen,
                            args,
                            &reply,
                            started,
                            Caller {
                                addr: &session.client.peer.addr,
                                name: session.client.name.as_ref(),
                                db: session.client.db,
                            },
                        );
                        unsynced = unsynced.max(ticket);
                        let next = session.client.answered(&reply, &mut output, &mut large);
                        if next == Next::Close {
                            engine.durable(unsynced.take()).await;
                            socket.write_vectored_reply(&output, &large).await?;
                            return Ok(Some((socket, Close::Linger)));
                        }
                        if output.len() >= FLUSH_AT
                            || large.bytes() >= FLUSH_LARGE_AT
                            || large.len() >= FLUSH_LARGE_CHUNKS
                        {
                            engine.durable(unsynced.take()).await;
                            socket.write_vectored_reply(&output, &large).await?;
                            session.client.wrote(&mut output, &mut large);
                        }
                        continue;
                    }
                    // One load, unless a script is running: then the
                    // command may have to wait for it, or be refused.
                    let refusal = if engine.scripting().running() {
                        while_script_runs(engine, &mut session.client, args).await
                    } else {
                        None
                    };
                    let (queueing, answered, large_before) =
                        (session.client.multi.is_some(), output.len(), large.bytes());
                    counted.begin();
                    let (ticket, next) = match refusal {
                        None => answer(engine, &mut session.client, args, &mut output, &mut large),
                        Some(refusal) => (None, session.client.answered(&refusal, &mut output, &mut large)),
                    };
                    counted.end(
                        args,
                        output.get(answered..).unwrap_or_default(),
                        large.bytes() - large_before,
                        queueing,
                    );
                    unsynced = unsynced.max(ticket);
                    if next != Next::Go {
                        // It killed itself (CLIENT KILL), or was killed
                        // while it ran the command: it gets the replies it
                        // is owed and nothing after them is run. Or the
                        // command waits (BLPOP): the replies before it are
                        // sent, and nothing after it is run until it is
                        // answered.
                        engine.durable(unsynced.take()).await;
                        socket.write_vectored_reply(&output, &large).await?;
                        if next == Next::Close {
                            return Ok(Some((socket, Close::Linger)));
                        }
                        session.client.wrote(&mut output, &mut large);
                        session.client.publish();
                        let blocked = Blocking {
                            socket: &mut socket,
                            engine,
                            client: &mut session.client,
                            input: &mut input,
                            input_grown: &mut input_grown,
                            output: &mut output,
                        };
                        if let Some(how) = blocked.wait(&mut stopping).await? {
                            return Ok(Some((socket, how)));
                        }
                    }
                    if output.len() >= FLUSH_AT
                        || large.bytes() >= FLUSH_LARGE_AT
                        || large.len() >= FLUSH_LARGE_CHUNKS
                    {
                        engine.durable(unsynced.take()).await;
                        socket.write_vectored_reply(&output, &large).await?;
                        session.client.wrote(&mut output, &mut large);
                    }
                }
                Ok(None) => break,
                // `next` reports a partial command as `Ok(None)`, but a
                // future implementation might not.
                Err(ParseError::Incomplete) => break,
                Err(ParseError::Invalid(reason)) => {
                    Resp::error(format!("ERR Protocol error: {reason}")).encode(&mut output);
                    engine.durable(unsynced.take()).await;
                    socket.write_vectored_reply(&output, &large).await?;
                    return Ok(Some((socket, Close::Linger)));
                }
            }
        }
        if !output.is_empty() || !large.is_empty() {
            engine.durable(unsynced.take()).await;
            socket.write_vectored_reply(&output, &large).await?;
            session.client.wrote(&mut output, &mut large);
        }
        // What CLIENT LIST says of this connection to the others: once for
        // all the commands that came together.
        session.client.publish();
        shrink_input(&mut input, &mut input_grown);
        let needed = parser.needed_bytes(input.len());
        make_room(&mut input, &mut input_grown, needed);
        // In this order, so that the arms are polled without drawing a
        // random number first. Mail is rare and soon emptied; it cannot
        // keep input from being read.
        let woken = tokio::select! {
            biased;
            event = session.client.events.recv() => Woken::Mail(event),
            read = socket.read_buf(&mut input) => Woken::Read(read),
            _ = &mut stopping => Woken::Stopping,
        };
        match woken {
            Woken::Read(read) => {
                let read = read?;
                if read == 0 {
                    break Close::Now;
                }
                counted.meter().read(read);
                session.client.traffic.net_in += read as u64;
            }
            // Shutting down while waiting for a client: nothing is running
            // and every reply has been sent.
            Woken::Stopping | Woken::Timeout => break Close::Now,
            // A message for this connection, or the order to close it. Take
            // everything that waits, and send it at once.
            Woken::Mail(event) => {
                let Some(event) = event else { break Close::Now };
                session.client.take_event(event, &mut output);
                session.client.deliver(&mut output);
                if session.client.mode & CLOSING != 0 {
                    break Close::Now;
                }
                // A subscriber that does not read would hold this write
                // forever while its mailbox filled; the mailbox closing is
                // what ends it (see `pubsub::MAILBOX_LIMIT`).
                let mailbox = Arc::clone(&session.client.peer.mailbox);
                tokio::select! {
                    biased;
                    written = socket.write_reply(&output) => written?,
                    () = mailbox.killed() => break Close::Now,
                }
                session.client.wrote(&mut output, &mut large);
            }
        }
    };
    Ok(Some((socket, close_how)))
}

/// Extract the IP portion of a formatted `SocketAddr` (`127.0.0.1:54321` or `[::1]:54321`).
fn peer_ip_from_addr(addr: &str) -> String {
    if let Some(rest) = addr.strip_prefix('[') {
        if let Some(end) = rest.find(']') {
            return rest[..end].to_string();
        }
    }
    addr.rsplit_once(':')
        .map_or_else(|| addr.to_string(), |(ip, _)| ip.to_string())
}

/// Serve a replica connection after `PSYNC` or `SYNC`: send either `+CONTINUE`
/// (partial resync) or `+FULLRESYNC` + lossless snapshot payload, then stream
/// live backlog bytes while concurrently reading `REPLCONF ACK` feedback.
#[allow(clippy::too_many_arguments)]
async fn serve_replica<S: ConnectionStream + Send + 'static>(
    mut socket: S,
    engine: &Arc<Engine>,
    client: &mut Client,
    is_psync: bool,
    psync_req: Option<(Bytes, i64)>,
    mut input: BytesMut,
    mut parser: CommandParser,
    mut stopping: impl Future + Unpin,
) -> io::Result<()> {
    client.is_replica = true;
    client.changed();

    let peer_ip = peer_ip_from_addr(&client.peer.addr);
    let handle = engine.replication().register_replica(
        peer_ip,
        &client.replica_meta,
        Arc::clone(&client.peer.mailbox),
    );
    let replica_id = handle.id();

    let partial = psync_req
        .as_ref()
        .and_then(|(id, off)| engine.replication().try_partial_resync(id, *off));

    enum InitialStream {
        Backlog(u64),
        SyncBuffer,
    }

    let initial = if let Some((replid, start_cursor)) = partial {
        let header = format!("+CONTINUE {replid}\r\n");
        socket.write_reply(header.as_bytes()).await?;
        handle.set_state(ReplicaState::Online);
        InitialStream::Backlog(start_cursor)
    } else {
        if !engine.replication().try_acquire_full_sync_slot() {
            tracing::warn!(replica_id, "full resync rate limit exceeded, rejecting replica");
            let mut err_buf = BytesMut::new();
            Resp::error("ERR Full resync rate limit exceeded, try again later")
                .encode(&mut err_buf);
            let _ = socket.write_reply(&err_buf).await;
            return Ok(());
        }
        handle.set_state(ReplicaState::SendBulk);
        let mut snap = engine
            .replication()
            .start_streaming_snapshot(Arc::clone(engine), replica_id);
        let (replid, snapshot_offset, header_chunk) = snap.wait_init().await?;
        let mut preamble = Vec::with_capacity(128);
        if is_psync {
            preamble.extend_from_slice(
                format!("+FULLRESYNC {replid} {snapshot_offset}\r\n").as_bytes(),
            );
        }
        preamble.extend_from_slice(REPL_STREAM_HEADER);
        preamble.extend_from_slice(b"\r\n");
        if !header_chunk.is_empty() {
            preamble.extend_from_slice(format!("${}\r\n", header_chunk.len()).as_bytes());
            preamble.extend_from_slice(&header_chunk);
        }
        let write_timeout = Duration::from_secs(engine.replication().repl_timeout());
        tokio::time::timeout(write_timeout, socket.write_reply(&preamble))
            .await
            .map_err(|_| io::Error::new(io::ErrorKind::TimedOut, "replica snapshot write timeout"))??;
        engine.replication().touch_replica_io(replica_id);

        let frame_max = engine.replication().snapshot_frame_bytes();
        while let Some(chunk) = snap.next_chunk().await? {
            if engine.replication().is_sync_buffer_overflowed(replica_id) {
                tracing::warn!(
                    replica_id,
                    "replica sync catchup buffer overflowed during snapshot transfer, aborting without terminator"
                );
                return Ok(());
            }
            let bytes = chunk.as_bytes();
            if bytes.is_empty() {
                continue;
            }
            for frame in bytes.chunks(frame_max) {
                if engine.replication().is_sync_buffer_overflowed(replica_id) {
                    tracing::warn!(
                        replica_id,
                        "replica sync catchup buffer overflowed during snapshot transfer, aborting without terminator"
                    );
                    return Ok(());
                }
                let len_hdr = format!("${}\r\n", frame.len());
                let write_timeout = Duration::from_secs(engine.replication().repl_timeout());
                tokio::time::timeout(write_timeout, socket.write_reply(len_hdr.as_bytes()))
                    .await
                    .map_err(|_| {
                        io::Error::new(io::ErrorKind::TimedOut, "replica snapshot write timeout")
                    })??;
                tokio::time::timeout(write_timeout, socket.write_reply(frame))
                    .await
                    .map_err(|_| {
                        io::Error::new(io::ErrorKind::TimedOut, "replica snapshot write timeout")
                    })??;
                engine.replication().touch_replica_io(replica_id);
            }
        }
        if engine.replication().is_sync_buffer_overflowed(replica_id) {
            tracing::warn!(
                replica_id,
                "replica sync catchup buffer overflowed before snapshot terminator, aborting"
            );
            return Ok(());
        }
        let write_timeout = Duration::from_secs(engine.replication().repl_timeout());
        tokio::time::timeout(write_timeout, socket.write_reply(b"$0\r\n"))
            .await
            .map_err(|_| io::Error::new(io::ErrorKind::TimedOut, "replica snapshot write timeout"))??;
        engine.replication().touch_replica_io(replica_id);
        // Stay in `ReplicaState::SendBulk` until the replica finishes loading
        // the snapshot and sends its first `REPLCONF ACK` (`record_ack` promotes
        // it to `Online`).
        InitialStream::SyncBuffer
    };

    let (mut reader, mut writer) = tokio::io::split(socket);
    let repl_w = Arc::clone(engine.replication());
    let mut offset_rx = repl_w.subscribe_offset();

    let write_loop = async move {
        let mut cursor = match initial {
            InitialStream::Backlog(c) => c,
            InitialStream::SyncBuffer => loop {
                match repl_w.drain_sync_buffer(replica_id) {
                    SyncBufferDrain::Bytes(bytes) => {
                        let write_timeout = Duration::from_secs(repl_w.repl_timeout());
                        tokio::time::timeout(write_timeout, async {
                            writer.write_all(&bytes).await?;
                            writer.flush().await
                        })
                        .await
                        .map_err(|_| {
                            io::Error::new(
                                io::ErrorKind::TimedOut,
                                "replica sync buffer write timeout",
                            )
                        })??;
                    }
                    SyncBufferDrain::Done(end_offset) => break end_offset,
                    SyncBufferDrain::Overflowed => {
                        tracing::warn!(
                            replica_id,
                            "replica sync catchup buffer overflowed, closing"
                        );
                        return Ok::<(), io::Error>(());
                    }
                }
            },
        };

        let mut keepalive_tick = tokio::time::interval(Duration::from_millis(500));
        keepalive_tick.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
        keepalive_tick.tick().await;

        loop {
            match repl_w.read_backlog_chunk(cursor, 512 * 1024) {
                BacklogRead::Data(bytes, next_cursor) => {
                    let write_timeout = Duration::from_secs(repl_w.repl_timeout());
                    tokio::time::timeout(write_timeout, async {
                        writer.write_all(&bytes).await?;
                        writer.flush().await
                    })
                    .await
                    .map_err(|_| {
                        io::Error::new(io::ErrorKind::TimedOut, "replica stream write timeout")
                    })??;
                    cursor = next_cursor;
                }
                BacklogRead::Evicted => {
                    tracing::warn!(replica_id, "replica fell behind replication backlog, closing");
                    return Ok::<(), io::Error>(());
                }
                BacklogRead::UpToDate => {
                    tokio::select! {
                        res = offset_rx.wait_for(|&off| off > cursor) => {
                            if res.is_err() {
                                return Ok(());
                            }
                        }
                        _ = keepalive_tick.tick() => {
                            repl_w.maybe_ping_replicas();
                            if repl_w.is_replica_timed_out(replica_id) {
                                tracing::warn!(
                                    replica_id,
                                    "replica timed out without ACK (repl-timeout), closing"
                                );
                                return Ok(());
                            }
                        }
                    }
                }
            }
        }
    };

    let repl_r = Arc::clone(engine.replication());
    let read_loop = async move {
        let mut input_grown = false;
        loop {
            loop {
                match parser.next(&mut input) {
                    Ok(Some(args)) => {
                        if args.len() >= 3
                            && args[0].eq_ignore_ascii_case(b"REPLCONF")
                            && args[1].eq_ignore_ascii_case(b"ACK")
                        {
                            if let Some(off) =
                                parse_i64(&args[2]).and_then(|v| u64::try_from(v).ok())
                            {
                                repl_r.record_ack(replica_id, off);
                            }
                        }
                    }
                    Ok(None) | Err(ParseError::Incomplete) => break,
                    Err(ParseError::Invalid(reason)) => {
                        return Err(io::Error::new(io::ErrorKind::InvalidData, reason));
                    }
                }
            }
            shrink_input(&mut input, &mut input_grown);
            let needed = parser.needed_bytes(input.len());
            make_room(&mut input, &mut input_grown, needed);
            let n = reader.read_buf(&mut input).await?;
            if n == 0 {
                return Ok::<(), io::Error>(());
            }
        }
    };

    let mailbox = Arc::clone(&client.peer.mailbox);
    tokio::select! {
        biased;
        _ = &mut stopping => {}
        () = mailbox.killed() => {}
        res = write_loop => {
            if let Err(error) = res {
                tracing::debug!(replica_id, %error, "replica stream write ended");
            }
        }
        res = read_loop => {
            if let Err(error) = res {
                tracing::debug!(replica_id, %error, "replica stream read ended");
            }
        }
    }
    Ok(())
}

/// What ended a connection's wait for input.
enum Woken {
    Read(io::Result<usize>),
    Mail(Option<Event>),
    Stopping,
    /// Only for a connection blocked in a command: its timeout has passed.
    Timeout,
}

/// What a connection does after one of its commands.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Next {
    /// The next command.
    Go,
    /// Send what it is owed and close.
    Close,
    /// Wait for the reply to the command, which blocked: see [`Blocking`].
    Block,
}

/// Most bytes a connection reads ahead while it is blocked in a command.
/// What it sends then is not run until the command is answered, but it is
/// read, so that a client going away is noticed; past this much the
/// connection is left unread (and a client that closes it is noticed when
/// the command is answered).
const BLOCKED_READ_AHEAD: usize = 1024 * 1024;

/// A connection whose command is waiting ([`Client::blocked`]), with what
/// [`handle`] lends it to wait with.
struct Blocking<'a, S> {
    socket: &'a mut S,
    engine: &'a Engine,
    client: &'a mut Client,
    input: &'a mut BytesMut,
    input_grown: &'a mut bool,
    output: &'a mut BytesMut,
}

impl<S: ConnectionStream + Send> Blocking<'_, S> {
    /// Wait until the command is answered: served by a writer or ended by
    /// `CLIENT UNBLOCK` (either hands over the reply as
    /// [`Event::Unblocked`]), or timed out. The reply is then in `output`
    /// and `None` is returned. `Some` means the connection is to be closed
    /// instead: it was killed, its client went away, or the server stops.
    ///
    /// Meanwhile the connection gets its mail as ever (a RESP3 connection
    /// with subscriptions is sent its messages while it is blocked, as on
    /// Redis), and nothing it sends is run.
    async fn wait(self, mut stopping: impl Future + Unpin) -> io::Result<Option<Close>> {
        let Blocking { socket, engine, client, input, input_grown, output } = self;
        let Some(blocked) = &client.blocked else {
            return Ok(None);
        };
        let waiter = Arc::clone(&blocked.waiter);
        let mut deadline = blocked.deadline;
        let repl_wait = blocked.repl_wait;
        let reply = loop {
            make_room(input, input_grown, 0);
            let timeout = async {
                match deadline {
                    Some(at) => tokio::time::sleep_until(at.into()).await,
                    None => std::future::pending().await,
                }
            };
            let woken = tokio::select! {
                biased;
                event = client.events.recv() => Woken::Mail(event),
                () = timeout => Woken::Timeout,
                read = socket.read_buf(input), if input.len() < BLOCKED_READ_AHEAD => {
                    Woken::Read(read)
                }
                _ = &mut stopping => Woken::Stopping,
            };
            match woken {
                Woken::Mail(Some(Event::Unblocked(reply, ticket, repl_offset))) => {
                    if let Some(off) = repl_offset {
                        client.last_write_offset = client.last_write_offset.max(off);
                    }
                    engine.durable(ticket).await;
                    break reply;
                }
                Woken::Mail(Some(event)) => {
                    client.take_event(event, output);
                    if client.mode & CLOSING != 0 {
                        client.end_block(engine);
                        return Ok(Some(Close::Now));
                    }
                    let mailbox = Arc::clone(&client.peer.mailbox);
                    tokio::select! {
                        biased;
                        written = socket.write_reply(output) => written?,
                        () = mailbox.killed() => {
                            client.end_block(engine);
                            return Ok(Some(Close::Now));
                        }
                    }
                    let mut empty_large = LargeOut::new();
                    client.wrote(output, &mut empty_large);
                }
                Woken::Timeout => {
                    // If it has just been served instead, the reply is on
                    // its way and is waited for without a timeout.
                    if engine.unblock(&waiter) {
                        if let Some(info) = repl_wait {
                            if let Some(id) = info.waiter_id {
                                engine.replication().remove_waiter(id);
                            }
                            let acked = engine.replication().count_acks(info.target_offset) as i64;
                            break match info.local {
                                None => Resp::Integer(acked),
                                Some(local) => {
                                    Resp::Array(vec![Resp::Integer(local), Resp::Integer(acked)])
                                }
                            };
                        }
                        break waiter.timeout_reply();
                    }
                    deadline = None;
                }
                Woken::Read(read) => {
                    // An error leaves the waiter to `Session`'s drop.
                    let read = read?;
                    if read == 0 {
                        client.end_block(engine);
                        return Ok(Some(Close::Now));
                    }
                    client.traffic.net_in += read as u64;
                }
                Woken::Mail(None) | Woken::Stopping => {
                    client.end_block(engine);
                    return Ok(Some(Close::Now));
                }
            }
        };
        client.unblocked();
        let mut large = LargeOut::new();
        if client.reply(&reply, output, &mut large) {
            socket.write_vectored_reply(output, &large).await?;
            return Ok(Some(Close::Linger));
        }
        if !large.is_empty() {
            socket.write_vectored_reply(output, &large).await?;
            client.wrote(output, &mut large);
        }
        Ok(None)
    }
}

/// Wait for the end of the pause that holds `args` (`CLIENT PAUSE`: see
/// [`crate::pause`]), or of as much of it as does. Returns whether the
/// connection is to be closed instead of running the command: it was
/// killed, or the server stops.
///
/// Meanwhile the connection gets its mail as ever, and reads nothing: a
/// client that goes away is noticed when the pause is over.
#[cold]
#[inline(never)]
async fn while_paused(
    client: &mut Client,
    args: &[Bytes],
    output: &mut BytesMut,
    mut stopping: impl Future + Unpin,
) -> bool {
    let shared = Arc::clone(&client.shared);
    let mut changes = shared.pause.changes();
    loop {
        let Some((mode, until)) = shared.pause.current() else {
            return false;
        };
        if !client.held(mode, args) {
            return false;
        }
        tokio::select! {
            biased;
            event = client.events.recv() => {
                let Some(event) = event else { return true };
                client.take_event(event, output);
                if client.mode & CLOSING != 0 {
                    return true;
                }
            }
            _ = changes.changed() => {}
            () = tokio::time::sleep_until(until.into()) => {}
            _ = &mut stopping => return true,
        }
    }
}

/// A command that arrives within this long of a script's start is run as
/// usual, which for nearly every script means it waits a moment for the
/// shard it needs. Past it the script is one that takes its time, and the
/// connection waits for it without keeping a thread.
const SCRIPT_GRACE: Duration = Duration::from_millis(1);

/// What a connection does about `args` when a script is running on
/// another: `None` once the command is to be run as usual, or what to
/// answer instead of running it.
///
/// On the reference nothing is so much as read while a script runs, until
/// the script has run for the time limit: from then on the server is busy,
/// and answers every command at once, most of them with `-BUSY`. So a
/// connection here waits until the script has ended, and then runs its
/// command, or until the server is busy, and then answers as the reference
/// does:
///
/// * a command that does not exist or has the wrong number of arguments is
///   told so, as always;
/// * `SCRIPT KILL` and `FUNCTION KILL` are run: they need no lock (see
///   [`crate::scripting`]);
/// * the other commands the reference still runs then (`MULTI`, `HELLO`,
///   `AUTH`, `DISCARD`, `UNWATCH`, `RESET` and `WATCH`) are run if they
///   need nothing the script holds. `WATCH`, and the others when the
///   connection has watched keys to let go of, need the shards of those
///   keys, and wait for the script to end: a difference from the
///   reference, which answers them at once;
/// * everything else is refused with `-BUSY`, which inside `MULTI` spoils
///   the transaction, and for `EXEC` discards it.
///
/// A command that arrived just as the script started ([`SCRIPT_GRACE`]) is
/// not held back here: it waits for its shard as it would for any other
/// command, and if the script then turns out to be a long one it is
/// answered when the script ends, not with `-BUSY`. Its thread tells the
/// runtime that it is stuck (see `crate::store::patiently`), so the rest of
/// the server, `SCRIPT KILL` included, is still served.
#[cold]
#[inline(never)]
async fn while_script_runs(engine: &Engine, client: &mut Client, args: &[Bytes]) -> Option<Resp> {
    let scripting = engine.scripting();
    let name = args.first()?;
    // A kill is for a script that has made the server busy, so it waits to
    // see whether this one does.
    let kills = args.len() == 2
        && args[1].eq_ignore_ascii_case(b"KILL")
        && (name.eq_ignore_ascii_case(b"SCRIPT") || name.eq_ignore_ascii_case(b"FUNCTION"));
    if !kills && scripting.running_for()? < SCRIPT_GRACE {
        return None;
    }
    if !scripting.settled().await {
        return None;
    }
    let busy = Resp::error(scripting.busy()?);
    let transaction = TransactionCommand::of(name);
    let queueing = client.multi.is_some() && transaction.is_none();
    let row = match command::describe(args) {
        Ok(row) => row,
        // Told as it always is; inside MULTI that also spoils the
        // transaction, and a wrong EXEC, DISCARD or RESET has more to do.
        Err(_) if client.multi.is_some() || transaction.is_some() => return None,
        Err(refusal) => return Some(refusal),
    };
    if command::allowed_when_busy(row) {
        if queueing {
            // Queued, not run: UNWATCH, a kill, HELLO.
            return None;
        }
        return match row.name {
            "SCRIPT|KILL" => Some(scripting.kill(false)),
            "FUNCTION|KILL" => Some(scripting.kill(true)),
            // WATCH needs the shards of its keys, and the others those of
            // the keys they let go of.
            "WATCH" if client.multi.is_none() => {
                scripting.idle().await;
                None
            }
            "UNWATCH" | "DISCARD" | "RESET" if !client.watches.is_empty() => {
                scripting.idle().await;
                None
            }
            _ => None,
        };
    }
    if queueing {
        if let Some(multi) = client.multi.as_mut() {
            multi.failed = true;
        }
        return Some(busy);
    }
    if transaction == Some(TransactionCommand::Exec) {
        // As on the reference, an EXEC that is refused is told so as a
        // transaction that was discarded, whether there was one or not,
        // and lets the watched keys go: once the script lets go of them.
        if !client.watches.is_empty() {
            scripting.idle().await;
        }
        client.multi = None;
        engine.unwatch(&mut client.watches);
        client.peer.queued.store(-1, Ordering::Relaxed);
        client.peer.watching.store(0, Ordering::Relaxed);
        return Some(exec_abort(&busy));
    }
    Some(busy)
}

/// Whether `args` is a well-formed `GET key` command outside a `MULTI`
/// transaction, eligible for the zero-allocation direct-write fast path.
#[inline]
fn is_direct_get(client: &Client, args: &[Bytes]) -> bool {
    client.multi.is_none()
        && args.len() == 2
        && args[0].len() == 3
        && args[0].eq_ignore_ascii_case(b"GET")
}

/// Fast path for `GET key` (outside `MULTI`): checks ACLs, writes the wire
/// reply directly into `output` under the shard lock (when replies are
/// enabled), and observes latency / SLOWLOG / MONITOR.
///
/// Returns `Ok(ticket)` once the reply has been handled directly, or
/// `Err(refusal)` if ACL refused the command before it ran.
#[inline]
fn run_direct_get(
    engine: &Engine,
    client: &mut Client,
    args: &[Bytes],
    output: &mut BytesMut,
    large: &mut LargeOut,
) -> Result<Option<Ticket>, Resp> {
    if !client.access.free() {
        if let Some(refusal) = access::gate(engine, client, args) {
            return Err(refusal);
        }
    }
    let started = Instant::now();
    let resp3 = client.mode & RESP3 != 0;
    let write = client.replies == Replies::On;
    let ticket = engine.execute_get_into(client.db, args, resp3, write, output, large);
    engine.diagnostics().ran(
        &mut client.seen,
        args,
        started,
        Caller { addr: &client.peer.addr, name: client.name.as_ref(), db: client.db },
    );
    Ok(ticket)
}

/// Run one command of a connection and append what it is answered with to
/// `output`. The answer may be sent once the ticket, if any, is durable;
/// `true` means the connection is to be closed once it has been.
///
/// A plain connection (see the module documentation) goes straight through:
/// one test of [`Client::mode`] before the command and one after, since the
/// command may be the one that makes the connection something else.
#[inline]
fn answer(
    engine: &Engine,
    client: &mut Client,
    args: &[Bytes],
    output: &mut BytesMut,
    large: &mut LargeOut,
) -> (Option<Ticket>, Next) {
    // (And nobody tracks keys, which is one load to learn: a write would
    // have to say whose it is, see `crate::tracking`.)
    client.traffic.command(args);
    if client.mode == PLAIN && !engine.store().tracking().active() {
        if is_direct_get(client, args)
            && (!engine.cluster().is_enabled()
                || (!client.cluster_asking
                    && engine
                        .cluster()
                        .fast_allows_read(&args[1], client.cluster_readonly)))
        {
            return match run_direct_get(engine, client, args, output, large) {
                Ok(ticket) => (ticket, Next::Go),
                Err(refusal) => {
                    if let Resp::Error(message) = &refusal {
                        client.traffic.refused(message);
                    }
                    if client.mode == PLAIN {
                        refusal.encode(output);
                        (None, Next::Go)
                    } else {
                        (None, client.answered(&refusal, output, large))
                    }
                }
            };
        }
        let (reply, ticket) = run_command(engine, client, args);
        if let Resp::Error(refusal) = &reply {
            client.traffic.refused(refusal);
        }
        if client.mode == PLAIN {
            reply.encode_vectored(output, large);
            return (ticket, Next::Go);
        }
        return (ticket, client.answered(&reply, output, large));
    }
    answer_special(engine, client, args, output, large)
}

/// [`answer`] for a connection that is not a plain one.
#[inline(never)]
fn answer_special(
    engine: &Engine,
    client: &mut Client,
    args: &[Bytes],
    output: &mut BytesMut,
    large: &mut LargeOut,
) -> (Option<Ticket>, Next) {
    if client.mode & (SUBSCRIBED | MONITOR | TRACKING) != 0 {
        // What was published before this command was read goes out before
        // its reply, and so does what a monitor was to be shown.
        client.deliver(output);
        if client.mode & CLOSING != 0 {
            return (None, Next::Close);
        }
    }
    if client.mode & RESTRICTED != 0 {
        // As on the reference, what the user may not do is told first.
        if !client.access.free() {
            if let Some(reply) = access::gate(engine, client, args) {
                return (None, client.answered(&reply, output, large));
            }
        }
        // (As on the reference, a DEBUG that may not be sent is told that
        // before it is told that this is no place for it.)
        if let Some(refusal) = diagnostics::debug_refused(engine, args, client.peer.local) {
            return (None, client.answered(&refusal, output, large));
        }
        if let Some(mut reply) = subscribed_command(args) {
            if args.first().is_some_and(|name| name.eq_ignore_ascii_case(b"EXEC")) {
                // As on the reference, an EXEC that is refused is told so
                // as a transaction that was discarded, though there is
                // none, and lets the watched keys go.
                engine.unwatch(&mut client.watches);
                client.peer.watching.store(0, Ordering::Relaxed);
                reply = exec_abort(&reply);
                client.show(engine, args);
            }
            return (None, client.answered(&reply, output, large));
        }
    }
    if client.mode & MONITOR != 0 {
        if let Some(refusal) = diagnostics::monitor_may_not(args) {
            // Refused before it is queued, which spoils a transaction.
            if let Some(multi) = client.multi.as_mut() {
                multi.failed = true;
            }
            return (None, client.answered(&refusal, output, large));
        }
    }
    // The few commands whose work depends on the protocol are told it here;
    // a plain connection never comes this way.
    let _protocol = (client.mode & RESP3 != 0).then(crate::resp::Resp3Scope::enter);
    let table = engine.store().tracking();
    if !table.active() {
        if is_direct_get(client, args)
            && (!engine.cluster().is_enabled()
                || (!client.cluster_asking
                    && engine
                        .cluster()
                        .fast_allows_read(&args[1], client.cluster_readonly)))
        {
            return match run_direct_get(engine, client, args, output, large) {
                Ok(ticket) => (ticket, client.answered_direct(output)),
                Err(refusal) => {
                    if let Resp::Error(message) = &refusal {
                        client.traffic.refused(message);
                    }
                    (None, client.answered(&refusal, output, large))
                }
            };
        }
        let (reply, ticket) = run_command(engine, client, args);
        if let Resp::Error(refusal) = &reply {
            client.traffic.refused(refusal);
        }
        return (ticket, client.answered(&reply, output, large));
    }
    // Some connection tracks keys: the writes of this command are this
    // connection's, and its reads are remembered if it is one that tracks
    // them (before the command and after it, see `crate::tracking`; what a
    // transaction or a script reads is remembered as it runs).
    let reader = client.remembering().cloned();
    let alone = client.multi.is_none();
    let scope = tracking::Scope::enter(table, client.id, reader.clone());
    let reader = reader.filter(|_| alone);
    if let Some(reader) = &reader {
        tracking::remember(engine.store(), reader, args);
    }
    let (reply, ticket) = if is_direct_get(client, args)
        && (!engine.cluster().is_enabled()
            || (!client.cluster_asking
                && engine
                    .cluster()
                    .fast_allows_read(&args[1], client.cluster_readonly)))
    {
        match run_direct_get(engine, client, args, output, large) {
            Ok(ticket) => (None, ticket),
            Err(refusal) => {
                if let Resp::Error(message) = &refusal {
                    client.traffic.refused(message);
                }
                (Some(refusal), None)
            }
        }
    } else {
        let (reply, ticket) = run_command(engine, client, args);
        if let Resp::Error(refusal) = &reply {
            client.traffic.refused(refusal);
        }
        (Some(reply), ticket)
    };
    if let Some(reader) = &reader {
        tracking::remember(engine.store(), reader, args);
    }
    // CLIENT CACHING is about the next command, which this was unless it
    // was another CLIENT, or the connection is queueing a transaction.
    if client.caching
        && client.multi.is_none()
        && !args.first().is_some_and(|name| name.eq_ignore_ascii_case(b"CLIENT"))
    {
        client.caching = false;
    }
    // Before the reply is written, so that what this command makes the
    // connection hear follows the reply at once.
    drop(scope);
    // But for a FLUSHALL or FLUSHDB of its own, which the reference tells a
    // connection of before it answers it (not one run by EXEC or a script).
    if args.first().is_some_and(|name| {
        name.eq_ignore_ascii_case(b"FLUSHALL") || name.eq_ignore_ascii_case(b"FLUSHDB")
    }) {
        client.deliver(output);
    }
    match reply {
        Some(reply) => (ticket, client.answered(&reply, output, large)),
        None => (ticket, client.answered_direct(output)),
    }
}

/// What a RESP2 connection with subscriptions is told instead of having
/// `args` run, if anything. In RESP2 a message looks like a reply, so Redis
/// lets such a connection send only the commands whose replies look like
/// messages too; PING is one of them by answering differently. (A RESP3
/// connection tells the two apart and may send anything.)
///
/// As on the reference, a command that does not exist or has the wrong
/// number of arguments is told that first.
fn subscribed_command(args: &[Bytes]) -> Option<Resp> {
    let row = match command::describe(args) {
        Ok(row) => row,
        Err(refusal) => return Some(refusal),
    };
    match row.name {
        "PING" => Some(subscribed_pong(args)),
        "SUBSCRIBE" | "PSUBSCRIBE" | "SSUBSCRIBE" | "UNSUBSCRIBE" | "PUNSUBSCRIBE"
        | "SUNSUBSCRIBE" | "QUIT" | "RESET" => None,
        _ => Some(Resp::error(format!(
            "ERR Can't execute '{}': only (P|S)SUBSCRIBE / (P|S)UNSUBSCRIBE / PING / QUIT / \
             RESET are allowed in this context",
            row.spelling
        ))),
    }
}

/// `PING [message]` as a RESP2 connection with subscriptions is answered:
/// an array of `pong` and the message, or an empty string.
fn subscribed_pong(args: &[Bytes]) -> Resp {
    if args.len() > 2 {
        return wrong_arity("ping");
    }
    let message = args.get(1).cloned().unwrap_or_default();
    Resp::Array(vec![Resp::bulk("pong"), Resp::Bulk(message)])
}

/// Run one command of a connection: the transaction commands and a
/// transaction's queueing first, then the connection commands, and the
/// engine for everything else. The reply may be sent once the ticket, if
/// any, is durable. ([`answer`] is what a connection calls: it writes the
/// reply, in the connection's protocol.)
fn run_command(engine: &Engine, client: &mut Client, args: &[Bytes]) -> (Resp, Option<Ticket>) {
    // One load and two comparisons for a connection whose user may do
    // everything; any other is held to what its user may do.
    if !client.access.free() {
        if let Some(refusal) = access::gate(engine, client, args) {
            return (refusal, None);
        }
    }
    let started = Instant::now();
    let queueing = client.multi.is_some();
    let cluster_enabled = engine.cluster().is_enabled();
    let is_asking_cmd = cluster_enabled
        && args
            .first()
            .is_some_and(|n| n.len() == 6 && n.eq_ignore_ascii_case(b"ASKING"));
    // Cluster slot routing runs before replication write-guard so writes on a
    // cluster replica return `MOVED` (matching Redis Cluster).
    if !queueing && cluster_enabled {
        if let Err(redirect) = engine.cluster().check_command(
            engine,
            args,
            client.cluster_readonly,
            client.cluster_asking,
        ) {
            if !is_asking_cmd {
                client.cluster_asking = false;
            }
            return (redirect, None);
        }
    }
    // Single relaxed load on standalone primaries; healthy Warden-armed primaries
    // compare the already-captured `started` timestamp against the L1-resident
    // lease deadline without calling `command::describe` or `clock_gettime`.
    // Commands inside `MULTI` are checked per command in `EXEC`.
    if !queueing {
        if let Some(refusal) = engine.replication().write_refusal_fast(args, started) {
            if cluster_enabled && !is_asking_cmd {
                client.cluster_asking = false;
            }
            return (refusal, None);
        }
    }
    if engine.replication().is_streaming() {
        let _ = crate::replication::take_last_write_offset();
    }
    let done = run_unobserved(engine, client, args);
    // One-shot `ASKING` expires after the next command outside `MULTI`
    // (or once `EXEC` finishes).
    if cluster_enabled && !is_asking_cmd && client.multi.is_none() && client.cluster_asking {
        client.cluster_asking = false;
    }
    // Re-check `is_streaming()` after execution so a write racing with the
    // first replica's `PSYNC` activation still records `last_write_offset`.
    if engine.replication().is_streaming() {
        if let Some(off) = crate::replication::take_last_write_offset() {
            client.last_write_offset = client.last_write_offset.max(off);
        }
    }
    // What a transaction queued, or refused to queue, has not run: EXEC
    // observes each command as it runs it.
    if queueing {
        let its_own = args.first().is_some_and(|name| TransactionCommand::of(name).is_some());
        if !its_own || matches!(&done.0, Resp::Simple(status) if status.as_ref() == b"QUEUED") {
            return done;
        }
    }
    engine.diagnostics().observe(
        &mut client.seen,
        args,
        &done.0,
        started,
        Caller { addr: &client.peer.addr, name: client.name.as_ref(), db: client.db },
    );
    done
}

/// [`run_command`], without telling [`crate::diagnostics`] of it.
#[inline]
fn run_unobserved(engine: &Engine, client: &mut Client, args: &[Bytes]) -> (Resp, Option<Ticket>) {
    if let Some(done) = transaction_command(engine, client, args) {
        return done;
    }
    match connection_command(engine, client, args) {
        Some(reply) => (reply, None),
        // One comparison tells nearly every command from those that may
        // wait: none of GET, SET and their like starts with a B or an X.
        None => match args.first() {
            Some(name) if matches!(name.first(), Some(b'b' | b'B' | b'x' | b'X')) && may_block(name) => {
                blocking_command(engine, client, args)
            }
            // SHUTDOWN, and what may keep the connection waiting or runs
            // in the background: see `lifecycle`.
            Some(name) if lifecycle::owns(name) => lifecycle::run(engine, client, args),
            // Likewise the commands of scripts and functions: an E, an F
            // or an S, and not SET.
            Some(name) if matches!(name.first(), Some(b'e' | b'E' | b'f' | b'F' | b's' | b'S')) && name.len() > 3 => {
                match scripting::Kind::of(name) {
                    Some(kind) => script_command(engine, client, kind, args),
                    None => engine.execute_deferred_in(client.db, args),
                }
            }
            Some(name) if name.len() == 7 && name.eq_ignore_ascii_case(b"HIMPORT") => {
                let _fieldsets =
                    crate::commands::hashes::FieldsetScope::enter(Some(client.ensure_fieldsets()));
                engine.execute_deferred_in(client.db, args)
            }
            _ => engine.execute_deferred_in(client.db, args),
        },
    }
}

/// Run `EVAL` and its like, or `SCRIPT`, for a connection: see
/// [`crate::scripting`].
#[inline(never)]
fn script_command(
    engine: &Engine,
    client: &mut Client,
    kind: scripting::Kind,
    args: &[Bytes],
) -> (Resp, Option<Ticket>) {
    let _user = access::script_scope(client);
    let _cluster_flags =
        crate::cluster::ClientFlagsScope::enter(client.cluster_readonly, client.cluster_asking);
    // A monitor is shown the script before the commands it calls.
    client.show_script(engine, args);
    let shared = &client.shared;
    let mut outside = |args: &[Bytes]| called_by_script(engine, shared, args);
    engine.script_command(kind, client.db, args, client.mode & RESP3 != 0, &mut outside, None)
}

/// What the server answers of the commands a script calls: those about its
/// subscribers, which the engine knows nothing of, and `CLIENT HELP`. (The
/// script has been refused the other connection commands by then, and its
/// `SELECT` is its own.) The command has the right number of arguments.
fn called_by_script(engine: &Engine, shared: &Shared, args: &[Bytes]) -> Option<Resp> {
    let (name, rest) = args.split_first()?;
    let is = |command: &[u8]| name.eq_ignore_ascii_case(command);
    let reply = match name.len() {
        3 if is(b"ACL") => Ok(access::help()),
        6 if is(b"CLIENT") => Ok(Resp::Array(CLIENT_HELP.iter().map(|line| Resp::simple(line)).collect())),
        6 if is(b"PUBSUB") => pubsub(&shared.hub, args),
        7 if is(b"PUBLISH") => publish(engine, &shared.hub, Kind::Channel, rest),
        8 if is(b"SPUBLISH") => {
            if engine.cluster().is_enabled() {
                let (readonly, asking) = crate::cluster::current_client_flags();
                if let Err(redirect) =
                    engine.cluster().check_command(engine, args, readonly, asking)
                {
                    return Some(redirect);
                }
            }
            publish(engine, &shared.hub, Kind::Shard, rest)
        }
        _ => return None,
    };
    Some(reply.unwrap_or_else(|error| error))
}

/// Run a command that may wait (`BLPOP` and the like, `XREAD` and
/// `XREADGROUP`): see [`crate::blocking`]. If it has to, the connection is
/// marked as blocked and nothing is replied yet: [`handle`] then waits for
/// the reply ([`Blocking::wait`]).
///
/// Only a command a connection sends by itself comes here. One queued in a
/// transaction is run by `EXEC` like any other and never waits.
#[inline(never)]
fn blocking_command(engine: &Engine, client: &mut Client, args: &[Bytes]) -> (Resp, Option<Ticket>) {
    let resp3 = client.mode & RESP3 != 0;
    let peer = &client.peer;
    let attempt = engine.block(
        client.db,
        args,
        resp3,
        || {
            // Whoever serves the command calls this, on its own thread and
            // with no lock held: the reply goes to the connection's mailbox.
            let peer: Weak<Peer> = Arc::downgrade(peer);
            Box::new(move |reply, ticket, repl_offset| {
                if let Some(peer) = peer.upgrade() {
                    peer.blocked.lock().take();
                    peer.mailbox.unblocked(reply, ticket, repl_offset);
                }
            })
        },
        // From the moment it can be served, it can be found and unblocked.
        |waiter| *peer.blocked.lock() = Some(Arc::clone(waiter)),
    );
    match attempt {
        Attempt::Done(reply, ticket) => (reply, ticket),
        Attempt::Blocked { waiter, timeout } => {
            // A time too far off to be told is never.
            let deadline = (timeout > 0)
                .then(|| Instant::now().checked_add(Duration::from_millis(timeout)))
                .flatten();
            client.blocked = Some(Blocked { waiter, deadline, repl_wait: None });
            client.mode |= BLOCKED;
            (Resp::Several(Vec::new()), None)
        }
    }
}

/// A connection's [`Client`] with the engine it runs on, so that what the
/// engine keeps for the connection is given back when the connection ends,
/// however it ends: dropping this lets go of the watched keys. State added
/// (So is the command the connection is blocked in, if it is.) State added
/// to `Client` that the engine must hear the end of belongs in this `Drop`;
/// what the server's other connections must hear the end of (subscriptions,
/// the entry in the list of clients) is given back by `Client`'s own.
struct Session<'a> {
    engine: &'a Engine,
    client: Client,
}

impl Drop for Session<'_> {
    fn drop(&mut self) {
        self.engine.unwatch(&mut self.client.watches);
        self.client.end_block(self.engine);
        self.client.stop_tracking(self.engine);
        self.client.peer.tracker.gone();
    }
}

// --------------------------------------------------------- transactions

/// A transaction being queued: the state between `MULTI` and `EXEC`.
#[derive(Default)]
struct Multi {
    /// The queued commands, copied out of the read buffer.
    queue: Vec<Vec<Bytes>>,
    /// A command was refused while queueing, so `EXEC` will refuse to run.
    failed: bool,
    /// Cluster hash slot locked in by queued key commands (in cluster mode).
    slot: Option<u16>,
}

/// The commands that are about the transaction itself, which a transaction
/// runs at once instead of queueing (and RESET, which ends one).
#[derive(Clone, Copy, PartialEq, Eq)]
enum TransactionCommand {
    Multi,
    Exec,
    Discard,
    Watch,
    Unwatch,
    Reset,
}

impl TransactionCommand {
    fn of(name: &[u8]) -> Option<TransactionCommand> {
        // Nearly every command is none of these, and most are told apart
        // by their length alone.
        let is = |command: &[u8]| name.eq_ignore_ascii_case(command);
        match name.len() {
            4 if is(b"EXEC") => Some(TransactionCommand::Exec),
            5 if is(b"MULTI") => Some(TransactionCommand::Multi),
            5 if is(b"WATCH") => Some(TransactionCommand::Watch),
            5 if is(b"RESET") => Some(TransactionCommand::Reset),
            7 if is(b"DISCARD") => Some(TransactionCommand::Discard),
            7 if is(b"UNWATCH") => Some(TransactionCommand::Unwatch),
            _ => None,
        }
    }
}

/// `MULTI`, `EXEC`, `DISCARD`, `WATCH` and `UNWATCH`, and every command sent
/// between `MULTI` and `EXEC`. `None` means the command is not the
/// transaction's business and runs as usual.
///
/// Inside a transaction a command is checked the way Redis checks it before
/// queueing ([`crate::commands::command::check`]): one that does not exist,
/// has the wrong number of arguments or is not allowed in a transaction is
/// refused at once, and marks the transaction so that `EXEC` refuses too.
/// (Outside a transaction the same mistakes are found by the command
/// itself.) What passes is queued, except the commands about the
/// transaction: `EXEC` and `DISCARD` end it; `MULTI` and `WATCH` are refused
/// without spoiling it; `RESET` ends it and then resets the connection; and
/// `QUIT`, which [`handle`] answers before this is reached, closes the
/// connection and the transaction with it.
fn transaction_command(
    engine: &Engine,
    client: &mut Client,
    args: &[Bytes],
) -> Option<(Resp, Option<Ticket>)> {
    let name = args.first()?;
    let kind = TransactionCommand::of(name);
    if client.multi.is_none() && kind.is_none() {
        return None;
    }
    let done = transaction_step(engine, client, args, kind);
    // For CLIENT LIST, which other connections answer.
    let queued = client.multi.as_ref().map_or(-1, |multi| multi.queue.len() as i64);
    client.peer.queued.store(queued, Ordering::Relaxed);
    client.peer.watching.store(client.watches.len(), Ordering::Relaxed);
    done
}

/// [`transaction_command`], for a command that is the transaction's
/// business: the connection is in one, or `kind` is not `None`.
fn transaction_step(
    engine: &Engine,
    client: &mut Client,
    args: &[Bytes],
    kind: Option<TransactionCommand>,
) -> Option<(Resp, Option<Ticket>)> {
    let reply = |reply: Resp| Some((reply, None));
    let arguments = args.len() - 1;
    let Some(multi) = client.multi.as_mut() else {
        return match kind? {
            TransactionCommand::Multi if arguments != 0 => reply(wrong_arity("multi")),
            TransactionCommand::Multi => {
                let slot = if engine.cluster().is_enabled() {
                    client
                        .watches
                        .first()
                        .map(|w| crate::cluster::key_hash_slot(w.key()))
                } else {
                    None
                };
                client.multi = Some(Multi {
                    slot,
                    ..Multi::default()
                });
                reply(Resp::ok())
            }
            TransactionCommand::Exec if arguments != 0 => {
                engine.unwatch(&mut client.watches);
                reply(exec_abort(&wrong_arity("exec")))
            }
            TransactionCommand::Exec => reply(Resp::error("ERR EXEC without MULTI")),
            TransactionCommand::Discard if arguments != 0 => reply(wrong_arity("discard")),
            TransactionCommand::Discard => reply(Resp::error("ERR DISCARD without MULTI")),
            TransactionCommand::Watch if arguments == 0 => reply(wrong_arity("watch")),
            TransactionCommand::Watch => {
                if engine.cluster().is_enabled() {
                    match engine.cluster().check_command(
                        engine,
                        args,
                        client.cluster_readonly,
                        client.cluster_asking,
                    ) {
                        Err(redirect) => return reply(redirect),
                        Ok(Some(slot)) => {
                            if let Some(first) = client.watches.first() {
                                if crate::cluster::key_hash_slot(first.key()) != slot {
                                    return reply(Resp::error(
                                        "CROSSSLOT Keys in request don't hash to the same slot",
                                    ));
                                }
                            }
                        }
                        Ok(None) => {}
                    }
                }
                // In the database the connection has selected now; a later
                // SELECT does not take the watch along.
                engine.watch_in(client.db, &args[1..], &mut client.watches);
                reply(Resp::ok())
            }
            TransactionCommand::Unwatch if arguments != 0 => reply(wrong_arity("unwatch")),
            TransactionCommand::Unwatch => {
                engine.unwatch(&mut client.watches);
                reply(Resp::ok())
            }
            TransactionCommand::Reset => {
                // RESET drops the watches; the reply and the rest of the
                // reset are `connection_command`'s.
                if arguments == 0 {
                    engine.unwatch(&mut client.watches);
                }
                None
            }
        };
    };
    if let Err(refusal) = crate::commands::command::check(args) {
        if kind == Some(TransactionCommand::Exec) {
            // A refused EXEC still ends the transaction.
            client.multi = None;
            engine.unwatch(&mut client.watches);
            return reply(exec_abort(&refusal));
        }
        multi.failed = true;
        return reply(refusal);
    }
    if let Some(refusal) = diagnostics::debug_refused(engine, args, client.peer.local) {
        multi.failed = true;
        return reply(refusal);
    }
    // Reject cross-slot / wrong-node commands at queue time in cluster mode.
    if kind.is_none() && engine.cluster().is_enabled() {
        match engine.cluster().check_command(
            engine,
            args,
            client.cluster_readonly,
            client.cluster_asking,
        ) {
            Ok(Some(slot)) => {
                if let Some(prev) = multi.slot {
                    if prev != slot {
                        multi.failed = true;
                        return reply(Resp::error(
                            "CROSSSLOT Keys in request don't hash to the same slot",
                        ));
                    }
                } else {
                    multi.slot = Some(slot);
                }
            }
            Ok(None) => {}
            Err(refusal) => {
                multi.failed = true;
                return reply(refusal);
            }
        }
    }
    // Reject write commands at queue time on a read-only replica (or primary
    // below `min-replicas-to-write`) so `EXEC` aborts with `EXECABORT`, matching Redis.
    if kind.is_none() && engine.replication().write_guard_active() {
        if let Some(refusal) = engine.replication().write_refusal(args) {
            multi.failed = true;
            return reply(refusal);
        }
    }
    match kind {
        Some(TransactionCommand::Exec) => {
            let multi = client.multi.take()?;
            let mut watches = std::mem::take(&mut client.watches);
            if multi.failed {
                engine.unwatch(&mut watches);
                return reply(Resp::error(EXEC_ABORT));
            }
            if engine.cluster().is_enabled() {
                let mut tx_slot: Option<u16> = None;
                if !watches.is_empty() {
                    let watch_keys: Vec<Bytes> = watches
                        .iter()
                        .map(|w| Bytes::copy_from_slice(w.key()))
                        .collect();
                    let watch_refs: Vec<&Bytes> = watch_keys.iter().collect();
                    match engine.cluster().check_keys(
                        engine,
                        &watch_refs,
                        false,
                        false,
                        client.cluster_readonly,
                        client.cluster_asking,
                    ) {
                        Ok(slot) => tx_slot = Some(slot),
                        Err(redirect) => {
                            engine.unwatch(&mut watches);
                            client.cluster_asking = false;
                            return reply(redirect);
                        }
                    }
                }
                for queued in &multi.queue {
                    match engine.cluster().check_command(
                        engine,
                        queued,
                        client.cluster_readonly,
                        client.cluster_asking,
                    ) {
                        Ok(Some(slot)) => {
                            if let Some(prev) = tx_slot {
                                if prev != slot {
                                    engine.unwatch(&mut watches);
                                    client.cluster_asking = false;
                                    return reply(Resp::error(
                                        "CROSSSLOT Keys in request don't hash to the same slot",
                                    ));
                                }
                            } else {
                                tx_slot = Some(slot);
                            }
                        }
                        Ok(None) => {}
                        Err(redirect) => {
                            engine.unwatch(&mut watches);
                            client.cluster_asking = false;
                            return reply(redirect);
                        }
                    }
                }
            }
            // Each reply is written as the connection was to be written to
            // when its command had run: a queued HELLO changes the protocol
            // for itself and for what follows it, and a queued CLIENT REPLY
            // OFF silences itself and what follows it, as on the reference,
            // whose EXEC writes the length of its array first and then
            // whatever each command writes. `written` holds, for each reply,
            // the protocol ([`RESP3`] or 0) and whether it is kept back
            // ([`SILENT`]); it stays empty unless one of the two changes.
            client.executing = Some(multi.queue.len());
            let before = client.replies;
            let start = client.mode & RESP3;
            let mut written: Vec<u8> = Vec::new();
            let mut ran = 0;
            let db = client.db;
            let shared = Arc::clone(&client.shared);
            let _user = access::script_scope(client);
            let _cluster_flags = crate::cluster::ClientFlagsScope::enter(
                client.cluster_readonly,
                client.cluster_asking,
            );
            let uses_fieldsets = client.fieldsets.is_some()
                || multi.queue.iter().any(|queued| {
                    queued
                        .first()
                        .is_some_and(|name| name.len() == 7 && name.eq_ignore_ascii_case(b"HIMPORT"))
                });
            let _fieldsets = uses_fieldsets.then(|| {
                crate::commands::hashes::FieldsetScope::enter(Some(client.ensure_fieldsets()))
            });
            // When the command now running was started on. It is observed
            // (see `crate::diagnostics`) once it has run: when the next
            // one is asked about, or when the transaction is over.
            let mut step: Option<Instant> = None;
            let queue = &multi.queue;
            // What a connection that is itself a monitor was shown after
            // each command. The reference writes a monitor its lines as
            // the commands run, so these come in the middle of the reply
            // to EXEC, each after the reply to the command it shows.
            let mut shown: Vec<Bytes> = Vec::new();
            let run = |args: &[Bytes]| {
                let exec_now = Instant::now();
                if let Some(started) = step.replace(exec_now) {
                    client.ran(engine, &queue[ran - 1], started);
                    client.take_lines(ran - 1, &mut shown);
                }
                // What the user may no longer do since it was queued is
                // refused in its place.
                if !client.access.free() {
                    if let Some(refusal) = access::recheck(client, args) {
                        ran += 1;
                        if !written.is_empty() {
                            written.push(client.mode & RESP3 | if client.replies == Replies::Off { SILENT } else { 0 });
                        }
                        return Turn::Answered(refusal);
                    }
                }
                if let Some(refusal) = engine.replication().write_refusal_fast(args, exec_now) {
                    ran += 1;
                    if !written.is_empty() {
                        written.push(client.mode & RESP3 | if client.replies == Replies::Off { SILENT } else { 0 });
                    }
                    return Turn::Answered(refusal);
                }
                client.show_script(engine, args);
                // No command is refused here for the connection having
                // subscriptions (it was accepted when it was queued), but
                // PING answers as it does to such a connection.
                let subscribed_ping = client.mode & RESTRICTED != 0
                    && args.first().is_some_and(|name| name.eq_ignore_ascii_case(b"PING"));
                let reply = if subscribed_ping {
                    Some(subscribed_pong(args))
                } else {
                    connection_command(engine, client, args)
                };
                // The reference loses the reply to a failed AUTH (alone or
                // in HELLO) that a transaction runs: its place in the array
                // stays empty, and the array is one reply short.
                let reply = match reply {
                    Some(Resp::Error(error)) if error.starts_with(b"WRONGPASS") => {
                        Some(Resp::Several(Vec::new()))
                    }
                    reply => reply,
                };
                let mut now = client.mode & RESP3;
                if client.replies == Replies::Off {
                    now |= SILENT;
                }
                if now != start || !written.is_empty() {
                    if written.is_empty() {
                        written.resize(ran, start);
                    }
                    written.push(now);
                }
                ran += 1;
                // Counted now that it runs, and after it was answered if it
                // is the one that asks how many (CLIENT INFO).
                client.traffic.commands += 1;
                // What is not the connection's own runs in the database it
                // has selected by now: a SELECT queued earlier was answered
                // above. What it reads is remembered for a connection that
                // tracks keys, under the locks the transaction holds.
                if reply.is_none() {
                    if let Some(reader) = client.remembering() {
                        tracking::remember(engine.store(), reader, args);
                    }
                }
                reply.map_or(Turn::Run(client.db), Turn::Answered)
            };
            let mut outside = |args: &[Bytes]| called_by_script(engine, &shared, args);
            let (mut reply, ticket) =
                engine.exec_for(&multi.queue, &mut watches, db, run, &mut outside, now_ms());
            if let (Some(started), Some(last)) = (step, ran.checked_sub(1)) {
                client.ran(engine, &multi.queue[last], started);
                client.take_lines(last, &mut shown);
            }
            client.executing = None;
            // What a queued REPLICAOF NO ONE on a replica deferred until the
            // transaction released its shard hold.
            if engine.replication().take_pending_promote() {
                engine.replication().promote_to_master();
            }
            // What a queued CLIENT TRACKING could not tell the shards.
            if std::mem::take(&mut client.sync_pending) {
                engine.store().sync_broadcast();
            }
            // What a queued CLIENT UNBLOCK or CLIENT KILL could not do
            // while the transaction held its shards.
            for (peer, waiter, reply) in std::mem::take(&mut client.unblocking) {
                if engine.unblock(&waiter) {
                    if let Some(reply) = reply {
                        peer.mailbox.unblocked(reply, None, None);
                    }
                }
            }
            // (CLIENT REPLY SKIP is not sent a reply of its own, and silences
            // the command after EXEC: the rest of the array is sent.)
            let plain = written.is_empty()
                && shown.is_empty()
                && before == Replies::On
                && client.mode & SILENT == 0;
            if let (false, Resp::Array(replies)) = (plain, &reply) {
                let mut wire = BytesMut::new();
                if before == Replies::On {
                    wire.put_slice(format!("*{}\r\n", replies.len()).as_bytes());
                }
                written.resize(replies.len(), start);
                for (at, (reply, written)) in replies.iter().zip(&written).enumerate() {
                    write_reply_inline(reply, written & RESP3 != 0, written & SILENT == 0, &mut wire);
                    if let Some(lines) = shown.get(at) {
                        wire.put_slice(lines);
                    }
                }
                // Not as a reply: it has been through CLIENT REPLY already.
                reply = Resp::Several(vec![Resp::Wire(wire.freeze())]);
            }
            Some((reply, ticket))
        }
        Some(TransactionCommand::Discard) => {
            client.multi = None;
            engine.unwatch(&mut client.watches);
            reply(Resp::ok())
        }
        Some(TransactionCommand::Multi) => reply(Resp::error("ERR MULTI calls can not be nested")),
        Some(TransactionCommand::Watch) => {
            reply(Resp::error("ERR WATCH inside MULTI is not allowed"))
        }
        Some(TransactionCommand::Reset) => {
            client.multi = None;
            engine.unwatch(&mut client.watches);
            None
        }
        // UNWATCH is queued like any other command, and by the time it
        // runs EXEC has already let the watches go.
        Some(TransactionCommand::Unwatch) | None => {
            // The arguments are slices of the read buffer: see `owned`.
            multi.queue.push(args.iter().map(|arg| owned(arg)).collect());
            // Not run yet: EXEC counts it when it is.
            client.traffic.commands = client.traffic.commands.saturating_sub(1);
            reply(Resp::simple("QUEUED"))
        }
    }
}

// ------------------------------------------------- connection commands

/// What the connections of one server share: who is subscribed to what, and
/// the list of connections. It belongs to the server and not to the process,
/// so that several servers (in tests, say) do not see each other's clients.
#[derive(Default)]
pub(crate) struct Shared {
    hub: Arc<Hub>,
    /// The users, and what each may do.
    acl: Arc<Acl>,
    /// `CLIENT PAUSE`.
    pause: Pause,
    /// Every connection by id, for CLIENT LIST and CLIENT KILL.
    clients: Mutex<BTreeMap<u64, Arc<Peer>>>,
}

/// What other connections can see of a connection, and reach it through.
struct Peer {
    id: u64,
    mailbox: Arc<Mailbox>,
    /// The two ends of the socket, as `CLIENT LIST` prints them.
    addr: String,
    laddr: String,
    fd: i64,
    /// Whether the client is on this machine, for `enable-debug-command`.
    local: bool,
    connected: Instant,
    /// Commands queued by MULTI (-1 outside a transaction) and keys watched.
    /// Stored after each transaction command, read by CLIENT LIST.
    queued: AtomicI64,
    watching: AtomicUsize,
    /// A copy of what the connection's own [`Client`] holds, made whenever
    /// one of these (rarely changed) things changes.
    status: Mutex<Status>,
    /// The command the connection is blocked in, for CLIENT LIST, CLIENT
    /// UNBLOCK and CLIENT KILL. Taken by whoever ends the wait. Never held
    /// while anything else is locked.
    blocked: Mutex<Option<Arc<Waiter>>>,
    /// Replication wait metadata for `CLIENT UNBLOCK <id> TIMEOUT` and cleanup.
    repl_wait: Mutex<Option<ReplWaitInfo>>,
    /// `CLIENT TRACKING`, as the shards that remember keys for the
    /// connection see it: see [`crate::tracking`].
    tracker: Arc<Tracker>,
    /// What the connection has read, written and run, as it last said
    /// ([`Client::publish`]: once for all the commands it reads together).
    traffic: Mutex<Traffic>,
}

/// What a connection has read, written and run so far: counted by the
/// connection in its own [`Client`], and copied to its [`Peer`] for the
/// `CLIENT LIST` of the others.
#[derive(Clone, Copy)]
struct Traffic {
    /// When the connection last read or wrote.
    at: Instant,
    /// Bytes read and written.
    net_in: u64,
    net_out: u64,
    /// Commands run: those that were refused for not existing or for their
    /// number of arguments are not counted.
    commands: u64,
    /// The first two words of the last command, as much of them as a
    /// command's name could be. (Copied, since an argument kept would keep
    /// the whole of the connection's input buffer.)
    words: [u8; 2 * Traffic::WORD],
    lengths: [u8; 2],
}

impl Traffic {
    /// No command and no subcommand has a name this long (see
    /// `traffic_keeps_every_name` in the tests).
    const WORD: usize = 24;

    fn new() -> Traffic {
        Traffic {
            at: Instant::now(),
            net_in: 0,
            net_out: 0,
            commands: 0,
            words: [0; 2 * Traffic::WORD],
            lengths: [0; 2],
        }
    }

    /// The connection runs `args`.
    #[inline]
    fn command(&mut self, args: &[Bytes]) {
        self.commands += 1;
        // A word that is too long is kept as one of `WORD` bytes, which
        // names nothing.
        for (index, word) in args.iter().take(2).enumerate() {
            let length = word.len().min(Traffic::WORD);
            self.words[index * Traffic::WORD..][..length].copy_from_slice(&word[..length]);
            self.lengths[index] = length as u8;
        }
        if args.len() < 2 {
            self.lengths[1] = 0;
        }
    }

    /// The command just counted was answered with the error `refusal`: if
    /// it was refused before it ran, it does not count.
    #[cold]
    fn refused(&mut self, refusal: &[u8]) {
        const BEFORE: [&[u8]; 3] =
            [b"ERR unknown command", b"ERR unknown subcommand", b"ERR wrong number of arguments"];
        if BEFORE.iter().any(|start| refusal.starts_with(start)) {
            self.commands = self.commands.saturating_sub(1);
        }
    }

    /// The last command, as `CLIENT LIST` names it: the reference's
    /// spelling of the command or subcommand the words name, whatever
    /// followed them, and `NULL` if they name none (or nothing was run yet).
    fn cmd(&self) -> &'static str {
        let [name, second] = [0, 1].map(|index: usize| {
            &self.words[index * Traffic::WORD..][..usize::from(self.lengths[index])]
        });
        let second = (!second.is_empty()).then_some(second);
        command::of_words(name, second).map_or("NULL", |command| command.spelling)
    }
}

/// What [`Peer::line`] is told of a connection besides its [`Status`].
struct Seen<'a> {
    /// Commands queued by MULTI, -1 outside a transaction.
    queued: i64,
    watching: usize,
    blocked: bool,
    cmd: &'a str,
    /// Seconds since the connection last read or wrote.
    idle: u64,
    net_in: u64,
    net_out: u64,
    commands: u64,
}

/// The part of a connection's state `CLIENT LIST` reports that changes
/// rarely: kept in the [`Client`], and copied to its [`Peer`] on change.
#[derive(Clone, Default)]
struct Status {
    name: Option<Bytes>,
    lib_name: Option<Bytes>,
    lib_ver: Option<Bytes>,
    resp3: bool,
    no_evict: bool,
    no_touch: bool,
    /// It is monitoring (`MONITOR`).
    monitor: bool,
    /// It is a connected replica streaming from this primary.
    replica: bool,
    /// The database selected.
    db: u32,
    /// Channels, patterns and shard channels subscribed to.
    subscriptions: [usize; 3],
    /// The name of the user the connection is.
    user: Bytes,
}

impl Peer {
    /// One line of `CLIENT LIST`, in the reference's format.
    ///
    /// The fields Cachyon keeps are true: `id`, `addr`, `laddr`, `fd`,
    /// `name`, `age`, `idle`, `flags` (of `P`, `x`, `b`, `t`, `R`, `B`, `e`,
    /// `T` and `N`), `db`, `sub`, `psub`, `ssub`, `multi`, `watch`, `cmd`,
    /// `user`, `redir`, `resp`, `lib-name`, `lib-ver`, `tot-net-in`,
    /// `tot-net-out` and `tot-cmds`. Of another connection, `idle`, `cmd`
    /// and the three totals are as of the last time it had run everything
    /// it had read (or began to wait in a command). The buffer and memory
    /// figures are not kept and are 0, and so is `read-events`.
    ///
    /// Not as on the reference: a connection whose watched key was changed
    /// is not flagged `d` (and still counts its keys in `watch`), and the
    /// connection that asks does not count in `tot-net-out` the replies of
    /// the commands that came together with its `CLIENT LIST`.
    fn line(&self, status: &Status, seen: &Seen, out: &mut Vec<u8>) {
        let Seen { queued, watching, blocked, cmd, idle, net_in, net_out, commands } = *seen;
        let tracking = self.tracker.flags();
        let mut flags = String::new();
        if status.monitor {
            flags.push('O');
        }
        if status.replica {
            flags.push('S');
        }
        if status.subscriptions.iter().any(|&count| count > 0) {
            flags.push('P');
        }
        if queued >= 0 {
            flags.push('x');
        }
        if blocked {
            flags.push('b');
        }
        if tracking & tracking::ON != 0 {
            flags.push('t');
            if tracking & tracking::BROKEN != 0 {
                flags.push('R');
            }
            if tracking & tracking::BCAST != 0 {
                flags.push('B');
            }
        }
        if status.no_evict {
            flags.push('e');
        }
        if status.no_touch {
            flags.push('T');
        }
        if flags.is_empty() {
            flags.push('N');
        }
        let text = |value: &Option<Bytes>| value.clone().unwrap_or_default();
        let [sub, psub, ssub] = status.subscriptions;
        out.extend_from_slice(
            format!(
                "id={} addr={} laddr={} fd={} name=",
                self.id, self.addr, self.laddr, self.fd
            )
            .as_bytes(),
        );
        out.extend_from_slice(&text(&status.name));
        out.extend_from_slice(
            format!(
                " age={} idle={idle} flags={flags} db={} sub={sub} psub={psub} ssub={ssub} \
                 multi={queued} watch={watching} qbuf=0 qbuf-free=0 argv-mem=0 multi-mem=0 \
                 rbs=0 rbp=0 obl=0 oll=0 omem=0 omem-shared=0 omem-unshared=0 tot-mem=0 \
                 events=r cmd={cmd} user=",
                self.connected.elapsed().as_secs(),
                status.db,
            )
            .as_bytes(),
        );
        out.extend_from_slice(&status.user);
        out.extend_from_slice(
            format!(
                " redir={} resp={} lib-name=",
                redirection(&self.tracker),
                if status.resp3 { 3 } else { 2 },
            )
            .as_bytes(),
        );
        out.extend_from_slice(&text(&status.lib_name));
        out.extend_from_slice(b" lib-ver=");
        out.extend_from_slice(&text(&status.lib_ver));
        out.extend_from_slice(
            format!(
                " io-thread=0 tot-net-in={net_in} tot-net-out={net_out} tot-cmds={commands} \
                 read-events=0 avg-pipeline-len-sum=0 avg-pipeline-len-cnt=0\n"
            )
            .as_bytes(),
        );
    }

    /// `normal` or `pubsub`, as `CLIENT LIST TYPE` and `CLIENT KILL TYPE`
    /// tell connections apart. (There are no replicas and no master.)
    fn is_pubsub(status: &Status) -> bool {
        status.subscriptions.iter().any(|&count| count > 0)
    }
}

/// [`Client::mode`] of a plain connection: RESP2, no subscription, replies
/// on. The bits below are everything else a connection can be.
const PLAIN: u8 = 0;
/// The connection speaks RESP3.
const RESP3: u8 = 1;
/// It is subscribed to something: messages may be waiting in its mailbox.
const SUBSCRIBED: u8 = 2;
/// It is subscribed to something and speaks RESP2, where only the commands
/// of [`subscribed_command`] may be sent.
const RESTRICTED: u8 = 4;
/// `CLIENT REPLY` is not `ON`.
const SILENT: u8 = 8;
/// It is to be closed once the replies it is owed are written.
const CLOSING: u8 = 16;
/// Its command waits ([`Client::blocked`]): no reply yet, and no further
/// command until there is one.
const BLOCKED: u8 = 32;
/// It is monitoring (`MONITOR`): lines of the feed may be waiting in its
/// mailbox, and it may not send the commands [`diagnostics::monitor_may_not`]
/// refuses.
const MONITOR: u8 = 64;
/// `CLIENT TRACKING` is on: invalidations may be waiting in its mailbox.
const TRACKING: u8 = 128;

/// `CLIENT REPLY`: whether the connection is sent the replies to its
/// commands. (It is sent messages and the confirmations of subscriptions
/// whatever this says, as on the reference.)
#[derive(Clone, Copy, PartialEq, Eq)]
enum Replies {
    On,
    Off,
    /// The command now running is the one after `SKIP`, whose reply is not
    /// sent.
    Skip,
}

/// What the server remembers about one connection: the state the connection
/// commands read and write. The engine knows nothing about connections, so
/// HELLO, AUTH, RESET, CLIENT and the pub/sub commands are answered here
/// instead.
struct Client {
    /// Reported by CLIENT ID and HELLO; unique among the connections of one
    /// run of the server.
    id: u64,
    /// [`PLAIN`], or the bits that say how the connection is not: see
    /// [`answer`]. Derived from the rest of the state by [`Client::changed`],
    /// except for [`RESP3`] and [`CLOSING`], which are kept here.
    mode: u8,
    /// CLIENT SETNAME, which RESET clears. An empty name is no name.
    name: Option<Bytes>,
    /// CLIENT SETINFO's lib-name and lib-ver, which RESET leaves alone.
    lib_name: Option<Bytes>,
    lib_ver: Option<Bytes>,
    /// CLIENT NO-EVICT and CLIENT NO-TOUCH: remembered and reported. Nothing
    /// is ever evicted, so the first changes nothing by being kept; the
    /// second does not yet keep reads from counting as accesses.
    no_evict: bool,
    no_touch: bool,
    /// The database `SELECT` chose (0 until it does), which every command
    /// of the connection runs in. Pub/sub is not per database.
    db: u32,
    /// CLIENT REPLY.
    replies: Replies,
    /// `CLIENT REPLY SKIP` has run since the last command ended (by itself,
    /// or in the transaction EXEC is running): the reply to the next command
    /// is not sent. `ON` does not take that back, as on the reference.
    skip_next: bool,
    /// The transaction being queued, between MULTI and EXEC.
    multi: Option<Multi>,
    /// The number of commands of the transaction EXEC is running, while it
    /// runs them.
    executing: Option<usize>,
    /// The keys WATCH registered with the engine, which must hear of their
    /// end: EXEC, DISCARD, UNWATCH and RESET tell it, and [`Session`] does
    /// when the connection goes away.
    watches: Vec<Watch>,
    /// The channels, patterns and shard channels subscribed to (indexed by
    /// [`slot`]), each in the order they were subscribed to. The hub holds
    /// the same, the other way around.
    subscriptions: [Vec<Bytes>; 3],
    /// The command the connection is blocked in (`BLPOP` and the like),
    /// from when it finds nothing until it is answered: see [`Blocking`].
    blocked: Option<Blocked>,
    /// The blocked connections a `CLIENT UNBLOCK` or `CLIENT KILL` run by
    /// `EXEC` means to take out of their queues, with the reply each is to
    /// get: done once the transaction has let go of its shards.
    unblocking: Vec<(Arc<Peer>, Arc<Waiter>, Option<Resp>)>,
    /// `CLIENT CACHING` was sent, and the command it is about has not ended.
    caching: bool,
    /// What the connection has read, written and run: see [`Traffic`].
    traffic: Traffic,
    /// A `CLIENT TRACKING` run by `EXEC` changed whether any connection is
    /// in `BCAST` mode, which the shards are told once the transaction has
    /// let go of them.
    sync_pending: bool,
    /// What other connections sent this one: see [`Mailbox`].
    events: UnboundedReceiver<Event>,
    /// This connection as the others see it.
    peer: Arc<Peer>,
    shared: Arc<Shared>,
    /// Who the connection is: see [`access`].
    access: access::Session,
    /// The monitors it is one of, from `MONITOR` until `RESET` or its end.
    monitoring: Option<Arc<Monitors>>,
    /// The command it sent last, for [`crate::diagnostics`].
    seen: DiagSeen,
    /// Prepared `HIMPORT` fieldsets, kept per connection until `RESET` or close.
    fieldsets: Option<crate::commands::hashes::Fieldsets>,
    /// Highest replication offset produced by a write on this connection (`WAIT`/`WAITAOF`).
    last_write_offset: u64,
    /// Metadata reported by a replica via `REPLCONF` prior to `PSYNC`/`SYNC`.
    replica_meta: ReplicaMeta,
    /// Whether this connection has transitioned into a replica stream.
    is_replica: bool,
    /// Cluster `READONLY` mode: allows read commands against a replica's
    /// primary slots on this connection.
    cluster_readonly: bool,
    /// Cluster one-shot `ASKING` flag: allows the next command on an
    /// `IMPORTING` slot.
    cluster_asking: bool,
}

/// Extra state attached to a connection blocked in `WAIT` or `WAITAOF`.
#[derive(Clone, Copy)]
pub(super) struct ReplWaitInfo {
    pub(super) waiter_id: Option<u64>,
    pub(super) target_offset: u64,
    pub(super) local: Option<i64>,
}

/// A connection's place in the queues of the keys it waits for, and when it
/// gives up.
struct Blocked {
    waiter: Arc<Waiter>,
    /// `None` waits for as long as it takes.
    deadline: Option<Instant>,
    /// Set for `WAIT` / `WAITAOF` so timeout computes real replica ACKs.
    repl_wait: Option<ReplWaitInfo>,
}

/// Where the next connection id comes from. Redis hands them out in order from
/// 1 and does not reuse them while the server runs.
static NEXT_ID: AtomicU64 = AtomicU64::new(1);

/// Where a kind of subscription is kept in [`Client::subscriptions`] and
/// counted in [`Status::subscriptions`].
fn slot(kind: Kind) -> usize {
    match kind {
        Kind::Channel => 0,
        Kind::Pattern => 1,
        Kind::Shard => 2,
    }
}

impl Client {
    /// A connection of the server `shared` belongs to, over `socket` (tests
    /// have connections with no socket).
    fn connect(shared: &Arc<Shared>, socket: Option<&TcpStream>) -> Client {
        let id = NEXT_ID.fetch_add(1, Ordering::Relaxed);
        let (mailbox, events) = Mailbox::new(id);
        let address = |address: io::Result<std::net::SocketAddr>| {
            address.map(|address| address.to_string()).unwrap_or_default()
        };
        #[cfg(unix)]
        let fd = socket.map_or(-1, |socket| {
            i64::from(std::os::fd::AsRawFd::as_raw_fd(socket))
        });
        #[cfg(not(unix))]
        let fd = -1;
        let peer = Arc::new(Peer {
            id,
            tracker: Tracker::new(&mailbox),
            traffic: Mutex::new(Traffic::new()),
            mailbox,
            addr: socket.map(|socket| address(socket.peer_addr())).unwrap_or_default(),
            laddr: socket.map(|socket| address(socket.local_addr())).unwrap_or_default(),
            fd,
            local: socket.is_none_or(|socket| socket.peer_addr().is_ok_and(|peer| peer.ip().is_loopback())),
            connected: Instant::now(),
            queued: AtomicI64::new(-1),
            watching: AtomicUsize::new(0),
            status: Mutex::new(Status { user: Bytes::from_static(b"default"), ..Status::default() }),
            blocked: Mutex::new(None),
            repl_wait: Mutex::new(None),
        });
        shared.clients.lock().insert(id, Arc::clone(&peer));
        Client {
            id,
            mode: PLAIN,
            name: None,
            lib_name: None,
            lib_ver: None,
            no_evict: false,
            no_touch: false,
            db: 0,
            replies: Replies::On,
            skip_next: false,
            multi: None,
            executing: None,
            watches: Vec::new(),
            subscriptions: Default::default(),
            blocked: None,
            unblocking: Vec::new(),
            caching: false,
            sync_pending: false,
            traffic: Traffic::new(),
            events,
            peer,
            shared: Arc::clone(shared),
            access: access::Session::new(&shared.acl),
            monitoring: None,
            seen: DiagSeen::default(),
            fieldsets: None,
            last_write_offset: 0,
            replica_meta: ReplicaMeta::default(),
            is_replica: false,
            cluster_readonly: false,
            cluster_asking: false,
        }
    }

    fn ensure_fieldsets(&mut self) -> crate::commands::hashes::Fieldsets {
        self.fieldsets.get_or_insert_with(Default::default).clone()
    }

    /// Who this connection is, for the slow log and the monitors.
    fn caller(&self) -> Caller<'_> {
        Caller { addr: &self.peer.addr, name: self.name.as_ref(), db: self.db }
    }

    /// The connection's command `args` has run, from `started` to now: see
    /// [`crate::diagnostics`]. For a command [`run_command`] does not see
    /// run: one of a transaction, and `QUIT`.
    fn ran(&mut self, engine: &Engine, args: &[Bytes], started: Instant) {
        let caller = Caller { addr: &self.peer.addr, name: self.name.as_ref(), db: self.db };
        engine.diagnostics().ran(&mut self.seen, args, started, caller);
    }

    /// Show the monitors `args`, which no command that ran would show them:
    /// an `EXEC` that was refused.
    #[cold]
    fn show(&self, engine: &Engine, args: &[Bytes]) {
        engine.diagnostics().show(args, self.caller());
    }

    /// Show the monitors `args` now if it is a command that runs a script:
    /// they see it before the commands the script calls.
    #[inline]
    fn show_script(&self, engine: &Engine, args: &[Bytes]) {
        if engine.diagnostics().monitored() {
            engine.diagnostics().show_script(args, self.caller());
        }
    }

    /// If the connection is a monitor, move the lines waiting for it to
    /// `shown[step]`: what command `step` of its transaction showed it.
    fn take_lines(&mut self, step: usize, shown: &mut Vec<Bytes>) {
        if self.mode & MONITOR == 0 {
            return;
        }
        let mut lines = BytesMut::new();
        self.deliver(&mut lines);
        if !lines.is_empty() {
            shown.resize(step, Bytes::new());
            shown.push(lines.freeze());
        }
    }

    /// Stop monitoring, if the connection is.
    fn stop_monitoring(&mut self) {
        if let Some(monitors) = self.monitoring.take() {
            monitors.leave(&self.peer.mailbox);
        }
        self.mode &= !MONITOR;
    }

    /// A connection of a server of its own.
    #[cfg(test)]
    fn new() -> Client {
        Client::connect(&Arc::new(Shared::default()), None)
    }

    /// The id as a reply: RESP integers are signed, and an id that no longer
    /// fits is reported as the largest one instead of wrapping.
    fn id(&self) -> i64 {
        i64::try_from(self.id).unwrap_or(i64::MAX)
    }

    /// Remember `name` (an empty name clears it). The argument is a slice of
    /// the connection's read buffer, so it is copied: see [`owned`].
    fn set_name(&mut self, name: &Bytes) {
        self.name = (!name.is_empty()).then(|| owned(name));
    }

    /// The state other connections may ask about.
    fn status(&self) -> Status {
        Status {
            name: self.name.clone(),
            lib_name: self.lib_name.clone(),
            lib_ver: self.lib_ver.clone(),
            resp3: self.mode & RESP3 != 0,
            no_evict: self.no_evict,
            no_touch: self.no_touch,
            monitor: self.mode & MONITOR != 0,
            replica: self.is_replica,
            db: self.db,
            subscriptions: [0, 1, 2].map(|slot| self.subscriptions[slot].len()),
            user: self.access.user.name.clone(),
        }
    }

    /// To be called after changing anything [`Client::mode`] or [`Status`]
    /// is made from: the protocol, the subscriptions, CLIENT REPLY, the
    /// names, the flags and the database. (These change rarely; no data
    /// command does.)
    fn changed(&mut self) {
        let mut mode = self.mode & (RESP3 | CLOSING | BLOCKED | MONITOR);
        if self.subscriptions.iter().any(|names| !names.is_empty()) {
            mode |= SUBSCRIBED;
            if mode & RESP3 == 0 {
                mode |= RESTRICTED;
            }
        }
        if self.replies != Replies::On || self.skip_next {
            mode |= SILENT;
        }
        if self.peer.tracker.flags() & tracking::ON != 0 {
            mode |= TRACKING;
        }
        self.mode = mode;
        *self.peer.status.lock() = self.status();
    }

    /// Append `reply` to `output` as this connection is to see it: in its
    /// protocol, or not at all if `CLIENT REPLY` says so. Then what the
    /// command published to its own connection. Returns whether the
    /// connection is to be closed.
    fn reply(&mut self, reply: &Resp, output: &mut BytesMut, large: &mut LargeOut) -> bool {
        write_reply(reply, self.mode & RESP3 != 0, self.replies == Replies::On, output, large);
        self.finish_reply(output)
    }

    /// Post-reply housekeeping shared by [`Client::reply`] and direct-write
    /// commands whose reply has already been appended to `output` (or omitted
    /// when `CLIENT REPLY` is not `ON`).
    fn finish_reply(&mut self, output: &mut BytesMut) -> bool {
        if self.replies == Replies::Skip || self.skip_next {
            // The command that was skipped has ended, or SKIP itself has.
            if self.replies == Replies::Skip {
                self.replies = Replies::On;
            }
            if std::mem::take(&mut self.skip_next) && self.replies == Replies::On {
                self.replies = Replies::Skip;
            }
            self.changed();
        }
        if self.mode & (SUBSCRIBED | MONITOR | TRACKING) != 0 {
            self.deliver(output);
        }
        self.mode & CLOSING != 0
    }

    /// Whether the pause the server may be in holds `args`.
    #[cold]
    fn paused(&self, args: &[Bytes]) -> bool {
        self.shared.pause.current().is_some_and(|(mode, _)| self.held(mode, args))
    }

    /// Whether a pause of `mode` holds `args`: the command is one it holds,
    /// or the `EXEC` of a transaction with one in it.
    fn held(&self, mode: u8, args: &[Bytes]) -> bool {
        if pause::holds(mode, args) {
            return true;
        }
        let exec = args.first().is_some_and(|name| name.eq_ignore_ascii_case(b"EXEC"));
        exec && self.multi.as_ref().is_some_and(|multi| multi.queue.iter().any(|queued| pause::holds(mode, queued)))
    }

    /// The connection's tracker, if the keys the command about to run reads
    /// are to be remembered for it.
    fn remembering(&self) -> Option<&Arc<Tracker>> {
        let tracker = &self.peer.tracker;
        tracker.remembers(self.caching).then_some(tracker)
    }

    /// `CLIENT TRACKING OFF`, and what `RESET` and the end of the
    /// connection do about tracking.
    fn stop_tracking(&mut self, engine: &Engine) {
        let store = engine.store();
        let broadcast = self.peer.tracker.flags() & tracking::BCAST != 0;
        store.tracking().disable(&self.peer.tracker);
        self.caching = false;
        if broadcast && !store.sync_broadcast() {
            self.sync_pending = true;
        }
    }

    /// [`Client::reply`] to a command of the connection's own, and what the
    /// connection does next.
    fn answered(&mut self, reply: &Resp, output: &mut BytesMut, large: &mut LargeOut) -> Next {
        if self.mode & BLOCKED != 0 {
            // The command waits; its reply comes later.
            return Next::Block;
        }
        if self.reply(reply, output, large) {
            Next::Close
        } else {
            Next::Go
        }
    }

    /// [`Client::answered`] for a command that already wrote its reply
    /// directly into `output` (and never blocks).
    fn answered_direct(&mut self, output: &mut BytesMut) -> Next {
        if self.finish_reply(output) {
            Next::Close
        } else {
            Next::Go
        }
    }

    /// The connection is no longer blocked in a command: it is taken out of
    /// the queues, if it is still in them. For every way a wait ends.
    fn end_block(&mut self, engine: &Engine) {
        if let Some(blocked) = &self.blocked {
            if let Some(id) = blocked.repl_wait.and_then(|r| r.waiter_id) {
                engine.replication().remove_waiter(id);
            }
            engine.unblock(&blocked.waiter);
        }
        self.unblocked();
    }

    /// [`Client::end_block`] for a connection that is known to be out of
    /// the queues already: it has been served, unblocked or timed out.
    fn unblocked(&mut self) {
        self.blocked = None;
        self.peer.blocked.lock().take();
        self.peer.repl_wait.lock().take();
        self.mode &= !BLOCKED;
    }

    /// Append everything waiting in the mailbox to `output`.
    fn deliver(&mut self, output: &mut BytesMut) {
        while let Ok(event) = self.events.try_recv() {
            self.take_event(event, output);
        }
    }

    /// Act on one event from the mailbox: a message is appended to `output`
    /// in the connection's protocol.
    fn take_event(&mut self, event: Event, output: &mut BytesMut) {
        match event {
            Event::Push(frame) => {
                self.peer.mailbox.taken(frame.len());
                if self.mode & RESP3 != 0 {
                    // The same frame, as a push instead of an array.
                    output.put_u8(b'>');
                    output.put_slice(&frame[1..]);
                } else {
                    output.put_slice(&frame);
                }
            }
            // A reply like any other to the reference, which does not send
            // it to a connection that `CLIENT REPLY` has silenced.
            Event::Line(line) => {
                self.peer.mailbox.taken(line.len());
                if self.replies == Replies::On {
                    output.put_slice(&line);
                }
            }
            // Written as the connection's protocol has it. A RESP2
            // connection cannot be pushed to: it hears of the keys another
            // connection redirects to it, as messages on a channel, once it
            // is subscribed to anything; and of nothing else.
            Event::Invalidate(keys, redirected) => {
                self.peer.mailbox.taken(keys.as_ref().map_or(0, Bytes::len));
                if self.mode & RESP3 != 0 {
                    output.put_slice(b">2\r\n$10\r\ninvalidate\r\n");
                    output.put_slice(keys.as_deref().unwrap_or(b"_\r\n"));
                } else if redirected && self.mode & SUBSCRIBED != 0 {
                    output.put_slice(b"*3\r\n$7\r\nmessage\r\n$20\r\n__redis__:invalidate\r\n");
                    output.put_slice(keys.as_deref().unwrap_or(b"$-1\r\n"));
                }
            }
            Event::RedirectBroken(id) => {
                if self.mode & RESP3 != 0 {
                    output.put_slice(format!(">2\r\n$21\r\ntracking-redir-broken\r\n:{id}\r\n").as_bytes());
                }
            }
            Event::Kill => self.mode |= CLOSING,
            // The reply to a command the connection is blocked in is taken
            // by `Blocking::wait`; one for a wait that is over is nobody's.
            Event::Unblocked(..) => {}
        }
    }

    /// Move everything waiting in the mailbox to `replies`, to be sent
    /// before what is pushed after it.
    fn take_mail(&mut self, replies: &mut Vec<Resp>) {
        let mut mail = BytesMut::new();
        self.deliver(&mut mail);
        if !mail.is_empty() {
            replies.push(Resp::Wire(mail.freeze()));
        }
    }

    /// End every subscription, telling the hub and not the client.
    fn leave_all(&mut self) {
        for kind in [Kind::Channel, Kind::Pattern, Kind::Shard] {
            for name in std::mem::take(&mut self.subscriptions[slot(kind)]) {
                self.shared.hub.unsubscribe(kind, &name, self.id);
            }
        }
    }

    /// The connection's own line of `CLIENT LIST`, while it runs `cmd`.
    fn line(&self, cmd: &str, out: &mut Vec<u8>) {
        let (queued, cmd) = match (self.executing, &self.multi) {
            (Some(queued), _) => (queued as i64, "exec"),
            (None, Some(multi)) => (multi.queue.len() as i64, cmd),
            (None, None) => (-1, cmd),
        };
        let seen = Seen {
            queued,
            watching: self.watches.len(),
            blocked: false,
            cmd,
            idle: 0,
            net_in: self.traffic.net_in,
            net_out: self.traffic.net_out,
            // But for the command that asks.
            commands: self.traffic.commands.saturating_sub(1),
        };
        self.peer.line(&self.status(), &seen, out);
    }

    /// `output` (plus any deferred `large` chunks) was written to the socket:
    /// count it, and empty both.
    fn wrote(&mut self, output: &mut BytesMut, large: &mut LargeOut) {
        self.traffic.net_out += (output.len() + large.bytes()) as u64;
        clear_output(output);
        large.clear();
    }

    /// Tell the connection's [`Peer`] what it has read, written and run,
    /// for the `CLIENT LIST` of the others.
    fn publish(&mut self) {
        self.traffic.at = Instant::now();
        *self.peer.traffic.lock() = self.traffic;
    }
}

/// Append `reply` to `output` in RESP3 or RESP2. If `replies` is false
/// (`CLIENT REPLY` is not `ON`) only what is not a reply is written: messages
/// and the confirmations of subscriptions, which are sent whatever CLIENT
/// REPLY says, and what was written beforehand.
fn write_reply(
    reply: &Resp,
    resp3: bool,
    replies: bool,
    output: &mut BytesMut,
    large: &mut LargeOut,
) {
    let encode = |reply: &Resp, output: &mut BytesMut, large: &mut LargeOut| {
        if resp3 {
            reply.encode3_vectored(output, large);
        } else {
            reply.encode_vectored(output, large);
        }
    };
    match reply {
        reply if replies => encode(reply, output, large),
        Resp::Push(_) => encode(reply, output, large),
        Resp::Several(parts) => {
            for part in parts.iter().filter(|part| matches!(part, Resp::Push(_) | Resp::Wire(_))) {
                encode(part, output, large);
            }
        }
        _ => {}
    }
}

/// Non-vectored variant of [`write_reply`] for building a single contiguous
/// `Resp::Wire` frame (used by non-plain `EXEC` replies).
fn write_reply_inline(reply: &Resp, resp3: bool, replies: bool, output: &mut BytesMut) {
    let encode = |reply: &Resp, output: &mut BytesMut| {
        if resp3 {
            reply.encode3(output);
        } else {
            reply.encode(output);
        }
    };
    match reply {
        reply if replies => encode(reply, output),
        Resp::Push(_) => encode(reply, output),
        Resp::Several(parts) => {
            for part in parts.iter().filter(|part| matches!(part, Resp::Push(_) | Resp::Wire(_))) {
                encode(part, output);
            }
        }
        _ => {}
    }
}

impl Drop for Client {
    /// However a connection ends, the others stop seeing it: it leaves the
    /// channels it was subscribed to and the list of clients.
    fn drop(&mut self) {
        self.leave_all();
        self.stop_monitoring();
        self.shared.clients.lock().remove(&self.id);
        // Whoever redirects its invalidations here finds it gone.
        self.peer.mailbox.disconnected();
    }
}

/// Answer `args` if the server owns it — the connection commands (HELLO, AUTH,
/// RESET, SELECT, CLIENT) and the pub/sub commands — and return the reply;
/// `None` means the engine runs the command. None of these touch the store,
/// so answering them here keeps them out of the journal.
///
/// Nearly every command is none of these, and is told apart from them by
/// the length of its name alone (GET and SET are compared with nothing).
fn connection_command(engine: &Engine, client: &mut Client, args: &[Bytes]) -> Option<Resp> {
    let (name, rest) = args.split_first()?;
    let is = |command: &[u8]| name.eq_ignore_ascii_case(command);
    let reply = match name.len() {
        3 if is(b"ACL") => access::acl_command(engine, client, args),
        4 if is(b"AUTH") => access::auth(client, name, rest),
        5 if is(b"HELLO") => hello(engine, client, name, rest),
        5 if is(b"RESET") => reset(engine, client, rest),
        5 if is(b"DEBUG") => {
            diagnostics::debug(engine, client.db, args, client.peer.local, client.executing.is_some())
        }
        6 if is(b"ASKING") => cluster_asking(engine, client, rest),
        6 if is(b"CLIENT") => client_command(engine, client, args),
        6 if is(b"SELECT") => select(engine, client, rest),
        6 if is(b"CONFIG") => {
            crate::commands::config::config_with_acl(engine, Some(&client.shared.acl), rest)
        }
        6 if is(b"PUBSUB") => pubsub(&client.shared.hub, args),
        7 if is(b"SLOWLOG") => engine.diagnostics().slowlog(args),
        7 if is(b"LATENCY") => engine.diagnostics().latency(args),
        7 if is(b"MONITOR") => monitor(engine, client, rest),
        7 if is(b"PUBLISH") => publish(engine, &client.shared.hub, Kind::Channel, rest),
        8 if is(b"READONLY") => cluster_readonly(engine, client, rest, true),
        8 if is(b"SPUBLISH") => publish(engine, &client.shared.hub, Kind::Shard, rest),
        8 if is(b"REPLCONF") => engine.replication().cmd_replconf(Some(&mut client.replica_meta), rest),
        9 if is(b"READWRITE") => cluster_readonly(engine, client, rest, false),
        9 if is(b"SUBSCRIBE") => subscribe(client, Kind::Channel, rest),
        10 if is(b"PSUBSCRIBE") => subscribe(client, Kind::Pattern, rest),
        10 if is(b"SSUBSCRIBE") => subscribe(client, Kind::Shard, rest),
        11 if is(b"UNSUBSCRIBE") => Ok(unsubscribe(client, Kind::Channel, rest)),
        12 if is(b"PUNSUBSCRIBE") => Ok(unsubscribe(client, Kind::Pattern, rest)),
        12 if is(b"SUNSUBSCRIBE") => Ok(unsubscribe(client, Kind::Shard, rest)),
        _ => return None,
    };
    Some(reply.unwrap_or_else(|error| error))
}

/// `SELECT index`: from now on the connection's commands run in database
/// `index` (0 to 15). What it watches stays watched in the database it was
/// watched in; a refused index leaves the connection where it was.
fn select(engine: &Engine, client: &mut Client, args: &[Bytes]) -> Reply {
    let [index] = args else {
        return Err(wrong_arity("select"));
    };
    let db = database_index(index)?;
    if engine.cluster().is_enabled() && db != 0 {
        return Err(Resp::error("ERR SELECT is not allowed in cluster mode"));
    }
    if db != client.db {
        client.db = db;
        client.changed();
    }
    Ok(Resp::ok())
}

fn cluster_asking(engine: &Engine, client: &mut Client, args: &[Bytes]) -> Reply {
    if !args.is_empty() {
        return Err(wrong_arity("asking"));
    }
    if !engine.cluster().is_enabled() {
        return Err(Resp::error(CLUSTER_DISABLED_ERR));
    }
    client.cluster_asking = true;
    Ok(Resp::ok())
}

fn cluster_readonly(engine: &Engine, client: &mut Client, args: &[Bytes], readonly: bool) -> Reply {
    if !args.is_empty() {
        return Err(wrong_arity(if readonly { "readonly" } else { "readwrite" }));
    }
    if !engine.cluster().is_enabled() {
        return Err(Resp::error(CLUSTER_DISABLED_ERR));
    }
    client.cluster_readonly = readonly;
    Ok(Resp::ok())
}

/// `HELLO [protover [AUTH user pass] [SETNAME name]]`
///
/// The reply describes the connection and the server, its version the one INFO
/// reports. `HELLO 3` makes the connection speak RESP3 from this reply on, and
/// `HELLO 2` RESP2 again; with no version it keeps the protocol it speaks.
fn hello(engine: &Engine, client: &mut Client, command: &[u8], args: &[Bytes]) -> Reply {
    let mut options = args;
    let mut resp3 = client.mode & RESP3 != 0;
    if let Some((version, rest)) = args.split_first() {
        // The version is read as a canonical integer (so `+2` and `02` are
        // refused) and comes before any option.
        match parse_i64(version) {
            None => {
                return Err(Resp::error(
                    "ERR Protocol version is not an integer or out of range",
                ))
            }
            Some(2) => resp3 = false,
            Some(3) => resp3 = true,
            Some(_) => return Err(Resp::error("NOPROTO unsupported protocol version")),
        }
        options = rest;
    }
    let mut setname: Option<&Bytes> = None;
    let mut credentials: Option<(&Bytes, &Bytes)> = None;
    // As in Redis, a repeated option is accepted and the last one wins.
    let mut options = options.iter();
    while let Some(option) = options.next() {
        let name = c_str(option);
        match name.to_ascii_uppercase().as_slice() {
            b"AUTH" => match (options.next(), options.next()) {
                (Some(user), Some(secret)) => credentials = Some((user, secret)),
                _ => return Err(hello_option_error(name)),
            },
            b"SETNAME" => match options.next() {
                Some(value) => setname = Some(value),
                None => return Err(hello_option_error(name)),
            },
            _ => return Err(hello_option_error(name)),
        }
    }
    // Nothing is applied until every option has been checked, so a HELLO that
    // fails leaves the connection exactly as it was: checking the name first,
    // as Redis does, so a bad name is reported even when the password is
    // wrong too.
    if let Some(name) = setname {
        if !is_plain_token(c_str(name)) {
            return Err(token_error(b"Client names"));
        }
    }
    if let Some((user, secret)) = credentials {
        access::login(client, command, user, secret)?;
    }
    if client.access.needs_auth() {
        return Err(Resp::error(access::HELLO_NOAUTH));
    }
    if let Some(name) = setname {
        client.set_name(name);
    }
    client.mode = (client.mode & !RESP3) | if resp3 { RESP3 } else { 0 };
    client.changed();
    Ok(hello_reply(engine, client))
}

/// HELLO's reply: what Redis sends, with no modules loaded. A map, which a
/// RESP2 connection gets as a flat array.
fn hello_reply(engine: &Engine, client: &Client) -> Resp {
    Resp::Map(vec![
        Resp::bulk("server"),
        Resp::bulk("redis"),
        Resp::bulk("version"),
        Resp::bulk(REDIS_VERSION),
        Resp::bulk("proto"),
        Resp::Integer(if client.mode & RESP3 != 0 { 3 } else { 2 }),
        Resp::bulk("id"),
        Resp::Integer(client.id()),
        Resp::bulk("mode"),
        Resp::bulk(if engine.cluster().is_enabled() { "cluster" } else { "standalone" }),
        Resp::bulk("role"),
        Resp::bulk(if engine.replication().is_replica() { "replica" } else { "master" }),
        Resp::bulk("modules"),
        Resp::Array(Vec::new()),
    ])
}

/// HELLO's error for an option it cannot read, naming it as the client wrote
/// it.
fn hello_option_error(option: &[u8]) -> Resp {
    let message = [b"ERR Syntax error in HELLO option '", option, b"'"].concat();
    error_from_bytes(&message)
}

/// `RESET`: the connection as it was when it connected, but for its library
/// info. The name goes, and the subscriptions (without the confirmations
/// UNSUBSCRIBE sends), and it speaks RESP2 with replies on again. Its
/// transaction and watched keys go too, which [`transaction_command`] sees
/// to before this runs. It is back in database 0.
fn reset(engine: &Engine, client: &mut Client, args: &[Bytes]) -> Reply {
    if !args.is_empty() {
        return Err(wrong_arity("reset"));
    }
    client.stop_tracking(engine);
    client.leave_all();
    // What was published before the subscriptions ended is still owed, in
    // the protocol they were made in.
    let mut replies = Vec::new();
    client.take_mail(&mut replies);
    client.name = None;
    client.no_evict = false;
    client.no_touch = false;
    client.db = 0;
    client.fieldsets = None;
    client.cluster_readonly = false;
    client.cluster_asking = false;
    // (A RESET that comes after CLIENT REPLY SKIP is itself the command
    // that is skipped.)
    if client.replies == Replies::Off {
        client.replies = Replies::On;
    }
    client.skip_next = false;
    client.mode &= !RESP3;
    // The `default` user again, which may ask for its password.
    client.access = access::Session::new(&client.shared.acl);
    client.stop_monitoring();
    client.changed();
    if replies.is_empty() {
        return Ok(Resp::simple("RESET"));
    }
    replies.push(Resp::simple("RESET"));
    Ok(Resp::Several(replies))
}

/// `MONITOR`: from now on the connection is sent a line for every command
/// the server runs (see [`crate::diagnostics`]), its own included, until it
/// sends `RESET` or goes away. As on the reference, a connection that is
/// monitoring already is not answered at all, and a transaction may not
/// start a monitor.
fn monitor(engine: &Engine, client: &mut Client, args: &[Bytes]) -> Reply {
    if !args.is_empty() {
        return Err(wrong_arity("monitor"));
    }
    if client.executing.is_some() {
        return Err(Resp::error("ERR MONITOR isn't allowed for DENY BLOCKING client"));
    }
    if client.mode & MONITOR != 0 {
        return Ok(Resp::Several(Vec::new()));
    }
    let monitors = Arc::clone(engine.diagnostics().monitors());
    monitors.join(&client.peer.mailbox);
    client.monitoring = Some(monitors);
    client.mode |= MONITOR;
    client.changed();
    Ok(Resp::ok())
}

// ---------------------------------------------------------------- pub/sub

/// The first word of the confirmation of a subscription, and of its end.
const SUBSCRIBED_WORD: [&str; 3] = ["subscribe", "psubscribe", "ssubscribe"];
const UNSUBSCRIBED_WORD: [&str; 3] = ["unsubscribe", "punsubscribe", "sunsubscribe"];

/// The number a confirmation ends with: the connection's channels and
/// patterns together, or its shard channels.
fn subscription_count(client: &Client, kind: Kind) -> i64 {
    let [channels, patterns, shard_channels] = &client.subscriptions;
    let count = match kind {
        Kind::Channel | Kind::Pattern => channels.len() + patterns.len(),
        Kind::Shard => shard_channels.len(),
    };
    count as i64
}

/// One reply, or several, or none.
fn one_or_several(mut replies: Vec<Resp>) -> Resp {
    if replies.len() == 1 {
        replies.remove(0)
    } else {
        Resp::Several(replies)
    }
}

/// `SUBSCRIBE channel [channel ...]`, `PSUBSCRIBE pattern [pattern ...]` and
/// `SSUBSCRIBE shardchannel [shardchannel ...]`: one confirmation per name,
/// each with the number of subscriptions the connection then has. A name
/// already subscribed to is confirmed again and counted once.
fn subscribe(client: &mut Client, kind: Kind, names: &[Bytes]) -> Reply {
    if names.is_empty() {
        return Err(wrong_arity(SUBSCRIBED_WORD[slot(kind)]));
    }
    let mut replies = Vec::with_capacity(names.len());
    for name in names {
        if !client.subscriptions[slot(kind)].contains(name) {
            // The argument is a slice of the read buffer: see `owned`.
            let name = owned(name);
            client.subscriptions[slot(kind)].push(name.clone());
            client.shared.hub.subscribe(kind, &name, &client.peer.mailbox);
        }
        replies.push(Resp::Push(vec![
            Resp::bulk(SUBSCRIBED_WORD[slot(kind)]),
            Resp::Bulk(name.clone()),
            Resp::Integer(subscription_count(client, kind)),
        ]));
    }
    client.changed();
    Ok(one_or_several(replies))
}

/// `UNSUBSCRIBE [channel ...]`, `PUNSUBSCRIBE [pattern ...]` and
/// `SUNSUBSCRIBE [shardchannel ...]`: one confirmation per name, subscribed
/// to or not. With no name, every subscription of the kind ends, in the
/// order they were made (the reference's order is that of a hash table), and
/// a connection that had none is sent one confirmation with a null name.
///
/// No message from a channel follows the confirmation that it was left:
/// what was published before is sent before.
fn unsubscribe(client: &mut Client, kind: Kind, names: &[Bytes]) -> Resp {
    let every;
    let names = if names.is_empty() {
        every = client.subscriptions[slot(kind)].clone();
        &every[..]
    } else {
        names
    };
    let word = || Resp::bulk(UNSUBSCRIBED_WORD[slot(kind)]);
    let mut replies = Vec::with_capacity(names.len().max(1));
    for name in names {
        let subscribed = &mut client.subscriptions[slot(kind)];
        if let Some(at) = subscribed.iter().position(|subscribed| subscribed == name) {
            subscribed.remove(at);
            client.shared.hub.unsubscribe(kind, name, client.id);
            client.take_mail(&mut replies);
        }
        replies.push(Resp::Push(vec![
            word(),
            Resp::Bulk(name.clone()),
            Resp::Integer(subscription_count(client, kind)),
        ]));
    }
    if names.is_empty() {
        replies.push(Resp::Push(vec![
            word(),
            Resp::Null,
            Resp::Integer(subscription_count(client, kind)),
        ]));
    }
    client.changed();
    one_or_several(replies)
}

/// `PUBLISH channel message` and `SPUBLISH shardchannel message`: the number
/// of subscriptions the message was delivered to. Delivered means put in a
/// mailbox: see [`crate::pubsub`].
fn publish(engine: &Engine, hub: &Hub, kind: Kind, args: &[Bytes]) -> Reply {
    let [channel, message] = args else {
        return Err(wrong_arity(if kind == Kind::Shard { "spublish" } else { "publish" }));
    };
    let receivers = match kind {
        Kind::Shard => hub.publish_shard(channel, message),
        _ => hub.publish(channel, message),
    };
    if engine.cluster().is_enabled() {
        engine.cluster().broadcast_publish(kind, channel, message);
    } else if engine.replication().is_streaming()
        && !engine.replication().is_replica()
        && !crate::transaction::note_running_publish(kind, channel, message)
    {
        engine.replication().feed_publish(kind, channel, message);
    }
    Ok(Resp::Integer(receivers as i64))
}

/// Redis's reply to a subcommand given arguments it cannot take, naming the
/// subcommand as the client wrote it.
fn subcommand_syntax_error(subcommand: &[u8], container: &str) -> Resp {
    let subcommand = c_str(subcommand);
    let subcommand = &subcommand[..subcommand.len().min(128)];
    let message = [
        b"ERR unknown subcommand or wrong number of arguments for '",
        subcommand,
        b"'. Try ",
        container.as_bytes(),
        b" HELP.",
    ]
    .concat();
    error_from_bytes(&message)
}

/// What `PUBSUB HELP` prints.
const PUBSUB_HELP: &[&str] = &[
    "PUBSUB <subcommand> [<arg> [value] [opt] ...]. Subcommands are:",
    "CHANNELS [<pattern>]",
    "    Return the currently active channels matching a <pattern> (default: '*').",
    "NUMPAT",
    "    Return number of subscriptions to patterns.",
    "NUMSUB [<channel> ...]",
    "    Return the number of subscribers for the specified channels, excluding",
    "    pattern subscriptions(default: no channels).",
    "SHARDCHANNELS [<pattern>]",
    "    Return the currently active shard level channels matching a <pattern> (default: '*').",
    "SHARDNUMSUB [<shardchannel> ...]",
    "    Return the number of subscribers for the specified shard level channel(s)",
    "HELP",
    "    Print this help.",
];

/// `PUBSUB CHANNELS [pattern] | NUMSUB [channel ...] | NUMPAT | SHARDCHANNELS
/// [pattern] | SHARDNUMSUB [shardchannel ...] | HELP`. `args` is the whole
/// command.
fn pubsub(hub: &Hub, args: &[Bytes]) -> Reply {
    let row = command::describe(args)?;
    let rest = &args[2..];
    let kind = match row.name {
        "PUBSUB|SHARDCHANNELS" | "PUBSUB|SHARDNUMSUB" => Kind::Shard,
        _ => Kind::Channel,
    };
    match row.name {
        "PUBSUB|CHANNELS" | "PUBSUB|SHARDCHANNELS" => match rest {
            [] => Ok(Resp::bulk_array(hub.channels(kind, None))),
            [pattern] => Ok(Resp::bulk_array(hub.channels(kind, Some(pattern)))),
            _ => Err(subcommand_syntax_error(&args[1], "PUBSUB")),
        },
        "PUBSUB|NUMSUB" | "PUBSUB|SHARDNUMSUB" => Ok(Resp::Array(
            rest.iter()
                .flat_map(|channel| {
                    let subscribers = hub.subscribers(kind, channel) as i64;
                    [Resp::Bulk(channel.clone()), Resp::Integer(subscribers)]
                })
                .collect(),
        )),
        "PUBSUB|NUMPAT" => Ok(Resp::Integer(hub.patterns() as i64)),
        _ => Ok(Resp::Array(PUBSUB_HELP.iter().map(|line| Resp::simple(line)).collect())),
    }
}

// ----------------------------------------------------------------- CLIENT

/// What `CLIENT HELP` prints.
const CLIENT_HELP: &[&str] = &[
    "CLIENT <subcommand> [<arg> [value] [opt] ...]. Subcommands are:",
    "CACHING (YES|NO)",
    "    Enable/disable tracking of the keys for next command in OPTIN/OPTOUT modes.",
    "GETREDIR",
    "    Return the client ID we are redirecting to when tracking is enabled.",
    "GETNAME",
    "    Return the name of the current connection.",
    "ID",
    "    Return the ID of the current connection.",
    "INFO",
    "    Return information about the current client connection.",
    "KILL <ip:port>",
    "    Kill connection made from <ip:port>.",
    "KILL <option> <value> [<option> <value> [...]]",
    "    Kill connections. Options are:",
    "    * ADDR (<ip:port>|<unixsocket>:0)",
    "      Kill connections made from the specified address",
    "    * LADDR (<ip:port>|<unixsocket>:0)",
    "      Kill connections made to specified local address",
    "    * TYPE (NORMAL|MASTER|REPLICA|PUBSUB)",
    "      Kill connections by type.",
    "    * USER <username>",
    "      Kill connections authenticated by <username>.",
    "    * SKIPME (YES|NO)",
    "      Skip killing current connection (default: yes).",
    "    * ID <client-id>",
    "      Kill connections by client id.",
    "    * MAXAGE <maxage>",
    "      Kill connections older than the specified age.",
    "LIST [options ...]",
    "    Return information about client connections. Options:",
    "    * TYPE (NORMAL|MASTER|REPLICA|PUBSUB)",
    "      Return clients of specified type.",
    "UNPAUSE",
    "    Stop the current client pause, resuming traffic.",
    "PAUSE <timeout> [WRITE|ALL]",
    "    Suspend all, or just write, clients for <timeout> milliseconds.",
    "REPLY (ON|OFF|SKIP)",
    "    Control the replies sent to the current connection.",
    "SETNAME <name>",
    "    Assign the name <name> to the current connection.",
    "SETINFO <option> <value>",
    "    Set client meta attr. Options are:",
    "    * LIB-NAME: the client lib name.",
    "    * LIB-VER: the client lib version.",
    "UNBLOCK <clientid> [TIMEOUT|ERROR]",
    "    Unblock the specified blocked client.",
    "TRACKING (ON|OFF) [REDIRECT <id>] [BCAST] [PREFIX <prefix> [...]]",
    "         [OPTIN] [OPTOUT] [NOLOOP]",
    "    Control server assisted client side caching.",
    "TRACKINGINFO",
    "    Report tracking status for the current connection.",
    "NO-EVICT (ON|OFF)",
    "    Protect current client connection from eviction.",
    "NO-TOUCH (ON|OFF)",
    "    Will not touch LRU/LFU stats when this mode is on.",
    "HELP",
    "    Print this help.",
];

/// Is `argument` the option `word`? Compared as Redis compares options: as
/// C strings, without regard to case.
fn is_word(argument: &[u8], word: &str) -> bool {
    c_str(argument).eq_ignore_ascii_case(word.as_bytes())
}

/// `ON` or `OFF`.
fn on_or_off(argument: &[u8]) -> Result<bool, Resp> {
    if is_word(argument, "on") {
        Ok(true)
    } else if is_word(argument, "off") {
        Ok(false)
    } else {
        Err(Resp::error(SYNTAX))
    }
}

/// `CLIENT <subcommand>`, from the connection's state; `args` is the whole
/// command. The subcommands that need no connection are also answered
/// without one, in [`crate::commands::keyspace`].
///
/// What each does here, where it is not all the reference does:
///
/// * `LIST` and `INFO` report the fields Cachyon keeps (see [`Peer::line`]).
/// * `PAUSE` and `UNPAUSE` are [`crate::pause`]'s.
/// * `UNBLOCK` ends the wait of a connection blocked in a command (see
///   [`crate::blocking`]), which is answered as if it had timed out, or
///   with an error if `ERROR` says so.
/// * `TRACKING`, `TRACKINGINFO`, `GETREDIR` and `CACHING` are
///   [`crate::tracking`]'s.
/// * `NO-EVICT` and `NO-TOUCH` are remembered and reported.
fn client_command(engine: &Engine, client: &mut Client, args: &[Bytes]) -> Reply {
    let row = command::describe(args)?;
    // `describe` refuses CLIENT with no subcommand.
    let rest = &args[2..];
    match (row.name, rest) {
        ("CLIENT|SETNAME", [name]) => {
            if !is_plain_token(c_str(name)) {
                return Err(token_error(b"Client names"));
            }
            client.set_name(name);
            client.changed();
            Ok(Resp::ok())
        }
        ("CLIENT|GETNAME", _) => Ok(client.name.clone().map_or(Resp::Null, Resp::Bulk)),
        ("CLIENT|SETINFO", [attribute, value]) => {
            // Redis reads both as C strings and repeats the attribute as the
            // client spelled it.
            let attribute = c_str(attribute);
            if !is_library_attribute(attribute) {
                return Err(attribute_error(attribute));
            }
            if !is_plain_token(c_str(value)) {
                return Err(token_error(attribute));
            }
            let value = owned(c_str(value));
            if attribute.eq_ignore_ascii_case(b"lib-name") {
                client.lib_name = Some(value);
            } else {
                client.lib_ver = Some(value);
            }
            client.changed();
            Ok(Resp::ok())
        }
        ("CLIENT|ID", _) => Ok(Resp::Integer(client.id())),
        ("CLIENT|INFO", _) => {
            let mut line = Vec::new();
            client.line("client|info", &mut line);
            Ok(Resp::Verbatim(Bytes::from(line)))
        }
        ("CLIENT|LIST", _) => client_list(client, rest),
        ("CLIENT|KILL", _) => client_kill(engine, client, rest),
        ("CLIENT|NO-EVICT", [switch]) => {
            client.no_evict = on_or_off(switch)?;
            client.changed();
            Ok(Resp::ok())
        }
        ("CLIENT|NO-TOUCH", [switch]) => {
            client.no_touch = on_or_off(switch)?;
            client.changed();
            Ok(Resp::ok())
        }
        ("CLIENT|REPLY", [mode]) => {
            // Only ON is answered: the others say there is to be no answer.
            let reply = if is_word(mode, "on") {
                client.replies = Replies::On;
                Resp::ok()
            } else if is_word(mode, "off") {
                client.replies = Replies::Off;
                Resp::Several(Vec::new())
            } else if is_word(mode, "skip") {
                if client.replies != Replies::Off {
                    client.skip_next = true;
                }
                Resp::Several(Vec::new())
            } else {
                return Err(Resp::error(SYNTAX));
            };
            client.changed();
            Ok(reply)
        }
        ("CLIENT|TRACKING", _) => client_tracking(engine, client, rest),
        ("CLIENT|TRACKINGINFO", _) => {
            let tracker = &client.peer.tracker;
            let flags = tracker.flags();
            let mut names = Vec::new();
            if flags & tracking::ON == 0 {
                names.push("off");
            } else {
                names.push("on");
                let caching = client.caching;
                for (flag, name, cached) in [
                    (tracking::BCAST, "bcast", ""),
                    (tracking::OPTIN, "optin", "caching-yes"),
                    (tracking::OPTOUT, "optout", "caching-no"),
                    (tracking::NOLOOP, "noloop", ""),
                    (tracking::BROKEN, "broken_redirect", ""),
                ] {
                    if flags & flag != 0 {
                        names.push(name);
                        if caching && !cached.is_empty() {
                            names.push(cached);
                        }
                    }
                }
            }
            Ok(Resp::Map(vec![
                Resp::bulk("flags"),
                Resp::Set(names.into_iter().map(Resp::bulk).collect()),
                Resp::bulk("redirect"),
                Resp::Integer(redirection(tracker)),
                Resp::bulk("prefixes"),
                Resp::bulk_array(engine.store().tracking().prefixes_of(tracker)),
            ]))
        }
        ("CLIENT|GETREDIR", _) => Ok(Resp::Integer(redirection(&client.peer.tracker))),
        ("CLIENT|CACHING", [switch]) => {
            let flags = client.peer.tracker.flags();
            if flags & tracking::ON == 0 {
                return Err(Resp::error(
                    "ERR CLIENT CACHING can be called only when the client is in tracking mode \
                     with OPTIN or OPTOUT mode enabled",
                ));
            }
            let (mode, error) = if is_word(switch, "yes") {
                (tracking::OPTIN, "ERR CLIENT CACHING YES is only valid when tracking is enabled in OPTIN mode.")
            } else if is_word(switch, "no") {
                (tracking::OPTOUT, "ERR CLIENT CACHING NO is only valid when tracking is enabled in OPTOUT mode.")
            } else {
                return Err(Resp::error(SYNTAX));
            };
            if flags & mode == 0 {
                return Err(Resp::error(error));
            }
            client.caching = true;
            Ok(Resp::ok())
        }
        ("CLIENT|PAUSE", [timeout, mode @ ..]) => {
            if mode.len() > 1 {
                return Err(subcommand_syntax_error(&args[1], "CLIENT"));
            }
            let timeout = parse_i64(timeout)
                .ok_or_else(|| Resp::error("ERR timeout is not an integer or out of range"))?;
            if timeout < 0 {
                return Err(Resp::error("ERR timeout is negative"));
            }
            if mode.first().is_some_and(|mode| !is_word(mode, "write") && !is_word(mode, "all")) {
                return Err(Resp::error("ERR CLIENT PAUSE mode must be WRITE or ALL"));
            }
            let write = mode.first().is_some_and(|mode| is_word(mode, "write"));
            client.shared.pause.pause(timeout.unsigned_abs(), if write { pause::WRITE } else { pause::ALL });
            Ok(Resp::ok())
        }
        ("CLIENT|UNPAUSE", _) => {
            client.shared.pause.resume();
            Ok(Resp::ok())
        }
        ("CLIENT|UNBLOCK", [id, reason @ ..]) => {
            if reason.len() > 1 {
                return Err(subcommand_syntax_error(&args[1], "CLIENT"));
            }
            let id = parse_i64(id).ok_or_else(|| Resp::error(NOT_INTEGER))?;
            if reason.first().is_some_and(|reason| !is_word(reason, "timeout") && !is_word(reason, "error")) {
                return Err(Resp::error("ERR CLIENT UNBLOCK reason should be TIMEOUT or ERROR"));
            }
            let peer = u64::try_from(id).ok().and_then(|id| client.shared.clients.lock().get(&id).cloned());
            let reply = if reason.first().is_some_and(|reason| is_word(reason, "error")) {
                Resp::error("UNBLOCKED client unblocked via CLIENT UNBLOCK")
            } else if let Some(info) = peer.as_ref().and_then(|peer| *peer.repl_wait.lock()) {
                let acked = engine.replication().count_acks(info.target_offset) as i64;
                match info.local {
                    None => Resp::Integer(acked),
                    Some(local) => Resp::Array(vec![Resp::Integer(local), Resp::Integer(acked)]),
                }
            } else {
                // What the command answers when its time runs out.
                let blocked = peer.as_ref().and_then(|peer| peer.blocked.lock().clone());
                blocked.map_or(Resp::NullArray, |waiter| waiter.timeout_reply())
            };
            let unblocked = peer.is_some_and(|peer| unblock(engine, client, &peer, Some(reply)));
            Ok(Resp::Integer(i64::from(unblocked)))
        }
        ("CLIENT|HELP", _) => {
            Ok(Resp::Array(CLIENT_HELP.iter().map(|line| Resp::simple(line)).collect()))
        }
        // `describe` has checked the number of arguments of each.
        _ => Err(Resp::error(SYNTAX)),
    }
}

/// End the wait of the connection `peer`, if it is blocked in a command, and
/// hand it `reply` (or nothing: it is being killed). Returns whether it was
/// blocked.
///
/// Taking a connection out of its queues locks the shards of its keys. A
/// `client` that is running a transaction holds shards of its own and must
/// not, so it only keeps the connection from being served
/// ([`Waiter::revoke`]) and does the rest once `EXEC` is over.
fn unblock(engine: &Engine, client: &mut Client, peer: &Arc<Peer>, reply: Option<Resp>) -> bool {
    let Some(waiter) = peer.blocked.lock().take() else {
        return false;
    };
    if let Some(info) = peer.repl_wait.lock().take() {
        if let Some(id) = info.waiter_id {
            engine.replication().remove_waiter(id);
        }
    }
    if client.executing.is_some() {
        waiter.revoke();
        client.unblocking.push((Arc::clone(peer), waiter, reply));
        return true;
    }
    if !engine.unblock(&waiter) {
        // It was served just now: its reply is on its way to it.
        return false;
    }
    if let Some(reply) = reply {
        peer.mailbox.unblocked(reply, None, None);
    }
    true
}

/// `CLIENT TYPE`'s argument: whether it names the connections with
/// subscriptions (`pubsub`), the others (`normal`) or the replication links
/// (of which there are none).
#[derive(Clone, Copy, PartialEq, Eq)]
enum ClientType {
    Normal,
    Pubsub,
    Replica,
    Master,
}

impl ClientType {
    fn parse(name: &[u8]) -> Result<ClientType, Resp> {
        if is_word(name, "normal") {
            Ok(ClientType::Normal)
        } else if is_word(name, "pubsub") {
            Ok(ClientType::Pubsub)
        } else if is_word(name, "replica") || is_word(name, "slave") {
            Ok(ClientType::Replica)
        } else if is_word(name, "master") {
            Ok(ClientType::Master)
        } else {
            let message = [b"ERR Unknown client type '", c_str(name), b"'"].concat();
            Err(error_from_bytes(&message))
        }
    }

    fn fits(self, status: &Status) -> bool {
        match self {
            ClientType::Normal => !Peer::is_pubsub(status) && !status.replica,
            ClientType::Pubsub => Peer::is_pubsub(status),
            ClientType::Replica => status.replica,
            ClientType::Master => false,
        }
    }
}

/// `CLIENT LIST [TYPE normal|pubsub|master|replica] | [ID id [id ...]]`: a
/// line per connection (see [`Peer::line`]), in id order.
fn client_list(client: &Client, args: &[Bytes]) -> Reply {
    let mut of_type = None;
    let mut ids: Option<Vec<i64>> = None;
    match args {
        [] => {}
        [option, name] if is_word(option, "type") => of_type = Some(ClientType::parse(name)?),
        [option, wanted @ ..] if is_word(option, "id") && !wanted.is_empty() => {
            let wanted = wanted.iter().map(|id| parse_i64(id));
            let wanted: Option<Vec<i64>> = wanted.collect();
            ids = Some(wanted.ok_or_else(|| Resp::error("ERR Invalid client ID"))?);
        }
        _ => return Err(Resp::error(SYNTAX)),
    }
    // The list is copied out so that no line is written under its lock.
    let peers: Vec<Arc<Peer>> = client.shared.clients.lock().values().cloned().collect();
    let mut lines = Vec::new();
    for peer in peers {
        if ids.as_ref().is_some_and(|ids| !ids.contains(&i64::try_from(peer.id).unwrap_or(i64::MAX))) {
            continue;
        }
        if peer.id == client.id {
            if of_type.is_none_or(|of_type| of_type.fits(&client.status())) {
                client.line("client|list", &mut lines);
            }
            continue;
        }
        let status = peer.status.lock().clone();
        if of_type.is_none_or(|of_type| of_type.fits(&status)) {
            let queued = peer.queued.load(Ordering::Relaxed);
            let watching = peer.watching.load(Ordering::Relaxed);
            // A blocked connection is in the command it waits in.
            let blocked = peer.blocked.lock().as_ref().map(|waiter| {
                String::from_utf8_lossy(waiter.command()).to_ascii_lowercase()
            });
            let traffic = *peer.traffic.lock();
            let seen = Seen {
                queued,
                watching,
                blocked: blocked.is_some(),
                cmd: blocked.as_deref().unwrap_or_else(|| traffic.cmd()),
                idle: traffic.at.elapsed().as_secs(),
                net_in: traffic.net_in,
                net_out: traffic.net_out,
                // The command it waits in has not run yet.
                commands: traffic.commands.saturating_sub(u64::from(blocked.is_some())),
            };
            peer.line(&status, &seen, &mut lines);
        }
    }
    Ok(Resp::Verbatim(Bytes::from(lines)))
}

/// `CLIENT KILL ip:port`, and `CLIENT KILL <filter> <value> [<filter> <value>
/// ...]` with the filters `ID`, `TYPE`, `USER`, `ADDR`, `LADDR`, `SKIPME` and
/// `MAXAGE`: close the connections every filter fits. The first form answers
/// `OK` or that there is no such client, the second with the number closed.
///
/// A connection killed by another is told through its mailbox and closes
/// when it next looks (between commands, or at once if it is waiting for
/// input or blocked in a command) without another reply; one that kills
/// itself gets its reply first.
fn client_kill(engine: &Engine, client: &mut Client, args: &[Bytes]) -> Reply {
    let mut id = None;
    let mut of_type = None;
    let mut addr: Option<&[u8]> = None;
    let mut laddr: Option<&[u8]> = None;
    let mut max_age = None;
    let mut user: Option<&[u8]> = None;
    let mut skip_me = true;
    let old_form = args.len() == 1;
    if old_form {
        addr = Some(&args[0]);
        skip_me = false;
    } else if !args.len().is_multiple_of(2) {
        return Err(Resp::error(SYNTAX));
    }
    for pair in args.chunks_exact(2) {
        let (filter, value) = (&pair[0], &pair[1]);
        if is_word(filter, "id") {
            let wanted = parse_i64(value).filter(|&id| id > 0);
            id = Some(wanted.ok_or_else(|| Resp::error("ERR client-id should be greater than 0"))?);
        } else if is_word(filter, "type") {
            of_type = Some(ClientType::parse(value)?);
        } else if is_word(filter, "addr") {
            addr = Some(value);
        } else if is_word(filter, "laddr") {
            laddr = Some(value);
        } else if is_word(filter, "user") {
            if client.shared.acl.user(value).is_none() {
                let message = [b"ERR No such user '", c_str(value), b"'"].concat();
                return Err(error_from_bytes(&message));
            }
            user = Some(value);
        } else if is_word(filter, "skipme") {
            skip_me = if is_word(value, "yes") {
                true
            } else if is_word(value, "no") {
                false
            } else {
                return Err(Resp::error(SYNTAX));
            };
        } else if is_word(filter, "maxage") {
            let age = parse_i64(value)
                .ok_or_else(|| Resp::error("ERR maxage is not an integer or out of range"))?;
            if age <= 0 {
                return Err(Resp::error("ERR maxage should be greater than 0"));
            }
            max_age = Some(age as u64);
        } else {
            return Err(Resp::error(SYNTAX));
        }
    }
    let peers: Vec<Arc<Peer>> = client.shared.clients.lock().values().cloned().collect();
    let mut killed = 0;
    for peer in peers {
        let own = peer.id == client.id;
        let status = if own { client.status() } else { peer.status.lock().clone() };
        let fits = id.is_none_or(|id| i64::try_from(peer.id).is_ok_and(|peer| peer == id))
            && of_type.is_none_or(|of_type| of_type.fits(&status))
            && addr.is_none_or(|addr| c_str(addr) == peer.addr.as_bytes())
            && laddr.is_none_or(|laddr| c_str(laddr) == peer.laddr.as_bytes())
            && max_age.is_none_or(|age| peer.connected.elapsed().as_secs() >= age)
            && user.is_none_or(|user| status.user == user)
            && !(own && skip_me);
        if !fits {
            continue;
        }
        if own {
            client.mode |= CLOSING;
        } else {
            // A blocked connection leaves its queues now, not when it gets
            // round to closing: what is pushed next is not for it.
            unblock(engine, client, &peer, None);
            peer.mailbox.kill();
        }
        killed += 1;
    }
    if !old_form {
        Ok(Resp::Integer(killed))
    } else if killed > 0 {
        Ok(Resp::ok())
    } else {
        Err(Resp::error("ERR No such client"))
    }
}

/// What `CLIENT GETREDIR` answers: the id of the connection invalidations
/// are redirected to, 0 if they are not, and -1 if tracking is off.
fn redirection(tracker: &Tracker) -> i64 {
    if tracker.flags() & tracking::ON == 0 {
        return -1;
    }
    tracker.redirect().map_or(0, |id| i64::try_from(id).unwrap_or(i64::MAX))
}

/// `CLIENT TRACKING ON|OFF [REDIRECT id] [PREFIX prefix ...] [BCAST] [OPTIN]
/// [OPTOUT] [NOLOOP]`: see [`crate::tracking`]. The options are checked as
/// the reference checks them, in its order; `ON` for a connection that is
/// tracking already sets the options anew, and may not change `BCAST`, nor
/// `OPTIN` to `OPTOUT` or back.
fn client_tracking(engine: &Engine, client: &mut Client, args: &[Bytes]) -> Reply {
    let [switch, options @ ..] = args else {
        return Err(wrong_arity("client|tracking"));
    };
    let (mut bcast, mut optin, mut optout, mut noloop) = (false, false, false, false);
    let mut redirect = None;
    let mut prefixes: Vec<&Bytes> = Vec::new();
    let mut options = options.iter();
    while let Some(option) = options.next() {
        if is_word(option, "redirect") {
            let id = options.next().ok_or_else(|| Resp::error(SYNTAX))?;
            if redirect.is_some() {
                return Err(Resp::error(
                    "ERR A client can only redirect to a single other client",
                ));
            }
            redirect = Some(parse_i64(id).ok_or_else(|| Resp::error(NOT_INTEGER))?);
        } else if is_word(option, "bcast") {
            bcast = true;
        } else if is_word(option, "optin") {
            optin = true;
        } else if is_word(option, "optout") {
            optout = true;
        } else if is_word(option, "noloop") {
            noloop = true;
        } else if is_word(option, "prefix") {
            prefixes.push(options.next().ok_or_else(|| Resp::error(SYNTAX))?);
        } else {
            return Err(Resp::error(SYNTAX));
        }
    }
    let mut target = None;
    if let Some(id) = redirect {
        let peer = u64::try_from(id)
            .ok()
            .and_then(|id| client.shared.clients.lock().get(&id).cloned());
        let Some(peer) = peer else {
            return Err(Resp::error(
                "ERR The client ID you want redirect to does not exist",
            ));
        };
        target = Some((peer.id, Arc::downgrade(&peer.mailbox)));
    }
    if !on_or_off(switch)? {
        client.stop_tracking(engine);
        client.changed();
        return Ok(Resp::ok());
    }
    let table = engine.store().tracking();
    let tracker = &client.peer.tracker;
    let flags = tracker.flags();
    if !bcast && !prefixes.is_empty() {
        return Err(Resp::error("ERR PREFIX option requires BCAST mode to be enabled"));
    }
    if flags & tracking::ON != 0 && (flags & tracking::BCAST != 0) != bcast {
        return Err(Resp::error(
            "ERR You can't switch BCAST mode on/off before disabling tracking for this client, \
             and then re-enabling it with a different mode.",
        ));
    }
    if bcast && (optin || optout) {
        return Err(Resp::error("ERR OPTIN and OPTOUT are not compatible with BCAST"));
    }
    if optin && optout {
        return Err(Resp::error(
            "ERR You can't specify both OPTIN mode and OPTOUT mode",
        ));
    }
    if (optin && flags & tracking::OPTOUT != 0) || (optout && flags & tracking::OPTIN != 0) {
        return Err(Resp::error(
            "ERR You can't switch OPTIN/OPTOUT mode before disabling tracking for this client, \
             and then re-enabling it with a different mode.",
        ));
    }
    let overlap = |prefix: &[u8], kind: &str, other: &[u8]| {
        let message = [
            b"ERR Prefix '",
            c_str(prefix),
            b"' overlaps with ",
            kind.as_bytes(),
            b" prefix '",
            c_str(other),
            b"'. Prefixes for a single client must not overlap.",
        ]
        .concat();
        error_from_bytes(&message)
    };
    for (at, prefix) in prefixes.iter().enumerate() {
        if let Some(other) = table.overlapping(tracker, prefix) {
            return Err(overlap(prefix, "an existing", &other));
        }
        if let Some(other) = prefixes[at + 1..]
            .iter()
            .find(|other| other.starts_with(prefix) || prefix.starts_with(other))
        {
            return Err(overlap(prefix, "another provided", other));
        }
    }
    let mut options = 0;
    for (given, flag) in [
        (bcast, tracking::BCAST),
        (optin, tracking::OPTIN),
        (optout, tracking::OPTOUT),
        (noloop, tracking::NOLOOP),
    ] {
        if given {
            options |= flag;
        }
    }
    let prefixes: Vec<Bytes> = prefixes.into_iter().map(|prefix| owned(prefix)).collect();
    table.enable(tracker, options, target, &prefixes);
    if bcast && !engine.store().sync_broadcast() {
        client.sync_pending = true;
    }
    client.changed();
    Ok(Resp::ok())
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::resp::alloc_probe::allocations_during;
    use crate::store::Store;

    fn command(parts: &[&str]) -> Vec<u8> {
        let mut out = format!("*{}\r\n", parts.len()).into_bytes();
        for part in parts {
            out.extend_from_slice(format!("${}\r\n{part}\r\n", part.len()).as_bytes());
        }
        out
    }

    /// A connection's buffers, driven as [`handle`] drives them.
    struct Connection {
        parser: CommandParser,
        input: BytesMut,
        input_grown: bool,
        output: BytesMut,
        large: LargeOut,
        client: Client,
        commands: usize,
    }

    impl Connection {
        fn new() -> Connection {
            Connection {
                parser: CommandParser::new(),
                input: BytesMut::with_capacity(READ_BUFFER),
                input_grown: false,
                output: BytesMut::with_capacity(WRITE_BUFFER),
                large: LargeOut::new(),
                client: Client::new(),
                commands: 0,
            }
        }

        /// Read up to `read` bytes of `wire` from `fed` on, run every
        /// command that completes and "write" the replies; returns the
        /// bytes read.
        fn step(&mut self, engine: &Engine, wire: &[u8], read: usize) -> usize {
            let needed = self.parser.needed_bytes(self.input.len());
            make_room(&mut self.input, &mut self.input_grown, needed);
            let room = self.input.capacity() - self.input.len();
            let n = room.min(read).min(wire.len());
            self.input.extend_from_slice(&wire[..n]);
            while let Some(args) = self.parser.next(&mut self.input).unwrap() {
                answer(engine, &mut self.client, args, &mut self.output, &mut self.large);
                self.commands += 1;
                if self.output.len() >= FLUSH_AT
                    || self.large.bytes() >= FLUSH_LARGE_AT
                    || self.large.len() >= FLUSH_LARGE_CHUNKS
                {
                    clear_output(&mut self.output);
                    self.large.clear();
                }
            }
            clear_output(&mut self.output);
            self.large.clear();
            shrink_input(&mut self.input, &mut self.input_grown);
            n
        }

        fn feed(&mut self, engine: &Engine, wire: &[u8], read: usize) {
            let mut fed = 0;
            while fed < wire.len() {
                fed += self.step(engine, &wire[fed..], read);
            }
        }
    }

    /// Feed `wire` through a connection's buffers as [`handle`] does, in
    /// reads of at most `read` bytes, and return the allocations made after
    /// the first `warm_up` bytes and the commands run meanwhile.
    fn serve_bytes(engine: &Engine, wire: &[u8], read: usize, warm_up: usize) -> (usize, usize) {
        // A command the scheduler kept waiting for ten milliseconds is a
        // slow one, and logging it allocates: that is not what is measured.
        engine.diagnostics().set(diagnostics::Setting::slower_than(-1));
        let mut connection = Connection::new();
        connection.feed(engine, &wire[..warm_up], read);
        let warm = connection.commands;
        let allocations = allocations_during(|| connection.feed(engine, &wire[warm_up..], read));
        (allocations, connection.commands - warm)
    }

    #[test]
    fn buffers_shrink_after_a_large_command() {
        let engine = Engine::new(Store::new(4));
        let large = "x".repeat(4 << 20);
        let mut connection = Connection::new();
        let mut wire = command(&["SET", "big", &large]);
        // A large reply, then small commands; the last one is split
        // across reads so that a partial command is carried over.
        wire.extend(command(&["GET", "big"]));
        wire.extend(command(&["GET", "missing"]).repeat(100));
        connection.feed(&engine, &wire, READ_BUFFER);
        assert!(connection.input.capacity() <= READ_BUFFER, "{}", connection.input.capacity());
        assert!(connection.output.capacity() <= WRITE_BUFFER, "{}", connection.output.capacity());
        // A large command followed in the same read by part of another.
        let mut wire = command(&["SET", "big", &large]);
        let small = command(&["SET", "k", "v"]);
        wire.extend(&small[..5]);
        connection.feed(&engine, &wire, READ_BUFFER);
        assert!(connection.input.capacity() <= READ_BUFFER, "{}", connection.input.capacity());
        connection.feed(&engine, &small[5..], READ_BUFFER);
        assert_eq!(connection.commands, 104);
        let get = [Bytes::from("GET"), Bytes::from("k")];
        assert_eq!(engine.execute_at(&get, 1_000_000), Resp::Bulk(Bytes::from("v")));
    }

    #[test]
    fn pipelined_replies_keep_their_buffer() {
        // Replies much larger than their commands fill the reply buffer to
        // FLUSH_AT within one read, over and over: that growth is ordinary
        // and the buffer is kept, not replaced after every write.
        let engine = Engine::new(Store::new(4));
        let mut push = vec!["RPUSH", "l"];
        let element = "e".repeat(10);
        push.extend(std::iter::repeat_n(element.as_str(), 100));
        let push: Vec<Bytes> =
            push.iter().map(|part| Bytes::copy_from_slice(part.as_bytes())).collect();
        engine.execute_at(&push, 1_000_000);
        let wire = command(&["LRANGE", "l", "0", "-1"]).repeat(10_000);
        let mut connection = Connection::new();
        connection.feed(&engine, &wire, READ_BUFFER);
        let capacity = connection.output.capacity();
        assert!(capacity > FLUSH_AT, "{capacity}");
        assert!(capacity <= MAX_IDLE_WRITE_BUFFER, "{capacity}");
    }

    #[test]
    fn read_buffer_is_reused_when_nothing_keeps_it() {
        let engine = Engine::new(Store::new(4));
        engine.execute_at(&[Bytes::from("SET"), Bytes::from("k"), Bytes::from("v")], 1_000_000);
        // SET over a same-length value and GET of a missing key allocate
        // nothing themselves, so any allocation here is the buffer's.
        let mut batch = command(&["SET", "k", "w"]);
        batch.extend(command(&["GET", "missing"]));
        let wire = batch.repeat(1 << 20 >> 5);
        // Odd-sized reads split commands across reads.
        for read in [1000, 4093, READ_BUFFER] {
            let (allocations, _) = serve_bytes(&engine, &wire, read, 64 * 1024);
            assert_eq!(allocations, 0, "{allocations} allocations with {read}-byte reads");
        }
    }

    use bytes::Bytes;

    /// Allocations per command made running `parts` as the server does
    /// (parse, execute, encode the reply), once warm.
    fn allocations_per_command(engine: &Engine, parts: &[&str]) -> f64 {
        let wire = command(parts).repeat(10_000);
        let (allocations, commands) = serve_bytes(engine, &wire, READ_BUFFER, 64 * 1024);
        assert!(commands > 1000, "only {commands} commands measured");
        allocations as f64 / commands as f64
    }

    #[test]
    fn get_and_set_allocations() {
        let engine = Engine::new(Store::new(4));
        engine.execute_at(&[Bytes::from("SET"), Bytes::from("k"), Bytes::from("v")], 1_000_000);
        let big = "x".repeat(16 * 1024);
        engine.execute_at(&[Bytes::from("SET"), Bytes::from("big"), Bytes::from(big)], 1_000_000);
        assert_eq!(allocations_per_command(&engine, &["SET", "k", "w"]), 0.0);
        assert_eq!(allocations_per_command(&engine, &["GET", "missing"]), 0.0);
        // Direct-write GET encodes straight from the shard into the reply
        // buffer with zero heap allocations per hit (both small and 16 KB).
        assert_eq!(allocations_per_command(&engine, &["GET", "k"]), 0.0);
        assert_eq!(allocations_per_command(&engine, &["GET", "big"]), 0.0);
    }

    #[test]
    fn direct_get_preserves_all_invariants() {
        let engine = Engine::new(Store::new(4));
        let mut client = Client::new();

        // Empty, small, and 16 KB binary values (with NUL and CRLF).
        let mut binary_16k = vec![0u8; 16 * 1024];
        for (i, b) in binary_16k.iter_mut().enumerate() {
            *b = (i % 251) as u8;
        }
        binary_16k[10] = 0;
        binary_16k[11] = b'\r';
        binary_16k[12] = b'\n';
        assert_eq!(
            engine.execute_at(
                &[Bytes::from_static(b"SET"), Bytes::from_static(b"empty"), Bytes::new()],
                crate::store::now_ms(),
            ),
            Resp::ok()
        );
        assert_eq!(send(&engine, &mut client, "SET k hello"), Resp::ok());
        assert_eq!(
            engine.execute_at(
                &[
                    Bytes::from_static(b"SET"),
                    Bytes::from_static(b"bin16k"),
                    Bytes::from(binary_16k.clone()),
                ],
                crate::store::now_ms(),
            ),
            Resp::ok()
        );
        assert_eq!(send(&engine, &mut client, "RPUSH list a"), Resp::Integer(1));

        // RESP2 wire encoding: empty, small, 16 KB binary, miss, WRONGTYPE.
        assert_eq!(wire(&engine, &mut client, "GET empty"), "$0  ");
        assert_eq!(wire(&engine, &mut client, "GET k"), "$5 hello ");
        assert_eq!(wire(&engine, &mut client, "GET missing"), "$-1 ");
        assert_eq!(
            wire(&engine, &mut client, "GET list"),
            "-WRONGTYPE Operation against a key holding the wrong kind of value "
        );
        {
            let mut out = BytesMut::new();
            let mut large = LargeOut::new();
            let args = [Bytes::from_static(b"GET"), Bytes::from_static(b"bin16k")];
            let (_, next) = answer(&engine, &mut client, &args, &mut out, &mut large);
            assert_eq!(next, Next::Go);
            assert_eq!(large.len(), 1);
            assert_eq!(large.bytes(), binary_16k.len());
            let mut expected = Vec::new();
            expected.extend_from_slice(b"$16384\r\n");
            expected.extend_from_slice(&binary_16k);
            expected.extend_from_slice(b"\r\n");
            assert_eq!(flatten_vectored(&out, &large), expected);
        }

        // Case-insensitive GET and wrong arity (falls back to normal error).
        assert_eq!(wire(&engine, &mut client, "get k"), "$5 hello ");
        assert_eq!(
            send(&engine, &mut client, "GET"),
            Resp::error("ERR wrong number of arguments for 'get' command")
        );
        assert_eq!(
            send(&engine, &mut client, "GET a b"),
            Resp::error("ERR wrong number of arguments for 'get' command")
        );

        // INFO keyspace_hits / keyspace_misses:
        // Hits so far: empty, k, list (WRONGTYPE), bin16k, get k = 5
        // Misses so far: missing = 1
        let tally = engine.store().tally();
        assert_eq!(tally.hits, 5);
        assert_eq!(tally.misses, 1);

        // RESP3 encoding (`_\r\n` for null) and zero allocations on RESP3 hit.
        let mut resp3 = peer_of(&client);
        wire(&engine, &mut resp3, "HELLO 3");
        assert_eq!(wire(&engine, &mut resp3, "GET k"), "$5 hello ");
        assert_eq!(wire(&engine, &mut resp3, "GET missing"), "_ ");
        assert_eq!(
            wire(&engine, &mut resp3, "GET list"),
            "-WRONGTYPE Operation against a key holding the wrong kind of value "
        );
        {
            let get_big = [Bytes::from_static(b"GET"), Bytes::from_static(b"bin16k")];
            let mut out = BytesMut::with_capacity(64);
            let mut large = LargeOut::new();
            // Warm up latency histogram / seen cache / large vec on this thread.
            answer(&engine, &mut resp3, &get_big, &mut out, &mut large);
            out.clear();
            large.clear();
            let allocs = crate::resp::alloc_probe::allocations_during(|| {
                answer(&engine, &mut resp3, &get_big, &mut out, &mut large);
            });
            assert_eq!(allocs, 0, "RESP3 direct GET should allocate 0 times");
            assert_eq!(out.len() + large.bytes(), "$16384\r\n".len() + binary_16k.len() + 2);
        }

        // Database selection (`SELECT 2`).
        assert_eq!(send(&engine, &mut client, "SELECT 2"), Resp::ok());
        assert_eq!(wire(&engine, &mut client, "GET k"), "$-1 ");
        assert_eq!(send(&engine, &mut client, "SET k db2val"), Resp::ok());
        assert_eq!(wire(&engine, &mut client, "GET k"), "$6 db2val ");
        assert_eq!(send(&engine, &mut client, "SELECT 0"), Resp::ok());
        assert_eq!(wire(&engine, &mut client, "GET k"), "$5 hello ");

        // MULTI / EXEC queueing still queues GET.
        assert_eq!(send(&engine, &mut client, "MULTI"), Resp::ok());
        assert_eq!(send(&engine, &mut client, "GET k"), queued());
        assert_eq!(send(&engine, &mut client, "GET missing"), queued());
        assert_eq!(
            send(&engine, &mut client, "EXEC"),
            Resp::Array(vec![Resp::bulk("hello"), Resp::Null])
        );

        // CLIENT REPLY OFF and SKIP suppress direct GET replies while still
        // counting hits and advancing SKIP.
        let hits_before = engine.store().tally().hits;
        assert_eq!(wire(&engine, &mut client, "CLIENT REPLY OFF"), "");
        assert_eq!(wire(&engine, &mut client, "GET k"), "");
        assert_eq!(engine.store().tally().hits, hits_before + 1);
        assert_eq!(wire(&engine, &mut client, "CLIENT REPLY ON"), "+OK ");
        assert_eq!(wire(&engine, &mut client, "CLIENT REPLY SKIP"), "");
        assert_eq!(wire(&engine, &mut client, "GET k"), "");
        assert_eq!(wire(&engine, &mut client, "GET k"), "$5 hello ");

        // MONITOR and SLOWLOG observe direct GET (and WRONGTYPE GET).
        assert_eq!(send(&engine, &mut client, "CONFIG SET slowlog-log-slower-than 0"), Resp::ok());
        assert_eq!(send(&engine, &mut client, "SLOWLOG RESET"), Resp::ok());
        let mut mon = peer_of(&client);
        assert_eq!(send(&engine, &mut mon, "MONITOR"), Resp::ok());
        assert_eq!(wire(&engine, &mut client, "GET k"), "$5 hello ");
        assert_eq!(
            wire(&engine, &mut client, "GET list"),
            "-WRONGTYPE Operation against a key holding the wrong kind of value "
        );
        let mon_out = wire(&engine, &mut mon, "PING");
        assert!(mon_out.contains("\"GET\" \"k\""), "monitor missed GET k: {mon_out}");
        assert!(mon_out.contains("\"GET\" \"list\""), "monitor missed WRONGTYPE GET: {mon_out}");
        drop(mon);
        let Resp::Array(entries) = send(&engine, &mut client, "SLOWLOG GET 10") else {
            panic!("expected slowlog array");
        };
        assert!(
            entries.iter().any(|entry| matches!(
                entry,
                Resp::Array(fields) if matches!(
                    fields.get(3),
                    Some(Resp::Array(cmd)) if cmd == &[Resp::bulk("GET"), Resp::bulk("k")]
                )
            )),
            "slowlog missed GET k: {entries:?}"
        );

        // CLIENT TRACKING invalidation registration (normal & OPTIN).
        let mut tracker = peer_of(&client);
        wire(&engine, &mut tracker, "HELLO 3");
        wire(&engine, &mut tracker, "CLIENT TRACKING ON");
        assert_eq!(wire(&engine, &mut tracker, "GET k"), "$5 hello ");
        assert_eq!(send(&engine, &mut client, "SET k updated"), Resp::ok());
        assert_eq!(
            wire(&engine, &mut tracker, "PING"),
            ">2 $10 invalidate *1 $1 k +PONG "
        );

        // CLIENT TRACKING OPTIN + CLIENT CACHING YES.
        let mut optin = peer_of(&client);
        wire(&engine, &mut optin, "HELLO 3");
        wire(&engine, &mut optin, "CLIENT TRACKING ON OPTIN");
        assert_eq!(wire(&engine, &mut optin, "GET k"), "$7 updated ");
        assert_eq!(send(&engine, &mut client, "SET k v2"), Resp::ok());
        // Not cached without CLIENT CACHING YES.
        assert_eq!(wire(&engine, &mut optin, "PING"), "+PONG ");
        assert_eq!(wire(&engine, &mut optin, "CLIENT CACHING YES"), "+OK ");
        assert_eq!(wire(&engine, &mut optin, "GET k"), "$2 v2 ");
        assert_eq!(send(&engine, &mut client, "SET k v3"), Resp::ok());
        assert_eq!(
            wire(&engine, &mut optin, "PING"),
            ">2 $10 invalidate *1 $1 k +PONG "
        );

        // ACL checks: allowed key succeeds, denied key fails with NOPERM.
        assert_eq!(
            send(&engine, &mut client, "ACL SETUSER reader on >pw ~allowed:* +get"),
            Resp::ok()
        );
        assert_eq!(send(&engine, &mut client, "SET allowed:1 okval"), Resp::ok());
        assert_eq!(send(&engine, &mut client, "SET secret:1 nope"), Resp::ok());
        let mut restricted = peer_of(&client);
        assert_eq!(send(&engine, &mut restricted, "AUTH reader pw"), Resp::ok());
        assert_eq!(wire(&engine, &mut restricted, "GET allowed:1"), "$5 okval ");
        assert!(
            wire(&engine, &mut restricted, "GET secret:1").starts_with("-NOPERM "),
            "ACL should block GET on unpermitted key"
        );
    }

    #[test]
    fn direct_get_of_expired_key_journals_delete_and_returns_ticket() {
        let dir = std::env::temp_dir().join(format!(
            "cachyon-direct-get-wal-{}-{}",
            std::process::id(),
            rand::random::<u64>()
        ));
        std::fs::create_dir_all(&dir).unwrap();
        struct Cleanup(std::path::PathBuf);
        impl Drop for Cleanup {
            fn drop(&mut self) {
                let _ = std::fs::remove_dir_all(&self.0);
            }
        }
        let _cleanup = Cleanup(dir.clone());

        let mut engine = Engine::new(Store::new(4));
        let (journal, _) = crate::journal::Journal::open(
            &engine,
            &dir,
            crate::persist::FsyncPolicy::Always,
            0,
        )
        .unwrap();
        engine.set_journal(Arc::clone(&journal));

        // Store a key that expires in the past relative to wall-clock `now_ms()`.
        let past = crate::store::now_ms().saturating_sub(1_000);
        engine.execute_at(
            &[
                Bytes::from_static(b"SET"),
                Bytes::from_static(b"exp"),
                Bytes::from_static(b"stale"),
                Bytes::from_static(b"PXAT"),
                Bytes::from(past.to_string()),
            ],
            past.saturating_sub(1_000),
        );

        let mut client = Client::new();
        let mut out = BytesMut::new();
        let mut large = LargeOut::new();
        let args = [Bytes::from_static(b"GET"), Bytes::from_static(b"exp")];
        let (ticket, next) = answer(&engine, &mut client, &args, &mut out, &mut large);
        assert_eq!(next, Next::Go);
        assert_eq!(&out[..], b"$-1\r\n");
        let ticket = ticket.expect("lazy expiry on direct GET must return a WAL ticket");
        journal.wait_blocking(ticket);
        drop(journal);
        drop(engine);

        // Replay must see `exp` as deleted (even at replay time 0).
        let recovered = Engine::new(Store::new(4));
        let (_j2, _) = crate::journal::Journal::open(
            &recovered,
            &dir,
            crate::persist::FsyncPolicy::Always,
            0,
        )
        .unwrap();
        assert_eq!(
            recovered.execute_at(&[Bytes::from_static(b"GET"), Bytes::from_static(b"exp")], 0),
            Resp::Null
        );
    }

    // ------------------------------------------------- connection commands

    /// Run a command as [`handle`] does, from a whitespace-separated line.
    fn connection(client: &mut Client, line: &str) -> Option<Resp> {
        let parts: Vec<&[u8]> = line.split_whitespace().map(str::as_bytes).collect();
        connection_raw(client, &parts)
    }

    /// Run a command as [`handle`] does, from arguments given as they are (for
    /// NULs and spaces, which a line cannot show).
    fn connection_raw(client: &mut Client, parts: &[&[u8]]) -> Option<Resp> {
        let args: Vec<Bytes> = parts.iter().map(|part| Bytes::copy_from_slice(part)).collect();
        // As a RESP2 connection is sent it: see `wire` for the bytes.
        let engine = Engine::new(Store::new(4));
        connection_command(&engine, client, &args).map(|mut reply| {
            reply.make_resp2();
            reply
        })
    }

    /// A flat array reply, as CONFIG GET sends one.
    fn pairs(items: &[&str]) -> Option<Resp> {
        let items = items.iter().map(|item| Resp::Bulk(Bytes::copy_from_slice(item.as_bytes())));
        Some(Resp::Array(items.collect()))
    }

    #[test]
    fn hello_describes_the_connection_and_the_server() {
        let mut client = Client::new();
        let Some(Resp::Array(fields)) = connection(&mut client, "HELLO 2") else {
            panic!("HELLO did not return an array");
        };
        let mut fields = fields.into_iter();
        let mut pairs = Vec::new();
        while let (Some(Resp::Bulk(name)), Some(value)) = (fields.next(), fields.next()) {
            pairs.push((String::from_utf8(name.to_vec()).unwrap(), value));
        }
        let expected = vec![
            ("server".to_string(), Resp::bulk("redis")),
            ("version".to_string(), Resp::bulk(REDIS_VERSION)),
            ("proto".to_string(), Resp::Integer(2)),
            ("id".to_string(), Resp::Integer(client.id())),
            ("mode".to_string(), Resp::bulk("standalone")),
            ("role".to_string(), Resp::bulk("master")),
            ("modules".to_string(), Resp::Array(Vec::new())),
        ];
        assert_eq!(pairs, expected);
        // HELLO with no protocol keeps the one the connection speaks, and an
        // id of its own for each connection.
        let mut other = Client::new();
        let Some(Resp::Array(fields)) = connection(&mut other, "HELLO") else {
            panic!("HELLO did not return an array");
        };
        assert_eq!(fields.len(), 14);
        assert_eq!(fields[3], Resp::bulk(REDIS_VERSION));
        assert_eq!(fields[5], Resp::Integer(2));
        assert_eq!(fields[7], Resp::Integer(other.id()));
        assert_ne!(other.id(), client.id());
        assert_eq!(connection(&mut client, "CLIENT ID"), Some(Resp::Integer(client.id())));
        // HELLO's version must be the one INFO reports: clients compare them.
        let engine = Engine::new(Store::new(1));
        let info = engine.execute_at(&[Bytes::from("INFO"), Bytes::from("server")], 0);
        let Resp::Bulk(info) = info else { panic!("INFO did not return a bulk string") };
        let info = String::from_utf8(info.to_vec()).unwrap();
        assert!(info.contains(&format!("redis_version:{REDIS_VERSION}")), "{info}");
    }

    #[test]
    fn hello_refuses_the_protocols_it_does_not_speak() {
        let mut client = Client::new();
        for line in ["HELLO 1", "HELLO 0", "HELLO -1", "HELLO 4", "hello 255"] {
            assert_eq!(
                connection(&mut client, line),
                Some(Resp::error("NOPROTO unsupported protocol version")),
                "{line}"
            );
        }
        for line in ["HELLO abc", "HELLO 1.5", "HELLO 2.0", "HELLO +2", "HELLO 02"] {
            assert_eq!(
                connection(&mut client, line),
                Some(Resp::error("ERR Protocol version is not an integer or out of range")),
                "{line}"
            );
        }
        assert_eq!(
            connection_raw(&mut client, &[b"HELLO", b""]),
            Some(Resp::error("ERR Protocol version is not an integer or out of range"))
        );
    }

    #[test]
    fn hello_refuses_options_it_cannot_read() {
        let mut client = Client::new();
        // Each is reported as the client spelled it.
        for (line, option) in [
            ("HELLO 2 extra", "extra"),
            ("HELLO 2 BOGUS", "BOGUS"),
            ("HELLO 2 SETNAME", "SETNAME"),
            ("HELLO 2 setname", "setname"),
            ("HELLO 2 SETNAME a b", "b"),
            ("HELLO 2 AUTH", "AUTH"),
            ("HELLO 2 AUTH default", "AUTH"),
            ("HELLO 2 AUTH default secret extra", "extra"),
        ] {
            let expected = Resp::error(format!("ERR Syntax error in HELLO option '{option}'"));
            assert_eq!(connection(&mut client, line), Some(expected), "{line}");
        }
        // The version is checked before any option.
        assert_eq!(
            connection(&mut client, "HELLO abc BOGUS"),
            Some(Resp::error("ERR Protocol version is not an integer or out of range"))
        );
    }

    #[test]
    fn hello_applies_its_options_only_when_it_succeeds() {
        let mut client = Client::new();
        assert!(matches!(
            connection(&mut client, "HELLO 2 SETNAME conn AUTH default secret"),
            Some(Resp::Array(_))
        ));
        assert_eq!(connection(&mut client, "CLIENT GETNAME"), Some(Resp::bulk("conn")));
        // A failed AUTH leaves the name alone, whichever order they came in.
        let wrongpass = Some(Resp::error(
            "WRONGPASS invalid username-password pair or user is disabled.",
        ));
        for line in [
            "HELLO 2 SETNAME other AUTH nope secret",
            "HELLO 2 AUTH nope secret SETNAME other",
        ] {
            assert_eq!(connection(&mut client, line), wrongpass.clone(), "{line}");
            assert_eq!(connection(&mut client, "CLIENT GETNAME"), Some(Resp::bulk("conn")));
        }
        // A name that is refused is reported before a password is checked, and
        // an unreadable option ends the walk before anything is applied.
        assert_eq!(
            connection_raw(&mut client, &[b"HELLO", b"2", b"SETNAME", b"a b"]),
            Some(Resp::error(
                "ERR Client names cannot contain spaces, newlines or special characters."
            ))
        );
        assert_eq!(
            connection(&mut client, "HELLO 2 SETNAME fresh BOGUS"),
            Some(Resp::error("ERR Syntax error in HELLO option 'BOGUS'"))
        );
        assert_eq!(connection(&mut client, "CLIENT GETNAME"), Some(Resp::bulk("conn")));
        // A repeated option is accepted and the last one wins.
        assert!(matches!(
            connection(&mut client, "HELLO 2 SETNAME a SETNAME b"),
            Some(Resp::Array(_))
        ));
        assert_eq!(connection(&mut client, "CLIENT GETNAME"), Some(Resp::bulk("b")));
        // An empty name clears it.
        assert!(matches!(
            connection_raw(&mut client, &[b"HELLO", b"2", b"SETNAME", b""]),
            Some(Resp::Array(_))
        ));
        assert_eq!(connection(&mut client, "CLIENT GETNAME"), Some(Resp::Null));
    }

    #[test]
    fn auth_rules() {
        let mut client = Client::new();
        assert_eq!(
            connection(&mut client, "AUTH"),
            Some(Resp::error("ERR wrong number of arguments for 'auth' command"))
        );
        assert_eq!(
            connection(&mut client, "AUTH secret"),
            Some(Resp::error(
                "ERR AUTH <password> called without any password configured for the default user. \
                 Are you sure your configuration is correct?"
            ))
        );
        assert_eq!(connection(&mut client, "AUTH default secret"), Some(Resp::ok()));
        assert_eq!(connection_raw(&mut client, &[b"AUTH", b"default", b""]), Some(Resp::ok()));
        // The user name is compared exactly: neither its case nor a NUL in it
        // is forgiven, as Redis compares an ACL user name.
        for user in [&b"DEFAULT"[..], b"Default", b"default\0x", b"default ", b"" ] {
            assert_eq!(
                connection_raw(&mut client, &[b"AUTH", user, b"secret"]),
                Some(Resp::error(
                    "WRONGPASS invalid username-password pair or user is disabled."
                )),
                "{user:?}"
            );
        }
        assert_eq!(
            connection(&mut client, "auth default secret extra"),
            Some(Resp::error("ERR syntax error"))
        );
    }

    #[test]
    fn client_name_is_remembered() {
        let mut client = Client::new();
        assert_eq!(connection(&mut client, "CLIENT GETNAME"), Some(Resp::Null));
        assert_eq!(connection(&mut client, "CLIENT SETNAME conn-1"), Some(Resp::ok()));
        assert_eq!(connection(&mut client, "client setname conn-2"), Some(Resp::ok()));
        assert_eq!(connection(&mut client, "CLIENT GETNAME"), Some(Resp::bulk("conn-2")));
        // The whole argument is kept, NULs included; only what is before the
        // first NUL is checked.
        assert_eq!(
            connection_raw(&mut client, &[b"CLIENT", b"SETNAME", b"a\0b"]),
            Some(Resp::ok())
        );
        assert_eq!(
            connection_raw(&mut client, &[b"CLIENT", b"GETNAME"]),
            Some(Resp::Bulk(Bytes::from_static(b"a\0b")))
        );
        assert_eq!(
            connection_raw(&mut client, &[b"CLIENT", b"SETNAME", b"ok\0 with space"]),
            Some(Resp::ok())
        );
        // An empty name clears it; a name that is not printable ASCII with no
        // spaces is refused and the old name stays.
        assert_eq!(connection_raw(&mut client, &[b"CLIENT", b"SETNAME", b""]), Some(Resp::ok()));
        assert_eq!(connection(&mut client, "CLIENT GETNAME"), Some(Resp::Null));
        connection(&mut client, "CLIENT SETNAME keep");
        for name in [&b"a b"[..], b"a\nb", b"\x7f", "caf\u{e9}".as_bytes()] {
            assert_eq!(
                connection_raw(&mut client, &[b"CLIENT", b"SETNAME", name]),
                Some(Resp::error(
                    "ERR Client names cannot contain spaces, newlines or special characters."
                )),
                "{name:?}"
            );
        }
        assert_eq!(connection(&mut client, "CLIENT GETNAME"), Some(Resp::bulk("keep")));
    }

    #[test]
    fn client_library_info_is_kept_until_reset_clears_the_name() {
        let mut client = Client::new();
        assert_eq!(connection(&mut client, "CLIENT SETINFO lib-name redis-py"), Some(Resp::ok()));
        assert_eq!(connection(&mut client, "CLIENT SETINFO LIB-VER 5.0.1"), Some(Resp::ok()));
        assert_eq!(client.lib_name.as_deref(), Some(&b"redis-py"[..]));
        assert_eq!(client.lib_ver.as_deref(), Some(&b"5.0.1"[..]));
        // Redis keeps the value as a C string.
        assert_eq!(
            connection_raw(&mut client, &[b"CLIENT", b"SETINFO", b"lib-name", b"f\0o"]),
            Some(Resp::ok())
        );
        assert_eq!(client.lib_name.as_deref(), Some(&b"f"[..]));
        assert_eq!(
            connection(&mut client, "CLIENT SETINFO bogus x"),
            Some(Resp::error("ERR Unrecognized option 'bogus'"))
        );
        assert_eq!(
            connection_raw(&mut client, &[b"CLIENT", b"SETINFO", b"lib-ver", b"a b"]),
            Some(Resp::error(
                "ERR lib-ver cannot contain spaces, newlines or special characters."
            ))
        );
        // RESET forgets the name and keeps the library info, as Redis does.
        connection(&mut client, "CLIENT SETNAME conn");
        assert_eq!(connection(&mut client, "RESET"), Some(Resp::simple("RESET")));
        assert_eq!(connection(&mut client, "CLIENT GETNAME"), Some(Resp::Null));
        assert_eq!(client.lib_name.as_deref(), Some(&b"f"[..]));
        assert_eq!(client.lib_ver.as_deref(), Some(&b"5.0.1"[..]));
        assert_eq!(
            connection(&mut client, "RESET extra"),
            Some(Resp::error("ERR wrong number of arguments for 'reset' command"))
        );
    }

    #[test]
    fn client_errors() {
        let mut client = Client::new();
        assert_eq!(
            connection(&mut client, "CLIENT"),
            Some(Resp::error("ERR wrong number of arguments for 'client' command"))
        );
        for (line, name) in [
            ("CLIENT SETNAME", "client|setname"),
            ("CLIENT SETNAME a b", "client|setname"),
            ("CLIENT GETNAME x", "client|getname"),
            ("CLIENT ID x", "client|id"),
            ("CLIENT SETINFO lib-name", "client|setinfo"),
            ("CLIENT SETINFO", "client|setinfo"),
        ] {
            let expected = Resp::error(format!("ERR wrong number of arguments for '{name}' command"));
            assert_eq!(connection(&mut client, line), Some(expected), "{line}");
        }
        assert_eq!(
            connection(&mut client, "CLIENT BOGUS"),
            Some(Resp::error("ERR unknown subcommand 'BOGUS'. Try CLIENT HELP."))
        );
        assert_eq!(
            connection_raw(&mut client, &[b"CLIENT", b"SETNAME\0x", b"foo"]),
            Some(Resp::error("ERR unknown subcommand 'SETNAME'. Try CLIENT HELP."))
        );
    }

    // --------------------------------------------------------- transactions

    /// Run a command as [`handle`] does, transactions included.
    fn send(engine: &Engine, client: &mut Client, line: &str) -> Resp {
        let args: Vec<Bytes> =
            line.split_whitespace().map(|part| Bytes::copy_from_slice(part.as_bytes())).collect();
        // As a RESP2 connection is sent it: see `wire` for the bytes.
        let mut reply = run_command(engine, client, &args).0;
        reply.make_resp2();
        reply
    }

    fn flatten_vectored(out: &[u8], large: &LargeOut) -> Vec<u8> {
        let mut flat = Vec::with_capacity(out.len() + large.bytes());
        let chunks = large.chunks();
        for idx in 0..(chunks.len() * 2 + 1) {
            flat.extend_from_slice(vectored_segment(out, chunks, idx));
        }
        flat
    }

    /// Run a command as [`handle`] does and return what the connection is
    /// sent for it, with a space for each CRLF.
    fn wire(engine: &Engine, client: &mut Client, line: &str) -> String {
        let args: Vec<Bytes> =
            line.split_whitespace().map(|part| Bytes::copy_from_slice(part.as_bytes())).collect();
        let mut output = BytesMut::new();
        let mut large = LargeOut::new();
        answer(engine, client, &args, &mut output, &mut large);
        let flat = flatten_vectored(&output, &large);
        String::from_utf8_lossy(&flat).replace("\r\n", " ")
    }

    fn queued() -> Resp {
        Resp::simple("QUEUED")
    }

    /// Keys watched in the whole store, whatever database they are in.
    fn watched(engine: &Engine) -> usize {
        (0..crate::store::DATABASES as u32)
            .map(|db| {
                let store = engine.database(db);
                (0..store.shard_count()).map(|index| store.lock_shard(index).watched_len()).sum::<usize>()
            })
            .sum()
    }

    // ------------------------------------------------------------ databases

    #[test]
    fn select_changes_the_database_of_the_connection_alone() {
        let engine = Engine::new(Store::new(4));
        let mut client = Client::new();
        let mut other = Client::new();
        assert_eq!(send(&engine, &mut client, "SET k zero"), Resp::ok());
        assert_eq!(send(&engine, &mut client, "SELECT 1"), Resp::ok());
        assert_eq!(client.db, 1);
        assert_eq!(client.status().db, 1);
        assert_eq!(send(&engine, &mut client, "GET k"), Resp::Null);
        assert_eq!(send(&engine, &mut client, "DBSIZE"), Resp::Integer(0));
        assert_eq!(send(&engine, &mut client, "SET k one"), Resp::ok());
        assert_eq!(send(&engine, &mut other, "GET k"), Resp::bulk("zero"));
        assert_eq!(other.db, 0);
        // An index that is refused leaves the connection where it was.
        for (index, error) in [
            ("16", "ERR DB index is out of range"),
            ("-1", "ERR DB index is out of range"),
            ("abc", "ERR value is not an integer or out of range"),
            ("2147483648", "ERR value is out of range, value must between -2147483648 and 2147483647"),
        ] {
            assert_eq!(send(&engine, &mut client, &format!("SELECT {index}")), Resp::error(error));
            assert_eq!(client.db, 1, "{index}");
        }
        assert_eq!(
            send(&engine, &mut client, "SELECT"),
            Resp::error("ERR wrong number of arguments for 'select' command")
        );
        assert_eq!(send(&engine, &mut client, "GET k"), Resp::bulk("one"));
        // HELLO keeps the database; RESET goes back to database 0.
        assert!(matches!(send(&engine, &mut client, "HELLO 3"), Resp::Array(_) | Resp::Map(_)));
        assert_eq!(client.db, 1);
        assert_eq!(send(&engine, &mut client, "SELECT 15"), Resp::ok());
        assert_eq!(send(&engine, &mut client, "RESET"), Resp::simple("RESET"));
        assert_eq!(client.db, 0);
        assert_eq!(client.status().db, 0);
        assert_eq!(send(&engine, &mut client, "GET k"), Resp::bulk("zero"));
        // A command that takes its database from the connection.
        assert_eq!(send(&engine, &mut client, "SELECT 1"), Resp::ok());
        assert_eq!(send(&engine, &mut client, "MOVE k 1"), Resp::error("ERR source and destination objects are the same"));
        assert_eq!(send(&engine, &mut client, "MOVE k 0"), Resp::Integer(0));
        assert_eq!(send(&engine, &mut client, "COPY k k2 DB 0"), Resp::Integer(1));
        assert_eq!(send(&engine, &mut other, "GET k2"), Resp::bulk("one"));
        assert_eq!(send(&engine, &mut client, "FLUSHDB"), Resp::ok());
        assert_eq!(send(&engine, &mut other, "DBSIZE"), Resp::Integer(2));
        assert_eq!(send(&engine, &mut client, "FLUSHALL"), Resp::ok());
        assert_eq!(send(&engine, &mut other, "DBSIZE"), Resp::Integer(0));
    }

    #[test]
    fn select_in_a_transaction_moves_the_commands_after_it() {
        let engine = Engine::new(Store::new(4));
        let mut client = Client::new();
        send(&engine, &mut client, "SET k zero");
        send(&engine, &mut client, "MULTI");
        for line in ["SELECT 1", "SET k one", "GET k", "SELECT 16", "GET k", "SELECT 2", "DBSIZE"] {
            assert_eq!(send(&engine, &mut client, line), queued(), "{line}");
        }
        // Queued, not run.
        assert_eq!(client.db, 0);
        assert_eq!(send(&engine, &mut client, "EXEC"), Resp::Array(vec![
            Resp::ok(),
            Resp::ok(),
            Resp::bulk("one"),
            Resp::error("ERR DB index is out of range"),
            Resp::bulk("one"),
            Resp::ok(),
            Resp::Integer(0),
        ]));
        // The connection is left where the transaction took it.
        assert_eq!(client.db, 2);
        assert_eq!(client.status().db, 2);
        assert_eq!(send(&engine, &mut client, "SELECT 0"), Resp::ok());
        assert_eq!(send(&engine, &mut client, "GET k"), Resp::bulk("zero"));

        // A transaction that does not run selects nothing: discarded,
        // refused at queue time, or aborted by a watch.
        send(&engine, &mut client, "MULTI");
        send(&engine, &mut client, "SELECT 3");
        assert_eq!(send(&engine, &mut client, "DISCARD"), Resp::ok());
        assert_eq!(client.db, 0);
        send(&engine, &mut client, "MULTI");
        send(&engine, &mut client, "SELECT 3");
        send(&engine, &mut client, "NOSUCHCOMMAND");
        assert_eq!(send(&engine, &mut client, "EXEC"), Resp::error(EXEC_ABORT));
        assert_eq!(client.db, 0);
        let mut other = Client::new();
        send(&engine, &mut client, "WATCH k");
        send(&engine, &mut other, "SET k changed");
        send(&engine, &mut client, "MULTI");
        send(&engine, &mut client, "SELECT 3");
        send(&engine, &mut client, "SET k three");
        assert_eq!(send(&engine, &mut client, "EXEC"), Resp::NullArray);
        assert_eq!(client.db, 0);
        assert_eq!(send(&engine, &mut client, "SELECT 3"), Resp::ok());
        assert_eq!(send(&engine, &mut client, "DBSIZE"), Resp::Integer(0));
        assert_eq!(watched(&engine), 0);
    }

    /// Whether a transaction of `client` that watches as `watch` says, with
    /// `between` sent by another connection (in database 0 unless it
    /// selects) before `EXEC`, runs.
    fn survives(engine: &Engine, watch: &[&str], between: &[&str]) -> bool {
        let mut client = Client::new();
        let mut other = Client::new();
        for line in watch {
            assert_eq!(send(engine, &mut client, line), Resp::ok(), "{line}");
        }
        for line in between {
            assert!(!matches!(send(engine, &mut other, line), Resp::Error(_)), "{line}");
        }
        send(engine, &mut client, "MULTI");
        send(engine, &mut client, "PING");
        let reply = send(engine, &mut client, "EXEC");
        assert_eq!(watched(engine), 0, "{watch:?}");
        match reply {
            Resp::Array(_) => true,
            Resp::NullArray => false,
            other => panic!("EXEC gave {other:?}"),
        }
    }

    #[test]
    fn a_watch_belongs_to_the_database_it_was_made_in() {
        // Each line was checked against the reference (see
        // tests/compat/databases.txt, which runs the same scenes there).
        let engine = Engine::new(Store::new(4));
        let fresh = |lines: &[&str]| {
            let mut setup = Client::new();
            send(&engine, &mut setup, "FLUSHALL");
            for line in lines {
                assert!(!matches!(send(&engine, &mut setup, line), Resp::Error(_)), "{line}");
            }
        };
        let in_1 = ["SELECT 1", "WATCH k"];
        // A write to the same name in another database, and in its own.
        fresh(&[]);
        assert!(survives(&engine, &in_1, &["SET k zero", "DEL k"]));
        assert!(!survives(&engine, &in_1, &["SELECT 1", "SET k one"]));
        // The watch stays where it was made when the connection moves on.
        assert!(survives(&engine, &["SELECT 1", "WATCH k", "SELECT 0"], &["SET k zero"]));
        assert!(!survives(&engine, &["SELECT 1", "WATCH k", "SELECT 0"], &["SELECT 1", "SET k again"]));
        // The same name watched in two databases.
        let both = ["SELECT 1", "WATCH k", "SELECT 0", "WATCH k"];
        assert!(!survives(&engine, &both, &["SET k x"]));
        assert!(!survives(&engine, &both, &["SELECT 1", "SET k x"]));
        assert!(survives(&engine, &both, &["SELECT 2", "SET k x"]));
        // MOVE: the key leaves one database and arrives in the other; one
        // that moves nothing changes nothing.
        fresh(&["SET k v"]);
        assert!(!survives(&engine, &["WATCH k"], &["MOVE k 1"]));
        assert!(!survives(&engine, &["WATCH k"], &["SELECT 1", "MOVE k 0"]));
        fresh(&["SET k v", "SELECT 1", "SET k inway"]);
        assert!(survives(&engine, &["WATCH k"], &["MOVE k 1", "MOVE missing 1"]));
        assert!(survives(&engine, &["SELECT 2", "WATCH k"], &["DEL k", "SELECT 1", "MOVE k 0"]));
        // COPY ... DB into the watched database.
        fresh(&["SET src v"]);
        assert!(!survives(&engine, &in_1, &["COPY src k DB 1"]));
        assert!(survives(&engine, &in_1, &["COPY src k DB 2", "COPY src k DB 1"]));
        assert!(!survives(&engine, &in_1, &["COPY src k DB 1 REPLACE"]));
        // FLUSHDB elsewhere; at home with the key there, and without.
        fresh(&["SET k zero", "SELECT 1", "SET k one"]);
        assert!(survives(&engine, &in_1, &["FLUSHDB"]));
        assert!(!survives(&engine, &in_1, &["SELECT 1", "FLUSHDB"]));
        assert!(survives(&engine, &in_1, &["SELECT 1", "FLUSHDB"]));
        // FLUSHALL, likewise.
        fresh(&["SELECT 1", "SET k one"]);
        assert!(!survives(&engine, &in_1, &["FLUSHALL"]));
        assert!(survives(&engine, &in_1, &["FLUSHALL"]));
        fresh(&["SET other x"]);
        assert!(survives(&engine, &in_1, &["FLUSHALL"]));
        // SWAPDB: a change if the key is in either database of the swap.
        fresh(&["SET k zero"]);
        assert!(!survives(&engine, &["WATCH k"], &["SWAPDB 0 1"]));
        assert!(!survives(&engine, &["WATCH k"], &["SWAPDB 0 1"]));
        assert!(survives(&engine, &["WATCH missing"], &["SWAPDB 0 1", "SWAPDB 1 0"]));
        assert!(survives(&engine, &["WATCH k"], &["SWAPDB 2 3", "SWAPDB 0 0"]));
        assert!(!survives(&engine, &["WATCH k"], &["SWAPDB 0 5"]));
        assert!(!survives(&engine, &["SELECT 5", "WATCH k", "SELECT 0"], &["SWAPDB 5 0"]));
        assert!(!survives(&engine, &["SELECT 1", "WATCH k"], &["SWAPDB 0 1"]));
        assert_eq!(watched(&engine), 0);
    }

    /// The list `COMMAND` reports from must be exactly what the server
    /// answers: every command and subcommand of the reference, sent with no
    /// arguments, is answered with "unknown command" (or "unknown
    /// subcommand") if and only if it is not in `IMPLEMENTED`. A command
    /// added to the engine fails this until it is listed.
    #[test]
    fn implemented_list_is_exact() {
        use crate::commands::command::IMPLEMENTED;
        use crate::commands::table::COMMANDS;
        let engine = Engine::new(Store::new(4));
        let mut wrong = Vec::new();
        for row in COMMANDS {
            let args: Vec<Bytes> = row.name.split('|').map(|part| Bytes::from_static(part.as_bytes())).collect();
            let mut client = Client::new();
            let (reply, _) = run_command(&engine, &mut client, &args);
            let unknown = matches!(&reply, Resp::Error(message)
                if message.starts_with(b"ERR unknown command")
                    || message.starts_with(b"ERR unknown subcommand"));
            let listed = IMPLEMENTED.contains(&row.name);
            if listed == unknown {
                wrong.push(format!(
                    "{} is {} but answers {reply:?}",
                    row.name,
                    if listed { "listed" } else { "not listed" }
                ));
            }
        }
        assert!(
            wrong.is_empty(),
            "commands::command::IMPLEMENTED is out of step with the server:\n  {}",
            wrong.join("\n  ")
        );
    }

    #[test]
    fn multi_queues_and_exec_runs_the_queue() {
        let engine = Engine::new(Store::new(4));
        let mut client = Client::new();
        assert_eq!(send(&engine, &mut client, "EXEC"), Resp::error("ERR EXEC without MULTI"));
        assert_eq!(send(&engine, &mut client, "DISCARD"), Resp::error("ERR DISCARD without MULTI"));
        assert_eq!(send(&engine, &mut client, "MULTI"), Resp::ok());
        assert_eq!(send(&engine, &mut client, "SET a 1"), queued());
        assert_eq!(send(&engine, &mut client, "incr a"), queued());
        assert_eq!(send(&engine, &mut client, "GET a"), queued());
        // Nothing has run yet.
        assert_eq!(engine.execute(&[Bytes::from("GET"), Bytes::from("a")]), Resp::Null);
        assert_eq!(
            send(&engine, &mut client, "EXEC"),
            Resp::Array(vec![Resp::ok(), Resp::Integer(2), Resp::bulk("2")])
        );
        assert_eq!(send(&engine, &mut client, "EXEC"), Resp::error("ERR EXEC without MULTI"));
        // An empty transaction, and one that is discarded.
        assert_eq!(send(&engine, &mut client, "MULTI"), Resp::ok());
        assert_eq!(send(&engine, &mut client, "EXEC"), Resp::Array(Vec::new()));
        assert_eq!(send(&engine, &mut client, "MULTI"), Resp::ok());
        assert_eq!(send(&engine, &mut client, "SET a 9"), queued());
        assert_eq!(send(&engine, &mut client, "DISCARD"), Resp::ok());
        assert_eq!(send(&engine, &mut client, "GET a"), Resp::bulk("2"));
        assert_eq!(send(&engine, &mut client, "DISCARD"), Resp::error("ERR DISCARD without MULTI"));
    }

    #[test]
    fn a_command_refused_at_queue_time_spoils_the_transaction() {
        let engine = Engine::new(Store::new(4));
        let mut client = Client::new();
        let abort = Resp::error("EXECABORT Transaction discarded because of previous errors.");
        for (refused, error) in [
            ("GET", "ERR wrong number of arguments for 'get' command"),
            ("NOSUCH a b", "ERR unknown command 'NOSUCH', with args beginning with: 'a' 'b' "),
            ("BF.ADD k v", "ERR unknown command 'BF.ADD', with args beginning with: 'k' 'v' "),
            ("CLIENT SETNAME", "ERR wrong number of arguments for 'client|setname' command"),
            ("CLIENT BOGUS", "ERR unknown subcommand 'BOGUS'. Try CLIENT HELP."),
            ("CONFIG", "ERR wrong number of arguments for 'config' command"),
            ("MULTI x", "ERR wrong number of arguments for 'multi' command"),
            ("WATCH", "ERR wrong number of arguments for 'watch' command"),
            ("DISCARD x", "ERR wrong number of arguments for 'discard' command"),
            ("RESET x", "ERR wrong number of arguments for 'reset' command"),
        ] {
            assert_eq!(send(&engine, &mut client, "MULTI"), Resp::ok());
            assert_eq!(send(&engine, &mut client, "SET a 1"), queued());
            assert_eq!(send(&engine, &mut client, refused), Resp::error(error), "{refused}");
            assert_eq!(send(&engine, &mut client, "SET a 2"), queued());
            assert_eq!(send(&engine, &mut client, "EXEC"), abort, "{refused}");
            assert_eq!(send(&engine, &mut client, "GET a"), Resp::Null, "{refused}");
        }
        // MULTI and WATCH inside a transaction are refused without spoiling it.
        assert_eq!(send(&engine, &mut client, "MULTI"), Resp::ok());
        assert_eq!(
            send(&engine, &mut client, "MULTI"),
            Resp::error("ERR MULTI calls can not be nested")
        );
        assert_eq!(
            send(&engine, &mut client, "WATCH a"),
            Resp::error("ERR WATCH inside MULTI is not allowed")
        );
        assert_eq!(send(&engine, &mut client, "SET a 1"), queued());
        assert_eq!(send(&engine, &mut client, "EXEC"), Resp::Array(vec![Resp::ok()]));
        assert_eq!(watched(&engine), 0);
        // An EXEC that is itself refused ends the transaction, in or out of
        // one, and says why.
        let refused = Resp::error(
            "EXECABORT Transaction discarded because of: wrong number of arguments for 'exec' command",
        );
        assert_eq!(send(&engine, &mut client, "EXEC x"), refused);
        assert_eq!(send(&engine, &mut client, "MULTI"), Resp::ok());
        assert_eq!(send(&engine, &mut client, "SET a 5"), queued());
        assert_eq!(send(&engine, &mut client, "EXEC x"), refused);
        assert_eq!(send(&engine, &mut client, "EXEC"), Resp::error("ERR EXEC without MULTI"));
        assert_eq!(send(&engine, &mut client, "GET a"), Resp::bulk("1"));
        for (line, name) in [("MULTI x", "multi"), ("WATCH", "watch"), ("UNWATCH x", "unwatch"),
            ("DISCARD x", "discard")]
        {
            let expected = Resp::error(format!("ERR wrong number of arguments for '{name}' command"));
            assert_eq!(send(&engine, &mut client, line), expected, "{line}");
        }
    }

    #[test]
    fn an_error_inside_exec_is_that_commands_reply() {
        let engine = Engine::new(Store::new(4));
        let mut client = Client::new();
        send(&engine, &mut client, "SET s text");
        send(&engine, &mut client, "MULTI");
        for line in ["SET a 1", "LPUSH s x", "INCR s", "SET b 2", "DBSIZE", "FLUSHALL", "DBSIZE",
            "SET c 3", "KEYS *"]
        {
            assert_eq!(send(&engine, &mut client, line), queued(), "{line}");
        }
        assert_eq!(
            send(&engine, &mut client, "EXEC"),
            Resp::Array(vec![
                Resp::ok(),
                Resp::error("WRONGTYPE Operation against a key holding the wrong kind of value"),
                Resp::error("ERR value is not an integer or out of range"),
                Resp::ok(),
                Resp::Integer(3),
                Resp::ok(),
                Resp::Integer(0),
                Resp::ok(),
                Resp::Array(vec![Resp::bulk("c")]),
            ])
        );
    }

    #[test]
    fn connection_commands_are_queued_and_run_by_exec() {
        let engine = Engine::new(Store::new(4));
        let mut client = Client::new();
        send(&engine, &mut client, "MULTI");
        for line in ["CLIENT SETNAME conn", "CLIENT GETNAME", "CLIENT ID", "HELLO 4",
            "AUTH default pw", "CONFIG GET maxmemory", "COMMAND COUNT", "PING", "UNWATCH",
            "SELECT 0"]
        {
            assert_eq!(send(&engine, &mut client, line), queued(), "{line}");
        }
        // Queued, not run.
        assert_eq!(client.name, None);
        let Resp::Array(replies) = send(&engine, &mut client, "EXEC") else {
            panic!("EXEC did not return an array")
        };
        assert_eq!(replies[0], Resp::ok());
        assert_eq!(replies[1], Resp::bulk("conn"));
        assert_eq!(replies[2], Resp::Integer(client.id()));
        assert_eq!(replies[3], Resp::error("NOPROTO unsupported protocol version"));
        assert_eq!(replies[4], Resp::ok());
        assert_eq!(replies[5], pairs(&["maxmemory", "0"]).unwrap());
        assert!(matches!(replies[6], Resp::Integer(count) if count > 100));
        assert_eq!(replies[7..], [Resp::simple("PONG"), Resp::ok(), Resp::ok()]);
        assert_eq!(send(&engine, &mut client, "CLIENT GETNAME"), Resp::bulk("conn"));
    }

    #[test]
    fn reset_ends_the_transaction_and_the_watches() {
        let engine = Engine::new(Store::new(4));
        let mut client = Client::new();
        send(&engine, &mut client, "CLIENT SETNAME conn");
        assert_eq!(send(&engine, &mut client, "WATCH a b"), Resp::ok());
        assert_eq!(watched(&engine), 2);
        assert_eq!(send(&engine, &mut client, "MULTI"), Resp::ok());
        assert_eq!(send(&engine, &mut client, "SET a 1"), queued());
        assert_eq!(send(&engine, &mut client, "RESET"), Resp::simple("RESET"));
        assert_eq!(watched(&engine), 0);
        assert_eq!(send(&engine, &mut client, "CLIENT GETNAME"), Resp::Null);
        assert_eq!(send(&engine, &mut client, "EXEC"), Resp::error("ERR EXEC without MULTI"));
        assert_eq!(send(&engine, &mut client, "GET a"), Resp::Null);
        // Outside a transaction RESET drops the watches too.
        assert_eq!(send(&engine, &mut client, "WATCH a"), Resp::ok());
        assert_eq!(send(&engine, &mut client, "RESET"), Resp::simple("RESET"));
        assert_eq!(watched(&engine), 0);
    }

    #[test]
    fn exec_fails_when_a_watched_key_was_touched() {
        let engine = Engine::new(Store::new(4));
        let mut client = Client::new();
        let mut other = Client::new();
        // (what the other connection does, whether it touches `k`)
        for (line, touches) in [
            ("SET k 1", true),
            ("SET k 1", true),
            ("GET k", false),
            ("APPEND k x", true),
            ("APPEND k2 x", false),
            ("EXPIRE k 100", true),
            ("PERSIST k", true),
            ("PERSIST k", false),
            ("DEL k", true),
            ("DEL k", false),
            ("SET k 1", true),
            ("FLUSHALL", true),
            ("FLUSHALL", false),
            ("RPUSH k a", true),
            ("LPOP k", true),
            ("SADD k a", true),
            ("SADD k a", false),
            ("SREM k nosuch", false),
            ("SREM k a", true),
            ("LPUSH missing x", false),
        ] {
            assert_eq!(send(&engine, &mut client, "WATCH k"), Resp::ok());
            send(&engine, &mut other, line);
            // Watching again does not forgive the change.
            assert_eq!(send(&engine, &mut client, "WATCH k"), Resp::ok());
            assert_eq!(send(&engine, &mut client, "MULTI"), Resp::ok());
            assert_eq!(send(&engine, &mut client, "PING"), queued());
            let expected = if touches {
                Resp::NullArray
            } else {
                Resp::Array(vec![Resp::simple("PONG")])
            };
            assert_eq!(send(&engine, &mut client, "EXEC"), expected, "{line}");
            assert_eq!(watched(&engine), 0, "{line}");
        }
        // The watching connection's own change counts too; its changes
        // inside the transaction do not, and EXEC ends the watch.
        send(&engine, &mut client, "WATCH k");
        send(&engine, &mut client, "SET k mine");
        send(&engine, &mut client, "MULTI");
        assert_eq!(send(&engine, &mut client, "EXEC"), Resp::NullArray);
        send(&engine, &mut client, "WATCH k");
        send(&engine, &mut client, "MULTI");
        send(&engine, &mut client, "SET k 2");
        assert_eq!(send(&engine, &mut client, "EXEC"), Resp::Array(vec![Resp::ok()]));
        send(&engine, &mut other, "SET k 3");
        send(&engine, &mut client, "MULTI");
        assert_eq!(send(&engine, &mut client, "EXEC"), Resp::Array(Vec::new()));
        // UNWATCH and DISCARD forget the watches; a spoiled EXEC does too.
        for forget in ["UNWATCH", "MULTI DISCARD", "MULTI GET EXEC"] {
            send(&engine, &mut client, "WATCH k j");
            send(&engine, &mut other, "SET k 4");
            for line in forget.split(' ') {
                send(&engine, &mut client, line);
            }
            assert_eq!(watched(&engine), 0, "{forget}");
            send(&engine, &mut client, "MULTI");
            assert_eq!(send(&engine, &mut client, "EXEC"), Resp::Array(Vec::new()), "{forget}");
        }
    }

    #[test]
    fn a_connection_that_goes_away_lets_its_watches_go() {
        let engine = Engine::new(Store::new(4));
        let mut session = Session { engine: &engine, client: Client::new() };
        assert_eq!(send(&engine, &mut session.client, "WATCH a b c"), Resp::ok());
        assert_eq!(send(&engine, &mut session.client, "MULTI"), Resp::ok());
        assert_eq!(send(&engine, &mut session.client, "SET a 1"), queued());
        // Two connections watching one key: it stays watched until both go.
        let mut second = Session { engine: &engine, client: Client::new() };
        assert_eq!(send(&engine, &mut second.client, "WATCH a"), Resp::ok());
        assert_eq!(watched(&engine), 3);
        drop(session);
        assert_eq!(watched(&engine), 1);
        drop(second);
        assert_eq!(watched(&engine), 0);
        assert_eq!(engine.execute(&[Bytes::from("GET"), Bytes::from("a")]), Resp::Null);
    }

    /// One command to run inside a transaction: its name in `IMPLEMENTED`,
    /// the commands that prepare its keys, and the command itself. `A`,
    /// `B` and `C` stand for three keys in three different shards.
    type Sample = (&'static str, &'static [&'static str], &'static str);

    /// A library for the samples of the function commands: `mv` renames,
    /// `rd` reads. A sample is split into its arguments at the blanks, so
    /// the tab and the line break its first line needs are written `\t`
    /// and `\n`, which the test below reads as those.
    const LIBRARY: &str = concat!(
        r"FUNCTION LOAD #!lua\tname=s\n",
        r"redis.register_function('mv',function(keys,args)return(redis.call('RENAME',keys[1],args[1]))end)\n",
        r"redis.register_function{function_name='rd',callback=function(keys)return(redis.call('GET',keys[1]))end,",
        r"flags={'no-writes'}}",
    );

    #[rustfmt::skip]
    const SAMPLES: &[Sample] = &[
        ("ACL|CAT", &[], "ACL CAT"),
        ("ACL|DELUSER", &[], "ACL DELUSER nobody"),
        ("ACL|DRYRUN", &[], "ACL DRYRUN default get A"),
        ("ACL|GENPASS", &[], "ACL GENPASS"),
        ("ACL|GETUSER", &[], "ACL GETUSER default"),
        ("ACL|HELP", &[], "ACL HELP"),
        ("ACL|LIST", &[], "ACL LIST"),
        ("ACL|LOAD", &[], "ACL LOAD"),
        ("ACL|LOG", &[], "ACL LOG"),
        ("ACL|SAVE", &[], "ACL SAVE"),
        ("ACL|SETUSER", &[], "ACL SETUSER someone on"),
        ("ACL|USERS", &[], "ACL USERS"),
        ("ACL|WHOAMI", &[], "ACL WHOAMI"),
        ("APPEND", &[], "APPEND A x"),
        ("ARCOUNT", &["ARSET A 0 x y"], "ARCOUNT A"),
        ("ARDEL", &["ARSET A 0 x y"], "ARDEL A 0"),
        ("ARDELRANGE", &["ARSET A 0 x y z"], "ARDELRANGE A 0 1"),
        ("ARGET", &["ARSET A 0 x y"], "ARGET A 1"),
        ("ARGETRANGE", &["ARSET A 0 x y"], "ARGETRANGE A 0 3"),
        ("ARGREP", &["ARSET A 0 x y"], "ARGREP A - + MATCH x WITHVALUES"),
        ("ARINFO", &["ARSET A 0 x y"], "ARINFO A FULL"),
        ("ARINSERT", &[], "ARINSERT A x y"),
        ("ARLASTITEMS", &["ARINSERT A x y"], "ARLASTITEMS A 2 REV"),
        ("ARLEN", &["ARSET A 5 x"], "ARLEN A"),
        ("ARMGET", &["ARSET A 0 x y"], "ARMGET A 0 1 2"),
        ("ARMSET", &[], "ARMSET A 0 x 9 y"),
        ("ARNEXT", &["ARINSERT A x y"], "ARNEXT A"),
        ("AROP", &["ARSET A 0 1 2 3"], "AROP A 0 9 SUM"),
        ("ARRING", &["ARSET A 0 a b c d"], "ARRING A 3 x y"),
        ("ARSCAN", &["ARSET A 0 x y"], "ARSCAN A 0 9 LIMIT 1"),
        ("ARSEEK", &["ARSET A 0 x y"], "ARSEEK A 7"),
        ("ARSET", &[], "ARSET A 0 x y"),
        ("AUTH", &[], "AUTH default pw"),
        ("BLESS|CLEAR", &["SET A 1", "BLESS SET A NO-EVICT"], "BLESS CLEAR A NO-EVICT"),
        ("BLESS|GET", &["SET A 1", "BLESS SET A NO-EVICT"], "BLESS GET A"),
        ("BLESS|SCAN", &["SET A 1", "BLESS SET A NO-EVICT", "SET B 1", "BLESS SET B NO-EVICT"], "BLESS SCAN 0 NO-EVICT COUNT 1000"),
        ("BLESS|SET", &["SET A 1"], "BLESS SET A NO-EVICT"),
        ("CLIENT|GETNAME", &[], "CLIENT GETNAME"),
        ("CLIENT|ID", &[], "CLIENT ID"),
        ("CLIENT|SETINFO", &[], "CLIENT SETINFO lib-name x"),
        ("CLIENT|SETNAME", &[], "CLIENT SETNAME conn"),
        ("COMMAND", &[], "COMMAND"),
        ("COMMAND|COUNT", &[], "COMMAND COUNT"),
        ("COMMAND|DOCS", &[], "COMMAND DOCS"),
        ("COMMAND|GETKEYS", &[], "COMMAND GETKEYS get A"),
        ("COMMAND|GETKEYSANDFLAGS", &[], "COMMAND GETKEYSANDFLAGS get A"),
        ("COMMAND|HELP", &[], "COMMAND HELP"),
        ("COMMAND|INFO", &[], "COMMAND INFO get"),
        ("COMMAND|LIST", &[], "COMMAND LIST"),
        ("CONFIG|GET", &[], "CONFIG GET maxmemory"),
        ("CONFIG|HELP", &[], "CONFIG HELP"),
        ("CONFIG|RESETSTAT", &[], "CONFIG RESETSTAT"),
        ("CONFIG|REWRITE", &[], "CONFIG REWRITE"),
        ("CONFIG|SET", &[], "CONFIG SET maxclients 100"),
        ("HOTKEYS|GET", &[], "HOTKEYS GET"),
        ("HOTKEYS|HELP", &[], "HOTKEYS HELP"),
        ("HOTKEYS|RESET", &[], "HOTKEYS RESET"),
        ("HOTKEYS|START", &[], "HOTKEYS START METRICS 1 CPU"),
        ("HOTKEYS|STOP", &[], "HOTKEYS STOP"),
        ("LOLWUT", &[], "LOLWUT"),
        ("MEMORY|DOCTOR", &["SET A 1"], "MEMORY DOCTOR"),
        ("MEMORY|HELP", &[], "MEMORY HELP"),
        ("MEMORY|MALLOC-STATS", &[], "MEMORY MALLOC-STATS"),
        ("MEMORY|PURGE", &[], "MEMORY PURGE"),
        ("MEMORY|STATS", &["SET A 1"], "MEMORY STATS"),
        ("MEMORY|USAGE", &["SET A 1"], "MEMORY USAGE A"),
        ("ROLE", &[], "ROLE"),
        ("DBSIZE", &["SET A 1", "SET B 1"], "DBSIZE"),
        ("DECR", &["SET A 5"], "DECR A"),
        ("DECRBY", &["SET A 5"], "DECRBY A 2"),
        ("DEL", &["SET A 1", "SET B 1"], "DEL A B C"),
        ("DELEX", &["SET A 1"], "DELEX A"),
        ("DIGEST", &["SET A 1"], "DIGEST A"),
        ("ECHO", &[], "ECHO x"),
        ("EXISTS", &["SET A 1"], "EXISTS A B C"),
        ("EXPIRE", &["SET A 1"], "EXPIRE A 100"),
        ("EXPIREAT", &["SET A 1"], "EXPIREAT A 99999999999"),
        ("EXPIRETIME", &["SET A 1"], "EXPIRETIME A"),
        ("FLUSHALL", &["SET A 1", "SET B 1"], "FLUSHALL"),
        ("FLUSHDB", &["SET A 1", "SET B 1"], "FLUSHDB"),
        ("GET", &["SET A 1"], "GET A"),
        ("GETDEL", &["SET A 1"], "GETDEL A"),
        ("GETEX", &["SET A 1"], "GETEX A EX 100"),
        ("GETRANGE", &["SET A hello"], "GETRANGE A 0 1"),
        ("GETSET", &["SET A 1"], "GETSET A 2"),
        ("HDEL", &["HSET A f v"], "HDEL A f"),
        ("HELLO", &[], "HELLO 2"),
        ("HEXISTS", &["HSET A f v"], "HEXISTS A f"),
        ("HEXPIRE", &["HSET A f v"], "HEXPIRE A 100 FIELDS 1 f"),
        ("HEXPIREAT", &["HSET A f v"], "HEXPIREAT A 4000000000 FIELDS 1 f"),
        ("HEXPIRETIME", &["HSET A f v", "HEXPIREAT A 4000000000 FIELDS 1 f"], "HEXPIRETIME A FIELDS 1 f"),
        ("HGET", &["HSET A f v"], "HGET A f"),
        ("HGETALL", &["HSET A f v"], "HGETALL A"),
        ("HGETDEL", &["HSET A f v"], "HGETDEL A FIELDS 1 f"),
        ("HGETEX", &["HSET A f v"], "HGETEX A EX 100 FIELDS 1 f"),
        ("HIMPORT|DISCARD", &["HIMPORT PREPARE fs f"], "HIMPORT DISCARD fs"),
        ("HIMPORT|DISCARDALL", &["HIMPORT PREPARE fs f"], "HIMPORT DISCARDALL"),
        ("HIMPORT|PREPARE", &[], "HIMPORT PREPARE fs f g"),
        ("HIMPORT|SET", &["HIMPORT PREPARE fs f g"], "HIMPORT SET A fs 1 2"),
        ("HINCRBY", &["HSET A f 1"], "HINCRBY A f 2"),
        ("HINCRBYFLOAT", &["HSET A f 1"], "HINCRBYFLOAT A f 1.5"),
        ("HKEYS", &["HSET A f v"], "HKEYS A"),
        ("HLEN", &["HSET A f v"], "HLEN A"),
        ("HMGET", &["HSET A f v"], "HMGET A f g"),
        ("HMSET", &[], "HMSET A f v"),
        ("HPERSIST", &["HSET A f v", "HEXPIRE A 100 FIELDS 1 f"], "HPERSIST A FIELDS 1 f"),
        ("HPEXPIRE", &["HSET A f v"], "HPEXPIRE A 100000 FIELDS 1 f"),
        ("HPEXPIREAT", &["HSET A f v"], "HPEXPIREAT A 4000000000000 FIELDS 1 f"),
        ("HPEXPIRETIME", &["HSET A f v", "HEXPIREAT A 4000000000 FIELDS 1 f"], "HPEXPIRETIME A FIELDS 1 f"),
        ("HPTTL", &["HSET A f v"], "HPTTL A FIELDS 1 f"),
        ("HRANDFIELD", &["HSET A f v"], "HRANDFIELD A"),
        ("HSCAN", &["HSET A f v"], "HSCAN A 0"),
        ("HSET", &[], "HSET A f v"),
        ("HSETEX", &[], "HSETEX A EX 100 FIELDS 1 f v"),
        ("HSETNX", &[], "HSETNX A f v"),
        ("HSTRLEN", &["HSET A f v"], "HSTRLEN A f"),
        ("HTTL", &["HSET A f v"], "HTTL A FIELDS 1 f"),
        ("HVALS", &["HSET A f v"], "HVALS A"),
        ("INCR", &["SET A 5"], "INCR A"),
        ("INCRBY", &["SET A 5"], "INCRBY A 2"),
        ("INCRBYFLOAT", &["SET A 5"], "INCRBYFLOAT A 1.5"),
        ("INFO", &["SET A 1", "SET B 1"], "INFO"),
        ("KEYS", &["SET A 1", "SET B 1"], "KEYS *"),
        ("LINDEX", &["RPUSH A x y"], "LINDEX A 0"),
        ("LINSERT", &["RPUSH A x y"], "LINSERT A BEFORE y z"),
        ("LLEN", &["RPUSH A x y"], "LLEN A"),
        ("LMOVE", &["RPUSH A x y"], "LMOVE A B LEFT RIGHT"),
        ("LPOP", &["RPUSH A x y"], "LPOP A"),
        ("LPOS", &["RPUSH A x y"], "LPOS A y"),
        ("LPUSH", &[], "LPUSH A x"),
        ("LPUSHX", &["RPUSH A x y"], "LPUSHX A z"),
        ("LRANGE", &["RPUSH A x y"], "LRANGE A 0 -1"),
        ("LREM", &["RPUSH A x y"], "LREM A 0 x"),
        ("LSET", &["RPUSH A x y"], "LSET A 0 z"),
        ("LTRIM", &["RPUSH A x y"], "LTRIM A 0 0"),
        ("MGET", &["SET A 1", "SET B 1"], "MGET A B C"),
        ("MOVE", &["SET A 1"], "MOVE A 1"),
        ("MSET", &[], "MSET A 1 B 2 C 3"),
        ("MSETNX", &[], "MSETNX A 1 B 2 C 3"),
        ("PERSIST", &["SET A 1 EX 100"], "PERSIST A"),
        ("PEXPIRE", &["SET A 1"], "PEXPIRE A 100000"),
        ("PEXPIREAT", &["SET A 1"], "PEXPIREAT A 99999999999999"),
        ("PEXPIRETIME", &["SET A 1 EX 100"], "PEXPIRETIME A"),
        ("PING", &[], "PING"),
        ("PSETEX", &[], "PSETEX A 100000 v"),
        ("PTTL", &["SET A 1 EX 100"], "PTTL A"),
        ("RENAME", &["SET A 1", "SET B 2"], "RENAME A B"),
        ("RPOP", &["RPUSH A x y"], "RPOP A"),
        ("RPOPLPUSH", &["RPUSH A x y"], "RPOPLPUSH A B"),
        ("RPUSH", &[], "RPUSH A x"),
        ("RPUSHX", &["RPUSH A x y"], "RPUSHX A z"),
        ("SADD", &[], "SADD A x"),
        ("SADDEX", &["SADD A x"], "SADDEX A EX 100 MEMBERS 2 x y"),
        ("SCAN", &["SET A 1", "SET B 1", "SET C 1"], "SCAN 0 COUNT 1000"),
        ("SCARD", &["SADD A x y"], "SCARD A"),
        ("SDIFF", &["SADD A x y", "SADD B y"], "SDIFF A B C"),
        ("SDIFFSTORE", &["SADD A x y", "SADD B y"], "SDIFFSTORE C A B"),
        ("SELECT", &[], "SELECT 0"),
        ("SET", &[], "SET A v"),
        ("SETEX", &[], "SETEX A 100 v"),
        ("SETNX", &[], "SETNX A v"),
        ("SETRANGE", &["SET A hello"], "SETRANGE A 1 x"),
        ("SEXPIRE", &["SADD A x y"], "SEXPIRE A 100 MEMBERS 1 x"),
        ("SEXPIREAT", &["SADD A x y"], "SEXPIREAT A 4000000000 MEMBERS 1 x"),
        ("SEXPIRETIME", &["SADD A x y", "SEXPIREAT A 4000000000 MEMBERS 1 x"], "SEXPIRETIME A MEMBERS 2 x y"),
        ("SINTER", &["SADD A x y", "SADD B y"], "SINTER A B C"),
        ("SINTERCARD", &["SADD A x y", "SADD B y"], "SINTERCARD 3 A B C"),
        ("SINTERSTORE", &["SADD A x y", "SADD B y"], "SINTERSTORE C A B"),
        ("SISMEMBER", &["SADD A x y"], "SISMEMBER A x"),
        ("SMEMBERS", &["SADD A x y"], "SMEMBERS A"),
        ("SMISMEMBER", &["SADD A x y"], "SMISMEMBER A x z"),
        ("SMOVE", &["SADD A x y"], "SMOVE A B x"),
        ("SPERSIST", &["SADD A x y", "SEXPIRE A 100 MEMBERS 1 x"], "SPERSIST A MEMBERS 1 x"),
        ("SPEXPIRE", &["SADD A x y"], "SPEXPIRE A 100000 MEMBERS 1 x"),
        ("SPEXPIREAT", &["SADD A x y"], "SPEXPIREAT A 4000000000000 MEMBERS 1 x"),
        ("SPEXPIRETIME", &["SADD A x y", "SEXPIREAT A 4000000000 MEMBERS 1 x"], "SPEXPIRETIME A MEMBERS 2 x y"),
        ("SPOP", &["SADD A x y"], "SPOP A"),
        ("SPTTL", &["SADD A x y"], "SPTTL A MEMBERS 1 x"),
        ("SRANDMEMBER", &["SADD A x y"], "SRANDMEMBER A"),
        ("SREM", &["SADD A x y"], "SREM A x"),
        ("SSCAN", &["SADD A x y"], "SSCAN A 0"),
        ("STRLEN", &["SET A hello"], "STRLEN A"),
        ("STTL", &["SADD A x y"], "STTL A MEMBERS 1 x"),
        ("SUBSTR", &["SET A hello"], "SUBSTR A 0 1"),
        ("SUNION", &["SADD A x y", "SADD B y"], "SUNION A B C"),
        ("SUNIONSTORE", &["SADD A x y", "SADD B y"], "SUNIONSTORE C A B"),
        ("SWAPDB", &["SET A 1"], "SWAPDB 0 1"),
        ("TIME", &[], "TIME"),
        ("TOUCH", &["SET A 1"], "TOUCH A B C"),
        ("TTL", &["SET A 1 EX 100"], "TTL A"),
        ("TYPE", &["SET A 1"], "TYPE A"),
        ("UNLINK", &["SET A 1", "SET B 1"], "UNLINK A B C"),
        ("UNWATCH", &[], "UNWATCH"),
        ("ZADD", &[], "ZADD A 1 m"),
        ("ZCARD", &["ZADD A 1 m 2 n"], "ZCARD A"),
        ("ZCOUNT", &["ZADD A 1 m 2 n"], "ZCOUNT A 0 10"),
        ("ZINCRBY", &["ZADD A 1 m 2 n"], "ZINCRBY A 1 m"),
        ("ZMSCORE", &["ZADD A 1 m 2 n"], "ZMSCORE A m x"),
        ("ZPOPMAX", &["ZADD A 1 m 2 n"], "ZPOPMAX A"),
        ("ZPOPMIN", &["ZADD A 1 m 2 n"], "ZPOPMIN A"),
        ("ZRANGE", &["ZADD A 1 m 2 n"], "ZRANGE A 0 -1"),
        ("ZRANGEBYSCORE", &["ZADD A 1 m 2 n"], "ZRANGEBYSCORE A 0 10"),
        ("ZRANK", &["ZADD A 1 m 2 n"], "ZRANK A m"),
        ("ZREM", &["ZADD A 1 m 2 n"], "ZREM A m"),
        ("ZREMRANGEBYRANK", &["ZADD A 1 m 2 n"], "ZREMRANGEBYRANK A 0 0"),
        ("ZREMRANGEBYSCORE", &["ZADD A 1 m 2 n"], "ZREMRANGEBYSCORE A 0 1"),
        ("ZREVRANGE", &["ZADD A 1 m 2 n"], "ZREVRANGE A 0 -1"),
        ("ZREVRANGEBYSCORE", &["ZADD A 1 m 2 n"], "ZREVRANGEBYSCORE A 10 0"),
        ("ZREVRANK", &["ZADD A 1 m 2 n"], "ZREVRANK A m"),
        ("ZSCAN", &["ZADD A 1 m 2 n"], "ZSCAN A 0"),
        ("ZSCORE", &["ZADD A 1 m 2 n"], "ZSCORE A m"),
        ("BLMOVE", &["RPUSH A x y"], "BLMOVE A B LEFT RIGHT 0"),
        ("BLMOVEM", &["RPUSH A x y z"], "BLMOVEM A B LEFT RIGHT 0 COUNT 2 BULK"),
        ("BLMPOP", &["RPUSH B x y"], "BLMPOP 0 3 A B C LEFT"),
        ("BLPOP", &["RPUSH B x y"], "BLPOP A B C 0"),
        ("BRPOP", &["RPUSH B x y"], "BRPOP A B C 0"),
        ("BRPOPLPUSH", &["RPUSH A x y"], "BRPOPLPUSH A B 0"),
        ("BZMOVE", &["ZADD A 1 m 2 n"], "BZMOVE A B MIN 0"),
        ("BZMPOP", &["ZADD B 1 m 2 n"], "BZMPOP 0 3 A B C MIN"),
        ("BZPOPMAX", &["ZADD B 1 m 2 n"], "BZPOPMAX A B C 0"),
        ("BZPOPMIN", &["ZADD B 1 m 2 n"], "BZPOPMIN A B C 0"),
        ("BITCOUNT", &["SET A hello"], "BITCOUNT A"),
        ("BITFIELD", &[], "BITFIELD A SET u8 0 255 GET u4 0"),
        ("BITFIELD_RO", &["SET A hello"], "BITFIELD_RO A GET u8 0"),
        ("BITOP", &["SET A hello", "SET B world"], "BITOP XOR C A B"),
        ("BITPOS", &["SET A hello"], "BITPOS A 1"),
        ("BITRANGEINTARRAY", &["SET A hello"], "BITRANGEINTARRAY A 0 -1"),
        ("COPY", &["SET A 1"], "COPY A B"),
        ("GEOADD", &[], "GEOADD A 13.361389 38.115556 Palermo"),
        ("GEODIST", &["GEOADD A 13 38 x 15 37 y"], "GEODIST A x y"),
        ("GEOHASH", &["GEOADD A 13 38 x 15 37 y"], "GEOHASH A x y"),
        ("GEOPOS", &["GEOADD A 13 38 x 15 37 y"], "GEOPOS A x z"),
        ("GEORADIUS", &["GEOADD A 13 38 x 15 37 y"], "GEORADIUS A 15 37 300 km STORE B"),
        ("GEORADIUSBYMEMBER", &["GEOADD A 13 38 x 15 37 y"], "GEORADIUSBYMEMBER A x 300 km STOREDIST C"),
        ("GEORADIUSBYMEMBER_RO", &["GEOADD A 13 38 x 15 37 y"], "GEORADIUSBYMEMBER_RO A x 300 km"),
        ("GEORADIUS_RO", &["GEOADD A 13 38 x 15 37 y"], "GEORADIUS_RO A 15 37 300 km"),
        ("GEOSEARCH", &["GEOADD A 13 38 x 15 37 y"], "GEOSEARCH A FROMLONLAT 15 37 BYRADIUS 300 km"),
        ("GEOSEARCHSTORE", &["GEOADD A 13 38 x 15 37 y"], "GEOSEARCHSTORE B A FROMLONLAT 15 37 BYRADIUS 300 km"),
        ("GETBIT", &["SET A hello"], "GETBIT A 1"),
        ("INCREX", &["SET A 5"], "INCREX A BYINT 2"),
        ("LCS", &["SET A ohmytext", "SET B mynewtext"], "LCS A B"),
        ("LMOVEM", &["RPUSH A x y z"], "LMOVEM A B LEFT RIGHT COUNT 2 BULK"),
        ("LMPOP", &["RPUSH B x y"], "LMPOP 3 A B C LEFT"),
        ("MSETEX", &[], "MSETEX 3 A 1 B 2 C 3 EX 100"),
        ("OBJECT|ENCODING", &["SET A 1"], "OBJECT ENCODING A"),
        ("OBJECT|FREQ", &["SET A 1"], "OBJECT FREQ A"),
        ("OBJECT|HELP", &[], "OBJECT HELP"),
        ("OBJECT|IDLETIME", &["SET A 1"], "OBJECT IDLETIME A"),
        ("OBJECT|REFCOUNT", &["SET A 1"], "OBJECT REFCOUNT A"),
        ("PFADD", &[], "PFADD A x y"),
        ("PFCOUNT", &["PFADD A x y", "PFADD B y z"], "PFCOUNT A B C"),
        ("PFDEBUG", &["PFADD A x y"], "PFDEBUG ENCODING A"),
        ("PFMERGE", &["PFADD A x y", "PFADD B y z"], "PFMERGE C A B"),
        ("PFSELFTEST", &[], "PFSELFTEST"),
        ("RANDOMKEY", &["SET A 1"], "RANDOMKEY"),
        ("RENAMENX", &["SET A 1"], "RENAMENX A B"),
        ("SDIFFCARD", &["SADD A x y", "SADD B y"], "SDIFFCARD 3 A B C"),
        ("SETBIT", &[], "SETBIT A 7 1"),
        ("SUNIONCARD", &["SADD A x y", "SADD B y"], "SUNIONCARD 3 A B C"),
        ("ZDIFF", &["ZADD A 1 m 2 n", "ZADD B 1 m"], "ZDIFF 3 A B C"),
        ("ZDIFFSTORE", &["ZADD A 1 m 2 n", "ZADD B 1 m"], "ZDIFFSTORE C 2 A B"),
        ("ZINTER", &["ZADD A 1 m 2 n", "ZADD B 1 m"], "ZINTER 2 A B"),
        ("ZINTERCARD", &["ZADD A 1 m 2 n", "ZADD B 1 m"], "ZINTERCARD 3 A B C"),
        ("ZINTERSTORE", &["ZADD A 1 m 2 n", "ZADD B 1 m"], "ZINTERSTORE C 2 A B"),
        ("ZLEXCOUNT", &["ZADD A 0 m 0 n"], "ZLEXCOUNT A - +"),
        ("ZMOVE", &["ZADD A 1 m 2 n"], "ZMOVE A B MIN"),
        ("ZMOVEMEMBER", &["ZADD A 1 m 2 n"], "ZMOVEMEMBER A B MEMBERS 1 m"),
        ("ZMPOP", &["ZADD B 1 m 2 n"], "ZMPOP 3 A B C MIN"),
        ("ZRANDMEMBER", &["ZADD A 1 m"], "ZRANDMEMBER A"),
        ("ZRANGEBYLEX", &["ZADD A 0 m 0 n"], "ZRANGEBYLEX A - +"),
        ("ZRANGESTORE", &["ZADD A 1 m 2 n"], "ZRANGESTORE B A 0 -1"),
        ("ZREMRANGEBYLEX", &["ZADD A 0 m 0 n"], "ZREMRANGEBYLEX A [m [m"),
        ("ZREVRANGEBYLEX", &["ZADD A 0 m 0 n"], "ZREVRANGEBYLEX A + -"),
        ("ZUNION", &["ZADD A 1 m 2 n", "ZADD B 1 m"], "ZUNION 3 A B C"),
        ("ZUNIONSTORE", &["ZADD A 1 m 2 n", "ZADD B 1 m"], "ZUNIONSTORE C 2 A B"),
        ("DUMP", &["SET A 1"], "DUMP A"),
        ("RESTORE", &["SET A 1"], "RESTORE A 0 nonsense"),
        ("SORT", &["RPUSH A 3 1 2", "SET B 9"], "SORT A BY nosort GET B STORE C"),
        ("SORT_RO", &["RPUSH A 3 1 2"], "SORT_RO A DESC"),
        ("XACK", &["XADD A 1-1 f v", "XGROUP CREATE A g 0"], "XACK A g 1-1"),
        ("XACKDEL", &["XADD A 1-1 f v", "XGROUP CREATE A g 0"], "XACKDEL A g KEEPREF IDS 1 1-1"),
        ("XADD", &[], "XADD A 1-1 f v"),
        ("XAUTOCLAIM", &["XADD A 1-1 f v", "XGROUP CREATE A g 0"], "XAUTOCLAIM A g c 0 0"),
        ("XCFGSET", &["XADD A 1-1 f v"], "XCFGSET A IDMP-DURATION 5"),
        ("XCLAIM", &["XADD A 1-1 f v", "XGROUP CREATE A g 0"], "XCLAIM A g c 0 1-1"),
        ("XDEL", &["XADD A 1-1 f v"], "XDEL A 1-1"),
        ("XDELEX", &["XADD A 1-1 f v"], "XDELEX A KEEPREF IDS 1 1-1"),
        ("XGROUP|CREATE", &[], "XGROUP CREATE A g 0 MKSTREAM"),
        ("XGROUP|CREATECONSUMER", &["XGROUP CREATE A g 0 MKSTREAM"], "XGROUP CREATECONSUMER A g c"),
        ("XGROUP|DELCONSUMER", &["XGROUP CREATE A g 0 MKSTREAM"], "XGROUP DELCONSUMER A g c"),
        ("XGROUP|DESTROY", &["XGROUP CREATE A g 0 MKSTREAM"], "XGROUP DESTROY A g"),
        ("XGROUP|HELP", &[], "XGROUP HELP"),
        ("XGROUP|SETID", &["XGROUP CREATE A g 0 MKSTREAM"], "XGROUP SETID A g 0"),
        ("XIDMPRECORD", &["XADD A 9000000000001-1 f v"], "XIDMPRECORD A p i 9000000000001-1"),
        ("XINFO|CONSUMERS", &["XGROUP CREATE A g 0 MKSTREAM"], "XINFO CONSUMERS A g"),
        ("XINFO|GROUPS", &["XADD A 1-1 f v"], "XINFO GROUPS A"),
        ("XINFO|HELP", &[], "XINFO HELP"),
        ("XINFO|STREAM", &["XADD A 1-1 f v"], "XINFO STREAM A"),
        ("XLEN", &["XADD A 1-1 f v"], "XLEN A"),
        ("XNACK", &["XADD A 1-1 f v", "XGROUP CREATE A g 0"], "XNACK A g SILENT IDS 1 1-1"),
        ("XPENDING", &["XADD A 1-1 f v", "XGROUP CREATE A g 0"], "XPENDING A g"),
        ("XRANGE", &["XADD A 1-1 f v"], "XRANGE A - +"),
        ("XREAD", &["XADD A 1-1 f v", "XADD B 1-1 f v"], "XREAD STREAMS A B 0 0"),
        (
            "XREADGROUP",
            &["XADD A 1-1 f v", "XGROUP CREATE A g 0", "XGROUP CREATE B g 0 MKSTREAM"],
            "XREADGROUP GROUP g c STREAMS A B > >",
        ),
        ("XREVRANGE", &["XADD A 1-1 f v"], "XREVRANGE A + -"),
        ("XSETID", &["XADD A 1-1 f v"], "XSETID A 2-0"),
        ("XTRIM", &["XADD A 1-1 f v"], "XTRIM A MAXLEN 0"),
        ("VADD", &[], "VADD A VALUES 2 1 0 m"),
        ("VCARD", &["VADD A VALUES 2 1 0 m"], "VCARD A"),
        ("VDIM", &["VADD A VALUES 2 1 0 m"], "VDIM A"),
        ("VEMB", &["VADD A VALUES 2 1 0 m"], "VEMB A m"),
        ("VGETATTR", &["VADD A VALUES 2 1 0 m SETATTR {}"], "VGETATTR A m"),
        ("VINFO", &["VADD A VALUES 2 1 0 m"], "VINFO A"),
        ("VISMEMBER", &["VADD A VALUES 2 1 0 m"], "VISMEMBER A m"),
        ("VLINKS", &["VADD A VALUES 2 1 0 m"], "VLINKS A m"),
        ("VRANDMEMBER", &["VADD A VALUES 2 1 0 m"], "VRANDMEMBER A"),
        ("VRANGE", &["VADD A VALUES 2 1 0 m"], "VRANGE A - +"),
        ("VREM", &["VADD A VALUES 2 1 0 m", "VADD A VALUES 2 0 1 n"], "VREM A m"),
        ("VSETATTR", &["VADD A VALUES 2 1 0 m"], "VSETATTR A m {}"),
        ("VSIM", &["VADD A VALUES 2 1 0 m", "VADD A VALUES 2 0 1 n"], "VSIM A VALUES 2 1 1 WITHSCORES"),
        ("JSON.ARRAPPEND", &["JSON.SET A $ [1,2]"], "JSON.ARRAPPEND A $ 3"),
        ("JSON.ARRINDEX", &["JSON.SET A $ [1,2,3]"], "JSON.ARRINDEX A $ 2"),
        ("JSON.ARRINSERT", &["JSON.SET A $ [1,3]"], "JSON.ARRINSERT A $ 1 2"),
        ("JSON.ARRLEN", &["JSON.SET A $ [1,2]"], "JSON.ARRLEN A $"),
        ("JSON.ARRPOP", &["JSON.SET A $ [1,2]"], "JSON.ARRPOP A $"),
        ("JSON.ARRTRIM", &["JSON.SET A $ [1,2,3,4]"], "JSON.ARRTRIM A $ 1 2"),
        ("JSON.CLEAR", &["JSON.SET A $ [1,2]"], "JSON.CLEAR A $"),
        ("JSON.DEBUG", &["JSON.SET A $ {\"a\":1}"], "JSON.DEBUG MEMORY A $"),
        ("JSON.DEL", &["JSON.SET A $ {\"a\":1}"], "JSON.DEL A $.a"),
        ("JSON.FORGET", &["JSON.SET A $ {\"a\":1}"], "JSON.FORGET A $.a"),
        ("JSON.GET", &["JSON.SET A $ {\"a\":1}"], "JSON.GET A $"),
        ("JSON.MERGE", &["JSON.SET A $ {\"a\":1}"], "JSON.MERGE A $ {\"b\":2}"),
        ("JSON.MGET", &["JSON.SET A $ {\"a\":1}", "JSON.SET B $ {\"a\":2}"], "JSON.MGET A B $.a"),
        ("JSON.MSET", &[], "JSON.MSET A $ {\"a\":1} B $ {\"b\":2}"),
        ("JSON.NUMINCRBY", &["JSON.SET A $ {\"a\":1}"], "JSON.NUMINCRBY A $.a 2"),
        ("JSON.NUMMULTBY", &["JSON.SET A $ {\"a\":2}"], "JSON.NUMMULTBY A $.a 3"),
        ("JSON.NUMPOWBY", &["JSON.SET A $ {\"a\":2}"], "JSON.NUMPOWBY A $.a 3"),
        ("JSON.OBJKEYS", &["JSON.SET A $ {\"a\":1}"], "JSON.OBJKEYS A $"),
        ("JSON.OBJLEN", &["JSON.SET A $ {\"a\":1}"], "JSON.OBJLEN A $"),
        ("JSON.RESP", &["JSON.SET A $ {\"a\":1}"], "JSON.RESP A $"),
        ("JSON.SET", &[], "JSON.SET A $ {\"a\":1}"),
        ("JSON.STRAPPEND", &["JSON.SET A $ \"hi\""], "JSON.STRAPPEND A $ \"!\""),
        ("JSON.STRLEN", &["JSON.SET A $ \"hi\""], "JSON.STRLEN A $"),
        ("JSON.TOGGLE", &["JSON.SET A $ {\"b\":true}"], "JSON.TOGGLE A $.b"),
        ("JSON.TYPE", &["JSON.SET A $ {\"a\":1}"], "JSON.TYPE A $"),
        ("CLIENT|CACHING", &[], "CLIENT CACHING yes"),
        ("CLIENT|GETREDIR", &[], "CLIENT GETREDIR"),
        ("CLIENT|HELP", &[], "CLIENT HELP"),
        ("CLIENT|INFO", &[], "CLIENT INFO"),
        ("CLIENT|KILL", &[], "CLIENT KILL ID 999999999"),
        ("CLIENT|LIST", &[], "CLIENT LIST"),
        ("CLIENT|NO-EVICT", &[], "CLIENT NO-EVICT on"),
        ("CLIENT|NO-TOUCH", &[], "CLIENT NO-TOUCH on"),
        ("CLIENT|PAUSE", &[], "CLIENT PAUSE 0"),
        ("CLIENT|REPLY", &[], "CLIENT REPLY ON"),
        ("CLIENT|TRACKING", &[], "CLIENT TRACKING off"),
        ("CLIENT|TRACKINGINFO", &[], "CLIENT TRACKINGINFO"),
        ("CLIENT|UNBLOCK", &[], "CLIENT UNBLOCK 1"),
        ("CLIENT|UNPAUSE", &[], "CLIENT UNPAUSE"),
        ("PSUBSCRIBE", &[], "PSUBSCRIBE A*"),
        ("PUBLISH", &[], "PUBLISH A x"),
        ("PUBSUB|CHANNELS", &[], "PUBSUB CHANNELS"),
        ("PUBSUB|HELP", &[], "PUBSUB HELP"),
        ("PUBSUB|NUMPAT", &[], "PUBSUB NUMPAT"),
        ("PUBSUB|NUMSUB", &[], "PUBSUB NUMSUB A"),
        ("PUBSUB|SHARDCHANNELS", &[], "PUBSUB SHARDCHANNELS"),
        ("PUBSUB|SHARDNUMSUB", &[], "PUBSUB SHARDNUMSUB A"),
        ("PUNSUBSCRIBE", &[], "PUNSUBSCRIBE A*"),
        ("SPUBLISH", &[], "SPUBLISH A x"),
        ("SSUBSCRIBE", &[], "SSUBSCRIBE A"),
        ("SUBSCRIBE", &[], "SUBSCRIBE A"),
        ("SUNSUBSCRIBE", &[], "SUNSUBSCRIBE A"),
        ("UNSUBSCRIBE", &[], "UNSUBSCRIBE A"),
        ("EVAL", &["SET B 1"], "EVAL return(redis.call('RENAME',KEYS[1],ARGV[1])) 1 B C"),
        (
            "EVALSHA",
            &["SET A 1", "SCRIPT LOAD return(redis.call('GET',KEYS[1]))"],
            "EVALSHA bfef805d9dcd9d3857da9372933ef22c17736f58 1 A",
        ),
        (
            "EVALSHA_RO",
            &["SET A 1", "SCRIPT LOAD return(redis.call('GET',KEYS[1]))"],
            "EVALSHA_RO bfef805d9dcd9d3857da9372933ef22c17736f58 1 A",
        ),
        ("EVAL_RO", &["SET A 1", "SET B 2"], "EVAL_RO return(redis.call('MGET',KEYS[1],ARGV[1])) 1 A B"),
        ("SCRIPT|DEBUG", &[], "SCRIPT DEBUG NO"),
        ("SCRIPT|EXISTS", &[], "SCRIPT EXISTS bfef805d9dcd9d3857da9372933ef22c17736f58"),
        ("SCRIPT|FLUSH", &[], "SCRIPT FLUSH"),
        ("SCRIPT|HELP", &[], "SCRIPT HELP"),
        ("SCRIPT|KILL", &[], "SCRIPT KILL"),
        ("SCRIPT|LOAD", &[], "SCRIPT LOAD return(1)"),
        ("FCALL", &["SET B 1", LIBRARY], "FCALL mv 1 B C"),
        ("FCALL_RO", &["SET A 1", LIBRARY], "FCALL_RO rd 1 A"),
        ("FUNCTION|DELETE", &[LIBRARY], "FUNCTION DELETE s"),
        ("FUNCTION|DUMP", &[LIBRARY], "FUNCTION DUMP"),
        ("FUNCTION|FLUSH", &[LIBRARY], "FUNCTION FLUSH"),
        ("FUNCTION|HELP", &[], "FUNCTION HELP"),
        ("FUNCTION|KILL", &[], "FUNCTION KILL"),
        ("FUNCTION|LIST", &[LIBRARY], "FUNCTION LIST WITHCODE"),
        ("FUNCTION|LOAD", &[], LIBRARY),
        ("FUNCTION|RESTORE", &[], "FUNCTION RESTORE x"),
        ("FUNCTION|STATS", &[LIBRARY], "FUNCTION STATS"),
        ("BGREWRITEAOF", &[], "BGREWRITEAOF"),
        ("BGSAVE", &[], "BGSAVE"),
        ("LASTSAVE", &[], "LASTSAVE"),
        ("WAIT", &[], "WAIT 1 0"),
        ("WAITAOF", &[], "WAITAOF 0 1 0"),
        ("DEBUG", &["SET A 1"], "DEBUG SLEEP 0"),
        ("LATENCY|DOCTOR", &[], "LATENCY DOCTOR"),
        ("LATENCY|GRAPH", &[], "LATENCY GRAPH command"),
        ("LATENCY|HELP", &[], "LATENCY HELP"),
        ("LATENCY|HISTOGRAM", &[], "LATENCY HISTOGRAM nosuch"),
        ("LATENCY|HISTORY", &[], "LATENCY HISTORY command"),
        ("LATENCY|LATEST", &[], "LATENCY LATEST"),
        ("LATENCY|RESET", &[], "LATENCY RESET"),
        ("MONITOR", &[], "MONITOR"),
        ("SLOWLOG|GET", &[], "SLOWLOG GET 0"),
        ("SLOWLOG|HELP", &[], "SLOWLOG HELP"),
        ("SLOWLOG|LEN", &[], "SLOWLOG LEN"),
        ("SLOWLOG|RESET", &[], "SLOWLOG RESET"),
        ("REPLCONF", &[], "REPLCONF listening-port 6379"),
        ("REPLICAOF", &[], "REPLICAOF NO ONE"),
        ("SLAVEOF", &[], "SLAVEOF NO ONE"),
        ("ASKING", &[], "ASKING"),
        ("READONLY", &[], "READONLY"),
        ("READWRITE", &[], "READWRITE"),
        ("MIGRATE", &[], "MIGRATE 127.0.0.1 6379 A 0 1000"),
        ("RESTORE-ASKING", &["SET A 1"], "RESTORE-ASKING A 0 nonsense"),
        ("TRIMSLOTS", &["SET A 1"], "TRIMSLOTS RANGES 1 0 16383"),
        ("CLUSTER|ADDSLOTS", &[], "CLUSTER ADDSLOTS 0"),
        ("CLUSTER|ADDSLOTSRANGE", &[], "CLUSTER ADDSLOTSRANGE 0 1"),
        ("CLUSTER|BUMPEPOCH", &[], "CLUSTER BUMPEPOCH"),
        ("CLUSTER|COUNT-FAILURE-REPORTS", &[], "CLUSTER COUNT-FAILURE-REPORTS abc"),
        ("CLUSTER|COUNTKEYSINSLOT", &[], "CLUSTER COUNTKEYSINSLOT 0"),
        ("CLUSTER|DELSLOTS", &[], "CLUSTER DELSLOTS 0"),
        ("CLUSTER|DELSLOTSRANGE", &[], "CLUSTER DELSLOTSRANGE 0 1"),
        ("CLUSTER|FAILOVER", &[], "CLUSTER FAILOVER"),
        ("CLUSTER|FLUSHSLOTS", &[], "CLUSTER FLUSHSLOTS"),
        ("CLUSTER|FORGET", &[], "CLUSTER FORGET abc"),
        ("CLUSTER|GETKEYSINSLOT", &[], "CLUSTER GETKEYSINSLOT 0 10"),
        ("CLUSTER|HELP", &[], "CLUSTER HELP"),
        ("CLUSTER|INFO", &[], "CLUSTER INFO"),
        ("CLUSTER|KEYSLOT", &[], "CLUSTER KEYSLOT A"),
        ("CLUSTER|LINKS", &[], "CLUSTER LINKS"),
        ("CLUSTER|MEET", &[], "CLUSTER MEET 127.0.0.1 7000"),
        ("CLUSTER|MIGRATION", &[], "CLUSTER MIGRATION STATUS ALL"),
        ("CLUSTER|MYID", &[], "CLUSTER MYID"),
        ("CLUSTER|MYSHARDID", &[], "CLUSTER MYSHARDID"),
        ("CLUSTER|NODES", &[], "CLUSTER NODES"),
        ("CLUSTER|REPLICAS", &[], "CLUSTER REPLICAS abc"),
        ("CLUSTER|REPLICATE", &[], "CLUSTER REPLICATE abc"),
        ("CLUSTER|RESET", &[], "CLUSTER RESET"),
        ("CLUSTER|SAVECONFIG", &[], "CLUSTER SAVECONFIG"),
        ("CLUSTER|SET-CONFIG-EPOCH", &[], "CLUSTER SET-CONFIG-EPOCH 1"),
        ("CLUSTER|SETSLOT", &[], "CLUSTER SETSLOT 0 STABLE"),
        ("CLUSTER|SHARDS", &[], "CLUSTER SHARDS"),
        ("CLUSTER|SLAVES", &[], "CLUSTER SLAVES abc"),
        ("CLUSTER|SLOT-STATS", &[], "CLUSTER SLOT-STATS SLOTSRANGE 0 1"),
        ("CLUSTER|SLOTS", &[], "CLUSTER SLOTS"),
        ("CLUSTER|SYNCSLOTS", &[], "CLUSTER SYNCSLOTS SYNC"),
    ];

    /// Implemented commands with no sample: a container is run through its
    /// subcommands, and these a transaction never queues.
    const NEVER_QUEUED: &[&str] = &[
        "ACL", "BLESS", "CLIENT", "CLUSTER", "CONFIG", "DISCARD", "EXEC", "FUNCTION", "HIMPORT", "HOTKEYS",
        "LATENCY", "MEMORY", "MULTI", "OBJECT", "PUBSUB", "QUIT", "RESET", "SCRIPT", "SLOWLOG",
        "WATCH", "XGROUP", "XINFO",
        // Refused inside a transaction, as on the reference.
        "PSYNC", "SAVE", "SHUTDOWN", "SYNC",
    ];

    /// Samples allowed to reply with an error (CONFIG REWRITE has no file
    /// to rewrite, OBJECT FREQ needs an LFU policy, as it does in Redis at its
    /// defaults, SCRIPT KILL and FUNCTION KILL find nothing running, and
    /// the payload of a FUNCTION RESTORE is not text; the latency monitor has
    /// no samples to draw, and a transaction may not start a monitor).
    const SAMPLES_THAT_FAIL: &[&str] = &[
        "ACL|LOAD", "ACL|SAVE", "ASKING", "CLIENT|CACHING", "CONFIG|REWRITE", "FUNCTION|KILL", "FUNCTION|RESTORE",
        "LATENCY|GRAPH", "MONITOR", "OBJECT|FREQ", "READONLY", "READWRITE", "RESTORE", "RESTORE-ASKING",
        "SCRIPT|DEBUG", "SCRIPT|KILL", "TRIMSLOTS",
        // Standalone engines have cluster support disabled.
        "CLUSTER|ADDSLOTS", "CLUSTER|ADDSLOTSRANGE", "CLUSTER|BUMPEPOCH", "CLUSTER|COUNT-FAILURE-REPORTS",
        "CLUSTER|COUNTKEYSINSLOT", "CLUSTER|DELSLOTS", "CLUSTER|DELSLOTSRANGE", "CLUSTER|FAILOVER",
        "CLUSTER|FLUSHSLOTS", "CLUSTER|FORGET", "CLUSTER|GETKEYSINSLOT", "CLUSTER|HELP", "CLUSTER|INFO",
        "CLUSTER|KEYSLOT", "CLUSTER|LINKS", "CLUSTER|MEET", "CLUSTER|MIGRATION", "CLUSTER|MYID",
        "CLUSTER|MYSHARDID", "CLUSTER|NODES", "CLUSTER|REPLICAS", "CLUSTER|REPLICATE", "CLUSTER|RESET",
        "CLUSTER|SAVECONFIG", "CLUSTER|SET-CONFIG-EPOCH", "CLUSTER|SETSLOT", "CLUSTER|SHARDS",
        "CLUSTER|SLAVES", "CLUSTER|SLOT-STATS", "CLUSTER|SLOTS", "CLUSTER|SYNCSLOTS",
        // These engines keep nothing on disk, and so have nothing to save.
        "BGREWRITEAOF", "BGSAVE",
    ];

    /// `EXEC` locks the shards the command table says a queued command
    /// needs. A command that then asks for another shard would have to be
    /// given it on the spot, which is a bug waiting to deadlock; so every
    /// implemented command is run here inside a transaction of its own, with
    /// keys in three different shards, and must (1) be queued, (2) succeed,
    /// (3) lock nothing it was not given, (4) lock something, unless the
    /// table says it does not touch the key space, and (5) leave the store
    /// as the same command leaves it outside a transaction. A command added
    /// to `IMPLEMENTED` fails this until it has a sample.
    #[test]
    fn every_command_runs_inside_exec() {
        use crate::commands::command::{shards, Shards, IMPLEMENTED};
        use crate::store::hold_stats;
        for name in IMPLEMENTED {
            let sampled = SAMPLES.iter().any(|(sample, _, _)| sample == name);
            assert_eq!(
                sampled,
                !NEVER_QUEUED.contains(name),
                "{name} needs exactly one of: a sample, or a place in NEVER_QUEUED"
            );
        }
        for (name, setup, line) in SAMPLES {
            assert!(IMPLEMENTED.contains(name), "{name} is sampled but not implemented");
            // Two stores prepared alike: one runs the command in a
            // transaction, the other on its own.
            let transacted = Engine::new(Store::new(64));
            let plain = Engine::new(Store::new(64));
            // Three keys that are in three different shards of both.
            let mut keys: Vec<String> = Vec::new();
            for candidate in (0..).map(|i| format!("key{i}")) {
                let distinct = |engine: &Engine| {
                    let index = engine.store().shard_index(candidate.as_bytes());
                    keys.iter().all(|key| engine.store().shard_index(key.as_bytes()) != index)
                };
                if distinct(&transacted) && distinct(&plain) {
                    keys.push(candidate);
                    if keys.len() == 3 {
                        break;
                    }
                }
            }
            let named = |line: &str| {
                line.split(' ')
                    .map(|word| match word {
                        "A" => keys[0].as_str(),
                        "B" => keys[1].as_str(),
                        "C" => keys[2].as_str(),
                        word => word,
                    })
                    .collect::<Vec<_>>()
                    .join(" ")
            };
            let line = named(line);
            // `send`, for a line whose arguments may have a tab or a line
            // break in them, written `\t` and `\n`.
            let send = |engine: &Engine, client: &mut Client, line: &str| {
                let args: Vec<Bytes> = line
                    .split_whitespace()
                    .map(|part| Bytes::from(part.replace("\\t", "\t").replace("\\n", "\n")))
                    .collect();
                let mut reply = run_command(engine, client, &args).0;
                reply.make_resp2();
                reply
            };
            let mut client = Client::new();
            let mut other = Client::new();
            for prepare in *setup {
                let prepare = named(prepare);
                assert!(!matches!(send(&transacted, &mut client, &prepare), Resp::Error(_)), "{prepare}");
                send(&plain, &mut other, &prepare);
            }
            assert_eq!(send(&transacted, &mut client, "MULTI"), Resp::ok());
            assert_eq!(send(&transacted, &mut client, &line), queued(), "{line}");
            let Resp::Array(replies) = send(&transacted, &mut client, "EXEC") else {
                panic!("{line}: EXEC did not return an array");
            };
            let (borrows, unheld) = hold_stats();
            assert_eq!(replies.len(), 1, "{line}");
            assert_eq!(
                matches!(replies[0], Resp::Error(_)),
                SAMPLES_THAT_FAIL.contains(name),
                "{line}: {:?}",
                replies[0]
            );
            assert_eq!(unheld, 0, "{line} locked a shard the transaction did not hold");
            let args: Vec<Bytes> =
                line.split(' ').map(|part| Bytes::copy_from_slice(part.as_bytes())).collect();
            let storeless = shards(&args) == Shards::None;
            let cluster_disabled = matches!(&replies[0], Resp::Error(m) if m.as_ref() == CLUSTER_DISABLED_ERR.as_bytes());
            if !cluster_disabled {
                assert_eq!(borrows == 0, storeless, "{line} took {borrows} locks");
            }
            // The same command on its own gives the same reply (unless it
            // draws at random or reads the clock) and the same store.
            let alone = send(&plain, &mut other, &line);
            // (`SCRIPT DEBUG` and `MONITOR` are refused to a transaction and
            // to nobody else.)
            let varies = ["SPOP", "SRANDMEMBER", "HRANDFIELD", "TIME", "CLIENT|ID", "HELLO",
                "CLIENT|INFO", "CLIENT|LIST", "SCRIPT|DEBUG", "ACL|GENPASS", "MONITOR",
                "INFO", "SCAN", "KEYS", "EXPIRETIME", "PEXPIRETIME", "TTL", "PTTL",
                // Two engines may have started a second apart; and the
                // sample that asks for a replica waits for it when sent
                // alone, which nothing here could end. `VINFO` includes the
                // process-global `vset-uid`.
                "LASTSAVE", "WAIT", "WAITAOF", "VINFO"];
            // Sets and hashes list their members in an order of their own,
            // which differs from store to store.
            fn sorted(reply: &Resp) -> Resp {
                match reply {
                    Resp::Array(items) => {
                        let mut items: Vec<Resp> = items.iter().map(sorted).collect();
                        items.sort_by_key(|item| format!("{item:?}"));
                        Resp::Array(items)
                    }
                    other => other.clone(),
                }
            }
            if !varies.contains(name) {
                assert_eq!(sorted(&replies[0]), sorted(&alone), "{line}");
            }
            let contents = |engine: &Engine| {
                let mut keys = engine.store().keys(u64::MAX / 2, |_, _| true);
                keys.sort();
                keys.iter()
                    .map(|key| {
                        let args = [Bytes::from("TYPE"), key.clone()];
                        (key.clone(), engine.execute_at(&args, 0))
                    })
                    .collect::<Vec<_>>()
            };
            if *name != "SPOP" {
                assert_eq!(contents(&transacted), contents(&plain), "{line}");
            }
        }
    }

    // ------------------------------------------- protocols and pub/sub

    /// Another connection of the server `client` is connected to.
    fn peer_of(client: &Client) -> Client {
        Client::connect(&client.shared, None)
    }

    #[test]
    fn hello_3_switches_the_connection_to_resp3() {
        let engine = Engine::new(Store::new(4));
        let mut client = Client::new();
        for line in ["HSET h f v", "SADD s m", "ZADD z 1.5 m"] {
            wire(&engine, &mut client, line);
        }
        assert_eq!(wire(&engine, &mut client, "GET missing"), "$-1 ");
        assert_eq!(wire(&engine, &mut client, "HGETALL h"), "*2 $1 f $1 v ");
        assert_eq!(wire(&engine, &mut client, "ZSCORE z m"), "$3 1.5 ");
        assert_eq!(client.mode, PLAIN);
        let hello = |proto: u8, id: u64| {
            format!(
                "$6 server $5 redis $7 version ${} {REDIS_VERSION} $5 proto :{proto} $2 id :{id} \
                 $4 mode $10 standalone $4 role $6 master $7 modules *0 ",
                REDIS_VERSION.len()
            )
        };
        let id = client.id;
        assert_eq!(wire(&engine, &mut client, "HELLO 3"), format!("%7 {}", hello(3, id)));
        assert_eq!(client.mode, RESP3);
        for (line, reply) in [
            ("GET missing", "_ "),
            ("LPOP missing", "_ "),
            ("ZRANK z nope WITHSCORE", "_ "),
            ("MGET missing missing", "*2 _ _ "),
            ("HGETALL h", "%1 $1 f $1 v "),
            ("HGETALL missing", "%0 "),
            ("SMEMBERS s", "~1 $1 m "),
            ("SRANDMEMBER s 1", "*1 $1 m "),
            ("ZSCORE z m", ",1.5 "),
            ("ZRANGE z 0 -1 WITHSCORES", "*1 *2 $1 m ,1.5 "),
            ("ZRANGE z 0 -1", "*1 $1 m "),
            ("ZSCAN z 0", "*2 $1 0 *2 $1 m $3 1.5 "),
            ("ZPOPMIN z 1", "*1 *2 $1 m ,1.5 "),
            ("INFO keyspace", "=60 txt:# Keyspace db0:keys=2,expires=0,avg_ttl=0,subexpiry=0  "),
            ("CONFIG GET maxmemory", "%1 $9 maxmemory $1 0 "),
            ("CONFIG GET nosuch", "%0 "),
            ("CLIENT TRACKINGINFO", "%3 $5 flags ~1 $3 off $8 redirect :-1 $8 prefixes *0 "),
            ("COMMAND DOCS get", "%0 "),
            ("PING", "+PONG "),
        ] {
            assert_eq!(wire(&engine, &mut client, line), reply, "{line}");
        }
        // With no version HELLO keeps the protocol; a failed one too.
        assert_eq!(wire(&engine, &mut client, "HELLO"), format!("%7 {}", hello(3, id)));
        assert_eq!(
            wire(&engine, &mut client, "HELLO 2 AUTH nobody pw"),
            "-WRONGPASS invalid username-password pair or user is disabled. "
        );
        assert_eq!(wire(&engine, &mut client, "GET missing"), "_ ");
        assert!(wire(&engine, &mut client, "CLIENT INFO").contains(" resp=3 "));
        assert_eq!(wire(&engine, &mut client, "HELLO 2"), format!("*14 {}", hello(2, id)));
        assert_eq!(wire(&engine, &mut client, "GET missing"), "$-1 ");
        assert_eq!(client.mode, PLAIN);
        // RESET goes back to RESP2 as well.
        wire(&engine, &mut client, "HELLO 3 SETNAME conn");
        assert_eq!(wire(&engine, &mut client, "CLIENT GETNAME"), "$4 conn ");
        assert_eq!(wire(&engine, &mut client, "RESET"), "+RESET ");
        assert_eq!(wire(&engine, &mut client, "CLIENT GETNAME"), "$-1 ");
        assert_eq!(client.mode, PLAIN);
    }

    #[test]
    fn exec_writes_each_reply_in_the_protocol_of_its_moment() {
        let engine = Engine::new(Store::new(4));
        let mut client = Client::new();
        for line in ["MULTI", "GET missing", "HELLO 3", "GET missing", "HELLO 2", "GET missing"] {
            wire(&engine, &mut client, line);
        }
        let reply = wire(&engine, &mut client, "EXEC");
        assert!(reply.starts_with("*5 $-1 %7 $6 server "), "{reply}");
        assert!(reply.contains(" modules *0 _ *14 $6 server "), "{reply}");
        assert!(reply.ends_with(" modules *0 $-1 "), "{reply}");
        // A transaction that ends in RESP3 and aborts in it.
        for line in ["MULTI", "HELLO 3", "GET missing"] {
            wire(&engine, &mut client, line);
        }
        let reply = wire(&engine, &mut client, "EXEC");
        assert!(reply.starts_with("*2 %7 ") && reply.ends_with(" modules *0 _ "), "{reply}");
        wire(&engine, &mut client, "WATCH k");
        engine.execute(&[Bytes::from("SET"), Bytes::from("k"), Bytes::from("v")]);
        wire(&engine, &mut client, "MULTI");
        assert_eq!(wire(&engine, &mut client, "EXEC"), "_ ");
        assert_eq!(wire(&engine, &mut client, "MULTI"), "+OK ");
        assert_eq!(wire(&engine, &mut client, "SMEMBERS nokey"), "+QUEUED ");
        assert_eq!(wire(&engine, &mut client, "EXEC"), "*1 ~0 ");
    }

    const NOT_WHILE_SUBSCRIBED: &str = "only (P|S)SUBSCRIBE / (P|S)UNSUBSCRIBE / PING / QUIT / \
                                        RESET are allowed in this context ";

    #[test]
    fn messages_reach_subscribers_between_their_replies() {
        let engine = Engine::new(Store::new(4));
        let mut subscriber = Client::new();
        let mut publisher = peer_of(&subscriber);
        assert_eq!(
            wire(&engine, &mut subscriber, "SUBSCRIBE news sport news"),
            "*3 $9 subscribe $4 news :1 *3 $9 subscribe $5 sport :2 *3 $9 subscribe $4 news :2 "
        );
        assert_eq!(subscriber.mode, SUBSCRIBED | RESTRICTED);
        assert_eq!(wire(&engine, &mut publisher, "PUBLISH news hi"), ":1 ");
        assert_eq!(wire(&engine, &mut publisher, "PUBLISH other hi"), ":0 ");
        // The message is sent before the reply to the command that follows
        // it; PING answers a subscribed RESP2 connection in its own way.
        assert_eq!(
            wire(&engine, &mut subscriber, "PING"),
            "*3 $7 message $4 news $2 hi *2 $4 pong $0  "
        );
        assert_eq!(wire(&engine, &mut subscriber, "PING x"), "*2 $4 pong $1 x ");
        // Anything else is refused, once it is known to be a command.
        for (line, name) in [("GET k", "get"), ("CLIENT ID", "client|id"), ("MULTI", "multi"),
            ("PUBLISH news x", "publish"), ("PUBSUB CHANNELS", "pubsub|channels"),
            ("HELLO 3", "hello")]
        {
            assert_eq!(
                wire(&engine, &mut subscriber, line),
                format!("-ERR Can't execute '{name}': {NOT_WHILE_SUBSCRIBED}"),
            );
        }
        assert_eq!(
            wire(&engine, &mut subscriber, "NOSUCH k"),
            "-ERR unknown command 'NOSUCH', with args beginning with: 'k'  "
        );
        assert_eq!(
            wire(&engine, &mut subscriber, "GET"),
            "-ERR wrong number of arguments for 'get' command "
        );
        assert_eq!(
            wire(&engine, &mut subscriber, "CLIENT NOSUCH"),
            "-ERR unknown subcommand 'NOSUCH'. Try CLIENT HELP. "
        );
        // A pattern counts with the channels, and gets its own kind of
        // message, after the channel's.
        assert_eq!(wire(&engine, &mut subscriber, "PSUBSCRIBE n*"), "*3 $10 psubscribe $2 n* :3 ");
        assert_eq!(wire(&engine, &mut subscriber, "SSUBSCRIBE news"), "*3 $10 ssubscribe $4 news :1 ");
        assert_eq!(wire(&engine, &mut publisher, "PUBLISH news x"), ":2 ");
        assert_eq!(wire(&engine, &mut publisher, "SPUBLISH news s"), ":1 ");
        assert_eq!(wire(&engine, &mut publisher, "PUBSUB NUMSUB news nosuch"), "*4 $4 news :1 $6 nosuch :0 ");
        assert_eq!(wire(&engine, &mut publisher, "PUBSUB NUMPAT"), ":1 ");
        assert_eq!(wire(&engine, &mut publisher, "PUBSUB SHARDNUMSUB news"), "*2 $4 news :1 ");
        assert_eq!(wire(&engine, &mut publisher, "PUBSUB CHANNELS s*"), "*1 $5 sport ");
        assert_eq!(wire(&engine, &mut publisher, "PUBSUB SHARDCHANNELS"), "*1 $4 news ");
        assert_eq!(
            wire(&engine, &mut publisher, "PUBSUB CHANNELS a b"),
            "-ERR unknown subcommand or wrong number of arguments for 'CHANNELS'. Try PUBSUB HELP. "
        );
        assert!(wire(&engine, &mut publisher, "CLIENT LIST TYPE pubsub").contains(" flags=P db=0 sub=2 psub=1 ssub=1 "));
        // What was published before the subscriptions end is sent first.
        assert_eq!(
            wire(&engine, &mut subscriber, "UNSUBSCRIBE"),
            "*3 $7 message $4 news $1 x *4 $8 pmessage $2 n* $4 news $1 x *3 $8 smessage $4 news $1 s \
             *3 $11 unsubscribe $4 news :2 *3 $11 unsubscribe $5 sport :1 "
        );
        assert_eq!(wire(&engine, &mut subscriber, "UNSUBSCRIBE"), "*3 $11 unsubscribe $-1 :1 ");
        assert_eq!(
            wire(&engine, &mut subscriber, "PUNSUBSCRIBE n* nosuch"),
            "*3 $12 punsubscribe $2 n* :0 *3 $12 punsubscribe $6 nosuch :0 "
        );
        // Still subscribed to a shard channel, so still restricted.
        assert_eq!(subscriber.mode, SUBSCRIBED | RESTRICTED);
        assert_eq!(wire(&engine, &mut subscriber, "SUNSUBSCRIBE"), "*3 $12 sunsubscribe $4 news :0 ");
        assert_eq!(subscriber.mode, PLAIN);
        assert_eq!(wire(&engine, &mut subscriber, "GET k"), "$-1 ");
        assert_eq!(wire(&engine, &mut publisher, "PUBSUB CHANNELS"), "*0 ");
    }

    #[test]
    fn a_resp3_subscriber_gets_pushes_and_may_send_anything() {
        let engine = Engine::new(Store::new(4));
        let mut subscriber = Client::new();
        let mut publisher = peer_of(&subscriber);
        wire(&engine, &mut subscriber, "HELLO 3");
        assert_eq!(
            wire(&engine, &mut subscriber, "SUBSCRIBE a b"),
            ">3 $9 subscribe $1 a :1 >3 $9 subscribe $1 b :2 "
        );
        assert_eq!(subscriber.mode, RESP3 | SUBSCRIBED);
        assert_eq!(wire(&engine, &mut publisher, "PUBLISH a one"), ":1 ");
        assert_eq!(wire(&engine, &mut subscriber, "GET k"), ">3 $7 message $1 a $3 one _ ");
        // Its own message follows the reply to its PUBLISH.
        assert_eq!(wire(&engine, &mut subscriber, "PUBLISH b two"), ":1 >3 $7 message $1 b $3 two ");
        assert_eq!(wire(&engine, &mut subscriber, "PING"), "+PONG ");
        assert_eq!(wire(&engine, &mut subscriber, "UNSUBSCRIBE nosuch"), ">3 $11 unsubscribe $6 nosuch :2 ");
        // In a transaction the confirmations are where the replies would be.
        for line in ["MULTI", "SUBSCRIBE c", "PUBLISH c three", "PING"] {
            assert_eq!(wire(&engine, &mut subscriber, line), "+QUEUED ".replace("QUEUED", if line == "MULTI" { "OK" } else { "QUEUED" }));
        }
        assert_eq!(
            wire(&engine, &mut subscriber, "EXEC"),
            "*3 >3 $9 subscribe $1 c :3 :1 +PONG >3 $7 message $1 c $5 three "
        );
        // HELLO 2 is allowed, and leaves a RESP2 connection with
        // subscriptions; RESET ends them without a word.
        assert!(wire(&engine, &mut subscriber, "HELLO 2").starts_with("*14 "));
        assert_eq!(subscriber.mode, SUBSCRIBED | RESTRICTED);
        assert_eq!(wire(&engine, &mut publisher, "PUBLISH a four"), ":1 ");
        assert_eq!(wire(&engine, &mut subscriber, "RESET"), "*3 $7 message $1 a $4 four +RESET ");
        assert_eq!(subscriber.mode, PLAIN);
        assert_eq!(wire(&engine, &mut publisher, "PUBLISH a five"), ":0 ");
        // A connection that goes away takes its subscriptions with it.
        wire(&engine, &mut subscriber, "SUBSCRIBE a");
        wire(&engine, &mut subscriber, "PSUBSCRIBE a*");
        assert_eq!(wire(&engine, &mut publisher, "PUBLISH a six"), ":2 ");
        drop(subscriber);
        assert_eq!(wire(&engine, &mut publisher, "PUBLISH a seven"), ":0 ");
        assert_eq!(wire(&engine, &mut publisher, "PUBSUB NUMPAT"), ":0 ");
        assert_eq!(wire(&engine, &mut publisher, "CLIENT LIST").matches("id=").count(), 1);
    }

    #[test]
    fn a_resp2_transaction_that_subscribes() {
        let engine = Engine::new(Store::new(4));
        let mut client = Client::new();
        for line in ["SET k v", "MULTI", "SUBSCRIBE m1 m2", "PUBLISH m1 x", "PING", "GET k", "CLIENT INFO"] {
            wire(&engine, &mut client, line);
        }
        let reply = wire(&engine, &mut client, "EXEC");
        let (replies, info) = reply.split_once("id=").unwrap();
        assert_eq!(
            replies.rsplit_once('$').unwrap().0,
            "*5 *3 $9 subscribe $2 m1 :1 *3 $9 subscribe $2 m2 :2 :1 *2 $4 pong $0  $1 v "
        );
        assert!(info.contains(" flags=Px db=0 sub=2 psub=0 ssub=0 multi=5 watch=0 "), "{info}");
        assert!(info.contains(" cmd=exec "), "{info}");
        assert!(info.ends_with("\n *3 $7 message $2 m1 $1 x "), "{info}");
        assert_eq!(
            wire(&engine, &mut client, "MULTI"),
            format!("-ERR Can't execute 'multi': {NOT_WHILE_SUBSCRIBED}")
        );
    }

    #[test]
    fn client_reply_silences_replies_and_not_messages() {
        let engine = Engine::new(Store::new(4));
        let mut client = Client::new();
        assert_eq!(wire(&engine, &mut client, "CLIENT REPLY OFF"), "");
        assert_eq!(client.mode, SILENT);
        assert_eq!(wire(&engine, &mut client, "PING"), "");
        assert_eq!(wire(&engine, &mut client, "SET k v"), "");
        assert_eq!(wire(&engine, &mut client, "CLIENT REPLY SKIP"), "");
        assert_eq!(wire(&engine, &mut client, "NOSUCH"), "");
        assert_eq!(wire(&engine, &mut client, "SUBSCRIBE r"), "*3 $9 subscribe $1 r :1 ");
        let mut publisher = peer_of(&client);
        wire(&engine, &mut publisher, "PUBLISH r m");
        assert_eq!(wire(&engine, &mut client, "PING"), "*3 $7 message $1 r $1 m ");
        assert_eq!(wire(&engine, &mut client, "UNSUBSCRIBE"), "*3 $11 unsubscribe $1 r :0 ");
        assert_eq!(wire(&engine, &mut client, "CLIENT REPLY ON"), "+OK ");
        assert_eq!(client.mode, PLAIN);
        assert_eq!(wire(&engine, &mut client, "GET k"), "$1 v ");
        // SKIP: no reply to itself or to the next command.
        assert_eq!(wire(&engine, &mut client, "CLIENT REPLY SKIP"), "");
        assert_eq!(wire(&engine, &mut client, "CLIENT REPLY SKIP"), "");
        assert_eq!(wire(&engine, &mut client, "PING a"), "");
        assert_eq!(wire(&engine, &mut client, "PING b"), "$1 b ");
        assert_eq!(client.mode, PLAIN);
        assert_eq!(wire(&engine, &mut client, "CLIENT REPLY SKIP"), "");
        assert_eq!(wire(&engine, &mut client, "CLIENT REPLY ON"), "+OK ");
        assert_eq!(wire(&engine, &mut client, "PING"), "+PONG ");
        // A transaction's reply is cut where the transaction turns replies
        // off: the length it started with stays, as on the reference.
        for line in ["MULTI", "PING", "CLIENT REPLY OFF", "PING"] {
            wire(&engine, &mut client, line);
        }
        assert_eq!(wire(&engine, &mut client, "EXEC"), "*3 +PONG ");
        assert_eq!(wire(&engine, &mut client, "PING"), "");
        // And one that turns them on starts where it does.
        for line in ["MULTI", "PING", "CLIENT REPLY ON", "PING"] {
            assert_eq!(wire(&engine, &mut client, line), "");
        }
        assert_eq!(wire(&engine, &mut client, "EXEC"), "+OK +PONG ");
        // SKIP has no reply of its own, and skips the command after EXEC.
        for line in ["MULTI", "PING", "CLIENT REPLY SKIP", "PING x"] {
            wire(&engine, &mut client, line);
        }
        assert_eq!(wire(&engine, &mut client, "EXEC"), "*3 +PONG $1 x ");
        assert_eq!(wire(&engine, &mut client, "PING a"), "");
        assert_eq!(wire(&engine, &mut client, "PING b"), "$1 b ");
        // Neither has a password that was refused, on the reference.
        for line in ["MULTI", "AUTH nobody pw", "HELLO 3 AUTH nobody pw", "PING"] {
            wire(&engine, &mut client, line);
        }
        assert_eq!(wire(&engine, &mut client, "EXEC"), "*3 +PONG ");
        wire(&engine, &mut client, "CLIENT REPLY OFF");
        assert_eq!(wire(&engine, &mut client, "PING"), "");
        assert_eq!(wire(&engine, &mut client, "RESET"), "+RESET ");
        assert_eq!(wire(&engine, &mut client, "CLIENT REPLY maybe"), "-ERR syntax error ");
    }

    #[test]
    fn client_list_and_kill_see_the_other_connections() {
        let engine = Engine::new(Store::new(4));
        let mut alice = Client::new();
        let mut bob = peer_of(&alice);
        for line in ["CLIENT SETNAME alice", "CLIENT SETINFO lib-name lib", "CLIENT NO-EVICT on",
            "CLIENT NO-TOUCH on", "WATCH a b", "MULTI", "SET k v"]
        {
            wire(&engine, &mut alice, line);
        }
        let list = wire(&engine, &mut bob, "CLIENT LIST");
        let lines: Vec<&str> = list.split('\n').collect();
        assert_eq!(lines.len(), 3, "{list}");
        assert!(lines[0].contains(&format!("id={} addr= laddr= fd=-1 name=alice age=", alice.id)));
        assert!(lines[0].contains(" flags=xeT db=0 sub=0 psub=0 ssub=0 multi=1 watch=2 "), "{list}");
        assert!(lines[0].contains(" cmd=NULL user=default redir=-1 resp=2 lib-name=lib lib-ver= "));
        assert!(lines[1].starts_with(&format!("id={} addr= laddr= fd=-1 name= age=", bob.id)));
        assert!(lines[1].contains(" flags=N db=0 sub=0 psub=0 ssub=0 multi=-1 watch=0 "), "{list}");
        assert!(lines[1].contains(" cmd=client|list user=default redir=-1 resp=2 lib-name= lib-ver= "));
        // Alice's own view of herself is the same line, but for the command.
        let info = wire(&engine, &mut alice, "DISCARD");
        assert_eq!(info, "+OK ");
        let info = wire(&engine, &mut alice, "CLIENT INFO");
        assert!(info.contains(" name=alice ") && info.contains(" flags=eT ") && info.ends_with("\n "));
        assert!(info.contains(" multi=-1 watch=0 ") && info.contains(" cmd=client|info "));
        // Filters.
        let only = |list: String| list.matches("id=").count();
        assert_eq!(only(wire(&engine, &mut bob, "CLIENT LIST TYPE normal")), 2);
        assert_eq!(wire(&engine, &mut bob, "CLIENT LIST TYPE pubsub"), "$0  ");
        assert_eq!(wire(&engine, &mut bob, "CLIENT LIST TYPE replica"), "$0  ");
        assert_eq!(only(wire(&engine, &mut bob, &format!("client list id {} 0 -1", alice.id))), 1);
        for (line, error) in [
            ("CLIENT LIST TYPE bogus", "ERR Unknown client type 'bogus'"),
            ("CLIENT LIST TYPE", "ERR syntax error"),
            ("CLIENT LIST ID", "ERR syntax error"),
            ("CLIENT LIST ID 1 abc", "ERR Invalid client ID"),
            ("CLIENT LIST TYPE normal ID 1", "ERR syntax error"),
            ("CLIENT LIST USER default", "ERR syntax error"),
            ("CLIENT INFO x", "ERR wrong number of arguments for 'client|info' command"),
            ("CLIENT KILL", "ERR wrong number of arguments for 'client|kill' command"),
            ("CLIENT KILL 1.2.3.4:5", "ERR No such client"),
            ("CLIENT KILL ID abc", "ERR client-id should be greater than 0"),
            ("CLIENT KILL ID 0", "ERR client-id should be greater than 0"),
            ("CLIENT KILL BOGUS x", "ERR syntax error"),
            ("CLIENT KILL a b c", "ERR syntax error"),
            ("CLIENT KILL TYPE bogus", "ERR Unknown client type 'bogus'"),
            ("CLIENT KILL USER nosuch", "ERR No such user 'nosuch'"),
            ("CLIENT KILL SKIPME maybe", "ERR syntax error"),
            ("CLIENT KILL MAXAGE abc", "ERR maxage is not an integer or out of range"),
            ("CLIENT KILL MAXAGE 0", "ERR maxage should be greater than 0"),
            ("CLIENT PAUSE abc", "ERR timeout is not an integer or out of range"),
            ("CLIENT PAUSE -1", "ERR timeout is negative"),
            ("CLIENT PAUSE 10 BOGUS", "ERR CLIENT PAUSE mode must be WRITE or ALL"),
            ("CLIENT PAUSE 10 all x", "ERR unknown subcommand or wrong number of arguments for 'PAUSE'. Try CLIENT HELP."),
            ("CLIENT UNBLOCK abc", "ERR value is not an integer or out of range"),
            ("CLIENT UNBLOCK 1 BOGUS", "ERR CLIENT UNBLOCK reason should be TIMEOUT or ERROR"),
            ("CLIENT NO-EVICT maybe", "ERR syntax error"),
            ("CLIENT TRACKING maybe", "ERR syntax error"),
            ("CLIENT TRACKING on BOGUS", "ERR syntax error"),
            ("CLIENT TRACKING on PREFIX a", "ERR PREFIX option requires BCAST mode to be enabled"),
            ("CLIENT TRACKING on OPTIN OPTOUT", "ERR You can't specify both OPTIN mode and OPTOUT mode"),
            ("CLIENT TRACKING on BCAST OPTIN", "ERR OPTIN and OPTOUT are not compatible with BCAST"),
            ("CLIENT TRACKING off REDIRECT 999999999", "ERR The client ID you want redirect to does not exist"),
            ("CLIENT TRACKING on REDIRECT abc", "ERR value is not an integer or out of range"),
            ("CLIENT CACHING yes", "ERR CLIENT CACHING can be called only when the client is in tracking mode with OPTIN or OPTOUT mode enabled"),
        ] {
            assert_eq!(wire(&engine, &mut bob, line), format!("-{error} "), "{line}");
        }
        for (line, reply) in [
            ("CLIENT TRACKING on", "+OK "),
            ("CLIENT GETREDIR", ":0 "),
            ("CLIENT TRACKINGINFO", "*6 $5 flags *1 $2 on $8 redirect :0 $8 prefixes *0 "),
            ("CLIENT TRACKING off", "+OK "),
            ("CLIENT TRACKING off BCAST PREFIX a", "+OK "),
            ("CLIENT GETREDIR", ":-1 "),
            ("CLIENT TRACKINGINFO", "*6 $5 flags *1 $3 off $8 redirect :-1 $8 prefixes *0 "),
            ("CLIENT PAUSE 0 write", "+OK "),
            ("CLIENT UNPAUSE", "+OK "),
            ("CLIENT UNBLOCK 1 error", ":0 "),
            ("CLIENT KILL ID 999999999", ":0 "),
            ("CLIENT KILL TYPE pubsub", ":0 "),
            ("CLIENT KILL MAXAGE 100000", ":0 "),
            ("CLIENT KILL ADDR 1.2.3.4:5 LADDR 1.2.3.4:6", ":0 "),
            ("CLIENT KILL USER default SKIPME yes ID 999999999", ":0 "),
        ] {
            assert_eq!(wire(&engine, &mut bob, line), reply, "{line}");
        }
        assert!(wire(&engine, &mut bob, "CLIENT HELP").starts_with("*58 +CLIENT <subcommand> "));
        assert!(wire(&engine, &mut bob, "PUBSUB HELP").starts_with("*14 +PUBSUB <subcommand> "));
        // Killing another connection tells it through its mailbox; killing
        // oneself is answered first.
        assert_eq!(wire(&engine, &mut bob, &format!("CLIENT KILL ID {}", alice.id)), ":1 ");
        assert!(matches!(alice.events.try_recv(), Ok(Event::Kill)));
        let args = [Bytes::from("CLIENT"), Bytes::from("KILL"), Bytes::from("TYPE"),
            Bytes::from("normal"), Bytes::from("SKIPME"), Bytes::from("no")];
        let mut output = BytesMut::new();
        let mut large = LargeOut::new();
        let (_, next) = answer(&engine, &mut bob, &args, &mut output, &mut large);
        assert_eq!(next, Next::Close);
        assert_eq!(&output[..], b":2\r\n");
    }

    #[test]
    fn other_commands_go_to_the_engine() {
        let mut client = Client::new();
        for line in ["GET k", "SET k v", "UNLINK k", "PING", "INFO", "QUIT", "CONF"] {
            assert_eq!(connection(&mut client, line), None, "{line}");
        }
    }

    #[test]
    fn stored_state_does_not_pin_read_buffer() {
        fn assert_outside(reply: &Resp, range: &std::ops::Range<usize>, label: &str) {
            match reply {
                Resp::Simple(b)
                | Resp::Error(b)
                | Resp::Bulk(b)
                | Resp::Double(b)
                | Resp::Verbatim(b)
                | Resp::BigNumber(b)
                | Resp::Wire(b) => {
                    if !b.is_empty() {
                        let ptr = b.as_ptr() as usize;
                        assert!(
                            !range.contains(&ptr),
                            "{label} retained a slice inside the 64 KiB read buffer: {:?}",
                            String::from_utf8_lossy(b)
                        );
                    }
                }
                Resp::Array(items)
                | Resp::Map(items)
                | Resp::Set(items)
                | Resp::Pairs(items)
                | Resp::Keyed(items)
                | Resp::Push(items)
                | Resp::Several(items) => {
                    for item in items {
                        assert_outside(item, range, label);
                    }
                }
                Resp::Either(forms) => {
                    assert_outside(&forms.0, range, label);
                    assert_outside(&forms.1, range, label);
                }
                Resp::Integer(_) | Resp::Boolean(_) | Resp::Null | Resp::NullArray => {}
            }
        }

        let engine = Engine::new(Store::new(4));
        // Log every command into SLOWLOG so SLOWLOG argument/name retention is tested too.
        engine.diagnostics().set(diagnostics::Setting::slower_than(0));

        let mut admin = Client::new();
        let mut restricted = peer_of(&admin);

        // Build one 64 KiB BytesMut read buffer holding all commands, plus a 1-byte
        // sentinel sharing the same backing allocation so `try_into_mut()` afterwards
        // proves zero references to the 64 KiB buffer remain anywhere.
        let mut buf = BytesMut::with_capacity(64 * 1024);
        let base = buf.as_ptr() as usize;
        let range = base..base + buf.capacity();
        buf.put_u8(b'!');
        let sentinel = buf.split_to(1).freeze();
        assert!(range.contains(&(sentinel.as_ptr() as usize)));

        let admin_commands: &[&[&str]] = &[
            &["CLIENT", "SETNAME", "admin_conn"],
            &["ARSET", "arr_key", "0", "short", "longer_array_element_value"],
            &["VADD", "vec_key", "VALUES", "3", "1", "2", "3", "elem_one", "SETATTR", "{\"tag\":\"initial\"}"],
            &["VSETATTR", "vec_key", "elem_one", "{\"tag\":\"updated\"}"],
            &[
                "ACL",
                "SETUSER",
                "limited",
                "on",
                ">pw",
                "~allowed:*",
                "&chan_ok:*",
                "+get",
                "+subscribe",
                "+psubscribe",
            ],
            &["CLIENT", "TRACKING", "ON", "BCAST", "PREFIX", "tracked_prefix:"],
        ];
        for cmd in admin_commands {
            buf.extend_from_slice(&command(cmd));
        }

        let mut restricted_offset = buf.len();
        let restricted_commands: &[&[&str]] = &[
            &["AUTH", "limited", "pw"],
            // Denied on key -> recorded in ACL LOG with Reason::Key
            &["GET", "forbidden_key"],
            // Denied on channel -> recorded in ACL LOG with Reason::Channel
            &["SUBSCRIBE", "forbidden_channel"],
        ];
        for cmd in restricted_commands {
            buf.extend_from_slice(&command(cmd));
        }

        let mut admin_input = buf.split_to(restricted_offset);
        restricted_offset = buf.len();
        let mut restricted_input = buf.split_to(restricted_offset);
        drop(buf);

        let mut parser = CommandParser::new();
        let mut output = BytesMut::new();
        let mut large = LargeOut::new();
        while let Some(args) = parser.next(&mut admin_input).unwrap() {
            for arg in args {
                assert!(range.contains(&(arg.as_ptr() as usize)));
            }
            answer(&engine, &mut admin, args, &mut output, &mut large);
            output.clear();
            large.clear();
        }
        drop(parser);
        drop(admin_input);

        let mut parser = CommandParser::new();
        while let Some(args) = parser.next(&mut restricted_input).unwrap() {
            for arg in args {
                assert!(range.contains(&(arg.as_ptr() as usize)));
            }
            answer(&engine, &mut restricted, args, &mut output, &mut large);
            output.clear();
            large.clear();
        }
        drop(parser);
        drop(restricted_input);
        drop(output);

        // Inspect stored state across ARSET, VADD/VSETATTR, ACL SETUSER, ACL LOG,
        // SLOWLOG, and CLIENT TRACKING PREFIX while `sentinel` still holds the
        // 64 KiB buffer's address range open (preventing address reuse).
        let ar_reply = engine.execute(&[
            Bytes::from_static(b"ARGETRANGE"),
            Bytes::from_static(b"arr_key"),
            Bytes::from_static(b"0"),
            Bytes::from_static(b"1"),
        ]);
        assert_outside(&ar_reply, &range, "ARSET");

        let vrange_reply = engine.execute(&[
            Bytes::from_static(b"VRANGE"),
            Bytes::from_static(b"vec_key"),
            Bytes::from_static(b"-"),
            Bytes::from_static(b"+"),
        ]);
        assert_outside(&vrange_reply, &range, "VADD element");
        let vattr_reply = engine.execute(&[
            Bytes::from_static(b"VGETATTR"),
            Bytes::from_static(b"vec_key"),
            Bytes::from_static(b"elem_one"),
        ]);
        assert_eq!(vattr_reply, Resp::Bulk(Bytes::from_static(b"{\"tag\":\"updated\"}")));
        assert_outside(&vattr_reply, &range, "VSETATTR");

        let acl_user = connection_command(
            &engine,
            &mut admin,
            &[
                Bytes::from_static(b"ACL"),
                Bytes::from_static(b"GETUSER"),
                Bytes::from_static(b"limited"),
            ],
        )
        .unwrap();
        assert_outside(&acl_user, &range, "ACL SETUSER");

        let acl_log = connection_command(
            &engine,
            &mut admin,
            &[Bytes::from_static(b"ACL"), Bytes::from_static(b"LOG")],
        )
        .unwrap();
        assert!(matches!(&acl_log, Resp::Array(entries) if entries.len() >= 2));
        assert_outside(&acl_log, &range, "ACL LOG");

        let slowlog = connection_command(
            &engine,
            &mut admin,
            &[Bytes::from_static(b"SLOWLOG"), Bytes::from_static(b"GET")],
        )
        .unwrap();
        assert!(matches!(&slowlog, Resp::Array(entries) if !entries.is_empty()));
        assert_outside(&slowlog, &range, "SLOWLOG");

        let tracking_info = connection_command(
            &engine,
            &mut admin,
            &[Bytes::from_static(b"CLIENT"), Bytes::from_static(b"TRACKINGINFO")],
        )
        .unwrap();
        assert_outside(&tracking_info, &range, "CLIENT TRACKING PREFIX");

        // Now verify sole ownership of the 64 KiB backing buffer: if any Bytes
        // slice from `args` had been `.clone()`d into long-lived state without
        // copying, `ref_cnt` would be > 1 and `try_into_mut()` would fail!
        assert!(
            sentinel.try_into_mut().is_ok(),
            "64 KiB read buffer is still pinned by long-lived server or store state"
        );
    }

    #[test]
    fn himport_fieldsets_are_isolated_per_connection_reset_transacted_and_scripted() {
        let engine = Engine::new(Store::new(4));
        let mut c1 = Client::new();
        let mut c2 = peer_of(&c1);

        // Connection 1 prepares a fieldset; connection 2 cannot see or discard it.
        assert_eq!(send(&engine, &mut c1, "HIMPORT PREPARE fs b a c"), Resp::ok());
        assert_eq!(
            send(&engine, &mut c2, "HIMPORT SET h fs 1 2 3"),
            Resp::error("ERR no such fieldset")
        );
        assert_eq!(send(&engine, &mut c2, "HIMPORT DISCARD fs"), Resp::Integer(0));
        assert_eq!(send(&engine, &mut c2, "HIMPORT DISCARDALL"), Resp::Integer(0));

        // Connection 2 prepares its own fieldset of the same name with different fields.
        assert_eq!(send(&engine, &mut c2, "HIMPORT PREPARE fs x y"), Resp::ok());
        assert_eq!(send(&engine, &mut c1, "HIMPORT SET h1 fs 10 20 30"), Resp::ok());
        assert_eq!(send(&engine, &mut c2, "HIMPORT SET h2 fs 7 8"), Resp::ok());
        assert_eq!(
            send(&engine, &mut c1, "HMGET h1 b a c"),
            Resp::Array(vec![Resp::bulk("10"), Resp::bulk("20"), Resp::bulk("30")])
        );
        assert_eq!(
            send(&engine, &mut c2, "HMGET h2 x y"),
            Resp::Array(vec![Resp::bulk("7"), Resp::bulk("8")])
        );

        // RESET clears the connection's fieldsets without touching peers.
        assert_eq!(send(&engine, &mut c2, "RESET"), Resp::simple("RESET"));
        assert_eq!(
            send(&engine, &mut c2, "HIMPORT SET h2 fs 1 2"),
            Resp::error("ERR no such fieldset")
        );
        assert_eq!(send(&engine, &mut c2, "HIMPORT DISCARDALL"), Resp::Integer(0));
        assert_eq!(send(&engine, &mut c1, "HIMPORT SET h1_ok fs 1 2 3"), Resp::ok());

        // MULTI / EXEC queues and executes all four HIMPORT subcommands.
        assert_eq!(send(&engine, &mut c2, "MULTI"), Resp::ok());
        assert_eq!(send(&engine, &mut c2, "HIMPORT PREPARE txfs f1 f2"), queued());
        assert_eq!(send(&engine, &mut c2, "HIMPORT SET txh txfs a b"), queued());
        assert_eq!(send(&engine, &mut c2, "HIMPORT DISCARD txfs"), queued());
        assert_eq!(
            send(&engine, &mut c2, "EXEC"),
            Resp::Array(vec![Resp::ok(), Resp::ok(), Resp::Integer(1)])
        );
        assert_eq!(
            send(&engine, &mut c2, "HMGET txh f1 f2"),
            Resp::Array(vec![Resp::bulk("a"), Resp::bulk("b")])
        );

        // WATCH and CLIENT TRACKING both hear of HIMPORT SET writes.
        let mut tracker = peer_of(&c1);
        wire(&engine, &mut tracker, "HELLO 3");
        wire(&engine, &mut tracker, "CLIENT TRACKING on");
        assert_eq!(wire(&engine, &mut tracker, "HGET txh f1"), "$1 a ");
        assert_eq!(send(&engine, &mut c2, "WATCH txh"), Resp::ok());
        assert_eq!(send(&engine, &mut c1, "HIMPORT SET txh fs 9 8 7"), Resp::ok());
        assert_eq!(
            wire(&engine, &mut tracker, "PING"),
            ">2 $10 invalidate *1 $3 txh +PONG "
        );
        assert_eq!(send(&engine, &mut c2, "MULTI"), Resp::ok());
        assert_eq!(send(&engine, &mut c2, "PING"), queued());
        assert_eq!(send(&engine, &mut c2, "EXEC"), Resp::NullArray);

        // Lua EVAL supports HIMPORT and EVAL_RO rejects HIMPORT SET.
        let eval_args = [
            Bytes::from_static(b"EVAL"),
            Bytes::from_static(
                b"redis.call('HIMPORT','PREPARE','lfs','k2','k1'); \
                  redis.call('HIMPORT','SET',KEYS[1],'lfs',ARGV[1],ARGV[2]); \
                  return redis.call('HIMPORT','DISCARD','lfs')",
            ),
            Bytes::from_static(b"1"),
            Bytes::from_static(b"luah"),
            Bytes::from_static(b"v2"),
            Bytes::from_static(b"v1"),
        ];
        assert_eq!(run_command(&engine, &mut c1, &eval_args).0, Resp::Integer(1));
        assert_eq!(
            send(&engine, &mut c1, "HMGET luah k2 k1"),
            Resp::Array(vec![Resp::bulk("v2"), Resp::bulk("v1")])
        );
        let eval_ro_args = [
            Bytes::from_static(b"EVAL_RO"),
            Bytes::from_static(b"return redis.pcall('HIMPORT','SET',KEYS[1],'lfs','1')"),
            Bytes::from_static(b"1"),
            Bytes::from_static(b"luah"),
        ];
        assert_eq!(
            run_command(&engine, &mut c1, &eval_ro_args).0,
            Resp::error("ERR Write commands are not allowed from read-only scripts.")
        );
    }
}
