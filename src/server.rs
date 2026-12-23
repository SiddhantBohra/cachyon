//! The TCP server: accepts connections and runs each client's commands.

use crate::commands::keyspace::{
    attribute_error, glob_match, is_library_attribute, is_plain_token, token_error,
    unknown_client_subcommand, REDIS_VERSION,
};
use crate::commands::owned;
use crate::engine::{c_str, error_from_bytes, parse_i64, wrong_arity, Reply, SYNTAX};
use crate::engine::Engine;
use crate::persist::Ticket;
use crate::resp::{CommandParser, ParseError, Resp};
use crate::store::{now_ms, Watch};
use crate::transaction::{exec_abort, EXEC_ABORT};
use bytes::{Bytes, BytesMut};
use std::future::Future;
use std::io;
use std::sync::atomic::{AtomicU64, AtomicUsize, Ordering};
use std::sync::Arc;
use std::time::Duration;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream};
use tokio::sync::watch;
use tokio::task::JoinSet;

/// Replies are flushed once this many bytes are waiting, so a long pipeline
/// cannot grow the reply buffer without bound.
const FLUSH_AT: usize = 64 * 1024;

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
fn make_room(input: &mut BytesMut, grown: &mut bool) {
    if input.capacity() - input.len() < MIN_READ {
        input.reserve(MIN_READ);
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
    stop: watch::Receiver<bool>,
) -> io::Result<Close> {
    socket.set_nodelay(true)?;
    // The parser keeps its place between reads; each finished command leaves
    // `input` as a shared slice of its buffer, so `input` holds the
    // unfinished command (from its first byte) plus whatever follows it.
    let mut parser = CommandParser::new();
    let mut input = BytesMut::with_capacity(READ_BUFFER);
    let mut input_grown = false;
    let mut output = BytesMut::with_capacity(WRITE_BUFFER);
    // The latest log record behind a reply in `output`: replies may only be
    // sent once it is durable (always `None` without persistence).
    let mut unsynced = None;
    // What the connection commands (HELLO, AUTH, RESET, CLIENT) answer from,
    // and the connection's transaction. Dropped however this function ends
    // (an error, or the task being aborted at shutdown), which is when the
    // keys the connection still watches are let go.
    let mut session = Session {
        engine,
        client: Client::new(),
    };
    // Waits for shutdown while the connection waits for input. Created once
    // and reused: waiting registers the connection with the shutdown signal,
    // whose waiter list is shared by every connection behind one lock, so
    // creating it for every read would take that lock twice per request.
    let mut stop_wait = stop.clone();
    let stopping = stop_wait.wait_for(|&stopping| stopping);
    tokio::pin!(stopping);
    loop {
        // Run every complete command already received, then send the replies
        // together: a pipelined batch costs one write.
        loop {
            // At shutdown, finish only the command that was running. The
            // flag is only ever set once, so "changed" means "stopping"; this
            // is a single atomic load.
            if stop.has_changed().unwrap_or(true) {
                engine.durable(unsynced.take()).await;
                socket.write_all(&output).await?;
                return Ok(Close::Linger);
            }
            match parser.next(&mut input) {
                Ok(Some(args)) => {
                    let Some(name) = args.first() else { continue };
                    if name.eq_ignore_ascii_case(b"QUIT") {
                        Resp::ok().encode(&mut output);
                        engine.durable(unsynced.take()).await;
                        socket.write_all(&output).await?;
                        return Ok(Close::Linger);
                    }
                    let (reply, ticket) = run_command(engine, &mut session.client, args);
                    reply.encode(&mut output);
                    unsynced = unsynced.max(ticket);
                    if output.len() >= FLUSH_AT {
                        engine.durable(unsynced.take()).await;
                        socket.write_all(&output).await?;
                        clear_output(&mut output);
                    }
                }
                Ok(None) => break,
                // `next` reports a partial command as `Ok(None)`, but a
                // future implementation might not.
                Err(ParseError::Incomplete) => break,
                Err(ParseError::Invalid(reason)) => {
                    Resp::error(format!("ERR Protocol error: {reason}")).encode(&mut output);
                    engine.durable(unsynced.take()).await;
                    socket.write_all(&output).await?;
                    return Ok(Close::Linger);
                }
            }
        }
        if !output.is_empty() {
            engine.durable(unsynced.take()).await;
            socket.write_all(&output).await?;
            clear_output(&mut output);
        }
        shrink_input(&mut input, &mut input_grown);
        make_room(&mut input, &mut input_grown);
        tokio::select! {
            read = socket.read_buf(&mut input) => {
                if read? == 0 {
                    return Ok(Close::Now);
                }
            }
            // Shutting down while waiting for a client: nothing is running
            // and every reply has been sent.
            _ = &mut stopping => return Ok(Close::Now),
        }
    }
}

/// Run one command of a connection: the transaction commands and a
/// transaction's queueing first, then the connection commands, and the
/// engine for everything else. The reply may be sent once the ticket, if
/// any, is durable.
fn run_command(engine: &Engine, client: &mut Client, args: &[Bytes]) -> (Resp, Option<Ticket>) {
    if let Some(done) = transaction_command(engine, client, args) {
        return done;
    }
    match connection_command(client, args) {
        Some(reply) => (reply, None),
        None => engine.execute_deferred(args),
    }
}

/// A connection's [`Client`] with the engine it runs on, so that what the
/// engine keeps for the connection is given back when the connection ends,
/// however it ends: dropping this lets go of the watched keys. State added
/// to `Client` that the engine (or anything shared) must hear the end of
/// belongs in this `Drop`.
struct Session<'a> {
    engine: &'a Engine,
    client: Client,
}

impl Drop for Session<'_> {
    fn drop(&mut self) {
        self.engine.unwatch(&mut self.client.watches);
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
    let reply = |reply: Resp| Some((reply, None));
    let arguments = args.len() - 1;
    let Some(multi) = client.multi.as_mut() else {
        return match kind? {
            TransactionCommand::Multi if arguments != 0 => reply(wrong_arity("multi")),
            TransactionCommand::Multi => {
                client.multi = Some(Multi::default());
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
                engine.watch(&args[1..], &mut client.watches);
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
    match kind {
        Some(TransactionCommand::Exec) => {
            let multi = client.multi.take()?;
            let mut watches = std::mem::take(&mut client.watches);
            if multi.failed {
                engine.unwatch(&mut watches);
                return reply(Resp::error(EXEC_ABORT));
            }
            Some(engine.exec(&multi.queue, &mut watches, |args| {
                connection_command(client, args)
            }))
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
            reply(Resp::simple("QUEUED"))
        }
    }
}

// ------------------------------------------------- connection commands

/// What the server remembers about one connection: the state the connection
/// commands read and write. The engine knows nothing about connections, so
/// HELLO, AUTH, RESET and CLIENT are answered here instead.
struct Client {
    /// Reported by CLIENT ID and HELLO; unique among the connections of one
    /// run of the server.
    id: u64,
    /// CLIENT SETNAME, which RESET clears. An empty name is no name.
    name: Option<Bytes>,
    /// CLIENT SETINFO's lib-name and lib-ver, which RESET leaves alone.
    /// Nothing reports them back yet (only CLIENT INFO and CLIENT LIST would,
    /// and Cachyon has neither), so the tests are their only reader.
    #[cfg_attr(not(test), allow(dead_code))]
    lib_name: Option<Bytes>,
    #[cfg_attr(not(test), allow(dead_code))]
    lib_ver: Option<Bytes>,
    /// The transaction being queued, between MULTI and EXEC.
    multi: Option<Multi>,
    /// The keys WATCH registered with the engine, which must hear of their
    /// end: EXEC, DISCARD, UNWATCH and RESET tell it, and [`Session`] does
    /// when the connection goes away.
    watches: Vec<Watch>,
}

/// Where the next connection id comes from. Redis hands them out in order from
/// 1 and does not reuse them while the server runs.
static NEXT_ID: AtomicU64 = AtomicU64::new(1);

impl Client {
    fn new() -> Client {
        Client {
            id: NEXT_ID.fetch_add(1, Ordering::Relaxed),
            name: None,
            lib_name: None,
            lib_ver: None,
            multi: None,
            watches: Vec::new(),
        }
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
}

/// Answer `args` if the server owns it — the connection commands (HELLO, AUTH,
/// RESET, CLIENT) and CONFIG — and return the reply; `None` means the engine
/// runs the command. None of these touch the store, so answering them here
/// keeps them out of the journal.
fn connection_command(client: &mut Client, args: &[Bytes]) -> Option<Resp> {
    let (name, rest) = args.split_first()?;
    let reply = if name.eq_ignore_ascii_case(b"HELLO") {
        hello(client, rest)
    } else if name.eq_ignore_ascii_case(b"AUTH") {
        auth(rest)
    } else if name.eq_ignore_ascii_case(b"RESET") {
        reset(client, rest)
    } else if name.eq_ignore_ascii_case(b"CLIENT") {
        client_command(client, rest)
    } else if name.eq_ignore_ascii_case(b"CONFIG") {
        config(rest)
    } else {
        return None;
    };
    Some(reply.unwrap_or_else(|error| error))
}

/// `HELLO [protover [AUTH user pass] [SETNAME name]]`
///
/// The reply describes the connection and the server, its version the one INFO
/// reports. RESP3 is refused with `NOPROTO`: [`crate::resp`] speaks RESP2 only,
/// and a client told NOPROTO falls back to RESP2, which is the truth here,
/// where an array dressed up as a map would desynchronise it.
fn hello(client: &mut Client, args: &[Bytes]) -> Reply {
    let mut options = args;
    if let Some((version, rest)) = args.split_first() {
        // The version is read as a canonical integer (so `+2` and `02` are
        // refused) and comes before any option.
        match parse_i64(version) {
            None => {
                return Err(Resp::error(
                    "ERR Protocol version is not an integer or out of range",
                ))
            }
            Some(2) => options = rest,
            Some(_) => return Err(Resp::error("NOPROTO unsupported protocol version")),
        }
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
        check_password(user, secret)?;
    }
    if let Some(name) = setname {
        client.set_name(name);
    }
    Ok(hello_reply(client))
}

/// HELLO's reply: what Redis sends, with no modules loaded.
fn hello_reply(client: &Client) -> Resp {
    Resp::Array(vec![
        Resp::bulk("server"),
        Resp::bulk("redis"),
        Resp::bulk("version"),
        Resp::bulk(REDIS_VERSION),
        Resp::bulk("proto"),
        Resp::Integer(2),
        Resp::bulk("id"),
        Resp::Integer(client.id()),
        Resp::bulk("mode"),
        Resp::bulk("standalone"),
        Resp::bulk("role"),
        Resp::bulk("master"),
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

/// `AUTH [username] password`. No password is configured and the default user
/// is `nopass`, so Redis's rules are what a client sees: the bare form asks for
/// a password that does not exist, a lone password can never match, `default`
/// accepts any password, and any other user does not exist. The arguments are
/// never stored, logged or echoed back.
fn auth(args: &[Bytes]) -> Reply {
    match args {
        [] => Err(wrong_arity("auth")),
        [_password] => Err(Resp::error(
            "ERR AUTH <password> called without any password configured for the default user. \
             Are you sure your configuration is correct?",
        )),
        [user, secret] => check_password(user, secret),
        _ => Err(Resp::error(SYNTAX)),
    }
}

/// What `AUTH user password` answers, given that the default user is `nopass`
/// and no other user exists. The name is compared as the bytes that were sent
/// (not cut at a NUL, not folded in case), as Redis compares an ACL user name.
fn check_password(user: &[u8], _password: &[u8]) -> Reply {
    if user == b"default" {
        Ok(Resp::ok())
    } else {
        Err(Resp::error(
            "WRONGPASS invalid username-password pair or user is disabled.",
        ))
    }
}

/// `RESET`: forget the connection name, keeping the library info. The
/// connection's transaction and watched keys go too, which
/// [`transaction_command`] sees to before this runs. Redis also drops the
/// connection's subscriptions and selected database here; Cachyon has
/// neither, and its only database is 0.
fn reset(client: &mut Client, args: &[Bytes]) -> Reply {
    if !args.is_empty() {
        return Err(wrong_arity("reset"));
    }
    client.name = None;
    Ok(Resp::simple("RESET"))
}

/// `CLIENT SETNAME|GETNAME|SETINFO|ID`, from the connection's state. The same
/// commands answered without a connection live in [`crate::commands::keyspace`].
fn client_command(client: &mut Client, args: &[Bytes]) -> Reply {
    let [subcommand, rest @ ..] = args else {
        return Err(wrong_arity("client"));
    };
    match (subcommand.to_ascii_uppercase().as_slice(), rest) {
        (b"SETNAME", [name]) => {
            if !is_plain_token(c_str(name)) {
                return Err(token_error(b"Client names"));
            }
            client.set_name(name);
            Ok(Resp::ok())
        }
        (b"SETNAME", _) => Err(wrong_arity("client|setname")),
        (b"GETNAME", []) => Ok(client.name.clone().map_or(Resp::Null, Resp::Bulk)),
        (b"GETNAME", _) => Err(wrong_arity("client|getname")),
        (b"SETINFO", [attribute, value]) => {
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
            Ok(Resp::ok())
        }
        (b"SETINFO", _) => Err(wrong_arity("client|setinfo")),
        (b"ID", []) => Ok(Resp::Integer(client.id())),
        (b"ID", _) => Err(wrong_arity("client|id")),
        _ => Err(unknown_client_subcommand(subcommand)),
    }
}

/// The settings CONFIG GET reports, as (name, value). Only settings whose value
/// is a constant of this server are here, so that every reply is true: the
/// store holds one database, never evicts and has no memory limit, nothing is
/// scheduled, and no password or keyspace notification is configured. Settings
/// that describe how the server was started or what the store currently does
/// (the port, the data directory, maxclients, appendfsync) are left out on
/// purpose: a parameter that is not here simply does not match, where an
/// invented value would be a lie.
const CONFIGURATION: &[(&str, &str)] = &[
    ("databases", "1"),
    ("maxmemory", "0"),
    ("maxmemory-policy", "noeviction"),
    ("notify-keyspace-events", ""),
    ("requirepass", ""),
    ("save", ""),
    ("timeout", "0"),
];

/// `CONFIG GET` reads [`CONFIGURATION`]; `CONFIG SET` is refused, because every
/// setting Cachyon has is fixed.
fn config(args: &[Bytes]) -> Reply {
    let [subcommand, rest @ ..] = args else {
        return Err(wrong_arity("config"));
    };
    match subcommand.to_ascii_uppercase().as_slice() {
        b"GET" if !rest.is_empty() => Ok(config_get(rest)),
        b"GET" => Err(wrong_arity("config|get")),
        b"SET" => config_set(rest),
        _ => {
            let name = c_str(subcommand);
            let name = &name[..name.len().min(128)];
            let message = [b"ERR unknown subcommand '", name, b"'. Try CONFIG HELP."].concat();
            Err(error_from_bytes(&message))
        }
    }
}

/// `CONFIG GET pattern [pattern ...]`: a flat array of name/value pairs, in
/// pattern order and each parameter once. A pattern with no wildcard is looked
/// up as it is and echoed as the client spelled it, so a client can see which
/// name it asked for; a pattern with one is matched against the names, which
/// are reported in lower case. An unknown name matches nothing, which is not an
/// error.
fn config_get(patterns: &[Bytes]) -> Resp {
    let mut found = Vec::new();
    let mut reported: Vec<&'static str> = Vec::new();
    for pattern in patterns {
        let pattern = c_str(pattern);
        let wildcard = pattern.iter().any(|byte| matches!(byte, b'*' | b'?' | b'['));
        if wildcard {
            for (name, value) in CONFIGURATION {
                if config_matches(pattern, name) && !reported.contains(name) {
                    reported.push(name);
                    found.push(Resp::bulk(*name));
                    found.push(Resp::bulk(*value));
                }
            }
        } else if let Some((name, value)) = parameter(pattern) {
            if !reported.contains(&name) {
                reported.push(name);
                found.push(Resp::Bulk(Bytes::copy_from_slice(pattern)));
                found.push(Resp::bulk(value));
            }
        }
    }
    Resp::Array(found)
}

/// Does the glob `pattern` match the config name `name`? Names are matched
/// without regard to case, as Redis matches them.
fn config_matches(pattern: &[u8], name: &str) -> bool {
    glob_match(&pattern.to_ascii_lowercase(), name.as_bytes())
}

/// The parameter called `name`, compared without regard to case.
fn parameter(name: &[u8]) -> Option<(&'static str, &'static str)> {
    CONFIGURATION
        .iter()
        .copied()
        .find(|(parameter, _)| parameter.as_bytes().eq_ignore_ascii_case(name))
}

/// `CONFIG SET name value [name value ...]`: always refused, because every
/// setting Cachyon has is fixed — given on the command line, or describing the
/// store itself. A client is told the change did not happen instead of being
/// told +OK, which would be a lie.
fn config_set(args: &[Bytes]) -> Reply {
    // One name without a value is Redis's arity error; an odd number of
    // arguments after that is a syntax error.
    if args.len() < 2 {
        return Err(wrong_arity("config|set"));
    }
    if !args.len().is_multiple_of(2) {
        return Err(Resp::error(SYNTAX));
    }
    // As in Redis, the first name decides the reply.
    let name = c_str(&args[0]);
    if parameter(name).is_none() {
        let message = [
            b"ERR Unknown option or number of arguments for CONFIG SET - '",
            name,
            b"'",
        ]
        .concat();
        return Err(error_from_bytes(&message));
    }
    let message = [
        b"ERR CONFIG SET failed (possibly related to argument '",
        name,
        b"') - can't set immutable config",
    ]
    .concat();
    Err(error_from_bytes(&message))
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
        commands: usize,
    }

    impl Connection {
        fn new() -> Connection {
            Connection {
                parser: CommandParser::new(),
                input: BytesMut::with_capacity(READ_BUFFER),
                input_grown: false,
                output: BytesMut::with_capacity(WRITE_BUFFER),
                commands: 0,
            }
        }

        /// Read up to `read` bytes of `wire` from `fed` on, run every
        /// command that completes and "write" the replies; returns the
        /// bytes read.
        fn step(&mut self, engine: &Engine, wire: &[u8], read: usize) -> usize {
            make_room(&mut self.input, &mut self.input_grown);
            let room = self.input.capacity() - self.input.len();
            let n = room.min(read).min(wire.len());
            self.input.extend_from_slice(&wire[..n]);
            while let Some(args) = self.parser.next(&mut self.input).unwrap() {
                engine.execute_at(args, 1_000_000).encode(&mut self.output);
                self.commands += 1;
                if self.output.len() >= FLUSH_AT {
                    clear_output(&mut self.output);
                }
            }
            clear_output(&mut self.output);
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
        assert_eq!(allocations_per_command(&engine, &["SET", "k", "w"]), 0.0);
        assert_eq!(allocations_per_command(&engine, &["GET", "missing"]), 0.0);
        // The reply to a hit is a copy of the value, made under the lock.
        assert_eq!(allocations_per_command(&engine, &["GET", "k"]), 1.0);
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
        connection_command(client, &args)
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
        for line in ["HELLO 1", "HELLO 0", "HELLO -1", "HELLO 3", "HELLO 4", "hello 255"] {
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

    #[test]
    fn config_get_reports_the_constant_settings() {
        let mut client = Client::new();
        for (line, name, value) in [
            ("CONFIG GET maxmemory", "maxmemory", "0"),
            ("CONFIG GET maxmemory-policy", "maxmemory-policy", "noeviction"),
            ("CONFIG GET requirepass", "requirepass", ""),
            ("CONFIG GET timeout", "timeout", "0"),
            ("CONFIG GET notify-keyspace-events", "notify-keyspace-events", ""),
            ("CONFIG GET save", "save", ""),
            ("CONFIG GET databases", "databases", "1"),
        ] {
            assert_eq!(connection(&mut client, line), pairs(&[name, value]), "{line}");
        }
        // Names are matched without regard to case, and a plain name is echoed
        // as the client spelled it.
        assert_eq!(connection(&mut client, "CONFIG GET MAXMEMORY"), pairs(&["MAXMEMORY", "0"]));
        assert_eq!(connection(&mut client, "CONFIG GET MaxMemory"), pairs(&["MaxMemory", "0"]));
        // A wildcard reports the names in lower case, in table order.
        assert_eq!(
            connection(&mut client, "CONFIG GET maxmemory*"),
            pairs(&["maxmemory", "0", "maxmemory-policy", "noeviction"])
        );
        assert_eq!(
            connection(&mut client, "CONFIG GET *base*"),
            pairs(&["databases", "1"])
        );
        // An unknown name matches nothing, which is not an error, and each
        // parameter is reported once, in pattern order.
        assert_eq!(connection(&mut client, "CONFIG GET nosuch"), Some(Resp::Array(vec![])));
        assert_eq!(
            connection(&mut client, "CONFIG GET nosuch1 nosuch2"),
            Some(Resp::Array(vec![]))
        );
        assert_eq!(
            connection(&mut client, "CONFIG GET timeout maxmemory timeout"),
            pairs(&["timeout", "0", "maxmemory", "0"])
        );
        assert_eq!(
            connection_raw(&mut client, &[b"CONFIG", b"GET", b""]),
            Some(Resp::Array(vec![]))
        );
        assert_eq!(
            connection(&mut client, "CONFIG GET"),
            Some(Resp::error("ERR wrong number of arguments for 'config|get' command"))
        );
        assert_eq!(
            connection(&mut client, "CONFIG"),
            Some(Resp::error("ERR wrong number of arguments for 'config' command"))
        );
        assert_eq!(
            connection(&mut client, "CONFIG BOGUS"),
            Some(Resp::error("ERR unknown subcommand 'BOGUS'. Try CONFIG HELP."))
        );
    }

    #[test]
    fn config_set_is_refused() {
        let mut client = Client::new();
        let immutable = |name: &str| {
            Some(Resp::error(format!(
                "ERR CONFIG SET failed (possibly related to argument '{name}') - can't set \
                 immutable config"
            )))
        };
        assert_eq!(connection(&mut client, "CONFIG SET databases 1"), immutable("databases"));
        assert_eq!(connection(&mut client, "CONFIG SET maxmemory 100"), immutable("maxmemory"));
        assert_eq!(
            connection(&mut client, "CONFIG SET timeout 0 save x"),
            immutable("timeout")
        );
        assert_eq!(
            connection(&mut client, "CONFIG SET nosuch 1"),
            Some(Resp::error(
                "ERR Unknown option or number of arguments for CONFIG SET - 'nosuch'"
            ))
        );
        // An odd number of arguments is a syntax error, before any name is
        // looked at.
        assert_eq!(
            connection(&mut client, "CONFIG SET nosuch 1 x"),
            Some(Resp::error("ERR syntax error"))
        );
        for line in ["CONFIG SET", "CONFIG SET maxmemory"] {
            assert_eq!(
                connection(&mut client, line),
                Some(Resp::error("ERR wrong number of arguments for 'config|set' command")),
                "{line}"
            );
        }
        // Nothing was changed by any of them.
        let mut client = Client::new();
        assert_eq!(connection(&mut client, "CONFIG GET maxmemory"), pairs(&["maxmemory", "0"]));
    }

    // --------------------------------------------------------- transactions

    /// Run a command as [`handle`] does, transactions included.
    fn send(engine: &Engine, client: &mut Client, line: &str) -> Resp {
        let args: Vec<Bytes> =
            line.split_whitespace().map(|part| Bytes::copy_from_slice(part.as_bytes())).collect();
        run_command(engine, client, &args).0
    }

    fn queued() -> Resp {
        Resp::simple("QUEUED")
    }

    /// Keys watched in the whole store.
    fn watched(engine: &Engine) -> usize {
        let store = engine.store();
        (0..store.shard_count()).map(|index| store.lock_shard(index).watched_len()).sum()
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
            ("EVAL s 0 a b", "ERR unknown command 'EVAL', with args beginning with: 's' '0' 'a' 'b' "),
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
        for line in ["CLIENT SETNAME conn", "CLIENT GETNAME", "CLIENT ID", "HELLO 3",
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

    #[rustfmt::skip]
    const SAMPLES: &[Sample] = &[
        ("APPEND", &[], "APPEND A x"),
        ("AUTH", &[], "AUTH default pw"),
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
        ("CONFIG|SET", &[], "CONFIG SET maxmemory 1"),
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
        ("HGET", &["HSET A f v"], "HGET A f"),
        ("HGETALL", &["HSET A f v"], "HGETALL A"),
        ("HGETDEL", &["HSET A f v"], "HGETDEL A FIELDS 1 f"),
        ("HINCRBY", &["HSET A f 1"], "HINCRBY A f 2"),
        ("HINCRBYFLOAT", &["HSET A f 1"], "HINCRBYFLOAT A f 1.5"),
        ("HKEYS", &["HSET A f v"], "HKEYS A"),
        ("HLEN", &["HSET A f v"], "HLEN A"),
        ("HMGET", &["HSET A f v"], "HMGET A f g"),
        ("HMSET", &[], "HMSET A f v"),
        ("HRANDFIELD", &["HSET A f v"], "HRANDFIELD A"),
        ("HSCAN", &["HSET A f v"], "HSCAN A 0"),
        ("HSET", &[], "HSET A f v"),
        ("HSETNX", &[], "HSETNX A f v"),
        ("HSTRLEN", &["HSET A f v"], "HSTRLEN A f"),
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
        ("SCAN", &["SET A 1", "SET B 1", "SET C 1"], "SCAN 0 COUNT 1000"),
        ("SCARD", &["SADD A x y"], "SCARD A"),
        ("SDIFF", &["SADD A x y", "SADD B y"], "SDIFF A B C"),
        ("SDIFFSTORE", &["SADD A x y", "SADD B y"], "SDIFFSTORE C A B"),
        ("SELECT", &[], "SELECT 0"),
        ("SET", &[], "SET A v"),
        ("SETEX", &[], "SETEX A 100 v"),
        ("SETNX", &[], "SETNX A v"),
        ("SETRANGE", &["SET A hello"], "SETRANGE A 1 x"),
        ("SINTER", &["SADD A x y", "SADD B y"], "SINTER A B C"),
        ("SINTERCARD", &["SADD A x y", "SADD B y"], "SINTERCARD 3 A B C"),
        ("SINTERSTORE", &["SADD A x y", "SADD B y"], "SINTERSTORE C A B"),
        ("SISMEMBER", &["SADD A x y"], "SISMEMBER A x"),
        ("SMEMBERS", &["SADD A x y"], "SMEMBERS A"),
        ("SMISMEMBER", &["SADD A x y"], "SMISMEMBER A x z"),
        ("SMOVE", &["SADD A x y"], "SMOVE A B x"),
        ("SPOP", &["SADD A x y"], "SPOP A"),
        ("SRANDMEMBER", &["SADD A x y"], "SRANDMEMBER A"),
        ("SREM", &["SADD A x y"], "SREM A x"),
        ("SSCAN", &["SADD A x y"], "SSCAN A 0"),
        ("STRLEN", &["SET A hello"], "STRLEN A"),
        ("SUBSTR", &["SET A hello"], "SUBSTR A 0 1"),
        ("SUNION", &["SADD A x y", "SADD B y"], "SUNION A B C"),
        ("SUNIONSTORE", &["SADD A x y", "SADD B y"], "SUNIONSTORE C A B"),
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
    ];

    /// Implemented commands with no sample: a container is run through its
    /// subcommands, and these a transaction never queues.
    const NEVER_QUEUED: &[&str] =
        &["CLIENT", "CONFIG", "DISCARD", "EXEC", "MULTI", "OBJECT", "QUIT", "RESET", "WATCH", "XGROUP", "XINFO"];

    /// Samples allowed to reply with an error (CONFIG SET refuses every
    /// setting, and OBJECT FREQ needs an LFU policy, as it does in Redis at
    /// its defaults).
    const SAMPLES_THAT_FAIL: &[&str] = &["CONFIG|SET", "OBJECT|FREQ", "RESTORE"];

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
            assert_eq!(borrows == 0, storeless, "{line} took {borrows} locks");
            // The same command on its own gives the same reply (unless it
            // draws at random or reads the clock) and the same store.
            let alone = send(&plain, &mut other, &line);
            let varies = ["SPOP", "SRANDMEMBER", "HRANDFIELD", "TIME", "CLIENT|ID", "HELLO",
                "INFO", "SCAN", "KEYS", "EXPIRETIME", "PEXPIRETIME", "TTL", "PTTL"];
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

    #[test]
    fn other_commands_go_to_the_engine() {
        let mut client = Client::new();
        for line in ["GET k", "SET k v", "UNLINK k", "PING", "INFO", "QUIT", "CONF"] {
            assert_eq!(connection(&mut client, line), None, "{line}");
        }
    }
}
