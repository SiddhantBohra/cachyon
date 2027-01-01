//! A connection's own `BGSAVE`, `BGREWRITEAOF`, `SHUTDOWN`, `WAIT` and
//! `WAITAOF`: the forms of [`crate::commands::persistence`] that need a
//! connection, to close it or to keep it waiting. (`SAVE` and `LASTSAVE`
//! need none, and inside `EXEC` or a script all of them are the engine's,
//! where nothing waits.)

use super::{Blocked, Client, ReplWaitInfo, BLOCKED, CLOSING};
use crate::commands::persistence::{self, Sent, Wait, WaitAof};
use crate::engine::Engine;
use crate::persist::Ticket;
use crate::resp::Resp;
use crate::store::now_ms;
use bytes::Bytes;
use std::sync::Arc;
use std::time::{Duration, Instant};

/// Which of the commands `name` is, if any. Nearly every command is none,
/// and is told apart by its first letter.
#[derive(Clone, Copy)]
enum Command {
    BgSave,
    BgRewriteAof,
    Shutdown,
    Wait,
    WaitAof,
}

impl Command {
    #[inline]
    fn of(name: &[u8]) -> Option<Command> {
        if !matches!(name.first(), Some(b'b' | b'B' | b's' | b'S' | b'w' | b'W')) {
            return None;
        }
        let is = |command: &[u8]| name.eq_ignore_ascii_case(command);
        match name.len() {
            4 if is(b"WAIT") => Some(Command::Wait),
            6 if is(b"BGSAVE") => Some(Command::BgSave),
            7 if is(b"WAITAOF") => Some(Command::WaitAof),
            8 if is(b"SHUTDOWN") => Some(Command::Shutdown),
            12 if is(b"BGREWRITEAOF") => Some(Command::BgRewriteAof),
            _ => None,
        }
    }
}

/// Whether `name` is one of the commands [`run`] runs.
#[inline]
pub(super) fn owns(name: &[u8]) -> bool {
    Command::of(name).is_some()
}

/// Run `args`, one of the commands [`owns`] names, for the connection that
/// sent it on its own (not through `EXEC`).
#[inline(never)]
pub(super) fn run(engine: &Engine, client: &mut Client, args: &[Bytes]) -> (Resp, Option<Ticket>) {
    let Some((command, rest)) = args.split_first().and_then(|(name, rest)| Some((Command::of(name)?, rest)))
    else {
        return engine.execute_deferred_in(client.db, args);
    };
    let reply = match command {
        Command::BgSave => persistence::bgsave(engine, rest, Sent::Alone),
        Command::BgRewriteAof => persistence::bgrewriteaof(engine, rest, Sent::Alone),
        Command::Shutdown => persistence::shutdown(engine, rest).map(|()| {
            // No reply: the connection is closed, as every other is about
            // to be, and nothing it sent after this is run.
            client.mode |= CLOSING;
            Resp::Several(Vec::new())
        }),
        Command::Wait => Wait::parse(rest, now_ms()).and_then(|wait| {
            if engine.replication().is_replica() {
                return Err(Resp::error(crate::replication::WAIT_ON_REPLICA_ERROR));
            }
            let target = client.last_write_offset;
            let acked = engine.replication().count_acks(target);
            if !wait.waits || acked >= wait.numreplicas {
                Ok(Resp::Integer(acked as i64))
            } else {
                Ok(block_repl(
                    engine,
                    client,
                    args,
                    wait.timeout,
                    target,
                    wait.numreplicas,
                    None,
                ))
            }
        }),
        Command::WaitAof => WaitAof::parse(engine, rest, now_ms()).and_then(|wait| {
            if engine.replication().is_replica() {
                return Err(Resp::error(crate::replication::WAITAOF_ON_REPLICA_ERROR));
            }
            let local = wait.sync_local(engine);
            let target = client.last_write_offset;
            let acked = engine.replication().count_acks(target);
            if !wait.waits || acked >= wait.numreplicas {
                Ok(Resp::Array(vec![Resp::Integer(local), Resp::Integer(acked as i64)]))
            } else {
                Ok(block_repl(
                    engine,
                    client,
                    args,
                    wait.timeout,
                    target,
                    wait.numreplicas,
                    Some(local),
                ))
            }
        }),
    };
    (reply.unwrap_or_else(|error| error), None)
}

/// Keep the connection waiting in `WAIT` / `WAITAOF` until `numreplicas`
/// online replicas acknowledge `>= target_offset`, `timeout` expires (0 = forever),
/// or `CLIENT UNBLOCK` ends the wait.
fn block_repl(
    engine: &Engine,
    client: &mut Client,
    args: &[Bytes],
    timeout: u64,
    target_offset: u64,
    numreplicas: usize,
    local: Option<i64>,
) -> Resp {
    let nothing = match local {
        None => Resp::Integer(0),
        Some(local) => Resp::Array(vec![Resp::Integer(local), Resp::Integer(0)]),
    };
    let waiter = engine.wait_for_nothing(client.db, args, nothing);
    *client.peer.blocked.lock() = Some(Arc::clone(&waiter));

    let wake_engine = engine.replication().engine_weak();
    let wake_peer = Arc::downgrade(&client.peer);
    let wake_waiter = Arc::clone(&waiter);
    let on_ready: Box<dyn FnOnce(Resp) + Send> = Box::new(move |reply| {
        if let (Some(eng), Some(peer)) = (wake_engine.upgrade(), wake_peer.upgrade()) {
            if eng.unblock(&wake_waiter) {
                peer.blocked.lock().take();
                peer.mailbox.unblocked(reply, None, None);
            }
        }
    });
    let waiter_id = engine
        .replication()
        .add_waiter(target_offset, numreplicas, local, on_ready);

    let info = ReplWaitInfo {
        waiter_id,
        target_offset,
        local,
    };
    *client.peer.repl_wait.lock() = Some(info);

    // Trigger immediate ACKs from all online replicas (throttled per tick).
    engine.replication().request_acks(target_offset);

    // A time too far off to be told is never.
    let deadline = (timeout > 0)
        .then(|| Instant::now().checked_add(Duration::from_millis(timeout)))
        .flatten();
    client.blocked = Some(Blocked {
        waiter,
        deadline,
        repl_wait: Some(info),
    });
    client.mode |= BLOCKED;
    Resp::Several(Vec::new())
}
