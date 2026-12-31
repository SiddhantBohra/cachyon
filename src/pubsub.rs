//! Pub/sub: who is subscribed to what, and how a message reaches them.
//!
//! Every connection has a [`Mailbox`]: an unbounded queue the connection's
//! task reads between commands and while it waits for input. Publishing is a
//! push onto the mailboxes of the subscribers and nothing else, so a
//! publisher never waits for a subscriber: not for a slow one, and not while
//! it holds shard locks inside `EXEC`. What a mailbox may hold is bounded
//! ([`MAILBOX_LIMIT`]); a subscriber that falls further behind than that
//! loses its connection, as it does in Redis (`client-output-buffer-limit
//! pubsub`), instead of taking the server's memory with it.
//!
//! The mailbox is also how one connection reaches another for any other
//! reason: `CLIENT KILL` sends [`Event::Kill`], and a connection blocked in
//! `BLPOP` or the like is handed its reply as [`Event::Unblocked`].
//!
//! A [`Hub`] belongs to one server (see `server::Shared`), never to the
//! process: tests run several servers side by side.

use crate::commands::keyspace::glob_match;
use crate::persist::Ticket;
use crate::resp::Resp;
use bytes::{Bytes, BytesMut};
use parking_lot::RwLock;
use std::collections::HashMap;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::Arc;
use tokio::sync::{mpsc, Notify};

/// Most bytes of undelivered messages a mailbox holds. One more message and
/// the connection is closed (Redis's default hard limit for pub/sub clients
/// is the same 32 MiB).
pub(crate) const MAILBOX_LIMIT: usize = 32 * 1024 * 1024;

/// Something sent to a connection by another one.
#[derive(Debug)]
pub(crate) enum Event {
    /// A pub/sub message, as its RESP2 frame (`*3\r\n$7\r\nmessage...`).
    /// The RESP3 frame is the same bytes after a `>` instead of the `*`, so
    /// one encoding serves every subscriber and the receiver picks the
    /// first byte for the protocol it speaks when the message leaves.
    Push(Bytes),
    /// One line of a monitor's feed (`MONITOR`), written as it is in either
    /// protocol: see [`crate::diagnostics`].
    Line(Bytes),
    /// Close the connection (`CLIENT KILL`, or a mailbox that overflowed).
    Kill,
    /// The command the connection is blocked in has its reply: it was
    /// served, or `CLIENT UNBLOCK` ended its wait. The reply may be sent
    /// once the ticket, if any, is durable, and `repl_offset` carries the
    /// replication offset produced by the served write (if any) so `WAIT`
    /// covers served blocking pops (`BLPOP`, `BLMOVE`, `BZPOP*`).
    Unblocked(Resp, Option<Ticket>, Option<u64>),
    /// Keys the connection, or one that redirects its invalidations here
    /// (`true`), may have cached were changed: their names as the frame of
    /// a RESP array, or `None` for all of them (`FLUSHALL`). The receiver
    /// writes it as its protocol has it, or drops it: see
    /// [`crate::tracking`].
    Invalidate(Option<Bytes>, bool),
    /// The connection this one redirects its invalidations to (its id) is
    /// gone.
    RedirectBroken(u64),
}

/// The sending side of a connection's event queue.
#[derive(Debug)]
pub(crate) struct Mailbox {
    /// The connection's id (`CLIENT ID`).
    id: u64,
    sender: mpsc::UnboundedSender<Event>,
    /// Bytes of messages sent and not yet taken out by the connection.
    waiting: AtomicUsize,
    /// Set once the mailbox has overflowed or the connection was killed:
    /// nothing more is queued.
    closed: AtomicBool,
    /// Signalled when the mailbox is closed, for a connection that is not
    /// reading its queue because it is stuck writing to a peer that does
    /// not read.
    gone: Notify,
}

impl Mailbox {
    /// A mailbox for connection `id` and the queue its task reads.
    pub(crate) fn new(id: u64) -> (Arc<Mailbox>, mpsc::UnboundedReceiver<Event>) {
        let (sender, receiver) = mpsc::unbounded_channel();
        let mailbox = Mailbox {
            id,
            sender,
            waiting: AtomicUsize::new(0),
            closed: AtomicBool::new(false),
            gone: Notify::new(),
        };
        (Arc::new(mailbox), receiver)
    }

    /// Queue a message. Never blocks. A mailbox that would hold more than
    /// [`MAILBOX_LIMIT`] is closed instead, and its connection told to go.
    fn push(&self, frame: &Bytes) {
        if self.closed.load(Ordering::Relaxed) {
            return;
        }
        let waiting = self.waiting.fetch_add(frame.len(), Ordering::Relaxed) + frame.len();
        if waiting > MAILBOX_LIMIT {
            self.kill();
            return;
        }
        // An error means the connection is gone; so is the need to tell it.
        let _ = self.sender.send(Event::Push(frame.clone()));
    }

    /// Queue a line of a monitor's feed. Never blocks, and is bounded as
    /// [`Mailbox::push`] is: a monitor that does not read loses its
    /// connection.
    pub(crate) fn line(&self, line: &Bytes) {
        if self.closed.load(Ordering::Relaxed) {
            return;
        }
        let waiting = self.waiting.fetch_add(line.len(), Ordering::Relaxed) + line.len();
        if waiting > MAILBOX_LIMIT {
            self.kill();
            return;
        }
        let _ = self.sender.send(Event::Line(line.clone()));
    }

    /// Queue an invalidation ([`Event::Invalidate`]). Never blocks, and
    /// counts against [`MAILBOX_LIMIT`] as a message does.
    pub(crate) fn invalidate(&self, keys: Option<Bytes>, redirected: bool) {
        if self.closed.load(Ordering::Relaxed) {
            return;
        }
        let size = keys.as_ref().map_or(0, Bytes::len);
        if self.waiting.fetch_add(size, Ordering::Relaxed) + size > MAILBOX_LIMIT {
            self.kill();
            return;
        }
        let _ = self.sender.send(Event::Invalidate(keys, redirected));
    }

    /// Queue [`Event::RedirectBroken`]. Never blocks.
    pub(crate) fn redirect_broken(&self, id: u64) {
        if !self.closed.load(Ordering::Relaxed) {
            let _ = self.sender.send(Event::RedirectBroken(id));
        }
    }

    /// The connection has ended: nothing more is queued for it.
    pub(crate) fn disconnected(&self) {
        self.closed.store(true, Ordering::Relaxed);
    }

    /// Whether the connection has ended or been told to.
    pub(crate) fn is_closed(&self) -> bool {
        self.closed.load(Ordering::Relaxed)
    }

    /// The id of the connection this is the mailbox of.
    pub(crate) fn id(&self) -> u64 {
        self.id
    }

    /// Hand a blocked connection the reply to its command. Never blocks.
    pub(crate) fn unblocked(
        &self,
        reply: Resp,
        ticket: Option<Ticket>,
        repl_offset: Option<u64>,
    ) {
        // An error means the connection is gone; so is the need to tell it.
        let _ = self.sender.send(Event::Unblocked(reply, ticket, repl_offset));
    }

    /// Tell the connection to close. Nothing is queued after this.
    pub(crate) fn kill(&self) {
        if !self.closed.swap(true, Ordering::Relaxed) {
            let _ = self.sender.send(Event::Kill);
            self.gone.notify_one();
        }
    }

    /// Completes once the connection has been told to close.
    pub(crate) async fn killed(&self) {
        self.gone.notified().await;
    }

    /// The connection took a message of `bytes` bytes out of its queue.
    pub(crate) fn taken(&self, bytes: usize) {
        self.waiting.fetch_sub(bytes, Ordering::Relaxed);
    }
}

/// The three kinds of subscription. Channels and patterns are counted
/// together in the replies to (P)SUBSCRIBE; shard channels are a world of
/// their own, which on a standalone server differs from channels in nothing
/// but the names of its commands and messages.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Kind {
    Channel,
    Pattern,
    Shard,
}

type Subscribers = Vec<Arc<Mailbox>>;

#[derive(Default)]
struct Subscriptions {
    channels: HashMap<Bytes, Subscribers>,
    /// Patterns in the order they were first subscribed to; a message goes
    /// to them in this order.
    patterns: Vec<(Bytes, Subscribers)>,
    shard_channels: HashMap<Bytes, Subscribers>,
}

/// Every subscription of one server.
#[derive(Default)]
pub(crate) struct Hub {
    subscriptions: RwLock<Subscriptions>,
}

impl Hub {
    /// Subscribe `mailbox` to `name`. The caller (the connection) keeps its
    /// own list and calls this once per name it was not subscribed to.
    pub(crate) fn subscribe(&self, kind: Kind, name: &Bytes, mailbox: &Arc<Mailbox>) {
        let mut subscriptions = self.subscriptions.write();
        let subscribers = match kind {
            Kind::Channel => subscriptions.channels.entry(name.clone()).or_default(),
            Kind::Shard => subscriptions.shard_channels.entry(name.clone()).or_default(),
            Kind::Pattern => {
                let patterns = &mut subscriptions.patterns;
                let at = match patterns.iter().position(|(pattern, _)| pattern == name) {
                    Some(at) => at,
                    None => {
                        patterns.push((name.clone(), Vec::new()));
                        patterns.len() - 1
                    }
                };
                &mut patterns[at].1
            }
        };
        subscribers.push(Arc::clone(mailbox));
    }

    /// End connection `id`'s subscription to `name`.
    pub(crate) fn unsubscribe(&self, kind: Kind, name: &[u8], id: u64) {
        let mut subscriptions = self.subscriptions.write();
        let leave = |subscribers: &mut Subscribers| {
            subscribers.retain(|mailbox| mailbox.id != id);
            subscribers.is_empty()
        };
        match kind {
            Kind::Channel | Kind::Shard => {
                let channels = if kind == Kind::Channel {
                    &mut subscriptions.channels
                } else {
                    &mut subscriptions.shard_channels
                };
                if channels.get_mut(name).is_some_and(leave) {
                    channels.remove(name);
                }
            }
            Kind::Pattern => {
                let patterns = &mut subscriptions.patterns;
                if let Some(at) = patterns.iter().position(|(pattern, _)| pattern == name) {
                    if leave(&mut patterns[at].1) {
                        patterns.remove(at);
                    }
                }
            }
        }
    }

    /// `PUBLISH channel message`: deliver to the channel's subscribers, then
    /// to those of every pattern the channel matches. Returns how many
    /// deliveries were made (a connection subscribed to the channel and to
    /// two matching patterns counts three times, as in Redis).
    pub(crate) fn publish(&self, channel: &Bytes, message: &Bytes) -> usize {
        let subscriptions = self.subscriptions.read();
        let mut receivers = 0;
        if let Some(subscribers) = subscriptions.channels.get(channel) {
            let frame = frame(&[b"message", channel, message]);
            for mailbox in subscribers {
                mailbox.push(&frame);
            }
            receivers += subscribers.len();
        }
        for (pattern, subscribers) in &subscriptions.patterns {
            if glob_match(pattern, channel) {
                let frame = frame(&[b"pmessage", pattern, channel, message]);
                for mailbox in subscribers {
                    mailbox.push(&frame);
                }
                receivers += subscribers.len();
            }
        }
        receivers
    }

    /// `SPUBLISH shardchannel message`.
    pub(crate) fn publish_shard(&self, channel: &Bytes, message: &Bytes) -> usize {
        let subscriptions = self.subscriptions.read();
        let Some(subscribers) = subscriptions.shard_channels.get(channel) else {
            return 0;
        };
        let frame = frame(&[b"smessage", channel, message]);
        for mailbox in subscribers {
            mailbox.push(&frame);
        }
        subscribers.len()
    }

    /// `PUBSUB CHANNELS [pattern]` (or `SHARDCHANNELS`): the channels with
    /// at least one subscriber, in no particular order.
    pub(crate) fn channels(&self, kind: Kind, pattern: Option<&[u8]>) -> Vec<Bytes> {
        let subscriptions = self.subscriptions.read();
        let channels = match kind {
            Kind::Shard => &subscriptions.shard_channels,
            _ => &subscriptions.channels,
        };
        channels
            .keys()
            .filter(|channel| pattern.is_none_or(|pattern| glob_match(pattern, channel)))
            .cloned()
            .collect()
    }

    /// `PUBSUB NUMSUB channel` (or `SHARDNUMSUB`): the channel's subscribers,
    /// not counting those that reach it through a pattern.
    pub(crate) fn subscribers(&self, kind: Kind, channel: &[u8]) -> usize {
        let subscriptions = self.subscriptions.read();
        let channels = match kind {
            Kind::Shard => &subscriptions.shard_channels,
            _ => &subscriptions.channels,
        };
        channels.get(channel).map_or(0, Vec::len)
    }

    /// What the connection `id` is subscribed to: for the rare look at
    /// whether it still may be (its user's permissions have changed).
    pub(crate) fn subscribed_by(&self, id: u64) -> Vec<(Kind, Bytes)> {
        let subscriptions = self.subscriptions.read();
        let has = |subscribers: &Subscribers| subscribers.iter().any(|mailbox| mailbox.id == id);
        let mut found = Vec::new();
        for (name, subscribers) in &subscriptions.channels {
            if has(subscribers) {
                found.push((Kind::Channel, name.clone()));
            }
        }
        for (name, subscribers) in &subscriptions.patterns {
            if has(subscribers) {
                found.push((Kind::Pattern, name.clone()));
            }
        }
        for (name, subscribers) in &subscriptions.shard_channels {
            if has(subscribers) {
                found.push((Kind::Shard, name.clone()));
            }
        }
        found
    }

    /// `PUBSUB NUMPAT`: how many different patterns are subscribed to.
    pub(crate) fn patterns(&self) -> usize {
        self.subscriptions.read().patterns.len()
    }
}

/// The RESP2 frame of a message: an array of bulk strings.
fn frame(parts: &[&[u8]]) -> Bytes {
    let size: usize = parts.iter().map(|part| part.len() + 16).sum();
    let mut out = BytesMut::with_capacity(size + 8);
    let items = parts.iter().map(|part| Resp::Bulk(Bytes::copy_from_slice(part)));
    Resp::Array(items.collect()).encode(&mut out);
    out.freeze()
}

#[cfg(test)]
mod tests {
    use super::*;

    fn name(text: &str) -> Bytes {
        Bytes::copy_from_slice(text.as_bytes())
    }

    /// Everything waiting in a mailbox's queue.
    fn drain(receiver: &mut mpsc::UnboundedReceiver<Event>) -> Vec<String> {
        let mut out = Vec::new();
        while let Ok(event) = receiver.try_recv() {
            out.push(match event {
                Event::Push(frame) | Event::Line(frame) => String::from_utf8_lossy(&frame).replace("\r\n", " "),
                Event::Kill => "KILL".to_string(),
                Event::Unblocked(..) => "UNBLOCKED".to_string(),
                Event::Invalidate(..) => "INVALIDATE".to_string(),
                Event::RedirectBroken(..) => "BROKEN".to_string(),
            });
        }
        out
    }

    #[test]
    fn a_message_reaches_channel_and_pattern_subscribers() {
        let hub = Hub::default();
        let (one, mut one_rx) = Mailbox::new(1);
        let (two, mut two_rx) = Mailbox::new(2);
        hub.subscribe(Kind::Channel, &name("news"), &one);
        hub.subscribe(Kind::Pattern, &name("n*"), &one);
        hub.subscribe(Kind::Pattern, &name("n?ws"), &two);
        hub.subscribe(Kind::Shard, &name("news"), &two);
        assert_eq!(hub.publish(&name("news"), &name("hi")), 3);
        assert_eq!(
            drain(&mut one_rx),
            ["*3 $7 message $4 news $2 hi ", "*4 $8 pmessage $2 n* $4 news $2 hi "]
        );
        assert_eq!(drain(&mut two_rx), ["*4 $8 pmessage $4 n?ws $4 news $2 hi "]);
        assert_eq!(hub.publish(&name("other"), &name("hi")), 0);
        // Shard channels are apart from channels and from patterns.
        assert_eq!(hub.publish_shard(&name("news"), &name("s")), 1);
        assert_eq!(drain(&mut two_rx), ["*3 $8 smessage $4 news $1 s "]);
        assert!(drain(&mut one_rx).is_empty());

        assert_eq!(hub.channels(Kind::Channel, None), [name("news")]);
        assert_eq!(hub.channels(Kind::Channel, Some(b"x*")), Vec::<Bytes>::new());
        assert_eq!(hub.channels(Kind::Shard, Some(b"n*")), [name("news")]);
        assert_eq!(hub.subscribers(Kind::Channel, b"news"), 1);
        assert_eq!(hub.subscribers(Kind::Channel, b"n*"), 0);
        assert_eq!(hub.patterns(), 2);

        hub.unsubscribe(Kind::Channel, b"news", 1);
        hub.unsubscribe(Kind::Pattern, b"n*", 1);
        hub.unsubscribe(Kind::Pattern, b"n?ws", 2);
        hub.unsubscribe(Kind::Shard, b"news", 2);
        hub.unsubscribe(Kind::Shard, b"never", 2);
        assert_eq!(hub.publish(&name("news"), &name("hi")), 0);
        assert_eq!(hub.patterns(), 0);
        assert!(hub.channels(Kind::Channel, None).is_empty());
        assert!(hub.channels(Kind::Shard, None).is_empty());
    }

    #[test]
    fn a_pattern_shared_by_two_connections_counts_once() {
        let hub = Hub::default();
        let (one, _one_rx) = Mailbox::new(1);
        let (two, _two_rx) = Mailbox::new(2);
        hub.subscribe(Kind::Pattern, &name("a*"), &one);
        hub.subscribe(Kind::Pattern, &name("a*"), &two);
        assert_eq!(hub.patterns(), 1);
        assert_eq!(hub.publish(&name("ab"), &name("m")), 2);
        hub.unsubscribe(Kind::Pattern, b"a*", 1);
        assert_eq!(hub.patterns(), 1);
        hub.unsubscribe(Kind::Pattern, b"a*", 2);
        assert_eq!(hub.patterns(), 0);
    }

    #[test]
    fn a_mailbox_that_overflows_is_closed_not_grown() {
        let hub = Hub::default();
        let (slow, mut slow_rx) = Mailbox::new(1);
        hub.subscribe(Kind::Channel, &name("c"), &slow);
        let big = Bytes::from(vec![b'x'; MAILBOX_LIMIT / 4]);
        // The publisher is never held up, and is told of a delivery each
        // time: whether the subscriber keeps up is not its business.
        for _ in 0..8 {
            assert_eq!(hub.publish(&name("c"), &big), 1);
        }
        let events = drain(&mut slow_rx);
        assert_eq!(events.len(), 4, "three messages fit, then the connection is told to go");
        assert_eq!(events[3], "KILL");
        // A connection that reads its mail is never closed.
        let (quick, mut quick_rx) = Mailbox::new(2);
        hub.subscribe(Kind::Channel, &name("q"), &quick);
        for _ in 0..8 {
            hub.publish(&name("q"), &big);
            while let Ok(Event::Push(frame)) = quick_rx.try_recv() {
                quick.taken(frame.len());
            }
        }
        assert!(!quick.closed.load(Ordering::Relaxed));
    }

    /// As on the reference: `PSUBSCRIBE *` does not get what is published
    /// to the channel with the empty name.
    #[test]
    fn an_empty_channel_is_matched_by_no_pattern_but_the_empty_one() {
        let hub = Hub::default();
        let (one, mut one_rx) = Mailbox::new(1);
        hub.subscribe(Kind::Pattern, &name("*"), &one);
        hub.subscribe(Kind::Channel, &name(""), &one);
        assert_eq!(hub.publish(&name(""), &name("m")), 1);
        assert_eq!(drain(&mut one_rx), ["*3 $7 message $0  $1 m "]);
        assert_eq!(hub.channels(Kind::Channel, Some(b"*")), Vec::<Bytes>::new());
        assert_eq!(hub.channels(Kind::Channel, Some(b"")), [name("")]);
        assert_eq!(hub.channels(Kind::Channel, None), [name("")]);
        hub.subscribe(Kind::Pattern, &name("h[ae]llo"), &one);
        assert_eq!(hub.publish(&name("hello"), &name("m")), 2);
        assert_eq!(hub.publish(&name("hillo"), &name("m")), 1);
    }
}
