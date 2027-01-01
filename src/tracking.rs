//! Server-assisted client-side caching: `CLIENT TRACKING`.
//!
//! A connection that turns tracking on is told when a key it may have
//! cached changes, so that it can drop its copy. There are two ways to be
//! told:
//!
//! * By default the server remembers which keys the connection read, and
//!   sends one invalidation for a key when it is next written, expires or is
//!   removed. That is all the connection hears of the key until it reads it
//!   again. `OPTIN` and `OPTOUT` with `CLIENT CACHING` choose which reads are
//!   remembered.
//! * With `BCAST` the server remembers nothing, and tells the connection of
//!   every key written that starts with one of its prefixes.
//!
//! Either way `NOLOOP` leaves out what the connection wrote itself, and
//! `REDIRECT` sends the invalidations to another connection instead (how a
//! RESP2 client, which cannot be pushed to, uses tracking: the other
//! connection subscribes to `__redis__:invalidate`).
//!
//! # Where things are kept
//!
//! Every connection has a [`Tracker`]: its tracking state as the rest of the
//! server sees it, and the way to its mailbox ([`crate::pubsub`]). An
//! invalidation is an [`Event`](crate::pubsub::Event) in a mailbox, so
//! whoever writes a key never waits for whoever cached it.
//!
//! The keys remembered live in the shards that own them ([`Keys`], one per
//! shard, not per database: as on Redis a key is remembered by name, and a
//! write to a key of that name in any database invalidates it). A shard
//! learns of a write to a key exactly as it does for `WATCH`
//! (`Shard::touch` in [`crate::store`]), under the lock the write already
//! holds; there is no lock of the server's own on that path. A shard with
//! nothing remembered and no `BCAST` connection to tell pays one test of a
//! flag per write, and a server with no tracking connection one load per
//! command ([`Table::active`]).
//!
//! What `BCAST` connections are to hear is collected per thread while a
//! command runs and sent when it has run ([`Scope`]), so that one command,
//! or one transaction, makes one message per prefix, its keys in order, as
//! on Redis. The connections and their prefixes are the [`Table`]'s, which
//! belongs to a store: see `Store::tracking`.
//!
//! # Reads and writes that race
//!
//! Redis runs one command at a time, so "read the key" and "remember that it
//! was read" are one step. Here a write may run between the two, so a read
//! is remembered both before it is made and after: whichever side of the
//! read the write falls on, the connection is either told of it or still
//! remembered when the next one comes. (Inside `EXEC` and in a script the
//! shards are held, and once is enough.)
//!
//! # Bounding remembered keys
//!
//! Total remembered keys across all shards are tracked in [`Table`] via an
//! `AtomicUsize` and bounded by `tracking-table-max-keys` (default
//! [`DEFAULT_TRACKING_TABLE_MAX_KEYS`] = 1,000,000; `0` means unlimited).
//! Whenever remembering a new key exceeds the cap, or `CONFIG SET
//! tracking-table-max-keys` lowers the limit below the current count, tracked
//! keys are evicted down to the cap and every active non-`BCAST` connection
//! that cached an evicted key receives a standard invalidation message
//! (honoring `REDIRECT`, and not suppressed by `NOLOOP`, matching Redis 8).

use crate::commands::command;
use crate::commands::table::Command;
use crate::pubsub::Mailbox;
use crate::store::Store;
use bytes::{BufMut, Bytes, BytesMut};
use parking_lot::{Mutex, RwLock};
use std::cell::{Cell, RefCell};
use std::collections::{BTreeMap, HashMap};
use std::sync::atomic::{AtomicU32, AtomicU64, AtomicUsize, Ordering};
use std::sync::{Arc, Weak};

/// Default value of `tracking-table-max-keys`, matching Redis 8 (`1000000`).
/// A value of `0` disables the cap (unlimited).
pub const DEFAULT_TRACKING_TABLE_MAX_KEYS: u64 = 1_000_000;

/// Tracking is on.
pub(crate) const ON: u32 = 1;
/// `BCAST`: told of every key with one of its prefixes.
pub(crate) const BCAST: u32 = 2;
/// `OPTIN`: only the reads after `CLIENT CACHING yes` are remembered.
pub(crate) const OPTIN: u32 = 4;
/// `OPTOUT`: the reads after `CLIENT CACHING no` are not remembered.
pub(crate) const OPTOUT: u32 = 8;
/// `NOLOOP`: not told of what it wrote itself.
pub(crate) const NOLOOP: u32 = 16;
/// The connection it redirects to was found gone.
pub(crate) const BROKEN: u32 = 32;
/// The connection has ended; what is remembered for it may be forgotten.
const GONE: u32 = 64;

/// A connection's tracking state, shared with the shards that remember keys
/// for it and with the [`Table`].
pub(crate) struct Tracker {
    mailbox: Arc<Mailbox>,
    flags: AtomicU32,
    /// `REDIRECT`: the id of the connection told instead, and its mailbox.
    redirect: Mutex<Option<(u64, Weak<Mailbox>)>>,
}

impl Tracker {
    /// The tracker of the connection `mailbox` belongs to, with tracking
    /// off.
    pub(crate) fn new(mailbox: &Arc<Mailbox>) -> Arc<Tracker> {
        Arc::new(Tracker {
            mailbox: Arc::clone(mailbox),
            flags: AtomicU32::new(0),
            redirect: Mutex::new(None),
        })
    }

    /// The connection's id.
    pub(crate) fn id(&self) -> u64 {
        self.mailbox.id()
    }

    /// [`ON`] and the other bits.
    pub(crate) fn flags(&self) -> u32 {
        self.flags.load(Ordering::Relaxed)
    }

    /// The id of the connection invalidations are redirected to, if any.
    pub(crate) fn redirect(&self) -> Option<u64> {
        self.redirect.lock().as_ref().map(|(id, _)| *id)
    }

    /// Whether reads of this connection are remembered key by key, given
    /// whether `CLIENT CACHING` was sent before the command.
    pub(crate) fn remembers(&self, caching: bool) -> bool {
        let flags = self.flags();
        if flags & ON == 0 || flags & BCAST != 0 {
            return false;
        }
        // OPTIN remembers only what was asked for, OPTOUT all but what was
        // asked not to be.
        if flags & OPTIN != 0 {
            caching
        } else {
            flags & OPTOUT == 0 || !caching
        }
    }

    /// Tell the connection, or the one it redirects to, that `keys` (the
    /// frame of an array of names, or `None` for every key) changed.
    fn send(&self, keys: Option<&Bytes>) {
        let redirect = self.redirect.lock().clone();
        let Some((id, target)) = redirect else {
            self.mailbox.invalidate(keys.cloned(), false);
            return;
        };
        match target.upgrade().filter(|target| !target.is_closed()) {
            Some(target) => target.invalidate(keys.cloned(), true),
            None => {
                self.flags.fetch_or(BROKEN, Ordering::Relaxed);
                self.mailbox.redirect_broken(id);
            }
        }
    }

    /// The connection has ended.
    pub(crate) fn gone(&self) {
        self.flags.store(GONE, Ordering::Relaxed);
    }
}

/// The frame of an array of the bulk strings `keys`.
fn frame<'a>(keys: impl ExactSizeIterator<Item = &'a [u8]>) -> Bytes {
    let mut out = BytesMut::with_capacity(16 + keys.len() * 32);
    out.put_slice(format!("*{}\r\n", keys.len()).as_bytes());
    for key in keys {
        out.put_slice(format!("${}\r\n", key.len()).as_bytes());
        out.put_slice(key);
        out.put_slice(b"\r\n");
    }
    out.freeze()
}

// ---------------------------------------------------------------- shards

/// What one shard remembers: for each key read by a tracking connection
/// since the key was last written, the connections that read it.
#[derive(Default)]
pub(crate) struct Keys {
    /// Whether a write to a key of this shard may have to be told to
    /// someone: a key is remembered here, or a `BCAST` connection exists.
    /// The one thing a write looks at when nobody tracks.
    pub(crate) active: bool,
    /// Whether any connection is in `BCAST` mode (see
    /// `Store::sync_broadcast`).
    broadcast: bool,
    keys: HashMap<Box<[u8]>, Vec<Arc<Tracker>>>,
}

/// Send eviction invalidations for `key` to every active non-`BCAST` reader.
/// Unlike write-triggered invalidations in [`Keys::touched`], `NOLOOP` does
/// not suppress eviction invalidations (verified against Redis 8.12.2:
/// eviction drops server tracking state regardless of which client caused it).
fn invalidate_evicted(key: &[u8], readers: Vec<Arc<Tracker>>) {
    let mut keys_frame: Option<Bytes> = None;
    for reader in readers {
        let flags = reader.flags();
        if flags & ON == 0 || flags & BCAST != 0 {
            continue;
        }
        let frame = keys_frame.get_or_insert_with(|| frame(std::iter::once(key)));
        reader.send(Some(frame));
    }
}

impl Keys {
    /// Remember that `tracker`'s connection read `key`. Returns `true` if
    /// `key` was newly inserted into this shard's tracking map.
    pub(crate) fn remember(&mut self, key: &[u8], tracker: &Arc<Tracker>) -> bool {
        self.active = true;
        match self.keys.get_mut(key) {
            Some(readers) => {
                if !readers.iter().any(|reader| Arc::ptr_eq(reader, tracker)) {
                    // Connections that have ended since are not kept.
                    readers.retain(|reader| reader.flags() & GONE == 0);
                    readers.push(Arc::clone(tracker));
                }
                false
            }
            None => {
                self.keys.insert(key.into(), vec![Arc::clone(tracker)]);
                true
            }
        }
    }

    /// Whether a write to `key` would be told to anyone.
    pub(crate) fn cares(&self, key: &[u8]) -> bool {
        self.broadcast || self.keys.contains_key(key)
    }

    /// `key` was written, removed or has expired: those who read it are
    /// told, and it is forgotten; `BCAST` connections are told when the
    /// command has run ([`Scope`]). Returns `true` if `key` was removed from
    /// this shard's remembered-key map.
    #[cold]
    pub(crate) fn touched(&mut self, key: &[u8]) -> bool {
        let writer = WRITER.get();
        let removed = if let Some(readers) = self.keys.remove(key) {
            let keys = frame(std::iter::once(key));
            for reader in readers {
                let flags = reader.flags();
                // One that has turned tracking off, or to BCAST, since it
                // read the key is not told, as on Redis; one that turned
                // it off and on again is.
                if flags & ON == 0 || flags & BCAST != 0 {
                    continue;
                }
                if flags & NOLOOP != 0 && reader.id() == writer {
                    continue;
                }
                reader.send(Some(&keys));
            }
            if self.keys.is_empty() {
                self.active = self.broadcast;
            }
            true
        } else {
            false
        };
        if self.broadcast {
            PENDING.with(|pending| pending.borrow_mut().push((Bytes::copy_from_slice(key), writer)));
        }
        removed
    }

    /// Evict up to `limit` remembered keys from this shard (skipping `avoid`
    /// if provided), sending standard invalidation messages for each evicted
    /// key. Returns how many keys were evicted.
    #[cold]
    pub(crate) fn evict_up_to(&mut self, limit: usize, avoid: Option<&[u8]>) -> usize {
        if limit == 0 || self.keys.is_empty() {
            return 0;
        }
        if limit == 1 {
            let victim: Option<Box<[u8]>> = self
                .keys
                .keys()
                .find(|k| avoid.is_none_or(|a| k.as_ref() != a))
                .cloned();
            let Some(key) = victim else {
                return 0;
            };
            if let Some(readers) = self.keys.remove(&key) {
                invalidate_evicted(&key, readers);
                if self.keys.is_empty() {
                    self.active = self.broadcast;
                }
                return 1;
            }
            return 0;
        }
        let victims: Vec<Box<[u8]>> = self
            .keys
            .keys()
            .filter(|k| avoid.is_none_or(|a| k.as_ref() != a))
            .take(limit)
            .cloned()
            .collect();
        let mut evicted = 0;
        for key in victims {
            if let Some(readers) = self.keys.remove(&key) {
                invalidate_evicted(&key, readers);
                evicted += 1;
            }
        }
        if self.keys.is_empty() {
            self.active = self.broadcast;
        }
        evicted
    }

    /// Forget every key (`FLUSHALL`, `FLUSHDB`: the connections are told
    /// by [`Table::flushed`]). Returns how many keys were cleared.
    pub(crate) fn clear(&mut self) -> usize {
        let count = self.keys.len();
        self.keys.clear();
        self.active = self.broadcast;
        count
    }

    /// Whether any connection is in `BCAST` mode.
    pub(crate) fn set_broadcast(&mut self, on: bool) {
        self.broadcast = on;
        self.active = on || !self.keys.is_empty();
    }

    /// Number of keys remembered here.
    pub(crate) fn len(&self) -> usize {
        self.keys.len()
    }
}

// ----------------------------------------------------------------- table

/// The tracking connections of one store.
pub(crate) struct Table {
    /// How many connections have tracking on.
    on: AtomicUsize,
    /// How many of them are in `BCAST` mode.
    broadcasting: AtomicUsize,
    /// Total distinct keys currently remembered across all shards.
    total_keys: AtomicUsize,
    /// Configured `tracking-table-max-keys` (`0` = unlimited).
    max_keys: AtomicU64,
    /// Round-robin starting shard index for tracking-table eviction.
    evict_cursor: AtomicUsize,
    /// The connections with tracking on, by id: those `FLUSHALL` tells.
    /// Never held while a shard is locked for, or anything else of this
    /// table.
    clients: Mutex<HashMap<u64, Arc<Tracker>>>,
    /// The prefixes of the `BCAST` connections, in order, each with the
    /// connections that asked for it.
    prefixes: RwLock<BTreeMap<Bytes, Vec<Arc<Tracker>>>>,
    /// Held by whoever is telling the shards whether there is a `BCAST`
    /// connection: see `Store::sync_broadcast`.
    pub(crate) sync: Mutex<()>,
}

impl Default for Table {
    fn default() -> Table {
        Table {
            on: AtomicUsize::new(0),
            broadcasting: AtomicUsize::new(0),
            total_keys: AtomicUsize::new(0),
            max_keys: AtomicU64::new(DEFAULT_TRACKING_TABLE_MAX_KEYS),
            evict_cursor: AtomicUsize::new(0),
            clients: Mutex::new(HashMap::new()),
            prefixes: RwLock::new(BTreeMap::new()),
            sync: Mutex::new(()),
        }
    }
}

impl Table {
    /// Whether any connection has tracking on. One load: what every
    /// command of a server asks first.
    #[inline]
    pub(crate) fn active(&self) -> bool {
        self.on.load(Ordering::Relaxed) != 0
    }

    /// Configured `tracking-table-max-keys` (`0` = unlimited).
    #[inline]
    pub(crate) fn max_keys(&self) -> u64 {
        self.max_keys.load(Ordering::Relaxed)
    }

    /// Update `tracking-table-max-keys` (`0` = unlimited).
    #[inline]
    pub(crate) fn set_max_keys(&self, max: u64) {
        self.max_keys.store(max, Ordering::Relaxed);
    }

    /// Total distinct remembered keys across all shards.
    #[inline]
    pub(crate) fn total_keys(&self) -> usize {
        self.total_keys.load(Ordering::Relaxed)
    }

    /// Record one newly remembered key and return the new total.
    #[inline]
    pub(crate) fn add_key(&self) -> usize {
        self.total_keys.fetch_add(1, Ordering::Relaxed) + 1
    }

    /// Record `n` remembered keys removed (touched, cleared, or evicted).
    #[inline]
    pub(crate) fn sub_keys(&self, n: usize) {
        if n > 0 {
            self.total_keys.fetch_sub(n, Ordering::Relaxed);
        }
    }

    /// Next round-robin starting shard index for tracking eviction.
    #[inline]
    pub(crate) fn next_evict_shard(&self, shards: usize) -> usize {
        self.evict_cursor.fetch_add(1, Ordering::Relaxed) % shards.max(1)
    }

    /// Whether any connection is in `BCAST` mode.
    pub(crate) fn broadcasting(&self) -> bool {
        self.broadcasting.load(Ordering::Relaxed) != 0
    }

    /// `CLIENT TRACKING ON` for `tracker`, with `options` (of [`BCAST`],
    /// [`OPTIN`], [`OPTOUT`] and [`NOLOOP`]), already checked against what
    /// the connection has. Prefixes are added to those it has; `BCAST`
    /// with none is the empty prefix, which every key starts with.
    ///
    /// The caller then calls `Store::sync_broadcast`.
    pub(crate) fn enable(
        &self,
        tracker: &Arc<Tracker>,
        options: u32,
        redirect: Option<(u64, Weak<Mailbox>)>,
        prefixes: &[Bytes],
    ) {
        let mut clients = self.clients.lock();
        let was = tracker.flags();
        if was & ON == 0 {
            clients.insert(tracker.id(), Arc::clone(tracker));
            self.on.fetch_add(1, Ordering::Relaxed);
        }
        *tracker.redirect.lock() = redirect;
        if options & BCAST != 0 {
            let mut table = self.prefixes.write();
            let mut add = |prefix: Bytes| {
                let trackers = table.entry(prefix).or_default();
                if !trackers.iter().any(|other| Arc::ptr_eq(other, tracker)) {
                    trackers.push(Arc::clone(tracker));
                }
            };
            if prefixes.is_empty() {
                add(Bytes::new());
            }
            for prefix in prefixes {
                add(Bytes::copy_from_slice(prefix));
            }
            if was & BCAST == 0 {
                self.broadcasting.fetch_add(1, Ordering::Relaxed);
            }
        }
        tracker.flags.store(ON | options, Ordering::Relaxed);
    }

    /// `CLIENT TRACKING OFF` for `tracker` (or `RESET`, or the connection
    /// ending). What the shards remember for it stays until it is written,
    /// and is told to nobody unless tracking is turned on again.
    ///
    /// The caller then calls `Store::sync_broadcast`.
    pub(crate) fn disable(&self, tracker: &Arc<Tracker>) {
        let mut clients = self.clients.lock();
        let was = tracker.flags();
        if was & ON == 0 {
            return;
        }
        clients.remove(&tracker.id());
        if was & BCAST != 0 {
            let mut table = self.prefixes.write();
            table.retain(|_, trackers| {
                trackers.retain(|other| !Arc::ptr_eq(other, tracker));
                !trackers.is_empty()
            });
            self.broadcasting.fetch_sub(1, Ordering::Relaxed);
        }
        tracker.flags.store(0, Ordering::Relaxed);
        *tracker.redirect.lock() = None;
        self.on.fetch_sub(1, Ordering::Relaxed);
    }

    /// The prefixes `tracker` broadcasts for, in order.
    pub(crate) fn prefixes_of(&self, tracker: &Arc<Tracker>) -> Vec<Bytes> {
        if tracker.flags() & BCAST == 0 {
            return Vec::new();
        }
        let table = self.prefixes.read();
        table
            .iter()
            .filter(|(_, trackers)| trackers.iter().any(|other| Arc::ptr_eq(other, tracker)))
            .map(|(prefix, _)| prefix.clone())
            .collect()
    }

    /// Every key is gone (`FLUSHALL`, or `FLUSHDB` of any database): each
    /// tracking connection is told to drop all it has cached.
    pub(crate) fn flushed(&self) {
        if !self.active() {
            return;
        }
        let clients: Vec<Arc<Tracker>> = self.clients.lock().values().cloned().collect();
        for tracker in clients {
            tracker.send(None);
        }
    }

    /// Send the `BCAST` connections the keys written on this thread since
    /// this was last called: one message per prefix and connection, the
    /// keys in order, each once.
    pub(crate) fn broadcast(&self) {
        let mut written = PENDING.with(|pending| std::mem::take(&mut *pending.borrow_mut()));
        if written.is_empty() {
            return;
        }
        // In order, each key once, with its last writer.
        written.reverse();
        written.sort_by(|a, b| a.0.cmp(&b.0));
        written.dedup_by(|later, first| later.0 == first.0);
        let table = self.prefixes.read();
        for (prefix, trackers) in table.iter() {
            let from = written.partition_point(|(key, _)| key.as_ref() < prefix.as_ref());
            let matching = &written[from..];
            let count = matching.iter().take_while(|(key, _)| key.starts_with(prefix)).count();
            let matching = &matching[..count];
            if matching.is_empty() {
                continue;
            }
            // The same message for everyone, but for a NOLOOP connection
            // that wrote some of the keys itself.
            let mut everything = None;
            for tracker in trackers {
                let own = |writer: u64| tracker.flags() & NOLOOP != 0 && writer == tracker.id();
                if matching.iter().any(|(_, writer)| own(*writer)) {
                    let others: Vec<&[u8]> = matching
                        .iter()
                        .filter(|(_, writer)| !own(*writer))
                        .map(|(key, _)| key.as_ref())
                        .collect();
                    if !others.is_empty() {
                        tracker.send(Some(&frame(others.into_iter())));
                    }
                } else {
                    let keys = everything
                        .get_or_insert_with(|| frame(matching.iter().map(|(key, _)| key.as_ref())));
                    tracker.send(Some(keys));
                }
            }
        }
    }

    /// Whether `prefix` overlaps one `tracker` already broadcasts for: the
    /// one it overlaps.
    pub(crate) fn overlapping(&self, tracker: &Arc<Tracker>, prefix: &[u8]) -> Option<Bytes> {
        self.prefixes_of(tracker)
            .into_iter()
            .find(|other| other.starts_with(prefix) || prefix.starts_with(other))
    }
}

// ---------------------------------------------------------------- threads

thread_local! {
    /// The id of the connection whose command this thread is running, for
    /// `NOLOOP`; 0 when it is nobody's (the expiry sweep).
    static WRITER: Cell<u64> = const { Cell::new(0) };
    /// Whether [`READER`] is set.
    static READING: Cell<bool> = const { Cell::new(false) };
    /// The connection whose reads in the script this thread is running are
    /// to be remembered.
    static READER: RefCell<Option<Arc<Tracker>>> = const { RefCell::new(None) };
    /// The keys written on this thread, each with its writer, that `BCAST`
    /// connections are yet to be told of.
    static PENDING: RefCell<Vec<(Bytes, u64)>> = const { RefCell::new(Vec::new()) };
}

/// Whose command a thread is running: what [`Scope`] sets, to be handed to
/// another thread that runs part of the command (a script's own thread).
#[derive(Clone)]
pub(crate) struct Context {
    writer: u64,
    reader: Option<Arc<Tracker>>,
}

/// This thread's [`Context`].
pub(crate) fn context() -> Context {
    Context {
        writer: WRITER.get(),
        reader: READER.with(|reader| reader.borrow().clone()),
    }
}

/// While one of these lives, the writes of its thread are those of one
/// connection's command. When it is dropped, with no lock held, the `BCAST`
/// connections are told of them.
pub(crate) struct Scope<'a> {
    table: &'a Table,
    before: Context,
}

impl<'a> Scope<'a> {
    /// The thread runs a command of connection `writer`; `reader` is its
    /// tracker if the keys a script of the command reads are to be
    /// remembered.
    pub(crate) fn enter(table: &'a Table, writer: u64, reader: Option<Arc<Tracker>>) -> Scope<'a> {
        let before = adopt(Context { writer, reader });
        Scope { table, before }
    }
}

/// Make `context` this thread's, and return the one it had.
fn adopt(context: Context) -> Context {
    let before = self::context();
    WRITER.set(context.writer);
    READING.set(context.reader.is_some());
    READER.with(|reader| *reader.borrow_mut() = context.reader);
    before
}

/// The keys written on a thread that `BCAST` connections are yet to be told
/// of.
pub(crate) struct Written(Vec<(Bytes, u64)>);

/// Run `work` on this thread as part of the command another thread runs
/// with `context` (a script, on a thread with the stack for one). What it
/// writes is returned, for that thread to [`rejoin`].
pub(crate) fn adopted<R>(context: Context, work: impl FnOnce() -> R) -> (R, Written) {
    let before = adopt(context);
    let done = work();
    adopt(before);
    (done, Written(PENDING.with(|pending| std::mem::take(&mut *pending.borrow_mut()))))
}

/// Take over what another thread wrote for this thread's command.
pub(crate) fn rejoin(written: Written) {
    if !written.0.is_empty() {
        PENDING.with(|pending| pending.borrow_mut().extend(written.0));
    }
}

impl Drop for Scope<'_> {
    fn drop(&mut self) {
        self.table.broadcast();
        adopt(Context { writer: self.before.writer, reader: self.before.reader.take() });
    }
}

/// Remember, for `tracker`, the keys `args` (a whole command) reads, if it
/// is a command that only reads. Locks the shards of the keys, one at a
/// time, or uses the ones this thread holds.
pub(crate) fn remember(store: &Store, tracker: &Arc<Tracker>, args: &[Bytes]) {
    let Ok(row) = command::lookup(args) else {
        return;
    };
    remember_row(store, tracker, row, args);
}

fn remember_row(store: &Store, tracker: &Arc<Tracker>, row: &Command, args: &[Bytes]) {
    // What a script reads is remembered as it reads it, not by the keys
    // it was given.
    if !row.flags.contains(&"readonly") || row.flags.contains(&"script_runner") {
        return;
    }
    match command::keys(row, args) {
        Ok(keys) => {
            for key in keys {
                store.remember(key, tracker);
            }
        }
        // The specifications do not say where every key is (SORT_RO's BY
        // and GET patterns): the keys in the fixed places are remembered.
        Err(_) => {
            let (Ok(first), Ok(step)) = (usize::try_from(row.first_key), usize::try_from(row.key_step)) else {
                return;
            };
            if first == 0 || step == 0 {
                return;
            }
            let last = match usize::try_from(row.last_key) {
                Ok(last) => last.min(args.len().saturating_sub(1)),
                Err(_) => args.len().saturating_sub(row.last_key.unsigned_abs() as usize),
            };
            for at in (first..=last).step_by(step) {
                if let Some(key) = args.get(at) {
                    store.remember(key, tracker);
                }
            }
        }
    }
}

/// [`remember`] for a command a script calls, on behalf of the connection
/// that runs the script ([`Scope::enter`]'s `reader`). One test of a flag
/// when there is none.
#[inline]
pub(crate) fn remember_in_script(store: &Store, row: &Command, args: &[Bytes]) {
    if READING.get() {
        let reader = READER.with(|reader| reader.borrow().clone());
        if let Some(tracker) = reader {
            remember_row(store, &tracker, row, args);
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::pubsub::Event;
    use tokio::sync::mpsc::UnboundedReceiver;

    fn connection(id: u64) -> (Arc<Tracker>, UnboundedReceiver<Event>) {
        let (mailbox, events) = Mailbox::new(id);
        (Tracker::new(&mailbox), events)
    }

    /// Everything waiting in a mailbox, as text.
    fn drain(events: &mut UnboundedReceiver<Event>) -> Vec<String> {
        let mut out = Vec::new();
        while let Ok(event) = events.try_recv() {
            out.push(match event {
                Event::Invalidate(Some(keys), redirected) => {
                    format!("{}{}", if redirected { "redirected " } else { "" }, String::from_utf8_lossy(&keys).replace("\r\n", " "))
                }
                Event::Invalidate(None, _) => "everything".to_string(),
                Event::RedirectBroken(id) => format!("broken {id}"),
                _ => "other".to_string(),
            });
        }
        out
    }

    #[test]
    fn a_key_is_told_once_to_those_who_read_it() {
        let table = Table::default();
        let (a, mut a_events) = connection(1);
        let (b, mut b_events) = connection(2);
        table.enable(&a, 0, None, &[]);
        table.enable(&b, NOLOOP, None, &[]);
        let mut keys = Keys::default();
        assert!(!keys.active);
        keys.remember(b"k", &a);
        keys.remember(b"k", &a);
        keys.remember(b"k", &b);
        assert!(keys.active && keys.cares(b"k") && !keys.cares(b"other"));
        // Written by connection 2, which does not want to hear of its own.
        let scope = Scope::enter(&table, 2, None);
        keys.touched(b"k");
        keys.touched(b"k");
        drop(scope);
        assert_eq!(drain(&mut a_events), ["*1 $1 k "]);
        assert!(drain(&mut b_events).is_empty());
        assert!(!keys.active && keys.len() == 0);
    }

    #[test]
    fn tracking_turned_off_is_told_nothing_and_on_again_is() {
        let table = Table::default();
        let (a, mut events) = connection(1);
        table.enable(&a, 0, None, &[]);
        assert!(table.active());
        let mut keys = Keys::default();
        keys.remember(b"k", &a);
        keys.remember(b"j", &a);
        table.disable(&a);
        assert!(!table.active());
        keys.touched(b"k");
        assert!(drain(&mut events).is_empty());
        table.enable(&a, 0, None, &[]);
        keys.touched(b"j");
        assert_eq!(drain(&mut events), ["*1 $1 j "]);
        table.flushed();
        assert_eq!(drain(&mut events), ["everything"]);
    }

    #[test]
    fn broadcasts_go_by_prefix_in_order_and_skip_the_writer_that_asked() {
        let table = Table::default();
        let (a, mut a_events) = connection(1);
        let (b, mut b_events) = connection(2);
        table.enable(&a, BCAST, None, &[Bytes::from("b"), Bytes::from("a")]);
        table.enable(&b, BCAST | NOLOOP, None, &[]);
        assert!(table.broadcasting());
        assert_eq!(table.prefixes_of(&a), [Bytes::from("a"), Bytes::from("b")]);
        assert_eq!(table.overlapping(&a, b"ab"), Some(Bytes::from("a")));
        assert_eq!(table.overlapping(&a, b"c"), None);
        assert_eq!(table.overlapping(&b, b"c"), Some(Bytes::new()));
        let mut keys = Keys::default();
        keys.set_broadcast(true);
        {
            let _scope = Scope::enter(&table, 2, None);
            for key in ["b2", "a1", "zz", "a1", "c"] {
                keys.touched(key.as_bytes());
            }
        }
        assert_eq!(drain(&mut a_events), ["*1 $2 a1 ", "*1 $2 b2 "]);
        assert!(drain(&mut b_events).is_empty());
        {
            let _scope = Scope::enter(&table, 1, None);
            keys.touched(b"zz");
            keys.touched(b"a1");
        }
        assert_eq!(drain(&mut a_events), ["*1 $2 a1 "]);
        assert_eq!(drain(&mut b_events), ["*2 $2 a1 $2 zz "]);
        table.disable(&a);
        table.disable(&b);
        assert!(!table.broadcasting() && !table.active());
    }

    #[test]
    fn a_redirect_is_followed_until_its_target_is_gone() {
        let table = Table::default();
        let (a, mut a_events) = connection(1);
        let (target, mut target_events) = Mailbox::new(2);
        table.enable(&a, 0, Some((2, Arc::downgrade(&target))), &[]);
        assert_eq!(a.redirect(), Some(2));
        let mut keys = Keys::default();
        keys.remember(b"k", &a);
        keys.touched(b"k");
        assert_eq!(drain(&mut target_events), ["redirected *1 $1 k "]);
        assert!(drain(&mut a_events).is_empty());
        target.disconnected();
        keys.remember(b"k", &a);
        keys.touched(b"k");
        assert_eq!(drain(&mut a_events), ["broken 2"]);
        assert!(a.flags() & BROKEN != 0);
    }

    #[test]
    fn eviction_notifies_even_noloop_and_respects_redirect_and_avoid() {
        let table = Table::default();
        assert_eq!(table.max_keys(), DEFAULT_TRACKING_TABLE_MAX_KEYS);
        assert_eq!(table.total_keys(), 0);

        let (a, mut a_events) = connection(1);
        let (b, mut b_events) = connection(2);
        let (target, mut target_events) = Mailbox::new(3);
        table.enable(&a, NOLOOP, None, &[]);
        table.enable(&b, NOLOOP, Some((3, Arc::downgrade(&target))), &[]);

        let mut keys = Keys::default();
        assert!(keys.remember(b"k1", &a));
        assert!(!keys.remember(b"k1", &b));
        assert!(keys.remember(b"k2", &a));
        assert_eq!(keys.len(), 2);

        // Even while WRITER == 1 (a's own command), eviction MUST still notify `a`
        // (and redirect `b` to `target`), unlike write-triggered `touched`.
        let _scope = Scope::enter(&table, 1, None);
        assert_eq!(keys.evict_up_to(1, Some(b"k2")), 1);
        assert_eq!(keys.len(), 1);
        assert!(keys.active);
        assert_eq!(drain(&mut a_events), ["*1 $2 k1 "]);
        assert_eq!(drain(&mut target_events), ["redirected *1 $2 k1 "]);
        assert!(drain(&mut b_events).is_empty());

        // `avoid` prevents evicting `k2`; passing `None` evicts it and clears `active`.
        assert_eq!(keys.evict_up_to(1, Some(b"k2")), 0);
        assert_eq!(keys.evict_up_to(1, None), 1);
        assert_eq!(keys.len(), 0);
        assert!(!keys.active);
        assert_eq!(drain(&mut a_events), ["*1 $2 k2 "]);

        // Broken redirect during eviction sets BROKEN flag.
        target.disconnected();
        assert!(keys.remember(b"k3", &b));
        assert_eq!(keys.evict_up_to(1, None), 1);
        assert_eq!(drain(&mut b_events), ["broken 3"]);
        assert!(b.flags() & BROKEN != 0);
    }
}
