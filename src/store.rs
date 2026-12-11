//! The sharded key space.
//!
//! Keys are spread over N shards by hash; each shard is a map behind its own
//! mutex, so commands on different shards never wait for each other. Commands
//! that touch several keys lock the shards involved in ascending index order,
//! which makes them atomic without a global lock and cannot deadlock.
//!
//! Expiry times are absolute wall-clock milliseconds since the Unix epoch.
//! Every method that depends on time takes `now` as an argument, so tests can
//! drive the clock. A key whose expiry time has been reached is treated as
//! missing everywhere (lazy expiry); [`Store::sweep`] reclaims the memory of
//! expired keys nobody reads.

mod packed;
mod table;

use crate::value::{Value, ValueRef};
use bytes::Bytes;
use parking_lot::{Mutex, MutexGuard};
use std::collections::hash_map::RandomState;
use std::collections::{BTreeMap, VecDeque};
use std::hash::BuildHasher;
use std::ops::{Deref, DerefMut};
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::Arc;
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};
use packed::Packed;
use table::{table_hash, Block, BlockAddr, Payload, Table, INLINE_MAX};

/// The longest one call of [`Store::sweep`] keeps reclaiming expired keys:
/// 25 ms, as in Redis's active expire cycle (at most 25 ms of each 100 ms
/// tick). This bounds the work done per call while letting a large backlog
/// clear within a second or two (a key costs about 0.2 µs). Each shard's
/// lock is held for only one batch at a time; but the server runs the sweep
/// on an async worker thread, so a client task queued on that thread can
/// wait up to this long.
pub const SWEEP_TIME_BUDGET: Duration = Duration::from_millis(25);

/// Default shards per CPU core. With one shard per core, threads that pick
/// shards at random collide on a lock often enough that throughput stops
/// rising well before every core is busy (on an 11-core machine, the P0
/// benchmark peaked at 6 threads and fell after); with 8 per core it keeps
/// rising to the last core. Extra shards cost little: a few hundred bytes
/// each, and one more lock for commands that lock every shard.
pub const SHARDS_PER_CORE: usize = 8;

/// Wall-clock milliseconds since the Unix epoch.
pub fn now_ms() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| d.as_millis() as u64)
        .unwrap_or(0)
}

/// An expiry time as the store keeps it: `Some(u64::MAX)` becomes
/// `Some(u64::MAX - 1)`, as it always has. (Commands never come near: they
/// keep expiry times within `i64`.)
fn representable(expires_at: Option<u64>) -> Option<u64> {
    expires_at.map(|at| at.min(u64::MAX - 1))
}

/// Every key of a shard that has an expiry, ordered soonest first.
///
/// A key is named by its block's address, which is unique among live blocks
/// and stays put while the block lives; whenever a block with an expiry is
/// freed or replaced, its entry here goes too.
///
/// Most expiry times belong to one key or a few, and those keys are kept as
/// (time, address) pairs in one compact ordered set (about 16 bytes a key).
/// A time shared by more than [`PAIRS_PER_TIME`] keys gets a bucket of its
/// own, which stores the time once (about 8 bytes a key). Both are
/// [`Packed`] sets, so every change is O(log n) however the expiry times are
/// spread: one key among a million sharing a time is found by a search, not
/// a scan.
#[derive(Default)]
struct Expiries {
    /// (expiry time, key) for every key whose time has no bucket.
    pairs: Packed<(u64, BlockAddr)>,
    /// Expiry time -> its keys, for times shared by many keys.
    buckets: BTreeMap<u64, Packed<BlockAddr>>,
    /// Entries in `pairs` plus those of every bucket.
    total: usize,
}

/// A time with more keys than this moves them from pairs into a bucket of
/// its own. Under the bound, pairs cost less than a bucket's own overhead.
/// Tests use a tiny bound so that buckets come and go all the time.
#[cfg(not(test))]
const PAIRS_PER_TIME: usize = 64;
#[cfg(test)]
const PAIRS_PER_TIME: usize = 4;

/// A bucket that shrinks to this many keys goes back to pairs. It is well
/// below [`PAIRS_PER_TIME`], so a time whose key count hovers around one
/// bound does not move back and forth on every change.
const BUCKET_MIN: usize = PAIRS_PER_TIME / 2;

impl Expiries {
    /// The pairs with expiry time `at`, from the lowest address up.
    fn pairs_at(&self, at: u64) -> impl Iterator<Item = (u64, BlockAddr)> + '_ {
        self.pairs
            .iter_from(&(at, BlockAddr::LOWEST))
            .take_while(move |&(time, _)| time == at)
    }

    fn insert(&mut self, at: u64, block: BlockAddr) {
        self.total += 1;
        if let Some(bucket) = self.buckets.get_mut(&at) {
            bucket.insert(block);
            return;
        }
        self.pairs.insert((at, block));
        if self.pairs_at(at).nth(PAIRS_PER_TIME).is_some() {
            // One too many: the time's keys move to a bucket (already in
            // address order).
            let blocks: Vec<BlockAddr> = self.pairs_at(at).map(|(_, block)| block).collect();
            for &block in &blocks {
                self.pairs.remove(&(at, block));
            }
            self.buckets.insert(at, Packed::from_sorted(&blocks));
        }
    }

    fn remove(&mut self, at: u64, block: BlockAddr) {
        if let Some(bucket) = self.buckets.get_mut(&at) {
            if bucket.remove(&block) {
                self.total -= 1;
                self.shrunk(at);
            }
        } else if self.pairs.remove(&(at, block)) {
            self.total -= 1;
        }
    }

    /// After the bucket for `at` lost a key: one that is down to
    /// [`BUCKET_MIN`] keys goes back to pairs.
    fn shrunk(&mut self, at: u64) {
        if self.buckets[&at].len() <= BUCKET_MIN {
            let bucket = self.buckets.remove(&at).expect("found above");
            for block in bucket.iter() {
                self.pairs.insert((at, block));
            }
        }
    }

    /// Note that `old` gives way to `new` (either may be absent; both may
    /// name the same block).
    fn replace(&mut self, old: Option<(u64, BlockAddr)>, new: Option<(u64, BlockAddr)>) {
        if old != new {
            if let Some((at, block)) = old {
                self.remove(at, block);
            }
            if let Some((at, block)) = new {
                self.insert(at, block);
            }
        }
    }

    /// Remove and return the soonest entry if it has expired by `now`.
    fn pop_expired(&mut self, now: u64) -> Option<BlockAddr> {
        let pair = self.pairs.first().filter(|&(at, _)| at <= now);
        let bucket = self.buckets.first_key_value().map(|(&at, _)| at);
        let block = match (pair, bucket) {
            (Some((at, _)), Some(bucket)) if at <= bucket => self.pairs.pop_first()?.1,
            (Some(_), None) => self.pairs.pop_first()?.1,
            (_, Some(at)) if at <= now => {
                let bucket = self.buckets.get_mut(&at).expect("found above");
                let block = bucket.pop_last().expect("a bucket is never empty");
                self.shrunk(at);
                block
            }
            _ => return None,
        };
        self.total -= 1;
        Some(block)
    }

    /// Number of entries whose expiry time has been reached by `now`.
    fn expired_len(&self, now: u64) -> usize {
        let pairs = self.pairs.count_while(|&(at, _)| at <= now);
        let grouped: usize = self
            .buckets
            .range(..=now)
            .map(|(_, bucket)| bucket.len())
            .sum();
        pairs + grouped
    }

    fn len(&self) -> usize {
        self.total
    }

    #[cfg(test)]
    fn is_empty(&self) -> bool {
        self.total == 0
    }

    /// Every entry, checking on the way the shape of the index.
    #[cfg(test)]
    fn entries(&self) -> Vec<(u64, BlockAddr)> {
        self.pairs.check();
        let mut entries: Vec<_> = self.pairs.iter().collect();
        for run in entries.chunk_by(|a, b| a.0 == b.0) {
            assert!(run.len() <= PAIRS_PER_TIME, "too many pairs on one time");
        }
        for (&at, bucket) in &self.buckets {
            bucket.check();
            assert!(bucket.len() > BUCKET_MIN);
            assert!(self.pairs_at(at).next().is_none(), "time {at} is in both");
            entries.extend(bucket.iter().map(|block| (at, block)));
        }
        entries
    }

    fn clear(&mut self) {
        self.pairs = Packed::new();
        self.buckets.clear();
        self.total = 0;
    }
}

/// A block's entry in [`Expiries`], if it has an expiry.
fn expiry_entry(block: &Block) -> Option<(u64, BlockAddr)> {
    block.expiry().map(|at| (at, block.addr()))
}

/// One slice of the key space. Reached only through a lock on [`Store`].
///
/// Each key lives in one [`Block`] (key, expiry and value, with strings of
/// up to [`INLINE_MAX`] bytes inline) filed in a [`Table`]; see the `table`
/// module for the layout.
#[derive(Default)]
pub struct Shard {
    table: Table,
    /// Every key that has an expiry. Kept in step with `table` by the
    /// methods below: every block in `table` with an expiry is listed here,
    /// under its address and expiry, and nothing else is.
    expiries: Expiries,
    /// The store's hasher (a copy: same keys, same hashes).
    hasher: RandomState,
    /// The key [`Store::lock`] last hashed to pick this shard, and its hash.
    memo: Memo,
    /// Set by every method that may change a key's value or expiry; read and
    /// cleared by the store's [`Hooks`] when the lock is released.
    changed: bool,
    /// Whether [`Hooks`] are installed, so that expired keys removed here
    /// are noted in `expired`.
    journaled: bool,
    /// Keys removed because they had expired since the lock was taken (only
    /// when `journaled`), for the [`Hooks`] to log.
    expired: Vec<Bytes>,
}

/// Longest key [`Memo`] holds. Longer keys are simply hashed again.
const MEMO_MAX: usize = 48;

/// One key and its hash, so that the usual pattern `store.lock(key)` then
/// `shard.get(key, now)` hashes the key once rather than twice. Checked by
/// comparing the key's bytes, so it can never give a wrong hash.
struct Memo {
    len: usize,
    hash: u64,
    bytes: [u8; MEMO_MAX],
}

impl Default for Memo {
    fn default() -> Memo {
        Memo {
            len: usize::MAX,
            hash: 0,
            bytes: [0; MEMO_MAX],
        }
    }
}

impl Shard {
    fn with_hasher(hasher: RandomState) -> Shard {
        Shard {
            hasher,
            ..Shard::default()
        }
    }

    /// Note that `key`, which hashes to `hash` under this shard's hasher, is
    /// about to be used.
    fn remember(&mut self, key: &[u8], hash: u64) {
        if let Some(bytes) = self.memo.bytes.get_mut(..key.len()) {
            bytes.copy_from_slice(key);
            self.memo.len = key.len();
            self.memo.hash = hash;
        }
    }

    /// `key`'s hash in the table.
    fn hash_of(&self, key: &[u8]) -> u32 {
        table_hash(
            if key.len() == self.memo.len && key == &self.memo.bytes[..key.len()] {
                self.memo.hash
            } else {
                self.hasher.hash_one(key)
            },
        )
    }

    /// `key`'s table hash, and its slot if it is present (live or not).
    fn locate(&self, key: &[u8]) -> (u32, Option<usize>) {
        let hash = self.hash_of(key);
        (hash, self.table.find(hash, key))
    }

    /// The slot of `key` if it is live. An expired key is removed.
    fn find_live(&mut self, key: &[u8], now: u64) -> Option<usize> {
        let (_, at) = self.locate(key);
        let at = at?;
        if self.table.block(at).expired(now) {
            self.remove_expired_at(at);
            return None;
        }
        Some(at)
    }

    /// Take out the block in slot `at`, which has expired.
    fn remove_expired_at(&mut self, at: usize) {
        let block = self.remove_at(at);
        self.note_expired(block.key());
    }

    /// Note that `key` was removed because it had expired.
    fn note_expired(&mut self, key: &[u8]) {
        if self.journaled {
            self.expired.push(Bytes::copy_from_slice(key));
        }
    }

    /// Take the block in slot `at` out, keeping `expiries` in step.
    fn remove_at(&mut self, at: usize) -> Block {
        let block = self.table.remove(at);
        self.expiries.replace(expiry_entry(&block), None);
        block
    }

    /// Replace the block in slot `at` with `f` of it (same key), keeping
    /// `expiries` in step.
    fn rebuild(&mut self, at: usize, f: impl FnOnce(Block) -> Block) {
        let old = expiry_entry(self.table.block(at));
        self.table.map_block(at, f);
        self.expiries
            .replace(old, expiry_entry(self.table.block(at)));
    }

    /// Make the block in slot `at` hold a boxed [`Value`] (see
    /// [`Block::into_boxed`]) and lend it.
    fn boxed_value(&mut self, at: usize) -> &mut Value {
        if !self.table.block(at).is_boxed() {
            self.rebuild(at, Block::into_boxed);
        }
        self.table
            .block_mut(at)
            .value_mut()
            .expect("the block was just boxed")
    }

    pub fn get(&mut self, key: &[u8], now: u64) -> Option<ValueRef<'_>> {
        let at = self.find_live(key, now)?;
        Some(self.table.block(at).value())
    }

    /// The value under a live key, for changing it in place (its expiry
    /// stays). A string lent this way moves out of its entry into a boxed
    /// `Value`, which costs memory until the key is next set: change
    /// strings with [`Shard::set`] where that will do.
    ///
    /// Lending does not count as a change: a caller that changes the value
    /// must say so with [`Shard::mark_changed`], or persistence will not log
    /// it.
    pub fn get_mut(&mut self, key: &[u8], now: u64) -> Option<&mut Value> {
        let at = self.find_live(key, now)?;
        Some(self.boxed_value(at))
    }

    pub fn contains(&mut self, key: &[u8], now: u64) -> bool {
        self.find_live(key, now).is_some()
    }

    /// Store `value` under `key`, replacing any old value and expiry.
    ///
    /// `value` is kept as it is, so every `Bytes` in it must own its
    /// allocation: a slice of a connection's read buffer would keep the whole
    /// buffer alive (see `commands::owned`). Use
    /// [`Shard::set_string`] for a string taken from a command.
    pub fn set(&mut self, key: &[u8], value: Value, expires_at: Option<u64>) {
        match value {
            Value::String(text) if text.len() <= INLINE_MAX => {
                self.store(key, Payload::Inline(&text), expires_at)
            }
            other => self.store(key, Payload::Boxed(Box::new(other)), expires_at),
        }
    }

    /// Store a copy of the string `value` under `key`, replacing any old
    /// value and expiry. Short strings are copied into the key's entry and
    /// long ones into an allocation of their own, so `value` may be a slice
    /// of a command buffer.
    pub fn set_string(&mut self, key: &[u8], value: &[u8], expires_at: Option<u64>) {
        if value.len() <= INLINE_MAX {
            self.store(key, Payload::Inline(value), expires_at);
        } else {
            let value = Value::String(Bytes::copy_from_slice(value));
            self.store(key, Payload::Boxed(Box::new(value)), expires_at);
        }
    }

    fn store(&mut self, key: &[u8], payload: Payload<'_>, expires_at: Option<u64>) {
        self.changed = true;
        let expires_at = representable(expires_at);
        match self.locate(key) {
            (_, Some(at)) => {
                // A string replacing one of the same length is written over
                // it, saving an allocation.
                if let Payload::Inline(text) = payload {
                    let block = self.table.block_mut(at);
                    let old = expiry_entry(block);
                    if block.overwrite_inline(text, expires_at) {
                        let new = expiry_entry(block);
                        self.expiries.replace(old, new);
                        return;
                    }
                }
                let block = Block::new(key, payload, expires_at);
                // The old block is freed here, under the lock, as before.
                self.rebuild(at, |_| block);
            }
            (hash, None) => {
                let block = Block::new(key, payload, expires_at);
                self.expiries.replace(None, expiry_entry(&block));
                self.table.insert(hash, block);
            }
        }
    }

    /// The value under `key`, created with `make` if the key is missing. An
    /// existing value keeps its expiry; a new one has none. As with
    /// [`Shard::get_mut`], an existing string moves into a boxed `Value`.
    /// Only creating the value counts as a change (see [`Shard::mark_changed`]).
    pub fn get_or_insert_with(
        &mut self,
        key: &[u8],
        now: u64,
        make: impl FnOnce() -> Value,
    ) -> &mut Value {
        let (hash, found) = self.locate(key);
        let at = match found {
            Some(at) if !self.table.block(at).expired(now) => at,
            found => {
                // Missing, or expired: replace it as if it had been deleted.
                if let Some(at) = found {
                    self.remove_expired_at(at);
                }
                let block = Block::new(key, Payload::Boxed(Box::new(make())), None);
                self.changed = true;
                self.table.insert(hash, block)
            }
        };
        self.boxed_value(at)
    }

    /// Note that a value lent by [`Shard::get_mut`] or
    /// [`Shard::get_or_insert_with`] was changed. Every other method that
    /// changes a key notes it itself. Call it only for a real change: an
    /// unchanged key is not logged, and a failed command must not be.
    pub fn mark_changed(&mut self) {
        self.changed = true;
    }

    /// Delete `key` if it holds a collection with no elements left. Call this
    /// after removing elements, because an empty collection must not exist.
    /// Returns true if the key was deleted.
    pub fn remove_if_empty(&mut self, key: &[u8]) -> bool {
        let (_, found) = self.locate(key);
        match found {
            Some(at) if self.table.block(at).value().is_empty_collection() => {
                self.remove_at(at);
                self.changed = true;
                true
            }
            _ => false,
        }
    }

    /// Remove a live key and return its value.
    pub fn remove(&mut self, key: &[u8], now: u64) -> Option<Value> {
        let (_, at) = self.locate(key);
        let block = self.remove_at(at?);
        if block.expired(now) {
            self.note_expired(key);
            return None;
        }
        self.changed = true;
        Some(block.into_value())
    }

    /// Remove a live key. Returns whether there was one.
    pub fn delete(&mut self, key: &[u8], now: u64) -> bool {
        let (_, at) = self.locate(key);
        let Some(at) = at else {
            return false;
        };
        if self.remove_at(at).expired(now) {
            self.note_expired(key);
            return false;
        }
        self.changed = true;
        true
    }

    /// The expiry of a live key: `None` if the key is missing, `Some(None)`
    /// if it never expires, `Some(Some(t))` if it expires at `t`.
    pub fn expiry(&mut self, key: &[u8], now: u64) -> Option<Option<u64>> {
        let at = self.find_live(key, now)?;
        Some(self.table.block(at).expiry())
    }

    /// Change the expiry of a live key. Returns false if the key is missing.
    /// The caller must not pass a time that has already been reached; delete
    /// the key instead.
    pub fn set_expiry(&mut self, key: &[u8], expires_at: Option<u64>, now: u64) -> bool {
        let expires_at = representable(expires_at);
        let Some(at) = self.find_live(key, now) else {
            return false;
        };
        self.changed = true;
        let block = self.table.block_mut(at);
        let old = expiry_entry(block);
        if block.set_expiry_in_place(expires_at) {
            let new = expiry_entry(block);
            self.expiries.replace(old, new);
        } else {
            self.rebuild(at, |block| block.with_expiry(expires_at));
        }
        true
    }

    /// Number of keys held, including expired keys not yet reclaimed.
    pub fn len(&self) -> usize {
        self.table.len()
    }

    pub fn is_empty(&self) -> bool {
        self.table.len() == 0
    }

    pub fn clear(&mut self) {
        self.changed = true;
        self.table.clear();
        self.expiries.clear();
    }

    /// Reclaim up to `limit` expired keys. Returns how many were removed.
    pub fn sweep(&mut self, now: u64, limit: usize) -> usize {
        let mut garbage = Vec::new();
        self.sweep_into(now, limit, &mut garbage)
    }

    /// Like [`Shard::sweep`], but moves the removed entries into `garbage`
    /// so the caller can free them after releasing the lock.
    fn sweep_into(&mut self, now: u64, limit: usize, garbage: &mut Vec<Block>) -> usize {
        let mut removed = 0;
        while removed < limit {
            let Some(addr) = self.expiries.pop_expired(now) else {
                break;
            };
            // SAFETY: every address in `expiries` is that of a block in
            // `table` (see `Shard::expiries`), and that block is left alone
            // until its key has been hashed.
            let hash = table_hash(self.hasher.hash_one(unsafe { addr.key() }));
            if let Some(at) = self.table.find_addr(hash, addr) {
                let block = self.table.remove(at);
                self.note_expired(block.key());
                garbage.push(block);
            }
            removed += 1;
        }
        removed
    }

    /// Every live key with its value, in no particular order. Expired keys
    /// are skipped but not reclaimed.
    pub fn iter_live(&self, now: u64) -> impl Iterator<Item = (&[u8], ValueRef<'_>)> {
        self.iter_live_hashed(now)
            .map(|(_, key, value)| (key, value))
    }

    /// Every key held, expired or not, with its value and expiry: the
    /// shard's exact contents, for a snapshot.
    pub fn iter_all(&self) -> impl Iterator<Item = (&[u8], ValueRef<'_>, Option<u64>)> {
        self.table
            .iter()
            .map(|(_, block)| (block.key(), block.value(), block.expiry()))
    }

    /// Whether a method that may change a key has run since the flag was
    /// last cleared, and clear it.
    pub fn take_changed(&mut self) -> bool {
        std::mem::take(&mut self.changed)
    }

    /// The keys removed because they had expired since this was last called
    /// (collected only while [`Hooks`] are installed).
    pub fn take_expired(&mut self) -> Vec<Bytes> {
        std::mem::take(&mut self.expired)
    }

    /// Whether the [`Hooks`] have anything to hear about.
    fn needs_unlock_hook(&self) -> bool {
        self.changed || !self.expired.is_empty()
    }

    /// Like [`Shard::iter_live`], with each key's table hash.
    fn iter_live_hashed(&self, now: u64) -> impl Iterator<Item = (u32, &[u8], ValueRef<'_>)> {
        self.table
            .iter()
            .filter(move |(_, block)| !block.expired(now))
            .map(|(hash, block)| (hash, block.key(), block.value()))
    }

    /// Number of keys whose expiry time has been reached but which have not
    /// been reclaimed yet.
    fn expired_len(&self, now: u64) -> usize {
        self.expiries.expired_len(now)
    }

    /// Number of live keys (unlike [`Shard::len`], expired keys do not count).
    pub fn live_len(&self, now: u64) -> usize {
        self.table.len() - self.expired_len(now)
    }

    /// Number of live keys that have an expiry.
    pub fn expiring_len(&self, now: u64) -> usize {
        self.expiries.len() - self.expired_len(now)
    }
}

/// A shard's lock, alone on its cache lines (128 bytes covers the line size
/// of Apple silicon and the adjacent-line prefetch of x86), so threads
/// working on neighbouring shards do not slow each other down.
#[repr(align(128))]
struct PaddedShard(Mutex<Shard>);

impl Deref for PaddedShard {
    type Target = Mutex<Shard>;
    fn deref(&self) -> &Mutex<Shard> {
        &self.0
    }
}

/// Callbacks a [`Store`] makes as shard locks are taken and released, so
/// that persistence can log each change while the lock that ordered it is
/// still held (see `crate::journal`). Installed with [`Store::set_hooks`].
///
/// Only locks taken through [`Store::lock`], [`Store::lock_many`],
/// [`Store::lock_all`], [`Store::lock_shard`] and [`Store::sweep`] call them;
/// the read-only walks (`len`, `keys`, `key_counts`, `scan`) do not.
///
/// Invariant the journal relies on: every removal of a key *because it has
/// expired* (lazy expiry in any method, and the sweep) goes through
/// `Shard::note_expired`, and every other change sets `Shard::changed`.
pub trait Hooks: Send + Sync {
    /// Shard `index` has just been locked; nothing has used it yet.
    fn locked(&self, index: usize, shard: &mut Shard);
    /// The locks on `shards` are about to be released, and at least one of
    /// them was changed or had expired keys removed (see
    /// [`Shard::take_changed`] and [`Shard::take_expired`]). `indexes` are
    /// their shard numbers, in the same order.
    fn unlocking(&self, indexes: &[usize], shards: &mut [&mut Shard]);
}

/// The whole key space.
pub struct Store {
    shards: Box<[PaddedShard]>,
    hasher: RandomState,
    /// The shard the next [`Store::sweep`] starts from: where the last one
    /// ran out of time, so every shard gets its turn.
    sweep_start: AtomicUsize,
    hooks: Option<Arc<dyn Hooks>>,
}

impl Store {
    /// A store with `shards` shards (at least one).
    pub fn new(shards: usize) -> Store {
        let shards = shards.max(1);
        let hasher = RandomState::new();
        Store {
            shards: (0..shards)
                .map(|_| PaddedShard(Mutex::new(Shard::with_hasher(hasher.clone()))))
                .collect(),
            hasher,
            sweep_start: AtomicUsize::new(0),
            hooks: None,
        }
    }

    /// Install `hooks`; from now on every change made under a lock is
    /// reported to them. Any change made before is forgotten.
    pub fn set_hooks(&mut self, hooks: Arc<dyn Hooks>) {
        for shard in self.shards.iter_mut() {
            let shard = shard.0.get_mut();
            shard.journaled = true;
            shard.changed = false;
            shard.expired.clear();
        }
        self.hooks = Some(hooks);
    }

    fn hooks(&self) -> Option<&dyn Hooks> {
        self.hooks.as_deref()
    }

    /// A store with [`SHARDS_PER_CORE`] shards per available CPU core.
    pub fn with_default_shards() -> Store {
        let cores = std::thread::available_parallelism().map_or(1, |n| n.get());
        Store::new(cores * SHARDS_PER_CORE)
    }

    pub fn shard_count(&self) -> usize {
        self.shards.len()
    }

    pub fn shard_index(&self, key: &[u8]) -> usize {
        self.index_of(self.hasher.hash_one(key))
    }

    fn index_of(&self, hash: u64) -> usize {
        (hash % self.shards.len() as u64) as usize
    }

    /// Lock the shard that owns `key`.
    pub fn lock(&self, key: &[u8]) -> ShardGuard<'_> {
        let hash = self.hasher.hash_one(key);
        let mut guard = self.lock_shard(self.index_of(hash));
        guard.remember(key, hash);
        guard
    }

    /// Lock shard number `index` (below [`Store::shard_count`]).
    pub fn lock_shard(&self, index: usize) -> ShardGuard<'_> {
        let mut shard = self.shards[index].lock();
        let hooks = self.hooks();
        if let Some(hooks) = hooks {
            hooks.locked(index, &mut shard);
        }
        ShardGuard {
            shard,
            index,
            hooks,
        }
    }

    /// Lock every shard that owns one of `keys`, for an atomic multi-key
    /// command. Never call this, or [`Store::lock`], while already holding a
    /// shard lock.
    pub fn lock_many<K: AsRef<[u8]>>(&self, keys: &[K]) -> Locked<'_> {
        let mut indexes: Vec<usize> = keys.iter().map(|k| self.shard_index(k.as_ref())).collect();
        indexes.sort_unstable();
        indexes.dedup();
        self.lock_indexes(indexes)
    }

    /// Lock every shard, for commands that act on the whole key space.
    pub fn lock_all(&self) -> Locked<'_> {
        self.lock_indexes((0..self.shards.len()).collect())
    }

    /// Lock every shard to read them, without the [`Hooks::locked`]
    /// callback (a read needs nothing done to a shard first). The caller
    /// must not change anything.
    fn lock_all_to_read(&self) -> Locked<'_> {
        Locked {
            store: self,
            guards: (0..self.shards.len()).map(|i| (i, self.shards[i].lock())).collect(),
        }
    }

    /// `indexes` must be ascending and free of duplicates.
    fn lock_indexes(&self, indexes: Vec<usize>) -> Locked<'_> {
        let hooks = self.hooks();
        let guards = indexes
            .into_iter()
            .map(|i| {
                let mut shard = self.shards[i].lock();
                if let Some(hooks) = hooks {
                    hooks.locked(i, &mut shard);
                }
                (i, shard)
            })
            .collect();
        Locked {
            store: self,
            guards,
        }
    }

    /// Total keys held, including expired keys not yet reclaimed. Each shard
    /// is read in turn, so the total is not a single point-in-time snapshot.
    pub fn len(&self) -> usize {
        self.shards.iter().map(|s| s.lock().len()).sum()
    }

    pub fn is_empty(&self) -> bool {
        self.len() == 0
    }

    /// Remove every key, atomically.
    pub fn clear(&self) {
        let mut all = self.lock_all();
        for shard in all.shards_mut() {
            shard.clear();
        }
    }

    /// Reclaim expired keys, `batch` at a time per shard, until none are
    /// left or [`SWEEP_TIME_BUDGET`] has been spent. Returns how many were
    /// removed.
    ///
    /// A shard's lock is held for one batch at a time and released fairly
    /// between batches (a waiting client gets it before the next batch), and
    /// the removed keys are freed after the lock is released, so clients
    /// wait at most about one batch. The shards are visited in turn, one
    /// batch each; the budget is checked after every batch, and when it runs
    /// out the next call resumes with the next shard in line. At least one
    /// batch is swept per call.
    pub fn sweep(&self, now: u64, batch: usize) -> usize {
        if batch == 0 {
            return 0;
        }
        let deadline = Instant::now() + SWEEP_TIME_BUDGET;
        let count = self.shards.len();
        let start = self.sweep_start.load(Ordering::Relaxed) % count;
        // Shards that may still hold expired keys, in visiting order.
        let mut pending: VecDeque<usize> = (0..count).map(|i| (start + i) % count).collect();
        let mut garbage = Vec::with_capacity(batch.min(4_096));
        let mut removed = 0;
        while let Some(index) = pending.pop_front() {
            let mut shard = self.shards[index].lock();
            if let Some(hooks) = self.hooks() {
                hooks.locked(index, &mut shard);
            }
            let swept = shard.sweep_into(now, batch, &mut garbage);
            if let Some(hooks) = self.hooks() {
                if shard.needs_unlock_hook() {
                    hooks.unlocking(&[index], &mut [&mut shard]);
                }
            }
            MutexGuard::unlock_fair(shard);
            garbage.clear();
            removed += swept;
            if swept == batch {
                pending.push_back(index);
            }
            if Instant::now() >= deadline {
                let next = pending.front().copied().unwrap_or((index + 1) % count);
                self.sweep_start.store(next, Ordering::Relaxed);
                return removed;
            }
        }
        self.sweep_start
            .store((start + 1) % count, Ordering::Relaxed);
        removed
    }

    /// Every live key for which `keep` returns true, as one point-in-time
    /// snapshot (all shards are locked for the duration). The order is
    /// unspecified. `keep` must not touch the store.
    pub fn keys(&self, now: u64, mut keep: impl FnMut(&[u8], ValueRef<'_>) -> bool) -> Vec<Bytes> {
        let mut all = self.lock_all_to_read();
        let mut keys = Vec::new();
        for shard in all.shards_mut() {
            for (key, value) in shard.iter_live(now) {
                if keep(key, value) {
                    keys.push(Bytes::copy_from_slice(key));
                }
            }
        }
        keys
    }

    /// `(live keys, live keys with an expiry)` as one point-in-time snapshot.
    /// Unlike [`Store::len`], expired keys awaiting reclamation do not count.
    pub fn key_counts(&self, now: u64) -> (usize, usize) {
        let mut all = self.lock_all_to_read();
        all.shards_mut().fold((0, 0), |(keys, expiring), shard| {
            (
                keys + shard.live_len(now),
                expiring + shard.expiring_len(now),
            )
        })
    }

    /// Number of low cursor bits that hold the position within a shard; the
    /// bits above them hold the shard index.
    fn scan_position_bits(&self) -> u32 {
        let shard_bits = u64::BITS - (self.shards.len() as u64 - 1).leading_zeros();
        u64::BITS - shard_bits
    }

    /// One step of an incremental walk over the key space (`SCAN`).
    ///
    /// Start with cursor 0 and pass each returned cursor to the next call; a
    /// returned cursor of 0 means the walk is complete. Each call examines
    /// about `budget` live keys (at least one) and returns those for which
    /// `keep` is true, so a call may return fewer keys than `budget`, or
    /// none, without the walk being over. `keep` must not touch the store.
    ///
    /// # Design
    ///
    /// Every key has a fixed place in a total order: first its shard index,
    /// then its *position*, which is its 32-bit table hash (the high half of
    /// the hash that picks its shard), scaled up to fill the cursor's low
    /// bits. The hasher never changes during the store's lifetime and no
    /// table layout is involved, so a key's place does not move when other
    /// keys are added or removed or when a table resizes. A cursor is
    /// simply the first place not yet visited (shard index in the high bits,
    /// position in the low bits), and each call returns the next keys in
    /// order from there, locking one shard at a time. Keys that share a
    /// position (a hash collision in the kept bits) are always returned in
    /// the same call, so a cursor never points into the middle of such a
    /// group.
    ///
    /// Guarantees: a key that is live from the first call of a walk to the
    /// last is returned exactly once; a walk always terminates with cursor 0
    /// provided the number of keys stays bounded; any `u64` is accepted as a
    /// cursor (one that names a shard that does not exist ends the walk).
    ///
    /// # Weaknesses
    ///
    /// - A shard keeps no index by position, so each call reads the whole
    ///   hash array of the shard it resumes in (and the entries at or after
    ///   the cursor): a call costs O(keys in that shard) while holding that
    ///   shard's lock, and a complete walk costs
    ///   O(n²/(budget·shards)) rather than Redis's O(n). An ordered
    ///   per-shard index would fix this but means changing how `Shard`
    ///   stores its keys.
    /// - The walk is not a snapshot. A key added, deleted or expiring during
    ///   the walk may or may not be returned. A key deleted and re-created
    ///   during the walk, or renamed, may be returned twice or (for a rename,
    ///   under its new name) not at all, as in Redis.
    /// - Cursors are only meaningful for the store that issued them: the
    ///   hasher is seeded randomly per store, so a cursor carried over a
    ///   restart resumes at an arbitrary place.
    pub fn scan(
        &self,
        cursor: u64,
        budget: usize,
        now: u64,
        mut keep: impl FnMut(&[u8], ValueRef<'_>) -> bool,
    ) -> (u64, Vec<Bytes>) {
        let position_bits = self.scan_position_bits();
        // With a single shard the position is the whole hash, and shifting a
        // u64 by 64 is not allowed, hence the checked shifts.
        let max_position = u64::MAX.checked_shr(u64::BITS - position_bits).unwrap_or(0);
        // A key's table hash, at the top of the position bits (of which
        // there are at least 32 unless there are over 2^32 shards).
        let position_of = |hash: u32| match position_bits.checked_sub(u32::BITS) {
            Some(shift) => u64::from(hash) << shift,
            None => u64::from(hash >> (u32::BITS - position_bits)),
        };
        let encode = |shard: usize, position: u64| {
            (shard as u64).checked_shl(position_bits).unwrap_or(0) | position
        };

        let mut index = cursor.checked_shr(position_bits).unwrap_or(0);
        let mut from = cursor & max_position;
        let mut budget = budget.max(1);
        let mut found = Vec::new();
        while index < self.shards.len() as u64 {
            let shard = self.shards[index as usize].lock();
            let mut candidates: Vec<(u64, &Block)> = shard
                .table
                .iter()
                .map(|(hash, block)| (position_of(hash), block))
                .filter(|(position, block)| *position >= from && !block.expired(now))
                .collect();
            // If the rest of this shard is more than the budget allows, stop
            // after the position of the budget-th key (taking the whole group
            // of keys at that position).
            let stop_after = if candidates.len() > budget {
                let (_, nth, _) = candidates.select_nth_unstable_by_key(budget - 1, |c| c.0);
                Some(nth.0)
            } else {
                None
            };
            budget = budget.saturating_sub(candidates.len());
            for (position, block) in candidates {
                if stop_after.is_none_or(|last| position <= last)
                    && keep(block.key(), block.value())
                {
                    found.push(Bytes::copy_from_slice(block.key()));
                }
            }
            match stop_after {
                Some(last) if last < max_position => {
                    return (encode(index as usize, last + 1), found);
                }
                _ => {
                    index += 1;
                    from = 0;
                }
            }
            if budget == 0 {
                break;
            }
        }
        if index < self.shards.len() as u64 {
            // `index` is at least 1 here, so this cursor is never 0.
            (encode(index as usize, 0), found)
        } else {
            (0, found)
        }
    }
}

/// One shard, locked by [`Store::lock`] or [`Store::lock_shard`].
pub struct ShardGuard<'a> {
    shard: MutexGuard<'a, Shard>,
    index: usize,
    hooks: Option<&'a dyn Hooks>,
}

impl Deref for ShardGuard<'_> {
    type Target = Shard;
    fn deref(&self) -> &Shard {
        &self.shard
    }
}

impl DerefMut for ShardGuard<'_> {
    fn deref_mut(&mut self) -> &mut Shard {
        &mut self.shard
    }
}

impl Drop for ShardGuard<'_> {
    fn drop(&mut self) {
        // Runs before the field's own drop, so the lock is still held.
        if let Some(hooks) = self.hooks {
            if self.shard.needs_unlock_hook() {
                hooks.unlocking(&[self.index], &mut [&mut self.shard]);
            }
        }
    }
}

/// A set of shards locked together by [`Store::lock_many`] or
/// [`Store::lock_all`].
pub struct Locked<'a> {
    store: &'a Store,
    guards: Vec<(usize, MutexGuard<'a, Shard>)>,
}

impl<'a> Locked<'a> {
    /// The shard that owns `key`.
    ///
    /// # Panics
    /// If `key` was not among the keys this lock was taken for.
    pub fn shard(&mut self, key: &[u8]) -> &mut Shard {
        let hash = self.store.hasher.hash_one(key);
        let index = self.store.index_of(hash);
        let slot = self
            .guards
            .binary_search_by_key(&index, |(i, _)| *i)
            .expect("key's shard was not locked");
        let shard = &mut *self.guards[slot].1;
        shard.remember(key, hash);
        shard
    }

    /// Every locked shard.
    pub fn shards_mut<'s>(&'s mut self) -> impl Iterator<Item = &'s mut Shard> + use<'s, 'a> {
        self.guards.iter_mut().map(|(_, guard)| &mut **guard)
    }
}

impl Drop for Locked<'_> {
    fn drop(&mut self) {
        // Runs before the guards are dropped, so every lock is still held.
        if let Some(hooks) = self.store.hooks() {
            if self.guards.iter().any(|(_, shard)| shard.needs_unlock_hook()) {
                let indexes: Vec<usize> = self.guards.iter().map(|(index, _)| *index).collect();
                let mut shards: Vec<&mut Shard> = self.shards_mut().collect();
                hooks.unlocking(&indexes, &mut shards);
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::collections::BTreeSet;
    use std::sync::Arc;

    fn s(text: &'static str) -> Value {
        Value::String(Bytes::from_static(text.as_bytes()))
    }

    fn k(text: &'static str) -> Bytes {
        Bytes::from_static(text.as_bytes())
    }

    impl Shard {
        /// Check that `expiries` lists exactly the blocks with an expiry.
        fn check_expiries(&self) {
            let listed: BTreeSet<(u64, BlockAddr)> = self
                .table
                .iter()
                .filter_map(|(_, block)| expiry_entry(block))
                .collect();
            let entries = self.expiries.entries();
            let indexed: BTreeSet<(u64, BlockAddr)> = entries.iter().copied().collect();
            assert_eq!(listed, indexed);
            // No entry is listed twice, and the total is right.
            assert_eq!(indexed.len(), entries.len());
            assert_eq!(entries.len(), self.expiries.len());
        }
    }

    /// A shard against a plain map of (value, expiry), through every kind of
    /// change: strings inline and boxed, collections, expiries added,
    /// changed between sizes and removed, values lent mutably, lazy expiry
    /// and sweeping.
    #[test]
    fn shard_matches_a_model() {
        use std::collections::HashMap;
        let mut seed = 0x9E37_79B9_7F4A_7C15u64;
        let mut rng = move |n: u64| {
            seed ^= seed << 13;
            seed ^= seed >> 7;
            seed ^= seed << 17;
            seed % n
        };
        let store = Store::new(1);
        let mut shard = store.lock(b"");
        let mut model: HashMap<Vec<u8>, (Value, Option<u64>)> = HashMap::new();
        let mut now = 1_000u64;
        // Shorter under Miri, where the full run takes hours.
        let steps = if cfg!(miri) { 2_000 } else { 30_000u64 };
        for step in 0..steps {
            let key = format!("key{}", rng(400)).into_bytes();
            // The model forgets a key whose time has come, as the shard does
            // when the key is next touched.
            if model
                .get(&key)
                .is_some_and(|(_, at)| at.is_some_and(|at| at <= now))
            {
                model.remove(&key);
            }
            let expiry = match rng(6) {
                0 => Some(now + 1 + rng(40)),
                // Many keys on one time: its bucket grows and shrinks
                // through every shape.
                1 => Some(u64::MAX - 1),
                2 => Some(now + 50),
                _ => None,
            };
            match rng(12) {
                0..=3 => {
                    let len = [0, 3, 32, 300, INLINE_MAX, INLINE_MAX + 1][rng(6) as usize];
                    let value = Bytes::from(vec![b'a' + (step % 26) as u8; len]);
                    if rng(2) == 0 {
                        shard.set_string(&key, &value, expiry);
                    } else {
                        shard.set(&key, Value::String(value.clone()), expiry);
                    }
                    model.insert(key, (Value::String(value), expiry));
                }
                4 => {
                    let list = Value::List([Bytes::from("x")].into());
                    shard.set(&key, list.clone(), expiry);
                    model.insert(key, (list, expiry));
                }
                5 => {
                    let live = model.contains_key(&key);
                    assert_eq!(shard.set_expiry(&key, expiry, now), live);
                    if let Some((_, at)) = model.get_mut(&key) {
                        *at = expiry;
                    }
                }
                6 => match (shard.get_mut(&key, now), model.get_mut(&key)) {
                    (None, None) => {}
                    (Some(Value::String(text)), Some((Value::String(expected), _))) => {
                        let mut longer = text.to_vec();
                        longer.push(b'!');
                        *text = Bytes::from(longer);
                        *expected = text.clone();
                    }
                    (Some(Value::List(items)), Some((Value::List(expected), _))) => {
                        items.push_back(Bytes::from("y"));
                        expected.push_back(Bytes::from("y"));
                    }
                    (found, expected) => panic!("{found:?} != {expected:?}"),
                },
                7 => {
                    let made =
                        shard.get_or_insert_with(&key, now, || Value::List(Default::default()));
                    let (expected, _) = model
                        .entry(key)
                        .or_insert((Value::List(Default::default()), None));
                    assert_eq!(made, expected);
                }
                8 => {
                    let removed = if rng(2) == 0 {
                        shard.remove(&key, now)
                    } else {
                        shard.delete(&key, now).then(|| model[&key].0.clone())
                    };
                    assert_eq!(removed, model.remove(&key).map(|(value, _)| value));
                }
                9 => {
                    shard.sweep(now, rng(20) as usize);
                }
                _ => {
                    let expected = model.get(&key);
                    assert_eq!(
                        shard.get(&key, now),
                        expected.map(|(value, _)| value.view())
                    );
                    assert_eq!(shard.expiry(&key, now), expected.map(|(_, at)| *at));
                }
            }
            now += rng(3);
            let live: Vec<_> = model
                .iter()
                .filter(|(_, (_, at))| at.is_none_or(|at| at > now))
                .collect();
            assert_eq!(shard.live_len(now), live.len());
            assert_eq!(
                shard.expiring_len(now),
                live.iter().filter(|(_, (_, at))| at.is_some()).count()
            );
            if step % 100 == 0 {
                shard.check_expiries();
                let mut seen: Vec<_> = shard
                    .iter_live(now)
                    .map(|(key, value)| (key.to_vec(), value.to_value()))
                    .collect();
                seen.sort_by(|a, b| a.0.cmp(&b.0));
                let mut expected: Vec<_> = live
                    .iter()
                    .map(|(key, (value, _))| ((*key).clone(), value.clone()))
                    .collect();
                expected.sort_by(|a, b| a.0.cmp(&b.0));
                assert_eq!(seen, expected);
            }
        }
        shard.check_expiries();
        shard.clear();
        shard.check_expiries();
        assert!(shard.is_empty());
    }

    #[test]
    fn a_shared_expiry_time_grows_into_a_bucket_and_back() {
        let store = Store::new(1);
        let mut shard = store.lock(b"");
        // A neighbouring time, which must stay in pairs throughout.
        shard.set(b"other", s("v"), Some(9));
        let shape = |shard: &Shard| {
            let pairs = shard.expiries.pairs_at(10).count();
            match shard.expiries.buckets.get(&10) {
                None if pairs > 0 => "pairs",
                None => "none",
                Some(_) => "bucket",
            }
        };
        // Enough keys for a bucket of several chunks.
        let keys: Vec<Vec<u8>> = (0..8 * PAIRS_PER_TIME.max(packed::CHUNK))
            .map(|i| format!("k{i}").into_bytes())
            .collect();
        let mut shapes = Vec::new();
        for key in &keys {
            shard.set(key, s("v"), Some(10));
            shard.check_expiries();
            shapes.push(shape(&shard));
        }
        assert_eq!(shapes[0], "pairs");
        assert_eq!(shapes[PAIRS_PER_TIME - 1], "pairs");
        assert_eq!(shapes[PAIRS_PER_TIME], "bucket");
        assert_eq!(shard.expiring_len(9), keys.len());
        // Shrinking, in a mixed order: still a bucket just under the cap,
        // pairs again below the lower bound, then nothing.
        let mut left = keys.len();
        let stride = 13; // coprime with the number of keys
        for i in 0..keys.len() {
            let key = &keys[i * stride % keys.len()];
            assert!(shard.delete(key, 0));
            left -= 1;
            shard.check_expiries();
            assert_eq!(shard.expiring_len(9), left);
            let expected = match left {
                0 => "none",
                n if n <= BUCKET_MIN => "pairs",
                _ => "bucket",
            };
            assert_eq!(shape(&shard), expected, "{left} keys left");
        }
        assert_eq!(shard.expiring_len(8), 1);
        // The sweeper empties a bucket too, one key at a time, taking the
        // earlier key first.
        for key in &keys {
            shard.set(key, s("v"), Some(10));
        }
        shard.set(b"later", s("v"), Some(11));
        assert_eq!(shard.sweep(10, 1), 1);
        assert!(!shard.contains(b"other", 0) && shard.contains(b"k0", 0));
        for left in (0..keys.len()).rev() {
            assert_eq!(shard.sweep(10, 1), 1);
            shard.check_expiries();
            assert_eq!(shard.expiring_len(9), left + 1);
        }
        assert_eq!(shard.sweep(10, 1), 0);
        assert_eq!(shard.expiring_len(10), 1);
    }

    #[test]
    fn set_get_remove() {
        let store = Store::new(4);
        let mut shard = store.lock(b"a");
        assert_eq!(shard.get(b"a", 0), None);
        shard.set(b"a", s("1"), None);
        assert_eq!(shard.get(b"a", 0), Some(s("1").view()));
        assert_eq!(shard.expiry(b"a", 0), Some(None));
        assert_eq!(shard.remove(b"a", 0), Some(s("1")));
        assert_eq!(shard.remove(b"a", 0), None);
        assert_eq!(shard.expiry(b"a", 0), None);
    }

    #[test]
    fn keys_expire_lazily_at_their_deadline() {
        let store = Store::new(1);
        let mut shard = store.lock(b"a");
        shard.set(b"a", s("1"), Some(100));
        assert!(shard.contains(b"a", 99));
        assert_eq!(shard.expiry(b"a", 99), Some(Some(100)));
        assert!(!shard.contains(b"a", 100));
        assert_eq!(shard.len(), 0);
        assert!(shard.expiries.is_empty());
        assert_eq!(shard.remove(b"a", 100), None);
    }

    #[test]
    fn overwrite_replaces_expiry() {
        let store = Store::new(1);
        let mut shard = store.lock(b"a");
        shard.set(b"a", s("1"), Some(100));
        shard.set(b"a", s("2"), None);
        assert_eq!(shard.get(b"a", 1_000), Some(s("2").view()));
        assert!(shard.expiries.is_empty());
    }

    #[test]
    fn set_expiry_changes_and_clears() {
        let store = Store::new(1);
        let mut shard = store.lock(b"a");
        assert!(!shard.set_expiry(b"a", Some(50), 0));
        shard.set(b"a", s("1"), None);
        assert!(shard.set_expiry(b"a", Some(50), 0));
        assert!(shard.set_expiry(b"a", Some(80), 0));
        assert_eq!(shard.expiries.len(), 1);
        assert!(shard.contains(b"a", 79));
        assert!(shard.set_expiry(b"a", None, 79));
        assert!(shard.expiries.is_empty());
        assert!(shard.contains(b"a", 10_000));
    }

    #[test]
    fn get_or_insert_and_remove_if_empty() {
        use std::collections::VecDeque;
        let store = Store::new(1);
        let mut shard = store.lock(b"l");
        let list = || Value::List(VecDeque::new());
        if let Value::List(items) = shard.get_or_insert_with(&k("l"), 0, list) {
            items.push_back(k("x"));
        }
        assert!(!shard.remove_if_empty(b"l"));
        shard.set_expiry(b"l", Some(100), 0);
        // An existing value is returned as it is, with its expiry.
        assert!(matches!(
            shard.get_or_insert_with(&k("l"), 50, list),
            Value::List(items) if items.len() == 1
        ));
        assert_eq!(shard.expiry(b"l", 50), Some(Some(100)));
        // Once expired, the key is recreated empty with no expiry.
        assert!(matches!(
            shard.get_or_insert_with(&k("l"), 100, list),
            Value::List(items) if items.is_empty()
        ));
        assert_eq!(shard.expiry(b"l", 100), Some(None));
        assert!(shard.remove_if_empty(b"l"));
        assert!(!shard.remove_if_empty(b"l"));
        assert!(shard.is_empty());
        assert!(shard.expiries.is_empty());

        shard.set(b"s", s("text"), None);
        assert!(!shard.remove_if_empty(b"s"));
    }

    #[test]
    fn sweep_reclaims_only_expired_keys_up_to_limit() {
        let store = Store::new(1);
        {
            let mut shard = store.lock(b"");
            shard.set(b"a", s("1"), Some(10));
            shard.set(b"b", s("1"), Some(20));
            shard.set(b"c", s("1"), Some(30));
            shard.set(b"d", s("1"), None);
        }
        assert_eq!(store.sweep(5, 100), 0);
        // A shard on its own stops at the limit.
        assert_eq!(store.lock(b"").sweep(25, 1), 1);
        assert_eq!(store.lock(b"").sweep(25, 100), 1);
        assert_eq!(store.len(), 2);
        // The store treats the limit as a batch size and keeps going.
        assert_eq!(store.sweep(1_000, 1), 1);
        assert_eq!(store.len(), 1);
        assert!(store.lock(b"d").contains(b"d", 1_000));
        assert_eq!(store.sweep(1_000, 0), 0);
    }

    #[test]
    fn sweep_clears_a_backlog_larger_than_one_batch_on_every_shard() {
        for shards in [1, 3, 8] {
            let store = Store::new(shards);
            for i in 0..20_000u32 {
                let key = Bytes::from(format!("e{i}"));
                store
                    .lock(&key)
                    .set(&key, s("v"), Some(10 + u64::from(i % 7)));
            }
            fill(&store, "keep", 100);
            assert_eq!(store.key_counts(16), (100, 0));
            // One call goes well past one batch per shard (how far depends
            // on the time budget and the machine).
            let mut removed = store.sweep(16, 100);
            assert!(removed > 100 * shards, "{removed} removed");
            loop {
                match store.sweep(16, 100) {
                    0 => break,
                    more => removed += more,
                }
            }
            assert_eq!(removed, 20_000);
            assert_eq!(store.len(), 100);
            assert_eq!(store.sweep(16, 100), 0);
        }
    }

    #[test]
    fn a_shard_finds_keys_whatever_key_was_locked_last() {
        // One shard, so every key shares it and the remembered hash belongs
        // to some other key most of the time. Keys longer than the memo too.
        let store = Store::new(1);
        let long = Bytes::from(vec![b'x'; MEMO_MAX + 1]);
        let longer = Bytes::from(vec![b'x'; MEMO_MAX + 2]);
        let keys = [k("a"), k("b"), k(""), long.clone(), longer.clone()];
        for key in &keys {
            store
                .lock(b"unrelated")
                .set(key, Value::String(key.clone()), None);
        }
        for locked in &keys {
            let mut shard = store.lock(locked);
            for key in &keys {
                assert_eq!(shard.get(key, 0), Some(ValueRef::String(key)));
            }
        }
        let mut locked = store.lock_many(&[k("a"), long.clone()]);
        assert!(locked.shard(&long).contains(&longer, 0));
        assert!(locked.shard(b"a").contains(b"b", 0));
        drop(locked);
        assert_eq!(store.len(), keys.len());
    }

    #[test]
    fn the_latest_expiry_time_still_reads_back_as_an_expiry() {
        let store = Store::new(1);
        let mut shard = store.lock(b"a");
        shard.set(b"a", s("1"), Some(u64::MAX));
        assert_eq!(shard.expiry(b"a", 0), Some(Some(u64::MAX - 1)));
        assert!(shard.set_expiry(b"a", Some(u64::MAX), 0));
        assert_eq!(shard.expiry(b"a", 0), Some(Some(u64::MAX - 1)));
        assert_eq!(shard.expiring_len(0), 1);
        // A key without an expiry never expires, whatever the clock says.
        shard.set(b"p", s("1"), None);
        assert!(shard.contains(b"p", u64::MAX));
        assert_eq!(shard.expiry(b"p", u64::MAX), Some(None));
    }

    #[test]
    fn expired_counts_follow_every_change_to_expiries() {
        let store = Store::new(1);
        let mut shard = store.lock(b"");
        for (i, at) in [10, 10, 20, 30, 30, 30].into_iter().enumerate() {
            shard.set(format!("k{i}").as_bytes(), s("v"), Some(at));
        }
        shard.set(b"p", s("v"), None);
        assert_eq!((shard.live_len(9), shard.expiring_len(9)), (7, 6));
        assert_eq!((shard.live_len(10), shard.expiring_len(10)), (5, 4));
        assert_eq!((shard.live_len(30), shard.expiring_len(30)), (1, 0));
        // Moving, clearing and overwriting expiries.
        assert!(shard.set_expiry(b"k0", Some(40), 0));
        assert!(shard.set_expiry(b"k3", None, 0));
        shard.set(b"k4", s("w"), Some(5));
        assert_eq!((shard.live_len(9), shard.expiring_len(9)), (6, 4));
        assert_eq!((shard.live_len(30), shard.expiring_len(30)), (3, 1));
        // Sweeping and lazy expiry both uncount.
        assert_eq!(shard.sweep(10, 2), 2);
        assert!(!shard.contains(b"k2", 25));
        assert_eq!((shard.live_len(30), shard.expiring_len(30)), (3, 1));
        shard.check_expiries();
        shard.clear();
        assert!(shard.expiries.is_empty());
        assert!(shard.expiries.pairs.len() == 0 && shard.expiries.buckets.is_empty());
    }

    #[test]
    fn lock_many_covers_every_key_and_clear_empties() {
        let store = Store::new(8);
        let keys: Vec<Bytes> = (0..50).map(|i| Bytes::from(format!("key{i}"))).collect();
        {
            let mut locked = store.lock_many(&keys);
            for key in &keys {
                locked.shard(key).set(key, s("v"), None);
            }
        }
        assert_eq!(store.len(), 50);
        store.clear();
        assert!(store.is_empty());
    }

    #[test]
    fn overlapping_multi_key_locks_do_not_deadlock() {
        let store = Arc::new(Store::new(4));
        let keys: Vec<Bytes> = (0..16).map(|i| Bytes::from(format!("k{i}"))).collect();
        let threads: Vec<_> = (0..8)
            .map(|t| {
                let store = Arc::clone(&store);
                let mut keys = keys.clone();
                // Each thread asks for the keys in a different order.
                keys.rotate_left(t * 2);
                if t % 2 == 1 {
                    keys.reverse();
                }
                std::thread::spawn(move || {
                    for _ in 0..2_000 {
                        let mut locked = store.lock_many(&keys);
                        for key in &keys {
                            locked.shard(key).set(key, s("v"), None);
                        }
                    }
                })
            })
            .collect();
        for thread in threads {
            thread.join().unwrap();
        }
        assert_eq!(store.len(), 16);
    }

    fn fill(store: &Store, prefix: &str, count: usize) -> Vec<Bytes> {
        (0..count)
            .map(|i| {
                let key = Bytes::from(format!("{prefix}{i}"));
                store.lock(&key).set(&key, s("v"), None);
                key
            })
            .collect()
    }

    /// Walk the whole key space and return every key seen, duplicates
    /// included.
    fn scan_all(store: &Store, budget: usize, now: u64) -> Vec<Bytes> {
        let mut seen = Vec::new();
        let mut cursor = 0;
        loop {
            let (next, keys) = store.scan(cursor, budget, now, |_, _| true);
            seen.extend(keys);
            if next == 0 {
                return seen;
            }
            cursor = next;
        }
    }

    #[test]
    fn live_iteration_and_counts_skip_expired_keys() {
        let store = Store::new(4);
        fill(&store, "plain", 5);
        store.lock(b"soon").set(b"soon", s("v"), Some(100));
        store.lock(b"later").set(b"later", s("v"), Some(200));

        assert_eq!(store.key_counts(99), (7, 2));
        assert_eq!(store.key_counts(100), (6, 1));
        assert_eq!(store.key_counts(200), (5, 0));
        // Nothing was reclaimed by counting.
        assert_eq!(store.len(), 7);

        let mut keys = store.keys(100, |_, _| true);
        keys.sort();
        assert_eq!(keys.len(), 6);
        assert!(keys.contains(&k("later")) && !keys.contains(&k("soon")));
        assert_eq!(
            store.keys(100, |key, _| key.starts_with(b"la")),
            vec![k("later")]
        );
        assert_eq!(
            store.keys(100, |_, value| value != s("v").view()),
            Vec::<Bytes>::new()
        );

        let shard = store.lock(b"soon");
        assert!(shard.iter_live(99).any(|(key, _)| key == b"soon"));
        assert!(!shard.iter_live(100).any(|(key, _)| key == b"soon"));
    }

    #[test]
    fn scan_returns_every_key_exactly_once_for_any_budget_and_shard_count() {
        for shards in [1, 2, 3, 4, 7, 16] {
            let store = Store::new(shards);
            let mut expected = fill(&store, "key", 300);
            expected.sort();
            for budget in [0, 1, 2, 7, 10, 299, 300, 301, 10_000] {
                let mut seen = scan_all(&store, budget, 0);
                seen.sort();
                assert_eq!(seen, expected, "shards={shards} budget={budget}");
            }
        }
    }

    #[test]
    fn scan_of_an_empty_store_ends_at_once() {
        for shards in [1, 4] {
            let store = Store::new(shards);
            assert_eq!(store.scan(0, 10, 0, |_, _| true), (0, Vec::new()));
        }
    }

    #[test]
    fn scan_respects_the_budget_and_never_hands_out_cursor_zero_early() {
        let store = Store::new(4);
        fill(&store, "key", 100);
        let mut cursor = 0;
        let mut calls = 0;
        loop {
            let (next, keys) = store.scan(cursor, 10, 0, |_, _| true);
            // Only a collision in the position bits could exceed the budget.
            assert!(keys.len() <= 10);
            calls += 1;
            if next == 0 {
                break;
            }
            assert_ne!(next, cursor);
            cursor = next;
        }
        assert!((10..=14).contains(&calls), "{calls} calls");
    }

    #[test]
    fn scan_skips_expired_keys_and_applies_the_filter() {
        let store = Store::new(4);
        fill(&store, "key", 20);
        store.lock(b"gone").set(b"gone", s("v"), Some(50));
        store
            .lock(b"list")
            .set(b"list", Value::List(Default::default()), None);
        assert_eq!(scan_all(&store, 3, 50).len(), 21);
        assert!(!scan_all(&store, 3, 50).contains(&k("gone")));
        assert!(scan_all(&store, 3, 49).contains(&k("gone")));

        let mut seen = Vec::new();
        let mut cursor = 0;
        loop {
            let (next, keys) =
                store.scan(cursor, 3, 50, |_, value| matches!(value, ValueRef::List(_)));
            seen.extend(keys);
            if next == 0 {
                break;
            }
            cursor = next;
        }
        assert_eq!(seen, vec![k("list")]);
    }

    #[test]
    fn scan_accepts_any_cursor() {
        let store = Store::new(3);
        fill(&store, "key", 50);
        // Shard index 3 does not exist in a three-shard store.
        assert_eq!(store.scan(u64::MAX, 10, 0, |_, _| true), (0, Vec::new()));
        for cursor in [1, 12345, u64::MAX / 2, u64::MAX - 1] {
            let (next, keys) = store.scan(cursor, 1000, 0, |_, _| true);
            assert_eq!(next, 0);
            assert!(keys.len() <= 50);
        }
    }

    #[test]
    fn scan_sees_stable_keys_exactly_once_while_other_keys_come_and_go() {
        for shards in [1, 4] {
            let store = Store::new(shards);
            let mut stable = fill(&store, "stable", 200);
            stable.sort();
            let mut seen = Vec::new();
            let mut cursor = 0;
            let mut round = 0;
            loop {
                let (next, keys) = store.scan(cursor, 1, 0, |_, _| true);
                seen.extend(keys.into_iter().filter(|key| key.starts_with(b"stable")));
                if next == 0 {
                    break;
                }
                cursor = next;
                // Between calls: add a batch of keys (enough in total to make
                // the maps resize several times) and delete an older batch.
                fill(&store, &format!("churn{round}-"), 25);
                if round >= 2 {
                    for i in 0..25 {
                        let key = format!("churn{}-{i}", round - 2);
                        store.lock(key.as_bytes()).remove(key.as_bytes(), 0);
                    }
                }
                round += 1;
            }
            assert!(round >= 200);
            seen.sort();
            assert_eq!(seen, stable, "shards={shards}");
        }
    }

    #[test]
    fn scan_under_concurrent_writers_still_returns_stable_keys_once() {
        let store = Arc::new(Store::new(4));
        let mut stable = fill(&store, "stable", 500);
        stable.sort();
        let stop = Arc::new(std::sync::atomic::AtomicBool::new(false));
        let writers: Vec<_> = (0..4)
            .map(|t| {
                let store = Arc::clone(&store);
                let stop = Arc::clone(&stop);
                std::thread::spawn(move || {
                    let mut i = 0u64;
                    while !stop.load(std::sync::atomic::Ordering::Relaxed) {
                        let key = Bytes::from(format!("w{t}-{}", i % 2_000));
                        let mut shard = store.lock(&key);
                        if i.is_multiple_of(3) {
                            shard.remove(&key, 0);
                        } else {
                            shard.set(&key, s("v"), None);
                        }
                        i += 1;
                    }
                })
            })
            .collect();
        for _ in 0..20 {
            let mut seen: Vec<Bytes> = scan_all(&store, 16, 0)
                .into_iter()
                .filter(|key| key.starts_with(b"stable"))
                .collect();
            seen.sort();
            assert_eq!(seen, stable);
        }
        stop.store(true, std::sync::atomic::Ordering::Relaxed);
        for writer in writers {
            writer.join().unwrap();
        }
    }
}
