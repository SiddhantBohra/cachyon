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

use crate::value::Value;
use bytes::Bytes;
use parking_lot::{Mutex, MutexGuard};
use std::borrow::Borrow;
use std::collections::hash_map::{Entry as MapEntry, RandomState};
use std::collections::{BTreeMap, BTreeSet, HashMap, VecDeque};
use std::hash::{BuildHasher, Hash, Hasher};
use std::ops::Deref;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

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

struct Entry {
    value: Value,
    /// The expiry time, or [`NEVER`]. Not an `Option<u64>`, which would take
    /// 16 bytes: at 8 bytes, a key, its hash and its entry fill exactly one
    /// 128-byte map bucket, so a lookup touches one cache line fewer.
    expiry: u64,
}

/// [`Entry::expiry`] of a key that never expires.
const NEVER: u64 = u64::MAX;

/// An expiry time as the store keeps it: `Some(u64::MAX)` would read back
/// as `None`, so it becomes `Some(u64::MAX - 1)`. (Commands never come near:
/// they keep expiry times within `i64`.)
fn representable(expires_at: Option<u64>) -> Option<u64> {
    expires_at.map(|at| at.min(NEVER - 1))
}

impl Entry {
    /// `expires_at` must be [`representable`].
    fn new(value: Value, expires_at: Option<u64>) -> Entry {
        Entry {
            value,
            expiry: expires_at.unwrap_or(NEVER),
        }
    }

    fn expires_at(&self) -> Option<u64> {
        (self.expiry != NEVER).then_some(self.expiry)
    }

    fn expired(&self, now: u64) -> bool {
        self.expiry != NEVER && self.expiry <= now
    }
}

/// A key as stored in a shard's map, with its hash under the store's hasher.
/// The hash is computed once per operation and reused for every lookup in
/// the shard (the map's own hasher just passes it through), for the sweeper,
/// and for `SCAN` positions.
struct Key {
    hash: u64,
    bytes: Bytes,
}

/// What a map lookup needs: a hash and the key's bytes. Implemented by
/// [`Key`] and by [`Probe`], a borrowed key with its hash, so a `&[u8]` key
/// can be looked up without building a `Bytes`.
trait Lookup {
    fn hash(&self) -> u64;
    fn bytes(&self) -> &[u8];
}

struct Probe<'a> {
    hash: u64,
    bytes: &'a [u8],
}

impl Lookup for Key {
    fn hash(&self) -> u64 {
        self.hash
    }
    fn bytes(&self) -> &[u8] {
        &self.bytes
    }
}

impl Lookup for Probe<'_> {
    fn hash(&self) -> u64 {
        self.hash
    }
    fn bytes(&self) -> &[u8] {
        self.bytes
    }
}

impl<'a> Probe<'a> {
    fn as_lookup(&self) -> &(dyn Lookup + 'a) {
        self
    }
}

// `Key` and `dyn Lookup` hash and compare identically, as `Borrow` requires.
impl Hash for Key {
    fn hash<H: Hasher>(&self, state: &mut H) {
        state.write_u64(self.hash);
    }
}

impl PartialEq for Key {
    fn eq(&self, other: &Key) -> bool {
        self.hash == other.hash && self.bytes == other.bytes
    }
}

impl Eq for Key {}

impl Hash for dyn Lookup + '_ {
    fn hash<H: Hasher>(&self, state: &mut H) {
        state.write_u64(Lookup::hash(self));
    }
}

impl PartialEq for dyn Lookup + '_ {
    fn eq(&self, other: &Self) -> bool {
        Lookup::hash(self) == Lookup::hash(other) && self.bytes() == other.bytes()
    }
}

impl Eq for dyn Lookup + '_ {}

impl<'a> Borrow<dyn Lookup + 'a> for Key {
    fn borrow(&self) -> &(dyn Lookup + 'a) {
        self
    }
}

/// The map's hasher: passes through the hash already held by the key.
///
/// The shard index is the hash modulo the shard count, so within one shard
/// the low bits can be all alike (with a power-of-two shard count they are
/// identical). The map picks buckets with the low bits, so the halves are
/// swapped to hand it bits the shard index does not depend on.
#[derive(Clone, Copy, Default)]
struct PassThrough;

struct PassThroughHasher(u64);

impl BuildHasher for PassThrough {
    type Hasher = PassThroughHasher;
    fn build_hasher(&self) -> PassThroughHasher {
        PassThroughHasher(0)
    }
}

impl Hasher for PassThroughHasher {
    fn finish(&self) -> u64 {
        self.0
    }
    fn write_u64(&mut self, hash: u64) {
        self.0 = hash.rotate_left(32);
    }
    fn write(&mut self, bytes: &[u8]) {
        // Not reached: keys only ever write their hash. Kept correct anyway.
        for &byte in bytes {
            self.0 = self.0.rotate_left(8) ^ u64::from(byte);
        }
    }
}

/// Every key of a shard that has an expiry, ordered soonest first, with the
/// number of keys per expiry time so that "how many have expired by `now`"
/// costs one step per distinct expiry time rather than one per key.
#[derive(Default)]
struct Expiries {
    /// (expiry time, key hash, key).
    order: BTreeSet<(u64, u64, Bytes)>,
    /// expiry time -> number of entries of `order` with that time.
    counts: BTreeMap<u64, usize>,
}

impl Expiries {
    fn insert(&mut self, at: u64, hash: u64, key: Bytes) {
        if self.order.insert((at, hash, key)) {
            *self.counts.entry(at).or_insert(0) += 1;
        }
    }

    fn remove(&mut self, at: u64, hash: u64, key: Bytes) {
        if self.order.remove(&(at, hash, key)) {
            self.uncount(at);
        }
    }

    fn uncount(&mut self, at: u64) {
        if let Some(count) = self.counts.get_mut(&at) {
            *count -= 1;
            if *count == 0 {
                self.counts.remove(&at);
            }
        }
    }

    /// Remove and return (hash, key) of the soonest entry if it has expired
    /// by `now`.
    fn pop_expired(&mut self, now: u64) -> Option<(u64, Bytes)> {
        match self.order.first() {
            Some((at, _, _)) if *at <= now => {}
            _ => return None,
        }
        let (at, hash, key) = self.order.pop_first()?;
        self.uncount(at);
        Some((hash, key))
    }

    /// Number of entries whose expiry time has been reached by `now`.
    fn expired_len(&self, now: u64) -> usize {
        self.counts.range(..=now).map(|(_, count)| count).sum()
    }

    fn len(&self) -> usize {
        self.order.len()
    }

    #[cfg(test)]
    fn is_empty(&self) -> bool {
        self.order.is_empty()
    }

    fn clear(&mut self) {
        self.order.clear();
        self.counts.clear();
    }
}

/// One slice of the key space. Reached only through a lock on [`Store`].
#[derive(Default)]
pub struct Shard {
    map: HashMap<Key, Entry, PassThrough>,
    /// Every key that has an expiry. Kept in step with `map` by the methods
    /// below.
    expiries: Expiries,
    /// The store's hasher (a copy: same keys, same hashes).
    hasher: RandomState,
    /// The key [`Store::lock`] last hashed to pick this shard, and its hash.
    memo: Memo,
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
            map: HashMap::default(),
            expiries: Expiries::default(),
            hasher,
            memo: Memo::default(),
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

    fn hash_of(&self, key: &[u8]) -> u64 {
        if key.len() == self.memo.len && key == &self.memo.bytes[..key.len()] {
            self.memo.hash
        } else {
            self.hasher.hash_one(key)
        }
    }

    fn probe<'k>(&self, key: &'k [u8]) -> Probe<'k> {
        Probe {
            hash: self.hash_of(key),
            bytes: key,
        }
    }

    /// Remove the key `probe` names whatever its state, keeping `expiries`
    /// in step.
    fn take(&mut self, probe: &Probe) -> Option<Entry> {
        let (key, entry) = self.map.remove_entry(probe.as_lookup())?;
        if let Some(at) = entry.expires_at() {
            self.expiries.remove(at, key.hash, key.bytes);
        }
        Some(entry)
    }

    /// Whether the key `probe` names is live. An expired key is removed.
    fn is_live(&mut self, probe: &Probe, now: u64) -> bool {
        match self.map.get(probe.as_lookup()) {
            None => false,
            Some(entry) if entry.expired(now) => {
                self.take(probe);
                false
            }
            Some(_) => true,
        }
    }

    pub fn get(&mut self, key: &[u8], now: u64) -> Option<&Value> {
        self.get_mut(key, now).map(|value| &*value)
    }

    pub fn get_mut(&mut self, key: &[u8], now: u64) -> Option<&mut Value> {
        let probe = self.probe(key);
        let entry: *mut Entry = self.map.get_mut(probe.as_lookup())?;
        // SAFETY: `entry` points into `self.map`, which nothing has touched
        // since the lookup. On the expired path the pointer is not used
        // after `take` changes the map. On the live path the returned
        // reference borrows `self` mutably, as the lookup's did; this is the
        // single-lookup form of "return the entry if live, else remove it",
        // which the borrow checker cannot yet express safely.
        if unsafe { (*entry).expired(now) } {
            self.take(&probe);
            return None;
        }
        Some(unsafe { &mut (*entry).value })
    }

    pub fn contains(&mut self, key: &[u8], now: u64) -> bool {
        let probe = self.probe(key);
        self.is_live(&probe, now)
    }

    /// Store `value` under `key`, replacing any old value and expiry.
    pub fn set(&mut self, key: Bytes, value: Value, expires_at: Option<u64>) {
        let expires_at = representable(expires_at);
        let hash = self.hash_of(&key[..]);
        match self.map.entry(Key { hash, bytes: key }) {
            MapEntry::Occupied(mut slot) => {
                let old = slot.get().expires_at();
                if old != expires_at {
                    let stored = &slot.key().bytes;
                    if let Some(at) = old {
                        self.expiries.remove(at, hash, stored.clone());
                    }
                    if let Some(at) = expires_at {
                        self.expiries.insert(at, hash, stored.clone());
                    }
                }
                *slot.get_mut() = Entry::new(value, expires_at);
            }
            MapEntry::Vacant(slot) => {
                if let Some(at) = expires_at {
                    self.expiries.insert(at, hash, slot.key().bytes.clone());
                }
                slot.insert(Entry::new(value, expires_at));
            }
        }
    }

    /// The value under `key`, created with `make` if the key is missing. An
    /// existing value keeps its expiry; a new one has none.
    pub fn get_or_insert_with(
        &mut self,
        key: &Bytes,
        now: u64,
        make: impl FnOnce() -> Value,
    ) -> &mut Value {
        let hash = self.hash_of(&key[..]);
        match self.map.entry(Key {
            hash,
            bytes: key.clone(),
        }) {
            MapEntry::Occupied(slot) => {
                if let Some(at) = slot.get().expires_at().filter(|&at| at <= now) {
                    // Expired: replace it as if it had been deleted.
                    self.expiries.remove(at, hash, slot.key().bytes.clone());
                    let entry = slot.into_mut();
                    *entry = Entry::new(make(), None);
                    &mut entry.value
                } else {
                    &mut slot.into_mut().value
                }
            }
            MapEntry::Vacant(slot) => {
                &mut slot.insert(Entry::new(make(), None)).value
            }
        }
    }

    /// Delete `key` if it holds a collection with no elements left. Call this
    /// after removing elements, because an empty collection must not exist.
    /// Returns true if the key was deleted.
    pub fn remove_if_empty(&mut self, key: &[u8]) -> bool {
        let probe = self.probe(key);
        let empty = self
            .map
            .get(probe.as_lookup())
            .is_some_and(|entry| entry.value.is_empty_collection());
        if empty {
            self.take(&probe);
        }
        empty
    }

    /// Remove a live key and return its value.
    pub fn remove(&mut self, key: &[u8], now: u64) -> Option<Value> {
        let probe = self.probe(key);
        self.take(&probe)
            .filter(|entry| !entry.expired(now))
            .map(|entry| entry.value)
    }

    /// The expiry of a live key: `None` if the key is missing, `Some(None)`
    /// if it never expires, `Some(Some(t))` if it expires at `t`.
    pub fn expiry(&mut self, key: &[u8], now: u64) -> Option<Option<u64>> {
        let probe = self.probe(key);
        let entry = self.map.get(probe.as_lookup())?;
        if entry.expired(now) {
            self.take(&probe);
            return None;
        }
        Some(entry.expires_at())
    }

    /// Change the expiry of a live key. Returns false if the key is missing.
    /// The caller must not pass a time that has already been reached; delete
    /// the key instead.
    pub fn set_expiry(&mut self, key: &[u8], expires_at: Option<u64>, now: u64) -> bool {
        let expires_at = representable(expires_at);
        let probe = self.probe(key);
        let Some(entry) = self.map.get_mut(probe.as_lookup()) else {
            return false;
        };
        if entry.expired(now) {
            self.take(&probe);
            return false;
        }
        let old = entry.expires_at();
        entry.expiry = expires_at.unwrap_or(NEVER);
        if old != expires_at {
            // The index needs the stored key (a `Bytes`), which a second
            // lookup provides; changing an expiry is rarer than reading.
            if let Some((stored, _)) = self.map.get_key_value(probe.as_lookup()) {
                if let Some(at) = old {
                    self.expiries.remove(at, probe.hash, stored.bytes.clone());
                }
                if let Some(at) = expires_at {
                    self.expiries.insert(at, probe.hash, stored.bytes.clone());
                }
            }
        }
        true
    }

    /// Number of keys held, including expired keys not yet reclaimed.
    pub fn len(&self) -> usize {
        self.map.len()
    }

    pub fn is_empty(&self) -> bool {
        self.map.is_empty()
    }

    pub fn clear(&mut self) {
        self.map.clear();
        self.expiries.clear();
    }

    /// Reclaim up to `limit` expired keys. Returns how many were removed.
    pub fn sweep(&mut self, now: u64, limit: usize) -> usize {
        let mut garbage = Vec::new();
        self.sweep_into(now, limit, &mut garbage)
    }

    /// Like [`Shard::sweep`], but moves the removed keys and entries into
    /// `garbage` so the caller can free them after releasing the lock.
    fn sweep_into(&mut self, now: u64, limit: usize, garbage: &mut Vec<(Key, Entry)>) -> usize {
        let mut removed = 0;
        while removed < limit {
            let Some((hash, key)) = self.expiries.pop_expired(now) else {
                break;
            };
            let probe = Probe { hash, bytes: &key };
            if let Some(removed_entry) = self.map.remove_entry(probe.as_lookup()) {
                garbage.push(removed_entry);
            }
            removed += 1;
        }
        removed
    }

    /// Every live key with its value, in no particular order. Expired keys
    /// are skipped but not reclaimed.
    pub fn iter_live(&self, now: u64) -> impl Iterator<Item = (&Bytes, &Value)> {
        self.iter_live_hashed(now).map(|(_, key, value)| (key, value))
    }

    /// Like [`Shard::iter_live`], with each key's hash.
    fn iter_live_hashed(&self, now: u64) -> impl Iterator<Item = (u64, &Bytes, &Value)> {
        self.map
            .iter()
            .filter(move |(_, entry)| !entry.expired(now))
            .map(|(key, entry)| (key.hash, &key.bytes, &entry.value))
    }

    /// Number of keys whose expiry time has been reached but which have not
    /// been reclaimed yet.
    fn expired_len(&self, now: u64) -> usize {
        self.expiries.expired_len(now)
    }

    /// Number of live keys (unlike [`Shard::len`], expired keys do not count).
    pub fn live_len(&self, now: u64) -> usize {
        self.map.len() - self.expired_len(now)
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

/// The whole key space.
pub struct Store {
    shards: Box<[PaddedShard]>,
    hasher: RandomState,
    /// The shard the next [`Store::sweep`] starts from: where the last one
    /// ran out of time, so every shard gets its turn.
    sweep_start: AtomicUsize,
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
        }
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
    pub fn lock(&self, key: &[u8]) -> MutexGuard<'_, Shard> {
        let hash = self.hasher.hash_one(key);
        let mut shard = self.shards[self.index_of(hash)].lock();
        shard.remember(key, hash);
        shard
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

    /// `indexes` must be ascending and free of duplicates.
    fn lock_indexes(&self, indexes: Vec<usize>) -> Locked<'_> {
        let guards = indexes
            .into_iter()
            .map(|i| (i, self.shards[i].lock()))
            .collect();
        Locked { store: self, guards }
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
            let swept = shard.sweep_into(now, batch, &mut garbage);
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
        self.sweep_start.store((start + 1) % count, Ordering::Relaxed);
        removed
    }

    /// Every live key for which `keep` returns true, as one point-in-time
    /// snapshot (all shards are locked for the duration). The order is
    /// unspecified. `keep` must not touch the store.
    pub fn keys(&self, now: u64, mut keep: impl FnMut(&Bytes, &Value) -> bool) -> Vec<Bytes> {
        let mut all = self.lock_all();
        let mut keys = Vec::new();
        for shard in all.shards_mut() {
            for (key, value) in shard.iter_live(now) {
                if keep(key, value) {
                    keys.push(key.clone());
                }
            }
        }
        keys
    }

    /// `(live keys, live keys with an expiry)` as one point-in-time snapshot.
    /// Unlike [`Store::len`], expired keys awaiting reclamation do not count.
    pub fn key_counts(&self, now: u64) -> (usize, usize) {
        let mut all = self.lock_all();
        all.shards_mut().fold((0, 0), |(keys, expiring), shard| {
            (keys + shard.live_len(now), expiring + shard.expiring_len(now))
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
    /// then its *position*, which is the high bits of the same hash that
    /// picks its shard. The hasher never changes during the store's lifetime
    /// and no map layout is involved, so a key's place does not move when
    /// other keys are added or removed or when a map resizes. A cursor is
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
    ///   shard it resumes in: a call costs O(keys in that shard) while
    ///   holding that shard's lock, and a complete walk costs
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
        mut keep: impl FnMut(&Bytes, &Value) -> bool,
    ) -> (u64, Vec<Bytes>) {
        let position_bits = self.scan_position_bits();
        // With a single shard the position is the whole hash, and shifting a
        // u64 by 64 is not allowed, hence the checked shifts.
        let max_position = u64::MAX.checked_shr(u64::BITS - position_bits).unwrap_or(0);
        // A key's stored hash is `self.hasher.hash_one(key)`.
        let position_of = |hash: u64| hash >> (u64::BITS - position_bits);
        let encode = |shard: usize, position: u64| {
            (shard as u64).checked_shl(position_bits).unwrap_or(0) | position
        };

        let mut index = cursor.checked_shr(position_bits).unwrap_or(0);
        let mut from = cursor & max_position;
        let mut budget = budget.max(1);
        let mut found = Vec::new();
        while index < self.shards.len() as u64 {
            let shard = self.shards[index as usize].lock();
            let mut candidates: Vec<(u64, &Bytes, &Value)> = shard
                .iter_live_hashed(now)
                .map(|(hash, key, value)| (position_of(hash), key, value))
                .filter(|(position, _, _)| *position >= from)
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
            for (position, key, value) in candidates {
                if stop_after.is_none_or(|last| position <= last) && keep(key, value) {
                    found.push(key.clone());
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

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::Arc;

    fn s(text: &'static str) -> Value {
        Value::String(Bytes::from_static(text.as_bytes()))
    }

    fn k(text: &'static str) -> Bytes {
        Bytes::from_static(text.as_bytes())
    }

    #[test]
    fn set_get_remove() {
        let store = Store::new(4);
        let mut shard = store.lock(b"a");
        assert_eq!(shard.get(b"a", 0), None);
        shard.set(k("a"), s("1"), None);
        assert_eq!(shard.get(b"a", 0), Some(&s("1")));
        assert_eq!(shard.expiry(b"a", 0), Some(None));
        assert_eq!(shard.remove(b"a", 0), Some(s("1")));
        assert_eq!(shard.remove(b"a", 0), None);
        assert_eq!(shard.expiry(b"a", 0), None);
    }

    #[test]
    fn keys_expire_lazily_at_their_deadline() {
        let store = Store::new(1);
        let mut shard = store.lock(b"a");
        shard.set(k("a"), s("1"), Some(100));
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
        shard.set(k("a"), s("1"), Some(100));
        shard.set(k("a"), s("2"), None);
        assert_eq!(shard.get(b"a", 1_000), Some(&s("2")));
        assert!(shard.expiries.is_empty());
    }

    #[test]
    fn set_expiry_changes_and_clears() {
        let store = Store::new(1);
        let mut shard = store.lock(b"a");
        assert!(!shard.set_expiry(b"a", Some(50), 0));
        shard.set(k("a"), s("1"), None);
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

        shard.set(k("s"), s("text"), None);
        assert!(!shard.remove_if_empty(b"s"));
    }

    #[test]
    fn sweep_reclaims_only_expired_keys_up_to_limit() {
        let store = Store::new(1);
        {
            let mut shard = store.lock(b"");
            shard.set(k("a"), s("1"), Some(10));
            shard.set(k("b"), s("1"), Some(20));
            shard.set(k("c"), s("1"), Some(30));
            shard.set(k("d"), s("1"), None);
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
                store.lock(&key).set(key.clone(), s("v"), Some(10 + u64::from(i % 7)));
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
            store.lock(b"unrelated").set(key.clone(), Value::String(key.clone()), None);
        }
        for locked in &keys {
            let mut shard = store.lock(locked);
            for key in &keys {
                assert_eq!(shard.get(key, 0), Some(&Value::String(key.clone())));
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
        shard.set(k("a"), s("1"), Some(u64::MAX));
        assert_eq!(shard.expiry(b"a", 0), Some(Some(u64::MAX - 1)));
        assert!(shard.set_expiry(b"a", Some(u64::MAX), 0));
        assert_eq!(shard.expiry(b"a", 0), Some(Some(u64::MAX - 1)));
        assert_eq!(shard.expiring_len(0), 1);
        // A key without an expiry never expires, whatever the clock says.
        shard.set(k("p"), s("1"), None);
        assert!(shard.contains(b"p", u64::MAX));
        assert_eq!(shard.expiry(b"p", u64::MAX), Some(None));
    }

    #[test]
    fn expired_counts_follow_every_change_to_expiries() {
        let store = Store::new(1);
        let mut shard = store.lock(b"");
        for (i, at) in [10, 10, 20, 30, 30, 30].into_iter().enumerate() {
            shard.set(Bytes::from(format!("k{i}")), s("v"), Some(at));
        }
        shard.set(k("p"), s("v"), None);
        assert_eq!((shard.live_len(9), shard.expiring_len(9)), (7, 6));
        assert_eq!((shard.live_len(10), shard.expiring_len(10)), (5, 4));
        assert_eq!((shard.live_len(30), shard.expiring_len(30)), (1, 0));
        // Moving, clearing and overwriting expiries.
        assert!(shard.set_expiry(b"k0", Some(40), 0));
        assert!(shard.set_expiry(b"k3", None, 0));
        shard.set(k("k4"), s("w"), Some(5));
        assert_eq!((shard.live_len(9), shard.expiring_len(9)), (6, 4));
        assert_eq!((shard.live_len(30), shard.expiring_len(30)), (3, 1));
        // Sweeping and lazy expiry both uncount.
        assert_eq!(shard.sweep(10, 2), 2);
        assert!(!shard.contains(b"k2", 25));
        assert_eq!((shard.live_len(30), shard.expiring_len(30)), (3, 1));
        assert_eq!(shard.expiries.counts.values().sum::<usize>(), shard.expiries.len());
        shard.clear();
        assert!(shard.expiries.counts.is_empty());
    }

    #[test]
    fn lock_many_covers_every_key_and_clear_empties() {
        let store = Store::new(8);
        let keys: Vec<Bytes> = (0..50).map(|i| Bytes::from(format!("key{i}"))).collect();
        {
            let mut locked = store.lock_many(&keys);
            for key in &keys {
                locked.shard(key).set(key.clone(), s("v"), None);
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
                            locked.shard(key).set(key.clone(), s("v"), None);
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
                store.lock(&key).set(key.clone(), s("v"), None);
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
        store.lock(b"soon").set(k("soon"), s("v"), Some(100));
        store.lock(b"later").set(k("later"), s("v"), Some(200));

        assert_eq!(store.key_counts(99), (7, 2));
        assert_eq!(store.key_counts(100), (6, 1));
        assert_eq!(store.key_counts(200), (5, 0));
        // Nothing was reclaimed by counting.
        assert_eq!(store.len(), 7);

        let mut keys = store.keys(100, |_, _| true);
        keys.sort();
        assert_eq!(keys.len(), 6);
        assert!(keys.contains(&k("later")) && !keys.contains(&k("soon")));
        assert_eq!(store.keys(100, |key, _| key.starts_with(b"la")), vec![k("later")]);
        assert_eq!(store.keys(100, |_, value| *value != s("v")), Vec::<Bytes>::new());

        let shard = store.lock(b"soon");
        assert!(shard.iter_live(99).any(|(key, _)| key == &k("soon")));
        assert!(!shard.iter_live(100).any(|(key, _)| key == &k("soon")));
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
        store.lock(b"gone").set(k("gone"), s("v"), Some(50));
        store.lock(b"list").set(k("list"), Value::List(Default::default()), None);
        assert_eq!(scan_all(&store, 3, 50).len(), 21);
        assert!(!scan_all(&store, 3, 50).contains(&k("gone")));
        assert!(scan_all(&store, 3, 49).contains(&k("gone")));

        let mut seen = Vec::new();
        let mut cursor = 0;
        loop {
            let (next, keys) =
                store.scan(cursor, 3, 50, |_, value| matches!(value, Value::List(_)));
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
                            shard.set(key.clone(), s("v"), None);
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
