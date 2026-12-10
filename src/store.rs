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
use std::collections::hash_map::RandomState;
use std::collections::{BTreeMap, BTreeSet, HashMap};
use std::hash::BuildHasher;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

/// The longest one call of [`Store::sweep`] keeps reclaiming expired keys.
/// As in Redis's active expire cycle (at most 25% of each 100 ms tick), this
/// bounds the work done per call while letting a large backlog clear in a
/// few ticks. Unlike Redis, the sweep blocks only the thread it runs on and
/// one shard at a time, for one batch.
pub const SWEEP_TIME_BUDGET: Duration = Duration::from_millis(25);

/// Wall-clock milliseconds since the Unix epoch.
pub fn now_ms() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| d.as_millis() as u64)
        .unwrap_or(0)
}

struct Entry {
    value: Value,
    expires_at: Option<u64>,
}

/// Every key of a shard that has an expiry, ordered soonest first, with the
/// number of keys per expiry time so that "how many have expired by `now`"
/// costs one step per distinct expiry time rather than one per key.
#[derive(Default)]
struct Expiries {
    /// (expiry time, key).
    order: BTreeSet<(u64, Bytes)>,
    /// expiry time -> number of entries of `order` with that time.
    counts: BTreeMap<u64, usize>,
}

impl Expiries {
    fn insert(&mut self, at: u64, key: Bytes) {
        if self.order.insert((at, key)) {
            *self.counts.entry(at).or_insert(0) += 1;
        }
    }

    fn remove(&mut self, at: u64, key: Bytes) {
        if self.order.remove(&(at, key)) {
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

    /// Remove and return the soonest entry if it has expired by `now`.
    fn pop_expired(&mut self, now: u64) -> Option<Bytes> {
        match self.order.first() {
            Some((at, _)) if *at <= now => {}
            _ => return None,
        }
        let (at, key) = self.order.pop_first()?;
        self.uncount(at);
        Some(key)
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
    map: HashMap<Bytes, Entry>,
    /// Every key that has an expiry. Kept in step with `map` by the methods
    /// below.
    expiries: Expiries,
}

impl Shard {
    /// Remove `key` whatever its state, keeping `expiries` in step.
    fn take(&mut self, key: &[u8]) -> Option<Entry> {
        let (stored_key, entry) = self.map.remove_entry(key)?;
        if let Some(at) = entry.expires_at {
            self.expiries.remove(at, stored_key);
        }
        Some(entry)
    }

    /// Drop `key` if its expiry time has been reached.
    fn purge_if_expired(&mut self, key: &[u8], now: u64) {
        let expired = matches!(
            self.map.get(key),
            Some(Entry { expires_at: Some(at), .. }) if *at <= now
        );
        if expired {
            self.take(key);
        }
    }

    pub fn get(&mut self, key: &[u8], now: u64) -> Option<&Value> {
        self.purge_if_expired(key, now);
        self.map.get(key).map(|e| &e.value)
    }

    pub fn get_mut(&mut self, key: &[u8], now: u64) -> Option<&mut Value> {
        self.purge_if_expired(key, now);
        self.map.get_mut(key).map(|e| &mut e.value)
    }

    pub fn contains(&mut self, key: &[u8], now: u64) -> bool {
        self.get(key, now).is_some()
    }

    /// Store `value` under `key`, replacing any old value and expiry.
    pub fn set(&mut self, key: Bytes, value: Value, expires_at: Option<u64>) {
        self.take(&key);
        if let Some(at) = expires_at {
            self.expiries.insert(at, key.clone());
        }
        self.map.insert(key, Entry { value, expires_at });
    }

    /// The value under `key`, created with `make` if the key is missing. An
    /// existing value keeps its expiry; a new one has none.
    pub fn get_or_insert_with(
        &mut self,
        key: &Bytes,
        now: u64,
        make: impl FnOnce() -> Value,
    ) -> &mut Value {
        self.purge_if_expired(key, now);
        let entry = self.map.entry(key.clone()).or_insert_with(|| Entry {
            value: make(),
            expires_at: None,
        });
        &mut entry.value
    }

    /// Delete `key` if it holds a collection with no elements left. Call this
    /// after removing elements, because an empty collection must not exist.
    /// Returns true if the key was deleted.
    pub fn remove_if_empty(&mut self, key: &[u8]) -> bool {
        let empty = self
            .map
            .get(key)
            .is_some_and(|entry| entry.value.is_empty_collection());
        if empty {
            self.take(key);
        }
        empty
    }

    /// Remove a live key and return its value.
    pub fn remove(&mut self, key: &[u8], now: u64) -> Option<Value> {
        self.purge_if_expired(key, now);
        self.take(key).map(|e| e.value)
    }

    /// The expiry of a live key: `None` if the key is missing, `Some(None)`
    /// if it never expires, `Some(Some(t))` if it expires at `t`.
    pub fn expiry(&mut self, key: &[u8], now: u64) -> Option<Option<u64>> {
        self.purge_if_expired(key, now);
        self.map.get(key).map(|e| e.expires_at)
    }

    /// Change the expiry of a live key. Returns false if the key is missing.
    /// The caller must not pass a time that has already been reached; delete
    /// the key instead.
    pub fn set_expiry(&mut self, key: &[u8], expires_at: Option<u64>, now: u64) -> bool {
        self.purge_if_expired(key, now);
        let Some((stored_key, entry)) = self.map.get_key_value(key) else {
            return false;
        };
        let stored_key = stored_key.clone();
        let old = entry.expires_at;
        if let Some(at) = old {
            self.expiries.remove(at, stored_key.clone());
        }
        if let Some(at) = expires_at {
            self.expiries.insert(at, stored_key);
        }
        if let Some(entry) = self.map.get_mut(key) {
            entry.expires_at = expires_at;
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

    /// Like [`Shard::sweep`], but moves the removed entries into `garbage`
    /// so the caller can free them after releasing the lock.
    fn sweep_into(&mut self, now: u64, limit: usize, garbage: &mut Vec<Entry>) -> usize {
        let mut removed = 0;
        while removed < limit {
            let Some(key) = self.expiries.pop_expired(now) else {
                break;
            };
            if let Some(entry) = self.map.remove(&key) {
                garbage.push(entry);
            }
            removed += 1;
        }
        removed
    }

    /// Every live key with its value, in no particular order. Expired keys
    /// are skipped but not reclaimed.
    pub fn iter_live(&self, now: u64) -> impl Iterator<Item = (&Bytes, &Value)> {
        self.map
            .iter()
            .filter(move |(_, entry)| entry.expires_at.is_none_or(|at| at > now))
            .map(|(key, entry)| (key, &entry.value))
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

/// The whole key space.
pub struct Store {
    shards: Box<[Mutex<Shard>]>,
    hasher: RandomState,
    /// The shard the next [`Store::sweep`] starts from, so that when the time
    /// budget runs out the same shards are not always the ones left behind.
    sweep_start: AtomicUsize,
}

impl Store {
    /// A store with `shards` shards (at least one).
    pub fn new(shards: usize) -> Store {
        let shards = shards.max(1);
        Store {
            shards: (0..shards).map(|_| Mutex::new(Shard::default())).collect(),
            hasher: RandomState::new(),
            sweep_start: AtomicUsize::new(0),
        }
    }

    /// A store with one shard per available CPU core.
    pub fn with_default_shards() -> Store {
        let cores = std::thread::available_parallelism().map_or(1, |n| n.get());
        Store::new(cores)
    }

    pub fn shard_count(&self) -> usize {
        self.shards.len()
    }

    pub fn shard_index(&self, key: &[u8]) -> usize {
        (self.hasher.hash_one(key) % self.shards.len() as u64) as usize
    }

    /// Lock the shard that owns `key`.
    pub fn lock(&self, key: &[u8]) -> MutexGuard<'_, Shard> {
        self.shards[self.shard_index(key)].lock()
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
    /// the removed values are freed after the lock is released, so clients
    /// wait at most about one batch. The shards are visited in turn, one
    /// batch each, starting from a different shard on each call. At least
    /// one batch per shard is attempted on every call, whatever the budget.
    pub fn sweep(&self, now: u64, batch: usize) -> usize {
        if batch == 0 {
            return 0;
        }
        let deadline = Instant::now() + SWEEP_TIME_BUDGET;
        let count = self.shards.len();
        let start = self.sweep_start.fetch_add(1, Ordering::Relaxed) % count;
        // Shards that may still hold expired keys, in visiting order.
        let mut pending: Vec<usize> = (0..count).map(|i| (start + i) % count).collect();
        let mut garbage = Vec::with_capacity(batch.min(4_096));
        let mut removed = 0;
        let mut first_round = true;
        while !pending.is_empty() {
            pending.retain(|&index| {
                if !first_round && Instant::now() >= deadline {
                    return false;
                }
                let mut shard = self.shards[index].lock();
                let swept = shard.sweep_into(now, batch, &mut garbage);
                MutexGuard::unlock_fair(shard);
                garbage.clear();
                removed += swept;
                swept == batch
            });
            first_round = false;
            if Instant::now() >= deadline {
                break;
            }
        }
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
        let position_of = |key: &[u8]| self.hasher.hash_one(key) >> (u64::BITS - position_bits);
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
                .iter_live(now)
                .map(|(key, value)| (position_of(key), key, value))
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
        let index = self.store.shard_index(key);
        let slot = self
            .guards
            .binary_search_by_key(&index, |(i, _)| *i)
            .expect("key's shard was not locked");
        &mut self.guards[slot].1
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
