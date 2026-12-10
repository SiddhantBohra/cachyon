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
use std::collections::{BTreeSet, HashMap};
use std::hash::BuildHasher;
use std::time::{SystemTime, UNIX_EPOCH};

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

/// One slice of the key space. Reached only through a lock on [`Store`].
#[derive(Default)]
pub struct Shard {
    map: HashMap<Bytes, Entry>,
    /// (expiry time, key) for every key that has an expiry, soonest first.
    /// Kept in step with `map` by the methods below.
    expiries: BTreeSet<(u64, Bytes)>,
}

impl Shard {
    /// Remove `key` whatever its state, keeping `expiries` in step.
    fn take(&mut self, key: &[u8]) -> Option<Entry> {
        let (stored_key, entry) = self.map.remove_entry(key)?;
        if let Some(at) = entry.expires_at {
            self.expiries.remove(&(at, stored_key));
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
            self.expiries.insert((at, key.clone()));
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
            self.expiries.remove(&(at, stored_key.clone()));
        }
        if let Some(at) = expires_at {
            self.expiries.insert((at, stored_key));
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
        let mut removed = 0;
        while removed < limit {
            match self.expiries.first() {
                Some((at, _)) if *at <= now => {}
                _ => break,
            }
            if let Some((_, key)) = self.expiries.pop_first() {
                self.map.remove(&key);
                removed += 1;
            }
        }
        removed
    }
}

/// The whole key space.
pub struct Store {
    shards: Box<[Mutex<Shard>]>,
    hasher: RandomState,
}

impl Store {
    /// A store with `shards` shards (at least one).
    pub fn new(shards: usize) -> Store {
        let shards = shards.max(1);
        Store {
            shards: (0..shards).map(|_| Mutex::new(Shard::default())).collect(),
            hasher: RandomState::new(),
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

    /// Reclaim up to `limit_per_shard` expired keys from each shard.
    pub fn sweep(&self, now: u64, limit_per_shard: usize) -> usize {
        self.shards
            .iter()
            .map(|s| s.lock().sweep(now, limit_per_shard))
            .sum()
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
        assert_eq!(store.sweep(25, 1), 1);
        assert_eq!(store.sweep(25, 100), 1);
        assert_eq!(store.len(), 2);
        assert_eq!(store.sweep(1_000, 100), 1);
        assert_eq!(store.len(), 1);
        assert!(store.lock(b"d").contains(b"d", 1_000));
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
}
