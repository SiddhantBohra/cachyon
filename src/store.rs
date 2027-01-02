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
//!
//! A field of a hash can have an expiry of its own (see
//! [`crate::value::Hash`]). Such a field is taken out of its hash by the
//! first method that meets the hash once its time has come, and by the
//! sweep; a hash that loses its last field this way goes with it. So a
//! command never sees an expired field, and never a hash made of nothing
//! else. The members of a set can have an expiry too (see
//! [`crate::value::Set`]), and all of this holds for them as it does for
//! fields.
//!
//! # Databases
//!
//! There are [`DATABASES`] logical databases, and a database is part of what
//! a shard is: a key hashes to the same shard whatever database it is in,
//! and that shard's mutex guards the key's place in every one of them. A
//! [`Store`] value is the key space *as one database sees it* (database 0
//! unless it came from [`Store::database`]): every lock taken through it
//! finds the shard with that database open ([`Shard::open`]), so the
//! commands, which are handed the `Store` of their connection's database,
//! need know nothing about databases at all.
//!
//! This was chosen over sixteen stores because everything else is keyed by
//! shard and stays as it was: the locking order, a transaction's hold, the
//! journal's lanes, the snapshot's per-shard copy and the sweep. `MOVE` and
//! `COPY ... DB` need no lock a command on the same key would not take,
//! `SWAPDB` is one exchange per shard under the locks `FLUSHALL` takes, and
//! a transaction that `SELECT`s holds the same shards it always would.
//!
//! A shard keeps the open database in its own fields and the others set
//! aside ([`Parked`]), so no method of [`Shard`] pays for there being more
//! than one; a lock compares the database it wants with the one that is
//! open, and that is all a server whose connections never leave database 0
//! ever does. A database that holds nothing in a shard takes no memory
//! there.

mod packed;
mod table;

use crate::blocking::Waiter;
use crate::value::{Value, ValueRef};
use bytes::Bytes;
use parking_lot::{Mutex, MutexGuard};
use std::cell::{Cell, RefCell};
use std::collections::{BTreeMap, BTreeSet, BinaryHeap, HashMap, HashSet, VecDeque};
use std::marker::PhantomData;
use std::ops::{Deref, DerefMut};
use std::ptr::NonNull;
use std::sync::atomic::{AtomicBool, AtomicI64, AtomicU32, AtomicU64, AtomicU8, AtomicUsize, Ordering};
use std::sync::Arc;
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};
use packed::Packed;
use table::{table_hash, BitSet, Block, BlockAddr, Payload, Table, TableCursor};
pub(crate) use table::{StringView, INLINE_MAX};

/// Opaque handle holding a [`Block`] replaced by [`Shard::set_boxed`] so the
/// caller can drop (and free) a large old value after releasing the shard lock.
pub(crate) struct Replaced(#[allow(dead_code)] Option<Block>);

/// Number of candidate keys sampled per eviction pass (matching Redis's
/// default `maxmemory-samples 5`).
const EVICTION_SAMPLES: usize = 5;

/// Configured `maxmemory-policy`, controlling what happens when
/// `used_memory > maxmemory` (for `maxmemory > 0`).
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
#[repr(u8)]
pub enum EvictionPolicy {
    #[default]
    NoEviction = 0,
    AllKeysLru = 1,
    VolatileLru = 2,
    AllKeysRandom = 3,
    VolatileRandom = 4,
    VolatileTtl = 5,
}

impl EvictionPolicy {
    pub fn as_str(self) -> &'static str {
        match self {
            EvictionPolicy::NoEviction => "noeviction",
            EvictionPolicy::AllKeysLru => "allkeys-lru",
            EvictionPolicy::VolatileLru => "volatile-lru",
            EvictionPolicy::AllKeysRandom => "allkeys-random",
            EvictionPolicy::VolatileRandom => "volatile-random",
            EvictionPolicy::VolatileTtl => "volatile-ttl",
        }
    }

    pub fn parse(raw: &[u8]) -> Option<EvictionPolicy> {
        if raw.eq_ignore_ascii_case(b"noeviction") {
            Some(EvictionPolicy::NoEviction)
        } else if raw.eq_ignore_ascii_case(b"allkeys-lru") {
            Some(EvictionPolicy::AllKeysLru)
        } else if raw.eq_ignore_ascii_case(b"volatile-lru") {
            Some(EvictionPolicy::VolatileLru)
        } else if raw.eq_ignore_ascii_case(b"allkeys-random") {
            Some(EvictionPolicy::AllKeysRandom)
        } else if raw.eq_ignore_ascii_case(b"volatile-random") {
            Some(EvictionPolicy::VolatileRandom)
        } else if raw.eq_ignore_ascii_case(b"volatile-ttl") {
            Some(EvictionPolicy::VolatileTtl)
        } else {
            None
        }
    }

    fn from_u8(raw: u8) -> EvictionPolicy {
        match raw {
            1 => EvictionPolicy::AllKeysLru,
            2 => EvictionPolicy::VolatileLru,
            3 => EvictionPolicy::AllKeysRandom,
            4 => EvictionPolicy::VolatileRandom,
            5 => EvictionPolicy::VolatileTtl,
            _ => EvictionPolicy::NoEviction,
        }
    }

    #[inline]
    pub fn is_volatile(self) -> bool {
        matches!(
            self,
            EvictionPolicy::VolatileLru
                | EvictionPolicy::VolatileRandom
                | EvictionPolicy::VolatileTtl
        )
    }

    #[inline]
    pub fn is_random(self) -> bool {
        matches!(
            self,
            EvictionPolicy::AllKeysRandom | EvictionPolicy::VolatileRandom
        )
    }

    #[inline]
    pub fn is_lru(self) -> bool {
        matches!(
            self,
            EvictionPolicy::AllKeysLru | EvictionPolicy::VolatileLru
        )
    }
}

/// Outcome of one [`Store::evict_one`] step.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum EvictOutcome {
    /// One key was evicted (or expired keys were reaped), freeing memory.
    Evicted,
    /// The sampled candidate changed concurrently before deletion; retry.
    Retry,
    /// No eligible evictable key exists in the store.
    NoneEligible,
}

thread_local! {
    /// Fast per-thread xorshift64* PRNG for eviction sampling, seeded once
    /// from OS randomness so sampling never touches a shared mutex.
    static EVICT_RNG: Cell<u64> = const { Cell::new(0) };
}

fn evict_rand() -> u64 {
    EVICT_RNG.with(|cell| {
        let mut s = cell.get();
        if s == 0 {
            s = rand::random::<u64>() | 1;
        }
        s ^= s >> 12;
        s ^= s << 25;
        s ^= s >> 27;
        cell.set(s);
        s.wrapping_mul(0x2545_F491_4F6C_DD1D)
    })
}

/// Estimate the memory usage of a boxed `Value` (O(1) via 5-element sampling),
/// matching `commands::memory::usage`.
fn estimate_usage(key: &[u8], value: ValueRef<'_>, expiring: bool) -> usize {
    usize::try_from(crate::commands::memory::usage(key, value, expiring, 5)).unwrap_or(usize::MAX)
}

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
/// rising well before every core is busy; with 16 per core (capped at 256 in
/// [`Store::with_default_shards`]), multi-key commands such as 10-key `MSET`
/// have far fewer birthday-paradox shard collisions while full-store cuts stay
/// fast.
pub const SHARDS_PER_CORE: usize = 16;

/// How many logical databases there are (`SELECT 0` to `SELECT 15`), as in
/// a Redis started with its default `databases 16`.
pub const DATABASES: usize = 16;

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
    /// The expiry times of all of them, added up: what `INFO` works the
    /// average time to live out of without reading every entry.
    sum: u128,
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
        self.sum += u128::from(at);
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
                self.sum -= u128::from(at);
                self.shrunk(at);
            }
        } else if self.pairs.remove(&(at, block)) {
            self.total -= 1;
            self.sum -= u128::from(at);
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
        let (at, block) = match (pair, bucket) {
            (Some((at, _)), Some(bucket)) if at <= bucket => self.pairs.pop_first()?,
            (Some(_), None) => self.pairs.pop_first()?,
            (_, Some(at)) if at <= now => {
                let bucket = self.buckets.get_mut(&at).expect("found above");
                let block = bucket.pop_last().expect("a bucket is never empty");
                self.shrunk(at);
                (at, block)
            }
            _ => return None,
        };
        self.total -= 1;
        self.sum -= u128::from(at);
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

    /// The expiry times of the entries [`Expiries::expired_len`] counts,
    /// added up.
    fn expired_sum(&self, now: u64) -> u128 {
        let pairs: u128 = self
            .pairs
            .iter()
            .take_while(|&(at, _)| at <= now)
            .map(|(at, _)| u128::from(at))
            .sum();
        let grouped: u128 = self
            .buckets
            .range(..=now)
            .map(|(&at, bucket)| u128::from(at) * bucket.len() as u128)
            .sum();
        pairs + grouped
    }

    /// How long the entries that have not expired by `now` have left, in
    /// milliseconds and added up, and how many they are.
    fn remaining(&self, now: u64) -> (u128, usize) {
        let live = self.total - self.expired_len(now);
        let sum = self.sum - self.expired_sum(now);
        (sum - u128::from(now) * live as u128, live)
    }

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
        assert_eq!(entries.len(), self.total);
        assert_eq!(entries.iter().map(|&(at, _)| u128::from(at)).sum::<u128>(), self.sum);
        entries
    }

    fn clear(&mut self) {
        self.pairs = Packed::new();
        self.buckets.clear();
        self.total = 0;
        self.sum = 0;
    }
}

/// Every hash of a shard that has a field with an expiry, by key and by the
/// soonest of those expiries, so that the sweep finds the hashes with fields
/// to take out without reading every key, and a shard none of whose hashes
/// uses field expiry is known by one `is_empty`. A set that has a member
/// with an expiry is filed here in the same way, its members being to it
/// what fields are to a hash; "hash" and "field" below stand for both.
///
/// A hash is filed by [`Shard::refile`] whenever it is stored or removed,
/// and by [`Shard::refile_fields`], which a command calls after changing
/// the expiries of a hash it borrowed. A hash filed under an earlier time
/// than its soonest field does no harm (the sweep files it again); one
/// filed later, or not at all, would have its fields outlive their time in
/// what the read-only walks see, so every command that gives a field an
/// expiry must refile.
#[derive(Default)]
struct FieldExpiries {
    /// (soonest field expiry, key).
    order: BTreeSet<(u64, Bytes)>,
    /// Key -> the time it is filed under in `order`.
    filed: HashMap<Bytes, u64>,
}

impl FieldExpiries {
    fn is_empty(&self) -> bool {
        self.filed.is_empty()
    }

    /// File `key` under `soonest`, or take it out if that is `None`.
    fn file(&mut self, key: &[u8], soonest: Option<u64>) {
        let Some(at) = soonest else {
            if let Some((name, old)) = self.filed.remove_entry(key) {
                self.order.remove(&(old, name));
            }
            return;
        };
        match self.filed.get_key_value(key) {
            Some((_, &old)) if old == at => {}
            Some((name, &old)) => {
                let name = name.clone();
                self.order.remove(&(old, name.clone()));
                self.filed.insert(name.clone(), at);
                self.order.insert((at, name));
            }
            None => {
                let name = Bytes::copy_from_slice(key);
                self.filed.insert(name.clone(), at);
                self.order.insert((at, name));
            }
        }
    }

    /// The keys filed under a time reached by `now`, soonest first.
    fn due(&self, now: u64) -> impl Iterator<Item = &Bytes> {
        self.order
            .iter()
            .take_while(move |&&(at, _)| at <= now)
            .map(|(_, key)| key)
    }

    fn clear(&mut self) {
        self.order.clear();
        self.filed.clear();
    }
}

/// What a shard took out of one hash or set because it had expired.
pub struct Reaped {
    /// The database of the key.
    pub db: u32,
    pub key: Bytes,
    /// Whether the key held a set, and `names` are members of it, rather
    /// than a hash and its fields. (The key may be gone by now, with its
    /// last field or member.)
    pub set: bool,
    /// The fields or members taken out.
    pub names: Vec<Bytes>,
}

/// A block's entry in [`Expiries`], if it has an expiry.
fn expiry_entry(block: &Block) -> Option<(u64, BlockAddr)> {
    block.expiry().map(|at| (at, block.addr()))
}

/// The store's key hasher: randomly-seeded 64-bit XXH3.
///
/// Each [`Store::new`] draws an independent 64-bit seed from OS randomness,
/// and every shard and database view of that store carries a copy of the same
/// seed so keys always hash identically across the store.
#[derive(Clone, Copy, Default)]
struct Hasher {
    seed: u64,
}

impl Hasher {
    fn random() -> Hasher {
        Hasher {
            seed: rand::random::<u64>(),
        }
    }

    #[inline]
    fn hash_one(self, key: &[u8]) -> u64 {
        crate::xxh3::xxh3_64_with_seed(key, self.seed)
    }
}

/// One slice of the key space. Reached only through a lock on [`Store`].
///
/// Each key lives in one [`Block`] (key, expiry and value, with strings of
/// up to [`INLINE_MAX`] bytes inline) filed in a [`Table`]; see the `table`
/// module for the layout.
///
/// A shard holds its slice of every database, one of them *open*: `table`,
/// `expiries`, `fields`, `watched` and `waiting` are the open database's,
/// and every method works on it. The others are set aside in `parked` until
/// [`Shard::open`] exchanges them. A lock taken through a [`Store`] opens
/// that store's database before it hands the shard out.
#[derive(Default)]
pub struct Shard {
    /// The database the fields below belong to.
    open: u32,
    /// The other databases, by index: `None` for one that holds nothing
    /// here (and for the open one), so a database costs nothing in a shard
    /// until it has a key, a watcher or a waiter there. Empty until a
    /// second database is first opened on this shard.
    parked: Vec<Option<Box<Parked>>>,
    table: Table,
    /// Every key that has an expiry. Kept in step with `table` by the
    /// methods below: every block in `table` with an expiry is listed here,
    /// under its address and expiry, and nothing else is.
    expiries: Expiries,
    /// Every hash that has a field with an expiry, and every set that has
    /// a member with one. Empty unless some hash or set of this shard uses
    /// such expiry, so every lookup pays for one `is_empty` here and
    /// nothing else.
    fields: FieldExpiries,
    /// Keys of the open database protected by `BLESS SET ... NO-EVICT`.
    /// Empty unless some key of this shard's database is blessed, so
    /// removals and scans pay for one `is_empty` here and nothing else.
    blessed: HashSet<Bytes>,
    /// Whether the per-shard cluster slot index is active (mirrors
    /// `Counters::slot_index_enabled`). Zero work when `false`.
    slot_index_active: bool,
    /// Per-database cluster slot index `(slot, BlockAddr)` populated only when
    /// cluster mode is enabled. Empty (`0` heap bytes) in standalone mode.
    slot_index: Packed<(u16, BlockAddr)>,
    /// The store's hasher (a copy: same seed, same hashes).
    hasher: Hasher,
    /// Shared store counters (memory limit, policy, used memory, LRU clock).
    counters: Arc<Counters>,
    /// The key [`Store::lock`] last hashed to pick this shard, and its hash.
    memo: Memo,
    /// Set by every method that may change a key's value or expiry; read and
    /// cleared by the store's [`Hooks`] when the lock is released.
    changed: bool,
    /// Whether [`Hooks`] are installed, so that expired keys removed here
    /// are noted in `expired`.
    journaled: bool,
    /// Whether a point-in-time snapshot is currently capturing this shard via
    /// copy-on-write. Checked on mutations; `false` when no snapshot is active
    /// (a single predicted-not-taken branch, zero allocations, zero atomics).
    cow_active: bool,
    /// Pre-cut entries preserved while `cow_active` is true, taken and dropped
    /// outside the shard lock once the snapshot thread captures this shard.
    cow: Option<Box<CowOverlay>>,
    /// Keys removed because they had expired since the lock was taken (only
    /// when `journaled`), each with its database, for the [`Hooks`] to log.
    expired: Vec<(u32, Bytes)>,
    /// Fields taken out of their hash, and members out of their set,
    /// because they had expired since the lock was taken (only when
    /// `journaled`), for the [`Hooks`] to log.
    expired_fields: Vec<Reaped>,
    /// The keys some connection is watching (see [`Shard::watch`]), each
    /// with a version that every change to the key moves on. Empty unless a
    /// `WATCH` is pending on this shard, so every change pays for one
    /// `is_empty` here and nothing else.
    watched: HashMap<Box<[u8]>, Watched>,
    /// Where the version of the next key to be watched starts: never one an
    /// earlier watch of the same key was given.
    watch_epoch: u64,
    /// The watched keys whose values [`Shard::get_mut`] or
    /// [`Shard::get_or_insert_with`] lent since the lock was taken or
    /// [`Shard::mark_changed`] last ran: the keys that call is about.
    lent: Vec<Box<[u8]>>,
    /// Slot of a boxed block recently lent by [`Shard::get_mut`] or
    /// [`Shard::get_or_insert_with`] whose memory size may have changed in
    /// place; kept next to `lent` so [`Shard::end_hold`] checks both on one
    /// cache line.
    dirty_boxed: Option<usize>,
    /// The connections blocked on a key of this shard (`BLPOP` and the
    /// like), per key in the order they started waiting. See
    /// [`crate::blocking`]. Empty unless someone is blocked here, so what
    /// makes a key worth another look pays for one `is_empty` and nothing
    /// else.
    waiting: HashMap<Box<[u8]>, Queue>,
    /// The keys tracking connections read, whatever their database: see
    /// [`crate::tracking`]. Every change to a key pays for one test of its
    /// flag and nothing else unless a connection tracks.
    pub(crate) tracking: crate::tracking::Keys,
    /// What `INFO` counts of this shard, in every database together. Plain
    /// numbers, moved on under the shard's lock: counting costs the
    /// commands nothing they would notice.
    tally: Tally,
    /// Approximate keyspace memory bytes of the open database in this shard
    /// (sum of `Block::mem_bytes()` for every block in `self.table`).
    memory_bytes: usize,
}

thread_local! {
    /// Whether the lookups this thread makes are counted as hits and
    /// misses: see [`count_lookups`].
    static COUNTING: Cell<bool> = const { Cell::new(false) };
}

/// Count the lookups this thread makes from now until the returned guard
/// is dropped, through [`Shard::get`], [`Shard::contains`] and [`Shard::expiry`] as
/// `keyspace_hits` and `keyspace_misses`.
///
/// Redis counts the lookups of the commands that read a key, and not those
/// of the commands that look one up in order to change it. A shard cannot
/// tell the two apart, so whoever runs a command says which it is: the
/// engine turns counting on around the commands that read
/// ([`crate::commands::stats::reads`]), and it is off otherwise.
#[inline]
pub(crate) fn count_lookups() -> CountingLookups {
    COUNTING.set(true);
    CountingLookups
}

/// The lookups of this thread are counted until this is dropped.
pub(crate) struct CountingLookups;

impl Drop for CountingLookups {
    #[inline]
    fn drop(&mut self) {
        COUNTING.set(false);
    }
}

/// What a shard has counted since it was made or [`Store::reset_tally`] last
/// ran. The stores' own sum of these is what `INFO` reports under `# Stats`.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct Tally {
    /// Lookups ([`Shard::get`], [`Shard::contains`], [`Shard::expiry`]) by
    /// commands that read, that found a live key.
    pub hits: u64,
    /// Lookups that found none.
    pub misses: u64,
    /// Keys removed because their time had come, by a lookup or the sweep.
    pub expired_keys: u64,
    /// Fields taken out of hashes, and members out of sets, likewise.
    pub expired_subkeys: u64,
    /// Keys removed by `maxmemory` eviction.
    pub evicted_keys: u64,
}

impl Tally {
    fn add(&mut self, other: &Tally) {
        self.hits += other.hits;
        self.misses += other.misses;
        self.expired_keys += other.expired_keys;
        self.expired_subkeys += other.expired_subkeys;
        self.evicted_keys += other.evicted_keys;
    }
}

/// What `INFO` says of one database under `# Keyspace`.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct Keyspace {
    /// Live keys.
    pub keys: usize,
    /// Live keys that have an expiry.
    pub expires: usize,
    /// Hashes that have a field with an expiry, and sets that have a member
    /// with one.
    pub subexpiry: usize,
    /// How long the keys that have an expiry have left on average, in
    /// milliseconds (0 when none has one).
    pub avg_ttl: u64,
}

/// A shard's slice of a database that is not the open one: what
/// [`Shard::open`] exchanges with the shard's own fields of the same names.
#[derive(Default)]
struct Parked {
    table: Table,
    expiries: Expiries,
    fields: FieldExpiries,
    slot_index: Packed<(u16, BlockAddr)>,
    blessed: HashSet<Bytes>,
    watched: HashMap<Box<[u8]>, Watched>,
    waiting: HashMap<Box<[u8]>, Queue>,
    memory_bytes: usize,
}

/// One key's pre-cut state saved before a post-cut mutation during a snapshot.
pub(crate) enum CowEntry {
    /// The key did not exist at the snapshot cut (inserted after the cut).
    Absent,
    /// The key existed at the snapshot cut with this block and `NO-EVICT` flag.
    Present { block: Block, blessed: bool },
}

impl CowEntry {
    pub(crate) fn as_present(&self) -> Option<(&[u8], ValueRef<'_>, Option<u64>, bool)> {
        match self {
            CowEntry::Absent => None,
            CowEntry::Present { block, blessed } => {
                Some((block.key(), block.value(), block.expiry(), *blessed))
            }
        }
    }
}

/// Pre-cut database contents moved out of a shard on `FLUSHDB` while a
/// snapshot is in progress.
pub(crate) struct FrozenDb {
    table: Table,
    blessed: HashSet<Bytes>,
    /// If `FLUSHDB` happened mid-scan of this database, marks slots that were
    /// already emitted to the snapshot (or inserted post-cut during the scan)
    /// and must not be emitted again.
    emitted: Option<BitSet>,
}

impl FrozenDb {
    fn empty() -> FrozenDb {
        FrozenDb {
            table: Table::default(),
            blessed: HashSet::new(),
            emitted: None,
        }
    }

    pub(crate) fn iter_all(&self) -> impl Iterator<Item = (&[u8], ValueRef<'_>, Option<u64>, bool)> {
        let slots = self.table.slots();
        (0..slots).filter_map(move |slot| {
            if self.emitted.as_ref().is_some_and(|e| e.get(slot)) {
                return None;
            }
            let block = self.table.slot(slot)?;
            let key = block.key();
            let blessed = !self.blessed.is_empty() && self.blessed.contains(key);
            Some((key, block.value(), block.expiry(), blessed))
        })
    }
}

/// Active incremental live-table scan of one pre-cut database in a shard.
struct ActiveScan {
    pre_cut_db: u32,
    cursor: TableCursor,
}

/// Pre-cut state preserved for one database in a shard.
#[derive(Default)]
pub(crate) struct CowDb {
    /// Keys whose pre-cut state has been saved individually.
    pub(crate) keys: HashMap<Box<[u8]>, CowEntry>,
    /// Set by `FLUSHDB` (`clear`, moving the remaining un-overlaid `table` and
    /// `blessed` here in O(1)) or once the incremental live scan finishes this
    /// database while another database in the same shard still has slices left.
    /// Once `Some`, this database's pre-cut state is complete and no further
    /// COW tracking is needed for it.
    pub(crate) frozen: Option<FrozenDb>,
}

impl CowDb {
    #[inline]
    pub(crate) fn contains_key(&self, key: &[u8]) -> bool {
        self.keys.contains_key(key)
    }

    #[inline]
    pub(crate) fn is_frozen(&self) -> bool {
        self.frozen.is_some()
    }
}

/// Per-shard pre-cut state accumulated while a point-in-time snapshot is
/// capturing this shard.
///
/// Keyed by **pre-cut** database index: `perm[live_db]` maps each current live
/// database to the pre-cut database whose contents currently reside there, so
/// `SWAPDB a b` is O(1) (`perm.swap(a, b)`) with zero cloning.
///
/// Retained blocks are counted in `Counters::cow_memory` (exposed as
/// `used_memory_cow` in `INFO memory`) until this overlay is dropped — the
/// in-process equivalent of fork-COW dirty pages.
pub(crate) struct CowOverlay {
    dbs: [Option<Box<CowDb>>; DATABASES],
    /// Bijection `live_db -> pre_cut_db`; initially identity `[0, 1, ..., 15]`.
    perm: [u8; DATABASES],
    /// Active incremental live-table scan on one pre-cut database, if any.
    scan: Option<ActiveScan>,
    /// Accounted memory bytes of all blocks preserved in this overlay.
    bytes: usize,
    counters: Arc<Counters>,
}

impl CowOverlay {
    fn new(counters: Arc<Counters>) -> CowOverlay {
        let mut perm = [0u8; DATABASES];
        for (i, slot) in perm.iter_mut().enumerate() {
            *slot = i as u8;
        }
        CowOverlay {
            dbs: std::array::from_fn(|_| None),
            perm,
            scan: None,
            bytes: 0,
            counters,
        }
    }

    #[inline]
    pub(crate) fn pre_cut_db(&self, live_db: u32) -> u32 {
        u32::from(self.perm[live_db as usize])
    }

    #[inline]
    fn live_db_for(&self, pre_cut_db: u32) -> u32 {
        self.perm
            .iter()
            .position(|&p| u32::from(p) == pre_cut_db)
            .expect("perm is a bijection over 0..DATABASES") as u32
    }

    #[inline]
    pub(crate) fn db(&self, pre_cut_db: u32) -> Option<&CowDb> {
        self.dbs[pre_cut_db as usize].as_deref()
    }

    fn db_mut(&mut self, pre_cut_db: u32) -> &mut CowDb {
        self.dbs[pre_cut_db as usize].get_or_insert_with(Box::default)
    }

    #[inline]
    fn is_slot_emitted(&self, live_db: u32, at: usize) -> bool {
        let pre_cut = self.pre_cut_db(live_db);
        self.scan
            .as_ref()
            .is_some_and(|s| s.pre_cut_db == pre_cut && s.cursor.emitted.get(at))
    }

    #[inline]
    fn mark_slot_emitted(&mut self, live_db: u32, at: usize) {
        let pre_cut = self.pre_cut_db(live_db);
        if let Some(s) = self.scan.as_mut() {
            if s.pre_cut_db == pre_cut {
                s.cursor.emitted.set(at);
            }
        }
    }

    #[inline]
    fn active_scan_mut(&mut self, live_db: u32) -> Option<&mut TableCursor> {
        let pre_cut = self.pre_cut_db(live_db);
        self.scan
            .as_mut()
            .filter(|s| s.pre_cut_db == pre_cut)
            .map(|s| &mut s.cursor)
    }

    #[inline]
    fn add_bytes(&mut self, bytes: usize) {
        if bytes != 0 {
            self.bytes += bytes;
            self.counters
                .cow_memory
                .fetch_add(bytes as u64, Ordering::Relaxed);
        }
    }

    pub(crate) fn iter_dbs(&self) -> impl Iterator<Item = (u32, &CowDb)> {
        self.dbs
            .iter()
            .enumerate()
            .filter_map(|(db, entry)| entry.as_deref().map(|cow| (db as u32, cow)))
    }

    #[cfg(test)]
    fn entry_count(&self) -> usize {
        self.dbs
            .iter()
            .flatten()
            .map(|db| db.keys.len() + db.frozen.as_ref().map_or(0, |f| f.table.len()))
            .sum()
    }
}

impl Drop for CowOverlay {
    fn drop(&mut self) {
        if self.bytes != 0 {
            self.counters
                .cow_memory
                .fetch_sub(self.bytes as u64, Ordering::Relaxed);
        }
    }
}

/// Cursor carried across bounded-size shard lock holds while capturing one
/// shard's live databases for a snapshot.
pub(crate) struct ShardCapture {
    /// Next pre-cut database (`0..DATABASES`) to scan.
    next_db: u32,
}

impl ShardCapture {
    pub(crate) fn new() -> ShardCapture {
        ShardCapture { next_db: 0 }
    }
}

/// Outcome of one bounded snapshot slice on a shard.
pub(crate) enum CaptureSlice {
    /// More live entries remain in this shard; release the lock and call again.
    More,
    /// All live databases of this shard have been captured and COW is disarmed;
    /// encode and drop any accumulated pre-cut overlay outside the lock.
    Done(Option<Box<CowOverlay>>),
}

/// The connections blocked on one key.
#[derive(Default)]
struct Queue {
    /// First come first.
    waiters: VecDeque<Arc<Waiter>>,
    /// How many of them are tried even when the key holds nothing for them
    /// ([`Waiter::tried_anyway`]).
    anyway: usize,
}

/// What a shard keeps for one watched key.
struct Watched {
    /// Moved on by every change to the key. A watcher remembers the version
    /// it saw; a different one at `EXEC` means the key was touched.
    version: u64,
    /// Connections watching the key; the entry goes with the last one.
    watchers: usize,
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
    fn with_hasher(hasher: Hasher, counters: Arc<Counters>) -> Shard {
        Shard {
            hasher,
            counters,
            ..Shard::default()
        }
    }

    // ---- memory accounting & LRU -------------------------------------------

    #[inline]
    fn add_memory(&mut self, bytes: usize) {
        if bytes != 0 {
            self.memory_bytes += bytes;
            self.counters
                .used_memory
                .bytes
                .fetch_add(bytes as i64, Ordering::Relaxed);
        }
    }

    #[inline]
    fn sub_memory(&mut self, bytes: usize) {
        if bytes != 0 {
            self.memory_bytes = self.memory_bytes.saturating_sub(bytes);
            self.counters
                .used_memory
                .bytes
                .fetch_sub(bytes as i64, Ordering::Relaxed);
        }
    }

    #[inline]
    fn adjust_memory(&mut self, old: usize, new: usize) {
        if new > old {
            self.add_memory(new - old);
        } else if old > new {
            self.sub_memory(old - new);
        }
    }

    /// Reconcile a boxed block lent by `get_mut`/`get_or_insert_with` whose
    /// in-place mutations may have changed its memory footprint.
    #[inline]
    fn reconcile_dirty_boxed(&mut self) {
        if let Some(at) = self.dirty_boxed.take() {
            self.reconcile_slot(at);
        }
    }

    #[cold]
    #[inline(never)]
    fn reconcile_slot(&mut self, at: usize) {
        let block = self.table.block_mut(at);
        debug_assert!(block.is_boxed());
        let old = block.mem_bytes();
        let new = estimate_usage(block.key(), block.value(), block.expiry().is_some());
        if old != new {
            block.set_boxed_mem_bytes(new);
            self.adjust_memory(old, new);
        }
    }

    /// Refresh the block's coarse LRU clock when an LRU eviction policy is
    /// active (`allkeys-lru` or `volatile-lru`). Under the default `noeviction`
    /// policy and non-LRU policies, this is a single relaxed load on a
    /// read-only cache line, costing zero extra writes or atomic RMWs.
    #[inline]
    fn touch_lru(&mut self, at: usize) {
        if self.counters.mem_config.lru_active.load(Ordering::Relaxed) {
            self.touch_lru_cold(at);
        }
    }

    #[cold]
    #[inline(never)]
    fn touch_lru_cold(&mut self, at: usize) {
        let tick = self.counters.next_lru_tick();
        self.table.block_mut(at).set_lru(tick);
    }

    /// Return the next LRU tick when an LRU eviction policy is active, or `0`
    /// otherwise so non-LRU policies (including the default `noeviction`) do
    /// zero global atomic RMWs on `SET` / `get_or_insert_with`.
    #[inline]
    fn next_lru_if_active(&self) -> u32 {
        if self.counters.mem_config.lru_active.load(Ordering::Relaxed) {
            self.counters.next_lru_tick()
        } else {
            0
        }
    }

    // ---- snapshot copy-on-write overlay ------------------------------------

    /// Arm copy-on-write preservation on this shard at a snapshot cut.
    pub(crate) fn begin_snapshot_cow(&mut self) {
        debug_assert!(!self.cow_active);
        debug_assert!(self.cow.is_none());
        self.cow_active = true;
    }

    /// Disarm copy-on-write preservation and return any pre-cut entries
    /// accumulated since the cut (to be encoded and dropped outside the shard
    /// lock).
    pub(crate) fn take_cow_overlay(&mut self) -> Option<Box<CowOverlay>> {
        self.cow_active = false;
        self.cow.take()
    }

    #[inline]
    fn ensure_cow(&mut self) -> &mut CowOverlay {
        let counters = &self.counters;
        self.cow
            .get_or_insert_with(|| Box::new(CowOverlay::new(Arc::clone(counters))))
    }

    #[inline]
    fn cow_is_slot_emitted(&self, at: usize) -> bool {
        self.cow
            .as_ref()
            .is_some_and(|c| c.is_slot_emitted(self.open, at))
    }

    #[inline]
    fn cow_mark_slot_emitted(&mut self, at: usize) {
        if let Some(cow) = self.cow.as_mut() {
            cow.mark_slot_emitted(self.open, at);
        }
    }

    #[inline]
    fn table_insert(&mut self, hash: u32, block: Block) -> usize {
        let slot_entry = self
            .slot_index_active
            .then(|| (crate::cluster::key_hash_slot(block.key()), block.addr()));
        let at = if self.cow_active {
            if let Some(scan) = self
                .cow
                .as_mut()
                .and_then(|c| c.active_scan_mut(self.open))
            {
                self.table.insert_tracked(hash, block, scan)
            } else {
                self.table.insert(hash, block)
            }
        } else {
            self.table.insert(hash, block)
        };
        if let Some(entry) = slot_entry {
            self.slot_index.insert(entry);
        }
        at
    }

    #[inline]
    fn table_remove(&mut self, at: usize) -> (Block, bool) {
        let res = if self.cow_active {
            if let Some(scan) = self
                .cow
                .as_mut()
                .and_then(|c| c.active_scan_mut(self.open))
            {
                self.table.remove_tracked(at, scan)
            } else {
                (self.table.remove(at), false)
            }
        } else {
            (self.table.remove(at), false)
        };
        if self.slot_index_active {
            let slot = crate::cluster::key_hash_slot(res.0.key());
            self.slot_index.remove(&(slot, res.0.addr()));
        }
        res
    }

    #[inline]
    fn cow_before_insert(&mut self, key: &[u8]) {
        if self.cow_active {
            self.cow_record_absent(key);
        }
    }

    #[cold]
    #[inline(never)]
    fn cow_record_absent(&mut self, key: &[u8]) {
        let open = self.open;
        let cow = self.ensure_cow();
        let pre_cut = cow.pre_cut_db(open);
        // When an incremental live scan is active on this DB, `table_insert`
        // marks the newly inserted slot as already emitted, so no `Absent`
        // entry is needed in `CowDb::keys`.
        if cow.scan.as_ref().is_some_and(|s| s.pre_cut_db == pre_cut) {
            return;
        }
        let db = cow.db_mut(pre_cut);
        if db.frozen.is_none() && !db.keys.contains_key(key) {
            db.keys.insert(key.into(), CowEntry::Absent);
        }
    }

    #[inline]
    fn cow_before_mutate_slot(&mut self, at: usize) {
        if self.cow_active {
            self.cow_record_slot_clone(at);
        }
    }

    /// Deep-clone the block at `at` into the COW overlay before an in-place
    /// mutation (`get_mut`, `get_or_insert_with`, same-size inline overwrite,
    /// expiry/bless change, `reap_fields`, `remove`).
    ///
    /// Note: for a large collection mutated in place for the first time after
    /// a snapshot cut (before the incremental scanner has emitted its slot),
    /// this clone runs under the shard lock — inherent to key-level COW.
    #[cold]
    #[inline(never)]
    fn cow_record_slot_clone(&mut self, at: usize) {
        if self.cow_is_slot_emitted(at) {
            return;
        }
        let open = self.open;
        let block = self.table.block(at);
        let key = block.key();
        let already_recorded = self.cow.as_ref().is_some_and(|c| {
            let pre_cut = c.pre_cut_db(open);
            c.db(pre_cut)
                .is_some_and(|db| db.frozen.is_some() || db.keys.contains_key(key))
        });
        if !already_recorded {
            let blessed = !self.blessed.is_empty() && self.blessed.contains(key);
            let cloned = block.clone_for_cow();
            let mem = cloned.mem_bytes();
            let key_box: Box<[u8]> = key.into();
            let cow = self.ensure_cow();
            let pre_cut = cow.pre_cut_db(open);
            let db = cow.db_mut(pre_cut);
            db.keys
                .insert(key_box, CowEntry::Present { block: cloned, blessed });
            cow.add_bytes(mem);
        }
        self.cow_mark_slot_emitted(at);
    }

    /// Preserve a removed or replaced block in the COW overlay without cloning
    /// it. Returns `Some(old)` if the overlay did not need it (so the caller
    /// may drop or recycle it), or `None` if moved into the overlay.
    #[cold]
    #[inline(never)]
    fn cow_take_replaced_block(&mut self, old: Block, was_blessed: bool) -> Option<Block> {
        let open = self.open;
        let cow = self.ensure_cow();
        let pre_cut = cow.pre_cut_db(open);
        let db = cow.db_mut(pre_cut);
        if db.frozen.is_some() || db.keys.contains_key(old.key()) {
            return Some(old);
        }
        let mem = old.mem_bytes();
        let key: Box<[u8]> = old.key().into();
        db.keys
            .insert(key, CowEntry::Present { block: old, blessed: was_blessed });
        cow.add_bytes(mem);
        None
    }

    /// Freeze the open database on `FLUSHDB` in O(1) by moving the remaining
    /// live table, blessed set, and any active scan emitted bitset into the
    /// COW overlay.
    #[cold]
    #[inline(never)]
    fn cow_freeze_open_db_take(&mut self, cleared_mem: usize) {
        let open = self.open;
        let counters = &self.counters;
        let cow = self
            .cow
            .get_or_insert_with(|| Box::new(CowOverlay::new(Arc::clone(counters))));
        let pre_cut = cow.pre_cut_db(open);
        let active_emitted = if cow.scan.as_ref().is_some_and(|s| s.pre_cut_db == pre_cut) {
            cow.scan.take().map(|s| s.cursor.emitted)
        } else {
            None
        };
        let db = cow.db_mut(pre_cut);
        if db.frozen.is_none() {
            let table = std::mem::take(&mut self.table);
            let blessed = std::mem::take(&mut self.blessed);
            db.frozen = Some(FrozenDb {
                table,
                blessed,
                emitted: active_emitted,
            });
            cow.add_bytes(cleared_mem);
        }
    }

    /// Record a `SWAPDB a b` in O(1) by swapping the live-to-pre-cut database
    /// permutation without cloning any keys.
    #[cold]
    #[inline(never)]
    fn cow_swap_databases(&mut self, a: u32, b: u32) {
        let cow = self.ensure_cow();
        cow.perm.swap(a as usize, b as usize);
    }

    /// Whether live database `live_db` currently holds at least one key in
    /// this shard, without disturbing `self.open`.
    fn db_has_keys(&self, live_db: u32) -> bool {
        if self.open == live_db {
            self.table.len() > 0
        } else {
            self.parked
                .get(live_db as usize)
                .and_then(Option::as_deref)
                .is_some_and(|p| p.table.len() > 0)
        }
    }

    /// Mark every already-finished pre-cut database `< up_to` as frozen so
    /// post-cut mutations while we yield mid-shard skip COW recording for them.
    fn freeze_finished_dbs(&mut self, up_to: u32) {
        if up_to == 0 {
            return;
        }
        let cow = self.ensure_cow();
        for pre_cut in 0..up_to {
            let db = cow.db_mut(pre_cut);
            if db.frozen.is_none() {
                db.frozen = Some(FrozenDb::empty());
            }
        }
    }

    /// Capture up to `max_entries` live pre-cut entries from this shard,
    /// releasing control (`CaptureSlice::More`) once the entry, byte, or slot
    /// budget is reached so waiting clients run promptly under `unlock_fair`.
    /// Once every database has been scanned, disarms COW and returns
    /// `CaptureSlice::Done(overlay)`.
    ///
    /// `emit(pre_cut_db, key, value, expiry, blessed)` returns `Ok(false)` to
    /// yield immediately after encoding that entry (e.g. when the output chunk
    /// reaches its per-slice byte budget).
    pub(crate) fn capture_snapshot_slice(
        &mut self,
        state: &mut ShardCapture,
        max_entries: usize,
        mut emit: impl FnMut(u32, &[u8], ValueRef<'_>, Option<u64>, bool) -> std::io::Result<bool>,
    ) -> std::io::Result<CaptureSlice> {
        debug_assert!(self.cow_active);
        let max_entries = max_entries.max(1);
        let max_slot_steps = max_entries.saturating_mul(16).max(256);
        let mut emitted_count = 0usize;
        let mut slot_steps = 0usize;

        while (state.next_db as usize) < DATABASES {
            let pre_cut_db = state.next_db;

            // Already frozen (e.g. by FLUSHDB): remaining pre-cut entries live
            // in `cow_db.frozen` and will be encoded outside the shard lock.
            if self
                .cow
                .as_ref()
                .and_then(|c| c.db(pre_cut_db))
                .is_some_and(CowDb::is_frozen)
            {
                if let Some(cow) = self.cow.as_mut() {
                    if cow.scan.as_ref().is_some_and(|s| s.pre_cut_db == pre_cut_db) {
                        cow.scan = None;
                    }
                }
                state.next_db += 1;
                continue;
            }

            let live_db = self
                .cow
                .as_ref()
                .map_or(pre_cut_db, |c| c.live_db_for(pre_cut_db));

            if !self.db_has_keys(live_db) {
                if let Some(cow) = self.cow.as_mut() {
                    if cow.scan.as_ref().is_some_and(|s| s.pre_cut_db == pre_cut_db) {
                        cow.scan = None;
                    }
                }
                state.next_db += 1;
                continue;
            }

            let back = self.open;
            self.open(live_db);
            let slots = self.table.slots();
            let has_scan = self
                .cow
                .as_ref()
                .and_then(|c| c.scan.as_ref())
                .is_some_and(|s| s.pre_cut_db == pre_cut_db);

            if !has_scan && self.table.len() <= max_entries.saturating_sub(emitted_count) && slots <= max_slot_steps {
                // Fast path for small shards/DBs: scan directly without
                // allocating a `TableCursor` bitset unless `emit` asks to
                // yield early on byte budget.
                let mut yielded_at = None;
                for slot in 0..slots {
                    if let Some(block) = self.table.slot(slot) {
                        let key = block.key();
                        let in_cow = self
                            .cow
                            .as_ref()
                            .and_then(|c| c.db(pre_cut_db))
                            .is_some_and(|db| db.contains_key(key));
                        if !in_cow {
                            let blessed = !self.blessed.is_empty() && self.blessed.contains(key);
                            let keep_going = match emit(
                                pre_cut_db,
                                key,
                                block.value(),
                                block.expiry(),
                                blessed,
                            ) {
                                Ok(kg) => kg,
                                Err(e) => {
                                    self.open(back);
                                    return Err(e);
                                }
                            };
                            emitted_count += 1;
                            if !keep_going && slot + 1 < slots {
                                yielded_at = Some(slot + 1);
                                break;
                            }
                        }
                    }
                }
                self.open(back);
                if let Some(next_slot) = yielded_at {
                    let cow = self.ensure_cow();
                    cow.scan = Some(ActiveScan {
                        pre_cut_db,
                        cursor: TableCursor::with_prefix_emitted(slots, next_slot),
                    });
                    self.freeze_finished_dbs(state.next_db);
                    return Ok(CaptureSlice::More);
                }
                state.next_db += 1;
                continue;
            }

            if !has_scan {
                let cow = self.ensure_cow();
                cow.scan = Some(ActiveScan {
                    pre_cut_db,
                    cursor: TableCursor::with_prefix_emitted(slots, 0),
                });
            }

            loop {
                let slot = {
                    let scan = self
                        .cow
                        .as_ref()
                        .and_then(|c| c.scan.as_ref())
                        .expect("active scan");
                    scan.cursor.emitted.next_unset(scan.cursor.cursor)
                };
                if slot >= slots {
                    self.cow.as_mut().expect("cow").scan = None;
                    self.open(back);
                    state.next_db += 1;
                    break;
                }
                let occupied = self.table.slot(slot).is_some();
                if let Some(scan) = self.cow.as_mut().and_then(|c| c.scan.as_mut()) {
                    scan.cursor.cursor = slot + 1;
                    if occupied {
                        scan.cursor.emitted.set(slot);
                    }
                }
                slot_steps += 1;
                if let Some(block) = self.table.slot(slot) {
                    let key = block.key();
                    let in_cow = self
                        .cow
                        .as_ref()
                        .and_then(|c| c.db(pre_cut_db))
                        .is_some_and(|db| {
                            slot_steps += 15;
                            db.contains_key(key)
                        });
                    if !in_cow {
                        let blessed = !self.blessed.is_empty() && self.blessed.contains(key);
                        let keep_going = match emit(
                            pre_cut_db,
                            key,
                            block.value(),
                            block.expiry(),
                            blessed,
                        ) {
                            Ok(kg) => kg,
                            Err(e) => {
                                self.open(back);
                                return Err(e);
                            }
                        };
                        emitted_count += 1;
                        if !keep_going || emitted_count >= max_entries {
                            self.open(back);
                            self.freeze_finished_dbs(state.next_db);
                            return Ok(CaptureSlice::More);
                        }
                    }
                }
                if slot_steps >= max_slot_steps {
                    self.open(back);
                    self.freeze_finished_dbs(state.next_db);
                    return Ok(CaptureSlice::More);
                }
            }
        }

        Ok(CaptureSlice::Done(self.take_cow_overlay()))
    }

    // ---- databases ---------------------------------------------------------

    /// The database that is open: the one every method works on.
    pub fn database(&self) -> u32 {
        self.open
    }

    /// Make `db` the open database. One comparison when it already is,
    /// which is always for a server whose connections stay in database 0.
    #[inline]
    pub(crate) fn open(&mut self, db: u32) {
        if self.open != db {
            self.switch(db);
        }
    }

    /// The shard with `db` open.
    fn opened(&mut self, db: u32) -> &mut Shard {
        self.open(db);
        self
    }

    /// Set the open database aside and take out `db`.
    #[cold]
    #[inline(never)]
    fn switch(&mut self, db: u32) {
        // Reconcile any mutated boxed value in the outgoing database before
        // swapping `self.table`.
        self.reconcile_dirty_boxed();
        // A value lent in one database is not marked changed in another.
        self.lent.clear();
        let incoming = self.parked.get_mut(db as usize).and_then(Option::take);
        // A database with nothing here is not kept.
        let keep = !self.vacant();
        let outgoing = match incoming {
            Some(mut parked) => {
                self.exchange(&mut parked);
                keep.then_some(parked)
            }
            None if keep => {
                let mut parked = Box::<Parked>::default();
                self.exchange(&mut parked);
                Some(parked)
            }
            None => None,
        };
        if let Some(parked) = outgoing {
            let at = self.open as usize;
            if self.parked.len() <= at {
                self.parked.resize_with(at + 1, || None);
            }
            self.parked[at] = Some(parked);
        }
        self.open = db;
    }

    /// Exchange the open database's fields with `parked`.
    fn exchange(&mut self, parked: &mut Parked) {
        std::mem::swap(&mut self.table, &mut parked.table);
        std::mem::swap(&mut self.expiries, &mut parked.expiries);
        std::mem::swap(&mut self.fields, &mut parked.fields);
        std::mem::swap(&mut self.slot_index, &mut parked.slot_index);
        std::mem::swap(&mut self.blessed, &mut parked.blessed);
        std::mem::swap(&mut self.watched, &mut parked.watched);
        std::mem::swap(&mut self.waiting, &mut parked.waiting);
        std::mem::swap(&mut self.memory_bytes, &mut parked.memory_bytes);
    }

    /// Whether the open database has nothing in this shard: no key, and
    /// nobody watching or waiting for one.
    fn vacant(&self) -> bool {
        self.table.len() == 0 && self.watched.is_empty() && self.waiting.is_empty()
    }

    /// Run `f` with `db` open, and open the database that was open again:
    /// how a command reaches a second database under the lock it has
    /// (`MOVE`, `COPY ... DB`). Every key hashes to the same shard in every
    /// database, so the key it looks at there is one this lock covers.
    pub fn in_database<R>(&mut self, db: u32, f: impl FnOnce(&mut Shard) -> R) -> R {
        let back = self.open;
        self.open(db);
        let result = f(self);
        self.open(back);
        result
    }

    /// Run `f` with each database open in turn that has anything in this
    /// shard (and with the open one, whatever it has), then open the
    /// database that was open again. `f` must leave open what it finds
    /// open.
    pub fn each_database(&mut self, mut f: impl FnMut(u32, &mut Shard)) {
        let back = self.open;
        f(back, self);
        // Opening one parks another, but only at an index already passed
        // or at `back`, so each database is visited once.
        for db in 0..self.parked.len() as u32 {
            if db != back && self.parked[db as usize].is_some() {
                self.open(db);
                f(db, self);
            }
        }
        self.open(back);
    }

    /// Whether any database but the open one has anything in this shard.
    #[inline]
    fn has_parked(&self) -> bool {
        !self.parked.is_empty()
    }

    /// Exchange what databases `a` and `b` hold in this shard (`SWAPDB`):
    /// the keys with their expiries change places; those who watch a key or
    /// wait for one stay with the database they chose, as on Redis.
    ///
    /// A watcher of a key that either database held is told the key
    /// changed (a key that had expired by `now` is removed first, and
    /// counts as that removal and no more). Every key someone waits for in
    /// either database is signalled.
    pub fn swap_databases(&mut self, a: u32, b: u32, now: u64) {
        if a == b {
            return;
        }
        let back = self.open;
        for (this, other) in [(a, b), (b, a)] {
            self.open(this);
            if self.watched.is_empty() {
                continue;
            }
            let keys: Vec<Box<[u8]>> = self.watched.keys().cloned().collect();
            for key in keys {
                let here = self.find_live(&key, now).is_some();
                let there = self.in_database(other, |shard| shard.find_live(&key, now).is_some());
                if here || there {
                    self.touch_watched(&key);
                }
            }
        }
        self.open(a);
        self.reconcile_dirty_boxed();
        let mut data = (
            std::mem::take(&mut self.table),
            std::mem::take(&mut self.expiries),
            std::mem::take(&mut self.fields),
            std::mem::take(&mut self.slot_index),
            std::mem::take(&mut self.blessed),
            std::mem::take(&mut self.memory_bytes),
        );
        self.open(b);
        self.reconcile_dirty_boxed();
        std::mem::swap(&mut self.table, &mut data.0);
        std::mem::swap(&mut self.expiries, &mut data.1);
        std::mem::swap(&mut self.fields, &mut data.2);
        std::mem::swap(&mut self.slot_index, &mut data.3);
        std::mem::swap(&mut self.blessed, &mut data.4);
        std::mem::swap(&mut self.memory_bytes, &mut data.5);
        if !self.waiting.is_empty() {
            self.signal_all();
        }
        self.open(a);
        self.table = data.0;
        self.expiries = data.1;
        self.fields = data.2;
        self.slot_index = data.3;
        self.blessed = data.4;
        self.memory_bytes = data.5;
        if !self.waiting.is_empty() {
            self.signal_all();
        }
        if self.cow_active {
            self.cow_swap_databases(a, b);
        }
        self.changed = true;
        self.open(back);
    }

    /// Remove every key of every database ([`Shard::clear`] for each).
    pub fn clear_all(&mut self) {
        self.each_database(|_, shard| shard.clear());
    }

    /// Number of keys held in every database together, including expired
    /// keys not yet reclaimed.
    pub fn len_of_all(&self) -> usize {
        let parked: usize = self.parked.iter().flatten().map(|parked| parked.table.len()).sum();
        self.table.len() + parked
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

    /// Whether this store is currently operating as a replica (lazy expiry on
    /// reads reports expired keys as missing without deleting them; only
    /// primary `DEL`/`HDEL`/`SREM` removes them).
    #[inline]
    fn is_replica(&self) -> bool {
        self.counters.mem_config.is_replica.load(Ordering::Relaxed)
    }

    /// The slot of `key` if it is live. On a primary an expired key is
    /// removed; on a replica it reads as missing without being deleted
    /// (matching Redis ≥ 3.2 so a later TTL extension from the primary does
    /// not land on a missing key).
    fn find_live(&mut self, key: &[u8], now: u64) -> Option<usize> {
        let (_, at) = self.locate(key);
        let at = at?;
        if self.table.block(at).expired(now) {
            if !self.is_replica() {
                self.remove_expired_at(at);
            }
            return None;
        }
        if !self.fields.is_empty() && !self.settle_fields(at, now) {
            return None;
        }
        Some(at)
    }

    /// Take out of the hash or set in slot `at` (if it holds one) every
    /// field or member that has expired by `now`. Returns false if the key
    /// went with its last one; otherwise the slot is as it was.
    #[inline(never)]
    fn settle_fields(&mut self, at: usize, now: u64) -> bool {
        if self.is_replica() {
            return !self.table.block(at).value().all_parts_expired(now);
        }
        if self.table.block(at).value().has_expired_part(now) {
            !self.reap_fields(at, now, usize::MAX).1
        } else {
            true
        }
    }

    /// Take out of the hash or set in slot `at` up to `limit` of the fields
    /// or members that have expired by `now`, and the key if none is left.
    /// Returns how many went, and whether the key did.
    fn reap_fields(&mut self, at: usize, now: u64, limit: usize) -> (usize, bool) {
        self.reconcile_dirty_boxed();
        if self.cow_active && self.table.block(at).value().has_expired_part(now) {
            self.cow_record_slot_clone(at);
        }
        let (fields, emptied, set) = match self.table.block_mut(at).value_mut() {
            Some(Value::Hash(hash)) => (hash.take_expired(now, limit), hash.is_empty(), false),
            Some(Value::Set(set)) => (set.take_expired(now, limit), set.is_empty(), true),
            _ => return (0, false),
        };
        if fields.is_empty() {
            return (0, false);
        }
        let key = Bytes::copy_from_slice(self.table.block(at).key());
        self.touch(&key);
        if emptied {
            self.remove_at(at);
        } else {
            self.reconcile_slot(at);
            self.refile(at);
        }
        let count = fields.len();
        self.tally.expired_subkeys += count as u64;
        if self.journaled {
            self.expired_fields.push(Reaped { db: self.open, key, set, names: fields });
        }
        (count, emptied)
    }

    /// Keep `fields` in step with the block in slot `at`: file its key
    /// under the soonest expiry of its hash's fields or its set's members,
    /// or take it out if it has none (or holds neither).
    fn refile(&mut self, at: usize) {
        let block = self.table.block(at);
        let soonest = block.value().soonest_part_expiry();
        if soonest.is_some() || !self.fields.is_empty() {
            self.fields.file(block.key(), soonest);
        }
    }

    /// Note that the expiries of the fields of the hash under `key`, or of
    /// the members of the set under it, may have changed. A command that
    /// gives a field of a borrowed hash an expiry, or takes one away, must
    /// call this before it lets go of the lock (see [`FieldExpiries`]).
    pub fn refile_fields(&mut self, key: &[u8]) {
        if let (_, Some(at)) = self.locate(key) {
            self.refile(at);
        }
    }

    /// Check that `fields` lists exactly the hashes that have a field with
    /// an expiry and the sets that have a member with one, each under the
    /// soonest of them.
    #[cfg(test)]
    pub(crate) fn check_field_expiries(&self) {
        let mut filed = self.fields.filed.clone();
        for (_, block) in self.table.iter() {
            let soonest = block.value().soonest_part_expiry();
            assert_eq!(filed.remove(block.key()), soonest, "{:?}", Bytes::copy_from_slice(block.key()));
        }
        assert!(filed.is_empty(), "filed without a hash: {filed:?}");
        let order: BTreeSet<(u64, Bytes)> =
            self.fields.filed.iter().map(|(key, &at)| (at, key.clone())).collect();
        assert_eq!(order, self.fields.order);
    }

    /// Whether the block holds a hash whose every field, or a set whose
    /// every member, has expired by `now`, and so a key that is gone but
    /// for being removed.
    fn all_fields_expired(&self, block: &Block, now: u64) -> bool {
        !self.fields.is_empty() && block.value().all_parts_expired(now)
    }

    /// The hashes whose every field has expired by `now` but which are
    /// still here (and whose key has not itself expired): how many, and how
    /// many of them have a key expiry.
    fn spent_hashes(&self, now: u64) -> (usize, usize) {
        let mut spent = (0, 0);
        if self.fields.is_empty() {
            return spent;
        }
        for key in self.fields.due(now) {
            let (_, Some(at)) = self.locate(key) else {
                continue;
            };
            let block = self.table.block(at);
            if !block.expired(now) && self.all_fields_expired(block, now) {
                spent.0 += 1;
                spent.1 += usize::from(block.expiry().is_some());
            }
        }
        spent
    }

    /// Take out the block in slot `at`, which has expired.
    fn remove_expired_at(&mut self, at: usize) {
        let was_blessed = self.cow_active && self.is_blessed(self.table.block(at).key());
        let (block, was_emitted) = self.remove_at_tracked(at);
        self.note_expired(block.key());
        if self.cow_active && !was_emitted {
            let _ = self.cow_take_replaced_block(block, was_blessed);
        }
    }

    /// Note that `key` was removed because it had expired.
    fn note_expired(&mut self, key: &[u8]) {
        self.tally.expired_keys += 1;
        self.touch(key);
        self.signal(key);
        if self.journaled {
            self.expired.push((self.open, Bytes::copy_from_slice(key)));
        }
    }

    /// Note that `key` was removed by `maxmemory` eviction.
    ///
    /// Like `note_expired`, this records the deletion in `self.expired` (without
    /// setting `self.changed`) so the WAL logs `[SELECT db,] DEL key` on this
    /// shard's lane before the triggering command's own record is logged.
    fn note_evicted(&mut self, key: &[u8]) {
        self.tally.evicted_keys += 1;
        self.touch(key);
        self.signal(key);
        if self.journaled {
            self.expired.push((self.open, Bytes::copy_from_slice(key)));
        }
    }

    /// Take the block in slot `at` out, keeping `expiries`, memory accounting,
    /// and any active snapshot scan cursor in step.
    fn remove_at(&mut self, at: usize) -> Block {
        self.remove_at_tracked(at).0
    }

    fn remove_at_tracked(&mut self, at: usize) -> (Block, bool) {
        self.reconcile_dirty_boxed();
        let (block, was_emitted) = self.table_remove(at);
        self.sub_memory(block.mem_bytes());
        self.expiries.replace(expiry_entry(&block), None);
        if !self.fields.is_empty() {
            self.fields.file(block.key(), None);
        }
        if !self.blessed.is_empty() {
            self.blessed.remove(block.key());
        }
        (block, was_emitted)
    }

    /// Replace the block in slot `at` with `f` of it (same key), keeping
    /// `expiries`, `slot_index` and memory accounting in step.
    fn rebuild(&mut self, at: usize, f: impl FnOnce(Block) -> Block) {
        self.reconcile_dirty_boxed();
        let old_block = self.table.block(at);
        let old = expiry_entry(old_block);
        let old_addr = old_block.addr();
        let old_mem = old_block.mem_bytes();
        self.table.map_block(at, f);
        let new_block = self.table.block(at);
        let new_addr = new_block.addr();
        let new_mem = new_block.mem_bytes();
        if self.slot_index_active && old_addr != new_addr {
            let slot = crate::cluster::key_hash_slot(new_block.key());
            self.slot_index.remove(&(slot, old_addr));
            self.slot_index.insert((slot, new_addr));
        }
        self.expiries.replace(old, expiry_entry(new_block));
        self.adjust_memory(old_mem, new_mem);
    }

    /// Ensure the block in slot `at` holds a boxed [`Value`] (see
    /// [`Block::into_boxed`]).
    fn ensure_boxed(&mut self, at: usize) {
        if !self.table.block(at).is_boxed() {
            self.rebuild(at, Block::into_boxed);
        }
    }

    pub fn get(&mut self, key: &[u8], now: u64) -> Option<ValueRef<'_>> {
        let at = self.find_live(key, now);
        let at = self.looked_up(at)?;
        self.touch_lru(at);
        Some(self.table.block(at).value())
    }

    /// Look up `key` expecting a string, returning an inline slice for short
    /// strings or an O(1)-cloned [`Bytes`] for boxed strings. Returns `Err(())`
    /// if the live key holds a non-string value.
    #[inline]
    pub(crate) fn get_string_view(
        &mut self,
        key: &[u8],
        now: u64,
    ) -> Result<Option<StringView<'_>>, ()> {
        let at = self.find_live(key, now);
        let Some(at) = self.looked_up(at) else {
            return Ok(None);
        };
        self.touch_lru(at);
        self.table.block(at).string_or_bytes().map(Some)
    }

    /// Count a lookup as a hit or a miss for `INFO`, if the command this
    /// thread is running is one whose lookups count ([`count_lookups`]),
    /// and hand it back.
    #[inline]
    fn looked_up(&mut self, found: Option<usize>) -> Option<usize> {
        if COUNTING.get() {
            match found {
                Some(_) => self.tally.hits += 1,
                None => self.tally.misses += 1,
            }
        }
        found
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
        self.reconcile_dirty_boxed();
        let at = self.find_live(key, now)?;
        self.touch_lru(at);
        self.cow_before_mutate_slot(at);
        self.lend(key);
        self.ensure_boxed(at);
        self.dirty_boxed = Some(at);
        Some(
            self.table
                .block_mut(at)
                .value_mut()
                .expect("the block was just boxed"),
        )
    }

    pub fn contains(&mut self, key: &[u8], now: u64) -> bool {
        let at = self.find_live(key, now);
        self.looked_up(at).is_some()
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
            other => {
                let tracked = estimate_usage(key, other.view(), expires_at.is_some());
                self.store(key, Payload::Boxed(Box::new(other), tracked), expires_at)
            }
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
            let tracked = estimate_usage(key, value.view(), expires_at.is_some());
            self.store(key, Payload::Boxed(Box::new(value), tracked), expires_at);
        }
    }

    /// Store a pre-allocated boxed [`Value`] under `key`, returning any
    /// replaced [`Block`] so the caller may drop it outside the shard lock.
    pub(crate) fn set_boxed(
        &mut self,
        key: &[u8],
        value: Box<Value>,
        expires_at: Option<u64>,
    ) -> Replaced {
        let tracked = estimate_usage(key, value.view(), expires_at.is_some());
        Replaced(self.store_returning(key, Payload::Boxed(value, tracked), expires_at))
    }

    fn store(&mut self, key: &[u8], payload: Payload<'_>, expires_at: Option<u64>) {
        let _ = self.store_returning(key, payload, expires_at);
    }

    fn store_returning(
        &mut self,
        key: &[u8],
        payload: Payload<'_>,
        expires_at: Option<u64>,
    ) -> Option<Block> {
        self.reconcile_dirty_boxed();
        self.changed = true;
        self.touch(key);
        self.signal(key);
        let expires_at = representable(expires_at);
        // A hash that comes with field expiries, or a set with member
        // expiries (from `RENAME`, `COPY`, `RESTORE`, a snapshot, or for a
        // set `SUNIONSTORE` and its kin), is filed; whatever the key held is
        // not.
        let fielded = match &payload {
            Payload::Boxed(value, _) => value.view().soonest_part_expiry().is_some(),
            Payload::Inline(_) => false,
        };
        match self.locate(key) {
            (_, Some(at)) => {
                // A string replacing one of the same length is written over
                // it, saving an allocation. Memory size does not change.
                if let Payload::Inline(text) = payload {
                    if self.cow_active && self.table.block(at).can_overwrite_inline(text.len(), expires_at) {
                        self.cow_record_slot_clone(at);
                    }
                    let block = self.table.block_mut(at);
                    let old = expiry_entry(block);
                    if block.overwrite_inline(text, expires_at) {
                        let new = expiry_entry(block);
                        self.expiries.replace(old, new);
                        self.touch_lru(at);
                        return None;
                    }
                }
                let lru = self.next_lru_if_active();
                let block = Block::new(key, payload, expires_at, lru);
                let mut replaced = None;
                if self.cow_active && !self.cow_is_slot_emitted(at) {
                    let was_blessed = self.is_blessed(key);
                    let mut old_block = None;
                    self.rebuild(at, |old| {
                        old_block = Some(old);
                        block
                    });
                    if let Some(old) = old_block {
                        let _ = self.cow_take_replaced_block(old, was_blessed);
                    }
                    self.cow_mark_slot_emitted(at);
                } else {
                    self.rebuild(at, |old| {
                        replaced = Some(old);
                        block
                    });
                }
                if fielded || !self.fields.is_empty() {
                    self.refile(at);
                }
                replaced
            }
            (hash, None) => {
                self.cow_before_insert(key);
                let lru = self.next_lru_if_active();
                let block = Block::new(key, payload, expires_at, lru);
                let mem = block.mem_bytes();
                self.expiries.replace(None, expiry_entry(&block));
                let at = self.table_insert(hash, block);
                self.add_memory(mem);
                if fielded {
                    self.refile(at);
                }
                None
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
        self.reconcile_dirty_boxed();
        let (hash, found) = self.locate(key);
        let live = match found {
            // Expired: replace it as if it had been deleted.
            Some(at) if self.table.block(at).expired(now) => {
                self.remove_expired_at(at);
                None
            }
            // So is a hash whose last field has just expired.
            Some(at) if !self.fields.is_empty() && !self.settle_fields(at, now) => None,
            found => found,
        };
        let at = match live {
            Some(at) => {
                self.touch_lru(at);
                self.cow_before_mutate_slot(at);
                at
            }
            None => {
                self.cow_before_insert(key);
                let value = Box::new(make());
                let tracked = estimate_usage(key, value.view(), false);
                let lru = self.next_lru_if_active();
                let block = Block::new(key, Payload::Boxed(value, tracked), None, lru);
                self.add_memory(tracked);
                self.changed = true;
                self.touch(key);
                self.signal(key);
                self.table_insert(hash, block)
            }
        };
        self.lend(key);
        self.ensure_boxed(at);
        self.dirty_boxed = Some(at);
        self.table
            .block_mut(at)
            .value_mut()
            .expect("the block was just boxed")
    }

    /// Note that a value lent by [`Shard::get_mut`] or
    /// [`Shard::get_or_insert_with`] was changed. Every other method that
    /// changes a key notes it itself. Call it only for a real change: an
    /// unchanged key is not logged, and a failed command must not be.
    pub fn mark_changed(&mut self) {
        self.reconcile_dirty_boxed();
        self.changed = true;
        if !self.lent.is_empty() {
            self.touch_lent();
        }
    }

    /// Note that a value lent by [`Shard::get_mut`] or
    /// [`Shard::get_or_insert_with`] was changed in a way persistence must
    /// log but Redis does not count as a write to the key: what a stream
    /// keeps about its consumer groups, its counters and its settings. A
    /// connection watching the key hears nothing.
    pub fn mark_changed_unwatched(&mut self) {
        self.reconcile_dirty_boxed();
        self.changed = true;
        if !self.lent.is_empty() {
            self.lent.clear();
        }
    }

    /// Note that a value lent by [`Shard::get_mut`] or
    /// [`Shard::get_or_insert_with`] was written without being changed:
    /// `APPEND key ""`, or an `LTRIM` that keeps the whole list. There is
    /// nothing for persistence to log, but Redis counts such a command as a
    /// write to the key, so a connection watching the key must hear of it.
    pub fn mark_touched(&mut self) {
        if !self.lent.is_empty() {
            self.touch_lent();
        }
    }

    /// Delete `key` if it holds a collection with no elements left. Call this
    /// after removing elements, because an empty collection must not exist.
    /// Returns true if the key was deleted.
    pub fn remove_if_empty(&mut self, key: &[u8]) -> bool {
        let (_, found) = self.locate(key);
        match found {
            Some(at) if self.table.block(at).value().is_empty_collection() => {
                let was_blessed = self.cow_active && self.is_blessed(key);
                let (block, was_emitted) = self.remove_at_tracked(at);
                if self.cow_active && !was_emitted {
                    let _ = self.cow_take_replaced_block(block, was_blessed);
                }
                self.changed = true;
                self.touch(key);
                self.signal(key);
                true
            }
            _ => false,
        }
    }

    /// Remove a live key and return its value.
    pub fn remove(&mut self, key: &[u8], now: u64) -> Option<Value> {
        let (_, at) = self.locate(key);
        let at = at?;
        if !self.fields.is_empty()
            && !self.table.block(at).expired(now)
            && !self.settle_fields(at, now)
        {
            return None;
        }
        self.cow_before_mutate_slot(at);
        let block = self.remove_at(at);
        if block.expired(now) {
            self.note_expired(key);
            return None;
        }
        self.changed = true;
        self.touch(key);
        self.signal(key);
        Some(block.into_value())
    }

    /// Remove a live key. Returns whether there was one.
    pub fn delete(&mut self, key: &[u8], now: u64) -> bool {
        let (_, at) = self.locate(key);
        let Some(at) = at else {
            return false;
        };
        if !self.fields.is_empty()
            && !self.table.block(at).expired(now)
            && !self.settle_fields(at, now)
        {
            return false;
        }
        let was_blessed = self.cow_active && self.is_blessed(key);
        let (block, was_emitted) = self.remove_at_tracked(at);
        let expired = block.expired(now);
        if self.cow_active && !was_emitted {
            let _ = self.cow_take_replaced_block(block, was_blessed);
        }
        if expired {
            self.note_expired(key);
            return false;
        }
        self.changed = true;
        self.touch(key);
        self.signal(key);
        true
    }

    /// The expiry of a live key: `None` if the key is missing, `Some(None)`
    /// if it never expires, `Some(Some(t))` if it expires at `t`.
    pub fn expiry(&mut self, key: &[u8], now: u64) -> Option<Option<u64>> {
        let at = self.find_live(key, now);
        let at = self.looked_up(at)?;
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
        self.cow_before_mutate_slot(at);
        self.changed = true;
        self.touch(key);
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
        self.dirty_boxed = None;
        let cleared_mem = self.memory_bytes;
        self.sub_memory(cleared_mem);
        self.changed = true;
        if self.tracking.active {
            let cleared = self.tracking.clear();
            self.counters.tracking.sub_keys(cleared);
        }
        if !self.watched.is_empty() {
            self.touch_all_present();
        }
        if !self.waiting.is_empty() {
            self.signal_all();
        }
        if self.cow_active {
            self.cow_freeze_open_db_take(cleared_mem);
        }
        self.table.clear();
        self.expiries.clear();
        self.fields.clear();
        self.slot_index = Packed::new();
        self.blessed.clear();
    }

    /// Reap `key` if it has expired (or lost every expiring subkey) by `now`,
    /// before overwriting it with [`Shard::set`] or [`Shard::set_string`].
    pub fn settle_expired(&mut self, key: &[u8], now: u64) {
        let _ = self.find_live(key, now);
    }

    /// Whether `key` in the open database carries `NO-EVICT` (without
    /// checking expiry: for snapshots, and for callers that just checked).
    pub fn is_blessed(&self, key: &[u8]) -> bool {
        !self.blessed.is_empty() && self.blessed.contains(key)
    }

    /// Whether a live `key` carries `NO-EVICT`, or `None` if it is missing
    /// (having been reaped first if expired).
    pub fn is_live_blessed(&mut self, key: &[u8], now: u64) -> Option<bool> {
        self.find_live(key, now)?;
        Some(self.is_blessed(key))
    }

    /// Set or clear `NO-EVICT` on a live `key` (`BLESS SET` / `BLESS CLEAR`).
    /// Returns `None` if `key` is missing or expired, or `Some(changed)`
    /// (`true` when the flag changed, marking the shard changed for the
    /// journal).
    pub fn set_blessed(&mut self, key: &[u8], blessed: bool, now: u64) -> Option<bool> {
        let at = self.find_live(key, now)?;
        let changed = if blessed {
            if self.blessed.contains(key) {
                false
            } else {
                self.cow_before_mutate_slot(at);
                self.blessed.insert(Bytes::copy_from_slice(key))
            }
        } else if !self.blessed.is_empty() && self.blessed.contains(key) {
            self.cow_before_mutate_slot(at);
            self.blessed.remove(key)
        } else {
            false
        };
        if changed {
            self.changed = true;
        }
        Some(changed)
    }

    /// Set `key`'s `NO-EVICT` flag to `blessed` on an entry just stored
    /// (`RENAME`, `RENAMENX`, `COPY`, `MOVE`).
    pub fn set_blessed_raw(&mut self, key: &[u8], blessed: bool) {
        if self.cow_active {
            if let (_, Some(at)) = self.locate(key) {
                self.cow_record_slot_clone(at);
            }
        }
        if blessed {
            debug_assert!(self.locate(key).1.is_some());
            if !self.blessed.contains(key) {
                self.blessed.insert(Bytes::copy_from_slice(key));
            }
        } else if !self.blessed.is_empty() {
            self.blessed.remove(key);
        }
    }

    /// Mark an existing key (expired or not) as carrying `NO-EVICT` when
    /// loading a snapshot. Returns false if `key` is not in the table.
    pub fn bless_loaded(&mut self, key: &[u8]) -> bool {
        if self.locate(key).1.is_none() {
            return false;
        }
        if !self.blessed.contains(key) {
            self.blessed.insert(Bytes::copy_from_slice(key));
        }
        true
    }

    /// Reclaim up to `limit` expired keys and expired fields of hashes, of
    /// every database. Returns how many were removed.
    pub fn sweep(&mut self, now: u64, limit: usize) -> usize {
        let mut garbage = Vec::new();
        self.sweep_all_into(now, limit, &mut garbage)
    }

    /// [`Shard::sweep_into`] for every database, the open one first, up to
    /// `limit` together.
    fn sweep_all_into(&mut self, now: u64, limit: usize, garbage: &mut Vec<Block>) -> usize {
        if !self.has_parked() {
            return self.sweep_into(now, limit, garbage);
        }
        let mut removed = 0;
        self.each_database(|_, shard| {
            if removed < limit {
                removed += shard.sweep_into(now, limit - removed, garbage);
            }
        });
        removed
    }

    /// Like [`Shard::sweep`], for the open database alone, and moves the
    /// removed entries into `garbage` so the caller can free them after
    /// releasing the lock.
    fn sweep_into(&mut self, now: u64, limit: usize, garbage: &mut Vec<Block>) -> usize {
        self.reconcile_dirty_boxed();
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
                let (block, was_emitted) = self.table_remove(at);
                self.sub_memory(block.mem_bytes());
                if !self.fields.is_empty() {
                    self.fields.file(block.key(), None);
                }
                let was_blessed = !self.blessed.is_empty() && self.blessed.remove(block.key());
                self.note_expired(block.key());
                if self.cow_active && !was_emitted {
                    if let Some(block) = self.cow_take_replaced_block(block, was_blessed) {
                        garbage.push(block);
                    }
                } else {
                    garbage.push(block);
                }
            }
            removed += 1;
        }
        while removed < limit {
            let Some(key) = self.fields.due(now).next().cloned() else {
                break;
            };
            let (_, at) = self.locate(&key);
            let reaped = match at {
                Some(at) => self.reap_fields(at, now, limit - removed).0,
                None => 0,
            };
            if reaped == 0 {
                // Filed under a time none of its fields has any more: it
                // goes where it belongs, which is past `now` or nowhere.
                match at {
                    Some(at) => self.refile(at),
                    None => self.fields.file(&key, None),
                }
            }
            removed += reaped.max(1);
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

    /// The keys removed because they had expired since this was last called,
    /// each with its database (collected only while [`Hooks`] are
    /// installed).
    pub fn take_expired(&mut self) -> Vec<(u32, Bytes)> {
        std::mem::take(&mut self.expired)
    }

    /// The fields taken out of their hashes, and the members out of their
    /// sets, because they had expired since this was last called (collected
    /// only while [`Hooks`] are installed).
    pub fn take_expired_fields(&mut self) -> Vec<Reaped> {
        std::mem::take(&mut self.expired_fields)
    }

    /// Whether the [`Hooks`] have anything to hear about.
    fn needs_unlock_hook(&self) -> bool {
        self.changed || !self.expired.is_empty() || !self.expired_fields.is_empty()
    }

    /// Enable or disable per-shard change/expiry tracking for hooks.
    pub(crate) fn set_journaled(&mut self, enabled: bool) {
        self.journaled = enabled;
        if enabled {
            self.changed = false;
            self.expired.clear();
            self.expired_fields.clear();
        }
    }

    // ---- watched keys ------------------------------------------------------
    //
    // `WATCH` needs to know whether one key was touched, which `changed`
    // (one flag for the shard) cannot say. So a watched key has a version
    // here, and everything that changes a key moves the version on:
    //
    // * the setters and removers themselves (`store`, `remove`, `delete`,
    //   `remove_if_empty`, `set_expiry`, `clear`, and every removal of an
    //   expired key, through `note_expired`);
    // * for a value lent by `get_mut`/`get_or_insert_with`, the caller's
    //   `mark_changed`, exactly as for the journal: the lend notes the key
    //   in `lent`, and `mark_changed` touches what was lent. A lend that is
    //   not followed by `mark_changed` under the same lock changed nothing.
    //
    // With no key watched on the shard, each of these costs one `is_empty`.

    /// Note that `key` changed, if anyone watches it.
    #[inline]
    fn touch(&mut self, key: &[u8]) {
        if !self.watched.is_empty() {
            self.touch_watched(key);
        }
        if self.tracking.active && self.tracking.touched(key) {
            self.counters.tracking.sub_keys(1);
        }
    }

    #[cold]
    fn touch_watched(&mut self, key: &[u8]) {
        if let Some(watched) = self.watched.get_mut(key) {
            watched.version = watched.version.wrapping_add(1);
        }
    }

    /// Note that the value of `key` is being lent for changing in place.
    #[inline]
    fn lend(&mut self, key: &[u8]) {
        if !self.watched.is_empty() || self.tracking.active {
            self.note_lent(key);
        }
    }

    #[cold]
    fn note_lent(&mut self, key: &[u8]) {
        if (self.watched.contains_key(key) || self.tracking.cares(key))
            && !self.lent.iter().any(|lent| &**lent == key)
        {
            self.lent.push(key.into());
        }
    }

    /// [`Shard::mark_changed`] for the watchers: every value lent since the
    /// last call may be the one that changed.
    #[cold]
    fn touch_lent(&mut self) {
        for key in std::mem::take(&mut self.lent) {
            self.touch_watched(&key);
            if self.tracking.active && self.tracking.touched(&key) {
                self.counters.tracking.sub_keys(1);
            }
        }
    }

    /// [`Shard::clear`] for the watchers: every watched key that exists is
    /// about to go. (One that does not exist stays as it was: emptying an
    /// empty place changes nothing.)
    #[cold]
    fn touch_all_present(&mut self) {
        let Shard { watched, table, hasher, .. } = self;
        for (key, watched) in watched.iter_mut() {
            if table.find(table_hash(hasher.hash_one(key)), key).is_some() {
                watched.version = watched.version.wrapping_add(1);
            }
        }
    }

    /// The lock on this shard is being released: reconcile any lent boxed
    /// value whose size changed, and clear lends not followed by
    /// [`Shard::mark_changed`].
    #[inline]
    fn end_hold(&mut self) {
        self.reconcile_dirty_boxed();
        if !self.lent.is_empty() {
            self.lent.clear();
        }
    }

    /// Start watching `key` for one more watcher and return its version, to
    /// be handed back to [`Shard::watch_touched`] and, once,
    /// [`Shard::unwatch`]. A key that has already expired is removed first,
    /// so that its removal later does not count as a change: to the watcher
    /// it never existed.
    fn watch(&mut self, key: &[u8], now: u64) -> u64 {
        self.find_live(key, now);
        if let Some(watched) = self.watched.get_mut(key) {
            watched.watchers += 1;
            return watched.version;
        }
        // Not a version any earlier watch of this key was given, so a
        // watcher that outlived its entry (there is none) could not match.
        self.watch_epoch = self.watch_epoch.wrapping_add(1 << 32);
        let version = self.watch_epoch;
        self.watched.insert(key.into(), Watched { version, watchers: 1 });
        version
    }

    /// Whether `key` was touched since [`Shard::watch`] returned `version`:
    /// set, changed in place, given another expiry, deleted, or expired
    /// (whether or not it has been removed yet), or, for a hash or a set,
    /// lost a field or a member to its expiry.
    pub fn watch_touched(&self, key: &[u8], version: u64, now: u64) -> bool {
        if self.watched.get(key).is_none_or(|watched| watched.version != version) {
            return true;
        }
        let (_, at) = self.locate(key);
        at.is_some_and(|at| {
            let block = self.table.block(at);
            block.expired(now) || (!self.fields.is_empty() && block.value().has_expired_part(now))
        })
    }

    /// Stop watching `key` for one watcher.
    fn unwatch(&mut self, key: &[u8]) {
        if let Some(watched) = self.watched.get_mut(key) {
            watched.watchers -= 1;
            if watched.watchers == 0 {
                self.watched.remove(key);
                self.lent.retain(|lent| &**lent != key);
            }
        }
    }

    /// Number of keys watched on this shard.
    pub fn watched_len(&self) -> usize {
        self.watched.len()
    }

    // ---- blocked connections -----------------------------------------------
    //
    // A connection that waits for a key (`BLPOP`, `XREAD BLOCK`, ...) is a
    // [`Waiter`] listed here under each key it waits for. It is served by
    // whoever gives the key something to serve it with, once that command
    // has let go of its locks (see `crate::blocking`); all a shard does is
    // keep the lists and say which keys are worth a look:
    //
    // * a key that is set, created or removed says so itself, in the
    //   methods that do it (the same ones that tell the watchers, except a
    //   change of expiry);
    // * a command that adds to a value it borrowed (`RPUSH` to a list that
    //   exists, `XADD`) calls [`Shard::signal`].
    //
    // With nobody blocked on the shard, each of these costs one `is_empty`.

    /// Note that `key` may now have something for those blocked on it.
    #[inline]
    pub fn signal(&mut self, key: &[u8]) {
        if !self.waiting.is_empty() {
            self.signal_waited(key);
        }
    }

    #[cold]
    fn signal_waited(&mut self, key: &[u8]) {
        if self.waiting.contains_key(key) {
            let ready = (self.open, Bytes::copy_from_slice(key));
            READY.with(|list| list.borrow_mut().push_back(ready));
        }
    }

    /// [`Shard::clear`] for the blocked: every key waited for is gone.
    #[cold]
    fn signal_all(&mut self) {
        READY.with(|ready| {
            let mut ready = ready.borrow_mut();
            ready.extend(self.waiting.keys().map(|key| (self.open, Bytes::copy_from_slice(key))));
        });
    }

    /// Put `waiter` at the end of those blocked on `key`.
    pub(crate) fn wait(&mut self, key: &[u8], waiter: &Arc<Waiter>) {
        let queue = self.waiting.entry(key.into()).or_default();
        queue.anyway += usize::from(waiter.tried_anyway());
        queue.waiters.push_back(Arc::clone(waiter));
    }

    /// Take `waiter` out of those blocked on `key`.
    pub(crate) fn stop_waiting(&mut self, key: &[u8], waiter: &Arc<Waiter>) {
        let Some(queue) = self.waiting.get_mut(key) else {
            return;
        };
        let Some(at) = queue.waiters.iter().position(|other| Arc::ptr_eq(other, waiter)) else {
            return;
        };
        queue.waiters.remove(at);
        queue.anyway -= usize::from(waiter.tried_anyway());
        if queue.waiters.is_empty() {
            self.waiting.remove(key);
        }
    }

    /// The first of those blocked on `key` that `pick` accepts. With
    /// `nothing`, the key holds nothing anyone waits for, and only those
    /// tried anyway are looked at: one comparison when there are none,
    /// however long the queue.
    pub(crate) fn first_waiter(
        &self,
        key: &[u8],
        nothing: bool,
        mut pick: impl FnMut(&Arc<Waiter>) -> bool,
    ) -> Option<Arc<Waiter>> {
        let queue = self.waiting.get(key)?;
        if nothing && queue.anyway == 0 {
            return None;
        }
        queue.waiters.iter().find(|waiter| pick(waiter)).cloned()
    }

    /// Like [`Shard::iter_live`], with each key's table hash.
    fn iter_live_hashed(&self, now: u64) -> impl Iterator<Item = (u32, &[u8], ValueRef<'_>)> {
        self.table
            .iter()
            .filter(move |(_, block)| !block.expired(now) && !self.all_fields_expired(block, now))
            .map(|(hash, block)| (hash, block.key(), block.value()))
    }

    /// Number of keys whose expiry time has been reached but which have not
    /// been reclaimed yet.
    fn expired_len(&self, now: u64) -> usize {
        self.expiries.expired_len(now)
    }

    /// Number of live keys (unlike [`Shard::len`], expired keys do not count).
    pub fn live_len(&self, now: u64) -> usize {
        self.table.len() - self.expired_len(now) - self.spent_hashes(now).0
    }

    /// Number of live keys that have an expiry.
    pub fn expiring_len(&self, now: u64) -> usize {
        self.expiries.len() - self.expired_len(now) - self.spent_hashes(now).1
    }

    /// Number of hashes that have a field with an expiry and of sets that
    /// have a member with one (but for those whose every field or member
    /// has expired by `now`).
    pub fn field_expiring_len(&self, now: u64) -> usize {
        self.fields.filed.len() - self.spent_hashes(now).0
    }

    /// How long the keys of the open database whose expiry has not been
    /// reached by `now` have left, in milliseconds and added up, and how
    /// many they are.
    pub fn remaining_ttl(&self, now: u64) -> (u128, usize) {
        self.expiries.remaining(now)
    }

    /// What this shard has counted for `INFO`.
    pub fn tally(&self) -> Tally {
        self.tally
    }

    // ---- eviction sampling -------------------------------------------------

    /// Look up a block in `self.table` by its `BlockAddr` from `self.expiries`.
    fn block_at_addr(&self, addr: BlockAddr) -> Option<&Block> {
        // SAFETY: every address in `self.expiries` names a live block in
        // `self.table`, and the shard lock is held.
        let hash = table_hash(self.hasher.hash_one(unsafe { addr.key() }));
        self.table.find_addr(hash, addr).map(|at| self.table.block(at))
    }

    /// Sample up to `want` distinct evictable keys from the currently open
    /// database according to `policy` at time `now`. Returns
    /// `(best_key_and_score, eligible_inspected, saw_expired)`.
    ///
    /// Never selects a blessed (`NO-EVICT`) key or an expired key; for
    /// volatile policies, never selects a key without an expiry.
    fn sample_evictable_open(
        &self,
        policy: EvictionPolicy,
        now: u64,
        clock: u32,
        want: usize,
    ) -> (Option<(Bytes, u64)>, usize, bool) {
        let want = want.max(1);
        let mut saw_expired = false;
        let is_eligible = |block: &Block, saw_expired: &mut bool| -> bool {
            if block.expired(now) || self.all_fields_expired(block, now) {
                *saw_expired = true;
                return false;
            }
            !self.is_blessed(block.key())
        };
        let score_of = |block: &Block| -> u64 {
            match policy {
                EvictionPolicy::AllKeysLru | EvictionPolicy::VolatileLru => {
                    u64::from(clock.wrapping_sub(block.lru()))
                }
                EvictionPolicy::VolatileTtl => u64::MAX - block.expiry().unwrap_or(u64::MAX),
                _ => 0,
            }
        };

        if policy == EvictionPolicy::VolatileTtl {
            if self.expiries.is_empty() {
                return (None, 0, false);
            }
            let mut pairs = self.expiries.pairs.iter().peekable();
            let mut buckets = self.expiries.buckets.iter().peekable();
            loop {
                let next_pair = pairs.peek().map(|&(at, _)| at);
                let next_bucket = buckets.peek().map(|(&at, _)| at);
                match (next_pair, next_bucket) {
                    (Some(p_at), Some(b_at)) if p_at <= b_at => {
                        let (at, addr) = pairs.next().expect("peeked");
                        if at <= now {
                            saw_expired = true;
                            continue;
                        }
                        if let Some(block) = self.block_at_addr(addr) {
                            if is_eligible(block, &mut saw_expired) {
                                return (
                                    Some((Bytes::copy_from_slice(block.key()), u64::MAX - at)),
                                    1,
                                    saw_expired,
                                );
                            }
                        }
                    }
                    (Some(_), None) => {
                        let (at, addr) = pairs.next().expect("peeked");
                        if at <= now {
                            saw_expired = true;
                            continue;
                        }
                        if let Some(block) = self.block_at_addr(addr) {
                            if is_eligible(block, &mut saw_expired) {
                                return (
                                    Some((Bytes::copy_from_slice(block.key()), u64::MAX - at)),
                                    1,
                                    saw_expired,
                                );
                            }
                        }
                    }
                    (_, Some(b_at)) => {
                        let (&at, bucket) = buckets.next().expect("peeked");
                        if b_at <= now {
                            saw_expired = true;
                            continue;
                        }
                        for addr in bucket.iter() {
                            if let Some(block) = self.block_at_addr(addr) {
                                if is_eligible(block, &mut saw_expired) {
                                    return (
                                        Some((Bytes::copy_from_slice(block.key()), u64::MAX - at)),
                                        1,
                                        saw_expired,
                                    );
                                }
                            }
                        }
                    }
                    (None, None) => return (None, 0, saw_expired),
                }
            }
        }

        if policy.is_volatile() {
            if self.expiries.is_empty() {
                return (None, 0, false);
            }
            let mut best: Option<(&[u8], u64)> = None;
            let mut sampled = 0usize;
            // Fast path: probe occupied slots from a random offset when
            // volatile keys are dense.
            let slots = self.table.slots();
            if slots > 0 && self.expiries.len() * 4 >= self.table.len() {
                let start = (evict_rand() as usize) % slots;
                let mut seen_occupied = 0usize;
                let probe_limit = want.saturating_mul(8).max(8);
                for step in 0..slots {
                    if let Some(block) = self.table.slot((start + step) % slots) {
                        if block.expiry().is_some() && is_eligible(block, &mut saw_expired) {
                            let score = score_of(block);
                            if best.is_none_or(|(_, best_score)| score > best_score) {
                                best = Some((block.key(), score));
                            }
                            sampled += 1;
                            if sampled >= want {
                                return (
                                    best.map(|(k, s)| (Bytes::copy_from_slice(k), s)),
                                    sampled,
                                    saw_expired,
                                );
                            }
                        }
                        seen_occupied += 1;
                        if seen_occupied >= probe_limit {
                            break;
                        }
                    }
                }
                if best.is_some() {
                    return (
                        best.map(|(k, s)| (Bytes::copy_from_slice(k), s)),
                        sampled,
                        saw_expired,
                    );
                }
            }
            // Fallback for sparse volatile keys: sample directly from `expiries`.
            let pair_len = self.expiries.pairs.len();
            if pair_len > 0 {
                let skip = (evict_rand() as usize) % pair_len.min(64);
                for (at, addr) in self
                    .expiries
                    .pairs
                    .iter()
                    .skip(skip)
                    .chain(self.expiries.pairs.iter().take(skip))
                {
                    if at <= now {
                        saw_expired = true;
                        continue;
                    }
                    if let Some(block) = self.block_at_addr(addr) {
                        if is_eligible(block, &mut saw_expired) {
                            let score = score_of(block);
                            if best.is_none_or(|(_, best_score)| score > best_score) {
                                best = Some((block.key(), score));
                            }
                            sampled += 1;
                            if sampled >= want {
                                return (
                                    best.map(|(k, s)| (Bytes::copy_from_slice(k), s)),
                                    sampled,
                                    saw_expired,
                                );
                            }
                        }
                    }
                }
            }
            let bucket_count = self.expiries.buckets.len();
            if bucket_count > 0 {
                let skip = (evict_rand() as usize) % bucket_count;
                for (&at, bucket) in self
                    .expiries
                    .buckets
                    .iter()
                    .skip(skip)
                    .chain(self.expiries.buckets.iter().take(skip))
                {
                    if at <= now {
                        saw_expired = true;
                        continue;
                    }
                    for addr in bucket.iter() {
                        if let Some(block) = self.block_at_addr(addr) {
                            if is_eligible(block, &mut saw_expired) {
                                let score = score_of(block);
                                if best.is_none_or(|(_, best_score)| score > best_score) {
                                    best = Some((block.key(), score));
                                }
                                sampled += 1;
                                if sampled >= want {
                                    return (
                                        best.map(|(k, s)| (Bytes::copy_from_slice(k), s)),
                                        sampled,
                                        saw_expired,
                                    );
                                }
                            }
                        }
                    }
                }
            }
            return (
                best.map(|(k, s)| (Bytes::copy_from_slice(k), s)),
                sampled,
                saw_expired,
            );
        }

        // All-keys policies (`AllKeysLru`, `AllKeysRandom`).
        let slots = self.table.slots();
        if slots == 0 {
            return (None, 0, false);
        }
        let start = (evict_rand() as usize) % slots;
        let mut best: Option<(&[u8], u64)> = None;
        let mut sampled = 0usize;
        for step in 0..slots {
            if let Some(block) = self.table.slot((start + step) % slots) {
                if is_eligible(block, &mut saw_expired) {
                    let score = score_of(block);
                    if best.is_none_or(|(_, best_score)| score > best_score) {
                        best = Some((block.key(), score));
                    }
                    sampled += 1;
                    if sampled >= want {
                        break;
                    }
                }
            }
        }
        (
            best.map(|(k, s)| (Bytes::copy_from_slice(k), s)),
            sampled,
            saw_expired,
        )
    }

    /// Sample up to `want` distinct evictable keys across every database
    /// stored in this shard.
    fn sample_evictable(
        &mut self,
        policy: EvictionPolicy,
        now: u64,
        clock: u32,
        want: usize,
    ) -> (Option<(u32, Bytes, u64)>, usize, bool) {
        if !self.has_parked() {
            let db = self.open;
            let (found, count, saw_expired) = self.sample_evictable_open(policy, now, clock, want);
            return (found.map(|(k, s)| (db, k, s)), count, saw_expired);
        }
        let mut best: Option<(u32, Bytes, u64)> = None;
        let mut total_sampled = 0usize;
        let mut saw_expired = false;
        self.each_database(|db, shard| {
            let remaining = want.saturating_sub(total_sampled);
            if remaining == 0 && !policy.is_random() && policy != EvictionPolicy::VolatileTtl {
                return;
            }
            let db_want = if policy.is_random() || policy == EvictionPolicy::VolatileTtl {
                1
            } else {
                remaining.max(1)
            };
            let (found, count, exp) = shard.sample_evictable_open(policy, now, clock, db_want);
            saw_expired |= exp;
            total_sampled += count;
            if let Some((key, score)) = found {
                let take = match &best {
                    None => true,
                    Some((_, _, best_score)) => {
                        if policy.is_random() {
                            evict_rand() & 1 == 0
                        } else {
                            score > *best_score
                        }
                    }
                };
                if take {
                    best = Some((db, key, score));
                }
            }
        });
        (best, total_sampled, saw_expired)
    }

    /// Evict `key` in the open database if it is still live and eligible
    /// under `policy`. Returns the outcome and the removed block (to drop
    /// after releasing the shard lock).
    fn evict_key(
        &mut self,
        key: &[u8],
        policy: EvictionPolicy,
        now: u64,
    ) -> (EvictOutcome, Option<Block>) {
        let (_, Some(at)) = self.locate(key) else {
            return (EvictOutcome::Retry, None);
        };
        if self.table.block(at).expired(now) {
            self.remove_expired_at(at);
            return (EvictOutcome::Evicted, None);
        }
        if !self.fields.is_empty() && !self.settle_fields(at, now) {
            return (EvictOutcome::Evicted, None);
        }
        if self.is_blessed(key) {
            return (EvictOutcome::Retry, None);
        }
        if policy.is_volatile() && self.table.block(at).expiry().is_none() {
            return (EvictOutcome::Retry, None);
        }
        let was_blessed = self.cow_active && self.is_blessed(self.table.block(at).key());
        let (block, was_emitted) = self.remove_at_tracked(at);
        self.note_evicted(block.key());
        let returned = if self.cow_active && !was_emitted {
            self.cow_take_replaced_block(block, was_blessed)
        } else {
            Some(block)
        };
        (EvictOutcome::Evicted, returned)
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

/// How long a lock that a script may be holding is waited for before the
/// waiting thread tells its runtime that it is stuck: see [`patiently`].
const PATIENCE: Duration = Duration::from_millis(50);

/// Lock `mutex`, a shard or anything else that a script may be holding for
/// as long as it runs (see `crate::scripting`).
///
/// A connection's thread that waits for a lock keeps its runtime's worker
/// from running anything else, and a script can run for seconds; were every
/// worker to wait for it, nobody would be left to read the `SCRIPT KILL`
/// that ends it. So a wait that turns out long is declared to the runtime
/// (`block_in_place`), which hands the worker's other connections to
/// another thread. Uncontended this is one attempt, as locking always is.
#[inline]
pub(crate) fn patiently<T>(mutex: &Mutex<T>) -> MutexGuard<'_, T> {
    match mutex.try_lock() {
        Some(guard) => guard,
        None => wait_for(mutex),
    }
}

#[cold]
fn wait_for<T>(mutex: &Mutex<T>) -> MutexGuard<'_, T> {
    if let Some(guard) = mutex.try_lock_for(PATIENCE) {
        return guard;
    }
    let on_worker = tokio::runtime::Handle::try_current()
        .is_ok_and(|runtime| runtime.runtime_flavor() == tokio::runtime::RuntimeFlavor::MultiThread);
    if on_worker {
        tokio::task::block_in_place(|| mutex.lock())
    } else {
        mutex.lock()
    }
}

/// Callbacks a [`Store`] makes as shard locks are released, so that
/// persistence can log each change while the lock that ordered it is still
/// held (see `crate::journal`). Installed with [`Store::set_hooks`].
///
/// Only locks taken through [`Store::lock`], [`Store::lock_many`],
/// [`Store::lock_all`], [`Store::lock_shard`] and [`Store::sweep`] call them;
/// the read-only walks (`len`, `keys`, `key_counts`, `scan`) do not.
///
/// Invariant the journal relies on: every removal of a key *because it has
/// expired* (lazy expiry in any method, and the sweep) goes through
/// `Shard::note_expired`, every removal of a hash's field because the field
/// has expired goes through `Shard::reap_fields` (which also removes the
/// hash that loses its last field so), and every other change sets
/// `Shard::changed`.
pub trait Hooks: Send + Sync {
    /// The locks on `shards` are about to be released, and at least one of
    /// them was changed or had expired keys or fields removed (see
    /// [`Shard::take_changed`], [`Shard::take_expired`] and
    /// [`Shard::take_expired_fields`]). `indexes` are
    /// their shard numbers, in the same order.
    fn unlocking(&self, indexes: &[usize], shards: &mut [&mut Shard]);
}

/// The whole key space, as one database sees it.
///
/// The shards are shared by the stores of every database (see "Databases"
/// in the module documentation); `db` says which database a lock taken
/// through this store opens. [`Store::new`] makes database 0, and
/// [`Store::database`] the store of another database over the same shards.
pub struct Store {
    shards: Arc<[PaddedShard]>,
    hasher: Hasher,
    /// The database this store opens in every shard it locks.
    db: u32,
    hooks: Option<Arc<dyn Hooks>>,
    counters: Arc<Counters>,
}

/// Read-mostly `maxmemory` configuration, isolated on its own cache line so
/// hot-path checks when `maxmemory == 0` or under non-LRU policies never
/// suffer false sharing from writes to `used_memory` or `lru_clock`.
#[repr(align(128))]
#[derive(Default)]
struct MemoryConfig {
    /// Configured `maxmemory` in bytes (`0` = unlimited).
    maxmemory: AtomicU64,
    /// Configured `maxmemory-policy` (`EvictionPolicy as u8`).
    policy: AtomicU8,
    /// Whether the active `maxmemory-policy` uses LRU timestamps
    /// (`allkeys-lru` or `volatile-lru`). False under `noeviction` and
    /// non-LRU policies so `GET` and `SET` perform zero LRU clock updates.
    lru_active: AtomicBool,
    /// Whether installed [`Hooks`] are active (journal or replication).
    /// Checked on a read-mostly cache line so standalone servers pay zero
    /// hook dispatch overhead.
    hooks_active: AtomicBool,
    /// Whether this server is currently a replica (suppresses lazy expiry
    /// deletions on client reads and background sweeps).
    is_replica: AtomicBool,
}

/// Handle allowing [`crate::replication::Replication`] to toggle the store's
/// replica-mode flag directly without holding an `Arc<Engine>`.
#[derive(Clone)]
pub(crate) struct ReplicaFlag(Arc<Counters>);

impl ReplicaFlag {
    #[inline]
    pub(crate) fn set(&self, is_replica: bool) {
        self.0
            .mem_config
            .is_replica
            .store(is_replica, Ordering::Release);
    }
}

/// Approximate keyspace memory bytes across all shards and databases, isolated
/// on its own cache line so LRU clock ticks never false-share with
/// `used_memory` loads in `Engine::dispatch`.
#[repr(align(128))]
#[derive(Default)]
struct UsedMemory {
    bytes: AtomicI64,
}

/// Monotonic logical 32-bit LRU clock, isolated on its own cache line from
/// both `MemoryConfig` and `UsedMemory`.
#[repr(align(128))]
struct LruClock {
    tick: AtomicU32,
}

impl Default for LruClock {
    fn default() -> LruClock {
        LruClock {
            tick: AtomicU32::new(1),
        }
    }
}

/// What the stores of every database share besides the shards.
#[derive(Default)]
struct Counters {
    /// The shard the next [`Store::sweep`] starts from: where the last one
    /// ran out of time, so every shard gets its turn.
    sweep_start: AtomicUsize,
    /// How many [`Watch`]es are out. Raised before a shard is told of a
    /// watch and lowered only after it has been told the watch is over, so
    /// a shard with any watched key implies this is not zero; a lock of
    /// many shards reads this once instead of asking each shard.
    watches: AtomicUsize,
    /// How many connections are blocked on keys of this store. Raised
    /// before the shards are told of one and lowered after they have
    /// forgotten it, so a shard with anyone waiting implies this is not
    /// zero: a command that has just run reads this once to learn that it
    /// has nobody to serve.
    blocked: AtomicUsize,
    /// The connections that track keys: see [`crate::tracking`].
    tracking: crate::tracking::Table,
    mem_config: MemoryConfig,
    used_memory: UsedMemory,
    lru_clock: LruClock,
    /// Approximate bytes retained in per-shard snapshot COW overlays (the
    /// in-process equivalent of Linux fork-COW pages). Only touched while a
    /// snapshot is in progress, so zero hot-path overhead otherwise.
    cow_memory: AtomicU64,
    /// Whether the per-shard cluster slot index is enabled on this store.
    slot_index_enabled: AtomicBool,
    /// Serializes COW snapshot epochs on this store so background disk
    /// compaction (`Journal::snapshot`) and replication full-resync snapshots
    /// (`Replication::start_streaming_snapshot`) never overlap on per-shard
    /// `CowOverlay` state.
    snapshot_cow_lock: Mutex<()>,
}

impl Counters {
    #[inline]
    fn next_lru_tick(&self) -> u32 {
        self.lru_clock
            .tick
            .fetch_add(1, Ordering::Relaxed)
            .wrapping_add(1)
    }

    #[inline]
    fn lru_clock(&self) -> u32 {
        self.lru_clock.tick.load(Ordering::Relaxed)
    }
}

impl Store {
    /// A store with `shards` shards (at least one).
    pub fn new(shards: usize) -> Store {
        let shards = shards.max(1);
        let hasher = Hasher::random();
        let counters = Arc::new(Counters::default());
        Store {
            shards: (0..shards)
                .map(|_| PaddedShard(Mutex::new(Shard::with_hasher(hasher, Arc::clone(&counters)))))
                .collect(),
            hasher,
            db: 0,
            hooks: None,
            counters,
        }
    }

    /// The store of database `db` (below [`DATABASES`]) over the same
    /// shards: what a connection that has `SELECT`ed it is given.
    ///
    /// # Panics
    /// If there is no such database.
    pub fn database(&self, db: u32) -> Store {
        assert!((db as usize) < DATABASES, "there is no database {db}");
        Store {
            shards: Arc::clone(&self.shards),
            hasher: self.hasher,
            db,
            hooks: self.hooks.clone(),
            counters: Arc::clone(&self.counters),
        }
    }

    /// The database this store is the key space of.
    pub fn index(&self) -> u32 {
        self.db
    }

    /// Install `hooks`; from now on every change made under a lock taken
    /// through this store is reported to them. Any change made before is
    /// forgotten. Stores of other databases made from this one earlier do
    /// not report; make them again.
    pub fn set_hooks(&mut self, hooks: Arc<dyn Hooks>) {
        for shard in self.shards.iter() {
            let mut shard = shard.0.lock();
            shard.set_journaled(true);
        }
        self.counters.mem_config.hooks_active.store(true, Ordering::Release);
        self.hooks = Some(hooks);
    }

    /// Install `hooks` without activating them yet. Call [`Store::activate_hooks`]
    /// (or [`Store::set_hooks_active`] under `lock_all`) once a journal or
    /// replication stream needs notifications.
    pub(crate) fn set_lazy_hooks(&mut self, hooks: Arc<dyn Hooks>) {
        self.hooks = Some(hooks);
    }

    /// Serialize COW snapshot epochs on this store so disk compaction and
    /// replication full-resync snapshots never touch per-shard COW overlays
    /// concurrently.
    pub(crate) fn lock_snapshot_cow(&self) -> parking_lot::MutexGuard<'_, ()> {
        self.counters.snapshot_cow_lock.lock()
    }

    /// Whether the current thread currently holds shard locks inside a
    /// transaction/script [`Hold`].
    #[inline]
    pub(crate) fn is_holding(&self) -> bool {
        HOLDING.get()
    }

    /// Activate lazily installed hooks across all shards, discarding prior
    /// unrecorded changes.
    pub(crate) fn activate_hooks(&self) {
        let mut all = self.lock_all();
        for shard in all.shards_mut() {
            shard.set_journaled(true);
        }
        self.counters.mem_config.hooks_active.store(true, Ordering::Release);
    }

    /// Handle to toggle this store's replica-mode flag.
    pub(crate) fn replica_flag(&self) -> ReplicaFlag {
        ReplicaFlag(Arc::clone(&self.counters))
    }

    /// Toggle whether lazily installed hooks are dispatched. Callers enabling
    /// this must have already enabled `shard.set_journaled(true)` under `lock_all`.
    #[inline]
    pub(crate) fn set_hooks_active(&self, active: bool) {
        self.counters.mem_config.hooks_active.store(active, Ordering::Release);
    }

    /// Whether hooks are currently active.
    #[inline]
    pub(crate) fn hooks_active(&self) -> bool {
        self.counters.mem_config.hooks_active.load(Ordering::Relaxed)
    }

    /// Reference to the shared `hooks_active` flag so `journal::record_with`
    /// can check whether recording is active *after* a command acquires its
    /// shard lock, closing any race with the first replica's `PSYNC` cut.
    #[inline]
    pub(crate) fn hooks_active_flag(&self) -> &AtomicBool {
        &self.counters.mem_config.hooks_active
    }

    #[inline]
    fn hooks(&self) -> Option<&dyn Hooks> {
        if self.counters.mem_config.hooks_active.load(Ordering::Relaxed) {
            self.hooks.as_deref()
        } else {
            None
        }
    }

    /// What tells this key space from another: its shards, which the
    /// stores of all its databases share.
    fn identity(&self) -> *const PaddedShard {
        self.shards.as_ptr()
    }

    /// A store with [`SHARDS_PER_CORE`] shards per available CPU core (capped
    /// at 256 so full-store cuts stay bounded on high-core hosts).
    pub fn with_default_shards() -> Store {
        let cores = std::thread::available_parallelism().map_or(1, |n| n.get());
        Store::new((cores * SHARDS_PER_CORE).clamp(SHARDS_PER_CORE, 256))
    }

    pub fn shard_count(&self) -> usize {
        self.shards.len()
    }

    pub fn shard_index(&self, key: &[u8]) -> usize {
        self.index_of(self.hasher.hash_one(key))
    }

    /// Hash `key` once and return `(full_hash, shard_index)`.
    #[inline]
    pub(crate) fn hash_and_index(&self, key: &[u8]) -> (u64, usize) {
        let hash = self.hasher.hash_one(key);
        (hash, self.index_of(hash))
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
        if HOLDING.get() {
            if let Some(shard) = self.borrow_held(index) {
                let mut guard = ShardGuard::borrowed(shard, index);
                guard.open(self.db);
                return guard;
            }
        }
        let mut shard = patiently(&self.shards[index]);
        let hooks = self.hooks();
        shard.open(self.db);
        ShardGuard::owned(shard, &self.shards[index], index, hooks)
    }

    /// Lock shard number `index` to read it, without the [`Hooks`]
    /// callbacks (a read needs nothing done to a shard first, and leaves
    /// nothing to log). The caller must not change anything.
    fn read_shard(&self, index: usize) -> ShardGuard<'_> {
        if HOLDING.get() {
            if let Some(shard) = self.borrow_held(index) {
                let mut guard = ShardGuard::borrowed(shard, index);
                guard.open(self.db);
                return guard;
            }
        }
        let mut shard = patiently(&self.shards[index]);
        shard.open(self.db);
        ShardGuard::owned(shard, &self.shards[index], index, None)
    }

    /// Lock every shard that owns one of `keys`, for an atomic multi-key
    /// command. Never call this, or [`Store::lock`], while already holding a
    /// shard lock.
    pub fn lock_many<K: AsRef<[u8]>>(&self, keys: &[K]) -> Locked<'_> {
        if keys.len() <= 16 {
            let mut buf = [0usize; 16];
            for (slot, k) in buf.iter_mut().zip(keys.iter()) {
                *slot = self.shard_index(k.as_ref());
            }
            let slice = &mut buf[..keys.len()];
            slice.sort_unstable();
            let mut unique = 0usize;
            for i in 0..slice.len() {
                if unique == 0 || slice[i] != slice[unique - 1] {
                    slice[unique] = slice[i];
                    unique += 1;
                }
            }
            return self.lock_sorted_indexes(&slice[..unique]);
        }
        let mut indexes: Vec<usize> = keys.iter().map(|k| self.shard_index(k.as_ref())).collect();
        indexes.sort_unstable();
        indexes.dedup();
        self.lock_sorted_indexes(&indexes)
    }

    /// Lock shard number `index` for background snapshot capture, bypassing
    /// [`Hooks`] and unlocking fairly so waiting clients run next.
    pub(crate) fn with_shard_for_snapshot<R>(&self, index: usize, f: impl FnOnce(&mut Shard) -> R) -> R {
        let mut shard = self.shards[index].lock();
        let result = f(&mut shard);
        MutexGuard::unlock_fair(shard);
        result
    }

    /// Disarm copy-on-write snapshot overlays on shards `start_index..` (used
    /// for cleanup when a snapshot aborts early). Each overlay is dropped
    /// outside its shard lock.
    pub(crate) fn disarm_snapshot_cow(&self, start_index: usize) {
        for index in start_index..self.shards.len() {
            let overlay = {
                let mut shard = self.shards[index].lock();
                let overlay = shard.take_cow_overlay();
                MutexGuard::unlock_fair(shard);
                overlay
            };
            drop(overlay);
        }
    }

    /// Lock every shard, for commands that act on the whole key space.
    pub fn lock_all(&self) -> Locked<'_> {
        self.lock_indexes((0..self.shards.len()).collect())
    }

    /// Lock every shard to read them, without invoking unlock hooks (a read
    /// leaves nothing to log). The caller must not change anything.
    fn lock_all_to_read(&self) -> Locked<'_> {
        if HOLDING.get() {
            if let Some(locked) = self.borrow_held_many(0..self.shards.len()) {
                return locked;
            }
        }
        let mut locked = Locked::empty(self, true);
        for index in 0..self.shards.len() {
            locked.push_locked(index, patiently(&self.shards[index]));
        }
        locked
    }

    /// `indexes` must be ascending and free of duplicates.
    pub(crate) fn lock_sorted_indexes(&self, indexes: &[usize]) -> Locked<'_> {
        if HOLDING.get() {
            if let Some(locked) = self.borrow_held_many(indexes.iter().copied()) {
                return locked;
            }
        }
        let mut locked = Locked::empty(self, true);
        locked.shards.reserve_exact(indexes.len());
        for &index in indexes {
            locked.push_locked(index, patiently(&self.shards[index]));
        }
        locked
    }

    /// `indexes` must be ascending and free of duplicates.
    fn lock_indexes(&self, indexes: Vec<usize>) -> Locked<'_> {
        self.lock_sorted_indexes(&indexes)
    }

    // ---- what INFO reports ----------------------------------------------------

    /// What the shards have counted, added up (every database together).
    pub fn tally(&self) -> Tally {
        let mut total = Tally::default();
        let mut all = self.lock_all_to_read();
        for shard in all.shards_mut() {
            total.add(&shard.tally);
        }
        total
    }

    /// Start every shard's count again from nothing (`CONFIG RESETSTAT`).
    pub fn reset_tally(&self) {
        let mut all = self.lock_all_to_read();
        for shard in all.shards_mut() {
            shard.tally = Tally::default();
        }
    }

    /// How many connections are blocked on a key of this store (in any
    /// database).
    pub fn blocked(&self) -> usize {
        self.counters.blocked.load(Ordering::Relaxed)
    }

    // ---- maxmemory & eviction ----------------------------------------------

    /// Approximate keyspace memory bytes across every shard and database.
    #[inline]
    pub fn used_memory(&self) -> u64 {
        self.counters
            .used_memory
            .bytes
            .load(Ordering::Relaxed)
            .max(0) as u64
    }

    /// Approximate bytes currently retained in per-shard snapshot copy-on-write
    /// overlays (the in-process equivalent of Linux fork-COW dirty pages).
    /// Returns `0` when no snapshot is in progress.
    #[inline]
    pub fn cow_memory(&self) -> u64 {
        self.counters.cow_memory.load(Ordering::Relaxed)
    }

    /// Configured `maxmemory` in bytes (`0` = unlimited).
    #[inline]
    pub fn maxmemory(&self) -> u64 {
        self.counters.mem_config.maxmemory.load(Ordering::Relaxed)
    }

    /// Set `maxmemory` in bytes (`0` = unlimited).
    pub fn set_maxmemory(&self, bytes: u64) {
        self.counters
            .mem_config
            .maxmemory
            .store(bytes, Ordering::Relaxed);
    }

    /// Configured `maxmemory-policy`.
    #[inline]
    pub fn maxmemory_policy(&self) -> EvictionPolicy {
        EvictionPolicy::from_u8(self.counters.mem_config.policy.load(Ordering::Relaxed))
    }

    /// Set `maxmemory-policy`.
    pub fn set_maxmemory_policy(&self, policy: EvictionPolicy) {
        self.counters
            .mem_config
            .policy
            .store(policy as u8, Ordering::Relaxed);
        self.counters
            .mem_config
            .lru_active
            .store(policy.is_lru(), Ordering::Relaxed);
    }

    /// Whether `maxmemory` is enabled and current keyspace memory exceeds it.
    #[inline]
    pub fn over_maxmemory(&self) -> bool {
        let limit = self.maxmemory();
        limit != 0 && self.used_memory() > limit
    }

    /// Which shard indices this thread may safely lock for eviction or
    /// emergency expiry reaping. Outside a transaction/script hold, all shards
    /// are available; inside a hold on this store, only the held shards are
    /// touched so locking order is never violated.
    fn evictable_shards(&self) -> Option<Vec<usize>> {
        if !HOLDING.get() {
            return None;
        }
        HELD.with(|held| {
            let held = held.borrow();
            if std::ptr::eq(held.store, self.identity()) {
                Some(held.shards.iter().map(|shard| shard.index).collect())
            } else {
                None
            }
        })
    }

    /// Reap already-expired keys across allowed shards until `used_memory <=
    /// maxmemory` or no expired keys remain. Returns how many keys/subkeys
    /// were reaped.
    pub(crate) fn reap_expired_for_oom(&self, now: u64) -> usize {
        if self.counters.mem_config.is_replica.load(Ordering::Relaxed) {
            return 0;
        }
        let held = self.evictable_shards();
        let count = held.as_ref().map_or(self.shards.len(), Vec::len);
        let mut garbage = Vec::new();
        let mut total = 0;
        for pos in 0..count {
            if !self.over_maxmemory() {
                break;
            }
            let index = held.as_ref().map_or(pos, |list| list[pos]);
            let mut shard = self.lock_shard(index);
            let reaped = shard.sweep_all_into(now, 64, &mut garbage);
            drop(shard);
            garbage.clear();
            total += reaped;
        }
        total
    }

    /// Sample up to [`EVICTION_SAMPLES`] eligible keys across shards and evict
    /// the best candidate under `policy`.
    pub(crate) fn evict_one(&self, policy: EvictionPolicy, now: u64) -> EvictOutcome {
        let held = self.evictable_shards();
        let count = held.as_ref().map_or(self.shards.len(), Vec::len);
        if count == 0 {
            return EvictOutcome::NoneEligible;
        }
        let shard_at = |pos: usize| held.as_ref().map_or(pos, |list| list[pos]);
        let clock = self.counters.lru_clock();

        let start = (evict_rand() as usize) % count;
        let want_per_shard = if policy.is_random() || policy == EvictionPolicy::VolatileTtl {
            1
        } else {
            EVICTION_SAMPLES.div_ceil(count).max(1)
        };
        let mut best: Option<(usize, u32, Bytes, u64)> = None;
        let mut samples = 0usize;
        let mut saw_expired = false;

        for step in 0..count {
            let index = shard_at((start + step) % count);
            let remaining = EVICTION_SAMPLES.saturating_sub(samples).max(1);
            let (found, count_seen, exp) = {
                let mut shard = self.read_shard(index);
                let want = if policy.is_random() || policy == EvictionPolicy::VolatileTtl {
                    1
                } else if shard.len_of_all() <= remaining {
                    remaining
                } else {
                    want_per_shard.min(remaining)
                };
                shard.sample_evictable(policy, now, clock, want)
            };
            saw_expired |= exp;
            if let Some((db, key, score)) = found {
                samples += count_seen;
                if best.as_ref().is_none_or(|b| score > b.3) {
                    best = Some((index, db, key, score));
                }
                if policy.is_random() || samples >= EVICTION_SAMPLES {
                    break;
                }
            }
        }

        if let Some((index, db, key, _)) = best {
            let (outcome, removed_block) = {
                let mut shard = self.lock_shard(index);
                shard.in_database(db, |shard| shard.evict_key(&key, policy, now))
            };
            drop(removed_block);
            return outcome;
        }

        if saw_expired && self.reap_expired_for_oom(now) > 0 {
            return EvictOutcome::Evicted;
        }

        EvictOutcome::NoneEligible
    }

    /// What `INFO` says of each database, by index, as one point-in-time
    /// snapshot.
    pub fn keyspace(&self, now: u64) -> [Keyspace; DATABASES] {
        let mut spaces = [Keyspace::default(); DATABASES];
        let mut left = [0u128; DATABASES];
        let mut timed = [0usize; DATABASES];
        let mut all = self.lock_all_to_read();
        for shard in all.shards_mut() {
            shard.each_database(|db, shard| {
                let space = &mut spaces[db as usize];
                space.keys += shard.live_len(now);
                space.expires += shard.expiring_len(now);
                space.subexpiry += shard.field_expiring_len(now);
                let (sum, count) = shard.remaining_ttl(now);
                left[db as usize] += sum;
                timed[db as usize] += count;
            });
        }
        for (space, (left, timed)) in spaces.iter_mut().zip(left.into_iter().zip(timed)) {
            if timed > 0 {
                space.avg_ttl = u64::try_from(left / timed as u128).unwrap_or(u64::MAX);
            }
        }
        spaces
    }

    // ---- blocked connections ------------------------------------------------

    /// Whether any connection is blocked on a key of this store.
    #[inline]
    pub(crate) fn has_blocked(&self) -> bool {
        self.counters.blocked.load(Ordering::Relaxed) != 0
    }

    /// One more connection is about to be listed as blocked in the shards
    /// (`true`), or one has just been taken out of them.
    pub(crate) fn count_blocked(&self, more: bool) {
        if more {
            self.counters.blocked.fetch_add(1, Ordering::Relaxed);
        } else {
            self.counters.blocked.fetch_sub(1, Ordering::Relaxed);
        }
    }

    // ---- tracking ----------------------------------------------------------

    /// The tracking connections of this key space.
    #[inline]
    pub(crate) fn tracking(&self) -> &crate::tracking::Table {
        &self.counters.tracking
    }

    /// Configured `tracking-table-max-keys` (`0` = unlimited).
    #[inline]
    pub fn tracking_table_max_keys(&self) -> u64 {
        self.counters.tracking.max_keys()
    }

    /// Total distinct keys currently remembered for `CLIENT TRACKING` across
    /// all shards.
    #[inline]
    pub fn tracking_total_keys(&self) -> usize {
        self.counters.tracking.total_keys()
    }

    /// Update `tracking-table-max-keys` (`0` = unlimited). When the new cap
    /// is non-zero and lower than the current number of remembered keys,
    /// excess keys are evicted immediately and standard invalidations are
    /// sent to affected clients.
    pub fn set_tracking_table_max_keys(&self, max: u64) {
        self.counters.tracking.set_max_keys(max);
        if max > 0 {
            let max_usize = usize::try_from(max).unwrap_or(usize::MAX);
            if self.counters.tracking.total_keys() > max_usize {
                self.evict_tracking_keys(max, None);
            }
        }
    }

    /// Remember that the connection of `tracker` read `key` (in whichever
    /// database): see [`crate::tracking`]. Locks the key's shard, or uses
    /// it if this thread holds it. Enforces `tracking-table-max-keys` if
    /// inserting `key` exceeds the configured cap.
    pub(crate) fn remember(&self, key: &[u8], tracker: &Arc<crate::tracking::Tracker>) {
        let idx = self.shard_index(key);
        let needs_evict = {
            let mut shard = self.read_shard(idx);
            if !shard.tracking.remember(key, tracker) {
                return;
            }
            // Increment `total_keys` while holding the shard lock so no
            // concurrent `touched`/`clear`/`evict` can remove `key` and
            // subtract before this add is visible.
            let total = self.counters.tracking.add_key();
            let max = self.counters.tracking.max_keys();
            let max_usize = usize::try_from(max).unwrap_or(usize::MAX);
            if max == 0 || total <= max_usize {
                return;
            }
            let excess = total - max_usize;
            // Fast path: evict other keys from the shard we already hold.
            if shard.tracking.len() > 1 {
                let evicted = shard.tracking.evict_up_to(excess, Some(key));
                self.counters.tracking.sub_keys(evicted);
                if self.counters.tracking.total_keys() <= max_usize {
                    return;
                }
            }
            max
        };
        self.evict_tracking_keys(needs_evict, Some(key));
    }

    /// Evict remembered tracking keys across shards until `total_keys <= max`
    /// (when `max > 0`), preferring not to evict `avoid` on the first pass.
    #[cold]
    fn evict_tracking_keys(&self, max: u64, avoid: Option<&[u8]>) {
        if max == 0 {
            return;
        }
        let max_usize = usize::try_from(max).unwrap_or(usize::MAX);
        self.evict_tracking_pass(max_usize, avoid);
        if avoid.is_some() && self.counters.tracking.total_keys() > max_usize {
            self.evict_tracking_pass(max_usize, None);
        }
    }

    fn evict_tracking_pass(&self, max: usize, avoid: Option<&[u8]>) {
        let n = self.shards.len();
        let start = self.counters.tracking.next_evict_shard(n);
        if HOLDING.get() {
            // While holding a transaction/script shard lock set, never block
            // on unheld shard mutexes (which could invert lock ordering).
            // First evict from any unborrowed shards already in this thread's
            // hold, then try_lock remaining shards without blocking.
            let held_indices: Vec<usize> = HELD.with(|held| {
                let held = held.borrow();
                if !std::ptr::eq(held.store, self.identity()) {
                    return Vec::new();
                }
                held.shards
                    .iter()
                    .filter(|s| !s.borrowed)
                    .map(|s| s.index)
                    .collect()
            });
            for idx in held_indices {
                let total = self.counters.tracking.total_keys();
                if total <= max {
                    return;
                }
                let mut shard = self.read_shard(idx);
                if shard.tracking.len() > 0 {
                    let evicted = shard.tracking.evict_up_to(total - max, avoid);
                    self.counters.tracking.sub_keys(evicted);
                }
            }
            for step in 0..n {
                let total = self.counters.tracking.total_keys();
                if total <= max {
                    return;
                }
                let idx = (start + step) % n;
                if let Some(mut shard) = self.shards[idx].0.try_lock() {
                    if shard.tracking.len() > 0 {
                        let evicted = shard.tracking.evict_up_to(total - max, avoid);
                        self.counters.tracking.sub_keys(evicted);
                    }
                }
            }
            return;
        }
        for step in 0..n {
            let total = self.counters.tracking.total_keys();
            if total <= max {
                return;
            }
            let idx = (start + step) % n;
            let mut shard = patiently(&self.shards[idx].0);
            if shard.tracking.len() > 0 {
                let evicted = shard.tracking.evict_up_to(total - max, avoid);
                self.counters.tracking.sub_keys(evicted);
            }
        }
    }

    /// Tell every shard whether any connection is in `BCAST` mode, after
    /// that may have changed. Returns false, having done nothing, if this
    /// thread holds shards for a transaction: it may not lock the others,
    /// and is to call this again once it holds none.
    pub(crate) fn sync_broadcast(&self) -> bool {
        if HOLDING.get() {
            return false;
        }
        // One pass at a time, each reading the count once it has its turn,
        // so the last pass leaves what the last change asked for.
        let _pass = self.counters.tracking.sync.lock();
        let on = self.counters.tracking.broadcasting();
        for shard in self.shards.iter() {
            patiently(&shard.0).tracking.set_broadcast(on);
        }
        true
    }

    // ---- watching -----------------------------------------------------------

    /// Start watching `keys`, in this store's database, for a connection
    /// whose watches so far are `watches` (a key it already watches there
    /// keeps the version it has: asking again does not forgive a change
    /// made since). `now` decides which
    /// keys have already expired; see [`Shard::watch`].
    pub fn watch<K: AsRef<[u8]>>(&self, keys: &[K], now: u64, watches: &mut Vec<Watch>) {
        let mut locked = self.lock_many(keys);
        for key in keys {
            let key = key.as_ref();
            if watches.iter().any(|watch| watch.db == self.db && watch.key == key) {
                continue;
            }
            // Before the shard knows: see `Counters::watches`.
            self.counters.watches.fetch_add(1, Ordering::Relaxed);
            let version = locked.shard(key).watch(key, now);
            watches.push(Watch {
                key: Bytes::copy_from_slice(key),
                version,
                db: self.db,
            });
        }
    }

    /// Stop watching everything in `watches`, in whichever databases, and
    /// empty it.
    pub fn unwatch(&self, watches: &mut Vec<Watch>) {
        if watches.is_empty() {
            return;
        }
        let keys: Vec<&Bytes> = watches.iter().map(|watch| &watch.key).collect();
        let mut locked = self.lock_many(&keys);
        for watch in watches.iter() {
            locked.shard_in(watch.db, &watch.key).unwatch(&watch.key);
        }
        drop(locked);
        // After the shards have forgotten them: see `Counters::watches`.
        self.counters.watches.fetch_sub(watches.len(), Ordering::Relaxed);
        watches.clear();
    }

    // ---- transactions --------------------------------------------------------

    /// Lock the shards `indexes` (any order, duplicates allowed) and keep
    /// them for a transaction: until the returned [`Hold`] is dropped, every
    /// lock this thread asks this store for ([`Store::lock`],
    /// [`Store::lock_many`], [`Store::lock_all`], [`Store::lock_shard`], and
    /// the walks `len`, `keys`, `key_counts` and `scan`) is answered with
    /// the shard already held instead of taking its mutex, and releasing
    /// such a lock releases nothing and calls no [`Hooks`]. So a sequence of
    /// commands, each locking for itself as it always does, runs with no
    /// other thread's command in between on any of these shards.
    ///
    /// [`Hooks::locked`] is called for each shard here, as for any lock;
    /// [`Hooks::unlocking`] only when the hold is dropped, and only if the
    /// holder left a change or an expired key unreported (see
    /// [`Hold::each`]).
    ///
    /// A command that asks for a shard the hold does not have is a bug in
    /// whoever chose `indexes`. It is reported ([`Hold::unheld_requests`])
    /// and never deadlocks: the shard joins the hold if that keeps the
    /// locking order (it is above every shard held) or its mutex happens to
    /// be free; otherwise the request panics with an [`UnheldShard`]
    /// payload, which the holder can catch.
    ///
    /// # Panics
    /// If this thread already has a hold.
    pub fn hold(&self, mut indexes: Vec<usize>) -> Hold<'_> {
        indexes.sort_unstable();
        indexes.dedup();
        self.hold_sorted_indexes(&indexes)
    }

    /// Hold every shard that owns one of `keys`, using a stack buffer for up
    /// to 16 keys and reusing this thread's `HELD.shards` capacity.
    pub(crate) fn hold_keys<K: AsRef<[u8]>>(&self, keys: &[K]) -> Hold<'_> {
        if keys.len() <= 16 {
            let mut buf = [0usize; 16];
            for (slot, k) in buf.iter_mut().zip(keys.iter()) {
                *slot = self.shard_index(k.as_ref());
            }
            let slice = &mut buf[..keys.len()];
            slice.sort_unstable();
            let mut unique = 0usize;
            for i in 0..slice.len() {
                if unique == 0 || slice[i] != slice[unique - 1] {
                    slice[unique] = slice[i];
                    unique += 1;
                }
            }
            return self.hold_sorted_indexes(&slice[..unique]);
        }
        let mut indexes: Vec<usize> = keys.iter().map(|k| self.shard_index(k.as_ref())).collect();
        indexes.sort_unstable();
        indexes.dedup();
        self.hold_sorted_indexes(&indexes)
    }

    /// Lock `indexes` (which must be strictly ascending) into this thread's
    /// [`Hold`], reusing `HELD.shards` capacity without intermediate vectors.
    fn hold_sorted_indexes(&self, indexes: &[usize]) -> Hold<'_> {
        assert!(!HOLDING.get(), "a thread holds shards for one transaction at a time");
        HELD.with(|held| {
            let mut held = held.borrow_mut();
            held.store = self.identity();
            held.shards.clear();
            held.shards.reserve(indexes.len());
            held.borrows = 0;
            held.unheld = 0;
            for &index in indexes {
                let guard = patiently(&self.shards[index]);
                let shard = NonNull::from(MutexGuard::leak(guard));
                held.shards.push(HeldShard { index, shard, borrowed: false });
            }
        });
        HOLDING.set(true);
        Hold {
            store: self,
            _this_thread: PhantomData,
        }
    }

    /// The shard `index` of this thread's [`Hold`], marked as borrowed, for
    /// a guard to point at. `None` if the hold is on another store. A shard
    /// the hold lacks is added to it if that cannot deadlock (see
    /// [`Store::hold`]).
    ///
    /// # Panics
    /// With an [`UnheldShard`] payload if the shard is not held and cannot
    /// be locked safely; and if the shard is already borrowed, which means a
    /// command asked for a lock while holding one.
    #[cold]
    fn borrow_held(&self, index: usize) -> Option<NonNull<Shard>> {
        HELD.with(|held| {
            let mut held = held.borrow_mut();
            if !std::ptr::eq(held.store, self.identity()) {
                return None;
            }
            held.borrows += 1;
            let at = match held.shards.binary_search_by_key(&index, |shard| shard.index) {
                Ok(at) => at,
                Err(at) => {
                    held.unheld += 1;
                    let mutex = &self.shards[index];
                    // Above every shard held, waiting keeps the order all
                    // lockers follow. Below one, only a lock that is free
                    // right now can be taken.
                    let guard = if at == held.shards.len() {
                        mutex.lock()
                    } else {
                        match mutex.try_lock() {
                            Some(guard) => guard,
                            None => {
                                drop(held);
                                std::panic::panic_any(UnheldShard { index });
                            }
                        }
                    };
                    tracing::error!(
                        shard = index,
                        "a command in a transaction locked a shard the transaction did not hold"
                    );
                    let shard = MutexGuard::leak(guard);
                    held.shards.insert(
                        at,
                        HeldShard {
                            index,
                            shard: NonNull::from(shard),
                            borrowed: false,
                        },
                    );
                    at
                }
            };
            let shard = &mut held.shards[at];
            assert!(!shard.borrowed, "a command locked a shard it had already locked");
            shard.borrowed = true;
            Some(shard.shard)
        })
    }

    /// [`Store::borrow_held`] for several shards (ascending).
    #[cold]
    fn borrow_held_many(&self, indexes: impl Iterator<Item = usize>) -> Option<Locked<'_>> {
        // Filled as it goes, so that a panic half way gives back what was
        // borrowed.
        let mut locked = Locked::empty(self, false);
        for index in indexes {
            locked.shards.push((index, self.borrow_held(index)?));
        }
        Some(locked)
    }

    /// Total keys held in this database, including expired keys not yet
    /// reclaimed. Each shard is read in turn, so the total is not a single
    /// point-in-time snapshot.
    pub fn len(&self) -> usize {
        (0..self.shards.len()).map(|index| self.read_shard(index).len()).sum()
    }

    /// [`Store::len`] of every database together.
    pub fn len_of_all(&self) -> usize {
        (0..self.shards.len()).map(|index| self.read_shard(index).len_of_all()).sum()
    }

    pub fn is_empty(&self) -> bool {
        self.len() == 0
    }

    /// Remove every key of this database, atomically (`FLUSHDB`).
    pub fn clear(&self) {
        let mut all = self.lock_all();
        for shard in all.shards_mut() {
            shard.clear();
        }
    }

    /// Remove every key of every database, atomically (`FLUSHALL`).
    pub fn clear_all(&self) {
        let mut all = self.lock_all();
        for shard in all.shards_mut() {
            shard.clear_all();
        }
    }

    /// Exchange databases `a` and `b`, atomically (`SWAPDB`): see
    /// [`Shard::swap_databases`].
    pub fn swap_databases(&self, a: u32, b: u32, now: u64) {
        let mut all = self.lock_all();
        for shard in all.shards_mut() {
            shard.swap_databases(a, b, now);
        }
    }

    /// Reclaim expired keys of every database, `batch` at a time per shard,
    /// until none are left or [`SWEEP_TIME_BUDGET`] has been spent. Returns how many were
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
        if batch == 0 || self.counters.mem_config.is_replica.load(Ordering::Relaxed) {
            return 0;
        }
        let deadline = Instant::now() + SWEEP_TIME_BUDGET;
        let count = self.shards.len();
        let start = self.counters.sweep_start.load(Ordering::Relaxed) % count;
        // Shards that may still hold expired keys, in visiting order.
        let mut pending: VecDeque<usize> = (0..count).map(|i| (start + i) % count).collect();
        let mut garbage = Vec::with_capacity(batch.min(4_096));
        let mut removed = 0;
        while let Some(index) = pending.pop_front() {
            let mut shard = self.shards[index].lock();
            let swept = shard.sweep_all_into(now, batch, &mut garbage);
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
                self.counters.sweep_start.store(next, Ordering::Relaxed);
                return removed;
            }
        }
        self.counters.sweep_start
            .store((start + 1) % count, Ordering::Relaxed);
        removed
    }

    /// [`Store::sweep`], and then the `BCAST` connections are told of what
    /// it removed.
    pub(crate) fn sweep_and_tell(&self, now: u64, batch: usize) -> usize {
        let removed = self.sweep(now, batch);
        if self.counters.tracking.broadcasting() {
            self.counters.tracking.broadcast();
        }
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

    /// Whether `key` exists and is live at `now` (does not count as a hit/miss).
    pub fn contains_key(&self, key: &[u8], now: u64) -> bool {
        let mut shard = self.lock(key);
        shard.contains(key, now)
    }

    /// Enable the per-shard cluster slot index (`O(log n)` updates,
    /// `O(count)` single-shard `GETKEYSINSLOT`) and index any keys already
    /// loaded prior to `Cluster::enable`.
    pub fn enable_slot_index(&self) {
        if self.counters.slot_index_enabled.load(Ordering::Acquire) {
            return;
        }
        let mut all = self.lock_all();
        if self.counters.slot_index_enabled.load(Ordering::Acquire) {
            return;
        }
        for shard in all.shards_mut() {
            shard.slot_index_active = true;
            shard.each_database(|_, s| {
                let mut entries: Vec<(u16, BlockAddr)> = s
                    .table
                    .iter()
                    .map(|(_, block)| (crate::cluster::key_hash_slot(block.key()), block.addr()))
                    .collect();
                entries.sort_unstable();
                s.slot_index = Packed::from_sorted(&entries);
            });
        }
        self.counters
            .slot_index_enabled
            .store(true, Ordering::Release);
    }

    /// Whether the per-shard cluster slot index is enabled.
    #[inline]
    pub fn is_slot_index_enabled(&self) -> bool {
        self.counters.slot_index_enabled.load(Ordering::Acquire)
    }

    /// Count live keys whose Redis Cluster hash slot equals `slot`.
    pub fn count_keys_in_slot(&self, slot: u16, now: u64) -> usize {
        if self.is_slot_index_enabled() {
            let mut count = 0usize;
            for index in 0..self.shards.len() {
                let shard = self.lock_shard(index);
                for (_, addr) in shard
                    .slot_index
                    .iter_from(&(slot, BlockAddr::LOWEST))
                    .take_while(|&(s, _)| s == slot)
                {
                    if let Some(block) = shard.block_at_addr(addr) {
                        if !block.expired(now) && !shard.all_fields_expired(block, now) {
                            count += 1;
                        }
                    }
                }
            }
            return count;
        }
        let mut all = self.lock_all_to_read();
        let mut count = 0usize;
        for shard in all.shards_mut() {
            for (key, _) in shard.iter_live(now) {
                if crate::cluster::key_hash_slot(key) == slot {
                    count += 1;
                }
            }
        }
        count
    }

    /// Return up to `count` live keys whose Redis Cluster hash slot equals `slot`.
    pub fn get_keys_in_slot(&self, slot: u16, count: usize, now: u64) -> Vec<Bytes> {
        if count == 0 {
            return Vec::new();
        }
        if self.is_slot_index_enabled() {
            let mut out = Vec::with_capacity(count.min(256));
            for index in 0..self.shards.len() {
                let shard = self.lock_shard(index);
                for (_, addr) in shard
                    .slot_index
                    .iter_from(&(slot, BlockAddr::LOWEST))
                    .take_while(|&(s, _)| s == slot)
                {
                    if let Some(block) = shard.block_at_addr(addr) {
                        if !block.expired(now) && !shard.all_fields_expired(block, now) {
                            out.push(Bytes::copy_from_slice(block.key()));
                            if out.len() >= count {
                                return out;
                            }
                        }
                    }
                }
            }
            return out;
        }
        let mut all = self.lock_all_to_read();
        let mut out = Vec::with_capacity(count.min(256));
        'outer: for shard in all.shards_mut() {
            for (key, _) in shard.iter_live(now) {
                if crate::cluster::key_hash_slot(key) == slot {
                    out.push(Bytes::copy_from_slice(key));
                    if out.len() >= count {
                        break 'outer;
                    }
                }
            }
        }
        out
    }

    /// Tally live key counts per hash slot (for `CLUSTER SLOT-STATS`).
    pub fn slot_key_counts(&self, now: u64) -> HashMap<u16, usize> {
        let mut all = self.lock_all_to_read();
        let mut counts = HashMap::new();
        for shard in all.shards_mut() {
            for (key, _) in shard.iter_live(now) {
                *counts.entry(crate::cluster::key_hash_slot(key)).or_insert(0) += 1;
            }
        }
        counts
    }

    /// Delete all live keys in this database whose hash slot lies in any of
    /// `ranges` (inclusive `(start, end)` pairs), returning the deleted keys.
    pub fn trim_slots(&self, ranges: &[(u16, u16)], now: u64) -> Vec<Bytes> {
        let indexed = self.is_slot_index_enabled();
        let mut all = self.lock_all();
        let mut deleted = Vec::new();
        for shard in all.shards_mut() {
            let matching: Vec<Bytes> = if indexed {
                let mut keys = Vec::new();
                for &(start, end) in ranges {
                    for (_, addr) in shard
                        .slot_index
                        .iter_from(&(start, BlockAddr::LOWEST))
                        .take_while(|&(s, _)| s <= end)
                    {
                        if let Some(block) = shard.block_at_addr(addr) {
                            if !block.expired(now) && !shard.all_fields_expired(block, now) {
                                keys.push(Bytes::copy_from_slice(block.key()));
                            }
                        }
                    }
                }
                keys
            } else {
                shard
                    .iter_live(now)
                    .filter_map(|(key, _)| {
                        let slot = crate::cluster::key_hash_slot(key);
                        ranges
                            .iter()
                            .any(|&(s, e)| slot >= s && slot <= e)
                            .then(|| Bytes::copy_from_slice(key))
                    })
                    .collect()
            };
            for key in matching {
                if shard.delete(&key, now) {
                    deleted.push(key);
                }
            }
        }
        deleted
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

    /// Number of hashes that have a field, and sets that have a member,
    /// with an expiry of its own: what `INFO` calls `subexpiry`.
    pub fn field_expiring_keys(&self, now: u64) -> usize {
        let mut all = self.lock_all_to_read();
        all.shards_mut().map(|shard| shard.field_expiring_len(now)).sum()
    }

    /// For each database, by index: its live keys, how many of them have an
    /// expiry, and how many are hashes that have a field with an expiry or
    /// sets that have a member with one (what `INFO` reports as `keys`,
    /// `expires` and `subexpiry`), all as one point-in-time snapshot.
    pub fn database_counts(&self, now: u64) -> [[usize; 3]; DATABASES] {
        let mut counts = [[0; 3]; DATABASES];
        let mut all = self.lock_all_to_read();
        for shard in all.shards_mut() {
            shard.each_database(|db, shard| {
                let counts = &mut counts[db as usize];
                counts[0] += shard.live_len(now);
                counts[1] += shard.expiring_len(now);
                counts[2] += shard.field_expiring_len(now);
            });
        }
        counts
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
    /// - Each step jumps directly to the Robin Hood home slot of the cursor's
    ///   minimum 32-bit hash (`Table::scan_from`) and stops early once more
    ///   than `budget` live keys have been seen and a non-wrapped barrier past
    ///   the `budget`-th key's home is reached: a call on a dense shard costs
    ///   O(budget) slots and a full walk is O(n). However, if a shard's table
    ///   is very sparse (many keys deleted without emptying the shard) or
    ///   contains long runs of expired keys or keys rejected by `keep`, a step
    ///   may inspect more than O(budget) slots until `budget` live keys are
    ///   found (just like Redis's dict scan).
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
        keep: impl FnMut(&[u8], ValueRef<'_>) -> bool,
    ) -> (u64, Vec<Bytes>) {
        let (next, found, _) = self.scan_inner(cursor, budget, now, keep);
        (next, found)
    }

    fn scan_inner(
        &self,
        cursor: u64,
        budget: usize,
        now: u64,
        mut keep: impl FnMut(&[u8], ValueRef<'_>) -> bool,
    ) -> (u64, Vec<Bytes>, usize) {
        let position_bits = self.scan_position_bits();
        // With a single shard the position is the whole hash, and shifting a
        // u64 by 64 is not allowed, hence the checked shifts.
        let max_position = u64::MAX.checked_shr(u64::BITS - position_bits).unwrap_or(0);
        let encode = |shard: usize, position: u64| {
            (shard as u64).checked_shl(position_bits).unwrap_or(0) | position
        };

        let mut index = cursor.checked_shr(position_bits).unwrap_or(0);
        let mut from = cursor & max_position;
        let mut budget = budget.max(1);
        let mut found = Vec::new();
        let mut slots_inspected = 0usize;

        while index < self.shards.len() as u64 {
            let Some(min_hash) = scan_min_hash(from, position_bits) else {
                index += 1;
                from = 0;
                continue;
            };
            let shard = self.read_shard(index as usize);
            if shard.table.len() == 0 {
                index += 1;
                from = 0;
                continue;
            }

            let initial_cap = budget.min(shard.table.len()).min(256);
            let mut top: BinaryHeap<u64> = BinaryHeap::with_capacity(initial_cap);
            let mut kept: Vec<(u64, &Block)> = Vec::with_capacity(initial_cap);
            let mut prune_at = budget.saturating_mul(2).max(16);
            let mut more_than_budget = false;

            slots_inspected += shard.table.scan_from(
                min_hash,
                |hash| scan_position_of(hash, position_bits) >= from,
                |hash, block| {
                    if block.expired(now) || shard.all_fields_expired(block, now) {
                        return None;
                    }
                    let pos = scan_position_of(hash, position_bits);
                    if top.len() < budget {
                        top.push(pos);
                        kept.push((pos, block));
                        None
                    } else {
                        more_than_budget = true;
                        let cur_stop = *top.peek().expect("budget >= 1");
                        if pos < cur_stop {
                            top.pop();
                            top.push(pos);
                            kept.push((pos, block));
                            let new_stop = *top.peek().expect("budget >= 1");
                            if kept.len() >= prune_at {
                                kept.retain(|(p, _)| *p <= new_stop);
                                prune_at = kept
                                    .len()
                                    .saturating_mul(2)
                                    .max(budget.saturating_mul(2))
                                    .max(16);
                            }
                            Some(scan_max_hash_for_position(new_stop, position_bits))
                        } else if pos == cur_stop {
                            kept.push((pos, block));
                            Some(scan_max_hash_for_position(cur_stop, position_bits))
                        } else {
                            Some(scan_max_hash_for_position(cur_stop, position_bits))
                        }
                    }
                },
            );

            // If the rest of this shard had more live keys than the budget
            // allows, stop after the position of the budget-th key (taking
            // the whole group of keys sharing that position).
            let stop_after = if more_than_budget {
                top.peek().copied()
            } else {
                None
            };
            if more_than_budget {
                budget = 0;
            } else {
                budget = budget.saturating_sub(kept.len());
            }
            for (position, block) in kept {
                if stop_after.is_none_or(|last| position <= last)
                    && keep(block.key(), block.value())
                {
                    found.push(Bytes::copy_from_slice(block.key()));
                }
            }
            match stop_after {
                Some(last) if last < max_position => {
                    return (encode(index as usize, last + 1), found, slots_inspected);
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
            (encode(index as usize, 0), found, slots_inspected)
        } else {
            (0, found, slots_inspected)
        }
    }

    /// One step of an incremental walk over the live blessed keys of this
    /// database (`BLESS SCAN`).
    ///
    /// Uses the same `(shard, position)` cursor order as [`Store::scan`],
    /// examining only each shard's `blessed` set so a shard with no blessed
    /// keys is skipped in O(1) and a full walk costs O(shards + blessed keys).
    pub fn scan_blessed(&self, cursor: u64, budget: usize, now: u64) -> (u64, Vec<Bytes>) {
        let position_bits = self.scan_position_bits();
        let max_position = u64::MAX.checked_shr(u64::BITS - position_bits).unwrap_or(0);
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
            let shard = self.read_shard(index as usize);
            if shard.blessed.is_empty() {
                index += 1;
                from = 0;
                continue;
            }
            if budget == 0 {
                break;
            }
            let mut candidates: Vec<(u64, &Bytes)> = shard
                .blessed
                .iter()
                .filter_map(|key| {
                    let (hash, at) = shard.locate(key);
                    let at = at?;
                    let position = position_of(hash);
                    let block = shard.table.block(at);
                    (position >= from && !block.expired(now) && !shard.all_fields_expired(block, now))
                        .then_some((position, key))
                })
                .collect();
            let stop_after = if candidates.len() > budget {
                let (_, nth, _) = candidates.select_nth_unstable_by_key(budget - 1, |c| c.0);
                Some(nth.0)
            } else {
                None
            };
            budget = budget.saturating_sub(candidates.len());
            for (position, key) in candidates {
                if stop_after.is_none_or(|last| position <= last) {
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
        }
        if index < self.shards.len() as u64 {
            (encode(index as usize, 0), found)
        } else {
            (0, found)
        }
    }
}

/// Map a 32-bit table hash (`>= 1`) to its scan position within the low
/// `position_bits` of a cursor.
#[inline]
fn scan_position_of(hash: u32, position_bits: u32) -> u64 {
    match position_bits.checked_sub(u32::BITS) {
        Some(shift) => u64::from(hash) << shift,
        None => u64::from(hash >> (u32::BITS - position_bits)),
    }
}

/// Minimum 32-bit table hash (`>= 1`) whose `scan_position_of(hash, position_bits) >= from`,
/// or `None` if no valid 32-bit hash reaches `from`.
#[inline]
fn scan_min_hash(from: u64, position_bits: u32) -> Option<u32> {
    if from == 0 {
        return Some(1);
    }
    match position_bits.checked_sub(u32::BITS) {
        Some(shift) => {
            let base = from >> shift;
            let rem = if shift == 0 {
                0
            } else {
                from & ((1u64 << shift) - 1)
            };
            let ceil = base.checked_add(u64::from(rem != 0))?;
            u32::try_from(ceil).ok().map(|h| h.max(1))
        }
        None => {
            let rshift = u32::BITS - position_bits;
            let shifted = from.checked_shl(rshift)?;
            u32::try_from(shifted).ok().map(|h| h.max(1))
        }
    }
}

/// Largest 32-bit table hash whose `scan_position_of(hash, position_bits) <= pos`,
/// given a `pos` returned by `scan_position_of`.
#[inline]
fn scan_max_hash_for_position(pos: u64, position_bits: u32) -> u32 {
    match position_bits.checked_sub(u32::BITS) {
        Some(shift) => (pos >> shift).min(u64::from(u32::MAX)) as u32,
        None => {
            let rshift = u32::BITS - position_bits;
            if rshift >= u32::BITS {
                u32::MAX
            } else {
                ((pos << rshift) | ((1u64 << rshift) - 1)).min(u64::from(u32::MAX)) as u32
            }
        }
    }
}

/// One key a connection watches: what [`Store::watch`] hands out. Whoever
/// holds one owes the store an [`Store::unwatch`] (or a [`Shard::unwatch`]
/// under a lock it already has), or the key stays watched for ever.
#[derive(Debug)]
pub struct Watch {
    key: Bytes,
    version: u64,
    /// The database the key is watched in.
    db: u32,
}

impl Watch {
    pub fn key(&self) -> &Bytes {
        &self.key
    }

    /// The database the key is watched in.
    pub fn database(&self) -> u32 {
        self.db
    }

    /// Whether the key was touched since it was watched; `shard` is the
    /// one that owns it, with the watch's database open. See
    /// [`Shard::watch_touched`].
    pub fn touched(&self, shard: &Shard, now: u64) -> bool {
        shard.watch_touched(&self.key, self.version, now)
    }
}

/// One shard, locked by [`Store::lock`] or [`Store::lock_shard`].
pub struct ShardGuard<'a> {
    /// The locked shard. A pointer rather than a `&mut`, because the guard
    /// outlives its right to the shard by a moment: it is still being
    /// dropped when the mutex is released.
    shard: NonNull<Shard>,
    /// The mutex to release at the end. `None` when the shard is borrowed
    /// from this thread's [`Hold`], which goes on holding it.
    mutex: Option<&'a Mutex<Shard>>,
    index: usize,
    hooks: Option<&'a dyn Hooks>,
    _shard: PhantomData<&'a mut Shard>,
}

impl<'a> ShardGuard<'a> {
    fn owned(
        guard: MutexGuard<'a, Shard>,
        mutex: &'a Mutex<Shard>,
        index: usize,
        hooks: Option<&'a dyn Hooks>,
    ) -> ShardGuard<'a> {
        ShardGuard {
            // The mutex stays locked until `drop` releases it.
            shard: NonNull::from(MutexGuard::leak(guard)),
            mutex: Some(mutex),
            index,
            hooks,
            _shard: PhantomData,
        }
    }

    /// A guard for a shard of this thread's [`Hold`], from
    /// [`Store::borrow_held`].
    fn borrowed(shard: NonNull<Shard>, index: usize) -> ShardGuard<'a> {
        ShardGuard {
            shard,
            mutex: None,
            index,
            hooks: None,
            _shard: PhantomData,
        }
    }
}

impl Deref for ShardGuard<'_> {
    type Target = Shard;
    fn deref(&self) -> &Shard {
        // SAFETY: `shard` is the contents of a mutex this thread has locked
        // and keeps locked while the guard lives: the guard's own lock
        // (`ShardGuard::owned`, released only in `drop`), or the lock of
        // this thread's `Hold`, which marks the shard as borrowed so that no
        // second guard and no `Hold` method reaches it meanwhile, and which
        // cannot end while a shard is borrowed (`Hold::drop`). The guard is
        // neither `Send` nor `Sync`, so nothing else has this pointer.
        unsafe { self.shard.as_ref() }
    }
}

impl DerefMut for ShardGuard<'_> {
    fn deref_mut(&mut self) -> &mut Shard {
        // SAFETY: as in `deref`; `&mut self` makes the borrow exclusive.
        unsafe { self.shard.as_mut() }
    }
}

impl Drop for ShardGuard<'_> {
    fn drop(&mut self) {
        // SAFETY: as in `deref`: the lock is still held here.
        let shard = unsafe { self.shard.as_mut() };
        shard.end_hold();
        let Some(mutex) = self.mutex else {
            return_held(self.index);
            return;
        };
        if let Some(hooks) = self.hooks {
            if shard.needs_unlock_hook() {
                hooks.unlocking(&[self.index], &mut [shard]);
            }
        }
        // SAFETY: this guard locked `mutex` (`ShardGuard::owned` leaked the
        // lock's own guard) and nothing has released it since; the shard is
        // not used after this. The guard is not `Send`, so this is the
        // thread that locked it, which is what the marker stands for.
        unsafe { mutex.force_unlock(parking_lot::lock_api::GuardNoSend::new()) };
    }
}

/// A set of shards locked together by [`Store::lock_many`] or
/// [`Store::lock_all`].
pub struct Locked<'a> {
    store: &'a Store,
    /// The locked shards with their indexes, ascending. Pointers for the
    /// reason given at [`ShardGuard`].
    shards: Vec<(usize, NonNull<Shard>)>,
    /// Whether dropping this releases the mutexes. False when the shards
    /// are borrowed from this thread's [`Hold`].
    owned: bool,
    _shards: PhantomData<&'a mut Shard>,
}

impl<'a> Locked<'a> {
    fn empty(store: &'a Store, owned: bool) -> Locked<'a> {
        Locked {
            store,
            shards: Vec::new(),
            owned,
            _shards: PhantomData,
        }
    }

    /// Take over the lock `guard` on shard `index` (above every index so
    /// far), to be released when this is dropped.
    fn push_locked(&mut self, index: usize, guard: MutexGuard<'a, Shard>) -> &mut Shard {
        debug_assert!(self.owned);
        let mut shard = NonNull::from(MutexGuard::leak(guard));
        self.shards.push((index, shard));
        // SAFETY: as in `shard_in` below. (Made from the pointer that was kept,
        // so that using it does not end that pointer's right to the shard.)
        unsafe { shard.as_mut() }
    }

    /// The shard at `slot` in this lock's ascending shard slice, opening the
    /// store's database and priming the cached hash for `key` without
    /// re-hashing or binary-searching.
    #[inline]
    pub(crate) fn shard_at(&mut self, slot: usize, key: &[u8], hash: u64) -> &mut Shard {
        debug_assert!(slot < self.shards.len());
        // SAFETY: as in `shard_in`; `slot` names a locked shard and `&mut self`
        // makes this the exclusive borrow.
        let shard = unsafe { self.shards[slot].1.as_mut() };
        shard.open(self.store.db);
        shard.remember(key, hash);
        shard
    }

    /// The shard that owns `key`, with the store's database open.
    ///
    /// # Panics
    /// If `key` was not among the keys this lock was taken for.
    pub fn shard(&mut self, key: &[u8]) -> &mut Shard {
        self.shard_in(self.store.db, key)
    }

    /// The shard that owns `key`, with database `db` open: for a command
    /// that names a database of its own (`COPY ... DB`), since a key's
    /// shard is the same in every database.
    ///
    /// # Panics
    /// If `key` was not among the keys this lock was taken for.
    pub fn shard_in(&mut self, db: u32, key: &[u8]) -> &mut Shard {
        let hash = self.store.hasher.hash_one(key);
        let index = self.store.index_of(hash);
        let slot = self
            .shards
            .binary_search_by_key(&index, |(i, _)| *i)
            .expect("key's shard was not locked");
        // SAFETY: every shard listed is locked by this thread for as long
        // as `self` lives (by `self`, or by this thread's `Hold`, which has
        // it marked as borrowed: see `ShardGuard::deref`), and `&mut self`
        // makes this the only reference to it.
        let shard = unsafe { self.shards[slot].1.as_mut() };
        shard.open(db);
        shard.remember(key, hash);
        shard
    }

    /// Every locked shard, with the store's database open.
    pub fn shards_mut<'s>(&'s mut self) -> impl Iterator<Item = &'s mut Shard> + use<'s, 'a> {
        let db = self.store.db;
        self.shards_as_they_are().map(move |shard| shard.opened(db))
    }

    /// Every locked shard, with whichever database open that was left
    /// open.
    fn shards_as_they_are<'s>(&'s mut self) -> impl Iterator<Item = &'s mut Shard> + use<'s, 'a> {
        // SAFETY: as in `shard_in`; the indexes are distinct, so no shard
        // is handed out twice.
        self.shards.iter_mut().map(|(_, shard)| unsafe { shard.as_mut() })
    }
}

impl Drop for Locked<'_> {
    fn drop(&mut self) {
        // Only a shard with a watched key notes what it lends, and then
        // the store has a watch out (`Counters::watches`; the watch was
        // counted before this thread could lock the shard and see it).
        if self.store.counters.watches.load(Ordering::Relaxed) != 0 {
            for shard in self.shards_as_they_are() {
                shard.end_hold();
            }
        }
        if !self.owned {
            for (index, _) in &self.shards {
                return_held(*index);
            }
            return;
        }
        // Before the locks are released, so every one is still held.
        if let Some(hooks) = self.store.hooks() {
            if self.shards_as_they_are().any(|shard| shard.needs_unlock_hook()) {
                let indexes: Vec<usize> = self.shards.iter().map(|(index, _)| *index).collect();
                let mut shards: Vec<&mut Shard> = self.shards_as_they_are().collect();
                hooks.unlocking(&indexes, &mut shards);
            }
        }
        for (index, _) in &self.shards {
            // SAFETY: this thread locked the mutex (`push_locked` leaked
            // the lock's own guard) and nothing has released it since; the
            // shard is not used after this. `Locked` is not `Send`, so
            // this is the thread that locked it, which is what the marker
            // stands for.
            unsafe { self.store.shards[*index].force_unlock(parking_lot::lock_api::GuardNoSend::new()) };
        }
    }
}

// ---------------------------------------------------------------------------
// Shards held for a transaction
// ---------------------------------------------------------------------------

/// One shard of this thread's [`Hold`].
struct HeldShard {
    index: usize,
    /// The contents of the shard's mutex, which this thread has locked.
    shard: NonNull<Shard>,
    /// A guard ([`ShardGuard`] or [`Locked`]) is pointing at it.
    borrowed: bool,
}

/// What this thread holds for its [`Hold`], where the store's lock methods
/// find it.
struct Holding {
    /// The store the hold is on, by [`Store::identity`]; null when there
    /// is none.
    store: *const PaddedShard,
    /// Ascending by index.
    shards: Vec<HeldShard>,
    /// Locks answered from the hold since it began.
    borrows: usize,
    /// Of those, the ones for a shard that had to be added to the hold.
    unheld: usize,
}

thread_local! {
    /// Whether this thread has a [`Hold`]. This is the one thing the store's
    /// lock methods read on every call; everything else is behind it.
    static HOLDING: Cell<bool> = const { Cell::new(false) };
    static HELD: RefCell<Holding> = const {
        RefCell::new(Holding {
            store: std::ptr::null(),
            shards: Vec::new(),
            borrows: 0,
            unheld: 0,
        })
    };
}

thread_local! {
    /// The keys this thread's commands have signalled ([`Shard::signal`])
    /// and nobody has looked at yet, each with its database, oldest first. They are kept per thread
    /// because the thread that made a key ready is the one that serves
    /// those blocked on it, before it answers its own client: see
    /// `crate::blocking`.
    static READY: RefCell<VecDeque<(u32, Bytes)>> = const { RefCell::new(VecDeque::new()) };
}

/// The oldest key this thread has signalled and not yet taken, with its
/// database.
pub(crate) fn take_ready() -> Option<(u32, Bytes)> {
    READY.with(|ready| ready.borrow_mut().pop_front())
}

/// A guard that pointed at shard `index` of this thread's [`Hold`] is gone.
#[cold]
fn return_held(index: usize) {
    HELD.with(|held| {
        let mut held = held.borrow_mut();
        if let Ok(at) = held.shards.binary_search_by_key(&index, |shard| shard.index) {
            held.shards[at].borrowed = false;
        }
    });
}

/// The panic payload of a lock request that a [`Hold`] could not answer:
/// the shard was not held, and locking it then could have deadlocked.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct UnheldShard {
    pub index: usize,
}

/// `(locks answered, shards that had to be added)` by this thread's current
/// [`Hold`], or by its last one if it has none now. A test that runs a
/// command inside a hold checks with this that the command locked
/// something, and nothing the hold lacked.
pub fn hold_stats() -> (usize, usize) {
    HELD.with(|held| {
        let held = held.borrow();
        (held.borrows, held.unheld)
    })
}

/// Make `stats` what [`hold_stats`] answers on this thread: those of a hold
/// that another thread made for this one (see
/// `crate::scripting::on_script_stack`).
pub(crate) fn note_hold_stats(stats: (usize, usize)) {
    HELD.with(|held| {
        let mut held = held.borrow_mut();
        (held.borrows, held.unheld) = stats;
    });
}

/// Shards locked for a transaction by [`Store::hold`]; dropping it releases
/// them. It belongs to the thread that made it.
pub struct Hold<'a> {
    store: &'a Store,
    /// Neither `Send` nor `Sync`: the shards are in a thread-local.
    _this_thread: PhantomData<*mut ()>,
}

impl Hold<'_> {
    /// The shards held, ascending.
    pub fn indexes(&self) -> Vec<usize> {
        HELD.with(|held| held.borrow().shards.iter().map(|shard| shard.index).collect())
    }

    /// How many lock requests were for a shard that was not held and had to
    /// be added (see [`Store::hold`]). Anything but 0 is a bug in the choice
    /// of shards.
    pub fn unheld_requests(&self) -> usize {
        hold_stats().1
    }

    /// The held shards that no guard points at, which is all of them
    /// unless this is called from inside a command.
    fn free_shards(&self) -> Vec<(usize, NonNull<Shard>)> {
        HELD.with(|held| {
            let held = held.borrow();
            assert!(
                held.shards.iter().all(|shard| !shard.borrowed),
                "a held shard is still locked by a command"
            );
            held.shards.iter().map(|shard| (shard.index, shard.shard)).collect()
        })
    }

    /// Call `f` with every held shard and its index, ascending, with
    /// whichever database open that the last command left. `f` must not
    /// lock anything.
    ///
    /// # Panics
    /// If a guard for one of the shards is alive.
    pub fn each(&mut self, mut f: impl FnMut(usize, &mut Shard)) {
        for (index, mut shard) in self.free_shards() {
            // SAFETY: this thread has the shard's mutex locked until the
            // hold is dropped; no guard points at the shard (checked by
            // `free_shards`) and none can appear while `f` runs, since it
            // locks nothing; `&mut self` keeps other `Hold` methods out.
            f(index, unsafe { shard.as_mut() });
        }
    }

    /// End every watch in `watches`, whose keys' shards must all be held,
    /// and say whether any of the keys was touched since it was watched
    /// (as of `now`): what `EXEC` asks before it runs anything.
    ///
    /// # Panics
    /// If a watched key's shard is not held, or a guard for a held shard is
    /// alive.
    pub fn end_watches(&mut self, watches: &mut Vec<Watch>, now: u64) -> bool {
        let mut touched = false;
        for watch in watches.iter() {
            let shard = self
                .shard(watch.db, &watch.key)
                .expect("the shards of the watched keys are held");
            touched |= watch.touched(shard, now);
            shard.unwatch(&watch.key);
        }
        // After the shards have forgotten them: see `Counters::watches`.
        self.store.counters.watches.fetch_sub(watches.len(), Ordering::Relaxed);
        watches.clear();
        touched
    }

    /// The held shard that owns `key`, with database `db` open, or `None`
    /// if it is not held.
    ///
    /// # Panics
    /// If a guard for one of the shards is alive.
    pub fn shard(&mut self, db: u32, key: &[u8]) -> Option<&mut Shard> {
        let hash = self.store.hasher.hash_one(key);
        let index = self.store.index_of(hash);
        let shards = self.free_shards();
        let at = shards.binary_search_by_key(&index, |(i, _)| *i).ok()?;
        let mut shard = shards[at].1;
        // SAFETY: as in `each`; the reference lives no longer than the
        // `&mut self` it was made from.
        let shard = unsafe { shard.as_mut() };
        shard.open(db);
        shard.remember(key, hash);
        Some(shard)
    }
}

impl Drop for Hold<'_> {
    fn drop(&mut self) {
        // From here on this thread locks as usual again.
        HOLDING.set(false);
        let mut shards = HELD.with(|held| {
            let mut held = held.borrow_mut();
            held.store = std::ptr::null();
            std::mem::take(&mut held.shards)
        });
        if shards.iter().any(|shard| shard.borrowed) {
            // A guard that outlives the hold would point at a shard this
            // thread no longer has locked. Commands drop their guards
            // before they return, so this cannot happen; if it ever did,
            // nothing could be trusted.
            eprintln!("cachyon: a shard guard outlived its transaction");
            std::process::abort();
        }
        if self.store.counters.watches.load(Ordering::Relaxed) != 0 {
            for held in &mut shards {
                // SAFETY: this thread holds the shard's mutex until unlocked below.
                unsafe { held.shard.as_mut() }.end_hold();
            }
        }
        if let Some(hooks) = self.store.hooks() {
            if shards
                .iter()
                .any(|held| unsafe { held.shard.as_ref() }.needs_unlock_hook())
            {
                let indexes: Vec<usize> = shards.iter().map(|held| held.index).collect();
                let mut refs: Vec<&mut Shard> = shards
                    .iter_mut()
                    .map(|held| unsafe { held.shard.as_mut() })
                    .collect();
                hooks.unlocking(&indexes, &mut refs);
            }
        }
        for held in &shards {
            // SAFETY: this thread locked the mutex (`hold_sorted_indexes` leaked
            // the lock's own guard) and nothing has released it since; the
            // shard is not used after this. `Hold` is not `Send`, so this is
            // the thread that locked it.
            unsafe {
                self.store.shards[held.index]
                    .force_unlock(parking_lot::lock_api::GuardNoSend::new());
            }
        }
        shards.clear();
        HELD.with(|held| {
            let mut held = held.borrow_mut();
            if held.shards.is_empty() && held.store.is_null() {
                held.shards = shards;
            }
        });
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

        /// Check that `memory_bytes` matches the exact sum of every block's
        /// `mem_bytes()` in the open database.
        fn check_memory(&mut self) {
            self.reconcile_dirty_boxed();
            let sum: usize = self.table.iter().map(|(_, block)| block.mem_bytes()).sum();
            assert_eq!(self.memory_bytes, sum);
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
                shard.check_memory();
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
        shard.check_memory();
        shard.clear();
        shard.check_expiries();
        shard.check_memory();
        assert!(shard.is_empty());
        drop(shard);
        assert_eq!(store.used_memory(), 0);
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

    /// Whatever commands do to hashes with field expiries, to their keys
    /// and to the clock, each shard's index of such hashes is exact, and no
    /// hash is left with a field past its time or with no field at all.
    #[test]
    fn the_index_of_hashes_with_field_expiries_stays_exact() {
        use crate::commands::testutil::run_at;
        use crate::engine::Engine;
        use rand::{RngExt, SeedableRng};
        let templates = [
            "HSET {h} {f} v", "HSET {h} {f} v {f} v", "HDEL {h} {f}", "HINCRBY {h} {f} 1",
            "HSETNX {h} {f} v", "HGETDEL {h} FIELDS 2 {f} {f}", "HPEXPIRE {h} {t} FIELDS 2 {f} {f}",
            "HPEXPIRE {h} {t} NX FIELDS 1 {f}", "HPEXPIRE {h} {t} GT FIELDS 2 {f} {f}",
            "HPEXPIRE {h} {t} LT FIELDS 1 {f}", "HPEXPIRE {h} 0 FIELDS 1 {f}", "HPERSIST {h} FIELDS 1 {f}",
            "HGETEX {h} PX {t} FIELDS 1 {f}", "HGETEX {h} PERSIST FIELDS 2 {f} {f}",
            "HGETEX {h} PX 0 FIELDS 1 {f}", "HSETEX {h} PX {t} FIELDS 2 {f} v {f} v",
            "HSETEX {h} KEEPTTL FIELDS 1 {f} v", "HSETEX {h} FIELDS 1 {f} v", "HSETEX {h} PX 0 FIELDS 1 {f} v",
            "HLEN {h}", "HGETALL {h}", "EXISTS {h}", "DEL {h}", "UNLINK {h}", "RENAME {h} {h}",
            "RENAMENX {h} {h}", "COPY {h} {h}", "COPY {h} {h} REPLACE", "SET {h} v", "SET {h} v PX {t}",
            "PEXPIRE {h} {t}", "PERSIST {h}", "GETDEL {h}", "LPUSH {h} v", "SADD {h} v", "TYPE {h}",
            "OBJECT ENCODING {h}", "HRANDFIELD {h}", "HSCAN {h} 0", "KEYS *", "DBSIZE",
        ];
        for seed in 0..4 {
            let engine = Engine::new(Store::new(2));
            let mut rng = rand::rngs::StdRng::seed_from_u64(seed);
            let mut now = 1_000_000;
            for step in 0..20_000 {
                let mut line = String::new();
                for part in templates[rng.random_range(0..templates.len())].split_inclusive('}') {
                    line.push_str(&match part.split_once('{') {
                        Some((text, "h}")) => format!("{text}h{}", rng.random_range(0..6)),
                        Some((text, "f}")) => format!("{text}f{}", rng.random_range(0..4)),
                        Some((text, _)) => format!("{text}{}", rng.random_range(1..300)),
                        None => part.to_string(),
                    });
                }
                run_at(&engine, now, &line);
                now += rng.random_range(0..15);
                match step % 211 {
                    0 => drop(engine.store().sweep(now, 3)),
                    100 => drop(engine.store().lock_shard(step % 2).sweep(now, 1)),
                    150 if step % 3 == 0 => drop(run_at(&engine, now, "FLUSHALL")),
                    _ => {}
                }
                for index in 0..2 {
                    let shard = engine.store().lock_shard(index);
                    shard.check_field_expiries();
                    assert!(shard.iter_all().all(|(_, value, _)| !value.is_empty_collection()), "{line}");
                }
            }
            // Once everything due has been swept, nothing held is past its time.
            while engine.store().sweep(now, 100) > 0 {}
            for index in 0..2 {
                let shard = engine.store().lock_shard(index);
                shard.check_field_expiries();
                assert_eq!(shard.len(), shard.live_len(now));
                for (_, value, _) in shard.iter_all() {
                    assert!(!value.has_expired_part(now));
                }
            }
        }
    }

    /// The same of sets with member expiries, among hashes with field
    /// expiries under the same names.
    #[test]
    fn the_index_of_sets_with_member_expiries_stays_exact() {
        use crate::commands::testutil::run_at;
        use crate::engine::Engine;
        use rand::{RngExt, SeedableRng};
        let templates = [
            "SADD {h} {f}", "SADD {h} {f} {f}", "SREM {h} {f}", "SREM {h} {f} {f}", "SPOP {h}", "SPOP {h} 2",
            "SMOVE {h} {h} {f}", "SPEXPIRE {h} {t} MEMBERS 2 {f} {f}", "SPEXPIRE {h} {t} NX MEMBERS 1 {f}",
            "SPEXPIRE {h} {t} GT MEMBERS 2 {f} {f}", "SPEXPIRE {h} {t} LT MEMBERS 1 {f}",
            "SPEXPIRE {h} 0 MEMBERS 1 {f}", "SPERSIST {h} MEMBERS 2 {f} {f}",
            "SADDEX {h} PX {t} MEMBERS 2 {f} {f}", "SADDEX {h} KEEPTTL MEMBERS 1 {f}", "SADDEX {h} MEMBERS 1 {f}",
            "SADDEX {h} PX 0 MEMBERS 2 {f} {f}", "SADDEX {h} MNX PX {t} MEMBERS 1 {f}",
            "SADDEX {h} MXX PX {t} MEMBERS 1 {f}", "SUNIONSTORE {h} {h} {h}", "SINTERSTORE {h} {h} {h}",
            "SDIFFSTORE {h} {h} {h}", "SCARD {h}", "SMEMBERS {h}", "SISMEMBER {h} {f}", "SRANDMEMBER {h}",
            "SSCAN {h} 0", "SINTERCARD 2 {h} {h}", "EXISTS {h}", "DEL {h}", "UNLINK {h}", "RENAME {h} {h}",
            "RENAMENX {h} {h}", "COPY {h} {h}", "COPY {h} {h} REPLACE", "SET {h} v PX {t}", "PEXPIRE {h} {t}",
            "PERSIST {h}", "TYPE {h}", "OBJECT ENCODING {h}", "SORT {h} ALPHA", "KEYS *", "DBSIZE",
            "HSET {h} {f} v", "HPEXPIRE {h} {t} FIELDS 2 {f} {f}", "HSETEX {h} PX {t} FIELDS 1 {f} v",
        ];
        for seed in 0..4 {
            let engine = Engine::new(Store::new(2));
            let mut rng = rand::rngs::StdRng::seed_from_u64(seed);
            let mut now = 1_000_000;
            for step in 0..20_000 {
                let mut line = String::new();
                for part in templates[rng.random_range(0..templates.len())].split_inclusive('}') {
                    line.push_str(&match part.split_once('{') {
                        Some((text, "h}")) => format!("{text}h{}", rng.random_range(0..6)),
                        Some((text, "f}")) => format!("{text}f{}", rng.random_range(0..4)),
                        Some((text, _)) => format!("{text}{}", rng.random_range(1..300)),
                        None => part.to_string(),
                    });
                }
                run_at(&engine, now, &line);
                now += rng.random_range(0..15);
                match step % 211 {
                    0 => drop(engine.store().sweep(now, 3)),
                    100 => drop(engine.store().lock_shard(step % 2).sweep(now, 1)),
                    150 if step % 3 == 0 => drop(run_at(&engine, now, "FLUSHALL")),
                    _ => {}
                }
                for index in 0..2 {
                    let shard = engine.store().lock_shard(index);
                    shard.check_field_expiries();
                    assert!(shard.iter_all().all(|(_, value, _)| !value.is_empty_collection()), "{line}");
                }
            }
            // Once everything due has been swept, nothing held is past its time.
            while engine.store().sweep(now, 100) > 0 {}
            for index in 0..2 {
                let shard = engine.store().lock_shard(index);
                shard.check_field_expiries();
                assert_eq!(shard.len(), shard.live_len(now));
                for (_, value, _) in shard.iter_all() {
                    assert!(!value.has_expired_part(now));
                }
            }
        }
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
    // ---- holds --------------------------------------------------------------

    #[test]
    fn a_hold_answers_the_locks_of_its_thread() {
        let store = Store::new(8);
        let mut hold = store.hold(vec![5, 1, 5, 3]);
        assert_eq!(hold.indexes(), [1, 3, 5]);
        // Each of these would deadlock on the mutex the hold has locked.
        store.lock_shard(3).set(b"a", s("1"), None);
        assert_eq!(store.lock_shard(3).len(), 1);
        {
            let mut all = store.lock_indexes(vec![1, 3, 5]);
            assert_eq!(all.shards_mut().count(), 3);
        }
        // Again, now that the guards are gone.
        assert_eq!(store.lock_shard(1).len(), 0);
        assert_eq!(hold.unheld_requests(), 0);
        let mut seen = Vec::new();
        hold.each(|index, shard| seen.push((index, shard.len())));
        assert_eq!(seen, [(1, 0), (3, 1), (5, 0)]);
        drop(hold);
        assert_eq!(hold_stats(), (6, 0));
        // Released: another thread can lock every shard.
        std::thread::scope(|scope| {
            scope.spawn(|| assert_eq!(store.lock_all().shards_mut().count(), 8));
        });
        // And this thread locks as usual again.
        assert_eq!(store.lock_shard(3).len(), 1);
        assert_eq!(store.len(), 1);
    }

    #[test]
    fn a_hold_keeps_other_threads_out_until_it_is_dropped() {
        let store = Store::new(4);
        let hold = store.hold(vec![2]);
        std::thread::scope(|scope| {
            let (locked, done) = std::sync::mpsc::channel();
            let store = &store;
            scope.spawn(move || {
                store.lock_shard(2).set(b"theirs", s("1"), None);
                locked.send(()).unwrap();
            });
            // The other thread is stuck behind the hold while this one
            // works on the shard.
            for _ in 0..50 {
                assert_eq!(store.lock_shard(2).len(), 0);
                std::thread::sleep(std::time::Duration::from_millis(1));
            }
            assert!(done.try_recv().is_err());
            drop(hold);
            done.recv().unwrap();
        });
        assert_eq!(store.len(), 1);
    }

    #[test]
    fn a_shard_the_hold_lacks_joins_it_when_that_cannot_deadlock() {
        let store = Store::new(8);
        let hold = store.hold(vec![2, 4]);
        // Above every held shard: locked in order.
        store.lock_shard(6).set(b"a", s("1"), None);
        assert_eq!(hold.unheld_requests(), 1);
        // Below one, but free.
        store.lock_shard(3).set(b"b", s("1"), None);
        assert_eq!(hold.unheld_requests(), 2);
        assert_eq!(hold.indexes(), [2, 3, 4, 6]);
        // Held from then on.
        assert_eq!(store.lock_shard(3).len(), 1);
        assert_eq!(hold.unheld_requests(), 2);
        drop(hold);
        std::thread::scope(|scope| {
            scope.spawn(|| assert_eq!(store.lock_all().shards_mut().count(), 8));
        });
    }

    #[test]
    fn a_shard_the_hold_cannot_lock_safely_fails_the_request() {
        let store = Store::new(8);
        std::thread::scope(|scope| {
            let (busy, is_busy) = std::sync::mpsc::channel();
            let (release, released) = std::sync::mpsc::channel::<()>();
            let store = &store;
            scope.spawn(move || {
                let _theirs = store.lock_shard(1);
                busy.send(()).unwrap();
                released.recv().unwrap();
            });
            is_busy.recv().unwrap();
            let hold = store.hold(vec![4, 5]);
            // Shard 1 is below a held shard and busy: waiting for it could
            // deadlock, so the request fails instead, with nothing locked.
            let failed = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
                let _guard = store.lock_shard(1);
            }))
            .unwrap_err();
            assert_eq!(failed.downcast_ref::<UnheldShard>(), Some(&UnheldShard { index: 1 }));
            // The same for a request for several shards: the ones it had
            // borrowed are given back.
            let failed = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
                let _guards = store.lock_indexes(vec![1, 4, 5]);
            }))
            .unwrap_err();
            assert!(failed.is::<UnheldShard>());
            let failed = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
                let _guards = store.lock_all();
            }))
            .unwrap_err();
            assert!(failed.is::<UnheldShard>());
            // The hold is intact and still usable.
            assert_eq!(hold.indexes(), [0, 4, 5]);
            store.lock_shard(4).set(b"a", s("1"), None);
            assert_eq!(store.lock_indexes(vec![4, 5]).shards_mut().count(), 2);
            drop(hold);
            release.send(()).unwrap();
        });
        assert_eq!(store.len(), 1);
    }

    #[test]
    fn a_hold_on_one_store_leaves_another_alone() {
        let held = Store::new(4);
        let other = Store::new(4);
        let hold = held.hold(vec![0]);
        other.lock_shard(0).set(b"a", s("1"), None);
        assert_eq!(other.lock_all().shards_mut().count(), 4);
        assert_eq!(hold.unheld_requests(), 0);
        drop(hold);
        assert_eq!(other.len(), 1);
    }

    // ---- watching -----------------------------------------------------------

    /// Whether `key` was touched since `watch`, as EXEC asks.
    fn touched(store: &Store, watches: &[Watch], now: u64) -> bool {
        watches.iter().any(|watch| watch.touched(&store.lock(watch.key()), now))
    }

    #[test]
    fn a_watched_key_notices_every_change_and_nothing_else() {
        let store = Store::new(4);
        type Change = fn(&mut Shard);
        let cases: &[(&str, Change, bool)] = &[
            ("created", |shard| shard.set(b"k", s("1"), None), true),
            ("read", |shard| {
                shard.get(b"k", 0);
            }, false),
            ("set to the same value", |shard| shard.set(b"k", s("1"), None), true),
            ("lent and not changed", |shard| {
                shard.get_mut(b"k", 0);
            }, false),
            ("lent and changed", |shard| {
                shard.get_mut(b"k", 0);
                shard.mark_changed();
            }, true),
            ("lent and written unchanged", |shard| {
                shard.get_mut(b"k", 0);
                shard.mark_touched();
            }, true),
            ("another key changed", |shard| {
                shard.get_mut(b"k", 0);
                shard.get(b"other", 0);
                shard.set(b"other", s("1"), None);
            }, false),
            ("expiry set", |shard| {
                shard.set_expiry(b"k", Some(1_000), 0);
            }, true),
            ("expiry removed", |shard| {
                shard.set_expiry(b"k", None, 0);
            }, true),
            ("found by get_or_insert_with", |shard| {
                shard.get_or_insert_with(b"k", 0, || s("2"));
            }, false),
            ("deleted", |shard| {
                shard.delete(b"k", 0);
            }, true),
            ("deleted when missing", |shard| {
                shard.delete(b"k", 0);
            }, false),
            ("removed when missing", |shard| drop(shard.remove(b"k", 0)), false),
            ("cleared when missing", |shard| shard.clear(), false),
            ("made by get_or_insert_with", |shard| {
                shard.get_or_insert_with(b"k", 0, || s("2"));
            }, true),
            ("removed", |shard| drop(shard.remove(b"k", 0)), true),
            ("set again", |shard| shard.set_string(b"k", b"3", None), true),
            ("cleared", |shard| shard.clear(), true),
        ];
        for (what, change, expected) in cases {
            let mut watches = Vec::new();
            store.watch(&[k("k")], 0, &mut watches);
            change(&mut store.lock(b"k"));
            // A second WATCH does not forgive the change.
            store.watch(&[k("k"), k("k")], 0, &mut watches);
            assert_eq!(watches.len(), 1);
            assert_eq!(touched(&store, &watches, 0), *expected, "{what}");
            store.unwatch(&mut watches);
            assert!(watches.is_empty());
            assert_eq!(store.lock(b"k").watched_len(), 0, "{what}");
        }
    }

    #[test]
    fn a_change_under_a_lock_of_many_shards_is_noticed() {
        let store = Store::new(8);
        let mut watches = Vec::new();
        store.watch(&[k("a"), k("b")], 0, &mut watches);
        {
            let mut locked = store.lock_many(&[k("a"), k("b"), k("c")]);
            locked.shard(b"c").set(b"c", s("1"), None);
        }
        assert!(!touched(&store, &watches, 0));
        {
            let mut locked = store.lock_many(&[k("a"), k("b"), k("c")]);
            locked.shard(b"b").get_or_insert_with(b"b", 0, || s("1"));
        }
        assert!(touched(&store, &watches, 0));
        store.unwatch(&mut watches);
        // A lent key is forgotten when its guard goes: a later change to
        // the shard does not count as a change to it.
        store.watch(&[k("b")], 0, &mut watches);
        store.lock(b"b").get_mut(b"b", 0);
        store.lock(b"b").mark_changed();
        assert!(!touched(&store, &watches, 0));
        store.unwatch(&mut watches);
    }

    #[test]
    fn watches_are_counted_per_key() {
        let store = Store::new(1);
        let (mut first, mut second) = (Vec::new(), Vec::new());
        store.watch(&[k("a"), k("b")], 0, &mut first);
        store.watch(&[k("a")], 0, &mut second);
        assert_eq!(store.lock_shard(0).watched_len(), 2);
        store.lock(b"a").set(b"a", s("1"), None);
        store.unwatch(&mut first);
        assert_eq!(store.lock_shard(0).watched_len(), 1);
        // The remaining watcher still sees the change made while both watched.
        assert!(touched(&store, &second, 0));
        store.unwatch(&mut second);
        assert_eq!(store.lock_shard(0).watched_len(), 0);
        // A watch begun after a change starts clean, even though an earlier
        // watch of the same key saw other versions.
        store.watch(&[k("a")], 0, &mut first);
        assert!(!touched(&store, &first, 0));
        store.unwatch(&mut first);
        // With nothing watched, changes leave nothing behind.
        store.lock(b"a").set(b"a", s("2"), None);
        assert_eq!(store.lock_shard(0).watched_len(), 0);
    }

    #[test]
    fn a_watched_key_that_expires_counts_as_touched() {
        let store = Store::new(1);
        store.lock(b"k").set(b"k", s("1"), Some(100));
        let mut watches = Vec::new();
        store.watch(&[k("k")], 50, &mut watches);
        assert!(!touched(&store, &watches, 99));
        // Expired, whether or not anything has reclaimed it yet.
        assert!(touched(&store, &watches, 100));
        assert!(store.lock(b"k").get(b"k", 100).is_none());
        assert!(touched(&store, &watches, 100));
        store.unwatch(&mut watches);
        // A key that had already expired when it was watched is a missing
        // key: watching it reclaims it, and nothing has happened to it since.
        store.lock(b"k").set(b"k", s("1"), Some(100));
        store.watch(&[k("k")], 200, &mut watches);
        assert_eq!(store.len(), 0);
        assert!(!touched(&store, &watches, 300));
        store.unwatch(&mut watches);
        // The sweep reclaiming a watched key touches it.
        store.lock(b"k").set(b"k", s("1"), Some(100));
        store.watch(&[k("k")], 50, &mut watches);
        assert_eq!(store.lock(b"k").sweep(100, 10), 1);
        assert!(touched(&store, &watches, 60));
        store.unwatch(&mut watches);
    }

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

    /// Reference O(keys_in_shard) full-table scan matching the original
    /// `Store::scan` specification verbatim, for step-by-step differential tests.
    fn reference_scan(
        store: &Store,
        cursor: u64,
        budget: usize,
        now: u64,
        mut keep: impl FnMut(&[u8], ValueRef<'_>) -> bool,
    ) -> (u64, Vec<Bytes>) {
        let position_bits = store.scan_position_bits();
        let max_position = u64::MAX.checked_shr(u64::BITS - position_bits).unwrap_or(0);
        let encode = |shard: usize, position: u64| {
            (shard as u64).checked_shl(position_bits).unwrap_or(0) | position
        };
        let mut index = cursor.checked_shr(position_bits).unwrap_or(0);
        let mut from = cursor & max_position;
        let mut budget = budget.max(1);
        let mut found = Vec::new();
        while index < store.shards.len() as u64 {
            let shard = store.read_shard(index as usize);
            let mut candidates: Vec<(u64, &Block)> = shard
                .table
                .iter()
                .map(|(hash, block)| (scan_position_of(hash, position_bits), block))
                .filter(|(position, block)| {
                    *position >= from && !block.expired(now) && !shard.all_fields_expired(block, now)
                })
                .collect();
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
        if index < store.shards.len() as u64 {
            (encode(index as usize, 0), found)
        } else {
            (0, found)
        }
    }

    fn assert_scan_step_matches_reference(
        store: &Store,
        cursor: u64,
        budget: usize,
        now: u64,
        mut keep: impl FnMut(&[u8], ValueRef<'_>) -> bool,
    ) -> u64 {
        let (got_next, mut got_keys) = store.scan(cursor, budget, now, |k, v| keep(k, v));
        let (ref_next, mut ref_keys) = reference_scan(store, cursor, budget, now, |k, v| keep(k, v));
        got_keys.sort();
        ref_keys.sort();
        assert_eq!(
            got_next, ref_next,
            "cursor mismatch at cursor={cursor:#x} budget={budget}"
        );
        assert_eq!(
            got_keys, ref_keys,
            "keys mismatch at cursor={cursor:#x} budget={budget}"
        );
        got_next
    }

    #[test]
    fn scan_math_boundaries() {
        for position_bits in [1u32, 16, 24, 31, 32, 33, 56, 63, 64] {
            let max_pos = u64::MAX.checked_shr(u64::BITS - position_bits).unwrap_or(0);
            assert_eq!(scan_min_hash(0, position_bits), Some(1));
            assert!(scan_position_of(1, position_bits) <= max_pos);

            let max_hash_pos = scan_position_of(u32::MAX, position_bits);
            assert!(max_hash_pos <= max_pos);
            let min_for_max = scan_min_hash(max_hash_pos, position_bits).unwrap();
            assert_eq!(scan_position_of(min_for_max, position_bits), max_hash_pos);
            if min_for_max > 1 {
                assert!(scan_position_of(min_for_max - 1, position_bits) < max_hash_pos);
            }
            if max_hash_pos < max_pos {
                assert_eq!(scan_min_hash(max_hash_pos + 1, position_bits), None);
                assert_eq!(scan_min_hash(max_pos, position_bits), None);
            }
            assert_eq!(scan_max_hash_for_position(max_hash_pos, position_bits), u32::MAX);

            // Spot-check monotonicity and exact boundary around arbitrary hashes.
            for h in [1u32, 2, 17, 255, 256, 0x1234_5678, u32::MAX - 1, u32::MAX] {
                let p = scan_position_of(h, position_bits);
                let mh = scan_min_hash(p, position_bits).unwrap();
                assert!(mh <= h);
                assert_eq!(scan_position_of(mh, position_bits), p);
                if mh > 1 {
                    assert!(scan_position_of(mh - 1, position_bits) < p);
                }
                let max_h = scan_max_hash_for_position(p, position_bits);
                assert!(max_h >= h);
                assert_eq!(scan_position_of(max_h, position_bits), p);
                if max_h < u32::MAX {
                    assert!(scan_position_of(max_h + 1, position_bits) > p);
                }
            }
        }
    }

    #[test]
    fn scan_matches_reference_step_by_step_across_sizes_resizes_and_expiries() {
        for shards in [1usize, 2, 3, 4, 7, 16] {
            for count in [0usize, 1, 7, 8, 9, 12, 18, 40, 120] {
                let store = Store::new(shards);
                for i in 0..count {
                    let key = format!("k:{i}");
                    let exp = if i % 5 == 0 { Some(50) } else { None };
                    store.lock(key.as_bytes()).set(key.as_bytes(), s("v"), exp);
                }
                // Add hashes with all-expired fields and sets with all-expired members.
                if count > 0 {
                    let mut h = crate::value::Hash::default();
                    h.insert(Bytes::from("f1"), Bytes::from("v1"));
                    h.set_expiry(b"f1", 50);
                    store.lock(b"h_exp").set(b"h_exp", Value::Hash(h), None);

                    let mut h2 = crate::value::Hash::default();
                    h2.insert(Bytes::from("f1"), Bytes::from("v1"));
                    h2.set_expiry(b"f1", 50);
                    h2.insert(Bytes::from("f2"), Bytes::from("v2"));
                    store.lock(b"h_live").set(b"h_live", Value::Hash(h2), None);

                    let mut set = crate::value::Set::default();
                    set.insert(Bytes::from("m1"));
                    set.set_expiry(b"m1", 50);
                    store.lock(b"s_exp").set(b"s_exp", Value::Set(set), None);

                    let mut set2 = crate::value::Set::default();
                    set2.insert(Bytes::from("m1"));
                    set2.set_expiry(b"m1", 50);
                    set2.insert(Bytes::from("m2"));
                    store.lock(b"s_live").set(b"s_live", Value::Set(set2), None);
                }

                for budget in [0usize, 1, 2, 3, 7, 15, 200] {
                    let mut cursor = 0;
                    loop {
                        cursor = assert_scan_step_matches_reference(
                            &store,
                            cursor,
                            budget,
                            100,
                            |_, _| true,
                        );
                        if cursor == 0 {
                            break;
                        }
                    }
                }
            }
        }

        // Mid-walk resizes: mutate between steps and check every step against reference.
        for shards in [1usize, 4] {
            let store = Store::new(shards);
            fill(&store, "base-", 80);
            let mut cursor = 0u64;
            let mut step = 0usize;
            loop {
                cursor = assert_scan_step_matches_reference(&store, cursor, 3, 0, |_, _| true);
                if cursor == 0 {
                    break;
                }
                fill(&store, &format!("mid-{step}-"), 17);
                if step >= 2 {
                    for j in 0..17 {
                        let k = format!("mid-{}-{j}", step - 2);
                        store.lock(k.as_bytes()).remove(k.as_bytes(), 0);
                    }
                }
                step += 1;
            }
        }
    }

    #[test]
    fn scan_handles_wrapped_u32_max_and_hash_collisions() {
        for shards in [1usize, 2, 4] {
            let store = Store::new(shards);
            // Directly populate shard 0's Table with wrapped u32::MAX collisions,
            // u32::MAX - 1 collisions, hash == 1 collisions, expired collisions,
            // and ordinary entries so every Robin Hood wrap & collision case runs.
            {
                let mut shard = store.lock_shard(0);
                let entries: &[(u32, &[u8], Option<u64>)] = &[
                    (u32::MAX, b"max-0", None),
                    (u32::MAX, b"max-1", None),
                    (u32::MAX, b"max-2", None),
                    (u32::MAX, b"max-3", None),
                    (u32::MAX, b"max-4", Some(10)), // expired
                    (u32::MAX - 1, b"near-0", None),
                    (u32::MAX - 1, b"near-1", None),
                    (u32::MAX - 1, b"near-2", None),
                    (1, b"min-0", None),
                    (1, b"min-1", None),
                    (1, b"min-2", None),
                    (0x8000_0000, b"mid-0", None),
                    (0x8000_0000, b"mid-1", None),
                    (0x8000_0000, b"mid-2", None),
                    (0x8000_0000, b"mid-3", None),
                    (0x8000_0001, b"mid-4", None),
                ];
                for &(hash, key, exp) in entries {
                    shard
                        .table
                        .insert(hash, Block::new(key, Payload::Inline(b"v"), exp, 1));
                }
            }
            for budget in [1usize, 2, 3, 4, 5, 10, 50] {
                let mut cursor = 0u64;
                let mut seen = Vec::new();
                loop {
                    let next =
                        assert_scan_step_matches_reference(&store, cursor, budget, 100, |_, _| true);
                    let (_, keys) = store.scan(cursor, budget, 100, |_, _| true);
                    seen.extend(keys);
                    cursor = next;
                    if cursor == 0 {
                        break;
                    }
                }
                seen.sort();
                assert_eq!(seen.len(), 15, "shards={shards} budget={budget}");
                // No duplicates and no expired key.
                seen.dedup();
                assert_eq!(seen.len(), 15);
                assert!(!seen.contains(&k("max-4")));
            }
        }
    }

    #[test]
    fn scan_200k_shard_inspects_o_budget_slots() {
        let store = Store::new(1);
        {
            let mut shard = store.lock_shard(0);
            for i in 0..200_000u32 {
                let key = format!("k:{i:06}");
                let hash = table_hash(shard.hasher.hash_one(key.as_bytes()));
                shard
                    .table
                    .insert(hash, Block::new(key.as_bytes(), Payload::Inline(b"v"), None, 1));
            }
            assert!(shard.table.slots() >= 200_000);
        }

        // SCAN 0 COUNT 10 must inspect O(COUNT) slots, NOT O(200,000)!
        let mut cursor = 0u64;
        for step in 0..20 {
            let (next, mut keys, inspected) = store.scan_inner(cursor, 10, 0, |_, _| true);
            assert!(next != 0, "walk ended unexpectedly on step {step}");
            assert!(keys.len() >= 10, "step {step} returned only {} keys", keys.len());
            assert!(
                inspected < 200,
                "step {step} inspected {inspected} slots on 200k shard (expected O(COUNT))"
            );
            // Cross-check the first 3 steps against the reference full-table scan.
            if step < 3 {
                let (ref_next, mut ref_keys) = reference_scan(&store, cursor, 10, 0, |_, _| true);
                keys.sort();
                ref_keys.sort();
                assert_eq!(next, ref_next);
                assert_eq!(keys, ref_keys);
            }
            cursor = next;
        }
    }

    #[test]
    fn tracking_table_max_keys_bounds_remember_dynamic_lower_and_hold() {
        use crate::pubsub::Mailbox;
        use crate::tracking::{Tracker, NOLOOP};

        let store = Store::new(8);
        assert_eq!(
            store.tracking_table_max_keys(),
            crate::tracking::DEFAULT_TRACKING_TABLE_MAX_KEYS
        );
        assert_eq!(store.tracking_total_keys(), 0);

        let (mb, mut rx) = Mailbox::new(1);
        let tracker = Tracker::new(&mb);
        store.tracking().enable(&tracker, NOLOOP, None, &[]);

        store.set_tracking_table_max_keys(5);
        for i in 0..12 {
            let key = format!("tk:{i}");
            store.remember(key.as_bytes(), &tracker);
        }
        assert_eq!(store.tracking_total_keys(), 5);
        let mut evicted = 0usize;
        while rx.try_recv().is_ok() {
            evicted += 1;
        }
        assert_eq!(evicted, 7);

        // Dynamic lowering evicts immediately.
        store.set_tracking_table_max_keys(2);
        assert_eq!(store.tracking_total_keys(), 2);
        let mut lowered = 0usize;
        while rx.try_recv().is_ok() {
            lowered += 1;
        }
        assert_eq!(lowered, 3);

        // Remembering under a multi-shard Hold never deadlocks or panics.
        let keys: Vec<Bytes> = (0..10).map(|i| Bytes::from(format!("hold:{i}"))).collect();
        {
            let _hold = store.hold_keys(&keys);
            for key in &keys {
                store.remember(key, &tracker);
            }
        }
        assert!(store.tracking_total_keys() <= 2);

        // Clearing zeroes tracking_total_keys.
        store.clear_all();
        assert_eq!(store.tracking_total_keys(), 0);
        store.tracking().disable(&tracker);
    }

    // ---- databases ----------------------------------------------------------

    #[test]
    fn a_store_of_another_database_sees_its_own_keys() {
        let store = Store::new(4);
        let one = store.database(1);
        let nine = store.database(9);
        assert_eq!((store.index(), one.index(), nine.index()), (0, 1, 9));
        store.lock(b"k").set(b"k", s("zero"), None);
        one.lock(b"k").set(b"k", s("one"), Some(500));
        one.lock(b"only").set(b"only", s("x"), None);
        assert_eq!(store.lock(b"k").get(b"k", 0), Some(ValueRef::String(b"zero")));
        assert_eq!(one.lock(b"k").get(b"k", 0), Some(ValueRef::String(b"one")));
        assert_eq!(nine.lock(b"k").get(b"k", 0), None);
        assert_eq!(one.lock(b"k").expiry(b"k", 0), Some(Some(500)));
        assert_eq!(store.lock(b"k").expiry(b"k", 0), Some(None));
        assert_eq!((store.len(), one.len(), nine.len(), store.len_of_all()), (1, 2, 0, 3));
        assert_eq!(store.key_counts(0), (1, 0));
        assert_eq!(one.key_counts(0), (2, 1));
        let counts = nine.database_counts(0);
        assert_eq!((counts[0], counts[1], counts[9]), ([1, 0, 0], [2, 1, 0], [0, 0, 0]));
        assert_eq!(one.keys(0, |_, _| true).len(), 2);
        assert_eq!(nine.keys(0, |_, _| true).len(), 0);
        // Many keys under one lock, each in the lock's database or the one
        // asked for; a key's shard is the same in all of them.
        {
            let mut locked = one.lock_many(&[k("k"), k("only")]);
            assert!(locked.shard(b"k").contains(b"k", 0));
            assert!(locked.shard(b"only").contains(b"only", 0));
            assert!(!locked.shard_in(0, b"only").contains(b"only", 0));
            assert!(locked.shard_in(0, b"k").contains(b"k", 0));
            assert_eq!(locked.shard(b"k").database(), 1);
        }
        assert_eq!(store.shard_index(b"k"), one.shard_index(b"k"));
        // Expiry is each database's own: the sweep finds what is due
        // wherever it is.
        nine.lock(b"due").set(b"due", s("x"), Some(100));
        assert_eq!(one.lock(b"k").get(b"k", 600), None);
        assert_eq!(store.sweep(600, 10), 1);
        assert_eq!((store.len(), one.len(), nine.len()), (1, 1, 0));
        // Clearing one database, and all of them.
        one.clear();
        assert_eq!((store.len(), one.len()), (1, 0));
        nine.lock(b"k").set(b"k", s("nine"), None);
        store.clear_all();
        assert_eq!(store.len_of_all(), 0);
    }

    #[test]
    fn a_database_that_holds_nothing_in_a_shard_takes_nothing_there() {
        let store = Store::new(1);
        let parked = |store: &Store| {
            let shard = store.shards[0].lock();
            (shard.open, shard.parked.iter().filter(|parked| parked.is_some()).count())
        };
        // Nothing is set aside until a second database is opened with the
        // first holding something.
        store.lock(b"a").set(b"a", s("0"), None);
        assert_eq!(parked(&store), (0, 0));
        assert!(store.shards[0].lock().parked.is_empty());
        // Looking into empty databases parks only database 0, and parks
        // nothing of theirs when they are left.
        for db in 1..DATABASES as u32 {
            assert_eq!(store.database(db).lock(b"a").get(b"a", 0), None);
            assert_eq!(parked(&store), (db, 1));
        }
        assert!(store.lock(b"a").contains(b"a", 0));
        assert_eq!(parked(&store), (0, 0));
        // A database with a key, a watcher or a waiter is kept, and let go
        // of when the last of them is gone.
        let seven = store.database(7);
        seven.lock(b"b").set(b"b", s("7"), None);
        let mut watches = Vec::new();
        store.database(3).watch(&[k("w")], 0, &mut watches);
        assert_eq!(parked(&store), (3, 2));
        assert!(store.lock(b"a").contains(b"a", 0));
        assert_eq!(parked(&store), (0, 2));
        seven.lock(b"b").remove(b"b", 0);
        store.unwatch(&mut watches);
        assert!(store.lock(b"a").contains(b"a", 0));
        assert_eq!(parked(&store), (0, 0));
        assert_eq!(store.counters.watches.load(Ordering::Relaxed), 0);
    }

    /// Several databases of one shard against a map per database, through
    /// sets, removals, expiry, moves between databases, swaps and flushes,
    /// with the database that is open changing all the time.
    #[test]
    fn the_databases_of_a_shard_match_a_model() {
        use rand::{RngExt, SeedableRng};
        use std::collections::BTreeMap;
        const DBS: u32 = 5;
        type Model = BTreeMap<Vec<u8>, (Vec<u8>, Option<u64>)>;
        for seed in 0..8u64 {
            let mut rng = rand::rngs::StdRng::seed_from_u64(seed);
            let store = Store::new(2);
            let views: Vec<Store> = (0..DBS).map(|db| store.database(db)).collect();
            let mut model: Vec<Model> = vec![Model::new(); DBS as usize];
            let mut now = 1_000u64;
            for _ in 0..6_000 {
                let db = rng.random_range(0..DBS) as usize;
                let other = rng.random_range(0..DBS) as usize;
                let key = format!("k{}", rng.random_range(0..12)).into_bytes();
                // Lazily: what has expired is gone from the model too.
                for model in &mut model {
                    model.retain(|_, (_, at)| at.is_none_or(|at| at > now));
                }
                match rng.random_range(0..100) {
                    0..=39 => {
                        let value = format!("v{}", rng.random_range(0..1_000)).into_bytes();
                        let at = rng.random_bool(0.3).then(|| now + rng.random_range(1..300));
                        views[db].lock(&key).set(&key, Value::String(Bytes::from(value.clone())), at);
                        model[db].insert(key, (value, at));
                    }
                    40..=54 => {
                        let removed = views[db].lock(&key).remove(&key, now).is_some();
                        assert_eq!(removed, model[db].remove(&key).is_some());
                    }
                    55..=74 => {
                        let mut shard = views[db].lock(&key);
                        let got = shard.get(&key, now).map(|value| match value {
                            ValueRef::String(text) => text.to_vec(),
                            other => panic!("{other:?}"),
                        });
                        assert_eq!(got, model[db].get(&key).map(|(value, _)| value.clone()));
                        assert_eq!(shard.database(), db as u32);
                    }
                    // As MOVE does it.
                    75..=86 => {
                        let mut shard = views[db].lock(&key);
                        let expected = db != other && model[db].contains_key(&key) && !model[other].contains_key(&key);
                        let moved = db != other
                            && shard.contains(&key, now)
                            && !shard.in_database(other as u32, |shard| shard.contains(&key, now));
                        assert_eq!(moved, expected);
                        if moved {
                            let at = shard.expiry(&key, now).unwrap();
                            let value = shard.remove(&key, now).unwrap();
                            shard.in_database(other as u32, |shard| shard.set(&key, value, at));
                            let entry = model[db].remove(&key).unwrap();
                            model[other].insert(key, entry);
                        }
                        assert_eq!(shard.database(), db as u32);
                    }
                    87..=92 => {
                        views[db].swap_databases(db as u32, other as u32, now);
                        model.swap(db, other);
                    }
                    93..=94 => {
                        views[db].clear();
                        model[db].clear();
                    }
                    95 => {
                        views[db].clear_all();
                        model.iter_mut().for_each(Model::clear);
                    }
                    _ => {
                        views[db].sweep(now, 3);
                    }
                }
                now += rng.random_range(0..25);
            }
            for model in &mut model {
                model.retain(|_, (_, at)| at.is_none_or(|at| at > now));
            }
            for (db, view) in views.iter().enumerate() {
                let mut held = Model::new();
                let mut all = view.lock_all();
                for shard in all.shards_mut() {
                    assert_eq!(shard.database(), db as u32);
                    shard.check_expiries();
                    for (key, value, at) in shard.iter_all() {
                        if at.is_none_or(|at| at > now) {
                            let ValueRef::String(text) = value else { panic!("{value:?}") };
                            held.insert(key.to_vec(), (text.to_vec(), at));
                        }
                    }
                }
                drop(all);
                assert_eq!(held, model[db], "seed {seed}, database {db}");
                assert_eq!(view.key_counts(now).0, model[db].len());
            }
            let total: usize = model.iter().map(Model::len).sum();
            store.sweep(now, usize::MAX);
            assert_eq!(store.len_of_all(), total, "seed {seed}");
        }
    }

    #[test]
    fn a_watch_is_of_one_database_and_a_swap_leaves_it_there() {
        let store = Store::new(4);
        let one = store.database(1);
        let two = store.database(2);
        let watch_in = |view: &Store, key: &'static str| {
            let mut watches = Vec::new();
            view.watch(&[k(key)], 0, &mut watches);
            watches
        };
        let touched_and_unwatch = |mut watches: Vec<Watch>| {
            let touched = watches.iter().any(|watch| {
                let view = store.database(watch.database());
                let shard = view.lock(watch.key());
                watch.touched(&shard, 0)
            });
            store.unwatch(&mut watches);
            touched
        };
        // A write in another database is not seen; one at home is.
        let watches = watch_in(&one, "k");
        assert_eq!(watches[0].database(), 1);
        store.lock(b"k").set(b"k", s("zero"), None);
        two.lock(b"k").set(b"k", s("two"), None);
        assert!(!touched_and_unwatch(watches));
        let watches = watch_in(&one, "k");
        one.lock(b"k").set(b"k", s("one"), None);
        assert!(touched_and_unwatch(watches));
        // The same key watched in two databases is two watches; asked for
        // again in one of them, it is still two.
        let mut watches = Vec::new();
        one.watch(&[k("k")], 0, &mut watches);
        two.watch(&[k("k")], 0, &mut watches);
        one.watch(&[k("k")], 0, &mut watches);
        assert_eq!(watches.len(), 2);
        assert_eq!(store.counters.watches.load(Ordering::Relaxed), 2);
        store.unwatch(&mut watches);
        assert_eq!(store.counters.watches.load(Ordering::Relaxed), 0);
        // A swap touches the watchers of a key that either database held,
        // in both, and the watch stays with its database.
        store.clear_all();
        one.lock(b"k").set(b"k", s("one"), None);
        let in_one = watch_in(&one, "k");
        let in_two = watch_in(&two, "k");
        let missing = watch_in(&two, "missing");
        let elsewhere = watch_in(&store.database(3), "k");
        store.swap_databases(1, 2, 0);
        assert_eq!(two.lock(b"k").get(b"k", 0), Some(ValueRef::String(b"one")));
        assert_eq!(one.lock(b"k").get(b"k", 0), None);
        assert!(touched_and_unwatch(in_one));
        assert!(touched_and_unwatch(in_two));
        assert!(!touched_and_unwatch(missing));
        assert!(!touched_and_unwatch(elsewhere));
        // After the swap a write is seen by the watcher of the database the
        // key is in now.
        let in_one = watch_in(&one, "k");
        let in_two = watch_in(&two, "k");
        two.lock(b"k").set(b"k", s("changed"), None);
        assert!(!touched_and_unwatch(in_one));
        assert!(touched_and_unwatch(in_two));
        assert_eq!(store.counters.watches.load(Ordering::Relaxed), 0);
    }

    #[test]
    fn a_hold_serves_the_stores_of_every_database() {
        let store = Store::new(4);
        let one = store.database(1);
        let other = Store::new(4);
        let hold = one.hold(vec![store.shard_index(b"k")]);
        // Under the hold, a lock through any database's store borrows the
        // held shard and opens its own database.
        store.lock(b"k").set(b"k", s("zero"), None);
        one.lock(b"k").set(b"k", s("one"), None);
        assert_eq!(store.lock(b"k").get(b"k", 0), Some(ValueRef::String(b"zero")));
        assert_eq!(one.lock(b"k").get(b"k", 0), Some(ValueRef::String(b"one")));
        {
            let mut locked = one.lock_many(&[k("k")]);
            assert!(locked.shard_in(0, b"k").contains(b"k", 0));
        }
        // Another key space is not the held one.
        other.lock(b"k").set(b"k", s("else"), None);
        drop(hold);
        assert_eq!((store.len(), one.len(), other.len()), (1, 1, 1));
    }

    #[test]
    fn blessed_keys_track_lifecycle_and_scan_in_blessed_time() {
        let store = Store::new(8);
        // Missing key cannot be blessed or queried.
        assert_eq!(store.lock(b"missing").set_blessed(b"missing", true, 10), None);
        assert_eq!(store.lock(b"missing").is_live_blessed(b"missing", 10), None);

        // Set, overwrite, clear, and delete.
        {
            let mut shard = store.lock(b"a");
            shard.set_string(b"a", b"1", None);
            let _ = shard.take_changed();
            assert_eq!(shard.set_blessed(b"a", true, 10), Some(true));
            assert!(shard.take_changed());
            assert_eq!(shard.set_blessed(b"a", true, 10), Some(false));
            assert!(!shard.take_changed());
            assert_eq!(shard.is_live_blessed(b"a", 10), Some(true));

            // Overwriting a live key preserves its blessing.
            shard.set_string(b"a", b"2", Some(50));
            assert_eq!(shard.is_live_blessed(b"a", 10), Some(true));

            // Lazy expiry clears the blessing; recreating the key starts unblessed.
            assert_eq!(shard.is_live_blessed(b"a", 50), None);
            assert!(!shard.is_blessed(b"a"));
            shard.set_string(b"a", b"3", None);
            assert_eq!(shard.is_live_blessed(b"a", 60), Some(false));
        }

        // Sweep clears expired blessed keys; empty-collection removal clears too.
        {
            let mut shard = store.lock(b"swept");
            shard.set_string(b"swept", b"v", Some(100));
            assert_eq!(shard.set_blessed(b"swept", true, 10), Some(true));
        }
        assert_eq!(store.sweep(100, 10), 1);
        assert!(!store.lock(b"swept").is_blessed(b"swept"));

        {
            let mut shard = store.lock(b"list");
            shard.set(b"list", Value::List(Default::default()), None);
            assert_eq!(shard.set_blessed(b"list", true, 10), Some(true));
            assert!(shard.remove_if_empty(b"list"));
            assert!(!shard.is_blessed(b"list"));
        }

        // `scan_blessed` paginates across shards and skips thousands of unblessed keys.
        for i in 0..500 {
            let key = format!("plain:{i}");
            store.lock(key.as_bytes()).set_string(key.as_bytes(), b"v", None);
        }
        let mut expected = BTreeSet::new();
        for i in 0..25 {
            let key = format!("keep:{i}");
            let mut shard = store.lock(key.as_bytes());
            shard.set_string(key.as_bytes(), b"v", None);
            assert_eq!(shard.set_blessed(key.as_bytes(), true, 10), Some(true));
            expected.insert(Bytes::from(key));
        }
        // An expired blessed key that has not been reaped yet is omitted by scan_blessed.
        {
            let mut shard = store.lock(b"stale");
            shard.set_string(b"stale", b"v", Some(20));
            assert_eq!(shard.set_blessed(b"stale", true, 10), Some(true));
        }

        for count in [1, 2, 4, 10, 100] {
            let mut cursor = 0;
            let mut seen = Vec::new();
            loop {
                let (next, batch) = store.scan_blessed(cursor, count, 25);
                seen.extend(batch);
                cursor = next;
                if cursor == 0 {
                    break;
                }
            }
            assert_eq!(seen.len(), expected.len(), "count={count}");
            assert_eq!(seen.into_iter().collect::<BTreeSet<_>>(), expected, "count={count}");
        }

        // Database isolation and SWAPDB.
        let db1 = store.database(1);
        assert_eq!(db1.scan_blessed(0, 10, 25), (0, Vec::new()));
        store.swap_databases(0, 1, 25);
        assert_eq!(store.scan_blessed(0, 10, 25), (0, Vec::new()));
        let (next, batch) = db1.scan_blessed(0, 100, 25);
        assert_eq!(next, 0);
        assert_eq!(batch.into_iter().collect::<BTreeSet<_>>(), expected);
    }

    #[test]
    fn stores_have_independent_random_seeds_and_shared_db_seed() {
        let stores: Vec<Store> = (0..4).map(|_| Store::new(64)).collect();
        let seeds: HashSet<u64> = stores.iter().map(|s| s.hasher.seed).collect();
        assert_eq!(seeds.len(), stores.len(), "each Store::new should draw an independent seed");

        // Keys map to different shard sequences across independently seeded stores.
        let keys: Vec<Vec<u8>> = (0..64).map(|i| format!("key:{i:04}").into_bytes()).collect();
        let map0: Vec<usize> = keys.iter().map(|k| stores[0].shard_index(k)).collect();
        let map1: Vec<usize> = keys.iter().map(|k| stores[1].shard_index(k)).collect();
        assert_ne!(map0, map1);

        // Every database view and shard of one store shares the exact same seed.
        let db3 = stores[0].database(3);
        assert_eq!(db3.hasher.seed, stores[0].hasher.seed);
        for key in &keys {
            assert_eq!(db3.shard_index(key), stores[0].shard_index(key));
        }
        for i in 0..stores[0].shard_count() {
            assert_eq!(stores[0].lock_shard(i).hasher.seed, stores[0].hasher.seed);
        }
    }

    #[test]
    fn store_distributes_short_medium_and_long_keys_evenly() {
        const SHARDS: usize = 64;
        const KEYS: usize = 4096;
        let store = Store::new(SHARDS);
        let expected = KEYS as f64 / SHARDS as f64;

        for (label, pad) in [("short", 0usize), ("medium", 64), ("long", 300)] {
            let prefix = "x".repeat(pad);
            let mut counts = [0usize; SHARDS];
            for i in 0..KEYS {
                let key = format!("{prefix}k:{i:05}");
                counts[store.shard_index(key.as_bytes())] += 1;
            }
            let chi2: f64 = counts
                .iter()
                .map(|&c| {
                    let d = c as f64 - expected;
                    d * d / expected
                })
                .sum();
            assert!(
                chi2 < 130.0,
                "uneven shard distribution for {label} keys: chi2={chi2:.2}"
            );
        }

        // Round-trip short, medium, and long keys across lock, lock_many, and sweep.
        let keys: Vec<Bytes> = [
            Bytes::from_static(b""),
            Bytes::from_static(b"a"),
            Bytes::from_static(b"short"),
            Bytes::from_static(b"key:000001"),
            Bytes::from(vec![b'm'; 64]),
            Bytes::from(vec![b'n'; 200]),
            Bytes::from(vec![b'l'; 500]),
        ]
        .into_iter()
        .collect();
        for key in &keys {
            store.lock(key).set_string(key, key, Some(100));
        }
        {
            let mut locked = store.lock_many(&keys);
            for key in &keys {
                assert_eq!(locked.shard(key).get(key, 50), Some(ValueRef::String(key)));
            }
        }
        assert_eq!(store.sweep(100, 100), keys.len());
        for key in &keys {
            assert_eq!(store.lock(key).get(key, 100), None);
        }
    }

    #[test]
    fn cow_overlay_preserves_pre_cut_state_across_all_mutations() {
        use crate::value::Hash;

        // Collect a canonical sorted snapshot of `(db, key, value, expiry, blessed)`
        // from a shard (either directly, or by merging live state + CowOverlay).
        type SnapshotMap = BTreeMap<(u32, Vec<u8>), (Value, Option<u64>, bool)>;
        let read_all = |shard: &mut Shard| -> SnapshotMap {
            let mut out = BTreeMap::new();
            shard.each_database(|db, shard| {
                for (k, v, exp) in shard.iter_all() {
                    let owned = match v {
                        ValueRef::String(s) => Value::String(Bytes::copy_from_slice(s)),
                        ValueRef::List(l) => Value::List(l.clone()),
                        ValueRef::Hash(h) => Value::Hash(h.clone()),
                        ValueRef::Set(s) => Value::Set(s.clone()),
                        ValueRef::ZSet(z) => Value::ZSet(Box::new(z.clone())),
                        ValueRef::Stream(s) => Value::Stream(Box::new(s.clone())),
                        ValueRef::Array(a) => Value::Array(Box::new(a.clone())),
                        ValueRef::VectorSet(v) => Value::VectorSet(Box::new(v.clone())),
                        ValueRef::Json(j) => Value::Json(Box::new(j.clone())),
                    };
                    out.insert((db, k.to_vec()), (owned, exp, shard.is_blessed(k)));
                }
            });
            out
        };

        let store = Store::new(1);
        let db1 = store.database(1);
        let db2 = store.database(2);
        let db3 = store.database(3);

        // Populate pre-cut state across DBs 0, 1, 2, 3.
        {
            let mut s = store.lock_shard(0);
            s.set_string(b"same_len", b"aaaa", None);
            s.set_string(b"diff_len", b"short", Some(5_000));
            s.set_string(b"to_del", b"bye", None);
            s.set_string(b"to_rem", b"removed", Some(6_000));
            s.set_string(b"to_exp", b"stale", Some(100));
            s.set_string(b"to_sweep", b"swept", Some(50));
            s.set_string(b"to_bless", b"keep", None);
            s.set_string(b"was_blessed", b"unbless", None);
            s.set_blessed(b"was_blessed", true, 10);
            s.set_string(b"untouched", b"static", Some(9_000));
            s.set(b"list", Value::List(VecDeque::from([Bytes::from("x")])), None);
            let mut hash = Hash::new();
            hash.track_expiry();
            hash.insert(Bytes::from("f1"), Bytes::from("v1"));
            hash.insert(Bytes::from("f2"), Bytes::from("v2"));
            hash.set_expiry(b"f1", 100);
            s.set(b"h", Value::Hash(hash), None);
        }
        db1.lock_shard(0).set_string(b"swap_a", b"from_db1", None);
        db2.lock_shard(0).set_string(b"flush_k1", b"v1", None);
        db2.lock_shard(0).set_string(b"flush_k2", b"v2", Some(7_000));
        db2.lock_shard(0).set_blessed(b"flush_k1", true, 10);
        // DB 3 holds a single key that will be deleted post-cut, causing DB 3
        // to become vacant and un-parked when switching back to DB 0!
        db3.lock_shard(0).set_string(b"sole_db3", b"only", Some(8_000));

        // Capture ground truth right at the cut and arm COW.
        let expected = {
            let mut s = store.lock_shard(0);
            let snap = read_all(&mut s);
            s.begin_snapshot_cow();
            snap
        };

        // Execute post-cut mutations covering every mutation path.
        {
            let mut s = store.lock_shard(0);
            // Same-length inline overwrite twice.
            s.set_string(b"same_len", b"bbbb", None);
            s.set_string(b"same_len", b"cccc", None);
            // Different-length overwrite + expiry change.
            s.set_string(b"diff_len", b"much_longer_value", None);
            // Brand new post-cut key (should not appear in snapshot).
            s.set_string(b"post_new", b"new_val", None);
            s.set_string(b"post_new", b"new_val_2", None);
            // Delete and re-insert.
            assert!(s.delete(b"to_del", 10));
            s.set_string(b"to_del", b"reborn", None);
            // Remove.
            assert!(s.remove(b"to_rem", 10).is_some());
            // Lazy expiry on read.
            assert_eq!(s.get(b"to_exp", 200), None);
            // Background sweep.
            assert!(s.sweep(200, 10) >= 1);
            // Bless set and bless clear.
            assert_eq!(s.set_blessed(b"to_bless", true, 10), Some(true));
            assert_eq!(s.set_blessed(b"was_blessed", false, 10), Some(true));
            // In-place mutation via get_mut.
            if let Some(Value::List(l)) = s.get_mut(b"list", 10) {
                l.push_back(Bytes::from("y"));
            }
            // Expiry change in place.
            assert!(s.set_expiry(b"untouched", Some(12_000), 10));
            // Hash field lazy expiry.
            let _ = s.get(b"h", 200);
        }
        // DB 2: mutate one key, add one key, FLUSHDB, add another key, FLUSHDB again.
        {
            let mut s = db2.lock_shard(0);
            s.set_string(b"flush_k1", b"mutated_before_flush", None);
            s.set_string(b"flush_new", b"post_cut", None);
            s.clear();
            s.set_string(b"after_flush", b"should_not_appear", None);
            s.clear();
        }
        // DB 3: delete the sole key and switch back to DB 0 so DB 3 un-parks.
        assert!(db3.lock_shard(0).delete(b"sole_db3", 10));
        let _ = store.lock_shard(0).get(b"untouched", 10);
        // SWAPDB 1 and 3 after mutating DB 1.
        db1.lock_shard(0).set_string(b"swap_new", b"post_swap", None);
        store.swap_databases(1, 3, 10);

        // Now capture the merged pre-cut snapshot via sliced `capture_snapshot_slice`
        // (with tiny slice size 2 to force yielding across slices & databases).
        let own_value = |v: ValueRef<'_>| -> Value {
            match v {
                ValueRef::String(s) => Value::String(Bytes::copy_from_slice(s)),
                ValueRef::List(l) => Value::List(l.clone()),
                ValueRef::Hash(h) => Value::Hash(h.clone()),
                ValueRef::Set(s) => Value::Set(s.clone()),
                ValueRef::ZSet(z) => Value::ZSet(Box::new(z.clone())),
                ValueRef::Stream(s) => Value::Stream(Box::new(s.clone())),
                ValueRef::Array(a) => Value::Array(Box::new(a.clone())),
                ValueRef::VectorSet(v) => Value::VectorSet(Box::new(v.clone())),
                ValueRef::Json(j) => Value::Json(Box::new(j.clone())),
            }
        };
        let mut merged = BTreeMap::new();
        let mut capture = ShardCapture::new();
        let cow = loop {
            let slice = store
                .with_shard_for_snapshot(0, |shard| {
                    shard.capture_snapshot_slice(&mut capture, 2, |db, k, v, exp, blessed| {
                        assert!(
                            merged
                                .insert((db, k.to_vec()), (own_value(v), exp, blessed))
                                .is_none(),
                            "duplicate entry emitted for db {db} key {k:?}"
                        );
                        Ok(true)
                    })
                })
                .unwrap();
            if let CaptureSlice::Done(cow) = slice {
                break cow;
            }
        };
        if let Some(cow) = cow {
            for (db, cow_db) in cow.iter_dbs() {
                if let Some(frozen) = &cow_db.frozen {
                    for (k, v, exp, blessed) in frozen.iter_all() {
                        if cow_db.keys.contains_key(k) {
                            continue;
                        }
                        assert!(
                            merged
                                .insert((db, k.to_vec()), (own_value(v), exp, blessed))
                                .is_none()
                        );
                    }
                }
                for entry in cow_db.keys.values() {
                    if let Some((k, v, exp, blessed)) = entry.as_present() {
                        assert!(
                            merged
                                .insert((db, k.to_vec()), (own_value(v), exp, blessed))
                                .is_none()
                        );
                    }
                }
            }
        }

        assert_eq!(merged, expected);
        assert_eq!(store.cow_memory(), 0);
    }

    /// S1: `SWAPDB` while COW is armed must be O(1) via the database
    /// permutation map — zero cloned entries and zero `cow_memory` growth even
    /// for a 100k-key database.
    #[test]
    fn cow_swapdb_is_o1_with_zero_cloned_entries() {
        let store = Store::new(8);
        let db1 = store.database(1);
        const N: usize = 100_000;
        for i in 0..N {
            let key = format!("k:{i}");
            store.lock(key.as_bytes()).set_string(key.as_bytes(), b"v0", None);
        }
        db1.lock(b"only_db1").set_string(b"only_db1", b"v1", None);

        {
            let mut all = store.lock_all();
            for shard in all.shards_mut() {
                shard.begin_snapshot_cow();
            }
        }
        assert_eq!(store.cow_memory(), 0);

        store.swap_databases(0, 1, 10);
        // Zero entries cloned into any shard's overlay!
        assert_eq!(store.cow_memory(), 0);
        for index in 0..store.shard_count() {
            store.with_shard_for_snapshot(index, |shard| {
                let entries = shard.cow.as_ref().map_or(0, |c| c.entry_count());
                assert_eq!(entries, 0, "SWAPDB must not clone entries into CowOverlay");
            });
        }

        // Capture must still emit all 100k keys under pre-cut DB 0 and `only_db1`
        // under pre-cut DB 1.
        let mut db0_count = 0usize;
        let mut db1_count = 0usize;
        for index in 0..store.shard_count() {
            let mut capture = ShardCapture::new();
            let cow = loop {
                let slice = store
                    .with_shard_for_snapshot(index, |shard| {
                        shard.capture_snapshot_slice(&mut capture, 256, |db, k, v, _, _| {
                            match db {
                                0 => {
                                    assert_eq!(v, ValueRef::String(b"v0"));
                                    db0_count += 1;
                                }
                                1 => {
                                    assert_eq!(k, b"only_db1");
                                    assert_eq!(v, ValueRef::String(b"v1"));
                                    db1_count += 1;
                                }
                                other => panic!("unexpected pre-cut db {other}"),
                            }
                            Ok(true)
                        })
                    })
                    .unwrap();
                if let CaptureSlice::Done(cow) = slice {
                    break cow;
                }
            };
            drop(cow);
        }
        assert_eq!(db0_count, N);
        assert_eq!(db1_count, 1);
        assert_eq!(store.cow_memory(), 0);
    }

    /// S2: `used_memory_cow` / `Store::cow_memory()` tracks blocks retained in
    /// per-shard COW overlays (including after `FLUSHDB` and overwrites) and
    /// returns to 0 once overlays are captured and dropped.
    #[test]
    fn cow_memory_tracks_overlay_across_flush_and_capture() {
        use crate::engine::Engine;
        use crate::resp::Resp;

        let engine = Engine::new(Store::new(4));
        let store = engine.store();
        for i in 0..500u32 {
            let k = format!("k:{i}");
            let v = "x".repeat(128);
            store.lock(k.as_bytes()).set_string(k.as_bytes(), v.as_bytes(), None);
        }
        let before_used = store.used_memory();
        assert!(before_used > 50_000);
        assert_eq!(store.cow_memory(), 0);

        {
            let mut all = store.lock_all();
            for shard in all.shards_mut() {
                shard.begin_snapshot_cow();
            }
        }

        // FLUSHDB moves every shard's table into FrozenDb in O(1); used_memory
        // drops to 0 while cow_memory accounts for the retained pre-cut blocks.
        store.clear();
        assert_eq!(store.used_memory(), 0);
        assert_eq!(store.cow_memory(), before_used);

        // INFO memory exposes `used_memory_cow`.
        let info_reply = engine.execute(&[Bytes::from_static(b"INFO"), Bytes::from_static(b"memory")]);
        let (Resp::Bulk(info_text) | Resp::Verbatim(info_text)) = info_reply else {
            panic!("expected INFO memory reply, got {info_reply:?}");
        };
        let info_str = std::str::from_utf8(&info_text).unwrap();
        let reported: u64 = info_str
            .lines()
            .find_map(|l| l.strip_prefix("used_memory_cow:"))
            .expect("used_memory_cow missing from INFO memory")
            .parse()
            .unwrap();
        assert_eq!(reported, before_used);

        // After capturing and dropping every shard's overlay, cow_memory is 0.
        for index in 0..store.shard_count() {
            let mut capture = ShardCapture::new();
            let cow = loop {
                let slice = store
                    .with_shard_for_snapshot(index, |shard| {
                        shard.capture_snapshot_slice(&mut capture, 64, |_, _, _, _, _| Ok(true))
                    })
                    .unwrap();
                if let CaptureSlice::Done(cow) = slice {
                    break cow;
                }
            };
            drop(cow);
        }
        assert_eq!(store.cow_memory(), 0);
    }

    /// Command-level COW fuzz across 4 DBs, 55 command templates (including
    /// `SWAPDB`, `FLUSHDB`, `FLUSHALL`, `MOVE`, `COPY DB`, `RENAME`, `BLESS`,
    /// `HPEXPIRE`, `SPEXPIRE`, `maxmemory` eviction, and expiry sweeps),
    /// interleaving mutations both before AND right between incremental capture
    /// slices (`max_entries = 2`).
    #[test]
    fn cow_overlay_and_sliced_capture_command_fuzz() {
        use crate::engine::Engine;
        use rand::{RngExt, SeedableRng};

        type Snap = BTreeMap<(usize, u32, Vec<u8>), (Value, Option<u64>, bool)>;

        fn own(v: ValueRef<'_>) -> Value {
            match v {
                ValueRef::String(s) => Value::String(Bytes::copy_from_slice(s)),
                ValueRef::List(l) => Value::List(l.clone()),
                ValueRef::Hash(h) => Value::Hash(h.clone()),
                ValueRef::Set(s) => Value::Set(s.clone()),
                ValueRef::ZSet(z) => Value::ZSet(Box::new(z.clone())),
                ValueRef::Stream(s) => Value::Stream(Box::new(s.clone())),
                ValueRef::Array(a) => Value::Array(Box::new(a.clone())),
                ValueRef::VectorSet(v) => Value::VectorSet(Box::new(v.clone())),
                ValueRef::Json(j) => Value::Json(Box::new(j.clone())),
            }
        }

        fn cut(store: &Store) -> Snap {
            let mut out = Snap::new();
            let mut all = store.lock_all();
            for (index, shard) in all.shards_mut().enumerate() {
                shard.each_database(|db, shard| {
                    for (k, v, exp) in shard.iter_all() {
                        out.insert((index, db, k.to_vec()), (own(v), exp, shard.is_blessed(k)));
                    }
                });
                shard.begin_snapshot_cow();
            }
            out
        }

        fn step_capture(
            store: &Store,
            index: usize,
            state: &mut ShardCapture,
            slice_entries: usize,
            out: &mut Snap,
        ) -> bool {
            let slice = store
                .with_shard_for_snapshot(index, |shard| {
                    shard.capture_snapshot_slice(state, slice_entries, |db, k, v, exp, blessed| {
                        assert!(
                            out.insert((index, db, k.to_vec()), (own(v), exp, blessed)).is_none(),
                            "duplicate emit for shard {index} db {db} key {k:?}"
                        );
                        Ok(true)
                    })
                })
                .unwrap();
            match slice {
                CaptureSlice::More => false,
                CaptureSlice::Done(cow) => {
                    if let Some(cow) = cow {
                        for (db, cow_db) in cow.iter_dbs() {
                            if let Some(frozen) = &cow_db.frozen {
                                for (k, v, exp, blessed) in frozen.iter_all() {
                                    if cow_db.keys.contains_key(k) {
                                        continue;
                                    }
                                    assert!(
                                        out.insert((index, db, k.to_vec()), (own(v), exp, blessed))
                                            .is_none(),
                                        "duplicate frozen emit for shard {index} db {db} key {k:?}"
                                    );
                                }
                            }
                            for entry in cow_db.keys.values() {
                                if let Some((k, v, exp, blessed)) = entry.as_present() {
                                    assert!(
                                        out.insert((index, db, k.to_vec()), (own(v), exp, blessed))
                                            .is_none(),
                                        "duplicate cow emit for shard {index} db {db} key {k:?}"
                                    );
                                }
                            }
                        }
                    }
                    true
                }
            }
        }

        const TEMPLATES: &[&str] = &[
            "SET {k} {v}", "SET {k} {v} PX {t}", "SET {k} {L}", "APPEND {k} {v}", "INCR {k}", "SETRANGE {k} 2 {v}",
            "GETDEL {k}", "GETEX {k} PX {t}", "GETEX {k} PERSIST", "DEL {k}", "UNLINK {k} {k}", "PEXPIRE {k} {t}",
            "PERSIST {k}", "RENAME {k} {k}", "RENAMENX {k} {k}", "COPY {k} {k} REPLACE", "COPY {k} {k} DB {d} REPLACE",
            "MOVE {k} {d}", "LPUSH {k} {v}", "RPUSH {k} {v} {L}", "LPOP {k}", "RPOP {k} 2", "LSET {k} 0 {v}",
            "LTRIM {k} 1 -1", "SADD {k} {v} {v}", "SREM {k} {v}", "SPOP {k}", "SPEXPIRE {k} {t} MEMBERS 1 {v}",
            "HSET {k} {f} {v}", "HDEL {k} {f}", "HINCRBY {k} {f} 1", "HPEXPIRE {k} {t} FIELDS 1 {f}",
            "HPERSIST {k} FIELDS 1 {f}", "ZADD {k} 1 {v}", "ZINCRBY {k} 2 {v}", "ZREM {k} {v}",
            "MSET {k} {v} {k} {L}", "BLESS SET {k} NO-EVICT", "BLESS CLEAR {k} NO-EVICT", "GET {k}",
            "HGETALL {k}", "SMEMBERS {k}", "SWAPDB {d} {d}", "FLUSHDB", "XADD {k} * f {v}", "PFADD {k} {v}",
            "SETBIT {k} 7 1", "SUNIONSTORE {k} {k} {k}", "LMOVE {k} {k} LEFT RIGHT", "SMOVE {k} {k} {v}",
            "EXPIRE {k} 0", "SETNX {k} {v}", "GETSET {k} {v}", "INCRBYFLOAT {k} 1.5", "HSETEX {k} PX {t} FIELDS 1 {f} {v}",
        ];

        fn line(rng: &mut rand::rngs::StdRng) -> String {
            let mut line = String::new();
            let t = TEMPLATES[rng.random_range(0..TEMPLATES.len())];
            for part in t.split_inclusive('}') {
                line.push_str(&match part.split_once('{') {
                    Some((text, "k}")) => format!("{text}k{}", rng.random_range(0..12)),
                    Some((text, "v}")) => format!("{text}v{}", rng.random_range(0..6)),
                    Some((text, "L}")) => format!("{text}{}", "L".repeat(rng.random_range(20..80))),
                    Some((text, "f}")) => format!("{text}f{}", rng.random_range(0..4)),
                    Some((text, "d}")) => format!("{text}{}", rng.random_range(0..4)),
                    Some((text, _)) => format!("{text}{}", rng.random_range(1..300)),
                    None => part.to_string(),
                });
            }
            line
        }

        let seeds = if cfg!(miri) { 10 } else { 400 };
        for seed in 0..seeds {
            let engine = Engine::new(Store::new(2));
            let store = engine.store();
            let mut rng = rand::rngs::StdRng::seed_from_u64(seed);
            let mut now = 1_000_000u64;
            for _ in 0..400 {
                let db = rng.random_range(0..4);
                let l = line(&mut rng);
                let args: Vec<Bytes> = l.split_whitespace().map(|p| Bytes::copy_from_slice(p.as_bytes())).collect();
                engine.execute_in(db, &args, now);
                now += rng.random_range(0..10);
            }
            let expected = cut(store);
            if rng.random_bool(0.3) {
                store.set_maxmemory_policy(EvictionPolicy::AllKeysRandom);
                store.set_maxmemory((store.used_memory() as f64 * 0.7) as u64 + 1);
            }
            let mut got = Snap::new();
            let mut cur_shard = 0usize;
            let mut capture = ShardCapture::new();
            let mut log = Vec::new();
            // Small slice size (2 entries) forces mutations (including SWAPDB,
            // FLUSHDB, growth, removals, evictions) right between slices!
            let slice_entries = if seed % 4 == 0 { 256 } else { 2 };
            for step in 0..400 {
                let db = rng.random_range(0..4);
                let l = if rng.random_ratio(1, 150) { "FLUSHALL".to_string() } else { line(&mut rng) };
                let args: Vec<Bytes> = l.split_whitespace().map(|p| Bytes::copy_from_slice(p.as_bytes())).collect();
                engine.execute_in(db, &args, now);
                log.push(format!("db{db} @{now}: {l}"));
                now += rng.random_range(0..10);
                if step % 37 == 0 {
                    store.sweep(now, 8);
                }
                // Advance one slice every ~15 steps starting at step 80 so both
                // shards undergo heavy mid-slice mutations.
                if step >= 80
                    && step % 15 == 0
                    && cur_shard < store.shard_count()
                    && step_capture(store, cur_shard, &mut capture, slice_entries, &mut got)
                {
                    cur_shard += 1;
                    capture = ShardCapture::new();
                }
            }
            while cur_shard < store.shard_count() {
                if step_capture(store, cur_shard, &mut capture, slice_entries, &mut got) {
                    cur_shard += 1;
                    capture = ShardCapture::new();
                }
            }
            assert_eq!(store.cow_memory(), 0, "seed {seed}: cow_memory leaked");
            store.set_maxmemory(0);
            if got != expected {
                let mut diff = Vec::new();
                for (k, v) in &expected {
                    if got.get(k) != Some(v) {
                        diff.push(format!("expected {:?} {:?} got {:?}", k, v, got.get(k)));
                    }
                }
                for (k, v) in &got {
                    if !expected.contains_key(k) {
                        diff.push(format!("extra {:?} {:?}", k, v));
                    }
                }
                panic!("seed {seed}: {} diffs\n{}\nlog:\n{}", diff.len(), diff.join("\n"), log.join("\n"));
            }
        }
    }

    #[test]
    fn slot_index_tracks_lifecycle_and_prepopulated_keys() {
        let store = Store::new(8);
        assert!(!store.is_slot_index_enabled());

        // Pre-populate keys before enabling the slot index.
        let slot_a = crate::cluster::key_hash_slot(b"{alpha}:1");
        let slot_b = crate::cluster::key_hash_slot(b"{beta}:1");
        assert_ne!(slot_a, slot_b);
        store.lock(b"{alpha}:1").set_string(b"{alpha}:1", b"v1", None);
        store.lock(b"{alpha}:2").set_string(b"{alpha}:2", b"v2", None);
        store.lock(b"{alpha}:exp").set_string(b"{alpha}:exp", b"v3", Some(10));
        store.lock(b"{beta}:1").set_string(b"{beta}:1", b"b1", None);

        store.enable_slot_index();
        assert!(store.is_slot_index_enabled());

        // At now=5, all 3 alpha keys are live; at now=20, expired key is filtered out.
        assert_eq!(store.count_keys_in_slot(slot_a, 5), 3);
        assert_eq!(store.count_keys_in_slot(slot_a, 20), 2);
        let mut got = store.get_keys_in_slot(slot_a, 10, 20);
        got.sort();
        assert_eq!(got, vec![Bytes::from_static(b"{alpha}:1"), Bytes::from_static(b"{alpha}:2")]);
        assert_eq!(store.get_keys_in_slot(slot_a, 1, 20).len(), 1);

        // Insert & overwrite (inline -> boxed triggers rebuild with new BlockAddr).
        store.lock(b"{alpha}:3").set_string(b"{alpha}:3", b"short", None);
        store.lock(b"{alpha}:3").set_string(b"{alpha}:3", &vec![b'x'; 1024], None);
        assert_eq!(store.count_keys_in_slot(slot_a, 20), 3);

        // SWAPDB exchanges slot indexes cleanly.
        store.swap_databases(0, 1, 20);
        assert_eq!(store.count_keys_in_slot(slot_a, 20), 0);
        assert_eq!(store.database(1).count_keys_in_slot(slot_a, 20), 3);
        store.swap_databases(0, 1, 20);
        assert_eq!(store.count_keys_in_slot(slot_a, 20), 3);

        // TRIMSLOTS removes only the requested range.
        let removed = store.trim_slots(&[(slot_a, slot_a)], 20);
        assert_eq!(removed.len(), 3);
        assert_eq!(store.count_keys_in_slot(slot_a, 20), 0);
        assert_eq!(store.count_keys_in_slot(slot_b, 20), 1);

        // clear() wipes the slot index.
        store.clear();
        assert_eq!(store.count_keys_in_slot(slot_b, 20), 0);
        assert!(store.get_keys_in_slot(slot_b, 10, 20).is_empty());
    }
}
