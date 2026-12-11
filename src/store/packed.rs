//! A compact ordered set: sorted chunks of up to [`CHUNK`] values, filed in
//! a `BTreeMap` by a lower bound of each chunk.
//!
//! A std `BTreeSet` fills its nodes only about 60% when values arrive in
//! ascending order (a full leaf is split near its middle and its left half
//! never grows again), which is how block addresses and expiry times mostly
//! arrive. Here an insert that overflows a chunk at its end starts a new
//! chunk instead, so ascending inserts fill chunks completely; an insert
//! inside a full chunk first passes a value to a neighbour with room; and a
//! chunk's allocation grows in small steps. So a value costs little more
//! than its own size. Every operation is O(log n): one
//! map search, then a binary search and a move of at most [`CHUNK`] values
//! inside one chunk.

use std::collections::BTreeMap;
use std::ops::Bound::{Excluded, Unbounded};

/// The most values a chunk holds. Tests use a tiny chunk so that splits and
/// merges happen all the time.
#[cfg(not(test))]
const CHUNK: usize = 64;
#[cfg(test)]
pub(super) const CHUNK: usize = 4;

/// A chunk's room grows and shrinks by this many values at a time, so it
/// costs little more than the values it holds, unlike a `Vec` that doubles.
const STEP: usize = if CHUNK >= 8 { CHUNK / 8 } else { 1 };

/// Two neighbouring chunks are merged when together they hold at most this
/// many values, so any two neighbours hold more than half a chunk.
const HALF: usize = CHUNK / 2;

/// An ordered set of `T`.
///
/// Invariants: every chunk is non-empty, sorted, without duplicates, and
/// holds at most [`CHUNK`] values; every value of a chunk is at least the
/// chunk's key and less than the next chunk's key; any two neighbouring
/// chunks hold more than [`HALF`] values between them; `len` is the number
/// of values.
pub(super) struct Packed<T> {
    chunks: BTreeMap<T, Vec<T>>,
    len: usize,
}

impl<T> Default for Packed<T> {
    fn default() -> Packed<T> {
        Packed {
            chunks: BTreeMap::new(),
            len: 0,
        }
    }
}

impl<T: Ord + Copy> Packed<T> {
    pub(super) fn new() -> Packed<T> {
        Packed::default()
    }

    /// A set of the values of `sorted`, which must be sorted, without
    /// duplicates. Chunks come out full (but the last).
    pub(super) fn from_sorted(sorted: &[T]) -> Packed<T> {
        debug_assert!(sorted.windows(2).all(|pair| pair[0] < pair[1]));
        Packed {
            chunks: sorted
                .chunks(CHUNK)
                .map(|chunk| (chunk[0], chunk.to_vec()))
                .collect(),
            len: sorted.len(),
        }
    }

    pub(super) fn len(&self) -> usize {
        self.len
    }

    /// The key of the chunk where `value` belongs, if any chunk's key is at
    /// most `value`.
    fn chunk_of(&self, value: &T) -> Option<T> {
        self.chunks.range(..=value).next_back().map(|(&key, _)| key)
    }

    /// Add `value`. Returns false if it was already there.
    pub(super) fn insert(&mut self, value: T) -> bool {
        let key = match self.chunk_of(&value) {
            Some(key) => key,
            // Below every chunk's key: the first chunk takes it, filed
            // under it.
            None => match self.chunks.pop_first() {
                None => {
                    self.chunks.insert(value, vec![value]);
                    self.len += 1;
                    return true;
                }
                Some((_, chunk)) => {
                    self.chunks.insert(value, chunk);
                    value
                }
            },
        };
        let chunk = self.chunks.get_mut(&key).expect("the key was just found");
        let Err(at) = chunk.binary_search(&value) else {
            return false;
        };
        self.len += 1;
        if chunk.len() < CHUNK {
            grow(chunk).insert(at, value);
            return true;
        }
        if at == CHUNK {
            // An append to a full chunk: the value opens the next chunk,
            // or joins the front of it if it has room (so that no two
            // neighbours are both small).
            let next = self
                .chunks
                .range((Excluded(key), Unbounded))
                .next()
                .map(|(&next, chunk)| (next, chunk.len()));
            match next {
                Some((next, len)) if len < CHUNK => {
                    let mut chunk = self.chunks.remove(&next).expect("the key was just found");
                    grow(&mut chunk).insert(0, value);
                    self.chunks.insert(value, chunk);
                }
                _ => {
                    self.chunks.insert(value, vec![value]);
                }
            }
            return true;
        }
        // Inside a full chunk: pass a value on to a neighbour with room, as
        // a B*-tree does, so chunks stay well filled; split it only if both
        // neighbours are full.
        let next = self
            .chunks
            .range((Excluded(key), Unbounded))
            .next()
            .map(|(&next, chunk)| (next, chunk.len()));
        if let Some((next, _)) = next.filter(|&(_, len)| len < CHUNK) {
            let chunk = self.chunks.get_mut(&key).expect("the key was just found");
            let last = chunk.pop().expect("the chunk is full");
            chunk.insert(at, value);
            let mut moved = self.chunks.remove(&next).expect("the key was just found");
            grow(&mut moved).insert(0, last);
            self.chunks.insert(last, moved);
            return true;
        }
        let prev = self
            .chunks
            .range(..key)
            .next_back()
            .filter(|(_, chunk)| chunk.len() < CHUNK)
            .map(|(&prev, _)| prev);
        if let Some(prev) = prev {
            let chunk = self.chunks.get_mut(&key).expect("the key was just found");
            // A value below the chunk's first goes to the neighbour itself.
            let moved = if at == 0 {
                value
            } else {
                let first = chunk.remove(0);
                chunk.insert(at - 1, value);
                first
            };
            grow(self.chunks.get_mut(&prev).expect("found above")).push(moved);
            // The neighbour now reaches up to `moved`: the chunk is filed
            // above it, under its new first value.
            let chunk = self.chunks.remove(&key).expect("the key was just found");
            self.chunks.insert(chunk[0], chunk);
            return true;
        }
        let chunk = self.chunks.get_mut(&key).expect("the key was just found");
        let mut tail = chunk.split_off(CHUNK / 2);
        chunk.shrink_to(CHUNK / 2 + STEP);
        if at <= CHUNK / 2 {
            grow(chunk).insert(at, value);
        } else {
            grow(&mut tail).insert(at - CHUNK / 2, value);
        }
        self.chunks.insert(tail[0], tail);
        true
    }

    /// Remove `value`. Returns whether it was there.
    pub(super) fn remove(&mut self, value: &T) -> bool {
        let Some(key) = self.chunk_of(value) else {
            return false;
        };
        let chunk = self.chunks.get_mut(&key).expect("the key was just found");
        let Ok(at) = chunk.binary_search(value) else {
            return false;
        };
        chunk.remove(at);
        self.len -= 1;
        self.settle(key);
        true
    }

    /// Remove and return the greatest value.
    pub(super) fn pop_last(&mut self) -> Option<T> {
        let mut entry = self.chunks.last_entry()?;
        let value = entry.get_mut().pop().expect("chunks are never empty");
        let key = *entry.key();
        self.len -= 1;
        self.settle(key);
        Some(value)
    }

    /// After the chunk under `key` lost a value: merge it with a neighbour
    /// while the two hold at most [`HALF`] values, drop it if it is empty,
    /// and give back spare room.
    fn settle(&mut self, mut key: T) {
        // A chunk holding at least half a chunk's values makes more than
        // half with any (non-empty) neighbour: nothing to merge.
        let chunk = self.chunks.get_mut(&key).expect("the chunk exists");
        if chunk.len() >= HALF.max(1) {
            if chunk.capacity() > chunk.len() + 2 * STEP {
                chunk.shrink_to(chunk.len() + STEP);
            }
            return;
        }
        loop {
            let len = self.chunks[&key].len();
            let before = self.chunks.range(..key).next_back();
            if let Some((&prev, chunk)) = before {
                if chunk.len() + len <= HALF {
                    let moved = self.chunks.remove(&key).expect("the chunk exists");
                    let into = self.chunks.get_mut(&prev).expect("found above");
                    into.reserve_exact(moved.len());
                    into.extend(moved);
                    key = prev;
                    continue;
                }
            }
            let after = self
                .chunks
                .range((Excluded(key), Unbounded))
                .next();
            if let Some((&next, chunk)) = after {
                if len + chunk.len() <= HALF {
                    let moved = self.chunks.remove(&next).expect("found above");
                    let into = self.chunks.get_mut(&key).expect("the chunk exists");
                    into.reserve_exact(moved.len());
                    into.extend(moved);
                    continue;
                }
            }
            break;
        }
        let chunk = self.chunks.get_mut(&key).expect("the chunk exists");
        if chunk.is_empty() {
            self.chunks.remove(&key);
        } else if chunk.capacity() > chunk.len() + 2 * STEP {
            chunk.shrink_to(chunk.len() + STEP);
        }
    }

    /// The least value.
    pub(super) fn first(&self) -> Option<T> {
        self.chunks.first_key_value().map(|(_, chunk)| chunk[0])
    }

    /// Remove and return the least value.
    pub(super) fn pop_first(&mut self) -> Option<T> {
        let mut entry = self.chunks.first_entry()?;
        let value = entry.get_mut().remove(0);
        let key = *entry.key();
        self.len -= 1;
        self.settle(key);
        Some(value)
    }

    /// The values from the least at least `bound` up.
    pub(super) fn iter_from(&self, bound: &T) -> impl Iterator<Item = T> + '_ {
        let mut chunks = match self.chunk_of(bound) {
            Some(key) => self.chunks.range(key..),
            None => self.chunks.range(..),
        };
        let first = chunks.next().map(|(_, chunk)| {
            let at = chunk.partition_point(|value| value < bound);
            &chunk[at..]
        });
        first
            .into_iter()
            .chain(chunks.map(|(_, chunk)| chunk.as_slice()))
            .flatten()
            .copied()
    }

    /// How many values pass `pred`, which must hold for every value below
    /// one that passes. Costs a step per chunk of values that pass.
    pub(super) fn count_while(&self, mut pred: impl FnMut(&T) -> bool) -> usize {
        let mut count = 0;
        for chunk in self.chunks.values() {
            if pred(chunk.last().expect("chunks are never empty")) {
                count += chunk.len();
            } else {
                return count + chunk.partition_point(&mut pred);
            }
        }
        count
    }

    pub(super) fn iter(&self) -> impl Iterator<Item = T> + '_ {
        self.chunks.values().flatten().copied()
    }

    /// Check every invariant.
    #[cfg(test)]
    pub(super) fn check(&self) {
        let mut count = 0;
        let mut last: Option<(T, usize)> = None;
        let mut bound: Option<T> = None;
        for (&key, chunk) in &self.chunks {
            assert!(!chunk.is_empty() && chunk.len() <= CHUNK);
            assert!(chunk.windows(2).all(|pair| pair[0] < pair[1]));
            assert!(chunk[0] >= key, "a value below its chunk's key");
            if let Some(below) = bound {
                assert!(below < key, "chunks out of order");
            }
            if let Some((_, len)) = last {
                assert!(len + chunk.len() > HALF, "two small neighbours");
            }
            bound = chunk.last().copied();
            last = Some((key, chunk.len()));
            count += chunk.len();
        }
        assert_eq!(count, self.len);
    }
}

/// `chunk`, with room for one more value.
fn grow<T>(chunk: &mut Vec<T>) -> &mut Vec<T> {
    if chunk.len() == chunk.capacity() {
        chunk.reserve_exact(STEP);
    }
    chunk
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::collections::BTreeSet;

    #[test]
    fn packed_matches_a_btreeset() {
        let mut seed = 0x2545_F491_4F6C_DD1Du64;
        let mut rng = move |n: u64| {
            seed ^= seed << 13;
            seed ^= seed >> 7;
            seed ^= seed << 17;
            seed % n
        };
        for range in [8, 40, 300] {
            let mut set = Packed::new();
            let mut model = BTreeSet::new();
            let mut ascending = 0;
            for _ in 0..20_000 {
                let probe = rng(range);
                assert!(set.iter_from(&probe).take(9).eq(model.range(probe..).take(9).copied()));
                assert_eq!(set.count_while(|&v| v < probe), model.range(..probe).count());
                assert_eq!(set.first(), model.first().copied());
                match rng(9) {
                    0..=2 => {
                        let value = rng(range);
                        assert_eq!(set.insert(value), model.insert(value));
                    }
                    3 => {
                        // Runs of ascending values, as addresses mostly come.
                        ascending = ascending.max(model.last().map_or(0, |&v| v + 1));
                        assert!(set.insert(ascending));
                        assert!(model.insert(ascending));
                    }
                    4..=6 => {
                        let value = rng(range);
                        assert_eq!(set.remove(&value), model.remove(&value));
                    }
                    7 => assert_eq!(set.pop_last(), model.pop_last()),
                    _ => assert_eq!(set.pop_first(), model.pop_first()),
                }
                set.check();
                assert_eq!(set.len(), model.len());
                assert!(set.iter().eq(model.iter().copied()));
            }
            while set.pop_first().is_some() {}
            set.check();
            assert_eq!(set.len(), 0);
        }
    }

    #[test]
    fn from_sorted_and_ascending_inserts_fill_chunks() {
        for n in 0..40u32 {
            let values: Vec<u32> = (0..n).collect();
            let set = Packed::from_sorted(&values);
            set.check();
            assert!(set.iter().eq(values.iter().copied()));
            let mut grown = Packed::new();
            for &value in &values {
                assert!(grown.insert(value));
            }
            grown.check();
            assert_eq!(grown.chunks.len(), (n as usize).div_ceil(CHUNK));
        }
    }
}
