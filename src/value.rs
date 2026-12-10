//! The data types a key can hold.

use bytes::Bytes;
use ordered_float::OrderedFloat;
use std::collections::{BTreeSet, HashMap, HashSet, VecDeque};

/// The value stored under one key.
#[derive(Debug, Clone, PartialEq)]
pub enum Value {
    String(Bytes),
    List(VecDeque<Bytes>),
    Hash(HashMap<Bytes, Bytes>),
    Set(HashSet<Bytes>),
    ZSet(ZSet),
}

impl Value {
    /// The name `TYPE` reports for this value.
    pub fn type_name(&self) -> &'static str {
        match self {
            Value::String(_) => "string",
            Value::List(_) => "list",
            Value::Hash(_) => "hash",
            Value::Set(_) => "set",
            Value::ZSet(_) => "zset",
        }
    }

    /// True for a collection with no elements. Such a key must be deleted,
    /// because an empty collection and a missing key are the same thing to
    /// clients. Strings are never "empty" in this sense.
    pub fn is_empty_collection(&self) -> bool {
        match self {
            Value::String(_) => false,
            Value::List(l) => l.is_empty(),
            Value::Hash(h) => h.is_empty(),
            Value::Set(s) => s.is_empty(),
            Value::ZSet(z) => z.is_empty(),
        }
    }
}

/// A sorted set: unique members, each with a score, ordered by
/// (score, member).
#[derive(Debug, Clone, Default, PartialEq)]
pub struct ZSet {
    scores: HashMap<Bytes, f64>,
    ordered: BTreeSet<(OrderedFloat<f64>, Bytes)>,
}

impl ZSet {
    pub fn new() -> ZSet {
        ZSet::default()
    }

    pub fn len(&self) -> usize {
        self.scores.len()
    }

    pub fn is_empty(&self) -> bool {
        self.scores.is_empty()
    }

    /// Set `member`'s score. Returns true if the member is new. The score must
    /// not be NaN; callers reject NaN before it gets here.
    pub fn insert(&mut self, member: Bytes, score: f64) -> bool {
        debug_assert!(!score.is_nan());
        match self.scores.insert(member.clone(), score) {
            Some(old) => {
                if old != score {
                    self.ordered.remove(&(OrderedFloat(old), member.clone()));
                    self.ordered.insert((OrderedFloat(score), member));
                }
                false
            }
            None => {
                self.ordered.insert((OrderedFloat(score), member));
                true
            }
        }
    }

    /// Remove `member`. Returns true if it was present.
    pub fn remove(&mut self, member: &[u8]) -> bool {
        match self.scores.remove_entry(member) {
            Some((key, score)) => {
                self.ordered.remove(&(OrderedFloat(score), key));
                true
            }
            None => false,
        }
    }

    pub fn score(&self, member: &[u8]) -> Option<f64> {
        self.scores.get(member).copied()
    }

    /// Add `delta` to `member`'s score (starting from 0 if absent) and return
    /// the new score, or `None` if the result would be NaN.
    pub fn incr(&mut self, member: Bytes, delta: f64) -> Option<f64> {
        let next = self.score(&member).unwrap_or(0.0) + delta;
        if next.is_nan() {
            return None;
        }
        self.insert(member, next);
        Some(next)
    }

    /// Zero-based position of `member` in ascending order.
    pub fn rank(&self, member: &[u8]) -> Option<usize> {
        let (key, score) = self.scores.get_key_value(member)?;
        let upto = (OrderedFloat(*score), key.clone());
        Some(self.ordered.range(..upto).count())
    }

    /// Members with their scores in ascending (score, member) order.
    pub fn iter(&self) -> impl DoubleEndedIterator<Item = (&Bytes, f64)> + ExactSizeIterator {
        self.ordered.iter().map(|(score, member)| (member, score.0))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn b(s: &'static str) -> Bytes {
        Bytes::from_static(s.as_bytes())
    }

    fn members(z: &ZSet) -> Vec<(&[u8], f64)> {
        z.iter().map(|(m, s)| (&m[..], s)).collect()
    }

    #[test]
    fn zset_orders_by_score_then_member() {
        let mut z = ZSet::new();
        assert!(z.insert(b("b"), 2.0));
        assert!(z.insert(b("a"), 2.0));
        assert!(z.insert(b("c"), 1.0));
        assert_eq!(
            members(&z),
            vec![(&b"c"[..], 1.0), (&b"a"[..], 2.0), (&b"b"[..], 2.0)]
        );
        assert_eq!(z.rank(b"c"), Some(0));
        assert_eq!(z.rank(b"b"), Some(2));
        assert_eq!(z.rank(b"zz"), None);
    }

    #[test]
    fn zset_update_moves_member() {
        let mut z = ZSet::new();
        z.insert(b("a"), 1.0);
        z.insert(b("b"), 2.0);
        assert!(!z.insert(b("a"), 3.0));
        assert_eq!(z.len(), 2);
        assert_eq!(members(&z), vec![(&b"b"[..], 2.0), (&b"a"[..], 3.0)]);
        assert_eq!(z.score(b"a"), Some(3.0));
    }

    #[test]
    fn zset_remove_and_incr() {
        let mut z = ZSet::new();
        assert_eq!(z.incr(b("a"), 1.5), Some(1.5));
        assert_eq!(z.incr(b("a"), 1.0), Some(2.5));
        assert_eq!(z.iter().len(), 1);
        assert!(z.remove(b"a"));
        assert!(!z.remove(b"a"));
        assert!(z.is_empty());
        assert_eq!(z.iter().count(), 0);

        z.insert(b("inf"), f64::INFINITY);
        assert_eq!(z.incr(b("inf"), f64::NEG_INFINITY), None);
        assert_eq!(z.score(b"inf"), Some(f64::INFINITY));
    }

    #[test]
    fn type_names_and_emptiness() {
        assert_eq!(Value::String(b("x")).type_name(), "string");
        assert_eq!(Value::ZSet(ZSet::new()).type_name(), "zset");
        assert!(!Value::String(Bytes::new()).is_empty_collection());
        assert!(Value::List(VecDeque::new()).is_empty_collection());
        assert!(Value::ZSet(ZSet::new()).is_empty_collection());
    }
}
