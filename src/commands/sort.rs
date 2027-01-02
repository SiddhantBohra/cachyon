//! `SORT` and `SORT_RO`.
//!
//! ```text
//! SORT key [BY pattern] [LIMIT offset count] [GET pattern [GET pattern ...]]
//!          [ASC|DESC] [ALPHA] [STORE destination]
//! ```
//!
//! The elements of a list, set or sorted set are ordered by themselves, or by
//! weights found in other keys (`BY weight_*`, `BY hash_*->field`), and
//! replied as they are or replaced by values from other keys (`GET`).
//!
//! # Order
//!
//! * Numeric (the default): by the element, or its weight, read as a double;
//!   a missing weight is 0. Equal numbers are ordered by the bytes of the
//!   element, so the order is total. One element or weight that is not a
//!   number fails the whole command.
//! * `ALPHA`: by the element or its weight as text; a missing weight sorts
//!   before every text. Redis compares with `strcoll`, and this server
//!   behaves as Redis does in the C locale, where that is a comparison of
//!   bytes that stops at the first NUL. With `STORE`, Redis compares all the
//!   bytes instead, and so does this.
//! * Elements that `ALPHA` cannot tell apart (equal or missing weights, or
//!   texts equal up to a NUL) are in no particular order in Redis, which
//!   leaves them to `qsort`. Here they keep the order they have in a list,
//!   and are ordered by their bytes in a set or a sorted set, so that a
//!   `STORE` replays from the journal to the same list.
//! * `BY` with a pattern that has no `*` asks for no sorting: a list keeps
//!   its order, a sorted set its order by score, both reversed by `DESC`,
//!   and only the `LIMIT` range is read. A set has no order of its own: it
//!   is replied in whatever order it is held in (not Redis's), except with
//!   `STORE`, where Redis sorts it as `ALPHA` so that the stored list does
//!   not depend on that order.
//!
//! # Locking
//!
//! The keys `BY` and `GET` read are named by the elements, so they are known
//! only once the sorted key has been read, and shards may not be locked one
//! after another. The command therefore runs in attempts. Each attempt takes
//! one [`Store::lock_many`] over the key, the destination and every shard it
//! has learnt it needs, reads the elements under it, and works out which
//! shards the patterns need for those elements. If it holds them all, the
//! whole command runs under that one lock, so the reply (and what `STORE`
//! writes) is one consistent snapshot. If not, it writes nothing, releases
//! everything, and tries again with the missing shards added. The shards an
//! attempt asks for only grow, so the next attempt succeeds unless the key
//! changed in between; after [`ATTEMPTS`] of them every shard is locked,
//! which cannot fail.
//!
//! The cost: a plain `SORT` (no pattern that names a key) takes one lock and
//! reads once, as any command does. With patterns, the elements are read
//! twice and each lookup key is built and hashed twice; with `LIMIT` as
//! well, `GET` is only looked up for the elements replied, which are known
//! after sorting, so the elements may be read and sorted a third time.
//! Other clients are held up only on the shards the command really reads.

use crate::commands::zsets::parse_score;
use crate::engine::{NOT_INTEGER, Reply, SYNTAX, WRONG_TYPE, c_str, parse_i64, wrong_arity};
use crate::resp::Resp;
use crate::store::{Locked, Store};
use crate::value::{Value, ValueRef};
use bytes::Bytes;
use std::cmp::Ordering;
use std::collections::VecDeque;

const NOT_A_DOUBLE: &str = "ERR One or more scores can't be converted into double";

/// How many times the command locks only the shards it believes it needs
/// before locking them all (see the module documentation). `BY`, `GET` and
/// `LIMIT` together need three when nothing changes under them.
const ATTEMPTS: usize = 4;

/// Run `name` (already upper-cased) if it is one of this module's commands;
/// return `None` if it is not.
pub(crate) fn dispatch(store: &Store, name: &[u8], args: &[Bytes], now: u64) -> Option<Reply> {
    let reply = match name {
        b"SORT" => sort(store, "sort", args, now, false),
        b"SORT_RO" => sort(store, "sort_ro", args, now, true),
        _ => return None,
    };
    Some(reply)
}

// ---------------------------------------------------------------------------
// Options
// ---------------------------------------------------------------------------

struct Options<'a> {
    desc: bool,
    alpha: bool,
    /// `LIMIT offset count`, as given; without one, everything.
    limit: (i64, i64),
    /// The last `BY` pattern.
    by: Option<&'a [u8]>,
    /// Some `BY` pattern had no `*`: do not sort.
    dont_sort: bool,
    get: Vec<Pattern<'a>>,
    store: Option<&'a Bytes>,
}

/// Read the options as Redis does: names are C strings compared without
/// case, they may repeat (the last `LIMIT`, `BY` and `STORE` win, `ASC` and
/// `DESC` undo each other, every `GET` counts), and the first thing wrong
/// is the error. `SORT_RO` does not know `STORE`.
fn parse_options(args: &[Bytes], read_only: bool) -> Result<Options<'_>, Resp> {
    let mut options = Options {
        desc: false,
        alpha: false,
        limit: (0, -1),
        by: None,
        dont_sort: false,
        get: Vec::new(),
        store: None,
    };
    let mut at = 0;
    while at < args.len() {
        let name = c_str(&args[at]);
        let is = |option: &[u8]| name.eq_ignore_ascii_case(option);
        let left = args.len() - at - 1;
        if is(b"ASC") {
            options.desc = false;
        } else if is(b"DESC") {
            options.desc = true;
        } else if is(b"ALPHA") {
            options.alpha = true;
        } else if is(b"LIMIT") && left >= 2 {
            let number = |arg: &Bytes| parse_i64(arg).ok_or_else(|| Resp::error(NOT_INTEGER));
            options.limit = (number(&args[at + 1])?, number(&args[at + 2])?);
            at += 2;
        } else if is(b"STORE") && left >= 1 && !read_only {
            options.store = Some(&args[at + 1]);
            at += 1;
        } else if is(b"BY") && left >= 1 {
            let pattern = &args[at + 1];
            options.by = Some(pattern);
            // Once a pattern without `*` was seen, a later one with it does
            // not bring sorting back.
            if !c_str(pattern).contains(&b'*') {
                options.dont_sort = true;
            }
            at += 1;
        } else if is(b"GET") && left >= 1 {
            options.get.push(Pattern::new(&args[at + 1]));
            at += 1;
        } else {
            return Err(Resp::error(SYNTAX));
        }
        at += 1;
    }
    Ok(options)
}

// ---------------------------------------------------------------------------
// Patterns
// ---------------------------------------------------------------------------

/// A `BY` or `GET` pattern, taken apart the way Redis's `lookupKeyByPattern`
/// reads it.
#[derive(Debug, PartialEq, Clone, Copy)]
enum Pattern<'a> {
    /// `#`: the element itself.
    Element,
    /// No `*`: names no key, so it finds nothing.
    Nothing,
    /// `prefix*suffix` or `prefix*suffix->field`: the string at the key made
    /// by putting the element in place of the first `*`, or that field of
    /// the hash there.
    Key {
        prefix: &'a [u8],
        suffix: &'a [u8],
        field: Option<&'a [u8]>,
    },
}

impl<'a> Pattern<'a> {
    /// Redis searches the pattern as a C string but copies it by its length:
    /// a `*` or `->` after a NUL is not seen, while the bytes after it still
    /// end up in the key or the field.
    fn new(pattern: &'a [u8]) -> Pattern<'a> {
        let text = c_str(pattern);
        if text == b"#" {
            return Pattern::Element;
        }
        let Some(star) = text.iter().position(|&byte| byte == b'*') else {
            return Pattern::Nothing;
        };
        let prefix = &pattern[..star];
        let rest = &pattern[star + 1..];
        // The first `->` after the `*` starts a field name, unless nothing
        // (or a NUL) follows it.
        let arrow = text[star + 1..].windows(2).position(|pair| pair == b"->");
        match arrow {
            Some(arrow) if rest.get(arrow + 2).is_some_and(|&byte| byte != 0) => Pattern::Key {
                prefix,
                suffix: &rest[..arrow],
                field: Some(&rest[arrow + 2..]),
            },
            _ => Pattern::Key { prefix, suffix: rest, field: None },
        }
    }

    /// Write the key this pattern names for `element` into `key`; false if
    /// it names none.
    fn key_for(&self, element: &[u8], key: &mut Vec<u8>) -> bool {
        let Pattern::Key { prefix, suffix, .. } = self else {
            return false;
        };
        key.clear();
        key.extend_from_slice(prefix);
        key.extend_from_slice(element);
        key.extend_from_slice(suffix);
        true
    }
}

// ---------------------------------------------------------------------------
// The locked shards
// ---------------------------------------------------------------------------

/// The shards one attempt holds.
struct Held<'a> {
    store: &'a Store,
    locked: Locked<'a>,
    /// Per shard: locked here.
    shards: Vec<bool>,
    now: u64,
    /// Scratch space for the keys the patterns name.
    key: Vec<u8>,
}

impl<'a> Held<'a> {
    /// Lock the shards of `keys`, or every shard if `all`.
    fn lock(store: &'a Store, keys: &[&[u8]], all: bool, now: u64) -> Held<'a> {
        let mut shards = vec![all; store.shard_count()];
        for key in keys {
            shards[store.shard_index(key)] = true;
        }
        let locked = if all { store.lock_all() } else { store.lock_many(keys) };
        Held { store, locked, shards, now, key: Vec::new() }
    }

    /// Note in `missing` the key `pattern` names for each of `elements`
    /// whose shard is not held (one key per shard is enough).
    fn check<'e>(
        &mut self,
        pattern: &Pattern<'_>,
        elements: impl Iterator<Item = &'e Bytes>,
        missing: &mut Vec<Bytes>,
    ) {
        if !matches!(pattern, Pattern::Key { .. }) || self.shards.iter().all(|&held| held) {
            return;
        }
        for element in elements {
            pattern.key_for(element, &mut self.key);
            let shard = self.store.shard_index(&self.key);
            if !self.shards[shard] {
                // Asked for from now on, so not noted twice.
                self.shards[shard] = true;
                missing.push(Bytes::copy_from_slice(&self.key));
            }
        }
    }

    /// What `pattern` finds for `element`, passed through `read`: the string
    /// at the key it names, or the field of the hash there. `None` if there
    /// is no such key or field, or the key holds another type. The key's
    /// shard must be held.
    fn lookup<T>(
        &mut self,
        pattern: &Pattern<'_>,
        element: &[u8],
        read: impl FnOnce(&[u8]) -> T,
    ) -> Option<T> {
        let Pattern::Key { field, .. } = pattern else {
            return None;
        };
        pattern.key_for(element, &mut self.key);
        match (self.locked.shard(&self.key).get(&self.key, self.now)?, field) {
            (ValueRef::String(text), None) => Some(read(text)),
            (ValueRef::Hash(hash), Some(field)) => hash.get(field).map(read),
            _ => None,
        }
    }
}

// ---------------------------------------------------------------------------
// The command
// ---------------------------------------------------------------------------

/// What kind of key is being sorted.
#[derive(PartialEq, Clone, Copy)]
enum Source {
    /// A list, or no key at all.
    List,
    Set,
    ZSet,
}

/// The part `start..end` of `len` elements that `LIMIT offset count` keeps:
/// a negative offset is 0 and a negative count is "all the rest".
fn limit_range(limit: (i64, i64), len: usize) -> (usize, usize) {
    let start = usize::try_from(limit.0.max(0)).unwrap_or(usize::MAX);
    if start >= len {
        return (0, 0);
    }
    let end = match usize::try_from(limit.1) {
        Ok(count) => start.saturating_add(count).min(len),
        Err(_) => len,
    };
    (start, end)
}

fn sort(store: &Store, name: &str, args: &[Bytes], now: u64, read_only: bool) -> Reply {
    let Some((key, rest)) = args.split_first() else {
        return Err(wrong_arity(name));
    };
    // Redis reads the options before it looks at the key.
    let options = parse_options(rest, read_only)?;

    // One key in each shard the patterns were found to need.
    let mut wanted: Vec<Bytes> = Vec::new();
    for attempt in 0..=ATTEMPTS {
        let mut keys: Vec<&[u8]> = Vec::with_capacity(2 + wanted.len());
        keys.push(key);
        keys.extend(options.store.map(|destination| &destination[..]));
        keys.extend(wanted.iter().map(|key| &key[..]));
        let mut held = Held::lock(store, &keys, attempt == ATTEMPTS, now);
        let mut missing = Vec::new();
        if let Some(reply) = attempt_sort(&mut held, key, &options, &mut missing)? {
            return Ok(reply);
        }
        debug_assert!(!missing.is_empty() && attempt < ATTEMPTS);
        drop(held);
        wanted.append(&mut missing);
    }
    // Not reached: the last attempt holds every shard and so misses none.
    Err(Resp::error("ERR SORT could not lock the keys it reads"))
}

/// Run the command under the shards `held`, or, if the patterns need a shard
/// that is not among them, change nothing, note a key of each such shard in
/// `missing` and return `None`.
fn attempt_sort(
    held: &mut Held<'_>,
    key: &Bytes,
    options: &Options<'_>,
    missing: &mut Vec<Bytes>,
) -> Result<Option<Resp>, Resp> {
    let now = held.now;
    let value = held.locked.shard(key).get(key, now);
    let source = match value {
        None | Some(ValueRef::List(_)) => Source::List,
        Some(ValueRef::Set(_)) => Source::Set,
        Some(ValueRef::ZSet(_)) => Source::ZSet,
        Some(_) => return Err(Resp::error(WRONG_TYPE)),
    };
    let (mut dont_sort, mut alpha, mut by) = (options.dont_sort, options.alpha, options.by);
    if dont_sort && source == Source::Set && options.store.is_some() {
        // A set has no order to keep, and what is stored must not depend on
        // how the set happens to be held.
        (dont_sort, alpha, by) = (false, true, None);
    }
    let by = by.filter(|_| !dont_sort).map(Pattern::new);

    // Read the elements: all of them to sort, or only the `LIMIT` range of
    // a list or a sorted set that keeps its order. `range` is then the part
    // of `elements` to reply.
    let len = match value {
        None => 0,
        Some(ValueRef::List(list)) => list.len(),
        Some(ValueRef::Set(set)) => set.len(),
        Some(ValueRef::ZSet(zset)) => zset.len(),
        Some(
            ValueRef::String(_)
                | ValueRef::Hash(_)
                | ValueRef::Stream(_)
                | ValueRef::Array(_)
                | ValueRef::VectorSet(_)
                | ValueRef::Json(_),
        ) => 0,
    };
    let (start, end) = limit_range(options.limit, len);
    let direct = dont_sort && source != Source::Set;
    let mut elements: Vec<Bytes> = match value {
        Some(ValueRef::List(list)) if direct && options.desc => {
            list.range(len - end..len - start).rev().cloned().collect()
        }
        Some(ValueRef::List(list)) if direct => list.range(start..end).cloned().collect(),
        Some(ValueRef::List(list)) => list.iter().cloned().collect(),
        Some(ValueRef::Set(set)) => set.iter().map(|member| member.to_bytes()).collect(),
        Some(ValueRef::ZSet(zset)) if direct && options.desc => {
            zset.range(len - end, len - start).rev().map(|(member, _)| member.clone()).collect()
        }
        Some(ValueRef::ZSet(zset)) if direct => {
            zset.range(start, end).map(|(member, _)| member.clone()).collect()
        }
        Some(ValueRef::ZSet(zset)) => zset.iter().map(|(member, _)| member.clone()).collect(),
        _ => Vec::new(),
    };
    let range = if direct { 0..elements.len() } else { start..end };

    // The weights are read for every element; `GET` only for those replied,
    // which are known before sorting only if that is all of them.
    if let Some(by) = &by {
        held.check(by, elements.iter(), missing);
    }
    let all_replied = range.len() == elements.len();
    if all_replied {
        for pattern in &options.get {
            held.check(pattern, elements.iter(), missing);
        }
    }
    if !missing.is_empty() {
        return Ok(None);
    }

    if !dont_sort {
        elements = sorted(held, elements, source, alpha, by.as_ref(), options)?;
        if !all_replied {
            for pattern in &options.get {
                held.check(pattern, elements[range.clone()].iter(), missing);
            }
            if !missing.is_empty() {
                return Ok(None);
            }
        }
    }

    // What is replied or stored: the elements, or what each `GET` finds for
    // each of them (`None` for nothing).
    let replied = &elements[range];
    let mut output: Vec<Option<Bytes>> =
        Vec::with_capacity(replied.len() * options.get.len().max(1));
    for element in replied {
        if options.get.is_empty() {
            output.push(Some(element.clone()));
        }
        for pattern in &options.get {
            output.push(match pattern {
                Pattern::Element => Some(element.clone()),
                Pattern::Nothing => None,
                Pattern::Key { .. } => held.lookup(pattern, element, Bytes::copy_from_slice),
            });
        }
    }
    let Some(destination) = options.store else {
        let items = output.into_iter().map(|item| item.map_or(Resp::Null, Resp::Bulk));
        return Ok(Some(Resp::Array(items.collect())));
    };
    // Stored as a list, with an empty string where a `GET` found nothing;
    // the destination's old value and expiry go, and an empty result leaves
    // no key. The elements are already allocations of their own.
    let stored = output.len();
    let shard = held.locked.shard(destination);
    if stored == 0 {
        shard.delete(destination, now);
    } else {
        let list: VecDeque<Bytes> = output.into_iter().map(Option::unwrap_or_default).collect();
        shard.settle_expired(destination, now);
        shard.set(destination, Value::List(list), None);
    }
    Ok(Some(Resp::Integer(stored as i64)))
}

/// `elements` in the order the options ask for (see the module
/// documentation). The shards of the keys `by` names must be held.
fn sorted(
    held: &mut Held<'_>,
    elements: Vec<Bytes>,
    source: Source,
    alpha: bool,
    by: Option<&Pattern<'_>>,
    options: &Options<'_>,
) -> Result<Vec<Bytes>, Resp> {
    let directed = |order: Ordering| if options.desc { order.reverse() } else { order };
    if !alpha {
        let mut bad = false;
        let mut scored: Vec<(f64, Bytes)> = Vec::with_capacity(elements.len());
        for element in elements {
            let score = match by {
                None => parse_score(&element),
                // A missing weight counts as 0.
                Some(by) => held.lookup(by, &element, parse_score).unwrap_or(Some(0.0)),
            };
            bad |= score.is_none();
            scored.push((score.unwrap_or(0.0), element));
        }
        if bad {
            return Err(Resp::error(NOT_A_DOUBLE));
        }
        // Scores are never NaN, and -0 ties with 0, as in Redis.
        scored.sort_unstable_by(|a, b| {
            directed(a.0.partial_cmp(&b.0).unwrap_or(Ordering::Equal).then_with(|| a.1.cmp(&b.1)))
        });
        return Ok(scored.into_iter().map(|(_, element)| element).collect());
    }

    // As `strcoll` in the C locale, or as `memcmp` when the result is stored.
    let whole = options.store.is_some();
    let text = |a: &[u8], b: &[u8]| if whole { a.cmp(b) } else { c_str(a).cmp(c_str(b)) };
    // Redis leaves ties to `qsort`. A list keeps its order (the sort below
    // is stable); a set or a sorted set has none worth keeping.
    let tie = |a: &Bytes, b: &Bytes| match source {
        Source::List => Ordering::Equal,
        Source::Set | Source::ZSet => a.cmp(b),
    };
    let Some(by) = by else {
        let mut elements = elements;
        elements.sort_by(|a, b| directed(text(a, b).then_with(|| tie(a, b))));
        return Ok(elements);
    };
    let mut weighted: Vec<(Option<Bytes>, Bytes)> = Vec::with_capacity(elements.len());
    for element in elements {
        let weight = held.lookup(by, &element, Bytes::copy_from_slice);
        weighted.push((weight, element));
    }
    weighted.sort_by(|a, b| {
        let order = match (&a.0, &b.0) {
            (None, None) => Ordering::Equal,
            (None, Some(_)) => Ordering::Less,
            (Some(_), None) => Ordering::Greater,
            (Some(a), Some(b)) => text(a, b),
        };
        directed(order.then_with(|| tie(&a.1, &b.1)))
    });
    Ok(weighted.into_iter().map(|(_, element)| element).collect())
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::commands::testutil::*;
    use crate::engine::Engine;

    fn raw(e: &Engine, args: &[&[u8]]) -> Resp {
        let args: Vec<Bytes> = args.iter().map(|arg| Bytes::copy_from_slice(arg)).collect();
        e.execute_at(&args, NOW)
    }

    fn items(items: &[Option<&str>]) -> Resp {
        Resp::Array(items.iter().map(|item| item.map_or(Resp::Null, bulk)).collect())
    }

    const SYNTAX_ERROR: &str = "ERR syntax error";

    #[test]
    fn numeric_order_and_ties() {
        let e = engine();
        run(&e, "RPUSH l 3 1 2 10 2");
        assert_eq!(run(&e, "SORT l"), bulks(&["1", "2", "2", "3", "10"]));
        assert_eq!(run(&e, "SORT l ASC"), bulks(&["1", "2", "2", "3", "10"]));
        assert_eq!(run(&e, "SORT l DESC"), bulks(&["10", "3", "2", "2", "1"]));
        assert_eq!(run(&e, "sort l asc desc"), bulks(&["10", "3", "2", "2", "1"]));
        assert_eq!(run(&e, "SORT l DESC ASC"), bulks(&["1", "2", "2", "3", "10"]));
        assert_eq!(run(&e, "SORT_RO l DESC"), bulks(&["10", "3", "2", "2", "1"]));
        assert_eq!(run(&e, "SORT missing"), Resp::Array(vec![]));
        assert_eq!(run(&e, "SORT_RO missing"), Resp::Array(vec![]));
        // Equal numbers are ordered by their bytes, both ways.
        run(&e, "RPUSH t 2 1 2.0 02 1 2");
        assert_eq!(run(&e, "SORT t"), bulks(&["1", "1", "02", "2", "2", "2.0"]));
        assert_eq!(run(&e, "SORT t DESC"), bulks(&["2.0", "2", "2", "02", "1", "1"]));
        run(&e, "RPUSH zeros -0 0 +0 0.0");
        assert_eq!(run(&e, "SORT zeros"), bulks(&["+0", "-0", "0", "0.0"]));
        // Sets and sorted sets sort the same way.
        run(&e, "SADD s 3 1 2");
        assert_eq!(run(&e, "SORT s"), bulks(&["1", "2", "3"]));
        assert_eq!(run(&e, "SORT s DESC"), bulks(&["3", "2", "1"]));
        run(&e, "ZADD z 3 10 2 20 1 30");
        assert_eq!(run(&e, "SORT z"), bulks(&["10", "20", "30"]));
        assert_eq!(run(&e, "SORT z DESC"), bulks(&["30", "20", "10"]));
    }

    /// What the reference accepts as a number, element by element.
    #[test]
    fn numbers_are_read_as_strtod_reads_them_without_spaces() {
        let e = engine();
        let sorts = |elements: &[&[u8]]| {
            raw(&e, &[b"DEL", b"n"]);
            let mut push: Vec<&[u8]> = vec![b"RPUSH", b"n", b"1"];
            push.extend_from_slice(elements);
            raw(&e, &push);
            !matches!(run(&e, "SORT n"), Resp::Error(_))
        };
        for good in [
            "1.5", "-2", "1e2", "0x10", "inf", "-inf", "infinity", "-Infinity", "+inf", "+5",
            ".5", "5.", "0x1p3", "1E2", "9223372036854775808", "4.9e-324", "2e-308",
        ] {
            assert!(sorts(&[good.as_bytes()]), "{good}");
        }
        for bad in [
            &b" 3"[..], b"3 ", b"1\0x", b"1e400", b"1e-400", b"\t\n3", b"-", b"+", b".", b"1e",
            b"0x", b"NAN", b"nan", b"1_0", b"", b"x",
        ] {
            assert!(!sorts(&[bad]), "{bad:?}");
        }
        raw(&e, &[b"DEL", b"n"]);
        run(&e, "RPUSH n infinity 1 -Infinity +inf +5 .5 5. 0x1p3 1E2");
        assert_eq!(
            run(&e, "SORT n"),
            bulks(&["-Infinity", ".5", "1", "+5", "5.", "0x1p3", "1E2", "+inf", "infinity"])
        );
        // The error comes whatever is asked for, unless nothing is sorted.
        run(&e, "RPUSH bad 3 1 x 2");
        let error = "ERR One or more scores can't be converted into double";
        assert!(is_error(&run(&e, "SORT bad"), error));
        assert!(is_error(&run(&e, "SORT bad LIMIT 0 0"), error));
        assert!(is_error(&run(&e, "SORT bad STORE d"), error));
        assert_eq!(run(&e, "EXISTS d"), Resp::Integer(0));
        assert_eq!(run(&e, "SORT bad ALPHA"), bulks(&["1", "2", "3", "x"]));
        assert_eq!(run(&e, "SORT bad BY nosort"), bulks(&["3", "1", "x", "2"]));
    }

    #[test]
    fn alpha_compares_bytes_as_the_c_locale_does() {
        let e = engine();
        run(&e, "RPUSH l b a B A aa a _ 1 10 2");
        raw(&e, &[b"RPUSH", b"l", b"", b"\xc3\xa9"]);
        let expected: Vec<&[u8]> =
            vec![b"", b"1", b"10", b"2", b"A", b"B", b"_", b"a", b"a", b"aa", b"b", b"\xc3\xa9"];
        let expected = |reverse: bool| {
            let mut items: Vec<Resp> =
                expected.iter().map(|item| Resp::Bulk(Bytes::copy_from_slice(item))).collect();
            if reverse {
                items.reverse();
            }
            Resp::Array(items)
        };
        assert_eq!(run(&e, "SORT l ALPHA"), expected(false));
        assert_eq!(run(&e, "SORT l ALPHA DESC"), expected(true));
        assert_eq!(run(&e, "SORT l ALPHA STORE d"), Resp::Integer(12));
        assert_eq!(run(&e, "LRANGE d 0 -1"), expected(false));

        // Without STORE the comparison stops at a NUL, and what it cannot
        // tell apart keeps its order; with STORE every byte counts.
        raw(&e, &[b"RPUSH", b"nul", b"a\0b", b"a\0a", b"a", b"a\0c", b"0"]);
        let list = |items: &[&[u8]]| {
            Resp::Array(items.iter().map(|item| Resp::Bulk(Bytes::copy_from_slice(item))).collect())
        };
        assert_eq!(run(&e, "SORT nul ALPHA"), list(&[b"0", b"a\0b", b"a\0a", b"a", b"a\0c"]));
        assert_eq!(run(&e, "SORT nul ALPHA DESC"), list(&[b"a\0b", b"a\0a", b"a", b"a\0c", b"0"]));
        assert_eq!(run(&e, "SORT nul ALPHA STORE d"), Resp::Integer(5));
        assert_eq!(run(&e, "LRANGE d 0 -1"), list(&[b"0", b"a", b"a\0a", b"a\0b", b"a\0c"]));
    }

    #[test]
    fn limit() {
        let e = engine();
        run(&e, "RPUSH l 3 1 2 10 2");
        assert_eq!(run(&e, "SORT l LIMIT 0 2"), bulks(&["1", "2"]));
        assert_eq!(run(&e, "SORT l LIMIT 1 2"), bulks(&["2", "2"]));
        assert_eq!(run(&e, "SORT l LIMIT 1 -1"), bulks(&["2", "2", "3", "10"]));
        assert_eq!(run(&e, "SORT l LIMIT -1 2"), bulks(&["1", "2"]));
        assert_eq!(run(&e, "SORT l LIMIT -3 -1"), bulks(&["1", "2", "2", "3", "10"]));
        assert_eq!(run(&e, "SORT l LIMIT 10 2"), Resp::Array(vec![]));
        assert_eq!(run(&e, "SORT l LIMIT 2 0"), Resp::Array(vec![]));
        assert_eq!(run(&e, "SORT l LIMIT 0 2 LIMIT 1 1"), bulks(&["2"]));
        assert_eq!(run(&e, "SORT l DESC LIMIT 1 2"), bulks(&["3", "2"]));
        assert_eq!(run(&e, "SORT_RO l DESC LIMIT 1 2"), bulks(&["3", "2"]));
        let max = i64::MAX;
        assert_eq!(run(&e, &format!("SORT l LIMIT 1 {max}")), bulks(&["2", "2", "3", "10"]));
        assert_eq!(run(&e, &format!("SORT l LIMIT {max} 1")), Resp::Array(vec![]));
        assert_eq!(run(&e, &format!("SORT l LIMIT {max} {max}")), Resp::Array(vec![]));
        let min = i64::MIN;
        assert_eq!(
            run(&e, &format!("SORT l LIMIT {min} {min}")),
            bulks(&["1", "2", "2", "3", "10"])
        );
        assert_eq!(run(&e, &format!("SORT l BY nosort LIMIT 1 {max}")), bulks(&["1", "2", "10", "2"]));
    }

    #[test]
    fn limit_range_follows_redis() {
        assert_eq!(limit_range((0, -1), 5), (0, 5));
        assert_eq!(limit_range((1, 2), 5), (1, 3));
        assert_eq!(limit_range((-4, 2), 5), (0, 2));
        assert_eq!(limit_range((4, 9), 5), (4, 5));
        assert_eq!(limit_range((5, 1), 5), (0, 0));
        assert_eq!(limit_range((2, 0), 5), (2, 2));
        assert_eq!(limit_range((0, 3), 0), (0, 0));
        assert_eq!(limit_range((i64::MAX, i64::MAX), 5), (0, 0));
        assert_eq!(limit_range((3, i64::MAX), 5), (3, 5));
    }

    #[test]
    fn by_nosort_keeps_the_order_of_lists_and_sorted_sets() {
        let e = engine();
        run(&e, "RPUSH l 3 1 2 4");
        assert_eq!(run(&e, "SORT l BY nosort"), bulks(&["3", "1", "2", "4"]));
        assert_eq!(run(&e, "SORT l BY nosort DESC"), bulks(&["4", "2", "1", "3"]));
        assert_eq!(run(&e, "SORT l BY nosort LIMIT 1 2"), bulks(&["1", "2"]));
        assert_eq!(run(&e, "SORT l BY nosort DESC LIMIT 1 2"), bulks(&["2", "1"]));
        assert_eq!(run(&e, "SORT l BY nosort DESC LIMIT 3 5"), bulks(&["3"]));
        assert_eq!(run(&e, "SORT l BY nosort LIMIT 4 1"), Resp::Array(vec![]));
        // Any pattern without `*` means no sorting, and stays in force.
        assert_eq!(run(&e, "SORT l BY w_* BY nostar"), bulks(&["3", "1", "2", "4"]));
        assert_eq!(run(&e, "SORT l BY nostar BY w_*"), bulks(&["3", "1", "2", "4"]));
        assert_eq!(run(&e, "SORT l BY ->f"), bulks(&["3", "1", "2", "4"]));
        assert_eq!(raw(&e, &[b"SORT", b"l", b"BY", b"p\0*"]), bulks(&["3", "1", "2", "4"]));

        run(&e, "ZADD z 3 a 2 b 1 c");
        assert_eq!(run(&e, "SORT z BY nosort"), bulks(&["c", "b", "a"]));
        assert_eq!(run(&e, "SORT z BY nosort DESC"), bulks(&["a", "b", "c"]));
        assert_eq!(run(&e, "SORT z BY nosort ALPHA"), bulks(&["c", "b", "a"]));
        assert_eq!(run(&e, "SORT z BY nosort LIMIT 1 1"), bulks(&["b"]));
        assert_eq!(run(&e, "SORT z BY nosort DESC LIMIT 0 2"), bulks(&["a", "b"]));
        assert_eq!(run(&e, "SORT z BY nosort DESC LIMIT 1 5"), bulks(&["b", "c"]));
        assert_eq!(run(&e, "SORT z BY nosort LIMIT -1 2"), bulks(&["c", "b"]));
        assert_eq!(run(&e, "SORT z BY nosort LIMIT 5 2"), Resp::Array(vec![]));
        assert_eq!(run(&e, "SORT z BY nosort LIMIT 1 0"), Resp::Array(vec![]));
        assert_eq!(run(&e, "SORT z BY nosort LIMIT 1 -5"), bulks(&["b", "a"]));
        assert_eq!(run(&e, "SORT z BY nosort DESC LIMIT 1 1 STORE d"), Resp::Integer(1));
        assert_eq!(run(&e, "LRANGE d 0 -1"), bulks(&["b"]));
        // Members that are not numbers are no error when nothing is sorted.
        assert!(is_error(&run(&e, "SORT z"), "ERR One or more scores"));
    }

    #[test]
    fn by_nosort_on_a_set() {
        let e = engine();
        run(&e, "SADD s c a b");
        // In no order of its own, but all of it.
        let Resp::Array(mut all) = run(&e, "SORT s BY nosort") else {
            panic!("not an array");
        };
        all.sort_by_key(|item| item.to_bytes());
        assert_eq!(Resp::Array(all), bulks(&["a", "b", "c"]));
        assert_eq!(run(&e, "SORT s BY nosort LIMIT 0 0"), Resp::Array(vec![]));
        // Stored, it is sorted as text so the list does not depend on chance.
        assert_eq!(run(&e, "SORT s BY nosort STORE d"), Resp::Integer(3));
        assert_eq!(run(&e, "LRANGE d 0 -1"), bulks(&["a", "b", "c"]));
        assert_eq!(run(&e, "SORT s BY nosort DESC STORE d"), Resp::Integer(3));
        assert_eq!(run(&e, "LRANGE d 0 -1"), bulks(&["c", "b", "a"]));
        assert_eq!(run(&e, "SORT s BY nosort DESC LIMIT 1 1 STORE d"), Resp::Integer(1));
        assert_eq!(run(&e, "LRANGE d 0 -1"), bulks(&["b"]));
        run(&e, "SADD numbers 3 1 2 10");
        assert_eq!(run(&e, "SORT numbers BY nosort STORE d"), Resp::Integer(4));
        assert_eq!(run(&e, "LRANGE d 0 -1"), bulks(&["1", "10", "2", "3"]));
    }

    #[test]
    fn by_weights() {
        let e = engine();
        run(&e, "RPUSH l 3 1 2 4");
        run(&e, "MSET w_1 30 w_2 10 w_3 20");
        // The missing weight of 4 counts as 0.
        assert_eq!(run(&e, "SORT l BY w_*"), bulks(&["4", "2", "3", "1"]));
        assert_eq!(run(&e, "SORT l BY w_* DESC"), bulks(&["1", "3", "2", "4"]));
        assert_eq!(run(&e, "SORT_RO l BY w_*"), bulks(&["4", "2", "3", "1"]));
        assert_eq!(run(&e, "SORT l BY w_* LIMIT 1 2"), bulks(&["2", "3"]));
        // As text, a missing weight comes first.
        assert_eq!(run(&e, "SORT l BY w_* ALPHA"), bulks(&["4", "2", "3", "1"]));
        run(&e, "MSET o_1 one o_2 two o_3 three o_4 four");
        assert_eq!(run(&e, "SORT l BY o_* ALPHA"), bulks(&["4", "1", "3", "2"]));
        assert_eq!(run(&e, "SORT l BY o_* ALPHA DESC"), bulks(&["2", "3", "1", "4"]));
        assert!(is_error(&run(&e, "SORT l BY o_*"), "ERR One or more scores"));
        // Hash fields.
        run(&e, "HSET h_1 f 9 name n1");
        run(&e, "HSET h_2 f 8 name n2");
        run(&e, "HSET h_3 f 7 name n3");
        assert_eq!(run(&e, "SORT l BY h_*->f"), bulks(&["4", "3", "2", "1"]));
        // A key of the wrong type is a missing weight: a hash without a
        // field, a string with one, a list.
        assert_eq!(run(&e, "SORT l BY h_*"), bulks(&["1", "2", "3", "4"]));
        assert_eq!(run(&e, "SORT l BY h_*->"), bulks(&["1", "2", "3", "4"]));
        assert_eq!(run(&e, "SORT l BY w_*->f"), bulks(&["1", "2", "3", "4"]));
        assert_eq!(run(&e, "SORT l BY h_*->f->g"), bulks(&["1", "2", "3", "4"]));
        run(&e, "RPUSH w_4 a");
        assert_eq!(run(&e, "SORT l BY w_*"), bulks(&["4", "2", "3", "1"]));
        run(&e, "DEL w_4");
        // Only the first `*` is replaced.
        run(&e, "MSET w_1_* 5 w_2_* 4 w_3_* 3 w_4_* 2");
        assert_eq!(run(&e, "SORT l BY w_*_*"), bulks(&["4", "3", "2", "1"]));
        // Equal weights fall back on the element's bytes.
        run(&e, "MSET w_1 1.5 w_2 1.5 w_3 1.5");
        assert_eq!(run(&e, "SORT l BY w_*"), bulks(&["4", "1", "2", "3"]));
        assert_eq!(run(&e, "SORT l BY w_* DESC"), bulks(&["3", "2", "1", "4"]));
        run(&e, "RPUSH big 3 1 2 4 5 6 7 8 9 10");
        run(&e, "MSET w_1 30 w_2 10 w_3 20");
        assert_eq!(run(&e, "SORT big BY w_* LIMIT 0 5"), bulks(&["10", "4", "5", "6", "7"]));
        // A weight that is no number is an error, as text it is fine.
        run(&e, "SET w_4 notnum");
        assert!(is_error(&run(&e, "SORT l BY w_*"), "ERR One or more scores"));
        assert_eq!(run(&e, "SORT l BY w_* ALPHA"), bulks(&["2", "3", "1", "4"]));
        run(&e, "SET w_4 x");
        raw(&e, &[b"SET", b"w_4", b" 5"]);
        assert!(is_error(&run(&e, "SORT l BY w_*"), "ERR One or more scores"));
        // Sets and sorted sets take weights too.
        run(&e, "DEL w_4");
        run(&e, "SADD s 3 1 2");
        assert_eq!(run(&e, "SORT s BY w_*"), bulks(&["2", "3", "1"]));
        run(&e, "ZADD z 1 3 2 1 3 2");
        assert_eq!(run(&e, "SORT z BY w_*"), bulks(&["2", "3", "1"]));
    }

    #[test]
    fn alpha_ties_keep_list_order_and_sort_sets_by_bytes() {
        let e = engine();
        run(&e, "RPUSH l 3 1 2 4");
        assert_eq!(run(&e, "SORT l BY missing_* ALPHA"), bulks(&["3", "1", "2", "4"]));
        assert_eq!(run(&e, "SORT l BY missing_* ALPHA DESC"), bulks(&["3", "1", "2", "4"]));
        run(&e, "MSET w_1 x w_2 x w_3 x w_4 a");
        assert_eq!(run(&e, "SORT l BY w_* ALPHA"), bulks(&["4", "3", "1", "2"]));
        assert_eq!(run(&e, "SORT l BY w_* ALPHA DESC"), bulks(&["3", "1", "2", "4"]));
        run(&e, "SADD s 3 1 2 4");
        assert_eq!(run(&e, "SORT s BY w_* ALPHA"), bulks(&["4", "1", "2", "3"]));
        assert_eq!(run(&e, "SORT s BY w_* ALPHA STORE d"), Resp::Integer(4));
        assert_eq!(run(&e, "LRANGE d 0 -1"), bulks(&["4", "1", "2", "3"]));
        run(&e, "ZADD z 9 3 8 1 7 2 6 4");
        assert_eq!(run(&e, "SORT z BY w_* ALPHA DESC"), bulks(&["3", "2", "1", "4"]));
    }

    #[test]
    fn get() {
        let e = engine();
        run(&e, "RPUSH l 3 1 2 4");
        run(&e, "MSET w_1 30 w_2 10 w_3 20");
        run(&e, "MSET o_1 one o_2 two o_3 three o_4 four");
        run(&e, "HSET h_1 f 9 name n1");
        run(&e, "HSET h_2 f 8 name n2");
        run(&e, "HSET h_3 f 7 name n3");
        assert_eq!(run(&e, "SORT l BY w_* GET o_*"), bulks(&["four", "two", "three", "one"]));
        assert_eq!(
            run(&e, "SORT l BY w_* GET # GET o_*"),
            bulks(&["4", "four", "2", "two", "3", "three", "1", "one"])
        );
        assert_eq!(run(&e, "SORT l GET #"), bulks(&["1", "2", "3", "4"]));
        assert_eq!(
            run(&e, "SORT l GET # GET #"),
            bulks(&["1", "1", "2", "2", "3", "3", "4", "4"])
        );
        assert_eq!(
            run(&e, "SORT l LIMIT 0 2 GET o_* GET h_*->name GET # GET nostar"),
            items(&[Some("one"), Some("n1"), Some("1"), None, Some("two"), Some("n2"), Some("2"), None])
        );
        assert_eq!(
            run(&e, "SORT l BY h_*->f GET h_*->name"),
            items(&[None, Some("n3"), Some("n2"), Some("n1")])
        );
        assert_eq!(
            run(&e, "SORT l BY h_*->f DESC LIMIT 1 2 GET h_*->name GET #"),
            bulks(&["n2", "2", "n3", "3"])
        );
        assert_eq!(run(&e, "SORT l BY nostar GET o_*"), bulks(&["three", "one", "two", "four"]));
        assert_eq!(
            run(&e, "SORT_RO l BY w_* GET o_* LIMIT 0 2 DESC ALPHA"),
            bulks(&["one", "three"])
        );
        // What finds nothing: a key of the wrong type, a field without a
        // hash, no `*`, anything after `#`.
        let nothing = items(&[None; 4]);
        for pattern in ["h_*", "h_*->", "h_*->f->g", "o_*->f", "#x", "##", "*", "*->*", "missing_*"] {
            assert_eq!(run(&e, &format!("SORT l GET {pattern}")), nothing, "{pattern}");
        }
        assert_eq!(raw(&e, &[b"SORT", b"l", b"GET", b"# "]), nothing);
        assert_eq!(raw(&e, &[b"SORT", b"l", b"GET", b"#\0x"]), bulks(&["1", "2", "3", "4"]));
        // `*` alone names the key called like the element, `*->*` its field `*`.
        run(&e, "MSET 1 x1 2 x2");
        assert_eq!(run(&e, "SORT l GET *"), items(&[Some("x1"), Some("x2"), None, None]));
        run(&e, "HSET h_1 * star");
        assert_eq!(run(&e, "SORT l GET h_*->*"), items(&[Some("star"), None, None, None]));
        // Sets and sorted sets.
        run(&e, "SADD s 3 1 2");
        assert_eq!(
            run(&e, "SORT s BY w_* GET # GET o_*"),
            bulks(&["2", "two", "3", "three", "1", "one"])
        );
        run(&e, "ZADD z 1 3 2 1 3 2");
        assert_eq!(run(&e, "SORT z BY nosort GET o_*"), bulks(&["three", "one", "two"]));
        assert_eq!(
            run(&e, "SORT z BY nosort DESC LIMIT 1 1 GET o_* GET #"),
            bulks(&["one", "1"])
        );
    }

    #[test]
    fn patterns_are_searched_as_c_strings_and_copied_whole() {
        use Pattern::*;
        assert_eq!(Pattern::new(b"#"), Element);
        assert_eq!(Pattern::new(b"#\0x"), Element);
        assert_eq!(Pattern::new(b"#x"), Nothing);
        assert_eq!(Pattern::new(b""), Nothing);
        assert_eq!(Pattern::new(b"p\0*"), Nothing);
        assert_eq!(Pattern::new(b"*"), Key { prefix: b"", suffix: b"", field: None });
        assert_eq!(Pattern::new(b"a*b*c"), Key { prefix: b"a", suffix: b"b*c", field: None });
        assert_eq!(Pattern::new(b"h_*->f"), Key { prefix: b"h_", suffix: b"", field: Some(b"f") });
        assert_eq!(
            Pattern::new(b"h*x->f->g"),
            Key { prefix: b"h", suffix: b"x", field: Some(b"f->g") }
        );
        // `->` before the `*`, at the very end, or before a NUL is no field.
        assert_eq!(Pattern::new(b"a->b*"), Key { prefix: b"a->b", suffix: b"", field: None });
        assert_eq!(Pattern::new(b"h*->"), Key { prefix: b"h", suffix: b"->", field: None });
        assert_eq!(Pattern::new(b"h*->\0g"), Key { prefix: b"h", suffix: b"->\0g", field: None });
        // Bytes after a NUL still belong to the key or the field.
        assert_eq!(Pattern::new(b"p*\0zz"), Key { prefix: b"p", suffix: b"\0zz", field: None });
        assert_eq!(
            Pattern::new(b"h*->f\0g"),
            Key { prefix: b"h", suffix: b"", field: Some(b"f\0g") }
        );
        assert_eq!(Pattern::new(b"h*\0->f"), Key { prefix: b"h", suffix: b"\0->f", field: None });

        let e = engine();
        run(&e, "RPUSH l 2 1");
        raw(&e, &[b"SET", b"p1\0zz", b"5"]);
        raw(&e, &[b"SET", b"p2\0zz", b"3"]);
        assert_eq!(raw(&e, &[b"SORT", b"l", b"BY", b"p*\0zz"]), bulks(&["2", "1"]));
        assert_eq!(raw(&e, &[b"SORT", b"l", b"GET", b"p*\0zz"]), bulks(&["5", "3"]));
        raw(&e, &[b"HSET", b"hh1", b"f\0g", b"v1"]);
        assert_eq!(
            raw(&e, &[b"SORT", b"l", b"GET", b"hh*->f\0g"]),
            items(&[Some("v1"), None])
        );
    }

    #[test]
    fn store() {
        let e = engine();
        run(&e, "RPUSH l 3 1 2 10 2");
        assert_eq!(run(&e, "SORT l STORE d"), Resp::Integer(5));
        assert_eq!(run(&e, "TYPE d"), Resp::simple("list"));
        assert_eq!(run(&e, "LRANGE d 0 -1"), bulks(&["1", "2", "2", "3", "10"]));
        // An empty result deletes the destination.
        assert_eq!(run(&e, "SORT l LIMIT 10 2 STORE d"), Resp::Integer(0));
        assert_eq!(run(&e, "EXISTS d"), Resp::Integer(0));
        assert_eq!(run(&e, "SORT missing STORE d"), Resp::Integer(0));
        // Any old value and its expiry are replaced.
        run(&e, "SET d old PX 100000");
        assert_eq!(run(&e, "SORT l STORE d"), Resp::Integer(5));
        assert_eq!(run(&e, "TYPE d"), Resp::simple("list"));
        assert_eq!(run(&e, "PTTL d"), Resp::Integer(-1));
        run(&e, "PEXPIRE d 100000");
        assert_eq!(run(&e, "SORT missing STORE d"), Resp::Integer(0));
        assert_eq!(run(&e, "EXISTS d"), Resp::Integer(0));
        // The last STORE wins.
        assert_eq!(run(&e, "SORT l STORE d STORE d2"), Resp::Integer(5));
        assert_eq!(run(&e, "EXISTS d d2"), Resp::Integer(1));
        // Onto the key itself, whatever its type; its expiry goes.
        run(&e, "PEXPIRE l 100000");
        assert_eq!(run(&e, "SORT l DESC STORE l"), Resp::Integer(5));
        assert_eq!(run(&e, "LRANGE l 0 -1"), bulks(&["10", "3", "2", "2", "1"]));
        assert_eq!(run(&e, "PTTL l"), Resp::Integer(-1));
        run(&e, "SADD s c a b");
        assert_eq!(run(&e, "SORT s ALPHA STORE s"), Resp::Integer(3));
        assert_eq!(run(&e, "TYPE s"), Resp::simple("list"));
        assert_eq!(run(&e, "LRANGE s 0 -1"), bulks(&["a", "b", "c"]));
        run(&e, "RPUSH one 1");
        assert_eq!(run(&e, "SORT one LIMIT 0 0 STORE one"), Resp::Integer(0));
        assert_eq!(run(&e, "EXISTS one"), Resp::Integer(0));
        // A GET that finds nothing stores an empty string.
        run(&e, "RPUSH g 2 1");
        run(&e, "SET o_1 one");
        assert_eq!(run(&e, "SORT g STORE d GET # GET o_* GET nostar"), Resp::Integer(6));
        assert_eq!(run(&e, "LRANGE d 0 -1"), bulks(&["1", "one", "", "2", "", ""]));
        assert_eq!(run(&e, "sort g by nosort get # limit 0 1 store d"), Resp::Integer(1));
        assert_eq!(run(&e, "LRANGE d 0 -1"), bulks(&["2"]));
    }

    #[test]
    fn errors() {
        let e = engine();
        assert!(is_error(&run(&e, "SORT"), "ERR wrong number of arguments for 'sort' command"));
        assert!(is_error(
            &run(&e, "SORT_RO"),
            "ERR wrong number of arguments for 'sort_ro' command"
        ));
        run(&e, "SET s v");
        run(&e, "HSET h a 1");
        run(&e, "RPUSH l 2 1");
        for key in ["missing", "s", "h", "l"] {
            for options in [
                "bogus", "LIMIT 0", "BY", "GET", "STORE", "GET # GET", "LIMIT 0 1 BY",
                "BY w_* GET o_* store",
            ] {
                let line = format!("SORT {key} {options}");
                assert!(is_error(&run(&e, &line), SYNTAX_ERROR), "{line}");
            }
            for options in ["LIMIT a b", "LIMIT 0 a", "LIMIT 1.5 2", "LIMIT 99999999999999999999 1"] {
                let line = format!("SORT {key} {options}");
                assert!(is_error(&run(&e, &line), NOT_INTEGER), "{line}");
            }
            // SORT_RO has no STORE.
            for options in ["STORE d", "BY nosort STORE d"] {
                let line = format!("SORT_RO {key} {options}");
                assert!(is_error(&run(&e, &line), SYNTAX_ERROR), "{line}");
            }
        }
        assert!(is_error(&raw(&e, &[b"SORT", b"l", b"LIMIT", b" 1", b"2"]), NOT_INTEGER));
        // The options are checked before the key's type.
        for line in ["SORT s", "SORT_RO s", "SORT h", "SORT h BY nosort", "SORT_RO h", "SORT s STORE d"] {
            assert!(is_error(&run(&e, line), "WRONGTYPE"), "{line}");
        }
        assert_eq!(run(&e, "EXISTS d"), Resp::Integer(0));
        // Option names are C strings.
        assert_eq!(raw(&e, &[b"SORT", b"l", b"LIMIT\0x", b"0", b"1"]), bulks(&["1"]));
        assert_eq!(raw(&e, &[b"SORT", b"l", b"ALPHA\0x", b"desc\0"]), bulks(&["2", "1"]));
        assert_eq!(raw(&e, &[b"SORT", b"l", b"BY\0x", b"nosort"]), bulks(&["2", "1"]));
    }

    /// The keys the patterns read are spread over every shard, far more of
    /// them than the first attempts lock.
    #[test]
    fn patterns_reach_keys_in_every_shard() {
        let e = Engine::new(Store::new(64));
        let count = 500;
        for i in 0..count {
            run(&e, &format!("RPUSH l {i}"));
            run(&e, &format!("SET w_{i} {}", count - i));
            run(&e, &format!("SET o_{i} v{i}"));
            run(&e, &format!("HSET h_{i} f f{i}"));
        }
        let Resp::Array(reply) = run(&e, "SORT l BY w_* GET # GET o_* GET h_*->f") else {
            panic!("not an array");
        };
        assert_eq!(reply.len(), 3 * count);
        for (rank, row) in reply.chunks(3).enumerate() {
            let i = count - 1 - rank;
            assert_eq!(row, [bulk(&i.to_string()), bulk(&format!("v{i}")), bulk(&format!("f{i}"))]);
        }
        assert_eq!(
            run(&e, "SORT l BY w_* LIMIT 2 2 GET o_* GET h_*->f"),
            bulks(&["v497", "f497", "v496", "f496"])
        );
        assert_eq!(run(&e, "SORT l BY w_* LIMIT 0 1 GET o_* STORE d"), Resp::Integer(1));
        assert_eq!(run(&e, "LRANGE d 0 -1"), bulks(&["v499"]));
        assert_eq!(run(&e, "SORT l DESC LIMIT 0 2 GET o_*"), bulks(&["v499", "v498"]));
    }

    /// While other clients rewrite the weights and the list, every reply is
    /// one consistent snapshot: all weights are rewritten together under one
    /// lock, so the order is either ascending or descending, never a mix.
    #[test]
    fn a_sort_with_patterns_sees_one_snapshot() {
        use std::sync::atomic::{AtomicBool, Ordering as AtomicOrdering};
        use std::sync::Arc;
        let e = Arc::new(Engine::new(Store::new(16)));
        let count = 40usize;
        let weights = |ascending: bool| {
            let mut line = String::from("MSET");
            for i in 0..count {
                let weight = if ascending { i } else { count - i };
                line.push_str(&format!(" w_{i} {weight} o_{i} {weight}"));
            }
            line
        };
        let elements: Vec<String> = (0..count).map(|i| i.to_string()).collect();
        run(&e, &format!("RPUSH l {}", elements.join(" ")));
        run(&e, &weights(true));
        let stop = Arc::new(AtomicBool::new(false));
        let writer = {
            let (e, stop) = (Arc::clone(&e), Arc::clone(&stop));
            let (up, down) = (weights(true), weights(false));
            std::thread::spawn(move || {
                let mut ascending = false;
                while !stop.load(AtomicOrdering::Relaxed) {
                    run(&e, if ascending { &up } else { &down });
                    ascending = !ascending;
                }
            })
        };
        for round in 0..300 {
            let Resp::Array(reply) = run(&e, "SORT l BY w_* GET # GET o_*") else {
                panic!("not an array");
            };
            let pairs: Vec<(usize, usize)> = reply
                .chunks(2)
                .map(|pair| {
                    let number = |item: &Resp| match item {
                        Resp::Bulk(text) => std::str::from_utf8(text).unwrap().parse().unwrap(),
                        other => panic!("unexpected {other:?}"),
                    };
                    (number(&pair[0]), number(&pair[1]))
                })
                .collect();
            let ascending: Vec<(usize, usize)> = (0..count).map(|i| (i, i)).collect();
            let descending: Vec<(usize, usize)> = (0..count).rev().map(|i| (i, count - i)).collect();
            assert!(pairs == ascending || pairs == descending, "round {round}: {pairs:?}");
        }
        stop.store(true, AtomicOrdering::Relaxed);
        writer.join().unwrap();
    }

    /// A journaled engine on a fresh directory, which is removed on drop.
    struct Journaled {
        dir: std::path::PathBuf,
    }

    impl Journaled {
        fn new(tag: &str) -> Journaled {
            let name = format!("cachyon-sort-{tag}-{}", std::process::id());
            let dir = std::env::temp_dir().join(name);
            let _ = std::fs::remove_dir_all(&dir);
            Journaled { dir }
        }

        fn open(&self) -> (Engine, std::sync::Arc<crate::journal::Journal>) {
            let mut engine = Engine::new(Store::new(4));
            let policy = crate::persist::FsyncPolicy::EverySec;
            let (journal, _) = crate::journal::Journal::open(&engine, &self.dir, policy, 0).unwrap();
            engine.set_journal(std::sync::Arc::clone(&journal));
            (engine, journal)
        }
    }

    impl Drop for Journaled {
        fn drop(&mut self) {
            let _ = std::fs::remove_dir_all(&self.dir);
        }
    }

    /// `SORT ... STORE` is logged as itself: replayed, with the clock at
    /// zero, it must find the same weights (one of which had expired when it
    /// ran) and store the same list. A SORT that writes nothing is not
    /// logged.
    #[test]
    fn sort_store_replays_from_the_journal() {
        let dir = Journaled::new("replay");
        let (e, journal) = dir.open();
        let records = || journal.dir().wal().stats().records;
        for line in [
            "RPUSH l 3 1 2 4",
            "MSET w_1 30 w_2 10 w_3 20 o_1 one o_2 two",
            "SET w_4 99 PX 10",
            "SADD s c a b d",
            "MSET t_a x t_b x t_c x",
            "ZADD z 1 c 2 b 3 a",
            "RPUSH gone 1",
        ] {
            assert!(!matches!(run_at(&e, NOW, line), Resp::Error(_)), "{line}");
        }
        // By now w_4 has expired, though nothing has removed it yet.
        let later = NOW + 1_000;
        for (line, stored) in [
            ("SORT l BY w_* GET # GET o_* STORE by", 8),
            ("SORT l DESC LIMIT 1 2 STORE numeric", 2),
            ("SORT s BY nosort STORE set", 4),
            ("SORT s BY t_* ALPHA DESC STORE ties", 4),
            ("SORT z BY nosort DESC LIMIT 0 2 STORE zset", 2),
            ("SORT l STORE l", 4),
            ("SORT missing STORE gone", 0),
        ] {
            assert_eq!(run_at(&e, later, line), Resp::Integer(stored), "{line}");
        }
        assert_eq!(
            run_at(&e, later, "LRANGE by 0 -1"),
            bulks(&["4", "", "2", "two", "3", "", "1", "one"])
        );
        assert_eq!(run_at(&e, later, "LRANGE ties 0 -1"), bulks(&["c", "b", "a", "d"]));
        let logged = records();
        for line in [
            "SORT l",
            "SORT_RO l BY w_* GET o_*",
            "SORT s BY nosort",
            "SORT missing STORE nothing",
            "SORT l LIMIT 9 9 STORE nothing",
            "SORT s STORE nothing",
            "SORT l STORE",
        ] {
            run_at(&e, later, line);
            assert_eq!(records(), logged, "{line}");
        }
        let everything = |e: &Engine| -> Vec<String> {
            ["by", "numeric", "set", "ties", "zset", "l", "gone", "nothing", "w_4"]
                .iter()
                .map(|key| format!("{key} = {:?}", run_at(e, later, &format!("LRANGE {key} 0 -1"))))
                .collect()
        };
        let before = everything(&e);
        journal.close().unwrap();
        drop((e, journal));
        let (recovered, journal) = dir.open();
        journal.close().unwrap();
        assert_eq!(everything(&recovered), before);
    }

    #[test]
    fn commands_of_other_modules_are_not_claimed() {
        let store = Store::new(1);
        assert!(dispatch(&store, b"SORTED", &[], NOW).is_none());
        assert!(dispatch(&store, b"LRANGE", &[], NOW).is_none());
    }
}
