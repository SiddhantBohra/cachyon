//! List commands.

use crate::engine::{c_str, parse_i64, wrong_arity, Reply, NOT_INTEGER, SYNTAX, WRONG_TYPE};
use crate::commands::owned;
use crate::resp::Resp;
use crate::store::{Shard, Store};
use crate::value::{Value, ValueRef};
use bytes::Bytes;
use std::collections::VecDeque;

const COUNT_NOT_POSITIVE: &str = "ERR value is out of range, must be positive";
const NO_SUCH_KEY: &str = "ERR no such key";
const INDEX_OUT_OF_RANGE: &str = "ERR index out of range";
const RANK_ZERO: &str = "ERR RANK can't be zero: use 1 to start from the first match, 2 from the second ... or use negative to start from the end of the list";
const COUNT_NEGATIVE: &str = "ERR COUNT can't be negative";
const MAXLEN_NEGATIVE: &str = "ERR MAXLEN can't be negative";
/// A count or rank of `i64::MIN`: Redis negates it to count from the tail,
/// and refuses rather than overflow.
const BELOW_RANGE: &str =
    "ERR value is out of range, value must between -9223372036854775807 and 9223372036854775807";

/// Run `name` (already upper-cased) if it is one of this module's commands;
/// return `None` if it is not.
pub(crate) fn dispatch(store: &Store, name: &[u8], args: &[Bytes], now: u64) -> Option<Reply> {
    Some(match name {
        b"LPUSH" => push(store, "lpush", args, true, false, now),
        b"RPUSH" => push(store, "rpush", args, false, false, now),
        b"LPUSHX" => push(store, "lpushx", args, true, true, now),
        b"RPUSHX" => push(store, "rpushx", args, false, true, now),
        b"LPOP" => pop(store, "lpop", args, true, now),
        b"RPOP" => pop(store, "rpop", args, false, now),
        b"LRANGE" => lrange(store, args, now),
        b"LLEN" => llen(store, args, now),
        b"LINDEX" => lindex(store, args, now),
        b"LSET" => lset(store, args, now),
        b"LTRIM" => ltrim(store, args, now),
        b"LINSERT" => linsert(store, args, now),
        b"LREM" => lrem(store, args, now),
        b"LPOS" => lpos(store, args, now),
        b"LMOVE" => lmove(store, "lmove", args, true, now),
        b"RPOPLPUSH" => lmove(store, "rpoplpush", args, false, now),
        _ => return None,
    })
}

fn parse_index(text: &[u8]) -> Result<i64, Resp> {
    parse_i64(text).ok_or_else(|| Resp::error(NOT_INTEGER))
}

/// The position `index` names in a list of `len` elements (negative counts
/// from the end), or `None` if it is outside the list.
fn position(index: i64, len: usize) -> Option<usize> {
    let len = i64::try_from(len).ok()?;
    let at = if index < 0 {
        index.checked_add(len)?
    } else {
        index
    };
    (0..len).contains(&at).then_some(at as usize)
}

/// The half-open range of positions that `start..=stop` covers in a list of
/// `len` elements, clamped the way Redis does; `None` if it covers nothing.
fn clamp_range(start: i64, stop: i64, len: usize) -> Option<(usize, usize)> {
    let len = i64::try_from(len).ok()?;
    let from_end = |index: i64| {
        if index < 0 {
            index.saturating_add(len)
        } else {
            index
        }
    };
    // A start before the head means the head; a stop before the head means
    // nothing is covered.
    let start = from_end(start).max(0);
    let stop = from_end(stop).min(len - 1);
    (start <= stop).then(|| (start as usize, stop as usize + 1))
}

/// `LPUSH key value [value ...]` / `RPUSH key value [value ...]`, and their
/// `...X` forms, which leave a missing key missing and report 0.
fn push(
    store: &Store,
    name: &str,
    args: &[Bytes],
    front: bool,
    if_present: bool,
    now: u64,
) -> Reply {
    let [key, values @ ..] = args else {
        return Err(wrong_arity(name));
    };
    if values.is_empty() {
        return Err(wrong_arity(name));
    }
    let mut shard = store.lock(key);
    match shard.get(key, now) {
        None if if_present => return Ok(Resp::Integer(0)),
        None | Some(ValueRef::List(_)) => {}
        Some(_) => return Err(Resp::error(WRONG_TYPE)),
    }
    let Value::List(list) = shard.get_or_insert_with(key, now, || Value::List(VecDeque::new()))
    else {
        return Err(Resp::error(WRONG_TYPE));
    };
    for value in values {
        if front {
            list.push_front(owned(value));
        } else {
            list.push_back(owned(value));
        }
    }
    let len = list.len();
    shard.mark_changed();
    Ok(Resp::Integer(len as i64))
}

/// `LPOP key [count]` / `RPOP key [count]`
fn pop(store: &Store, name: &str, args: &[Bytes], front: bool, now: u64) -> Reply {
    let (key, count) = match args {
        [key] => (key, None),
        [key, count] => {
            let count = parse_i64(count)
                .and_then(|count| u64::try_from(count).ok())
                .ok_or_else(|| Resp::error(COUNT_NOT_POSITIVE))?;
            (key, Some(count))
        }
        _ => return Err(wrong_arity(name)),
    };
    let mut shard = store.lock(key);
    let list = match shard.get_mut(key, now) {
        None => {
            return Ok(match count {
                None => Resp::Null,
                Some(_) => Resp::NullArray,
            })
        }
        Some(Value::List(list)) => list,
        Some(_) => return Err(Resp::error(WRONG_TYPE)),
    };
    let mut take = || {
        if front {
            list.pop_front()
        } else {
            list.pop_back()
        }
    };
    let (reply, changed) = match count {
        None => {
            let value = take();
            let changed = value.is_some();
            (value.map_or(Resp::Null, Resp::Bulk), changed)
        }
        Some(count) => {
            let mut popped = Vec::new();
            for _ in 0..count {
                match take() {
                    Some(value) => popped.push(Resp::Bulk(value)),
                    None => break,
                }
            }
            let changed = !popped.is_empty();
            (Resp::Array(popped), changed)
        }
    };
    if changed {
        shard.mark_changed();
    }
    shard.remove_if_empty(key);
    Ok(reply)
}

/// `LRANGE key start stop`
fn lrange(store: &Store, args: &[Bytes], now: u64) -> Reply {
    let [key, start, stop] = args else {
        return Err(wrong_arity("lrange"));
    };
    let start = parse_index(start)?;
    let stop = parse_index(stop)?;
    let mut shard = store.lock(key);
    let list = match shard.get(key, now) {
        None => return Ok(Resp::Array(Vec::new())),
        Some(ValueRef::List(list)) => list,
        Some(_) => return Err(Resp::error(WRONG_TYPE)),
    };
    let items = match clamp_range(start, stop, list.len()) {
        Some((from, to)) => list.range(from..to).cloned().map(Resp::Bulk).collect(),
        None => Vec::new(),
    };
    Ok(Resp::Array(items))
}

/// `LLEN key`
fn llen(store: &Store, args: &[Bytes], now: u64) -> Reply {
    let [key] = args else {
        return Err(wrong_arity("llen"));
    };
    match store.lock(key).get(key, now) {
        None => Ok(Resp::Integer(0)),
        Some(ValueRef::List(list)) => Ok(Resp::Integer(list.len() as i64)),
        Some(_) => Err(Resp::error(WRONG_TYPE)),
    }
}

/// `LINDEX key index`
fn lindex(store: &Store, args: &[Bytes], now: u64) -> Reply {
    let [key, index] = args else {
        return Err(wrong_arity("lindex"));
    };
    // Redis looks the key up before it parses the index.
    let mut shard = store.lock(key);
    let list = match shard.get(key, now) {
        None => return Ok(Resp::Null),
        Some(ValueRef::List(list)) => list,
        Some(_) => return Err(Resp::error(WRONG_TYPE)),
    };
    let index = parse_index(index)?;
    Ok(position(index, list.len())
        .and_then(|at| list.get(at))
        .map_or(Resp::Null, |value| Resp::Bulk(value.clone())))
}

/// `LSET key index element`
fn lset(store: &Store, args: &[Bytes], now: u64) -> Reply {
    let [key, index, element] = args else {
        return Err(wrong_arity("lset"));
    };
    // Redis looks the key up before it parses the index.
    let mut shard = store.lock(key);
    let list = match shard.get_mut(key, now) {
        None => return Err(Resp::error(NO_SUCH_KEY)),
        Some(Value::List(list)) => list,
        Some(_) => return Err(Resp::error(WRONG_TYPE)),
    };
    let index = parse_index(index)?;
    let slot = position(index, list.len())
        .and_then(|at| list.get_mut(at))
        .ok_or_else(|| Resp::error(INDEX_OUT_OF_RANGE))?;
    *slot = owned(element);
    shard.mark_changed();
    Ok(Resp::ok())
}

/// `LTRIM key start stop`
fn ltrim(store: &Store, args: &[Bytes], now: u64) -> Reply {
    let [key, start, stop] = args else {
        return Err(wrong_arity("ltrim"));
    };
    let start = parse_index(start)?;
    let stop = parse_index(stop)?;
    let mut shard = store.lock(key);
    let list = match shard.get_mut(key, now) {
        None => return Ok(Resp::ok()),
        Some(Value::List(list)) => list,
        Some(_) => return Err(Resp::error(WRONG_TYPE)),
    };
    let before = list.len();
    match clamp_range(start, stop, list.len()) {
        Some((from, to)) => {
            list.truncate(to);
            list.drain(..from);
        }
        None => list.clear(),
    }
    if list.len() != before {
        shard.mark_changed();
    }
    shard.remove_if_empty(key);
    Ok(Resp::ok())
}

/// `LINSERT key BEFORE|AFTER pivot element`
fn linsert(store: &Store, args: &[Bytes], now: u64) -> Reply {
    let [key, before_after, pivot, element] = args else {
        return Err(wrong_arity("linsert"));
    };
    // Redis reads the keyword before it looks at the key, so a bad one is a
    // syntax error even on a missing key or one of another type.
    let before = if c_str(before_after).eq_ignore_ascii_case(b"before") {
        true
    } else if c_str(before_after).eq_ignore_ascii_case(b"after") {
        false
    } else {
        return Err(Resp::error(SYNTAX));
    };
    let mut shard = store.lock(key);
    let list = match shard.get_mut(key, now) {
        None => return Ok(Resp::Integer(0)),
        Some(Value::List(list)) => list,
        Some(_) => return Err(Resp::error(WRONG_TYPE)),
    };
    let Some(at) = list.iter().position(|value| value == pivot) else {
        return Ok(Resp::Integer(-1));
    };
    list.insert(if before { at } else { at + 1 }, owned(element));
    let len = list.len();
    shard.mark_changed();
    Ok(Resp::Integer(len as i64))
}

/// A count that may be negative, as `LREM` and `LPOS RANK` take it.
fn parse_signed(text: &[u8]) -> Result<i64, Resp> {
    match parse_i64(text) {
        None => Err(Resp::error(NOT_INTEGER)),
        Some(i64::MIN) => Err(Resp::error(BELOW_RANGE)),
        Some(count) => Ok(count),
    }
}

/// `LREM key count element`: remove up to `count` occurrences of `element`,
/// from the head if it is positive and from the tail if it is negative; 0
/// removes every one of them.
fn lrem(store: &Store, args: &[Bytes], now: u64) -> Reply {
    let [key, count, element] = args else {
        return Err(wrong_arity("lrem"));
    };
    // Redis reads the count before it looks at the key.
    let count = parse_signed(count)?;
    let mut shard = store.lock(key);
    let list = match shard.get_mut(key, now) {
        None => return Ok(Resp::Integer(0)),
        Some(Value::List(list)) => list,
        Some(_) => return Err(Resp::error(WRONG_TYPE)),
    };
    let limit = if count == 0 {
        u64::MAX
    } else {
        count.unsigned_abs()
    };
    let removed = remove_matches(list, element, limit, count >= 0) as i64;
    if removed > 0 {
        shard.mark_changed();
        shard.remove_if_empty(key);
    }
    Ok(Resp::Integer(removed))
}

/// Remove up to `limit` occurrences of `element`, the first ones if
/// `from_front` and the last ones otherwise. One pass, so the cost does not
/// grow with the number of removals.
fn remove_matches(
    list: &mut VecDeque<Bytes>,
    element: &Bytes,
    limit: u64,
    from_front: bool,
) -> usize {
    let total = list.iter().filter(|value| *value == element).count() as u64;
    // Occurrences to leave in place before the `limit` taken from the end.
    let skip = if from_front {
        0
    } else {
        total.saturating_sub(limit)
    };
    let mut seen = 0;
    let mut removed = 0;
    list.retain(|value| {
        if value != element {
            return true;
        }
        seen += 1;
        if seen > skip && removed < limit {
            removed += 1;
            false
        } else {
            true
        }
    });
    removed as usize
}

/// The options `LPOS` takes: the rank of the match to start at (negative
/// counts from the tail), how many matches to report (`None`: the first).
struct LposOptions {
    rank: i64,
    count: Option<i64>,
    maxlen: i64,
}

/// Read `[RANK rank] [COUNT count] [MAXLEN maxlen]`.
///
/// Redis reads a keyword before its value, and an option's own error before
/// the next option, so a bad value is reported ahead of a later syntax error
/// while a keyword with nothing after it is a syntax error. A repeated option
/// is accepted, and the last one wins.
fn lpos_options(options: &[Bytes]) -> Result<LposOptions, Resp> {
    let mut parsed = LposOptions {
        rank: 1,
        count: None,
        maxlen: 0,
    };
    let mut option = 0;
    while option < options.len() {
        let name = c_str(&options[option]);
        let Some(value) = options.get(option + 1) else {
            return Err(Resp::error(SYNTAX));
        };
        if name.eq_ignore_ascii_case(b"rank") {
            parsed.rank = parse_signed(value)?;
            if parsed.rank == 0 {
                return Err(Resp::error(RANK_ZERO));
            }
        } else if name.eq_ignore_ascii_case(b"count") {
            parsed.count = Some(parse_at_least_zero(value, COUNT_NEGATIVE)?);
        } else if name.eq_ignore_ascii_case(b"maxlen") {
            parsed.maxlen = parse_at_least_zero(value, MAXLEN_NEGATIVE)?;
        } else {
            return Err(Resp::error(SYNTAX));
        }
        option += 2;
    }
    Ok(parsed)
}

/// An option value that must not be negative, reported with `message` when it
/// is not a number or is below zero: Redis checks both with one message.
fn parse_at_least_zero(text: &[u8], message: &str) -> Result<i64, Resp> {
    parse_i64(text)
        .filter(|&value| value >= 0)
        .ok_or_else(|| Resp::error(message))
}

/// `LPOS key element [RANK rank] [COUNT count] [MAXLEN maxlen]`
///
/// RANK is the match to report (1: the first from the head, -1: the first
/// from the tail). COUNT reports that many matches as an array (0: all of
/// them) instead of just the one. MAXLEN examines only that many elements,
/// counted from the end the search starts at (0: no limit).
fn lpos(store: &Store, args: &[Bytes], now: u64) -> Reply {
    let [key, element, options @ ..] = args else {
        return Err(wrong_arity("lpos"));
    };
    // Redis reads the options before it looks at the key, so a bad option is
    // reported even on a missing key or one of another type.
    let options = lpos_options(options)?;
    let mut shard = store.lock(key);
    let list = match shard.get(key, now) {
        None => {
            return Ok(match options.count {
                None => Resp::Null,
                Some(_) => Resp::Array(Vec::new()),
            })
        }
        Some(ValueRef::List(list)) => list,
        Some(_) => return Err(Resp::error(WRONG_TYPE)),
    };
    let found = find_matches(list, element, &options);
    Ok(match options.count {
        None => found.first().map_or(Resp::Null, |&at| Resp::Integer(at)),
        Some(_) => Resp::Array(found.into_iter().map(Resp::Integer).collect()),
    })
}

/// The matches `LPOS` reports, as positions in `list`, in the order it met
/// them (which is from the tail for a negative rank).
fn find_matches(list: &VecDeque<Bytes>, element: &Bytes, options: &LposOptions) -> Vec<i64> {
    let len = list.len();
    let from_tail = options.rank < 0;
    // Matches to pass over before the one RANK names.
    let mut skip = options.rank.unsigned_abs() - 1;
    let want = match options.count {
        None => 1,
        Some(0) => usize::MAX,
        Some(count) => usize::try_from(count).unwrap_or(usize::MAX),
    };
    let window = if options.maxlen == 0 {
        usize::MAX
    } else {
        usize::try_from(options.maxlen).unwrap_or(usize::MAX)
    };
    let mut found = Vec::new();
    for step in 0..len.min(window) {
        let at = if from_tail { len - 1 - step } else { step };
        if list[at] != element {
            continue;
        }
        if skip > 0 {
            skip -= 1;
            continue;
        }
        found.push(at as i64);
        if found.len() == want {
            break;
        }
    }
    found
}

/// Whether `text` is `LEFT`, the head of the list, or `RIGHT`, the tail.
fn parse_side(text: &[u8]) -> Result<bool, Resp> {
    let text = c_str(text);
    if text.eq_ignore_ascii_case(b"left") {
        Ok(true)
    } else if text.eq_ignore_ascii_case(b"right") {
        Ok(false)
    } else {
        Err(Resp::error(SYNTAX))
    }
}

/// `LMOVE source destination LEFT|RIGHT LEFT|RIGHT`, and `RPOPLPUSH source
/// destination`, which is `LMOVE source destination RIGHT LEFT`.
///
/// Both keys are locked together, so the move is atomic even when they are in
/// different shards, and naming the same key twice is a rotation.
fn lmove(store: &Store, name: &str, args: &[Bytes], generic: bool, now: u64) -> Reply {
    let (source, destination, from_front, to_front) = if generic {
        let [source, destination, from, to] = args else {
            return Err(wrong_arity(name));
        };
        (source, destination, parse_side(from)?, parse_side(to)?)
    } else {
        let [source, destination] = args else {
            return Err(wrong_arity(name));
        };
        (source, destination, false, true)
    };
    let mut locked = store.lock_many(&[source, destination]);
    // The source is read first: a missing one moves nothing and is not an
    // error, whatever the destination holds.
    match locked.shard(source).get(source, now) {
        None => return Ok(Resp::Null),
        Some(ValueRef::List(_)) => {}
        Some(_) => return Err(Resp::error(WRONG_TYPE)),
    }
    if !matches!(
        locked.shard(destination).get(destination, now),
        None | Some(ValueRef::List(_))
    ) {
        return Err(Resp::error(WRONG_TYPE));
    }
    let Some(moved) = take_end(locked.shard(source), source, from_front, now) else {
        return Ok(Resp::Null);
    };
    push_end(
        locked.shard(destination),
        destination,
        to_front,
        moved.clone(),
        now,
    );
    // The source is emptied only after the push, so `LMOVE k k` keeps the key
    // and its expiry even when it held a single element.
    locked.shard(source).remove_if_empty(source);
    Ok(Resp::Bulk(moved))
}

/// Take the element at the head (`front`) or tail of the list under `key`,
/// keeping the key's expiry; `None` if there is no list there.
fn take_end(shard: &mut Shard, key: &[u8], front: bool, now: u64) -> Option<Bytes> {
    let list = match shard.get_mut(key, now) {
        Some(Value::List(list)) => list,
        _ => return None,
    };
    let taken = if front {
        list.pop_front()
    } else {
        list.pop_back()
    };
    if taken.is_some() {
        shard.mark_changed();
    }
    taken
}

/// Put `value` at the head (`front`) or tail of the list under `key`,
/// creating the key if it is missing; an existing key keeps its expiry.
fn push_end(shard: &mut Shard, key: &[u8], front: bool, value: Bytes, now: u64) {
    // The caller checked the key's type under this lock.
    let Value::List(list) = shard.get_or_insert_with(key, now, || Value::List(VecDeque::new()))
    else {
        return;
    };
    if front {
        list.push_front(value);
    } else {
        list.push_back(value);
    }
    shard.mark_changed();
}

#[cfg(test)]
mod tests {
    use crate::commands::testutil::{bulk, bulks, engine, is_error, run, run_at, NOW};
    use crate::engine::Engine;
    use crate::resp::Resp;

    const MIN: &str = "-9223372036854775808";
    const MAX: &str = "9223372036854775807";

    fn all(engine: &Engine, key: &str) -> Resp {
        run(engine, &format!("LRANGE {key} 0 -1"))
    }

    fn assert_wrong_type(reply: Resp) {
        assert!(
            is_error(
                &reply,
                "WRONGTYPE Operation against a key holding the wrong kind of value"
            ),
            "{reply:?}"
        );
    }

    fn assert_arity(engine: &Engine, line: &str, name: &str) {
        let expected = format!("ERR wrong number of arguments for '{name}' command");
        assert_eq!(run(engine, line), Resp::error(expected), "{line}");
    }

    #[test]
    fn push_order_and_length() {
        let e = engine();
        assert_eq!(run(&e, "LPUSH l a b c"), Resp::Integer(3));
        assert_eq!(all(&e, "l"), bulks(&["c", "b", "a"]));
        assert_eq!(run(&e, "RPUSH l x y"), Resp::Integer(5));
        assert_eq!(run(&e, "lpush l a a"), Resp::Integer(7));
        assert_eq!(all(&e, "l"), bulks(&["a", "a", "c", "b", "a", "x", "y"]));
        assert_eq!(run(&e, "LLEN l"), Resp::Integer(7));
    }

    #[test]
    fn llen_missing_key() {
        let e = engine();
        assert_eq!(run(&e, "LLEN nokey"), Resp::Integer(0));
    }

    #[test]
    fn pop_without_count() {
        let e = engine();
        run(&e, "RPUSH l a b c");
        assert_eq!(run(&e, "LPOP l"), bulk("a"));
        assert_eq!(run(&e, "RPOP l"), bulk("c"));
        assert_eq!(run(&e, "RPOP l"), bulk("b"));
        assert_eq!(run(&e, "EXISTS l"), Resp::Integer(0));
        assert_eq!(run(&e, "LPOP l"), Resp::Null);
        assert_eq!(run(&e, "RPOP l"), Resp::Null);
    }

    #[test]
    fn pop_with_count() {
        let e = engine();
        run(&e, "RPUSH l a b c d e");
        assert_eq!(run(&e, "LPOP l 2"), bulks(&["a", "b"]));
        assert_eq!(run(&e, "RPOP l 2"), bulks(&["e", "d"]));
        assert_eq!(run(&e, "LPOP l 0"), Resp::Array(Vec::new()));
        assert_eq!(run(&e, "LLEN l"), Resp::Integer(1));
        assert_eq!(run(&e, &format!("RPOP l {MAX}")), bulks(&["c"]));
        assert_eq!(run(&e, "EXISTS l"), Resp::Integer(0));
        assert_eq!(run(&e, "LPOP l 2"), Resp::NullArray);
        assert_eq!(run(&e, "RPOP l 0"), Resp::NullArray);
    }

    #[test]
    fn pop_count_errors_come_before_key_checks() {
        let e = engine();
        run(&e, "SET s x");
        run(&e, "RPUSH l a");
        let message = "ERR value is out of range, must be positive";
        for key in ["l", "s", "nokey"] {
            for count in ["-1", "abc", "-0", "+1", "99999999999999999999"] {
                for cmd in ["LPOP", "RPOP"] {
                    let line = format!("{cmd} {key} {count}");
                    assert_eq!(run(&e, &line), Resp::error(message), "{line}");
                }
            }
        }
        assert_eq!(all(&e, "l"), bulks(&["a"]));
    }

    #[test]
    fn lrange_clamps() {
        let e = engine();
        run(&e, "RPUSH l a b c d e");
        let empty = Resp::Array(Vec::new());
        assert_eq!(run(&e, "LRANGE l 1 3"), bulks(&["b", "c", "d"]));
        assert_eq!(run(&e, "LRANGE l -2 -1"), bulks(&["d", "e"]));
        assert_eq!(
            run(&e, "LRANGE l -100 100"),
            bulks(&["a", "b", "c", "d", "e"])
        );
        assert_eq!(
            run(&e, &format!("LRANGE l {MIN} {MAX}")),
            bulks(&["a", "b", "c", "d", "e"])
        );
        assert_eq!(run(&e, "LRANGE l 2 2"), bulks(&["c"]));
        assert_eq!(run(&e, "LRANGE l 3 1"), empty);
        assert_eq!(run(&e, "LRANGE l 100 200"), empty);
        assert_eq!(run(&e, "LRANGE l -200 -100"), empty);
        // A stop that lands exactly one before the head.
        assert_eq!(run(&e, "LRANGE l -100 -6"), empty);
        assert_eq!(run(&e, "LRANGE l 0 -6"), empty);
        assert_eq!(run(&e, "LRANGE l -100 -5"), bulks(&["a"]));
        assert_eq!(run(&e, "LRANGE l 4 100"), bulks(&["e"]));
        assert_eq!(run(&e, "LRANGE l 5 100"), empty);
        assert_eq!(run(&e, &format!("LRANGE l 1 {MIN}")), empty);
        assert_eq!(run(&e, &format!("LRANGE l {MAX} {MIN}")), empty);
        assert_eq!(run(&e, "LRANGE nokey 0 -1"), empty);
    }

    #[test]
    fn lindex_positions() {
        let e = engine();
        run(&e, "RPUSH l a b c");
        assert_eq!(run(&e, "LINDEX l 0"), bulk("a"));
        assert_eq!(run(&e, "LINDEX l -1"), bulk("c"));
        assert_eq!(run(&e, "LINDEX l -3"), bulk("a"));
        assert_eq!(run(&e, "LINDEX l 3"), Resp::Null);
        assert_eq!(run(&e, "LINDEX l -4"), Resp::Null);
        assert_eq!(run(&e, &format!("LINDEX l {MIN}")), Resp::Null);
        assert_eq!(run(&e, &format!("LINDEX l {MAX}")), Resp::Null);
        assert_eq!(run(&e, "LINDEX nokey 0"), Resp::Null);
    }

    #[test]
    fn lset_replaces_and_reports_errors() {
        let e = engine();
        run(&e, "RPUSH l a b c");
        assert_eq!(run(&e, "LSET l 0 A"), Resp::ok());
        assert_eq!(run(&e, "LSET l -1 C"), Resp::ok());
        assert_eq!(all(&e, "l"), bulks(&["A", "b", "C"]));
        for index in ["3", "-4", MIN, MAX] {
            let reply = run(&e, &format!("LSET l {index} z"));
            assert_eq!(reply, Resp::error("ERR index out of range"), "{index}");
        }
        assert_eq!(run(&e, "LSET nokey 0 z"), Resp::error("ERR no such key"));
        assert_eq!(run(&e, "EXISTS nokey"), Resp::Integer(0));
        assert_eq!(all(&e, "l"), bulks(&["A", "b", "C"]));
    }

    #[test]
    fn ltrim_keeps_the_range() {
        let e = engine();
        run(&e, "RPUSH l a b c d e");
        assert_eq!(run(&e, "LTRIM l -100 100"), Resp::ok());
        assert_eq!(run(&e, &format!("LTRIM l {MIN} {MAX}")), Resp::ok());
        assert_eq!(run(&e, "LLEN l"), Resp::Integer(5));
        assert_eq!(run(&e, "LTRIM l 1 -2"), Resp::ok());
        assert_eq!(all(&e, "l"), bulks(&["b", "c", "d"]));
        assert_eq!(run(&e, "LTRIM l 0 0"), Resp::ok());
        assert_eq!(all(&e, "l"), bulks(&["b"]));
        assert_eq!(run(&e, "LTRIM nokey 0 1"), Resp::ok());
        assert_eq!(run(&e, "EXISTS nokey"), Resp::Integer(0));
    }

    #[test]
    fn ltrim_to_nothing_deletes_the_key() {
        let e = engine();
        let max_min = format!("{MAX} {MIN}");
        for range in [
            "2 1",
            "100 200",
            "-200 -100",
            "-100 -4",
            "0 -4",
            "-1 0",
            "3 5",
            max_min.as_str(),
        ] {
            run(&e, "RPUSH l a b c");
            assert_eq!(run(&e, &format!("LTRIM l {range}")), Resp::ok(), "{range}");
            assert_eq!(run(&e, "EXISTS l"), Resp::Integer(0), "{range}");
            assert_eq!(run(&e, "DBSIZE"), Resp::Integer(0), "{range}");
        }
    }

    #[test]
    fn wrong_type_changes_nothing() {
        let e = engine();
        run(&e, "SET s x");
        for line in [
            "LPUSH s a",
            "RPUSH s a b",
            "LPOP s",
            "RPOP s",
            "LPOP s 0",
            "RPOP s 2",
            "LRANGE s 0 -1",
            "LLEN s",
            "LINDEX s 0",
            "LINDEX s notanumber",
            "LSET s 0 z",
            "LSET s notanumber z",
            "LTRIM s 0 1",
            "LTRIM s 5 1",
            "LPUSHX s a",
            "RPUSHX s a b",
            "LINSERT s before a b",
            "LREM s 0 a",
            "LPOS s a",
            "LPOS s a COUNT 0",
            "LMOVE s d left right",
            "LMOVE s s left right",
            "RPOPLPUSH s d",
        ] {
            assert_wrong_type(run(&e, line));
        }
        assert_eq!(run(&e, "GET s"), bulk("x"));
        assert_eq!(run(&e, "EXISTS d"), Resp::Integer(0));
    }

    #[test]
    fn index_arguments_must_be_integers() {
        let e = engine();
        run(&e, "SET s x");
        run(&e, "RPUSH l a b");
        let message = "ERR value is not an integer or out of range";
        for line in [
            // LRANGE and LTRIM parse before they look at the key.
            "LRANGE l a 1",
            "LRANGE l 0 b",
            "LRANGE l 0 99999999999999999999",
            "LRANGE nokey a 1",
            "LRANGE s a 1",
            "LTRIM l a 1",
            "LTRIM l 0 1.5",
            "LTRIM nokey a b",
            "LTRIM s a b",
            "LINDEX l x",
            "LSET l x z",
        ] {
            assert_eq!(run(&e, line), Resp::error(message), "{line}");
        }
        // LINDEX and LSET look at the key first.
        assert_eq!(run(&e, "LINDEX nokey x"), Resp::Null);
        assert_eq!(run(&e, "LSET nokey x z"), Resp::error("ERR no such key"));
        assert_eq!(all(&e, "l"), bulks(&["a", "b"]));
    }

    #[test]
    fn arity_errors() {
        let e = engine();
        assert_arity(&e, "LPUSH", "lpush");
        assert_arity(&e, "LPUSH k", "lpush");
        assert_arity(&e, "RPUSH k", "rpush");
        assert_arity(&e, "LPOP", "lpop");
        assert_arity(&e, "LPOP k 1 2", "lpop");
        assert_arity(&e, "RPOP", "rpop");
        assert_arity(&e, "RPOP k 1 2", "rpop");
        assert_arity(&e, "LRANGE k 0", "lrange");
        assert_arity(&e, "LRANGE k 0 1 2", "lrange");
        assert_arity(&e, "LLEN", "llen");
        assert_arity(&e, "LLEN k j", "llen");
        assert_arity(&e, "LINDEX k", "lindex");
        assert_arity(&e, "LINDEX k 0 1", "lindex");
        assert_arity(&e, "LSET k 0", "lset");
        assert_arity(&e, "LSET k 0 v w", "lset");
        assert_arity(&e, "LTRIM k 0", "ltrim");
        assert_arity(&e, "LTRIM k 0 1 2", "ltrim");
        assert_arity(&e, "LPUSHX", "lpushx");
        assert_arity(&e, "LPUSHX k", "lpushx");
        assert_arity(&e, "RPUSHX k", "rpushx");
        assert_arity(&e, "LINSERT", "linsert");
        assert_arity(&e, "LINSERT k before a", "linsert");
        assert_arity(&e, "LINSERT k before a b c", "linsert");
        assert_arity(&e, "LREM k 0", "lrem");
        assert_arity(&e, "LREM k 0 a b", "lrem");
        assert_arity(&e, "LPOS", "lpos");
        assert_arity(&e, "LPOS k", "lpos");
        assert_arity(&e, "LMOVE", "lmove");
        assert_arity(&e, "LMOVE k d", "lmove");
        assert_arity(&e, "LMOVE k d left", "lmove");
        assert_arity(&e, "LMOVE k d left right extra", "lmove");
        assert_arity(&e, "RPOPLPUSH", "rpoplpush");
        assert_arity(&e, "RPOPLPUSH k", "rpoplpush");
        assert_arity(&e, "RPOPLPUSH k d extra", "rpoplpush");
        assert_eq!(run(&e, "DBSIZE"), Resp::Integer(0));
    }

    #[test]
    fn modifying_keeps_the_expiry() {
        let e = engine();
        run(&e, "RPUSH l a b c d");
        assert_eq!(run(&e, "EXPIRE l 100"), Resp::Integer(1));
        run(&e, "RPUSH l e");
        run(&e, "LPUSH l z");
        run(&e, "LSET l 0 y");
        run(&e, "LPOP l");
        run(&e, "RPOP l 1");
        run(&e, "LTRIM l 1 -1");
        assert_eq!(all(&e, "l"), bulks(&["b", "c", "d"]));
        assert_eq!(run(&e, "TTL l"), Resp::Integer(100));
    }

    #[test]
    fn expired_list_is_missing() {
        let e = engine();
        run(&e, "RPUSH l a b");
        run(&e, "EXPIRE l 1");
        let later = NOW + 2000;
        assert_eq!(run_at(&e, later, "LLEN l"), Resp::Integer(0));
        assert_eq!(run_at(&e, later, "LPOP l 1"), Resp::NullArray);
        assert_eq!(
            run_at(&e, later, "LSET l 0 z"),
            Resp::error("ERR no such key")
        );
        assert_eq!(run_at(&e, later, "RPUSH l c"), Resp::Integer(1));
        assert_eq!(run_at(&e, later, "LRANGE l 0 -1"), bulks(&["c"]));
        assert_eq!(run_at(&e, later, "TTL l"), Resp::Integer(-1));
    }

    #[test]
    fn pushx_needs_a_live_key() {
        let e = engine();
        assert_eq!(run(&e, "LPUSHX nokey a b"), Resp::Integer(0));
        assert_eq!(run(&e, "RPUSHX nokey a"), Resp::Integer(0));
        assert_eq!(run(&e, "EXISTS nokey"), Resp::Integer(0));
        run(&e, "RPUSH l a b");
        assert_eq!(run(&e, "LPUSHX l x y"), Resp::Integer(4));
        assert_eq!(run(&e, "rpushx l z"), Resp::Integer(5));
        assert_eq!(all(&e, "l"), bulks(&["y", "x", "a", "b", "z"]));
        assert_eq!(run(&e, "EXPIRE l 100"), Resp::Integer(1));
        assert_eq!(run(&e, "LPUSHX l w"), Resp::Integer(6));
        assert_eq!(run(&e, "TTL l"), Resp::Integer(100));
        // An expired key is gone, so the push creates nothing.
        run(&e, "RPUSH old a");
        run(&e, "EXPIRE old 1");
        let later = NOW + 2000;
        assert_eq!(run_at(&e, later, "RPUSHX old b"), Resp::Integer(0));
        assert_eq!(run_at(&e, later, "EXISTS old"), Resp::Integer(0));
    }

    #[test]
    fn linsert_around_the_first_pivot() {
        let e = engine();
        assert_eq!(run(&e, "LINSERT nokey BEFORE a b"), Resp::Integer(0));
        assert_eq!(run(&e, "EXISTS nokey"), Resp::Integer(0));
        run(&e, "RPUSH l a b c b");
        assert_eq!(run(&e, "LINSERT l BEFORE b x"), Resp::Integer(5));
        assert_eq!(all(&e, "l"), bulks(&["a", "x", "b", "c", "b"]));
        assert_eq!(run(&e, "linsert l after c y"), Resp::Integer(6));
        assert_eq!(all(&e, "l"), bulks(&["a", "x", "b", "c", "y", "b"]));
        assert_eq!(run(&e, "LINSERT l before missing z"), Resp::Integer(-1));
        assert_eq!(all(&e, "l"), bulks(&["a", "x", "b", "c", "y", "b"]));
        // A bad keyword is a syntax error whatever the key holds.
        run(&e, "SET s v");
        for line in ["LINSERT l middle a z", "LINSERT nokey middle a z"] {
            assert_eq!(run(&e, line), Resp::error("ERR syntax error"), "{line}");
            assert_eq!(run(&e, "LINSERT s middle a z"), Resp::error("ERR syntax error"));
        }
    }

    #[test]
    fn lrem_removes_from_each_end() {
        let e = engine();
        assert_eq!(run(&e, "LREM nokey 0 a"), Resp::Integer(0));
        run(&e, "RPUSH l a b a c a d a");
        assert_eq!(run(&e, "LREM l 2 a"), Resp::Integer(2));
        assert_eq!(all(&e, "l"), bulks(&["b", "c", "a", "d", "a"]));
        assert_eq!(run(&e, "LREM l -1 a"), Resp::Integer(1));
        assert_eq!(all(&e, "l"), bulks(&["b", "c", "a", "d"]));
        assert_eq!(run(&e, "LREM l 0 a"), Resp::Integer(1));
        assert_eq!(all(&e, "l"), bulks(&["b", "c", "d"]));
        assert_eq!(run(&e, "LREM l 0 zz"), Resp::Integer(0));
    }

    #[test]
    fn lrem_empties_the_key() {
        let e = engine();
        run(&e, "RPUSH l x y x");
        assert_eq!(run(&e, "LREM l 0 x"), Resp::Integer(2));
        assert_eq!(run(&e, "LREM l 1 y"), Resp::Integer(1));
        assert_eq!(run(&e, "EXISTS l"), Resp::Integer(0));
        // Every element taken from the tail in one pass.
        run(&e, "RPUSH r x x x x");
        assert_eq!(run(&e, "LREM r -9223372036854775807 x"), Resp::Integer(4));
        assert_eq!(run(&e, "EXISTS r"), Resp::Integer(0));
    }

    #[test]
    fn lrem_reads_the_count_before_the_key() {
        let e = engine();
        run(&e, "SET s v");
        run(&e, "RPUSH l a");
        let not_integer = "ERR value is not an integer or out of range";
        let below_range =
            "ERR value is out of range, value must between -9223372036854775807 and 9223372036854775807";
        for key in ["l", "s", "nokey"] {
            for count in ["abc", "9223372036854775808", "-9223372036854775808"] {
                let expected = if count.starts_with('-') && count.len() > 19 {
                    below_range
                } else {
                    not_integer
                };
                let line = format!("LREM {key} {count} a");
                assert_eq!(run(&e, &line), Resp::error(expected), "{line}");
            }
        }
        assert_wrong_type(run(&e, "LREM s 0 a"));
        assert_eq!(all(&e, "l"), bulks(&["a"]));
    }

    fn ints(items: &[i64]) -> Resp {
        Resp::Array(items.iter().map(|&at| Resp::Integer(at)).collect())
    }

    #[test]
    fn lpos_rank_and_count() {
        let e = engine();
        run(&e, "RPUSH l a b c 1 2 3 c c");
        assert_eq!(run(&e, "LPOS l a"), Resp::Integer(0));
        assert_eq!(run(&e, "LPOS l c"), Resp::Integer(2));
        assert_eq!(run(&e, "LPOS l zz"), Resp::Null);
        assert_eq!(run(&e, "LPOS nokey c"), Resp::Null);
        assert_eq!(run(&e, "LPOS l c RANK 2"), Resp::Integer(6));
        assert_eq!(run(&e, "LPOS l c rank 3"), Resp::Integer(7));
        assert_eq!(run(&e, "LPOS l c RANK 4"), Resp::Null);
        assert_eq!(run(&e, "LPOS l c RANK -1"), Resp::Integer(7));
        assert_eq!(run(&e, "LPOS l c RANK -2"), Resp::Integer(6));
        assert_eq!(run(&e, "LPOS l c RANK -4"), Resp::Null);
        assert_eq!(run(&e, "LPOS l c COUNT 0"), ints(&[2, 6, 7]));
        assert_eq!(run(&e, "LPOS l c COUNT 2"), ints(&[2, 6]));
        assert_eq!(run(&e, "LPOS l c COUNT 10"), ints(&[2, 6, 7]));
        assert_eq!(run(&e, "LPOS l c COUNT 1"), ints(&[2]));
        assert_eq!(run(&e, "LPOS l c RANK -1 COUNT 0"), ints(&[7, 6, 2]));
        assert_eq!(run(&e, "LPOS l c RANK -2 COUNT 2"), ints(&[6, 2]));
        assert_eq!(run(&e, "LPOS l c RANK -3 COUNT 0"), ints(&[2]));
        assert_eq!(run(&e, "LPOS l zz COUNT 0"), ints(&[]));
        assert_eq!(run(&e, "LPOS nokey c COUNT 0"), ints(&[]));
        // A repeated option is accepted, and the last one wins.
        assert_eq!(run(&e, "LPOS l c RANK 1 RANK 3"), Resp::Integer(7));
        assert_eq!(run(&e, "LPOS l c COUNT 1 COUNT 0"), ints(&[2, 6, 7]));
    }

    #[test]
    fn lpos_maxlen_limits_the_scan() {
        let e = engine();
        run(&e, "RPUSH l a b c 1 2 3 c c");
        assert_eq!(run(&e, "LPOS l c MAXLEN 0"), Resp::Integer(2));
        assert_eq!(run(&e, "LPOS l c MAXLEN 3"), Resp::Integer(2));
        assert_eq!(run(&e, "LPOS l c MAXLEN 2"), Resp::Null);
        assert_eq!(run(&e, "LPOS l 1 MAXLEN 4"), Resp::Integer(3));
        assert_eq!(run(&e, "LPOS l 1 MAXLEN 3"), Resp::Null);
        // The count of examined elements starts at the end searched from.
        assert_eq!(run(&e, "LPOS l c RANK -1 MAXLEN 1"), Resp::Integer(7));
        assert_eq!(run(&e, "LPOS l c RANK -1 MAXLEN 2"), Resp::Integer(7));
        assert_eq!(run(&e, "LPOS l c RANK -3 MAXLEN 5"), Resp::Null);
        assert_eq!(run(&e, "LPOS l c RANK -3 MAXLEN 6"), Resp::Integer(2));
        assert_eq!(run(&e, "LPOS l c COUNT 0 MAXLEN 3"), ints(&[2]));
        assert_eq!(run(&e, "LPOS l c RANK 2 MAXLEN 6"), Resp::Null);
        assert_eq!(run(&e, "LPOS l c RANK 2 MAXLEN 7"), Resp::Integer(6));
    }

    #[test]
    fn lpos_option_errors() {
        let e = engine();
        run(&e, "RPUSH l a c");
        run(&e, "SET s v");
        let not_integer = "ERR value is not an integer or out of range";
        let rank_zero = "ERR RANK can't be zero: use 1 to start from the first match, 2 from the second ... or use negative to start from the end of the list";
        let count_negative = "ERR COUNT can't be negative";
        let maxlen_negative = "ERR MAXLEN can't be negative";
        let syntax = "ERR syntax error";
        for key in ["l", "s", "nokey"] {
            assert_eq!(run(&e, &format!("LPOS {key} c RANK 0")), Resp::error(rank_zero));
            assert_eq!(run(&e, &format!("LPOS {key} c RANK abc")), Resp::error(not_integer));
            assert_eq!(run(&e, &format!("LPOS {key} c COUNT -1")), Resp::error(count_negative));
            assert_eq!(run(&e, &format!("LPOS {key} c COUNT abc")), Resp::error(count_negative));
            assert_eq!(run(&e, &format!("LPOS {key} c MAXLEN -1")), Resp::error(maxlen_negative));
            assert_eq!(run(&e, &format!("LPOS {key} c MAXLEN abc")), Resp::error(maxlen_negative));
            assert_eq!(run(&e, &format!("LPOS {key} c RANK")), Resp::error(syntax));
            assert_eq!(run(&e, &format!("LPOS {key} c FOO 1")), Resp::error(syntax));
            assert_eq!(run(&e, &format!("LPOS {key} c FOO")), Resp::error(syntax));
        }
        // The first bad option is the one reported.
        assert_eq!(run(&e, "LPOS l c RANK 0 COUNT -1"), Resp::error(rank_zero));
        assert_eq!(run(&e, "LPOS l c COUNT -1 RANK 0"), Resp::error(count_negative));
        assert_eq!(run(&e, "LPOS l c MAXLEN -1 COUNT -1"), Resp::error(maxlen_negative));
        assert_eq!(all(&e, "l"), bulks(&["a", "c"]));
        assert_eq!(run(&e, "GET s"), bulk("v"));
    }

    #[test]
    fn lmove_moves_between_keys() {
        let e = engine();
        assert_eq!(run(&e, "LMOVE nokey d LEFT RIGHT"), Resp::Null);
        assert_eq!(run(&e, "EXISTS nokey d"), Resp::Integer(0));
        run(&e, "RPUSH src a b c");
        assert_eq!(run(&e, "LMOVE src dst LEFT RIGHT"), bulk("a"));
        assert_eq!(run(&e, "LMOVE src dst RIGHT LEFT"), bulk("c"));
        assert_eq!(all(&e, "src"), bulks(&["b"]));
        assert_eq!(all(&e, "dst"), bulks(&["c", "a"]));
        assert_eq!(run(&e, "lmove src dst right right"), bulk("b"));
        assert_eq!(all(&e, "dst"), bulks(&["c", "a", "b"]));
        assert_eq!(run(&e, "EXISTS src"), Resp::Integer(0));
        assert_eq!(run(&e, "TYPE dst"), Resp::simple("list"));
    }

    #[test]
    fn lmove_keeps_expiries() {
        let e = engine();
        run(&e, "RPUSH src a b c");
        run(&e, "EXPIRE src 100");
        run(&e, "RPUSH dst x");
        run(&e, "EXPIRE dst 200");
        run(&e, "LMOVE src dst LEFT RIGHT");
        assert_eq!(run(&e, "TTL src"), Resp::Integer(100));
        assert_eq!(run(&e, "TTL dst"), Resp::Integer(200));
        // A destination the move creates has no expiry.
        run(&e, "LMOVE src fresh RIGHT LEFT");
        assert_eq!(run(&e, "TTL fresh"), Resp::Integer(-1));
        assert_eq!(run(&e, "TTL src"), Resp::Integer(100));
    }

    #[test]
    fn lmove_with_the_same_key_rotates() {
        let e = engine();
        run(&e, "RPUSH l a b c");
        assert_eq!(run(&e, "LMOVE l l LEFT RIGHT"), bulk("a"));
        assert_eq!(all(&e, "l"), bulks(&["b", "c", "a"]));
        assert_eq!(run(&e, "LMOVE l l RIGHT LEFT"), bulk("a"));
        assert_eq!(all(&e, "l"), bulks(&["a", "b", "c"]));
        assert_eq!(run(&e, "LMOVE l l LEFT LEFT"), bulk("a"));
        assert_eq!(all(&e, "l"), bulks(&["a", "b", "c"]));
        // A single element keeps the key and its expiry.
        run(&e, "RPUSH one only");
        run(&e, "EXPIRE one 50");
        assert_eq!(run(&e, "LMOVE one one LEFT RIGHT"), bulk("only"));
        assert_eq!(run(&e, "TTL one"), Resp::Integer(50));
        assert_eq!(all(&e, "one"), bulks(&["only"]));
    }

    #[test]
    fn rpoplpush_is_right_to_left() {
        let e = engine();
        run(&e, "RPUSH src a b c");
        assert_eq!(run(&e, "RPOPLPUSH src dst"), bulk("c"));
        assert_eq!(run(&e, "RPOPLPUSH src dst"), bulk("b"));
        assert_eq!(all(&e, "dst"), bulks(&["b", "c"]));
        assert_eq!(run(&e, "RPOPLPUSH nokey dst"), Resp::Null);
        assert_eq!(run(&e, "EXISTS nokey"), Resp::Integer(0));
        run(&e, "RPUSH same a b");
        assert_eq!(run(&e, "RPOPLPUSH same same"), bulk("b"));
        assert_eq!(all(&e, "same"), bulks(&["b", "a"]));
    }

    #[test]
    fn lmove_errors() {
        let e = engine();
        run(&e, "RPUSH l a");
        run(&e, "SET s v");
        for line in [
            "LMOVE l dst UP RIGHT",
            "LMOVE l dst LEFT DOWN",
            "LMOVE nokey dst UP DOWN",
            "LMOVE l dst LEFT",
        ] {
            let expected = if line.ends_with("LEFT") {
                Resp::error("ERR wrong number of arguments for 'lmove' command")
            } else {
                Resp::error("ERR syntax error")
            };
            assert_eq!(run(&e, line), expected, "{line}");
        }
        // The directions are read, then the source, then the destination.
        assert_wrong_type(run(&e, "LMOVE s dst LEFT RIGHT"));
        assert_wrong_type(run(&e, "LMOVE l s LEFT RIGHT"));
        assert_wrong_type(run(&e, "LMOVE s s LEFT RIGHT"));
        assert_eq!(run(&e, "LMOVE nokey s LEFT RIGHT"), Resp::Null);
        assert_eq!(all(&e, "l"), bulks(&["a"]));
        assert_eq!(run(&e, "GET s"), bulk("v"));
        assert_eq!(run(&e, "EXISTS dst"), Resp::Integer(0));
    }
}
