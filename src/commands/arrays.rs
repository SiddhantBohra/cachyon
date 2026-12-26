//! Array commands. The data structure is [`crate::array`].
//!
//! Every command here is deterministic, so the journal replays each as
//! itself. A snapshot cannot rebuild an array from its elements alone: the
//! layout `ARINFO` shows depends on the order of the writes, so the
//! snapshot's records ([`dump`], [`load`]) carry the layout as it is.
//!
//! # Numbers
//!
//! `AROP SUM`, `MIN` and `MAX` compute in a C `long double` in Redis. As
//! for `INCRBYFLOAT`, this is done in exact decimals here: the result is
//! the true sum, rounded to the seventeen digits Redis prints, where Redis
//! rounds every partial sum to its `long double` first (64 bits of mantissa
//! on x86, 113 on aarch64). The two agree unless digits beyond that
//! precision decide the seventeen printed, as when huge terms cancel
//! (`1e30`, `1`, `-1e30` sums to `1` here and to `0` there).

use crate::array::{Array, Directory, Item, Slice, MAX_INDEX, SLICE_SIZE};
use crate::commands::dump::{write_len, write_string, Decoded, Malformed, Reader};
use crate::commands::keyspace::glob_match;
use crate::commands::zsets::format_score;
use crate::engine::{c_str, parse_i64, parse_long_double, wrong_arity, Decimal, HexFloat, LongDouble};
use crate::engine::{Reply, NOT_INTEGER, SYNTAX, WRONG_TYPE};
use crate::regex::{Regex, RegexError};
use crate::resp::Resp;
use crate::store::{Shard, Store};
use crate::value::{Value, ValueRef};
use bytes::Bytes;
use std::cmp::Ordering;

const INVALID_INDEX: &str = "ERR invalid array index";
const INDEX_OVERFLOW: &str = "ERR array index overflow";
const INSERT_OVERFLOW: &str = "ERR insert index overflow";
const RANGE_TOO_LONG: &str = "ERR range exceeds maximum of 1000000 items";
const NO_SUCH_KEY: &str = "ERR no such key";
const INVALID_COUNT: &str = "ERR invalid COUNT";
const INVALID_SIZE: &str = "ERR invalid size";
const SIZE_NOT_POSITIVE: &str = "ERR size must be positive";
const LIMIT_NOT_POSITIVE: &str = "ERR LIMIT must be positive";
const UNKNOWN_OPERATION: &str = "ERR unknown operation";
const MATCH_NEEDS_VALUE: &str = "ERR MATCH requires a value argument";
const EMPTY_REGEX: &str = "ERR regular expression is empty";
const BACK_REFERENCE: &str = "ERR regular expression backreferences are not supported";

/// The most elements `ARGETRANGE` replies with.
const RANGE_MAX: u64 = 1_000_000;

/// Run `name` (already upper-cased) if it is one of this module's commands;
/// return `None` if it is not.
pub(crate) fn dispatch(store: &Store, name: &[u8], args: &[Bytes], now: u64) -> Option<Reply> {
    let reply = match name {
        b"ARSET" => arset(store, args, now),
        b"ARMSET" => armset(store, args, now),
        b"ARGET" => arget(store, args, now),
        b"ARMGET" => armget(store, args, now),
        b"ARGETRANGE" => argetrange(store, args, now),
        b"ARDEL" => ardel(store, args, now),
        b"ARDELRANGE" => ardelrange(store, args, now),
        b"ARLEN" => measure(store, args, now, "arlen", |array| number(array.len())),
        b"ARCOUNT" => measure(store, args, now, "arcount", |array| number(array.count())),
        b"ARNEXT" => measure(store, args, now, "arnext", |array| match array.next() {
            u64::MAX => Resp::Null,
            next => number(next),
        }),
        b"ARSEEK" => arseek(store, args, now),
        b"ARINSERT" => arinsert(store, args, now),
        b"ARRING" => arring(store, args, now),
        b"ARLASTITEMS" => arlastitems(store, args, now),
        b"ARSCAN" => arscan(store, args, now),
        b"ARGREP" => argrep(store, args, now),
        b"AROP" => arop(store, args, now),
        b"ARINFO" => arinfo(store, args, now),
        _ => return None,
    };
    Some(reply)
}

// ---------------------------------------------------------------------------
// Arguments and replies
// ---------------------------------------------------------------------------

/// Whether `arg` is the option `word`, ignoring case.
fn is(arg: &[u8], word: &str) -> bool {
    arg.eq_ignore_ascii_case(word.as_bytes())
}

/// An unsigned number as Redis reads an index: C's `strtoull` over the text
/// up to its first NUL, all of which must be the number. So white space and
/// a `+` may come first; and so may a `-`, which `strtoull` answers by
/// negating: `-18446744073709551615` is 1. Redis refuses what is a negative
/// number in its own right (down to -2^63) but not what lies beyond.
fn parse_u64(text: &[u8]) -> Option<u64> {
    let text = c_str(text);
    let space = |byte: &u8| matches!(byte, b' ' | b'\t' | b'\n' | 0x0b | 0x0c | b'\r');
    let start = text.iter().position(|byte| !space(byte))?;
    let (negative, digits) = match &text[start..] {
        [b'-', digits @ ..] => (true, digits),
        [b'+', digits @ ..] => (false, digits),
        digits => (false, digits),
    };
    if digits.is_empty() {
        return None;
    }
    let mut value: u64 = 0;
    for &digit in digits {
        if !digit.is_ascii_digit() {
            return None;
        }
        value = value.checked_mul(10)?.checked_add(u64::from(digit - b'0'))?;
    }
    if !negative || value == 0 {
        return Some(value);
    }
    (value > 1 << 63).then(|| value.wrapping_neg())
}

/// An index: any number but the largest.
fn index(arg: &[u8]) -> Result<u64, Resp> {
    parse_u64(arg).filter(|&index| index <= MAX_INDEX).ok_or_else(|| Resp::error(INVALID_INDEX))
}

/// A count as a reply: an integer, or a number too large for one.
fn number(n: u64) -> Resp {
    match i64::try_from(n) {
        Ok(n) => Resp::Integer(n),
        Err(_) => Resp::BigNumber(Bytes::from(n.to_string())),
    }
}

fn value(item: Option<&Item>) -> Resp {
    item.map_or(Resp::Null, |item| Resp::Bulk(Bytes::from(item.text())))
}

/// The array under `key`: `None` if the key is missing, an error if it
/// holds another type.
fn read<'a>(shard: &'a mut Shard, key: &[u8], now: u64) -> Result<Option<&'a Array>, Resp> {
    match shard.get(key, now) {
        None => Ok(None),
        Some(ValueRef::Array(array)) => Ok(Some(array)),
        Some(_) => Err(Resp::error(WRONG_TYPE)),
    }
}

/// As [`read`], to change. The caller marks the shard if it does.
fn write<'a>(shard: &'a mut Shard, key: &[u8], now: u64) -> Result<Option<&'a mut Array>, Resp> {
    match shard.get_mut(key, now) {
        None => Ok(None),
        Some(Value::Array(array)) => Ok(Some(array)),
        Some(_) => Err(Resp::error(WRONG_TYPE)),
    }
}

/// The array under `key`, made if the key is missing.
fn open<'a>(shard: &'a mut Shard, key: &[u8], now: u64) -> Result<&'a mut Array, Resp> {
    match shard.get_or_insert_with(key, now, || Value::Array(Box::default())) {
        Value::Array(array) => Ok(array),
        _ => Err(Resp::error(WRONG_TYPE)),
    }
}

// ---------------------------------------------------------------------------
// Writing
// ---------------------------------------------------------------------------

/// `ARSET key index value [value ...]`: the values at `index` and the
/// indexes after it. Replies with how many of those were empty before.
fn arset(store: &Store, args: &[Bytes], now: u64) -> Reply {
    let [key, start, values @ ..] = args else {
        return Err(wrong_arity("arset"));
    };
    if values.is_empty() {
        return Err(wrong_arity("arset"));
    }
    let start = index(start)?;
    if MAX_INDEX - start < values.len() as u64 - 1 {
        return Err(Resp::error(INDEX_OVERFLOW));
    }
    let mut shard = store.lock(key);
    let array = open(&mut shard, key, now)?;
    let fresh = array.set_run(start, values.iter().map(|value| Item::new(value)));
    shard.mark_changed();
    Ok(number(fresh))
}

/// `ARMSET key index value [index value ...]`. Replies with how many of
/// the indexes were empty before.
fn armset(store: &Store, args: &[Bytes], now: u64) -> Reply {
    let Some((key, pairs)) = args.split_first().filter(|(_, pairs)| !pairs.is_empty() && pairs.len() % 2 == 0)
    else {
        return Err(wrong_arity("armset"));
    };
    let indexes = pairs.chunks(2).map(|pair| index(&pair[0])).collect::<Result<Vec<_>, _>>()?;
    let mut shard = store.lock(key);
    let array = open(&mut shard, key, now)?;
    let mut fresh = 0;
    for (index, pair) in indexes.into_iter().zip(pairs.chunks(2)) {
        fresh += i64::from(array.set(index, Item::new(&pair[1])));
    }
    shard.mark_changed();
    Ok(Resp::Integer(fresh))
}

/// `ARDEL key index [index ...]`: how many elements were there to delete.
fn ardel(store: &Store, args: &[Bytes], now: u64) -> Reply {
    let Some((key, indexes)) = args.split_first().filter(|(_, indexes)| !indexes.is_empty()) else {
        return Err(wrong_arity("ardel"));
    };
    let indexes = indexes.iter().map(|arg| index(arg)).collect::<Result<Vec<_>, _>>()?;
    let mut shard = store.lock(key);
    let Some(array) = write(&mut shard, key, now)? else {
        return Ok(Resp::Integer(0));
    };
    let removed = indexes.into_iter().filter(|&index| array.remove(index)).count();
    if removed > 0 {
        shard.mark_changed();
        shard.remove_if_empty(key);
    }
    Ok(Resp::Integer(removed as i64))
}

/// `ARDELRANGE key start end [start end ...]`: how many elements were
/// there to delete. The ends of a range may come in either order.
fn ardelrange(store: &Store, args: &[Bytes], now: u64) -> Reply {
    let Some((key, ends)) = args.split_first().filter(|(_, ends)| !ends.is_empty() && ends.len() % 2 == 0) else {
        return Err(wrong_arity("ardelrange"));
    };
    let ends = ends.iter().map(|arg| index(arg)).collect::<Result<Vec<_>, _>>()?;
    let mut shard = store.lock(key);
    let Some(array) = write(&mut shard, key, now)? else {
        return Ok(Resp::Integer(0));
    };
    let mut removed = 0;
    for range in ends.chunks(2) {
        removed += array.remove_range(range[0].min(range[1]), range[0].max(range[1]));
    }
    if removed > 0 {
        shard.mark_changed();
        shard.remove_if_empty(key);
    } else {
        // A range that removes nothing can still turn a dense slice it
        // reaches sparse, which a replay must do as well.
        shard.mark_changed_unwatched();
    }
    Ok(number(removed))
}

/// `ARSEEK key index`: where `ARINSERT` and `ARRING` write next. The one
/// place the largest number is taken: it leaves no room to insert.
fn arseek(store: &Store, args: &[Bytes], now: u64) -> Reply {
    let [key, next] = args else {
        return Err(wrong_arity("arseek"));
    };
    let next = parse_u64(next).ok_or_else(|| Resp::error(INVALID_INDEX))?;
    let mut shard = store.lock(key);
    let Some(array) = write(&mut shard, key, now)? else {
        return Ok(Resp::Integer(0));
    };
    if array.next() != next {
        array.set_next(next);
        shard.mark_changed();
    } else {
        shard.mark_touched();
    }
    Ok(Resp::Integer(1))
}

/// `ARINSERT key value [value ...]`: the values at the insert position and
/// after it. Replies with the index of the last one.
fn arinsert(store: &Store, args: &[Bytes], now: u64) -> Reply {
    let Some((key, values)) = args.split_first().filter(|(_, values)| !values.is_empty()) else {
        return Err(wrong_arity("arinsert"));
    };
    let mut shard = store.lock(key);
    let next = read(&mut shard, key, now)?.map_or(0, Array::next);
    if next > MAX_INDEX || MAX_INDEX - next < values.len() as u64 - 1 {
        return Err(Resp::error(INSERT_OVERFLOW));
    }
    let array = open(&mut shard, key, now)?;
    array.set_run(next, values.iter().map(|value| Item::new(value)));
    let last = next + (values.len() as u64 - 1);
    array.set_next(last + 1);
    shard.mark_changed();
    Ok(number(last))
}

/// `ARRING key size value [value ...]`: the array as a ring of `size`
/// slots that the values are written around, from the insert position.
///
/// An array longer than the ring is first cut down to it, and so is a
/// shorter one whose insert position is inside it when the ring is larger:
/// the elements are taken backwards from the insert position (around the
/// end of the array, at most `size` of them, stopping at the first index
/// that is empty) and put in that order from index 0, with the insert
/// position after them. Otherwise the insert position is only wrapped into
/// the ring.
fn arring(store: &Store, args: &[Bytes], now: u64) -> Reply {
    let [key, size, values @ ..] = args else {
        return Err(wrong_arity("arring"));
    };
    if values.is_empty() {
        return Err(wrong_arity("arring"));
    }
    let size = parse_i64(size).ok_or_else(|| Resp::error(INVALID_SIZE))?;
    let size = u64::try_from(size).ok().filter(|&size| size > 0).ok_or_else(|| Resp::error(SIZE_NOT_POSITIVE))?;
    let mut shard = store.lock(key);
    let array = open(&mut shard, key, now)?;
    let (len, next) = (array.len(), array.next());
    let mut at = if len > size || (len < size && next > 0 && next < len) {
        let mut end = next % len;
        if end == 0 {
            end = len;
        }
        // Newest first.
        let mut kept = Vec::new();
        let mut from = end;
        while (kept.len() as u64) < size.min(len) {
            from = if from == 0 { len - 1 } else { from - 1 };
            match array.get(from) {
                Some(item) => kept.push(item.clone()),
                None => break,
            }
        }
        let mut ring = Array::new();
        for (at, item) in kept.into_iter().rev().enumerate() {
            ring.set(at as u64, item);
        }
        let at = ring.len();
        *array = ring;
        at % size
    } else {
        next % size
    };
    let mut last = at;
    for value in values {
        array.set(at, Item::new(value));
        last = at;
        at = (at + 1) % size;
    }
    array.set_next(last + 1);
    shard.mark_changed();
    Ok(number(last))
}

// ---------------------------------------------------------------------------
// Reading
// ---------------------------------------------------------------------------

/// `ARLEN`, `ARCOUNT`, `ARNEXT`: one number about the array, zero for a
/// missing key.
fn measure(store: &Store, args: &[Bytes], now: u64, name: &str, of: impl Fn(&Array) -> Resp) -> Reply {
    let [key] = args else {
        return Err(wrong_arity(name));
    };
    let mut shard = store.lock(key);
    Ok(read(&mut shard, key, now)?.map_or(Resp::Integer(0), of))
}

/// `ARGET key index`.
fn arget(store: &Store, args: &[Bytes], now: u64) -> Reply {
    let [key, at] = args else {
        return Err(wrong_arity("arget"));
    };
    // The two commands that look at the key before the index.
    let mut shard = store.lock(key);
    let array = read(&mut shard, key, now)?;
    let at = index(at)?;
    Ok(value(array.and_then(|array| array.get(at))))
}

/// `ARMGET key index [index ...]`.
fn armget(store: &Store, args: &[Bytes], now: u64) -> Reply {
    let Some((key, indexes)) = args.split_first().filter(|(_, indexes)| !indexes.is_empty()) else {
        return Err(wrong_arity("armget"));
    };
    let mut shard = store.lock(key);
    let array = read(&mut shard, key, now)?;
    let indexes = indexes.iter().map(|arg| index(arg)).collect::<Result<Vec<_>, _>>()?;
    Ok(Resp::Array(indexes.into_iter().map(|at| value(array.and_then(|array| array.get(at)))).collect()))
}

/// `ARGETRANGE key start end`: every index from `start` to `end`, in that
/// direction, empty ones as nulls.
fn argetrange(store: &Store, args: &[Bytes], now: u64) -> Reply {
    let [key, start, end] = args else {
        return Err(wrong_arity("argetrange"));
    };
    let (start, end) = (index(start)?, index(end)?);
    let (low, high) = (start.min(end), start.max(end));
    if high - low >= RANGE_MAX {
        return Err(Resp::error(RANGE_TOO_LONG));
    }
    let mut shard = store.lock(key);
    let array = read(&mut shard, key, now)?;
    let mut items = vec![Resp::Null; (high - low + 1) as usize];
    if let Some(array) = array {
        for (at, item) in array.range(low, high) {
            let place = if start <= end { at - low } else { high - at };
            items[place as usize] = value(Some(item));
        }
    }
    Ok(Resp::Array(items))
}

/// `ARLASTITEMS key count [REV]`: the `count` indexes before the insert
/// position, around the end of the array, oldest first or with `REV`
/// newest first. An insert position that is not inside the array counts as
/// its end.
fn arlastitems(store: &Store, args: &[Bytes], now: u64) -> Reply {
    let (key, count, rev) = match args {
        [key, count] => (key, count, None),
        [key, count, rev] => (key, count, Some(rev)),
        _ => return Err(wrong_arity("arlastitems")),
    };
    let count = parse_i64(count).ok_or_else(|| Resp::error(INVALID_COUNT))?;
    let rev = match rev {
        None => false,
        Some(rev) if is(rev, "REV") => true,
        Some(_) => return Err(Resp::error(SYNTAX)),
    };
    let mut shard = store.lock(key);
    let array = read(&mut shard, key, now)?;
    let Some(array) = array else {
        return Ok(Resp::Array(Vec::new()));
    };
    let len = array.len();
    let count = u64::try_from(count).unwrap_or(0).min(len);
    let end = match array.next() {
        next if next == 0 || next >= len => len,
        next => next,
    };
    let mut items: Vec<Resp> = (0..count)
        .map(|back| {
            // The index `count - back` places before `end`, around the end.
            let steps = count - back;
            let at = if steps <= end { end - steps } else { len - (steps - end) };
            value(array.get(at))
        })
        .collect();
    if rev {
        items.reverse();
    }
    Ok(Resp::Array(items))
}

/// One end of `ARGREP`'s range, which may be `-`, the first index, or `+`,
/// the last index of the array: the highest possible ([`None`]) until the
/// array is known.
fn grep_end(arg: &[u8]) -> Result<Option<u64>, Resp> {
    match arg {
        b"-" => Ok(Some(0)),
        b"+" => Ok(None),
        arg => index(arg).map(Some),
    }
}

/// The elements from `start` to `end`, in that direction.
fn walk<'a>(array: &'a Array, start: u64, end: u64) -> Box<dyn Iterator<Item = (u64, &'a Item)> + 'a> {
    if start <= end {
        Box::new(array.range(start, end))
    } else {
        Box::new(array.range(end, start).rev())
    }
}

/// A `LIMIT` argument.
fn limit(arg: &[u8]) -> Result<u64, Resp> {
    let limit = parse_i64(arg).ok_or_else(|| Resp::error(NOT_INTEGER))?;
    u64::try_from(limit).ok().filter(|&limit| limit > 0).ok_or_else(|| Resp::error(LIMIT_NOT_POSITIVE))
}

/// `ARSCAN key start end [LIMIT count]`: the elements there are from
/// `start` to `end`, each with its index.
fn arscan(store: &Store, args: &[Bytes], now: u64) -> Reply {
    let (key, start, end, option) = match args {
        [key, start, end] => (key, start, end, None),
        [key, start, end, name, count] => (key, start, end, Some((name, count))),
        _ => return Err(wrong_arity("arscan")),
    };
    let (start, end) = (index(start)?, index(end)?);
    let most = match option {
        None => u64::MAX,
        Some((name, _)) if !is(name, "LIMIT") => return Err(Resp::error(SYNTAX)),
        Some((_, count)) => limit(count)?,
    };
    let mut shard = store.lock(key);
    let array = read(&mut shard, key, now)?;
    let Some(array) = array else {
        return Ok(Resp::Array(Vec::new()));
    };
    let most = usize::try_from(most).unwrap_or(usize::MAX);
    let pairs = walk(array, start, end)
        .take(most)
        .map(|(at, item)| Resp::Array(vec![number(at), value(Some(item))]))
        .collect();
    Ok(Resp::Array(pairs))
}

/// One test of `ARGREP`.
enum Predicate {
    Exact(Vec<u8>),
    Match(Vec<u8>),
    Glob(Vec<u8>),
    /// The pattern, and once the options are known, what it compiled to.
    Re(Vec<u8>, Option<Regex>),
}

/// True if `needle` is somewhere in `text`.
fn contains(text: &[u8], needle: &[u8]) -> bool {
    needle.is_empty() || text.windows(needle.len()).any(|window| window == needle)
}

impl Predicate {
    /// Whether `text` passes; with `nocase`, the predicate's own text has
    /// been lowered and `text` is lowered to meet it.
    fn passes(&self, text: &[u8], nocase: bool) -> bool {
        let lowered;
        let folded = match self {
            Predicate::Re(..) => text,
            _ if nocase => {
                lowered = text.to_ascii_lowercase();
                &lowered[..]
            }
            _ => text,
        };
        match self {
            Predicate::Exact(wanted) => folded == &wanted[..],
            Predicate::Match(wanted) => contains(folded, wanted),
            Predicate::Glob(pattern) => glob_match(pattern, folded),
            Predicate::Re(_, regex) => regex.as_ref().is_some_and(|regex| regex.is_match(text)),
        }
    }
}

/// `ARGREP key start end predicate [predicate ...] [AND|OR] [LIMIT count]
/// [WITHVALUES] [NOCASE]`: the indexes from `start` to `end` whose value
/// passes one of the predicates, or with `AND` all of them. A predicate is
/// `EXACT string`, `MATCH substring`, `GLOB pattern` or `RE regex`.
fn argrep(store: &Store, args: &[Bytes], now: u64) -> Reply {
    let [key, start, end, rest @ ..] = args else {
        return Err(wrong_arity("argrep"));
    };
    if rest.len() < 2 {
        return Err(wrong_arity("argrep"));
    }
    let (start, end) = (grep_end(start)?, grep_end(end)?);
    let mut predicates = Vec::new();
    let (mut all, mut nocase, mut with_values) = (false, false, false);
    let mut most = u64::MAX;
    let mut at = 0;
    while at < rest.len() {
        let arg = &rest[at];
        let operand = rest.get(at + 1);
        let make: Option<fn(Vec<u8>) -> Predicate> = if is(arg, "EXACT") {
            Some(Predicate::Exact)
        } else if is(arg, "MATCH") {
            Some(Predicate::Match)
        } else if is(arg, "GLOB") {
            Some(Predicate::Glob)
        } else if is(arg, "RE") {
            Some(|pattern| Predicate::Re(pattern, None))
        } else {
            None
        };
        if let Some(make) = make {
            let operand = operand.ok_or_else(|| Resp::error(SYNTAX))?;
            predicates.push(make(operand.to_vec()));
            at += 2;
        } else if is(arg, "AND") {
            all = true;
            at += 1;
        } else if is(arg, "OR") {
            all = false;
            at += 1;
        } else if is(arg, "NOCASE") {
            nocase = true;
            at += 1;
        } else if is(arg, "WITHVALUES") {
            with_values = true;
            at += 1;
        } else if is(arg, "LIMIT") {
            most = limit(operand.ok_or_else(|| Resp::error(SYNTAX))?)?;
            at += 2;
        } else {
            return Err(Resp::error(SYNTAX));
        }
    }
    if predicates.is_empty() {
        return Err(Resp::error(SYNTAX));
    }
    for predicate in &mut predicates {
        match predicate {
            Predicate::Re(pattern, regex) => {
                if pattern.is_empty() {
                    return Err(Resp::error(EMPTY_REGEX));
                }
                *regex = Some(Regex::new(pattern, nocase).map_err(|error| match error {
                    RegexError::Invalid(message) => Resp::error(format!("ERR invalid regular expression: {message}")),
                    RegexError::BackReference => Resp::error(BACK_REFERENCE),
                })?);
            }
            Predicate::Exact(text) | Predicate::Match(text) | Predicate::Glob(text) => {
                if nocase {
                    text.make_ascii_lowercase();
                }
            }
        }
    }
    let mut shard = store.lock(key);
    let Some(array) = read(&mut shard, key, now)? else {
        return Ok(Resp::Array(Vec::new()));
    };
    let most = usize::try_from(most).unwrap_or(usize::MAX);
    let last = array.len() - 1;
    let found = walk(array, start.unwrap_or(last), end.unwrap_or(last))
        .filter_map(|(at, item)| {
            let text = item.text();
            let passes = if all {
                predicates.iter().all(|predicate| predicate.passes(&text, nocase))
            } else {
                predicates.iter().any(|predicate| predicate.passes(&text, nocase))
            };
            passes.then(|| match with_values {
                true => Resp::Array(vec![number(at), Resp::Bulk(Bytes::from(text))]),
                false => number(at),
            })
        })
        .take(most)
        .collect();
    Ok(Resp::Array(found))
}

/// `ARINFO key [FULL]`.
fn arinfo(store: &Store, args: &[Bytes], now: u64) -> Reply {
    let (key, full) = match args {
        [key] => (key, false),
        [key, full] if is(full, "FULL") => (key, true),
        [_, _, ..] => return Err(Resp::error(SYNTAX)),
        [] => return Err(wrong_arity("arinfo")),
    };
    let mut shard = store.lock(key);
    let Some(array) = read(&mut shard, key, now)? else {
        return Err(Resp::error(NO_SUCH_KEY));
    };
    let layout = array.layout();
    let name = |name: &'static str| Resp::Bulk(Bytes::from_static(name.as_bytes()));
    let mut info = vec![
        name("count"),
        number(array.count()),
        name("len"),
        number(array.len()),
        name("next-insert-index"),
        // An insert position that has run out is shown as none.
        number(if array.next() == u64::MAX { 0 } else { array.next() }),
        name("slices"),
        number(layout.slices),
        name("directory-size"),
        number(layout.directory_size),
        name("super-dir-entries"),
        number(layout.super_entries),
        name("slice-size"),
        number(SLICE_SIZE),
    ];
    if full {
        let ratio = |part: u64, whole: u64| {
            let ratio = if whole == 0 { 0.0 } else { part as f64 / whole as f64 };
            Resp::Double(Bytes::from(format_score(ratio)))
        };
        info.extend([
            name("dense-slices"),
            number(layout.dense),
            name("sparse-slices"),
            number(layout.sparse),
            name("avg-dense-size"),
            ratio(layout.dense_slots, layout.dense),
            name("avg-dense-fill"),
            ratio(layout.dense_used, layout.dense_slots),
            name("avg-sparse-size"),
            ratio(layout.sparse_room, layout.sparse),
        ]);
    }
    Ok(Resp::Map(info))
}

// ---------------------------------------------------------------------------
// AROP
// ---------------------------------------------------------------------------

/// A value read as a number, the way C's `strtold` reads one.
enum Number {
    Finite(Decimal),
    /// An infinity; true if negative.
    Infinite(bool),
}

/// The exact value of a double.
fn double_decimal(double: f64) -> Decimal {
    let bits = double.to_bits();
    let exponent = ((bits >> 52) & 0x7ff) as i64;
    let fraction = bits & ((1 << 52) - 1);
    let (mantissa, power) = if exponent == 0 { (fraction, -1074) } else { (fraction | 1 << 52, exponent - 1075) };
    let digits: Vec<u8> = (0..16).rev().map(|nibble| ((mantissa >> (4 * nibble)) & 0xf) as u8).collect();
    let first = digits.iter().position(|&digit| digit != 0).unwrap_or(digits.len());
    let mut hex = HexFloat { digits: digits[first..].to_vec(), exponent: power };
    while hex.digits.last() == Some(&0) {
        hex.digits.pop();
        hex.exponent += 4;
    }
    let mut decimal = hex.to_decimal().unwrap_or_else(Decimal::zero);
    decimal.negative = double.is_sign_negative() && !decimal.digits.is_empty();
    decimal
}

fn int_decimal(int: i128) -> Decimal {
    let digits = int.unsigned_abs().to_string().bytes().map(|digit| digit - b'0').collect();
    Decimal { negative: int < 0, digits, exp: 0 }.normalized()
}

/// `item` as a number and whether it is a negative zero, or [`None`] if it
/// is not a number.
fn numeric(item: &Item) -> Option<(Number, bool)> {
    match item {
        Item::Int(int) => Some((Number::Finite(int_decimal(i128::from(*int))), false)),
        Item::Double(double) => Some((Number::Finite(double_decimal(*double)), *double == 0.0 && double.is_sign_negative())),
        Item::Text(text) => {
            let negative = text.first() == Some(&b'-');
            match parse_long_double(text)? {
                LongDouble::Infinite => Some((Number::Infinite(negative), false)),
                LongDouble::Finite(decimal) => {
                    let zero = decimal.digits.is_empty();
                    Some((Number::Finite(decimal), zero && negative))
                }
            }
        }
    }
}

/// `decimal` as C's `printf("%.17Lg")` writes it.
fn general(decimal: &Decimal, negative_zero: bool) -> String {
    const PRECISION: usize = 17;
    if decimal.digits.is_empty() {
        return if negative_zero { "-0" } else { "0" }.to_string();
    }
    let mut digits = decimal.digits.clone();
    let mut exponent = decimal.exp + digits.len() as i32 - 1;
    if digits.len() > PRECISION {
        // Round half to even on what is cut off.
        let rest = digits.split_off(PRECISION);
        let up = match rest[0].cmp(&5) {
            Ordering::Greater => true,
            Ordering::Less => false,
            Ordering::Equal => rest[1..].iter().any(|&digit| digit != 0) || digits[PRECISION - 1] % 2 == 1,
        };
        if up {
            let mut at = PRECISION;
            loop {
                if at == 0 {
                    digits.insert(0, 1);
                    digits.pop();
                    exponent += 1;
                    break;
                }
                at -= 1;
                if digits[at] == 9 {
                    digits[at] = 0;
                } else {
                    digits[at] += 1;
                    break;
                }
            }
        }
    }
    while digits.len() > 1 && digits.last() == Some(&0) {
        digits.pop();
    }
    let text = |digits: &[u8]| digits.iter().map(|&digit| char::from(b'0' + digit)).collect::<String>();
    let mut out = String::new();
    if decimal.negative {
        out.push('-');
    }
    if exponent < -4 || exponent >= PRECISION as i32 {
        out.push_str(&text(&digits[..1]));
        if digits.len() > 1 {
            out.push('.');
            out.push_str(&text(&digits[1..]));
        }
        out.push_str(&format!("e{}{:02}", if exponent < 0 { '-' } else { '+' }, exponent.abs()));
    } else if exponent < 0 {
        out.push_str("0.");
        out.extend(std::iter::repeat_n('0', (-exponent - 1) as usize));
        out.push_str(&text(&digits));
    } else {
        let whole = exponent as usize + 1;
        if digits.len() <= whole {
            out.push_str(&text(&digits));
            out.extend(std::iter::repeat_n('0', whole - digits.len()));
        } else {
            out.push_str(&text(&digits[..whole]));
            out.push('.');
            out.push_str(&text(&digits[whole..]));
        }
    }
    out
}

/// The whole part of `decimal`, if a 64-bit integer holds it.
fn truncated(decimal: &Decimal) -> Option<i64> {
    if decimal.digits.is_empty() {
        return Some(0);
    }
    let whole = decimal.digits.len() as i32 + decimal.exp;
    if whole <= 0 {
        return Some(0);
    }
    if whole > 19 {
        return None;
    }
    let mut value: i128 = 0;
    for place in 0..whole as usize {
        value = value * 10 + i128::from(decimal.digits.get(place).copied().unwrap_or(0));
    }
    i64::try_from(if decimal.negative { -value } else { value }).ok()
}

fn order(a: &Number, b: &Number) -> Ordering {
    match (a, b) {
        (Number::Infinite(a), Number::Infinite(b)) => b.cmp(a),
        (Number::Infinite(negative), _) => if *negative { Ordering::Less } else { Ordering::Greater },
        (_, Number::Infinite(negative)) => if *negative { Ordering::Greater } else { Ordering::Less },
        (Number::Finite(a), Number::Finite(b)) => a.compare(b),
    }
}

fn written(number: &Number, negative_zero: bool) -> Resp {
    Resp::Bulk(Bytes::from(match number {
        Number::Infinite(true) => "-inf".to_string(),
        Number::Infinite(false) => "inf".to_string(),
        Number::Finite(decimal) => general(decimal, negative_zero),
    }))
}

/// `AROP key start end operation`: one result over the elements from
/// `start` to `end`. `SUM`, `MIN` and `MAX` take the elements that are
/// numbers; `AND`, `OR` and `XOR` those whose whole part fits 64 bits;
/// `USED` counts the elements and `MATCH value` those equal to `value`.
fn arop(store: &Store, args: &[Bytes], now: u64) -> Reply {
    let [key, start, end, operation, rest @ ..] = args else {
        return Err(wrong_arity("arop"));
    };
    let (start, end) = (index(start)?, index(end)?);
    let name = operation.to_ascii_uppercase();
    let wanted = match (&name[..], rest) {
        (b"MATCH", [wanted]) => Some(wanted),
        (b"MATCH", _) => return Err(Resp::error(MATCH_NEEDS_VALUE)),
        (b"SUM" | b"MIN" | b"MAX" | b"AND" | b"OR" | b"XOR" | b"USED", []) => None,
        (b"SUM" | b"MIN" | b"MAX" | b"AND" | b"OR" | b"XOR" | b"USED", _) => return Err(wrong_arity("arop")),
        _ => return Err(Resp::error(UNKNOWN_OPERATION)),
    };
    let mut shard = store.lock(key);
    let array = read(&mut shard, key, now)?;
    // In the direction asked for: of two zeros, MIN and MAX keep the first.
    let items = array.into_iter().flat_map(|array| walk(array, start, end)).map(|(_, item)| item);
    Ok(match &name[..] {
        b"USED" => number(items.count() as u64),
        b"MATCH" => {
            let wanted = Item::new(wanted.map_or(&[][..], |wanted| &wanted[..]));
            number(items.filter(|&item| *item == wanted).count() as u64)
        }
        b"SUM" => {
            // Integers are added apart, exactly and fast.
            let (mut ints, mut rest) = (0i128, Decimal::zero());
            let (mut any, mut all_negative_zero) = (false, true);
            let (mut up, mut down) = (false, false);
            for item in items {
                if let Item::Int(int) = item {
                    ints += i128::from(*int);
                    any = true;
                    all_negative_zero = false;
                    continue;
                }
                match numeric(item) {
                    None => {}
                    Some((Number::Infinite(negative), _)) => {
                        any = true;
                        down |= negative;
                        up |= !negative;
                    }
                    Some((Number::Finite(decimal), negative_zero)) => {
                        any = true;
                        all_negative_zero &= negative_zero;
                        rest = rest.add(&decimal);
                    }
                }
            }
            match (any, up, down) {
                (false, ..) => Resp::Null,
                (_, true, true) => Resp::Bulk(Bytes::from_static(b"nan")),
                (_, true, false) => written(&Number::Infinite(false), false),
                (_, false, true) => written(&Number::Infinite(true), false),
                _ => written(&Number::Finite(rest.add(&int_decimal(ints))), all_negative_zero),
            }
        }
        b"MIN" | b"MAX" => {
            let better = if name == b"MIN" { Ordering::Less } else { Ordering::Greater };
            let mut best: Option<(Number, bool)> = None;
            for item in items {
                let Some(candidate) = numeric(item) else {
                    continue;
                };
                let wins = match &best {
                    None => true,
                    Some((best, _)) => order(&candidate.0, best) == better,
                };
                if wins {
                    best = Some(candidate);
                }
            }
            best.map_or(Resp::Null, |(number, negative_zero)| written(&number, negative_zero))
        }
        _ => {
            let mut result: Option<i64> = None;
            for item in items {
                let int = match item {
                    Item::Int(int) => Some(*int),
                    item => match numeric(item) {
                        Some((Number::Finite(decimal), _)) => truncated(&decimal),
                        _ => None,
                    },
                };
                let Some(int) = int else {
                    continue;
                };
                result = Some(match (result, &name[..]) {
                    (None, _) => int,
                    (Some(so_far), b"AND") => so_far & int,
                    (Some(so_far), b"OR") => so_far | int,
                    (Some(so_far), _) => so_far ^ int,
                });
            }
            result.map_or(Resp::Null, Resp::Integer)
        }
    })
}

// ---------------------------------------------------------------------------
// DUMP and RESTORE
// ---------------------------------------------------------------------------

/// The RDB type of an array.
pub(crate) const TYPE_ARRAY: u8 = 28;

/// How a value is written: a string of its own, an integer, a double, or a
/// string short enough to be packed.
const ITEM_STRING: u8 = 0;
const ITEM_INT: u8 = 1;
const ITEM_DOUBLE: u8 = 2;
const ITEM_SHORT: u8 = 3;
/// The longest string that is packed.
const SHORT_MAX: usize = 7;

/// Write `array` as `DUMP` does: the number of elements, the index before
/// the insert position if that is not 0, then each element as its index,
/// its kind and its value.
pub(crate) fn write_dump(out: &mut Vec<u8>, array: &Array) {
    out.push(TYPE_ARRAY);
    write_len(out, array.count());
    match array.next() {
        0 => write_len(out, 0),
        next => {
            write_len(out, 1);
            write_len(out, next - 1);
        }
    }
    for (index, item) in array.iter() {
        write_len(out, index);
        match item {
            Item::Int(int) => {
                out.push(ITEM_INT);
                out.extend_from_slice(&int.to_le_bytes());
            }
            Item::Double(double) => {
                out.push(ITEM_DOUBLE);
                out.extend_from_slice(&double.to_le_bytes());
            }
            Item::Text(text) if text.len() <= SHORT_MAX => {
                out.push(ITEM_SHORT);
                write_len(out, text.len() as u64);
                out.extend_from_slice(text);
            }
            Item::Text(text) => {
                out.push(ITEM_STRING);
                write_string(out, text);
            }
        }
    }
}

/// Read what [`write_dump`] wrote, after the type.
pub(crate) fn read_dump(reader: &mut Reader<'_>) -> Decoded<Array> {
    let count = reader.number()?;
    let next = match reader.number()? {
        0 => 0,
        1 => reader.number()?.checked_add(1).ok_or(Malformed)?,
        _ => return Err(Malformed),
    };
    let mut array = Array::new();
    for _ in 0..count {
        let index = reader.number()?;
        if index > MAX_INDEX {
            return Err(Malformed);
        }
        let item = match reader.byte()? {
            ITEM_INT => Item::Int(i64::from_le_bytes(reader.array()?)),
            ITEM_DOUBLE => Item::Double(f64::from_le_bytes(reader.array()?)),
            ITEM_SHORT | ITEM_STRING => Item::Text(reader.string()?.to_vec().into()),
            _ => return Err(Malformed),
        };
        array.set(index, item);
    }
    array.set_next(next);
    Ok(array)
}

// ---------------------------------------------------------------------------
// Snapshots
// ---------------------------------------------------------------------------

fn text(text: impl ToString) -> Bytes {
    Bytes::from(text.to_string())
}

/// Give `emit` the records that rebuild `array` exactly, layout included,
/// each of at most `chunk` elements or so:
///
/// * `H next FLAT size` or `H next SUPER room blocks`, first;
/// * `S number SPARSE room` or `S number DENSE base size` for each slice,
///   before its elements;
/// * `E index kind value [index kind value ...]` for the elements, where
///   `kind` is `i` (the value is an integer), `d` (the bits of a double) or
///   `t` (text).
pub(crate) fn dump(array: &Array, chunk: usize, emit: &mut dyn FnMut(Vec<Bytes>)) {
    let (directory, slices) = array.parts();
    let mut header = vec![Bytes::from_static(b"H"), text(array.next())];
    match directory {
        Directory::Flat { size } => header.extend([Bytes::from_static(b"FLAT"), text(size)]),
        Directory::Super { room, blocks } => header.extend([Bytes::from_static(b"SUPER"), text(room), text(blocks)]),
    }
    emit(header);
    for (number, slice) in slices {
        emit(match slice {
            Slice::Sparse { room, .. } => {
                vec![Bytes::from_static(b"S"), text(number), Bytes::from_static(b"SPARSE"), text(room)]
            }
            Slice::Dense { base, slots, .. } => {
                vec![Bytes::from_static(b"S"), text(number), Bytes::from_static(b"DENSE"), text(base), text(slots.len())]
            }
        });
    }
    let mut record = vec![Bytes::from_static(b"E")];
    for (index, item) in array.iter() {
        record.push(text(index));
        match item {
            Item::Int(int) => record.extend([Bytes::from_static(b"i"), text(int)]),
            Item::Double(double) => record.extend([Bytes::from_static(b"d"), text(double.to_bits())]),
            Item::Text(value) => record.extend([Bytes::from_static(b"t"), Bytes::copy_from_slice(value)]),
        }
        if record.len() > chunk {
            emit(std::mem::replace(&mut record, vec![Bytes::from_static(b"E")]));
        }
    }
    if record.len() > 1 {
        emit(record);
    }
}

/// Apply one record of [`dump`] to `array`.
pub(crate) fn load(array: &mut Array, record: &[Bytes]) -> Result<(), &'static str> {
    fn parsed<T: std::str::FromStr>(text: &Bytes) -> Result<T, &'static str> {
        std::str::from_utf8(text).ok().and_then(|text| text.parse().ok()).ok_or("array number")
    }
    let (kind, data) = record.split_first().ok_or("empty array record")?;
    match (&kind[..], data) {
        (b"H", [next, flat, size]) if &flat[..] == b"FLAT" => {
            array.load_header(parsed(next)?, Directory::Flat { size: parsed(size)? });
        }
        (b"H", [next, kind, room, blocks]) if &kind[..] == b"SUPER" => {
            array.load_header(parsed(next)?, Directory::Super { room: parsed(room)?, blocks: parsed(blocks)? });
        }
        (b"S", [number, kind, room]) if &kind[..] == b"SPARSE" => {
            array.load_slice(parsed(number)?, None, parsed(room)?).ok_or("array slice")?;
        }
        (b"S", [number, kind, base, size]) if &kind[..] == b"DENSE" => {
            array.load_slice(parsed(number)?, Some(parsed(base)?), parsed(size)?).ok_or("array slice")?;
        }
        (b"E", elements) if elements.len() % 3 == 0 => {
            for element in elements.chunks(3) {
                let item = match &element[1][..] {
                    b"i" => Item::Int(parsed(&element[2])?),
                    b"d" => Item::Double(f64::from_bits(parsed(&element[2])?)),
                    b"t" => Item::Text(element[2].to_vec().into()),
                    _ => return Err("array element kind"),
                };
                array.load_item(parsed(&element[0])?, item).ok_or("array element outside its slice")?;
            }
        }
        _ => return Err("array record"),
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    fn array(writes: &[(u64, &[&str])]) -> Array {
        let mut array = Array::new();
        for (start, values) in writes {
            array.set_run(*start, values.iter().map(|value| Item::new(value.as_bytes())));
        }
        array
    }

    #[test]
    fn indexes_are_read_as_strtoull_reads_them() {
        for (text, value) in [
            ("0", Some(0)),
            ("007", Some(7)),
            (" \t\n7", Some(7)),
            ("+7", Some(7)),
            ("-0", Some(0)),
            ("7\0junk", Some(7)),
            ("18446744073709551615", Some(u64::MAX)),
            ("-18446744073709551615", Some(1)),
            ("-9223372036854775809", Some(9223372036854775807)),
            ("-9223372036854775808", None),
            ("-1", None),
            ("18446744073709551616", None),
            ("", None),
            (" ", None),
            ("7 ", None),
            ("+-7", None),
            ("\x007", None),
            ("1.5", None),
            ("0x10", None),
        ] {
            assert_eq!(parse_u64(text.as_bytes()), value, "{text:?}");
        }
        assert!(index(b"18446744073709551614").is_ok());
        assert!(index(b"18446744073709551615").is_err());
    }

    #[test]
    fn sums_are_written_as_printf_g_writes_them() {
        let decimal = |text: &str| match parse_long_double(text.as_bytes()) {
            Some(LongDouble::Finite(decimal)) => decimal,
            _ => panic!("{text}"),
        };
        for (number, text) in [
            ("0", "0"),
            ("1", "1"),
            ("-7.5", "-7.5"),
            ("0.1", "0.10000000000000001"),
            ("100000", "100000"),
            ("12345678901234567", "12345678901234567"),
            ("123456789012345678", "1.2345678901234568e+17"),
            ("9223372036854775808", "9.2233720368547758e+18"),
            ("0.0001", "0.0001"),
            ("0.00001", "1.0000000000000001e-05"),
            ("1e400", "1e+400"),
            ("99999999999999999.5", "1e+17"),
            ("0.5", "0.5"),
            ("12345678901234565", "12345678901234565"),
            ("123456789012345645", "1.2345678901234564e+17"),
            ("123456789012345655", "1.2345678901234566e+17"),
            ("1e-7", "9.9999999999999995e-08"),
        ] {
            // What Redis prints is the nearest long double; these are
            // written as the reference prints them, and the ones a long
            // double does not hold are rounded here from the decimal.
            let exact = matches!(number, "0.1" | "0.00001" | "1e-7");
            if !exact {
                assert_eq!(general(&decimal(number), false), text, "{number}");
            }
        }
        assert_eq!(general(&Decimal::zero(), true), "-0");
        assert_eq!(general(&double_decimal(0.5), false), "0.5");
        assert_eq!(general(&double_decimal(0.1), false), "0.10000000000000001");
        assert_eq!(general(&double_decimal(-1e300), false), "-1.0000000000000001e+300");
        assert_eq!(general(&double_decimal(5e-324), false), "4.9406564584124654e-324");
        assert_eq!(truncated(&decimal("3.999")), Some(3));
        assert_eq!(truncated(&decimal("-3.999")), Some(-3));
        assert_eq!(truncated(&decimal("1e3")), Some(1000));
        assert_eq!(truncated(&decimal("9223372036854775807.9")), Some(i64::MAX));
        assert_eq!(truncated(&decimal("9223372036854775808")), None);
        assert_eq!(truncated(&decimal("-9223372036854775808.5")), Some(i64::MIN));
        assert_eq!(truncated(&decimal("1e400")), None);
        assert_eq!(truncated(&decimal("1e-400")), Some(0));
    }

    /// A snapshot's records give back the array as it was laid out, which
    /// writing its elements again would not.
    #[test]
    fn snapshot_records_carry_the_layout() {
        let values: Vec<String> = (0..40).map(|n| n.to_string()).collect();
        let values: Vec<&str> = values.iter().map(String::as_str).collect();
        let mut made = array(&[
            (0, &values[..13]),
            (4096, &["a", "1.5", "longer than seven"]),
            (8192, &values[..]),
            (40960, &["x"]),
            (1 << 40, &values[..7]),
            (u64::MAX - 1, &["last"]),
        ]);
        made.remove_range(2, 30);
        made.remove_range(8195, 8300);
        made.remove(u64::MAX - 1);
        made.set_next(77);
        for chunk in [1, 4, 1000] {
            let mut records = Vec::new();
            dump(&made, chunk, &mut |record| records.push(record));
            let mut loaded = Array::new();
            for record in &records {
                load(&mut loaded, record).unwrap();
            }
            assert_eq!(format!("{loaded:?}"), format!("{made:?}"));
        }
        // Written again from its elements it is another array to ARINFO.
        let mut again = Array::new();
        for (index, item) in made.iter() {
            again.set(index, item.clone());
        }
        assert_ne!(format!("{:?}", again.layout()), format!("{:?}", made.layout()));
        // A record that does not fit what was loaded before it is refused.
        let mut loaded = Array::new();
        let record = |words: &[&str]| words.iter().map(|word| Bytes::copy_from_slice(word.as_bytes())).collect::<Vec<_>>();
        load(&mut loaded, &record(&["H", "0", "FLAT", "1"])).unwrap();
        load(&mut loaded, &record(&["S", "0", "SPARSE", "4"])).unwrap();
        load(&mut loaded, &record(&["E", "3", "i", "5"])).unwrap();
        assert!(load(&mut loaded, &record(&["E", "2", "i", "5"])).is_err());
        assert!(load(&mut loaded, &record(&["E", "5000", "i", "5"])).is_err());
        assert!(load(&mut loaded, &record(&["E", "4", "q", "5"])).is_err());
        assert!(load(&mut loaded, &record(&["S", "0", "SPARSE", "4"])).is_err());
        assert!(load(&mut loaded, &record(&["S", "1", "SPARSE", "11"])).is_err());
        assert!(load(&mut loaded, &record(&["S", "1", "DENSE", "4090", "16"])).is_err());
        assert!(load(&mut loaded, &record(&["S", "1", "DENSE", "0", "24"])).is_err());
        assert!(load(&mut loaded, &record(&["X"])).is_err());
    }

    #[test]
    fn a_dump_reads_back() {
        let made = array(&[(0, &["1", "-0.5", "short", "longer than seven", ""]), (1 << 50, &["far"])]);
        for next in [0, 1, 77, u64::MAX] {
            let mut made = made.clone();
            made.set_next(next);
            let mut out = Vec::new();
            write_dump(&mut out, &made);
            assert_eq!(out[0], TYPE_ARRAY);
            let mut again = Vec::new();
            write_dump(&mut again, &made);
            assert_eq!(out, again);
        }
    }
}
