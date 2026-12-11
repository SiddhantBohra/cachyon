//! List commands.

use crate::engine::{parse_i64, wrong_arity, Reply, NOT_INTEGER, WRONG_TYPE};
use crate::commands::owned;
use crate::resp::Resp;
use crate::store::Store;
use crate::value::{Value, ValueRef};
use bytes::Bytes;
use std::collections::VecDeque;

const COUNT_NOT_POSITIVE: &str = "ERR value is out of range, must be positive";
const NO_SUCH_KEY: &str = "ERR no such key";
const INDEX_OUT_OF_RANGE: &str = "ERR index out of range";

/// Run `name` (already upper-cased) if it is one of this module's commands;
/// return `None` if it is not.
pub(crate) fn dispatch(store: &Store, name: &[u8], args: &[Bytes], now: u64) -> Option<Reply> {
    Some(match name {
        b"LPUSH" => push(store, "lpush", args, true, now),
        b"RPUSH" => push(store, "rpush", args, false, now),
        b"LPOP" => pop(store, "lpop", args, true, now),
        b"RPOP" => pop(store, "rpop", args, false, now),
        b"LRANGE" => lrange(store, args, now),
        b"LLEN" => llen(store, args, now),
        b"LINDEX" => lindex(store, args, now),
        b"LSET" => lset(store, args, now),
        b"LTRIM" => ltrim(store, args, now),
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

/// `LPUSH key value [value ...]` / `RPUSH key value [value ...]`
fn push(store: &Store, name: &str, args: &[Bytes], front: bool, now: u64) -> Reply {
    let [key, values @ ..] = args else {
        return Err(wrong_arity(name));
    };
    if values.is_empty() {
        return Err(wrong_arity(name));
    }
    let mut shard = store.lock(key);
    if !matches!(shard.get(key, now), None | Some(ValueRef::List(_))) {
        return Err(Resp::error(WRONG_TYPE));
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
        ] {
            assert_wrong_type(run(&e, line));
        }
        assert_eq!(run(&e, "GET s"), bulk("x"));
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
}
