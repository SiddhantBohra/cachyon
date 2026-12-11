//! Hash commands.

use crate::engine::{NOT_INTEGER, Reply, WRONG_TYPE, parse_i64, wrong_arity};
use crate::commands::owned;
use crate::resp::Resp;
use crate::store::{Shard, Store};
use crate::value::{Value, ValueRef};
use bytes::Bytes;
use std::collections::HashMap;

type Hash = HashMap<Bytes, Bytes>;

/// Run `name` (already upper-cased) if it is one of this module's commands;
/// return `None` if it is not.
pub(crate) fn dispatch(store: &Store, name: &[u8], args: &[Bytes], now: u64) -> Option<Reply> {
    let reply = match name {
        b"HSET" => hset(store, "hset", args, now).map(|added| Resp::Integer(added as i64)),
        b"HMSET" => hset(store, "hmset", args, now).map(|_| Resp::ok()),
        b"HGET" => hget(store, args, now),
        b"HMGET" => hmget(store, args, now),
        b"HDEL" => hdel(store, args, now),
        b"HGETALL" => hgetall(store, args, now),
        b"HLEN" => hlen(store, args, now),
        b"HEXISTS" => hexists(store, args, now),
        b"HINCRBY" => hincrby(store, args, now),
        b"HKEYS" => hkeys(store, args, now),
        b"HVALS" => hvals(store, args, now),
        _ => return None,
    };
    Some(reply)
}

/// The hash under `key`: `None` if the key is missing, an error if it holds
/// another type.
fn read_hash<'a>(shard: &'a mut Shard, key: &[u8], now: u64) -> Result<Option<&'a Hash>, Resp> {
    match shard.get(key, now) {
        None => Ok(None),
        Some(ValueRef::Hash(hash)) => Ok(Some(hash)),
        Some(_) => Err(Resp::error(WRONG_TYPE)),
    }
}

/// The hash under `key`, created if the key is missing. Callers must add at
/// least one field, so that no empty hash is left behind. A key of another
/// type is an error and is left untouched.
fn write_hash<'a>(shard: &'a mut Shard, key: &Bytes, now: u64) -> Result<&'a mut Hash, Resp> {
    match shard.get_or_insert_with(key, now, || Value::Hash(Hash::new())) {
        Value::Hash(hash) => Ok(hash),
        _ => Err(Resp::error(WRONG_TYPE)),
    }
}

/// HSET and HMSET: set the field/value pairs and return how many fields are
/// new.
fn hset(store: &Store, name: &str, args: &[Bytes], now: u64) -> Result<usize, Resp> {
    let Some((key, pairs)) = args.split_first() else {
        return Err(wrong_arity(name));
    };
    if pairs.is_empty() || pairs.len() % 2 != 0 {
        return Err(wrong_arity(name));
    }
    let mut shard = store.lock(key);
    let hash = write_hash(&mut shard, key, now)?;
    let mut added = 0;
    for pair in pairs.chunks_exact(2) {
        let value = owned(&pair[1]);
        // An existing field keeps its stored name; only a new one is copied.
        match hash.get_mut(&pair[0]) {
            Some(slot) => *slot = value,
            None => {
                hash.insert(owned(&pair[0]), value);
                added += 1;
            }
        }
    }
    shard.mark_changed();
    Ok(added)
}

fn hget(store: &Store, args: &[Bytes], now: u64) -> Reply {
    let [key, field] = args else {
        return Err(wrong_arity("hget"));
    };
    let mut shard = store.lock(key);
    let value = read_hash(&mut shard, key, now)?.and_then(|hash| hash.get(field));
    Ok(value.map_or(Resp::Null, |value| Resp::Bulk(value.clone())))
}

fn hmget(store: &Store, args: &[Bytes], now: u64) -> Reply {
    let Some((key, fields)) = args.split_first().filter(|(_, fields)| !fields.is_empty()) else {
        return Err(wrong_arity("hmget"));
    };
    let mut shard = store.lock(key);
    let hash = read_hash(&mut shard, key, now)?;
    let values = fields.iter().map(|field| {
        hash.and_then(|hash| hash.get(field))
            .map_or(Resp::Null, |value| Resp::Bulk(value.clone()))
    });
    Ok(Resp::Array(values.collect()))
}

fn hdel(store: &Store, args: &[Bytes], now: u64) -> Reply {
    let Some((key, fields)) = args.split_first().filter(|(_, fields)| !fields.is_empty()) else {
        return Err(wrong_arity("hdel"));
    };
    let mut shard = store.lock(key);
    let hash = match shard.get_mut(key, now) {
        None => return Ok(Resp::Integer(0)),
        Some(Value::Hash(hash)) => hash,
        Some(_) => return Err(Resp::error(WRONG_TYPE)),
    };
    let removed = fields
        .iter()
        .filter(|field| hash.remove(field.as_ref()).is_some())
        .count();
    if removed > 0 {
        shard.mark_changed();
    }
    shard.remove_if_empty(key);
    Ok(Resp::Integer(removed as i64))
}

fn hgetall(store: &Store, args: &[Bytes], now: u64) -> Reply {
    let [key] = args else {
        return Err(wrong_arity("hgetall"));
    };
    let mut shard = store.lock(key);
    let hash = read_hash(&mut shard, key, now)?;
    let pairs = hash
        .into_iter()
        .flatten()
        .flat_map(|(field, value)| [field.clone(), value.clone()]);
    Ok(Resp::bulk_array(pairs))
}

fn hlen(store: &Store, args: &[Bytes], now: u64) -> Reply {
    let [key] = args else {
        return Err(wrong_arity("hlen"));
    };
    let mut shard = store.lock(key);
    let len = read_hash(&mut shard, key, now)?.map_or(0, Hash::len);
    Ok(Resp::Integer(len as i64))
}

fn hexists(store: &Store, args: &[Bytes], now: u64) -> Reply {
    let [key, field] = args else {
        return Err(wrong_arity("hexists"));
    };
    let mut shard = store.lock(key);
    let exists = read_hash(&mut shard, key, now)?.is_some_and(|hash| hash.contains_key(field));
    Ok(Resp::Integer(exists.into()))
}

fn hincrby(store: &Store, args: &[Bytes], now: u64) -> Reply {
    let [key, field, amount] = args else {
        return Err(wrong_arity("hincrby"));
    };
    let amount = parse_i64(amount).ok_or_else(|| Resp::error(NOT_INTEGER))?;
    let mut shard = store.lock(key);
    // Work out the new value before touching the store, so that a failure
    // changes nothing and creates no key.
    let current = match read_hash(&mut shard, key, now)?.and_then(|hash| hash.get(field)) {
        None => 0,
        Some(text) => {
            parse_i64(text).ok_or_else(|| Resp::error("ERR hash value is not an integer"))?
        }
    };
    let next = current
        .checked_add(amount)
        .ok_or_else(|| Resp::error("ERR increment or decrement would overflow"))?;
    let value = Bytes::from(next.to_string());
    let hash = write_hash(&mut shard, key, now)?;
    match hash.get_mut(field) {
        Some(slot) => *slot = value,
        None => {
            hash.insert(owned(field), value);
        }
    }
    shard.mark_changed();
    Ok(Resp::Integer(next))
}

fn hkeys(store: &Store, args: &[Bytes], now: u64) -> Reply {
    let [key] = args else {
        return Err(wrong_arity("hkeys"));
    };
    let mut shard = store.lock(key);
    let hash = read_hash(&mut shard, key, now)?;
    Ok(Resp::bulk_array(hash.into_iter().flat_map(Hash::keys).cloned()))
}

fn hvals(store: &Store, args: &[Bytes], now: u64) -> Reply {
    let [key] = args else {
        return Err(wrong_arity("hvals"));
    };
    let mut shard = store.lock(key);
    let hash = read_hash(&mut shard, key, now)?;
    Ok(Resp::bulk_array(hash.into_iter().flat_map(Hash::values).cloned()))
}

#[cfg(test)]
mod tests {
    use crate::commands::testutil::{NOW, bulk, bulks, engine, is_error, run, run_at};
    use crate::engine::Engine;
    use crate::resp::Resp;

    const WRONG_TYPE_PREFIX: &str = "WRONGTYPE Operation against a key holding the wrong kind";

    /// The bulk strings of an array reply, as text.
    fn items(reply: Resp) -> Vec<String> {
        let Resp::Array(items) = reply else {
            panic!("not an array: {reply:?}");
        };
        items
            .into_iter()
            .map(|item| match item {
                Resp::Bulk(data) => String::from_utf8(data.to_vec()).unwrap(),
                other => panic!("not a bulk string: {other:?}"),
            })
            .collect()
    }

    fn sorted(mut items: Vec<String>) -> Vec<String> {
        items.sort();
        items
    }

    /// HGETALL as sorted (field, value) pairs.
    fn pairs(e: &Engine, key: &str) -> Vec<(String, String)> {
        let flat = items(run(e, &format!("HGETALL {key}")));
        assert_eq!(flat.len() % 2, 0);
        let mut pairs: Vec<_> = flat
            .chunks(2)
            .map(|pair| (pair[0].clone(), pair[1].clone()))
            .collect();
        pairs.sort();
        pairs
    }

    fn pair(field: &str, value: &str) -> (String, String) {
        (field.to_string(), value.to_string())
    }

    fn arity_error(e: &Engine, line: &str) {
        let name = line.split_whitespace().next().unwrap().to_ascii_lowercase();
        let expected = format!("ERR wrong number of arguments for '{name}' command");
        assert_eq!(run(e, line), Resp::error(expected), "{line}");
    }

    #[test]
    fn hset_and_hget() {
        let e = engine();
        assert_eq!(run(&e, "HSET h a 1"), Resp::Integer(1));
        assert_eq!(run(&e, "HGET h a"), bulk("1"));
        // Overwriting counts no new field.
        assert_eq!(run(&e, "HSET h a 2"), Resp::Integer(0));
        assert_eq!(run(&e, "HGET h a"), bulk("2"));
        assert_eq!(run(&e, "HGET h missing"), Resp::Null);
        assert_eq!(run(&e, "HGET nokey a"), Resp::Null);
        assert_eq!(run(&e, "EXISTS h"), Resp::Integer(1));
        assert_eq!(run(&e, "EXISTS nokey"), Resp::Integer(0));
    }

    #[test]
    fn hset_many_pairs_counts_new_fields_once() {
        let e = engine();
        // A field repeated in one call is new once; the last value wins.
        assert_eq!(run(&e, "HSET h a 1 b 2 a 3"), Resp::Integer(2));
        assert_eq!(pairs(&e, "h"), vec![pair("a", "3"), pair("b", "2")]);
        assert_eq!(run(&e, "HSET h b 9 c 4"), Resp::Integer(1));
        assert_eq!(run(&e, "HLEN h"), Resp::Integer(3));
    }

    #[test]
    fn commands_are_case_insensitive() {
        let e = engine();
        assert_eq!(run(&e, "hset h a 1"), Resp::Integer(1));
        assert_eq!(run(&e, "hGet h a"), bulk("1"));
    }

    #[test]
    fn hmset_and_hmget() {
        let e = engine();
        assert_eq!(run(&e, "HMSET h a 1 b 2"), Resp::ok());
        assert_eq!(run(&e, "HMSET h a 5"), Resp::ok());
        assert_eq!(
            run(&e, "HMGET h a zz b a"),
            Resp::Array(vec![bulk("5"), Resp::Null, bulk("2"), bulk("5")])
        );
        assert_eq!(
            run(&e, "HMGET nokey a b"),
            Resp::Array(vec![Resp::Null, Resp::Null])
        );
        // Reading does not create the key.
        assert_eq!(run(&e, "EXISTS nokey"), Resp::Integer(0));
    }

    #[test]
    fn hdel_removes_fields_and_empty_hashes() {
        let e = engine();
        run(&e, "HSET h a 1 b 2 c 3");
        // Missing and repeated fields are not counted.
        assert_eq!(run(&e, "HDEL h zz a a"), Resp::Integer(1));
        assert_eq!(run(&e, "HLEN h"), Resp::Integer(2));
        assert_eq!(run(&e, "HDEL h zz"), Resp::Integer(0));
        assert_eq!(run(&e, "EXISTS h"), Resp::Integer(1));
        assert_eq!(run(&e, "HDEL h b c"), Resp::Integer(2));
        assert_eq!(run(&e, "EXISTS h"), Resp::Integer(0));
        assert_eq!(run(&e, "DBSIZE"), Resp::Integer(0));
        assert_eq!(run(&e, "HDEL h a"), Resp::Integer(0));
        assert_eq!(run(&e, "HDEL nokey a"), Resp::Integer(0));
        assert_eq!(run(&e, "DBSIZE"), Resp::Integer(0));
        // The emptied key can be reused as another type.
        assert_eq!(run(&e, "SET h v"), Resp::ok());
        assert_eq!(run(&e, "GET h"), bulk("v"));
    }

    #[test]
    fn hgetall_hkeys_hvals() {
        let e = engine();
        run(&e, "HSET h a 1 b 2 c 1");
        assert_eq!(
            pairs(&e, "h"),
            vec![pair("a", "1"), pair("b", "2"), pair("c", "1")]
        );
        assert_eq!(sorted(items(run(&e, "HKEYS h"))), ["a", "b", "c"]);
        // Duplicate values are all returned.
        assert_eq!(sorted(items(run(&e, "HVALS h"))), ["1", "1", "2"]);

        // HKEYS and HVALS line up with HGETALL.
        let all = items(run(&e, "HGETALL h"));
        let keys: Vec<_> = all.iter().step_by(2).cloned().collect();
        let vals: Vec<_> = all.iter().skip(1).step_by(2).cloned().collect();
        assert_eq!(items(run(&e, "HKEYS h")), keys);
        assert_eq!(items(run(&e, "HVALS h")), vals);
    }

    #[test]
    fn missing_key_reads_are_empty() {
        let e = engine();
        assert_eq!(run(&e, "HGETALL nokey"), bulks(&[]));
        assert_eq!(run(&e, "HKEYS nokey"), bulks(&[]));
        assert_eq!(run(&e, "HVALS nokey"), bulks(&[]));
        assert_eq!(run(&e, "HLEN nokey"), Resp::Integer(0));
        assert_eq!(run(&e, "HEXISTS nokey a"), Resp::Integer(0));
        assert_eq!(run(&e, "DBSIZE"), Resp::Integer(0));
    }

    #[test]
    fn hlen_and_hexists() {
        let e = engine();
        run(&e, "HSET h a 1 b 2");
        assert_eq!(run(&e, "HLEN h"), Resp::Integer(2));
        assert_eq!(run(&e, "HEXISTS h a"), Resp::Integer(1));
        assert_eq!(run(&e, "HEXISTS h zz"), Resp::Integer(0));
    }

    #[test]
    fn hincrby() {
        let e = engine();
        // Creates the key and the field.
        assert_eq!(run(&e, "HINCRBY h n 5"), Resp::Integer(5));
        assert_eq!(run(&e, "HINCRBY h n -7"), Resp::Integer(-2));
        assert_eq!(run(&e, "HINCRBY h n 0"), Resp::Integer(-2));
        assert_eq!(run(&e, "HGET h n"), bulk("-2"));
        assert_eq!(run(&e, "HINCRBY h other 1"), Resp::Integer(1));
        assert_eq!(run(&e, "HLEN h"), Resp::Integer(2));
    }

    #[test]
    fn hincrby_errors_change_nothing() {
        let e = engine();
        run(&e, "HSET h text x plus +1 zeros 01 max 9223372036854775807");
        run(&e, "HSET h min -9223372036854775808");
        let before = pairs(&e, "h");
        assert_eq!(before.len(), 5);

        for field in ["text", "plus", "zeros"] {
            assert_eq!(
                run(&e, &format!("HINCRBY h {field} 1")),
                Resp::error("ERR hash value is not an integer")
            );
        }
        let overflow = Resp::error("ERR increment or decrement would overflow");
        assert_eq!(run(&e, "HINCRBY h max 1"), overflow);
        assert_eq!(run(&e, "HINCRBY h min -1"), overflow);
        let not_integer = Resp::error("ERR value is not an integer or out of range");
        assert_eq!(run(&e, "HINCRBY h max x"), not_integer);
        assert_eq!(run(&e, "HINCRBY h max 1.5"), not_integer);
        assert_eq!(run(&e, "HINCRBY h max 9223372036854775808"), not_integer);
        assert_eq!(pairs(&e, "h"), before);

        // The limits themselves are reachable.
        assert_eq!(run(&e, "HINCRBY h max -1"), Resp::Integer(i64::MAX - 1));
        assert_eq!(run(&e, "HINCRBY h max 1"), Resp::Integer(i64::MAX));

        // A failed increment on a missing key creates nothing.
        assert_eq!(run(&e, "HINCRBY nokey f x"), not_integer);
        assert_eq!(run(&e, "EXISTS nokey"), Resp::Integer(0));
    }

    #[test]
    fn wrong_type_is_rejected_and_changes_nothing() {
        let e = engine();
        run(&e, "SET s v");
        for line in [
            "HSET s a 1",
            "HMSET s a 1",
            "HGET s a",
            "HMGET s a b",
            "HDEL s a",
            "HGETALL s",
            "HLEN s",
            "HEXISTS s a",
            "HINCRBY s a 1",
            "HKEYS s",
            "HVALS s",
        ] {
            let reply = run(&e, line);
            assert!(is_error(&reply, WRONG_TYPE_PREFIX), "{line}: {reply:?}");
        }
        assert_eq!(run(&e, "GET s"), bulk("v"));
        // Argument errors are reported before the type is looked at.
        assert!(is_error(
            &run(&e, "HINCRBY s a x"),
            "ERR value is not an integer"
        ));
        arity_error(&e, "HSET s a");
    }

    #[test]
    fn arity_errors() {
        let e = engine();
        run(&e, "HSET h a 1");
        for line in [
            "HSET",
            "HSET h",
            "HSET h a",
            "HSET h a 1 b",
            "HMSET",
            "HMSET h",
            "HMSET h a",
            "HMSET h a 1 b",
            "HGET",
            "HGET h",
            "HGET h a b",
            "HMGET",
            "HMGET h",
            "HDEL",
            "HDEL h",
            "HGETALL",
            "HGETALL h x",
            "HLEN",
            "HLEN h x",
            "HEXISTS",
            "HEXISTS h",
            "HEXISTS h a b",
            "HINCRBY",
            "HINCRBY h",
            "HINCRBY h a",
            "HINCRBY h a 1 2",
            "HKEYS",
            "HKEYS h x",
            "HVALS",
            "HVALS h x",
            "hset h a",
        ] {
            arity_error(&e, line);
        }
        // Nothing was changed or created by the failed commands.
        assert_eq!(pairs(&e, "h"), vec![pair("a", "1")]);
        assert_eq!(run(&e, "DBSIZE"), Resp::Integer(1));
    }

    #[test]
    fn writes_keep_the_expiry() {
        let e = engine();
        run(&e, "HSET h a 1");
        run(&e, "EXPIRE h 100");
        run(&e, "HSET h b 2");
        run(&e, "HMSET h c 3");
        run(&e, "HINCRBY h n 1");
        run(&e, "HDEL h a");
        assert_eq!(run(&e, "TTL h"), Resp::Integer(100));
    }

    #[test]
    fn expired_hash_is_missing() {
        let e = engine();
        run(&e, "HSET h a 1 n 5");
        run(&e, "EXPIRE h 10");
        let later = NOW + 10_000;
        assert_eq!(run_at(&e, later, "HGET h a"), Resp::Null);
        assert_eq!(run_at(&e, later, "HLEN h"), Resp::Integer(0));
        assert_eq!(run_at(&e, later, "HGETALL h"), bulks(&[]));
        assert_eq!(run_at(&e, later, "HDEL h a"), Resp::Integer(0));
        // Writing starts a fresh hash with no expiry.
        assert_eq!(run_at(&e, later, "HINCRBY h n 1"), Resp::Integer(1));
        assert_eq!(run_at(&e, later, "HSET h b 2"), Resp::Integer(1));
        assert_eq!(run_at(&e, later, "HLEN h"), Resp::Integer(2));
        assert_eq!(run_at(&e, later, "TTL h"), Resp::Integer(-1));
    }

    #[test]
    fn concurrent_hincrby_is_not_lost() {
        let e = std::sync::Arc::new(engine());
        let threads: Vec<_> = (0..4)
            .map(|_| {
                let e = std::sync::Arc::clone(&e);
                std::thread::spawn(move || {
                    for _ in 0..2_000 {
                        run(&e, "HINCRBY h n 1");
                    }
                })
            })
            .collect();
        for thread in threads {
            thread.join().unwrap();
        }
        assert_eq!(run(&e, "HGET h n"), bulk("8000"));
    }
}
