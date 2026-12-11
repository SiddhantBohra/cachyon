//! Set commands.

use crate::engine::{parse_i64, wrong_arity, Reply, NOT_INTEGER, SYNTAX, WRONG_TYPE};
use crate::commands::owned;
use crate::resp::Resp;
use crate::store::{Shard, Store};
use crate::value::{Set, Value, ValueRef};
use bytes::Bytes;
use rand::Rng;
use std::collections::HashSet;

const SPOP_COUNT: &str = "ERR value is out of range, must be positive";
/// Most members `SRANDMEMBER` returns for a negative (repeating) count.
const MAX_REPEATED_MEMBERS: u64 = crate::resp::MAX_ARRAY_LEN as u64;
const REPEAT_COUNT_TOO_LARGE: &str = "ERR value is out of range, count must be at least -1048576";
const SRANDMEMBER_COUNT: &str =
    "ERR value is out of range, value must between -9223372036854775807 and 9223372036854775807";

/// Run `name` (already upper-cased) if it is one of this module's commands;
/// return `None` if it is not.
pub(crate) fn dispatch(store: &Store, name: &[u8], args: &[Bytes], now: u64) -> Option<Reply> {
    Some(match name {
        b"SADD" => sadd(store, args, now),
        b"SREM" => srem(store, args, now),
        b"SMEMBERS" => smembers(store, args, now),
        b"SISMEMBER" => sismember(store, args, now),
        b"SCARD" => scard(store, args, now),
        b"SPOP" => spop(store, args, now),
        b"SRANDMEMBER" => srandmember(store, args, now),
        b"SUNION" => combine(store, "sunion", Combine::Union, args, now),
        b"SINTER" => combine(store, "sinter", Combine::Inter, args, now),
        b"SDIFF" => combine(store, "sdiff", Combine::Diff, args, now),
        _ => return None,
    })
}

/// The set under `key`: `None` if the key is missing, an error if it holds
/// another type.
fn read_set<'a>(shard: &'a mut Shard, key: &[u8], now: u64) -> Result<Option<&'a Set>, Resp> {
    match shard.get(key, now) {
        None => Ok(None),
        Some(ValueRef::Set(set)) => Ok(Some(set)),
        Some(_) => Err(Resp::error(WRONG_TYPE)),
    }
}

/// Like [`read_set`], for modifying the set in place. Never creates the key.
fn write_set<'a>(
    shard: &'a mut Shard,
    key: &[u8],
    now: u64,
) -> Result<Option<&'a mut Set>, Resp> {
    match shard.get_mut(key, now) {
        None => Ok(None),
        Some(Value::Set(set)) => Ok(Some(set)),
        Some(_) => Err(Resp::error(WRONG_TYPE)),
    }
}

/// `SADD key member [member ...]`
fn sadd(store: &Store, args: &[Bytes], now: u64) -> Reply {
    let [key, members @ ..] = args else {
        return Err(wrong_arity("sadd"));
    };
    if members.is_empty() {
        return Err(wrong_arity("sadd"));
    }
    let mut shard = store.lock(key);
    // Check the type before creating anything, so a wrong-type key is left
    // alone.
    read_set(&mut shard, key, now)?;
    let Value::Set(set) = shard.get_or_insert_with(key, now, || Value::Set(Set::new())) else {
        return Err(Resp::error(WRONG_TYPE));
    };
    let added = members
        .iter()
        .filter(|member| !set.contains(member) && set.insert(owned(member)))
        .count();
    if added > 0 {
        shard.mark_changed();
    }
    Ok(Resp::Integer(added as i64))
}

/// `SREM key member [member ...]`
fn srem(store: &Store, args: &[Bytes], now: u64) -> Reply {
    let [key, members @ ..] = args else {
        return Err(wrong_arity("srem"));
    };
    if members.is_empty() {
        return Err(wrong_arity("srem"));
    }
    let mut shard = store.lock(key);
    let Some(set) = write_set(&mut shard, key, now)? else {
        return Ok(Resp::Integer(0));
    };
    let removed = members.iter().filter(|member| set.remove(member)).count();
    if removed > 0 {
        shard.mark_changed();
    }
    shard.remove_if_empty(key);
    Ok(Resp::Integer(removed as i64))
}

/// `SMEMBERS key`
fn smembers(store: &Store, args: &[Bytes], now: u64) -> Reply {
    let [key] = args else {
        return Err(wrong_arity("smembers"));
    };
    let mut shard = store.lock(key);
    let set = read_set(&mut shard, key, now)?;
    Ok(Resp::bulk_array(set.into_iter().flatten().cloned()))
}

/// `SISMEMBER key member`
fn sismember(store: &Store, args: &[Bytes], now: u64) -> Reply {
    let [key, member] = args else {
        return Err(wrong_arity("sismember"));
    };
    let mut shard = store.lock(key);
    let found = read_set(&mut shard, key, now)?.is_some_and(|set| set.contains(member));
    Ok(Resp::Integer(found as i64))
}

/// `SCARD key`
fn scard(store: &Store, args: &[Bytes], now: u64) -> Reply {
    let [key] = args else {
        return Err(wrong_arity("scard"));
    };
    let mut shard = store.lock(key);
    let len = read_set(&mut shard, key, now)?.map_or(0, Set::len);
    Ok(Resp::Integer(len as i64))
}

/// `SPOP key [count]`. Without a count the reply is one member or nil; with
/// one it is always an array.
fn spop(store: &Store, args: &[Bytes], now: u64) -> Reply {
    let (key, count) = match args {
        [] => return Err(wrong_arity("spop")),
        [key] => (key, None),
        [key, count] => {
            // The count is validated before the key is looked at.
            let count = parse_i64(count)
                .and_then(|count| usize::try_from(count).ok())
                .ok_or_else(|| Resp::error(SPOP_COUNT))?;
            (key, Some(count))
        }
        _ => return Err(Resp::error(SYNTAX)),
    };
    let mut shard = store.lock(key);
    let Some(set) = write_set(&mut shard, key, now)? else {
        return Ok(if count.is_some() { Resp::Array(Vec::new()) } else { Resp::Null });
    };
    let mut rng = rand::thread_rng();
    let Some(count) = count else {
        // A stored set is never empty, but do not rely on it for the index.
        let member = (!set.is_empty()).then(|| set.swap_remove(rng.gen_range(0..set.len())));
        if let Some(member) = &member {
            log_popped(key, std::slice::from_ref(member));
            shard.mark_changed();
        }
        shard.remove_if_empty(key);
        return Ok(member.map_or(Resp::Null, Resp::Bulk));
    };
    if count >= set.len() {
        // Everything goes, and an empty set must not stay behind.
        let all = std::mem::take(set);
        shard.remove(key, now);
        return Ok(Resp::bulk_array(all));
    }
    // Drawing without replacement, one uniform pick at a time, gives every
    // subset of `count` members the same chance, in O(count).
    let popped: Vec<Bytes> = (0..count)
        .map(|_| set.swap_remove(rng.gen_range(0..set.len())))
        .collect();
    if !popped.is_empty() {
        log_popped(key, &popped);
        shard.mark_changed();
    }
    Ok(Resp::bulk_array(popped))
}

/// Have the journal log a random pop as what it did: `SREM` of the members
/// taken. (A pop of the whole set is not random, and is logged as itself.)
fn log_popped(key: &Bytes, popped: &[Bytes]) {
    if !crate::journal::recording() || popped.is_empty() {
        return;
    }
    let records = popped
        .chunks(1024)
        .map(|members| {
            let mut record = Vec::with_capacity(members.len() + 2);
            record.push(Bytes::from_static(b"SREM"));
            record.push(key.clone());
            record.extend_from_slice(members);
            record
        })
        .collect();
    crate::journal::set_effect(records);
}

/// `SRANDMEMBER key [count]`. A positive count returns up to that many
/// distinct members; a negative one returns exactly `|count|` members and may
/// repeat them.
fn srandmember(store: &Store, args: &[Bytes], now: u64) -> Reply {
    let (key, count) = match args {
        [] => return Err(wrong_arity("srandmember")),
        [key] => (key, None),
        [key, count] => {
            let count = parse_i64(count).ok_or_else(|| Resp::error(NOT_INTEGER))?;
            if count == i64::MIN {
                return Err(Resp::error(SRANDMEMBER_COUNT));
            }
            (key, Some(count))
        }
        _ => return Err(Resp::error(SYNTAX)),
    };
    let mut shard = store.lock(key);
    let set = read_set(&mut shard, key, now)?;
    let mut rng = rand::thread_rng();
    let set = set.filter(|set| !set.is_empty());
    // One uniformly chosen member; the set is not empty.
    let pick = |set: &Set, rng: &mut rand::rngs::ThreadRng| {
        Resp::Bulk(set.get(rng.gen_range(0..set.len())).cloned().unwrap_or_default())
    };
    let Some(count) = count else {
        return Ok(set.map_or(Resp::Null, |set| pick(set, &mut rng)));
    };
    let Some(set) = set else {
        return Ok(Resp::Array(Vec::new()));
    };
    if count >= 0 {
        let wanted = usize::try_from(count).unwrap_or(usize::MAX);
        if wanted >= set.len() {
            return Ok(Resp::bulk_array(set.iter().cloned()));
        }
        // Distinct positions, uniformly: O(wanted) expected, unless `wanted`
        // is a large fraction of the set.
        let chosen = rand::seq::index::sample(&mut rng, set.len(), wanted);
        return Ok(Resp::bulk_array(
            chosen.into_iter().filter_map(|position| set.get(position).cloned()),
        ));
    }
    // With repeats: independent uniform draws. Unlike Redis, refuse a count
    // no reply could reasonably hold: building billions of elements under
    // the shard lock would exhaust memory.
    if count.unsigned_abs() > MAX_REPEATED_MEMBERS {
        return Err(Resp::error(REPEAT_COUNT_TOO_LARGE));
    }
    Ok(Resp::Array((0..count.unsigned_abs()).map(|_| pick(set, &mut rng)).collect()))
}

enum Combine {
    Union,
    Inter,
    Diff,
}

/// SUNION, SINTER and SDIFF: combine the sets under `keys`, with a missing key
/// counting as an empty set.
fn combine(store: &Store, name: &str, how: Combine, keys: &[Bytes], now: u64) -> Reply {
    if keys.is_empty() {
        return Err(wrong_arity(name));
    }
    let mut locked = store.lock_many(keys);
    // Every key is type-checked before anything is computed, so a wrong-type
    // key is an error even when the result is already known to be empty.
    for key in keys {
        read_set(locked.shard(key), key, now)?;
    }
    let mut keys = keys.iter();
    let mut result: HashSet<Bytes> = match keys.next() {
        Some(first) => read_set(locked.shard(first), first, now)?
            .map(|set| set.iter().cloned().collect())
            .unwrap_or_default(),
        None => HashSet::new(),
    };
    for key in keys {
        let other = read_set(locked.shard(key), key, now)?;
        match (&how, other) {
            (Combine::Union, Some(other)) => result.extend(other.iter().cloned()),
            (Combine::Inter, Some(other)) => result.retain(|member| other.contains(member)),
            (Combine::Inter, None) => result.clear(),
            (Combine::Diff, Some(other)) => result.retain(|member| !other.contains(member)),
            (Combine::Union | Combine::Diff, None) => {}
        }
    }
    Ok(Resp::bulk_array(result))
}

#[cfg(test)]
mod tests {
    use super::{SPOP_COUNT, SRANDMEMBER_COUNT};
    use crate::commands::testutil::{bulk, bulks, engine, is_error, run, run_at, NOW};
    use crate::engine::{Engine, NOT_INTEGER, SYNTAX, WRONG_TYPE};
    use crate::resp::Resp;

    fn empty() -> Resp {
        Resp::Array(Vec::new())
    }

    /// The members of an array reply, sorted, since set order is unspecified.
    fn sorted(reply: Resp) -> Vec<String> {
        let Resp::Array(items) = reply else {
            panic!("expected an array, got {reply:?}");
        };
        let mut members: Vec<String> = items
            .into_iter()
            .map(|item| match item {
                Resp::Bulk(member) => String::from_utf8(member.to_vec()).unwrap(),
                other => panic!("expected a bulk string, got {other:?}"),
            })
            .collect();
        members.sort();
        members
    }

    fn members(e: &Engine, line: &str) -> Vec<String> {
        sorted(run(e, line))
    }

    fn arity(reply: &Resp, name: &str) -> bool {
        is_error(reply, &format!("ERR wrong number of arguments for '{name}' command"))
    }

    #[test]
    fn sadd_smembers_scard_sismember() {
        let e = engine();
        assert_eq!(run(&e, "SADD s a b c"), Resp::Integer(3));
        assert_eq!(run(&e, "SADD s a a d"), Resp::Integer(1));
        assert_eq!(run(&e, "sadd s a"), Resp::Integer(0));
        assert_eq!(members(&e, "SMEMBERS s"), ["a", "b", "c", "d"]);
        assert_eq!(run(&e, "SCARD s"), Resp::Integer(4));
        assert_eq!(run(&e, "SISMEMBER s a"), Resp::Integer(1));
        assert_eq!(run(&e, "SISMEMBER s zz"), Resp::Integer(0));
        assert_eq!(run(&e, "EXISTS s"), Resp::Integer(1));
    }

    #[test]
    fn missing_keys_read_as_empty_and_are_not_created() {
        let e = engine();
        assert_eq!(run(&e, "SMEMBERS missing"), empty());
        assert_eq!(run(&e, "SCARD missing"), Resp::Integer(0));
        assert_eq!(run(&e, "SISMEMBER missing a"), Resp::Integer(0));
        assert_eq!(run(&e, "SREM missing a"), Resp::Integer(0));
        assert_eq!(run(&e, "SPOP missing"), Resp::Null);
        assert_eq!(run(&e, "SPOP missing 3"), empty());
        assert_eq!(run(&e, "SPOP missing 0"), empty());
        assert_eq!(run(&e, "SRANDMEMBER missing"), Resp::Null);
        assert_eq!(run(&e, "SRANDMEMBER missing 3"), empty());
        assert_eq!(run(&e, "SRANDMEMBER missing -3"), empty());
        assert_eq!(run(&e, "SRANDMEMBER missing 0"), empty());
        assert_eq!(run(&e, "SUNION missing"), empty());
        assert_eq!(run(&e, "SINTER missing other"), empty());
        assert_eq!(run(&e, "SDIFF missing other"), empty());
        assert_eq!(run(&e, "DBSIZE"), Resp::Integer(0));
    }

    #[test]
    fn arity_errors() {
        let e = engine();
        run(&e, "SADD s a");
        for (line, name) in [
            ("SADD", "sadd"),
            ("SADD s", "sadd"),
            ("SREM", "srem"),
            ("SREM s", "srem"),
            ("SMEMBERS", "smembers"),
            ("SMEMBERS s x", "smembers"),
            ("SISMEMBER s", "sismember"),
            ("SISMEMBER s a b", "sismember"),
            ("SCARD", "scard"),
            ("SCARD s t", "scard"),
            ("SPOP", "spop"),
            ("SRANDMEMBER", "srandmember"),
            ("SUNION", "sunion"),
            ("SINTER", "sinter"),
            ("SDIFF", "sdiff"),
        ] {
            assert!(arity(&run(&e, line), name), "{line}");
        }
        assert_eq!(run(&e, "SPOP s 1 2"), Resp::error(SYNTAX));
        assert_eq!(run(&e, "SRANDMEMBER s 1 2"), Resp::error(SYNTAX));
        assert_eq!(members(&e, "SMEMBERS s"), ["a"]);
    }

    #[test]
    fn wrong_type_is_rejected_and_changes_nothing() {
        let e = engine();
        run(&e, "SET str x");
        run(&e, "SADD s a");
        for line in [
            "SADD str a",
            "SREM str a",
            "SMEMBERS str",
            "SISMEMBER str a",
            "SCARD str",
            "SPOP str",
            "SPOP str 0",
            "SPOP str 2",
            "SRANDMEMBER str",
            "SRANDMEMBER str 0",
            "SRANDMEMBER str -2",
            "SUNION str",
            "SUNION s str",
            "SINTER missing str",
            "SINTER str missing",
            "SDIFF missing str",
            "SDIFF s str",
        ] {
            assert_eq!(run(&e, line), Resp::error(WRONG_TYPE), "{line}");
        }
        assert_eq!(run(&e, "GET str"), bulk("x"));
        assert_eq!(run(&e, "DBSIZE"), Resp::Integer(2));
    }

    #[test]
    fn srem_removes_members_and_deletes_an_emptied_set() {
        let e = engine();
        run(&e, "SADD s a b c");
        assert_eq!(run(&e, "SREM s a a zz"), Resp::Integer(1));
        assert_eq!(run(&e, "SREM s zz"), Resp::Integer(0));
        assert_eq!(members(&e, "SMEMBERS s"), ["b", "c"]);
        assert_eq!(run(&e, "SREM s b c"), Resp::Integer(2));
        assert_eq!(run(&e, "EXISTS s"), Resp::Integer(0));
        assert_eq!(run(&e, "DBSIZE"), Resp::Integer(0));
        assert_eq!(run(&e, "SCARD s"), Resp::Integer(0));
    }

    #[test]
    fn spop_without_count() {
        let e = engine();
        run(&e, "SADD s a b c");
        let mut popped = Vec::new();
        for left in (0..3).rev() {
            let Resp::Bulk(member) = run(&e, "SPOP s") else {
                panic!("expected a member");
            };
            popped.push(String::from_utf8(member.to_vec()).unwrap());
            assert_eq!(run(&e, "SCARD s"), Resp::Integer(left));
        }
        popped.sort();
        assert_eq!(popped, ["a", "b", "c"]);
        assert_eq!(run(&e, "EXISTS s"), Resp::Integer(0));
        assert_eq!(run(&e, "DBSIZE"), Resp::Integer(0));
        assert_eq!(run(&e, "SPOP s"), Resp::Null);
    }

    #[test]
    fn spop_with_count() {
        let e = engine();
        run(&e, "SADD s a b c d e");
        assert_eq!(run(&e, "SPOP s 0"), empty());
        assert_eq!(run(&e, "SCARD s"), Resp::Integer(5));

        let popped = members(&e, "SPOP s 2");
        assert_eq!(popped.len(), 2);
        assert_ne!(popped[0], popped[1]);
        let left = members(&e, "SMEMBERS s");
        assert_eq!(left.len(), 3);
        assert!(popped.iter().all(|member| !left.contains(member)));

        // A count larger than the set pops everything and deletes the key.
        assert_eq!(members(&e, "SPOP s 10"), left);
        assert_eq!(run(&e, "EXISTS s"), Resp::Integer(0));
        assert_eq!(run(&e, "DBSIZE"), Resp::Integer(0));

        run(&e, "SADD s a b");
        assert_eq!(members(&e, "SPOP s 2"), ["a", "b"]);
        assert_eq!(run(&e, "EXISTS s"), Resp::Integer(0));
        run(&e, "SADD s a b");
        assert_eq!(members(&e, "SPOP s 9223372036854775807"), ["a", "b"]);
        assert_eq!(run(&e, "EXISTS s"), Resp::Integer(0));
    }

    #[test]
    fn spop_count_is_validated_before_the_key() {
        let e = engine();
        run(&e, "SADD s a b c");
        run(&e, "SET str x");
        for key in ["s", "str", "missing"] {
            for count in ["-1", "abc", "01", "+1", "1.5", "9223372036854775808"] {
                assert_eq!(
                    run(&e, &format!("SPOP {key} {count}")),
                    Resp::error(SPOP_COUNT),
                    "{key} {count}"
                );
            }
        }
        assert_eq!(run(&e, "SCARD s"), Resp::Integer(3));
    }

    #[test]
    fn srandmember_without_count() {
        let e = engine();
        run(&e, "SADD s a b c");
        for _ in 0..20 {
            let reply = run(&e, "SRANDMEMBER s");
            assert!([bulk("a"), bulk("b"), bulk("c")].contains(&reply), "{reply:?}");
        }
        assert_eq!(run(&e, "SCARD s"), Resp::Integer(3));
    }

    #[test]
    fn srandmember_positive_count_returns_distinct_members() {
        let e = engine();
        run(&e, "SADD s a b c d");
        assert_eq!(run(&e, "SRANDMEMBER s 0"), empty());
        for _ in 0..20 {
            let mut chosen = members(&e, "SRANDMEMBER s 2");
            assert_eq!(chosen.len(), 2);
            chosen.dedup();
            assert_eq!(chosen.len(), 2);
            assert!(chosen.iter().all(|m| ["a", "b", "c", "d"].contains(&m.as_str())));
        }
        assert_eq!(members(&e, "SRANDMEMBER s 4"), ["a", "b", "c", "d"]);
        assert_eq!(members(&e, "SRANDMEMBER s 10"), ["a", "b", "c", "d"]);
        assert_eq!(members(&e, "SRANDMEMBER s 9223372036854775807"), ["a", "b", "c", "d"]);
        assert_eq!(run(&e, "SCARD s"), Resp::Integer(4));
    }

    #[test]
    fn srandmember_negative_count_returns_exactly_that_many_with_repeats() {
        let e = engine();
        run(&e, "SADD s a b c");
        for count in [1, 3, 5, 50] {
            let chosen = members(&e, &format!("SRANDMEMBER s -{count}"));
            assert_eq!(chosen.len(), count);
            assert!(chosen.iter().all(|m| ["a", "b", "c"].contains(&m.as_str())));
        }
        run(&e, "SADD one x");
        assert_eq!(run(&e, "SRANDMEMBER one -3"), bulks(&["x", "x", "x"]));
        assert_eq!(run(&e, "SCARD s"), Resp::Integer(3));
    }

    #[test]
    fn srandmember_refuses_huge_repeat_counts() {
        let e = engine();
        run(&e, "SADD s a b");
        assert_eq!(members(&e, "SRANDMEMBER s -1048576").len(), 1_048_576);
        for count in ["-1048577", "-9223372036854775807"] {
            assert_eq!(
                run(&e, &format!("SRANDMEMBER s {count}")),
                Resp::error(super::REPEAT_COUNT_TOO_LARGE)
            );
        }
        // A missing key still answers with an empty array.
        assert_eq!(run(&e, "SRANDMEMBER missing -9223372036854775807"), empty());
    }

    #[test]
    fn srandmember_count_is_validated_before_the_key() {
        let e = engine();
        run(&e, "SADD s a b c");
        run(&e, "SET str x");
        for key in ["s", "str", "missing"] {
            for count in ["abc", "01", "-0", "1.5", "9223372036854775808", "-9223372036854775809"]
            {
                assert_eq!(
                    run(&e, &format!("SRANDMEMBER {key} {count}")),
                    Resp::error(NOT_INTEGER),
                    "{key} {count}"
                );
            }
            assert_eq!(
                run(&e, &format!("SRANDMEMBER {key} -9223372036854775808")),
                Resp::error(SRANDMEMBER_COUNT),
                "{key}"
            );
        }
    }

    #[test]
    fn sunion_sinter_sdiff() {
        let e = engine();
        run(&e, "SADD s a b c");
        run(&e, "SADD t b c d");
        run(&e, "SADD u c e");
        assert_eq!(members(&e, "SUNION s"), ["a", "b", "c"]);
        assert_eq!(members(&e, "SUNION s t"), ["a", "b", "c", "d"]);
        assert_eq!(members(&e, "SUNION s missing t u"), ["a", "b", "c", "d", "e"]);
        assert_eq!(members(&e, "SUNION s s"), ["a", "b", "c"]);

        assert_eq!(members(&e, "SINTER s"), ["a", "b", "c"]);
        assert_eq!(members(&e, "SINTER s t"), ["b", "c"]);
        assert_eq!(members(&e, "SINTER s t u"), ["c"]);
        assert_eq!(members(&e, "SINTER s s"), ["a", "b", "c"]);
        assert_eq!(run(&e, "SINTER s missing"), empty());
        assert_eq!(run(&e, "SINTER missing s"), empty());

        assert_eq!(members(&e, "SDIFF s"), ["a", "b", "c"]);
        assert_eq!(members(&e, "SDIFF s t"), ["a"]);
        assert_eq!(members(&e, "SDIFF t s"), ["d"]);
        assert_eq!(members(&e, "SDIFF s t missing"), ["a"]);
        assert_eq!(members(&e, "SDIFF s missing"), ["a", "b", "c"]);
        assert_eq!(run(&e, "SDIFF s s"), empty());
        assert_eq!(run(&e, "SDIFF s t u"), bulks(&["a"]));
        assert_eq!(run(&e, "SDIFF missing s"), empty());

        // The sources are untouched and nothing was created.
        assert_eq!(members(&e, "SMEMBERS s"), ["a", "b", "c"]);
        assert_eq!(run(&e, "DBSIZE"), Resp::Integer(3));
    }

    #[test]
    fn modifying_a_set_keeps_its_expiry() {
        let e = engine();
        run(&e, "SADD s a b c d");
        assert_eq!(run(&e, "EXPIRE s 100"), Resp::Integer(1));
        run(&e, "SADD s e");
        run(&e, "SREM s a");
        assert_eq!(members(&e, "SPOP s 1").len(), 1);
        assert!(matches!(run(&e, "SPOP s"), Resp::Bulk(_)));
        assert_eq!(run(&e, "TTL s"), Resp::Integer(100));
        assert_eq!(run(&e, "SCARD s"), Resp::Integer(2));
    }

    #[test]
    fn an_expired_set_reads_as_missing_and_sadd_starts_afresh() {
        let e = engine();
        run(&e, "SADD s a b");
        run(&e, "PEXPIRE s 100");
        let later = NOW + 100;
        assert_eq!(run_at(&e, later, "SMEMBERS s"), empty());
        assert_eq!(run_at(&e, later, "SPOP s"), Resp::Null);
        assert_eq!(run_at(&e, later, "SUNION s"), empty());
        assert_eq!(run_at(&e, later, "SADD s c"), Resp::Integer(1));
        assert_eq!(run_at(&e, later, "SMEMBERS s"), bulks(&["c"]));
        assert_eq!(run_at(&e, later, "TTL s"), Resp::Integer(-1));
    }
}
