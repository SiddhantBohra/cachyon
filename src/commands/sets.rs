//! Set commands.
//!
//! A member can have an expiry of its own (`SEXPIRE` and its kin, and
//! `SADDEX`). The store takes expired members out of a set before it lends
//! the set (see [`crate::value::Set`]), so no command here ever sees one,
//! and a set whose last member expired is a missing key. Redis removes
//! expired members in the background instead, some tens of milliseconds
//! late, and until then is of two minds about them: `SISMEMBER`,
//! `SMEMBERS`, `SSCAN`, `SRANDMEMBER`, `SPOP` and the set algebra already
//! hide them, while `SCARD` still counts them, `SREM` still removes them
//! (and says so), and `EXISTS`, `TYPE` and `DBSIZE` still find a set made
//! of nothing else. Here a member is gone for every command at the moment
//! it expires. (All but `DBSIZE`, which counts a set whose last member
//! expired until a command or the sweeper has met it, as it counts a key
//! that expired.) Redis is late in `INFO` too: its `subexpiry` goes on
//! counting a set whose only member with an expiry was removed or moved
//! away until that member's time has come, where the count here is of the
//! sets that have such a member now.
//!
//! What the other commands do to a member's expiry: `SADD` leaves an
//! existing member's alone, `SADDEX` without `KEEPTTL` replaces it (with
//! none, if no time is given), `SREM` and `SPOP` take it with the member.
//! `SMOVE` carries it: the member has in the destination the expiry, or the
//! lack of one, that it had in the source, whatever it had there before.
//! `SUNIONSTORE`, `SINTERSTORE` and `SDIFFSTORE` carry it too. A member of
//! a union expires when the last of its expiries in the sets it came from
//! would have, and of an intersection at the soonest of them, the sets
//! where it has none not counting either way; one of a difference keeps
//! what it had in the first set. A key's own expiry and its members' are
//! independent, and `RENAME`, `COPY` and `DUMP`/`RESTORE` carry them along.

use crate::commands::hashes::{
    conditioned, counted, field_count, field_deadline, unknown_argument, Base, Counted, Unit,
    MISSING_EXPIRE, UNCOUNTED_ARGUMENTS,
};
use crate::commands::keyspace::glob_match;
use crate::engine::{c_str, parse_i64, wrong_arity, Reply, NOT_INTEGER, SYNTAX, WRONG_TYPE};
use crate::journal;
use crate::resp::Resp;
use crate::store::{Locked, Shard, Store};
use crate::value::{Set, SetMember, Value, ValueRef};
use bytes::Bytes;
use rand::RngExt;
use std::collections::{HashMap, HashSet};
use std::hash::Hasher;

const SPOP_COUNT: &str = "ERR value is out of range, must be positive";
/// Most members `SRANDMEMBER` returns for a negative (repeating) count.
const MAX_REPEATED_MEMBERS: u64 = crate::resp::MAX_ARRAY_LEN as u64;
const REPEAT_COUNT_TOO_LARGE: &str = "ERR value is out of range, count must be at least -1048576";
const SRANDMEMBER_COUNT: &str =
    "ERR value is out of range, value must between -9223372036854775807 and 9223372036854775807";
/// `SINTERCARD`'s errors, worded as Redis words them.
const SINTERCARD_NUMKEYS: &str = "ERR numkeys should be greater than 0";
const SINTERCARD_TOO_MANY_KEYS: &str = "ERR Number of keys can't be greater than number of args";
const SINTERCARD_LIMIT: &str = "ERR LIMIT can't be negative";
/// NOVALUES is an `HSCAN` option; Redis reads it for every `*SCAN`, so `SSCAN`
/// must refuse it with this wording rather than a syntax error.
const NOVALUES_ONLY_HSCAN: &str = "ERR NOVALUES option can only be used in HSCAN";
/// Members one `SSCAN` call examines by default.
const SSCAN_COUNT: usize = 10;

/// `MEMBERS nummembers member [member ...]` in the commands about the
/// expiry of members, and what Redis says when it is misused.
const MEMBERS: Counted = Counted {
    keyword: b"MEMBERS",
    missing: "ERR Mandatory argument MEMBERS is missing or not at the right position",
    count: "ERR Number of members must be a positive integer",
    mismatch: "ERR The `nummembers` parameter must match the number of arguments",
    unfollowed: "ERR MEMBERS requires at least nummembers and one member argument",
    not_positive: "ERR Parameter `numMembers` should be greater than 0",
    twice: "ERR MEMBERS keyword specified multiple times",
    absent: "ERR missing MEMBERS argument",
};
const INVALID_MEMBER_COUNT: &str = "ERR invalid number of members";
const ONE_EXPIRY: &str = "ERR Only one of EX, PX, EXAT, PXAT or KEEPTTL arguments can be specified";
const ONE_EXISTENCE: &str = "ERR Only one of MXX or MNX arguments can be specified";

/// Run `name` (already upper-cased) if it is one of this module's commands;
/// return `None` if it is not.
pub(crate) fn dispatch(store: &Store, name: &[u8], args: &[Bytes], now: u64) -> Option<Reply> {
    Some(match name {
        b"SADD" => sadd(store, args, now),
        b"SREM" => srem(store, args, now),
        b"SMEMBERS" => smembers(store, args, now),
        b"SMISMEMBER" => smismember(store, args, now),
        b"SISMEMBER" => sismember(store, args, now),
        b"SMOVE" => smove(store, args, now),
        b"SCARD" => scard(store, args, now),
        b"SPOP" => spop(store, args, now),
        b"SRANDMEMBER" => srandmember(store, args, now),
        b"SUNION" => combine(store, "sunion", Combine::Union, args, now),
        b"SINTER" => combine(store, "sinter", Combine::Inter, args, now),
        b"SDIFF" => combine(store, "sdiff", Combine::Diff, args, now),
        b"SUNIONSTORE" => store_combine(store, "sunionstore", Combine::Union, args, now),
        b"SINTERSTORE" => store_combine(store, "sinterstore", Combine::Inter, args, now),
        b"SDIFFSTORE" => store_combine(store, "sdiffstore", Combine::Diff, args, now),
        b"SINTERCARD" => card(store, "sintercard", Combine::Inter, args, now),
        b"SUNIONCARD" => card(store, "sunioncard", Combine::Union, args, now),
        b"SDIFFCARD" => card(store, "sdiffcard", Combine::Diff, args, now),
        b"SSCAN" => sscan(store, args, now),
        b"SEXPIRE" => sexpire(store, "sexpire", Unit::Seconds, Base::Now, args, now),
        b"SPEXPIRE" => sexpire(store, "spexpire", Unit::Millis, Base::Now, args, now),
        b"SEXPIREAT" => sexpire(store, "sexpireat", Unit::Seconds, Base::Epoch, args, now),
        b"SPEXPIREAT" => sexpire(store, "spexpireat", Unit::Millis, Base::Epoch, args, now),
        b"STTL" => member_times(store, "sttl", args, now, |at, now| (at - now + 999) / 1000),
        b"SPTTL" => member_times(store, "spttl", args, now, |at, now| at - now),
        b"SEXPIRETIME" => member_times(store, "sexpiretime", args, now, |at, _| (at + 999) / 1000),
        b"SPEXPIRETIME" => member_times(store, "spexpiretime", args, now, |at, _| at),
        b"SPERSIST" => spersist(store, args, now),
        b"SADDEX" => saddex(store, args, now),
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
    match read_set(&mut shard, key, now)? {
        Some(set) => {
            let Some(first_new) = members.iter().position(|member| !set.contains(member)) else {
                return Ok(Resp::Integer(0));
            };
            let Some(Value::Set(set)) = shard.get_mut(key, now) else {
                unreachable!("just read as a live Set under the same shard lock");
            };
            let mut added = 0usize;
            for member in &members[first_new..] {
                if set.insert_slice(member) {
                    added += 1;
                }
            }
            if added > 0 {
                shard.mark_changed();
            }
            Ok(Resp::Integer(added as i64))
        }
        None => {
            let mut set = Set::with_capacity(members.len());
            for member in members {
                set.insert_slice(member);
            }
            let added = set.len();
            shard.set(key, Value::Set(set), None);
            Ok(Resp::Integer(added as i64))
        }
    }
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
    let refile = set.tracks_expiry();
    if removed > 0 {
        shard.mark_changed();
    }
    if !shard.remove_if_empty(key) && refile && removed > 0 {
        shard.refile_fields(key);
    }
    Ok(Resp::Integer(removed as i64))
}

/// `SMISMEMBER key member [member ...]`: 0 or 1 per member, in argument
/// order.
fn smismember(store: &Store, args: &[Bytes], now: u64) -> Reply {
    let [key, members @ ..] = args else {
        return Err(wrong_arity("smismember"));
    };
    if members.is_empty() {
        return Err(wrong_arity("smismember"));
    }
    let mut shard = store.lock(key);
    let set = read_set(&mut shard, key, now)?;
    Ok(Resp::Array(
        members
            .iter()
            .map(|member| Resp::Integer(set.is_some_and(|set| set.contains(member)) as i64))
            .collect(),
    ))
}

/// `SMOVE src dst member`: 1 when the member was taken out of `src` and put
/// into `dst`, 0 when there was nothing to move. The member's expiry moves
/// with it: in `dst` it has the one it had in `src`, or none if it had none
/// there, also when `dst` held the member already.
fn smove(store: &Store, args: &[Bytes], now: u64) -> Reply {
    let [src, dst, member] = args else {
        return Err(wrong_arity("smove"));
    };
    let mut locked = store.lock_many(&[src, dst]);
    // A missing source moves nothing, and answers 0 before the destination is
    // looked at.
    let Some(source) = read_set(locked.shard(src), src, now)? else {
        return Ok(Resp::Integer(0));
    };
    let present = source.contains(member);
    let expiry = source.expiry_of(member);
    // Once the source exists, the destination must be a set too, even when the
    // member is not there to move.
    read_set(locked.shard(dst), dst, now)?;
    // Moving a member into the set it is already in changes nothing.
    if src == dst {
        return Ok(Resp::Integer(present as i64));
    }
    if !present {
        return Ok(Resp::Integer(0));
    }
    let mut refile = false;
    if let Some(set) = write_set(locked.shard(src), src, now)? {
        set.remove(member);
        refile = set.tracks_expiry();
    }
    locked.shard(src).mark_changed();
    // An empty set must not be left behind as `src`.
    if !locked.shard(src).remove_if_empty(src) && refile {
        locked.shard(src).refile_fields(src);
    }
    let shard = locked.shard(dst);
    let Value::Set(set) = shard.get_or_insert_with(dst, now, || Value::Set(Set::new())) else {
        // Unreachable: the destination was type-checked above.
        return Err(Resp::error(WRONG_TYPE));
    };
    let mut changed = set.insert_slice(member);
    match expiry {
        Some(at) if set.expiry_of(member) != Some(at) => changed |= set.set_expiry(member, at),
        Some(_) => {}
        None => changed |= set.persist(member),
    }
    if changed {
        shard.mark_changed();
        shard.refile_fields(dst);
    }
    Ok(Resp::Integer(1))
}

/// `SMEMBERS key`
fn smembers(store: &Store, args: &[Bytes], now: u64) -> Reply {
    let [key] = args else {
        return Err(wrong_arity("smembers"));
    };
    let mut shard = store.lock(key);
    let set = read_set(&mut shard, key, now)?;
    Ok(Resp::Set(
        set.into_iter()
            .flatten()
            .map(|member| Resp::Bulk(member.to_bytes()))
            .collect(),
    ))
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
        return Ok(if count.is_some() { Resp::Set(Vec::new()) } else { Resp::Null });
    };
    let mut rng = rand::rng();
    let Some(count) = count else {
        // A stored set is never empty, but do not rely on it for the index.
        let member = (!set.is_empty()).then(|| set.swap_remove(rng.random_range(0..set.len())));
        let refile = set.tracks_expiry();
        if let Some(member) = &member {
            log_popped(key, std::slice::from_ref(member));
            shard.mark_changed();
        }
        if !shard.remove_if_empty(key) && refile {
            shard.refile_fields(key);
        }
        return Ok(member.map_or(Resp::Null, Resp::Bulk));
    };
    if count >= set.len() {
        // Everything goes, and an empty set must not stay behind.
        let all = std::mem::take(set);
        shard.remove(key, now);
        return Ok(Resp::Set(all.into_iter().map(Resp::Bulk).collect()));
    }
    // Drawing without replacement, one uniform pick at a time, gives every
    // subset of `count` members the same chance, in O(count).
    let popped: Vec<Bytes> = (0..count)
        .map(|_| set.swap_remove(rng.random_range(0..set.len())))
        .collect();
    let refile = set.tracks_expiry();
    if !popped.is_empty() {
        log_popped(key, &popped);
        shard.mark_changed();
        if refile {
            shard.refile_fields(key);
        }
    }
    Ok(Resp::Set(popped.into_iter().map(Resp::Bulk).collect()))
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
    let mut rng = rand::rng();
    let set = set.filter(|set| !set.is_empty());
    // One uniformly chosen member; the set is not empty.
    let pick = |set: &Set, rng: &mut rand::rngs::ThreadRng| {
        Resp::Bulk(set.get(rng.random_range(0..set.len())).unwrap_or_default())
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
            return Ok(Resp::bulk_array(set.iter().map(|member| member.to_bytes())));
        }
        // Distinct positions, uniformly: O(wanted) expected, unless `wanted`
        // is a large fraction of the set.
        let chosen = rand::seq::index::sample(&mut rng, set.len(), wanted);
        return Ok(Resp::bulk_array(
            chosen.into_iter().filter_map(|position| set.get(position)),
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

/// The members of the combination of the sets under `keys`, which `locked`
/// must already hold. A missing key counts as an empty set.
///
/// Every key is type-checked before anything is computed, so a wrong-type key
/// is an error even when the result is already known to be empty.
fn combine_members(
    locked: &mut Locked<'_>,
    how: Combine,
    keys: &[Bytes],
    now: u64,
) -> Result<HashSet<Bytes>, Resp> {
    for key in keys {
        read_set(locked.shard(key), key, now)?;
    }
    let mut keys = keys.iter();
    let mut result: HashSet<Bytes> = match keys.next() {
        Some(first) => read_set(locked.shard(first), first, now)?
            .map(|set| set.iter().map(|member| member.to_bytes()).collect())
            .unwrap_or_default(),
        None => HashSet::new(),
    };
    for key in keys {
        let other = read_set(locked.shard(key), key, now)?;
        match (&how, other) {
            (Combine::Union, Some(other)) => {
                result.extend(other.iter().map(|member| member.to_bytes()));
            }
            (Combine::Inter, Some(other)) => result.retain(|member| other.contains(member)),
            (Combine::Inter, None) => result.clear(),
            (Combine::Diff, Some(other)) => result.retain(|member| !other.contains(member)),
            (Combine::Union | Combine::Diff, None) => {}
        }
    }
    Ok(result)
}

/// SUNION, SINTER and SDIFF: combine the sets under `keys`.
fn combine(store: &Store, name: &str, how: Combine, keys: &[Bytes], now: u64) -> Reply {
    if keys.is_empty() {
        return Err(wrong_arity(name));
    }
    let mut locked = store.lock_many(keys);
    let result = combine_members(&mut locked, how, keys, now)?;
    Ok(Resp::Set(result.into_iter().map(Resp::Bulk).collect()))
}

/// SUNIONSTORE, SINTERSTORE and SDIFFSTORE: `dst key [key ...]` replaces
/// `dst` with the combination and replies with the number of members it now
/// has.
fn store_combine(store: &Store, name: &str, how: Combine, args: &[Bytes], now: u64) -> Reply {
    let [dst, keys @ ..] = args else {
        return Err(wrong_arity(name));
    };
    if keys.is_empty() {
        return Err(wrong_arity(name));
    }
    let mut locked = store.lock_many(args);
    // Which of the sets count for the expiry of a member of the result.
    let timed = match how {
        Combine::Diff => &keys[..1],
        Combine::Union | Combine::Inter => keys,
    };
    let latest = matches!(how, Combine::Union);
    let result = combine_members(&mut locked, how, keys, now)?;
    let len = result.len();
    // The expiries the members of the result bring with them (see the
    // module documentation).
    let mut expiries: HashMap<Bytes, u64> = HashMap::new();
    if len > 0 {
        for key in timed {
            let Some(set) = read_set(locked.shard(key), key, now)? else {
                continue;
            };
            for (member, at) in set.expiries().filter(|(member, _)| result.contains(*member)) {
                expiries
                    .entry(member.clone())
                    .and_modify(|kept| *kept = if latest { at.max(*kept) } else { at.min(*kept) })
                    .or_insert(at);
            }
        }
    }
    let shard = locked.shard(dst);
    if len == 0 {
        // An empty result leaves no key behind, whatever `dst` held before:
        // its type is not checked, since it is about to be replaced.
        shard.remove(dst, now);
    } else {
        // The destination is replaced outright, so the old value's expiry goes
        // with the old value.
        let mut set: Set = result.into_iter().collect();
        for (member, at) in expiries {
            set.set_expiry(&member, at);
        }
        shard.settle_expired(dst, now);
        shard.set(dst, Value::Set(set), None);
    }
    Ok(Resp::Integer(len as i64))
}

// ---------------------------------------------------------------------------
// Member expiry
// ---------------------------------------------------------------------------

/// `SEXPIRE key seconds [NX|XX|GT|LT] MEMBERS nummembers member [member
/// ...]`, and `SPEXPIRE` (milliseconds), `SEXPIREAT` and `SPEXPIREAT` (a
/// Unix time): give each named member an expiry. The reply has one integer
/// for each: -2 if there is no such member (or no such key), 0 if the
/// condition kept its expiry as it was, 1 if it was set, and 2 if the time
/// had already been reached, in which case the member was removed instead.
///
/// The key's type is looked at first, then the time, then the rest of the
/// arguments, and only then whether the key exists.
fn sexpire(store: &Store, name: &'static str, unit: Unit, base: Base, args: &[Bytes], now: u64) -> Reply {
    let [key, amount, options @ ..] = args else {
        return Err(wrong_arity(name));
    };
    if options.len() < 3 {
        return Err(wrong_arity(name));
    }
    let mut shard = store.lock(key);
    read_set(&mut shard, key, now)?;
    let at = field_deadline(name, amount, unit, base, now)?;
    let (condition, members) = conditioned(&MEMBERS, options)?;
    let Some(set) = write_set(&mut shard, key, now)? else {
        return Ok(Resp::Array(members.iter().map(|_| Resp::Integer(-2)).collect()));
    };
    let mut codes = Vec::with_capacity(members.len());
    let mut set_to = Vec::new();
    let mut deleted = Vec::new();
    // In order, so a member named twice meets what its first naming did.
    for member in members {
        let code = if !set.contains(member) {
            -2
        } else if !condition.is_none_or(|condition| condition.allows(set.expiry_of(member), at)) {
            0
        } else if at <= now {
            set.remove(member);
            deleted.push(member.clone());
            2
        } else {
            // Counts as a change even when the time is the one it had.
            set.set_expiry(member, at);
            set_to.push(member.clone());
            1
        };
        codes.push(Resp::Integer(code));
    }
    if !set_to.is_empty() || !deleted.is_empty() {
        shard.mark_changed();
        if journal::recording() {
            // What was done, whatever the clock and the set say on replay:
            // no condition, an absolute time, and the members it changed.
            let mut records = Vec::new();
            if !set_to.is_empty() {
                let mut record = vec![
                    Bytes::from_static(b"SPEXPIREAT"),
                    key.clone(),
                    Bytes::from(at.to_string()),
                    Bytes::from_static(b"MEMBERS"),
                    Bytes::from(set_to.len().to_string()),
                ];
                record.extend(set_to);
                records.push(record);
            }
            if !deleted.is_empty() {
                let mut record = vec![Bytes::from_static(b"SREM"), key.clone()];
                record.extend(deleted);
                records.push(record);
            }
            journal::set_effect(records);
        }
        if !shard.remove_if_empty(key) {
            shard.refile_fields(key);
        }
    }
    Ok(Resp::Array(codes))
}

/// `STTL key MEMBERS nummembers member [member ...]` and `SPTTL`,
/// `SEXPIRETIME`, `SPEXPIRETIME`: for each named member -2 if there is no
/// such member (or no such key), -1 if it has no expiry, and otherwise
/// `show` of its expiry and the time now, both in milliseconds. Seconds are
/// rounded up, in the time left and in the Unix time alike.
fn member_times(store: &Store, name: &'static str, args: &[Bytes], now: u64, show: fn(i64, i64) -> i64) -> Reply {
    let [key, keyword, count, members @ ..] = args else {
        return Err(wrong_arity(name));
    };
    if members.is_empty() {
        return Err(wrong_arity(name));
    }
    let mut shard = store.lock(key);
    let set = read_set(&mut shard, key, now)?;
    counted(&MEMBERS, keyword, count, members)?;
    let times = members.iter().map(|member| {
        let time = match set {
            Some(set) if set.contains(member) => match set.expiry_of(member) {
                Some(at) => show(at as i64, now as i64),
                None => -1,
            },
            _ => -2,
        };
        Resp::Integer(time)
    });
    Ok(Resp::Array(times.collect()))
}

/// `SPERSIST key MEMBERS nummembers member [member ...]`: take the expiry
/// away from each named member. For each: -2 if there is no such member (or
/// no such key), -1 if it had no expiry, 1 if it had one.
fn spersist(store: &Store, args: &[Bytes], now: u64) -> Reply {
    let [key, keyword, count, members @ ..] = args else {
        return Err(wrong_arity("spersist"));
    };
    if members.is_empty() {
        return Err(wrong_arity("spersist"));
    }
    let mut shard = store.lock(key);
    read_set(&mut shard, key, now)?;
    counted(&MEMBERS, keyword, count, members)?;
    let mut codes = Vec::with_capacity(members.len());
    let mut persisted = false;
    match write_set(&mut shard, key, now)? {
        Some(set) => {
            for member in members {
                let code = if !set.contains(member) {
                    -2
                } else if set.persist(member) {
                    persisted = true;
                    1
                } else {
                    -1
                };
                codes.push(Resp::Integer(code));
            }
        }
        None => codes.extend(members.iter().map(|_| Resp::Integer(-2))),
    }
    if persisted {
        shard.mark_changed();
        shard.refile_fields(key);
    }
    Ok(Resp::Array(codes))
}

/// What `SADDEX` does to the expiry of its members.
#[derive(Clone, Copy)]
enum MemberExpire {
    /// `EX`, `PX`, `EXAT` or `PXAT`: expire at this time (absolute
    /// milliseconds), which may have passed already.
    At(u64),
    /// `KEEPTTL`: the one the member has.
    Keep,
    /// No option: none.
    Never,
}

/// `SADDEX key [MNX|MXX] [EX seconds|PX milliseconds|EXAT unix-seconds|PXAT
/// unix-milliseconds|KEEPTTL] MEMBERS nummembers member [member ...]`: add
/// the members and set their expiry together. `MNX` does nothing if one of
/// them is a member already and `MXX` if one of them is not, both asked of
/// the set as it is before the command.
///
/// The reply is 1 if the set is not what it was and 0 if it is: a member
/// that was added, one whose expiry is another than it was (also when it
/// had none and has one now, or the other way round), or one that was
/// removed. For a time already reached removes the members that are there
/// and adds none.
///
/// Unlike `SEXPIRE`, the arguments are read before the key's type is looked
/// at.
fn saddex(store: &Store, args: &[Bytes], now: u64) -> Reply {
    let [key, options @ ..] = args else {
        return Err(wrong_arity("saddex"));
    };
    if options.len() < 3 {
        return Err(wrong_arity("saddex"));
    }
    // `Some(true)` for `MXX`, `Some(false)` for `MNX`.
    let mut existence = None;
    let mut expire = None;
    let mut members = None;
    let mut rest = options;
    while let [option, tail @ ..] = rest {
        let word = c_str(option).to_ascii_uppercase();
        rest = tail;
        match word.as_slice() {
            b"MEMBERS" => {
                if members.is_some() {
                    return Err(Resp::error(MEMBERS.twice));
                }
                let [count, named @ ..] = tail else {
                    return Err(wrong_arity("saddex"));
                };
                let count = field_count(count).ok_or_else(|| Resp::error(INVALID_MEMBER_COUNT))?;
                if count > named.len() {
                    return Err(Resp::error(UNCOUNTED_ARGUMENTS));
                }
                members = Some(&named[..count]);
                rest = &named[count..];
            }
            b"EX" | b"PX" | b"EXAT" | b"PXAT" => {
                if expire.is_some() {
                    return Err(Resp::error(ONE_EXPIRY));
                }
                let [amount, tail @ ..] = tail else {
                    return Err(Resp::error(MISSING_EXPIRE));
                };
                let unit = if word.starts_with(b"E") { Unit::Seconds } else { Unit::Millis };
                let base = if word.ends_with(b"AT") { Base::Epoch } else { Base::Now };
                expire = Some(MemberExpire::At(field_deadline("saddex", amount, unit, base, now)?));
                rest = tail;
            }
            b"KEEPTTL" => {
                if expire.is_some() {
                    return Err(Resp::error(ONE_EXPIRY));
                }
                expire = Some(MemberExpire::Keep);
            }
            b"MNX" | b"MXX" => {
                if existence.is_some() {
                    return Err(Resp::error(ONE_EXISTENCE));
                }
                existence = Some(word.as_slice() == b"MXX");
            }
            _ => return Err(unknown_argument(option)),
        }
    }
    let members = members.ok_or_else(|| Resp::error(MEMBERS.absent))?;
    let expire = expire.unwrap_or(MemberExpire::Never);

    let mut shard = store.lock(key);
    let existing = read_set(&mut shard, key, now)?;
    let has = |member: &Bytes| existing.is_some_and(|set| set.contains(member));
    let refused = match existence {
        None => false,
        Some(false) => members.iter().any(has),
        Some(true) => !members.iter().all(has),
    };
    let past = matches!(expire, MemberExpire::At(at) if at <= now);
    // Nothing to remove from a set that is not there.
    if refused || (past && existing.is_none()) {
        return Ok(Resp::Integer(0));
    }
    let Value::Set(set) = shard.get_or_insert_with(key, now, || Value::Set(Set::new())) else {
        return Err(Resp::error(WRONG_TYPE));
    };
    let mut changed = false;
    let mut removed = Vec::new();
    for member in members {
        if past {
            if set.remove(member) {
                removed.push(member.clone());
            }
            continue;
        }
        if !set.contains(member) {
            changed |= set.insert_slice(member);
        }
        match expire {
            MemberExpire::At(at) if set.expiry_of(member) != Some(at) => changed |= set.set_expiry(member, at),
            MemberExpire::At(_) | MemberExpire::Keep => {}
            MemberExpire::Never => changed |= set.persist(member),
        }
    }
    if changed || !removed.is_empty() {
        shard.mark_changed();
        if journal::recording() {
            // What was done, whatever the clock and the set say on replay:
            // no condition, and an absolute time or the removal it came to.
            let mut record = Vec::with_capacity(members.len() + 6);
            if past {
                record.extend([Bytes::from_static(b"SREM"), key.clone()]);
                record.append(&mut removed);
            } else {
                record.extend([Bytes::from_static(b"SADDEX"), key.clone()]);
                match expire {
                    MemberExpire::At(at) => {
                        record.extend([Bytes::from_static(b"PXAT"), Bytes::from(at.to_string())]);
                    }
                    MemberExpire::Keep => record.push(Bytes::from_static(b"KEEPTTL")),
                    MemberExpire::Never => {}
                }
                record.extend([Bytes::from_static(b"MEMBERS"), Bytes::from(members.len().to_string())]);
                record.extend_from_slice(members);
            }
            journal::set_effect(vec![record]);
        }
        if !shard.remove_if_empty(key) {
            shard.refile_fields(key);
        }
        return Ok(Resp::Integer(1));
    }
    Ok(Resp::Integer(0))
}

/// `SINTERCARD numkeys key [key ...] [LIMIT limit]`, and `SDIFFCARD` and
/// `SUNIONCARD` (Redis 8.10) with the same arguments: the cardinality of the
/// combination, counted no further than `limit` (0 counts it all).
/// `SUNIONCARD` also takes `APPROX`, which estimates the cardinality instead
/// of counting it (see [`approximate_union`]).
///
/// The options are read in order and may be repeated, the last `LIMIT`
/// winning; a bad one is reported before the keys are looked at.
fn card(store: &Store, name: &str, how: Combine, args: &[Bytes], now: u64) -> Reply {
    let [numkeys, rest @ ..] = args else {
        return Err(wrong_arity(name));
    };
    if rest.is_empty() {
        return Err(wrong_arity(name));
    }
    let numkeys = parse_i64(numkeys)
        .filter(|numkeys| *numkeys >= 1)
        .and_then(|numkeys| usize::try_from(numkeys).ok())
        .ok_or_else(|| Resp::error(SINTERCARD_NUMKEYS))?;
    if numkeys > rest.len() {
        return Err(Resp::error(SINTERCARD_TOO_MANY_KEYS));
    }
    let (keys, options) = rest.split_at(numkeys);
    let (mut limit, mut approximate) = (0, false);
    let mut options = options.iter();
    while let Some(option) = options.next() {
        let option = c_str(option);
        if option.eq_ignore_ascii_case(b"LIMIT") {
            let value = options.next().ok_or_else(|| Resp::error(SYNTAX))?;
            limit = parse_i64(value)
                .filter(|limit| *limit >= 0)
                .and_then(|limit| usize::try_from(limit).ok())
                .ok_or_else(|| Resp::error(SINTERCARD_LIMIT))?;
        } else if matches!(how, Combine::Union) && option.eq_ignore_ascii_case(b"APPROX") {
            approximate = true;
        } else {
            return Err(Resp::error(SYNTAX));
        }
    }
    let mut locked = store.lock_many(keys);
    let len = match keys {
        // Whatever the combination, one set combines to itself.
        [key] if !approximate => read_set(locked.shard(key), key, now)?.map_or(0, Set::len),
        _ if approximate => approximate_union(&mut locked, keys, now)?,
        // The whole combination is built and then capped at `limit`, rather
        // than stopping at it: the reply is the same, and the set algebra
        // stays in one place.
        _ => combine_members(&mut locked, how, keys, now)?.len(),
    };
    let capped = if limit > 0 { len.min(limit) } else { len };
    Ok(Resp::Integer(capped as i64))
}

/// `SUNIONCARD ... APPROX`: Redis's estimate of how many distinct members the
/// sets under `keys` hold between them, which `locked` must already hold.
///
/// Redis answers this with the HyperLogLog behind `PFCOUNT`, fed every member
/// of every set, and the reply is the estimate itself (it can be over or
/// under the true count, already at a hundred or so members). Clients see
/// that number, so this is the same sketch computed the same way, bit for
/// bit: 2^14 registers, each member hashed with MurmurHash64A under Redis's
/// seed, and the estimator of Ertl's "New cardinality estimation algorithms
/// for HyperLogLog sketches" as Redis's `hllCount` evaluates it. It costs one
/// hash per member and no allocation, however large the union.
fn approximate_union(locked: &mut Locked<'_>, keys: &[Bytes], now: u64) -> Result<usize, Resp> {
    // As in `combine_members`: a key of another type is an error whatever
    // the other keys hold.
    for key in keys {
        read_set(locked.shard(key), key, now)?;
    }
    let mut registers = [0u8; hll::REGISTERS];
    for key in keys {
        if let Some(set) = read_set(locked.shard(key), key, now)? {
            for member in set {
                hll::add(&mut registers, &member);
            }
        }
    }
    Ok(hll::count(&registers))
}

/// Redis's HyperLogLog (`hyperloglog.c`), as far as counting goes: the
/// registers of the dense representation, one byte each here, and the
/// estimate Redis computes from them. Every constant and every floating-point
/// step follows Redis, because the estimate is what a client is told.
mod hll {
    /// Bits of the hash that pick a register (`HLL_P`).
    const INDEX_BITS: u32 = 14;
    /// The remaining bits, in which the run of zeros is counted (`HLL_Q`).
    const COUNT_BITS: u32 = u64::BITS - INDEX_BITS;
    pub(super) const REGISTERS: usize = 1 << INDEX_BITS;
    /// `HLL_ALPHA_INF`, 0.5 / ln 2: Redis's `0.721347520444481703680`, to the
    /// digits a double holds.
    const ALPHA_INF: f64 = 0.721_347_520_444_481_7;
    /// The seed Redis hashes HyperLogLog elements with.
    const SEED: u64 = 0xadc8_3b19;

    /// Note `element` in `registers` (`hllPatLen` and `hllDenseSet`).
    pub(super) fn add(registers: &mut [u8; REGISTERS], element: &[u8]) {
        let hash = murmur64a(element, SEED);
        let index = (hash & (REGISTERS as u64 - 1)) as usize;
        // The length of the run of zeros, from the lowest bit up, in the
        // bits that did not pick the register, plus one; the bit set above
        // them bounds it at `COUNT_BITS + 1`.
        let rest = (hash >> INDEX_BITS) | (1 << COUNT_BITS);
        let run = rest.trailing_zeros() as u8 + 1;
        if run > registers[index] {
            registers[index] = run;
        }
    }

    /// The estimated number of distinct elements noted (`hllCount`).
    pub(super) fn count(registers: &[u8; REGISTERS]) -> usize {
        let mut histogram = [0u32; COUNT_BITS as usize + 2];
        for &register in registers {
            histogram[usize::from(register)] += 1;
        }
        let m = REGISTERS as f64;
        let top = COUNT_BITS as usize + 1;
        let mut z = m * tau((m - f64::from(histogram[top])) / m);
        for &registers_at in histogram[1..top].iter().rev() {
            z += f64::from(registers_at);
            z *= 0.5;
        }
        z += m * sigma(f64::from(histogram[0]) / m);
        // With every register empty `z` is infinite and the estimate 0.
        (ALPHA_INF * m * m / z).round() as usize
    }

    /// `hllSigma`.
    fn sigma(mut x: f64) -> f64 {
        if x == 1.0 {
            return f64::INFINITY;
        }
        let mut y = 1.0;
        let mut z = x;
        loop {
            x *= x;
            let before = z;
            z += x * y;
            y += y;
            if before == z {
                return z;
            }
        }
    }

    /// `hllTau`.
    fn tau(mut x: f64) -> f64 {
        if x == 0.0 || x == 1.0 {
            return 0.0;
        }
        let mut y = 1.0;
        let mut z = 1.0 - x;
        loop {
            x = x.sqrt();
            let before = z;
            y *= 0.5;
            z -= (1.0 - x) * (1.0 - x) * y;
            if before == z {
                return z / 3.0;
            }
        }
    }

    /// MurmurHash64A (Austin Appleby's MurmurHash2 for 64-bit platforms), as
    /// Redis has it, reading the input in little-endian words.
    fn murmur64a(data: &[u8], seed: u64) -> u64 {
        const M: u64 = 0xc6a4_a793_5bd1_e995;
        const R: u32 = 47;
        let mut h = seed ^ (data.len() as u64).wrapping_mul(M);
        let mut words = data.chunks_exact(8);
        for word in &mut words {
            let mut k = u64::from_le_bytes(word.try_into().expect("a chunk of eight bytes"));
            k = k.wrapping_mul(M);
            k ^= k >> R;
            k = k.wrapping_mul(M);
            h ^= k;
            h = h.wrapping_mul(M);
        }
        let tail = words.remainder();
        if !tail.is_empty() {
            for (at, &byte) in tail.iter().enumerate() {
                h ^= u64::from(byte) << (8 * at);
            }
            h = h.wrapping_mul(M);
        }
        h ^= h >> R;
        h = h.wrapping_mul(M);
        h ^= h >> R;
        h
    }
}

/// A member's fixed place in the `SSCAN` order: a hash of its own bytes, so it
/// does not move when other members come and go.
fn member_position(member: &[u8]) -> u64 {
    let mut hasher = std::collections::hash_map::DefaultHasher::new();
    hasher.write(member);
    hasher.finish()
}

/// `SSCAN key cursor [MATCH pattern] [COUNT count]`
///
/// The same walk as `SCAN`, over one set's members: a member's place in the
/// order is [`member_position`], the cursor is the first place not yet
/// visited, and a call returns the next members from there. A member present
/// for the whole walk is therefore returned exactly once, and the walk ends
/// with cursor `0`. `COUNT` (default 10) is how many members one call
/// examines, so `MATCH` can leave a call with fewer members, or none. The
/// cursor values differ from Redis's, which promises nothing about them, and
/// like SCAN's they do not survive a restart.
fn sscan(store: &Store, args: &[Bytes], now: u64) -> Reply {
    let [key, cursor, options @ ..] = args else {
        return Err(wrong_arity("sscan"));
    };
    let cursor = parse_cursor(cursor).ok_or_else(|| Resp::error("ERR invalid cursor"))?;
    let mut shard = store.lock(key);
    // Redis answers a missing key before it reads the options, so no option is
    // reported as wrong for one.
    let Some(set) = read_set(&mut shard, key, now)? else {
        return Ok(scan_reply(0, Vec::new()));
    };
    let (pattern, budget) = scan_options(options)?;
    // A member's position is taken before the pattern is applied, so `budget`
    // counts members examined, as in SCAN.
    let mut candidates: Vec<(u64, SetMember<'_>)> = set
        .iter()
        .map(|member| (member_position(&member), member))
        .filter(|(position, _)| *position >= cursor)
        .collect();
    let mut next = 0;
    if candidates.len() > budget {
        candidates.sort_unstable_by_key(|(position, _)| *position);
        let last = candidates[budget - 1].0;
        // Members that share the last position are returned together, so a
        // cursor never points into the middle of such a group.
        let group = candidates
            .iter()
            .take_while(|(position, _)| *position <= last)
            .count();
        candidates.truncate(group);
        next = last.checked_add(1).unwrap_or(0);
    }
    let members = candidates
        .into_iter()
        .filter(|(_, member)| pattern.is_none_or(|pattern| glob_match(pattern, member)))
        .map(|(_, member)| member.to_bytes())
        .collect();
    Ok(scan_reply(next, members))
}

/// `SSCAN`'s `[MATCH pattern] [COUNT count]` options, as the pattern and how
/// many members one call examines.
fn scan_options(options: &[Bytes]) -> Result<(Option<&Bytes>, usize), Resp> {
    let (mut pattern, mut count) = (None, SSCAN_COUNT);
    let mut index = 0;
    while index < options.len() {
        let option = &options[index];
        match c_str(option).to_ascii_uppercase().as_slice() {
            b"MATCH" | b"COUNT" => {
                let Some(value) = options.get(index + 1) else {
                    return Err(Resp::error(SYNTAX));
                };
                if c_str(option).eq_ignore_ascii_case(b"MATCH") {
                    pattern = Some(value);
                } else {
                    let value = parse_i64(value).ok_or_else(|| Resp::error(NOT_INTEGER))?;
                    if value < 1 {
                        return Err(Resp::error(SYNTAX));
                    }
                    count = usize::try_from(value).unwrap_or(usize::MAX);
                }
                index += 2;
            }
            b"NOVALUES" => return Err(Resp::error(NOVALUES_ONLY_HSCAN)),
            _ => return Err(Resp::error(SYNTAX)),
        }
    }
    Ok((pattern, count))
}

/// `SSCAN`'s reply: the next cursor and the members found.
fn scan_reply(next: u64, members: Vec<Bytes>) -> Resp {
    Resp::Array(vec![Resp::bulk(next.to_string()), Resp::bulk_array(members)])
}

/// A scan cursor, read as Redis's `string2ull` reads it: the text is a C
/// string, a canonical integer must not be negative, and anything else goes
/// to `strtoull` (leading white space and an optional sign, then decimal
/// digits, with a negative value wrapped modulo 2^64). SCAN's cursor parser
/// is private to [`crate::commands::keyspace`], so this is its twin; the two
/// must agree, since a client passes SSCAN cursors back as they were given.
fn parse_cursor(text: &[u8]) -> Option<u64> {
    let text = c_str(text);
    if let Some(value) = parse_i64(text) {
        return u64::try_from(value).ok();
    }
    let start = text
        .iter()
        .position(|&byte| !matches!(byte, b' ' | b'\t' | b'\n' | 0x0b | 0x0c | b'\r'))?;
    let text = &text[start..];
    let (negative, digits) = match text {
        [b'-', rest @ ..] => (true, rest),
        [b'+', rest @ ..] => (false, rest),
        _ => (false, text),
    };
    if digits.is_empty() || !digits.iter().all(u8::is_ascii_digit) {
        return None;
    }
    let magnitude = digits.iter().try_fold(0u64, |value, &digit| {
        value.checked_mul(10)?.checked_add(u64::from(digit - b'0'))
    })?;
    Some(if negative { magnitude.wrapping_neg() } else { magnitude })
}

#[cfg(test)]
mod tests {
    use super::{
        NOVALUES_ONLY_HSCAN, SINTERCARD_LIMIT, SINTERCARD_NUMKEYS, SINTERCARD_TOO_MANY_KEYS,
        SPOP_COUNT, SRANDMEMBER_COUNT,
    };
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

    /// The cursor and the members of an SSCAN reply, the members sorted.
    fn scanned(reply: Resp) -> (String, Vec<String>) {
        let Resp::Array(mut parts) = reply else {
            panic!("expected an array, got {reply:?}");
        };
        assert_eq!(parts.len(), 2);
        let found = sorted(parts.pop().unwrap());
        let Some(Resp::Bulk(cursor)) = parts.pop() else {
            panic!("the cursor is not a bulk string");
        };
        (String::from_utf8(cursor.to_vec()).unwrap(), found)
    }

    /// Every member `SSCAN key` hands out before the cursor returns to 0,
    /// sorted.
    fn scan_all(e: &Engine, key: &str, options: &str) -> Vec<String> {
        let mut seen = Vec::new();
        let mut cursor = "0".to_string();
        for _ in 0..100_000 {
            let (next, found) = scanned(run(e, &format!("SSCAN {key} {cursor} {options}")));
            seen.extend(found);
            if next == "0" {
                seen.sort();
                return seen;
            }
            cursor = next;
        }
        panic!("SSCAN did not finish");
    }

    /// `count` keys that land on distinct shards, so a command over them
    /// really spans shards.
    fn spread(e: &Engine, count: usize) -> Vec<String> {
        let mut keys: Vec<String> = Vec::new();
        let mut candidate = 0;
        while keys.len() < count {
            let key = format!("spread{candidate}");
            candidate += 1;
            let shard = e.store().shard_index(key.as_bytes());
            if keys.iter().all(|taken| e.store().shard_index(taken.as_bytes()) != shard) {
                keys.push(key);
            }
        }
        keys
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
        assert_eq!(run(&e, "SMISMEMBER missing a b"), Resp::Array(vec![Resp::Integer(0), Resp::Integer(0)]));
        assert_eq!(run(&e, "SMOVE missing other a"), Resp::Integer(0));
        assert_eq!(run(&e, "SINTERCARD 1 missing"), Resp::Integer(0));
        assert_eq!(
            run(&e, "SSCAN missing 0"),
            Resp::Array(vec![Resp::bulk("0"), empty()])
        );
        assert_eq!(run(&e, "SUNIONSTORE newdst missing"), Resp::Integer(0));
        assert_eq!(run(&e, "EXISTS newdst"), Resp::Integer(0));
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
            ("SMISMEMBER", "smismember"),
            ("SMISMEMBER s", "smismember"),
            ("SMOVE", "smove"),
            ("SMOVE s", "smove"),
            ("SMOVE s t", "smove"),
            ("SMOVE s t m x", "smove"),
            ("SINTERCARD", "sintercard"),
            ("SINTERCARD 1", "sintercard"),
            ("SSCAN", "sscan"),
            ("SSCAN s", "sscan"),
            ("SUNIONSTORE", "sunionstore"),
            ("SUNIONSTORE dst", "sunionstore"),
            ("SINTERSTORE", "sinterstore"),
            ("SINTERSTORE dst", "sinterstore"),
            ("SDIFFSTORE", "sdiffstore"),
            ("SDIFFSTORE dst", "sdiffstore"),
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
            "SMISMEMBER str a",
            "SMOVE str other a",
            "SMOVE s str a",
            "SINTERCARD 1 str",
            "SSCAN str 0",
            "SUNIONSTORE dst s str",
            "SINTERSTORE dst s str",
            "SDIFFSTORE dst str s",
        ] {
            assert_eq!(run(&e, line), Resp::error(WRONG_TYPE), "{line}");
        }
        assert_eq!(run(&e, "GET str"), bulk("x"));
        assert_eq!(members(&e, "SMEMBERS s"), ["a"]);
        assert_eq!(run(&e, "EXISTS dst"), Resp::Integer(0));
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
    fn smismember_answers_one_per_member() {
        let e = engine();
        run(&e, "SADD s a b");
        assert_eq!(
            run(&e, "SMISMEMBER s a zz b a"),
            Resp::Array(vec![
                Resp::Integer(1),
                Resp::Integer(0),
                Resp::Integer(1),
                Resp::Integer(1),
            ])
        );
        assert_eq!(run(&e, "SCARD s"), Resp::Integer(2));
    }

    #[test]
    fn smove_moves_a_member_and_leaves_no_empty_set() {
        let e = engine();
        run(&e, "SADD src a b");
        run(&e, "SADD dst c");
        assert_eq!(run(&e, "SMOVE src dst a"), Resp::Integer(1));
        assert_eq!(members(&e, "SMEMBERS src"), ["b"]);
        assert_eq!(members(&e, "SMEMBERS dst"), ["a", "c"]);
        // A member that is not there, and a missing source, move nothing.
        assert_eq!(run(&e, "SMOVE src dst zz"), Resp::Integer(0));
        assert_eq!(run(&e, "SMOVE missing dst a"), Resp::Integer(0));
        // The destination is created when it does not exist, and the source
        // is deleted once its last member has gone.
        assert_eq!(run(&e, "SMOVE src dst b"), Resp::Integer(1));
        assert_eq!(run(&e, "EXISTS src"), Resp::Integer(0));
        assert_eq!(members(&e, "SMEMBERS dst"), ["a", "b", "c"]);
        // A member already in the destination still leaves the source.
        run(&e, "SADD src a");
        assert_eq!(run(&e, "SMOVE src dst a"), Resp::Integer(1));
        assert_eq!(run(&e, "EXISTS src"), Resp::Integer(0));
        assert_eq!(run(&e, "SCARD dst"), Resp::Integer(3));
        // Moving into the set the member is already in only reports it.
        assert_eq!(run(&e, "SMOVE dst dst a"), Resp::Integer(1));
        assert_eq!(run(&e, "SMOVE dst dst zz"), Resp::Integer(0));
        assert_eq!(run(&e, "SCARD dst"), Resp::Integer(3));
    }

    #[test]
    fn smove_checks_the_destination_type_once_the_source_exists() {
        let e = engine();
        run(&e, "SET str x");
        run(&e, "SADD src a");
        // The member is absent, but the destination is still a wrong type.
        assert_eq!(run(&e, "SMOVE src str zz"), Resp::error(WRONG_TYPE));
        // The source's type is the first error when both are wrong.
        assert_eq!(run(&e, "SMOVE str str a"), Resp::error(WRONG_TYPE));
        // A missing source is answered before the destination is looked at.
        assert_eq!(run(&e, "SMOVE missing str a"), Resp::Integer(0));
        // A type error moved nothing.
        assert_eq!(members(&e, "SMEMBERS src"), ["a"]);
        assert_eq!(run(&e, "GET str"), bulk("x"));
    }

    #[test]
    fn store_variants_replace_the_destination() {
        let e = engine();
        run(&e, "SADD s a b c");
        run(&e, "SADD t b c d");
        assert_eq!(run(&e, "SUNIONSTORE u s t"), Resp::Integer(4));
        assert_eq!(members(&e, "SMEMBERS u"), ["a", "b", "c", "d"]);
        assert_eq!(run(&e, "SINTERSTORE i s t"), Resp::Integer(2));
        assert_eq!(members(&e, "SMEMBERS i"), ["b", "c"]);
        assert_eq!(run(&e, "SDIFFSTORE d s t"), Resp::Integer(1));
        assert_eq!(members(&e, "SMEMBERS d"), ["a"]);
        // The destination may also be a source.
        assert_eq!(run(&e, "SUNIONSTORE s s t"), Resp::Integer(4));
        assert_eq!(members(&e, "SMEMBERS s"), ["a", "b", "c", "d"]);
        assert_eq!(run(&e, "SDIFFSTORE s s t"), Resp::Integer(1));
        assert_eq!(members(&e, "SMEMBERS s"), ["a"]);
        // A source is untouched by a store into another key.
        assert_eq!(members(&e, "SMEMBERS t"), ["b", "c", "d"]);
    }

    #[test]
    fn store_variants_replace_the_value_type_and_expiry() {
        let e = engine();
        run(&e, "SADD s a b");
        run(&e, "SET dst string");
        run(&e, "EXPIRE dst 100");
        assert_eq!(run(&e, "SUNIONSTORE dst s"), Resp::Integer(2));
        assert_eq!(run(&e, "TYPE dst"), Resp::simple("set"));
        assert_eq!(run(&e, "TTL dst"), Resp::Integer(-1));
        // The same when the destination is also the source.
        run(&e, "EXPIRE dst 100");
        assert_eq!(run(&e, "SUNIONSTORE dst dst"), Resp::Integer(2));
        assert_eq!(run(&e, "TTL dst"), Resp::Integer(-1));
    }

    #[test]
    fn store_variants_delete_an_empty_destination() {
        let e = engine();
        run(&e, "SADD dst a");
        assert_eq!(run(&e, "SINTERSTORE dst missing"), Resp::Integer(0));
        assert_eq!(run(&e, "EXISTS dst"), Resp::Integer(0));
        // The destination's own type does not stand in the way of that.
        run(&e, "SET dst string");
        assert_eq!(run(&e, "SINTERSTORE dst missing"), Resp::Integer(0));
        assert_eq!(run(&e, "EXISTS dst"), Resp::Integer(0));
        // Only the wrong type of a source is an error.
        run(&e, "SADD dst a");
        assert_eq!(run(&e, "SINTERSTORE dst dst missing"), Resp::Integer(0));
        assert_eq!(run(&e, "EXISTS dst"), Resp::Integer(0));
        assert_eq!(run(&e, "DBSIZE"), Resp::Integer(0));
    }

    #[test]
    fn sintercard_counts_the_intersection() {
        let e = engine();
        run(&e, "SADD s a b c");
        run(&e, "SADD t b c d");
        run(&e, "SADD u c e");
        assert_eq!(run(&e, "SINTERCARD 1 s"), Resp::Integer(3));
        assert_eq!(run(&e, "SINTERCARD 2 s t"), Resp::Integer(2));
        assert_eq!(run(&e, "SINTERCARD 3 s t u"), Resp::Integer(1));
        assert_eq!(run(&e, "SINTERCARD 2 s s"), Resp::Integer(3));
        assert_eq!(run(&e, "SINTERCARD 2 s missing"), Resp::Integer(0));
        // A LIMIT of 0 counts the whole intersection; a smaller one caps it.
        assert_eq!(run(&e, "SINTERCARD 2 s t LIMIT 0"), Resp::Integer(2));
        assert_eq!(run(&e, "SINTERCARD 2 s t LIMIT 1"), Resp::Integer(1));
        assert_eq!(run(&e, "SINTERCARD 2 s t limit 5"), Resp::Integer(2));
        assert_eq!(run(&e, "SINTERCARD 1 s LIMIT 9223372036854775807"), Resp::Integer(3));
        // Nothing was created or changed.
        assert_eq!(run(&e, "DBSIZE"), Resp::Integer(3));
    }

    #[test]
    fn sintercard_argument_errors() {
        let e = engine();
        run(&e, "SADD s a");
        run(&e, "SET str x");
        for numkeys in ["0", "-1", "abc", "+1", "01", "1.5", "9223372036854775808"] {
            assert_eq!(
                run(&e, &format!("SINTERCARD {numkeys} s")),
                Resp::error(SINTERCARD_NUMKEYS),
                "{numkeys}"
            );
        }
        assert_eq!(run(&e, "SINTERCARD 9 s"), Resp::error(SINTERCARD_TOO_MANY_KEYS));
        assert_eq!(
            run(&e, "SINTERCARD 2 s t BLAH 1"),
            Resp::error(SYNTAX)
        );
        assert_eq!(run(&e, "SINTERCARD 1 s t"), Resp::error(SYNTAX));
        assert_eq!(run(&e, "SINTERCARD 2 s t LIMIT"), Resp::error(SYNTAX));
        assert_eq!(run(&e, "SINTERCARD 2 s t LIMIT 1 extra"), Resp::error(SYNTAX));
        for limit in ["-1", "abc", "+1", "01", "9223372036854775808"] {
            assert_eq!(
                run(&e, &format!("SINTERCARD 2 s t LIMIT {limit}")),
                Resp::error(SINTERCARD_LIMIT),
                "{limit}"
            );
        }
        // The options are read before the keys are.
        assert_eq!(
            run(&e, "SINTERCARD 2 s str LIMIT -1"),
            Resp::error(SINTERCARD_LIMIT)
        );
        // Every key's type is read before a missing one ends the count.
        assert_eq!(run(&e, "SINTERCARD 2 missing str"), Resp::error(WRONG_TYPE));
        // LIMIT may be repeated: each is checked, and the last one counts.
        run(&e, "SADD s b c");
        assert_eq!(run(&e, "SINTERCARD 1 s LIMIT 1 LIMIT 2"), Resp::Integer(2));
        assert_eq!(run(&e, "SINTERCARD 1 s LIMIT 1 LIMIT"), Resp::error(SYNTAX));
        assert_eq!(
            run(&e, "SINTERCARD 1 s LIMIT -1 LIMIT 2"),
            Resp::error(SINTERCARD_LIMIT)
        );
        // APPROX is SUNIONCARD's alone.
        assert_eq!(run(&e, "SINTERCARD 1 s APPROX"), Resp::error(SYNTAX));
    }

    #[test]
    fn sdiffcard_counts_the_difference() {
        let e = engine();
        run(&e, "SADD s 1 2 3 4 5");
        run(&e, "SADD t 4 5 6");
        run(&e, "SADD u 1 9");
        assert_eq!(run(&e, "SDIFFCARD 1 s"), Resp::Integer(5));
        assert_eq!(run(&e, "SDIFFCARD 2 s t"), Resp::Integer(3));
        assert_eq!(run(&e, "sdiffcard 3 s t u"), Resp::Integer(2));
        assert_eq!(run(&e, "SDIFFCARD 2 t s"), Resp::Integer(1));
        assert_eq!(run(&e, "SDIFFCARD 2 s s"), Resp::Integer(0));
        assert_eq!(run(&e, "SDIFFCARD 2 s missing"), Resp::Integer(5));
        assert_eq!(run(&e, "SDIFFCARD 2 missing s"), Resp::Integer(0));
        assert_eq!(run(&e, "SDIFFCARD 1 missing"), Resp::Integer(0));
        // A LIMIT of 0 counts the whole difference; a smaller one caps it.
        assert_eq!(run(&e, "SDIFFCARD 2 s t LIMIT 0"), Resp::Integer(3));
        assert_eq!(run(&e, "SDIFFCARD 2 s t LIMIT 1"), Resp::Integer(1));
        assert_eq!(run(&e, "SDIFFCARD 2 s t limit 3"), Resp::Integer(3));
        assert_eq!(run(&e, "SDIFFCARD 2 s t LIMIT 9223372036854775807"), Resp::Integer(3));
        assert_eq!(run(&e, "SDIFFCARD 1 s LIMIT 1 LIMIT 2"), Resp::Integer(2));
        // A key named LIMIT is a key while numkeys says so.
        assert_eq!(run(&e, "SDIFFCARD 3 s LIMIT 1"), Resp::Integer(5));
        // Nothing was created or changed.
        assert_eq!(run(&e, "DBSIZE"), Resp::Integer(3));
    }

    #[test]
    fn sunioncard_counts_the_union() {
        let e = engine();
        run(&e, "SADD s 1 2 3 4 5");
        run(&e, "SADD t 4 5 6");
        run(&e, "SADD u 1 9");
        assert_eq!(run(&e, "SUNIONCARD 1 s"), Resp::Integer(5));
        assert_eq!(run(&e, "SUNIONCARD 2 s t"), Resp::Integer(6));
        assert_eq!(run(&e, "sunioncard 3 s t u"), Resp::Integer(7));
        assert_eq!(run(&e, "SUNIONCARD 2 s s"), Resp::Integer(5));
        assert_eq!(run(&e, "SUNIONCARD 2 s missing"), Resp::Integer(5));
        assert_eq!(run(&e, "SUNIONCARD 2 missing gone"), Resp::Integer(0));
        assert_eq!(run(&e, "SUNIONCARD 3 s t u LIMIT 0"), Resp::Integer(7));
        assert_eq!(run(&e, "SUNIONCARD 3 s t u LIMIT 2"), Resp::Integer(2));
        assert_eq!(run(&e, "SUNIONCARD 3 s t u limit 100"), Resp::Integer(7));
        assert_eq!(run(&e, "SUNIONCARD 1 s LIMIT 1 LIMIT 2"), Resp::Integer(2));
        // APPROX goes anywhere among the options, any number of times; these
        // sets are small enough for the estimate to be the count.
        assert_eq!(run(&e, "SUNIONCARD 3 s t u APPROX"), Resp::Integer(7));
        assert_eq!(run(&e, "SUNIONCARD 1 s approx"), Resp::Integer(5));
        assert_eq!(run(&e, "SUNIONCARD 3 s t u APPROX LIMIT 2"), Resp::Integer(2));
        assert_eq!(run(&e, "SUNIONCARD 3 s t u LIMIT 2 APPROX"), Resp::Integer(2));
        assert_eq!(run(&e, "SUNIONCARD 3 s t u APPROX LIMIT 3 APPROX"), Resp::Integer(3));
        assert_eq!(run(&e, "SUNIONCARD 1 missing APPROX"), Resp::Integer(0));
        // Keys named like the options are keys while numkeys says so.
        assert_eq!(run(&e, "SUNIONCARD 3 s APPROX LIMIT"), Resp::Integer(5));
        assert_eq!(run(&e, "DBSIZE"), Resp::Integer(3));
    }

    /// `SADD key` of `members`, a thousand at a time.
    fn add_all(e: &Engine, key: &str, members: impl Iterator<Item = String>) {
        let members: Vec<String> = members.collect();
        for chunk in members.chunks(1000) {
            run(e, &format!("SADD {key} {}", chunk.join(" ")));
        }
    }

    /// The numbers Redis 8.12.2 answers for the same sets: the estimate is
    /// its HyperLogLog's, over or under the true count, bit for bit.
    #[test]
    fn sunioncard_approx_is_the_estimate_redis_gives() {
        for (members, of_ints, of_strings) in [
            (100, 100, 100),
            (128, 129, 129),
            (150, 151, 151),
            (513, 516, 512),
            (1_000, 1_001, 1_002),
            (5_000, 4_985, 5_030),
            (20_000, 19_891, 20_160),
        ] {
            let e = engine();
            add_all(&e, "ints", (0..members).map(|i| i.to_string()));
            add_all(&e, "strings", (0..members).map(|i| format!("m{i}")));
            assert_eq!(
                run(&e, "SUNIONCARD 1 ints APPROX"),
                Resp::Integer(of_ints),
                "{members} integers"
            );
            assert_eq!(
                run(&e, "SUNIONCARD 1 strings APPROX"),
                Resp::Integer(of_strings),
                "{members} strings"
            );
            // Without APPROX the count is exact.
            assert_eq!(run(&e, "SUNIONCARD 2 ints strings"), Resp::Integer(2 * members));
        }
        // Several sets, overlapping, on different shards.
        let e = engine();
        add_all(&e, "low", (0..5_000).map(|i| i.to_string()));
        add_all(&e, "high", (2_500..7_500).map(|i| i.to_string()));
        add_all(&e, "strings", (0..5_000).map(|i| format!("m{i}")));
        assert_eq!(run(&e, "SUNIONCARD 2 low high"), Resp::Integer(7_500));
        assert_eq!(run(&e, "SUNIONCARD 2 low high APPROX"), Resp::Integer(7_462));
        assert_eq!(run(&e, "SUNIONCARD 3 low high strings APPROX"), Resp::Integer(12_407));
        // LIMIT caps the estimate, not the count: 4985 is the estimate for
        // `low`, which holds 5000.
        assert_eq!(run(&e, "SUNIONCARD 1 low APPROX LIMIT 4984"), Resp::Integer(4_984));
        assert_eq!(run(&e, "SUNIONCARD 1 low APPROX LIMIT 4990"), Resp::Integer(4_985));
        assert_eq!(run(&e, "SUNIONCARD 1 low LIMIT 4990"), Resp::Integer(4_990));
    }

    #[test]
    fn card_argument_errors() {
        let e = engine();
        run(&e, "SADD s a");
        run(&e, "SET str x");
        for (command, name) in [("SDIFFCARD", "sdiffcard"), ("SUNIONCARD", "sunioncard")] {
            let check = |rest: &str, expected: &str| {
                let line = format!("{command} {rest}");
                assert_eq!(run(&e, &line), Resp::error(expected), "{line}");
            };
            assert!(arity(&run(&e, command), name), "{command}");
            assert!(arity(&run(&e, &format!("{command} 1")), name), "{command} 1");
            for numkeys in ["0", "-1", "abc", "+1", "01", "9223372036854775808"] {
                check(&format!("{numkeys} s"), SINTERCARD_NUMKEYS);
            }
            check("0 s LIMIT -1", SINTERCARD_NUMKEYS);
            check("2 s", SINTERCARD_TOO_MANY_KEYS);
            check("9223372036854775807 s", SINTERCARD_TOO_MANY_KEYS);
            check("5 s LIMIT -1", SINTERCARD_TOO_MANY_KEYS);
            check("1 s t", SYNTAX);
            check("2 s LIMIT 1", SYNTAX);
            check("1 s LIMIT", SYNTAX);
            check("1 s LIMIT 1 extra", SYNTAX);
            check("1 s FOO LIMIT -2", SYNTAX);
            for limit in ["-1", "abc", "+1", "9223372036854775808"] {
                check(&format!("1 s LIMIT {limit}"), SINTERCARD_LIMIT);
            }
            check("1 s LIMIT -2 FOO", SINTERCARD_LIMIT);
            // The options are read before the keys are.
            check("2 s str LIMIT -1", SINTERCARD_LIMIT);
            check("2 s str FOO", SYNTAX);
            // Every key's type is read, wherever the key is.
            for keys in ["1 str", "2 s str", "2 str s", "2 missing str", "3 s s str LIMIT 1"] {
                check(keys, WRONG_TYPE);
            }
        }
        // APPROX is SUNIONCARD's alone, and changes none of the checks.
        assert_eq!(run(&e, "SDIFFCARD 1 s APPROX"), Resp::error(SYNTAX));
        assert_eq!(run(&e, "SDIFFCARD 1 s APPROX LIMIT 2"), Resp::error(SYNTAX));
        assert_eq!(run(&e, "SUNIONCARD 1 s APPROX LIMIT"), Resp::error(SYNTAX));
        assert_eq!(run(&e, "SUNIONCARD 1 s APPROX FOO"), Resp::error(SYNTAX));
        assert_eq!(run(&e, "SUNIONCARD 1 s APPROX LIMIT -1"), Resp::error(SINTERCARD_LIMIT));
        assert_eq!(run(&e, "SUNIONCARD 1 s LIMIT -1 APPROX"), Resp::error(SINTERCARD_LIMIT));
        assert_eq!(run(&e, "SUNIONCARD 2 s str APPROX"), Resp::error(WRONG_TYPE));
        assert_eq!(run(&e, "SUNIONCARD 2 missing str APPROX"), Resp::error(WRONG_TYPE));
    }

    #[test]
    fn sscan_walks_every_member_exactly_once() {
        let e = engine();
        let expected: Vec<String> = (0..40).map(|i| format!("m{i:02}")).collect();
        run(&e, &format!("SADD s {}", expected.join(" ")));
        // A COUNT short of the whole set hands back fewer members and a cursor
        // to carry on from.
        let (next, first) = scanned(run(&e, "SSCAN s 0 COUNT 4"));
        assert_ne!(next, "0");
        assert_eq!(first.len(), 4);
        // One member per call, and every call has to be followed to the end.
        assert_eq!(scan_all(&e, "s", "COUNT 1"), expected);
        assert_eq!(scan_all(&e, "s", "COUNT 7"), expected);
        assert_eq!(scan_all(&e, "s", ""), expected);
        assert_eq!(scan_all(&e, "s", "COUNT 1000"), expected);
        // Any cursor is accepted, including one past every member.
        let (next, _) = scanned(run(&e, "SSCAN s 18446744073709551615"));
        assert_eq!(next, "0");
        // A walk is a read: the set is untouched.
        assert_eq!(run(&e, "SCARD s"), Resp::Integer(40));
    }

    #[test]
    fn sscan_filters_with_match() {
        let e = engine();
        run(&e, "SADD s aa ab ba bb");
        assert_eq!(scan_all(&e, "s", "MATCH a* COUNT 1"), ["aa", "ab"]);
        assert_eq!(scan_all(&e, "s", "MATCH b? COUNT 1"), ["ba", "bb"]);
        assert_eq!(scan_all(&e, "s", "MATCH *"), ["aa", "ab", "ba", "bb"]);
        assert_eq!(scan_all(&e, "s", "MATCH none* COUNT 1"), Vec::<String>::new());
    }

    #[test]
    fn sscan_returns_a_member_that_stays_exactly_once() {
        let e = engine();
        let stable: Vec<String> = (0..20).map(|i| format!("stay{i:02}")).collect();
        run(&e, &format!("SADD s {}", stable.join(" ")));
        let mut seen = Vec::new();
        let mut cursor = "0".to_string();
        let mut changes = 0;
        let mut finished = false;
        for _ in 0..100_000 {
            let (next, found) = scanned(run(&e, &format!("SSCAN s {cursor} COUNT 2")));
            seen.extend(found);
            // Members coming and going mid-walk may be missed or repeated, but
            // must not disturb the ones that stay.
            if changes < 30 {
                run(&e, &format!("SADD s extra{changes}"));
                changes += 1;
            } else if changes < 60 {
                run(&e, &format!("SREM s extra{}", changes - 30));
                changes += 1;
            }
            if next == "0" {
                finished = true;
                break;
            }
            cursor = next;
        }
        assert!(finished, "the walk did not end");
        let mut stays: Vec<String> = seen
            .into_iter()
            .filter(|member| member.starts_with("stay"))
            .collect();
        stays.sort();
        assert_eq!(stays, stable);
    }

    #[test]
    fn sscan_answers_a_missing_key_before_reading_the_options() {
        let e = engine();
        let nothing = Resp::Array(vec![Resp::bulk("0"), empty()]);
        assert_eq!(run(&e, "SSCAN missing 0"), nothing);
        assert_eq!(run(&e, "SSCAN missing 0 BOGUS"), nothing);
        assert_eq!(run(&e, "SSCAN missing 0 COUNT 0"), nothing);
        // An expired key is a missing key.
        run(&e, "SADD s a");
        run(&e, "PEXPIRE s 100");
        assert_eq!(run_at(&e, NOW + 100, "SSCAN s 0"), nothing);
    }

    #[test]
    fn sscan_errors() {
        let e = engine();
        run(&e, "SADD s a");
        run(&e, "SET str x");
        // The cursor is read before the key is looked at ...
        for line in [
            "SSCAN s abc",
            "SSCAN missing abc",
            "SSCAN str abc",
            "SSCAN s -1",
            "SSCAN s 18446744073709551616",
        ] {
            assert_eq!(run(&e, line), Resp::error("ERR invalid cursor"), "{line}");
        }
        // ... the key before the options are ...
        assert_eq!(run(&e, "SSCAN str 0 BOGUS"), Resp::error(WRONG_TYPE));
        // ... and the options last.
        for line in [
            "SSCAN s 0 BOGUS",
            "SSCAN s 0 BOGUS x",
            "SSCAN s 0 MATCH",
            "SSCAN s 0 COUNT",
            "SSCAN s 0 COUNT 0",
            "SSCAN s 0 COUNT -1",
            "SSCAN s 0 COUNT 1 1",
            "SSCAN s 0 TYPE set",
        ] {
            assert_eq!(run(&e, line), Resp::error(SYNTAX), "{line}");
        }
        assert_eq!(run(&e, "SSCAN s 0 COUNT abc"), Resp::error(NOT_INTEGER));
        // NOVALUES belongs to HSCAN, and Redis says so for every *SCAN.
        assert_eq!(run(&e, "SSCAN s 0 NOVALUES"), Resp::error(NOVALUES_ONLY_HSCAN));
        assert_eq!(run(&e, "SSCAN s 0 novalues"), Resp::error(NOVALUES_ONLY_HSCAN));
    }

    #[test]
    fn multi_key_set_commands_span_shards() {
        let e = engine();
        let keys = spread(&e, 3);
        let (a, b, dst) = (&keys[0], &keys[1], &keys[2]);
        run(&e, &format!("SADD {a} x shared"));
        run(&e, &format!("SADD {b} y shared"));
        assert_eq!(run(&e, &format!("SINTERCARD 2 {a} {b}")), Resp::Integer(1));
        assert_eq!(run(&e, &format!("SINTERCARD 2 {a} {b} LIMIT 1")), Resp::Integer(1));
        assert_eq!(run(&e, &format!("SMOVE {a} {b} x")), Resp::Integer(1));
        assert_eq!(members(&e, &format!("SMEMBERS {b}")), ["shared", "x", "y"]);
        assert_eq!(run(&e, &format!("SUNIONSTORE {dst} {a} {b}")), Resp::Integer(3));
        assert_eq!(members(&e, &format!("SMEMBERS {dst}")), ["shared", "x", "y"]);
        // A destination on a third shard, holding the source's own members.
        assert_eq!(run(&e, &format!("SDIFFSTORE {a} {a} {b}")), Resp::Integer(0));
        assert_eq!(run(&e, &format!("EXISTS {a}")), Resp::Integer(0));
        assert_eq!(run(&e, &format!("SINTERSTORE {a} {b} {dst}")), Resp::Integer(3));
        assert_eq!(members(&e, &format!("SMEMBERS {a}")), ["shared", "x", "y"]);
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
    // ------------------------------------------------------ member expiry

    /// What a command says, as text, for tables of them.
    fn said(e: &Engine, now: u64, line: &str) -> String {
        match run_at(e, now, line) {
            Resp::Error(text) => String::from_utf8(text.to_vec()).unwrap(),
            Resp::Integer(n) => n.to_string(),
            Resp::Array(items) => {
                let items: Vec<String> = items
                    .iter()
                    .map(|item| match item {
                        Resp::Integer(n) => n.to_string(),
                        other => format!("{other:?}"),
                    })
                    .collect();
                format!("[{}]", items.join(" "))
            }
            other => format!("{other:?}"),
        }
    }

    #[test]
    fn a_set_without_member_expiry_keeps_nothing_for_it() {
        use crate::value::{Set, Value};
        use std::collections::HashMap;
        assert!(
            std::mem::size_of::<Set>() <= 32,
            "compact Set handle should be <= 32 bytes, got {}",
            std::mem::size_of::<Set>()
        );
        assert!(
            std::mem::size_of::<Set>()
                < std::mem::size_of::<Vec<bytes::Bytes>>()
                    + std::mem::size_of::<HashMap<bytes::Bytes, usize, crate::xxh3::RandomXxh3>>(),
            "compact Set should be smaller than an inline Vec + HashMap"
        );
        let e = engine();
        for line in [
            "SADD s a b c d",
            "SREM s b",
            "SPERSIST s MEMBERS 1 a",
            "STTL s MEMBERS 1 a",
            "SEXPIRE s 100 XX MEMBERS 1 a",
            "SEXPIRE s 100 GT MEMBERS 1 a",
            "SEXPIRE s 100 MEMBERS 1 nope",
            "SEXPIRE s 0 MEMBERS 1 c",
            "SEXPIRE s abc MEMBERS 1 a",
            "SADDEX s MEMBERS 2 a e",
            "SADDEX s KEEPTTL MEMBERS 2 a f",
            "SADDEX s PXAT 1 MEMBERS 2 f nope",
            "SADDEX s MNX EX 100 MEMBERS 2 a new",
            "SADDEX s MXX EX 100 MEMBERS 2 a new",
            "SADD other a x",
            "SMOVE other s x",
            "SUNIONSTORE s s other",
            "SINTERSTORE s s s",
            "SDIFFSTORE s s nope",
            "COPY s s2",
            "RENAME s2 s",
        ] {
            run(&e, line);
            let mut shard = e.store().lock(b"s");
            let Some(Value::Set(set)) = shard.get_mut(b"s", NOW) else { panic!("{line}") };
            assert!(!set.tracks_expiry(), "{line}");
        }
        assert_eq!(run(&e, "OBJECT ENCODING s"), bulk("listpack"));
        // One expiry, and it does; taking it away again changes nothing.
        run(&e, "SEXPIRE s 100 MEMBERS 1 a");
        assert_eq!(run(&e, "OBJECT ENCODING s"), bulk("listpackex"));
        run(&e, "SPERSIST s MEMBERS 1 a");
        run(&e, "SREM s a");
        assert_eq!(run(&e, "OBJECT ENCODING s"), bulk("listpackex"));
        // A set of numbers is no intset once it does, and a large one is a
        // table either way.
        run(&e, "SADD n 1 2 3");
        assert_eq!(run(&e, "OBJECT ENCODING n"), bulk("intset"));
        run(&e, "SEXPIRE n 100 MEMBERS 1 2");
        assert_eq!(run(&e, "OBJECT ENCODING n"), bulk("listpackex"));
        let many: Vec<String> = (0..129).map(|n| n.to_string()).collect();
        run(&e, &format!("SADD big {}", many.join(" ")));
        assert_eq!(run(&e, "OBJECT ENCODING big"), bulk("intset"));
        run(&e, "SEXPIRE big 100 MEMBERS 1 2");
        assert_eq!(run(&e, "OBJECT ENCODING big"), bulk("hashtable"));
        run(&e, &format!("SADD n {}", "x".repeat(65)));
        assert_eq!(run(&e, "OBJECT ENCODING n"), bulk("hashtable"));
    }

    #[test]
    fn member_expiry_arguments_are_refused_as_redis_refuses_them() {
        let e = engine();
        run(&e, "SADD s a b c");
        run(&e, "SET str v");
        let arity = |name: &str| format!("ERR wrong number of arguments for '{name}' command");
        let members = "ERR Mandatory argument MEMBERS is missing or not at the right position";
        let count = "ERR Number of members must be a positive integer";
        let mismatch = "ERR The `nummembers` parameter must match the number of arguments";
        let positive = "ERR Parameter `numMembers` should be greater than 0";
        let unfollowed = "ERR MEMBERS requires at least nummembers and one member argument";
        let one_expiry = "ERR Only one of EX, PX, EXAT, PXAT or KEEPTTL arguments can be specified";
        let cases: Vec<(&str, String)> = vec![
            // SEXPIRE and its kin: the type, the time, the rest, the key.
            ("SEXPIRE s 100 MEMBERS 1", arity("sexpire")),
            ("SPEXPIREAT s 100 MEMBERS 1", arity("spexpireat")),
            ("SEXPIRE str abc bad bad bad", WRONG_TYPE.into()),
            ("SEXPIRE s abc bad bad bad", NOT_INTEGER.into()),
            ("SEXPIRE none abc MEMBERS 1 a", NOT_INTEGER.into()),
            ("SEXPIRE s -1 MEMBERS 1 a", "ERR invalid expire time, must be >= 0".into()),
            ("SEXPIRE s 70368744177664 MEMBERS 1 a", "ERR invalid expire time in 'sexpire' command".into()),
            ("SPEXPIREAT s 70368744177664 MEMBERS 1 a", "ERR invalid expire time in 'spexpireat' command".into()),
            ("SEXPIRE s 100 MEMBERS 0 a", positive.into()),
            ("SEXPIRE s 100 MEMBERS abc a", positive.into()),
            ("SEXPIRE s 100 MEMBERS 2147483648 a", positive.into()),
            ("SEXPIRE s 100 MEMBERS 2 a", "ERR wrong number of arguments".into()),
            ("SEXPIRE s 100 NX XX MEMBERS", unfollowed.into()),
            ("SEXPIRE s 100 NX XX MEMBERS 0", unfollowed.into()),
            ("SEXPIRE s 100 MEMBERS 1 a MEMBERS 1 b", "ERR MEMBERS keyword specified multiple times".into()),
            ("SEXPIRE s 100 NX XX GT", "ERR missing MEMBERS argument".into()),
            ("SEXPIRE s 100 MEMBERS 1 a b", "ERR unknown argument: b".into()),
            ("SEXPIRE s 100 FIELDS 1 a", "ERR unknown argument: FIELDS".into()),
            ("SEXPIRE s 100 NX XX MEMBERS 1 a", "ERR Multiple condition flags specified".into()),
            ("SEXPIRE s 100 NX XX MEMBERS 1 a bad", "ERR unknown argument: bad".into()),
            ("SEXPIRE none 100 NX XX MEMBERS 1 a", "ERR Multiple condition flags specified".into()),
            ("SEXPIRE none 100 nx NX members 2 a b", "[-2 -2]".into()),
            // The five that only name members.
            ("STTL s MEMBERS 1", arity("sttl")),
            ("SPERSIST s MEMBERS 1", arity("spersist")),
            ("STTL str bad bad bad", WRONG_TYPE.into()),
            ("SPERSIST str bad bad bad", WRONG_TYPE.into()),
            ("STTL s FIELDS 1 a", members.into()),
            ("SPTTL none FIELDS 1 a", members.into()),
            ("SEXPIRETIME s MEMBERS 0 a", count.into()),
            ("SPEXPIRETIME s MEMBERS abc a", count.into()),
            ("SPERSIST s MEMBERS 2 a", mismatch.into()),
            ("SPERSIST s MEMBERS 1 a b", mismatch.into()),
            ("STTL none members 2 a b", "[-2 -2]".into()),
            // SADDEX: the arguments in the order they come, then the type.
            ("SADDEX s MEMBERS 1", arity("saddex")),
            ("SADDEX str EX abc MEMBERS 1 a", NOT_INTEGER.into()),
            ("SADDEX str MEMBERS 1 a", WRONG_TYPE.into()),
            ("SADDEX str MNX MEMBERS 1 a", WRONG_TYPE.into()),
            ("SADDEX s EX 100 a MEMBERS", "ERR unknown argument: a".into()),
            ("SADDEX s EX 100 MNX MEMBERS", arity("saddex")),
            ("SADDEX s MEMBERS 0 a b", "ERR invalid number of members".into()),
            ("SADDEX s MEMBERS abc a b", "ERR invalid number of members".into()),
            ("SADDEX s MEMBERS 3 a b", "ERR wrong number of arguments".into()),
            ("SADDEX s MEMBERS 1 a MEMBERS 1 b", "ERR MEMBERS keyword specified multiple times".into()),
            ("SADDEX s EX 1 PX 1 MEMBERS 1 a", one_expiry.into()),
            ("SADDEX s EX 1 EX 1 MEMBERS 1 a", one_expiry.into()),
            ("SADDEX s KEEPTTL KEEPTTL MEMBERS 1 a", one_expiry.into()),
            ("SADDEX s MEMBERS 1 a EX", "ERR missing expire time".into()),
            ("SADDEX s MEMBERS 1 a EX -1", "ERR invalid expire time, must be >= 0".into()),
            ("SADDEX s MEMBERS 1 a PXAT 70368744177664", "ERR invalid expire time in 'saddex' command".into()),
            ("SADDEX s MNX MXX MEMBERS 1 a", "ERR Only one of MXX or MNX arguments can be specified".into()),
            ("SADDEX s MNX MNX MEMBERS 1 a", "ERR Only one of MXX or MNX arguments can be specified".into()),
            ("SADDEX s NX MEMBERS 1 a", "ERR unknown argument: NX".into()),
            ("SADDEX s EX 100 MNX KEEPTTL", one_expiry.into()),
            ("SADDEX s EX 100 MNX mxx", "ERR Only one of MXX or MNX arguments can be specified".into()),
            ("SADDEX s EX 100 MNX x", "ERR unknown argument: x".into()),
            ("SADDEX s ex 100 mnx a", "ERR unknown argument: a".into()),
            ("SADDEX s PX 100 MNX", "ERR missing MEMBERS argument".into()),
        ];
        for (line, reply) in cases {
            assert_eq!(said(&e, NOW, line), reply, "{line}");
        }
        // None of that touched anything.
        assert_eq!(said(&e, NOW, "STTL s MEMBERS 3 a b c"), "[-1 -1 -1]");
        assert_eq!(run(&e, "OBJECT ENCODING s"), bulk("listpack"));
        assert_eq!(run(&e, "EXISTS none"), Resp::Integer(0));
    }

    #[test]
    fn member_expiry_commands_work_through_their_members_in_order() {
        let e = engine();
        run(&e, "SADD s a b c d");
        let at = NOW + 100_000;
        let cases: Vec<(&str, String)> = vec![
            ("SEXPIRE s 100 MEMBERS 3 a nope a", "[1 -2 1]".into()),
            ("SPEXPIRETIME s MEMBERS 3 a b nope", format!("[{at} -1 -2]")),
            ("SEXPIRETIME s MEMBERS 1 a", format!("[{}]", at.div_ceil(1000))),
            ("STTL s MEMBERS 2 a b", "[100 -1]".into()),
            ("SPTTL s MEMBERS 2 a b", "[100000 -1]".into()),
            // The conditions, on a member with an expiry and on one without.
            ("SEXPIRE s 200 NX MEMBERS 2 a b", "[0 1]".into()),
            ("SEXPIRE s 300 XX MEMBERS 2 a c", "[1 0]".into()),
            ("SEXPIRE s 300 GT MEMBERS 2 a c", "[0 0]".into()),
            ("SEXPIRE s 301 GT MEMBERS 1 a", "[1]".into()),
            ("SEXPIRE s 301 LT MEMBERS 2 a c", "[0 1]".into()),
            ("SEXPIRE s 50 LT MEMBERS 1 a", "[1]".into()),
            ("STTL s MEMBERS 4 a b c d", "[50 200 301 -1]".into()),
            // A time that has come removes the member, if the condition lets
            // it; named twice, it is gone the second time.
            ("SEXPIRE s 0 NX MEMBERS 1 a", "[0]".into()),
            ("SEXPIRE s 0 MEMBERS 2 a a", "[2 -2]".into()),
            ("SPEXPIREAT s 1 GT MEMBERS 1 b", "[0]".into()),
            ("SPEXPIREAT s 1 LT MEMBERS 2 b d", "[2 2]".into()),
            ("SCARD s", "1".into()),
            ("SPERSIST s MEMBERS 3 c c nope", "[1 -1 -2]".into()),
            ("STTL s MEMBERS 1 c", "[-1]".into()),
            // The last member taken by one takes the key.
            ("SEXPIREAT s 1 MEMBERS 1 c", "[2]".into()),
            ("EXISTS s", "0".into()),
            // SADDEX says whether the set changed.
            ("SADDEX s EX 100 MEMBERS 2 a b", "1".into()),
            ("SADDEX s EX 100 MEMBERS 2 a b", "0".into()),
            ("SADDEX s EX 101 MEMBERS 1 a", "1".into()),
            ("SADDEX s KEEPTTL MEMBERS 2 a b", "0".into()),
            ("SADDEX s KEEPTTL MEMBERS 2 a c", "1".into()),
            ("STTL s MEMBERS 3 a b c", "[101 100 -1]".into()),
            ("SADDEX s MEMBERS 1 c", "0".into()),
            ("SADDEX s MEMBERS 2 b c", "1".into()),
            ("STTL s MEMBERS 3 a b c", "[101 -1 -1]".into()),
            // MNX wants none of them there, MXX all of them.
            ("SADDEX s MNX EX 5 MEMBERS 2 new a", "0".into()),
            ("SADDEX s MXX EX 5 MEMBERS 2 new a", "0".into()),
            ("SISMEMBER s new", "0".into()),
            ("SADDEX s MXX EX 5 MEMBERS 2 b a", "1".into()),
            ("SADDEX s MNX EX 6 MEMBERS 2 new newer", "1".into()),
            ("SADDEX none MXX MEMBERS 1 a", "0".into()),
            ("STTL s MEMBERS 5 a b c new newer", "[5 5 -1 6 6]".into()),
            // A time that has come removes what is there and adds nothing.
            ("SADDEX s PXAT 1 MEMBERS 2 a never", "1".into()),
            ("SADDEX s EX 0 MEMBERS 1 never", "0".into()),
            ("SADDEX none EX 0 MEMBERS 1 a", "0".into()),
            ("EXISTS none", "0".into()),
            ("SADDEX s EXAT 1 MEMBERS 4 b c new newer", "1".into()),
            ("EXISTS s", "0".into()),
            // SADD keeps an expiry, SREM takes it away.
            ("SADDEX s EX 100 MEMBERS 1 a", "1".into()),
            ("SADD s a b", "1".into()),
            ("STTL s MEMBERS 2 a b", "[100 -1]".into()),
            ("SREM s a", "1".into()),
            ("SADD s a", "1".into()),
            ("STTL s MEMBERS 1 a", "[-1]".into()),
        ];
        for (line, reply) in cases {
            assert_eq!(said(&e, NOW, line), reply, "{line}");
        }
        // Seconds are rounded up, in the time left and in the Unix time.
        run(&e, &format!("SPEXPIREAT s {} MEMBERS 1 a", NOW + 1_001));
        assert_eq!(said(&e, NOW, "STTL s MEMBERS 1 a"), "[2]");
        assert_eq!(said(&e, NOW + 1, "STTL s MEMBERS 1 a"), "[1]");
        assert_eq!(said(&e, NOW + 1_000, "SPTTL s MEMBERS 1 a"), "[1]");
        assert_eq!(said(&e, NOW, "SEXPIRETIME s MEMBERS 1 a"), format!("[{}]", (NOW + 1_001).div_ceil(1000)));
    }

    #[test]
    fn a_member_is_gone_at_the_millisecond_it_expires() {
        let fresh = || {
            let e = engine();
            run(&e, "SADD s a b");
            run(&e, "SPEXPIRE s 100 MEMBERS 1 a");
            run(&e, "SADDEX only PX 100 MEMBERS 2 x y");
            run(&e, "SADD other a z");
            e
        };
        let e = fresh();
        let last = NOW + 99;
        assert_eq!(run_at(&e, last, "SCARD s"), Resp::Integer(2));
        assert_eq!(run_at(&e, last, "SISMEMBER s a"), Resp::Integer(1));
        assert_eq!(run_at(&e, last, "EXISTS only"), Resp::Integer(1));
        assert_eq!(said(&e, last, "SPTTL s MEMBERS 1 a"), "[1]");
        let gone = NOW + 100;
        for (line, reply) in [
            ("SCARD s", "1"),
            ("SISMEMBER s a", "0"),
            ("SMISMEMBER s a b", "[0 1]"),
            ("STTL s MEMBERS 2 a b", "[-2 -1]"),
            ("SPERSIST s MEMBERS 1 a", "[-2]"),
            ("SEXPIRE s 100 MEMBERS 1 a", "[-2]"),
            ("SREM s a", "0"),
            ("SADD s a", "1"),
            ("SMOVE s other a", "0"),
            ("SADDEX s MXX MEMBERS 1 a", "0"),
            ("SADDEX s MNX MEMBERS 1 a", "1"),
            ("SADDEX s KEEPTTL MEMBERS 1 a", "1"),
            ("SINTERCARD 2 s other", "0"),
            ("SINTERSTORE dst s other", "0"),
            ("SUNIONSTORE dst s other", "3"),
            ("SDIFFSTORE dst other s", "2"),
            ("EXISTS only", "0"),
            ("TYPE only", "Simple(b\"none\")"),
            ("SCARD only", "0"),
            ("STTL only MEMBERS 1 x", "[-2]"),
            ("SADDEX only MXX MEMBERS 1 x", "0"),
            ("COPY only dst", "0"),
            ("PERSIST only", "0"),
            ("OBJECT ENCODING only", "Null"),
            ("SETNX only v", "1"),
        ] {
            let e = fresh();
            assert_eq!(said(&e, gone, line), reply, "{line}");
        }
        let e = fresh();
        assert_eq!(sorted(run_at(&e, gone, "SMEMBERS s")), ["b"]);
        assert_eq!(sorted(run_at(&e, gone, "SUNION s only other")), ["a", "b", "z"]);
        assert_eq!(run_at(&e, gone, "SPOP s"), bulk("b"));
        assert_eq!(run_at(&e, gone, "EXISTS s"), Resp::Integer(0));
        // A key's own expiry and its members' do not touch each other.
        let e = fresh();
        run(&e, "PEXPIRE s 50");
        assert_eq!(said(&e, NOW, "SPTTL s MEMBERS 1 a"), "[100]");
        run(&e, "SPERSIST s MEMBERS 1 a");
        assert_eq!(run(&e, "PTTL s"), Resp::Integer(50));
        run(&e, "PERSIST s");
        run(&e, "SPEXPIRE s 70 MEMBERS 1 a");
        assert_eq!(run(&e, "PTTL s"), Resp::Integer(-1));
        assert_eq!(run_at(&e, NOW + 70, "SCARD s"), Resp::Integer(1));
    }

    #[test]
    fn member_expiries_travel_with_their_members() {
        let e = engine();
        let times = |e: &Engine, key: &str, members: &str| {
            let count = members.split(' ').count();
            said(e, NOW, &format!("SPTTL {key} MEMBERS {count} {members}"))
        };
        // SMOVE: what the member had in the source, also over what it had
        // in the destination.
        run(&e, "SADD src plain timed both");
        run(&e, "SPEXPIRE src 500 MEMBERS 2 timed both");
        run(&e, "SADD dst both plain");
        run(&e, "SPEXPIRE dst 900 MEMBERS 2 both plain");
        assert_eq!(run(&e, "SMOVE src dst timed"), Resp::Integer(1));
        assert_eq!(run(&e, "SMOVE src dst both"), Resp::Integer(1));
        assert_eq!(run(&e, "SMOVE src dst plain"), Resp::Integer(1));
        assert_eq!(times(&e, "dst", "timed both plain"), "[500 500 -1]");
        assert_eq!(run(&e, "EXISTS src"), Resp::Integer(0));
        // Onto itself it changes nothing.
        assert_eq!(run(&e, "SMOVE dst dst timed"), Resp::Integer(1));
        assert_eq!(times(&e, "dst", "timed"), "[500]");
        // Into a set that kept nothing for expiries, a member without one
        // brings nothing.
        run(&e, "SADD fresh x");
        run(&e, "SMOVE dst fresh plain");
        assert_eq!(run(&e, "OBJECT ENCODING fresh"), bulk("listpack"));
        run(&e, "SMOVE dst fresh timed");
        assert_eq!(run(&e, "OBJECT ENCODING fresh"), bulk("listpackex"));
        assert_eq!(times(&e, "fresh", "x plain timed"), "[-1 -1 500]");

        // The STORE forms: the latest in a union, the soonest in an
        // intersection, the first set's in a difference.
        run(&e, "SADD a m n o p");
        run(&e, "SADD b m n o q");
        run(&e, "SADD c m n");
        run(&e, "SPEXPIRE a 100 MEMBERS 2 m p");
        run(&e, "SPEXPIRE b 300 MEMBERS 2 m n");
        run(&e, "SPEXPIRE c 200 MEMBERS 1 m");
        assert_eq!(run(&e, "SUNIONSTORE u a b c"), Resp::Integer(5));
        assert_eq!(times(&e, "u", "m n o p q"), "[300 300 -1 100 -1]");
        assert_eq!(run(&e, "SINTERSTORE i a b c"), Resp::Integer(2));
        assert_eq!(times(&e, "i", "m n"), "[100 300]");
        assert_eq!(run(&e, "SDIFFSTORE d a c"), Resp::Integer(2));
        assert_eq!(times(&e, "d", "o p"), "[-1 100]");
        assert_eq!(run(&e, "SDIFFSTORE d2 b a"), Resp::Integer(1));
        assert_eq!(run(&e, "OBJECT ENCODING d2"), bulk("listpack"));
        assert_eq!(run(&e, "SDIFFSTORE d3 a b"), Resp::Integer(1));
        assert_eq!(run(&e, "OBJECT ENCODING d3"), bulk("listpackex"));
        // Over a source, and over the old expiries of the destination.
        assert_eq!(run(&e, "SUNIONSTORE a a b"), Resp::Integer(5));
        assert_eq!(times(&e, "a", "m n o p q"), "[300 300 -1 100 -1]");
        // What has expired is in none of them.
        assert_eq!(run_at(&e, NOW + 100, "SUNIONSTORE late a"), Resp::Integer(4));
        assert_eq!(run_at(&e, NOW + 200, "SINTERSTORE late a c"), Resp::Integer(1));
        assert_eq!(said(&e, NOW + 200, "SPTTL late MEMBERS 2 m n"), "[-2 100]");
        // COPY and RENAME take them along.
        run(&e, "COPY u copy");
        run(&e, "RENAME u moved");
        assert_eq!(times(&e, "copy", "m o"), "[300 -1]");
        assert_eq!(times(&e, "moved", "m o"), "[300 -1]");
        assert_eq!(run(&e, "OBJECT ENCODING copy"), bulk("listpackex"));
    }

    /// `INFO` counts a set with a member expiry among the keys with
    /// "subexpiry", as Redis does. (Redis goes on counting a set whose only
    /// such member was removed or moved away until that member's time has
    /// come; here the count is exact.)
    #[test]
    fn info_counts_sets_with_member_expiries() {
        let e = engine();
        let subexpiry = |e: &Engine, now: u64| match run_at(e, now, "INFO keyspace") {
            Resp::Bulk(text) => {
                let text = String::from_utf8(text.to_vec()).unwrap();
                text.split("subexpiry=").nth(1).map(|rest| rest.trim().to_string())
            }
            other => panic!("unexpected {other:?}"),
        };
        run(&e, "SADD s a b");
        run(&e, "SADD t a");
        assert_eq!(subexpiry(&e, NOW).as_deref(), Some("0"));
        run(&e, "SPEXPIRE s 100 MEMBERS 1 a");
        run(&e, "SADDEX t PX 200 MEMBERS 1 b");
        assert_eq!(subexpiry(&e, NOW).as_deref(), Some("2"));
        run(&e, "SPERSIST t MEMBERS 1 b");
        assert_eq!(subexpiry(&e, NOW).as_deref(), Some("1"));
        // (Counted until a command or the sweeper has met the member that
        // expired, as a hash is.)
        run_at(&e, NOW + 100, "SCARD s");
        assert_eq!(subexpiry(&e, NOW + 100).as_deref(), Some("0"));
    }

    #[test]
    fn sadd_duplicate_fast_path_mixed_wrongtype_and_watch() {
        use bytes::Bytes;

        let e = engine();
        // Brand-new set with duplicates in the same command.
        assert_eq!(run(&e, "SADD s a b a c b"), Resp::Integer(3));
        assert_eq!(run(&e, "SCARD s"), Resp::Integer(3));

        // All-duplicate SADD fast path returns 0 and does not trip WATCH.
        let mut watches = Vec::new();
        e.watch(&[Bytes::from_static(b"s")], &mut watches);
        assert_eq!(run(&e, "SADD s a b c"), Resp::Integer(0));
        let (exec_ok, _) = e.exec_at(
            &[vec![Bytes::from_static(b"SCARD"), Bytes::from_static(b"s")]],
            &mut watches,
            |_| None,
            NOW,
        );
        assert_eq!(exec_ok, Resp::Array(vec![Resp::Integer(3)]));

        // Mixed duplicate + new member trips WATCH and adds only the new members.
        e.watch(&[Bytes::from_static(b"s")], &mut watches);
        assert_eq!(run(&e, "SADD s a d b e d"), Resp::Integer(2));
        let (exec_aborted, _) = e.exec_at(
            &[vec![Bytes::from_static(b"SCARD"), Bytes::from_static(b"s")]],
            &mut watches,
            |_| None,
            NOW,
        );
        assert_eq!(exec_aborted, Resp::NullArray);
        assert_eq!(run(&e, "SCARD s"), Resp::Integer(5));

        // WRONGTYPE leaves existing key untouched.
        assert_eq!(run(&e, "SET str hello"), Resp::ok());
        assert_eq!(run(&e, "SADD str a"), Resp::error("WRONGTYPE Operation against a key holding the wrong kind of value"));
        assert_eq!(run(&e, "GET str"), bulk("hello"));
    }
}
