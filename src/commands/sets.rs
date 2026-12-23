//! Set commands.

use crate::engine::{c_str, parse_i64, wrong_arity, Reply, NOT_INTEGER, SYNTAX, WRONG_TYPE};
use crate::commands::keyspace::glob_match;
use crate::commands::owned;
use crate::resp::Resp;
use crate::store::{Locked, Shard, Store};
use crate::value::{Set, Value, ValueRef};
use bytes::Bytes;
use rand::Rng;
use std::collections::HashSet;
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
/// into `dst`, 0 when there was nothing to move.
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
    if let Some(set) = write_set(locked.shard(src), src, now)? {
        set.remove(member);
    }
    locked.shard(src).mark_changed();
    // An empty set must not be left behind as `src`.
    locked.shard(src).remove_if_empty(src);
    let shard = locked.shard(dst);
    let Value::Set(set) = shard.get_or_insert_with(dst, now, || Value::Set(Set::new())) else {
        // Unreachable: the destination was type-checked above.
        return Err(Resp::error(WRONG_TYPE));
    };
    let added = set.insert(owned(member));
    if added {
        shard.mark_changed();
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
    Ok(Resp::Set(set.into_iter().flatten().cloned().map(Resp::Bulk).collect()))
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
        return Ok(Resp::Set(all.into_iter().map(Resp::Bulk).collect()));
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
    let result = combine_members(&mut locked, how, keys, now)?;
    let len = result.len();
    let shard = locked.shard(dst);
    if len == 0 {
        // An empty result leaves no key behind, whatever `dst` held before:
        // its type is not checked, since it is about to be replaced.
        shard.remove(dst, now);
    } else {
        // The destination is replaced outright, so the old value's expiry goes
        // with the old value.
        shard.set(dst, Value::Set(result.into_iter().collect()), None);
    }
    Ok(Resp::Integer(len as i64))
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
                hll::add(&mut registers, member);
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
    let mut candidates: Vec<(u64, &Bytes)> = set
        .iter()
        .map(|member| (member_position(member), member))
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
        .filter(|&(_, member)| pattern.is_none_or(|pattern| glob_match(pattern, member)))
        .map(|(_, member)| member.clone())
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
}
