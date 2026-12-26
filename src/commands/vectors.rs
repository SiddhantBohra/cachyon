//! Vector set commands. The data structure is [`crate::vector`], the
//! `FILTER` language [`crate::vector_filter`].
//!
//! Arguments are checked in the order Redis 8.12.2 checks them, with its
//! error texts. Where the two protocols differ the reply says so itself:
//! `VADD`, `VREM`, `VISMEMBER` and `VSETATTR` answer with an integer in
//! RESP2 and a boolean in RESP3, and `VSIM` with scores or attributes is a
//! flat array in RESP2 and a map in RESP3.
//!
//! # What the journal holds
//!
//! `VADD`, `VREM` and `VSETATTR` are logged as themselves when they changed
//! something: a set is rebuilt from the commands that built it (see
//! [`crate::vector`]). A snapshot writes the set as it is, in records only
//! [`load`] understands.

use crate::commands::zsets::{format_score, parse_score};
use crate::engine::{c_str, error_from_bytes, parse_i64, wrong_arity, Reply, WRONG_TYPE};
use crate::resp::Resp;
use crate::store::{Shard, Store};
use crate::value::{Value, ValueRef};
use crate::vector::{self, Quant, VectorSet, DEFAULT_EF_CONSTRUCTION, DEFAULT_M};
use crate::vector_filter::Filter;
use bytes::Bytes;
use rand::Rng;
use std::ops::Bound;

const INVALID_VECTOR: &str = "ERR invalid vector specification";
const INVALID_OPTION: &str = "ERR invalid option after element";
const INVALID_EF: &str = "ERR invalid EF";
const INVALID_M: &str = "ERR invalid M";
const QUANT_MISMATCH: &str = "ERR asked quantization mismatch with existing vector set";
const M_MISMATCH: &str = "ERR asked M value mismatch with existing vector set";
const NO_PROJECTION: &str = "ERR cannot add projection to existing set without projection";
const NOT_FOUND: &str = "ERR element not found in set";
const VSIM_SYNTAX: &str = "ERR syntax error in VSIM command";
const RANGE_SIGNS: &str = "ERR '-' can only be used as first argument, '+' only as second";

/// The largest `EF` either command takes.
const MAX_EF: i64 = 1_000_000;

/// The most elements `VRANDMEMBER` repeats for a negative count.
const MAX_REPEATS: u64 = 1 << 24;

/// Run `name` (already upper-cased) if it is one of this module's commands;
/// return `None` if it is not.
pub(crate) fn dispatch(store: &Store, name: &[u8], args: &[Bytes], now: u64) -> Option<Reply> {
    let reply = match name {
        b"VADD" => vadd(store, args, now),
        b"VREM" => vrem(store, args, now),
        b"VSIM" => vsim(store, args, now),
        b"VCARD" => vcard(store, args, now),
        b"VDIM" => vdim(store, args, now),
        b"VEMB" => vemb(store, args, now),
        b"VISMEMBER" => vismember(store, args, now),
        b"VGETATTR" => vgetattr(store, args, now),
        b"VSETATTR" => vsetattr(store, args, now),
        b"VINFO" => vinfo(store, args, now),
        b"VLINKS" => vlinks(store, args, now),
        b"VRANDMEMBER" => vrandmember(store, args, now),
        b"VRANGE" => vrange(store, args, now),
        _ => return None,
    };
    Some(reply)
}

/// Whether `arg` is the option `word`, as Redis compares them: ignoring
/// case, up to the first NUL.
fn is(arg: &[u8], word: &str) -> bool {
    c_str(arg).eq_ignore_ascii_case(word.as_bytes())
}

/// The vector set at `key`, to read.
fn read<'a>(shard: &'a mut Shard, key: &[u8], now: u64) -> Result<Option<&'a VectorSet>, Resp> {
    match shard.get(key, now) {
        None => Ok(None),
        Some(ValueRef::VectorSet(set)) => Ok(Some(set)),
        Some(_) => Err(Resp::error(WRONG_TYPE)),
    }
}

fn double(value: f64) -> Resp {
    Resp::Double(Bytes::from(format_score(value)))
}

/// The vector that starts at `args[0]`, as `FP32 blob` or `VALUES n v...`,
/// and how many arguments it took.
fn parse_vector(args: &[Bytes]) -> Option<(Vec<f32>, usize)> {
    let [format, first, rest @ ..] = args else {
        return None;
    };
    if is(format, "FP32") {
        if first.is_empty() || first.len() % 4 != 0 {
            return None;
        }
        let vector = first.chunks_exact(4).map(|b| f32::from_le_bytes([b[0], b[1], b[2], b[3]])).collect();
        Some((vector, 2))
    } else if is(format, "VALUES") {
        let dim = parse_i64(first).filter(|&dim| dim >= 1)?;
        let dim = usize::try_from(dim).ok().filter(|&dim| dim <= rest.len())?;
        let vector = rest[..dim]
            .iter()
            .map(|value| parse_score(value).map(|value| value as f32))
            .collect::<Option<Vec<f32>>>()?;
        Some((vector, dim + 2))
    } else {
        None
    }
}

fn dimension_mismatch(got: usize, has: u32) -> Resp {
    Resp::error(format!("ERR Vector dimension mismatch - got {got} but set has {has}"))
}

fn input_mismatch(got: usize, expects: u32) -> Resp {
    Resp::error(format!("ERR Input dimension mismatch for projection - got {got} but projection expects {expects}"))
}

/// `VADD key [REDUCE dim] (FP32 blob | VALUES n v...) element [CAS]
/// [NOQUANT|Q8|BIN] [EF n] [SETATTR json] [M n]`: 1 if the element is new,
/// 0 if it was here and got this vector.
fn vadd(store: &Store, args: &[Bytes], now: u64) -> Reply {
    if args.len() < 4 {
        return Err(wrong_arity("VADD"));
    }
    let key = &args[0];
    let mut at = 1;
    let mut reduce = None;
    if args.len() > 3 && is(&args[1], "REDUCE") {
        let dim = parse_i64(&args[2]).filter(|&dim| dim > 0).ok_or_else(|| Resp::error(INVALID_VECTOR))?;
        reduce = Some(dim);
        at = 3;
    }
    let (vector, used) = parse_vector(&args[at..]).ok_or_else(|| Resp::error(INVALID_VECTOR))?;
    at += used;
    if reduce.is_some_and(|reduce| reduce > vector.len() as i64) {
        return Err(Resp::error(INVALID_VECTOR));
    }
    let Some(element) = args.get(at) else {
        return Err(wrong_arity("VADD"));
    };
    let reduce = reduce.map(|reduce| reduce as u32);
    let mut quant = Quant::Q8;
    let mut ef = DEFAULT_EF_CONSTRUCTION;
    let mut m = None;
    let mut attr = None;
    let mut options = &args[at + 1..];
    while let [option, rest @ ..] = options {
        options = rest;
        if is(option, "CAS") {
            // The reference adds in a thread with it; the result is the same.
        } else if is(option, "NOQUANT") {
            quant = Quant::F32;
        } else if is(option, "Q8") {
            quant = Quant::Q8;
        } else if is(option, "BIN") {
            quant = Quant::Bin;
        } else if let ([value, rest @ ..], true) = (rest, is(option, "EF")) {
            let value = parse_i64(value).filter(|n| (1..=MAX_EF).contains(n));
            ef = value.ok_or_else(|| Resp::error(INVALID_EF))? as usize;
            options = rest;
        } else if let ([value, rest @ ..], true) = (rest, is(option, "SETATTR")) {
            attr = Some(value);
            options = rest;
        } else if let ([value, rest @ ..], true) = (rest, is(option, "M")) {
            let value = parse_i64(value).filter(|n| (4..=4096).contains(n));
            m = Some(value.ok_or_else(|| Resp::error(INVALID_M))? as u32);
            options = rest;
        } else {
            return Err(Resp::error(INVALID_OPTION));
        }
    }
    let mut shard = store.lock(key);
    match shard.get(key, now) {
        None => {}
        Some(ValueRef::VectorSet(set)) => {
            if set.quant() != quant {
                return Err(Resp::error(QUANT_MISMATCH));
            }
            // As with the quantization, no M asks for the default one.
            if m.unwrap_or(DEFAULT_M) != set.m() {
                return Err(Resp::error(M_MISMATCH));
            }
            if set.proj_input() == 0 {
                if vector.len() != set.dim() as usize {
                    return Err(dimension_mismatch(vector.len(), set.dim()));
                }
                if reduce.is_some() {
                    return Err(Resp::error(NO_PROJECTION));
                }
            } else {
                if reduce != Some(set.dim()) {
                    return Err(dimension_mismatch(vector.len(), set.dim()));
                }
                if vector.len() != set.proj_input() as usize {
                    return Err(input_mismatch(vector.len(), set.proj_input()));
                }
            }
        }
        Some(_) => return Err(Resp::error(WRONG_TYPE)),
    }
    let (vector, proj_input) = match reduce {
        Some(reduce) => (vector::project(&vector, reduce as usize), vector.len() as u32),
        None => (vector, 0),
    };
    let dim = vector.len() as u32;
    let value = shard.get_or_insert_with(key, now, || {
        Value::VectorSet(Box::new(VectorSet::new(dim, quant, m.unwrap_or(DEFAULT_M), proj_input)))
    });
    let Value::VectorSet(set) = value else {
        return Err(Resp::error(WRONG_TYPE));
    };
    let added = set.add(element, vector, attr.map(|attr| attr.as_ref()), ef);
    shard.mark_changed();
    Ok(Resp::Boolean(added))
}

/// `VREM key element`
fn vrem(store: &Store, args: &[Bytes], now: u64) -> Reply {
    let [key, element] = args else {
        return Err(wrong_arity("VREM"));
    };
    let mut shard = store.lock(key);
    let removed = match shard.get_mut(key, now) {
        None => false,
        Some(Value::VectorSet(set)) => set.remove(element),
        Some(_) => return Err(Resp::error(WRONG_TYPE)),
    };
    if removed {
        shard.mark_changed();
        shard.remove_if_empty(key);
    }
    Ok(Resp::Boolean(removed))
}

/// `VSIM key (ELE element | FP32 blob | VALUES n v...) [WITHSCORES]
/// [WITHATTRIBS] [COUNT n] [EPSILON d] [EF n] [FILTER expr] [FILTER-EF n]
/// [TRUTH] [NOTHREAD]`
fn vsim(store: &Store, args: &[Bytes], now: u64) -> Reply {
    if args.len() < 3 {
        return Err(wrong_arity("VSIM"));
    }
    let key = &args[0];
    let mut shard = store.lock(key);
    let Some(set) = read(&mut shard, key, now)? else {
        return Ok(Resp::Array(Vec::new()));
    };
    let (vector, used) = if is(&args[1], "ELE") {
        (set.embedding(&args[2]).ok_or_else(|| Resp::error(NOT_FOUND))?, 2)
    } else {
        let (vector, used) = parse_vector(&args[1..]).ok_or_else(|| Resp::error(INVALID_VECTOR))?;
        if vector.len() == set.dim() as usize {
            (vector, used)
        } else if set.proj_input() == 0 {
            return Err(dimension_mismatch(vector.len(), set.dim()));
        } else if vector.len() != set.proj_input() as usize {
            return Err(input_mismatch(vector.len(), set.proj_input()));
        } else {
            (vector::project(&vector, set.dim() as usize), used)
        }
    };
    let (mut with_scores, mut with_attribs, mut truth) = (false, false, false);
    let mut count = 10usize;
    let mut epsilon = 2.0f64;
    let mut ef = None;
    let mut filter_ef = None;
    let mut filter = None;
    let mut options = &args[1 + used..];
    while let [option, rest @ ..] = options {
        options = rest;
        if is(option, "WITHSCORES") {
            with_scores = true;
        } else if is(option, "WITHATTRIBS") {
            with_attribs = true;
        } else if is(option, "TRUTH") {
            truth = true;
        } else if is(option, "NOTHREAD") {
            // Everything runs on the caller's thread here.
        } else if let ([value, rest @ ..], true) = (rest, is(option, "COUNT")) {
            let value = parse_i64(value).filter(|&n| n > 0).ok_or_else(|| Resp::error("ERR invalid COUNT"))?;
            count = usize::try_from(value).unwrap_or(usize::MAX);
            options = rest;
        } else if let ([value, rest @ ..], true) = (rest, is(option, "EPSILON")) {
            epsilon = parse_score(value).filter(|&e| e > 0.0).ok_or_else(|| Resp::error("ERR invalid EPSILON"))?;
            options = rest;
        } else if let ([value, rest @ ..], true) = (rest, is(option, "EF")) {
            let value = parse_i64(value).filter(|n| (1..=MAX_EF).contains(n));
            ef = Some(value.ok_or_else(|| Resp::error(INVALID_EF))? as usize);
            options = rest;
        } else if let ([value, rest @ ..], true) = (rest, is(option, "FILTER-EF")) {
            let value = parse_i64(value).filter(|&n| n > 0).ok_or_else(|| Resp::error("ERR invalid FILTER-EF"))?;
            filter_ef = Some(usize::try_from(value).unwrap_or(usize::MAX));
            options = rest;
        } else if let ([value, rest @ ..], true) = (rest, is(option, "FILTER")) {
            filter = Some(Filter::compile(value).map_err(|at| {
                let mut message = b"ERR syntax error in FILTER expression near: ".to_vec();
                message.extend_from_slice(Filter::quoted(value, at));
                error_from_bytes(&message)
            })?);
            options = rest;
        } else {
            return Err(Resp::error(VSIM_SYNTAX));
        }
    }
    let query = set.query(vector);
    let ef = ef.unwrap_or(100);
    let accept = filter.as_ref().map(|filter| move |attr: Option<&Bytes>| filter.matches(attr.map(|attr| attr.as_ref())));
    let accept = accept.as_ref().map(|accept| accept as &dyn Fn(Option<&Bytes>) -> bool);
    let hits = if truth {
        set.scan(&query, count, ef, accept)
    } else {
        let effort = filter_ef.unwrap_or_else(|| count.saturating_mul(100));
        set.search(&query, count, ef, accept, effort)
    };
    // (A distance that is not a number is not too far.)
    let hits = hits.into_iter().filter(|hit| {
        (f64::from(hit.distance) / 2.0).partial_cmp(&epsilon) != Some(std::cmp::Ordering::Greater)
    });
    let name = |hit: &vector::Hit<'_>| Resp::Bulk(hit.name.clone());
    let attr = |hit: &vector::Hit<'_>| hit.attr.map_or(Resp::Null, |attr| Resp::Bulk(attr.clone()));
    let score = |hit: &vector::Hit<'_>| double(vector::score(hit.distance));
    Ok(match (with_scores, with_attribs) {
        (false, false) => Resp::Array(hits.map(|hit| name(&hit)).collect()),
        (true, false) => Resp::Map(hits.flat_map(|hit| [name(&hit), score(&hit)]).collect()),
        (false, true) => Resp::Map(hits.flat_map(|hit| [name(&hit), attr(&hit)]).collect()),
        (true, true) => {
            let hits: Vec<_> = hits.collect();
            let flat = hits.iter().flat_map(|hit| [name(hit), score(hit), attr(hit)]).collect();
            let keyed =
                hits.iter().flat_map(|hit| [name(hit), Resp::Array(vec![score(hit), attr(hit)])]).collect();
            Resp::Either(Box::new((Resp::Array(flat), Resp::Map(keyed))))
        }
    })
}

/// `VCARD key`
fn vcard(store: &Store, args: &[Bytes], now: u64) -> Reply {
    let [key] = args else {
        return Err(wrong_arity("VCARD"));
    };
    let mut shard = store.lock(key);
    Ok(Resp::Integer(read(&mut shard, key, now)?.map_or(0, |set| set.len() as i64)))
}

/// `VDIM key`
fn vdim(store: &Store, args: &[Bytes], now: u64) -> Reply {
    let [key] = args else {
        return Err(wrong_arity("VDIM"));
    };
    let mut shard = store.lock(key);
    match read(&mut shard, key, now)? {
        Some(set) => Ok(Resp::Integer(i64::from(set.dim()))),
        None => Err(Resp::error("ERR key does not exist")),
    }
}

/// `VEMB key element [RAW]`
fn vemb(store: &Store, args: &[Bytes], now: u64) -> Reply {
    let (key, element, raw) = match args {
        [key, element] => (key, element, false),
        [key, element, option] if is(option, "RAW") => (key, element, true),
        [_, _, _, ..] => return Err(Resp::error("ERR invalid option")),
        _ => return Err(wrong_arity("VEMB")),
    };
    let mut shard = store.lock(key);
    let Some(set) = read(&mut shard, key, now)? else {
        return Ok(Resp::Null);
    };
    if raw {
        let Some((bytes, l2, range)) = set.raw(element) else {
            return Ok(Resp::Null);
        };
        let mut reply = vec![
            Resp::Simple(Bytes::from_static(set.quant().name().as_bytes())),
            Resp::Bulk(Bytes::from(bytes)),
            double(f64::from(l2)),
        ];
        reply.extend(range.map(|range| double(f64::from(range))));
        return Ok(Resp::Array(reply));
    }
    Ok(match set.embedding(element) {
        Some(vector) => Resp::Array(vector.into_iter().map(|v| double(f64::from(v))).collect()),
        None => Resp::Null,
    })
}

/// `VISMEMBER key element`
fn vismember(store: &Store, args: &[Bytes], now: u64) -> Reply {
    let [key, element] = args else {
        return Err(wrong_arity("VISMEMBER"));
    };
    let mut shard = store.lock(key);
    Ok(Resp::Boolean(read(&mut shard, key, now)?.is_some_and(|set| set.contains(element))))
}

/// `VGETATTR key element`
fn vgetattr(store: &Store, args: &[Bytes], now: u64) -> Reply {
    let [key, element] = args else {
        return Err(wrong_arity("VGETATTR"));
    };
    let mut shard = store.lock(key);
    let attr = read(&mut shard, key, now)?.and_then(|set| set.attr(element)).flatten();
    Ok(attr.map_or(Resp::Null, |attr| Resp::Bulk(attr.clone())))
}

/// `VSETATTR key element json`: an empty `json` removes the attributes.
/// Nothing checks that it is JSON.
fn vsetattr(store: &Store, args: &[Bytes], now: u64) -> Reply {
    let [key, element, attr] = args else {
        return Err(wrong_arity("VSETATTR"));
    };
    let mut shard = store.lock(key);
    let set = match shard.get_mut(key, now) {
        None => false,
        Some(Value::VectorSet(set)) => set.set_attr(element, attr),
        Some(_) => return Err(Resp::error(WRONG_TYPE)),
    };
    if set {
        shard.mark_changed();
    }
    Ok(Resp::Boolean(set))
}

/// `VINFO key`
fn vinfo(store: &Store, args: &[Bytes], now: u64) -> Reply {
    let [key] = args else {
        return Err(wrong_arity("VINFO"));
    };
    let mut shard = store.lock(key);
    let Some(set) = read(&mut shard, key, now)? else {
        return Ok(Resp::NullArray);
    };
    let name = |name: &'static str| Resp::Simple(Bytes::from_static(name.as_bytes()));
    Ok(Resp::Map(vec![
        name("quant-type"),
        name(set.quant().name()),
        name("hnsw-m"),
        Resp::Integer(i64::from(set.m())),
        name("vector-dim"),
        Resp::Integer(i64::from(set.dim())),
        name("projection-input-dim"),
        Resp::Integer(i64::from(set.proj_input())),
        name("size"),
        Resp::Integer(set.len() as i64),
        name("max-level"),
        Resp::Integer(set.max_level() as i64),
        name("attributes-count"),
        Resp::Integer(set.attribs() as i64),
        name("vset-uid"),
        Resp::Integer(set.uid() as i64),
        name("hnsw-max-node-uid"),
        Resp::Integer(set.last_uid() as i64),
    ]))
}

/// `VLINKS key element [WITHSCORES]`: the neighbours at each layer, the
/// highest layer first.
fn vlinks(store: &Store, args: &[Bytes], now: u64) -> Reply {
    let (key, element, with_scores) = match args {
        [key, element] => (key, element, false),
        [key, element, option] if is(option, "WITHSCORES") => (key, element, true),
        _ => return Err(wrong_arity("VLINKS")),
    };
    let mut shard = store.lock(key);
    let Some(layers) = read(&mut shard, key, now)?.and_then(|set| set.links(element)) else {
        return Ok(Resp::Null);
    };
    let layers = layers.into_iter().map(|layer| {
        if with_scores {
            Resp::Map(
                layer
                    .into_iter()
                    .flat_map(|(name, distance)| [Resp::Bulk(name.clone()), double(vector::link_score(distance))])
                    .collect(),
            )
        } else {
            Resp::Array(layer.into_iter().map(|(name, _)| Resp::Bulk(name.clone())).collect())
        }
    });
    Ok(Resp::Array(layers.collect()))
}

/// `VRANDMEMBER key [count]`: one element, or `count` different ones, or
/// `-count` that may repeat.
fn vrandmember(store: &Store, args: &[Bytes], now: u64) -> Reply {
    let (key, count) = match args {
        [key] => (key, None),
        [key, count] => {
            let count = parse_i64(count).ok_or_else(|| Resp::error("ERR COUNT value is not an integer"))?;
            if count == i64::MIN {
                return Err(Resp::error("ERR COUNT value is out of range"));
            }
            (key, Some(count))
        }
        _ => return Err(wrong_arity("VRANDMEMBER")),
    };
    // No elements are asked for before the key is looked at.
    if count == Some(0) {
        return Ok(Resp::Array(Vec::new()));
    }
    let mut shard = store.lock(key);
    let Some(set) = read(&mut shard, key, now)? else {
        return Ok(if count.is_some() { Resp::Array(Vec::new()) } else { Resp::Null });
    };
    let mut rng = rand::thread_rng();
    let mut pick = || loop {
        if let Some(name) = set.slot_name(rng.gen_range(0..set.slots())) {
            return Resp::Bulk(name.clone());
        }
    };
    let Some(count) = count else {
        return Ok(pick());
    };
    if count < 0 {
        let repeats = count.unsigned_abs().min(MAX_REPEATS);
        return Ok(Resp::Array((0..repeats).map(|_| pick()).collect()));
    }
    let wanted = usize::try_from(count).unwrap_or(usize::MAX).min(set.len());
    let mut names = set.names_by_age();
    // The first `wanted` of a shuffle.
    let mut rng = rand::thread_rng();
    for i in 0..wanted {
        let other = rng.gen_range(i..names.len());
        names.swap(i, other);
    }
    Ok(Resp::Array(names[..wanted].iter().map(|name| Resp::Bulk((*name).clone())).collect()))
}

/// `VRANGE key start end [count]`: the elements between two bounds in byte
/// order, each `[element`, `(element`, or `-` and `+` for the ends.
fn vrange(store: &Store, args: &[Bytes], now: u64) -> Reply {
    let (key, start, end, count) = match args {
        [key, start, end] => (key, start, end, None),
        [key, start, end, count] => (key, start, end, Some(count)),
        _ => return Err(wrong_arity("VRANGE")),
    };
    let count = match count {
        Some(count) => parse_i64(count).ok_or_else(|| Resp::error("ERR invalid COUNT value"))?,
        None => -1,
    };
    // Both bounds are read before a sign in the wrong place is refused.
    let bound = |text: &'_ Bytes, which: &str| -> Result<Bound<Bytes>, Resp> {
        match text.split_first() {
            Some((b'-' | b'+', [])) => Ok(Bound::Unbounded),
            Some((b'[', rest)) if !rest.is_empty() => Ok(Bound::Included(text.slice_ref(rest))),
            Some((b'(', rest)) if !rest.is_empty() => Ok(Bound::Excluded(text.slice_ref(rest))),
            _ => Err(Resp::error(format!("ERR invalid {which} range format"))),
        }
    };
    let (from, to) = (bound(start, "start")?, bound(end, "end")?);
    if start.as_ref() == b"+" || end.as_ref() == b"-" {
        return Err(Resp::error(RANGE_SIGNS));
    }
    let (start, end) = (from, to);
    let mut shard = store.lock(key);
    let Some(set) = read(&mut shard, key, now)? else {
        return Ok(Resp::Array(Vec::new()));
    };
    fn as_slice(bound: &Bound<Bytes>) -> Bound<&[u8]> {
        match bound {
            Bound::Included(b) => Bound::Included(b.as_ref()),
            Bound::Excluded(b) => Bound::Excluded(b.as_ref()),
            Bound::Unbounded => Bound::Unbounded,
        }
    }
    let limit = usize::try_from(count).unwrap_or(usize::MAX);
    let (from, to) = (as_slice(&start), as_slice(&end));
    let names = set.range(from, to).take(limit).map(|name| Resp::Bulk(name.clone()));
    Ok(Resp::Array(names.collect()))
}

/// A set as snapshot records of at most about `chunk` elements each.
pub(crate) fn dump(set: &VectorSet, chunk: usize, emit: &mut dyn FnMut(Vec<Bytes>)) {
    set.save(chunk, emit);
}

/// The empty set the first record of [`dump`] describes.
pub(crate) fn load_header(data: &[Bytes]) -> Result<VectorSet, &'static str> {
    VectorSet::from_header(data)
}

/// Add what a later record of [`dump`] holds to `set`.
pub(crate) fn load(set: &mut VectorSet, data: &[Bytes]) -> Result<(), &'static str> {
    set.load(data)
}

#[cfg(test)]
mod tests {
    use crate::commands::testutil::{bulk, bulks, engine, is_error, run};
    use crate::resp::Resp;

    #[test]
    fn a_set_is_made_read_and_emptied() {
        let e = engine();
        assert_eq!(run(&e, "VADD k VALUES 3 1 2 3 a"), Resp::Integer(1));
        assert_eq!(run(&e, "VADD k VALUES 3 3 2 1 b SETATTR {\"x\":5}"), Resp::Integer(1));
        assert_eq!(run(&e, "VADD k VALUES 3 3 2 1 b"), Resp::Integer(0));
        assert_eq!(run(&e, "TYPE k"), Resp::Simple("vectorset".into()));
        assert_eq!(run(&e, "VCARD k"), Resp::Integer(2));
        assert_eq!(run(&e, "VDIM k"), Resp::Integer(3));
        assert_eq!(run(&e, "VGETATTR k b"), bulk("{\"x\":5}"));
        assert_eq!(run(&e, "VRANGE k - +"), bulks(&["a", "b"]));
        assert_eq!(run(&e, "VSIM k ELE a FILTER .x==5"), bulks(&["b"]));
        assert!(is_error(&run(&e, "VADD k VALUES 2 1 2 c"), "ERR Vector dimension mismatch - got 2 but set has 3"));
        assert!(is_error(&run(&e, "VADD k VALUES 3 1 2 3 c NOQUANT"), "ERR asked quantization mismatch"));
        assert_eq!(run(&e, "VREM k a"), Resp::Integer(1));
        assert_eq!(run(&e, "VREM k b"), Resp::Integer(1));
        assert_eq!(run(&e, "EXISTS k"), Resp::Integer(0));
    }
}
