//! Remaining string, key-space and server commands.
//!
//! Strings: APPEND, GETSET, SETNX, SETEX, MGET, MSET, DIGEST.
//! Key space: TYPE, RENAME, RENAMENX, COPY, MOVE, SWAPDB, RANDOMKEY, OBJECT,
//! KEYS, SCAN, FLUSHDB, FLUSHALL, UNLINK, TOUCH.
//! Expiry: EXPIREAT, PEXPIREAT, EXPIRETIME, PEXPIRETIME.
//! Server: SELECT, INFO, CLIENT.

use crate::engine::{
    c_str, deadline, error_from_bytes, invalid_expire, parse_i64, wrong_arity, Reply, NOT_INTEGER,
    SYNTAX, WRONG_TYPE,
};
use crate::resp::Resp;
use crate::store::{Store, DATABASES};
use crate::value::{TemplateEncoding, Value, ValueRef};
use bytes::{Bytes, BytesMut};
use rand::RngExt;

/// Redis refuses to build a string longer than this (`proto-max-bulk-len`).
const MAX_STRING_LEN: usize = 512 * 1024 * 1024;

/// The Redis version INFO claims, for clients that check compatibility. HELLO
/// reports the same string (see `crate::server`).
pub(crate) const REDIS_VERSION: &str = "7.4.0";

/// Run `name` (already upper-cased) if it is one of this module's commands;
/// return `None` if it is not.
pub(crate) fn dispatch(store: &Store, name: &[u8], args: &[Bytes], now: u64) -> Option<Reply> {
    Some(match name {
        b"APPEND" => append(store, args, now),
        b"GETSET" => getset(store, args, now),
        b"SETNX" => setnx(store, args, now),
        b"SETEX" => setex(store, args, now),
        b"MGET" => mget(store, args, now),
        b"MSET" => mset(store, args, now),
        b"DIGEST" => digest_cmd(store, args, now),
        b"TYPE" => type_cmd(store, args, now),
        b"RENAME" => rename(store, args, now),
        b"RENAMENX" => renamenx(store, args, now),
        b"COPY" => copy(store, args, now),
        b"RANDOMKEY" => randomkey(store, args, now),
        b"OBJECT" => object(store, args, now),
        b"BLESS" => bless(store, args, now),
        b"KEYS" => keys(store, args, now),
        b"SCAN" => scan(store, args, now),
        b"MOVE" => move_key(store, args, now),
        b"SWAPDB" => swapdb(store, args, now),
        b"FLUSHDB" => flush(store, args, false),
        b"FLUSHALL" => flush(store, args, true),
        b"UNLINK" => unlink(store, args, now),
        b"TOUCH" => touch(store, args, now),
        b"EXPIREAT" => expireat("expireat", store, args, 1000, now),
        b"PEXPIREAT" => expireat("pexpireat", store, args, 1, now),
        b"EXPIRETIME" => expiretime("expiretime", store, args, 1000, now),
        b"PEXPIRETIME" => expiretime("pexpiretime", store, args, 1, now),
        b"SELECT" => select(args),
        b"CLIENT" => client(args),
        _ => return None,
    })
}

// ---------------------------------------------------------------- strings

/// `APPEND key value`: the new length. Creates the key if it is missing and
/// keeps the expiry of an existing one.
fn append(store: &Store, args: &[Bytes], now: u64) -> Reply {
    let [key, suffix] = args else {
        return Err(wrong_arity("append"));
    };
    let mut shard = store.lock(key);
    let length = match shard.get_mut(key, now) {
        Some(Value::String(current)) => {
            let length = current.len() + suffix.len();
            if length > MAX_STRING_LEN {
                return Err(Resp::error(
                    "ERR string exceeds maximum allowed size (proto-max-bulk-len)",
                ));
            }
            if !suffix.is_empty() {
                // Grow the existing buffer in place when this is its only
                // handle; `BytesMut` grows geometrically, so a run of appends
                // costs amortised O(appended bytes). A value also held
                // elsewhere (by a reply not yet written, say) is never
                // mutated: it is copied instead.
                let mut buffer = match std::mem::take(current).try_into_mut() {
                    Ok(buffer) => buffer,
                    Err(shared) => {
                        let mut copy = BytesMut::with_capacity(length);
                        copy.extend_from_slice(&shared);
                        copy
                    }
                };
                buffer.extend_from_slice(suffix);
                *current = buffer.freeze();
                shard.mark_changed();
            } else {
                // Nothing to log, but to a WATCH this was a write, as in Redis.
                shard.mark_touched();
            }
            length
        }
        Some(_) => return Err(Resp::error(WRONG_TYPE)),
        None => {
            shard.set_string(key, suffix, None);
            suffix.len()
        }
    };
    Ok(Resp::Integer(length as i64))
}

/// `GETSET key value`: store the value and return the old one. Like SET, it
/// discards any expiry.
fn getset(store: &Store, args: &[Bytes], now: u64) -> Reply {
    let [key, value] = args else {
        return Err(wrong_arity("getset"));
    };
    let mut shard = store.lock(key);
    let old = match shard.get_string_view(key, now) {
        Ok(None) => Resp::Null,
        Ok(Some(crate::store::StringView::Inline(old))) => Resp::Bulk(Bytes::copy_from_slice(old)),
        Ok(Some(crate::store::StringView::Bytes(old))) => Resp::Bulk(old),
        Err(()) => return Err(Resp::error(WRONG_TYPE)),
    };
    shard.set_string(key, value, None);
    Ok(old)
}

/// `SETNX key value`: 1 if the key was set, 0 if it already existed (with
/// any type).
fn setnx(store: &Store, args: &[Bytes], now: u64) -> Reply {
    let [key, value] = args else {
        return Err(wrong_arity("setnx"));
    };
    let mut shard = store.lock(key);
    if shard.contains(key, now) {
        return Ok(Resp::Integer(0));
    }
    shard.set_string(key, value, None);
    Ok(Resp::Integer(1))
}

/// `SETEX key seconds value`
fn setex(store: &Store, args: &[Bytes], now: u64) -> Reply {
    let [key, seconds, value] = args else {
        return Err(wrong_arity("setex"));
    };
    let seconds = parse_i64(seconds).ok_or_else(|| Resp::error(NOT_INTEGER))?;
    let expires_at = deadline(seconds, 1000, now)
        .filter(|_| seconds > 0)
        .ok_or_else(|| invalid_expire("setex"))?;
    let prealloc = if value.len() > crate::store::INLINE_MAX {
        Some(Box::new(Value::String(Bytes::copy_from_slice(value))))
    } else {
        None
    };
    let mut shard = store.lock(key);
    shard.settle_expired(key, now);
    let replaced = match prealloc {
        Some(boxed) => Some(shard.set_boxed(key, boxed, Some(expires_at))),
        None => {
            shard.set_string(key, value, Some(expires_at));
            None
        }
    };
    drop(shard);
    drop(replaced);
    Ok(Resp::ok())
}

/// `MGET key [key ...]`: null for a key that is missing or not a string.
fn mget(store: &Store, keys: &[Bytes], now: u64) -> Reply {
    if keys.is_empty() {
        return Err(wrong_arity("mget"));
    }
    if keys.len() <= 16 {
        let mut hashes = [(0u64, 0usize); 16];
        let mut unique = [0usize; 16];
        for (i, key) in keys.iter().enumerate() {
            let (hash, shard_idx) = store.hash_and_index(key);
            hashes[i] = (hash, shard_idx);
            unique[i] = shard_idx;
        }
        let sorted = &mut unique[..keys.len()];
        sorted.sort_unstable();
        let mut u = 0usize;
        for i in 0..sorted.len() {
            if u == 0 || sorted[i] != sorted[u - 1] {
                sorted[u] = sorted[i];
                u += 1;
            }
        }
        let unique = &sorted[..u];
        let mut locked = store.lock_sorted_indexes(unique);
        let mut values = Vec::with_capacity(keys.len());
        for (key, &(hash, shard_idx)) in keys.iter().zip(&hashes[..keys.len()]) {
            let slot = unique.binary_search(&shard_idx).expect("locked");
            let reply = match locked.shard_at(slot, key, hash).get_string_view(key, now) {
                Ok(Some(crate::store::StringView::Inline(value))) => {
                    Resp::Bulk(Bytes::copy_from_slice(value))
                }
                Ok(Some(crate::store::StringView::Bytes(value))) => Resp::Bulk(value),
                _ => Resp::Null,
            };
            values.push(reply);
        }
        return Ok(Resp::Array(values));
    }
    let mut hashes: Vec<(u64, usize)> = Vec::with_capacity(keys.len());
    let mut unique: Vec<usize> = Vec::with_capacity(keys.len());
    for key in keys {
        let (hash, shard_idx) = store.hash_and_index(key);
        hashes.push((hash, shard_idx));
        unique.push(shard_idx);
    }
    unique.sort_unstable();
    unique.dedup();
    let mut locked = store.lock_sorted_indexes(&unique);
    let mut values = Vec::with_capacity(keys.len());
    for (key, &(hash, shard_idx)) in keys.iter().zip(&hashes) {
        let slot = unique.binary_search(&shard_idx).expect("locked");
        let reply = match locked.shard_at(slot, key, hash).get_string_view(key, now) {
            Ok(Some(crate::store::StringView::Inline(value))) => {
                Resp::Bulk(Bytes::copy_from_slice(value))
            }
            Ok(Some(crate::store::StringView::Bytes(value))) => Resp::Bulk(value),
            _ => Resp::Null,
        };
        values.push(reply);
    }
    Ok(Resp::Array(values))
}

/// `DIGEST key`: the digest SET's IFDEQ and IFDNE compare with, or null for a
/// missing key.
fn digest_cmd(store: &Store, args: &[Bytes], now: u64) -> Reply {
    let [key] = args else {
        return Err(wrong_arity("digest"));
    };
    match store.lock(key).get(key, now) {
        None => Ok(Resp::Null),
        Some(ValueRef::String(value)) => Ok(Resp::Bulk(Bytes::copy_from_slice(&digest(value)))),
        Some(_) => Err(Resp::error(WRONG_TYPE)),
    }
}

/// Length of a [`digest`].
pub(crate) const DIGEST_LEN: usize = 16;

/// Redis's digest of a string value: its XXH3 64-bit hash (seed 0) as 16
/// lower-case hexadecimal digits.
pub(crate) fn digest(value: &[u8]) -> [u8; DIGEST_LEN] {
    const HEX: &[u8; 16] = b"0123456789abcdef";
    let hash = xxh3::hash64(value);
    let mut text = [0; DIGEST_LEN];
    for (i, digit) in text.iter_mut().enumerate() {
        *digit = HEX[(hash >> (60 - 4 * i) & 0xf) as usize];
    }
    text
}

/// `MSET key value [key value ...]`: all keys are set in one atomic step.
/// Like SET, it replaces values of any type and discards expiries.
fn mset(store: &Store, args: &[Bytes], now: u64) -> Reply {
    if args.is_empty() || !args.len().is_multiple_of(2) {
        return Err(wrong_arity("mset"));
    }
    let pairs = args.len() / 2;
    if pairs <= 16 {
        let mut hashes = [(0u64, 0usize); 16];
        let mut unique = [0usize; 16];
        for p in 0..pairs {
            let (hash, shard_idx) = store.hash_and_index(&args[p * 2]);
            hashes[p] = (hash, shard_idx);
            unique[p] = shard_idx;
        }
        let sorted = &mut unique[..pairs];
        sorted.sort_unstable();
        let mut u = 0usize;
        for i in 0..sorted.len() {
            if u == 0 || sorted[i] != sorted[u - 1] {
                sorted[u] = sorted[i];
                u += 1;
            }
        }
        let unique = &sorted[..u];
        let mut locked = store.lock_sorted_indexes(unique);
        // Walk pairs in exact left-to-right argument order so duplicate-key
        // overwrites and `CLIENT TRACKING` invalidations match Redis.
        for (p, &(hash, shard_idx)) in hashes[..pairs].iter().enumerate() {
            let slot = unique.binary_search(&shard_idx).expect("locked");
            let key = &args[p * 2];
            let val = &args[p * 2 + 1];
            let shard = locked.shard_at(slot, key, hash);
            if shard.is_blessed(key) {
                shard.settle_expired(key, now);
            }
            shard.set_string(key, val, None);
        }
        return Ok(Resp::ok());
    }
    let mut hashes: Vec<(u64, usize)> = Vec::with_capacity(pairs);
    let mut unique: Vec<usize> = Vec::with_capacity(pairs);
    for p in 0..pairs {
        let (hash, shard_idx) = store.hash_and_index(&args[p * 2]);
        hashes.push((hash, shard_idx));
        unique.push(shard_idx);
    }
    unique.sort_unstable();
    unique.dedup();
    let mut locked = store.lock_sorted_indexes(&unique);
    for (p, &(hash, shard_idx)) in hashes.iter().enumerate() {
        let slot = unique.binary_search(&shard_idx).expect("locked");
        let key = &args[p * 2];
        let val = &args[p * 2 + 1];
        let shard = locked.shard_at(slot, key, hash);
        if shard.is_blessed(key) {
            shard.settle_expired(key, now);
        }
        shard.set_string(key, val, None);
    }
    Ok(Resp::ok())
}

// -------------------------------------------------------------- key space

fn type_cmd(store: &Store, args: &[Bytes], now: u64) -> Reply {
    let [key] = args else {
        return Err(wrong_arity("type"));
    };
    let name = store.lock(key).get(key, now).map_or("none", |value| value.type_name());
    Ok(Resp::simple(name))
}

/// `RENAME key newkey`: moves the value and its expiry, replacing whatever
/// `newkey` held (value and expiry both).
fn rename(store: &Store, args: &[Bytes], now: u64) -> Reply {
    let [from, to] = args else {
        return Err(wrong_arity("rename"));
    };
    let mut locked = store.lock_many(&[from, to]);
    let Some(expires_at) = locked.shard(from).expiry(from, now) else {
        return Err(Resp::error("ERR no such key"));
    };
    if from == to {
        return Ok(Resp::ok());
    }
    let blessed = locked.shard(from).is_blessed(from);
    if let Some(value) = locked.shard(from).remove(from, now) {
        let dst = locked.shard(to);
        dst.settle_expired(to, now);
        dst.set(to, value, expires_at);
        dst.set_blessed_raw(to, blessed);
    }
    Ok(Resp::ok())
}

/// `RENAMENX key newkey`: `RENAME`, but only if `newkey` does not exist; 1 if
/// the key was renamed and 0 if it was not. A missing `key` is an error
/// whatever `newkey` is, and renaming a key to itself changes nothing: the
/// new name is taken.
fn renamenx(store: &Store, args: &[Bytes], now: u64) -> Reply {
    let [from, to] = args else {
        return Err(wrong_arity("renamenx"));
    };
    let mut locked = store.lock_many(&[from, to]);
    let Some(expires_at) = locked.shard(from).expiry(from, now) else {
        return Err(Resp::error("ERR no such key"));
    };
    if from == to || locked.shard(to).contains(to, now) {
        return Ok(Resp::Integer(0));
    }
    let blessed = locked.shard(from).is_blessed(from);
    if let Some(value) = locked.shard(from).remove(from, now) {
        let dst = locked.shard(to);
        dst.set(to, value, expires_at);
        dst.set_blessed_raw(to, blessed);
    }
    Ok(Resp::Integer(1))
}

/// `COPY source destination [DB index] [REPLACE]`: store a copy of the value
/// of `source`, with its expiry, under `destination`; 1 if it was copied and
/// 0 if it was not, because `source` is missing or because `destination`
/// exists and `REPLACE` was not given. `REPLACE` replaces the destination's
/// value and expiry both.
///
/// The options are read in order and may be repeated (the last `DB` wins,
/// but each is checked as it is read), and all of them before the keys are
/// compared or looked at. `DB` names the database to copy into, which is
/// the connection's own without it; a key may be copied to its own name in
/// another database, and not in its own.
///
/// The copy shares nothing a client can see with the original. (The elements
/// of a collection share their allocations until one side replaces them,
/// which is safe because a stored element is never changed in place.)
fn copy(store: &Store, args: &[Bytes], now: u64) -> Reply {
    let [source, destination, options @ ..] = args else {
        return Err(wrong_arity("copy"));
    };
    let mut replace = false;
    let mut db = store.index();
    let mut options = options.iter();
    while let Some(option) = options.next() {
        let option = c_str(option);
        if option.eq_ignore_ascii_case(b"REPLACE") {
            replace = true;
        } else if option.eq_ignore_ascii_case(b"DB") {
            db = database_index(options.next().ok_or_else(|| Resp::error(SYNTAX))?)?;
        } else {
            return Err(Resp::error(SYNTAX));
        }
    }
    if db == store.index() && source == destination {
        return Err(Resp::error(
            "ERR source and destination objects are the same",
        ));
    }
    // A key has the same shard in every database, so these are the locks
    // of both keys wherever the copy goes.
    let mut locked = store.lock_many(&[source, destination]);
    // (The one lookup of a COPY that is a read of the key: a hit or a miss.)
    let found = {
        let _counting = crate::store::count_lookups();
        locked.shard(source).expiry(source, now)
    };
    let Some(expires_at) = found else {
        return Ok(Resp::Integer(0));
    };
    // Looking the destination up also reclaims it if it has expired, which
    // is logged, so a replay finds it as free as this command did.
    if !replace && locked.shard_in(db, destination).contains(destination, now) {
        return Ok(Resp::Integer(0));
    }
    let blessed = locked.shard(source).is_blessed(source);
    let Some(value) = locked.shard(source).get(source, now) else {
        return Ok(Resp::Integer(0));
    };
    // In Redis a vector set is a module's value, and that module has no
    // way to copy one.
    if matches!(value, ValueRef::VectorSet(_)) {
        return Err(Resp::error("ERR not supported for this module key"));
    }
    let value = value.to_value();
    let dst = locked.shard_in(db, destination);
    if replace {
        dst.settle_expired(destination, now);
    }
    dst.set(destination, value, expires_at);
    dst.set_blessed_raw(destination, blessed);
    Ok(Resp::Integer(1))
}

/// `MOVE key db`: take the key, with its expiry, out of the connection's
/// database and put it in database `db`; 1 if it was moved, and 0 if it was
/// not, because the key is missing or because `db` already has a key of
/// that name. Moving a key to the database it is in is an error, whether
/// or not the key exists.
///
/// Both databases' halves of this are under the one lock of the key's
/// shard, which is the same in every database. To those who watch the key
/// or wait for it, it is deleted in one database and created in the other.
fn move_key(store: &Store, args: &[Bytes], now: u64) -> Reply {
    let [key, db] = args else {
        return Err(wrong_arity("move"));
    };
    let db = database_index(db)?;
    if db == store.index() {
        return Err(Resp::error(
            "ERR source and destination objects are the same",
        ));
    }
    let mut shard = store.lock(key);
    let Some(expires_at) = shard.expiry(key, now) else {
        return Ok(Resp::Integer(0));
    };
    // (This reclaims a key of that name that has expired there, which is
    // logged: a replay finds the place as free as this command did.)
    if shard.in_database(db, |shard| shard.contains(key, now)) {
        return Ok(Resp::Integer(0));
    }
    let blessed = shard.is_blessed(key);
    let Some(value) = shard.remove(key, now) else {
        return Ok(Resp::Integer(0));
    };
    shard.in_database(db, |shard| {
        shard.set(key, value, expires_at);
        shard.set_blessed_raw(key, blessed);
    });
    Ok(Resp::Integer(1))
}

/// `SWAPDB index1 index2`: exchange two databases, atomically. Every
/// connection that has one of them selected sees the other's keys from
/// then on; those watching a key or blocked on one stay with the database
/// they are in (see [`crate::store::Shard::swap_databases`]). Exchanging a
/// database with itself does nothing.
fn swapdb(store: &Store, args: &[Bytes], now: u64) -> Reply {
    let [first, second] = args else {
        return Err(wrong_arity("swapdb"));
    };
    // Unlike SELECT, a number that is no `int` is told only that it is no
    // database index.
    let index = |text: &Bytes, which: &str| {
        parse_i64(text)
            .and_then(|index| i32::try_from(index).ok())
            .ok_or_else(|| Resp::error(format!("ERR invalid {which} DB index")))
    };
    let (first, second) = (index(first, "first")?, index(second, "second")?);
    let in_range = |index: i32| u32::try_from(index).ok().filter(|&db| (db as usize) < DATABASES);
    let (Some(first), Some(second)) = (in_range(first), in_range(second)) else {
        return Err(Resp::error("ERR DB index is out of range"));
    };
    if first != second {
        store.swap_databases(first, second, now);
    }
    Ok(Resp::ok())
}

/// `RANDOMKEY`: a live key picked at random, or null if there is none.
///
/// Every live key is equally likely, as far as the store holds still: a shard
/// is drawn with the weight of its live keys, then a key within it uniformly.
/// The shards are locked one at a time, never together, first to count and
/// then to pick, so writers are not held up; if the key space changed in
/// between enough to leave the pick past the end, it is drawn again.
///
/// Counting a shard's live keys costs O(1), but reaching the picked one is a
/// walk over that shard's keys (the store has no way to jump to the n-th), so
/// this is O(shards + keys in one shard) where Redis is O(1).
fn randomkey(store: &Store, args: &[Bytes], now: u64) -> Reply {
    if !args.is_empty() {
        return Err(wrong_arity("randomkey"));
    }
    let shards = store.shard_count();
    let mut rng = rand::rng();
    for _ in 0..RANDOMKEY_ATTEMPTS {
        let total: usize = (0..shards)
            .map(|index| store.lock_shard(index).live_len(now))
            .sum();
        if total == 0 {
            return Ok(Resp::Null);
        }
        let mut pick = rng.random_range(0..total);
        for index in 0..shards {
            let shard = store.lock_shard(index);
            let live = shard.live_len(now);
            if pick < live {
                if let Some((key, _)) = shard.iter_live(now).nth(pick) {
                    return Ok(Resp::Bulk(Bytes::copy_from_slice(key)));
                }
                break;
            }
            pick -= live;
        }
    }
    // Keys came and went faster than they could be picked: any live key is
    // as good as another.
    for index in 0..shards {
        if let Some((key, _)) = store.lock_shard(index).iter_live(now).next() {
            return Ok(Resp::Bulk(Bytes::copy_from_slice(key)));
        }
    }
    Ok(Resp::Null)
}

/// How often `RANDOMKEY` draws again when the key space shrank under it.
const RANDOMKEY_ATTEMPTS: usize = 4;

/// `OBJECT ENCODING|REFCOUNT|IDLETIME|FREQ key` and `OBJECT HELP`: what Redis
/// tells about how it holds a key's value; null for a missing key.
///
/// * `ENCODING` is the name of the representation **Redis would use** for the
///   value, not a description of how it is stored here: see [`encoding`].
/// * `REFCOUNT` is 1: every value has exactly one owner.
/// * `IDLETIME` is 0: when a key was last read is not recorded (it would cost
///   a write on every read), so every key counts as just used.
/// * `FREQ` is the error Redis gives unless it runs with an LFU `maxmemory`
///   policy, which nothing here can select.
fn object(store: &Store, args: &[Bytes], now: u64) -> Reply {
    let [subcommand, rest @ ..] = args else {
        return Err(wrong_arity("object"));
    };
    let is = |name: &[u8]| subcommand.eq_ignore_ascii_case(name);
    if is(b"HELP") {
        if !rest.is_empty() {
            return Err(wrong_arity("object|help"));
        }
        return Ok(Resp::Array(OBJECT_HELP.iter().copied().map(Resp::simple).collect()));
    }
    let name = if is(b"ENCODING") {
        "object|encoding"
    } else if is(b"REFCOUNT") {
        "object|refcount"
    } else if is(b"IDLETIME") {
        "object|idletime"
    } else if is(b"FREQ") {
        "object|freq"
    } else {
        return Err(unknown_subcommand(b"OBJECT", subcommand));
    };
    let [key] = rest else {
        return Err(wrong_arity(name));
    };
    let mut shard = store.lock(key);
    let Some(value) = shard.get(key, now) else {
        return Ok(Resp::Null);
    };
    match name {
        "object|encoding" => Ok(Resp::bulk(encoding(key, value))),
        "object|refcount" => Ok(Resp::Integer(1)),
        "object|idletime" => Ok(Resp::Integer(0)),
        _ => Err(Resp::error(
            "ERR An LFU maxmemory policy is not selected, access frequency not tracked. Please \
             note that when switching between policies at runtime LRU and LFU data will take \
             some time to adjust.",
        )),
    }
}

/// What `OBJECT HELP` replies, line by line.
const OBJECT_HELP: [&str; 15] = [
    "OBJECT <subcommand> [<arg> [value] [opt] ...]. Subcommands are:",
    "ENCODING <key>",
    "    Return the kind of internal representation used in order to store the value",
    "    associated with a <key>.",
    "FREQ <key>",
    "    Return the access frequency index of the <key>. The returned integer is",
    "    proportional to the logarithm of the recent access frequency of the key.",
    "IDLETIME <key>",
    "    Return the idle time of the <key>, that is the approximated number of",
    "    seconds elapsed since the last access to the key.",
    "REFCOUNT <key>",
    "    Return the number of references of the value associated with the specified",
    "    <key>.",
    "HELP",
    "    Print this help.",
];

/// Redis's limits on its compact encodings, at their default settings (the
/// `CONFIG GET` names are given; nothing here can change them).
mod limits {
    /// A string is `embstr` while it and its key together are no longer than
    /// this: Redis 8 keeps the key and a short value in one allocation, and
    /// embeds the value only while that allocation stays in a small size
    /// class. The number is the reference build's (`redis:8.12.2`, Debian,
    /// jemalloc), where an expiry does not change it. It is a property of
    /// the allocator: a build on the system allocator of macOS embeds values
    /// of up to 44 bytes while key and value stay within 105.
    pub(super) const EMBSTR_KEY_AND_VALUE: usize = 41;
    /// `list-max-listpack-size -2`: a listpack of up to 8 kilobytes.
    pub(super) const LIST_LISTPACK_BYTES: usize = 8192;
    /// `hash-max-listpack-entries`
    pub(super) const HASH_LISTPACK_ENTRIES: usize = 512;
    /// `set-max-intset-entries`
    pub(super) const SET_INTSET_ENTRIES: usize = 512;
    /// `set-max-listpack-entries`
    pub(super) const SET_LISTPACK_ENTRIES: usize = 128;
    /// `zset-max-listpack-entries`
    pub(super) const ZSET_LISTPACK_ENTRIES: usize = 128;
    /// `hash-max-listpack-value`, `set-max-listpack-value` and
    /// `zset-max-listpack-value`: the longest element a listpack takes.
    pub(super) const LISTPACK_VALUE: usize = 64;
}

/// The encoding `OBJECT ENCODING` reports for `value` under `key`.
///
/// **The name says what Redis 8.12 would use for this value, not how it is
/// stored here.** Nothing here is a listpack, an intset or a quicklist; but
/// clients, tests and tools read this name and expect Redis's answer, so it
/// is worked out by putting the value to Redis's own rules, at Redis's
/// default limits (see [`limits`]):
///
/// * a string is `int` if it is a canonical 64-bit integer, `embstr` if it is
///   short enough to sit in one allocation with its key, and `raw` otherwise;
/// * a list is a `listpack` until a push would take the listpack holding it
///   past 8 kilobytes, and a `quicklist` from then on;
/// * a hash, a set or a sorted set is a `listpack` while it has few elements
///   and all of them are short; a set of nothing but integers is an `intset`
///   up to a larger size; beyond that they are a `hashtable`, a `hashtable`
///   and a `btree`.
///   A hash that is a `listpack` by this rule is a `listpackex` once one of
///   its fields has been given an expiry, and from then on (that much of a
///   hash's history is kept; see [`crate::value::Hash`]). So is a set once
///   one of its members has been given an expiry, whether it was a
///   `listpack` or an `intset` before; an `intset` too large for a listpack
///   becomes a `hashtable` then.
///
/// Redis's answer also depends on the value's history, which is not kept, so
/// in these cases the name here is the one a value built up afresh would have
/// and Redis's may differ:
///
/// * Redis never goes back to a compact encoding when a collection shrinks or
///   loses its long elements (a list does, but only below half the limit);
/// * a string that `APPEND` or `SETRANGE` wrote is `raw` however short, and
///   an integer that `INCRBYFLOAT` wrote is `embstr`;
/// * a list is measured as if every element had been pushed on its own at the
///   tail, which is exact for a list built that way (or at the head) and off
///   by a few elements near the 8 kilobyte limit for one built by pushes of
///   many elements, which Redis measures a push at a time; and a set created
///   by a `SADD` of very many arguments is sized by their number, duplicates
///   included.
fn encoding(key: &[u8], value: ValueRef<'_>) -> &'static str {
    use limits::*;
    let short = |element: &[u8]| element.len() <= LISTPACK_VALUE;
    match value {
        ValueRef::String(text) => {
            if parse_i64(text).is_some() {
                "int"
            } else if key.len() + text.len() <= EMBSTR_KEY_AND_VALUE {
                "embstr"
            } else {
                "raw"
            }
        }
        ValueRef::List(list) => {
            // Redis asks, before each push, whether the listpack as it is
            // (header and end marker, then the elements so far) and the new
            // element's own bytes would pass the limit together. The list is
            // put to that as if pushed one element at a time, stopping as
            // soon as the limit is passed: at most a few thousand are
            // measured.
            let mut bytes = 7;
            let fits = list.iter().all(|element| {
                let fits = bytes + element.len() <= LIST_LISTPACK_BYTES;
                bytes += listpack_entry_len(element);
                fits
            });
            if fits {
                "listpack"
            } else {
                "quicklist"
            }
        }
        ValueRef::Hash(hash) => {
            let packed = hash.is_small()
                || (hash.len() <= HASH_LISTPACK_ENTRIES
                    && hash.iter().all(|(field, value)| short(&field) && short(&value)));
            // A small hash that has held a field with an expiry stays
            // `listpackex` when the last expiry is gone.
            if hash.tracks_expiry() {
                if packed { "listpackex" } else { "hashtable" }
            } else {
                match (hash.template_encoding(), packed) {
                    (TemplateEncoding::Listpack, true) => "template-listpack",
                    (TemplateEncoding::Array, _) => "template-array",
                    (_, true) => "listpack",
                    (_, false) => "hashtable",
                }
            }
        }
        ValueRef::Set(set) => {
            if set.is_intset() {
                "intset"
            } else {
                let packed = set.is_small()
                    || (set.len() <= SET_LISTPACK_ENTRIES
                        && set.iter().all(|member| short(&member)));
                // A set that has held a member with an expiry is no intset any
                // more, and stays `listpackex` when the last expiry is gone.
                if set.tracks_expiry() {
                    if packed { "listpackex" } else { "hashtable" }
                } else if set.len() <= SET_INTSET_ENTRIES
                    && set.iter().all(|member| parse_i64(&member).is_some())
                {
                    "intset"
                } else if packed {
                    "listpack"
                } else {
                    "hashtable"
                }
            }
        }
        ValueRef::ZSet(zset) => {
            if zset.len() <= ZSET_LISTPACK_ENTRIES && zset.iter().all(|(member, _)| short(member))
            {
                "listpack"
            } else {
                "btree"
            }
        }
        ValueRef::Stream(_) => "stream",
        ValueRef::Array(_) => "sliced-array",
        ValueRef::VectorSet(_) => "raw",
        ValueRef::Json(_) => "raw",
    }
}

/// The bytes `element` takes in a Redis listpack: its encoding (an integer
/// in as few bytes as hold it, anything else as its length and its bytes),
/// followed by the length of that encoding again, for walking backwards.
fn listpack_entry_len(element: &[u8]) -> usize {
    let encoded = match parse_i64(element) {
        Some(0..=127) => 1,
        Some(-4096..=4095) => 2,
        Some(-32_768..=32_767) => 3,
        Some(-8_388_608..=8_388_607) => 4,
        Some(-2_147_483_648..=2_147_483_647) => 5,
        Some(_) => 9,
        None => {
            let header = match element.len() {
                0..=63 => 1,
                64..=4095 => 2,
                _ => 5,
            };
            header + element.len()
        }
    };
    let back = match encoded {
        0..=127 => 1,
        128..=16_382 => 2,
        16_383..=2_097_150 => 3,
        2_097_151..=268_435_454 => 4,
        _ => 5,
    };
    encoded + back
}

/// True if `key` matches `pattern` for KEYS and SCAN. Redis special-cases the
/// pattern `*` to mean "every key"; without that the empty key, which its
/// matcher only lets the empty pattern match, would be unreachable.
fn key_matches(pattern: &[u8], key: &[u8]) -> bool {
    pattern == b"*" || glob_match(pattern, key)
}

/// `KEYS pattern`: every live key matching the pattern, as one snapshot.
fn keys(store: &Store, args: &[Bytes], now: u64) -> Reply {
    let [pattern] = args else {
        return Err(wrong_arity("keys"));
    };
    let found = store.keys(now, |key, _| key_matches(pattern, key));
    Ok(Resp::bulk_array(found))
}

/// `SCAN cursor [MATCH pattern] [COUNT count] [TYPE type]`
///
/// The reply is `[next cursor, [key ...]]`; the walk is over when the next
/// cursor is `0`. COUNT (default 10) is how many keys one call examines, so
/// with MATCH or TYPE a call can return fewer keys, or none, before the end.
///
/// The cursor is produced and interpreted by [`Store::scan`], whose comment
/// describes the design. In short: every key has a fixed place in a total
/// order (shard index, then the high bits of the key's hash), the cursor is
/// the first place not yet visited, and each call returns the keys that come
/// next in that order. Because a key's place never depends on what other
/// keys exist, a key that is present for the whole walk is returned exactly
/// once however many keys are added or removed meanwhile, and the walk always
/// ends with cursor 0.
///
/// Weaknesses under concurrent modification, and otherwise:
/// - The walk is not a snapshot: a key created, deleted or expiring while it
///   is in progress may or may not be returned; one deleted and re-created,
///   or renamed, may be returned twice or missed.
/// - Each call reads the whole shard it resumes in (under that shard's lock)
///   to find the next keys in order, so a call costs O(keys in the shard)
///   whatever COUNT is, and a full walk of a large key space is far more
///   work than in Redis.
/// - Cursors do not survive a restart (the hash seed is per process); an old
///   cursor is accepted but resumes at an arbitrary place.
fn scan(store: &Store, args: &[Bytes], now: u64) -> Reply {
    let [cursor, options @ ..] = args else {
        return Err(wrong_arity("scan"));
    };
    let cursor = parse_cursor(cursor).ok_or_else(|| Resp::error("ERR invalid cursor"))?;
    let mut pattern: Option<&Bytes> = None;
    let mut count: usize = 10;
    let mut type_name: Option<Vec<u8>> = None;
    // A repeated option replaces the earlier one, as in Redis.
    for option in options.chunks(2) {
        let [option, value] = option else {
            return Err(Resp::error(SYNTAX));
        };
        match c_str(option).to_ascii_uppercase().as_slice() {
            b"MATCH" => pattern = Some(value),
            b"COUNT" => {
                let value = parse_i64(value).ok_or_else(|| Resp::error(NOT_INTEGER))?;
                if value < 1 {
                    return Err(Resp::error(SYNTAX));
                }
                count = usize::try_from(value).unwrap_or(usize::MAX);
            }
            // An unknown type name is not an error; it simply matches nothing.
            b"TYPE" => type_name = Some(c_str(value).to_ascii_lowercase()),
            _ => return Err(Resp::error(SYNTAX)),
        }
    }

    let (next, found) = store.scan(cursor, count, now, |key, value| {
        pattern.is_none_or(|pattern| key_matches(pattern, key))
            && type_name
                .as_deref()
                .is_none_or(|name| name == value.type_name().as_bytes())
    });
    Ok(Resp::Array(vec![
        Resp::bulk(next.to_string()),
        Resp::bulk_array(found),
    ]))
}

/// `BLESS SET|CLEAR key NO-EVICT`, `BLESS GET key`, and
/// `BLESS SCAN cursor NO-EVICT [COUNT count]`.
fn bless(store: &Store, args: &[Bytes], now: u64) -> Reply {
    let [subcommand, rest @ ..] = args else {
        return Err(wrong_arity("bless"));
    };
    let is = |name: &[u8]| subcommand.eq_ignore_ascii_case(name);
    if is(b"SET") || is(b"CLEAR") {
        let set = is(b"SET");
        let name = if set { "bless|set" } else { "bless|clear" };
        let [key, flag] = rest else {
            return Err(wrong_arity(name));
        };
        if !c_str(flag).eq_ignore_ascii_case(b"NO-EVICT") {
            return Err(Resp::error(SYNTAX));
        }
        let mut shard = store.lock(key);
        let Some(changed) = shard.set_blessed(key, set, now) else {
            return Err(Resp::error("ERR no such key"));
        };
        Ok(Resp::Integer(i64::from(changed)))
    } else if is(b"GET") {
        let [key] = rest else {
            return Err(wrong_arity("bless|get"));
        };
        let mut shard = store.lock(key);
        let Some(blessed) = shard.is_live_blessed(key, now) else {
            return Err(Resp::error("ERR no such key"));
        };
        let flags = if blessed {
            vec![Resp::Bulk(Bytes::from_static(b"NO-EVICT"))]
        } else {
            Vec::new()
        };
        Ok(Resp::Array(flags))
    } else if is(b"SCAN") {
        let [cursor, flag, options @ ..] = rest else {
            return Err(wrong_arity("bless|scan"));
        };
        let cursor = parse_cursor(cursor).ok_or_else(|| Resp::error("ERR invalid cursor"))?;
        if !c_str(flag).eq_ignore_ascii_case(b"NO-EVICT") {
            return Err(Resp::error(SYNTAX));
        }
        let mut count: usize = 10;
        for option in options.chunks(2) {
            let [option, value] = option else {
                return Err(Resp::error(SYNTAX));
            };
            if c_str(option).eq_ignore_ascii_case(b"COUNT") {
                let value = parse_i64(value).ok_or_else(|| Resp::error(NOT_INTEGER))?;
                if value < 1 {
                    return Err(Resp::error(
                        "ERR value is out of range, value must between 1 and 9223372036854775807",
                    ));
                }
                count = usize::try_from(value).unwrap_or(usize::MAX);
            } else {
                return Err(Resp::error(SYNTAX));
            }
        }
        let (next, found) = store.scan_blessed(cursor, count, now);
        Ok(Resp::Array(vec![
            Resp::bulk(next.to_string()),
            Resp::bulk_array(found),
        ]))
    } else {
        Err(unknown_subcommand(b"BLESS", subcommand))
    }
}

/// A SCAN cursor, read as Redis's `string2ull` reads it. The text is a C
/// string (it ends at the first NUL). A canonical integer (see [`parse_i64`])
/// must not be negative; anything else goes to `strtoull`, which skips
/// leading white space, takes an optional sign and then decimal digits up to
/// the end, refuses a magnitude above `u64::MAX`, and wraps a negative value
/// modulo 2^64. So `-1` is refused but `-01`, ` 7` and `+7` are accepted.
fn parse_cursor(text: &[u8]) -> Option<u64> {
    let text = c_str(text);
    if let Some(value) = parse_i64(text) {
        return u64::try_from(value).ok();
    }
    let start = text
        .iter()
        .position(|&b| !matches!(b, b' ' | b'\t' | b'\n' | 0x0b | 0x0c | b'\r'))?;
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

/// `FLUSHDB [ASYNC|SYNC]`, which removes every key of the connection's
/// database, and `FLUSHALL [ASYNC|SYNC]`, which removes every key of every
/// database (`all`). Clearing is always synchronous, so both modes do the
/// same thing.
fn flush(store: &Store, args: &[Bytes], all: bool) -> Reply {
    match args {
        [] => {}
        [mode]
            if c_str(mode).eq_ignore_ascii_case(b"ASYNC")
                || c_str(mode).eq_ignore_ascii_case(b"SYNC") => {}
        _ => return Err(Resp::error(SYNTAX)),
    }
    if all {
        store.clear_all();
    } else {
        store.clear();
    }
    // Whoever cached a key is told to drop every one: see `crate::tracking`.
    store.tracking().flushed();
    Ok(Resp::ok())
}

/// `UNLINK key [key ...]`: DEL. Redis documents it as freeing the values in
/// the background so that removing a big collection does not block the server;
/// nothing here frees anything later, so the keys go at once and a client
/// cannot tell the two apart.
fn unlink(store: &Store, args: &[Bytes], now: u64) -> Reply {
    if args.is_empty() {
        return Err(wrong_arity("unlink"));
    }
    let mut locked = store.lock_many(args);
    let removed = args
        .iter()
        .filter(|key| locked.shard(key).delete(key, now))
        .count();
    Ok(Resp::Integer(removed as i64))
}

/// `TOUCH key [key ...]`: how many of the keys exist, duplicates counted, the
/// way EXISTS counts them. Redis also resets each key's idle time, which
/// matters only to its eviction and LRU bookkeeping; nothing here evicts, so
/// the count is all TOUCH does.
fn touch(store: &Store, args: &[Bytes], now: u64) -> Reply {
    if args.is_empty() {
        return Err(wrong_arity("touch"));
    }
    let mut locked = store.lock_many(args);
    let found = args
        .iter()
        .filter(|key| locked.shard(key).contains(key, now))
        .count();
    Ok(Resp::Integer(found as i64))
}

// ----------------------------------------------------------------- expiry

/// `EXPIREAT key unix-seconds [NX|XX|GT|LT]` and
/// `PEXPIREAT key unix-milliseconds [...]`: EXPIRE and PEXPIRE with an
/// absolute deadline, `scale` being 1000 or 1. A deadline already reached
/// deletes the key, exactly as a relative time of 0 does.
fn expireat(name: &str, store: &Store, args: &[Bytes], scale: i64, now: u64) -> Reply {
    let [key, when, options @ ..] = args else {
        return Err(wrong_arity(name));
    };
    let (mut nx, mut xx, mut gt, mut lt) = (false, false, false, false);
    for option in options {
        match c_str(option).to_ascii_uppercase().as_slice() {
            b"NX" => nx = true,
            b"XX" => xx = true,
            b"GT" => gt = true,
            b"LT" => lt = true,
            _ => {
                let mut message = b"ERR Unsupported option ".to_vec();
                message.extend_from_slice(c_str(option));
                return Err(error_from_bytes(&message));
            }
        }
    }
    if nx && (xx || gt || lt) {
        return Err(Resp::error(
            "ERR NX and XX, GT or LT options at the same time are not compatible",
        ));
    }
    if gt && lt {
        return Err(Resp::error(
            "ERR GT and LT options at the same time are not compatible",
        ));
    }
    let when = parse_i64(when).ok_or_else(|| Resp::error(NOT_INTEGER))?;
    // Redis refuses a time whose conversion to milliseconds overflows before
    // it looks the key up.
    let deadline = when.checked_mul(scale).ok_or_else(|| invalid_expire(name))?;

    let mut shard = store.lock(key);
    let Some(current) = shard.expiry(key, now) else {
        return Ok(Resp::Integer(0));
    };
    // A key with no expiry counts as living for ever, so GT never applies to
    // it and LT always does.
    let blocked = match current {
        None => xx || gt,
        Some(current) => {
            let current = i64::try_from(current).unwrap_or(i64::MAX);
            nx || (gt && deadline <= current) || (lt && deadline >= current)
        }
    };
    if blocked {
        return Ok(Resp::Integer(0));
    }
    match u64::try_from(deadline) {
        Ok(at) if at > now => {
            shard.set_expiry(key, Some(at), now);
        }
        _ => {
            shard.remove(key, now);
        }
    }
    Ok(Resp::Integer(1))
}

/// `EXPIRETIME key` and `PEXPIRETIME key`: the deadline of the key's expiry in
/// seconds or milliseconds, -2 for a missing key and -1 for a key with no
/// expiry. Seconds are rounded to the nearest one, as TTL rounds them.
fn expiretime(name: &str, store: &Store, args: &[Bytes], scale: u64, now: u64) -> Reply {
    let [key] = args else {
        return Err(wrong_arity(name));
    };
    let deadline = match store.lock(key).expiry(key, now) {
        None => -2,
        Some(None) => -1,
        Some(Some(at)) => ((at + scale / 2) / scale) as i64,
    };
    Ok(Resp::Integer(deadline))
}

// ----------------------------------------------------------------- server

/// `SELECT index` as an engine with no connection behind it can answer it:
/// the index is checked and nothing is selected, since the database a
/// command runs in belongs to its connection. The server answers `SELECT`
/// itself (see [`crate::server`]).
fn select(args: &[Bytes]) -> Reply {
    let [index] = args else {
        return Err(wrong_arity("select"));
    };
    database_index(index)?;
    Ok(Resp::ok())
}

/// The database `index` names (`SELECT`, `MOVE`, `COPY ... DB`). A number
/// that names none is refused as Redis refuses it, and so is text that is
/// not a number, or not one an `int` holds.
pub(crate) fn database_index(index: &[u8]) -> Result<u32, Resp> {
    match parse_i64(index) {
        Some(index) if i32::try_from(index).is_err() => Err(Resp::error(
            "ERR value is out of range, value must between -2147483648 and 2147483647",
        )),
        Some(index) => u32::try_from(index)
            .ok()
            .filter(|&db| (db as usize) < DATABASES)
            .ok_or_else(|| Resp::error("ERR DB index is out of range")),
        None => Err(Resp::error("ERR value is not an integer or out of range")),
    }
}

/// `CLIENT SETNAME|GETNAME|SETINFO|ID` answered without connection state.
///
/// The server answers CLIENT itself, from the state it keeps for each
/// connection (see [`crate::server`]), because that is the only place a name
/// can be remembered. This is what an engine asked directly — with no
/// connection behind the command — can answer: names and library info are
/// validated and then dropped, GETNAME is always null, and every caller gets
/// the same id.
fn client(args: &[Bytes]) -> Reply {
    let [subcommand, rest @ ..] = args else {
        return Err(wrong_arity("client"));
    };
    match (subcommand.to_ascii_uppercase().as_slice(), rest) {
        (b"SETNAME", [name]) => {
            if !is_plain_token(c_str(name)) {
                return Err(token_error(b"Client names"));
            }
            Ok(Resp::ok())
        }
        (b"SETNAME", _) => Err(wrong_arity("client|setname")),
        (b"GETNAME", []) => Ok(Resp::Null),
        (b"GETNAME", _) => Err(wrong_arity("client|getname")),
        (b"SETINFO", [attribute, value]) => {
            let attribute = c_str(attribute);
            if !is_library_attribute(attribute) {
                return Err(attribute_error(attribute));
            }
            if !is_plain_token(c_str(value)) {
                return Err(token_error(attribute));
            }
            Ok(Resp::ok())
        }
        (b"SETINFO", _) => Err(wrong_arity("client|setinfo")),
        (b"ID", []) => Ok(Resp::Integer(1)),
        (b"ID", _) => Err(wrong_arity("client|id")),
        _ => Err(unknown_client_subcommand(subcommand)),
    }
}

/// Redis's rule for client names and library info: printable ASCII with no
/// spaces. The empty string is allowed (it clears the name).
pub(crate) fn is_plain_token(text: &[u8]) -> bool {
    text.iter().all(|byte| (b'!'..=b'~').contains(byte))
}

/// True for the two attributes CLIENT SETINFO knows.
pub(crate) fn is_library_attribute(attribute: &[u8]) -> bool {
    attribute.eq_ignore_ascii_case(b"lib-name") || attribute.eq_ignore_ascii_case(b"lib-ver")
}

/// The error for a value that is not a valid client name or library string
/// (see [`is_plain_token`]). `label` is what Redis calls the value: `Client
/// names`, or the SETINFO attribute as the client spelled it.
pub(crate) fn token_error(label: &[u8]) -> Resp {
    let message = [
        b"ERR ",
        label,
        b" cannot contain spaces, newlines or special characters.",
    ]
    .concat();
    error_from_bytes(&message)
}

/// The error for a CLIENT SETINFO attribute this server does not know.
pub(crate) fn attribute_error(attribute: &[u8]) -> Resp {
    let message = [b"ERR Unrecognized option '", attribute, b"'"].concat();
    error_from_bytes(&message)
}

/// The error for a CLIENT subcommand this server does not have.
pub(crate) fn unknown_client_subcommand(subcommand: &[u8]) -> Resp {
    unknown_subcommand(b"CLIENT", subcommand)
}

/// The error for a subcommand that `command` (in capitals) does not have.
/// Redis prints at most 128 bytes of the name, as a C string.
fn unknown_subcommand(command: &[u8], subcommand: &[u8]) -> Resp {
    let name = c_str(subcommand);
    let name = &name[..name.len().min(128)];
    let message =
        [b"ERR unknown subcommand '", name, b"'. Try ", command, b" HELP."].concat();
    error_from_bytes(&message)
}

// ------------------------------------------------------------------- glob

/// Glob matching with Redis's rules (`stringmatchlen` in Redis's `util.c`),
/// on raw bytes and case-sensitive:
///
/// - `*` matches any run of bytes, `?` any single byte;
/// - `[abc]` matches one byte from the set, `[a-z]` one from a range (given
///   in either order), `[^a]` one byte not in the set;
/// - `\x` matches `x` literally, inside or outside brackets.
///
/// Redis's quirks are reproduced, since clients can observe them: a class
/// with no closing `]` runs to the end of the pattern, `[]` matches nothing
/// and `[^]` any byte, a `\` that ends the pattern is a literal backslash,
/// and the empty key matches only the empty pattern (not even `*`; KEYS and
/// SCAN special-case that pattern, see [`key_matches`]).
///
/// Every pattern element other than `*` consumes exactly one byte, so it is
/// enough to remember the most recent `*`: when a later element fails, that
/// star takes one more byte and matching resumes after it. Earlier stars
/// never need revisiting, which bounds the work by
/// O(pattern length × text length) with no recursion; a pattern such as
/// `a*a*a*a*b` cannot blow up.
pub(crate) fn glob_match(pattern: &[u8], text: &[u8]) -> bool {
    if text.is_empty() {
        return pattern.is_empty();
    }
    let mut p = 0; // next pattern byte
    let mut t = 0; // next text byte
    // (pattern index just after the latest `*`, text index it currently
    // matches up to)
    let mut star: Option<(usize, usize)> = None;
    while t < text.len() {
        if pattern.get(p) == Some(&b'*') {
            while pattern.get(p) == Some(&b'*') {
                p += 1;
            }
            if p == pattern.len() {
                return true;
            }
            star = Some((p, t));
            continue;
        }
        if p < pattern.len() {
            let (matched, next) = match_one(pattern, p, text[t]);
            if matched {
                p = next;
                t += 1;
                continue;
            }
        }
        // Mismatch (or pattern used up with text left over): let the latest
        // star swallow one more byte, if there is one.
        match star {
            Some((after_star, matched_to)) => {
                p = after_star;
                t = matched_to + 1;
                star = Some((after_star, t));
            }
            None => return false,
        }
    }
    // The text is used up; only stars may remain.
    pattern[p..].iter().all(|&byte| byte == b'*')
}

/// Match `byte` against the single pattern element (not `*`) that starts at
/// `pattern[at]`. Returns whether it matched and the index of the element
/// that follows.
fn match_one(pattern: &[u8], at: usize, byte: u8) -> (bool, usize) {
    match pattern[at] {
        b'?' => (true, at + 1),
        b'\\' if at + 1 < pattern.len() => (pattern[at + 1] == byte, at + 2),
        b'[' => match_class(pattern, at + 1, byte),
        literal => (literal == byte, at + 1),
    }
}

/// Match `byte` against the bracket expression whose contents start at
/// `pattern[i]` (just after the `[`). Returns whether it matched and the
/// index just after the closing `]`, or the pattern's length if the class is
/// never closed.
fn match_class(pattern: &[u8], mut i: usize, byte: u8) -> (bool, usize) {
    let negated = pattern.get(i) == Some(&b'^');
    if negated {
        i += 1;
    }
    let mut matched = false;
    let end = loop {
        match &pattern[i..] {
            [] => break i,
            [b'\\', escaped, ..] => {
                matched |= *escaped == byte;
                i += 2;
            }
            [b']', ..] => break i + 1,
            [low, b'-', high, ..] => {
                let (low, high) = if low <= high { (*low, *high) } else { (*high, *low) };
                matched |= (low..=high).contains(&byte);
                i += 3;
            }
            [literal, ..] => {
                matched |= *literal == byte;
                i += 1;
            }
        }
    };
    (matched != negated, end)
}

// ------------------------------------------------------------------- xxh3

/// XXH3, 64-bit variant, seed 0 and the default secret: the hash Redis's
/// DIGEST uses (`XXH3_64bits` in xxHash 0.8). A plain scalar port of the
/// reference implementation.
mod xxh3 {
    const SECRET: [u8; 192] = [
        0xb8, 0xfe, 0x6c, 0x39, 0x23, 0xa4, 0x4b, 0xbe, 0x7c, 0x01, 0x81, 0x2c, 0xf7, 0x21, 0xad, 0x1c,
        0xde, 0xd4, 0x6d, 0xe9, 0x83, 0x90, 0x97, 0xdb, 0x72, 0x40, 0xa4, 0xa4, 0xb7, 0xb3, 0x67, 0x1f,
        0xcb, 0x79, 0xe6, 0x4e, 0xcc, 0xc0, 0xe5, 0x78, 0x82, 0x5a, 0xd0, 0x7d, 0xcc, 0xff, 0x72, 0x21,
        0xb8, 0x08, 0x46, 0x74, 0xf7, 0x43, 0x24, 0x8e, 0xe0, 0x35, 0x90, 0xe6, 0x81, 0x3a, 0x26, 0x4c,
        0x3c, 0x28, 0x52, 0xbb, 0x91, 0xc3, 0x00, 0xcb, 0x88, 0xd0, 0x65, 0x8b, 0x1b, 0x53, 0x2e, 0xa3,
        0x71, 0x64, 0x48, 0x97, 0xa2, 0x0d, 0xf9, 0x4e, 0x38, 0x19, 0xef, 0x46, 0xa9, 0xde, 0xac, 0xd8,
        0xa8, 0xfa, 0x76, 0x3f, 0xe3, 0x9c, 0x34, 0x3f, 0xf9, 0xdc, 0xbb, 0xc7, 0xc7, 0x0b, 0x4f, 0x1d,
        0x8a, 0x51, 0xe0, 0x4b, 0xcd, 0xb4, 0x59, 0x31, 0xc8, 0x9f, 0x7e, 0xc9, 0xd9, 0x78, 0x73, 0x64,
        0xea, 0xc5, 0xac, 0x83, 0x34, 0xd3, 0xeb, 0xc3, 0xc5, 0x81, 0xa0, 0xff, 0xfa, 0x13, 0x63, 0xeb,
        0x17, 0x0d, 0xdd, 0x51, 0xb7, 0xf0, 0xda, 0x49, 0xd3, 0x16, 0x55, 0x26, 0x29, 0xd4, 0x68, 0x9e,
        0x2b, 0x16, 0xbe, 0x58, 0x7d, 0x47, 0xa1, 0xfc, 0x8f, 0xf8, 0xb8, 0xd1, 0x7a, 0xd0, 0x31, 0xce,
        0x45, 0xcb, 0x3a, 0x8f, 0x95, 0x16, 0x04, 0x28, 0xaf, 0xd7, 0xfb, 0xca, 0xbb, 0x4b, 0x40, 0x7e,
    ];

    const PRIME32_1: u64 = 0x9E37_79B1;
    const PRIME32_2: u64 = 0x85EB_CA77;
    const PRIME32_3: u64 = 0xC2B2_AE3D;
    const PRIME64_1: u64 = 0x9E37_79B1_85EB_CA87;
    const PRIME64_2: u64 = 0xC2B2_AE3D_27D4_EB4F;
    const PRIME64_3: u64 = 0x1656_67B1_9E37_79F9;
    const PRIME64_4: u64 = 0x85EB_CA77_C2B2_AE63;
    const PRIME64_5: u64 = 0x27D4_EB2F_1656_67C5;
    const PRIME_MX1: u64 = 0x1656_6791_9E37_79F9;
    const PRIME_MX2: u64 = 0x9FB2_1C65_1E98_DF25;

    /// Where the 129..=240 byte case reads the secret for its last 16 bytes
    /// (`XXH3_SECRET_SIZE_MIN - XXH3_MIDSIZE_LASTOFFSET`).
    const MIDSIZE_LAST_SECRET: usize = 136 - 17;
    const STRIPE_LEN: usize = 64;
    const SECRET_CONSUME_RATE: usize = 8;
    const STRIPES_PER_BLOCK: usize = (SECRET.len() - STRIPE_LEN) / SECRET_CONSUME_RATE;
    const BLOCK_LEN: usize = STRIPE_LEN * STRIPES_PER_BLOCK;

    fn read32(bytes: &[u8], at: usize) -> u64 {
        u64::from(u32::from_le_bytes(bytes[at..at + 4].try_into().unwrap()))
    }

    fn read64(bytes: &[u8], at: usize) -> u64 {
        u64::from_le_bytes(bytes[at..at + 8].try_into().unwrap())
    }

    /// The 128-bit product of `a` and `b`, folded to 64 bits.
    fn mul128_fold64(a: u64, b: u64) -> u64 {
        let product = u128::from(a) * u128::from(b);
        (product as u64) ^ ((product >> 64) as u64)
    }

    fn xxh64_avalanche(mut h: u64) -> u64 {
        h ^= h >> 33;
        h = h.wrapping_mul(PRIME64_2);
        h ^= h >> 29;
        h = h.wrapping_mul(PRIME64_3);
        h ^ (h >> 32)
    }

    fn avalanche(mut h: u64) -> u64 {
        h ^= h >> 37;
        h = h.wrapping_mul(PRIME_MX1);
        h ^ (h >> 32)
    }

    fn rrmxmx(mut h: u64, len: u64) -> u64 {
        h ^= h.rotate_left(49) ^ h.rotate_left(24);
        h = h.wrapping_mul(PRIME_MX2);
        h ^= (h >> 35).wrapping_add(len);
        h = h.wrapping_mul(PRIME_MX2);
        h ^ (h >> 28)
    }

    fn mix16(input: &[u8], at: usize, secret_at: usize) -> u64 {
        mul128_fold64(
            read64(input, at) ^ read64(&SECRET, secret_at),
            read64(input, at + 8) ^ read64(&SECRET, secret_at + 8),
        )
    }

    pub fn hash64(input: &[u8]) -> u64 {
        let len = input.len();
        let len64 = len as u64;
        match len {
            0 => xxh64_avalanche(read64(&SECRET, 56) ^ read64(&SECRET, 64)),
            1..=3 => {
                let combined = (u64::from(input[0]) << 16)
                    | (u64::from(input[len >> 1]) << 24)
                    | u64::from(input[len - 1])
                    | (len64 << 8);
                let flip = read32(&SECRET, 0) ^ read32(&SECRET, 4);
                xxh64_avalanche(combined ^ flip)
            }
            4..=8 => {
                let flip = read64(&SECRET, 8) ^ read64(&SECRET, 16);
                let joined = read32(input, len - 4).wrapping_add(read32(input, 0) << 32);
                rrmxmx(joined ^ flip, len64)
            }
            9..=16 => {
                let flip1 = read64(&SECRET, 24) ^ read64(&SECRET, 32);
                let flip2 = read64(&SECRET, 40) ^ read64(&SECRET, 48);
                let lo = read64(input, 0) ^ flip1;
                let hi = read64(input, len - 8) ^ flip2;
                let acc = len64
                    .wrapping_add(lo.swap_bytes())
                    .wrapping_add(hi)
                    .wrapping_add(mul128_fold64(lo, hi));
                avalanche(acc)
            }
            17..=128 => {
                let mut acc = len64.wrapping_mul(PRIME64_1);
                let rounds = (len - 1) / 32;
                for i in (0..=rounds).rev() {
                    acc = acc
                        .wrapping_add(mix16(input, 16 * i, 32 * i))
                        .wrapping_add(mix16(input, len - 16 * (i + 1), 32 * i + 16));
                }
                avalanche(acc)
            }
            129..=240 => {
                let mut acc = len64.wrapping_mul(PRIME64_1);
                for i in 0..8 {
                    acc = acc.wrapping_add(mix16(input, 16 * i, 16 * i));
                }
                acc = avalanche(acc);
                for i in 8..len / 16 {
                    acc = acc.wrapping_add(mix16(input, 16 * i, 16 * (i - 8) + 3));
                }
                acc = acc.wrapping_add(mix16(input, len - 16, MIDSIZE_LAST_SECRET));
                avalanche(acc)
            }
            _ => hash_long(input),
        }
    }

    fn accumulate_stripe(acc: &mut [u64; 8], input: &[u8], at: usize, secret_at: usize) {
        for i in 0..8 {
            let value = read64(input, at + 8 * i);
            let key = value ^ read64(&SECRET, secret_at + 8 * i);
            acc[i ^ 1] = acc[i ^ 1].wrapping_add(value);
            acc[i] = acc[i].wrapping_add((key & 0xFFFF_FFFF).wrapping_mul(key >> 32));
        }
    }

    fn scramble(acc: &mut [u64; 8]) {
        let secret_at = SECRET.len() - STRIPE_LEN;
        for (i, lane) in acc.iter_mut().enumerate() {
            let mut value = *lane;
            value ^= value >> 47;
            value ^= read64(&SECRET, secret_at + 8 * i);
            *lane = value.wrapping_mul(PRIME32_1);
        }
    }

    fn hash_long(input: &[u8]) -> u64 {
        let len = input.len();
        let mut acc = [
            PRIME32_3, PRIME64_1, PRIME64_2, PRIME64_3, PRIME64_4, PRIME32_2, PRIME64_5, PRIME32_1,
        ];
        let blocks = (len - 1) / BLOCK_LEN;
        for block in 0..blocks {
            for stripe in 0..STRIPES_PER_BLOCK {
                let at = block * BLOCK_LEN + stripe * STRIPE_LEN;
                accumulate_stripe(&mut acc, input, at, stripe * SECRET_CONSUME_RATE);
            }
            scramble(&mut acc);
        }
        let stripes = ((len - 1) - blocks * BLOCK_LEN) / STRIPE_LEN;
        for stripe in 0..stripes {
            let at = blocks * BLOCK_LEN + stripe * STRIPE_LEN;
            accumulate_stripe(&mut acc, input, at, stripe * SECRET_CONSUME_RATE);
        }
        // The last stripe, which may overlap the previous one.
        accumulate_stripe(&mut acc, input, len - STRIPE_LEN, SECRET.len() - STRIPE_LEN - 7);

        let mut result = (len as u64).wrapping_mul(PRIME64_1);
        for i in 0..4 {
            result = result.wrapping_add(mul128_fold64(
                acc[2 * i] ^ read64(&SECRET, 11 + 16 * i),
                acc[2 * i + 1] ^ read64(&SECRET, 11 + 16 * i + 8),
            ));
        }
        avalanche(result)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::commands::testutil::{bulk, bulks, engine, is_error, run, run_at, NOW};
    use crate::engine::Engine;

    fn m(pattern: &str, text: &str) -> bool {
        glob_match(pattern.as_bytes(), text.as_bytes())
    }

    /// The keys of an array-of-bulks reply, sorted.
    fn sorted(reply: Resp) -> Vec<String> {
        let Resp::Array(items) = reply else {
            panic!("not an array: {reply:?}");
        };
        let mut keys: Vec<String> = items
            .into_iter()
            .map(|item| match item {
                Resp::Bulk(key) => String::from_utf8(key.to_vec()).unwrap(),
                other => panic!("not a bulk: {other:?}"),
            })
            .collect();
        keys.sort();
        keys
    }

    fn strings(items: &[&str]) -> Vec<String> {
        let mut items: Vec<String> = items.iter().map(|item| item.to_string()).collect();
        items.sort();
        items
    }

    /// Split a SCAN reply into its cursor and keys.
    fn scan_reply(reply: Resp) -> (String, Vec<String>) {
        let Resp::Array(mut parts) = reply else {
            panic!("not an array: {reply:?}");
        };
        assert_eq!(parts.len(), 2);
        let keys = sorted(parts.pop().unwrap());
        let Some(Resp::Bulk(cursor)) = parts.pop() else {
            panic!("cursor is not a bulk string");
        };
        (String::from_utf8(cursor.to_vec()).unwrap(), keys)
    }

    /// Run `SCAN <cursor> <options>` until the cursor returns to 0; every
    /// key returned, duplicates included, sorted.
    fn scan_all(e: &Engine, now: u64, options: &str) -> Vec<String> {
        let mut seen = Vec::new();
        let mut cursor = "0".to_string();
        for _ in 0..100_000 {
            let (next, keys) = scan_reply(run_at(e, now, &format!("SCAN {cursor} {options}")));
            seen.extend(keys);
            if next == "0" {
                seen.sort();
                return seen;
            }
            cursor = next;
        }
        panic!("SCAN did not finish");
    }

    // ------------------------------------------------------------ glob

    #[test]
    fn glob_literals_and_question_mark() {
        assert!(m("abc", "abc"));
        assert!(!m("abc", "abd"));
        assert!(!m("abc", "ab"));
        assert!(!m("ab", "abc"));
        assert!(!m("abc", "ABC"));
        assert!(m("a?c", "abc"));
        assert!(m("???", "abc"));
        assert!(!m("??", "abc"));
        assert!(!m("????", "abc"));
        assert!(m("?", "*"));
    }

    #[test]
    fn glob_star() {
        assert!(m("*", "anything"));
        assert!(m("a*", "a"));
        assert!(m("a*", "abc"));
        assert!(m("a**", "a"));
        assert!(m("*a", "a"));
        assert!(m("*a", "bba"));
        assert!(!m("*a", "ab"));
        assert!(m("*?", "a"));
        assert!(!m("a*?", "a"));
        assert!(m("a*?", "ab"));
        assert!(m("***a***", "a"));
        assert!(m("a*b*c", "aXXbYYc"));
        assert!(m("a*b*c", "abc"));
        assert!(!m("a*b*c", "acb"));
        assert!(m("*b*", "abc"));
        assert!(m("h*llo", "heeeello"));
        assert!(m("user:*:name", "user:42:name"));
        assert!(!m("user:*:name", "user:42:age"));
        // The star must be able to give back what it took.
        assert!(m("*ab", "aab"));
        assert!(m("*aab", "aaab"));
        assert!(m("a*ab*abc", "aXabYababc"));
        assert!(m("*.txt", "a.txt.txt"));
        assert!(m("*[0-9]", "abc5"));
        assert!(!m("*[0-9]", "abc"));
    }

    #[test]
    fn glob_empty_text_matches_only_the_empty_pattern() {
        // Checked against Redis: KEYS '**' does not return the empty key.
        assert!(m("", ""));
        assert!(!m("*", ""));
        assert!(!m("**", ""));
        assert!(!m("?", ""));
        assert!(!m("a", ""));
        assert!(!m("", "a"));
        // KEYS and SCAN special-case the pattern `*`.
        assert!(key_matches(b"*", b""));
        assert!(!key_matches(b"**", b""));
    }

    #[test]
    fn glob_classes() {
        assert!(m("[abc]", "b"));
        assert!(!m("[abc]", "d"));
        assert!(!m("[abc]", "ab"));
        assert!(m("h[ae]llo", "hello"));
        assert!(m("h[ae]llo", "hallo"));
        assert!(!m("h[ae]llo", "hillo"));
        assert!(m("[a-c]x", "bx"));
        assert!(!m("[a-c]x", "dx"));
        assert!(m("[a-cx-z]", "y"));
        assert!(m("[0-9][0-9]", "42"));
        assert!(m("[^abc]", "d"));
        assert!(!m("[^abc]", "a"));
        assert!(m("h[^e]llo", "hallo"));
        assert!(!m("h[^e]llo", "hello"));
        assert!(m("[^a-c]", "d"));
        assert!(!m("[^a-c]", "b"));
        // `!` does not negate in Redis.
        assert!(m("[!a]", "!"));
        assert!(m("[!a]", "a"));
        assert!(!m("[!a]", "b"));
        // `*` and `?` are ordinary inside a class.
        assert!(m("[*?]", "*"));
        assert!(m("[*?]", "?"));
        assert!(!m("[*?]", "a"));
    }

    #[test]
    fn glob_escapes() {
        assert!(m(r"\*", "*"));
        assert!(!m(r"\*", "a"));
        assert!(m(r"\?", "?"));
        assert!(!m(r"\?", "a"));
        assert!(m(r"\[a]", "[a]"));
        assert!(!m(r"\[a]", "a"));
        assert!(m(r"a\\b", r"a\b"));
        assert!(m(r"\a", "a"));
        assert!(m(r"a\*b", "a*b"));
        assert!(!m(r"a\*b", "aXb"));
        assert!(m(r"[\]]", "]"));
        assert!(m(r"[a\-c]", "-"));
        assert!(!m(r"[a\-c]", "b"));
        // A backslash that ends the pattern is a literal backslash.
        assert!(m(r"\", r"\"));
        assert!(m(r"a\", r"a\"));
        assert!(!m(r"a\", "a"));
    }

    #[test]
    fn glob_works_on_raw_bytes() {
        assert!(glob_match(b"\xff*", b"\xff\x00\xfe"));
        assert!(glob_match(b"?", b"\xff"));
        assert!(glob_match(b"a?b", b"a\x00b"));
        assert!(glob_match(b"[\x00-\x1f]", b"\n"));
        assert!(glob_match(b"[\x80-\xff]", b"\xc3"));
        assert!(!glob_match(b"[\x80-\xff]", b"a"));
        // One `?` is one byte, not one UTF-8 character.
        assert!(!glob_match(b"?", "é".as_bytes()));
        assert!(glob_match(b"??", "é".as_bytes()));
    }

    /// Patterns, including malformed ones, run against the same keys on a
    /// real Redis 8 with `KEYS`; the expected results are its answers.
    #[test]
    fn glob_agrees_with_redis_on_odd_patterns() {
        let keys = [
            "a]", "[x", r"a\b", "ab", "-", "c", "]", "a", "^", "!", "b", r"\", "a[", "[",
        ];
        let singles = ["-", "c", "]", "a", "^", "!", "b", r"\", "["];
        let without = |dropped: &str| -> Vec<&str> {
            singles.iter().copied().filter(|key| *key != dropped).collect()
        };
        let cases: Vec<(&str, Vec<&str>)> = vec![
            ("[", vec![]),
            ("a[", vec![]),
            ("[a", vec!["a"]),
            ("[]", vec![]),
            ("[^]", singles.to_vec()),
            ("a[]]", vec![]),
            ("[z-a]", vec!["a", "b", "c"]),
            ("[a-]", vec!["^", "a", "]"]),
            ("[a-", vec!["a", "-"]),
            (r"\", vec![r"\"]),
            (r"a\", vec![]),
            (r"[\]]", vec!["]"]),
            ("[x", vec![]),
            ("[[]x", vec!["[x"]),
            (r"a[\", vec![]),
            ("[^", singles.to_vec()),
            ("[^a", without("a")),
            ("[!a]", vec!["!", "a"]),
            ("[--c]", without("!")),
            (r"[a\-c]", vec!["a", "-", "c"]),
            ("**", keys.to_vec()),
            (r"a\\b", vec![r"a\b"]),
            ("[]a]", vec![]),
            ("[]-a]", vec![]),
            ("[^]a]", vec![]),
            ("?[", vec![]),
            ("a[b", vec!["ab"]),
            (r"a[b\", vec!["ab"]),
            (r"[a-\c]", vec!["^", r"\", "a", "c", "]"]),
            (r"[\a-c]", vec!["a", "-", "c"]),
            ("", vec![]),
            ("[^^]", without("^")),
            ("[a^]", vec!["^", "a"]),
        ];
        for (pattern, expected) in cases {
            let mut matched: Vec<&str> = keys.iter().copied().filter(|key| m(pattern, key)).collect();
            matched.sort();
            let mut expected = expected;
            expected.sort();
            assert_eq!(matched, expected, "pattern {pattern:?}");
        }
    }

    #[test]
    fn glob_does_not_take_exponential_time() {
        let started = std::time::Instant::now();
        let long = "a".repeat(20_000);
        assert!(!m("a*a*a*a*b", &long));
        assert!(!m("*a*a*a*a*a*a*a*a*a*a*a*a*b", &long));
        assert!(m("a*a*a*a*a", &long));
        assert!(m(&"a*".repeat(100), &long));
        assert!(!m(&format!("{}b", "a*".repeat(100)), &long));
        assert!(!m(&format!("{}b", "*[a-z]".repeat(50)), &long));
        assert!(!m(&format!("{}b", "*?".repeat(50)), &long));
        // Each of these is at worst pattern × text steps (a few million);
        // an exponential matcher would not finish in the age of the universe.
        assert!(started.elapsed() < std::time::Duration::from_secs(20));
    }

    // --------------------------------------------------------- strings

    #[test]
    fn append() {
        let e = engine();
        assert_eq!(run(&e, "APPEND k Hello"), Resp::Integer(5));
        assert_eq!(run(&e, "APPEND k World"), Resp::Integer(10));
        assert_eq!(run(&e, "GET k"), bulk("HelloWorld"));
        // An empty suffix changes nothing but still reports the length.
        let empty = [Bytes::from("APPEND"), Bytes::from("k"), Bytes::new()];
        assert_eq!(e.execute_at(&empty, NOW), Resp::Integer(10));
        let fresh = [Bytes::from("APPEND"), Bytes::from("fresh"), Bytes::new()];
        assert_eq!(e.execute_at(&fresh, NOW), Resp::Integer(0));
        assert_eq!(run(&e, "EXISTS fresh"), Resp::Integer(1));

        assert!(is_error(&run(&e, "APPEND k"), "ERR wrong number of arguments for 'append' command"));
        assert!(is_error(&run(&e, "APPEND k a b"), "ERR wrong number of arguments for 'append'"));
    }

    /// Run a command given as raw arguments at [`NOW`].
    fn raw(e: &Engine, args: &[&[u8]]) -> Resp {
        let args: Vec<Bytes> = args.iter().map(|arg| Bytes::copy_from_slice(arg)).collect();
        e.execute_at(&args, NOW)
    }

    /// Run `line` in database `db` at [`NOW`].
    fn run_in(e: &Engine, db: u32, line: &str) -> Resp {
        let args: Vec<Bytes> = line.split(' ').map(|arg| Bytes::copy_from_slice(arg.as_bytes())).collect();
        e.execute_in(db, &args, NOW)
    }

    #[test]
    fn append_never_changes_a_value_held_by_a_reply() {
        let e = engine();
        run(&e, "SET k abc");
        run(&e, "APPEND k d");
        // A GET reply shares the stored buffer until it is written out.
        let held = run(&e, "GET k");
        assert_eq!(run(&e, "APPEND k e"), Resp::Integer(5));
        assert_eq!(held, bulk("abcd"));
        let Resp::Bulk(held_bytes) = &held else { panic!() };
        let again = run(&e, "GET k");
        run(&e, "APPEND k f");
        assert_eq!(held_bytes.as_ref(), b"abcd");
        assert_eq!(again, bulk("abcde"));
        assert_eq!(run(&e, "GET k"), bulk("abcdef"));
        // So is an argument that was stored as is (here by SET).
        let value = Bytes::from_static(b"xyz");
        e.execute_at(&[Bytes::from("SET"), Bytes::from("s"), value.clone()], NOW);
        run(&e, "APPEND s !");
        assert_eq!(value.as_ref(), b"xyz");
        assert_eq!(run(&e, "GET s"), bulk("xyz!"));
    }

    #[test]
    fn append_grows_the_buffer_in_place() {
        let e = engine();
        for _ in 0..2_000 {
            run(&e, "APPEND k abcdefgh");
        }
        let Some(Value::String(value)) = e.store().lock(b"k").get(b"k", NOW).map(|value| value.to_value()) else {
            panic!("not a string");
        };
        assert_eq!(value.len(), 16_000);
        assert!(value.chunks(8).all(|chunk| chunk == b"abcdefgh"));
    }

    #[test]
    fn digest_is_xxh3_in_hex() {
        let e = engine();
        // Checked against Redis 8.12.2.
        for (value, expected) in [("", "2d06800538d394c2"), ("hello", "9555e8555c62dcfd")] {
            raw(&e, &[b"SET", b"k", value.as_bytes()]);
            assert_eq!(run(&e, "DIGEST k"), bulk(expected), "{value:?}");
        }
        assert_eq!(run(&e, "DIGEST missing"), Resp::Null);
        run(&e, "RPUSH l a");
        assert!(is_error(&run(&e, "DIGEST l"), WRONG_TYPE));
        assert!(is_error(&run(&e, "DIGEST"), "ERR wrong number of arguments for 'digest'"));
        assert!(is_error(&run(&e, "DIGEST a b"), "ERR wrong number of arguments for 'digest'"));
    }

    const DIGEST_VECTORS: [(usize, &str); 34] = [
        (1, "13e608bc156defed"),
        (2, "1c9074b93943b86c"),
        (3, "a9088dda485b481c"),
        (4, "6d9253b16c8b1ed3"),
        (5, "998620e10e3a4b37"),
        (8, "60539db630471163"),
        (9, "feff668361d723a8"),
        (15, "9ec169f4a98231c1"),
        (16, "b8c859b0f030b585"),
        (17, "714a04408e79b80f"),
        (31, "ed41ac283d0674b3"),
        (32, "19ff4ee1d6ba1a55"),
        (33, "3e44983ad21679c8"),
        (64, "287eb1fa9e4be2c1"),
        (65, "829218de4d798646"),
        (96, "f084e7cfbc624743"),
        (97, "1daa83271a8e7b7c"),
        (127, "998fa0631fd78d0b"),
        (128, "67425a03650261bf"),
        (129, "c664bf3311c6abc4"),
        (130, "a620cbbc569eeeab"),
        (143, "8b313780705af3a7"),
        (144, "606a17fa700bb932"),
        (239, "1d861931c1f3cafa"),
        (240, "64556dc6b462a6cf"),
        (241, "8beadd3a8874fe17"),
        (255, "b67b6637a76e6c39"),
        (256, "3c38817f6d79c0da"),
        (1023, "d26986a0b85dcc44"),
        (1024, "9b81661c641c72b1"),
        (1025, "806c2072ed713576"),
        (2048, "abe604813ba62ed1"),
        (4097, "a51ead018cadb378"),
        (10000, "fcd0ecba1a48462d"),
    ];

    #[test]
    fn digest_covers_every_xxh3_length_class() {
        // Reference hashes from Redis 8.12.2 (DIGEST) of the bytes
        // `i * 7 + 3` (mod 256) for i in 0..len: each length class of XXH3
        // (1-3, 4-8, 9-16, 17-128, 129-240, long, several blocks) and its
        // edges.
        for (len, expected) in DIGEST_VECTORS {
            let value: Vec<u8> = (0..len).map(|i| (i * 7 + 3) as u8).collect();
            assert_eq!(&digest(&value), expected.as_bytes(), "length {len}");
        }
    }

    #[test]
    fn append_keeps_expiry_and_rejects_other_types() {
        let e = engine();
        run(&e, "SET k ab EX 50");
        assert_eq!(run(&e, "APPEND k cd"), Resp::Integer(4));
        assert_eq!(run(&e, "TTL k"), Resp::Integer(50));
        // An expired key is a missing key: APPEND starts afresh, no expiry.
        assert_eq!(run_at(&e, NOW + 50_000, "APPEND k z"), Resp::Integer(1));
        assert_eq!(run_at(&e, NOW + 50_000, "TTL k"), Resp::Integer(-1));

        let store = e.store();
        store.lock(b"l").set(b"l", Value::List([Bytes::from("a")].into()), None);
        assert!(is_error(&run(&e, "APPEND l x"), WRONG_TYPE));
        assert_eq!(run(&e, "TYPE l"), Resp::simple("list"));
    }

    #[test]
    fn getset() {
        let e = engine();
        assert_eq!(run(&e, "GETSET k v1"), Resp::Null);
        assert_eq!(run(&e, "GETSET k v2"), bulk("v1"));
        assert_eq!(run(&e, "GET k"), bulk("v2"));
        // GETSET discards the expiry, like SET.
        run(&e, "EXPIRE k 100");
        assert_eq!(run(&e, "GETSET k v3"), bulk("v2"));
        assert_eq!(run(&e, "TTL k"), Resp::Integer(-1));

        e.store().lock(b"l").set(b"l", Value::List([Bytes::from("a")].into()), None);
        assert!(is_error(&run(&e, "GETSET l x"), WRONG_TYPE));
        assert_eq!(run(&e, "TYPE l"), Resp::simple("list"));
        assert!(is_error(&run(&e, "GETSET k"), "ERR wrong number of arguments for 'getset' command"));
    }

    #[test]
    fn setnx() {
        let e = engine();
        assert_eq!(run(&e, "SETNX k v"), Resp::Integer(1));
        assert_eq!(run(&e, "SETNX k w"), Resp::Integer(0));
        assert_eq!(run(&e, "GET k"), bulk("v"));
        // A key of another type also counts as existing.
        e.store().lock(b"l").set(b"l", Value::List([Bytes::from("a")].into()), None);
        assert_eq!(run(&e, "SETNX l w"), Resp::Integer(0));
        assert_eq!(run(&e, "TYPE l"), Resp::simple("list"));
        // An expired key does not.
        run(&e, "SET gone v PX 10");
        assert_eq!(run_at(&e, NOW + 10, "SETNX gone w"), Resp::Integer(1));
        assert_eq!(run_at(&e, NOW + 10, "TTL gone"), Resp::Integer(-1));
        assert!(is_error(&run(&e, "SETNX k"), "ERR wrong number of arguments for 'setnx' command"));
    }

    #[test]
    fn setex() {
        let e = engine();
        assert_eq!(run(&e, "SETEX k 10 v"), Resp::ok());
        assert_eq!(run(&e, "GET k"), bulk("v"));
        assert_eq!(run(&e, "TTL k"), Resp::Integer(10));
        assert_eq!(run_at(&e, NOW + 9_999, "GET k"), bulk("v"));
        assert_eq!(run_at(&e, NOW + 10_000, "GET k"), Resp::Null);
        // It replaces a value of any type.
        e.store().lock(b"l").set(b"l", Value::List([Bytes::from("a")].into()), None);
        assert_eq!(run(&e, "SETEX l 5 v"), Resp::ok());
        assert_eq!(run(&e, "TYPE l"), Resp::simple("string"));

        run(&e, "SET keep old");
        for bad in ["0", "-1", "9223372036854775807"] {
            assert_eq!(
                run(&e, &format!("SETEX keep {bad} v")),
                Resp::error("ERR invalid expire time in 'setex' command"),
                "{bad}"
            );
        }
        assert!(is_error(&run(&e, "SETEX keep abc v"), NOT_INTEGER));
        assert!(is_error(&run(&e, "SETEX keep 1.5 v"), NOT_INTEGER));
        assert_eq!(run(&e, "GET keep"), bulk("old"));
        assert!(is_error(&run(&e, "SETEX k 10"), "ERR wrong number of arguments for 'setex' command"));
        assert!(is_error(&run(&e, "SETEX k 10 v x"), "ERR wrong number of arguments for 'setex'"));
    }

    #[test]
    fn mget() {
        let e = engine();
        run(&e, "SET a 1");
        run(&e, "SET b 2");
        e.store().lock(b"l").set(b"l", Value::List([Bytes::from("a")].into()), None);
        run(&e, "SET gone v PX 10");
        assert_eq!(
            run(&e, "MGET a l missing b a"),
            Resp::Array(vec![bulk("1"), Resp::Null, Resp::Null, bulk("2"), bulk("1")])
        );
        assert_eq!(run(&e, "MGET gone"), Resp::Array(vec![bulk("v")]));
        assert_eq!(run_at(&e, NOW + 10, "MGET gone"), Resp::Array(vec![Resp::Null]));
        assert!(is_error(&run(&e, "MGET"), "ERR wrong number of arguments for 'mget' command"));
    }

    #[test]
    fn mset() {
        let e = engine();
        assert_eq!(run(&e, "MSET a 1 b 2 c 3"), Resp::ok());
        assert_eq!(run(&e, "MGET a b c"), bulks(&["1", "2", "3"]));
        // The last value wins for a repeated key.
        assert_eq!(run(&e, "MSET a x a y"), Resp::ok());
        assert_eq!(run(&e, "GET a"), bulk("y"));
        // Like SET, MSET replaces other types and discards expiries.
        e.store().lock(b"l").set(b"l", Value::List([Bytes::from("a")].into()), None);
        run(&e, "EXPIRE b 100");
        assert_eq!(run(&e, "MSET l v b w"), Resp::ok());
        assert_eq!(run(&e, "TYPE l"), Resp::simple("string"));
        assert_eq!(run(&e, "TTL b"), Resp::Integer(-1));

        for bad in ["MSET", "MSET a", "MSET a 1 b"] {
            assert_eq!(
                run(&e, bad),
                Resp::error("ERR wrong number of arguments for 'mset' command"),
                "{bad}"
            );
        }
        // A rejected MSET sets nothing.
        assert_eq!(run(&e, "MSET n1 1 n2"), Resp::error("ERR wrong number of arguments for 'mset' command"));
        assert_eq!(run(&e, "EXISTS n1"), Resp::Integer(0));
    }

    #[test]
    fn mset_is_atomic_across_keys() {
        // Writers set every key to their own value in one MSET; a reader
        // taking the same locks must never see a mixture.
        let e = std::sync::Arc::new(engine());
        let keys = "k0 k1 k2 k3 k4 k5 k6 k7";
        run(&e, "MSET k0 0 k1 0 k2 0 k3 0 k4 0 k5 0 k6 0 k7 0");
        let writers: Vec<_> = (1..=4)
            .map(|id| {
                let e = std::sync::Arc::clone(&e);
                std::thread::spawn(move || {
                    let line: String = (0..8).map(|k| format!(" k{k} {id}")).collect();
                    for _ in 0..2_000 {
                        run(&e, &format!("MSET{line}"));
                    }
                })
            })
            .collect();
        for _ in 0..2_000 {
            let Resp::Array(values) = run(&e, &format!("MGET {keys}")) else {
                panic!("MGET did not return an array");
            };
            assert!(values.iter().all(|value| *value == values[0]), "{values:?}");
        }
        for writer in writers {
            writer.join().unwrap();
        }
    }

    // ------------------------------------------------------- key space

    #[test]
    fn type_reports_each_kind_as_a_simple_string() {
        let e = engine();
        assert_eq!(run(&e, "TYPE missing"), Resp::simple("none"));
        run(&e, "SET s v");
        assert_eq!(run(&e, "TYPE s"), Resp::simple("string"));
        let store = e.store();
        let member = || Bytes::from("m");
        store.lock(b"l").set(b"l", Value::List([member()].into()), None);
        store.lock(b"h").set(b"h", Value::Hash([(member(), member())].into()), None);
        store.lock(b"t").set(b"t", Value::Set([member()].into()), None);
        let mut zset = crate::value::ZSet::new();
        zset.insert(member(), 1.0);
        store.lock(b"z").set(b"z", Value::ZSet(Box::new(zset)), None);
        assert_eq!(run(&e, "TYPE l"), Resp::simple("list"));
        assert_eq!(run(&e, "TYPE h"), Resp::simple("hash"));
        assert_eq!(run(&e, "TYPE t"), Resp::simple("set"));
        assert_eq!(run(&e, "TYPE z"), Resp::simple("zset"));

        run(&e, "SET gone v PX 10");
        assert_eq!(run_at(&e, NOW + 10, "TYPE gone"), Resp::simple("none"));
        assert!(is_error(&run(&e, "TYPE"), "ERR wrong number of arguments for 'type' command"));
        assert!(is_error(&run(&e, "TYPE a b"), "ERR wrong number of arguments for 'type' command"));
    }

    #[test]
    fn rename() {
        let e = engine();
        run(&e, "SET a 1");
        assert_eq!(run(&e, "RENAME a b"), Resp::ok());
        assert_eq!(run(&e, "GET a"), Resp::Null);
        assert_eq!(run(&e, "GET b"), bulk("1"));
        assert_eq!(run(&e, "DBSIZE"), Resp::Integer(1));

        assert_eq!(run(&e, "RENAME missing x"), Resp::error("ERR no such key"));
        assert_eq!(run(&e, "RENAME missing missing"), Resp::error("ERR no such key"));
        assert_eq!(run(&e, "EXISTS x"), Resp::Integer(0));
        assert!(is_error(&run(&e, "RENAME a"), "ERR wrong number of arguments for 'rename' command"));
        assert!(is_error(&run(&e, "RENAME a b c"), "ERR wrong number of arguments for 'rename'"));

        // Other types move too.
        e.store().lock(b"l").set(b"l", Value::List([Bytes::from("a")].into()), None);
        assert_eq!(run(&e, "RENAME l l2"), Resp::ok());
        assert_eq!(run(&e, "TYPE l"), Resp::simple("none"));
        assert_eq!(run(&e, "TYPE l2"), Resp::simple("list"));
    }

    #[test]
    fn rename_moves_the_expiry_and_overwrites_the_destination() {
        let e = engine();
        // The source's expiry travels with it...
        run(&e, "SET src v EX 100");
        run(&e, "SET dst w");
        assert_eq!(run(&e, "RENAME src dst"), Resp::ok());
        assert_eq!(run(&e, "GET dst"), bulk("v"));
        assert_eq!(run(&e, "TTL dst"), Resp::Integer(100));
        assert_eq!(run(&e, "EXISTS src"), Resp::Integer(0));
        assert_eq!(run_at(&e, NOW + 100_000, "GET dst"), Resp::Null);

        // ...and so does the lack of one: the destination's expiry is gone.
        run(&e, "SET src v2");
        run(&e, "SET dst w EX 100");
        assert_eq!(run(&e, "RENAME src dst"), Resp::ok());
        assert_eq!(run(&e, "GET dst"), bulk("v2"));
        assert_eq!(run(&e, "TTL dst"), Resp::Integer(-1));
        assert_eq!(run(&e, "DBSIZE"), Resp::Integer(1));

        // A destination of another type is replaced.
        e.store().lock(b"l").set(b"l", Value::List([Bytes::from("a")].into()), None);
        assert_eq!(run(&e, "RENAME dst l"), Resp::ok());
        assert_eq!(run(&e, "GET l"), bulk("v2"));
    }

    #[test]
    fn rename_to_itself_and_of_expired_keys() {
        let e = engine();
        run(&e, "SET k v EX 100");
        assert_eq!(run(&e, "RENAME k k"), Resp::ok());
        assert_eq!(run(&e, "GET k"), bulk("v"));
        assert_eq!(run(&e, "TTL k"), Resp::Integer(100));
        // Once expired, the key is missing.
        assert_eq!(run_at(&e, NOW + 100_000, "RENAME k k"), Resp::error("ERR no such key"));
        run(&e, "SET k v EX 100");
        assert_eq!(run_at(&e, NOW + 100_000, "RENAME k other"), Resp::error("ERR no such key"));
        assert_eq!(run_at(&e, NOW + 100_000, "EXISTS other"), Resp::Integer(0));
    }

    #[test]
    fn rename_is_atomic() {
        // One value is passed around a ring of names while a reader checks,
        // under the same locks, that exactly one name holds it.
        let e = std::sync::Arc::new(engine());
        run(&e, "SET r0 token");
        let mover = {
            let e = std::sync::Arc::clone(&e);
            std::thread::spawn(move || {
                for i in 0..20_000 {
                    let reply = run(&e, &format!("RENAME r{} r{}", i % 4, (i + 1) % 4));
                    assert_eq!(reply, Resp::ok());
                }
            })
        };
        for _ in 0..20_000 {
            assert_eq!(run(&e, "EXISTS r0 r1 r2 r3"), Resp::Integer(1));
        }
        mover.join().unwrap();
    }

    fn arity(e: &Engine, line: &str, name: &str) {
        let expected = format!("ERR wrong number of arguments for '{name}' command");
        assert_eq!(run(e, line), Resp::error(expected), "{line}");
    }

    #[test]
    fn renamenx() {
        let e = engine();
        run(&e, "SET a 1");
        run(&e, "SET b 2");
        // A name that is taken is left alone, the key's own included.
        assert_eq!(run(&e, "RENAMENX a b"), Resp::Integer(0));
        assert_eq!(run(&e, "RENAMENX a a"), Resp::Integer(0));
        assert_eq!(run(&e, "MGET a b"), bulks(&["1", "2"]));
        assert_eq!(run(&e, "renamenx a c"), Resp::Integer(1));
        assert_eq!(run(&e, "GET c"), bulk("1"));
        assert_eq!(run(&e, "EXISTS a"), Resp::Integer(0));
        // A missing source is an error whatever the new name is.
        for line in ["RENAMENX missing x", "RENAMENX missing missing", "RENAMENX missing b"] {
            assert_eq!(run(&e, line), Resp::error("ERR no such key"), "{line}");
        }
        assert_eq!(run(&e, "DBSIZE"), Resp::Integer(2));
        arity(&e, "RENAMENX", "renamenx");
        arity(&e, "RENAMENX a", "renamenx");
        arity(&e, "RENAMENX a b c", "renamenx");
        // Other types move too.
        run(&e, "RPUSH l x y");
        assert_eq!(run(&e, "RENAMENX l c"), Resp::Integer(0));
        assert_eq!(run(&e, "RENAMENX l l2"), Resp::Integer(1));
        assert_eq!(run(&e, "LRANGE l2 0 -1"), bulks(&["x", "y"]));
    }

    #[test]
    fn renamenx_moves_the_expiry_and_sees_expired_keys_as_missing() {
        let e = engine();
        run(&e, "SET src v EX 100");
        assert_eq!(run(&e, "RENAMENX src dst"), Resp::Integer(1));
        assert_eq!(run(&e, "TTL dst"), Resp::Integer(100));
        assert_eq!(run(&e, "RENAMENX dst dst"), Resp::Integer(0));
        assert_eq!(run(&e, "TTL dst"), Resp::Integer(100));
        // An expired destination is free to take, and an expired source is
        // not there to rename.
        run(&e, "SET fresh w");
        let later = NOW + 100_000;
        assert_eq!(run_at(&e, later, "RENAMENX fresh dst"), Resp::Integer(1));
        assert_eq!(run_at(&e, later, "GET dst"), bulk("w"));
        assert_eq!(run_at(&e, later, "TTL dst"), Resp::Integer(-1));
        run(&e, "SET gone v EX 100");
        assert_eq!(run_at(&e, later, "RENAMENX gone x"), Resp::error("ERR no such key"));
    }

    #[test]
    fn copy() {
        let e = engine();
        run(&e, "SET s str");
        assert_eq!(run(&e, "COPY s d"), Resp::Integer(1));
        assert_eq!(run(&e, "MGET s d"), bulks(&["str", "str"]));
        // An existing destination is kept unless REPLACE says otherwise.
        run(&e, "SET s new");
        assert_eq!(run(&e, "COPY s d"), Resp::Integer(0));
        assert_eq!(run(&e, "GET d"), bulk("str"));
        assert_eq!(run(&e, "COPY s d REPLACE"), Resp::Integer(1));
        assert_eq!(run(&e, "GET d"), bulk("new"));
        assert_eq!(run(&e, "copy s d replace REPLACE"), Resp::Integer(1));
        // A missing source copies nothing, and creates nothing.
        assert_eq!(run(&e, "COPY missing m2"), Resp::Integer(0));
        assert_eq!(run(&e, "COPY missing d REPLACE"), Resp::Integer(0));
        assert_eq!(run(&e, "GET d"), bulk("new"));
        assert_eq!(run(&e, "DBSIZE"), Resp::Integer(2));
        // A long string, which is not stored inline.
        let long = "x".repeat(500);
        run(&e, &format!("SET big {long}"));
        assert_eq!(run(&e, "COPY big big2"), Resp::Integer(1));
        run(&e, "APPEND big !");
        assert_eq!(run(&e, "GET big2"), bulk(&long));
        assert_eq!(run(&e, "STRLEN big"), Resp::Integer(501));
    }

    #[test]
    fn copy_of_each_type_is_independent_of_the_original() {
        let e = engine();
        run(&e, "RPUSH l a b");
        run(&e, "SADD st a b");
        run(&e, "HSET h f v");
        run(&e, "ZADD z 1 a 2 b");
        for (from, to) in [("l", "l2"), ("st", "st2"), ("h", "h2"), ("z", "z2")] {
            assert_eq!(run(&e, &format!("COPY {from} {to}")), Resp::Integer(1), "{from}");
            assert_eq!(run(&e, &format!("TYPE {to}")), run(&e, &format!("TYPE {from}")));
        }
        // Changing the original leaves the copy as it was, and the reverse.
        run(&e, "RPUSH l c");
        run(&e, "LSET l 0 A");
        run(&e, "SADD st c");
        run(&e, "HSET h f changed g new");
        run(&e, "ZADD z 5 a");
        run(&e, "LPOP l2");
        assert_eq!(run(&e, "LRANGE l 0 -1"), bulks(&["A", "b", "c"]));
        assert_eq!(run(&e, "LRANGE l2 0 -1"), bulks(&["b"]));
        assert_eq!(sorted(run(&e, "SMEMBERS st2")), strings(&["a", "b"]));
        assert_eq!(run(&e, "HGETALL h2"), bulks(&["f", "v"]));
        assert_eq!(run(&e, "ZRANGE z2 0 -1 WITHSCORES"), bulks(&["a", "1", "b", "2"]));
        // REPLACE replaces a value of another type.
        assert_eq!(run(&e, "COPY l h2"), Resp::Integer(0));
        assert_eq!(run(&e, "COPY l h2 REPLACE"), Resp::Integer(1));
        assert_eq!(run(&e, "TYPE h2"), Resp::simple("list"));
    }

    #[test]
    fn copy_takes_the_expiry_along() {
        let e = engine();
        run(&e, "SET s v EX 100");
        assert_eq!(run(&e, "COPY s d"), Resp::Integer(1));
        assert_eq!(run(&e, "PTTL d"), Resp::Integer(100_000));
        assert_eq!(run(&e, "PTTL s"), Resp::Integer(100_000));
        // REPLACE replaces the destination's expiry too, with none if the
        // source has none.
        run(&e, "SET plain v");
        assert_eq!(run(&e, "COPY plain d REPLACE"), Resp::Integer(1));
        assert_eq!(run(&e, "TTL d"), Resp::Integer(-1));
        run(&e, "SET kept w EX 500");
        assert_eq!(run(&e, "COPY s kept REPLACE"), Resp::Integer(1));
        assert_eq!(run(&e, "TTL kept"), Resp::Integer(100));
        // An expired source is missing; an expired destination is free.
        let later = NOW + 100_000;
        assert_eq!(run_at(&e, later, "COPY s other"), Resp::Integer(0));
        assert_eq!(run_at(&e, later, "EXISTS other"), Resp::Integer(0));
        assert_eq!(run_at(&e, later, "COPY plain kept"), Resp::Integer(1));
        assert_eq!(run_at(&e, later, "GET kept"), bulk("v"));
        assert_eq!(run_at(&e, later, "TTL kept"), Resp::Integer(-1));
    }

    #[test]
    fn copy_options_and_errors() {
        let e = engine();
        run(&e, "SET s v");
        arity(&e, "COPY", "copy");
        arity(&e, "COPY s", "copy");
        let same = "ERR source and destination objects are the same";
        let range = "ERR DB index is out of range";
        let not_integer = "ERR value is not an integer or out of range";
        let not_int = "ERR value is out of range, value must between -2147483648 and 2147483647";
        let syntax = "ERR syntax error";
        for (line, expected) in [
            ("COPY s d FOO", syntax),
            ("COPY s d REPLACE FOO", syntax),
            ("COPY s d DB", syntax),
            ("COPY s d REPLACE DB", syntax),
            ("COPY missing d FOO", syntax),
            ("COPY s d DB 16", range),
            ("COPY s d DB -1", range),
            ("COPY s d DB abc", not_integer),
            ("COPY s d DB REPLACE", not_integer),
            ("COPY s d DB +0", not_integer),
            ("COPY s d DB 00", not_integer),
            ("COPY s d DB 99999999999999999999", not_integer),
            ("COPY s d DB 2147483648", not_int),
            ("COPY s d DB 9223372036854775807", not_int),
            // Each option is checked as it is read.
            ("COPY s d DB 16 FOO", range),
            ("COPY s d FOO DB 16", syntax),
            ("COPY s d DB 0 DB 16", range),
            ("COPY s d DB 16 DB 0", range),
            ("COPY missing d DB 16", range),
            // The options are read before the names are compared, and the
            // names compared before either is looked up.
            ("COPY s s", same),
            ("COPY s s REPLACE", same),
            ("COPY s s DB 0", same),
            ("COPY missing missing", same),
            ("COPY s s FOO", syntax),
            ("COPY s s DB 16", range),
        ] {
            assert_eq!(run(&e, line), Resp::error(expected), "{line}");
        }
        assert_eq!(run(&e, "DBSIZE"), Resp::Integer(1));
        // Database 0 is the one an engine without a connection runs in.
        assert_eq!(run(&e, "COPY s d DB 0"), Resp::Integer(1));
        assert_eq!(run(&e, "COPY s d db 0"), Resp::Integer(0));
        assert_eq!(run(&e, "COPY s d DB 0 REPLACE"), Resp::Integer(1));
        assert_eq!(run(&e, "COPY s d REPLACE DB 0 DB 0"), Resp::Integer(1));
        // Option names are read as C strings.
        assert_eq!(raw(&e, &[b"COPY", b"s", b"d", b"REPLACE\0x"]), Resp::Integer(1));
        assert_eq!(raw(&e, &[b"COPY", b"s", b"d2", b"DB\0x", b"0"]), Resp::Integer(1));
        // Another database takes a copy, under the same name too, and
        // database 0 does not see it.
        assert_eq!(run(&e, "COPY s d3 DB 1"), Resp::Integer(1));
        assert_eq!(run(&e, "COPY s d3 DB 1"), Resp::Integer(0));
        assert_eq!(run(&e, "COPY s d3 DB 1 REPLACE"), Resp::Integer(1));
        assert_eq!(run(&e, "COPY s s DB 15"), Resp::Integer(1));
        assert_eq!(run(&e, "COPY missing missing DB 15"), Resp::Integer(0));
        assert_eq!(run(&e, "EXISTS d3"), Resp::Integer(0));
        assert_eq!(run_in(&e, 1, "GET d3"), run(&e, "GET s"));
        assert_eq!(run_in(&e, 15, "GET s"), run(&e, "GET s"));
        // From there, database 15 is the one a key cannot be copied onto
        // itself in.
        assert_eq!(run_in(&e, 15, "COPY s s DB 15"), Resp::error(same));
        assert_eq!(run_in(&e, 15, "COPY s s DB 0"), Resp::Integer(0));
        assert_eq!(run_in(&e, 15, "COPY s s DB 0 REPLACE"), Resp::Integer(1));
    }

    #[test]
    fn copy_is_atomic_across_shards() {
        // A value is copied to another name and the original deleted, over
        // and over, while a reader checks under the same locks that it never
        // sees neither.
        let e = std::sync::Arc::new(engine());
        run(&e, "SET c0 token");
        let mover = {
            let e = std::sync::Arc::clone(&e);
            std::thread::spawn(move || {
                for i in 0..5_000 {
                    let (from, to) = (i % 4, (i + 1) % 4);
                    assert_eq!(run(&e, &format!("COPY c{from} c{to}")), Resp::Integer(1));
                    assert_eq!(run(&e, &format!("DEL c{from}")), Resp::Integer(1));
                }
            })
        };
        for _ in 0..5_000 {
            let Resp::Integer(found) = run(&e, "EXISTS c0 c1 c2 c3") else {
                panic!("EXISTS did not count");
            };
            assert!((1..=2).contains(&found), "{found}");
        }
        mover.join().unwrap();
    }

    #[test]
    fn randomkey() {
        let e = engine();
        assert_eq!(run(&e, "RANDOMKEY"), Resp::Null);
        arity(&e, "RANDOMKEY x", "randomkey");
        run(&e, "SET only v");
        assert_eq!(run(&e, "randomkey"), bulk("only"));
        // Keys of every type count; expired ones do not.
        run(&e, "RPUSH l a");
        run(&e, "SADD s a");
        run(&e, "SET dying v PX 10");
        let later = NOW + 1_000;
        let mut seen = std::collections::BTreeMap::new();
        for _ in 0..3_000 {
            let Resp::Bulk(key) = run_at(&e, later, "RANDOMKEY") else {
                panic!("RANDOMKEY found nothing");
            };
            *seen.entry(key).or_insert(0) += 1;
        }
        let keys: Vec<&[u8]> = seen.keys().map(|key| key.as_ref()).collect();
        assert_eq!(keys, [&b"l"[..], b"only", b"s"]);
        // Each is as likely as the others: about 1000 draws each, and 700 is
        // more than nine standard deviations below that.
        for (key, draws) in &seen {
            assert!(*draws > 700, "{key:?} was drawn {draws} times of 3000");
        }
        // Nothing but expired keys is nothing.
        let e = engine();
        run(&e, "SET dying v PX 10");
        assert_eq!(run_at(&e, later, "RANDOMKEY"), Resp::Null);
        assert_eq!(run(&e, "RANDOMKEY"), bulk("dying"));
    }

    #[test]
    fn randomkey_reaches_every_key_of_a_large_store() {
        let e = engine();
        for i in 0..200 {
            run(&e, &format!("SET k{i} v"));
        }
        let mut seen = std::collections::BTreeSet::new();
        for _ in 0..20_000 {
            let Resp::Bulk(key) = run(&e, "RANDOMKEY") else {
                panic!("RANDOMKEY found nothing");
            };
            seen.insert(key);
        }
        assert_eq!(seen.len(), 200);
    }

    #[test]
    fn object_subcommands() {
        let e = engine();
        run(&e, "SET s str");
        run(&e, "RPUSH l a");
        assert_eq!(run(&e, "OBJECT ENCODING s"), bulk("embstr"));
        assert_eq!(run(&e, "object encoding l"), bulk("listpack"));
        assert_eq!(run(&e, "OBJECT REFCOUNT s"), Resp::Integer(1));
        assert_eq!(run(&e, "OBJECT refcount l"), Resp::Integer(1));
        assert_eq!(run(&e, "OBJECT IDLETIME s"), Resp::Integer(0));
        assert_eq!(run(&e, "OBJECT idletime l"), Resp::Integer(0));
        let no_lfu = "ERR An LFU maxmemory policy is not selected, access frequency not tracked. \
                      Please note that when switching between policies at runtime LRU and LFU \
                      data will take some time to adjust.";
        assert_eq!(run(&e, "OBJECT FREQ s"), Resp::error(no_lfu));
        assert_eq!(run(&e, "OBJECT freq l"), Resp::error(no_lfu));
        // A missing key is null to all of them, an expired one included.
        run(&e, "SET dying v PX 10");
        for subcommand in ["ENCODING", "REFCOUNT", "IDLETIME", "FREQ"] {
            assert_eq!(run(&e, &format!("OBJECT {subcommand} missing")), Resp::Null);
            let line = format!("OBJECT {subcommand} dying");
            assert_eq!(run_at(&e, NOW + 1_000, &line), Resp::Null, "{line}");
        }
        let Resp::Array(help) = run(&e, "OBJECT HELP") else {
            panic!("OBJECT HELP is not an array");
        };
        assert_eq!(help.len(), 15);
        assert_eq!(
            help[0],
            Resp::simple("OBJECT <subcommand> [<arg> [value] [opt] ...]. Subcommands are:")
        );
        assert_eq!(help[14], Resp::simple("    Print this help."));
        assert_eq!(run(&e, "object help"), Resp::Array(help));
    }

    #[test]
    fn object_errors() {
        let e = engine();
        run(&e, "SET s v");
        arity(&e, "OBJECT", "object");
        arity(&e, "OBJECT HELP x", "object|help");
        for name in ["encoding", "refcount", "idletime", "freq"] {
            let full = format!("object|{name}");
            arity(&e, &format!("OBJECT {name}"), &full);
            arity(&e, &format!("OBJECT {} s extra", name.to_uppercase()), &full);
        }
        // An unknown subcommand is unknown however many arguments it has.
        for line in ["OBJECT FOO", "OBJECT FOO s", "OBJECT FOO s t"] {
            assert_eq!(
                run(&e, line),
                Resp::error("ERR unknown subcommand 'FOO'. Try OBJECT HELP."),
                "{line}"
            );
        }
        assert_eq!(
            run(&e, "OBJECT ENCODINGX s"),
            Resp::error("ERR unknown subcommand 'ENCODINGX'. Try OBJECT HELP.")
        );
        // The name is matched whole, but printed as a C string, at most 128
        // bytes of it, on one line.
        assert_eq!(
            raw(&e, &[b"OBJECT", b"ENCODING\0x", b"s"]),
            Resp::error("ERR unknown subcommand 'ENCODING'. Try OBJECT HELP.")
        );
        assert_eq!(
            raw(&e, &[b"OBJECT", b"HELP\0"]),
            Resp::error("ERR unknown subcommand 'HELP'. Try OBJECT HELP.")
        );
        assert_eq!(
            raw(&e, &[b"OBJECT", b"a\r\nb", b"s"]),
            Resp::error("ERR unknown subcommand 'a  b'. Try OBJECT HELP.")
        );
        assert_eq!(
            raw(&e, &[b"OBJECT", b""]),
            Resp::error("ERR unknown subcommand ''. Try OBJECT HELP.")
        );
        let long = "a".repeat(200);
        assert_eq!(
            run(&e, &format!("OBJECT {long} s")),
            Resp::error(format!("ERR unknown subcommand '{}'. Try OBJECT HELP.", &long[..128]))
        );
    }

    fn encoding_of(e: &Engine, key: &str) -> Resp {
        run(e, &format!("OBJECT ENCODING {key}"))
    }

    #[test]
    fn object_encoding_of_strings() {
        let e = engine();
        for (value, expected) in [
            ("0", "int"),
            ("100", "int"),
            ("-1", "int"),
            ("9223372036854775807", "int"),
            ("-9223372036854775808", "int"),
            // Not what Redis would print for the number: not an integer.
            ("9223372036854775808", "embstr"),
            ("-9223372036854775809", "embstr"),
            ("007", "embstr"),
            ("+1", "embstr"),
            ("-0", "embstr"),
            ("1.0", "embstr"),
            ("1e3", "embstr"),
            ("-", "embstr"),
            ("abc", "embstr"),
        ] {
            run(&e, &format!("SET k {value}"));
            assert_eq!(encoding_of(&e, "k"), bulk(expected), "{value}");
        }
        assert_eq!(raw(&e, &[b"SET", b"k", b""]), Resp::ok());
        assert_eq!(encoding_of(&e, "k"), bulk("embstr"));
        assert_eq!(raw(&e, &[b"SET", b"k", b" 1"]), Resp::ok());
        assert_eq!(encoding_of(&e, "k"), bulk("embstr"));
        assert_eq!(raw(&e, &[b"SET", b"k", b"\x00\x01\xff"]), Resp::ok());
        assert_eq!(encoding_of(&e, "k"), bulk("embstr"));
        // A string is embedded, with or without an expiry, while it and its
        // key together are at most 41 bytes.
        run(&e, &format!("SET k {}", "a".repeat(40)));
        assert_eq!(encoding_of(&e, "k"), bulk("embstr"));
        run(&e, &format!("SET k {} EX 100", "a".repeat(40)));
        assert_eq!(encoding_of(&e, "k"), bulk("embstr"));
        run(&e, &format!("SET k {}", "a".repeat(41)));
        assert_eq!(encoding_of(&e, "k"), bulk("raw"));
        run(&e, &format!("SET k {} EX 100", "a".repeat(41)));
        assert_eq!(encoding_of(&e, "k"), bulk("raw"));
        for (key_len, value_len, expected) in [
            (2, 39, "embstr"),
            (2, 40, "raw"),
            (20, 21, "embstr"),
            (20, 22, "raw"),
            (40, 1, "embstr"),
            (40, 2, "raw"),
            (41, 0, "embstr"),
            (42, 0, "raw"),
            (200, 1, "raw"),
        ] {
            let key = "k".repeat(key_len);
            let value = "v".repeat(value_len);
            assert_eq!(raw(&e, &[b"SET", key.as_bytes(), value.as_bytes()]), Resp::ok());
            assert_eq!(encoding_of(&e, &key), bulk(expected), "{key_len} + {value_len}");
        }
        // An integer is an integer under any key.
        let key = "k".repeat(200);
        run(&e, &format!("SET {key} 9223372036854775807"));
        assert_eq!(encoding_of(&e, &key), bulk("int"));
        // Arithmetic leaves an integer.
        run(&e, "INCR counter");
        assert_eq!(encoding_of(&e, "counter"), bulk("int"));
    }

    /// `command key` followed by `items`, a few hundred at a time.
    fn fill(e: &Engine, command: &str, key: &str, items: &[String]) {
        for chunk in items.chunks(250) {
            run(e, &format!("{command} {key} {}", chunk.join(" ")));
        }
    }

    #[test]
    fn object_encoding_of_lists() {
        let e = engine();
        run(&e, "RPUSH l a b c");
        assert_eq!(encoding_of(&e, "l"), bulk("listpack"));
        // Every answer below is Redis 8.12.2's for the same elements pushed
        // one command each, which is how the list is measured here however
        // it was built.
        //
        // Ten-byte strings take 12 bytes each in a listpack, after 7 bytes of
        // overhead: with 682 there are 8191, and no room for ten more.
        let items: Vec<String> = (0..682).map(|i| format!("e{i:09}")).collect();
        fill(&e, "RPUSH", "strings", &items);
        assert_eq!(encoding_of(&e, "strings"), bulk("listpack"));
        run(&e, "RPUSH strings e000000682");
        assert_eq!(encoding_of(&e, "strings"), bulk("quicklist"));
        // Small integers take 3 bytes each, but are asked room for the 4 of
        // their text.
        let items: Vec<String> = (0..2728).map(|i| (i % 900 + 1000).to_string()).collect();
        fill(&e, "RPUSH", "numbers", &items);
        assert_eq!(run(&e, "LLEN numbers"), Resp::Integer(2728));
        assert_eq!(encoding_of(&e, "numbers"), bulk("listpack"));
        run(&e, "RPUSH numbers 1000");
        assert_eq!(encoding_of(&e, "numbers"), bulk("quicklist"));
        // One element can be too much on its own: its bytes and the 7 of
        // the empty listpack.
        let single = |len: usize| {
            run(&e, "DEL one");
            run(&e, &format!("RPUSH one {}", "z".repeat(len)));
            encoding_of(&e, "one")
        };
        assert_eq!(single(8185), bulk("listpack"));
        assert_eq!(single(8186), bulk("quicklist"));
        // The elements already there count with their overhead: 4 bytes for
        // one of 4090, 5 for one of 4091.
        let listed = |elements: &[String]| {
            run(&e, "DEL some");
            for element in elements {
                run(&e, &format!("RPUSH some {element}"));
            }
            encoding_of(&e, "some")
        };
        let z = |len: usize| "z".repeat(len);
        assert_eq!(listed(&[z(4090), z(4090)]), bulk("listpack"));
        assert_eq!(listed(&[z(4091), z(4091)]), bulk("quicklist"));
        assert_eq!(listed(&[z(1), z(8182)]), bulk("listpack"));
        assert_eq!(listed(&[z(1), z(8183)]), bulk("quicklist"));
        // A listpack that has grown past the limit with its one element
        // takes no other.
        assert_eq!(listed(&[z(8180)]), bulk("listpack"));
        assert_eq!(listed(&[z(8180), z(1)]), bulk("quicklist"));
        assert_eq!(listed(&vec![z(100); 79]), bulk("listpack"));
        assert_eq!(listed(&vec![z(100); 80]), bulk("quicklist"));
    }

    #[test]
    fn listpack_entry_lengths_are_redis_s() {
        for (element, expected) in [
            ("", 2),
            ("a", 3),
            ("0", 2),
            ("127", 2),
            ("128", 3),
            ("-1", 3),
            ("4095", 3),
            ("-4096", 3),
            ("4096", 4),
            ("32767", 4),
            ("-32768", 4),
            ("32768", 5),
            ("8388607", 5),
            ("8388608", 6),
            ("2147483647", 6),
            ("-2147483648", 6),
            ("2147483648", 10),
            ("9223372036854775807", 10),
            // Not canonical integers: stored as their text.
            ("007", 5),
            ("-0", 4),
            ("9223372036854775808", 21),
        ] {
            assert_eq!(listpack_entry_len(element.as_bytes()), expected, "{element:?}");
        }
        // A string's header grows with its length, and so does the trailing
        // length of the whole entry.
        for (len, expected) in [
            (63, 63 + 1 + 1),
            (64, 64 + 2 + 1),
            (125, 125 + 2 + 1),
            (126, 126 + 2 + 2),
            (4095, 4095 + 2 + 2),
            (4096, 4096 + 5 + 2),
            (16_377, 16_377 + 5 + 2),
            (16_378, 16_378 + 5 + 3),
        ] {
            assert_eq!(listpack_entry_len(&vec![b'x'; len]), expected, "{len}");
        }
    }

    #[test]
    fn object_encoding_of_sets() {
        let e = engine();
        let numbers = |count: usize| (0..count).map(|i| i.to_string()).collect::<Vec<_>>();
        let names = |count: usize| (0..count).map(|i| format!("m{i}")).collect::<Vec<_>>();
        // Integers alone are an intset, up to 512 of them.
        fill(&e, "SADD", "i512", &numbers(512));
        assert_eq!(encoding_of(&e, "i512"), bulk("intset"));
        fill(&e, "SADD", "i513", &numbers(513));
        assert_eq!(encoding_of(&e, "i513"), bulk("hashtable"));
        run(&e, "SADD edge 9223372036854775807 -9223372036854775808");
        assert_eq!(encoding_of(&e, "edge"), bulk("intset"));
        // Anything else is a listpack, up to 128 members of up to 64 bytes.
        for member in ["a", "007", "-0", "+1", "1.0", "9223372036854775808"] {
            run(&e, "DEL s");
            run(&e, &format!("SADD s 1 {member}"));
            assert_eq!(encoding_of(&e, "s"), bulk("listpack"), "{member}");
        }
        fill(&e, "SADD", "n128", &names(128));
        assert_eq!(encoding_of(&e, "n128"), bulk("listpack"));
        fill(&e, "SADD", "n129", &names(129));
        assert_eq!(encoding_of(&e, "n129"), bulk("hashtable"));
        // 129 members of which one is not an integer.
        fill(&e, "SADD", "mixed", &numbers(128));
        assert_eq!(encoding_of(&e, "mixed"), bulk("intset"));
        run(&e, "SADD mixed a");
        assert_eq!(encoding_of(&e, "mixed"), bulk("hashtable"));
        run(&e, &format!("SADD l64 {}", "a".repeat(64)));
        assert_eq!(encoding_of(&e, "l64"), bulk("listpack"));
        run(&e, &format!("SADD l65 {}", "a".repeat(65)));
        assert_eq!(encoding_of(&e, "l65"), bulk("hashtable"));
    }

    #[test]
    fn object_encoding_of_hashes_and_sorted_sets() {
        let e = engine();
        let pairs = |count: usize| (0..count).map(|i| format!("f{i} v")).collect::<Vec<_>>();
        fill(&e, "HSET", "h512", &pairs(512));
        assert_eq!(encoding_of(&e, "h512"), bulk("listpack"));
        fill(&e, "HSET", "h513", &pairs(513));
        assert_eq!(encoding_of(&e, "h513"), bulk("hashtable"));
        let (at_limit, over) = ("x".repeat(64), "x".repeat(65));
        for (field, value, expected) in [
            (at_limit.as_str(), "v", "listpack"),
            (over.as_str(), "v", "hashtable"),
            ("f", at_limit.as_str(), "listpack"),
            ("f", over.as_str(), "hashtable"),
        ] {
            run(&e, "DEL h");
            run(&e, &format!("HSET h small v {field} {value}"));
            assert_eq!(encoding_of(&e, "h"), bulk(expected), "{} {}", field.len(), value.len());
        }

        let scored = |count: usize| (0..count).map(|i| format!("{i} m{i}")).collect::<Vec<_>>();
        fill(&e, "ZADD", "z128", &scored(128));
        assert_eq!(encoding_of(&e, "z128"), bulk("listpack"));
        fill(&e, "ZADD", "z129", &scored(129));
        assert_eq!(encoding_of(&e, "z129"), bulk("btree"));
        run(&e, &format!("ZADD z64 1.5 {at_limit}"));
        assert_eq!(encoding_of(&e, "z64"), bulk("listpack"));
        run(&e, &format!("ZADD z65 1.5 {over} 2 b"));
        assert_eq!(encoding_of(&e, "z65"), bulk("btree"));
    }

    /// A journaled engine on a fresh directory, which is removed on drop.
    struct Journaled {
        dir: std::path::PathBuf,
    }

    impl Journaled {
        fn new(tag: &str) -> Journaled {
            let name = format!("cachyon-keyspace-{tag}-{}", std::process::id());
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

    /// Every key with its type, value and expiry, as commands show them.
    fn everything(e: &Engine, now: u64) -> Vec<String> {
        sorted(run_at(e, now, "KEYS *"))
            .iter()
            .map(|key| {
                let read = match run_at(e, now, &format!("TYPE {key}")) {
                    Resp::Simple(kind) if kind.as_ref() == b"string" => format!("GET {key}"),
                    Resp::Simple(kind) if kind.as_ref() == b"list" => format!("LRANGE {key} 0 -1"),
                    other => panic!("unexpected type {other:?}"),
                };
                let value = run_at(e, now, &read);
                let expiry = run_at(e, now, &format!("PEXPIRETIME {key}"));
                format!("{key} = {value:?} until {expiry:?}")
            })
            .collect()
    }

    /// COPY, RENAMENX, LMPOP and LMOVEM are logged as themselves; replayed,
    /// with the clock at zero, they must leave exactly what they left the
    /// first time, expiries included, and when they change nothing they must
    /// not be logged at all.
    #[test]
    fn copy_and_its_kin_replay_from_the_journal() {
        let dir = Journaled::new("replay");
        let (e, journal) = dir.open();
        let records = || journal.dir().wal().stats().records;
        for line in [
            "SET s v PX 5000",
            "SET plain w",
            "RPUSH l a b c d e",
            "PEXPIRE l 9000",
            "RPUSH other x y",
            // The copy has the source's expiry: an absolute time, so it does
            // not move when the log is replayed later.
            "COPY s s2",
            "COPY l l2",
            "COPY plain s2 REPLACE",
            "COPY s plain REPLACE DB 0",
            "RENAMENX s renamed",
            "LMPOP 2 missing l LEFT COUNT 2",
            "LMOVEM l other RIGHT LEFT COUNT 2 OBO",
            "LMOVEM other other LEFT LEFT COUNT 3 OBO",
            "LMOVEM l2 fresh LEFT RIGHT EXACTLY 5 BULK",
            // A destination that has expired is free, and is logged as gone.
            "SET dying v PX 10",
        ] {
            assert!(!matches!(run_at(&e, NOW, line), Resp::Error(_)), "{line}");
        }
        let later = NOW + 1_000;
        assert_eq!(run_at(&e, later, "COPY plain dying"), Resp::Integer(1));
        assert_eq!(run_at(&e, later, "SET dying2 v PX 10"), Resp::ok());
        assert_eq!(run_at(&e, later + 1_000, "RENAMENX renamed dying2"), Resp::Integer(1));
        let logged = records();
        for line in [
            "COPY missing x",
            "COPY plain s2",
            "COPY plain plain",
            "COPY plain x DB 16",
            "COPY missing x DB 3",
            "RENAMENX plain s2",
            "RENAMENX plain plain",
            "RENAMENX missing x",
            "RANDOMKEY",
            "OBJECT ENCODING l",
            "OBJECT IDLETIME plain",
            "LMPOP 1 missing LEFT",
            "LMPOP 1 plain LEFT",
            "LMOVEM missing x LEFT RIGHT",
            "LMOVEM other x LEFT RIGHT EXACTLY 9 OBO",
            "LMOVEM other plain LEFT RIGHT",
        ] {
            run_at(&e, later, line);
            assert_eq!(records(), logged, "{line}");
        }
        let now = later + 2_000;
        let before = everything(&e, now);
        assert!(before.iter().any(|line| line.starts_with("dying2 = ")), "{before:?}");
        journal.close().unwrap();
        drop((e, journal));
        let (recovered, journal) = dir.open();
        journal.close().unwrap();
        assert_eq!(everything(&recovered, now), before);
    }

    #[test]
    fn keys() {
        let e = engine();
        assert_eq!(run(&e, "KEYS *"), Resp::Array(vec![]));
        run(&e, "MSET hello 1 hallo 2 hillo 3 world 4 user:1 5 user:22 6");
        e.store().lock(b"list").set(b"list", Value::List([Bytes::from("a")].into()), None);
        assert_eq!(
            sorted(run(&e, "KEYS *")),
            strings(&["hello", "hallo", "hillo", "world", "user:1", "user:22", "list"])
        );
        assert_eq!(sorted(run(&e, "KEYS h?llo")), strings(&["hello", "hallo", "hillo"]));
        assert_eq!(sorted(run(&e, "KEYS h[ae]llo")), strings(&["hello", "hallo"]));
        assert_eq!(sorted(run(&e, "KEYS h[^e]llo")), strings(&["hallo", "hillo"]));
        assert_eq!(sorted(run(&e, "KEYS h[a-e]llo")), strings(&["hello", "hallo"]));
        assert_eq!(sorted(run(&e, "KEYS user:*")), strings(&["user:1", "user:22"]));
        assert_eq!(sorted(run(&e, "KEYS user:?")), strings(&["user:1"]));
        assert_eq!(sorted(run(&e, "KEYS *l*")), strings(&["hello", "hallo", "hillo", "world", "list"]));
        assert_eq!(sorted(run(&e, "KEYS world")), strings(&["world"]));
        assert_eq!(run(&e, "KEYS nothing*"), Resp::Array(vec![]));

        assert!(is_error(&run(&e, "KEYS"), "ERR wrong number of arguments for 'keys' command"));
        assert!(is_error(&run(&e, "KEYS * x"), "ERR wrong number of arguments for 'keys' command"));
    }

    #[test]
    fn keys_skips_expired_keys_and_finds_the_empty_key() {
        let e = engine();
        run(&e, "SET stays v");
        run(&e, "SET goes v PX 100");
        assert_eq!(sorted(run(&e, "KEYS *")), strings(&["stays", "goes"]));
        assert_eq!(sorted(run_at(&e, NOW + 100, "KEYS *")), strings(&["stays"]));
        assert_eq!(run_at(&e, NOW + 100, "KEYS g*"), Resp::Array(vec![]));

        let set_empty = [Bytes::from("SET"), Bytes::new(), Bytes::from("v")];
        assert_eq!(e.execute_at(&set_empty, NOW), Resp::ok());
        assert_eq!(sorted(run(&e, "KEYS *")), strings(&["", "stays", "goes"]));
        assert_eq!(sorted(run(&e, "KEYS **")), strings(&["stays", "goes"]));
        let keys_empty = [Bytes::from("KEYS"), Bytes::new()];
        assert_eq!(sorted(e.execute_at(&keys_empty, NOW)), strings(&[""]));
    }

    #[test]
    fn scan_walks_the_whole_key_space() {
        let e = engine();
        assert_eq!(scan_reply(run(&e, "SCAN 0")), ("0".to_string(), vec![]));
        let expected: Vec<String> = (0..250).map(|i| format!("key:{i}")).collect();
        for key in &expected {
            run(&e, &format!("SET {key} v"));
        }
        let expected = strings(&expected.iter().map(String::as_str).collect::<Vec<_>>());
        // Every key exactly once, whatever the batch size.
        assert_eq!(scan_all(&e, NOW, ""), expected);
        assert_eq!(scan_all(&e, NOW, "COUNT 1"), expected);
        assert_eq!(scan_all(&e, NOW, "count 7"), expected);
        assert_eq!(scan_all(&e, NOW, "COUNT 250"), expected);
        assert_eq!(scan_all(&e, NOW, "COUNT 9223372036854775807"), expected);

        // The default COUNT is 10 and the first call does not finish.
        let (cursor, batch) = scan_reply(run(&e, "SCAN 0"));
        assert_ne!(cursor, "0");
        assert_eq!(batch.len(), 10);
        let (_, batch) = scan_reply(run(&e, "SCAN 0 COUNT 25"));
        assert_eq!(batch.len(), 25);
        // One call can cover everything.
        let (cursor, batch) = scan_reply(run(&e, "SCAN 0 COUNT 1000"));
        assert_eq!(cursor, "0");
        assert_eq!(batch, expected);
    }

    #[test]
    fn scan_match_and_type() {
        let e = engine();
        for i in 0..60 {
            run(&e, &format!("SET str:{i} v"));
        }
        for i in 0..5 {
            let key = Bytes::from(format!("list:{i}"));
            e.store().lock(&key).set(&key, Value::List([Bytes::from("a")].into()), None);
        }
        assert_eq!(scan_all(&e, NOW, "MATCH list:*").len(), 5);
        assert_eq!(scan_all(&e, NOW, "MATCH str:?"), strings(&[
            "str:0", "str:1", "str:2", "str:3", "str:4", "str:5", "str:6", "str:7", "str:8", "str:9",
        ]));
        assert_eq!(scan_all(&e, NOW, "MATCH * COUNT 3").len(), 65);
        assert_eq!(scan_all(&e, NOW, "MATCH nothing*"), Vec::<String>::new());
        assert_eq!(scan_all(&e, NOW, "TYPE list COUNT 4").len(), 5);
        assert_eq!(scan_all(&e, NOW, "TYPE LIST").len(), 5);
        assert_eq!(scan_all(&e, NOW, "type string").len(), 60);
        assert_eq!(scan_all(&e, NOW, "TYPE hash"), Vec::<String>::new());
        // An unknown type is not an error in Redis; nothing matches it.
        assert_eq!(scan_all(&e, NOW, "TYPE bogus"), Vec::<String>::new());
        assert_eq!(
            scan_all(&e, NOW, "MATCH *:1* TYPE list COUNT 2"),
            strings(&["list:1"])
        );
        // A repeated option replaces the earlier one.
        assert_eq!(
            scan_all(&e, NOW, "MATCH str:* MATCH list:3 COUNT 1 COUNT 100"),
            strings(&["list:3"])
        );
        // COUNT bounds the keys examined, so filtered calls return few keys.
        let (cursor, batch) = scan_reply(run(&e, "SCAN 0 MATCH list:* COUNT 10"));
        assert_ne!(cursor, "0");
        assert!(batch.len() <= 5);
    }

    #[test]
    fn scan_skips_expired_keys() {
        let e = engine();
        for i in 0..30 {
            run(&e, &format!("SET live:{i} v"));
            run(&e, &format!("SET dead:{i} v PX 100"));
        }
        assert_eq!(scan_all(&e, NOW + 99, "COUNT 4").len(), 60);
        let later = scan_all(&e, NOW + 100, "COUNT 4");
        assert_eq!(later.len(), 30);
        assert!(later.iter().all(|key| key.starts_with("live:")));
    }

    #[test]
    fn scan_returns_keys_that_exist_throughout_despite_changes() {
        let e = engine();
        let stable: Vec<String> = (0..100).map(|i| format!("stable:{i}")).collect();
        for key in &stable {
            run(&e, &format!("SET {key} v"));
        }
        let mut seen = Vec::new();
        let mut cursor = "0".to_string();
        let mut round = 1;
        loop {
            let (next, batch) = scan_reply(run(&e, &format!("SCAN {cursor} COUNT 3")));
            seen.extend(batch.into_iter().filter(|key| key.starts_with("stable:")));
            if next == "0" {
                break;
            }
            cursor = next;
            for i in 0..20 {
                run(&e, &format!("SET churn:{round}:{i} v"));
                run(&e, &format!("DEL churn:{}:{i}", round - 1));
            }
            round += 1;
        }
        seen.sort();
        assert_eq!(seen, strings(&stable.iter().map(String::as_str).collect::<Vec<_>>()));
    }

    #[test]
    fn scan_errors() {
        let e = engine();
        run(&e, "SET k v");
        assert!(is_error(&run(&e, "SCAN"), "ERR wrong number of arguments for 'scan' command"));
        for bad in ["abc", "-1", "18446744073709551616", "1.5", "0x10"] {
            assert_eq!(run(&e, &format!("SCAN {bad}")), Resp::error("ERR invalid cursor"), "{bad}");
        }
        for bad in [&b"0 "[..], b"", b" ", b"-", b"+-0", b"\x00", b"\xa00", b"-9223372036854775808"] {
            assert_eq!(raw(&e, &[b"SCAN", bad]), Resp::error("ERR invalid cursor"), "{bad:?}");
        }
        for bad in ["COUNT 0", "COUNT -1", "MATCH", "COUNT 5 MATCH", "TYPE", "BOGUS x", "k"] {
            assert_eq!(run(&e, &format!("SCAN 0 {bad}")), Resp::error("ERR syntax error"), "{bad}");
        }
        assert!(is_error(&run(&e, "SCAN 0 COUNT abc"), NOT_INTEGER));
        assert!(is_error(&run(&e, "SCAN 0 COUNT 1.5"), NOT_INTEGER));
        // The cursor is checked first.
        assert_eq!(run(&e, "SCAN abc COUNT 0"), Resp::error("ERR invalid cursor"));
    }

    #[test]
    fn scan_cursor_is_read_like_strtoull() {
        // Checked against Redis 8.12.2.
        for (text, value) in [
            (&b"0"[..], 0),
            (b" 0", 0),
            (b"\t\n\x0b\x0c\r 7", 7),
            (b"0\x00zz", 0),
            (b"+0", 0),
            (b"-0", 0),
            (b" -0", 0),
            (b"007", 7),
            (b" +5", 5),
            (b"-01", u64::MAX),
            (b"-9223372036854775809", 9223372036854775807),
            (b"-9717045268021300630", 8729698805688250986),
            (b"18446744073709551615", u64::MAX),
            (b"-18446744073709551615", 1),
        ] {
            assert_eq!(parse_cursor(text), Some(value), "{text:?}");
        }
        for text in [
            &b"-1"[..],
            b"-9223372036854775808",
            b"18446744073709551616",
            b"-18446744073709551616",
            b"0 ",
            b"",
            b" ",
            b"-",
            b"+",
            b"+-0",
            b"--1",
            b"0x1",
            b"1e3",
            b"\x00",
            b"\xa00",
        ] {
            assert_eq!(parse_cursor(text), None, "{text:?}");
        }
    }

    #[test]
    fn scan_option_names_and_type_stop_at_nul() {
        let e = engine();
        run(&e, "SET k v");
        let all = Resp::Array(vec![bulk("0"), bulks(&["k"])]);
        assert_eq!(raw(&e, &[b"SCAN", b"0", b"count\x00x", b"5"]), all);
        assert_eq!(raw(&e, &[b"SCAN", b"0", b"TYPE", b"STRING\x00x"]), all);
        assert_eq!(raw(&e, &[b"FLUSHALL", b"sync\x00"]), Resp::ok());
        assert_eq!(run(&e, "DBSIZE"), Resp::Integer(0));
    }

    #[test]
    fn scan_accepts_any_numeric_cursor() {
        let e = engine();
        for i in 0..20 {
            run(&e, &format!("SET k{i} v"));
        }
        // A cursor past the end finishes at once.
        assert_eq!(scan_reply(run(&e, "SCAN 18446744073709551615")), ("0".to_string(), vec![]));
        // Redis tolerates a plus sign and leading zeros.
        assert_eq!(scan_reply(run(&e, "SCAN +0 COUNT 100")).1.len(), 20);
        assert_eq!(scan_reply(run(&e, "SCAN 00 COUNT 100")).1.len(), 20);
        // A made-up cursor is not an error and the walk from it still ends.
        let (mut cursor, _) = scan_reply(run(&e, "SCAN 12345"));
        let mut calls = 0;
        while cursor != "0" {
            cursor = scan_reply(run(&e, &format!("SCAN {cursor}"))).0;
            calls += 1;
            assert!(calls < 100);
        }
    }

    #[test]
    fn flushdb_and_flushall() {
        for command in ["FLUSHDB", "FLUSHALL"] {
            let lower = command.to_lowercase();
            let e = engine();
            assert_eq!(run(&e, command), Resp::ok());
            for mode in ["", "ASYNC", "SYNC", "async", "sync"] {
                run(&e, "MSET a 1 b 2 c 3");
                run(&e, "SET d 4 EX 100");
                e.store().lock(b"l").set(b"l", Value::List([Bytes::from("a")].into()), None);
                assert_eq!(run(&e, &format!("{command} {mode}")), Resp::ok(), "{mode}");
                assert_eq!(run(&e, "DBSIZE"), Resp::Integer(0));
                assert_eq!(run(&e, "KEYS *"), Resp::Array(vec![]));
                assert_eq!(run(&e, "GET a"), Resp::Null);
                assert_eq!(run(&e, &format!("{lower} {mode}")), Resp::ok());
            }
            // Redis answers a bad or extra argument with a syntax error, and
            // flushes nothing.
            run(&e, "SET a 1");
            assert_eq!(run(&e, &format!("{command} bogus")), Resp::error("ERR syntax error"));
            assert_eq!(run(&e, &format!("{command} ASYNC SYNC")), Resp::error("ERR syntax error"));
            assert_eq!(run(&e, "GET a"), bulk("1"));
        }
    }

    // ------------------------------------------------------ unlink, touch

    #[test]
    fn unlink_is_del() {
        let e = engine();
        assert_eq!(run(&e, "UNLINK missing"), Resp::Integer(0));
        run(&e, "MSET a 1 b 2");
        assert_eq!(run(&e, "UNLINK a missing b"), Resp::Integer(2));
        assert_eq!(run(&e, "EXISTS a b"), Resp::Integer(0));
        // A repeated key counts once, as it does for DEL.
        run(&e, "SET d v");
        assert_eq!(run(&e, "UNLINK d d d"), Resp::Integer(1));
        // Any type goes.
        run(&e, "RPUSH l a");
        assert_eq!(run(&e, "UNLINK l"), Resp::Integer(1));
        assert_eq!(run(&e, "TYPE l"), Resp::simple("none"));
        // An expired key was already gone.
        run(&e, "SET gone v PX 10");
        assert_eq!(run_at(&e, NOW + 10, "UNLINK gone"), Resp::Integer(0));
        assert_eq!(
            run(&e, "unlink"),
            Resp::error("ERR wrong number of arguments for 'unlink' command")
        );
    }

    #[test]
    fn touch_counts_the_keys_that_exist() {
        let e = engine();
        assert_eq!(run(&e, "TOUCH missing"), Resp::Integer(0));
        run(&e, "SET a 1");
        assert_eq!(run(&e, "TOUCH a"), Resp::Integer(1));
        // Duplicates are counted, as EXISTS counts them.
        assert_eq!(run(&e, "TOUCH a a missing a"), Resp::Integer(3));
        // Any type counts, and touching changes nothing.
        e.store().lock(b"l").set(b"l", Value::List([Bytes::from("a")].into()), None);
        assert_eq!(run(&e, "TOUCH l a missing"), Resp::Integer(2));
        assert_eq!(run(&e, "TYPE l"), Resp::simple("list"));
        // An expired key is gone, whether or not it was swept.
        run(&e, "SET gone v PX 10");
        assert_eq!(run_at(&e, NOW + 10, "TOUCH gone"), Resp::Integer(0));
        assert_eq!(run(&e, "touch"), Resp::error("ERR wrong number of arguments for 'touch' command"));
    }

    // ------------------------------------------------------ expireat family

    #[test]
    fn expireat_sets_an_absolute_deadline() {
        let e = engine();
        assert_eq!(run(&e, "EXPIREAT missing 1800000000"), Resp::Integer(0));
        assert_eq!(run(&e, "PEXPIREAT missing 1800000000000"), Resp::Integer(0));
        // Commands run at `NOW`, which is 1000 s.
        run(&e, "SET k v");
        assert_eq!(run(&e, "EXPIREAT k 1100"), Resp::Integer(1));
        assert_eq!(run(&e, "TTL k"), Resp::Integer(100));
        assert_eq!(run(&e, "EXPIRETIME k"), Resp::Integer(1100));
        assert_eq!(run(&e, "PEXPIRETIME k"), Resp::Integer(1_100_000));
        assert_eq!(run_at(&e, NOW + 99_999, "GET k"), bulk("v"));
        assert_eq!(run_at(&e, NOW + 100_000, "GET k"), Resp::Null);

        // A deadline already reached deletes the key and still reports 1.
        run(&e, "SET k v");
        assert_eq!(run(&e, "EXPIREAT k 1000"), Resp::Integer(1));
        assert_eq!(run(&e, "EXISTS k"), Resp::Integer(0));
        run(&e, "SET k v");
        assert_eq!(run(&e, "PEXPIREAT k 999999"), Resp::Integer(1));
        assert_eq!(run(&e, "EXISTS k"), Resp::Integer(0));
        assert_eq!(run(&e, "EXPIREAT k 1100"), Resp::Integer(0));

        // The expiry is type-independent, as EXPIRE's is.
        e.store().lock(b"l").set(b"l", Value::List([Bytes::from("a")].into()), None);
        assert_eq!(run(&e, "EXPIREAT l 1100"), Resp::Integer(1));
        assert_eq!(run(&e, "TTL l"), Resp::Integer(100));
    }

    #[test]
    fn expireat_options() {
        let e = engine();
        run(&e, "SET k v");
        // NX applies only without a deadline, XX only with one.
        assert_eq!(run(&e, "EXPIREAT k 1100 NX"), Resp::Integer(1));
        assert_eq!(run(&e, "EXPIREAT k 1200 NX"), Resp::Integer(0));
        assert_eq!(run(&e, "EXPIREAT k 1200 XX"), Resp::Integer(1));
        assert_eq!(run(&e, "EXPIRETIME k"), Resp::Integer(1200));
        // GT and LT compare the deadlines.
        assert_eq!(run(&e, "EXPIREAT k 1100 GT"), Resp::Integer(0));
        assert_eq!(run(&e, "EXPIREAT k 1300 GT"), Resp::Integer(1));
        assert_eq!(run(&e, "EXPIREAT k 1400 LT"), Resp::Integer(0));
        assert_eq!(run(&e, "EXPIREAT k 1100 lt"), Resp::Integer(1));
        // A key with no deadline counts as living for ever: GT never applies
        // to it and LT always does.
        run(&e, "SET plain v");
        assert_eq!(run(&e, "EXPIREAT plain 1100 GT"), Resp::Integer(0));
        assert_eq!(run(&e, "EXPIREAT plain 1100 LT"), Resp::Integer(1));
        assert_eq!(run(&e, "PEXPIREAT plain 1200000 NX"), Resp::Integer(0));
        assert_eq!(run(&e, "PEXPIREAT plain 1200000 XX"), Resp::Integer(1));
        assert_eq!(run(&e, "PEXPIRETIME plain"), Resp::Integer(1_200_000));
        // A past deadline still has to pass the option to take effect.
        assert_eq!(run(&e, "EXPIREAT plain 500 GT"), Resp::Integer(0));
        assert_eq!(run(&e, "EXISTS plain"), Resp::Integer(1));
        assert_eq!(run(&e, "EXPIREAT plain 500 LT"), Resp::Integer(1));
        assert_eq!(run(&e, "EXISTS plain"), Resp::Integer(0));
    }

    #[test]
    fn expireat_errors() {
        let e = engine();
        run(&e, "SET k v");
        for line in ["EXPIREAT k 1100 NX XX", "EXPIREAT k 1100 NX GT", "EXPIREAT k 1100 NX LT"] {
            assert_eq!(
                run(&e, line),
                Resp::error("ERR NX and XX, GT or LT options at the same time are not compatible"),
                "{line}"
            );
        }
        assert_eq!(
            run(&e, "EXPIREAT k 1100 GT LT"),
            Resp::error("ERR GT and LT options at the same time are not compatible")
        );
        assert_eq!(
            run(&e, "PEXPIREAT k 1100 BOGUS"),
            Resp::error("ERR Unsupported option BOGUS")
        );
        // Options are read before the time, as EXPIRE reads them.
        assert_eq!(
            run(&e, "EXPIREAT k abc BOGUS"),
            Resp::error("ERR Unsupported option BOGUS")
        );
        for bad in ["abc", "1.5", "+1100", "01100", "9223372036854775808"] {
            assert!(is_error(&run(&e, &format!("EXPIREAT k {bad}")), NOT_INTEGER), "{bad}");
        }
        assert!(is_error(&raw(&e, &[b"EXPIREAT", b"k", b""]), NOT_INTEGER));
        // A time whose conversion to milliseconds overflows is refused before
        // the key is looked up, as Redis does.
        for bad in ["9223372036854776", "9223372036854775807", "-9223372036854776"] {
            for key in ["k", "missing"] {
                assert_eq!(
                    run(&e, &format!("EXPIREAT {key} {bad}")),
                    Resp::error("ERR invalid expire time in 'expireat' command"),
                    "{key} {bad}"
                );
            }
        }
        // PEXPIREAT takes the milliseconds as they are, so nothing overflows.
        assert_eq!(run(&e, "PEXPIREAT k 9223372036854775807"), Resp::Integer(1));
        assert_eq!(run(&e, "PEXPIRETIME k"), Resp::Integer(i64::MAX));
        assert_eq!(run(&e, "PEXPIREAT k -9223372036854775808"), Resp::Integer(1));
        assert_eq!(run(&e, "EXISTS k"), Resp::Integer(0));
        // -9223372036854775 seconds is the smallest EXPIREAT that fits.
        run(&e, "SET k v");
        assert_eq!(run(&e, "EXPIREAT k -9223372036854775"), Resp::Integer(1));
        assert_eq!(run(&e, "EXISTS k"), Resp::Integer(0));

        for (line, name) in [
            ("EXPIREAT", "expireat"),
            ("EXPIREAT k", "expireat"),
            ("PEXPIREAT", "pexpireat"),
            ("PEXPIREAT k", "pexpireat"),
            ("EXPIRETIME", "expiretime"),
            ("EXPIRETIME a b", "expiretime"),
            ("PEXPIRETIME", "pexpiretime"),
            ("PEXPIRETIME a b", "pexpiretime"),
        ] {
            assert_eq!(
                run(&e, line),
                Resp::error(format!("ERR wrong number of arguments for '{name}' command")),
                "{line}"
            );
        }
    }

    #[test]
    fn expiretime_rounds_seconds_to_the_nearest() {
        let e = engine();
        assert_eq!(run(&e, "EXPIRETIME missing"), Resp::Integer(-2));
        assert_eq!(run(&e, "PEXPIRETIME missing"), Resp::Integer(-2));
        run(&e, "SET k v");
        assert_eq!(run(&e, "EXPIRETIME k"), Resp::Integer(-1));
        assert_eq!(run(&e, "PEXPIRETIME k"), Resp::Integer(-1));
        // Checked against Redis 8.12.2: a deadline 499 ms into a second is
        // reported as that second and 500 ms into one as the next.
        for (deadline, seconds) in [
            (1800000000499i64, 1800000000),
            (1800000000500, 1800000001),
            (1800000000999, 1800000001),
            (1800000001000, 1800000001),
        ] {
            run(&e, "SET k v");
            assert_eq!(run(&e, &format!("PEXPIREAT k {deadline}")), Resp::Integer(1));
            assert_eq!(run(&e, "PEXPIRETIME k"), Resp::Integer(deadline));
            assert_eq!(run(&e, "EXPIRETIME k"), Resp::Integer(seconds), "{deadline}");
        }
    }

    // ---------------------------------------------------------- server

    #[test]
    fn select() {
        let e = engine();
        assert_eq!(run(&e, "SELECT 0"), Resp::ok());
        for index in ["2147483648", "-2147483649", "9223372036854775807"] {
            assert_eq!(
                run(&e, &format!("SELECT {index}")),
                Resp::error(
                    "ERR value is out of range, value must between -2147483648 and 2147483647"
                ),
                "{index}"
            );
        }
        // (Which database a connection is in is the server's to keep: here
        // the index is only checked.)
        for index in ["1", "15"] {
            assert_eq!(run(&e, &format!("SELECT {index}")), Resp::ok(), "{index}");
        }
        for index in ["16", "-1", "2147483647"] {
            assert_eq!(
                run(&e, &format!("SELECT {index}")),
                Resp::error("ERR DB index is out of range"),
                "{index}"
            );
        }
        for index in ["abc", "1.5", "99999999999999999999"] {
            assert_eq!(
                run(&e, &format!("SELECT {index}")),
                Resp::error("ERR value is not an integer or out of range"),
                "{index}"
            );
        }
        assert!(is_error(&run(&e, "SELECT"), "ERR wrong number of arguments for 'select' command"));
        assert!(is_error(&run(&e, "SELECT 0 1"), "ERR wrong number of arguments for 'select'"));
    }

    fn info_text(e: &Engine, now: u64, line: &str) -> String {
        match run_at(e, now, line) {
            Resp::Bulk(text) => String::from_utf8(text.to_vec()).unwrap(),
            other => panic!("INFO did not return a bulk string: {other:?}"),
        }
    }

    #[test]
    fn info_has_server_and_keyspace_sections() {
        let e = engine();
        let text = info_text(&e, NOW, "INFO");
        assert!(text.starts_with("# Server\r\nredis_version:"));
        assert!(text.contains("\r\nredis_mode:standalone\r\n"));
        // Sections are separated by a blank line; an empty database has a
        // Keyspace heading and no db0 line.
        assert!(text.ends_with("\r\n\r\n# Keyspace\r\n"), "{text:?}");
        // Every line is a heading, blank, or `key:value`.
        for line in text.split("\r\n") {
            assert!(line.is_empty() || line.starts_with("# ") || line.contains(':'), "{line:?}");
        }
        assert!(!text.replace("\r\n", "").contains(['\r', '\n']));
        // The version must parse as dotted integers, as clients expect.
        let version = text.lines().find_map(|line| line.strip_prefix("redis_version:")).unwrap();
        assert_eq!(version.split('.').filter(|part| part.parse::<u32>().is_ok()).count(), 3);
    }

    #[test]
    fn info_keyspace_has_a_line_for_each_database_that_holds_a_key() {
        let e = engine();
        run_in(&e, 3, "MSET a 1 b 2");
        run_in(&e, 3, "PEXPIRE a 50");
        run_in(&e, 15, "HSET h f 1 g 2");
        run_in(&e, 15, "HPEXPIRE h 50 FIELDS 1 f");
        run_in(&e, 15, "SET gone v PX 10");
        run(&e, "SET zero 0");
        let keyspace = |now: u64, db: u32| {
            let args = [Bytes::from("INFO"), Bytes::from("keyspace")];
            match e.execute_in(db, &args, now) {
                Resp::Bulk(text) => String::from_utf8(text.to_vec()).unwrap(),
                other => panic!("{other:?}"),
            }
        };
        // The same from whichever database it is asked in, lowest first.
        for db in [0, 3, 9] {
            assert_eq!(
                keyspace(NOW, db),
                "# Keyspace\r\n\
                 db0:keys=1,expires=0,avg_ttl=0,subexpiry=0\r\n\
                 db3:keys=2,expires=1,avg_ttl=50,subexpiry=0\r\n\
                 db15:keys=2,expires=1,avg_ttl=10,subexpiry=1\r\n"
            );
        }
        // What has expired counts in no database. (The hash is listed under
        // `subexpiry` until its expired field has been taken out of it.)
        assert_eq!(
            keyspace(NOW + 60, 0),
            "# Keyspace\r\n\
             db0:keys=1,expires=0,avg_ttl=0,subexpiry=0\r\n\
             db3:keys=1,expires=0,avg_ttl=0,subexpiry=0\r\n\
             db15:keys=1,expires=0,avg_ttl=0,subexpiry=1\r\n"
        );
        run_in(&e, 7, "SWAPDB 0 15");
        run_in(&e, 3, "FLUSHDB");
        assert_eq!(
            keyspace(NOW, 0),
            "# Keyspace\r\n\
             db0:keys=2,expires=1,avg_ttl=10,subexpiry=1\r\n\
             db15:keys=1,expires=0,avg_ttl=0,subexpiry=0\r\n"
        );
        run_in(&e, 15, "MOVE zero 4");
        assert_eq!(run_in(&e, 15, "DBSIZE"), Resp::Integer(0));
        assert_eq!(run_in(&e, 4, "DBSIZE"), Resp::Integer(1));
        run_in(&e, 9, "FLUSHALL");
        assert_eq!(keyspace(NOW, 0), "# Keyspace\r\n");
    }

    #[test]
    fn move_takes_a_key_with_its_expiry_to_another_database() {
        let e = engine();
        let same = "ERR source and destination objects are the same";
        let range = "ERR DB index is out of range";
        let not_integer = "ERR value is not an integer or out of range";
        let not_int = "ERR value is out of range, value must between -2147483648 and 2147483647";
        // The index is read, and compared with the connection's database,
        // before the key is looked at.
        for (line, expected) in [
            ("MOVE missing 0", same),
            ("MOVE missing 16", range),
            ("MOVE missing -1", range),
            ("MOVE missing abc", not_integer),
            ("MOVE missing 1.0", not_integer),
            ("MOVE missing +1", not_integer),
            ("MOVE missing 99999999999", not_int),
            ("MOVE", "ERR wrong number of arguments for 'move' command"),
            ("MOVE k", "ERR wrong number of arguments for 'move' command"),
            ("MOVE k 1 2", "ERR wrong number of arguments for 'move' command"),
        ] {
            assert_eq!(run(&e, line), Resp::error(expected), "{line}");
        }
        assert_eq!(run_in(&e, 5, "MOVE missing 5"), Resp::error(same));
        assert_eq!(run(&e, "MOVE missing 1"), Resp::Integer(0));
        run(&e, "RPUSH l a b");
        run(&e, "PEXPIRE l 500");
        assert_eq!(run(&e, "MOVE l 2"), Resp::Integer(1));
        assert_eq!(run(&e, "EXISTS l"), Resp::Integer(0));
        assert_eq!(run_in(&e, 2, "LRANGE l 0 -1"), Resp::Array(vec![bulk("a"), bulk("b")]));
        assert_eq!(run_in(&e, 2, "PTTL l"), Resp::Integer(500));
        // A key of that name in the way: nothing moves, either way.
        run(&e, "SET l other");
        assert_eq!(run(&e, "MOVE l 2"), Resp::Integer(0));
        assert_eq!(run_in(&e, 2, "MOVE l 0"), Resp::Integer(0));
        assert_eq!(run(&e, "GET l"), bulk("other"));
        // Unless it has expired; and an expired key is not there to move.
        assert_eq!(run_at(&e, NOW + 500, "MOVE l 2"), Resp::Integer(1));
        assert_eq!(run_in(&e, 2, "GET l"), bulk("other"));
        run_in(&e, 2, "PEXPIRE l 100");
        let args = [Bytes::from("MOVE"), Bytes::from("l"), Bytes::from("0")];
        assert_eq!(e.execute_in(2, &args, NOW + 100), Resp::Integer(0));
        assert_eq!(run(&e, "DBSIZE"), Resp::Integer(0));
        assert_eq!(e.execute_in(2, &[Bytes::from("DBSIZE")], NOW + 100), Resp::Integer(0));
    }

    #[test]
    fn swapdb_exchanges_two_databases() {
        let e = engine();
        for (line, expected) in [
            ("SWAPDB", "ERR wrong number of arguments for 'swapdb' command"),
            ("SWAPDB 0", "ERR wrong number of arguments for 'swapdb' command"),
            ("SWAPDB 0 1 2", "ERR wrong number of arguments for 'swapdb' command"),
            ("SWAPDB a 0", "ERR invalid first DB index"),
            ("SWAPDB a b", "ERR invalid first DB index"),
            ("SWAPDB 99999999999 0", "ERR invalid first DB index"),
            ("SWAPDB 0 b", "ERR invalid second DB index"),
            ("SWAPDB 0 99999999999", "ERR invalid second DB index"),
            ("SWAPDB 16 b", "ERR invalid second DB index"),
            ("SWAPDB 0 16", "ERR DB index is out of range"),
            ("SWAPDB 16 0", "ERR DB index is out of range"),
            ("SWAPDB -1 0", "ERR DB index is out of range"),
            ("SWAPDB 16 16", "ERR DB index is out of range"),
        ] {
            assert_eq!(run(&e, line), Resp::error(expected), "{line}");
        }
        run(&e, "SET k zero");
        run(&e, "SET only0 x PX 500");
        run_in(&e, 1, "SET k one");
        assert_eq!(run(&e, "SWAPDB 0 0"), Resp::ok());
        assert_eq!(run(&e, "GET k"), bulk("zero"));
        // From a database that is neither.
        assert_eq!(run_in(&e, 9, "SWAPDB 1 0"), Resp::ok());
        assert_eq!(run(&e, "GET k"), bulk("one"));
        assert_eq!(run(&e, "DBSIZE"), Resp::Integer(1));
        assert_eq!(run_in(&e, 1, "GET k"), bulk("zero"));
        assert_eq!(run_in(&e, 1, "PTTL only0"), Resp::Integer(500));
        // With an empty database.
        assert_eq!(run(&e, "SWAPDB 1 8"), Resp::ok());
        assert_eq!(run_in(&e, 1, "DBSIZE"), Resp::Integer(0));
        assert_eq!(run_in(&e, 8, "DBSIZE"), Resp::Integer(2));
    }

    #[test]
    fn info_keyspace_counts_live_keys_and_expiries() {
        let e = engine();
        assert_eq!(info_text(&e, NOW, "INFO keyspace"), "# Keyspace\r\n");
        run(&e, "MSET a 1 b 2 c 3");
        run(&e, "SET d 4 EX 100");
        run(&e, "SET e 5 PX 50");
        assert_eq!(
            info_text(&e, NOW, "INFO keyspace"),
            "# Keyspace\r\ndb0:keys=5,expires=2,avg_ttl=50025,subexpiry=0\r\n"
        );
        // An expired key counts for neither number, swept or not.
        assert_eq!(
            info_text(&e, NOW + 50, "INFO KEYSPACE"),
            "# Keyspace\r\ndb0:keys=4,expires=1,avg_ttl=99950,subexpiry=0\r\n"
        );
        run(&e, "PERSIST d");
        assert_eq!(
            info_text(&e, NOW + 50, "INFO Keyspace"),
            "# Keyspace\r\ndb0:keys=4,expires=0,avg_ttl=0,subexpiry=0\r\n"
        );
        // Hashes that have a field with an expiry of its own, until the
        // last such field has expired or lost it.
        run_at(&e, NOW + 50, "HSET h f 1 g 2");
        run_at(&e, NOW + 50, "HSET lone f 1");
        run_at(&e, NOW + 50, "HPEXPIRE h 10 FIELDS 1 f");
        run_at(&e, NOW + 50, "HPEXPIRE h 20 FIELDS 1 g");
        run_at(&e, NOW + 50, "HPEXPIRE lone 10 FIELDS 1 f");
        for (later, line) in [
            (59, "db0:keys=6,expires=0,avg_ttl=0,subexpiry=2"),
            (60, "db0:keys=5,expires=0,avg_ttl=0,subexpiry=1"),
            (70, "db0:keys=4,expires=0,avg_ttl=0,subexpiry=0"),
        ] {
            assert_eq!(info_text(&e, NOW + later, "INFO keyspace"), format!("# Keyspace\r\n{line}\r\n"));
        }
        run_at(&e, NOW + 50, "FLUSHALL");
        assert_eq!(info_text(&e, NOW + 50, "INFO keyspace"), "# Keyspace\r\n");
    }

    #[test]
    fn info_section_arguments() {
        let e = engine();
        run(&e, "SET a 1");
        // What INFO prints, but for the lines that read the clock, the
        // processor time or the memory of the process, which move between
        // two calls.
        let info_text = |e: &Engine, now: u64, line: &str| {
            let text = info_text(e, now, line);
            let moving = ["server_time_usec:", "uptime_in_", "used_cpu_", "used_memory"];
            let steady: Vec<&str> = text
                .split_inclusive("\r\n")
                .filter(|line| !moving.iter().any(|field| line.starts_with(field)))
                .collect();
            steady.concat()
        };
        let everything = info_text(&e, NOW, "INFO");
        for all in ["INFO all", "INFO DEFAULT", "INFO everything", "INFO keyspace all"] {
            assert_eq!(info_text(&e, NOW, all), everything, "{all}");
        }
        let server = info_text(&e, NOW, "INFO server");
        let keyspace = "# Keyspace\r\ndb0:keys=1,expires=0,avg_ttl=0,subexpiry=0\r\n";
        assert!(everything.starts_with(&server) && everything.ends_with(keyspace));
        assert_eq!(info_text(&e, NOW, "INFO server keyspace"), format!("{server}\r\n{keyspace}"));
        assert_eq!(info_text(&e, NOW, "INFO keyspace server"), format!("{server}\r\n{keyspace}"));
        assert!(server.starts_with("# Server\r\n") && !server.contains("# Keyspace"));
        assert!(server.ends_with("\r\n") && !server.ends_with("\r\n\r\n"));
        assert_eq!(info_text(&e, NOW, "INFO SERVER server"), server);
        assert_eq!(
            info_text(&e, NOW, "INFO keyspace bogus"),
            "# Keyspace\r\ndb0:keys=1,expires=0,avg_ttl=0,subexpiry=0\r\n"
        );
        // An unknown section is an empty reply, not an error.
        assert_eq!(info_text(&e, NOW, "INFO bogus"), "");
    }

    #[test]
    fn client() {
        let e = engine();
        assert_eq!(run(&e, "CLIENT SETNAME conn-1"), Resp::ok());
        assert_eq!(run(&e, "client setname conn-1"), Resp::ok());
        // No per-connection state yet: the name is not remembered.
        assert_eq!(run(&e, "CLIENT GETNAME"), Resp::Null);
        assert!(matches!(run(&e, "CLIENT ID"), Resp::Integer(id) if id > 0));
        assert_eq!(run(&e, "CLIENT SETINFO lib-name redis-py"), Resp::ok());
        assert_eq!(run(&e, "CLIENT SETINFO LIB-VER 5.0.1"), Resp::ok());
        let clear = [Bytes::from("CLIENT"), Bytes::from("SETNAME"), Bytes::new()];
        assert_eq!(e.execute_at(&clear, NOW), Resp::ok());

        let spaced = |subcommand: &[&str]| {
            let mut args: Vec<Bytes> = vec![Bytes::from("CLIENT")];
            args.extend(subcommand.iter().map(|part| Bytes::copy_from_slice(part.as_bytes())));
            e.execute_at(&args, NOW)
        };
        assert_eq!(
            spaced(&["SETNAME", "a b"]),
            Resp::error("ERR Client names cannot contain spaces, newlines or special characters.")
        );
        assert!(is_error(&spaced(&["SETNAME", "a\nb"]), "ERR Client names cannot contain"));
        assert_eq!(
            spaced(&["SETINFO", "lib-name", "a b"]),
            Resp::error("ERR lib-name cannot contain spaces, newlines or special characters.")
        );
        assert_eq!(
            run(&e, "CLIENT SETINFO bogus x"),
            Resp::error("ERR Unrecognized option 'bogus'")
        );
    }

    /// Byte-exact error texts and NUL handling, checked against Redis 8.12.2.
    #[test]
    fn client_reads_arguments_as_c_strings() {
        let e = engine();
        // The attribute is repeated as the client spelled it.
        assert_eq!(
            raw(&e, &[b"CLIENT", b"SETINFO", b"LIB-NAME", b"a b"]),
            Resp::error("ERR LIB-NAME cannot contain spaces, newlines or special characters.")
        );
        assert_eq!(
            raw(&e, &[b"CLIENT", b"SETINFO", b"Lib-Ver", b"\x7f"]),
            Resp::error("ERR Lib-Ver cannot contain spaces, newlines or special characters.")
        );
        // Values are validated only up to their first NUL.
        for value in [&b"\x00"[..], b"a\x00 b", b"a\x00\xff"] {
            assert_eq!(raw(&e, &[b"CLIENT", b"SETNAME", value]), Resp::ok(), "{value:?}");
            assert_eq!(raw(&e, &[b"CLIENT", b"SETINFO", b"lib-ver", value]), Resp::ok());
        }
        assert_eq!(raw(&e, &[b"CLIENT", b"SETINFO", b"lib-name\x00zz", b"x"]), Resp::ok());
        assert_eq!(
            raw(&e, &[b"CLIENT", b"SETINFO", b"LIB-name\x00\xff", b"a b"]),
            Resp::error("ERR LIB-name cannot contain spaces, newlines or special characters.")
        );
        // Raw bytes are echoed as they are, cut at NUL, CR and LF become
        // spaces except at the end, where they are dropped.
        assert_eq!(
            raw(&e, &[b"CLIENT", b"SETINFO", b"bo\xff\r\nq\r\n", b"x"]),
            Resp::Error(Bytes::from_static(b"ERR Unrecognized option 'bo\xff  q  '"))
        );
        assert_eq!(
            raw(&e, &[b"CLIENT", b"SETINFO", b"bo\x00gus", b"x"]),
            Resp::error("ERR Unrecognized option 'bo'")
        );
        assert_eq!(
            raw(&e, &[b"CLIENT", b"SETNAME\x00x", b"foo"]),
            Resp::error("ERR unknown subcommand 'SETNAME'. Try CLIENT HELP.")
        );
        assert_eq!(
            raw(&e, &[b"CLIENT", b"\xff\r\n"]),
            Resp::Error(Bytes::from_static(b"ERR unknown subcommand '\xff  '. Try CLIENT HELP."))
        );
        let long = "x".repeat(200);
        assert_eq!(
            run(&e, &format!("CLIENT {long}")),
            Resp::error(format!("ERR unknown subcommand '{}'. Try CLIENT HELP.", &long[..128]))
        );
    }

    #[test]
    fn client_errors() {
        let e = engine();
        assert_eq!(
            run(&e, "CLIENT"),
            Resp::error("ERR wrong number of arguments for 'client' command")
        );
        for (line, name) in [
            ("CLIENT SETNAME", "client|setname"),
            ("CLIENT SETNAME a b", "client|setname"),
            ("CLIENT GETNAME x", "client|getname"),
            ("CLIENT ID x", "client|id"),
            ("CLIENT SETINFO lib-name", "client|setinfo"),
            ("CLIENT SETINFO", "client|setinfo"),
        ] {
            assert_eq!(
                run(&e, line),
                Resp::error(format!("ERR wrong number of arguments for '{name}' command")),
                "{line}"
            );
        }
        assert_eq!(
            run(&e, "CLIENT bogus"),
            Resp::error("ERR unknown subcommand 'bogus'. Try CLIENT HELP.")
        );
        assert_eq!(
            run(&e, "CLIENT Bogus a b"),
            Resp::error("ERR unknown subcommand 'Bogus'. Try CLIENT HELP.")
        );
    }

    #[test]
    fn commands_of_other_modules_are_not_claimed() {
        let store = Store::new(1);
        for name in ["GET", "LPUSH", "SAVE", "BGSAVE", "SHUTDOWN", "append", "NOPE"] {
            assert!(dispatch(&store, name.as_bytes(), &[], NOW).is_none(), "{name}");
        }
    }

    #[test]
    fn bless_subcommands_errors_and_lifecycle() {
        let e = engine();
        assert_eq!(run(&e, "BLESS"), Resp::error("ERR wrong number of arguments for 'bless' command"));
        assert_eq!(run(&e, "BLESS HELP"), Resp::error("ERR unknown subcommand 'HELP'. Try BLESS HELP."));
        assert_eq!(run(&e, "BLESS BOGUS"), Resp::error("ERR unknown subcommand 'BOGUS'. Try BLESS HELP."));
        assert_eq!(
            raw(&e, &[b"BLESS", b"SET\0x", b"k", b"NO-EVICT"]),
            Resp::error("ERR unknown subcommand 'SET'. Try BLESS HELP.")
        );
        for (line, name) in [
            ("BLESS SET", "bless|set"),
            ("BLESS SET k", "bless|set"),
            ("BLESS SET k NO-EVICT NO-EVICT", "bless|set"),
            ("BLESS CLEAR", "bless|clear"),
            ("BLESS CLEAR k", "bless|clear"),
            ("BLESS CLEAR k NO-EVICT NO-EVICT", "bless|clear"),
            ("BLESS GET", "bless|get"),
            ("BLESS GET a b", "bless|get"),
            ("BLESS SCAN", "bless|scan"),
            ("BLESS SCAN 0", "bless|scan"),
        ] {
            assert_eq!(
                run(&e, line),
                Resp::error(format!("ERR wrong number of arguments for '{name}' command")),
                "{line}"
            );
        }

        // Flag syntax is checked before key existence.
        assert_eq!(run(&e, "BLESS SET missing BOGUS"), Resp::error("ERR syntax error"));
        assert_eq!(run(&e, "BLESS CLEAR missing BOGUS"), Resp::error("ERR syntax error"));
        assert_eq!(run(&e, "BLESS SET missing NO-EVICT"), Resp::error("ERR no such key"));
        assert_eq!(run(&e, "BLESS CLEAR missing NO-EVICT"), Resp::error("ERR no such key"));
        assert_eq!(run(&e, "BLESS GET missing"), Resp::error("ERR no such key"));

        // Every value type can be blessed, and BLESS GET replies with an Array in both RESP2 and RESP3.
        for setup in [
            "SET s 1",
            "RPUSH l a",
            "HSET h f v",
            "SADD st m",
            "ZADD z 1 m",
            "XADD x 1-1 f v",
            "ARSET ar 0 v",
            "VADD vs VALUES 2 1 0 m",
        ] {
            run(&e, setup);
        }
        for key in ["s", "l", "h", "st", "z", "x", "ar", "vs"] {
            assert_eq!(run(&e, &format!("BLESS GET {key}")), bulks(&[]));
            assert_eq!(run(&e, &format!("BLESS SET {key} no-evict")), Resp::Integer(1));
            assert_eq!(run(&e, &format!("BLESS SET {key} NO-EVICT")), Resp::Integer(0));
            let reply = e
                .execute_deferred(&[Bytes::from("BLESS"), Bytes::from("GET"), Bytes::copy_from_slice(key.as_bytes())])
                .0;
            assert_eq!(reply.to_bytes().as_ref(), b"*1\r\n$8\r\nNO-EVICT\r\n");
            assert_eq!(reply.to_bytes3().as_ref(), b"*1\r\n$8\r\nNO-EVICT\r\n");
        }

        // Overwrites preserve blessing; deletions and empty-collection removals clear it.
        run(&e, "SET s 2");
        run(&e, "INCR s");
        run(&e, "MSET s 4");
        run(&e, "SETEX s 100 5");
        assert_eq!(run(&e, "BLESS GET s"), bulks(&["NO-EVICT"]));
        assert_eq!(run(&e, "GETDEL s"), bulk("5"));
        assert_eq!(run(&e, "BLESS GET s"), Resp::error("ERR no such key"));
        run(&e, "SET s fresh");
        assert_eq!(run(&e, "BLESS GET s"), bulks(&[]));

        assert_eq!(run(&e, "LPOP l"), bulk("a"));
        run(&e, "RPUSH l b");
        assert_eq!(run(&e, "BLESS GET l"), bulks(&[]));

        assert_eq!(run(&e, "HDEL h f"), Resp::Integer(1));
        run(&e, "HSET h f v2");
        assert_eq!(run(&e, "BLESS GET h"), bulks(&[]));

        assert_eq!(run(&e, "SREM st m"), Resp::Integer(1));
        run(&e, "SADD st m2");
        assert_eq!(run(&e, "BLESS GET st"), bulks(&[]));

        assert_eq!(run(&e, "ZREM z m"), Resp::Integer(1));
        run(&e, "ZADD z 1 m2");
        assert_eq!(run(&e, "BLESS GET z"), bulks(&[]));

        assert_eq!(run(&e, "ARDEL ar 0"), Resp::Integer(1));
        run(&e, "ARSET ar 0 v2");
        assert_eq!(run(&e, "BLESS GET ar"), bulks(&[]));

        assert_eq!(run(&e, "VREM vs m"), Resp::Integer(1));
        run(&e, "VADD vs VALUES 2 1 0 m2");
        assert_eq!(run(&e, "BLESS GET vs"), bulks(&[]));

        // RENAME, RENAMENX, COPY, MOVE, RESTORE.
        run(&e, "FLUSHALL");
        run(&e, "SET k1 v1");
        run(&e, "BLESS SET k1 NO-EVICT");
        run(&e, "COPY k1 k2");
        assert_eq!(run(&e, "BLESS GET k2"), bulks(&["NO-EVICT"]));
        run(&e, "SET plain p");
        run(&e, "COPY plain k2 REPLACE");
        assert_eq!(run(&e, "BLESS GET k2"), bulks(&[]));
        run(&e, "BLESS SET k2 NO-EVICT");
        run(&e, "RENAME plain k2");
        assert_eq!(run(&e, "BLESS GET k2"), bulks(&[]));
        run(&e, "RENAMENX k1 k3");
        assert_eq!(run(&e, "BLESS GET k3"), bulks(&["NO-EVICT"]));
        run(&e, "MOVE k3 1");
        assert_eq!(e.execute_in(1, &[Bytes::from("BLESS"), Bytes::from("GET"), Bytes::from("k3")], NOW), bulks(&["NO-EVICT"]));

        run(&e, "SET src hello");
        run(&e, "BLESS SET src NO-EVICT");
        let Resp::Bulk(payload) = run(&e, "DUMP src") else { panic!("expected dump") };
        e.execute_at(&[Bytes::from("RESTORE"), Bytes::from("rest_new"), Bytes::from("0"), payload.clone()], NOW);
        assert_eq!(run(&e, "BLESS GET rest_new"), bulks(&[]));
        run(&e, "SET rest_rep old");
        run(&e, "BLESS SET rest_rep NO-EVICT");
        e.execute_at(&[Bytes::from("RESTORE"), Bytes::from("rest_rep"), Bytes::from("0"), payload, Bytes::from("REPLACE")], NOW);
        assert_eq!(run(&e, "BLESS GET rest_rep"), bulks(&["NO-EVICT"]));

        // BLESS SCAN validation and scan.
        assert_eq!(run(&e, "BLESS SCAN abc NO-EVICT"), Resp::error("ERR invalid cursor"));
        assert_eq!(run(&e, "BLESS SCAN 0 BOGUS"), Resp::error("ERR syntax error"));
        assert_eq!(run(&e, "BLESS SCAN 0 NO-EVICT COUNT"), Resp::error("ERR syntax error"));
        assert_eq!(run(&e, "BLESS SCAN 0 NO-EVICT MATCH *"), Resp::error("ERR syntax error"));
        assert_eq!(run(&e, "BLESS SCAN 0 NO-EVICT COUNT abc"), Resp::error("ERR value is not an integer or out of range"));
        assert_eq!(
            run(&e, "BLESS SCAN 0 NO-EVICT COUNT 0"),
            Resp::error("ERR value is out of range, value must between 1 and 9223372036854775807")
        );
        assert_eq!(
            run(&e, "BLESS SCAN 0 NO-EVICT COUNT -5"),
            Resp::error("ERR value is out of range, value must between 1 and 9223372036854775807")
        );
        let Resp::Array(scan_reply) = run(&e, "BLESS SCAN 0 no-evict count 100") else {
            panic!("expected scan array");
        };
        assert_eq!(scan_reply[0], bulk("0"));
        let Resp::Array(mut keys) = scan_reply[1].clone() else { panic!("expected keys") };
        keys.sort_by_key(|k| format!("{k:?}"));
        assert_eq!(keys, vec![bulk("rest_rep"), bulk("src")]);
    }

    #[test]
    fn mset_duplicate_keys_large_batches_and_blessed_expiry() {
        let e = engine();
        // Stack path (<= 16 pairs): duplicate keys must overwrite left-to-right.
        assert_eq!(run(&e, "MSET a 1 b 2 a 3 c 4 a 5"), Resp::ok());
        assert_eq!(
            run(&e, "MGET a b c missing"),
            Resp::Array(vec![bulk("5"), bulk("2"), bulk("4"), Resp::Null])
        );

        // Heap path (> 16 pairs): duplicate keys and distinct keys across shards.
        let mut args: Vec<Bytes> = vec![Bytes::from_static(b"MSET")];
        for i in 0..24 {
            args.push(Bytes::from(format!("k:{i}")));
            args.push(Bytes::from(format!("v1:{i}")));
        }
        // Overwrite a couple of keys later in the same MSET.
        args.push(Bytes::from_static(b"k:0"));
        args.push(Bytes::from_static(b"final:0"));
        args.push(Bytes::from_static(b"k:17"));
        args.push(Bytes::from_static(b"final:17"));
        assert_eq!(e.execute_at(&args, NOW), Resp::ok());

        let mut mget_args: Vec<Bytes> = vec![Bytes::from_static(b"MGET")];
        for i in 0..24 {
            mget_args.push(Bytes::from(format!("k:{i}")));
        }
        let Resp::Array(vals) = e.execute_at(&mget_args, NOW) else {
            panic!("expected MGET array");
        };
        assert_eq!(vals[0], bulk("final:0"));
        assert_eq!(vals[17], bulk("final:17"));
        assert_eq!(vals[5], bulk("v1:5"));

        // Overwriting an already-expired blessed key via MSET clears NO-EVICT.
        assert_eq!(run(&e, "SET bk old PX 100"), Resp::ok());
        assert_eq!(run(&e, "BLESS SET bk NO-EVICT"), Resp::Integer(1));
        assert_eq!(run_at(&e, NOW + 200, "MSET bk fresh other x"), Resp::ok());
        assert_eq!(run_at(&e, NOW + 200, "GET bk"), bulk("fresh"));
        assert_eq!(run_at(&e, NOW + 200, "BLESS GET bk"), bulks(&[]));
    }
}
