//! Hash commands.
//!
//! A field can have an expiry of its own (`HEXPIRE` and its kin, `HGETEX`,
//! `HSETEX`). The store takes expired fields out of a hash before it lends
//! the hash (see [`crate::value::Hash`]), so no command here ever sees one,
//! and a hash whose last field expired is a missing key. Redis removes
//! expired fields in the background instead, some tens of milliseconds
//! late, and until then still counts them in `HLEN` and still finds the
//! key with `EXISTS`, `TYPE`, `KEYS` and `DBSIZE` while `HGET` and `HGETALL`
//! already hide them; here a field is gone for every command at the moment
//! it expires. (All but `DBSIZE`, which counts a hash whose last field
//! expired until a command or the sweeper has met it, as it counts a key
//! that expired.)
//!
//! What writing a field does to its expiry: `HSET`, `HMSET` and `HSETEX`
//! without `KEEPTTL` clear it (even when the value does not change);
//! `HINCRBY`, `HINCRBYFLOAT` and `HSETEX ... KEEPTTL` keep it; `HSETNX`
//! never touches an existing field. A key's own expiry and its fields'
//! are independent: `EXPIRE` and `PERSIST` leave the fields' alone, and
//! `RENAME`, `COPY` and `DUMP`/`RESTORE` carry them along.

use crate::engine::{
    HexFloat, NOT_INTEGER, Reply, SYNTAX, WRONG_TYPE, c_str, error_from_bytes, parse_i64,
    wrong_arity,
};
use crate::commands::keyspace::glob_match;
use crate::commands::owned;
use crate::journal;
use crate::resp::Resp;
use crate::store::{Shard, Store};
use crate::value::{Hash, Value, ValueRef};
use bytes::Bytes;
use parking_lot::Mutex;
use rand::RngExt;
use std::cell::RefCell;
use std::collections::{HashMap, HashSet};
use std::sync::Arc;

const NOT_FLOAT: &str = "ERR value is not a valid float";
const NAN_OR_INFINITY: &str = "ERR value is NaN or Infinity";
const HASH_NOT_FLOAT: &str = "ERR hash value is not a float";
const INCREMENT_NAN_OR_INFINITY: &str = "ERR increment would produce NaN or Infinity";
const INVALID_CURSOR: &str = "ERR invalid cursor";
const FIELDS_MISSING: &str =
    "ERR Mandatory argument FIELDS is missing or not at the right position";
const FIELDS_COUNT: &str = "ERR Number of fields must be a positive integer";
const FIELDS_COUNT_MISMATCH: &str =
    "ERR The `numfields` parameter must match the number of arguments";
const NEGATIVE_EXPIRE: &str = "ERR invalid expire time, must be >= 0";
pub(crate) const UNCOUNTED_ARGUMENTS: &str = "ERR wrong number of arguments";
const FIELDS_UNFOLLOWED: &str = "ERR FIELDS requires at least numfields and one field argument";
const FIELDS_NOT_POSITIVE: &str = "ERR Parameter `numFields` should be greater than 0";
const FIELDS_TWICE: &str = "ERR FIELDS keyword specified multiple times";
const FIELDS_ABSENT: &str = "ERR missing FIELDS argument";
pub(crate) const MISSING_EXPIRE: &str = "ERR missing expire time";
const INVALID_FIELD_COUNT: &str = "ERR invalid number of fields";

/// The latest time a field may expire at, in milliseconds: Redis keeps a
/// field's expiry in 48 bits and leaves the top two of them unused.
const MAX_FIELD_EXPIRY: i64 = ((1 << 48) - 1) >> 2;

/// Redis's wording, including the missing word, for a count of `i64::MIN`.
const HRANDFIELD_COUNT: &str =
    "ERR value is out of range, value must between -9223372036854775807 and 9223372036854775807";

/// Most fields one `HRANDFIELD` may repeat. A reply no protocol can carry is
/// refused rather than built, as `SRANDMEMBER` does for its repeated count.
const MAX_REPEATED_FIELDS: u64 = crate::resp::MAX_ARRAY_LEN as u64;
const REPEAT_COUNT_TOO_LARGE: &str =
    "ERR value is out of range, count must be at least -1048576";

/// Run `name` (already upper-cased) if it is one of this module's commands;
/// return `None` if it is not.
pub(crate) fn dispatch(store: &Store, name: &[u8], args: &[Bytes], now: u64) -> Option<Reply> {
    let reply = match name {
        b"HSET" => hset(store, "hset", args, now).map(|added| Resp::Integer(added as i64)),
        b"HSETNX" => hsetnx(store, args, now),
        b"HMSET" => hset(store, "hmset", args, now).map(|_| Resp::ok()),
        b"HGET" => hget(store, args, now),
        b"HMGET" => hmget(store, args, now),
        b"HGETDEL" => hgetdel(store, args, now),
        b"HEXPIRE" => hexpire(store, "hexpire", Unit::Seconds, Base::Now, args, now),
        b"HPEXPIRE" => hexpire(store, "hpexpire", Unit::Millis, Base::Now, args, now),
        b"HEXPIREAT" => hexpire(store, "hexpireat", Unit::Seconds, Base::Epoch, args, now),
        b"HPEXPIREAT" => hexpire(store, "hpexpireat", Unit::Millis, Base::Epoch, args, now),
        b"HTTL" => field_times(store, "httl", args, now, |at, now| (at - now + 999) / 1000),
        b"HPTTL" => field_times(store, "hpttl", args, now, |at, now| at - now),
        b"HEXPIRETIME" => field_times(store, "hexpiretime", args, now, |at, _| (at + 999) / 1000),
        b"HPEXPIRETIME" => field_times(store, "hpexpiretime", args, now, |at, _| at),
        b"HPERSIST" => hpersist(store, args, now),
        b"HGETEX" => hgetex(store, args, now),
        b"HSETEX" => hsetex(store, args, now),
        b"HIMPORT" => himport(store, args, now),
        b"HDEL" => hdel(store, args, now),
        b"HGETALL" => hgetall(store, args, now),
        b"HLEN" => hlen(store, args, now),
        b"HSTRLEN" => hstrlen(store, args, now),
        b"HEXISTS" => hexists(store, args, now),
        b"HINCRBY" => hincrby(store, args, now),
        b"HINCRBYFLOAT" => hincrbyfloat(store, args, now),
        b"HKEYS" => hkeys(store, args, now),
        b"HVALS" => hvals(store, args, now),
        b"HSCAN" => hscan(store, args, now),
        b"HRANDFIELD" => hrandfield(store, args, now),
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
    let mut persisted = false;
    for pair in pairs.chunks_exact(2) {
        let value = owned(&pair[1]);
        // An existing field keeps its stored name; only a new one is copied.
        match hash.value_mut(&pair[0]) {
            Some(slot) => {
                let len = value.len();
                *slot = value;
                hash.note_updated_value(len);
                // Writing a field takes its expiry away.
                if hash.tracks_expiry() {
                    persisted |= hash.persist(&pair[0]);
                }
            }
            None => {
                hash.insert(owned(&pair[0]), value);
                added += 1;
            }
        }
    }
    shard.mark_changed();
    if persisted {
        shard.refile_fields(key);
    }
    Ok(added)
}

/// `HSETNX key field value`: set the field only if it does not exist yet.
fn hsetnx(store: &Store, args: &[Bytes], now: u64) -> Reply {
    let [key, field, value] = args else {
        return Err(wrong_arity("hsetnx"));
    };
    let mut shard = store.lock(key);
    // An existing field keeps its value, so this call changes (and logs)
    // nothing.
    if read_hash(&mut shard, key, now)?.is_some_and(|hash| hash.contains_key(field)) {
        return Ok(Resp::Integer(0));
    }
    let hash = write_hash(&mut shard, key, now)?;
    hash.insert(owned(field), owned(value));
    shard.mark_changed();
    Ok(Resp::Integer(1))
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

/// `HGETDEL key FIELDS numfield field [field ...]`: the value of each named
/// field (nil for one that is missing), removing those that existed.
fn hgetdel(store: &Store, args: &[Bytes], now: u64) -> Reply {
    let [key, fields_keyword, count, fields @ ..] = args else {
        return Err(wrong_arity("hgetdel"));
    };
    // Redis's arity for this command already requires one field.
    if fields.is_empty() {
        return Err(wrong_arity("hgetdel"));
    }
    let mut shard = store.lock(key);
    // Redis looks the key up before it reads the rest of the arguments, so a
    // wrong type is reported even when FIELDS is misspelt.
    let _ = read_hash(&mut shard, key, now)?;
    counted_fields(fields_keyword, count, fields)?;
    let mut values = Vec::with_capacity(fields.len());
    let mut removed = 0;
    let mut refile = false;
    if let Some(Value::Hash(hash)) = shard.get_mut(key, now) {
        for field in fields {
            match hash.remove(field) {
                Some(value) => {
                    removed += 1;
                    values.push(Resp::Bulk(value));
                }
                // A field named twice is gone the second time.
                None => values.push(Resp::Null),
            }
        }
        refile = hash.tracks_expiry();
    } else {
        values.extend(fields.iter().map(|_| Resp::Null));
    }
    if removed > 0 {
        shard.mark_changed();
    }
    if !shard.remove_if_empty(key) && refile {
        shard.refile_fields(key);
    }
    Ok(Resp::Array(values))
}

/// Check the `FIELDS numfields field [field ...]` that ends `HGETDEL`,
/// `HTTL`, `HPTTL`, `HEXPIRETIME`, `HPEXPIRETIME` and `HPERSIST`: the
/// keyword, and a count that is positive and is the number of `fields`.
fn counted_fields(keyword: &[u8], count: &[u8], fields: &[Bytes]) -> Result<(), Resp> {
    counted(&FIELDS, keyword, count, fields)
}

/// The keyword that counts the fields of a hash or the members of a set in
/// the commands about their expiry, and what Redis says when it is misused.
pub(crate) struct Counted {
    pub(crate) keyword: &'static [u8],
    /// Where the keyword must be the next argument and is not.
    pub(crate) missing: &'static str,
    /// The count there is not a positive integer.
    pub(crate) count: &'static str,
    /// It is not the number of arguments that follow.
    pub(crate) mismatch: &'static str,
    /// Where the keyword may come anywhere: nothing, or only the count,
    /// follows it.
    pub(crate) unfollowed: &'static str,
    /// The count there is not from 1 to `i32::MAX`.
    pub(crate) not_positive: &'static str,
    /// The keyword comes twice.
    pub(crate) twice: &'static str,
    /// It does not come at all.
    pub(crate) absent: &'static str,
}

const FIELDS: Counted = Counted {
    keyword: b"FIELDS",
    missing: FIELDS_MISSING,
    count: FIELDS_COUNT,
    mismatch: FIELDS_COUNT_MISMATCH,
    unfollowed: FIELDS_UNFOLLOWED,
    not_positive: FIELDS_NOT_POSITIVE,
    twice: FIELDS_TWICE,
    absent: FIELDS_ABSENT,
};

/// Check `keyword count name [name ...]` where it ends a command (`HTTL`,
/// `STTL` and the like): the keyword, and a count that is positive and is
/// the number of `names`.
pub(crate) fn counted(words: &Counted, keyword: &[u8], count: &[u8], names: &[Bytes]) -> Result<(), Resp> {
    if !c_str(keyword).eq_ignore_ascii_case(words.keyword) {
        return Err(Resp::error(words.missing));
    }
    let count = parse_i64(count)
        .and_then(|count| usize::try_from(count).ok())
        .filter(|&count| count > 0)
        .ok_or_else(|| Resp::error(words.count))?;
    if count != names.len() {
        return Err(Resp::error(words.mismatch));
    }
    Ok(())
}

// ---------------------------------------------------------------------------
// Field expiry
// ---------------------------------------------------------------------------

/// What the number of an expiry counts.
#[derive(Clone, Copy)]
pub(crate) enum Unit {
    Seconds,
    Millis,
}

/// What the number of an expiry counts from.
#[derive(Clone, Copy)]
pub(crate) enum Base {
    /// The time of the command.
    Now,
    /// 1970: the number is a Unix time.
    Epoch,
}

/// The time, in absolute milliseconds, that `amount` stands for in the
/// command `name` (in lower case, for the error). Redis's checks, in its
/// order: an integer, not negative, and no later than
/// [`MAX_FIELD_EXPIRY`] once in milliseconds and once added to the base. A
/// time already reached is not an error here: the caller removes the field.
pub(crate) fn field_deadline(name: &str, amount: &[u8], unit: Unit, base: Base, now: u64) -> Result<u64, Resp> {
    let amount = parse_i64(amount).ok_or_else(|| Resp::error(NOT_INTEGER))?;
    if amount < 0 {
        return Err(Resp::error(NEGATIVE_EXPIRE));
    }
    let invalid = || Resp::error(format!("ERR invalid expire time in '{name}' command"));
    let millis = match unit {
        Unit::Seconds if amount > MAX_FIELD_EXPIRY / 1000 => return Err(invalid()),
        Unit::Seconds => amount * 1000,
        Unit::Millis => amount,
    };
    let base = match base {
        Base::Now => i64::try_from(now).unwrap_or(i64::MAX),
        Base::Epoch => 0,
    };
    if millis > MAX_FIELD_EXPIRY.saturating_sub(base) {
        return Err(invalid());
    }
    Ok((millis + base) as u64)
}

/// A count of fields as `HEXPIRE`, `HGETEX` and `HSETEX` take it: an
/// integer from 1 to `i32::MAX`.
pub(crate) fn field_count(count: &[u8]) -> Option<usize> {
    let count = parse_i64(count)?;
    usize::try_from(count).ok().filter(|&count| (1..=i32::MAX as usize).contains(&count))
}

pub(crate) fn unknown_argument(argument: &[u8]) -> Resp {
    let mut message = b"ERR unknown argument: ".to_vec();
    message.extend_from_slice(c_str(argument));
    Resp::Error(Bytes::from(message))
}

/// The records to log for a command that made `set` expire at `at` and
/// removed `deleted` (because `at` had already passed), both fields of the
/// hash `key`: what replays to the same hash whatever the clock, the
/// command's conditions and its fields that changed nothing left out.
///
/// `fresh` says the command was the first to bring expiry to the hash,
/// which shows from then on (see [`Hash::track_expiry`]) even if no field
/// was given one. Then, when no other record does it, one that changes no
/// field does: no expiry is sooner than the first millisecond of 1970, so
/// `GT` refuses every field.
fn expiry_effect(key: &Bytes, at: u64, set: &[Bytes], deleted: &[Bytes], fresh: Option<&Bytes>) -> Vec<Vec<Bytes>> {
    let mut records = Vec::new();
    if let (Some(field), true) = (fresh, set.is_empty()) {
        records.push(vec![
            Bytes::from_static(b"HPEXPIREAT"),
            key.clone(),
            Bytes::from_static(b"1"),
            Bytes::from_static(b"GT"),
            Bytes::from_static(b"FIELDS"),
            Bytes::from_static(b"1"),
            field.clone(),
        ]);
    }
    if !set.is_empty() {
        let mut record = vec![
            Bytes::from_static(b"HPEXPIREAT"),
            key.clone(),
            Bytes::from(at.to_string()),
            Bytes::from_static(b"FIELDS"),
            Bytes::from(set.len().to_string()),
        ];
        record.extend_from_slice(set);
        records.push(record);
    }
    if !deleted.is_empty() {
        let mut record = vec![Bytes::from_static(b"HDEL"), key.clone()];
        record.extend_from_slice(deleted);
        records.push(record);
    }
    records
}

/// `HEXPIRE`'s condition on the expiry a field has already.
#[derive(Clone, Copy)]
pub(crate) enum Condition {
    /// Only a field with no expiry.
    Nx,
    /// Only a field that has one.
    Xx,
    /// Only if the new time is later; a field with no expiry never is
    /// outlived.
    Gt,
    /// Only if the new time is sooner, or the field has no expiry.
    Lt,
}

impl Condition {
    /// Whether a field that expires at `old` may be made to expire at `at`.
    pub(crate) fn allows(self, old: Option<u64>, at: u64) -> bool {
        match self {
            Condition::Nx => old.is_none(),
            Condition::Xx => old.is_some(),
            Condition::Gt => old.is_some_and(|old| at > old),
            Condition::Lt => old.is_none_or(|old| at < old),
        }
    }
}

/// What follows the time in `HEXPIRE` and its kin: `[NX|XX|GT|LT]` and
/// `FIELDS numfields field [field ...]`, in any order, as Redis reads them.
/// One condition may be repeated; two different ones are refused, but only
/// once everything else has been read.
fn expire_options(options: &[Bytes]) -> Result<(Option<Condition>, &[Bytes]), Resp> {
    conditioned(&FIELDS, options)
}

/// [`expire_options`] for the fields of a hash or the members of a set, as
/// `words` has it.
pub(crate) fn conditioned<'a>(
    words: &Counted,
    options: &'a [Bytes],
) -> Result<(Option<Condition>, &'a [Bytes]), Resp> {
    let mut conditions: Vec<(u8, Condition)> = Vec::new();
    let mut fields = None;
    let mut rest = options;
    while let [option, tail @ ..] = rest {
        let condition = match c_str(option).to_ascii_uppercase().as_slice() {
            b"NX" => (0, Condition::Nx),
            b"XX" => (1, Condition::Xx),
            b"GT" => (2, Condition::Gt),
            b"LT" => (3, Condition::Lt),
            keyword if keyword == words.keyword => {
                if fields.is_some() {
                    return Err(Resp::error(words.twice));
                }
                let [count, named @ ..] = tail else {
                    return Err(Resp::error(words.unfollowed));
                };
                if named.is_empty() {
                    return Err(Resp::error(words.unfollowed));
                }
                let count = field_count(count).ok_or_else(|| Resp::error(words.not_positive))?;
                if count > named.len() {
                    return Err(Resp::error(UNCOUNTED_ARGUMENTS));
                }
                fields = Some(&named[..count]);
                rest = &named[count..];
                continue;
            }
            _ => return Err(unknown_argument(option)),
        };
        if conditions.iter().all(|(bit, _)| *bit != condition.0) {
            conditions.push(condition);
        }
        rest = tail;
    }
    let fields = fields.ok_or_else(|| Resp::error(words.absent))?;
    match conditions.as_slice() {
        [] => Ok((None, fields)),
        [(_, condition)] => Ok((Some(*condition), fields)),
        _ => Err(Resp::error("ERR Multiple condition flags specified")),
    }
}

/// `HEXPIRE key seconds [NX|XX|GT|LT] FIELDS numfields field [field ...]`,
/// and `HPEXPIRE` (milliseconds), `HEXPIREAT` and `HPEXPIREAT` (a Unix
/// time): give each named field an expiry. The reply has one integer for
/// each: -2 if there is no such field (or no such key), 0 if the condition
/// kept its expiry as it was, 1 if it was set, and 2 if the time had
/// already been reached, in which case the field was removed instead.
///
/// The key's type is looked at first, then the time, then the rest of the
/// arguments, and only then whether the key exists.
fn hexpire(
    store: &Store,
    name: &'static str,
    unit: Unit,
    base: Base,
    args: &[Bytes],
    now: u64,
) -> Reply {
    let [key, amount, options @ ..] = args else {
        return Err(wrong_arity(name));
    };
    if options.len() < 3 {
        return Err(wrong_arity(name));
    }
    let mut shard = store.lock(key);
    let _ = read_hash(&mut shard, key, now)?;
    let at = field_deadline(name, amount, unit, base, now)?;
    let (condition, fields) = expire_options(options)?;
    let Some(Value::Hash(hash)) = shard.get_mut(key, now) else {
        return Ok(Resp::Array(fields.iter().map(|_| Resp::Integer(-2)).collect()));
    };
    // From here on the hash is one that has had to do with expiry, whatever
    // becomes of its fields.
    let fresh = (!hash.tracks_expiry()).then_some(&fields[0]);
    hash.track_expiry();
    let mut codes = Vec::with_capacity(fields.len());
    let mut set = Vec::new();
    let mut deleted = Vec::new();
    // In order, so a field named twice meets what its first naming did.
    for field in fields {
        let code = if !hash.contains_key(field) {
            -2
        } else {
            let old = hash.expiry_of(field);
            if !condition.is_none_or(|condition| condition.allows(old, at)) {
                0
            } else if at <= now {
                hash.remove(field);
                deleted.push(field.clone());
                2
            } else {
                // Counts as a change even when the time is the one it had.
                hash.set_expiry(field, at);
                set.push(field.clone());
                1
            }
        };
        codes.push(Resp::Integer(code));
    }
    note_expiry(&mut shard, key, at, &set, &deleted, fresh);
    Ok(Resp::Array(codes))
}

/// Finish a command that made the fields `set` of the hash `key` expire at
/// `at` and removed `deleted`: tell the watchers of the key if any field
/// changed, log what was done (see [`expiry_effect`]), and file the hash
/// under its soonest expiry, or remove it if it was emptied.
fn note_expiry(
    shard: &mut Shard,
    key: &Bytes,
    at: u64,
    set: &[Bytes],
    deleted: &[Bytes],
    fresh: Option<&Bytes>,
) {
    if !set.is_empty() || !deleted.is_empty() {
        shard.mark_changed();
    } else if fresh.is_some() {
        // Not a write to the key, but the hash is not what it was.
        shard.mark_changed_unwatched();
    } else {
        return;
    }
    if journal::recording() {
        journal::set_effect(expiry_effect(key, at, set, deleted, fresh));
    }
    if !shard.remove_if_empty(key) {
        shard.refile_fields(key);
    }
}

/// `HTTL key FIELDS numfields field [field ...]` and `HPTTL`, `HEXPIRETIME`,
/// `HPEXPIRETIME`: for each named field -2 if there is no such field (or no
/// such key), -1 if it has no expiry, and otherwise `show` of its expiry
/// and the time now, both in milliseconds. Seconds are rounded up, in the
/// time left and in the Unix time alike, as Redis rounds them.
fn field_times(
    store: &Store,
    name: &'static str,
    args: &[Bytes],
    now: u64,
    show: fn(i64, i64) -> i64,
) -> Reply {
    let [key, fields_keyword, count, fields @ ..] = args else {
        return Err(wrong_arity(name));
    };
    if fields.is_empty() {
        return Err(wrong_arity(name));
    }
    let mut shard = store.lock(key);
    let hash = read_hash(&mut shard, key, now)?;
    counted_fields(fields_keyword, count, fields)?;
    let times = fields.iter().map(|field| {
        let time = match hash {
            Some(hash) if hash.contains_key(field) => match hash.expiry_of(field) {
                Some(at) => show(at as i64, now as i64),
                None => -1,
            },
            _ => -2,
        };
        Resp::Integer(time)
    });
    Ok(Resp::Array(times.collect()))
}

/// `HPERSIST key FIELDS numfields field [field ...]`: take the expiry away
/// from each named field. For each: -2 if there is no such field (or no
/// such key), -1 if it had no expiry, 1 if it had one.
fn hpersist(store: &Store, args: &[Bytes], now: u64) -> Reply {
    let [key, fields_keyword, count, fields @ ..] = args else {
        return Err(wrong_arity("hpersist"));
    };
    if fields.is_empty() {
        return Err(wrong_arity("hpersist"));
    }
    let mut shard = store.lock(key);
    let _ = read_hash(&mut shard, key, now)?;
    counted_fields(fields_keyword, count, fields)?;
    let mut codes = Vec::with_capacity(fields.len());
    let mut persisted = false;
    match shard.get_mut(key, now) {
        Some(Value::Hash(hash)) => {
            for field in fields {
                let code = if !hash.contains_key(field) {
                    -2
                } else if hash.persist(field) {
                    persisted = true;
                    1
                } else {
                    -1
                };
                codes.push(Resp::Integer(code));
            }
        }
        _ => codes.extend(fields.iter().map(|_| Resp::Integer(-2))),
    }
    if persisted {
        shard.mark_changed();
        shard.refile_fields(key);
    }
    Ok(Resp::Array(codes))
}

/// What `HGETEX` or `HSETEX` does to the expiry of its fields.
#[derive(Clone, Copy)]
enum FieldExpire {
    /// `EX`, `PX`, `EXAT` or `PXAT`: expire at this time (absolute
    /// milliseconds), which may have passed already.
    At(u64),
    /// `HGETEX ... PERSIST`: no expiry any more.
    Persist,
    /// `HSETEX ... KEEPTTL`: the one the field has.
    Keep,
}

/// `HSETEX`'s condition on the fields it names.
#[derive(Clone, Copy)]
enum Existence {
    /// `FNX`: only if none of them exists.
    None,
    /// `FXX`: only if all of them exist.
    All,
}

/// The arguments of `HGETEX` or `HSETEX` after the key.
struct ExClause<'a> {
    existence: Option<Existence>,
    expire: Option<FieldExpire>,
    /// The fields of `HGETEX`; fields and values in turn for `HSETEX`.
    named: &'a [Bytes],
}

/// Read what follows the key in `HGETEX` (`name` is `hgetex`) or `HSETEX`:
/// an expiry (`EX`, `PX`, `EXAT`, `PXAT`, and `PERSIST` or `KEEPTTL`),
/// `HSETEX`'s `FNX` or `FXX`, and `FIELDS numfields ...`, in any order.
/// Unlike `HEXPIRE`'s options (see [`expire_options`]), a second expiry or
/// condition is refused where it stands, even the same one again.
fn ex_clause<'a>(name: &'static str, options: &'a [Bytes], now: u64) -> Result<ExClause<'a>, Resp> {
    let setting = name == "hsetex";
    let one_expiry = || {
        Resp::error(if setting {
            "ERR Only one of EX, PX, EXAT, PXAT or KEEPTTL arguments can be specified"
        } else {
            "ERR Only one of EX, PX, EXAT, PXAT or PERSIST arguments can be specified"
        })
    };
    let mut clause = ExClause { existence: None, expire: None, named: &[] };
    let mut fields = None;
    let mut rest = options;
    while let [option, tail @ ..] = rest {
        let word = c_str(option).to_ascii_uppercase();
        rest = tail;
        match word.as_slice() {
            b"FIELDS" => {
                if fields.is_some() {
                    return Err(Resp::error(FIELDS_TWICE));
                }
                let [count, named @ ..] = tail else {
                    return Err(wrong_arity(name));
                };
                let count = field_count(count).ok_or_else(|| Resp::error(INVALID_FIELD_COUNT))?;
                let count = if setting { count * 2 } else { count };
                if count > named.len() {
                    return Err(Resp::error(UNCOUNTED_ARGUMENTS));
                }
                fields = Some(&named[..count]);
                rest = &named[count..];
            }
            b"EX" | b"PX" | b"EXAT" | b"PXAT" => {
                if clause.expire.is_some() {
                    return Err(one_expiry());
                }
                let [amount, tail @ ..] = tail else {
                    return Err(Resp::error(MISSING_EXPIRE));
                };
                let unit = if word.starts_with(b"E") { Unit::Seconds } else { Unit::Millis };
                let base = if word.ends_with(b"AT") { Base::Epoch } else { Base::Now };
                clause.expire = Some(FieldExpire::At(field_deadline(name, amount, unit, base, now)?));
                rest = tail;
            }
            b"PERSIST" if !setting => {
                if clause.expire.is_some() {
                    return Err(one_expiry());
                }
                clause.expire = Some(FieldExpire::Persist);
            }
            b"KEEPTTL" if setting => {
                if clause.expire.is_some() {
                    return Err(one_expiry());
                }
                clause.expire = Some(FieldExpire::Keep);
            }
            b"FNX" | b"FXX" if setting => {
                if clause.existence.is_some() {
                    return Err(Resp::error("ERR Only one of FXX or FNX arguments can be specified"));
                }
                clause.existence =
                    Some(if word.as_slice() == b"FNX" { Existence::None } else { Existence::All });
            }
            _ => return Err(unknown_argument(option)),
        }
    }
    clause.named = fields.ok_or_else(|| Resp::error(FIELDS_ABSENT))?;
    Ok(clause)
}

/// `HGETEX key [EX seconds|PX milliseconds|EXAT unix-seconds|PXAT
/// unix-milliseconds|PERSIST] FIELDS numfields field [field ...]`: the
/// value of each named field (nil for one that is missing), giving those
/// that exist the expiry asked for. A time already reached removes them
/// once their values are read. Without an option nothing is changed.
///
/// The key's type is looked at before the arguments, as in `HEXPIRE`.
fn hgetex(store: &Store, args: &[Bytes], now: u64) -> Reply {
    let [key, options @ ..] = args else {
        return Err(wrong_arity("hgetex"));
    };
    if options.len() < 3 {
        return Err(wrong_arity("hgetex"));
    }
    let mut shard = store.lock(key);
    let hash = read_hash(&mut shard, key, now)?;
    let clause = ex_clause("hgetex", options, now)?;
    let fields = clause.named;
    let value_of = |hash: &Hash, field: &Bytes| {
        hash.get(field).map_or(Resp::Null, |value| Resp::Bulk(value.clone()))
    };
    let (Some(_), Some(expire)) = (hash, clause.expire) else {
        // Only read: the hash is not borrowed to be changed.
        let values = fields.iter().map(|field| hash.map_or(Resp::Null, |hash| value_of(hash, field)));
        return Ok(Resp::Array(values.collect()));
    };
    let Some(Value::Hash(hash)) = shard.get_mut(key, now) else {
        return Ok(Resp::Array(fields.iter().map(|_| Resp::Null).collect()));
    };
    let fresh = (!hash.tracks_expiry()).then_some(&fields[0]);
    hash.track_expiry();
    let mut values = Vec::with_capacity(fields.len());
    let mut set = Vec::new();
    let mut deleted = Vec::new();
    let mut persisted = false;
    // In order: a field named twice is gone the second time if the first
    // removed it.
    for field in fields {
        let value = value_of(hash, field);
        if value != Resp::Null {
            match expire {
                FieldExpire::Persist | FieldExpire::Keep => persisted |= hash.persist(field),
                FieldExpire::At(at) if at <= now => {
                    hash.remove(field);
                    deleted.push(field.clone());
                }
                FieldExpire::At(at) => {
                    hash.set_expiry(field, at);
                    set.push(field.clone());
                }
            }
        }
        values.push(value);
    }
    match expire {
        FieldExpire::At(at) => note_expiry(&mut shard, key, at, &set, &deleted, fresh),
        // `PERSIST` is logged as it is.
        _ if persisted => {
            shard.mark_changed();
            shard.refile_fields(key);
        }
        _ if fresh.is_some() => shard.mark_changed_unwatched(),
        _ => {}
    }
    Ok(Resp::Array(values))
}

/// `HSETEX key [FNX|FXX] [EX seconds|PX milliseconds|EXAT unix-seconds|PXAT
/// unix-milliseconds|KEEPTTL] FIELDS numfields field value [field value
/// ...]`: set the fields and their expiry together, and reply 1; or, if
/// `FNX` finds one of the fields or `FXX` misses one, set nothing and reply
/// 0. The condition is put to the hash as it is before the command, so a
/// field named twice does not fail `FNX` on its second naming.
///
/// Without an expiry option a field loses the expiry it had, as with
/// `HSET`. A time already reached removes the fields instead of setting
/// them, and counts as a write all the same (to a watcher, even when the
/// key did not exist and still does not).
///
/// Unlike `HEXPIRE` and `HGETEX`, the arguments are read before the key's
/// type is looked at.
fn hsetex(store: &Store, args: &[Bytes], now: u64) -> Reply {
    let [key, options @ ..] = args else {
        return Err(wrong_arity("hsetex"));
    };
    if options.len() < 4 {
        return Err(wrong_arity("hsetex"));
    }
    let clause = ex_clause("hsetex", options, now)?;
    let pairs = clause.named;
    let mut shard = store.lock(key);
    let existing = read_hash(&mut shard, key, now)?;
    let has = |field: &Bytes| existing.is_some_and(|hash| hash.contains_key(field));
    let refused = match clause.existence {
        None => false,
        Some(Existence::None) => pairs.chunks_exact(2).any(|pair| has(&pair[0])),
        Some(Existence::All) => !pairs.chunks_exact(2).all(|pair| has(&pair[0])),
    };
    if refused {
        return Ok(Resp::Integer(0));
    }
    let existed = existing.is_some();
    let hash = write_hash(&mut shard, key, now)?;
    let past = matches!(clause.expire, Some(FieldExpire::At(at)) if at <= now);
    // A time brings expiry to the hash even if it removes the fields.
    let fresh = existed && past && !hash.tracks_expiry();
    if past {
        hash.track_expiry();
    }
    for pair in pairs.chunks_exact(2) {
        let field = &pair[0];
        if past {
            hash.remove(field);
            continue;
        }
        let value = owned(&pair[1]);
        match hash.value_mut(field) {
            Some(slot) => {
                let len = value.len();
                *slot = value;
                hash.note_updated_value(len);
            }
            None => {
                hash.insert(owned(field), value);
            }
        }
        match clause.expire {
            Some(FieldExpire::At(at)) => {
                hash.set_expiry(field, at);
            }
            Some(FieldExpire::Keep) => {}
            Some(FieldExpire::Persist) | None => {
                if hash.tracks_expiry() {
                    hash.persist(field);
                }
            }
        }
    }
    shard.mark_changed();
    if journal::recording() {
        // What was done, whatever the clock and the hash say on replay: no
        // condition, and an absolute time or the removal it came to.
        let mut records = Vec::new();
        let mut record = Vec::with_capacity(pairs.len() + 6);
        if past {
            records = expiry_effect(key, 0, &[], &[], fresh.then_some(&pairs[0]));
            record.extend([Bytes::from_static(b"HDEL"), key.clone()]);
            record.extend(pairs.iter().step_by(2).cloned());
        } else {
            record.extend([Bytes::from_static(b"HSETEX"), key.clone()]);
            match clause.expire {
                Some(FieldExpire::At(at)) => {
                    record.extend([Bytes::from_static(b"PXAT"), Bytes::from(at.to_string())]);
                }
                Some(FieldExpire::Keep) => record.push(Bytes::from_static(b"KEEPTTL")),
                Some(FieldExpire::Persist) | None => {}
            }
            record.extend([Bytes::from_static(b"FIELDS"), Bytes::from((pairs.len() / 2).to_string())]);
            record.extend_from_slice(pairs);
        }
        records.push(record);
        journal::set_effect(records);
    }
    if !shard.remove_if_empty(key) {
        shard.refile_fields(key);
    }
    Ok(Resp::Integer(1))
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
    let refile = hash.tracks_expiry();
    if removed > 0 {
        shard.mark_changed();
    }
    if !shard.remove_if_empty(key) && refile {
        shard.refile_fields(key);
    }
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
        .flat_map(|(field, value)| [Resp::Bulk(field.clone()), Resp::Bulk(value.clone())]);
    Ok(Resp::Map(pairs.collect()))
}

fn hlen(store: &Store, args: &[Bytes], now: u64) -> Reply {
    let [key] = args else {
        return Err(wrong_arity("hlen"));
    };
    let mut shard = store.lock(key);
    let len = read_hash(&mut shard, key, now)?.map_or(0, |hash| hash.len());
    Ok(Resp::Integer(len as i64))
}

/// `HSTRLEN key field`: the length in bytes of the field's value.
fn hstrlen(store: &Store, args: &[Bytes], now: u64) -> Reply {
    let [key, field] = args else {
        return Err(wrong_arity("hstrlen"));
    };
    let mut shard = store.lock(key);
    let len = read_hash(&mut shard, key, now)?
        .and_then(|hash| hash.get(field))
        .map_or(0, Bytes::len);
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
    // An existing field keeps its expiry.
    match hash.value_mut(field) {
        Some(slot) => {
            let len = value.len();
            *slot = value;
            hash.note_updated_value(len);
        }
        None => {
            hash.insert(owned(field), value);
        }
    }
    shard.mark_changed();
    Ok(Resp::Integer(next))
}

/// `HINCRBYFLOAT key field increment`
fn hincrbyfloat(store: &Store, args: &[Bytes], now: u64) -> Reply {
    let [key, field, increment] = args else {
        return Err(wrong_arity("hincrbyfloat"));
    };
    // The increment is validated before the key is looked at.
    let increment = parse_float(increment).ok_or_else(|| Resp::error(NOT_FLOAT))?;
    if increment.is_infinite() {
        return Err(Resp::error(NAN_OR_INFINITY));
    }
    let mut shard = store.lock(key);
    // Work out the new value before touching the store, so that a failure
    // changes nothing and creates no key.
    let current = match read_hash(&mut shard, key, now)?.and_then(|hash| hash.get(field)) {
        None => 0.0,
        Some(text) => parse_float(text).ok_or_else(|| Resp::error(HASH_NOT_FLOAT))?,
    };
    let value = current + increment;
    // An infinite sum is refused, whether the increment or the stored value
    // brought the infinity in.
    if value.is_infinite() {
        return Err(Resp::error(INCREMENT_NAN_OR_INFINITY));
    }
    let text = Bytes::from(format_float(value));
    let hash = write_hash(&mut shard, key, now)?;
    // An existing field keeps its expiry.
    match hash.value_mut(field) {
        Some(slot) => {
            let len = text.len();
            *slot = text.clone();
            hash.note_updated_value(len);
        }
        None => {
            hash.insert(owned(field), text.clone());
        }
    }
    shard.mark_changed();
    Ok(Resp::Bulk(text))
}

fn hkeys(store: &Store, args: &[Bytes], now: u64) -> Reply {
    let [key] = args else {
        return Err(wrong_arity("hkeys"));
    };
    let mut shard = store.lock(key);
    let hash = read_hash(&mut shard, key, now)?;
    Ok(Resp::bulk_array(hash.into_iter().flat_map(|hash| hash.keys()).cloned()))
}

fn hvals(store: &Store, args: &[Bytes], now: u64) -> Reply {
    let [key] = args else {
        return Err(wrong_arity("hvals"));
    };
    let mut shard = store.lock(key);
    let hash = read_hash(&mut shard, key, now)?;
    Ok(Resp::bulk_array(hash.into_iter().flat_map(|hash| hash.values()).cloned()))
}

/// `HSCAN key cursor [MATCH pattern] [COUNT count] [NOVALUES]`
///
/// The reply is `[next cursor, [field, value ...]]`, or fields alone with
/// NOVALUES; the walk is over when the next cursor is `0`. The walk follows
/// `SCAN` (`commands::keyspace::scan`): a field's place in a total order is
/// the hash of its name, the cursor is the first place not yet visited, and
/// each call examines about COUNT fields (default 10), so with MATCH a call
/// can return fewer fields, or none, before the end.
///
/// Redis answers a hash small enough to be listpack-encoded in one call
/// whatever COUNT says, and its cursors for a large one follow its hash
/// table's buckets; a client walking a large hash therefore sees different
/// intermediate cursors here. Both walks visit every field once.
///
/// Weaknesses, as with SCAN: each call reads the whole hash under its
/// shard's lock, so a call costs O(fields) whatever COUNT is, and the walk is
/// not a snapshot, so a field added, removed or renamed during it may or may
/// not be returned.
fn hscan(store: &Store, args: &[Bytes], now: u64) -> Reply {
    let [key, cursor, options @ ..] = args else {
        return Err(wrong_arity("hscan"));
    };
    let cursor = parse_cursor(cursor).ok_or_else(|| Resp::error(INVALID_CURSOR))?;
    let mut shard = store.lock(key);
    // Redis answers a missing key before it reads the options, so
    // `HSCAN missing 0 BOGUS` is `[0, []]` and not a syntax error.
    let Some(hash) = read_hash(&mut shard, key, now)? else {
        return Ok(scan_reply(0, Vec::new()));
    };
    let mut pattern: Option<&Bytes> = None;
    let mut count: usize = 10;
    let mut novalues = false;
    let mut rest = options;
    // NOVALUES is a bare flag while MATCH and COUNT take a value, so the
    // options are not read as pairs. A repeated MATCH or COUNT replaces the
    // earlier one, as in Redis.
    while let [option, tail @ ..] = rest {
        match c_str(option).to_ascii_uppercase().as_slice() {
            b"MATCH" => {
                let [value, more @ ..] = tail else {
                    return Err(Resp::error(SYNTAX));
                };
                pattern = Some(value);
                rest = more;
            }
            b"COUNT" => {
                let [value, more @ ..] = tail else {
                    return Err(Resp::error(SYNTAX));
                };
                let value = parse_i64(value).ok_or_else(|| Resp::error(NOT_INTEGER))?;
                if value < 1 {
                    return Err(Resp::error(SYNTAX));
                }
                count = usize::try_from(value).unwrap_or(usize::MAX);
                rest = more;
            }
            b"NOVALUES" => {
                novalues = true;
                rest = tail;
            }
            _ => return Err(Resp::error(SYNTAX)),
        }
    }

    let mut candidates: Vec<(u64, &Bytes, &Bytes)> = hash
        .iter()
        .map(|(field, value)| (field_position(field), field, value))
        .filter(|(position, ..)| *position >= cursor)
        .collect();
    candidates.sort_unstable_by_key(|&(position, ..)| position);
    // If the rest of the hash is more than the budget allows, stop after the
    // field at the budget's position, taking the whole group of fields that
    // share that position so that a cursor never points into the middle of
    // one.
    let stop_after = (candidates.len() > count).then(|| candidates[count - 1].0);
    let end = stop_after.map_or(candidates.len(), |last| {
        candidates.partition_point(|(position, ..)| *position <= last)
    });
    let next = match stop_after {
        Some(last) if last < u64::MAX => last + 1,
        _ => 0,
    };
    let mut items = Vec::with_capacity(end);
    for &(_, field, value) in &candidates[..end] {
        if pattern.is_none_or(|pattern| glob_match(pattern, field)) {
            items.push(field.clone());
            if !novalues {
                items.push(value.clone());
            }
        }
    }
    Ok(scan_reply(next, items))
}

/// `HRANDFIELD key [count [WITHVALUES]]`. Without a count the reply is one
/// field or nil; with one it is always an array. A positive count returns
/// distinct fields (at most all of them); a negative one returns exactly
/// `|count|` fields, repeating them.
fn hrandfield(store: &Store, args: &[Bytes], now: u64) -> Reply {
    let (key, count, with_values) = match args {
        [] => return Err(wrong_arity("hrandfield")),
        [key] => (key, None, false),
        [key, count] => (key, Some(count), false),
        [key, count, with_values] => {
            if !c_str(with_values).eq_ignore_ascii_case(b"WITHVALUES") {
                return Err(Resp::error(SYNTAX));
            }
            (key, Some(count), true)
        }
        _ => return Err(Resp::error(SYNTAX)),
    };
    // The count is read before the key is looked at, as in Redis.
    let count = match count {
        None => None,
        Some(count) => Some(parse_i64(count).ok_or_else(|| Resp::error(NOT_INTEGER))?),
    };
    // `-count` would overflow, so Redis refuses the smallest i64 instead.
    if count == Some(i64::MIN) {
        return Err(Resp::error(HRANDFIELD_COUNT));
    }
    let mut shard = store.lock(key);
    let empty = || {
        if count.is_some() {
            Resp::Array(Vec::new())
        } else {
            Resp::Null
        }
    };
    let Some(hash) = read_hash(&mut shard, key, now)? else {
        return Ok(empty());
    };
    let entries: Vec<(&Bytes, &Bytes)> = hash.iter().collect();
    if entries.is_empty() {
        return Ok(empty());
    }
    let mut rng = rand::rng();
    let Some(count) = count else {
        let (field, _) = entries[rng.random_range(0..entries.len())];
        return Ok(Resp::Bulk(field.clone()));
    };
    let picked: Vec<(&Bytes, &Bytes)> = if count >= 0 {
        let wanted = usize::try_from(count).unwrap_or(usize::MAX);
        if wanted >= entries.len() {
            entries
        } else {
            // Distinct positions, uniformly: O(wanted) expected.
            rand::seq::index::sample(&mut rng, entries.len(), wanted)
                .into_iter()
                .map(|at| entries[at])
                .collect()
        }
    } else {
        // With repeats: independent uniform draws. Building billions of
        // elements under the shard lock would exhaust memory, so a count no
        // reply could carry is refused.
        if count.unsigned_abs() > MAX_REPEATED_FIELDS {
            return Err(Resp::error(REPEAT_COUNT_TOO_LARGE));
        }
        (0..count.unsigned_abs())
            .map(|_| entries[rng.random_range(0..entries.len())])
            .collect()
    };
    let mut items = Vec::with_capacity(picked.len() * if with_values { 2 } else { 1 });
    for (field, value) in picked {
        items.push(Resp::Bulk(field.clone()));
        if with_values {
            items.push(Resp::Bulk(value.clone()));
        }
    }
    Ok(if with_values { Resp::Pairs(items) } else { Resp::Array(items) })
}

// ---------------------------------------------------------------------------
// HIMPORT
// ---------------------------------------------------------------------------

/// The prepared fieldsets (`HIMPORT PREPARE`) of one session: a connection,
/// an `EVAL` interpreter, or an `FCALL` interpreter.
#[derive(Clone, Default)]
pub struct Fieldsets(Arc<Mutex<HashMap<Bytes, Arc<[Bytes]>>>>);

impl Fieldsets {
    pub fn new() -> Fieldsets {
        Fieldsets::default()
    }

    pub fn clear(&self) {
        self.0.lock().clear();
    }
}

thread_local! {
    static FIELDSETS: RefCell<Option<Fieldsets>> = const { RefCell::new(None) };
}

/// Lends a session's [`Fieldsets`] to commands running on this thread,
/// restoring any previous scope when dropped.
pub struct FieldsetScope {
    previous: Option<Fieldsets>,
}

impl FieldsetScope {
    #[inline]
    pub fn enter(fieldsets: Option<Fieldsets>) -> FieldsetScope {
        let previous = FIELDSETS.with(|slot| slot.replace(fieldsets));
        FieldsetScope { previous }
    }
}

impl Drop for FieldsetScope {
    #[inline]
    fn drop(&mut self) {
        FIELDSETS.with(|slot| {
            *slot.borrow_mut() = self.previous.take();
        });
    }
}

/// The [`Fieldsets`] currently active on this thread, if any.
pub(crate) fn current_fieldsets() -> Option<Fieldsets> {
    FIELDSETS.with(|slot| slot.borrow().clone())
}

/// `HIMPORT PREPARE|SET|DISCARD|DISCARDALL ...`. `args` is what follows
/// `HIMPORT`.
fn himport(store: &Store, args: &[Bytes], now: u64) -> Reply {
    let [subcommand, rest @ ..] = args else {
        return Err(wrong_arity("himport"));
    };
    if subcommand.eq_ignore_ascii_case(b"PREPARE") {
        let [fieldset, fields @ ..] = rest else {
            return Err(wrong_arity("himport|prepare"));
        };
        if fields.is_empty() {
            return Err(wrong_arity("himport|prepare"));
        }
        let mut seen = HashSet::with_capacity(fields.len());
        for field in fields {
            if !seen.insert(&field[..]) {
                return Err(Resp::error("ERR duplicate field name in fieldset"));
            }
        }
        let owned_fields: Arc<[Bytes]> = fields.iter().map(|field| owned(field)).collect();
        let name = owned(fieldset);
        FIELDSETS.with(|slot| {
            if let Some(fieldsets) = slot.borrow().as_ref() {
                fieldsets.0.lock().insert(name, owned_fields);
            }
        });
        Ok(Resp::ok())
    } else if subcommand.eq_ignore_ascii_case(b"SET") {
        let [key, fieldset, values @ ..] = rest else {
            return Err(wrong_arity("himport|set"));
        };
        if values.is_empty() {
            return Err(wrong_arity("himport|set"));
        }
        let mut shard = store.lock(key);
        let existed = read_hash(&mut shard, key, now)?.is_some();
        let fields = FIELDSETS.with(|slot| {
            slot.borrow()
                .as_ref()
                .and_then(|fieldsets| fieldsets.0.lock().get(fieldset.as_ref()).cloned())
        });
        let Some(fields) = fields else {
            return Err(Resp::error("ERR no such fieldset"));
        };
        if values.len() != fields.len() {
            return Err(Resp::error("ERR value count does not match fieldset field count"));
        }
        let hash = Hash::from_template(&fields, values, owned);
        shard.set(key, Value::Hash(hash), None);
        if journal::recording() {
            let mut records = Vec::with_capacity(1 + usize::from(existed));
            let key = owned(key);
            if existed {
                records.push(vec![Bytes::from_static(b"DEL"), key.clone()]);
            }
            let mut hset_record = Vec::with_capacity(2 + fields.len() * 2);
            hset_record.push(Bytes::from_static(b"HSET"));
            hset_record.push(key);
            for (field, value) in fields.iter().zip(values) {
                hset_record.push(field.clone());
                hset_record.push(owned(value));
            }
            records.push(hset_record);
            journal::set_effect(records);
        }
        Ok(Resp::ok())
    } else if subcommand.eq_ignore_ascii_case(b"DISCARD") {
        let [fieldset] = rest else {
            return Err(wrong_arity("himport|discard"));
        };
        let removed = FIELDSETS.with(|slot| {
            slot.borrow()
                .as_ref()
                .is_some_and(|fieldsets| fieldsets.0.lock().remove(fieldset.as_ref()).is_some())
        });
        Ok(Resp::Integer(i64::from(removed)))
    } else if subcommand.eq_ignore_ascii_case(b"DISCARDALL") {
        if !rest.is_empty() {
            return Err(wrong_arity("himport|discardall"));
        }
        let count = FIELDSETS.with(|slot| {
            slot.borrow().as_ref().map_or(0, |fieldsets| {
                let mut map = fieldsets.0.lock();
                let count = map.len();
                map.clear();
                count
            })
        });
        Ok(Resp::Integer(count as i64))
    } else {
        let sub = c_str(subcommand);
        let sub = &sub[..sub.len().min(128)];
        let message = [b"ERR unknown subcommand '", sub, b"'. Try HIMPORT HELP."].concat();
        Err(error_from_bytes(&message))
    }
}

/// A field's place in `HSCAN`'s total order (FNV-1a), which, unlike `SCAN`'s
/// per-store seeded hash, does not change between processes, so a cursor
/// means the same thing after a restart.
fn field_position(field: &[u8]) -> u64 {
    let mut hash = 0xcbf2_9ce4_8422_2325u64;
    for &byte in field {
        hash ^= u64::from(byte);
        hash = hash.wrapping_mul(0x0000_0100_0000_01b3);
    }
    hash
}

/// An `HSCAN` reply: the next cursor and what this step found.
fn scan_reply(next: u64, items: Vec<Bytes>) -> Resp {
    Resp::Array(vec![
        Resp::Bulk(Bytes::from(next.to_string())),
        Resp::bulk_array(items),
    ])
}

/// A SCAN or HSCAN cursor, read as Redis's `string2ull` reads it. The text is
/// a C string (it ends at the first NUL). A canonical integer (see
/// [`parse_i64`]) must not be negative; anything else goes to `strtoull`,
/// which skips leading white space, takes an optional sign and then decimal
/// digits up to the end, refuses a magnitude above `u64::MAX`, and wraps a
/// negative value modulo 2^64. So `-1` is refused but `-01`, ` 7` and `+7`
/// are accepted. This is `SCAN`'s parser, kept here because `HSCAN` must read
/// a cursor the same way.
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
    Some(if negative {
        magnitude.wrapping_neg()
    } else {
        magnitude
    })
}

/// What Redis's `string2ld` accepts, as a double: a decimal number that fills
/// the whole text (no surrounding space) or an infinity written `inf`,
/// `+inf`, `-inf` or `infinity` in any case. `None` for `nan`, for a text no
/// number fills, and for a number a double cannot hold: C's `strtod` reports
/// those as out of range and Redis refuses them. A hexadecimal literal
/// (`0x10`, `0x1p-3`) is a number too, as it is to `strtold`. Redis reads a
/// `long double`, so magnitudes beyond a double's reach are refused here
/// that it accepts.
fn parse_float(text: &[u8]) -> Option<f64> {
    let text = std::str::from_utf8(text).ok()?;
    let (sign, body) = match text.as_bytes() {
        [b'-', rest @ ..] => (-1.0, rest),
        [b'+', rest @ ..] => (1.0, rest),
        _ => (1.0, text.as_bytes()),
    };
    if body.eq_ignore_ascii_case(b"inf") || body.eq_ignore_ascii_case(b"infinity") {
        return Some(sign * f64::INFINITY);
    }
    if let [b'0', b'x' | b'X', ..] = body {
        return hex_to_f64(&HexFloat::parse(body)?).map(|value| sign * value);
    }
    let value: f64 = text.parse().ok()?;
    if value.is_nan() {
        return None;
    }
    if value.is_infinite() {
        return None;
    }
    // A non-zero mantissa that rounded to zero underflowed.
    let zero_from_non_zero = value == 0.0
        && body
            .iter()
            .take_while(|&&byte| !matches!(byte, b'e' | b'E'))
            .any(|&byte| matches!(byte, b'1'..=b'9'));
    if zero_from_non_zero {
        return None;
    }
    Some(value)
}

/// The double nearest a hexadecimal literal, or [`None`] if it is beyond a
/// double: too large, or so small that it rounds to zero.
fn hex_to_f64(literal: &HexFloat) -> Option<f64> {
    if literal.digits.is_empty() {
        return Some(0.0);
    }
    // Far outside a double's range (which runs from 2^-1074 to 2^1024);
    // this also keeps the arithmetic below well within an `i64`.
    if !(-1100..=1100).contains(&literal.leading_exponent()) {
        return None;
    }
    // Sixteen digits fill a `u64`, eleven bits more than a double keeps.
    // Digits past them only matter as "something more is there", which the
    // lowest bit records so that a tie rounds the right way.
    let kept = literal.digits.len().min(16);
    let mut mantissa = literal.digits[..kept]
        .iter()
        .fold(0u64, |acc, &digit| acc << 4 | u64::from(digit));
    if literal.digits.len() > kept {
        mantissa |= 1;
    }
    let exponent = literal.exponent + 4 * (literal.digits.len() - kept) as i64;
    // Scale in two steps: 2^exponent alone can be out of range where the
    // product is not.
    let half = (exponent / 2) as i32;
    let value = mantissa as f64 * 2f64.powi(half) * 2f64.powi(exponent as i32 - half);
    (value.is_finite() && value != 0.0).then_some(value)
}

/// A number the way `HINCRBYFLOAT` writes it: fixed notation (never an
/// exponent), no trailing zeros, and `-0` written `0`. The text is the
/// shortest one that reads back as the same double, which is what a client
/// can round-trip. Redis prints 17 decimals of a long double instead, so the
/// two differ where a long double carries digits a double does not (`1/3`
/// prints seventeen threes there and sixteen here) and where Redis's
/// 17-decimal window rounds a tiny value to `0` and Cachyon keeps it.
fn format_float(value: f64) -> String {
    let text = format!("{value}");
    if text == "-0" {
        return "0".to_string();
    }
    text
}

#[cfg(test)]
mod tests {
    use super::{
        FIELDS_COUNT, FIELDS_COUNT_MISMATCH, FIELDS_MISSING, HASH_NOT_FLOAT, HRANDFIELD_COUNT,
        INCREMENT_NAN_OR_INFINITY, INVALID_CURSOR, NAN_OR_INFINITY, NOT_FLOAT,
        REPEAT_COUNT_TOO_LARGE,
    };
    use crate::commands::testutil::{NOW, bulk, bulks, engine, is_error, run, run_at};
    use crate::engine::{Engine, NOT_INTEGER, SYNTAX};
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

    /// Run a command whose arguments may be empty or contain spaces.
    fn exec(engine: &Engine, args: &[&str]) -> Resp {
        let args: Vec<bytes::Bytes> = args
            .iter()
            .map(|arg| bytes::Bytes::copy_from_slice(arg.as_bytes()))
            .collect();
        engine.execute_at(&args, NOW)
    }

    /// An HSCAN reply as its next cursor and the fields/values it returned.
    fn scan_reply(reply: Resp) -> (String, Vec<String>) {
        let Resp::Array(mut parts) = reply else {
            panic!("not an array: {reply:?}");
        };
        let Resp::Array(batch) = parts.pop().expect("no array") else {
            panic!("not an array: {parts:?}");
        };
        let Resp::Bulk(cursor) = parts.pop().expect("no cursor") else {
            panic!("not a bulk string: {parts:?}");
        };
        (String::from_utf8(cursor.to_vec()).unwrap(), items(Resp::Array(batch)))
    }

    /// Walk an HSCAN to the end, collecting every field and value it returned.
    fn scan_all(e: &Engine, key: &str, options: &str) -> Vec<String> {
        let mut cursor = "0".to_string();
        let mut found = Vec::new();
        for _ in 0..1_000 {
            let (next, batch) = scan_reply(run(e, &format!("HSCAN {key} {cursor} {options}")));
            found.extend(batch);
            if next == "0" {
                return found;
            }
            cursor = next;
        }
        panic!("the walk did not end");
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
        run(&e, "HINCRBYFLOAT h f 1.5");
        run(&e, "HSETNX h g 1");
        run(&e, "HGETDEL h b");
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

    #[test]
    fn hsetnx_sets_only_missing_fields() {
        let e = engine();
        assert_eq!(run(&e, "HSETNX h f v"), Resp::Integer(1));
        assert_eq!(run(&e, "HGET h f"), bulk("v"));
        assert_eq!(run(&e, "HSETNX h f other"), Resp::Integer(0));
        assert_eq!(run(&e, "HGET h f"), bulk("v"));
        assert_eq!(run(&e, "HSETNX h g w"), Resp::Integer(1));
        assert_eq!(pairs(&e, "h"), vec![pair("f", "v"), pair("g", "w")]);
        // A write keeps the key's expiry; a new key has none.
        run(&e, "EXPIRE h 100");
        assert_eq!(run(&e, "HSETNX h new x"), Resp::Integer(1));
        assert_eq!(run(&e, "TTL h"), Resp::Integer(100));
        // A refused call leaves a string key alone.
        run(&e, "SET s v");
        assert!(is_error(&run(&e, "HSETNX s f v"), WRONG_TYPE_PREFIX));
        assert_eq!(run(&e, "GET s"), bulk("v"));
        assert_eq!(run(&e, "DBSIZE"), Resp::Integer(2));
        for line in ["HSETNX", "HSETNX h", "HSETNX h f", "HSETNX h f v extra"] {
            arity_error(&e, line);
        }
        assert_eq!(run(&e, "hsetnx fresh f v"), Resp::Integer(1));
        assert_eq!(run(&e, "TTL fresh"), Resp::Integer(-1));
    }

    #[test]
    fn hstrlen_counts_value_bytes() {
        let e = engine();
        assert_eq!(exec(&e, &["HSET", "h", "f", "abc", "empty", ""]), Resp::Integer(2));
        assert_eq!(run(&e, "HSTRLEN h f"), Resp::Integer(3));
        assert_eq!(run(&e, "HSTRLEN h empty"), Resp::Integer(0));
        assert_eq!(run(&e, "HSTRLEN h nope"), Resp::Integer(0));
        assert_eq!(run(&e, "HSTRLEN nokey f"), Resp::Integer(0));
        // Bytes, not characters: two bytes for `é` and three for `世`.
        assert_eq!(exec(&e, &["HSET", "h", "bin", "é世"]), Resp::Integer(1));
        assert_eq!(run(&e, "HSTRLEN h bin"), Resp::Integer(5));
        run(&e, "SET s v");
        assert!(is_error(&run(&e, "HSTRLEN s f"), WRONG_TYPE_PREFIX));
        arity_error(&e, "HSTRLEN h");
        arity_error(&e, "HSTRLEN h f x");
        assert_eq!(run(&e, "DBSIZE"), Resp::Integer(2));
    }

    #[test]
    fn hincrbyfloat_writes_canonical_text() {
        let e = engine();
        // Creates the key and the field.
        assert_eq!(run(&e, "HINCRBYFLOAT h f 1.5"), bulk("1.5"));
        assert_eq!(run(&e, "HINCRBYFLOAT h f 1.5"), bulk("3"));
        assert_eq!(run(&e, "HGET h f"), bulk("3"));
        assert_eq!(run(&e, "HLEN h"), Resp::Integer(1));
        assert_eq!(run(&e, "HINCRBYFLOAT h f 0"), bulk("3"));
        // No exponent, no trailing zeros, no -0.
        assert_eq!(run(&e, "HINCRBYFLOAT h small 0.00000000025"), bulk("0.00000000025"));
        assert_eq!(run(&e, "HINCRBYFLOAT h fine 1e-17"), bulk("0.00000000000000001"));
        assert_eq!(run(&e, "HINCRBYFLOAT h big 1e20"), bulk("100000000000000000000"));
        assert_eq!(run(&e, "HINCRBYFLOAT h neg -0.5"), bulk("-0.5"));
        assert_eq!(run(&e, "HINCRBYFLOAT h neg 0.5"), bulk("0"));
        assert_eq!(run(&e, "HINCRBYFLOAT h padded 007"), bulk("7"));
        // A double, not Redis's long double: the text is the shortest that
        // reads back as the same double, so a sum can carry double rounding,
        // a long fraction loses a digit Redis's 17-decimal rendering keeps,
        // and a value below 1e-17 is kept where Redis prints 0.
        assert_eq!(run(&e, "HINCRBYFLOAT h third 0.1"), bulk("0.1"));
        assert_eq!(run(&e, "HINCRBYFLOAT h third 0.2"), bulk("0.30000000000000004"));
        assert_eq!(
            run(&e, "HINCRBYFLOAT h frac 0.333333333333333333333"),
            bulk("0.3333333333333333")
        );
        assert_eq!(
            run(&e, "HINCRBYFLOAT h tiny 1e-30"),
            bulk("0.000000000000000000000000000001")
        );
        // Hexadecimal literals, as C's strtold reads them. The replies are
        // the reference's.
        for (increment, sum) in [("0x.8", "0.5"), ("0X1P3", "8.5"), ("-0x10", "-7.5")] {
            assert_eq!(run(&e, &format!("HINCRBYFLOAT hex f {increment}")), bulk(sum));
        }
        assert_eq!(run(&e, "HINCRBYFLOAT hex f 0x1p-2"), bulk("-7.25"));
        run(&e, "HSET hex s 0x10");
        assert_eq!(run(&e, "HINCRBYFLOAT hex s 1"), bulk("17"));
        // More digits than a double keeps: the nearest double, ties to even.
        assert_eq!(run(&e, "HINCRBYFLOAT hex long 0x20000000000001"), bulk("9007199254740992"));
        assert_eq!(run(&e, "HINCRBYFLOAT hex long -0x20000000000003"), bulk("-4"));
        // A stored value is read as a float too, and keeps its text.
        run(&e, "HSET h text 2");
        assert_eq!(run(&e, "HINCRBYFLOAT h text 0.5"), bulk("2.5"));
        assert_eq!(run(&e, "HGET h text"), bulk("2.5"));
    }

    #[test]
    fn hincrbyfloat_errors_change_nothing() {
        let e = engine();
        run(&e, "HSET h float 1.5 text abc inf inf nan nan");
        for increment in [
            "abc", "", "1.5e", "nan", "-nan", "1e400", "1e-400", "0x", "0x1p", "0xg", "0x1p1024",
            "0x1p-1080", "0x1p99999999999999999999", "0x1p-99999999999999999999",
        ] {
            assert_eq!(
                exec(&e, &["HINCRBYFLOAT", "h", "float", increment]),
                Resp::error(NOT_FLOAT),
                "{increment:?}"
            );
        }
        for increment in ["inf", "-inf", "+inf", "Infinity", "-INFINITY"] {
            assert_eq!(
                exec(&e, &["HINCRBYFLOAT", "h", "float", increment]),
                Resp::error(NAN_OR_INFINITY),
                "{increment}"
            );
        }
        for field in ["text", "nan"] {
            assert_eq!(
                run(&e, &format!("HINCRBYFLOAT h {field} 1")),
                Resp::error(HASH_NOT_FLOAT),
                "{field}"
            );
        }
        assert_eq!(
            run(&e, "HINCRBYFLOAT h inf 1"),
            Resp::error(INCREMENT_NAN_OR_INFINITY)
        );
        assert_eq!(
            run(&e, "HINCRBYFLOAT h inf -1"),
            Resp::error(INCREMENT_NAN_OR_INFINITY)
        );
        // A failed call creates neither the key nor the field.
        assert_eq!(run(&e, "HINCRBYFLOAT nokey f abc"), Resp::error(NOT_FLOAT));
        assert_eq!(run(&e, "EXISTS nokey"), Resp::Integer(0));
        assert_eq!(pairs(&e, "h").len(), 4);
        // The increment is read before the type of the key.
        run(&e, "SET s v");
        assert!(is_error(&run(&e, "HINCRBYFLOAT s f 1"), WRONG_TYPE_PREFIX));
        assert_eq!(run(&e, "HINCRBYFLOAT s f abc"), Resp::error(NOT_FLOAT));
        arity_error(&e, "HINCRBYFLOAT s f");
        arity_error(&e, "HINCRBYFLOAT s f 1 2");
    }

    #[test]
    fn hgetdel_returns_values_and_removes_fields() {
        let e = engine();
        run(&e, "HSET h a 1 b 2 c 3");
        assert_eq!(
            run(&e, "HGETDEL h FIELDS 2 a zz"),
            Resp::Array(vec![bulk("1"), Resp::Null])
        );
        assert_eq!(pairs(&e, "h"), vec![pair("b", "2"), pair("c", "3")]);
        // A field named twice is returned once and is missing the second time.
        assert_eq!(
            run(&e, "HGETDEL h FIELDS 3 c c zz"),
            Resp::Array(vec![bulk("3"), Resp::Null, Resp::Null])
        );
        // Removing the last field removes the key.
        assert_eq!(run(&e, "HGETDEL h fields 1 b"), Resp::Array(vec![bulk("2")]));
        assert_eq!(run(&e, "EXISTS h"), Resp::Integer(0));
        assert_eq!(run(&e, "DBSIZE"), Resp::Integer(0));
        // A missing key answers a nil per field, and the keyword's case does
        // not matter.
        assert_eq!(
            run(&e, "HGETDEL nokey fields 2 a b"),
            Resp::Array(vec![Resp::Null, Resp::Null])
        );
        run(&e, "HSET k f v");
        assert_eq!(run(&e, "HGETDEL k FiElDs 1 f"), Resp::Array(vec![bulk("v")]));
        assert_eq!(run(&e, "EXISTS k"), Resp::Integer(0));
    }

    #[test]
    fn hgetdel_argument_errors() {
        let e = engine();
        run(&e, "HSET h a 1");
        for line in [
            "HGETDEL",
            "HGETDEL h",
            "HGETDEL h fields",
            "HGETDEL h fields 1",
        ] {
            arity_error(&e, line);
        }
        for count in ["0", "-1", "abc", "+1", "01"] {
            assert_eq!(
                run(&e, &format!("HGETDEL h fields {count} a")),
                Resp::error(FIELDS_COUNT),
                "{count}"
            );
        }
        for line in ["HGETDEL h fields 2 a", "HGETDEL h fields 1 a b"] {
            assert_eq!(run(&e, line), Resp::error(FIELDS_COUNT_MISMATCH), "{line}");
        }
        for line in ["HGETDEL h bogus 1 a", "HGETDEL h FIELDSY 1 a"] {
            assert_eq!(run(&e, line), Resp::error(FIELDS_MISSING), "{line}");
        }
        // The key's type is checked before the rest of the arguments.
        run(&e, "SET s v");
        for line in ["HGETDEL s bogus 1 a", "HGETDEL s fields 2 a", "HGETDEL s fields abc a"] {
            assert!(is_error(&run(&e, line), WRONG_TYPE_PREFIX), "{line}");
        }
        // Nothing was removed by the failed calls.
        assert_eq!(pairs(&e, "h"), vec![pair("a", "1")]);
    }

    #[test]
    fn hscan_walks_every_field_once() {
        let e = engine();
        assert_eq!(
            scan_reply(run(&e, "HSCAN nokey 0")),
            ("0".to_string(), Vec::new())
        );
        for i in 0..50 {
            run(&e, &format!("HSET h f{i} v{i}"));
        }
        let all = scan_all(&e, "h", "");
        let mut fields: Vec<String> = all.iter().step_by(2).cloned().collect();
        let values: Vec<String> = all.iter().skip(1).step_by(2).cloned().collect();
        assert_eq!(fields.len(), 50);
        assert_eq!(values.len(), 50);
        fields.sort();
        fields.dedup();
        assert_eq!(fields.len(), 50, "a field came back twice");
        // Each value stays with its field.
        for pair in all.chunks(2) {
            assert_eq!(pair[1], format!("v{}", &pair[0][1..]));
        }
        // COUNT bounds one step; tiny steps still see every field exactly
        // once, and the shape of a step is the same.
        let (next, first) = scan_reply(run(&e, "HSCAN h 0 COUNT 1"));
        assert_ne!(next, "0");
        assert_eq!(first.len(), 2);
        assert_eq!(scan_all(&e, "h", "COUNT 1").len(), 100);
        assert_eq!(scan_all(&e, "h", "COUNT 250").len(), 100);
        assert_eq!(scan_all(&e, "h", "count 3").len(), 100);
        // NOVALUES returns the fields alone.
        let fields_only = scan_all(&e, "h", "NOVALUES");
        assert_eq!(fields_only.len(), 50);
    }

    #[test]
    fn hscan_match_filters_the_fields() {
        let e = engine();
        for i in 0..20 {
            run(&e, &format!("HSET h f{i} v{i}"));
        }
        run(&e, "HSET h other x");
        let mut matched = sorted(scan_all(&e, "h", "MATCH f1* NOVALUES"));
        let mut expected: Vec<String> = (10..20).map(|i| format!("f{i}")).collect();
        expected.push("f1".to_string());
        expected.sort();
        assert_eq!(matched, expected);
        // MATCH filters what is returned, not what is examined, so a walk
        // with no matches still ends.
        assert_eq!(scan_all(&e, "h", "MATCH nothing*"), Vec::<String>::new());
        // The value of a matched field comes with it; the pattern itself is
        // case-sensitive while the option name is not.
        assert_eq!(scan_all(&e, "h", "match other*"), ["other", "x"]);
        assert_eq!(scan_all(&e, "h", "MATCH OTH*"), Vec::<String>::new());
        // The pair is not split across calls, even one field at a time.
        matched = sorted(scan_all(&e, "h", "MATCH f1* NOVALUES COUNT 1"));
        assert_eq!(matched.len(), 11);
    }

    #[test]
    fn hscan_errors() {
        let e = engine();
        run(&e, "HSET h a 1");
        for cursor in ["abc", "-1", "", "1e3", "18446744073709551616"] {
            assert_eq!(
                exec(&e, &["HSCAN", "h", cursor]),
                Resp::error(INVALID_CURSOR),
                "{cursor:?}"
            );
        }
        for line in ["HSCAN", "HSCAN h"] {
            arity_error(&e, line);
        }
        assert_eq!(run(&e, "HSCAN h 0 COUNT 0"), Resp::error(SYNTAX));
        assert_eq!(run(&e, "HSCAN h 0 COUNT -1"), Resp::error(SYNTAX));
        assert_eq!(run(&e, "HSCAN h 0 COUNT abc"), Resp::error(NOT_INTEGER));
        assert_eq!(run(&e, "HSCAN h 0 BOGUS 1"), Resp::error(SYNTAX));
        assert_eq!(run(&e, "HSCAN h 0 MATCH"), Resp::error(SYNTAX));
        assert_eq!(run(&e, "HSCAN h 0 NOVALUES 1"), Resp::error(SYNTAX));
        // SCAN's cursor grammar and the flag that may repeat or repeat, and
        // the whole hash fits in one step.
        assert_eq!(
            scan_reply(run(&e, "HSCAN h +0")),
            ("0".to_string(), vec!["a".to_string(), "1".to_string()])
        );
        assert_eq!(scan_reply(run(&e, "HSCAN h 00")).0, "0");
        assert_eq!(
            scan_reply(run(&e, "HSCAN h 0 NOVALUES NOVALUES")),
            ("0".to_string(), vec!["a".to_string()])
        );
        // A cursor past every field ends the walk at once.
        assert_eq!(
            scan_reply(run(&e, "HSCAN h 18446744073709551615")),
            ("0".to_string(), Vec::new())
        );
        // A missing key is answered before the options are read.
        assert_eq!(
            scan_reply(run(&e, "HSCAN nokey 0 BOGUS 1")),
            ("0".to_string(), Vec::new())
        );
        assert_eq!(
            scan_reply(run(&e, "HSCAN nokey 0 COUNT 0")),
            ("0".to_string(), Vec::new())
        );
    }

    #[test]
    fn hrandfield_returns_one_field_or_a_counted_selection() {
        let e = engine();
        run(&e, "HSET h a 1 b 2 c 3");
        let fields = ["a", "b", "c"];
        let value_of = |field: &str| (fields.iter().position(|f| *f == field).unwrap() + 1).to_string();
        // Without a count: one field of the hash.
        for _ in 0..20 {
            let Resp::Bulk(field) = run(&e, "HRANDFIELD h") else {
                panic!("not a bulk string");
            };
            let field = String::from_utf8(field.to_vec()).unwrap();
            assert!(fields.contains(&field.as_str()), "{field}");
        }
        // A positive count is distinct and capped at the hash's size.
        assert_eq!(run(&e, "HRANDFIELD h 0"), Resp::Array(Vec::new()));
        assert_eq!(sorted(items(run(&e, "HRANDFIELD h 3"))), ["a", "b", "c"]);
        assert_eq!(sorted(items(run(&e, "HRANDFIELD h 9"))), ["a", "b", "c"]);
        let two = items(run(&e, "HRANDFIELD h 2"));
        let distinct: std::collections::HashSet<&String> = two.iter().collect();
        assert_eq!(distinct.len(), 2, "a positive count repeated a field");
        // A negative count repeats, and is exact.
        let repeated = items(run(&e, "HRANDFIELD h -7"));
        assert_eq!(repeated.len(), 7);
        assert!(repeated.iter().all(|field| fields.contains(&field.as_str())));
        // WITHVALUES interleaves each field with its value.
        let interleaved = items(run(&e, "HRANDFIELD h 2 WITHVALUES"));
        assert_eq!(interleaved.len(), 4);
        for pair in interleaved.chunks(2) {
            assert_eq!(pair[1], value_of(&pair[0]));
        }
        let repeated_pairs = items(run(&e, "HRANDFIELD h -5 withvalues"));
        assert_eq!(repeated_pairs.len(), 10);
        for pair in repeated_pairs.chunks(2) {
            assert_eq!(pair[1], value_of(&pair[0]));
        }
        // A missing key answers nil, or an empty array when a count is given.
        assert_eq!(run(&e, "HRANDFIELD nokey"), Resp::Null);
        for count in ["0", "3", "-3"] {
            assert_eq!(
                run(&e, &format!("HRANDFIELD nokey {count}")),
                Resp::Array(Vec::new()),
                "{count}"
            );
        }
        assert_eq!(run(&e, "EXISTS nokey"), Resp::Integer(0));
    }

    #[test]
    fn hrandfield_errors() {
        let e = engine();
        run(&e, "HSET h a 1");
        arity_error(&e, "HRANDFIELD");
        for line in [
            "HRANDFIELD h 1 2",
            "HRANDFIELD h 1 WITHVALUES extra",
            "HRANDFIELD h 1 BOGUS",
        ] {
            assert_eq!(run(&e, line), Resp::error(SYNTAX), "{line}");
        }
        for count in ["abc", "-0", "+1", "9223372036854775808"] {
            assert_eq!(
                run(&e, &format!("HRANDFIELD h {count}")),
                Resp::error(NOT_INTEGER),
                "{count}"
            );
        }
        assert_eq!(
            run(&e, "HRANDFIELD h -9223372036854775808"),
            Resp::error(HRANDFIELD_COUNT)
        );
        // A repeated count no reply could carry is refused.
        assert_eq!(
            run(&e, "HRANDFIELD h -1048577"),
            Resp::error(REPEAT_COUNT_TOO_LARGE)
        );
        // The count is read before the key is looked at.
        run(&e, "SET s v");
        assert_eq!(run(&e, "HRANDFIELD s 1 BOGUS"), Resp::error(SYNTAX));
        assert_eq!(run(&e, "HRANDFIELD s abc"), Resp::error(NOT_INTEGER));
        assert!(is_error(&run(&e, "HRANDFIELD s 1"), WRONG_TYPE_PREFIX));
        assert!(is_error(&run(&e, "HRANDFIELD s"), WRONG_TYPE_PREFIX));
        // Nothing was created by the failures.
        assert_eq!(run(&e, "DBSIZE"), Resp::Integer(2));
        assert_eq!(pairs(&e, "h"), vec![pair("a", "1")]);
    }

    #[test]
    fn new_commands_reject_wrong_type() {
        let e = engine();
        run(&e, "SET s v");
        for line in [
            "HSETNX s f v",
            "HSTRLEN s f",
            "HINCRBYFLOAT s f 1",
            "HSCAN s 0",
            "HRANDFIELD s",
            "HRANDFIELD s 2",
            "HGETDEL s fields 1 f",
        ] {
            let reply = run(&e, line);
            assert!(is_error(&reply, WRONG_TYPE_PREFIX), "{line}: {reply:?}");
        }
        assert_eq!(run(&e, "GET s"), bulk("v"));
        assert_eq!(run(&e, "DBSIZE"), Resp::Integer(1));
    }

    #[test]
    fn new_commands_see_an_expired_hash_as_missing() {
        let e = engine();
        run(&e, "HSET h a 1");
        run(&e, "EXPIRE h 10");
        let later = NOW + 10_000;
        assert_eq!(run_at(&e, later, "HSTRLEN h a"), Resp::Integer(0));
        assert_eq!(
            scan_reply(run_at(&e, later, "HSCAN h 0")),
            ("0".to_string(), Vec::new())
        );
        assert_eq!(run_at(&e, later, "HRANDFIELD h"), Resp::Null);
        assert_eq!(
            run_at(&e, later, "HGETDEL h fields 1 a"),
            Resp::Array(vec![Resp::Null])
        );
        // A write starts a fresh hash with no expiry.
        assert_eq!(run_at(&e, later, "HINCRBYFLOAT h f 1.5"), bulk("1.5"));
        assert_eq!(run_at(&e, later, "TTL h"), Resp::Integer(-1));
        assert_eq!(run_at(&e, later, "HSETNX h f other"), Resp::Integer(0));
        assert_eq!(run_at(&e, later, "HGET h f"), bulk("1.5"));
    }

    // ------------------------------------------------------- field expiry

    fn ints(values: &[i64]) -> Resp {
        Resp::Array(values.iter().map(|&value| Resp::Integer(value)).collect())
    }

    /// A hash `h` whose field `a` expires 100 ms after `NOW`, with (`b`) or
    /// without another field.
    fn expiring(alone: bool) -> Engine {
        let e = engine();
        run(&e, if alone { "HSET h a 1" } else { "HSET h a 1 b 2" });
        assert_eq!(run(&e, "HPEXPIRE h 100 FIELDS 1 a"), ints(&[1]));
        e
    }

    /// No sweeper runs here: each command is the first to meet the field
    /// after its time, and must not see it.
    #[test]
    fn a_field_is_gone_for_every_command_at_the_millisecond_it_expires() {
        let last = NOW + 99;
        let e = expiring(false);
        assert_eq!(run_at(&e, last, "HGET h a"), bulk("1"));
        assert_eq!(run_at(&e, last, "HLEN h"), Resp::Integer(2));
        assert_eq!(run_at(&e, last, "HPTTL h FIELDS 1 a"), ints(&[1]));
        assert_eq!(run_at(&e, last, "HTTL h FIELDS 1 a"), ints(&[1]));
        let gone = NOW + 100;
        for (line, reply) in [
            ("HGET h a", Resp::Null),
            ("HLEN h", Resp::Integer(1)),
            ("HEXISTS h a", Resp::Integer(0)),
            ("HSTRLEN h a", Resp::Integer(0)),
            ("HMGET h a b", Resp::Array(vec![Resp::Null, bulk("2")])),
            ("HGETALL h", bulks(&["b", "2"])),
            ("HKEYS h", bulks(&["b"])),
            ("HVALS h", bulks(&["2"])),
            ("HRANDFIELD h -4", bulks(&["b", "b", "b", "b"])),
            ("HRANDFIELD h 4 WITHVALUES", bulks(&["b", "2"])),
            ("HTTL h FIELDS 2 a b", ints(&[-2, -1])),
            ("HPTTL h FIELDS 1 a", ints(&[-2])),
            ("HEXPIRETIME h FIELDS 1 a", ints(&[-2])),
            ("HPEXPIRETIME h FIELDS 1 a", ints(&[-2])),
            ("HPERSIST h FIELDS 1 a", ints(&[-2])),
            ("HEXPIRE h 100 FIELDS 1 a", ints(&[-2])),
            ("HGETEX h FIELDS 1 a", Resp::Array(vec![Resp::Null])),
            ("HGETEX h EX 100 FIELDS 1 a", Resp::Array(vec![Resp::Null])),
            ("HGETDEL h FIELDS 1 a", Resp::Array(vec![Resp::Null])),
            ("HDEL h a", Resp::Integer(0)),
            ("HSETNX h a new", Resp::Integer(1)),
            ("HSET h a new", Resp::Integer(1)),
            ("HINCRBY h a 5", Resp::Integer(5)),
            ("HINCRBYFLOAT h a 1.5", bulk("1.5")),
            ("HSETEX h FNX FIELDS 1 a new", Resp::Integer(1)),
            ("HSETEX h FXX FIELDS 1 a new", Resp::Integer(0)),
            ("OBJECT ENCODING h", bulk("listpackex")),
        ] {
            let e = expiring(false);
            assert_eq!(run_at(&e, gone, line), reply, "{line}");
        }
        // A field written again after its time has no expiry.
        let e = expiring(false);
        run_at(&e, gone, "HSETNX h a new");
        assert_eq!(run_at(&e, gone, "HTTL h FIELDS 1 a"), ints(&[-1]));
        let (cursor, fields) = scan_reply(run_at(&expiring(false), gone, "HSCAN h 0"));
        assert_eq!((cursor.as_str(), fields), ("0", vec!["b".to_string(), "2".to_string()]));
    }

    /// The key of a hash goes with its last field, at that millisecond, for
    /// the commands that look a key up and for those that walk the key
    /// space without changing it.
    #[test]
    fn a_hash_is_gone_at_the_millisecond_its_last_field_expires() {
        let last = NOW + 99;
        let e = expiring(true);
        for (line, reply) in [
            ("EXISTS h", Resp::Integer(1)),
            ("DBSIZE", Resp::Integer(1)),
            ("KEYS *", bulks(&["h"])),
            ("RANDOMKEY", bulk("h")),
            ("TYPE h", Resp::simple("hash")),
        ] {
            assert_eq!(run_at(&e, last, line), reply, "{line}");
        }
        let gone = NOW + 100;
        for (line, reply) in [
            ("EXISTS h", Resp::Integer(0)),
            ("TYPE h", Resp::simple("none")),
            ("KEYS *", bulks(&[])),
            ("RANDOMKEY", Resp::Null),
            ("TTL h", Resp::Integer(-2)),
            ("OBJECT ENCODING h", Resp::Null),
            ("HLEN h", Resp::Integer(0)),
            ("HGETALL h", bulks(&[])),
            ("HTTL h FIELDS 1 a", ints(&[-2])),
            ("HEXPIRE h 100 FIELDS 1 a", ints(&[-2])),
            ("HGETEX h EX 100 FIELDS 1 a", Resp::Array(vec![Resp::Null])),
            ("HSETEX h FXX FIELDS 1 a 1", Resp::Integer(0)),
            ("DEL h", Resp::Integer(0)),
            ("UNLINK h", Resp::Integer(0)),
            ("COPY h other", Resp::Integer(0)),
            ("EXPIRE h 100", Resp::Integer(0)),
            ("PERSIST h", Resp::Integer(0)),
            ("SETNX h v", Resp::Integer(1)),
            ("RPUSH h v", Resp::Integer(1)),
            ("SADD h v", Resp::Integer(1)),
        ] {
            let e = expiring(true);
            assert_eq!(run_at(&e, gone, line), reply, "{line}");
        }
        let e = expiring(true);
        assert!(matches!(run_at(&e, gone, "RENAME h other"), Resp::Error(_)));
        let e = expiring(true);
        let Resp::Array(scan) = run_at(&e, gone, "SCAN 0") else { panic!() };
        assert_eq!(scan[1], bulks(&[]));
        // The walks changed nothing: the hash is held until something
        // meets it or the sweeper does, and till then `DBSIZE` counts it, as
        // it counts a key that has expired.
        let e = expiring(true);
        run(&e, "SET other v");
        run(&e, "EXPIRE h 1000");
        assert_eq!(run_at(&e, gone, "KEYS *"), bulks(&["other"]));
        assert_eq!(run_at(&e, gone, "DBSIZE"), Resp::Integer(2));
        {
            let shard = e.store().lock(b"h");
            assert_eq!((shard.len() - shard.live_len(gone), shard.expiring_len(gone)), (1, 0));
            assert_eq!((shard.len() - shard.live_len(gone - 1), shard.expiring_len(gone - 1)), (0, 1));
        }
        assert_eq!(e.store().sweep(gone, 100), 1);
        assert_eq!(run_at(&e, gone, "DBSIZE"), Resp::Integer(1));
        // A new hash under the name starts afresh.
        let e = expiring(true);
        assert_eq!(run_at(&e, gone, "HSET h b 2"), Resp::Integer(1));
        assert_eq!(run_at(&e, gone, "OBJECT ENCODING h"), bulk("listpack"));
        assert_eq!(run_at(&e, gone, "HGETALL h"), bulks(&["b", "2"]));
    }

    /// The sweeper takes expired fields out a few at a time, soonest
    /// first, and the hash with the last of them.
    #[test]
    fn the_sweeper_reaps_expired_fields() {
        let e = Engine::new(crate::store::Store::new(1));
        for key in ["h1", "h2"] {
            for i in 0..10 {
                run(&e, &format!("HSET {key} f{i} {i}"));
                run(&e, &format!("HPEXPIRE {key} {} FIELDS 1 f{i}", 10 + i));
            }
        }
        run(&e, "HSET h1 stays 1");
        run(&e, "HSET plain a 1");
        let store = e.store();
        assert_eq!(store.sweep(NOW + 9, 100), 0);
        assert_eq!(store.sweep(NOW + 10, 100), 2);
        assert_eq!(store.lock_shard(0).sweep(NOW + 14, 3), 3);
        assert_eq!(store.lock_shard(0).sweep(NOW + 14, 100), 5);
        assert_eq!(store.sweep(NOW + 14, 100), 0);
        assert_eq!(run_at(&e, NOW + 14, "HLEN h1"), Resp::Integer(6));
        assert_eq!(run_at(&e, NOW + 14, "HLEN h2"), Resp::Integer(5));
        // An expiry moved or taken away leaves nothing for the sweeper.
        run_at(&e, NOW + 14, "HPERSIST h1 FIELDS 1 f5");
        run_at(&e, NOW + 14, "HPEXPIRE h1 500 FIELDS 1 f6");
        run_at(&e, NOW + 14, "HSET h1 f7 again");
        run_at(&e, NOW + 14, "HDEL h1 f8");
        assert_eq!(store.sweep(NOW + 100, 100), 1 + 5);
        assert_eq!(store.len(), 2);
        assert_eq!(run_at(&e, NOW + 100, "EXISTS h2"), Resp::Integer(0));
        assert_eq!(sorted(items(run_at(&e, NOW + 100, "HKEYS h1"))), ["f5", "f6", "f7", "stays"]);
        assert_eq!(store.sweep(NOW + 514, 100), 1);
        assert_eq!(store.sweep(u64::MAX / 4, 100), 0);
        assert_eq!(run_at(&e, NOW + 514, "HLEN h1"), Resp::Integer(3));
    }

    /// What `examples/hash_bench.rs` measures, stated as fact: a hash no
    /// field of which was ever given an expiry carries one null pointer for
    /// the feature and nothing else, whatever is done to it.
    #[test]
    fn a_hash_without_field_expiry_keeps_nothing_for_it() {
        use crate::value::{Hash, Value};
        use std::collections::HashMap;
        assert_eq!(
            std::mem::size_of::<Hash>(),
            std::mem::size_of::<HashMap<bytes::Bytes, bytes::Bytes>>() + std::mem::size_of::<usize>()
        );
        let e = engine();
        for line in [
            "HSET h a 1 b 2 n 1",
            "HSET h a 3",
            "HSETNX h c 3",
            "HINCRBY h n 2",
            "HINCRBYFLOAT h n 1.5",
            "HDEL h b",
            "HGETDEL h FIELDS 1 c",
            "HPERSIST h FIELDS 1 a",
            "HTTL h FIELDS 1 a",
            "HGETEX h FIELDS 1 a",
            "HSETEX h FIELDS 1 d 4",
            "HSETEX h KEEPTTL FIELDS 1 d 5",
            "HEXPIRE h abc FIELDS 1 a",
            "COPY h h2",
            "RENAME h2 h",
        ] {
            run(&e, line);
            let mut shard = e.store().lock(b"h");
            let Some(Value::Hash(hash)) = shard.get_mut(b"h", NOW) else { panic!("{line}") };
            assert!(!hash.tracks_expiry(), "{line}");
        }
    }

    /// The same field named twice, and the commands' order of work.
    #[test]
    fn field_expiry_commands_work_through_their_fields_in_order() {
        let e = engine();
        run(&e, "HSET h a 1 b 2 c 3");
        assert_eq!(run(&e, "HPEXPIRE h 100 NX FIELDS 3 a a nope"), ints(&[1, 0, -2]));
        assert_eq!(run(&e, "HPEXPIRE h 0 FIELDS 3 a a b"), ints(&[2, -2, 2]));
        assert_eq!(run(&e, "HGETEX h PX 0 FIELDS 2 c c"), Resp::Array(vec![bulk("3"), Resp::Null]));
        assert_eq!(run(&e, "EXISTS h"), Resp::Integer(0));
        // A time that is now has passed; one millisecond on has not.
        run(&e, "HSET h a 1 b 2");
        assert_eq!(run(&e, &format!("HPEXPIREAT h {NOW} FIELDS 1 a")), ints(&[2]));
        assert_eq!(run(&e, &format!("HPEXPIREAT h {} FIELDS 1 b", NOW + 1)), ints(&[1]));
        assert_eq!(run(&e, "HPTTL h FIELDS 2 a b"), ints(&[-2, 1]));
        assert_eq!(run(&e, &format!("HSETEX h PXAT {NOW} FIELDS 1 b 2")), Resp::Integer(1));
        assert_eq!(run(&e, "EXISTS h"), Resp::Integer(0));
    }

    // -------------------------------------------------------------- HIMPORT

    #[test]
    fn himport_prepare_set_discard_discardall_and_encodings() {
        use super::{FieldsetScope, Fieldsets};
        use crate::engine::WRONG_TYPE;

        let e = engine();
        let fieldsets = Fieldsets::new();
        let _scope = FieldsetScope::enter(Some(fieldsets));

        // Arity and unknown subcommand checks (note: no HIMPORT HELP).
        for (line, expected) in [
            ("HIMPORT", "ERR wrong number of arguments for 'himport' command"),
            ("HIMPORT HELP", "ERR unknown subcommand 'HELP'. Try HIMPORT HELP."),
            ("HIMPORT BOGUS a b", "ERR unknown subcommand 'BOGUS'. Try HIMPORT HELP."),
            ("HIMPORT PREPARE", "ERR wrong number of arguments for 'himport|prepare' command"),
            ("HIMPORT PREPARE fs", "ERR wrong number of arguments for 'himport|prepare' command"),
            ("HIMPORT SET", "ERR wrong number of arguments for 'himport|set' command"),
            ("HIMPORT SET h", "ERR wrong number of arguments for 'himport|set' command"),
            ("HIMPORT SET h fs", "ERR wrong number of arguments for 'himport|set' command"),
            ("HIMPORT DISCARD", "ERR wrong number of arguments for 'himport|discard' command"),
            ("HIMPORT DISCARD fs extra", "ERR wrong number of arguments for 'himport|discard' command"),
            ("HIMPORT DISCARDALL extra", "ERR wrong number of arguments for 'himport|discardall' command"),
        ] {
            assert_eq!(run(&e, line), Resp::error(expected), "{line}");
        }

        // Exact argument order, duplicate rejection, and overwrite.
        assert_eq!(run(&e, "HIMPORT PREPARE fs b a c"), Resp::ok());
        assert_eq!(
            run(&e, "HIMPORT PREPARE fsdup a b a"),
            Resp::error("ERR duplicate field name in fieldset")
        );
        assert_eq!(
            run(&e, "HIMPORT SET h fsdup 1 2 3"),
            Resp::error("ERR no such fieldset")
        );
        // Duplicate re-prepare does not overwrite an existing fieldset.
        assert_eq!(
            run(&e, "HIMPORT PREPARE fs x y x"),
            Resp::error("ERR duplicate field name in fieldset")
        );
        assert_eq!(run(&e, "HIMPORT SET h fs 10 20 30"), Resp::ok());
        assert_eq!(run(&e, "HMGET h b a c"), bulks(&["10", "20", "30"]));
        assert_eq!(run(&e, "OBJECT ENCODING h"), bulk("template-listpack"));

        // Adding a short field keeps template-listpack; a long (>64B) value on
        // HIMPORT SET creates template-array; a long HSET converts to hashtable.
        assert_eq!(run(&e, "HSET h w 40"), Resp::Integer(1));
        assert_eq!(run(&e, "OBJECT ENCODING h"), bulk("template-listpack"));
        let long = "v".repeat(100);
        assert_eq!(run(&e, &format!("HIMPORT SET hbig fs {long} 20 30")), Resp::ok());
        assert_eq!(run(&e, "OBJECT ENCODING hbig"), bulk("template-array"));
        assert_eq!(run(&e, &format!("HSET h w {long}")), Resp::Integer(0));
        assert_eq!(run(&e, "OBJECT ENCODING h"), bulk("hashtable"));

        // Overwriting an existing hash clears old fields, key TTL, and field TTLs.
        run(&e, "HSET hexist z 9 b 1");
        run(&e, "EXPIRE hexist 100");
        run(&e, "HEXPIRE hexist 100 FIELDS 1 z");
        assert_eq!(run(&e, "HIMPORT PREPARE fs x y"), Resp::ok());
        assert_eq!(run(&e, "HIMPORT SET hexist fs 7 8"), Resp::ok());
        assert_eq!(run(&e, "TTL hexist"), Resp::Integer(-1));
        assert_eq!(run(&e, "HMGET hexist x y z b"), Resp::Array(vec![bulk("7"), bulk("8"), Resp::Null, Resp::Null]));
        assert_eq!(run(&e, "HTTL hexist FIELDS 2 x y"), ints(&[-1, -1]));
        for index in 0..e.store().shard_count() {
            e.store().lock_shard(index).check_field_expiries();
        }

        // Error precedence: WRONGTYPE -> missing fieldset -> count mismatch.
        run(&e, "SET str plain");
        assert_eq!(
            run(&e, "HIMPORT SET str nosuch 1"),
            Resp::error(WRONG_TYPE)
        );
        assert_eq!(
            run(&e, "HIMPORT SET str fs 1"),
            Resp::error(WRONG_TYPE)
        );
        assert_eq!(
            run(&e, "HIMPORT SET str fs 1 2"),
            Resp::error(WRONG_TYPE)
        );
        assert_eq!(run(&e, "GET str"), bulk("plain"));

        // DISCARD and DISCARDALL.
        assert_eq!(run(&e, "HIMPORT PREPARE fs2 only"), Resp::ok());
        assert_eq!(run(&e, "HIMPORT DISCARD nosuch"), Resp::Integer(0));
        assert_eq!(run(&e, "HIMPORT DISCARD fs2"), Resp::Integer(1));
        assert_eq!(run(&e, "HIMPORT DISCARD fs2"), Resp::Integer(0));
        assert_eq!(run(&e, "HIMPORT PREPARE fs3 p q"), Resp::ok());
        assert_eq!(run(&e, "HIMPORT DISCARDALL"), Resp::Integer(2));
        assert_eq!(run(&e, "HIMPORT DISCARDALL"), Resp::Integer(0));
        assert_eq!(
            run(&e, "HIMPORT SET h fs 1 2"),
            Resp::error("ERR no such fieldset")
        );
    }
}
