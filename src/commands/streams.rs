//! Stream commands. The data structure is [`crate::stream`].
//!
//! # Reading, and waiting
//!
//! `XREAD` and `XREADGROUP` are parsed into a [`ReadRequest`] and answered
//! by [`serve_read`], which returns `Ok(None)` when no stream has anything
//! for the reader. A request with `BLOCK` then waits, if its connection
//! can: [`crate::blocking`] keeps the request, and calls
//! [`read_or_wait`] with it again each time `XADD` (or anything that makes
//! or removes the key, or `XGROUP DESTROY`) says one of
//! [`ReadRequest::keys`] is worth another look. The first call replaces
//! `$`, `+` and every other ID with the position it stands for, so a later
//! one reads from where the first found nothing, however often it is
//! repeated. Where nothing can wait (inside `EXEC`), the reply is the null
//! array a timeout gets.
//!
//! # What the journal holds
//!
//! Most stream commands are replayed as themselves. Those that read the
//! clock or otherwise could come out differently are logged as their
//! effect instead (see [`crate::journal`]):
//!
//! * `XADD` with `*` or `ms-*` is logged with the ID it was given.
//! * A `~` trim (`XADD` or `XTRIM`) is logged as the exact trim that removes
//!   what it removed, `MAXLEN = <length left>`, or without its trim if it
//!   removed nothing.
//! * Whatever puts a time in a group is logged as the group's new state,
//!   in records only replay understands ([`xjournal`]): a consumer with its
//!   two times, a delivery with its time and count, the group's position.
//!   That covers `XREADGROUP`, `XCLAIM`, `XAUTOCLAIM` and
//!   `XGROUP CREATECONSUMER`. Redis logs `XCLAIM ... TIME t`, which cannot
//!   be used here: replay runs with the clock at zero and `XCLAIM` refuses
//!   a time in the future.
//! * `XADD ... IDMP`/`IDMPAUTO` is logged as the plain `XADD` plus the
//!   message it remembered, or as one more duplicate; each sweep for
//!   messages that got too old is logged with the second it ran in.
//!
//! A read that only refreshes a consumer's `seen-time` is not logged,
//! as in Redis: after a restart the consumer shows the last `seen-time`
//! that was logged with something else.

use crate::commands::owned;
use crate::engine::{c_str, error_from_bytes, parse_i64, wrong_arity};
use crate::engine::{Reply, NOT_INTEGER, SYNTAX, WRONG_TYPE};
use crate::resp::Resp;
use crate::store::{Shard, Store};
use crate::stream::{Entry, Group, Iid, RefPolicy, Stream, StreamId, TrimTo, NODE_MAX_ENTRIES};
use crate::value::{Value, ValueRef};
use bytes::Bytes;
use std::ops::Bound;

const INVALID_ID: &str = "ERR Invalid stream ID specified as stream command argument";
const INVALID_START: &str = "ERR invalid start ID for the interval";
const INVALID_END: &str = "ERR invalid end ID for the interval";
const NO_SUCH_KEY: &str = "ERR no such key";
const ID_ZERO: &str = "ERR The ID specified in XADD must be greater than 0-0";
const ID_TOO_SMALL: &str =
    "ERR The ID specified in XADD is equal or smaller than the target stream top item";
const ID_EXHAUSTED: &str =
    "ERR The stream has exhausted the last possible ID, unable to add more items";
const MAXLEN_NEGATIVE: &str = "ERR The MAXLEN argument must be >= 0.";
const LIMIT_NEGATIVE: &str = "ERR The LIMIT argument must be >= 0.";
const TWO_STRATEGIES: &str =
    "ERR syntax error, MAXLEN and MINID options at the same time are not compatible";
const LIMIT_NOT_APPROXIMATE: &str =
    "ERR syntax error, LIMIT cannot be used without the special ~ option";
const LIMIT_WITHOUT_STRATEGY: &str =
    "ERR syntax error, LIMIT cannot be used without specifying a trimming strategy";
const IDMP_EXPLICIT_ID: &str =
    "ERR syntax error, IDMP/IDMPAUTO can be used only with auto-generated IDs";
const IDMP_TWICE: &str = "ERR syntax error, IDMP/IDMPAUTO specified multiple times";
const IDMP_NO_PRODUCER: &str = "ERR syntax error, IDMP requires a non-empty producer ID";
const IDMP_NO_IID: &str = "ERR syntax error, IDMP requires a non-empty idempotent ID";
const IDMPAUTO_NO_PRODUCER: &str =
    "ERR syntax error, IDMPAUTO requires a non-empty producer ID";
const KEY_REQUIRED: &str = "ERR The XGROUP subcommand requires the key to exist. Note that for CREATE you may want to use the MKSTREAM option to create an empty stream automatically.";
const BUSY_GROUP: &str = "BUSYGROUP Consumer Group name already exists";
const ENTRIES_READ_RANGE: &str = "ERR value for ENTRIESREAD must be positive or -1";
const IDS_COUNT: &str = "ERR Number of IDs must be a positive integer";
const IDS_MISMATCH: &str = "ERR The `numids` parameter must match the number of arguments";

/// The clock replay runs with (see [`crate::journal`]); no client's command
/// ever runs at it.
const REPLAY_NOW: u64 = 0;

/// Entries a `~` trim may remove when `LIMIT` does not say: Redis's
/// hundred nodes.
const DEFAULT_TRIM_LIMIT: u64 = 100 * NODE_MAX_ENTRIES as u64;

/// Most IDs or deliveries put in one journal record.
const CHUNK: usize = 512;

/// Run `name` (already upper-cased) if it is one of this module's commands;
/// return `None` if it is not.
pub(crate) fn dispatch(store: &Store, name: &[u8], args: &[Bytes], now: u64) -> Option<Reply> {
    let reply = match name {
        b"XADD" => xadd(store, args, now),
        b"XLEN" => xlen(store, args, now),
        b"XRANGE" => xrange(store, args, now, false),
        b"XREVRANGE" => xrange(store, args, now, true),
        b"XDEL" => xdel(store, args, now),
        b"XDELEX" => xdelex(store, args, now),
        b"XTRIM" => xtrim(store, args, now),
        b"XSETID" => xsetid(store, args, now),
        b"XREAD" => xread(store, false, args, now),
        b"XREADGROUP" => xread(store, true, args, now),
        b"XGROUP" => xgroup(store, args, now),
        b"XINFO" => xinfo(store, args, now),
        b"XACK" => xack(store, args, now),
        b"XACKDEL" => xackdel(store, args, now),
        b"XNACK" => xnack(store, args, now),
        b"XPENDING" => xpending(store, args, now),
        b"XCLAIM" => xclaim(store, args, now),
        b"XAUTOCLAIM" => xautoclaim(store, args, now),
        b"XCFGSET" => xcfgset(store, args, now),
        b"XIDMPRECORD" => xidmprecord(store, args, now),
        // Only the journal's own records reach this one.
        b"XJOURNAL" if now == REPLAY_NOW => xjournal(store, args),
        _ => return None,
    };
    Some(reply)
}

// ---------------------------------------------------------------------------
// Arguments and replies
// ---------------------------------------------------------------------------

/// Whether `arg` is the option `word`, as Redis compares them: ignoring
/// case, up to the first NUL.
fn is(arg: &[u8], word: &str) -> bool {
    c_str(arg).eq_ignore_ascii_case(word.as_bytes())
}

/// `strtoull` as Redis uses it for the halves of an ID: leading white space
/// and a `+` are allowed, a `-` or anything after the digits is not.
fn parse_u64(text: &[u8]) -> Option<u64> {
    let space = |b: &u8| matches!(b, b' ' | b'\t' | b'\n' | 0x0b | 0x0c | b'\r');
    let start = text.iter().position(|b| !space(b))?;
    let digits = &text[start..];
    let digits = digits.strip_prefix(b"+").unwrap_or(digits);
    if digits.is_empty() || !digits.iter().all(u8::is_ascii_digit) {
        return None;
    }
    digits.iter().try_fold(0u64, |value, digit| {
        value.checked_mul(10)?.checked_add(u64::from(digit - b'0'))
    })
}

/// A complete ID, `ms` or `ms-seq`; `missing_seq` stands in for the
/// sequence number when there is none. Redis reads it as a C string in a
/// buffer of 128 bytes.
fn parse_id(arg: &[u8], missing_seq: u64) -> Option<StreamId> {
    if arg.len() > 127 {
        return None;
    }
    let text = c_str(arg);
    match text.iter().position(|&b| b == b'-') {
        None => Some(StreamId::new(parse_u64(text)?, missing_seq)),
        Some(dash) => {
            Some(StreamId::new(parse_u64(&text[..dash])?, parse_u64(&text[dash + 1..])?))
        }
    }
}

/// An ID that must be an ID: none of `-`, `+`, `$`, `*`.
fn strict_id(arg: &[u8]) -> Result<StreamId, Resp> {
    parse_id(arg, 0).ok_or_else(|| Resp::error(INVALID_ID))
}

/// The inclusive bounds a `start end` pair of range arguments stands for:
/// `-`, `+`, an ID (an incomplete one covers its whole millisecond), or
/// either with `(` in front to leave it out.
fn parse_range(start: &[u8], end: &[u8]) -> Result<(StreamId, StreamId), Resp> {
    Ok((parse_range_start(start)?, parse_range_end(end)?))
}

fn parse_range_start(arg: &[u8]) -> Result<StreamId, Resp> {
    let text = c_str(arg);
    if arg.len() <= 127 && text == b"-" {
        return Ok(StreamId::MIN);
    }
    if arg.len() <= 127 && text == b"+" {
        return Ok(StreamId::MAX);
    }
    match arg.strip_prefix(b"(") {
        Some(rest) if arg.len() <= 127 => {
            let id = strict_id(rest)?;
            id.next().ok_or_else(|| Resp::error(INVALID_START))
        }
        _ => strict_id(arg),
    }
}

fn parse_range_end(arg: &[u8]) -> Result<StreamId, Resp> {
    let text = c_str(arg);
    if arg.len() <= 127 && text == b"-" {
        return Ok(StreamId::MIN);
    }
    if arg.len() <= 127 && text == b"+" {
        return Ok(StreamId::MAX);
    }
    let invalid = || Resp::error(INVALID_ID);
    match arg.strip_prefix(b"(") {
        Some(rest) if arg.len() <= 127 => {
            let id = parse_id(rest, u64::MAX).ok_or_else(invalid)?;
            id.prev().ok_or_else(|| Resp::error(INVALID_END))
        }
        _ => parse_id(arg, u64::MAX).ok_or_else(invalid),
    }
}

fn id_bytes(id: StreamId) -> Bytes {
    Bytes::from(id.to_string())
}

fn id_bulk(id: StreamId) -> Resp {
    Resp::Bulk(id_bytes(id))
}

fn number(value: impl ToString) -> Bytes {
    Bytes::from(value.to_string())
}

fn word(text: &'static str) -> Bytes {
    Bytes::from_static(text.as_bytes())
}

fn label(text: &'static str) -> Resp {
    Resp::Bulk(word(text))
}

/// A count or time as an integer reply; Redis keeps these in signed 64 bits.
fn integer(value: u64) -> Resp {
    Resp::Integer(value.min(i64::MAX as u64) as i64)
}

fn fields_reply(entry: &Entry<'_>) -> Resp {
    let mut items = Vec::with_capacity(entry.len() * 2);
    entry.for_each(|field, value| {
        items.push(Resp::Bulk(Bytes::copy_from_slice(field)));
        items.push(Resp::Bulk(Bytes::copy_from_slice(value)));
    });
    Resp::Array(items)
}

fn entry_reply(entry: &Entry<'_>) -> Resp {
    Resp::Array(vec![id_bulk(entry.id), fields_reply(entry)])
}

fn decimal_len(mut value: usize) -> usize {
    let mut digits = 1;
    while value >= 10 {
        value /= 10;
        digits += 1;
    }
    digits
}

/// The bytes of the line that starts a bulk string or an array of `count`.
fn header_len(count: usize) -> usize {
    1 + decimal_len(count) + 2
}

/// The bytes `reply` takes on the wire.
fn encoded_len(reply: &Resp) -> usize {
    match reply {
        Resp::Simple(text) | Resp::Error(text) => 1 + text.len() + 2,
        Resp::Integer(value) => 1 + value.to_string().len() + 2,
        Resp::Bulk(data) => header_len(data.len()) + data.len() + 2,
        Resp::Null | Resp::NullArray => 5,
        Resp::Array(items) => header_len(items.len()) + items.iter().map(encoded_len).sum::<usize>(),
        // Nothing a stream holds is any of the other kinds.
        other => other.to_bytes().len(),
    }
}

/// An error naming things the client sent, which need not be text.
fn error_with(parts: &[&[u8]]) -> Resp {
    error_from_bytes(&parts.concat())
}

fn no_group(key: &[u8], group: &[u8]) -> Resp {
    error_with(&[b"NOGROUP No such key '", c_str(key), b"' or consumer group '", c_str(group), b"'"])
}

fn no_group_for_key(key: &[u8], group: &[u8]) -> Resp {
    let parts: [&[u8]; 5] =
        [b"NOGROUP No such consumer group '", c_str(group), b"' for key name '", c_str(key), b"'"];
    error_with(&parts)
}

/// The stream under `key`: `None` if the key is missing, an error if it
/// holds another type.
fn read_stream<'a>(shard: &'a mut Shard, key: &[u8], now: u64) -> Result<Option<&'a Stream>, Resp> {
    match shard.get(key, now) {
        None => Ok(None),
        Some(ValueRef::Stream(stream)) => Ok(Some(stream)),
        Some(_) => Err(Resp::error(WRONG_TYPE)),
    }
}

/// As [`read_stream`], to change. The caller marks the shard if it does.
fn write_stream<'a>(
    shard: &'a mut Shard,
    key: &[u8],
    now: u64,
) -> Result<Option<&'a mut Stream>, Resp> {
    match shard.get_mut(key, now) {
        None => Ok(None),
        Some(Value::Stream(stream)) => Ok(Some(stream)),
        Some(_) => Err(Resp::error(WRONG_TYPE)),
    }
}

/// Run `f` with the entries of `stream` to read and one of its groups to
/// change. The group is out of `stream.groups` meanwhile.
fn with_group<T>(
    stream: &mut Stream,
    name: &[u8],
    f: impl FnOnce(&Stream, &mut Group) -> T,
) -> Option<T> {
    let (name, mut group) = stream.groups.remove_entry(name)?;
    let result = f(stream, &mut group);
    stream.groups.insert(name, group);
    Some(result)
}

/// Log `records` in place of the running command, if it is being logged.
fn log(records: Vec<Vec<Bytes>>) {
    if crate::journal::recording() {
        crate::journal::set_effect(records);
    }
}

// ---------------------------------------------------------------------------
// Journal records
// ---------------------------------------------------------------------------

fn journal_head(kind: &'static str, key: &Bytes) -> Vec<Bytes> {
    vec![word("XJOURNAL"), word(kind), key.clone()]
}

/// The record that sets a consumer's times, creating it if need be.
fn consumer_record(key: &Bytes, group: &[u8], name: &[u8], seen: u64, active: Option<u64>) -> Vec<Bytes> {
    let mut record = journal_head("CONSUMER", key);
    record.push(Bytes::copy_from_slice(group));
    record.push(Bytes::copy_from_slice(name));
    record.push(number(seen));
    record.push(active.map_or_else(|| word("-1"), number));
    record
}

/// The record that sets a group's last delivered ID and entries read.
fn group_record(key: &Bytes, name: &[u8], group: &Group) -> Vec<Bytes> {
    let mut record = journal_head("GROUP", key);
    record.push(Bytes::copy_from_slice(name));
    record.push(id_bytes(group.last_id));
    record.push(group.entries_read.map_or_else(|| word("-1"), number));
    record
}

/// The records that make each of `deliveries` (an ID and its delivery
/// count) pending for `consumer` as of `time`, in that order.
fn delivery_records(
    key: &Bytes,
    group: &[u8],
    consumer: &[u8],
    time: u64,
    deliveries: &[(StreamId, u64)],
    records: &mut Vec<Vec<Bytes>>,
) {
    for chunk in deliveries.chunks(CHUNK) {
        let mut record = journal_head("DELIVER", key);
        record.push(Bytes::copy_from_slice(group));
        record.push(Bytes::copy_from_slice(consumer));
        record.push(number(time));
        for (id, count) in chunk {
            record.push(id_bytes(*id));
            record.push(number(count));
        }
        records.push(record);
    }
}

/// The records that take `ids` off a group's pending list.
fn ack_records(key: &Bytes, group: &[u8], ids: &[StreamId], records: &mut Vec<Vec<Bytes>>) {
    for chunk in ids.chunks(CHUNK) {
        let mut record = vec![word("XACK"), key.clone(), Bytes::copy_from_slice(group)];
        record.extend(chunk.iter().map(|id| id_bytes(*id)));
        records.push(record);
    }
}

fn parse_decimal(arg: &[u8]) -> Result<u64, Resp> {
    std::str::from_utf8(arg)
        .ok()
        .and_then(|text| text.parse().ok())
        .ok_or_else(|| Resp::error("ERR bad XJOURNAL record"))
}

/// A time or count that may be absent, written `-1`.
fn parse_optional(arg: &[u8]) -> Result<Option<u64>, Resp> {
    if arg == b"-1" {
        Ok(None)
    } else {
        parse_decimal(arg).map(Some)
    }
}

/// `XJOURNAL kind key ...`: apply one journal record of a kind only this
/// module writes. Each sets state outright, so replay needs no clock.
///
/// * `CONSUMER key group name seen active`
/// * `GROUP key group last-id entries-read`
/// * `DELIVER key group consumer time id count [id count ...]`
/// * `IDMP key producer auto iid id`: a remembered message
/// * `IDMPDUP key`: one more duplicate was refused
/// * `IDMPSWEEP key second`: messages too old at `second` were forgotten
fn xjournal(store: &Store, args: &[Bytes]) -> Reply {
    let bad = || Resp::error("ERR bad XJOURNAL record");
    let [kind, key, rest @ ..] = args else {
        return Err(bad());
    };
    let mut shard = store.lock(key);
    let stream = write_stream(&mut shard, key, REPLAY_NOW)?.ok_or_else(bad)?;
    match (kind.as_ref(), rest) {
        (b"CONSUMER", [group, name, seen, active]) => {
            let group = stream.groups.get_mut(group.as_ref()).ok_or_else(bad)?;
            let (seen, active) = (parse_decimal(seen)?, parse_optional(active)?);
            let (consumer, _) = group.consumer(name, seen);
            consumer.seen_time = seen;
            consumer.active_time = active;
        }
        (b"GROUP", [group, last_id, read]) => {
            let group = stream.groups.get_mut(group.as_ref()).ok_or_else(bad)?;
            group.last_id = strict_id(last_id)?;
            group.entries_read = parse_optional(read)?;
        }
        (b"DELIVER", [group, consumer, time, deliveries @ ..]) if deliveries.len() % 2 == 0 => {
            let group = stream.groups.get_mut(group.as_ref()).ok_or_else(bad)?;
            let time = parse_decimal(time)?;
            let owner = group.consumer_name(consumer).ok_or_else(bad)?;
            for pair in deliveries.chunks(2) {
                group.set_pending(strict_id(&pair[0])?, Some(&owner), time, parse_decimal(&pair[1])?);
            }
        }
        (b"IDMP", [producer, auto, iid, id]) => {
            let iid = (auto.as_ref() == b"1", owned(iid));
            stream.idmp.record(producer, iid, strict_id(id)?);
        }
        (b"IDMPDUP", []) => stream.idmp.duplicates += 1,
        (b"IDMPSWEEP", [second]) => {
            stream.idmp.sweep(parse_decimal(second)?);
        }
        _ => return Err(bad()),
    }
    shard.mark_changed();
    Ok(Resp::ok())
}

/// Forget the idempotent messages of `stream` that Redis's timer would have
/// forgotten by `now`, noting it in `records`.
fn sweep_idmp(stream: &mut Stream, key: &Bytes, now: u64, records: &mut Vec<Vec<Bytes>>) {
    // Logged even if nothing was forgotten: "swept up to this second" is
    // itself state, which decides when the next sweep runs.
    if stream.idmp.sweep_due(now) {
        stream.idmp.sweep(now / 1000);
        let mut record = journal_head("IDMPSWEEP", key);
        record.push(number(now / 1000));
        records.push(record);
    }
}

// ---------------------------------------------------------------------------
// XADD, XTRIM
// ---------------------------------------------------------------------------

/// The ID argument of `XADD`.
enum NewId {
    /// `*`
    Auto,
    /// `ms-*`
    AutoSeq(u64),
    Given(StreamId),
}

fn parse_new_id(arg: &[u8]) -> Result<NewId, Resp> {
    let text = c_str(arg);
    if arg.len() <= 127 && text == b"*" {
        return Ok(NewId::Auto);
    }
    let parsed = match text.strip_suffix(b"-*") {
        Some(ms) if arg.len() <= 127 => parse_u64(ms).map(NewId::AutoSeq),
        _ => parse_id(arg, 0).map(NewId::Given),
    };
    parsed.ok_or_else(|| Resp::error(INVALID_ID))
}

#[derive(Clone, Copy)]
struct Trim {
    to: TrimTo,
    approximate: bool,
    limit: Option<u64>,
}

impl Trim {
    /// Run on `stream`; returns how many entries went.
    fn apply(&self, stream: &mut Stream, policy: RefPolicy) -> u64 {
        let limit = match self.limit {
            _ if !self.approximate => 0,
            Some(limit) => limit,
            None => DEFAULT_TRIM_LIMIT,
        };
        stream.trim(self.to, self.approximate, limit, policy)
    }

    /// The arguments that replay this trim: itself if exact, else the exact
    /// trim that leaves `length` entries, having removed `removed`.
    fn record(&self, policy: Option<RefPolicy>, removed: u64, length: u64, out: &mut Vec<Bytes>) {
        match self.to {
            _ if self.approximate && removed == 0 => return,
            TrimTo::MinId(id) if !self.approximate => {
                out.extend([word("MINID"), word("="), id_bytes(id)]);
            }
            TrimTo::MaxLen(max) if !self.approximate => {
                out.extend([word("MAXLEN"), word("="), number(max)]);
            }
            _ => out.extend([word("MAXLEN"), word("="), number(length)]),
        }
        out.extend(policy.map(|policy| match policy {
            RefPolicy::KeepRef => word("KEEPREF"),
            RefPolicy::DelRef => word("DELREF"),
            RefPolicy::Acked => word("ACKED"),
        }));
    }
}

fn parse_policy(arg: &[u8]) -> Option<RefPolicy> {
    if is(arg, "KEEPREF") {
        Some(RefPolicy::KeepRef)
    } else if is(arg, "DELREF") {
        Some(RefPolicy::DelRef)
    } else if is(arg, "ACKED") {
        Some(RefPolicy::Acked)
    } else {
        None
    }
}

/// The options `XADD` and `XTRIM` share, and `XADD`'s own.
#[derive(Default)]
struct AddOptions<'a> {
    no_create: bool,
    trim: Option<Trim>,
    policy: Option<RefPolicy>,
    /// The producer, and the message's ID unless it is to be derived.
    idmp: Option<(&'a Bytes, Option<&'a Bytes>)>,
    /// `XADD`'s ID, and where the fields start.
    id: Option<(NewId, usize)>,
}

/// Parse the options in `args` (everything after the key). For `XADD` the
/// first argument that is not an option is the ID; `XTRIM` has none.
fn parse_add_options(args: &[Bytes], xadd: bool) -> Result<AddOptions<'_>, Resp> {
    let mut options = AddOptions::default();
    let mut strategy: Option<(TrimTo, bool)> = None;
    let mut limit = None;
    let mut at = 0;
    while at < args.len() {
        let arg = &args[at];
        // An option that needs more arguments than are left is not one.
        let left = args.len() - at - 1;
        if xadd && is(arg, "NOMKSTREAM") {
            options.no_create = true;
            at += 1;
        } else if left >= 1 && (is(arg, "MAXLEN") || is(arg, "MINID")) {
            if strategy.is_some() {
                return Err(Resp::error(TWO_STRATEGIES));
            }
            let mark = c_str(&args[at + 1]);
            let approximate = left >= 2 && mark == b"~";
            if left >= 2 && (mark == b"~" || mark == b"=") {
                at += 1;
            }
            let threshold = &args[at + 1];
            let to = if is(arg, "MAXLEN") {
                let max = parse_i64(threshold).ok_or_else(|| Resp::error(NOT_INTEGER))?;
                TrimTo::MaxLen(u64::try_from(max).map_err(|_| Resp::error(MAXLEN_NEGATIVE))?)
            } else {
                TrimTo::MinId(strict_id(threshold)?)
            };
            strategy = Some((to, approximate));
            at += 2;
        } else if left >= 1 && is(arg, "LIMIT") {
            let count = parse_i64(&args[at + 1]).ok_or_else(|| Resp::error(NOT_INTEGER))?;
            limit = Some(u64::try_from(count).map_err(|_| Resp::error(LIMIT_NEGATIVE))?);
            at += 2;
        } else if options.policy.is_none() && parse_policy(arg).is_some() {
            options.policy = parse_policy(arg);
            at += 1;
        } else if xadd && left >= 2 && is(arg, "IDMP") {
            if options.idmp.is_some() {
                return Err(Resp::error(IDMP_TWICE));
            }
            if args[at + 1].is_empty() {
                return Err(Resp::error(IDMP_NO_PRODUCER));
            }
            if args[at + 2].is_empty() {
                return Err(Resp::error(IDMP_NO_IID));
            }
            options.idmp = Some((&args[at + 1], Some(&args[at + 2])));
            at += 3;
        } else if xadd && left >= 1 && is(arg, "IDMPAUTO") {
            if options.idmp.is_some() {
                return Err(Resp::error(IDMP_TWICE));
            }
            if args[at + 1].is_empty() {
                return Err(Resp::error(IDMPAUTO_NO_PRODUCER));
            }
            options.idmp = Some((&args[at + 1], None));
            at += 2;
        } else if xadd {
            options.id = Some((parse_new_id(arg)?, at + 1));
            break;
        } else {
            return Err(Resp::error(SYNTAX));
        }
    }
    match (limit, strategy) {
        (Some(_), None) => return Err(Resp::error(LIMIT_WITHOUT_STRATEGY)),
        (Some(_), Some((_, false))) => return Err(Resp::error(LIMIT_NOT_APPROXIMATE)),
        _ => {}
    }
    options.trim = strategy.map(|(to, approximate)| Trim { to, approximate, limit });
    Ok(options)
}

/// SipHash-2-4 of `data` under the key `(k0, k1)`.
fn siphash(k0: u64, k1: u64, data: &[u8]) -> u64 {
    let mut v = [
        k0 ^ 0x736f_6d65_7073_6575,
        k1 ^ 0x646f_7261_6e64_6f6d,
        k0 ^ 0x6c79_6765_6e65_7261,
        k1 ^ 0x7465_6462_7974_6573,
    ];
    fn round(v: &mut [u64; 4]) {
        v[0] = v[0].wrapping_add(v[1]);
        v[1] = v[1].rotate_left(13) ^ v[0];
        v[0] = v[0].rotate_left(32);
        v[2] = v[2].wrapping_add(v[3]);
        v[3] = v[3].rotate_left(16) ^ v[2];
        v[0] = v[0].wrapping_add(v[3]);
        v[3] = v[3].rotate_left(21) ^ v[0];
        v[2] = v[2].wrapping_add(v[1]);
        v[1] = v[1].rotate_left(17) ^ v[2];
        v[2] = v[2].rotate_left(32);
    }
    let mut blocks = data.chunks_exact(8);
    for block in &mut blocks {
        let mut word = [0; 8];
        word.copy_from_slice(block);
        let m = u64::from_le_bytes(word);
        v[3] ^= m;
        round(&mut v);
        round(&mut v);
        v[0] ^= m;
    }
    let mut last = [0; 8];
    last[..blocks.remainder().len()].copy_from_slice(blocks.remainder());
    last[7] = data.len() as u8;
    let m = u64::from_le_bytes(last);
    v[3] ^= m;
    round(&mut v);
    round(&mut v);
    v[0] ^= m;
    v[2] ^= 0xff;
    for _ in 0..4 {
        round(&mut v);
    }
    v[0] ^ v[1] ^ v[2] ^ v[3]
}

/// The ID `IDMPAUTO` gives a message: 128 bits that depend on its fields
/// and values but not on the order of the pairs.
fn content_iid(fields: &[Bytes]) -> Bytes {
    let mut pairs: Vec<(&Bytes, &Bytes)> = fields.chunks(2).map(|pair| (&pair[0], &pair[1])).collect();
    pairs.sort_unstable();
    let mut canonical = Vec::with_capacity(fields.iter().map(|part| part.len() + 8).sum());
    for part in pairs.iter().flat_map(|(field, value)| [field, value]) {
        canonical.extend_from_slice(&(part.len() as u64).to_le_bytes());
        canonical.extend_from_slice(part);
    }
    let mut digest = Vec::with_capacity(16);
    digest.extend_from_slice(&siphash(0x0706_0504_0302_0100, 0x0f0e_0d0c_0b0a_0908, &canonical).to_le_bytes());
    digest.extend_from_slice(&siphash(0x6361_6368_796f_6e31, 0x6964_6d70_6175_746f, &canonical).to_le_bytes());
    Bytes::from(digest)
}

/// `XADD key [NOMKSTREAM] [KEEPREF|DELREF|ACKED] [IDMP pid iid|IDMPAUTO pid]
/// [MAXLEN|MINID [=|~] threshold [LIMIT n]] *|ms-*|id field value ...`
fn xadd(store: &Store, args: &[Bytes], now: u64) -> Reply {
    if args.len() < 4 {
        return Err(wrong_arity("xadd"));
    }
    let key = &args[0];
    let options = parse_add_options(&args[1..], true)?;
    let Some((new_id, fields_at)) = &options.id else {
        return Err(wrong_arity("xadd"));
    };
    if options.idmp.is_some() && !matches!(new_id, NewId::Auto) {
        return Err(Resp::error(IDMP_EXPLICIT_ID));
    }
    let fields = &args[1 + fields_at..];
    if fields.is_empty() || fields.len() % 2 == 1 {
        return Err(wrong_arity("xadd"));
    }
    if matches!(new_id, NewId::Given(StreamId::MIN)) {
        return Err(Resp::error(ID_ZERO));
    }

    let mut shard = store.lock(key);
    let last = match read_stream(&mut shard, key, now)? {
        Some(stream) => stream.last_id,
        None if options.no_create => return Ok(Resp::Null),
        None => StreamId::MIN,
    };
    let too_small = || Resp::error(ID_TOO_SMALL);
    let id = match *new_id {
        _ if last == StreamId::MAX => None,
        NewId::Auto if now > last.ms => Some(StreamId::new(now, 0)),
        NewId::Auto => last.next(),
        NewId::AutoSeq(ms) if ms > last.ms => Some(StreamId::new(ms, 0)),
        NewId::AutoSeq(ms) if ms == last.ms && last.seq < u64::MAX => last.next(),
        NewId::AutoSeq(_) => return Err(too_small()),
        NewId::Given(id) if id > last => Some(id),
        NewId::Given(_) => return Err(too_small()),
    };
    let id = id.ok_or_else(|| Resp::error(ID_EXHAUSTED))?;

    let stream = match shard.get_or_insert_with(key, now, || Value::Stream(Box::default())) {
        Value::Stream(stream) => stream,
        _ => return Err(Resp::error(WRONG_TYPE)),
    };
    let mut records = Vec::new();
    let iid: Option<(&Bytes, Iid)> = options.idmp.map(|(producer, iid)| match iid {
        Some(iid) => (producer, (false, iid.clone())),
        None => (producer, (true, content_iid(fields))),
    });
    if let Some((producer, iid)) = &iid {
        sweep_idmp(stream, key, now, &mut records);
        if let Some(known) = stream.idmp.lookup(producer, iid) {
            stream.idmp.duplicates += 1;
            records.push(journal_head("IDMPDUP", key));
            shard.mark_changed();
            log(records);
            return Ok(id_bulk(known));
        }
    }
    stream.append(id, fields);
    let policy = options.policy.unwrap_or(RefPolicy::KeepRef);
    let removed = options.trim.map_or(0, |trim| trim.apply(stream, policy));
    let length = stream.len();
    let plain = matches!(new_id, NewId::Given(_))
        && iid.is_none()
        && !options.trim.is_some_and(|trim| trim.approximate);
    if !plain && crate::journal::recording() {
        let mut record = Vec::with_capacity(fields.len() + 8);
        record.extend([word("XADD"), key.clone()]);
        if let Some(trim) = options.trim {
            trim.record(options.policy, removed, length, &mut record);
        }
        record.push(id_bytes(id));
        record.extend_from_slice(fields);
        records.push(record);
    }
    if let Some((producer, (auto, iid))) = iid {
        let mut record = journal_head("IDMP", key);
        record.extend([owned(producer), word(if auto { "1" } else { "0" }), iid.clone(), id_bytes(id)]);
        records.push(record);
        stream.idmp.record(producer, (auto, owned(&iid)), id);
    }
    shard.mark_changed();
    // An entry for those blocked in XREAD or XREADGROUP on this key.
    shard.signal(key);
    if !plain {
        log(records);
    }
    Ok(id_bulk(id))
}

/// `XTRIM key MAXLEN|MINID [=|~] threshold [LIMIT n] [KEEPREF|DELREF|ACKED]`
fn xtrim(store: &Store, args: &[Bytes], now: u64) -> Reply {
    if args.len() < 3 {
        return Err(wrong_arity("xtrim"));
    }
    let key = &args[0];
    let options = parse_add_options(&args[1..], false)?;
    let Some(trim) = options.trim else {
        return Err(Resp::error(SYNTAX));
    };
    let mut shard = store.lock(key);
    let Some(stream) = write_stream(&mut shard, key, now)? else {
        return Ok(Resp::Integer(0));
    };
    let removed = trim.apply(stream, options.policy.unwrap_or(RefPolicy::KeepRef));
    let length = stream.len();
    if removed > 0 {
        shard.mark_changed();
        if trim.approximate {
            let mut record = vec![word("XTRIM"), key.clone()];
            trim.record(options.policy, removed, length, &mut record);
            log(vec![record]);
        }
    }
    Ok(integer(removed))
}

// ---------------------------------------------------------------------------
// XLEN, XRANGE, XREVRANGE, XDEL, XDELEX, XSETID
// ---------------------------------------------------------------------------

fn xlen(store: &Store, args: &[Bytes], now: u64) -> Reply {
    let [key] = args else {
        return Err(wrong_arity("xlen"));
    };
    let mut shard = store.lock(key);
    Ok(integer(read_stream(&mut shard, key, now)?.map_or(0, Stream::len)))
}

/// `XRANGE key start end [COUNT n]` and `XREVRANGE key end start [COUNT n]`.
fn xrange(store: &Store, args: &[Bytes], now: u64, reverse: bool) -> Reply {
    let [key, first, second, rest @ ..] = args else {
        return Err(wrong_arity(if reverse { "xrevrange" } else { "xrange" }));
    };
    let (start, end) = if reverse {
        let end = parse_range_end(first)?;
        (parse_range_start(second)?, end)
    } else {
        parse_range(first, second)?
    };
    let mut count = None;
    let mut rest = rest;
    while let [option, more @ ..] = rest {
        let [value, more @ ..] = more else {
            return Err(Resp::error(SYNTAX));
        };
        if !is(option, "COUNT") {
            return Err(Resp::error(SYNTAX));
        }
        count = Some(parse_i64(value).ok_or_else(|| Resp::error(NOT_INTEGER))?);
        rest = more;
    }
    let mut shard = store.lock(key);
    let Some(stream) = read_stream(&mut shard, key, now)? else {
        return Ok(Resp::Array(Vec::new()));
    };
    let count = match count {
        Some(count) if count <= 0 => return Ok(Resp::NullArray),
        Some(count) => usize::try_from(count).unwrap_or(usize::MAX),
        None => usize::MAX,
    };
    let entries: Vec<Resp> = if reverse {
        let found = stream.iter_back_from(end).take_while(|entry| entry.id >= start);
        found.take(count).map(|entry| entry_reply(&entry)).collect()
    } else {
        let found = stream.iter_from(start).take_while(|entry| entry.id <= end);
        found.take(count).map(|entry| entry_reply(&entry)).collect()
    };
    Ok(Resp::Array(entries))
}

fn xdel(store: &Store, args: &[Bytes], now: u64) -> Reply {
    let Some((key, ids)) = args.split_first().filter(|(_, ids)| !ids.is_empty()) else {
        return Err(wrong_arity("xdel"));
    };
    let mut shard = store.lock(key);
    let Some(stream) = write_stream(&mut shard, key, now)? else {
        return Ok(Resp::Integer(0));
    };
    let ids = ids.iter().map(|id| strict_id(id)).collect::<Result<Vec<_>, _>>()?;
    let deleted = ids.into_iter().filter(|id| stream.delete(*id)).count();
    if deleted > 0 {
        shard.mark_changed();
    }
    Ok(Resp::Integer(deleted as i64))
}

/// The `[KEEPREF|DELREF|ACKED] IDS n id ...` that ends `XDELEX` and
/// `XACKDEL`, the policy on either side: the policy and the ID arguments.
fn parse_ids_block(args: &[Bytes]) -> Result<(RefPolicy, &[Bytes]), Resp> {
    let mut policy = None;
    let mut ids = None;
    let mut at = 0;
    while at < args.len() {
        let arg = &args[at];
        if policy.is_none() && parse_policy(arg).is_some() {
            policy = parse_policy(arg);
            at += 1;
        } else if is(arg, "IDS") && at + 1 < args.len() {
            let count = parse_i64(&args[at + 1]).and_then(|count| usize::try_from(count).ok());
            let count = count.filter(|&count| count > 0).ok_or_else(|| Resp::error(IDS_COUNT))?;
            let from = at + 2;
            if args.len() - from < count {
                return Err(Resp::error(IDS_MISMATCH));
            }
            ids = Some(&args[from..from + count]);
            at = from + count;
        } else {
            return Err(Resp::error(SYNTAX));
        }
    }
    let ids = ids.ok_or_else(|| Resp::error(SYNTAX))?;
    Ok((policy.unwrap_or(RefPolicy::KeepRef), ids))
}

/// Delete entry `id` as `policy` allows: 1 if it went, 2 if a group still
/// needs it, -1 if there is no such entry; and whether anything changed.
/// The groups come first: under `ACKED` an ID some group has yet to reach
/// is "needed" even when no entry has it, and `DELREF` takes an ID off the
/// pending lists even when its entry is already gone.
fn delete_with_policy(stream: &mut Stream, id: StreamId, policy: RefPolicy) -> (i64, bool) {
    if policy == RefPolicy::Acked && !stream.acked_by_all(id) {
        return (2, false);
    }
    let dropped = policy == RefPolicy::DelRef && stream.drop_references(id);
    if stream.delete(id) {
        (1, true)
    } else {
        (-1, dropped)
    }
}

/// `XDELEX key [KEEPREF|DELREF|ACKED] IDS n id ...`
fn xdelex(store: &Store, args: &[Bytes], now: u64) -> Reply {
    if args.len() < 4 {
        return Err(wrong_arity("xdelex"));
    }
    let key = &args[0];
    let mut shard = store.lock(key);
    let exists = read_stream(&mut shard, key, now)?.is_some();
    let (policy, ids) = parse_ids_block(&args[1..])?;
    let Some(stream) = write_stream(&mut shard, key, now)?.filter(|_| exists) else {
        return Ok(Resp::Array(vec![Resp::Integer(-1); ids.len()]));
    };
    let ids = ids.iter().map(|id| strict_id(id)).collect::<Result<Vec<_>, _>>()?;
    let mut changed = false;
    let mut results = Vec::with_capacity(ids.len());
    for id in ids {
        let (result, change) = delete_with_policy(stream, id, policy);
        changed |= change;
        results.push(Resp::Integer(result));
    }
    if changed {
        shard.mark_changed();
    }
    Ok(Resp::Array(results))
}

/// `XSETID key last-id [ENTRIESADDED n] [MAXDELETEDID id]`
fn xsetid(store: &Store, args: &[Bytes], now: u64) -> Reply {
    let [key, id, options @ ..] = args else {
        return Err(wrong_arity("xsetid"));
    };
    let id = strict_id(id)?;
    let (mut added, mut max_deleted) = (None, None);
    let mut options = options;
    while let [option, rest @ ..] = options {
        let [value, rest @ ..] = rest else {
            return Err(Resp::error(SYNTAX));
        };
        if is(option, "ENTRIESADDED") {
            let count = parse_i64(value).ok_or_else(|| Resp::error(NOT_INTEGER))?;
            let positive = u64::try_from(count);
            added = Some(positive.map_err(|_| Resp::error("ERR entries_added must be positive"))?);
        } else if is(option, "MAXDELETEDID") {
            let deleted = strict_id(value)?;
            if id < deleted {
                return Err(Resp::error("ERR The ID specified in XSETID is smaller than the provided max_deleted_entry_id"));
            }
            max_deleted = Some(deleted);
        } else {
            return Err(Resp::error(SYNTAX));
        }
        options = rest;
    }
    let mut shard = store.lock(key);
    let Some(stream) = write_stream(&mut shard, key, now)? else {
        return Err(Resp::error(NO_SUCH_KEY));
    };
    if id < stream.max_deleted {
        return Err(Resp::error(
            "ERR The ID specified in XSETID is smaller than current max_deleted_entry_id",
        ));
    }
    if stream.last_entry().is_some_and(|last| id < last.id) {
        return Err(Resp::error(
            "ERR The ID specified in XSETID is smaller than the target stream top item",
        ));
    }
    if added.is_some_and(|added| added < stream.len()) {
        return Err(Resp::error(
            "ERR The entries_added specified in XSETID is smaller than the target stream length",
        ));
    }
    let before = (stream.last_id, stream.entries_added, stream.max_deleted);
    stream.last_id = id;
    stream.entries_added = added.unwrap_or(stream.entries_added);
    stream.max_deleted = max_deleted.unwrap_or(stream.max_deleted);
    let mut changed = before != (stream.last_id, stream.entries_added, stream.max_deleted);
    // No group may have read more than was ever added, from now on.
    if let Some(added) = added {
        for group in stream.groups.values_mut() {
            if group.entries_read.is_some_and(|read| read > added) {
                group.entries_read = Some(added);
                changed = true;
            }
        }
    }
    if changed {
        shard.mark_changed_unwatched();
    }
    Ok(Resp::ok())
}

// ---------------------------------------------------------------------------
// XREAD, XREADGROUP
// ---------------------------------------------------------------------------

/// Where a reader wants one stream read from.
enum Start {
    /// As the client wrote it; [`serve_read`] has not looked at it yet.
    Unresolved(Bytes),
    /// Entries after this ID.
    After(StreamId),
    /// `XREADGROUP ... >`: entries the group has not delivered yet.
    New,
    /// `XREADGROUP ... id`: the consumer's own pending entries after it.
    History(StreamId),
}

/// An `XREAD` or `XREADGROUP`, parsed. See the module documentation.
pub(crate) struct ReadRequest {
    /// The group and the consumer, for `XREADGROUP`.
    group: Option<(Bytes, Bytes)>,
    no_ack: bool,
    /// `CLAIM min-idle-time`.
    claim: Option<u64>,
    /// Most entries per stream; 0 for no limit.
    count: u64,
    /// Most entries in all.
    max_count: Option<u64>,
    /// Stop adding entries once the reply is this many bytes.
    max_size: Option<u64>,
    block: Option<u64>,
    streams: Vec<(Bytes, Start)>,
}

impl ReadRequest {
    /// `XREAD [COUNT n] [MAXCOUNT n] [MAXSIZE n] [BLOCK ms] STREAMS key ...
    /// id ...`, and `XREADGROUP GROUP group consumer [NOACK] [CLAIM ms]`
    /// with the same.
    pub(crate) fn parse(group_command: bool, args: &[Bytes], now: u64) -> Result<ReadRequest, Resp> {
        let name = if group_command { "xreadgroup" } else { "xread" };
        if args.len() < if group_command { 6 } else { 3 } {
            return Err(wrong_arity(name));
        }
        let mut request = ReadRequest {
            group: None,
            no_ack: false,
            claim: None,
            count: 0,
            max_count: None,
            max_size: None,
            block: None,
            streams: Vec::new(),
        };
        let only_group = |option: &str| {
            Resp::error(format!(
                "ERR The {option} option is only supported by XREADGROUP. You called XREAD instead."
            ))
        };
        let positive = |arg: &Bytes, option: &str| {
            let value = parse_i64(arg).ok_or_else(|| Resp::error(NOT_INTEGER))?;
            match u64::try_from(value) {
                Ok(value) if value > 0 => Ok(value),
                _ => Err(Resp::error(format!("ERR {option} must be a positive integer"))),
            }
        };
        let mut found_streams = false;
        let mut at = 0;
        while at < args.len() {
            let arg = &args[at];
            let left = args.len() - at - 1;
            if is(arg, "BLOCK") && left >= 1 {
                let timeout = parse_i64(&args[at + 1])
                    .ok_or_else(|| Resp::error("ERR timeout is not an integer or out of range"))?;
                let timeout =
                    u64::try_from(timeout).map_err(|_| Resp::error("ERR timeout is negative"))?;
                if timeout.checked_add(now).is_none_or(|until| until > i64::MAX as u64) {
                    return Err(Resp::error("ERR timeout is out of range"));
                }
                request.block = Some(timeout);
                at += 2;
            } else if is(arg, "COUNT") && left >= 1 {
                let count = parse_i64(&args[at + 1]).ok_or_else(|| Resp::error(NOT_INTEGER))?;
                request.count = u64::try_from(count).unwrap_or(0);
                at += 2;
            } else if is(arg, "MAXCOUNT") && left >= 1 {
                request.max_count = Some(positive(&args[at + 1], "MAXCOUNT")?);
                at += 2;
            } else if is(arg, "MAXSIZE") && left >= 1 {
                request.max_size = Some(positive(&args[at + 1], "MAXSIZE")?);
                at += 2;
            } else if is(arg, "STREAMS") && left >= 1 {
                let rest = &args[at + 1..];
                if rest.len() % 2 == 1 {
                    return Err(Resp::error(if group_command {
                        "ERR Unbalanced 'xreadgroup' list of streams: for each stream key an ID or '>' must be specified."
                    } else {
                        "ERR Unbalanced 'xread' list of streams: for each stream key an ID, '+', or '$' must be specified."
                    }));
                }
                let (keys, ids) = rest.split_at(rest.len() / 2);
                let pairs = keys.iter().zip(ids);
                request.streams =
                    pairs.map(|(key, id)| (key.clone(), Start::Unresolved(id.clone()))).collect();
                found_streams = true;
                break;
            } else if is(arg, "GROUP") && left >= 2 {
                if !group_command {
                    return Err(only_group("GROUP"));
                }
                request.group = Some((args[at + 1].clone(), args[at + 2].clone()));
                at += 3;
            } else if is(arg, "NOACK") {
                if !group_command {
                    return Err(only_group("NOACK"));
                }
                request.no_ack = true;
                at += 1;
            } else if is(arg, "CLAIM") && left >= 1 {
                if !group_command {
                    return Err(only_group("CLAIM"));
                }
                let idle = parse_i64(&args[at + 1]).ok_or_else(|| {
                    Resp::error("ERR min-idle-time is not an integer or out of range")
                })?;
                let idle = u64::try_from(idle);
                request.claim = Some(idle.map_err(|_| {
                    Resp::error("ERR min-idle-time must be a positive integer")
                })?);
                at += 2;
            } else {
                return Err(Resp::error(SYNTAX));
            }
        }
        if !found_streams {
            return Err(Resp::error(SYNTAX));
        }
        if request.count > 0 && request.max_count.is_some_and(|max| max < request.count) {
            return Err(Resp::error("ERR MAXCOUNT must be greater than or equal to COUNT"));
        }
        if group_command && request.group.is_none() {
            return Err(Resp::error("ERR Missing GROUP option for XREADGROUP"));
        }
        Ok(request)
    }

    /// How long the client asked to wait for entries, if it did.
    pub(crate) fn block(&self) -> Option<u64> {
        self.block
    }

    /// The keys whose streams this request reads: a write to any of them
    /// may give [`serve_read`] something to return.
    pub(crate) fn keys(&self) -> impl Iterator<Item = &Bytes> {
        self.streams.iter().map(|(key, _)| key)
    }
}

/// What a read may still return.
struct Budget {
    count: u64,
    max_count: Option<u64>,
    max_size: Option<u64>,
    /// Entries returned so far, over all streams.
    total: u64,
    /// Bytes of reply written so far, as Redis counts them: without the
    /// lengths of the arrays still open.
    used: u64,
    /// Whether the reply is for a RESP3 connection, where a stream is an
    /// entry of a map and not an array of two: four bytes less each.
    resp3: bool,
}

impl Budget {
    /// Whether another stream may be started.
    fn open(&self) -> bool {
        self.max_count.is_none_or(|max| self.total < max)
            && (self.total == 0 || self.max_size.is_none_or(|max| self.used < max))
    }

    /// Whether a stream that has `taken` entries may have one more.
    fn room(&self, taken: usize) -> bool {
        (self.count == 0 || (taken as u64) < self.count) && self.open()
    }

    fn start_stream(&mut self, key: &[u8]) {
        let pair = if self.resp3 { 0 } else { header_len(2) };
        self.used += (pair + header_len(key.len()) + key.len() + 2) as u64;
    }

    fn add(&mut self, item: &Resp) {
        self.total += 1;
        self.used += encoded_len(item) as u64;
    }

    fn end_stream(&mut self, key: &Bytes, items: Vec<Resp>) -> Resp {
        self.used += header_len(items.len()) as u64;
        Resp::Array(vec![Resp::Bulk(key.clone()), Resp::Array(items)])
    }
}

/// Answer `request` from what the streams hold at `now`: `Ok(None)` if no
/// stream has anything for it. See the module documentation.
pub(crate) fn serve_read(
    store: &Store,
    request: &mut ReadRequest,
    now: u64,
) -> Result<Option<Resp>, Resp> {
    let keys: Vec<Bytes> = request.keys().cloned().collect();
    let mut locked = store.lock_many(&keys);

    // Every stream is checked before any is read: a failed command must
    // leave no consumer created and nothing delivered.
    for (key, start) in &mut request.streams {
        // A request that is served again (one that waited) is checked again
        // only for its group: a reader without one does not care what has
        // become of a stream it found nothing in.
        let arg = match start {
            Start::Unresolved(arg) => Some(&*arg),
            _ if request.group.is_some() => None,
            _ => continue,
        };
        let stream = read_stream(locked.shard(key), key, now)?;
        if let Some((group, _)) = &request.group {
            if !stream.is_some_and(|stream| stream.groups.contains_key(group.as_ref())) {
                let parts: [&[u8]; 5] = [
                    b"NOGROUP No such key '",
                    c_str(key),
                    b"' or consumer group '",
                    c_str(group),
                    b"' in XREADGROUP with GROUP option",
                ];
                return Err(error_with(&parts));
            }
        }
        let Some(arg) = arg else {
            continue;
        };
        let symbol = c_str(arg);
        *start = if request.group.is_some() {
            if symbol == b">" {
                Start::New
            } else if symbol == b"$" || symbol == b"+" {
                let symbol = String::from_utf8_lossy(symbol);
                return Err(Resp::error(format!("ERR The {symbol} ID is meaningless in the context of XREADGROUP: you want to read the history of this consumer by specifying a proper ID, or use the > ID to get new messages. The {symbol} ID would just return an empty result set.")));
            } else {
                Start::History(strict_id(arg)?)
            }
        } else if symbol == b"$" {
            Start::After(stream.map_or(StreamId::MIN, |stream| stream.last_id))
        } else if symbol == b"+" {
            // The last entry, or once there is one.
            match stream.and_then(Stream::last_entry) {
                Some(last) => Start::After(last.id.prev().unwrap_or(StreamId::MIN)),
                None => Start::After(stream.map_or(StreamId::MIN, |stream| stream.last_id)),
            }
        } else if symbol == b">" {
            return Err(Resp::error("ERR The > ID can be specified only when calling XREADGROUP using the GROUP <group> <consumer> option."));
        } else {
            Start::After(strict_id(arg)?)
        };
    }

    let mut budget = Budget {
        count: request.count,
        max_count: request.max_count,
        max_size: request.max_size,
        total: 0,
        used: 0,
        resp3: crate::resp::for_resp3(),
    };
    let mut replies = Vec::new();
    let mut records = Vec::new();
    // A stream read for its history ends claiming, for the streams after
    // it too.
    let mut claim = request.claim;
    for (key, start) in &request.streams {
        if !budget.open() {
            break;
        }
        let shard = locked.shard(key);
        if let (Start::After(after), None) = (start, &request.group) {
            let Ok(Some(stream)) = read_stream(shard, key, now) else {
                continue;
            };
            if stream.is_empty() || stream.last_id <= *after {
                continue;
            }
            let Some(from) = after.next() else {
                continue;
            };
            let mut entries = stream.iter_from(from).peekable();
            if entries.peek().is_none() {
                continue;
            }
            budget.start_stream(key);
            let mut items = Vec::new();
            for entry in entries {
                if !budget.room(items.len()) {
                    break;
                }
                let item = entry_reply(&entry);
                budget.add(&item);
                items.push(item);
            }
            replies.push(budget.end_stream(key, items));
        } else if let Some((group, consumer)) = &request.group {
            let Ok(Some(stream)) = write_stream(shard, key, now) else {
                continue;
            };
            if matches!(start, Start::History(_)) {
                claim = None;
            }
            let reader =
                GroupReader { key, group, consumer, no_ack: request.no_ack, claim, now };
            let served = with_group(stream, group, |stream, group| {
                reader.serve(stream, group, start, &mut budget, &mut records)
            });
            let Some((reply, changed)) = served else {
                continue;
            };
            replies.extend(reply);
            if changed {
                shard.mark_changed_unwatched();
            }
        }
    }
    if !records.is_empty() {
        log(records);
    }
    // Each stream is its key and its entries: pairs in RESP2, a map in RESP3.
    let empty = replies.is_empty();
    let keyed = replies.into_iter().flat_map(|reply| match reply {
        Resp::Array(pair) => pair,
        other => vec![other],
    });
    Ok(if empty { None } else { Some(Resp::Keyed(keyed.collect())) })
}

/// One stream's part of an `XREADGROUP`.
struct GroupReader<'a> {
    key: &'a Bytes,
    group: &'a Bytes,
    consumer: &'a Bytes,
    no_ack: bool,
    claim: Option<u64>,
    now: u64,
}

impl GroupReader<'_> {
    /// Deliver to the consumer what `start` asks for and `budget` allows.
    /// Returns the stream's part of the reply, if it has one, and whether
    /// anything changed that the journal must hold (its records are added
    /// to `records`).
    fn serve(
        &self,
        stream: &Stream,
        group: &mut Group,
        start: &Start,
        budget: &mut Budget,
        records: &mut Vec<Vec<Bytes>>,
    ) -> (Option<Resp>, bool) {
        let now = self.now;
        let (consumer, created) = group.consumer(self.consumer, now);
        consumer.seen_time = now;
        let Some(owner) = group.consumer_name(self.consumer) else {
            return (None, false);
        };
        let mut items = Vec::new();
        // What became pending for the consumer, with its delivery count.
        let mut deliveries = Vec::new();
        let mut moved = false;
        let mut active = false;
        budget.start_stream(self.key);
        match start {
            Start::History(after) => {
                // One lookup per entry given, so that a consumer with a
                // long list pays for what it asked for and no more.
                let mut cursor = *after;
                while budget.room(items.len()) {
                    let mine = &group.consumers[&owner].pending;
                    let next = mine.range((Bound::Excluded(cursor), Bound::Unbounded)).next();
                    let Some(&id) = next else {
                        break;
                    };
                    cursor = id;
                    let Some(entry) = stream.get(id) else {
                        // Deleted since: named, but not delivered again.
                        let item = Resp::Array(vec![id_bulk(id), Resp::NullArray]);
                        budget.add(&item);
                        items.push(item);
                        continue;
                    };
                    let item = entry_reply(&entry);
                    budget.add(&item);
                    items.push(item);
                    let count = group.pending().get(&id).map_or(0, |pending| pending.delivery_count);
                    let count = count.saturating_add(1).min(i64::MAX as u64);
                    group.set_pending(id, Some(&owner), now, count);
                    deliveries.push((id, count));
                }
            }
            _ => {
                if let Some(max_time) = self.claim.and_then(|idle| now.checked_sub(idle)) {
                    group.claim_idle(&owner, max_time, now, |id, pending| {
                        if !budget.room(items.len()) {
                            return None;
                        }
                        let Some(entry) = stream.get(id) else {
                            return Some(None);
                        };
                        let item = Resp::Array(vec![
                            id_bulk(id),
                            fields_reply(&entry),
                            integer(now - pending.delivery_time),
                            integer(pending.delivery_count),
                        ]);
                        budget.add(&item);
                        items.push(item);
                        let count = pending.delivery_count.saturating_add(1).min(i64::MAX as u64);
                        deliveries.push((id, count));
                        Some(Some(count))
                    });
                }
                active = !items.is_empty();
                let waiting = !stream.is_empty() && stream.last_id > group.last_id;
                if let Some(from) = group.last_id.next().filter(|_| waiting) {
                    let first = stream.first_id();
                    for entry in stream.iter_from(from) {
                        if !budget.room(items.len()) {
                            break;
                        }
                        let mut item = vec![id_bulk(entry.id), fields_reply(&entry)];
                        if self.claim.is_some() {
                            item.extend([Resp::Integer(0), Resp::Integer(0)]);
                        }
                        let item = Resp::Array(item);
                        budget.add(&item);
                        items.push(item);
                        group.entries_read = stream.read_after_delivery(group, entry.id, first);
                        group.last_id = entry.id;
                        moved = true;
                        if !self.no_ack {
                            group.set_pending(entry.id, Some(&owner), now, 1);
                            deliveries.push((entry.id, 1));
                        }
                    }
                }
                // An entry delivered without becoming pending does not count.
                active = active || (moved && !self.no_ack);
            }
        }
        if active {
            if let Some(consumer) = group.consumers.get_mut(&owner) {
                consumer.active_time = Some(now);
            }
        }
        let changed = created || moved || !deliveries.is_empty();
        if changed {
            let active_time = group.consumers.get(&owner).and_then(|consumer| consumer.active_time);
            records.push(consumer_record(self.key, self.group, &owner, now, active_time));
            if moved {
                records.push(group_record(self.key, self.group, group));
            }
            delivery_records(self.key, self.group, &owner, now, &deliveries, records);
        }
        if items.is_empty() && !matches!(start, Start::History(_)) {
            // Nothing new: the stream is left out, and its key was not sent.
            budget.used -= (header_len(2) + header_len(self.key.len()) + self.key.len() + 2) as u64;
            return (None, changed);
        }
        (Some(budget.end_stream(self.key, items)), changed)
    }
}

fn xread(store: &Store, group_command: bool, args: &[Bytes], now: u64) -> Reply {
    let mut request = ReadRequest::parse(group_command, args, now)?;
    Ok(read_or_wait(store, &mut request, now))
}

/// Answer `request` from what the streams hold, or with the null array if
/// they hold nothing for it, in which case a request with `BLOCK` also says
/// that it would wait ([`crate::blocking::would_block`]).
pub(crate) fn read_or_wait(store: &Store, request: &mut ReadRequest, now: u64) -> Resp {
    let reply = match serve_read(store, request, now) {
        Ok(Some(reply)) => Ok(reply),
        Ok(None) => match request.block() {
            Some(timeout) => crate::blocking::would_block(timeout, Resp::NullArray),
            None => Ok(Resp::NullArray),
        },
        Err(error) => Err(error),
    };
    reply.unwrap_or_else(|error| error)
}

// ---------------------------------------------------------------------------
// XGROUP
// ---------------------------------------------------------------------------

const XGROUP_HELP: [&str; 16] = [
    "XGROUP <subcommand> [<arg> [value] [opt] ...]. Subcommands are:",
    "CREATE <key> <groupname> <id|$> [option]",
    "    Create a new consumer group. Options are:",
    "    * MKSTREAM",
    "      Create the empty stream if it does not exist.",
    "    * ENTRIESREAD entries_read",
    "      Set the group's entries_read counter (internal use).",
    "CREATECONSUMER <key> <groupname> <consumer>",
    "    Create a new consumer in the specified group.",
    "DELCONSUMER <key> <groupname> <consumer>",
    "    Remove the specified consumer.",
    "DESTROY <key> <groupname>",
    "    Remove the specified group.",
    "SETID <key> <groupname> <id|$> [ENTRIESREAD entries_read]",
    "    Set the current group ID and entries_read counter.",
    "HELP",
];

const XINFO_HELP: [&str; 8] = [
    "XINFO <subcommand> [<arg> [value] [opt] ...]. Subcommands are:",
    "CONSUMERS <key> <groupname>",
    "    Show consumers of <groupname>.",
    "GROUPS <key>",
    "    Show the stream consumer groups.",
    "STREAM <key> [FULL [COUNT <count>]",
    "    Show information about the stream.",
    "HELP",
];

fn help(lines: &[&'static str]) -> Resp {
    let lines = lines.iter().copied().chain(["    Print this help."]);
    Resp::Array(lines.map(Resp::simple).collect())
}

fn unknown_subcommand(command: &str, sub: &[u8]) -> Resp {
    let tail = format!("'. Try {command} HELP.");
    error_with(&[b"ERR unknown subcommand '", c_str(sub), tail.as_bytes()])
}

fn bad_subcommand(command: &str, sub: &[u8]) -> Resp {
    let tail = format!("'. Try {command} HELP.");
    let parts: [&[u8]; 3] =
        [b"ERR unknown subcommand or wrong number of arguments for '", c_str(sub), tail.as_bytes()];
    error_with(&parts)
}

/// The `ENTRIESREAD` argument: `None` for -1, "not known".
fn parse_entries_read(arg: &[u8]) -> Result<Option<u64>, Resp> {
    match parse_i64(arg).ok_or_else(|| Resp::error(NOT_INTEGER))? {
        -1 => Ok(None),
        read => u64::try_from(read).map(Some).map_err(|_| Resp::error(ENTRIES_READ_RANGE)),
    }
}

/// A group's position as the client gave it: `$` is the stream's last ID.
fn parse_group_id(arg: &[u8], stream: Option<&Stream>) -> Result<StreamId, Resp> {
    if arg.len() <= 127 && c_str(arg) == b"$" {
        Ok(stream.map_or(StreamId::MIN, |stream| stream.last_id))
    } else {
        strict_id(arg)
    }
}

fn xgroup(store: &Store, args: &[Bytes], now: u64) -> Reply {
    let Some((sub, rest)) = args.split_first() else {
        return Err(wrong_arity("xgroup"));
    };
    let arity = |name: &str| Err(wrong_arity(&format!("xgroup|{name}")));
    if is(sub, "HELP") {
        return if rest.is_empty() { Ok(help(&XGROUP_HELP)) } else { arity("help") };
    }
    if is(sub, "CREATE") {
        let [key, name, id, options @ ..] = rest else {
            return arity("create");
        };
        let (mut create, mut read) = (false, None);
        let mut at = 0;
        while at < options.len() {
            if is(&options[at], "MKSTREAM") {
                create = true;
                at += 1;
            } else if is(&options[at], "ENTRIESREAD") && at + 1 < options.len() {
                read = parse_entries_read(&options[at + 1])?;
                at += 2;
            } else {
                return Err(bad_subcommand("XGROUP", sub));
            }
        }
        // Too many options are refused only once each has been read.
        if args.len() > 7 {
            return Err(bad_subcommand("XGROUP", sub));
        }
        let mut shard = store.lock(key);
        let existing = read_stream(&mut shard, key, now)?;
        if existing.is_none() && !create {
            return Err(Resp::error(KEY_REQUIRED));
        }
        let id = parse_group_id(id, existing)?;
        if existing.is_some_and(|stream| stream.groups.contains_key(name.as_ref())) {
            return Err(Resp::error(BUSY_GROUP));
        }
        let stream = match shard.get_or_insert_with(key, now, || Value::Stream(Box::default())) {
            Value::Stream(stream) => stream,
            _ => return Err(Resp::error(WRONG_TYPE)),
        };
        let read = read.map(|read| read.min(stream.entries_added));
        stream.groups.insert(owned(name), Group::new(id, read));
        shard.mark_changed_unwatched();
        return Ok(Resp::ok());
    }
    if is(sub, "SETID") {
        let [key, name, id, options @ ..] = rest else {
            return arity("setid");
        };
        let read = match options {
            [] => None,
            // The count is read before anything after it is refused.
            [option, read, extra @ ..] if is(option, "ENTRIESREAD") => {
                let read = parse_entries_read(read)?;
                if !extra.is_empty() {
                    return Err(bad_subcommand("XGROUP", sub));
                }
                read
            }
            _ => return Err(bad_subcommand("XGROUP", sub)),
        };
        let mut shard = store.lock(key);
        let stream = write_stream(&mut shard, key, now)?.ok_or_else(|| Resp::error(KEY_REQUIRED))?;
        if !stream.groups.contains_key(name.as_ref()) {
            return Err(no_group_for_key(key, name));
        }
        // Unlike CREATE, the ends of the ID space can be named.
        let id = match c_str(id) {
            b"-" if id.len() <= 127 => StreamId::MIN,
            b"+" if id.len() <= 127 => StreamId::MAX,
            _ => parse_group_id(id, Some(stream))?,
        };
        let read = read.map(|read| read.min(stream.entries_added));
        let Some(group) = stream.groups.get_mut(name.as_ref()) else {
            return Err(no_group_for_key(key, name));
        };
        if (group.last_id, group.entries_read) != (id, read) {
            group.last_id = id;
            group.entries_read = read;
            shard.mark_changed_unwatched();
        }
        return Ok(Resp::ok());
    }
    let (name, count) = if is(sub, "DESTROY") {
        ("destroy", 2)
    } else if is(sub, "CREATECONSUMER") {
        ("createconsumer", 3)
    } else if is(sub, "DELCONSUMER") {
        ("delconsumer", 3)
    } else {
        return Err(unknown_subcommand("XGROUP", sub));
    };
    if rest.len() != count {
        return arity(name);
    }
    let (key, group_name) = (&rest[0], &rest[1]);
    let mut shard = store.lock(key);
    let stream = write_stream(&mut shard, key, now)?.ok_or_else(|| Resp::error(KEY_REQUIRED))?;
    if name == "destroy" {
        let destroyed = stream.groups.remove(group_name.as_ref()).is_some();
        if destroyed {
            shard.mark_changed_unwatched();
            // Those blocked in XREADGROUP on the group are told it is gone.
            shard.signal(key);
        }
        return Ok(Resp::Integer(i64::from(destroyed)));
    }
    let Some(group) = stream.groups.get_mut(group_name.as_ref()) else {
        return Err(no_group_for_key(key, group_name));
    };
    let consumer = &rest[2];
    if name == "createconsumer" {
        let (_, created) = group.consumer(consumer, now);
        if created {
            shard.mark_changed_unwatched();
            log(vec![consumer_record(key, group_name, consumer, now, None)]);
        }
        return Ok(Resp::Integer(i64::from(created)));
    }
    let pending = group.remove_consumer(consumer);
    if pending.is_some() {
        shard.mark_changed_unwatched();
    }
    Ok(Resp::Integer(pending.unwrap_or(0) as i64))
}

// ---------------------------------------------------------------------------
// XINFO
// ---------------------------------------------------------------------------

fn optional(value: Option<i64>) -> Resp {
    value.map_or(Resp::Null, Resp::Integer)
}

fn entries_read_reply(group: &Group) -> Resp {
    group.entries_read.map_or(Resp::Null, integer)
}

/// The fields `XINFO STREAM` starts with, short or `FULL`.
fn stream_summary(stream: &Stream, now: u64) -> Vec<Resp> {
    let (producers, messages) = stream.idmp.tracked(now);
    vec![
        label("length"),
        integer(stream.len()),
        label("radix-tree-keys"),
        integer(stream.radix_tree_keys() as u64),
        label("radix-tree-nodes"),
        integer(stream.radix_tree_nodes() as u64),
        label("last-generated-id"),
        id_bulk(stream.last_id),
        label("max-deleted-entry-id"),
        id_bulk(stream.max_deleted),
        label("entries-added"),
        integer(stream.entries_added),
        label("recorded-first-entry-id"),
        id_bulk(stream.first_id()),
        label("idmp-duration"),
        integer(stream.idmp.duration),
        label("idmp-maxsize"),
        integer(stream.idmp.maxsize),
        label("pids-tracked"),
        integer(producers as u64),
        label("iids-tracked"),
        integer(messages as u64),
        label("iids-added"),
        integer(stream.idmp.added),
        label("iids-duplicates"),
        integer(stream.idmp.duplicates),
    ]
}

fn full_group(stream: &Stream, name: &Bytes, group: &Group, limit: usize) -> Resp {
    let pending = group.pending().iter().take(limit).map(|(id, pending)| {
        Resp::Array(vec![
            id_bulk(*id),
            Resp::Bulk(pending.owner.clone().unwrap_or_default()),
            integer(pending.delivery_time),
            integer(pending.delivery_count),
        ])
    });
    let consumers = group.consumers.iter().map(|(name, consumer)| {
        let pending = consumer.pending.iter().take(limit).filter_map(|id| {
            let pending = group.pending().get(id)?;
            Some(Resp::Array(vec![
                id_bulk(*id),
                integer(pending.delivery_time),
                integer(pending.delivery_count),
            ]))
        });
        Resp::Map(vec![
            label("name"),
            Resp::Bulk(name.clone()),
            label("seen-time"),
            integer(consumer.seen_time),
            label("active-time"),
            consumer.active_time.map_or(Resp::Integer(-1), integer),
            label("pel-count"),
            integer(consumer.pending.len() as u64),
            label("pending"),
            Resp::Array(pending.collect()),
        ])
    });
    Resp::Map(vec![
        label("name"),
        Resp::Bulk(name.clone()),
        label("last-delivered-id"),
        id_bulk(group.last_id),
        label("entries-read"),
        entries_read_reply(group),
        label("lag"),
        optional(stream.lag(group)),
        label("pel-count"),
        integer(group.pending().len() as u64),
        label("nacked-count"),
        integer(group.nacked()),
        label("pending"),
        Resp::Array(pending.collect()),
        label("consumers"),
        Resp::Array(consumers.collect()),
    ])
}

fn xinfo(store: &Store, args: &[Bytes], now: u64) -> Reply {
    let Some((sub, rest)) = args.split_first() else {
        return Err(wrong_arity("xinfo"));
    };
    let arity = |name: &str| Err(wrong_arity(&format!("xinfo|{name}")));
    if is(sub, "HELP") {
        return if rest.is_empty() { Ok(help(&XINFO_HELP)) } else { arity("help") };
    }
    let missing = || Resp::error(NO_SUCH_KEY);
    if is(sub, "STREAM") {
        let Some((key, options)) = rest.split_first() else {
            return arity("stream");
        };
        let mut shard = store.lock(key);
        let stream = read_stream(&mut shard, key, now)?.ok_or_else(missing)?;
        let limit = match options {
            [] => None,
            [full] if is(full, "FULL") => Some(10),
            [full, count, limit] if is(full, "FULL") && is(count, "COUNT") => {
                let limit = parse_i64(limit).ok_or_else(|| Resp::error(NOT_INTEGER))?;
                Some(usize::try_from(limit).ok().filter(|&limit| limit > 0).unwrap_or(usize::MAX))
            }
            _ => return Err(bad_subcommand("XINFO", sub)),
        };
        let mut reply = stream_summary(stream, now);
        let Some(limit) = limit else {
            let entry = |entry: Option<Entry<'_>>| entry.map_or(Resp::Null, |entry| entry_reply(&entry));
            reply.extend([
                label("groups"),
                integer(stream.groups.len() as u64),
                label("first-entry"),
                entry(stream.first_entry()),
                label("last-entry"),
                entry(stream.last_entry()),
            ]);
            return Ok(Resp::Map(reply));
        };
        let entries = stream.iter_from(StreamId::MIN).take(limit);
        let groups = stream.groups.iter().map(|(name, group)| full_group(stream, name, group, limit));
        reply.extend([
            label("entries"),
            Resp::Array(entries.map(|entry| entry_reply(&entry)).collect()),
            label("groups"),
            Resp::Array(groups.collect()),
        ]);
        return Ok(Resp::Map(reply));
    }
    if is(sub, "GROUPS") {
        let [key] = rest else {
            return arity("groups");
        };
        let mut shard = store.lock(key);
        let stream = read_stream(&mut shard, key, now)?.ok_or_else(missing)?;
        let groups = stream.groups.iter().map(|(name, group)| {
            Resp::Map(vec![
                label("name"),
                Resp::Bulk(name.clone()),
                label("consumers"),
                integer(group.consumers.len() as u64),
                label("pending"),
                integer(group.pending().len() as u64),
                label("last-delivered-id"),
                id_bulk(group.last_id),
                label("entries-read"),
                entries_read_reply(group),
                label("lag"),
                optional(stream.lag(group)),
            ])
        });
        return Ok(Resp::Array(groups.collect()));
    }
    if is(sub, "CONSUMERS") {
        let [key, name] = rest else {
            return arity("consumers");
        };
        let mut shard = store.lock(key);
        let stream = read_stream(&mut shard, key, now)?.ok_or_else(missing)?;
        let group = stream.groups.get(name.as_ref()).ok_or_else(|| no_group_for_key(key, name))?;
        let consumers = group.consumers.iter().map(|(name, consumer)| {
            let since = |time: u64| Resp::Integer(now.saturating_sub(time).min(i64::MAX as u64) as i64);
            Resp::Map(vec![
                label("name"),
                Resp::Bulk(name.clone()),
                label("pending"),
                integer(consumer.pending.len() as u64),
                label("idle"),
                since(consumer.seen_time),
                label("inactive"),
                consumer.active_time.map_or(Resp::Integer(-1), since),
            ])
        });
        return Ok(Resp::Array(consumers.collect()));
    }
    Err(unknown_subcommand("XINFO", sub))
}

// ---------------------------------------------------------------------------
// XACK, XACKDEL, XNACK, XPENDING
// ---------------------------------------------------------------------------

fn xack(store: &Store, args: &[Bytes], now: u64) -> Reply {
    let [key, name, ids @ ..] = args else {
        return Err(wrong_arity("xack"));
    };
    if ids.is_empty() {
        return Err(wrong_arity("xack"));
    }
    let mut shard = store.lock(key);
    let group = write_stream(&mut shard, key, now)?;
    let Some(group) = group.and_then(|stream| stream.groups.get_mut(name.as_ref())) else {
        return Ok(Resp::Integer(0));
    };
    let ids = ids.iter().map(|id| strict_id(id)).collect::<Result<Vec<_>, _>>()?;
    let acked = ids.into_iter().filter(|id| group.remove_pending(*id).is_some()).count();
    if acked > 0 {
        shard.mark_changed_unwatched();
    }
    Ok(Resp::Integer(acked as i64))
}

/// `XACKDEL key group [KEEPREF|DELREF|ACKED] IDS n id ...`
fn xackdel(store: &Store, args: &[Bytes], now: u64) -> Reply {
    if args.len() < 5 {
        return Err(wrong_arity("xackdel"));
    }
    let (key, name) = (&args[0], &args[1]);
    let mut shard = store.lock(key);
    read_stream(&mut shard, key, now)?;
    let (policy, ids) = parse_ids_block(&args[2..])?;
    let stream = write_stream(&mut shard, key, now)?;
    let Some(stream) = stream.filter(|stream| stream.groups.contains_key(name.as_ref())) else {
        return Ok(Resp::Array(vec![Resp::Integer(-1); ids.len()]));
    };
    let ids = ids.iter().map(|id| strict_id(id)).collect::<Result<Vec<_>, _>>()?;
    let mut changed = false;
    let mut deleted = false;
    let mut results = Vec::with_capacity(ids.len());
    for id in ids {
        let acked = stream.groups.get_mut(name.as_ref()).and_then(|group| group.remove_pending(id));
        if acked.is_none() {
            results.push(Resp::Integer(-1));
            continue;
        }
        changed = true;
        // The entry may be gone already; the reference is what was asked for.
        let kept = policy == RefPolicy::Acked && !stream.acked_by_all(id);
        if !kept {
            if policy == RefPolicy::DelRef {
                stream.drop_references(id);
            }
            stream.delete(id);
            deleted = true;
        }
        results.push(Resp::Integer(if kept { 2 } else { 1 }));
    }
    // An acknowledgement alone is not a write a watcher hears of.
    if deleted {
        shard.mark_changed();
    } else if changed {
        shard.mark_changed_unwatched();
    }
    Ok(Resp::Array(results))
}

/// `XNACK key group SILENT|FAIL|FATAL IDS n id ... [RETRYCOUNT n] [FORCE]`:
/// give pending entries back to the group, owned by no consumer.
fn xnack(store: &Store, args: &[Bytes], now: u64) -> Reply {
    if args.len() < 6 {
        return Err(wrong_arity("xnack"));
    }
    let (key, name, mode) = (&args[0], &args[1], &args[2]);
    let mut shard = store.lock(key);
    let stream = write_stream(&mut shard, key, now)?;
    let Some(stream) = stream.filter(|stream| stream.groups.contains_key(name.as_ref())) else {
        return Err(no_group(key, name));
    };
    if !["SILENT", "FAIL", "FATAL"].iter().any(|known| is(mode, known)) {
        return Err(Resp::error("ERR mode must be SILENT, FAIL, or FATAL"));
    }
    let (mut ids, mut retry, mut force) = (None, None, false);
    let options = &args[3..];
    let mut at = 0;
    while at < options.len() {
        let option = &options[at];
        if is(option, "IDS") && at + 1 < options.len() {
            let count = parse_i64(&options[at + 1]).and_then(|count| usize::try_from(count).ok());
            let count = count.filter(|&count| count > 0);
            let count = count.ok_or_else(|| Resp::error("ERR numids must be a positive integer"))?;
            let from = at + 2;
            if options.len() - from < count {
                return Err(Resp::error("ERR number of IDs doesn't match numids"));
            }
            ids = Some(&options[from..from + count]);
            at = from + count;
        } else if is(option, "RETRYCOUNT") && at + 1 < options.len() {
            let count = parse_i64(&options[at + 1]).ok_or_else(|| Resp::error(NOT_INTEGER))?;
            let count = u64::try_from(count);
            retry = Some(count.map_err(|_| Resp::error("ERR Invalid RETRYCOUNT value, must be >= 0"))?);
            at += 2;
        } else if is(option, "FORCE") {
            force = true;
            at += 1;
        } else {
            return Err(error_with(&[b"ERR Unrecognized XNACK option '", c_str(option), b"'"]));
        }
    }
    let ids = ids.ok_or_else(|| Resp::error("ERR syntax error, expected IDS keyword"))?;
    let ids = ids.iter().map(|id| strict_id(id)).collect::<Result<Vec<_>, _>>()?;
    let nacked = with_group(stream, name, |stream, group| {
        let mut nacked = 0;
        for id in ids {
            let count = match group.pending().get(&id) {
                Some(pending) => pending.delivery_count,
                None if force && stream.contains(id) => 0,
                None => continue,
            };
            let count = match retry {
                Some(retry) => retry,
                None if is(mode, "SILENT") => count.saturating_sub(1),
                None if is(mode, "FATAL") => i64::MAX as u64,
                None => count,
            };
            group.set_pending(id, None, 0, count);
            nacked += 1;
        }
        nacked
    });
    let nacked = nacked.unwrap_or(0);
    if nacked > 0 {
        shard.mark_changed_unwatched();
    }
    Ok(Resp::Integer(nacked))
}

/// `XPENDING key group [[IDLE ms] start end count [consumer]]`
fn xpending(store: &Store, args: &[Bytes], now: u64) -> Reply {
    if args.len() < 2 {
        return Err(wrong_arity("xpending"));
    }
    let (key, name) = (&args[0], &args[1]);
    if args.len() == 2 {
        let mut shard = store.lock(key);
        let stream = read_stream(&mut shard, key, now)?;
        let group = stream.and_then(|stream| stream.groups.get(name.as_ref()));
        let group = group.ok_or_else(|| no_group(key, name))?;
        let pending = group.pending();
        let (Some((first, _)), Some((last, _))) = (pending.first_key_value(), pending.last_key_value())
        else {
            return Ok(Resp::Array(vec![Resp::Integer(0), Resp::Null, Resp::Null, Resp::NullArray]));
        };
        let consumers = group.consumers.iter().filter(|(_, consumer)| !consumer.pending.is_empty());
        let consumers = consumers.map(|(name, consumer)| {
            Resp::Array(vec![Resp::Bulk(name.clone()), Resp::Bulk(number(consumer.pending.len()))])
        });
        return Ok(Resp::Array(vec![
            integer(pending.len() as u64),
            id_bulk(*first),
            id_bulk(*last),
            Resp::Array(consumers.collect()),
        ]));
    }
    if !(5..=8).contains(&args.len()) {
        return Err(Resp::error(SYNTAX));
    }
    let mut min_idle = 0;
    let mut at = 2;
    if is(&args[2], "IDLE") {
        let idle = parse_i64(&args[3]).ok_or_else(|| Resp::error(NOT_INTEGER))?;
        if args.len() < 7 {
            return Err(Resp::error(SYNTAX));
        }
        min_idle = u64::try_from(idle).unwrap_or(0);
        at = 4;
    }
    let count = parse_i64(&args[at + 2]).ok_or_else(|| Resp::error(NOT_INTEGER))?;
    let (start, end) = parse_range(&args[at], &args[at + 1])?;
    let consumer = args.get(at + 3);
    let mut shard = store.lock(key);
    let stream = read_stream(&mut shard, key, now)?;
    let group = stream.and_then(|stream| stream.groups.get(name.as_ref()));
    let group = group.ok_or_else(|| no_group(key, name))?;
    let count = usize::try_from(count).unwrap_or(0);
    if count == 0 || start > end {
        return Ok(Resp::Array(Vec::new()));
    }
    let row = |id: StreamId| {
        let pending = group.pending().get(&id)?;
        if min_idle > 0 && now.saturating_sub(pending.delivery_time) < min_idle {
            return None;
        }
        let idle = match pending.owner {
            Some(_) => integer(now.saturating_sub(pending.delivery_time)),
            None => Resp::Integer(-1),
        };
        Some(Resp::Array(vec![
            id_bulk(id),
            Resp::Bulk(pending.owner.clone().unwrap_or_default()),
            idle,
            integer(pending.delivery_count),
        ]))
    };
    let rows: Vec<Resp> = match consumer {
        Some(consumer) => match group.consumers.get(consumer.as_ref()) {
            Some(consumer) => {
                consumer.pending.range(start..=end).filter_map(|id| row(*id)).take(count).collect()
            }
            None => Vec::new(),
        },
        None => group.pending().range(start..=end).filter_map(|(id, _)| row(*id)).take(count).collect(),
    };
    Ok(Resp::Array(rows))
}

// ---------------------------------------------------------------------------
// XCLAIM, XAUTOCLAIM
// ---------------------------------------------------------------------------

/// What a claim did, for the journal.
#[derive(Default)]
struct Claimed {
    /// Entries now pending for the consumer, with their delivery counts.
    deliveries: Vec<(StreamId, u64)>,
    /// Pending entries dropped because the stream no longer has them.
    dropped: Vec<StreamId>,
    created: bool,
    moved: bool,
}

impl Claimed {
    /// Log the claim by `consumer`, whose deliveries are as of `time`, if
    /// it changed anything. Returns whether it did.
    fn log(self, key: &Bytes, name: &[u8], group: &Group, consumer: &[u8], time: u64) -> bool {
        if !self.created && !self.moved && self.deliveries.is_empty() && self.dropped.is_empty() {
            return false;
        }
        let mut records = Vec::new();
        ack_records(key, name, &self.dropped, &mut records);
        if self.moved {
            records.push(group_record(key, name, group));
        }
        if let Some(state) = group.consumers.get(consumer) {
            records.push(consumer_record(key, name, consumer, state.seen_time, state.active_time));
        }
        delivery_records(key, name, consumer, time, &self.deliveries, &mut records);
        log(records);
        true
    }
}

/// `XCLAIM key group consumer min-idle-time id ... [IDLE ms] [TIME ms]
/// [RETRYCOUNT n] [FORCE] [JUSTID] [LASTID id]`
fn xclaim(store: &Store, args: &[Bytes], now: u64) -> Reply {
    let [key, name, consumer, min_idle, rest @ ..] = args else {
        return Err(wrong_arity("xclaim"));
    };
    if rest.is_empty() {
        return Err(wrong_arity("xclaim"));
    }
    let mut shard = store.lock(key);
    let stream = write_stream(&mut shard, key, now)?;
    let Some(stream) = stream.filter(|stream| stream.groups.contains_key(name.as_ref())) else {
        return Err(no_group(key, name));
    };
    let invalid = |what: &str| Resp::error(format!("ERR Invalid {what} argument for XCLAIM"));
    let min_idle = parse_i64(min_idle).ok_or_else(|| invalid("min-idle-time"))?;
    let min_idle = u64::try_from(min_idle).unwrap_or(0);
    let ids: Vec<StreamId> = rest.iter().map_while(|id| parse_id(id, 0)).collect();
    let options = &rest[ids.len()..];
    let (mut time, mut retry, mut force, mut just_id, mut last_id) = (None, None, false, false, None);
    let mut at = 0;
    while at < options.len() {
        let option = &options[at];
        let value = options.get(at + 1);
        at += 2;
        if is(option, "FORCE") {
            force = true;
            at -= 1;
        } else if is(option, "JUSTID") {
            just_id = true;
            at -= 1;
        } else if let (true, Some(value)) = (is(option, "IDLE"), value) {
            let idle = parse_i64(value).ok_or_else(|| invalid("IDLE option"))?;
            time = Some((now as i64).saturating_sub(idle));
        } else if let (true, Some(value)) = (is(option, "TIME"), value) {
            time = Some(parse_i64(value).ok_or_else(|| invalid("TIME option"))?);
        } else if let (true, Some(value)) = (is(option, "RETRYCOUNT"), value) {
            let count = parse_i64(value).ok_or_else(|| invalid("RETRYCOUNT option"))?;
            retry = u64::try_from(count).ok().or(retry);
        } else if let (true, Some(value)) = (is(option, "LASTID"), value) {
            last_id = Some(strict_id(value)?);
        } else {
            return Err(error_with(&[b"ERR Unrecognized XCLAIM option '", c_str(option), b"'"]));
        }
    }
    // A time that is not in the past is not believed.
    let time = time.and_then(|time| u64::try_from(time).ok()).filter(|&time| time <= now);
    let time = time.unwrap_or(now);

    let mut claimed = Claimed::default();
    let mut replies = Vec::new();
    with_group(stream, name, |stream, group| {
        if last_id.is_some_and(|last_id| last_id > group.last_id) {
            group.last_id = last_id.unwrap_or(group.last_id);
            claimed.moved = true;
        }
        let (state, created) = group.consumer(consumer, now);
        state.seen_time = now;
        claimed.created = created;
        let Some(owner) = group.consumer_name(consumer) else {
            return;
        };
        for id in ids {
            let entry = stream.get(id);
            let (count, delivered) = match group.pending().get(&id) {
                Some(pending) => (pending.delivery_count, pending.delivery_time),
                // A pending entry made for the occasion has been delivered
                // once, at no time at all.
                None if force && entry.is_some() => (1, 0),
                None => continue,
            };
            let Some(entry) = entry else {
                group.remove_pending(id);
                claimed.dropped.push(id);
                continue;
            };
            if min_idle > 0 && now.saturating_sub(delivered) < min_idle {
                continue;
            }
            let count = match retry {
                Some(retry) => retry,
                None if just_id => count,
                None => count.saturating_add(1).min(i64::MAX as u64),
            };
            group.set_pending(id, Some(&owner), time, count);
            claimed.deliveries.push((id, count));
            replies.push(if just_id { id_bulk(id) } else { entry_reply(&entry) });
        }
        if !claimed.deliveries.is_empty() {
            if let Some(state) = group.consumers.get_mut(&owner) {
                state.active_time = Some(now);
            }
        }
    });
    let changed = match stream.groups.get(name.as_ref()) {
        Some(group) => claimed.log(key, name, group, consumer, time),
        None => false,
    };
    if changed {
        shard.mark_changed_unwatched();
    }
    Ok(Resp::Array(replies))
}

/// Most entries Redis will make room to report in one `XAUTOCLAIM`; what
/// the reference build's allocator refuses beyond.
const AUTOCLAIM_MAX_COUNT: i64 = 0x700_0000_0000;

/// `XAUTOCLAIM key group consumer min-idle-time start [COUNT n] [JUSTID]`
fn xautoclaim(store: &Store, args: &[Bytes], now: u64) -> Reply {
    let [key, name, consumer, min_idle, start, options @ ..] = args else {
        return Err(wrong_arity("xautoclaim"));
    };
    let min_idle = parse_i64(min_idle)
        .ok_or_else(|| Resp::error("ERR Invalid min-idle-time argument for XAUTOCLAIM"))?;
    let min_idle = u64::try_from(min_idle).unwrap_or(0);
    let start = parse_range_start(start)?;
    let (mut count, mut just_id) = (100, false);
    let mut at = 0;
    while at < options.len() {
        if is(&options[at], "COUNT") && at + 1 < options.len() {
            let limit = parse_i64(&options[at + 1]).filter(|limit| (1..=i64::MAX / 16).contains(limit));
            count = limit.ok_or_else(|| Resp::error("ERR COUNT must be > 0"))?;
            at += 2;
        } else if is(&options[at], "JUSTID") {
            just_id = true;
            at += 1;
        } else {
            return Err(Resp::error(SYNTAX));
        }
    }
    let mut shard = store.lock(key);
    let stream = write_stream(&mut shard, key, now)?;
    let Some(stream) = stream.filter(|stream| stream.groups.contains_key(name.as_ref())) else {
        return Err(no_group(key, name));
    };
    if count > AUTOCLAIM_MAX_COUNT {
        return Err(Resp::error(
            "ERR Insufficient memory, failed allocating transient memory, COUNT too high.",
        ));
    }
    let mut claimed = Claimed::default();
    let mut replies = Vec::new();
    let mut next = StreamId::MIN;
    with_group(stream, name, |stream, group| {
        let (state, created) = group.consumer(consumer, now);
        state.seen_time = now;
        claimed.created = created;
        let Some(owner) = group.consumer_name(consumer) else {
            return;
        };
        // Redis looks at ten pending entries for each one it may return.
        let mut attempts = count.saturating_mul(10);
        let mut left = count;
        let mut cursor = Bound::Included(start);
        loop {
            let found = group.pending().range((cursor, Bound::Unbounded)).next();
            let Some((id, count, delivered)) =
                found.map(|(id, pending)| (*id, pending.delivery_count, pending.delivery_time))
            else {
                break;
            };
            if attempts == 0 || left == 0 {
                next = id;
                break;
            }
            attempts -= 1;
            cursor = Bound::Excluded(id);
            let Some(entry) = stream.get(id) else {
                group.remove_pending(id);
                claimed.dropped.push(id);
                left -= 1;
                continue;
            };
            if min_idle > 0 && now.saturating_sub(delivered) < min_idle {
                continue;
            }
            let count = if just_id { count } else { count.saturating_add(1).min(i64::MAX as u64) };
            group.set_pending(id, Some(&owner), now, count);
            claimed.deliveries.push((id, count));
            replies.push(if just_id { id_bulk(id) } else { entry_reply(&entry) });
            left -= 1;
        }
        if !claimed.deliveries.is_empty() {
            if let Some(state) = group.consumers.get_mut(&owner) {
                state.active_time = Some(now);
            }
        }
    });
    let deleted = claimed.dropped.iter().map(|id| id_bulk(*id)).collect();
    let changed = match stream.groups.get(name.as_ref()) {
        Some(group) => claimed.log(key, name, group, consumer, now),
        None => false,
    };
    if changed {
        shard.mark_changed_unwatched();
    }
    Ok(Resp::Array(vec![id_bulk(next), Resp::Array(replies), Resp::Array(deleted)]))
}

// ---------------------------------------------------------------------------
// XCFGSET, XIDMPRECORD
// ---------------------------------------------------------------------------

/// `XCFGSET key [IDMP-DURATION seconds] [IDMP-MAXSIZE entries]`
fn xcfgset(store: &Store, args: &[Bytes], now: u64) -> Reply {
    let Some((key, options)) = args.split_first() else {
        return Err(wrong_arity("xcfgset"));
    };
    let mut shard = store.lock(key);
    let stream = write_stream(&mut shard, key, now)?.ok_or_else(|| Resp::error(NO_SUCH_KEY))?;
    let (mut duration, mut maxsize) = (None, None);
    let mut at = 0;
    while at < options.len() {
        let (slot, name, most, unit) = if is(&options[at], "IDMP-DURATION") {
            (&mut duration, "IDMP-DURATION", 86_400, "seconds")
        } else if is(&options[at], "IDMP-MAXSIZE") {
            (&mut maxsize, "IDMP-MAXSIZE", 10_000, "entries")
        } else {
            return Err(Resp::error(SYNTAX));
        };
        let Some(value) = options.get(at + 1) else {
            return Err(Resp::error(SYNTAX));
        };
        if slot.is_some() {
            return Err(Resp::error(format!("ERR {name} specified multiple times")));
        }
        let value = parse_i64(value).ok_or_else(|| Resp::error(NOT_INTEGER))?;
        if !(1..=most).contains(&value) {
            return Err(Resp::error(format!("ERR {name} must be between 1 and {most} {unit}")));
        }
        *slot = Some(value as u64);
        at += 2;
    }
    if duration.is_none() && maxsize.is_none() {
        return Err(Resp::error("ERR At least one parameter must be specified"));
    }
    let wanted = (duration.unwrap_or(stream.idmp.duration), maxsize.unwrap_or(stream.idmp.maxsize));
    if wanted != (stream.idmp.duration, stream.idmp.maxsize) {
        // What was remembered under the old settings is forgotten.
        (stream.idmp.duration, stream.idmp.maxsize) = wanted;
        stream.idmp.clear();
        shard.mark_changed_unwatched();
    }
    Ok(Resp::ok())
}

/// `XIDMPRECORD key producer iid id`: remember that the producer's message
/// `iid` is the entry `id`.
fn xidmprecord(store: &Store, args: &[Bytes], now: u64) -> Reply {
    let [key, producer, iid, id] = args else {
        return Err(wrong_arity("xidmprecord"));
    };
    let id = strict_id(id)?;
    if producer.is_empty() {
        return Err(Resp::error("ERR producer ID must be non-empty"));
    }
    if iid.is_empty() {
        return Err(Resp::error("ERR idempotent ID must be non-empty"));
    }
    let mut shard = store.lock(key);
    let stream = write_stream(&mut shard, key, now)?.ok_or_else(|| Resp::error(NO_SUCH_KEY))?;
    if !stream.contains(id) {
        return Err(Resp::error("ERR No such message in stream"));
    }
    let mut records = Vec::new();
    sweep_idmp(stream, key, now, &mut records);
    let swept = !records.is_empty();
    let iid = (false, iid.clone());
    let known = stream.idmp.lookup(producer, &iid);
    if known.is_none() {
        stream.idmp.record(producer, (false, owned(&iid.1)), id);
        records.push(args_record("XIDMPRECORD", args));
    }
    if swept || known.is_none() {
        shard.mark_changed_unwatched();
        log(records);
    }
    match known {
        Some(known) if known != id => {
            Err(Resp::error("ERR IID already exists for this producer with a different stream ID"))
        }
        _ => Ok(Resp::ok()),
    }
}

/// A command as a journal record.
fn args_record(name: &'static str, args: &[Bytes]) -> Vec<Bytes> {
    let mut record = Vec::with_capacity(args.len() + 1);
    record.push(word(name));
    record.extend_from_slice(args);
    record
}

// ---------------------------------------------------------------------------
// Snapshots
// ---------------------------------------------------------------------------
//
// A stream is a header and then whatever it holds, each a list of byte
// strings that starts with its kind; [`crate::journal`] puts the key in
// front. Numbers are decimal, IDs `ms-seq`, an unknown count or time `-1`.
//
//   H last-id max-deleted-id entries-added idmp-duration idmp-maxsize
//     iids-added iids-duplicates swept-second
//   E (id flags field-count field value ...)...   in order; flag 1 marks an
//     entry since deleted, 2 the first entry of a node
//   G group last-id entries-read
//   C group consumer seen-time active-time
//   P group (id owned owner delivery-time delivery-count)...   oldest
//     delivery first
//   I producer (auto iid id)...   oldest first
//   R token...   the shape of the index over the nodes, after the entries
//     (see `Stream::radix_tokens`)
//
// Deleted entries are kept because the nodes are: where a node ends decides
// `radix-tree-keys` and what the next `~` trim removes.

/// Call `emit` with the records that rebuild `stream`, none much longer
/// than `chunk` strings.
pub(crate) fn dump(stream: &Stream, chunk: usize, emit: &mut dyn FnMut(Vec<Bytes>)) {
    let idmp = &stream.idmp;
    emit(vec![
        word("H"),
        id_bytes(stream.last_id),
        id_bytes(stream.max_deleted),
        number(stream.entries_added),
        number(idmp.duration),
        number(idmp.maxsize),
        number(idmp.added),
        number(idmp.duplicates),
        number(idmp.swept),
    ]);
    // Emits `record` and starts the next one, once it is long enough.
    let mut flush = |record: &mut Vec<Bytes>, head: &[Bytes], force: bool| {
        if record.len() > head.len() && (force || record.len() >= chunk) {
            emit(std::mem::replace(record, head.to_vec()));
        }
    };
    let head = [word("E")];
    let mut record = head.to_vec();
    for node in stream.nodes() {
        for (at, (entry, deleted)) in node.entries().enumerate() {
            let flags = u8::from(deleted) + 2 * u8::from(at == 0);
            record.extend([id_bytes(entry.id), number(flags), number(entry.len())]);
            record.extend(entry.to_vec());
            flush(&mut record, &head, false);
        }
    }
    flush(&mut record, &head, true);
    for (name, group) in &stream.groups {
        let read = group.entries_read.map_or_else(|| word("-1"), number);
        flush(&mut vec![word("G"), name.clone(), id_bytes(group.last_id), read], &[], true);
        for (consumer, state) in &group.consumers {
            let active = state.active_time.map_or_else(|| word("-1"), number);
            let record = vec![word("C"), name.clone(), consumer.clone(), number(state.seen_time), active];
            flush(&mut { record }, &[], true);
        }
        let head = [word("P"), name.clone()];
        let mut record = head.to_vec();
        for (_, id) in group.pending_by_time() {
            let Some(pending) = group.pending().get(&id) else {
                continue;
            };
            record.extend([
                id_bytes(id),
                word(if pending.owner.is_some() { "1" } else { "0" }),
                pending.owner.clone().unwrap_or_default(),
                number(pending.delivery_time),
                number(pending.delivery_count),
            ]);
            flush(&mut record, &head, false);
        }
        flush(&mut record, &head, true);
    }
    for tokens in stream.radix_tokens().chunks(chunk.max(1)) {
        let mut record = vec![word("R")];
        record.extend_from_slice(tokens);
        flush(&mut record, &[], true);
    }
    for (name, producer) in &idmp.producers {
        let head = [word("I"), name.clone()];
        let mut record = head.to_vec();
        for ((auto, iid), id) in producer.iter() {
            record.extend([word(if *auto { "1" } else { "0" }), iid.clone(), id_bytes(*id)]);
            flush(&mut record, &head, false);
        }
        flush(&mut record, &head, true);
    }
}

/// Apply one of [`dump`]'s records to `stream`, which its `H` record
/// started empty. An error says what was wrong with the record.
pub(crate) fn load(stream: &mut Stream, record: &[Bytes]) -> Result<(), &'static str> {
    let decimal = |arg: &Bytes| -> Result<u64, &'static str> {
        std::str::from_utf8(arg).ok().and_then(|text| text.parse().ok()).ok_or("stream number")
    };
    let optional = |arg: &Bytes| if arg.as_ref() == b"-1" { Ok(None) } else { decimal(arg).map(Some) };
    let id = |arg: &Bytes| parse_id(arg, 0).ok_or("stream ID");
    let Some((kind, data)) = record.split_first() else {
        return Err("empty stream record");
    };
    match (kind.as_ref(), data) {
        (b"H", [last, max_deleted, added, duration, maxsize, iids, duplicates, swept]) => {
            stream.last_id = id(last)?;
            stream.max_deleted = id(max_deleted)?;
            stream.entries_added = decimal(added)?;
            stream.idmp.duration = decimal(duration)?;
            stream.idmp.maxsize = decimal(maxsize)?;
            stream.idmp.added = decimal(iids)?;
            stream.idmp.duplicates = decimal(duplicates)?;
            stream.idmp.swept = decimal(swept)?;
        }
        (b"E", mut data) => {
            while let [entry, flags, count, rest @ ..] = data {
                let flags = decimal(flags)?;
                let count = usize::try_from(decimal(count)?).ok().and_then(|n| n.checked_mul(2));
                let count = count.filter(|&count| count <= rest.len()).ok_or("stream entry")?;
                let (pairs, rest) = rest.split_at(count);
                if flags & 2 != 0 {
                    stream.restore_node(id(entry)?, pairs, flags & 1 != 0);
                } else {
                    stream.restore_entry(id(entry)?, pairs, flags & 1 != 0);
                }
                data = rest;
            }
            if !data.is_empty() {
                return Err("stream entries");
            }
        }
        (b"G", [name, last, read]) => {
            stream.groups.insert(owned(name), Group::new(id(last)?, optional(read)?));
        }
        (b"C", [group, name, seen, active]) => {
            let group = stream.groups.get_mut(group.as_ref()).ok_or("stream consumer")?;
            let (consumer, _) = group.consumer(name, decimal(seen)?);
            consumer.active_time = optional(active)?;
        }
        (b"P", [group, data @ ..]) if data.len() % 5 == 0 => {
            let group = stream.groups.get_mut(group.as_ref()).ok_or("stream pending")?;
            for item in data.chunks(5) {
                let owner = match item[1].as_ref() {
                    b"1" => Some(group.consumer_name(&item[2]).ok_or("stream pending owner")?),
                    _ => None,
                };
                group.set_pending(id(&item[0])?, owner.as_ref(), decimal(&item[3])?, decimal(&item[4])?);
            }
        }
        (b"I", [producer, data @ ..]) if data.len() % 3 == 0 => {
            for item in data.chunks(3) {
                let iid = (item[0].as_ref() == b"1", owned(&item[1]));
                stream.idmp.restore(producer, iid, id(&item[2])?);
            }
        }
        (b"R", tokens) => {
            for token in tokens {
                stream.restore_radix(token)?;
            }
        }
        _ => return Err("stream record"),
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::commands::testutil::{bulk, engine, is_error, run, run_at, NOW};
    use crate::engine::Engine;

    /// A reply as `streams_recorded.txt` writes it.
    fn show(reply: &Resp) -> String {
        match reply {
            Resp::Simple(text) => format!("+{}", String::from_utf8_lossy(text)),
            Resp::Error(text) => format!("-{}", String::from_utf8_lossy(text)),
            Resp::Integer(n) => format!(":{n}"),
            Resp::Null => "nil".to_string(),
            Resp::NullArray => "nilarray".to_string(),
            Resp::Bulk(bytes) => {
                let mut out = String::from("\"");
                for &byte in bytes.iter() {
                    match byte {
                        b'\\' => out.push_str("\\\\"),
                        b'"' => out.push_str("\\\""),
                        0x20..=0x7e => out.push(byte as char),
                        _ => out.push_str(&format!("\\x{byte:02x}")),
                    }
                }
                out + "\""
            }
            Resp::Array(items) => {
                format!("[{}]", items.iter().map(show).collect::<Vec<_>>().join(", "))
            }
            // `run` gives replies in their RESP2 form, which is the above.
            other => format!("{other:?}"),
        }
    }

    fn kind(reply: &Resp) -> &'static str {
        match reply {
            Resp::Simple(_) => "status",
            Resp::Error(_) => "error",
            Resp::Integer(_) => "integer",
            Resp::Bulk(_) => "bulk",
            Resp::Null => "null",
            Resp::Array(_) => "array",
            Resp::NullArray => "nullarray",
            _ => "other",
        }
    }

    /// Split a line of a compat script into arguments (bare words, or
    /// `"..."` with the escapes `tests/compat.rs` describes).
    fn tokenize(line: &str) -> Vec<Bytes> {
        let bytes = line.as_bytes();
        let mut args = Vec::new();
        let mut at = 0;
        while at < bytes.len() {
            if bytes[at] == b' ' || bytes[at] == b'\t' {
                at += 1;
                continue;
            }
            let mut arg = Vec::new();
            if bytes[at] != b'"' {
                while at < bytes.len() && bytes[at] != b' ' && bytes[at] != b'\t' {
                    arg.push(bytes[at]);
                    at += 1;
                }
            } else {
                at += 1;
                while bytes[at] != b'"' {
                    if bytes[at] == b'\\' {
                        at += 1;
                        arg.push(match bytes[at] {
                            b'n' => b'\n',
                            b'r' => b'\r',
                            b't' => b'\t',
                            b'0' => 0,
                            b'x' => {
                                let hex = std::str::from_utf8(&bytes[at + 1..at + 3]).unwrap();
                                at += 2;
                                u8::from_str_radix(hex, 16).unwrap()
                            }
                            other => other,
                        });
                    } else {
                        arg.push(bytes[at]);
                    }
                    at += 1;
                }
                at += 1;
            }
            args.push(Bytes::from(arg));
        }
        args
    }

    /// Every line of `tests/compat/streams.txt` (but the section of bulk
    /// trims) with the reply Redis 8.12.2 gave it, so that the commands are
    /// held to the reference without one running. A reply recorded as
    /// `?type` carries a time: only its type is checked here, and the tests
    /// below check the times. `@sleep` moves the clock.
    #[test]
    fn recorded_replies_match_the_reference() {
        let engine = engine();
        let mut now = 1_700_000_000_000;
        let mut section = "";
        let mut checked = 0;
        for (number, line) in include_str!("streams_recorded.txt").lines().enumerate() {
            if let Some(title) = line.strip_prefix("# ") {
                section = title;
                continue;
            }
            if let Some(ms) = line.strip_prefix("@sleep ") {
                now += ms.parse::<u64>().unwrap();
                continue;
            }
            let (command, expected) = line.split_once(" ==> ").expect("command ==> reply");
            let reply = engine.execute_at(&tokenize(command), now);
            let got = match expected.strip_prefix('?') {
                Some(_) => format!("?{}", kind(&reply)),
                None => show(&reply),
            };
            assert_eq!(got, expected, "line {} ({section}): {command}", number + 1);
            checked += 1;
        }
        assert!(checked > 1500, "{checked} lines");
    }

    fn info(engine: &Engine, now: u64, line: &str, field: &str) -> Resp {
        let Resp::Array(items) = run_at(engine, now, line) else {
            panic!("{line}: not an array");
        };
        let at = items.iter().position(|item| *item == bulk(field)).expect(field);
        items[at + 1].clone()
    }

    #[test]
    fn ids_come_from_the_clock_and_never_go_back() {
        let e = engine();
        assert_eq!(run_at(&e, 5000, "XADD s * a 1"), bulk("5000-0"));
        assert_eq!(run_at(&e, 5000, "XADD s * a 1"), bulk("5000-1"));
        // The clock went back: the last ID is built on.
        assert_eq!(run_at(&e, 4000, "XADD s * a 1"), bulk("5000-2"));
        assert_eq!(run_at(&e, 5001, "XADD s * a 1"), bulk("5001-0"));
        assert_eq!(run_at(&e, 5001, "XADD s 7000-* a 1"), bulk("7000-0"));
        assert_eq!(run_at(&e, 5001, "XADD s 7000-* a 1"), bulk("7000-1"));
        assert_eq!(run_at(&e, 6000, "XADD s * a 1"), bulk("7000-2"));
        assert_eq!(run_at(&e, 6000, "XADD s NOMKSTREAM * a 1"), bulk("7000-3"));
        assert_eq!(run_at(&e, 6000, "XADD other NOMKSTREAM * a 1"), Resp::Null);
        assert_eq!(run_at(&e, 6000, "XLEN s"), Resp::Integer(8));
    }

    #[test]
    fn block_returns_what_is_there_and_a_null_where_nothing_can_wait() {
        let e = engine();
        run(&e, "XADD s 1-1 a 1");
        run(&e, "XGROUP CREATE s g 0");
        assert_eq!(show(&run(&e, "XREAD BLOCK 10 STREAMS s 0")), r#"[["s", [["1-1", ["a", "1"]]]]]"#);
        assert_eq!(
            show(&run(&e, "XREADGROUP GROUP g c BLOCK 0 STREAMS s >")),
            r#"[["s", [["1-1", ["a", "1"]]]]]"#
        );
        // Nothing to return: a connection would wait (see `crate::blocking`).
        // An engine by itself cannot, and answers what a timeout gets.
        for line in [
            "XREAD BLOCK 10 STREAMS s $",
            "XREAD BLOCK 0 STREAMS s 1-1",
            "XREAD BLOCK 10 STREAMS nokey 0",
            "XREAD BLOCK 10 COUNT 5 STREAMS s nokey $ $",
            "XREADGROUP GROUP g c BLOCK 10 STREAMS s >",
            "XREADGROUP GROUP g c BLOCK 0 NOACK STREAMS s >",
        ] {
            assert_eq!(run(&e, line), Resp::NullArray, "{line}");
        }
        // Without BLOCK the same reads are an ordinary "nothing".
        assert_eq!(run(&e, "XREAD STREAMS s $"), Resp::NullArray);
        assert_eq!(run(&e, "XREADGROUP GROUP g c STREAMS s >"), Resp::NullArray);
        // A history read always has an answer, if an empty one.
        assert_eq!(show(&run(&e, "XREADGROUP GROUP g c2 BLOCK 10 STREAMS s 0")), r#"[["s", []]]"#);
    }

    /// What `crate::blocking` relies on: parse once, ask whether there is
    /// data now, and learn which keys would wake the reader.
    #[test]
    fn a_read_request_can_be_served_again_later() {
        let e = engine();
        run(&e, "XADD s 1-1 a 1");
        let args = tokenize("BLOCK 500 COUNT 2 STREAMS s t $ 0");
        let mut request = ReadRequest::parse(false, &args, NOW).unwrap();
        assert_eq!(request.block(), Some(500));
        assert_eq!(request.keys().cloned().collect::<Vec<_>>(), tokenize("s t"));
        assert_eq!(serve_read(e.store(), &mut request, NOW), Ok(None));
        // `$` was settled by the first call: an entry added since is new.
        run(&e, "XADD s 2-1 a 2");
        // The reply is shown as RESP2 writes it.
        let mut reply = serve_read(e.store(), &mut request, NOW).unwrap().unwrap();
        reply.make_resp2();
        assert_eq!(show(&reply), r#"[["s", [["2-1", ["a", "2"]]]]]"#);
        run(&e, "XADD t 1-1 b 1");
        let mut reply = serve_read(e.store(), &mut request, NOW).unwrap().unwrap();
        reply.make_resp2();
        assert_eq!(show(&reply), r#"[["s", [["2-1", ["a", "2"]]]], ["t", [["1-1", ["b", "1"]]]]]"#);
        // Errors come from the same place.
        let args = tokenize("GROUP g c STREAMS s >");
        let mut request = ReadRequest::parse(true, &args, NOW).unwrap();
        assert!(is_error(&serve_read(e.store(), &mut request, NOW).unwrap_err(), "NOGROUP"));
        assert!(ReadRequest::parse(true, &tokenize("STREAMS s >"), NOW).is_err());
    }

    #[test]
    fn times_are_kept_per_delivery_and_per_consumer() {
        let e = engine();
        let t = 1_000_000;
        for id in 1..=5 {
            run_at(&e, t, &format!("XADD s {id}-1 a {id}"));
        }
        run_at(&e, t, "XGROUP CREATE s g 0");
        run_at(&e, t + 10, "XGROUP CREATECONSUMER s g idle");
        run_at(&e, t + 100, "XREADGROUP GROUP g c1 COUNT 2 STREAMS s >");
        run_at(&e, t + 200, "XREADGROUP GROUP g c2 COUNT 1 NOACK STREAMS s >");
        run_at(&e, t + 300, "XREADGROUP GROUP g c3 STREAMS s 0");
        assert_eq!(
            show(&run_at(&e, t + 1000, "XINFO CONSUMERS s g")),
            concat!(
                r#"[["name", "c1", "pending", :2, "idle", :900, "inactive", :900], "#,
                // Entries given without becoming pending do not make a consumer active.
                r#"["name", "c2", "pending", :0, "idle", :800, "inactive", :-1], "#,
                r#"["name", "c3", "pending", :0, "idle", :700, "inactive", :-1], "#,
                r#"["name", "idle", "pending", :0, "idle", :990, "inactive", :-1]]"#
            )
        );
        assert_eq!(
            show(&run_at(&e, t + 1000, "XPENDING s g - + 10")),
            r#"[["1-1", "c1", :900, :1], ["2-1", "c1", :900, :1]]"#
        );
        assert_eq!(show(&run_at(&e, t + 1000, "XPENDING s g IDLE 901 - + 10")), "[]");
        assert_eq!(
            show(&run_at(&e, t + 1000, "XPENDING s g IDLE 900 - + 10 c1")),
            r#"[["1-1", "c1", :900, :1], ["2-1", "c1", :900, :1]]"#
        );
        // Reading one's history delivers again: a new time and count, but
        // the consumer was not given anything new.
        run_at(&e, t + 1500, "XREADGROUP GROUP g c1 COUNT 1 STREAMS s 0");
        assert_eq!(
            show(&run_at(&e, t + 2000, "XPENDING s g - + 10")),
            r#"[["1-1", "c1", :500, :2], ["2-1", "c1", :1900, :1]]"#
        );
        assert_eq!(
            show(&run_at(&e, t + 2000, "XINFO CONSUMERS s g")),
            concat!(
                r#"[["name", "c1", "pending", :2, "idle", :500, "inactive", :1900], "#,
                r#"["name", "c2", "pending", :0, "idle", :1800, "inactive", :-1], "#,
                r#"["name", "c3", "pending", :0, "idle", :1700, "inactive", :-1], "#,
                r#"["name", "idle", "pending", :0, "idle", :1990, "inactive", :-1]]"#
            )
        );
        // XCLAIM takes what has been idle long enough, and can set the time.
        assert_eq!(show(&run_at(&e, t + 2000, "XCLAIM s g c4 501 1-1 2-1 JUSTID")), r#"["2-1"]"#);
        run_at(&e, t + 2000, "XCLAIM s g c4 0 1-1 IDLE 300 RETRYCOUNT 7 JUSTID");
        run_at(&e, t + 2000, "XCLAIM s g c4 0 4-1 TIME 1000 FORCE JUSTID");
        assert_eq!(
            show(&run_at(&e, t + 2000, "XPENDING s g - + 10")),
            r#"[["1-1", "c4", :300, :7], ["2-1", "c4", :0, :1], ["4-1", "c4", :1001000, :1]]"#
        );
        // XAUTOCLAIM and CLAIM count from the same times.
        assert_eq!(
            show(&run_at(&e, t + 2100, "XAUTOCLAIM s g c5 400 0 JUSTID")),
            r#"["0-0", ["1-1", "4-1"], []]"#
        );
        assert_eq!(
            show(&run_at(&e, t + 2600, "XREADGROUP GROUP g c6 CLAIM 500 STREAMS s >")),
            concat!(
                // Longest idle first; 4-1 was forced into the pending list
                // without the group having read it, so it is also new.
                r#"[["s", [["2-1", ["a", "2"], :600, :1], ["1-1", ["a", "1"], :500, :7], "#,
                r#"["4-1", ["a", "4"], :500, :1], ["4-1", ["a", "4"], :0, :0], "#,
                r#"["5-1", ["a", "5"], :0, :0]]]]"#
            )
        );
        let full = show(&run_at(&e, t + 3000, "XINFO STREAM s FULL"));
        assert!(full.contains(r#""pending", [["1-1", "c6", :1002600, :8], ["2-1", "c6", :1002600, :2], ["4-1", "c6", :1002600, :1], ["5-1", "c6", :1002600, :1]]"#), "{full}");
        assert!(full.contains(r#"["name", "c1", "seen-time", :1001500, "active-time", :1000100, "pel-count", :0, "pending", []]"#), "{full}");
        assert!(full.contains(r#"["name", "c2", "seen-time", :1000200, "active-time", :-1, "pel-count", :0, "pending", []]"#), "{full}");
        assert!(full.contains(r#"["name", "c6", "seen-time", :1002600, "active-time", :1002600, "pel-count", :4, "#), "{full}");
    }

    #[test]
    fn released_entries_are_offered_before_any_delivered_one() {
        let e = engine();
        for id in 1..=4 {
            run_at(&e, NOW, &format!("XADD s {id}-1 a {id}"));
        }
        run_at(&e, NOW, "XGROUP CREATE s g 0");
        run_at(&e, NOW, "XREADGROUP GROUP g c COUNT 3 STREAMS s >");
        // Delivered "at time 0", in this order; then one released later.
        run_at(&e, NOW, "XCLAIM s g c 0 3-1 1-1 TIME 0 JUSTID");
        assert_eq!(run_at(&e, NOW, "XNACK s g FATAL IDS 1 4-1 FORCE"), Resp::Integer(1));
        assert_eq!(run_at(&e, NOW, "XNACK s g FAIL IDS 1 2-1"), Resp::Integer(1));
        assert_eq!(
            show(&run_at(&e, NOW, "XPENDING s g - + 10")),
            r#"[["1-1", "c", :1000000, :1], ["2-1", "", :-1, :1], ["3-1", "c", :1000000, :1], ["4-1", "", :-1, :9223372036854775807]]"#
        );
        assert_eq!(show(&run_at(&e, NOW, "XPENDING s g")), r#"[:4, "1-1", "4-1", [["c", "2"]]]"#);
        let Resp::Array(streams) = run_at(&e, NOW + 5, "XREADGROUP GROUP g d CLAIM 0 STREAMS s >")
        else {
            panic!("no reply");
        };
        let Resp::Array(stream) = &streams[0] else { panic!("no stream") };
        let Resp::Array(entries) = &stream[1] else { panic!("no entries") };
        let order: Vec<String> = entries
            .iter()
            .map(|entry| match entry {
                Resp::Array(parts) => show(&parts[0]),
                other => show(other),
            })
            .collect();
        // The released ones in the order they were released, then the
        // others by delivery time and, within it, delivery order. 4-1 was
        // never read by the group, so it comes once more as new.
        assert_eq!(order, [r#""4-1""#, r#""2-1""#, r#""3-1""#, r#""1-1""#, r#""4-1""#]);
        assert_eq!(show(&run_at(&e, NOW + 5, "XPENDING s g")), r#"[:4, "1-1", "4-1", [["d", "4"]]]"#);
    }

    #[test]
    fn an_idempotent_add_is_answered_with_the_first_id() {
        let e = engine();
        let t = 1_700_000_000_000;
        assert_eq!(run_at(&e, t, "XADD s IDMP p i1 * a 1"), bulk("1700000000000-0"));
        assert_eq!(run_at(&e, t + 5, "XADD s IDMP p i1 * a 2"), bulk("1700000000000-0"));
        assert_eq!(run_at(&e, t + 5, "XADD s IDMP p i2 * a 2"), bulk("1700000000005-0"));
        assert_eq!(run_at(&e, t + 5, "XADD s IDMP q i1 * a 3"), bulk("1700000000005-1"));
        // IDMPAUTO makes the idempotent ID from the fields and values.
        assert_eq!(run_at(&e, t + 6, "XADD s IDMPAUTO p * a 1 b 2"), bulk("1700000000006-0"));
        assert_eq!(run_at(&e, t + 7, "XADD s IDMPAUTO p * a 1 b 2"), bulk("1700000000006-0"));
        assert_eq!(run_at(&e, t + 7, "XADD s IDMPAUTO p * a 1 b 3"), bulk("1700000000007-0"));
        assert_eq!(run_at(&e, t + 7, "XADD s IDMPAUTO q * a 1 b 2"), bulk("1700000000007-1"));
        assert_eq!(run_at(&e, t + 8, "XLEN s"), Resp::Integer(6));
        assert_eq!(info(&e, t + 8, "XINFO STREAM s", "pids-tracked"), Resp::Integer(2));
        assert_eq!(info(&e, t + 8, "XINFO STREAM s", "iids-tracked"), Resp::Integer(6));
        assert_eq!(info(&e, t + 8, "XINFO STREAM s", "iids-added"), Resp::Integer(6));
        assert_eq!(info(&e, t + 8, "XINFO STREAM s", "iids-duplicates"), Resp::Integer(2));
        // An explicit ID cannot be idempotent.
        assert_eq!(run_at(&e, t + 8, "XADD s IDMP p i9 1800000000000-1 a 1"), Resp::error(IDMP_EXPLICIT_ID));
        // Recorded by hand for an entry that exists.
        assert_eq!(run_at(&e, t + 8, "XIDMPRECORD s p i7 1700000000005-0"), Resp::ok());
        assert_eq!(run_at(&e, t + 9, "XADD s IDMP p i7 * z 9"), bulk("1700000000005-0"));
        // Remembered for `idmp-duration` seconds after the entry's own time.
        let later = t + crate::stream::IDMP_DURATION * 1000 + 2000;
        assert_eq!(info(&e, later, "XINFO STREAM s", "iids-tracked"), Resp::Integer(0));
        assert_eq!(info(&e, later, "XINFO STREAM s", "pids-tracked"), Resp::Integer(0));
        assert_eq!(run_at(&e, later, "XADD s IDMP p i1 * a 1"), bulk(&format!("{later}-0")));
        assert_eq!(info(&e, later, "XINFO STREAM s", "iids-added"), Resp::Integer(8));
    }

    #[test]
    fn xautoclaim_refuses_a_count_it_could_not_hold() {
        let e = engine();
        run(&e, "XADD s 1-1 a 1");
        run(&e, "XGROUP CREATE s g 0");
        run(&e, "XREADGROUP GROUP g c STREAMS s >");
        // Where Redis's allocator gives up (on the reference image).
        assert_eq!(show(&run(&e, "XAUTOCLAIM s g d 0 0 COUNT 7696581394432 JUSTID")), r#"["0-0", ["1-1"], []]"#);
        assert_eq!(
            run(&e, "XAUTOCLAIM s g d 0 0 COUNT 7696581394433"),
            Resp::error("ERR Insufficient memory, failed allocating transient memory, COUNT too high.")
        );
        assert_eq!(
            run(&e, "XAUTOCLAIM s g d 0 0 COUNT 576460752303423488"),
            Resp::error("ERR COUNT must be > 0")
        );
    }

    #[test]
    fn journal_records_are_not_a_command_for_clients() {
        let e = engine();
        run(&e, "XADD s 1-1 a 1");
        run(&e, "XGROUP CREATE s g 0");
        let line = "XJOURNAL CONSUMER s g c 5 7";
        assert!(is_error(&run(&e, line), "ERR unknown command"), "{:?}", run(&e, line));
        assert_eq!(run(&e, "XINFO CONSUMERS s g"), Resp::Array(Vec::new()));
        // Replay runs at time 0, where the same record is applied.
        assert_eq!(run_at(&e, REPLAY_NOW, line), Resp::ok());
        assert_eq!(
            show(&run_at(&e, 10, "XINFO CONSUMERS s g")),
            r#"[["name", "c", "pending", :0, "idle", :5, "inactive", :3]]"#
        );
        assert!(is_error(&run_at(&e, REPLAY_NOW, "XJOURNAL FOO s"), "ERR bad XJOURNAL record"));
        assert!(is_error(&run_at(&e, REPLAY_NOW, "XJOURNAL CONSUMER nokey g c 5 7"), "ERR"));
    }
}
