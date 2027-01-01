//! `DUMP` and `RESTORE`: a key's value as Redis serializes it.
//!
//! ```text
//! DUMP key
//! RESTORE key ttl payload [REPLACE] [ABSTTL] [IDLETIME seconds] [FREQ frequency]
//! ```
//!
//! # The payload
//!
//! ```text
//! <type: 1 byte> <the value in Redis's RDB format> <RDB version: 2 bytes LE> <CRC64: 8 bytes LE>
//! ```
//!
//! The checksum (CRC-64/Jones) covers everything before it. The version
//! written is 17, that of Redis 8.12; `RESTORE` takes any version up to it.
//!
//! Nothing here is stored as Redis stores it, so `DUMP` works out which of
//! its encodings Redis would hold the value in (by the same size limits
//! `OBJECT ENCODING` goes by) and writes that one, and `RESTORE` reads all
//! of them into the one representation each type has here:
//!
//! | type       | written by `DUMP`                         | also read by `RESTORE`   |
//! |------------|-------------------------------------------|--------------------------|
//! | string     | 0 (integer, LZF or plain)                 |                          |
//! | list       | 18 (quicklist of listpacks, plain nodes)  | 1 (plain list)           |
//! | set        | 11 (intset), 20 (listpack), 2 (table);    |                          |
//! |            | with member expiries 34 (listpack), 35    |                          |
//! |            | (table)                                   |                          |
//! | hash       | 16 (listpack), 4 (table); with field      |                          |
//! |            | expiries 25 (listpack), 24 (table)        |                          |
//! | sorted set | 17 (listpack), 5 (binary scores)          | 3 (scores as text)       |
//! | stream     | 27 (listpacks, groups, released entries,  | 15, 19, 21, 26 (what     |
//! |            | idempotent producers)                     | Redis 5 to 8.6 wrote)    |
//! | vector set | 7 (`vectorset` module, encver 0)          |                          |
//!
//! Every other type is refused with `ERR Bad data format`: other modules (6,
//! and 7 other than `vectorset` version 0); and the ziplist and zipmap
//! encodings Redis wrote before version 7 (9, 10, 12, 13, 14).
//!
//! # Streams
//!
//! A stream is kept here in the nodes Redis keeps it in (see
//! [`crate::stream`]), deleted entries and all, so `DUMP` writes Redis's
//! bytes for a stream that the same commands built:
//!
//! ```text
//! <nodes> (<key: 16 bytes> <listpack>)...
//! <length> <last ID> <first ID> <highest deleted ID> <entries added>
//! <groups> (<name> <last ID> <entries read>
//!           <pending> (<ID: 16 bytes> <delivery time: 8 bytes LE> <delivery count>)...
//!           <consumers> (<name> <seen: 8 bytes LE> <active: 8 bytes LE>
//!                        <pending> <ID: 16 bytes>...)...
//!           <released> <ID: 16 bytes>...)...
//! <duration> <maxsize> <producers> (<name> <messages> (<ID given> <entry ID>)...)...
//! <messages added> <duplicates refused>
//! ```
//!
//! Counts, the halves of an ID and the other numbers are RDB lengths; keys,
//! listpacks, names and the IDs producers give are RDB strings (so a name
//! that is a number is written as that number, and a listpack that
//! compresses is compressed). Groups, consumers and producers come in the
//! order of their names, pending entries by ID, released entries in the
//! order `XNACK` released them, a producer's messages oldest first. A
//! node's listpack is described at [`node_listpack`]. The older types say
//! less: 26 has no released entries, 21 no producers either, 19 no time a
//! consumer was last active (it is taken to be when it was last seen), and
//! 15 no first ID, highest deleted ID, entries added (taken to be the
//! length) or entries read by a group (guessed as Redis guesses).
//!
//! Two parts of a stream's payload depend on the clock. When a consumer
//! was seen and active and when an entry was delivered are in it, so two
//! servers that ran the same commands at different times dump different
//! bytes there and nowhere else. And an idempotent message is written, and
//! on `RESTORE` kept, only until its entry ID is a full `IDMP-DURATION` in
//! the past: `RESTORE` under a journal therefore logs the stream it read
//! rather than the payload it was given.
//!
//! `RESTORE` takes a stream that commands could have built and refuses any
//! other. Redis keeps a node's listpack as it comes, and after a look at
//! its structure (with `sanitize-dump-payload yes`; without, at its first
//! two elements) answers by whatever is in it. So these, which Redis
//! restores and then reads oddly, are refused here: entries not in the
//! order of their IDs, or below their node's key; a node whose first
//! entry is not its key, or nodes out of order; an entry with fields of
//! its own that are the node's, flags Redis has no meaning for, or an
//! element not written in its shortest form; a first ID that is not the
//! first entry's; a last ID below an entry. What Redis refuses is refused
//! (`tests/dump_compat.rs` checks that over corrupted payloads, and that
//! whatever is accepted here Redis accepts and reads the same): a node
//! with no live entry, a length that is not the number of entries, fewer
//! entries added than there are, a group that has read more than was
//! added, anything named twice, a consumer's pending entry that is not the
//! group's or is another consumer's too, a released entry that is not
//! pending or has an owner, a pending entry that has neither owner nor
//! release, and producer settings `XCFGSET` would not take.
//!
//! # Hashes with field expiries
//!
//! A hash that has held a field with an expiry is written as Redis writes
//! its `listpackex` encoding (25) while it is small: eight bytes of the
//! soonest expiry (zero for none), then a listpack of field, value and
//! expiry (zero for none) in threes, the fields with an expiry first and
//! soonest first. A hash too large for that is written as 24 if a field
//! has an expiry now (the soonest expiry, then each field behind its own
//! expiry, counted from the soonest plus one, zero for none) and as a plain
//! table (4) if none has. Times are absolute milliseconds. `RESTORE` keeps
//! a field whose time has passed as it keeps any other: it expires as soon
//! as it is looked at. It also reads the two encodings that pre-releases of
//! Redis 7.4 wrote and Redis still reads: 22 (each field behind its
//! absolute expiry, with no soonest one before them) and 23 (25 without
//! its eight bytes). Whatever the encoding read, the hash is `listpackex`
//! or `hashtable` by its size, as in Redis. As for the other types, what
//! Redis refuses with `sanitize-dump-payload yes` is refused: an expiry
//! that does not fit in 48 bits, and a listpack whose fields are not in
//! the order above.
//!
//! The eight bytes are the soonest expiry the hash really has. In Redis
//! they are the time the hash is filed under in its index of expiring
//! hashes, which it does not move for a change of less than four seconds,
//! nor when `HPERSIST`, `HSET` or `HDEL` takes the soonest expiry away; so
//! after such a history Redis's dump differs in those bytes (and reads back
//! the same).
//!
//! # Sets with member expiries
//!
//! A set that has held a member with an expiry is written as Redis 8.12
//! writes its `listpackex` encoding (34) while it is small: eight bytes of
//! the soonest expiry (zero for none), then a listpack of member and expiry
//! (zero for none) in pairs, the members with an expiry first and soonest
//! first. A set too large for that is written as 35 if a member has an
//! expiry now (the soonest expiry, the number of members, then each member
//! behind its own expiry, counted from the soonest plus one, zero for
//! none) and as a plain table (2) if none has. `RESTORE` keeps a member
//! whose time has passed as it keeps any other: it expires as soon as it is
//! looked at, so a set of nothing else is restored and is not there. With
//! `sanitize-dump-payload yes` Redis ignores the eight bytes of 34 and
//! refuses a listpack that is empty or not in pairs, a member named twice
//! (the integer 12 and the string `12` are one member), an expiry that is
//! not written as an integer, is negative or does not fit in 48 bits, and
//! pairs that are not in the order above (equal expiries may follow each
//! other); of 35 it refuses no members, a member twice, and an expiry that
//! does not fit in 48 bits. So does `RESTORE` here.
//!
//! The set read is `listpackex` or `hashtable` by its size, which is what
//! Redis says of every payload a `DUMP` of its own can be but for one: a set
//! that was large or held a long member once and is small now is still a
//! table in Redis, is dumped as 35, and restored there is a `hashtable`
//! again, where here it is a `listpackex`. (Made-up payloads show two more:
//! Redis calls a 34 with a member longer than 64 bytes `listpackex`, and a
//! 35 none of whose members has an expiry `hashtable`, however small.)
//!
//! # Which dumps are byte for byte Redis's
//!
//! What Redis writes depends on the value, on how it came to be, and on the
//! layout of its hash tables. `DUMP` here writes what Redis writes for a
//! value built up afresh in the simplest way:
//!
//! * **strings**: always identical.
//! * **lists**: identical for a list built by pushes at the tail, one
//!   element at a time, and for a list that never outgrew one listpack (8
//!   kilobytes), however it was built. Redis's quicklist nodes are cut where
//!   its pushes and pops left them, which is not known here, so a longer
//!   list built otherwise, or one that was longer once (Redis does not join
//!   nodes again as a list shrinks), is written with its nodes cut as tail
//!   pushes would have, and only reads back equal.
//! * **sets**: identical for a set of integers small enough to be an intset
//!   (always sorted) that never held a wider integer than it holds now:
//!   Redis does not narrow an intset when its only 32- or 64-bit member is
//!   removed. A listpack set is identical when its members were
//!   added in order and none was removed, the order kept here being the
//!   order of insertion until a removal; a table-encoded set is in the order
//!   of Redis's hash table, which changes from one server start to the next,
//!   and only reads back equal. A small set with member expiries is
//!   identical when no two members have the same expiry and the members
//!   without one were added in order, with none removed and none that had
//!   an expiry before: Redis puts the member whose expiry was set last
//!   first among equals (here they are in the order of their bytes) and a
//!   member that `SPERSIST` freed last among those with none.
//! * **hashes**: identical only for a hash of one field, with or without an
//!   expiry. Redis keeps a small hash in insertion order (one with field
//!   expiries by expiry, then by insertion) and a large one in hash-table
//!   order; fields are in no order here.
//! * **sorted sets**: identical (both encodings are ordered by score), but
//!   for a score of -0 in a sorted set too large for a listpack: Redis keeps
//!   the sign there and `ZADD` here does not (`ZADD z -0 <a member of 65
//!   bytes>` then `ZSCORE` is `-0` in Redis and `0` here), so the eight
//!   bytes of that score differ. `RESTORE` does keep -0 exactly where Redis
//!   keeps it.
//!
//! "Afresh" matters because Redis does not go back to a compact encoding
//! when a value shrinks (a set that once held a long member stays a table).
//! All of these read back as the same value in Redis whatever the order.
//!
//! # Reading untrusted payloads
//!
//! `RESTORE` checks the checksum and then decodes every byte of the value
//! into this server's own types; nothing of the payload is kept as it came.
//! Every length is checked against the bytes that are really there before
//! anything is read or allocated by it, so a malformed payload is refused
//! with `ERR Bad data format`. This is stricter than Redis at its default
//! `sanitize-dump-payload no`, which takes a listpack or an intset as a blob
//! after a glance at its header and can end up holding a corrupt value (two
//! fields of one name, an intset out of order, a listpack that runs past its
//! end). What is refused here is what Redis refuses with
//! `sanitize-dump-payload yes`; `tests/dump_compat.rs` holds the two to that
//! over some tens of thousands of corrupted payloads. One thing both accept
//! and then differ on: a listpack sorted set whose entries are not in score
//! order, which Redis keeps as it came (and so misreads) and which is simply
//! sorted here.
//!
//! Like Redis, the decoder reads from the whole payload, footer included,
//! and ignores what is left once the value is complete: a string cut short
//! by a few bytes is "completed" from the version and checksum, and trailing
//! bytes do no harm.

use crate::commands::zsets::{format_score, parse_score};
use crate::engine::{NOT_INTEGER, Reply, SYNTAX, c_str, invalid_expire, parse_i64, wrong_arity};
use crate::json::{self, JsonValue};
use crate::resp::Resp;
use crate::store::Store;
use crate::stream::{Consumer, Group, NodeView, Stream, StreamId};
use crate::value::{Hash, Set, Value, ValueRef, ZSet};
use crate::vector::{Quant, RestoredNode, VectorSet};
use bytes::Bytes;
use std::cell::RefCell;
use std::collections::{BTreeMap, BTreeSet, HashSet, VecDeque};

const BAD_PAYLOAD: &str = "ERR DUMP payload version or checksum are wrong";
const BAD_DATA: &str = "ERR Bad data format";
const BUSY_KEY: &str = "BUSYKEY Target key name already exists.";

/// The RDB version written, and the newest read: Redis 8.12's.
pub(crate) const RDB_VERSION: u16 = 17;
/// Version and checksum, after the value.
const FOOTER_LEN: usize = 10;

const TYPE_STRING: u8 = 0;
const TYPE_LIST: u8 = 1;
const TYPE_SET: u8 = 2;
const TYPE_ZSET: u8 = 3;
const TYPE_HASH: u8 = 4;
const TYPE_ZSET_2: u8 = 5;
const TYPE_MODULE_2: u8 = 7;
const TYPE_SET_INTSET: u8 = 11;
const TYPE_HASH_LISTPACK: u8 = 16;
const TYPE_ZSET_LISTPACK: u8 = 17;
const TYPE_LIST_QUICKLIST_2: u8 = 18;
const TYPE_SET_LISTPACK: u8 = 20;
const TYPE_HASH_METADATA_PRE_GA: u8 = 22;
const TYPE_HASH_LISTPACK_EX_PRE_GA: u8 = 23;
const TYPE_HASH_METADATA: u8 = 24;
const TYPE_HASH_LISTPACK_EX: u8 = 25;
/// A small set that has held a member with an expiry (Redis 8.12).
const TYPE_SET_LISTPACK_EX: u8 = 34;
/// A large set some of whose members have an expiry (Redis 8.12).
const TYPE_SET_METADATA: u8 = 35;
/// A stream as Redis 5 wrote it.
const TYPE_STREAM: u8 = 15;
/// With the first ID, the highest ID deleted, the entries ever added and
/// what each group has read (Redis 7.0).
const TYPE_STREAM_2: u8 = 19;
/// With when each consumer was last active (Redis 7.2).
const TYPE_STREAM_3: u8 = 21;
/// With the idempotent producers (Redis 8.6).
const TYPE_STREAM_IDMP: u8 = 26;
/// With the entries `XNACK` released, per group (Redis 8.12).
const TYPE_STREAM_NACK: u8 = 27;

/// A stream entry's flags, in its node's listpack: it was deleted.
const ENTRY_DELETED: i64 = 1;
/// The entry has the fields of the node's first, and lists only values.
const ENTRY_SAME_FIELDS: i64 = 2;
/// The longest `XCFGSET` lets a stream remember a message for, in seconds.
const IDMP_MAX_DURATION: u64 = 86_400;
/// The most messages `XCFGSET` lets it remember per producer.
const IDMP_MAX_MAXSIZE: u64 = 10_000;

/// A quicklist node holding one element as it is.
const NODE_PLAIN: u64 = 1;
/// A quicklist node holding a listpack of elements.
const NODE_PACKED: u64 = 2;

/// `RDB_TYPE_MODULE_2` module ID for `"vectorset"` (nine 6-bit chars in bits
/// `63..10`) at encoding version `0` (bits `9..0`).
const VECTORSET_MODULE_ID: u64 = 0xbde7_2da2_bb1e_b400;
/// `RDB_TYPE_MODULE_2` module ID for `"ReJSON-RL"` at encoding version `4`
/// (CBOR payload in Redis 8.12.2).
const REJSON_MODULE_ID: u64 = 0x45e2_5238_df91_2c04;
/// RDB module opcodes (`RDB_MODULE_OPCODE_*`; `1` is SINT, `3` FLOAT, `4` DOUBLE).
const MODULE_OPCODE_EOF: u64 = 0;
const MODULE_OPCODE_UINT: u64 = 2;
const MODULE_OPCODE_STRING: u64 = 5;
/// Largest vector dimension read from a dump (512 MiB of `f32`s).
const MAX_VECTOR_DIM: u64 = (512 * 1024 * 1024) / 4;

/// Redis's limits on its compact encodings, at their default settings (the
/// same ones `OBJECT ENCODING` reports by).
mod limits {
    /// `list-max-listpack-size -2`: a listpack of up to 8 kilobytes; a longer
    /// element gets a plain node.
    pub(super) const LIST_NODE_BYTES: usize = 8192;
    /// What Redis adds to its estimate of a quicklist node before appending.
    pub(super) const LIST_NODE_SLACK: usize = 8;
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

/// Run `name` (already upper-cased) if it is one of this module's commands;
/// return `None` if it is not.
pub(crate) fn dispatch(store: &Store, name: &[u8], args: &[Bytes], now: u64) -> Option<Reply> {
    let reply = match name {
        b"DUMP" => dump(store, args, now),
        b"RESTORE" => restore_with_name(store, "restore", args, now),
        b"RESTORE-ASKING" => restore_with_name(store, "restore-asking", args, now),
        _ => return None,
    };
    Some(reply)
}

/// Dump `key`'s serialized RDB payload alongside its remaining relative TTL in
/// milliseconds (`0` if the key has no expiry), or `None` if missing/expired.
pub(crate) fn dump_with_pttl(store: &Store, key: &[u8], now: u64) -> Option<(u64, Vec<u8>)> {
    let mut shard = store.lock(key);
    let expires_at = shard.expiry(key, now)?;
    let value = shard.get(key, now)?;
    let pttl = match expires_at {
        None => 0,
        Some(at) => at.saturating_sub(now).max(1),
    };
    Some((pttl, encode(value, now)))
}

// ---------------------------------------------------------------------------
// The commands
// ---------------------------------------------------------------------------

/// `DUMP key`: the payload for the key's value (its expiry is not part of
/// it), or null if there is no such key.
fn dump(store: &Store, args: &[Bytes], now: u64) -> Reply {
    let [key] = args else {
        return Err(wrong_arity("dump"));
    };
    let mut shard = store.lock(key);
    Ok(match shard.get(key, now) {
        None => Resp::Null,
        Some(value) => Resp::Bulk(Bytes::from(encode(value, now))),
    })
}

/// `RESTORE key ttl payload [REPLACE] [ABSTTL] [IDLETIME seconds] [FREQ
/// frequency]`: create `key` from a `DUMP` payload, to expire `ttl`
/// milliseconds from now (at the time `ttl` with `ABSTTL`; 0 for never).
///
/// Errors come in Redis's order: the options; then `BUSYKEY` if the key
/// exists and `REPLACE` was not given; then the TTL; then the payload's
/// checksum; then its contents. A deadline that has already passed creates
/// nothing, and with `REPLACE` still deletes the old key.
///
/// `IDLETIME` and `FREQ` are checked and then ignored: when a key was last
/// used is not recorded here (`OBJECT IDLETIME` is always 0).
///
/// The journal gets `RESTORE key deadline payload REPLACE ABSTTL` (or the
/// `DEL` this amounted to), because a TTL counted from now would be counted
/// again, from a later now, on replay.
fn restore_with_name(store: &Store, cmd_name: &str, args: &[Bytes], now: u64) -> Reply {
    let [key, ttl, payload, options @ ..] = args else {
        return Err(wrong_arity(cmd_name));
    };
    let (mut replace, mut absolute) = (false, false);
    let (mut idle, mut frequency) = (false, false);
    let mut options = options.iter();
    while let Some(option) = options.next() {
        let name = c_str(option);
        let is = |option: &[u8]| name.eq_ignore_ascii_case(option);
        let number = |arg: &Bytes| parse_i64(arg).ok_or_else(|| Resp::error(NOT_INTEGER));
        if is(b"REPLACE") {
            replace = true;
        } else if is(b"ABSTTL") {
            absolute = true;
        } else if is(b"IDLETIME") && !frequency {
            if number(options.next().ok_or_else(|| Resp::error(SYNTAX))?)? < 0 {
                return Err(Resp::error("ERR Invalid IDLETIME value, must be >= 0"));
            }
            idle = true;
        } else if is(b"FREQ") && !idle {
            if !(0..=255).contains(&number(options.next().ok_or_else(|| Resp::error(SYNTAX))?)?) {
                return Err(Resp::error("ERR Invalid FREQ value, must be >= 0 and <= 255"));
            }
            frequency = true;
        } else {
            return Err(Resp::error(SYNTAX));
        }
    }

    // Everything about the arguments is worked out before the key is locked
    // (decoding a large payload takes a while), and reported after, in the
    // order above.
    let checked = check(ttl, payload, absolute, now);

    let mut shard = store.lock(key);
    if !replace && shard.contains(key, now) {
        return Err(Resp::error(BUSY_KEY));
    }
    let (deadline, value) = checked?;
    let expires_at = match deadline {
        None => None,
        Some(at) if at > now => Some(at),
        Some(_) => {
            // Already past: the key is not created, and what it would have
            // replaced is gone.
            if replace && shard.delete(key, now) && crate::journal::recording() {
                crate::journal::set_effect(vec![vec![Bytes::from_static(b"DEL"), key.clone()]]);
            }
            return Ok(Resp::ok());
        }
    };
    // A stream's payload may name idempotent messages too old to keep,
    // which a replay, having no clock, would keep: the journal gets the
    // stream as it was read.
    let logged = match &value {
        Value::Stream(stream) if crate::journal::recording() && payload[0] >= TYPE_STREAM_IDMP => {
            Bytes::from(encode(ValueRef::Stream(stream), now))
        }
        _ => payload.clone(),
    };
    if replace {
        shard.settle_expired(key, now);
    }
    shard.set(key, value, expires_at);
    if crate::journal::recording() {
        let deadline = expires_at.unwrap_or(0).to_string();
        crate::journal::set_effect(vec![vec![
            Bytes::from_static(b"RESTORE"),
            key.clone(),
            Bytes::from(deadline),
            logged,
            Bytes::from_static(b"REPLACE"),
            Bytes::from_static(b"ABSTTL"),
        ]]);
    }
    Ok(Resp::ok())
}

/// What `RESTORE`'s `ttl` and `payload` arguments say: the absolute deadline
/// (`None` for no expiry) and the value, or the first error among them.
fn check(ttl: &[u8], payload: &[u8], absolute: bool, now: u64) -> Result<(Option<u64>, Value), Resp> {
    let ttl = parse_i64(ttl).ok_or_else(|| Resp::error(NOT_INTEGER))?;
    if ttl < 0 {
        return Err(Resp::error("ERR Invalid TTL value, must be >= 0"));
    }
    if !verify(payload) {
        return Err(Resp::error(BAD_PAYLOAD));
    }
    let deadline = match ttl {
        0 => None,
        at if absolute => Some(at as u64),
        ttl => {
            let at = i64::try_from(now).ok().and_then(|now| now.checked_add(ttl));
            Some(at.ok_or_else(|| invalid_expire("restore"))? as u64)
        }
    };
    let value = decode(payload, now).map_err(|Malformed| Resp::error(BAD_DATA))?;
    Ok((deadline, value))
}

// ---------------------------------------------------------------------------
// CRC-64
// ---------------------------------------------------------------------------

/// The table for CRC-64/Jones as Redis computes it: polynomial
/// `0xad93d23594c935a9`, bits reflected, no initial value or final xor.
const CRC64_TABLE: [u64; 256] = {
    // The polynomial, reflected.
    const POLY: u64 = 0x95ac_9329_ac4b_c9b5;
    let mut table = [0u64; 256];
    let mut byte = 0;
    while byte < 256 {
        let mut crc = byte as u64;
        let mut bit = 0;
        while bit < 8 {
            crc = if crc & 1 == 1 { (crc >> 1) ^ POLY } else { crc >> 1 };
            bit += 1;
        }
        table[byte] = crc;
        byte += 1;
    }
    table
};

pub(crate) fn crc64(data: &[u8]) -> u64 {
    data.iter().fold(0, |crc, &byte| CRC64_TABLE[usize::from((crc as u8) ^ byte)] ^ (crc >> 8))
}

/// Append the footer that makes `body` a payload.
fn seal(mut body: Vec<u8>) -> Vec<u8> {
    body.extend_from_slice(&RDB_VERSION.to_le_bytes());
    let crc = crc64(&body);
    body.extend_from_slice(&crc.to_le_bytes());
    body
}

/// Whether `payload` ends in a version this server reads and the checksum of
/// what precedes it.
fn verify(payload: &[u8]) -> bool {
    let Some(body_len) = payload.len().checked_sub(FOOTER_LEN) else {
        return false;
    };
    let (covered, crc) = payload.split_at(body_len + 2);
    let version = u16::from_le_bytes([covered[body_len], covered[body_len + 1]]);
    version <= RDB_VERSION && crc == crc64(covered).to_le_bytes()
}

// ---------------------------------------------------------------------------
// Libraries of functions
// ---------------------------------------------------------------------------

/// What comes before each library in the payload of `FUNCTION DUMP`.
const LIBRARY: u8 = 245;
/// What came before one in the release candidates of Redis 7.
const LIBRARY_PRE_GA: u8 = 246;

/// The payload of `FUNCTION DUMP` for libraries with these texts: each as
/// a string behind [`LIBRARY`], then the footer of every payload.
pub(crate) fn dump_libraries<'a>(codes: impl Iterator<Item = &'a [u8]>) -> Vec<u8> {
    let mut body = Vec::new();
    for code in codes {
        body.push(LIBRARY);
        write_string(&mut body, code);
    }
    seal(body)
}

/// The texts of the libraries in a payload of `FUNCTION DUMP`, or what the
/// reference says of a payload that is not one.
pub(crate) fn dumped_libraries(payload: &[u8]) -> Result<Vec<Bytes>, &'static str> {
    if !verify(payload) {
        return Err(BAD_PAYLOAD);
    }
    let mut reader = Reader { data: &payload[..payload.len() - FOOTER_LEN] };
    let mut codes = Vec::new();
    while !reader.data.is_empty() {
        match reader.byte() {
            Ok(LIBRARY) => {}
            Ok(LIBRARY_PRE_GA) => return Err("ERR Pre-GA function format not supported"),
            _ => return Err("ERR given type is not a function"),
        }
        codes.push(reader.string().map_err(|Malformed| "ERR Failed loading library payload")?);
    }
    Ok(codes)
}

// ---------------------------------------------------------------------------
// LZF
// ---------------------------------------------------------------------------

/// The longest run of literal bytes in one LZF instruction.
const LZF_MAX_LITERALS: usize = 1 << 5;
/// How far back a match may reach.
const LZF_MAX_OFFSET: usize = 1 << 13;
/// The longest match.
const LZF_MAX_MATCH: usize = (1 << 8) + (1 << 3);
/// The compressor's hash table has 2^16 slots.
const LZF_HASH_BITS: u32 = 16;

/// The payload is not what it should be.
#[derive(Debug, PartialEq)]
pub(crate) struct Malformed;

pub(crate) type Decoded<T> = Result<T, Malformed>;

/// Decompress LZF data that must come to exactly `expected` bytes.
///
/// The format is a sequence of instructions. A control byte below 32 is
/// followed by that many literal bytes plus one. Any other control byte
/// copies bytes already written: its top 3 bits are the length less 2 (7
/// meaning "add the next byte"), its low 5 bits and the byte after are how
/// far back the copy starts, less 1. A copy may overlap what it writes.
///
/// The output grows as it is decoded, never by more than the instructions
/// really produce, and decoding stops as soon as it would pass `expected`.
fn lzf_decompress(input: &[u8], expected: usize) -> Decoded<Vec<u8>> {
    // No more is set aside up front than a small payload could fill.
    let mut out: Vec<u8> = Vec::with_capacity(expected.min(input.len().saturating_mul(4)));
    let mut at = 0;
    while let Some(&control) = input.get(at) {
        at += 1;
        let control = usize::from(control);
        if control < LZF_MAX_LITERALS {
            let run = control + 1;
            let literals = input.get(at..at + run).ok_or(Malformed)?;
            if out.len() + run > expected {
                return Err(Malformed);
            }
            out.extend_from_slice(literals);
            at += run;
            continue;
        }
        let mut len = control >> 5;
        if len == 7 {
            len += usize::from(*input.get(at).ok_or(Malformed)?);
            at += 1;
        }
        let low = usize::from(*input.get(at).ok_or(Malformed)?);
        at += 1;
        let back = ((control & 0x1f) << 8 | low) + 1;
        let len = len + 2;
        if back > out.len() || out.len() + len > expected {
            return Err(Malformed);
        }
        let from = out.len() - back;
        if back >= len {
            out.extend_from_within(from..from + len);
        } else {
            // The copy runs into its own output: byte by byte.
            for index in from..from + len {
                out.push(out[index]);
            }
        }
    }
    if out.len() == expected { Ok(out) } else { Err(Malformed) }
}

thread_local! {
    /// The compressor's hash table and the number of the compression that is
    /// using it. A slot holds that number in its upper half and a position in
    /// the input in its lower, so slots written by earlier compressions read
    /// as empty without the table being cleared each time.
    static LZF_TABLE: RefCell<(Vec<u64>, u32)> = const { RefCell::new((Vec::new(), 0)) };
}

/// Compress `input` into fewer than `max_len + 1` bytes exactly as Redis's
/// copy of liblzf does (its `lzf_compress`, built with `HLOG` 16 and
/// `VERY_FAST`), or `None` if it does not fit. Byte for byte the same output
/// matters: it is what makes a `DUMP` equal to Redis's.
///
/// The compressor walks the input keeping, for a hash of every three bytes
/// it passes, where it last saw them. Where the same three bytes were seen
/// less than 8 kilobytes back it writes a reference to them, as long as the
/// match goes; everything else is written as literal runs.
fn lzf_compress(input: &[u8], max_len: usize) -> Option<Vec<u8>> {
    let len = input.len();
    if len <= 4 || max_len == 0 || u32::try_from(len).is_err() {
        return None;
    }
    LZF_TABLE.with(|table| {
        let mut table = table.borrow_mut();
        let (slots, generation) = &mut *table;
        if slots.is_empty() || *generation == u32::MAX {
            slots.clear();
            slots.resize(1 << LZF_HASH_BITS, 0);
            *generation = 0;
        }
        *generation += 1;
        lzf_compress_with(input, max_len, slots, u64::from(*generation) << 32)
    })
}

/// [`lzf_compress`] with the hash table `slots`, in which only slots tagged
/// `tag` count as filled.
fn lzf_compress_with(input: &[u8], max_len: usize, slots: &mut [u64], tag: u64) -> Option<Vec<u8>> {
    let len = input.len();
    let first = |at: usize| u32::from(input[at]) << 8 | u32::from(input[at + 1]);
    let next = |hash: u32, at: usize| hash << 8 | u32::from(input[at + 2]);
    let slot = |hash: u32| ((hash >> 8).wrapping_sub(hash.wrapping_mul(5)) & 0xffff) as usize;
    // Close the literal run of `literals` bytes that ends at the end of
    // `out`: fill in its control byte, or take the byte back if it is empty.
    let end_run = |out: &mut Vec<u8>, literals: usize| {
        if literals == 0 {
            out.pop();
        } else {
            let control = out.len() - literals - 1;
            out[control] = (literals - 1) as u8;
        }
    };

    let mut out: Vec<u8> = Vec::with_capacity(max_len.min(len));
    // A run starts with room for its control byte.
    out.push(0);
    let mut literals = 0;
    let mut at = 0;
    let mut hash = first(0);
    // The last two bytes cannot start three.
    let last = len - 2;
    while at < last {
        hash = next(hash, at);
        let entry = &mut slots[slot(hash)];
        // Position 0 doubles as "empty", as in liblzf: a match never starts
        // at the first byte.
        let seen = if *entry & !0xffff_ffff == tag { (*entry & 0xffff_ffff) as usize } else { 0 };
        *entry = tag | at as u64;
        let matches = seen > 0
            && seen < at
            && at - seen - 1 < LZF_MAX_OFFSET
            && input[seen..seen + 3] == input[at..at + 3];
        if !matches {
            if out.len() >= max_len {
                return None;
            }
            literals += 1;
            out.push(input[at]);
            at += 1;
            if literals == LZF_MAX_LITERALS {
                end_run(&mut out, literals);
                literals = 0;
                out.push(0);
            }
            continue;
        }

        let offset = at - seen - 1;
        // liblzf's own bound on the match, two short of the input's end; the
        // loops below overshoot it the way liblzf's do.
        let longest = (len - at - 2).min(LZF_MAX_MATCH);
        if out.len() - usize::from(literals == 0) + 3 + 1 >= max_len {
            return None;
        }
        end_run(&mut out, literals);
        let mut matched = 2;
        let mut ended = false;
        if longest > 16 {
            for _ in 0..16 {
                matched += 1;
                if input[seen + matched] != input[at + matched] {
                    ended = true;
                    break;
                }
            }
        }
        if !ended {
            loop {
                matched += 1;
                if !(matched < longest && input[seen + matched] == input[at + matched]) {
                    break;
                }
            }
        }
        // Written as the length less 2.
        let extra = matched - 2;
        if extra < 7 {
            out.push(((offset >> 8) + (extra << 5)) as u8);
        } else {
            out.push(((offset >> 8) + (7 << 5)) as u8);
            out.push((extra - 7) as u8);
        }
        out.push(offset as u8);
        literals = 0;
        out.push(0);
        at += matched;
        if at >= last {
            break;
        }
        // Of the bytes matched, only the last two positions are remembered.
        at -= 2;
        hash = first(at);
        for _ in 0..2 {
            hash = next(hash, at);
            slots[slot(hash)] = tag | at as u64;
            at += 1;
        }
    }
    if out.len() + 3 > max_len {
        return None;
    }
    while at < len {
        literals += 1;
        out.push(input[at]);
        at += 1;
        if literals == LZF_MAX_LITERALS {
            end_run(&mut out, literals);
            literals = 0;
            out.push(0);
        }
    }
    end_run(&mut out, literals);
    Some(out)
}

// ---------------------------------------------------------------------------
// Writing
// ---------------------------------------------------------------------------

/// The payload for `value`. `now` matters to a stream alone, which does
/// not write the idempotent messages it is about to forget.
fn encode(value: ValueRef<'_>, now: u64) -> Vec<u8> {
    let mut out = Vec::new();
    encode_rdb_value(&mut out, None, value, now);
    seal(out)
}

/// Write `value` in Redis RDB format into `out`: `<type_byte>` followed by
/// optional RDB-encoded `key` (present in `.rdb` files, omitted in `DUMP`)
/// and the value body.
pub(crate) fn encode_rdb_value(
    out: &mut Vec<u8>,
    key: Option<&[u8]>,
    value: ValueRef<'_>,
    now: u64,
) {
    use limits::*;
    let short = |element: &[u8]| element.len() <= LISTPACK_VALUE;
    let write_header = |out: &mut Vec<u8>, kind: u8| {
        out.push(kind);
        if let Some(key) = key {
            write_string(out, key);
        }
    };
    match value {
        ValueRef::String(text) => {
            write_header(out, TYPE_STRING);
            write_string(out, text);
        }
        ValueRef::List(list) => {
            write_header(out, TYPE_LIST_QUICKLIST_2);
            let nodes = list_nodes(list);
            write_len(out, nodes.len() as u64);
            for node in nodes {
                match node {
                    Node::Plain(element) => {
                        write_len(out, NODE_PLAIN);
                        write_string(out, element);
                    }
                    Node::Packed(pack) => {
                        write_len(out, NODE_PACKED);
                        write_string(out, &pack.finish());
                    }
                }
            }
        }
        ValueRef::Set(set) if set.tracks_expiry() => {
            let soonest = set.soonest_expiry();
            if set.len() <= SET_LISTPACK_ENTRIES && set.iter().all(|member| short(&member)) {
                write_header(out, TYPE_SET_LISTPACK_EX);
                out.extend_from_slice(&soonest.unwrap_or(0).to_le_bytes());
                let mut pack = Listpack::new();
                for (member, at) in set.expiries() {
                    pack.push(member);
                    pack.push(at.to_string().as_bytes());
                }
                for member in set.iter().filter(|member| set.expiry_of(member).is_none()) {
                    pack.push(&member);
                    pack.push(b"0");
                }
                write_string(out, &pack.finish());
            } else if let Some(soonest) = soonest {
                write_header(out, TYPE_SET_METADATA);
                out.extend_from_slice(&soonest.to_le_bytes());
                write_len(out, set.len() as u64);
                for member in set {
                    // Counted from the soonest, plus one: zero is "none".
                    write_len(out, set.expiry_of(&member).map_or(0, |at| at - soonest + 1));
                    write_string(out, &member);
                }
            } else {
                write_header(out, TYPE_SET);
                write_len(out, set.len() as u64);
                set.iter().for_each(|member| write_string(out, &member));
            }
        }
        ValueRef::Set(set) => {
            if let Some(ints) = set.as_intset() {
                write_header(out, TYPE_SET_INTSET);
                write_string(out, &intset(ints.to_vec()));
            } else {
                let integers = (set.len() <= SET_INTSET_ENTRIES)
                    .then(|| {
                        set.iter()
                            .map(|member| parse_i64(&member))
                            .collect::<Option<Vec<i64>>>()
                    })
                    .flatten();
                if let Some(integers) = integers {
                    write_header(out, TYPE_SET_INTSET);
                    write_string(out, &intset(integers));
                } else if set.is_small()
                    || (set.len() <= SET_LISTPACK_ENTRIES && set.iter().all(|member| short(&member)))
                {
                    write_header(out, TYPE_SET_LISTPACK);
                    let mut pack = Listpack::new();
                    set.iter().for_each(|member| pack.push(&member));
                    write_string(out, &pack.finish());
                } else {
                    write_header(out, TYPE_SET);
                    write_len(out, set.len() as u64);
                    set.iter().for_each(|member| write_string(out, &member));
                }
            }
        }
        ValueRef::Hash(hash) => {
            let packed = hash.is_small()
                || (hash.len() <= HASH_LISTPACK_ENTRIES
                    && hash.iter().all(|(field, value)| short(&field) && short(&value)));
            let soonest = hash.soonest_expiry();
            if packed && hash.tracks_expiry() {
                write_header(out, TYPE_HASH_LISTPACK_EX);
                out.extend_from_slice(&soonest.unwrap_or(0).to_le_bytes());
                let mut pack = Listpack::new();
                for (field, at) in hash.expiries() {
                    pack.push(field);
                    pack.push(hash.get(field).expect("expiring field exists"));
                    pack.push(at.to_string().as_bytes());
                }
                for (field, value) in hash {
                    if hash.expiry_of(&field).is_none() {
                        pack.push(&field);
                        pack.push(&value);
                        pack.push(b"0");
                    }
                }
                write_string(out, &pack.finish());
            } else if packed {
                write_header(out, TYPE_HASH_LISTPACK);
                let mut pack = Listpack::new();
                for (field, value) in hash {
                    pack.push(&field);
                    pack.push(&value);
                }
                write_string(out, &pack.finish());
            } else if let Some(soonest) = soonest {
                write_header(out, TYPE_HASH_METADATA);
                out.extend_from_slice(&soonest.to_le_bytes());
                write_len(out, hash.len() as u64);
                for (field, value) in hash {
                    // Counted from the soonest, plus one: zero is "none".
                    write_len(out, hash.expiry_of(&field).map_or(0, |at| at - soonest + 1));
                    write_string(out, &field);
                    write_string(out, &value);
                }
            } else {
                write_header(out, TYPE_HASH);
                write_len(out, hash.len() as u64);
                for (field, value) in hash {
                    write_string(out, &field);
                    write_string(out, &value);
                }
            }
        }
        ValueRef::ZSet(zset) => {
            let packed = zset.len() <= ZSET_LISTPACK_ENTRIES
                && zset.iter().all(|(member, _)| short(member));
            if packed {
                // Ascending, each score as the text Redis keeps it as.
                write_header(out, TYPE_ZSET_LISTPACK);
                let mut pack = Listpack::new();
                for (member, score) in zset.iter() {
                    pack.push(member);
                    pack.push(format_score(score).as_bytes());
                }
                write_string(out, &pack.finish());
            } else {
                // Descending, so that Redis can append each one at the head.
                write_header(out, TYPE_ZSET_2);
                write_len(out, zset.len() as u64);
                for (member, score) in zset.iter().rev() {
                    write_string(out, member);
                    out.extend_from_slice(&score.to_le_bytes());
                }
            }
        }
        ValueRef::Stream(stream) => {
            write_header(out, TYPE_STREAM_NACK);
            write_stream_body(out, stream, now);
        }
        ValueRef::Array(array) => {
            if let Some(key) = key {
                let start = out.len();
                crate::commands::arrays::write_dump(out, array);
                let mut body = out.split_off(start + 1);
                write_string(out, key);
                out.append(&mut body);
            } else {
                crate::commands::arrays::write_dump(out, array);
            }
        }
        ValueRef::VectorSet(set) => {
            write_header(out, TYPE_MODULE_2);
            write_vector_body(out, set);
        }
        ValueRef::Json(doc) => {
            write_header(out, TYPE_MODULE_2);
            write_json_body(out, doc);
        }
    }
}

/// A stream ID as the sixteen bytes Redis keys a node by and lists a pending
/// entry as: both halves most significant byte first.
fn id_key(id: StreamId) -> [u8; 16] {
    let mut key = [0; 16];
    key[..8].copy_from_slice(&id.ms.to_be_bytes());
    key[8..].copy_from_slice(&id.seq.to_be_bytes());
    key
}

/// A stream ID as two lengths.
fn write_id(out: &mut Vec<u8>, id: StreamId) {
    write_len(out, id.ms);
    write_len(out, id.seq);
}

/// A stream as Redis 8.12 writes it (type 27), after the type byte (and
/// optional key): see the module documentation.
fn write_stream_body(out: &mut Vec<u8>, stream: &Stream, now: u64) {
    write_len(out, stream.radix_tree_keys() as u64);
    for node in stream.nodes() {
        write_string(out, &id_key(node.master()));
        write_string(out, &node_listpack(&node));
    }
    write_len(out, stream.len());
    write_id(out, stream.last_id);
    write_id(out, stream.first_id());
    write_id(out, stream.max_deleted);
    write_len(out, stream.entries_added);

    write_len(out, stream.groups.len() as u64);
    for (name, group) in &stream.groups {
        write_string(out, name);
        write_id(out, group.last_id);
        write_len(out, group.entries_read.unwrap_or(u64::MAX));
        write_len(out, group.pending().len() as u64);
        for (id, pending) in group.pending() {
            out.extend_from_slice(&id_key(*id));
            out.extend_from_slice(&pending.delivery_time.to_le_bytes());
            write_len(out, pending.delivery_count);
        }
        write_len(out, group.consumers.len() as u64);
        for (name, consumer) in &group.consumers {
            write_string(out, name);
            out.extend_from_slice(&consumer.seen_time.to_le_bytes());
            out.extend_from_slice(&consumer.active_time.unwrap_or(u64::MAX).to_le_bytes());
            write_len(out, consumer.pending.len() as u64);
            for id in &consumer.pending {
                out.extend_from_slice(&id_key(*id));
            }
        }
        write_len(out, group.nacked());
        for id in group.released() {
            out.extend_from_slice(&id_key(id));
        }
    }

    let idmp = &stream.idmp;
    write_len(out, idmp.duration);
    write_len(out, idmp.maxsize);
    let producers = idmp.dumped(now);
    write_len(out, producers.len() as u64);
    for (name, messages) in producers {
        write_string(out, name);
        write_len(out, messages.len() as u64);
        for (iid, id) in messages {
            write_string(out, iid);
            write_id(out, *id);
        }
    }
    write_len(out, idmp.added);
    write_len(out, idmp.duplicates);
}

fn write_module_uint(out: &mut Vec<u8>, value: u64) {
    write_len(out, MODULE_OPCODE_UINT);
    write_len(out, value);
}

fn write_module_string(out: &mut Vec<u8>, bytes: &[u8]) {
    write_len(out, MODULE_OPCODE_STRING);
    write_string(out, bytes);
}

/// Write `doc` as Redis 8.12's `ReJSON-RL` module (type 7, encver 4, CBOR),
/// after the type byte (and optional key).
fn write_json_body(out: &mut Vec<u8>, doc: &JsonValue) {
    write_len(out, REJSON_MODULE_ID);
    let mut cbor = Vec::new();
    json::encode_cbor(doc, &mut cbor);
    write_module_string(out, &cbor);
    write_len(out, MODULE_OPCODE_EOF);
}

/// Write `set` as Redis 8.12's `vectorset` module (type 7, encver 0) does,
/// after the type byte (and optional key).
fn write_vector_body(out: &mut Vec<u8>, set: &VectorSet) {
    write_len(out, VECTORSET_MODULE_ID);

    let quant_code: u64 = match set.quant() {
        Quant::F32 => 0,
        Quant::Q8 => 1,
        Quant::Bin => 2,
    };
    let has_projection = set.proj_input() > 0;
    let has_attributes = set.has_nonempty_attrs();
    let extra_flags = u64::from(has_projection) | (u64::from(has_attributes) << 1);

    write_module_uint(out, u64::from(set.dim()));
    write_module_uint(out, set.len() as u64);
    write_module_uint(out, (u64::from(set.m()) << 8) | quant_code);
    write_module_uint(out, extra_flags);

    if let Some(matrix_bytes) = set.projection_matrix_bytes() {
        write_module_uint(out, u64::from(set.proj_input()));
        write_module_string(out, &matrix_bytes);
    }

    for node in set.dump_nodes() {
        write_module_string(out, node.name);
        if has_attributes {
            write_module_string(out, node.attr.map_or(&[][..], |attr| attr.as_ref()));
        }
        write_module_string(out, &node.raw_vec);

        let level = node.layers.len() - 1;
        let word_count = 2 + node.layers.iter().map(|(links, _, _)| 3 + links.len()).sum::<usize>() + 1;
        write_module_uint(out, word_count as u64);
        write_module_uint(out, node.uid);
        write_module_uint(out, (1u64 << 24) | (level as u64));
        for (layer, (neighbors, worst_dist, worst_idx)) in node.layers.iter().enumerate() {
            let max_links = if layer == 0 { 2 * set.m() } else { set.m() };
            write_module_uint(out, neighbors.len() as u64);
            write_module_uint(out, u64::from(max_links));
            for &neighbor_uid in neighbors {
                write_module_uint(out, neighbor_uid);
            }
            let worst = (u64::from(worst_dist.to_bits()) << 32) | u64::from(*worst_idx);
            write_module_uint(out, worst);
        }
        let scale_word = match set.quant() {
            Quant::F32 | Quant::Bin => u64::from(node.l2.to_bits()),
            Quant::Q8 => (u64::from(node.range.to_bits()) << 32) | u64::from(node.l2.to_bits()),
        };
        write_module_uint(out, scale_word);
    }

    write_len(out, MODULE_OPCODE_EOF);
}

/// Redis's listpack for one node of a stream: how many entries are live
/// and how many deleted, the first entry's field names behind their count,
/// a zero; then each entry as its flags, the two halves of its ID less the
/// node's, its values (behind a count and each behind its field, if the
/// fields are not the first entry's), and how many elements that was.
fn node_listpack(node: &NodeView<'_>) -> Vec<u8> {
    let mut pack = Listpack::new();
    let (live, deleted) = node.counts();
    pack.push_int(live as i64);
    pack.push_int(deleted as i64);
    pack.push_int(node.fields().len() as i64);
    for field in node.fields() {
        pack.push(field);
    }
    pack.push_int(0);
    let master = node.master();
    for (entry, deleted) in node.entries() {
        let same = entry.same_fields();
        pack.push_int(if same { ENTRY_SAME_FIELDS } else { 0 } | if deleted { ENTRY_DELETED } else { 0 });
        pack.push_int(entry.id.ms.wrapping_sub(master.ms) as i64);
        pack.push_int(entry.id.seq.wrapping_sub(master.seq) as i64);
        let count = entry.len() as i64;
        if same {
            entry.for_each(|_, value| pack.push(value));
            pack.push_int(count + 3);
        } else {
            pack.push_int(count);
            entry.for_each(|field, value| {
                pack.push(field);
                pack.push(value);
            });
            pack.push_int(2 * count + 4);
        }
    }
    pack.finish()
}

/// An RDB length: 6, 14, 32 or 64 bits, whichever is the first to hold it.
pub(crate) fn write_len(out: &mut Vec<u8>, len: u64) {
    if len < 1 << 6 {
        out.push(len as u8);
    } else if len < 1 << 14 {
        out.extend_from_slice(&[0x40 | (len >> 8) as u8, len as u8]);
    } else if let Ok(len) = u32::try_from(len) {
        out.push(0x80);
        out.extend_from_slice(&len.to_be_bytes());
    } else {
        out.push(0x81);
        out.extend_from_slice(&len.to_be_bytes());
    }
}

/// An RDB string, as Redis chooses to write it: a short canonical integer
/// that fits 32 bits as that integer; anything over 20 bytes compressed, if
/// that saves at least 4 bytes; everything else as its length and bytes.
pub(crate) fn write_string(out: &mut Vec<u8>, text: &[u8]) {
    if text.len() <= 11 {
        if let Some(number) = parse_i64(text) {
            if let Ok(number) = i8::try_from(number) {
                out.push(0xc0);
                out.extend_from_slice(&number.to_le_bytes());
                return;
            } else if let Ok(number) = i16::try_from(number) {
                out.push(0xc1);
                out.extend_from_slice(&number.to_le_bytes());
                return;
            } else if let Ok(number) = i32::try_from(number) {
                out.push(0xc2);
                out.extend_from_slice(&number.to_le_bytes());
                return;
            }
        }
    }
    if text.len() > 20 {
        if let Some(compressed) = lzf_compress(text, text.len() - 4) {
            out.push(0xc3);
            write_len(out, compressed.len() as u64);
            write_len(out, text.len() as u64);
            out.extend_from_slice(&compressed);
            return;
        }
    }
    write_len(out, text.len() as u64);
    out.extend_from_slice(text);
}

/// A listpack being built: Redis's compact sequence of strings and integers.
///
/// ```text
/// <total bytes: u32 LE> <element count: u16 LE> <element>... <0xff>
/// ```
///
/// Each element is its encoding (an integer in as few bytes as hold it, or a
/// length and bytes) followed by the length of that encoding, written so
/// that it can be read backwards.
struct Listpack {
    bytes: Vec<u8>,
    count: usize,
}

impl Listpack {
    const HEADER: usize = 6;

    fn new() -> Listpack {
        Listpack { bytes: vec![0; Listpack::HEADER], count: 0 }
    }

    /// The size the finished listpack has, end marker included.
    fn len(&self) -> usize {
        self.bytes.len() + 1
    }

    fn push(&mut self, element: &[u8]) {
        let Some(number) = parse_i64(element) else {
            let start = self.bytes.len();
            let out = &mut self.bytes;
            let len = element.len();
            if len < 64 {
                out.push(0x80 | len as u8);
            } else if len < 4096 {
                out.extend_from_slice(&[0xe0 | (len >> 8) as u8, len as u8]);
            } else {
                out.push(0xf0);
                out.extend_from_slice(&(len as u32).to_le_bytes());
            }
            out.extend_from_slice(element);
            return self.close(start);
        };
        self.push_int(number);
    }

    /// Add an integer, which is what [`Listpack::push`] makes of its text.
    fn push_int(&mut self, number: i64) {
        let start = self.bytes.len();
        let out = &mut self.bytes;
        match number {
            n @ 0..=127 => out.push(n as u8),
            n @ -4096..=4095 => {
                let bits = (n as u16) & 0x1fff;
                out.extend_from_slice(&[0xc0 | (bits >> 8) as u8, bits as u8]);
            }
            n @ -32_768..=32_767 => {
                out.push(0xf1);
                out.extend_from_slice(&(n as i16).to_le_bytes());
            }
            n @ -8_388_608..=8_388_607 => {
                out.push(0xf2);
                out.extend_from_slice(&(n as i32).to_le_bytes()[..3]);
            }
            n @ -2_147_483_648..=2_147_483_647 => {
                out.push(0xf3);
                out.extend_from_slice(&(n as i32).to_le_bytes());
            }
            n => {
                out.push(0xf4);
                out.extend_from_slice(&n.to_le_bytes());
            }
        }
        self.close(start);
    }

    /// End the element that began at `start` with its length.
    fn close(&mut self, start: usize) {
        let out = &mut self.bytes;
        // The length of what was just written, most significant 7 bits
        // first, every byte but the first flagged: read from the end it is
        // a little-endian varint.
        let encoded = out.len() - start;
        let groups = backlen_size(encoded);
        for group in (0..groups).rev() {
            let bits = ((encoded >> (7 * group)) & 0x7f) as u8;
            out.push(if group == groups - 1 { bits } else { bits | 0x80 });
        }
        self.count += 1;
    }

    fn finish(mut self) -> Vec<u8> {
        self.bytes.push(0xff);
        let total = self.bytes.len() as u32;
        self.bytes[..4].copy_from_slice(&total.to_le_bytes());
        // A count that does not fit is written as "unknown".
        let count = u16::try_from(self.count).unwrap_or(u16::MAX);
        self.bytes[4..6].copy_from_slice(&count.to_le_bytes());
        self.bytes
    }
}

/// How many bytes a listpack spends on the back-length of an element whose
/// encoding is `encoded` bytes long.
fn backlen_size(encoded: usize) -> usize {
    match encoded {
        0..=127 => 1,
        128..=16_382 => 2,
        16_383..=2_097_150 => 3,
        2_097_151..=268_435_454 => 4,
        _ => 5,
    }
}

/// One node of a quicklist.
enum Node<'a> {
    Packed(Listpack),
    Plain(&'a [u8]),
}

/// `list` cut into quicklist nodes as Redis has them after pushing the
/// elements at the tail one at a time: a list is one listpack until a push
/// would take it past the node limit, and from then on a push goes into the
/// last node if Redis's (generous) estimate of the result is within the
/// limit and into a new node if not, an element too long for any listpack
/// getting a plain node to itself.
fn list_nodes(list: &VecDeque<Bytes>) -> Vec<Node<'_>> {
    use limits::*;
    let mut nodes: Vec<Node<'_>> = Vec::new();
    let mut single = Some(Listpack::new());
    for element in list {
        if let Some(pack) = &mut single {
            if pack.len() + element.len() <= LIST_NODE_BYTES {
                pack.push(element);
                continue;
            }
            // No longer one listpack: what there is becomes the first node.
            nodes.extend(single.take().filter(|pack| pack.count > 0).map(Node::Packed));
        }
        if element.len() > LIST_NODE_BYTES {
            nodes.push(Node::Plain(element));
            continue;
        }
        match nodes.last_mut() {
            Some(Node::Packed(pack))
                if pack.len() + element.len() + LIST_NODE_SLACK <= LIST_NODE_BYTES =>
            {
                pack.push(element);
            }
            _ => {
                let mut pack = Listpack::new();
                pack.push(element);
                nodes.push(Node::Packed(pack));
            }
        }
    }
    nodes.extend(single.map(Node::Packed));
    nodes
}

/// An intset of `members`: sorted, each in as many bytes as the widest needs.
///
/// ```text
/// <bytes per member: u32 LE> <member count: u32 LE> <member LE>...
/// ```
fn intset(mut members: Vec<i64>) -> Vec<u8> {
    members.sort_unstable();
    let fits = |low: i64, high: i64| members.iter().all(|member| (low..=high).contains(member));
    let width: u32 = if fits(i64::from(i16::MIN), i64::from(i16::MAX)) {
        2
    } else if fits(i64::from(i32::MIN), i64::from(i32::MAX)) {
        4
    } else {
        8
    };
    let mut out = Vec::with_capacity(8 + members.len() * width as usize);
    out.extend_from_slice(&width.to_le_bytes());
    out.extend_from_slice(&(members.len() as u32).to_le_bytes());
    for member in members {
        out.extend_from_slice(&member.to_le_bytes()[..width as usize]);
    }
    out
}

// ---------------------------------------------------------------------------
// Reading
// ---------------------------------------------------------------------------

/// A copy of `bytes` in an allocation of exactly its size, for the store.
fn stored(bytes: &[u8]) -> Bytes {
    Bytes::copy_from_slice(bytes)
}

/// Give `member` of a set being read from a payload the expiry `at`, where
/// zero is none. As for a hash's field (see [`set_field_expiry`]).
fn set_member_expiry(set: &mut Set, member: &[u8], at: u64) -> Decoded<()> {
    if at >= 1 << 48 {
        return Err(Malformed);
    }
    if at != 0 {
        set.set_expiry(member, at);
    }
    Ok(())
}

/// Give `field` of a hash being read from a payload the expiry `at`, where
/// zero is none. Redis refuses a time that does not fit in 48 bits (which
/// is later than any a command would set).
fn set_field_expiry(hash: &mut Hash, field: &[u8], at: u64) -> Decoded<()> {
    if at >= 1 << 48 {
        return Err(Malformed);
    }
    if at != 0 {
        hash.set_expiry(field, at);
    }
    Ok(())
}

/// A cursor over a payload. Every read is checked against what is left.
pub(crate) struct Reader<'a> {
    data: &'a [u8],
}

impl<'a> Reader<'a> {
    pub(crate) fn new(data: &'a [u8]) -> Reader<'a> {
        Reader { data }
    }

    pub(crate) fn remaining(&self) -> &'a [u8] {
        self.data
    }

    pub(crate) fn is_empty(&self) -> bool {
        self.data.is_empty()
    }

    pub(crate) fn take(&mut self, len: usize) -> Decoded<&'a [u8]> {
        if len > self.data.len() {
            return Err(Malformed);
        }
        let (taken, rest) = self.data.split_at(len);
        self.data = rest;
        Ok(taken)
    }

    pub(crate) fn array<const N: usize>(&mut self) -> Decoded<[u8; N]> {
        self.take(N)?.try_into().map_err(|_| Malformed)
    }

    pub(crate) fn byte(&mut self) -> Decoded<u8> {
        Ok(self.array::<1>()?[0])
    }

    /// An RDB length, and whether it is instead the number of a special
    /// string encoding.
    fn len_or_encoding(&mut self) -> Decoded<(u64, bool)> {
        let first = self.byte()?;
        Ok(match first >> 6 {
            0 => (u64::from(first & 0x3f), false),
            1 => (u64::from(first & 0x3f) << 8 | u64::from(self.byte()?), false),
            2 if first == 0x80 => (u64::from(u32::from_be_bytes(self.array()?)), false),
            2 if first == 0x81 => (u64::from_be_bytes(self.array()?), false),
            2 => return Err(Malformed),
            _ => (u64::from(first & 0x3f), true),
        })
    }

    /// An RDB length where only a length makes sense. Redis reads an
    /// encoding number there as if it were the length, and so does this.
    fn len(&mut self) -> Decoded<usize> {
        usize::try_from(self.len_or_encoding()?.0).map_err(|_| Malformed)
    }

    /// An RDB string: bytes, an integer written in binary (read back as its
    /// decimal text), or LZF-compressed bytes.
    pub(crate) fn string(&mut self) -> Decoded<Bytes> {
        let (len, encoded) = self.len_or_encoding()?;
        if !encoded {
            let len = usize::try_from(len).map_err(|_| Malformed)?;
            return Ok(stored(self.take(len)?));
        }
        let number = match len {
            0 => i64::from(i8::from_le_bytes(self.array()?)),
            1 => i64::from(i16::from_le_bytes(self.array()?)),
            2 => i64::from(i32::from_le_bytes(self.array()?)),
            3 => {
                let compressed_len = self.len()?;
                let len = self.len()?;
                let compressed = self.take(compressed_len)?;
                // Redis takes "decompresses to nothing" for an empty string
                // whatever the compressed bytes are.
                if len == 0 {
                    return Ok(Bytes::new());
                }
                return Ok(Bytes::from(lzf_decompress(compressed, len)?.into_boxed_slice()));
            }
            _ => return Err(Malformed),
        };
        Ok(stored(number.to_string().as_bytes()))
    }

    /// A score as RDB wrote it before version 8: a length byte and that many
    /// characters, or one of three special length bytes.
    fn text_score(&mut self) -> Decoded<f64> {
        match self.byte()? {
            255 => Ok(f64::NEG_INFINITY),
            254 => Ok(f64::INFINITY),
            253 => Err(Malformed),
            len => parse_score(self.take(usize::from(len))?).ok_or(Malformed),
        }
    }

    /// A score as eight bytes of a double. NaN is not a score.
    fn binary_score(&mut self) -> Decoded<f64> {
        let score = f64::from_le_bytes(self.array()?);
        if score.is_nan() { Err(Malformed) } else { Ok(score) }
    }
}

    /// The value in `payload`, whose checksum has been verified. The footer is
/// part of what is read from, as in Redis (see the module documentation).
fn decode(payload: &[u8], now: u64) -> Decoded<Value> {
    let mut reader = Reader { data: payload };
    let kind = reader.byte()?;
    decode_rdb_value(kind, &mut reader, now)
}

/// Decode a single RDB value of type `kind` from `reader`, advancing `reader`
/// past the value's exact bytes.
pub(crate) fn decode_rdb_value(kind: u8, reader: &mut Reader<'_>, now: u64) -> Decoded<Value> {
    let value = match kind {
        TYPE_STRING => return Ok(Value::String(reader.string()?)),
        TYPE_LIST => {
            let mut list = VecDeque::new();
            for _ in 0..reader.len()? {
                list.push_back(reader.string()?);
            }
            Value::List(list)
        }
        TYPE_LIST_QUICKLIST_2 => {
            let mut list = VecDeque::new();
            for _ in 0..reader.len()? {
                let container = reader.len_or_encoding()?.0;
                let node = reader.string()?;
                // Redis refuses an empty node of either kind.
                if node.is_empty() {
                    return Err(Malformed);
                }
                match container {
                    NODE_PLAIN => list.push_back(node),
                    NODE_PACKED => list.extend(listpack(&node)?),
                    _ => return Err(Malformed),
                }
            }
            Value::List(list)
        }
        TYPE_SET => {
            let mut set = Set::new();
            for _ in 0..reader.len()? {
                unique(set.insert(reader.string()?))?;
            }
            Value::Set(set)
        }
        TYPE_SET_INTSET => {
            let members = read_intset(&reader.string()?)?;
            Value::Set(Set::from_sorted_ints(members))
        }
        TYPE_SET_LISTPACK => {
            let mut set = Set::new();
            for member in listpack(&reader.string()?)? {
                unique(set.insert(member))?;
            }
            Value::Set(set)
        }
        TYPE_SET_LISTPACK_EX => {
            // The soonest expiry, which the members say again.
            let _: [u8; 8] = reader.array()?;
            let mut set = Set::new();
            set.track_expiry();
            let (elements, kinds) = listpack_kinds(&reader.string()?)?;
            // Redis keeps the members soonest expiry first and those with
            // none last, and refuses a listpack in another order, or one
            // whose expiries are not written as integers.
            let mut last = 0;
            for (pair, kind) in elements.chunks(2).zip(kinds.chunks(2)) {
                let [member, at] = pair else {
                    return Err(Malformed);
                };
                if !kind[1] {
                    return Err(Malformed);
                }
                let at = parse_i64(at).and_then(|at| u64::try_from(at).ok()).ok_or(Malformed)?;
                let rank = if at == 0 { u64::MAX } else { at };
                if rank < last {
                    return Err(Malformed);
                }
                last = rank;
                unique(set.insert(member.clone()))?;
                set_member_expiry(&mut set, member, at)?;
            }
            Value::Set(set)
        }
        TYPE_SET_METADATA => {
            // What each member's expiry is counted from, less one: zero is
            // "none".
            let base = u64::from_le_bytes(reader.array()?);
            let mut set = Set::new();
            for _ in 0..reader.len()? {
                let offset = reader.len_or_encoding()?.0;
                let member = reader.string()?;
                unique(set.insert(member.clone()))?;
                if offset != 0 {
                    // The time zero is long past here, not "none".
                    let at = (offset.checked_add(base).ok_or(Malformed)? - 1).max(1);
                    set_member_expiry(&mut set, &member, at)?;
                }
            }
            Value::Set(set)
        }
        TYPE_HASH => {
            let mut hash = Hash::new();
            for _ in 0..reader.len()? {
                let field = reader.string()?;
                unique(hash.insert(field, reader.string()?).is_none())?;
            }
            Value::Hash(hash)
        }
        TYPE_HASH_LISTPACK => {
            let mut hash = Hash::new();
            let mut elements = listpack(&reader.string()?)?.into_iter();
            while let Some(field) = elements.next() {
                let value = elements.next().ok_or(Malformed)?;
                unique(hash.insert(field, value).is_none())?;
            }
            Value::Hash(hash)
        }
        kind @ (TYPE_HASH_METADATA | TYPE_HASH_METADATA_PRE_GA) => {
            // What each field's expiry is counted from, less one: zero is
            // "none". Before 7.4 was released the expiries were absolute.
            let base = match kind {
                TYPE_HASH_METADATA => u64::from_le_bytes(reader.array()?),
                _ => 1,
            };
            let mut hash = Hash::new();
            hash.track_expiry();
            for _ in 0..reader.len()? {
                let offset = reader.len_or_encoding()?.0;
                let field = reader.string()?;
                unique(hash.insert(field.clone(), reader.string()?).is_none())?;
                if offset != 0 {
                    set_field_expiry(&mut hash, &field, offset.checked_add(base).ok_or(Malformed)? - 1)?;
                }
            }
            Value::Hash(hash)
        }
        kind @ (TYPE_HASH_LISTPACK_EX | TYPE_HASH_LISTPACK_EX_PRE_GA) => {
            if kind == TYPE_HASH_LISTPACK_EX {
                // The soonest expiry, which the fields say again.
                let _: [u8; 8] = reader.array()?;
            }
            let mut hash = Hash::new();
            hash.track_expiry();
            let mut elements = listpack(&reader.string()?)?.into_iter();
            // Redis keeps the fields soonest expiry first and those with
            // none last, and refuses a listpack in another order.
            let mut last = 0;
            while let Some(field) = elements.next() {
                let value = elements.next().ok_or(Malformed)?;
                let at = elements.next().ok_or(Malformed)?;
                let at = parse_i64(&at).and_then(|at| u64::try_from(at).ok()).ok_or(Malformed)?;
                let rank = if at == 0 { u64::MAX } else { at };
                if rank < last {
                    return Err(Malformed);
                }
                last = rank;
                unique(hash.insert(field.clone(), value).is_none())?;
                set_field_expiry(&mut hash, &field, at)?;
            }
            Value::Hash(hash)
        }
        kind @ (TYPE_ZSET | TYPE_ZSET_2) => {
            let mut zset = ZSet::new();
            for _ in 0..reader.len()? {
                let member = reader.string()?;
                let score = match kind {
                    TYPE_ZSET => reader.text_score()?,
                    _ => reader.binary_score()?,
                };
                unique(zset.insert(member, score))?;
            }
            // Redis packs a small sorted set into a listpack as it loads
            // it, where a score of -0 is written as the integer 0. Only a
            // large one keeps its -0.
            let packed = zset.len() <= limits::ZSET_LISTPACK_ENTRIES
                && zset.iter().all(|(member, _)| member.len() <= limits::LISTPACK_VALUE);
            if packed && zset.iter().any(|(_, score)| score == 0.0 && score.is_sign_negative()) {
                let entries: Vec<(Bytes, f64)> =
                    zset.iter().map(|(member, score)| (stored(member), score + 0.0)).collect();
                zset = ZSet::new();
                for (member, score) in entries {
                    zset.insert(member, score);
                }
            }
            Value::ZSet(Box::new(zset))
        }
        TYPE_ZSET_LISTPACK => {
            let mut zset = ZSet::new();
            let mut elements = listpack(&reader.string()?)?.into_iter();
            while let Some(member) = elements.next() {
                let score = elements.next().and_then(|score| parse_score(&score)).ok_or(Malformed)?;
                unique(zset.insert(member, score))?;
            }
            Value::ZSet(Box::new(zset))
        }
        kind @ (TYPE_STREAM | TYPE_STREAM_2 | TYPE_STREAM_3 | TYPE_STREAM_IDMP | TYPE_STREAM_NACK) => {
            Value::Stream(Box::new(read_stream(kind, reader, now)?))
        }
        TYPE_MODULE_2 => match reader.plain_len()? {
            VECTORSET_MODULE_ID => Value::VectorSet(Box::new(read_vector_dump(reader)?)),
            REJSON_MODULE_ID => Value::Json(Box::new(read_json_dump(reader)?)),
            _ => return Err(Malformed),
        },
        crate::commands::arrays::TYPE_ARRAY => Value::Array(Box::new(crate::commands::arrays::read_dump(reader)?)),
        _ => return Err(Malformed),
    };
    // No key holds an empty collection.
    if value.is_empty_collection() { Err(Malformed) } else { Ok(value) }
}

impl Reader<'_> {
    /// An RDB length that is a number in its own right.
    pub(crate) fn number(&mut self) -> Decoded<u64> {
        Ok(self.len_or_encoding()?.0)
    }

    /// A plain RDB length (`rdbLoadLen(rdb, NULL)`): refuses `0xc0..=0xff`.
    pub(crate) fn plain_len(&mut self) -> Decoded<u64> {
        match self.len_or_encoding()? {
            (value, false) => Ok(value),
            (_, true) => Err(Malformed),
        }
    }

    fn module_uint(&mut self) -> Decoded<u64> {
        if self.plain_len()? != MODULE_OPCODE_UINT {
            return Err(Malformed);
        }
        self.plain_len()
    }

    fn module_string(&mut self) -> Decoded<Bytes> {
        if self.plain_len()? != MODULE_OPCODE_STRING {
            return Err(Malformed);
        }
        self.string()
    }

    /// A stream ID as two lengths.
    fn id(&mut self) -> Decoded<StreamId> {
        Ok(StreamId::new(self.number()?, self.number()?))
    }

    /// A stream ID as sixteen bytes (see [`id_key`]).
    fn id_key(&mut self) -> Decoded<StreamId> {
        Ok(StreamId::new(u64::from_be_bytes(self.array()?), u64::from_be_bytes(self.array()?)))
    }
}

/// The stream a payload of type `kind` holds (see the module
/// documentation), as it is at `now`.
fn read_stream(kind: u8, reader: &mut Reader<'_>, now: u64) -> Decoded<Stream> {
    let mut stream = Stream::new();
    let mut top = None;
    let mut last_key = None;
    for _ in 0..reader.len()? {
        let key = reader.string()?;
        let blob = reader.string()?;
        let master = Reader { data: &key }.id_key()?;
        // The nodes come in the order of their keys, which are sixteen
        // bytes each.
        if key.len() != 16 || last_key.is_some_and(|last| last >= master) {
            return Err(Malformed);
        }
        last_key = Some(master);
        read_node(&mut stream, master, &listpack(&blob)?, &mut top)?;
        // The listpack is the one Redis would have built for these entries
        // and no other that reads the same: Redis keeps it as it came, and
        // goes by it for where the node ends and what `DUMP` says next.
        if stream.last_node().is_none_or(|node| node_listpack(&node) != blob) {
            return Err(Malformed);
        }
    }

    let length = reader.number()?;
    let last = reader.id()?;
    let (first, max_deleted, added) = match kind {
        TYPE_STREAM => (stream.first_id(), StreamId::MIN, length),
        _ => (reader.id()?, reader.id()?, reader.number()?),
    };
    // Redis refuses a length that is not the number of entries, or more
    // entries than were ever added. A first ID that is not the first
    // entry's, or a last ID below an entry, it keeps and answers by.
    if length != stream.len()
        || added < length
        || first != stream.first_id()
        || top.is_some_and(|top| last < top)
    {
        return Err(Malformed);
    }
    stream.last_id = last;
    stream.max_deleted = max_deleted;
    stream.entries_added = added;

    for _ in 0..reader.len()? {
        let name = reader.string()?;
        let last = reader.id()?;
        let read = match kind {
            // Not written before Redis 7, which guesses.
            TYPE_STREAM => stream.estimate_read(last),
            _ => match reader.number()? {
                u64::MAX => None,
                read if read > added => return Err(Malformed),
                read => Some(read),
            },
        };
        let group = read_group(kind, reader, Group::new(last, read))?;
        unique(stream.groups.insert(name, group).is_none())?;
    }

    if kind >= TYPE_STREAM_IDMP {
        stream.idmp.duration = reader.number()?;
        stream.idmp.maxsize = reader.number()?;
        if !(1..=IDMP_MAX_DURATION).contains(&stream.idmp.duration)
            || !(1..=IDMP_MAX_MAXSIZE).contains(&stream.idmp.maxsize)
        {
            return Err(Malformed);
        }
        let mut names = HashSet::new();
        for _ in 0..reader.len()? {
            let name = reader.string()?;
            let mut messages = Vec::new();
            for _ in 0..reader.len()? {
                let iid = reader.string()?;
                let id = reader.id()?;
                if !stream.idmp.stale(id, now) {
                    messages.push((iid, id));
                }
            }
            unique(names.insert(name.clone()))?;
            // A producer with nothing left to remember is not kept.
            if !messages.is_empty() {
                stream.idmp.load(&name, messages);
            }
        }
        stream.idmp.added = reader.number()?;
        stream.idmp.duplicates = reader.number()?;
    }
    Ok(stream)
}

/// Read a `RDB_TYPE_MODULE_2` `ReJSON-RL` (encver 4) value after its module ID.
fn read_json_dump(reader: &mut Reader<'_>) -> Decoded<JsonValue> {
    let cbor = reader.module_string()?;
    if reader.plain_len()? != MODULE_OPCODE_EOF {
        return Err(Malformed);
    }
    json::decode_cbor(&cbor).map_err(|_| Malformed)
}

/// Read a `RDB_TYPE_MODULE_2` `vectorset` (encver 0) value after its module ID.
fn read_vector_dump(reader: &mut Reader<'_>) -> Decoded<VectorSet> {
    let dim = reader.module_uint()?;
    if dim == 0 || dim > MAX_VECTOR_DIM {
        return Err(Malformed);
    }
    let dim_u32 = u32::try_from(dim).map_err(|_| Malformed)?;
    let dim_usize = dim_u32 as usize;

    let num_elements = reader.module_uint()?;
    // Every node takes at least name (2B), raw_vec (2B), word_count (2B) and
    // 6 uint opcodes (12B) = 18 bytes in the stream.
    if num_elements == 0 || num_elements > (reader.data.len() / 18) as u64 {
        return Err(Malformed);
    }
    let count = usize::try_from(num_elements).map_err(|_| Malformed)?;

    let header_flags = reader.module_uint()?;
    let quant = match header_flags & 0xff {
        0 => Quant::F32,
        1 => Quant::Q8,
        2 => Quant::Bin,
        _ => return Err(Malformed),
    };
    let m = header_flags >> 8;
    if !(4..=4096).contains(&m) {
        return Err(Malformed);
    }
    let m_u32 = m as u32;

    let extra_flags = reader.module_uint()?;
    if extra_flags & !0x3 != 0 {
        return Err(Malformed);
    }
    let has_projection = extra_flags & 0x1 != 0;
    let has_attributes = extra_flags & 0x2 != 0;

    let (proj_input, proj_matrix) = if has_projection {
        let input = reader.module_uint()?;
        if input == 0 || input > MAX_VECTOR_DIM {
            return Err(Malformed);
        }
        let input_u32 = u32::try_from(input).map_err(|_| Malformed)?;
        let floats = (input_u32 as usize).checked_mul(dim_usize).ok_or(Malformed)?;
        let expected_bytes = floats.checked_mul(4).ok_or(Malformed)?;
        let raw = reader.module_string()?;
        if raw.len() != expected_bytes {
            return Err(Malformed);
        }
        let matrix: Vec<f32> = raw
            .chunks_exact(4)
            .map(|b| f32::from_le_bytes([b[0], b[1], b[2], b[3]]))
            .collect();
        (input_u32, Some(matrix))
    } else {
        (0, None)
    };

    let expected_vec_bytes = match quant {
        Quant::F32 => dim_usize.checked_mul(4).ok_or(Malformed)?,
        Quant::Q8 => dim_usize,
        Quant::Bin => dim_usize.div_ceil(64).checked_mul(8).ok_or(Malformed)?,
    };
    let max_word_count = 3 + (crate::vector::MAX_LEVEL + 1) * 3 + 18 * (m_u32 as usize);

    let mut nodes = Vec::with_capacity(count);
    for _ in 0..count {
        let name = reader.module_string()?;
        let attr = if has_attributes {
            let bytes = reader.module_string()?;
            (!bytes.is_empty()).then_some(bytes)
        } else {
            None
        };
        let raw_vec = reader.module_string()?;
        if raw_vec.len() != expected_vec_bytes {
            return Err(Malformed);
        }

        let word_count = usize::try_from(reader.module_uint()?).map_err(|_| Malformed)?;
        if word_count < 6 || word_count > max_word_count || word_count > reader.data.len() / 2 {
            return Err(Malformed);
        }
        let mut words = Vec::with_capacity(word_count);
        for _ in 0..word_count {
            words.push(reader.module_uint()?);
        }

        let uid = words[0];
        let w1 = words[1];
        let level = (w1 & 0xff_ffff) as usize;
        if uid == 0 || level > crate::vector::MAX_LEVEL || (w1 >> 32) != 0 {
            return Err(Malformed);
        }

        let mut at = 2usize;
        let mut layers = Vec::with_capacity(level + 1);
        for layer in 0..=level {
            if at + 3 > word_count {
                return Err(Malformed);
            }
            let num_links = usize::try_from(words[at]).map_err(|_| Malformed)?;
            let max_links = words[at + 1];
            at += 2;
            let expected_max = if layer == 0 { u64::from(m_u32) * 2 } else { u64::from(m_u32) };
            if max_links != expected_max || (num_links as u64) > max_links {
                return Err(Malformed);
            }
            if at + num_links + 1 > word_count {
                return Err(Malformed);
            }
            let neighbors = words[at..at + num_links].to_vec();
            at += num_links;
            let worst_word = words[at];
            at += 1;
            let worst_idx = (worst_word & 0xffff_ffff) as usize;
            if (num_links == 0 && worst_idx != 0) || (num_links > 0 && worst_idx >= num_links) {
                return Err(Malformed);
            }
            layers.push(neighbors);
        }
        if at + 1 != word_count {
            return Err(Malformed);
        }
        let scale_word = words[at];
        let l2 = f32::from_bits(scale_word as u32);
        let range = match quant {
            Quant::Q8 => f32::from_bits((scale_word >> 32) as u32),
            Quant::F32 | Quant::Bin => 0.0,
        };

        nodes.push(RestoredNode {
            name,
            attr,
            raw_vec,
            uid,
            l2,
            range,
            layers,
        });
    }

    if reader.plain_len()? != MODULE_OPCODE_EOF {
        return Err(Malformed);
    }

    VectorSet::from_dump(dim_u32, quant, m_u32, proj_input, proj_matrix, nodes).map_err(|_| Malformed)
}

/// Add to `stream` the node keyed `master` whose listpack holds `elements`
/// (see [`node_listpack`]). `top` is the ID of the last entry not deleted
/// so far: each one must be above it. Deleted entries may come in any
/// order, as `XSETID` can leave them, but none below the node's key.
fn read_node(
    stream: &mut Stream,
    master: StreamId,
    elements: &[Bytes],
    top: &mut Option<StreamId>,
) -> Decoded<()> {
    let mut elements = elements.iter();
    let mut next = || elements.next().ok_or(Malformed);
    let integer = |element: &Bytes| parse_i64(element).ok_or(Malformed);
    let count = |element: &Bytes| integer(element).and_then(|n| usize::try_from(n).map_err(|_| Malformed));
    let live = count(next()?)?;
    let _deleted = count(next()?)?;
    let mut fields = Vec::new();
    for _ in 0..count(next()?)? {
        fields.push(next()?.clone());
    }
    let _zero = next()?;
    // A node whose entries are all deleted is not kept by Redis, nor read.
    if live == 0 {
        return Err(Malformed);
    }
    let mut pairs = Vec::new();
    let mut started = false;
    while let Ok(flags) = next() {
        let flags = integer(flags)?;
        let id = StreamId::new(
            master.ms.wrapping_add(integer(next()?)? as u64),
            master.seq.wrapping_add(integer(next()?)? as u64),
        );
        pairs.clear();
        if flags & ENTRY_SAME_FIELDS != 0 {
            for field in &fields {
                pairs.extend([field.clone(), next()?.clone()]);
            }
        } else {
            for _ in 0..count(next()?)? {
                let field = next()?.clone();
                pairs.extend([field, next()?.clone()]);
            }
        }
        let _elements = next()?;
        let deleted = flags & ENTRY_DELETED != 0;
        if id < master || (!deleted && top.is_some_and(|top| id <= top)) {
            return Err(Malformed);
        }
        if !deleted {
            *top = Some(id);
        }
        if started {
            stream.restore_entry(id, &pairs, deleted);
        } else if id == master {
            stream.restore_node(id, &pairs, deleted);
            started = true;
        } else {
            // The key is the ID of the node's first entry.
            return Err(Malformed);
        }
    }
    if started { Ok(()) } else { Err(Malformed) }
}

/// What a payload of type `kind` says of a consumer group after its name,
/// last ID and entries read, which `group` already has: the pending
/// entries, the consumers with the IDs pending for each, and the IDs
/// `XNACK` released.
fn read_group(kind: u8, reader: &mut Reader<'_>, mut group: Group) -> Decoded<Group> {
    // Each pending entry: when and how often it was delivered, and to whom
    // once that is known.
    let mut pending: BTreeMap<StreamId, (u64, u64, Option<Bytes>)> = BTreeMap::new();
    for _ in 0..reader.len()? {
        let id = reader.id_key()?;
        let time = u64::from_le_bytes(reader.array()?);
        unique(pending.insert(id, (time, reader.number()?, None)).is_none())?;
    }
    for _ in 0..reader.len()? {
        let name = reader.string()?;
        let seen_time = u64::from_le_bytes(reader.array()?);
        // Since Redis 7.2; before, a consumer was as active as it was seen.
        let active_time = match kind {
            TYPE_STREAM | TYPE_STREAM_2 => Some(seen_time),
            _ => Some(u64::from_le_bytes(reader.array()?)).filter(|&time| time != u64::MAX),
        };
        for _ in 0..reader.len()? {
            // Pending for the group too, and for no other consumer.
            let entry = pending.get_mut(&reader.id_key()?).ok_or(Malformed)?;
            unique(entry.2.replace(name.clone()).is_none())?;
        }
        let consumer = Consumer { seen_time, active_time, pending: BTreeSet::new() };
        unique(group.consumers.insert(name, consumer).is_none())?;
    }
    let (mut released, mut listed) = (Vec::new(), BTreeSet::new());
    if kind >= TYPE_STREAM_NACK {
        for _ in 0..reader.len()? {
            let id = reader.id_key()?;
            // Pending, and for nobody. Redis reads a second mention as
            // the first.
            match pending.get(&id) {
                Some((_, _, None)) => {
                    if listed.insert(id) {
                        released.push(id);
                    }
                }
                _ => return Err(Malformed),
            }
        }
    }
    // What is pending for nobody was released: Redis at its default takes
    // an entry that is neither and then cannot say whose it is.
    let unowned = pending.values().filter(|(_, _, owner)| owner.is_none()).count();
    if unowned != released.len() {
        return Err(Malformed);
    }
    for (id, (time, count, owner)) in &pending {
        if let Some(owner) = owner {
            group.set_pending(*id, Some(owner), *time, *count);
        }
    }
    // A released entry has no delivery time, whatever the payload gives it.
    for id in released {
        group.set_pending(id, None, 0, pending[&id].1);
    }
    Ok(group)
}

/// `Err` unless an insertion found its member new: Redis refuses a
/// collection that names a member twice.
fn unique(inserted: bool) -> Decoded<()> {
    if inserted { Ok(()) } else { Err(Malformed) }
}

/// The elements of the listpack `blob` (see [`Listpack`]), integers as their
/// decimal text. The whole blob must be one well-formed listpack: its size
/// field its real size, every element inside it and followed by its own
/// correct back-length, the end marker last, the count field right.
fn listpack(blob: &[u8]) -> Decoded<Vec<Bytes>> {
    Ok(listpack_kinds(blob)?.0)
}

/// [`listpack`], and for each element whether it is written as an integer
/// rather than as a string.
fn listpack_kinds(blob: &[u8]) -> Decoded<(Vec<Bytes>, Vec<bool>)> {
    let header: [u8; Listpack::HEADER] =
        blob.get(..Listpack::HEADER).and_then(|header| header.try_into().ok()).ok_or(Malformed)?;
    let total = u32::from_le_bytes([header[0], header[1], header[2], header[3]]);
    let count = u16::from_le_bytes([header[4], header[5]]);
    if usize::try_from(total) != Ok(blob.len()) {
        return Err(Malformed);
    }
    let mut reader = Reader { data: &blob[Listpack::HEADER..] };
    let mut elements = Vec::new();
    let mut integers = Vec::new();
    loop {
        let start = blob.len() - reader.data.len();
        let first = reader.byte()?;
        let integer = |bytes: &[u8]| {
            // Sign-extended from however many bytes there are.
            let mut wide = [if bytes.last().is_some_and(|&top| top & 0x80 != 0) { 0xff } else { 0 }; 8];
            wide[..bytes.len()].copy_from_slice(bytes);
            stored(i64::from_le_bytes(wide).to_string().as_bytes())
        };
        let element = match first {
            0xff => break,
            0x00..=0x7f => stored(first.to_string().as_bytes()),
            0x80..=0xbf => stored(reader.take(usize::from(first & 0x3f))?),
            0xc0..=0xdf => {
                // 13 bits, two's complement.
                let bits = u16::from(first & 0x1f) << 8 | u16::from(reader.byte()?);
                let number = if bits >= 1 << 12 { i32::from(bits) - (1 << 13) } else { i32::from(bits) };
                stored(number.to_string().as_bytes())
            }
            0xe0..=0xef => {
                let len = usize::from(first & 0x0f) << 8 | usize::from(reader.byte()?);
                stored(reader.take(len)?)
            }
            0xf0 => {
                let len = usize::try_from(u32::from_le_bytes(reader.array()?)).map_err(|_| Malformed)?;
                stored(reader.take(len)?)
            }
            0xf1 => integer(reader.take(2)?),
            0xf2 => integer(reader.take(3)?),
            0xf3 => integer(reader.take(4)?),
            0xf4 => integer(reader.take(8)?),
            0xf5..=0xfe => return Err(Malformed),
        };
        // The element's length again, which Redis checks by reading it the
        // way it is meant to be read: backwards from the element's end, 7
        // bits a byte, for as long as the bytes are flagged. (So a flag set
        // on its first byte, with zero bits before it, still passes.)
        let encoded = blob.len() - reader.data.len() - start;
        reader.take(backlen_size(encoded))?;
        let end = blob.len() - reader.data.len();
        let mut backlen = 0u64;
        for (index, &byte) in blob[..end].iter().rev().enumerate() {
            if index == 5 {
                return Err(Malformed);
            }
            backlen |= u64::from(byte & 0x7f) << (7 * index);
            if byte & 0x80 == 0 {
                break;
            }
        }
        if backlen != encoded as u64 {
            return Err(Malformed);
        }
        elements.push(element);
        integers.push(matches!(first, 0x00..=0x7f | 0xc0..=0xdf | 0xf1..=0xf4));
    }
    // The end marker is the last byte, and the count is right unless it is
    // the "too many to count" marker.
    if !reader.data.is_empty() || (count != u16::MAX && usize::from(count) != elements.len()) {
        return Err(Malformed);
    }
    Ok((elements, integers))
}

/// The members of the intset `blob` (see [`intset`]), which must be exactly
/// as long as its header says and strictly ascending.
fn read_intset(blob: &[u8]) -> Decoded<Vec<i64>> {
    let mut reader = Reader { data: blob };
    let width = u32::from_le_bytes(reader.array()?);
    let count = u32::from_le_bytes(reader.array()?);
    let width = match width {
        2 | 4 | 8 => width as usize,
        _ => return Err(Malformed),
    };
    if u64::from(count) * width as u64 != reader.data.len() as u64 {
        return Err(Malformed);
    }
    let mut members: Vec<i64> = Vec::new();
    for bytes in reader.data.chunks_exact(width) {
        let mut wide = [if bytes[width - 1] & 0x80 != 0 { 0xff } else { 0 }; 8];
        wide[..width].copy_from_slice(bytes);
        let member = i64::from_le_bytes(wide);
        if members.last().is_some_and(|&last| last >= member) {
            return Err(Malformed);
        }
        members.push(member);
    }
    Ok(members)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::commands::testutil::*;
    use crate::engine::Engine;

    /// A value, the commands that build it (the key goes after each
    /// command's name), and what `DUMP` replies for it on the reference
    /// Redis (redis:8.12.2), as hexadecimal. `identical` says whether this
    /// server's `DUMP` must come to the same bytes.
    struct Vector {
        name: &'static str,
        identical: bool,
        build: &'static [&'static [&'static [u8]]],
        payload: &'static str,
    }

    const VECTORS: &[Vector] = &[
        Vector {
            name: "string (embstr)",
            identical: true,
            build: &[
                &[b"SET", b""],
            ],
            payload: "00001100ca214bd4e374e066",
        },
        Vector {
            name: "string (embstr)",
            identical: true,
            build: &[
                &[b"SET", b"a"],
            ],
            payload: "00016111002844f80f633d3f08",
        },
        Vector {
            name: "string (embstr)",
            identical: true,
            build: &[
                &[b"SET", b"hello"],
            ],
            payload: "000568656c6c6f1100f4c8c8e2893f62b6",
        },
        Vector {
            name: "string (int)",
            identical: true,
            build: &[
                &[b"SET", b"0"],
            ],
            payload: "00c00011000ffab0ec145b41b4",
        },
        Vector {
            name: "string (int)",
            identical: true,
            build: &[
                &[b"SET", b"-1"],
            ],
            payload: "00c0ff11009b2969b06903df79",
        },
        Vector {
            name: "string (int)",
            identical: true,
            build: &[
                &[b"SET", b"127"],
            ],
            payload: "00c07f11009a0ffca5be5f87a8",
        },
        Vector {
            name: "string (int)",
            identical: true,
            build: &[
                &[b"SET", b"128"],
            ],
            payload: "00c1800011007cc0a421fcc409d9",
        },
        Vector {
            name: "string (int)",
            identical: true,
            build: &[
                &[b"SET", b"-129"],
            ],
            payload: "00c17fff110080da95bcb88bc63c",
        },
        Vector {
            name: "string (int)",
            identical: true,
            build: &[
                &[b"SET", b"32767"],
            ],
            payload: "00c1ff7f1100dee0204efbff9797",
        },
        Vector {
            name: "string (int)",
            identical: true,
            build: &[
                &[b"SET", b"32768"],
            ],
            payload: "00c2008000001100d262397939b6ebac",
        },
        Vector {
            name: "string (int)",
            identical: true,
            build: &[
                &[b"SET", b"-32769"],
            ],
            payload: "00c2ff7fffff110039595bd9eacdc78a",
        },
        Vector {
            name: "string (int)",
            identical: true,
            build: &[
                &[b"SET", b"2147483647"],
            ],
            payload: "00c2ffffff7f1100bbcef20a0c25ef1d",
        },
        Vector {
            name: "string (int)",
            identical: true,
            build: &[
                &[b"SET", b"2147483648"],
            ],
            payload: "000a323134373438333634381100700b3e37a0163452",
        },
        Vector {
            name: "string (int)",
            identical: true,
            build: &[
                &[b"SET", b"-2147483648"],
            ],
            payload: "00c200000080110050f590aadf5ec33b",
        },
        Vector {
            name: "string (int)",
            identical: true,
            build: &[
                &[b"SET", b"-2147483649"],
            ],
            payload: "000b2d32313437343833363439110055db20ede4f94030",
        },
        Vector {
            name: "string (int)",
            identical: true,
            build: &[
                &[b"SET", b"9223372036854775807"],
            ],
            payload: "0013393232333337323033363835343737353830371100addf69006de31d9e",
        },
        Vector {
            name: "string (embstr)",
            identical: true,
            build: &[
                &[b"SET", b"007"],
            ],
            payload: "00033030371100e5e2f5efa062f865",
        },
        Vector {
            name: "string (embstr)",
            identical: true,
            build: &[
                &[b"SET", b"+1"],
            ],
            payload: "00022b311100553ce743af91acd3",
        },
        Vector {
            name: "string (embstr)",
            identical: true,
            build: &[
                &[b"SET", b"-0"],
            ],
            payload: "00022d30110042fb084d3adb1270",
        },
        Vector {
            name: "string (embstr)",
            identical: true,
            build: &[
                &[b"SET", b"aaaaaaaaaaaaaaaaaaaa"],
            ],
            payload: "001461616161616161616161616161616161616161611100140e7ccaf71aee4d",
        },
        Vector {
            name: "string (embstr)",
            identical: true,
            build: &[
                &[b"SET", b"aaaaaaaaaaaaaaaaaaaaa"],
            ],
            payload: "00c30615016161e00a0011006ab6a4fceb4a7dd4",
        },
        Vector {
            name: "string (embstr)",
            identical: true,
            build: &[
                &[b"SET", b"aaaaaaaaaaaaaaaaaaaaaa"],
            ],
            payload: "00c30816016161e00a000061110019570fb4d73085f9",
        },
        Vector {
            name: "string (raw)",
            identical: true,
            build: &[
                &[b"SET", b"aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa"],
            ],
            payload: "00c3094040016161e03300016161110054df8186221786d0",
        },
        Vector {
            name: "string (embstr)",
            identical: true,
            build: &[
                &[b"SET", b"abcdefghijabcdefghijabcdefghij"],
            ],
            payload: "00c30f1e0a6162636465666768696a61e00a091100983e3e49b23a592b",
        },
        Vector {
            name: "string (raw)",
            identical: true,
            build: &[
                &[b"SET", b"abcdefghijklmnopqrstuvwxyzabcdefghijklmnopqrstuvwxyzabcdefghijklmnopqrstuvwxyzabcdefghijklmnopqrstuvwxyzabcdefghijklmnopqrstuvwxyzabcdefghijklmnopqrstuvwxyzabcdefghijklmnopqrstuvwxyzabcdefghijklmnopqrstuvwxyzabcdefghijklmnopqrstuvwxyzabcdefghijklmnopqrstuvwxyz"],
            ],
            payload: "00c32241041a6162636465666768696a6b6c6d6e6f707172737475767778797a61e0de1901797a11007319239ecd5b9530",
        },
        Vector {
            name: "string (raw)",
            identical: true,
            build: &[
                &[b"SET", b"the quick brown fox jumps over the lazy dog; the lazy dog sleeps; the quick fox jumps again and again"],
            ],
            payload: "00c3404e40651f74686520717569636b2062726f776e20666f78206a756d7073206f7665722074201e086c617a7920646f673be0040d0620736c6565707380148041e0013b08616761696e20616e64400901696e1100079332cd4dee310c",
        },
        Vector {
            name: "list of three (listpack)",
            identical: true,
            build: &[
                &[b"RPUSH", b"a", b"b", b"c"],
            ],
            payload: "12010210100000000300816102816202816302ff11005fa2ae9879381022",
        },
        Vector {
            name: "list of every listpack encoding (listpack)",
            identical: true,
            build: &[
                &[b"RPUSH", b"0", b"127", b"128", b"-1", b"-4096", b"4095", b"4096", b"-4097", b"32767", b"-32768", b"32768", b"8388607", b"-8388608", b"8388608", b"2147483647", b"-2147483648", b"2147483648", b"9223372036854775807", b"-9223372036854775808", b"1.0", b"01", b"+1", b"-0", b"", b"xxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxx", b"xxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxx", b"yyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyy"],
            ],
            payload: "120102c3408b41461c460100001b0000017f01c08002dfff02d00002cfff02f1001003f1ffef2003157f03f1008003f200800004f2ffff7f04f200008004f32004030005f3ff20100005200b03008005f440052003020009f420154000017f09401340000c800983312e300482303103822b2003062d30038001bf78e035000240e040e0354005787842e04679e03c000148ff1100e77dce7d7386a269",
        },
        Vector {
            name: "list that compresses (listpack)",
            identical: true,
            build: &[
                &[b"RPUSH", b"a", b"a", b"a", b"a", b"a", b"a", b"a", b"a", b"a", b"a", b"a", b"a", b"a", b"a", b"a", b"a", b"a", b"a", b"a", b"a", b"a", b"a", b"a", b"a", b"a", b"a", b"a", b"a", b"a", b"a", b"a", b"a", b"a", b"a", b"a", b"a", b"a", b"a", b"a", b"a"],
            ],
            payload: "120102c310407f087f0000002800816102e06b020102ff11005a10b6a9f50038a5",
        },
        Vector {
            name: "list pushed at both ends (listpack)",
            identical: true,
            build: &[
                &[b"RPUSH", b"b", b"c"],
                &[b"LPUSH", b"a"],
            ],
            payload: "12010210100000000300816102816202816302ff11005fa2ae9879381022",
        },
        Vector {
            name: "intset of 16 bits (intset)",
            identical: true,
            build: &[
                &[b"SADD", b"3", b"1", b"2", b"-32768", b"32767"],
            ],
            payload: "0b1202000000050000000080010002000300ff7f1100ea7c0ae02a532942",
        },
        Vector {
            name: "intset of 32 bits (intset)",
            identical: true,
            build: &[
                &[b"SADD", b"1", b"70000", b"-3"],
            ],
            payload: "0b140400000003000000fdffffff01000000701101001100ec375a494329c46b",
        },
        Vector {
            name: "intset of 64 bits (intset)",
            identical: true,
            build: &[
                &[b"SADD", b"1", b"9999999999", b"-9223372036854775808"],
            ],
            payload: "0bc317200408000000032003a000018001a00804ffe30b5402200b11003a8b8c4b52f67529",
        },
        Vector {
            name: "listpack set (listpack)",
            identical: true,
            build: &[
                &[b"SADD", b"a", b"b", b"c"],
            ],
            payload: "1410100000000300816102816202816302ff11009350fe80da9c3202",
        },
        Vector {
            name: "listpack set with integers (listpack)",
            identical: true,
            build: &[
                &[b"SADD", b"a", b"1", b"b", b"-70000"],
            ],
            payload: "14141400000004008161020101816202f290eefe04ff1100a7903f3035900d4c",
        },
        Vector {
            name: "table set (hashtable)",
            identical: false,
            build: &[
                &[b"SADD", b"xxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxx", b"b", b"12"],
            ],
            payload: "0203c00cc3094041017878e0340001787801621100aea9642fdb4dc547",
        },
        Vector {
            name: "table set of one (hashtable)",
            identical: true,
            build: &[
                &[b"SADD", b"xxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxx"],
            ],
            payload: "0201c3094041017878e03400017878110098be71110a54ed39",
        },
        Vector {
            name: "hash of one field (listpack)",
            identical: true,
            build: &[
                &[b"HSET", b"field", b"value"],
            ],
            payload: "1015150000000200856669656c64068576616c756506ff110066fbf3588ab28c0d",
        },
        Vector {
            name: "hash of one long field (hashtable)",
            identical: true,
            build: &[
                &[b"HSET", b"f", b"xxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxx"],
            ],
            payload: "04010166c3094041017878e03400017878110066bcc693f72d1ea4",
        },
        Vector {
            name: "listpack hash (listpack)",
            identical: false,
            build: &[
                &[b"HSET", b"f1", b"v1", b"f2", b"2", b"f3", b"-300"],
            ],
            payload: "101c1c0000000600826631038276310382663203020182663303ded402ff1100d471a291a70ba20d",
        },
        Vector {
            name: "table hash (hashtable)",
            identical: false,
            build: &[
                &[b"HSET", b"f1", b"v1", b"f2", b"2", b"f3", b"xxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxx"],
            ],
            payload: "0403026633c3094041017878e03400017878026632c00202663102763111006a523933158b61f4",
        },
        Vector {
            name: "listpack sorted set (listpack)",
            identical: true,
            build: &[
                &[b"ZADD", b"1", b"a", b"2.5", b"b", b"-3", b"c"],
            ],
            payload: "111a1a0000000600816302dffd02816102010181620283322e3504ff110031300d2545f99e7e",
        },
        Vector {
            name: "listpack sorted set of many scores (listpack)",
            identical: true,
            build: &[
                &[b"ZADD", b"inf", b"a", b"-inf", b"b", b"1e20", b"c", b"0.1", b"d", b"3.0000000000000004", b"e", b"4503599627370496", b"f", b"4503599627370495", b"g", b"-4503599627370496", b"h", b"1e-5", b"i", b"1e21", b"j", b"123456789.125", b"k", b"9007199254740993", b"l", b"1e17", b"m", b"1.5e300", b"n", b"-1.25", b"o", b"100", b"p", b"9223372036854775807", b"q", b"4611686018427387904", b"r", b"1e19", b"s", b"0", b"t", b"1e-7", b"u"],
            ],
            payload: "11c340e3410313030100002a00816202842d696e6605816802f40060001ff0ff09816f02852d312e32350681740200018175028431652d37058169028730012e3020000e310881640283302e310481650292336013e002001d34138170026401816b028d3132333435363738392e3132350e816702f4ff6000040f00098166c0730010200c006cc00c0020200c006d400c088a5d78456301098172400c6000154009817102933932323333373230333638353437373620780c148173028531652b3139068163600904323006816a8009123106816e0288312e35652b333030098161028320f20104ff1100675701a68665f96f",
        },
        Vector {
            name: "sorted set with a long member (btree)",
            identical: true,
            build: &[
                &[b"ZADD", b"1", b"xxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxx", b"2", b"b"],
            ],
            payload: "050201620000000000000040c3094041017878e03400017878000000000000f03f1100d3ad0a6bf8e58431",
        },
        Vector {
            name: "sorted set with binary scores (btree)",
            identical: true,
            build: &[
                &[b"ZADD", b"1.5", b"xxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxx", b"-inf", b"b", b"inf", b"c", b"2", b"a2", b"2", b"a1", b"0.1", b"d"],
            ],
            payload: "05060163000000000000f07f02613200000000000000400261310000000000000040c3094041017878e03400017878000000000000f83f01649a9999999999b93f0162000000000000f0ff11002f83f90a602b960d",
        },
        Vector {
            name: "set with a member expiry (listpackex)",
            identical: true,
            build: &[
                &[b"SADD", b"a"],
                &[b"SPEXPIREAT", b"1999999999000", b"MEMBERS", b"1", b"a"],
            ],
            payload: "22181c4aa9d101000014140000000200816102f4181c4aa9d101000009ff1100818826484725d0a8",
        },
        Vector {
            name: "set whose member expiry was taken away (listpackex)",
            identical: true,
            build: &[
                &[b"SADD", b"a"],
                &[b"SPEXPIREAT", b"1999999999000", b"MEMBERS", b"1", b"a"],
                &[b"SPERSIST", b"MEMBERS", b"1", b"a"],
            ],
            payload: "2200000000000000000c0c00000002008161020001ff110024973be8f488793e",
        },
        Vector {
            name: "set with member expiries, soonest first (listpackex)",
            identical: true,
            build: &[
                &[b"SADD", b"none", b"late", b"soon"],
                &[b"SPEXPIREAT", b"1999999999002", b"MEMBERS", b"1", b"late"],
                &[b"SPEXPIREAT", b"1999999999001", b"MEMBERS", b"1", b"soon"],
            ],
            payload: "22191c4aa9d10100002f2f000000060084736f6f6e05f4191c4aa9d101000009846c61746505f41a1c4aa9d101000009846e6f6e65050001ff110051cc2c5c31a19908",
        },
        Vector {
            name: "set of integers with a member expiry (listpackex)",
            identical: true,
            build: &[
                &[b"SADD", b"5", b"-7", b"300"],
                &[b"SPEXPIREAT", b"1999999999000", b"MEMBERS", b"1", b"-7"],
            ],
            payload: "22181c4aa9d10100001d1d0000000600dff902f4181c4aa9d10100000905010001c12c020001ff11006aa53cc97692d958",
        },
        Vector {
            name: "set with a long member and its expiry (hashtable)",
            identical: true,
            build: &[
                &[b"SADD", b"xxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxx"],
                &[b"SPEXPIREAT", b"1999999999000", b"MEMBERS", b"1", b"xxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxx"],
            ],
            payload: "23181c4aa9d10100000101c3094046017878e039000178781100b4e3dfcb3488809a",
        },
    ];

    fn hex(text: &str) -> Vec<u8> {
        (0..text.len()).step_by(2).map(|at| u8::from_str_radix(&text[at..at + 2], 16).unwrap()).collect()
    }

    fn raw_at(e: &Engine, now: u64, args: &[&[u8]]) -> Resp {
        let args: Vec<Bytes> = args.iter().map(|arg| Bytes::copy_from_slice(arg)).collect();
        e.execute_at(&args, now)
    }

    fn raw(e: &Engine, args: &[&[u8]]) -> Resp {
        raw_at(e, NOW, args)
    }

    fn build(e: &Engine, key: &[u8], vector: &Vector) {
        for command in vector.build {
            let mut args = vec![command[0], key];
            args.extend_from_slice(&command[1..]);
            assert!(!matches!(raw(e, &args), Resp::Error(_)), "{}", vector.name);
        }
    }

    /// The value under `key` as commands show it, whatever order it is held in.
    fn contents(e: &Engine, key: &[u8]) -> String {
        let kind = match raw(e, &[b"TYPE", key]) {
            Resp::Simple(kind) => String::from_utf8(kind.to_vec()).unwrap(),
            other => panic!("unexpected {other:?}"),
        };
        let sorted = |reply: Resp, width: usize| match reply {
            Resp::Array(items) => {
                let mut rows: Vec<Vec<Resp>> = items.chunks(width).map(<[Resp]>::to_vec).collect();
                rows.sort_by_key(|row| row.iter().map(Resp::to_bytes).collect::<Vec<_>>());
                format!("{rows:?}")
            }
            other => panic!("unexpected {other:?}"),
        };
        // A set's members, sorted, and behind them the time each expires
        // at if any of them does.
        let timed = |reply: Resp| {
            let Resp::Array(mut members) = reply.clone() else { panic!("unexpected {reply:?}") };
            members.sort_by_key(Resp::to_bytes);
            let names: Vec<Bytes> = members
                .iter()
                .map(|member| match member {
                    Resp::Bulk(name) => name.clone(),
                    other => panic!("unexpected {other:?}"),
                })
                .collect();
            let count = names.len().to_string();
            let mut args: Vec<&[u8]> = vec![b"SPEXPIRETIME", key, b"MEMBERS", count.as_bytes()];
            args.extend(names.iter().map(|name| &name[..]));
            let times = if names.is_empty() { Resp::Array(Vec::new()) } else { raw(e, &args) };
            let plain = matches!(&times, Resp::Array(times) if times.iter().all(|time| *time == Resp::Integer(-1)));
            if plain { sorted(reply, 1) } else { format!("{} expiring at {times:?}", sorted(reply, 1)) }
        };
        let value = match kind.as_str() {
            "none" => String::new(),
            "string" => format!("{:?}", raw(e, &[b"GET", key])),
            "list" => format!("{:?}", raw(e, &[b"LRANGE", key, b"0", b"-1"])),
            "set" => timed(raw(e, &[b"SMEMBERS", key])),
            "hash" => sorted(raw(e, &[b"HGETALL", key]), 2),
            "zset" => format!("{:?}", raw(e, &[b"ZRANGE", key, b"0", b"-1", b"WITHSCORES"])),
            "stream" => format!("{:?}", raw(e, &[b"XINFO", b"STREAM", key, b"FULL"])),
            "array" => format!("{:?}", raw(e, &[b"ARGETRANGE", key, b"0", b"-1"])),
            "vectorset" => {
                let mut proj_input = 0i64;
                let info = match raw(e, &[b"VINFO", key]) {
                    Resp::Array(items) | Resp::Map(items) => {
                        let mut kept = Vec::new();
                        for pair in items.chunks(2) {
                            if pair[0] == Resp::Simple(Bytes::from_static(b"projection-input-dim")) {
                                if let Resp::Integer(n) = pair[1] {
                                    proj_input = n;
                                }
                            }
                            if pair[0] != Resp::Simple(Bytes::from_static(b"vset-uid")) {
                                kept.extend_from_slice(pair);
                            }
                        }
                        kept
                    }
                    other => panic!("unexpected {other:?}"),
                };
                let Resp::Array(names) = raw(e, &[b"VRANGE", key, b"-", b"+"]) else {
                    panic!("expected VRANGE array");
                };
                let mut details = Vec::with_capacity(names.len());
                for item in &names {
                    let Resp::Bulk(name) = item else { panic!("expected bulk name") };
                    details.push((
                        name.clone(),
                        raw(e, &[b"VEMB", key, name, b"RAW"]),
                        raw(e, &[b"VGETATTR", key, name]),
                        raw(e, &[b"VLINKS", key, name, b"WITHSCORES"]),
                    ));
                }
                let count_str = names.len().max(1).to_string();
                let scan = names.first().map(|first| {
                    let Resp::Bulk(name) = first else { panic!("expected bulk name") };
                    sorted(
                        raw(e, &[b"VSIM", key, b"ELE", name, b"WITHSCORES", b"WITHATTRIBS", b"TRUTH", b"COUNT", count_str.as_bytes()]),
                        3,
                    )
                });
                let projected = (1..=64).contains(&proj_input).then(|| {
                    let n_str = proj_input.to_string();
                    let vals: Vec<String> = (1..=proj_input).map(|i| i.to_string()).collect();
                    let mut args: Vec<&[u8]> = vec![b"VSIM", key, b"VALUES", n_str.as_bytes()];
                    args.extend(vals.iter().map(String::as_bytes));
                    args.extend([&b"WITHSCORES"[..], b"TRUTH", b"COUNT", count_str.as_bytes()]);
                    sorted(raw(e, &args), 2)
                });
                format!("{info:?} {details:?} {scan:?} {projected:?}")
            }
            other => panic!("unexpected type {other}"),
        };
        format!("{kind} {value}")
    }

    fn dump_of(e: &Engine, key: &[u8]) -> Vec<u8> {
        match raw(e, &[b"DUMP", key]) {
            Resp::Bulk(payload) => payload.to_vec(),
            other => panic!("unexpected {other:?}"),
        }
    }

    /// `body` with a current footer.
    fn sealed(body: &[u8]) -> Vec<u8> {
        seal(body.to_vec())
    }

    /// `body` with a footer of the given version.
    fn sealed_as(body: &[u8], version: u16) -> Vec<u8> {
        let mut payload = body.to_vec();
        payload.extend_from_slice(&version.to_le_bytes());
        let crc = crc64(&payload);
        payload.extend_from_slice(&crc.to_le_bytes());
        payload
    }

    fn bad_data(reply: &Resp) -> bool {
        *reply == Resp::error(BAD_DATA)
    }

    /// RESTORE `body` (sealed) as the key `k` of a fresh engine: the reply,
    /// and what the key then holds.
    fn restored(body: &[u8]) -> (Resp, String) {
        let e = engine();
        let reply = raw(&e, &[b"RESTORE", b"k", b"0", &sealed(body)]);
        (reply, contents(&e, b"k"))
    }

    #[test]
    fn crc64_is_the_jones_checksum_redis_uses() {
        assert_eq!(crc64(b"123456789"), 0xe9c6_d914_c4b8_d9ca);
        assert_eq!(crc64(b""), 0);
        // DUMP of the string "hello" on the reference.
        let payload = hex("000568656c6c6f1100f4c8c8e2893f62b6");
        assert!(verify(&payload));
        assert_eq!(sealed(&payload[..payload.len() - FOOTER_LEN]), payload);
        let mut wrong = payload.clone();
        wrong[3] ^= 1;
        assert!(!verify(&wrong));
        assert!(!verify(&payload[..9]));
        assert!(!verify(b""));
        // Ten zero bytes are a payload: version 0, and the checksum of two
        // zero bytes is zero.
        assert!(verify(&[0; 10]));
    }

    #[test]
    fn lzf_compresses_exactly_as_redis_does() {
        // The compressed bytes inside the reference's DUMPs of these.
        for (input, expected) in [
            (b"a".repeat(21), "016161e00a00"),
            (b"a".repeat(22), "016161e00a000061"),
            (b"a".repeat(24), "016161e00b00016161"),
            (b"a".repeat(64), "016161e03300016161"),
            (b"abcdefghij".repeat(3), "0a6162636465666768696a61e00a09"),
            (b"abcdefghijklmnopqrstuvwxyz".repeat(10), "1a6162636465666768696a6b6c6d6e6f707172737475767778797a61e0de1901797a"),
        ] {
            let compressed = lzf_compress(&input, input.len() - 4).unwrap();
            assert_eq!(compressed, hex(expected), "{}", input.len());
            assert_eq!(lzf_decompress(&compressed, input.len()), Ok(input));
        }
        // What does not shrink by 4 bytes is not compressed.
        assert_eq!(lzf_compress(b"kemubcrdlsbqgbcnnchcx", 17), None);
        assert_eq!(lzf_compress(b"mbhbrejnerdsxabcdabcd", 17), None);
        assert_eq!(lzf_compress(b"abcd", 4), None);
        assert_eq!(lzf_compress(b"", 4), None);
        // liblzf wants room for three bytes more than it ends up writing.
        assert_eq!(lzf_compress(&b"a".repeat(21), 9), None);
        assert!(lzf_compress(&b"a".repeat(21), 10).is_some());
    }

    /// A deterministic stream of bytes that compresses somewhat.
    fn noise(seed: u64, len: usize, alphabet: u8) -> Vec<u8> {
        let mut state = seed | 1;
        (0..len)
            .map(|_| {
                state ^= state << 13;
                state ^= state >> 7;
                state ^= state << 17;
                b'a' + (state % u64::from(alphabet)) as u8
            })
            .collect()
    }

    #[test]
    fn lzf_round_trips() {
        for (seed, len) in [5usize, 21, 22, 33, 64, 100, 263, 264, 265, 300, 1_000, 8_191, 8_192, 8_193, 70_000]
            .into_iter()
            .enumerate()
        {
            for alphabet in [1, 2, 3, 5, 26] {
                let mut input = noise(seed as u64 * 31 + u64::from(alphabet), len, alphabet);
                // Long repeats, near and too far back to reach.
                let copy = input[..len / 3].to_vec();
                input.extend_from_slice(&copy);
                if let Some(compressed) = lzf_compress(&input, input.len() - 4) {
                    assert!(compressed.len() <= input.len() - 4);
                    assert_eq!(lzf_decompress(&compressed, input.len()), Ok(input), "{len} {alphabet}");
                }
            }
        }
    }

    #[test]
    fn lzf_decompress_refuses_malformed_input() {
        let good = hex("016161e00a00");
        assert_eq!(lzf_decompress(&good, 21), Ok(b"a".repeat(21)));
        // The wrong length, either way.
        assert_eq!(lzf_decompress(&good, 20), Err(Malformed));
        assert_eq!(lzf_decompress(&good, 22), Err(Malformed));
        assert_eq!(lzf_decompress(&good, usize::MAX), Err(Malformed));
        assert_eq!(lzf_decompress(b"", 1), Err(Malformed));
        // Cut anywhere.
        for len in 0..good.len() {
            assert_eq!(lzf_decompress(&good[..len], 21), Err(Malformed), "{len}");
        }
        // A reference to before the start, and literals that are not there.
        assert_eq!(lzf_decompress(&hex("0061200100"), 4), Err(Malformed));
        assert_eq!(lzf_decompress(&hex("2000"), 2), Err(Malformed));
        assert_eq!(lzf_decompress(&hex("05616161"), 6), Err(Malformed));
        // A reference that overlaps what it writes repeats it.
        assert_eq!(lzf_decompress(&hex("016162e00101"), 12), Ok(b"abababababab".to_vec()));
    }

    #[test]
    fn restore_reads_what_redis_dumps() {
        for vector in VECTORS {
            let e = engine();
            build(&e, b"built", vector);
            let payload = hex(vector.payload);
            assert_eq!(raw(&e, &[b"RESTORE", b"restored", b"0", &payload]), Resp::ok(), "{}", vector.name);
            assert_eq!(contents(&e, b"restored"), contents(&e, b"built"), "{}", vector.name);
            assert_eq!(raw(&e, &[b"PTTL", b"restored"]), Resp::Integer(-1));
        }
    }

    #[test]
    fn dump_writes_what_redis_writes() {
        for vector in VECTORS {
            let e = engine();
            build(&e, b"built", vector);
            let payload = dump_of(&e, b"built");
            let reference = hex(vector.payload);
            // The same encoding in any case.
            assert_eq!(payload[0], reference[0], "{}", vector.name);
            assert_eq!(payload.len(), reference.len(), "{}", vector.name);
            if vector.identical {
                assert_eq!(payload, reference, "{}", vector.name);
            }
            // And it reads back as the same value, also from a second dump.
            assert_eq!(raw(&e, &[b"RESTORE", b"copy", b"0", &payload]), Resp::ok(), "{}", vector.name);
            assert_eq!(contents(&e, b"copy"), contents(&e, b"built"), "{}", vector.name);
            let again = dump_of(&e, b"copy");
            assert_eq!(raw(&e, &[b"RESTORE", b"copy2", b"0", &again]), Resp::ok(), "{}", vector.name);
            assert_eq!(contents(&e, b"copy2"), contents(&e, b"built"), "{}", vector.name);
        }
    }

    #[test]
    fn dump_of_a_missing_key_and_arity() {
        let e = engine();
        assert_eq!(run(&e, "DUMP missing"), Resp::Null);
        let arity = "ERR wrong number of arguments for 'dump' command";
        assert!(is_error(&run(&e, "DUMP"), arity));
        assert!(is_error(&run(&e, "DUMP a b"), arity));
        // The expiry is not part of the payload.
        run(&e, "SET s hello PX 100000");
        assert_eq!(dump_of(&e, b"s"), hex("000568656c6c6f1100f4c8c8e2893f62b6"));
        run_at(&e, NOW + 200_000, "GET s");
        assert_eq!(run_at(&e, NOW + 200_000, "DUMP s"), Resp::Null);
    }

    /// The sizes of a list's quicklist nodes: `Ok(bytes)` for a listpack of
    /// that size, `Err(len)` for a plain node.
    fn layout(sizes: &[usize]) -> Vec<(Result<usize, usize>, usize)> {
        let list: VecDeque<Bytes> = sizes.iter().map(|&size| Bytes::from(vec![b'x'; size])).collect();
        list_nodes(&list)
            .into_iter()
            .map(|node| match node {
                Node::Packed(pack) => (Ok(pack.len()), pack.count),
                Node::Plain(element) => (Err(element.len()), 1),
            })
            .collect()
    }

    /// Node layouts read out of the reference's dumps of lists pushed at the
    /// tail one element at a time.
    #[test]
    fn lists_are_cut_into_nodes_where_tail_pushes_cut_them() {
        assert_eq!(layout(&[1, 1, 1]), [(Ok(16), 3)]);
        // One listpack up to 8192 bytes, then one node, then a plain node.
        assert_eq!(layout(&[8185]), [(Ok(8199), 1)]);
        assert_eq!(layout(&[8186]), [(Ok(8200), 1)]);
        assert_eq!(layout(&[8192]), [(Ok(8206), 1)]);
        assert_eq!(layout(&[8193]), [(Err(8193), 1)]);
        assert_eq!(layout(&[4090, 4091]), [(Ok(8196), 2)]);
        assert_eq!(layout(&[4090, 4092]), [(Ok(4101), 1), (Ok(4103), 1)]);
        assert_eq!(layout(&[4090, 4096]), [(Ok(4101), 1), (Ok(4110), 1)]);
        assert_eq!(layout(&[9000, 1, 1]), [(Err(9000), 1), (Ok(13), 2)]);
        assert_eq!(layout(&[1, 9000]), [(Ok(10), 1), (Err(9000), 1)]);
        assert_eq!(layout(&[1, 8190, 1]), [(Ok(10), 1), (Ok(8204), 1), (Ok(10), 1)]);
        assert_eq!(layout(&[1, 8100, 1]), [(Ok(8120), 3)]);
        // The first node is filled as a listpack is, the rest by Redis's
        // estimate, which leaves a little room.
        assert_eq!(
            layout(&[9; 3000]),
            [(Ok(8191), 744), (Ok(8180), 743), (Ok(8180), 743), (Ok(8180), 743), (Ok(304), 27)]
        );
        assert_eq!(layout(&[102; 200]), [(Ok(8092), 77), (Ok(8092), 77), (Ok(4837), 46)]);
        assert_eq!(layout(&[102; 79]), [(Ok(8092), 77), (Ok(217), 2)]);
    }

    /// Values past every limit of the compact encodings go out in the large
    /// ones and come back whole.
    #[test]
    fn large_values_round_trip() {
        let e = engine();
        let numbered = |prefix: &str, count: usize| -> Vec<String> {
            (0..count).map(|i| format!("{prefix}{i}")).collect()
        };
        let fill = |command: &str, key: &str, items: &[String]| {
            for chunk in items.chunks(200) {
                run(&e, &format!("{command} {key} {}", chunk.join(" ")));
            }
        };
        fill("RPUSH", "list", &numbered("element-", 3000));
        fill("RPUSH", "numbers", &numbered("", 5000));
        fill("SADD", "intset", &numbered("", 512));
        fill("SADD", "inttable", &numbered("", 513));
        fill("SADD", "packset", &numbered("m", 128));
        fill("SADD", "tableset", &numbered("m", 129));
        let pairs = |count: usize| -> Vec<String> { (0..count).map(|i| format!("f{i} {i}")).collect() };
        fill("HSET", "packhash", &pairs(512));
        fill("HSET", "tablehash", &pairs(513));
        let scored = |count: usize| -> Vec<String> { (0..count).map(|i| format!("{i}.5 m{i}")).collect() };
        fill("ZADD", "packzset", &scored(128));
        fill("ZADD", "tablezset", &scored(129));
        for (key, kind) in [
            ("list", TYPE_LIST_QUICKLIST_2),
            ("numbers", TYPE_LIST_QUICKLIST_2),
            ("intset", TYPE_SET_INTSET),
            ("inttable", TYPE_SET),
            ("packset", TYPE_SET_LISTPACK),
            ("tableset", TYPE_SET),
            ("packhash", TYPE_HASH_LISTPACK),
            ("tablehash", TYPE_HASH),
            ("packzset", TYPE_ZSET_LISTPACK),
            ("tablezset", TYPE_ZSET_2),
        ] {
            let payload = dump_of(&e, key.as_bytes());
            assert_eq!(payload[0], kind, "{key}");
            let copy = format!("{key}-copy");
            assert_eq!(raw(&e, &[b"RESTORE", copy.as_bytes(), b"0", &payload]), Resp::ok(), "{key}");
            assert_eq!(contents(&e, copy.as_bytes()), contents(&e, key.as_bytes()), "{key}");
            // Lists and sorted sets are in a fixed order, so a copy dumps the same.
            if matches!(kind, TYPE_LIST_QUICKLIST_2 | TYPE_ZSET_LISTPACK | TYPE_ZSET_2 | TYPE_SET_INTSET) {
                assert_eq!(dump_of(&e, copy.as_bytes()), payload, "{key}");
            }
        }
        // A sorted set with binary scores is written from the highest down.
        run(&e, "ZADD z 1 a 2 b");
        raw(&e, &[b"ZADD", b"z", b"3", &[b'x'; 65]]);
        let payload = dump_of(&e, b"z");
        assert_eq!(&payload[..3], [TYPE_ZSET_2, 3, 0xc3]);
        let body = &payload[..payload.len() - FOOTER_LEN];
        assert!(body.ends_with(&hex("0161000000000000f03f")));
    }

    #[test]
    fn restore_options_and_their_errors() {
        let e = engine();
        let hello = sealed(b"\x00\x05hello");
        let arity = "ERR wrong number of arguments for 'restore' command";
        assert!(is_error(&run(&e, "RESTORE"), arity));
        assert!(is_error(&run(&e, "RESTORE k"), arity));
        assert!(is_error(&run(&e, "RESTORE k 0"), arity));
        let with = |options: &[&[u8]]| {
            let mut args: Vec<&[u8]> = vec![b"RESTORE", b"k", b"0", &hello];
            args.extend_from_slice(options);
            raw(&e, &args)
        };
        assert_eq!(with(&[]), Resp::ok());
        assert_eq!(run(&e, "GET k"), bulk("hello"));
        assert_eq!(with(&[]), Resp::error(BUSY_KEY));
        for options in [
            &[&b"REPLACE"[..]][..],
            &[b"replace", b"REPLACE"],
            &[b"REPLACE", b"ABSTTL", b"absttl"],
            &[b"REPLACE\0x"],
            &[b"REPLACE", b"IDLETIME", b"5"],
            &[b"REPLACE", b"IDLETIME", b"5", b"idletime", b"7"],
            &[b"REPLACE", b"IDLETIME", b"9223372036854775807"],
            &[b"REPLACE", b"FREQ", b"0"],
            &[b"REPLACE", b"FREQ", b"255", b"freq", b"7"],
        ] {
            assert_eq!(with(options), Resp::ok(), "{options:?}");
        }
        // The options are checked first, even when the key is in the way.
        for options in [
            &[&b"BOGUS"[..]][..],
            &[b"REPLACE", b"BOGUS"],
            &[b"IDLETIME"],
            &[b"FREQ"],
            &[b"IDLETIME", b"5", b"FREQ", b"7"],
            &[b"FREQ", b"5", b"IDLETIME", b"7"],
            &[b"REPLACE", b"FREQ", b"5", b"IDLETIME", b"x"],
        ] {
            assert!(is_error(&with(options), "ERR syntax error"), "{options:?}");
        }
        for options in [&[&b"IDLETIME"[..], b"x"][..], &[b"FREQ", b"x"], &[b"IDLETIME", b"99999999999999999999"]] {
            assert!(is_error(&with(options), NOT_INTEGER), "{options:?}");
        }
        assert!(is_error(&with(&[b"IDLETIME", b"-1"]), "ERR Invalid IDLETIME value, must be >= 0"));
        for frequency in [&b"256"[..], b"-1", b"300"] {
            let message = "ERR Invalid FREQ value, must be >= 0 and <= 255";
            assert!(is_error(&with(&[b"FREQ", frequency]), message));
        }
        assert_eq!(run(&e, "GET k"), bulk("hello"));
    }

    /// Redis's order: options, BUSYKEY, the TTL, the checksum, a TTL too far
    /// off, the contents.
    #[test]
    fn restore_errors_come_in_order() {
        let e = engine();
        run(&e, "SET busy v");
        let garbage: &[u8] = b"garbagegarbage";
        let bad_data = sealed(b"\x02\x05");
        let hello = sealed(b"\x00\x05hello");
        let max = b"9223372036854775807";
        for (args, error) in [
            (&[&b"busy"[..], b"x", garbage, b"BOGUS"][..], "ERR syntax error"),
            (&[b"busy", b"x", garbage], BUSY_KEY),
            (&[b"busy", b"-1", garbage], BUSY_KEY),
            (&[b"busy", max, &hello], BUSY_KEY),
            (&[b"busy", b"x", garbage, b"REPLACE"], NOT_INTEGER),
            (&[b"busy", b"-1", garbage, b"REPLACE"], "ERR Invalid TTL value, must be >= 0"),
            (&[b"busy", b"-1", &hello, b"REPLACE", b"ABSTTL"], "ERR Invalid TTL value, must be >= 0"),
            (&[b"busy", b"0", garbage, b"REPLACE"], BAD_PAYLOAD),
            (&[b"busy", max, garbage, b"REPLACE"], BAD_PAYLOAD),
            (&[b"busy", max, &bad_data, b"REPLACE"], "ERR invalid expire time in 'restore' command"),
            (&[b"busy", max, &hello, b"REPLACE"], "ERR invalid expire time in 'restore' command"),
            (&[b"busy", b"1", &bad_data, b"REPLACE", b"ABSTTL"], BAD_DATA),
            (&[b"busy", b"0", &bad_data, b"REPLACE"], BAD_DATA),
            (&[b"new", b"x", garbage], NOT_INTEGER),
            (&[b"new", b"1.5", &hello], NOT_INTEGER),
            (&[b"new", b"99999999999999999999", &hello], NOT_INTEGER),
            (&[b"new", b"-1", garbage], "ERR Invalid TTL value, must be >= 0"),
            (&[b"new", b"0", garbage], BAD_PAYLOAD),
            (&[b"new", b"0", b""], BAD_PAYLOAD),
            (&[b"new", b"0", &[0; 9]], BAD_PAYLOAD),
            (&[b"new", b"1", garbage, b"ABSTTL"], BAD_PAYLOAD),
            (&[b"new", b"9223372036854775806", &hello], "ERR invalid expire time in 'restore' command"),
            (&[b"new", b"0", &bad_data], BAD_DATA),
        ] {
            let mut command: Vec<&[u8]> = vec![b"RESTORE"];
            command.extend_from_slice(args);
            assert_eq!(raw(&e, &command), Resp::error(error), "{args:?}");
        }
        // Nothing was touched.
        assert_eq!(run(&e, "GET busy"), bulk("v"));
        assert_eq!(run(&e, "EXISTS new"), Resp::Integer(0));
    }

    #[test]
    fn restore_versions_and_checksums() {
        let e = engine();
        let body = b"\x00\x05hello";
        for version in [0, 1, 6, 9, 12, 16, 17] {
            raw(&e, &[b"DEL", b"k"]);
            assert_eq!(raw(&e, &[b"RESTORE", b"k", b"0", &sealed_as(body, version)]), Resp::ok());
        }
        for version in [18, 255, 256, 65535] {
            let reply = raw(&e, &[b"RESTORE", b"new", b"0", &sealed_as(body, version)]);
            assert_eq!(reply, Resp::error(BAD_PAYLOAD), "{version}");
        }
        // Any one bit of the payload flipped is caught.
        let payload = sealed(body);
        for at in 0..payload.len() {
            let mut wrong = payload.clone();
            wrong[at] ^= 0x10;
            let reply = raw(&e, &[b"RESTORE", b"new", b"0", &wrong]);
            assert_eq!(reply, Resp::error(BAD_PAYLOAD), "{at}");
        }
        assert_eq!(run(&e, "EXISTS new"), Resp::Integer(0));
    }

    #[test]
    fn restore_ttl() {
        let e = engine();
        let hello = sealed(b"\x00\x05hello");
        let restore = |key: &str, ttl: u64, options: &[&[u8]]| {
            let ttl = ttl.to_string();
            let mut args: Vec<&[u8]> = vec![b"RESTORE", key.as_bytes(), ttl.as_bytes(), &hello];
            args.extend_from_slice(options);
            raw(&e, &args)
        };
        assert_eq!(restore("rel", 5_000, &[]), Resp::ok());
        assert_eq!(run(&e, "PEXPIRETIME rel"), Resp::Integer((NOW + 5_000) as i64));
        assert_eq!(run_at(&e, NOW + 5_000, "GET rel"), Resp::Null);
        assert_eq!(restore("abs", NOW + 7_000, &[b"ABSTTL"]), Resp::ok());
        assert_eq!(run(&e, "PEXPIRETIME abs"), Resp::Integer((NOW + 7_000) as i64));
        // 0 is "never", with ABSTTL too.
        assert_eq!(restore("never", 0, &[b"ABSTTL"]), Resp::ok());
        assert_eq!(run(&e, "PTTL never"), Resp::Integer(-1));
        // A deadline already reached creates nothing...
        assert_eq!(restore("past", 1, &[b"ABSTTL"]), Resp::ok());
        assert_eq!(restore("past", NOW, &[b"ABSTTL"]), Resp::ok());
        assert_eq!(run(&e, "EXISTS past"), Resp::Integer(0));
        // ...is still refused over a key without REPLACE, and with it
        // deletes the key.
        assert_eq!(restore("never", 1, &[b"ABSTTL"]), Resp::error(BUSY_KEY));
        assert_eq!(run(&e, "EXISTS never"), Resp::Integer(1));
        assert_eq!(restore("never", 1, &[b"ABSTTL", b"REPLACE"]), Resp::ok());
        assert_eq!(run(&e, "EXISTS never"), Resp::Integer(0));
        // The furthest deadlines there are.
        let max = i64::MAX as u64;
        assert_eq!(restore("far", max, &[b"ABSTTL"]), Resp::ok());
        assert_eq!(run(&e, "PEXPIRETIME far"), Resp::Integer(i64::MAX));
        assert_eq!(restore("far2", max - NOW, &[]), Resp::ok());
        assert_eq!(run(&e, "PEXPIRETIME far2"), Resp::Integer(i64::MAX));
        assert!(is_error(&restore("far3", max - NOW + 1, &[]), "ERR invalid expire time"));
        // REPLACE takes the old value's type and expiry away.
        run(&e, "RPUSH l a");
        run(&e, "PEXPIRE l 100000");
        assert_eq!(restore("l", 0, &[b"REPLACE"]), Resp::ok());
        assert_eq!(run(&e, "TYPE l"), Resp::simple("string"));
        assert_eq!(run(&e, "PTTL l"), Resp::Integer(-1));
        // A key that has expired is not in the way.
        run(&e, "SET gone v PX 10");
        let hello_args: [&[u8]; 4] = [b"RESTORE", b"gone", b"0", &hello];
        assert_eq!(raw_at(&e, NOW + 10, &hello_args), Resp::ok());
        // The empty key is a key.
        assert_eq!(restore("", 0, &[]), Resp::ok());
        assert_eq!(raw(&e, &[b"GET", b""]), bulk("hello"));
    }

    /// The decoder reads from the whole payload, footer included, and stops
    /// when the value is complete, as Redis's does.
    #[test]
    fn restore_reads_into_the_footer_and_ignores_what_follows() {
        let e = engine();
        // A string cut short by two bytes takes them from the version.
        let payload = sealed(b"\x00\x05hel");
        assert_eq!(raw(&e, &[b"RESTORE", b"cut", b"0", &payload]), Resp::ok());
        assert_eq!(raw(&e, &[b"GET", b"cut"]), Resp::Bulk(Bytes::from_static(b"hel\x11\x00")));
        // ...and one that asks for more than the footer has is refused.
        assert!(bad_data(&restored(b"\x00\x0ehel").0));
        assert!(bad_data(&restored(b"").0));
        assert!(bad_data(&restored(b"\x00").0));
        // Ten zero bytes: an empty string, read out of the footer.
        assert_eq!(raw(&e, &[b"RESTORE", b"zeros", b"0", &[0; 10]]), Resp::ok());
        assert_eq!(run(&e, "GET zeros"), bulk(""));
        assert_eq!(restored(b"\x00\x05hellojunkjunk"), (Resp::ok(), "string Bulk(b\"hello\")".into()));
    }

    #[test]
    fn restore_reads_every_way_rdb_writes_a_string() {
        let string = |text: &str| (Resp::ok(), format!("string {:?}", bulk(text)));
        assert_eq!(restored(b"\x00\x00"), string(""));
        assert_eq!(restored(b"\x00\x40\x03abc"), string("abc"));
        assert_eq!(restored(b"\x00\x80\x00\x00\x00\x03abc"), string("abc"));
        assert_eq!(restored(b"\x00\x81\x00\x00\x00\x00\x00\x00\x00\x03abc"), string("abc"));
        assert_eq!(restored(b"\x00\xc0\xff"), string("-1"));
        assert_eq!(restored(b"\x00\xc1\x05\x00"), string("5"));
        assert_eq!(restored(b"\x00\xc2\x00\x00\x00\x80"), string("-2147483648"));
        assert_eq!(restored(b"\x00\xc3\x04\x03\x02abc"), string("abc"));
        assert_eq!(restored(b"\x00\xc3\x06\x15\x01aa\xe0\x0a\x00"), string(&"a".repeat(21)));
        // "Compressed" to nothing is the empty string, whatever the bytes.
        assert_eq!(restored(b"\x00\xc3\x00\x00"), string(""));
        assert_eq!(restored(b"\x00\xc3\x02\x00\xff\xff"), string(""));
        for bad in [
            &b"\x00\x80\xff\xff\xff\xff"[..],
            b"\x00\x81\x00\x00\x00\xff\xff\xff\xff\xff",
            b"\x00\x81\xff\xff\xff\xff\xff\xff\xff\xff",
            b"\x00\x82\x00\x00\x00\x03abc",
            b"\x00\xc3\x02\x05\x00\x00",
            b"\x00\xc3\x04\x09\x02abc",
            b"\x00\xc3\x04\x02\x02abc",
            b"\x00\xc3\x80\xff\xff\xff\xff\x03\x02abc",
            b"\x00\xc3\x04\x81\xff\xff\xff\xff\xff\xff\xff\xff\x02abc",
            b"\x00\xc4\x02\x05\x00\x00",
            b"\x00\xff",
        ] {
            assert!(bad_data(&restored(bad).0), "{bad:?}");
        }
    }

    /// Hashes with field expiries, against payloads the reference wrote
    /// (redis:8.12.2) and what it said to ones made up for it.
    #[test]
    fn hashes_with_field_expiries_dump_and_restore() {
        let ints = |values: &[i64]| Resp::Array(values.iter().map(|&value| Resp::Integer(value)).collect());
        // `HSET k a 1`, `HPEXPIREAT k 1999999999000 FIELDS 1 a`.
        let small = hex("19181c4aa9d1010000161600000003008161020101f4181c4aa9d101000009ff1100c8b16b19bf786662");
        let e = engine();
        run(&e, "HSET k a 1");
        run(&e, "HPEXPIREAT k 1999999999000 FIELDS 1 a");
        assert_eq!(dump_of(&e, b"k"), small);
        assert_eq!(raw(&e, &[b"RESTORE", b"k2", b"0", &small]), Resp::ok());
        assert_eq!(run(&e, "HGETALL k2"), bulks(&["a", "1"]));
        assert_eq!(run(&e, "HPEXPIRETIME k2 FIELDS 1 a"), ints(&[1999999999000]));
        assert_eq!(run(&e, "OBJECT ENCODING k2"), bulk("listpackex"));
        assert_eq!(dump_of(&e, b"k2"), small);
        // The expiry taken away: what the reference writes for that hash
        // once it has been restored (see the module documentation).
        run(&e, "HPERSIST k FIELDS 1 a");
        let persisted = hex("1900000000000000000e0e000000030081610201010001ff1100b3206e6eb9f2dd6a");
        assert_eq!(dump_of(&e, b"k"), persisted);
        assert_eq!(raw(&e, &[b"RESTORE", b"k3", b"0", &persisted]), Resp::ok());
        assert_eq!(run(&e, "HPEXPIRETIME k3 FIELDS 1 a"), ints(&[-1]));
        assert_eq!(run(&e, "OBJECT ENCODING k3"), bulk("listpackex"));
        // Soonest first, then the fields with no expiry.
        run(&e, "HSET order none 0 late 2 soon 1");
        run(&e, "HPEXPIREAT order 1999999999002 FIELDS 1 late");
        run(&e, "HPEXPIREAT order 1999999999001 FIELDS 1 soon");
        let payload = dump_of(&e, b"order");
        assert_eq!(payload[..9], hex("19191c4aa9d1010000")[..]);
        let blob = Reader { data: &payload[9..] }.string().ok().unwrap();
        let fields: Vec<Bytes> = listpack(&blob).ok().unwrap().into_iter().step_by(3).collect();
        assert_eq!(fields, ["soon", "late", "none"]);
        // A table: the soonest expiry, and each field's counted from it.
        let long = "x".repeat(70);
        run(&e, &format!("HSET t a {long}"));
        run(&e, "HPEXPIREAT t 1999999999000 FIELDS 1 a");
        let table = hex("18181c4aa9d101000001010161c3094046017878e03900017878110079ed2dd7ee5bd05a");
        assert_eq!(dump_of(&e, b"t")[..table.len() - 10], table[..table.len() - 10]);
        assert_eq!(run(&e, "OBJECT ENCODING t"), bulk("hashtable"));
        run(&e, &format!("HSET t b {long}"));
        let (reply, _) = restored(&dump_of(&e, b"t")[..dump_of(&e, b"t").len() - 10]);
        assert_eq!(reply, Resp::ok());
        // With no expiry left it is the table of a hash that never had one.
        run(&e, "HPERSIST t FIELDS 1 a");
        assert_eq!(dump_of(&e, b"t")[0], TYPE_HASH);

        // Made up, and judged as the reference judged them.
        let string = |text: &[u8]| [&[text.len() as u8][..], text].concat();
        let pack = |entries: &[&[u8]]| {
            let mut pack = Listpack::new();
            entries.iter().for_each(|entry| pack.push(entry));
            pack.finish()
        };
        let at: u64 = 1999999999000;
        let field_at = |at: u64| -> Vec<u8> { at.to_string().into_bytes() };
        let ex = |entries: &[&[u8]]| [&[TYPE_HASH_LISTPACK_EX][..], &[0; 8], &string(&pack(entries))].concat();
        let (t, t1) = (field_at(at), field_at(at + 1));
        let accepted: Vec<(Vec<u8>, &str, Resp)> = vec![
            (ex(&[b"a", b"1", &t, b"b", b"2", b"0"]), "ttl then none", ints(&[at as i64, -1])),
            (ex(&[b"a", b"1", &t, b"b", b"2", &t]), "equal", ints(&[at as i64, at as i64])),
            (ex(&[b"a", b"1", &field_at((1 << 48) - 1)]), "48 bits", ints(&[(1 << 48) - 1, -2])),
            // Before 7.4 was released: no soonest expiry ahead of the listpack.
            ([&[TYPE_HASH_LISTPACK_EX_PRE_GA][..], &string(&pack(&[b"a", b"1", &t]))].concat(), "23", ints(&[at as i64, -2])),
            // And a table of absolute expiries.
            ([&[TYPE_HASH_METADATA_PRE_GA, 1, 0x81][..], &at.to_be_bytes(), b"\x01a\x01b"].concat(), "22", ints(&[at as i64, -2])),
            // A table: counted from the soonest less one, zero for none.
            ([&[TYPE_HASH_METADATA][..], &at.to_le_bytes(), &[2, 5], b"\x01a\x01b\x00\x01b\x01d"].concat(), "24", ints(&[at as i64 + 4, -1])),
            ([&[TYPE_HASH_METADATA][..], &(1u64 << 48).to_le_bytes(), &[1, 0], b"\x01a\x01b"].concat(), "24 unused", ints(&[-1, -2])),
            ([&[TYPE_HASH_METADATA][..], &0u64.to_le_bytes(), &[1, 1], b"\x01a\x01b"].concat(), "24 of 0", ints(&[-1, -2])),
        ];
        for (body, label, times) in accepted {
            let e = engine();
            assert_eq!(raw(&e, &[b"RESTORE", b"k", b"0", &sealed(&body)]), Resp::ok(), "{label}");
            assert_eq!(run(&e, "HPEXPIRETIME k FIELDS 2 a b"), times, "{label}");
            assert_eq!(run(&e, "OBJECT ENCODING k"), bulk("listpackex"), "{label}");
        }
        let refused: Vec<(Vec<u8>, &str)> = vec![
            (ex(&[b"a", b"1", b"0", b"b", b"2", &t]), "none then ttl"),
            (ex(&[b"a", b"1", &t1, b"b", b"2", &t]), "descending"),
            (ex(&[b"a", b"1", &field_at(1 << 48)]), "over 48 bits"),
            (ex(&[b"a", b"1", b"-1"]), "negative"),
            (ex(&[b"a", b"1", b"x"]), "no number"),
            (ex(&[b"a", b"1"]), "two of three"),
            (ex(&[]), "empty"),
            (ex(&[b"a", b"1", &t, b"a", b"2", &t]), "twice"),
            ([&[TYPE_HASH_LISTPACK_EX_PRE_GA][..], &[0; 8], &string(&pack(&[b"a", b"1", &t]))].concat(), "23 with a soonest"),
            ([&[TYPE_HASH_METADATA][..], &((1u64 << 48) - 1).to_le_bytes(), &[1, 2], b"\x01a\x01b"].concat(), "24 over 48 bits"),
            ([&[TYPE_HASH_METADATA][..], &at.to_le_bytes(), &[0]].concat(), "24 empty"),
            ([&[TYPE_HASH_METADATA_PRE_GA, 1, 0x81][..], &(1u64 << 48).to_be_bytes(), b"\x01a\x01b"].concat(), "22 over 48 bits"),
        ];
        for (body, label) in refused {
            assert!(bad_data(&restored(&body).0), "{label}");
        }
        // A field whose time has passed is restored, and gone when looked at.
        let e = engine();
        let body = ex(&[b"a", b"1", b"1", b"b", b"2", b"0"]);
        assert_eq!(raw(&e, &[b"RESTORE", b"k", b"0", &sealed(&body)]), Resp::ok());
        assert_eq!(run(&e, "HGETALL k"), bulks(&["b", "2"]));
        let body = ex(&[b"a", b"1", b"1"]);
        assert_eq!(raw(&e, &[b"RESTORE", b"gone", b"0", &sealed(&body)]), Resp::ok());
        assert_eq!(run(&e, "EXISTS gone"), Resp::Integer(0));
    }

    /// Sets with member expiries, against payloads the reference wrote
    /// (redis:8.12.2) and what it said, with `sanitize-dump-payload yes`,
    /// to ones made up for it.
    #[test]
    fn sets_with_member_expiries_dump_and_restore() {
        let ints = |values: &[i64]| Resp::Array(values.iter().map(|&value| Resp::Integer(value)).collect());
        // `SADD k a`, `SPEXPIREAT k 1999999999000 MEMBERS 1 a`.
        let small = hex("22181c4aa9d101000014140000000200816102f4181c4aa9d101000009ff1100818826484725d0a8");
        let e = engine();
        run(&e, "SADD k a");
        run(&e, "SPEXPIREAT k 1999999999000 MEMBERS 1 a");
        assert_eq!(dump_of(&e, b"k"), small);
        assert_eq!(raw(&e, &[b"RESTORE", b"k2", b"0", &small]), Resp::ok());
        assert_eq!(run(&e, "SMEMBERS k2"), bulks(&["a"]));
        assert_eq!(run(&e, "SPEXPIRETIME k2 MEMBERS 1 a"), ints(&[1999999999000]));
        assert_eq!(run(&e, "OBJECT ENCODING k2"), bulk("listpackex"));
        assert_eq!(dump_of(&e, b"k2"), small);
        // The expiry taken away: still the encoding that has room for one.
        run(&e, "SPERSIST k MEMBERS 1 a");
        let persisted = hex("2200000000000000000c0c00000002008161020001ff110024973be8f488793e");
        assert_eq!(dump_of(&e, b"k"), persisted);
        assert_eq!(raw(&e, &[b"RESTORE", b"k3", b"0", &persisted]), Resp::ok());
        assert_eq!(run(&e, "SPEXPIRETIME k3 MEMBERS 1 a"), ints(&[-1]));
        assert_eq!(run(&e, "OBJECT ENCODING k3"), bulk("listpackex"));
        // Soonest first, then the members with no expiry.
        run(&e, "SADD order none late soon");
        run(&e, "SPEXPIREAT order 1999999999002 MEMBERS 1 late");
        run(&e, "SPEXPIREAT order 1999999999001 MEMBERS 1 soon");
        let order = hex("22191c4aa9d10100002f2f000000060084736f6f6e05f4191c4aa9d101000009846c61746505f41a1c4aa9d101000009846e6f6e65050001ff110051cc2c5c31a19908");
        assert_eq!(dump_of(&e, b"order"), order);
        // Members that are numbers are written as numbers, and the set is
        // no intset any more.
        run(&e, "SADD n 5 -7 300");
        run(&e, "SPEXPIREAT n 1999999999000 MEMBERS 1 -7");
        let numbers = hex("22181c4aa9d10100001d1d0000000600dff902f4181c4aa9d10100000905010001c12c020001ff11006aa53cc97692d958");
        assert_eq!(dump_of(&e, b"n"), numbers);
        assert_eq!(restored(&numbers[..numbers.len() - 10]).0, Resp::ok());
        // A table: the soonest expiry, and each member's counted from it.
        let long = "x".repeat(70);
        run(&e, &format!("SADD t {long}"));
        run(&e, &format!("SPEXPIREAT t 1999999999000 MEMBERS 1 {long}"));
        let table = hex("23181c4aa9d10100000101c3094046017878e039000178781100b4e3dfcb3488809a");
        assert_eq!(dump_of(&e, b"t"), table);
        assert_eq!(run(&e, "OBJECT ENCODING t"), bulk("hashtable"));
        assert_eq!(raw(&e, &[b"RESTORE", b"t2", b"0", &table]), Resp::ok());
        assert_eq!(run(&e, &format!("SPEXPIRETIME t2 MEMBERS 1 {long}")), ints(&[1999999999000]));
        assert_eq!(dump_of(&e, b"t2"), table);
        // With no expiry left it is the table of a set that never had one.
        run(&e, &format!("SPERSIST t MEMBERS 1 {long}"));
        assert_eq!(dump_of(&e, b"t"), hex("0201c3094046017878e03900017878110057d435493f2056e0"));

        // Made up, and judged as the reference judged them.
        let string = |text: &[u8]| [&[text.len() as u8][..], text].concat();
        let pack = |entries: &[&[u8]]| {
            let mut pack = Listpack::new();
            entries.iter().for_each(|entry| pack.push(entry));
            pack.finish()
        };
        let at: u64 = 1999999999000;
        let time = |at: u64| -> Vec<u8> { at.to_string().into_bytes() };
        let ex = |soonest: u64, entries: &[&[u8]]| {
            [&[TYPE_SET_LISTPACK_EX][..], &soonest.to_le_bytes(), &string(&pack(entries))].concat()
        };
        let table = |soonest: u64, count: u8, members: &[(u8, &[u8])]| {
            let mut body = vec![TYPE_SET_METADATA];
            body.extend_from_slice(&soonest.to_le_bytes());
            body.push(count);
            for (offset, member) in members {
                body.push(*offset);
                body.extend_from_slice(&string(member));
            }
            body
        };
        let (t, t1) = (time(at), time(at + 1));
        let accepted: Vec<(Vec<u8>, &str, Resp)> = vec![
            (ex(at, &[b"a", &t, b"b", b"0"]), "ttl then none", ints(&[at as i64, -1])),
            (ex(at, &[b"a", &t, b"b", &t]), "equal", ints(&[at as i64, at as i64])),
            (ex(0, &[b"a", b"0", b"b", b"0"]), "none", ints(&[-1, -1])),
            // The eight bytes are not believed.
            (ex(0, &[b"a", &t, b"b", b"0"]), "soonest 0", ints(&[at as i64, -1])),
            (ex(at + 9, &[b"a", &t, b"b", b"0"]), "soonest later", ints(&[at as i64, -1])),
            (ex(u64::MAX, &[b"a", &t, b"b", b"0"]), "soonest huge", ints(&[at as i64, -1])),
            (ex(0, &[b"a", &time((1 << 48) - 1)]), "48 bits", ints(&[(1 << 48) - 1, -2])),
            // One that has passed is restored, and is not there.
            (ex(1000, &[b"a", b"1000", b"b", b"0"]), "past", ints(&[-2, -1])),
            // A table: counted from the soonest less one, zero for none.
            (table(at, 2, &[(5, b"a"), (0, b"b")]), "35", ints(&[at as i64 + 4, -1])),
            (table(at, 2, &[(3, b"a"), (6, b"b")]), "35 without the soonest", ints(&[at as i64 + 2, at as i64 + 5])),
            (table(at, 2, &[(0, b"a"), (0, b"b")]), "35 none", ints(&[-1, -1])),
            (table(1000, 2, &[(1, b"a"), (0, b"b")]), "35 past", ints(&[-2, -1])),
            // The time zero is a time, long past.
            (table(0, 2, &[(1, b"a"), (0, b"b")]), "35 of 0", ints(&[-2, -1])),
        ];
        for (body, label, times) in accepted {
            let e = engine();
            assert_eq!(raw(&e, &[b"RESTORE", b"k", b"0", &sealed(&body)]), Resp::ok(), "{label}");
            assert_eq!(run(&e, "SPEXPIRETIME k MEMBERS 2 a b"), times, "{label}");
            let encoding = if label.ends_with("none") && body[0] == TYPE_SET_METADATA { "listpack" } else { "listpackex" };
            assert_eq!(run(&e, "OBJECT ENCODING k"), bulk(encoding), "{label}");
        }
        // All of its members past: restored, and gone.
        let e = engine();
        assert_eq!(raw(&e, &[b"RESTORE", b"k", b"0", &sealed(&ex(1000, &[b"a", b"1000"]))]), Resp::ok());
        assert_eq!(run(&e, "EXISTS k"), Resp::Integer(0));
        // More than a listpack holds: a table.
        let names: Vec<Vec<u8>> = (0..129).map(|n| format!("m{n}").into_bytes()).collect();
        let entries: Vec<&[u8]> = names.iter().flat_map(|name| [&name[..], &t[..]]).collect();
        let mut body = vec![TYPE_SET_LISTPACK_EX];
        body.extend_from_slice(&at.to_le_bytes());
        let blob = pack(&entries);
        body.extend_from_slice(&[0x40 | (blob.len() >> 8) as u8, blob.len() as u8]);
        body.extend_from_slice(&blob);
        assert_eq!(raw(&e, &[b"RESTORE", b"big", b"0", &sealed(&body)]), Resp::ok());
        assert_eq!(run(&e, "OBJECT ENCODING big"), bulk("hashtable"));
        assert_eq!(run(&e, "SCARD big"), Resp::Integer(129));
        assert_eq!(dump_of(&e, b"big")[0], TYPE_SET_METADATA);

        // A listpack whose second element is the text of a number written
        // as a string (a 14-character string, not an integer).
        let text_time = {
            let mut blob = vec![0u8; 6];
            blob.extend_from_slice(b"\x81a\x02");
            blob.push(0x80 | t.len() as u8);
            blob.extend_from_slice(&t);
            blob.push(t.len() as u8 + 1);
            blob.push(0xff);
            let total = blob.len() as u32;
            blob[..4].copy_from_slice(&total.to_le_bytes());
            blob[4] = 2;
            [&[TYPE_SET_LISTPACK_EX][..], &[0; 8], &string(&blob)].concat()
        };
        let refused: Vec<(Vec<u8>, &str)> = vec![
            (ex(0, &[b"a", b"0", b"b", &t]), "none then ttl"),
            (ex(0, &[b"a", &t1, b"b", &t]), "descending"),
            (ex(0, &[b"a", &t, b"b"]), "odd"),
            (ex(0, &[b"a"]), "one element"),
            (ex(0, &[]), "empty"),
            (ex(0, &[b"a", b"0", b"a", b"0"]), "twice"),
            (ex(0, &[b"a", &t, b"a", &t1]), "twice with expiries"),
            (ex(0, &[b"a", b"x"]), "expiry not a number"),
            (text_time, "expiry a string of digits"),
            (ex(0, &[b"a", b"-5"]), "negative"),
            (ex(0, &[b"a", &time(1 << 48)]), "49 bits"),
            (table(0, 0, &[]), "35 of none"),
            (table(at, 0, &[]), "35 of none, with a soonest"),
            (table(at, 2, &[(1, b"a"), (2, b"a")]), "35 twice"),
            (table(1 << 48, 1, &[(1, b"a")]), "35 of 49 bits"),
            (table(u64::MAX, 1, &[(2, b"a")]), "35 past the end of time"),
            // The types after them are no types.
            ([&[36][..], &ex(0, &[b"a", &t])[1..]].concat(), "36"),
            ([&[37][..], &table(at, 1, &[(1, b"a")])[1..]].concat(), "37"),
            // And a plain listpack set is not read as one with expiries.
            ([&[TYPE_SET_LISTPACK][..], &ex(0, &[b"a", &t])[1..]].concat(), "20"),
        ];
        for (body, label) in refused {
            assert!(bad_data(&restored(&body).0), "{label}");
        }
    }

    #[test]
    fn restore_refuses_types_this_server_does_not_have() {
        // Modules, ziplists, zipmaps, and numbers that are no type at all.
        for kind in (6..=10).chain(12..=14).chain(28..=33).chain(36..=40).chain([255]) {
            assert!(bad_data(&restored(&[&[kind][..], b"\x05hello"].concat()).0), "{kind}");
        }
        // A stream under a type that is not a stream's, as the reference
        // refuses it too.
        let stream = hex("1b0110000000000000000100000000000000011d1d0000000a0001010001010181610200010201000100018162020401ff010101010100000100406440640000001100de9e2ae45701b460");
        assert!(verify(&stream));
        assert_eq!(raw(&engine(), &[b"RESTORE", b"k", b"0", &stream]), Resp::ok());
        let body = &stream[..stream.len() - FOOTER_LEN];
        for kind in (28..=33).chain([36]) {
            assert!(bad_data(&restored(&[&[kind][..], &body[1..]].concat()).0), "{kind}");
        }
        // Every type takes more than a string.
        for kind in 1..=40 {
            assert!(bad_data(&restored(&[&[kind][..], b"\x05hello"].concat()).0), "{kind}");
        }
    }


    /// Streams built by commands (`BIG` stands for 1500 bytes), and what
    /// `DUMP` replies for each on the reference Redis.
    const STREAMS: &[(&str, &[&str], &str)] = &[
            ("stream of three entries, the second with other fields", &[
                "XADD k 1-1 a 1",
                "XADD k 2-1 a 2 b x",
                "XADD k 3-1 a 3",
            ], "1b011000000000000000010000000000000001c3323b113b0000001800030100010101816102000102200a400c00046005400f2016200405620281780208201e40200003201e00ff030301010100000300406440640000001100718628f9bb83db16"),
            ("stream with entries deleted and trimmed away", &[
                "XADD k 5-0 a 1 b 2",
                "XADD k 5-1 a 3 b 4",
                "XADD k 6-0 b 5 a 6",
                "XADD k 7-7 a -7 b 4096",
                "XADD k 8-0 a 8 b 9",
                "XDEL k 6-0",
                "XTRIM k MAXLEN 3",
            ], "1b011000000000000000050000000000000000c34054405c085c000000270003010220010a816102816202000103010020010001201100052003400902030104200b40000000201120240005402c02060108200d0a02010701dff902f1001003402e403c02080109202e00ff030800050106000500406440640000001100914a3820769eca53"),
            ("stream cut into nodes by size", &[
                "XADD k 1-0 v BIG",
                "XADD k 2-0 v BIG",
                "XADD k 3-0 v BIG",
                "XADD k 4-0 v BIG",
                "XADD k 5-0 w BIG",
                "XADD k 6-0 v BIG",
                "XDEL k 1-0 4-0",
            ], "1b031000000000000000010000000000000000c3404a4be206e20b00000f00016000078176020001030100200102e5dc7ae0ff00e0ff00e0ff00e0ff00e0ff00e0aa00040bde04010225f2e5ffe7e0ff00e0ff00e0ff00e0ff00e0af0025e70101ff1000000000000000030000000000000000c3404a4be206e20b00000f00016000078176020001020100200102e5dc7ae0ff00e0ff00e0ff00e0ff00e0ff00e0aa00040bde04010325f2e5ffe7e0ff00e0ff00e0ff00e0ff00e0af0025e70101ff1000000000000000050000000000000000c340524be710e70b000011000201000101018177020001400a040001e5dc7ae0ff00e0ff00e0ff00e0ff00e0ff00e0aa00020bde0425e30001600302817602e5ffece0ff00e0ff00e0ff00e0ff00e0ad00040bde0601ff040600020004000600406440640000001100c726af7c280d9f0f"),
            ("empty stream with a group", &[
                "XGROUP CREATE k g $ MKSTREAM",
            ], "1b000000000000000000010167000081ffffffffffffffff00000040644064000000110031fb98e862ea844a"),
            ("stream emptied, with its counters set and groups", &[
                "XADD k 9-9 a 1",
                "XADD k 10-0 a 2",
                "XGROUP CREATE k 12 0",
                "XGROUP CREATE k late $ ENTRIESREAD 1",
                "XDEL k 9-9 10-0",
                "XSETID k 77-0 ENTRIESADDED 40 MAXDELETEDID 20-5",
                "XCFGSET k IDMP-DURATION 5 IDMP-MAXSIZE 7",
            ], "1b0000404d00000014052802c00c000081ffffffffffffffff000000046c6174650a000100000005070000001100aefff0887a0be2a8"),
            ("stream with idempotent producers", &[
                "XADD k 99999999999999-1 a b",
                "XADD k 99999999999999-2 a c",
                "XIDMPRECORD k p1 first 99999999999999-1",
                "XIDMPRECORD k p1 123456 99999999999999-2",
                "XIDMPRECORD k 33 first 99999999999999-2",
            ], "1b011000005af3107a3fff000000000000000128280000000f00020100010101816102000102010001000181620204010201000101018163020401ff028100005af3107a3fff028100005af3107a3fff01000002004064406402c021010566697273748100005af3107a3fff02027031020566697273748100005af3107a3fff01c240e201008100005af3107a3fff020300110012020f68ee515aaf"),
    ];

    /// One stream written as each type Redis has had for streams, and what
    /// the reference dumps after restoring it. The stream has two entries
    /// with the node's fields around a deleted one, an entry with fields of
    /// its own, and two groups; the newer types add to it what they can
    /// say and the older cannot.
    const OLD_STREAMS: &[(u8, &str, &str)] = &[
            (15, "0f0110000000000000000100000000000000014049490000001d00030101010101816102000102010001000181780204010301010100018179020401020101010401817a02040100010201000102018162028170028163028171020801ff03030102016702010200000000000000010000000000000001e8030000000000000300000000000000020000000000000001d007000000000000040205616c6963658813000000000000010000000000000001000000000000000103626f62581b00000000000001000000000000000200000000000000010168010100001100ba0c0c07e72d3e08",
             "1b011000000000000000010000000000000001c34043404907490000001d000301400007816102000102010020010481780204014015200a0079200a0002201f030401817a200a80221002018162028170028163028171020801ff0303010101000003020167020181ffffffffffffffff0200000000000000010000000000000001e8030000000000000300000000000000020000000000000001d007000000000000040205616c69636588130000000000008813000000000000010000000000000001000000000000000103626f62581b000000000000581b0000000000000100000000000000020000000000000001000168010101000000406440640000001100eb80a2559910ff18"),
            (19, "130110000000000000000100000000000000014049490000001d00030101010101816102000102010001000181780204010301010100018179020401020101010401817a02040100010201000102018162028170028163028171020801ff03030101010201090201670201020200000000000000010000000000000001e8030000000000000300000000000000020000000000000001d007000000000000040205616c6963658813000000000000010000000000000001000000000000000103626f62581b0000000000000100000000000000020000000000000001016801010100001100b3cfadf3b82d4af1",
             "1b011000000000000000010000000000000001c34043404907490000001d000301400007816102000102010020010481780204014015200a0079200a0002201f030401817a200a80221002018162028170028163028171020801ff03030101010201090201670201020200000000000000010000000000000001e8030000000000000300000000000000020000000000000001d007000000000000040205616c69636588130000000000008813000000000000010000000000000001000000000000000103626f62581b000000000000581b00000000000001000000000000000200000000000000010001680101010000004064406400000011008c207e3ba2cb38c8"),
            (21, "150110000000000000000100000000000000014049490000001d00030101010101816102000102010001000181780204010301010100018179020401020101010401817a02040100010201000102018162028170028163028171020801ff03030101010201090201670201020200000000000000010000000000000001e8030000000000000300000000000000020000000000000001d007000000000000040205616c69636588130000000000007017000000000000010000000000000001000000000000000103626f62581b000000000000ffffffffffffffff010000000000000002000000000000000101680101010000110075b316afbab25d1e",
             "1b011000000000000000010000000000000001c34043404907490000001d000301400007816102000102010020010481780204014015200a0079200a0002201f030401817a200a80221002018162028170028163028171020801ff03030101010201090201670201020200000000000000010000000000000001e8030000000000000300000000000000020000000000000001d007000000000000040205616c69636588130000000000007017000000000000010000000000000001000000000000000103626f62581b000000000000ffffffffffffffff0100000000000000020000000000000001000168010101000000406440640000001100ac73b9ebc467880c"),
            (26, "1a0110000000000000000100000000000000014049490000001d00030101010101816102000102010001000181780204010301010100018179020401020101010401817a02040100010201000102018162028170028163028171020801ff03030101010201090201670201020200000000000000010000000000000001e8030000000000000300000000000000020000000000000001d007000000000000040205616c69636588130000000000007017000000000000010000000000000001000000000000000103626f62581b000000000000ffffffffffffffff01000000000000000200000000000000010168010101000042583201017002036969648100005af3107a3fff010237378100005af3107a3fff020401110026456f35a48ba798",
             "1b011000000000000000010000000000000001c34043404907490000001d000301400007816102000102010020010481780204014015200a0079200a0002201f030401817a200a80221002018162028170028163028171020801ff03030101010201090201670201020200000000000000010000000000000001e8030000000000000300000000000000020000000000000001d007000000000000040205616c69636588130000000000007017000000000000010000000000000001000000000000000103626f62581b000000000000ffffffffffffffff010000000000000002000000000000000100016801010100000042583201017002036969648100005af3107a3fff01c04d8100005af3107a3fff02040111001eab6167065eb774"),
            (27, "1b0110000000000000000100000000000000014049490000001d00030101010101816102000102010001000181780204010301010100018179020401020101010401817a02040100010201000102018162028170028163028171020801ff03030101010201090201670201020300000000000000010000000000000001e8030000000000000300000000000000020000000000000001d00700000000000004000000000000000300000000000000010000000000000000090205616c69636588130000000000007017000000000000010000000000000001000000000000000103626f62581b000000000000ffffffffffffffff01000000000000000200000000000000010100000000000000030000000000000001016801010100000042583201017002036969648100005af3107a3fff010237378100005af3107a3fff020401110070184df1828bbedd",
             "1b011000000000000000010000000000000001c34043404907490000001d000301400007816102000102010020010481780204014015200a0079200a0002201f030401817a200a80221002018162028170028163028171020801ff03030101010201090201670201020300000000000000010000000000000001e8030000000000000300000000000000020000000000000001d00700000000000004000000000000000300000000000000010000000000000000090205616c69636588130000000000007017000000000000010000000000000001000000000000000103626f62581b000000000000ffffffffffffffff01000000000000000200000000000000010100000000000000030000000000000001016801010100000042583201017002036969648100005af3107a3fff01c04d8100005af3107a3fff020401110060f83c08302d1658"),
    ];

    fn stream_line(e: &Engine, line: &str) -> Resp {
        let big = "z".repeat(1500);
        run(e, &line.replace("BIG", &big))
    }

    #[test]
    fn streams_dump_as_redis_dumps_them() {
        for (name, lines, payload) in STREAMS {
            let e = engine();
            for line in *lines {
                assert!(!matches!(stream_line(&e, line), Resp::Error(_)), "{name}: {line}");
            }
            let payload = hex(payload);
            assert_eq!(dump_of(&e, b"k"), payload, "{name}");
            // And the payload restores to a stream that reads and dumps
            // the same.
            assert_eq!(raw(&e, &[b"RESTORE", b"copy", b"0", &payload]), Resp::ok(), "{name}");
            assert_eq!(contents(&e, b"copy"), contents(&e, b"k"), "{name}");
            assert_eq!(dump_of(&e, b"copy"), payload, "{name}");
            let (range, copy) = (run(&e, "XRANGE k - +"), run(&e, "XRANGE copy - +"));
            assert_eq!(range, copy, "{name}");
        }
    }

    /// Where a node ends is decided by the size of the listpack Redis
    /// would have for it, which is kept as a running total: it must be the
    /// size of the listpack written.
    #[test]
    fn a_node_is_measured_as_its_listpack_is_written() {
        let mut stream = Stream::new();
        let text = |len: usize| Bytes::from(vec![b'v'; len]);
        let number = |n: i64| Bytes::from(n.to_string());
        for index in 0..400u64 {
            let pairs = match index % 7 {
                0 => vec![text(1), number(index as i64 - 200)],
                1 => vec![text(1), number(1 << (index % 60))],
                2 => vec![text(2), text(63 + index as usize % 3), text(1), Bytes::new()],
                3 => vec![text(3), text(4090 + index as usize % 10)],
                4 => vec![number(7), number(-4097)],
                5 => vec![text(1), Bytes::from_static(b"007")],
                _ => vec![text(1), text(index as usize)],
            };
            stream.append(StreamId::new(1 + index / 3, index), &pairs);
            if index % 11 == 0 {
                stream.delete(StreamId::new(1 + index / 3, index));
            }
        }
        assert!(stream.radix_tree_keys() > 20);
        for node in stream.nodes() {
            assert_eq!(node_listpack(&node).len(), node.listpack_len(), "node {}", node.master());
        }
    }

    #[test]
    fn restore_reads_every_type_a_stream_was_ever_written_as() {
        for (kind, payload, dumped) in OLD_STREAMS {
            let e = engine();
            let payload = hex(payload);
            assert_eq!(payload[0], *kind);
            assert_eq!(raw(&e, &[b"RESTORE", b"k", b"0", &payload]), Resp::ok(), "{kind}");
            assert_eq!(dump_of(&e, b"k"), hex(dumped), "{kind}");
        }
        // What the oldest type leaves out is worked out: the entries ever
        // added are the entries there are, nothing was deleted, a group has
        // read what Redis guesses, and a consumer was active when last seen.
        let e = engine();
        raw(&e, &[b"RESTORE", b"k", b"0", &hex(OLD_STREAMS[0].1)]);
        let info = format!("{:?}", run(&e, "XINFO STREAM k FULL"));
        for part in [
            "\"entries-added\"), Integer(3)",
            "\"max-deleted-entry-id\"), Bulk(b\"0-0\")",
            "\"entries-read\"), Null",
            "\"entries-read\"), Integer(1)",
            "\"seen-time\"), Integer(5000), Bulk(b\"active-time\"), Integer(5000)",
        ] {
            assert!(info.contains(part), "{part} in {info}");
        }
    }

    /// The body of a type 27 payload for a stream of one node, with the
    /// node's key, its listpack's elements, and everything after the nodes
    /// given as they are.
    fn stream_body(key: &[u8], elements: &[&str], rest: &[u8]) -> Vec<u8> {
        let mut pack = Listpack::new();
        for element in elements {
            pack.push(element.as_bytes());
        }
        let mut body = vec![TYPE_STREAM_NACK, 1];
        write_string(&mut body, key);
        write_string(&mut body, &pack.finish());
        body.extend_from_slice(rest);
        body
    }

    /// What follows the nodes of a stream of `length` entries, the last
    /// `last` and the first `first` (both `ms-1`), with no groups.
    fn stream_tail(length: u8, last: u8, first: u8) -> Vec<u8> {
        vec![length, last, 1, first, 1, 0, 0, length, 0, 60, 50, 0, 0, 0]
    }

    #[test]
    fn restore_refuses_malformed_streams() {
        let key = id_key(StreamId::new(1, 1));
        // Three entries, 1-1, 2-1 and 3-1.
        let good = ["3", "0", "1", "a", "0", "2", "0", "0", "x", "4", "2", "1", "0", "y", "4", "2", "2", "0", "z", "4"];
        let tail = stream_tail(3, 3, 1);
        assert_eq!(restored(&stream_body(&key, &good, &tail)).0, Resp::ok());
        let with = |at: usize, element: &'static str| {
            let mut elements = good.to_vec();
            elements[at] = element;
            elements
        };
        for (what, elements) in [
            ("more entries counted than there are", with(0, "5")),
            ("fewer", with(0, "2")),
            ("a deleted entry counted that is not flagged", with(1, "2")),
            ("an entry flagged deleted and counted live", with(10, "3")),
            ("a count that is no number", with(0, "one")),
            ("a count below zero", with(0, "-1")),
            ("a field count below zero", with(2, "-1")),
            ("something other than zero after the fields", with(4, "7")),
            ("flags Redis has no meaning for", with(10, "6")),
            ("IDs that go down", with(16, "0")),
            ("an ID given twice", with(16, "1")),
            ("an ID below the node's key", with(11, "-1")),
            ("a first entry that is not the node's key", with(6, "1")),
            ("a wrong count of an entry's elements", with(9, "5")),
            ("an entry cut short", good[..18].to_vec()),
            ("an element left over", [&good[..], &["9"]].concat()),
            ("no entries", good[..5].to_vec()),
            ("nothing at all", Vec::new()),
        ] {
            assert!(bad_data(&restored(&stream_body(&key, &elements, &tail)).0), "{what}");
        }
        // An entry with fields of its own that are the node's is not what
        // Redis writes: it would say so with a flag.
        let own = ["2", "0", "1", "a", "0", "2", "0", "0", "x", "4", "0", "1", "0", "1", "a", "y", "6"];
        assert!(bad_data(&restored(&stream_body(&key, &own, &stream_tail(2, 2, 1))).0));
        let other = ["2", "0", "1", "a", "0", "2", "0", "0", "x", "4", "0", "1", "0", "1", "b", "y", "6"];
        assert_eq!(restored(&stream_body(&key, &other, &stream_tail(2, 2, 1))).0, Resp::ok());
        // A node whose entries are all deleted.
        let dead = ["0", "1", "1", "a", "0", "3", "0", "0", "x", "4"];
        assert!(bad_data(&restored(&stream_body(&key, &dead, &[0, 1, 1, 0, 0, 1, 1, 1, 0, 60, 50, 0, 0, 0])).0));
        // A key that is not sixteen bytes, and nodes out of order or twice.
        assert!(bad_data(&restored(&stream_body(&key[..15], &good, &tail)).0));
        assert!(bad_data(&restored(&stream_body(&[&key[..], b"\0"].concat(), &good, &tail)).0));
        let one = ["1", "0", "1", "a", "0", "2", "0", "0", "x", "4"];
        let two_nodes = |first: u64, second: u64, tail: &[u8]| {
            let mut body = stream_body(&id_key(StreamId::new(first, 1)), &one, &[]);
            body[1] = 2;
            body.extend_from_slice(&stream_body(&id_key(StreamId::new(second, 1)), &one, tail)[2..]);
            body
        };
        assert_eq!(restored(&two_nodes(1, 5, &stream_tail(2, 5, 1))).0, Resp::ok());
        assert!(bad_data(&restored(&two_nodes(5, 1, &stream_tail(2, 5, 1))).0));
        assert!(bad_data(&restored(&two_nodes(5, 5, &stream_tail(2, 5, 5))).0));

        // What follows the nodes: length, last ID, first ID, highest
        // deleted ID, entries added.
        let rest = |numbers: [u8; 8]| [&numbers[..], &[0, 60, 50, 0, 0, 0]].concat();
        for (what, numbers) in [
            ("a length that is not the number of entries", [4, 3, 1, 1, 1, 0, 0, 4]),
            ("a length of zero", [0, 3, 1, 1, 1, 0, 0, 3]),
            ("fewer entries added than there are", [3, 3, 1, 1, 1, 0, 0, 2]),
            ("a last ID below an entry", [3, 2, 1, 1, 1, 0, 0, 3]),
            ("a first ID that is not the first entry's", [3, 3, 1, 2, 1, 0, 0, 3]),
            ("a first ID of zero", [3, 3, 1, 0, 0, 0, 0, 3]),
        ] {
            assert!(bad_data(&restored(&stream_body(&key, &good, &rest(numbers))).0), "{what}");
        }
        // Whatever the highest deleted ID, and a last ID above the entries.
        assert_eq!(restored(&stream_body(&key, &good, &rest([3, 9, 9, 1, 1, 50, 50, 200]))).0, Resp::ok());
        // No nodes: a length other than zero, or a first ID.
        assert_eq!(restored(&[TYPE_STREAM_NACK, 0, 0, 3, 1, 0, 0, 0, 0, 3, 0, 60, 50, 0, 0, 0]).0, Resp::ok());
        assert!(bad_data(&restored(&[TYPE_STREAM_NACK, 0, 2, 3, 1, 0, 0, 0, 0, 3, 0, 60, 50, 0, 0, 0]).0));
        assert!(bad_data(&restored(&[TYPE_STREAM_NACK, 0, 0, 3, 1, 2, 2, 0, 0, 3, 0, 60, 50, 0, 0, 0]).0));
    }

    /// The body of a type 27 payload for the three entries 1-1, 2-1 and
    /// 3-1, with `groups` (a count and then each group) and `idmp` (from
    /// the duration on) as they are.
    fn grouped(groups: &[u8], idmp: &[u8]) -> Vec<u8> {
        let good = ["3", "0", "1", "a", "0", "2", "0", "0", "x", "4", "2", "1", "0", "y", "4", "2", "2", "0", "z", "4"];
        let rest = [&[3, 3, 1, 1, 1, 0, 0, 3][..], groups, idmp].concat();
        stream_body(&id_key(StreamId::new(1, 1)), &good, &rest)
    }

    #[test]
    fn restore_refuses_malformed_groups() {
        let idmp = [60, 50, 0, 0, 0];
        let id = |ms: u64| id_key(StreamId::new(ms, 1)).to_vec();
        let time = |ms: u64| ms.to_le_bytes().to_vec();
        // A group `g` at 2-1 that has read two entries, with what is given
        // after: pending entries, consumers, released IDs.
        let group = |rest: &[Vec<u8>]| [&[1, 1, b'g', 2, 1, 2][..], &rest.concat()].concat();
        let pending = |ms: u64| [id(ms), time(1000), vec![3]].concat();
        let consumer = |name: u8, ids: &[u64]| {
            let ids: Vec<u8> = ids.iter().flat_map(|ms| id(*ms)).collect();
            [vec![1, name], time(5000), time(6000), vec![ids.len() as u8 / 16], ids].concat()
        };
        let ok = |groups: &[u8]| restored(&grouped(groups, &idmp)).0 == Resp::ok();
        let alice = consumer(b'a', &[1, 2]);
        assert!(ok(&group(&[vec![2], pending(1), pending(2), vec![1], alice.clone(), vec![0]])));
        // Out of order is fine; so are an entry that does not exist and a
        // group further on than the stream.
        assert!(ok(&group(&[vec![2], pending(2), pending(1), vec![1], consumer(b'a', &[2, 1]), vec![0]])));
        assert!(ok(&group(&[vec![2], pending(1), pending(9), vec![1], consumer(b'a', &[1, 9]), vec![0]])));
        assert!(ok(&[&[1, 1, b'g', 9, 9, 0][..], &[0, 0, 0]].concat()));
        // An entry released: pending, owned by nobody, and listed.
        assert!(ok(&group(&[vec![2], pending(1), pending(2), vec![1], consumer(b'a', &[1]), vec![1], id(2)])));
        assert!(ok(&group(&[vec![2], pending(1), pending(2), vec![1], consumer(b'a', &[1]), vec![2], id(2), id(2)])));
        for (what, groups) in [
            ("an entry pending twice", group(&[vec![2], pending(1), pending(1), vec![1], consumer(b'a', &[1]), vec![0]])),
            ("a consumer's entry the group does not have", group(&[vec![1], pending(1), vec![1], alice.clone(), vec![0]])),
            ("an entry with two consumers", group(&[vec![2], pending(1), pending(2), vec![2], alice.clone(), consumer(b'b', &[2]), vec![0]])),
            ("an entry twice for one consumer", group(&[vec![2], pending(1), pending(2), vec![1], consumer(b'a', &[1, 1, 2]), vec![0]])),
            ("a consumer twice", group(&[vec![2], pending(1), pending(2), vec![2], consumer(b'a', &[1]), consumer(b'a', &[2]), vec![0]])),
            ("an entry nobody owns or released", group(&[vec![2], pending(1), pending(2), vec![1], consumer(b'a', &[1]), vec![0]])),
            ("a released entry that is not pending", group(&[vec![2], pending(1), pending(2), vec![1], alice.clone(), vec![1], id(3)])),
            ("a released entry that has an owner", group(&[vec![2], pending(1), pending(2), vec![1], alice.clone(), vec![1], id(2)])),
            ("more read than was ever added", [&[1, 1, b'g', 2, 1, 4][..], &[0, 0, 0]].concat()),
            ("a group twice", [&[2, 1, b'g', 2, 1, 2, 0, 0, 0][..], &[1, b'g', 2, 1, 2, 0, 0, 0]].concat()),
        ] {
            assert!(!ok(&groups), "{what}");
            assert!(bad_data(&restored(&grouped(&groups, &idmp)).0), "{what}");
        }
        // "Unknown" is the one count of entries read above those added.
        let unknown = [&[1, 1, b'g', 2, 1, 0x81][..], &[0xff; 8], &[0, 0, 0]].concat();
        assert!(ok(&unknown));

        // A released entry has no delivery time, whatever the payload says.
        let e = engine();
        let body = grouped(&group(&[vec![2], pending(1), pending(2), vec![1], consumer(b'a', &[1]), vec![1], id(2)]), &idmp);
        assert_eq!(raw(&e, &[b"RESTORE", b"k", b"0", &sealed(&body)]), Resp::ok());
        let info = format!("{:?}", run(&e, "XINFO STREAM k FULL"));
        assert!(info.contains("Bulk(b\"2-1\"), Bulk(b\"\"), Integer(0), Integer(3)"), "{info}");
    }

    #[test]
    fn restore_reads_idempotent_producers_as_they_are_now() {
        // 600 seconds, 50 messages; then the producers, then the counters.
        let far = [0x81, 0, 0, 0x5a, 0xf3, 0x10, 0x7a, 0x3f, 0xff];
        assert_eq!(u64::from_be_bytes([0, 0, 0x5a, 0xf3, 0x10, 0x7a, 0x3f, 0xff]), 99_999_999_999_999);
        let message = |iid: &[u8], ms: &[u8]| [&[iid.len() as u8][..], iid, ms, &[1]].concat();
        let producer = |name: u8, messages: &[Vec<u8>]| [vec![1, name, messages.len() as u8], messages.concat()].concat();
        let idmp = |duration: &[u8], maxsize: &[u8], producers: &[Vec<u8>]| {
            [duration, maxsize, &[producers.len() as u8], &producers.concat(), &[4, 1]].concat()
        };
        let tracked = |body: &[u8], now: u64| {
            let e = engine();
            let reply = raw_at(&e, now, &[b"RESTORE", b"k", b"0", &sealed(body)]);
            if reply != Resp::ok() {
                return format!("{reply:?}");
            }
            let info = format!("{:?}", run_at(&e, now, "XINFO STREAM k"));
            let from = info.find("Bulk(b\"pids-tracked\")").unwrap();
            let to = info.find(", Bulk(b\"groups\")").unwrap();
            info[from..to].to_string()
        };
        let counts = |pids: i64, iids: i64| {
            format!(
                "Bulk(b\"pids-tracked\"), Integer({pids}), Bulk(b\"iids-tracked\"), Integer({iids}), \
                 Bulk(b\"iids-added\"), Integer(4), Bulk(b\"iids-duplicates\"), Integer(1)"
            )
        };
        let p = producer(b'p', &[message(b"one", &far), message(b"two", &far)]);
        let q = producer(b'q', &[message(b"one", &far)]);
        assert_eq!(tracked(&grouped(&[0], &idmp(&[60], &[50], &[p.clone(), q.clone()])), NOW), counts(2, 3));
        // Out of order, and with an ID twice, of which the first counts.
        let twice = producer(b'p', &[message(b"one", &far), message(b"one", &far), message(b"", &far)]);
        assert_eq!(tracked(&grouped(&[0], &idmp(&[60], &[50], &[q.clone(), twice])), NOW), counts(2, 3));
        // A producer twice, and settings `XCFGSET` would not take.
        assert_eq!(tracked(&grouped(&[0], &idmp(&[60], &[50], &[p.clone(), p.clone()])), NOW), format!("{:?}", Resp::error(BAD_DATA)));
        for (duration, maxsize) in [(&[0][..], &[50][..]), (&[0x80, 0, 1, 0x51, 0x81], &[50]), (&[60], &[0]), (&[60], &[0x80, 0, 0, 0x27, 0x11])] {
            assert_eq!(tracked(&grouped(&[0], &idmp(duration, maxsize, &[])), NOW), format!("{:?}", Resp::error(BAD_DATA)));
        }
        assert_eq!(tracked(&grouped(&[0], &idmp(&[0x80, 0, 1, 0x51, 0x80], &[0x80, 0, 0, 0x27, 0x10], &[])), NOW), counts(0, 0));
        // A message is kept until a full duration after its ID, to the
        // millisecond, and a producer with none left is not kept.
        let at = |ms: u64| [&[0x81][..], &ms.to_be_bytes()].concat();
        let aged = producer(b'p', &[message(b"old", &at(NOW - 60_000)), message(b"new", &at(NOW - 59_999))]);
        let gone = producer(b'q', &[message(b"old", &at(NOW - 60_000))]);
        assert_eq!(tracked(&grouped(&[0], &idmp(&[60], &[50], &[aged, gone])), NOW), counts(1, 1));
    }

    /// A stream RESTOREd under a journal comes back from it with its
    /// groups, its pending entries and its producers; the idempotent
    /// messages that were too old when it was restored stay forgotten,
    /// though the replay has no clock to judge them by.
    #[test]
    fn restored_streams_replay_from_the_journal() {
        let dir = Journaled::new("streams");
        let (e, journal) = dir.open();
        let now = 99_999_999_999_999 + 30_000;
        for (index, (_, payload, _)) in OLD_STREAMS.iter().enumerate() {
            let key = format!("s{index}");
            assert_eq!(raw_at(&e, now, &[b"RESTORE", key.as_bytes(), b"0", &hex(payload)]), Resp::ok());
        }
        // Half a minute on, with messages remembered for 20 seconds.
        let at = |ms: u64| [&[0x81][..], &ms.to_be_bytes()].concat();
        let aged = [
            &[20, 50, 2][..],
            &[1, b'p', 2, 3], b"old", &at(now - 20_000), &[1, 3], b"new", &at(now - 19_999), &[1],
            &[1, b'q', 1, 3], b"old", &at(now - 25_000), &[1],
            &[4, 1],
        ]
        .concat();
        assert_eq!(raw_at(&e, now, &[b"RESTORE", b"aged", b"0", &sealed(&grouped(&[0], &aged))]), Resp::ok());
        let everything = |e: &Engine| -> Vec<Vec<u8>> {
            ["s0", "s1", "s2", "s3", "s4", "aged"].iter().map(|key| dump_of(e, key.as_bytes())).collect()
        };
        let before = everything(&e);
        assert_eq!(before[4], hex(OLD_STREAMS[4].2));
        journal.close().unwrap();
        drop((e, journal));
        let (recovered, journal) = dir.open();
        assert_eq!(everything(&recovered), before);
        let info = format!("{:?}", run(&recovered, "XINFO STREAM aged"));
        assert!(info.contains("Bulk(b\"pids-tracked\"), Integer(1), Bulk(b\"iids-tracked\"), Integer(1)"), "{info}");
        let full = |e: &Engine| format!("{:?}", run(e, "XINFO STREAM s4 FULL"));
        let read = full(&recovered);
        // And from a snapshot, which is all that is left after one.
        journal.snapshot(recovered.store()).unwrap();
        journal.close().unwrap();
        drop((recovered, journal));
        let (recovered, journal) = dir.open();
        journal.close().unwrap();
        assert_eq!(everything(&recovered), before);
        assert_eq!(full(&recovered), read);
    }

    #[test]
    fn restore_reads_the_old_list_and_sorted_set_types() {
        let (reply, value) = restored(b"\x01\x02\x01a\xc0\x07");
        assert_eq!(reply, Resp::ok());
        assert_eq!(value, format!("list {:?}", bulks(&["a", "7"])));
        let (reply, value) = restored(b"\x03\x03\x01a\x031.5\x01b\xff\x01c\xfe");
        assert_eq!(reply, Resp::ok());
        assert_eq!(value, format!("zset {:?}", bulks(&["b", "-inf", "a", "1.5", "c", "inf"])));
        assert!(bad_data(&restored(b"\x03\x01\x01a\xfd").0));
        assert!(bad_data(&restored(b"\x03\x01\x01a\x01x").0));
        assert!(bad_data(&restored(b"\x01\x00").0));
    }

    /// What the reference refuses (with `sanitize-dump-payload yes` where it
    /// takes a deeper look to notice), and the odd things it accepts.
    #[test]
    fn restore_refuses_malformed_collections() {
        let one = |text: &[u8]| [&[0x80 | text.len() as u8][..], text, &[text.len() as u8 + 1]].concat();
        let pack = |entries: &[Vec<u8>]| {
            let body = entries.concat();
            let mut blob = ((body.len() + 7) as u32).to_le_bytes().to_vec();
            blob.extend_from_slice(&(entries.len() as u16).to_le_bytes());
            blob.extend_from_slice(&body);
            blob.push(0xff);
            blob
        };
        let blob = |kind: u8, blob: &[u8]| [&[kind, blob.len() as u8][..], blob].concat();
        let a = || one(b"a");
        let nan = f64::NAN.to_le_bytes();
        let ok = |body: &[u8]| restored(body).0 == Resp::ok();

        // Empty collections of every kind.
        for body in [
            &b"\x12\x00"[..],
            b"\x02\x00",
            b"\x04\x00",
            b"\x05\x00",
            b"\x03\x00",
            b"\x0b\x08\x02\x00\x00\x00\x00\x00\x00\x00",
            b"\x12\x01\x01\x00",
        ] {
            assert!(bad_data(&restored(body).0), "{body:?}");
        }
        for kind in [TYPE_SET_LISTPACK, TYPE_HASH_LISTPACK, TYPE_ZSET_LISTPACK] {
            assert!(bad_data(&restored(&blob(kind, &pack(&[]))).0));
        }
        assert!(bad_data(&restored(&[&b"\x12\x01\x02\x07"[..], &pack(&[])].concat()).0));
        // An empty listpack among the nodes of a list is skipped.
        let nodes = [&b"\x12\x02\x02\x07"[..], &pack(&[]), b"\x02\x0a", &pack(&[a()])].concat();
        assert_eq!(restored(&nodes), (Resp::ok(), format!("list {:?}", bulks(&["a"]))));
        // Plain nodes hold any string; other containers do not exist.
        assert_eq!(restored(b"\x12\x01\x01\x03abc").1, format!("list {:?}", bulks(&["abc"])));
        assert_eq!(restored(b"\x12\x01\x01\xc0\x05").1, format!("list {:?}", bulks(&["5"])));
        for body in [&b"\x12\x01\x00\x03abc"[..], b"\x12\x01\x03\x03abc", b"\x12\x01\x02\xc0\x05", b"\x12\x02\x01\x03abc"] {
            assert!(bad_data(&restored(body).0), "{body:?}");
        }

        // Members named twice, scores that are no number.
        assert!(bad_data(&restored(b"\x02\x02\x01a\x01a").0));
        assert!(bad_data(&restored(b"\x04\x02\x01a\x01b\x01a\x01c").0));
        assert!(bad_data(&restored(&[&b"\x05\x02\x01a"[..], &[0; 8], b"\x01a", &[0; 8]].concat()).0));
        assert!(bad_data(&restored(&[&b"\x05\x01\x01a"[..], &nan].concat()).0));
        assert!(bad_data(&restored(&blob(TYPE_SET_LISTPACK, &pack(&[a(), a()]))).0));
        assert!(bad_data(&restored(&blob(TYPE_HASH_LISTPACK, &pack(&[a(), one(b"b"), a(), one(b"c")]))).0));
        assert!(bad_data(&restored(&blob(TYPE_HASH_LISTPACK, &pack(&[a(), one(b"b"), one(b"c")]))).0));
        assert!(bad_data(&restored(&blob(TYPE_ZSET_LISTPACK, &pack(&[a(), one(b"1"), one(b"b")]))).0));
        assert!(bad_data(&restored(&blob(TYPE_ZSET_LISTPACK, &pack(&[a(), one(b"x")]))).0));
        assert!(bad_data(&restored(&blob(TYPE_ZSET_LISTPACK, &pack(&[a(), one(b"nan")]))).0));
        assert!(bad_data(&restored(&blob(TYPE_ZSET_LISTPACK, &pack(&[a(), one(b"1"), a(), one(b"2")]))).0));
        // Counts far beyond the bytes there are.
        assert!(bad_data(&restored(b"\x02\x80\xff\xff\xff\xff\x01a").0));
        assert!(bad_data(&restored(b"\x02\x81\xff\xff\xff\xff\xff\xff\xff\xff\x01a").0));
        assert!(bad_data(&restored(b"\x12\x81\xff\xff\xff\xff\xff\xff\xff\xff\x02").0));
        // Scores in any order are fine; integers may be written in binary.
        let negative_zero = (-0f64).to_le_bytes();
        let scores = [&b"\x05\x02\x01a"[..], &1f64.to_le_bytes(), b"\x01b", &negative_zero].concat();
        assert_eq!(restored(&scores).1, format!("zset {:?}", bulks(&["b", "0", "a", "1"])));
        // -0 stays -0 where Redis would not pack the set into a listpack
        // (here: a member of 65 bytes), and in a listpack that says "-0".
        let long = "x".repeat(65);
        let scores = [&b"\x05\x02\x40\x41"[..], long.as_bytes(), &negative_zero, b"\x01b", &negative_zero].concat();
        assert_eq!(restored(&scores).1, format!("zset {:?}", bulks(&["b", "-0", &long, "-0"])));
        let old = [&b"\x03\x02\x40\x41"[..], long.as_bytes(), b"\x02-0\x01b\x02-0"].concat();
        assert_eq!(restored(&old).1, format!("zset {:?}", bulks(&["b", "-0", &long, "-0"])));
        assert_eq!(restored(b"\x03\x02\x01a\x02-0\x01b\x02-0").1, format!("zset {:?}", bulks(&["a", "0", "b", "0"])));
        let text = pack(&[a(), one(b"-0"), one(b"b"), one(b"0")]);
        let (reply, value) = restored(&blob(TYPE_ZSET_LISTPACK, &text));
        assert_eq!((reply, value), (Resp::ok(), format!("zset {:?}", bulks(&["a", "-0", "b", "0"]))));
        let unordered = pack(&[a(), one(b"5"), one(b"b"), one(b"1")]);
        assert_eq!(
            restored(&blob(TYPE_ZSET_LISTPACK, &unordered)).1,
            format!("zset {:?}", bulks(&["b", "1", "a", "5"]))
        );
        assert!(ok(b"\x02\x02\xc0\x01\x01a"));

        // Listpacks: a size, a count or a back-length that is wrong, an
        // element past the end, no end marker, an unknown encoding.
        let good = pack(&[a(), one(b"bc")]);
        assert!(ok(&blob(TYPE_SET_LISTPACK, &good)));
        let altered = |change: &dyn Fn(&mut Vec<u8>)| {
            let mut bytes = good.clone();
            change(&mut bytes);
            restored(&blob(TYPE_SET_LISTPACK, &bytes)).0
        };
        assert!(bad_data(&altered(&|bytes| bytes[0] += 1)));
        assert!(bad_data(&altered(&|bytes| bytes[0] -= 1)));
        assert!(bad_data(&altered(&|bytes| bytes[4] = 3)));
        assert!(bad_data(&altered(&|bytes| bytes[4] = 1)));
        assert!(bad_data(&altered(&|bytes| bytes[8] = 3)));
        assert!(bad_data(&altered(&|bytes| bytes[9] = 0x85)));
        assert!(bad_data(&altered(&|bytes| bytes[9] = 0xf7)));
        assert!(bad_data(&altered(&|bytes| *bytes.last_mut().unwrap() = 0)));
        assert!(bad_data(&altered(&|bytes| bytes[9] = 0xff)));
        assert!(bad_data(&altered(&|bytes| bytes.truncate(6))));
        assert!(bad_data(&altered(&|bytes| bytes.clear())));
        // A count of 65535 means "not counted".
        assert_eq!(altered(&|bytes| bytes[4..6].copy_from_slice(&[0xff, 0xff])), Resp::ok());
        // Redis reads a back-length backwards while its bytes are flagged,
        // so a flag on a one-byte length passes if the byte before adds
        // nothing: after the 64-bit integer 1 (whose last byte is 0) it
        // does, after "a" it does not.
        let wide = [&b"\xf4\x01\x00\x00\x00\x00\x00\x00\x00"[..], &[0x89]].concat();
        assert!(ok(&blob(TYPE_SET_LISTPACK, &pack(&[wide, a()]))));
        assert!(bad_data(&altered(&|bytes| bytes[8] = 0x82)));

        // Intsets: a width that does not exist, a length that does not
        // match, members out of order or repeated.
        let intset = |width: u32, count: u32, members: &[u8]| {
            let blob = [&width.to_le_bytes()[..], &count.to_le_bytes(), members].concat();
            restored(&[&[TYPE_SET_INTSET, blob.len() as u8][..], &blob].concat())
        };
        let set = |members: &[&str]| format!("set {:?}", members.iter().map(|m| vec![bulk(m)]).collect::<Vec<_>>());
        assert_eq!(intset(2, 2, b"\xff\xff\x05\x00"), (Resp::ok(), set(&["5", "-1"])));
        // A wider intset than its members need is what a removal leaves.
        assert_eq!(intset(4, 1, b"\x05\x00\x00\x00"), (Resp::ok(), set(&["5"])));
        assert_eq!(intset(8, 1, b"\x00\x00\x00\x00\x00\x00\x00\x80"), (Resp::ok(), set(&["-9223372036854775808"])));
        assert!(bad_data(&intset(3, 2, b"\x05\x00\x01\x00\x02\x00").0));
        assert!(bad_data(&intset(2, 3, b"\x05\x00\x06\x00").0));
        assert!(bad_data(&intset(2, 1, b"\x05\x00\x06\x00").0));
        assert!(bad_data(&intset(2, u32::MAX, b"\x05\x00").0));
        assert!(bad_data(&intset(2, 2, b"\x05\x00\x01\x00").0));
        assert!(bad_data(&intset(2, 2, b"\x05\x00\x05\x00").0));
        assert!(bad_data(&restored(b"\x0b\x04\x02\x00\x00\x00").0));
    }

    /// Every truncation and many single-byte corruptions of every reference
    /// payload, with the checksum made right again so that the decoder is
    /// really reached: the reply is `OK` or `ERR Bad data format`, never a
    /// panic, and what was accepted is a value that dumps and reads back.
    #[test]
    fn corrupt_payloads_are_refused_or_read_but_never_crash() {
        let e = engine();
        let mut accepted = 0;
        let mut refused = 0;
        let mut feed = |body: &[u8], what: &str| {
            raw(&e, &[b"DEL", b"k", b"k2"]);
            let reply = raw(&e, &[b"RESTORE", b"k", b"0", &sealed(body)]);
            if reply == Resp::ok() {
                accepted += 1;
                let value = contents(&e, b"k");
                // A set whose every member had expired is gone once it is
                // looked at.
                if value.starts_with("none") {
                    assert!(matches!(body[0], TYPE_SET_LISTPACK_EX | TYPE_SET_METADATA), "{what}");
                    return;
                }
                let again = dump_of(&e, b"k");
                assert_eq!(raw(&e, &[b"RESTORE", b"k2", b"0", &again]), Resp::ok(), "{what}");
                assert_eq!(contents(&e, b"k2"), value, "{what}");
            } else {
                refused += 1;
                assert!(bad_data(&reply), "{what}: {reply:?}");
                assert_eq!(raw(&e, &[b"EXISTS", b"k"]), Resp::Integer(0), "{what}");
            }
        };
        for vector in VECTORS {
            let payload = hex(vector.payload);
            let body = &payload[..payload.len() - FOOTER_LEN];
            for len in 0..body.len() {
                feed(&body[..len], &format!("{} cut to {len}", vector.name));
            }
            for at in 0..body.len() {
                let old = body[at];
                let mut values = vec![0, 1, 2, 0x3f, 0x40, 0x7f, 0x80, 0x81, 0xc0, 0xc3, 0xf0, 0xf4, 0xfe, 0xff];
                values.extend([old ^ 1, old ^ 0x80, old.wrapping_add(1), old.wrapping_sub(1)]);
                if body.len() < 48 {
                    values = (0..=255).collect();
                }
                for value in values {
                    let mut corrupt = body.to_vec();
                    corrupt[at] = value;
                    feed(&corrupt, &format!("{} with byte {at} = {value:#04x}", vector.name));
                }
            }
            // Bytes put in and taken out.
            for at in 0..body.len() {
                let mut longer = body.to_vec();
                longer.insert(at, 0xff);
                feed(&longer, &format!("{} with 0xff put in at {at}", vector.name));
                let mut shorter = body.to_vec();
                shorter.remove(at);
                feed(&shorter, &format!("{} without byte {at}", vector.name));
            }
        }
        // Vector set (`RDB_TYPE_MODULE_2` `vectorset`) payloads across all
        // quantizations, attributes, and `REDUCE` projections.
        let vset_engine = engine();
        for line in [
            "VADD vq8 VALUES 3 1 2 3 a",
            "VADD vq8 VALUES 3 3 2 1 b SETATTR {\"x\":5}",
            "VADD vf32 VALUES 2 1 0 a NOQUANT M 8",
            "VADD vf32 VALUES 2 0 1 b NOQUANT M 8",
            "VADD vbin VALUES 5 1 -2 3 0 -0.5 a BIN",
            "VADD vproj REDUCE 2 VALUES 4 1 2 3 4 a NOQUANT",
        ] {
            assert!(!matches!(run(&vset_engine, line), Resp::Error(_)));
        }
        for name in ["vq8", "vf32", "vbin", "vproj"] {
            let payload = dump_of(&vset_engine, name.as_bytes());
            let body = &payload[..payload.len() - FOOTER_LEN];
            for len in 0..body.len() {
                feed(&body[..len], &format!("{name} cut to {len}"));
            }
            for at in 0..body.len() {
                let old = body[at];
                for value in [0, 1, 2, 5, 0x3f, 0x40, 0x7f, 0x80, 0x81, 0xc0, 0xc3, 0xff, old ^ 1, old ^ 0x80, old.wrapping_add(1)] {
                    let mut corrupt = body.to_vec();
                    corrupt[at] = value;
                    feed(&corrupt, &format!("{name} with byte {at} = {value:#04x}"));
                }
            }
            for at in 0..body.len() {
                let mut longer = body.to_vec();
                longer.insert(at, 0xff);
                feed(&longer, &format!("{name} with 0xff put in at {at}"));
                let mut shorter = body.to_vec();
                shorter.remove(at);
                feed(&shorter, &format!("{name} without byte {at}"));
            }
        }
        // Both happen: the test is not vacuous either way.
        assert!(accepted > 1_000 && refused > 10_000, "{accepted} accepted, {refused} refused");
    }

    /// A journaled engine on a fresh directory, which is removed on drop.
    struct Journaled {
        dir: std::path::PathBuf,
    }

    impl Journaled {
        fn new(tag: &str) -> Journaled {
            let name = format!("cachyon-dump-{tag}-{}", std::process::id());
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

    /// RESTORE is logged with its deadline made absolute (or as the DEL it
    /// amounted to): replayed later, with the clock at zero, every key must
    /// come back with the value and the expiry it had. A RESTORE that fails
    /// or creates nothing is not logged.
    #[test]
    fn restore_replays_from_the_journal() {
        let dir = Journaled::new("replay");
        let (e, journal) = dir.open();
        let records = || journal.dir().wal().stats().records;
        let hello = sealed(b"\x00\x05hello");
        let list = hex("12010210100000000300816102816202816302ff11005fa2ae9879381022");
        let deadline = (NOW + 60_000).to_string();
        for line in ["SET old v", "RPUSH typed a", "SET doomed v", "SET dying v PX 10"] {
            assert_eq!(run_at(&e, NOW, line).to_bytes()[0], if line.starts_with('R') { b':' } else { b'+' });
        }
        for args in [
            &[&b"plain"[..], b"0", &hello][..],
            &[b"relative", b"5000", &hello],
            &[b"absolute", deadline.as_bytes(), &list, b"ABSTTL"],
            &[b"old", b"7000", &list, b"REPLACE", b"IDLETIME", b"9"],
            &[b"typed", b"0", &hello, b"REPLACE", b"FREQ", b"3"],
            // Deletes the key it would have replaced.
            &[b"doomed", b"1", &hello, b"REPLACE", b"ABSTTL"],
        ] {
            let mut command: Vec<&[u8]> = vec![b"RESTORE"];
            command.extend_from_slice(args);
            assert_eq!(raw_at(&e, NOW, &command), Resp::ok(), "{args:?}");
        }
        // Over a key that has expired but is still there.
        let later = NOW + 1_000;
        assert_eq!(raw_at(&e, later, &[b"RESTORE", b"dying", b"2000", &hello]), Resp::ok());
        let logged = records();
        for args in [
            &[&b"plain"[..], b"0", &hello][..],
            &[b"fresh", b"0", b"garbagegarbage"],
            &[b"fresh", b"0", &sealed(b"\x02\x05")],
            &[b"fresh", b"-1", &hello],
            &[b"fresh", b"1", &hello, b"ABSTTL"],
            &[b"fresh", b"1", &hello, b"ABSTTL", b"REPLACE"],
            &[b"fresh", b"0", &hello, b"BOGUS"],
        ] {
            let mut command: Vec<&[u8]> = vec![b"RESTORE"];
            command.extend_from_slice(args);
            raw_at(&e, later, &command);
            assert_eq!(records(), logged, "{args:?}");
        }
        raw_at(&e, later, &[b"DUMP", b"plain"]);
        assert_eq!(records(), logged);

        // Read back well after the replay would have counted the TTLs anew.
        let now = later + 500;
        let everything = |e: &Engine| -> Vec<String> {
            ["plain", "relative", "absolute", "old", "typed", "doomed", "dying", "fresh"]
                .iter()
                .map(|key| {
                    let args: Vec<Bytes> = vec![Bytes::from_static(b"PEXPIRETIME"), Bytes::from(*key)];
                    let expiry = e.execute_at(&args, now);
                    let value = match run_at(e, now, &format!("TYPE {key}")) {
                        Resp::Simple(kind) if kind.as_ref() == b"list" => run_at(e, now, &format!("LRANGE {key} 0 -1")),
                        Resp::Simple(kind) if kind.as_ref() == b"string" => run_at(e, now, &format!("GET {key}")),
                        other => other,
                    };
                    format!("{key} = {value:?} until {expiry:?}")
                })
                .collect()
        };
        let before = everything(&e);
        assert_eq!(before[1], format!("relative = {:?} until {:?}", bulk("hello"), Resp::Integer((NOW + 5_000) as i64)));
        assert_eq!(before[3], format!("old = {:?} until {:?}", bulks(&["a", "b", "c"]), Resp::Integer((NOW + 7_000) as i64)));
        assert_eq!(before[5], format!("doomed = {:?} until {:?}", Resp::simple("none"), Resp::Integer(-2)));
        assert_eq!(before[6], format!("dying = {:?} until {:?}", bulk("hello"), Resp::Integer((later + 2_000) as i64)));
        journal.close().unwrap();
        drop((e, journal));
        let (recovered, journal) = dir.open();
        journal.close().unwrap();
        assert_eq!(everything(&recovered), before);
    }

    #[test]
    fn vector_sets_dump_and_restore_as_redis_module2() {
        // Construct a Redis 8.12.2 `RDB_TYPE_MODULE_2` (`0x07`) `vectorset`
        // (encver 0) payload directly from the wire specification for a 2-node
        // Q8 set (`b` added first as uid=1 with attr, `a` added second as uid=2,
        // written in rax lexicographical order `"a"` then `"b"`).
        let mut body = vec![TYPE_MODULE_2];
        write_len(&mut body, VECTORSET_MODULE_ID);
        assert_eq!(&body[..10], b"\x07\x81\xbd\xe7-\xa2\xbb\x1e\xb4\x00");

        let u = |out: &mut Vec<u8>, v: u64| {
            write_len(out, MODULE_OPCODE_UINT);
            write_len(out, v);
        };
        let s = |out: &mut Vec<u8>, bytes: &[u8]| {
            write_len(out, MODULE_OPCODE_STRING);
            write_string(out, bytes);
        };

        // Header: dim=3, num_elements=2, m=16 | Q8(1), extra_flags=HAS_ATTRIBUTES(0x2).
        u(&mut body, 3);
        u(&mut body, 2);
        u(&mut body, (16 << 8) | 1);
        u(&mut body, 0x2);

        // Node `"a"` (uid=2, vector=[1, 2, 3] => Q8 [42, 85, 127], l2=0x406f7751, range=0x3f4d41b2).
        let dist_ab: f32 = 1.0 - (42.0 * 127.0 + 85.0 * 85.0 + 127.0 * 42.0) * (0.8017837 / 127.0) * (0.8017837 / 127.0);
        let worst_word = u64::from(dist_ab.to_bits()) << 32;
        let q8_scale_word: u64 = (0x3f4d_41b2u64 << 32) | 0x406f_7751u64;

        s(&mut body, b"a");
        s(&mut body, b"");
        s(&mut body, &[42, 85, 127]);
        u(&mut body, 7); // word_count: 2 + (3 + 1) + 1
        u(&mut body, 2); // uid = 2 (newer than b)
        u(&mut body, 1 << 24); // level = 0
        u(&mut body, 1); // num_links = 1
        u(&mut body, 32); // max_links = 2 * 16
        u(&mut body, 1); // neighbor_uid = 1 ("b")
        u(&mut body, worst_word);
        u(&mut body, q8_scale_word);

        // Node `"b"` (uid=1, vector=[3, 2, 1] => Q8 [127, 85, 42], attr={"x":5}).
        s(&mut body, b"b");
        s(&mut body, b"{\"x\":5}");
        s(&mut body, &[127, 85, 42]);
        u(&mut body, 7);
        u(&mut body, 1); // uid = 1
        u(&mut body, 1 << 24);
        u(&mut body, 1);
        u(&mut body, 32);
        u(&mut body, 2); // neighbor_uid = 2 ("a")
        u(&mut body, worst_word);
        u(&mut body, q8_scale_word);

        write_len(&mut body, MODULE_OPCODE_EOF);
        let payload = sealed(&body);

        let e = engine();
        assert_eq!(raw(&e, &[b"RESTORE", b"q8", b"0", &payload]), Resp::ok());
        assert_eq!(run(&e, "TYPE q8"), Resp::simple("vectorset"));
        assert_eq!(run(&e, "VCARD q8"), Resp::Integer(2));
        assert_eq!(run(&e, "VDIM q8"), Resp::Integer(3));
        assert_eq!(run(&e, "VRANGE q8 - +"), bulks(&["a", "b"]));
        assert_eq!(run(&e, "VGETATTR q8 a"), Resp::Null);
        assert_eq!(run(&e, "VGETATTR q8 b"), bulk("{\"x\":5}"));
        // Round-trip DUMP -> RESTORE reverses the linked list once (matching
        // Redis's head-insertion on RESTORE), so a second DUMP reproduces the
        // exact original payload byte-for-byte.
        let redumped = dump_of(&e, b"q8");
        assert_eq!(redumped[0], TYPE_MODULE_2);
        assert_eq!(&redumped[1..10], b"\x81\xbd\xe7-\xa2\xbb\x1e\xb4\x00");
        assert_eq!(raw(&e, &[b"RESTORE", b"q8_copy", b"0", &redumped]), Resp::ok());
        assert_eq!(contents(&e, b"q8_copy"), contents(&e, b"q8"));
        assert_eq!(dump_of(&e, b"q8_copy"), payload);

        // EVAL round-trip and VINFO extraction (as in tests/compat/vectors.txt).
        assert_eq!(
            raw(&e, &[b"EVAL", b"local d = redis.call('DUMP', 'q8'); return redis.call('RESTORE', 'q8_lua', 0, d)", b"0"]),
            Resp::ok()
        );
        assert_eq!(
            raw(&e, &[b"EVAL", b"local t = redis.call('VINFO', 'q8_lua'); return {t[2], t[4], t[6], t[8], t[10], t[14], t[18]}", b"0"]),
            Resp::Array(vec![
                Resp::simple("int8"),
                Resp::Integer(16),
                Resp::Integer(3),
                Resp::Integer(0),
                Resp::Integer(2),
                Resp::Integer(1),
                Resp::Integer(2),
            ])
        );

        // Verify DEBUG OBJECT works on a vector set key now that DUMP succeeds.
        let debug_args = [
            Bytes::from_static(b"DEBUG"),
            Bytes::from_static(b"OBJECT"),
            Bytes::from_static(b"q8"),
        ];
        match crate::diagnostics::debug(&e, 0, &debug_args, true, false) {
            Ok(Resp::Simple(line)) => {
                let text = String::from_utf8(line.to_vec()).unwrap();
                let expected_len = format!("serializedlength:{}", redumped.len() - 11);
                assert!(text.contains("encoding:raw"), "{text}");
                assert!(text.contains(&expected_len), "{text}");
            }
            other => panic!("expected DEBUG OBJECT status, got {other:?}"),
        }

        // Verify `REDUCE` projection dump emits Redis 8.12.2's exact 32-byte
        // Hadamard matrix `[0.5, 0.5, 0.5, 0.5, 0.5, -0.5, 0.5, -0.5]` for
        // `proj_input=4, dim=2`, and also verify custom stored projection matrices!
        run(&e, "VADD vp REDUCE 2 VALUES 4 1 2 3 4 a NOQUANT");
        let vp_dump = dump_of(&e, b"vp");
        let mut vp_reader = Reader { data: &vp_dump[1..] };
        assert_eq!(vp_reader.plain_len().unwrap(), VECTORSET_MODULE_ID);
        assert_eq!(vp_reader.module_uint().unwrap(), 2); // dim
        assert_eq!(vp_reader.module_uint().unwrap(), 1); // num_elements
        assert_eq!(vp_reader.module_uint().unwrap(), 16 << 8); // m=16, F32(0)
        assert_eq!(vp_reader.module_uint().unwrap(), 0x1); // HAS_PROJECTION
        assert_eq!(vp_reader.module_uint().unwrap(), 4); // proj_input
        let matrix_blob = vp_reader.module_string().unwrap();
        assert_eq!(
            matrix_blob.as_ref(),
            b"\x00\x00\x00?\x00\x00\x00?\x00\x00\x00?\x00\x00\x00?\x00\x00\x00?\x00\x00\x00\xbf\x00\x00\x00?\x00\x00\x00\xbf"
        );

        // Custom projection matrix restored from RDB is used by VADD, VSIM, and DUMP.
        let custom_matrix: [f32; 8] = [1.0, 0.0, 0.0, 0.0, 0.0, 0.0, 0.0, 1.0];
        let custom_bytes: Vec<u8> = custom_matrix.iter().flat_map(|v| v.to_le_bytes()).collect();
        let mut custom_body = vec![TYPE_MODULE_2];
        write_len(&mut custom_body, VECTORSET_MODULE_ID);
        u(&mut custom_body, 2); // dim = 2
        u(&mut custom_body, 1); // num_elements = 1
        u(&mut custom_body, 16 << 8); // m = 16, F32
        u(&mut custom_body, 0x1); // HAS_PROJECTION
        u(&mut custom_body, 4); // proj_input = 4
        s(&mut custom_body, &custom_bytes);
        s(&mut custom_body, b"e1");
        let e1_vec: Vec<u8> = [1.0f32, 0.0f32].iter().flat_map(|v| v.to_le_bytes()).collect();
        s(&mut custom_body, &e1_vec);
        u(&mut custom_body, 6);
        u(&mut custom_body, 1);
        u(&mut custom_body, 1 << 24);
        u(&mut custom_body, 0);
        u(&mut custom_body, 32);
        u(&mut custom_body, 0);
        u(&mut custom_body, u64::from(1.0f32.to_bits()));
        write_len(&mut custom_body, MODULE_OPCODE_EOF);

        assert_eq!(raw(&e, &[b"RESTORE", b"custom_proj", b"0", &sealed(&custom_body)]), Resp::ok());
        // Under custom_matrix, [0, 99, 88, 2] projects to [0, 2]!
        assert_eq!(run(&e, "VADD custom_proj REDUCE 2 VALUES 4 0 99 88 2 e2 NOQUANT"), Resp::Integer(1));
        assert_eq!(run(&e, "VEMB custom_proj e2"), bulks(&["0", "2"]));
        assert_eq!(run(&e, "VSIM custom_proj VALUES 4 0 50 60 1 COUNT 1 TRUTH"), bulks(&["e2"]));
        let custom_redump = dump_of(&e, b"custom_proj");
        assert_eq!(raw(&e, &[b"RESTORE", b"custom_proj2", b"0", &custom_redump]), Resp::ok());
        assert_eq!(contents(&e, b"custom_proj2"), contents(&e, b"custom_proj"));

        // Multi-layer F32 and multi-word Bin round-trips.
        for i in 0..80 {
            run(&e, &format!("VADD bigf32 VALUES 4 {} {} {} 1 n{i} NOQUANT M 4", i + 1, i % 7, i % 5));
            let vals: String = (0..70).map(|j| if (i + j) % 2 == 0 { " 1" } else { " -1" }).collect();
            run(&e, &format!("VADD bigbin VALUES 70{vals} b{i} BIN M 4"));
        }
        for key in ["bigf32", "bigbin"] {
            let d = dump_of(&e, key.as_bytes());
            let copy = format!("{key}_copy");
            let copy2 = format!("{key}_copy2");
            assert_eq!(raw(&e, &[b"RESTORE", copy.as_bytes(), b"0", &d]), Resp::ok());
            assert_eq!(contents(&e, copy.as_bytes()), contents(&e, key.as_bytes()));
            let d2 = dump_of(&e, copy.as_bytes());
            assert_eq!(raw(&e, &[b"RESTORE", copy2.as_bytes(), b"0", &d2]), Resp::ok());
            assert_eq!(dump_of(&e, copy2.as_bytes()), d);
        }
    }

    #[test]
    fn restore_refuses_malformed_vector_sets() {
        let u = |out: &mut Vec<u8>, v: u64| {
            write_len(out, MODULE_OPCODE_UINT);
            write_len(out, v);
        };
        let s = |out: &mut Vec<u8>, bytes: &[u8]| {
            write_len(out, MODULE_OPCODE_STRING);
            write_string(out, bytes);
        };
        // Minimal valid 1-node Q8 set (dim=2, m=4).
        let base = |mod_id: u64, dim: u64, count: u64, flags: u64, extra: u64| {
            let mut b = vec![TYPE_MODULE_2];
            write_len(&mut b, mod_id);
            u(&mut b, dim);
            u(&mut b, count);
            u(&mut b, flags);
            u(&mut b, extra);
            b
        };
        let add_node = |b: &mut Vec<u8>, name: &[u8], vec_bytes: &[u8], uid: u64, level: u64, links: &[(&[u64], u64, u64)]| {
            s(b, name);
            s(b, vec_bytes);
            let wc = 2 + links.iter().map(|(l, _, _)| 3 + l.len()).sum::<usize>() + 1;
            u(b, wc as u64);
            u(b, uid);
            u(b, (1 << 24) | level);
            for (neighbors, max_l, worst) in links {
                u(b, neighbors.len() as u64);
                u(b, *max_l);
                for &n in *neighbors {
                    u(b, n);
                }
                u(b, *worst);
            }
            u(b, u64::from(1.0f32.to_bits()));
        };

        let mut valid = base(VECTORSET_MODULE_ID, 2, 1, (4 << 8) | 1, 0);
        add_node(&mut valid, b"a", &[127, 0], 1, 0, &[(&[], 8, 0)]);
        write_len(&mut valid, MODULE_OPCODE_EOF);
        assert_eq!(restored(&valid).0, Resp::ok());

        // Wrong module name, wrong encver, missing EOF.
        let mut wrong_encver = base(VECTORSET_MODULE_ID | 1, 2, 1, (4 << 8) | 1, 0);
        add_node(&mut wrong_encver, b"a", &[127, 0], 1, 0, &[(&[], 8, 0)]);
        write_len(&mut wrong_encver, MODULE_OPCODE_EOF);
        assert!(bad_data(&restored(&wrong_encver).0));

        let mut wrong_mod = base(0x1234_5678_9abc_dc00, 2, 1, (4 << 8) | 1, 0);
        add_node(&mut wrong_mod, b"a", &[127, 0], 1, 0, &[(&[], 8, 0)]);
        write_len(&mut wrong_mod, MODULE_OPCODE_EOF);
        assert!(bad_data(&restored(&wrong_mod).0));

        let mut no_eof = valid[..valid.len() - 1].to_vec();
        write_len(&mut no_eof, MODULE_OPCODE_UINT);
        assert!(bad_data(&restored(&no_eof).0));

        // Invalid header fields: dim=0, huge dim, count=0, huge count, bad quant, bad M, bad extra_flags.
        for bad_hdr in [
            base(VECTORSET_MODULE_ID, 0, 1, (4 << 8) | 1, 0),
            base(VECTORSET_MODULE_ID, u64::MAX, 1, (4 << 8) | 1, 0),
            base(VECTORSET_MODULE_ID, 2, 0, (4 << 8) | 1, 0),
            base(VECTORSET_MODULE_ID, 2, u64::MAX, (4 << 8) | 1, 0),
            base(VECTORSET_MODULE_ID, 2, 1_000_000, (4 << 8) | 1, 0),
            base(VECTORSET_MODULE_ID, 2, 1, (4 << 8) | 3, 0),
            base(VECTORSET_MODULE_ID, 2, 1, (3 << 8) | 1, 0),
            base(VECTORSET_MODULE_ID, 2, 1, (4097 << 8) | 1, 0),
            base(VECTORSET_MODULE_ID, 2, 1, (4 << 8) | 1, 0x4),
        ] {
            let mut b = bad_hdr;
            add_node(&mut b, b"a", &[127, 0], 1, 0, &[(&[], 8, 0)]);
            write_len(&mut b, MODULE_OPCODE_EOF);
            assert!(bad_data(&restored(&b).0));
        }

        // Bad node fields: uid=0, level > MAX_LEVEL, wrong raw_vec len, bad max_links, bad worst_idx, self-link.
        for (vec_bytes, uid, level, links) in [
            (&[127u8, 0][..], 0u64, 0u64, vec![(&[][..], 8u64, 0u64)]),
            (&[127, 0], 1, 17, vec![(&[][..], 8, 0); 18]),
            (&[127], 1, 0, vec![(&[][..], 8, 0)]),
            (&[127, 0], 1, 0, vec![(&[][..], 4, 0)]),
            (&[127, 0], 1, 0, vec![(&[][..], 8, 1)]),
            (&[127, 0], 1, 0, vec![(&[1u64][..], 8, 0)]),
            (&[127, 0], 1, 0, vec![(&[99u64][..], 8, 0)]),
        ] {
            let mut b = base(VECTORSET_MODULE_ID, 2, 1, (4 << 8) | 1, 0);
            add_node(&mut b, b"a", vec_bytes, uid, level, &links);
            write_len(&mut b, MODULE_OPCODE_EOF);
            assert!(bad_data(&restored(&b).0));
        }

        // Non-zero unused tail bits in Quant::Bin (dim=5, byte has bit 5 set).
        let mut bad_bin = base(VECTORSET_MODULE_ID, 5, 1, (4 << 8) | 2, 0);
        add_node(&mut bad_bin, b"a", &(1u64 << 5).to_le_bytes(), 1, 0, &[(&[], 8, 0)]);
        write_len(&mut bad_bin, MODULE_OPCODE_EOF);
        assert!(bad_data(&restored(&bad_bin).0));

        // Duplicate name, duplicate uid, and one-way link in a 2-node set.
        for (name2, uid2, links1, links2) in [
            (&b"a"[..], 2u64, &[1u64][..], &[2u64][..]), // self-links + dup name
            (b"a", 2, &[], &[]),                         // duplicate name
            (b"b", 1, &[], &[]),                         // duplicate uid
            (b"b", 2, &[2], &[]),                        // one-way link 1 -> 2 without 2 -> 1
        ] {
            let mut b = base(VECTORSET_MODULE_ID, 2, 2, (4 << 8) | 1, 0);
            add_node(&mut b, b"a", &[127, 0], 1, 0, &[(links1, 8, 0)]);
            add_node(&mut b, name2, &[0, 127], uid2, 0, &[(links2, 8, 0)]);
            write_len(&mut b, MODULE_OPCODE_EOF);
            assert!(bad_data(&restored(&b).0));
        }
    }

    #[test]
    fn commands_of_other_modules_are_not_claimed() {
        let store = Store::new(1);
        assert!(dispatch(&store, b"DUMPS", &[], NOW).is_none());
        assert!(dispatch(&store, b"RESTORE-ASKING", &[], NOW).is_some());
    }
}
