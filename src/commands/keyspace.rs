//! Remaining string, key-space and server commands.
//!
//! Strings: APPEND, GETSET, SETNX, SETEX, MGET, MSET, DIGEST.
//! Key space: TYPE, RENAME, KEYS, SCAN, FLUSHDB, FLUSHALL, UNLINK, TOUCH.
//! Expiry: EXPIREAT, PEXPIREAT, EXPIRETIME, PEXPIRETIME.
//! Server: SELECT, INFO, CLIENT.

use crate::engine::{
    c_str, deadline, error_from_bytes, invalid_expire, parse_i64, wrong_arity, Reply, NOT_INTEGER,
    SYNTAX, WRONG_TYPE,
};
use crate::resp::Resp;
use crate::store::Store;
use crate::value::{Value, ValueRef};
use bytes::{Bytes, BytesMut};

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
        b"MSET" => mset(store, args),
        b"DIGEST" => digest_cmd(store, args, now),
        b"TYPE" => type_cmd(store, args, now),
        b"RENAME" => rename(store, args, now),
        b"KEYS" => keys(store, args, now),
        b"SCAN" => scan(store, args, now),
        b"FLUSHDB" | b"FLUSHALL" => flush(store, args),
        b"UNLINK" => unlink(store, args, now),
        b"TOUCH" => touch(store, args, now),
        b"EXPIREAT" => expireat("expireat", store, args, 1000, now),
        b"PEXPIREAT" => expireat("pexpireat", store, args, 1, now),
        b"EXPIRETIME" => expiretime("expiretime", store, args, 1000, now),
        b"PEXPIRETIME" => expiretime("pexpiretime", store, args, 1, now),
        b"SELECT" => select(args),
        b"INFO" => info(store, args, now),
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
    let old = match shard.get(key, now) {
        None => Resp::Null,
        Some(ValueRef::String(old)) => Resp::Bulk(Bytes::copy_from_slice(old)),
        Some(_) => return Err(Resp::error(WRONG_TYPE)),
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
    store
        .lock(key)
        .set_string(key, value, Some(expires_at));
    Ok(Resp::ok())
}

/// `MGET key [key ...]`: null for a key that is missing or not a string.
fn mget(store: &Store, keys: &[Bytes], now: u64) -> Reply {
    if keys.is_empty() {
        return Err(wrong_arity("mget"));
    }
    let mut locked = store.lock_many(keys);
    let values = keys
        .iter()
        .map(|key| match locked.shard(key).get(key, now) {
            Some(ValueRef::String(value)) => Resp::Bulk(Bytes::copy_from_slice(value)),
            _ => Resp::Null,
        })
        .collect();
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
fn mset(store: &Store, args: &[Bytes]) -> Reply {
    if args.is_empty() || !args.len().is_multiple_of(2) {
        return Err(wrong_arity("mset"));
    }
    let keys: Vec<&Bytes> = args.iter().step_by(2).collect();
    let mut locked = store.lock_many(&keys);
    for pair in args.chunks_exact(2) {
        locked
            .shard(&pair[0])
            .set_string(&pair[0], &pair[1], None);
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
    if let Some(value) = locked.shard(from).remove(from, now) {
        locked.shard(to).set(to, value, expires_at);
    }
    Ok(Resp::ok())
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

/// `FLUSHDB [ASYNC|SYNC]` and `FLUSHALL [ASYNC|SYNC]`. There is one database
/// and clearing it is always synchronous, so both commands and both modes do
/// the same thing.
fn flush(store: &Store, args: &[Bytes]) -> Reply {
    match args {
        [] => {}
        [mode]
            if c_str(mode).eq_ignore_ascii_case(b"ASYNC")
                || c_str(mode).eq_ignore_ascii_case(b"SYNC") => {}
        _ => return Err(Resp::error(SYNTAX)),
    }
    store.clear();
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

/// `SELECT index`: only database 0 exists.
fn select(args: &[Bytes]) -> Reply {
    let [index] = args else {
        return Err(wrong_arity("select"));
    };
    match parse_i64(index) {
        Some(0) => Ok(Resp::ok()),
        Some(index) if i32::try_from(index).is_err() => Err(Resp::error(
            "ERR value is out of range, value must between -2147483648 and 2147483647",
        )),
        Some(_) => Err(Resp::error("ERR DB index is out of range")),
        None => Err(Resp::error("ERR value is not an integer or out of range")),
    }
}

/// `INFO [section ...]`: with no argument (or `default`, `all` or
/// `everything`) every section; otherwise the named ones. Unknown section
/// names are ignored, as in Redis.
fn info(store: &Store, args: &[Bytes], now: u64) -> Reply {
    let wanted: Vec<Vec<u8>> = args.iter().map(|arg| arg.to_ascii_lowercase()).collect();
    let everything = wanted.is_empty()
        || wanted
            .iter()
            .any(|name| matches!(name.as_slice(), b"default" | b"all" | b"everything"));
    let wants = |section: &str| everything || wanted.iter().any(|name| name == section.as_bytes());

    let mut sections: Vec<String> = Vec::new();
    if wants("server") {
        sections.push(format!(
            "# Server\r\n\
             redis_version:{REDIS_VERSION}\r\n\
             redis_mode:standalone\r\n\
             cachyon_version:{}\r\n\
             os:{} {}\r\n\
             arch_bits:{}\r\n\
             process_id:{}\r\n",
            env!("CARGO_PKG_VERSION"),
            std::env::consts::OS,
            std::env::consts::ARCH,
            usize::BITS,
            std::process::id(),
        ));
    }
    if wants("keyspace") {
        let mut section = String::from("# Keyspace\r\n");
        let (keys, expires) = store.key_counts(now);
        if keys > 0 {
            section.push_str(&format!("db0:keys={keys},expires={expires},avg_ttl=0\r\n"));
        }
        sections.push(section);
    }
    Ok(Resp::bulk(sections.join("\r\n")))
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
    let name = c_str(subcommand);
    let name = &name[..name.len().min(128)];
    let message = [b"ERR unknown subcommand '", name, b"'. Try CLIENT HELP."].concat();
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
        store.lock(b"z").set(b"z", Value::ZSet(zset), None);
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
        for index in ["1", "15", "16", "-1", "2147483647"] {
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
    fn info_keyspace_counts_live_keys_and_expiries() {
        let e = engine();
        assert_eq!(info_text(&e, NOW, "INFO keyspace"), "# Keyspace\r\n");
        run(&e, "MSET a 1 b 2 c 3");
        run(&e, "SET d 4 EX 100");
        run(&e, "SET e 5 PX 50");
        assert_eq!(
            info_text(&e, NOW, "INFO keyspace"),
            "# Keyspace\r\ndb0:keys=5,expires=2,avg_ttl=0\r\n"
        );
        // An expired key counts for neither number, swept or not.
        assert_eq!(
            info_text(&e, NOW + 50, "INFO KEYSPACE"),
            "# Keyspace\r\ndb0:keys=4,expires=1,avg_ttl=0\r\n"
        );
        run(&e, "PERSIST d");
        assert_eq!(
            info_text(&e, NOW + 50, "INFO Keyspace"),
            "# Keyspace\r\ndb0:keys=4,expires=0,avg_ttl=0\r\n"
        );
        run_at(&e, NOW + 50, "FLUSHALL");
        assert_eq!(info_text(&e, NOW + 50, "INFO keyspace"), "# Keyspace\r\n");
    }

    #[test]
    fn info_section_arguments() {
        let e = engine();
        run(&e, "SET a 1");
        let everything = info_text(&e, NOW, "INFO");
        for all in ["INFO all", "INFO DEFAULT", "INFO everything", "INFO keyspace all"] {
            assert_eq!(info_text(&e, NOW, all), everything, "{all}");
        }
        assert_eq!(info_text(&e, NOW, "INFO server keyspace"), everything);
        assert_eq!(info_text(&e, NOW, "INFO keyspace server"), everything);
        let server = info_text(&e, NOW, "INFO server");
        assert!(server.starts_with("# Server\r\n") && !server.contains("# Keyspace"));
        assert!(server.ends_with("\r\n") && !server.ends_with("\r\n\r\n"));
        assert_eq!(info_text(&e, NOW, "INFO SERVER server"), server);
        assert_eq!(
            info_text(&e, NOW, "INFO keyspace bogus"),
            "# Keyspace\r\ndb0:keys=1,expires=0,avg_ttl=0\r\n"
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
}
