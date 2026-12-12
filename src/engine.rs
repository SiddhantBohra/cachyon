//! Command dispatch and execution.

use crate::commands;
use crate::journal::Journal;
use crate::persist::Ticket;
use crate::resp::Resp;
use crate::store::{now_ms, Store};
use crate::value::{Value, ValueRef};
use bytes::{Bytes, BytesMut};
use std::sync::Arc;
use std::time::{SystemTime, UNIX_EPOCH};

/// A command either produces a reply or fails with an error reply; using
/// `Result` lets handlers bail out with `?`.
pub(crate) type Reply = Result<Resp, Resp>;

pub(crate) const WRONG_TYPE: &str = "WRONGTYPE Operation against a key holding the wrong kind of value";
pub(crate) const NOT_INTEGER: &str = "ERR value is not an integer or out of range";
pub(crate) const SYNTAX: &str = "ERR syntax error";

/// What Redis says when an INCRBYFLOAT operand or sum is infinite.
const INCREMENT_NOT_FINITE: &str = "ERR increment would produce NaN or Infinity";

/// What Redis says when a value INCRBYFLOAT reads is not a number.
const NOT_FLOAT: &str = "ERR value is not a valid float";

/// What Redis says when a condition is given to DELEX for a key that does
/// not hold a string.
const CONDITION_NOT_STRING: &str = "ERR Key should be of string type if conditions are specified";

/// Redis refuses to build a string longer than this (`proto-max-bulk-len`).
const MAX_STRING_LEN: usize = 512 * 1024 * 1024;

/// Longest command name the dispatcher can recognise. Longer names cannot
/// name a command, so they are reported as unknown without being copied.
const MAX_COMMAND_NAME: usize = 32;

/// Executes commands against a [`Store`], logging their changes to a
/// [`Journal`] if one is installed.
pub struct Engine {
    store: Store,
    journal: Option<Arc<Journal>>,
}

impl Default for Engine {
    fn default() -> Engine {
        Engine::new(Store::with_default_shards())
    }
}

impl Engine {
    pub fn new(store: Store) -> Engine {
        Engine {
            store,
            journal: None,
        }
    }

    pub fn store(&self) -> &Store {
        &self.store
    }

    /// From now on, log every change to `journal` (see [`crate::journal`]).
    pub fn set_journal(&mut self, journal: Arc<Journal>) {
        self.store.set_hooks(Arc::clone(&journal) as _);
        self.journal = Some(journal);
    }

    pub fn journal(&self) -> Option<&Arc<Journal>> {
        self.journal.as_ref()
    }

    /// Run one command (name followed by its arguments) at the current time.
    /// With a journal, returns once the command's changes are durable.
    pub fn execute(&self, args: &[Bytes]) -> Resp {
        self.execute_at(args, now_ms())
    }

    /// Run one command as if the wall clock read `now` (milliseconds since the
    /// Unix epoch). With a journal, returns once the command's changes are
    /// durable.
    pub fn execute_at(&self, args: &[Bytes], now: u64) -> Resp {
        match &self.journal {
            None => self.dispatch(args, now),
            Some(journal) => {
                let (reply, ticket) = journal.record(args, now, || self.dispatch(args, now));
                if let Some(ticket) = ticket {
                    journal.wait_blocking(ticket);
                }
                reply
            }
        }
    }

    /// Run one command at the current time without waiting for its changes
    /// to be durable: the reply must not be sent before
    /// [`durable`](Engine::durable) has returned for the ticket.
    pub fn execute_deferred(&self, args: &[Bytes]) -> (Resp, Option<Ticket>) {
        let now = now_ms();
        match &self.journal {
            None => (self.dispatch(args, now), None),
            Some(journal) => journal.record(args, now, || self.dispatch(args, now)),
        }
    }

    /// Wait until the changes behind `ticket` (from
    /// [`execute_deferred`](Engine::execute_deferred); the largest of several
    /// covers them all) are durable.
    pub async fn durable(&self, ticket: Option<Ticket>) {
        if let (Some(ticket), Some(journal)) = (ticket, &self.journal) {
            journal.wait(ticket).await;
        }
    }

    fn dispatch(&self, args: &[Bytes], now: u64) -> Resp {
        let Some((name, rest)) = args.split_first() else {
            return Resp::error("ERR empty command");
        };
        // Command names are short: upper-case into a stack buffer instead of
        // allocating one String per command just to dispatch it.
        let mut buffer = [0u8; MAX_COMMAND_NAME];
        let upper: &[u8] = match buffer.get_mut(..name.len()) {
            Some(slot) => {
                slot.copy_from_slice(name);
                slot.make_ascii_uppercase();
                slot
            }
            None => b"",
        };
        let reply = match upper {
            b"PING" => self.ping(rest),
            b"ECHO" => self.echo(rest),
            b"COMMAND" => Ok(Resp::Array(Vec::new())),
            b"SET" => self.set(rest, now),
            b"PSETEX" => self.psetex(rest, now),
            b"GET" => self.get(rest, now),
            b"GETDEL" => self.getdel(rest, now),
            b"GETEX" => self.getex(rest, now),
            b"STRLEN" => self.strlen(rest, now),
            b"GETRANGE" => self.getrange("getrange", rest, now),
            b"SUBSTR" => self.getrange("substr", rest, now),
            b"SETRANGE" => self.setrange(rest, now),
            b"DEL" => self.del(rest, now),
            b"DELEX" => self.delex(rest, now),
            b"EXISTS" => self.exists(rest, now),
            b"MSETNX" => self.msetnx(rest, now),
            b"INCR" => self.incr_cmd("incr", rest, 1, false, now),
            b"DECR" => self.incr_cmd("decr", rest, -1, false, now),
            b"INCRBY" => self.incr_cmd("incrby", rest, 1, true, now),
            b"DECRBY" => self.incr_cmd("decrby", rest, -1, true, now),
            b"INCRBYFLOAT" => self.incrbyfloat(rest, now),
            b"EXPIRE" => self.expire("expire", rest, 1000, now),
            b"PEXPIRE" => self.expire("pexpire", rest, 1, now),
            b"TTL" => self.ttl("ttl", rest, 1000, now),
            b"PTTL" => self.ttl("pttl", rest, 1, now),
            b"PERSIST" => self.persist(rest, now),
            b"DBSIZE" => self.dbsize(rest),
            b"TIME" => self.time_(rest),
            other => commands::dispatch(&self.store, other, rest, now)
                .unwrap_or_else(|| Err(unknown_command(name, rest))),
        };
        reply.unwrap_or_else(|error| error)
    }

    fn ping(&self, args: &[Bytes]) -> Reply {
        match args {
            [] => Ok(Resp::simple("PONG")),
            [message] => Ok(Resp::Bulk(message.clone())),
            _ => Err(wrong_arity("ping")),
        }
    }

    fn echo(&self, args: &[Bytes]) -> Reply {
        match args {
            [message] => Ok(Resp::Bulk(message.clone())),
            _ => Err(wrong_arity("echo")),
        }
    }

    /// `TIME`: the server clock as `[unix seconds, microseconds]`. It reads
    /// the clock itself rather than the command's `now`, because a client
    /// asking for the time wants the time the request was served.
    fn time_(&self, args: &[Bytes]) -> Reply {
        match args {
            [] => {
                let since = SystemTime::now().duration_since(UNIX_EPOCH).unwrap_or_default();
                Ok(Resp::Array(vec![
                    Resp::Bulk(Bytes::from(since.as_secs().to_string())),
                    Resp::Bulk(Bytes::from(since.subsec_micros().to_string())),
                ]))
            }
            _ => Err(wrong_arity("time")),
        }
    }
    /// `SET key value [NX|XX|IFEQ value|IFNE value|IFDEQ digest|IFDNE digest]
    /// [GET] [EX s|PX ms|EXAT s|PXAT ms|KEEPTTL]`
    ///
    /// The conditions (Redis 8.4) compare the current value, or its
    /// [`DIGEST`](commands::keyspace::digest), with the argument. On a missing
    /// key IFEQ and IFDEQ do not set and IFNE and IFDNE do; on a key of
    /// another type they fail with WRONGTYPE. A digest is only checked to be
    /// 16 bytes long (and only when the key holds a string); it is compared
    /// case-insensitively, so one that is not hexadecimal simply never
    /// matches.
    ///
    /// One deliberate difference: when a bad digest meets GET on an existing
    /// string, Redis 8.12.2 sends two replies (the old value, then the digest
    /// error) and so desynchronises the connection; Cachyon sends only the
    /// error.
    fn set(&self, args: &[Bytes], now: u64) -> Reply {
        let [key, value, options @ ..] = args else {
            return Err(wrong_arity("set"));
        };
        let (mut nx, mut xx, mut get, mut keep_ttl) = (false, false, false, false);
        let mut expire: Option<(Expire, &Bytes)> = None;
        let mut condition: Option<(Condition, &Bytes)> = None;
        // As in Redis, an option may be repeated (the last expiry or
        // comparison value wins) but conflicting options are a syntax error,
        // and every option is checked before any expiry value is. Option
        // names are read as C strings: Redis ignores anything after a NUL.
        let mut options = options.iter();
        while let Some(option) = options.next() {
            let exclusive = nx || xx || condition.is_some();
            let kind = match c_str(option).to_ascii_uppercase().as_slice() {
                b"NX" if !xx && condition.is_none() => {
                    nx = true;
                    continue;
                }
                b"XX" if !nx && condition.is_none() => {
                    xx = true;
                    continue;
                }
                b"GET" => {
                    get = true;
                    continue;
                }
                b"KEEPTTL" if expire.is_none() => {
                    keep_ttl = true;
                    continue;
                }
                name @ (b"IFEQ" | b"IFNE" | b"IFDEQ" | b"IFDNE") => {
                    let kind = match name {
                        b"IFEQ" => Condition::Equal,
                        b"IFNE" => Condition::NotEqual,
                        b"IFDEQ" => Condition::DigestEqual,
                        _ => Condition::DigestNotEqual,
                    };
                    let same_kind = condition.is_some_and(|(old, _)| old == kind);
                    match options.next() {
                        Some(operand) if same_kind || !exclusive => {
                            condition = Some((kind, operand));
                            continue;
                        }
                        _ => return Err(Resp::error(SYNTAX)),
                    }
                }
                b"EX" => Expire::Ex,
                b"PX" => Expire::Px,
                b"EXAT" => Expire::ExAt,
                b"PXAT" => Expire::PxAt,
                _ => return Err(Resp::error(SYNTAX)),
            };
            let same_kind = expire.is_none_or(|(old, _)| old == kind);
            match options.next() {
                Some(amount) if same_kind && !keep_ttl => expire = Some((kind, amount)),
                _ => return Err(Resp::error(SYNTAX)),
            }
        }
        let mut expires_at = None;
        if let Some((kind, amount)) = expire {
            let amount = parse_i64(amount).ok_or_else(|| Resp::error(NOT_INTEGER))?;
            let at = match kind {
                Expire::Ex => deadline(amount, 1000, now),
                Expire::Px => deadline(amount, 1, now),
                Expire::ExAt => amount.checked_mul(1000).and_then(|ms| u64::try_from(ms).ok()),
                Expire::PxAt => u64::try_from(amount).ok(),
            };
            expires_at = Some(at.filter(|_| amount > 0).ok_or_else(|| invalid_expire("set"))?);
        }

        let mut shard = self.store.lock(key);
        // The current value is only read for GET or a condition; a plain SET
        // does not copy it.
        let reads_current = get || condition.is_some();
        let current = match shard.get(key, now) {
            Some(ValueRef::String(current)) if reads_current => Some(Bytes::copy_from_slice(current)),
            Some(ValueRef::String(_)) => None,
            Some(_) if reads_current => return Err(Resp::error(WRONG_TYPE)),
            _ => None,
        };
        let old = current.clone().filter(|_| get).map(Resp::Bulk);
        let allowed = match (condition, &current) {
            (None, _) => true,
            (Some((kind, _)), None) => matches!(kind, Condition::NotEqual | Condition::DigestNotEqual),
            (Some((kind, operand)), Some(current)) => match kind {
                Condition::Equal => current == operand,
                Condition::NotEqual => current != operand,
                Condition::DigestEqual | Condition::DigestNotEqual => {
                    if operand.len() != commands::keyspace::DIGEST_LEN {
                        return Err(Resp::error(
                            "ERR must be exactly 16 hexadecimal characters",
                        ));
                    }
                    let same = commands::keyspace::digest(current).eq_ignore_ascii_case(operand);
                    same == (kind == Condition::DigestEqual)
                }
            },
        };
        let existing = shard.expiry(key, now);
        // What a SET that did not happen, or a SET ... GET, replies with.
        let unset_reply = old.clone().unwrap_or(Resp::Null);
        if !allowed || (xx && existing.is_none()) || (nx && existing.is_some()) {
            return Ok(unset_reply);
        }
        if keep_ttl {
            expires_at = existing.flatten();
        }
        match expires_at {
            // An absolute time already reached: the key is set and expires at
            // once, which is the same as deleting it.
            Some(at) if at <= now => {
                shard.remove(key, now);
            }
            _ => shard.set_string(key, value, expires_at),
        }
        Ok(if get { unset_reply } else { Resp::ok() })
    }

    fn get(&self, args: &[Bytes], now: u64) -> Reply {
        let [key] = args else {
            return Err(wrong_arity("get"));
        };
        match self.store.lock(key).get(key, now) {
            None => Ok(Resp::Null),
            Some(ValueRef::String(value)) => Ok(Resp::Bulk(Bytes::copy_from_slice(value))),
            Some(_) => Err(Resp::error(WRONG_TYPE)),
        }
    }

    /// `STRLEN key`: the length of a string value, 0 if the key is missing.
    fn strlen(&self, args: &[Bytes], now: u64) -> Reply {
        let [key] = args else {
            return Err(wrong_arity("strlen"));
        };
        let length = match self.store.lock(key).get(key, now) {
            None => 0,
            Some(ValueRef::String(value)) => value.len(),
            Some(_) => return Err(Resp::error(WRONG_TYPE)),
        };
        Ok(Resp::Integer(length as i64))
    }

    /// GETRANGE (`name` "getrange") and its alias SUBSTR (`name` "substr"):
    /// `GETRANGE key start end`, a range of bytes by inclusive index, counted
    /// from the end when negative. Both indexes are parsed before the key is
    /// looked at, and a range that starts past the end of the value, or ends
    /// before it starts, is empty. When both indexes are negative and start
    /// is the greater, the range is empty too (Redis answers that before
    /// clamping either index to 0, so `-100 -200` is not the first byte).
    fn getrange(&self, name: &str, args: &[Bytes], now: u64) -> Reply {
        let [key, start, end] = args else {
            return Err(wrong_arity(name));
        };
        let start = parse_i64(start).ok_or_else(|| Resp::error(NOT_INTEGER))?;
        let end = parse_i64(end).ok_or_else(|| Resp::error(NOT_INTEGER))?;
        let empty = Ok(Resp::Bulk(Bytes::new()));
        if start < 0 && end < 0 && start > end {
            return empty;
        }
        let mut shard = self.store.lock(key);
        let value = match shard.get(key, now) {
            None => return empty,
            Some(ValueRef::String(value)) => value,
            Some(_) => return Err(Resp::error(WRONG_TYPE)),
        };
        let length = value.len() as i64;
        let start = from_end(start, length);
        let end = from_end(end, length).min(length - 1);
        if length == 0 || start > end {
            return empty;
        }
        Ok(Resp::Bulk(Bytes::copy_from_slice(&value[start as usize..=end as usize])))
    }

    /// `SETRANGE key offset value`: writes `value` over the string at
    /// `offset`, padding the gap with zero bytes and keeping the expiry. A
    /// missing key is created, unless the value is empty, which writes
    /// nothing and reports the old length.
    fn setrange(&self, args: &[Bytes], now: u64) -> Reply {
        let [key, offset, value] = args else {
            return Err(wrong_arity("setrange"));
        };
        let offset = parse_i64(offset).ok_or_else(|| Resp::error(NOT_INTEGER))?;
        let offset = usize::try_from(offset)
            .map_err(|_| Resp::error("ERR offset is out of range"))?;
        let mut shard = self.store.lock(key);
        // The value is read after the type check, as Redis does, so an empty
        // value still reports WRONGTYPE.
        let Some(current) = shard.get_mut(key, now) else {
            if value.is_empty() {
                return Ok(Resp::Integer(0));
            }
            let length = check_string_length(offset, value.len())?;
            let mut text = vec![0; length];
            text[offset..].copy_from_slice(value);
            shard.set_string(key, &text, None);
            return Ok(Resp::Integer(length as i64));
        };
        let Value::String(current) = current else {
            return Err(Resp::error(WRONG_TYPE));
        };
        let old_length = current.len();
        if value.is_empty() {
            return Ok(Resp::Integer(old_length as i64));
        }
        let length = check_string_length(offset, value.len())?.max(old_length);
        // Grow the buffer in place when this is its only handle; a value
        // still held elsewhere (by a reply not yet written, say) is copied.
        let mut buffer = match std::mem::take(current).try_into_mut() {
            Ok(buffer) => buffer,
            Err(shared) => {
                let mut copy = BytesMut::with_capacity(length);
                copy.extend_from_slice(&shared);
                copy
            }
        };
        if buffer.len() < length {
            buffer.resize(length, 0);
        }
        buffer[offset..offset + value.len()].copy_from_slice(value);
        *current = buffer.freeze();
        shard.mark_changed();
        Ok(Resp::Integer(length as i64))
    }

    /// `GETDEL key`: the value, then the key is deleted. A key of another
    /// type is an error and survives.
    fn getdel(&self, args: &[Bytes], now: u64) -> Reply {
        let [key] = args else {
            return Err(wrong_arity("getdel"));
        };
        let mut shard = self.store.lock(key);
        let value = match shard.get(key, now) {
            None => return Ok(Resp::Null),
            Some(ValueRef::String(value)) => Bytes::copy_from_slice(value),
            Some(_) => return Err(Resp::error(WRONG_TYPE)),
        };
        shard.remove(key, now);
        Ok(Resp::Bulk(value))
    }

    /// `GETEX key [EX s|PX ms|EXAT s|PXAT ms|PERSIST]`: the value, with the
    /// expiry changed, removed, or — for a time already reached — the key
    /// deleted. The option names are checked before the key is looked at, so
    /// `GETEX missing BOGUS` is a syntax error while `GETEX missing EX 0` is
    /// null; the amounts are only read when there is a value to reply with.
    fn getex(&self, args: &[Bytes], now: u64) -> Reply {
        let [key, options @ ..] = args else {
            return Err(wrong_arity("getex"));
        };
        let mut expire: Option<(Expire, &Bytes)> = None;
        let mut persist = false;
        let mut options = options.iter();
        // As in SET, one option kind may be repeated (the last wins) but
        // different kinds are a syntax error, and PERSIST excludes them all.
        while let Some(option) = options.next() {
            let kind = match c_str(option).to_ascii_uppercase().as_slice() {
                b"PERSIST" if expire.is_none() => {
                    persist = true;
                    continue;
                }
                b"EX" if !persist => Expire::Ex,
                b"PX" if !persist => Expire::Px,
                b"EXAT" if !persist => Expire::ExAt,
                b"PXAT" if !persist => Expire::PxAt,
                _ => return Err(Resp::error(SYNTAX)),
            };
            let same_kind = expire.is_none_or(|(old, _)| old == kind);
            match options.next() {
                Some(amount) if same_kind => expire = Some((kind, amount)),
                _ => return Err(Resp::error(SYNTAX)),
            }
        }

        let mut shard = self.store.lock(key);
        let value = match shard.get(key, now) {
            None => return Ok(Resp::Null),
            Some(ValueRef::String(value)) => Bytes::copy_from_slice(value),
            Some(_) => return Err(Resp::error(WRONG_TYPE)),
        };
        if persist {
            shard.set_expiry(key, None, now);
            return Ok(Resp::Bulk(value));
        }
        let Some((kind, amount)) = expire else {
            return Ok(Resp::Bulk(value));
        };
        let amount = parse_i64(amount).ok_or_else(|| Resp::error(NOT_INTEGER))?;
        let at = match kind {
            Expire::Ex => deadline(amount, 1000, now),
            Expire::Px => deadline(amount, 1, now),
            Expire::ExAt => amount.checked_mul(1000).and_then(|ms| u64::try_from(ms).ok()),
            Expire::PxAt => u64::try_from(amount).ok(),
        };
        let at = at
            .filter(|_| amount > 0)
            .ok_or_else(|| invalid_expire("getex"))?;
        if at <= now {
            shard.remove(key, now);
        } else {
            shard.set_expiry(key, Some(at), now);
        }
        Ok(Resp::Bulk(value))
    }

    /// `PSETEX key milliseconds value`: SET with a millisecond expiry.
    fn psetex(&self, args: &[Bytes], now: u64) -> Reply {
        let [key, millis, value] = args else {
            return Err(wrong_arity("psetex"));
        };
        let millis = parse_i64(millis).ok_or_else(|| Resp::error(NOT_INTEGER))?;
        let expires_at = deadline(millis, 1, now)
            .filter(|_| millis > 0)
            .ok_or_else(|| invalid_expire("psetex"))?;
        self.store
            .lock(key)
            .set_string(key, value, Some(expires_at));
        Ok(Resp::ok())
    }

    /// `INCRBYFLOAT key increment`: adds a decimal increment to the value,
    /// stores and returns the sum. The expiry is kept.
    ///
    /// Redis computes this in a C `long double`; Cachyon has no portable
    /// equivalent, so it adds exact decimals and rounds the result to the 17
    /// decimal places Redis prints, half to even. The two agree wherever the
    /// sum is a number a client can name to that precision, which is every
    /// value it can read back the same way, including the tricky ones
    /// (`0.1` + `0.2` is `0.3`, not the nearest double's 0.30000000000000004).
    /// They can differ past 17 decimal places and above about 1e4932, where
    /// Redis's own answer depends on the width of its `long double`.
    ///
    /// Hexadecimal float literals, which Redis's `strtold` also accepts, are
    /// not read here.
    /// `INCRBYFLOAT key increment`: the sum, written back as canonical
    /// decimal text (no exponent, no trailing zeros, no `-0`), keeping any
    /// expiry. Parsing and arithmetic are decimal, so `0.1` then `0.2` gives
    /// `0.3`, not the nearest double's `0.30000000000000004`.
    ///
    /// Two deliberate differences from Redis, both in the parser rather than
    /// the arithmetic:
    ///
    /// * **Hexadecimal float literals are refused.** Redis parses with
    ///   `strtold`, so `0x10` means 16 and `0x1p3` means 8. Cachyon answers
    ///   `ERR value is not a valid float` instead.
    /// * **Extreme magnitudes can print different digits.** Redis computes in
    ///   C `long double`, whose precision is the platform's: 80-bit extended
    ///   on x86, IEEE binary128 on aarch64. For a value like `1e300` Redis
    ///   prints the exact decimal expansion of *its* long double, and those
    ///   digits differ between architectures. Matching it byte for byte is
    ///   therefore not a stable target: any fixed answer would be wrong on
    ///   one of the two. Cachyon prints its own exact expansion instead.
    ///   Values a client can reasonably compute with (up to 17 significant
    ///   digits) match Redis exactly.
    fn incrbyfloat(&self, args: &[Bytes], now: u64) -> Reply {
        let [key, increment] = args else {
            return Err(wrong_arity("incrbyfloat"));
        };
        let mut shard = self.store.lock(key);
        let current = match shard.get(key, now) {
            None => LongDouble::zero(),
            Some(ValueRef::String(text)) => {
                parse_long_double(text).ok_or_else(|| Resp::error(NOT_FLOAT))?
            }
            Some(_) => return Err(Resp::error(WRONG_TYPE)),
        };
        let increment = parse_long_double(increment).ok_or_else(|| Resp::error(NOT_FLOAT))?;
        let (LongDouble::Finite(current), LongDouble::Finite(increment)) = (current, increment)
        else {
            return Err(Resp::error(INCREMENT_NOT_FINITE));
        };
        let sum = current.add(&increment);
        if sum.exceeds_long_double() {
            return Err(Resp::error(INCREMENT_NOT_FINITE));
        }
        let text = sum.human_string();
        // An existing key keeps its expiry.
        let expires_at = shard.expiry(key, now).flatten();
        shard.set_string(key, text.as_bytes(), expires_at);
        Ok(Resp::Bulk(Bytes::from(text)))
    }

    fn del(&self, keys: &[Bytes], now: u64) -> Reply {
        if keys.is_empty() {
            return Err(wrong_arity("del"));
        }
        let mut locked = self.store.lock_many(keys);
        let removed = keys
            .iter()
            .filter(|key| locked.shard(key).delete(key, now))
            .count();
        Ok(Resp::Integer(removed as i64))
    }

    fn exists(&self, keys: &[Bytes], now: u64) -> Reply {
        if keys.is_empty() {
            return Err(wrong_arity("exists"));
        }
        let mut locked = self.store.lock_many(keys);
        let found = keys
            .iter()
            .filter(|key| locked.shard(key).contains(key, now))
            .count();
        Ok(Resp::Integer(found as i64))
    }

    /// `MSETNX key value [key value ...]`: sets every pair only if no key
    /// exists yet (whatever type it holds). 1 if it set them, 0 if not.
    /// Like MSET, it discards any expiry, though a new key has none anyway.
    fn msetnx(&self, args: &[Bytes], now: u64) -> Reply {
        if args.is_empty() || !args.len().is_multiple_of(2) {
            return Err(wrong_arity("msetnx"));
        }
        let keys: Vec<&Bytes> = args.iter().step_by(2).collect();
        let mut locked = self.store.lock_many(&keys);
        for key in &keys {
            if locked.shard(key).contains(key, now) {
                return Ok(Resp::Integer(0));
            }
        }
        for pair in args.chunks_exact(2) {
            locked
                .shard(&pair[0])
                .set_string(&pair[0], &pair[1], None);
        }
        Ok(Resp::Integer(1))
    }

    /// `DELEX key [IFEQ value|IFNE value|IFDEQ digest|IFDNE digest]`: deletes
    /// the key, returning 1 if there was one, when the condition (if any) is
    /// met. Redis only accepts the command with no condition or with exactly
    /// one condition and its operand; a missing key has no value to compare,
    /// so any condition on one is false.
    fn delex(&self, args: &[Bytes], now: u64) -> Reply {
        let (key, condition) = match args {
            [key] => (key, None),
            [key, name, operand] => (key, Some((name, operand))),
            _ => return Err(wrong_arity("delex")),
        };
        let mut shard = self.store.lock(key);
        let Some((name, operand)) = condition else {
            return Ok(Resp::Integer(shard.delete(key, now) as i64));
        };
        // The key is looked up before the condition is read: a missing key
        // meets no condition, whatever the condition says, and a key of
        // another type is refused with its own error before the name is even
        // checked.
        let current = match shard.get(key, now) {
            None => return Ok(Resp::Integer(0)),
            Some(ValueRef::String(value)) => value,
            Some(_) => return Err(Resp::error(CONDITION_NOT_STRING)),
        };
        if !Condition::from_name(name)?.met_by(current, operand)? {
            return Ok(Resp::Integer(0));
        }
        shard.delete(key, now);
        Ok(Resp::Integer(1))
    }

    /// INCR, DECR, INCRBY and DECRBY. `sign` is 1 or -1; `takes_amount` says
    /// whether the amount is an argument or the implicit 1.
    fn incr_cmd(
        &self,
        name: &str,
        args: &[Bytes],
        sign: i64,
        takes_amount: bool,
        now: u64,
    ) -> Reply {
        let (key, amount) = match (args, takes_amount) {
            ([key], false) => (key, 1),
            ([key, amount], true) => {
                (key, parse_i64(amount).ok_or_else(|| Resp::error(NOT_INTEGER))?)
            }
            _ => return Err(wrong_arity(name)),
        };
        let delta = if sign < 0 {
            amount
                .checked_neg()
                .ok_or_else(|| Resp::error("ERR decrement would overflow"))?
        } else {
            amount
        };

        let mut shard = self.store.lock(key);
        let current = match shard.get(key, now) {
            None => 0,
            Some(ValueRef::String(text)) => {
                parse_i64(text).ok_or_else(|| Resp::error(NOT_INTEGER))?
            }
            Some(_) => return Err(Resp::error(WRONG_TYPE)),
        };
        let next = current
            .checked_add(delta)
            .ok_or_else(|| Resp::error("ERR increment or decrement would overflow"))?;
        // An existing key keeps its expiry.
        let expires_at = shard.expiry(key, now).flatten();
        shard.set_string(key, &Bytes::from(next.to_string()), expires_at);
        Ok(Resp::Integer(next))
    }

    /// EXPIRE (`scale` 1000) and PEXPIRE (`scale` 1):
    /// `EXPIRE key amount [NX|XX|GT|LT]`.
    fn expire(&self, name: &str, args: &[Bytes], scale: i64, now: u64) -> Reply {
        let [key, amount, options @ ..] = args else {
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
        let amount = parse_i64(amount).ok_or_else(|| Resp::error(NOT_INTEGER))?;
        // The target time may lie in the past (which deletes the key), but
        // must be computable without overflow.
        let target = amount
            .checked_mul(scale)
            .and_then(|millis| i64::try_from(now).ok()?.checked_add(millis))
            .ok_or_else(|| invalid_expire(name))?;

        let mut shard = self.store.lock(key);
        let Some(current) = shard.expiry(key, now) else {
            return Ok(Resp::Integer(0));
        };
        // A key with no expiry counts as living for ever, so GT never applies
        // to it and LT always does.
        let blocked = match current {
            None => xx || gt,
            Some(at) => {
                let at = i64::try_from(at).unwrap_or(i64::MAX);
                nx || (gt && target <= at) || (lt && target >= at)
            }
        };
        if blocked {
            return Ok(Resp::Integer(0));
        }
        match u64::try_from(target) {
            Ok(at) if at > now => {
                shard.set_expiry(key, Some(at), now);
            }
            _ => {
                shard.remove(key, now);
            }
        }
        Ok(Resp::Integer(1))
    }

    /// TTL (`scale` 1000) and PTTL (`scale` 1): -2 for a missing key, -1 for a
    /// key with no expiry.
    fn ttl(&self, name: &str, args: &[Bytes], scale: u64, now: u64) -> Reply {
        let [key] = args else {
            return Err(wrong_arity(name));
        };
        let remaining = match self.store.lock(key).expiry(key, now) {
            None => -2,
            Some(None) => -1,
            // Round to the nearest unit, as Redis does.
            Some(Some(at)) => ((at - now + scale / 2) / scale) as i64,
        };
        Ok(Resp::Integer(remaining))
    }

    fn persist(&self, args: &[Bytes], now: u64) -> Reply {
        let [key] = args else {
            return Err(wrong_arity("persist"));
        };
        let mut shard = self.store.lock(key);
        let had_expiry = matches!(shard.expiry(key, now), Some(Some(_)));
        if had_expiry {
            shard.set_expiry(key, None, now);
        }
        Ok(Resp::Integer(had_expiry as i64))
    }

    fn dbsize(&self, args: &[Bytes]) -> Reply {
        if !args.is_empty() {
            return Err(wrong_arity("dbsize"));
        }
        Ok(Resp::Integer(self.store.len() as i64))
    }
}

/// The absolute time `amount * scale` milliseconds after `now`, or `None` on
/// overflow.
pub(crate) fn deadline(amount: i64, scale: i64, now: u64) -> Option<u64> {
    let millis = amount.checked_mul(scale)?;
    let at = i64::try_from(now).ok()?.checked_add(millis)?;
    u64::try_from(at).ok()
}

/// Parse a decimal integer the way Redis does: an optional minus sign and
/// digits, with no whitespace, plus sign or leading zeros.
pub(crate) fn parse_i64(text: &[u8]) -> Option<i64> {
    let digits = text.strip_prefix(b"-").unwrap_or(text);
    let canonical = match digits {
        [] => false,
        [b'0'] => text.len() == 1,
        [b'0', ..] => false,
        _ => digits.iter().all(u8::is_ascii_digit),
    };
    if !canonical {
        return None;
    }
    std::str::from_utf8(text).ok()?.parse().ok()
}

pub(crate) fn wrong_arity(name: &str) -> Resp {
    Resp::error(format!("ERR wrong number of arguments for '{name}' command"))
}

pub(crate) fn invalid_expire(name: &str) -> Resp {
    Resp::error(format!("ERR invalid expire time in '{name}' command"))
}

/// An error reply from raw bytes, which need not be UTF-8, cleaned up as
/// Redis's `addReplyErrorFormat` does: CR and LF at the end are dropped and
/// any others become spaces, so the reply stays one line. Client-supplied
/// pieces should be cut with [`c_str`] first, since Redis formats them with
/// `%s`.
pub(crate) fn error_from_bytes(message: &[u8]) -> Resp {
    let is_newline = |b: &u8| *b == b'\r' || *b == b'\n';
    let end = message.iter().rposition(|b| !is_newline(b)).map_or(0, |i| i + 1);
    let clean: Vec<u8> = message[..end]
        .iter()
        .map(|&b| if is_newline(&b) { b' ' } else { b })
        .collect();
    Resp::Error(Bytes::from(clean))
}

/// The bytes before the first NUL: how Redis sees an argument it reads as a C
/// string (option names, and text it echoes in errors with `%s`).
pub(crate) fn c_str(bytes: &[u8]) -> &[u8] {
    let end = bytes.iter().position(|&b| b == 0).unwrap_or(bytes.len());
    &bytes[..end]
}

/// SET's and GETEX's expiry option kinds.
#[derive(PartialEq, Clone, Copy)]
enum Expire {
    /// `EX seconds`
    Ex,
    /// `PX milliseconds`
    Px,
    /// `EXAT unix-seconds`
    ExAt,
    /// `PXAT unix-milliseconds`
    PxAt,
}

/// An index into a string of `length` bytes, counted from the end when it is
/// negative and clamped to the start when it is still negative afterwards.
fn from_end(index: i64, length: i64) -> i64 {
    if index < 0 {
        length.saturating_add(index).max(0)
    } else {
        index
    }
}

/// The length of the string SETRANGE would build, `offset` + `value` long, or
/// the error reply Redis sends when that is longer than a string may be.
fn check_string_length(offset: usize, value_length: usize) -> Result<usize, Resp> {
    let length = offset.checked_add(value_length).filter(|&length| length <= MAX_STRING_LEN);
    length.ok_or_else(|| {
        Resp::error("ERR string exceeds maximum allowed size (proto-max-bulk-len)")
    })
}

/// The largest and smallest decimal exponent a magnitude may have and still
/// fit a C `long double`: about 1.19e4932 down to a subnormal near 1e-4966
/// (the 80-bit and 128-bit formats have the same exponent range). Redis
/// rejects anything further out, and turns a sum past the top into infinity.
const LONG_DOUBLE_MAX_EXPONENT: i32 = 4932;
const LONG_DOUBLE_MIN_EXPONENT: i32 = -4966;

/// What Redis's `string2ld` accepts: a number, or an infinity (which
/// INCRBYFLOAT then refuses). A NaN, a malformed number and a value out of
/// range are [`None`].
enum LongDouble {
    Finite(Decimal),
    Infinite,
}

impl LongDouble {
    fn zero() -> LongDouble {
        LongDouble::Finite(Decimal::zero())
    }
}

/// A decimal number, exactly: `(-1)^negative × digits × 10^exp`.
///
/// `digits` holds the significant digits, most significant first, with no
/// leading or trailing zero; no digits at all means zero.
#[derive(Clone)]
struct Decimal {
    negative: bool,
    digits: Vec<u8>,
    exp: i32,
}

impl Decimal {
    fn zero() -> Decimal {
        Decimal {
            negative: false,
            digits: Vec::new(),
            exp: 0,
        }
    }

    /// The exact sum. Adding two decimals cannot lose a digit, so the result
    /// only has to be written in the canonical form (no surrounding zeros).
    fn add(&self, other: &Decimal) -> Decimal {
        if self.digits.is_empty() {
            return other.clone();
        }
        if other.digits.is_empty() {
            return self.clone();
        }
        let exp = self.exp.min(other.exp);
        let (a, b) = (self.aligned(exp), other.aligned(exp));
        if self.negative == other.negative {
            let digits = add_magnitude(&a, &b);
            return Decimal {
                negative: self.negative,
                digits,
                exp,
            }
            .normalized();
        }
        let (negative, digits) = match cmp_magnitude(&a, &b) {
            std::cmp::Ordering::Equal => return Decimal::zero(),
            std::cmp::Ordering::Greater => (self.negative, sub_magnitude(&a, &b)),
            std::cmp::Ordering::Less => (other.negative, sub_magnitude(&b, &a)),
        };
        Decimal {
            negative,
            digits,
            exp,
        }
        .normalized()
    }

    /// The digits with zeros appended down to `exp`.
    fn aligned(&self, exp: i32) -> Vec<u8> {
        let mut digits = self.digits.clone();
        digits.resize(digits.len() + (self.exp - exp).max(0) as usize, 0);
        digits
    }

    /// Drop the leading zeros and move the trailing ones into the exponent, so
    /// that equal values have equal fields.
    fn normalized(mut self) -> Decimal {
        let start = self
            .digits
            .iter()
            .position(|&digit| digit != 0)
            .unwrap_or(self.digits.len());
        self.digits.drain(..start);
        while self.digits.last() == Some(&0) {
            self.digits.pop();
            self.exp += 1;
        }
        if self.digits.is_empty() {
            return Decimal::zero();
        }
        self
    }

    /// True if the magnitude is too large for a long double, so that Redis
    /// would have turned the sum into an infinity.
    fn exceeds_long_double(&self) -> bool {
        !self.digits.is_empty()
            && self.exp + self.digits.len() as i32 - 1 > LONG_DOUBLE_MAX_EXPONENT
    }

    /// The value as Redis prints it: rounded to 17 decimal places, without an
    /// exponent, without trailing zeros, and with no minus sign on zero.
    fn human_string(mut self) -> String {
        self.round_to_decimals(17);
        if self.digits.is_empty() {
            return "0".to_string();
        }
        let mut text = String::new();
        if self.negative {
            text.push('-');
        }
        // Digits before the point: all of them, plus zeros for a positive
        // exponent.
        let integer = (self.digits.len() as i32 + self.exp).max(0) as usize;
        if integer == 0 {
            text.push('0');
        }
        for i in 0..integer {
            text.push(char::from(b'0' + self.digits.get(i).copied().unwrap_or(0)));
        }
        if self.exp < 0 {
            text.push('.');
            let fraction = self.digits.len() - integer.min(self.digits.len());
            let places = -self.exp as usize;
            for _ in fraction..places {
                text.push('0');
            }
            for &digit in &self.digits[integer.min(self.digits.len())..] {
                text.push(char::from(b'0' + digit));
            }
        }
        text
    }

    /// Round to `places` digits after the decimal point, half to even, as
    /// `printf("%.17Lf")` rounds.
    fn round_to_decimals(&mut self, places: i32) {
        let drop = -places - self.exp;
        if drop <= 0 || self.digits.is_empty() {
            return;
        }
        let drop = drop as usize;
        if drop > self.digits.len() {
            // Less than a tenth of the last place kept.
            self.digits.clear();
            self.exp = 0;
            self.negative = false;
            return;
        }
        let keep = self.digits.len() - drop;
        let first = self.digits[keep];
        let rest_is_zero = self.digits[keep + 1..].iter().all(|&digit| digit == 0);
        let up = first > 5
            || (first == 5 && (!rest_is_zero || (keep > 0 && self.digits[keep - 1] % 2 == 1)));
        self.digits.truncate(keep);
        self.exp += drop as i32;
        if up {
            // Add one at the last place, carrying left; a carry out of the top
            // grows the digit string and leaves the exponent alone.
            let mut at = self.digits.len();
            loop {
                match at.checked_sub(1) {
                    None => {
                        self.digits.insert(0, 1);
                        break;
                    }
                    Some(index) if self.digits[index] == 9 => {
                        self.digits[index] = 0;
                        at = index;
                    }
                    Some(index) => {
                        self.digits[index] += 1;
                        break;
                    }
                }
            }
        }
        // A carry can leave trailing zeros ("1.00"), which Redis prints as "1".
        while self.digits.last() == Some(&0) {
            self.digits.pop();
            self.exp += 1;
        }
        if self.digits.is_empty() {
            self.exp = 0;
            self.negative = false;
        }
    }
}

/// Read what C's `strtold` reads as a decimal number: digits with an optional
/// point and decimal exponent, all of `body`. The digits come back unrounded,
/// with the exponent of the last one.
fn read_decimal(body: &[u8]) -> Option<(Vec<u8>, i32)> {
    let (mut digits, mut exp) = (Vec::new(), 0i32);
    let mut point = false;
    let mut at = 0;
    while let Some(&byte) = body.get(at) {
        match byte {
            digit @ b'0'..=b'9' => {
                digits.push(digit - b'0');
                if point {
                    exp -= 1;
                }
            }
            b'.' if !point => point = true,
            _ => break,
        }
        at += 1;
    }
    if digits.is_empty() {
        return None;
    }
    let rest = &body[at..];
    if !rest.is_empty() {
        if !matches!(rest[0], b'e' | b'E') {
            return None;
        }
        let (negative, power) = match &rest[1..] {
            [b'-', power @ ..] => (true, power),
            [b'+', power @ ..] => (false, power),
            power => (false, power),
        };
        if power.is_empty() || !power.iter().all(u8::is_ascii_digit) {
            return None;
        }
        // Saturating is enough: a power this large is out of range anyway.
        let power = power.iter().fold(0i32, |acc, digit| {
            acc.saturating_mul(10).saturating_add(i32::from(digit - b'0'))
        });
        exp = if negative {
            exp.saturating_sub(power)
        } else {
            exp.saturating_add(power)
        };
    }
    Some((digits, exp))
}

/// Read a number the way Redis's `string2ld` does, keeping the digits exact.
fn parse_long_double(text: &[u8]) -> Option<LongDouble> {
    /// Redis copies the text into a fixed buffer; anything longer is no number.
    const MAX_CHARS: usize = 5 * 1024;
    if text.is_empty() || text.len() >= MAX_CHARS || text[0].is_ascii_whitespace() {
        return None;
    }
    let (negative, body) = match text {
        [b'-', body @ ..] => (true, body),
        [b'+', body @ ..] => (false, body),
        _ => (false, text),
    };
    if body.eq_ignore_ascii_case(b"inf") || body.eq_ignore_ascii_case(b"infinity") {
        return Some(LongDouble::Infinite);
    }
    let (digits, exp) = read_decimal(body)?;
    let decimal = Decimal {
        negative,
        digits,
        exp,
    }
    .normalized();
    if decimal.digits.is_empty() {
        return Some(LongDouble::Finite(decimal));
    }
    let leading = decimal.exp + decimal.digits.len() as i32 - 1;
    if !(LONG_DOUBLE_MIN_EXPONENT..=LONG_DOUBLE_MAX_EXPONENT).contains(&leading) {
        return None;
    }
    Some(LongDouble::Finite(decimal))
}

/// The sum of two decimal digit strings, most significant digit first.
fn add_magnitude(a: &[u8], b: &[u8]) -> Vec<u8> {
    let mut out = vec![0; a.len().max(b.len()) + 1];
    let mut carry = 0;
    let length = out.len();
    for i in 0..length {
        let digit_a = if i < a.len() { a[a.len() - 1 - i] } else { 0 };
        let digit_b = if i < b.len() { b[b.len() - 1 - i] } else { 0 };
        let sum = digit_a + digit_b + carry;
        out[length - 1 - i] = sum % 10;
        carry = sum / 10;
    }
    out
}

/// `a - b` for two decimal digit strings with `a >= b`.
fn sub_magnitude(a: &[u8], b: &[u8]) -> Vec<u8> {
    let mut out = vec![0; a.len()];
    let mut borrow = 0i8;
    for i in 0..a.len() {
        let digit_b = if i < b.len() { b[b.len() - 1 - i] as i8 } else { 0 };
        let mut digit = a[a.len() - 1 - i] as i8 - digit_b - borrow;
        if digit < 0 {
            digit += 10;
            borrow = 1;
        } else {
            borrow = 0;
        }
        out[a.len() - 1 - i] = digit as u8;
    }
    out
}

/// Order two decimal digit strings by magnitude.
fn cmp_magnitude(a: &[u8], b: &[u8]) -> std::cmp::Ordering {
    a.len().cmp(&b.len()).then_with(|| a.cmp(b))
}

/// SET's comparison conditions, also used by DELEX.
#[derive(PartialEq, Clone, Copy)]
enum Condition {
    /// `IFEQ value`
    Equal,
    /// `IFNE value`
    NotEqual,
    /// `IFDEQ digest`
    DigestEqual,
    /// `IFDNE digest`
    DigestNotEqual,
}

impl Condition {
    /// The condition named by `name`, a C string, or the error reply Redis
    /// sends for a name it does not know.
    fn from_name(name: &[u8]) -> Result<Condition, Resp> {
        match c_str(name).to_ascii_uppercase().as_slice() {
            b"IFEQ" => Ok(Condition::Equal),
            b"IFNE" => Ok(Condition::NotEqual),
            b"IFDEQ" => Ok(Condition::DigestEqual),
            b"IFDNE" => Ok(Condition::DigestNotEqual),
            _ => Err(Resp::error(
                "ERR Invalid condition. Use IFEQ, IFNE, IFDEQ, or IFDNE",
            )),
        }
    }

    /// Whether a string holding `current` meets the condition for `operand`.
    /// A digest must be 16 bytes long, or this is an error; it is compared
    /// case-insensitively, so one that is not hexadecimal never matches.
    fn met_by(&self, current: &[u8], operand: &[u8]) -> Result<bool, Resp> {
        let digest_matches = match self {
            Condition::Equal => return Ok(current == operand),
            Condition::NotEqual => return Ok(current != operand),
            Condition::DigestEqual | Condition::DigestNotEqual => {
                if operand.len() != commands::keyspace::DIGEST_LEN {
                    return Err(Resp::error(
                        "ERR must be exactly 16 hexadecimal characters",
                    ));
                }
                commands::keyspace::digest(current).eq_ignore_ascii_case(operand)
            }
        };
        Ok(digest_matches == matches!(self, Condition::DigestEqual))
    }
}

/// Redis's "unknown command" error, reproduced byte for byte because clients
/// and tests match on it: the name is cut at 128 bytes, arguments are listed
/// until the list reaches 128 bytes, and each is cut at its first NUL.
fn unknown_command(name: &[u8], args: &[Bytes]) -> Resp {
    const LIMIT: usize = 128;
    fn c_str_max(bytes: &[u8], limit: usize) -> &[u8] {
        let bytes = c_str(bytes);
        &bytes[..bytes.len().min(limit)]
    }
    let mut message = b"ERR unknown command '".to_vec();
    message.extend_from_slice(c_str_max(name, LIMIT));
    message.push(b'\'');
    if !args.is_empty() {
        message.extend_from_slice(b", with args beginning with: ");
        let mut listed = Vec::new();
        for arg in args {
            if listed.len() >= LIMIT {
                break;
            }
            let room = LIMIT - listed.len();
            listed.push(b'\'');
            listed.extend_from_slice(c_str_max(arg, room));
            listed.extend_from_slice(b"' ");
        }
        message.extend_from_slice(&listed);
    }
    error_from_bytes(&message)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn engine() -> Engine {
        Engine::new(Store::new(4))
    }

    /// Run a whitespace-separated command at time `now`.
    fn run_at(engine: &Engine, now: u64, line: &str) -> Resp {
        let args: Vec<Bytes> = line
            .split_whitespace()
            .map(|part| Bytes::copy_from_slice(part.as_bytes()))
            .collect();
        engine.execute_at(&args, now)
    }

    fn run(engine: &Engine, line: &str) -> Resp {
        run_at(engine, 1_000_000, line)
    }

    fn bulk(text: &'static str) -> Resp {
        Resp::Bulk(Bytes::from_static(text.as_bytes()))
    }

    fn is_error(reply: &Resp, prefix: &str) -> bool {
        matches!(reply, Resp::Error(message) if message.starts_with(prefix.as_bytes()))
    }

    #[test]
    fn ping_and_echo() {
        let e = engine();
        assert_eq!(run(&e, "PING"), Resp::simple("PONG"));
        assert_eq!(run(&e, "ping hello"), bulk("hello"));
        assert_eq!(run(&e, "ECHO hi"), bulk("hi"));
        assert!(is_error(&run(&e, "ECHO"), "ERR wrong number of arguments for 'echo'"));
        assert!(is_error(&run(&e, "PING a b"), "ERR wrong number of arguments"));
    }

    #[test]
    fn dispatch_does_not_allocate() {
        let e = engine();
        let args: Vec<Bytes> = ["get", "missing"]
            .iter()
            .map(|part| Bytes::from_static(part.as_bytes()))
            .collect();
        let allocations = crate::resp::alloc_probe::allocations_during(|| {
            assert_eq!(e.execute_at(&args, 1_000_000), Resp::Null);
        });
        assert_eq!(allocations, 0, "{allocations} allocations");
    }

    #[test]
    fn unknown_command_is_an_error_reply() {
        let e = engine();
        let reply = run(&e, "NOPE a b");
        assert_eq!(
            reply,
            Resp::error("ERR unknown command 'NOPE', with args beginning with: 'a' 'b' ")
        );
        assert_eq!(e.execute(&[]), Resp::error("ERR empty command"));
    }

    #[test]
    fn set_get_del_exists() {
        let e = engine();
        assert_eq!(run(&e, "GET k"), Resp::Null);
        assert_eq!(run(&e, "SET k v"), Resp::ok());
        assert_eq!(run(&e, "GET k"), bulk("v"));
        assert_eq!(run(&e, "SET other w"), Resp::ok());
        assert_eq!(run(&e, "EXISTS k other missing k"), Resp::Integer(3));
        assert_eq!(run(&e, "DBSIZE"), Resp::Integer(2));
        assert_eq!(run(&e, "DEL k other missing k"), Resp::Integer(2));
        assert_eq!(run(&e, "DBSIZE"), Resp::Integer(0));
        assert!(is_error(&run(&e, "GET"), "ERR wrong number of arguments for 'get'"));
        assert!(is_error(&run(&e, "DEL"), "ERR wrong number of arguments for 'del'"));
        assert!(is_error(&run(&e, "SET k"), "ERR wrong number of arguments for 'set'"));
    }

    #[test]
    fn set_options() {
        let e = engine();
        assert_eq!(run(&e, "SET k v XX"), Resp::Null);
        assert_eq!(run(&e, "SET k v NX"), Resp::ok());
        assert_eq!(run(&e, "SET k w NX"), Resp::Null);
        assert_eq!(run(&e, "GET k"), bulk("v"));
        assert_eq!(run(&e, "SET k w xx ex 10"), Resp::ok());
        assert_eq!(run(&e, "TTL k"), Resp::Integer(10));
        assert_eq!(run(&e, "SET k x KEEPTTL"), Resp::ok());
        assert_eq!(run(&e, "PTTL k"), Resp::Integer(10_000));
        assert_eq!(run(&e, "SET k y"), Resp::ok());
        assert_eq!(run(&e, "TTL k"), Resp::Integer(-1));
        assert_eq!(run(&e, "SET k z PX 1500"), Resp::ok());
        assert_eq!(run(&e, "PTTL k"), Resp::Integer(1_500));

        assert!(is_error(&run(&e, "SET k v EX"), "ERR syntax error"));
        assert!(is_error(&run(&e, "SET k v BOGUS"), "ERR syntax error"));
        assert!(is_error(&run(&e, "SET k v NX XX"), "ERR syntax error"));
        assert!(is_error(&run(&e, "SET k v KEEPTTL EX 1"), "ERR syntax error"));
        assert!(is_error(&run(&e, "SET k v EX 1 EXAT 99999999999"), "ERR syntax error"));
        // Options are all checked before the expiry value is.
        assert!(is_error(&run(&e, "SET k v EX abc BOGUS"), "ERR syntax error"));
        assert!(is_error(&run(&e, "SET k v EX 1 PX 1"), "ERR syntax error"));
        assert!(is_error(&run(&e, "SET k v EX 1 KEEPTTL"), "ERR syntax error"));
        assert!(is_error(&run(&e, "SET k v EX abc"), NOT_INTEGER));
        assert!(is_error(&run(&e, "SET k v EX 0"), "ERR invalid expire time in 'set'"));
        assert!(is_error(&run(&e, "SET k v PX -5"), "ERR invalid expire time in 'set'"));
        assert!(is_error(
            &run(&e, "SET k v EX 9223372036854775807"),
            "ERR invalid expire time in 'set'"
        ));
        // A rejected SET leaves the old value alone.
        assert_eq!(run(&e, "GET k"), bulk("z"));
    }

    #[test]
    fn set_repeated_options_get_and_absolute_expiry() {
        let e = engine();
        assert_eq!(run(&e, "SET a v NX NX"), Resp::ok());
        assert_eq!(run(&e, "SET b v XX XX"), Resp::Null);
        assert_eq!(run(&e, "SET a v EX 10 EX 20"), Resp::ok());
        assert_eq!(run(&e, "TTL a"), Resp::Integer(20));
        assert_eq!(run(&e, "SET a v KEEPTTL KEEPTTL"), Resp::ok());
        assert_eq!(run(&e, "TTL a"), Resp::Integer(20));

        assert_eq!(run(&e, "SET g v GET"), Resp::Null);
        assert_eq!(run(&e, "SET g w GET"), bulk("v"));
        assert_eq!(run(&e, "SET g x NX GET"), bulk("w"));
        assert_eq!(run(&e, "GET g"), bulk("w"));
        assert_eq!(run(&e, "SET fresh x XX GET"), Resp::Null);
        assert_eq!(run(&e, "EXISTS fresh"), Resp::Integer(0));
        assert_eq!(run(&e, "SET fresh x NX GET"), Resp::Null);
        assert_eq!(run(&e, "GET fresh"), bulk("x"));

        // `run` executes at time 1_000_000 ms, that is 1000 s.
        assert_eq!(run(&e, "SET t v EXAT 1100"), Resp::ok());
        assert_eq!(run(&e, "TTL t"), Resp::Integer(100));
        assert_eq!(run(&e, "SET t v PXAT 1000500"), Resp::ok());
        assert_eq!(run(&e, "PTTL t"), Resp::Integer(500));
        assert_eq!(run(&e, "SET t v EXAT 5"), Resp::ok());
        assert_eq!(run(&e, "EXISTS t"), Resp::Integer(0));
        assert!(is_error(&run(&e, "SET t v EXAT 0"), "ERR invalid expire time in 'set'"));
        assert!(is_error(
            &run(&e, "SET t v EXAT 9223372036854775807"),
            "ERR invalid expire time in 'set'"
        ));
    }

    /// Run a command given as raw arguments at time 1_000_000.
    fn raw(engine: &Engine, args: &[&[u8]]) -> Resp {
        let args: Vec<Bytes> = args.iter().map(|arg| Bytes::copy_from_slice(arg)).collect();
        engine.execute_at(&args, 1_000_000)
    }

    /// SET's comparison conditions, checked against Redis 8.12.2.
    #[test]
    fn set_conditions() {
        let e = engine();
        run(&e, "SET k v");
        assert_eq!(run(&e, "SET k w IFEQ v"), Resp::ok());
        assert_eq!(run(&e, "SET k x IFNE w"), Resp::Null);
        assert_eq!(run(&e, "SET k y IFNE v GET"), bulk("w"));
        assert_eq!(run(&e, "SET k z IFEQ v GET"), bulk("y"));
        assert_eq!(run(&e, "GET k"), bulk("y"));
        assert_eq!(run(&e, "SET k z ifeq x IFEQ y"), Resp::ok());
        // A missing key: IFEQ and IFDEQ do not set, IFNE and IFDNE do.
        assert_eq!(run(&e, "SET m v IFEQ v"), Resp::Null);
        assert_eq!(run(&e, "SET m v IFDEQ 2d06800538d394c2"), Resp::Null);
        assert_eq!(run(&e, "EXISTS m"), Resp::Integer(0));
        assert_eq!(run(&e, "SET m v IFNE v GET EX 100"), Resp::Null);
        assert_eq!(run(&e, "TTL m"), Resp::Integer(100));
        assert_eq!(run(&e, "SET n v IFDNE short"), Resp::ok());
        // A successful conditional SET drops the expiry unless KEEPTTL.
        assert_eq!(run(&e, "SET m w IFEQ v KEEPTTL"), Resp::ok());
        assert_eq!(run(&e, "TTL m"), Resp::Integer(100));
        assert_eq!(run(&e, "SET m x IFEQ w"), Resp::ok());
        assert_eq!(run(&e, "TTL m"), Resp::Integer(-1));
        // An absolute time in the past deletes the key, if the condition holds.
        assert_eq!(run(&e, "SET m y IFEQ nope EXAT 1"), Resp::Null);
        assert_eq!(run(&e, "SET m y IFEQ x EXAT 1"), Resp::ok());
        assert_eq!(run(&e, "EXISTS m"), Resp::Integer(0));
        // The comparison is binary: the value is not cut at a NUL.
        assert_eq!(raw(&e, &[b"SET", b"b", b"a\0b"]), Resp::ok());
        assert_eq!(raw(&e, &[b"SET", b"b", b"c", b"IFEQ", b"a"]), Resp::Null);
        assert_eq!(raw(&e, &[b"SET", b"b", b"c", b"IFEQ\0x", b"a\0b"]), Resp::ok());

        run(&e, "RPUSH l a");
        for condition in ["IFEQ x", "IFNE x", "IFDEQ x", "IFDNE x", "IFNE x GET"] {
            assert!(is_error(&run(&e, &format!("SET l v {condition}")), WRONG_TYPE), "{condition}");
        }
        assert_eq!(run(&e, "TYPE l"), Resp::simple("list"));
    }

    #[test]
    fn set_digest_conditions() {
        let e = engine();
        run(&e, "SET k hello");
        assert_eq!(run(&e, "SET k w IFDEQ 9555E8555C62DCFD"), Resp::ok());
        run(&e, "SET k hello");
        assert_eq!(run(&e, "SET k w IFDNE 9555e8555c62dcfd"), Resp::Null);
        assert_eq!(run(&e, "SET k w IFDNE 9555e8555c62dcfe GET"), bulk("hello"));
        // Only the length is checked; anything else is just a mismatch.
        assert_eq!(run(&e, "SET k x IFDEQ g555e8555c62dcfd"), Resp::Null);
        assert_eq!(run(&e, "SET k x IFDNE gggggggggggggggg"), Resp::ok());
        let bad = Resp::error("ERR must be exactly 16 hexadecimal characters");
        assert_eq!(run(&e, "SET k v IFDEQ abc"), bad);
        assert_eq!(run(&e, "SET k v IFDNE 0123456789abcdef0"), bad);
        assert_eq!(raw(&e, &[b"SET", b"k", b"v", b"IFDEQ", b""]), bad);
        // Redis sends the old value and then this error; Cachyon one reply.
        assert_eq!(run(&e, "SET k v IFDEQ abc GET"), bad);
        assert_eq!(run(&e, "GET k"), bulk("x"));
        // The expiry is checked first, the digest only against a string.
        assert!(is_error(&run(&e, "SET k v IFDEQ zz EX abc"), NOT_INTEGER));
        assert!(is_error(&run(&e, "SET k v EX 0 IFDEQ zz"), "ERR invalid expire time"));
        run(&e, "RPUSH l a");
        assert!(is_error(&run(&e, "SET l v IFDEQ zz"), WRONG_TYPE));
    }

    #[test]
    fn set_condition_syntax() {
        let e = engine();
        run(&e, "SET k v");
        for options in [
            "IFEQ",
            "IFEQ v NX",
            "NX IFEQ v",
            "XX IFNE v",
            "IFEQ v IFNE w",
            "IFDNE 0123456789abcdef IFDEQ 0123456789abcdef",
            "IFEQ v KEEPTTL EX 1",
            "IFEQ v BOGUS",
        ] {
            assert_eq!(run(&e, &format!("SET k w {options}")), Resp::error(SYNTAX), "{options}");
        }
        assert_eq!(run(&e, "GET k"), bulk("v"));
        // Option names are C strings.
        assert_eq!(raw(&e, &[b"SET", b"k", b"w", b"nx\0zz"]), Resp::Null);
        assert_eq!(raw(&e, &[b"SET", b"t", b"w", b"EX\0", b"10"]), Resp::ok());
        assert_eq!(run(&e, "TTL t"), Resp::Integer(10));
    }

    /// The "Unsupported option" text, byte for byte as Redis 8.12.2 sends it.
    #[test]
    fn expire_unsupported_option_text() {
        let e = engine();
        run(&e, "SET k v");
        for (option, shown) in [
            (&b"k\r\n"[..], &b"k"[..]),
            (b"a\nb\n", b"a b"),
            (b"a\r\nb", b"a  b"),
            (b"\r\nab\r", b"  ab"),
            (b"\r\n", b""),
            (b"", b""),
            (b"\0\xff", b""),
            (b"ab\0cd", b"ab"),
            (b"a\r\0\n", b"a"),
            (b" a \t\n", b" a \t"),
            (b"\xc3\xa9\xff", b"\xc3\xa9\xff"),
        ] {
            let mut expected = b"ERR Unsupported option ".to_vec();
            expected.extend_from_slice(shown);
            let expected = Resp::Error(Bytes::from(expected));
            assert_eq!(raw(&e, &[b"EXPIRE", b"k", b"100", option]), expected, "{option:?}");
            assert_eq!(raw(&e, &[b"PEXPIRE", b"k", b"100", b"LT", option]), expected);
        }
        // Option names are C strings too.
        assert_eq!(raw(&e, &[b"EXPIRE", b"k", b"100", b"nx\0zz"]), Resp::Integer(1));
        assert_eq!(run(&e, "TTL k"), Resp::Integer(100));
    }

    #[test]
    fn expire_options() {
        let e = engine();
        run(&e, "SET k v");
        assert_eq!(run(&e, "EXPIRE k 100 XX"), Resp::Integer(0));
        assert_eq!(run(&e, "EXPIRE k 100 GT"), Resp::Integer(0));
        assert_eq!(run(&e, "TTL k"), Resp::Integer(-1));
        assert_eq!(run(&e, "EXPIRE k 100 LT"), Resp::Integer(1));
        assert_eq!(run(&e, "EXPIRE k 200 NX"), Resp::Integer(0));
        assert_eq!(run(&e, "EXPIRE k 200 LT"), Resp::Integer(0));
        assert_eq!(run(&e, "EXPIRE k 100 GT"), Resp::Integer(0));
        assert_eq!(run(&e, "EXPIRE k 200 gt"), Resp::Integer(1));
        assert_eq!(run(&e, "EXPIRE k 50 XX LT"), Resp::Integer(1));
        assert_eq!(run(&e, "TTL k"), Resp::Integer(50));
        assert_eq!(run(&e, "PERSIST k"), Resp::Integer(1));
        assert_eq!(run(&e, "PEXPIRE k 1500 NX"), Resp::Integer(1));
        assert_eq!(run(&e, "PTTL k"), Resp::Integer(1_500));
        assert_eq!(run(&e, "EXPIRE missing 10 NX"), Resp::Integer(0));

        assert_eq!(
            run(&e, "EXPIRE k 100 NX XX"),
            Resp::error("ERR NX and XX, GT or LT options at the same time are not compatible")
        );
        assert_eq!(
            run(&e, "EXPIRE k 100 GT LT"),
            Resp::error("ERR GT and LT options at the same time are not compatible")
        );
        assert_eq!(
            run(&e, "EXPIRE k 100 BOGUS"),
            Resp::error("ERR Unsupported option BOGUS")
        );
        assert_eq!(run(&e, "PTTL k"), Resp::Integer(1_500));
    }

    #[test]
    fn unknown_command_text_matches_redis() {
        let e = engine();
        assert_eq!(run(&e, "NOPE"), Resp::error("ERR unknown command 'NOPE'"));
        let long = "x".repeat(160);
        assert_eq!(
            run(&e, &format!("NOPE short {long} after")),
            Resp::error(format!(
                "ERR unknown command 'NOPE', with args beginning with: 'short' '{}' ",
                "x".repeat(120)
            ))
        );
        assert_eq!(
            run(&e, &format!("{long} a")),
            Resp::error(format!(
                "ERR unknown command '{}', with args beginning with: 'a' ",
                "x".repeat(128)
            ))
        );
        let reply = e.execute(&[
            Bytes::from_static(b"NOPE"),
            Bytes::from_static(b"\xff\xfe"),
            Bytes::from_static(b"a\0b"),
            Bytes::from_static(b"new\r\nline"),
        ]);
        assert_eq!(
            reply,
            Resp::Error(Bytes::from_static(
                b"ERR unknown command 'NOPE', with args beginning with: '\xff\xfe' 'a' 'new  line' "
            ))
        );
    }

    #[test]
    fn keys_expire() {
        let e = engine();
        assert_eq!(run_at(&e, 1_000, "SET k v PX 100"), Resp::ok());
        assert_eq!(run_at(&e, 1_099, "GET k"), bulk("v"));
        assert_eq!(run_at(&e, 1_100, "GET k"), Resp::Null);
        assert_eq!(run_at(&e, 1_100, "TTL k"), Resp::Integer(-2));
        // NX succeeds on a key that has expired but not been swept.
        assert_eq!(run_at(&e, 2_000, "SET j v PX 10"), Resp::ok());
        assert_eq!(run_at(&e, 3_000, "SET j w NX"), Resp::ok());
        assert_eq!(run_at(&e, 9_000, "GET j"), bulk("w"));
    }

    #[test]
    fn expire_ttl_persist() {
        let e = engine();
        assert_eq!(run(&e, "EXPIRE missing 10"), Resp::Integer(0));
        assert_eq!(run(&e, "TTL missing"), Resp::Integer(-2));
        assert_eq!(run(&e, "PERSIST missing"), Resp::Integer(0));
        run(&e, "SET k v");
        assert_eq!(run(&e, "TTL k"), Resp::Integer(-1));
        assert_eq!(run(&e, "PERSIST k"), Resp::Integer(0));
        assert_eq!(run(&e, "EXPIRE k 100"), Resp::Integer(1));
        assert_eq!(run(&e, "TTL k"), Resp::Integer(100));
        assert_eq!(run(&e, "PEXPIRE k 2499"), Resp::Integer(1));
        assert_eq!(run(&e, "PTTL k"), Resp::Integer(2_499));
        assert_eq!(run(&e, "TTL k"), Resp::Integer(2));
        assert_eq!(run(&e, "PEXPIRE k 2500"), Resp::Integer(1));
        assert_eq!(run(&e, "TTL k"), Resp::Integer(3));
        assert_eq!(run(&e, "PERSIST k"), Resp::Integer(1));
        assert_eq!(run(&e, "TTL k"), Resp::Integer(-1));

        assert_eq!(run(&e, "EXPIRE k 0"), Resp::Integer(1));
        assert_eq!(run(&e, "GET k"), Resp::Null);
        assert_eq!(run(&e, "EXPIRE k -1"), Resp::Integer(0));

        run(&e, "SET k v");
        assert!(is_error(&run(&e, "EXPIRE k abc"), NOT_INTEGER));
        assert!(is_error(
            &run(&e, "EXPIRE k 9223372036854775807"),
            "ERR invalid expire time in 'expire'"
        ));
        assert!(is_error(
            &run(&e, "PEXPIRE k 9223372036854775807"),
            "ERR invalid expire time in 'pexpire'"
        ));
        assert!(is_error(&run(&e, "EXPIRE k"), "ERR wrong number of arguments for 'expire'"));
        // A negative time that overflows is an error and leaves the key alone.
        assert!(is_error(
            &run(&e, "EXPIRE k -9223372036854775808"),
            "ERR invalid expire time in 'expire'"
        ));
        assert_eq!(run(&e, "EXISTS k"), Resp::Integer(1));
        run(&e, "SET gone v");
        assert_eq!(run(&e, "PEXPIRE gone -9223372036854775807"), Resp::Integer(1));
        assert_eq!(run(&e, "EXISTS gone"), Resp::Integer(0));
        assert_eq!(run(&e, "TTL k"), Resp::Integer(-1));
    }

    #[test]
    fn counters() {
        let e = engine();
        assert_eq!(run(&e, "INCR n"), Resp::Integer(1));
        assert_eq!(run(&e, "INCR n"), Resp::Integer(2));
        assert_eq!(run(&e, "DECR n"), Resp::Integer(1));
        assert_eq!(run(&e, "INCRBY n 41"), Resp::Integer(42));
        assert_eq!(run(&e, "DECRBY n 50"), Resp::Integer(-8));
        assert_eq!(run(&e, "INCRBY n -2"), Resp::Integer(-10));
        assert_eq!(run(&e, "GET n"), bulk("-10"));
        assert_eq!(run(&e, "DECR fresh"), Resp::Integer(-1));

        assert!(is_error(&run(&e, "INCR"), "ERR wrong number of arguments for 'incr'"));
        assert!(is_error(&run(&e, "INCR n 1"), "ERR wrong number of arguments for 'incr'"));
        assert!(is_error(&run(&e, "INCRBY n"), "ERR wrong number of arguments for 'incrby'"));
        assert!(is_error(&run(&e, "INCRBY n 1.5"), NOT_INTEGER));
    }

    #[test]
    fn counters_reject_non_integers_and_overflow() {
        let e = engine();
        for bad in ["abc", "1.0", "+1", "01", "-", "-0", "9223372036854775808"] {
            run(&e, &format!("SET s {bad}"));
            assert!(is_error(&run(&e, "INCR s"), NOT_INTEGER), "{bad}");
        }
        run(&e, "SET max 9223372036854775807");
        assert!(is_error(&run(&e, "INCR max"), "ERR increment or decrement would overflow"));
        assert_eq!(run(&e, "GET max"), bulk("9223372036854775807"));
        run(&e, "SET min -9223372036854775808");
        assert!(is_error(&run(&e, "DECR min"), "ERR increment or decrement would overflow"));
        assert!(is_error(
            &run(&e, "DECRBY min -9223372036854775808"),
            "ERR decrement would overflow"
        ));
        assert_eq!(run(&e, "INCRBY min 9223372036854775807"), Resp::Integer(-1));
    }

    #[test]
    fn incr_keeps_expiry() {
        let e = engine();
        run(&e, "SET n 5 EX 100");
        assert_eq!(run(&e, "INCR n"), Resp::Integer(6));
        assert_eq!(run(&e, "TTL n"), Resp::Integer(100));
    }

    #[test]
    fn concurrent_increments_are_not_lost() {
        let e = std::sync::Arc::new(engine());
        let threads: Vec<_> = (0..8)
            .map(|_| {
                let e = std::sync::Arc::clone(&e);
                std::thread::spawn(move || {
                    for _ in 0..5_000 {
                        run(&e, "INCR n");
                    }
                })
            })
            .collect();
        for thread in threads {
            thread.join().unwrap();
        }
        assert_eq!(run(&e, "GET n"), bulk("40000"));
    }

    /// `line` as a RESP command, with each `<long>` replaced by a 600-byte
    /// value (long enough to be stored outside the key's entry).
    fn wire(line: &str) -> Vec<u8> {
        let long = "x".repeat(600);
        let parts: Vec<&str> = line
            .split_whitespace()
            .map(|part| if part == "<long>" { long.as_str() } else { part })
            .collect();
        let mut out = format!("*{}\r\n", parts.len()).into_bytes();
        for part in parts {
            out.extend_from_slice(format!("${}\r\n{part}\r\n", part.len()).as_bytes());
        }
        out
    }

    /// Run `line` as the server does, from arguments that are slices of a
    /// read buffer, and report whether the buffer is free for reuse once
    /// the command is done: false if anything the command stored still
    /// shares it.
    fn run_from_buffer(e: &Engine, line: &str) -> bool {
        use crate::resp::CommandParser;
        use bytes::BytesMut;
        let mut parser = CommandParser::new();
        let mut input = BytesMut::with_capacity(4096);
        input.extend_from_slice(&wire(line));
        let base = input.as_ptr();
        {
            let args = parser.next(&mut input).unwrap().unwrap();
            let reply = e.execute_at(args, 1_000_000);
            assert!(!matches!(reply, Resp::Error(_)), "{line}: {reply:?}");
            reply.encode(&mut BytesMut::new());
        }
        // No command is left, so the parser lets go of the arguments.
        assert_eq!(parser.next(&mut input).unwrap(), None);
        assert!(input.is_empty());
        // The buffer is only reclaimed in place (rather than replaced) when
        // `input` is its only owner.
        input.reserve(4096);
        input.as_ptr() == base
    }

    #[test]
    fn stored_values_do_not_keep_the_command_buffer() {
        let e = engine();
        let commands = [
            "SET s v",
            "SET s <long>",
            "SET s v EX 100",
            "SET s <long> GET",
            "GETSET s w",
            "GETSET s <long>",
            "SETNX n1 v",
            "SETNX n2 <long>",
            "SETEX x 100 <long>",
            "PSETEX px1 1000 v",
            "PSETEX px2 1000 <long>",
            "SETRANGE rng1 3 <long>",
            "SETRANGE rng1 0 y",
            "MSET m1 a m2 <long>",
            "MSETNX mnx1 a mnx2 <long>",
            "INCRBYFLOAT flt1 0.5",
            "INCRBYFLOAT flt2 1e-3",
            "SET gdel1 <long>",
            "GETDEL gdel1",
            "APPEND a1 x",
            "APPEND a2 <long>",
            "APPEND a1 <long>",
            "APPEND a1 y",
            "INCR i",
            "INCRBY i 5",
            "RENAME m2 m3",
            "RPUSH l a b",
            "LPUSH l <long>",
            "LSET l 0 c",
            "LSET l 1 <long>",
            "HSET h f v",
            "HSET h f <long> g v",
            "HMSET h g v2 k <long>",
            "HINCRBY h n 1",
            "HINCRBY h n 1",
            "SADD t a b a",
            "SADD t a <long>",
            "ZADD z 1 a 2 b",
            "ZADD z 3 a 4 <long>",
            "ZADD z INCR 1 c",
            "ZINCRBY z 1 d",
            "ZINCRBY z 1 d",
            "EXPIRE l 100",
            "PERSIST l",
            "CLIENT SETNAME conn",
            "GET s",
            "HGETALL h",
            "LRANGE l 0 -1",
            "SMEMBERS t",
            "ZRANGE z 0 -1",
            "ECHO hi",
        ];
        for line in commands {
            assert!(run_from_buffer(&e, line), "{line} kept its command buffer");
        }
        let long = "x".repeat(600);
        let long = long.as_str();
        assert_eq!(run(&e, "GET s"), Resp::Bulk(Bytes::copy_from_slice(long.as_bytes())));
        assert_eq!(run(&e, "HGET h k"), Resp::Bulk(Bytes::copy_from_slice(long.as_bytes())));
        assert_eq!(run(&e, "LINDEX l 1"), Resp::Bulk(Bytes::copy_from_slice(long.as_bytes())));
    }

    #[test]
    fn time_reports_two_number_strings() {
        let e = engine();
        let Resp::Array(parts) = run(&e, "TIME") else { panic!("TIME did not return an array") };
        assert_eq!(parts.len(), 2);
        for part in parts {
            let Resp::Bulk(text) = part else { panic!("TIME element is not a bulk string") };
            let text = String::from_utf8_lossy(&text);
            assert!(text.parse::<u64>().is_ok(), "{text:?} is not a number");
        }
        assert_eq!(
            run(&e, "TIME x"),
            Resp::error("ERR wrong number of arguments for 'time' command")
        );
    }

    #[test]
    fn strlen_counts_bytes() {
        let e = engine();
        assert_eq!(run(&e, "STRLEN missing"), Resp::Integer(0));
        run(&e, "SET k hello");
        assert_eq!(run(&e, "STRLEN k"), Resp::Integer(5));
        assert_eq!(raw(&e, &[b"SET", b"empty", b""]), Resp::ok());
        assert_eq!(run(&e, "STRLEN empty"), Resp::Integer(0));
        run(&e, "RPUSH l a");
        assert!(is_error(&run(&e, "STRLEN l"), WRONG_TYPE));
        assert!(is_error(&run(&e, "STRLEN"), "ERR wrong number of arguments for 'strlen'"));
        assert!(is_error(&run(&e, "STRLEN k e"), "ERR wrong number of arguments"));
    }

    /// Checked against Redis 8.12.2 on "Hello World".
    #[test]
    fn getrange_and_substr() {
        let e = engine();
        raw(&e, &[b"SET", b"g", b"Hello World"]);
        assert_eq!(run(&e, "GETRANGE g 0 4"), bulk("Hello"));
        assert_eq!(run(&e, "GETRANGE g -5 -1"), bulk("World"));
        assert_eq!(run(&e, "GETRANGE g 0 -1"), bulk("Hello World"));
        assert_eq!(run(&e, "GETRANGE g 0 0"), bulk("H"));
        assert_eq!(run(&e, "GETRANGE g -1 -1"), bulk("d"));
        assert_eq!(run(&e, "GETRANGE g 10 10"), bulk("d"));
        assert_eq!(run(&e, "GETRANGE g -11 -11"), bulk("H"));
        assert_eq!(run(&e, "GETRANGE g -12 -1"), bulk("Hello World"));
        assert_eq!(run(&e, "GETRANGE g -100 100"), bulk("Hello World"));
        assert_eq!(run(&e, "GETRANGE g 0 -100"), bulk("H"));
        for empty in [
            "GETRANGE g 5 3",
            "GETRANGE g 100 200",
            "GETRANGE g 11 11",
            "GETRANGE g -1 -11",
            // Both negative and inverted: empty before either is clamped.
            "GETRANGE g -100 -200",
            "GETRANGE g -5 1",
            "GETRANGE missing 0 -1",
            "GETRANGE missing 0 100",
        ] {
            assert_eq!(run(&e, empty), Resp::Bulk(Bytes::new()), "{empty}");
        }
        // SUBSTR is the same command under another name.
        assert_eq!(run(&e, "SUBSTR g 0 4"), bulk("Hello"));
        assert_eq!(run(&e, "SUBSTR g -100 -200"), Resp::Bulk(Bytes::new()));
        run(&e, "RPUSH l a");
        assert!(is_error(&run(&e, "GETRANGE l 0 1"), WRONG_TYPE));
        // The indexes are read before the key is looked at.
        assert!(is_error(&run(&e, "GETRANGE missing a b"), NOT_INTEGER));
        assert!(is_error(&run(&e, "GETRANGE l a b"), NOT_INTEGER));
        assert!(is_error(&run(&e, "GETRANGE g 0"), "ERR wrong number of arguments"));
        assert!(is_error(&run(&e, "SUBSTR g 0"), "ERR wrong number of arguments for 'substr'"));
        assert!(is_error(&run(&e, "GETRANGE g 0 1 x"), "ERR wrong number of arguments"));
    }

    #[test]
    fn setrange() {
        let e = engine();
        // A missing key is created, padded with zero bytes.
        assert_eq!(run(&e, "SETRANGE s 5 hello"), Resp::Integer(10));
        assert_eq!(run(&e, "GET s"), Resp::Bulk(Bytes::from_static(b"\0\0\0\0\0hello")));
        assert_eq!(run(&e, "SETRANGE s 0 X"), Resp::Integer(10));
        assert_eq!(run(&e, "GET s"), Resp::Bulk(Bytes::from_static(b"X\0\0\0\0hello")));
        assert_eq!(run(&e, "SETRANGE s 10 !"), Resp::Integer(11));
        assert_eq!(run(&e, "STRLEN s"), Resp::Integer(11));
        // An empty value writes nothing, and does not create the key.
        assert_eq!(raw(&e, &[b"SETRANGE", b"absent", b"5", b""]), Resp::Integer(0));
        assert_eq!(run(&e, "EXISTS absent"), Resp::Integer(0));
        run(&e, "SET keep abc");
        assert_eq!(raw(&e, &[b"SETRANGE", b"keep", b"1", b""]), Resp::Integer(3));
        assert_eq!(run(&e, "GET keep"), bulk("abc"));
        // The expiry survives.
        run(&e, "SET t v EX 100");
        assert_eq!(run(&e, "SETRANGE t 1 xx"), Resp::Integer(3));
        assert_eq!(run(&e, "GET t"), bulk("vxx"));
        assert_eq!(run(&e, "TTL t"), Resp::Integer(100));

        run(&e, "RPUSH l a");
        assert!(is_error(&run(&e, "SETRANGE l 0 x"), WRONG_TYPE));
        // The type is checked before the empty value is.
        assert!(is_error(&raw(&e, &[b"SETRANGE", b"l", b"0", b""]), WRONG_TYPE));
        assert!(is_error(&run(&e, "SETRANGE s -1 x"), "ERR offset is out of range"));
        assert!(is_error(
            &raw(&e, &[b"SETRANGE", b"absent", b"-1", b""]),
            "ERR offset is out of range"
        ));
        assert!(is_error(&run(&e, "SETRANGE s abc x"), NOT_INTEGER));
        assert!(is_error(&run(&e, "SETRANGE s 1.5 x"), NOT_INTEGER));
        let too_long = "ERR string exceeds maximum allowed size (proto-max-bulk-len)";
        assert!(is_error(&run(&e, "SETRANGE s 536870912 x"), too_long));
        assert!(is_error(&run(&e, "SETRANGE absent 1000000000 x"), too_long));
        assert!(is_error(&run(&e, "SETRANGE s 9223372036854775808 x"), NOT_INTEGER));
        // An empty value on a missing key is not checked against the limit.
        assert_eq!(
            raw(&e, &[b"SETRANGE", b"absent", b"1000000000", b""]),
            Resp::Integer(0)
        );
        assert!(is_error(&run(&e, "SETRANGE s"), "ERR wrong number of arguments"));
        assert!(is_error(&run(&e, "SETRANGE s 0"), "ERR wrong number of arguments"));
        assert!(is_error(&run(&e, "SETRANGE s 0 a b"), "ERR wrong number of arguments"));
    }

    #[test]
    fn getdel() {
        let e = engine();
        assert_eq!(run(&e, "GETDEL missing"), Resp::Null);
        run(&e, "SET k v EX 100");
        assert_eq!(run(&e, "GETDEL k"), bulk("v"));
        assert_eq!(run(&e, "EXISTS k"), Resp::Integer(0));
        raw(&e, &[b"SET", b"e", b""]);
        assert_eq!(run(&e, "GETDEL e"), Resp::Bulk(Bytes::new()));
        assert_eq!(run(&e, "EXISTS e"), Resp::Integer(0));
        // A key of another type is left alone.
        run(&e, "RPUSH l a");
        assert!(is_error(&run(&e, "GETDEL l"), WRONG_TYPE));
        assert_eq!(run(&e, "EXISTS l"), Resp::Integer(1));
        assert!(is_error(&run(&e, "GETDEL"), "ERR wrong number of arguments for 'getdel'"));
        assert!(is_error(&run(&e, "GETDEL k l"), "ERR wrong number of arguments"));
    }

    /// Checked against Redis 8.12.2. `run` executes at 1_000_000 ms, that is
    /// 1000 s.
    #[test]
    fn getex() {
        let e = engine();
        assert_eq!(run(&e, "GETEX missing"), Resp::Null);
        run(&e, "SET k v EX 100");
        assert_eq!(run(&e, "GETEX k"), bulk("v"));
        assert_eq!(run(&e, "TTL k"), Resp::Integer(100));
        assert_eq!(run(&e, "GETEX k EX 50"), bulk("v"));
        assert_eq!(run(&e, "TTL k"), Resp::Integer(50));
        assert_eq!(run(&e, "GETEX k PX 1500"), bulk("v"));
        assert_eq!(run(&e, "PTTL k"), Resp::Integer(1_500));
        assert_eq!(run(&e, "GETEX k PERSIST"), bulk("v"));
        assert_eq!(run(&e, "TTL k"), Resp::Integer(-1));
        assert_eq!(run(&e, "GETEX k PERSIST PERSIST"), bulk("v"));
        assert_eq!(run(&e, "GETEX k EXAT 1100"), bulk("v"));
        assert_eq!(run(&e, "TTL k"), Resp::Integer(100));
        assert_eq!(run(&e, "GETEX k PXAT 1000500"), bulk("v"));
        assert_eq!(run(&e, "PTTL k"), Resp::Integer(500));
        // A repeated option is allowed, the last winning.
        assert_eq!(run(&e, "GETEX k EX 10 EX 20"), bulk("v"));
        assert_eq!(run(&e, "TTL k"), Resp::Integer(20));
        // A time already reached deletes the key.
        assert_eq!(run(&e, "GETEX k EXAT 5"), bulk("v"));
        assert_eq!(run(&e, "EXISTS k"), Resp::Integer(0));
        run(&e, "SET j v");
        assert_eq!(run(&e, "GETEX j PXAT 5"), bulk("v"));
        assert_eq!(run(&e, "EXISTS j"), Resp::Integer(0));

        // Option names are checked before the key, the amounts after it.
        assert_eq!(run(&e, "GETEX missing BOGUS"), Resp::error(SYNTAX));
        assert_eq!(run(&e, "GETEX missing EX 0"), Resp::Null);
        assert_eq!(run(&e, "GETEX missing EX abc"), Resp::Null);
        assert_eq!(run(&e, "GETEX missing EX"), Resp::error(SYNTAX));
        assert_eq!(run(&e, "GETEX missing EX 1 PERSIST"), Resp::error(SYNTAX));
        run(&e, "RPUSH l a");
        assert!(is_error(&run(&e, "GETEX l"), WRONG_TYPE));
        assert!(is_error(&run(&e, "GETEX l EX abc"), WRONG_TYPE));
        assert_eq!(run(&e, "GETEX l BOGUS"), Resp::error(SYNTAX));

        run(&e, "SET k v");
        for (options, expected) in [
            ("EX", Resp::error(SYNTAX)),
            ("BOGUS", Resp::error(SYNTAX)),
            ("EX abc", Resp::error(NOT_INTEGER)),
            ("EX 0", Resp::error("ERR invalid expire time in 'getex' command")),
            ("EX -1", Resp::error("ERR invalid expire time in 'getex' command")),
            ("PX 0", Resp::error("ERR invalid expire time in 'getex' command")),
            ("EXAT 0", Resp::error("ERR invalid expire time in 'getex' command")),
            ("EXAT -5", Resp::error("ERR invalid expire time in 'getex' command")),
            ("PXAT 0", Resp::error("ERR invalid expire time in 'getex' command")),
            ("EX 1 PX 2", Resp::error(SYNTAX)),
            ("EX 1 PERSIST", Resp::error(SYNTAX)),
            ("PERSIST EX 1", Resp::error(SYNTAX)),
            ("EX 5 extra", Resp::error(SYNTAX)),
        ] {
            assert_eq!(run(&e, &format!("GETEX k {options}")), expected, "{options}");
        }
        assert_eq!(run(&e, "EXISTS k"), Resp::Integer(1));
        assert!(is_error(&run(&e, "GETEX"), "ERR wrong number of arguments for 'getex'"));
        // Option names are C strings.
        assert_eq!(raw(&e, &[b"GETEX", b"k", b"ex\0zz", b"10"]), bulk("v"));
        assert_eq!(run(&e, "TTL k"), Resp::Integer(10));
    }

    /// Checked against Redis 8.12.2.
    #[test]
    fn incrbyfloat() {
        let e = engine();
        assert_eq!(run(&e, "INCRBYFLOAT f 1.5"), bulk("1.5"));
        assert_eq!(run(&e, "INCRBYFLOAT f 1"), bulk("2.5"));
        assert_eq!(run(&e, "INCRBYFLOAT f -0.5"), bulk("2"));
        // Decimal arithmetic, so this is the 0.3 a client expects, not the
        // nearest double's 0.30000000000000004.
        assert_eq!(run(&e, "INCRBYFLOAT d 0.1"), bulk("0.1"));
        assert_eq!(run(&e, "INCRBYFLOAT d 0.2"), bulk("0.3"));
        assert_eq!(run(&e, "GET d"), bulk("0.3"));
        assert_eq!(run(&e, "INCRBYFLOAT d 3.0e2"), bulk("300.3"));
        assert_eq!(run(&e, "INCRBYFLOAT d -300.3"), bulk("0"));
        assert_eq!(run(&e, "INCRBYFLOAT z -0.0"), bulk("0"));
        assert_eq!(run(&e, "INCRBYFLOAT big 1e30"), bulk("1000000000000000000000000000000"));
        assert_eq!(run(&e, "INCRBYFLOAT small 1e-17"), bulk("0.00000000000000001"));
        // Below the 17 decimal places Redis prints: rounds to zero.
        assert_eq!(run(&e, "INCRBYFLOAT tiny 1e-18"), bulk("0"));
        assert_eq!(run(&e, "GET tiny"), bulk("0"));
        // An existing value may be written in any form the parse accepts.
        raw(&e, &[b"SET", b"p", b"+1.5"]);
        assert_eq!(run(&e, "INCRBYFLOAT p 1"), bulk("2.5"));

        run(&e, "SET t 1.5 EX 100");
        assert_eq!(run(&e, "INCRBYFLOAT t 1"), bulk("2.5"));
        assert_eq!(run(&e, "TTL t"), Resp::Integer(100));

        let not_float = Resp::error("ERR value is not a valid float");
        // "0x10" is a deliberate divergence: Redis's strtold reads it as 16.
        for bad in ["nan", "NaN", "abc", "1e", "1.5x", " 1", "", "0x10"] {
            assert_eq!(
                raw(&e, &[b"INCRBYFLOAT", b"bad", bad.as_bytes()]),
                not_float,
                "{bad}"
            );
        }
        assert_eq!(run(&e, "EXISTS bad"), Resp::Integer(0));
        for infinite in ["inf", "-inf", "+inf", "infinity", "-Infinity"] {
            assert_eq!(
                run(&e, &format!("INCRBYFLOAT f {infinite}")),
                Resp::error(INCREMENT_NOT_FINITE),
                "{infinite}"
            );
        }
        // A stored infinity only fails when the sum is taken.
        for (stored, increment, expected) in [
            ("inf", "1", INCREMENT_NOT_FINITE),
            ("-inf", "1", INCREMENT_NOT_FINITE),
            ("inf", "nan", "ERR value is not a valid float"),
            ("nan", "1", "ERR value is not a valid float"),
            ("abc", "1", "ERR value is not a valid float"),
            (" 1", "1", "ERR value is not a valid float"),
            ("", "1", "ERR value is not a valid float"),
        ] {
            raw(&e, &[b"SET", b"s", stored.as_bytes()]);
            let reply = raw(&e, &[b"INCRBYFLOAT", b"s", increment.as_bytes()]);
            assert_eq!(reply, Resp::error(expected), "{stored} + {increment}");
        }
        run(&e, "RPUSH l a");
        assert!(is_error(&run(&e, "INCRBYFLOAT l 1"), WRONG_TYPE));
        assert!(is_error(&run(&e, "INCRBYFLOAT"), "ERR wrong number of arguments"));
        assert!(is_error(&run(&e, "INCRBYFLOAT f"), "ERR wrong number of arguments"));
        assert!(is_error(&run(&e, "INCRBYFLOAT f 1 2"), "ERR wrong number of arguments"));
    }

    #[test]
    fn msetnx() {
        let e = engine();
        assert_eq!(run(&e, "MSETNX a 1 b 2"), Resp::Integer(1));
        assert_eq!(run(&e, "MGET a b"), Resp::Array(vec![bulk("1"), bulk("2")]));
        // One key existing stops the whole command.
        assert_eq!(run(&e, "MSETNX c 3 a 4"), Resp::Integer(0));
        assert_eq!(run(&e, "EXISTS c"), Resp::Integer(0));
        assert_eq!(run(&e, "GET a"), bulk("1"));
        // A repeated key within the command is set, last wins.
        assert_eq!(run(&e, "MSETNX d x d y"), Resp::Integer(1));
        assert_eq!(run(&e, "GET d"), bulk("y"));
        assert_eq!(run(&e, "TTL d"), Resp::Integer(-1));
        // Any type of value blocks it.
        run(&e, "RPUSH l a");
        assert_eq!(run(&e, "MSETNX e 5 l 6"), Resp::Integer(0));
        assert_eq!(run(&e, "EXISTS e"), Resp::Integer(0));
        assert!(is_error(&run(&e, "MSETNX"), "ERR wrong number of arguments for 'msetnx'"));
        assert!(is_error(&run(&e, "MSETNX a"), "ERR wrong number of arguments"));
        assert!(is_error(&run(&e, "MSETNX a 1 b"), "ERR wrong number of arguments"));
    }

    #[test]
    fn psetex() {
        let e = engine();
        assert_eq!(run(&e, "PSETEX k 100000 v"), Resp::ok());
        assert_eq!(run(&e, "GET k"), bulk("v"));
        assert_eq!(run(&e, "PTTL k"), Resp::Integer(100_000));
        assert_eq!(run(&e, "PSETEX k 50000 w"), Resp::ok());
        assert_eq!(run(&e, "PTTL k"), Resp::Integer(50_000));
        run(&e, "RPUSH l a");
        assert_eq!(run(&e, "PSETEX l 100000 v"), Resp::ok());
        assert_eq!(run(&e, "TYPE l"), Resp::simple("string"));
        let invalid = "ERR invalid expire time in 'psetex'";
        for bad in ["0", "-1", "9223372036854775807", "9223372036854775806"] {
            assert!(is_error(&run(&e, &format!("PSETEX k {bad} v")), invalid), "{bad}");
        }
        for bad in ["abc", "1.5", ""] {
            assert_eq!(
                raw(&e, &[b"PSETEX", b"k", bad.as_bytes(), b"v"]),
                Resp::error(NOT_INTEGER),
                "{bad}"
            );
        }
        assert!(is_error(&run(&e, "PSETEX"), "ERR wrong number of arguments for 'psetex'"));
        assert!(is_error(&run(&e, "PSETEX k"), "ERR wrong number of arguments"));
        assert!(is_error(&run(&e, "PSETEX k 10"), "ERR wrong number of arguments"));
        assert!(is_error(&run(&e, "PSETEX k 10 v x"), "ERR wrong number of arguments"));
    }

    /// Checked against Redis 8.12.2, including the two error texts Redis only
    /// uses here.
    #[test]
    fn delex() {
        let e = engine();
        assert_eq!(run(&e, "DELEX missing"), Resp::Integer(0));
        run(&e, "SET k hello");
        assert_eq!(run(&e, "DELEX k"), Resp::Integer(1));
        assert_eq!(run(&e, "EXISTS k"), Resp::Integer(0));
        // With no condition, any type goes.
        run(&e, "RPUSH l a");
        assert_eq!(run(&e, "DELEX l"), Resp::Integer(1));
        assert_eq!(run(&e, "EXISTS l"), Resp::Integer(0));

        run(&e, "SET k hello");
        assert_eq!(run(&e, "DELEX k IFEQ hello"), Resp::Integer(1));
        run(&e, "SET k hello");
        assert_eq!(run(&e, "DELEX k IFEQ nope"), Resp::Integer(0));
        assert_eq!(run(&e, "DELEX k IFNE nope"), Resp::Integer(1));
        run(&e, "SET k hello");
        assert_eq!(run(&e, "DELEX k IFNE hello"), Resp::Integer(0));
        assert_eq!(run(&e, "EXISTS k"), Resp::Integer(1));
        assert_eq!(run(&e, "DELEX k ifeq hello"), Resp::Integer(1));
        // A missing key meets no condition, so nothing is deleted.
        for condition in ["IFEQ hello", "IFNE hello", "IFDEQ 9555e8555c62dcfd"] {
            assert_eq!(run(&e, &format!("DELEX absent {condition}")), Resp::Integer(0));
        }

        run(&e, "SET k hello");
        assert_eq!(run(&e, "DELEX k IFDEQ 9555e8555c62dcfd"), Resp::Integer(1));
        run(&e, "SET k hello");
        assert_eq!(run(&e, "DELEX k IFDNE 9555e8555c62dcfd"), Resp::Integer(0));
        assert_eq!(run(&e, "DELEX k IFDNE 0000000000000000"), Resp::Integer(1));
        run(&e, "SET k hello");
        // Case-insensitive, and anything that is not hexadecimal simply does
        // not match; only the length is checked.
        assert_eq!(run(&e, "DELEX k IFDEQ 9555E8555C62DCFD"), Resp::Integer(1));
        run(&e, "SET k hello");
        assert_eq!(run(&e, "DELEX k IFDEQ gggggggggggggggg"), Resp::Integer(0));
        let bad_digest = Resp::error("ERR must be exactly 16 hexadecimal characters");
        assert_eq!(run(&e, "DELEX k IFDEQ abc"), bad_digest);
        assert_eq!(run(&e, "DELEX k IFDNE 0123456789abcdef0"), bad_digest);
        // A condition needs a string; a missing key has none to compare.
        run(&e, "RPUSH l a");
        let not_string = Resp::error(CONDITION_NOT_STRING);
        for condition in ["IFEQ a", "IFNE a", "IFDEQ 9555e8555c62dcfd", "IFDEQ abc"] {
            assert_eq!(run(&e, &format!("DELEX l {condition}")), not_string, "{condition}");
        }
        assert_eq!(run(&e, "EXISTS l"), Resp::Integer(1));
        assert_eq!(run(&e, "DELEX absent IFDEQ abc"), Resp::Integer(0));

        // Exactly one condition and its operand: anything else is arity.
        let arity = Resp::error("ERR wrong number of arguments for 'delex' command");
        assert_eq!(run(&e, "DELEX"), arity);
        assert_eq!(run(&e, "DELEX k extra"), arity);
        assert_eq!(run(&e, "DELEX k IFEQ a extra"), arity);
        assert_eq!(run(&e, "DELEX k IFEQ a IFNE b"), arity);
        assert_eq!(
            run(&e, "DELEX k BOGUS v"),
            Resp::error("ERR Invalid condition. Use IFEQ, IFNE, IFDEQ, or IFDNE")
        );
        // A missing key is answered before the condition name is read, and a
        // key of another type before that.
        assert_eq!(run(&e, "DELEX absent BOGUS v"), Resp::Integer(0));
        assert_eq!(run(&e, "DELEX l BOGUS v"), Resp::error(CONDITION_NOT_STRING));
        // Condition names are C strings, and an empty value matches one.
        assert_eq!(raw(&e, &[b"DELEX", b"k", b"ifeq\0zz", b"hello"]), Resp::Integer(1));
        raw(&e, &[b"SET", b"k", b""]);
        assert_eq!(raw(&e, &[b"DELEX", b"k", b"IFEQ", b""]), Resp::Integer(1));
        assert_eq!(run(&e, "EXISTS k"), Resp::Integer(0));
    }
}
