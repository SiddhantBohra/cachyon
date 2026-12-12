//! Command dispatch and execution.

use crate::commands;
use crate::journal::Journal;
use crate::persist::Ticket;
use crate::resp::Resp;
use crate::store::{now_ms, Store};
use crate::value::ValueRef;
use bytes::Bytes;
use std::sync::Arc;
use std::time::{SystemTime, UNIX_EPOCH};

/// A command either produces a reply or fails with an error reply; using
/// `Result` lets handlers bail out with `?`.
pub(crate) type Reply = Result<Resp, Resp>;

pub(crate) const WRONG_TYPE: &str = "WRONGTYPE Operation against a key holding the wrong kind of value";
pub(crate) const NOT_INTEGER: &str = "ERR value is not an integer or out of range";
pub(crate) const SYNTAX: &str = "ERR syntax error";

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
            b"GET" => self.get(rest, now),
            b"DEL" => self.del(rest, now),
            b"EXISTS" => self.exists(rest, now),
            b"INCR" => self.incr_cmd("incr", rest, 1, false, now),
            b"DECR" => self.incr_cmd("decr", rest, -1, false, now),
            b"INCRBY" => self.incr_cmd("incrby", rest, 1, true, now),
            b"DECRBY" => self.incr_cmd("decrby", rest, -1, true, now),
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
        #[derive(PartialEq, Clone, Copy)]
        enum Expire {
            Ex,
            Px,
            ExAt,
            PxAt,
        }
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

/// SET's comparison conditions.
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
            "MSET m1 a m2 <long>",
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
}
