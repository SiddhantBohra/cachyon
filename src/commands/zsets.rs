//! Sorted-set commands.

use crate::engine::{parse_i64, wrong_arity, Reply, NOT_INTEGER, SYNTAX, WRONG_TYPE};
use crate::commands::owned;
use crate::resp::Resp;
use crate::store::{Shard, Store};
use crate::value::{Value, ValueRef, ZSet};
use bytes::Bytes;

const NOT_FLOAT: &str = "ERR value is not a valid float";
const NAN_RESULT: &str = "ERR resulting score is not a number (NaN)";
const BAD_BOUND: &str = "ERR min or max is not a float";

/// Run `name` (already upper-cased) if it is one of this module's commands;
/// return `None` if it is not.
pub(crate) fn dispatch(store: &Store, name: &[u8], args: &[Bytes], now: u64) -> Option<Reply> {
    Some(match name {
        b"ZADD" => zadd(store, args, now),
        b"ZREM" => zrem(store, args, now),
        b"ZRANGE" => zrange("zrange", false, store, args, now),
        b"ZREVRANGE" => zrange("zrevrange", true, store, args, now),
        b"ZSCORE" => zscore(store, args, now),
        b"ZCARD" => zcard(store, args, now),
        b"ZRANK" => zrank(store, args, now),
        b"ZINCRBY" => zincrby(store, args, now),
        b"ZRANGEBYSCORE" => zrangebyscore(store, args, now),
        _ => return None,
    })
}

/// The sorted set under `key`: `Ok(None)` if the key is missing, an error if
/// it holds another type.
fn read_zset<'a>(shard: &'a mut Shard, key: &[u8], now: u64) -> Result<Option<&'a ZSet>, Resp> {
    match shard.get(key, now) {
        None => Ok(None),
        Some(ValueRef::ZSet(zset)) => Ok(Some(zset)),
        Some(_) => Err(Resp::error(WRONG_TYPE)),
    }
}

fn score_bulk(score: f64) -> Resp {
    Resp::Bulk(Bytes::from(format_score(score)))
}

/// `ZADD key [NX|XX] [GT|LT] [CH] [INCR] score member [score member ...]`
fn zadd(store: &Store, args: &[Bytes], now: u64) -> Reply {
    if args.len() < 3 {
        return Err(wrong_arity("zadd"));
    }
    let key = &args[0];
    let (mut nx, mut xx, mut gt, mut lt, mut ch, mut incr) =
        (false, false, false, false, false, false);
    let mut first_pair = 1;
    for option in &args[1..] {
        match option.to_ascii_uppercase().as_slice() {
            b"NX" => nx = true,
            b"XX" => xx = true,
            b"GT" => gt = true,
            b"LT" => lt = true,
            b"CH" => ch = true,
            b"INCR" => incr = true,
            _ => break,
        }
        first_pair += 1;
    }
    let pairs = &args[first_pair..];
    if pairs.is_empty() || !pairs.len().is_multiple_of(2) {
        return Err(Resp::error(SYNTAX));
    }
    if nx && xx {
        return Err(Resp::error(
            "ERR XX and NX options at the same time are not compatible",
        ));
    }
    if (nx && (gt || lt)) || (gt && lt) {
        return Err(Resp::error(
            "ERR GT, LT, and/or NX options at the same time are not compatible",
        ));
    }
    if incr && pairs.len() > 2 {
        return Err(Resp::error(
            "ERR INCR option supports a single increment-element pair",
        ));
    }
    // Every score is checked before anything is changed.
    let scores = pairs
        .chunks_exact(2)
        .map(|pair| parse_score(&pair[0]).ok_or_else(|| Resp::error(NOT_FLOAT)))
        .collect::<Result<Vec<f64>, Resp>>()?;

    let mut shard = store.lock(key);
    let missing = read_zset(&mut shard, key, now)?.is_none();
    if missing && xx {
        // Nothing can be added, so do not create the key.
        return Ok(if incr { Resp::Null } else { Resp::Integer(0) });
    }
    // From here a missing key always gains its first member: without XX a
    // new member is added whatever the other options say.
    let Value::ZSet(zset) = shard.get_or_insert_with(key, now, || Value::ZSet(ZSet::new())) else {
        return Err(Resp::error(WRONG_TYPE));
    };

    let (mut added, mut updated) = (0i64, 0i64);
    let mut incr_result = None;
    for (pair, &score) in pairs.chunks_exact(2).zip(&scores) {
        let member = &pair[1];
        match zset.score(member) {
            Some(_) if nx => {}
            Some(old) => {
                let new = if incr { old + score } else { score };
                if new.is_nan() {
                    return Err(Resp::error(NAN_RESULT));
                }
                if (gt && new <= old) || (lt && new >= old) {
                    continue;
                }
                if new != old {
                    // An existing member keeps its stored name, so this
                    // handle is not kept and need not be copied.
                    zset.insert(member.clone(), new + 0.0);
                    updated += 1;
                }
                incr_result = Some(new);
            }
            None if xx => {}
            None => {
                // Adding 0.0 turns -0 into 0, as Redis stores it.
                zset.insert(owned(member), score + 0.0);
                added += 1;
                incr_result = Some(score);
            }
        }
    }
    if added + updated > 0 {
        shard.mark_changed();
    }
    Ok(if incr {
        incr_result.map_or(Resp::Null, score_bulk)
    } else {
        Resp::Integer(if ch { added + updated } else { added })
    })
}

/// `ZINCRBY key increment member`
fn zincrby(store: &Store, args: &[Bytes], now: u64) -> Reply {
    let [key, delta, member] = args else {
        return Err(wrong_arity("zincrby"));
    };
    let delta = parse_score(delta).ok_or_else(|| Resp::error(NOT_FLOAT))?;
    let mut shard = store.lock(key);
    let old = read_zset(&mut shard, key, now)?.and_then(|zset| zset.score(member));
    let new = old.map_or(delta, |old| old + delta);
    if new.is_nan() {
        return Err(Resp::error(NAN_RESULT));
    }
    if let Value::ZSet(zset) = shard.get_or_insert_with(key, now, || Value::ZSet(ZSet::new())) {
        // An existing member keeps its stored name; only a new one is copied.
        let member = if old.is_some() { member.clone() } else { owned(member) };
        zset.insert(member, new + 0.0);
        shard.mark_changed();
    }
    Ok(score_bulk(new))
}

/// `ZREM key member [member ...]`
fn zrem(store: &Store, args: &[Bytes], now: u64) -> Reply {
    let [key, members @ ..] = args else {
        return Err(wrong_arity("zrem"));
    };
    if members.is_empty() {
        return Err(wrong_arity("zrem"));
    }
    let mut shard = store.lock(key);
    let removed = match shard.get_mut(key, now) {
        None => 0,
        Some(Value::ZSet(zset)) => members.iter().filter(|member| zset.remove(member)).count(),
        Some(_) => return Err(Resp::error(WRONG_TYPE)),
    };
    if removed > 0 {
        shard.mark_changed();
    }
    shard.remove_if_empty(key);
    Ok(Resp::Integer(removed as i64))
}

/// `ZSCORE key member`
fn zscore(store: &Store, args: &[Bytes], now: u64) -> Reply {
    let [key, member] = args else {
        return Err(wrong_arity("zscore"));
    };
    let mut shard = store.lock(key);
    let score = read_zset(&mut shard, key, now)?.and_then(|zset| zset.score(member));
    Ok(score.map_or(Resp::Null, score_bulk))
}

/// `ZCARD key`
fn zcard(store: &Store, args: &[Bytes], now: u64) -> Reply {
    let [key] = args else {
        return Err(wrong_arity("zcard"));
    };
    let mut shard = store.lock(key);
    let len = read_zset(&mut shard, key, now)?.map_or(0, ZSet::len);
    Ok(Resp::Integer(len as i64))
}

/// `ZRANK key member [WITHSCORE]`
fn zrank(store: &Store, args: &[Bytes], now: u64) -> Reply {
    let (key, member, with_score) = match args {
        [key, member] => (key, member, false),
        [key, member, option] => {
            if !option.eq_ignore_ascii_case(b"WITHSCORE") {
                return Err(Resp::error(SYNTAX));
            }
            (key, member, true)
        }
        _ => return Err(wrong_arity("zrank")),
    };
    let mut shard = store.lock(key);
    let found = read_zset(&mut shard, key, now)?
        .and_then(|zset| Some((zset.rank(member)?, zset.score(member)?)));
    Ok(match (found, with_score) {
        (Some((rank, _)), false) => Resp::Integer(rank as i64),
        (Some((rank, score)), true) => {
            Resp::Array(vec![Resp::Integer(rank as i64), score_bulk(score)])
        }
        (None, false) => Resp::Null,
        (None, true) => Resp::NullArray,
    })
}

/// The reply to a range command: members, each followed by its score if
/// `with_scores`.
fn range_reply<'a>(items: impl Iterator<Item = (&'a Bytes, f64)>, with_scores: bool) -> Resp {
    let mut reply = Vec::new();
    for (member, score) in items {
        reply.push(Resp::Bulk(member.clone()));
        if with_scores {
            reply.push(score_bulk(score));
        }
    }
    Resp::Array(reply)
}

/// `ZRANGE key start stop [WITHSCORES]` and `ZREVRANGE`, by rank. The
/// BYSCORE, BYLEX, REV and LIMIT forms of ZRANGE are not supported and are
/// syntax errors.
fn zrange(name: &str, reverse: bool, store: &Store, args: &[Bytes], now: u64) -> Reply {
    let [key, start, stop, options @ ..] = args else {
        return Err(wrong_arity(name));
    };
    let mut with_scores = false;
    for option in options {
        if !option.eq_ignore_ascii_case(b"WITHSCORES") {
            return Err(Resp::error(SYNTAX));
        }
        with_scores = true;
    }
    let start = parse_i64(start).ok_or_else(|| Resp::error(NOT_INTEGER))?;
    let stop = parse_i64(stop).ok_or_else(|| Resp::error(NOT_INTEGER))?;

    let mut shard = store.lock(key);
    let Some(zset) = read_zset(&mut shard, key, now)? else {
        return Ok(Resp::Array(Vec::new()));
    };
    // Negative indexes count from the end; then clamp to the set.
    let len = zset.len() as i64;
    let start = if start < 0 { (start + len).max(0) } else { start };
    let stop = if stop < 0 { stop + len } else { stop.min(len - 1) };
    if start > stop || start >= len {
        return Ok(Resp::Array(Vec::new()));
    }
    let (start, stop) = (start as usize, stop as usize);
    Ok(if reverse {
        // Ranks counted from the end, as ascending ranks.
        let len = len as usize;
        range_reply(zset.range(len - 1 - stop, len - start).rev(), with_scores)
    } else {
        range_reply(zset.range(start, stop + 1), with_scores)
    })
}

/// One end of a score range.
struct Bound {
    score: f64,
    exclusive: bool,
}

/// `ZRANGEBYSCORE key min max [WITHSCORES] [LIMIT offset count]`
fn zrangebyscore(store: &Store, args: &[Bytes], now: u64) -> Reply {
    let [key, min, max, options @ ..] = args else {
        return Err(wrong_arity("zrangebyscore"));
    };
    // Redis reads the options before the bounds, so their errors come first.
    let mut with_scores = false;
    let mut limit: Option<(i64, i64)> = None;
    let mut options = options.iter();
    while let Some(option) = options.next() {
        if option.eq_ignore_ascii_case(b"WITHSCORES") {
            with_scores = true;
        } else if option.eq_ignore_ascii_case(b"LIMIT") {
            let (Some(offset), Some(count)) = (options.next(), options.next()) else {
                return Err(Resp::error(SYNTAX));
            };
            let offset = parse_i64(offset).ok_or_else(|| Resp::error(NOT_INTEGER))?;
            let count = parse_i64(count).ok_or_else(|| Resp::error(NOT_INTEGER))?;
            limit = Some((offset, count));
        } else {
            return Err(Resp::error(SYNTAX));
        }
    }
    let min = parse_bound(min).ok_or_else(|| Resp::error(BAD_BOUND))?;
    let max = parse_bound(max).ok_or_else(|| Resp::error(BAD_BOUND))?;

    let mut shard = store.lock(key);
    let Some(zset) = read_zset(&mut shard, key, now)? else {
        return Ok(Resp::Array(Vec::new()));
    };
    // A negative offset selects nothing; a negative count means no limit.
    let (skip, take) = match limit {
        None => (0, usize::MAX),
        Some((offset, _)) if offset < 0 => (0, 0),
        Some((offset, count)) => (
            usize::try_from(offset).unwrap_or(usize::MAX),
            usize::try_from(count).unwrap_or(usize::MAX),
        ),
    };
    // The members in range are those ranked from `first` up to `end`; both
    // are found by score in O(log n).
    let first = zset.count_below(min.score, min.exclusive);
    let end = zset.count_below(max.score, !max.exclusive);
    if first >= end {
        return Ok(Resp::Array(Vec::new()));
    }
    let start = first.saturating_add(skip).min(end);
    let stop = start.saturating_add(take).min(end);
    Ok(range_reply(zset.range(start, stop), with_scores))
}

// ---------------------------------------------------------------------------
// Reading scores
// ---------------------------------------------------------------------------

/// Parse a score argument (ZADD, ZINCRBY) as Redis does: the whole text must
/// be a number C's `strtod` accepts, with no leading whitespace. NaN and
/// values too large for a double are rejected, and so is a non-zero number
/// too small to be told from zero.
fn parse_score(text: &[u8]) -> Option<f64> {
    match strtod(text)? {
        (value, false) => Some(value),
        (_, true) => None,
    }
}

/// Parse a ZRANGEBYSCORE bound: an optional `(` for "exclusive", then a
/// number. Redis is laxer here than for scores: an empty number is 0,
/// leading whitespace is skipped, text after a NUL byte is ignored, and
/// out-of-range values become infinity or zero.
fn parse_bound(text: &[u8]) -> Option<Bound> {
    let (exclusive, text) = match text.strip_prefix(b"(") {
        Some(rest) => (true, rest),
        None => (false, text),
    };
    let text = text.split(|&b| b == 0).next().unwrap_or(text);
    let score = if text.is_empty() {
        0.0
    } else {
        let spaces = text
            .iter()
            .take_while(|&&b| matches!(b, b' ' | b'\t' | b'\n' | 0x0b | 0x0c | b'\r'))
            .count();
        strtod(&text[spaces..])?.0
    };
    Some(Bound { score, exclusive })
}

/// What C's `strtod` makes of `text`, provided it accepts all of it and the
/// result is not NaN. The flag is true when the value was out of range:
/// rounded to infinity, or a non-zero number rounded to zero.
fn strtod(text: &[u8]) -> Option<(f64, bool)> {
    let (negative, body) = match text {
        [b'-', rest @ ..] => (true, rest),
        [b'+', rest @ ..] => (false, rest),
        _ => (false, text),
    };
    if let [b'0', b'x' | b'X', hex @ ..] = body {
        let (value, out_of_range) = parse_hex(hex)?;
        return Some((if negative { -value } else { value }, out_of_range));
    }
    // For decimal numbers and infinity, Rust accepts exactly what strtod
    // does (it adds nothing but NaN, rejected below).
    let value: f64 = std::str::from_utf8(text).ok()?.parse().ok()?;
    if value.is_nan() {
        return None;
    }
    let out_of_range = if value.is_infinite() {
        !matches!(body.first(), Some(b'i' | b'I'))
    } else {
        // A zero result from a mantissa with a non-zero digit underflowed.
        value == 0.0
            && body
                .iter()
                .take_while(|&&b| !matches!(b, b'e' | b'E'))
                .any(|b| matches!(b, b'1'..=b'9'))
    };
    Some((value, out_of_range))
}

/// Parse the part of a C hexadecimal float after `0x`:
/// `hexdigits[.hexdigits][p[+-]decdigits]`, correctly rounded.
fn parse_hex(text: &[u8]) -> Option<(f64, bool)> {
    // The value is `mantissa * 2^exponent`; `sticky` records non-zero digits
    // that did not fit in the mantissa.
    let (mut mantissa, mut sticky, mut exponent) = (0u64, false, 0i64);
    let (mut digits, mut seen_point) = (0usize, false);
    let mut rest = text;
    while let [byte, tail @ ..] = rest {
        if *byte == b'.' && !seen_point {
            seen_point = true;
        } else if let Some(digit) = (*byte as char).to_digit(16) {
            digits += 1;
            if mantissa >> 60 == 0 {
                mantissa = mantissa << 4 | u64::from(digit);
                if seen_point {
                    exponent -= 4;
                }
            } else {
                sticky |= digit != 0;
                if !seen_point {
                    exponent += 4;
                }
            }
        } else {
            break;
        }
        rest = tail;
    }
    if digits == 0 {
        return None;
    }
    if let [marker, power @ ..] = rest {
        if !matches!(marker, b'p' | b'P') {
            return None;
        }
        let (negative, power) = match power {
            [b'-', rest @ ..] => (true, rest),
            [b'+', rest @ ..] => (false, rest),
            _ => (false, power),
        };
        if power.is_empty() || !power.iter().all(u8::is_ascii_digit) {
            return None;
        }
        let power = power.iter().fold(0i64, |acc, digit| {
            acc.saturating_mul(10).saturating_add(i64::from(digit - b'0'))
        });
        exponent = exponent.saturating_add(if negative { -power } else { power });
    }
    Some(scale_binary(mantissa, sticky, exponent))
}

/// `mantissa * 2^exponent` rounded once to the nearest double (ties to
/// even), with the out-of-range flag described at [`strtod`].
fn scale_binary(mantissa: u64, sticky: bool, exponent: i64) -> (f64, bool) {
    if mantissa == 0 {
        return (0.0, false);
    }
    // Put the leading 1 at bit 63. The lowest bit is far below the rounding
    // position, so it can carry the sticky flag.
    let shift = mantissa.leading_zeros();
    let mantissa = mantissa << shift | u64::from(sticky);
    let exponent = exponent.saturating_sub(i64::from(shift));
    // The value lies in [2^top, 2^(top+1)).
    let top = exponent.saturating_add(63);
    if top > 1023 {
        return (f64::INFINITY, true);
    }
    if top < -1075 {
        // Below half the smallest subnormal.
        return (0.0, true);
    }
    // Subnormal numbers keep fewer than 53 bits.
    let kept = if top >= -1022 { 53 } else { 1075 + top };
    let dropped = 64 - kept;
    let (quotient, round_up) = if dropped == 64 {
        (0, mantissa > 1 << 63)
    } else {
        let quotient = mantissa >> dropped;
        let remainder = mantissa & ((1u64 << dropped) - 1);
        let half = 1u64 << (dropped - 1);
        let round_up = remainder > half || (remainder == half && quotient & 1 == 1);
        (quotient, round_up)
    };
    let quotient = quotient + u64::from(round_up);
    // `quotient` counts units of 2^unit, and unit >= -1074 by construction,
    // so the product below is exact unless it overflows.
    let unit = exponent + dropped;
    let unit_value = if unit >= -1022 {
        f64::from_bits(((unit + 1023) as u64) << 52)
    } else {
        f64::from_bits(1u64 << (unit + 1074))
    };
    let value = quotient as f64 * unit_value;
    (value, value.is_infinite() || value == 0.0)
}

// ---------------------------------------------------------------------------
// Writing scores
// ---------------------------------------------------------------------------

/// Format a score as Redis does in a RESP2 reply. Whole numbers up to 2^62
/// are written as integers; everything else goes through the same Grisu2
/// routine Redis uses (`fpconv_dtoa`), which usually but not always gives
/// the shortest text that reads back as the same double, so a plain
/// shortest-form formatter would not match (1e23 is `99999999999999990000000`).
fn format_score(score: f64) -> String {
    const INTEGER_LIMIT: f64 = 4_611_686_018_427_387_904.0; // 2^62
    if score.is_nan() {
        return "nan".to_string();
    }
    if score.is_infinite() {
        return if score > 0.0 { "inf" } else { "-inf" }.to_string();
    }
    let negative = score.is_sign_negative();
    if score == 0.0 {
        return if negative { "-0" } else { "0" }.to_string();
    }
    if score.abs() <= INTEGER_LIMIT && score == score.trunc() {
        return (score as i64).to_string();
    }
    let (digits, exponent) = grisu2(score.abs());
    let mut text = String::with_capacity(25);
    if negative {
        text.push('-');
    }
    emit_digits(&digits, exponent, negative, &mut text);
    text
}

/// Lay out the decimal `digits * 10^k` the way `fpconv_dtoa` does.
fn emit_digits(digits: &[u8], k: i32, negative: bool, out: &mut String) {
    let push = |out: &mut String, digits: &[u8]| out.extend(digits.iter().map(|&d| d as char));
    let count = digits.len() as i32;
    let exponent = k + count - 1;
    // A whole number with few trailing zeros.
    if k >= 0 && exponent.abs() < count + 7 {
        push(out, digits);
        out.extend(std::iter::repeat_n('0', k as usize));
        return;
    }
    // A decimal fraction without an exponent.
    if k < 0 && (k > -7 || exponent.abs() < 4) {
        let point = count + k;
        if point <= 0 {
            out.push_str("0.");
            out.extend(std::iter::repeat_n('0', (-point) as usize));
            push(out, digits);
        } else {
            push(out, &digits[..point as usize]);
            out.push('.');
            push(out, &digits[point as usize..]);
        }
        return;
    }
    // Scientific notation: d[.ddd]e(+|-)N.
    let digits = &digits[..digits.len().min(18 - usize::from(negative))];
    push(out, &digits[..1]);
    if digits.len() > 1 {
        out.push('.');
        push(out, &digits[1..]);
    }
    out.push('e');
    out.push(if exponent < 0 { '-' } else { '+' });
    out.push_str(&exponent.abs().to_string());
}

/// A binary floating-point number `frac * 2^exp` with a 64-bit mantissa.
#[derive(Clone, Copy)]
struct Fp {
    frac: u64,
    exp: i32,
}

const HIDDEN_BIT: u64 = 1 << 52;

/// Grisu2 as implemented by Redis's `fpconv`: decimal digits (ASCII) and a
/// power of ten such that `digits * 10^k` reads back as `value`. `value`
/// must be finite and positive.
fn grisu2(value: f64) -> (Vec<u8>, i32) {
    let bits = value.to_bits();
    let mut w = Fp {
        frac: bits & (HIDDEN_BIT - 1),
        exp: ((bits >> 52) & 0x7ff) as i32,
    };
    if w.exp != 0 {
        w.frac += HIDDEN_BIT;
        w.exp -= 1075;
    } else {
        w.exp = -1074;
    }

    // The neighbouring doubles' midpoints, scaled to a common exponent.
    let mut upper = Fp { frac: (w.frac << 1) + 1, exp: w.exp - 1 };
    while upper.frac & (HIDDEN_BIT << 1) == 0 {
        upper.frac <<= 1;
        upper.exp -= 1;
    }
    upper.frac <<= 10;
    upper.exp -= 10;
    let lower_shift = if w.frac == HIDDEN_BIT { 2 } else { 1 };
    let mut lower = Fp { frac: (w.frac << lower_shift) - 1, exp: w.exp - lower_shift };
    lower.frac <<= lower.exp - upper.exp;
    lower.exp = upper.exp;

    while w.frac & HIDDEN_BIT == 0 {
        w.frac <<= 1;
        w.exp -= 1;
    }
    w.frac <<= 11;
    w.exp -= 11;

    let (power, power_of_ten) = cached_power(upper.exp);
    let w = multiply(w, power);
    let mut upper = multiply(upper, power);
    let mut lower = multiply(lower, power);
    lower.frac += 1;
    upper.frac -= 1;

    let mut k = -power_of_ten;
    let digits = generate_digits(w, upper, lower, &mut k);
    (digits, k)
}

/// The cached power of ten that brings a number with binary exponent `exp`
/// into the range the digit generator needs, and its decimal exponent.
fn cached_power(exp: i32) -> (Fp, i32) {
    const FIRST_POWER: i32 = -348;
    const STEP: i32 = 8;
    let approx = (f64::from(-(exp + POWERS_OF_TEN.len() as i32)) * 0.301_029_995_663_981_14) as i32;
    let mut index = ((approx - FIRST_POWER) / STEP) as usize;
    loop {
        let (frac, power_exp) = POWERS_OF_TEN[index];
        let current = exp + power_exp + 64;
        if current < -60 {
            index += 1;
        } else if current > -32 {
            index -= 1;
        } else {
            return (Fp { frac, exp: power_exp }, FIRST_POWER + index as i32 * STEP);
        }
    }
}

fn multiply(a: Fp, b: Fp) -> Fp {
    const LOW: u64 = 0xffff_ffff;
    let ah_bl = (a.frac >> 32) * (b.frac & LOW);
    let al_bh = (a.frac & LOW) * (b.frac >> 32);
    let al_bl = (a.frac & LOW) * (b.frac & LOW);
    let ah_bh = (a.frac >> 32) * (b.frac >> 32);
    // Round the discarded low half up.
    let carry = (ah_bl & LOW) + (al_bh & LOW) + (al_bl >> 32) + (1 << 31);
    Fp {
        frac: ah_bh + (ah_bl >> 32) + (al_bh >> 32) + (carry >> 32),
        exp: a.exp + b.exp + 64,
    }
}

/// Nudge the last digit down while that brings the text closer to the value.
fn round_digit(digits: &mut [u8], delta: u64, mut rem: u64, kappa: u64, frac: u64) {
    while rem < frac
        && delta.wrapping_sub(rem) >= kappa
        && (rem.wrapping_add(kappa) < frac || frac - rem > rem.wrapping_add(kappa) - frac)
    {
        if let Some(last) = digits.last_mut() {
            *last -= 1;
        }
        rem = rem.wrapping_add(kappa);
    }
}

fn generate_digits(w: Fp, upper: Fp, lower: Fp, k: &mut i32) -> Vec<u8> {
    let wfrac = upper.frac - w.frac;
    let mut delta = upper.frac - lower.frac;
    let shift = (-upper.exp) as u32;
    let one = 1u64 << shift;
    let mut part1 = upper.frac >> shift;
    let mut part2 = upper.frac & (one - 1);

    let mut digits = Vec::with_capacity(18);
    let mut kappa = 10;
    // The integer part, from the 10^9 digit down.
    let mut div = 1_000_000_000u64;
    while kappa > 0 {
        let digit = part1 / div;
        if digit != 0 || !digits.is_empty() {
            digits.push(b'0' + digit as u8);
        }
        part1 -= digit * div;
        kappa -= 1;
        let rest = (part1 << shift) + part2;
        if rest <= delta {
            *k += kappa;
            round_digit(&mut digits, delta, rest, div << shift, wfrac);
            return digits;
        }
        div /= 10;
    }
    // The fractional part.
    let mut unit = 10u64;
    loop {
        part2 = part2.wrapping_mul(10);
        delta = delta.wrapping_mul(10);
        kappa -= 1;
        let digit = part2 >> shift;
        if digit != 0 || !digits.is_empty() {
            digits.push(b'0' + digit as u8);
        }
        part2 &= one - 1;
        if part2 < delta {
            *k += kappa;
            round_digit(&mut digits, delta, part2, one, wfrac.wrapping_mul(unit));
            return digits;
        }
        unit = unit.wrapping_mul(10);
    }
}

/// 10^-348, 10^-340, ... 10^340 as (64-bit mantissa, binary exponent).
#[rustfmt::skip]
const POWERS_OF_TEN: [(u64, i32); 87] = [
    (0xfa8fd5a0081c0288, -1220), (0xbaaee17fa23ebf76, -1193), (0x8b16fb203055ac76, -1166),
    (0xcf42894a5dce35ea, -1140), (0x9a6bb0aa55653b2d, -1113), (0xe61acf033d1a45df, -1087),
    (0xab70fe17c79ac6ca, -1060), (0xff77b1fcbebcdc4f, -1034), (0xbe5691ef416bd60c, -1007),
    (0x8dd01fad907ffc3c, -980), (0xd3515c2831559a83, -954), (0x9d71ac8fada6c9b5, -927),
    (0xea9c227723ee8bcb, -901), (0xaecc49914078536d, -874), (0x823c12795db6ce57, -847),
    (0xc21094364dfb5637, -821), (0x9096ea6f3848984f, -794), (0xd77485cb25823ac7, -768),
    (0xa086cfcd97bf97f4, -741), (0xef340a98172aace5, -715), (0xb23867fb2a35b28e, -688),
    (0x84c8d4dfd2c63f3b, -661), (0xc5dd44271ad3cdba, -635), (0x936b9fcebb25c996, -608),
    (0xdbac6c247d62a584, -582), (0xa3ab66580d5fdaf6, -555), (0xf3e2f893dec3f126, -529),
    (0xb5b5ada8aaff80b8, -502), (0x87625f056c7c4a8b, -475), (0xc9bcff6034c13053, -449),
    (0x964e858c91ba2655, -422), (0xdff9772470297ebd, -396), (0xa6dfbd9fb8e5b88f, -369),
    (0xf8a95fcf88747d94, -343), (0xb94470938fa89bcf, -316), (0x8a08f0f8bf0f156b, -289),
    (0xcdb02555653131b6, -263), (0x993fe2c6d07b7fac, -236), (0xe45c10c42a2b3b06, -210),
    (0xaa242499697392d3, -183), (0xfd87b5f28300ca0e, -157), (0xbce5086492111aeb, -130),
    (0x8cbccc096f5088cc, -103), (0xd1b71758e219652c, -77), (0x9c40000000000000, -50),
    (0xe8d4a51000000000, -24), (0xad78ebc5ac620000, 3), (0x813f3978f8940984, 30),
    (0xc097ce7bc90715b3, 56), (0x8f7e32ce7bea5c70, 83), (0xd5d238a4abe98068, 109),
    (0x9f4f2726179a2245, 136), (0xed63a231d4c4fb27, 162), (0xb0de65388cc8ada8, 189),
    (0x83c7088e1aab65db, 216), (0xc45d1df942711d9a, 242), (0x924d692ca61be758, 269),
    (0xda01ee641a708dea, 295), (0xa26da3999aef774a, 322), (0xf209787bb47d6b85, 348),
    (0xb454e4a179dd1877, 375), (0x865b86925b9bc5c2, 402), (0xc83553c5c8965d3d, 428),
    (0x952ab45cfa97a0b3, 455), (0xde469fbd99a05fe3, 481), (0xa59bc234db398c25, 508),
    (0xf6c69a72a3989f5c, 534), (0xb7dcbf5354e9bece, 561), (0x88fcf317f22241e2, 588),
    (0xcc20ce9bd35c78a5, 614), (0x98165af37b2153df, 641), (0xe2a0b5dc971f303a, 667),
    (0xa8d9d1535ce3b396, 694), (0xfb9b7cd9a4a7443c, 720), (0xbb764c4ca7a44410, 747),
    (0x8bab8eefb6409c1a, 774), (0xd01fef10a657842c, 800), (0x9b10a4e5e9913129, 827),
    (0xe7109bfba19c0c9d, 853), (0xac2820d9623bf429, 880), (0x80444b5e7aa7cf85, 907),
    (0xbf21e44003acdd2d, 933), (0x8e679c2f5e44ff8f, 960), (0xd433179d9c8cb841, 986),
    (0x9e19db92b4e31ba9, 1013), (0xeb96bf6ebadf77d9, 1039), (0xaf87023b9bf0ee6b, 1066),
];

#[cfg(test)]
mod tests {
    use super::*;
    use crate::commands::testutil::{bulk, bulks, engine, is_error, run, run_at, NOW};
    use crate::engine::Engine;

    /// Run a command whose arguments may be empty or contain spaces.
    fn exec(engine: &Engine, args: &[&str]) -> Resp {
        let args: Vec<Bytes> = args
            .iter()
            .map(|arg| Bytes::copy_from_slice(arg.as_bytes()))
            .collect();
        engine.execute_at(&args, NOW)
    }

    fn empty() -> Resp {
        Resp::Array(Vec::new())
    }

    fn zset(engine: &Engine, key: &str) -> Resp {
        run(engine, &format!("ZRANGE {key} 0 -1 WITHSCORES"))
    }

    #[test]
    fn zadd_adds_updates_and_orders() {
        let e = engine();
        assert_eq!(run(&e, "ZADD k 2 b 1 a 3 c"), Resp::Integer(3));
        assert_eq!(run(&e, "ZADD k 2 bb"), Resp::Integer(1));
        // Updating a score adds nothing; ties are ordered by member.
        assert_eq!(run(&e, "ZADD k 2 a 9 new"), Resp::Integer(1));
        assert_eq!(run(&e, "ZRANGE k 0 -1"), bulks(&["a", "b", "bb", "c", "new"]));
        assert_eq!(run(&e, "ZCARD k"), Resp::Integer(5));
        assert_eq!(run(&e, "ZSCORE k a"), bulk("2"));
        // A member given twice takes the last score and is added once.
        assert_eq!(run(&e, "ZADD d 1 a 2 a"), Resp::Integer(1));
        assert_eq!(zset(&e, "d"), bulks(&["a", "2"]));
        assert_eq!(run(&e, "ZADD d CH 5 a 6 a"), Resp::Integer(2));
        assert_eq!(run(&e, "zadd d 1.5 x -inf low +inf high"), Resp::Integer(3));
        assert_eq!(
            zset(&e, "d"),
            bulks(&["low", "-inf", "x", "1.5", "a", "6", "high", "inf"])
        );
    }

    #[test]
    fn zadd_nx_xx_ch() {
        let e = engine();
        assert_eq!(run(&e, "ZADD k XX 1 a"), Resp::Integer(0));
        assert_eq!(run(&e, "EXISTS k"), Resp::Integer(0));
        assert_eq!(run(&e, "DBSIZE"), Resp::Integer(0));
        assert_eq!(run(&e, "ZADD k NX 1 a"), Resp::Integer(1));
        assert_eq!(run(&e, "ZADD k NX 5 a 2 b"), Resp::Integer(1));
        assert_eq!(zset(&e, "k"), bulks(&["a", "1", "b", "2"]));
        assert_eq!(run(&e, "ZADD k XX 7 a 8 nope"), Resp::Integer(0));
        assert_eq!(run(&e, "ZADD k xx ch 9 a 8 nope 2 b"), Resp::Integer(1));
        assert_eq!(zset(&e, "k"), bulks(&["b", "2", "a", "9"]));
        assert_eq!(run(&e, "ZADD k CH 9 a 3 b 4 c"), Resp::Integer(2));
        // Options may repeat, and stop at the first score.
        assert_eq!(run(&e, "ZADD k NX CH NX CH 1 a"), Resp::Integer(0));
        assert_eq!(run(&e, "ZADD k NX 1 z 2 NX"), Resp::Integer(2));
        assert_eq!(run(&e, "ZSCORE k NX"), bulk("2"));
    }

    #[test]
    fn zadd_gt_lt() {
        let e = engine();
        run(&e, "ZADD g 5 a");
        assert_eq!(run(&e, "ZADD g GT CH 3 a"), Resp::Integer(0));
        assert_eq!(run(&e, "ZADD g GT CH 5 a"), Resp::Integer(0));
        assert_eq!(run(&e, "ZADD g GT CH 7 a"), Resp::Integer(1));
        assert_eq!(run(&e, "ZADD g LT CH 9 a"), Resp::Integer(0));
        assert_eq!(run(&e, "ZADD g LT CH 2 a"), Resp::Integer(1));
        // GT and LT never stop a new member, unless XX is given too.
        assert_eq!(run(&e, "ZADD g LT 1 n1"), Resp::Integer(1));
        assert_eq!(run(&e, "ZADD g GT 1 n2"), Resp::Integer(1));
        assert_eq!(run(&e, "ZADD g XX GT CH 100 a 1 nope"), Resp::Integer(1));
        assert_eq!(zset(&e, "g"), bulks(&["n1", "1", "n2", "1", "a", "100"]));
    }

    #[test]
    fn zadd_incr() {
        let e = engine();
        assert_eq!(run(&e, "ZADD k INCR 1 a"), bulk("1"));
        assert_eq!(run(&e, "ZADD k INCR CH 5 a"), bulk("6"));
        assert_eq!(run(&e, "ZADD k incr 1.5 a"), bulk("7.5"));
        assert_eq!(run(&e, "ZADD k INCR 0 a"), bulk("7.5"));
        assert_eq!(run(&e, "ZADD k INCR NX 1 a"), Resp::Null);
        assert_eq!(run(&e, "ZADD k INCR XX 1 zz"), Resp::Null);
        assert_eq!(run(&e, "ZADD k GT INCR -1 a"), Resp::Null);
        assert_eq!(run(&e, "ZADD k GT INCR 0 a"), Resp::Null);
        assert_eq!(run(&e, "ZADD k LT INCR 1 a"), Resp::Null);
        assert_eq!(run(&e, "ZADD k LT INCR -0.5 a"), bulk("7"));
        assert_eq!(run(&e, "ZADD k XX INCR 1 a"), bulk("8"));
        assert_eq!(run(&e, "ZADD k NX INCR 3 b"), bulk("3"));
        assert_eq!(zset(&e, "k"), bulks(&["b", "3", "a", "8"]));
        // XX on a missing key creates nothing.
        assert_eq!(run(&e, "ZADD none XX INCR 1 a"), Resp::Null);
        assert_eq!(run(&e, "EXISTS none"), Resp::Integer(0));

        run(&e, "ZADD i inf a");
        assert_eq!(run(&e, "ZADD i INCR -inf a"), Resp::error(NAN_RESULT));
        // The NaN check comes after NX but before GT/LT.
        assert_eq!(run(&e, "ZADD i GT INCR -inf a"), Resp::error(NAN_RESULT));
        assert_eq!(run(&e, "ZADD i NX INCR -inf a"), Resp::Null);
        assert_eq!(run(&e, "ZSCORE i a"), bulk("inf"));
        assert_eq!(run(&e, "ZADD i INCR 5 a"), bulk("inf"));
    }

    #[test]
    fn zadd_errors_in_redis_order() {
        let e = engine();
        let arity = "ERR wrong number of arguments for 'zadd' command";
        for line in ["ZADD", "ZADD k", "ZADD k 1", "ZADD k NX", "ZADD k CH"] {
            assert_eq!(run(&e, line), Resp::error(arity), "{line}");
        }
        for line in [
            "ZADD k 1 a 2",
            "ZADD k XX 1",
            "ZADD k NX XX 1",
            "ZADD k 1 a NX",
            "ZADD k BOGUS 1 a",
            "ZADD k INCR 1 a 2",
            "ZADD k INCR 1 a 2 b 3",
        ] {
            assert_eq!(run(&e, line), Resp::error(SYNTAX), "{line}");
        }
        let nx_xx = "ERR XX and NX options at the same time are not compatible";
        let gt_lt = "ERR GT, LT, and/or NX options at the same time are not compatible";
        let single = "ERR INCR option supports a single increment-element pair";
        assert_eq!(run(&e, "ZADD k NX XX 1 a"), Resp::error(nx_xx));
        assert_eq!(run(&e, "ZADD k NX XX GT LT 1 a"), Resp::error(nx_xx));
        assert_eq!(run(&e, "ZADD k NX XX INCR 1 a 2 b"), Resp::error(nx_xx));
        assert_eq!(run(&e, "ZADD k GT LT 1 a"), Resp::error(gt_lt));
        assert_eq!(run(&e, "ZADD k NX GT 1 a"), Resp::error(gt_lt));
        assert_eq!(run(&e, "ZADD k lt nx 1 a"), Resp::error(gt_lt));
        assert_eq!(run(&e, "ZADD k GT LT INCR 1 a 2 b"), Resp::error(gt_lt));
        assert_eq!(run(&e, "ZADD k INCR 1 a 2 b"), Resp::error(single));
        assert_eq!(run(&e, "ZADD k INCR abc a 2 b"), Resp::error(single));
        assert_eq!(run(&e, "ZADD k XX GT 1 a"), Resp::Integer(0));

        // A bad score anywhere means nothing is added.
        for line in ["ZADD k nan a", "ZADD k abc a", "ZADD k 1 x abc y", "ZADD k nan a 1 b"] {
            assert_eq!(run(&e, line), Resp::error(NOT_FLOAT), "{line}");
        }
        assert_eq!(run(&e, "ZADD k INCR nan a"), Resp::error(NOT_FLOAT));
        assert_eq!(exec(&e, &["ZADD", "k", "", "a"]), Resp::error(NOT_FLOAT));
        assert_eq!(exec(&e, &["ZADD", "k", " 1", "a"]), Resp::error(NOT_FLOAT));
        assert_eq!(exec(&e, &["ZADD", "k", "1 ", "a"]), Resp::error(NOT_FLOAT));
        assert_eq!(run(&e, "EXISTS k"), Resp::Integer(0));
        assert_eq!(run(&e, "DBSIZE"), Resp::Integer(0));
    }

    #[test]
    fn wrong_type_is_reported_and_changes_nothing() {
        let e = engine();
        run(&e, "SET s v");
        for line in [
            "ZADD s 1 a",
            "ZADD s XX INCR 1 a",
            "ZREM s a",
            "ZRANGE s 0 -1",
            "ZREVRANGE s 0 1",
            "ZSCORE s a",
            "ZCARD s",
            "ZRANK s a",
            "ZRANK s a WITHSCORE",
            "ZINCRBY s 1 a",
            "ZRANGEBYSCORE s 0 1",
        ] {
            assert_eq!(run(&e, line), Resp::error(WRONG_TYPE), "{line}");
        }
        // Argument errors are reported before the type is looked at.
        assert_eq!(run(&e, "ZADD s nan a"), Resp::error(NOT_FLOAT));
        assert_eq!(run(&e, "ZADD s BOGUS 1 a"), Resp::error(SYNTAX));
        assert_eq!(run(&e, "ZINCRBY s abc a"), Resp::error(NOT_FLOAT));
        assert_eq!(run(&e, "ZRANGE s a b"), Resp::error(NOT_INTEGER));
        assert_eq!(run(&e, "ZRANGE s 0 1 BOGUS"), Resp::error(SYNTAX));
        assert_eq!(run(&e, "ZRANK s a BOGUS"), Resp::error(SYNTAX));
        assert_eq!(run(&e, "ZRANGEBYSCORE s a 1"), Resp::error(BAD_BOUND));
        assert_eq!(run(&e, "ZRANGEBYSCORE s 0 1 BOGUS"), Resp::error(SYNTAX));
        assert_eq!(run(&e, "ZRANGEBYSCORE s 0 1 LIMIT a b"), Resp::error(NOT_INTEGER));
        assert_eq!(run(&e, "GET s"), bulk("v"));
    }

    #[test]
    fn zrem_removes_members_and_empty_keys() {
        let e = engine();
        assert!(is_error(&run(&e, "ZREM"), "ERR wrong number of arguments for 'zrem'"));
        assert!(is_error(&run(&e, "ZREM k"), "ERR wrong number of arguments for 'zrem'"));
        assert_eq!(run(&e, "ZREM missing a"), Resp::Integer(0));
        run(&e, "ZADD k 1 a 2 b 3 c");
        assert_eq!(run(&e, "ZREM k a zz a"), Resp::Integer(1));
        assert_eq!(run(&e, "ZRANGE k 0 -1"), bulks(&["b", "c"]));
        assert_eq!(run(&e, "ZREM k nope"), Resp::Integer(0));
        assert_eq!(run(&e, "EXISTS k"), Resp::Integer(1));
        assert_eq!(run(&e, "ZREM k c x b"), Resp::Integer(2));
        assert_eq!(run(&e, "EXISTS k"), Resp::Integer(0));
        assert_eq!(run(&e, "DBSIZE"), Resp::Integer(0));
        assert_eq!(run(&e, "ZCARD k"), Resp::Integer(0));
        // The name is free for a value of another type.
        assert_eq!(run(&e, "SET k v NX"), Resp::ok());
    }

    #[test]
    fn zrange_by_rank() {
        let e = engine();
        run(&e, "ZADD k 1 a 2 b 3 c 4 d 5 e");
        assert_eq!(run(&e, "ZRANGE k 0 -1"), bulks(&["a", "b", "c", "d", "e"]));
        assert_eq!(run(&e, "ZRANGE k 1 2"), bulks(&["b", "c"]));
        assert_eq!(run(&e, "ZRANGE k 0 0"), bulks(&["a"]));
        assert_eq!(run(&e, "ZRANGE k -1 -1"), bulks(&["e"]));
        assert_eq!(run(&e, "ZRANGE k -3 -2"), bulks(&["c", "d"]));
        assert_eq!(run(&e, "ZRANGE k -100 100"), bulks(&["a", "b", "c", "d", "e"]));
        assert_eq!(run(&e, "ZRANGE k 3 100"), bulks(&["d", "e"]));
        assert_eq!(run(&e, "ZRANGE k 3 1"), empty());
        assert_eq!(run(&e, "ZRANGE k 5 9"), empty());
        assert_eq!(run(&e, "ZRANGE k 100 200"), empty());
        assert_eq!(run(&e, "ZRANGE k -200 -100"), empty());
        assert_eq!(run(&e, "ZRANGE k 0 -9223372036854775808"), empty());
        assert_eq!(
            run(&e, "ZRANGE k -9223372036854775808 9223372036854775807"),
            bulks(&["a", "b", "c", "d", "e"])
        );
        assert_eq!(run(&e, "ZRANGE k 1 2 WITHSCORES"), bulks(&["b", "2", "c", "3"]));
        assert_eq!(
            run(&e, "ZRANGE k 0 0 withscores WITHSCORES"),
            bulks(&["a", "1"])
        );
        assert_eq!(run(&e, "ZRANGE missing 0 -1"), empty());

        let arity = "ERR wrong number of arguments for 'zrange' command";
        assert_eq!(run(&e, "ZRANGE"), Resp::error(arity));
        assert_eq!(run(&e, "ZRANGE k 0"), Resp::error(arity));
        for line in [
            "ZRANGE k a 1",
            "ZRANGE k 0 1.5",
            "ZRANGE missing a b",
            "ZRANGE k 9223372036854775808 1",
        ] {
            assert_eq!(run(&e, line), Resp::error(NOT_INTEGER), "{line}");
        }
        // Unknown options, and the forms this server leaves out.
        for line in [
            "ZRANGE k 0 -1 BOGUS",
            "ZRANGE k a 1 BOGUS",
            "ZRANGE missing 0 1 BOGUS",
            "ZRANGE k 0 -1 WITHSCORES extra",
            "ZRANGE k 0 -1 BYSCORE",
            "ZRANGE k 0 -1 BYLEX",
            "ZRANGE k 0 -1 REV",
            "ZRANGE k 0 -1 LIMIT 0 1",
            "ZRANGE k (1 5 BYSCORE LIMIT 0 1",
        ] {
            assert_eq!(run(&e, line), Resp::error(SYNTAX), "{line}");
        }
    }

    #[test]
    fn zrevrange_by_rank() {
        let e = engine();
        run(&e, "ZADD k 1 a 2 b 3 c 4 d 5 e");
        assert_eq!(run(&e, "ZREVRANGE k 0 -1"), bulks(&["e", "d", "c", "b", "a"]));
        assert_eq!(run(&e, "ZREVRANGE k 0 1"), bulks(&["e", "d"]));
        assert_eq!(run(&e, "ZREVRANGE k -2 -1"), bulks(&["b", "a"]));
        assert_eq!(run(&e, "ZREVRANGE k 3 100"), bulks(&["b", "a"]));
        assert_eq!(run(&e, "ZREVRANGE k -100 0"), bulks(&["e"]));
        assert_eq!(run(&e, "ZREVRANGE k 2 1"), empty());
        assert_eq!(run(&e, "ZREVRANGE k 5 9"), empty());
        assert_eq!(
            run(&e, "ZREVRANGE k 0 1 WITHSCORES"),
            bulks(&["e", "5", "d", "4"])
        );
        assert_eq!(run(&e, "ZREVRANGE missing 0 -1"), empty());
        assert_eq!(
            run(&e, "ZREVRANGE k 0"),
            Resp::error("ERR wrong number of arguments for 'zrevrange' command")
        );
        assert_eq!(run(&e, "ZREVRANGE missing a b"), Resp::error(NOT_INTEGER));
        assert_eq!(run(&e, "ZREVRANGE k 0 2 BOGUS"), Resp::error(SYNTAX));
        assert_eq!(run(&e, "ZREVRANGE k 0 2 WITHSCORES x"), Resp::error(SYNTAX));
        assert_eq!(run(&e, "ZREVRANGE k 0 -1 REV"), Resp::error(SYNTAX));
    }

    #[test]
    fn zscore_zcard_zrank() {
        let e = engine();
        run(&e, "ZADD k 1 a 2.5 b 2.5 c");
        assert_eq!(run(&e, "ZSCORE k b"), bulk("2.5"));
        assert_eq!(run(&e, "ZSCORE k nope"), Resp::Null);
        assert_eq!(run(&e, "ZSCORE missing a"), Resp::Null);
        assert_eq!(run(&e, "ZCARD k"), Resp::Integer(3));
        assert_eq!(run(&e, "ZCARD missing"), Resp::Integer(0));
        assert_eq!(run(&e, "ZRANK k a"), Resp::Integer(0));
        assert_eq!(run(&e, "ZRANK k c"), Resp::Integer(2));
        assert_eq!(run(&e, "ZRANK k nope"), Resp::Null);
        assert_eq!(run(&e, "ZRANK missing a"), Resp::Null);
        assert_eq!(
            run(&e, "ZRANK k b withscore"),
            Resp::Array(vec![Resp::Integer(1), bulk("2.5")])
        );
        assert_eq!(run(&e, "ZRANK k nope WITHSCORE"), Resp::NullArray);
        assert_eq!(run(&e, "ZRANK missing a WITHSCORE"), Resp::NullArray);
        assert_eq!(run(&e, "ZRANK k a BOGUS"), Resp::error(SYNTAX));

        for (line, name) in [
            ("ZSCORE k", "zscore"),
            ("ZSCORE k a b", "zscore"),
            ("ZCARD", "zcard"),
            ("ZCARD k x", "zcard"),
            ("ZRANK k", "zrank"),
            ("ZRANK k a WITHSCORE x", "zrank"),
        ] {
            let arity = format!("ERR wrong number of arguments for '{name}' command");
            assert_eq!(run(&e, line), Resp::error(arity), "{line}");
        }
    }

    #[test]
    fn zincrby() {
        let e = engine();
        assert_eq!(run(&e, "ZINCRBY k 3 m"), bulk("3"));
        assert_eq!(run(&e, "ZINCRBY k 2.5 m"), bulk("5.5"));
        assert_eq!(run(&e, "ZINCRBY k -10 m"), bulk("-4.5"));
        assert_eq!(run(&e, "ZINCRBY k 1e3 other"), bulk("1000"));
        assert_eq!(zset(&e, "k"), bulks(&["m", "-4.5", "other", "1000"]));

        let arity = "ERR wrong number of arguments for 'zincrby' command";
        for line in ["ZINCRBY k", "ZINCRBY k 1", "ZINCRBY k 1 a b"] {
            assert_eq!(run(&e, line), Resp::error(arity), "{line}");
        }
        for line in [
            "ZINCRBY k nan m",
            "ZINCRBY k abc m",
            "ZINCRBY new nan m",
            "ZINCRBY k 1e400 m",
        ] {
            assert_eq!(run(&e, line), Resp::error(NOT_FLOAT), "{line}");
        }
        assert_eq!(run(&e, "EXISTS new"), Resp::Integer(0));

        run(&e, "ZADD k -inf low");
        assert_eq!(run(&e, "ZINCRBY k +inf low"), Resp::error(NAN_RESULT));
        assert_eq!(run(&e, "ZSCORE k low"), bulk("-inf"));
        assert_eq!(run(&e, "ZINCRBY k -inf low"), bulk("-inf"));
        assert_eq!(run(&e, "ZINCRBY k inf top"), bulk("inf"));
    }

    #[test]
    fn negative_zero_is_stored_as_zero() {
        let e = engine();
        assert_eq!(run(&e, "ZADD z -0 a -0.0 b"), Resp::Integer(2));
        assert_eq!(run(&e, "ZSCORE z a"), bulk("0"));
        assert_eq!(run(&e, "ZINCRBY z -0 a"), bulk("0"));
        // Redis echoes the increment for a new member, sign and all.
        assert_eq!(run(&e, "ZINCRBY z -0 c"), bulk("-0"));
        assert_eq!(run(&e, "ZADD z INCR -0 d"), bulk("-0"));
        assert_eq!(
            zset(&e, "z"),
            bulks(&["a", "0", "b", "0", "c", "0", "d", "0"])
        );
        run(&e, "ZADD z -1 e");
        assert_eq!(run(&e, "ZINCRBY z 1 e"), bulk("0"));
    }

    #[test]
    fn zrangebyscore_bounds() {
        let e = engine();
        run(&e, "ZADD k -inf lo 1 a 2 b 2 bb 3 c 7 d +inf hi");
        let all = ["lo", "a", "b", "bb", "c", "d", "hi"];
        assert_eq!(run(&e, "ZRANGEBYSCORE k -inf +inf"), bulks(&all));
        assert_eq!(run(&e, "ZRANGEBYSCORE k -infinity INFINITY"), bulks(&all));
        assert_eq!(
            run(&e, "ZRANGEBYSCORE k (-inf (+inf"),
            bulks(&["a", "b", "bb", "c", "d"])
        );
        assert_eq!(run(&e, "ZRANGEBYSCORE k 1 3"), bulks(&["a", "b", "bb", "c"]));
        assert_eq!(run(&e, "ZRANGEBYSCORE k (1 3"), bulks(&["b", "bb", "c"]));
        assert_eq!(run(&e, "ZRANGEBYSCORE k 1 (3"), bulks(&["a", "b", "bb"]));
        assert_eq!(run(&e, "ZRANGEBYSCORE k (1 (3"), bulks(&["b", "bb"]));
        assert_eq!(run(&e, "ZRANGEBYSCORE k 2 2"), bulks(&["b", "bb"]));
        assert_eq!(run(&e, "ZRANGEBYSCORE k (2 2"), empty());
        assert_eq!(run(&e, "ZRANGEBYSCORE k 2 (2"), empty());
        assert_eq!(run(&e, "ZRANGEBYSCORE k 3 1"), empty());
        assert_eq!(run(&e, "ZRANGEBYSCORE k 4 6"), empty());
        assert_eq!(run(&e, "ZRANGEBYSCORE k +inf -inf"), empty());
        assert_eq!(run(&e, "ZRANGEBYSCORE k inf inf"), bulks(&["hi"]));
        assert_eq!(run(&e, "ZRANGEBYSCORE k (inf inf"), empty());
        assert_eq!(run(&e, "ZRANGEBYSCORE k 6.5 1e400"), bulks(&["d", "hi"]));
        assert_eq!(run(&e, "ZRANGEBYSCORE k (+1 0x3"), bulks(&["b", "bb", "c"]));
        assert_eq!(
            run(&e, "ZRANGEBYSCORE k (1 7 WITHSCORES"),
            bulks(&["b", "2", "bb", "2", "c", "3", "d", "7"])
        );
        assert_eq!(run(&e, "ZRANGEBYSCORE missing 0 1"), empty());

        // Bounds are read more loosely than scores, as in Redis.
        assert_eq!(exec(&e, &["ZRANGEBYSCORE", "k", "", "1"]), bulks(&["a"]));
        assert_eq!(exec(&e, &["ZRANGEBYSCORE", "k", "(", "1"]), bulks(&["a"]));
        assert_eq!(exec(&e, &["ZRANGEBYSCORE", "k", "1", "("]), empty());
        assert_eq!(exec(&e, &["ZRANGEBYSCORE", "k", " 3", "5"]), bulks(&["c"]));
        assert_eq!(exec(&e, &["ZRANGEBYSCORE", "k", "(\t2", "5"]), bulks(&["c"]));
        assert_eq!(exec(&e, &["ZRANGEBYSCORE", "k", "1e-400", "1"]), bulks(&["a"]));
        assert_eq!(exec(&e, &["ZRANGEBYSCORE", "k", "3\0junk", "5"]), bulks(&["c"]));
        for bound in ["a", "(abc", "nan", "(nan", "((1", "1 ", " ", "1(", "0x"] {
            assert_eq!(
                exec(&e, &["ZRANGEBYSCORE", "k", bound, "5"]),
                Resp::error(BAD_BOUND),
                "{bound:?}"
            );
            assert_eq!(
                exec(&e, &["ZRANGEBYSCORE", "missing", "0", bound]),
                Resp::error(BAD_BOUND),
                "{bound:?}"
            );
        }
        let arity = "ERR wrong number of arguments for 'zrangebyscore' command";
        assert_eq!(run(&e, "ZRANGEBYSCORE k"), Resp::error(arity));
        assert_eq!(run(&e, "ZRANGEBYSCORE k 0"), Resp::error(arity));
    }

    #[test]
    fn zrangebyscore_limit_and_options() {
        let e = engine();
        run(&e, "ZADD k 1 a 2 b 3 c 4 d 5 e");
        let range = |tail: &str| run(&e, &format!("ZRANGEBYSCORE k -inf +inf {tail}"));
        assert_eq!(range("LIMIT 1 2"), bulks(&["b", "c"]));
        assert_eq!(range("LIMIT 0 0"), empty());
        assert_eq!(range("LIMIT 3 100"), bulks(&["d", "e"]));
        assert_eq!(range("LIMIT 3 -1"), bulks(&["d", "e"]));
        assert_eq!(range("LIMIT 1 -5"), bulks(&["b", "c", "d", "e"]));
        assert_eq!(range("LIMIT -1 2"), empty());
        assert_eq!(range("LIMIT 5 2"), empty());
        assert_eq!(range("LIMIT 100 2"), empty());
        assert_eq!(range("LIMIT 9223372036854775807 9223372036854775807"), empty());
        assert_eq!(range("LIMIT -9223372036854775808 1"), empty());
        // The last LIMIT wins.
        assert_eq!(range("LIMIT 0 1 LIMIT 1 1"), bulks(&["b"]));
        assert_eq!(range("limit 0 2 withscores"), bulks(&["a", "1", "b", "2"]));
        assert_eq!(
            range("WITHSCORES LIMIT 3 2 WITHSCORES"),
            bulks(&["d", "4", "e", "5"])
        );
        assert_eq!(
            run(&e, "ZRANGEBYSCORE k (1 4 LIMIT 1 5"),
            bulks(&["c", "d"])
        );

        for tail in ["LIMIT 1", "LIMIT", "WITHSCORES LIMIT", "BOGUS", "BOGUS LIMIT a b"] {
            assert_eq!(range(tail), Resp::error(SYNTAX), "{tail}");
        }
        for tail in ["LIMIT a 1", "LIMIT 1 a", "LIMIT 1.5 1", "LIMIT a b BOGUS"] {
            assert_eq!(range(tail), Resp::error(NOT_INTEGER), "{tail}");
        }
        // Options are read before the bounds, and both before the key.
        assert_eq!(run(&e, "ZRANGEBYSCORE k a 1 BOGUS"), Resp::error(SYNTAX));
        assert_eq!(run(&e, "ZRANGEBYSCORE k 0 a LIMIT a b"), Resp::error(NOT_INTEGER));
        assert_eq!(run(&e, "ZRANGEBYSCORE missing 0 1 BOGUS"), Resp::error(SYNTAX));
        assert_eq!(run(&e, "ZRANGEBYSCORE missing a 1"), Resp::error(BAD_BOUND));
    }

    #[test]
    fn expiry_is_kept_and_expired_sets_are_gone() {
        let e = engine();
        run(&e, "ZADD k 1 a 2 b");
        assert_eq!(run(&e, "EXPIRE k 100"), Resp::Integer(1));
        run(&e, "ZADD k 3 c 5 a");
        run(&e, "ZINCRBY k 1 b");
        run(&e, "ZADD k INCR 1 d");
        run(&e, "ZREM k c");
        assert_eq!(run(&e, "TTL k"), Resp::Integer(100));
        assert_eq!(zset(&e, "k"), bulks(&["d", "1", "b", "3", "a", "5"]));

        let later = NOW + 100_000;
        assert_eq!(run_at(&e, later, "ZCARD k"), Resp::Integer(0));
        assert_eq!(run_at(&e, later, "ZSCORE k a"), Resp::Null);
        assert_eq!(run_at(&e, later, "ZRANGE k 0 -1"), empty());
        assert_eq!(run_at(&e, later, "ZRANGEBYSCORE k -inf +inf"), empty());
        assert_eq!(run_at(&e, later, "ZADD k XX 1 a"), Resp::Integer(0));
        // A new set under the old name starts empty and without an expiry.
        assert_eq!(run_at(&e, later, "ZINCRBY k 2 a"), bulk("2"));
        assert_eq!(run_at(&e, later, "ZCARD k"), Resp::Integer(1));
        assert_eq!(run_at(&e, later, "TTL k"), Resp::Integer(-1));
    }

    /// Every pair here was produced by the reference Redis (8.x):
    /// `ZINCRBY fresh <input> m` replies with the text on the right.
    #[test]
    fn scores_are_formatted_like_redis() {
        let cases = [
            ("0", "0"),
            ("1", "1"),
            ("-1", "-1"),
            ("1.5", "1.5"),
            ("-1.5", "-1.5"),
            ("0.1", "0.1"),
            ("0.3", "0.3"),
            ("0.30000000000000004", "0.30000000000000004"),
            ("-3.0000000000000004", "-3.0000000000000004"),
            ("1e3", "1000"),
            ("0x10", "16"),
            ("inf", "inf"),
            ("-inf", "-inf"),
            ("+Infinity", "inf"),
            // Whole numbers are written out in full up to 2^62...
            ("1e15", "1000000000000000"),
            ("1e17", "100000000000000000"),
            ("-1e18", "-1000000000000000000"),
            ("9007199254740993", "9007199254740992"),
            ("0x1fffffffffffff8", "144115188075855872"),
            ("4.6e18", "4600000000000000000"),
            ("4611686018427387904", "4611686018427387904"),
            ("-4611686018427387904", "-4611686018427387904"),
            // ...and beyond that as digits padded with zeros, or an exponent.
            ("4611686018427388928", "4611686018427389000"),
            ("-4611686018427388928", "-4611686018427389000"),
            ("5e18", "5e+18"),
            ("9223372036854775807", "9223372036854776000"),
            ("18446744073709551616", "18446744073709552000"),
            ("12345678901234567890", "12345678901234567000"),
            ("123456789012345680000", "123456789012345680000"),
            ("1e19", "1e+19"),
            ("1e20", "1e+20"),
            ("-1e20", "-1e+20"),
            ("1e22", "1e+22"),
            ("1.2345e19", "1.2345e+19"),
            ("1.2345e25", "1.2345e+25"),
            ("1e100", "1e+100"),
            ("1.7976931348623157e308", "1.7976931348623157e+308"),
            // Redis's digit generator is not always the shortest.
            ("1e23", "99999999999999990000000"),
            ("9999999999.999999", "9999999999.999998"),
            // Fractions.
            ("1e-5", "0.00001"),
            ("1e-6", "0.000001"),
            ("1e-7", "1e-7"),
            ("-1e-8", "-1e-8"),
            ("1.5e-5", "0.000015"),
            ("1.5e-6", "1.5e-6"),
            ("5e-5", "0.00005"),
            ("0.0012345678", "0.0012345678"),
            ("0.00012345678", "1.2345678e-4"),
            ("0.0001234567", "1.234567e-4"),
            ("0.001234567", "0.001234567"),
            ("1234.5678", "1234.5678"),
            ("1234567.891", "1234567.891"),
            ("12345678.9", "12345678.9"),
            ("100000000.1", "100000000.1"),
            ("123456789.12345678", "1.2345678912345678e+8"),
            ("-123456789.12345678", "-1.2345678912345678e+8"),
            ("4503599627370495.5", "4503599627370495.5"),
            ("999999999999999.9", "999999999999999.9"),
            ("0.123456789012345678", "0.12345678901234568"),
            ("2.718281828459045", "2.718281828459045"),
            ("123e-20", "1.23e-18"),
            ("1.1e-10", "1.1e-10"),
            ("1e-100", "1e-100"),
            ("2.2250738585072014e-308", "2.2250738585072014e-308"),
            ("5e-324", "5e-324"),
            ("-5e-324", "-5e-324"),
            ("1e-320", "1e-320"),
            ("-1.989032661366619e+244", "-1.989032661366619e+244"),
            ("1.3647584518757569e-192", "1.3647584518757569e-192"),
            ("6.387016158513563e-12", "6.387016158513563e-12"),
            ("0.024301399287089676", "0.024301399287089676"),
        ];
        let e = engine();
        for (index, (input, expected)) in cases.iter().enumerate() {
            let reply = run(&e, &format!("ZINCRBY f{index} {input} m"));
            assert_eq!(reply, bulk(expected), "{input}");
            assert_eq!(run(&e, &format!("ZSCORE f{index} m")), bulk(expected), "{input}");
        }
        assert_eq!(format_score(-0.0), "-0");
    }

    #[test]
    fn formatted_scores_read_back_exactly() {
        // A small xorshift generator: random bit patterns cover every
        // magnitude a double can have.
        let mut state = 0x9e37_79b9_7f4a_7c15u64;
        for _ in 0..20_000 {
            state ^= state << 13;
            state ^= state >> 7;
            state ^= state << 17;
            let value = f64::from_bits(state);
            if !value.is_finite() {
                continue;
            }
            let text = format_score(value);
            assert_eq!(parse_score(text.as_bytes()), Some(value), "{text}");
        }
    }

    #[test]
    fn score_arguments_are_parsed_like_redis() {
        let accepted = [
            ("1", 1.0),
            ("+1", 1.0),
            ("-0", 0.0),
            (".5", 0.5),
            ("+.5", 0.5),
            ("5.", 5.0),
            ("00012", 12.0),
            ("010", 10.0),
            ("1e3", 1000.0),
            ("1E2", 100.0),
            ("1.5e+2", 150.0),
            ("0e999", 0.0),
            ("0.0e-999", 0.0),
            ("inf", f64::INFINITY),
            ("+inf", f64::INFINITY),
            ("-iNf", f64::NEG_INFINITY),
            ("INFINITY", f64::INFINITY),
            ("-Infinity", f64::NEG_INFINITY),
            ("4.9e-324", 5e-324),
            ("3e-324", 5e-324),
            ("1.7976931348623157e308", f64::MAX),
            // C hexadecimal floats.
            ("0x10", 16.0),
            ("0X10", 16.0),
            ("0x.8", 0.5),
            ("0x1.8p1", 3.0),
            ("0x1.p1", 2.0),
            ("-0x1p-2", -0.25),
            ("0x1P+4", 16.0),
            ("0x1p3", 8.0),
            ("0x0", 0.0),
            ("0x0p99999999999999999999", 0.0),
            ("0x20000000000001", 9007199254740992.0),
            ("0x20000000000003", 9007199254740996.0),
            ("0x20000000000001.0001", 9007199254740994.0),
            ("0x1fffffffffffffc", 144115188075855872.0),
            ("0x1p-1074", 5e-324),
            ("0x1.8p-1075", 5e-324),
            ("0x1.fffffffffffffp1023", f64::MAX),
            ("0x0.0000000000000000000001p88", 1.0),
            ("0x10000000000000000000000p-88", 1.0),
        ];
        for (text, expected) in accepted {
            assert_eq!(parse_score(text.as_bytes()), Some(expected), "{text}");
        }
        let rejected = [
            "", " ", " 1", "1 ", "\t1", "abc", "nan", "NaN", "-nan", "nan(1)", "1f", "1e", "1e+",
            ".", "-", "+", "++1", "+-1", "1.2.3", "1,5", "1_0", "0b11", "infinit", "1e3x", "1\0",
            // Out of range.
            "1e400", "-1e400", "1e309", "1e-400", "-1e-400", "0.1e-999",
            // Malformed or out-of-range hexadecimal.
            "0x", "0x.", "0x.p1", "0x1p", "0x1p+", "0xg", "0x1.2.3", "0x1p5000", "0x1p1024",
            "0x1.fffffffffffff8p1023", "0x1p-5000", "0x1p-1075", "0x1p-99999999999999999999",
        ];
        for text in rejected {
            assert_eq!(parse_score(text.as_bytes()), None, "{text:?}");
        }
        assert_eq!(parse_score(b"\xff"), None);
    }
}
