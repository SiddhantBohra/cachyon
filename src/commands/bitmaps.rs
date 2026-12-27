//! Bitmap commands: strings read and written as arrays of bits.
//!
//! Bit 0 is the most significant bit of the first byte, as in Redis. A
//! missing key is an empty string, and reading past the end of a string
//! reads zeros.
//!
//! Counting, searching and combining work eight bytes at a time. Writers go
//! through [`with_bits`], which changes a long string in place: setting one
//! bit of a large bitmap does not copy it.

use crate::engine::{NOT_INTEGER, Reply, SYNTAX, WRONG_TYPE, c_str, parse_i64, wrong_arity};
use crate::resp::Resp;
use crate::store::{Locked, Shard, Store};
use crate::value::{Value, ValueRef};
use bytes::{Bytes, BytesMut};

const BAD_OFFSET: &str = "ERR bit offset is not an integer or out of range";
const BAD_BIT: &str = "ERR bit is not an integer or out of range";
const BAD_BITPOS_BIT: &str = "ERR The bit argument must be 1 or 0.";
const BAD_FIELD_TYPE: &str = "ERR Invalid bitfield type. Use something like i16 u8. \
                              Note that u64 is not supported but i64 is.";

/// Bytes a string may hold (`proto-max-bulk-len`); a bit offset must fall
/// inside a string of this size.
const MAX_STRING_LEN: i64 = 512 * 1024 * 1024;

/// Strings up to this long are rewritten with [`Shard::set_string`] rather
/// than borrowed with [`Shard::get_mut`]: the store keeps strings this short
/// inside the key's own entry (its `INLINE_MAX`), and lending one would move
/// it out into an allocation of its own.
const SMALL: usize = 512;

/// Run `name` (already upper-cased) if it is one of this module's commands;
/// return `None` if it is not.
pub(crate) fn dispatch(store: &Store, name: &[u8], args: &[Bytes], now: u64) -> Option<Reply> {
    let reply = match name {
        b"SETBIT" => setbit(store, args, now),
        b"GETBIT" => getbit(store, args, now),
        b"BITCOUNT" => bitcount(store, args, now),
        b"BITPOS" => bitpos(store, args, now),
        b"BITOP" => bitop(store, args, now),
        b"BITFIELD" => bitfield(store, "bitfield", args, false, now),
        b"BITFIELD_RO" => bitfield(store, "bitfield_ro", args, true, now),
        b"BITRANGEINTARRAY" => bitrangeintarray(store, args, now),
        _ => return None,
    };
    Some(reply)
}

/// The string under `key` (empty if the key is missing), or the error for a
/// key of another type.
fn read_string<'a>(shard: &'a mut Shard, key: &[u8], now: u64) -> Result<Option<&'a [u8]>, Resp> {
    match shard.get(key, now) {
        None => Ok(None),
        Some(ValueRef::String(text)) => Ok(Some(text)),
        Some(_) => Err(Resp::error(WRONG_TYPE)),
    }
}

/// A bit offset: a canonical integer from 0 up to the last bit of the
/// largest string.
fn parse_offset(text: &[u8]) -> Result<u64, Resp> {
    parse_i64(text)
        .filter(|&offset| offset >= 0 && offset >> 3 < MAX_STRING_LEN)
        .map(|offset| offset as u64)
        .ok_or_else(|| Resp::error(BAD_OFFSET))
}

/// Let `write` change the string under `key`, first extended with zero
/// bytes to at least `length` bytes (and created if the key is missing; an
/// existing key keeps its expiry). `write` returns its result and whether it
/// changed any byte. The shard is marked changed only if it did, or if the
/// string was created or extended.
///
/// A long string is changed in place when the store holds its only handle;
/// one still shared (with a reply not yet written, say) is copied first.
/// `write` cannot fail, so the value is never left half-taken.
fn with_bits<T>(
    shard: &mut Shard,
    key: &[u8],
    length: usize,
    now: u64,
    write: impl FnOnce(&mut [u8]) -> (T, bool),
) -> Result<T, Resp> {
    let current = match read_string(shard, key, now)? {
        None => {
            let mut bytes = vec![0; length];
            let (result, _) = write(&mut bytes);
            // `set` keeps the buffer as it is (or packs a short one into the
            // key's entry): no second copy of a large new bitmap.
            shard.set(key, Value::String(Bytes::from(bytes)), None);
            return Ok(result);
        }
        Some(current) => current,
    };
    let grows = current.len() < length;
    let length = length.max(current.len());
    if length <= SMALL {
        let mut buffer = [0u8; SMALL];
        let bytes = &mut buffer[..length];
        bytes[..current.len()].copy_from_slice(current);
        let (result, changed) = write(bytes);
        if changed || grows {
            let expires_at = shard.expiry(key, now).flatten();
            shard.set_string(key, bytes, expires_at);
        }
        return Ok(result);
    }
    let Some(Value::String(current)) = shard.get_mut(key, now) else {
        unreachable!("the key was just read as a string");
    };
    let mut buffer = match std::mem::take(current).try_into_mut() {
        Ok(buffer) => buffer,
        Err(shared) => {
            let mut copy = BytesMut::with_capacity(length);
            copy.extend_from_slice(&shared);
            copy
        }
    };
    if grows {
        buffer.resize(length, 0);
    }
    let (result, changed) = write(&mut buffer);
    *current = buffer.freeze();
    if changed || grows {
        shard.mark_changed();
    }
    Ok(result)
}

/// `SETBIT key offset 0|1`: sets one bit and returns the bit it replaced.
/// The string grows, zero-filled, to hold the offset (even when the bit
/// written is 0). Offset and bit are checked before the key's type.
fn setbit(store: &Store, args: &[Bytes], now: u64) -> Reply {
    let [key, offset, bit] = args else {
        return Err(wrong_arity("setbit"));
    };
    let offset = parse_offset(offset)?;
    let on = match bit.as_ref() {
        b"0" => false,
        b"1" => true,
        _ => return Err(Resp::error(BAD_BIT)),
    };
    let byte = (offset >> 3) as usize;
    let mask = 0x80u8 >> (offset & 7);
    let mut shard = store.lock(key);
    let old = with_bits(&mut shard, key, byte + 1, now, |bytes| {
        let old = bytes[byte] & mask != 0;
        if on {
            bytes[byte] |= mask;
        } else {
            bytes[byte] &= !mask;
        }
        (old, old != on)
    })?;
    Ok(Resp::Integer(old as i64))
}

/// `GETBIT key offset`: one bit; 0 past the end of the string.
fn getbit(store: &Store, args: &[Bytes], now: u64) -> Reply {
    let [key, offset] = args else {
        return Err(wrong_arity("getbit"));
    };
    let offset = parse_offset(offset)?;
    let mut shard = store.lock(key);
    let text = read_string(&mut shard, key, now)?.unwrap_or_default();
    let bit = text
        .get((offset >> 3) as usize)
        .is_some_and(|byte| byte & (0x80 >> (offset & 7)) != 0);
    Ok(Resp::Integer(bit as i64))
}

/// The unit of a range: `BIT` (true) or `BYTE`, or a syntax error.
fn parse_unit(text: &[u8]) -> Result<bool, Resp> {
    match c_str(text).to_ascii_uppercase().as_slice() {
        b"BIT" => Ok(true),
        b"BYTE" => Ok(false),
        _ => Err(Resp::error(SYNTAX)),
    }
}

/// The bits of a string of `len` bytes that the inclusive range
/// `start..=end` covers, as first and last bit offset, or `None` if it
/// covers none. The range counts bits if `in_bits`, bytes otherwise; a
/// negative index counts from the end, and one still negative after that is
/// the start of the string. An end past the string is its last bit.
fn bit_range(start: i64, end: i64, in_bits: bool, len: usize) -> Option<(u64, u64)> {
    let total = if in_bits { len as i64 * 8 } else { len as i64 };
    let from_end = |index: i64| if index < 0 { (total + index).max(0) } else { index };
    let (start, end) = (from_end(start), from_end(end).min(total - 1));
    if start > end {
        return None;
    }
    let (start, end) = (start as u64, end as u64);
    Some(if in_bits { (start, end) } else { (start * 8, end * 8 + 7) })
}

/// The mask of the bits of the byte holding bit `first` that are at or
/// after it, and of the byte holding `last` that are at or before it.
fn edge_masks(first: u64, last: u64) -> (u8, u8) {
    (0xFF >> (first & 7), 0xFF << (7 - (last & 7)))
}

/// The number of set bits in `bytes`, eight bytes at a time.
fn popcount(bytes: &[u8]) -> u64 {
    let mut words = bytes.chunks_exact(8);
    let mut count: u64 = 0;
    for word in &mut words {
        let word = u64::from_ne_bytes(word.try_into().expect("a chunk of 8 bytes"));
        count += u64::from(word.count_ones());
    }
    for byte in words.remainder() {
        count += u64::from(byte.count_ones());
    }
    count
}

/// The number of set bits from bit `first` to bit `last`, both inside
/// `bytes`.
fn count_bits(bytes: &[u8], first: u64, last: u64) -> u64 {
    let (first_byte, last_byte) = ((first >> 3) as usize, (last >> 3) as usize);
    let (head, tail) = edge_masks(first, last);
    if first_byte == last_byte {
        return u64::from((bytes[first_byte] & head & tail).count_ones());
    }
    u64::from((bytes[first_byte] & head).count_ones())
        + popcount(&bytes[first_byte + 1..last_byte])
        + u64::from((bytes[last_byte] & tail).count_ones())
}

/// `BITCOUNT key [start end [BYTE|BIT]]`: the number of set bits, in the
/// whole string or in a range of bytes (or of bits). The range is parsed
/// before the key is looked at; when both indexes are negative and start is
/// the greater, the count is 0 before either is clamped to the string.
fn bitcount(store: &Store, args: &[Bytes], now: u64) -> Reply {
    let (key, range) = match args {
        [] => return Err(wrong_arity("bitcount")),
        [key] => (key, None),
        [key, start, end, unit @ ..] if unit.len() <= 1 => {
            let start = parse_i64(start).ok_or_else(|| Resp::error(NOT_INTEGER))?;
            let end = parse_i64(end).ok_or_else(|| Resp::error(NOT_INTEGER))?;
            let in_bits = match unit {
                [unit] => parse_unit(unit)?,
                _ => false,
            };
            (key, Some((start, end, in_bits)))
        }
        _ => return Err(Resp::error(SYNTAX)),
    };
    let mut shard = store.lock(key);
    let text = read_string(&mut shard, key, now)?.unwrap_or_default();
    let count = match range {
        None => popcount(text),
        Some((start, end, _)) if start < 0 && end < 0 && start > end => 0,
        Some((start, end, in_bits)) => match bit_range(start, end, in_bits, text.len()) {
            Some((first, last)) => count_bits(text, first, last),
            None => 0,
        },
    };
    Ok(Resp::Integer(count as i64))
}

/// The offset of the first bit equal to `bit` from bit `first` to bit
/// `last`, both inside `bytes`.
fn find_bit(bytes: &[u8], first: u64, last: u64, bit: bool) -> Option<u64> {
    // Looking for a clear bit is looking for a set bit in the complement.
    let flip: u8 = if bit { 0 } else { 0xFF };
    let (first_byte, last_byte) = ((first >> 3) as usize, (last >> 3) as usize);
    let (head, tail) = edge_masks(first, last);
    let probe = |index: usize, mask: u8| {
        let byte = (bytes[index] ^ flip) & mask;
        (byte != 0).then(|| index as u64 * 8 + u64::from(byte.leading_zeros()))
    };
    if first_byte == last_byte {
        return probe(first_byte, head & tail);
    }
    if let Some(found) = probe(first_byte, head) {
        return Some(found);
    }
    let flip_word = if bit { 0 } else { u64::MAX };
    let mut index = first_byte + 1;
    let mut words = bytes[index..last_byte].chunks_exact(8);
    for word in &mut words {
        let word = u64::from_be_bytes(word.try_into().expect("a chunk of 8 bytes")) ^ flip_word;
        if word != 0 {
            return Some(index as u64 * 8 + u64::from(word.leading_zeros()));
        }
        index += 8;
    }
    for (at, _) in words.remainder().iter().enumerate() {
        if let Some(found) = probe(index + at, 0xFF) {
            return Some(found);
        }
    }
    probe(last_byte, tail)
}

/// `BITPOS key bit [start [end [BYTE|BIT]]]`: the offset of the first bit
/// set to `bit`, in the whole string or in a range, or -1 if there is none.
///
/// Two cases are Redis's own: a missing key is all zeros, so it has a clear
/// bit at 0 and no set bit, whatever the range; and when no end is given, a
/// string with no clear bit from `start` on is taken to be followed by
/// zeros, so the answer is the first bit past its end. Unlike BITCOUNT, a
/// range whose indexes are both before the start of the string is its first
/// byte (or bit), whichever way round they are.
fn bitpos(store: &Store, args: &[Bytes], now: u64) -> Reply {
    let [key, bit, range @ ..] = args else {
        return Err(wrong_arity("bitpos"));
    };
    let bit = match parse_i64(bit).ok_or_else(|| Resp::error(NOT_INTEGER))? {
        0 => false,
        1 => true,
        _ => return Err(Resp::error(BAD_BITPOS_BIT)),
    };
    let (start, end, in_bits) = match range {
        [] => (0, None, false),
        [start, rest @ ..] if rest.len() <= 2 => {
            let start = parse_i64(start).ok_or_else(|| Resp::error(NOT_INTEGER))?;
            // The unit is checked before the end is read.
            let in_bits = match rest {
                [_, unit] => parse_unit(unit)?,
                _ => false,
            };
            let end = match rest.first() {
                Some(end) => Some(parse_i64(end).ok_or_else(|| Resp::error(NOT_INTEGER))?),
                None => None,
            };
            (start, end, in_bits)
        }
        _ => return Err(Resp::error(SYNTAX)),
    };
    let mut shard = store.lock(key);
    let Some(text) = read_string(&mut shard, key, now)? else {
        return Ok(Resp::Integer(if bit { -1 } else { 0 }));
    };
    let Some((first, last)) = bit_range(start, end.unwrap_or(-1), in_bits, text.len()) else {
        return Ok(Resp::Integer(-1));
    };
    let position = match find_bit(text, first, last, bit) {
        Some(found) => found as i64,
        None if !bit && end.is_none() => last as i64 + 1,
        None => -1,
    };
    Ok(Resp::Integer(position))
}

/// Replace each byte of `target` with `combine` of it and the byte of
/// `source` at the same place, up to the shorter of the two, eight bytes at
/// a time.
fn fold(target: &mut [u8], source: &[u8], combine: impl Fn(u64, u64) -> u64) {
    let shared = target.len().min(source.len());
    let mut targets = target[..shared].chunks_exact_mut(8);
    let mut sources = source[..shared].chunks_exact(8);
    for (target, source) in (&mut targets).zip(&mut sources) {
        let word = combine(
            u64::from_ne_bytes((&*target).try_into().expect("a chunk of 8 bytes")),
            u64::from_ne_bytes(source.try_into().expect("a chunk of 8 bytes")),
        );
        target.copy_from_slice(&word.to_ne_bytes());
    }
    for (target, source) in targets.into_remainder().iter_mut().zip(sources.remainder()) {
        *target = combine(u64::from(*target), u64::from(*source)) as u8;
    }
}

#[derive(Clone, Copy, PartialEq)]
enum BitOp {
    And,
    Or,
    Xor,
    Not,
    /// The first key's bits that no other key has: `X & !(Y1 | Y2 | ...)`.
    Diff,
    /// The other keys' bits that the first key lacks: `!X & (Y1 | Y2 | ...)`.
    Diff1,
    /// The first key's bits that some other key has: `X & (Y1 | Y2 | ...)`.
    AndOr,
    /// The bits set in exactly one key.
    One,
}

/// `BITOP AND|OR|XOR|NOT|DIFF|DIFF1|ANDOR|ONE destkey key [key ...]`:
/// combines strings bit by bit into `destkey` and returns the result's
/// length, that of the longest source. Shorter sources, and missing ones,
/// count as padded with zero bytes. An empty result deletes `destkey`
/// instead; otherwise the result replaces whatever `destkey` held, expiry
/// included. NOT takes one source; DIFF, DIFF1 and ANDOR (Redis 8.2) at
/// least two.
fn bitop(store: &Store, args: &[Bytes], now: u64) -> Reply {
    let [operation, destination, sources @ ..] = args else {
        return Err(wrong_arity("bitop"));
    };
    if sources.is_empty() {
        return Err(wrong_arity("bitop"));
    }
    let name = c_str(operation).to_ascii_uppercase();
    let operation = match name.as_slice() {
        b"AND" => BitOp::And,
        b"OR" => BitOp::Or,
        b"XOR" => BitOp::Xor,
        b"NOT" => BitOp::Not,
        b"DIFF" => BitOp::Diff,
        b"DIFF1" => BitOp::Diff1,
        b"ANDOR" => BitOp::AndOr,
        b"ONE" => BitOp::One,
        _ => return Err(Resp::error(SYNTAX)),
    };
    match operation {
        BitOp::Not if sources.len() != 1 => {
            return Err(Resp::error(
                "ERR BITOP NOT must be called with a single source key.",
            ));
        }
        BitOp::Diff | BitOp::Diff1 | BitOp::AndOr if sources.len() < 2 => {
            return Err(Resp::error(format!(
                "ERR BITOP {} must be called with at least two source keys.",
                String::from_utf8_lossy(&name)
            )));
        }
        _ => {}
    }

    // The destination's shard too: every key is locked at once.
    let mut locked = store.lock_many(&args[1..]);
    let mut length = 0;
    for key in sources {
        length = length.max(source_string(&mut locked, key, now)?.len());
    }
    if length == 0 {
        locked.shard(destination).delete(destination, now);
        return Ok(Resp::Integer(0));
    }

    // Each source is folded into the result straight from the store; none
    // is copied, and the destination, which may be a source, is written
    // last. `result` starts as the first key, padded with zeros.
    let (first_key, others) = (&sources[0], &sources[1..]);
    let mut result = vec![0u8; length];
    match operation {
        // For these the first key is applied last, to the union of the rest.
        BitOp::Diff1 | BitOp::AndOr => {}
        BitOp::Not => {
            let first = source_string(&mut locked, first_key, now)?;
            fold(&mut result, first, |_, first| !first)
        }
        _ => {
            let first = source_string(&mut locked, first_key, now)?;
            result[..first.len()].copy_from_slice(first);
        }
    }
    // ONE also needs the bits seen in more than one key.
    let mut repeated = if operation == BitOp::One { vec![0u8; length] } else { Vec::new() };
    for key in others {
        let source = source_string(&mut locked, key, now)?;
        match operation {
            BitOp::And => {
                fold(&mut result, source, |result, source| result & source);
                result[source.len()..].fill(0);
            }
            BitOp::Xor => fold(&mut result, source, |result, source| result ^ source),
            BitOp::Diff => fold(&mut result, source, |result, source| result & !source),
            BitOp::One => {
                // `repeated |= seen & source`, then `seen |= source`. A plain
                // loop over three slices: the compiler vectorises it.
                let pairs = result.iter().zip(source);
                for (repeated, (seen, source)) in repeated.iter_mut().zip(pairs) {
                    *repeated |= seen & source;
                }
                fold(&mut result, source, |seen, source| seen | source);
            }
            // OR, and the union DIFF1 and ANDOR start from.
            _ => fold(&mut result, source, |result, source| result | source),
        }
    }
    match operation {
        BitOp::Diff1 => {
            let first = source_string(&mut locked, first_key, now)?;
            fold(&mut result, first, |union, first| union & !first);
        }
        BitOp::AndOr => {
            let first = source_string(&mut locked, first_key, now)?;
            fold(&mut result, first, |union, first| union & first);
            result[first.len()..].fill(0);
        }
        BitOp::One => fold(&mut result, &repeated, |seen, repeated| seen & !repeated),
        _ => {}
    }
    let dst = locked.shard(destination);
    dst.settle_expired(destination, now);
    dst.set(destination, Value::String(Bytes::from(result)), None);
    Ok(Resp::Integer(length as i64))
}

/// One of BITOP's source strings; empty if the key is missing.
fn source_string<'a>(locked: &'a mut Locked<'_>, key: &[u8], now: u64) -> Result<&'a [u8], Resp> {
    Ok(read_string(locked.shard(key), key, now)?.unwrap_or_default())
}

/// How BITFIELD treats a value that does not fit its field.
#[derive(Clone, Copy, PartialEq)]
enum Overflow {
    /// Keep the low bits (the default).
    Wrap,
    /// Clamp to the nearest limit of the type.
    Sat,
    /// Leave the field alone and reply null.
    Fail,
}

#[derive(Clone, Copy)]
enum FieldAction {
    Get,
    Set(i64),
    IncrBy(i64),
}

/// One BITFIELD operation on a field of `bits` bits at bit `offset`.
#[derive(Clone, Copy)]
struct FieldOp {
    action: FieldAction,
    signed: bool,
    bits: u32,
    offset: u64,
    overflow: Overflow,
}

/// The low `bits` bits set.
fn low_bits(bits: u32) -> u64 {
    if bits == 64 { u64::MAX } else { (1 << bits) - 1 }
}

/// The unsigned value of the `bits` bits at bit `offset` of `bytes`, with
/// zeros for whatever lies past the end.
fn read_field(bytes: &[u8], offset: u64, bits: u32) -> u64 {
    // A field of up to 64 bits starting inside a byte spans at most 9.
    let mut window = [0u8; 16];
    let tail = bytes.get((offset >> 3) as usize..).unwrap_or_default();
    let taken = tail.len().min(9);
    window[..taken].copy_from_slice(&tail[..taken]);
    let shift = 128 - (offset & 7) as u32 - bits;
    (u128::from_be_bytes(window) >> shift) as u64 & low_bits(bits)
}

/// Write the low `bits` bits of `value` at bit `offset` of `bytes`, which
/// must be long enough to hold them.
fn write_field(bytes: &mut [u8], offset: u64, bits: u32, value: u64) {
    let start = (offset >> 3) as usize;
    let spanned = ((offset & 7) as usize + bits as usize).div_ceil(8);
    let field = &mut bytes[start..start + spanned];
    let mut window = [0u8; 16];
    window[..spanned].copy_from_slice(field);
    let shift = 128 - (offset & 7) as u32 - bits;
    let mask = u128::from(low_bits(bits)) << shift;
    let wide = u128::from_be_bytes(window) & !mask | u128::from(value & low_bits(bits)) << shift;
    field.copy_from_slice(&wide.to_be_bytes()[..spanned]);
}

/// A `bits`-bit two's complement field as a number.
fn sign_extend(value: u64, bits: u32) -> i64 {
    (value << (64 - bits)) as i64 >> (64 - bits)
}

/// If `value + increment` does not fit a signed field of `bits` bits, the
/// value to store instead under `overflow` (unused for FAIL).
///
/// This is Redis's `checkSignedBitfieldOverflow` operation for operation,
/// wrapping subtractions included, because its answers at the edge of i64
/// are observable: `OVERFLOW SAT SET i8 0 -9223372036854775808` stores 127,
/// not -128.
fn signed_overflow(value: i64, increment: i64, bits: u32, overflow: Overflow) -> Option<i64> {
    let max = if bits == 64 { i64::MAX } else { (1 << (bits - 1)) - 1 };
    let min = -max - 1;
    let most = max.wrapping_sub(value);
    let least = min.wrapping_sub(value);
    let limit = if value > max
        || (bits != 64 && increment > most)
        || (value >= 0 && increment > 0 && increment > most)
    {
        max
    } else if value < min
        || (bits != 64 && increment < least)
        || (value < 0 && increment < 0 && increment < least)
    {
        min
    } else {
        return None;
    };
    Some(match overflow {
        Overflow::Sat | Overflow::Fail => limit,
        Overflow::Wrap => {
            sign_extend((value as u64).wrapping_add(increment as u64) & low_bits(bits), bits)
        }
    })
}

/// [`signed_overflow`] for an unsigned field (Redis's
/// `checkUnsignedBitfieldOverflow`). A negative value given to SET arrives
/// here as a huge unsigned one, so it saturates to the maximum.
fn unsigned_overflow(value: u64, increment: i64, bits: u32, overflow: Overflow) -> Option<u64> {
    let max = low_bits(bits);
    let most = max.wrapping_sub(value) as i64;
    let least = (value as i64).wrapping_neg();
    let limit = if value > max || (increment > 0 && increment > most) {
        max
    } else if increment < 0 && increment < least {
        0
    } else {
        return None;
    };
    Some(match overflow {
        Overflow::Sat | Overflow::Fail => limit,
        Overflow::Wrap => value.wrapping_add(increment as u64) & max,
    })
}

/// A field type: `i` or `u` and a width, `i1` to `i64` or `u1` to `u63`.
fn parse_field_type(text: &[u8]) -> Result<(bool, u32), Resp> {
    let text = c_str(text);
    let signed = match text.first() {
        Some(b'i') => true,
        Some(b'u') => false,
        _ => return Err(Resp::error(BAD_FIELD_TYPE)),
    };
    parse_i64(&text[1..])
        .filter(|&bits| bits >= 1 && bits <= if signed { 64 } else { 63 })
        .map(|bits| (signed, bits as u32))
        .ok_or_else(|| Resp::error(BAD_FIELD_TYPE))
}

/// A field offset: a bit offset, or `#n` for the `n`th field of this width.
fn parse_field_offset(text: &[u8], bits: u32) -> Result<u64, Resp> {
    let (index, scale) = match text.strip_prefix(b"#") {
        Some(index) => (index, i64::from(bits)),
        None => (text, 1),
    };
    parse_i64(index)
        .and_then(|offset| offset.checked_mul(scale))
        .filter(|&offset| offset >= 0 && offset >> 3 < MAX_STRING_LEN)
        .map(|offset| offset as u64)
        .ok_or_else(|| Resp::error(BAD_OFFSET))
}

/// Run one operation on `bytes`, which is long enough for it if it writes.
/// Returns the reply and whether a byte changed.
fn run_field_op(bytes: &mut [u8], op: &FieldOp) -> (Resp, bool) {
    let FieldOp { action, signed, bits, offset, overflow } = *op;
    let raw = read_field(bytes, offset, bits);
    // (reply, new raw value); `None` when OVERFLOW FAIL stops the write.
    let outcome = match (action, signed) {
        (FieldAction::Get, true) => return (Resp::Integer(sign_extend(raw, bits)), false),
        (FieldAction::Get, false) => return (Resp::Integer(raw as i64), false),
        (FieldAction::Set(value), true) => {
            let old = sign_extend(raw, bits);
            match signed_overflow(value, 0, bits, overflow) {
                Some(_) if overflow == Overflow::Fail => None,
                Some(limit) => Some((old, limit as u64)),
                None => Some((old, value as u64)),
            }
        }
        (FieldAction::IncrBy(increment), true) => {
            let old = sign_extend(raw, bits);
            match signed_overflow(old, increment, bits, overflow) {
                Some(_) if overflow == Overflow::Fail => None,
                Some(limit) => Some((limit, limit as u64)),
                None => {
                    let new = old.wrapping_add(increment);
                    Some((new, new as u64))
                }
            }
        }
        (FieldAction::Set(value), false) => {
            match unsigned_overflow(value as u64, 0, bits, overflow) {
                Some(_) if overflow == Overflow::Fail => None,
                Some(limit) => Some((raw as i64, limit)),
                None => Some((raw as i64, value as u64)),
            }
        }
        (FieldAction::IncrBy(increment), false) => {
            match unsigned_overflow(raw, increment, bits, overflow) {
                Some(_) if overflow == Overflow::Fail => None,
                Some(limit) => Some((limit as i64, limit)),
                None => {
                    let new = raw.wrapping_add(increment as u64);
                    Some((new as i64, new))
                }
            }
        }
    };
    let Some((reply, new)) = outcome else {
        return (Resp::Null, false);
    };
    let new = new & low_bits(bits);
    write_field(bytes, offset, bits, new);
    (Resp::Integer(reply), new != raw)
}

/// BITFIELD (`name` "bitfield") and BITFIELD_RO (`name` "bitfield_ro",
/// `read_only`): `BITFIELD key [GET type offset | SET type offset value |
/// INCRBY type offset increment | OVERFLOW WRAP|SAT|FAIL]...`, a list of
/// operations on integer fields of a string, with one reply each (OVERFLOW
/// has none: it sets the mode of the SETs and INCRBYs after it). SET
/// replies with the old value, INCRBY with the new one, and either with
/// null when it overflows under FAIL.
///
/// Every operation is parsed before anything runs, so a bad one leaves the
/// string untouched; the key's type is checked after that. If there is any
/// SET or INCRBY the string is first extended to hold the furthest field
/// written, which counts as a change even if every write then fails.
/// BITFIELD_RO refuses SET and INCRBY once they have parsed.
fn bitfield(store: &Store, name: &str, args: &[Bytes], read_only: bool, now: u64) -> Reply {
    let [key, words @ ..] = args else {
        return Err(wrong_arity(name));
    };
    let mut ops = Vec::new();
    let mut overflow = Overflow::Wrap;
    // The last bit any SET or INCRBY touches.
    let mut write_end: Option<u64> = None;
    let mut rest = words;
    while let [word, operands @ ..] = rest {
        let word = c_str(word).to_ascii_uppercase();
        let writes = match (word.as_slice(), operands.len()) {
            (b"GET", 2..) => false,
            (b"SET" | b"INCRBY", 3..) => true,
            (b"OVERFLOW", 1..) => {
                overflow = match c_str(&operands[0]).to_ascii_uppercase().as_slice() {
                    b"WRAP" => Overflow::Wrap,
                    b"SAT" => Overflow::Sat,
                    b"FAIL" => Overflow::Fail,
                    _ => return Err(Resp::error("ERR Invalid OVERFLOW type specified")),
                };
                rest = &operands[1..];
                continue;
            }
            _ => return Err(Resp::error(SYNTAX)),
        };
        let (signed, bits) = parse_field_type(&operands[0])?;
        let offset = parse_field_offset(&operands[1], bits)?;
        let action = if writes {
            write_end = write_end.max(Some(offset + u64::from(bits) - 1));
            let value = parse_i64(&operands[2]).ok_or_else(|| Resp::error(NOT_INTEGER))?;
            if word.as_slice() == b"SET" {
                FieldAction::Set(value)
            } else {
                FieldAction::IncrBy(value)
            }
        } else {
            FieldAction::Get
        };
        ops.push(FieldOp { action, signed, bits, offset, overflow });
        rest = &operands[if writes { 3 } else { 2 }..];
    }

    let mut shard = store.lock(key);
    let Some(write_end) = write_end else {
        let text = read_string(&mut shard, key, now)?.unwrap_or_default();
        let replies = ops
            .iter()
            .map(|op| match op.signed {
                true => sign_extend(read_field(text, op.offset, op.bits), op.bits),
                false => read_field(text, op.offset, op.bits) as i64,
            })
            .map(Resp::Integer)
            .collect();
        return Ok(Resp::Array(replies));
    };
    if read_only {
        return Err(Resp::error(
            "ERR BITFIELD_RO only supports the GET subcommand",
        ));
    }
    let length = (write_end >> 3) as usize + 1;
    let replies = with_bits(&mut shard, key, length, now, |bytes| {
        let mut changed = false;
        let replies = ops
            .iter()
            .map(|op| {
                let (reply, wrote) = run_field_op(bytes, op);
                changed |= wrote;
                reply
            })
            .collect();
        (replies, changed)
    })?;
    Ok(Resp::Array(replies))
}

/// `BITRANGEINTARRAY key start end [BYTE|BIT] [LIMIT count] [ZEROS]`
/// (Redis 8.12): the offsets of the set bits, or with ZEROS of the clear
/// ones, in a range of bytes (or of bits) of a string, in ascending order.
/// The range is read as BITCOUNT reads its own, and never reaches past the
/// end of the string: a missing key has no clear bits to list.
///
/// LIMIT stops the scan once `count` offsets are found. In BIT units that
/// is exact; in BYTE units the byte holding the last of them is finished
/// first, so up to 7 more may be returned. An option may be repeated; the
/// last unit and the last count win.
fn bitrangeintarray(store: &Store, args: &[Bytes], now: u64) -> Reply {
    let [key, start, end, options @ ..] = args else {
        return Err(wrong_arity("bitrangeintarray"));
    };
    let start = parse_i64(start).ok_or_else(|| Resp::error(NOT_INTEGER))?;
    let end = parse_i64(end).ok_or_else(|| Resp::error(NOT_INTEGER))?;
    let (mut in_bits, mut zeros) = (false, false);
    let mut limit = u64::MAX;
    let mut options = options.iter();
    while let Some(option) = options.next() {
        match c_str(option).to_ascii_uppercase().as_slice() {
            b"BIT" => in_bits = true,
            b"BYTE" => in_bits = false,
            b"ZEROS" => zeros = true,
            b"LIMIT" => {
                let count = options.next().ok_or_else(|| Resp::error(SYNTAX))?;
                let count = parse_i64(count).ok_or_else(|| Resp::error(NOT_INTEGER))?;
                limit = u64::try_from(count)
                    .map_err(|_| Resp::error("ERR LIMIT can't be negative"))?;
            }
            _ => return Err(Resp::error(SYNTAX)),
        }
    }
    let mut shard = store.lock(key);
    let text = read_string(&mut shard, key, now)?.unwrap_or_default();
    let mut found = Vec::new();
    let range = match start < 0 && end < 0 && start > end {
        true => None,
        false => bit_range(start, end, in_bits, text.len()),
    };
    let Some((first, last)) = range else {
        return Ok(Resp::Array(found));
    };
    let flip: u8 = if zeros { 0xFF } else { 0 };
    let flip_word = if zeros { u64::MAX } else { 0 };
    let (first_byte, last_byte) = ((first >> 3) as usize, (last >> 3) as usize);
    let (head, tail) = edge_masks(first, last);
    let mut index = first_byte;
    while index <= last_byte && (found.len() as u64) < limit {
        // Skip eight whole bytes with nothing to report at once.
        if index > first_byte && index + 8 <= last_byte {
            let word: [u8; 8] = text[index..index + 8].try_into().expect("8 bytes");
            if u64::from_ne_bytes(word) ^ flip_word == 0 {
                index += 8;
                continue;
            }
        }
        let mut byte = text[index] ^ flip;
        if index == first_byte {
            byte &= head;
        }
        if index == last_byte {
            byte &= tail;
        }
        while byte != 0 {
            let bit = byte.leading_zeros();
            found.push(Resp::Integer(index as i64 * 8 + i64::from(bit)));
            byte &= !(0x80 >> bit);
            if in_bits && found.len() as u64 == limit {
                break;
            }
        }
        index += 1;
    }
    Ok(Resp::Array(found))
}

/// Every expectation here was read off Redis 8.12.2.
#[cfg(test)]
mod tests {
    use super::*;
    use crate::commands::testutil::*;
    use crate::engine::Engine;

    /// Run a command given as raw arguments, for binary values.
    fn raw(engine: &Engine, args: &[&[u8]]) -> Resp {
        let args: Vec<Bytes> = args.iter().map(|arg| Bytes::copy_from_slice(arg)).collect();
        engine.execute_at(&args, NOW)
    }

    fn set(engine: &Engine, key: &str, value: &[u8]) {
        assert_eq!(raw(engine, &[b"SET", key.as_bytes(), value]), Resp::ok());
    }

    fn get(engine: &Engine, key: &str) -> Vec<u8> {
        match run(engine, &format!("GET {key}")) {
            Resp::Bulk(value) => value.to_vec(),
            other => panic!("GET {key}: {other:?}"),
        }
    }

    fn int(engine: &Engine, line: &str) -> i64 {
        match run(engine, line) {
            Resp::Integer(value) => value,
            other => panic!("{line}: {other:?}"),
        }
    }

    fn ints(values: &[i64]) -> Resp {
        Resp::Array(values.iter().map(|&value| Resp::Integer(value)).collect())
    }

    #[test]
    fn setbit_and_getbit() {
        let e = engine();
        assert_eq!(int(&e, "SETBIT k 7 1"), 0);
        assert_eq!(get(&e, "k"), b"\x01");
        assert_eq!(int(&e, "SETBIT k 7 1"), 1);
        assert_eq!(int(&e, "SETBIT k 7 0"), 1);
        assert_eq!(get(&e, "k"), b"\x00");
        assert_eq!(int(&e, "SETBIT k 0 1"), 0);
        // The string grows to hold the offset, even for a 0.
        assert_eq!(int(&e, "SETBIT k 100 0"), 0);
        assert_eq!(int(&e, "STRLEN k"), 13);
        assert_eq!(int(&e, "SETBIT new 15 0"), 0);
        assert_eq!(get(&e, "new"), b"\x00\x00");
        assert_eq!(int(&e, "GETBIT k 0"), 1);
        assert_eq!(int(&e, "GETBIT k 7"), 0);
        assert_eq!(int(&e, "GETBIT k 100000"), 0);
        assert_eq!(int(&e, "GETBIT k 4294967295"), 0);
        assert_eq!(int(&e, "GETBIT missing 0"), 0);
        // The expiry is kept.
        run(&e, "EXPIRE k 100");
        assert_eq!(int(&e, "SETBIT k 3 1"), 0);
        assert_eq!(int(&e, "SETBIT k 300 1"), 0);
        assert_eq!(int(&e, "TTL k"), 100);
    }

    #[test]
    fn setbit_and_getbit_errors() {
        let e = engine();
        run(&e, "RPUSH l a");
        for line in ["SETBIT", "SETBIT k", "SETBIT k 1", "SETBIT k 1 1 1"] {
            assert_eq!(run(&e, line), wrong_arity("setbit"), "{line}");
        }
        for line in ["GETBIT", "GETBIT k", "GETBIT k 0 0"] {
            assert_eq!(run(&e, line), wrong_arity("getbit"), "{line}");
        }
        // The offset, then the bit, then the type.
        for offset in ["-1", "abc", "1.5", "01", "+1", "4294967296", "9223372036854775808"] {
            for line in [
                format!("SETBIT l {offset} 1"), format!("SETBIT l {offset} abc"),
                format!("GETBIT l {offset}"),
            ] {
                assert_eq!(run(&e, &line), Resp::error(BAD_OFFSET), "{line}");
            }
        }
        for bit in ["2", "-1", "abc", "01"] {
            assert_eq!(
                run(&e, &format!("SETBIT l 4294967295 {bit}")),
                Resp::error(BAD_BIT),
                "{bit}"
            );
        }
        assert!(is_error(&run(&e, "SETBIT l 1 1"), WRONG_TYPE));
        assert!(is_error(&run(&e, "GETBIT l 1"), WRONG_TYPE));
        assert_eq!(run(&e, "EXISTS k"), Resp::Integer(0));
    }

    /// A long string is written in place, a short one stays packed, and
    /// either way the bits are right.
    #[test]
    fn setbit_on_short_and_long_strings() {
        let e = engine();
        let sizes = [1usize, 8, SMALL - 1, SMALL, SMALL + 1, 5000];
        for (grown, size) in sizes.into_iter().enumerate() {
            let last = size * 8 - 1;
            assert_eq!(int(&e, &format!("SETBIT k {last} 1")), 0, "{size}");
            assert_eq!(int(&e, "STRLEN k"), size as i64);
            assert_eq!(int(&e, &format!("SETBIT k {last} 1")), 1);
            assert_eq!(int(&e, &format!("GETBIT k {last}")), 1);
            assert_eq!(int(&e, "SETBIT k 0 1"), i64::from(grown > 0));
            // The first bit, and the last one of every length so far.
            assert_eq!(int(&e, "BITCOUNT k"), grown as i64 + 2);
        }
        // A reply still holding the old value must not see the write.
        let held = run(&e, "GET k");
        assert_eq!(int(&e, "SETBIT k 9 1"), 0);
        let Resp::Bulk(held) = held else {
            panic!("not a string");
        };
        assert_eq!(held[1], 0);
        assert_eq!(get(&e, "k")[1], 0x40);
    }

    /// With persistence on, a bitmap write is logged only if it changed a
    /// byte or the length of the string.
    #[test]
    fn writes_that_change_nothing_do_not_mark_the_shard() {
        let e = engine();
        let changed = |line: &str| {
            let reply = run(&e, line);
            assert!(!matches!(reply, Resp::Error(_)), "{line}: {reply:?}");
            let mut shard = e.store().lock(b"k");
            shard.take_changed()
        };
        for size in ["0", "5000"] {
            assert!(changed(&format!("SETBIT k {size} 1")), "{size}");
            assert!(!changed(&format!("SETBIT k {size} 1")));
            assert!(!changed("SETBIT k 3 0"));
            assert!(changed("SETBIT k 3 1"));
            assert!(changed("SETBIT k 3 0"));
            assert!(!changed("GETBIT k 3"));
            assert!(!changed("BITFIELD k GET u8 0 GET i64 #1"));
            assert!(!changed("BITFIELD k SET u2 0 2 INCRBY u2 0 0"));
            assert!(!changed("BITFIELD k OVERFLOW FAIL INCRBY u2 0 3"));
            assert!(changed("BITFIELD k INCRBY u2 0 1"));
            assert!(changed("BITFIELD k SET u2 0 2"));
        }
        // Extending the string is a change, even when every write fails.
        assert!(changed("SETBIT k 80000 0"));
        assert!(changed("BITFIELD k OVERFLOW FAIL INCRBY u2 90000 5"));
        assert!(changed("BITOP NOT k k"));
        assert!(changed("BITOP AND k missing"), "an empty result deletes the key");
        assert!(!changed("BITOP AND k missing"), "deleting nothing");
    }

    #[test]
    fn bitcount() {
        let e = engine();
        run(&e, "SET s foobar");
        for (range, count) in [
            ("", 26), ("0 0", 4), ("1 1", 6), ("0 -1", 26), ("-2 -1", 7), ("1 1 BYTE", 6),
            ("0 1 byte", 10), ("0 1 bit", 1), ("5 30 BIT", 17), ("0 -1 BIT", 26),
            ("-8 -1 BIT", 4), ("5 5 BIT", 1), ("6 5 BIT", 0), ("9 14 BIT", 5), ("9 17 BIT", 7),
            ("47 47 BIT", 0), ("48 48 BIT", 0), ("-3 -2 BIT", 1), ("100 200", 0),
            ("100 200 BIT", 0), ("-100 -50", 4), ("-100 -200", 0), ("-100 2", 16), ("3 2", 0),
            ("-1 0", 0), ("2 -100", 0),
            ("-9223372036854775808 9223372036854775807", 26),
            ("-9223372036854775808 -9223372036854775808", 4),
            ("9223372036854775807 9223372036854775807", 0),
            ("-9223372036854775808 9223372036854775807 BIT", 26),
        ] {
            assert_eq!(int(&e, &format!("BITCOUNT s {range}")), count, "{range}");
        }
        assert_eq!(int(&e, "BITCOUNT missing"), 0);
        assert_eq!(int(&e, "BITCOUNT missing 0 1"), 0);
        // Longer than a word, with ragged ends.
        let wide: Vec<u8> = (0..=255u8).cycle().take(1000).collect();
        set(&e, "wide", &wide);
        let expected = |first: usize, last: usize| {
            (first..=last).filter(|bit| wide[bit / 8] & (0x80 >> (bit % 8)) != 0).count() as i64
        };
        assert_eq!(int(&e, "BITCOUNT wide"), expected(0, 7999));
        for (first, last) in [
            (0, 0), (3, 7996), (8, 71), (9, 70), (63, 64), (100, 6000), (7999, 7999),
        ] {
            assert_eq!(
                int(&e, &format!("BITCOUNT wide {first} {last} BIT")),
                expected(first, last)
            );
        }
        assert_eq!(int(&e, "BITCOUNT wide 1 998"), expected(8, 7991));
    }

    #[test]
    fn bitcount_errors() {
        let e = engine();
        run(&e, "SET s foobar");
        run(&e, "RPUSH l a");
        assert_eq!(run(&e, "BITCOUNT"), wrong_arity("bitcount"));
        // An end is required, and both are read before the unit.
        for key in ["s", "l", "missing"] {
            for range in ["0", "abc", "0 1 BOGUS", "0 1 BIT x", "0 1 2 3"] {
                assert_eq!(
                    run(&e, &format!("BITCOUNT {key} {range}")),
                    Resp::error(SYNTAX),
                    "{key} {range}"
                );
            }
            for range in ["0 BIT", "abc 1", "0 abc", "9223372036854775808 1", "abc 1 BOGUS"] {
                assert_eq!(
                    run(&e, &format!("BITCOUNT {key} {range}")),
                    Resp::error(NOT_INTEGER),
                    "{key} {range}"
                );
            }
        }
        assert!(is_error(&run(&e, "BITCOUNT l"), WRONG_TYPE));
        assert!(is_error(&run(&e, "BITCOUNT l 0 1"), WRONG_TYPE));
    }

    #[test]
    fn bitpos() {
        let e = engine();
        set(&e, "p", b"\xff\xf0\x00");
        set(&e, "ones", b"\xff\xff\xff");
        set(&e, "zeros", b"\x00\x00\x00");
        set(&e, "empty", b"");
        for (line, position) in [
            ("p 0", 12), ("p 1", 0), ("p 0 1", 12), ("p 1 1", 8), ("p 1 2", -1), ("p 0 2", 16),
            ("p 1 2 -1", -1), ("p 1 0 -1 BIT", 0), ("p 0 0 -1 bit", 12), ("p 0 0 11 BIT", -1),
            ("p 0 0 12 BIT", 12), ("p 1 12 23 BIT", -1), ("p 1 7 15 BIT", 7), ("p 1 13 5 BIT", -1),
            ("p 0 0 0 BYTE", -1), ("p 0 0 0", -1), ("p 0 3", -1), ("p 1 100", -1), ("p 0 3 3", -1),
            ("p 0 1 0", -1),
            // Indexes before the start are the start, whichever way round.
            ("p 0 -100 -50", -1), ("p 1 -100 -50", 0), ("p 1 -100 -200", 0), ("p 1 -1 -2", -1),
            ("p 0 9223372036854775807", -1), ("p 0 -9223372036854775808", 12),
            ("p 0 -9223372036854775808 9223372036854775807 BIT", 12),
            // With no end, a string of ones is followed by zeros.
            ("ones 0", 24), ("ones 0 0", 24), ("ones 0 1", 24), ("ones 0 3", -1),
            ("ones 0 0 -1", -1), ("ones 0 0 100", -1), ("ones 0 0 -1 BIT", -1),
            ("ones 0 2 20 BIT", -1), ("ones 1", 0), ("ones 1 2 20 BIT", 2), ("ones 1 -1", 16),
            ("ones 1 -1 -1 BIT", 23), ("ones 1 -5 -3 BIT", 19),
            ("zeros 1", -1), ("zeros 0", 0), ("zeros 1 3 20 BIT", -1), ("zeros 0 3 20 BIT", 3),
            ("empty 0", -1), ("empty 1", -1), ("empty 0 0 -1 BIT", -1),
            // A missing key is all zeros, whatever the range.
            ("missing 0", 0), ("missing 1", -1), ("missing 0 5 6", 0), ("missing 1 5 6 BIT", -1),
        ] {
            assert_eq!(int(&e, &format!("BITPOS {line}")), position, "{line}");
        }
        // Across whole words.
        let mut far = vec![0u8; 100];
        far[77] = 0x04;
        set(&e, "far", &far);
        assert_eq!(int(&e, "BITPOS far 1"), 77 * 8 + 5);
        assert_eq!(int(&e, "BITPOS far 1 3"), 77 * 8 + 5);
        assert_eq!(int(&e, "BITPOS far 1 3 -1 BIT"), 77 * 8 + 5);
        assert_eq!(int(&e, "BITPOS far 1 0 620 BIT"), -1);
        assert_eq!(int(&e, "BITPOS far 1 0 621 BIT"), 621);
        assert_eq!(int(&e, "BITPOS far 1 622 -1 BIT"), -1);
        let inverse: Vec<u8> = far.iter().map(|byte| !byte).collect();
        set(&e, "far", &inverse);
        assert_eq!(int(&e, "BITPOS far 0"), 621);
        assert_eq!(int(&e, "BITPOS far 0 78"), 800);
        assert_eq!(int(&e, "BITPOS far 0 78 -1"), -1);
    }

    #[test]
    fn bitpos_errors() {
        let e = engine();
        run(&e, "SET s foobar");
        run(&e, "RPUSH l a");
        assert_eq!(run(&e, "BITPOS"), wrong_arity("bitpos"));
        assert_eq!(run(&e, "BITPOS s"), wrong_arity("bitpos"));
        for key in ["s", "l", "missing"] {
            for rest in ["2", "-1", "2 abc"] {
                assert_eq!(
                    run(&e, &format!("BITPOS {key} {rest}")),
                    Resp::error(BAD_BITPOS_BIT),
                    "{key} {rest}"
                );
            }
            // The start, then the unit, then the end.
            for rest in ["abc", "01", "0 abc", "0 0 abc", "0 0 BIT", "0 abc 0 BOGUS"] {
                assert_eq!(
                    run(&e, &format!("BITPOS {key} {rest}")),
                    Resp::error(NOT_INTEGER),
                    "{key} {rest}"
                );
            }
            for rest in ["0 0 0 BOGUS", "0 0 abc BOGUS", "0 0 0 BIT x", "0 0 0 0 0 0"] {
                assert_eq!(
                    run(&e, &format!("BITPOS {key} {rest}")),
                    Resp::error(SYNTAX),
                    "{key} {rest}"
                );
            }
        }
        assert!(is_error(&run(&e, "BITPOS l 0"), WRONG_TYPE));
    }

    #[test]
    fn bitop() {
        let e = engine();
        set(&e, "a", b"\xf0\x0f\xaa");
        set(&e, "b", b"\x0f\xff");
        set(&e, "c", b"\x55");
        let expected: [(&str, &[u8]); 26] = [
            ("AND d a", b"\xf0\x0f\xaa"), ("AND d a b", b"\x00\x0f\x00"),
            ("OR d a b", b"\xff\xff\xaa"), ("XOR d a b", b"\xff\xf0\xaa"),
            ("NOT d a", b"\x0f\xf0\x55"), ("and d a b c", b"\x00\x00\x00"),
            ("or d a b c", b"\xff\xff\xaa"), ("xor d a b c", b"\xaa\xf0\xaa"),
            ("DIFF d a b", b"\xf0\x00\xaa"), ("DIFF d a b c", b"\xa0\x00\xaa"),
            ("DIFF d c a b", b"\x00\x00\x00"), ("DIFF1 d a b", b"\x0f\xf0\x00"),
            ("DIFF1 d a b c", b"\x0f\xf0\x00"), ("DIFF1 d c a b", b"\xaa\xff\xaa"),
            ("ANDOR d a b", b"\x00\x0f\x00"), ("ANDOR d a b c", b"\x50\x0f\x00"),
            ("ANDOR d c a b", b"\x55\x00\x00"), ("ONE d a", b"\xf0\x0f\xaa"),
            ("ONE d a b", b"\xff\xf0\xaa"), ("ONE d a b c", b"\xaa\xf0\xaa"),
            ("ONE d a a", b"\x00\x00\x00"), ("ONE d a a a", b"\x00\x00\x00"),
            // A missing key is all zeros.
            ("AND d a missing", b"\x00\x00\x00"), ("DIFF d missing a", b"\x00\x00\x00"),
            ("DIFF1 d missing a", b"\xf0\x0f\xaa"), ("ANDOR d a missing", b"\x00\x00\x00"),
        ];
        for (line, result) in expected {
            assert_eq!(int(&e, &format!("BITOP {line}")), 3, "{line}");
            assert_eq!(get(&e, "d"), result, "{line}");
        }
        assert_eq!(raw(&e, &[b"BITOP", b"and\0x", b"d", b"c"]), Resp::Integer(1));
        // An empty result deletes the destination, whatever it held.
        for line in ["AND d missing", "OR d missing missing2", "NOT d missing", "ONE d missing"] {
            run(&e, "DEL d");
            run(&e, "RPUSH d x");
            assert_eq!(int(&e, &format!("BITOP {line}")), 0, "{line}");
            assert_eq!(int(&e, "EXISTS d"), 0, "{line}");
        }
        // The destination may be a source, of any type, and loses its expiry.
        assert_eq!(int(&e, "BITOP AND a a b"), 3);
        assert_eq!(get(&e, "a"), b"\x00\x0f\x00");
        assert_eq!(int(&e, "BITOP NOT a a"), 3);
        assert_eq!(get(&e, "a"), b"\xff\xf0\xff");
        run(&e, "RPUSH l x");
        run(&e, "EXPIRE l 100");
        assert_eq!(int(&e, "BITOP OR l a"), 3);
        assert_eq!(run(&e, "TYPE l"), Resp::simple("string"));
        assert_eq!(int(&e, "TTL l"), -1);
    }

    /// Every operation against a bit-by-bit model, on strings of unequal
    /// length longer than a word.
    #[test]
    fn bitop_matches_a_bitwise_model() {
        let e = engine();
        let sources: [Vec<u8>; 3] = [
            (0..37u32).map(|i| (i * 37 + 11) as u8).collect(),
            (0..21u32).map(|i| (i * 101 + 7) as u8).collect(),
            (0..30u32).map(|i| (i * 59 + 200) as u8).collect(),
        ];
        for (name, source) in ["x", "y", "z"].iter().zip(&sources) {
            set(&e, name, source);
        }
        let byte = |source: usize, at: usize| sources[source].get(at).copied().unwrap_or(0);
        let model = |operation: &str, at: usize| -> u8 {
            let (x, y, z) = (byte(0, at), byte(1, at), byte(2, at));
            match operation {
                "AND" => x & y & z,
                "OR" => x | y | z,
                "XOR" => x ^ y ^ z,
                "DIFF" => x & !(y | z),
                "DIFF1" => !x & (y | z),
                "ANDOR" => x & (y | z),
                _ => (x & !y & !z) | (!x & y & !z) | (!x & !y & z),
            }
        };
        for operation in ["AND", "OR", "XOR", "DIFF", "DIFF1", "ANDOR", "ONE"] {
            assert_eq!(int(&e, &format!("BITOP {operation} d x y z")), 37);
            let expected: Vec<u8> = (0..37).map(|at| model(operation, at)).collect();
            assert_eq!(get(&e, "d"), expected, "{operation}");
        }
        assert_eq!(int(&e, "BITOP NOT d y"), 21);
        let expected: Vec<u8> = sources[1].iter().map(|byte| !byte).collect();
        assert_eq!(get(&e, "d"), expected);
        // The shortest key first: the result is still as long as the longest.
        assert_eq!(int(&e, "BITOP ANDOR d y x z"), 37);
        let others = |at| byte(0, at) | byte(2, at);
        let expected: Vec<u8> = (0..37).map(|at| byte(1, at) & others(at)).collect();
        assert_eq!(get(&e, "d"), expected);
        assert_eq!(int(&e, "BITOP DIFF1 d y x z"), 37);
        let expected: Vec<u8> = (0..37).map(|at| !byte(1, at) & others(at)).collect();
        assert_eq!(get(&e, "d"), expected);
    }

    #[test]
    fn bitop_errors() {
        let e = engine();
        run(&e, "SET a x");
        run(&e, "RPUSH l a");
        for line in ["BITOP", "BITOP AND", "BITOP AND d", "BITOP NOT d", "BITOP BOGUS d"] {
            assert_eq!(run(&e, line), wrong_arity("bitop"), "{line}");
        }
        // The operation and the number of keys come before the types.
        for line in ["BITOP BOGUS d a", "BITOP BOGUS d l", "BITOP ANDX d a", "BITOP AN d a"] {
            assert_eq!(run(&e, line), Resp::error(SYNTAX), "{line}");
        }
        let single = Resp::error("ERR BITOP NOT must be called with a single source key.");
        assert_eq!(run(&e, "BITOP NOT d a a"), single);
        assert_eq!(run(&e, "BITOP not d l a"), single);
        for operation in ["DIFF", "DIFF1", "ANDOR"] {
            let two = Resp::error(format!(
                "ERR BITOP {operation} must be called with at least two source keys."
            ));
            assert_eq!(run(&e, &format!("BITOP {operation} d a")), two);
            assert_eq!(run(&e, &format!("BITOP {} d l", operation.to_lowercase())), two);
        }
        for line in [
            "BITOP AND d a l", "BITOP AND d l a", "BITOP NOT d l", "BITOP ONE d l",
            "BITOP DIFF d a l",
        ] {
            assert!(is_error(&run(&e, line), WRONG_TYPE), "{line}");
        }
        assert_eq!(run(&e, "EXISTS d"), Resp::Integer(0));
    }

    #[test]
    fn bitfield_get_set_incrby() {
        let e = engine();
        assert_eq!(run(&e, "BITFIELD k"), ints(&[]));
        assert_eq!(run(&e, "BITFIELD k GET u8 0"), ints(&[0]));
        assert_eq!(int(&e, "EXISTS k"), 0);
        assert_eq!(run(&e, "BITFIELD k SET u8 0 255"), ints(&[0]));
        assert_eq!(get(&e, "k"), b"\xff");
        assert_eq!(
            run(&e, "BITFIELD k GET u8 0 GET i8 0 GET u4 0 GET u4 4 GET i4 4 GET u1 0 GET i1 0"),
            ints(&[255, -1, 15, 15, -1, 1, -1])
        );
        assert_eq!(run(&e, "BITFIELD k INCRBY u8 0 1"), ints(&[0]));
        assert_eq!(run(&e, "BITFIELD k incrby u8 0 -1"), ints(&[255]));
        assert_eq!(run(&e, "BITFIELD k SET u8 0 1 SET u8 0 2 SET u8 0 3"), ints(&[255, 1, 2]));
        // Fields that straddle bytes, read past the end as zeros.
        set(&e, "k", b"\xff\xff");
        assert_eq!(
            run(
                &e,
                "BITFIELD k GET u8 12 GET i8 12 GET u16 8 GET i16 16 GET u8 100 GET u8 #1 GET i5 #3"
            ),
            ints(&[240, -16, 65280, 0, 0, 255, -16])
        );
        assert_eq!(run(&e, "BITFIELD_RO k GET u8 0 GET i8 8"), ints(&[255, -1]));
        assert_eq!(run(&e, "BITFIELD_RO k OVERFLOW SAT GET u8 0"), ints(&[255]));
        assert_eq!(run(&e, "BITFIELD_RO k"), ints(&[]));
        assert_eq!(run(&e, "BITFIELD_RO missing GET u8 0"), ints(&[0]));
        // A write extends the string to its furthest field first.
        assert_eq!(run(&e, "BITFIELD m GET u8 0 SET u8 800 1 GET u8 800"), ints(&[0, 0, 1]));
        assert_eq!(int(&e, "STRLEN m"), 101);
        assert_eq!(run(&e, "BITFIELD m2 INCRBY u8 100 0"), ints(&[0]));
        assert_eq!(int(&e, "STRLEN m2"), 14);
        assert_eq!(
            run(&e, "BITFIELD m3 OVERFLOW FAIL INCRBY u2 100 5"),
            Resp::Array(vec![Resp::Null])
        );
        assert_eq!(int(&e, "STRLEN m3"), 13);
        // The expiry is kept.
        run(&e, "EXPIRE k 100");
        assert_eq!(run(&e, "BITFIELD k SET u8 0 1"), ints(&[255]));
        assert_eq!(run(&e, "BITFIELD k SET u8 8000 1"), ints(&[0]));
        assert_eq!(int(&e, "TTL k"), 100);
        // 64 bits, at an offset inside a byte.
        assert_eq!(
            run(&e, "BITFIELD w SET i64 7 -2 GET i64 7 GET u63 7 GET i3 68 GET u9 62"),
            ints(&[0, -2, i64::MAX, -2, 510])
        );
        assert_eq!(get(&e, "w"), b"\x01\xff\xff\xff\xff\xff\xff\xff\xfc");
    }

    #[test]
    fn bitfield_overflow() {
        let e = engine();
        let nil = Resp::Null;
        let reply = |line: &str| match run(&e, &format!("BITFIELD k {line}")) {
            Resp::Array(mut replies) => replies.pop().expect("a reply"),
            other => panic!("{line}: {other:?}"),
        };
        let (max, min) = (i64::MAX, i64::MIN);
        for (line, expected) in [
            // (set-up and operation, the last reply)
            ("SET u8 0 255 INCRBY u8 0 10", Resp::Integer(9)),
            ("SET u8 0 255 OVERFLOW SAT INCRBY u8 0 10", Resp::Integer(255)),
            ("SET u8 0 255 OVERFLOW FAIL INCRBY u8 0 10", nil.clone()),
            ("SET u8 0 9 INCRBY u8 0 -100", Resp::Integer(165)),
            ("SET u8 0 9 OVERFLOW SAT INCRBY u8 0 -100", Resp::Integer(0)),
            ("SET u8 0 9 OVERFLOW FAIL INCRBY u8 0 -100", nil.clone()),
            ("SET i8 0 127 INCRBY i8 0 1", Resp::Integer(-128)),
            ("SET i8 0 127 OVERFLOW SAT INCRBY i8 0 1", Resp::Integer(127)),
            ("SET i8 0 127 OVERFLOW FAIL INCRBY i8 0 1", nil.clone()),
            ("SET i8 0 -128 INCRBY i8 0 -1", Resp::Integer(127)),
            ("SET i8 0 -128 OVERFLOW SAT INCRBY i8 0 -1", Resp::Integer(-128)),
            ("SET i8 0 -128 OVERFLOW FAIL INCRBY i8 0 -1", nil.clone()),
            ("SET i8 0 -100 OVERFLOW FAIL INCRBY i8 0 -29", nil.clone()),
            ("SET i8 0 -100 OVERFLOW FAIL INCRBY i8 0 -28", Resp::Integer(-128)),
            // SET takes the mode too; an unsigned field sees -1 as huge.
            ("SET u8 0 256 GET u8 0", Resp::Integer(0)),
            ("SET u8 0 -1 GET u8 0", Resp::Integer(255)),
            ("OVERFLOW SAT SET u8 0 256 GET u8 0", Resp::Integer(255)),
            ("OVERFLOW SAT SET u8 0 -1 GET u8 0", Resp::Integer(255)),
            ("OVERFLOW FAIL SET u8 0 256", nil.clone()),
            ("OVERFLOW FAIL SET u8 0 -1", nil.clone()),
            ("SET i8 0 200 GET i8 0", Resp::Integer(-56)),
            ("OVERFLOW SAT SET i8 0 200 GET i8 0", Resp::Integer(127)),
            ("OVERFLOW SAT SET i8 0 -200 GET i8 0", Resp::Integer(-128)),
            ("OVERFLOW FAIL SET i8 0 200", nil.clone()),
            ("OVERFLOW FAIL SET i5 3 16", nil.clone()),
            ("OVERFLOW FAIL SET i5 3 -17", nil.clone()),
            ("OVERFLOW FAIL SET i5 3 -16 GET i5 3", Resp::Integer(-16)),
            ("OVERFLOW FAIL SET u5 3 32", nil.clone()),
            ("OVERFLOW FAIL SET u5 3 31 GET u5 3", Resp::Integer(31)),
        ] {
            assert_eq!(reply(line), expected, "{line}");
        }
        for (line, expected) in [
            (format!("SET i64 0 {max} INCRBY i64 0 1"), Resp::Integer(min)),
            (format!("SET i64 0 {max} OVERFLOW SAT INCRBY i64 0 1"), Resp::Integer(max)),
            (format!("SET i64 0 {max} OVERFLOW FAIL INCRBY i64 0 1"), nil.clone()),
            (format!("SET i64 0 {min} INCRBY i64 0 -1"), Resp::Integer(max)),
            (format!("SET i64 0 {min} OVERFLOW SAT INCRBY i64 0 -1"), Resp::Integer(min)),
            (format!("SET i64 0 {min} OVERFLOW FAIL INCRBY i64 0 -1"), nil.clone()),
            (format!("SET u63 1 {max} INCRBY u63 1 1"), Resp::Integer(0)),
            (format!("SET u63 1 {max} OVERFLOW SAT INCRBY u63 1 1"), Resp::Integer(max)),
            (format!("SET u63 1 {max} OVERFLOW FAIL INCRBY u63 1 1"), nil.clone()),
            ("SET u63 1 0 INCRBY u63 1 -1".to_string(), Resp::Integer(max)),
            ("SET u63 1 0 OVERFLOW SAT INCRBY u63 1 -1".to_string(), Resp::Integer(0)),
            (format!("SET u63 1 5 INCRBY u63 1 {max}"), Resp::Integer(4)),
            (format!("SET u63 1 5 INCRBY u63 1 {min}"), Resp::Integer(5)),
            (format!("SET u63 1 5 OVERFLOW SAT INCRBY u63 1 {min}"), Resp::Integer(0)),
            (format!("SET u8 3 100 INCRBY u8 3 {min}"), Resp::Integer(100)),
            (format!("SET u8 3 100 INCRBY u8 3 {max}"), Resp::Integer(99)),
            (format!("SET i8 3 100 INCRBY i8 3 {min}"), Resp::Integer(100)),
            (format!("SET i8 3 100 INCRBY i8 3 {max}"), Resp::Integer(99)),
            (format!("SET i8 3 100 OVERFLOW SAT INCRBY i8 3 {min}"), Resp::Integer(-128)),
            (format!("SET i8 3 -100 OVERFLOW SAT INCRBY i8 3 {max}"), Resp::Integer(127)),
            (format!("SET i8 3 -100 OVERFLOW FAIL INCRBY i8 3 {max}"), nil.clone()),
            (format!("SET i5 3 {max} GET i5 3"), Resp::Integer(-1)),
            (format!("SET u5 3 {max} GET u5 3"), Resp::Integer(31)),
            (format!("OVERFLOW SAT SET u5 3 {min} GET u5 3"), Resp::Integer(31)),
            // Redis saturates a signed SET the wrong way at the far end of
            // i64: within 2^(bits-1) of the minimum, it stores the maximum.
            (format!("OVERFLOW SAT SET i8 0 {min} GET i8 0"), Resp::Integer(127)),
            (format!("OVERFLOW SAT SET i8 0 {} GET i8 0", min + 127), Resp::Integer(127)),
            (format!("OVERFLOW SAT SET i8 0 {} GET i8 0", min + 128), Resp::Integer(-128)),
            (format!("OVERFLOW SAT SET i8 0 {max} GET i8 0"), Resp::Integer(127)),
        ] {
            assert_eq!(reply(&line), expected, "{line}");
        }
        // A failed write leaves the field alone.
        run(&e, "BITFIELD k SET u8 0 200");
        assert_eq!(reply("OVERFLOW FAIL INCRBY u8 0 100 GET u8 0"), Resp::Integer(200));
    }

    #[test]
    fn bitfield_errors() {
        let e = engine();
        set(&e, "k", b"\xc8");
        run(&e, "RPUSH l a");
        assert_eq!(run(&e, "BITFIELD"), wrong_arity("bitfield"));
        assert_eq!(run(&e, "BITFIELD_RO"), wrong_arity("bitfield_ro"));
        for field in ["u0", "i0", "u64", "i65", "x8", "8", "u", "u08", "u+8", "U8", "I8", "u-1"] {
            for key in ["k", "l"] {
                assert_eq!(
                    run(&e, &format!("BITFIELD {key} GET {field} 0")),
                    Resp::error(BAD_FIELD_TYPE),
                    "{field}"
                );
            }
        }
        assert_eq!(
            raw(&e, &[b"BITFIELD", b"k", b"GET", b"u8 ", b"0"]),
            Resp::error(BAD_FIELD_TYPE)
        );
        assert_eq!(raw(&e, &[b"BITFIELD", b"k", b"get\0x", b"u8\0x", b"0"]), ints(&[200]));
        assert_eq!(raw(&e, &[b"BITFIELD", b"k", b"GET", b"u8", b"0\0x"]), Resp::error(BAD_OFFSET));
        for offset in [
            "-1", "abc", "#-1", "#abc", "#", "##1", "1#", "4294967296", "#536870912",
            "9223372036854775807", "#9223372036854775807", "#1152921504606846976",
            "#2305843009213693953",
        ] {
            assert_eq!(
                run(&e, &format!("BITFIELD k GET u8 {offset}")),
                Resp::error(BAD_OFFSET),
                "{offset}"
            );
            assert_eq!(
                run(&e, &format!("BITFIELD k SET u8 {offset} 1")),
                Resp::error(BAD_OFFSET),
                "{offset}"
            );
        }
        // The last offsets that are allowed, far past the end of the string.
        for field in ["u8 4294967289", "u1 4294967295", "i64 4294967233", "u8 #536870911"] {
            assert_eq!(run(&e, &format!("BITFIELD k GET {field}")), ints(&[0]), "{field}");
        }
        for rest in [
            "GET", "GET u8", "GET u8 0 GET", "SET u8 0", "INCRBY u8 0", "OVERFLOW", "BOGUS",
            "GET u8 0 BOGUS", "SET u8 0 7 BOGUS",
        ] {
            assert_eq!(run(&e, &format!("BITFIELD k {rest}")), Resp::error(SYNTAX), "{rest}");
            assert_eq!(run(&e, &format!("BITFIELD_RO l {rest}")), Resp::error(SYNTAX), "{rest}");
        }
        for rest in [
            "SET u8 0 abc", "SET u8 0 1.5", "SET u8 0 9223372036854775808", "INCRBY u8 0 abc",
        ] {
            assert_eq!(run(&e, &format!("BITFIELD k {rest}")), Resp::error(NOT_INTEGER), "{rest}");
            assert_eq!(
                run(&e, &format!("BITFIELD_RO k {rest}")),
                Resp::error(NOT_INTEGER),
                "{rest}"
            );
        }
        let bad_overflow = Resp::error("ERR Invalid OVERFLOW type specified");
        assert_eq!(run(&e, "BITFIELD k OVERFLOW BOGUS"), bad_overflow);
        assert_eq!(run(&e, "BITFIELD_RO k GET u8 0 OVERFLOW BOGUS"), bad_overflow);
        assert_eq!(run(&e, "BITFIELD k OVERFLOW sat OVERFLOW fail"), ints(&[]));
        // Nothing runs unless everything parses.
        for rest in ["SET u8 0 9 GET u8 abc", "SET u8 0 9 OVERFLOW BOGUS", "SET u8 0 9 BOGUS"] {
            assert!(matches!(run(&e, &format!("BITFIELD k {rest}")), Resp::Error(_)), "{rest}");
        }
        assert_eq!(get(&e, "k"), b"\xc8");
        // BITFIELD_RO refuses writes once they have parsed, before the type.
        let read_only = Resp::error("ERR BITFIELD_RO only supports the GET subcommand");
        for rest in ["SET u8 0 1", "INCRBY u8 0 1", "GET u8 0 SET u8 0 1"] {
            assert_eq!(run(&e, &format!("BITFIELD_RO k {rest}")), read_only, "{rest}");
            assert_eq!(run(&e, &format!("BITFIELD_RO l {rest}")), read_only, "{rest}");
        }
        assert_eq!(get(&e, "k"), b"\xc8");
        // The type is checked last.
        for line in [
            "BITFIELD l", "BITFIELD l GET u8 0", "BITFIELD l SET u8 0 1", "BITFIELD_RO l",
            "BITFIELD_RO l GET u8 0",
        ] {
            assert!(is_error(&run(&e, line), WRONG_TYPE), "{line}");
        }
    }

    #[test]
    fn fields_round_trip_at_every_offset() {
        for bits in [1u32, 2, 7, 8, 9, 31, 32, 33, 63, 64] {
            for offset in 0..24u64 {
                let mut bytes = [0xA5u8; 12];
                let value = 0x9E37_79B9_7F4A_7C15u64 & low_bits(bits);
                write_field(&mut bytes, offset, bits, value);
                assert_eq!(read_field(&bytes, offset, bits), value, "{bits} bits at {offset}");
                // The bits around the field are untouched.
                let field = offset..offset + u64::from(bits);
                for bit in (0..96u64).filter(|bit| !field.contains(bit)) {
                    assert_eq!(
                        read_field(&bytes, bit, 1),
                        read_field(&[0xA5; 12], bit, 1),
                        "bit {bit}"
                    );
                }
            }
        }
        assert_eq!(sign_extend(0b101, 3), -3);
        assert_eq!(sign_extend(0b011, 3), 3);
        assert_eq!(sign_extend(u64::MAX, 64), -1);
    }

    #[test]
    fn bitrangeintarray() {
        let e = engine();
        set(&e, "r", b"\xf0\x0f\xaa");
        let all = [0, 1, 2, 3, 12, 13, 14, 15, 16, 18, 20, 22];
        let clear = [4, 5, 6, 7, 8, 9, 10, 11, 17, 19, 21, 23];
        let cases: [(&str, &[i64]); 43] = [
            ("0 -1", &all), ("0 0", &all[..4]), ("1 1", &all[4..8]), ("1 2", &all[4..]),
            ("-1 -1", &all[8..]), ("0 -1 BYTE", &all), ("0 -1 BIT", &all),
            ("2 13 BIT", &[2, 3, 12, 13]), ("-4 -1 BIT", &[20, 22]), ("0 -1 ZEROS", &clear),
            ("0 0 ZEROS", &clear[..4]), ("2 13 BIT ZEROS", &clear[..8]), ("2 5 ZEROS", &clear[8..]),
            ("0 100 ZEROS", &clear), ("20 30 BIT ZEROS", &[21, 23]), ("24 30 BIT ZEROS", &[]),
            // LIMIT is exact in bits; in bytes the last byte is finished.
            ("0 -1 LIMIT 0", &[]), ("0 -1 LIMIT 1", &all[..4]), ("0 -1 LIMIT 4", &all[..4]),
            ("0 -1 LIMIT 5", &all[..8]), ("1 1 LIMIT 2", &all[4..8]),
            ("0 1 ZEROS LIMIT 5", &clear[..8]), ("0 -1 BIT LIMIT 0", &[]),
            ("0 -1 BIT LIMIT 1", &[0]), ("0 -1 BIT LIMIT 5", &all[..5]),
            ("3 20 BIT LIMIT 2", &[3, 12]), ("3 20 BIT ZEROS LIMIT 5", &clear[..5]),
            ("0 -1 LIMIT 9223372036854775807", &all),
            // Options in any order; the last unit and the last count win.
            ("0 -1 LIMIT 2 ZEROS", &clear[..4]), ("0 -1 limit 2 bit", &[0, 1]),
            ("2 13 BIT BYTE", &all[8..]), ("2 13 BYTE BIT", &[2, 3, 12, 13]),
            ("0 -1 BIT LIMIT 1 LIMIT 2", &[0, 1]), ("0 -1 ZEROS ZEROS", &clear),
            // Ranges, as BITCOUNT reads them.
            ("3 2", &[]), ("100 200", &[]), ("-100 -50", &all[..4]), ("-100 -200", &[]),
            ("-1 0", &[]), ("-2 -3 BIT", &[]), ("5 4 BIT", &[]),
            ("-9223372036854775808 9223372036854775807 BIT", &all),
            ("9223372036854775807 9223372036854775807 BIT", &[]),
        ];
        for (range, offsets) in cases {
            assert_eq!(run(&e, &format!("BITRANGEINTARRAY r {range}")), ints(offsets), "{range}");
        }
        // A missing key has no bits at all, not even clear ones.
        assert_eq!(run(&e, "BITRANGEINTARRAY missing 0 10 ZEROS"), ints(&[]));
        assert_eq!(run(&e, "BITRANGEINTARRAY missing 0 -1"), ints(&[]));
        // Runs of empty words are skipped, in both senses.
        let mut far = vec![0u8; 100];
        far[77] = 0x04;
        far[99] = 0x81;
        set(&e, "far", &far);
        assert_eq!(run(&e, "BITRANGEINTARRAY far 0 -1"), ints(&[621, 792, 799]));
        assert_eq!(run(&e, "BITRANGEINTARRAY far 1 -2 BIT"), ints(&[621, 792]));
        assert_eq!(run(&e, "BITRANGEINTARRAY far 0 -1 LIMIT 2"), ints(&[621, 792, 799]));
        assert_eq!(
            run(&e, "BITRANGEINTARRAY far 0 5 ZEROS LIMIT 9"),
            ints(&(0..16).collect::<Vec<_>>())
        );
        let inverse: Vec<u8> = far.iter().map(|byte| !byte).collect();
        set(&e, "far", &inverse);
        assert_eq!(run(&e, "BITRANGEINTARRAY far 0 -1 ZEROS"), ints(&[621, 792, 799]));
        assert_eq!(run(&e, "BITRANGEINTARRAY far 3 798 BIT ZEROS LIMIT 5"), ints(&[621, 792]));
    }

    #[test]
    fn bitrangeintarray_errors() {
        let e = engine();
        run(&e, "SET s foobar");
        run(&e, "RPUSH l a");
        for line in ["BITRANGEINTARRAY", "BITRANGEINTARRAY s", "BITRANGEINTARRAY s 0"] {
            assert_eq!(run(&e, line), wrong_arity("bitrangeintarray"), "{line}");
        }
        for key in ["s", "l", "missing"] {
            for rest in [
                "abc -1", "0 abc", "abc abc BOGUS", "0 -1 LIMIT abc", "0 -1 LIMIT abc BOGUS",
                "0 -1 LIMIT 9223372036854775808",
            ] {
                assert_eq!(
                    run(&e, &format!("BITRANGEINTARRAY {key} {rest}")),
                    Resp::error(NOT_INTEGER),
                    "{key} {rest}"
                );
            }
            for rest in ["0 -1 BOGUS", "0 -1 LIMIT", "0 -1 BOGUS LIMIT abc", "0 -1 BIT 5"] {
                assert_eq!(
                    run(&e, &format!("BITRANGEINTARRAY {key} {rest}")),
                    Resp::error(SYNTAX),
                    "{key} {rest}"
                );
            }
            for rest in [
                "0 -1 LIMIT -1", "0 -1 LIMIT -1 BOGUS", "0 -1 LIMIT 2 LIMIT -1",
                "0 -1 LIMIT -1 LIMIT abc",
            ] {
                assert_eq!(
                    run(&e, &format!("BITRANGEINTARRAY {key} {rest}")),
                    Resp::error("ERR LIMIT can't be negative"),
                    "{key} {rest}"
                );
            }
        }
        assert!(is_error(&run(&e, "BITRANGEINTARRAY l 0 -1"), WRONG_TYPE));
    }
}
