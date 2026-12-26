//! HyperLogLog commands: PFADD, PFCOUNT, PFMERGE, PFDEBUG, PFSELFTEST.
//!
//! A HyperLogLog is an ordinary string, as in Redis, holding Redis's own
//! representation byte for byte, so `GET`, `SET` of a value read earlier,
//! `STRLEN`, `APPEND` and persistence all see what Redis would show:
//!
//! ```text
//! "HYLL" | encoding | 3 unused bytes | cached cardinality, 8 bytes LE | registers
//! ```
//!
//! * **Dense** (encoding 0): 16384 registers of 6 bits, packed from the low
//!   bit of each byte, 12288 bytes.
//! * **Sparse** (encoding 1): a run-length code. `00xxxxxx` is 1 to 64 zero
//!   registers (ZERO), `01xxxxxx yyyyyyyy` 1 to 16384 of them (XZERO), and
//!   `1vvvvvxx` 1 to 4 registers holding 1 to 32 (VAL).
//!
//! The top bit of the last cardinality byte says the cached cardinality is
//! stale. Every function here is a port of `hyperloglog.c` of Redis 8.12.2,
//! including where a sparse value is split, merged and promoted to dense
//! (past [`SPARSE_MAX_BYTES`], or when a register passes 32), because those
//! decide the bytes a client reads back.
//!
//! `SET` can plant any bytes under a key, so nothing here trusts the string:
//! every index is checked. Redis reads one byte past the end of a truncated
//! XZERO (the string's terminating NUL); [`op_at`] reads that byte as 0 too.
//!
//! # What is logged
//!
//! `PFADD` and `PFMERGE` are logged as themselves, and only when they changed
//! a byte. `PFCOUNT` of one key whose cached cardinality was stale rewrites
//! the cache, as in Redis; that changes the string, so it is logged, as
//! itself (replay recomputes the same count from the same registers). A
//! `PFCOUNT` that found the cache valid, or was given several keys, writes
//! nothing. `PFDEBUG GETREG`/`TODENSE` are logged when they converted the
//! value to dense.

use crate::engine::{c_str, error_from_bytes, wrong_arity, Reply, WRONG_TYPE};
use crate::resp::Resp;
use crate::store::Store;
use crate::value::{Value, ValueRef};
use bytes::{Bytes, BytesMut};
use std::sync::atomic::{AtomicBool, Ordering};

const NOT_HLL: &str = "WRONGTYPE Key is not a valid HyperLogLog string value.";
const CORRUPT: &str = "INVALIDOBJ Corrupted HLL object detected";

/// Bytes before the registers.
const HDR: usize = 16;
/// Bits of the hash that pick the register.
const P: u32 = 14;
/// Bits of the hash left to count zeros in.
const Q: u32 = 64 - P;
const REGISTERS: usize = 1 << P;
const DENSE_SIZE: usize = HDR + REGISTERS * 6 / 8;
/// Offset of the encoding byte, and its two values.
const ENCODING: usize = 4;
const DENSE: u8 = 0;
const SPARSE: u8 = 1;
/// Offset of the cached cardinality. The top bit of its last byte marks it
/// stale.
const CARD: usize = 8;
const CARD_STALE: usize = 15;
/// A sparse value that would grow past this many bytes becomes dense: Redis's
/// `hll-sparse-max-bytes`, at its default.
const SPARSE_MAX_BYTES: usize = 3000;
const VAL_MAX_VALUE: u8 = 32;
const VAL_MAX_LEN: usize = 4;
const ZERO_MAX_LEN: usize = 64;
/// 0.5 / ln(2), with the digits Redis writes.
#[allow(clippy::excessive_precision)]
const ALPHA_INF: f64 = 0.721347520444481703680;

/// What `PFDEBUG SIMD` reports. Redis switches its vectorised merge with it;
/// here it only remembers the last setting.
static SIMD: AtomicBool = AtomicBool::new(true);

/// Run `name` (already upper-cased) if it is one of this module's commands;
/// return `None` if it is not.
pub(crate) fn dispatch(store: &Store, name: &[u8], args: &[Bytes], now: u64) -> Option<Reply> {
    Some(match name {
        b"PFADD" => pfadd(store, args, now),
        b"PFCOUNT" => pfcount(store, args, now),
        b"PFMERGE" => pfmerge(store, args, now),
        b"PFDEBUG" => pfdebug(store, args, now),
        b"PFSELFTEST" => pfselftest(args),
        _ => return None,
    })
}

/// `a * b + c` as a Redis built for this CPU computes it where the three
/// meet in one C expression. Compilers contract that into one fused
/// multiply-add (a single rounding) on AArch64, where the instruction is
/// always there, and not on x86-64, where the baseline has none. The two
/// differ in the last bit about one time in three, which is enough to change
/// the digits `GEOPOS` prints, so Redis itself answers differently on the two
/// architectures; this follows the one it is built for.
#[inline]
pub(crate) fn contracted(a: f64, b: f64, c: f64) -> f64 {
    if cfg!(target_arch = "aarch64") {
        a.mul_add(b, c)
    } else {
        a * b + c
    }
}

// ---------------------------------------------------------------------------
// Hashing
// ---------------------------------------------------------------------------

/// MurmurHash2, 64-bit version, as Redis computes it (little-endian on every
/// machine).
fn murmur64a(data: &[u8], seed: u64) -> u64 {
    const M: u64 = 0xc6a4_a793_5bd1_e995;
    const R: u32 = 47;
    let mut h = seed ^ (data.len() as u64).wrapping_mul(M);
    let mut chunks = data.chunks_exact(8);
    for chunk in &mut chunks {
        let mut k = u64::from_le_bytes([
            chunk[0], chunk[1], chunk[2], chunk[3], chunk[4], chunk[5], chunk[6], chunk[7],
        ]);
        k = k.wrapping_mul(M);
        k ^= k >> R;
        k = k.wrapping_mul(M);
        h ^= k;
        h = h.wrapping_mul(M);
    }
    let tail = chunks.remainder();
    if !tail.is_empty() {
        for (at, &byte) in tail.iter().enumerate() {
            h ^= u64::from(byte) << (8 * at);
        }
        h = h.wrapping_mul(M);
    }
    h ^= h >> R;
    h = h.wrapping_mul(M);
    h ^= h >> R;
    h
}

/// The register an element belongs to, and the value it proposes for it: one
/// more than the number of zero bits before the first 1 in the rest of its
/// hash (1 to `Q + 1`).
fn pat_len(element: &[u8]) -> (usize, u8) {
    let hash = murmur64a(element, 0xadc8_3b19);
    let index = (hash & (REGISTERS as u64 - 1)) as usize;
    let rest = (hash >> P) | (1 << Q);
    (index, rest.trailing_zeros() as u8 + 1)
}

// ---------------------------------------------------------------------------
// The header
// ---------------------------------------------------------------------------

/// Whether a string is a HyperLogLog as far as Redis checks before running a
/// command on it: the header, a known encoding, and for dense the exact
/// size. A sparse body is only checked as it is read.
fn is_hll(value: &[u8]) -> bool {
    value.len() >= HDR
        && &value[..4] == b"HYLL"
        && value[ENCODING] <= SPARSE
        && (value[ENCODING] != DENSE || value.len() == DENSE_SIZE)
}

fn is_dense(hll: &[u8]) -> bool {
    hll[ENCODING] == DENSE
}

fn cache_valid(hll: &[u8]) -> bool {
    hll[CARD_STALE] & 0x80 == 0
}

/// Mark the cached cardinality stale. Returns whether it was valid.
fn invalidate(hll: &mut [u8]) -> bool {
    let was_valid = cache_valid(hll);
    hll[CARD_STALE] |= 0x80;
    was_valid
}

/// An empty HyperLogLog: sparse, one XZERO covering every register.
fn new_sparse() -> BytesMut {
    let mut hll = BytesMut::with_capacity(HDR + 2 + 30);
    hll.extend_from_slice(b"HYLL");
    hll.extend_from_slice(&[SPARSE, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0]);
    let mut xzero = [0u8; 2];
    let written = put_zeros(&mut xzero, REGISTERS);
    debug_assert_eq!(written, 2);
    hll.extend_from_slice(&xzero);
    hll
}

/// Take a stored string out for changing. The buffer is reused when the store
/// holds its only handle; a value a reply still holds is copied instead.
fn into_mut(current: &mut Bytes) -> BytesMut {
    match std::mem::take(current).try_into_mut() {
        Ok(buffer) => buffer,
        Err(shared) => {
            let mut copy = BytesMut::with_capacity(shared.len() + 32);
            copy.extend_from_slice(&shared);
            copy
        }
    }
}

// ---------------------------------------------------------------------------
// Dense registers
// ---------------------------------------------------------------------------

/// Register `index` of the packed 6-bit `registers`.
fn dense_get(registers: &[u8], index: usize) -> u8 {
    let byte = index * 6 / 8;
    let shift = (index * 6 % 8) as u32;
    let low = u32::from(registers[byte]);
    // The last register ends exactly at the last byte.
    let high = registers.get(byte + 1).map_or(0, |&b| u32::from(b));
    (((low >> shift) | (high << (8 - shift))) & 63) as u8
}

fn dense_put(registers: &mut [u8], index: usize, value: u8) {
    let byte = index * 6 / 8;
    let shift = (index * 6 % 8) as u32;
    let value = u32::from(value);
    registers[byte] &= !(63u32 << shift) as u8;
    registers[byte] |= (value << shift) as u8;
    if let Some(high) = registers.get_mut(byte + 1) {
        *high &= !(63u32 >> (8 - shift)) as u8;
        *high |= (value >> (8 - shift)) as u8;
    }
}

/// Raise register `index` to `count`. Returns whether it rose.
fn dense_set(registers: &mut [u8], index: usize, count: u8) -> bool {
    if count > dense_get(registers, index) {
        dense_put(registers, index, count);
        true
    } else {
        false
    }
}

// ---------------------------------------------------------------------------
// Sparse opcodes
// ---------------------------------------------------------------------------

#[derive(Clone, Copy, PartialEq, Debug)]
enum Op {
    /// A run of zero registers, in one byte.
    Zero(usize),
    /// A run of zero registers, in two bytes.
    XZero(usize),
    /// `(value, run)`: a run of registers holding `value`.
    Val(u8, usize),
}

impl Op {
    /// Registers the opcode covers.
    fn run(self) -> usize {
        match self {
            Op::Zero(run) | Op::XZero(run) | Op::Val(_, run) => run,
        }
    }

    /// The value those registers hold.
    fn value(self) -> u8 {
        match self {
            Op::Val(value, _) => value,
            _ => 0,
        }
    }

    /// Bytes the opcode takes.
    fn size(self) -> usize {
        match self {
            Op::XZero(_) => 2,
            _ => 1,
        }
    }
}

/// The opcode at `at`, which must be inside `bytes`. An XZERO cut off by the
/// end of the string reads its missing byte as 0, the terminator Redis finds
/// there.
fn op_at(bytes: &[u8], at: usize) -> Op {
    let byte = bytes[at];
    match byte & 0xc0 {
        0x00 => Op::Zero(usize::from(byte & 0x3f) + 1),
        0x40 => {
            let low = bytes.get(at + 1).copied().unwrap_or(0);
            Op::XZero(((usize::from(byte & 0x3f) << 8) | usize::from(low)) + 1)
        }
        _ => Op::Val(((byte >> 2) & 0x1f) + 1, usize::from(byte & 0x3) + 1),
    }
}

fn val_op(value: u8, run: usize) -> u8 {
    ((value - 1) << 2) | (run as u8 - 1) | 0x80
}

/// Write a run of `run` zero registers at the start of `out`, as ZERO if it
/// fits and XZERO otherwise. Returns the bytes written.
fn put_zeros(out: &mut [u8], run: usize) -> usize {
    if run > ZERO_MAX_LEN {
        let encoded = run - 1;
        out[0] = (encoded >> 8) as u8 | 0x40;
        out[1] = (encoded & 0xff) as u8;
        2
    } else {
        out[0] = run as u8 - 1;
        1
    }
}

/// Call `visit(value, first register, run)` for every opcode of a sparse
/// value, in order. Returns false if the opcodes do not cover the registers
/// exactly; `visit` is never given a run that passes the last register.
fn walk_sparse(hll: &[u8], mut visit: impl FnMut(u8, usize, usize)) -> bool {
    let mut index = 0;
    let mut at = HDR;
    while at < hll.len() {
        let op = op_at(hll, at);
        if index + op.run() > REGISTERS {
            return false;
        }
        visit(op.value(), index, op.run());
        index += op.run();
        at += op.size();
    }
    index == REGISTERS
}

/// The dense form of a sparse value (same magic and cached cardinality), or
/// `None` if the sparse value is corrupt.
fn sparse_to_dense(sparse: &[u8]) -> Option<BytesMut> {
    let mut dense = BytesMut::zeroed(DENSE_SIZE);
    dense[..HDR].copy_from_slice(&sparse[..HDR]);
    dense[ENCODING] = DENSE;
    let registers = &mut dense[HDR..];
    let valid = walk_sparse(sparse, |value, first, run| {
        if value != 0 {
            for index in first..first + run {
                dense_put(registers, index, value);
            }
        }
    });
    valid.then_some(dense)
}

/// What setting one register did.
#[derive(Clone, Copy, PartialEq, Debug)]
enum Set {
    /// The register already held at least that much.
    Unchanged,
    Updated,
    /// The sparse value does not cover the register, or cannot be made dense.
    /// Nothing was changed.
    Corrupt,
}

/// Where register `index` lives in a sparse value: the offset of its opcode,
/// the first register that opcode covers, and the offset of the opcode
/// before it. `None` if no opcode covers the register.
fn sparse_locate(hll: &[u8], index: usize) -> Option<(usize, usize, Option<usize>)> {
    let end = hll.len();
    let mut at = HDR;
    let mut first = 0;
    let mut previous = None;
    while at < end {
        let op = op_at(hll, at);
        if index < first + op.run() {
            return Some((at, first, previous));
        }
        previous = Some(at);
        at += op.size();
        first += op.run();
    }
    None
}

/// Raise register `index` of a sparse value to `count` (`hllSparseSet`). The
/// opcode covering the register is rewritten in place, split into up to
/// three if it covers others too, then merged with equal neighbours. A value
/// that needs more than [`VAL_MAX_VALUE`] in a register, or would grow past
/// [`SPARSE_MAX_BYTES`], is replaced by its dense form.
fn sparse_set(hll: &mut BytesMut, index: usize, count: u8) -> Set {
    if count > VAL_MAX_VALUE {
        return promote(hll, index, count);
    }
    let Some((at, first, previous)) = sparse_locate(hll, index) else {
        return Set::Corrupt;
    };
    let end = hll.len();
    let op = op_at(hll, at);
    // The opcode after this one, if any.
    let next = Some(at + op.size()).filter(|&next| next < end);

    let in_place = match op {
        Op::Val(old, _) if old >= count => return Set::Unchanged,
        Op::Val(_, 1) | Op::Zero(1) => true,
        _ => false,
    };
    if in_place {
        hll[at] = val_op(count, 1);
    } else {
        // Split the opcode around the register: at most XZERO, VAL, XZERO.
        let mut sequence = [0u8; 5];
        let mut length = 0;
        let last = first + op.run() - 1;
        match op {
            Op::Zero(_) | Op::XZero(_) => {
                if index != first {
                    length += put_zeros(&mut sequence[length..], index - first);
                }
                sequence[length] = val_op(count, 1);
                length += 1;
                if index != last {
                    length += put_zeros(&mut sequence[length..], last - index);
                }
            }
            Op::Val(current, _) => {
                if index != first {
                    sequence[length] = val_op(current, index - first);
                    length += 1;
                }
                sequence[length] = val_op(count, 1);
                length += 1;
                if index != last {
                    sequence[length] = val_op(current, last - index);
                    length += 1;
                }
            }
        }
        let old_length = op.size();
        if length > old_length && end + (length - old_length) > SPARSE_MAX_BYTES {
            return promote(hll, index, count);
        }
        // Put the sequence where the opcode was, moving what follows.
        let new_end = end + length - old_length;
        match next {
            Some(next) if length > old_length => {
                hll.resize(new_end, 0);
                hll.copy_within(next..end, next + (length - old_length));
            }
            Some(next) => {
                hll.copy_within(next..end, next - (old_length - length));
                hll.truncate(new_end);
            }
            None => hll.resize(new_end, 0),
        }
        // An XZERO that was cut off by the end of the string leaves room
        // for one byte less than the sequence, as in Redis.
        let fits = length.min(new_end - at);
        hll[at..at + fits].copy_from_slice(&sequence[..fits]);
    }

    // Merge equal VAL opcodes next to each other, looking at up to five
    // opcodes from the one before the change.
    let mut end = hll.len();
    let mut at = previous.unwrap_or(HDR);
    let mut scans = 5;
    while at < end && scans > 0 {
        scans -= 1;
        match op_at(hll, at) {
            Op::XZero(_) => at += 2,
            Op::Zero(_) => at += 1,
            Op::Val(value, run) => {
                if at + 1 < end {
                    if let Op::Val(next_value, next_run) = op_at(hll, at + 1) {
                        if value == next_value && run + next_run <= VAL_MAX_LEN {
                            hll[at + 1] = val_op(value, run + next_run);
                            hll.copy_within(at + 1..end, at);
                            end -= 1;
                            hll.truncate(end);
                            // Look at the merged opcode again: it may merge
                            // with the next one too.
                            continue;
                        }
                    }
                }
                at += 1;
            }
        }
    }
    invalidate(hll);
    Set::Updated
}

/// Replace a sparse value by its dense form and set the register there.
fn promote(hll: &mut BytesMut, index: usize, count: u8) -> Set {
    let Some(dense) = sparse_to_dense(hll) else {
        return Set::Corrupt;
    };
    *hll = dense;
    // The register is below `count`, or the value would not be promoted.
    dense_set(&mut hll[HDR..], index, count);
    Set::Updated
}

/// Raise register `index` to `count` in either encoding.
fn set_register(hll: &mut BytesMut, index: usize, count: u8) -> Set {
    if is_dense(hll) {
        if dense_set(&mut hll[HDR..], index, count) {
            Set::Updated
        } else {
            Set::Unchanged
        }
    } else {
        sparse_set(hll, index, count)
    }
}

/// Whether raising register `index` to `count` would certainly change
/// nothing, read without touching the value.
fn is_noop(hll: &[u8], index: usize, count: u8) -> bool {
    if is_dense(hll) {
        return dense_get(&hll[HDR..], index) >= count;
    }
    match sparse_locate(hll, index) {
        Some((at, _, _)) => op_at(hll, at).value() >= count,
        None => false,
    }
}

// ---------------------------------------------------------------------------
// Counting
// ---------------------------------------------------------------------------

/// How many registers hold each value, or `None` for a corrupt sparse value.
fn histogram(hll: &[u8]) -> Option<[u32; 64]> {
    let mut histogram = [0u32; 64];
    if is_dense(hll) {
        // Three bytes hold four registers.
        for group in hll[HDR..].chunks_exact(3) {
            let bits = u32::from(group[0]) | u32::from(group[1]) << 8 | u32::from(group[2]) << 16;
            histogram[(bits & 63) as usize] += 1;
            histogram[(bits >> 6 & 63) as usize] += 1;
            histogram[(bits >> 12 & 63) as usize] += 1;
            histogram[(bits >> 18 & 63) as usize] += 1;
        }
        return Some(histogram);
    }
    let valid = walk_sparse(hll, |value, _, run| histogram[usize::from(value)] += run as u32);
    valid.then_some(histogram)
}

/// The histogram of registers held one per byte.
fn raw_histogram(registers: &[u8; REGISTERS]) -> [u32; 64] {
    let mut histogram = [0u32; 64];
    for &register in registers {
        histogram[usize::from(register & 63)] += 1;
    }
    histogram
}

fn sigma(mut x: f64) -> f64 {
    if x == 1.0 {
        return f64::INFINITY;
    }
    let mut y = 1.0;
    let mut z = x;
    loop {
        x *= x;
        let before = z;
        z = contracted(x, y, z);
        y += y;
        if before == z {
            return z;
        }
    }
}

fn tau(mut x: f64) -> f64 {
    if x == 0.0 || x == 1.0 {
        return 0.0;
    }
    let mut y = 1.0;
    let mut z = 1.0 - x;
    loop {
        x = x.sqrt();
        let before = z;
        y *= 0.5;
        let gap = 1.0 - x;
        z = contracted(-(gap * gap), y, z);
        if before == z {
            return z / 3.0;
        }
    }
}

/// The cardinality estimate for a register histogram (Ertl's improved
/// estimator, as in `hllCount`).
fn estimate(histogram: &[u32; 64]) -> u64 {
    let m = REGISTERS as f64;
    let mut z = m * tau((m - f64::from(histogram[Q as usize + 1])) / m);
    for count in histogram[1..=Q as usize].iter().rev() {
        z += f64::from(*count);
        z *= 0.5;
    }
    // Redis's compiler does not fuse this product with the sum.
    z += m * sigma(f64::from(histogram[0]) / m);
    (ALPHA_INF * m * m / z).round() as u64
}

/// The estimated cardinality of a value, or `None` if it is corrupt.
fn count(hll: &[u8]) -> Option<u64> {
    histogram(hll).map(|histogram| estimate(&histogram))
}

/// Raise each of `max` to the matching register of `hll`. False if `hll` is
/// a corrupt sparse value.
fn merge_into(max: &mut [u8; REGISTERS], hll: &[u8]) -> bool {
    if is_dense(hll) {
        let registers = &hll[HDR..];
        for (index, slot) in max.iter_mut().enumerate() {
            *slot = (*slot).max(dense_get(registers, index));
        }
        return true;
    }
    walk_sparse(hll, |value, first, run| {
        if value != 0 {
            for slot in &mut max[first..first + run] {
                *slot = (*slot).max(value);
            }
        }
    })
}

/// The HyperLogLog under `key`, checked as Redis checks it: `Ok(None)` if the
/// key is missing.
fn check<'a>(value: Option<ValueRef<'a>>) -> Result<Option<&'a [u8]>, Resp> {
    match value {
        None => Ok(None),
        Some(ValueRef::String(bytes)) if is_hll(bytes) => Ok(Some(bytes)),
        Some(ValueRef::String(_)) => Err(Resp::error(NOT_HLL)),
        Some(_) => Err(Resp::error(WRONG_TYPE)),
    }
}

// ---------------------------------------------------------------------------
// Commands
// ---------------------------------------------------------------------------

/// `PFADD key [element ...]`: 1 if a register changed or the key was
/// created, 0 otherwise.
fn pfadd(store: &Store, args: &[Bytes], now: u64) -> Reply {
    let [key, elements @ ..] = args else {
        return Err(wrong_arity("pfadd"));
    };
    let mut shard = store.lock(key);
    let Some(hll) = check(shard.get(key, now))? else {
        let mut hll = new_sparse();
        for element in elements {
            let (index, count) = pat_len(element);
            set_register(&mut hll, index, count);
        }
        invalidate(&mut hll);
        shard.set(key, Value::String(hll.freeze()), None);
        return Ok(Resp::Integer(1));
    };
    // Elements that change nothing are settled by reading; the value is
    // taken out for writing only from the first one that may change it, so
    // an add that changes nothing costs no copy and is not logged.
    let Some(start) = elements.iter().position(|element| {
        let (index, count) = pat_len(element);
        !is_noop(hll, index, count)
    }) else {
        return Ok(Resp::Integer(0));
    };
    let Some(Value::String(current)) = shard.get_mut(key, now) else {
        return Err(Resp::error(WRONG_TYPE));
    };
    let mut hll = into_mut(current);
    let mut updated = false;
    let mut failed = None;
    for (offset, element) in elements[start..].iter().enumerate() {
        let (index, count) = pat_len(element);
        match set_register(&mut hll, index, count) {
            Set::Updated => updated = true,
            Set::Unchanged => {}
            Set::Corrupt => {
                failed = Some(start + offset);
                break;
            }
        }
    }
    if updated && failed.is_none() {
        invalidate(&mut hll);
    }
    *current = hll.freeze();
    if updated {
        shard.mark_changed();
    }
    let Some(failed) = failed else {
        return Ok(Resp::Integer(i64::from(updated)));
    };
    // Redis keeps what the elements before the corrupt spot changed. Log
    // just those, since replaying the whole command would fail.
    if updated && crate::journal::recording() {
        let mut record = Vec::with_capacity(failed + 2);
        record.push(Bytes::from_static(b"PFADD"));
        record.push(key.clone());
        record.extend_from_slice(&elements[..failed]);
        crate::journal::set_effect(vec![record]);
    }
    Err(Resp::error(CORRUPT))
}

/// `PFCOUNT key [key ...]`: the estimated cardinality of one HyperLogLog, or
/// of the union of several.
fn pfcount(store: &Store, args: &[Bytes], now: u64) -> Reply {
    let [key, more @ ..] = args else {
        return Err(wrong_arity("pfcount"));
    };
    if !more.is_empty() {
        let mut locked = store.lock_many(args);
        let mut max = [0u8; REGISTERS];
        for key in args {
            let Some(hll) = check(locked.shard(key).get(key, now))? else {
                continue;
            };
            if !merge_into(&mut max, hll) {
                return Err(Resp::error(CORRUPT));
            }
        }
        return Ok(Resp::Integer(estimate(&raw_histogram(&max)) as i64));
    }
    let mut shard = store.lock(key);
    let Some(hll) = check(shard.get(key, now))? else {
        return Ok(Resp::Integer(0));
    };
    if cache_valid(hll) {
        let mut cached = [0u8; 8];
        cached.copy_from_slice(&hll[CARD..CARD + 8]);
        return Ok(Resp::Integer(u64::from_le_bytes(cached) as i64));
    }
    let card = count(hll).ok_or_else(|| Resp::error(CORRUPT))?;
    // Cache the count in the header, as Redis does: the string changes.
    let Some(Value::String(current)) = shard.get_mut(key, now) else {
        return Err(Resp::error(WRONG_TYPE));
    };
    let mut hll = into_mut(current);
    hll[CARD..CARD + 8].copy_from_slice(&card.to_le_bytes());
    *current = hll.freeze();
    shard.mark_changed();
    Ok(Resp::Integer(card as i64))
}

/// `PFMERGE destkey [sourcekey ...]`: raise every register of the
/// destination to the highest among itself and the sources.
fn pfmerge(store: &Store, args: &[Bytes], now: u64) -> Reply {
    let [dst, ..] = args else {
        return Err(wrong_arity("pfmerge"));
    };
    let mut locked = store.lock_many(args);
    let mut max = [0u8; REGISTERS];
    let mut use_dense = false;
    // The destination is the first of the values merged.
    for key in args {
        let Some(hll) = check(locked.shard(key).get(key, now))? else {
            continue;
        };
        use_dense |= is_dense(hll);
        if !merge_into(&mut max, hll) {
            return Err(Resp::error(CORRUPT));
        }
    }
    let shard = locked.shard(dst);
    let (mut hll, created) = match shard.get_mut(dst, now) {
        Some(Value::String(current)) => (into_mut(current), false),
        Some(_) => return Err(Resp::error(WRONG_TYPE)),
        None => (new_sparse(), true),
    };
    let mut changed = created;
    // A dense source makes the result dense. Every value passed the merge
    // above, so the conversion cannot fail.
    if use_dense && !is_dense(&hll) {
        if let Some(dense) = sparse_to_dense(&hll) {
            hll = dense;
            changed = true;
        }
    }
    for (index, &value) in max.iter().enumerate() {
        if value != 0 {
            changed |= set_register(&mut hll, index, value) == Set::Updated;
        }
    }
    changed |= invalidate(&mut hll);
    let merged = hll.freeze();
    if created {
        shard.set(dst, Value::String(merged), None);
    } else {
        // Written back through the borrowed value, so the key keeps its
        // expiry.
        if let Some(Value::String(current)) = shard.get_mut(dst, now) {
            *current = merged;
        }
        if changed {
            shard.mark_changed();
        }
    }
    Ok(Resp::ok())
}

/// `PFDEBUG subcommand key`: `GETREG` (the registers, converting the value
/// to dense), `DECODE` (the opcodes of a sparse value), `ENCODING`,
/// `TODENSE`, and `SIMD ON|OFF`.
fn pfdebug(store: &Store, args: &[Bytes], now: u64) -> Reply {
    let [subcommand, key] = args else {
        return Err(wrong_arity("pfdebug"));
    };
    let name = c_str(subcommand).to_ascii_uppercase();
    if name == b"SIMD" {
        // Redis answers a bad argument with this error and then with the
        // state as well, two replies to one command; only the error is sent
        // here.
        match c_str(key).to_ascii_uppercase().as_slice() {
            b"ON" => SIMD.store(true, Ordering::Relaxed),
            b"OFF" => SIMD.store(false, Ordering::Relaxed),
            _ => return Err(Resp::error("ERR Argument must be ON or OFF")),
        }
        let enabled = SIMD.load(Ordering::Relaxed);
        return Ok(Resp::simple(if enabled { "enabled" } else { "disabled" }));
    }
    let mut shard = store.lock(key);
    let hll = match check(shard.get(key, now)) {
        Ok(Some(hll)) => hll,
        Ok(None) => return Err(Resp::error("ERR The specified key does not exist")),
        Err(error) => return Err(error),
    };
    match name.as_slice() {
        b"GETREG" | b"TODENSE" => {
            let converted = if is_dense(hll) {
                None
            } else {
                Some(sparse_to_dense(hll).ok_or_else(|| Resp::error(CORRUPT))?)
            };
            let reply = if name == b"GETREG" {
                let registers = &converted.as_deref().unwrap_or(hll)[HDR..];
                Resp::Array(
                    (0..REGISTERS)
                        .map(|index| Resp::Integer(i64::from(dense_get(registers, index))))
                        .collect(),
                )
            } else {
                Resp::Integer(i64::from(converted.is_some()))
            };
            // Both leave a sparse value dense, which changes the string.
            if let Some(dense) = converted {
                if let Some(Value::String(current)) = shard.get_mut(key, now) {
                    *current = dense.freeze();
                }
                shard.mark_changed();
            }
            Ok(reply)
        }
        b"DECODE" => {
            if is_dense(hll) {
                return Err(Resp::error("ERR HLL encoding is not sparse"));
            }
            let mut decoded = String::new();
            let mut at = HDR;
            while at < hll.len() {
                let op = op_at(hll, at);
                if !decoded.is_empty() {
                    decoded.push(' ');
                }
                match op {
                    Op::Zero(run) => decoded.push_str(&format!("z:{run}")),
                    Op::XZero(run) => decoded.push_str(&format!("Z:{run}")),
                    Op::Val(value, run) => decoded.push_str(&format!("v:{value},{run}")),
                }
                at += op.size();
            }
            Ok(Resp::bulk(decoded))
        }
        b"ENCODING" => Ok(Resp::simple(if is_dense(hll) { "dense" } else { "sparse" })),
        _ => {
            let mut message = b"ERR Unknown PFDEBUG subcommand '".to_vec();
            message.extend_from_slice(c_str(subcommand));
            message.push(b'\'');
            Err(error_from_bytes(&message))
        }
    }
}

/// `PFSELFTEST`: Redis's own check of the register packing and of the
/// estimate's error, run in full.
fn pfselftest(args: &[Bytes]) -> Reply {
    if !args.is_empty() {
        return Err(wrong_arity("pfselftest"));
    }
    match selftest(1000, 10_000_000) {
        Ok(()) => Ok(Resp::ok()),
        Err(failure) => Err(Resp::error(format!("ERR TESTFAILED {failure}"))),
    }
}

/// The two tests of `pfselftestCommand`: `cycles` rounds of writing random
/// values to every dense register and reading them back, then `elements`
/// distinct elements added to a dense and a sparse value, which must agree
/// with each other and stay within six standard errors of the truth at every
/// power of ten.
fn selftest(cycles: usize, elements: u64) -> Result<(), String> {
    use rand::RngExt;
    let mut rng = rand::rng();
    let mut dense = BytesMut::zeroed(DENSE_SIZE);
    dense[..4].copy_from_slice(b"HYLL");
    let mut expected = vec![0u8; REGISTERS];
    for _ in 0..cycles {
        for (index, slot) in expected.iter_mut().enumerate() {
            *slot = rng.random_range(0..64);
            dense_put(&mut dense[HDR..], index, *slot);
        }
        for (index, &value) in expected.iter().enumerate() {
            let found = dense_get(&dense[HDR..], index);
            if found != value {
                return Err(format!("Register {index} should be {value} but is {found}"));
            }
        }
    }

    dense[HDR..].fill(0);
    let mut sparse = new_sparse();
    let relative_error = 1.04 / (REGISTERS as f64).sqrt();
    let seed: u64 = rng.random();
    let mut checkpoint = 1u64;
    for j in 1..=elements {
        let element = (j ^ seed).to_le_bytes();
        let (index, count) = pat_len(&element);
        dense_set(&mut dense[HDR..], index, count);
        set_register(&mut sparse, index, count);
        if j != checkpoint {
            continue;
        }
        if j < SPARSE_MAX_BYTES as u64 / 2 && is_dense(&sparse) {
            return Err("sparse encoding not used".to_string());
        }
        let estimate = count_of(&dense);
        if estimate != count_of(&sparse) {
            return Err("dense/sparse disagree".to_string());
        }
        let error = (checkpoint as i64 - estimate as i64).unsigned_abs();
        // Ten elements collide often enough to be off by one.
        let allowed = if j == 10 { 1 } else { (relative_error * 6.0 * checkpoint as f64).ceil() as u64 };
        if error > allowed {
            return Err(format!("Too big error. card:{checkpoint} abserr:{error}"));
        }
        checkpoint *= 10;
    }
    Ok(())
}

/// The estimate for a value the self-test built, which is never corrupt.
fn count_of(hll: &[u8]) -> u64 {
    count(hll).unwrap_or(u64::MAX)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::commands::testutil::{bulk, engine, is_error, run, run_at, NOW};
    use crate::engine::Engine;

    /// The header of a sparse value whose cached cardinality is `card`.
    fn header(card: u8, stale: bool) -> Vec<u8> {
        let mut header = b"HYLL\x01\x00\x00\x00".to_vec();
        header.extend_from_slice(&[card, 0, 0, 0, 0, 0, 0, if stale { 0x80 } else { 0 }]);
        header
    }

    /// A sparse value: header, then `body`.
    fn sparse(card: u8, stale: bool, body: &[u8]) -> Vec<u8> {
        let mut value = header(card, stale);
        value.extend_from_slice(body);
        value
    }

    fn raw(e: &Engine, args: &[&[u8]]) -> Resp {
        let args: Vec<Bytes> = args.iter().map(|arg| Bytes::copy_from_slice(arg)).collect();
        e.execute_at(&args, NOW)
    }

    fn get(e: &Engine, key: &str) -> Vec<u8> {
        match run(e, &format!("GET {key}")) {
            Resp::Bulk(value) => value.to_vec(),
            other => panic!("GET {key}: {other:?}"),
        }
    }

    fn set(e: &Engine, key: &str, value: &[u8]) {
        assert_eq!(raw(e, &[b"SET", key.as_bytes(), value]), Resp::ok());
    }

    fn integer(reply: Resp) -> i64 {
        match reply {
            Resp::Integer(value) => value,
            other => panic!("expected an integer, got {other:?}"),
        }
    }

    /// Whether running `line` changes the store, as the journal judges it.
    fn changes(e: &Engine, key: &str, line: &str) -> bool {
        e.store().lock(key.as_bytes()).take_changed();
        run(e, line);
        e.store().lock(key.as_bytes()).take_changed()
    }

    fn not_hll(reply: &Resp) -> bool {
        *reply == Resp::error(NOT_HLL)
    }

    fn corrupt(reply: &Resp) -> bool {
        *reply == Resp::error(CORRUPT)
    }

    #[test]
    fn elements_hash_as_in_redis() {
        // Read from the reference with PFDEBUG DECODE after one PFADD each.
        assert_eq!(pat_len(b"a"), (12711, 2));
        assert_eq!(pat_len(b"b"), (15780, 1));
        assert_eq!(pat_len(b"c"), (8436, 1));
        assert_eq!(pat_len(b"foo"), (7348, 5));
        assert_eq!(pat_len(b"e53"), (16200, 3));
        // Found by search: elements whose value does not fit a sparse VAL.
        assert_eq!(pat_len(b"w2397708896"), (5970, 34));
        assert_eq!(pat_len(b"w7463308047"), (12345, 37));
        assert_ne!(pat_len(b"12345678"), pat_len(b"123456789"));
    }

    #[test]
    fn dense_registers_pack_six_bits() {
        let mut registers = vec![0u8; REGISTERS * 6 / 8];
        for index in 0..REGISTERS {
            dense_put(&mut registers, index, (index * 7 % 64) as u8);
        }
        for index in 0..REGISTERS {
            assert_eq!(dense_get(&registers, index), (index * 7 % 64) as u8, "{index}");
        }
        // Setting only raises.
        assert!(!dense_set(&mut registers, 3, 21));
        assert!(dense_set(&mut registers, 3, 22));
        assert_eq!(dense_get(&registers, 3), 22);
        assert_eq!(dense_get(&registers, 2), 14);
        assert_eq!(dense_get(&registers, 4), 28);
        // The last register ends at the last byte.
        dense_put(&mut registers, REGISTERS - 1, 63);
        assert_eq!(registers[registers.len() - 1] & 0xfc, 0xfc);
        assert_eq!(dense_get(&registers, REGISTERS - 1), 63);
        assert_eq!(dense_get(&registers, REGISTERS - 2), ((REGISTERS - 2) * 7 % 64) as u8);
    }

    #[test]
    fn pfadd_creates_an_empty_sparse_value() {
        let e = engine();
        assert_eq!(run(&e, "PFADD h"), Resp::Integer(1));
        assert_eq!(get(&e, "h"), sparse(0, true, b"\x7f\xff"));
        assert_eq!(run(&e, "TYPE h"), Resp::simple("string"));
        assert_eq!(run(&e, "STRLEN h"), Resp::Integer(18));
        // The key exists now, so nothing changes.
        assert_eq!(run(&e, "PFADD h"), Resp::Integer(0));
        assert_eq!(run(&e, "PFCOUNT h"), Resp::Integer(0));
        assert_eq!(get(&e, "h"), sparse(0, false, b"\x7f\xff"));
    }

    #[test]
    fn pfadd_and_pfcount_keep_the_bytes_redis_keeps() {
        let e = engine();
        assert_eq!(run(&e, "PFADD h a"), Resp::Integer(1));
        assert_eq!(get(&e, "h"), sparse(0, true, b"q\xa6\x84NW"));
        assert_eq!(run(&e, "PFDEBUG DECODE h"), bulk("Z:12711 v:2,1 Z:3672"));
        assert_eq!(run(&e, "PFCOUNT h"), Resp::Integer(1));
        assert_eq!(get(&e, "h"), sparse(1, false, b"q\xa6\x84NW"));
        assert_eq!(run(&e, "PFADD h a"), Resp::Integer(0));
        // An add that changes no register leaves the cache valid.
        assert_eq!(get(&e, "h"), sparse(1, false, b"q\xa6\x84NW"));
        assert_eq!(run(&e, "PFADD h a b c"), Resp::Integer(1));
        // The stale bit is set; the old count stays in the other bytes.
        assert_eq!(get(&e, "h"), sparse(1, true, b"`\xf3\x80P\xb1\x84K\xfb\x80BZ"));
        assert_eq!(run(&e, "PFCOUNT h"), Resp::Integer(3));
        assert_eq!(get(&e, "h"), sparse(3, false, b"`\xf3\x80P\xb1\x84K\xfb\x80BZ"));
        assert_eq!(run(&e, "pfadd h c b a"), Resp::Integer(0));
        assert_eq!(run(&e, "PFADD foo foo"), Resp::Integer(1));
        assert_eq!(run(&e, "PFDEBUG DECODE foo"), bulk("Z:7348 v:5,1 Z:9035"));
    }

    #[test]
    fn pfcount_of_several_keys_is_the_union_and_writes_nothing() {
        let e = engine();
        run(&e, "PFADD h a b c");
        run(&e, "PFADD h2 x y z");
        let before = (get(&e, "h"), get(&e, "h2"));
        assert_eq!(run(&e, "PFCOUNT h h2"), Resp::Integer(6));
        assert_eq!(run(&e, "PFCOUNT h h"), Resp::Integer(3));
        assert_eq!(run(&e, "PFCOUNT h missing"), Resp::Integer(3));
        assert_eq!(run(&e, "PFCOUNT missing other"), Resp::Integer(0));
        assert_eq!((get(&e, "h"), get(&e, "h2")), before);
        assert!(!changes(&e, "h", "PFCOUNT h h2"));
        assert_eq!(run(&e, "PFCOUNT missing"), Resp::Integer(0));
        assert_eq!(run(&e, "EXISTS missing"), Resp::Integer(0));
    }

    #[test]
    fn only_real_changes_are_marked() {
        let e = engine();
        assert!(changes(&e, "h", "PFADD h a"));
        assert!(!changes(&e, "h", "PFADD h a"));
        assert!(!changes(&e, "h", "PFADD h"));
        // The first count caches its result in the string; the second reads
        // the cache.
        assert!(changes(&e, "h", "PFCOUNT h"));
        assert!(!changes(&e, "h", "PFCOUNT h"));
        assert!(changes(&e, "h", "PFADD h b"));
        assert!(changes(&e, "h", "PFCOUNT h"));
        // A merge that raises no register still marks the cache stale once.
        assert!(changes(&e, "h", "PFMERGE h h"));
        assert!(!changes(&e, "h", "PFMERGE h h"));
        assert!(!changes(&e, "h", "PFMERGE h missing"));
        assert!(changes(&e, "new", "PFMERGE new"));
        assert!(!changes(&e, "new", "PFMERGE new"));
        assert!(changes(&e, "h", "PFDEBUG TODENSE h"));
        assert!(!changes(&e, "h", "PFDEBUG TODENSE h"));
        assert!(!changes(&e, "h", "PFDEBUG GETREG h"));
        assert!(!changes(&e, "h", "PFDEBUG ENCODING h"));
        assert!(!changes(&e, "h", "PFADD h a b"));
        // Errors change nothing.
        run(&e, "SET str x");
        assert!(!changes(&e, "str", "PFADD str a"));
        assert!(!changes(&e, "str", "PFCOUNT str"));
        assert!(!changes(&e, "h", "PFMERGE h str"));
    }

    #[test]
    fn pfmerge_keeps_the_bytes_redis_keeps() {
        let e = engine();
        assert_eq!(run(&e, "PFMERGE fresh"), Resp::ok());
        assert_eq!(get(&e, "fresh"), sparse(0, true, b"\x7f\xff"));
        assert_eq!(run(&e, "PFMERGE fresh2 missing"), Resp::ok());
        assert_eq!(get(&e, "fresh2"), sparse(0, true, b"\x7f\xff"));

        run(&e, "PFADD h a b c");
        run(&e, "PFCOUNT h");
        run(&e, "PFADD h2 x y z");
        assert_eq!(run(&e, "PFMERGE copy h"), Resp::ok());
        assert_eq!(get(&e, "copy"), sparse(0, true, b"`\xf3\x80P\xb1\x84K\xfb\x80BZ"));
        assert_eq!(run(&e, "PFMERGE h h2"), Resp::ok());
        // The destination keeps its old cached count under the stale bit.
        let merged = sparse(3, true, b"`\xf3\x80@\x8f\x80P \x84H\xab\x88CN\x80BP\x84\x08");
        assert_eq!(get(&e, "h"), merged);
        assert_eq!(run(&e, "PFCOUNT h h2"), Resp::Integer(6));
        assert_eq!(get(&e, "h"), merged);
        assert_eq!(run(&e, "PFCOUNT h"), Resp::Integer(6));
        assert_eq!(run(&e, "PFMERGE h"), Resp::ok());
        assert_eq!(get(&e, "h")[..HDR], header(6, true)[..]);
    }

    #[test]
    fn writes_keep_the_expiry() {
        let e = engine();
        run(&e, "PFADD h a b c");
        run(&e, "PFADD other x");
        assert_eq!(run(&e, "PEXPIRE h 5000"), Resp::Integer(1));
        for line in ["PFADD h d", "PFCOUNT h", "PFMERGE h other", "PFDEBUG TODENSE h", "PFADD h e"] {
            run(&e, line);
            assert_eq!(run(&e, "PTTL h"), Resp::Integer(5000), "{line}");
        }
        assert_eq!(run(&e, "PFDEBUG ENCODING h"), Resp::simple("dense"));
        // An expired key is a missing key.
        assert_eq!(run_at(&e, NOW + 6000, "PFCOUNT h"), Resp::Integer(0));
        assert_eq!(run_at(&e, NOW + 6000, "PFADD h a"), Resp::Integer(1));
        assert_eq!(run_at(&e, NOW + 6000, "PTTL h"), Resp::Integer(-1));
        assert_eq!(run_at(&e, NOW + 6000, "PFCOUNT h"), Resp::Integer(1));
    }

    #[test]
    fn other_types_and_other_strings_are_refused() {
        let e = engine();
        run(&e, "PFADD h a");
        run(&e, "SET str foo");
        run(&e, "LPUSH l a");
        for line in [
            "PFADD str a",
            "PFCOUNT str",
            "PFMERGE str h",
            "PFMERGE h str",
            "PFMERGE new str",
            "PFCOUNT h str",
            "PFCOUNT str h",
            "PFCOUNT str l",
            "PFDEBUG ENCODING str",
            "PFDEBUG bogus str",
        ] {
            assert!(not_hll(&run(&e, line)), "{line}");
        }
        for line in [
            "PFADD l a",
            "PFCOUNT l",
            "PFCOUNT h l",
            "PFCOUNT l str",
            "PFMERGE l h",
            "PFMERGE h l",
            "PFMERGE new h l",
            "PFDEBUG ENCODING l",
        ] {
            assert!(is_error(&run(&e, line), WRONG_TYPE), "{line}");
        }
        assert_eq!(run(&e, "EXISTS new"), Resp::Integer(0));
        assert_eq!(run(&e, "GET str"), bulk("foo"));

        // The header must be whole, the encoding known, a dense value exact.
        set(&e, "short", b"HYLL");
        set(&e, "magic", &[b"HYLl\x01\x00\x00\x00".as_slice(), &[0; 8], b"\x7f\xff"].concat());
        set(&e, "enc", &[b"HYLL\x02\x00\x00\x00".as_slice(), &[0; 8], b"\x7f\xff"].concat());
        set(&e, "dense", &[b"HYLL\x00\x00\x00\x00".as_slice(), &[0; 8]].concat());
        let mut long = vec![0u8; DENSE_SIZE + 1];
        long[..4].copy_from_slice(b"HYLL");
        set(&e, "long", &long);
        for key in ["short", "magic", "enc", "dense", "long"] {
            assert!(not_hll(&run(&e, &format!("PFCOUNT {key}"))), "{key}");
            assert!(not_hll(&run(&e, &format!("PFADD {key} a"))), "{key}");
            assert!(not_hll(&run(&e, &format!("PFMERGE out {key}"))), "{key}");
        }
        set(&e, "exact", &long[..DENSE_SIZE]);
        assert_eq!(run(&e, "PFCOUNT exact"), Resp::Integer(0));
        assert_eq!(run(&e, "PFADD exact a"), Resp::Integer(1));
        assert_eq!(run(&e, "PFCOUNT exact"), Resp::Integer(1));
    }

    #[test]
    fn a_planted_value_is_used_as_it_is() {
        let e = engine();
        // A valid cache is believed, whatever the registers say.
        set(&e, "cached", &sparse(128, false, b"\x7f\xff"));
        assert_eq!(run(&e, "PFCOUNT cached"), Resp::Integer(128));
        assert_eq!(run(&e, "PFCOUNT cached missing"), Resp::Integer(0));
        assert_eq!(run(&e, "PFADD cached a"), Resp::Integer(1));
        assert_eq!(get(&e, "cached"), sparse(128, true, b"q\xa6\x84NW"));
        assert_eq!(run(&e, "PFCOUNT cached"), Resp::Integer(1));
        let mut big = sparse(0, false, b"\x7f\xff");
        big[CARD..CARD + 8].copy_from_slice(&i64::MAX.to_le_bytes());
        set(&e, "big", &big);
        assert_eq!(run(&e, "PFCOUNT big"), Resp::Integer(i64::MAX));
        // Runs of VAL and of ZERO.
        set(&e, "runs", &sparse(0, true, b"\x7f\xfb\x93"));
        assert_eq!(run(&e, "PFDEBUG DECODE runs"), bulk("Z:16380 v:5,4"));
        assert_eq!(run(&e, "PFCOUNT runs"), Resp::Integer(4));
        set(&e, "zeros", &sparse(0, true, b"\x7f\xbf\x3f"));
        assert_eq!(run(&e, "PFDEBUG DECODE zeros"), bulk("Z:16320 z:64"));
        assert_eq!(run(&e, "PFCOUNT zeros"), Resp::Integer(0));
    }

    #[test]
    fn corrupt_sparse_values_answer_as_redis_does() {
        let e = engine();
        run(&e, "PFADD h a");
        // Nothing after the header: the valid cache hides it from PFCOUNT.
        set(&e, "hdr", &sparse(0, false, b""));
        assert_eq!(run(&e, "PFCOUNT hdr"), Resp::Integer(0));
        assert_eq!(run(&e, "PFDEBUG DECODE hdr"), bulk(""));
        for line in ["PFCOUNT hdr h", "PFADD hdr a", "PFMERGE out hdr", "PFDEBUG TODENSE hdr"] {
            assert!(corrupt(&run(&e, line)), "{line}");
        }
        assert_eq!(get(&e, "hdr"), sparse(0, false, b""));
        assert_eq!(run(&e, "EXISTS out"), Resp::Integer(0));

        // One register too many: reads fail, an add before the bad spot works.
        set(&e, "long", &sparse(0, true, b"\x7f\xff\x00"));
        for line in [
            "PFCOUNT long",
            "PFCOUNT long h",
            "PFCOUNT h long",
            "PFMERGE out long",
            "PFMERGE h long",
            "PFDEBUG TODENSE long",
            "PFDEBUG GETREG long",
        ] {
            assert!(corrupt(&run(&e, line)), "{line}");
        }
        assert_eq!(run(&e, "PFDEBUG DECODE long"), bulk("Z:16384 z:1"));
        assert_eq!(run(&e, "PFADD long a"), Resp::Integer(1));
        assert_eq!(get(&e, "long"), sparse(0, true, b"q\xa6\x84NW\x00"));
        assert_eq!(run(&e, "PFADD long a"), Resp::Integer(0));

        // One register too few.
        set(&e, "short", &sparse(0, true, b"\x7f\xfe"));
        assert!(corrupt(&run(&e, "PFCOUNT short")));
        assert_eq!(run(&e, "PFADD short a"), Resp::Integer(1));
        assert_eq!(get(&e, "short"), sparse(0, true, b"q\xa6\x84NV"));
        assert!(corrupt(&run(&e, "PFDEBUG GETREG short")));

        // A run that passes the last register.
        set(&e, "over", &sparse(0, true, b"\x7f\xfd\xff"));
        assert!(corrupt(&run(&e, "PFCOUNT over")));
        assert_eq!(run(&e, "PFDEBUG DECODE over"), bulk("Z:16382 v:32,4"));
        assert_eq!(run(&e, "PFADD over a"), Resp::Integer(1));
        assert_eq!(get(&e, "over"), sparse(0, true, b"q\xa6\x84NU\xff"));

        // An XZERO cut off by the end of the string reads its second byte as
        // 0, and the rewritten sequence loses its last byte.
        set(&e, "cut", &sparse(0, true, b"\x7f"));
        assert!(corrupt(&run(&e, "PFCOUNT cut")));
        assert_eq!(run(&e, "PFDEBUG DECODE cut"), bulk("Z:16129"));
        assert_eq!(run(&e, "PFADD cut a"), Resp::Integer(1));
        assert_eq!(get(&e, "cut"), sparse(0, true, b"q\xa6\x84M"));

        // Bytes appended to a good value.
        run(&e, "PFADD app a b c");
        assert_eq!(run(&e, "APPEND app x"), Resp::Integer(28));
        assert!(corrupt(&run(&e, "PFCOUNT app")));
        assert_eq!(run(&e, "PFADD app q"), Resp::Integer(1));
    }

    #[test]
    fn a_failed_add_keeps_what_came_before_it() {
        let e = engine();
        // Covers registers 0 to 16128 only; e53 belongs in 16200.
        set(&e, "p", &sparse(0, false, b"\x7f\x00"));
        assert!(corrupt(&run(&e, "PFADD p e53")));
        assert_eq!(get(&e, "p"), sparse(0, false, b"\x7f\x00"));
        assert!(!changes(&e, "p", "PFADD p e53"));
        assert!(corrupt(&run(&e, "PFADD p a e53 b")));
        assert_eq!(get(&e, "p")[HDR..], *b"q\xa6\x84MX");
        assert!(!changes(&e, "p", "PFADD p a e53 b"));
    }

    #[test]
    fn random_bytes_never_panic() {
        // SET can plant anything after a believable header.
        let e = engine();
        run(&e, "PFADD good a b c");
        let mut state = 0x9e37_79b9_7f4a_7c15u64;
        let mut next = move || {
            state ^= state << 13;
            state ^= state >> 7;
            state ^= state << 17;
            state
        };
        for round in 0..600 {
            let length = (next() % 40) as usize;
            let mut body: Vec<u8> = (0..length).map(|_| next() as u8).collect();
            if round % 3 == 0 {
                // Mostly valid: a full XZERO first.
                body.splice(0..0, [0x7f, 0xff - (next() % 3) as u8]);
            }
            let stale = next() % 2 == 0;
            set(&e, "junk", &sparse(next() as u8, stale, &body));
            for line in [
                "PFDEBUG DECODE junk",
                "PFCOUNT junk",
                "PFCOUNT junk good",
                "PFADD junk a b c d e f g h e53 e62 e1674",
                "PFADD junk w x y z w2397708896",
                "PFMERGE junkout junk good",
                "PFMERGE junk good",
                "PFCOUNT junk",
                "PFDEBUG GETREG junk",
                "PFDEBUG TODENSE junk",
                "PFADD junk q",
                "PFCOUNT junk",
            ] {
                run(&e, line);
            }
            // Whatever happened, the key still holds a string.
            assert_eq!(run(&e, "TYPE junk"), Resp::simple("string"), "{body:?}");
        }
    }

    #[test]
    fn a_sparse_value_becomes_dense_past_the_limit() {
        let e = engine();
        let mut lengths = Vec::new();
        let mut added = 0;
        while run(&e, "PFDEBUG ENCODING h") != Resp::simple("dense") {
            assert!(added < 5000, "never promoted");
            run(&e, &format!("PFADD h g{added}"));
            added += 1;
            lengths.push(integer(run(&e, "STRLEN h")) as usize);
        }
        // Sparse values never pass the limit; the first that would is dense.
        assert!(lengths[..lengths.len() - 1].iter().all(|&length| length <= SPARSE_MAX_BYTES));
        assert!(lengths[lengths.len() - 2] > SPARSE_MAX_BYTES - 3);
        assert_eq!(*lengths.last().unwrap(), DENSE_SIZE);
        // The dense value holds what a value dense from the start holds.
        run(&e, "PFADD d seed");
        run(&e, "PFDEBUG TODENSE d");
        for index in 0..added {
            run(&e, &format!("PFADD d g{index}"));
        }
        run(&e, "PFADD h seed");
        assert_eq!(get(&e, "h")[HDR..], get(&e, "d")[HDR..]);
        let estimate = integer(run(&e, "PFCOUNT h"));
        assert_eq!(estimate, integer(run(&e, "PFCOUNT d")));
        assert!((estimate - added as i64 - 1).abs() < added as i64 / 20, "{estimate} for {added}");
        // Adding to a dense value: in place, and still counted.
        assert_eq!(run(&e, "PFADD h g0 g1"), Resp::Integer(0));
        assert_eq!(run(&e, "PFADD h another"), Resp::Integer(1));
        assert_eq!(integer(run(&e, "STRLEN h")) as usize, DENSE_SIZE);
    }

    #[test]
    fn a_register_past_32_makes_the_value_dense() {
        let mut hll = new_sparse();
        assert_eq!(sparse_set(&mut hll, 100, 32), Set::Updated);
        assert!(!is_dense(&hll));
        assert_eq!(sparse_set(&mut hll, 100, 33), Set::Updated);
        assert!(is_dense(&hll));
        assert_eq!(hll.len(), DENSE_SIZE);
        assert_eq!(dense_get(&hll[HDR..], 100), 33);
        assert_eq!(dense_get(&hll[HDR..], 99), 0);
        assert_eq!(count(&hll), Some(1));
        // Through the command, with an element whose value is 34.
        let e = engine();
        assert_eq!(run(&e, "PFADD h a w2397708896"), Resp::Integer(1));
        assert_eq!(run(&e, "PFDEBUG ENCODING h"), Resp::simple("dense"));
        assert_eq!(run(&e, "PFCOUNT h"), Resp::Integer(2));
        // Merged into a sparse value, it makes that one dense too.
        run(&e, "PFADD s b");
        run(&e, "PFADD t w2397708896");
        assert_eq!(run(&e, "PFMERGE s t"), Resp::ok());
        assert_eq!(run(&e, "PFDEBUG ENCODING s"), Resp::simple("dense"));
    }

    #[test]
    fn sparse_edits_split_and_merge_opcodes() {
        let decode = |hll: &BytesMut| {
            let mut ops = Vec::new();
            let mut at = HDR;
            while at < hll.len() {
                let op = op_at(hll, at);
                ops.push(op);
                at += op.size();
            }
            ops
        };
        let mut hll = new_sparse();
        assert_eq!(sparse_set(&mut hll, 0, 3), Set::Updated);
        assert_eq!(decode(&hll), [Op::Val(3, 1), Op::XZero(16383)]);
        assert_eq!(sparse_set(&mut hll, 2, 3), Set::Updated);
        assert_eq!(decode(&hll), [Op::Val(3, 1), Op::Zero(1), Op::Val(3, 1), Op::XZero(16381)]);
        // Filling the gap merges the three into one run.
        assert_eq!(sparse_set(&mut hll, 1, 3), Set::Updated);
        assert_eq!(decode(&hll), [Op::Val(3, 3), Op::XZero(16381)]);
        // Raising the middle of a run splits it.
        assert_eq!(sparse_set(&mut hll, 1, 2), Set::Unchanged);
        assert_eq!(sparse_set(&mut hll, 1, 5), Set::Updated);
        assert_eq!(decode(&hll), [Op::Val(3, 1), Op::Val(5, 1), Op::Val(3, 1), Op::XZero(16381)]);
        // The last register, and a short zero run before it.
        assert_eq!(sparse_set(&mut hll, 16383, 1), Set::Updated);
        assert_eq!(sparse_set(&mut hll, 16380, 1), Set::Updated);
        assert_eq!(
            decode(&hll)[3..],
            [Op::XZero(16377), Op::Val(1, 1), Op::Zero(2), Op::Val(1, 1)]
        );
        assert_eq!(count(&hll), Some(5));
        // The dense form holds the same registers.
        let dense = sparse_to_dense(&hll).unwrap();
        let registers: Vec<(usize, u8)> = (0..REGISTERS)
            .map(|index| (index, dense_get(&dense[HDR..], index)))
            .filter(|&(_, value)| value != 0)
            .collect();
        assert_eq!(registers, [(0, 3), (1, 5), (2, 3), (16380, 1), (16383, 1)]);
        assert_eq!(count(&dense), Some(5));
    }

    #[test]
    fn merging_sparse_and_dense() {
        let e = engine();
        run(&e, "PFADD s a b c");
        run(&e, "PFADD d x");
        assert_eq!(run(&e, "PFDEBUG TODENSE d"), Resp::Integer(1));
        assert_eq!(run(&e, "PFDEBUG TODENSE d"), Resp::Integer(0));
        // A dense source makes a new destination dense, and an old one too.
        assert_eq!(run(&e, "PFMERGE out s d"), Resp::ok());
        assert_eq!(run(&e, "PFDEBUG ENCODING out"), Resp::simple("dense"));
        assert_eq!(run(&e, "PFCOUNT out"), Resp::Integer(4));
        assert_eq!(run(&e, "PFMERGE s d"), Resp::ok());
        assert_eq!(run(&e, "PFDEBUG ENCODING s"), Resp::simple("dense"));
        assert_eq!(get(&e, "s")[HDR..], get(&e, "out")[HDR..]);
        assert_eq!(run(&e, "PFCOUNT s d missing"), Resp::Integer(4));
        // Sparse sources leave a sparse destination sparse.
        run(&e, "PFADD s1 a");
        run(&e, "PFADD s2 b");
        assert_eq!(run(&e, "PFMERGE s1 s2"), Resp::ok());
        assert_eq!(run(&e, "PFDEBUG ENCODING s1"), Resp::simple("sparse"));
        assert_eq!(run(&e, "PFCOUNT s1"), Resp::Integer(2));
    }

    #[test]
    fn pfdebug() {
        let e = engine();
        run(&e, "PFADD h a");
        assert_eq!(run(&e, "PFDEBUG ENCODING h"), Resp::simple("sparse"));
        assert_eq!(run(&e, "pfdebug encoding h"), Resp::simple("sparse"));
        assert_eq!(run(&e, "PFDEBUG decode h"), bulk("Z:12711 v:2,1 Z:3672"));
        assert_eq!(
            run(&e, "PFDEBUG bogus h"),
            Resp::error("ERR Unknown PFDEBUG subcommand 'bogus'")
        );
        assert_eq!(
            run(&e, "PFDEBUG ENCODING missing"),
            Resp::error("ERR The specified key does not exist")
        );
        assert_eq!(
            run(&e, "PFDEBUG bogus missing"),
            Resp::error("ERR The specified key does not exist")
        );
        let Resp::Array(registers) = run(&e, "PFDEBUG GETREG h") else {
            panic!("GETREG did not return an array");
        };
        assert_eq!(registers.len(), REGISTERS);
        assert_eq!(registers[12711], Resp::Integer(2));
        assert_eq!(registers.iter().filter(|r| **r != Resp::Integer(0)).count(), 1);
        // GETREG left the value dense, with its cache as it was.
        assert_eq!(run(&e, "PFDEBUG ENCODING h"), Resp::simple("dense"));
        let value = get(&e, "h");
        assert_eq!(value.len(), DENSE_SIZE);
        assert_eq!(value[..HDR], *b"HYLL\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\x80");
        assert_eq!(
            run(&e, "PFDEBUG DECODE h"),
            Resp::error("ERR HLL encoding is not sparse")
        );
        assert_eq!(run(&e, "PFCOUNT h"), Resp::Integer(1));
        assert_eq!(run(&e, "PFDEBUG SIMD off"), Resp::simple("disabled"));
        assert_eq!(run(&e, "PFDEBUG simd ON"), Resp::simple("enabled"));
        assert_eq!(
            run(&e, "PFDEBUG SIMD maybe"),
            Resp::error("ERR Argument must be ON or OFF")
        );
    }

    #[test]
    fn arity_errors() {
        let e = engine();
        for (line, name) in [
            ("PFADD", "pfadd"),
            ("PFCOUNT", "pfcount"),
            ("PFMERGE", "pfmerge"),
            ("PFDEBUG", "pfdebug"),
            ("PFDEBUG ENCODING", "pfdebug"),
            ("PFDEBUG ENCODING a b", "pfdebug"),
            ("PFDEBUG SIMD", "pfdebug"),
            ("PFSELFTEST x", "pfselftest"),
        ] {
            let expected = format!("ERR wrong number of arguments for '{name}' command");
            assert_eq!(run(&e, line), Resp::error(expected), "{line}");
        }
    }

    #[test]
    fn the_estimate_is_close() {
        let e = engine();
        for chunk in 0..200 {
            let elements: Vec<String> = (0..100).map(|i| format!("el-{chunk}-{i}")).collect();
            run(&e, &format!("PFADD big {}", elements.join(" ")));
        }
        let estimate = integer(run(&e, "PFCOUNT big"));
        assert!((estimate - 20_000).abs() < 20_000 / 25, "{estimate}");
        // Two halves merge to the same registers.
        for chunk in 0..200 {
            let elements: Vec<String> = (0..100).map(|i| format!("el-{chunk}-{i}")).collect();
            let key = if chunk % 2 == 0 { "even" } else { "odd" };
            run(&e, &format!("PFADD {key} {}", elements.join(" ")));
        }
        assert_eq!(integer(run(&e, "PFCOUNT even odd")), estimate);
        run(&e, "PFMERGE even odd");
        assert_eq!(get(&e, "even")[HDR..], get(&e, "big")[HDR..]);
    }

    #[test]
    fn selftest_passes() {
        assert_eq!(selftest(3, 20_000), Ok(()));
    }

    #[test]
    fn a_reply_holding_the_value_is_never_changed() {
        let e = engine();
        run(&e, "PFADD h a");
        run(&e, "PFDEBUG TODENSE h");
        let held = run(&e, "GET h");
        let copy = held.clone();
        assert_eq!(run(&e, "PFADD h b c d"), Resp::Integer(1));
        assert_eq!(run(&e, "PFCOUNT h"), Resp::Integer(4));
        assert_eq!(held, copy);
        assert_ne!(run(&e, "GET h"), held);
    }

    #[test]
    fn adding_to_a_dense_value_does_not_allocate() {
        use crate::resp::alloc_probe;
        let e = engine();
        run(&e, "PFADD h a");
        run(&e, "PFDEBUG TODENSE h");
        let commands: Vec<Vec<Bytes>> = (0..50)
            .map(|round| {
                let mut args = vec![Bytes::from("PFADD"), Bytes::from("h")];
                args.extend((0..20).map(|i| Bytes::from(format!("x{round}-{i}"))));
                args
            })
            .collect();
        // No element is copied and the 12 KB of registers are edited where
        // they are: nothing as large as the value is ever allocated.
        let largest = alloc_probe::largest_allocation_during(|| {
            for args in &commands {
                e.execute_at(args, NOW);
            }
        });
        assert!(largest < 1024, "allocated {largest} bytes at once");
        assert_eq!(run(&e, "PFDEBUG ENCODING h"), Resp::simple("dense"));
    }

    #[test]
    fn the_journal_replays_to_the_same_bytes() {
        use crate::journal::Journal;
        use crate::persist::FsyncPolicy;
        use std::sync::Arc;

        let dir = std::env::temp_dir().join(format!("cachyon-hll-journal-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        let open = || {
            let mut engine = Engine::new(Store::new(4));
            let (journal, _) = Journal::open(&engine, &dir, FsyncPolicy::EverySec, 0).unwrap();
            engine.set_journal(Arc::clone(&journal));
            (engine, journal)
        };
        let keys = ["h", "h2", "merged", "dense", "p", "fresh", "big"];
        let snapshot = |e: &Engine| -> Vec<Resp> {
            keys.iter().map(|key| run(e, &format!("GET {key}"))).collect()
        };

        let (e, journal) = open();
        for line in [
            "PFADD h a b c",
            "PFCOUNT h",
            "PFADD h a",
            "PFADD h d",
            "PFADD h2 x y z",
            "PFCOUNT h h2",
            "PFMERGE merged h h2",
            "PFCOUNT merged",
            "PFCOUNT merged",
            "PFMERGE merged h",
            "PFADD dense a",
            "PFDEBUG TODENSE dense",
            "PFADD dense b",
            "PFCOUNT dense",
            "PFMERGE fresh",
            "PFDEBUG GETREG fresh",
        ] {
            run(&e, line);
        }
        for chunk in 0..40 {
            let elements: Vec<String> = (0..50).map(|i| format!("j{chunk}-{i}")).collect();
            run(&e, &format!("PFADD big {}", elements.join(" ")));
        }
        run(&e, "PFCOUNT big");
        // An add that fails half way is logged as the half that happened.
        set(&e, "p", &sparse(0, false, b"\x7f\x00"));
        assert!(corrupt(&run(&e, "PFADD p a e53 b")));
        assert!(corrupt(&run(&e, "PFADD p e53")));
        let before = snapshot(&e);
        journal.close().unwrap();
        drop((e, journal));

        let (recovered, journal) = open();
        assert_eq!(snapshot(&recovered), before);
        journal.close().unwrap();
        drop((recovered, journal));
        let _ = std::fs::remove_dir_all(&dir);
    }
}
