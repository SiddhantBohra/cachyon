//! The data types a key can hold.

use crate::array::Array;
use crate::json::JsonValue;
use crate::stream::Stream;
use crate::vector::VectorSet;
use bytes::Bytes;
use std::cmp::Ordering;
use std::collections::{BTreeSet, HashMap, VecDeque};

/// The value stored under one key.
#[derive(Debug, Clone, PartialEq)]
pub enum Value {
    String(Bytes),
    List(VecDeque<Bytes>),
    Hash(Hash),
    Set(Set),
    ZSet(Box<ZSet>),
    Stream(Box<Stream>),
    Array(Box<Array>),
    VectorSet(Box<VectorSet>),
    Json(Box<JsonValue>),
}

impl Value {
    /// The name `TYPE` reports for this value.
    pub fn type_name(&self) -> &'static str {
        self.view().type_name()
    }

    /// True for a collection with no elements. Such a key must be deleted,
    /// because an empty collection and a missing key are the same thing to
    /// clients. Strings are never "empty" in this sense.
    pub fn is_empty_collection(&self) -> bool {
        self.view().is_empty_collection()
    }

    /// This value as a [`ValueRef`].
    pub fn view(&self) -> ValueRef<'_> {
        match self {
            Value::String(s) => ValueRef::String(s),
            Value::List(l) => ValueRef::List(l),
            Value::Hash(h) => ValueRef::Hash(h),
            Value::Set(s) => ValueRef::Set(s),
            Value::ZSet(z) => ValueRef::ZSet(z),
            Value::Stream(s) => ValueRef::Stream(s),
            Value::Array(a) => ValueRef::Array(a),
            Value::VectorSet(v) => ValueRef::VectorSet(v),
            Value::Json(j) => ValueRef::Json(j),
        }
    }
}

/// A borrowed view of a stored value, as [`crate::store::Shard::get`] lends
/// it. The store keeps short strings packed into the key's entry rather than
/// as a [`Value`], so a string is lent as plain bytes.
#[derive(Debug, Clone, Copy, PartialEq)]
pub enum ValueRef<'a> {
    String(&'a [u8]),
    List(&'a VecDeque<Bytes>),
    Hash(&'a Hash),
    Set(&'a Set),
    ZSet(&'a ZSet),
    Stream(&'a Stream),
    Array(&'a Array),
    VectorSet(&'a VectorSet),
    Json(&'a JsonValue),
}

impl ValueRef<'_> {
    /// The name `TYPE` reports for this value.
    pub fn type_name(&self) -> &'static str {
        match self {
            ValueRef::String(_) => "string",
            ValueRef::List(_) => "list",
            ValueRef::Hash(_) => "hash",
            ValueRef::Set(_) => "set",
            ValueRef::ZSet(_) => "zset",
            ValueRef::Stream(_) => "stream",
            ValueRef::Array(_) => "array",
            ValueRef::VectorSet(_) => "vectorset",
            ValueRef::Json(_) => "ReJSON-RL",
        }
    }

    /// See [`Value::is_empty_collection`].
    pub fn is_empty_collection(&self) -> bool {
        match self {
            ValueRef::String(_) => false,
            ValueRef::List(l) => l.is_empty(),
            ValueRef::Hash(h) => h.is_empty(),
            ValueRef::Set(s) => s.is_empty(),
            ValueRef::ZSet(z) => z.is_empty(),
            // A stream with no entries still exists: it keeps its last ID
            // and its groups.
            ValueRef::Stream(_) => false,
            ValueRef::Array(a) => a.is_empty(),
            ValueRef::VectorSet(v) => v.is_empty(),
            // Empty JSON containers (`[]`, `{}`, `null`) remain live keys.
            ValueRef::Json(_) => false,
        }
    }

    /// The soonest time a part of this value expires at: a field of a hash
    /// or a member of a set that has an expiry of its own.
    pub fn soonest_part_expiry(&self) -> Option<u64> {
        match self {
            ValueRef::Hash(hash) => hash.soonest_expiry(),
            ValueRef::Set(set) => set.soonest_expiry(),
            _ => None,
        }
    }

    /// Whether some field of this hash or member of this set has expired by
    /// `now` and is still here.
    pub fn has_expired_part(&self, now: u64) -> bool {
        self.soonest_part_expiry().is_some_and(|at| at <= now)
    }

    /// Whether this is a hash or a set whose every field or member has
    /// expired by `now`: a key that is as good as gone.
    pub fn all_parts_expired(&self, now: u64) -> bool {
        match self {
            ValueRef::Hash(hash) => hash.all_expired(now),
            ValueRef::Set(set) => set.all_expired(now),
            _ => false,
        }
    }

    /// An owned copy.
    pub fn to_value(&self) -> Value {
        match *self {
            ValueRef::String(s) => Value::String(Bytes::copy_from_slice(s)),
            ValueRef::List(l) => Value::List(l.clone()),
            ValueRef::Hash(h) => Value::Hash(h.clone()),
            ValueRef::Set(s) => Value::Set(s.clone()),
            ValueRef::ZSet(z) => Value::ZSet(Box::new(z.clone())),
            ValueRef::Stream(s) => Value::Stream(Box::new(s.clone())),
            ValueRef::Array(a) => Value::Array(Box::new(a.clone())),
            ValueRef::VectorSet(v) => Value::VectorSet(Box::new(v.clone())),
            ValueRef::Json(j) => Value::Json(Box::new(j.clone())),
        }
    }
}

/// Shrink a collection's spare capacity once it is mostly empty, so a set
/// that grew large and then shrank gives its memory back. Halving at a
/// quarter keeps the cost amortised O(1) per removal.
fn should_shrink(len: usize, capacity: usize) -> bool {
    capacity > 64 && len * 4 < capacity
}

/// Format `bytes` identically to `bytes::Bytes`'s `Debug` implementation
/// (`b"..."`) so debug output does not depend on internal compact encoding.
fn fmt_bytes_debug(bytes: &[u8], f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
    f.write_str("b\"")?;
    for &b in bytes {
        match b {
            b'\t' => f.write_str("\\t")?,
            b'\r' => f.write_str("\\r")?,
            b'\n' => f.write_str("\\n")?,
            b'\\' => f.write_str("\\\\")?,
            b'"' => f.write_str("\\\"")?,
            0x20..=0x7e => f.write_str(std::str::from_utf8(&[b]).unwrap())?,
            _ => write!(f, "\\x{b:02x}")?,
        }
    }
    f.write_str("\"")
}

/// Stack-allocated canonical base-10 formatting of an `i64` (at most 20 bytes,
/// zero heap allocation).
#[derive(Clone, Copy)]
pub(crate) struct IntBuf {
    buf: [u8; 20],
    start: u8,
}

impl IntBuf {
    #[inline]
    pub(crate) fn format(n: i64) -> IntBuf {
        let mut buf = [0u8; 20];
        let mut pos = 20usize;
        let negative = n < 0;
        let mut v = n.unsigned_abs();
        loop {
            pos -= 1;
            buf[pos] = b'0' + (v % 10) as u8;
            v /= 10;
            if v == 0 {
                break;
            }
        }
        if negative {
            pos -= 1;
            buf[pos] = b'-';
        }
        IntBuf { buf, start: pos as u8 }
    }

    #[inline]
    pub(crate) fn as_bytes(&self) -> &[u8] {
        &self.buf[usize::from(self.start)..]
    }
}

/// A borrowed byte view yielded while iterating a [`Hash`].
///
/// For compact [`SmallHash`] entries this borrows directly from the contiguous
/// flat buffer; for [`TableHash`] entries this borrows the stored `Bytes` so
/// [`BorrowedBytes::to_bytes`] is an O(1) refcount clone with zero copy.
#[derive(Clone, Copy)]
pub enum BorrowedBytes<'a> {
    Slice(&'a [u8]),
    Bytes(&'a Bytes),
}

impl<'a> BorrowedBytes<'a> {
    #[inline]
    pub fn as_bytes(self) -> &'a [u8] {
        match self {
            BorrowedBytes::Slice(s) => s,
            BorrowedBytes::Bytes(b) => b.as_ref(),
        }
    }

    #[inline]
    pub fn to_bytes(self) -> Bytes {
        match self {
            BorrowedBytes::Slice(s) => Bytes::copy_from_slice(s),
            BorrowedBytes::Bytes(b) => b.clone(),
        }
    }
}

impl std::ops::Deref for BorrowedBytes<'_> {
    type Target = [u8];

    #[inline]
    fn deref(&self) -> &[u8] {
        self.as_bytes()
    }
}

impl AsRef<[u8]> for BorrowedBytes<'_> {
    #[inline]
    fn as_ref(&self) -> &[u8] {
        self.as_bytes()
    }
}

impl PartialEq for BorrowedBytes<'_> {
    #[inline]
    fn eq(&self, other: &Self) -> bool {
        self.as_bytes() == other.as_bytes()
    }
}

impl Eq for BorrowedBytes<'_> {}

impl PartialOrd for BorrowedBytes<'_> {
    #[inline]
    fn partial_cmp(&self, other: &Self) -> Option<Ordering> {
        Some(self.cmp(other))
    }
}

impl Ord for BorrowedBytes<'_> {
    #[inline]
    fn cmp(&self, other: &Self) -> Ordering {
        self.as_bytes().cmp(other.as_bytes())
    }
}

impl std::fmt::Debug for BorrowedBytes<'_> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        fmt_bytes_debug(self.as_bytes(), f)
    }
}

/// A member view yielded while iterating a [`Set`].
///
/// Zero heap allocation across all three tiers: `Int` formats on the stack,
/// `Borrowed` borrows from the flat `SmallSet` buffer, and `Bytes` borrows
/// from `TableSet` so [`SetMember::to_bytes`] is an O(1) refcount clone.
#[derive(Clone, Copy)]
pub struct SetMember<'a>(SetMemberInner<'a>);

#[derive(Clone, Copy)]
enum SetMemberInner<'a> {
    Borrowed(&'a [u8]),
    Bytes(&'a Bytes),
    Int(IntBuf),
}

impl<'a> SetMember<'a> {
    #[inline]
    pub(crate) fn from_bytes(b: &'a Bytes) -> SetMember<'a> {
        SetMember(SetMemberInner::Bytes(b))
    }

    #[inline]
    pub fn as_bytes(&self) -> &[u8] {
        match &self.0 {
            SetMemberInner::Borrowed(s) => s,
            SetMemberInner::Bytes(b) => b.as_ref(),
            SetMemberInner::Int(buf) => buf.as_bytes(),
        }
    }

    #[inline]
    pub fn to_bytes(&self) -> Bytes {
        match &self.0 {
            SetMemberInner::Borrowed(s) => Bytes::copy_from_slice(s),
            SetMemberInner::Bytes(b) => (*b).clone(),
            SetMemberInner::Int(buf) => Bytes::copy_from_slice(buf.as_bytes()),
        }
    }
}

impl std::ops::Deref for SetMember<'_> {
    type Target = [u8];

    #[inline]
    fn deref(&self) -> &[u8] {
        self.as_bytes()
    }
}

impl AsRef<[u8]> for SetMember<'_> {
    #[inline]
    fn as_ref(&self) -> &[u8] {
        self.as_bytes()
    }
}

impl PartialEq for SetMember<'_> {
    #[inline]
    fn eq(&self, other: &Self) -> bool {
        self.as_bytes() == other.as_bytes()
    }
}

impl Eq for SetMember<'_> {}

impl PartialOrd for SetMember<'_> {
    #[inline]
    fn partial_cmp(&self, other: &Self) -> Option<Ordering> {
        Some(self.cmp(other))
    }
}

impl Ord for SetMember<'_> {
    #[inline]
    fn cmp(&self, other: &Self) -> Ordering {
        self.as_bytes().cmp(other.as_bytes())
    }
}

impl std::fmt::Debug for SetMember<'_> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        fmt_bytes_debug(self.as_bytes(), f)
    }
}

// ---------------------------------------------------------------------------
// Hashes
// ---------------------------------------------------------------------------

/// A hash: fields with their values, and for the fields that have one, the
/// time they expire at (absolute milliseconds, as a key's expiry).
///
/// Small hashes (`len <= 64`, every field and value `<= 64` bytes, no field
/// expiry) are packed into a single contiguous flat byte buffer (`SmallHash`,
/// zero per-entry `Bytes` allocations). Exceeding any limit or enabling field
/// expiry transparently promotes the hash to a boxed `HashMap` (`TableHash`).
///
/// A field whose time has come is still here until someone takes it out
/// with [`Hash::take_expired`]. The store does that before it lends a hash
/// (see `Shard::settle_fields`), so commands only ever see live fields.
/// Which templated encoding Redis 8.12 uses for a hash created by `HIMPORT SET`.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub enum TemplateEncoding {
    #[default]
    None,
    Listpack,
    Array,
}

#[derive(Clone)]
enum HashExtra {
    Template(TemplateEncoding),
    Expiring(Expiring),
}

const HASH_LISTPACK_MAX_ENTRIES: usize = 512;
const HASH_LISTPACK_MAX_VALUE: usize = 64;
const SMALL_HASH_MAX_ENTRIES: usize = 64;
const SMALL_HASH_MAX_VALUE: usize = 64;

/// Contiguous length-prefixed flat buffer of `(field_len: u8, field_bytes,
/// val_len: u8, val_bytes)` pairs. Every field and value is `<= 64` bytes so
/// each length fits in a single `u8`.
#[derive(Clone, Default)]
struct SmallHash {
    buf: Vec<u8>,
    len: u16,
    template: TemplateEncoding,
}

impl SmallHash {
    #[inline]
    fn find(&self, field: &[u8]) -> Option<(usize, usize, usize)> {
        if field.len() > SMALL_HASH_MAX_VALUE {
            return None;
        }
        let bytes = self.buf.as_slice();
        let mut pos = 0;
        while pos < bytes.len() {
            let flen = usize::from(bytes[pos]);
            let fstart = pos + 1;
            let fend = fstart + flen;
            let vlen = usize::from(bytes[fend]);
            let vstart = fend + 1;
            let vend = vstart + vlen;
            if flen == field.len() && &bytes[fstart..fend] == field {
                return Some((pos, vstart, vend));
            }
            pos = vend;
        }
        None
    }

    #[inline]
    fn get(&self, field: &[u8]) -> Option<&[u8]> {
        let (_, vstart, vend) = self.find(field)?;
        Some(&self.buf[vstart..vend])
    }

    #[inline]
    fn push_unchecked(&mut self, field: &[u8], value: &[u8]) {
        debug_assert!(field.len() <= SMALL_HASH_MAX_VALUE);
        debug_assert!(value.len() <= SMALL_HASH_MAX_VALUE);
        debug_assert!(usize::from(self.len) < SMALL_HASH_MAX_ENTRIES);
        self.buf.reserve(2 + field.len() + value.len());
        self.buf.push(field.len() as u8);
        self.buf.extend_from_slice(field);
        self.buf.push(value.len() as u8);
        self.buf.extend_from_slice(value);
        self.len += 1;
    }

    fn update_at(&mut self, vstart: usize, vend: usize, new_val: &[u8]) {
        debug_assert!(new_val.len() <= SMALL_HASH_MAX_VALUE);
        let vlen_pos = vstart - 1;
        let old_vlen = vend - vstart;
        let new_vlen = new_val.len();
        match new_vlen.cmp(&old_vlen) {
            Ordering::Equal => {
                self.buf[vstart..vend].copy_from_slice(new_val);
            }
            Ordering::Less => {
                let diff = old_vlen - new_vlen;
                self.buf[vlen_pos] = new_vlen as u8;
                self.buf[vstart..vstart + new_vlen].copy_from_slice(new_val);
                let total = self.buf.len();
                self.buf.copy_within(vend..total, vstart + new_vlen);
                self.buf.truncate(total - diff);
                if should_shrink(self.buf.len(), self.buf.capacity()) {
                    self.buf.shrink_to(self.buf.len() * 2);
                }
            }
            Ordering::Greater => {
                let diff = new_vlen - old_vlen;
                let old_total = self.buf.len();
                self.buf.resize(old_total + diff, 0);
                self.buf.copy_within(vend..old_total, vstart + new_vlen);
                self.buf[vlen_pos] = new_vlen as u8;
                self.buf[vstart..vstart + new_vlen].copy_from_slice(new_val);
            }
        }
    }

    fn remove(&mut self, field: &[u8]) -> Option<Bytes> {
        let (pos, vstart, vend) = self.find(field)?;
        let old = Bytes::copy_from_slice(&self.buf[vstart..vend]);
        let total = self.buf.len();
        self.buf.copy_within(vend..total, pos);
        self.buf.truncate(total - (vend - pos));
        self.len -= 1;
        if should_shrink(self.buf.len(), self.buf.capacity()) {
            self.buf.shrink_to(self.buf.len() * 2);
        }
        Some(old)
    }

    fn into_table(self, extra_cap: usize) -> Box<TableHash> {
        let mut fields = HashMap::with_capacity(usize::from(self.len) + extra_cap);
        let bytes = self.buf.as_slice();
        let mut pos = 0;
        while pos < bytes.len() {
            let flen = usize::from(bytes[pos]);
            let fstart = pos + 1;
            let fend = fstart + flen;
            let vlen = usize::from(bytes[fend]);
            let vstart = fend + 1;
            let vend = vstart + vlen;
            fields.insert(
                Bytes::copy_from_slice(&bytes[fstart..fend]),
                Bytes::copy_from_slice(&bytes[vstart..vend]),
            );
            pos = vend;
        }
        let extra = match self.template {
            TemplateEncoding::None => None,
            template => Some(HashExtra::Template(template)),
        };
        Box::new(TableHash { fields, extra })
    }
}

#[derive(Clone, Default)]
struct TableHash {
    fields: HashMap<Bytes, Bytes>,
    /// `None` until a field is first given an expiry (kept from then on,
    /// even when no field has one any more, as Redis's `listpackex` does) or
    /// the hash was created by `HIMPORT SET` ([`HashExtra::Template`]).
    extra: Option<HashExtra>,
}

#[derive(Clone)]
enum HashRepr {
    Small(SmallHash),
    Table(Box<TableHash>),
}

impl Default for HashRepr {
    #[inline]
    fn default() -> HashRepr {
        HashRepr::Small(SmallHash::default())
    }
}

#[derive(Clone, Default)]
pub struct Hash {
    repr: HashRepr,
}

/// The fields of a hash, or the members of a set, that have an expiry.
#[derive(Clone, Default)]
struct Expiring {
    /// Name -> the time it expires at.
    times: HashMap<Bytes, u64>,
    /// The same pairs, soonest first. Each name here and in `times` is a
    /// handle on the allocation of the name in `TableHash::fields` or
    /// `TableSet::positions`.
    order: BTreeSet<(u64, Bytes)>,
}

impl Expiring {
    /// Make `name` (the handle its collection holds) expire at `at`.
    fn set(&mut self, name: &Bytes, at: u64) {
        match self.times.get_mut(name) {
            Some(time) => {
                if *time != at {
                    let old = std::mem::replace(time, at);
                    let (_, name) = self.order.take(&(old, name.clone())).expect("in step with `times`");
                    self.order.insert((at, name));
                }
            }
            None => {
                self.times.insert(name.clone(), at);
                self.order.insert((at, name.clone()));
            }
        }
    }

    /// Take away `name`'s expiry. Returns whether it had one.
    fn clear(&mut self, name: &[u8]) -> bool {
        let Some((name, at)) = self.times.remove_entry(name) else {
            return false;
        };
        self.order.remove(&(at, name));
        true
    }

    fn soonest(&self) -> Option<u64> {
        self.order.first().map(|&(at, _)| at)
    }

    /// Whether all of `len` names have an expiry, and all have expired by
    /// `now`.
    fn all_expired(&self, len: usize, now: u64) -> bool {
        self.times.len() == len && self.order.last().is_some_and(|&(at, _)| at <= now)
    }

    /// Forget the soonest name if it has expired by `now`, and return it.
    fn pop_expired(&mut self, now: u64) -> Option<Bytes> {
        match self.order.first() {
            Some(&(at, _)) if at <= now => {}
            _ => return None,
        }
        let (_, name) = self.order.pop_first().expect("seen above");
        self.times.remove(&name);
        Some(name)
    }
}

impl TableHash {
    fn update_template_for_write(&mut self, field_len: usize, value_len: usize, is_new: bool) {
        match self.extra.as_ref() {
            Some(HashExtra::Template(TemplateEncoding::Array)) if is_new => {
                self.extra = None;
            }
            Some(HashExtra::Template(TemplateEncoding::Listpack))
                if field_len > HASH_LISTPACK_MAX_VALUE
                    || value_len > HASH_LISTPACK_MAX_VALUE
                    || (is_new && self.fields.len() >= HASH_LISTPACK_MAX_ENTRIES) =>
            {
                self.extra = None;
            }
            _ => {}
        }
    }

    fn ensure_expiring(&mut self) -> &mut Expiring {
        if !matches!(self.extra, Some(HashExtra::Expiring(_))) {
            self.extra = Some(HashExtra::Expiring(Expiring::default()));
        }
        match self.extra.as_mut() {
            Some(HashExtra::Expiring(expiring)) => expiring,
            _ => unreachable!("just set to Expiring"),
        }
    }
}

impl Hash {
    pub fn new() -> Hash {
        Hash::default()
    }

    /// Build a hash for `HIMPORT SET` from `fields` and `values` (same length).
    pub fn from_template(fields: &[Bytes], values: &[Bytes], copy_value: fn(&[u8]) -> Bytes) -> Hash {
        let mut fits_listpack = fields.len() <= HASH_LISTPACK_MAX_ENTRIES;
        let mut total_bytes = 0usize;
        for (field, value) in fields.iter().zip(values) {
            if fits_listpack && (field.len() > HASH_LISTPACK_MAX_VALUE || value.len() > HASH_LISTPACK_MAX_VALUE) {
                fits_listpack = false;
            }
            total_bytes += 2 + field.len() + value.len();
        }
        if fits_listpack && fields.len() <= SMALL_HASH_MAX_ENTRIES {
            let mut small = SmallHash {
                buf: Vec::with_capacity(total_bytes),
                len: 0,
                template: TemplateEncoding::Listpack,
            };
            for (field, value) in fields.iter().zip(values) {
                if let Some((_, vstart, vend)) = small.find(field) {
                    small.update_at(vstart, vend, value);
                } else {
                    small.push_unchecked(field, value);
                }
            }
            return Hash { repr: HashRepr::Small(small) };
        }
        let mut map = HashMap::with_capacity(fields.len());
        for (field, value) in fields.iter().zip(values) {
            map.insert(field.clone(), copy_value(value));
        }
        let template = if fits_listpack {
            TemplateEncoding::Listpack
        } else {
            TemplateEncoding::Array
        };
        Hash {
            repr: HashRepr::Table(Box::new(TableHash {
                fields: map,
                extra: Some(HashExtra::Template(template)),
            })),
        }
    }

    #[inline]
    pub fn len(&self) -> usize {
        match &self.repr {
            HashRepr::Small(small) => usize::from(small.len),
            HashRepr::Table(table) => table.fields.len(),
        }
    }

    #[inline]
    pub fn is_empty(&self) -> bool {
        self.len() == 0
    }

    #[inline]
    pub fn is_small(&self) -> bool {
        matches!(self.repr, HashRepr::Small(_))
    }

    #[inline]
    pub fn is_table(&self) -> bool {
        matches!(self.repr, HashRepr::Table(_))
    }

    #[inline]
    pub(crate) fn small_buf_len(&self) -> Option<usize> {
        match &self.repr {
            HashRepr::Small(small) => Some(small.buf.len()),
            HashRepr::Table(_) => None,
        }
    }

    #[inline]
    pub fn contains_key(&self, field: &[u8]) -> bool {
        match &self.repr {
            HashRepr::Small(small) => small.find(field).is_some(),
            HashRepr::Table(table) => table.fields.contains_key(field),
        }
    }

    #[inline]
    pub fn get(&self, field: &[u8]) -> Option<&[u8]> {
        match &self.repr {
            HashRepr::Small(small) => small.get(field),
            HashRepr::Table(table) => table.fields.get(field).map(Bytes::as_ref),
        }
    }

    #[inline]
    pub fn get_bytes(&self, field: &[u8]) -> Option<Bytes> {
        match &self.repr {
            HashRepr::Small(small) => small.get(field).map(Bytes::copy_from_slice),
            HashRepr::Table(table) => table.fields.get(field).cloned(),
        }
    }

    /// The templated encoding of this hash, if it still has one.
    pub fn template_encoding(&self) -> TemplateEncoding {
        match &self.repr {
            HashRepr::Small(small) => small.template,
            HashRepr::Table(table) => match table.extra.as_ref() {
                Some(HashExtra::Template(template)) => *template,
                _ => TemplateEncoding::None,
            },
        }
    }

    fn expiring(&self) -> Option<&Expiring> {
        match &self.repr {
            HashRepr::Small(_) => None,
            HashRepr::Table(table) => match table.extra.as_ref() {
                Some(HashExtra::Expiring(expiring)) => Some(expiring),
                _ => None,
            },
        }
    }

    fn expiring_mut(&mut self) -> Option<&mut Expiring> {
        match &mut self.repr {
            HashRepr::Small(_) => None,
            HashRepr::Table(table) => match table.extra.as_mut() {
                Some(HashExtra::Expiring(expiring)) => Some(expiring),
                _ => None,
            },
        }
    }

    fn promote_to_table(&mut self, extra_cap: usize) -> &mut TableHash {
        if matches!(self.repr, HashRepr::Small(_)) {
            let HashRepr::Small(small) = std::mem::take(&mut self.repr) else {
                unreachable!()
            };
            self.repr = HashRepr::Table(small.into_table(extra_cap));
        }
        match &mut self.repr {
            HashRepr::Table(table) => table,
            HashRepr::Small(_) => unreachable!(),
        }
    }

    /// Set `field` to `value` from borrowed slices without allocating `Bytes`
    /// while the hash remains compact. Returns `true` if `field` was new and
    /// `false` if an existing field was overwritten.
    ///
    /// An existing field keeps its stored name and its expiry: a caller that
    /// overwrites as `HSET` does clears it with [`Hash::persist`].
    pub fn set_slice(&mut self, field: &[u8], value: &[u8]) -> bool {
        if let HashRepr::Small(small) = &mut self.repr {
            if let Some((_, vstart, vend)) = small.find(field) {
                if value.len() <= SMALL_HASH_MAX_VALUE {
                    small.update_at(vstart, vend, value);
                    return false;
                }
            } else if usize::from(small.len) < SMALL_HASH_MAX_ENTRIES
                && field.len() <= SMALL_HASH_MAX_VALUE
                && value.len() <= SMALL_HASH_MAX_VALUE
            {
                small.push_unchecked(field, value);
                return true;
            }
            // Exceeds compact limits: promote to Table.
            let table = self.promote_to_table(1);
            return Self::table_set_slice(table, field, value);
        }
        match &mut self.repr {
            HashRepr::Table(table) => Self::table_set_slice(table, field, value),
            HashRepr::Small(_) => unreachable!(),
        }
    }

    fn table_set_slice(table: &mut TableHash, field: &[u8], value: &[u8]) -> bool {
        if let Some(slot) = table.fields.get_mut(field) {
            *slot = Bytes::copy_from_slice(value);
            table.update_template_for_write(field.len(), value.len(), false);
            false
        } else {
            table.update_template_for_write(field.len(), value.len(), true);
            table
                .fields
                .insert(Bytes::copy_from_slice(field), Bytes::copy_from_slice(value));
            true
        }
    }

    /// Set `field` to `value` and return the value it had. An existing
    /// field keeps the name it was stored with and its expiry: a caller
    /// that overwrites as `HSET` does clears it with [`Hash::persist`].
    pub fn insert(&mut self, field: Bytes, value: Bytes) -> Option<Bytes> {
        if let HashRepr::Small(small) = &mut self.repr {
            if let Some((_, vstart, vend)) = small.find(&field) {
                if value.len() <= SMALL_HASH_MAX_VALUE {
                    let old = Bytes::copy_from_slice(&small.buf[vstart..vend]);
                    small.update_at(vstart, vend, &value);
                    return Some(old);
                }
            } else if usize::from(small.len) < SMALL_HASH_MAX_ENTRIES
                && field.len() <= SMALL_HASH_MAX_VALUE
                && value.len() <= SMALL_HASH_MAX_VALUE
            {
                small.push_unchecked(&field, &value);
                return None;
            }
            let table = self.promote_to_table(1);
            return Self::table_insert(table, field, value);
        }
        match &mut self.repr {
            HashRepr::Table(table) => Self::table_insert(table, field, value),
            HashRepr::Small(_) => unreachable!(),
        }
    }

    fn table_insert(table: &mut TableHash, field: Bytes, value: Bytes) -> Option<Bytes> {
        let is_new = !table.fields.contains_key(&field);
        table.update_template_for_write(field.len(), value.len(), is_new);
        table.fields.insert(field, value)
    }

    /// Remove `field`, and its expiry with it. Returns its value.
    pub fn remove(&mut self, field: &[u8]) -> Option<Bytes> {
        match &mut self.repr {
            HashRepr::Small(small) => small.remove(field),
            HashRepr::Table(table) => {
                let value = table.fields.remove(field)?;
                if should_shrink(table.fields.len(), table.fields.capacity()) {
                    table.fields.shrink_to(table.fields.len() * 2);
                }
                match table.extra.as_mut() {
                    Some(HashExtra::Expiring(expiring)) => {
                        expiring.clear(field);
                    }
                    Some(HashExtra::Template(TemplateEncoding::Array)) => {
                        table.extra = None;
                    }
                    _ => {}
                }
                Some(value)
            }
        }
    }

    pub fn iter(&self) -> HashIter<'_> {
        match &self.repr {
            HashRepr::Small(small) => HashIter::Small { buf: &small.buf, pos: 0 },
            HashRepr::Table(table) => HashIter::Table(table.fields.iter()),
        }
    }

    pub fn keys(&self) -> impl Iterator<Item = BorrowedBytes<'_>> {
        self.iter().map(|(field, _)| field)
    }

    pub fn values(&self) -> impl Iterator<Item = BorrowedBytes<'_>> {
        self.iter().map(|(_, value)| value)
    }

    /// Whether a field of this hash was ever given an expiry, whether or
    /// not any has one now.
    pub fn tracks_expiry(&self) -> bool {
        self.expiring().is_some()
    }

    /// Note that this hash has held a field with an expiry, without giving
    /// one to any field: what `RESTORE` and a snapshot bring back.
    pub fn track_expiry(&mut self) {
        let table = self.promote_to_table(0);
        let _ = table.ensure_expiring();
    }

    /// The time `field` expires at, if it has one.
    pub fn expiry_of(&self, field: &[u8]) -> Option<u64> {
        self.expiring()?.times.get(field).copied()
    }

    /// Make `field` expire at `at`. Returns false, and does nothing, if
    /// there is no such field.
    pub fn set_expiry(&mut self, field: &[u8], at: u64) -> bool {
        if !self.contains_key(field) {
            return false;
        }
        let table = self.promote_to_table(0);
        let Some((name, _)) = table.fields.get_key_value(field) else {
            return false;
        };
        let name = name.clone();
        table.ensure_expiring().set(&name, at);
        true
    }

    /// Take away `field`'s expiry. Returns whether it had one.
    pub fn persist(&mut self, field: &[u8]) -> bool {
        self.expiring_mut().is_some_and(|expiring| expiring.clear(field))
    }

    /// The soonest time a field expires at, if any field has an expiry.
    pub fn soonest_expiry(&self) -> Option<u64> {
        self.expiring()?.soonest()
    }

    /// Whether some field has expired by `now` and is still here.
    pub fn has_expired(&self, now: u64) -> bool {
        self.soonest_expiry().is_some_and(|at| at <= now)
    }

    /// Whether every field has expired by `now`: the hash is as good as
    /// gone.
    pub fn all_expired(&self, now: u64) -> bool {
        let len = self.len();
        self.expiring().is_some_and(|expiring| expiring.all_expired(len, now))
    }

    /// Remove up to `limit` of the fields that have expired by `now`,
    /// soonest first, and return their names.
    pub fn take_expired(&mut self, now: u64, limit: usize) -> Vec<Bytes> {
        let mut taken = Vec::new();
        let HashRepr::Table(table) = &mut self.repr else {
            return taken;
        };
        let Some(HashExtra::Expiring(expiring)) = table.extra.as_mut() else {
            return taken;
        };
        while taken.len() < limit {
            let Some(name) = expiring.pop_expired(now) else {
                break;
            };
            table.fields.remove(&name);
            taken.push(name);
        }
        if should_shrink(table.fields.len(), table.fields.capacity()) {
            table.fields.shrink_to(table.fields.len() * 2);
        }
        taken
    }

    /// The fields that have an expiry, with it, soonest first.
    pub fn expiries(&self) -> impl Iterator<Item = (&Bytes, u64)> {
        self.expiring().into_iter().flat_map(|expiring| expiring.order.iter().map(|(at, name)| (name, *at)))
    }

    /// Number of fields that have an expiry.
    pub fn expiring_len(&self) -> usize {
        self.expiring().map_or(0, |expiring| expiring.times.len())
    }
}

pub enum HashIter<'a> {
    Small { buf: &'a [u8], pos: usize },
    Table(std::collections::hash_map::Iter<'a, Bytes, Bytes>),
}

impl<'a> Iterator for HashIter<'a> {
    type Item = (BorrowedBytes<'a>, BorrowedBytes<'a>);

    #[inline]
    fn next(&mut self) -> Option<Self::Item> {
        match self {
            HashIter::Small { buf, pos } => {
                if *pos >= buf.len() {
                    return None;
                }
                let flen = usize::from(buf[*pos]);
                let fstart = *pos + 1;
                let fend = fstart + flen;
                let vlen = usize::from(buf[fend]);
                let vstart = fend + 1;
                let vend = vstart + vlen;
                *pos = vend;
                Some((
                    BorrowedBytes::Slice(&buf[fstart..fend]),
                    BorrowedBytes::Slice(&buf[vstart..vend]),
                ))
            }
            HashIter::Table(iter) => iter
                .next()
                .map(|(k, v)| (BorrowedBytes::Bytes(k), BorrowedBytes::Bytes(v))),
        }
    }
}

/// Equal fields, equal expiries, and the same answer to
/// [`Hash::tracks_expiry`].
impl PartialEq for Hash {
    fn eq(&self, other: &Hash) -> bool {
        self.len() == other.len()
            && self.tracks_expiry() == other.tracks_expiry()
            && self.expiring().map(|expiring| &expiring.times)
                == other.expiring().map(|expiring| &expiring.times)
            && self.iter().all(|(field, value)| other.get(&field) == Some(value.as_bytes()))
    }
}

impl std::fmt::Debug for Hash {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        struct Fields<'a>(&'a Hash);
        impl std::fmt::Debug for Fields<'_> {
            fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
                f.debug_map().entries(self.0.iter()).finish()
            }
        }
        match self.expiring() {
            None => Fields(self).fmt(f),
            Some(expiring) => f
                .debug_struct("Hash")
                .field("fields", &Fields(self))
                .field("expiring", &expiring.times)
                .finish(),
        }
    }
}

impl From<HashMap<Bytes, Bytes>> for Hash {
    fn from(fields: HashMap<Bytes, Bytes>) -> Hash {
        if fields.len() <= SMALL_HASH_MAX_ENTRIES
            && fields
                .iter()
                .all(|(k, v)| k.len() <= SMALL_HASH_MAX_VALUE && v.len() <= SMALL_HASH_MAX_VALUE)
        {
            let total: usize = fields.iter().map(|(k, v)| 2 + k.len() + v.len()).sum();
            let mut small = SmallHash {
                buf: Vec::with_capacity(total),
                len: 0,
                template: TemplateEncoding::None,
            };
            for (k, v) in &fields {
                small.push_unchecked(k, v);
            }
            return Hash { repr: HashRepr::Small(small) };
        }
        Hash {
            repr: HashRepr::Table(Box::new(TableHash { fields, extra: None })),
        }
    }
}

impl<const N: usize> From<[(Bytes, Bytes); N]> for Hash {
    fn from(fields: [(Bytes, Bytes); N]) -> Hash {
        fields.into_iter().collect()
    }
}

impl FromIterator<(Bytes, Bytes)> for Hash {
    fn from_iter<I: IntoIterator<Item = (Bytes, Bytes)>>(fields: I) -> Hash {
        let mut hash = Hash::new();
        hash.extend(fields);
        hash
    }
}

impl Extend<(Bytes, Bytes)> for Hash {
    fn extend<I: IntoIterator<Item = (Bytes, Bytes)>>(&mut self, fields: I) {
        for (field, value) in fields {
            self.insert(field, value);
        }
    }
}

impl<'a> IntoIterator for &'a Hash {
    type Item = (BorrowedBytes<'a>, BorrowedBytes<'a>);
    type IntoIter = HashIter<'a>;

    fn into_iter(self) -> Self::IntoIter {
        self.iter()
    }
}

// ---------------------------------------------------------------------------
// Sets
// ---------------------------------------------------------------------------

const SET_INTSET_MAX_ENTRIES: usize = 512;
const SMALL_SET_MAX_ENTRIES: usize = 64;
const SMALL_SET_MAX_VALUE: usize = 64;

/// Boxed full hash-table representation of a [`Set`]: dense vector of members
/// paired with a map from member to position so `SPOP` and `SRANDMEMBER` stay
/// O(1), plus optional per-member expiry tracking.
#[derive(Clone, Default)]
struct TableSet {
    members: Vec<Bytes>,
    positions: HashMap<Bytes, usize, crate::xxh3::RandomXxh3>,
    /// `None` until a member is first given an expiry, and kept from then
    /// on, even when no member has one any more: Redis's encoding of a
    /// small set (`listpackex`) records the same history.
    expiring: Option<Box<Expiring>>,
}

impl TableSet {
    fn with_capacity(capacity: usize) -> Box<TableSet> {
        Box::new(TableSet {
            members: Vec::with_capacity(capacity),
            positions: HashMap::with_capacity_and_hasher(
                capacity,
                crate::xxh3::RandomXxh3::default(),
            ),
            expiring: None,
        })
    }

    fn insert(&mut self, member: Bytes) -> bool {
        match self.positions.entry(member) {
            std::collections::hash_map::Entry::Occupied(_) => false,
            std::collections::hash_map::Entry::Vacant(slot) => {
                self.members.push(slot.key().clone());
                slot.insert(self.members.len() - 1);
                true
            }
        }
    }

    fn insert_slice(&mut self, member: &[u8]) -> bool {
        if self.positions.contains_key(member) {
            return false;
        }
        let owned = Bytes::copy_from_slice(member);
        let idx = self.members.len();
        self.members.push(owned.clone());
        self.positions.insert(owned, idx);
        true
    }

    fn detach(&mut self, position: usize) -> Bytes {
        let member = self.members.swap_remove(position);
        if let Some(moved) = self.members.get(position) {
            if let Some(slot) = self.positions.get_mut(moved) {
                *slot = position;
            }
        }
        if should_shrink(self.members.len(), self.members.capacity()) {
            self.members.shrink_to(self.members.len() * 2);
        }
        if should_shrink(self.positions.len(), self.positions.capacity()) {
            self.positions.shrink_to(self.positions.len() * 2);
        }
        member
    }
}

#[inline]
fn small_set_find(buf: &[u8], member: &[u8]) -> Option<(usize, usize)> {
    if member.len() > SMALL_SET_MAX_VALUE {
        return None;
    }
    let mut pos = 0;
    while pos < buf.len() {
        let mlen = usize::from(buf[pos]);
        let start = pos + 1;
        let end = start + mlen;
        if mlen == member.len() && &buf[start..end] == member {
            return Some((pos, end));
        }
        pos = end;
    }
    None
}

#[inline]
fn small_set_nth(buf: &[u8], len: u16, position: usize) -> Option<(usize, usize)> {
    if position >= usize::from(len) {
        return None;
    }
    let mut pos = 0;
    for _ in 0..position {
        let mlen = usize::from(buf[pos]);
        pos += 1 + mlen;
    }
    let mlen = usize::from(buf[pos]);
    Some((pos, pos + 1 + mlen))
}

#[inline]
fn small_set_push(buf: &mut Vec<u8>, len: &mut u16, member: &[u8]) {
    debug_assert!(member.len() <= SMALL_SET_MAX_VALUE);
    debug_assert!(usize::from(*len) < SMALL_SET_MAX_ENTRIES);
    buf.reserve(1 + member.len());
    buf.push(member.len() as u8);
    buf.extend_from_slice(member);
    *len += 1;
}

/// 3-tier compact internal representation of [`Set`].
///
/// Inline fields on `Small` allow rustc to place the enum discriminant into
/// the padding next to `len`, keeping `size_of::<Set>() == 32`.
#[derive(Clone)]
enum SetRepr {
    /// Sorted unique canonical base-10 `i64` members (`len <= 512`, no expiry).
    IntSet(Vec<i64>),
    /// Contiguous length-prefixed `(len: u8, bytes)` flat buffer (`len <= 64`,
    /// every member `<= 64` bytes, no expiry).
    Small { buf: Vec<u8>, len: u16 },
    /// Full hash-table representation (boxed).
    Table(Box<TableSet>),
}

impl Default for SetRepr {
    #[inline]
    fn default() -> SetRepr {
        SetRepr::IntSet(Vec::new())
    }
}

/// An unordered set of distinct members.
///
/// Stored in three compact tiers that promote transparently:
/// 1. `IntSet`: sorted `Vec<i64>` (`len <= 512`, all canonical base-10 `i64`,
///    no member expiry) — 8 bytes/element, zero `Bytes` heap allocations.
/// 2. `Small`: single flat length-prefixed `Vec<u8>` (`len <= 64`, every
///    member `<= 64` bytes, no member expiry) — zero per-member allocations.
/// 3. `Table`: boxed dense `Vec<Bytes>` + `HashMap<Bytes, usize, RandomXxh3>`
///    with optional per-member expiry tracking (`SPOP`/`SRANDMEMBER` O(1)).
#[derive(Clone, Default)]
pub struct Set {
    repr: SetRepr,
}

impl Set {
    pub fn new() -> Set {
        Set::default()
    }

    pub fn with_capacity(_capacity: usize) -> Set {
        Set::default()
    }

    /// Build a set directly from strictly ascending, unique integers (as read
    /// from an RDB `intset` payload).
    pub(crate) fn from_sorted_ints(ints: Vec<i64>) -> Set {
        if ints.len() <= SET_INTSET_MAX_ENTRIES {
            return Set { repr: SetRepr::IntSet(ints) };
        }
        let mut table = TableSet::with_capacity(ints.len());
        for n in ints {
            let formatted = IntBuf::format(n);
            table.insert_slice(formatted.as_bytes());
        }
        Set { repr: SetRepr::Table(table) }
    }

    #[inline]
    pub fn len(&self) -> usize {
        match &self.repr {
            SetRepr::IntSet(ints) => ints.len(),
            SetRepr::Small { len, .. } => usize::from(*len),
            SetRepr::Table(table) => table.members.len(),
        }
    }

    #[inline]
    pub fn is_empty(&self) -> bool {
        self.len() == 0
    }

    #[inline]
    pub fn is_intset(&self) -> bool {
        matches!(self.repr, SetRepr::IntSet(_))
    }

    #[inline]
    pub fn is_small(&self) -> bool {
        matches!(self.repr, SetRepr::Small { .. })
    }

    #[inline]
    pub fn is_table(&self) -> bool {
        matches!(self.repr, SetRepr::Table(_))
    }

    #[inline]
    pub(crate) fn as_intset(&self) -> Option<&[i64]> {
        match &self.repr {
            SetRepr::IntSet(ints) => Some(ints.as_slice()),
            _ => None,
        }
    }

    #[inline]
    pub(crate) fn small_buf_len(&self) -> Option<usize> {
        match &self.repr {
            SetRepr::Small { buf, .. } => Some(buf.len()),
            _ => None,
        }
    }

    #[inline]
    pub fn contains(&self, member: &[u8]) -> bool {
        match &self.repr {
            SetRepr::IntSet(ints) => {
                crate::engine::parse_i64(member).is_some_and(|n| ints.binary_search(&n).is_ok())
            }
            SetRepr::Small { buf, .. } => small_set_find(buf, member).is_some(),
            SetRepr::Table(table) => table.positions.contains_key(member),
        }
    }

    fn promote_to_table(&mut self, extra_cap: usize) -> &mut TableSet {
        match std::mem::take(&mut self.repr) {
            SetRepr::IntSet(ints) => {
                let mut table = TableSet::with_capacity(ints.len() + extra_cap);
                for n in ints {
                    let formatted = IntBuf::format(n);
                    let owned = Bytes::copy_from_slice(formatted.as_bytes());
                    let idx = table.members.len();
                    table.members.push(owned.clone());
                    table.positions.insert(owned, idx);
                }
                self.repr = SetRepr::Table(table);
            }
            SetRepr::Small { buf, len } => {
                let mut table = TableSet::with_capacity(usize::from(len) + extra_cap);
                let mut pos = 0;
                while pos < buf.len() {
                    let mlen = usize::from(buf[pos]);
                    let start = pos + 1;
                    let end = start + mlen;
                    let owned = Bytes::copy_from_slice(&buf[start..end]);
                    let idx = table.members.len();
                    table.members.push(owned.clone());
                    table.positions.insert(owned, idx);
                    pos = end;
                }
                self.repr = SetRepr::Table(table);
            }
            SetRepr::Table(table) => {
                self.repr = SetRepr::Table(table);
            }
        }
        match &mut self.repr {
            SetRepr::Table(table) => table,
            _ => unreachable!(),
        }
    }

    fn promote_intset_to_small(&mut self, new_member: &[u8]) {
        let SetRepr::IntSet(ints) = std::mem::take(&mut self.repr) else {
            unreachable!()
        };
        let mut buf = Vec::with_capacity(ints.len() * 8 + 1 + new_member.len());
        let mut len = 0u16;
        for n in ints {
            let formatted = IntBuf::format(n);
            small_set_push(&mut buf, &mut len, formatted.as_bytes());
        }
        small_set_push(&mut buf, &mut len, new_member);
        self.repr = SetRepr::Small { buf, len };
    }

    /// Add `member`. Returns true if it was not already present.
    pub fn insert(&mut self, member: Bytes) -> bool {
        match &mut self.repr {
            SetRepr::IntSet(ints) => {
                if let Some(n) = crate::engine::parse_i64(&member) {
                    match ints.binary_search(&n) {
                        Ok(_) => return false,
                        Err(pos) => {
                            if ints.len() < SET_INTSET_MAX_ENTRIES {
                                ints.insert(pos, n);
                                return true;
                            }
                            let table = self.promote_to_table(1);
                            return table.insert(member);
                        }
                    }
                }
                if ints.len() < SMALL_SET_MAX_ENTRIES && member.len() <= SMALL_SET_MAX_VALUE {
                    self.promote_intset_to_small(&member);
                    true
                } else {
                    let table = self.promote_to_table(1);
                    table.insert(member)
                }
            }
            SetRepr::Small { buf, len } => {
                if small_set_find(buf, &member).is_some() {
                    return false;
                }
                if usize::from(*len) < SMALL_SET_MAX_ENTRIES && member.len() <= SMALL_SET_MAX_VALUE
                {
                    small_set_push(buf, len, &member);
                    true
                } else {
                    let table = self.promote_to_table(1);
                    table.insert(member)
                }
            }
            SetRepr::Table(table) => table.insert(member),
        }
    }

    /// Add `member` from a borrowed slice, allocating a `Bytes` only when
    /// stored in `Table` and not already present. Returns true if it was not
    /// already present.
    pub fn insert_slice(&mut self, member: &[u8]) -> bool {
        match &mut self.repr {
            SetRepr::IntSet(ints) => {
                if let Some(n) = crate::engine::parse_i64(member) {
                    match ints.binary_search(&n) {
                        Ok(_) => return false,
                        Err(pos) => {
                            if ints.len() < SET_INTSET_MAX_ENTRIES {
                                ints.insert(pos, n);
                                return true;
                            }
                            let table = self.promote_to_table(1);
                            return table.insert_slice(member);
                        }
                    }
                }
                if ints.len() < SMALL_SET_MAX_ENTRIES && member.len() <= SMALL_SET_MAX_VALUE {
                    self.promote_intset_to_small(member);
                    true
                } else {
                    let table = self.promote_to_table(1);
                    table.insert_slice(member)
                }
            }
            SetRepr::Small { buf, len } => {
                if small_set_find(buf, member).is_some() {
                    return false;
                }
                if usize::from(*len) < SMALL_SET_MAX_ENTRIES && member.len() <= SMALL_SET_MAX_VALUE
                {
                    small_set_push(buf, len, member);
                    true
                } else {
                    let table = self.promote_to_table(1);
                    table.insert_slice(member)
                }
            }
            SetRepr::Table(table) => table.insert_slice(member),
        }
    }

    /// Remove `member`, and its expiry with it. Returns true if it was
    /// present.
    pub fn remove(&mut self, member: &[u8]) -> bool {
        match &mut self.repr {
            SetRepr::IntSet(ints) => {
                let Some(n) = crate::engine::parse_i64(member) else {
                    return false;
                };
                let Ok(pos) = ints.binary_search(&n) else {
                    return false;
                };
                ints.remove(pos);
                if should_shrink(ints.len(), ints.capacity()) {
                    ints.shrink_to(ints.len() * 2);
                }
                true
            }
            SetRepr::Small { buf, len } => {
                let Some((pos, end)) = small_set_find(buf, member) else {
                    return false;
                };
                let total = buf.len();
                buf.copy_within(end..total, pos);
                buf.truncate(total - (end - pos));
                *len -= 1;
                if should_shrink(buf.len(), buf.capacity()) {
                    buf.shrink_to(buf.len() * 2);
                }
                true
            }
            SetRepr::Table(table) => match table.positions.remove(member) {
                Some(position) => {
                    table.detach(position);
                    if let Some(expiring) = table.expiring.as_mut() {
                        expiring.clear(member);
                    }
                    true
                }
                None => false,
            },
        }
    }

    /// The member at `position` (0 <= position < len). Positions are dense but
    /// carry no meaning, and change as members are removed.
    pub fn get(&self, position: usize) -> Option<Bytes> {
        match &self.repr {
            SetRepr::IntSet(ints) => ints
                .get(position)
                .map(|&n| Bytes::copy_from_slice(IntBuf::format(n).as_bytes())),
            SetRepr::Small { buf, len } => {
                let (pos, end) = small_set_nth(buf, *len, position)?;
                Some(Bytes::copy_from_slice(&buf[pos + 1..end]))
            }
            SetRepr::Table(table) => table.members.get(position).cloned(),
        }
    }

    /// Remove and return the member at `position`. Panics if `position` is out
    /// of range.
    pub fn swap_remove(&mut self, position: usize) -> Bytes {
        match &mut self.repr {
            SetRepr::IntSet(ints) => {
                let n = ints.remove(position);
                if should_shrink(ints.len(), ints.capacity()) {
                    ints.shrink_to(ints.len() * 2);
                }
                Bytes::copy_from_slice(IntBuf::format(n).as_bytes())
            }
            SetRepr::Small { buf, len } => {
                let (pos, end) = small_set_nth(buf, *len, position)
                    .expect("set swap_remove position out of range");
                let member = Bytes::copy_from_slice(&buf[pos + 1..end]);
                let total = buf.len();
                buf.copy_within(end..total, pos);
                buf.truncate(total - (end - pos));
                *len -= 1;
                if should_shrink(buf.len(), buf.capacity()) {
                    buf.shrink_to(buf.len() * 2);
                }
                member
            }
            SetRepr::Table(table) => {
                let member = table.detach(position);
                table.positions.remove(&member);
                if let Some(expiring) = table.expiring.as_mut() {
                    expiring.clear(&member);
                }
                member
            }
        }
    }

    /// The members, in no particular order.
    pub fn iter(&self) -> SetIter<'_> {
        match &self.repr {
            SetRepr::IntSet(ints) => SetIter::IntSet(ints.iter()),
            SetRepr::Small { buf, .. } => SetIter::Small { buf, pos: 0 },
            SetRepr::Table(table) => SetIter::Table(table.members.iter()),
        }
    }

    /// Whether a member of this set was ever given an expiry, whether or
    /// not any has one now.
    pub fn tracks_expiry(&self) -> bool {
        matches!(&self.repr, SetRepr::Table(table) if table.expiring.is_some())
    }

    /// Note that this set has held a member with an expiry, without giving
    /// one to any member: what `RESTORE` and a snapshot bring back.
    pub fn track_expiry(&mut self) {
        let table = self.promote_to_table(0);
        table.expiring.get_or_insert_with(Box::default);
    }

    /// The time `member` expires at, if it has one.
    pub fn expiry_of(&self, member: &[u8]) -> Option<u64> {
        match &self.repr {
            SetRepr::Table(table) => table.expiring.as_ref()?.times.get(member).copied(),
            _ => None,
        }
    }

    /// Make `member` expire at `at`. Returns false, and does nothing, if
    /// there is no such member.
    pub fn set_expiry(&mut self, member: &[u8], at: u64) -> bool {
        if !self.contains(member) {
            return false;
        }
        let table = self.promote_to_table(0);
        let Some((name, _)) = table.positions.get_key_value(member) else {
            return false;
        };
        table.expiring.get_or_insert_with(Box::default).set(name, at);
        true
    }

    /// Take away `member`'s expiry. Returns whether it had one.
    pub fn persist(&mut self, member: &[u8]) -> bool {
        match &mut self.repr {
            SetRepr::Table(table) => table
                .expiring
                .as_mut()
                .is_some_and(|expiring| expiring.clear(member)),
            _ => false,
        }
    }

    /// The soonest time a member expires at, if any member has an expiry.
    pub fn soonest_expiry(&self) -> Option<u64> {
        match &self.repr {
            SetRepr::Table(table) => table.expiring.as_ref()?.soonest(),
            _ => None,
        }
    }

    /// Whether every member has expired by `now`: the set is as good as
    /// gone.
    pub fn all_expired(&self, now: u64) -> bool {
        match &self.repr {
            SetRepr::Table(table) => table
                .expiring
                .as_ref()
                .is_some_and(|expiring| expiring.all_expired(table.members.len(), now)),
            _ => false,
        }
    }

    /// Remove up to `limit` of the members that have expired by `now`,
    /// soonest first, and return them.
    pub fn take_expired(&mut self, now: u64, limit: usize) -> Vec<Bytes> {
        let mut taken = Vec::new();
        let SetRepr::Table(table) = &mut self.repr else {
            return taken;
        };
        while taken.len() < limit {
            let Some(member) = table
                .expiring
                .as_mut()
                .and_then(|expiring| expiring.pop_expired(now))
            else {
                break;
            };
            if let Some(position) = table.positions.remove(&member) {
                table.detach(position);
            }
            taken.push(member);
        }
        taken
    }

    /// The members that have an expiry, with it, soonest first.
    pub fn expiries(&self) -> impl Iterator<Item = (&Bytes, u64)> {
        let expiring = match &self.repr {
            SetRepr::Table(table) => table.expiring.as_deref(),
            _ => None,
        };
        expiring
            .into_iter()
            .flat_map(|expiring| expiring.order.iter().map(|(at, name)| (name, *at)))
    }

    /// Number of members that have an expiry.
    pub fn expiring_len(&self) -> usize {
        match &self.repr {
            SetRepr::Table(table) => table.expiring.as_ref().map_or(0, |e| e.times.len()),
            _ => 0,
        }
    }

    fn expiring_times(&self) -> Option<&HashMap<Bytes, u64>> {
        match &self.repr {
            SetRepr::Table(table) => table.expiring.as_ref().map(|e| &e.times),
            _ => None,
        }
    }
}

pub enum SetIter<'a> {
    IntSet(std::slice::Iter<'a, i64>),
    Small { buf: &'a [u8], pos: usize },
    Table(std::slice::Iter<'a, Bytes>),
}

impl<'a> Iterator for SetIter<'a> {
    type Item = SetMember<'a>;

    #[inline]
    fn next(&mut self) -> Option<Self::Item> {
        match self {
            SetIter::IntSet(iter) => iter
                .next()
                .map(|&n| SetMember(SetMemberInner::Int(IntBuf::format(n)))),
            SetIter::Small { buf, pos } => {
                if *pos >= buf.len() {
                    return None;
                }
                let mlen = usize::from(buf[*pos]);
                let start = *pos + 1;
                let end = start + mlen;
                *pos = end;
                Some(SetMember(SetMemberInner::Borrowed(&buf[start..end])))
            }
            SetIter::Table(iter) => iter.next().map(SetMember::from_bytes),
        }
    }
}

pub enum SetIntoIter {
    IntSet(std::vec::IntoIter<i64>),
    Small { buf: Vec<u8>, pos: usize },
    Table(std::vec::IntoIter<Bytes>),
}

impl Iterator for SetIntoIter {
    type Item = Bytes;

    #[inline]
    fn next(&mut self) -> Option<Bytes> {
        match self {
            SetIntoIter::IntSet(iter) => iter
                .next()
                .map(|n| Bytes::copy_from_slice(IntBuf::format(n).as_bytes())),
            SetIntoIter::Small { buf, pos } => {
                if *pos >= buf.len() {
                    return None;
                }
                let mlen = usize::from(buf[*pos]);
                let start = *pos + 1;
                let end = start + mlen;
                *pos = end;
                Some(Bytes::copy_from_slice(&buf[start..end]))
            }
            SetIntoIter::Table(iter) => iter.next(),
        }
    }
}

/// Equal members, equal expiries, and the same answer to
/// [`Set::tracks_expiry`].
impl PartialEq for Set {
    fn eq(&self, other: &Set) -> bool {
        self.len() == other.len()
            && self.tracks_expiry() == other.tracks_expiry()
            && self.expiring_times() == other.expiring_times()
            && self.iter().all(|member| other.contains(&member))
    }
}

impl std::fmt::Debug for Set {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        struct Members<'a>(&'a Set);
        impl std::fmt::Debug for Members<'_> {
            fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
                f.debug_set().entries(self.0.iter()).finish()
            }
        }
        match self.expiring_times() {
            None => Members(self).fmt(f),
            Some(times) => f
                .debug_struct("Set")
                .field("members", &Members(self))
                .field("expiring", times)
                .finish(),
        }
    }
}

impl Extend<Bytes> for Set {
    fn extend<I: IntoIterator<Item = Bytes>>(&mut self, members: I) {
        for member in members {
            self.insert(member);
        }
    }
}

impl FromIterator<Bytes> for Set {
    fn from_iter<I: IntoIterator<Item = Bytes>>(members: I) -> Set {
        let mut set = Set::new();
        set.extend(members);
        set
    }
}

impl<const N: usize> From<[Bytes; N]> for Set {
    fn from(members: [Bytes; N]) -> Set {
        members.into_iter().collect()
    }
}

impl IntoIterator for Set {
    type Item = Bytes;
    type IntoIter = SetIntoIter;

    fn into_iter(self) -> Self::IntoIter {
        match self.repr {
            SetRepr::IntSet(ints) => SetIntoIter::IntSet(ints.into_iter()),
            SetRepr::Small { buf, .. } => SetIntoIter::Small { buf, pos: 0 },
            SetRepr::Table(table) => SetIntoIter::Table(table.members.into_iter()),
        }
    }
}

impl<'a> IntoIterator for &'a Set {
    type Item = SetMember<'a>;
    type IntoIter = SetIter<'a>;

    fn into_iter(self) -> Self::IntoIter {
        self.iter()
    }
}

// Compile-time guarantees that compact encodings keep collection handles small.
const _: () = assert!(std::mem::size_of::<Hash>() <= 32);
const _: () = assert!(std::mem::size_of::<Set>() <= 32);
const _: () = assert!(std::mem::size_of::<Value>() <= 40);

// ---------------------------------------------------------------------------
// Sorted sets
// ---------------------------------------------------------------------------

/// No node: the end of a branch.
const NIL: u32 = u32::MAX;

/// One member of a sorted set, as a node of the order-statistic tree.
#[derive(Clone)]
struct Node {
    member: Bytes,
    score: f64,
    left: u32,
    right: u32,
    /// Nodes in the subtree rooted here, this one included.
    size: u32,
    /// Heap priority: every node's is at least its children's.
    priority: u32,
}

/// Where the (score, member) key `a` sorts relative to `b`. Scores compare
/// with `<` and `==`, so -0 and 0 tie and fall through to the member, as in
/// Redis. Scores are never NaN.
fn compare(a_score: f64, a_member: &[u8], b_score: f64, b_member: &[u8]) -> Ordering {
    if a_score < b_score {
        Ordering::Less
    } else if a_score > b_score {
        Ordering::Greater
    } else {
        a_member.cmp(b_member)
    }
}

/// A sorted set: unique members, each with a score, ordered by
/// (score, member).
///
/// The order lives in a treap (a binary search tree kept balanced by random
/// heap priorities) whose nodes count their subtree, so finding a member's
/// rank, the member at a rank, or the first member at a score are all
/// O(log n) expected, and walking on from there is O(1) amortised per
/// member. Nodes sit in one vector and link by index; a removed node's slot
/// is filled by the last node, so the vector stays dense.
#[derive(Clone)]
pub struct ZSet {
    scores: HashMap<Bytes, f64>,
    nodes: Vec<Node>,
    root: u32,
    /// State of the xorshift generator that draws priorities.
    seed: u64,
}

impl Default for ZSet {
    fn default() -> ZSet {
        ZSet {
            scores: HashMap::new(),
            nodes: Vec::new(),
            root: NIL,
            // Random per set, so no sequence of commands can be chosen to
            // unbalance the tree.
            seed: rand::random::<u64>() | 1,
        }
    }
}

impl ZSet {
    pub fn new() -> ZSet {
        ZSet::default()
    }

    pub fn len(&self) -> usize {
        self.scores.len()
    }

    pub fn is_empty(&self) -> bool {
        self.scores.is_empty()
    }

    /// Set `member`'s score. Returns true if the member is new. An existing
    /// member's score changes only if the new one differs (so -0 does not
    /// replace 0), and it keeps the name it was stored with: `member` is
    /// kept only when it is new. The score must not be NaN; callers reject NaN before it
    /// gets here.
    pub fn insert(&mut self, member: Bytes, score: f64) -> bool {
        debug_assert!(!score.is_nan());
        match self.scores.get_mut(&member) {
            Some(old) => {
                if *old != score {
                    let old_score = std::mem::replace(old, score);
                    let node = self.tree_remove(old_score, &member);
                    self.tree_insert(node.member, score);
                }
                false
            }
            None => {
                self.scores.insert(member.clone(), score);
                self.tree_insert(member, score);
                true
            }
        }
    }

    /// Remove `member`. Returns true if it was present.
    pub fn remove(&mut self, member: &[u8]) -> bool {
        let Some(score) = self.scores.remove(member) else {
            return false;
        };
        self.tree_remove(score, member);
        if should_shrink(self.scores.len(), self.scores.capacity()) {
            self.scores.shrink_to(self.scores.len() * 2);
        }
        true
    }

    pub fn score(&self, member: &[u8]) -> Option<f64> {
        self.scores.get(member).copied()
    }

    /// Add `delta` to `member`'s score (starting from 0 if absent) and return
    /// the new score, or `None` if the result would be NaN.
    pub fn incr(&mut self, member: Bytes, delta: f64) -> Option<f64> {
        let next = self.score(&member).unwrap_or(0.0) + delta;
        if next.is_nan() {
            return None;
        }
        self.insert(member, next);
        Some(next)
    }

    /// Zero-based position of `member` in ascending order. O(log n).
    pub fn rank(&self, member: &[u8]) -> Option<usize> {
        let score = self.score(member)?;
        let mut rank = 0;
        let mut at = self.root;
        while at != NIL {
            let node = &self.nodes[at as usize];
            match compare(score, member, node.score, &node.member) {
                Ordering::Less => at = node.left,
                Ordering::Equal => return Some(rank + self.size(node.left)),
                Ordering::Greater => {
                    rank += self.size(node.left) + 1;
                    at = node.right;
                }
            }
        }
        debug_assert!(false, "a member with a score is in the tree");
        None
    }

    /// How many members have a score below `score`, or at most `score` if
    /// `inclusive`: the rank of the first member past that bound. O(log n).
    pub fn count_below(&self, score: f64, inclusive: bool) -> usize {
        let mut count = 0;
        let mut at = self.root;
        while at != NIL {
            let node = &self.nodes[at as usize];
            if node.score < score || (inclusive && node.score == score) {
                count += self.size(node.left) + 1;
                at = node.right;
            } else {
                at = node.left;
            }
        }
        count
    }

    /// The lowest and the highest score, or `None` if the set is empty.
    /// O(log n), and nothing is allocated.
    pub fn score_bounds(&self) -> Option<(f64, f64)> {
        if self.root == NIL {
            return None;
        }
        let (mut low, mut high) = (self.root, self.root);
        while self.nodes[low as usize].left != NIL {
            low = self.nodes[low as usize].left;
        }
        while self.nodes[high as usize].right != NIL {
            high = self.nodes[high as usize].right;
        }
        Some((self.nodes[low as usize].score, self.nodes[high as usize].score))
    }

    /// How many members sort below `member` byte for byte, or at or below it
    /// if `inclusive`, found by member alone in O(log n). This is only
    /// meaningful when every member has the same score (see
    /// [`ZSet::score_bounds`]), because only then is the set in member
    /// order.
    pub fn count_members_below(&self, member: &[u8], inclusive: bool) -> usize {
        let mut count = 0;
        let mut at = self.root;
        while at != NIL {
            let node = &self.nodes[at as usize];
            let order = node.member.as_ref().cmp(member);
            if order == Ordering::Less || (inclusive && order == Ordering::Equal) {
                count += self.size(node.left) + 1;
                at = node.right;
            } else {
                at = node.left;
            }
        }
        count
    }

    /// The member kept in storage slot `slot`, with its score. The slots
    /// `0..len()` hold one member each, in no particular order, and stay put
    /// until the set is changed: a uniformly chosen slot is a uniformly
    /// chosen member, in O(1).
    pub fn slot(&self, slot: usize) -> Option<(&Bytes, f64)> {
        self.nodes.get(slot).map(|node| (&node.member, node.score))
    }

    /// Remove `member` and return the name it was stored under, with its
    /// score: what [`ZSet::remove`] does, for a caller that keeps the member
    /// somewhere else and so can reuse its allocation.
    pub fn take(&mut self, member: &[u8]) -> Option<(Bytes, f64)> {
        let score = self.scores.remove(member)?;
        let node = self.tree_remove(score, member);
        if should_shrink(self.scores.len(), self.scores.capacity()) {
            self.scores.shrink_to(self.scores.len() * 2);
        }
        Some((node.member, score))
    }

    /// Members with their scores in ascending (score, member) order.
    pub fn iter(&self) -> ZSetIter<'_> {
        self.range(0, self.len())
    }

    /// The members ranked `start..end` (zero-based, ascending, `end`
    /// clamped to the length), in either direction. Reaching the start costs
    /// O(log n); each member after that O(1) amortised.
    pub fn range(&self, start: usize, end: usize) -> ZSetIter<'_> {
        let end = end.min(self.len());
        if start >= end {
            return ZSetIter { set: self, front: Vec::new(), back: Vec::new(), remaining: 0 };
        }
        ZSetIter {
            set: self,
            front: self.path_to(start, false),
            back: self.path_to(end - 1, true),
            remaining: end - start,
        }
    }

    fn size(&self, at: u32) -> usize {
        if at == NIL {
            0
        } else {
            self.nodes[at as usize].size as usize
        }
    }

    fn update_size(&mut self, at: u32) {
        let node = &self.nodes[at as usize];
        let size = 1 + self.size(node.left) + self.size(node.right);
        self.nodes[at as usize].size = size as u32;
    }

    /// True if node `a` sorts before node `b`.
    fn less(&self, a: u32, b: u32) -> bool {
        let (a, b) = (&self.nodes[a as usize], &self.nodes[b as usize]);
        compare(a.score, &a.member, b.score, &b.member) == Ordering::Less
    }

    fn next_priority(&mut self) -> u32 {
        // xorshift64*
        self.seed ^= self.seed >> 12;
        self.seed ^= self.seed << 25;
        self.seed ^= self.seed >> 27;
        (self.seed.wrapping_mul(0x2545_f491_4f6c_dd1d) >> 32) as u32
    }

    /// The stack an iterator starts from to visit the member at `rank` and
    /// then those after it (or, if `reverse`, before it): the node at `rank`
    /// on top, under it the ancestors still to be visited.
    fn path_to(&self, mut rank: usize, reverse: bool) -> Vec<u32> {
        let mut stack = Vec::with_capacity(48);
        let mut at = self.root;
        while at != NIL {
            let node = &self.nodes[at as usize];
            let left = self.size(node.left);
            if rank < left {
                if !reverse {
                    stack.push(at);
                }
                at = node.left;
            } else if rank == left {
                stack.push(at);
                break;
            } else {
                if reverse {
                    stack.push(at);
                }
                rank -= left + 1;
                at = node.right;
            }
        }
        stack
    }

    fn tree_insert(&mut self, member: Bytes, score: f64) {
        let index = u32::try_from(self.nodes.len())
            .ok()
            .filter(|&index| index != NIL)
            .expect("a sorted set holds fewer than 2^32 - 1 members");
        let priority = self.next_priority();
        self.nodes.push(Node { member, score, left: NIL, right: NIL, size: 1, priority });
        self.root = self.insert_under(self.root, index);
    }

    /// Insert the detached node `new` into the subtree at `at`; returns the
    /// subtree's new root.
    fn insert_under(&mut self, at: u32, new: u32) -> u32 {
        if at == NIL {
            return new;
        }
        if self.nodes[new as usize].priority > self.nodes[at as usize].priority {
            let (left, right) = self.split(at, new);
            let node = &mut self.nodes[new as usize];
            node.left = left;
            node.right = right;
            self.update_size(new);
            return new;
        }
        if self.less(new, at) {
            let child = self.insert_under(self.nodes[at as usize].left, new);
            self.nodes[at as usize].left = child;
        } else {
            let child = self.insert_under(self.nodes[at as usize].right, new);
            self.nodes[at as usize].right = child;
        }
        self.nodes[at as usize].size += 1;
        at
    }

    /// Split the subtree at `at` into the nodes before `pivot` and those
    /// after it (`pivot` itself is not in the subtree).
    fn split(&mut self, at: u32, pivot: u32) -> (u32, u32) {
        if at == NIL {
            return (NIL, NIL);
        }
        if self.less(at, pivot) {
            let (left, right) = self.split(self.nodes[at as usize].right, pivot);
            self.nodes[at as usize].right = left;
            self.update_size(at);
            (at, right)
        } else {
            let (left, right) = self.split(self.nodes[at as usize].left, pivot);
            self.nodes[at as usize].left = right;
            self.update_size(at);
            (left, at)
        }
    }

    /// Join two subtrees, every node of `a` sorting before every node of `b`.
    fn merge(&mut self, a: u32, b: u32) -> u32 {
        if a == NIL {
            return b;
        }
        if b == NIL {
            return a;
        }
        if self.nodes[a as usize].priority > self.nodes[b as usize].priority {
            let right = self.merge(self.nodes[a as usize].right, b);
            self.nodes[a as usize].right = right;
            self.update_size(a);
            a
        } else {
            let left = self.merge(a, self.nodes[b as usize].left);
            self.nodes[b as usize].left = left;
            self.update_size(b);
            b
        }
    }

    /// Unlink the node with this key from the subtree at `at`, which must
    /// hold it; returns the subtree's new root and the node's index.
    fn remove_under(&mut self, at: u32, score: f64, member: &[u8]) -> (u32, u32) {
        let node = &self.nodes[at as usize];
        match compare(score, member, node.score, &node.member) {
            Ordering::Equal => (self.merge(node.left, node.right), at),
            Ordering::Less => {
                let (child, removed) = self.remove_under(node.left, score, member);
                self.nodes[at as usize].left = child;
                self.nodes[at as usize].size -= 1;
                (at, removed)
            }
            Ordering::Greater => {
                let (child, removed) = self.remove_under(node.right, score, member);
                self.nodes[at as usize].right = child;
                self.nodes[at as usize].size -= 1;
                (at, removed)
            }
        }
    }

    /// Take the node with this key, which must be present, out of the tree
    /// and out of the vector.
    fn tree_remove(&mut self, score: f64, member: &[u8]) -> Node {
        let (root, removed) = self.remove_under(self.root, score, member);
        self.root = root;
        // `swap_remove` moves the last node into the removed one's slot;
        // repoint the link that led to it first.
        let last = (self.nodes.len() - 1) as u32;
        if removed != last {
            if self.root == last {
                self.root = removed;
            } else {
                let mut at = self.root;
                loop {
                    let go_left = self.less(last, at);
                    let node = &mut self.nodes[at as usize];
                    let link = if go_left { &mut node.left } else { &mut node.right };
                    if *link == last {
                        *link = removed;
                        break;
                    }
                    at = *link;
                }
            }
        }
        let node = self.nodes.swap_remove(removed as usize);
        if should_shrink(self.nodes.len(), self.nodes.capacity()) {
            self.nodes.shrink_to(self.nodes.len() * 2);
        }
        node
    }
}

impl PartialEq for ZSet {
    fn eq(&self, other: &ZSet) -> bool {
        self.len() == other.len()
            && self.iter().zip(other.iter()).all(|((m1, s1), (m2, s2))| m1 == m2 && s1 == s2)
    }
}

impl std::fmt::Debug for ZSet {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_map().entries(self.iter()).finish()
    }
}

/// An iterator over a run of a sorted set's members by rank, with their
/// scores; see [`ZSet::range`].
pub struct ZSetIter<'a> {
    set: &'a ZSet,
    /// In-order traversal stacks for each end (see [`ZSet::path_to`]).
    front: Vec<u32>,
    back: Vec<u32>,
    remaining: usize,
}

impl<'a> ZSetIter<'a> {
    fn item(&self, at: u32) -> (&'a Bytes, f64) {
        let node = &self.set.nodes[at as usize];
        (&node.member, node.score)
    }
}

impl<'a> Iterator for ZSetIter<'a> {
    type Item = (&'a Bytes, f64);

    fn next(&mut self) -> Option<Self::Item> {
        if self.remaining == 0 {
            return None;
        }
        self.remaining -= 1;
        let at = self.front.pop()?;
        let mut child = self.set.nodes[at as usize].right;
        while child != NIL {
            self.front.push(child);
            child = self.set.nodes[child as usize].left;
        }
        Some(self.item(at))
    }

    fn size_hint(&self) -> (usize, Option<usize>) {
        (self.remaining, Some(self.remaining))
    }
}

impl DoubleEndedIterator for ZSetIter<'_> {
    fn next_back(&mut self) -> Option<Self::Item> {
        if self.remaining == 0 {
            return None;
        }
        self.remaining -= 1;
        let at = self.back.pop()?;
        let mut child = self.set.nodes[at as usize].left;
        while child != NIL {
            self.back.push(child);
            child = self.set.nodes[child as usize].right;
        }
        Some(self.item(at))
    }
}

impl ExactSizeIterator for ZSetIter<'_> {}

#[cfg(test)]
mod tests {
    use super::*;

    fn b(s: &'static str) -> Bytes {
        Bytes::from_static(s.as_bytes())
    }

    fn members(z: &ZSet) -> Vec<(&[u8], f64)> {
        z.iter().map(|(m, s)| (&m[..], s)).collect()
    }

    #[test]
    fn zset_orders_by_score_then_member() {
        let mut z = ZSet::new();
        assert!(z.insert(b("b"), 2.0));
        assert!(z.insert(b("a"), 2.0));
        assert!(z.insert(b("c"), 1.0));
        assert_eq!(
            members(&z),
            vec![(&b"c"[..], 1.0), (&b"a"[..], 2.0), (&b"b"[..], 2.0)]
        );
        assert_eq!(z.rank(b"c"), Some(0));
        assert_eq!(z.rank(b"b"), Some(2));
        assert_eq!(z.rank(b"zz"), None);
    }

    #[test]
    fn zset_update_moves_member() {
        let mut z = ZSet::new();
        z.insert(b("a"), 1.0);
        z.insert(b("b"), 2.0);
        assert!(!z.insert(b("a"), 3.0));
        assert_eq!(z.len(), 2);
        assert_eq!(members(&z), vec![(&b"b"[..], 2.0), (&b"a"[..], 3.0)]);
        assert_eq!(z.score(b"a"), Some(3.0));
    }

    #[test]
    fn zset_remove_and_incr() {
        let mut z = ZSet::new();
        assert_eq!(z.incr(b("a"), 1.5), Some(1.5));
        assert_eq!(z.incr(b("a"), 1.0), Some(2.5));
        assert_eq!(z.iter().len(), 1);
        assert!(z.remove(b"a"));
        assert!(!z.remove(b"a"));
        assert!(z.is_empty());
        assert_eq!(z.iter().count(), 0);

        z.insert(b("inf"), f64::INFINITY);
        assert_eq!(z.incr(b("inf"), f64::NEG_INFINITY), None);
        assert_eq!(z.score(b"inf"), Some(f64::INFINITY));
    }

    /// Check every query of `z` against a plain sorted model.
    fn check_against_model(z: &ZSet, model: &std::collections::BTreeMap<Bytes, f64>) {
        let mut sorted: Vec<(f64, Bytes)> = model.iter().map(|(m, &s)| (s, m.clone())).collect();
        sorted.sort_by(|a, b| compare(a.0, &a.1, b.0, &b.1));
        assert_eq!(z.len(), sorted.len());
        let forward: Vec<(Bytes, f64)> = z.iter().map(|(m, s)| (m.clone(), s)).collect();
        let expected: Vec<(Bytes, f64)> = sorted.iter().map(|(s, m)| (m.clone(), *s)).collect();
        assert_eq!(forward, expected);
        let backward: Vec<(Bytes, f64)> = z.iter().rev().map(|(m, s)| (m.clone(), s)).collect();
        assert_eq!(backward, expected.iter().rev().cloned().collect::<Vec<_>>());
        for (rank, (member, _)) in expected.iter().enumerate() {
            assert_eq!(z.rank(member), Some(rank));
        }
        let len = expected.len();
        for start in 0..=len {
            for end in [start, start + 1, start + 3, len, len + 2] {
                let got: Vec<&Bytes> = z.range(start, end).map(|(m, _)| m).collect();
                let want: Vec<&Bytes> =
                    expected[start.min(len)..end.min(len)].iter().map(|(m, _)| m).collect();
                assert_eq!(got, want, "range({start}, {end})");
                let got_rev: Vec<&Bytes> = z.range(start, end).rev().map(|(m, _)| m).collect();
                assert_eq!(got_rev, want.iter().rev().cloned().collect::<Vec<_>>());
                // Mixed ends meet without overlap.
                let mut both = z.range(start, end);
                let mut count = 0;
                while both.next().is_some() {
                    count += 1;
                    if both.next_back().is_some() {
                        count += 1;
                    }
                }
                assert_eq!(count, want.len());
            }
        }
        for bound in [-1.0, 0.0, 1.0, 2.5, 3.0, 9.0] {
            let below = expected.iter().filter(|(_, s)| *s < bound).count();
            let at_most = expected.iter().filter(|(_, s)| *s <= bound).count();
            assert_eq!(z.count_below(bound, false), below);
            assert_eq!(z.count_below(bound, true), at_most);
        }
    }

    #[test]
    fn zset_matches_a_sorted_model_under_random_changes() {
        let mut state = 0x2545_f491_4f6c_dd1du64;
        let mut next = move |n: u64| {
            state ^= state << 13;
            state ^= state >> 7;
            state ^= state << 17;
            state % n
        };
        let mut z = ZSet::new();
        let mut model = std::collections::BTreeMap::new();
        for step in 0..3_000 {
            let member = Bytes::from(format!("m{}", next(40)));
            let score = next(8) as f64 / 2.0 - 0.5;
            match next(3) {
                0 | 1 => {
                    assert_eq!(z.insert(member.clone(), score), !model.contains_key(&member));
                    model.insert(member, score);
                }
                _ => assert_eq!(z.remove(&member), model.remove(&member).is_some()),
            }
            if step % 50 == 0 {
                check_against_model(&z, &model);
            }
        }
        check_against_model(&z, &model);
        let copy = z.clone();
        assert_eq!(copy, z);
        for member in model.keys() {
            assert!(z.remove(member));
        }
        assert!(z.is_empty());
        assert_eq!(z.iter().count(), 0);
        assert_eq!(z.range(0, 5).count(), 0);
        assert_eq!(z.count_below(1.0, true), 0);
        assert_ne!(copy, z);
    }

    #[test]
    fn large_zset_stays_ordered_through_rescoring_and_shrinking() {
        let mut z = ZSet::new();
        let mut model = std::collections::BTreeMap::new();
        let mut state = 0x9e37_79b9_7f4a_7c15u64;
        let mut next = move || {
            state ^= state << 13;
            state ^= state >> 7;
            state ^= state << 17;
            state
        };
        for i in 0..5_000u64 {
            let member = Bytes::from(format!("m{i}"));
            let score = (next() % 1_000) as f64;
            z.insert(member.clone(), score);
            model.insert(member, score);
        }
        // Re-score most members, then remove most of them.
        for i in 0..5_000u64 {
            if i % 5 != 0 {
                let member = Bytes::from(format!("m{i}"));
                let score = (next() % 1_000) as f64 - 500.0;
                z.insert(member.clone(), score);
                model.insert(member, score);
            }
        }
        let check = |z: &ZSet, model: &std::collections::BTreeMap<Bytes, f64>| {
            let mut sorted: Vec<(f64, Bytes)> =
                model.iter().map(|(m, &s)| (s, m.clone())).collect();
            sorted.sort_by(|a, b| compare(a.0, &a.1, b.0, &b.1));
            let got: Vec<(f64, Bytes)> = z.iter().map(|(m, s)| (s, m.clone())).collect();
            assert_eq!(got, sorted);
            for (rank, (_, member)) in sorted.iter().enumerate().step_by(37) {
                assert_eq!(z.rank(member), Some(rank));
            }
        };
        check(&z, &model);
        for i in 0..5_000u64 {
            if i % 50 != 0 {
                let member = format!("m{i}");
                assert!(z.remove(member.as_bytes()));
                model.remove(member.as_bytes());
            }
        }
        check(&z, &model);
        assert_eq!(z.len(), 100);
        assert!(z.nodes.capacity() < 1_000);
    }

    #[test]
    fn zset_negative_zero_ties_with_zero() {
        let mut z = ZSet::new();
        z.insert(b("b"), 0.0);
        z.insert(b("a"), -0.0);
        z.insert(b("c"), -0.0);
        assert_eq!(members(&z), vec![(&b"a"[..], -0.0), (&b"b"[..], 0.0), (&b"c"[..], 0.0)]);
        assert_eq!(z.rank(b"c"), Some(2));
        assert_eq!(z.count_below(0.0, false), 0);
        assert_eq!(z.count_below(-0.0, true), 3);
        // Equal scores do not replace one another.
        assert!(!z.insert(b("b"), -0.0));
        assert!(z.score(b"b").unwrap().is_sign_positive());
    }

    #[test]
    fn set_keeps_positions_consistent() {
        let mut s: Set = [b("a"), b("b"), b("c")].into();
        assert!(!s.insert(b("a")));
        assert!(s.insert(b("d")));
        assert!(s.remove(b"a"));
        assert!(!s.remove(b"a"));
        assert_eq!(s.len(), 3);
        for position in 0..s.len() {
            let member = s.get(position).unwrap().clone();
            assert!(s.contains(&member));
        }
        let taken = s.swap_remove(0);
        assert!(!s.contains(&taken));
        assert_eq!(s.len(), 2);
        for member in s.clone() {
            assert!(s.remove(&member));
        }
        assert!(s.is_empty());
        let x: Set = [b("x"), b("y")].into();
        let y: Set = [b("y"), b("x")].into();
        assert_eq!(x, y);
        // Many removals give the memory back.
        let mut big: Set = (0..10_000).map(|i| Bytes::from(i.to_string())).collect();
        for i in 0..9_990 {
            assert!(big.remove(i.to_string().as_bytes()));
        }
        assert_eq!(big.len(), 10);
        let SetRepr::Table(ref table) = big.repr else {
            panic!("expected Table after 10_000 inserts");
        };
        assert!(table.members.capacity() < 1_000);
        assert!(big.iter().all(|member| big.contains(&member)));
    }

    #[test]
    fn zset_score_bounds_member_seek_slots_and_take() {
        let mut z = ZSet::new();
        assert_eq!(z.score_bounds(), None);
        assert_eq!(z.count_members_below(b"a", true), 0);
        assert!(z.slot(0).is_none());
        assert_eq!(z.take(b"a"), None);
        for i in 0..500u32 {
            z.insert(Bytes::from(format!("m{i:03}")), 0.0);
        }
        assert_eq!(z.score_bounds(), Some((0.0, 0.0)));
        // With one score the set is in member order, and a member is found
        // by its bytes alone.
        assert_eq!(z.count_members_below(b"m", true), 0);
        assert_eq!(z.count_members_below(b"m000", false), 0);
        assert_eq!(z.count_members_below(b"m000", true), 1);
        assert_eq!(z.count_members_below(b"m123", false), 123);
        assert_eq!(z.count_members_below(b"m123", true), 124);
        assert_eq!(z.count_members_below(b"m1230", false), 124);
        assert_eq!(z.count_members_below(b"n", false), 500);
        // Every slot holds a different member.
        let mut slots: Vec<&Bytes> = (0..z.len()).filter_map(|slot| z.slot(slot)).map(|(m, _)| m).collect();
        slots.sort();
        slots.dedup();
        assert_eq!(slots.len(), 500);
        assert!(z.slot(500).is_none());
        // `take` is `remove` that hands the member back.
        z.insert(Bytes::from_static(b"low"), -3.0);
        z.insert(Bytes::from_static(b"high"), 7.5);
        assert_eq!(z.score_bounds(), Some((-3.0, 7.5)));
        assert_eq!(z.take(b"high"), Some((Bytes::from_static(b"high"), 7.5)));
        assert_eq!(z.take(b"high"), None);
        assert_eq!(z.score(b"high"), None);
        assert_eq!(z.score_bounds(), Some((-3.0, 0.0)));
        for i in 0..500u32 {
            let name = format!("m{i:03}");
            assert_eq!(z.take(name.as_bytes()), Some((Bytes::from(name), 0.0)));
            assert_eq!(z.len(), 500 - i as usize);
            assert_eq!(z.iter().count(), z.len());
        }
        assert_eq!(z.score_bounds(), Some((-3.0, -3.0)));
        assert_eq!(members(&z), vec![(&b"low"[..], -3.0)]);
    }

    #[test]
    fn type_names_and_emptiness() {
        assert_eq!(Value::String(b("x")).type_name(), "string");
        assert_eq!(Value::ZSet(Box::new(ZSet::new())).type_name(), "zset");
        assert!(!Value::String(Bytes::new()).is_empty_collection());
        assert!(Value::List(VecDeque::new()).is_empty_collection());
        assert!(Value::ZSet(Box::new(ZSet::new())).is_empty_collection());
    }
}
