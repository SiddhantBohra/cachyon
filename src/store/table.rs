//! A shard's storage: each key's entry packed into one allocation (a
//! [`Block`]), and an open-addressing [`Table`] of them.
//!
//! # Why this layout
//!
//! A typical key is a short name with a short string value. Kept as a
//! `HashMap<Bytes, Entry>`, such a key cost a 136-byte bucket (at the map's
//! usual half-full load, two of them), two `Bytes` handles' shared headers
//! and two more allocations for the bytes themselves. Here it costs one
//! allocation holding a header of three bytes, the expiry if it has one, the
//! key and the value, plus a 12-byte table slot (a 32-bit hash and a
//! pointer) at 58–88 % load.
//!
//! Collections, and strings longer than [`INLINE_MAX`], are kept as a boxed
//! [`Value`] whose pointer sits where an inline value's bytes would be.
//!
//! All the `unsafe` code of the store is in this file.

use crate::value::{Value, ValueRef};
use bytes::Bytes;
use std::alloc::{self, Layout};
use std::ptr::NonNull;

/// Longest string kept inline in its entry. A longer string is kept as a
/// `Bytes` in a boxed [`Value`], so that `GET` can hand out a reference
/// rather than copy it; for short strings the copy is cheaper than the
/// memory a refcounted buffer costs.
pub const INLINE_MAX: usize = 512;

// The header byte.
/// The payload is a `*mut Value` from `Box::into_raw`; otherwise it is the
/// bytes of an inline string.
const BOXED: u8 = 1;
/// Lengths are `u32`; otherwise `u8`.
const WIDE: u8 = 2;
/// Bits 2–3: how many bytes the expiry takes (see [`EXPIRY_BYTES`]).
const EXPIRY_SHIFT: u8 = 2;
/// Expiry sizes by code: none, 6 bytes (any time before the year 10889, so
/// every real one), 8 bytes.
const EXPIRY_BYTES: [usize; 3] = [0, 6, 8];

fn expiry_code(expiry: Option<u64>) -> u8 {
    match expiry {
        None => 0,
        Some(at) if at < 1 << 48 => 1,
        Some(_) => 2,
    }
}

/// Where everything is in a block, as read from its header.
#[derive(Clone, Copy)]
struct Shape {
    boxed: bool,
    expiry_code: u8,
    key_at: usize,
    key_len: usize,
    payload_at: usize,
    /// Payload size: the string's length, or a pointer's.
    payload_len: usize,
}

impl Shape {
    fn new(boxed: bool, expiry: Option<u64>, key_len: usize, value_len: usize) -> (Shape, u8) {
        let wide = key_len > u8::MAX as usize || (!boxed && value_len > u8::MAX as usize);
        let expiry_code = expiry_code(expiry);
        let header =
            (u8::from(boxed) * BOXED) | (u8::from(wide) * WIDE) | (expiry_code << EXPIRY_SHIFT);
        (Shape::from_parts(header, key_len, value_len), header)
    }

    fn from_parts(header: u8, key_len: usize, value_len: usize) -> Shape {
        let boxed = header & BOXED != 0;
        let width = if header & WIDE != 0 { 4 } else { 1 };
        let lengths = if boxed { width } else { 2 * width };
        let expiry_code = (header >> EXPIRY_SHIFT) & 3;
        let key_at = 1 + lengths + EXPIRY_BYTES[expiry_code as usize];
        Shape {
            boxed,
            expiry_code,
            key_at,
            key_len,
            payload_at: key_at + key_len,
            payload_len: if boxed {
                size_of::<*mut Value>()
            } else {
                value_len
            },
        }
    }

    fn size(&self) -> usize {
        self.payload_at + self.payload_len
    }

    fn layout(&self) -> Layout {
        Layout::from_size_align(self.size(), 1).expect("entry too large")
    }
}

/// What a new block holds.
pub enum Payload<'a> {
    Inline(&'a [u8]),
    Boxed(Box<Value>),
}

/// One key with its value and expiry, in a single allocation:
///
/// ```text
/// header (1 byte) | key length, [value length]: u8 each, or u32 if WIDE
///                 | expiry: 0, 6 or 8 bytes, little-endian
///                 | key bytes | value bytes, or a `*mut Value` (unaligned)
/// ```
///
/// Invariant: `self.0` points to a live allocation made by [`Block::new`]
/// with the layout its header describes, owned by this `Block` alone; if the
/// header says BOXED, the payload is a pointer from `Box::into_raw` that this
/// block owns too. Nothing else ever writes to the allocation.
pub struct Block(NonNull<u8>);

// SAFETY: a `Block` owns its allocation and its boxed `Value` outright (no
// other pointer to either is ever used to write, and the only other copies of
// the address, `BlockAddr`s, are used under the same shard lock as the
// block), and `Value` is `Send`.
unsafe impl Send for Block {}

/// A block's address: names a block without owning it, for the expiry index.
/// Ordered by address, which is unique among live blocks.
#[derive(Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Debug)]
pub struct BlockAddr(NonNull<u8>);

// SAFETY: only an address; dereferenced (by `BlockAddr::key`) only under the
// lock of the shard whose table owns the block.
unsafe impl Send for BlockAddr {}

impl BlockAddr {
    /// An address no greater than any block's, for searching an ordered
    /// index from the start of a range.
    pub const LOWEST: BlockAddr = BlockAddr(NonNull::dangling());

    /// The key of the block at this address.
    ///
    /// # Safety
    /// The block must be live (owned by a [`Block`] that is not dropped)
    /// for the whole of `'a`. The header and key bytes of a block are never
    /// written after creation, so any number of these may coexist with
    /// shared access to the block; the in-place writes of the inline value
    /// or the expiry happen only under `&mut` or the shard lock.
    pub unsafe fn key<'a>(self) -> &'a [u8] {
        // SAFETY: by the caller's guarantee this is a live block.
        let block = std::mem::ManuallyDrop::new(Block(self.0));
        let shape = block.shape();
        unsafe { std::slice::from_raw_parts(self.0.as_ptr().add(shape.key_at), shape.key_len) }
    }
}

impl Block {
    pub fn new(key: &[u8], payload: Payload<'_>, expiry: Option<u64>) -> Block {
        let (boxed, value_len) = match &payload {
            Payload::Inline(bytes) => (false, bytes.len()),
            Payload::Boxed(_) => (true, 0),
        };
        assert!(key.len() <= u32::MAX as usize && value_len <= u32::MAX as usize);
        let (shape, header) = Shape::new(boxed, expiry, key.len(), value_len);
        let layout = shape.layout();
        // SAFETY: the layout is never zero-sized (it has a header byte).
        let raw = unsafe { alloc::alloc(layout) };
        let Some(ptr) = NonNull::new(raw) else {
            alloc::handle_alloc_error(layout);
        };
        // SAFETY: every write below is within the `shape.size()` bytes just
        // allocated: the offsets come from the same `Shape`.
        unsafe {
            let p = ptr.as_ptr();
            p.write(header);
            if header & WIDE != 0 {
                p.add(1).cast::<u32>().write_unaligned(key.len() as u32);
                if !boxed {
                    p.add(5).cast::<u32>().write_unaligned(value_len as u32);
                }
            } else {
                p.add(1).write(key.len() as u8);
                if !boxed {
                    p.add(2).write(value_len as u8);
                }
            }
            let expiry_len = EXPIRY_BYTES[shape.expiry_code as usize];
            let expiry_bytes = expiry.unwrap_or(0).to_le_bytes();
            std::ptr::copy_nonoverlapping(
                expiry_bytes.as_ptr(),
                p.add(shape.key_at - expiry_len),
                expiry_len,
            );
            std::ptr::copy_nonoverlapping(key.as_ptr(), p.add(shape.key_at), key.len());
            match payload {
                Payload::Inline(bytes) => {
                    std::ptr::copy_nonoverlapping(
                        bytes.as_ptr(),
                        p.add(shape.payload_at),
                        bytes.len(),
                    );
                }
                Payload::Boxed(value) => {
                    p.add(shape.payload_at)
                        .cast::<*mut Value>()
                        .write_unaligned(Box::into_raw(value));
                }
            }
        }
        Block(ptr)
    }

    fn shape(&self) -> Shape {
        let p = self.0.as_ptr();
        // SAFETY: the header and lengths are within the block (invariant).
        unsafe {
            let header = p.read();
            let boxed = header & BOXED != 0;
            let (key_len, value_len) = if header & WIDE != 0 {
                let key_len = p.add(1).cast::<u32>().read_unaligned() as usize;
                let value_len = if boxed {
                    0
                } else {
                    p.add(5).cast::<u32>().read_unaligned() as usize
                };
                (key_len, value_len)
            } else {
                let key_len = p.add(1).read() as usize;
                let value_len = if boxed { 0 } else { p.add(2).read() as usize };
                (key_len, value_len)
            };
            Shape::from_parts(header, key_len, value_len)
        }
    }

    /// The pointer in a BOXED block's payload.
    fn boxed_ptr(&self, shape: Shape) -> *mut Value {
        debug_assert!(shape.boxed);
        // SAFETY: the payload of a BOXED block is a pointer (invariant).
        unsafe {
            self.0
                .as_ptr()
                .add(shape.payload_at)
                .cast::<*mut Value>()
                .read_unaligned()
        }
    }

    fn bytes(&self, at: usize, len: usize) -> &[u8] {
        // SAFETY: callers pass a range from this block's shape, so it lies
        // within the allocation, which lives as long as `self`.
        unsafe { std::slice::from_raw_parts(self.0.as_ptr().add(at), len) }
    }

    pub fn addr(&self) -> BlockAddr {
        BlockAddr(self.0)
    }

    pub fn key(&self) -> &[u8] {
        let shape = self.shape();
        self.bytes(shape.key_at, shape.key_len)
    }

    pub fn expiry(&self) -> Option<u64> {
        let shape = self.shape();
        let len = EXPIRY_BYTES[shape.expiry_code as usize];
        if len == 0 {
            return None;
        }
        let mut bytes = [0; 8];
        bytes[..len].copy_from_slice(self.bytes(shape.key_at - len, len));
        Some(u64::from_le_bytes(bytes))
    }

    pub fn expired(&self, now: u64) -> bool {
        self.expiry().is_some_and(|at| at <= now)
    }

    pub fn is_boxed(&self) -> bool {
        self.shape().boxed
    }

    pub fn value(&self) -> ValueRef<'_> {
        let shape = self.shape();
        if shape.boxed {
            // SAFETY: the box is owned by this block and only mutated
            // through `&mut self`, so it may be shared for `self`'s borrow.
            unsafe { &*self.boxed_ptr(shape) }.view()
        } else {
            ValueRef::String(self.bytes(shape.payload_at, shape.payload_len))
        }
    }

    /// The boxed value, or `None` for an inline string.
    pub fn value_mut(&mut self) -> Option<&mut Value> {
        let shape = self.shape();
        // SAFETY: the box is owned by this block, and `&mut self` makes this
        // the only access to it.
        shape.boxed.then(|| unsafe { &mut *self.boxed_ptr(shape) })
    }

    /// Replace an inline string with `value` and the expiry with `expiry`
    /// in place, if neither changes the block's size. Returns whether it
    /// did.
    pub fn overwrite_inline(&mut self, value: &[u8], expiry: Option<u64>) -> bool {
        let shape = self.shape();
        if shape.boxed || shape.payload_len != value.len() || !self.set_expiry_in_place(expiry) {
            return false;
        }
        // SAFETY: `value.len()` is the payload's length, within the block;
        // `&mut self` makes this the only access to it.
        unsafe {
            std::ptr::copy_nonoverlapping(
                value.as_ptr(),
                self.0.as_ptr().add(shape.payload_at),
                value.len(),
            );
        }
        true
    }

    /// Change the expiry in place if the new one takes as many bytes as the
    /// old one. Returns whether it did.
    pub fn set_expiry_in_place(&mut self, expiry: Option<u64>) -> bool {
        let shape = self.shape();
        if expiry_code(expiry) != shape.expiry_code {
            return false;
        }
        let len = EXPIRY_BYTES[shape.expiry_code as usize];
        let bytes = expiry.unwrap_or(0).to_le_bytes();
        // SAFETY: the expiry field is `len` bytes just before the key;
        // `&mut self` makes this the only access to it.
        unsafe {
            std::ptr::copy_nonoverlapping(
                bytes.as_ptr(),
                self.0.as_ptr().add(shape.key_at - len),
                len,
            );
        }
        true
    }

    /// The same key and value with a different expiry, in a new block.
    pub fn with_expiry(self, expiry: Option<u64>) -> Block {
        let shape = self.shape();
        if shape.boxed {
            // Not dropped from here on, so the box is never freed twice
            // (were `Block::new` to panic, it would leak instead).
            let this = std::mem::ManuallyDrop::new(self);
            // SAFETY: the pointer came from `Box::into_raw` and this block
            // owns it; `free_shell` below frees the block without it.
            let value = unsafe { Box::from_raw(this.boxed_ptr(shape)) };
            let block = Block::new(this.key(), Payload::Boxed(value), expiry);
            free_shell(this);
            block
        } else {
            let value = self.bytes(shape.payload_at, shape.payload_len);
            Block::new(self.key(), Payload::Inline(value), expiry)
        }
    }

    /// The same key and expiry with the inline string moved into a boxed
    /// `Value`, so it can be lent as `&mut Value`. A boxed block is returned
    /// as it is.
    pub fn into_boxed(self) -> Block {
        let shape = self.shape();
        if shape.boxed {
            return self;
        }
        let value = Value::String(Bytes::copy_from_slice(
            self.bytes(shape.payload_at, shape.payload_len),
        ));
        Block::new(self.key(), Payload::Boxed(Box::new(value)), self.expiry())
    }

    pub fn into_value(self) -> Value {
        let shape = self.shape();
        if shape.boxed {
            let this = std::mem::ManuallyDrop::new(self);
            // SAFETY: as in `with_expiry`.
            let value = unsafe { Box::from_raw(this.boxed_ptr(shape)) };
            free_shell(this);
            *value
        } else {
            Value::String(Bytes::copy_from_slice(
                self.bytes(shape.payload_at, shape.payload_len),
            ))
        }
    }
}

/// Free a block's allocation without dropping its boxed value, whose
/// ownership the caller has already taken.
fn free_shell(block: std::mem::ManuallyDrop<Block>) {
    // SAFETY: allocated by `Block::new` with this layout; being in a
    // `ManuallyDrop`, the block is not freed again by `Drop`.
    unsafe { alloc::dealloc(block.0.as_ptr(), block.shape().layout()) };
}

impl Drop for Block {
    fn drop(&mut self) {
        let shape = self.shape();
        if shape.boxed {
            // SAFETY: the block owns the box (invariant) and is going away.
            drop(unsafe { Box::from_raw(self.boxed_ptr(shape)) });
        }
        // SAFETY: allocated by `Block::new` with this layout.
        unsafe { alloc::dealloc(self.0.as_ptr(), shape.layout()) };
    }
}

/// The 32-bit hash a [`Table`] files a key under: the high half of the
/// store's 64-bit hash (the low bits pick the shard), never zero, since zero
/// marks an empty slot.
pub fn table_hash(hash: u64) -> u32 {
    ((hash >> 32) as u32).max(1)
}

/// An open-addressing hash table of blocks: linear probing with Robin Hood
/// ordering and backward-shift deletion, so there are no tombstones and a
/// failed lookup stops early.
///
/// Each slot is the key's 32-bit [`table_hash`] (0 for empty) and its block,
/// in two parallel arrays. The hash decides a slot's home without touching
/// the block, so probing, deletion and growth never read a block; a lookup
/// reads one only when the full 32-bit hash matches. The capacity is not a
/// power of two (a slot's home is the hash scaled to the capacity), so the
/// table can grow by half rather than double, which keeps it fuller.
#[derive(Default)]
pub struct Table {
    hashes: Box<[u32]>,
    blocks: Box<[Option<Block>]>,
    len: usize,
}

/// Smallest capacity a table that holds anything has.
const MIN_CAPACITY: usize = 8;

impl Table {
    pub fn len(&self) -> usize {
        self.len
    }

    #[cfg(test)]
    pub fn capacity(&self) -> usize {
        self.hashes.len()
    }

    fn home(&self, hash: u32) -> usize {
        ((u64::from(hash) * self.hashes.len() as u64) >> 32) as usize
    }

    /// How far slot `at`, holding `hash`, is from its home.
    fn distance(&self, at: usize, hash: u32) -> usize {
        let home = self.home(hash);
        if at >= home {
            at - home
        } else {
            at + self.hashes.len() - home
        }
    }

    fn next(&self, at: usize) -> usize {
        if at + 1 == self.hashes.len() {
            0
        } else {
            at + 1
        }
    }

    /// The slot of the first block filed under `hash` for which `found`
    /// returns true.
    fn find_by(&self, hash: u32, mut found: impl FnMut(&Block) -> bool) -> Option<usize> {
        if self.len == 0 {
            return None;
        }
        let mut at = self.home(hash);
        let mut distance = 0;
        loop {
            let here = self.hashes[at];
            // Robin Hood order: had the key been here, it would sit no
            // further from home than the entry in this slot does.
            if here == 0 || self.distance(at, here) < distance {
                return None;
            }
            if here == hash && self.blocks[at].as_ref().is_some_and(&mut found) {
                return Some(at);
            }
            at = self.next(at);
            distance += 1;
        }
    }

    /// The slot holding `key`, which hashes to `hash`.
    pub fn find(&self, hash: u32, key: &[u8]) -> Option<usize> {
        self.find_by(hash, |block| block.key() == key)
    }

    /// The slot holding the block at `addr`, whose key hashes to `hash`.
    pub fn find_addr(&self, hash: u32, addr: BlockAddr) -> Option<usize> {
        self.find_by(hash, |block| block.addr() == addr)
    }

    /// The block in an occupied slot.
    pub fn block(&self, at: usize) -> &Block {
        self.blocks[at].as_ref().expect("occupied slot")
    }

    pub fn block_mut(&mut self, at: usize) -> &mut Block {
        self.blocks[at].as_mut().expect("occupied slot")
    }

    /// Replace the block in an occupied slot with `f` of it. The new block
    /// must have the same key.
    pub fn map_block(&mut self, at: usize, f: impl FnOnce(Block) -> Block) {
        let block = self.blocks[at].take().expect("occupied slot");
        self.blocks[at] = Some(f(block));
    }

    /// Add a block whose key, hashing to `hash`, is not in the table yet.
    /// Returns its slot.
    pub fn insert(&mut self, hash: u32, block: Block) -> usize {
        // Grow at 7/8 full.
        if (self.len + 1) * 8 > self.hashes.len() * 7 {
            self.grow();
        }
        self.len += 1;
        self.place(hash, block)
    }

    fn place(&mut self, mut hash: u32, mut block: Block) -> usize {
        let mut at = self.home(hash);
        let mut distance = 0;
        let mut placed = None;
        loop {
            let here = self.hashes[at];
            if here == 0 {
                self.hashes[at] = hash;
                self.blocks[at] = Some(block);
                return placed.unwrap_or(at);
            }
            let theirs = self.distance(at, here);
            if theirs < distance {
                // Take the slot from an entry closer to its home, and go on
                // to find a place for that one.
                self.hashes[at] = hash;
                hash = here;
                block = self.blocks[at].replace(block).expect("occupied slot");
                distance = theirs;
                placed.get_or_insert(at);
            }
            at = self.next(at);
            distance += 1;
        }
    }

    fn grow(&mut self) {
        let capacity = (self.hashes.len() + self.hashes.len() / 2).max(MIN_CAPACITY);
        let hashes = std::mem::replace(&mut self.hashes, vec![0; capacity].into_boxed_slice());
        let blocks = std::mem::replace(
            &mut self.blocks,
            std::iter::repeat_with(|| None).take(capacity).collect(),
        );
        for (hash, block) in hashes.iter().zip(blocks) {
            if let Some(block) = block {
                self.place(*hash, block);
            }
        }
    }

    /// Take the block out of an occupied slot.
    pub fn remove(&mut self, at: usize) -> Block {
        let block = self.blocks[at].take().expect("occupied slot");
        self.len -= 1;
        // Shift the run after the hole back by one, until an empty slot or
        // an entry already at its home.
        let mut hole = at;
        loop {
            let next = self.next(hole);
            let here = self.hashes[next];
            if here == 0 || self.distance(next, here) == 0 {
                self.hashes[hole] = 0;
                break;
            }
            self.hashes[hole] = here;
            self.blocks[hole] = self.blocks[next].take();
            hole = next;
        }
        if self.len == 0 {
            *self = Table::default();
        }
        block
    }

    pub fn clear(&mut self) {
        *self = Table::default();
    }

    /// Every block with its hash, in slot order.
    pub fn iter(&self) -> impl Iterator<Item = (u32, &Block)> {
        self.hashes
            .iter()
            .zip(self.blocks.iter())
            .filter_map(|(hash, block)| block.as_ref().map(|block| (*hash, block)))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::collections::{HashMap, VecDeque};

    fn inline(key: &[u8], value: &[u8], expiry: Option<u64>) -> Block {
        Block::new(key, Payload::Inline(value), expiry)
    }

    #[test]
    fn blocks_round_trip_every_shape() {
        let long_key = vec![b'k'; 300];
        let long_value = vec![b'v'; 400];
        let keys: [&[u8]; 4] = [b"", b"k", b"memtier-123456", &long_key];
        let values: [&[u8]; 4] = [b"", b"v", &[7; 32], &long_value];
        let expiries = [
            None,
            Some(0),
            Some(1_700_000_000_000),
            Some(1 << 48),
            Some(u64::MAX),
        ];
        for key in keys {
            for expiry in expiries {
                for value in values {
                    let block = inline(key, value, expiry);
                    assert_eq!(block.key(), key);
                    assert_eq!(block.expiry(), expiry);
                    assert_eq!(block.value(), ValueRef::String(value));
                    assert!(!block.is_boxed());
                    assert_eq!(
                        block.into_value(),
                        Value::String(Bytes::copy_from_slice(value))
                    );
                }
                let list = Value::List(VecDeque::from([Bytes::from("a")]));
                let mut block = Block::new(key, Payload::Boxed(Box::new(list.clone())), expiry);
                assert_eq!((block.key(), block.expiry()), (key, expiry));
                assert_eq!(block.value(), list.view());
                if let Some(Value::List(items)) = block.value_mut() {
                    items.push_back(Bytes::from("b"));
                }
                let block = block.with_expiry(Some(5));
                assert_eq!((block.key(), block.expiry()), (key, Some(5)));
                let Value::List(items) = block.into_value() else {
                    panic!()
                };
                assert_eq!(items.len(), 2);
            }
        }
    }

    #[test]
    fn blocks_change_in_place_only_when_the_size_stays() {
        let mut block = inline(b"key", b"abc", None);
        assert!(block.overwrite_inline(b"xyz", None));
        assert!(!block.overwrite_inline(b"wxyz", None));
        assert!(!block.overwrite_inline(b"xyz", Some(10)));
        assert_eq!(block.value(), ValueRef::String(b"xyz"));
        let mut block = block.with_expiry(Some(10));
        assert!(block.overwrite_inline(b"123", Some(20)));
        assert_eq!(block.expiry(), Some(20));
        assert!(block.set_expiry_in_place(Some(30)));
        assert!(!block.set_expiry_in_place(Some(u64::MAX)));
        assert!(!block.set_expiry_in_place(None));
        assert_eq!(
            (block.expiry(), block.value()),
            (Some(30), ValueRef::String(b"123"))
        );
        let mut boxed = block.into_boxed();
        assert!(boxed.is_boxed() && !boxed.overwrite_inline(b"123", Some(30)));
        assert_eq!(
            boxed.value_mut(),
            Some(&mut Value::String(Bytes::from("123")))
        );
        // SAFETY: the block is live for the borrow.
        assert_eq!(unsafe { boxed.addr().key() }, b"key");
    }

    /// The table against `std::collections::HashMap`, through growth,
    /// deletion (including runs that wrap around the end) and clearing, with
    /// hashes drawn from a small range so collisions and long runs are
    /// common.
    #[test]
    fn table_matches_a_hash_map() {
        let mut seed = 0x2545_F491_4F6C_DD1Du64;
        let mut rng = move || {
            seed ^= seed << 13;
            seed ^= seed >> 7;
            seed ^= seed << 17;
            seed
        };
        // Under Miri the full run takes hours; a shorter one still grows the
        // table through several sizes and exercises every hash spread.
        let (steps, check_every) = if cfg!(miri) {
            (1_500, 500)
        } else {
            (20_000, 5_000)
        };
        for round in 0..6 {
            let mut table = Table::default();
            let mut model: HashMap<Vec<u8>, (u32, Vec<u8>)> = HashMap::new();
            let spread = [4u64, 64, 5_000, u64::from(u32::MAX)][round % 4];
            for step in 0..steps {
                let key = format!("k{}", rng() % 3_000).into_bytes();
                let hash = ((rng() % spread) as u32).max(1);
                let hash = model.get(&key).map_or(hash, |(hash, _)| *hash);
                match rng() % 10 {
                    0..=5 => {
                        let value = step.to_string().into_bytes();
                        match table.find(hash, &key) {
                            Some(at) => table.map_block(at, |_| inline(&key, &value, None)),
                            None => {
                                let at = table.insert(hash, inline(&key, &value, None));
                                assert_eq!(table.block(at).key(), &key[..]);
                            }
                        }
                        model.insert(key, (hash, value));
                    }
                    6..=8 => {
                        let removed = table.find(hash, &key).map(|at| table.remove(at));
                        let expected = model.remove(&key);
                        assert_eq!(
                            removed.map(|block| block.into_value()),
                            expected.map(|(_, value)| Value::String(value.into()))
                        );
                    }
                    _ => {
                        let found = table.find(hash, &key).map(|at| table.block(at).value());
                        let expected = model.get(&key).map(|(_, value)| ValueRef::String(value));
                        assert_eq!(found, expected);
                    }
                }
                assert_eq!(table.len(), model.len());
                if step % check_every == check_every - 1 {
                    let mut seen: Vec<_> = table
                        .iter()
                        .map(|(_, block)| block.key().to_vec())
                        .collect();
                    seen.sort();
                    let mut expected: Vec<_> = model.keys().cloned().collect();
                    expected.sort();
                    assert_eq!(seen, expected);
                    for (key, (hash, _)) in &model {
                        let at = table.find(*hash, key).expect("present");
                        assert_eq!(table.find_addr(*hash, table.block(at).addr()), Some(at));
                    }
                }
            }
            if round == 2 {
                table.clear();
                assert_eq!((table.len(), table.capacity()), (0, 0));
            }
        }
    }

    #[test]
    fn tables_grow_by_half_and_free_their_memory_when_emptied() {
        let mut table = Table::default();
        let mut capacities = vec![];
        for i in 0..1_000u32 {
            let key = i.to_be_bytes();
            table.insert(
                table_hash(u64::from(i).wrapping_mul(0x9E37_79B9_7F4A_7C15)),
                inline(&key, b"", None),
            );
            if capacities.last() != Some(&table.capacity()) {
                capacities.push(table.capacity());
            }
        }
        assert_eq!(&capacities[..5], &[8, 12, 18, 27, 40]);
        let hashes: Vec<u32> = table.iter().map(|(hash, _)| hash).collect();
        for hash in hashes {
            let at = table.find_by(hash, |_| true).unwrap();
            table.remove(at);
        }
        assert_eq!((table.len(), table.capacity()), (0, 0));
    }
}
