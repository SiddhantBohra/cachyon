//! The array type: values at 64-bit indexes, most of which may be missing.
//!
//! Redis 8.12 keeps an array as *slices* of [`SLICE_SIZE`] consecutive
//! indexes each, found through a directory, and shows that layout to
//! clients: `ARINFO` reports how many slices there are, how many are kept
//! *sparse* (a short sorted list of the elements present) and how many
//! *dense* (a window of slots, present or not), how large they are, and how
//! large the directory is. The layout depends on the order the array was
//! written in, not only on what it holds, so this module keeps the same
//! layout and moves it through the same steps:
//!
//! * A slice starts sparse with room for 4 elements, doubles its room when
//!   full, up to [`SPARSE_MAX`], and never gives room back.
//! * The element that does not fit a full sparse slice turns it dense: a
//!   window of slots that starts at the lowest element and is the smallest
//!   power of two that spans the elements it had, grown at once if the new
//!   element lies outside. A window grows towards the element it lacks, to
//!   the next power of two that reaches it, and is pushed back inside the
//!   slice if it would end past it. It never shrinks.
//! * A dense slice left with [`SPARSE_MIN`] elements turns sparse again,
//!   with room for that many, unless its window is the smallest there is.
//! * The directory is a table of the slices up to the highest one, a power
//!   of two long, that shrinks again when the highest slice goes. An array
//!   with a slice at [`FLAT_SLICES`] or beyond instead keeps blocks of
//!   [`BLOCK_SLICES`] slices in a sorted list, which doubles when full and
//!   stays for the life of the array.
//!
//! What is kept here is what makes those numbers come out right and no
//! more: slices in an ordered map, and beside them the sizes a client can
//! ask for. A value is kept as Redis keeps it, as an integer, a double or
//! text ([`Item`]), which is what `DUMP` writes and what makes `AROP` add
//! numbers the way the reference does.

use crate::commands::zsets::{emit_digits, grisu2};
use std::collections::BTreeMap;
use std::ops::Bound;

/// Indexes per slice.
pub const SLICE_SIZE: u64 = 4096;
/// The most elements a sparse slice holds.
pub const SPARSE_MAX: usize = 10;
/// A dense slice left with this many elements turns sparse.
pub const SPARSE_MIN: usize = 5;
/// The highest index an element may have; `u64::MAX` is not an index.
pub const MAX_INDEX: u64 = u64::MAX - 1;
/// Slice numbers below this fit the flat directory.
const FLAT_SLICES: u64 = 2048;
/// Slices per block of the directory of an array that outgrew the flat one.
const BLOCK_SLICES: u64 = 2048;
/// The smallest list of blocks.
const SUPER_MIN: u64 = 4;
/// The smallest dense window.
const DENSE_MIN: usize = 8;
/// A dense slice of at most this many slots stays dense however few of
/// them are used.
const DENSE_KEPT: usize = 16;

/// One value. Redis packs a value into eight bytes where it can: a
/// canonical integer of 62 bits, a double whose text reads back as itself
/// and whose two lowest bits are clear, or text of at most seven bytes;
/// anything else is a string of its own. The kinds are told apart by
/// `DUMP`, and `AROP` reads a double as the double, not as its text.
#[derive(Debug, Clone)]
pub enum Item {
    Int(i64),
    Double(f64),
    Text(Box<[u8]>),
}

impl PartialEq for Item {
    fn eq(&self, other: &Item) -> bool {
        match (self, other) {
            (Item::Int(a), Item::Int(b)) => a == b,
            (Item::Double(a), Item::Double(b)) => a.to_bits() == b.to_bits(),
            (Item::Text(a), Item::Text(b)) => a == b,
            _ => false,
        }
    }
}

/// The largest and smallest integer kept as one: 62 bits, signed.
const INT_MAX: i64 = (1 << 61) - 1;
const INT_MIN: i64 = -(1 << 61);

impl Item {
    /// The value for `text`, in the kind Redis would keep it as.
    pub fn new(text: &[u8]) -> Item {
        if let Some(number) = canonical_int(text) {
            return Item::Int(number);
        }
        if let Some(number) = canonical_double(text) {
            return Item::Double(number);
        }
        Item::Text(text.into())
    }

    /// The integer `number`, if integers that large are kept as integers.
    pub fn int(number: i64) -> Option<Item> {
        (INT_MIN..=INT_MAX).contains(&number).then_some(Item::Int(number))
    }

    /// The double `number`, if it is one that is kept as a double: its text
    /// must be one this type writes, and its two lowest bits clear.
    pub fn double(number: f64) -> Option<Item> {
        (number.to_bits() & 3 == 0 && double_text(number).is_some()).then_some(Item::Double(number))
    }

    /// The value as the client wrote it.
    pub fn text(&self) -> Vec<u8> {
        match self {
            Item::Int(number) => number.to_string().into_bytes(),
            Item::Double(number) => double_text(*number).unwrap_or_default().into_bytes(),
            Item::Text(text) => text.to_vec(),
        }
    }
}

/// `text` as an integer, if it is the one way to write that integer and the
/// integer has at most 62 bits.
fn canonical_int(text: &[u8]) -> Option<i64> {
    let digits = text.strip_prefix(b"-").unwrap_or(text);
    if digits.is_empty() || digits.len() > 19 || !digits.iter().all(u8::is_ascii_digit) {
        return None;
    }
    if digits[0] == b'0' && (digits.len() > 1 || text.len() > 1) {
        return None;
    }
    let number: i64 = std::str::from_utf8(text).ok()?.parse().ok()?;
    (INT_MIN..=INT_MAX).contains(&number).then_some(number)
}

/// `text` as a double, if it is digits, a point and digits, the double it
/// names has its two lowest bits clear, and that double is written back as
/// the same text.
fn canonical_double(text: &[u8]) -> Option<f64> {
    let digits = text.strip_prefix(b"-").unwrap_or(text);
    let point = digits.iter().position(|&byte| byte == b'.')?;
    let (whole, fraction) = (&digits[..point], &digits[point + 1..]);
    if whole.is_empty() || fraction.is_empty() {
        return None;
    }
    if !whole.iter().chain(fraction).all(u8::is_ascii_digit) {
        return None;
    }
    let number: f64 = std::str::from_utf8(text).ok()?.parse().ok()?;
    if !number.is_finite() || number.to_bits() & 3 != 0 {
        return None;
    }
    (double_text(number)?.as_bytes() == text).then_some(number)
}

/// How a double kept as one is written: a whole number below 2^63 exactly,
/// with `.0`; anything else as Redis's `fpconv_dtoa` writes it, with `.0`
/// if that has no point. [`None`] for a double that would be written with
/// an exponent: no text of this type's form names it.
fn double_text(number: f64) -> Option<String> {
    const WHOLE_LIMIT: f64 = 9_223_372_036_854_775_808.0; // 2^63
    if !number.is_finite() {
        return None;
    }
    let sign = if number.is_sign_negative() { "-" } else { "" };
    let magnitude = number.abs();
    if magnitude < WHOLE_LIMIT && magnitude == magnitude.trunc() {
        return Some(format!("{sign}{}.0", magnitude as u64));
    }
    let (digits, k) = grisu2(magnitude);
    let count = digits.len() as i32;
    let exponent = k + count - 1;
    let whole = k >= 0 && exponent.abs() < count + 7;
    let fraction = k < 0 && (k > -7 || exponent.abs() < 4);
    if !whole && !fraction {
        return None;
    }
    let mut text = String::from(sign);
    emit_digits(&digits, k, number.is_sign_negative(), &mut text);
    if whole {
        text.push_str(".0");
    }
    Some(text)
}

/// The elements of one slice, by their offset in it.
#[derive(Debug, Clone, PartialEq)]
pub enum Slice {
    /// The elements present, by offset, and the room there is for them.
    Sparse { room: u8, items: Vec<(u16, Item)> },
    /// A slot for every offset from `base` on, and how many are filled.
    Dense { base: u16, used: u16, slots: Vec<Option<Item>> },
}

/// The smallest power of two that is at least `n` and [`DENSE_MIN`].
fn window(n: usize) -> usize {
    n.next_power_of_two().max(DENSE_MIN)
}

impl Slice {
    fn new() -> Slice {
        Slice::Sparse { room: 4, items: Vec::with_capacity(4) }
    }

    pub fn len(&self) -> usize {
        match self {
            Slice::Sparse { items, .. } => items.len(),
            Slice::Dense { used, .. } => usize::from(*used),
        }
    }

    pub fn is_empty(&self) -> bool {
        self.len() == 0
    }

    fn get(&self, offset: u16) -> Option<&Item> {
        match self {
            Slice::Sparse { items, .. } => {
                items.binary_search_by_key(&offset, |(at, _)| *at).ok().map(|at| &items[at].1)
            }
            Slice::Dense { base, slots, .. } => {
                slots.get(usize::from(offset.checked_sub(*base)?))?.as_ref()
            }
        }
    }

    /// The highest offset that has an element.
    fn last(&self) -> Option<u16> {
        match self {
            Slice::Sparse { items, .. } => items.last().map(|(at, _)| *at),
            Slice::Dense { base, slots, .. } => {
                slots.iter().rposition(Option::is_some).map(|at| base + at as u16)
            }
        }
    }

    /// Put `item` at `offset`; true if nothing was there.
    fn set(&mut self, offset: u16, item: Item) -> bool {
        match self {
            Slice::Sparse { items, .. } => match items.binary_search_by_key(&offset, |(at, _)| *at) {
                Ok(at) => {
                    items[at].1 = item;
                    false
                }
                Err(_) => {
                    self.prepare(offset, 1);
                    match self {
                        Slice::Sparse { items, .. } => {
                            let at = items.partition_point(|(at, _)| *at < offset);
                            items.insert(at, (offset, item));
                            true
                        }
                        dense => dense.set(offset, item),
                    }
                }
            },
            Slice::Dense { base, used, slots } => {
                let size = slots.len();
                let start = usize::from(*base);
                let offset = usize::from(offset);
                if offset < start {
                    // Grow downwards, keeping the end where it is.
                    let end = start + size;
                    let grown = window(end - offset);
                    let new_start = end.saturating_sub(grown);
                    let mut wider: Vec<Option<Item>> = Vec::with_capacity(grown);
                    wider.resize(start - new_start, None);
                    wider.append(slots);
                    wider.resize(grown, None);
                    *slots = wider;
                    *base = new_start as u16;
                } else if offset >= start + size {
                    // Grow upwards; a window that would pass the end of the
                    // slice is moved back to end with it.
                    let grown = window(offset - start + 1);
                    let new_start = start.min(SLICE_SIZE as usize - grown);
                    let mut wider: Vec<Option<Item>> = Vec::with_capacity(grown);
                    wider.resize(start - new_start, None);
                    wider.append(slots);
                    wider.resize(grown, None);
                    *slots = wider;
                    *base = new_start as u16;
                }
                let slot = &mut slots[offset - usize::from(*base)];
                let fresh = slot.is_none();
                *slot = Some(item);
                *used += u16::from(fresh);
                fresh
            }
        }
    }

    /// Make a sparse slice ready for `more` elements it does not have yet,
    /// the first of them at `offset`: more room, up to [`SPARSE_MAX`], or
    /// if they would not fit that, a dense slice, made of what the slice
    /// holds now (and placed at `offset` if that is nothing).
    fn prepare(&mut self, offset: u16, more: usize) {
        let Slice::Sparse { room, items } = self else {
            return;
        };
        let wanted = items.len() + more;
        if wanted > SPARSE_MAX {
            if items.is_empty() {
                let start = usize::from(offset).min(SLICE_SIZE as usize - DENSE_MIN);
                *self = Slice::Dense { base: start as u16, used: 0, slots: vec![None; DENSE_MIN] };
            } else {
                self.densify();
            }
            return;
        }
        while usize::from(*room) < wanted {
            *room = (*room * 2).min(SPARSE_MAX as u8);
        }
        items.reserve_exact(usize::from(*room) - items.len());
    }

    /// Turn a sparse slice into a dense one that spans its elements.
    fn densify(&mut self) {
        let Slice::Sparse { items, .. } = self else {
            return;
        };
        let first = items.first().map_or(0, |(at, _)| *at);
        let last = items.last().map_or(0, |(at, _)| *at);
        let size = window(usize::from(last - first) + 1);
        let start = usize::from(first).min(SLICE_SIZE as usize - size);
        let mut slots: Vec<Option<Item>> = vec![None; size];
        let used = items.len() as u16;
        for (at, item) in items.drain(..) {
            slots[usize::from(at) - start] = Some(item);
        }
        *self = Slice::Dense { base: start as u16, used, slots };
    }

    /// Turn a dense slice that has few elements left into a sparse one.
    fn settle(&mut self) {
        let Slice::Dense { base, used, slots } = self else {
            return;
        };
        if usize::from(*used) > SPARSE_MIN || slots.len() <= DENSE_KEPT {
            return;
        }
        let base = *base;
        let items: Vec<(u16, Item)> = slots
            .drain(..)
            .enumerate()
            .filter_map(|(at, slot)| slot.map(|item| (base + at as u16, item)))
            .collect();
        let mut kept = Vec::with_capacity(SPARSE_MIN);
        kept.extend(items);
        *self = Slice::Sparse { room: SPARSE_MIN as u8, items: kept };
    }

    /// Take the element at `offset` out; true if there was one.
    fn remove(&mut self, offset: u16) -> bool {
        match self {
            Slice::Sparse { items, .. } => match items.binary_search_by_key(&offset, |(at, _)| *at) {
                Ok(at) => {
                    items.remove(at);
                    true
                }
                Err(_) => false,
            },
            Slice::Dense { base, used, slots } => {
                let Some(slot) = offset.checked_sub(*base).and_then(|at| slots.get_mut(usize::from(at))) else {
                    return false;
                };
                if slot.take().is_none() {
                    return false;
                }
                *used -= 1;
                self.settle();
                true
            }
        }
    }

    /// Take the elements from `low` to `high` out; how many there were.
    fn remove_range(&mut self, low: u16, high: u16) -> usize {
        match self {
            Slice::Sparse { items, .. } => {
                let from = items.partition_point(|(at, _)| *at < low);
                let to = items.partition_point(|(at, _)| *at <= high);
                items.drain(from..to);
                to - from
            }
            Slice::Dense { base, used, slots } => {
                let start = usize::from(*base);
                let from = usize::from(low).max(start) - start;
                let to = (usize::from(high) + 1).min(start + slots.len()).saturating_sub(start);
                let mut removed = 0;
                for slot in slots.iter_mut().take(to).skip(from) {
                    removed += usize::from(slot.take().is_some());
                }
                *used -= removed as u16;
                // Even with nothing removed: a range that reaches a slice
                // has it looked over.
                self.settle();
                removed
            }
        }
    }

    /// The elements from `low` to `high`, lowest first.
    fn range(&self, low: u16, high: u16) -> Box<dyn DoubleEndedIterator<Item = (u16, &Item)> + '_> {
        match self {
            Slice::Sparse { items, .. } => {
                let from = items.partition_point(|(at, _)| *at < low);
                let to = items.partition_point(|(at, _)| *at <= high);
                Box::new(items[from..to].iter().map(|(at, item)| (*at, item)))
            }
            Slice::Dense { base, slots, .. } => {
                let start = usize::from(*base);
                let from = (usize::from(low).max(start) - start).min(slots.len());
                let to = (usize::from(high) + 1).min(start + slots.len()).saturating_sub(start).max(from);
                let base = *base;
                Box::new(
                    slots[from..to]
                        .iter()
                        .enumerate()
                        .filter_map(move |(at, slot)| Some((base + (from + at) as u16, slot.as_ref()?))),
                )
            }
        }
    }
}

/// How the slices are found.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Directory {
    /// A table of this many slices.
    Flat { size: u64 },
    /// A sorted list with room for `room` blocks, `blocks` of them in use.
    Super { room: u64, blocks: u64 },
}

/// An array.
#[derive(Debug, Clone, PartialEq)]
pub struct Array {
    slices: BTreeMap<u64, Slice>,
    /// Elements present.
    count: u64,
    /// The highest index present, plus one.
    len: u64,
    /// Where `ARINSERT` writes next; `u64::MAX` when it has run out.
    next: u64,
    directory: Directory,
}

impl Default for Array {
    fn default() -> Array {
        Array::new()
    }
}

/// What `ARINFO` reports beyond the counts.
#[derive(Debug, Clone, Copy, PartialEq)]
pub struct Layout {
    pub slices: u64,
    pub directory_size: u64,
    pub super_entries: u64,
    pub dense: u64,
    pub sparse: u64,
    /// The slots of all dense slices, and how many are filled.
    pub dense_slots: u64,
    pub dense_used: u64,
    /// The room of all sparse slices.
    pub sparse_room: u64,
}

fn split(index: u64) -> (u64, u16) {
    (index / SLICE_SIZE, (index % SLICE_SIZE) as u16)
}

/// The size of the flat directory that reaches slice `number`.
fn flat_size(number: u64) -> u64 {
    (number + 1).next_power_of_two()
}

impl Array {
    pub fn new() -> Array {
        Array { slices: BTreeMap::new(), count: 0, len: 0, next: 0, directory: Directory::Flat { size: 1 } }
    }

    pub fn count(&self) -> u64 {
        self.count
    }

    pub fn is_empty(&self) -> bool {
        self.count == 0
    }

    /// The highest index present, plus one.
    pub fn len(&self) -> u64 {
        self.len
    }

    /// Where `ARINSERT` writes next; `u64::MAX` when it has run out.
    pub fn next(&self) -> u64 {
        self.next
    }

    pub fn set_next(&mut self, next: u64) {
        self.next = next;
    }

    pub fn get(&self, index: u64) -> Option<&Item> {
        let (number, offset) = split(index);
        self.slices.get(&number)?.get(offset)
    }

    /// Put `item` at `index`; true if nothing was there.
    pub fn set(&mut self, index: u64, item: Item) -> bool {
        let (number, offset) = split(index);
        if !self.slices.contains_key(&number) {
            self.add_slice(number);
        }
        let slice = self.slices.entry(number).or_insert_with(Slice::new);
        let fresh = slice.set(offset, item);
        if fresh {
            self.count += 1;
            self.len = self.len.max(index + 1);
        }
        fresh
    }

    /// Put `items` at `start` and the indexes after it; how many of those
    /// were empty. A slice is made ready for all it is about to get before
    /// it gets any, which can leave it laid out otherwise than one
    /// [`Array::set`] after another would.
    pub fn set_run(&mut self, start: u64, items: impl ExactSizeIterator<Item = Item>) -> u64 {
        let mut items = items;
        let mut index = start;
        let total = items.len() as u64;
        let mut left = total;
        let mut fresh = 0;
        while left > 0 {
            let (number, offset) = split(index);
            let here = left.min(SLICE_SIZE - u64::from(offset));
            let last = offset + (here - 1) as u16;
            if !self.slices.contains_key(&number) {
                self.add_slice(number);
            }
            let slice = self.slices.entry(number).or_insert_with(Slice::new);
            let present = slice.range(offset, last).count();
            slice.prepare(offset, here as usize - present);
            for at in offset..=last {
                if let Some(item) = items.next() {
                    fresh += u64::from(slice.set(at, item));
                }
            }
            index = index.wrapping_add(here);
            left -= here;
        }
        self.count += fresh;
        self.len = self.len.max(start + total);
        fresh
    }

    /// Make room in the directory for slice `number`, which is not there.
    fn add_slice(&mut self, number: u64) {
        let block = number / BLOCK_SLICES;
        let alone = self.block_is_empty(block);
        match &mut self.directory {
            Directory::Flat { size } if number < FLAT_SLICES => *size = (*size).max(flat_size(number)),
            Directory::Flat { .. } => {
                let blocks = u64::from(!self.slices.is_empty()) + 1;
                self.directory = Directory::Super { room: SUPER_MIN, blocks };
            }
            Directory::Super { room, blocks } => {
                if alone {
                    *blocks += 1;
                    while *blocks > *room {
                        *room *= 2;
                    }
                }
            }
        }
    }

    /// Whether no slice of `block` exists.
    fn block_is_empty(&self, block: u64) -> bool {
        let first = block * BLOCK_SLICES;
        let last = first + (BLOCK_SLICES - 1);
        self.slices.range(first..=last).next().is_none()
    }

    /// Take slice `number`, which is empty, out of the directory.
    fn drop_slice(&mut self, number: u64) {
        self.slices.remove(&number);
        let alone = self.block_is_empty(number / BLOCK_SLICES);
        let highest = self.slices.keys().next_back().copied();
        match &mut self.directory {
            Directory::Flat { size } => *size = highest.map_or(1, flat_size),
            Directory::Super { blocks, .. } => *blocks -= u64::from(alone),
        }
    }

    /// Set `len` again after the highest element may have gone.
    fn measure(&mut self) {
        self.len = match self.slices.iter().next_back() {
            Some((number, slice)) => number * SLICE_SIZE + u64::from(slice.last().unwrap_or(0)) + 1,
            None => 0,
        };
    }

    /// Take the element at `index` out; true if there was one.
    pub fn remove(&mut self, index: u64) -> bool {
        let (number, offset) = split(index);
        let Some(slice) = self.slices.get_mut(&number) else {
            return false;
        };
        if !slice.remove(offset) {
            return false;
        }
        if slice.is_empty() {
            self.drop_slice(number);
        }
        self.count -= 1;
        if index + 1 == self.len {
            self.measure();
        }
        true
    }

    /// Take the elements from `low` to `high` out; how many there were.
    pub fn remove_range(&mut self, low: u64, high: u64) -> u64 {
        let (first, first_offset) = split(low);
        let (last, last_offset) = split(high);
        let numbers: Vec<u64> = self.slices.range(first..=last).map(|(number, _)| *number).collect();
        let mut removed = 0;
        for number in numbers {
            let from = if number == first { first_offset } else { 0 };
            let to = if number == last { last_offset } else { (SLICE_SIZE - 1) as u16 };
            let Some(slice) = self.slices.get_mut(&number) else {
                continue;
            };
            removed += slice.remove_range(from, to) as u64;
            if slice.is_empty() {
                self.drop_slice(number);
            }
        }
        self.count -= removed;
        if removed > 0 {
            self.measure();
        }
        removed
    }

    /// The elements from `low` to `high`, lowest first.
    pub fn range(&self, low: u64, high: u64) -> impl DoubleEndedIterator<Item = (u64, &Item)> + '_ {
        let (first, first_offset) = split(low);
        let (last, last_offset) = split(high);
        self.slices
            .range((Bound::Included(first), Bound::Included(last)))
            .flat_map(move |(&number, slice)| {
                let from = if number == first { first_offset } else { 0 };
                let to = if number == last { last_offset } else { (SLICE_SIZE - 1) as u16 };
                slice.range(from, to).map(move |(offset, item)| (number * SLICE_SIZE + u64::from(offset), item))
            })
    }

    /// Every element, lowest index first.
    pub fn iter(&self) -> impl DoubleEndedIterator<Item = (u64, &Item)> + '_ {
        self.range(0, MAX_INDEX)
    }

    pub fn layout(&self) -> Layout {
        let mut layout = Layout {
            slices: self.slices.len() as u64,
            directory_size: 0,
            super_entries: 0,
            dense: 0,
            sparse: 0,
            dense_slots: 0,
            dense_used: 0,
            sparse_room: 0,
        };
        match self.directory {
            Directory::Flat { size } => layout.directory_size = size,
            Directory::Super { room, blocks } => {
                layout.directory_size = room;
                layout.super_entries = blocks;
            }
        }
        for slice in self.slices.values() {
            match slice {
                Slice::Sparse { room, .. } => {
                    layout.sparse += 1;
                    layout.sparse_room += u64::from(*room);
                }
                Slice::Dense { used, slots, .. } => {
                    layout.dense += 1;
                    layout.dense_slots += slots.len() as u64;
                    layout.dense_used += u64::from(*used);
                }
            }
        }
        layout
    }

    /// The directory and the slices as they are, for a snapshot.
    pub fn parts(&self) -> (Directory, impl Iterator<Item = (u64, &Slice)> + '_) {
        (self.directory, self.slices.iter().map(|(number, slice)| (*number, slice)))
    }

    /// Loading a snapshot: the insert position and the directory, first.
    pub fn load_header(&mut self, next: u64, directory: Directory) {
        self.next = next;
        self.directory = directory;
    }

    /// Loading a snapshot: slice `number` as it was, sparse with `size`
    /// room or dense from `base` with `size` slots, before its elements.
    /// [`None`] if there is no such slice.
    pub fn load_slice(&mut self, number: u64, base: Option<u16>, size: usize) -> Option<()> {
        if number > MAX_INDEX / SLICE_SIZE || self.slices.contains_key(&number) {
            return None;
        }
        let slice = match base {
            None if (1..=SPARSE_MAX).contains(&size) => {
                Slice::Sparse { room: size as u8, items: Vec::with_capacity(size) }
            }
            Some(base) if size.is_power_of_two() && usize::from(base) + size <= SLICE_SIZE as usize => {
                Slice::Dense { base, used: 0, slots: vec![None; size] }
            }
            _ => return None,
        };
        self.slices.insert(number, slice);
        Some(())
    }

    /// Loading a snapshot: an element, into the slice that was loaded for
    /// it. [`None`] if that slice has no place for it.
    pub fn load_item(&mut self, index: u64, item: Item) -> Option<()> {
        let (number, offset) = split(index);
        if index > MAX_INDEX {
            return None;
        }
        match self.slices.get_mut(&number)? {
            Slice::Sparse { room, items } => {
                if items.len() >= usize::from(*room) || items.last().is_some_and(|(at, _)| *at >= offset) {
                    return None;
                }
                items.push((offset, item));
            }
            Slice::Dense { base, used, slots } => {
                let slot = slots.get_mut(usize::from(offset.checked_sub(*base)?))?;
                if slot.is_some() {
                    return None;
                }
                *slot = Some(item);
                *used += 1;
            }
        }
        self.count += 1;
        self.len = self.len.max(index + 1);
        Some(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn kind(text: &str) -> &'static str {
        match Item::new(text.as_bytes()) {
            Item::Int(_) => "int",
            Item::Double(_) => "double",
            Item::Text(_) => "text",
        }
    }

    #[test]
    fn values_are_kept_in_the_kind_redis_keeps_them() {
        for text in ["0", "5", "-7", "2305843009213693951", "-2305843009213693952"] {
            assert_eq!(kind(text), "int", "{text}");
        }
        for text in ["-0", "+5", "007", "2305843009213693952", "-2305843009213693953", "", " 8", "abc"] {
            assert_eq!(kind(text), "text", "{text}");
        }
        for text in [
            "1.0",
            "-0.0",
            "4.5",
            "0.30000000000000004",
            "12302.0464",
            "0.0005",
            "0.001953125",
            "10000000000000000.0",
            "144115188075855872.0",
            "9223372036854776000.0",
            "1180591620717411300000.0",
        ] {
            assert_eq!(kind(text), "double", "{text}");
            assert_eq!(Item::new(text.as_bytes()).text(), text.as_bytes());
        }
        for text in [
            "0.1",
            "0.3",
            "4.50",
            ".5",
            "5.",
            "1e2",
            "+2.0",
            "02.0",
            "0.0009765625",
            "36028797018963970.0",
            "9223372036854775808.0",
            "1267650600228229400000000000000.0",
            "12302.046399999999",
        ] {
            assert_eq!(kind(text), "text", "{text}");
        }
    }

    fn filled(indexes: impl IntoIterator<Item = u64>) -> Array {
        let mut array = Array::new();
        for index in indexes {
            array.set(index, Item::Int(1));
        }
        array
    }

    #[test]
    fn a_slice_grows_sparse_then_dense() {
        let room = |array: &Array| array.layout().sparse_room;
        assert_eq!(room(&filled(0..4)), 4);
        assert_eq!(room(&filled(0..5)), 8);
        assert_eq!(room(&filled(0..9)), 10);
        let dense = |array: &Array| (array.layout().dense, array.layout().dense_slots);
        assert_eq!(dense(&filled(0..10)), (0, 0));
        assert_eq!(dense(&filled(0..11)), (1, 16));
        assert_eq!(dense(&filled(0..17)), (1, 32));
        assert_eq!(dense(&filled((0..=1000).step_by(100))), (1, 1024));
        // Downwards from 2000: the ten that were there span 16, and the
        // eleventh, below them, doubles the window.
        assert_eq!(dense(&filled((1990..=2000).rev())), (1, 32));
        // A window that would pass the end of the slice is moved back.
        let mut array = filled(4000..4065);
        assert_eq!(dense(&array), (1, 128));
        array.set(3968, Item::Int(1));
        assert_eq!(dense(&array), (1, 128));
        array.set(3967, Item::Int(1));
        assert_eq!(dense(&array), (1, 256));
    }

    #[test]
    fn a_dense_slice_turns_sparse_at_five() {
        let mut array = filled(0..100);
        for index in 6..100 {
            array.remove(index);
        }
        assert_eq!(array.layout().dense, 1);
        array.remove(5);
        let layout = array.layout();
        assert_eq!((layout.dense, layout.sparse, layout.sparse_room), (0, 1, 5));
        assert_eq!(array.len(), 5);
        // In one go, and past five.
        let mut array = filled(0..40);
        assert_eq!(array.remove_range(3, 4000), 37);
        let layout = array.layout();
        assert_eq!((layout.dense, layout.sparse, layout.sparse_room), (0, 1, 5));
        // The smallest window stays.
        let mut array = filled(0..16);
        array.remove_range(3, 15);
        assert_eq!((array.layout().dense, array.layout().dense_slots), (1, 16));
        // Until it grows.
        array.set(40, Item::Int(1));
        assert_eq!((array.layout().dense, array.layout().dense_slots), (1, 64));
        array.remove(0);
        assert_eq!((array.layout().dense, array.layout().sparse_room), (0, 5));
    }

    #[test]
    fn a_run_readies_its_slice_first() {
        let dense = |array: &Array| (array.layout().dense, array.layout().dense_slots);
        let run = |array: &mut Array, start: u64, count: usize| array.set_run(start, (0..count).map(|_| Item::Int(1)));
        // One at a time the slice would turn dense when it holds 0..=8,
        // spanning 64; the run turns it dense as it is, from 4, and grows
        // that downwards.
        let mut array = filled([4, 39]);
        assert_eq!(run(&mut array, 0, 10), 9);
        assert_eq!(dense(&array), (1, 128));
        let mut array = filled([4, 39]);
        assert_eq!(run(&mut array, 0, 9), 8);
        assert_eq!((dense(&array), array.layout().sparse_room), ((0, 0), 10));
        let mut array = Array::new();
        assert_eq!(run(&mut array, 4090, 30), 30);
        let layout = array.layout();
        assert_eq!((layout.sparse, layout.sparse_room, layout.dense, layout.dense_slots), (1, 8, 1, 32));
        assert_eq!(array.len(), 4120);
    }

    #[test]
    fn the_directory_follows_the_highest_slice() {
        let directory = |array: &Array| (array.layout().directory_size, array.layout().super_entries);
        assert_eq!(directory(&filled([0])), (1, 0));
        assert_eq!(directory(&filled([4096])), (2, 0));
        assert_eq!(directory(&filled([1000 * 4096])), (1024, 0));
        assert_eq!(directory(&filled([2047 * 4096])), (2048, 0));
        assert_eq!(directory(&filled([2048 * 4096])), (4, 1));
        assert_eq!(directory(&filled([0, 2048 * 4096])), (4, 2));
        let mut array = filled([0, 1000 * 4096]);
        array.remove(1000 * 4096);
        assert_eq!(directory(&array), (1, 0));
        let mut array = filled((0..5).map(|block| block * 2048 * 4096));
        assert_eq!(directory(&array), (8, 5));
        array.remove(0);
        assert_eq!(directory(&array), (8, 4));
    }

    #[test]
    fn ranges_read_and_remove_what_is_there() {
        let mut array = filled([0, 1, 2, 10, 5000, MAX_INDEX]);
        let indexes = |array: &Array, low, high| array.range(low, high).map(|(index, _)| index).collect::<Vec<_>>();
        assert_eq!(indexes(&array, 0, MAX_INDEX), [0, 1, 2, 10, 5000, MAX_INDEX]);
        assert_eq!(indexes(&array, 1, 5000), [1, 2, 10, 5000]);
        assert_eq!(array.range(0, MAX_INDEX).rev().map(|(index, _)| index).next(), Some(MAX_INDEX));
        assert_eq!(array.len(), u64::MAX);
        assert_eq!(array.remove_range(2, MAX_INDEX), 4);
        assert_eq!((array.count(), array.len()), (2, 2));
    }
}
