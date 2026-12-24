//! Lua tables, laid out exactly as PUC Lua 5.1 lays them out.
//!
//! A table has an array part for keys `1..=n` and a hash part: a
//! power-of-two vector of nodes chained by index, with Brent's variation
//! (a key that collides with a key sitting out of its own main position
//! evicts it). The sizing rules, the hash of every key type that has a
//! stable hash (numbers, strings, booleans), the search for a free node from
//! the top down and the order in which a rehash reinserts are all the
//! reference's. That is what makes `pairs`/`next` walk in the same order and
//! `#t` find the same border as real Lua for the same sequence of
//! operations, which scripts can and do leak into replies.
//!
//! Keys that are tables, functions or coroutines hash by their arena slot.
//! The reference hashes them by address, so their order is not reproducible
//! there either.

use super::value::{TableId, Value};

/// The largest array part is 2^26 slots, as in the reference.
const MAXBITS: usize = 26;
const MAXASIZE: i32 = 1 << MAXBITS;

#[derive(Clone, Copy)]
pub(crate) struct Node {
    pub(crate) key: Value,
    pub(crate) val: Value,
    /// Next node of the chain, or -1.
    pub(crate) next: i32,
}

const EMPTY_NODE: Node = Node { key: Value::Nil, val: Value::Nil, next: -1 };

/// Where a key's value lives.
#[derive(Clone, Copy)]
pub(crate) enum Slot {
    Arr(u32),
    Node(u32),
}

/// Why a key cannot be stored.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum KeyError {
    Nil,
    NaN,
}

impl KeyError {
    pub(crate) fn message(self) -> &'static str {
        match self {
            KeyError::Nil => "table index is nil",
            KeyError::NaN => "table index is NaN",
        }
    }
}

pub struct Table {
    pub(crate) arr: Vec<Value>,
    /// The hash part. Empty stands for the reference's shared dummy node.
    pub(crate) node: Vec<Node>,
    /// Every node at or above this index has been handed out already.
    lastfree: u32,
    pub(crate) meta: Option<TableId>,
    /// Bit `e` set: this table, used as a metatable, has no field for
    /// metamethod `e` (only the first eight events are cached). Cleared by
    /// any store into the table.
    pub(crate) flags: u8,
    /// A read-only table refuses every store, raw or not.
    pub(crate) readonly: bool,
    /// When set, the order `next` walks the keys in, whatever the layout.
    /// Only the sandbox's own read-only tables have one: their order in
    /// the reference comes from a build history not worth replaying.
    pub(crate) order: Option<Box<[Value]>>,
    /// Bytes last reported to the memory accounting, and whether the
    /// table has changed size since.
    pub(crate) acct: usize,
    pub(crate) dirty: bool,
    pub(crate) mark: bool,
    pub(crate) live: bool,
}

/// The smallest `l` with `2^l >= x`, for `x >= 1`.
fn ceillog2(x: u32) -> u32 {
    if x <= 1 {
        0
    } else {
        32 - (x - 1).leading_zeros()
    }
}

/// The array index a key stands for, or -1.
#[inline]
fn arrayindex(key: Value) -> i32 {
    if let Value::Num(n) = key {
        // `lua_number2int`, a cast to `int`, whose answer is used only if
        // it converts back to the number. A number that is not an `int`
        // never does, whatever the processor makes of it, so the plain
        // cast serves every architecture.
        let k = n as i32;
        if k as f64 == n {
            return k;
        }
    }
    -1
}

/// Counts `key` into `nums` if it could live in an array part.
fn countint(key: Value, nums: &mut [u32; MAXBITS + 1]) -> u32 {
    let k = arrayindex(key);
    if 0 < k && k <= MAXASIZE {
        nums[ceillog2(k as u32) as usize] += 1;
        1
    } else {
        0
    }
}

/// Picks the array size: the largest `n` (a power of two) such that more
/// than half of the slots `1..=n` would be used. Returns how many keys go
/// to the array and stores the size in `narray`.
fn computesizes(nums: &[u32; MAXBITS + 1], narray: &mut u32) -> u32 {
    let mut a = 0u32;
    let mut na = 0u32;
    let mut n = 0u32;
    let mut i = 0usize;
    let mut twotoi = 1u64;
    while twotoi / 2 < *narray as u64 {
        if nums[i] > 0 {
            a += nums[i];
            if a as u64 > twotoi / 2 {
                n = twotoi as u32;
                na = a;
            }
        }
        if a == *narray {
            break;
        }
        i += 1;
        twotoi *= 2;
    }
    *narray = n;
    na
}

impl Default for Table {
    fn default() -> Table {
        Table::new()
    }
}

impl Table {
    pub fn new() -> Table {
        Table {
            arr: Vec::new(),
            node: Vec::new(),
            lastfree: 0,
            meta: None,
            flags: 0,
            readonly: false,
            order: None,
            acct: 0,
            dirty: false,
            mark: false,
            live: true,
        }
    }

    /// A table with room for `narray` array slots and `nhash` hash keys.
    pub fn with_sizes(narray: usize, nhash: usize) -> Table {
        let mut t = Table::new();
        t.arr.resize(narray, Value::Nil);
        t.set_node_vector(nhash as u32);
        t
    }

    /// Bytes this table holds, for memory accounting.
    pub(crate) fn mem(&self) -> usize {
        64 + self.arr.capacity() * 16 + self.node.capacity() * 40
    }

    #[inline]
    fn sizenode(&self) -> usize {
        self.node.len()
    }

    fn set_node_vector(&mut self, size: u32) {
        if size == 0 {
            self.node = Vec::new();
            self.lastfree = 0;
        } else {
            let n = 1usize << ceillog2(size);
            self.node = vec![EMPTY_NODE; n];
            self.lastfree = n as u32;
        }
    }

    /// The node a key hashes to. The hash part must not be empty.
    #[inline]
    fn mainposition(&self, key: Value) -> usize {
        let size = self.node.len();
        match key {
            Value::Num(n) => Self::hashnum(n, size),
            Value::Str(s) => (s.hash as usize) & (size - 1),
            Value::Bool(b) => (b as usize) & (size - 1),
            Value::LightUd(p) => (p as usize) % ((size - 1) | 1),
            Value::Table(TableId(i)) => (i as usize) % ((size - 1) | 1),
            Value::Func(f) => (f.0 as usize) % ((size - 1) | 1),
            Value::Thread(t) => (t.0 as usize) % ((size - 1) | 1),
            Value::Nil => 0,
        }
    }

    /// The reference's hash of a number: the two halves of the double added
    /// as unsigned 32-bit integers, modulo an odd number.
    #[inline]
    fn hashnum(n: f64, size: usize) -> usize {
        if n == 0.0 {
            return 0;
        }
        let bits = n.to_bits();
        let a = (bits as u32).wrapping_add((bits >> 32) as u32);
        (a as usize) % ((size - 1) | 1)
    }

    #[inline]
    pub(crate) fn get_int(&self, key: i32) -> Value {
        if (key.wrapping_sub(1) as u32 as usize) < self.arr.len() {
            return self.arr[(key - 1) as usize];
        }
        if self.node.is_empty() {
            return Value::Nil;
        }
        let nk = key as f64;
        let mut i = Self::hashnum(nk, self.node.len()) as i32;
        loop {
            let n = &self.node[i as usize];
            if let Value::Num(x) = n.key {
                if x == nk {
                    return n.val;
                }
            }
            i = n.next;
            if i < 0 {
                return Value::Nil;
            }
        }
    }

    #[inline]
    pub(crate) fn get_str(&self, key: super::value::LStr) -> Value {
        if self.node.is_empty() {
            return Value::Nil;
        }
        let mut i = ((key.hash as usize) & (self.node.len() - 1)) as i32;
        loop {
            let n = &self.node[i as usize];
            if let Value::Str(s) = n.key {
                if s.id == key.id {
                    return n.val;
                }
            }
            i = n.next;
            if i < 0 {
                return Value::Nil;
            }
        }
    }

    #[inline]
    pub(crate) fn get(&self, key: Value) -> Value {
        match self.find(key) {
            Some(Slot::Arr(i)) => self.arr[i as usize],
            Some(Slot::Node(i)) => self.node[i as usize].val,
            None => Value::Nil,
        }
    }

    /// Where `key` is stored, if it is.
    #[inline]
    fn find(&self, key: Value) -> Option<Slot> {
        match key {
            Value::Nil => None,
            Value::Num(n) => {
                // As in `arrayindex`: compared back, so the plain cast.
                let k = n as i32;
                if k as f64 == n {
                    if (k.wrapping_sub(1) as u32 as usize) < self.arr.len() {
                        return Some(Slot::Arr((k - 1) as u32));
                    }
                    if self.node.is_empty() {
                        return None;
                    }
                }
                self.find_node(key)
            }
            Value::Str(s) => self.find_str(s),
            _ => self.find_node(key),
        }
    }

    /// [`Table::find_node`] for a string, which is the same string only if
    /// it is the same interned one.
    #[inline]
    fn find_str(&self, key: super::value::LStr) -> Option<Slot> {
        if self.node.is_empty() {
            return None;
        }
        let mut i = ((key.hash as usize) & (self.node.len() - 1)) as i32;
        loop {
            let n = &self.node[i as usize];
            if let Value::Str(s) = n.key {
                if s.id == key.id {
                    return Some(Slot::Node(i as u32));
                }
            }
            i = n.next;
            if i < 0 {
                return None;
            }
        }
    }

    #[inline]
    fn find_node(&self, key: Value) -> Option<Slot> {
        if self.node.is_empty() {
            return None;
        }
        let mut i = self.mainposition(key) as i32;
        loop {
            let n = &self.node[i as usize];
            if n.key == key {
                return Some(Slot::Node(i as u32));
            }
            i = n.next;
            if i < 0 {
                return None;
            }
        }
    }

    #[inline]
    pub(crate) fn slot_value(&self, s: Slot) -> Value {
        match s {
            Slot::Arr(i) => self.arr[i as usize],
            Slot::Node(i) => self.node[i as usize].val,
        }
    }

    #[inline]
    pub(crate) fn set_slot(&mut self, s: Slot, v: Value) {
        self.flags = 0;
        match s {
            Slot::Arr(i) => self.arr[i as usize] = v,
            Slot::Node(i) => self.node[i as usize].val = v,
        }
    }

    /// The slot of `key`, creating it (with a nil value) if it is absent.
    /// Like the reference, this may rehash even when nil is about to be
    /// stored.
    #[inline]
    pub(crate) fn slot(&mut self, key: Value) -> Result<Slot, KeyError> {
        self.flags = 0;
        if let Some(s) = self.find(key) {
            return Ok(s);
        }
        match key {
            Value::Nil => return Err(KeyError::Nil),
            Value::Num(n) if n.is_nan() => return Err(KeyError::NaN),
            _ => {}
        }
        Ok(self.newkey(key))
    }

    #[inline]
    pub(crate) fn set(&mut self, key: Value, v: Value) -> Result<(), KeyError> {
        let s = self.slot(key)?;
        self.set_slot(s, v);
        Ok(())
    }

    /// Stores `v` under `key` if the key holds a value already, and says
    /// whether it did.
    #[inline]
    pub(crate) fn replace(&mut self, key: Value, v: Value) -> bool {
        match self.find(key) {
            Some(s) if !self.slot_value(s).is_nil() => {
                self.set_slot(s, v);
                true
            }
            _ => false,
        }
    }

    #[inline]
    pub(crate) fn set_int(&mut self, key: i32, v: Value) {
        self.flags = 0;
        if (key.wrapping_sub(1) as u32 as usize) < self.arr.len() {
            self.arr[(key - 1) as usize] = v;
            return;
        }
        let k = Value::Num(key as f64);
        let s = match self.find_node(k) {
            Some(s) => s,
            None => self.newkey(k),
        };
        self.set_slot(s, v);
    }

    #[inline]
    pub(crate) fn set_str(&mut self, key: super::value::LStr, v: Value) {
        let k = Value::Str(key);
        let s = match self.find_node(k) {
            Some(s) => s,
            None => self.newkey(k),
        };
        self.set_slot(s, v);
    }

    fn getfreepos(&mut self) -> Option<usize> {
        while self.lastfree > 0 {
            self.lastfree -= 1;
            if self.node[self.lastfree as usize].key.is_nil() {
                return Some(self.lastfree as usize);
            }
        }
        None
    }

    /// Inserts a key known to be absent and returns its slot.
    fn newkey(&mut self, key: Value) -> Slot {
        if self.node.is_empty() {
            self.rehash(key);
            return self.slot_after_rehash(key);
        }
        let mut mp = self.mainposition(key);
        if !self.node[mp].val.is_nil() {
            let n = match self.getfreepos() {
                Some(n) => n,
                None => {
                    self.rehash(key);
                    return self.slot_after_rehash(key);
                }
            };
            let mut othern = self.mainposition(self.node[mp].key);
            if othern != mp {
                // The node in the way is out of its main position: move it
                // to the free node and take its place.
                while self.node[othern].next != mp as i32 {
                    othern = self.node[othern].next as usize;
                }
                self.node[othern].next = n as i32;
                self.node[n] = self.node[mp];
                self.node[mp].next = -1;
                self.node[mp].val = Value::Nil;
            } else {
                // It is where it belongs: the new key goes to the free node.
                self.node[n].next = self.node[mp].next;
                self.node[mp].next = n as i32;
                mp = n;
            }
        }
        self.node[mp].key = key;
        Slot::Node(mp as u32)
    }

    fn slot_after_rehash(&mut self, key: Value) -> Slot {
        match self.find(key) {
            Some(s) => s,
            None => self.newkey(key),
        }
    }

    fn numusearray(&self, nums: &mut [u32; MAXBITS + 1]) -> u32 {
        let mut ause = 0u32;
        let mut i = 1usize;
        let mut ttlg = 1usize;
        let size = self.arr.len();
        for num in nums.iter_mut() {
            let mut lc = 0u32;
            let mut lim = ttlg;
            if lim > size {
                lim = size;
                if i > lim {
                    break;
                }
            }
            while i <= lim {
                if !self.arr[i - 1].is_nil() {
                    lc += 1;
                }
                i += 1;
            }
            *num += lc;
            ause += lc;
            ttlg *= 2;
        }
        ause
    }

    fn numusehash(&self, nums: &mut [u32; MAXBITS + 1], pnasize: &mut u32) -> u32 {
        let mut totaluse = 0u32;
        let mut ause = 0u32;
        for n in self.node.iter().rev() {
            if !n.val.is_nil() {
                ause += countint(n.key, nums);
                totaluse += 1;
            }
        }
        *pnasize += ause;
        totaluse
    }

    fn rehash(&mut self, extra: Value) {
        let mut nums = [0u32; MAXBITS + 1];
        let mut nasize = self.numusearray(&mut nums);
        let mut totaluse = nasize;
        totaluse += self.numusehash(&mut nums, &mut nasize);
        nasize += countint(extra, &mut nums);
        totaluse += 1;
        let na = computesizes(&nums, &mut nasize);
        self.resize(nasize, totaluse - na);
    }

    /// Gives the table an array part of `nasize` and a hash part for
    /// `nhsize` keys, reinserting what no longer fits where it was.
    pub(crate) fn resize(&mut self, nasize: u32, nhsize: u32) {
        self.dirty = true;
        let oldasize = self.arr.len();
        let nasize = nasize as usize;
        if nasize > oldasize {
            self.arr.resize(nasize, Value::Nil);
        }
        let old = std::mem::take(&mut self.node);
        self.set_node_vector(nhsize);
        if nasize < oldasize {
            let tail: Vec<Value> = self.arr[nasize..].to_vec();
            self.arr.truncate(nasize);
            self.arr.shrink_to_fit();
            for (i, v) in tail.into_iter().enumerate() {
                if !v.is_nil() {
                    self.set_int((nasize + i + 1) as i32, v);
                }
            }
        }
        for n in old.iter().rev() {
            if !n.val.is_nil() {
                let s = match self.find(n.key) {
                    Some(s) => s,
                    None => self.newkey(n.key),
                };
                self.set_slot(s, n.val);
            }
        }
        self.flags = 0;
    }

    /// Grows or shrinks only the array part (what a table constructor does).
    pub(crate) fn resize_array(&mut self, nasize: u32) {
        let nsize = self.node.len() as u32;
        self.resize(nasize, nsize);
    }

    /// A border of the table: the `n` that `#t` gives.
    pub(crate) fn len(&self) -> i32 {
        let mut j = self.arr.len();
        if j > 0 && self.arr[j - 1].is_nil() {
            let mut i = 0usize;
            while j - i > 1 {
                let m = (i + j) / 2;
                if self.arr[m - 1].is_nil() {
                    j = m;
                } else {
                    i = m;
                }
            }
            return i as i32;
        }
        if self.node.is_empty() {
            return j as i32;
        }
        self.unbound_search(j as u32) as i32
    }

    fn unbound_search(&self, j0: u32) -> u32 {
        let mut i = j0;
        let mut j = j0 as u64 + 1;
        while !self.get_int(j as i32).is_nil() {
            i = j as u32;
            j *= 2;
            if j > i32::MAX as u64 {
                let mut i = 1u32;
                while !self.get_int(i as i32).is_nil() {
                    i += 1;
                }
                return i - 1;
            }
        }
        let mut j = j as u32;
        while j - i > 1 {
            let m = (i + j) / 2;
            if self.get_int(m as i32).is_nil() {
                j = m;
            } else {
                i = m;
            }
        }
        i
    }

    /// The entry after `key` in traversal order (`nil` starts). `Err` when
    /// `key` is not in the table.
    pub(crate) fn next(&self, key: Value) -> Result<Option<(Value, Value)>, ()> {
        if let Some(order) = &self.order {
            let mut i = if key.is_nil() {
                0
            } else {
                match order.iter().position(|k| *k == key) {
                    Some(p) => p + 1,
                    None => return Err(()),
                }
            };
            while i < order.len() {
                let v = self.get(order[i]);
                if !v.is_nil() {
                    return Ok(Some((order[i], v)));
                }
                i += 1;
            }
            return Ok(None);
        }
        let asize = self.arr.len();
        let mut i: usize = if key.is_nil() {
            0
        } else {
            let k = arrayindex(key);
            if 0 < k && k as usize <= asize {
                k as usize
            } else {
                match self.find_node(key) {
                    Some(Slot::Node(n)) => n as usize + 1 + asize,
                    _ => return Err(()),
                }
            }
        };
        while i < asize {
            if !self.arr[i].is_nil() {
                return Ok(Some((Value::Num((i + 1) as f64), self.arr[i])));
            }
            i += 1;
        }
        i -= asize;
        while i < self.sizenode() {
            let n = &self.node[i];
            if !n.val.is_nil() {
                return Ok(Some((n.key, n.val)));
            }
            i += 1;
        }
        Ok(None)
    }

    /// The largest positive number key (`table.maxn`).
    pub(crate) fn maxn(&self) -> f64 {
        let mut max = 0.0f64;
        for (i, v) in self.arr.iter().enumerate() {
            if !v.is_nil() {
                max = max.max((i + 1) as f64);
            }
        }
        for n in &self.node {
            if !n.val.is_nil() {
                if let Value::Num(k) = n.key {
                    if k > max {
                        max = k;
                    }
                }
            }
        }
        max
    }
}

/// The "floating byte" a table constructor's size hint is stored as:
/// `eeeeexxx` meaning `(1xxx) * 2^(eeeee - 1)`, rounding up.
pub(crate) fn int2fb(mut x: u32) -> u32 {
    let mut e = 0;
    while x >= 16 {
        x = (x + 1) >> 1;
        e += 1;
    }
    if x < 8 {
        x
    } else {
        ((e + 1) << 3) | (x - 8)
    }
}

pub(crate) fn fb2int(x: u32) -> u32 {
    let e = (x >> 3) & 31;
    if e == 0 {
        x
    } else {
        ((x & 7) + 8) << (e - 1)
    }
}
