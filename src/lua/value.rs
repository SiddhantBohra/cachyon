//! Lua values and the interned string pool.
//!
//! A [`Value`] is a small `Copy` enum. Everything that lives on the heap
//! (strings, tables, functions, coroutines) is named by an index into an
//! arena owned by the interpreter, so a value never owns anything and the
//! collector in `gc.rs` decides what stays alive.

use bytes::Bytes;

/// An interned string: its slot in the pool and its hash.
///
/// Two equal byte strings always get the same slot, so comparing two `LStr`
/// compares the strings. The hash rides along so a table can place a string
/// key without asking the pool.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub struct LStr {
    pub(crate) id: u32,
    pub(crate) hash: u32,
}

/// A table, by its slot in the table arena.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub struct TableId(pub(crate) u32);

/// A function (Lua closure, built-in or host function), by its slot.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub struct FuncId(pub(crate) u32);

/// A coroutine, by its slot.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub struct ThreadId(pub(crate) u32);

/// A Lua value.
#[derive(Clone, Copy, Debug, PartialEq, Default)]
pub enum Value {
    #[default]
    Nil,
    Bool(bool),
    Num(f64),
    Str(LStr),
    Table(TableId),
    Func(FuncId),
    Thread(ThreadId),
    /// A light userdata: an opaque number. `cjson.null` is `LightUd(0)`.
    LightUd(u32),
}

impl Value {
    #[inline]
    pub fn is_nil(&self) -> bool {
        matches!(self, Value::Nil)
    }

    /// Lua truth: everything but `nil` and `false`.
    #[inline]
    pub fn truthy(&self) -> bool {
        !matches!(self, Value::Nil | Value::Bool(false))
    }

    /// The name `type()` gives this value.
    pub fn type_name(&self) -> &'static str {
        match self {
            Value::Nil => "nil",
            Value::Bool(_) => "boolean",
            Value::Num(_) => "number",
            Value::Str(_) => "string",
            Value::Table(_) => "table",
            Value::Func(_) => "function",
            Value::Thread(_) => "thread",
            Value::LightUd(_) => "userdata",
        }
    }
}

/// The hash the reference gives a string: seeded with the length, then
/// every byte from the last to the first. (Stock Lua 5.1 samples at most 32
/// bytes of a long string; the Lua inside Redis hashes them all, and the
/// order `pairs` walks long keys in shows it.)
pub(crate) fn hash_bytes(s: &[u8]) -> u32 {
    let mut h = s.len() as u32;
    for &b in s.iter().rev() {
        h ^= (h << 5).wrapping_add(h >> 2).wrapping_add(b as u32);
    }
    h
}

const NO_STR: u32 = u32::MAX;

struct StrObj {
    data: Bytes,
    hash: u32,
    /// Next string in the same bucket, or `NO_STR`.
    next: u32,
    mark: bool,
    live: bool,
}

/// The string pool: every distinct byte string is stored once.
pub(crate) struct StrPool {
    objs: Vec<StrObj>,
    free: Vec<u32>,
    buckets: Vec<u32>,
    count: usize,
    /// Bytes held by live strings, for memory accounting.
    pub(crate) bytes: usize,
}

/// What one string costs beyond its bytes, for memory accounting.
pub(crate) const STR_OVERHEAD: usize = 48;

impl StrPool {
    pub(crate) fn new() -> StrPool {
        StrPool { objs: Vec::new(), free: Vec::new(), buckets: vec![NO_STR; 64], count: 0, bytes: 0 }
    }

    fn find(&self, s: &[u8], hash: u32) -> Option<u32> {
        let mut i = self.buckets[(hash as usize) & (self.buckets.len() - 1)];
        while i != NO_STR {
            let o = &self.objs[i as usize];
            if o.hash == hash && o.data.len() == s.len() && &o.data[..] == s {
                return Some(i);
            }
            i = o.next;
        }
        None
    }

    fn insert(&mut self, data: Bytes, hash: u32) -> LStr {
        if self.count >= self.buckets.len() {
            self.grow();
        }
        self.bytes += data.len() + STR_OVERHEAD;
        let b = (hash as usize) & (self.buckets.len() - 1);
        let obj = StrObj { data, hash, next: self.buckets[b], mark: false, live: true };
        let id = match self.free.pop() {
            Some(id) => {
                self.objs[id as usize] = obj;
                id
            }
            None => {
                self.objs.push(obj);
                (self.objs.len() - 1) as u32
            }
        };
        self.buckets[b] = id;
        self.count += 1;
        LStr { id, hash }
    }

    fn grow(&mut self) {
        let n = self.buckets.len() * 2;
        self.rebucket(n);
    }

    fn rebucket(&mut self, n: usize) {
        self.buckets.clear();
        self.buckets.resize(n, NO_STR);
        for (i, o) in self.objs.iter_mut().enumerate() {
            if o.live {
                let b = (o.hash as usize) & (n - 1);
                o.next = self.buckets[b];
                self.buckets[b] = i as u32;
            }
        }
    }

    /// The string equal to `s`, copying it into the pool if it is new.
    pub(crate) fn intern(&mut self, s: &[u8]) -> LStr {
        let hash = hash_bytes(s);
        match self.find(s, hash) {
            Some(id) => LStr { id, hash },
            None => self.insert(Bytes::copy_from_slice(s), hash),
        }
    }

    /// The string equal to `s`, keeping `s` itself (no copy) if it is new.
    pub(crate) fn intern_bytes(&mut self, s: Bytes) -> LStr {
        let hash = hash_bytes(&s);
        match self.find(&s, hash) {
            Some(id) => LStr { id, hash },
            None => self.insert(s, hash),
        }
    }

    /// The string equal to `s`, taking over its buffer if it is new.
    pub(crate) fn intern_vec(&mut self, s: Vec<u8>) -> LStr {
        let hash = hash_bytes(&s);
        match self.find(&s, hash) {
            Some(id) => LStr { id, hash },
            None => self.insert(Bytes::from(s), hash),
        }
    }

    #[inline]
    pub(crate) fn get(&self, s: LStr) -> &[u8] {
        &self.objs[s.id as usize].data
    }

    #[inline]
    pub(crate) fn bytes_of(&self, s: LStr) -> &Bytes {
        &self.objs[s.id as usize].data
    }

    #[inline]
    pub(crate) fn len(&self, s: LStr) -> usize {
        self.objs[s.id as usize].data.len()
    }

    /// Marks a string as reachable.
    #[inline]
    pub(crate) fn mark(&mut self, s: LStr) {
        self.objs[s.id as usize].mark = true;
    }

    /// Frees every unmarked string and clears the marks of the rest.
    pub(crate) fn sweep(&mut self) {
        let mut freed = false;
        for (i, o) in self.objs.iter_mut().enumerate() {
            if !o.live {
                continue;
            }
            if o.mark {
                o.mark = false;
            } else {
                self.bytes -= o.data.len() + STR_OVERHEAD;
                o.live = false;
                o.data = Bytes::new();
                self.free.push(i as u32);
                self.count -= 1;
                freed = true;
            }
        }
        if freed {
            let n = self.buckets.len();
            self.rebucket(n);
        }
    }

    pub(crate) fn count(&self) -> usize {
        self.count
    }
}
