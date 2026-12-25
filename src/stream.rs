//! The stream data type: an append-only log of entries, each a list of
//! field/value pairs under an increasing ID, plus consumer groups.
//!
//! # Layout
//!
//! Entries live in *nodes*. A node is one contiguous byte buffer holding the
//! payloads of up to [`NODE_MAX_ENTRIES`] consecutive entries, a slot per
//! entry (its ID, where its payload starts, and whether it was deleted), and
//! the field names of its first entry: an entry with the same field names,
//! as most have, stores only its values. Appending writes into the last
//! node's buffer, so an `XADD` allocates nothing per field and, amortised,
//! nothing per entry.
//!
//! The last node (the only one that grows) is held apart; the full ones are
//! in a `BTreeMap` keyed by the ID of their first entry.
//!
//! Redis keeps a radix tree of listpacks, and three things about it can be
//! seen from outside: how many listpacks there are (`radix-tree-keys`), how
//! many tree nodes index them (`radix-tree-nodes`), and that `MAXLEN ~` and
//! `MINID ~` drop whole listpacks only. So a node here starts and ends
//! exactly where a Redis listpack would: a new one is started when the last
//! holds [`NODE_MAX_ENTRIES`] entries (deleted ones still count) or when its
//! size *as a Redis listpack* plus the new entry's field and value bytes
//! would reach [`NODE_MAX_BYTES`]. The listpack size is computed, not
//! stored (see [`lp_string_size`]); `radix-tree-nodes` comes from a model of
//! the tree Redis keeps over the node keys (see [`Radix`]).
//!
//! # Costs
//!
//! With n entries and k = n / 100 nodes:
//!
//! | operation                         | cost                                  |
//! |-----------------------------------|---------------------------------------|
//! | append (`XADD`)                   | O(1) amortised                        |
//! | length (`XLEN`)                   | O(1)                                  |
//! | find an ID, start a range         | O(log k + log 100)                    |
//! | walk a range, either direction    | O(1) per entry                        |
//! | delete one entry (`XDEL`)         | O(log k + log 100); the payload is    |
//! |                                   | freed with its node, as in Redis      |
//! | trim from the front               | O(log k) per whole node dropped, O(1) |
//! |                                   | per entry in the one node cut into    |
//! | first / last entry                | O(log k + 100) / O(100)               |
//! | `radix-tree-nodes`                | O(1), kept up at O(16) per node       |
//! |                                   | started or emptied                    |
//!
//! A group's pending entries are in a `BTreeMap` by ID (O(log p) to find,
//! add or remove one, in ID order for `XPENDING` and `XAUTOCLAIM`), each
//! consumer has a `BTreeSet` of the IDs it owns, and a second index orders
//! the group's pending entries by delivery time for `XREADGROUP ... CLAIM`.

use bytes::Bytes;
use std::collections::btree_map;
use std::collections::{BTreeMap, BTreeSet, HashMap, VecDeque};
use std::fmt;
use std::ops::Bound;

/// Most entries in one node, deleted ones included (`stream-node-max-entries`).
pub const NODE_MAX_ENTRIES: u32 = 100;
/// The listpack size a node may not reach (`stream-node-max-bytes`).
pub const NODE_MAX_BYTES: usize = 4096;
/// Default for `idmp-duration`, in seconds (`stream-idmp-duration`).
pub const IDMP_DURATION: u64 = 100;
/// Default for `idmp-maxsize` (`stream-idmp-maxsize`).
pub const IDMP_MAXSIZE: u64 = 100;

/// An entry ID: milliseconds, then a sequence number within them.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Default)]
pub struct StreamId {
    pub ms: u64,
    pub seq: u64,
}

impl StreamId {
    pub const MIN: StreamId = StreamId { ms: 0, seq: 0 };
    pub const MAX: StreamId = StreamId { ms: u64::MAX, seq: u64::MAX };

    pub fn new(ms: u64, seq: u64) -> StreamId {
        StreamId { ms, seq }
    }

    /// The ID just after this one, if there is one.
    pub fn next(self) -> Option<StreamId> {
        match self.seq.checked_add(1) {
            Some(seq) => Some(StreamId { ms: self.ms, seq }),
            None => self.ms.checked_add(1).map(|ms| StreamId { ms, seq: 0 }),
        }
    }

    /// The ID just before this one, if there is one.
    pub fn prev(self) -> Option<StreamId> {
        match self.seq.checked_sub(1) {
            Some(seq) => Some(StreamId { ms: self.ms, seq }),
            None => self.ms.checked_sub(1).map(|ms| StreamId { ms, seq: u64::MAX }),
        }
    }

    /// The 16 bytes Redis keys its radix tree with.
    fn key(self) -> [u8; 16] {
        let mut key = [0; 16];
        key[..8].copy_from_slice(&self.ms.to_be_bytes());
        key[8..].copy_from_slice(&self.seq.to_be_bytes());
        key
    }
}

impl std::fmt::Display for StreamId {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "{}-{}", self.ms, self.seq)
    }
}

// ---------------------------------------------------------------------------
// The size a node would have as a Redis listpack
// ---------------------------------------------------------------------------

/// Bytes a listpack spends on an integer element, back-length included.
fn lp_int_size(value: i64) -> usize {
    match value {
        0..=127 => 2,
        -4096..=4095 => 3,
        -32768..=32767 => 4,
        -8_388_608..=8_388_607 => 5,
        -2_147_483_648..=2_147_483_647 => 6,
        _ => 10,
    }
}

/// The integer a listpack would store `text` as: a canonical decimal `i64`.
fn lp_as_int(text: &[u8]) -> Option<i64> {
    if text.is_empty() || text.len() > 20 {
        return None;
    }
    let digits = text.strip_prefix(b"-").unwrap_or(text);
    if digits.is_empty() || !digits.iter().all(u8::is_ascii_digit) {
        return None;
    }
    if digits[0] == b'0' && text.len() > 1 {
        return None;
    }
    std::str::from_utf8(text).ok()?.parse().ok()
}

/// Bytes a listpack spends on a string element, back-length included. A
/// string that reads as an integer is stored as one.
fn lp_string_size(text: &[u8]) -> usize {
    if let Some(value) = lp_as_int(text) {
        return lp_int_size(value);
    }
    let len = text.len();
    let encoded = len + if len < 64 { 1 } else if len < 4096 { 2 } else { 5 };
    let back = match encoded {
        0..=127 => 1,
        128..=16_383 => 2,
        16_384..=2_097_151 => 3,
        2_097_152..=268_435_455 => 4,
        _ => 5,
    };
    encoded + back
}

// ---------------------------------------------------------------------------
// Nodes
// ---------------------------------------------------------------------------

const SAME_FIELDS: u8 = 1;
const DELETED: u8 = 2;

#[derive(Debug, Clone, PartialEq)]
struct Slot {
    id: StreamId,
    /// Where the entry's payload starts in the node's buffer.
    offset: u32,
    flags: u8,
}

/// A run of consecutive entries; see the module documentation.
#[derive(Debug, Clone, PartialEq)]
struct Node {
    /// The ID of the first entry ever put here: the node's key.
    master: StreamId,
    /// The field names of that first entry.
    fields: Box<[Bytes]>,
    slots: Vec<Slot>,
    /// Entries not deleted.
    live: u32,
    /// Payloads, one after another. An entry with the node's field names is
    /// its values; any other is a field count, then fields and values in
    /// turn. Every count and length is four little-endian bytes.
    data: Vec<u8>,
    /// What Redis's listpack for these entries would measure.
    lp_bytes: usize,
    /// Whether the entries are in the order of their IDs. They are unless
    /// `XSETID` took the stream's last ID back below an entry that a trim
    /// had deleted without recording it, and an entry was added after:
    /// the entries not deleted are in order even then.
    sorted: bool,
}

fn put(data: &mut Vec<u8>, text: &[u8]) {
    data.extend_from_slice(&(text.len() as u32).to_le_bytes());
    data.extend_from_slice(text);
}

fn take<'a>(data: &'a [u8], at: &mut usize) -> &'a [u8] {
    let len = take_u32(data, at) as usize;
    let text = &data[*at..*at + len];
    *at += len;
    text
}

fn take_u32(data: &[u8], at: &mut usize) -> u32 {
    let mut bytes = [0; 4];
    bytes.copy_from_slice(&data[*at..*at + 4]);
    *at += 4;
    u32::from_le_bytes(bytes)
}

impl Node {
    fn new(master: StreamId, pairs: &[Bytes]) -> Node {
        let fields: Box<[Bytes]> =
            pairs.chunks(2).map(|pair| Bytes::copy_from_slice(&pair[0])).collect();
        // Header and end marker, then: entries, deleted, field count, the
        // fields, a zero.
        let lp_bytes = 7
            + lp_int_size(1)
            + lp_int_size(0)
            + lp_int_size(fields.len() as i64)
            + fields.iter().map(|field| lp_string_size(field)).sum::<usize>()
            + lp_int_size(0);
        Node { master, fields, slots: Vec::new(), live: 0, data: Vec::new(), lp_bytes, sorted: true }
    }

    /// Whether Redis would start a new listpack rather than add an entry
    /// whose fields and values total `payload` bytes to this one.
    fn is_full(&self, payload: usize) -> bool {
        self.lp_bytes + payload >= NODE_MAX_BYTES || self.slots.len() as u32 >= NODE_MAX_ENTRIES
    }

    fn push(&mut self, id: StreamId, pairs: &[Bytes]) {
        let count = pairs.len() / 2;
        let same = count == self.fields.len()
            && pairs.chunks(2).zip(self.fields.iter()).all(|(pair, field)| pair[0] == *field);
        // Flags, the two halves of the ID as differences from the node's
        // key, then the values (with the fields and their count if they
        // differ), then how many elements that was.
        let mut lp = lp_int_size(0)
            + lp_int_size(id.ms.wrapping_sub(self.master.ms) as i64)
            + lp_int_size(id.seq.wrapping_sub(self.master.seq) as i64);
        let offset = self.data.len() as u32;
        if !same {
            lp += lp_int_size(count as i64);
            self.data.extend_from_slice(&(count as u32).to_le_bytes());
        }
        for pair in pairs.chunks(2) {
            if !same {
                lp += lp_string_size(&pair[0]);
                put(&mut self.data, &pair[0]);
            }
            lp += lp_string_size(&pair[1]);
            put(&mut self.data, &pair[1]);
        }
        lp += lp_int_size((count + 3 + if same { 0 } else { count + 1 }) as i64);
        self.lp_bytes += lp;
        if self.slots.last().is_some_and(|last| last.id >= id) {
            self.sorted = false;
        }
        self.slots.push(Slot { id, offset, flags: if same { SAME_FIELDS } else { 0 } });
        self.live += 1;
    }

    /// The index of the first slot whose ID is at least `id` (the first
    /// such entry not deleted, in a node out of order).
    fn lower_bound(&self, id: StreamId) -> usize {
        if self.sorted {
            return self.slots.partition_point(|slot| slot.id < id);
        }
        let live = |slot: &Slot| slot.flags & DELETED == 0 && slot.id >= id;
        self.slots.iter().position(live).unwrap_or(self.slots.len())
    }

    /// The index after the last slot whose ID is at most `id` (the last
    /// such entry not deleted, in a node out of order).
    fn upper_bound(&self, id: StreamId) -> usize {
        if self.sorted {
            return self.slots.partition_point(|slot| slot.id <= id);
        }
        let live = |slot: &Slot| slot.flags & DELETED == 0 && slot.id <= id;
        self.slots.iter().rposition(live).map_or(0, |at| at + 1)
    }

    fn find(&self, id: StreamId) -> Option<usize> {
        let at = self.lower_bound(id);
        let slot = self.slots.get(at)?;
        (slot.id == id && slot.flags & DELETED == 0).then_some(at)
    }

    /// The ID of the last entry put here, deleted or not.
    fn last_id(&self) -> StreamId {
        self.slots.last().map_or(self.master, |slot| slot.id)
    }
}

/// One entry of a stream, borrowed.
#[derive(Clone, Copy)]
pub struct Entry<'a> {
    pub id: StreamId,
    node: &'a Node,
    slot: usize,
}

impl<'a> Entry<'a> {
    /// How many field/value pairs the entry has.
    pub fn len(&self) -> usize {
        let slot = &self.node.slots[self.slot];
        if slot.flags & SAME_FIELDS != 0 {
            self.node.fields.len()
        } else {
            take_u32(&self.node.data, &mut (slot.offset as usize)) as usize
        }
    }

    pub fn is_empty(&self) -> bool {
        self.len() == 0
    }

    /// Call `f` with each field and its value, in order.
    pub fn for_each(&self, mut f: impl FnMut(&'a [u8], &'a [u8])) {
        let slot = &self.node.slots[self.slot];
        let data = &self.node.data;
        let mut at = slot.offset as usize;
        if slot.flags & SAME_FIELDS != 0 {
            for field in self.node.fields.iter() {
                f(field, take(data, &mut at));
            }
        } else {
            for _ in 0..take_u32(data, &mut at) {
                let field = take(data, &mut at);
                f(field, take(data, &mut at));
            }
        }
    }

    /// The fields and values, flat, each in an allocation of its own.
    pub fn to_vec(&self) -> Vec<Bytes> {
        let mut flat = Vec::with_capacity(self.len() * 2);
        self.for_each(|field, value| {
            flat.push(Bytes::copy_from_slice(field));
            flat.push(Bytes::copy_from_slice(value));
        });
        flat
    }

    /// Whether the entry's fields are those of the first entry its node was
    /// given, which Redis then does not store again.
    pub fn same_fields(&self) -> bool {
        self.node.slots[self.slot].flags & SAME_FIELDS != 0
    }

    /// The bytes of the fields and values together.
    pub fn payload_len(&self) -> usize {
        let mut total = 0;
        self.for_each(|field, value| total += field.len() + value.len());
        total
    }
}

// ---------------------------------------------------------------------------
// Consumer groups
// ---------------------------------------------------------------------------

/// An entry delivered to a group and not acknowledged yet.
#[derive(Clone, PartialEq)]
pub struct Pending {
    /// The consumer it was delivered to; `None` once `XNACK` released it.
    pub owner: Option<Bytes>,
    /// When it was last delivered, 0 for a released one.
    pub delivery_time: u64,
    pub delivery_count: u64,
    /// Its place among entries with the same delivery time: see
    /// [`Group::by_time`].
    order: u64,
}

/// What a pending entry is, without the number that only places it among
/// others: [`Group`]'s own `Debug` shows the order those numbers give.
impl fmt::Debug for Pending {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Pending")
            .field("owner", &self.owner)
            .field("delivery_time", &self.delivery_time)
            .field("delivery_count", &self.delivery_count)
            .finish()
    }
}

#[derive(Debug, Clone, PartialEq)]
pub struct Consumer {
    /// When the consumer last asked for anything.
    pub seen_time: u64,
    /// When it was last given an entry, if ever.
    pub active_time: Option<u64>,
    /// The IDs pending for it.
    pub pending: BTreeSet<StreamId>,
}

#[derive(Clone, PartialEq, Default)]
pub struct Group {
    pub last_id: StreamId,
    /// How many entries the group has read, when that is known.
    pub entries_read: Option<u64>,
    /// The pending entries list, by ID.
    pending: BTreeMap<StreamId, Pending>,
    /// The pending entries in the order `CLAIM` offers them: the released
    /// ones (owned by nobody), then the rest by delivery time, oldest
    /// first; those delivered at the same time keep the order they were
    /// delivered in. Keyed (owned, time, order, ID).
    by_time: BTreeSet<(bool, u64, u64, StreamId)>,
    next_order: u64,
    nacked: u64,
    pub consumers: BTreeMap<Bytes, Consumer>,
}

/// Everything a group holds, with the claim order as the list of IDs it
/// is: two groups that print alike behave alike, though one was built by
/// commands and the other loaded from a snapshot.
impl fmt::Debug for Group {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Group")
            .field("last_id", &self.last_id)
            .field("entries_read", &self.entries_read)
            .field("pending", &self.pending)
            .field("claim_order", &self.pending_by_time().map(|(_, id)| id).collect::<Vec<_>>())
            .field("nacked", &self.nacked)
            .field("consumers", &self.consumers)
            .finish()
    }
}

impl Group {
    pub fn new(last_id: StreamId, entries_read: Option<u64>) -> Group {
        Group { last_id, entries_read, ..Group::default() }
    }

    pub fn pending(&self) -> &BTreeMap<StreamId, Pending> {
        &self.pending
    }

    /// Pending entries no consumer owns.
    pub fn nacked(&self) -> u64 {
        self.nacked
    }

    /// The pending IDs, least recently delivered first.
    pub fn pending_by_time(&self) -> impl Iterator<Item = (u64, StreamId)> + '_ {
        self.by_time.iter().map(|&(_, time, _, id)| (time, id))
    }

    /// The pending IDs no consumer owns, in the order `XNACK` released
    /// them.
    pub fn released(&self) -> impl Iterator<Item = StreamId> + '_ {
        self.by_time.iter().take_while(|(owned, ..)| !owned).map(|&(.., id)| id)
    }

    /// The named consumer, created (seen at `now`, never active) if it is
    /// new; and whether it was.
    pub fn consumer(&mut self, name: &[u8], now: u64) -> (&mut Consumer, bool) {
        let created = !self.consumers.contains_key(name);
        if created {
            let consumer =
                Consumer { seen_time: now, active_time: None, pending: BTreeSet::new() };
            self.consumers.insert(Bytes::copy_from_slice(name), consumer);
        }
        (self.consumers.get_mut(name).expect("just inserted"), created)
    }

    /// The stored name of a consumer, to share with its pending entries.
    pub fn consumer_name(&self, name: &[u8]) -> Option<Bytes> {
        self.consumers.get_key_value(name).map(|(name, _)| name.clone())
    }

    /// Make `id` pending for `owner` (who must exist), or for nobody,
    /// delivered at `time` for the `count`th time. It becomes the latest of
    /// the entries delivered at `time`.
    pub fn set_pending(&mut self, id: StreamId, owner: Option<&Bytes>, time: u64, count: u64) {
        self.remove_pending(id);
        let order = self.next_order;
        self.next_order += 1;
        match owner {
            Some(owner) => {
                if let Some(consumer) = self.consumers.get_mut(owner) {
                    consumer.pending.insert(id);
                }
            }
            None => self.nacked += 1,
        }
        self.by_time.insert((owner.is_some(), time, order, id));
        let pending =
            Pending { owner: owner.cloned(), delivery_time: time, delivery_count: count, order };
        self.pending.insert(id, pending);
    }

    /// Offer the pending entries last delivered at or before `max_time`,
    /// least recently delivered first, to `take`. It answers `None` to
    /// stop, `Some(None)` to pass an entry over, and `Some(Some(count))` to
    /// have it handed to `owner` as delivered at `now` for the `count`th
    /// time. An entry handed over is not offered again.
    pub fn claim_idle(
        &mut self,
        owner: &Bytes,
        max_time: u64,
        now: u64,
        mut take: impl FnMut(StreamId, &Pending) -> Option<Option<u64>>,
    ) {
        // Whatever this call hands over gets an order from here up.
        let end = self.next_order;
        let mut cursor = Bound::Unbounded;
        loop {
            let next = self.by_time.range((cursor, Bound::Unbounded)).next().copied();
            let Some((owned, time, order, id)) = next.filter(|(_, time, _, _)| *time <= max_time)
            else {
                break;
            };
            cursor = Bound::Excluded((owned, time, order, id));
            let Some(pending) = self.pending.get(&id).filter(|_| order < end) else {
                continue;
            };
            match take(id, pending) {
                None => break,
                Some(None) => {}
                Some(Some(count)) => self.set_pending(id, Some(owner), now, count),
            }
        }
    }

    /// Change a pending entry's delivery count and nothing else.
    pub fn set_delivery_count(&mut self, id: StreamId, count: u64) {
        if let Some(pending) = self.pending.get_mut(&id) {
            pending.delivery_count = count;
        }
    }

    /// Take `id` off the pending list. Returns what it was, if it was there.
    pub fn remove_pending(&mut self, id: StreamId) -> Option<Pending> {
        let pending = self.pending.remove(&id)?;
        self.by_time.remove(&(pending.owner.is_some(), pending.delivery_time, pending.order, id));
        match &pending.owner {
            Some(owner) => {
                if let Some(consumer) = self.consumers.get_mut(owner) {
                    consumer.pending.remove(&id);
                }
            }
            None => self.nacked -= 1,
        }
        Some(pending)
    }

    /// Delete a consumer and everything pending for it. Returns how many
    /// entries that was, or `None` if there is no such consumer.
    pub fn remove_consumer(&mut self, name: &[u8]) -> Option<usize> {
        let consumer = self.consumers.remove(name)?;
        for id in &consumer.pending {
            if let Some(pending) = self.pending.remove(id) {
                self.by_time.remove(&(true, pending.delivery_time, pending.order, *id));
            }
        }
        Some(consumer.pending.len())
    }
}

// ---------------------------------------------------------------------------
// Idempotent producers
// ---------------------------------------------------------------------------

/// What identifies a message of one producer: the ID it gave (`IDMP`), or a
/// digest of the message's content (`IDMPAUTO`). Redis keeps the two in one
/// table, so an ID given that happens to be a digest names the same message.
pub type Iid = Bytes;

/// The messages one producer is remembered to have added, oldest first.
#[derive(Clone, PartialEq, Default)]
pub struct Producer {
    order: VecDeque<(Iid, StreamId)>,
    ids: HashMap<Iid, StreamId>,
}

impl std::fmt::Debug for Producer {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        // The map holds what the queue does, in no order.
        f.debug_list().entries(self.order.iter()).finish()
    }
}

impl Producer {
    pub fn len(&self) -> usize {
        self.order.len()
    }

    pub fn is_empty(&self) -> bool {
        self.order.is_empty()
    }

    pub fn iter(&self) -> impl Iterator<Item = &(Iid, StreamId)> {
        self.order.iter()
    }
}

/// What a stream remembers so that a producer's retry adds nothing.
#[derive(Debug, Clone, PartialEq)]
pub struct Idmp {
    /// Seconds a message is remembered for, counted from its entry ID.
    pub duration: u64,
    /// Most messages remembered per producer.
    pub maxsize: u64,
    pub producers: BTreeMap<Bytes, Producer>,
    pub added: u64,
    pub duplicates: u64,
    /// The second in which expired messages were last forgotten: Redis
    /// forgets them on a timer of about that period, not when they are
    /// looked up.
    pub swept: u64,
}

impl Default for Idmp {
    fn default() -> Idmp {
        Idmp {
            duration: IDMP_DURATION,
            maxsize: IDMP_MAXSIZE,
            producers: BTreeMap::new(),
            added: 0,
            duplicates: 0,
            swept: 0,
        }
    }
}

impl Idmp {
    /// Whether a message with entry ID `id` is too old to remember at
    /// `second` (in seconds).
    fn expired(&self, id: StreamId, second: u64) -> bool {
        second.saturating_mul(1000).saturating_sub(id.ms) > self.duration.saturating_mul(1000)
    }

    /// Whether the timer has fired since the last [`Idmp::sweep`]: it is
    /// taken to fire as each second starts.
    pub fn sweep_due(&self, now: u64) -> bool {
        now / 1000 > self.swept
    }

    /// Forget every producer's expired messages, as the timer firing at
    /// `second` (in seconds) does. Returns whether any was forgotten.
    pub fn sweep(&mut self, second: u64) -> bool {
        self.swept = self.swept.max(second);
        let (duration, mut any) = (self.duration, false);
        let expired = |id: StreamId| {
            second.saturating_mul(1000).saturating_sub(id.ms) > duration.saturating_mul(1000)
        };
        self.producers.retain(|_, producer| {
            if producer.order.iter().any(|(_, id)| expired(*id)) {
                any = true;
                let Producer { order, ids } = producer;
                order.retain(|(iid, id)| {
                    let keep = !expired(*id);
                    if !keep {
                        ids.remove(iid);
                    }
                    keep
                });
            }
            !producer.is_empty()
        });
        any
    }

    /// (producers, messages) remembered at `now`, counting the timer's work
    /// since the last sweep as done.
    pub fn tracked(&self, now: u64) -> (usize, usize) {
        if !self.sweep_due(now) {
            return (self.producers.len(), self.producers.values().map(Producer::len).sum());
        }
        let (mut producers, mut messages) = (0, 0);
        for producer in self.producers.values() {
            let left =
                producer.order.iter().filter(|(_, id)| !self.expired(*id, now / 1000)).count();
            producers += usize::from(left > 0);
            messages += left;
        }
        (producers, messages)
    }

    /// Forget everything remembered; the counters stay.
    pub fn clear(&mut self) {
        self.producers.clear();
    }

    pub fn lookup(&self, producer: &[u8], iid: &Iid) -> Option<StreamId> {
        self.producers.get(producer)?.ids.get(iid).copied()
    }

    /// Remember that `producer`'s message `iid` is entry `id`, forgetting
    /// its oldest message if that is one too many.
    pub fn record(&mut self, producer: &[u8], iid: Iid, id: StreamId) {
        if !self.producers.contains_key(producer) {
            self.producers.insert(Bytes::copy_from_slice(producer), Producer::default());
        }
        let entry = self.producers.get_mut(producer).expect("just inserted");
        if entry.ids.insert(iid.clone(), id).is_some() {
            entry.order.retain(|(old, _)| *old != iid);
        }
        entry.order.push_back((iid, id));
        while entry.order.len() as u64 > self.maxsize {
            if let Some((old, _)) = entry.order.pop_front() {
                entry.ids.remove(&old);
            }
        }
        self.added += 1;
    }

    /// Put back a remembered message as a snapshot recorded it.
    pub fn restore(&mut self, producer: &[u8], iid: Iid, id: StreamId) {
        let added = self.added;
        self.record(producer, iid, id);
        self.added = added;
    }

    /// Give `producer` the messages a `DUMP` payload lists for it, oldest
    /// first, as Redis loads them: of two with one ID the first counts, and
    /// more than [`Idmp::maxsize`] are all kept. Returns `false`, changing
    /// nothing, if the producer is already there.
    pub fn load(&mut self, producer: &[u8], messages: Vec<(Iid, StreamId)>) -> bool {
        if self.producers.contains_key(producer) {
            return false;
        }
        let mut entry = Producer::default();
        for (iid, id) in messages {
            if !entry.ids.contains_key(&iid) {
                entry.ids.insert(iid.clone(), id);
                entry.order.push_back((iid, id));
            }
        }
        self.producers.insert(Bytes::copy_from_slice(producer), entry);
        true
    }

    /// Whether a message with entry ID `id` is too old for `DUMP` to write
    /// or `RESTORE` to keep at `now`: unlike the timer, both go by the
    /// millisecond.
    pub fn stale(&self, id: StreamId, now: u64) -> bool {
        now.saturating_sub(id.ms) >= self.duration.saturating_mul(1000)
    }

    /// The producers `DUMP` writes at `now`, each with those of its
    /// messages that are not [`Idmp::stale`]. A producer the timer would
    /// have dropped by now is left out; one whose messages are all stale
    /// but which the timer has yet to visit is written with none.
    pub fn dumped(&self, now: u64) -> Vec<(&Bytes, Vec<&(Iid, StreamId)>)> {
        let due = self.sweep_due(now);
        let mut producers = Vec::with_capacity(self.producers.len());
        for (name, producer) in &self.producers {
            if due && producer.order.iter().all(|(_, id)| self.expired(*id, now / 1000)) {
                continue;
            }
            let fresh = producer.order.iter().filter(|(_, id)| !self.stale(*id, now)).collect();
            producers.push((name, fresh));
        }
        producers
    }
}

// ---------------------------------------------------------------------------
// The stream
// ---------------------------------------------------------------------------

/// What `MAXLEN` or `MINID` asks a trim to reach.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum TrimTo {
    /// At most this many entries.
    MaxLen(u64),
    /// No entry below this ID.
    MinId(StreamId),
}

/// What deleting an entry does about the groups it is pending in.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum RefPolicy {
    /// Delete the entry; pending lists keep its ID.
    KeepRef,
    /// Delete the entry and take it off every pending list.
    DelRef,
    /// Delete the entry only if every group has read and acknowledged it.
    Acked,
}

#[derive(Debug, Clone, PartialEq, Default)]
pub struct Stream {
    /// Every node but the last, by the ID of its first entry.
    full: BTreeMap<StreamId, Node>,
    /// The node being appended to.
    tail: Option<Node>,
    /// What Redis's index of the nodes would look like.
    radix: Radix,
    length: u64,
    pub last_id: StreamId,
    pub max_deleted: StreamId,
    pub entries_added: u64,
    pub groups: BTreeMap<Bytes, Group>,
    pub idmp: Idmp,
}

impl Stream {
    pub fn new() -> Stream {
        Stream::default()
    }

    pub fn len(&self) -> u64 {
        self.length
    }

    pub fn is_empty(&self) -> bool {
        self.length == 0
    }

    /// The ID `*` gives an entry added at `now`, unless the IDs have run out.
    pub fn next_id(&self, now: u64) -> Option<StreamId> {
        if now > self.last_id.ms {
            Some(StreamId::new(now, 0))
        } else {
            self.last_id.next()
        }
    }

    /// Append an entry (flat fields and values) under `id`, which must be
    /// above [`Stream::last_id`].
    pub fn append(&mut self, id: StreamId, pairs: &[Bytes]) {
        debug_assert!(id > self.last_id || (self.entries_added == 0 && id > StreamId::MIN));
        let payload: usize = pairs.iter().map(Bytes::len).sum();
        if self.tail.as_ref().is_some_and(|tail| tail.is_full(payload)) {
            if let Some(mut done) = self.tail.take() {
                done.data.shrink_to_fit();
                done.slots.shrink_to_fit();
                self.full.insert(done.master, done);
            }
        }
        if self.tail.is_none() {
            self.radix.insert(&id.key());
        }
        self.tail.get_or_insert_with(|| Node::new(id, pairs)).push(id, pairs);
        self.length += 1;
        self.entries_added += 1;
        self.last_id = id;
    }

    /// The node that would hold `id`: the last one keyed at or below it.
    fn node_of(&self, id: StreamId) -> Option<&Node> {
        match &self.tail {
            Some(tail) if tail.master <= id => Some(tail),
            _ => self.full.range(..=id).next_back().map(|(_, node)| node),
        }
    }

    pub fn get(&self, id: StreamId) -> Option<Entry<'_>> {
        let node = self.node_of(id)?;
        node.find(id).map(|slot| Entry { id, node, slot })
    }

    pub fn contains(&self, id: StreamId) -> bool {
        self.get(id).is_some()
    }

    /// The entries with IDs from `start` up, in order.
    pub fn iter_from(&self, start: StreamId) -> Iter<'_> {
        let (first, rest) = match &self.tail {
            Some(tail) if tail.master <= start => (Some(tail), self.full.range(StreamId::MAX..)),
            _ => {
                let from = self.full.range(..=start).next_back().map_or(start, |(key, _)| *key);
                let mut rest = self.full.range(from..);
                (rest.next().map(|(_, node)| node).or(self.tail.as_ref()), rest)
            }
        };
        let slot = first.map_or(0, |node| node.lower_bound(start));
        // The tail is still to come unless the walk starts in it.
        let tail = match (&self.tail, first) {
            (Some(tail), Some(first)) if !std::ptr::eq(tail, first) => Some(tail),
            _ => None,
        };
        Iter { node: first, slot, rest, tail }
    }

    /// The entries with IDs from `end` down, in reverse order.
    pub fn iter_back_from(&self, end: StreamId) -> RevIter<'_> {
        let (first, rest) = match &self.tail {
            Some(tail) if tail.master <= end => (Some(tail), self.full.range(..tail.master)),
            _ => {
                let mut rest = self.full.range(..=end);
                (rest.next_back().map(|(_, node)| node), rest)
            }
        };
        let slot = first.map_or(0, |node| node.upper_bound(end));
        RevIter { node: first, slot, rest }
    }

    pub fn first_entry(&self) -> Option<Entry<'_>> {
        self.iter_from(StreamId::MIN).next()
    }

    pub fn last_entry(&self) -> Option<Entry<'_>> {
        self.iter_back_from(StreamId::MAX).next()
    }

    /// The ID of the first entry, or 0-0 for an empty stream.
    pub fn first_id(&self) -> StreamId {
        self.first_entry().map_or(StreamId::MIN, |entry| entry.id)
    }

    /// Mark the entry at `slot` of the node keyed `master` deleted, dropping
    /// the node if that was its last entry.
    fn delete_slot(&mut self, master: StreamId, slot: usize) {
        let in_tail = self.tail.as_ref().is_some_and(|tail| tail.master == master);
        let node = if in_tail { self.tail.as_mut() } else { self.full.get_mut(&master) };
        let Some(node) = node else { return };
        node.slots[slot].flags |= DELETED;
        node.live -= 1;
        self.length -= 1;
        if node.live == 0 {
            if in_tail {
                // The node before it is the last again, and takes what
                // is appended next if it has room.
                self.tail = self.full.pop_last().map(|(_, node)| node);
            } else {
                self.full.remove(&master);
            }
            self.radix.remove(&master.key());
        }
    }

    /// Delete the entry `id` without touching `max_deleted` or any pending
    /// list. Returns whether it was there.
    fn remove_entry(&mut self, id: StreamId) -> bool {
        let Some((master, slot)) =
            self.node_of(id).and_then(|node| Some((node.master, node.find(id)?)))
        else {
            return false;
        };
        self.delete_slot(master, slot);
        true
    }

    /// `XDEL` of one entry. Returns whether it was there.
    pub fn delete(&mut self, id: StreamId) -> bool {
        if !self.remove_entry(id) {
            return false;
        }
        self.max_deleted = self.max_deleted.max(id);
        true
    }

    /// Whether every group has been delivered `id` and has acknowledged it.
    pub fn acked_by_all(&self, id: StreamId) -> bool {
        self.groups.values().all(|group| id <= group.last_id && !group.pending.contains_key(&id))
    }

    /// Take `id` off every group's pending list.
    pub fn drop_references(&mut self, id: StreamId) -> bool {
        let mut any = false;
        for group in self.groups.values_mut() {
            any |= group.remove_pending(id).is_some();
        }
        any
    }

    /// Remove entries from the front until `to` holds. An approximate trim
    /// stops before a node that would take it past `limit` entries (0 for
    /// no limit) and, under `KEEPREF`, removes whole nodes only. Returns
    /// how many entries went.
    pub fn trim(&mut self, to: TrimTo, approx: bool, limit: u64, policy: RefPolicy) -> u64 {
        let mut removed = 0;
        // A node that had to be kept, whole or in part, is not looked at
        // again: the walk goes on from the one after it.
        let mut from = StreamId::MIN;
        loop {
            let Some(node) = self.iter_nodes_from(from).next() else { break };
            let master = node.master;
            let live = u64::from(node.live);
            if let TrimTo::MaxLen(max) = to {
                if self.length <= max {
                    break;
                }
            }
            if limit != 0 && removed + live > limit {
                break;
            }
            let whole = match to {
                TrimTo::MaxLen(max) => self.length - live >= max,
                TrimTo::MinId(min) => node.last_id() < min,
            };
            if whole && policy == RefPolicy::KeepRef {
                self.drop_node(master);
                removed += live;
                continue;
            }
            // Only a trim that leaves references alone works in whole
            // nodes; the others look at every entry anyway.
            if approx && !whole && policy == RefPolicy::KeepRef {
                break;
            }
            // Entry by entry.
            let ids: Vec<(usize, StreamId)> = node
                .slots
                .iter()
                .enumerate()
                .filter(|(_, slot)| slot.flags & DELETED == 0)
                .map(|(at, slot)| (at, slot.id))
                .collect();
            let mut stopped = false;
            for (at, id) in ids {
                let stop = match to {
                    TrimTo::MaxLen(max) => self.length <= max,
                    TrimTo::MinId(min) => id >= min,
                };
                if stop {
                    stopped = true;
                    break;
                }
                match policy {
                    RefPolicy::KeepRef => {}
                    RefPolicy::DelRef => {
                        self.drop_references(id);
                    }
                    RefPolicy::Acked => {
                        if !self.acked_by_all(id) {
                            continue;
                        }
                    }
                }
                self.delete_slot(master, at);
                removed += 1;
            }
            if stopped {
                break;
            }
            match master.next() {
                Some(next) => from = next,
                None => break,
            }
        }
        removed
    }

    /// The nodes keyed at or above `from`, in order.
    fn iter_nodes_from(&self, from: StreamId) -> impl Iterator<Item = &Node> {
        self.full
            .range(from..)
            .map(|(_, node)| node)
            .chain(self.tail.iter().filter(move |tail| tail.master >= from))
    }

    fn drop_node(&mut self, master: StreamId) {
        let node = if self.tail.as_ref().is_some_and(|tail| tail.master == master) {
            let node = self.tail.take();
            self.tail = self.full.pop_last().map(|(_, node)| node);
            node
        } else {
            self.full.remove(&master)
        };
        if let Some(node) = node {
            self.length -= u64::from(node.live);
            self.radix.remove(&master.key());
        }
    }

    /// Whether an entry at or after `from` may have been deleted with
    /// `XDEL`, which makes counting the entries after it a guess.
    fn tombstones_from(&self, from: StreamId) -> bool {
        self.length != 0 && self.max_deleted != StreamId::MIN && from <= self.max_deleted
    }

    /// How many entries were ever added up to and including `id`, when that
    /// can be told: Redis's rule. `first` is [`Stream::first_id`].
    fn entries_up_to(&self, id: StreamId, first: StreamId) -> Option<u64> {
        if self.entries_added == 0 {
            return Some(0);
        }
        if self.length == 0 && id <= self.last_id {
            return Some(self.entries_added);
        }
        if id == self.last_id {
            return Some(self.entries_added);
        }
        if self.max_deleted == StreamId::MIN || self.max_deleted < first {
            // Nothing was deleted from the middle, so the entries present
            // are the last ones added.
            if id < first {
                return Some(self.entries_added - self.length);
            }
            if id == first {
                return Some(self.entries_added - self.length + 1);
            }
        }
        None
    }

    /// What Redis takes a group to have read when a payload written before
    /// Redis 7 does not say: its guess at how many entries were ever added
    /// up to and including `id`.
    pub fn estimate_read(&self, id: StreamId) -> Option<u64> {
        self.entries_up_to(id, self.first_id())
    }

    /// How many entries a group has read (`entries-read` as it counts
    /// towards the lag), when that can be told.
    fn read_by(&self, group: &Group, first: StreamId) -> Option<u64> {
        match group.entries_read {
            Some(read) if !self.tombstones_from(group.last_id) => {
                if self.length != 0 && group.last_id < first {
                    // The group is behind entries that were trimmed away.
                    Some(self.entries_added - self.length)
                } else if self.length == 0 && group.last_id <= self.last_id {
                    Some(self.entries_added)
                } else {
                    Some(read)
                }
            }
            _ => self.entries_up_to(group.last_id, first),
        }
    }

    /// `lag`: how many entries the group has still to read, when that can be
    /// told.
    pub fn lag(&self, group: &Group) -> Option<i64> {
        // Nothing to read is no lag, whatever the group was told it read.
        if self.entries_added == 0 || self.length == 0 {
            return Some(0);
        }
        let read = self.read_by(group, self.first_id())?;
        Some(self.entries_added as i64 - read as i64)
    }

    /// What a group's `entries_read` becomes when entry `id` is delivered
    /// to it as new. `first` is [`Stream::first_id`]; the group's `last_id`
    /// is still the one before the delivery.
    pub fn read_after_delivery(&self, group: &Group, id: StreamId, first: StreamId) -> Option<u64> {
        match group.entries_read {
            Some(_) if !self.tombstones_from(group.last_id) => {
                self.read_by(group, first).map(|read| read + 1)
            }
            _ => self.entries_up_to(id, first),
        }
    }

    /// `radix-tree-keys`: how many nodes there are.
    pub fn radix_tree_keys(&self) -> usize {
        self.full.len() + usize::from(self.tail.is_some())
    }

    /// `radix-tree-nodes`: how many nodes Redis's radix tree over the node
    /// keys has, not counting the one each key ends in (see [`Radix`]).
    pub fn radix_tree_nodes(&self) -> usize {
        self.radix.nodes
    }

    /// The radix tree's shape, for a snapshot (see [`Radix::tokens`]).
    pub fn radix_tokens(&self) -> Vec<Bytes> {
        self.radix.tokens()
    }

    /// Take the next of [`Stream::radix_tokens`] from a snapshot, after the
    /// entries: the shape depends on what was deleted, which they do not say.
    pub fn restore_radix(&mut self, token: &[u8]) -> Result<(), &'static str> {
        self.radix.restore(token)
    }

    // ---- snapshots ----------------------------------------------------------

    /// Every node as (entries ever put in it, deleted ones included, in
    /// order): what [`Stream::restore_node`] needs to rebuild it.
    pub fn nodes(&self) -> impl Iterator<Item = NodeView<'_>> {
        self.iter_nodes_from(StreamId::MIN).map(|node| NodeView { node })
    }

    /// The node last started, if there is any.
    pub fn last_node(&self) -> Option<NodeView<'_>> {
        self.tail.as_ref().map(|node| NodeView { node })
    }

    /// Start a new node, as a snapshot recorded it, with the entry it was
    /// started with.
    pub fn restore_node(&mut self, id: StreamId, pairs: &[Bytes], deleted: bool) {
        if let Some(done) = self.tail.take() {
            self.full.insert(done.master, done);
        }
        self.tail = Some(Node::new(id, pairs));
        self.radix.insert(&id.key());
        self.restore_entry(id, pairs, deleted);
    }

    /// Add an entry to the node last started, as a snapshot recorded it.
    pub fn restore_entry(&mut self, id: StreamId, pairs: &[Bytes], deleted: bool) {
        let Some(tail) = self.tail.as_mut() else { return };
        tail.push(id, pairs);
        self.length += 1;
        if deleted {
            if let Some(slot) = tail.slots.last_mut() {
                slot.flags |= DELETED;
            }
            tail.live -= 1;
            self.length -= 1;
        }
    }
}

/// One node of [`Radix`]: `chars` are a run every key below shares
/// (`compressed`, one child) or the bytes the keys below part on (a child
/// each, in byte order). A child of `None` is where a key ends.
#[derive(Debug, Clone, PartialEq, Default)]
struct RadixNode {
    compressed: bool,
    chars: Vec<u8>,
    kids: Vec<Option<Box<RadixNode>>>,
}

impl RadixNode {
    /// Whether deleting a neighbour may fold this node into its parent.
    fn chains(&self) -> bool {
        self.compressed || self.chars.len() == 1
    }

    fn at(&mut self, path: &[usize]) -> &mut RadixNode {
        let mut node = self;
        for &kid in path {
            node = node.kids[kid].as_deref_mut().expect("a path leads through nodes");
        }
        node
    }
}

/// The shape of the radix tree Redis keeps over the node keys, which is all
/// `radix-tree-nodes` reports. It is not used to find anything.
///
/// The shape depends on the order keys came and went in, not only on which
/// are there: adding a key splits a run where the key leaves it, but
/// removing one joins runs back together only part of the way. So the tree
/// is kept as Redis would have it, one step per key added or removed (once
/// per hundred entries, 16 bytes each). The rules were fitted to
/// `XINFO STREAM` on Redis 8.12.2 and agree with it over 30,000 random
/// additions and removals; `nodes` counts every node but the ones keys end
/// in, as Redis does.
#[derive(Debug, Clone, PartialEq)]
struct Radix {
    head: RadixNode,
    nodes: usize,
    /// While a snapshot is being read back: how many children each node on
    /// the way to the one being filled still lacks.
    open: Vec<usize>,
}

impl Default for Radix {
    fn default() -> Radix {
        Radix { head: RadixNode::default(), nodes: 1, open: Vec::new() }
    }
}

impl Radix {
    fn insert(&mut self, key: &[u8; 16]) {
        let mut node = &mut self.head;
        let mut at = 0;
        // Follow the key down to where it leaves the tree.
        while !node.chars.is_empty() {
            let kid = if node.compressed {
                let shared =
                    node.chars.iter().zip(&key[at..]).take_while(|(have, want)| have == want).count();
                at += shared;
                if shared < node.chars.len() {
                    // It leaves in the middle of a run: the run is cut in
                    // up to three, with a branching node at the cut.
                    let after = node.chars.split_off(shared + 1);
                    let cut = node.chars.pop().expect("the byte at the cut");
                    let mut below = node.kids.pop().expect("a run has a child");
                    if !after.is_empty() {
                        let compressed = after.len() > 1;
                        below = Some(Box::new(RadixNode { compressed, chars: after, kids: vec![below] }));
                        self.nodes += 1;
                    }
                    let branch = RadixNode { compressed: false, chars: vec![cut], kids: vec![below] };
                    if shared == 0 {
                        *node = branch;
                    } else {
                        node.compressed = shared > 1;
                        node.kids.push(Some(Box::new(branch)));
                        self.nodes += 1;
                        node = node.kids[0].as_deref_mut().expect("just added");
                    }
                    break;
                }
                0
            } else {
                match node.chars.iter().position(|&have| have == key[at]) {
                    Some(kid) => {
                        at += 1;
                        kid
                    }
                    None => break,
                }
            };
            match node.kids[kid].as_deref_mut() {
                Some(next) => node = next,
                None => return, // already there
            }
        }
        // Add what is left of the key: a branch, then a run.
        while at < key.len() {
            if node.chars.is_empty() && key.len() - at > 1 {
                node.compressed = true;
                node.chars = key[at..].to_vec();
                node.kids = vec![None];
                return;
            }
            let kid = node.chars.partition_point(|&have| have < key[at]);
            node.chars.insert(kid, key[at]);
            at += 1;
            if at == key.len() {
                node.kids.insert(kid, None);
                return;
            }
            node.kids.insert(kid, Some(Box::default()));
            self.nodes += 1;
            node = node.kids[kid].as_deref_mut().expect("just added");
        }
    }

    fn remove(&mut self, key: &[u8; 16]) {
        // The child taken at each node on the way to the key.
        let mut path = Vec::with_capacity(key.len());
        let mut node = &self.head;
        let mut at = 0;
        loop {
            let kid = if node.compressed {
                if !key[at..].starts_with(&node.chars) {
                    return;
                }
                at += node.chars.len();
                0
            } else {
                let Some(kid) = node.chars.iter().position(|&have| at < key.len() && have == key[at])
                else {
                    return;
                };
                at += 1;
                kid
            };
            path.push(kid);
            match node.kids[kid].as_deref() {
                Some(next) => node = next,
                None => break,
            }
        }
        if at != key.len() {
            return;
        }
        // The nodes that led only to this key go with it, up to the first
        // one that branches or the head.
        let mut depth = path.len() - 1;
        while depth > 0 && self.head.at(&path[..depth]).chains() {
            depth -= 1;
            self.nodes -= 1;
        }
        let node = self.head.at(&path[..depth]);
        if node.compressed {
            *node = RadixNode::default();
        } else {
            node.chars.remove(path[depth]);
            node.kids.remove(path[depth]);
        }
        // A branch left with one child is joined to the runs around it,
        // unless that child is a key.
        if node.chars.len() != 1 || node.kids[0].is_none() {
            return;
        }
        while depth > 0 && self.head.at(&path[..depth - 1]).chains() {
            depth -= 1;
        }
        let first = self.head.at(&path[..depth]);
        let mut chars = std::mem::take(&mut first.chars);
        let mut below = first.kids.pop().expect("one child");
        let mut joined = 1;
        // The node above a key is left as it is.
        while let Some(next) = below.as_deref_mut() {
            if !next.chains() || next.kids.last().is_none_or(|kid| kid.is_none()) {
                break;
            }
            chars.append(&mut next.chars);
            below = next.kids.pop().expect("one child");
            joined += 1;
        }
        first.compressed = chars.len() > 1;
        first.chars = chars;
        first.kids.push(below);
        self.nodes -= joined - 1;
    }

    /// The tree as a list a snapshot can hold: each node, parents first, as
    /// `C` or `N` (compressed or not) and its bytes, and `K` where a key
    /// ends.
    fn tokens(&self) -> Vec<Bytes> {
        fn walk(node: &RadixNode, out: &mut Vec<Bytes>) {
            let mut token = Vec::with_capacity(node.chars.len() + 1);
            token.push(if node.compressed { b'C' } else { b'N' });
            token.extend_from_slice(&node.chars);
            out.push(Bytes::from(token));
            for kid in &node.kids {
                match kid {
                    Some(kid) => walk(kid, out),
                    None => out.push(Bytes::from_static(b"K")),
                }
            }
        }
        let mut out = Vec::new();
        walk(&self.head, &mut out);
        out
    }

    /// Take the next of [`Radix::tokens`]; the first starts the tree over.
    fn restore(&mut self, token: &[u8]) -> Result<(), &'static str> {
        let node = match token.split_first() {
            Some((b'K', [])) => None,
            Some((kind @ (b'C' | b'N'), chars)) => {
                let compressed = *kind == b'C';
                if compressed && chars.len() < 2 {
                    return Err("stream index run");
                }
                Some(RadixNode { compressed, chars: chars.to_vec(), kids: Vec::new() })
            }
            _ => return Err("stream index"),
        };
        let wants = node.as_ref().map(|node| if node.compressed { 1 } else { node.chars.len() });
        if self.open.is_empty() {
            let Some(head) = node else { return Err("stream index starts with a key") };
            *self = Radix { head, nodes: 1, open: Vec::new() };
        } else {
            let mut parent = &mut self.head;
            for _ in 1..self.open.len() {
                parent = parent.kids.last_mut().and_then(|kid| kid.as_deref_mut()).ok_or("stream index")?;
            }
            self.nodes += usize::from(node.is_some());
            parent.kids.push(node.map(Box::new));
            if let Some(left) = self.open.last_mut() {
                *left -= 1;
            }
        }
        self.open.extend(wants);
        while self.open.last() == Some(&0) {
            self.open.pop();
        }
        Ok(())
    }
}

/// One node's entries, for a snapshot.
pub struct NodeView<'a> {
    node: &'a Node,
}

impl<'a> NodeView<'a> {
    /// The ID of the first entry ever put in the node: its key.
    pub fn master(&self) -> StreamId {
        self.node.master
    }

    /// The field names of that first entry.
    pub fn fields(&self) -> &'a [Bytes] {
        &self.node.fields
    }

    /// How many of the node's entries are not deleted, and how many are.
    pub fn counts(&self) -> (u64, u64) {
        let live = u64::from(self.node.live);
        (live, self.node.slots.len() as u64 - live)
    }

    /// What Redis's listpack for the node measures, as worked out while
    /// the node was filled.
    pub fn listpack_len(&self) -> usize {
        self.node.lp_bytes
    }

    /// Every entry ever put in the node, with whether it was deleted since.
    pub fn entries(&self) -> impl Iterator<Item = (Entry<'a>, bool)> + 'a {
        let node = self.node;
        node.slots
            .iter()
            .enumerate()
            .map(move |(slot, s)| (Entry { id: s.id, node, slot }, s.flags & DELETED != 0))
    }
}

/// See [`Stream::iter_from`].
pub struct Iter<'a> {
    node: Option<&'a Node>,
    slot: usize,
    rest: btree_map::Range<'a, StreamId, Node>,
    tail: Option<&'a Node>,
}

impl<'a> Iterator for Iter<'a> {
    type Item = Entry<'a>;

    fn next(&mut self) -> Option<Entry<'a>> {
        loop {
            let node = self.node?;
            match node.slots.get(self.slot) {
                Some(slot) => {
                    self.slot += 1;
                    if slot.flags & DELETED == 0 {
                        return Some(Entry { id: slot.id, node, slot: self.slot - 1 });
                    }
                }
                None => {
                    self.node = self.rest.next().map(|(_, node)| node).or_else(|| self.tail.take());
                    self.slot = 0;
                }
            }
        }
    }
}

/// See [`Stream::iter_back_from`].
pub struct RevIter<'a> {
    node: Option<&'a Node>,
    /// One past the next slot to visit.
    slot: usize,
    rest: btree_map::Range<'a, StreamId, Node>,
}

impl<'a> Iterator for RevIter<'a> {
    type Item = Entry<'a>;

    fn next(&mut self) -> Option<Entry<'a>> {
        loop {
            let node = self.node?;
            if self.slot == 0 {
                self.node = self.rest.next_back().map(|(_, node)| node);
                self.slot = self.node.map_or(0, |node| node.slots.len());
                continue;
            }
            self.slot -= 1;
            let slot = &node.slots[self.slot];
            if slot.flags & DELETED == 0 {
                return Some(Entry { id: slot.id, node, slot: self.slot });
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn pairs(items: &[&str]) -> Vec<Bytes> {
        items.iter().map(|item| Bytes::copy_from_slice(item.as_bytes())).collect()
    }

    fn ids(stream: &Stream) -> Vec<StreamId> {
        stream.iter_from(StreamId::MIN).map(|entry| entry.id).collect()
    }

    fn filled(count: u64) -> Stream {
        let mut stream = Stream::new();
        for ms in 1..=count {
            stream.append(StreamId::new(ms, 0), &pairs(&["a", "1"]));
        }
        stream
    }

    #[test]
    fn ids_step_and_print() {
        assert_eq!(StreamId::new(5, u64::MAX).next(), Some(StreamId::new(6, 0)));
        assert_eq!(StreamId::MAX.next(), None);
        assert_eq!(StreamId::new(5, 0).prev(), Some(StreamId::new(4, u64::MAX)));
        assert_eq!(StreamId::MIN.prev(), None);
        assert_eq!(StreamId::new(7, 3).to_string(), "7-3");
        assert!(StreamId::new(1, 9) < StreamId::new(2, 0));
    }

    #[test]
    fn listpack_sizes_follow_redis() {
        assert_eq!(lp_int_size(127), 2);
        assert_eq!(lp_int_size(128), 3);
        assert_eq!(lp_int_size(-1), 3);
        assert_eq!(lp_int_size(4096), 4);
        assert_eq!(lp_int_size(i64::MAX), 10);
        // Canonical integers are stored as integers, nothing else is.
        assert_eq!(lp_string_size(b"0"), 2);
        assert_eq!(lp_string_size(b"-0"), 4);
        assert_eq!(lp_string_size(b"01"), 4);
        assert_eq!(lp_string_size(b"9223372036854775808"), 21);
        assert_eq!(lp_string_size(b""), 2);
        assert_eq!(lp_string_size(&[b'x'; 63]), 65);
        assert_eq!(lp_string_size(&[b'x'; 64]), 67);
        assert_eq!(lp_string_size(&[b'x'; 126]), 130);
    }

    #[test]
    fn a_node_ends_after_a_hundred_entries_or_at_the_byte_limit() {
        let mut stream = filled(100);
        assert_eq!(stream.radix_tree_keys(), 1);
        stream.append(StreamId::new(101, 0), &pairs(&["a", "1"]));
        assert_eq!(stream.radix_tree_keys(), 2);
        // Deleted entries still fill their node.
        let mut holes = filled(99);
        for ms in 1..=50 {
            assert!(holes.delete(StreamId::new(ms, 0)));
        }
        holes.append(StreamId::new(100, 0), &pairs(&["a", "1"]));
        holes.append(StreamId::new(101, 0), &pairs(&["a", "1"]));
        assert_eq!((holes.len(), holes.radix_tree_keys()), (51, 2));
        // 7 + 2 + 2 + 2 + 3 + 2 = 18 bytes of header; each entry is 2 + 2 +
        // 2 + 1003 + 2 = 1011 as a listpack and 1001 as an argument, so the
        // fourth sees 18 + 3033 + 1001 < 4096 and the fifth does not fit.
        let mut big = Stream::new();
        let value = "v".repeat(1000);
        for ms in 1..=5 {
            big.append(StreamId::new(ms, 0), &pairs(&["f", &value]));
            assert_eq!(big.radix_tree_keys(), if ms < 5 { 1 } else { 2 }, "{ms}");
        }
    }

    #[test]
    fn radix_tree_nodes_match_redis() {
        // Measured on Redis 8.12.2 with entries 1-0, 2-0, ...
        let mut stream = Stream::new();
        assert_eq!(stream.radix_tree_nodes(), 1);
        let expected = [(1, 1), (101, 4), (201, 5), (301, 7), (401, 9), (501, 10), (601, 11)];
        let mut at = 0;
        for ms in 1..=650u64 {
            stream.append(StreamId::new(ms, 0), &pairs(&["a", "1"]));
            if at + 1 < expected.len() && expected[at + 1].0 == ms {
                at += 1;
            }
            assert_eq!(stream.radix_tree_nodes(), expected[at].1, "after {ms} entries");
        }
    }

    #[test]
    fn radix_tree_nodes_follow_redis_through_removals() {
        // (added or deleted, ID, `radix-tree-nodes` afterwards) on Redis
        // 8.12.2, every entry big enough to have a node to itself.
        type Step = (bool, u64, u64, usize);
        let traces: [&[Step]; 3] = [
            &[
                (true, 3, 0, 1), (false, 3, 0, 1), (true, 3, 70000, 1), (true, 6, 5, 4),
                (true, 6, 7, 5), (false, 3, 70000, 2), (false, 6, 7, 2), (true, 7, 5, 5),
                (true, 262, 1, 7), (false, 6, 5, 5), (false, 262, 1, 2), (true, 16777478, 300, 5),
                (false, 7, 5, 2), (true, 16777480, 5, 5), (true, 16777480, 6, 6), (false, 16777480, 5, 6),
                (false, 16777478, 300, 2), (false, 16777480, 6, 1), (true, 16777737, 0, 1), (true, 16777992, 300, 4),
                (false, 16777737, 0, 2), (false, 16777992, 300, 1), (true, 33555208, 0, 1), (true, 33555464, 5, 4),
                (false, 33555208, 0, 2), (false, 33555464, 5, 1), (true, 33555465, 0, 1), (false, 33555465, 0, 1),
                (true, 33555468, 0, 1), (false, 33555468, 0, 1), (true, 33555468, 256, 1), (false, 33555468, 256, 1),
                (true, 33621004, 300, 1), (true, 33621004, 556, 4), (false, 33621004, 556, 2), (true, 33621004, 557, 4),
                (false, 33621004, 300, 2), (false, 33621004, 557, 1), (true, 33621004, 813, 1), (true, 33621006, 5, 4),
            ],
            &[
                (true, 65536, 1, 1), (true, 16842752, 1, 4), (false, 16842752, 1, 2), (false, 65536, 1, 1),
                (true, 16842752, 257, 1), (false, 16842752, 257, 1), (true, 16842752, 513, 1), (false, 16842752, 513, 1),
                (true, 16842753, 1, 1), (true, 16842753, 257, 4), (true, 16843010, 0, 7), (true, 33620226, 1, 10),
                (false, 16842753, 1, 8), (false, 16842753, 257, 5), (true, 33620226, 257, 8), (false, 16843010, 0, 4),
                (true, 33620228, 0, 7), (true, 33620231, 300, 8), (false, 33620228, 0, 7), (false, 33620226, 1, 5),
                (false, 33620226, 257, 2), (true, 33620233, 5, 4), (true, 33620233, 6, 5), (true, 33620488, 5, 7),
                (true, 33620745, 0, 8), (true, 33621001, 0, 9), (false, 33621001, 0, 8), (true, 33621001, 70000, 9),
                (false, 33620231, 300, 7), (false, 33620488, 5, 6), (false, 33620233, 6, 6), (false, 33620233, 5, 4),
                (false, 33620745, 0, 2), (false, 33621001, 70000, 1), (true, 33621101, 0, 1), (false, 33621101, 0, 1),
                (true, 33621201, 0, 1), (false, 33621201, 0, 1), (true, 1099545248977, 1, 1), (true, 1099545248977, 3, 2),
            ],
            &[
                (true, 1, 300, 1), (true, 1, 70300, 4), (false, 1, 300, 2), (true, 4, 0, 5),
                (false, 1, 70300, 2), (true, 104, 300, 4), (true, 104, 301, 5), (false, 104, 300, 5),
                (false, 104, 301, 2), (false, 4, 0, 1), (true, 104, 556, 1), (false, 104, 556, 1),
                (true, 104, 558, 1), (false, 104, 558, 1), (true, 105, 0, 1), (true, 105, 256, 4),
                (false, 105, 0, 2), (false, 105, 256, 1), (true, 105, 257, 1), (false, 105, 257, 1),
                (true, 1099511627881, 0, 1), (false, 1099511627881, 0, 1), (true, 1099511627881, 70000, 1), (true, 1099528405097, 1, 4),
                (true, 1099528405197, 0, 7), (false, 1099528405197, 0, 5), (false, 1099528405097, 1, 2), (true, 1099528405453, 5, 4),
                (true, 1099528850023, 0, 6), (true, 1099528850023, 1, 7), (false, 1099511627881, 70000, 5), (false, 1099528850023, 0, 5),
                (false, 1099528850023, 1, 2), (true, 1099528850023, 256, 4), (true, 1099528850024, 0, 7), (false, 1099528850023, 256, 5),
                (true, 1099529833761, 5, 6), (true, 1099529833762, 0, 9), (false, 1099529833762, 0, 7), (false, 1099529833761, 5, 5),
            ],
        ];
        let big = [Bytes::from_static(b"a"), Bytes::from(vec![b'x'; 4200])];
        for trace in traces {
            let mut stream = Stream::new();
            let mut rebuilt = Stream::new();
            for &(add, ms, seq, nodes) in trace {
                let id = StreamId::new(ms, seq);
                if add {
                    stream.append(id, &big);
                } else {
                    assert!(stream.delete(id));
                }
                assert_eq!(stream.radix_tree_nodes(), nodes, "after {id} (added: {add})");
                // The shape survives being written down and read back.
                for token in stream.radix_tokens() {
                    rebuilt.restore_radix(&token).unwrap();
                }
                assert_eq!(rebuilt.radix, stream.radix);
            }
        }
    }

    #[test]
    fn ranges_start_anywhere_and_run_both_ways() {
        let mut stream = filled(350);
        for ms in [1, 100, 101, 150, 350] {
            assert!(stream.delete(StreamId::new(ms, 0)));
        }
        assert!(!stream.delete(StreamId::new(150, 0)));
        let live: Vec<u64> =
            (1..=350).filter(|ms| ![1, 100, 101, 150, 350].contains(ms)).collect();
        assert_eq!(stream.len(), live.len() as u64);
        for start in [0, 1, 2, 99, 100, 101, 102, 150, 200, 201, 349, 350, 351] {
            let got: Vec<u64> =
                stream.iter_from(StreamId::new(start, 0)).map(|entry| entry.id.ms).collect();
            let want: Vec<u64> = live.iter().copied().filter(|ms| *ms >= start).collect();
            assert_eq!(got, want, "from {start}");
            let got: Vec<u64> =
                stream.iter_back_from(StreamId::new(start, 0)).map(|entry| entry.id.ms).collect();
            let want: Vec<u64> = live.iter().rev().copied().filter(|ms| *ms <= start).collect();
            assert_eq!(got, want, "back from {start}");
        }
        assert_eq!(stream.first_id(), StreamId::new(2, 0));
        assert_eq!(stream.last_entry().map(|entry| entry.id.ms), Some(349));
        assert_eq!(stream.max_deleted, StreamId::new(350, 0));
        assert!(stream.get(StreamId::new(150, 0)).is_none());
        assert_eq!(stream.get(StreamId::new(151, 0)).map(|entry| entry.to_vec()), Some(pairs(&["a", "1"])));
    }

    #[test]
    fn entries_keep_their_own_fields() {
        let mut stream = Stream::new();
        stream.append(StreamId::new(1, 0), &pairs(&["a", "1", "b", "2"]));
        stream.append(StreamId::new(2, 0), &pairs(&["a", "x", "b", ""]));
        stream.append(StreamId::new(3, 0), &pairs(&["b", "2", "a", "1"]));
        stream.append(StreamId::new(4, 0), &pairs(&["a", "1"]));
        let all: Vec<Vec<Bytes>> =
            stream.iter_from(StreamId::MIN).map(|entry| entry.to_vec()).collect();
        assert_eq!(
            all,
            vec![
                pairs(&["a", "1", "b", "2"]),
                pairs(&["a", "x", "b", ""]),
                pairs(&["b", "2", "a", "1"]),
                pairs(&["a", "1"]),
            ]
        );
        assert_eq!(stream.get(StreamId::new(3, 0)).map(|entry| entry.len()), Some(2));
    }

    #[test]
    fn exact_trims_cut_into_a_node_and_approximate_ones_do_not() {
        let mut stream = filled(250);
        assert_eq!(stream.trim(TrimTo::MaxLen(240), true, 0, RefPolicy::KeepRef), 0);
        assert_eq!(stream.trim(TrimTo::MaxLen(120), true, 0, RefPolicy::KeepRef), 100);
        assert_eq!(stream.first_id(), StreamId::new(101, 0));
        assert_eq!(stream.trim(TrimTo::MaxLen(120), false, 0, RefPolicy::KeepRef), 30);
        assert_eq!((stream.len(), stream.first_id()), (120, StreamId::new(131, 0)));
        assert_eq!(stream.trim(TrimTo::MinId(StreamId::new(205, 0)), true, 0, RefPolicy::KeepRef), 70);
        assert_eq!(stream.trim(TrimTo::MinId(StreamId::new(205, 0)), false, 0, RefPolicy::KeepRef), 4);
        assert_eq!(ids(&stream).len(), 46);
        // A limit stops an approximate trim before the node that passes it.
        let mut stream = filled(450);
        assert_eq!(stream.trim(TrimTo::MaxLen(0), true, 250, RefPolicy::KeepRef), 200);
        assert_eq!(stream.trim(TrimTo::MaxLen(0), true, 99, RefPolicy::KeepRef), 0);
        assert_eq!(stream.trim(TrimTo::MaxLen(0), false, 0, RefPolicy::KeepRef), 250);
        assert_eq!((stream.len(), stream.radix_tree_keys()), (0, 0));
        assert_eq!(stream.max_deleted, StreamId::MIN);
        assert_eq!(stream.entries_added, 450);
    }

    #[test]
    fn pending_entries_are_indexed_by_id_by_owner_and_by_time() {
        let mut group = Group::new(StreamId::MIN, None);
        let (_, created) = group.consumer(b"a", 5);
        assert!(created);
        assert!(!group.consumer(b"a", 9).1);
        group.consumer(b"b", 5);
        let a = group.consumer_name(b"a").unwrap();
        let b = group.consumer_name(b"b").unwrap();
        let id = |ms| StreamId::new(ms, 0);
        group.set_pending(id(3), Some(&a), 1000, 1);
        group.set_pending(id(1), Some(&a), 1000, 1);
        group.set_pending(id(2), Some(&b), 500, 1);
        let order: Vec<u64> = group.pending_by_time().map(|(_, id)| id.ms).collect();
        assert_eq!(order, vec![2, 3, 1]);
        // Handing an entry over moves it.
        group.set_pending(id(3), Some(&b), 1000, 2);
        let order: Vec<u64> = group.pending_by_time().map(|(_, id)| id.ms).collect();
        assert_eq!(order, vec![2, 1, 3]);
        assert_eq!(group.consumers[&a].pending.len(), 1);
        assert_eq!(group.consumers[&b].pending.len(), 2);
        group.set_pending(id(1), None, 0, 0);
        assert_eq!(group.nacked(), 1);
        assert!(group.consumers[&a].pending.is_empty());
        assert_eq!(group.remove_consumer(b"b"), Some(2));
        assert_eq!(group.remove_consumer(b"b"), None);
        assert_eq!(group.pending().len(), 1);
        assert!(group.remove_pending(id(1)).is_some());
        assert_eq!(group.nacked(), 0);
        assert_eq!(group.pending_by_time().count(), 0);
    }

    #[test]
    fn idempotent_messages_are_forgotten_by_count_and_by_age() {
        let mut idmp = Idmp { maxsize: 2, duration: 1, ..Idmp::default() };
        let iid = |name: &str| Bytes::copy_from_slice(name.as_bytes());
        idmp.sweep(10);
        idmp.record(b"p", iid("a"), StreamId::new(10_000, 0));
        idmp.record(b"p", iid("b"), StreamId::new(10_500, 0));
        idmp.record(b"p", iid("c"), StreamId::new(10_900, 0));
        assert_eq!(idmp.lookup(b"p", &iid("a")), None);
        assert_eq!(idmp.lookup(b"p", &iid("b")), Some(StreamId::new(10_500, 0)));
        assert_eq!((idmp.added, idmp.tracked(10_999)), (3, (1, 2)));
        // Nothing is forgotten until the second turns.
        assert!(!idmp.sweep_due(10_999));
        assert!(idmp.sweep_due(11_000));
        assert_eq!(idmp.tracked(11_000), (1, 2));
        assert!(!idmp.sweep(11));
        // At second 12 the entries from 10.5 s and 10.9 s are over a second old.
        assert_eq!(idmp.tracked(12_100), (0, 0));
        assert!(idmp.sweep(12));
        assert_eq!(idmp.lookup(b"p", &iid("b")), None);
        assert!(idmp.producers.is_empty());
    }

    /// `XSETID` can take the last ID back below an entry that was deleted
    /// (by a trim that keeps no record of it), and what is added then
    /// comes after that entry with a lower ID.
    #[test]
    fn entries_are_found_past_a_deleted_one_with_a_higher_id() {
        let id = |ms: u64| StreamId::new(ms, 0);
        let mut stream = Stream::new();
        stream.append(id(5), &pairs(&["a", "b"]));
        stream.append(id(10), &pairs(&["a", "b"]));
        assert!(stream.delete(id(10)));
        stream.last_id = id(6);
        stream.append(id(7), &pairs(&["a", "b"]));
        stream.append(id(10), &pairs(&["a", "c"]));
        assert_eq!(stream.radix_tree_keys(), 1);
        assert_eq!(ids(&stream), [id(5), id(7), id(10)]);
        assert!(stream.contains(id(7)) && stream.contains(id(10)) && !stream.contains(id(8)));
        assert_eq!(stream.iter_from(id(6)).map(|entry| entry.id).collect::<Vec<_>>(), [id(7), id(10)]);
        assert_eq!(stream.iter_from(id(8)).map(|entry| entry.id).collect::<Vec<_>>(), [id(10)]);
        assert_eq!(stream.iter_back_from(id(8)).map(|entry| entry.id).collect::<Vec<_>>(), [id(7), id(5)]);
        assert_eq!(stream.iter_back_from(id(4)).count(), 0);
        assert_eq!(stream.get(id(10)).map(|entry| entry.to_vec()), Some(pairs(&["a", "c"])));
        assert!(stream.delete(id(7)));
        assert!(!stream.delete(id(7)));
        assert_eq!(ids(&stream), [id(5), id(10)]);
    }

    #[test]
    fn idempotent_messages_are_dumped_and_loaded_by_the_millisecond() {
        let mut idmp = Idmp { duration: 1, ..Idmp::default() };
        let iid = |name: &str| Bytes::copy_from_slice(name.as_bytes());
        idmp.sweep(10);
        idmp.record(b"p", iid("a"), StreamId::new(10_000, 0));
        idmp.record(b"p", iid("b"), StreamId::new(10_500, 0));
        idmp.record(b"q", iid("c"), StreamId::new(10_100, 0));
        let names = |idmp: &Idmp, now: u64| -> Vec<(Bytes, usize)> {
            idmp.dumped(now).into_iter().map(|(name, kept)| (name.clone(), kept.len())).collect()
        };
        assert_eq!(names(&idmp, 10_999), [(iid("p"), 2), (iid("q"), 1)]);
        // A message is stale a full duration after its ID, to the
        // millisecond; its producer is written until the timer drops it.
        assert!(!idmp.stale(StreamId::new(10_000, 0), 10_999));
        assert!(idmp.stale(StreamId::new(10_000, 0), 11_000));
        assert_eq!(names(&idmp, 11_000), [(iid("p"), 1), (iid("q"), 1)]);
        assert_eq!(names(&idmp, 11_100), [(iid("p"), 1), (iid("q"), 0)]);
        // The timer, at second 12, finds every message over a second old.
        assert_eq!(names(&idmp, 12_000), []);

        // Loading keeps the first of two messages with one ID, and any number.
        let mut loaded = Idmp { maxsize: 1, ..Idmp::default() };
        let messages = vec![
            (iid("x"), StreamId::new(5, 0)),
            (iid("y"), StreamId::new(6, 0)),
            (iid("x"), StreamId::new(7, 0)),
        ];
        assert!(loaded.load(b"p", messages));
        assert!(!loaded.load(b"p", Vec::new()));
        assert_eq!(loaded.lookup(b"p", &iid("x")), Some(StreamId::new(5, 0)));
        assert_eq!(loaded.producers[&iid("p")].len(), 2);
        assert_eq!(loaded.added, 0);
    }
}
