//! Vector sets: elements with a vector each, kept in an HNSW graph for
//! similarity search. The commands are in [`crate::commands::vectors`], the
//! `FILTER` language in [`crate::vector_filter`].
//!
//! # What is exact, and what is not
//!
//! Everything a client can read back about one element is computed as the
//! reference (Redis 8.12.2, the `vectorset` module, as built for
//! linux/arm64) computes it, bit for bit: the normalised vector, its 8 bit
//! and 1 bit quantizations, the random projection of `REDUCE`, the distance
//! between two vectors and the score made of it. The reference's compiler
//! fuses multiplications into additions wherever C allows it, so the order
//! of the operations in [`norm_squared`], [`dot`], [`project`] and
//! [`VectorSet::distance_to`] is not an accident: each was fitted against
//! the reference's replies, and each has a test of recorded values.
//!
//! The graph is not the reference's: a node's level comes from this set's
//! own generator, and the neighbours are chosen by the usual heuristic, not
//! by the reference's code. So a search over the graph
//! ([`VectorSet::search`]) is approximate here as it is there, and the two
//! may answer differently where the graph does not reach every element. The
//! exact scan ([`VectorSet::scan`], `VSIM ... TRUTH`) does answer as the
//! reference does, ties included.
//!
//! # Determinism
//!
//! Nothing in a set depends on anything but the commands it was given, in
//! order: the level generator is seeded the same for every set and its
//! state is part of the value, nodes are numbered in the order they came,
//! and ties are broken by those numbers. Replaying the same `VADD`s and
//! `VREM`s therefore rebuilds the same graph, which is what lets the
//! journal log these commands as themselves. A snapshot writes the graph
//! as it is ([`VectorSet::save`], [`VectorSet::load`]).

use bytes::Bytes;
use std::cell::RefCell;
use std::cmp::Ordering;
use std::collections::{BTreeMap, BinaryHeap};
use std::ops::Bound;

/// No node: the end of a list, or the entry point of an empty graph.
const NONE: u32 = u32::MAX;

/// The highest level a node can be given.
pub(crate) const MAX_LEVEL: usize = 16;

/// The links a node keeps per layer unless `VADD ... M` says otherwise.
pub const DEFAULT_M: u32 = 16;

/// The candidates an insertion looks at unless `VADD ... EF` says otherwise.
pub const DEFAULT_EF_CONSTRUCTION: usize = 200;

/// The seed of every set's level generator.
const SEED: u64 = 0x9E37_79B9_7F4A_7C15;

/// How a set keeps its vectors.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Quant {
    /// As 32 bit floats (`NOQUANT`).
    F32,
    /// One signed byte per component (`Q8`, the default).
    Q8,
    /// One bit per component (`BIN`).
    Bin,
}

impl Quant {
    /// The name `VINFO` and `VEMB ... RAW` give it.
    pub fn name(self) -> &'static str {
        match self {
            Quant::F32 => "f32",
            Quant::Q8 => "int8",
            Quant::Bin => "bin",
        }
    }
}

// ---------------------------------------------------------------------------
// Kernels
// ---------------------------------------------------------------------------

/// `x0*y0 + x1*y1 + x2*y2 + x3*y3` as the reference's compiler evaluates
/// it: the second product alone, the others fused into the sum.
#[inline(always)]
fn quad(x: &[f32], y: &[f32]) -> f32 {
    let t = x[0].mul_add(y[0], x[1] * y[1]);
    let t = x[2].mul_add(y[2], t);
    x[3].mul_add(y[3], t)
}

/// The sum of the squares of `x`, in the reference's order: four at a time
/// into one sum, then the rest one by one.
pub fn norm_squared(x: &[f32]) -> f32 {
    let mut sum = 0.0f32;
    let mut chunks = x.chunks_exact(4);
    for chunk in &mut chunks {
        sum += quad(chunk, chunk);
    }
    for &v in chunks.remainder() {
        sum = v.mul_add(v, sum);
    }
    sum
}

/// The dot product of `x` and `y`, in the reference's order: eight at a
/// time into two sums, the rest one by one into the first.
pub fn dot(x: &[f32], y: &[f32]) -> f32 {
    let mut first = 0.0f32;
    let mut second = 0.0f32;
    let mut xs = x.chunks_exact(8);
    let mut ys = y.chunks_exact(8);
    for (a, b) in (&mut xs).zip(&mut ys) {
        first += quad(&a[..4], &b[..4]);
        second += quad(&a[4..], &b[4..]);
    }
    for (&a, &b) in xs.remainder().iter().zip(ys.remainder()) {
        first = a.mul_add(b, first);
    }
    first + second
}

/// Scale `x` to length one and return the length it had. A vector of
/// zeroes is left alone and said to have length one.
pub fn normalize(x: &mut [f32]) -> f32 {
    let squared = norm_squared(x);
    if squared == 0.0 {
        return 1.0;
    }
    let l2 = squared.sqrt();
    for v in x.iter_mut() {
        *v /= l2;
    }
    l2
}

/// The projection `REDUCE` applies: `input` times a fixed matrix of
/// `output` rows whose entries are `1/sqrt(n)` with the signs of a
/// Hadamard matrix (row `j`, column `i`: minus when `i & j` has an odd
/// number of bits). The reference adds the products one by one, fusing
/// only those of the last `n % 4` columns.
pub fn project(input: &[f32], output: usize) -> Vec<f32> {
    let n = input.len();
    let scale = (1.0f64 / (n as f64).sqrt()) as f32;
    let plain = n - n % 4;
    (0..output)
        .map(|row| {
            let mut sum = 0.0f32;
            for (column, &v) in input.iter().enumerate() {
                let weight = if (column & row).count_ones() % 2 == 0 { scale } else { -scale };
                if column < plain {
                    sum += weight * v;
                } else {
                    sum = weight.mul_add(v, sum);
                }
            }
            sum
        })
        .collect()
}

/// The default `output` by `input` projection matrix [`project`] uses,
/// row by row.
pub fn default_projection_matrix(input: u32, output: u32) -> Vec<f32> {
    let n = input as usize;
    let rows = output as usize;
    let scale = (1.0f64 / (n as f64).sqrt()) as f32;
    let mut matrix = Vec::with_capacity(rows * n);
    for row in 0..rows {
        for column in 0..n {
            let weight = if (column & row).count_ones() % 2 == 0 { scale } else { -scale };
            matrix.push(weight);
        }
    }
    matrix
}

/// The largest magnitude in `x` and its components as signed bytes of it.
fn quantize(x: &[f32]) -> (Vec<i8>, f32) {
    let mut range = 0.0f32;
    for &v in x {
        if v.abs() > range {
            range = v.abs();
        }
    }
    if range == 0.0 {
        return (vec![0; x.len()], 0.0);
    }
    let scale = 127.0f32 / range;
    (x.iter().map(|&v| (v * scale).round() as i8).collect(), range)
}

/// One bit per component of `x`, set where it is positive, sixty-four to a
/// word from the lowest bit up.
fn binarize(x: &[f32]) -> Vec<u64> {
    let mut words = vec![0u64; x.len().div_ceil(64)];
    for (i, &v) in x.iter().enumerate() {
        if v > 0.0 {
            words[i / 64] |= 1 << (i % 64);
        }
    }
    words
}

fn dot_i8(x: &[i8], y: &[i8]) -> i32 {
    x.iter().zip(y).map(|(&a, &b)| i32::from(a) * i32::from(b)).sum()
}

fn distance_q8(x: &[i8], x_range: f32, y: &[i8], y_range: f32) -> f32 {
    if x_range == 0.0 || y_range == 0.0 {
        return 1.0;
    }
    let scale = (x_range / 127.0) * (y_range / 127.0);
    // The reference computes `1 - dot * scale` in C. Its arm64 build fuses
    // the multiplication into the subtraction and its x86-64 build does not,
    // so the last bit of a score follows the processor of the build.
    let dot = dot_i8(x, y) as f32;
    let distance = if cfg!(target_arch = "aarch64") { (-dot).mul_add(scale, 1.0) } else { 1.0 - dot * scale };
    distance.clamp(0.0, 2.0)
}

fn distance_bin(x: &[u64], y: &[u64], dim: u32) -> f32 {
    let differing: u32 = x.iter().zip(y).map(|(a, b)| (a ^ b).count_ones()).sum();
    (differing * 2) as f32 / dim as f32
}

/// The score `VSIM` reports for a distance.
pub fn score(distance: f32) -> f64 {
    1.0 - f64::from(distance) / 2.0
}

/// The score `VLINKS` reports for a distance: computed in single precision.
pub fn link_score(distance: f32) -> f64 {
    f64::from(1.0f32 - distance / 2.0f32)
}

// ---------------------------------------------------------------------------
// The set
// ---------------------------------------------------------------------------

/// The number `VINFO` shows as `vset-uid`: sets are numbered from 0 as this
/// process makes them, as in the reference. It says nothing about what a
/// set holds, so two sets are equal whatever their numbers.
#[derive(Debug, Clone, Copy)]
struct Uid(u64);

impl PartialEq for Uid {
    fn eq(&self, _: &Uid) -> bool {
        true
    }
}

static NEXT_UID: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(0);

/// The vectors of a set, one after the other, a node's at its slot.
#[derive(Debug, Clone, PartialEq)]
enum Data {
    F32(Vec<f32>),
    Q8(Vec<i8>),
    Bin(Vec<u64>),
}

/// A vector to search for, in the form the set keeps its own.
#[derive(Debug, Clone, PartialEq)]
pub enum Query {
    F32(Vec<f32>),
    Q8(Vec<i8>, f32),
    Bin(Vec<u64>),
}

#[derive(Debug, Clone, PartialEq, Default)]
struct Node {
    name: Bytes,
    attr: Option<Bytes>,
    /// Its number: nodes are numbered from 1 in the order they were added.
    uid: u64,
    /// The length the vector had before it was normalised.
    l2: f32,
    /// The largest magnitude of the normalised vector (8 bit sets only).
    range: f32,
    live: bool,
    /// The node added before this one, and the one added after it.
    older: u32,
    newer: u32,
    /// The neighbours at each layer, `links[0]` at the bottom.
    links: Vec<Vec<u32>>,
}

/// A vector set.
#[derive(Debug, Clone, PartialEq)]
pub struct VectorSet {
    dim: u32,
    quant: Quant,
    m: u32,
    /// The dimension of the vectors `REDUCE` projects from; 0 without it.
    proj_input: u32,
    /// A projection matrix (`dim` rows of `proj_input` floats) brought in by
    /// `RESTORE`, when it is not the default Hadamard one.
    proj_matrix: Option<Vec<f32>>,
    nodes: Vec<Node>,
    free: Vec<u32>,
    names: BTreeMap<Bytes, u32>,
    data: Data,
    entry: u32,
    max_level: usize,
    newest: u32,
    last_uid: u64,
    attribs: usize,
    rng: u64,
    uid: Uid,
}

/// A distance that sorts, with the node's number to settle ties.
#[derive(Debug, Clone, Copy, PartialEq)]
struct Near {
    distance: f32,
    uid: u64,
    slot: u32,
}

impl Eq for Near {}

impl Ord for Near {
    fn cmp(&self, other: &Self) -> Ordering {
        self.distance
            .total_cmp(&other.distance)
            // Of two as near, the newer one first.
            .then(other.uid.cmp(&self.uid))
    }
}

impl PartialOrd for Near {
    fn partial_cmp(&self, other: &Self) -> Option<Ordering> {
        Some(self.cmp(other))
    }
}

/// Which nodes a search has seen: a mark per slot, kept between searches
/// so that none has to clear it.
#[derive(Default)]
struct Visited {
    marks: Vec<u32>,
    epoch: u32,
}

impl Visited {
    fn start(&mut self, slots: usize) {
        if self.marks.len() < slots {
            self.marks.resize(slots, 0);
        }
        self.epoch = self.epoch.wrapping_add(1);
        if self.epoch == 0 {
            self.marks.iter_mut().for_each(|mark| *mark = 0);
            self.epoch = 1;
        }
    }

    /// Mark `slot`; whether it was unmarked.
    fn visit(&mut self, slot: u32) -> bool {
        let mark = &mut self.marks[slot as usize];
        let fresh = *mark != self.epoch;
        *mark = self.epoch;
        fresh
    }
}

thread_local! {
    static VISITED: RefCell<Visited> = RefCell::new(Visited::default());
}

/// A predicate over an element's raw attributes (`None` if it has none).
pub type AttrFilter<'a> = &'a dyn Fn(Option<&Bytes>) -> bool;

/// An element a search found.
#[derive(Debug, Clone, PartialEq)]
pub struct Hit<'a> {
    pub name: &'a Bytes,
    pub attr: Option<&'a Bytes>,
    pub distance: f32,
}

/// One live node of a set as `DUMP` writes it.
pub struct DumpNode<'a> {
    pub name: &'a Bytes,
    pub attr: Option<&'a Bytes>,
    pub raw_vec: Vec<u8>,
    pub uid: u64,
    pub l2: f32,
    pub range: f32,
    /// For each layer `0..=level`: `(neighbor_uids, worst_dist, worst_idx)`.
    pub layers: Vec<(Vec<u64>, f32, u32)>,
}

/// One node read back by `RESTORE`, before neighbor UIDs are resolved to slots.
pub struct RestoredNode {
    pub name: Bytes,
    pub attr: Option<Bytes>,
    pub raw_vec: Bytes,
    pub uid: u64,
    pub l2: f32,
    pub range: f32,
    pub layers: Vec<Vec<u64>>,
}

impl VectorSet {
    /// An empty set of `dim`-dimensional vectors.
    pub fn new(dim: u32, quant: Quant, m: u32, proj_input: u32) -> VectorSet {
        VectorSet {
            dim,
            quant,
            m,
            proj_input,
            proj_matrix: None,
            nodes: Vec::new(),
            free: Vec::new(),
            names: BTreeMap::new(),
            data: match quant {
                Quant::F32 => Data::F32(Vec::new()),
                Quant::Q8 => Data::Q8(Vec::new()),
                Quant::Bin => Data::Bin(Vec::new()),
            },
            entry: NONE,
            max_level: 0,
            newest: NONE,
            last_uid: 0,
            attribs: 0,
            rng: SEED,
            uid: Uid(NEXT_UID.fetch_add(1, std::sync::atomic::Ordering::Relaxed)),
        }
    }

    pub fn len(&self) -> usize {
        self.names.len()
    }

    pub fn is_empty(&self) -> bool {
        self.names.is_empty()
    }

    pub fn dim(&self) -> u32 {
        self.dim
    }

    pub fn quant(&self) -> Quant {
        self.quant
    }

    pub fn m(&self) -> u32 {
        self.m
    }

    /// The dimension `REDUCE` projects from, or 0.
    pub fn proj_input(&self) -> u32 {
        self.proj_input
    }

    /// Project `input` (of length `proj_input`) to `dim` components, using
    /// the matrix `RESTORE` loaded if it differs from [`project`]'s.
    pub fn project(&self, input: &[f32]) -> Vec<f32> {
        debug_assert_eq!(input.len(), self.proj_input as usize);
        let Some(matrix) = &self.proj_matrix else {
            return project(input, self.dim as usize);
        };
        let n = input.len();
        let plain = n - n % 4;
        (0..self.dim as usize)
            .map(|row| {
                let weights = &matrix[row * n..(row + 1) * n];
                let mut sum = 0.0f32;
                for (column, (&weight, &v)) in weights.iter().zip(input).enumerate() {
                    if column < plain {
                        sum += weight * v;
                    } else {
                        sum = weight.mul_add(v, sum);
                    }
                }
                sum
            })
            .collect()
    }

    /// The `proj_input * dim` little-endian floats of the projection matrix,
    /// if this set uses projection.
    pub fn projection_matrix_bytes(&self) -> Option<Vec<u8>> {
        if self.proj_input == 0 {
            return None;
        }
        let default;
        let floats = match &self.proj_matrix {
            Some(matrix) => matrix.as_slice(),
            None => {
                default = default_projection_matrix(self.proj_input, self.dim);
                default.as_slice()
            }
        };
        Some(floats.iter().flat_map(|v| v.to_le_bytes()).collect())
    }

    /// Whether at least one live node has a non-empty attribute.
    pub fn has_nonempty_attrs(&self) -> bool {
        self.nodes
            .iter()
            .any(|node| node.live && node.attr.as_ref().is_some_and(|attr| !attr.is_empty()))
    }

    /// Every live node from newest to oldest (matching Redis's linked-list
    /// traversal order), ready for `DUMP`.
    pub fn dump_nodes(&self) -> Vec<DumpNode<'_>> {
        let mut out = Vec::with_capacity(self.len());
        let mut cur = self.newest;
        while cur != NONE {
            let slot = cur;
            let node = &self.nodes[slot as usize];
            cur = node.older;
            let layers = node
                .links
                .iter()
                .map(|links| {
                    let neighbors: Vec<u64> =
                        links.iter().map(|&other| self.nodes[other as usize].uid).collect();
                    let (mut worst_dist, mut worst_idx) = (0.0f32, 0u32);
                    for (idx, &other) in links.iter().enumerate() {
                        let dist = self.distance_between(slot, other);
                        if idx == 0 || dist > worst_dist {
                            worst_dist = dist;
                            worst_idx = idx as u32;
                        }
                    }
                    (neighbors, worst_dist, worst_idx)
                })
                .collect();
            out.push(DumpNode {
                name: &node.name,
                attr: node.attr.as_ref().filter(|attr| !attr.is_empty()),
                raw_vec: self.stored_bytes(slot as usize),
                uid: node.uid,
                l2: node.l2,
                range: node.range,
                layers,
            });
        }
        out
    }

    /// Build a set from what `RESTORE` decoded, validating all graph invariants
    /// and preserving Redis's head-insertion node order across `DUMP`/`RESTORE`.
    pub fn from_dump(
        dim: u32,
        quant: Quant,
        m: u32,
        proj_input: u32,
        proj_matrix: Option<Vec<f32>>,
        nodes: Vec<RestoredNode>,
    ) -> Result<VectorSet, &'static str> {
        if dim == 0 || !(4..=4096).contains(&m) || nodes.is_empty() || nodes.len() >= NONE as usize {
            return Err("vector set header");
        }
        let proj_matrix = match (proj_input, proj_matrix) {
            (0, None) => None,
            (0, Some(_)) | (_, None) => return Err("vector set projection"),
            (input, Some(matrix)) => {
                let expected = (input as usize).checked_mul(dim as usize).ok_or("vector set projection")?;
                if matrix.len() != expected {
                    return Err("vector set projection");
                }
                let default = default_projection_matrix(input, dim);
                let is_default = matrix.iter().zip(&default).all(|(a, b)| a.to_bits() == b.to_bits());
                (!is_default).then_some(matrix)
            }
        };

        let mut uid_to_slot: Vec<(u64, u32)> = nodes
            .iter()
            .enumerate()
            .map(|(idx, node)| (node.uid, idx as u32))
            .collect();
        uid_to_slot.sort_unstable_by_key(|&(uid, _)| uid);
        if uid_to_slot[0].0 == 0 || uid_to_slot.windows(2).any(|pair| pair[0].0 == pair[1].0) {
            return Err("vector set uid");
        }
        let max_uid = uid_to_slot.last().expect("non-empty").0;

        let mut set = VectorSet::new(dim, quant, m, proj_input);
        set.proj_matrix = proj_matrix;
        let count = nodes.len();
        let stride = set.stride();
        let cells = count.checked_mul(stride).ok_or("vector set size")?;
        set.nodes = Vec::with_capacity(count);
        match &mut set.data {
            Data::F32(data) => data.resize(cells, 0.0),
            Data::Q8(data) => data.resize(cells, 0),
            Data::Bin(data) => data.resize(cells, 0),
        }

        let tail_bits = (dim % 64) as usize;
        for (idx, item) in nodes.iter().enumerate() {
            let slot = idx as u32;
            if item.layers.is_empty() || item.layers.len() > MAX_LEVEL + 1 {
                return Err("vector set layers");
            }
            let at = idx * stride;
            match &mut set.data {
                Data::F32(data) => {
                    if item.raw_vec.len() != stride.checked_mul(4).ok_or("vector set vector")? {
                        return Err("vector set vector");
                    }
                    for (cell, bytes) in data[at..at + stride].iter_mut().zip(item.raw_vec.chunks_exact(4)) {
                        *cell = f32::from_le_bytes([bytes[0], bytes[1], bytes[2], bytes[3]]);
                    }
                }
                Data::Q8(data) => {
                    if item.raw_vec.len() != stride {
                        return Err("vector set vector");
                    }
                    for (cell, &byte) in data[at..at + stride].iter_mut().zip(item.raw_vec.iter()) {
                        *cell = byte as i8;
                    }
                }
                Data::Bin(data) => {
                    if item.raw_vec.len() != stride.checked_mul(8).ok_or("vector set vector")? {
                        return Err("vector set vector");
                    }
                    for (cell, bytes) in data[at..at + stride].iter_mut().zip(item.raw_vec.chunks_exact(8)) {
                        let mut word = [0u8; 8];
                        word.copy_from_slice(bytes);
                        *cell = u64::from_le_bytes(word);
                    }
                    if tail_bits != 0 && (data[at + stride - 1] >> tail_bits) != 0 {
                        return Err("vector set bin padding");
                    }
                }
            }
            if set.names.insert(item.name.clone(), slot).is_some() {
                return Err("vector set duplicate name");
            }
            let mut links = Vec::with_capacity(item.layers.len());
            for (layer, neighbor_uids) in item.layers.iter().enumerate() {
                if neighbor_uids.len() > set.max_links(layer) {
                    return Err("vector set max links");
                }
                let mut resolved = Vec::with_capacity(neighbor_uids.len());
                for &neighbor_uid in neighbor_uids {
                    let other = uid_to_slot
                        .binary_search_by_key(&neighbor_uid, |&(uid, _)| uid)
                        .map(|pos| uid_to_slot[pos].1)
                        .map_err(|_| "vector set neighbor uid")?;
                    if other == slot
                        || nodes[other as usize].layers.len() <= layer
                        || resolved.contains(&other)
                    {
                        return Err("vector set link");
                    }
                    resolved.push(other);
                }
                links.push(resolved);
            }
            let attr = item.attr.clone().filter(|attr| !attr.is_empty());
            if attr.is_some() {
                set.attribs += 1;
            }
            let older = if idx == 0 { NONE } else { (idx - 1) as u32 };
            let newer = if idx + 1 == count { NONE } else { (idx + 1) as u32 };
            set.nodes.push(Node {
                name: item.name.clone(),
                attr,
                uid: item.uid,
                l2: item.l2,
                range: if quant == Quant::Q8 { item.range } else { 0.0 },
                live: true,
                older,
                newer,
                links,
            });
        }

        set.newest = (count - 1) as u32;
        set.last_uid = max_uid;
        let mut best_slot = 0u32;
        let mut best_level = 0usize;
        for (idx, node) in set.nodes.iter().enumerate() {
            let level = node.links.len() - 1;
            if level > best_level {
                best_level = level;
                best_slot = idx as u32;
            }
        }
        set.entry = best_slot;
        set.max_level = best_level;
        set.check().map_err(|_| "vector set graph")?;
        Ok(set)
    }

    pub fn max_level(&self) -> usize {
        self.max_level
    }

    /// The number the newest node was given: how many `VADD`s succeeded.
    pub fn last_uid(&self) -> u64 {
        self.last_uid
    }

    /// This set's number among those the process has made.
    pub fn uid(&self) -> u64 {
        self.uid.0
    }

    /// How many elements have attributes.
    pub fn attribs(&self) -> usize {
        self.attribs
    }

    pub fn contains(&self, name: &[u8]) -> bool {
        self.names.contains_key(name)
    }

    /// The attributes of `name`: `None` if there is no such element,
    /// `Some(None)` if it has none.
    pub fn attr(&self, name: &[u8]) -> Option<Option<&Bytes>> {
        let slot = *self.names.get(name)?;
        Some(self.nodes[slot as usize].attr.as_ref())
    }

    /// Give `name` the attributes `attr`, or take them away if it is empty.
    /// False if there is no such element.
    pub fn set_attr(&mut self, name: &[u8], attr: &[u8]) -> bool {
        let Some(&slot) = self.names.get(name) else {
            return false;
        };
        let node = &mut self.nodes[slot as usize];
        if node.attr.is_some() {
            self.attribs -= 1;
        }
        node.attr = (!attr.is_empty()).then(|| Bytes::copy_from_slice(attr));
        if node.attr.is_some() {
            self.attribs += 1;
        }
        true
    }

    /// The elements from `start` to `end` in byte order.
    pub fn range<'a>(
        &'a self,
        start: Bound<&'a [u8]>,
        end: Bound<&'a [u8]>,
    ) -> impl Iterator<Item = &'a Bytes> + 'a {
        // A range that is empty or upside down panics in `BTreeMap::range`.
        let empty = match (start, end) {
            (Bound::Included(a), Bound::Included(b)) => a > b,
            (Bound::Included(a) | Bound::Excluded(a), Bound::Included(b) | Bound::Excluded(b)) => a >= b,
            _ => false,
        };
        let bounds = if empty { (Bound::Unbounded, Bound::Excluded(&[][..])) } else { (start, end) };
        self.names.range::<[u8], _>(bounds).map(|(name, _)| name)
    }

    /// The element at `index` of the slots, if that slot is in use: for
    /// picking elements at random.
    pub fn slot_name(&self, index: usize) -> Option<&Bytes> {
        let node = self.nodes.get(index)?;
        node.live.then_some(&node.name)
    }

    /// How many slots there are, used or not.
    pub fn slots(&self) -> usize {
        self.nodes.len()
    }

    /// Every element, oldest first.
    pub fn names_by_age(&self) -> Vec<&Bytes> {
        let mut names = Vec::with_capacity(self.len());
        let mut slot = self.newest;
        while slot != NONE {
            let node = &self.nodes[slot as usize];
            names.push(&node.name);
            slot = node.older;
        }
        names.reverse();
        names
    }

    fn stride(&self) -> usize {
        match self.quant {
            Quant::Bin => (self.dim as usize).div_ceil(64),
            _ => self.dim as usize,
        }
    }

    /// The vector of `name` as `VEMB` shows it: scaled back to the length
    /// it was given with (a 1 bit vector is shown as ones and minus ones).
    pub fn embedding(&self, name: &[u8]) -> Option<Vec<f32>> {
        let slot = *self.names.get(name)? as usize;
        let node = &self.nodes[slot];
        let stride = self.stride();
        let at = slot * stride;
        Some(match &self.data {
            Data::F32(data) => data[at..at + stride].iter().map(|&v| v * node.l2).collect(),
            Data::Q8(data) => data[at..at + stride]
                .iter()
                .map(|&q| ((f32::from(q) * node.range) / 127.0) * node.l2)
                .collect(),
            Data::Bin(data) => (0..self.dim as usize)
                .map(|i| if data[at + i / 64] >> (i % 64) & 1 == 1 { 1.0 } else { -1.0 })
                .collect(),
        })
    }

    /// What `VEMB ... RAW` shows of `name`: the stored bytes, the length
    /// the vector was given with, and for an 8 bit set the quantization
    /// range.
    pub fn raw(&self, name: &[u8]) -> Option<(Vec<u8>, f32, Option<f32>)> {
        let slot = *self.names.get(name)? as usize;
        let node = &self.nodes[slot];
        Some((self.stored_bytes(slot), node.l2, (self.quant == Quant::Q8).then_some(node.range)))
    }

    fn stored_bytes(&self, slot: usize) -> Vec<u8> {
        let stride = self.stride();
        let at = slot * stride;
        match &self.data {
            Data::F32(data) => data[at..at + stride].iter().flat_map(|v| v.to_le_bytes()).collect(),
            Data::Q8(data) => data[at..at + stride].iter().map(|&q| q as u8).collect(),
            Data::Bin(data) => data[at..at + stride].iter().flat_map(|w| w.to_le_bytes()).collect(),
        }
    }

    /// `vector` (not yet normalised) as this set would store it.
    pub fn query(&self, mut vector: Vec<f32>) -> Query {
        normalize(&mut vector);
        self.encode(&vector).0
    }

    /// A normalised vector in this set's form, and its quantization range.
    fn encode(&self, normalized: &[f32]) -> (Query, f32) {
        match self.quant {
            Quant::F32 => (Query::F32(normalized.to_vec()), 0.0),
            Quant::Q8 => {
                let (bytes, range) = quantize(normalized);
                (Query::Q8(bytes, range), range)
            }
            Quant::Bin => (Query::Bin(binarize(normalized)), 0.0),
        }
    }

    /// The distance from `query` to the node at `slot`: 0 for the same
    /// direction, 2 for the opposite one.
    #[inline]
    fn distance_to(&self, query: &Query, slot: u32) -> f32 {
        let stride = self.stride();
        let at = slot as usize * stride;
        match (query, &self.data) {
            (Query::F32(q), Data::F32(data)) => 1.0 - dot(q, &data[at..at + stride]),
            (Query::Q8(q, range), Data::Q8(data)) => {
                distance_q8(q, *range, &data[at..at + stride], self.nodes[slot as usize].range)
            }
            (Query::Bin(q), Data::Bin(data)) => distance_bin(q, &data[at..at + stride], self.dim),
            _ => unreachable!("a query is made by the set it is for"),
        }
    }

    /// The distance between the nodes at `a` and `b`.
    #[inline]
    fn distance_between(&self, a: u32, b: u32) -> f32 {
        let stride = self.stride();
        let (x, y) = (a as usize * stride, b as usize * stride);
        match &self.data {
            Data::F32(data) => 1.0 - dot(&data[x..x + stride], &data[y..y + stride]),
            Data::Q8(data) => distance_q8(
                &data[x..x + stride],
                self.nodes[a as usize].range,
                &data[y..y + stride],
                self.nodes[b as usize].range,
            ),
            Data::Bin(data) => distance_bin(&data[x..x + stride], &data[y..y + stride], self.dim),
        }
    }

    fn near(&self, slot: u32, distance: f32) -> Near {
        Near { distance, uid: self.nodes[slot as usize].uid, slot }
    }

    /// The most links a node keeps at `layer`.
    fn max_links(&self, layer: usize) -> usize {
        if layer == 0 {
            self.m as usize * 2
        } else {
            self.m as usize
        }
    }

    fn next_random(&mut self) -> u64 {
        // splitmix64
        self.rng = self.rng.wrapping_add(0x9E37_79B9_7F4A_7C15);
        let mut z = self.rng;
        z = (z ^ (z >> 30)).wrapping_mul(0xBF58_476D_1CE4_E5B9);
        z = (z ^ (z >> 27)).wrapping_mul(0x94D0_49BB_1331_11EB);
        z ^ (z >> 31)
    }

    /// A level for a new node: each one a quarter as likely as the one
    /// below it.
    fn random_level(&mut self) -> usize {
        let mut level = 0;
        while level < MAX_LEVEL && self.next_random() >> 62 == 0 {
            level += 1;
        }
        level
    }

    // -----------------------------------------------------------------------
    // Adding and removing
    // -----------------------------------------------------------------------

    /// Add `name` with `vector` (not yet normalised, of this set's
    /// dimension), or give it that vector if it is here already. `attr`
    /// replaces its attributes when given (an empty one removes them).
    /// True if the element is new.
    pub fn add(&mut self, name: &[u8], mut vector: Vec<f32>, attr: Option<&[u8]>, ef: usize) -> bool {
        debug_assert_eq!(vector.len(), self.dim as usize);
        let l2 = normalize(&mut vector);
        let (stored, range) = self.encode(&vector);
        // An element that is here already is taken out and put back in: it
        // keeps its attributes, and becomes the newest node.
        let (name, existed, kept) = match self.names.get_key_value(name) {
            Some((name, &slot)) => {
                let name = name.clone();
                let kept = self.nodes[slot as usize].attr.clone();
                self.remove(&name);
                (name, true, kept)
            }
            None => (Bytes::copy_from_slice(name), false, None),
        };
        // Empty attributes given to an element that is here take its
        // attributes away; given to a new one they are kept, empty, as the
        // reference keeps them.
        let attr = match attr {
            Some(attr) => (!existed || !attr.is_empty()).then(|| Bytes::copy_from_slice(attr)),
            None => kept,
        };
        let slot = self.place(stored);
        self.last_uid += 1;
        if attr.is_some() {
            self.attribs += 1;
        }
        let level = self.random_level();
        let older = self.newest;
        if older != NONE {
            self.nodes[older as usize].newer = slot;
        }
        self.newest = slot;
        self.nodes[slot as usize] = Node {
            name: name.clone(),
            attr,
            uid: self.last_uid,
            l2,
            range,
            live: true,
            older,
            newer: NONE,
            links: vec![Vec::new(); level + 1],
        };
        self.names.insert(name, slot);
        self.link(slot, level, ef.max(1));
        !existed
    }

    /// Put a vector in a free slot and return the slot.
    fn place(&mut self, stored: Query) -> u32 {
        let stride = self.stride();
        let slot = match self.free.pop() {
            Some(slot) => slot,
            None => {
                self.nodes.push(Node::default());
                match &mut self.data {
                    Data::F32(data) => data.resize(self.nodes.len() * stride, 0.0),
                    Data::Q8(data) => data.resize(self.nodes.len() * stride, 0),
                    Data::Bin(data) => data.resize(self.nodes.len() * stride, 0),
                }
                (self.nodes.len() - 1) as u32
            }
        };
        let at = slot as usize * stride;
        match (&mut self.data, stored) {
            (Data::F32(data), Query::F32(v)) => data[at..at + stride].copy_from_slice(&v),
            (Data::Q8(data), Query::Q8(v, _)) => data[at..at + stride].copy_from_slice(&v),
            (Data::Bin(data), Query::Bin(v)) => data[at..at + stride].copy_from_slice(&v),
            _ => unreachable!("a vector is encoded by the set it is for"),
        }
        slot
    }

    /// The stored vector of `slot`, as a query.
    fn stored(&self, slot: u32) -> Query {
        let stride = self.stride();
        let at = slot as usize * stride;
        match &self.data {
            Data::F32(data) => Query::F32(data[at..at + stride].to_vec()),
            Data::Q8(data) => Query::Q8(data[at..at + stride].to_vec(), self.nodes[slot as usize].range),
            Data::Bin(data) => Query::Bin(data[at..at + stride].to_vec()),
        }
    }

    /// Connect the new node at `slot` into the graph.
    fn link(&mut self, slot: u32, level: usize, ef: usize) {
        if self.entry == NONE {
            self.entry = slot;
            self.max_level = level;
            return;
        }
        let query = self.stored(slot);
        let mut nearest = self.near(self.entry, self.distance_to(&query, self.entry));
        for layer in (level + 1..=self.max_level).rev() {
            nearest = self.descend(&query, nearest, layer);
        }
        let mut entries = vec![nearest];
        for layer in (0..=level.min(self.max_level)).rev() {
            let found = VISITED.with(|visited| {
                self.search_layer(&query, &entries, ef, layer, &mut visited.borrow_mut(), None, usize::MAX)
            });
            let chosen = self.select(&found, self.max_links(layer), layer);
            for near in &chosen {
                self.connect(slot, near.slot, near.distance, layer);
            }
            entries = found;
        }
        if level > self.max_level {
            self.entry = slot;
            self.max_level = level;
        }
    }

    /// From `from`, walk at `layer` to the node nearest to `query`.
    fn descend(&self, query: &Query, from: Near, layer: usize) -> Near {
        let mut nearest = from;
        loop {
            let mut moved = false;
            for &next in &self.nodes[nearest.slot as usize].links[layer] {
                let candidate = self.near(next, self.distance_to(query, next));
                if candidate < nearest {
                    nearest = candidate;
                    moved = true;
                }
            }
            if !moved {
                return nearest;
            }
        }
    }

    /// The `ef` nodes nearest to `query` that a walk of `layer` from
    /// `entries` finds, nearest first. With `accept`, only nodes it lets
    /// through are kept (the walk still crosses the others), and the walk
    /// stops once it has asked about `effort` nodes.
    #[allow(clippy::too_many_arguments)]
    fn search_layer(
        &self,
        query: &Query,
        entries: &[Near],
        ef: usize,
        layer: usize,
        visited: &mut Visited,
        mut accept: Option<&mut dyn FnMut(u32) -> bool>,
        effort: usize,
    ) -> Vec<Near> {
        visited.start(self.nodes.len());
        let mut asked = 0usize;
        // The nearest candidate on top, and the farthest result on top.
        let mut candidates: BinaryHeap<std::cmp::Reverse<Near>> = BinaryHeap::new();
        let mut results: BinaryHeap<Near> = BinaryHeap::with_capacity(ef + 1);
        for &entry in entries {
            if !visited.visit(entry.slot) {
                continue;
            }
            candidates.push(std::cmp::Reverse(entry));
            let passes = match accept.as_mut() {
                Some(accept) => {
                    asked += 1;
                    accept(entry.slot)
                }
                None => true,
            };
            if passes {
                results.push(entry);
                if results.len() > ef {
                    results.pop();
                }
            }
        }
        while let Some(std::cmp::Reverse(candidate)) = candidates.pop() {
            if results.len() >= ef && results.peek().is_some_and(|worst| candidate.distance > worst.distance) {
                break;
            }
            if asked >= effort {
                break;
            }
            for &next in &self.nodes[candidate.slot as usize].links[layer] {
                if !visited.visit(next) {
                    continue;
                }
                let near = self.near(next, self.distance_to(query, next));
                let full = results.len() >= ef;
                let closer = results.peek().is_none_or(|worst| near < *worst);
                match accept.as_mut() {
                    None => {
                        if !full || closer {
                            candidates.push(std::cmp::Reverse(near));
                            results.push(near);
                            if results.len() > ef {
                                results.pop();
                            }
                        }
                    }
                    Some(accept) => {
                        // What does not pass is still a way to what does.
                        candidates.push(std::cmp::Reverse(near));
                        if !full || closer {
                            asked += 1;
                            if accept(next) {
                                results.push(near);
                                if results.len() > ef {
                                    results.pop();
                                }
                            }
                        }
                    }
                }
            }
        }
        let mut found = results.into_vec();
        found.sort_unstable();
        found
    }

    /// Of `candidates` (nearest first), the up to `max` to link a node to:
    /// one is taken if it is nearer to the node than to any already taken,
    /// so that the links spread out; what is left over fills the rest.
    fn select(&self, candidates: &[Near], max: usize, _layer: usize) -> Vec<Near> {
        if candidates.len() <= max {
            return candidates.to_vec();
        }
        let mut chosen: Vec<Near> = Vec::with_capacity(max);
        let mut passed: Vec<Near> = Vec::new();
        for &candidate in candidates {
            if chosen.len() >= max {
                break;
            }
            let spread = chosen
                .iter()
                .all(|taken| self.distance_between(candidate.slot, taken.slot) > candidate.distance);
            if spread {
                chosen.push(candidate);
            } else {
                passed.push(candidate);
            }
        }
        for candidate in passed {
            if chosen.len() >= max {
                break;
            }
            chosen.push(candidate);
        }
        chosen
    }

    /// Link `a` (a node with room) and `b` at `layer`, both ways. If `b` is
    /// full it gives up the link it needs least, which may be this one.
    fn connect(&mut self, a: u32, b: u32, distance: f32, layer: usize) {
        let max = self.max_links(layer);
        if self.nodes[b as usize].links[layer].len() < max {
            self.nodes[a as usize].links[layer].push(b);
            self.nodes[b as usize].links[layer].push(a);
            return;
        }
        let mut candidates: Vec<Near> = self.nodes[b as usize].links[layer]
            .iter()
            .map(|&other| self.near(other, self.distance_between(b, other)))
            .collect();
        candidates.push(self.near(a, distance));
        candidates.sort_unstable();
        let chosen = self.select(&candidates, max, layer);
        let dropped = candidates.iter().find(|candidate| !chosen.iter().any(|kept| kept.slot == candidate.slot));
        let Some(dropped) = dropped else {
            return;
        };
        if dropped.slot == a {
            return;
        }
        // A node is never left without a link for this one's sake.
        if self.nodes[dropped.slot as usize].links[layer].len() <= 1 {
            return;
        }
        let dropped = dropped.slot;
        self.nodes[b as usize].links[layer].retain(|&other| other != dropped);
        self.nodes[dropped as usize].links[layer].retain(|&other| other != b);
        self.nodes[a as usize].links[layer].push(b);
        self.nodes[b as usize].links[layer].push(a);
    }

    /// Remove `name`. False if there is no such element.
    pub fn remove(&mut self, name: &[u8]) -> bool {
        let Some(slot) = self.names.remove(name) else {
            return false;
        };
        let node = std::mem::take(&mut self.nodes[slot as usize]);
        if node.attr.is_some() {
            self.attribs -= 1;
        }
        if node.older != NONE {
            self.nodes[node.older as usize].newer = node.newer;
        }
        if node.newer != NONE {
            self.nodes[node.newer as usize].older = node.older;
        } else {
            self.newest = node.older;
        }
        for (layer, neighbours) in node.links.iter().enumerate() {
            for &neighbour in neighbours {
                self.nodes[neighbour as usize].links[layer].retain(|&other| other != slot);
            }
            // The neighbours it held together are linked to each other, as
            // far as they have room.
            let max = self.max_links(layer);
            for &neighbour in neighbours {
                if self.nodes[neighbour as usize].links[layer].len() >= max {
                    continue;
                }
                let mut others: Vec<Near> = neighbours
                    .iter()
                    .filter(|&&other| {
                        other != neighbour
                            && self.nodes[other as usize].links[layer].len() < max
                            && !self.nodes[neighbour as usize].links[layer].contains(&other)
                    })
                    .map(|&other| self.near(other, self.distance_between(neighbour, other)))
                    .collect();
                others.sort_unstable();
                for other in others {
                    if self.nodes[neighbour as usize].links[layer].len() >= max {
                        break;
                    }
                    if self.nodes[other.slot as usize].links[layer].len() >= max {
                        continue;
                    }
                    self.nodes[neighbour as usize].links[layer].push(other.slot);
                    self.nodes[other.slot as usize].links[layer].push(neighbour);
                }
            }
        }
        // A free slot holds nothing, so that a set loaded from a snapshot,
        // which has no vectors for its free slots, is the set that was saved.
        let stride = self.stride();
        let at = slot as usize * stride;
        match &mut self.data {
            Data::F32(data) => data[at..at + stride].fill(0.0),
            Data::Q8(data) => data[at..at + stride].fill(0),
            Data::Bin(data) => data[at..at + stride].fill(0),
        }
        self.free.push(slot);
        if self.entry == slot {
            // The highest node left, the oldest of them.
            self.entry = NONE;
            self.max_level = 0;
            let mut best: Option<(usize, u64, u32)> = None;
            for (index, node) in self.nodes.iter().enumerate() {
                if !node.live {
                    continue;
                }
                let level = node.links.len() - 1;
                if best.is_none_or(|(top, uid, _)| level > top || (level == top && node.uid < uid)) {
                    best = Some((level, node.uid, index as u32));
                }
            }
            if let Some((level, _, index)) = best {
                self.entry = index;
                self.max_level = level;
            }
        }
        true
    }

    // -----------------------------------------------------------------------
    // Searching
    // -----------------------------------------------------------------------

    /// The up to `count` elements nearest to `query` that the graph leads
    /// to, nearest first, looking at `ef` candidates at least. With
    /// `accept`, only elements whose attributes it lets through, asking
    /// about `effort` elements at most.
    pub fn search(
        &self,
        query: &Query,
        count: usize,
        ef: usize,
        accept: Option<AttrFilter<'_>>,
        effort: usize,
    ) -> Vec<Hit<'_>> {
        if self.entry == NONE {
            return Vec::new();
        }
        let ef = ef.max(count).min(self.len());
        let mut nearest = self.near(self.entry, self.distance_to(query, self.entry));
        for layer in (1..=self.max_level).rev() {
            nearest = self.descend(query, nearest, layer);
        }
        let mut by_slot = |slot: u32| accept.is_none_or(|accept| accept(self.nodes[slot as usize].attr.as_ref()));
        let found = VISITED.with(|visited| {
            let mut visited = visited.borrow_mut();
            match accept {
                Some(_) => self.search_layer(query, &[nearest], ef, 0, &mut visited, Some(&mut by_slot), effort),
                None => self.search_layer(query, &[nearest], ef, 0, &mut visited, None, usize::MAX),
            }
        });
        found.into_iter().take(count).map(|near| self.hit(near)).collect()
    }

    /// The up to `count` elements nearest to `query` of all of them,
    /// nearest first: `VSIM ... TRUTH`. The reference goes through the
    /// nodes from the newest to the oldest and keeps the best
    /// `max(count, ef)` in a sorted array, where a node goes before those
    /// as near while the array has room and behind them once it is full;
    /// the ties of the reply come out of that, so it is done the same way
    /// here.
    pub fn scan(
        &self,
        query: &Query,
        count: usize,
        ef: usize,
        accept: Option<AttrFilter<'_>>,
    ) -> Vec<Hit<'_>> {
        let room = ef.max(count).min(self.len());
        let mut best: Vec<(f32, u32)> = Vec::with_capacity(room + 1);
        let mut slot = self.newest;
        while slot != NONE {
            let node = &self.nodes[slot as usize];
            let this = slot;
            slot = node.older;
            if accept.is_some_and(|accept| !accept(node.attr.as_ref())) {
                continue;
            }
            let distance = self.distance_to(query, this);
            // The comparisons are the reference's, one by one: a distance
            // that is not a number (a vector had an infinite component)
            // compares false with everything, and where such a node ends up
            // follows from which way each comparison is written.
            if best.len() < room {
                let at = best
                    .iter()
                    .position(|&(other, _)| other.partial_cmp(&distance) != Some(Ordering::Less))
                    .unwrap_or(best.len());
                best.insert(at, (distance, this));
            } else {
                if best.last().is_none_or(|&(worst, _)| distance >= worst) {
                    continue;
                }
                best.pop();
                let mut at = best.len();
                while at > 0 && best[at - 1].0 > distance {
                    at -= 1;
                }
                best.insert(at, (distance, this));
            }
        }
        best.into_iter()
            .take(count)
            .map(|(distance, slot)| self.hit(Near { distance, uid: 0, slot }))
            .collect()
    }

    fn hit(&self, near: Near) -> Hit<'_> {
        let node = &self.nodes[near.slot as usize];
        Hit { name: &node.name, attr: node.attr.as_ref(), distance: near.distance }
    }

    /// The neighbours of `name` at each layer, the highest first, each with
    /// its distance.
    pub fn links(&self, name: &[u8]) -> Option<Vec<Vec<(&Bytes, f32)>>> {
        let slot = *self.names.get(name)?;
        let node = &self.nodes[slot as usize];
        Some(
            node.links
                .iter()
                .rev()
                .map(|layer| {
                    layer
                        .iter()
                        .map(|&other| (&self.nodes[other as usize].name, self.distance_between(slot, other)))
                        .collect()
                })
                .collect(),
        )
    }

    // -----------------------------------------------------------------------
    // Snapshots
    // -----------------------------------------------------------------------

    /// This set as records of at most about `chunk` elements each, from
    /// which [`VectorSet::load`] makes the same set: the same vectors, the
    /// same graph, the same generator. The first record is the header.
    pub fn save(&self, chunk: usize, emit: &mut dyn FnMut(Vec<Bytes>)) {
        let mut header = Vec::new();
        header.push(Bytes::from_static(b"H"));
        let quant = match self.quant {
            Quant::F32 => 0u64,
            Quant::Q8 => 1,
            Quant::Bin => 2,
        };
        for number in [
            u64::from(self.dim),
            quant,
            u64::from(self.m),
            u64::from(self.proj_input),
            self.nodes.len() as u64,
            u64::from(self.entry),
            self.max_level as u64,
            self.last_uid,
            self.rng,
        ] {
            header.push(Bytes::from(number.to_string()));
        }
        header.push(Bytes::from(self.free.iter().flat_map(|slot| slot.to_le_bytes()).collect::<Vec<u8>>()));
        if let Some(matrix) = &self.proj_matrix {
            header.push(Bytes::from(matrix.iter().flat_map(|v| v.to_le_bytes()).collect::<Vec<u8>>()));
        }
        emit(header);
        // Oldest first, so that loading them in order numbers them again.
        let mut order = Vec::with_capacity(self.len());
        let mut slot = self.newest;
        while slot != NONE {
            order.push(slot);
            slot = self.nodes[slot as usize].older;
        }
        order.reverse();
        let mut record = vec![Bytes::from_static(b"N")];
        for slot in order {
            let node = &self.nodes[slot as usize];
            let mut meta = Vec::with_capacity(24);
            meta.extend_from_slice(&slot.to_le_bytes());
            meta.extend_from_slice(&node.uid.to_le_bytes());
            meta.extend_from_slice(&node.l2.to_bits().to_le_bytes());
            meta.extend_from_slice(&node.range.to_bits().to_le_bytes());
            meta.push(u8::from(node.attr.is_some()));
            let mut links = Vec::new();
            for layer in &node.links {
                links.extend_from_slice(&(layer.len() as u32).to_le_bytes());
                for other in layer {
                    links.extend_from_slice(&other.to_le_bytes());
                }
            }
            record.extend([
                node.name.clone(),
                Bytes::from(meta),
                node.attr.clone().unwrap_or_default(),
                Bytes::from(self.stored_bytes(slot as usize)),
                Bytes::from(links),
            ]);
            if record.len() + 5 > chunk {
                emit(std::mem::replace(&mut record, vec![Bytes::from_static(b"N")]));
            }
        }
        if record.len() > 1 {
            emit(record);
        }
    }

    /// The empty set a header record of [`VectorSet::save`] describes.
    pub fn from_header(record: &[Bytes]) -> Result<VectorSet, &'static str> {
        let (kind, numbers, free, matrix_bytes) = match record.len() {
            11 => (&record[0], &record[1..10], &record[10], None),
            12 => (&record[0], &record[1..10], &record[10], Some(&record[11])),
            _ => return Err("vector set header"),
        };
        if kind.as_ref() != b"H" || free.len() % 4 != 0 {
            return Err("vector set header");
        }
        let mut parsed = [0u64; 9];
        for (slot, text) in parsed.iter_mut().zip(numbers) {
            *slot = std::str::from_utf8(text)
                .ok()
                .and_then(|text| text.parse().ok())
                .ok_or("vector set header")?;
        }
        let [dim, quant, m, proj_input, slots, entry, max_level, last_uid, rng] = parsed;
        let quant = match quant {
            0 => Quant::F32,
            1 => Quant::Q8,
            2 => Quant::Bin,
            _ => return Err("vector set quantization"),
        };
        let narrow = |n: u64| u32::try_from(n).map_err(|_| "vector set header");
        let mut set = VectorSet::new(narrow(dim)?, quant, narrow(m)?, narrow(proj_input)?);
        if set.dim == 0 || max_level > MAX_LEVEL as u64 {
            return Err("vector set header");
        }
        if let Some(bytes) = matrix_bytes {
            let expected = (set.proj_input as usize)
                .checked_mul(set.dim as usize)
                .and_then(|n| n.checked_mul(4))
                .ok_or("vector set header")?;
            if set.proj_input == 0 || bytes.len() != expected {
                return Err("vector set header");
            }
            set.proj_matrix = Some(
                bytes
                    .chunks_exact(4)
                    .map(|b| f32::from_le_bytes([b[0], b[1], b[2], b[3]]))
                    .collect(),
            );
        }
        let slots = usize::try_from(slots).map_err(|_| "vector set header")?;
        let stride = set.stride();
        let cells = slots.checked_mul(stride).ok_or("vector set header")?;
        set.nodes = vec![Node::default(); slots];
        match &mut set.data {
            Data::F32(data) => data.resize(cells, 0.0),
            Data::Q8(data) => data.resize(cells, 0),
            Data::Bin(data) => data.resize(cells, 0),
        }
        set.entry = narrow(entry)?;
        set.max_level = max_level as usize;
        set.last_uid = last_uid;
        set.rng = rng;
        set.free = free
            .chunks_exact(4)
            .map(|slot| u32::from_le_bytes([slot[0], slot[1], slot[2], slot[3]]))
            .collect();
        if set.free.iter().any(|&slot| slot as usize >= slots) || (set.entry != NONE && set.entry as usize >= slots) {
            return Err("vector set header");
        }
        Ok(set)
    }

    /// Add the nodes of a later record of [`VectorSet::save`].
    pub fn load(&mut self, record: &[Bytes]) -> Result<(), &'static str> {
        let [kind, nodes @ ..] = record else {
            return Err("vector set record");
        };
        if kind.as_ref() != b"N" || nodes.len() % 5 != 0 {
            return Err("vector set record");
        }
        let stride = self.stride();
        let slots = self.nodes.len();
        for fields in nodes.chunks_exact(5) {
            let [name, meta, attr, vector, links] = fields else {
                return Err("vector set record");
            };
            if meta.len() != 21 {
                return Err("vector set node");
            }
            let u32_at = |at: usize| u32::from_le_bytes([meta[at], meta[at + 1], meta[at + 2], meta[at + 3]]);
            let slot = u32_at(0);
            let mut uid = [0u8; 8];
            uid.copy_from_slice(&meta[4..12]);
            let uid = u64::from_le_bytes(uid);
            if slot as usize >= slots || self.nodes[slot as usize].live || self.names.contains_key(name) {
                return Err("vector set node");
            }
            let at = slot as usize * stride;
            match &mut self.data {
                Data::F32(data) => {
                    if vector.len() != stride * 4 {
                        return Err("vector set vector");
                    }
                    for (cell, bytes) in data[at..at + stride].iter_mut().zip(vector.chunks_exact(4)) {
                        *cell = f32::from_le_bytes([bytes[0], bytes[1], bytes[2], bytes[3]]);
                    }
                }
                Data::Q8(data) => {
                    if vector.len() != stride {
                        return Err("vector set vector");
                    }
                    for (cell, &byte) in data[at..at + stride].iter_mut().zip(vector.iter()) {
                        *cell = byte as i8;
                    }
                }
                Data::Bin(data) => {
                    if vector.len() != stride * 8 {
                        return Err("vector set vector");
                    }
                    for (cell, bytes) in data[at..at + stride].iter_mut().zip(vector.chunks_exact(8)) {
                        let mut word = [0u8; 8];
                        word.copy_from_slice(bytes);
                        *cell = u64::from_le_bytes(word);
                    }
                }
            }
            let mut layers = Vec::new();
            let mut rest: &[u8] = links;
            while !rest.is_empty() {
                if rest.len() < 4 {
                    return Err("vector set links");
                }
                let count = u32::from_le_bytes([rest[0], rest[1], rest[2], rest[3]]) as usize;
                rest = &rest[4..];
                if rest.len() / 4 < count {
                    return Err("vector set links");
                }
                let layer: Vec<u32> = rest[..count * 4]
                    .chunks_exact(4)
                    .map(|other| u32::from_le_bytes([other[0], other[1], other[2], other[3]]))
                    .collect();
                if layer.iter().any(|&other| other as usize >= slots) {
                    return Err("vector set links");
                }
                rest = &rest[count * 4..];
                layers.push(layer);
            }
            if layers.is_empty() || layers.len() > MAX_LEVEL + 1 {
                return Err("vector set links");
            }
            if uid == 0
                || uid > self.last_uid
                || self.nodes.iter().any(|existing| existing.live && existing.uid == uid)
            {
                return Err("vector set node order");
            }
            let attr = (meta[20] != 0).then(|| Bytes::copy_from_slice(attr));
            if attr.is_some() {
                self.attribs += 1;
            }
            let older = self.newest;
            if older != NONE {
                self.nodes[older as usize].newer = slot;
            }
            self.newest = slot;
            let name = Bytes::copy_from_slice(name);
            self.nodes[slot as usize] = Node {
                name: name.clone(),
                attr,
                uid,
                l2: f32::from_bits(u32_at(12)),
                range: f32::from_bits(u32_at(16)),
                live: true,
                older,
                newer: NONE,
                links: layers,
            };
            self.names.insert(name, slot);
        }
        Ok(())
    }

    /// Whether the set holds together: every link goes both ways between
    /// two live nodes that reach that layer, no node has more links than it
    /// may, the entry point is a highest node, and the lists agree with
    /// the names. For tests, and for a snapshot that was just loaded.
    pub fn check(&self) -> Result<(), String> {
        let mut live = 0;
        for (index, node) in self.nodes.iter().enumerate() {
            if !node.live {
                continue;
            }
            live += 1;
            if self.names.get(&node.name) != Some(&(index as u32)) {
                return Err(format!("node {index} is not under its name"));
            }
            for (layer, links) in node.links.iter().enumerate() {
                if links.len() > self.max_links(layer) {
                    return Err(format!("node {index} has too many links at layer {layer}"));
                }
                for &other in links {
                    let peer = self.nodes.get(other as usize).filter(|peer| peer.live);
                    let back = peer
                        .and_then(|peer| peer.links.get(layer))
                        .is_some_and(|back| back.contains(&(index as u32)));
                    if !back || other as usize == index {
                        return Err(format!("the link from {index} to {other} at layer {layer} is one way"));
                    }
                }
            }
            if node.links.len() - 1 > self.max_level {
                return Err(format!("node {index} is above the top level"));
            }
        }
        if live != self.names.len() || live + self.free.len() != self.nodes.len() {
            return Err("the slots do not add up".into());
        }
        if self.attribs != self.nodes.iter().filter(|node| node.live && node.attr.is_some()).count() {
            return Err("the attributes do not add up".into());
        }
        match self.nodes.get(self.entry as usize) {
            Some(entry) if entry.live && entry.links.len() - 1 == self.max_level => {}
            None if live == 0 && self.entry == NONE => {}
            _ => return Err("the entry point is not a highest node".into()),
        }
        let mut listed = 0;
        let mut slot = self.newest;
        let mut prev = NONE;
        while slot != NONE {
            let node = &self.nodes[slot as usize];
            if !node.live || node.newer != prev || listed >= live {
                return Err("the list by age is corrupt".into());
            }
            prev = slot;
            listed += 1;
            slot = node.older;
        }
        if listed != live {
            return Err("the list by age misses nodes".into());
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn f32s(text: &[&str]) -> Vec<f32> {
        text.iter().map(|t| t.parse::<f64>().unwrap() as f32).collect()
    }

    /// Recorded from Redis 8.12.2 (linux/arm64): `VADD k VALUES n ... e
    /// NOQUANT` then `VEMB k e RAW`.
    #[test]
    fn normalises_as_the_reference() {
        let mut v = f32s(&["1", "2", "3"]);
        let l2 = normalize(&mut v);
        assert_eq!(f64::from(l2).to_string(), "3.7416574954986572");
        let bytes: Vec<u8> = v.iter().flat_map(|x| x.to_le_bytes()).collect();
        assert_eq!(bytes, b"w\xd6\x88>w\xd6\x08?\xb2AM?");
        // A vector of zeroes is not divided.
        let mut zero = vec![0.0f32; 3];
        assert_eq!(normalize(&mut zero), 1.0);
        assert_eq!(zero, [0.0; 3]);
    }

    #[test]
    fn quantizes_as_the_reference() {
        let mut v = f32s(&["1", "2", "3"]);
        let l2 = normalize(&mut v);
        let (bytes, range) = quantize(&v);
        assert_eq!(bytes, [42, 85, 127]);
        assert_eq!(f64::from(range).to_string(), "0.8017836809158325");
        let back: Vec<String> = bytes
            .iter()
            .map(|&q| f64::from(((f32::from(q) * range) / 127.0) * l2).to_string())
            .collect();
        assert_eq!(back, ["0.992125928401947", "2.007874011993408", "3"]);
        assert_eq!(binarize(&f32s(&["1", "-2", "3", "0", "-0.5"])), [5]);
    }

    #[test]
    fn projects_as_the_reference() {
        // VADD r REDUCE 2 VALUES 4 1 2 3 4 a NOQUANT; VEMB r a
        assert_eq!(project(&f32s(&["1", "2", "3", "4"]), 2), [5.0, -1.0]);
        assert_eq!(project(&f32s(&["1", "2", "3", "4"]), 4), [5.0, -1.0, -2.0, 0.0]);
        // Rows of 1/sqrt(n).
        let unit = project(&[1.0, 0.0, 0.0, 0.0, 0.0, 0.0], 3);
        assert_eq!(f64::from(unit[0]).to_string(), "0.40824830532073975");
    }

    #[test]
    fn scores_as_the_reference() {
        // VADD k VALUES 3 1 2 3 a NOQUANT, b = 3 2 1, c = -1 0 1;
        // VSIM k ELE a WITHSCORES TRUTH
        let mut set = VectorSet::new(3, Quant::F32, 16, 0);
        set.add(b"a", f32s(&["1", "2", "3"]), None, 200);
        set.add(b"b", f32s(&["3", "2", "1"]), None, 200);
        set.add(b"c", f32s(&["-1", "0", "1"]), None, 200);
        let query = set.query(set.embedding(b"a").unwrap());
        let hits = set.scan(&query, 10, 100, None);
        let shown: Vec<(String, String)> = hits
            .iter()
            .map(|hit| (String::from_utf8_lossy(hit.name).into_owned(), score(hit.distance).to_string()))
            .collect();
        assert_eq!(
            shown,
            [
                ("a".to_string(), "0.9999999403953552".to_string()),
                ("b".to_string(), "0.857142835855484".to_string()),
                ("c".to_string(), "0.688982218503952".to_string()),
            ]
        );
        // VLINKS k a WITHSCORES gives b as 0.8571428060531616.
        let links = set.links(b"a").unwrap();
        let (_, distance) = links.last().unwrap().iter().find(|(name, _)| name.as_ref() == b"b").unwrap();
        assert_eq!(link_score(*distance).to_string(), "0.8571428060531616");
    }

    #[test]
    fn scores_quantized_vectors_as_the_reference() {
        // VADD q VALUES 5 ... (Q8); VSIM q ELE a WITHSCORES TRUTH
        let mut set = VectorSet::new(5, Quant::Q8, 16, 0);
        set.add(b"a", f32s(&["1", "-2", "3", "0", "-0.5"]), None, 200);
        set.add(b"a2", f32s(&["-1", "-2", "3", "4", "0.5"]), None, 200);
        set.add(b"a3", f32s(&["1", "2", "3", "4", "0.5"]), None, 200);
        set.add(b"a4", f32s(&["0.001", "2000", "3", "4", "0.5"]), None, 200);
        set.add(b"z", f32s(&["0", "0", "0", "0", "0"]), None, 200);
        let query = set.query(set.embedding(b"a").unwrap());
        let shown: Vec<String> = set.scan(&query, 10, 100, None).iter().map(|hit| score(hit.distance).to_string()).collect();
        // The last bit of a Q8 score follows the processor (`distance_q8`).
        // The arm64 replies are the reference's own. The x86-64 ones are
        // what this code gives there: the reference's x86-64 build crashes
        // under emulation, so they were not read from it, and stand on the
        // one Q8 score CI compares with it (tests/compat/vectors.txt).
        let expected = if cfg!(target_arch = "aarch64") {
            ["1", "0.7834232002496719", "0.6367057859897614", "0.5", "0.23416286706924438"]
        } else {
            ["1", "0.7834231853485107", "0.6367058157920837", "0.5", "0.23416286706924438"]
        };
        assert_eq!(shown, expected);
        // The same in a 1 bit set.
        let mut set = VectorSet::new(5, Quant::Bin, 16, 0);
        set.add(b"a", f32s(&["1", "-2", "3", "0", "-0.5"]), None, 200);
        set.add(b"a2", f32s(&["-1", "-2", "3", "4", "0.5"]), None, 200);
        set.add(b"a3", f32s(&["1", "2", "3", "4", "0.5"]), None, 200);
        let query = set.query(vec![0.0; 5]);
        let shown: Vec<String> = set.scan(&query, 10, 100, None).iter().map(|hit| score(hit.distance).to_string()).collect();
        assert_eq!(shown, ["0.5999999940395355", "0.3999999761581421", "0"]);
        assert_eq!(set.embedding(b"a").unwrap(), [1.0, -1.0, 1.0, -1.0, -1.0]);
    }

    fn random_vector(state: &mut u64, dim: usize) -> Vec<f32> {
        (0..dim)
            .map(|_| {
                *state = state.wrapping_mul(6364136223846793005).wrapping_add(1442695040888963407);
                ((*state >> 40) as f32 / (1u64 << 24) as f32) * 2.0 - 1.0
            })
            .collect()
    }

    #[test]
    fn the_graph_holds_together_through_adds_and_removes() {
        for quant in [Quant::F32, Quant::Q8, Quant::Bin] {
            let mut set = VectorSet::new(24, quant, 4, 0);
            let mut state = 7u64;
            for round in 0..3 {
                for i in 0..400 {
                    let name = format!("e{}", (i * 7 + round * 13) % 500);
                    set.add(name.as_bytes(), random_vector(&mut state, 24), None, 50);
                }
                set.check().unwrap();
                for i in 0..300 {
                    set.remove(format!("e{}", (i * 11 + round) % 500).as_bytes());
                }
                set.check().unwrap();
            }
            assert!(!set.is_empty());
            while let Some(name) = set.names_by_age().first().map(|name| (*name).clone()) {
                assert!(set.remove(&name));
            }
            set.check().unwrap();
            assert_eq!(set.max_level(), 0);
        }
    }

    #[test]
    fn a_saved_set_loads_as_itself() {
        for quant in [Quant::F32, Quant::Q8, Quant::Bin] {
            let mut set = VectorSet::new(70, quant, 5, 0);
            let mut state = 3u64;
            for i in 0..300 {
                let attr = (i % 3 == 0).then(|| format!("{{\"i\":{i}}}"));
                set.add(format!("e{i}").as_bytes(), random_vector(&mut state, 70), attr.as_deref().map(str::as_bytes), 60);
            }
            for i in (0..300).step_by(4) {
                set.remove(format!("e{i}").as_bytes());
            }
            let mut records = Vec::new();
            set.save(64, &mut |record| records.push(record));
            assert!(records.len() > 3);
            let mut loaded = VectorSet::from_header(&records[0]).unwrap();
            for record in &records[1..] {
                loaded.load(record).unwrap();
            }
            loaded.check().unwrap();
            assert_eq!(loaded, set);
            // And goes on as the original does.
            set.add(b"next", random_vector(&mut state.clone(), 70), None, 60);
            loaded.add(b"next", random_vector(&mut state, 70), None, 60);
            assert_eq!(loaded, set);
        }
    }

    #[test]
    fn loading_copies_names_and_attributes_out_of_record_buffer() {
        use bytes::{BufMut, BytesMut};

        let mut set = VectorSet::new(4, Quant::Q8, 4, 0);
        set.add(b"alpha", vec![1.0, 2.0, 3.0, 4.0], Some(b"{\"k\":1}"), 20);
        let mut records = Vec::new();
        set.save(64, &mut |record| records.push(record));

        // Pack the node record's slices into one 64 KiB BytesMut buffer.
        let mut buf = BytesMut::with_capacity(64 * 1024);
        buf.put_u8(b'!');
        let sentinel = buf.split_to(1).freeze();
        let sliced_records: Vec<Vec<Bytes>> = records
            .iter()
            .map(|rec| {
                rec.iter()
                    .map(|part| {
                        buf.extend_from_slice(part);
                        buf.split().freeze()
                    })
                    .collect()
            })
            .collect();
        drop(buf);

        let mut loaded = VectorSet::from_header(&sliced_records[0]).unwrap();
        for rec in &sliced_records[1..] {
            loaded.load(rec).unwrap();
        }
        drop(sliced_records);
        assert_eq!(loaded, set);
        assert!(
            sentinel.try_into_mut().is_ok(),
            "VectorSet::load retained slices of the 64 KiB snapshot record buffer"
        );
    }

    #[test]
    fn a_search_of_a_small_set_is_the_scan() {
        let mut set = VectorSet::new(16, Quant::F32, 16, 0);
        let mut state = 11u64;
        for i in 0..60 {
            set.add(format!("e{i}").as_bytes(), random_vector(&mut state, 16), None, 200);
        }
        for _ in 0..20 {
            let query = set.query(random_vector(&mut state, 16));
            let exact: Vec<&Bytes> = set.scan(&query, 10, 100, None).iter().map(|hit| hit.name).collect();
            let found: Vec<&Bytes> = set.search(&query, 10, 100, None, usize::MAX).iter().map(|hit| hit.name).collect();
            assert_eq!(found, exact);
        }
    }

    #[test]
    fn recall_is_high_on_a_larger_set() {
        const N: usize = 4000;
        const DIM: usize = 32;
        for quant in [Quant::F32, Quant::Q8] {
            let mut set = VectorSet::new(DIM as u32, quant, DEFAULT_M, 0);
            let mut state = 5u64;
            for i in 0..N {
                set.add(format!("e{i}").as_bytes(), random_vector(&mut state, DIM), None, DEFAULT_EF_CONSTRUCTION);
            }
            set.check().unwrap();
            let (mut found, mut wanted) = (0, 0);
            for _ in 0..100 {
                let query = set.query(random_vector(&mut state, DIM));
                let exact: Vec<&Bytes> = set.scan(&query, 10, 100, None).iter().map(|hit| hit.name).collect();
                let near = set.search(&query, 10, 100, None, usize::MAX);
                wanted += exact.len();
                found += near.iter().filter(|hit| exact.contains(&hit.name)).count();
            }
            let recall = found as f64 / wanted as f64;
            assert!(recall >= 0.95, "recall {recall} with {quant:?}");
        }
    }
}
