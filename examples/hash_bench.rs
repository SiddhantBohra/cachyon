//! Hash benchmark: what a hash command costs through the engine, in time and
//! in allocations.
//!
//! Run with:
//!
//! ```text
//! cargo run --release --example hash_bench
//! ```
//!
//! # What is measured
//!
//! One thread, no networking, on an engine with the default shards and no
//! journal:
//!
//! * `HSET new` — filling `HASHES` hashes with `FIELDS` fields each;
//! * `HSET over` — overwriting every one of those fields;
//! * `HGET` — reading every one of them;
//! * `HINCRBY` — adding one to a numeric field of each hash, `FIELDS` times.
//!
//! None of the hashes has a field with an expiry, so this is the path a hash
//! pays for per-field expiry it does not use. Each line reports the median of
//! `RUNS` runs in nanoseconds per command, and the allocations and allocated
//! bytes per command of the last run (counted by a wrapper around the system
//! allocator, so the timing includes one atomic add per allocation).
//!
//! The last line is the size of a [`cachyon::value::Value`], which every
//! collection key pays once.

use bytes::Bytes;
use cachyon::engine::Engine;
use cachyon::store::Store;
use std::alloc::{GlobalAlloc, Layout, System};
use std::hint::black_box;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::Instant;

const HASHES: usize = 2_000;
const FIELDS: usize = 100;
const RUNS: usize = 7;
const NOW: u64 = 1_700_000_000_000;

struct Counting;

static ALLOCATIONS: AtomicU64 = AtomicU64::new(0);
static ALLOCATED: AtomicU64 = AtomicU64::new(0);

// SAFETY: every call is passed to the system allocator unchanged.
unsafe impl GlobalAlloc for Counting {
    unsafe fn alloc(&self, layout: Layout) -> *mut u8 {
        ALLOCATIONS.fetch_add(1, Ordering::Relaxed);
        ALLOCATED.fetch_add(layout.size() as u64, Ordering::Relaxed);
        unsafe { System.alloc(layout) }
    }

    unsafe fn dealloc(&self, ptr: *mut u8, layout: Layout) {
        unsafe { System.dealloc(ptr, layout) }
    }

    unsafe fn realloc(&self, ptr: *mut u8, layout: Layout, new_size: usize) -> *mut u8 {
        ALLOCATIONS.fetch_add(1, Ordering::Relaxed);
        ALLOCATED.fetch_add(new_size as u64, Ordering::Relaxed);
        unsafe { System.realloc(ptr, layout, new_size) }
    }
}

#[global_allocator]
static GLOBAL: Counting = Counting;

fn command(parts: &[&str]) -> Vec<Bytes> {
    parts.iter().map(|part| Bytes::copy_from_slice(part.as_bytes())).collect()
}

/// Every command of one pass, built beforehand so that only the engine is
/// timed.
fn commands(name: &str, value: Option<&str>) -> Vec<Vec<Bytes>> {
    let mut all = Vec::with_capacity(HASHES * FIELDS);
    for field in 0..FIELDS {
        for hash in 0..HASHES {
            let key = format!("hash:{hash:06}");
            let field = format!("field:{field:04}");
            let mut parts = vec![name, key.as_str(), field.as_str()];
            parts.extend(value);
            all.push(command(&parts));
        }
    }
    all
}

struct Measured {
    nanos: f64,
    allocations: f64,
    bytes: f64,
}

fn run(engine: &Engine, commands: &[Vec<Bytes>]) -> Measured {
    let allocations = ALLOCATIONS.load(Ordering::Relaxed);
    let bytes = ALLOCATED.load(Ordering::Relaxed);
    let start = Instant::now();
    for args in commands {
        black_box(engine.execute_at(args, NOW));
    }
    let elapsed = start.elapsed();
    let count = commands.len() as f64;
    Measured {
        nanos: elapsed.as_nanos() as f64 / count,
        allocations: (ALLOCATIONS.load(Ordering::Relaxed) - allocations) as f64 / count,
        bytes: (ALLOCATED.load(Ordering::Relaxed) - bytes) as f64 / count,
    }
}

fn median(mut values: Vec<f64>) -> f64 {
    values.sort_by(f64::total_cmp);
    values[values.len() / 2]
}

fn main() {
    let hset = commands("HSET", Some("value-0123456789"));
    let hget = commands("HGET", None);
    let hincrby: Vec<Vec<Bytes>> = (0..FIELDS)
        .flat_map(|_| (0..HASHES).map(|hash| command(&["HINCRBY", &format!("hash:{hash:06}"), "n", "1"])))
        .collect();
    let mut results: Vec<(&str, Vec<f64>, Measured)> = Vec::new();
    for _ in 0..RUNS {
        let engine = Engine::new(Store::with_default_shards());
        let passes = [
            ("HSET new", run(&engine, &hset)),
            ("HSET over", run(&engine, &hset)),
            ("HGET", run(&engine, &hget)),
            ("HINCRBY", run(&engine, &hincrby)),
        ];
        for (at, (name, measured)) in passes.into_iter().enumerate() {
            if results.len() <= at {
                results.push((name, Vec::new(), Measured { nanos: 0.0, allocations: 0.0, bytes: 0.0 }));
            }
            results[at].1.push(measured.nanos);
            results[at].2 = measured;
        }
    }
    println!("{HASHES} hashes of {FIELDS} fields, median of {RUNS} runs");
    for (name, nanos, last) in results {
        println!(
            "  {name:<10} {:>7.1} ns/command  {:>5.2} allocations/command  {:>6.1} bytes/command",
            median(nanos),
            last.allocations,
            last.bytes
        );
    }
    println!("  size of Value: {} bytes", size_of::<cachyon::value::Value>());
}
