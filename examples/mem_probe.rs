//! Memory probe: how many bytes does the key space spend per key?
//!
//! Run with:
//!
//! ```text
//! cargo run --release --example mem_probe [keys] [value-bytes] [ttl|spread|clustered|nottl] [shards]
//! cargo run --release --example mem_probe latency [keys] [shards]
//! ```
//!
//! Loads `keys` keys named like memtier's (`memtier-<n>`) with values of
//! `value-bytes` bytes through `Engine::execute_at`, exactly as the server
//! would (each argument is its own `Bytes`, as the RESP parser makes them),
//! (with `ttl`, every key gets `EX 3600` at the same instant, so all share
//! one expiry time; with `spread`, each key gets its own millisecond; with
//! `clustered`, each run of 128 keys shares a millisecond, as when a server
//! takes 128 writes with the same TTL in each millisecond),
//! then reports the heap still allocated, per key, grouped by allocation
//! size so each part of the layout can be attributed. A counting global
//! allocator, local to this example, does the bookkeeping.
//!
//! Requested sizes are what the program asks for; what a real allocator
//! spends is more (size classes, headers), so two estimates are printed: one
//! for glibc malloc (8-byte header, 16-byte steps, 32-byte minimum) and one
//! for mimalloc-style size classes (8-byte steps to 64, then four classes per
//! power of two).
//!
//! The `latency` mode loads `keys` keys with SET and reports the slowest
//! single SET, which is where the table's growth shows.

use bytes::Bytes;
use cachyon::engine::Engine;
use cachyon::store::Store;
use std::alloc::{GlobalAlloc, Layout, System};
use std::collections::BTreeMap;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::Mutex;
use std::time::{Duration, Instant};

struct Counting;

static LIVE_BYTES: AtomicUsize = AtomicUsize::new(0);
static LIVE_COUNT: AtomicUsize = AtomicUsize::new(0);
/// Whether to keep the per-size histogram (only while loading, on one
/// thread: the histogram itself allocates, so it is guarded against
/// re-entry).
static TRACK: AtomicBool = AtomicBool::new(false);
static SIZES: Mutex<Option<BTreeMap<usize, isize>>> = Mutex::new(None);

thread_local! {
    static INSIDE: std::cell::Cell<bool> = const { std::cell::Cell::new(false) };
}

fn note(size: usize, delta: isize) {
    if !TRACK.load(Ordering::Relaxed) {
        return;
    }
    INSIDE.with(|inside| {
        if inside.get() {
            return;
        }
        inside.set(true);
        if let Ok(mut sizes) = SIZES.lock() {
            *sizes
                .get_or_insert_with(BTreeMap::new)
                .entry(size)
                .or_insert(0) += delta;
        }
        inside.set(false);
    });
}

unsafe impl GlobalAlloc for Counting {
    unsafe fn alloc(&self, layout: Layout) -> *mut u8 {
        LIVE_BYTES.fetch_add(layout.size(), Ordering::Relaxed);
        LIVE_COUNT.fetch_add(1, Ordering::Relaxed);
        note(layout.size(), 1);
        unsafe { System.alloc(layout) }
    }
    unsafe fn dealloc(&self, ptr: *mut u8, layout: Layout) {
        LIVE_BYTES.fetch_sub(layout.size(), Ordering::Relaxed);
        LIVE_COUNT.fetch_sub(1, Ordering::Relaxed);
        note(layout.size(), -1);
        unsafe { System.dealloc(ptr, layout) }
    }
    unsafe fn realloc(&self, ptr: *mut u8, layout: Layout, new_size: usize) -> *mut u8 {
        LIVE_BYTES.fetch_add(new_size, Ordering::Relaxed);
        LIVE_BYTES.fetch_sub(layout.size(), Ordering::Relaxed);
        note(layout.size(), -1);
        note(new_size, 1);
        unsafe { System.realloc(ptr, layout, new_size) }
    }
}

#[global_allocator]
static GLOBAL: Counting = Counting;

fn glibc(size: usize) -> usize {
    (size + 8).div_ceil(16).max(2) * 16
}

fn mimalloc(size: usize) -> usize {
    if size <= 64 {
        return size.div_ceil(8).max(1) * 8;
    }
    // Four classes per power of two above 64.
    let top = usize::BITS - 1 - (size - 1).leading_zeros(); // 2^top < size <= 2^(top+1)
    let step = 1usize << (top - 2);
    size.div_ceil(step) * step
}

fn bulk(text: &[u8]) -> Bytes {
    Bytes::copy_from_slice(text)
}

/// Which expiry, if any, [`load`] gives the keys.
#[derive(Clone, Copy, PartialEq)]
enum Ttl {
    None,
    /// The same expiry time for every key.
    Shared,
    /// A distinct expiry time for every key.
    Spread,
    /// One expiry time for each run of 128 keys.
    Clustered,
}

fn load(engine: &Engine, keys: usize, value: &[u8], ttl: Ttl) -> Duration {
    let mut worst = Duration::ZERO;
    for i in 0..keys {
        let key = format!("memtier-{i}");
        let mut args = vec![bulk(b"SET"), bulk(key.as_bytes()), bulk(value)];
        match ttl {
            Ttl::None => {}
            Ttl::Shared => {
                args.push(bulk(b"EX"));
                args.push(bulk(b"3600"));
            }
            Ttl::Spread | Ttl::Clustered => {
                let step = if ttl == Ttl::Spread { i } else { i / 128 };
                args.push(bulk(b"PX"));
                args.push(bulk(format!("{}", 3_600_000 + step).as_bytes()));
            }
        }
        let start = Instant::now();
        std::hint::black_box(engine.execute_at(&args, 1_000));
        worst = worst.max(start.elapsed());
    }
    worst
}

fn main() {
    let args: Vec<String> = std::env::args().skip(1).collect();
    if args.first().map(String::as_str) == Some("latency") {
        let keys = args
            .get(1)
            .and_then(|n| n.parse().ok())
            .unwrap_or(4_000_000);
        let shards = args.get(2).and_then(|n| n.parse().ok()).unwrap_or(32);
        let engine = Engine::new(Store::new(shards));
        let mut worst = Duration::ZERO;
        let step = keys / 10;
        let started = Instant::now();
        for chunk in 0..10 {
            let w = load_range(&engine, chunk * step, (chunk + 1) * step);
            println!(
                "keys {:>9}..{:>9}: slowest SET {:?}",
                chunk * step,
                (chunk + 1) * step,
                w
            );
            worst = worst.max(w);
        }
        println!(
            "{keys} keys, {shards} shards: slowest SET {worst:?}, total {:?}",
            started.elapsed()
        );
        return;
    }
    let keys: usize = args
        .first()
        .and_then(|n| n.parse().ok())
        .unwrap_or(1_000_000);
    let value_len: usize = args.get(1).and_then(|n| n.parse().ok()).unwrap_or(32);
    let ttl = match args.get(2).map(String::as_str) {
        Some("ttl") => Ttl::Shared,
        Some("spread") => Ttl::Spread,
        Some("clustered") => Ttl::Clustered,
        _ => Ttl::None,
    };
    let shards = args.get(3).and_then(|n| n.parse().ok()).unwrap_or(32);

    let engine = Engine::new(Store::new(shards));
    let value = vec![b'x'; value_len];
    let base_bytes = LIVE_BYTES.load(Ordering::Relaxed);
    let base_count = LIVE_COUNT.load(Ordering::Relaxed);
    TRACK.store(true, Ordering::Relaxed);
    load(&engine, keys, &value, ttl);
    TRACK.store(false, Ordering::Relaxed);
    let bytes = LIVE_BYTES.load(Ordering::Relaxed) - base_bytes;
    let count = LIVE_COUNT.load(Ordering::Relaxed) - base_count;
    assert_eq!(engine.store().len(), keys);

    let sizes = SIZES.lock().unwrap().take().unwrap_or_default();
    let per = |x: f64| x / keys as f64;
    println!(
        "{keys} keys, {value_len}-byte values, {}, {shards} shards",
        match ttl {
            Ttl::None => "no TTL",
            Ttl::Shared => "with TTL (one shared expiry)",
            Ttl::Spread => "with TTL (distinct expiries)",
            Ttl::Clustered => "with TTL (128 keys per expiry time)",
        }
    );
    println!(
        "live: {bytes} bytes requested in {count} allocations = {:.1} B/key, {:.2} allocations/key",
        per(bytes as f64),
        per(count as f64)
    );
    let (mut g, mut m) = (0usize, 0usize);
    println!(
        "{:>10} {:>10} {:>12} {:>9}",
        "size", "count", "bytes", "B/key"
    );
    for (&size, &n) in &sizes {
        if n <= 0 {
            continue;
        }
        let n = n as usize;
        g += glibc(size) * n;
        m += mimalloc(size) * n;
        if size * n >= keys / 100 {
            println!(
                "{size:>10} {n:>10} {:>12} {:>9.1}",
                size * n,
                per((size * n) as f64)
            );
        }
    }
    println!(
        "estimated with allocator overhead: glibc {:.1} B/key ({:.0} MB), mimalloc {:.1} B/key ({:.0} MB)",
        per(g as f64),
        g as f64 / 1e6,
        per(m as f64),
        m as f64 / 1e6
    );
}

fn load_range(engine: &Engine, from: usize, to: usize) -> Duration {
    let value = vec![b'x'; 32];
    let mut worst = Duration::ZERO;
    for i in from..to {
        let key = format!("memtier-{i}");
        let args = [bulk(b"SET"), bulk(key.as_bytes()), bulk(&value)];
        let start = Instant::now();
        std::hint::black_box(engine.execute_at(&args, 1_000));
        worst = worst.max(start.elapsed());
    }
    worst
}
