//! P0 benchmark: does sharding the key space scale across cores?
//!
//! Run with:
//!
//! ```text
//! cargo run --release --example p0_bench
//! ```
//!
//! # What is measured
//!
//! In-process GET/SET throughput on three maps, with no networking:
//!
//! * `plain`   — one thread on an unlocked `HashMap<Bytes, Bytes>`. This is
//!   the single-threaded baseline: the best one core can do with no
//!   coordination at all.
//! * `global`  — N threads sharing one `Mutex<HashMap<Bytes, Bytes>>`. This
//!   separates "more threads" from "sharding": it has the threads but not the
//!   shards.
//! * `sharded` — N threads on LarderDB's `Store` with its default shard
//!   count (`Store::with_default_shards`, as the server uses).
//!   Unlike the two baselines it also pays for the expiry check and the
//!   `Value` wrapper on every operation, because that is the real code path.
//!
//! # Method
//!
//! * `KEYS` keys (`key:00000000` style, 12 bytes) with 16-byte values are
//!   generated and loaded before timing starts.
//! * Each thread runs `OPS_PER_THREAD` operations on keys chosen uniformly at
//!   random by its own xorshift generator; `SET_PERCENT` of them are SETs that
//!   overwrite an existing key, the rest are GETs. No key is ever added or
//!   removed, so the map never resizes during a run.
//! * Threads start together on a barrier. A run's time is taken from the
//!   barrier's release to the last thread finishing; throughput is total
//!   operations divided by that time.
//! * Every configuration runs `RUNS` times and the median is reported.
//!
//! # Limits
//!
//! This measures the store alone. It says nothing about the server, where
//! parsing and socket I/O dominate, and uniform keys are the friendliest case
//! for sharding (a skewed workload concentrates load on a few shards). On
//! machines with efficiency cores, threads beyond the performance-core count
//! add less than the earlier ones.

use bytes::Bytes;
use larderdb::store::Store;
use larderdb::value::Value;
use parking_lot::Mutex;
use std::collections::HashMap;
use std::hint::black_box;
use std::sync::{Arc, Barrier};
use std::time::{Duration, Instant};

const KEYS: usize = 1_000_000;
const OPS_PER_THREAD: usize = 2_000_000;
const RUNS: usize = 5;
const NOW: u64 = 1;

/// The operations a benchmarked map must support.
trait Target: Send + Sync + 'static {
    fn get(&self, key: &Bytes);
    fn set(&self, key: &Bytes, value: &Bytes);
}

struct Global(Mutex<HashMap<Bytes, Bytes>>);

impl Target for Global {
    fn get(&self, key: &Bytes) {
        black_box(self.0.lock().get(key).map(Bytes::len));
    }
    fn set(&self, key: &Bytes, value: &Bytes) {
        self.0.lock().insert(key.clone(), value.clone());
    }
}

struct Sharded(Store);

impl Target for Sharded {
    fn get(&self, key: &Bytes) {
        let mut shard = self.0.lock(key);
        black_box(match shard.get(key, NOW) {
            Some(Value::String(value)) => Some(value.len()),
            _ => None,
        });
    }
    fn set(&self, key: &Bytes, value: &Bytes) {
        self.0
            .lock(key)
            .set(key.clone(), Value::String(value.clone()), None);
    }
}

struct Rng(u64);

impl Rng {
    fn next(&mut self) -> u64 {
        self.0 ^= self.0 << 13;
        self.0 ^= self.0 >> 7;
        self.0 ^= self.0 << 17;
        self.0
    }
}

/// One thread's share of the workload. `get` and `set` are closures so the
/// unlocked baseline can run the identical loop.
fn workload(
    seed: u64,
    keys: &[Bytes],
    value: &Bytes,
    set_percent: u64,
    mut get: impl FnMut(&Bytes),
    mut set: impl FnMut(&Bytes, &Bytes),
) {
    let mut rng = Rng(seed);
    for _ in 0..OPS_PER_THREAD {
        let roll = rng.next();
        let key = &keys[(roll >> 16) as usize % keys.len()];
        if roll % 100 < set_percent {
            set(key, value);
        } else {
            get(key);
        }
    }
}

fn seed(thread: usize, run: usize) -> u64 {
    0x9E37_79B9_7F4A_7C15 ^ ((thread as u64 + 1) << 32) ^ (run as u64 + 1)
}

fn ops_per_sec(threads: usize, elapsed: Duration) -> f64 {
    (threads * OPS_PER_THREAD) as f64 / elapsed.as_secs_f64()
}

fn median(mut samples: Vec<f64>) -> f64 {
    samples.sort_by(f64::total_cmp);
    samples[samples.len() / 2]
}

fn bench_plain(keys: &[Bytes], value: &Bytes, set_percent: u64) -> f64 {
    let mut map: HashMap<Bytes, Bytes> =
        keys.iter().map(|k| (k.clone(), value.clone())).collect();
    let samples = (0..RUNS)
        .map(|run| {
            let map = std::cell::RefCell::new(&mut map);
            let start = Instant::now();
            workload(
                seed(0, run),
                keys,
                value,
                set_percent,
                |key| {
                    black_box(map.borrow().get(key).map(Bytes::len));
                },
                |key, value| {
                    map.borrow_mut().insert(key.clone(), value.clone());
                },
            );
            ops_per_sec(1, start.elapsed())
        })
        .collect();
    median(samples)
}

fn bench_shared<T: Target>(
    target: &Arc<T>,
    keys: &Arc<Vec<Bytes>>,
    value: &Bytes,
    set_percent: u64,
    threads: usize,
) -> f64 {
    let samples = (0..RUNS)
        .map(|run| {
            let barrier = Arc::new(Barrier::new(threads + 1));
            let handles: Vec<_> = (0..threads)
                .map(|thread| {
                    let target = Arc::clone(target);
                    let keys = Arc::clone(keys);
                    let value = value.clone();
                    let barrier = Arc::clone(&barrier);
                    std::thread::spawn(move || {
                        barrier.wait();
                        workload(
                            seed(thread, run),
                            &keys,
                            &value,
                            set_percent,
                            |key| target.get(key),
                            |key, value| target.set(key, value),
                        );
                    })
                })
                .collect();
            barrier.wait();
            let start = Instant::now();
            for handle in handles {
                handle.join().unwrap();
            }
            ops_per_sec(threads, start.elapsed())
        })
        .collect();
    median(samples)
}

fn main() {
    let cores = std::thread::available_parallelism().map_or(1, |n| n.get());
    let mut thread_counts: Vec<usize> = [1, 2, 4, 6, 8, 12, 16]
        .into_iter()
        .filter(|&t| t < cores)
        .collect();
    thread_counts.push(cores);

    let keys: Arc<Vec<Bytes>> = Arc::new(
        (0..KEYS)
            .map(|i| Bytes::from(format!("key:{i:08}")))
            .collect(),
    );
    let value = Bytes::from_static(b"0123456789abcdef");

    let shards = Store::with_default_shards().shard_count();
    println!(
        "{KEYS} keys, {OPS_PER_THREAD} ops per thread, median of {RUNS} runs, \
         {cores} cores, {shards} shards"
    );

    for set_percent in [10, 50] {
        println!("\n{}% GET / {set_percent}% SET (million ops/sec)", 100 - set_percent);
        let plain = bench_plain(&keys, &value, set_percent);
        println!("  plain HashMap, 1 thread: {:.2}", plain / 1e6);

        let global = Arc::new(Global(Mutex::new(
            keys.iter().map(|k| (k.clone(), value.clone())).collect(),
        )));
        let sharded = Arc::new(Sharded(Store::with_default_shards()));
        for key in keys.iter() {
            sharded.set(key, &value);
        }

        println!("  threads   global mutex   sharded store   sharded vs plain");
        for &threads in &thread_counts {
            let g = bench_shared(&global, &keys, &value, set_percent, threads);
            let s = bench_shared(&sharded, &keys, &value, set_percent, threads);
            println!(
                "  {threads:>7}   {:>12.2}   {:>13.2}   {:>15.2}x",
                g / 1e6,
                s / 1e6,
                s / plain
            );
        }
    }
}
