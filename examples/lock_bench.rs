//! What one uncontended trip through the store's lock costs, on one thread
//! with everything in cache: the price every command pays before it does
//! anything. Run before and after a change to the locking path.
//!
//! ```text
//! cargo run --release --example lock_bench
//! ```
//!
//! Prints nanoseconds per operation (best of several rounds, which is the
//! figure least disturbed by whatever else the machine is doing) for a
//! single-shard lock, a read through it, a write through it, a two-key
//! lock and a lock of every shard.

use bytes::Bytes;
use cachyon::store::Store;
use cachyon::value::Value;
use std::hint::black_box;
use std::time::Instant;

const KEYS: usize = 1024;
const OPS: usize = 4_000_000;
const ROUNDS: usize = 15;

fn best(mut round: impl FnMut() -> usize) -> f64 {
    let mut best = f64::INFINITY;
    for _ in 0..ROUNDS {
        let start = Instant::now();
        let ops = round();
        best = best.min(start.elapsed().as_nanos() as f64 / ops as f64);
    }
    best
}

fn main() {
    let store = Store::new(64);
    let keys: Vec<Bytes> = (0..KEYS).map(|i| Bytes::from(format!("key:{i:06}"))).collect();
    for key in &keys {
        store.lock(key).set(key, Value::String(Bytes::from_static(b"value")), None);
    }
    let pairs: Vec<[Bytes; 2]> =
        (0..KEYS).map(|i| [keys[i].clone(), keys[(i * 7 + 3) % KEYS].clone()]).collect();

    let lock = best(|| {
        for i in 0..OPS {
            black_box(store.lock(black_box(&keys[i % KEYS])).len());
        }
        OPS
    });
    let get = best(|| {
        for i in 0..OPS {
            let key = &keys[i % KEYS];
            black_box(store.lock(key).get(key, 0).is_some());
        }
        OPS
    });
    let set = best(|| {
        for i in 0..OPS {
            let key = &keys[i % KEYS];
            store.lock(key).set_string(key, b"value", None);
        }
        OPS
    });
    let two = best(|| {
        for i in 0..OPS / 2 {
            let mut locked = store.lock_many(black_box(&pairs[i % KEYS]));
            black_box(locked.shards_mut().count());
        }
        OPS / 2
    });
    let all = best(|| {
        for _ in 0..OPS / 64 {
            let mut locked = store.lock_all();
            black_box(locked.shards_mut().count());
        }
        OPS / 64
    });
    println!("lock + unlock one shard   {lock:7.2} ns");
    println!("lock + GET                {get:7.2} ns");
    println!("lock + SET                {set:7.2} ns");
    println!("lock two keys             {two:7.2} ns");
    println!("lock all 64 shards        {all:7.2} ns");
}
