//! Expiry index probe: is every change to a key with a TTL cheap, however
//! the keys' expiry times are spread?
//!
//! Run with:
//!
//! ```text
//! cargo run --release --example expiry_probe [keys] [shards]
//! ```
//!
//! For each layout of expiry times, `shared` (every key expires at the same
//! millisecond, as after an `EXPIREAT` at midnight) and `spread` (every key
//! has its own millisecond), and for one shard and for `shards` shards, it:
//!
//! 1. loads `keys` keys with a TTL;
//! 2. overwrites each key, in shuffled order, with a value of another length
//!    and the same TTL (a new block, so the old one leaves the index);
//! 3. moves each key, in shuffled order, to a new expiry time (`EXPIRE`);
//! 4. deletes each key, in shuffled order;
//! 5. loads them again and sweeps them one by one once they have expired.
//!
//! and prints the slowest single operation, the 99.9th percentile and the
//! total time of each step. The slowest single operation is noisy (a table
//! resize, or the thread being descheduled); the percentile is not.
//! Each operation takes the shard lock as the server does.

use bytes::Bytes;
use cachyon::store::Store;
use cachyon::value::Value;
use std::time::{Duration, Instant};

const NOW: u64 = 1_000;
const DEADLINE: u64 = 3_601_000;

/// The times of one step: every call, and the whole.
struct Times {
    calls: Vec<Duration>,
    total: Duration,
}

/// Times every call of `op` over `items`.
fn timed<T>(items: &[T], mut op: impl FnMut(&T)) -> Times {
    let mut calls = Vec::with_capacity(items.len());
    let started = Instant::now();
    for item in items {
        let start = Instant::now();
        op(item);
        calls.push(start.elapsed());
    }
    Times {
        calls,
        total: started.elapsed(),
    }
}

fn shuffled(keys: &[Bytes], seed: u64) -> Vec<Bytes> {
    let mut keys = keys.to_vec();
    let mut state = seed | 1;
    for i in (1..keys.len()).rev() {
        state ^= state << 13;
        state ^= state >> 7;
        state ^= state << 17;
        keys.swap(i, (state % (i as u64 + 1)) as usize);
    }
    keys
}

fn report(step: &str, mut times: Times) {
    times.calls.sort_unstable();
    let at = |q: f64| times.calls[((times.calls.len() - 1) as f64 * q) as usize];
    println!(
        "  {step:<10} slowest {:>11.3?}  p99.9 {:>9.3?}  total {:>10.3?}",
        at(1.0),
        at(0.999),
        times.total
    );
}

fn run(keys: usize, shards: usize, shared: bool) {
    let store = Store::new(shards);
    let names: Vec<Bytes> = (0..keys)
        .map(|i| Bytes::from(format!("key:{i:08}")))
        .collect();
    let index: std::collections::HashMap<Bytes, u64> = names
        .iter()
        .enumerate()
        .map(|(i, k)| (k.clone(), i as u64))
        .collect();
    let deadline = |key: &Bytes| {
        if shared {
            DEADLINE
        } else {
            DEADLINE + index[key]
        }
    };
    let short = Value::String(Bytes::from_static(b"value"));
    let long = Value::String(Bytes::from_static(b"another value"));
    println!(
        "{keys} keys, {shards} shard(s), {} expiry",
        if shared { "one shared" } else { "a distinct" }
    );

    let load = |value: &Value| {
        timed(&names, |key| {
            store.lock(key).set(key, value.clone(), Some(deadline(key)))
        })
    };
    report("load", load(&short));
    let order = shuffled(&names, 0x9e37_79b9_7f4a_7c15);
    report(
        "overwrite",
        timed(&order, |key| {
            store.lock(key).set(key, long.clone(), Some(deadline(key)))
        }),
    );
    let order = shuffled(&names, 0x2545_f491_4f6c_dd1d);
    report(
        "expire",
        timed(&order, |key| {
            assert!(store
                .lock(key)
                .set_expiry(key, Some(deadline(key) + keys as u64), NOW));
        }),
    );
    let order = shuffled(&names, 0x1234_5678_9abc_def1);
    report(
        "delete",
        timed(&order, |key| assert!(store.lock(key).delete(key, NOW))),
    );
    load(&short);
    // One expired key from each key's shard: every shard is asked as many
    // times as it has keys.
    report(
        "sweep",
        timed(&names, |key| {
            assert_eq!(store.lock(key).sweep(u64::MAX - 2, 1), 1)
        }),
    );
    assert!(store.is_empty());
}

fn main() {
    let args: Vec<String> = std::env::args().skip(1).collect();
    let keys = args.first().and_then(|n| n.parse().ok()).unwrap_or(500_000);
    let shards = args.get(1).and_then(|n| n.parse().ok()).unwrap_or(32);
    for shared in [true, false] {
        for shards in [1, shards] {
            run(keys, shards, shared);
        }
    }
}
