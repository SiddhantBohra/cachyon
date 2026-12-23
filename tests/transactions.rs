//! Many threads running transactions and plain commands on the same few
//! keys of a store with several shards.
//!
//! Checks that nothing deadlocks (the whole test has a deadline), that
//! optimistic transactions (`WATCH`, read, `MULTI` ... `EXEC`) never lose an
//! update however they interleave with each other and with plain writers,
//! and that a transaction is atomic to everyone else: a transfer between two
//! keys in different shards is never seen half done by a concurrent `MGET`.

use bytes::Bytes;
use cachyon::engine::Engine;
use cachyon::resp::Resp;
use cachyon::store::{Store, Watch};
use std::sync::atomic::{AtomicBool, AtomicI64, Ordering};
use std::sync::mpsc;
use std::sync::Arc;
use std::time::Duration;

const DEADLINE: Duration = Duration::from_secs(120);

fn args(line: &str) -> Vec<Bytes> {
    line.split_whitespace().map(|part| Bytes::copy_from_slice(part.as_bytes())).collect()
}

fn run(engine: &Engine, line: &str) -> Resp {
    engine.execute(&args(line))
}

/// What a connection keeps for its transactions.
#[derive(Default)]
struct Connection {
    watches: Vec<Watch>,
}

impl Connection {
    fn watch(&mut self, engine: &Engine, keys: &str) {
        engine.watch(&args(keys), &mut self.watches);
    }

    /// `MULTI`, `lines`, `EXEC`: the replies, or `None` if a watched key
    /// was touched and nothing ran.
    fn exec(&mut self, engine: &Engine, lines: &[String]) -> Option<Vec<Resp>> {
        let queue: Vec<Vec<Bytes>> = lines.iter().map(|line| args(line)).collect();
        let (reply, _) = engine.exec(&queue, &mut self.watches, |_| None);
        assert!(self.watches.is_empty(), "EXEC ends every watch");
        match reply {
            Resp::Array(replies) => {
                for (reply, line) in replies.iter().zip(lines) {
                    assert!(!matches!(reply, Resp::Error(_)), "{line} gave {reply:?}");
                }
                Some(replies)
            }
            Resp::NullArray => None,
            other => panic!("EXEC gave {other:?}"),
        }
    }
}

impl Drop for Connection {
    fn drop(&mut self) {
        assert!(self.watches.is_empty(), "a connection ended with keys watched");
    }
}

fn integer(reply: &Resp) -> i64 {
    match reply {
        Resp::Bulk(text) => std::str::from_utf8(text).unwrap().parse().unwrap(),
        Resp::Null => 0,
        other => panic!("not a number: {other:?}"),
    }
}

/// Run `workers` to the end on their own threads, within the deadline.
fn run_all(workers: Vec<Box<dyn FnOnce() + Send>>) {
    let (done, finished) = mpsc::channel();
    let count = workers.len();
    for worker in workers {
        let done = done.clone();
        std::thread::spawn(move || {
            let outcome = std::panic::catch_unwind(std::panic::AssertUnwindSafe(worker));
            let _ = done.send(outcome.is_ok());
        });
    }
    for _ in 0..count {
        match finished.recv_timeout(DEADLINE) {
            Ok(true) => {}
            Ok(false) => panic!("a worker failed; see its panic message above"),
            Err(_) => panic!("workers did not finish within {DEADLINE:?}: probable deadlock"),
        }
    }
}

/// Keys `{prefix}0..count` that all live in different shards.
fn keys_in_different_shards(store: &Store, prefix: &str, count: usize) -> Vec<String> {
    let mut keys: Vec<String> = Vec::new();
    let mut shards = Vec::new();
    for i in 0.. {
        let key = format!("{prefix}{i}");
        let shard = store.shard_index(key.as_bytes());
        if !shards.contains(&shard) {
            shards.push(shard);
            keys.push(key);
            if keys.len() == count {
                break;
            }
        }
    }
    keys
}

/// Counters incremented three ways at once: optimistically (`WATCH`, `GET`,
/// then `SET` to one more inside a transaction, again if it was abandoned),
/// by a transaction's `INCR`, and by a plain `INCR`. Every increment that
/// was reported done must be in the final value: none lost, none doubled.
#[test]
fn optimistic_transactions_lose_no_update() {
    const ROUNDS: usize = 3_000;
    let engine = Arc::new(Engine::new(Store::new(8)));
    // Two counters in different shards and one shared by everyone.
    let counters = Arc::new(keys_in_different_shards(engine.store(), "counter", 3));
    let done: Arc<Vec<AtomicI64>> = Arc::new((0..3).map(|_| AtomicI64::new(0)).collect());
    let abandoned = Arc::new(AtomicI64::new(0));

    let mut workers: Vec<Box<dyn FnOnce() + Send>> = Vec::new();
    for id in 0..6 {
        let (engine, counters, done) = (Arc::clone(&engine), Arc::clone(&counters), Arc::clone(&done));
        let abandoned = Arc::clone(&abandoned);
        workers.push(Box::new(move || {
            let mut connection = Connection::default();
            for round in 0..ROUNDS {
                // Mostly the shared counter; sometimes one of the others,
                // and sometimes two at once.
                let first = if round % 3 == 0 { id % 3 } else { 0 };
                let second = (first + 1 + round % 2) % 3;
                let both = round % 5 == 0;
                loop {
                    let watched = if both {
                        format!("{} {}", counters[first], counters[second])
                    } else {
                        counters[first].clone()
                    };
                    connection.watch(&engine, &watched);
                    let Resp::Array(values) = run(&engine, &format!("MGET {watched}")) else {
                        panic!("MGET did not return an array")
                    };
                    let mut lines =
                        vec![format!("SET {} {}", counters[first], integer(&values[0]) + 1)];
                    if both {
                        lines.push(format!("SET {} {}", counters[second], integer(&values[1]) + 1));
                    }
                    if connection.exec(&engine, &lines).is_some() {
                        done[first].fetch_add(1, Ordering::Relaxed);
                        if both {
                            done[second].fetch_add(1, Ordering::Relaxed);
                        }
                        break;
                    }
                    abandoned.fetch_add(1, Ordering::Relaxed);
                }
            }
        }));
    }
    for id in 0..3 {
        let (engine, counters, done) = (Arc::clone(&engine), Arc::clone(&counters), Arc::clone(&done));
        workers.push(Box::new(move || {
            let mut connection = Connection::default();
            for round in 0..ROUNDS {
                let which = (id + round) % 3;
                if round % 2 == 0 {
                    // A plain writer.
                    assert!(matches!(
                        run(&engine, &format!("INCR {}", counters[which])),
                        Resp::Integer(_)
                    ));
                    done[which].fetch_add(1, Ordering::Relaxed);
                } else {
                    // A transaction that watches nothing always runs; this
                    // one increments two counters and reads them back.
                    let other = (which + 1) % 3;
                    let lines = vec![
                        format!("INCR {}", counters[which]),
                        format!("INCR {}", counters[other]),
                        format!("MGET {} {}", counters[which], counters[other]),
                    ];
                    let replies = connection.exec(&engine, &lines).expect("nothing was watched");
                    let Resp::Array(read) = &replies[2] else { panic!("{replies:?}") };
                    // It reads its own writes, with nobody in between.
                    assert_eq!(Resp::Integer(integer(&read[0])), replies[0]);
                    assert_eq!(Resp::Integer(integer(&read[1])), replies[1]);
                    done[which].fetch_add(1, Ordering::Relaxed);
                    done[other].fetch_add(1, Ordering::Relaxed);
                }
            }
        }));
    }
    run_all(workers);

    for (counter, done) in counters.iter().zip(done.iter()) {
        let value = integer(&run(&engine, &format!("GET {counter}")));
        assert_eq!(value, done.load(Ordering::Relaxed), "{counter}");
    }
    // The test means nothing unless transactions really did collide.
    assert!(abandoned.load(Ordering::Relaxed) > 0, "no transaction was ever abandoned");
    // Nothing is left watched.
    let store = engine.store();
    let watched: usize =
        (0..store.shard_count()).map(|index| store.lock_shard(index).watched_len()).sum();
    assert_eq!(watched, 0);
}

/// Transfers between accounts in different shards, as transactions, while
/// readers `MGET` every account: the total they see never changes, so no
/// transfer is ever seen half done. Other threads meanwhile run transactions
/// that lock every shard, multi-key commands and plain writes on the same
/// accounts, which must neither deadlock nor break the total.
#[test]
fn a_transfer_is_never_seen_half_done() {
    const ROUNDS: usize = 3_000;
    const ACCOUNTS: usize = 6;
    const TOTAL: i64 = ACCOUNTS as i64 * 1_000;
    let engine = Arc::new(Engine::new(Store::new(8)));
    let accounts = Arc::new(keys_in_different_shards(engine.store(), "account", ACCOUNTS));
    for account in accounts.iter() {
        run(&engine, &format!("SET {account} 1000"));
    }
    let all = accounts.join(" ");
    let torn = Arc::new(AtomicBool::new(false));
    let stop = Arc::new(AtomicBool::new(false));
    let reads = Arc::new(AtomicI64::new(0));

    // The readers run until the writers are done, on threads of their own.
    let readers: Vec<_> = (0..3)
        .map(|id| {
            let (engine, torn, stop, reads) =
                (Arc::clone(&engine), Arc::clone(&torn), Arc::clone(&stop), Arc::clone(&reads));
            let all = all.clone();
            std::thread::spawn(move || {
                let mut connection = Connection::default();
                while !stop.load(Ordering::Relaxed) {
                    // Plainly, and from inside a transaction of its own.
                    let reply = if id == 0 {
                        connection.exec(&engine, &[format!("MGET {all}")]).unwrap().remove(0)
                    } else {
                        run(&engine, &format!("MGET {all}"))
                    };
                    let Resp::Array(balances) = reply else { panic!("MGET gave no array") };
                    let total: i64 = balances.iter().map(integer).sum();
                    if total != TOTAL {
                        torn.store(true, Ordering::Relaxed);
                        panic!("a reader saw a transfer half done: {balances:?}");
                    }
                    reads.fetch_add(1, Ordering::Relaxed);
                }
            })
        })
        .collect();

    let mut workers: Vec<Box<dyn FnOnce() + Send>> = Vec::new();
    for id in 0..6usize {
        let (engine, accounts) = (Arc::clone(&engine), Arc::clone(&accounts));
        workers.push(Box::new(move || {
            let mut connection = Connection::default();
            for round in 0..ROUNDS {
                let from = &accounts[(id + round) % ACCOUNTS];
                let to = &accounts[(id * 3 + round * 5 + 1) % ACCOUNTS];
                let amount = 1 + (round % 7) as i64;
                match (id + round) % 4 {
                    // Blind: the two halves in one transaction. The second
                    // account is named first as often as not, so the
                    // transactions lock in every order of mention.
                    0 => {
                        let lines = vec![
                            format!("INCRBY {to} {amount}"),
                            format!("DECRBY {from} {amount}"),
                        ];
                        connection.exec(&engine, &lines).expect("nothing was watched");
                    }
                    // Optimistic: read both, then write what was computed.
                    1 if from != to => loop {
                        connection.watch(&engine, &format!("{from} {to}"));
                        let Resp::Array(read) = run(&engine, &format!("MGET {from} {to}")) else {
                            panic!("MGET gave no array")
                        };
                        let lines = vec![
                            format!("SET {from} {}", integer(&read[0]) - amount),
                            format!("SET {to} {}", integer(&read[1]) + amount),
                        ];
                        if connection.exec(&engine, &lines).is_some() {
                            break;
                        }
                    },
                    // With a command that needs every shard in the middle.
                    2 => {
                        let lines = vec![
                            format!("DECRBY {from} {amount}"),
                            "DBSIZE".to_string(),
                            format!("INCRBY {to} {amount}"),
                            "KEYS account*".to_string(),
                        ];
                        let replies = connection.exec(&engine, &lines).unwrap();
                        assert_eq!(replies[1], Resp::Integer(ACCOUNTS as i64));
                    }
                    // Plain commands on the same keys, which change no
                    // balance, and a watch that is given up.
                    _ => {
                        run(&engine, &format!("INCRBY {from} 0"));
                        run(&engine, &format!("MGET {to} {from}"));
                        connection.watch(&engine, &format!("{to} {from} elsewhere"));
                        engine.unwatch(&mut connection.watches);
                    }
                }
            }
        }));
    }
    run_all(workers);
    stop.store(true, Ordering::Relaxed);
    for reader in readers {
        reader.join().expect("a reader failed; see its panic message above");
    }
    assert!(!torn.load(Ordering::Relaxed));
    assert!(reads.load(Ordering::Relaxed) > 0);

    let Resp::Array(balances) = run(&engine, &format!("MGET {all}")) else { panic!() };
    assert_eq!(balances.iter().map(integer).sum::<i64>(), TOTAL);
    assert_eq!(run(&engine, "DBSIZE"), Resp::Integer(ACCOUNTS as i64));
}
