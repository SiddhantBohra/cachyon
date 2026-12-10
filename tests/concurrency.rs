//! Many threads running multi-key commands on a small, overlapping key set.
//!
//! Checks that nothing deadlocks (the whole test has a deadline) and that
//! multi-key commands are atomic: `MSET pair:a v pair:b v` always writes the
//! same value to both keys, and every command that removes them removes both
//! at once, so no reader may ever see the two keys disagree.

use bytes::Bytes;
use larderdb::engine::Engine;
use larderdb::resp::Resp;
use larderdb::store::Store;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::mpsc;
use std::sync::Arc;
use std::time::Duration;

const THREADS: usize = 12;
const ROUNDS: usize = 4_000;
const DEADLINE: Duration = Duration::from_secs(120);

fn run(engine: &Engine, line: &str) -> Resp {
    let args: Vec<Bytes> = line
        .split_whitespace()
        .map(|part| Bytes::copy_from_slice(part.as_bytes()))
        .collect();
    engine.execute(&args)
}

fn not_an_error(reply: Resp, line: &str) -> Resp {
    assert!(!matches!(reply, Resp::Error(_)), "{line} gave {reply:?}");
    reply
}

/// One full SCAN; returns how many keys it reported.
fn scan_all(engine: &Engine) -> usize {
    let mut cursor = "0".to_string();
    let mut seen = 0;
    loop {
        let line = format!("SCAN {cursor} COUNT 7");
        let Resp::Array(parts) = not_an_error(run(engine, &line), &line) else {
            panic!("SCAN did not return an array");
        };
        let [Resp::Bulk(next), Resp::Array(keys)] = parts.as_slice() else {
            panic!("SCAN reply has the wrong shape: {parts:?}");
        };
        seen += keys.len();
        cursor = String::from_utf8(next.to_vec()).unwrap();
        if cursor == "0" {
            return seen;
        }
    }
}

fn worker(engine: &Engine, id: usize, torn: &AtomicBool) {
    for round in 0..ROUNDS {
        let value = format!("{id}-{round}");
        let line = match (id + round) % 12 {
            0 | 1 => format!("MSET pair:a {value} pair:b {value}"),
            2 | 3 => {
                let reply = run(engine, "MGET pair:a pair:b");
                match &reply {
                    Resp::Array(pair) if pair.len() == 2 && pair[0] == pair[1] => {}
                    _ => {
                        torn.store(true, Ordering::Relaxed);
                        panic!("MGET saw a half-applied write: {reply:?}");
                    }
                }
                continue;
            }
            4 => "DEL pair:b pair:a".to_string(),
            5 => format!("MSET r:{} x r:{} y s:1 notaset", id % 3, (id + 1) % 3),
            6 => format!("RENAME r:{} r:{}", round % 3, (round + 1) % 3),
            7 => format!("SADD s:{} {id} {round} shared", round % 3 + 2),
            8 => ["SUNION s:2 s:3 s:4", "SINTER s:4 s:2 s:3", "SDIFF s:3 s:4 s:2"][round % 3]
                .to_string(),
            9 => {
                not_an_error(run(engine, "KEYS *"), "KEYS *");
                scan_all(engine);
                continue;
            }
            10 => format!("SREM s:{} shared {id}", round % 3 + 2),
            _ if round % 97 == 0 => "FLUSHALL".to_string(),
            _ => "DEL s:2 r:0 s:3 r:1 s:4 r:2 s:1".to_string(),
        };
        let reply = run(engine, &line);
        // RENAME of a key that another thread just removed is a legitimate
        // error; every other command here must succeed.
        if !line.starts_with("RENAME") {
            not_an_error(reply, &line);
        }
    }
}

#[test]
fn multi_key_commands_are_atomic_and_do_not_deadlock() {
    let engine = Arc::new(Engine::new(Store::new(4)));
    let torn = Arc::new(AtomicBool::new(false));
    let (done, finished) = mpsc::channel();
    for id in 0..THREADS {
        let engine = Arc::clone(&engine);
        let torn = Arc::clone(&torn);
        let done = done.clone();
        std::thread::spawn(move || {
            let outcome =
                std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| worker(&engine, id, &torn)));
            let _ = done.send(outcome.is_ok());
        });
    }
    for _ in 0..THREADS {
        match finished.recv_timeout(DEADLINE) {
            Ok(true) => {}
            Ok(false) => panic!("a worker failed; see its panic message above"),
            Err(_) => panic!("workers did not finish within {DEADLINE:?}: probable deadlock"),
        }
    }
    assert!(!torn.load(Ordering::Relaxed));

    // The store is still consistent and usable afterwards.
    run(&engine, "FLUSHALL");
    assert_eq!(run(&engine, "DBSIZE"), Resp::Integer(0));
    assert_eq!(scan_all(&engine), 0);
}
