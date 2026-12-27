//! The journal and the array commands.
//!
//! What `ARINFO` says of an array depends on the order of the writes that
//! made it, not only on what it holds: a slice that turned dense stays
//! dense when most of it is deleted, a directory that grew large stays
//! large. Every array command is logged as itself, so a replay walks the
//! same road; a snapshot has to write the layout down, since loading the
//! elements one after another would lay them out anew. Checked here is
//! that both give back exactly the array that wrote them, and that a
//! command which changed nothing is not logged.
//!
//! The helpers are those of `tests/journal_streams.rs`.

use bytes::Bytes;
use cachyon::engine::Engine;
use cachyon::journal::Journal;
use cachyon::persist::FsyncPolicy;
use cachyon::resp::Resp;
use cachyon::store::Store;
use std::collections::BTreeMap;
use std::fs;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Arc;

struct TempDir(PathBuf);

impl TempDir {
    fn new(tag: &str) -> TempDir {
        static NEXT: AtomicU64 = AtomicU64::new(0);
        let name =
            format!("cachyon-journal-arrays-{tag}-{}-{}", std::process::id(), NEXT.fetch_add(1, Ordering::Relaxed));
        let path = std::env::temp_dir().join(name);
        let _ = fs::remove_dir_all(&path);
        TempDir(path)
    }

    fn path(&self) -> &Path {
        &self.0
    }
}

impl Drop for TempDir {
    fn drop(&mut self) {
        let _ = fs::remove_dir_all(&self.0);
    }
}

/// An engine journaled to `dir`, with whatever `dir` held recovered.
fn open(dir: &Path) -> (Engine, Arc<Journal>) {
    let mut engine = Engine::new(Store::new(4));
    let (journal, _) = Journal::open(&engine, dir, FsyncPolicy::EverySec, 0).unwrap();
    engine.set_journal(Arc::clone(&journal));
    (engine, journal)
}

const T: u64 = 1_700_000_000_000;

fn run(engine: &Engine, line: &str) -> Resp {
    let args: Vec<Bytes> = line.split_whitespace().map(|part| Bytes::copy_from_slice(part.as_bytes())).collect();
    engine.execute_at(&args, T)
}

/// Everything the store holds in a comparable form. An array's is all of
/// it: every slice as it is laid out, and the directory.
fn contents(engine: &Engine) -> BTreeMap<Vec<u8>, (String, Option<u64>)> {
    let store = engine.store();
    let mut all = BTreeMap::new();
    for index in 0..store.shard_count() {
        let shard = store.lock_shard(index);
        for (key, value, expiry) in shard.iter_all() {
            all.insert(key.to_vec(), (format!("{value:?}"), expiry));
        }
    }
    all
}

/// What the reading commands say of the arrays `keys`.
fn readings(engine: &Engine, keys: &[&str]) -> Vec<(String, Resp)> {
    let mut all = Vec::new();
    for key in keys {
        for line in [
            format!("TYPE {key}"),
            format!("ARINFO {key} FULL"),
            format!("DUMP {key}"),
            format!("ARLEN {key}"),
            format!("ARCOUNT {key}"),
            format!("ARNEXT {key}"),
            format!("ARSCAN {key} 0 18446744073709551614"),
            format!("ARLASTITEMS {key} 30"),
            format!("AROP {key} 0 18446744073709551614 SUM"),
        ] {
            all.push((line.clone(), run(engine, &line)));
        }
    }
    all
}

/// Close `journal`, reopen `dir` and check the recovered store is the same,
/// to the eye of the commands and inside.
fn reopen_matches(dir: &Path, engine: Engine, journal: Arc<Journal>, keys: &[&str]) -> Engine {
    let before = contents(&engine);
    let read = readings(&engine, keys);
    journal.close().unwrap();
    // The directory stays locked until every handle on it is gone.
    drop((engine, journal));
    let (recovered, journal) = open(dir);
    journal.close().unwrap();
    let after = contents(&recovered);
    for (key, value) in &before {
        let name = String::from_utf8_lossy(key);
        let Some(other) = after.get(key) else { panic!("key {name} is missing") };
        assert_eq!(other.1, value.1, "expiry of {name}");
        if other.0 != value.0 {
            let (a, b) = (other.0.as_bytes(), value.0.as_bytes());
            let at = a.iter().zip(b).position(|(x, y)| x != y).unwrap_or(a.len().min(b.len()));
            let from = at.saturating_sub(200);
            panic!(
                "key {name} differs at byte {at}:\n recovered: ...{}\n   written: ...{}",
                String::from_utf8_lossy(&a[from..a.len().min(at + 200)]),
                String::from_utf8_lossy(&b[from..b.len().min(at + 200)])
            );
        }
    }
    assert_eq!(after.len(), before.len());
    for ((line, a), (_, b)) in read.iter().zip(&readings(&recovered, keys)) {
        assert_eq!(a, b, "{line}");
    }
    recovered
}

const KEYS: [&str; 8] = ["sparse", "dense", "kept", "far", "ring", "cursor", "kinds", "rand"];

/// Array writes whose order shows in the layout, then a long run of
/// arbitrary ones.
fn script() -> Vec<String> {
    let mut lines: Vec<String> = Vec::new();
    let mut add = |line: &str| lines.push(line.to_string());
    // Sparse slices with room for 4, 8, 10 and, once dense, 5.
    add("ARSET sparse 0 a b c");
    add("ARSET sparse 4096 a b c d e");
    add("ARSET sparse 8192 a b c d e f g h i");
    add("ARSET sparse 12288 1 2 3 4 5 6 7 8 9 10 11 12 13 14 15 16 17 18 19 20");
    add("ARDELRANGE sparse 12291 12400");
    add("ARSET sparse 12300 x");
    // Dense windows: grown upwards, downwards, by a run, and to the slice's end.
    add("ARSET dense 100 1 2 3 4 5 6 7 8 9 10");
    add("ARSET dense 110 11");
    add("ARSET dense 90 low");
    add("ARSET dense 4100 v");
    add("ARSET dense 4130 v");
    add("ARSET dense 4096 1 2 3 4 5 6 7 8 9 10");
    add("ARSET dense 12280 1 2 3 4 5 6 7 8 9 10 11 12 13 14 15 16 17 18 19 20");
    add("ARMSET dense 20000 a 20002 b 20004 c 20006 d 20008 e 20010 f 20012 g 20014 h 20016 i 20018 j 20020 k 20001 l");
    // A dense slice that keeps its window with little in it, one that a
    // range reaching it turned sparse, and one that outgrew staying.
    add("ARSET kept 0 1 2 3 4 5 6 7 8 9 10 11 12");
    add("ARDELRANGE kept 2 30");
    add("ARSET kept 4096 1 2 3 4 5 6 7 8 9 10 11 12");
    add("ARDELRANGE kept 4098 4200");
    add("ARSET kept 4140 v");
    add("ARSET kept 8192 1 2 3 4 5 6 7 8 9 10 11 12");
    add("ARDELRANGE kept 8194 8300");
    add("ARSET kept 8240 v");
    add("ARDELRANGE kept 8290 8291");
    // Directories: flat ones that grew and shrank, and the other kind.
    add("ARSET far 0 v");
    add("ARSET far 4096000 v");
    add("ARDEL far 4096000");
    add("ARSET far 40960 v");
    add("ARSET cursor 8388608 v");
    add("ARDEL cursor 8388608");
    add("ARMSET cursor 0 a 100000000000 b 200000000000 c 300000000000 d 400000000000 e 18446744073709551614 f");
    add("ARDELRANGE cursor 1 400000000000");
    add("ARSEEK cursor 18446744073709551615");
    // Rings: filled, wrapped, cut down and made larger.
    add("ARRING ring 5 a b c");
    add("ARRING ring 5 d e f g");
    add("ARRING ring 3 h");
    add("ARRING ring 8 i j");
    add("ARINSERT ring k l m n o p q r s t u v w x y z");
    add("ARSEEK ring 7");
    add("ARRING ring 12 0 1");
    add("ARDEL ring 3");
    add("ARRING ring 6 last");
    // Values of every kind.
    add("ARSET kinds 0 1 -1 2305843009213693951 2305843009213693952 9223372036854775807 007 +5 -0");
    add("ARSET kinds 10 1.5 -0.0 0.1 1.0 1e5 12302.0464 0.30000000000000004 1.50 .5 inf nan");
    add("ARSET kinds 30 short sevenby eightbyt longer-than-any-of-the-others-and-more");
    add("ARINSERT kinds first");
    add("ARSEEK kinds 5000");
    add("ARINSERT kinds 2.25 text 77");
    // Arbitrary writes, on indexes that meet often.
    let mut state: u64 = 0x9e37_79b9_7f4a_7c15;
    let mut random = |below: u64| {
        state = state.wrapping_mul(6364136223846793005).wrapping_add(1442695040888963407);
        (state >> 33) % below
    };
    for step in 0..1500 {
        let index = match random(10) {
            0..=4 => random(48),
            5..=6 => 4080 + random(40),
            7 => random(20000),
            8 => 8384500 + random(20),
            _ => [0, 4095, 4096, 8388607, 8388608, 1 << 32, 1 << 63, u64::MAX - 1][random(8) as usize],
        };
        let count = [1, 1, 1, 2, 3, 7, 12, 30][random(8) as usize];
        let values: Vec<String> = (0..count).map(|at| format!("v{step}.{at}")).collect();
        let line = match random(12) {
            0..=3 if u64::MAX - 1 - index >= count => format!("ARSET rand {index} {}", values.join(" ")),
            0..=3 => format!("ARSET rand {index} one"),
            4 => format!("ARMSET rand {index} a {} b 7 {step}", index / 2),
            5 => format!("ARDEL rand {index} {} {}", index + 1, random(48)),
            6 => format!("ARDELRANGE rand {index} {}", index.saturating_add(random(60)).min(u64::MAX - 1)),
            7 => format!("ARDELRANGE rand {} {index}", index.saturating_sub(random(5000))),
            8 => format!("ARSEEK rand {index}"),
            9 if index < 20000 => format!("ARRING rand {} {}", index + 1, values.join(" ")),
            _ => format!("ARINSERT rand {}", values.join(" ")),
        };
        add(&line);
    }
    lines
}

/// The script does what it is here for: the layouts it means to make are
/// those the replay and the snapshot are then held to.
fn assert_layouts(engine: &Engine) {
    let info = |key: &str| -> BTreeMap<String, String> {
        let fields = match run(engine, &format!("ARINFO {key} FULL")) {
            Resp::Map(fields) | Resp::Array(fields) => fields,
            other => panic!("ARINFO {key}: {other:?}"),
        };
        let text = |resp: &Resp| match resp {
            Resp::Bulk(text) | Resp::Double(text) | Resp::BigNumber(text) => String::from_utf8_lossy(text).into_owned(),
            Resp::Integer(n) => n.to_string(),
            other => panic!("{other:?}"),
        };
        fields.chunks(2).map(|pair| (text(&pair[0]), text(&pair[1]))).collect()
    };
    let sparse = info("sparse");
    assert_eq!((&sparse["sparse-slices"][..], &sparse["dense-slices"][..]), ("4", "0"));
    // Room for 4, 8, 10 and 5.
    assert_eq!(sparse["avg-sparse-size"], "6.75");
    let kept = info("kept");
    // The first is dense with two elements, the second with three, the
    // third went sparse when a range reached it.
    assert_eq!((&kept["dense-slices"][..], &kept["sparse-slices"][..]), ("2", "1"));
    assert_eq!((&kept["avg-dense-size"][..], &kept["avg-sparse-size"][..]), ("40", "5"));
    let far = info("far");
    assert_eq!((&far["slices"][..], &far["directory-size"][..]), ("2", "16"));
    let cursor = info("cursor");
    // Six blocks of slices once, which the directory keeps the room of.
    assert_eq!((&cursor["super-dir-entries"][..], &cursor["directory-size"][..]), ("2", "8"));
    assert_eq!(run(engine, "ARNEXT cursor"), Resp::Null);
    assert_eq!(run(engine, "ARLEN ring"), Resp::Integer(6));
}

#[test]
fn array_writes_replay_exactly() {
    let dir = TempDir::new("replay");
    let (engine, journal) = open(dir.path());
    for line in script() {
        let reply = run(&engine, &line);
        // The arbitrary ones may ask for what cannot be done.
        assert!(line.contains(" rand ") || !matches!(reply, Resp::Error(_)), "{line}: {reply:?}");
    }
    assert_layouts(&engine);
    let recovered = reopen_matches(dir.path(), engine, journal, &KEYS);
    assert_layouts(&recovered);
}

/// A snapshot alone: nothing is left in the log to replay, so the layout
/// is what the snapshot wrote of it.
#[test]
fn a_snapshot_carries_the_layout() {
    let dir = TempDir::new("snapshot");
    let (engine, journal) = open(dir.path());
    for line in script() {
        run(&engine, &line);
    }
    run(&engine, "COPY kept copied");
    run(&engine, &format!("PEXPIREAT dense {}", T + 100_000));
    journal.snapshot(engine.store()).unwrap();
    let keys = [&KEYS[..], &["copied"]].concat();
    let recovered = reopen_matches(dir.path(), engine, journal, &keys);
    assert_layouts(&recovered);
    // Loaded from the snapshot as it was, where a RESTORE lays out anew.
    let Resp::Bulk(payload) = run(&recovered, "DUMP kept") else { panic!("DUMP") };
    let restore: Vec<Bytes> = vec!["RESTORE".into(), "restored".into(), "0".into(), payload];
    assert_eq!(recovered.execute_at(&restore, T), Resp::Simple("OK".into()));
    assert_eq!(run(&recovered, "ARSCAN restored 0 99999"), run(&recovered, "ARSCAN kept 0 99999"));
    assert_ne!(run(&recovered, "ARINFO restored FULL"), run(&recovered, "ARINFO kept FULL"));
    assert_eq!(run(&recovered, "ARINFO copied FULL"), run(&recovered, "ARINFO kept FULL"));
}

/// The same script with snapshots taken along the way, so that an array is
/// at some point loaded from a snapshot and then written to from the log.
#[test]
fn arrays_survive_snapshots_taken_anywhere() {
    let lines = script();
    for phase in 0..6 {
        let dir = TempDir::new("anywhere");
        let (engine, journal) = open(dir.path());
        for (step, line) in lines.iter().enumerate() {
            run(&engine, line);
            if step % 170 == phase * 31 {
                journal.snapshot(engine.store()).unwrap();
            }
        }
        let recovered = reopen_matches(dir.path(), engine, journal, &KEYS);
        assert_layouts(&recovered);
    }
}

#[test]
fn an_array_command_that_changes_nothing_is_not_logged() {
    let dir = TempDir::new("noop");
    let (engine, journal) = open(dir.path());
    run(&engine, "SET str v");
    run(&engine, "ARSET a 0 1 2 3 4 5 6 7 8 9 10 11 12");
    run(&engine, "ARSEEK a 4");
    let records = || journal.dir().wal().stats().records;
    let before = records();
    let state = contents(&engine);
    for line in [
        "ARGET a 0",
        "ARMGET a 0 1 99",
        "ARGETRANGE a 0 20",
        "ARLEN a",
        "ARCOUNT a",
        "ARNEXT a",
        "ARINFO a FULL",
        "ARSCAN a 0 99",
        "ARGREP a - + MATCH 1",
        "AROP a 0 99 SUM",
        "ARLASTITEMS a 3",
        "ARSEEK a 4",
        "ARSEEK nokey 4",
        "ARDEL a 99 100",
        "ARDEL nokey 0",
        "ARDELRANGE nokey 0 9",
        "ARSET a x v",
        "ARSET a 18446744073709551614 v w",
        "ARMSET a 0 v x w",
        "ARSET str 0 v",
        "ARINSERT str v",
        "ARRING a 0 v",
        "ARRING str 3 v",
        "ARDEL str 0",
        "ARDELRANGE a 0",
    ] {
        run(&engine, line);
        assert_eq!(records(), before, "{line} was logged");
    }
    assert_eq!(contents(&engine), state);
    // Each of these does change something, if only the layout.
    for line in ["ARSET a 0 1", "ARSEEK a 5", "ARDEL a 11", "ARINSERT a v", "ARRING a 13 v"] {
        let before = records();
        run(&engine, line);
        assert_eq!(records(), before + 1, "{line} was not logged");
    }
    reopen_matches(dir.path(), engine, journal, &["a"]);
}

/// `ARDELRANGE` looks over every slice its ranges reach, and turns a wide
/// dense one with little in it sparse even when it removes nothing from
/// it. That is a change to replay.
#[test]
fn a_range_that_removes_nothing_can_still_change_the_layout() {
    let dir = TempDir::new("settle");
    let (engine, journal) = open(dir.path());
    run(&engine, "ARSET a 0 1 2 3 4 5 6 7 8 9 10 11 12");
    run(&engine, "ARDELRANGE a 3 30");
    run(&engine, "ARSET a 40 v");
    let dense = run(&engine, "ARINFO a FULL");
    assert_eq!(run(&engine, "ARDEL a 50"), Resp::Integer(0));
    assert_eq!(run(&engine, "ARINFO a FULL"), dense);
    assert_eq!(run(&engine, "ARDELRANGE a 50 60"), Resp::Integer(0));
    assert_ne!(run(&engine, "ARINFO a FULL"), dense);
    assert_eq!(run(&engine, "ARSET a 41 w"), Resp::Integer(1));
    reopen_matches(dir.path(), engine, journal, &["a"]);
}

#[test]
fn a_transaction_of_array_commands_replays_exactly() {
    let dir = TempDir::new("multi");
    let (engine, journal) = open(dir.path());
    run(&engine, "ARSET a 5 x");
    let queue: Vec<Vec<Bytes>> = [
        "ARSET a 0 1 2 3 4 5 6 7 8 9 10 11 12",
        "ARDELRANGE a 2 11",
        "ARINSERT a p q",
        "ARRING b 4 a b c d e f",
        "ARSEEK a 9000",
        "ARINSERT a far",
        "ARGETRANGE a 0 3",
    ]
    .iter()
    .map(|line| line.split_whitespace().map(|part| Bytes::copy_from_slice(part.as_bytes())).collect())
    .collect();
    let records = || journal.dir().wal().stats().records;
    let before = records();
    let (reply, ticket) = engine.exec_at(&queue, &mut Vec::new(), |_| None, T);
    if let Some(ticket) = ticket {
        journal.wait_blocking(ticket);
    }
    let Resp::Array(replies) = reply else { panic!("{reply:?}") };
    assert_eq!(replies[2], Resp::Integer(1));
    assert_eq!(replies[5], Resp::Integer(9000));
    assert_eq!(records(), before + 1, "a transaction is one record");
    reopen_matches(dir.path(), engine, journal, &["a", "b"]);
}
