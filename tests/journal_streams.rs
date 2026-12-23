//! The journal and the stream commands, and what a stream costs.
//!
//! A stream holds more that comes from the clock than any other type: IDs
//! made by `XADD *`, the time of every delivery, when each consumer was seen
//! and was last given something, and which idempotent IDs are still
//! remembered. Replay runs with the clock at 0, so each of those is logged
//! as what it came to (see the top of `src/commands/streams.rs`); checked
//! here is that the log and a snapshot both give back exactly the stream
//! that wrote them, and that a command which changed nothing is not logged.
//!
//! The helpers are those of `tests/journal_zsets.rs` and `tests/journal.rs`;
//! `time_of` is that of `tests/review_commands.rs`.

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
use std::time::{Duration, Instant};

struct TempDir(PathBuf);

impl TempDir {
    fn new(tag: &str) -> TempDir {
        static NEXT: AtomicU64 = AtomicU64::new(0);
        let name = format!(
            "cachyon-journal-streams-{tag}-{}-{}",
            std::process::id(),
            NEXT.fetch_add(1, Ordering::Relaxed)
        );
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

fn run(engine: &Engine, now: u64, line: &str) -> Resp {
    let args: Vec<Bytes> = line
        .split_whitespace()
        .map(|part| Bytes::copy_from_slice(part.as_bytes()))
        .collect();
    engine.execute_at(&args, now)
}

/// Everything the store holds, expired keys included, in a comparable form.
/// A stream's is all of it: nodes with their deleted slots, the index over
/// them, counters, groups, consumers, pending lists and idempotent IDs.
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

/// Compare two stores, showing where the first key that differs does.
fn assert_same_contents(
    after: &BTreeMap<Vec<u8>, (String, Option<u64>)>,
    before: &BTreeMap<Vec<u8>, (String, Option<u64>)>,
) {
    for (key, value) in before {
        let name = String::from_utf8_lossy(key);
        let Some(other) = after.get(key) else { panic!("key {name} is missing") };
        assert_eq!(other.1, value.1, "expiry of {name}");
        if other.0 != value.0 {
            let (a, b) = (other.0.as_bytes(), value.0.as_bytes());
            let at = a.iter().zip(b).position(|(x, y)| x != y).unwrap_or(a.len().min(b.len()));
            let from = at.saturating_sub(300);
            panic!(
                "key {name} differs at byte {at}:\n  left: ...{}\n right: ...{}",
                String::from_utf8_lossy(&a[from..a.len().min(at + 300)]),
                String::from_utf8_lossy(&b[from..b.len().min(at + 300)])
            );
        }
    }
    assert_eq!(after.len(), before.len());
}

/// Close `journal`, reopen `dir` and check the recovered store matches.
fn reopen_matches(dir: &Path, engine: Engine, journal: Arc<Journal>) -> Engine {
    let before = contents(&engine);
    journal.close().unwrap();
    // The directory stays locked until every handle on it is gone.
    drop((engine, journal));
    let (recovered, journal) = open(dir);
    journal.close().unwrap();
    assert_same_contents(&contents(&recovered), &before);
    recovered
}

const T: u64 = 1_700_000_000_000;

/// What every reading command says of the streams `keys`, at `now`.
fn readings(engine: &Engine, now: u64, keys: &[&str]) -> Vec<(String, Resp)> {
    let mut all = Vec::new();
    for key in keys {
        let mut lines = vec![
            format!("XINFO STREAM {key} FULL"),
            format!("XINFO STREAM {key} FULL COUNT 0"),
            format!("XINFO STREAM {key}"),
            format!("XINFO GROUPS {key}"),
            format!("XLEN {key}"),
            format!("XRANGE {key} - +"),
            format!("XREVRANGE {key} + - COUNT 700"),
            format!("XREAD COUNT 300 STREAMS {key} 0"),
            format!("XREAD STREAMS {key} +"),
            format!("TYPE {key}"),
            format!("OBJECT ENCODING {key}"),
        ];
        let groups = match run(engine, now, &format!("XINFO GROUPS {key}")) {
            Resp::Array(groups) => groups,
            other => panic!("XINFO GROUPS {key}: {other:?}"),
        };
        for group in groups {
            let Resp::Array(fields) = group else { panic!("a group is an array") };
            let Resp::Bulk(name) = &fields[1] else { panic!("a group has a name") };
            let group = String::from_utf8_lossy(name);
            lines.push(format!("XINFO CONSUMERS {key} {group}"));
            lines.push(format!("XPENDING {key} {group}"));
            lines.push(format!("XPENDING {key} {group} - + 100000"));
            lines.push(format!("XPENDING {key} {group} IDLE 50 - + 100000"));
        }
        for line in lines {
            let reply = run(engine, now, &line);
            assert!(!matches!(reply, Resp::Error(_)), "{line}: {reply:?}");
            all.push((line, reply));
        }
    }
    all
}

fn assert_same_readings(left: &[(String, Resp)], right: &[(String, Resp)]) {
    assert_eq!(left.len(), right.len());
    for ((line, a), (_, b)) in left.iter().zip(right) {
        assert_eq!(a, b, "{line}");
    }
}

/// Every stream command that writes, with the clock moving between them.
/// `(ms after T, command)`.
fn script() -> Vec<(u64, String)> {
    let mut lines: Vec<(u64, String)> = Vec::new();
    let mut add = |at: u64, line: &str| lines.push((at, line.to_string()));
    // IDs from the clock, from the last ID when the clock stands or goes back.
    add(0, "XADD s * a 1");
    add(0, "XADD s * a 2 b 3");
    add(5, "XADD s * a 3");
    add(3, "XADD s * a 4");
    add(9, "XADD s 1700000000020-* a 5");
    add(9, "XADD s 1700000000020-* a 6");
    add(9, "XADD s 1700000000030-7 a 7");
    add(40, "XADD s NOMKSTREAM * a 8");
    add(40, "XADD nokey NOMKSTREAM * a 8");
    // Trims: exact, and approximate ones that stop at a node's edge.
    for i in 0..450 {
        add(50 + i, "XADD t * n v");
    }
    add(600, "XADD t MAXLEN ~ 120 * n v");
    add(601, "XADD t MAXLEN ~ 300 LIMIT 10 * n v");
    add(602, "XTRIM t MAXLEN ~ 60");
    add(603, "XTRIM t MINID ~ 1700000000300");
    add(604, "XADD t MINID = 1700000000420 * n v");
    add(605, "XTRIM t MAXLEN 40");
    add(606, "XADD t MAXLEN ~ 10 LIMIT 0 * n v");
    add(607, "XDEL t 1700000000480-0 1700000000490-0 1-1");
    add(608, "XSETID t 1800000000000-5 ENTRIESADDED 5000 MAXDELETEDID 1700000000495-0");
    // Groups, consumers, deliveries and what is done with them.
    for i in 1..=30 {
        add(700, &format!("XADD g {i}-1 f v{i}"));
    }
    add(710, "XGROUP CREATE g one 0");
    add(710, "XGROUP CREATE g two $ ENTRIESREAD 12");
    add(710, "XGROUP CREATE made three 0 MKSTREAM");
    add(711, "XGROUP CREATECONSUMER g one idle");
    add(720, "XREADGROUP GROUP one alice COUNT 8 STREAMS g >");
    add(730, "XREADGROUP GROUP one bob COUNT 6 STREAMS g >");
    add(735, "XREADGROUP GROUP one carol COUNT 3 NOACK STREAMS g >");
    add(740, "XREADGROUP GROUP one alice COUNT 2 STREAMS g 0");
    add(745, "XREADGROUP GROUP one newcomer STREAMS g 0");
    add(750, "XACK g one 1-1 2-1 99-1");
    add(760, "XCLAIM g one dave 20 3-1 4-1 9-1");
    add(765, "XCLAIM g one dave 0 5-1 IDLE 300 RETRYCOUNT 9 JUSTID");
    add(766, "XCLAIM g one erin 0 25-1 TIME 1699999999000 FORCE LASTID 20-1");
    add(770, "XAUTOCLAIM g one frank 25 0 COUNT 3");
    add(775, "XAUTOCLAIM g one frank 0 0 COUNT 2 JUSTID");
    add(780, "XNACK g one FAIL IDS 2 6-1 7-1");
    add(781, "XNACK g one FATAL IDS 1 8-1");
    add(782, "XNACK g one SILENT IDS 1 26-1 FORCE RETRYCOUNT 4");
    add(790, "XDEL g 10-1 11-1");
    add(800, "XREADGROUP GROUP one gina CLAIM 30 COUNT 4 STREAMS g >");
    add(900, "XREADGROUP GROUP one gina CLAIM 0 STREAMS g >");
    add(905, "XGROUP SETID g two 5-1 ENTRIESREAD 5");
    add(910, "XREADGROUP GROUP two zed COUNT 10 STREAMS g >");
    add(915, "XDELEX g ACKED IDS 3 1-1 12-1 30-1");
    add(916, "XDELEX g DELREF IDS 2 13-1 14-1");
    add(917, "XACKDEL g two ACKED IDS 2 15-1 16-1");
    add(918, "XACKDEL g one KEEPREF IDS 1 17-1");
    add(920, "XTRIM g MINID 4-1 ACKED");
    add(921, "XTRIM g MAXLEN ~ 18 DELREF");
    add(925, "XGROUP DELCONSUMER g one bob");
    add(926, "XGROUP DESTROY made three");
    add(930, "XADD g MAXLEN 15 ACKED 40-1 f v");
    // Idempotent adds; what is remembered is forgotten by the clock.
    add(1000, "XADD i * a 0");
    add(1000, "XCFGSET i IDMP-DURATION 5 IDMP-MAXSIZE 3");
    add(1001, "XCFGSET i IDMP-DURATION 5 IDMP-MAXSIZE 3");
    add(1002, "XADD i IDMP p one * a 1");
    add(1003, "XADD i IDMP p one * a 1");
    add(1004, "XADD i IDMP p two * a 2");
    add(1005, "XADD i IDMPAUTO p * a 3 b 4");
    add(1006, "XADD i IDMPAUTO p * a 3 b 4");
    add(1007, "XADD i IDMP p four * a 4");
    add(1008, "XADD i IDMP q one MAXLEN ~ 100 * a 5");
    add(1009, "XIDMPRECORD i r rec 1700000001000-0");
    add(1010, "XIDMPRECORD i r rec 1700000001000-0");
    add(4000, "XADD i IDMP late x * a 6");
    // By now the first ones are too old; a write notices.
    add(7500, "XADD i IDMP p one * a 7");
    add(7600, "XADD i IDMP late x * a 8");
    add(7700, "XCFGSET i IDMP-MAXSIZE 50");
    add(7800, "XADD i IDMP late y * a 9");
    lines
}

const KEYS: [&str; 5] = ["s", "t", "g", "i", "made"];

#[test]
fn stream_writes_replay_exactly() {
    let dir = TempDir::new("replay");
    let (engine, journal) = open(dir.path());
    for (at, line) in script() {
        let reply = run(&engine, T + at, &line);
        assert!(!matches!(reply, Resp::Error(_)), "{line}: {reply:?}");
    }
    // The script did what it was meant to, in the engine that wrote it.
    assert_eq!(
        run(&engine, T, "XRANGE s - + COUNT 4"),
        run(&engine, T, "XRANGE s 1700000000000-0 1700000000005-1")
    );
    assert_eq!(run(&engine, T, "XLEN s"), Resp::Integer(8));
    assert_eq!(run(&engine, T, "EXISTS nokey"), Resp::Integer(0));
    // Three adds were refused as repeats; "p one" was taken again once
    // five seconds had gone by.
    assert_eq!(run(&engine, T, "XLEN i"), Resp::Integer(9));
    let later = T + 8_000;
    let before = readings(&engine, later, &KEYS);
    let recovered = reopen_matches(dir.path(), engine, journal);
    assert_same_readings(&before, &readings(&recovered, later, &KEYS));
}

/// The same script with a snapshot taken at every tenth of it, so that each
/// part of a stream is at some point loaded from a snapshot and then written
/// to from the log.
#[test]
fn streams_survive_snapshots_taken_anywhere() {
    let lines = script();
    for phase in 0..7 {
        let dir = TempDir::new("anywhere");
        let (engine, journal) = open(dir.path());
        for (step, (at, line)) in lines.iter().enumerate() {
            run(&engine, T + at, line);
            if step % 60 == phase * 9 || (step > 455 && step % 7 == phase) {
                journal.snapshot(engine.store()).unwrap();
            }
        }
        let later = T + 8_000;
        let before = readings(&engine, later, &KEYS);
        let recovered = reopen_matches(dir.path(), engine, journal);
        assert_same_readings(&before, &readings(&recovered, later, &KEYS));
    }
}

#[test]
fn a_snapshot_carries_the_whole_stream() {
    let dir = TempDir::new("snapshot");
    let (engine, journal) = open(dir.path());
    // Entries by the thousand, in nodes of a hundred, with fields that are
    // and are not those of their node's first entry.
    for i in 1..=5_000u64 {
        let line = match i % 7 {
            0 => format!("XADD big {i}-{} other {i} more x", i % 3),
            1 => format!("XADD big {i}-{} f", i % 3),
            _ => format!("XADD big {i}-{} f {i}", i % 3),
        };
        // An entry with an odd number of arguments is refused: skip it.
        let _ = run(&engine, T + i, &line);
    }
    // Holes inside nodes, whole nodes gone from the middle, a front that
    // starts part of the way into a node, and a last node emptied.
    for i in (1_000..2_000u64).step_by(3) {
        run(&engine, T, &format!("XDEL big {i}-{}", i % 3));
    }
    let middle: Vec<String> = (2_400..2_700u64).map(|i| format!("{i}-{}", i % 3)).collect();
    run(&engine, T, &format!("XDEL big {}", middle.join(" ")));
    run(&engine, T, "XTRIM big MINID 250");
    run(&engine, T, "XDEL big 5000-2 4999-1 4998-0");
    run(&engine, T, "XSETID big 6000-0");
    // Groups: one that read it all, one part of the way, one nowhere.
    run(&engine, T + 6_000, "XGROUP CREATE big all 0");
    run(&engine, T + 6_000, "XGROUP CREATE big part 3000 ENTRIESREAD 2900");
    run(&engine, T + 6_000, "XGROUP CREATE big none $");
    run(&engine, T + 6_001, "XGROUP CREATECONSUMER big none waiting");
    for (round, consumer) in ["ann", "ben", "cat", "dan"].iter().enumerate() {
        let at = T + 6_100 + round as u64 * 50;
        run(&engine, at, &format!("XREADGROUP GROUP all {consumer} COUNT 900 STREAMS big >"));
    }
    run(&engine, T + 6_400, "XREADGROUP GROUP part eve COUNT 40 STREAMS big >");
    run(&engine, T + 6_450, "XREADGROUP GROUP part quiet COUNT 5 NOACK STREAMS big >");
    // Deliveries out of ID order in time; released entries; a dead letter.
    run(&engine, T + 6_500, "XCLAIM big all dan 0 300-0 301-1 302-2 TIME 1 JUSTID");
    run(&engine, T + 6_510, "XCLAIM big all ann 0 2000-2 JUSTID");
    run(&engine, T + 6_520, "XNACK big all FAIL IDS 3 400-1 255-0 399-0");
    run(&engine, T + 6_530, "XNACK big all FATAL IDS 1 500-2");
    run(&engine, T + 6_540, "XREADGROUP GROUP all ben COUNT 3 STREAMS big 0");
    run(&engine, T + 6_550, "XDEL big 600-0 601-1");
    // Idempotent IDs, more than a record holds, for entries far ahead.
    run(&engine, T, "XCFGSET big IDMP-DURATION 77 IDMP-MAXSIZE 4000");
    for i in 0..2_500u64 {
        let producer = if i % 5 == 0 { "left" } else { "right" };
        run(&engine, T, &format!("XADD far {}-1 f v", 9_000_000_000_000 + i));
        run(&engine, T, &format!("XIDMPRECORD far {producer} iid{i} {}-1", 9_000_000_000_000 + i));
    }
    run(&engine, T + 7_000, "XADD far IDMPAUTO auto * f v");
    run(&engine, T + 7_000, "XADD far IDMPAUTO auto * f v");
    run(&engine, T + 7_000, "EXPIRE far 100000");

    let stats = journal.snapshot(engine.store()).unwrap();
    // Chunked: no record holds the whole stream.
    assert!(stats.records > 12, "{stats:?}");
    let later = T + 9_000;
    let before = readings(&engine, later, &["big", "far"]);
    let recovered = reopen_matches(dir.path(), engine, journal);
    assert_same_readings(&before, &readings(&recovered, later, &["big", "far"]));

    // And it goes on as the first would have: a twin that never was saved
    // is given the same commands as one loaded from the snapshot.
    let dir = TempDir::new("snapshot-twin");
    let (twin, journal) = open(dir.path());
    let lines: Vec<(u64, String)> = {
        let mut lines = Vec::new();
        for i in 1..=350u64 {
            lines.push((i, format!("XADD k {i}-1 f {i}")));
        }
        lines.push((400, "XDEL k 5-1 105-1 350-1 349-1".to_string()));
        lines.push((401, "XTRIM k MINID 20".to_string()));
        lines.push((410, "XGROUP CREATE k g 0".to_string()));
        lines.push((420, "XREADGROUP GROUP g a COUNT 50 STREAMS k >".to_string()));
        lines.push((430, "XREADGROUP GROUP g b COUNT 50 STREAMS k >".to_string()));
        lines.push((440, "XNACK k g FAIL IDS 1 30-1".to_string()));
        lines.push((450, "XCLAIM k g b 0 25-1 TIME 5 JUSTID".to_string()));
        lines.push((460, "XADD k IDMP p i * f v".to_string()));
        lines
    };
    for (at, line) in &lines {
        run(&twin, T + at, line);
    }
    journal.snapshot(twin.store()).unwrap();
    let loaded = reopen_matches(dir.path(), twin, journal);
    let plain = Engine::new(Store::new(4));
    for (at, line) in &lines {
        run(&plain, T + at, line);
    }
    for line in [
        "XADD k * f after",
        "XADD k IDMP p i * f v",
        "XADD k 9999999999999-1 f v",
        "XDEL k 348-1 347-1",
        "XREADGROUP GROUP g c CLAIM 0 COUNT 7 STREAMS k >",
        "XREADGROUP GROUP g c COUNT 500 STREAMS k >",
        "XAUTOCLAIM k g d 0 0 COUNT 20",
        "XTRIM k MAXLEN ~ 150",
        "XPENDING k g - + 1000",
        "XINFO STREAM k FULL",
        "XTRIM k MAXLEN 0",
        "XADD k 9999999999999-2 f v",
        "XINFO STREAM k FULL",
    ] {
        assert_eq!(run(&loaded, T + 500, line), run(&plain, T + 500, line), "{line}");
    }
    assert_same_contents(&contents(&loaded), &contents(&plain));
}

/// Nothing is logged for a command that changed nothing, nor for one that
/// only showed a consumer to have been there: `seen-time` is the one field
/// of a stream a restart may set back, to the last time the consumer
/// created itself, was given or claimed something, or acknowledged.
#[test]
fn a_stream_command_that_changes_nothing_is_not_logged() {
    let dir = TempDir::new("noop");
    let (engine, journal) = open(dir.path());
    run(&engine, T, "SET str v");
    for i in 1..=5 {
        run(&engine, T, &format!("XADD s {i}-1 a {i}"));
    }
    run(&engine, T, "XGROUP CREATE s g 0");
    run(&engine, T, "XREADGROUP GROUP g c COUNT 2 STREAMS s >");
    run(&engine, T, "XGROUP CREATECONSUMER s g d");
    run(&engine, T, "XGROUP CREATE s done $");
    run(&engine, T, "XGROUP CREATECONSUMER s done c");
    run(&engine, T, "XCFGSET s IDMP-DURATION 50 IDMP-MAXSIZE 60");
    run(&engine, T, "XIDMPRECORD s p i 1-1");
    let records = || journal.dir().wal().stats().records;
    let before = records();
    let state = contents(&engine);
    for line in [
        "XLEN s",
        "XRANGE s - +",
        "XREVRANGE s + - COUNT 1",
        "XREAD STREAMS s 0",
        "XREAD COUNT 1 BLOCK 5 STREAMS s 0",
        "XREAD BLOCK 5 STREAMS s $",
        "XINFO STREAM s FULL",
        "XINFO GROUPS s",
        "XINFO CONSUMERS s g",
        "XPENDING s g",
        "XPENDING s g - + 10 c",
        "XADD nokey NOMKSTREAM 1-1 a 1",
        "XADD s 1-1 a 1",
        "XADD s 9-1 a",
        "XADD str 9-1 a 1",
        "XDEL s 9-9",
        "XDEL nokey 1-1",
        "XDELEX s IDS 1 9-9",
        "XDELEX s ACKED IDS 1 1-1",
        "XTRIM s MAXLEN 100",
        "XTRIM s MAXLEN ~ 2",
        "XTRIM s MINID 1-1",
        "XTRIM nokey MAXLEN 0",
        "XACK s g 9-9 5-1",
        "XACK s nogroup 1-1",
        "XACKDEL s g IDS 1 9-9",
        "XNACK s g FAIL IDS 1 9-9",
        "XGROUP CREATE s g 0",
        "XGROUP CREATECONSUMER s g c",
        "XGROUP DELCONSUMER s g nobody",
        "XGROUP DESTROY s nogroup",
        "XGROUP CREATE nokey g 0",
        "XSETID s 0-1",
        "XCFGSET s IDMP-DURATION 0",
        "XIDMPRECORD s p i 1-1",
        "XIDMPRECORD s p i 2-1",
        "XIDMPRECORD s p other 9-9",
        "XJOURNAL CONSUMER s g intruder 5 5",
        "XINFO STREAM str",
    ] {
        let now = T + 10;
        let reply = run(&engine, now, line);
        assert_eq!(records(), before, "{line} was logged (it answered {reply:?})");
    }
    // None of them changed the stream either.
    assert_same_contents(&contents(&engine), &state);

    // A consumer that only showed itself: its `seen-time` moves, in memory.
    for line in [
        "XREADGROUP GROUP g c COUNT 1 STREAMS s 99",
        "XREADGROUP GROUP done c STREAMS s >",
        "XREADGROUP GROUP done c BLOCK 5 STREAMS s >",
        "XCLAIM s g d 99999 1-1",
        "XCLAIM s g c 0 9-9",
        "XAUTOCLAIM s g c 99999 0",
        "XAUTOCLAIM s done c 0 0",
    ] {
        run(&engine, T + 20, line);
        assert_eq!(records(), before, "{line} was logged");
    }
    assert_ne!(contents(&engine), state);
    let seen = |engine: &Engine, now: u64| match run(engine, now, "XINFO CONSUMERS s done") {
        Resp::Array(consumers) => match &consumers[0] {
            Resp::Array(fields) => fields[5].clone(),
            other => panic!("{other:?}"),
        },
        other => panic!("{other:?}"),
    };
    assert_eq!(seen(&engine, T + 100), Resp::Integer(80));
    journal.close().unwrap();
    drop((engine, journal));
    let (recovered, journal) = open(dir.path());
    assert_eq!(seen(&recovered, T + 100), Resp::Integer(100));
    assert_same_contents(&contents(&recovered), &state);

    // One that does change something is logged, once.
    let records = || journal.dir().wal().stats().records;
    for line in [
        "XADD s * a 6",
        "XDEL s 9-9 1-1",
        "XTRIM s MAXLEN 3",
        "XACK s g 2-1 9-9",
        "XGROUP CREATECONSUMER s g fresh",
        "XREADGROUP GROUP done first STREAMS s 0",
        "XSETID s 9999999999999-0",
        "XCFGSET s IDMP-DURATION 51",
        "XIDMPRECORD s p new 4-1",
    ] {
        let before = records();
        let reply = run(&recovered, T + 200, line);
        assert_eq!(records(), before + 1, "{line} answered {reply:?}");
    }
    reopen_matches(dir.path(), recovered, journal);
}

/// What the log holds for a command whose effect came from the clock or
/// from how the entries happened to be packed: replayed at clock 0 it must
/// do the same again.
#[test]
fn clock_ids_and_approximate_trims_are_logged_as_what_they_did() {
    let dir = TempDir::new("effects");
    let (engine, journal) = open(dir.path());
    assert_eq!(run(&engine, T + 7, "XADD s * a 1"), Resp::bulk("1700000000007-0"));
    assert_eq!(run(&engine, T + 7, "XADD s * a 2"), Resp::bulk("1700000000007-1"));
    assert_eq!(run(&engine, T + 9, "XADD s 1700000000008-* a 3"), Resp::bulk("1700000000008-0"));
    for i in 0..250 {
        run(&engine, T + 100 + i, "XADD s * a 4");
    }
    // 253 entries: nodes of 100, 100 and 53. `~ 50` can take only the two
    // whole nodes.
    assert_eq!(run(&engine, T + 500, "XTRIM s MAXLEN ~ 50"), Resp::Integer(200));
    assert_eq!(run(&engine, T + 500, "XLEN s"), Resp::Integer(53));
    assert_eq!(run(&engine, T + 501, "XADD s MAXLEN ~ 10 * a 5"), Resp::bulk("1700000000501-0"));
    assert_eq!(run(&engine, T + 500, "XLEN s"), Resp::Integer(54));
    run(&engine, T + 600, "XGROUP CREATE s g 0");
    run(&engine, T + 700, "XREADGROUP GROUP g c COUNT 3 STREAMS s >");
    run(&engine, T + 900, "XREADGROUP GROUP g d CLAIM 150 COUNT 2 STREAMS s >");
    let pending = run(&engine, T + 1_000, "XPENDING s g - + 10");
    let consumers = run(&engine, T + 1_000, "XINFO CONSUMERS s g");
    let entries = run(&engine, T, "XRANGE s - +");
    let recovered = reopen_matches(dir.path(), engine, journal);
    assert_eq!(run(&recovered, T + 1_000, "XPENDING s g - + 10"), pending);
    assert_eq!(run(&recovered, T + 1_000, "XINFO CONSUMERS s g"), consumers);
    assert_eq!(run(&recovered, T, "XRANGE s - +"), entries);
    // The next ID still follows the last, whatever the clock says.
    assert_eq!(run(&recovered, T, "XADD s * a 6"), Resp::bulk("1700000000501-1"));
}

// ------------------------------------------------------------------ cost

fn words(engine: &Engine, command: &[&str]) -> Resp {
    let args: Vec<Bytes> = command.iter().map(|a| Bytes::copy_from_slice(a.as_bytes())).collect();
    engine.execute_at(&args, T)
}

/// Average time of one call of `command`, over `rounds` calls.
fn time_of(engine: &Engine, command: &[&str], rounds: u32) -> Duration {
    let started = Instant::now();
    for _ in 0..rounds {
        std::hint::black_box(words(engine, command));
    }
    started.elapsed() / rounds
}

/// A read near the end of a stream of 1,000,000 entries costs what one at
/// its start does: entries are found through the ordered map of nodes, and
/// a group's pending entries through ordered maps by ID, so nothing walks
/// the stream. Scanning from the front, the far end would cost some tens of
/// thousands of times the near one.
#[test]
fn reads_do_not_depend_on_where_in_a_million_entries_they_start() {
    const ENTRIES: u64 = 1_000_000;
    let engine = Engine::new(Store::new(4));
    let started = Instant::now();
    for i in 1..=ENTRIES {
        let id = format!("{i}-0");
        words(&engine, &["XADD", "s", &id, "field", "value"]);
    }
    println!("XADD of {ENTRIES} entries: {:?} each", started.elapsed() / ENTRIES as u32);
    assert_eq!(words(&engine, &["XLEN", "s"]), Resp::Integer(ENTRIES as i64));
    // Every entry delivered to a group, shared by four consumers.
    words(&engine, &["XGROUP", "CREATE", "s", "g", "0"]);
    for round in 0..40 {
        let consumer = format!("c{}", round % 4);
        let reply = words(&engine, &["XREADGROUP", "GROUP", "g", &consumer, "COUNT", "25000", "STREAMS", "s", ">"]);
        assert!(matches!(reply, Resp::Array(_)));
    }
    assert_eq!(
        words(&engine, &["XPENDING", "s", "g", "999999", "+", "10"]),
        words(&engine, &["XPENDING", "s", "g", "999999-0", "1000000-0", "2"])
    );

    let rounds = 2_000;
    let pairs: [(&str, Vec<&str>, Vec<&str>); 9] = [
        ("XRANGE", vec!["XRANGE", "s", "5", "+", "COUNT", "10"], vec!["XRANGE", "s", "999985", "+", "COUNT", "10"]),
        ("XREVRANGE", vec!["XREVRANGE", "s", "+", "-", "COUNT", "10"], vec!["XREVRANGE", "s", "20", "-", "COUNT", "10"]),
        ("XREAD", vec!["XREAD", "COUNT", "10", "STREAMS", "s", "5"], vec!["XREAD", "COUNT", "10", "STREAMS", "s", "999985"]),
        ("XPENDING", vec!["XPENDING", "s", "g", "5", "+", "10"], vec!["XPENDING", "s", "g", "999985", "+", "10"]),
        ("XPENDING of one consumer", vec!["XPENDING", "s", "g", "5", "+", "10", "c3"], vec!["XPENDING", "s", "g", "999985", "+", "10", "c3"]),
        ("XREADGROUP history", vec!["XREADGROUP", "GROUP", "g", "c0", "COUNT", "10", "STREAMS", "s", "5"], vec!["XREADGROUP", "GROUP", "g", "c3", "COUNT", "10", "STREAMS", "s", "999900"]),
        ("XCLAIM", vec!["XCLAIM", "s", "g", "c1", "0", "7-0", "JUSTID"], vec!["XCLAIM", "s", "g", "c1", "0", "999993-0", "JUSTID"]),
        ("XAUTOCLAIM", vec!["XAUTOCLAIM", "s", "g", "c2", "0", "5", "COUNT", "10", "JUSTID"], vec!["XAUTOCLAIM", "s", "g", "c2", "0", "999985", "COUNT", "10", "JUSTID"]),
        ("XINFO STREAM", vec!["XINFO", "STREAM", "s"], vec!["XINFO", "STREAM", "s"]),
    ];
    for (name, head, tail) in &pairs {
        for command in [head, tail] {
            let reply = words(&engine, command);
            assert!(matches!(&reply, Resp::Array(items) if !items.is_empty()), "{command:?}: {reply:?}");
        }
        let head_time = time_of(&engine, head, rounds);
        let tail_time = time_of(&engine, tail, rounds);
        println!("{name}: near the start {head_time:?}, near the end {tail_time:?}");
        assert!(
            tail_time < head_time * 50 + Duration::from_micros(50),
            "{name}: {tail_time:?} near the end, {head_time:?} near the start"
        );
        assert!(
            head_time < tail_time * 50 + Duration::from_micros(50),
            "{name}: {head_time:?} near the start, {tail_time:?} near the end"
        );
    }

    // What does not depend on the length at all, against a short stream.
    for i in 1..=100u64 {
        let id = format!("{i}-0");
        words(&engine, &["XADD", "short", &id, "field", "value"]);
    }
    words(&engine, &["XGROUP", "CREATE", "short", "g", "0"]);
    words(&engine, &["XREADGROUP", "GROUP", "g", "c0", "STREAMS", "short", ">"]);
    let mut next = ENTRIES;
    let mut timed = |key: &str, what: &dyn Fn(&str, u64) -> Vec<String>| {
        let started = Instant::now();
        for _ in 0..rounds {
            next += 1;
            let command = what(key, next);
            let command: Vec<&str> = command.iter().map(String::as_str).collect();
            std::hint::black_box(words(&engine, &command));
        }
        started.elapsed() / rounds
    };
    type Maker = Box<dyn Fn(&str, u64) -> Vec<String>>;
    let line = |text: String| text.split(' ').map(str::to_string).collect::<Vec<_>>();
    let cases: Vec<(&str, Maker)> = vec![
        ("XLEN", Box::new(move |key, _| line(format!("XLEN {key}")))),
        ("XADD", Box::new(move |key, n| line(format!("XADD {key} {n}-0 field value")))),
        // Add one, drop the oldest: the front is trimmed in place.
        ("XADD MAXLEN", Box::new(move |key, n| line(format!("XADD {key} MAXLEN 100 {n}-0 field value")))),
        ("XADD and XDEL", Box::new(move |key, n| line(format!("XDEL {key} {}-0", n - 2_000 - ENTRIES / 2)))),
        ("XACK", Box::new(move |key, n| line(format!("XACK {key} g {}-0", n - ENTRIES - 6_000)))),
    ];
    for (name, what) in &cases {
        // The long stream second, so that `XADD MAXLEN 100` cuts it down
        // only after it has been measured at full length by the others.
        let (short, long) = if *name == "XADD MAXLEN" {
            let long = timed("s2", what);
            (timed("short", what), long)
        } else {
            let short = timed("short", what);
            (short, timed("s", what))
        };
        println!("{name}: on 100 entries {short:?}, on {ENTRIES} {long:?}");
        assert!(
            long < short * 50 + Duration::from_micros(50),
            "{name}: {long:?} on the long stream, {short:?} on the short one"
        );
    }
    assert!(matches!(words(&engine, &["XLEN", "s"]), Resp::Integer(n) if n > 900_000));
}

/// Stream commands inside a transaction: IDs made by the clock, deliveries
/// and claims are logged in the transaction's one record as what they came
/// to, and the reopened store is identical.
#[test]
fn a_transaction_of_stream_commands_is_one_record_and_replays_exactly() {
    let dir = TempDir::new("transaction");
    let (engine, journal) = open(dir.path());
    run(&engine, T, "XADD s 1-1 a 1");
    run(&engine, T, "XADD s 1-2 a 2");
    run(&engine, T, "XGROUP CREATE s g 0");
    run(&engine, T + 1, "XREADGROUP GROUP g old COUNT 1 STREAMS s >");
    let records = || journal.dir().wal().stats().records;
    let before = records();
    let queue: Vec<Vec<Bytes>> = [
        "XADD s * a 3",
        "XADD t * b 1",
        "XADD s MAXLEN ~ 1000 * a 4",
        "XREADGROUP GROUP g c COUNT 2 STREAMS s >",
        "XCLAIM s g c 0 1-1",
        "XAUTOCLAIM s g d 0 0 COUNT 1",
        "XGROUP CREATE t h $",
        "XADD t * b 2",
        "XREADGROUP GROUP h c STREAMS t >",
        "XACK s g 1-2",
        "XDEL s 1-1",
        "XLEN s",
        // Fails, and changes nothing.
        "XADD s 0-1 a 0",
    ]
    .iter()
    .map(|line| line.split_whitespace().map(|part| Bytes::copy_from_slice(part.as_bytes())).collect())
    .collect();
    let (reply, ticket) = engine.exec_at(&queue, &mut Vec::new(), |_| None, T + 50);
    if let Some(ticket) = ticket {
        journal.wait_blocking(ticket);
    }
    let Resp::Array(replies) = reply else { panic!("{reply:?}") };
    assert_eq!(replies.len(), 13);
    assert_eq!(replies[0], Resp::bulk(format!("{}-0", T + 50)));
    assert_eq!(replies[11], Resp::Integer(3));
    assert!(matches!(replies[12], Resp::Error(_)));
    assert_eq!(records(), before + 1, "a transaction is one record");
    let keys = ["s", "t"];
    let read = readings(&engine, T + 60, &keys);
    let recovered = reopen_matches(dir.path(), engine, journal);
    assert_same_readings(&readings(&recovered, T + 60, &keys), &read);
}
