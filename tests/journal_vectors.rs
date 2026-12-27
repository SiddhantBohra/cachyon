//! The journal and the vector set commands (`VADD`, `VREM`, `VSETATTR`).
//!
//! A vector set is deterministic (its level generator is seeded the same
//! and saved with the set), so writes are logged as themselves; a snapshot
//! writes the vectors, attributes, links, free slots and generator state
//! directly. Checked here is that replay, snapshots and transactions all
//! yield an identical `VectorSet` (ignoring `vset-uid`, which `PartialEq`
//! does), and that reads, no-ops and errors write no WAL record.

use bytes::Bytes;
use cachyon::engine::Engine;
use cachyon::journal::Journal;
use cachyon::persist::FsyncPolicy;
use cachyon::resp::Resp;
use cachyon::store::Store;
use cachyon::transaction::Turn;
use cachyon::value::ValueRef;
use cachyon::vector::VectorSet;
use std::collections::BTreeMap;
use std::fs;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Arc;

struct TempDir(PathBuf);

impl TempDir {
    fn new(tag: &str) -> TempDir {
        static NEXT: AtomicU64 = AtomicU64::new(0);
        let name = format!(
            "cachyon-journal-vectors-{tag}-{}-{}",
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

fn run_args(engine: &Engine, now: u64, args: &[Bytes]) -> Resp {
    engine.execute_at(args, now)
}

fn fp32(values: &[f32]) -> Bytes {
    Bytes::from(values.iter().flat_map(|v| v.to_le_bytes()).collect::<Vec<u8>>())
}

#[derive(Debug, PartialEq)]
enum Entry {
    VectorSet(VectorSet),
    Other(String),
}

type Contents = BTreeMap<Vec<u8>, (Entry, Option<u64>)>;

fn contents(engine: &Engine) -> Contents {
    let store = engine.store();
    let mut all = BTreeMap::new();
    for index in 0..store.shard_count() {
        let shard = store.lock_shard(index);
        for (key, value, expiry) in shard.iter_all() {
            let entry = match value {
                ValueRef::VectorSet(set) => {
                    set.check().unwrap();
                    Entry::VectorSet((*set).clone())
                }
                other => Entry::Other(format!("{other:?}")),
            };
            all.insert(key.to_vec(), (entry, expiry));
        }
    }
    all
}

fn reopen_matches(dir: &Path, engine: Engine, journal: Arc<Journal>) -> Engine {
    let before = contents(&engine);
    journal.close().unwrap();
    drop((engine, journal));
    let (recovered, journal) = open(dir);
    journal.close().unwrap();
    assert_eq!(contents(&recovered), before);
    recovered
}

const T: u64 = 1_700_000_000_000;

#[test]
fn vector_set_writes_replay_exactly() {
    let dir = TempDir::new("replay");
    let (engine, journal) = open(dir.path());
    for line in [
        "VADD q8 VALUES 3 1 2 3 a",
        "VADD q8 VALUES 3 3 2 1 b SETATTR {\"k\":1}",
        "VADD q8 VALUES 3 -1 0 1 c EF 50",
        "VADD q8 VALUES 3 0 1 2 a",
        "VSETATTR q8 a {\"a\":true}",
        "VSETATTR q8 b {\"k\":2}",
        "VREM q8 c",
        "VADD f32 VALUES 3 1 2 3 x NOQUANT M 8",
        "VADD f32 VALUES 3 4 5 6 y NOQUANT M 8 SETATTR {\"tag\":\"hi\"}",
        "VSETATTR f32 y {}",
        "VADD bin VALUES 4 1 -2 3 -4 p BIN",
        "VADD bin VALUES 4 -1 2 -3 4 q BIN",
        "VADD proj REDUCE 2 VALUES 4 1 2 3 4 r NOQUANT",
        "VADD proj REDUCE 2 VALUES 4 4 3 2 1 s NOQUANT",
        "VADD tmp VALUES 2 1 0 only",
        "VREM tmp only",
        "EXPIRE q8 100",
    ] {
        let reply = run(&engine, T, line);
        assert!(!matches!(reply, Resp::Error(_)), "{line}: {reply:?}");
    }
    // FP32 binary payload and clearing attributes with an empty string.
    assert!(!matches!(
        run_args(
            &engine,
            T,
            &[
                Bytes::from("VADD"),
                Bytes::from("f32"),
                Bytes::from("FP32"),
                fp32(&[0.5, -0.5, 1.5]),
                Bytes::from("z"),
                Bytes::from("NOQUANT"),
                Bytes::from("M"),
                Bytes::from("8"),
            ],
        ),
        Resp::Error(_)
    ));
    assert_eq!(
        run_args(
            &engine,
            T,
            &[Bytes::from("VSETATTR"), Bytes::from("q8"), Bytes::from("b"), Bytes::from("")],
        ),
        Resp::Integer(1)
    );
    assert_eq!(run(&engine, T, "EXISTS tmp"), Resp::Integer(0));
    assert_eq!(run(&engine, T, "VCARD q8"), Resp::Integer(2));
    assert_eq!(run(&engine, T, "VGETATTR q8 b"), Resp::Null);

    let recovered = reopen_matches(dir.path(), engine, journal);
    assert_eq!(run(&recovered, T, "TTL q8"), Resp::Integer(100));
    assert_eq!(run(&recovered, T, "VDIM proj"), Resp::Integer(2));
    assert_eq!(run(&recovered, T, "VGETATTR q8 a"), Resp::bulk("{\"a\":true}"));
    assert_eq!(run(&recovered, T, "VGETATTR q8 b"), Resp::Null);
    assert_eq!(run(&recovered, T, "EXISTS tmp"), Resp::Integer(0));
    assert_eq!(run(&recovered, T, "VISMEMBER f32 z"), Resp::Integer(1));
}

#[test]
fn vector_set_commands_that_change_nothing_are_not_logged() {
    let dir = TempDir::new("noop");
    let (engine, journal) = open(dir.path());
    run(&engine, T, "VADD v VALUES 3 1 2 3 a SETATTR {\"n\":1}");
    run(&engine, T, "VADD v VALUES 3 3 2 1 b");
    run(&engine, T, "SET s hello");
    let records = || journal.dir().wal().stats().records;
    let before = records();
    for line in [
        // Reads.
        "VCARD v",
        "VCARD missing",
        "VDIM v",
        "VEMB v a",
        "VEMB v a RAW",
        "VEMB v nope",
        "VISMEMBER v a",
        "VISMEMBER v nope",
        "VISMEMBER missing a",
        "VGETATTR v a",
        "VGETATTR v b",
        "VGETATTR missing a",
        "VINFO v",
        "VINFO missing",
        "VLINKS v a",
        "VLINKS v a WITHSCORES",
        "VLINKS missing a",
        "VRANDMEMBER v",
        "VRANDMEMBER v 2",
        "VRANDMEMBER v -3",
        "VRANDMEMBER v 0",
        "VRANDMEMBER missing",
        "VRANGE v - +",
        "VRANGE missing - +",
        "VSIM v ELE a WITHSCORES WITHATTRIBS TRUTH",
        "VSIM missing VALUES 3 1 2 3",
        // Writes with nothing to do.
        "VREM missing a",
        "VREM v nope",
        "VSETATTR missing a {}",
        "VSETATTR v nope {}",
        // Errors.
        "VDIM missing",
        "VADD v VALUES 2 1 2 bad",
        "VADD v VALUES 3 1 2 3 bad NOQUANT",
        "VADD v VALUES 3 1 2 3 bad M 8",
        "VADD v REDUCE 2 VALUES 3 1 2 3 bad",
        "VADD v VALUES 3 1 2 3 bad EF 0",
        "VADD v VALUES 3 1 2 3 bad M 3",
        "VADD v VALUES 3 1 2 3 bad BOGUS",
        "VADD s VALUES 3 1 2 3 bad",
        "VREM s a",
        "VSETATTR s a {}",
        "VCARD s",
        "VSIM s ELE a",
    ] {
        run(&engine, T, line);
        assert_eq!(records(), before, "{line}");
    }
    // Each real mutation appends one record.
    for (logged, line) in [
        "VADD v VALUES 3 1 0 1 c",
        "VADD v VALUES 3 0 1 1 c",
        "VSETATTR v c {\"x\":1}",
        "VREM v c",
    ]
    .into_iter()
    .enumerate()
    {
        run(&engine, T, line);
        assert_eq!(records(), before + logged as u64 + 1, "{line}");
    }
    reopen_matches(dir.path(), engine, journal);
}

#[test]
fn snapshot_carries_the_whole_vector_set() {
    let dir = TempDir::new("snapshot");
    let twin_dir = TempDir::new("twin");
    let (engine, journal) = open(dir.path());
    let (twin, twin_journal) = open(twin_dir.path());

    let apply = |args: Vec<Bytes>| {
        assert!(!matches!(run_args(&engine, T, &args), Resp::Error(_)));
        assert!(!matches!(run_args(&twin, T, &args), Resp::Error(_)));
    };
    let mut state = 42u64;
    let mut next_vec = |dim: usize| -> Vec<f32> {
        (0..dim)
            .map(|_| {
                state = state.wrapping_mul(6364136223846793005).wrapping_add(1442695040888963407);
                ((state >> 40) as f32 / (1u64 << 24) as f32) * 2.0 - 1.0
            })
            .collect()
    };

    for (key, quant, m, dim, count) in [
        ("f32", "NOQUANT", "6", 8, 80),
        ("q8", "Q8", "8", 12, 100),
        ("bin", "BIN", "6", 70, 60),
    ] {
        for i in 0..count {
            let mut args = vec![
                Bytes::from("VADD"),
                Bytes::from(key),
                Bytes::from("FP32"),
                fp32(&next_vec(dim)),
                Bytes::from(format!("e{i}")),
                Bytes::from(quant),
                Bytes::from("M"),
                Bytes::from(m),
                Bytes::from("EF"),
                Bytes::from("40"),
            ];
            if i % 3 == 0 {
                args.push(Bytes::from("SETATTR"));
                args.push(Bytes::from(format!("{{\"i\":{i}}}")));
            }
            apply(args);
        }
        // Create free slots and relink paths.
        for i in (0..count).step_by(4) {
            apply(vec![Bytes::from("VREM"), Bytes::from(key), Bytes::from(format!("e{i}"))]);
        }
    }
    apply(vec![Bytes::from("EXPIRE"), Bytes::from("q8"), Bytes::from("500")]);
    apply(vec![
        Bytes::from("VADD"),
        Bytes::from("proj"),
        Bytes::from("REDUCE"),
        Bytes::from("3"),
        Bytes::from("FP32"),
        fp32(&next_vec(6)),
        Bytes::from("p1"),
        Bytes::from("NOQUANT"),
    ]);

    journal.snapshot(engine.store()).unwrap();
    let recovered = reopen_matches(dir.path(), engine, journal);
    assert_eq!(contents(&recovered), contents(&twin));

    // Reopen with live journal and keep mutating both; RNG state and free
    // slots must keep them identical.
    drop(recovered);
    let (recovered, journal) = open(dir.path());
    for (key, quant, m, dim) in [("f32", "NOQUANT", "6", 8), ("q8", "Q8", "8", 12), ("bin", "BIN", "6", 70)] {
        let v = fp32(&next_vec(dim));
        let args = vec![
            Bytes::from("VADD"),
            Bytes::from(key),
            Bytes::from("FP32"),
            v,
            Bytes::from("after"),
            Bytes::from(quant),
            Bytes::from("M"),
            Bytes::from(m),
        ];
        assert!(!matches!(run_args(&recovered, T, &args), Resp::Error(_)));
        assert!(!matches!(run_args(&twin, T, &args), Resp::Error(_)));
    }
    assert_eq!(contents(&recovered), contents(&twin));
    twin_journal.close().unwrap();
    journal.close().unwrap();
}

#[test]
fn vector_sets_survive_snapshots_taken_anywhere() {
    let dir = TempDir::new("snapshots-anywhere");
    let (engine, journal) = open(dir.path());
    for i in 0..40 {
        let line = format!("VADD s VALUES 3 {} {} {} e{i}", i + 1, i % 5, (i * 3) % 7);
        assert!(!matches!(run(&engine, T, &line), Resp::Error(_)));
        if i % 3 == 0 {
            let line = format!("VSETATTR s e{i} {{\"i\":{i}}}");
            assert!(!matches!(run(&engine, T, &line), Resp::Error(_)));
        }
        if i > 4 && i % 5 == 0 {
            let line = format!("VREM s e{}", i - 4);
            assert!(!matches!(run(&engine, T, &line), Resp::Error(_)));
        }
        if i == 10 || i == 25 {
            journal.snapshot(engine.store()).unwrap();
        }
    }
    let recovered = reopen_matches(dir.path(), engine, journal);
    assert_eq!(run(&recovered, T, "VCARD s"), Resp::Integer(33));
}

#[test]
fn transactions_with_vector_sets_replay_exactly() {
    let dir = TempDir::new("tx");
    let (engine, journal) = open(dir.path());
    run(&engine, T, "VADD v VALUES 3 1 0 0 a");

    let queue: Vec<Vec<Bytes>> = [
        "VADD v VALUES 3 0 1 0 b SETATTR {\"t\":1}",
        "VADD v VALUES 3 0 0 1 c",
        "VSETATTR v a {\"t\":2}",
        // Runtime error inside MULTI/EXEC: skipped without aborting the rest.
        "VADD v VALUES 2 1 1 bad",
        "VREM v c",
        "VADD v VALUES 3 1 1 0 d",
    ]
    .into_iter()
    .map(|line| line.split_whitespace().map(|p| Bytes::copy_from_slice(p.as_bytes())).collect())
    .collect();
    let (reply, ticket) = engine.exec_with(&queue, &mut Vec::new(), 0, |_| Turn::Run(0), T);
    if let Some(ticket) = ticket {
        journal.wait_blocking(ticket);
    }
    let Resp::Array(replies) = reply else {
        panic!("EXEC did not return an array: {reply:?}");
    };
    assert_eq!(replies.len(), 6);
    assert_eq!(replies[0], Resp::Boolean(true));
    assert_eq!(replies[1], Resp::Boolean(true));
    assert_eq!(replies[2], Resp::Boolean(true));
    assert!(matches!(replies[3], Resp::Error(_)));
    assert_eq!(replies[4], Resp::Boolean(true));
    assert_eq!(replies[5], Resp::Boolean(true));

    let recovered = reopen_matches(dir.path(), engine, journal);
    assert_eq!(run(&recovered, T, "VCARD v"), Resp::Integer(3));
    assert_eq!(run(&recovered, T, "VRANGE v - +"), Resp::Array(vec![Resp::bulk("a"), Resp::bulk("b"), Resp::bulk("d")]));
    assert_eq!(run(&recovered, T, "VGETATTR v a"), Resp::bulk("{\"t\":2}"));
    assert_eq!(run(&recovered, T, "VGETATTR v b"), Resp::bulk("{\"t\":1}"));
    assert_eq!(run(&recovered, T, "VISMEMBER v c"), Resp::Integer(0));
}

#[test]
fn dump_and_restore_vector_sets_replay_and_snapshot() {
    let dir = TempDir::new("dump-restore");
    let (engine, journal) = open(dir.path());
    for line in [
        "VADD src_q8 VALUES 3 1 2 3 a",
        "VADD src_q8 VALUES 3 3 2 1 b SETATTR {\"x\":5}",
        "VADD src_q8 VALUES 3 -1 0 1 c",
        "VADD src_f32 VALUES 3 1 2 3 a NOQUANT M 8",
        "VADD src_f32 VALUES 3 3 2 1 b NOQUANT M 8 SETATTR {\"tag\":\"f\"}",
        "VADD src_bin VALUES 5 1 -2 3 0 -0.5 a BIN",
        "VADD src_bin VALUES 5 -1 -2 3 4 0.5 b BIN",
        "VADD src_proj REDUCE 2 VALUES 4 1 2 3 4 a NOQUANT",
        "VADD src_proj REDUCE 2 VALUES 4 4 3 2 1 b NOQUANT",
        "SET overwritten old",
    ] {
        assert!(!matches!(run(&engine, T, line), Resp::Error(_)), "{line}");
    }

    let records = || journal.dir().wal().stats().records;
    let before_dumps = records();
    let dump = |key: &str| match run(&engine, T, &format!("DUMP {key}")) {
        Resp::Bulk(bytes) => bytes,
        other => panic!("expected DUMP bulk for {key}, got {other:?}"),
    };
    let d_q8 = dump("src_q8");
    let d_f32 = dump("src_f32");
    let d_bin = dump("src_bin");
    let d_proj = dump("src_proj");
    // DUMP is a read and writes no WAL record.
    assert_eq!(records(), before_dumps);

    // Failed RESTORE (BUSYKEY / bad data) writes no WAL record.
    assert!(matches!(
        run_args(&engine, T, &[Bytes::from("RESTORE"), Bytes::from("overwritten"), Bytes::from("0"), d_q8.clone()]),
        Resp::Error(_)
    ));
    assert_eq!(records(), before_dumps);

    // RESTORE with TTL, REPLACE, and subsequent vector set mutations.
    assert_eq!(
        run_args(&engine, T, &[Bytes::from("RESTORE"), Bytes::from("rest_q8"), Bytes::from("60000"), d_q8]),
        Resp::ok()
    );
    assert_eq!(
        run_args(
            &engine,
            T,
            &[Bytes::from("RESTORE"), Bytes::from("overwritten"), Bytes::from("0"), d_f32, Bytes::from("REPLACE")],
        ),
        Resp::ok()
    );
    assert_eq!(
        run_args(&engine, T, &[Bytes::from("RESTORE"), Bytes::from("rest_bin"), Bytes::from("0"), d_bin]),
        Resp::ok()
    );
    assert_eq!(
        run_args(&engine, T, &[Bytes::from("RESTORE"), Bytes::from("rest_proj"), Bytes::from("0"), d_proj.clone()]),
        Resp::ok()
    );
    // Flip the sign bit of the first float (0.5 -> -0.5) in src_proj's raw
    // 32-byte Hadamard matrix and re-seal its CRC64 so `custom_proj` carries a
    // non-default `proj_matrix` through WAL replay and snapshot compaction.
    let custom_proj_payload = {
        let mut raw = d_proj[..d_proj.len() - 10].to_vec();
        let needle = b"\x00\x00\x00?\x00\x00\x00?\x00\x00\x00?\x00\x00\x00?";
        if let Some(pos) = raw.windows(needle.len()).position(|w| w == needle) {
            raw[pos + 3] = 0xbf; // -0.5f32
        } else {
            // Matrix was LZF-compressed: build a minimal custom-projected set via VSET header edit.
            // Replace the compressed matrix string with an uncompressed 32-byte custom matrix.
            let mut matrix = [0.5f32; 8];
            matrix[0] = 1.0;
            matrix[1] = 0.0;
            let mbytes: Vec<u8> = matrix.iter().flat_map(|v| v.to_le_bytes()).collect();
            // Header before matrix string:
            // 0x07 (1B) + mod_id (9B) + U(dim=2) (2B) + U(count=2) (2B) + U(4096) (3B) + U(extra=1) (2B) + U(proj_input=4) (2B) = 21 bytes
            assert_eq!(raw[21], 5); // MODULE_OPCODE_STRING
            assert_eq!(raw[22], 0xc3); // LZF string: 0xc3, clen (1B), ulen=32 (1B), clen bytes
            let clen = raw[23] as usize;
            let mut rebuilt = raw[..22].to_vec();
            rebuilt.push(32);
            rebuilt.extend_from_slice(&mbytes);
            rebuilt.extend_from_slice(&raw[25 + clen..]);
            raw = rebuilt;
        }
        raw.extend_from_slice(&17u16.to_le_bytes());
        let crc = raw.iter().fold(0u64, |mut crc, &byte| {
            crc ^= u64::from(byte);
            for _ in 0..8 {
                crc = if crc & 1 == 1 { (crc >> 1) ^ 0x95ac_9329_ac4b_c9b5 } else { crc >> 1 };
            }
            crc
        });
        raw.extend_from_slice(&crc.to_le_bytes());
        Bytes::from(raw)
    };
    assert_eq!(
        run_args(&engine, T, &[Bytes::from("RESTORE"), Bytes::from("custom_proj"), Bytes::from("0"), custom_proj_payload]),
        Resp::ok()
    );
    assert_eq!(run(&engine, T, "VADD custom_proj REDUCE 2 VALUES 4 2 9 0 0 c NOQUANT"), Resp::Integer(1));
    assert_eq!(run(&engine, T, "VADD rest_q8 VALUES 3 0 1 1 d SETATTR {\"new\":true}"), Resp::Integer(1));
    assert_eq!(run(&engine, T, "VREM rest_q8 a"), Resp::Integer(1));
    assert_eq!(run(&engine, T, "VSETATTR overwritten a {\"updated\":1}"), Resp::Integer(1));
    assert_eq!(run(&engine, T, "VADD rest_proj REDUCE 2 VALUES 4 1 0 1 0 c NOQUANT"), Resp::Integer(1));

    // Recover from WAL replay alone and check exact state + expiry.
    let recovered = reopen_matches(dir.path(), engine, journal);
    assert_eq!(run(&recovered, T + 10_000, "PTTL rest_q8"), Resp::Integer(50_000));
    assert_eq!(run(&recovered, T, "VCARD rest_q8"), Resp::Integer(3));
    assert_eq!(run(&recovered, T, "VGETATTR overwritten a"), Resp::bulk("{\"updated\":1}"));
    assert_eq!(run(&recovered, T, "VCARD rest_proj"), Resp::Integer(3));

    // Compact into a snapshot and verify snapshot recovery preserves everything too.
    drop(recovered);
    let (engine, journal) = open(dir.path());
    journal.snapshot(engine.store()).unwrap();
    let recovered = reopen_matches(dir.path(), engine, journal);
    assert_eq!(run(&recovered, T + 10_000, "PTTL rest_q8"), Resp::Integer(50_000));
    assert_eq!(run(&recovered, T, "VCARD rest_q8"), Resp::Integer(3));
    assert_eq!(run(&recovered, T, "VCARD rest_bin"), Resp::Integer(2));
    assert_eq!(run(&recovered, T, "VCARD rest_proj"), Resp::Integer(3));
}
