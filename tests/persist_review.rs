//! Adversarial review tests for `src/persist.rs`.
//!
//! Tests without `#[ignore]` are checks that pass on the reviewed code and
//! guard properties the original suite did not exercise (a real `kill -9`
//! at arbitrary points, descriptor leaks, on-disk states built by hand).
//! Tests marked `#[ignore]` each demonstrate a defect and fail on the
//! reviewed code; run them with
//! `cargo test --test persist_review -- --ignored`.

use bytes::Bytes;
use larderdb::persist::{
    corruption, load_snapshot, snapshot_path, wal_path, DataDir, FsyncPolicy, SnapshotWriter,
    Source,
};
use larderdb::resp::Resp;
use std::fs;
use std::io::{self, BufRead, BufReader};
use std::path::{Path, PathBuf};
use std::process::{Command, Stdio};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use std::thread;
use std::time::{Duration, Instant};

type Record = Vec<Bytes>;

struct TempDir(PathBuf);

impl TempDir {
    fn new(tag: &str) -> TempDir {
        static NEXT: AtomicU64 = AtomicU64::new(0);
        let nanos = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_nanos();
        let path = std::env::temp_dir().join(format!(
            "larderdb-review-{tag}-{}-{nanos}-{}",
            std::process::id(),
            NEXT.fetch_add(1, Ordering::Relaxed)
        ));
        fs::create_dir_all(&path).unwrap();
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

/// Tests here spawn processes and count descriptors, and a spawn briefly
/// duplicates every open descriptor (see `lock_is_free_as_soon_as_...`), so
/// they must not overlap.
fn serial() -> std::sync::MutexGuard<'static, ()> {
    static LOCK: Mutex<()> = Mutex::new(());
    LOCK.lock().unwrap_or_else(|e| e.into_inner())
}

fn rec(parts: &[&str]) -> Record {
    parts.iter().map(|p| Bytes::copy_from_slice(p.as_bytes())).collect()
}

fn encode(record: &Record) -> Vec<u8> {
    Resp::bulk_array(record.iter().cloned()).to_bytes().to_vec()
}

/// Open `dir`, returning the handle and everything recovery replayed
/// (snapshot records first).
fn open(dir: &Path, policy: FsyncPolicy) -> io::Result<(DataDir, Vec<Record>)> {
    let mut records = Vec::new();
    let (data, _) = DataDir::open(dir, policy, |_source: Source, record| {
        records.push(record);
        Ok(())
    })?;
    Ok((data, records))
}

fn recover(dir: &Path) -> Vec<Record> {
    let (data, records) = open(dir, FsyncPolicy::Always).unwrap();
    data.close().unwrap();
    records
}

fn field(record: &Record, index: usize) -> usize {
    std::str::from_utf8(&record[index]).unwrap().parse().unwrap()
}

/// Each record is `["R", thread, index]`. Recovery must hand back, for every
/// thread, indices 0, 1, 2, ... with no gap and no repeat: a repeat is a record
/// applied twice (fatal for `INCR`), a gap is a record dropped from the middle.
/// Returns how many records each thread has.
fn per_thread_counts(records: &[Record], threads: usize, context: &str) -> Vec<usize> {
    let mut next = vec![0usize; threads];
    for (position, r) in records.iter().enumerate() {
        let (thread, index) = (field(r, 1), field(r, 2));
        assert_eq!(
            index, next[thread],
            "{context}: thread {thread} record at position {position} is duplicated, dropped or out of order"
        );
        next[thread] += 1;
    }
    next
}

// ---------------------------------------------------------------------------
// A real crash: kill -9 a writing, snapshotting process at arbitrary moments
// ---------------------------------------------------------------------------

const CHILD_DIR: &str = "LARDER_REVIEW_CRASH_DIR";
const CHILD_POLICY: &str = "LARDER_REVIEW_CRASH_POLICY";
const CRASH_THREADS: usize = 3;

/// Not a test in its own right: the body of the process that
/// `kill_nine_at_arbitrary_points_loses_no_acknowledged_record` kills. Does
/// nothing unless that test started it.
#[test]
fn crash_child() {
    let Ok(dir) = std::env::var(CHILD_DIR) else {
        return;
    };
    let policy = match std::env::var(CHILD_POLICY).as_deref() {
        Ok("everysec") => FsyncPolicy::EverySec,
        _ => FsyncPolicy::Always,
    };
    let (data, recovered) = open(Path::new(&dir), policy).unwrap();
    let next = per_thread_counts(&recovered, CRASH_THREADS, "child recovery");
    let data = Arc::new(data);
    // Stands in for the engine: the state is the list of applied records and
    // this mutex is the lock that orders apply + submit and excludes the cut.
    let model = Arc::new(Mutex::new(recovered));

    let mut handles = Vec::new();
    for (t, &start) in next.iter().enumerate() {
        let (data, model) = (Arc::clone(&data), Arc::clone(&model));
        handles.push(thread::spawn(move || {
            for i in start.. {
                let record = rec(&["R", &t.to_string(), &i.to_string()]);
                let ticket = {
                    let mut state = model.lock().unwrap();
                    state.push(record.clone());
                    data.wal().submit(&record).unwrap()
                };
                data.wal().wait(ticket).unwrap();
                // One `write` per line, so a kill cannot split it.
                println!("ACK {t} {i}");
                // Keeps `EverySec` (where `wait` does not block) from
                // producing millions of records per round.
                thread::sleep(Duration::from_micros(200));
            }
        }));
    }
    {
        let (data, model) = (Arc::clone(&data), Arc::clone(&model));
        handles.push(thread::spawn(move || {
            for round in 1.. {
                let (mut snapshot, state) = {
                    let state = model.lock().unwrap();
                    (data.begin_snapshot().unwrap(), state.clone())
                };
                for record in &state {
                    snapshot.write(record).unwrap();
                }
                if round % 3 == 0 {
                    drop(snapshot);
                } else {
                    snapshot.commit().unwrap();
                }
                println!("SNAP {round}");
            }
        }));
    }
    for h in handles {
        h.join().unwrap();
    }
}

/// Run the child on `dir` until it has acknowledged something and then for a
/// pseudo-random extra time, kill it, and return the highest acknowledged
/// index per thread that the parent actually read.
fn run_and_kill(dir: &Path, policy: &str, extra: Duration) -> Vec<Option<usize>> {
    let mut child = Command::new(std::env::current_exe().unwrap())
        .args(["crash_child", "--exact", "--nocapture", "--test-threads=1"])
        .env(CHILD_DIR, dir)
        .env(CHILD_POLICY, policy)
        .stdout(Stdio::piped())
        .stderr(Stdio::null())
        .spawn()
        .unwrap();
    let stdout = child.stdout.take().unwrap();
    let acked = Arc::new(Mutex::new(vec![None; CRASH_THREADS]));
    let reader = {
        let acked = Arc::clone(&acked);
        thread::spawn(move || {
            for line in BufReader::new(stdout).lines() {
                let Ok(line) = line else { break };
                let mut parts = line.split(' ');
                if parts.next() == Some("ACK") {
                    let t: usize = parts.next().unwrap().parse().unwrap();
                    let i: usize = parts.next().unwrap().parse().unwrap();
                    let mut acked = acked.lock().unwrap();
                    acked[t] = acked[t].max(Some(i));
                }
            }
        })
    };
    let deadline = Instant::now() + Duration::from_secs(30);
    while acked.lock().unwrap().iter().all(|a| a.is_none()) {
        assert!(Instant::now() < deadline, "the child never acknowledged anything");
        assert!(child.try_wait().unwrap().is_none(), "the child exited by itself");
        thread::sleep(Duration::from_millis(1));
    }
    // While the child lives, the directory cannot be opened a second time.
    let busy = open(dir, FsyncPolicy::Always).expect_err("a second process opened the directory");
    assert_eq!(busy.kind(), io::ErrorKind::ResourceBusy);
    thread::sleep(extra);
    assert!(child.try_wait().unwrap().is_none(), "the child exited by itself");
    child.kill().unwrap();
    child.wait().unwrap();
    reader.join().unwrap();
    let acked = acked.lock().unwrap().clone();
    acked
}

#[test]
fn kill_nine_at_arbitrary_points_loses_no_acknowledged_record() {
    let _serial = serial();
    for policy in ["always", "everysec"] {
        let tmp = TempDir::new("kill");
        let dir = tmp.path().join("data");
        let mut seed = 0x9E37_79B9_7F4A_7C15u64 ^ std::process::id() as u64;
        let mut previous = vec![0usize; CRASH_THREADS];
        for round in 0..12 {
            seed = seed.wrapping_mul(6364136223846793005).wrapping_add(1442695040888963407);
            let extra = Duration::from_micros((seed >> 33) % 60_000);
            let acked = run_and_kill(&dir, policy, extra);

            // The lock of the dead process is gone, and recovery yields every
            // record exactly once, in order.
            let recovered = recover(&dir);
            let context = format!("{policy} round {round}");
            let counts = per_thread_counts(&recovered, CRASH_THREADS, &context);
            for t in 0..CRASH_THREADS {
                assert!(counts[t] >= previous[t], "{context}: thread {t} went backwards");
                if policy == "always" {
                    if let Some(highest) = acked[t] {
                        assert!(
                            counts[t] > highest,
                            "{context}: thread {t} was acknowledged up to {highest} but only {} records survive",
                            counts[t]
                        );
                    }
                }
            }
            // A second recovery of the same files gives the same answer.
            assert_eq!(recover(&dir), recovered, "{context}: recovery is not repeatable");
            previous = counts;
        }
        assert!(previous.iter().sum::<usize>() > 0);
    }
}

// ---------------------------------------------------------------------------
// On-disk states built by hand
// ---------------------------------------------------------------------------

/// The crash table in the module documentation, extended to states the
/// original suite does not build: several abandoned cuts, a torn tail in the
/// newest of many generations, and covered generations that are themselves
/// damaged (they must be deleted unread, not parsed).
#[test]
fn recovery_of_multi_generation_states() {
    let _serial = serial();
    let a = rec(&["R", "0", "0"]);
    let b = rec(&["R", "0", "1"]);
    let c = rec(&["R", "0", "2"]);
    let d = rec(&["R", "0", "3"]);

    // Three generations with a gap in the numbering (a failed rotation skips
    // a number), the last one torn.
    let tmp = TempDir::new("gens");
    let dir = tmp.path();
    fs::write(wal_path(dir, 0), encode(&a)).unwrap();
    fs::write(wal_path(dir, 1), b"").unwrap();
    fs::write(wal_path(dir, 4), [encode(&b), encode(&c)[..5].to_vec()].concat()).unwrap();
    assert_eq!(recover(dir), vec![a.clone(), b.clone()]);
    assert_eq!(fs::read(wal_path(dir, 4)).unwrap(), encode(&b), "torn tail removed");

    // A snapshot naming generation 4, with covered generations still present
    // and full of garbage: they are deleted without being read.
    let tmp = TempDir::new("covered");
    let dir = tmp.path();
    let mut writer = SnapshotWriter::create(snapshot_path(dir), 4).unwrap();
    writer.write(&a).unwrap();
    writer.write(&b).unwrap();
    writer.commit().unwrap();
    fs::write(wal_path(dir, 2), b"garbage that is not RESP").unwrap();
    fs::write(wal_path(dir, 3), encode(&a)).unwrap();
    fs::write(wal_path(dir, 4), encode(&c)).unwrap();
    fs::write(wal_path(dir, 5), [encode(&d), b"*1\r\n$".to_vec()].concat()).unwrap();
    fs::write(dir.join("snapshot.resp.tmp"), b"half a snapsh").unwrap();
    fs::write(dir.join("wal-1.log"), b"not a generation file").unwrap();
    fs::write(dir.join("wal-00000000000000000002.log.bak"), b"nor this").unwrap();
    assert_eq!(recover(dir), vec![a.clone(), b.clone(), c.clone(), d.clone()]);
    assert!(!wal_path(dir, 2).exists() && !wal_path(dir, 3).exists());
    assert!(!dir.join("snapshot.resp.tmp").exists());
    assert!(dir.join("wal-1.log").exists(), "unrelated files are left alone");
    assert_eq!(recover(dir), vec![a.clone(), b.clone(), c.clone(), d.clone()]);

    // An empty snapshot file, or one that is only a header, refuses to start
    // and deletes nothing.
    for contents in [&b""[..], &b"*3\r\n$17\r\nLARDERDB-SNAPSHOT\r\n$1\r\n1\r\n$1\r\n1\r\n"[..]] {
        let tmp = TempDir::new("emptysnap");
        let dir = tmp.path();
        fs::write(snapshot_path(dir), contents).unwrap();
        fs::write(wal_path(dir, 0), encode(&a)).unwrap();
        let err = open(dir, FsyncPolicy::Always).err().unwrap();
        assert!(corruption(&err).is_some(), "{err}");
        assert!(wal_path(dir, 0).exists());
    }

    // A footer whose count disagrees with the contents (a whole record lost
    // from the middle, or one added) is rejected. The original suite never
    // builds this: replacing the count check with "any footer will do" passes
    // every test in tests/persist.rs.
    let tmp = TempDir::new("count");
    let path = tmp.path().join("s");
    for (count, ok) in [("1", false), ("2", true), ("3", false), ("02", true)] {
        let contents = [
            encode(&rec(&["LARDERDB-SNAPSHOT", "1", "7"])),
            encode(&a),
            encode(&b),
            encode(&rec(&["LARDERDB-SNAPSHOT-END", count])),
        ]
        .concat();
        fs::write(&path, contents).unwrap();
        let outcome = load_snapshot(&path, |_| Ok(()));
        if count == "02" {
            continue; // non-canonical; see `snapshot_header_generation_must_be_canonical`
        }
        assert_eq!(outcome.is_ok(), ok, "footer count {count}");
    }

    // Two snapshots glued together are not a snapshot.
    let tmp = TempDir::new("glued");
    let path = tmp.path().join("s");
    let mut writer = SnapshotWriter::create(&path, 1).unwrap();
    writer.write(&a).unwrap();
    writer.commit().unwrap();
    let one = fs::read(&path).unwrap();
    fs::write(&path, [one.clone(), one].concat()).unwrap();
    assert!(load_snapshot(&path, |_| Ok(())).is_err());
}

/// Rotations, snapshot commits and reopen cycles must not accumulate open
/// files or threads. With a leak of one descriptor per cycle this runs into
/// the per-process limit (256 by default on macOS) or the assertion below.
#[test]
fn snapshots_and_reopens_do_not_leak_descriptors() {
    let _serial = serial();
    fn open_descriptors() -> Option<usize> {
        fs::read_dir("/dev/fd").ok().map(|d| d.count())
    }
    let tmp = TempDir::new("fds");
    let dir = tmp.path();
    let cycle = |n: usize| {
        let (data, _) = open(dir, FsyncPolicy::EverySec).unwrap_or_else(|e| panic!("cycle {n}: {e}"));
        data.wal().append(&rec(&["R", "0", &n.to_string()])).unwrap();
        let mut snapshot = data.begin_snapshot().unwrap();
        snapshot.write(&rec(&["R", "0", "0"])).unwrap();
        if n.is_multiple_of(2) {
            snapshot.commit().unwrap();
        }
        // A failed open (callback error) must release everything too.
        drop(data);
        assert!(DataDir::open(dir, FsyncPolicy::EverySec, |_, _| Err(io::Error::other("no"))).is_err());
    };
    for n in 0..5 {
        cycle(n);
    }
    let before = open_descriptors();
    for n in 5..150 {
        cycle(n);
    }
    if let (Some(before), Some(after)) = (before, open_descriptors()) {
        assert!(after <= before + 2, "descriptors grew from {before} to {after}");
    }
}

/// The 64 MiB back-pressure path in `submit` has no test in the original
/// suite (deleting it, or deleting its wake-up, passes everything there).
/// Push about 290 MiB through the queue from several threads without waiting
/// for the disk, so submitters outrun the writer and block; nobody may hang,
/// and every record must come back whole and in per-thread order.
#[test]
fn submitters_blocked_by_a_full_queue_all_finish() {
    let _serial = serial();
    const THREADS: usize = 4;
    const EACH: usize = 6;
    const SIZE: usize = 12 * 1024 * 1024;
    let tmp = TempDir::new("pressure");
    let dir = tmp.path().to_path_buf();
    let (data, _) = open(&dir, FsyncPolicy::EverySec).unwrap();
    let data = Arc::new(data);
    let done = Arc::new(AtomicU64::new(0));
    let handles: Vec<_> = (0..THREADS)
        .map(|t| {
            let (data, done) = (Arc::clone(&data), Arc::clone(&done));
            thread::spawn(move || {
                let payload = Bytes::from(vec![b'a' + t as u8; SIZE]);
                for i in 0..EACH {
                    let record = vec![
                        Bytes::from_static(b"R"),
                        Bytes::from(t.to_string()),
                        Bytes::from(i.to_string()),
                        payload.clone(),
                    ];
                    data.wal().submit(&record).unwrap();
                }
                done.fetch_add(1, Ordering::SeqCst);
            })
        })
        .collect();
    let deadline = Instant::now() + Duration::from_secs(120);
    while done.load(Ordering::SeqCst) < THREADS as u64 {
        assert!(Instant::now() < deadline, "submitters are stuck behind the full queue");
        thread::sleep(Duration::from_millis(10));
    }
    for h in handles {
        h.join().unwrap();
    }
    data.close().unwrap();
    drop(data);

    let mut next = [0usize; THREADS];
    let (data, _) = DataDir::open(&dir, FsyncPolicy::EverySec, |_, record| {
        let (t, i) = (field(&record, 1), field(&record, 2));
        assert_eq!(i, next[t]);
        assert_eq!(record[3].len(), SIZE);
        assert!(record[3].iter().all(|&b| b == b'a' + t as u8));
        next[t] += 1;
        Ok(())
    })
    .unwrap();
    drop(data);
    assert_eq!(next, [EACH; THREADS]);
}

// ---------------------------------------------------------------------------
// Defects (each fails on the reviewed code)
// ---------------------------------------------------------------------------

/// `load_snapshot` promises that "a missing or mismatched footer ... is
/// corruption", and `tests/persist.rs` states that records which look like a
/// footer "are just records". Both cannot hold: the footer is recognised only
/// by being the last record, so a snapshot cut on a record boundary just after
/// such a record is accepted as complete, with the rest of the data silently
/// gone.
#[test]
#[ignore = "defect: truncated snapshot is accepted when a data record looks like a footer"]
fn truncated_snapshot_ending_in_a_footer_like_record_is_rejected() {
    let _serial = serial();
    let tmp = TempDir::new("fakefooter");
    let dir = tmp.path();
    let records = vec![
        rec(&["SET", "a", "1"]),
        rec(&["LARDERDB-SNAPSHOT-END", "1"]),
        rec(&["SET", "b", "2"]),
        rec(&["SET", "c", "3"]),
    ];
    let mut writer = SnapshotWriter::create(snapshot_path(dir), 0).unwrap();
    for r in &records {
        writer.write(r).unwrap();
    }
    writer.commit().unwrap();
    let bytes = fs::read(snapshot_path(dir)).unwrap();
    let header_len = bytes.len()
        - records.iter().map(|r| encode(r).len()).sum::<usize>()
        - encode(&rec(&["LARDERDB-SNAPSHOT-END", "4"])).len();
    let cut = header_len + encode(&records[0]).len() + encode(&records[1]).len();
    fs::write(snapshot_path(dir), &bytes[..cut]).unwrap();

    match open(dir, FsyncPolicy::Always) {
        Err(e) => assert!(corruption(&e).is_some(), "{e}"),
        Ok((_, recovered)) => panic!(
            "a snapshot missing its last two records and its footer loaded as complete: {recovered:?}"
        ),
    }
}

/// Generation numbers are never checked for overflow. A directory whose
/// newest generation is `u64::MAX` (the existing suite itself writes snapshots
/// naming that generation) opens fine, and the next `begin_snapshot` then
/// overflows `last_generation += 1`: a panic in a debug build; in a release
/// build the number wraps to 0, so the "new" log is `wal-0`, the snapshot
/// names generation 0, nothing is discarded, and the next start replays
/// `wal-0` and then `wal-MAX` on top of a snapshot that already contains
/// `wal-MAX` (records applied twice, and out of order).
#[test]
#[ignore = "defect: generation counter overflows at u64::MAX (panic in debug, wrap + double replay in release)"]
fn generation_counter_does_not_wrap() {
    let _serial = serial();
    let tmp = TempDir::new("wrap");
    let dir = tmp.path();
    let mut writer = SnapshotWriter::create(snapshot_path(dir), u64::MAX).unwrap();
    writer.write(&rec(&["R", "0", "0"])).unwrap();
    writer.commit().unwrap();

    // Either refuse the directory, or refuse the snapshot; never wrap.
    let Ok((data, _)) = open(dir, FsyncPolicy::Always) else {
        return;
    };
    data.wal().append(&rec(&["R", "0", "1"])).unwrap();
    let outcome = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
        data.begin_snapshot().map(|mut snapshot| {
            snapshot.write(&rec(&["R", "0", "0"])).unwrap();
            snapshot.write(&rec(&["R", "0", "1"])).unwrap();
            snapshot.commit().unwrap();
        })
    }));
    let result = outcome.expect("begin_snapshot panicked on generation overflow");
    drop(data);
    if result.is_ok() {
        let recovered = recover(dir);
        per_thread_counts(&recovered, 1, "after a snapshot at the last generation");
        assert_eq!(recovered.len(), 2);
    }
}

/// The directory lock is an `flock` on a descriptor, and a process being
/// spawned holds a duplicate of every descriptor of its parent until its
/// `exec` completes. So "dropping the `DataDir` releases the lock" is not
/// true at the moment another thread spawns a child: the lock outlives the
/// drop by the length of the spawn and an immediate re-open fails with
/// "in use by another instance". Found by accident: the first version of the
/// descriptor-leak test above failed this way in 4 runs out of 6 while the
/// kill test was spawning its children.
#[test]
#[ignore = "defect (low): DataDir::open spuriously reports the directory busy while another thread spawns a process"]
fn lock_is_free_as_soon_as_the_previous_handle_is_dropped() {
    let _serial = serial();
    let tmp = TempDir::new("spawnlock");
    let dir = tmp.path().to_path_buf();
    let stop = Arc::new(std::sync::atomic::AtomicBool::new(false));
    let spawner = {
        let stop = Arc::clone(&stop);
        thread::spawn(move || {
            while !stop.load(Ordering::SeqCst) {
                let _ = Command::new("/usr/bin/true").status();
            }
        })
    };
    let mut busy = None;
    for n in 0..400 {
        match open(&dir, FsyncPolicy::EverySec) {
            Ok((data, _)) => drop(data),
            Err(e) => {
                busy = Some((n, e));
                break;
            }
        }
    }
    stop.store(true, Ordering::SeqCst);
    spawner.join().unwrap();
    if let Some((n, e)) = busy {
        panic!("open number {n}, after the previous handle was dropped: {e}");
    }
}

/// The snapshot header's generation is parsed with `str::parse::<u64>`, which
/// also accepts a leading `+` and leading zeros, so a header that
/// `SnapshotWriter` can never produce is taken as valid. (Harmless on its own;
/// it shows the header is not checked against the one canonical encoding.)
#[test]
#[ignore = "defect (minor): non-canonical snapshot header generation such as \"+3\" is accepted"]
fn snapshot_header_generation_must_be_canonical() {
    let _serial = serial();
    let tmp = TempDir::new("plus");
    let path = tmp.path().join("snapshot");
    let contents = [
        encode(&rec(&["LARDERDB-SNAPSHOT", "1", "+3"])),
        encode(&rec(&["SET", "a", "1"])),
        encode(&rec(&["LARDERDB-SNAPSHOT-END", "+1"])),
    ]
    .concat();
    fs::write(&path, contents).unwrap();
    let outcome = load_snapshot(&path, |_| Ok(()));
    assert!(outcome.is_err(), "accepted as {:?}", outcome.unwrap());
}
