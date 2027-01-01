//! Tests for the persistence primitives against real files. (Tests that need
//! a failing disk are unit tests inside `src/persist.rs`.)

use bytes::Bytes;
use cachyon::persist::{
    corruption, load_snapshot, replay, snapshot_path, truncate_to, wal_path, DataDir, FsyncPolicy,
    Recovery, SnapshotInfo, SnapshotWriter, Source, Wal,
};
use cachyon::resp::Resp;
use std::fs;
use std::io;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use std::thread;
use std::time::Duration;

type Record = Vec<Bytes>;

/// A unique directory under the system temp dir, removed on drop.
struct TempDir(PathBuf);

impl TempDir {
    fn new(tag: &str) -> TempDir {
        static NEXT: AtomicU64 = AtomicU64::new(0);
        let nanos = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_nanos();
        let name = format!(
            "cachyon-persist-{tag}-{}-{nanos}-{}",
            std::process::id(),
            NEXT.fetch_add(1, Ordering::Relaxed)
        );
        let path = std::env::temp_dir().join(name);
        fs::create_dir_all(&path).unwrap();
        TempDir(path)
    }

    fn path(&self) -> &Path {
        &self.0
    }

    fn join(&self, name: &str) -> PathBuf {
        self.0.join(name)
    }
}

impl Drop for TempDir {
    fn drop(&mut self) {
        set_readonly(&self.0, false);
        let _ = fs::remove_dir_all(&self.0);
    }
}

fn set_readonly(path: &Path, readonly: bool) {
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        let is_dir = fs::metadata(path).map(|m| m.is_dir()).unwrap_or(false);
        let mode = match (readonly, is_dir) {
            (true, true) => 0o555,
            (true, false) => 0o444,
            (false, true) => 0o755,
            (false, false) => 0o644,
        };
        let _ = fs::set_permissions(path, fs::Permissions::from_mode(mode));
    }
    #[cfg(not(unix))]
    {
        if let Ok(meta) = fs::metadata(path) {
            let mut perms = meta.permissions();
            perms.set_readonly(readonly);
            let _ = fs::set_permissions(path, perms);
        }
    }
}

/// Make `dir` read-only and say whether that actually stops file creation
/// (it does not for root).
fn make_dir_readonly(dir: &Path) -> bool {
    set_readonly(dir, true);
    let probe = dir.join("probe");
    match fs::File::create(&probe) {
        Ok(_) => {
            let _ = fs::remove_file(&probe);
            eprintln!("read-only directories are not enforced here; skipping");
            false
        }
        Err(_) => true,
    }
}

fn rec(parts: &[&str]) -> Record {
    parts.iter().map(|p| Bytes::copy_from_slice(p.as_bytes())).collect()
}

fn encode(record: &Record) -> Vec<u8> {
    Resp::bulk_array(record.iter().cloned()).to_bytes().to_vec()
}

fn encode_v2(record: &Record) -> Vec<u8> {
    let resp = encode(record);
    let hash = cachyon::xxh3::xxh3_64_with_seed(&resp, 0);
    let mut framed = Vec::with_capacity(19 + resp.len());
    framed.extend_from_slice(format!("!{hash:016x}\r\n").as_bytes());
    framed.extend_from_slice(&resp);
    framed
}

fn read_all(path: &Path) -> (Vec<Record>, cachyon::persist::ReplayReport) {
    let mut records = Vec::new();
    let report = replay(path, |r| {
        records.push(r);
        Ok(())
    })
    .unwrap();
    assert_eq!(report.records, records.len() as u64);
    (records, report)
}

fn read_snapshot(path: &Path) -> (Vec<Record>, Option<SnapshotInfo>) {
    let mut records = Vec::new();
    let info = load_snapshot(path, |r| {
        records.push(r);
        Ok(())
    })
    .unwrap();
    (records, info)
}

/// Open a data directory, returning what recovery replayed, split by source.
fn open_dir(dir: &Path, policy: FsyncPolicy) -> io::Result<(DataDir, Recovery, Vec<Record>, Vec<Record>)> {
    let mut from_snapshot = Vec::new();
    let mut from_wal = Vec::new();
    let (data, recovery) = DataDir::open(dir, policy, |source, record| {
        match source {
            Source::Snapshot => {
                assert!(from_wal.is_empty(), "snapshot records must come first");
                from_snapshot.push(record)
            }
            Source::Wal => from_wal.push(record),
        }
        Ok(())
    })?;
    assert_eq!(recovery.snapshot_records, from_snapshot.len() as u64);
    assert_eq!(recovery.wal_records, from_wal.len() as u64);
    Ok((data, recovery, from_snapshot, from_wal))
}

/// Everything recovery replays from `dir`, snapshot first.
fn recover_all(dir: &Path) -> Vec<Record> {
    let (data, _, mut records, from_wal) = open_dir(dir, FsyncPolicy::Always).unwrap();
    data.close().unwrap();
    records.extend(from_wal);
    records
}

/// Copy a data directory as a crash would leave it (no lock file).
fn copy_dir(from: &Path, to: &Path) {
    fs::create_dir_all(to).unwrap();
    for entry in fs::read_dir(from).unwrap() {
        let entry = entry.unwrap();
        if entry.file_name() != "LOCK" {
            fs::copy(entry.path(), to.join(entry.file_name())).unwrap();
        }
    }
}

fn file_names(dir: &Path) -> Vec<String> {
    let mut names: Vec<String> = fs::read_dir(dir)
        .unwrap()
        .map(|e| e.unwrap().file_name().into_string().unwrap())
        .filter(|n| n != "LOCK")
        .collect();
    names.sort();
    names
}

fn wal_name(generation: u64) -> String {
    wal_path("", generation).to_str().unwrap().to_string()
}

// ---------------------------------------------------------------------------
// Log: round trips
// ---------------------------------------------------------------------------

#[test]
fn round_trip_under_both_policies() {
    for policy in [FsyncPolicy::Always, FsyncPolicy::EverySec] {
        let tmp = TempDir::new("roundtrip");
        let path = tmp.join("wal.log");
        let first = vec![rec(&["SET", "a", "1"]), rec(&["DEL", "a"]), rec(&["PING"])];
        let second = vec![rec(&["INCR", "n"]), rec(&["LPUSH", "l", "x", "y", "z"])];

        let wal = Wal::open(&path, policy).unwrap();
        assert_eq!(wal.policy(), policy);
        assert_eq!(wal.path(), path);
        for r in &first {
            wal.append(r).unwrap();
        }
        wal.close().unwrap();
        let (records, report) = read_all(&path);
        assert_eq!(records, first);
        assert!(!report.is_torn());
        assert_eq!(report.valid_len, fs::metadata(&path).unwrap().len());
        // The file is exactly the records' V2 checksum-framed RESP encodings,
        // back to back.
        let expected: Vec<u8> = first.iter().flat_map(encode_v2).collect();
        assert_eq!(fs::read(&path).unwrap(), expected);

        // Reopening appends; dropping without `close` still flushes.
        let wal = Wal::open(&path, policy).unwrap();
        for r in &second {
            wal.append(r).unwrap();
        }
        drop(wal);
        let (records, _) = read_all(&path);
        assert_eq!(records, [first, second].concat());
    }
}

#[test]
fn missing_file_is_an_empty_log() {
    let tmp = TempDir::new("missing");
    let path = tmp.join("nope.log");
    let (records, report) = read_all(&path);
    assert!(records.is_empty());
    assert_eq!((report.records, report.valid_len, report.file_len), (0, 0, 0));
    assert!(!path.exists(), "replay must not create the file");

    // An existing empty file is the same.
    Wal::open(&path, FsyncPolicy::Always).unwrap().close().unwrap();
    assert!(path.exists());
    assert_eq!(read_all(&path).1.file_len, 0);
}

#[test]
fn records_are_binary_safe() {
    let tmp = TempDir::new("binary");
    let path = tmp.join("wal.log");
    let big: Vec<u8> = (0..3 * 1024 * 1024 + 17).map(|i| (i * 31 % 256) as u8).collect();
    let all_bytes: Vec<u8> = (0..=255u8).collect();
    let records: Vec<Record> = vec![
        vec![Bytes::from_static(b"")],
        vec![Bytes::from_static(b""), Bytes::from_static(b""), Bytes::from_static(b"")],
        vec![Bytes::from_static(b"a\r\nb"), Bytes::from_static(b"\r\n"), Bytes::from_static(b"\n\r")],
        vec![Bytes::from_static(b"\0"), Bytes::from_static(b"x\0y\0"), Bytes::from_static(b"\0\0\0")],
        vec![Bytes::from_static(b"*2\r\n$3\r\nfoo\r\n"), Bytes::from_static(b"$-1\r\n")],
        vec![Bytes::from(all_bytes)],
        vec![Bytes::from_static(b"SET"), Bytes::from_static(b"big"), Bytes::from(big)],
        vec![Bytes::from_static(b"after"), Bytes::from_static(b"the big one")],
    ];
    let wal = Wal::open(&path, FsyncPolicy::Always).unwrap();
    for r in &records {
        wal.append(r).unwrap();
    }
    wal.close().unwrap();
    assert_eq!(read_all(&path).0, records);

    // The same through a snapshot file.
    let snap = tmp.join("snap");
    let mut writer = SnapshotWriter::create(&snap, 0).unwrap();
    for r in &records {
        writer.write(r).unwrap();
    }
    writer.commit().unwrap();
    assert_eq!(read_snapshot(&snap).0, records);
}

#[test]
fn empty_record_is_refused() {
    let tmp = TempDir::new("empty");
    let path = tmp.join("wal.log");
    let wal = Wal::open(&path, FsyncPolicy::Always).unwrap();
    assert_eq!(wal.append(&[]).unwrap_err().kind(), io::ErrorKind::InvalidInput);
    wal.append(&rec(&["ok"])).unwrap();
    wal.close().unwrap();
    assert_eq!(read_all(&path).0, vec![rec(&["ok"])]);
}

// ---------------------------------------------------------------------------
// Log: concurrency
// ---------------------------------------------------------------------------

/// Check that `records` (each `[tag, thread, index]`) holds each thread's
/// records 0..count exactly once and in order.
fn assert_per_thread_order(records: &[Record], threads: usize, count: usize) {
    let mut next = vec![0usize; threads];
    for r in records {
        let thread: usize = std::str::from_utf8(&r[1]).unwrap().parse().unwrap();
        let index: usize = std::str::from_utf8(&r[2]).unwrap().parse().unwrap();
        assert_eq!(index, next[thread], "thread {thread} out of order or duplicated");
        next[thread] += 1;
    }
    assert_eq!(next, vec![count; threads], "records missing");
}

#[test]
fn concurrent_appenders_lose_nothing_and_keep_their_order() {
    for policy in [FsyncPolicy::Always, FsyncPolicy::EverySec] {
        let tmp = TempDir::new("concurrent");
        let path = tmp.join("wal.log");
        let (threads, count) = (8, 120);
        let wal = Arc::new(Wal::open(&path, policy).unwrap());
        let handles: Vec<_> = (0..threads)
            .map(|t| {
                let wal = Arc::clone(&wal);
                thread::spawn(move || {
                    for i in 0..count {
                        // Vary the size so records of different lengths interleave.
                        let pad = "p".repeat((t * 37 + i * 11) % 300);
                        wal.append(&rec(&["R", &t.to_string(), &i.to_string(), &pad])).unwrap();
                    }
                })
            })
            .collect();
        for h in handles {
            h.join().unwrap();
        }
        let stats = wal.stats();
        assert_eq!(stats.records, (threads * count) as u64);
        if policy == FsyncPolicy::Always {
            // Every append has returned, so every record is already in the
            // file, before any close.
            let (records, report) = read_all(&path);
            assert!(!report.is_torn());
            assert_per_thread_order(&records, threads, count);
        }
        drop(wal);
        let (records, report) = read_all(&path);
        assert!(!report.is_torn());
        assert_eq!(records.len(), threads * count);
        assert_per_thread_order(&records, threads, count);
    }
}

#[test]
fn sequential_tickets_are_file_order() {
    let tmp = TempDir::new("tickets");
    let path = tmp.join("wal.log");
    let wal = Wal::open(&path, FsyncPolicy::Always).unwrap();
    // Submit a run without waiting, then wait for them in reverse.
    let tickets: Vec<_> = (0..50).map(|i| wal.submit(&rec(&["N", &i.to_string()])).unwrap()).collect();
    assert!(tickets.windows(2).all(|w| w[0] < w[1]));
    for t in tickets.iter().rev() {
        wal.wait(*t).unwrap();
    }
    let (records, _) = read_all(&path);
    let expected: Vec<Record> = (0..50).map(|i| rec(&["N", &i.to_string()])).collect();
    assert_eq!(records, expected);
    // 50 records queued behind one another needed far fewer than 50 fsyncs.
    assert!(wal.stats().fsyncs < 50, "{:?}", wal.stats());
}

#[test]
fn everysec_sync_makes_everything_readable() {
    let tmp = TempDir::new("everysec");
    let path = tmp.join("wal.log");
    let wal = Wal::open(&path, FsyncPolicy::EverySec).unwrap();
    for i in 0..500 {
        wal.append(&rec(&["N", &i.to_string()])).unwrap();
    }
    wal.sync().unwrap();
    assert_eq!(read_all(&path).0.len(), 500);
    assert!(wal.stats().fsyncs >= 1);
}

/// Lanes: each lane's records reach the file in the order submitted, a
/// plain `submit` comes after every lane record submitted before it and
/// before every one submitted after it, rotation splits nothing, and a
/// lane record's ticket covers it, under both policies.
#[test]
fn lane_records_keep_their_order_against_barriers_and_rotations() {
    for policy in [FsyncPolicy::EverySec, FsyncPolicy::Always] {
        let tmp = TempDir::new("lanes");
        let wal = Arc::new(Wal::open(tmp.join("wal.0"), policy).unwrap());
        let (threads, count) = (6usize, 3_000usize);
        let stop = Arc::new(AtomicBool::new(false));
        // Lane `t` gets thread `t`'s records; every so often a thread also
        // submits a barrier naming how many records it has put in its lane.
        let handles: Vec<_> = (0..threads)
            .map(|t| {
                let wal = Arc::clone(&wal);
                thread::spawn(move || {
                    for i in 0..count {
                        let ticket = wal
                            .submit_to(t * 7, &rec(&["L", &t.to_string(), &i.to_string()]))
                            .unwrap();
                        if i % 300 == 299 {
                            wal.append(&rec(&["B", &t.to_string(), &(i + 1).to_string()]))
                                .unwrap();
                        }
                        if i % 1000 == 0 {
                            wal.wait(ticket).unwrap();
                        }
                    }
                })
            })
            .collect();
        let rotator = {
            let (wal, stop, dir) = (Arc::clone(&wal), Arc::clone(&stop), tmp.0.clone());
            thread::spawn(move || {
                let mut files = vec![dir.join("wal.0")];
                while !stop.load(Ordering::SeqCst) {
                    thread::sleep(Duration::from_millis(3));
                    let next = dir.join(format!("wal.{}", files.len()));
                    wal.rotate(&next).unwrap();
                    files.push(next);
                }
                files
            })
        };
        for h in handles {
            h.join().unwrap();
        }
        stop.store(true, Ordering::SeqCst);
        let files = rotator.join().unwrap();
        // A lane record waited for under `Always` is on disk.
        wal.sync().unwrap();
        wal.close().unwrap();
        assert_eq!(wal.stats().records as usize, threads * count + threads * (count / 300));

        let mut records = Vec::new();
        for file in &files {
            let (part, report) = read_all(file);
            assert!(!report.is_torn());
            records.extend(part);
        }
        let mut seen = vec![0usize; threads];
        for record in &records {
            let t: usize = String::from_utf8_lossy(&record[1]).parse().unwrap();
            let n: usize = String::from_utf8_lossy(&record[2]).parse().unwrap();
            match &record[0][..] {
                b"L" => {
                    assert_eq!(n, seen[t], "{policy:?}: lane {t} out of order");
                    seen[t] += 1;
                }
                _ => assert_eq!(n, seen[t], "{policy:?}: barrier of thread {t} misplaced"),
            }
        }
        assert_eq!(seen, vec![count; threads]);
    }
}

/// Under `Always`, waiting for a lane record's ticket means it is fsynced.
#[test]
fn a_lane_ticket_is_durable_once_waited_for() {
    let tmp = TempDir::new("laneticket");
    let path = tmp.join("wal.log");
    let wal = Wal::open(&path, FsyncPolicy::Always).unwrap();
    for i in 0..50 {
        let ticket = wal.submit_to(i, &rec(&["N", &i.to_string()])).unwrap();
        wal.wait(ticket).unwrap();
        assert_eq!(read_all(&path).0.len(), i + 1);
    }
    let fsyncs = wal.stats().fsyncs;
    assert!(fsyncs >= 50, "{fsyncs}");
}

#[test]
fn rotation_loses_nothing_under_concurrent_appends() {
    let tmp = TempDir::new("rotate");
    let (threads, count) = (6, 150);
    let wal = Arc::new(Wal::open(tmp.join("wal.0"), FsyncPolicy::Always).unwrap());
    let handles: Vec<_> = (0..threads)
        .map(|t| {
            let wal = Arc::clone(&wal);
            thread::spawn(move || {
                for i in 0..count {
                    wal.append(&rec(&["R", &t.to_string(), &i.to_string()])).unwrap();
                }
            })
        })
        .collect();
    let mut files = vec![tmp.join("wal.0")];
    for n in 1..=4 {
        thread::sleep(Duration::from_millis(15));
        let next = tmp.join(&format!("wal.{n}"));
        wal.rotate(&next).unwrap();
        assert_eq!(wal.path(), next);
        // The file just left is complete the moment `rotate` returns.
        let (_, report) = read_all(&files[n - 1]);
        assert!(!report.is_torn());
        files.push(next);
    }
    for h in handles {
        h.join().unwrap();
    }
    wal.close().unwrap();

    // Reading the files in order gives every record once, in per-thread order.
    let mut records = Vec::new();
    for file in &files {
        let (part, report) = read_all(file);
        assert!(!report.is_torn());
        records.extend(part);
    }
    assert_per_thread_order(&records, threads, count);

    // Rotating onto an existing file is refused and changes nothing.
    let wal = Wal::open(tmp.join("wal.4"), FsyncPolicy::Always).unwrap();
    let err = wal.rotate(tmp.join("wal.0")).unwrap_err();
    assert_eq!(err.kind(), io::ErrorKind::AlreadyExists);
    wal.append(&rec(&["R", "0", &count.to_string()])).unwrap();
    assert_eq!(wal.path(), tmp.join("wal.4"));
}

// ---------------------------------------------------------------------------
// Replay: torn tails and corruption
// ---------------------------------------------------------------------------

#[test]
fn torn_tail_at_every_cut_point() {
    let tmp = TempDir::new("torn");
    let path = tmp.join("wal.log");
    let records = [
        rec(&["SET", "key", "value"]),
        rec(&["RPUSH", "list", "a", "", "c"]),
        vec![
            Bytes::from_static(b"SET"),
            Bytes::from_static(b"bin\r\n"),
            Bytes::from_static(b"\r\n$3\r\n*1\r\n\0"),
            Bytes::from_static(b""),
        ],
    ];
    let encoded: Vec<Vec<u8>> = records.iter().map(encode).collect();
    let full: Vec<u8> = encoded.concat();
    let boundaries: Vec<usize> = encoded
        .iter()
        .scan(0, |end, e| {
            *end += e.len();
            Some(*end)
        })
        .collect();
    let last_start = boundaries[boundaries.len() - 2];
    let extra = rec(&["APPENDED", "after", "truncation"]);

    for cut in 0..=full.len() {
        fs::write(&path, &full[..cut]).unwrap();
        let complete = boundaries.iter().filter(|&&b| b <= cut).count();
        let valid = if complete == 0 { 0 } else { boundaries[complete - 1] };

        let (got, report) = read_all(&path);
        assert_eq!(got, records[..complete], "cut at {cut}");
        assert_eq!(report.valid_len, valid as u64, "cut at {cut}");
        assert_eq!(report.file_len, cut as u64, "cut at {cut}");
        assert_eq!(report.is_torn(), cut != valid, "cut at {cut}");
        assert_eq!(report.torn_bytes(), (cut - valid) as u64);

        // For every cut inside the final record: truncate, append, reread.
        if cut >= last_start {
            truncate_to(&path, report.valid_len).unwrap();
            assert_eq!(fs::metadata(&path).unwrap().len(), valid as u64);
            let wal = Wal::open(&path, FsyncPolicy::EverySec).unwrap();
            wal.append(&extra).unwrap();
            wal.close().unwrap();
            let (got, report) = read_all(&path);
            let mut expected = records[..complete].to_vec();
            expected.push(extra.clone());
            assert_eq!(got, expected, "after truncating a cut at {cut}");
            assert!(!report.is_torn());
        }
    }
}

#[test]
fn appending_to_a_torn_log_without_truncating_damages_it() {
    // Why the truncation is not optional: a record glued onto a torn one is
    // lost, and the torn bytes can even swallow part of it and read back as a
    // record nobody wrote. Here replay ends in an error; it is not guaranteed to.
    let tmp = TempDir::new("glued");
    let path = tmp.join("wal.log");
    let mut bytes = encode(&rec(&["SET", "a", "1"]));
    bytes.extend_from_slice(&encode(&rec(&["SET", "b", "2"]))[..9]);
    fs::write(&path, &bytes).unwrap();
    let wal = Wal::open(&path, FsyncPolicy::Always).unwrap();
    wal.append(&rec(&["SET", "c", "3"])).unwrap();
    wal.close().unwrap();
    let mut seen = Vec::new();
    let err = replay(&path, |r| {
        seen.push(r);
        Ok(())
    })
    .unwrap_err();
    assert!(corruption(&err).is_some());
    assert_eq!(seen[0], rec(&["SET", "a", "1"]));
    assert!(!seen.contains(&rec(&["SET", "c", "3"])));
}

#[test]
fn truncate_to_refuses_to_extend_and_needs_the_file() {
    let tmp = TempDir::new("truncate");
    let path = tmp.join("wal.log");
    fs::write(&path, b"0123456789").unwrap();
    assert_eq!(truncate_to(&path, 11).unwrap_err().kind(), io::ErrorKind::InvalidInput);
    assert_eq!(fs::read(&path).unwrap(), b"0123456789");
    truncate_to(&path, 10).unwrap();
    assert_eq!(fs::read(&path).unwrap(), b"0123456789");
    truncate_to(&path, 4).unwrap();
    assert_eq!(fs::read(&path).unwrap(), b"0123");
    truncate_to(&path, 0).unwrap();
    assert_eq!(fs::read(&path).unwrap(), b"");
    assert_eq!(
        truncate_to(tmp.join("absent"), 0).unwrap_err().kind(),
        io::ErrorKind::NotFound
    );
}

#[test]
fn corruption_is_an_error_not_a_skip() {
    let tmp = TempDir::new("corrupt");
    let path = tmp.join("wal.log");
    let a = encode(&rec(&["SET", "a", "1"]));
    let b = encode(&rec(&["SET", "b", "2"]));
    let c = encode(&rec(&["SET", "c", "3"]));
    let with_middle = |middle: &[u8]| [&a[..], middle, &c[..]].concat();
    let mut flipped_type = b.clone();
    flipped_type[0] = b'+';
    let mut bad_bulk_marker = b.clone();
    bad_bulk_marker[4] = b'#'; // the '$' of the first element
    let mut bad_length = b.clone();
    bad_length[1] = b'x'; // "*x\r\n"
    let mut bad_terminator = b.clone();
    let end = bad_terminator.len();
    bad_terminator[end - 2] = b'X'; // CR after the last element
    let mut short_payload = b.clone();
    short_payload.remove(9); // one byte of "SET" gone: lengths no longer line up
    let nested = b"*1\r\n*1\r\n$1\r\nx\r\n".to_vec();
    let integer_element = b"*1\r\n:5\r\n".to_vec();

    // (name, file contents, records readable before the damage)
    let cases: Vec<(&str, Vec<u8>, usize)> = vec![
        ("type byte in the middle", with_middle(&flipped_type), 1),
        ("bulk marker in the middle", with_middle(&bad_bulk_marker), 1),
        ("array length in the middle", with_middle(&bad_length), 1),
        ("bulk terminator in the middle", with_middle(&bad_terminator), 1),
        ("bytes missing from the middle", with_middle(&short_payload), 1),
        ("garbage between records", with_middle(b"garbage"), 1),
        ("inline command between records", with_middle(b"PING\r\n"), 1),
        ("blank line between records", with_middle(b"\r\n"), 1),
        ("empty array between records", with_middle(b"*0\r\n"), 1),
        ("null array between records", with_middle(b"*-1\r\n"), 1),
        ("nested array", with_middle(&nested), 1),
        ("non-bulk element", with_middle(&integer_element), 1),
        ("garbage at the very start", [b"\0\0\0\0", &a[..]].concat(), 0),
        ("zeros where the tail should be", [&a[..], &b[..], &[0u8; 64][..]].concat(), 2),
        ("text where the tail should be", [&a[..], &b[..], b"oops"].concat(), 2),
        ("bad tail that is cut short", [&a[..], &b[..], b"*3\r\n$3\r\nSETX"].concat(), 2),
        ("damage in the first record", [&flipped_type[..], &a[..]].concat(), 0),
    ];
    for (name, contents, readable) in cases {
        fs::write(&path, &contents).unwrap();
        let mut seen = 0usize;
        let err = replay(&path, |_| {
            seen += 1;
            Ok(())
        })
        .expect_err(name);
        assert_eq!(err.kind(), io::ErrorKind::InvalidData, "{name}");
        let details = corruption(&err).unwrap_or_else(|| panic!("{name}: not a corruption error"));
        assert_eq!(seen, readable, "{name}");
        let expected_offset = if readable == 2 { a.len() + b.len() } else { readable * a.len() };
        assert_eq!(details.offset, expected_offset as u64, "{name}");
        assert_eq!(details.path, path, "{name}");
        assert!(err.to_string().contains("corrupt"), "{name}: {err}");
    }
}

#[test]
fn replay_stops_on_callback_error() {
    let tmp = TempDir::new("callback");
    let path = tmp.join("wal.log");
    let wal = Wal::open(&path, FsyncPolicy::Always).unwrap();
    for i in 0..5 {
        wal.append(&rec(&["N", &i.to_string()])).unwrap();
    }
    wal.close().unwrap();
    let mut seen = 0;
    let err = replay(&path, |_| {
        seen += 1;
        if seen == 3 {
            return Err(io::Error::other("cannot apply"));
        }
        Ok(())
    })
    .unwrap_err();
    assert_eq!(seen, 3);
    assert_eq!(err.to_string(), "cannot apply");
    assert!(corruption(&err).is_none());
}

#[test]
fn replay_handles_records_larger_than_its_read_buffer() {
    let tmp = TempDir::new("large");
    let path = tmp.join("wal.log");
    let wal = Wal::open(&path, FsyncPolicy::EverySec).unwrap();
    let mut expected = Vec::new();
    // Sizes around and well beyond the 64 KiB read size, with small records
    // between, so records straddle buffer refills at many offsets.
    for (i, size) in [0usize, 65_535, 1, 65_536, 65_537, 200_000, 7, 1_000_000, 131_072].iter().enumerate() {
        let value: Vec<u8> = (0..*size).map(|j| ((i + j) % 251) as u8).collect();
        let record = vec![Bytes::from(i.to_string()), Bytes::from(value)];
        wal.append(&record).unwrap();
        expected.push(record);
    }
    wal.close().unwrap();
    assert_eq!(read_all(&path).0, expected);
    // A torn tail inside a large record is still just a torn tail.
    let len = fs::metadata(&path).unwrap().len();
    truncate_to(&path, len - 70_000).unwrap();
    let (records, report) = read_all(&path);
    assert_eq!(records, expected[..expected.len() - 1]);
    assert!(report.is_torn());
    assert_eq!(report.file_len, len - 70_000);
}

// ---------------------------------------------------------------------------
// Snapshot files
// ---------------------------------------------------------------------------

fn write_snapshot(path: &Path, generation: u64, records: &[Record]) {
    let mut writer = SnapshotWriter::create(path, generation).unwrap();
    for r in records {
        writer.write(r).unwrap();
    }
    assert_eq!(writer.records(), records.len() as u64);
    writer.commit().unwrap();
}

#[test]
fn snapshot_round_trip() {
    let tmp = TempDir::new("snap");
    let path = tmp.join("snapshot");
    assert_eq!(read_snapshot(&path), (vec![], None));

    for records in [vec![], vec![rec(&["SET", "a", "1"])], vec![rec(&["SET", "a", "1"]), rec(&["x"])]] {
        write_snapshot(&path, 7, &records);
        let (got, info) = read_snapshot(&path);
        assert_eq!(got, records);
        assert_eq!(info, Some(SnapshotInfo { wal_generation: 7, records: records.len() as u64 }));
        // Plain `replay` reads the same file: header, records, footer.
        let (raw, report) = read_all(&path);
        assert_eq!(raw.len(), records.len() + 2);
        assert_eq!(raw[1..raw.len() - 1], records[..]);
        assert!(!report.is_torn());
        assert_eq!(file_names(tmp.path()), vec!["snapshot"], "no temporary file left");
    }

    // Records that look like the header or footer are just records.
    let tricky = vec![
        rec(&["CACHYON-SNAPSHOT-END", "0"]),
        rec(&["CACHYON-SNAPSHOT", "1", "99"]),
        rec(&["CACHYON-SNAPSHOT-END", "3"]),
    ];
    write_snapshot(&path, u64::MAX, &tricky);
    let (got, info) = read_snapshot(&path);
    assert_eq!(got, tricky);
    assert_eq!(info.unwrap().wal_generation, u64::MAX);
}

#[test]
fn snapshot_appears_atomically() {
    let tmp = TempDir::new("atomic");
    let path = tmp.join("snapshot");
    let old = vec![rec(&["old", "1"]), rec(&["old", "2"])];
    let new: Vec<Record> = (0..5000).map(|i| rec(&["new", &i.to_string()])).collect();
    write_snapshot(&path, 1, &old);
    let old_bytes = fs::read(&path).unwrap();

    // While the new one is being written, and before commit, the old one is
    // untouched and loads.
    let mut writer = SnapshotWriter::create(&path, 2).unwrap();
    for (i, r) in new.iter().enumerate() {
        writer.write(r).unwrap();
        if i % 1000 == 0 {
            assert_eq!(fs::read(&path).unwrap(), old_bytes);
        }
    }
    assert_eq!(file_names(tmp.path()), vec!["snapshot", "snapshot.tmp"]);
    assert_eq!(read_snapshot(&path).0, old);

    // Abandoning it removes the temporary file and leaves the old snapshot.
    drop(writer);
    assert_eq!(file_names(tmp.path()), vec!["snapshot"]);
    assert_eq!(fs::read(&path).unwrap(), old_bytes);

    // Committing replaces it in one step.
    write_snapshot(&path, 2, &new);
    assert_eq!(file_names(tmp.path()), vec!["snapshot"]);
    let (got, info) = read_snapshot(&path);
    assert_eq!(got, new);
    assert_eq!(info, Some(SnapshotInfo { wal_generation: 2, records: 5000 }));
}

#[test]
fn leftover_temporary_file_is_ignored_and_does_not_corrupt_the_next_snapshot() {
    let tmp = TempDir::new("leftover");
    let path = tmp.join("snapshot");
    let old = vec![rec(&["old"])];
    write_snapshot(&path, 1, &old);

    // A "crashed" snapshot: a long temporary file holding a header, many
    // records, and half a record. Longer than the snapshot written next, so a
    // writer that failed to truncate it would leave its tail behind.
    let mut stale = SnapshotWriter::create(&path, 9).unwrap();
    for i in 0..2000 {
        stale.write(&rec(&["stale", &i.to_string()])).unwrap();
    }
    stale.commit().unwrap();
    let mut stale_bytes = fs::read(&path).unwrap();
    stale_bytes.truncate(stale_bytes.len() - 11);
    write_snapshot(&path, 1, &old);
    fs::write(tmp.join("snapshot.tmp"), &stale_bytes).unwrap();

    // Loading ignores it.
    assert_eq!(read_snapshot(&path).0, old);
    assert_eq!(read_snapshot(&path).1.unwrap().wal_generation, 1);

    // The next snapshot is exactly what was written to it.
    let new = vec![rec(&["new", "1"]), rec(&["new", "2"])];
    write_snapshot(&path, 2, &new);
    let (got, info) = read_snapshot(&path);
    assert_eq!(got, new);
    assert_eq!(info, Some(SnapshotInfo { wal_generation: 2, records: 2 }));
    assert_eq!(file_names(tmp.path()), vec!["snapshot"]);
}

#[test]
fn damaged_snapshot_is_rejected() {
    let tmp = TempDir::new("badsnap");
    let good = tmp.join("good");
    let path = tmp.join("snapshot");
    // Including records that look like a footer (with the count that a footer
    // in their place would carry) or like an escaped record.
    let records = vec![
        rec(&["SET", "a", "1"]),
        rec(&["CACHYON-SNAPSHOT-END", "1"]),
        rec(&["CACHYON-SNAPSHOT-ESCAPED", "CACHYON-SNAPSHOT-END", "2"]),
        rec(&["CACHYON-SNAPSHOT-END", "3"]),
        rec(&["SET", "b", "2"]),
    ];
    write_snapshot(&good, 3, &records);
    let bytes = fs::read(&good).unwrap();

    let load = |contents: &[u8]| {
        fs::write(&path, contents).unwrap();
        load_snapshot(&path, |_| Ok(()))
    };
    assert_eq!(load(&bytes).unwrap().unwrap().records, 5);
    // Cut anywhere, including on a record boundary: never a valid snapshot.
    for cut in 0..bytes.len() {
        let err = load(&bytes[..cut]).expect_err(&format!("cut at {cut}"));
        assert!(corruption(&err).is_some(), "cut at {cut}: {err}");
    }
    // A footer whose count disagrees with the contents: a whole record lost
    // from the middle, or one added.
    let footer = encode_v2(&rec(&["CACHYON-SNAPSHOT-END", "5"]));
    let body = &bytes[..bytes.len() - footer.len()];
    assert_eq!(&bytes[body.len()..], &footer[..]);
    for count in ["0", "4", "6"] {
        let wrong = [body, &encode_v2(&rec(&["CACHYON-SNAPSHOT-END", count]))[..]].concat();
        let err = load(&wrong).expect_err(&format!("footer count {count}"));
        assert!(corruption(&err).is_some(), "{err}");
    }
    // A footer-like record that was not escaped, followed by more records,
    // is a footer with trailing records, not data (checked for both V1 and V2).
    let header = encode(&rec(&["CACHYON-SNAPSHOT", "1", "3"]));
    let unescaped = [
        header.clone(),
        encode(&rec(&["CACHYON-SNAPSHOT-END", "0"])),
        encode(&rec(&["SET", "a", "1"])),
        encode(&rec(&["CACHYON-SNAPSHOT-END", "1"])),
    ]
    .concat();
    assert!(corruption(&load(&unescaped).unwrap_err()).is_some());
    // An escape on a record that needs none is not something the writer makes.
    let needless = [
        header,
        encode(&rec(&["CACHYON-SNAPSHOT-ESCAPED", "SET", "a", "1"])),
        encode(&rec(&["CACHYON-SNAPSHOT-END", "1"])),
    ]
    .concat();
    assert!(corruption(&load(&needless).unwrap_err()).is_some());
    // A plain log is not a snapshot.
    let log: Vec<u8> = records.iter().flat_map(encode_v2).collect();
    assert!(corruption(&load(&log).unwrap_err()).is_some());
    // Trailing records after the footer.
    let trailing = [&bytes[..], &encode_v2(&rec(&["SET", "c", "3"]))[..]].concat();
    assert!(corruption(&load(&trailing).unwrap_err()).is_some());
    // An unknown version ("0", "3", "99") is rejected even when properly checksummed.
    for unknown_ver in ["0", "3", "99"] {
        let future = [
            encode_v2(&rec(&["CACHYON-SNAPSHOT", unknown_ver, "3"])),
            encode_v2(&rec(&["SET", "a", "1"])),
            encode_v2(&rec(&["CACHYON-SNAPSHOT-END", "1"])),
        ]
        .concat();
        assert!(
            corruption(&load(&future).unwrap_err()).is_some(),
            "version {unknown_ver}"
        );
    }
}

// ---------------------------------------------------------------------------
// Data directory: recovery and the snapshot-then-discard sequence
// ---------------------------------------------------------------------------

#[test]
fn data_dir_recovers_what_was_appended() {
    let tmp = TempDir::new("dir");
    let dir = tmp.join("data"); // created by `open`
    let (data, recovery, snap, wal) = open_dir(&dir, FsyncPolicy::Always).unwrap();
    assert_eq!(recovery, Recovery::default());
    assert!(snap.is_empty() && wal.is_empty());
    assert_eq!(data.path(), dir);
    let records: Vec<Record> = (0..10).map(|i| rec(&["N", &i.to_string()])).collect();
    for r in &records {
        data.wal().append(r).unwrap();
    }
    data.close().unwrap();
    drop(data);
    assert_eq!(file_names(&dir), vec![wal_name(0)]);

    let (data, recovery, snap, wal) = open_dir(&dir, FsyncPolicy::EverySec).unwrap();
    assert!(snap.is_empty());
    assert_eq!(wal, records);
    assert_eq!(recovery.wal_generation, 0);
    data.wal().append(&rec(&["N", "10"])).unwrap();
    drop(data);
    assert_eq!(recover_all(&dir).len(), 11);
}

#[test]
fn data_dir_is_exclusive() {
    let tmp = TempDir::new("lock");
    let (data, ..) = open_dir(tmp.path(), FsyncPolicy::Always).unwrap();
    let err = open_dir(tmp.path(), FsyncPolicy::Always).err().unwrap();
    assert_eq!(err.kind(), io::ErrorKind::ResourceBusy);
    drop(data);
    open_dir(tmp.path(), FsyncPolicy::Always).unwrap();
}

#[test]
fn snapshot_then_discard_at_every_crash_point() {
    let tmp = TempDir::new("crash");
    let dir = tmp.join("live");
    let crash = |name: &str| {
        let to = tmp.join(name);
        copy_dir(&dir, &to);
        to
    };
    let before: Vec<Record> = (0..20).map(|i| rec(&["before", &i.to_string()])).collect();
    let during: Vec<Record> = (0..7).map(|i| rec(&["during", &i.to_string()])).collect();
    let after: Vec<Record> = (0..5).map(|i| rec(&["after", &i.to_string()])).collect();
    // The "state" a snapshot dumps is simply every record so far.
    let (data, ..) = open_dir(&dir, FsyncPolicy::Always).unwrap();
    for r in &before {
        data.wal().append(r).unwrap();
    }

    // Crash before the snapshot starts.
    let c0 = crash("c0");
    assert_eq!(file_names(&c0), vec![wal_name(0)]);
    assert_eq!(recover_all(&c0), before);

    // Step 1 done: the log is cut. Appends from now on go to generation 1.
    let mut snapshot = data.begin_snapshot().unwrap();
    assert_eq!(data.wal().path(), wal_path(&dir, 1));
    assert_eq!(
        data.begin_snapshot().err().unwrap().kind(),
        io::ErrorKind::ResourceBusy,
        "one snapshot at a time"
    );
    let c1 = crash("c1");
    assert_eq!(file_names(&c1), vec!["snapshot.resp.tmp".to_string(), wal_name(0), wal_name(1)]);
    assert_eq!(recover_all(&c1), before);
    assert_eq!(file_names(&c1), vec![wal_name(0), wal_name(1)], "temp file removed");

    // Step 2 in progress, with appends racing it.
    for (i, r) in before.iter().enumerate() {
        snapshot.write(r).unwrap();
        if i < during.len() {
            data.wal().append(&during[i]).unwrap();
        }
    }
    let c2 = crash("c2");
    let so_far = [before.clone(), during.clone()].concat();
    assert_eq!(recover_all(&c2), so_far);
    // The same crash, but with the temporary file complete except for its
    // final rename: still ignored.
    let c2b = crash("c2b");
    write_snapshot(&c2b.join("elsewhere"), 1, &before);
    fs::rename(c2b.join("elsewhere"), c2b.join("snapshot.resp.tmp")).unwrap();
    assert_eq!(recover_all(&c2b), so_far);

    // Steps 3 and 4.
    let c3 = crash("c3-base");
    snapshot.commit().unwrap();
    assert_eq!(file_names(&dir), vec!["snapshot.resp".to_string(), wal_name(1)]);

    // Crash after the rename but before any old log was deleted: the new
    // snapshot next to the log it already contains.
    fs::remove_file(c3.join("snapshot.resp.tmp")).unwrap();
    fs::copy(snapshot_path(&dir), snapshot_path(&c3)).unwrap();
    assert_eq!(file_names(&c3), vec!["snapshot.resp".to_string(), wal_name(0), wal_name(1)]);
    let (reopened, recovery, from_snapshot, from_wal) = open_dir(&c3, FsyncPolicy::Always).unwrap();
    assert_eq!(from_snapshot, before, "covered log records are not applied twice");
    assert_eq!(from_wal, during);
    assert_eq!(recovery.wal_generation, 1);
    drop(reopened);
    assert_eq!(file_names(&c3), vec!["snapshot.resp".to_string(), wal_name(1)], "covered log deleted");

    // Crash after everything, then more appends, then a clean stop.
    assert_eq!(recover_all(&crash("c4")), so_far);
    for r in &after {
        data.wal().append(r).unwrap();
    }
    data.close().unwrap();
    drop(data);
    let (_, recovery, from_snapshot, from_wal) = open_dir(&dir, FsyncPolicy::Always).unwrap();
    assert_eq!(from_snapshot, before);
    assert_eq!(from_wal, [during, after].concat());
    assert_eq!(recovery.wal_generation, 1);
}

#[test]
fn abandoned_snapshot_loses_nothing_and_the_next_one_covers_it() {
    let tmp = TempDir::new("abandon");
    let dir = &tmp.join("live");
    let (data, ..) = open_dir(dir, FsyncPolicy::Always).unwrap();
    let mut all = Vec::new();
    let mut add = |data: &DataDir, tag: &str| {
        for i in 0..4 {
            let r = rec(&[tag, &i.to_string()]);
            data.wal().append(&r).unwrap();
            all.push(r);
        }
        all.clone()
    };
    add(&data, "a");
    let mut abandoned = data.begin_snapshot().unwrap();
    abandoned.write(&rec(&["partial"])).unwrap();
    drop(abandoned);
    assert_eq!(file_names(dir), vec![wal_name(0), wal_name(1)]);
    let state = add(&data, "b");

    // A crash here: no snapshot, two log generations, replayed in order.
    let copy = tmp.join("copy");
    copy_dir(dir, &copy);
    assert_eq!(recover_all(&copy), state);

    // The next snapshot covers both generations and removes both files.
    let mut snapshot = data.begin_snapshot().unwrap();
    for r in &state {
        snapshot.write(r).unwrap();
    }
    snapshot.commit().unwrap();
    assert_eq!(file_names(dir), vec!["snapshot.resp".to_string(), wal_name(2)]);
    let state = add(&data, "c");
    drop(data);
    let (data, recovery, from_snapshot, from_wal) = open_dir(dir, FsyncPolicy::Always).unwrap();
    assert_eq!(recovery.wal_generation, 2);
    assert_eq!(from_snapshot.len(), 8);
    assert_eq!([from_snapshot, from_wal].concat(), state);

    // Generations keep counting up across restarts.
    data.begin_snapshot().unwrap().commit().unwrap();
    assert_eq!(file_names(dir), vec!["snapshot.resp".to_string(), wal_name(3)]);
}

#[test]
fn snapshots_racing_appends_recover_exactly_the_applied_state() {
    for policy in [FsyncPolicy::Always, FsyncPolicy::EverySec] {
        let tmp = TempDir::new("race");
        let dir = tmp.path().to_path_buf();
        let (data, ..) = open_dir(&dir, policy).unwrap();
        let data = Arc::new(data);
        // Stands in for the engine: the state is the list of applied records,
        // and its mutex is the lock that orders apply + submit.
        let model: Arc<Mutex<Vec<Record>>> = Arc::new(Mutex::new(Vec::new()));
        let stop = Arc::new(AtomicBool::new(false));
        let (threads, count) = (4, 150);

        let appenders: Vec<_> = (0..threads)
            .map(|t| {
                let (data, model) = (Arc::clone(&data), Arc::clone(&model));
                thread::spawn(move || {
                    for i in 0..count {
                        let record = rec(&["R", &t.to_string(), &i.to_string()]);
                        let ticket = {
                            let mut state = model.lock().unwrap();
                            state.push(record.clone());
                            data.wal().submit(&record).unwrap()
                        };
                        // Durability is awaited outside the lock.
                        data.wal().wait(ticket).unwrap();
                    }
                })
            })
            .collect();

        let snapshotter = {
            let (data, model, stop) = (Arc::clone(&data), Arc::clone(&model), Arc::clone(&stop));
            thread::spawn(move || {
                let mut committed = 0;
                let mut round = 0;
                while !stop.load(Ordering::SeqCst) {
                    // Cut the log and capture the state under the same lock.
                    let (mut snapshot, state) = {
                        let state = model.lock().unwrap();
                        (data.begin_snapshot().unwrap(), state.clone())
                    };
                    for record in &state {
                        snapshot.write(record).unwrap();
                    }
                    round += 1;
                    if round % 3 == 0 {
                        drop(snapshot); // every third one is abandoned
                    } else {
                        snapshot.commit().unwrap();
                        committed += 1;
                    }
                    thread::sleep(Duration::from_millis(3));
                }
                committed
            })
        };

        for h in appenders {
            h.join().unwrap();
        }
        stop.store(true, Ordering::SeqCst);
        let committed = snapshotter.join().unwrap();
        assert!(committed >= 1, "the test must actually exercise a snapshot");
        data.close().unwrap();
        drop(data);

        let expected = model.lock().unwrap().clone();
        assert_eq!(expected.len(), threads * count);
        let (_, recovery, from_snapshot, from_wal) = open_dir(&dir, policy).unwrap();
        assert_eq!(
            recovery.snapshot_records + recovery.wal_records,
            expected.len() as u64,
            "each record is recovered exactly once"
        );
        let recovered = [from_snapshot, from_wal].concat();
        assert!(recovered == expected, "recovered state differs from the applied state");
    }
}

#[test]
fn recovery_truncates_a_torn_tail_and_appends_cleanly() {
    let tmp = TempDir::new("dirtorn");
    let dir = tmp.path();
    let records: Vec<Record> = (0..6).map(|i| rec(&["N", &i.to_string()])).collect();
    let (data, ..) = open_dir(dir, FsyncPolicy::Always).unwrap();
    for r in &records {
        data.wal().append(r).unwrap();
    }
    drop(data);
    let path = wal_path(dir, 0);
    let len = fs::metadata(&path).unwrap().len();
    truncate_to(&path, len - 3).unwrap();

    let (data, recovery, _, from_wal) = open_dir(dir, FsyncPolicy::Always).unwrap();
    assert_eq!(from_wal, records[..5]);
    assert_eq!(recovery.truncated_bytes, encode_v2(&records[5]).len() as u64 - 3);
    data.wal().append(&rec(&["N", "new"])).unwrap();
    drop(data);
    let mut expected = records[..5].to_vec();
    expected.push(rec(&["N", "new"]));
    assert_eq!(recover_all(dir), expected);
}

#[test]
fn recovery_judges_torn_tails_by_what_follows() {
    let whole = [encode(&rec(&["a"])), encode(&rec(&["b"]))].concat();
    let torn = &whole[..whole.len() - 2];

    // Torn, followed only by an empty generation (a crash right after a
    // rotation created the next file, or a rotation that failed to clean up):
    // a crash artefact, repaired.
    let tmp = TempDir::new("tornempty");
    fs::write(wal_path(tmp.path(), 0), torn).unwrap();
    fs::write(wal_path(tmp.path(), 1), b"").unwrap();
    let (data, recovery, _, from_wal) = open_dir(tmp.path(), FsyncPolicy::Always).unwrap();
    assert_eq!(from_wal, vec![rec(&["a"])]);
    assert_eq!(recovery.wal_generation, 1);
    assert!(recovery.truncated_bytes > 0);
    data.wal().append(&rec(&["c"])).unwrap();
    drop(data);
    assert_eq!(recover_all(tmp.path()), vec![rec(&["a"]), rec(&["c"])]);

    // Torn, followed by records: no crash produces that.
    let tmp = TempDir::new("tornfull");
    fs::write(wal_path(tmp.path(), 0), torn).unwrap();
    fs::write(wal_path(tmp.path(), 1), encode(&rec(&["c"]))).unwrap();
    let err = open_dir(tmp.path(), FsyncPolicy::Always).err().unwrap();
    assert_eq!(corruption(&err).unwrap().path, wal_path(tmp.path(), 0));
    assert_eq!(fs::read(wal_path(tmp.path(), 0)).unwrap(), torn, "nothing was repaired");

    // Corruption in any generation is an error.
    let tmp = TempDir::new("dircorrupt");
    fs::write(wal_path(tmp.path(), 0), b"*1\r\n$1\r\na\r\njunk").unwrap();
    let err = open_dir(tmp.path(), FsyncPolicy::Always).err().unwrap();
    assert_eq!(corruption(&err).unwrap().offset, 11);
}

#[test]
fn recovery_rejects_a_missing_or_damaged_snapshot() {
    // Log starts at generation 3 but there is no snapshot: the snapshot that
    // covered generations 0..3 is gone.
    let tmp = TempDir::new("nosnap");
    fs::write(wal_path(tmp.path(), 3), encode(&rec(&["a"]))).unwrap();
    let err = open_dir(tmp.path(), FsyncPolicy::Always).err().unwrap();
    assert!(corruption(&err).is_some(), "{err}");
    assert!(wal_path(tmp.path(), 3).exists());

    // A truncated snapshot is an error, and the logs are left alone.
    let tmp = TempDir::new("cutsnap");
    write_snapshot(&snapshot_path(tmp.path()), 2, &[rec(&["a"]), rec(&["b"])]);
    let len = fs::metadata(snapshot_path(tmp.path())).unwrap().len();
    truncate_to(snapshot_path(tmp.path()), len - 1).unwrap();
    fs::write(wal_path(tmp.path(), 1), encode(&rec(&["old"]))).unwrap();
    let err = open_dir(tmp.path(), FsyncPolicy::Always).err().unwrap();
    assert!(corruption(&err).is_some(), "{err}");
    assert!(wal_path(tmp.path(), 1).exists());

    // A snapshot on its own (restored from a backup) is fine.
    let tmp = TempDir::new("onlysnap");
    write_snapshot(&snapshot_path(tmp.path()), 5, &[rec(&["a"])]);
    let (data, recovery, from_snapshot, from_wal) = open_dir(tmp.path(), FsyncPolicy::Always).unwrap();
    assert_eq!((from_snapshot, from_wal), (vec![rec(&["a"])], vec![]));
    assert_eq!(recovery.wal_generation, 5);
    data.wal().append(&rec(&["b"])).unwrap();
    drop(data);
    assert_eq!(recover_all(tmp.path()), vec![rec(&["a"]), rec(&["b"])]);
}

#[test]
fn recovery_stops_on_callback_error() {
    let tmp = TempDir::new("dircallback");
    let (data, ..) = open_dir(tmp.path(), FsyncPolicy::Always).unwrap();
    data.wal().append(&rec(&["a"])).unwrap();
    drop(data);
    let err = DataDir::open(tmp.path(), FsyncPolicy::Always, |_, _| Err(io::Error::other("no")))
        .err()
        .unwrap();
    assert_eq!(err.to_string(), "no");
    // The failed open released its lock and damaged nothing.
    assert_eq!(recover_all(tmp.path()), vec![rec(&["a"])]);
}

// ---------------------------------------------------------------------------
// Errors when files cannot be written
// ---------------------------------------------------------------------------

#[test]
fn opening_a_directory_as_a_log_fails() {
    let tmp = TempDir::new("isdir");
    let err = Wal::open(tmp.path(), FsyncPolicy::Always).unwrap_err();
    assert_ne!(err.kind(), io::ErrorKind::NotFound, "{err}");
    assert!(replay(tmp.path(), |_| Ok(())).is_err());
    assert!(truncate_to(tmp.path(), 0).is_err());
    assert!(load_snapshot(tmp.path(), |_| Ok(())).is_err());
    // A snapshot cannot replace a directory either, and says so at commit
    // without leaving its temporary file.
    let target = tmp.join("sub");
    fs::create_dir(&target).unwrap();
    let mut writer = SnapshotWriter::create(&target, 0).unwrap();
    writer.write(&rec(&["a"])).unwrap();
    assert!(writer.commit().is_err());
    assert_eq!(file_names(tmp.path()), vec!["sub"]);
    // A log whose parent does not exist.
    let err = Wal::open(tmp.join("no/such/dir/wal.log"), FsyncPolicy::Always).unwrap_err();
    assert_eq!(err.kind(), io::ErrorKind::NotFound);
}

#[test]
fn read_only_directory_is_reported() {
    let tmp = TempDir::new("rodir");
    let dir = tmp.join("data");
    fs::create_dir(&dir).unwrap();
    let existing = dir.join("existing.log");
    let wal = Wal::open(&existing, FsyncPolicy::Always).unwrap();
    wal.append(&rec(&["a"])).unwrap();
    let old_snapshot = vec![rec(&["old"])];
    write_snapshot(&dir.join("snapshot"), 0, &old_snapshot);
    if !make_dir_readonly(&dir) {
        return;
    }

    // New files cannot be created.
    let err = Wal::open(dir.join("new.log"), FsyncPolicy::Always).unwrap_err();
    assert_eq!(err.kind(), io::ErrorKind::PermissionDenied);
    let err = SnapshotWriter::create(dir.join("snapshot"), 1).err().unwrap();
    assert_eq!(err.kind(), io::ErrorKind::PermissionDenied);
    assert_eq!(read_snapshot(&dir.join("snapshot")).0, old_snapshot);

    // Rotation fails, and the log carries on in its current file.
    let err = wal.rotate(dir.join("next.log")).unwrap_err();
    assert_eq!(err.kind(), io::ErrorKind::PermissionDenied);
    assert_eq!(wal.path(), existing);
    wal.append(&rec(&["b"])).unwrap();
    wal.close().unwrap();
    assert_eq!(read_all(&existing).0, vec![rec(&["a"]), rec(&["b"])]);

    // A read-only file cannot be opened for appending or truncated.
    set_readonly(&existing, true);
    let err = Wal::open(&existing, FsyncPolicy::Always).unwrap_err();
    assert_eq!(err.kind(), io::ErrorKind::PermissionDenied);
    assert!(truncate_to(&existing, 0).is_err());
    assert_eq!(read_all(&existing).0.len(), 2, "still readable");

    // A data directory that cannot be written cannot be opened.
    assert!(open_dir(&dir, FsyncPolicy::Always).is_err());
    set_readonly(&dir, false);
}

#[test]
fn snapshot_in_a_read_only_data_dir_fails_without_losing_data() {
    let tmp = TempDir::new("rosnap");
    let dir = tmp.join("data");
    let (data, ..) = open_dir(&dir, FsyncPolicy::Always).unwrap();
    data.wal().append(&rec(&["a"])).unwrap();
    if !make_dir_readonly(&dir) {
        return;
    }
    let err = data.begin_snapshot().err().unwrap();
    assert_eq!(err.kind(), io::ErrorKind::PermissionDenied);
    // The log is still usable, in the same file.
    data.wal().append(&rec(&["b"])).unwrap();
    assert_eq!(data.wal().path(), wal_path(&dir, 0));

    // Once the directory is writable again, snapshots work.
    set_readonly(&dir, false);
    let mut snapshot = data.begin_snapshot().unwrap();
    snapshot.write(&rec(&["a"])).unwrap();
    snapshot.write(&rec(&["b"])).unwrap();
    snapshot.commit().unwrap();
    data.wal().append(&rec(&["c"])).unwrap();
    drop(data);
    assert_eq!(recover_all(&dir), vec![rec(&["a"]), rec(&["b"]), rec(&["c"])]);
}

// ---------------------------------------------------------------------------
// V2 XXH3-64 checksum framing, torn-tail cuts, corruption, & V1 compatibility
// ---------------------------------------------------------------------------

#[test]
fn v2_torn_tail_at_every_byte_across_multiple_checksummed_records() {
    let tmp = TempDir::new("v2-torn-every-byte");
    let seed_path = tmp.join("seed.log");
    let path = tmp.join("wal.log");
    let records: Vec<Record> = vec![
        rec(&["SET", "key", "value"]),
        rec(&["RPUSH", "list", "a", "", "c"]),
        vec![
            Bytes::from_static(b"SET"),
            Bytes::from_static(b"bin\r\n!not_a_header\r\n"),
            Bytes::from_static(b"!0123456789abcdef\r\n*2\r\n$3\r\nfoo\r\n\0"),
            Bytes::from_static(b""),
        ],
    ];
    let wal = Wal::open(&seed_path, FsyncPolicy::Always).unwrap();
    for r in &records {
        wal.append(r).unwrap();
    }
    wal.close().unwrap();

    let encoded: Vec<Vec<u8>> = records.iter().map(encode_v2).collect();
    let full = fs::read(&seed_path).unwrap();
    assert_eq!(full, encoded.concat());
    let boundaries: Vec<usize> = encoded
        .iter()
        .scan(0, |end, e| {
            *end += e.len();
            Some(*end)
        })
        .collect();
    let extra = rec(&["APPENDED", "after", "v2-truncation"]);

    for cut in 0..=full.len() {
        fs::write(&path, &full[..cut]).unwrap();
        let complete = boundaries.iter().filter(|&&b| b <= cut).count();
        let valid = if complete == 0 { 0 } else { boundaries[complete - 1] };

        let (got, report) = read_all(&path);
        assert_eq!(got, records[..complete], "cut at byte {cut}");
        assert_eq!(report.valid_len, valid as u64, "cut at byte {cut}");
        assert_eq!(report.file_len, cut as u64, "cut at byte {cut}");
        assert_eq!(report.is_torn(), cut != valid, "cut at byte {cut}");
        assert_eq!(report.torn_bytes(), (cut - valid) as u64, "cut at byte {cut}");

        // Truncate to `report.valid_len`, append a fresh V2 record, and re-read
        // across EVERY cut byte 0..=full.len() (covering every byte of every
        // `!<16-hex>\r\n` header and every RESP payload byte).
        truncate_to(&path, report.valid_len).unwrap();
        assert_eq!(fs::metadata(&path).unwrap().len(), valid as u64);
        let wal = Wal::open(&path, FsyncPolicy::EverySec).unwrap();
        wal.append(&extra).unwrap();
        wal.close().unwrap();
        let (got_after, report_after) = read_all(&path);
        let mut expected = records[..complete].to_vec();
        expected.push(extra.clone());
        assert_eq!(got_after, expected, "recovery after cut at byte {cut}");
        assert!(!report_after.is_torn(), "cut at byte {cut}");
    }
}

#[test]
fn single_bit_payload_and_header_corruption_detected_in_wal_and_snapshot() {
    let tmp = TempDir::new("v2-bitflip");
    let wal_file = tmp.join("wal.log");
    let records = vec![
        rec(&["SET", "alpha", "11111111"]),
        rec(&["HSET", "beta", "field", "22222222"]),
        rec(&["RPUSH", "gamma", "33333333", "44444444"]),
    ];
    let encoded: Vec<Vec<u8>> = records.iter().map(encode_v2).collect();
    let starts: Vec<usize> = std::iter::once(0)
        .chain(encoded.iter().scan(0, |acc, e| {
            *acc += e.len();
            Some(*acc)
        }))
        .collect();
    let clean_wal = encoded.concat();

    // 1. Single-bit payload flips in every record of a V2 WAL (keeping RESP syntax valid).
    for (rec_idx, &rec_offset) in starts[..records.len()].iter().enumerate() {
        let rec_end = starts[rec_idx + 1];
        // Flip every bit of the final value's payload bytes (just before trailing `\r\n`).
        for byte_pos in (rec_end - 10)..(rec_end - 2) {
            for bit in 0..8u8 {
                let mut damaged = clean_wal.clone();
                damaged[byte_pos] ^= 1u8 << bit;
                fs::write(&wal_file, &damaged).unwrap();
                let mut applied = 0usize;
                let err = replay(&wal_file, |_| {
                    applied += 1;
                    Ok(())
                })
                .expect_err("single-bit payload flip in WAL must fail checksum");
                let info = corruption(&err).expect("must report Corruption");
                assert_eq!(applied, rec_idx, "byte {byte_pos} bit {bit}");
                assert_eq!(info.offset, rec_offset as u64, "byte {byte_pos} bit {bit}");
                assert!(
                    info.reason.contains("checksum mismatch"),
                    "unexpected reason: {}",
                    info.reason
                );
            }
        }
        // Flipping any hex digit inside `!<16-hex>\r\n` to a different valid lowercase hex digit
        // must fail with `record checksum mismatch` at `rec_offset`.
        for hex_idx in 1..=16 {
            let mut damaged = clean_wal.clone();
            damaged[rec_offset + hex_idx] = if damaged[rec_offset + hex_idx] == b'0' {
                b'1'
            } else {
                b'0'
            };
            fs::write(&wal_file, &damaged).unwrap();
            let err = replay(&wal_file, |_| Ok(())).unwrap_err();
            let info = corruption(&err).unwrap();
            assert_eq!(info.offset, rec_offset as u64);
            assert!(info.reason.contains("checksum mismatch"), "{}", info.reason);
        }
    }

    // 2. Strict `!` checksum-header grammar: non-hex garbage (`!zzzz`), uppercase hex,
    // malformed CRLF, and non-`*` RESP lead byte must fail IMMEDIATELY as `Corruption`
    // at `offset` (even when truncated < 19 bytes at EOF — never mistaken for a torn tail!).
    let prefix_len = encoded[0].len();
    let bad_tails: &[(&str, &[u8])] = &[
        ("short non-hex !z at EOF", b"!z"),
        ("garbage !zzzz at EOF", b"!zzzz"),
        ("uppercase hex at EOF", b"!0123456789abcdeF"),
        ("uppercase hex full frame", b"!0123456789ABCDEF\r\n*1\r\n$1\r\na\r\n"),
        ("space in hex", b"!0123 56789abcdef"),
        ("NUL in hex", b"!0123\0"),
        ("LF instead of CR at byte 17", b"!0123456789abcdef\n"),
        ("bad byte at byte 17", b"!0123456789abcdefX"),
        ("bad byte after CR at byte 18", b"!0123456789abcdef\rX"),
        ("inline command after valid header", b"!0123456789abcdef\r\nPING\r\n"),
        ("non-array RESP after valid header", b"!0123456789abcdef\r\n+OK\r\n"),
    ];
    for (label, tail) in bad_tails {
        let contents = [&encoded[0][..], tail].concat();
        fs::write(&wal_file, &contents).unwrap();
        let mut applied = 0usize;
        let err = replay(&wal_file, |_| {
            applied += 1;
            Ok(())
        })
        .expect_err(label);
        let info = corruption(&err).unwrap_or_else(|| panic!("{label}: expected Corruption"));
        assert_eq!(applied, 1, "{label}");
        assert_eq!(info.offset, prefix_len as u64, "{label}");
    }

    // 3. Single-bit payload & header corruption in a V2 Snapshot (header, body records, footer).
    let snap_good = tmp.join("good.snap");
    let snap_bad = tmp.join("bad.snap");
    write_snapshot(&snap_good, 11, &records);
    let clean_snap = fs::read(&snap_good).unwrap();
    let hdr_bytes = encode_v2(&rec(&["CACHYON-SNAPSHOT", "2", "11"]));
    let ftr_bytes = encode_v2(&rec(&["CACHYON-SNAPSHOT-END", "3"]));
    let snap_offsets = [
        0usize,
        hdr_bytes.len(),
        hdr_bytes.len() + encoded[0].len(),
        hdr_bytes.len() + encoded[0].len() + encoded[1].len(),
        clean_snap.len() - ftr_bytes.len(),
    ];
    assert_eq!(
        snap_offsets[4],
        hdr_bytes.len() + encoded[0].len() + encoded[1].len() + encoded[2].len()
    );
    for w in 0..snap_offsets.len() {
        let rec_start = snap_offsets[w];
        let rec_end = if w + 1 < snap_offsets.len() {
            snap_offsets[w + 1]
        } else {
            clean_snap.len()
        };
        // Flip 1 bit in the final bulk payload byte of this record (header, body, or footer).
        let target_byte = rec_end - 3;
        for bit in 0..8u8 {
            let mut damaged = clean_snap.clone();
            damaged[target_byte] ^= 1u8 << bit;
            fs::write(&snap_bad, &damaged).unwrap();
            let err = load_snapshot(&snap_bad, |_| Ok(())).unwrap_err();
            let info = corruption(&err).unwrap();
            assert_eq!(
                info.offset, rec_start as u64,
                "snapshot record {w} bit {bit} reported wrong offset"
            );
            assert!(info.reason.contains("checksum mismatch"), "{}", info.reason);
        }
    }
}

#[test]
fn v2_snapshot_rejects_unchecksummed_records_and_reports_exact_offsets() {
    let tmp = TempDir::new("v2-strict");
    let path = tmp.join("snapshot.resp");
    let r0 = rec(&["STRING", "k0", "", "v0"]);
    let r1 = rec(&["STRING", "k1", "", "v1"]);

    // 1. Un-checksummed `*` V2 header -> rejected at offset 0.
    let unchecksummed_hdr = [
        encode(&rec(&["CACHYON-SNAPSHOT", "2", "5"])),
        encode_v2(&r0),
        encode_v2(&rec(&["CACHYON-SNAPSHOT-END", "1"])),
    ]
    .concat();
    fs::write(&path, &unchecksummed_hdr).unwrap();
    let err = load_snapshot(&path, |_| Ok(())).unwrap_err();
    assert_eq!(corruption(&err).unwrap().offset, 0);

    // 2. Un-checksummed `*` body record inside V2 snapshot -> rejected at exact record offset.
    let v2_hdr = encode_v2(&rec(&["CACHYON-SNAPSHOT", "2", "5"]));
    let v2_r0 = encode_v2(&r0);
    let v1_r1 = encode(&r1);
    let v2_ftr = encode_v2(&rec(&["CACHYON-SNAPSHOT-END", "2"]));
    let mixed_body = [v2_hdr.clone(), v2_r0.clone(), v1_r1, v2_ftr.clone()].concat();
    fs::write(&path, &mixed_body).unwrap();
    let err = load_snapshot(&path, |_| Ok(())).unwrap_err();
    let info = corruption(&err).unwrap();
    assert_eq!(info.offset, (v2_hdr.len() + v2_r0.len()) as u64);
    assert!(info.reason.contains("missing checksum"), "{}", info.reason);

    // 3. Un-checksummed `*` footer inside V2 snapshot -> rejected at exact footer offset.
    let v2_r1 = encode_v2(&r1);
    let v1_ftr = encode(&rec(&["CACHYON-SNAPSHOT-END", "2"]));
    let mixed_footer = [v2_hdr.clone(), v2_r0.clone(), v2_r1.clone(), v1_ftr].concat();
    fs::write(&path, &mixed_footer).unwrap();
    let err = load_snapshot(&path, |_| Ok(())).unwrap_err();
    let info = corruption(&err).unwrap();
    assert_eq!(
        info.offset,
        (v2_hdr.len() + v2_r0.len() + v2_r1.len()) as u64
    );

    // 4. Un-checksummed `*` trailing record after V2 footer -> rejected at exact trailing offset.
    let trailing_v1 = [
        v2_hdr.clone(),
        v2_r0.clone(),
        v2_r1.clone(),
        v2_ftr.clone(),
        encode(&r0),
    ]
    .concat();
    fs::write(&path, &trailing_v1).unwrap();
    let err = load_snapshot(&path, |_| Ok(())).unwrap_err();
    assert_eq!(
        corruption(&err).unwrap().offset,
        (v2_hdr.len() + v2_r0.len() + v2_r1.len() + v2_ftr.len()) as u64
    );

    // 5. Malformed escaped record inside V2 snapshot reports byte-exact V2 offset
    // (including 19-byte checksum prefixes of preceding records).
    let bad_escape_v2 = [
        v2_hdr.clone(),
        v2_r0.clone(),
        encode_v2(&rec(&["CACHYON-SNAPSHOT-ESCAPED", "STRING", "k", "", "v"])),
        v2_ftr,
    ]
    .concat();
    fs::write(&path, &bad_escape_v2).unwrap();
    let err = load_snapshot(&path, |_| Ok(())).unwrap_err();
    let info = corruption(&err).unwrap();
    assert_eq!(info.offset, (v2_hdr.len() + v2_r0.len()) as u64);
    assert!(info.reason.contains("malformed escaped record"), "{}", info.reason);
}

#[test]
fn v1_backward_compatibility_for_fixtures_and_mixed_v1_v2_wal_upgrade() {
    // 1. Existing V1 fixture (`tests/fixtures/before_databases`) loads cleanly.
    let fixture = Path::new(env!("CARGO_MANIFEST_DIR")).join("tests/fixtures/before_databases");
    let (snap_records, snap_info) = read_snapshot(&fixture.join("snapshot.resp"));
    assert_eq!(
        snap_info,
        Some(SnapshotInfo {
            wal_generation: 1,
            records: snap_records.len() as u64
        })
    );
    assert!(!snap_records.is_empty());
    let (wal_records, wal_report) = read_all(&fixture.join("wal-00000000000000000001.log"));
    assert!(!wal_records.is_empty());
    assert!(!wal_report.is_torn());

    // 2. DataDir upgrade path: V1 `"1"` snapshot + V1 `*` WAL with torn V1 tail
    // -> recover & truncate -> append V2 `!` records into the same WAL file
    // -> reopen mixed V1+V2 WAL -> snapshot (upgrading on disk to V2 `"2"`) -> reopen.
    let tmp = TempDir::new("v1-to-v2-upgrade");
    let dir = tmp.join("data");
    fs::create_dir_all(&dir).unwrap();
    let s0 = rec(&["SET", "from_v1_snap", "1"]);
    let w0 = rec(&["SET", "from_v1_wal", "2"]);
    let v1_snap = [
        encode(&rec(&["CACHYON-SNAPSHOT", "1", "3"])),
        encode(&s0),
        encode(&rec(&["CACHYON-SNAPSHOT-END", "1"])),
    ]
    .concat();
    fs::write(snapshot_path(&dir), &v1_snap).unwrap();
    let mut v1_wal_torn = encode(&w0);
    v1_wal_torn.extend_from_slice(b"*3\r\n$3\r\nSET\r\n$");
    fs::write(wal_path(&dir, 3), &v1_wal_torn).unwrap();

    let (data, recovery, from_snap, from_wal) = open_dir(&dir, FsyncPolicy::Always).unwrap();
    assert_eq!(from_snap, vec![s0.clone()]);
    assert_eq!(from_wal, vec![w0.clone()]);
    assert_eq!(recovery.truncated_bytes, 14);
    assert_eq!(recovery.wal_generation, 3);

    // Appending now writes a V2 `!` checksummed record directly after the V1 `*` record in wal-3.
    let w1 = rec(&["SET", "from_v2_wal", "3"]);
    data.wal().append(&w1).unwrap();
    data.close().unwrap();
    drop(data);

    let wal3_bytes = fs::read(wal_path(&dir, 3)).unwrap();
    assert_eq!(wal3_bytes[0], b'*', "first record remains legacy V1");
    assert_eq!(
        wal3_bytes[encode(&w0).len()],
        b'!',
        "appended record is V2 checksum-framed"
    );

    // Reopen replays V1 snapshot + mixed V1/V2 WAL cleanly.
    let (data, _, from_snap2, from_wal2) = open_dir(&dir, FsyncPolicy::Always).unwrap();
    assert_eq!(from_snap2, vec![s0.clone()]);
    assert_eq!(from_wal2, vec![w0.clone(), w1.clone()]);

    // Taking a new snapshot upgrades `snapshot.resp` to V2 `"2"` checksummed format.
    let mut snap = data.begin_snapshot().unwrap();
    for r in [&s0, &w0, &w1] {
        snap.write(r).unwrap();
    }
    snap.commit().unwrap();
    let w2 = rec(&["SET", "post_upgrade", "4"]);
    data.wal().append(&w2).unwrap();
    data.close().unwrap();
    drop(data);

    let upgraded_snap = fs::read(snapshot_path(&dir)).unwrap();
    assert_eq!(upgraded_snap[0], b'!');
    assert!(upgraded_snap.starts_with(&encode_v2(&rec(&["CACHYON-SNAPSHOT", "2", "4"]))));
    assert_eq!(recover_all(&dir), vec![s0, w0, w1, w2]);
}
