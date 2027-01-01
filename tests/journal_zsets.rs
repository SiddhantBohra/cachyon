//! The journal and the sorted-set commands that write to more than one key or
//! in more than one way: `ZRANGESTORE`, `ZUNIONSTORE`, `ZINTERSTORE`,
//! `ZDIFFSTORE`, `ZREMRANGEBYLEX`, `ZMPOP`, `ZMOVE` and `ZMOVEMEMBER`. All of
//! them are deterministic, so they are logged as themselves; what is checked
//! here is that replaying them gives the same store, and that one which
//! changed nothing is not logged. (`tests/journal.rs` has the same helpers
//! and the tests of the journal itself.)

use bytes::Bytes;
use cachyon::engine::Engine;
use cachyon::journal::Journal;
use cachyon::persist::FsyncPolicy;
use cachyon::resp::Resp;
use cachyon::store::Store;
use cachyon::value::ValueRef;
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
            "cachyon-journal-zsets-{tag}-{}-{}",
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
fn contents(engine: &Engine) -> BTreeMap<Vec<u8>, (String, Option<u64>)> {
    let store = engine.store();
    let mut all = BTreeMap::new();
    for index in 0..store.shard_count() {
        let shard = store.lock_shard(index);
        for (key, value, expiry) in shard.iter_all() {
            let text = match value {
                ValueRef::ZSet(zset) => {
                    let items: Vec<_> = zset.iter().map(|(m, s)| (m, s.to_bits())).collect();
                    format!("zset {items:?}")
                }
                ValueRef::Set(set) => {
                    let mut members: Vec<_> = set.iter().map(|member| (member, set.expiry_of(&member))).collect();
                    members.sort();
                    format!("set {members:?} {}", set.tracks_expiry())
                }
                other => format!("{other:?}"),
            };
            all.insert(key.to_vec(), (text, expiry));
        }
    }
    all
}

/// Close `journal`, reopen `dir` and check the recovered store matches.
fn reopen_matches(dir: &Path, engine: Engine, journal: Arc<Journal>) -> Engine {
    let before = contents(&engine);
    journal.close().unwrap();
    // The directory stays locked until every handle on it is gone.
    drop((engine, journal));
    let (recovered, journal) = open(dir);
    journal.close().unwrap();
    assert_eq!(contents(&recovered), before);
    recovered
}

const T: u64 = 1_700_000_000_000;

#[test]
fn sorted_set_writes_replay_exactly() {
    let dir = TempDir::new("replay");
    let (engine, journal) = open(dir.path());
    for line in [
        "ZADD z1 1 a 2 b 3 c 4 d 5 e",
        "ZADD z2 10 b 20 c 30 d",
        "ZADD lx 0 a 0 b 0 c 0 d 0 e",
        "SADD plain a b z",
        "ZRANGESTORE r1 z1 1 3",
        "ZRANGESTORE r2 z1 4 2 BYSCORE REV LIMIT 1 2",
        "ZRANGESTORE r3 lx [b (e BYLEX",
        "SET gone v",
        "ZRANGESTORE gone z1 50 60",
        "ZUNIONSTORE u1 3 z1 z2 plain WEIGHTS 2 0.5 -1 AGGREGATE MAX",
        "ZINTERSTORE i1 2 z1 z2 WEIGHTS 1 0",
        "ZDIFFSTORE d1 2 z1 z2",
        "SET over v EX 100",
        "ZUNIONSTORE over 1 z2",
        "ZINTERSTORE r1 2 r1 missing",
        "ZREMRANGEBYLEX lx (a [c",
        "ZMPOP 3 missing z2 z1 MAX COUNT 2",
        "ZMOVE z1 m1 MIN COUNT 2",
        "ZMOVE z1 m1 BYSCORE 4 4",
        "ZMOVE z1 z2 MAX",
        "ZADD z1 1 a 2 b 3 c",
        "EXPIRE m1 100",
        // m1 has a and b already, so NX moves only c2.
        "ZADD z1 9 c2",
        "ZMOVEMEMBER z1 m1 NX MEMBERS 4 a b c2 nope",
        "ZMOVEMEMBER z1 u1 XX MEMBERS 1 c",
        // The last member leaves, and the source with it.
        "ZMOVEMEMBER lx m2 MEMBERS 3 a d e",
    ] {
        let reply = run(&engine, T, line);
        assert!(!matches!(reply, Resp::Error(_)), "{line}: {reply:?}");
    }
    // The script did what it was meant to, in the engine that wrote it.
    assert_eq!(run(&engine, T, "EXISTS gone r1 lx"), Resp::Integer(0));
    assert_eq!(run(&engine, T, "ZCARD m1"), Resp::Integer(4));
    assert_eq!(run(&engine, T, "ZCARD m2"), Resp::Integer(3));
    assert_eq!(run(&engine, T, "ZCARD z1"), Resp::Integer(2));
    assert_eq!(run(&engine, T, "TTL over"), Resp::Integer(-1));
    let recovered = reopen_matches(dir.path(), engine, journal);
    assert_eq!(run(&recovered, T, "ZCARD m1"), Resp::Integer(4));
    assert_eq!(run(&recovered, T, "TTL m1"), Resp::Integer(100));
    assert_eq!(run(&recovered, T, "ZSCORE u1 c"), Resp::bulk("3"));
}

#[test]
fn sorted_set_commands_that_change_nothing_are_not_logged() {
    let dir = TempDir::new("noop");
    let (engine, journal) = open(dir.path());
    run(&engine, T, "ZADD z 1 a 2 b");
    run(&engine, T, "ZADD lx 0 a 0 b");
    run(&engine, T, "SET s v");
    let records = || journal.dir().wal().stats().records;
    let before = records();
    for line in [
        // Reads.
        "ZRANGE z 0 -1 REV",
        "ZRANGE lx - + BYLEX",
        "ZRANGEBYLEX lx - +",
        "ZREVRANGEBYLEX lx + -",
        "ZLEXCOUNT lx - +",
        "ZUNION 2 z lx WITHSCORES",
        "ZINTER 2 z lx",
        "ZDIFF 2 z lx",
        "ZINTERCARD 2 z lx",
        "ZRANDMEMBER z",
        "ZRANDMEMBER z -5 WITHSCORES",
        // Writes with nothing to do.
        "ZRANGESTORE nothing z 5 9",
        "ZRANGESTORE nothing missing 0 -1",
        "ZINTERSTORE nothing 2 z missing",
        "ZDIFFSTORE nothing 2 z z",
        "ZUNIONSTORE nothing 1 missing",
        "ZREMRANGEBYLEX lx [x [z",
        "ZREMRANGEBYLEX missing - +",
        "ZMPOP 2 missing nothing MIN",
        "ZMOVE missing z MIN",
        "ZMOVE z nothing BYSCORE 50 60",
        "ZMOVE z z MAX COUNT 2",
        "ZMOVEMEMBER z nothing MEMBERS 1 nope",
        "ZMOVEMEMBER z nothing XX MEMBERS 1 a",
        "ZMOVEMEMBER z lx NX MEMBERS 1 a",
        "ZMOVEMEMBER z z MEMBERS 1 a",
        // Failures.
        "ZRANGESTORE nothing s 0 -1",
        "ZUNIONSTORE nothing 2 z s",
        "ZREMRANGEBYLEX s - +",
        "ZMPOP 1 s MIN",
        "ZMOVE z s MIN",
        "ZMOVE s z MIN",
        "ZMOVEMEMBER z s MEMBERS 1 a",
        "ZMOVE z nothing MIN COUNT 0",
    ] {
        run(&engine, T, line);
        assert_eq!(records(), before, "{line}");
    }
    assert_eq!(run(&engine, T, "EXISTS nothing"), Resp::Integer(0));
    // Each of these changes something, and is one record.
    for (logged, line) in [
        "ZRANGESTORE nothing z 0 0",
        "ZRANGESTORE nothing z 5 9",
        "ZMOVE z nothing MIN",
        "ZMOVEMEMBER nothing z MEMBERS 1 a",
        "ZMPOP 2 missing z MIN",
        "ZUNIONSTORE nothing 2 z lx",
        "ZREMRANGEBYLEX lx - +",
    ]
    .into_iter()
    .enumerate()
    {
        run(&engine, T, line);
        assert_eq!(records(), before + logged as u64 + 1, "{line}");
    }
    reopen_matches(dir.path(), engine, journal);
}
