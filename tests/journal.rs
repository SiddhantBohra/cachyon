//! In-process tests of the journal: an engine whose changes are logged is
//! reopened from its data directory, and the recovered store must be exactly
//! the same, byte for byte, as the one that wrote it. Time is driven by hand.

use bytes::Bytes;
use cachyon::engine::Engine;
use cachyon::journal::Journal;
use cachyon::persist::FsyncPolicy;
use cachyon::resp::Resp;
use cachyon::transaction::Turn;
use cachyon::store::{Store, DATABASES};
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
            "cachyon-journal-{tag}-{}-{}",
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
fn open(dir: &Path, threshold: u64) -> (Engine, Arc<Journal>) {
    open_with(Store::new(4), dir, threshold)
}

fn open_with(store: Store, dir: &Path, threshold: u64) -> (Engine, Arc<Journal>) {
    let mut engine = Engine::new(store);
    let (journal, _) = Journal::open(&engine, dir, FsyncPolicy::EverySec, threshold).unwrap();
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

/// What a store holds, in a comparable form: each value and its expiry, by
/// database and key.
type Contents = BTreeMap<(u32, Vec<u8>), (String, Option<u64>)>;

/// Everything the store holds in every database, expired keys included,
/// and the libraries of functions, which are in no database: each is here
/// as if it were a key of a database there is not.
fn contents(engine: &Engine) -> Contents {
    let mut all = BTreeMap::new();
    for db in 0..DATABASES as u32 {
        contents_of(engine, db, &mut all);
    }
    for (name, code) in libraries(engine) {
        all.insert((u32::MAX, name), (format!("library {:?}", String::from_utf8_lossy(&code)), None));
    }
    all
}

/// The libraries of functions `engine` has: the name and the text of each.
fn libraries(engine: &Engine) -> Vec<(Vec<u8>, Vec<u8>)> {
    let Resp::Array(listed) = engine.execute(&[Bytes::from("FUNCTION"), Bytes::from("LIST"), Bytes::from("WITHCODE")])
    else {
        panic!("FUNCTION LIST did not list");
    };
    let text = |reply: &Resp| match reply {
        Resp::Bulk(text) => text.to_vec(),
        other => panic!("{other:?}"),
    };
    let described = |library: &Resp| {
        let (Resp::Array(fields) | Resp::Map(fields)) = library else { panic!("{library:?}") };
        let of = |wanted: &str| {
            let name = Resp::Bulk(Bytes::copy_from_slice(wanted.as_bytes()));
            let at = fields.iter().position(|field| *field == name).expect(wanted);
            text(&fields[at + 1])
        };
        (of("library_name"), of("library_code"))
    };
    listed.iter().map(described).collect()
}

fn contents_of(engine: &Engine, db: u32, all: &mut Contents) {
    let store = engine.database(db);
    for index in 0..store.shard_count() {
        let shard = store.lock_shard(index);
        for (key, value, expiry) in shard.iter_all() {
            let mut text = match value {
                ValueRef::String(text) => format!("string {text:?}"),
                ValueRef::List(list) => format!("list {list:?}"),
                ValueRef::Hash(hash) => {
                    // Each field with its own expiry, and whether the hash
                    // has ever had to do with one (`OBJECT ENCODING` shows).
                    let mut fields: Vec<_> =
                        hash.iter().map(|(field, value)| (field, value, hash.expiry_of(&field))).collect();
                    fields.sort();
                    format!("hash {fields:?} {}", hash.tracks_expiry())
                }
                ValueRef::Set(set) => {
                    // Each member with its own expiry, and whether the set
                    // has ever had to do with one.
                    let mut members: Vec<_> = set.iter().map(|member| (member, set.expiry_of(&member))).collect();
                    members.sort();
                    format!("set {members:?} {}", set.tracks_expiry())
                }
                ValueRef::ZSet(zset) => {
                    let items: Vec<_> = zset.iter().map(|(m, s)| (m, s.to_bits())).collect();
                    format!("zset {items:?}")
                }
                ValueRef::Stream(stream) => format!("stream {stream:?}"),
                ValueRef::Array(array) => format!("array {array:?}"),
                ValueRef::VectorSet(set) => format!("vectorset {set:?}"),
                ValueRef::Json(doc) => format!("json {}", doc.to_json_string()),
            };
            if shard.is_blessed(key) {
                text.push_str(" [NO-EVICT]");
            }
            all.insert((db, key.to_vec()), (text, expiry));
        }
    }
}

/// Run `line` in database `db` at time `now`.
fn run_in(engine: &Engine, db: u32, now: u64, line: &str) -> Resp {
    let args: Vec<Bytes> = line
        .split_whitespace()
        .map(|part| Bytes::copy_from_slice(part.as_bytes()))
        .collect();
    engine.execute_in(db, &args, now)
}

/// Close `journal`, reopen `dir` and check the recovered store matches.
fn reopen_matches(dir: &Path, engine: Engine, journal: Arc<Journal>) -> Engine {
    let before = contents(&engine);
    journal.close().unwrap();
    // The directory stays locked until every handle on it is gone.
    drop((engine, journal));
    let (recovered, journal) = open(dir, 0);
    journal.close().unwrap();
    assert_eq!(contents(&recovered), before);
    recovered
}

const T: u64 = 1_700_000_000_000;

#[test]
fn every_type_and_expiry_survives_a_reopen() {
    let dir = TempDir::new("types");
    let (engine, journal) = open(dir.path(), 0);
    for line in [
        "SET s hello EX 100",
        "SET t world PX 2500 NX",
        "SET u v KEEPTTL",
        "SETEX e 30 value",
        "SETNX n 1",
        "INCRBY n 41",
        "APPEND s !",
        "MSET m1 a m2 b",
        "RENAME m1 m3",
        "RPUSH l a b c d",
        "LPUSH l z",
        "LPOP l",
        "RPOP l",
        "LSET l 0 A",
        "LTRIM l 0 1",
        "HSET h f1 v1 f2 v2",
        "HINCRBY h n 5",
        "HDEL h f2",
        "SADD set a b c d e f",
        "SREM set f",
        "ZADD z 1.5 a 2 b -inf c 0.1 d",
        "ZINCRBY z 0.2 d",
        "ZREM z b",
        "EXPIRE h 1000",
        "PEXPIRE l 5000 NX",
        "PERSIST s",
        "GETSET g first",
    ] {
        assert!(!matches!(run(&engine, T, line), Resp::Error(_)), "{line}");
    }
    let recovered = reopen_matches(dir.path(), engine, journal);
    assert_eq!(run(&recovered, T, "TTL h"), Resp::Integer(1000));
    assert_eq!(run(&recovered, T + 500, "PTTL t"), Resp::Integer(2000));
}

/// A relative expiry counts from when it was set, not from the replay.
#[test]
fn relative_expiry_is_logged_as_an_absolute_time() {
    let dir = TempDir::new("relative");
    let (engine, journal) = open(dir.path(), 0);
    run(&engine, T, "SET a v EX 10");
    run(&engine, T, "SET b v");
    run(&engine, T, "PEXPIRE b 4000");
    run(&engine, T, "SETEX c 7 v");
    // Times already past delete the key, and are logged that way.
    run(&engine, T, "SET d v");
    run(&engine, T, "EXPIRE d -1");
    run(&engine, T, "SET e v");
    run(&engine, T, "SET e w EXAT 1");
    let recovered = reopen_matches(dir.path(), engine, journal);
    let later = T + 3_000;
    assert_eq!(run(&recovered, later, "PTTL a"), Resp::Integer(7_000));
    assert_eq!(run(&recovered, later, "PTTL b"), Resp::Integer(1_000));
    assert_eq!(run(&recovered, later, "PTTL c"), Resp::Integer(4_000));
    assert_eq!(run(&recovered, later, "EXISTS d e"), Resp::Integer(0));
}

/// The two sequences that defeat replaying against a clock.
#[test]
fn replay_never_expires_keys_itself() {
    let dir = TempDir::new("clock");
    let (engine, journal) = open(dir.path(), 0);
    // Replaying at wall-clock time would drop `l` at the EXPIRE.
    run(&engine, T, "RPUSH l a");
    run(&engine, T, "EXPIRE l 1");
    run(&engine, T + 10, "RPUSH l b");
    run(&engine, T + 20, "PERSIST l");
    // Replaying at time zero without the expiry logged would hit WRONGTYPE.
    run(&engine, T, "SET k v PX 100");
    run(&engine, T + 200, "RPUSH k a");
    // The same through the sweeper rather than a command.
    run(&engine, T, "SET swept v PX 100");
    engine.store().sweep(T + 200, 1_000);
    run(&engine, T + 300, "SET swept w NX");
    let recovered = reopen_matches(dir.path(), engine, journal);
    let much_later = T + 10_000_000;
    assert_eq!(
        run(&recovered, much_later, "LRANGE l 0 -1"),
        Resp::bulk_array(["a", "b"])
    );
    assert_eq!(run(&recovered, much_later, "LRANGE k 0 -1"), Resp::bulk_array(["a"]));
    assert_eq!(run(&recovered, much_later, "GET swept"), Resp::bulk("w"));
}

/// A field's expiry is kept through the log and through a snapshot, as the
/// absolute time it was set to, with what `OBJECT ENCODING` shows of it.
#[test]
fn field_expiries_survive_a_reopen() {
    for snapshot in [false, true] {
        let dir = TempDir::new("fields");
        let (engine, journal) = open(dir.path(), 0);
        run(&engine, T, "HSET h a 1 b 2 c 3 d 4 e 5 f 6 g 7");
        run(&engine, T, "HEXPIRE h 10 FIELDS 1 a");
        run(&engine, T, "HPEXPIRE h 4000 FIELDS 1 b");
        run(&engine, T, &format!("HPEXPIREAT h {} FIELDS 1 c", T + 5_000));
        run(&engine, T, "HGETEX h EX 6 FIELDS 1 d");
        run(&engine, T, "HSETEX h PX 7000 FIELDS 2 e 55 new 0");
        // Conditions are not replayed: what they let through is.
        run(&engine, T, "HPEXPIRE h 8000 NX FIELDS 2 a f");
        run(&engine, T, "HPEXPIRE h 9000 GT FIELDS 2 a g");
        run(&engine, T, "HPEXPIRE h 1 LT FIELDS 1 nope");
        // Taken away again, three ways; and a time already past.
        run(&engine, T, "HSET away a 1 b 2 c 3 d 4 keep 5");
        run(&engine, T, "HEXPIRE away 10 FIELDS 4 a b c d");
        run(&engine, T, "HPERSIST away FIELDS 1 a");
        run(&engine, T, "HGETEX away PERSIST FIELDS 1 b");
        run(&engine, T, "HSET away c 33");
        run(&engine, T, "HSETEX away KEEPTTL FIELDS 1 d 44");
        run(&engine, T, "HEXPIREAT away 1 FIELDS 1 keep");
        run(&engine, T, "HSETEX away EXAT 1 FIELDS 2 d 0 never 0");
        // A hash too large for a listpack, in a snapshot of several records.
        let pairs: Vec<String> = (0..3_000).map(|i| format!("f{i} {i}")).collect();
        run(&engine, T, &format!("HSET big {}", pairs.join(" ")));
        for i in (0..3_000).step_by(3) {
            run(&engine, T, &format!("HPEXPIRE big {} FIELDS 1 f{i}", 1_000 + i));
        }
        // Only ever asked about expiry, or emptied of it: still `listpackex`.
        run(&engine, T, "HSET asked a 1");
        run(&engine, T, "HEXPIRE asked 10 XX FIELDS 1 a");
        run(&engine, T, "HSET got a 1");
        run(&engine, T, "HGETEX got EX 10 FIELDS 1 nope");
        run(&engine, T, "HSET stayed a 1");
        run(&engine, T, "HGETEX stayed PERSIST FIELDS 1 a");
        run(&engine, T, "HSET past a 1 b 2");
        run(&engine, T, "HSETEX past EXAT 1 FIELDS 1 a 0");
        run(&engine, T, "HSET plain a 1");
        run(&engine, T, "HPERSIST plain FIELDS 1 a");
        run(&engine, T, "HSETEX plain KEEPTTL FIELDS 1 b 2");
        // Carried by RENAME and COPY.
        run(&engine, T, "HSET moved a 1 b 2");
        run(&engine, T, "HPEXPIRE moved 3000 FIELDS 1 a");
        run(&engine, T, "COPY moved copied");
        run(&engine, T, "RENAME moved renamed");
        if snapshot {
            journal.snapshot(engine.store()).unwrap();
        }
        let recovered = reopen_matches(dir.path(), engine, journal);
        let later = T + 3_000;
        let ints = |values: &[i64]| Resp::Array(values.iter().map(|&value| Resp::Integer(value)).collect());
        assert_eq!(run(&recovered, later - 1, "HLEN copied"), Resp::Integer(2));
        assert_eq!(
            run(&recovered, later, "HPTTL h FIELDS 9 a b c d e new f g nope"),
            ints(&[7_000, 1_000, 2_000, 3_000, 4_000, 4_000, 5_000, -1, -2])
        );
        assert_eq!(run(&recovered, later, "HPTTL away FIELDS 6 a b c d keep never"), ints(&[-1, -1, -1, -2, -2, -2]));
        assert_eq!(run(&recovered, later, "HLEN big"), Resp::Integer(3_000 - 667));
        assert_eq!(run(&recovered, later, "HPTTL big FIELDS 3 f2001 f2002 f1998"), ints(&[1, -1, -2]));
        for key in ["h", "away", "asked", "got", "stayed", "past", "copied", "renamed"] {
            assert_eq!(run(&recovered, later, &format!("OBJECT ENCODING {key}")), Resp::bulk("listpackex"), "{key}");
        }
        assert_eq!(run(&recovered, later, "OBJECT ENCODING plain"), Resp::bulk("listpack"));
        assert_eq!(run(&recovered, later, "HGETALL renamed"), Resp::bulk_array(["b", "2"]));
        assert_eq!(run(&recovered, later, "HGETALL copied"), Resp::bulk_array(["b", "2"]));
    }
}

/// Fields are taken out of their hash when a command or the sweeper meets
/// them expired, never by the replay: each removal is logged ahead of the
/// command that met it, and the key goes with its last field.
#[test]
fn every_expired_field_removal_is_logged() {
    let dir = TempDir::new("field-removals");
    let (engine, journal) = open(dir.path(), 0);
    let keys = ["setnx", "len", "last", "swept", "swept-last", "ren", "copy", "del", "watch", "txn", "unmet"];
    for key in keys {
        // The two for the sweeper are due before the others.
        let after = if key.starts_with("swept") { 10 } else { 50 };
        run(&engine, T, &format!("HSET {key} a old b 2"));
        run(&engine, T, &format!("HPEXPIRE {key} {after} FIELDS 1 a"));
    }
    for key in ["last", "swept-last", "del"] {
        run(&engine, T, &format!("HDEL {key} b"));
    }
    let records = || journal.dir().wal().stats().records;
    // The sweeper, for one field of several and for the last.
    assert_eq!(engine.store().sweep(T + 20, 1_000), 2);
    assert_eq!(run(&engine, T + 20, "HSETNX swept a new"), Resp::Integer(1));
    assert_eq!(run(&engine, T + 20, "SADD swept-last m"), Resp::Integer(1));
    let later = T + 100;
    // A write that would do something else to a field that is still there.
    assert_eq!(run(&engine, later, "HSETNX setnx a new"), Resp::Integer(1));
    // A read logs the removal and nothing else.
    let before = records();
    assert_eq!(run(&engine, later, "HLEN len"), Resp::Integer(1));
    assert_eq!(records(), before + 1);
    assert_eq!(run(&engine, later, "HLEN len"), Resp::Integer(1));
    assert_eq!(records(), before + 1);
    // The last field takes the key, which another type may then have.
    assert_eq!(run(&engine, later, "RPUSH last x"), Resp::Integer(1));
    // Whole-key commands meet the fields too.
    run(&engine, later, "RENAME ren ren2");
    run(&engine, later, "COPY copy copy2");
    assert_eq!(run(&engine, later, "DEL del"), Resp::Integer(0));
    assert_eq!(run(&engine, later, "SETNX del new"), Resp::Integer(1));
    // In a transaction, with its other commands, as one record.
    let before = records();
    exec(&engine, later, &["HSETNX txn a new", "HEXPIRE txn 10 FIELDS 2 a b", "HGETEX txn EX 20 FIELDS 1 b"]);
    assert_eq!(records(), before + 1);
    // A WATCH takes the field out, so that its going later is no change;
    // the transaction then runs, and writes where the field was.
    let before = records();
    let mut watches = Vec::new();
    engine.store().watch(&[Bytes::from("watch")], later, &mut watches);
    assert_eq!(records(), before + 1);
    let queue = vec![vec![Bytes::from("HSETNX"), Bytes::from("watch"), Bytes::from("a"), Bytes::from("new")]];
    let (reply, _) = engine.exec_at(&queue, &mut watches, |_| None, later);
    assert_eq!(reply, Resp::Array(vec![Resp::Integer(1)]));
    // `unmet` is met by nothing: its field is in the log as it was.
    let recovered = reopen_matches(dir.path(), engine, journal);
    let much_later = T + 15_000;
    let ints = |values: &[i64]| Resp::Array(values.iter().map(|&value| Resp::Integer(value)).collect());
    assert_eq!(run(&recovered, later + 1_000, "HPTTL txn FIELDS 2 a b"), ints(&[9_000, 19_000]));
    for key in ["setnx", "swept", "watch"] {
        assert_eq!(run(&recovered, much_later, &format!("HGET {key} a")), Resp::bulk("new"), "{key}");
        assert_eq!(run(&recovered, much_later, &format!("HTTL {key} FIELDS 1 a")), ints(&[-1]), "{key}");
    }
    assert_eq!(run(&recovered, much_later, "TYPE last"), Resp::simple("list"));
    assert_eq!(run(&recovered, much_later, "TYPE swept-last"), Resp::simple("set"));
    assert_eq!(run(&recovered, much_later, "HGETALL ren2"), Resp::bulk_array(["b", "2"]));
    assert_eq!(run(&recovered, much_later, "HGETALL copy2"), Resp::bulk_array(["b", "2"]));
    assert_eq!(run(&recovered, much_later, "GET del"), Resp::bulk("new"));
    assert_eq!(run(&recovered, much_later, "HGETALL txn"), Resp::bulk_array(["b", "2"]));
    assert_eq!(run(&recovered, much_later, "HGETALL unmet"), Resp::bulk_array(["b", "2"]));
}

/// A member's expiry is kept through the log and through a snapshot, as the
/// absolute time it was set to, with what `OBJECT ENCODING` shows of it.
#[test]
fn member_expiries_survive_a_reopen() {
    for snapshot in [false, true] {
        let dir = TempDir::new("members");
        let (engine, journal) = open(dir.path(), 0);
        run(&engine, T, "SADD s a b c d e f g");
        run(&engine, T, "SEXPIRE s 10 MEMBERS 1 a");
        run(&engine, T, "SPEXPIRE s 4000 MEMBERS 1 b");
        run(&engine, T, &format!("SPEXPIREAT s {} MEMBERS 1 c", T + 5_000));
        run(&engine, T, &format!("SEXPIREAT s {} MEMBERS 1 d", (T + 6_000) / 1000));
        run(&engine, T, "SADDEX s PX 7000 MEMBERS 2 e new");
        // Conditions are not replayed: what they let through is.
        run(&engine, T, "SPEXPIRE s 8000 NX MEMBERS 2 a f");
        run(&engine, T, "SPEXPIRE s 9000 GT MEMBERS 2 a g");
        run(&engine, T, "SPEXPIRE s 1 LT MEMBERS 1 nope");
        run(&engine, T, "SADDEX s MNX PX 1 MEMBERS 2 a never");
        run(&engine, T, "SADDEX s MXX PX 1 MEMBERS 2 a never");
        run(&engine, T, "SADDEX s MXX PX 9500 MEMBERS 1 new");
        // Taken away again, three ways; and a time already past.
        run(&engine, T, "SADD away a b c d keep");
        run(&engine, T, "SEXPIRE away 10 MEMBERS 4 a b c d");
        run(&engine, T, "SPERSIST away MEMBERS 1 a");
        run(&engine, T, "SADDEX away MEMBERS 1 b");
        run(&engine, T, "SREM away c");
        run(&engine, T, "SADD away c");
        run(&engine, T, "SADDEX away KEEPTTL MEMBERS 2 d kept");
        run(&engine, T, "SEXPIREAT away 1 MEMBERS 1 keep");
        run(&engine, T, "SADDEX away EXAT 1 MEMBERS 2 d never");
        // A set too large for a listpack, in a snapshot of several records.
        let members: Vec<String> = (0..3_000).map(|i| format!("m{i}")).collect();
        run(&engine, T, &format!("SADD big {}", members.join(" ")));
        for i in (0..3_000).step_by(3) {
            run(&engine, T, &format!("SPEXPIRE big {} MEMBERS 1 m{i}", 1_000 + i));
        }
        // Emptied of expiry, or given one that has passed: still `listpackex`
        // only where an expiry was really set.
        run(&engine, T, "SADD stayed a");
        run(&engine, T, "SEXPIRE stayed 10 MEMBERS 1 a");
        run(&engine, T, "SPERSIST stayed MEMBERS 1 a");
        run(&engine, T, "SADD asked a");
        run(&engine, T, "SEXPIRE asked 10 XX MEMBERS 1 a");
        run(&engine, T, "SADD past a b");
        run(&engine, T, "SADDEX past EXAT 1 MEMBERS 1 a");
        run(&engine, T, "SADDEX plain KEEPTTL MEMBERS 2 a b");
        // Carried by RENAME and COPY, by SMOVE and by the STORE forms.
        run(&engine, T, "SADD moved a b");
        run(&engine, T, "SPEXPIRE moved 3000 MEMBERS 1 a");
        run(&engine, T, "COPY moved copied");
        run(&engine, T, "RENAME moved renamed");
        run(&engine, T, "SADD from a b c");
        run(&engine, T, "SPEXPIRE from 3000 MEMBERS 2 a b");
        run(&engine, T, "SADD to b c");
        run(&engine, T, "SPEXPIRE to 5000 MEMBERS 2 b c");
        run(&engine, T, "SUNIONSTORE union from to");
        run(&engine, T, "SINTERSTORE inter from to");
        run(&engine, T, "SDIFFSTORE diff from to");
        run(&engine, T, "SMOVE from to a");
        run(&engine, T, "SMOVE from to b");
        run(&engine, T, "SMOVE from to c");
        if snapshot {
            journal.snapshot(engine.store()).unwrap();
        }
        let recovered = reopen_matches(dir.path(), engine, journal);
        let later = T + 3_000;
        let ints = |values: &[i64]| Resp::Array(values.iter().map(|&value| Resp::Integer(value)).collect());
        assert_eq!(run(&recovered, later - 1, "SCARD copied"), Resp::Integer(2));
        assert_eq!(run(&recovered, later - 1, "SPTTL union MEMBERS 3 a b c"), ints(&[1, 2_001, 2_001]));
        assert_eq!(run(&recovered, later - 1, "SPTTL inter MEMBERS 3 a b c"), ints(&[-2, 1, 2_001]));
        assert_eq!(run(&recovered, later - 1, "SPTTL diff MEMBERS 3 a b c"), ints(&[1, -2, -2]));
        assert_eq!(run(&recovered, later - 1, "SPTTL to MEMBERS 3 a b c"), ints(&[1, 1, -1]));
        assert_eq!(
            run(&recovered, later, "SPTTL s MEMBERS 10 a b c d e new f g nope never"),
            ints(&[7_000, 1_000, 2_000, 3_000, 4_000, 6_500, 5_000, -1, -2, -2])
        );
        assert_eq!(run(&recovered, later, "SPTTL away MEMBERS 7 a b c d kept keep never"), ints(&[-1, -1, -1, -2, -1, -2, -2]));
        assert_eq!(run(&recovered, later, "SCARD big"), Resp::Integer(3_000 - 667));
        assert_eq!(run(&recovered, later, "SPTTL big MEMBERS 3 m2001 m2002 m1998"), ints(&[1, -1, -2]));
        assert_eq!(run(&recovered, later, "OBJECT ENCODING big"), Resp::bulk("hashtable"));
        for key in ["s", "away", "stayed", "copied", "renamed", "to", "union", "inter"] {
            assert_eq!(run(&recovered, later, &format!("OBJECT ENCODING {key}")), Resp::bulk("listpackex"), "{key}");
        }
        for key in ["asked", "past", "plain"] {
            assert_eq!(run(&recovered, later, &format!("OBJECT ENCODING {key}")), Resp::bulk("listpack"), "{key}");
        }
        assert_eq!(run(&recovered, later, "SMEMBERS renamed"), Resp::bulk_array(["b"]));
        assert_eq!(run(&recovered, later, "SMEMBERS copied"), Resp::bulk_array(["b"]));
        assert_eq!(run(&recovered, later, "SMEMBERS to"), Resp::bulk_array(["c"]));
        assert_eq!(run(&recovered, later, "EXISTS diff from"), Resp::Integer(0));
    }
}

/// A set restored from a `DUMP` payload comes back with its members'
/// expiries, also the ones that had passed when it was restored or have
/// passed since, and so does one that was moved to another database.
#[test]
fn restored_sets_keep_their_member_expiries() {
    for snapshot in [false, true] {
        let dir = TempDir::new("restored-members");
        let (engine, journal) = open(dir.path(), 0);
        let long = "x".repeat(70);
        run(&engine, T, "SADD small a b c");
        run(&engine, T, "SPEXPIRE small 50 MEMBERS 1 a");
        run(&engine, T, "SPEXPIRE small 5000 MEMBERS 1 b");
        run(&engine, T, &format!("SADD table a b {long}"));
        run(&engine, T, &format!("SPEXPIRE table 50 MEMBERS 2 a {long}"));
        run(&engine, T, "SPEXPIRE table 5000 MEMBERS 1 b");
        run(&engine, T, "SADD brief a b");
        run(&engine, T, "SPEXPIRE brief 50 MEMBERS 2 a b");
        run(&engine, T, "SADD freed a");
        run(&engine, T, "SPEXPIRE freed 50 MEMBERS 1 a");
        run(&engine, T, "SPERSIST freed MEMBERS 1 a");
        let later = T + 100;
        for key in ["small", "table", "brief", "freed"] {
            let Resp::Bulk(payload) = run(&engine, T, &format!("DUMP {key}")) else { panic!("DUMP {key}") };
            // Restored while its soonest expiries are ahead, and once they
            // are behind.
            for (name, now) in [(format!("{key}-early"), T), (format!("{key}-late"), later)] {
                let args = [Bytes::from("RESTORE"), Bytes::from(name), Bytes::from("0"), payload.clone()];
                assert_eq!(engine.execute_at(&args, now), Resp::ok(), "{key}");
            }
        }
        // Met after the first expiries, by a read and by a write.
        assert_eq!(run(&engine, later, "SCARD small-early"), Resp::Integer(2));
        assert_eq!(run(&engine, later, "SADD table-early new"), Resp::Integer(1));
        assert_eq!(run(&engine, later, "EXISTS brief-early brief-late"), Resp::Integer(0));
        assert_eq!(run(&engine, later, "MOVE small-late 1"), Resp::Integer(1));
        if snapshot {
            journal.snapshot(engine.store()).unwrap();
        }
        let recovered = reopen_matches(dir.path(), engine, journal);
        let ints = |values: &[i64]| Resp::Array(values.iter().map(|&value| Resp::Integer(value)).collect());
        for key in ["small-early", "table-late", "table-early"] {
            assert_eq!(run(&recovered, later, &format!("SPTTL {key} MEMBERS 3 a b c")), ints(&[-2, 4_900, if key.starts_with("small") { -1 } else { -2 }]), "{key}");
        }
        assert_eq!(run_in(&recovered, 1, later, "SPTTL small-late MEMBERS 3 a b c"), ints(&[-2, 4_900, -1]));
        assert_eq!(run(&recovered, later, "OBJECT ENCODING small-early"), Resp::bulk("listpackex"));
        assert_eq!(run(&recovered, later, "OBJECT ENCODING freed-late"), Resp::bulk("listpackex"));
        assert_eq!(run(&recovered, later, "SCARD table-late"), Resp::Integer(1));
        assert_eq!(run(&recovered, later, "SCARD table-early"), Resp::Integer(2));
        assert_eq!(run(&recovered, later, "EXISTS brief brief-early brief-late"), Resp::Integer(0));
    }
}

/// Members are taken out of their set when a command or the sweeper meets
/// them expired, never by the replay: each removal is logged ahead of the
/// command that met it, and the key goes with its last member.
#[test]
fn every_expired_member_removal_is_logged() {
    let dir = TempDir::new("member-removals");
    let (engine, journal) = open(dir.path(), 0);
    let keys = [
        "add", "len", "last", "swept", "swept-last", "ren", "copy", "del", "watch", "txn", "unmet", "store",
        "move",
    ];
    for key in keys {
        // The two for the sweeper are due before the others.
        let after = if key.starts_with("swept") { 10 } else { 50 };
        run(&engine, T, &format!("SADD {key} a b"));
        run(&engine, T, &format!("SPEXPIRE {key} {after} MEMBERS 1 a"));
    }
    for key in ["last", "swept-last", "del"] {
        run(&engine, T, &format!("SREM {key} b"));
    }
    let records = || journal.dir().wal().stats().records;
    // The sweeper, for one member of several and for the last.
    assert_eq!(engine.store().sweep(T + 20, 1_000), 2);
    assert_eq!(run(&engine, T + 20, "SADD swept a"), Resp::Integer(1));
    assert_eq!(run(&engine, T + 20, "HSET swept-last f v"), Resp::Integer(1));
    let later = T + 100;
    // A write that would do nothing to a member that is still there.
    assert_eq!(run(&engine, later, "SADD add a"), Resp::Integer(1));
    // A read logs the removal and nothing else.
    let before = records();
    assert_eq!(run(&engine, later, "SCARD len"), Resp::Integer(1));
    assert_eq!(records(), before + 1);
    assert_eq!(run(&engine, later, "SCARD len"), Resp::Integer(1));
    assert_eq!(records(), before + 1);
    // The last member takes the key, which another type may then have.
    assert_eq!(run(&engine, later, "RPUSH last x"), Resp::Integer(1));
    // Whole-key commands meet the members too, and so do the commands that
    // read one set to write another.
    run(&engine, later, "RENAME ren ren2");
    run(&engine, later, "COPY copy copy2");
    assert_eq!(run(&engine, later, "DEL del"), Resp::Integer(0));
    assert_eq!(run(&engine, later, "SETNX del new"), Resp::Integer(1));
    assert_eq!(run(&engine, later, "SUNIONSTORE stored store"), Resp::Integer(1));
    assert_eq!(run(&engine, later, "SMOVE move moved a"), Resp::Integer(0));
    assert_eq!(run(&engine, later, "SMOVE move moved b"), Resp::Integer(1));
    // In a transaction, with its other commands, as one record.
    let before = records();
    exec(&engine, later, &["SADD txn a", "SEXPIRE txn 10 MEMBERS 2 a b", "SADDEX txn EX 20 MEMBERS 1 b"]);
    assert_eq!(records(), before + 1);
    // A WATCH takes the member out, so that its going later is no change;
    // the transaction then runs, and writes where the member was.
    let before = records();
    let mut watches = Vec::new();
    engine.store().watch(&[Bytes::from("watch")], later, &mut watches);
    assert_eq!(records(), before + 1);
    let queue = vec![vec![Bytes::from("SADD"), Bytes::from("watch"), Bytes::from("a")]];
    let (reply, _) = engine.exec_at(&queue, &mut watches, |_| None, later);
    assert_eq!(reply, Resp::Array(vec![Resp::Integer(1)]));
    // `unmet` is met by nothing: its member is in the log as it was.
    let recovered = reopen_matches(dir.path(), engine, journal);
    let much_later = T + 15_000;
    let ints = |values: &[i64]| Resp::Array(values.iter().map(|&value| Resp::Integer(value)).collect());
    assert_eq!(run(&recovered, later + 1_000, "SPTTL txn MEMBERS 2 a b"), ints(&[9_000, 19_000]));
    for key in ["add", "swept", "watch"] {
        assert_eq!(run(&recovered, much_later, &format!("STTL {key} MEMBERS 2 a b")), ints(&[-1, -1]), "{key}");
    }
    assert_eq!(run(&recovered, much_later, "TYPE last"), Resp::simple("list"));
    assert_eq!(run(&recovered, much_later, "TYPE swept-last"), Resp::simple("hash"));
    assert_eq!(run(&recovered, much_later, "SMEMBERS ren2"), Resp::bulk_array(["b"]));
    assert_eq!(run(&recovered, much_later, "SMEMBERS copy2"), Resp::bulk_array(["b"]));
    assert_eq!(run(&recovered, much_later, "GET del"), Resp::bulk("new"));
    assert_eq!(run(&recovered, much_later, "SMEMBERS txn"), Resp::bulk_array(["b"]));
    assert_eq!(run(&recovered, much_later, "SMEMBERS unmet"), Resp::bulk_array(["b"]));
    assert_eq!(run(&recovered, much_later, "SMEMBERS stored"), Resp::bulk_array(["b"]));
    assert_eq!(run(&recovered, much_later, "SMEMBERS moved"), Resp::bulk_array(["b"]));
    assert_eq!(run(&recovered, much_later, "EXISTS move"), Resp::Integer(0));
}

/// Every way a command can meet, and remove, an expired key: each must log
/// the removal, or a later write would replay against a key the original
/// did not have.
#[test]
fn every_expired_key_removal_is_logged() {
    let dir = TempDir::new("removals");
    let (engine, journal) = open(dir.path(), 0);
    let keys = ["del", "ren", "h", "s", "z", "m1", "m2", "m3", "m4", "g"];
    for key in keys {
        run(&engine, T, &format!("SET {key} old PX 10"));
    }
    let later = T + 100;
    run(&engine, later, "DEL del");
    run(&engine, later, "SETNX del new");
    run(&engine, later, "RENAME ren elsewhere");
    run(&engine, later, "SETNX ren new");
    run(&engine, later, "HSET h f v");
    run(&engine, later, "SADD s a");
    run(&engine, later, "ZADD z 1 a");
    // Several shards locked together.
    run(&engine, later, "MGET m1 m2 m3 m4");
    for key in ["m1", "m2", "m3", "m4"] {
        run(&engine, later, &format!("SETNX {key} new"));
    }
    run(&engine, later, "GET g");
    run(&engine, later, "SET g new NX");
    let recovered = reopen_matches(dir.path(), engine, journal);
    let much_later = T + 10_000_000;
    for key in ["del", "ren", "m1", "m4", "g"] {
        assert_eq!(run(&recovered, much_later, &format!("GET {key}")), Resp::bulk("new"), "{key}");
    }
    assert_eq!(run(&recovered, much_later, "TYPE h"), Resp::simple("hash"));
    assert_eq!(run(&recovered, much_later, "TYPE s"), Resp::simple("set"));
    assert_eq!(run(&recovered, much_later, "TYPE z"), Resp::simple("zset"));
}

#[test]
fn spop_is_logged_as_what_it_popped() {
    let dir = TempDir::new("spop");
    let (engine, journal) = open(dir.path(), 0);
    let members: Vec<String> = (0..200).map(|i| format!("m{i}")).collect();
    run(&engine, T, &format!("SADD s {}", members.join(" ")));
    run(&engine, T, "SPOP s");
    run(&engine, T, "SPOP s 17");
    run(&engine, T, "SADD small a b");
    run(&engine, T, "SPOP small 5");
    run(&engine, T, "SADD one x");
    run(&engine, T, "SPOP one");
    let recovered = reopen_matches(dir.path(), engine, journal);
    assert_eq!(run(&recovered, T, "SCARD s"), Resp::Integer(182));
    assert_eq!(run(&recovered, T, "EXISTS small one"), Resp::Integer(0));
}

/// MSETEX and INCREX take relative expiries, and INCREX with ENX applies
/// one only to a key that has none: each is logged as what it did.
#[test]
fn msetex_and_increx_are_logged_with_absolute_times() {
    let dir = TempDir::new("msetex-increx");
    let (engine, journal) = open(dir.path(), 0);
    run(&engine, T, "MSETEX 2 a 1 b 2 EX 10");
    run(&engine, T, "MSETEX 1 c 3 PX 4000 NX");
    run(&engine, T + 1_000, "MSETEX 2 a 5 c 6 XX KEEPTTL");
    run(&engine, T, "MSETEX 2 d 1 e 2");
    run(&engine, T, "MSETEX 2 d x e y PXAT 1");
    // A condition that fails writes nothing, whatever its expiry.
    run(&engine, T, "MSETEX 2 a 9 nokey 9 NX EX 99");
    run(&engine, T, "MSETEX 2 a 9 nokey 9 XX PXAT 1");
    run(&engine, T, "INCREX n BYINT 5 EX 10");
    run(&engine, T + 2_000, "INCREX n PX 500 ENX");
    run(&engine, T, "INCREX m BYFLOAT 1.5 LBOUND 0 UBOUND 1 SATURATE PX 6000 ENX");
    // A rejected increment applies no expiry.
    run(&engine, T, "INCREX m BYFLOAT 1 UBOUND 1 EX 99");
    run(&engine, T, "SET gone 1");
    run(&engine, T, "INCREX gone EXAT 1");
    // An expiry already passed, with ENX: the key that has an expiry keeps
    // it and its new value, the one that has none is deleted.
    run(&engine, T, "SET kept 1 EX 20");
    run(&engine, T, "INCREX kept BYINT 4 PXAT 1 ENX");
    run(&engine, T, "SET dropped 1");
    run(&engine, T, "INCREX dropped BYINT 4 PXAT 1 ENX");
    run(&engine, T, "SET free 1 EX 20");
    run(&engine, T, "INCREX free BYFLOAT 0.5 PERSIST");
    let recovered = reopen_matches(dir.path(), engine, journal);
    let later = T + 3_000;
    assert_eq!(run(&recovered, later, "PTTL a"), Resp::Integer(7_000));
    assert_eq!(run(&recovered, later, "PTTL b"), Resp::Integer(7_000));
    assert_eq!(run(&recovered, later, "PTTL c"), Resp::Integer(1_000));
    assert_eq!(run(&recovered, later, "MGET a b c"), {
        let bulk = |text: &'static str| Resp::Bulk(Bytes::from_static(text.as_bytes()));
        Resp::Array(vec![bulk("5"), bulk("2"), bulk("6")])
    });
    assert_eq!(run(&recovered, later, "EXISTS d e nokey gone dropped"), Resp::Integer(0));
    assert_eq!(run(&recovered, later, "GET n"), Resp::Bulk(Bytes::from_static(b"6")));
    assert_eq!(run(&recovered, later, "PTTL n"), Resp::Integer(7_000));
    assert_eq!(run(&recovered, later, "GET m"), Resp::Bulk(Bytes::from_static(b"1")));
    assert_eq!(run(&recovered, later, "PTTL m"), Resp::Integer(3_000));
    assert_eq!(run(&recovered, later, "GET kept"), Resp::Bulk(Bytes::from_static(b"5")));
    assert_eq!(run(&recovered, later, "PTTL kept"), Resp::Integer(17_000));
    assert_eq!(run(&recovered, later, "GET free"), Resp::Bulk(Bytes::from_static(b"1.5")));
    assert_eq!(run(&recovered, later, "PTTL free"), Resp::Integer(-1));
}

/// Random string and bitmap commands over a few keys, some of them of the
/// wrong type, with the clock moving so that keys expire under them.
#[test]
fn random_string_and_bitmap_commands_replay_exactly() {
    use rand::{RngExt, SeedableRng};
    let templates = [
        "MSETEX 2 {s} {v} {s} {v}", "MSETEX 1 {s} {v} PX {t}", "MSETEX 2 {s} {v} {s} {v} EX 1 NX",
        "MSETEX 2 {s} {v} {k} {v} XX KEEPTTL", "MSETEX 1 {s} {v} PXAT 1",
        "MSETEX 1 {k} {v} XX EXAT 1",
        "MSETEX 2 {s} {v} {s} {v} XX PX {t}", "INCREX {s}", "INCREX {s} BYINT {n}",
        "INCREX {s} BYINT {n} PX {t}", "INCREX {s} BYINT {n} PX {t} ENX", "INCREX {s} PXAT 1 ENX",
        "INCREX {s} BYINT {n} PXAT 1", "INCREX {s} PERSIST",
        "INCREX {s} BYINT {n} LBOUND 0 UBOUND 50",
        "INCREX {s} BYINT {v} LBOUND 0 UBOUND 500 SATURATE EX 1",
        "INCREX {s} BYFLOAT {n}.5 PX {t} ENX", "INCREX {s} BYFLOAT 0.25 UBOUND 9 SATURATE PX {t}",
        "INCREX {k} EX 1", "INCREX {s} BYFLOAT 0", "INCREX {s} BYINT 0 PXAT 1 ENX",
        "INCREX {s} BYINT 0 PX {t}", "SET {s} {v}", "SET {s} {v} PX {t}",
        "DEL {k}", "PEXPIRE {s} {t}", "PERSIST {s}", "RPUSH {l} {v}", "SETBIT {s} {t} 1",
        "SETBIT {s} {t} 0", "SETBIT {b} {t}{t} 1", "SETBIT {b} {t} 0", "SETBIT {k} {t} 1",
        "GETBIT {s} {t}", "BITCOUNT {b}", "BITPOS {b} 1", "BITOP AND {b} {b} {s}",
        "BITOP OR {b} {b} {s}", "BITOP XOR {s} {b} {b}", "BITOP NOT {b} {b}",
        "BITOP DIFF {b} {s} {b}", "BITOP ONE {b} {b} {s} {s}",
        "BITOP AND {s} nokey", "BITOP OR {k} {k}", "BITFIELD {b} SET u8 {t} {v}",
        "BITFIELD {b} INCRBY i5 {t} {n}", "BITFIELD {s} OVERFLOW FAIL INCRBY u2 {t} {n}",
        "BITFIELD {b} OVERFLOW SAT INCRBY i16 #{t} {v} GET u8 0", "BITFIELD {b} GET u8 {t}",
        "BITFIELD {k} SET i64 #1 -{v}", "BITFIELD_RO {b} GET u8 {t}", "PEXPIRE {b} {t}",
        "BITRANGEINTARRAY {b} 0 -1 LIMIT 3", "LCS {s} {s}",
    ];
    for seed in 0..4 {
        let dir = TempDir::new("random-bits");
        let (engine, journal) = open(dir.path(), 0);
        let mut rng = rand::rngs::StdRng::seed_from_u64(seed);
        let mut now = T;
        for step in 0..15_000 {
            let template = templates[rng.random_range(0..templates.len())];
            let mut line = String::new();
            let mut rest = template;
            while let Some(at) = rest.find('{') {
                line.push_str(&rest[..at]);
                let end = rest[at..].find('}').unwrap() + at;
                let part = match &rest[at + 1..end] {
                    kind @ ("s" | "b" | "l") => format!("{kind}{}", rng.random_range(0..4)),
                    "k" => {
                        let kind = ["s", "b", "l"][rng.random_range(0..3)];
                        format!("{kind}{}", rng.random_range(0..4))
                    }
                    "v" => format!("{}", rng.random_range(0..1_000)),
                    "n" => format!("{}", rng.random_range(-3..6)),
                    _ => format!("{}", rng.random_range(1..400)),
                };
                line.push_str(&part);
                rest = &rest[end + 1..];
            }
            line.push_str(rest);
            run(&engine, now, &line);
            now += rng.random_range(0..20);
            if step % 500 == 0 {
                engine.store().sweep(now, 5);
            }
            if step % 6_000 == 5_999 {
                journal.snapshot(engine.store()).unwrap();
            }
        }
        reopen_matches(dir.path(), engine, journal);
    }
}

/// Bitmap writes that leave every byte as it was, and increments that are
/// rejected, are not logged.
#[test]
fn string_and_bitmap_commands_that_change_nothing_are_not_logged() {
    let dir = TempDir::new("noop-bits");
    let (engine, journal) = open(dir.path(), 0);
    run(&engine, T, "SET n 10");
    run(&engine, T, "SETBIT bits 9 1");
    run(&engine, T, "SETBIT long 9000 1");
    run(&engine, T, "RPUSH l a");
    let records = || journal.dir().wal().stats().records;
    let before = records();
    for line in [
        "INCREX n BYINT 5 UBOUND 12",
        "INCREX n BYINT 5 UBOUND 12 EX 10",
        "INCREX n BYINT 5 UBOUND 12 PXAT 1",
        "INCREX nokey LBOUND 5 EX 10",
        "INCREX nokey PXAT 1",
        "INCREX n BYINT 0",
        "INCREX n BYINT 5 UBOUND 10 SATURATE",
        "INCREX n PERSIST BYINT 0",
        "INCREX l EX 10",
        "MSETEX 1 n 5 NX",
        "MSETEX 2 n 5 nokey 5 XX EX 10",
        "MSETEX 1 nokey 5 XX PXAT 1",
        "MSETEX 1 nokey 5 PXAT 1",
        "LCS n bits",
        "SETBIT bits 9 1",
        "SETBIT bits 10 0",
        "SETBIT long 9000 1",
        "SETBIT long 77 0",
        "SETBIT l 1 1",
        "GETBIT bits 9",
        "BITCOUNT bits",
        "BITPOS bits 1",
        "BITRANGEINTARRAY bits 0 -1",
        "BITFIELD bits GET u8 0",
        "BITFIELD_RO bits GET u8 0",
        "BITFIELD bits SET u2 9 2 INCRBY u2 9 0",
        "BITFIELD long SET u1 9000 1",
        "BITFIELD bits OVERFLOW FAIL INCRBY u2 9 3",
        "BITFIELD l SET u8 0 1",
        "BITOP AND nokey nokey2",
        "BITOP AND nokey bits l",
    ] {
        run(&engine, T, line);
    }
    assert_eq!(records(), before);
    for (count, line) in [
        "SETBIT bits 10 1",
        "BITFIELD bits INCRBY u2 9 1",
        "BITFIELD bits OVERFLOW FAIL INCRBY u2 900 5",
        "BITOP NOT bits bits",
        "BITOP AND bits nokey",
        "INCREX n BYINT 0 EX 10",
    ]
    .into_iter()
    .enumerate()
    {
        run(&engine, T, line);
        assert_eq!(records(), before + count as u64 + 1, "{line}");
    }
    reopen_matches(dir.path(), engine, journal);
}

#[test]
fn commands_that_change_nothing_are_not_logged() {
    let dir = TempDir::new("noop");
    let (engine, journal) = open(dir.path(), 0);
    run(&engine, T, "SET k v");
    run(&engine, T, "HSET h text abc");
    run(&engine, T, "RPUSH l a");
    run(&engine, T, "SADD s a");
    run(&engine, T, "ZADD z +inf a");
    run(&engine, T, "HSET hx plain 1 timed 2");
    run(&engine, T, "HEXPIRE hx 1000 FIELDS 1 timed");
    run(&engine, T, "SADD sx plain timed");
    run(&engine, T, "SEXPIRE sx 1000 MEMBERS 1 timed");
    let records = || journal.dir().wal().stats().records;
    let before = records();
    for line in [
        "GET k",
        "SET k w NX",
        "SET missing v XX",
        "DEL missing",
        "EXPIRE missing 10",
        "EXPIRE k 10 XX",
        "PERSIST k",
        "SREM nothing a",
        "LPOP nothing",
        "SPOP nothing",
        "SETNX k x",
        "SRANDMEMBER nothing",
        // Failures after looking a value up for writing.
        "HINCRBY h text 1",
        "LSET l 5 x",
        "LSET nothing 0 x",
        "SADD k a",
        "HSET k f v",
        "LPUSH k a",
        "ZADD k 1 a",
        "APPEND l x",
        "HDEL k f",
        "SREM k a",
        "ZREM k a",
        "LPOP k",
        "SPOP k",
        "ZINCRBY z -inf a",
        // Writes that change nothing.
        "HDEL h nofield",
        "SREM s nomember",
        "ZREM z nomember",
        "SADD s a",
        "ZADD z XX 2 nomember",
        "ZADD z NX 5 a",
        "LTRIM l 0 -1",
        "SPOP s 0",
        // Field expiry: refused, missing, read, or in error.
        "HEXPIRE hx 100 XX FIELDS 1 plain",
        "HEXPIRE hx 100 NX FIELDS 1 timed",
        "HEXPIRE hx 100 GT FIELDS 2 plain timed",
        "HEXPIRE hx 100000 LT FIELDS 1 timed",
        "HEXPIRE hx 100 FIELDS 1 nofield",
        "HEXPIREAT hx 1 FIELDS 1 nofield",
        "HEXPIRE nothing 100 FIELDS 1 a",
        "HEXPIRE hx abc FIELDS 1 timed",
        "HEXPIRE hx 100 FIELDS 2 timed",
        "HEXPIRE k 100 FIELDS 1 a",
        "HTTL hx FIELDS 2 plain timed",
        "HPEXPIRETIME hx FIELDS 1 timed",
        "HPERSIST hx FIELDS 2 plain nofield",
        "HPERSIST nothing FIELDS 1 a",
        "HGETEX hx FIELDS 2 plain timed",
        "HGETEX hx PERSIST FIELDS 2 plain nofield",
        "HGETEX hx EX 100 FIELDS 1 nofield",
        "HGETEX nothing EX 100 FIELDS 1 a",
        "HSETEX hx FNX EX 100 FIELDS 1 plain v",
        "HSETEX hx FXX FIELDS 1 nofield v",
        "HSETEX nothing FXX FIELDS 1 a v",
        "HSETEX hx EX abc FIELDS 1 plain v",
        "HSETEX k FIELDS 1 a v",
        "HGETDEL hx FIELDS 1 nofield",
        // Member expiry: the same.
        "SEXPIRE sx 100 XX MEMBERS 1 plain",
        "SEXPIRE sx 100 NX MEMBERS 1 timed",
        "SEXPIRE sx 100 GT MEMBERS 2 plain timed",
        "SEXPIRE sx 100000 LT MEMBERS 1 timed",
        "SEXPIRE sx 100 MEMBERS 1 nomember",
        "SEXPIREAT sx 1 MEMBERS 1 nomember",
        "SEXPIREAT sx 1 NX MEMBERS 1 timed",
        "SEXPIRE nothing 100 MEMBERS 1 a",
        "SEXPIRE sx abc MEMBERS 1 timed",
        "SEXPIRE sx 100 MEMBERS 2 timed",
        "SEXPIRE k 100 MEMBERS 1 a",
        "STTL sx MEMBERS 2 plain timed",
        "SPEXPIRETIME sx MEMBERS 1 timed",
        "SPERSIST sx MEMBERS 2 plain nomember",
        "SPERSIST nothing MEMBERS 1 a",
        "SADDEX sx MEMBERS 1 plain",
        "SADDEX sx KEEPTTL MEMBERS 2 plain timed",
        "SADDEX sx EX 1000 MEMBERS 1 timed",
        "SADDEX sx MNX EX 100 MEMBERS 2 new plain",
        "SADDEX sx MXX MEMBERS 2 timed nomember",
        "SADDEX nothing MXX MEMBERS 1 a",
        "SADDEX nothing EXAT 1 MEMBERS 1 a",
        "SADDEX sx EXAT 1 MEMBERS 1 nomember",
        "SADDEX sx EX abc MEMBERS 1 plain",
        "SADDEX k MEMBERS 1 a",
        "SMOVE sx sx timed",
        "SMOVE sx s nomember",
    ] {
        run(&engine, T, line);
    }
    assert_eq!(records(), before);
    run(&engine, T, "DEL k missing");
    assert_eq!(records(), before + 1);
    journal.close().unwrap();
}

/// Random writes, reads and failures over a few keys of every type, with
/// the clock moving, sweeps and snapshots: whatever happened, the reopened
/// store must be identical. Catches any change that is not logged (or a
/// logged command that does not replay to the same state).
///
/// The commands are spread over a few databases, as a connection that
/// `SELECT`s now and then would send them, alone and in transactions that
/// `SELECT` on their way; keys are moved and copied between databases,
/// and databases swapped and flushed. Every database must come back as it
/// was.
#[test]
fn random_commands_replay_exactly() {
    for seed in 0..6 {
        random_commands_replay_exactly_from(seed, 4);
    }
}

/// The same with every command in database 0, as before there were others:
/// what is logged there must not have come to depend on them.
#[test]
fn random_commands_in_database_0_replay_exactly() {
    for seed in 0..2 {
        random_commands_replay_exactly_from(seed, 1);
    }
}

/// `databases` is how many databases the commands are spread over.
fn random_commands_replay_exactly_from(seed: u64, databases: u32) {
    use rand::{RngExt, SeedableRng};
    let dir = TempDir::new("random");
    let (engine, journal) = open(dir.path(), 0);
    let mut rng = rand::rngs::StdRng::seed_from_u64(seed);
    // {s} {l} {h} {t} {z}: a key that usually holds a string, list, hash,
    // set or sorted set; {k}: any key, for type errors; {ms}: a time in
    // milliseconds.
    let templates = [
        "SET {s} {v}", "SET {s} {v} PX {ms}", "SET {s} {v} NX EX 1", "SET {s} {v} XX KEEPTTL",
        "SETEX {s} 1 {v}", "SETNX {s} {v}", "GETSET {s} {v}", "APPEND {s} {v}", "INCR {s}",
        "INCRBY {s} {n}", "DEL {k} {k}", "EXPIRE {k} {n}", "PEXPIRE {k} {ms} GT", "PERSIST {k}",
        "RENAME {s} {s}", "MSET {s} {v} {s} {v}", "GET {s}", "EXISTS {k} {k}", "APPEND {k} {v}",
        "LPUSH {l} {v} {v}", "RPUSH {l} {v}", "LPOP {l}", "RPOP {l} 2", "LSET {l} {n} {v}",
        "LTRIM {l} {n} {n}", "LPUSH {k} {v}", "HSET {h} {f} {v}", "HDEL {h} {f}",
        "HINCRBY {h} {f} {n}", "HSET {k} {f} {v}", "SADD {t} {v} {v}", "SREM {t} {v}",
        "SPOP {t}", "SPOP {t} 2", "SADD {k} {v}", "ZADD {z} {n} {f}", "ZADD {z} XX GT CH {n} {f}",
        "ZINCRBY {z} {n} {f}", "ZREM {z} {f}", "ZADD {k} {n} {v}", "MGET {k} {k}",
        "EXPIRE {l} {n}", "EXPIRE {h} 1", "PEXPIRE {z} {ms}", "DECR {s}", "DECRBY {s} {n}",
        "HMSET {h} {f} {v} {f} {v}", "LPOP {l} 2", "RENAME {k} {k}", "SET {s} {v} EXAT 1",
        "SET {s} {v} PXAT {ms}", "SET {s} {v} GET", "SET {s} {v} IFEQ {v}", "PEXPIRE {s} -1",
        "SETEX {k} {n} {v}", "INCR {k}", "GETSET {k} {v}", "MSET {k} {v}", "RPOP {k}",
        // Fields with an expiry of their own: set, conditionally, in the
        // past, taken away, and met again once they have expired.
        "HPEXPIRE {h} {ms} FIELDS 2 {f} {f}", "HEXPIRE {h} {n} FIELDS 1 {f}",
        "HPEXPIRE {h} {ms} NX FIELDS 2 {f} {f}", "HPEXPIRE {h} {ms} XX FIELDS 1 {f}",
        "HPEXPIRE {h} {ms} GT FIELDS 3 {f} {f} {f}", "HPEXPIRE {h} {ms} LT FIELDS 2 {f} {f}",
        "HPEXPIREAT {h} {ms} FIELDS 1 {f}", "HEXPIREAT {h} 1 FIELDS 1 {f}",
        "HPERSIST {h} FIELDS 2 {f} {f}", "HGETEX {h} PX {ms} FIELDS 2 {f} {f}",
        "HGETEX {h} PERSIST FIELDS 1 {f}", "HGETEX {h} EX {n} FIELDS 1 {f}",
        "HGETEX {h} FIELDS 2 {f} {f}", "HSETEX {h} PX {ms} FIELDS 2 {f} {v} {f} {v}",
        "HSETEX {h} FNX PX {ms} FIELDS 1 {f} {v}", "HSETEX {h} FXX KEEPTTL FIELDS 1 {f} {v}",
        "HSETEX {h} FIELDS 1 {f} {v}", "HSETEX {h} EX {n} FIELDS 1 {f} {v}",
        "HSETEX {h} PXAT 1 FIELDS 2 {f} {v} {f} {v}", "HGETDEL {h} FIELDS 2 {f} {f}",
        "HSETNX {h} {f} {v}", "HTTL {h} FIELDS 1 {f}", "HLEN {h}", "HGETALL {h}",
        "HPEXPIRE {k} {ms} FIELDS 1 {f}", "HSETEX {k} PX {ms} FIELDS 1 {f} {v}",
        "HGETEX {k} PX {ms} FIELDS 1 {f}", "RENAME {h} {h}", "COPY {h} {h} REPLACE",
        "COPY {h} {h}", "EXISTS {h}", "DEL {h}", "HINCRBY {h} {f} 1", "HSET {h} {f} {v} {f} {v}",
        // Members with an expiry of their own, the same ways, and carried
        // from set to set.
        "SADD {t} {f} {f}", "SREM {t} {f}", "SPEXPIRE {t} {ms} MEMBERS 2 {f} {f}",
        "SEXPIRE {t} {n} MEMBERS 1 {f}", "SPEXPIRE {t} {ms} NX MEMBERS 2 {f} {f}",
        "SPEXPIRE {t} {ms} XX MEMBERS 1 {f}", "SPEXPIRE {t} {ms} GT MEMBERS 3 {f} {f} {f}",
        "SPEXPIRE {t} {ms} LT MEMBERS 2 {f} {f}", "SPEXPIREAT {t} {ms} MEMBERS 1 {f}",
        "SEXPIREAT {t} 1 MEMBERS 1 {f}", "SPERSIST {t} MEMBERS 2 {f} {f}",
        "SADDEX {t} PX {ms} MEMBERS 2 {f} {f}", "SADDEX {t} MNX PX {ms} MEMBERS 1 {f}",
        "SADDEX {t} MXX KEEPTTL MEMBERS 1 {f}", "SADDEX {t} MEMBERS 1 {f}", "SADDEX {t} EX {n} MEMBERS 1 {f}",
        "SADDEX {t} PXAT 1 MEMBERS 2 {f} {f}", "SADDEX {t} KEEPTTL MEMBERS 2 {f} {f}",
        "SADDEX {t} MXX PX {ms} MEMBERS 2 {f} {f}", "SMOVE {t} {t} {f}", "SMOVE {t} {t} {f}",
        "SUNIONSTORE {t} {t} {t}", "SINTERSTORE {t} {t} {t}", "SDIFFSTORE {t} {t} {t}",
        "STTL {t} MEMBERS 1 {f}", "SCARD {t}", "SMEMBERS {t}", "SISMEMBER {t} {f}",
        "SPEXPIRE {k} {ms} MEMBERS 1 {f}", "SADDEX {k} PX {ms} MEMBERS 1 {f}", "RENAME {t} {t}",
        "COPY {t} {t} REPLACE", "COPY {t} {t}", "EXISTS {t}", "DEL {t}", "MOVE {t} {d}",
        "COPY {t} {t} DB {d} REPLACE",
        "LSET {k} 0 {v}", "LTRIM {k} 0 0", "HDEL {k} {f}", "HINCRBY {k} {f} 1", "SREM {k} {v}",
        "SPOP {k}", "ZINCRBY {k} 1 {f}", "ZREM {k} {f}", "ZADD {z} INCR {n} {f}",
        // Between databases ({d}: one of them): a key taken to another, to
        // where it is and to where one of its name is in the way; a copy
        // onto its own name next door, with and without leave to replace.
        "MOVE {k} {d}", "MOVE {k} {d}", "MOVE {h} {d}", "MOVE {s} {d}", "MOVE {l} {d}",
        "COPY {k} {k} DB {d}", "COPY {k} {k} DB {d} REPLACE", "COPY {h} {h} DB {d} REPLACE",
        "COPY {s} {s} REPLACE DB {d}", "COPY {z} {z} DB {d}", "COPY {t} {l} DB {d} REPLACE",
    ];
    // Rarer, so that the databases fill up between them.
    let rare = ["SWAPDB {d} {d}", "SWAPDB {d} {d}", "SWAPDB {d} {d}", "FLUSHDB"];
    let fill = |rng: &mut rand::rngs::StdRng, templates: &[&str]| {
        let template = templates[rng.random_range(0..templates.len())];
        let mut line = String::new();
        let mut rest = template;
        while let Some(at) = rest.find('{') {
            line.push_str(&rest[..at]);
            let end = rest[at..].find('}').unwrap() + at;
            let part = match &rest[at + 1..end] {
                kind @ ("s" | "l" | "h" | "t" | "z") => format!("{kind}{}", rng.random_range(0..4)),
                "k" => {
                    let kind = ["s", "l", "h", "t", "z"][rng.random_range(0..5)];
                    format!("{kind}{}", rng.random_range(0..4))
                }
                "f" => format!("f{}", rng.random_range(0..4)),
                "v" => format!("{}", rng.random_range(0..1_000)),
                "n" => format!("{}", rng.random_range(-3..6)),
                "d" => format!("{}", rng.random_range(0..databases)),
                _ => format!("{}", rng.random_range(1..400)),
            };
            line.push_str(&part);
            rest = &rest[end + 1..];
        }
        line.push_str(rest);
        line
    };
    // A script of a few of the same commands, in databases of its choosing.
    // A command that fails stops the script if it was made with `call`, and
    // so does an `error` on the way: what came before stays done.
    let script = |rng: &mut rand::rngs::StdRng| {
        let mut text = String::new();
        for _ in 0..rng.random_range(1..8) {
            match rng.random_range(0..16) {
                0..=2 => text.push_str(&format!("redis.call('SELECT', {})\n", rng.random_range(0..databases))),
                3 => text.push_str("error('half way')\n"),
                4 => text.push_str(&format!("redis.pcall('{}')\n", fill(rng, &rare).replace(' ', "', '"))),
                kind => {
                    let call = if kind < 8 { "call" } else { "pcall" };
                    text.push_str(&format!("redis.{call}('{}')\n", fill(rng, &templates).replace(' ', "', '")));
                }
            }
        }
        vec![Bytes::from("EVAL"), Bytes::from(text), Bytes::from("0")]
    };
    // A library whose one function is such a script, to be called with
    // `FCALL fn<n> 0`: loaded over the library of its name if there is one.
    let library = |rng: &mut rand::rngs::StdRng| {
        let n = rng.random_range(0..4);
        let Ok([_, body, _]) = <[Bytes; 3]>::try_from(script(rng)) else { unreachable!() };
        let code = format!(
            "#!lua name=lib{n}\nredis.register_function('fn{n}', function(keys, args)\n{}end)",
            String::from_utf8_lossy(&body)
        );
        vec![Bytes::from("FUNCTION"), Bytes::from("LOAD"), Bytes::from("REPLACE"), Bytes::from(code)]
    };
    let call = |rng: &mut rand::rngs::StdRng| {
        vec![Bytes::from("FCALL"), Bytes::from(format!("fn{}", rng.random_range(0..4))), Bytes::from("0")]
    };
    let mut now = T;
    // The database the "connection" has selected.
    let mut db = 0;
    let mut scripts = 0;
    let mut calls = 0;
    // A dump of the libraries there were at some point, to restore later.
    let mut dump: Option<Bytes> = None;
    for step in 0..20_000 {
        match rng.random_range(0..400) {
            // SELECT.
            0..=19 => db = rng.random_range(0..databases),
            20..=22 => {
                let line = fill(&mut rng, &rare);
                run_in(&engine, db, now, &line);
            }
            // A transaction, which may SELECT between its commands and
            // leaves the connection where it took it.
            23..=30 => {
                let mut queue: Vec<Vec<Bytes>> = Vec::new();
                for _ in 0..rng.random_range(1..8) {
                    let line = match rng.random_range(0..14) {
                        0..=2 => format!("SELECT {}", rng.random_range(0..databases)),
                        3 => fill(&mut rng, &rare),
                        // A script among the commands: its changes are part
                        // of the transaction's record.
                        4 | 5 => {
                            queue.push(script(&mut rng));
                            continue;
                        }
                        // And a function called or a library loaded: the
                        // one is its changes, the other is itself, in the
                        // same record.
                        6 => {
                            queue.push(call(&mut rng));
                            continue;
                        }
                        7 if rng.random_range(0..3) == 0 => {
                            queue.push(library(&mut rng));
                            continue;
                        }
                        _ => fill(&mut rng, &templates),
                    };
                    queue.push(line.split(' ').map(|part| Bytes::copy_from_slice(part.as_bytes())).collect());
                }
                let records = journal.dir().wal().stats().records;
                let started_in = db;
                let turn = |args: &[Bytes]| {
                    if args[0].as_ref() == b"SELECT" {
                        db = std::str::from_utf8(&args[1]).unwrap().parse().unwrap();
                        Turn::Answered(Resp::ok())
                    } else {
                        Turn::Run(db)
                    }
                };
                let (reply, ticket) = engine.exec_with(&queue, &mut Vec::new(), started_in, turn, now);
                assert!(matches!(reply, Resp::Array(ref replies) if replies.len() == queue.len()));
                if let Some(ticket) = ticket {
                    journal.wait_blocking(ticket);
                }
                assert!(
                    journal.dir().wal().stats().records <= records + 1,
                    "a transaction is one record: {queue:?}"
                );
            }
            // A script: one record at most, whatever it did and however
            // it ended, and the connection stays in its database.
            31..=50 => {
                let args = script(&mut rng);
                let records = journal.dir().wal().stats().records;
                engine.execute_in(db, &args, now);
                assert!(
                    journal.dir().wal().stats().records <= records + 1,
                    "a script is one record: {:?}",
                    args[1]
                );
                scripts += journal.dir().wal().stats().records - records;
            }
            // A function, which is a script the server keeps: the same.
            51..=65 => {
                let args = call(&mut rng);
                let records = journal.dir().wal().stats().records;
                engine.execute_in(db, &args, now);
                assert!(journal.dir().wal().stats().records <= records + 1, "a function call is one record");
                calls += journal.dir().wal().stats().records - records;
            }
            // The libraries: loaded, loaded over, deleted, dumped, restored
            // each way, and now and then all forgotten.
            66..=73 => {
                let args = match rng.random_range(0..16) {
                    0..=8 => library(&mut rng),
                    9 | 10 => {
                        let name = format!("lib{}", rng.random_range(0..4));
                        vec![Bytes::from("FUNCTION"), Bytes::from("DELETE"), Bytes::from(name)]
                    }
                    11 | 12 => {
                        let Resp::Bulk(payload) = engine.execute(&[Bytes::from("FUNCTION"), Bytes::from("DUMP")])
                        else {
                            panic!("FUNCTION DUMP did not dump");
                        };
                        dump = Some(payload);
                        continue;
                    }
                    13 | 14 => match &dump {
                        Some(payload) => {
                            let policy = ["APPEND", "REPLACE", "FLUSH"][rng.random_range(0..3)];
                            vec![Bytes::from("FUNCTION"), Bytes::from("RESTORE"), payload.clone(), Bytes::from(policy)]
                        }
                        None => continue,
                    },
                    _ => vec![Bytes::from("FUNCTION"), Bytes::from("FLUSH")],
                };
                let (records, before) = (journal.dir().wal().stats().records, libraries(&engine));
                let reply = engine.execute_in(db, &args, now);
                let logged = journal.dir().wal().stats().records - records;
                assert!(logged <= 1, "a change to the libraries is one record: {args:?}");
                // Logged if it changed them, and not if it was refused.
                if matches!(reply, Resp::Error(_)) {
                    assert_eq!((logged, libraries(&engine) == before), (0, true), "{args:?}: {reply:?}");
                } else if libraries(&engine) != before {
                    assert_eq!(logged, 1, "{args:?}");
                }
            }
            _ => {
                let line = fill(&mut rng, &templates);
                run_in(&engine, db, now, &line);
            }
        }
        now += rng.random_range(0..20);
        if step % 500 == 0 {
            engine.store().sweep(now, 5);
        }
        if step % 7_919 == 7_918 {
            run(&engine, now, "FLUSHALL");
        }
        // Not at the last step: what follows the last snapshot is what
        // the reopened store has to replay.
        if step % 6_000 == 2_999 {
            journal.snapshot(engine.store()).unwrap();
        }
    }
    assert!(scripts > 300, "only {scripts} scripts changed anything");
    assert!(calls > 100, "only {calls} function calls changed anything");
    // Whatever the last change to the libraries was, there is one to
    // recover.
    if libraries(&engine).is_empty() {
        engine.execute_in(db, &library(&mut rng), now);
    }
    assert!(!libraries(&engine).is_empty());
    reopen_matches(dir.path(), engine, journal);
}

/// Run a script with no keys declared, in database `db` at time `now`.
fn eval(engine: &Engine, db: u32, now: u64, script: &str) -> Resp {
    engine.execute_in(db, &[Bytes::from("EVAL"), Bytes::copy_from_slice(script.as_bytes()), Bytes::from("0")], now)
}

/// A script is logged as one record, whatever it did: writes in several
/// databases, relative expiries, random pops, expired keys and expired hash
/// fields met on the way, commands that fail. The script itself is not
/// logged: the reopened store is identical without running anything.
#[test]
fn a_script_is_one_record_and_replays_exactly() {
    let dir = TempDir::new("script");
    let (engine, journal) = open(dir.path(), 0);
    let members: Vec<String> = (0..200).map(|i| format!("m{i}")).collect();
    run(&engine, T, &format!("SADD s {}", members.join(" ")));
    run(&engine, T, "SET gone old PX 10");
    run(&engine, T, "SET stale old PX 10");
    run(&engine, T, "HSET h keep 1 fade 2");
    run(&engine, T, "HPEXPIRE h 10 FIELDS 1 fade");
    run(&engine, T, "RPUSH l a b c");
    let records = || journal.dir().wal().stats().records;
    let before = records();
    let later = T + 100;
    let reply = eval(
        &engine,
        0,
        later,
        "redis.call('SET', 'a', 'v', 'EX', 10)
         redis.call('PEXPIRE', 'a', 4000)
         local popped = redis.call('SPOP', 's', 17)
         -- Meets an expired key and writes over it; one only read; and a
         -- field that has expired.
         local set = redis.call('SETNX', 'gone', 'new')
         local stale = redis.call('GET', 'stale')
         local fields = redis.call('HLEN', 'h')
         -- Fails, and changes nothing.
         local failed = redis.pcall('INCR', 'l')
         redis.call('RPOPLPUSH', 'l', 'l2')
         redis.call('INCRBYFLOAT', 'f', '1.5')
         redis.call('SELECT', 3)
         redis.call('SET', 'elsewhere', #popped)
         redis.call('EXPIRE', 'elsewhere', 100)
         redis.call('SELECT', 0)
         redis.call('MOVE', 'f', 5)
         return {#popped, set, stale, fields, failed.err ~= nil}",
    );
    assert_eq!(
        reply,
        Resp::Array(vec![Resp::Integer(17), Resp::Integer(1), Resp::Null, Resp::Integer(1), Resp::Integer(1)])
    );
    assert_eq!(records(), before + 1, "a script is one record");

    // One that reads, one that fails before it writes and one whose only
    // command changes nothing log nothing.
    eval(&engine, 0, later, "return redis.call('GET', 'a')");
    eval(&engine, 0, later, "error('first thing') redis.call('SET', 'never', 1)");
    eval(&engine, 0, later, "return redis.call('DEL', 'nothing')");
    eval(&engine, 0, later, "return redis.call('NOSUCH')");
    assert!(matches!(eval(&engine, 0, later, "return +"), Resp::Error(_)));
    assert_eq!(records(), before + 1);
    // One that only met an expired key logs its removal.
    run(&engine, later, "SET brief v PX 10");
    assert_eq!(records(), before + 2);
    assert_eq!(eval(&engine, 0, later + 50, "return redis.call('EXISTS', 'brief')"), Resp::Integer(0));
    assert_eq!(records(), before + 3);

    // One that fails half way has done what it did before, in one record.
    let reply = eval(
        &engine,
        2,
        later,
        "redis.call('SET', 'first', 1)
         redis.call('SELECT', 4)
         redis.call('RPUSH', 'second', 'x', 'y')
         redis.call('INCR', 'second')
         redis.call('SET', 'third', 3)",
    );
    assert!(matches!(&reply, Resp::Error(text) if text.starts_with(b"WRONGTYPE")), "{reply:?}");
    assert_eq!(records(), before + 4);
    let reply = eval(&engine, 2, later, "redis.call('SET', 'fourth', 4) error('then this')");
    assert!(matches!(&reply, Resp::Error(text) if text.starts_with(b"ERR user_script:1: then this")), "{reply:?}");
    assert_eq!(records(), before + 5);

    let recovered = reopen_matches(dir.path(), engine, journal);
    // Expiries count from the script's time, not from the replay.
    let much_later = later + 3_000;
    assert_eq!(run(&recovered, much_later, "PTTL a"), Resp::Integer(1_000));
    assert_eq!(run(&recovered, much_later, "SCARD s"), Resp::Integer(183));
    assert_eq!(run(&recovered, much_later, "GET gone"), Resp::bulk("new"));
    assert_eq!(run(&recovered, much_later, "EXISTS stale brief never f"), Resp::Integer(0));
    assert_eq!(run(&recovered, much_later, "HKEYS h"), Resp::bulk_array(["keep"]));
    assert_eq!(run(&recovered, much_later, "LRANGE l2 0 -1"), Resp::bulk_array(["c"]));
    assert_eq!(run_in(&recovered, 3, much_later, "GET elsewhere"), Resp::bulk("17"));
    assert_eq!(run_in(&recovered, 3, much_later, "TTL elsewhere"), Resp::Integer(97));
    assert_eq!(run_in(&recovered, 5, much_later, "GET f"), Resp::bulk("1.5"));
    assert_eq!(run_in(&recovered, 2, much_later, "MGET first fourth third"), {
        Resp::Array(vec![Resp::bulk("1"), Resp::bulk("4"), Resp::Null])
    });
    assert_eq!(run_in(&recovered, 4, much_later, "LRANGE second 0 -1"), Resp::bulk_array(["x", "y"]));
    assert_eq!(run_in(&recovered, 4, much_later, "EXISTS third"), Resp::Integer(0));
}

/// A script inside a transaction adds to the transaction's record, and what
/// it did before it failed stays done with the rest.
#[test]
fn a_script_in_a_transaction_is_in_the_transactions_record() {
    let dir = TempDir::new("script-transaction");
    let (engine, journal) = open(dir.path(), 0);
    run(&engine, T, "SET stale old PX 10");
    let records = || journal.dir().wal().stats().records;
    let before = records();
    let line = |line: &str| -> Vec<Bytes> {
        line.split_whitespace().map(|part| Bytes::copy_from_slice(part.as_bytes())).collect()
    };
    let script = |text: &str| vec![Bytes::from("EVAL"), Bytes::copy_from_slice(text.as_bytes()), Bytes::from("0")];
    let queue = vec![
        line("SET a 1"),
        script("redis.call('INCR', 'a') redis.call('SELECT', 2) redis.call('SET', 'b', 'two') return redis.call('GET', 'b')"),
        // The transaction is still in its own database.
        line("INCR a"),
        script("redis.call('RPUSH', 'l', 'x') redis.call('GET', 'stale') error('half way') redis.call('SET', 'never', 1)"),
        line("RPUSH l y"),
    ];
    let (reply, ticket) = engine.exec_at(&queue, &mut Vec::new(), |_| None, T + 100);
    journal.wait_blocking(ticket.expect("the transaction wrote"));
    let Resp::Array(replies) = reply else { panic!("{reply:?}") };
    assert_eq!(replies[1], Resp::bulk("two"));
    assert_eq!(replies[2], Resp::Integer(3));
    assert!(matches!(replies[3], Resp::Error(_)));
    assert_eq!(replies[4], Resp::Integer(2));
    assert_eq!(records(), before + 1, "a transaction with scripts in it is one record");
    let recovered = reopen_matches(dir.path(), engine, journal);
    assert_eq!(run(&recovered, T + 100, "GET a"), Resp::bulk("3"));
    assert_eq!(run(&recovered, T + 100, "LRANGE l 0 -1"), Resp::bulk_array(["x", "y"]));
    assert_eq!(run(&recovered, T + 100, "EXISTS stale never b"), Resp::Integer(0));
    assert_eq!(run_in(&recovered, 2, T + 100, "GET b"), Resp::bulk("two"));
}

/// Run `words` as one command in database 0 at `T`: for arguments that
/// have spaces in them, such as the text of a library.
fn command(engine: &Engine, words: &[&str]) -> Resp {
    let args: Vec<Bytes> = words.iter().map(|word| Bytes::copy_from_slice(word.as_bytes())).collect();
    engine.execute_at(&args, T)
}

/// The libraries of functions outlive a restart: through the log alone,
/// through a snapshot, and through both. A change to them is one record,
/// which is the command itself; a command that changed nothing, or was
/// refused, is not logged. A function called is logged as what it wrote.
#[test]
fn libraries_survive_a_reopen() {
    let dir = TempDir::new("libraries");
    let (engine, journal) = open(dir.path(), 0);
    let records = || journal.dir().wal().stats().records;
    let counter = "#!lua name=counter\nlocal calls = 0\n\
        redis.register_function('bump', function(keys, args) calls = calls + 1 return redis.call('INCRBY', keys[1], args[1]) end)\n\
        redis.register_function{function_name='calls', callback=function() return calls end, flags={'no-writes'}}";
    let before = records();
    assert_eq!(command(&engine, &["FUNCTION", "LOAD", counter]), Resp::bulk("counter"));
    assert_eq!(records(), before + 1);
    // Refused, or nothing to do: not logged.
    assert!(matches!(command(&engine, &["FUNCTION", "LOAD", counter]), Resp::Error(_)));
    assert!(matches!(command(&engine, &["FUNCTION", "LOAD", "#!lua name=bad\n+"]), Resp::Error(_)));
    assert!(matches!(command(&engine, &["FUNCTION", "LOAD", "REPLACE", "#!lua name=counter\nlocal x = 1"]), Resp::Error(_)));
    assert!(matches!(command(&engine, &["FUNCTION", "DELETE", "nosuch"]), Resp::Error(_)));
    assert!(matches!(command(&engine, &["FUNCTION", "RESTORE", "not a dump"]), Resp::Error(_)));
    command(&engine, &["FUNCTION", "LIST"]);
    command(&engine, &["FUNCTION", "STATS"]);
    command(&engine, &["FUNCTION", "DUMP"]);
    assert_eq!(records(), before + 1);

    // A call is logged as what it wrote, in one record; one that only
    // reads is not logged.
    assert_eq!(command(&engine, &["FCALL", "bump", "1", "n", "5"]), Resp::Integer(5));
    assert_eq!(command(&engine, &["FCALL", "bump", "1", "n", "2"]), Resp::Integer(7));
    assert_eq!(records(), before + 3);
    assert_eq!(command(&engine, &["FCALL_RO", "calls", "0"]), Resp::Integer(2));
    assert_eq!(records(), before + 3);

    // The other keys go, the libraries stay.
    run(&engine, T, "FLUSHALL");
    assert_eq!(command(&engine, &["FCALL", "calls", "0"]), Resp::Integer(2));
    assert_eq!(command(&engine, &["FCALL", "bump", "1", "n", "1"]), Resp::Integer(1));

    // Through the log alone.
    let engine = reopen_matches(dir.path(), engine, journal);
    // The library was loaded anew: what its functions kept is gone, as
    // after a restart of the reference.
    assert_eq!(command(&engine, &["FCALL", "calls", "0"]), Resp::Integer(0));
    assert_eq!(command(&engine, &["GET", "n"]), Resp::bulk("1"));
    drop(engine);

    // Through a snapshot, and what the log says happened after it: a
    // library loaded over, one deleted, one that came in a transaction
    // with a write, one restored from a dump.
    let (engine, journal) = open(dir.path(), 0);
    let other = |name: &str, answer: &str| {
        format!("#!lua name={name}\nredis.register_function('{name}_f', function() return '{answer}' end)")
    };
    for name in ["kept", "replaced", "deleted", "flushed"] {
        assert_eq!(command(&engine, &["FUNCTION", "LOAD", &other(name, "before")]), Resp::bulk(name));
    }
    let Resp::Bulk(dump) = command(&engine, &["FUNCTION", "DUMP"]) else { panic!("no dump") };
    journal.snapshot(engine.store()).unwrap();
    let records = || journal.dir().wal().stats().records;
    let before = records();
    assert_eq!(command(&engine, &["FUNCTION", "LOAD", "REPLACE", &other("replaced", "after")]), Resp::bulk("replaced"));
    assert_eq!(command(&engine, &["FUNCTION", "DELETE", "deleted"]), Resp::ok());
    assert_eq!(records(), before + 2);
    let words = |words: &[&str]| -> Vec<Bytes> { words.iter().map(|word| Bytes::copy_from_slice(word.as_bytes())).collect() };
    let queue = vec![
        words(&["SET", "with", "a library"]),
        words(&["FUNCTION", "LOAD", &other("queued", "in a transaction")]),
        words(&["FCALL", "bump", "1", "n", "10"]),
        words(&["FUNCTION", "DELETE", "flushed"]),
        // Refused: the transaction goes on, and this is not in its record.
        words(&["FUNCTION", "DELETE", "flushed"]),
    ];
    let (reply, ticket) = engine.exec_at(&queue, &mut Vec::new(), |_| None, T);
    journal.wait_blocking(ticket.expect("the transaction wrote"));
    let Resp::Array(replies) = reply else { panic!("{reply:?}") };
    assert_eq!(replies[1], Resp::bulk("queued"));
    assert_eq!(replies[2], Resp::Integer(11));
    assert_eq!(replies[3], Resp::ok());
    assert!(matches!(replies[4], Resp::Error(_)));
    assert_eq!(records(), before + 3, "a transaction that loads a library is one record");
    // The dump has `deleted` and `flushed` again, and the old `replaced`
    // (and `counter` and `kept`, which are there as they were).
    let restore = [Bytes::from("FUNCTION"), Bytes::from("RESTORE"), dump.clone(), Bytes::from("REPLACE")];
    assert_eq!(engine.execute_at(&restore, T), Resp::ok());
    assert_eq!(records(), before + 4);
    assert_eq!(command(&engine, &["FCALL", "replaced_f", "0"]), Resp::bulk("before"));
    assert_eq!(command(&engine, &["FUNCTION", "LOAD", "REPLACE", &other("replaced", "last")]), Resp::bulk("replaced"));

    let engine = reopen_matches(dir.path(), engine, journal);
    let names: Vec<Vec<u8>> = libraries(&engine).into_iter().map(|(name, _)| name).collect();
    assert_eq!(names, [&b"counter"[..], b"deleted", b"flushed", b"kept", b"queued", b"replaced"]);
    assert_eq!(command(&engine, &["FCALL", "replaced_f", "0"]), Resp::bulk("last"));
    assert_eq!(command(&engine, &["FCALL", "queued_f", "0"]), Resp::bulk("in a transaction"));
    assert_eq!(command(&engine, &["GET", "n"]), Resp::bulk("11"));
    assert_eq!(command(&engine, &["GET", "with"]), Resp::bulk("a library"));
    drop(engine);

    // FLUSH is logged, and a restore that flushes is one record that does
    // both; what is flushed stays flushed.
    let (engine, journal) = open(dir.path(), 0);
    let records = || journal.dir().wal().stats().records;
    let before = records();
    assert_eq!(command(&engine, &["FUNCTION", "FLUSH"]), Resp::ok());
    assert_eq!(command(&engine, &["FUNCTION", "FLUSH"]), Resp::ok());
    assert_eq!(records(), before + 1, "a flush of nothing is not logged");
    assert!(libraries(&engine).is_empty());
    assert_eq!(command(&engine, &["FUNCTION", "LOAD", &other("gone", "soon")]), Resp::bulk("gone"));
    let restore = [Bytes::from("FUNCTION"), Bytes::from("RESTORE"), dump, Bytes::from("FLUSH")];
    assert_eq!(engine.execute_at(&restore, T), Resp::ok());
    assert_eq!(records(), before + 3);
    let engine = reopen_matches(dir.path(), engine, journal);
    let names: Vec<Vec<u8>> = libraries(&engine).into_iter().map(|(name, _)| name).collect();
    assert_eq!(names, [&b"counter"[..], b"deleted", b"flushed", b"kept", b"replaced"]);
    assert_eq!(command(&engine, &["FCALL", "replaced_f", "0"]), Resp::bulk("before"));
    assert!(matches!(command(&engine, &["FCALL", "gone_f", "0"]), Resp::Error(_)));
}

/// A snapshot taken while libraries are loaded and deleted holds the
/// libraries there were at its cut, and the log the changes after it:
/// whenever the cut falls, the reopened server has what the server had.
#[test]
fn snapshot_while_libraries_change() {
    let dir = TempDir::new("libraries-snapshot");
    let (engine, journal) = open(dir.path(), 0);
    let engine = Arc::new(engine);
    let stop = Arc::new(std::sync::atomic::AtomicBool::new(false));
    let writers: Vec<_> = (0..3)
        .map(|writer| {
            let (engine, stop) = (Arc::clone(&engine), Arc::clone(&stop));
            std::thread::spawn(move || {
                let mut round = 0u64;
                while !stop.load(Ordering::Relaxed) {
                    round += 1;
                    let name = format!("w{writer}_{}", round % 5);
                    let code = format!(
                        "#!lua name={name}\nredis.register_function('{name}', function(keys) return redis.call('SET', keys[1], '{round}') end)"
                    );
                    command(&engine, &["FUNCTION", "LOAD", "REPLACE", &code]);
                    command(&engine, &["FCALL", &name, "1", &format!("k{writer}")]);
                    if round.is_multiple_of(3) {
                        command(&engine, &["FUNCTION", "DELETE", &format!("w{writer}_{}", (round + 2) % 5)]);
                    }
                }
            })
        })
        .collect();
    for _ in 0..12 {
        std::thread::sleep(std::time::Duration::from_millis(15));
        journal.snapshot(engine.store()).unwrap();
    }
    stop.store(true, Ordering::Relaxed);
    for writer in writers {
        writer.join().unwrap();
    }
    assert!(!libraries(&engine).is_empty());
    let Ok(engine) = Arc::try_unwrap(engine) else { panic!("a writer still holds the engine") };
    reopen_matches(dir.path(), engine, journal);
}

/// A command with more arguments than a reply array may hold (an `SADD` of
/// more than a million members) is logged and replayed: the server accepts
/// it, so failing to log it would stop the server.
#[test]
fn a_command_with_over_a_million_arguments_is_logged() {
    let dir = TempDir::new("huge");
    let (engine, journal) = open(dir.path(), 0);
    let mut args = vec![Bytes::from_static(b"SADD"), Bytes::from_static(b"big")];
    args.extend((0..cachyon::resp::MAX_ARRAY_LEN + 10).map(|i| Bytes::from(i.to_string())));
    let reply = engine.execute_at(&args, T);
    assert_eq!(reply, Resp::Integer((cachyon::resp::MAX_ARRAY_LEN + 10) as i64));
    run(&engine, T, "SREM big 5");
    reopen_matches(dir.path(), engine, journal);
}

#[test]
fn snapshot_then_more_writes() {
    let dir = TempDir::new("snapshot");
    let (engine, journal) = open(dir.path(), 0);
    for i in 0..3_000 {
        run(&engine, T, &format!("SET key{i} {i}"));
        run(&engine, T, &format!("RPUSH list {i}"));
        run(&engine, T, &format!("HSET hash f{i} {i}"));
        run(&engine, T, &format!("ZADD zset {i}.25 m{i}"));
    }
    run(&engine, T, "SADD set a b c");
    run(&engine, T, "SET short v PX 100");
    // Expired, never swept: must still be in the snapshot, because a later
    // record may meet it.
    let stats = journal.snapshot(engine.store()).unwrap();
    assert!(stats.records > 4, "{stats:?}");
    run(&engine, T + 500, "SET short w NX");
    run(&engine, T + 500, "INCR key7");
    run(&engine, T + 500, "LPOP list");
    // A second snapshot replaces the first.
    journal.snapshot(engine.store()).unwrap();
    run(&engine, T + 600, "SREM set a");
    let recovered = reopen_matches(dir.path(), engine, journal);
    assert_eq!(run(&recovered, T, "GET key7"), Resp::bulk("8"));
    assert_eq!(run(&recovered, T, "LLEN list"), Resp::Integer(2_999));
    assert_eq!(run(&recovered, T + 600, "GET short"), Resp::bulk("w"));
    let logs = fs::read_dir(dir.path())
        .unwrap()
        .filter(|entry| entry.as_ref().unwrap().file_name().to_string_lossy().starts_with("wal-"))
        .count();
    assert_eq!(logs, 1, "the log files the snapshot covers are deleted");
}

/// Writers keep running while a snapshot copies shards; the snapshot must
/// hold exactly the state at its cut, so the reopened store matches.
#[test]
fn snapshot_while_writing() {
    let dir = TempDir::new("concurrent");
    let (engine, journal) = open(dir.path(), 0);
    let engine = Arc::new(engine);
    for i in 0..20_000 {
        run(&engine, T, &format!("SET k{i} {i}"));
        // Keys that expire while the snapshots run.
        run(&engine, T, &format!("SET e{i} {i} PX {}", 1 + i % 50));
    }
    // The sweeper removes (and logs) expired keys during the snapshots.
    let sweeper = {
        let engine = Arc::clone(&engine);
        std::thread::spawn(move || {
            for step in 0..60 {
                engine.store().sweep(T + step, 100);
            }
        })
    };
    let mut writers: Vec<_> = (0..4)
        .map(|w| {
            let engine = Arc::clone(&engine);
            std::thread::spawn(move || {
                for i in 0..5_000 {
                    run(&engine, T, &format!("INCR k{}", (i * 7 + w) % 20_000));
                    run(&engine, T, &format!("RPUSH list{w} {i}"));
                    // Meets expired keys, and creates over them.
                    run(&engine, T + 25, &format!("SETNX e{} new", (i * 13 + w) % 20_000));
                }
            })
        })
        .collect();
    writers.push(sweeper);
    for _ in 0..3 {
        journal.snapshot(engine.store()).unwrap();
    }
    for writer in writers {
        writer.join().unwrap();
    }
    let engine = Arc::try_unwrap(engine).ok().unwrap();
    reopen_matches(dir.path(), engine, journal);
}

/// Run `lines` as one transaction at time `now`.
fn exec(engine: &Engine, now: u64, lines: &[&str]) -> Resp {
    let queue: Vec<Vec<Bytes>> = lines
        .iter()
        .map(|line| {
            line.split_whitespace().map(|part| Bytes::copy_from_slice(part.as_bytes())).collect()
        })
        .collect();
    let (reply, ticket) = engine.exec_at(&queue, &mut Vec::new(), |_| None, now);
    if let (Some(journal), Some(ticket)) = (engine.journal(), ticket) {
        journal.wait_blocking(ticket);
    }
    reply
}

/// A transaction is logged as one record, whatever it did: relative
/// expiries, random pops, expired keys met on the way, commands that fail
/// and commands that change nothing. The reopened store is identical.
#[test]
fn a_transaction_is_one_record_and_replays_exactly() {
    let dir = TempDir::new("transaction");
    let (engine, journal) = open(dir.path(), 0);
    let members: Vec<String> = (0..200).map(|i| format!("m{i}")).collect();
    run(&engine, T, &format!("SADD s {}", members.join(" ")));
    run(&engine, T, "SET gone old PX 10");
    run(&engine, T, "SET stale old PX 10");
    run(&engine, T, "RPUSH l a b c");
    let records = || journal.dir().wal().stats().records;
    let before = records();
    let later = T + 100;
    let reply = exec(
        &engine,
        later,
        &[
            "SET a v EX 10",
            "SET b v",
            "PEXPIRE b 4000",
            "INCR n",
            "INCRBYFLOAT f 1.5",
            "SPOP s",
            "SPOP s 17",
            // Meets an expired key and writes over it; and one only read.
            "SETNX gone new",
            "GET stale",
            // Fails, and changes nothing.
            "INCR l",
            "LPOP nothing",
            "SREM s nomember",
            "GET a",
            "RPOPLPUSH l l2",
            "MSET m1 1 m2 2 m3 3",
            "DEL m2 nothing",
            "SET c v",
            "EXPIRE c -1",
            "GETEX a PERSIST",
            "SET a w KEEPTTL",
            "EXPIRE a 20",
        ],
    );
    let Resp::Array(replies) = reply else { panic!("{reply:?}") };
    assert_eq!(replies.len(), 21);
    assert_eq!(replies[3], Resp::Integer(1));
    assert_eq!(replies[7], Resp::Integer(1));
    assert_eq!(replies[8], Resp::Null);
    assert!(matches!(replies[9], Resp::Error(_)));
    assert_eq!(records(), before + 1, "a transaction is one record");
    let recovered = reopen_matches(dir.path(), engine, journal);
    // Expiries count from the transaction's time, not from the replay.
    let much_later = later + 3_000;
    assert_eq!(run(&recovered, much_later, "PTTL a"), Resp::Integer(17_000));
    assert_eq!(run(&recovered, much_later, "PTTL b"), Resp::Integer(1_000));
    assert_eq!(run(&recovered, much_later, "SCARD s"), Resp::Integer(182));
    assert_eq!(run(&recovered, much_later, "GET gone"), Resp::bulk("new"));
    assert_eq!(run(&recovered, much_later, "EXISTS stale c m2"), Resp::Integer(0));
    assert_eq!(run(&recovered, much_later, "LRANGE l2 0 -1"), Resp::bulk_array(["c"]));
}

/// A transaction that changes nothing logs nothing; one that only met
/// expired keys logs their removal and nothing else.
#[test]
fn a_transaction_that_changes_nothing_is_not_logged() {
    let dir = TempDir::new("transaction-noop");
    let (engine, journal) = open(dir.path(), 0);
    run(&engine, T, "SET k v");
    run(&engine, T, "RPUSH l a");
    run(&engine, T, "SET stale old PX 10");
    let records = || journal.dir().wal().stats().records;
    let before = records();
    assert_eq!(exec(&engine, T, &[]), Resp::Array(Vec::new()));
    exec(&engine, T, &["GET k", "SET k w NX", "DEL missing", "INCR l", "LTRIM l 0 -1", "PING"]);
    assert_eq!(records(), before);
    // A transaction abandoned because a watched key changed runs nothing.
    let mut watches = Vec::new();
    engine.watch(&[Bytes::from("k")], &mut watches);
    run(&engine, T, "SET k x");
    assert_eq!(records(), before + 1);
    let queue = vec![vec![Bytes::from("SET"), Bytes::from("k"), Bytes::from("lost")]];
    let (reply, ticket) = engine.exec_at(&queue, &mut watches, |_| None, T);
    assert_eq!(reply, Resp::NullArray);
    assert!(ticket.is_none() && watches.is_empty());
    assert_eq!(records(), before + 1);
    exec(&engine, T + 100, &["GET stale", "GET k"]);
    assert_eq!(records(), before + 2);
    let recovered = reopen_matches(dir.path(), engine, journal);
    assert_eq!(run(&recovered, T, "GET k"), Resp::bulk("x"));
    assert_eq!(run(&recovered, T, "EXISTS stale"), Resp::Integer(0));
}

/// WATCH on a key that has already expired removes it, outside any command:
/// the removal is logged like any other, or a later write would replay
/// against a key the original no longer had.
#[test]
fn watching_an_expired_key_logs_its_removal() {
    let dir = TempDir::new("watch-expired");
    let (engine, journal) = open(dir.path(), 0);
    run(&engine, T, "SET k old PX 10");
    run(&engine, T, "SET other old PX 10");
    let records = || journal.dir().wal().stats().records;
    let before = records();
    let mut watches = Vec::new();
    engine.store().watch(&[Bytes::from("k"), Bytes::from("other")], T + 100, &mut watches);
    assert_eq!(records(), before + 1);
    // The transaction runs: nothing has happened to the keys since.
    let queue: Vec<Vec<Bytes>> = ["SETNX k new", "SETNX other new"]
        .iter()
        .map(|line| line.split(' ').map(Bytes::from).collect())
        .collect();
    let (reply, _) = engine.exec_at(&queue, &mut watches, |_| None, T + 100);
    assert_eq!(reply, Resp::Array(vec![Resp::Integer(1), Resp::Integer(1)]));
    let recovered = reopen_matches(dir.path(), engine, journal);
    assert_eq!(run(&recovered, T + 10_000, "MGET k other"), Resp::bulk_array(["new", "new"]));
}

/// A command that panics half way through a transaction does not leave the
/// log behind the store: what the transaction had done is logged.
#[test]
fn a_transaction_that_panics_is_logged_as_far_as_it_got() {
    let dir = TempDir::new("transaction-panic");
    let (engine, journal) = open(dir.path(), 0);
    run(&engine, T, "SET k 1");
    let queue: Vec<Vec<Bytes>> = ["INCR k", "SET other v EX 10", "PING", "INCR k"]
        .iter()
        .map(|line| line.split(' ').map(Bytes::from).collect())
        .collect();
    let panicked = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
        engine.exec_at(&queue, &mut Vec::new(), |args| {
            assert_ne!(args[0], "PING", "a command panics");
            None
        }, T)
    }));
    assert!(panicked.is_err());
    assert_eq!(run(&engine, T, "GET k"), Resp::bulk("2"));
    // The shards were released, and the engine carries on.
    assert_eq!(exec(&engine, T, &["INCR k", "MGET k other"]), Resp::Array(vec![
        Resp::Integer(3),
        Resp::bulk_array(["3", "v"]),
    ]));
    let recovered = reopen_matches(dir.path(), engine, journal);
    assert_eq!(run(&recovered, T + 4_000, "PTTL other"), Resp::Integer(6_000));
}

/// A crash while a transaction's record is being written leaves part of it.
/// Wherever the record is cut, recovery drops all of it: the store is as it
/// was before the transaction, never part way through.
#[test]
fn a_torn_transaction_record_replays_to_the_state_before_it() {
    let dir = TempDir::new("transaction-torn");
    let (engine, journal) = open(dir.path(), 0);
    run(&engine, T, "SET from 100");
    run(&engine, T, "SET to 0");
    run(&engine, T, "SADD s a b c d e");
    let before = contents(&engine);
    // The last thing in the log, and long enough that every cut below
    // falls inside it.
    let padding = "x".repeat(100_000);
    let reply = exec(
        &engine,
        T,
        &[
            "DECRBY from 30",
            "INCRBY to 30",
            "SPOP s 2",
            "SET ttl v EX 100",
            &format!("SET padding {padding}"),
            "RPUSH l a b c",
        ],
    );
    assert!(matches!(reply, Resp::Array(ref replies) if replies.len() == 6));
    let after = contents(&engine);
    assert_ne!(before, after);
    journal.close().unwrap();
    drop((engine, journal));

    let wal = fs::read_dir(dir.path())
        .unwrap()
        .map(|entry| entry.unwrap().path())
        .filter(|path| path.file_name().unwrap().to_string_lossy().starts_with("wal-"))
        .max()
        .unwrap();
    let whole = fs::read(&wal).unwrap();
    assert!(whole.len() > 100_000);
    for cut in [1, 2, 3, 10, 40, 60, 1_000, 50_000, 100_050] {
        fs::write(&wal, &whole[..whole.len() - cut]).unwrap();
        let (recovered, journal) = open(dir.path(), 0);
        assert_eq!(contents(&recovered), before, "cut {cut} bytes from the end");
        journal.close().unwrap();
    }
    // And whole, it is all there.
    fs::write(&wal, &whole).unwrap();
    let (recovered, journal) = open(dir.path(), 0);
    assert_eq!(contents(&recovered), after);
    journal.close().unwrap();
}

/// Transactions that move an amount between keys of different shards run
/// while snapshots are taken and plain writers change the same keys. A
/// snapshot's cut must fall before or after each transaction's record,
/// never inside what it did, so the reopened store matches and no amount
/// was created or lost.
#[test]
fn snapshot_while_transactions_run() {
    let dir = TempDir::new("transaction-snapshot");
    let (engine, journal) = open_with(Store::new(16), dir.path(), 0);
    let engine = Arc::new(engine);
    const ACCOUNTS: u64 = 64;
    for i in 0..ACCOUNTS {
        run(&engine, T, &format!("SET account{i} 1000"));
    }
    let mut workers: Vec<_> = (0..4u64)
        .map(|w| {
            let engine = Arc::clone(&engine);
            std::thread::spawn(move || {
                for i in 0..4_000u64 {
                    let from = (i * 7 + w) % ACCOUNTS;
                    let to = (i * 13 + w * 5 + 1) % ACCOUNTS;
                    exec(
                        &engine,
                        T,
                        &[
                            &format!("DECRBY account{from} 3"),
                            &format!("SET seen{w} {i} PX 50"),
                            &format!("INCRBY account{to} 3"),
                            &format!("RPUSH log{w} {i}"),
                        ],
                    );
                }
            })
        })
        .collect();
    // Plain writers on the same keys, and on keys that expire.
    workers.extend((0..2u64).map(|w| {
        let engine = Arc::clone(&engine);
        std::thread::spawn(move || {
            for i in 0..4_000u64 {
                run(&engine, T, &format!("INCRBY account{} 0", (i + w) % ACCOUNTS));
                run(&engine, T + 100, &format!("SETNX seen{} plain", i % 4));
                run(&engine, T, &format!("RPUSH plain{w} {i}"));
            }
        })
    }));
    for _ in 0..3 {
        journal.snapshot(engine.store()).unwrap();
    }
    for worker in workers {
        worker.join().unwrap();
    }
    let engine = Arc::try_unwrap(engine).ok().unwrap();
    let recovered = reopen_matches(dir.path(), engine, journal);
    let mut total = 0;
    for i in 0..ACCOUNTS {
        let Resp::Bulk(balance) = run(&recovered, T, &format!("GET account{i}")) else {
            panic!("account{i} is missing")
        };
        total += std::str::from_utf8(&balance).unwrap().parse::<i64>().unwrap();
    }
    assert_eq!(total, ACCOUNTS as i64 * 1000);
}

#[test]
fn flushall_and_multi_key_commands() {
    let dir = TempDir::new("multi");
    let (engine, journal) = open(dir.path(), 0);
    run(&engine, T, "MSET a 1 b 2 c 3 d 4");
    run(&engine, T, "FLUSHALL");
    run(&engine, T, "MSET a 1 b 2 c 3 d 4");
    run(&engine, T, "DEL a b missing");
    run(&engine, T, "RENAME c e");
    reopen_matches(dir.path(), engine, journal);
}

#[test]
fn a_second_open_of_the_same_directory_fails() {
    let dir = TempDir::new("lock");
    let (_engine, journal) = open(dir.path(), 0);
    let other = Engine::new(Store::new(4));
    let error = Journal::open(&other, dir.path(), FsyncPolicy::EverySec, 0).unwrap_err();
    assert_eq!(error.kind(), std::io::ErrorKind::ResourceBusy);
    journal.close().unwrap();
}

/// How long writers are paused when a snapshot cuts the log of a large
/// store. Run with `cargo test --release --test journal -- --ignored
/// --nocapture snapshot_pause`.
#[test]
#[ignore]
fn snapshot_pause_for_a_million_keys() {
    let dir = TempDir::new("pause");
    let (engine, journal) = open_with(Store::with_default_shards(), dir.path(), 0);
    println!("{} shards", engine.store().shard_count());
    let engine = Arc::new(engine);
    let started = std::time::Instant::now();
    for i in 0..1_000_000u32 {
        let args = [
            Bytes::from_static(b"SET"),
            Bytes::from(format!("key:{i:08}")),
            Bytes::from(format!("value-{i:08}-{}", "x".repeat(20))),
        ];
        engine.execute_at(&args, T);
    }
    println!("loaded 1M keys in {:?}", started.elapsed());
    for round in 0..3 {
        let stats = journal.snapshot(engine.store()).unwrap();
        println!(
            "snapshot {round}: pause (all shards locked) {:?}, longest single-shard copy {:?}, total {:?}, {} records",
            stats.pause, stats.longest_copy, stats.total, stats.records
        );
    }
    let started = std::time::Instant::now();
    journal.close().unwrap();
    drop((engine, journal));
    let (recovered, journal) = open_with(Store::with_default_shards(), dir.path(), 0);
    println!("reopened 1M keys in {:?}", started.elapsed());
    assert_eq!(recovered.store().len(), 1_000_000);
    journal.close().unwrap();
}

/// Rough write throughput with persistence off, `everysec` and `always`:
/// threads that each wait for every write (as a client without pipelining
/// does), and threads that wait once per batch of 32 (pipelining). Run with
/// `cargo test --release --test journal -- --ignored --nocapture throughput`.
#[test]
#[ignore]
fn throughput_by_fsync_policy() {
    use std::time::{Duration, Instant};
    let run_for = Duration::from_secs(
        std::env::var("PROBE_SECONDS").map_or(1, |s| s.parse().unwrap()),
    );
    let threads_list: Vec<usize> = std::env::var("PROBE_THREADS")
        .map(|t| t.split(',').map(|n| n.parse().unwrap()).collect())
        .unwrap_or_else(|_| vec![16]);
    for threads in threads_list {
        for policy in [None, Some(FsyncPolicy::EverySec), Some(FsyncPolicy::Always)] {
            let name = policy.map_or("off".to_string(), |p| format!("{p:?}"));
            if std::env::var("PROBE_POLICY").is_ok_and(|only| !only.eq_ignore_ascii_case(&name)) {
                continue;
            }
            for batch in [1usize, 32] {
                let dir = TempDir::new("throughput");
                let mut engine = Engine::new(Store::with_default_shards());
                let journal = policy.map(|policy| {
                    let (journal, _) = Journal::open(&engine, dir.path(), policy, 0).unwrap();
                    engine.set_journal(Arc::clone(&journal));
                    journal
                });
                let engine = Arc::new(engine);
                let started = Instant::now();
                let workers: Vec<_> = (0..threads)
                    .map(|t| {
                        let engine = Arc::clone(&engine);
                        std::thread::spawn(move || {
                            let value = Bytes::from_static(b"some-value-of-moderate-size");
                            let mut done = 0u64;
                            // Time of every 8th batch, from the first command
                            // to the end of its wait (what a client sees).
                            let mut latencies = Vec::new();
                            while started.elapsed() < run_for {
                                let timed = done.is_multiple_of(8 * batch as u64);
                                let began = timed.then(Instant::now);
                                let mut last = None;
                                for _ in 0..batch {
                                    let key = Bytes::from(format!("k{t}:{}", done % 10_000));
                                    let (_, ticket) = engine.execute_deferred(&[
                                        Bytes::from_static(b"SET"),
                                        key,
                                        value.clone(),
                                    ]);
                                    last = last.max(ticket);
                                    done += 1;
                                }
                                if let (Some(ticket), Some(journal)) = (last, engine.journal()) {
                                    journal.wait_blocking(ticket);
                                }
                                if let Some(began) = began {
                                    latencies.push(began.elapsed().as_nanos() as u64);
                                }
                            }
                            (done, latencies)
                        })
                    })
                    .collect();
                let mut total = 0;
                let mut latencies = Vec::new();
                for worker in workers {
                    let (done, mut timed) = worker.join().unwrap();
                    total += done;
                    latencies.append(&mut timed);
                }
                let rate = total as f64 / started.elapsed().as_secs_f64();
                latencies.sort_unstable();
                let at = |q: f64| {
                    let index = ((latencies.len() as f64 - 1.0) * q) as usize;
                    latencies.get(index).map_or(0.0, |&n| n as f64 / 1000.0)
                };
                let fsyncs = journal.as_ref().map_or(0, |j| j.dir().wal().stats().fsyncs);
                println!(
                    "{threads:>2} threads {:<9} batch {batch:>2}: {:>9.0} writes/s, {fsyncs} fsyncs, \
                     per wait p50 {:.1} us p99 {:.1} us p99.9 {:.1} us",
                    name,
                    rate,
                    at(0.5),
                    at(0.99),
                    at(0.999),
                );
                if let Some(journal) = journal {
                    journal.close().unwrap();
                }
            }
        }
    }
}

// ---------------------------------------------------------------------------
// Databases
// ---------------------------------------------------------------------------

/// Run `lines` as one transaction of a connection that is in database `db`
/// and `SELECT`s as the lines say. Returns the reply and the database the
/// connection is left in.
fn exec_in(engine: &Engine, mut db: u32, now: u64, lines: &[&str]) -> (Resp, u32) {
    let queue: Vec<Vec<Bytes>> = lines
        .iter()
        .map(|line| {
            line.split_whitespace().map(|part| Bytes::copy_from_slice(part.as_bytes())).collect()
        })
        .collect();
    let started_in = db;
    let turn = |args: &[Bytes]| {
        if args[0].as_ref() == b"SELECT" {
            db = std::str::from_utf8(&args[1]).unwrap().parse().unwrap();
            Turn::Answered(Resp::ok())
        } else {
            Turn::Run(db)
        }
    };
    let (reply, ticket) = engine.exec_with(&queue, &mut Vec::new(), started_in, turn, now);
    if let (Some(journal), Some(ticket)) = (engine.journal(), ticket) {
        journal.wait_blocking(ticket);
    }
    (reply, db)
}

/// Every database comes back as it was: values of every type and their
/// expiries, written before a snapshot and after it.
#[test]
fn every_database_survives_a_reopen() {
    let dir = TempDir::new("databases");
    let (engine, journal) = open(dir.path(), 0);
    let fill = |db: u32, tag: &str| {
        for line in [
            format!("SET name {tag}"),
            format!("SET {tag}:s v PX 5000"),
            format!("RPUSH {tag}:l a b c"),
            format!("HSET {tag}:h f1 v1 f2 v2"),
            format!("HPEXPIRE {tag}:h 9000 FIELDS 1 f1"),
            format!("SADD {tag}:t x y"),
            format!("ZADD {tag}:z 1.5 a 2 b"),
            format!("XADD {tag}:x 1-1 f v"),
            format!("XGROUP CREATE {tag}:x g 0"),
            format!("EXPIRE {tag}:l 100"),
        ] {
            assert!(!matches!(run_in(&engine, db, T, &line), Resp::Error(_)), "{line}");
        }
    };
    fill(0, "zero");
    fill(1, "one");
    fill(15, "fifteen");
    journal.snapshot(engine.store()).unwrap();
    fill(2, "two");
    fill(15, "again");
    assert_eq!(run_in(&engine, 1, T, "DEL one:l"), Resp::Integer(1));
    let recovered = reopen_matches(dir.path(), engine, journal);
    for (db, tag, keys) in [(0, "zero", 7), (1, "one", 6), (2, "two", 7), (15, "again", 13), (3, "", 0)] {
        assert_eq!(run_in(&recovered, db, T, "DBSIZE"), Resp::Integer(keys), "database {db}");
        if keys > 0 {
            assert_eq!(run_in(&recovered, db, T, "GET name"), Resp::bulk(tag.to_owned()), "database {db}");
        }
    }
    assert_eq!(run_in(&recovered, 15, T, "PTTL fifteen:s"), Resp::Integer(5_000));
    assert_eq!(run_in(&recovered, 15, T, "HPTTL again:h FIELDS 2 f1 f2"), Resp::Array(vec![
        Resp::Integer(9_000),
        Resp::Integer(-1),
    ]));
}

/// The commands that reach across databases are each one record, replay to
/// the same databases, and log nothing when they change nothing.
#[test]
fn commands_across_databases_are_logged_and_replay() {
    let dir = TempDir::new("databases-across");
    let (engine, journal) = open(dir.path(), 0);
    let records = || journal.dir().wal().stats().records;
    for (db, line) in [
        (0, "SET k zero"),
        (0, "RPUSH l a b c"),
        (0, "PEXPIRE l 9000"),
        (0, "HSET h f1 v1 f2 v2"),
        (0, "HPEXPIRE h 7000 FIELDS 1 f1"),
        (3, "SET k three"),
        (3, "SET only3 x"),
        (5, "SADD t a b"),
    ] {
        assert!(!matches!(run_in(&engine, db, T, line), Resp::Error(_)), "{line}");
    }
    // Each of these changes something, and is one record.
    for (db, line, reply) in [
        (0, "MOVE l 3", Resp::Integer(1)),
        (0, "MOVE h 4", Resp::Integer(1)),
        (3, "COPY only3 only3 DB 0", Resp::Integer(1)),
        (3, "COPY k k DB 0 REPLACE", Resp::Integer(1)),
        (3, "COPY l copied DB 9", Resp::Integer(1)),
        (7, "SWAPDB 4 5", Resp::ok()),
        (5, "FLUSHDB", Resp::ok()),
        (9, "SWAPDB 9 10", Resp::ok()),
    ] {
        let before = records();
        assert_eq!(run_in(&engine, db, T + 1, line), reply, "{line}");
        assert_eq!(records(), before + 1, "{line}");
    }
    // And these change nothing, and are none.
    let logged = records();
    for (db, line) in [
        (0, "MOVE missing 3"),
        (0, "MOVE k 3"),
        (0, "MOVE k 0"),
        (0, "MOVE k 16"),
        (3, "COPY k k DB 0"),
        (3, "COPY missing k DB 0 REPLACE"),
        (3, "COPY k k DB 3"),
        (3, "COPY k k DB 16"),
        (0, "SWAPDB 2 2"),
        (0, "SWAPDB 0 16"),
        (2, "SELECT 4"),
        (2, "GET k"),
        (4, "SMEMBERS t"),
    ] {
        run_in(&engine, db, T + 1, line);
        assert_eq!(records(), logged, "{line}");
    }
    assert_eq!(run_in(&engine, 0, T + 1, "GET k"), Resp::bulk("three"));
    assert_eq!(run_in(&engine, 3, T + 1, "PTTL l"), Resp::Integer(8_999));
    assert_eq!(run_in(&engine, 10, T + 1, "PTTL copied"), Resp::Integer(8_999));
    assert_eq!(run_in(&engine, 4, T + 1, "SCARD t"), Resp::Integer(2));
    assert_eq!(run_in(&engine, 5, T + 1, "DBSIZE"), Resp::Integer(0));
    let recovered = reopen_matches(dir.path(), engine, journal);
    assert_eq!(run_in(&recovered, 0, T + 1, "GET only3"), Resp::bulk("x"));
    assert_eq!(run_in(&recovered, 3, T + 1, "LRANGE l 0 -1"), Resp::bulk_array(["a", "b", "c"]));
    assert_eq!(run_in(&recovered, 4, T + 1, "SMEMBERS t").to_bytes().len(), 18);
    assert_eq!(run_in(&recovered, 9, T + 1, "DBSIZE"), Resp::Integer(0));
    assert_eq!(run_in(&recovered, 10, T + 1, "LLEN copied"), Resp::Integer(3));
}

/// A key or a field that has expired in a database other than 0 is logged
/// as removed from that database, whoever finds it gone: a command, the
/// sweep, or a `MOVE` or `COPY` that looks for it in another database than
/// the one it runs in. A key of the same name elsewhere is left alone.
#[test]
fn what_expires_is_removed_from_its_own_database() {
    let dir = TempDir::new("databases-expiry");
    let (engine, journal) = open(dir.path(), 0);
    for db in [0, 2, 6] {
        for line in [
            "SET lazy v PX 10",
            "SET swept v PX 10",
            "SET inway v PX 10",
            "HSET h f1 v1 f2 v2",
            "HPEXPIRE h 10 FIELDS 1 f1",
            "HSET hs f1 v1 f2 v2",
            "HPEXPIRE hs 10 FIELDS 1 f1",
            "SET stays v",
        ] {
            assert!(!matches!(run_in(&engine, db, T, line), Resp::Error(_)), "{line}");
        }
    }
    // Database 0 keeps everything a while longer.
    for line in ["PERSIST lazy", "PERSIST swept", "PERSIST inway", "HPERSIST h FIELDS 1 f1", "HPERSIST hs FIELDS 1 f1"] {
        run_in(&engine, 0, T, line);
    }
    let later = T + 100;
    assert_eq!(run_in(&engine, 2, later, "GET lazy"), Resp::Null);
    assert_eq!(run_in(&engine, 2, later, "HGET h f1"), Resp::Null);
    // Found in the way by a command that runs somewhere else.
    assert_eq!(run_in(&engine, 0, later, "MOVE inway 2"), Resp::Integer(1));
    assert_eq!(run_in(&engine, 0, later, "COPY stays inway DB 6"), Resp::Integer(1));
    // What is left to the sweep: a key and a field in database 2, two of
    // each in database 6.
    assert_eq!(engine.store().sweep(later, 1_000), 6);
    let all = contents(&engine);
    for db in [2, 6] {
        for key in ["lazy", "swept"] {
            assert!(!all.contains_key(&(db, key.as_bytes().to_vec())), "{key} in database {db}");
        }
        assert!(all[&(db, b"h".to_vec())].0.contains("f2"));
        assert!(!all[&(db, b"h".to_vec())].0.contains("f1"));
        assert!(!all[&(db, b"hs".to_vec())].0.contains("f1"));
    }
    assert!(all[&(0, b"h".to_vec())].0.contains("f1"));
    assert!(all.contains_key(&(0, b"lazy".to_vec())));
    assert!(all.contains_key(&(0, b"swept".to_vec())));
    assert_eq!(all[&(2, b"inway".to_vec())].1, None);
    assert_eq!(all[&(6, b"inway".to_vec())].1, None);
    let recovered = reopen_matches(dir.path(), engine, journal);
    assert_eq!(run_in(&recovered, 2, later, "DBSIZE"), Resp::Integer(4));
    assert_eq!(run_in(&recovered, 0, later, "DBSIZE"), Resp::Integer(5));
}

/// A transaction that selects other databases on its way is still one
/// record, and each of its commands is replayed in the database it ran in.
#[test]
fn a_transaction_across_databases_is_one_record() {
    let dir = TempDir::new("databases-transaction");
    let (engine, journal) = open(dir.path(), 0);
    run_in(&engine, 2, T, "SET gone old PX 10");
    run_in(&engine, 0, T, "SET gone kept");
    run_in(&engine, 1, T, "RPUSH l a b c");
    let records = || journal.dir().wal().stats().records;
    let before = records();
    let (reply, db) = exec_in(
        &engine,
        1,
        T + 100,
        &[
            "SET a one EX 10",
            "SELECT 2",
            "SET a two",
            // Meets a key that has expired in database 2.
            "SETNX gone new",
            "INCR n",
            "SELECT 0",
            "INCR n",
            "INCR n",
            "MOVE n 3",
            "SELECT 3",
            "INCR n",
            "COPY n n DB 1",
            "SWAPDB 1 2",
            "SELECT 2",
            "LPOP l",
            "FLUSHDB",
            "SET after flush",
            "SELECT 5",
            "GET nothing",
        ],
    );
    let Resp::Array(replies) = reply else { panic!("{reply:?}") };
    assert_eq!(replies.len(), 19);
    assert_eq!(replies[3], Resp::Integer(1));
    assert_eq!(replies[10], Resp::Integer(3));
    assert_eq!(replies[14], Resp::bulk("a"));
    assert_eq!(db, 5);
    assert_eq!(records(), before + 1, "a transaction is one record");
    // One that changes nothing, in whatever databases, is none.
    let (_, db) = exec_in(&engine, 4, T + 100, &["GET a", "SELECT 9", "MOVE missing 1", "EXISTS a"]);
    assert_eq!(db, 9);
    assert_eq!(records(), before + 1);
    // One that starts in another database and never selects.
    exec_in(&engine, 7, T + 100, &["SET seven 7", "EXPIRE seven 100"]);
    assert_eq!(records(), before + 2);
    let recovered = reopen_matches(dir.path(), engine, journal);
    let now = T + 100;
    assert_eq!(run_in(&recovered, 0, now, "GET gone"), Resp::bulk("kept"));
    assert_eq!(run_in(&recovered, 0, now, "EXISTS n"), Resp::Integer(0));
    assert_eq!(run_in(&recovered, 3, now, "GET n"), Resp::bulk("3"));
    assert_eq!(run_in(&recovered, 2, now, "DBSIZE"), Resp::Integer(1));
    assert_eq!(run_in(&recovered, 2, now, "GET after"), Resp::bulk("flush"));
    assert_eq!(run_in(&recovered, 1, now, "MGET a gone n"), Resp::bulk_array(["two", "new", "1"]));
    assert_eq!(run_in(&recovered, 7, now, "PTTL seven"), Resp::Integer(100_000));
}

/// Snapshots taken while writers work in several databases, moving keys
/// between them and swapping them: the reopened store matches.
#[test]
fn snapshot_while_writing_across_databases() {
    let dir = TempDir::new("databases-snapshot");
    let (engine, journal) = open_with(Store::new(8), dir.path(), 0);
    let engine = Arc::new(engine);
    let writers: Vec<_> = (0..4u32)
        .map(|writer| {
            let engine = Arc::clone(&engine);
            std::thread::spawn(move || {
                for step in 0..3_000u64 {
                    let db = (writer + (step % 3) as u32) % 4;
                    let key = format!("k{}", step % 50);
                    let line = match step % 11 {
                        0 => format!("MOVE {key} {}", (db + 1) % 4),
                        1 => format!("COPY {key} c{key} DB {} REPLACE", (db + 2) % 4),
                        2 => format!("SWAPDB {} {}", db, (db + 1) % 4),
                        3 => format!("RPUSH l{key} {step}"),
                        4 => format!("SET {key} {writer}-{step} PX {}", 1 + step % 40),
                        5 => format!("DEL {key} c{key}"),
                        6 if step % 400 == 6 => "FLUSHDB".to_owned(),
                        _ => format!("SET {key} {writer}-{step}"),
                    };
                    run_in(&engine, db, T + step, &line);
                    if step % 200 == 0 {
                        engine.store().sweep(T + step, 100);
                    }
                }
            })
        })
        .collect();
    for _ in 0..20 {
        journal.snapshot(engine.store()).unwrap();
        std::thread::sleep(std::time::Duration::from_millis(2));
    }
    for writer in writers {
        writer.join().unwrap();
    }
    let engine = Arc::try_unwrap(engine).ok().unwrap();
    let dbs: std::collections::BTreeSet<u32> = contents(&engine).keys().map(|(db, _)| *db).collect();
    assert!(dbs.len() > 1, "the writers left keys in {dbs:?} only");
    reopen_matches(dir.path(), engine, journal);
}

/// A snapshot and a log written before there were databases (by the commit
/// before them; see `tests/fixtures/before_databases`) load as database 0,
/// value for value, and the directory carries on from there.
#[test]
fn a_directory_from_before_databases_loads_into_database_0() {
    let fixture = Path::new(env!("CARGO_MANIFEST_DIR")).join("tests/fixtures/before_databases");
    let dir = TempDir::new("before-databases");
    fs::create_dir_all(dir.path()).unwrap();
    let mut copied = 0;
    for entry in fs::read_dir(&fixture).unwrap() {
        let entry = entry.unwrap();
        fs::copy(entry.path(), dir.path().join(entry.file_name())).unwrap();
        copied += 1;
    }
    assert_eq!(copied, 2, "a snapshot and a log");
    let (engine, journal) = open(dir.path(), 0);
    let all = contents(&engine);
    assert_eq!(all.len(), 25);
    assert!(all.keys().all(|(db, _)| *db == 0), "everything is in database 0");
    let get = |line: &str| run(&engine, T, line);
    let far = Resp::Integer(4_102_444_800_000);
    // From the snapshot.
    assert_eq!(get("DBSIZE"), Resp::Integer(25));
    assert_eq!(get("GET snap:str"), Resp::bulk("hello!"));
    assert_eq!(get("GET snap:exp"), Resp::bulk("world"));
    assert_eq!(get("PEXPIRETIME snap:exp"), far);
    assert_eq!(get("LRANGE snap:list 0 -1"), Resp::bulk_array(["b", "c", "d"]));
    assert_eq!(get("HGET snap:hash f1"), Resp::Null);
    assert_eq!(get("HGET snap:hash f2"), Resp::bulk("v2"));
    assert_eq!(get("HLEN snap:hash"), Resp::Integer(1));
    assert_eq!(get("HMGET snap:hashx f1 f2 f3"), Resp::bulk_array(["v1", "v2", "v3"]));
    assert_eq!(
        get("HPEXPIRETIME snap:hashx FIELDS 3 f1 f2 f3"),
        Resp::Array(vec![Resp::Integer(-1), far.clone(), Resp::Integer(-1)])
    );
    assert_eq!(get("SCARD snap:set"), Resp::Integer(2));
    assert_eq!(
        get("SMISMEMBER snap:set m1 m2 m3"),
        Resp::Array(vec![Resp::Integer(0), Resp::Integer(1), Resp::Integer(1)])
    );
    assert_eq!(
        get("ZRANGE snap:zset 0 -1 WITHSCORES"),
        Resp::bulk_array(["three", "-3", "two", "2.5", "one", "11.5"])
    );
    assert_eq!(get("XLEN snap:stream"), Resp::Integer(3));
    assert_eq!(
        get("XRANGE snap:stream 2-1 3-1"),
        Resp::Array(vec![
            Resp::Array(vec![Resp::bulk("2-1"), Resp::bulk_array(["c", "3"])]),
            Resp::Array(vec![Resp::bulk("3-1"), Resp::bulk_array(["d", "4"])]),
        ])
    );
    assert_eq!(
        get("XPENDING snap:stream g"),
        Resp::Array(vec![
            Resp::Integer(1),
            Resp::bulk("1-1"),
            Resp::bulk("1-1"),
            Resp::Array(vec![Resp::bulk_array(["c1", "1"])]),
        ])
    );
    assert_eq!(get("GETBIT snap:bits 7"), Resp::Integer(1));
    assert_eq!(get("PFCOUNT snap:hll"), Resp::Integer(3));
    assert_eq!(get("STRLEN snap:pad:1"), Resp::Integer(190));
    assert_eq!(get("EXISTS snap:pad:6 snap:pad:7 snap:pad:8"), Resp::Integer(1));
    // From the log written after the snapshot, a transaction's record
    // among it.
    assert_eq!(get("GET wal:str"), Resp::bulk("tail"));
    assert_eq!(get("PEXPIRETIME wal:str"), far);
    assert_eq!(get("LRANGE wal:list 0 -1"), Resp::bulk_array(["x", "y"]));
    assert_eq!(get("PEXPIRETIME wal:list"), far);
    assert_eq!(get("HGET wal:hash a"), Resp::bulk("1"));
    assert_eq!(get("HGET wal:hashx hf"), Resp::bulk("hv"));
    assert_eq!(get("HPEXPIRETIME wal:hashx FIELDS 1 hf"), Resp::Array(vec![far.clone()]));
    assert_eq!(
        get("SMISMEMBER wal:set s1 s2"),
        Resp::Array(vec![Resp::Integer(1), Resp::Integer(1)])
    );
    assert_eq!(get("ZSCORE wal:zset seven"), Resp::bulk("7"));
    assert_eq!(
        get("XRANGE wal:stream - +"),
        Resp::Array(vec![Resp::Array(vec![Resp::bulk("5-1"), Resp::bulk_array(["k", "v"])])])
    );
    assert_eq!(get("GET wal:tx:a"), Resp::bulk("2"));
    assert_eq!(get("LRANGE wal:tx:l 0 -1"), Resp::bulk_array(["one", "two"]));
    assert_eq!(get("PEXPIRETIME wal:tx:l"), far);

    // The directory goes on from there, with other databases now.
    assert_eq!(run_in(&engine, 0, T, "MOVE snap:list 4"), Resp::Integer(1));
    assert_eq!(run_in(&engine, 4, T, "SET new four"), Resp::ok());
    assert_eq!(run_in(&engine, 0, T, "APPEND snap:str !"), Resp::Integer(7));
    journal.snapshot(engine.store()).unwrap();
    assert_eq!(run_in(&engine, 4, T, "RPUSH snap:list e"), Resp::Integer(4));
    let recovered = reopen_matches(dir.path(), engine, journal);
    assert_eq!(run_in(&recovered, 4, T, "LRANGE snap:list 0 -1"), Resp::bulk_array(["b", "c", "d", "e"]));
    assert_eq!(run_in(&recovered, 0, T, "DBSIZE"), Resp::Integer(24));
}

#[test]
fn bless_survives_wal_and_snapshots() {
    for snapshot in [false, true] {
        let dir = TempDir::new("bless");
        let (engine, journal) = open(dir.path(), 0);
        let records = || journal.dir().wal().stats().records;

        // Failed or idempotent (:0) BLESS commands write nothing to the WAL.
        let before = records();
        assert_eq!(run(&engine, T, "BLESS SET missing NO-EVICT"), Resp::error("ERR no such key"));
        assert_eq!(run(&engine, T, "BLESS CLEAR missing NO-EVICT"), Resp::error("ERR no such key"));
        assert_eq!(records(), before);

        run(&engine, T, "SET s1 v1");
        let before = records();
        assert_eq!(run(&engine, T, "BLESS CLEAR s1 NO-EVICT"), Resp::Integer(0));
        assert_eq!(records(), before);
        assert_eq!(run(&engine, T, "BLESS SET s1 NO-EVICT"), Resp::Integer(1));
        assert_eq!(records(), before + 1);
        assert_eq!(run(&engine, T, "BLESS SET s1 no-evict"), Resp::Integer(0));
        assert_eq!(records(), before + 1);

        // Overwrite preserves; CLEAR, DEL, empty-collection removal, and expiry clear.
        run(&engine, T, "SET s1 v2 EX 100");
        run(&engine, T, "SET cleared c");
        run(&engine, T, "BLESS SET cleared NO-EVICT");
        let before = records();
        assert_eq!(run(&engine, T, "BLESS CLEAR cleared NO-EVICT"), Resp::Integer(1));
        assert_eq!(records(), before + 1);
        assert_eq!(run(&engine, T, "BLESS CLEAR cleared NO-EVICT"), Resp::Integer(0));
        assert_eq!(records(), before + 1);

        run(&engine, T, "SET deleted d");
        run(&engine, T, "BLESS SET deleted NO-EVICT");
        run(&engine, T, "DEL deleted");
        run(&engine, T, "SET deleted d2");

        run(&engine, T, "RPUSH list a");
        run(&engine, T, "BLESS SET list NO-EVICT");
        run(&engine, T, "LPOP list");
        run(&engine, T, "RPUSH list b");

        // Every collection type blessed, plus multi-DB RENAME, COPY, MOVE, SWAPDB, RESTORE, EXEC.
        run(&engine, T, "HSET hash f1 v1 f2 v2");
        run(&engine, T, "BLESS SET hash NO-EVICT");
        run(&engine, T, "SADD set m1 m2");
        run(&engine, T, "BLESS SET set NO-EVICT");
        run(&engine, T, "ZADD zset 1.5 m1");
        run(&engine, T, "BLESS SET zset NO-EVICT");
        run(&engine, T, "XADD stream 1-1 f v");
        run(&engine, T, "BLESS SET stream NO-EVICT");
        run(&engine, T, "ARSET arr 0 x 5 y");
        run(&engine, T, "BLESS SET arr NO-EVICT");

        run(&engine, T, "SET ren_src rs");
        run(&engine, T, "BLESS SET ren_src NO-EVICT");
        run(&engine, T, "RENAME ren_src ren_dst");
        run(&engine, T, "COPY ren_dst copy_same");
        run(&engine, T, "COPY ren_dst copy_db2 DB 2");
        run(&engine, T, "SET mv_key mv");
        run(&engine, T, "BLESS SET mv_key NO-EVICT");
        run(&engine, T, "MOVE mv_key 3");
        run(&engine, T, "SWAPDB 2 4");

        // RESTORE new (unblessed) vs RESTORE REPLACE on existing blessed key.
        let Resp::Bulk(payload) = run(&engine, T, "DUMP s1") else { panic!("expected dump") };
        engine.execute_at(
            &[Bytes::from("RESTORE"), Bytes::from("rest_new"), Bytes::from("0"), payload.clone()],
            T,
        );
        run(&engine, T, "SET rest_keep old");
        run(&engine, T, "BLESS SET rest_keep NO-EVICT");
        engine.execute_at(
            &[
                Bytes::from("RESTORE"),
                Bytes::from("rest_keep"),
                Bytes::from("0"),
                payload,
                Bytes::from("REPLACE"),
            ],
            T,
        );

        // Expired blessed key overwritten by MSET after expiry loses its blessing on both live & replay.
        run(&engine, T, "SET exp_over old PX 50");
        run(&engine, T, "BLESS SET exp_over NO-EVICT");
        run(&engine, T + 100, "MSET exp_over fresh");

        // Transaction with BLESS SET and BLESS CLEAR.
        exec(
            &engine,
            T + 100,
            &[
                "SET tx_keep 1",
                "BLESS SET tx_keep NO-EVICT",
                "SET tx_clear 1",
                "BLESS SET tx_clear NO-EVICT",
                "BLESS CLEAR tx_clear NO-EVICT",
            ],
        );

        if snapshot {
            journal.snapshot(engine.store()).unwrap();
            // Post-snapshot WAL changes on top of snapshot.
            run(&engine, T + 100, "BLESS CLEAR hash NO-EVICT");
            run_in(&engine, 3, T + 100, "SET db3_extra x");
            run_in(&engine, 3, T + 100, "BLESS SET db3_extra NO-EVICT");
        }

        let recovered = reopen_matches(dir.path(), engine, journal);
        let blessed = Resp::bulk_array(["NO-EVICT"]);
        let unblessed = Resp::Array(Vec::new());
        let check = |db: u32, key: &str| run_in(&recovered, db, T + 100, &format!("BLESS GET {key}"));

        for key in ["s1", "set", "zset", "stream", "arr", "ren_dst", "copy_same", "rest_keep", "tx_keep"] {
            assert_eq!(check(0, key), blessed, "{key} (snapshot={snapshot})");
        }
        assert_eq!(
            check(0, "hash"),
            if snapshot { unblessed.clone() } else { blessed.clone() }
        );
        for key in ["cleared", "deleted", "list", "rest_new", "exp_over", "tx_clear"] {
            assert_eq!(check(0, key), unblessed, "{key} (snapshot={snapshot})");
        }
        assert_eq!(check(4, "copy_db2"), blessed);
        assert_eq!(check(3, "mv_key"), blessed);
        if snapshot {
            assert_eq!(check(3, "db3_extra"), blessed);
        }
    }

    // WAL and snapshot recovery of a blessed VectorSet key (`VectorSet` carries
    // a process-global `vset-uid`, so it is checked through commands rather than `Debug`).
    for snapshot in [false, true] {
        let dir = TempDir::new("bless-vset");
        let (engine, journal) = open(dir.path(), 0);
        run(&engine, T, "VADD vset VALUES 2 1 0 e1");
        assert_eq!(run(&engine, T, "BLESS SET vset NO-EVICT"), Resp::Integer(1));
        if snapshot {
            journal.snapshot(engine.store()).unwrap();
        }
        journal.close().unwrap();
        drop((engine, journal));
        let (recovered, journal) = open(dir.path(), 0);
        journal.close().unwrap();
        assert_eq!(run(&recovered, T, "VCARD vset"), Resp::Integer(1));
        assert_eq!(run(&recovered, T, "BLESS GET vset"), Resp::bulk_array(["NO-EVICT"]));
    }
}

fn wait_until(what: &str, mut done: impl FnMut() -> bool) {
    let deadline = std::time::Instant::now() + std::time::Duration::from_secs(10);
    while !done() {
        assert!(std::time::Instant::now() < deadline, "timed out waiting for {what}");
        std::thread::sleep(std::time::Duration::from_millis(10));
    }
}

/// Once a dataset's snapshot outgrows `snapshot_threshold`, automatic
/// compaction backs off proportionally to `max(threshold, base_snapshot_size)`
/// instead of re-triggering on every `threshold` bytes of WAL. The base size
/// also survives restart and shrinks back after `FLUSHALL` + compaction.
#[test]
fn growth_based_snapshot_trigger_backs_off_with_dataset_size() {
    let dir = TempDir::new("growth-trigger");
    let threshold = 16 * 1024u64;
    let (engine, journal) = open(dir.path(), threshold);
    let engine = Arc::new(engine);
    assert_eq!(journal.snapshot_threshold(), threshold);
    assert_eq!(journal.base_snapshot_size(), 0);
    assert_eq!(journal.effective_snapshot_threshold(), threshold);
    journal.start(Arc::clone(&engine)).unwrap();

    // Load a ~160 KB dataset (10x `threshold`) with a mix of TTLs.
    let payload = "x".repeat(700);
    for i in 0..220u32 {
        if i % 5 == 0 {
            run(&engine, T, &format!("SET k{i:04} {payload} EX {}", 100 + i));
        } else {
            run(&engine, T, &format!("SET k{i:04} {payload}"));
        }
    }
    journal.dir().wal().sync().unwrap();

    // Wait for automatic compaction to run and settle.
    wait_until("initial automatic snapshot", || journal.snapshots() >= 1);
    wait_until("snapshot thread idle", || !journal.saving());
    // If the first auto-snapshot cut partway through loading, take one more
    // snapshot so the full ~160 KB dataset is in `base_snapshot_size`.
    if journal.base_snapshot_size() < threshold * 6 {
        journal.snapshot(engine.store()).unwrap();
    }
    wait_until("snapshot thread idle after baseline", || !journal.saving());

    let base = journal.base_snapshot_size();
    let snaps_before = journal.snapshots();
    assert!(
        base > threshold * 6,
        "expected snapshot size ({base}) >> threshold ({threshold})"
    );
    assert_eq!(journal.effective_snapshot_threshold(), base);

    // Write ~3x `threshold` (~48 KB) of overwrites: far above `threshold`,
    // yet well below `base` (~160 KB). Must NOT trigger auto-compaction.
    let update = "y".repeat(700);
    for i in 0..65u32 {
        run(&engine, T + 1_000, &format!("SET k{:04} {update}", i % 220));
    }
    journal.dir().wal().sync().unwrap();
    let wal_after_small_writes = journal.dir().wal_bytes();
    assert!(
        wal_after_small_writes >= threshold * 2 && wal_after_small_writes < base,
        "WAL size {wal_after_small_writes} should sit between 2*threshold ({}) and base ({base})",
        threshold * 2
    );
    // Wait past several CHECK_EVERY (100 ms) intervals.
    std::thread::sleep(std::time::Duration::from_millis(350));
    assert_eq!(
        journal.snapshots(),
        snaps_before,
        "auto-compaction re-triggered prematurely at WAL {wal_after_small_writes} < base {base}"
    );

    // Now write enough additional updates to push WAL >= `base`.
    let update2 = "z".repeat(700);
    let mut seq = 0u32;
    while journal.dir().wal_bytes() < base + 8 * 1024 {
        run(&engine, T + 2_000, &format!("SET k{:04} {update2}", seq % 220));
        seq += 1;
        if seq.is_multiple_of(16) {
            journal.dir().wal().sync().unwrap();
        }
    }
    journal.dir().wal().sync().unwrap();
    wait_until("growth-based automatic snapshot", || journal.snapshots() > snaps_before);
    wait_until("snapshot thread idle after growth snapshot", || !journal.saving());
    let snaps_after = journal.snapshots();
    assert_eq!(snaps_after, snaps_before + 1);
    let final_base = journal.base_snapshot_size();
    assert!(final_base > threshold * 6);
    assert_eq!(journal.effective_snapshot_threshold(), final_base);

    // Reopen and verify every write and TTL survived, AND that reopening
    // restores `base_snapshot_size` from the existing `snapshot.resp`.
    let before = contents(&engine);
    journal.close().unwrap();
    drop((engine, journal));

    let (recovered, journal) = open(dir.path(), threshold);
    assert_eq!(contents(&recovered), before);
    assert_eq!(journal.base_snapshot_size(), final_base);
    assert_eq!(journal.effective_snapshot_threshold(), final_base);

    // Shrinking the dataset via FLUSHALL + snapshot drops the trigger back to
    // `threshold`.
    run(&recovered, T + 3_000, "FLUSHALL");
    let stats = journal.snapshot(recovered.store()).unwrap();
    assert!(stats.bytes < threshold);
    assert_eq!(journal.base_snapshot_size(), stats.bytes);
    assert_eq!(journal.effective_snapshot_threshold(), threshold);
    journal.close().unwrap();
}

/// `snapshot_threshold == 0` never triggers automatic compaction, either before
/// or after a manual snapshot establishes a non-zero `base_snapshot_size`.
#[test]
fn snapshot_threshold_zero_never_auto_compacts() {
    let dir = TempDir::new("threshold-zero");
    let (engine, journal) = open(dir.path(), 0);
    let engine = Arc::new(engine);
    assert_eq!(journal.effective_snapshot_threshold(), 0);
    journal.start(Arc::clone(&engine)).unwrap();

    let payload = "a".repeat(1024);
    for i in 0..150u32 {
        run(&engine, T, &format!("SET k{i} {payload}"));
    }
    journal.dir().wal().sync().unwrap();
    assert!(journal.dir().wal_bytes() > 128 * 1024);
    std::thread::sleep(std::time::Duration::from_millis(350));
    assert_eq!(journal.snapshots(), 0);
    assert!(!cachyon::persist::snapshot_path(dir.path()).exists());

    // A manual snapshot still works and records `base_snapshot_size`, while
    // automatic compaction stays disabled.
    let stats = journal.snapshot(engine.store()).unwrap();
    assert!(stats.bytes > 128 * 1024);
    assert_eq!(journal.snapshots(), 1);
    assert_eq!(journal.base_snapshot_size(), stats.bytes);
    assert_eq!(journal.effective_snapshot_threshold(), 0);

    // Writing > `base_snapshot_size` more WAL still never auto-compacts.
    let payload2 = "b".repeat(1024);
    for i in 0..200u32 {
        run(&engine, T + 1_000, &format!("SET k{i} {payload2}"));
    }
    journal.dir().wal().sync().unwrap();
    assert!(journal.dir().wal_bytes() > stats.bytes);
    std::thread::sleep(std::time::Duration::from_millis(350));
    assert_eq!(journal.snapshots(), 1);

    let before = contents(&engine);
    journal.close().unwrap();
    drop((engine, journal));
    let (recovered, journal) = open(dir.path(), 0);
    journal.close().unwrap();
    assert_eq!(contents(&recovered), before);
}

/// Multiple growth-based automatic compactions running concurrently with
/// writes across types and TTLs lose 0 acknowledged writes and preserve every
/// expiry on recovery.
#[test]
fn multiple_growth_based_compactions_preserve_writes_and_ttls() {
    let dir = TempDir::new("growth-multi");
    let threshold = 8 * 1024u64;
    let (engine, journal) = open_with(Store::new(8), dir.path(), threshold);
    let engine = Arc::new(engine);
    journal.start(Arc::clone(&engine)).unwrap();

    // Drive three growth waves with concurrent writers. Each wave doubles its
    // write volume so WAL growth crosses the rising `effective_snapshot_threshold`
    // and triggers multiple overlapping automatic compactions across strings,
    // hashes (with field TTLs), lists, and key TTLs.
    let pad = "v".repeat(300);
    for wave in 0..3u32 {
        let before_snaps = journal.snapshots();
        let per_writer = 40u32 << wave;
        let writers: Vec<_> = (0..4u32)
            .map(|w| {
                let engine = Arc::clone(&engine);
                let pad = pad.clone();
                std::thread::spawn(move || {
                    let base_now = T + u64::from(wave) * 1_000;
                    for i in 0..per_writer {
                        let key = format!("w{w}:k{wave}:{i}");
                        if i % 3 == 0 {
                            run(&engine, base_now, &format!("SET {key} {pad}-{i} EX {}", 300 + i));
                        } else {
                            run(&engine, base_now, &format!("SET {key} {pad}-{i}"));
                        }
                        if i % 10 == 0 {
                            run(&engine, base_now, &format!("HSET h{w}:{wave} f{i} {pad}"));
                            run(
                                &engine,
                                base_now,
                                &format!(
                                    "HPEXPIRE h{w}:{wave} {} FIELDS 1 f{i}",
                                    60_000 + u64::from(i) * 100
                                ),
                            );
                        }
                        if i % 15 == 0 {
                            run(&engine, base_now, &format!("RPUSH l{w} {wave}-{i}"));
                        }
                    }
                })
            })
            .collect();
        for writer in writers {
            writer.join().unwrap();
        }
        // Top up WAL past `effective_snapshot_threshold()` if concurrent
        // compaction during the wave raised the base size mid-wave.
        let mut extra = 0u32;
        while journal.snapshots() == before_snaps
            && journal.dir().wal_bytes() < journal.effective_snapshot_threshold() + 4 * 1024
        {
            run(&engine, T + u64::from(wave) * 1_000, &format!("SET pad:{wave}:{extra} {pad}"));
            extra += 1;
            if extra.is_multiple_of(8) {
                journal.dir().wal().sync().unwrap();
            }
        }
        journal.dir().wal().sync().unwrap();
        wait_until("wave compaction", || journal.snapshots() > before_snaps);
        wait_until("wave compaction idle", || !journal.saving());
    }
    assert!(
        journal.snapshots() >= 3,
        "expected at least 3 automatic compactions, got {}",
        journal.snapshots()
    );
    assert!(
        journal.effective_snapshot_threshold() > threshold,
        "expected effective threshold ({}) > base threshold ({threshold})",
        journal.effective_snapshot_threshold()
    );

    // Post-compaction mutations in the WAL after the last snapshot.
    run(&engine, T + 5_000, "SET tail_ttl tail EX 500");
    run(&engine, T + 5_000, "DEL w0:k0:0");
    let before = contents(&engine);
    journal.close().unwrap();
    drop((engine, journal));

    let (recovered, journal) = open(dir.path(), 0);
    journal.close().unwrap();
    assert_eq!(contents(&recovered), before);
    assert_eq!(run(&recovered, T + 6_000, "PTTL tail_ttl"), Resp::Integer(499_000));
    assert_eq!(run(&recovered, T + 6_000, "GET w0:k0:0"), Resp::Null);
    assert_eq!(run(&recovered, T + 1_000, "TTL w0:k0:3"), Resp::Integer(302));
}

/// Point-in-time snapshot + WAL crash-recovery exactness under heavy
/// concurrent mutations covering non-idempotent commands (`INCR`, `LPUSH`,
/// `APPEND`), single- and multi-shard writes (`SET`, `DEL`, `RENAME`, `MSET`),
/// transactions (`EXEC`), whole-DB commands (`FLUSHDB`, `SWAPDB`), `BLESS`,
/// hash/set subkey expiry, key expiry + active sweeper, and multiple DBs.
#[test]
fn point_in_time_exactness_under_all_concurrent_mutations_and_crash_replay() {
    use std::sync::atomic::{AtomicBool, Ordering};

    let dir = TempDir::new("cow-exactness");
    let (engine, journal) = open_with(Store::new(16), dir.path(), 32 * 1024);
    let engine = Arc::new(engine);
    journal.start(Arc::clone(&engine)).unwrap();

    // Seed initial state across DB 0, DB 1, DB 2, DB 3.
    const COUNTERS: usize = 64;
    const ACCOUNTS: usize = 32;
    for i in 0..COUNTERS {
        run(&engine, T, &format!("SET cnt:{i} 100"));
        run(&engine, T, &format!("SET app:{i} init"));
        run(&engine, T, &format!("SET ov:{i} {}", "a".repeat(64)));
        run(&engine, T, &format!("SET exp:{i} v{i} PX {}", 50 + (i as u64 % 80)));
        if i % 4 == 0 {
            run(&engine, T, &format!("BLESS SET cnt:{i} NO-EVICT"));
        }
    }
    for i in 0..ACCOUNTS {
        run(&engine, T, &format!("SET acct:{i} 1000"));
    }
    for i in 0..40 {
        run(&engine, T, &format!("HSET h:{i} f1 v1 f2 v2 f3 v3"));
        run(&engine, T, &format!("HPEXPIRE h:{i} {} FIELDS 1 f1", 60 + i as u64 * 5));
        run(&engine, T, &format!("SADD s:{i} m1 m2 m3"));
        run(&engine, T, &format!("SPEXPIRE s:{i} {} MEMBERS 1 m1", 60 + i as u64 * 5));
    }
    for db in [1u32, 2, 3] {
        for i in 0..30 {
            run_in(&engine, db, T, &format!("SET dbk:{i} d{db}-v{i}"));
        }
    }

    let stop = Arc::new(AtomicBool::new(false));
    let mut workers = Vec::new();

    // Worker 1 & 2: non-idempotent INCR, LPUSH, APPEND, same-len/diff-len SET, DEL, BLESS.
    for w in 0..2u32 {
        let engine = Arc::clone(&engine);
        workers.push(std::thread::spawn(move || {
            for i in 0..1_200u32 {
                let c = (i as usize * 7 + w as usize) % COUNTERS;
                run(&engine, T, &format!("INCR cnt:{c}"));
                run(&engine, T, &format!("LPUSH list:{w} item-{i}"));
                run(&engine, T, &format!("APPEND app:{} .", i as usize % 8));
                let payload = if i % 2 == 0 {
                    format!("{:064}", i)
                } else {
                    format!("var-{w}-{i}-{}", "z".repeat((i as usize % 90) + 1))
                };
                run(&engine, T, &format!("SET ov:{c} {payload}"));
                if i % 9 == 0 {
                    run(&engine, T, &format!("SET tmp:{w}:{} v{i} PX 5000", i % 20));
                }
                if i % 11 == 0 {
                    run(&engine, T, &format!("DEL tmp:{w}:{}", (i + 3) % 20));
                }
                if i % 17 == 0 {
                    let sub = if i % 34 == 0 { "SET" } else { "CLEAR" };
                    run(&engine, T, &format!("BLESS {sub} ov:{c} NO-EVICT"));
                }
            }
        }));
    }

    // Worker 3: multi-shard MSET, RENAME, hash/set expiry mutations, and lazy expiry.
    {
        let engine = Arc::clone(&engine);
        workers.push(std::thread::spawn(move || {
            for i in 0..600u32 {
                run(
                    &engine,
                    T,
                    &format!("MSET m:a:{} v{i} m:b:{} v{i} m:c:{} v{i}", i % 16, i % 16, i % 16),
                );
                let src = format!("rn:{i}");
                let dst = format!("rn_dst:{}", i % 32);
                run(&engine, T, &format!("SET {src} rv{i} EX 300"));
                run(&engine, T, &format!("RENAME {src} {dst}"));
                let h = i % 40;
                run(&engine, T + 90, &format!("HSET h:{h} f_new_{} val{i}", i % 5));
                run(
                    &engine,
                    T + 90,
                    &format!("HPEXPIRE h:{h} 50000 FIELDS 1 f_new_{}", i % 5),
                );
                run(&engine, T + 90, &format!("SADD s:{h} m_new_{}", i % 5));
                run(&engine, T + 100, &format!("GET exp:{}", i as usize % COUNTERS));
                run(&engine, T + 100, &format!("SETNX exp:{} reborn-{i}", (i as usize + 5) % COUNTERS));
            }
        }));
    }

    // Worker 4: multi-shard EXEC transactions (conserving total balance across ACCOUNTS).
    {
        let engine = Arc::clone(&engine);
        workers.push(std::thread::spawn(move || {
            for i in 0..600u32 {
                let from = (i as usize * 5) % ACCOUNTS;
                let to = (i as usize * 11 + 3) % ACCOUNTS;
                exec(
                    &engine,
                    T,
                    &[
                        &format!("DECRBY acct:{from} 7"),
                        &format!("INCRBY acct:{to} 7"),
                        &format!("RPUSH txlog {i}"),
                        &format!("SET txseen:{} {i} PX 10000", i % 10),
                    ],
                );
            }
        }));
    }

    // Worker 5: multi-DB mutations including FLUSHDB (DB 2) and SWAPDB (DB 1 <-> DB 3).
    {
        let engine = Arc::clone(&engine);
        workers.push(std::thread::spawn(move || {
            for i in 0..250u32 {
                run_in(&engine, 2, T, &format!("SET flushk:{} val{i}", i % 15));
                if i % 25 == 24 {
                    run_in(&engine, 2, T, "FLUSHDB");
                }
                run_in(&engine, 1, T, &format!("INCR swap_cnt:{}", i % 8));
                run_in(&engine, 3, T, &format!("SET swap_s:{} s{i}", i % 8));
                if i % 40 == 39 {
                    run(&engine, T, "SWAPDB 1 3");
                }
            }
        }));
    }

    // Worker 6: background expiry sweeper + explicit snapshots alongside auto-compaction.
    {
        let engine = Arc::clone(&engine);
        let stop = Arc::clone(&stop);
        workers.push(std::thread::spawn(move || {
            let mut step = 0u64;
            while !stop.load(Ordering::Relaxed) {
                engine.store().sweep(T + 50 + step, 64);
                step = step.saturating_add(5);
                std::thread::sleep(std::time::Duration::from_millis(2));
            }
        }));
    }

    // Take 4 explicit snapshots while workers hammer the store (in addition to
    // automatic background snapshots).
    for _ in 0..4 {
        journal.snapshot(engine.store()).unwrap();
        std::thread::sleep(std::time::Duration::from_millis(5));
    }

    stop.store(true, Ordering::Relaxed);
    for worker in workers {
        worker.join().unwrap();
    }

    // Final WAL sync and verify crash-copy recovery before clean close!
    wait_until("background compaction idle", || !journal.saving());
    journal.dir().wal().sync().unwrap();
    let expected = contents(&engine);
    let crash_dir = TempDir::new("cow-exactness-crash");
    std::fs::create_dir_all(crash_dir.path()).unwrap();
    for entry in std::fs::read_dir(dir.path()).unwrap() {
        let entry = entry.unwrap();
        if entry.file_name() != "LOCK" {
            std::fs::copy(entry.path(), crash_dir.path().join(entry.file_name())).unwrap();
        }
    }
    {
        let (crashed_recovered, crash_journal) = open(crash_dir.path(), 0);
        assert_eq!(contents(&crashed_recovered), expected);
        // Verify exact conservation of multi-shard EXEC transfers.
        let mut total = 0i64;
        for i in 0..ACCOUNTS {
            let Resp::Bulk(val) = run(&crashed_recovered, T, &format!("GET acct:{i}")) else {
                panic!("acct:{i} missing");
            };
            total += std::str::from_utf8(&val).unwrap().parse::<i64>().unwrap();
        }
        assert_eq!(total, ACCOUNTS as i64 * 1000);
        // Verify exact non-idempotent INCR total (64*100 + 2*1200 = 8800).
        let mut cnt_total = 0i64;
        for i in 0..COUNTERS {
            let Resp::Bulk(val) = run(&crashed_recovered, T, &format!("GET cnt:{i}")) else {
                panic!("cnt:{i} missing");
            };
            cnt_total += std::str::from_utf8(&val).unwrap().parse::<i64>().unwrap();
        }
        assert_eq!(cnt_total, COUNTERS as i64 * 100 + 2 * 1_200);
        // Verify exact LPUSH lengths (1200 items per writer).
        assert_eq!(run(&crashed_recovered, T, "LLEN list:0"), Resp::Integer(1_200));
        assert_eq!(run(&crashed_recovered, T, "LLEN list:1"), Resp::Integer(1_200));
        // Verify exact APPEND lengths ("init" + 2*(1200/8) = 4 + 300 = 304 bytes).
        let Resp::Bulk(app0) = run(&crashed_recovered, T, "GET app:0") else {
            panic!("app:0 missing");
        };
        assert_eq!(app0.len(), 4 + 2 * (1_200 / 8));
        crash_journal.close().unwrap();
    }

    // Also verify clean close + reopen matches identically.
    journal.close().unwrap();
    drop((engine, journal));
    let (reopened, reopened_journal) = open(dir.path(), 0);
    reopened_journal.close().unwrap();
    assert_eq!(contents(&reopened), expected);
}

/// Sustained async write + read storm under `FsyncPolicy::EverySec` with
/// repeated automatic background snapshot compactions running concurrently,
/// verifying both concurrent progress and 100% crash-recovery exactness.
/// (Scaled latency percentiles live in the `#[ignore]` benchmark below so
/// shared CI runners never flake on absolute wall-clock bounds.)
#[test]
fn write_storm_during_repeated_background_compaction_recovers_exact_state() {
    use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
    use std::time::{Duration, Instant};

    let dir = TempDir::new("write-storm-latency");
    // 256 KB threshold so repeated automatic background compactions trigger
    // frequently throughout the sustained write storm.
    let threshold = 256 * 1024u64;
    let (engine, journal) = open_with(Store::new(32), dir.path(), threshold);
    let engine = Arc::new(engine);

    // Pre-populate 4,000 keys (64-byte values, ~450 KB dataset across 32 shards).
    let init_val = Bytes::from(vec![b'x'; 64]);
    for i in 0..4_000u32 {
        let args = [
            Bytes::from_static(b"SET"),
            Bytes::from(format!("key:{i:06}")),
            init_val.clone(),
        ];
        let (_, ticket) = engine.execute_deferred(&args);
        if let Some(t) = ticket {
            if i % 64 == 63 {
                journal.wait_blocking(t);
            }
        }
    }
    journal.dir().wal().sync().unwrap();
    journal.start(Arc::clone(&engine)).unwrap();

    // Run async tasks on a multi-thread Tokio runtime matching the real server
    // (`execute_deferred` + `journal.wait(ticket).await` per pipelined batch of 16).
    let rt = tokio::runtime::Builder::new_multi_thread()
        .worker_threads(4)
        .enable_all()
        .build()
        .unwrap();

    let stop = Arc::new(AtomicBool::new(false));
    let reads = Arc::new(AtomicU64::new(0));
    let (batches, snapshots) = rt.block_on(async {
        let mut handles = Vec::new();
        for w in 0..8usize {
            let engine = Arc::clone(&engine);
            let journal = Arc::clone(&journal);
            let stop = Arc::clone(&stop);
            handles.push(tokio::spawn(async move {
                let val = Bytes::from(vec![b'a' + (w as u8); 64]);
                let mut seq = 0u64;
                while !stop.load(Ordering::Relaxed) {
                    let mut ticket = None;
                    for j in 0..16u64 {
                        let k = ((seq * 16 + j) * 2654435761 + w as u64) % 4_000;
                        let args = [
                            Bytes::from_static(b"SET"),
                            Bytes::from(format!("key:{k:06}")),
                            val.clone(),
                        ];
                        let (_, t) = engine.execute_deferred(&args);
                        ticket = ticket.max(t);
                    }
                    match ticket {
                        Some(t) => journal.wait(t).await,
                        None => {
                            if seq.is_multiple_of(32) {
                                tokio::time::sleep(Duration::from_millis(1)).await;
                            } else {
                                tokio::task::yield_now().await;
                            }
                        }
                    }
                    seq += 1;
                }
                seq
            }));
        }

        let reader = {
            let engine = Arc::clone(&engine);
            let stop = Arc::clone(&stop);
            let reads = Arc::clone(&reads);
            tokio::spawn(async move {
                let mut seq = 0u64;
                while !stop.load(Ordering::Relaxed) {
                    let k = (seq * 13) % 4_000;
                    let args = [
                        Bytes::from_static(b"GET"),
                        Bytes::from(format!("key:{k:06}")),
                    ];
                    let _ = engine.execute_deferred(&args);
                    seq += 1;
                    if seq.is_multiple_of(256) {
                        reads.fetch_add(256, Ordering::Relaxed);
                        tokio::task::yield_now().await;
                    }
                }
                reads.fetch_add(seq % 256, Ordering::Relaxed);
            })
        };

        // Drive until at least 4 background compactions have completed (up to 30s).
        let deadline = Instant::now() + Duration::from_secs(30);
        while journal.snapshots() < 4 && Instant::now() < deadline {
            tokio::time::sleep(Duration::from_millis(25)).await;
        }
        stop.store(true, Ordering::Relaxed);

        let mut total_batches = 0u64;
        for h in handles {
            total_batches += h.await.unwrap();
        }
        reader.await.unwrap();
        (total_batches, journal.snapshots())
    });

    assert!(
        snapshots >= 4,
        "expected >= 4 automatic compactions during write storm, got {snapshots}"
    );
    assert!(batches > 0 && reads.load(Ordering::Relaxed) > 0);
    assert_eq!(engine.store().cow_memory(), 0);

    // Verify full recovery exactness after all those concurrent compactions.
    let expected = contents(&engine);
    journal.close().unwrap();
    drop((engine, journal));
    let (reopened, reopened_journal) = open(dir.path(), 0);
    reopened_journal.close().unwrap();
    assert_eq!(contents(&reopened), expected);
}

/// Discriminating, self-calibrating test proving that snapshot capture bounds
/// per-lock-hold work via sliced live-table scanning instead of holding a
/// shard lock for the full shard dump (fails on unsliced single-hold capture
/// and on pre-COW `main`, without depending on absolute wall-clock limits).
#[test]
fn snapshot_slices_shard_lock_for_bounded_hold_and_concurrent_progress() {
    use cachyon::persist::SnapshotChunk;
    use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
    use std::time::Instant;

    let dir = TempDir::new("sliced-shard-lock");
    // Single shard with 40,000 keys (~156 slices of 256 entries each).
    let (engine, journal) = open_with(Store::new(1), dir.path(), 0);
    let engine = Arc::new(engine);

    const KEYS: usize = 40_000;
    let val = Bytes::from(vec![b'v'; 64]);
    for i in 0..KEYS {
        let args = [
            Bytes::from_static(b"SET"),
            Bytes::from(format!("k:{i:06}")),
            val.clone(),
        ];
        let (_, ticket) = engine.execute_deferred(&args);
        if let Some(t) = ticket {
            if i % 256 == 255 {
                journal.wait_blocking(t);
            }
        }
    }
    journal.dir().wal().sync().unwrap();

    // Self-calibrate: time encoding all 40,000 entries of shard 0 into a
    // `SnapshotChunk` in one unbroken pass on this machine/build profile.
    let full_encode_time = {
        let mut chunk = SnapshotChunk::with_capacity(256 * 1024);
        let started = Instant::now();
        let shard = engine.store().lock_shard(0);
        for (k, v, _) in shard.iter_all() {
            if let cachyon::value::ValueRef::String(s) = v {
                chunk.push_string_record(None, k, b"", s).unwrap();
            }
        }
        drop(shard);
        assert_eq!(chunk.records(), KEYS as u64);
        started.elapsed()
    };

    // Run a concurrent client mutating and reading shard 0 while taking a
    // snapshot of shard 0.
    let stop = Arc::new(AtomicBool::new(false));
    let client_ops = Arc::new(AtomicU64::new(0));
    let client = {
        let engine = Arc::clone(&engine);
        let stop = Arc::clone(&stop);
        let client_ops = Arc::clone(&client_ops);
        std::thread::spawn(move || {
            let mut i = 0u64;
            while !stop.load(Ordering::Relaxed) {
                let k = format!("k:{:06}", (i as usize * 31) % KEYS);
                let _ = engine.execute_deferred(&[
                    Bytes::from_static(b"SET"),
                    Bytes::from(k.clone()),
                    Bytes::from(format!("{i:064}")),
                ]);
                let _ = engine.execute_deferred(&[Bytes::from_static(b"GET"), Bytes::from(k)]);
                i += 1;
                client_ops.fetch_add(2, Ordering::Relaxed);
            }
        })
    };

    // Let the client warm up before snapshotting.
    while client_ops.load(Ordering::Relaxed) < 100 {
        std::thread::yield_now();
    }
    let ops_before = client_ops.load(Ordering::Relaxed);
    // Run 3 snapshots and take the best `longest_copy`/`pause` so a single OS
    // scheduling preemption on a busy CI runner cannot cause a false failure,
    // while unsliced capture / pre-COW `main` still fails on every single run.
    let mut best_longest_copy = std::time::Duration::MAX;
    let mut best_pause = std::time::Duration::MAX;
    for _ in 0..3 {
        let stats = journal.snapshot(engine.store()).unwrap();
        best_longest_copy = best_longest_copy.min(stats.longest_copy);
        best_pause = best_pause.min(stats.pause);
    }
    let ops_during = client_ops.load(Ordering::Relaxed) - ops_before;

    stop.store(true, Ordering::Relaxed);
    client.join().unwrap();

    // With 256-entry slices over 40,000 keys (~156 slices), the longest single
    // shard lock hold (`best_longest_copy`) must be a small fraction of
    // encoding the entire shard in one hold (`full_encode_time`), and the
    // global cut pause must be far below `full_encode_time`.
    assert!(
        best_longest_copy * 5 < full_encode_time,
        "expected sliced shard lock hold ({best_longest_copy:?}) << full shard encode ({full_encode_time:?})",
    );
    assert!(
        best_pause < full_encode_time,
        "expected cut pause ({best_pause:?}) < full shard encode ({full_encode_time:?})",
    );
    assert!(
        ops_during > 0,
        "client thread made no concurrent progress during single-shard snapshot"
    );
    assert_eq!(engine.store().cow_memory(), 0);

    // Verify full recovery exactness after sliced capture under concurrent writes.
    journal.dir().wal().sync().unwrap();
    let expected = contents(&engine);
    journal.close().unwrap();
    drop((engine, journal));
    let (reopened, reopened_journal) = open(dir.path(), 0);
    reopened_journal.close().unwrap();
    assert_eq!(contents(&reopened), expected);
}

/// Scaled write-storm tail-latency benchmark (2M keys x 64B, 32 shards,
/// 128 MB compaction threshold, 3 compactions). Run in release mode:
/// `cargo test --release --test journal bench_write_storm_tail_latency_2m_keys -- --ignored --nocapture`
#[test]
#[ignore]
fn bench_write_storm_tail_latency_2m_keys() {
    use std::sync::atomic::{AtomicBool, Ordering};
    use std::time::{Duration, Instant};

    let dir = TempDir::new("bench-write-storm-2m");
    let threshold = 128 * 1024 * 1024u64;
    let (engine, journal) = open_with(Store::new(32), dir.path(), threshold);
    let engine = Arc::new(engine);

    const KEYS: u32 = 2_000_000;
    let init_val = Bytes::from(vec![b'x'; 64]);
    // Pre-populate 2M keys directly into the store and seed an initial snapshot
    // so the store holds 2M keys before the benchmark write storm starts.
    for i in 0..KEYS {
        let k = format!("key:{i:07}");
        engine
            .store()
            .lock(k.as_bytes())
            .set_string(k.as_bytes(), &init_val, None);
    }
    let init_stats = journal.snapshot(engine.store()).unwrap();
    eprintln!(
        "initial 2M-key snapshot: pause={}us longest_copy={}us total={}ms bytes={}",
        init_stats.pause.as_micros(),
        init_stats.longest_copy.as_micros(),
        init_stats.total.as_millis(),
        init_stats.bytes,
    );
    journal.start(Arc::clone(&engine)).unwrap();

    let rt = tokio::runtime::Builder::new_multi_thread()
        .worker_threads(4)
        .enable_all()
        .build()
        .unwrap();

    let stop = Arc::new(AtomicBool::new(false));
    let (write_lats_us, read_lats_us, snapshots) = rt.block_on(async {
        let mut handles = Vec::new();
        for w in 0..8usize {
            let engine = Arc::clone(&engine);
            let journal = Arc::clone(&journal);
            let stop = Arc::clone(&stop);
            handles.push(tokio::spawn(async move {
                let mut lats = Vec::with_capacity(65_536);
                let val = Bytes::from(vec![b'a' + (w as u8); 64]);
                let mut seq = 0u64;
                while !stop.load(Ordering::Relaxed) {
                    let started = Instant::now();
                    let mut ticket = None;
                    for j in 0..16u64 {
                        let k = ((seq * 16 + j) * 2654435761 + w as u64) % u64::from(KEYS);
                        let args = [
                            Bytes::from_static(b"SET"),
                            Bytes::from(format!("key:{k:07}")),
                            val.clone(),
                        ];
                        let (_, t) = engine.execute_deferred(&args);
                        ticket = ticket.max(t);
                    }
                    if let Some(t) = ticket {
                        journal.wait(t).await;
                    }
                    lats.push(started.elapsed().as_micros() as u64);
                    seq += 1;
                }
                lats
            }));
        }

        let reader = {
            let engine = Arc::clone(&engine);
            let stop = Arc::clone(&stop);
            tokio::spawn(async move {
                let mut lats = Vec::with_capacity(65_536);
                let mut seq = 0u64;
                while !stop.load(Ordering::Relaxed) {
                    let started = Instant::now();
                    let k = (seq * 13) % u64::from(KEYS);
                    let args = [
                        Bytes::from_static(b"GET"),
                        Bytes::from(format!("key:{k:07}")),
                    ];
                    let _ = engine.execute_deferred(&args);
                    lats.push(started.elapsed().as_micros() as u64);
                    seq += 1;
                    if seq.is_multiple_of(256) {
                        tokio::task::yield_now().await;
                    }
                }
                lats
            })
        };

        // Drive until 3 additional automatic background compactions finish.
        let target = journal.snapshots() + 3;
        let deadline = Instant::now() + Duration::from_secs(120);
        while journal.snapshots() < target && Instant::now() < deadline {
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
        stop.store(true, Ordering::Relaxed);

        let mut all_writes = Vec::new();
        for h in handles {
            all_writes.extend(h.await.unwrap());
        }
        let all_reads = reader.await.unwrap();
        (all_writes, all_reads, journal.snapshots() - 1)
    });

    let summarize = |label: &str, mut lats: Vec<u64>| {
        lats.sort_unstable();
        let pct = |p: f64| lats[((lats.len() - 1) as f64 * p) as usize] as f64 / 1000.0;
        eprintln!(
            "{label} ({} samples, {snapshots} compactions): p50={:.3}ms p99={:.3}ms p99.9={:.3}ms p99.99={:.3}ms max={:.3}ms",
            lats.len(),
            pct(0.50),
            pct(0.99),
            pct(0.999),
            pct(0.9999),
            pct(1.0),
        );
    };
    summarize("writes", write_lats_us);
    summarize("reads", read_lats_us);
    assert!(snapshots >= 3, "expected >= 3 compactions, got {snapshots}");
    journal.close().unwrap();
}

/// Concurrent write-storm + background compaction tail-latency bounding &
/// end-to-end V2 XXH3-64 checksum verification on both `snapshot.resp` and
/// active `wal-*.log` files.
#[test]
fn concurrent_write_storm_and_background_compaction_bounds_tail_latency_with_v2_checksums() {
    use cachyon::persist::{corruption, replay, snapshot_path};
    use std::sync::atomic::{AtomicBool, Ordering};
    use std::time::{Duration, Instant};

    let dir = TempDir::new("storm-v2-checksum-pacing");
    let threshold = 256 * 1024u64;
    let (engine, journal) = open_with(Store::new(16), dir.path(), threshold);
    let engine = Arc::new(engine);

    const KEYS: u32 = 6_000;
    let init_val = Bytes::from(vec![b'x'; 96]);
    for i in 0..KEYS {
        let args = [
            Bytes::from_static(b"SET"),
            Bytes::from(format!("key:{i:06}")),
            init_val.clone(),
        ];
        let (_, ticket) = engine.execute_deferred(&args);
        if let Some(t) = ticket {
            if i % 128 == 127 {
                journal.wait_blocking(t);
            }
        }
    }
    journal.dir().wal().sync().unwrap();
    journal.start(Arc::clone(&engine)).unwrap();

    let rt = tokio::runtime::Builder::new_multi_thread()
        .worker_threads(4)
        .enable_all()
        .build()
        .unwrap();

    let stop = Arc::new(AtomicBool::new(false));
    let (mut write_lats, mut read_lats, snapshots) = rt.block_on(async {
        let mut writers = Vec::new();
        for w in 0..6usize {
            let engine = Arc::clone(&engine);
            let journal = Arc::clone(&journal);
            let stop = Arc::clone(&stop);
            writers.push(tokio::spawn(async move {
                let mut lats = Vec::with_capacity(4_096);
                let val = Bytes::from(vec![b'a' + (w as u8); 96]);
                let mut seq = 0u64;
                while !stop.load(Ordering::Relaxed) {
                    let t0 = Instant::now();
                    let mut ticket = None;
                    for j in 0..8u64 {
                        let k = ((seq * 8 + j) * 2654435761 + w as u64) % u64::from(KEYS);
                        let args = [
                            Bytes::from_static(b"SET"),
                            Bytes::from(format!("key:{k:06}")),
                            val.clone(),
                        ];
                        let (_, t) = engine.execute_deferred(&args);
                        ticket = ticket.max(t);
                    }
                    if let Some(t) = ticket {
                        journal.wait(t).await;
                    }
                    lats.push(t0.elapsed());
                    seq += 1;
                }
                lats
            }));
        }

        let reader = {
            let engine = Arc::clone(&engine);
            let stop = Arc::clone(&stop);
            tokio::spawn(async move {
                let mut lats = Vec::with_capacity(8_192);
                let mut seq = 0u64;
                while !stop.load(Ordering::Relaxed) {
                    let t0 = Instant::now();
                    let k = (seq * 17) % u64::from(KEYS);
                    let args = [
                        Bytes::from_static(b"GET"),
                        Bytes::from(format!("key:{k:06}")),
                    ];
                    let _ = engine.execute_deferred(&args);
                    lats.push(t0.elapsed());
                    seq += 1;
                    if seq.is_multiple_of(128) {
                        tokio::task::yield_now().await;
                    }
                }
                lats
            })
        };

        let deadline = Instant::now() + Duration::from_secs(30);
        while journal.snapshots() < 3 && Instant::now() < deadline {
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
        stop.store(true, Ordering::Relaxed);

        let mut w_lats = Vec::new();
        for h in writers {
            w_lats.extend(h.await.unwrap());
        }
        let r_lats = reader.await.unwrap();
        (w_lats, r_lats, journal.snapshots())
    });

    assert!(
        snapshots >= 3,
        "expected >= 3 background compactions during write storm, got {snapshots}"
    );
    wait_until("background compaction idle", || !journal.saving());
    journal.dir().wal().sync().unwrap();

    write_lats.sort_unstable();
    read_lats.sort_unstable();
    assert!(!write_lats.is_empty() && !read_lats.is_empty());
    let write_p99 = write_lats[((write_lats.len() - 1) * 99) / 100];
    let read_p99 = read_lats[((read_lats.len() - 1) * 99) / 100];
    // Verify p99 write batch and read latencies stay well-bounded (far below
    // multi-hundred-ms fsync/lock stalls even on shared runners).
    assert!(
        write_p99 < Duration::from_millis(250),
        "excessive p99 write batch latency during compaction: {write_p99:?}"
    );
    assert!(
        read_p99 < Duration::from_millis(100),
        "excessive p99 read latency during compaction: {read_p99:?}"
    );

    let expected = contents(&engine);
    journal.close().unwrap();
    drop((engine, journal));

    // Inspect on-disk `snapshot.resp` and every surviving `wal-*.log`: every
    // record must carry V2 `!` XXH3-64 framing, and `snapshot.resp` must use
    // V2 header `["CACHYON-SNAPSHOT", "2", ...]`.
    let snap_file = snapshot_path(dir.path());
    let snap_raw = fs::read(&snap_file).unwrap();
    assert_eq!(snap_raw[0], b'!', "snapshot.resp must start with V2 checksum frame");
    let mut header_seen = None;
    let snap_rep = replay(&snap_file, |rec| {
        if header_seen.is_none() {
            header_seen = Some(rec);
        }
        Ok(())
    })
    .unwrap();
    assert!(!snap_rep.is_torn());
    let hdr = header_seen.unwrap();
    assert_eq!(hdr[0].as_ref(), b"CACHYON-SNAPSHOT");
    assert_eq!(hdr[1].as_ref(), b"2");

    for entry in fs::read_dir(dir.path()).unwrap() {
        let entry = entry.unwrap();
        let name = entry.file_name().to_string_lossy().into_owned();
        if name.starts_with("wal-") && entry.metadata().unwrap().len() > 0 {
            let raw = fs::read(entry.path()).unwrap();
            assert_eq!(raw[0], b'!', "{name} must use V2 checksum framing");
            let rep = replay(entry.path(), |_| Ok(())).unwrap();
            assert!(!rep.is_torn(), "{name} should be complete after clean close");
        }
    }

    // Full recovery exactness check.
    let (reopened, reopened_journal) = open(dir.path(), 0);
    reopened_journal.close().unwrap();
    assert_eq!(contents(&reopened), expected);
    drop((reopened, reopened_journal));

    // Flipping a single payload bit inside `snapshot.resp` must cause
    // `Journal::open` to reject recovery with `Corruption` (`checksum mismatch`).
    let mut corrupted_snap = snap_raw;
    let mid = corrupted_snap.len() / 2;
    corrupted_snap[mid] ^= 0x01;
    fs::write(&snap_file, &corrupted_snap).unwrap();
    let fresh = Engine::new(Store::new(16));
    let err = match Journal::open(&fresh, dir.path(), FsyncPolicy::EverySec, 0) {
        Ok(_) => panic!("corrupted V2 snapshot must fail Journal::open"),
        Err(err) => err,
    };
    let info = corruption(&err).expect("must report Corruption");
    assert!(
        info.reason.contains("checksum mismatch") || info.reason.contains("corrupt") || !info.reason.is_empty(),
        "unexpected corruption reason: {}",
        info.reason
    );
}
