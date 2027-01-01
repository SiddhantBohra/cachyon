//! `MEMORY USAGE|STATS|DOCTOR|MALLOC-STATS|PURGE|HELP`.
//!
//! Redis answers these from its allocator, which tells it the size of
//! every allocation. Cachyon uses the allocator of the system's C library
//! and asks it nothing, so what it reports is an estimate made from the
//! data itself ([`usage`]): the bytes of a key and its value, plus what
//! Cachyon's own structures are known to add for each element. The numbers
//! are therefore not Redis's (whose encodings differ anyway), but they are
//! Cachyon's own, they grow with the data, and they are what `MEMORY
//! STATS` adds up.
//!
//! What cannot be estimated is said so: `MEMORY MALLOC-STATS` answers as a
//! Redis built without jemalloc does, and `MEMORY DOCTOR`, which in Redis
//! looks for fragmentation and oversized buffers in the allocator's
//! figures, says that it has none to look at.

use crate::engine::{c_str, error_from_bytes, parse_i64, wrong_arity, Engine, Reply, NOT_INTEGER, SYNTAX};
use crate::resp::Resp;
use crate::store::Store;
use crate::stream::StreamId;
use crate::value::ValueRef;
use bytes::Bytes;

const HELP: &[&str] = &[
    "MEMORY <subcommand> [<arg> [value] [opt] ...]. Subcommands are:",
    "DOCTOR",
    "    Return memory problems reports.",
    "MALLOC-STATS",
    "    Return internal statistics report from the memory allocator.",
    "PURGE",
    "    Attempt to purge dirty pages for reclamation by the allocator.",
    "STATS",
    "    Return information about the memory usage of the server.",
    "USAGE <key> [SAMPLES <count>]",
    "    Return memory in bytes used by <key> and its value. Nested values are",
    "    sampled up to <count> times (default: 5, 0 means sample all).",
    "HELP",
    "    Print this help.",
];

/// How many elements of a collection `MEMORY USAGE` measures unless
/// `SAMPLES` says otherwise.
const DEFAULT_SAMPLES: usize = 5;

/// Below this much data, Redis's `MEMORY DOCTOR` says the instance is too
/// empty to be examined.
const TOO_SMALL_TO_EXAMINE: u64 = 5 * 1024 * 1024;

/// What a key costs besides its bytes and its value: its place in the
/// shard's table and the header of its block.
const KEY_OVERHEAD: u64 = 24;
/// What an expiry adds to a key: the time in its block, and its entry in
/// the shard's index of expiries.
const EXPIRY_OVERHEAD: u64 = 24;
/// What a `Bytes` is besides the bytes it holds: the handle, and the
/// header of the allocation behind it.
const BYTES_OVERHEAD: u64 = 48;
/// What a hash table keeps for each entry besides the entry itself.
const TABLE_SLOT: u64 = 9;

pub(crate) fn memory(engine: &Engine, store: &Store, args: &[Bytes], now: u64) -> Reply {
    let [subcommand, rest @ ..] = args else {
        return Err(wrong_arity("memory"));
    };
    let no_arguments = |name: &str| if rest.is_empty() { Ok(()) } else { Err(wrong_arity(name)) };
    match subcommand.to_ascii_uppercase().as_slice() {
        b"USAGE" => {
            let [key, options @ ..] = rest else {
                return Err(wrong_arity("memory|usage"));
            };
            let samples = match options {
                [] => DEFAULT_SAMPLES,
                [option, count] if option.eq_ignore_ascii_case(b"SAMPLES") => {
                    let count = parse_i64(count).ok_or_else(|| Resp::error(NOT_INTEGER))?;
                    usize::try_from(count).map_err(|_| Resp::error(SYNTAX))?
                }
                _ => return Err(Resp::error(SYNTAX)),
            };
            let mut shard = store.lock(key);
            // (Not a read of the key, to Redis or to Cachyon: it counts as
            // neither a hit nor a miss.)
            let Some(expiry) = shard.expiry(key, now) else {
                return Ok(Resp::Null);
            };
            let value = shard.get(key, now).expect("found above, under the same lock");
            Ok(Resp::Integer(usage(key, value, expiry.is_some(), samples) as i64))
        }
        b"STATS" => {
            no_arguments("memory|stats")?;
            let (keys, bytes) = dataset(engine, now);
            Ok(Resp::Map(vec![
                Resp::bulk("keys.count"),
                Resp::Integer(keys as i64),
                Resp::bulk("keys.bytes-per-key"),
                Resp::Integer(bytes.checked_div(keys).unwrap_or(0) as i64),
                Resp::bulk("dataset.bytes"),
                Resp::Integer(bytes as i64),
            ]))
        }
        b"DOCTOR" => {
            no_arguments("memory|doctor")?;
            let (_, bytes) = dataset(engine, now);
            Ok(Resp::Verbatim(Bytes::from_static(if bytes < TOO_SMALL_TO_EXAMINE {
                EMPTY_INSTANCE.as_bytes()
            } else {
                NOTHING_TO_EXAMINE.as_bytes()
            })))
        }
        b"MALLOC-STATS" => {
            no_arguments("memory|malloc-stats")?;
            Ok(Resp::Verbatim(Bytes::from_static(b"Stats not supported for the current allocator")))
        }
        b"PURGE" => {
            // The system's allocator has nothing to be asked to give
            // back; Redis built on it answers the same.
            no_arguments("memory|purge")?;
            Ok(Resp::ok())
        }
        b"HELP" => {
            no_arguments("memory|help")?;
            Ok(Resp::Array(HELP.iter().map(|line| Resp::simple(line)).collect()))
        }
        _ => {
            let name = c_str(subcommand);
            let name = &name[..name.len().min(128)];
            Err(error_from_bytes(&[b"ERR unknown subcommand '", name, b"'. Try MEMORY HELP."].concat()))
        }
    }
}

/// What Redis's doctor says of an instance with next to nothing in it,
/// which is as true here.
const EMPTY_INSTANCE: &str = "Hi Sam, this instance is empty or is using very little memory, my issues detector \
    can't be used in these conditions. Please, leave for your mission on Earth and fill it with some data. The \
    new Sam and I will be back to our programming as soon as I finished rebooting.\n";

/// What Cachyon's says of any other.
const NOTHING_TO_EXAMINE: &str = "Hi Sam, I cannot examine this instance: Cachyon keeps no statistics of its \
    allocator, so I have no fragmentation, no peak and no buffers to look at. MEMORY STATS estimates what the \
    data itself takes.\n";

/// The live keys of every database and the bytes [`usage`] estimates for
/// them, each collection measured by its first [`DEFAULT_SAMPLES`]
/// elements.
fn dataset(engine: &Engine, now: u64) -> (u64, u64) {
    let mut keys = 0;
    let mut bytes = 0;
    for db in 0..crate::store::DATABASES as u32 {
        engine.database(db).keys(now, |key, value| {
            keys += 1;
            // Whether a key has an expiry is not shown to this walk; the
            // few bytes one adds are left out.
            bytes += usage(key, value, false, DEFAULT_SAMPLES);
            false
        });
    }
    (keys, bytes)
}

/// An estimate of the bytes `key` and its `value` take in memory. The
/// first `samples` elements of a collection are measured and the rest
/// taken to be like them (0 measures them all), as in Redis.
pub(crate) fn usage(key: &[u8], value: ValueRef<'_>, expiring: bool, samples: usize) -> u64 {
    let limit = if samples == 0 { usize::MAX } else { samples };
    // The whole of a collection of `len` elements, from the bytes of the
    // first few.
    let scaled = |len: usize, sampled: &mut dyn Iterator<Item = u64>| -> u64 {
        let (mut seen, mut bytes) = (0u64, 0u64);
        for element in sampled.take(limit) {
            seen += 1;
            bytes += element;
        }
        if seen == 0 {
            0
        } else {
            (u128::from(bytes) * len as u128 / u128::from(seen)) as u64
        }
    };
    let of = |bytes: &[u8]| BYTES_OVERHEAD + bytes.len() as u64;
    let body = match value {
        // A string is held in its key's own block.
        ValueRef::String(string) => string.len() as u64,
        ValueRef::List(list) => 32 + scaled(list.len(), &mut list.iter().map(|element| of(element))),
        ValueRef::Hash(hash) => {
            if let Some(buf_len) = hash.small_buf_len() {
                // Boxed Value (40 B) + contiguous flat buffer.
                40 + buf_len as u64
            } else {
                let fields = scaled(
                    hash.len(),
                    &mut hash
                        .iter()
                        .map(|(field, value)| of(&field) + of(&value) + TABLE_SLOT),
                );
                // Boxed Value (40 B) + boxed TableHash (56 B) + entries + expiry indexes.
                40 + 56 + fields + hash.expiring_len() as u64 * (2 * 40 + TABLE_SLOT)
            }
        }
        ValueRef::Set(set) => {
            if set.is_intset() {
                // Boxed Value (40 B) + sorted Vec<i64> (8 B per integer).
                40 + set.len() as u64 * 8
            } else if let Some(buf_len) = set.small_buf_len() {
                // Boxed Value (40 B) + contiguous flat buffer.
                40 + buf_len as u64
            } else {
                // Boxed Value (40 B) + boxed TableSet (80 B) + member vec and
                // table of positions.
                let members = scaled(
                    set.len(),
                    &mut set
                        .iter()
                        .map(|member| of(&member) + 2 * 32 + 8 + TABLE_SLOT),
                );
                40 + 80 + members + set.expiring_len() as u64 * (2 * 40 + TABLE_SLOT)
            }
        }
        // A member is held once, and named with its score in the table of
        // scores and in a node of the ordered tree.
        ValueRef::ZSet(zset) => {
            72 + scaled(zset.len(), &mut zset.iter().map(|(member, _)| of(member) + 32 + 8 + TABLE_SLOT + 48))
        }
        ValueRef::Stream(stream) => {
            let entries = scaled(
                usize::try_from(stream.len()).unwrap_or(usize::MAX),
                &mut stream.iter_from(StreamId::MIN).map(|entry| {
                    let mut bytes = 24;
                    entry.for_each(|field, value| bytes += 8 + field.len() as u64 + value.len() as u64);
                    bytes
                }),
            );
            let groups: u64 = stream
                .groups
                .iter()
                .map(|(name, group)| 128 + of(name) + group.pending().len() as u64 * 96)
                .sum();
            192 + entries + groups
        }
        ValueRef::Array(array) => {
            let count = usize::try_from(array.count()).unwrap_or(usize::MAX);
            64 + scaled(
                count,
                &mut array.iter().map(|(_, item)| match item {
                    crate::array::Item::Text(text) => 16 + of(text),
                    _ => 16,
                }),
            )
        }
        ValueRef::VectorSet(set) => {
            let dim = u64::from(set.dim());
            let vec_bytes = match set.quant() {
                crate::vector::Quant::F32 => dim * 4,
                crate::vector::Quant::Q8 => dim + 8,
                crate::vector::Quant::Bin => dim.div_ceil(8),
            };
            let per_node = 96 + u64::from(set.m()) * 8 + vec_bytes;
            128 + set.len() as u64 * per_node
        }
        ValueRef::Json(doc) => doc.memory_usage() as u64,
    };
    KEY_OVERHEAD + key.len() as u64 + if expiring { EXPIRY_OVERHEAD } else { 0 } + body
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::commands::testutil::{engine, run};

    fn error(reply: Resp) -> String {
        match reply {
            Resp::Error(message) => String::from_utf8_lossy(&message).into_owned(),
            other => panic!("not an error: {other:?}"),
        }
    }

    fn bytes(e: &Engine, line: &str) -> i64 {
        match run(e, line) {
            Resp::Integer(bytes) => bytes,
            other => panic!("{line}: {other:?}"),
        }
    }

    #[test]
    fn usage_reads_its_arguments_as_redis_does() {
        let e = engine();
        run(&e, "SET k v");
        assert_eq!(run(&e, "MEMORY USAGE nokey"), Resp::Null);
        assert!(bytes(&e, "MEMORY USAGE k") > 0);
        assert_eq!(bytes(&e, "memory usage k samples 0"), bytes(&e, "MEMORY USAGE k"));
        for (line, refusal) in [
            ("MEMORY", "ERR wrong number of arguments for 'memory' command"),
            ("MEMORY USAGE", "ERR wrong number of arguments for 'memory|usage' command"),
            ("MEMORY USAGE k SAMPLES", "ERR syntax error"),
            ("MEMORY USAGE k SAMPLES x", "ERR value is not an integer or out of range"),
            ("MEMORY USAGE nokey SAMPLES x", "ERR value is not an integer or out of range"),
            ("MEMORY USAGE k SAMPLES -1", "ERR syntax error"),
            ("MEMORY USAGE k SAMPLES 5 x", "ERR syntax error"),
            ("MEMORY USAGE k FOO 5", "ERR syntax error"),
            ("MEMORY USAGE k k2", "ERR syntax error"),
            ("MEMORY STATS x", "ERR wrong number of arguments for 'memory|stats' command"),
            ("MEMORY DOCTOR x", "ERR wrong number of arguments for 'memory|doctor' command"),
            ("MEMORY PURGE x", "ERR wrong number of arguments for 'memory|purge' command"),
            ("MEMORY MALLOC-STATS x", "ERR wrong number of arguments for 'memory|malloc-stats' command"),
            ("MEMORY HELP x", "ERR wrong number of arguments for 'memory|help' command"),
            ("MEMORY NOPE", "ERR unknown subcommand 'NOPE'. Try MEMORY HELP."),
        ] {
            assert_eq!(error(run(&e, line)), refusal, "{line}");
        }
    }

    #[test]
    fn usage_grows_with_the_data() {
        let e = engine();
        run(&e, "SET small v");
        run(&e, &format!("SET large {}", "v".repeat(1000)));
        assert_eq!(bytes(&e, "MEMORY USAGE large") - bytes(&e, "MEMORY USAGE small"), 999);
        // A longer name and an expiry cost what they are.
        run(&e, "SET small-with-a-longer-name v");
        assert_eq!(bytes(&e, "MEMORY USAGE small-with-a-longer-name") - bytes(&e, "MEMORY USAGE small"), 19);
        run(&e, "SET timed v EX 100");
        assert_eq!(bytes(&e, "MEMORY USAGE timed") - bytes(&e, "MEMORY USAGE small"), EXPIRY_OVERHEAD as i64);
        // Every type has a size, and more elements take more.
        for (one, more, key) in [
            ("RPUSH l a", "RPUSH l b c d", "l"),
            ("HSET h f v", "HSET h g w i x", "h"),
            ("SADD s a", "SADD s b c d", "s"),
            ("ZADD z 1 a", "ZADD z 2 b 3 c", "z"),
            ("XADD x 1-1 f v", "XADD x 2-1 f v", "x"),
        ] {
            run(&e, one);
            let before = bytes(&e, &format!("MEMORY USAGE {key}"));
            assert!(before > key.len() as i64, "{key}");
            run(&e, more);
            assert!(bytes(&e, &format!("MEMORY USAGE {key}")) > before, "{key}");
        }
    }

    #[test]
    fn samples_stand_for_the_rest() {
        let e = engine();
        // Ten elements of one byte, then ten of a hundred.
        for i in 0..10 {
            run(&e, &format!("RPUSH l {i}"));
        }
        for i in 0..10 {
            run(&e, &format!("RPUSH l {}{i}", "x".repeat(99)));
        }
        let all = bytes(&e, "MEMORY USAGE l SAMPLES 0");
        let few = bytes(&e, "MEMORY USAGE l SAMPLES 5");
        assert_eq!(bytes(&e, "MEMORY USAGE l"), few, "five is the default");
        assert_eq!(bytes(&e, "MEMORY USAGE l SAMPLES 20"), all);
        assert_eq!(bytes(&e, "MEMORY USAGE l SAMPLES 1000"), all);
        // The first five are all short, so the sample undershoots by the
        // long ones: 10 * 99 bytes.
        assert_eq!(all - few, 990);
    }

    #[test]
    fn usage_is_not_a_read_of_the_key() {
        let e = engine();
        run(&e, "SET k v");
        run(&e, "MEMORY USAGE k");
        run(&e, "MEMORY USAGE nokey");
        assert_eq!(e.store().tally(), crate::store::Tally::default());
    }

    #[test]
    fn stats_add_up_the_keys_of_every_database() {
        let e = engine();
        let stats = |e: &Engine| match run(e, "MEMORY STATS") {
            Resp::Array(fields) => fields,
            other => panic!("{other:?}"),
        };
        assert_eq!(
            stats(&e),
            vec![
                Resp::bulk("keys.count"),
                Resp::Integer(0),
                Resp::bulk("keys.bytes-per-key"),
                Resp::Integer(0),
                Resp::bulk("dataset.bytes"),
                Resp::Integer(0),
            ]
        );
        run(&e, "SET a 1");
        run(&e, "RPUSH l a b c");
        let args = [Bytes::from("SET"), Bytes::from("b"), Bytes::from("22")];
        e.execute_in(5, &args, crate::commands::testutil::NOW);
        let total = bytes(&e, "MEMORY USAGE a") + bytes(&e, "MEMORY USAGE l") + bytes(&e, "MEMORY USAGE a") + 1;
        assert_eq!(stats(&e)[1], Resp::Integer(3));
        assert_eq!(stats(&e)[5], Resp::Integer(total));
        assert_eq!(stats(&e)[3], Resp::Integer(total / 3));
    }

    #[test]
    fn the_doctor_and_the_allocator_say_what_they_know() {
        let e = engine();
        let text = |line: &str| match run(&e, line) {
            Resp::Bulk(text) | Resp::Verbatim(text) => String::from_utf8(text.to_vec()).unwrap(),
            other => panic!("{other:?}"),
        };
        assert!(text("MEMORY DOCTOR").starts_with("Hi Sam, this instance is empty or is using very little memory"));
        assert_eq!(text("MEMORY MALLOC-STATS"), "Stats not supported for the current allocator");
        assert_eq!(run(&e, "MEMORY PURGE"), Resp::ok());
        // With enough data the doctor says why it cannot look.
        for i in 0..6 {
            run(&e, &format!("SET big{i} {}", "v".repeat(1024 * 1024)));
        }
        assert!(text("MEMORY DOCTOR").starts_with("Hi Sam, I cannot examine this instance"));
        let Resp::Array(help) = run(&e, "MEMORY HELP") else { panic!() };
        assert_eq!(help.len(), HELP.len());
    }
}
