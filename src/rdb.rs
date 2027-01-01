//! Native Redis `.rdb` file import and export.
//!
//! Reads and writes standard Redis RDB binary container files using the value
//! codecs in [`crate::commands::dump`] (zero duplicated value encoding/decoding
//! logic):
//!
//! * **Loader** ([`load_rdb_bytes`], [`load_rdb_file`]): parses RDB versions
//!   `5..=17` (covering Redis 2.6 through 8.12.2 and Valkey 7–9), handling
//!   `AUX` (`0xFA`), `SELECTDB` (`0xFE`), `RESIZEDB` (`0xFB`), `SLOT_INFO`
//!   (`0xF4`), `EXPIRETIME` (`0xFD`), `EXPIRETIMEMS` (`0xFC`), `IDLE` (`0xF8`),
//!   `FREQ` (`0xF9`), `MODULE_AUX` (`0xF7`), `FUNCTION2` (`0xF5`),
//!   `FUNCTION_PRE_GA` (`0xF6`), and `EOF` (`0xFF`) with 8-byte little-endian
//!   CRC-64/Jones checksum verification. Loading is atomic: any header,
//!   checksum, framing, value, or function error leaves `engine` untouched.
//! * **Writer** ([`save_rdb_bytes`], [`save_rdb_bytes_with_stats`],
//!   [`save_rdb_file`]): writes a Redis 8.12.2-compatible `REDIS0017` RDB file
//!   with `AUX` metadata, `FUNCTION2` Lua libraries, `SELECTDB`/`RESIZEDB`,
//!   `EXPIRETIMEMS` for expiring keys, all Redis-compatible types (String,
//!   List, Hash w/ & w/o field expiry, Set w/ & w/o member expiry, ZSet,
//!   Stream, VectorSet, JSON; Cachyon-only `Array` keys are skipped with a
//!   warning), `EOF`, and trailing 8-byte LE CRC-64/Jones checksum. File writes
//!   are atomic via temp file + `fsync` + `rename`.

use crate::commands::dump::{self, Reader};
use crate::engine::Engine;
use crate::resp::Resp;
use crate::store::DATABASES;
use crate::value::{Value, ValueRef};
use bytes::Bytes;
use std::fmt;
use std::fs::{File, OpenOptions};
use std::io::{self, Write};
use std::path::Path;
use std::sync::atomic::{AtomicU64, Ordering};

/// Lowest RDB container version accepted by the loader (CRC-64 was added in v5).
pub const MIN_RDB_VERSION: u16 = 5;
/// Highest RDB container version accepted by the loader (Redis 8.12.2 = v17).
pub const MAX_RDB_VERSION: u16 = dump::RDB_VERSION;
/// RDB container version written by [`save_rdb_bytes`] / [`save_rdb_file`].
pub const WRITE_RDB_VERSION: u16 = dump::RDB_VERSION;

const MAGIC: &[u8; 5] = b"REDIS";
const HEADER_LEN: usize = 9;
const CRC_LEN: usize = 8;

const OPCODE_SLOT_INFO: u8 = 0xF4;
const OPCODE_FUNCTION2: u8 = 0xF5;
const OPCODE_FUNCTION_PRE_GA: u8 = 0xF6;
const OPCODE_MODULE_AUX: u8 = 0xF7;
const OPCODE_IDLE: u8 = 0xF8;
const OPCODE_FREQ: u8 = 0xF9;
const OPCODE_AUX: u8 = 0xFA;
const OPCODE_RESIZEDB: u8 = 0xFB;
const OPCODE_EXPIRETIMEMS: u8 = 0xFC;
const OPCODE_EXPIRETIME: u8 = 0xFD;
const OPCODE_SELECTDB: u8 = 0xFE;
const OPCODE_EOF: u8 = 0xFF;

const MODULE_OPCODE_EOF: u64 = 0;
const MODULE_OPCODE_SINT: u64 = 1;
const MODULE_OPCODE_UINT: u64 = 2;
const MODULE_OPCODE_FLOAT: u64 = 3;
const MODULE_OPCODE_DOUBLE: u64 = 4;
const MODULE_OPCODE_STRING: u64 = 5;

static TMP_SEQ: AtomicU64 = AtomicU64::new(0);

/// Summary returned by [`load_rdb_bytes`] and [`load_rdb_file`].
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct RdbLoadStats {
    pub rdb_version: u16,
    pub keys_loaded: u64,
    pub expired_skipped: u64,
    pub functions_loaded: u64,
    pub databases: u32,
}

/// Summary returned by [`save_rdb_bytes_with_stats`] and [`save_rdb_file`].
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct RdbSaveStats {
    pub rdb_version: u16,
    pub keys_saved: u64,
    pub skipped_unsupported: u64,
    pub functions_saved: u64,
    pub databases: u32,
    pub bytes: u64,
}

/// Error returned when reading or writing a Redis `.rdb` file.
#[derive(Debug)]
pub enum RdbError {
    InvalidMagic,
    UnsupportedVersion(u16),
    ChecksumMismatch { expected: u64, actual: u64 },
    TrailingBytes(usize),
    UnexpectedEof,
    InvalidDatabase(u64),
    UnsupportedFeature(&'static str),
    Malformed(&'static str),
    MalformedValue { type_byte: u8 },
    FunctionLoad(String),
    Io(io::Error),
}

impl fmt::Display for RdbError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            RdbError::InvalidMagic => write!(f, "invalid RDB magic header (expected 'REDIS')"),
            RdbError::UnsupportedVersion(v) => write!(
                f,
                "unsupported RDB version {v} (supported: {MIN_RDB_VERSION}..={MAX_RDB_VERSION})"
            ),
            RdbError::ChecksumMismatch { expected, actual } => write!(
                f,
                "RDB CRC-64 checksum mismatch (expected {expected:#018x}, computed {actual:#018x})"
            ),
            RdbError::TrailingBytes(n) => {
                write!(f, "unexpected {n} trailing byte(s) after RDB EOF checksum")
            }
            RdbError::UnexpectedEof => write!(f, "unexpected end of RDB data"),
            RdbError::InvalidDatabase(db) => {
                write!(f, "RDB database index {db} out of range (0..{DATABASES})")
            }
            RdbError::UnsupportedFeature(msg) => write!(f, "unsupported RDB feature: {msg}"),
            RdbError::Malformed(msg) => write!(f, "malformed RDB data: {msg}"),
            RdbError::MalformedValue { type_byte } => {
                write!(f, "malformed or unsupported RDB value (type {type_byte})")
            }
            RdbError::FunctionLoad(msg) => write!(f, "failed to load RDB function library: {msg}"),
            RdbError::Io(err) => write!(f, "RDB I/O error: {err}"),
        }
    }
}

impl std::error::Error for RdbError {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        match self {
            RdbError::Io(err) => Some(err),
            _ => None,
        }
    }
}

impl From<io::Error> for RdbError {
    fn from(err: io::Error) -> Self {
        RdbError::Io(err)
    }
}

/// Parse the 9-byte `REDISxxxx` header and return the RDB version number.
fn parse_header(data: &[u8]) -> Result<u16, RdbError> {
    if data.len() < MAGIC.len() {
        return Err(RdbError::InvalidMagic);
    }
    if &data[..MAGIC.len()] != MAGIC {
        return Err(RdbError::InvalidMagic);
    }
    if data.len() < HEADER_LEN {
        return Err(RdbError::UnexpectedEof);
    }
    let digits = &data[MAGIC.len()..HEADER_LEN];
    if !digits.iter().all(u8::is_ascii_digit) {
        return Err(RdbError::InvalidMagic);
    }
    let version = std::str::from_utf8(digits)
        .ok()
        .and_then(|s| s.parse::<u16>().ok())
        .ok_or(RdbError::InvalidMagic)?;
    if !(MIN_RDB_VERSION..=MAX_RDB_VERSION).contains(&version) {
        return Err(RdbError::UnsupportedVersion(version));
    }
    Ok(version)
}

/// Skip a `RDB_OPCODE_MODULE_AUX` payload (after the `0xF7` opcode byte).
fn skip_module_aux(reader: &mut Reader<'_>) -> Result<(), RdbError> {
    let _module_id = reader
        .plain_len()
        .map_err(|_| RdbError::Malformed("truncated MODULE_AUX module id"))?;
    let when_opcode = reader
        .plain_len()
        .map_err(|_| RdbError::Malformed("truncated MODULE_AUX when_opcode"))?;
    if when_opcode != MODULE_OPCODE_UINT {
        return Err(RdbError::Malformed("invalid MODULE_AUX when_opcode"));
    }
    let _when = reader
        .plain_len()
        .map_err(|_| RdbError::Malformed("truncated MODULE_AUX when"))?;
    loop {
        let opcode = reader
            .plain_len()
            .map_err(|_| RdbError::Malformed("truncated MODULE_AUX opcode"))?;
        match opcode {
            MODULE_OPCODE_EOF => break,
            MODULE_OPCODE_SINT | MODULE_OPCODE_UINT => {
                let _ = reader
                    .plain_len()
                    .map_err(|_| RdbError::Malformed("truncated MODULE_AUX integer"))?;
            }
            MODULE_OPCODE_FLOAT => {
                let _ = reader
                    .array::<4>()
                    .map_err(|_| RdbError::Malformed("truncated MODULE_AUX float"))?;
            }
            MODULE_OPCODE_DOUBLE => {
                let _ = reader
                    .array::<8>()
                    .map_err(|_| RdbError::Malformed("truncated MODULE_AUX double"))?;
            }
            MODULE_OPCODE_STRING => {
                let _ = reader
                    .string()
                    .map_err(|_| RdbError::Malformed("truncated MODULE_AUX string"))?;
            }
            _ => return Err(RdbError::Malformed("unknown MODULE_AUX value opcode")),
        }
    }
    Ok(())
}

/// Load a Redis `.rdb` file from memory into `engine` at timestamp `now`
/// (milliseconds since Unix epoch).
///
/// Already-expired keys (`expiry <= now`) are skipped, matching Redis startup
/// semantics. If `engine` has a [`crate::journal::Journal`] attached and at
/// least one key or function was loaded, a snapshot is written immediately so
/// the imported data survives restart.
///
/// Parsing and checksum verification complete before mutating `engine`, so a
/// corrupt or truncated RDB file leaves `engine` unchanged.
pub fn load_rdb_bytes(engine: &Engine, data: &[u8], now: u64) -> Result<RdbLoadStats, RdbError> {
    let version = parse_header(data)?;

    // Every v5+ RDB file must have at least header (9) + EOF (1) + CRC64 (8).
    if data.len() < HEADER_LEN + 1 + CRC_LEN {
        return Err(RdbError::UnexpectedEof);
    }

    // Fast CRC pre-check when the trailing marker matches standard EOF + CRC64.
    if data[data.len() - CRC_LEN - 1] == OPCODE_EOF {
        let tail_crc = u64::from_le_bytes(
            data[data.len() - CRC_LEN..]
                .try_into()
                .expect("slice has CRC_LEN bytes"),
        );
        if tail_crc != 0 {
            let computed = dump::crc64(&data[..data.len() - CRC_LEN]);
            if computed != tail_crc {
                return Err(RdbError::ChecksumMismatch {
                    expected: tail_crc,
                    actual: computed,
                });
            }
        }
    }

    let mut reader = Reader::new(&data[HEADER_LEN..]);
    let mut current_db: u32 = 0;
    let mut pending_expiry: Option<u64> = None;
    let mut has_lru_or_lfu = false;
    let mut seen_dbs = [false; DATABASES];
    let mut expired_skipped = 0u64;
    let mut entries: Vec<(u32, Bytes, Value, Option<u64>)> = Vec::new();
    let mut functions: Vec<Bytes> = Vec::new();
    let mut saw_eof = false;

    while !reader.is_empty() {
        let opcode = reader.byte().map_err(|_| RdbError::UnexpectedEof)?;
        match opcode {
            OPCODE_AUX => {
                if pending_expiry.is_some() || has_lru_or_lfu {
                    return Err(RdbError::Malformed("dangling key metadata before AUX"));
                }
                let _key = reader
                    .string()
                    .map_err(|_| RdbError::Malformed("truncated AUX key"))?;
                let _val = reader
                    .string()
                    .map_err(|_| RdbError::Malformed("truncated AUX value"))?;
            }
            OPCODE_SELECTDB => {
                if pending_expiry.is_some() || has_lru_or_lfu {
                    return Err(RdbError::Malformed("dangling key metadata before SELECTDB"));
                }
                let db = reader
                    .plain_len()
                    .map_err(|_| RdbError::Malformed("invalid SELECTDB index"))?;
                if db >= DATABASES as u64 {
                    return Err(RdbError::InvalidDatabase(db));
                }
                current_db = db as u32;
                seen_dbs[current_db as usize] = true;
            }
            OPCODE_RESIZEDB => {
                if pending_expiry.is_some() || has_lru_or_lfu {
                    return Err(RdbError::Malformed("dangling key metadata before RESIZEDB"));
                }
                let _db_size = reader
                    .plain_len()
                    .map_err(|_| RdbError::Malformed("invalid RESIZEDB db_size"))?;
                let _expires_size = reader
                    .plain_len()
                    .map_err(|_| RdbError::Malformed("invalid RESIZEDB expires_size"))?;
            }
            OPCODE_SLOT_INFO => {
                if pending_expiry.is_some() || has_lru_or_lfu {
                    return Err(RdbError::Malformed(
                        "dangling key metadata before SLOT_INFO",
                    ));
                }
                let _slot_id = reader
                    .plain_len()
                    .map_err(|_| RdbError::Malformed("invalid SLOT_INFO slot_id"))?;
                let _slot_size = reader
                    .plain_len()
                    .map_err(|_| RdbError::Malformed("invalid SLOT_INFO slot_size"))?;
                let _expires_slot_size = reader
                    .plain_len()
                    .map_err(|_| RdbError::Malformed("invalid SLOT_INFO expires_slot_size"))?;
            }
            OPCODE_EXPIRETIME => {
                let secs = u32::from_le_bytes(
                    reader
                        .array::<4>()
                        .map_err(|_| RdbError::UnexpectedEof)?,
                );
                pending_expiry = Some(u64::from(secs).saturating_mul(1000));
            }
            OPCODE_EXPIRETIMEMS => {
                let ms = i64::from_le_bytes(
                    reader
                        .array::<8>()
                        .map_err(|_| RdbError::UnexpectedEof)?,
                );
                pending_expiry = Some(if ms <= 0 { 0 } else { ms as u64 });
            }
            OPCODE_IDLE => {
                let _idle = reader
                    .plain_len()
                    .map_err(|_| RdbError::Malformed("invalid IDLE value"))?;
                has_lru_or_lfu = true;
            }
            OPCODE_FREQ => {
                let _freq = reader.byte().map_err(|_| RdbError::UnexpectedEof)?;
                has_lru_or_lfu = true;
            }
            OPCODE_MODULE_AUX => {
                if pending_expiry.is_some() || has_lru_or_lfu {
                    return Err(RdbError::Malformed(
                        "dangling key metadata before MODULE_AUX",
                    ));
                }
                skip_module_aux(&mut reader)?;
            }
            OPCODE_FUNCTION2 => {
                if pending_expiry.is_some() || has_lru_or_lfu {
                    return Err(RdbError::Malformed(
                        "dangling key metadata before FUNCTION2",
                    ));
                }
                let code = reader
                    .string()
                    .map_err(|_| RdbError::Malformed("truncated FUNCTION2 payload"))?;
                functions.push(code);
            }
            OPCODE_FUNCTION_PRE_GA => {
                return Err(RdbError::UnsupportedFeature(
                    "pre-GA function format (0xF6) is not supported",
                ));
            }
            OPCODE_EOF => {
                if pending_expiry.is_some() || has_lru_or_lfu {
                    return Err(RdbError::Malformed("dangling key metadata before EOF"));
                }
                let eof_end = data.len() - reader.remaining().len();
                let rem = reader.remaining().len();
                if rem < CRC_LEN {
                    return Err(RdbError::UnexpectedEof);
                }
                if rem > CRC_LEN {
                    return Err(RdbError::TrailingBytes(rem - CRC_LEN));
                }
                let stored_crc = u64::from_le_bytes(
                    reader
                        .array::<CRC_LEN>()
                        .map_err(|_| RdbError::UnexpectedEof)?,
                );
                if stored_crc != 0 {
                    let computed = dump::crc64(&data[..eof_end]);
                    if computed != stored_crc {
                        return Err(RdbError::ChecksumMismatch {
                            expected: stored_crc,
                            actual: computed,
                        });
                    }
                }
                saw_eof = true;
                break;
            }
            value_type => {
                let key = reader
                    .string()
                    .map_err(|_| RdbError::Malformed("truncated key string"))?;
                let value = dump::decode_rdb_value(value_type, &mut reader, now)
                    .map_err(|_| RdbError::MalformedValue {
                        type_byte: value_type,
                    })?;
                let expiry = pending_expiry.take();
                has_lru_or_lfu = false;

                if expiry.is_some_and(|at| at <= now) {
                    expired_skipped += 1;
                    continue;
                }
                seen_dbs[current_db as usize] = true;
                entries.push((current_db, key, value, expiry));
            }
        }
    }

    if !saw_eof {
        return Err(RdbError::UnexpectedEof);
    }

    // Load function libraries first so any invalid Lua library fails before
    // inserting keys.
    let mut functions_loaded = 0u64;
    for code in functions {
        let reply = engine.replay_function(&[
            Bytes::from_static(b"FUNCTION"),
            Bytes::from_static(b"LOAD"),
            Bytes::from_static(b"REPLACE"),
            code,
        ]);
        if let Resp::Error(msg) = reply {
            return Err(RdbError::FunctionLoad(
                String::from_utf8_lossy(&msg).into_owned(),
            ));
        }
        functions_loaded += 1;
    }

    let keys_loaded = entries.len() as u64;
    for (db, key, value, expiry) in entries {
        let store = engine.database(db);
        let mut shard = store.lock(&key);
        shard.settle_expired(&key, now);
        shard.set(&key, value, expiry);
    }

    if keys_loaded > 0 || functions_loaded > 0 {
        if let Some(journal) = engine.journal() {
            journal.snapshot(engine.store())?;
        }
    }

    let databases = seen_dbs.iter().filter(|&&used| used).count() as u32;
    Ok(RdbLoadStats {
        rdb_version: version,
        keys_loaded,
        expired_skipped,
        functions_loaded,
        databases,
    })
}

/// Read a Redis `.rdb` file from `path` and load it into `engine`.
pub fn load_rdb_file(
    engine: &Engine,
    path: impl AsRef<Path>,
    now: u64,
) -> Result<RdbLoadStats, RdbError> {
    let data = std::fs::read(path)?;
    load_rdb_bytes(engine, &data, now)
}

fn write_aux(out: &mut Vec<u8>, key: &[u8], value: &[u8]) {
    out.push(OPCODE_AUX);
    dump::write_string(out, key);
    dump::write_string(out, value);
}

/// Serialize all live databases and Lua function libraries of `engine` into a
/// Redis-compatible `.rdb` byte vector, returning both the bytes and export
/// statistics.
///
/// Already-expired keys (`expiry <= now`) are omitted. Cachyon-only
/// [`ValueRef::Array`] keys are skipped with a warning so the output remains
/// strictly readable by standard Redis.
pub fn save_rdb_bytes_with_stats(engine: &Engine, now: u64) -> (Vec<u8>, RdbSaveStats) {
    let mut out = Vec::with_capacity(4096);
    let mut stats = RdbSaveStats {
        rdb_version: WRITE_RDB_VERSION,
        ..Default::default()
    };

    // Header: REDIS0017
    out.extend_from_slice(MAGIC);
    out.extend_from_slice(format!("{WRITE_RDB_VERSION:04}").as_bytes());

    // Standard AUX metadata
    write_aux(&mut out, b"redis-ver", b"8.12.2");
    write_aux(&mut out, b"redis-bits", b"64");
    let ctime = (now / 1000).to_string();
    write_aux(&mut out, b"ctime", ctime.as_bytes());
    write_aux(&mut out, b"aof-base", b"0");

    // Take a consistent point-in-time view of all shards and Lua libraries.
    {
        let mut all = engine.store().lock_all();
        let libraries = (engine.scripting().libraries())();
        for code in libraries {
            out.push(OPCODE_FUNCTION2);
            dump::write_string(&mut out, &code);
            stats.functions_saved += 1;
        }

        for db in 0..DATABASES as u32 {
            let mut db_keys = 0u64;
            let mut db_expires = 0u64;

            for shard in all.shards_mut() {
                shard.in_database(db, |s| {
                    for (key, value, expires_at) in s.iter_all() {
                        if expires_at.is_some_and(|at| at <= now) {
                            continue;
                        }
                        if matches!(value, ValueRef::Array(_)) {
                            tracing::warn!(
                                db,
                                key = %String::from_utf8_lossy(key),
                                "skipping Cachyon-only Array key during RDB export"
                            );
                            stats.skipped_unsupported += 1;
                            continue;
                        }
                        db_keys += 1;
                        if expires_at.is_some() {
                            db_expires += 1;
                        }
                    }
                });
            }

            if db_keys == 0 {
                continue;
            }

            out.push(OPCODE_SELECTDB);
            dump::write_len(&mut out, u64::from(db));
            out.push(OPCODE_RESIZEDB);
            dump::write_len(&mut out, db_keys);
            dump::write_len(&mut out, db_expires);
            stats.databases += 1;

            for shard in all.shards_mut() {
                shard.in_database(db, |s| {
                    for (key, value, expires_at) in s.iter_all() {
                        if expires_at.is_some_and(|at| at <= now) {
                            continue;
                        }
                        if matches!(value, ValueRef::Array(_)) {
                            continue;
                        }
                        if let Some(at) = expires_at {
                            out.push(OPCODE_EXPIRETIMEMS);
                            out.extend_from_slice(&at.to_le_bytes());
                        }
                        dump::encode_rdb_value(&mut out, Some(key), value, now);
                        stats.keys_saved += 1;
                    }
                });
            }
        }
    }

    // EOF + 8-byte LE CRC-64/Jones checksum
    out.push(OPCODE_EOF);
    let checksum = dump::crc64(&out);
    out.extend_from_slice(&checksum.to_le_bytes());
    stats.bytes = out.len() as u64;

    (out, stats)
}

/// Serialize `engine` into a Redis-compatible `.rdb` byte vector.
pub fn save_rdb_bytes(engine: &Engine, now: u64) -> Vec<u8> {
    save_rdb_bytes_with_stats(engine, now).0
}

/// Atomically write a Redis-compatible `.rdb` file to `path` using a temporary
/// file in the same directory, `fsync`, and `rename`.
pub fn save_rdb_file(
    engine: &Engine,
    path: impl AsRef<Path>,
    now: u64,
) -> Result<RdbSaveStats, RdbError> {
    let path = path.as_ref();
    let (bytes, stats) = save_rdb_bytes_with_stats(engine, now);

    let parent = path
        .parent()
        .filter(|p| !p.as_os_str().is_empty())
        .unwrap_or_else(|| Path::new("."));
    let base = path
        .file_name()
        .and_then(|n| n.to_str())
        .unwrap_or("dump.rdb");
    let pid = std::process::id();
    let seq = TMP_SEQ.fetch_add(1, Ordering::Relaxed);
    let tmp_path = parent.join(format!(".{base}.{pid}.{seq}.tmp"));

    let write_res = (|| -> io::Result<()> {
        let mut file = OpenOptions::new()
            .write(true)
            .create_new(true)
            .open(&tmp_path)?;
        file.write_all(&bytes)?;
        file.sync_all()?;
        drop(file);
        std::fs::rename(&tmp_path, path)?;
        #[cfg(unix)]
        if let Ok(dir) = File::open(parent) {
            let _ = dir.sync_all();
        }
        Ok(())
    })();

    if write_res.is_err() {
        let _ = std::fs::remove_file(&tmp_path);
    }
    write_res?;
    Ok(stats)
}
