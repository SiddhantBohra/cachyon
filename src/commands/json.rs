//! RedisJSON (`JSON.*`) commands.
//!
//! Implements all 25 `JSON.*` commands from [`super::table`], following
//! Redis 8.12.2 / RedisJSON v2 semantics:
//! - Legacy paths (`.`, `.a.b`, `a.b`) return unwrapped values and raise
//!   errors on missing/wrong-type paths.
//! - JSONPath (`$`, `$.a`, `$..x`, `$[?(@.v > 1)]`, ...) returns JSON arrays
//!   (for `JSON.GET`, `JSON.NUM*`) or RESP arrays with `Null` slots for
//!   non-matching element types (for `JSON.ARRLEN`, `JSON.STRLEN`, etc.).
//! - Mutating commands only call [`Shard::mark_changed`] (or `set`/`delete`)
//!   when state actually changes so WAL journaling and replication stay exact.

use crate::engine::{parse_i64, wrong_arity, Reply, NOT_INTEGER, SYNTAX};
use crate::json::{
    delete_at, format_resp_float, get_mut_at, json_num_add, json_num_mul, json_num_pow,
    merge_patch, normalize_delete_paths, FormatOptions, JsonPath, JsonValue, PathStep, Segment,
};
use crate::resp::Resp;
use crate::store::{Shard, Store};
use crate::value::{Value, ValueRef};
use bytes::Bytes;

const WRONG_REDIS_TYPE: &str = "Existing key has wrong Redis type";
const NEW_ROOT_ONLY: &str = "ERR new objects must be created at the root";
const NO_KEY: &str = "ERR could not perform this operation on a key that doesn't exist";
const PATH_NOT_EXIST: &str = "ERR Path does not exist";
const WRONG_STATIC_PATH: &str = "ERR wrong static path";
const ARR_OUT_OF_RANGE: &str = "ERR array index out of range";
const INDEX_OUT_OF_BOUNDS: &str = "ERR index out of bounds";

const DEBUG_HELP: &[&str] = &[
    "MEMORY <key> [path] - reports memory usage",
    "HELP                - this message",
];

/// Run `name` (already upper-cased) if it is a `JSON.*` command; `None` otherwise.
pub(crate) fn dispatch(store: &Store, name: &[u8], args: &[Bytes], now: u64) -> Option<Reply> {
    if !name.starts_with(b"JSON.") {
        return None;
    }
    let reply = match name {
        b"JSON.SET" => json_set(store, args, now),
        b"JSON.GET" => json_get(store, args, now),
        b"JSON.DEL" => json_del(store, args, now, "json.del"),
        b"JSON.FORGET" => json_del(store, args, now, "json.forget"),
        b"JSON.MGET" => json_mget(store, args, now),
        b"JSON.MSET" => json_mset(store, args, now),
        b"JSON.MERGE" => json_merge(store, args, now),
        b"JSON.TYPE" => json_type(store, args, now),
        b"JSON.STRLEN" => json_strlen(store, args, now),
        b"JSON.STRAPPEND" => json_strappend(store, args, now),
        b"JSON.ARRLEN" => json_arrlen(store, args, now),
        b"JSON.ARRAPPEND" => json_arrappend(store, args, now),
        b"JSON.ARRINDEX" => json_arrindex(store, args, now),
        b"JSON.ARRINSERT" => json_arrinsert(store, args, now),
        b"JSON.ARRPOP" => json_arrpop(store, args, now),
        b"JSON.ARRTRIM" => json_arrtrim(store, args, now),
        b"JSON.OBJKEYS" => json_objkeys(store, args, now),
        b"JSON.OBJLEN" => json_objlen(store, args, now),
        b"JSON.NUMINCRBY" => json_numop(store, args, now, NumOp::Add),
        b"JSON.NUMMULTBY" => json_numop(store, args, now, NumOp::Mul),
        b"JSON.NUMPOWBY" => json_numop(store, args, now, NumOp::Pow),
        b"JSON.TOGGLE" => json_toggle(store, args, now),
        b"JSON.CLEAR" => json_clear(store, args, now),
        b"JSON.RESP" => json_resp(store, args, now),
        b"JSON.DEBUG" => json_debug(store, args, now),
        _ => return None,
    };
    Some(reply)
}

// ---------------------------------------------------------------------------
// Helpers
// ---------------------------------------------------------------------------

fn parse_path(raw: &[u8]) -> Result<JsonPath, Resp> {
    let s = std::str::from_utf8(raw).map_err(|_| Resp::error("ERR invalid UTF-8 in path"))?;
    JsonPath::parse(s).map_err(Resp::error)
}

fn parse_json(raw: &[u8]) -> Result<JsonValue, Resp> {
    JsonValue::parse(raw).map_err(Resp::error)
}

fn read_json<'a>(shard: &'a mut Shard, key: &[u8], now: u64) -> Result<Option<&'a JsonValue>, Resp> {
    match shard.get(key, now) {
        None => Ok(None),
        Some(ValueRef::Json(doc)) => Ok(Some(doc)),
        Some(_) => Err(Resp::error(WRONG_REDIS_TYPE)),
    }
}

fn read_json_mut<'a>(
    shard: &'a mut Shard,
    key: &[u8],
    now: u64,
) -> Result<Option<&'a mut JsonValue>, Resp> {
    match shard.get_mut(key, now) {
        None => Ok(None),
        Some(Value::Json(doc)) => Ok(Some(doc)),
        Some(_) => Err(Resp::error(WRONG_REDIS_TYPE)),
    }
}

fn resolve_arr_index(len: usize, idx: isize) -> Option<usize> {
    let i = if idx < 0 { len as isize + idx } else { idx };
    if i >= 0 && (i as usize) < len {
        Some(i as usize)
    } else {
        None
    }
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum SetCond {
    Always,
    Nx,
    Xx,
}

/// Apply a `JSON.SET` operation on an existing JSON document.
/// Returns `Ok(true)` if modified/matched (reply `OK`), `Ok(false)` if condition
/// or missing parent prevented setting (reply `Null`).
fn apply_set_to_doc(
    doc: &mut JsonValue,
    path: &JsonPath,
    value: JsonValue,
    cond: SetCond,
) -> Result<bool, Resp> {
    if path.is_root() {
        return match cond {
            SetCond::Nx => Ok(false),
            SetCond::Always | SetCond::Xx => {
                *doc = value;
                Ok(true)
            }
        };
    }

    if cond == SetCond::Nx && !path.is_static() {
        return Err(Resp::error(WRONG_STATIC_PATH));
    }

    let (last, parent_segs) = path.segments.split_last().expect("non-root");
    let parent_path = JsonPath {
        is_v2: path.is_v2,
        segments: parent_segs.to_vec(),
    };

    match last {
        Segment::Child(field) => {
            let parents = parent_path.select_paths(doc);
            if parents.is_empty() {
                return Ok(false);
            }
            let mut applied = false;
            for p in &parents {
                if let Some(target) = get_mut_at(doc, p) {
                    if let JsonValue::Object(_) = target {
                        let exists = target.obj_get(field).is_some();
                        let should_set = match cond {
                            SetCond::Always => true,
                            SetCond::Nx => !exists,
                            SetCond::Xx => exists,
                        };
                        if should_set {
                            target.obj_set(field.clone(), value.clone());
                            applied = true;
                        }
                    }
                }
            }
            Ok(applied)
        }
        Segment::Index(idx) => {
            let parents = parent_path.select_paths(doc);
            if parents.is_empty() {
                return Ok(false);
            }
            // Validate array bounds before mutating anything.
            for p in &parents {
                if let Some(JsonValue::Array(arr)) = get_mut_at(doc, p) {
                    if resolve_arr_index(arr.len(), *idx).is_none() {
                        return Err(Resp::error(ARR_OUT_OF_RANGE));
                    }
                }
            }
            let mut applied = false;
            for p in &parents {
                if let Some(JsonValue::Array(arr)) = get_mut_at(doc, p) {
                    if let Some(i) = resolve_arr_index(arr.len(), *idx) {
                        if cond != SetCond::Nx {
                            arr[i] = value.clone();
                            applied = true;
                        }
                    }
                }
            }
            Ok(applied)
        }
        _ => {
            // Wildcard, slice, union, filter, recursive: update all matching existing nodes.
            let matches = path.select_paths(doc);
            if matches.is_empty() {
                return Ok(false);
            }
            let mut applied = false;
            for m in &matches {
                if cond != SetCond::Nx {
                    if let Some(slot) = get_mut_at(doc, m) {
                        *slot = value.clone();
                        applied = true;
                    }
                }
            }
            Ok(applied)
        }
    }
}

// ---------------------------------------------------------------------------
// JSON.SET
// ---------------------------------------------------------------------------

/// `JSON.SET key path value [NX|XX]`
fn json_set(store: &Store, args: &[Bytes], now: u64) -> Reply {
    if args.len() < 3 {
        return Err(wrong_arity("json.set"));
    }
    let key = &args[0];
    let path = parse_path(&args[1])?;
    let value = parse_json(&args[2])?;

    let mut cond = SetCond::Always;
    for opt in &args[3..] {
        if opt.eq_ignore_ascii_case(b"NX") {
            if cond != SetCond::Always {
                return Err(Resp::error(SYNTAX));
            }
            cond = SetCond::Nx;
        } else if opt.eq_ignore_ascii_case(b"XX") {
            if cond != SetCond::Always {
                return Err(Resp::error(SYNTAX));
            }
            cond = SetCond::Xx;
        } else {
            return Err(Resp::error(SYNTAX));
        }
    }

    let mut shard = store.lock(key);
    match shard.get(key, now) {
        None => {
            if !path.is_root() {
                return Err(Resp::error(NEW_ROOT_ONLY));
            }
            if cond == SetCond::Xx {
                return Ok(Resp::Null);
            }
            shard.set(key, Value::Json(Box::new(value)), None);
            Ok(Resp::ok())
        }
        Some(ValueRef::Json(_)) => {
            let Some(Value::Json(doc)) = shard.get_mut(key, now) else {
                unreachable!("verified JSON above");
            };
            let applied = apply_set_to_doc(doc, &path, value, cond)?;
            if applied {
                shard.mark_changed();
                Ok(Resp::ok())
            } else {
                Ok(Resp::Null)
            }
        }
        Some(_) => Err(Resp::error(WRONG_REDIS_TYPE)),
    }
}

// ---------------------------------------------------------------------------
// JSON.GET
// ---------------------------------------------------------------------------

/// `JSON.GET key [INDENT indent] [NEWLINE newline] [SPACE space] [NOESCAPE] [path ...]`
fn json_get(store: &Store, args: &[Bytes], now: u64) -> Reply {
    if args.is_empty() {
        return Err(wrong_arity("json.get"));
    }
    let key = &args[0];
    let mut indent = "";
    let mut newline = "";
    let mut space = "";
    let mut raw_paths: Vec<&str> = Vec::new();

    let mut i = 1;
    while i < args.len() {
        let arg = &args[i];
        if arg.eq_ignore_ascii_case(b"INDENT") {
            let Some(val) = args.get(i + 1) else {
                return Err(Resp::error(SYNTAX));
            };
            indent = std::str::from_utf8(val).map_err(|_| Resp::error(SYNTAX))?;
            i += 2;
        } else if arg.eq_ignore_ascii_case(b"NEWLINE") {
            let Some(val) = args.get(i + 1) else {
                return Err(Resp::error(SYNTAX));
            };
            newline = std::str::from_utf8(val).map_err(|_| Resp::error(SYNTAX))?;
            i += 2;
        } else if arg.eq_ignore_ascii_case(b"SPACE") {
            let Some(val) = args.get(i + 1) else {
                return Err(Resp::error(SYNTAX));
            };
            space = std::str::from_utf8(val).map_err(|_| Resp::error(SYNTAX))?;
            i += 2;
        } else if arg.eq_ignore_ascii_case(b"NOESCAPE") {
            i += 1;
        } else {
            let s = std::str::from_utf8(arg)
                .map_err(|_| Resp::error("ERR invalid UTF-8 in path"))?;
            raw_paths.push(s);
            i += 1;
        }
    }

    let opts = FormatOptions {
        indent,
        newline,
        space,
    };

    let mut parsed_paths = Vec::with_capacity(raw_paths.len().max(1));
    if raw_paths.is_empty() {
        parsed_paths.push((".", JsonPath::parse(".").expect("valid root")));
    } else {
        for raw in raw_paths {
            let p = JsonPath::parse(raw).map_err(Resp::error)?;
            parsed_paths.push((raw, p));
        }
    }

    let mut shard = store.lock(key);
    let Some(doc) = read_json(&mut shard, key, now)? else {
        return Ok(Resp::Null);
    };

    if parsed_paths.len() == 1 {
        let (_, path) = &parsed_paths[0];
        let matches = path.select(doc);
        if path.is_v2 {
            let arr = JsonValue::Array(matches.into_iter().cloned().collect());
            return Ok(Resp::Bulk(Bytes::from(arr.to_formatted_string(&opts))));
        } else {
            let Some(&first) = matches.first() else {
                return Err(Resp::error(PATH_NOT_EXIST));
            };
            return Ok(Resp::Bulk(Bytes::from(first.to_formatted_string(&opts))));
        }
    }

    // Multiple paths: if ANY path is v2 (`$...`), wrap all results as arrays.
    let any_v2 = parsed_paths.iter().any(|(_, p)| p.is_v2);
    let mut entries = Vec::with_capacity(parsed_paths.len());
    for (raw, path) in &parsed_paths {
        let matches = path.select(doc);
        if any_v2 {
            let val = JsonValue::Array(matches.into_iter().cloned().collect());
            entries.push(((*raw).to_string(), val));
        } else {
            let Some(&first) = matches.first() else {
                return Err(Resp::error(PATH_NOT_EXIST));
            };
            entries.push(((*raw).to_string(), first.clone()));
        }
    }
    let obj = JsonValue::Object(entries);
    Ok(Resp::Bulk(Bytes::from(obj.to_formatted_string(&opts))))
}

// ---------------------------------------------------------------------------
// JSON.DEL / JSON.FORGET
// ---------------------------------------------------------------------------

/// `JSON.DEL key [path]` / `JSON.FORGET key [path]`
fn json_del(store: &Store, args: &[Bytes], now: u64, cmd_name: &str) -> Reply {
    if args.is_empty() || args.len() > 2 {
        return Err(wrong_arity(cmd_name));
    }
    let key = &args[0];
    let path = match args.get(1) {
        Some(p) => parse_path(p)?,
        None => JsonPath::parse("$").expect("valid"),
    };

    let mut shard = store.lock(key);
    match shard.get(key, now) {
        None => return Ok(Resp::Integer(0)),
        Some(ValueRef::Json(_)) => {}
        Some(_) => return Err(Resp::error(WRONG_REDIS_TYPE)),
    }

    if path.is_root() {
        let removed = shard.delete(key, now);
        return Ok(Resp::Integer(i64::from(removed)));
    }

    let Some(Value::Json(doc)) = shard.get_mut(key, now) else {
        unreachable!("verified JSON above");
    };
    let paths = normalize_delete_paths(path.select_paths(doc));
    if paths.is_empty() {
        return Ok(Resp::Integer(0));
    }
    let mut deleted = 0i64;
    for p in &paths {
        if delete_at(doc, p) {
            deleted += 1;
        }
    }
    if deleted > 0 {
        shard.mark_changed();
    }
    Ok(Resp::Integer(deleted))
}

// ---------------------------------------------------------------------------
// JSON.MGET
// ---------------------------------------------------------------------------

/// `JSON.MGET key [key ...] path`
fn json_mget(store: &Store, args: &[Bytes], now: u64) -> Reply {
    if args.len() < 2 {
        return Err(wrong_arity("json.mget"));
    }
    let (raw_path, keys) = args.split_last().expect("len >= 2");
    let path = parse_path(raw_path)?;

    let mut locked = store.lock_many(keys);
    let mut results = Vec::with_capacity(keys.len());
    for key in keys {
        let item = match locked.shard(key).get(key, now) {
            Some(ValueRef::Json(doc)) => {
                let matches = path.select(doc);
                if path.is_v2 {
                    let arr = JsonValue::Array(matches.into_iter().cloned().collect());
                    Resp::Bulk(Bytes::from(arr.to_json_string()))
                } else {
                    match matches.first() {
                        Some(&v) => Resp::Bulk(Bytes::from(v.to_json_string())),
                        None => Resp::Null,
                    }
                }
            }
            // Missing or non-JSON keys yield Null in JSON.MGET (matches Redis 8.12.2).
            _ => Resp::Null,
        };
        results.push(item);
    }
    Ok(Resp::Array(results))
}

// ---------------------------------------------------------------------------
// JSON.MSET
// ---------------------------------------------------------------------------

/// `JSON.MSET key path value [key path value ...]`
fn json_mset(store: &Store, args: &[Bytes], now: u64) -> Reply {
    if args.len() < 3 || !args.len().is_multiple_of(3) {
        return Err(wrong_arity("json.mset"));
    }
    let mut ops = Vec::with_capacity(args.len() / 3);
    let mut keys = Vec::with_capacity(args.len() / 3);
    for triple in args.chunks_exact(3) {
        let path = parse_path(&triple[1])?;
        let val = parse_json(&triple[2])?;
        keys.push(&triple[0]);
        ops.push((&triple[0], path, val));
    }

    let mut locked = store.lock_many(&keys);

    // Stage changes on cloned documents per unique key so `JSON.MSET` is fully
    // atomic: if any triplet fails, no key is mutated.
    let mut staged: Vec<(&Bytes, Option<JsonValue>, bool)> = Vec::new();
    for (key, path, val) in ops {
        let idx = if let Some(pos) = staged.iter().position(|(k, _, _)| *k == key) {
            pos
        } else {
            let initial = match locked.shard(key).get(key, now) {
                None => None,
                Some(ValueRef::Json(doc)) => Some(doc.clone()),
                Some(_) => return Err(Resp::error(WRONG_REDIS_TYPE)),
            };
            staged.push((key, initial, false));
            staged.len() - 1
        };

        let (_, doc_opt, changed) = &mut staged[idx];
        match doc_opt {
            None => {
                if !path.is_root() {
                    return Err(Resp::error(NEW_ROOT_ONLY));
                }
                *doc_opt = Some(val);
                *changed = true;
            }
            Some(doc) => {
                if apply_set_to_doc(doc, &path, val, SetCond::Always)? {
                    *changed = true;
                }
            }
        }
    }

    for (key, doc_opt, changed) in staged {
        if changed {
            if let Some(doc) = doc_opt {
                let shard = locked.shard(key);
                let expiry = shard.expiry(key, now).flatten();
                shard.set(key, Value::Json(Box::new(doc)), expiry);
            }
        }
    }

    Ok(Resp::ok())
}

// ---------------------------------------------------------------------------
// JSON.MERGE (RFC 7396)
// ---------------------------------------------------------------------------

/// `JSON.MERGE key path value`
fn json_merge(store: &Store, args: &[Bytes], now: u64) -> Reply {
    if args.len() != 3 {
        return Err(wrong_arity("json.merge"));
    }
    let key = &args[0];
    let path = parse_path(&args[1])?;
    let patch = parse_json(&args[2])?;

    let mut shard = store.lock(key);
    match shard.get(key, now) {
        None => {
            if !path.is_root() {
                return Err(Resp::error(NEW_ROOT_ONLY));
            }
            let mut doc = JsonValue::Null;
            merge_patch(&mut doc, patch);
            shard.set(key, Value::Json(Box::new(doc)), None);
            Ok(Resp::ok())
        }
        Some(ValueRef::Json(_)) => {
            let Some(Value::Json(doc)) = shard.get_mut(key, now) else {
                unreachable!("verified JSON above");
            };
            let mut changed = false;
            if path.is_root() {
                changed = merge_patch(doc, patch);
            } else {
                let existing = path.select_paths(doc);
                if !existing.is_empty() {
                    for p in &existing {
                        if let Some(target) = get_mut_at(doc, p) {
                            if merge_patch(target, patch.clone()) {
                                changed = true;
                            }
                        }
                    }
                } else if let Some((Segment::Child(field), parent_segs)) = path.segments.split_last()
                {
                    // RFC 7396 merge at a new field on an existing parent object.
                    let parent_path = JsonPath {
                        is_v2: path.is_v2,
                        segments: parent_segs.to_vec(),
                    };
                    let parents = parent_path.select_paths(doc);
                    for p in &parents {
                        if let Some(parent) = get_mut_at(doc, p) {
                            if matches!(parent, JsonValue::Object(_))
                                && !matches!(patch, JsonValue::Null)
                            {
                                let mut new_val = JsonValue::Object(Vec::new());
                                merge_patch(&mut new_val, patch.clone());
                                parent.obj_set(field.clone(), new_val);
                                changed = true;
                            }
                        }
                    }
                }
            }
            if changed {
                shard.mark_changed();
            }
            Ok(Resp::ok())
        }
        Some(_) => Err(Resp::error(WRONG_REDIS_TYPE)),
    }
}

// ---------------------------------------------------------------------------
// JSON.TYPE
// ---------------------------------------------------------------------------

/// `JSON.TYPE key [path]`
fn json_type(store: &Store, args: &[Bytes], now: u64) -> Reply {
    if args.is_empty() || args.len() > 2 {
        return Err(wrong_arity("json.type"));
    }
    let key = &args[0];
    let path = match args.get(1) {
        Some(p) => parse_path(p)?,
        None => JsonPath::parse(".").expect("valid"),
    };

    let mut shard = store.lock(key);
    let Some(doc) = read_json(&mut shard, key, now)? else {
        // Redis 8.12.2: RESP2 is Null, RESP3 wraps it in a 1-element array `[Null]`.
        return Ok(Resp::Either(Box::new((
            Resp::Null,
            Resp::Array(vec![Resp::Null]),
        ))));
    };

    let matches = path.select(doc);
    let r2 = if path.is_v2 {
        Resp::Array(
            matches
                .into_iter()
                .map(|v| Resp::Bulk(Bytes::from_static(v.type_name().as_bytes())))
                .collect(),
        )
    } else {
        match matches.first() {
            Some(v) => Resp::Bulk(Bytes::from_static(v.type_name().as_bytes())),
            None => Resp::Null,
        }
    };
    let r3 = Resp::Array(vec![r2.clone()]);
    Ok(Resp::Either(Box::new((r2, r3))))
}

// ---------------------------------------------------------------------------
// JSON.STRLEN / JSON.STRAPPEND
// ---------------------------------------------------------------------------

/// `JSON.STRLEN key [path]`
fn json_strlen(store: &Store, args: &[Bytes], now: u64) -> Reply {
    if args.is_empty() || args.len() > 2 {
        return Err(wrong_arity("json.strlen"));
    }
    let key = &args[0];
    let path = match args.get(1) {
        Some(p) => parse_path(p)?,
        None => JsonPath::parse(".").expect("valid"),
    };

    let mut shard = store.lock(key);
    let Some(doc) = read_json(&mut shard, key, now)? else {
        return if path.is_v2 {
            Err(Resp::error(NO_KEY))
        } else {
            Ok(Resp::Null)
        };
    };

    let matches = path.select(doc);
    if path.is_v2 {
        let out = matches
            .into_iter()
            .map(|v| match v {
                JsonValue::String(s) => Resp::Integer(s.len() as i64),
                _ => Resp::Null,
            })
            .collect();
        Ok(Resp::Array(out))
    } else {
        match matches.first() {
            Some(JsonValue::String(s)) => Ok(Resp::Integer(s.len() as i64)),
            Some(_) => Err(Resp::error(
                "WRONGTYPE wrong type of path value - expected string",
            )),
            None => Ok(Resp::Null),
        }
    }
}

/// `JSON.STRAPPEND key [path] value`
fn json_strappend(store: &Store, args: &[Bytes], now: u64) -> Reply {
    if args.len() < 2 || args.len() > 3 {
        return Err(wrong_arity("json.strappend"));
    }
    let key = &args[0];
    let (path, raw_val) = if args.len() == 2 {
        (JsonPath::parse(".").expect("valid"), &args[1])
    } else {
        (parse_path(&args[1])?, &args[2])
    };
    let JsonValue::String(addition) = parse_json(raw_val)? else {
        return Err(Resp::error("ERR expected a JSON string"));
    };

    let mut shard = store.lock(key);
    let Some(doc) = read_json_mut(&mut shard, key, now)? else {
        return Err(Resp::error(NO_KEY));
    };

    let paths = path.select_paths(doc);
    let mut changed = false;
    if path.is_v2 {
        let mut out = Vec::with_capacity(paths.len());
        for p in &paths {
            match get_mut_at(doc, p) {
                Some(JsonValue::String(s)) => {
                    if !addition.is_empty() {
                        s.push_str(&addition);
                        changed = true;
                    }
                    out.push(Resp::Integer(s.len() as i64));
                }
                _ => out.push(Resp::Null),
            }
        }
        if changed {
            shard.mark_changed();
        }
        Ok(Resp::Array(out))
    } else {
        let Some(first) = paths.first() else {
            return Err(Resp::error("ERR Path does not exist or not a string"));
        };
        let Some(JsonValue::String(s)) = get_mut_at(doc, first) else {
            return Err(Resp::error("ERR Path does not exist or not a string"));
        };
        if !addition.is_empty() {
            s.push_str(&addition);
            changed = true;
        }
        let len = s.len() as i64;
        if changed {
            shard.mark_changed();
        }
        Ok(Resp::Integer(len))
    }
}

// ---------------------------------------------------------------------------
// JSON.ARRLEN / ARRAPPEND / ARRINDEX / ARRINSERT / ARRPOP / ARRTRIM
// ---------------------------------------------------------------------------

/// `JSON.ARRLEN key [path]`
fn json_arrlen(store: &Store, args: &[Bytes], now: u64) -> Reply {
    if args.is_empty() || args.len() > 2 {
        return Err(wrong_arity("json.arrlen"));
    }
    let key = &args[0];
    let path = match args.get(1) {
        Some(p) => parse_path(p)?,
        None => JsonPath::parse(".").expect("valid"),
    };

    let mut shard = store.lock(key);
    let Some(doc) = read_json(&mut shard, key, now)? else {
        return if path.is_v2 {
            Err(Resp::error(NO_KEY))
        } else {
            Ok(Resp::Null)
        };
    };

    let matches = path.select(doc);
    if path.is_v2 {
        let out = matches
            .into_iter()
            .map(|v| match v {
                JsonValue::Array(arr) => Resp::Integer(arr.len() as i64),
                _ => Resp::Null,
            })
            .collect();
        Ok(Resp::Array(out))
    } else {
        match matches.first() {
            Some(JsonValue::Array(arr)) => Ok(Resp::Integer(arr.len() as i64)),
            _ => Err(Resp::error("ERR Path does not exist or not an array")),
        }
    }
}

/// `JSON.ARRAPPEND key [path] value [value ...]`
fn json_arrappend(store: &Store, args: &[Bytes], now: u64) -> Reply {
    if args.len() < 2 {
        return Err(wrong_arity("json.arrappend"));
    }
    let key = &args[0];
    let (path, raw_vals) = if args.len() == 2 {
        (JsonPath::parse(".").expect("valid"), &args[1..])
    } else {
        (parse_path(&args[1])?, &args[2..])
    };
    let mut vals = Vec::with_capacity(raw_vals.len());
    for raw in raw_vals {
        vals.push(parse_json(raw)?);
    }

    let mut shard = store.lock(key);
    let Some(doc) = read_json_mut(&mut shard, key, now)? else {
        return Err(Resp::error(NO_KEY));
    };

    let paths = path.select_paths(doc);
    let mut changed = false;
    if path.is_v2 {
        let mut out = Vec::with_capacity(paths.len());
        for p in &paths {
            match get_mut_at(doc, p) {
                Some(JsonValue::Array(arr)) => {
                    arr.extend(vals.iter().cloned());
                    changed = true;
                    out.push(Resp::Integer(arr.len() as i64));
                }
                _ => out.push(Resp::Null),
            }
        }
        if changed {
            shard.mark_changed();
        }
        Ok(Resp::Array(out))
    } else {
        let Some(first) = paths.first() else {
            return Err(Resp::error("ERR Path does not exist or not an array"));
        };
        let Some(JsonValue::Array(arr)) = get_mut_at(doc, first) else {
            return Err(Resp::error("ERR Path does not exist or not an array"));
        };
        arr.extend(vals);
        let len = arr.len() as i64;
        shard.mark_changed();
        Ok(Resp::Integer(len))
    }
}

/// `JSON.ARRINDEX key path value [start [stop]]`
fn json_arrindex(store: &Store, args: &[Bytes], now: u64) -> Reply {
    if args.len() < 3 || args.len() > 5 {
        return Err(wrong_arity("json.arrindex"));
    }
    let key = &args[0];
    let path = parse_path(&args[1])?;
    let needle = parse_json(&args[2])?;
    let start = match args.get(3) {
        Some(a) => parse_i64(a).ok_or_else(|| Resp::error(NOT_INTEGER))?,
        None => 0,
    };
    let stop = match args.get(4) {
        Some(a) => parse_i64(a).ok_or_else(|| Resp::error(NOT_INTEGER))?,
        None => 0,
    };

    let mut shard = store.lock(key);
    let Some(doc) = read_json(&mut shard, key, now)? else {
        return Err(Resp::error(PATH_NOT_EXIST));
    };

    let find_in = |arr: &[JsonValue]| -> i64 {
        let len = arr.len() as i64;
        if len == 0 {
            return -1;
        }
        let s = if start < 0 { (len + start).max(0) } else { start };
        let e = if stop == 0 {
            len
        } else if stop < 0 {
            (len + stop).max(0)
        } else {
            stop.min(len)
        };
        if s >= e || s >= len {
            return -1;
        }
        for (i, item) in arr.iter().enumerate().take(e as usize).skip(s as usize) {
            if item.json_eq(&needle) {
                return i as i64;
            }
        }
        -1
    };

    let matches = path.select(doc);
    if path.is_v2 {
        let out = matches
            .into_iter()
            .map(|v| match v {
                JsonValue::Array(arr) => Resp::Integer(find_in(arr)),
                _ => Resp::Null,
            })
            .collect();
        Ok(Resp::Array(out))
    } else {
        match matches.first() {
            Some(JsonValue::Array(arr)) => Ok(Resp::Integer(find_in(arr))),
            Some(_) => Err(Resp::error(
                "WRONGTYPE wrong type of path value - expected array",
            )),
            None => Err(Resp::error(PATH_NOT_EXIST)),
        }
    }
}

/// `JSON.ARRINSERT key path index value [value ...]`
fn json_arrinsert(store: &Store, args: &[Bytes], now: u64) -> Reply {
    if args.len() < 4 {
        return Err(wrong_arity("json.arrinsert"));
    }
    let key = &args[0];
    let path = parse_path(&args[1])?;
    let index = parse_i64(&args[2]).ok_or_else(|| Resp::error(NOT_INTEGER))?;
    let mut vals = Vec::with_capacity(args.len() - 3);
    for raw in &args[3..] {
        vals.push(parse_json(raw)?);
    }

    let mut shard = store.lock(key);
    let Some(doc) = read_json_mut(&mut shard, key, now)? else {
        return Err(Resp::error(NO_KEY));
    };

    let resolve_insert = |len: usize| -> Result<usize, Resp> {
        let len_i = len as i64;
        let pos = if index < 0 { len_i + index } else { index };
        if pos < 0 || pos > len_i {
            Err(Resp::error(INDEX_OUT_OF_BOUNDS))
        } else {
            Ok(pos as usize)
        }
    };

    let paths = path.select_paths(doc);
    if path.is_v2 {
        // Validate bounds on all matched arrays first so partial writes cannot occur.
        for p in &paths {
            if let Some(JsonValue::Array(arr)) = get_mut_at(doc, p) {
                let _ = resolve_insert(arr.len())?;
            }
        }
        let mut changed = false;
        let mut out = Vec::with_capacity(paths.len());
        for p in &paths {
            match get_mut_at(doc, p) {
                Some(JsonValue::Array(arr)) => {
                    let pos = resolve_insert(arr.len())?;
                    arr.splice(pos..pos, vals.iter().cloned());
                    changed = true;
                    out.push(Resp::Integer(arr.len() as i64));
                }
                _ => out.push(Resp::Null),
            }
        }
        if changed {
            shard.mark_changed();
        }
        Ok(Resp::Array(out))
    } else {
        let Some(first) = paths.first() else {
            return Err(Resp::error("ERR Path does not exist or not an array"));
        };
        let Some(JsonValue::Array(arr)) = get_mut_at(doc, first) else {
            return Err(Resp::error("ERR Path does not exist or not an array"));
        };
        let pos = resolve_insert(arr.len())?;
        arr.splice(pos..pos, vals);
        let len = arr.len() as i64;
        shard.mark_changed();
        Ok(Resp::Integer(len))
    }
}

/// `JSON.ARRPOP key [path [index]]`
fn json_arrpop(store: &Store, args: &[Bytes], now: u64) -> Reply {
    if args.is_empty() || args.len() > 3 {
        return Err(wrong_arity("json.arrpop"));
    }
    let key = &args[0];
    let path = match args.get(1) {
        Some(p) => parse_path(p)?,
        None => JsonPath::parse(".").expect("valid"),
    };
    let index = match args.get(2) {
        Some(a) => parse_i64(a).ok_or_else(|| Resp::error(NOT_INTEGER))?,
        None => -1,
    };

    let mut shard = store.lock(key);
    let Some(doc) = read_json_mut(&mut shard, key, now)? else {
        return Err(Resp::error(NO_KEY));
    };

    let pop_one = |arr: &mut Vec<JsonValue>| -> Option<JsonValue> {
        if arr.is_empty() {
            return None;
        }
        let len = arr.len() as i64;
        let idx = if index < 0 {
            (len + index).max(0) as usize
        } else if index >= len {
            (len - 1) as usize
        } else {
            index as usize
        };
        Some(arr.remove(idx))
    };

    let paths = path.select_paths(doc);
    let mut changed = false;
    if path.is_v2 {
        let mut out = Vec::with_capacity(paths.len());
        for p in &paths {
            match get_mut_at(doc, p) {
                Some(JsonValue::Array(arr)) => match pop_one(arr) {
                    Some(v) => {
                        changed = true;
                        out.push(Resp::Bulk(Bytes::from(v.to_json_string())));
                    }
                    None => out.push(Resp::Null),
                },
                _ => out.push(Resp::Null),
            }
        }
        if changed {
            shard.mark_changed();
        }
        Ok(Resp::Array(out))
    } else {
        let Some(first) = paths.first() else {
            return Err(Resp::error("ERR Path does not exist or not an array"));
        };
        let Some(JsonValue::Array(arr)) = get_mut_at(doc, first) else {
            return Err(Resp::error("ERR Path does not exist or not an array"));
        };
        match pop_one(arr) {
            Some(v) => {
                shard.mark_changed();
                Ok(Resp::Bulk(Bytes::from(v.to_json_string())))
            }
            None => Ok(Resp::Null),
        }
    }
}

/// `JSON.ARRTRIM key path start stop`
fn json_arrtrim(store: &Store, args: &[Bytes], now: u64) -> Reply {
    if args.len() != 4 {
        return Err(wrong_arity("json.arrtrim"));
    }
    let key = &args[0];
    let path = parse_path(&args[1])?;
    let start = parse_i64(&args[2]).ok_or_else(|| Resp::error(NOT_INTEGER))?;
    let stop = parse_i64(&args[3]).ok_or_else(|| Resp::error(NOT_INTEGER))?;

    let mut shard = store.lock(key);
    let Some(doc) = read_json_mut(&mut shard, key, now)? else {
        return Err(Resp::error(NO_KEY));
    };

    let trim_one = |arr: &mut Vec<JsonValue>| -> (i64, bool) {
        let old_len = arr.len();
        if old_len == 0 {
            return (0, false);
        }
        let len = old_len as i64;
        let s = if start < 0 { (len + start).max(0) } else { start };
        let e = if stop < 0 {
            len + stop
        } else {
            stop.min(len - 1)
        };
        if s >= len || e < 0 || s > e {
            arr.clear();
            return (0, true);
        }
        let s_u = s as usize;
        let e_u = e as usize;
        if s_u == 0 && e_u + 1 == old_len {
            return (old_len as i64, false);
        }
        arr.truncate(e_u + 1);
        if s_u > 0 {
            arr.drain(0..s_u);
        }
        (arr.len() as i64, true)
    };

    let paths = path.select_paths(doc);
    let mut changed = false;
    if path.is_v2 {
        let mut out = Vec::with_capacity(paths.len());
        for p in &paths {
            match get_mut_at(doc, p) {
                Some(JsonValue::Array(arr)) => {
                    let (new_len, did) = trim_one(arr);
                    changed |= did;
                    out.push(Resp::Integer(new_len));
                }
                _ => out.push(Resp::Null),
            }
        }
        if changed {
            shard.mark_changed();
        }
        Ok(Resp::Array(out))
    } else {
        let Some(first) = paths.first() else {
            return Err(Resp::error("ERR Path does not exist or not an array"));
        };
        let Some(JsonValue::Array(arr)) = get_mut_at(doc, first) else {
            return Err(Resp::error("ERR Path does not exist or not an array"));
        };
        let (new_len, did) = trim_one(arr);
        if did {
            shard.mark_changed();
        }
        Ok(Resp::Integer(new_len))
    }
}

// ---------------------------------------------------------------------------
// JSON.OBJKEYS / JSON.OBJLEN
// ---------------------------------------------------------------------------

/// `JSON.OBJKEYS key [path]`
fn json_objkeys(store: &Store, args: &[Bytes], now: u64) -> Reply {
    if args.is_empty() || args.len() > 2 {
        return Err(wrong_arity("json.objkeys"));
    }
    let key = &args[0];
    let path = match args.get(1) {
        Some(p) => parse_path(p)?,
        None => JsonPath::parse(".").expect("valid"),
    };

    let mut shard = store.lock(key);
    let Some(doc) = read_json(&mut shard, key, now)? else {
        return if path.is_v2 {
            Err(Resp::error(NO_KEY))
        } else {
            Ok(Resp::Null)
        };
    };

    let keys_of = |entries: &[(String, JsonValue)]| -> Resp {
        Resp::Array(
            entries
                .iter()
                .map(|(k, _)| Resp::Bulk(Bytes::copy_from_slice(k.as_bytes())))
                .collect(),
        )
    };

    let matches = path.select(doc);
    if path.is_v2 {
        let out = matches
            .into_iter()
            .map(|v| match v {
                JsonValue::Object(entries) => keys_of(entries),
                _ => Resp::Null,
            })
            .collect();
        Ok(Resp::Array(out))
    } else {
        match matches.first() {
            Some(JsonValue::Object(entries)) => Ok(keys_of(entries)),
            _ => Err(Resp::error("ERR Path does not exist or not an object")),
        }
    }
}

/// `JSON.OBJLEN key [path]`
fn json_objlen(store: &Store, args: &[Bytes], now: u64) -> Reply {
    if args.is_empty() || args.len() > 2 {
        return Err(wrong_arity("json.objlen"));
    }
    let key = &args[0];
    let path = match args.get(1) {
        Some(p) => parse_path(p)?,
        None => JsonPath::parse(".").expect("valid"),
    };

    let mut shard = store.lock(key);
    let Some(doc) = read_json(&mut shard, key, now)? else {
        return if path.is_v2 {
            Err(Resp::error("ERR Path does not exist or not an object"))
        } else {
            Ok(Resp::Null)
        };
    };

    let matches = path.select(doc);
    if path.is_v2 {
        let out = matches
            .into_iter()
            .map(|v| match v {
                JsonValue::Object(entries) => Resp::Integer(entries.len() as i64),
                _ => Resp::Null,
            })
            .collect();
        Ok(Resp::Array(out))
    } else {
        match matches.first() {
            Some(JsonValue::Object(entries)) => Ok(Resp::Integer(entries.len() as i64)),
            Some(_) => Err(Resp::error(
                "WRONGTYPE wrong type of path value - expected object",
            )),
            None => Ok(Resp::Null),
        }
    }
}

// ---------------------------------------------------------------------------
// JSON.NUMINCRBY / JSON.NUMMULTBY / JSON.NUMPOWBY
// ---------------------------------------------------------------------------

#[derive(Clone, Copy)]
enum NumOp {
    Add,
    Mul,
    Pow,
}

impl NumOp {
    fn cmd_name(self) -> &'static str {
        match self {
            NumOp::Add => "json.numincrby",
            NumOp::Mul => "json.nummultby",
            NumOp::Pow => "json.numpowby",
        }
    }

    fn apply(self, target: &JsonValue, by: &JsonValue) -> Result<JsonValue, crate::json::NumError> {
        match self {
            NumOp::Add => json_num_add(target, by),
            NumOp::Mul => json_num_mul(target, by),
            NumOp::Pow => json_num_pow(target, by),
        }
    }
}

fn num_to_resp3(v: &JsonValue) -> Resp {
    match v {
        JsonValue::Int(i) => Resp::Integer(*i),
        JsonValue::UInt(u) => Resp::BigNumber(Bytes::from(u.to_string())),
        JsonValue::Float(f) => Resp::Double(Bytes::from(format_resp_float(*f))),
        _ => Resp::Null,
    }
}

/// `JSON.NUMINCRBY|NUMMULTBY|NUMPOWBY key path value`
fn json_numop(store: &Store, args: &[Bytes], now: u64, op: NumOp) -> Reply {
    if args.len() != 3 {
        return Err(wrong_arity(op.cmd_name()));
    }
    let key = &args[0];
    let path = parse_path(&args[1])?;
    let by = parse_json(&args[2])?;
    if !matches!(
        by,
        JsonValue::Int(_) | JsonValue::UInt(_) | JsonValue::Float(_)
    ) {
        return Err(Resp::error("ERR expected a JSON number"));
    }

    let mut shard = store.lock(key);
    let Some(doc) = read_json_mut(&mut shard, key, now)? else {
        return Err(Resp::error(NO_KEY));
    };

    let paths = path.select_paths(doc);
    if path.is_v2 {
        // Compute and validate all results before mutating any slot so an
        // overflow/NaN error never leaves a partial mutation or marks the
        // shard changed (which would log a failing command to the WAL).
        let mut updates: Vec<(usize, JsonValue)> = Vec::new();
        let mut json_results: Vec<JsonValue> = Vec::with_capacity(paths.len());
        let mut resp3_results: Vec<Resp> = Vec::with_capacity(paths.len());
        for (idx, p) in paths.iter().enumerate() {
            match get_mut_at(doc, p) {
                Some(
                    slot @ (JsonValue::Int(_) | JsonValue::UInt(_) | JsonValue::Float(_)),
                ) => {
                    let next = op.apply(slot, &by).map_err(|e| Resp::error(e.message()))?;
                    resp3_results.push(num_to_resp3(&next));
                    json_results.push(next.clone());
                    updates.push((idx, next));
                }
                _ => {
                    json_results.push(JsonValue::Null);
                    resp3_results.push(Resp::Null);
                }
            }
        }
        let mut changed = false;
        for (idx, next) in updates {
            if let Some(slot) = get_mut_at(doc, &paths[idx]) {
                if *slot != next {
                    *slot = next;
                    changed = true;
                }
            }
        }
        if changed {
            shard.mark_changed();
        }
        let r2 = Resp::Bulk(Bytes::from(JsonValue::Array(json_results).to_json_string()));
        let r3 = Resp::Array(resp3_results);
        Ok(Resp::Either(Box::new((r2, r3))))
    } else {
        let err_r2 = Resp::error("ERR Path does not exist or does not contains a number");
        let Some(first) = paths.first() else {
            return Ok(Resp::Either(Box::new((err_r2, Resp::Array(Vec::new())))));
        };
        let Some(slot) = get_mut_at(doc, first) else {
            return Ok(Resp::Either(Box::new((err_r2, Resp::Array(Vec::new())))));
        };
        if !matches!(
            slot,
            JsonValue::Int(_) | JsonValue::UInt(_) | JsonValue::Float(_)
        ) {
            return Ok(Resp::Either(Box::new((
                err_r2,
                Resp::Array(vec![Resp::Null]),
            ))));
        }
        let next = op.apply(slot, &by).map_err(|e| Resp::error(e.message()))?;
        let changed = *slot != next;
        *slot = next.clone();
        if changed {
            shard.mark_changed();
        }
        let r2 = Resp::Bulk(Bytes::from(next.to_json_string()));
        let r3 = Resp::Array(vec![num_to_resp3(&next)]);
        Ok(Resp::Either(Box::new((r2, r3))))
    }
}

// ---------------------------------------------------------------------------
// JSON.TOGGLE
// ---------------------------------------------------------------------------

/// `JSON.TOGGLE key path`
fn json_toggle(store: &Store, args: &[Bytes], now: u64) -> Reply {
    if args.len() != 2 {
        return Err(wrong_arity("json.toggle"));
    }
    let key = &args[0];
    let path = parse_path(&args[1])?;

    let mut shard = store.lock(key);
    let Some(doc) = read_json_mut(&mut shard, key, now)? else {
        return Err(Resp::error(NO_KEY));
    };

    let paths = path.select_paths(doc);
    let mut changed = false;
    if path.is_v2 {
        let mut out = Vec::with_capacity(paths.len());
        for p in &paths {
            match get_mut_at(doc, p) {
                Some(JsonValue::Bool(b)) => {
                    *b = !*b;
                    changed = true;
                    out.push(Resp::Integer(i64::from(*b)));
                }
                _ => out.push(Resp::Null),
            }
        }
        if changed {
            shard.mark_changed();
        }
        Ok(Resp::Array(out))
    } else {
        let Some(first) = paths.first() else {
            return Err(Resp::error("ERR Path does not exist or not a bool"));
        };
        let Some(JsonValue::Bool(b)) = get_mut_at(doc, first) else {
            return Err(Resp::error("ERR Path does not exist or not a bool"));
        };
        *b = !*b;
        let next = *b;
        shard.mark_changed();
        Ok(Resp::Bulk(Bytes::from_static(if next {
            b"true"
        } else {
            b"false"
        })))
    }
}

// ---------------------------------------------------------------------------
// JSON.CLEAR
// ---------------------------------------------------------------------------

/// `JSON.CLEAR key [path]`
fn json_clear(store: &Store, args: &[Bytes], now: u64) -> Reply {
    if args.is_empty() || args.len() > 2 {
        return Err(wrong_arity("json.clear"));
    }
    let key = &args[0];
    let path = match args.get(1) {
        Some(p) => parse_path(p)?,
        None => JsonPath::parse("$").expect("valid"),
    };

    let mut shard = store.lock(key);
    let Some(doc) = read_json_mut(&mut shard, key, now)? else {
        return Err(Resp::error(NO_KEY));
    };

    let clear_val = |v: &mut JsonValue| -> bool {
        match v {
            JsonValue::Array(arr) if !arr.is_empty() => {
                arr.clear();
                true
            }
            JsonValue::Object(entries) if !entries.is_empty() => {
                entries.clear();
                true
            }
            JsonValue::Int(n) if *n != 0 => {
                *n = 0;
                true
            }
            JsonValue::UInt(_) => {
                *v = JsonValue::Int(0);
                true
            }
            JsonValue::Float(f) if *f != 0.0 => {
                *v = JsonValue::Int(0);
                true
            }
            _ => false,
        }
    };

    let paths = path.select_paths(doc);
    let mut cleared = 0i64;
    // Deduplicate overlapping paths so clearing an ancestor does not double-count.
    let paths = dedup_ancestor_paths(paths);
    for p in &paths {
        if let Some(target) = get_mut_at(doc, p) {
            if clear_val(target) {
                cleared += 1;
            }
        }
    }
    if cleared > 0 {
        shard.mark_changed();
    }
    Ok(Resp::Integer(cleared))
}

fn dedup_ancestor_paths(mut paths: Vec<Vec<PathStep>>) -> Vec<Vec<PathStep>> {
    paths.sort_by_key(Vec::len);
    let mut kept: Vec<Vec<PathStep>> = Vec::with_capacity(paths.len());
    'outer: for p in paths {
        for existing in &kept {
            if p.len() >= existing.len() && p[..existing.len()] == existing[..] {
                continue 'outer;
            }
        }
        kept.push(p);
    }
    kept
}

// ---------------------------------------------------------------------------
// JSON.RESP
// ---------------------------------------------------------------------------

fn value_to_resp(v: &JsonValue) -> Resp {
    match v {
        JsonValue::Null => Resp::Null,
        JsonValue::Bool(true) => Resp::simple("true"),
        JsonValue::Bool(false) => Resp::simple("false"),
        JsonValue::Int(i) => Resp::Integer(*i),
        JsonValue::UInt(u) => Resp::BigNumber(Bytes::from(u.to_string())),
        JsonValue::Float(f) => Resp::Double(Bytes::from(format_resp_float(*f))),
        JsonValue::String(s) => Resp::Bulk(Bytes::copy_from_slice(s.as_bytes())),
        JsonValue::Array(items) => {
            let mut out = Vec::with_capacity(items.len() + 1);
            out.push(Resp::simple("["));
            for item in items {
                out.push(value_to_resp(item));
            }
            Resp::Array(out)
        }
        JsonValue::Object(entries) => {
            let mut out = Vec::with_capacity(entries.len() * 2 + 1);
            out.push(Resp::simple("{"));
            for (k, val) in entries {
                out.push(Resp::Bulk(Bytes::copy_from_slice(k.as_bytes())));
                out.push(value_to_resp(val));
            }
            Resp::Array(out)
        }
    }
}

/// `JSON.RESP key [path]`
fn json_resp(store: &Store, args: &[Bytes], now: u64) -> Reply {
    if args.is_empty() || args.len() > 2 {
        return Err(wrong_arity("json.resp"));
    }
    let key = &args[0];
    let path = match args.get(1) {
        Some(p) => parse_path(p)?,
        None => JsonPath::parse(".").expect("valid"),
    };

    let mut shard = store.lock(key);
    let Some(doc) = read_json(&mut shard, key, now)? else {
        return Ok(Resp::Null);
    };

    let matches = path.select(doc);
    if path.is_v2 {
        Ok(Resp::Array(
            matches.into_iter().map(value_to_resp).collect(),
        ))
    } else {
        let Some(&first) = matches.first() else {
            return Err(Resp::error(PATH_NOT_EXIST));
        };
        Ok(value_to_resp(first))
    }
}

// ---------------------------------------------------------------------------
// JSON.DEBUG (MEMORY, HELP)
// ---------------------------------------------------------------------------

/// `JSON.DEBUG MEMORY <key> [path]` / `JSON.DEBUG HELP`
fn json_debug(store: &Store, args: &[Bytes], now: u64) -> Reply {
    let [subcommand, rest @ ..] = args else {
        return Err(wrong_arity("json.debug"));
    };
    if subcommand.eq_ignore_ascii_case(b"HELP") {
        if !rest.is_empty() {
            return Err(wrong_arity("json.debug"));
        }
        return Ok(Resp::Array(
            DEBUG_HELP
                .iter()
                .map(|line| Resp::Bulk(Bytes::from_static(line.as_bytes())))
                .collect(),
        ));
    }
    if subcommand.eq_ignore_ascii_case(b"MEMORY") {
        if rest.is_empty() || rest.len() > 2 {
            return Err(wrong_arity("json.debug"));
        }
        let key = &rest[0];
        let path = match rest.get(1) {
            Some(p) => parse_path(p)?,
            None => JsonPath::parse(".").expect("valid"),
        };

        let mut shard = store.lock(key);
        let Some(doc) = read_json(&mut shard, key, now)? else {
            return Ok(if path.is_v2 {
                Resp::Array(Vec::new())
            } else {
                Resp::Integer(0)
            });
        };

        let matches = path.select(doc);
        if path.is_v2 {
            Ok(Resp::Array(
                matches
                    .into_iter()
                    .map(|v| Resp::Integer(v.memory_usage() as i64))
                    .collect(),
            ))
        } else {
            Ok(Resp::Integer(
                matches
                    .first()
                    .map_or(0, |v| v.memory_usage() as i64),
            ))
        }
    } else {
        Err(Resp::error(
            "ERR unknown subcommand - try `JSON.DEBUG HELP`",
        ))
    }
}
