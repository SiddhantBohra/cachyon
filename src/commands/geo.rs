//! Geo commands: GEOADD, GEOPOS, GEODIST, GEOHASH, GEOSEARCH, GEOSEARCHSTORE,
//! GEORADIUS, GEORADIUSBYMEMBER and the two `_RO` forms.
//!
//! A geo set is an ordinary sorted set, as in Redis: a member's score is its
//! position as a 52-bit geohash, 26 bits of longitude interleaved with 26 of
//! latitude. So `ZRANGE`, `ZSCORE`, `ZREM` and the rest work on it, and a
//! sorted set built with `ZADD` can be searched.
//!
//! Everything here is a port of `geo.c`, `geohash.c` and `geohash_helper.c`
//! of Redis 8.12.2. A search does not scan the set: the area is covered by
//! the geohash cell of its centre and that cell's eight neighbours, each a
//! contiguous range of scores, and only members in those ranges are measured.
//!
//! # Floating point
//!
//! Positions and distances come out of a few lines of arithmetic, and the
//! last digit depends on how the C compiler turned them into instructions.
//! Where a product feeds straight into a sum, GCC fuses the two into one
//! instruction with one rounding on AArch64, and cannot on baseline x86-64.
//! So Redis itself prints `GEOPOS` and stores `STOREDIST` scores that differ
//! in the last digits between the two architectures. [`contracted`] follows
//! the build of Redis for the CPU this is compiled for; which products are
//! fused was read from the disassembly of the official image, not guessed.
//! The sines and cosines come from the system's C library on both sides, so
//! a distance can still differ in its last bit from a Redis linked against
//! another one.

use crate::commands::hll::contracted;
use crate::commands::owned;
use crate::commands::zsets::{format_score, parse_score};
use crate::engine::{c_str, parse_i64, wrong_arity, Reply, NOT_INTEGER, SYNTAX, WRONG_TYPE};
use crate::resp::Resp;
use crate::store::{Locked, Shard, ShardGuard, Store};
use crate::value::{Value, ValueRef, ZSet};
use bytes::Bytes;

const NOT_FLOAT: &str = "ERR value is not a valid float";
const BAD_MEMBER: &str = "ERR could not decode requested zset member";

const LON_MIN: f64 = -180.0;
const LON_MAX: f64 = 180.0;
/// The latitudes a geohash can hold: the limits of the Web Mercator
/// projection.
const LAT_MIN: f64 = -85.05112878;
const LAT_MAX: f64 = 85.05112878;
/// Bits of each coordinate in a score.
const STEP_MAX: u8 = 26;
const D_R: f64 = std::f64::consts::PI / 180.0;
const EARTH_RADIUS: f64 = 6372797.560856;
const MERCATOR_MAX: f64 = 20037726.37;

/// Run `name` (already upper-cased) if it is one of this module's commands;
/// return `None` if it is not.
pub(crate) fn dispatch(store: &Store, name: &[u8], args: &[Bytes], now: u64) -> Option<Reply> {
    Some(match name {
        b"GEOADD" => geoadd(store, args, now),
        b"GEOPOS" => geopos(store, args, now),
        b"GEOHASH" => geohash(store, args, now),
        b"GEODIST" => geodist(store, args, now),
        b"GEOSEARCH" => search(store, args, now, &GEOSEARCH),
        b"GEOSEARCHSTORE" => search(store, args, now, &GEOSEARCHSTORE),
        b"GEORADIUS" => search(store, args, now, &GEORADIUS),
        b"GEORADIUS_RO" => search(store, args, now, &GEORADIUS_RO),
        b"GEORADIUSBYMEMBER" => search(store, args, now, &GEORADIUSBYMEMBER),
        b"GEORADIUSBYMEMBER_RO" => search(store, args, now, &GEORADIUSBYMEMBER_RO),
        _ => return None,
    })
}

// ---------------------------------------------------------------------------
// Geohashes
// ---------------------------------------------------------------------------

/// A geohash cell: `step` bits of each coordinate, interleaved. A cell that
/// is not to be searched is all zero.
#[derive(Clone, Copy, PartialEq, Eq, Debug, Default)]
struct Cell {
    bits: u64,
    step: u8,
}

impl Cell {
    fn is_zero(self) -> bool {
        self.bits == 0 && self.step == 0
    }
}

/// The ranges of longitude and latitude a geohash divides.
#[derive(Clone, Copy)]
struct Ranges {
    lon: (f64, f64),
    lat: (f64, f64),
}

/// The ranges of a score.
const WORLD: Ranges = Ranges { lon: (LON_MIN, LON_MAX), lat: (LAT_MIN, LAT_MAX) };

/// The sides of a cell.
#[derive(Clone, Copy, Debug)]
struct Area {
    lon: (f64, f64),
    lat: (f64, f64),
}

/// Spread the bits of `x` over the even positions and those of `y` over the
/// odd ones.
fn interleave(x: u32, y: u32) -> u64 {
    fn spread(value: u32) -> u64 {
        let mut v = u64::from(value);
        v = (v | (v << 16)) & 0x0000_FFFF_0000_FFFF;
        v = (v | (v << 8)) & 0x00FF_00FF_00FF_00FF;
        v = (v | (v << 4)) & 0x0F0F_0F0F_0F0F_0F0F;
        v = (v | (v << 2)) & 0x3333_3333_3333_3333;
        (v | (v << 1)) & 0x5555_5555_5555_5555
    }
    spread(x) | (spread(y) << 1)
}

/// Undo [`interleave`]: the even bits, then the odd ones.
fn deinterleave(interleaved: u64) -> (u32, u32) {
    fn squash(value: u64) -> u32 {
        let mut v = value & 0x5555_5555_5555_5555;
        v = (v | (v >> 1)) & 0x3333_3333_3333_3333;
        v = (v | (v >> 2)) & 0x0F0F_0F0F_0F0F_0F0F;
        v = (v | (v >> 4)) & 0x00FF_00FF_00FF_00FF;
        v = (v | (v >> 8)) & 0x0000_FFFF_0000_FFFF;
        v = (v | (v >> 16)) & 0x0000_0000_FFFF_FFFF;
        v as u32
    }
    (squash(interleaved), squash(interleaved >> 1))
}

/// The cell of `step` bits a position falls in (`geohashEncode`). The
/// position must be inside `ranges`. Latitude takes the even bits.
fn encode(ranges: Ranges, lon: f64, lat: f64, step: u8) -> Cell {
    let scale = (1u64 << step) as f64;
    let lat_offset = (lat - ranges.lat.0) / (ranges.lat.1 - ranges.lat.0) * scale;
    let lon_offset = (lon - ranges.lon.0) / (ranges.lon.1 - ranges.lon.0) * scale;
    Cell { bits: interleave(lat_offset as u32, lon_offset as u32), step }
}

/// The sides of a cell (`geohashDecode`).
fn decode(ranges: Ranges, cell: Cell) -> Area {
    let (lat, lon) = deinterleave(cell.bits);
    let scale = (1u64 << cell.step) as f64;
    let side = |low: u32, (min, max): (f64, f64)| {
        let size = max - min;
        (
            contracted(f64::from(low) / scale, size, min),
            contracted(f64::from(low.wrapping_add(1)) / scale, size, min),
        )
    };
    Area { lon: side(lon, ranges.lon), lat: side(lat, ranges.lat) }
}

/// `(uint64_t)score`, as the CPU Redis is built for converts a double that
/// may not fit: AArch64 clamps it, x86-64 wraps a negative one and answers
/// 2^63 or 0 past the ends. Only a score no `GEOADD` wrote gets that far.
fn score_bits(score: f64) -> u64 {
    if cfg!(target_arch = "x86_64") {
        const TWO_63: f64 = 9_223_372_036_854_775_808.0;
        if score < TWO_63 {
            signed_bits(score) as u64
        } else {
            (signed_bits(score - TWO_63) as u64) ^ (1 << 63)
        }
    } else {
        score as u64
    }
}

/// `(long long)score`, likewise: x86-64 answers the lowest integer for any
/// double out of range.
fn signed_bits(score: f64) -> i64 {
    const TWO_63: f64 = 9_223_372_036_854_775_808.0;
    if cfg!(target_arch = "x86_64") && !(-TWO_63..TWO_63).contains(&score) {
        i64::MIN
    } else {
        score as i64
    }
}

/// The longitude and latitude a score stands for: the middle of its cell
/// (`decodeGeohash`).
fn position(score: f64) -> [f64; 2] {
    let area = decode(WORLD, Cell { bits: score_bits(score), step: STEP_MAX });
    [
        ((area.lon.0 + area.lon.1) / 2.0).clamp(LON_MIN, LON_MAX),
        ((area.lat.0 + area.lat.1) / 2.0).clamp(LAT_MIN, LAT_MAX),
    ]
}

/// The score of a cell: its bits, moved up to fill 52.
fn align(cell: Cell) -> u64 {
    cell.bits << (52 - u32::from(cell.step) * 2)
}

/// The score that stands for a position.
fn score_of(lon: f64, lat: f64) -> f64 {
    align(encode(WORLD, lon, lat, STEP_MAX)) as f64
}

/// Move a cell one place east (`d > 0`) or west (`d < 0`), wrapping around.
fn move_x(cell: &mut Cell, d: i8) {
    if d == 0 {
        return;
    }
    let shift = 64 - u32::from(cell.step) * 2;
    let mut x = cell.bits & 0xaaaa_aaaa_aaaa_aaaa;
    let y = cell.bits & 0x5555_5555_5555_5555;
    let zz = 0x5555_5555_5555_5555u64 >> shift;
    if d > 0 {
        x = x.wrapping_add(zz + 1);
    } else {
        x |= zz;
        x = x.wrapping_sub(zz + 1);
    }
    x &= 0xaaaa_aaaa_aaaa_aaaa >> shift;
    cell.bits = x | y;
}

/// Move a cell one place north (`d > 0`) or south (`d < 0`).
fn move_y(cell: &mut Cell, d: i8) {
    if d == 0 {
        return;
    }
    let shift = 64 - u32::from(cell.step) * 2;
    let x = cell.bits & 0xaaaa_aaaa_aaaa_aaaa;
    let mut y = cell.bits & 0x5555_5555_5555_5555;
    let zz = 0xaaaa_aaaa_aaaa_aaaau64 >> shift;
    if d > 0 {
        y = y.wrapping_add(zz + 1);
    } else {
        y |= zz;
        y = y.wrapping_sub(zz + 1);
    }
    y &= 0x5555_5555_5555_5555 >> shift;
    cell.bits = x | y;
}

fn moved(cell: Cell, dx: i8, dy: i8) -> Cell {
    let mut cell = cell;
    move_x(&mut cell, dx);
    move_y(&mut cell, dy);
    cell
}

// ---------------------------------------------------------------------------
// Distances
// ---------------------------------------------------------------------------

/// The distance in metres between two points on one meridian, as the
/// stand-alone `geohashGetLatDistance` computes it.
fn lat_distance(lat1: f64, lat2: f64) -> f64 {
    EARTH_RADIUS * contracted(lat2, D_R, -(lat1 * D_R)).abs()
}

/// The great-circle distance in metres between two points
/// (`geohashGetDistance`, haversine).
fn distance(lon1: f64, lat1: f64, lon2: f64, lat2: f64) -> f64 {
    let v = (contracted(-lon1, D_R, lon2 * D_R) / 2.0).sin();
    let lat1r = lat1 * D_R;
    let lat2r = lat2 * D_R;
    // On one meridian the arc is just the difference in latitude.
    if v == 0.0 {
        return EARTH_RADIUS * (lat2r - lat1r).abs();
    }
    let u = ((lat2r - lat1r) / 2.0).sin();
    let a = contracted(u, u, lat1r.cos() * lat2r.cos() * v * v);
    2.0 * EARTH_RADIUS * a.sqrt().asin()
}

/// The area a search covers.
#[derive(Clone, Copy, Default)]
struct Shape {
    /// A box of `width` by `height`, rather than a circle of `radius`.
    rectangle: bool,
    /// The centre: longitude, latitude.
    xy: [f64; 2],
    /// Metres in one of the unit the sizes are given in.
    conversion: f64,
    radius: f64,
    width: f64,
    height: f64,
}

impl Shape {
    /// The distance in metres from the centre to a point, if the point is
    /// inside the shape.
    fn distance_within(&self, [lon, lat]: [f64; 2]) -> Option<f64> {
        let [x, y] = self.xy;
        if self.rectangle {
            // Inside when no further north or south than half the height,
            // and no further east or west, along its own parallel, than
            // half the width.
            if lat_distance(lat, y) > self.height * self.conversion / 2.0 {
                return None;
            }
            if distance(lon, lat, x, lat) > self.width * self.conversion / 2.0 {
                return None;
            }
            Some(distance(x, y, lon, lat))
        } else {
            let found = distance(x, y, lon, lat);
            (found <= self.radius * self.conversion || found.is_nan()).then_some(found)
        }
    }

    /// The box around the shape: lowest longitude and latitude, then the
    /// highest (`geohashBoundingBox`).
    fn bounds(&self) -> [f64; 4] {
        let [lon, lat] = self.xy;
        let (height, width) = if self.rectangle {
            (self.conversion * (self.height / 2.0), self.conversion * (self.width / 2.0))
        } else {
            (self.conversion * self.radius, self.conversion * self.radius)
        };
        let lat_delta = height / EARTH_RADIUS / D_R;
        // Meridians close in towards the poles, so the side nearer the pole
        // spans more degrees.
        let lon_delta = if lat < 0.0 {
            width / EARTH_RADIUS / ((lat - lat_delta) * D_R).cos() / D_R
        } else {
            width / EARTH_RADIUS / ((lat + lat_delta) * D_R).cos() / D_R
        };
        [lon - lon_delta, lat - lat_delta, lon + lon_delta, lat + lat_delta]
    }

    /// The cells to search: the one holding the centre, then its neighbours
    /// north, south, east, west, north-east, north-west, south-east and
    /// south-west, with those the shape cannot reach zeroed
    /// (`geohashCalculateAreasByShapeWGS84`).
    fn cells(&self) -> [Cell; 9] {
        let [min_lon, min_lat, max_lon, max_lat] = self.bounds();
        let [lon, lat] = self.xy;
        let reach = if self.rectangle {
            // From the centre to a corner.
            let (half_width, half_height) = (self.width / 2.0, self.height / 2.0);
            contracted(half_width, half_width, half_height * half_height).sqrt()
        } else {
            self.radius
        };
        let mut steps = estimate_steps(reach * self.conversion, lat);
        let mut centre = encode(WORLD, lon, lat, steps);

        // Near an edge of its cell the centre may be closer to the far side
        // of a neighbour than the shape reaches: use larger cells then.
        let north = decode(WORLD, moved(centre, 0, 1));
        let south = decode(WORLD, moved(centre, 0, -1));
        let east = decode(WORLD, moved(centre, 1, 0));
        let west = decode(WORLD, moved(centre, -1, 0));
        let too_small = north.lat.1 < max_lat
            || south.lat.0 > min_lat
            || east.lon.1 < max_lon
            || west.lon.0 > min_lon;
        if steps > 1 && too_small {
            steps -= 1;
            centre = encode(WORLD, lon, lat, steps);
        }

        let mut cells = [
            centre,
            moved(centre, 0, 1),
            moved(centre, 0, -1),
            moved(centre, 1, 0),
            moved(centre, -1, 0),
            moved(centre, 1, 1),
            moved(centre, -1, 1),
            moved(centre, 1, -1),
            moved(centre, -1, -1),
        ];
        const N: usize = 1;
        const S: usize = 2;
        const E: usize = 3;
        const W: usize = 4;
        const NE: usize = 5;
        const NW: usize = 6;
        const SE: usize = 7;
        const SW: usize = 8;
        // Drop the neighbours on a side where the centre cell already
        // passes the box.
        if steps >= 2 {
            let area = decode(WORLD, centre);
            let mut zero = |which: [usize; 3]| {
                for index in which {
                    cells[index] = Cell::default();
                }
            };
            if area.lat.0 < min_lat {
                zero([S, SW, SE]);
            }
            if area.lat.1 > max_lat {
                zero([N, NE, NW]);
            }
            if area.lon.0 < min_lon {
                zero([W, SW, NW]);
            }
            if area.lon.1 > max_lon {
                zero([E, SE, NE]);
            }
        }
        cells
    }
}

/// How many bits of each coordinate the cells of a search should have, so
/// that nine of them cover a circle of `range_meters`
/// (`geohashEstimateStepsByRadius`).
fn estimate_steps(mut range_meters: f64, lat: f64) -> u8 {
    if range_meters == 0.0 {
        return STEP_MAX;
    }
    let mut step = 1i32;
    while range_meters < MERCATOR_MAX {
        range_meters *= 2.0;
        step += 1;
    }
    step -= 2;
    // Cells are narrower towards the poles.
    if !(-66.0..=66.0).contains(&lat) {
        step -= 1;
        if !(-80.0..=80.0).contains(&lat) {
            step -= 1;
        }
    }
    step.clamp(1, i32::from(STEP_MAX)) as u8
}

/// One member a search found.
struct Point {
    member: Bytes,
    /// Metres from the centre of the search.
    dist: f64,
    score: f64,
    xy: [f64; 2],
}

/// Collect the members of `zset` inside `shape`, at most `limit` of them if
/// it is not zero, in the order Redis finds them: cell by cell, by score
/// within a cell (`membersOfAllNeighbors`).
fn members_within(zset: &ZSet, shape: &Shape, limit: usize) -> Vec<Point> {
    let cells = shape.cells();
    let mut found = Vec::new();
    let full = |found: &Vec<Point>| limit != 0 && found.len() >= limit;
    let mut last_processed = 0;
    for (index, cell) in cells.iter().enumerate() {
        if cell.is_zero() {
            continue;
        }
        // With very large cells two neighbours can be the same cell. Redis
        // compares with the last cell searched, but not when that was the
        // centre.
        if last_processed != 0 && *cell == cells[last_processed] {
            continue;
        }
        if full(&found) {
            break;
        }
        // The scores of the cell: every score that starts with its bits.
        let min = align(*cell) as f64;
        let max = align(Cell { bits: cell.bits.wrapping_add(1), step: cell.step }) as f64;
        let range = zset.range(zset.count_below(min, false), zset.count_below(max, false));
        for (member, score) in range {
            let xy = position(score);
            if let Some(dist) = shape.distance_within(xy) {
                found.push(Point { member: member.clone(), dist, score, xy });
            }
            if full(&found) {
                break;
            }
        }
        last_processed = index;
    }
    found
}

// ---------------------------------------------------------------------------
// Arguments and replies
// ---------------------------------------------------------------------------

fn is_word(arg: &[u8], word: &str) -> bool {
    c_str(arg).eq_ignore_ascii_case(word.as_bytes())
}

/// A longitude and a latitude, in range.
fn parse_lon_lat(lon: &[u8], lat: &[u8]) -> Result<[f64; 2], Resp> {
    let lon = parse_score(lon).ok_or_else(|| Resp::error(NOT_FLOAT))?;
    let lat = parse_score(lat).ok_or_else(|| Resp::error(NOT_FLOAT))?;
    if !(LON_MIN..=LON_MAX).contains(&lon) || !(LAT_MIN..=LAT_MAX).contains(&lat) {
        return Err(Resp::error(format!(
            "ERR invalid longitude,latitude pair {lon:.6},{lat:.6}"
        )));
    }
    Ok([lon, lat])
}

/// Metres in one of a unit.
fn parse_unit(unit: &[u8]) -> Result<f64, Resp> {
    if is_word(unit, "m") {
        Ok(1.0)
    } else if is_word(unit, "km") {
        Ok(1000.0)
    } else if is_word(unit, "ft") {
        Ok(0.3048)
    } else if is_word(unit, "mi") {
        Ok(1609.34)
    } else {
        Err(Resp::error("ERR unsupported unit provided. please use M, KM, FT, MI"))
    }
}

/// A size that must be a number, with the error to give when it is not.
fn parse_size(text: &[u8], error: &str) -> Result<f64, Resp> {
    parse_score(text).ok_or_else(|| Resp::error(error))
}

/// `radius unit`: the radius, and the metres in one of the unit.
fn parse_radius(radius: &[u8], unit: &[u8]) -> Result<(f64, f64), Resp> {
    let radius = parse_size(radius, "ERR need numeric radius")?;
    if radius < 0.0 {
        return Err(Resp::error("ERR radius cannot be negative"));
    }
    Ok((radius, parse_unit(unit)?))
}

/// A distance with four decimals (`fixedpoint_d2string`).
fn distance_bulk(distance: f64) -> Resp {
    let scaled = (distance * 10000.0).round_ties_even() as i64;
    let sign = if scaled < 0 { "-" } else { "" };
    let scaled = scaled.unsigned_abs();
    Resp::bulk(format!("{sign}{}.{:04}", scaled / 10000, scaled % 10000))
}

fn coordinates(xy: [f64; 2]) -> Resp {
    let double = |coordinate: f64| Resp::Double(Bytes::from(format_score(coordinate)));
    Resp::Array(vec![double(xy[0]), double(xy[1])])
}

/// The sorted set under `key`: `Ok(None)` if the key is missing, an error if
/// it holds another type.
fn read_zset<'a>(shard: &'a mut Shard, key: &[u8], now: u64) -> Result<Option<&'a ZSet>, Resp> {
    match shard.get(key, now) {
        None => Ok(None),
        Some(ValueRef::ZSet(zset)) => Ok(Some(zset)),
        Some(_) => Err(Resp::error(WRONG_TYPE)),
    }
}

// ---------------------------------------------------------------------------
// GEOADD, GEOPOS, GEOHASH, GEODIST
// ---------------------------------------------------------------------------

/// `GEOADD key [NX|XX] [CH] longitude latitude member [...]`: a `ZADD` of
/// each member with the geohash of its position as the score.
fn geoadd(store: &Store, args: &[Bytes], now: u64) -> Reply {
    if args.len() < 4 {
        return Err(wrong_arity("geoadd"));
    }
    let key = &args[0];
    let (mut nx, mut xx, mut ch) = (false, false, false);
    let mut first = 1;
    for option in &args[1..] {
        if is_word(option, "nx") {
            nx = true;
        } else if is_word(option, "xx") {
            xx = true;
        } else if is_word(option, "ch") {
            ch = true;
        } else {
            break;
        }
        first += 1;
    }
    let triples = &args[first..];
    if triples.is_empty() || !triples.len().is_multiple_of(3) || (xx && nx) {
        return Err(Resp::error(SYNTAX));
    }
    // Every position is checked before anything is changed.
    let scores = triples
        .chunks_exact(3)
        .map(|triple| parse_lon_lat(&triple[0], &triple[1]).map(|[lon, lat]| score_of(lon, lat)))
        .collect::<Result<Vec<f64>, Resp>>()?;

    let mut shard = store.lock(key);
    let missing = read_zset(&mut shard, key, now)?.is_none();
    if missing && xx {
        // Nothing can be added, so do not create the key.
        return Ok(Resp::Integer(0));
    }
    let Value::ZSet(zset) = shard.get_or_insert_with(key, now, || Value::ZSet(Box::new(ZSet::new()))) else {
        return Err(Resp::error(WRONG_TYPE));
    };
    let (mut added, mut updated) = (0i64, 0i64);
    for (triple, &score) in triples.chunks_exact(3).zip(&scores) {
        let member = &triple[2];
        match zset.score(member) {
            Some(_) if nx => {}
            Some(old) => {
                if old != score {
                    // An existing member keeps its stored name, so this
                    // handle is not kept and need not be copied.
                    zset.insert(member.clone(), score);
                    updated += 1;
                }
            }
            None if xx => {}
            None => {
                zset.insert(owned(member), score);
                added += 1;
            }
        }
    }
    if added + updated > 0 {
        shard.mark_changed();
    }
    Ok(Resp::Integer(if ch { added + updated } else { added }))
}

/// `GEOPOS key [member ...]`: longitude and latitude of each member, a null
/// array for one that is missing.
fn geopos(store: &Store, args: &[Bytes], now: u64) -> Reply {
    let [key, members @ ..] = args else {
        return Err(wrong_arity("geopos"));
    };
    let mut shard = store.lock(key);
    let zset = read_zset(&mut shard, key, now)?;
    Ok(Resp::Array(
        members
            .iter()
            .map(|member| match zset.and_then(|zset| zset.score(member)) {
                Some(score) => coordinates(position(score)),
                None => Resp::NullArray,
            })
            .collect(),
    ))
}

/// `GEOHASH key [member ...]`: the standard 11-character geohash of each
/// member, null for one that is missing.
fn geohash(store: &Store, args: &[Bytes], now: u64) -> Reply {
    const ALPHABET: &[u8; 32] = b"0123456789bcdefghjkmnpqrstuvwxyz";
    // The standard geohash divides latitudes from pole to pole, a score
    // only the ones it can hold: decode the score and encode it again.
    const STANDARD: Ranges = Ranges { lon: (LON_MIN, LON_MAX), lat: (-90.0, 90.0) };
    let [key, members @ ..] = args else {
        return Err(wrong_arity("geohash"));
    };
    let mut shard = store.lock(key);
    let zset = read_zset(&mut shard, key, now)?;
    Ok(Resp::Array(
        members
            .iter()
            .map(|member| match zset.and_then(|zset| zset.score(member)) {
                Some(score) => {
                    let [lon, lat] = position(score);
                    let bits = encode(STANDARD, lon, lat, STEP_MAX).bits;
                    let mut text = [b'0'; 11];
                    // 52 bits make ten characters; the eleventh is always 0.
                    for (at, letter) in text[..10].iter_mut().enumerate() {
                        *letter = ALPHABET[(bits >> (52 - (at + 1) * 5) & 0x1f) as usize];
                    }
                    Resp::Bulk(Bytes::copy_from_slice(&text))
                }
                None => Resp::Null,
            })
            .collect(),
    ))
}

/// `GEODIST key member1 member2 [M|KM|FT|MI]`: the distance between two
/// members, null if either is missing.
fn geodist(store: &Store, args: &[Bytes], now: u64) -> Reply {
    let (key, first, second, unit) = match args {
        [key, first, second] => (key, first, second, None),
        [key, first, second, unit] => (key, first, second, Some(unit)),
        [_, _, _, _, _, ..] => return Err(Resp::error(SYNTAX)),
        _ => return Err(wrong_arity("geodist")),
    };
    let to_meter = match unit {
        Some(unit) => parse_unit(unit)?,
        None => 1.0,
    };
    let mut shard = store.lock(key);
    let Some(zset) = read_zset(&mut shard, key, now)? else {
        return Ok(Resp::Null);
    };
    let (Some(first), Some(second)) = (zset.score(first), zset.score(second)) else {
        return Ok(Resp::Null);
    };
    let ([lon1, lat1], [lon2, lat2]) = (position(first), position(second));
    Ok(distance_bulk(distance(lon1, lat1, lon2, lat2) / to_meter))
}

// ---------------------------------------------------------------------------
// Searches
// ---------------------------------------------------------------------------

/// What tells the six search commands apart.
struct Variant {
    /// For the arity error.
    name: &'static str,
    /// As the "exactly one of" errors name the command. Redis repeats the
    /// name as the client typed it; only the upper-cased name reaches here.
    shown: &'static str,
    /// Fewest arguments after the name.
    min_args: usize,
    /// GEORADIUS: the centre is `longitude latitude`, then `radius unit`.
    by_coords: bool,
    /// GEORADIUSBYMEMBER: the centre is a member, then `radius unit`.
    by_member: bool,
    /// GEOSEARCH and GEOSEARCHSTORE: FROM... and BY... options.
    geosearch: bool,
    /// GEOSEARCHSTORE: the first argument is the destination.
    geosearchstore: bool,
    /// Whether `STORE key` and `STOREDIST key` are options.
    store_options: bool,
}

const fn variant(name: &'static str, shown: &'static str, min_args: usize) -> Variant {
    Variant {
        name,
        shown,
        min_args,
        by_coords: false,
        by_member: false,
        geosearch: false,
        geosearchstore: false,
        store_options: false,
    }
}

const GEORADIUS: Variant =
    Variant { by_coords: true, store_options: true, ..variant("georadius", "GEORADIUS", 5) };
const GEORADIUS_RO: Variant =
    Variant { by_coords: true, ..variant("georadius_ro", "GEORADIUS_RO", 5) };
const GEORADIUSBYMEMBER: Variant = Variant {
    by_member: true,
    store_options: true,
    ..variant("georadiusbymember", "GEORADIUSBYMEMBER", 4)
};
const GEORADIUSBYMEMBER_RO: Variant =
    Variant { by_member: true, ..variant("georadiusbymember_ro", "GEORADIUSBYMEMBER_RO", 4) };
const GEOSEARCH: Variant = Variant { geosearch: true, ..variant("geosearch", "GEOSEARCH", 6) };
const GEOSEARCHSTORE: Variant = Variant {
    geosearch: true,
    geosearchstore: true,
    ..variant("geosearchstore", "GEOSEARCHSTORE", 7)
};

#[derive(Clone, Copy, PartialEq)]
enum Sort {
    None,
    Asc,
    Desc,
}

/// A search command, parsed.
struct Query<'a> {
    shape: Shape,
    with_dist: bool,
    with_hash: bool,
    with_coord: bool,
    sort: Sort,
    /// Stop at the first `count` members found, not the nearest.
    any: bool,
    /// Most members to return; 0 for all.
    count: usize,
    /// Where to store the result instead of replying with it.
    store_key: Option<&'a Bytes>,
    /// Store distances as the scores, rather than the geohashes.
    store_dist: bool,
}

/// The shards a search needs: one for a search that only reads, or every
/// shard of the source and the keys it may store to, taken together.
enum Guard<'a> {
    One(ShardGuard<'a>),
    Many(Locked<'a>),
}

impl Guard<'_> {
    fn shard(&mut self, key: &[u8]) -> &mut Shard {
        match self {
            Guard::One(shard) => shard,
            Guard::Many(locked) => locked.shard(key),
        }
    }
}

/// The keys `STORE` and `STOREDIST` options name, found the way the option
/// parser will walk the arguments. It may list a key a later error keeps
/// from being used; locking one more shard is harmless.
fn store_keys(options: &[Bytes]) -> Vec<&Bytes> {
    let mut keys = Vec::new();
    let mut at = 0;
    while at < options.len() {
        let option = &options[at];
        let has_next = at + 1 < options.len();
        if (is_word(option, "store") || is_word(option, "storedist")) && has_next {
            keys.push(&options[at + 1]);
            at += 1;
        } else if is_word(option, "count") && has_next {
            at += 1;
        }
        at += 1;
    }
    keys
}

/// Every search command (`georadiusGeneric`).
fn search(store: &Store, args: &[Bytes], now: u64, variant: &Variant) -> Reply {
    if args.len() < variant.min_args {
        return Err(wrong_arity(variant.name));
    }
    let (source, rest) = if variant.geosearchstore { (&args[1], &args[2..]) } else { (&args[0], &args[1..]) };
    // Every shard is taken before anything is read.
    let mut guard = if variant.geosearchstore {
        Guard::Many(store.lock_many(&[source, &args[0]]))
    } else {
        let options = if variant.by_coords { &rest[4..] } else { &rest[3..] };
        let mut keys = if variant.store_options { store_keys(options) } else { Vec::new() };
        if keys.is_empty() {
            Guard::One(store.lock(source))
        } else {
            keys.push(source);
            Guard::Many(store.lock_many(&keys))
        }
    };

    // Read: parse against the source, then search it.
    let zset = read_zset(guard.shard(source), source, now)?;
    let mut query = parse_query(variant, args, rest, zset)?;
    let found = match zset {
        Some(zset) => {
            // COUNT asks for the nearest, which needs an order, unless ANY
            // says any will do.
            if query.count != 0 && query.sort == Sort::None && !query.any {
                query.sort = Sort::Asc;
            }
            let limit = if query.any { query.count } else { 0 };
            let mut found = members_within(zset, &query.shape, limit);
            let returned = if query.count == 0 { found.len() } else { found.len().min(query.count) };
            if query.sort != Sort::None {
                let order = |a: &Point, b: &Point| {
                    let order = a.dist.partial_cmp(&b.dist).unwrap_or(std::cmp::Ordering::Equal);
                    if query.sort == Sort::Desc { order.reverse() } else { order }
                };
                // Only the members returned need to be in order.
                if returned < found.len() && returned > 0 {
                    found.select_nth_unstable_by(returned - 1, order);
                    found.truncate(returned);
                }
                found.sort_by(order);
            }
            found.truncate(returned);
            Some(found)
        }
        None => None,
    };

    let conversion = query.shape.conversion;
    let Some(store_key) = query.store_key else {
        let Some(found) = found else {
            return Ok(Resp::Array(Vec::new()));
        };
        let plain = !(query.with_dist || query.with_hash || query.with_coord);
        return Ok(Resp::Array(
            found
                .into_iter()
                .map(|point| {
                    if plain {
                        return Resp::Bulk(point.member);
                    }
                    let mut item = Vec::with_capacity(4);
                    item.push(Resp::Bulk(point.member));
                    if query.with_dist {
                        item.push(distance_bulk(point.dist / conversion));
                    }
                    if query.with_hash {
                        item.push(Resp::Integer(signed_bits(point.score)));
                    }
                    if query.with_coord {
                        item.push(coordinates(point.xy));
                    }
                    Resp::Array(item)
                })
                .collect(),
        ));
    };

    // Write: the result replaces whatever the destination held, expiry
    // included; an empty result deletes it.
    let found = found.unwrap_or_default();
    let stored = found.len() as i64;
    let shard = guard.shard(store_key);
    if found.is_empty() {
        shard.delete(store_key, now);
    } else {
        let mut result = ZSet::new();
        for point in found {
            let score = if query.store_dist { point.dist / conversion } else { point.score };
            // Members come from the source set, which owns them.
            result.insert(point.member, score);
        }
        shard.settle_expired(store_key, now);
        shard.set(store_key, Value::ZSet(Box::new(result)), None);
    }
    Ok(Resp::Integer(stored))
}

/// Parse a search command in the order Redis does, so that the first error
/// is the one Redis reports. `rest` is what follows the source key; `zset`
/// is the source, if the key exists.
fn parse_query<'a>(
    variant: &Variant,
    args: &'a [Bytes],
    rest: &'a [Bytes],
    zset: Option<&ZSet>,
) -> Result<Query<'a>, Resp> {
    let mut shape = Shape::default();
    let mut store_key = None;
    let options = if variant.by_coords {
        shape.xy = parse_lon_lat(&rest[0], &rest[1])?;
        (shape.radius, shape.conversion) = parse_radius(&rest[2], &rest[3])?;
        &rest[4..]
    } else if variant.by_member {
        // Without a source the member and the radius are not even read: the
        // options still decide what the reply is.
        if let Some(zset) = zset {
            let score = zset.score(&rest[0]).ok_or_else(|| Resp::error(BAD_MEMBER))?;
            shape.xy = position(score);
            (shape.radius, shape.conversion) = parse_radius(&rest[1], &rest[2])?;
        }
        &rest[3..]
    } else {
        if variant.geosearchstore {
            store_key = Some(&args[0]);
        }
        rest
    };

    let (mut with_dist, mut with_hash, mut with_coord) = (false, false, false);
    let (mut from_member, mut from_lonlat, mut by_radius, mut by_box) = (false, false, false, false);
    let mut sort = Sort::None;
    let mut any = false;
    let mut count = 0i64;
    let mut store_dist = false;
    let mut at = 0;
    while at < options.len() {
        let option = &options[at];
        // How many arguments follow this one.
        let after = options.len() - at - 1;
        if is_word(option, "withdist") {
            with_dist = true;
        } else if is_word(option, "withhash") {
            with_hash = true;
        } else if is_word(option, "withcoord") {
            with_coord = true;
        } else if is_word(option, "any") {
            any = true;
        } else if is_word(option, "asc") {
            sort = Sort::Asc;
        } else if is_word(option, "desc") {
            sort = Sort::Desc;
        } else if is_word(option, "count") && after >= 1 {
            count = parse_i64(&options[at + 1]).ok_or_else(|| Resp::error(NOT_INTEGER))?;
            if count <= 0 {
                return Err(Resp::error("ERR COUNT must be > 0"));
            }
            at += 1;
        } else if is_word(option, "store") && after >= 1 && variant.store_options {
            store_key = Some(&options[at + 1]);
            store_dist = false;
            at += 1;
        } else if is_word(option, "storedist") && after >= 1 && variant.store_options {
            store_key = Some(&options[at + 1]);
            store_dist = true;
            at += 1;
        } else if is_word(option, "storedist") && variant.geosearchstore {
            store_dist = true;
        } else if is_word(option, "frommember") && after >= 1 && variant.geosearch && !from_lonlat {
            // Without a source there is no member to look up; the reply is
            // decided once the options are read.
            if let Some(zset) = zset {
                let score = zset.score(&options[at + 1]).ok_or_else(|| Resp::error(BAD_MEMBER))?;
                shape.xy = position(score);
            }
            from_member = true;
            at += 1;
        } else if is_word(option, "fromlonlat") && after >= 2 && variant.geosearch && !from_member {
            shape.xy = parse_lon_lat(&options[at + 1], &options[at + 2])?;
            from_lonlat = true;
            at += 2;
        } else if is_word(option, "byradius") && after >= 2 && variant.geosearch && !by_box {
            (shape.radius, shape.conversion) = parse_radius(&options[at + 1], &options[at + 2])?;
            shape.rectangle = false;
            by_radius = true;
            at += 2;
        } else if is_word(option, "bybox") && after >= 3 && variant.geosearch && !by_radius {
            let width = parse_size(&options[at + 1], "ERR need numeric width")?;
            let height = parse_size(&options[at + 2], "ERR need numeric height")?;
            if height < 0.0 || width < 0.0 {
                return Err(Resp::error("ERR height or width cannot be negative"));
            }
            (shape.width, shape.height) = (width, height);
            shape.conversion = parse_unit(&options[at + 3])?;
            shape.rectangle = true;
            by_box = true;
            at += 3;
        } else {
            return Err(Resp::error(SYNTAX));
        }
        at += 1;
    }

    if store_key.is_some() && (with_dist || with_hash || with_coord) {
        let what = if variant.geosearchstore { "GEOSEARCHSTORE" } else { "STORE option in GEORADIUS" };
        return Err(Resp::error(format!(
            "ERR {what} is not compatible with WITHDIST, WITHHASH and WITHCOORD options"
        )));
    }
    if variant.geosearch && !(from_member || from_lonlat) {
        return Err(Resp::error(format!(
            "ERR exactly one of FROMMEMBER or FROMLONLAT can be specified for {}",
            variant.shown
        )));
    }
    if variant.geosearch && !(by_radius || by_box) {
        return Err(Resp::error(format!(
            "ERR exactly one of BYRADIUS and BYBOX can be specified for {}",
            variant.shown
        )));
    }
    if any && count == 0 {
        return Err(Resp::error("ERR the ANY argument requires COUNT argument"));
    }
    Ok(Query {
        shape,
        with_dist,
        with_hash,
        with_coord,
        sort,
        any,
        count: usize::try_from(count).unwrap_or(usize::MAX),
        store_key,
        store_dist,
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::commands::testutil::{bulk, bulks, engine, is_error, run, run_at, NOW};
    use crate::engine::Engine;

    const SICILY: &str = "GEOADD g 13.361389 38.115556 Palermo 15.087269 37.502669 Catania \
                          2.349014 48.864716 Paris 12.496365 41.902782 Rome \
                          13.583333 37.316667 Agrigento";

    fn sicily() -> Engine {
        let e = engine();
        assert_eq!(run(&e, SICILY), Resp::Integer(5));
        e
    }

    fn error(reply: Resp) -> String {
        match reply {
            Resp::Error(text) => String::from_utf8_lossy(&text).into_owned(),
            other => panic!("expected an error, got {other:?}"),
        }
    }

    fn items(reply: Resp) -> Vec<Resp> {
        match reply {
            Resp::Array(items) => items,
            other => panic!("expected an array, got {other:?}"),
        }
    }

    fn text(reply: &Resp) -> String {
        match reply {
            Resp::Bulk(text) => String::from_utf8_lossy(text).into_owned(),
            other => panic!("expected a bulk string, got {other:?}"),
        }
    }

    fn number(reply: &Resp) -> f64 {
        text(reply).parse().unwrap()
    }

    /// The names a search replied with, in order.
    fn names(reply: Resp) -> Vec<String> {
        items(reply).iter().map(text).collect()
    }

    /// `(name, distance)` of each item of a `WITHDIST` reply.
    fn with_dist(reply: Resp) -> Vec<(String, f64)> {
        items(reply)
            .into_iter()
            .map(|item| {
                let item = items(item);
                (text(&item[0]), number(&item[1]))
            })
            .collect()
    }

    /// Whether running `line` changes the store, as the journal judges it.
    fn changes(e: &Engine, key: &str, line: &str) -> bool {
        e.store().lock(key.as_bytes()).take_changed();
        run(e, line);
        e.store().lock(key.as_bytes()).take_changed()
    }

    fn close(a: f64, b: f64) -> bool {
        (a - b).abs() <= 1e-9 * a.abs().max(b.abs()).max(1.0)
    }

    #[test]
    fn bits_interleave_and_come_apart() {
        assert_eq!(interleave(0, 0), 0);
        assert_eq!(interleave(1, 0), 1);
        assert_eq!(interleave(0, 1), 2);
        assert_eq!(interleave(u32::MAX, 0), 0x5555_5555_5555_5555);
        assert_eq!(interleave(0, u32::MAX), 0xaaaa_aaaa_aaaa_aaaa);
        for (x, y) in [(0x1234_5678, 0x9abc_def0), (1 << 26, 3), (u32::MAX, u32::MAX)] {
            assert_eq!(deinterleave(interleave(x, y)), (x, y));
        }
    }

    #[test]
    fn positions_encode_to_the_scores_redis_stores() {
        // Read from the reference with ZSCORE after GEOADD.
        for (lon, lat, score) in [
            (13.361389, 38.115556, 3479099956230698u64),
            (15.087269, 37.502669, 3479447370796909),
            (2.349014, 48.864716, 3663832805879806),
            (13.583333, 37.316667, 3479030013248308),
            (16.0, 2.0, 3387537348142977),
            (1.0, 85.05112878, 6755436527093922),
            (180.0, -85.05112878, 9007199254740992),
            (-180.0, 85.05112878, 4503599627370496),
            (-180.0, -85.05112878, 0),
        ] {
            assert_eq!(score_of(lon, lat), score as f64, "{lon} {lat}");
        }
    }

    #[test]
    fn scores_decode_to_the_middle_of_their_cell() {
        for (lon, lat) in [(13.361389, 38.115556), (-122.4194, 37.7749), (0.0, 0.0), (179.9, -84.9)] {
            let [found_lon, found_lat] = position(score_of(lon, lat));
            // A cell is 360 / 2^26 degrees wide and 170.1 / 2^26 tall.
            assert!((found_lon - lon).abs() < 3e-6, "{lon}: {found_lon}");
            assert!((found_lat - lat).abs() < 2e-6, "{lat}: {found_lat}");
            // Decoding and encoding again lands in the same cell.
            assert_eq!(score_of(found_lon, found_lat), score_of(lon, lat));
        }
        // The corners clamp to the limits.
        assert_eq!(position(9007199254740992.0)[0], 180.0);
        assert_eq!(position(6755436527093922.0)[1], LAT_MAX);
        assert_eq!(position(0.0), position(0.5));
    }

    /// The digits depend on fused multiply-adds, which only the AArch64 build
    /// of Redis has; these are the reference's on that architecture.
    #[cfg(target_arch = "aarch64")]
    #[test]
    fn geopos_prints_the_digits_of_an_aarch64_redis() {
        let e = sicily();
        run(&e, "GEOADD edge 0x10 2 hex 1 85.05112878 top 180 -85.05112878 corner -180 85.05112878 corner2");
        let expected = [
            ("g Palermo", "13.361389338970184", "38.1155563954963"),
            ("g Catania", "15.087267458438873", "37.50266842333162"),
            ("g Paris", "2.3490116000175476", "48.8647157075015"),
            ("g Rome", "12.496366202831268", "41.90278213378984"),
            ("g Agrigento", "13.583331406116486", "37.316668049938166"),
            ("edge hex", "16.0000017285347", "2.0000001856465452"),
            ("edge top", "0.9999999403953552", "85.05112878"),
            ("edge corner", "180", "-85.05112751263943"),
            ("edge corner2", "-179.99999731779099", "85.05112878"),
        ];
        for (member, lon, lat) in expected {
            let reply = run(&e, &format!("GEOPOS {member}"));
            assert_eq!(reply, Resp::Array(vec![Resp::Array(vec![bulk(lon), bulk(lat)])]), "{member}");
        }
    }

    #[test]
    fn geopos() {
        let e = sicily();
        let reply = items(run(&e, "GEOPOS g Palermo nope Catania"));
        assert_eq!(reply.len(), 3);
        let palermo = items(reply[0].clone());
        assert!(close(number(&palermo[0]), 13.361389338970184));
        assert!(close(number(&palermo[1]), 38.1155563954963));
        assert_eq!(reply[1], Resp::NullArray);
        let catania = items(reply[2].clone());
        assert!(close(number(&catania[0]), 15.087267458438873));
        assert_eq!(run(&e, "GEOPOS g"), Resp::Array(vec![]));
        assert_eq!(run(&e, "GEOPOS missing"), Resp::Array(vec![]));
        assert_eq!(run(&e, "GEOPOS missing a b"), Resp::Array(vec![Resp::NullArray, Resp::NullArray]));
        run(&e, "SET str x");
        assert!(is_error(&run(&e, "GEOPOS str a"), WRONG_TYPE));
        assert_eq!(error(run(&e, "GEOPOS")), "ERR wrong number of arguments for 'geopos' command");
    }

    #[test]
    fn geohash() {
        let e = sicily();
        run(&e, "GEOADD g 1 85.05112878 top 180 -85.05112878 corner -180 85.05112878 corner2 0x10 2 hex");
        assert_eq!(
            run(&e, "GEOHASH g Palermo Catania Paris nope top corner corner2 hex"),
            Resp::Array(vec![
                bulk("sqc8b49rny0"),
                bulk("sqdtr74hyu0"),
                bulk("u09tvrw3xg0"),
                Resp::Null,
                bulk("up0eyg04tx0"),
                bulk("00bh0hbj200"),
                bulk("bp05b5048p0"),
                bulk("s277kh4fg50"),
            ])
        );
        assert_eq!(run(&e, "GEOHASH g"), Resp::Array(vec![]));
        assert_eq!(run(&e, "GEOHASH missing a"), Resp::Array(vec![Resp::Null]));
        run(&e, "SET str x");
        assert!(is_error(&run(&e, "GEOHASH str a"), WRONG_TYPE));
        assert_eq!(error(run(&e, "GEOHASH")), "ERR wrong number of arguments for 'geohash' command");
    }

    #[test]
    fn geodist() {
        let e = sicily();
        assert_eq!(run(&e, "GEODIST g Palermo Catania"), bulk("166274.1516"));
        assert_eq!(run(&e, "GEODIST g Palermo Catania m"), bulk("166274.1516"));
        assert_eq!(run(&e, "GEODIST g Palermo Catania km"), bulk("166.2742"));
        assert_eq!(run(&e, "GEODIST g Palermo Catania MI"), bulk("103.3182"));
        assert_eq!(run(&e, "GEODIST g Palermo Catania ft"), bulk("545518.8700"));
        assert_eq!(run(&e, "geodist g Catania Palermo Km"), bulk("166.2742"));
        assert_eq!(run(&e, "GEODIST g Palermo Palermo"), bulk("0.0000"));
        assert_eq!(run(&e, "GEODIST g Paris Rome km"), bulk("1106.3562"));
        assert_eq!(run(&e, "GEODIST g Palermo nope"), Resp::Null);
        assert_eq!(run(&e, "GEODIST g nope Palermo km"), Resp::Null);
        assert_eq!(run(&e, "GEODIST missing a b"), Resp::Null);
        // The unit is checked before the key, a fifth argument before both.
        let unit = "ERR unsupported unit provided. please use M, KM, FT, MI";
        assert_eq!(error(run(&e, "GEODIST g Palermo Catania yd")), unit);
        assert_eq!(error(run(&e, "GEODIST missing a b yd")), unit);
        assert_eq!(error(run(&e, "GEODIST g Palermo Catania km extra")), SYNTAX);
        assert_eq!(error(run(&e, "GEODIST g Palermo Catania yd extra")), SYNTAX);
        run(&e, "SET str x");
        assert!(is_error(&run(&e, "GEODIST str a b"), WRONG_TYPE));
        assert_eq!(error(run(&e, "GEODIST str a b yd")), unit);
        assert_eq!(error(run(&e, "GEODIST g a")), "ERR wrong number of arguments for 'geodist' command");
    }

    #[test]
    fn distances_print_with_four_decimals() {
        assert_eq!(distance_bulk(0.0), bulk("0.0000"));
        assert_eq!(distance_bulk(4.3e-11), bulk("0.0000"));
        assert_eq!(distance_bulk(0.00004), bulk("0.0000"));
        assert_eq!(distance_bulk(0.00006), bulk("0.0001"));
        assert_eq!(distance_bulk(0.775), bulk("0.7750"));
        assert_eq!(distance_bulk(1.0), bulk("1.0000"));
        assert_eq!(distance_bulk(166274.15156960033), bulk("166274.1516"));
        assert_eq!(distance_bulk(18919844.589123), bulk("18919844.5891"));
        // Halves round to the even digit, as llrint does.
        assert_eq!(distance_bulk(0.125 / 1000.0 * 10.0), bulk("0.0012"));
    }

    #[test]
    fn distances_are_haversine() {
        // A degree of latitude along a meridian, and of longitude along the
        // equator, are the same arc of the sphere.
        let degree = EARTH_RADIUS * D_R;
        assert!(close(distance(10.0, 0.0, 10.0, 1.0), degree));
        assert!(close(distance(0.0, 0.0, 1.0, 0.0), degree));
        assert!(close(lat_distance(20.0, 21.0), degree));
        assert!(close(distance(0.0, 0.0, 180.0, 0.0), EARTH_RADIUS * std::f64::consts::PI));
        // Symmetric, to the last few bits.
        let there = distance(13.361389, 38.115556, 15.087269, 37.502669);
        let back = distance(15.087269, 37.502669, 13.361389, 38.115556);
        assert!(close(there, back));
        assert!((there - 166274.26).abs() < 0.01, "{there}");
        // A point is, to within the rounding of one product, where it is.
        assert!(distance(13.361389, 38.115556, 13.361389, 38.115556) < 1e-9);
    }

    #[test]
    fn geoadd_adds_and_moves_members() {
        let e = engine();
        assert_eq!(run(&e, "GEOADD g 13.361389 38.115556 Palermo"), Resp::Integer(1));
        assert_eq!(run(&e, "GEOADD g 13.361389 38.115556 Palermo"), Resp::Integer(0));
        assert_eq!(run(&e, "TYPE g"), Resp::simple("zset"));
        assert_eq!(run(&e, "ZSCORE g Palermo"), bulk("3479099956230698"));
        assert_eq!(
            run(&e, "GEOADD g 15.087269 37.502669 Catania 13.361389 38.115556 Palermo"),
            Resp::Integer(1)
        );
        assert_eq!(run(&e, "ZRANGE g 0 -1"), bulks(&["Palermo", "Catania"]));
        // The last of several positions for one member wins.
        assert_eq!(run(&e, "GEOADD t 1 2 a 3 4 a"), Resp::Integer(1));
        assert_eq!(run(&e, "ZSCORE t a"), run(&e, "ZSCORE t a"));
        run(&e, "GEOADD u 3 4 a");
        assert_eq!(run(&e, "ZSCORE t a"), run(&e, "ZSCORE u a"));
        // Hexadecimal and exponents are numbers too.
        assert_eq!(run(&e, "GEOADD h 0x10 2e0 hex"), Resp::Integer(1));
        assert_eq!(run(&e, "ZSCORE h hex"), bulk("3387537348142977"));
    }

    #[test]
    fn geoadd_nx_xx_ch() {
        let e = engine();
        run(&e, "GEOADD g 1 2 a");
        let at_1_2 = run(&e, "ZSCORE g a");
        // NX never moves a member.
        assert_eq!(run(&e, "GEOADD g NX 3 4 a 5 6 b"), Resp::Integer(1));
        assert_eq!(run(&e, "ZSCORE g a"), at_1_2);
        // XX never adds one.
        assert_eq!(run(&e, "GEOADD g XX 3 4 a 7 8 c"), Resp::Integer(0));
        assert_ne!(run(&e, "ZSCORE g a"), at_1_2);
        assert_eq!(run(&e, "ZSCORE g c"), Resp::Null);
        // CH counts members moved as well as added.
        assert_eq!(run(&e, "GEOADD g CH 3 4 a"), Resp::Integer(0));
        assert_eq!(run(&e, "GEOADD g ch 9 10 a 11 12 d"), Resp::Integer(2));
        assert_eq!(run(&e, "GEOADD g xx CH 1 2 a 1 2 nope"), Resp::Integer(1));
        assert_eq!(run(&e, "GEOADD g CH 1 2 x 3 4 x 5 6 x"), Resp::Integer(3));
        assert_eq!(run(&e, "GEOADD g CH CH NX 1 2 y"), Resp::Integer(1));
        // XX on a missing key creates nothing.
        assert_eq!(run(&e, "GEOADD nokey XX 1 2 a"), Resp::Integer(0));
        assert_eq!(run(&e, "EXISTS nokey"), Resp::Integer(0));
    }

    #[test]
    fn geoadd_errors_in_redis_order() {
        let e = engine();
        run(&e, "SET str x");
        for line in [
            "GEOADD g NX XX 1 2 a",
            "GEOADD g nx 1 2",
            "GEOADD g NX CH CH",
            "GEOADD g NX 1 2 a 3",
            "GEOADD g GT 1 2 a",
            "GEOADD g XX NX CH",
            "GEOADD str NX XX 1 2 a",
        ] {
            assert_eq!(error(run(&e, line)), SYNTAX, "{line}");
        }
        for line in [
            "GEOADD g abc 2 x",
            "GEOADD g 1 abc x",
            "GEOADD g nan 2 x",
            "GEOADD g 1e400 2 x",
            "GEOADD g 1 2 ok abc 2 bad",
            "GEOADD g abc 2 bad 181 2 worse",
            "GEOADD str abc 2 a",
        ] {
            assert_eq!(error(run(&e, line)), NOT_FLOAT, "{line}");
        }
        for (line, pair) in [
            ("GEOADD g 181 2 x", "181.000000,2.000000"),
            ("GEOADD g -180.5 2 x", "-180.500000,2.000000"),
            ("GEOADD g 1 86 x", "1.000000,86.000000"),
            ("GEOADD g 1 -85.0511288 x", "1.000000,-85.051129"),
            ("GEOADD g inf 2 x", "inf,2.000000"),
            ("GEOADD g 1 -inf x", "1.000000,-inf"),
            ("GEOADD g 1 2 ok 181 2 bad", "181.000000,2.000000"),
            ("GEOADD g 181 2 bad abc 2 worse", "181.000000,2.000000"),
            ("GEOADD str 181 2 a", "181.000000,2.000000"),
        ] {
            let expected = format!("ERR invalid longitude,latitude pair {pair}");
            assert_eq!(error(run(&e, line)), expected, "{line}");
        }
        // One bad position and nothing is added.
        assert_eq!(run(&e, "EXISTS g"), Resp::Integer(0));
        assert!(is_error(&run(&e, "GEOADD str 1 2 a"), WRONG_TYPE));
        assert!(is_error(&run(&e, "GEOADD str XX 1 2 a"), WRONG_TYPE));
        for line in ["GEOADD", "GEOADD g", "GEOADD g 1 2", "GEOADD str 1 2"] {
            assert_eq!(error(run(&e, line)), "ERR wrong number of arguments for 'geoadd' command");
        }
    }

    #[test]
    fn only_real_changes_are_marked() {
        let e = engine();
        assert!(changes(&e, "g", "GEOADD g 1 2 a"));
        assert!(!changes(&e, "g", "GEOADD g 1 2 a"));
        assert!(!changes(&e, "g", "GEOADD g NX 3 4 a"));
        assert!(!changes(&e, "g", "GEOADD g XX 3 4 b"));
        assert!(!changes(&e, "g", "GEOADD g XX CH 1 2 a"));
        assert!(!changes(&e, "nokey", "GEOADD nokey XX 1 2 a"));
        assert!(!changes(&e, "g", "GEOADD g 181 2 a"));
        assert!(changes(&e, "g", "GEOADD g XX 3 4 a"));
        assert!(changes(&e, "g", "GEOADD g NX 3 4 b"));
        // Reads change nothing.
        for line in [
            "GEOPOS g a",
            "GEOHASH g a",
            "GEODIST g a b",
            "GEOSEARCH g FROMLONLAT 3 4 BYRADIUS 10 km",
            "GEORADIUS g 3 4 10 km",
            "GEORADIUS_RO g 3 4 10 km",
            "GEORADIUSBYMEMBER g a 10 km",
        ] {
            assert!(!changes(&e, "g", line), "{line}");
        }
        // A store changes its destination, and only that; an empty result
        // changes it only if there was something to delete.
        assert!(changes(&e, "d", "GEOSEARCHSTORE d g FROMLONLAT 3 4 BYRADIUS 10 km"));
        assert!(changes(&e, "d", "GEOSEARCHSTORE d g FROMLONLAT 100 4 BYRADIUS 10 km"));
        assert!(!changes(&e, "d", "GEOSEARCHSTORE d g FROMLONLAT 100 4 BYRADIUS 10 km"));
        assert!(!changes(&e, "d", "GEOSEARCHSTORE d missing FROMLONLAT 3 4 BYRADIUS 10 km"));
        assert!(!changes(&e, "d", "GEOSEARCHSTORE d g FROMLONLAT 3 4 BYRADIUS 10 yd"));
        assert!(!changes(&e, "d", "GEORADIUS g 3 4 10 km STORE d WITHDIST"));
    }

    #[test]
    fn search_by_radius() {
        let e = sicily();
        let from = "GEOSEARCH g FROMLONLAT 15 37 BYRADIUS 200 km";
        // Unsorted: in the order of the cells searched, then of the scores.
        assert_eq!(names(run(&e, from)), ["Agrigento", "Palermo", "Catania"]);
        assert_eq!(names(run(&e, &format!("{from} ASC"))), ["Catania", "Agrigento", "Palermo"]);
        assert_eq!(names(run(&e, &format!("{from} DESC"))), ["Palermo", "Agrigento", "Catania"]);
        let found = with_dist(run(&e, &format!("{from} ASC WITHDIST")));
        assert_eq!(found[0], ("Catania".to_string(), 56.4413));
        assert_eq!(found[1], ("Agrigento".to_string(), 130.4235));
        assert_eq!(found[2], ("Palermo".to_string(), 190.4424));
        // Every unit, in any case.
        for (size, unit, nearest) in [("200000", "m", 56441.2579), ("124.3", "MI", 35.0711), ("656168", "Ft", 185174.7306)] {
            let found = with_dist(run(&e, &format!("GEOSEARCH g FROMLONLAT 15 37 BYRADIUS {size} {unit} ASC WITHDIST")));
            assert_eq!(found.len(), 3, "{unit}");
            assert!((found[0].1 - nearest).abs() < 0.001, "{unit}: {}", found[0].1);
        }
        assert_eq!(names(run(&e, "geosearch g fromlonlat 15 37 byradius 56.5 km")), ["Catania"]);
        assert_eq!(run(&e, "GEOSEARCH g FROMLONLAT 15 37 BYRADIUS 56.4 km"), Resp::Array(vec![]));
        assert_eq!(run(&e, "GEOSEARCH g FROMLONLAT 15 37 BYRADIUS 0 km"), Resp::Array(vec![]));
        assert_eq!(run(&e, "GEOSEARCH g FROMLONLAT -100 -40 BYRADIUS 500 km"), Resp::Array(vec![]));
        // Wide enough for everything, sorted and not.
        assert_eq!(
            names(run(&e, "GEOSEARCH g FROMLONLAT 15 37 BYRADIUS 20000 km ASC")),
            ["Catania", "Agrigento", "Palermo", "Rome", "Paris"]
        );
        for radius in ["50000 km", "inf km", "1e300 m"] {
            assert_eq!(
                names(run(&e, &format!("GEOSEARCH g FROMLONLAT 15 37 BYRADIUS {radius}"))),
                ["Agrigento", "Palermo", "Catania", "Rome", "Paris"],
                "{radius}"
            );
        }
        // From a member.
        let found = with_dist(run(&e, "GEOSEARCH g FROMMEMBER Palermo BYRADIUS 200 km ASC WITHDIST"));
        assert_eq!(found[0], ("Palermo".to_string(), 0.0));
        assert_eq!(found[1], ("Agrigento".to_string(), 90.9778));
        assert_eq!(found[2], ("Catania".to_string(), 166.2742));
    }

    #[test]
    fn search_replies_with_what_is_asked() {
        let e = sicily();
        let reply = items(run(&e, "GEOSEARCH g FROMLONLAT 15 37 BYRADIUS 100 km WITHCOORD WITHDIST WITHHASH"));
        assert_eq!(reply.len(), 1);
        // Always in this order: name, distance, score, position.
        let item = items(reply[0].clone());
        assert_eq!(item.len(), 4);
        assert_eq!(item[0], bulk("Catania"));
        assert_eq!(item[1], bulk("56.4413"));
        assert_eq!(item[2], Resp::Integer(3479447370796909));
        let xy = items(item[3].clone());
        assert!(close(number(&xy[0]), 15.087267458438873));
        assert!(close(number(&xy[1]), 37.50266842333162));
        let reply = items(run(&e, "GEOSEARCH g FROMLONLAT 15 37 BYRADIUS 100 km WITHHASH"));
        assert_eq!(reply[0], Resp::Array(vec![bulk("Catania"), Resp::Integer(3479447370796909)]));
        let reply = items(run(&e, "GEOSEARCH g FROMLONLAT 15 37 BYRADIUS 100 km withdist"));
        assert_eq!(reply[0], Resp::Array(vec![bulk("Catania"), bulk("56.4413")]));
    }

    #[test]
    fn search_by_box() {
        let e = sicily();
        let from = "GEOSEARCH g FROMLONLAT 15 37 BYBOX";
        assert_eq!(names(run(&e, &format!("{from} 400 400 km"))), ["Agrigento", "Palermo", "Catania"]);
        assert_eq!(names(run(&e, &format!("{from} 400 400 km ASC"))), ["Catania", "Agrigento", "Palermo"]);
        // Width runs east-west, height north-south.
        assert_eq!(names(run(&e, &format!("{from} 400 100 km"))), ["Agrigento"]);
        assert_eq!(names(run(&e, &format!("{from} 100 400 km"))), ["Catania"]);
        assert_eq!(run(&e, &format!("{from} 0 0 km")), Resp::Array(vec![]));
        assert_eq!(names(run(&e, &format!("{from} 248.5 248.5 mi ASC"))).len(), 3);
        assert_eq!(names(run(&e, &format!("{from} 400000 400000 m ASC"))).len(), 3);
        assert_eq!(names(run(&e, &format!("{from} inf inf km"))).len(), 5);
        // The distance is from the centre, not along the sides.
        let found = with_dist(run(&e, &format!("{from} 400 400 km ASC WITHDIST")));
        assert_eq!(found[0], ("Catania".to_string(), 56.4413));
        assert_eq!(found[2], ("Palermo".to_string(), 190.4424));
        let found = with_dist(run(&e, "GEOSEARCH g FROMMEMBER Rome BYBOX 3000 2000 km ASC WITHDIST"));
        assert_eq!(found.iter().map(|(name, _)| name.as_str()).collect::<Vec<_>>(), [
            "Rome", "Palermo", "Agrigento", "Catania", "Paris"
        ]);
    }

    #[test]
    fn search_count_and_any() {
        let e = sicily();
        let from = "GEOSEARCH g FROMLONLAT 15 37 BYRADIUS 200 km";
        // COUNT alone means the nearest.
        assert_eq!(names(run(&e, &format!("{from} COUNT 1"))), ["Catania"]);
        assert_eq!(names(run(&e, &format!("{from} COUNT 2"))), ["Catania", "Agrigento"]);
        assert_eq!(names(run(&e, &format!("{from} COUNT 100"))), ["Catania", "Agrigento", "Palermo"]);
        assert_eq!(names(run(&e, &format!("{from} COUNT 2 DESC"))), ["Palermo", "Agrigento"]);
        // ANY means the first found, in the order asked for.
        assert_eq!(names(run(&e, &format!("{from} COUNT 1 ANY"))), ["Agrigento"]);
        assert_eq!(names(run(&e, &format!("{from} COUNT 2 ANY"))), ["Agrigento", "Palermo"]);
        assert_eq!(names(run(&e, &format!("{from} ANY COUNT 2 DESC"))), ["Palermo", "Agrigento"]);
        assert_eq!(names(run(&e, &format!("{from} COUNT 2 ANY ASC"))), ["Agrigento", "Palermo"]);
        // The last COUNT counts.
        assert_eq!(names(run(&e, &format!("{from} COUNT 3 COUNT 1"))), ["Catania"]);
        assert_eq!(error(run(&e, &format!("{from} COUNT 0"))), "ERR COUNT must be > 0");
        assert_eq!(error(run(&e, &format!("{from} COUNT -1"))), "ERR COUNT must be > 0");
        assert_eq!(error(run(&e, &format!("{from} COUNT abc"))), NOT_INTEGER);
        assert_eq!(error(run(&e, &format!("{from} COUNT"))), SYNTAX);
        let any = "ERR the ANY argument requires COUNT argument";
        assert_eq!(error(run(&e, &format!("{from} ANY"))), any);
        assert_eq!(error(run(&e, "GEOSEARCH missing FROMLONLAT 15 37 BYRADIUS 200 km ANY")), any);
        assert_eq!(names(run(&e, &format!("{from} COUNT 9223372036854775807"))).len(), 3);
    }

    #[test]
    fn geosearch_errors_in_redis_order() {
        let e = sicily();
        run(&e, "SET str x");
        let from = "ERR exactly one of FROMMEMBER or FROMLONLAT can be specified for GEOSEARCH";
        let by = "ERR exactly one of BYRADIUS and BYBOX can be specified for GEOSEARCH";
        let unit = "ERR unsupported unit provided. please use M, KM, FT, MI";
        for (line, expected) in [
            ("GEOSEARCH g BYRADIUS 200 km ASC WITHDIST WITHCOORD", from),
            ("GEOSEARCH g FROMLONLAT 15 37 ASC WITHDIST WITHCOORD", by),
            ("GEOSEARCH g ASC DESC ASC WITHDIST WITHCOORD", from),
            ("GEOSEARCH missing BYRADIUS 200 km ASC WITHDIST WITHCOORD", from),
            ("GEOSEARCH g FROMMEMBER Palermo FROMLONLAT 15 37 BYRADIUS 200 km", SYNTAX),
            ("GEOSEARCH g FROMLONLAT 15 37 FROMMEMBER Palermo BYRADIUS 200 km", SYNTAX),
            ("GEOSEARCH g FROMLONLAT 15 37 BYRADIUS 200 km BYBOX 1 1 km", SYNTAX),
            ("GEOSEARCH g FROMLONLAT 15 37 BYBOX 1 1 km BYRADIUS 200 km", SYNTAX),
            ("GEOSEARCH g FROMMEMBER nope BYRADIUS 200 km", BAD_MEMBER),
            ("GEOSEARCH g FROMMEMBER nope BYRADIUS abc km", BAD_MEMBER),
            ("GEOSEARCH g BYRADIUS abc km FROMMEMBER nope", "ERR need numeric radius"),
            ("GEOSEARCH missing FROMMEMBER nope BYRADIUS abc km", "ERR need numeric radius"),
            ("GEOSEARCH g FROMLONLAT abc 37 BYRADIUS 200 km", NOT_FLOAT),
            ("GEOSEARCH g FROMLONLAT 181 37 BYRADIUS 200 km", "ERR invalid longitude,latitude pair 181.000000,37.000000"),
            ("GEOSEARCH missing FROMLONLAT 181 37 BYRADIUS 200 km", "ERR invalid longitude,latitude pair 181.000000,37.000000"),
            ("GEOSEARCH g FROMLONLAT 15 37 BYRADIUS -1 km", "ERR radius cannot be negative"),
            ("GEOSEARCH g FROMLONLAT 15 37 BYRADIUS -1 yd", "ERR radius cannot be negative"),
            ("GEOSEARCH g FROMLONLAT 15 37 BYRADIUS abc yd", "ERR need numeric radius"),
            ("GEOSEARCH g FROMLONLAT 15 37 BYRADIUS nan km", "ERR need numeric radius"),
            ("GEOSEARCH g FROMLONLAT 15 37 BYRADIUS 200 yd", unit),
            ("GEOSEARCH g FROMLONLAT 15 37 BYBOX abc 1 km", "ERR need numeric width"),
            ("GEOSEARCH g FROMLONLAT 15 37 BYBOX 1 abc km", "ERR need numeric height"),
            ("GEOSEARCH g FROMLONLAT 15 37 BYBOX abc def km", "ERR need numeric width"),
            ("GEOSEARCH g FROMLONLAT 15 37 BYBOX -1 1 km", "ERR height or width cannot be negative"),
            ("GEOSEARCH g FROMLONLAT 15 37 BYBOX 1 -1 yd", "ERR height or width cannot be negative"),
            ("GEOSEARCH g FROMLONLAT 15 37 BYBOX 1 1 yd", unit),
            ("GEOSEARCH g FROMLONLAT 15 37 BYBOX 1 1", SYNTAX),
            ("GEOSEARCH g FROMLONLAT 15 37 BYRADIUS 200", SYNTAX),
            // BYRADIUS is read as the latitude.
            ("GEOSEARCH g FROMLONLAT 15 BYRADIUS 200 km", NOT_FLOAT),
            ("GEOSEARCH g FROMLONLAT 15 37 BYRADIUS 200 km bogus", SYNTAX),
            ("GEOSEARCH g FROMLONLAT 15 37 BYRADIUS 200 km STORE d", SYNTAX),
            ("GEOSEARCH g FROMLONLAT 15 37 BYRADIUS 200 km STOREDIST", SYNTAX),
            ("GEOSEARCH g bogus FROMLONLAT abc 37 BYRADIUS 200 km", SYNTAX),
            ("GEOSEARCH g COUNT 0 bogus more args", "ERR COUNT must be > 0"),
            ("GEOSEARCH str bogus bogus bogus bogus bogus", WRONG_TYPE),
            ("GEOSEARCH g FROMLONLAT 1 2 BYRADIUS", "ERR wrong number of arguments for 'geosearch' command"),
        ] {
            assert_eq!(error(run(&e, line)), expected, "{line}");
        }
        // A repeated option of the same kind replaces the one before.
        assert_eq!(
            names(run(&e, "GEOSEARCH g FROMLONLAT 2 48 FROMLONLAT 15 37 BYRADIUS 1 km BYRADIUS 100 km")),
            ["Catania"]
        );
        // A missing key is an empty result once the options are sound.
        assert_eq!(run(&e, "GEOSEARCH missing FROMMEMBER a BYBOX 1 1 km COUNT 3 ANY"), Resp::Array(vec![]));
    }

    #[test]
    fn georadius_and_by_member() {
        let e = sicily();
        assert_eq!(names(run(&e, "GEORADIUS g 15 37 200 km")), ["Agrigento", "Palermo", "Catania"]);
        assert_eq!(names(run(&e, "georadius_ro g 15 37 200 km asc")), ["Catania", "Agrigento", "Palermo"]);
        assert_eq!(names(run(&e, "GEORADIUS g 15 37 200 km COUNT 2 ANY")), ["Agrigento", "Palermo"]);
        assert_eq!(names(run(&e, "GEORADIUSBYMEMBER g Agrigento 100 km ASC")), ["Agrigento", "Palermo"]);
        assert_eq!(names(run(&e, "GEORADIUSBYMEMBER_RO g Paris 2000 km COUNT 3 DESC")), ["Catania", "Agrigento", "Palermo"]);
        let found = with_dist(run(&e, "GEORADIUSBYMEMBER g Palermo 124.3 mi ASC WITHDIST"));
        assert_eq!(found[1], ("Agrigento".to_string(), 56.5311));
        assert_eq!(found[2], ("Catania".to_string(), 103.3182));
        run(&e, "SET str x");
        let unit = "ERR unsupported unit provided. please use M, KM, FT, MI";
        for (line, expected) in [
            ("GEORADIUS g abc 37 abc yd", NOT_FLOAT),
            ("GEORADIUS g 181 37 abc yd", "ERR invalid longitude,latitude pair 181.000000,37.000000"),
            ("GEORADIUS g 15 37 abc yd", "ERR need numeric radius"),
            ("GEORADIUS g 15 37 -1 yd", "ERR radius cannot be negative"),
            ("GEORADIUS g 15 37 200 yd", unit),
            ("GEORADIUS missing 15 37 200 yd", unit),
            ("GEORADIUS g 15 37 200 km bogus", SYNTAX),
            ("GEORADIUS g 15 37 200 km FROMLONLAT 1 2", SYNTAX),
            ("GEORADIUS g 15 37 200 km BYRADIUS 1 km", SYNTAX),
            ("GEORADIUS g 15 37 200 km STORE", SYNTAX),
            ("GEORADIUS_RO g 15 37 200 km STORE d", SYNTAX),
            ("GEORADIUS_RO g 15 37 200 km STOREDIST d", SYNTAX),
            ("GEORADIUS str abc 37 200 km", WRONG_TYPE),
            ("GEORADIUS g 1 2 3", "ERR wrong number of arguments for 'georadius' command"),
            ("GEORADIUS_RO g 1 2 3", "ERR wrong number of arguments for 'georadius_ro' command"),
            ("GEORADIUSBYMEMBER g nope abc yd", BAD_MEMBER),
            ("GEORADIUSBYMEMBER g Palermo abc yd", "ERR need numeric radius"),
            ("GEORADIUSBYMEMBER g Palermo 200 yd", unit),
            ("GEORADIUSBYMEMBER g Palermo 200 km ANY", "ERR the ANY argument requires COUNT argument"),
            ("GEORADIUSBYMEMBER_RO g Palermo 200 km STORE d", SYNTAX),
            ("GEORADIUSBYMEMBER missing nope abc yd bogus", SYNTAX),
            ("GEORADIUSBYMEMBER str Palermo 200 km", WRONG_TYPE),
            ("GEORADIUSBYMEMBER g a 1", "ERR wrong number of arguments for 'georadiusbymember' command"),
            ("GEORADIUSBYMEMBER_RO g a 1", "ERR wrong number of arguments for 'georadiusbymember_ro' command"),
        ] {
            assert_eq!(error(run(&e, line)), expected, "{line}");
        }
        // Without the key, the member, the radius and the unit are not read.
        assert_eq!(run(&e, "GEORADIUSBYMEMBER missing nope abc yd"), Resp::Array(vec![]));
        assert_eq!(run(&e, "GEORADIUS missing 15 37 200 km"), Resp::Array(vec![]));
    }

    #[test]
    fn geosearchstore() {
        let e = sicily();
        assert_eq!(run(&e, "GEOSEARCHSTORE d g FROMLONLAT 15 37 BYRADIUS 200 km"), Resp::Integer(3));
        // The scores are the geohashes, so the result is a geo set too.
        assert_eq!(
            run(&e, "ZRANGE d 0 -1 WITHSCORES"),
            bulks(&[
                "Agrigento", "3479030013248308", "Palermo", "3479099956230698", "Catania", "3479447370796909"
            ])
        );
        assert_eq!(run(&e, "GEODIST d Palermo Catania km"), bulk("166.2742"));
        assert_eq!(run(&e, "GEOSEARCHSTORE d g FROMLONLAT 15 37 BYRADIUS 200 km ASC COUNT 2"), Resp::Integer(2));
        assert_eq!(run(&e, "ZRANGE d 0 -1"), bulks(&["Agrigento", "Catania"]));
        assert_eq!(run(&e, "GEOSEARCHSTORE d g FROMLONLAT 15 37 BYRADIUS 200 km COUNT 1 ANY"), Resp::Integer(1));
        assert_eq!(run(&e, "ZRANGE d 0 -1"), bulks(&["Agrigento"]));
        // STOREDIST: the distances, in the unit of the search.
        assert_eq!(run(&e, "GEOSEARCHSTORE d g FROMLONLAT 15 37 BYRADIUS 200 km storedist STOREDIST"), Resp::Integer(3));
        assert_eq!(run(&e, "ZRANGE d 0 -1"), bulks(&["Catania", "Agrigento", "Palermo"]));
        for (member, km) in [("Catania", 56.44125787015819), ("Agrigento", 130.42348706714714), ("Palermo", 190.44242984775792)] {
            assert!(close(number(&run(&e, &format!("ZSCORE d {member}"))), km), "{member}");
        }
        assert_eq!(run(&e, "GEOSEARCHSTORE d g FROMLONLAT 15 37 BYRADIUS 124.3 mi STOREDIST"), Resp::Integer(3));
        assert!(close(number(&run(&e, "ZSCORE d Catania")), 35.07105886273764));
        for (line, expected) in [
            ("GEOSEARCHSTORE d g FROMLONLAT 15 37 BYRADIUS 200 km WITHDIST", "ERR GEOSEARCHSTORE is not compatible with WITHDIST, WITHHASH and WITHCOORD options"),
            ("GEOSEARCHSTORE d missing FROMLONLAT 15 37 BYRADIUS 200 km WITHHASH", "ERR GEOSEARCHSTORE is not compatible with WITHDIST, WITHHASH and WITHCOORD options"),
            ("GEOSEARCHSTORE d g FROMLONLAT 15 37 WITHCOORD WITHCOORD WITHCOORD", "ERR GEOSEARCHSTORE is not compatible with WITHDIST, WITHHASH and WITHCOORD options"),
            ("GEOSEARCHSTORE d g FROMLONLAT 15 37 BYRADIUS 200 km STORE x", SYNTAX),
            ("GEOSEARCHSTORE d g FROMLONLAT 15 37 BYRADIUS 200 km STOREDIST x", SYNTAX),
            ("GEOSEARCHSTORE d g BYRADIUS 200 km ASC ASC ASC", "ERR exactly one of FROMMEMBER or FROMLONLAT can be specified for GEOSEARCHSTORE"),
            ("GEOSEARCHSTORE d g FROMLONLAT 15 37 ASC ASC ASC", "ERR exactly one of BYRADIUS and BYBOX can be specified for GEOSEARCHSTORE"),
            ("GEOSEARCHSTORE d g FROMMEMBER a BYRADIUS 1", "ERR wrong number of arguments for 'geosearchstore' command"),
        ] {
            assert_eq!(error(run(&e, line)), expected, "{line}");
        }
        // A failed command leaves the destination alone.
        assert_eq!(run(&e, "ZCARD d"), Resp::Integer(3));
        run(&e, "SET str x");
        assert!(is_error(&run(&e, "GEOSEARCHSTORE d str FROMLONLAT 15 37 BYRADIUS 200 km"), WRONG_TYPE));
        // A destination of another type is not an error: it is replaced.
        assert_eq!(run(&e, "GEOSEARCHSTORE str g FROMLONLAT 15 37 BYRADIUS 200 km"), Resp::Integer(3));
        assert_eq!(run(&e, "TYPE str"), Resp::simple("zset"));
    }

    #[test]
    fn a_store_replaces_or_deletes_the_destination() {
        let e = sicily();
        // An empty result, or a missing source, deletes it.
        for source in ["g FROMLONLAT -100 -40", "missing FROMLONLAT 15 37"] {
            run(&e, "SET d string");
            assert_eq!(run(&e, &format!("GEOSEARCHSTORE d {source} BYRADIUS 1 km")), Resp::Integer(0), "{source}");
            assert_eq!(run(&e, "EXISTS d"), Resp::Integer(0), "{source}");
        }
        run(&e, "SET d string");
        assert_eq!(run(&e, "GEORADIUS missing 15 37 200 km STORE d"), Resp::Integer(0));
        assert_eq!(run(&e, "EXISTS d"), Resp::Integer(0));
        run(&e, "SET d string");
        assert_eq!(run(&e, "GEORADIUSBYMEMBER missing nope abc yd STOREDIST d COUNT 3 ANY"), Resp::Integer(0));
        assert_eq!(run(&e, "EXISTS d"), Resp::Integer(0));
        // Whatever the destination held goes, with its expiry.
        run(&e, "LPUSH d a b c");
        run(&e, "PEXPIRE d 5000");
        assert_eq!(run(&e, "GEOSEARCHSTORE d g FROMLONLAT 15 37 BYRADIUS 200 km ASC COUNT 1"), Resp::Integer(1));
        assert_eq!(run(&e, "TYPE d"), Resp::simple("zset"));
        assert_eq!(run(&e, "PTTL d"), Resp::Integer(-1));
        assert_eq!(run(&e, "ZRANGE d 0 -1"), bulks(&["Catania"]));
        // The source can be the destination.
        run(&e, "PEXPIRE g 5000");
        assert_eq!(run(&e, "GEOSEARCHSTORE g g FROMLONLAT 15 37 BYRADIUS 200 km"), Resp::Integer(3));
        assert_eq!(run(&e, "PTTL g"), Resp::Integer(-1));
        assert_eq!(run(&e, "ZRANGE g 0 -1"), bulks(&["Agrigento", "Palermo", "Catania"]));
        assert_eq!(run(&e, "GEOSEARCHSTORE g g FROMLONLAT 0 0 BYRADIUS 1 km"), Resp::Integer(0));
        assert_eq!(run(&e, "EXISTS g"), Resp::Integer(0));
        // An expired source is a missing one.
        run(&e, "GEOADD old 15 37 a");
        run(&e, "PEXPIRE old 1000");
        run(&e, "SET d string");
        assert_eq!(run_at(&e, NOW + 2000, "GEOSEARCHSTORE d old FROMLONLAT 15 37 BYRADIUS 1 km"), Resp::Integer(0));
        assert_eq!(run_at(&e, NOW + 2000, "EXISTS d old"), Resp::Integer(0));
    }

    #[test]
    fn georadius_store_options() {
        let e = sicily();
        assert_eq!(run(&e, "GEORADIUS g 15 37 200 km STORE r"), Resp::Integer(3));
        assert_eq!(run(&e, "ZSCORE r Palermo"), bulk("3479099956230698"));
        assert_eq!(run(&e, "GEORADIUS g 15 37 200 km storedist r"), Resp::Integer(3));
        assert!(close(number(&run(&e, "ZSCORE r Palermo")), 190.44242984775792));
        assert_eq!(run(&e, "GEORADIUS g 15 37 200 km ASC COUNT 2 STORE r"), Resp::Integer(2));
        assert_eq!(run(&e, "ZRANGE r 0 -1"), bulks(&["Agrigento", "Catania"]));
        // The last of several wins, and the others are not touched.
        run(&e, "DEL r");
        assert_eq!(run(&e, "GEORADIUS g 15 37 200 km STORE r STOREDIST r2"), Resp::Integer(3));
        assert_eq!(run(&e, "EXISTS r"), Resp::Integer(0));
        assert!(close(number(&run(&e, "ZSCORE r2 Catania")), 56.44125787015819));
        assert_eq!(run(&e, "GEORADIUS g 15 37 200 km STOREDIST r2 STORE r"), Resp::Integer(3));
        assert_eq!(run(&e, "ZSCORE r Catania"), bulk("3479447370796909"));
        assert!(close(number(&run(&e, "ZSCORE r2 Catania")), 56.44125787015819));
        // A key can be named like an option.
        assert_eq!(run(&e, "GEORADIUS g 15 37 200 km STORE COUNT"), Resp::Integer(3));
        assert_eq!(run(&e, "ZCARD COUNT"), Resp::Integer(3));
        assert_eq!(run(&e, "GEORADIUS g 15 37 200 km COUNT 1 STORE STORE"), Resp::Integer(1));
        assert_eq!(run(&e, "ZRANGE STORE 0 -1"), bulks(&["Catania"]));
        assert_eq!(run(&e, "GEORADIUSBYMEMBER g Palermo 200 km ASC COUNT 2 STOREDIST r"), Resp::Integer(2));
        assert_eq!(run(&e, "ZRANGE r 0 -1"), bulks(&["Palermo", "Agrigento"]));
        assert!(close(number(&run(&e, "ZSCORE r Agrigento")), 90.97775353799604));
        let clash = "ERR STORE option in GEORADIUS is not compatible with WITHDIST, WITHHASH and WITHCOORD options";
        assert_eq!(error(run(&e, "GEORADIUS g 15 37 200 km STORE r WITHDIST")), clash);
        assert_eq!(error(run(&e, "GEORADIUS g 15 37 200 km WITHCOORD STOREDIST r")), clash);
        assert_eq!(error(run(&e, "GEORADIUSBYMEMBER missing nope abc yd STORE r WITHHASH")), clash);
        assert_eq!(error(run(&e, "GEORADIUS g 15 37 200 km STORE r bogus")), SYNTAX);
        assert_eq!(run(&e, "ZCARD r"), Resp::Integer(2));
    }

    #[test]
    fn store_keys_are_found_as_the_parser_walks() {
        let args = |line: &str| -> Vec<Bytes> {
            line.split_whitespace().map(|word| Bytes::copy_from_slice(word.as_bytes())).collect()
        };
        let keys = |line: &str| -> Vec<String> {
            let args = args(line);
            store_keys(&args).iter().map(|key| String::from_utf8_lossy(key).into_owned()).collect()
        };
        assert!(keys("ASC WITHDIST COUNT 3 ANY").is_empty());
        assert_eq!(keys("STORE a"), ["a"]);
        assert_eq!(keys("asc storedist a COUNT 2"), ["a"]);
        assert_eq!(keys("STORE a STOREDIST b"), ["a", "b"]);
        // The word after COUNT or STORE is never an option.
        assert_eq!(keys("COUNT STORE STORE a"), ["a"]);
        assert_eq!(keys("STORE COUNT 5"), ["COUNT"]);
        assert_eq!(keys("STORE STORE"), ["STORE"]);
        assert!(keys("STORE").is_empty());
        assert!(keys("COUNT").is_empty());
    }

    #[test]
    fn a_plain_sorted_set_is_searched_too() {
        let e = engine();
        run(&e, "ZADD z 0 zero 1 one 1.5 frac 3479099956230698 palermo 4503599627370495 last");
        // A fraction is dropped: the cell is the whole part.
        assert_eq!(run(&e, "GEOPOS z one"), run(&e, "GEOPOS z frac"));
        assert_ne!(run(&e, "GEOPOS z zero"), run(&e, "GEOPOS z one"));
        assert_eq!(run(&e, "GEODIST z one frac"), bulk("0.0000"));
        let reply = items(run(&e, "GEOSEARCH z FROMMEMBER palermo BYRADIUS 1 km WITHHASH"));
        assert_eq!(reply, [Resp::Array(vec![bulk("palermo"), Resp::Integer(3479099956230698)])]);
        // GEOADD of the same position does not move a member whose score
        // already is that position's.
        assert_eq!(run(&e, "GEOADD z CH 13.361389 38.115556 palermo"), Resp::Integer(0));
        assert_eq!(run(&e, "GEOADD z CH 13.361389 38.115556 frac"), Resp::Integer(1));
    }

    #[test]
    fn a_search_reads_narrow_score_ranges() {
        // A kilometre around a point is nine cells of some 4.9 km: together
        // a few millionths of all scores, which is what makes a search of a
        // large set cheap.
        let shape = Shape { xy: [13.4, 52.5], conversion: 1000.0, radius: 1.0, ..Shape::default() };
        let cells = shape.cells();
        let mut covered = 0.0;
        for cell in cells.iter().filter(|cell| !cell.is_zero()) {
            assert!(cell.step >= 12, "{cell:?}");
            covered += (align(Cell { bits: cell.bits + 1, step: cell.step }) - align(*cell)) as f64;
        }
        assert!(covered / (1u64 << 52) as f64 <= 9.0 / (1u64 << 24) as f64);
        // A whole-world search still works: one-bit cells.
        let world = Shape { xy: [0.0, 0.0], conversion: 1000.0, radius: 30000.0, ..Shape::default() };
        assert!(world.cells().iter().all(|cell| cell.is_zero() || cell.step == 1));
        assert_eq!(estimate_steps(0.0, 0.0), 26);
        assert_eq!(estimate_steps(f64::INFINITY, 0.0), 1);
        assert_eq!(estimate_steps(1000.0, 0.0), estimate_steps(1000.0, 70.0) + 1);
        assert_eq!(estimate_steps(1000.0, 0.0), estimate_steps(1000.0, -81.0) + 2);
    }

    /// The nine cells must hold every member inside the shape: compare with
    /// measuring every member.
    #[test]
    fn the_cells_cover_the_shape() {
        let mut state = 0x2545_f491_4f6c_dd1du64;
        let mut next = move || {
            state ^= state << 13;
            state ^= state >> 7;
            state ^= state << 17;
            (state >> 11) as f64 / (1u64 << 53) as f64
        };
        let mut zset = ZSet::new();
        let mut points = Vec::new();
        for index in 0..3000 {
            // A third anywhere, a third in one city, a third near a pole.
            let (lon, lat) = match index % 3 {
                0 => (next() * 360.0 - 180.0, next() * 170.0 - 85.0),
                1 => (13.4 + next() * 0.2, 52.5 + next() * 0.1),
                _ => (next() * 360.0 - 180.0, 70.0 + next() * 15.0),
            };
            let score = score_of(lon, lat);
            zset.insert(Bytes::from(format!("m{index}")), score);
            points.push((lon, lat));
        }
        for round in 0..400 {
            let (lon, lat) = points[(next() * points.len() as f64) as usize];
            let size = match round % 4 {
                0 => 0.5 + next() * 5.0,
                1 => 20.0 + next() * 200.0,
                2 => 500.0 + next() * 3000.0,
                _ => 0.05 + next(),
            };
            let shape = if round % 2 == 0 {
                Shape { xy: [lon, lat], conversion: 1000.0, radius: size, ..Shape::default() }
            } else {
                Shape {
                    rectangle: true,
                    xy: [lon, lat],
                    conversion: 1000.0,
                    width: size * (0.5 + next()),
                    height: size * (0.5 + next()),
                    ..Shape::default()
                }
            };
            let mut found: Vec<Bytes> =
                members_within(&zset, &shape, 0).into_iter().map(|point| point.member).collect();
            let mut expected: Vec<Bytes> = zset
                .iter()
                .filter(|(_, score)| shape.distance_within(position(*score)).is_some())
                .map(|(member, _)| member.clone())
                .collect();
            let unique = found.len();
            found.sort();
            found.dedup();
            assert_eq!(found.len(), unique, "a member was found twice (round {round})");
            expected.sort();
            assert_eq!(found, expected, "round {round}: {lon} {lat} {size}");
        }
    }

    #[test]
    fn the_journal_replays_geo_writes() {
        use crate::journal::Journal;
        use crate::persist::FsyncPolicy;
        use std::sync::Arc;

        let dir = std::env::temp_dir().join(format!("cachyon-geo-journal-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        let open = || {
            let mut engine = Engine::new(Store::new(4));
            let (journal, _) = Journal::open(&engine, &dir, FsyncPolicy::EverySec, 0).unwrap();
            engine.set_journal(Arc::clone(&journal));
            (engine, journal)
        };
        let snapshot = |e: &Engine| -> Vec<Resp> {
            ["g", "d", "dist", "r", "gone", "self"]
                .iter()
                .map(|key| run(e, &format!("ZRANGE {key} 0 -1 WITHSCORES")))
                .collect()
        };
        let (e, journal) = open();
        for line in [
            SICILY,
            "GEOADD g XX CH 13.5 38.2 Palermo",
            "GEOADD g XX 1 2 nobody",
            "GEOADD g NX 1 2 Palermo 9.19 45.4642 Milan",
            "GEOSEARCHSTORE d g FROMLONLAT 15 37 BYRADIUS 200 km ASC COUNT 2",
            "GEOSEARCHSTORE dist g FROMMEMBER Rome BYBOX 2000 2000 km STOREDIST",
            "GEORADIUS g 15 37 300 km COUNT 2 ANY STORE r",
            "GEORADIUSBYMEMBER g Paris 900 km STOREDIST gone",
            "GEOSEARCHSTORE gone g FROMLONLAT -100 -40 BYRADIUS 1 km",
            "GEOADD self 15 37 a 15.1 37.1 b 100 10 c",
            "GEOSEARCHSTORE self self FROMMEMBER a BYRADIUS 50 km STOREDIST",
        ] {
            run(&e, line);
        }
        let before = snapshot(&e);
        assert_eq!(items(before[4].clone()), []);
        assert_eq!(items(before[5].clone()).len(), 4);
        journal.close().unwrap();
        drop((e, journal));
        let (recovered, journal) = open();
        assert_eq!(snapshot(&recovered), before);
        journal.close().unwrap();
        drop((recovered, journal));
        let _ = std::fs::remove_dir_all(&dir);
    }
}
