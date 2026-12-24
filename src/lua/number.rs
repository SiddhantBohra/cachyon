//! Numbers to text and back, the way C's `printf` and `strtod` (glibc) do
//! it, since that is what the reference's Lua shows to scripts.

/// A `printf` conversion's flags, width and precision.
#[derive(Clone, Copy, Default, Debug)]
pub(crate) struct Spec {
    pub(crate) minus: bool,
    pub(crate) plus: bool,
    pub(crate) space: bool,
    pub(crate) alt: bool,
    pub(crate) zero: bool,
    pub(crate) width: usize,
    pub(crate) prec: Option<usize>,
}

fn is_cspace(c: u8) -> bool {
    matches!(c, b' ' | b'\t' | b'\n' | 11 | 12 | b'\r')
}

/// `strtod`: the number at the start of `s` and how many bytes it took
/// (0 when there is none).
pub(crate) fn strtod(s: &[u8]) -> (f64, usize) {
    let mut i = 0;
    while i < s.len() && is_cspace(s[i]) {
        i += 1;
    }
    let mut neg = false;
    if i < s.len() && (s[i] == b'+' || s[i] == b'-') {
        neg = s[i] == b'-';
        i += 1;
    }
    let rest = &s[i..];
    let lower = |n: usize| -> Vec<u8> { rest.iter().take(n).map(|c| c.to_ascii_lowercase()).collect() };
    let sign = |v: f64| if neg { -v } else { v };
    if lower(8) == b"infinity" {
        return (sign(f64::INFINITY), i + 8);
    }
    if lower(3) == b"inf" {
        return (sign(f64::INFINITY), i + 3);
    }
    if lower(3) == b"nan" {
        let mut j = 3;
        if rest.get(3) == Some(&b'(') {
            let mut k = 4;
            while k < rest.len() && (rest[k].is_ascii_alphanumeric() || rest[k] == b'_') {
                k += 1;
            }
            if rest.get(k) == Some(&b')') {
                j = k + 1;
            }
        }
        return (sign(f64::NAN), i + j);
    }
    if rest.len() >= 2 && rest[0] == b'0' && (rest[1] == b'x' || rest[1] == b'X') {
        // A hexadecimal float; without a hex digit only the "0" counts.
        let mut j = 2;
        let mut mant: u64 = 0;
        let mut exp: i64 = 0;
        let mut ndigits = 0;
        let mut seen_dot = false;
        let mut sticky = false;
        while j < rest.len() {
            let c = rest[j];
            if c == b'.' && !seen_dot {
                seen_dot = true;
            } else if c.is_ascii_hexdigit() {
                let d = (c as char).to_digit(16).unwrap() as u64;
                if mant >> 60 == 0 {
                    mant = (mant << 4) | d;
                    if seen_dot {
                        exp -= 4;
                    }
                } else {
                    if d != 0 {
                        sticky = true;
                    }
                    if !seen_dot {
                        exp += 4;
                    }
                }
                ndigits += 1;
            } else {
                break;
            }
            j += 1;
        }
        if ndigits == 0 {
            return (sign(0.0), i + 1);
        }
        if j < rest.len() && (rest[j] == b'p' || rest[j] == b'P') {
            let mut k = j + 1;
            let mut eneg = false;
            if k < rest.len() && (rest[k] == b'+' || rest[k] == b'-') {
                eneg = rest[k] == b'-';
                k += 1;
            }
            if k < rest.len() && rest[k].is_ascii_digit() {
                let mut e: i64 = 0;
                while k < rest.len() && rest[k].is_ascii_digit() {
                    e = (e * 10 + (rest[k] - b'0') as i64).min(100_000);
                    k += 1;
                }
                exp += if eneg { -e } else { e };
                j = k;
            }
        }
        if sticky {
            mant |= 1;
        }
        let v = ldexp(mant as f64, exp.clamp(-5000, 5000) as i32);
        return (sign(v), i + j);
    }
    let mut j = 0;
    let mut digits = 0;
    while j < rest.len() && rest[j].is_ascii_digit() {
        j += 1;
        digits += 1;
    }
    if j < rest.len() && rest[j] == b'.' {
        j += 1;
        while j < rest.len() && rest[j].is_ascii_digit() {
            j += 1;
            digits += 1;
        }
    }
    if digits == 0 {
        return (0.0, 0);
    }
    if j < rest.len() && (rest[j] == b'e' || rest[j] == b'E') {
        let mut k = j + 1;
        if k < rest.len() && (rest[k] == b'+' || rest[k] == b'-') {
            k += 1;
        }
        if k < rest.len() && rest[k].is_ascii_digit() {
            while k < rest.len() && rest[k].is_ascii_digit() {
                k += 1;
            }
            j = k;
        }
    }
    let text = std::str::from_utf8(&rest[..j]).unwrap_or("0");
    let v: f64 = text.parse().unwrap_or(0.0);
    (sign(v), i + j)
}

/// `x % y`, which Lua defines as `x - floor(x / y) * y`.
///
/// What that gives in the last bits depends on how the reference was
/// compiled. On AArch64 the C compiler fuses the multiplication and the
/// subtraction into one instruction that rounds once, so the references
/// this is checked against answer `1 % 0.3` with 0.10000000000000003 and
/// `133512382121586334 % 7` with 8. On x86-64 the reference is built for
/// the baseline of the architecture (`-O2`, no `-march`), which has no such
/// instruction and does its arithmetic in SSE2 doubles: the product is
/// rounded first and the same expressions give 0.10000000000000009 and 0.
/// Each build follows the reference of its own architecture. The AArch64
/// answers were seen on a reference; the x86-64 ones follow from the
/// arithmetic and have not been seen on one. Any other architecture gets the
/// separate product, which is what C gives where the compiler does not fuse.
///
/// The sign of a NaN follows too. With a NaN operand both forms hand that
/// NaN on. Without one (`5 % 0`, `5 % math.huge`) the NaN is made by the
/// processor, inside the fused instruction on AArch64 and in the product on
/// x86-64, with the sign that processor gives the NaNs it makes: `nan` and
/// `-nan`. `0 % 0` is `-nan` on both: the NaN of `0 / 0` is negated on its
/// way into the fused instruction, and is the processor's own on x86-64.
#[inline(always)]
pub(crate) fn nummod(x: f64, y: f64) -> f64 {
    let q = (x / y).floor();
    if cfg!(target_arch = "aarch64") {
        (-q).mul_add(y, x)
    } else {
        x - q * y
    }
}

/// `x * 2^e`, exact unless the result is subnormal.
pub(crate) fn ldexp(x: f64, e: i32) -> f64 {
    if x == 0.0 || !x.is_finite() {
        return x;
    }
    let mut x = x;
    let mut e = e;
    while e > 1000 {
        x *= 2f64.powi(1000);
        e -= 1000;
        if x.is_infinite() {
            return x;
        }
    }
    while e < -1000 {
        x *= 2f64.powi(-1000);
        e += 1000;
        if x == 0.0 {
            return x;
        }
    }
    x * 2f64.powi(e)
}

/// The mantissa in `[0.5, 1)` and exponent of `x`, as C's `frexp`.
pub(crate) fn frexp(x: f64) -> (f64, i32) {
    if x == 0.0 || !x.is_finite() {
        return (x, 0);
    }
    let bits = x.to_bits();
    let e = ((bits >> 52) & 0x7ff) as i32;
    if e == 0 {
        // Subnormal: scale it up first.
        let (m, e2) = frexp(x * 2f64.powi(64));
        return (m, e2 - 64);
    }
    let m = f64::from_bits((bits & !(0x7ffu64 << 52)) | (1022u64 << 52));
    (m, e - 1022)
}

/// A whole string as a Lua number: the text Lua's `tonumber` and its
/// arithmetic coercion accept. Like the reference, which hands the text to
/// C as a NUL-terminated string, anything from a NUL on is ignored.
pub(crate) fn str2d(s: &[u8]) -> Option<f64> {
    let s = &s[..s.iter().position(|&c| c == 0).unwrap_or(s.len())];
    let (v, n) = strtod(s);
    if n == 0 {
        return None;
    }
    let mut i = n;
    while i < s.len() && is_cspace(s[i]) {
        i += 1;
    }
    if i != s.len() {
        return None;
    }
    Some(v)
}

/// `strtoul` in the given base, as `tonumber(s, base)` uses it.
pub(crate) fn str2ul(s: &[u8], base: u32) -> Option<f64> {
    let s = &s[..s.iter().position(|&c| c == 0).unwrap_or(s.len())];
    let mut i = 0;
    while i < s.len() && is_cspace(s[i]) {
        i += 1;
    }
    let mut neg = false;
    if i < s.len() && (s[i] == b'+' || s[i] == b'-') {
        neg = s[i] == b'-';
        i += 1;
    }
    if base == 16 && i + 1 < s.len() && s[i] == b'0' && (s[i + 1] == b'x' || s[i + 1] == b'X') {
        // The prefix counts only when a hex digit follows.
        if i + 2 < s.len() && s[i + 2].is_ascii_hexdigit() {
            i += 2;
        }
    }
    let start = i;
    let mut v: u64 = 0;
    let mut overflow = false;
    while i < s.len() {
        let d = match (s[i] as char).to_digit(36) {
            Some(d) if d < base => d as u64,
            _ => break,
        };
        match v.checked_mul(base as u64).and_then(|x| x.checked_add(d)) {
            Some(x) => v = x,
            None => overflow = true,
        }
        i += 1;
    }
    if i == start {
        return None;
    }
    while i < s.len() && is_cspace(s[i]) {
        i += 1;
    }
    if i != s.len() {
        return None;
    }
    if overflow {
        v = u64::MAX;
    } else if neg {
        v = v.wrapping_neg();
    }
    Some(v as f64)
}

/// `%.14g`: how Lua writes a number.
pub(crate) fn fmt_number(x: f64) -> String {
    // Whole numbers of modest size are by far the commonest case.
    if x == x.trunc() && x.abs() < 1e14 && !(x == 0.0 && x.is_sign_negative()) {
        return format!("{}", x as i64);
    }
    let spec = Spec { prec: Some(14), ..Spec::default() };
    String::from_utf8(format_float(&spec, b'g', x)).unwrap_or_default()
}

fn nonfinite(x: f64, upper: bool) -> &'static str {
    match (x.is_nan(), upper) {
        (true, false) => "nan",
        (true, true) => "NAN",
        (false, false) => "inf",
        (false, true) => "INF",
    }
}

/// Splits Rust's `1.2345e-7` into digits-with-point and exponent.
fn sci(x: f64, prec: usize) -> (String, i32) {
    let s = format!("{:.*e}", prec, x);
    let (m, e) = s.split_once('e').unwrap_or((&s, "0"));
    (m.to_string(), e.parse().unwrap_or(0))
}

fn body_e(x: f64, prec: usize, alt: bool, upper: bool) -> String {
    let (mut m, e) = sci(x, prec);
    if alt && prec == 0 {
        m.push('.');
    }
    let ec = if upper { 'E' } else { 'e' };
    format!("{}{}{}{:02}", m, ec, if e < 0 { '-' } else { '+' }, e.abs())
}

fn body_f(x: f64, prec: usize, alt: bool) -> String {
    let mut s = format!("{:.*}", prec, x);
    if alt && prec == 0 {
        s.push('.');
    }
    s
}

fn strip_zeros(s: &mut String) {
    if s.contains('.') {
        while s.ends_with('0') {
            s.pop();
        }
        if s.ends_with('.') {
            s.pop();
        }
    }
}

fn body_g(x: f64, prec: Option<usize>, alt: bool, upper: bool) -> String {
    let p = match prec {
        None => 6,
        Some(0) => 1,
        Some(p) => p,
    };
    let (_, e) = sci(x, p - 1);
    if e >= -4 && (e as i64) < p as i64 {
        let mut s = body_f(x, (p as i64 - 1 - e as i64) as usize, alt);
        if !alt {
            strip_zeros(&mut s);
        }
        s
    } else {
        let (mut m, e) = sci(x, p - 1);
        if !alt {
            strip_zeros(&mut m);
        } else if p == 1 {
            m.push('.');
        }
        let ec = if upper { 'E' } else { 'e' };
        format!("{}{}{}{:02}", m, ec, if e < 0 { '-' } else { '+' }, e.abs())
    }
}

fn pad(spec: &Spec, sign: &str, prefix: &str, body: &str, zero_ok: bool) -> Vec<u8> {
    let len = sign.len() + prefix.len() + body.len();
    let fill = spec.width.saturating_sub(len);
    let mut out = Vec::with_capacity(len + fill);
    if spec.minus {
        out.extend_from_slice(sign.as_bytes());
        out.extend_from_slice(prefix.as_bytes());
        out.extend_from_slice(body.as_bytes());
        out.resize(out.len() + fill, b' ');
    } else if spec.zero && zero_ok {
        out.extend_from_slice(sign.as_bytes());
        out.extend_from_slice(prefix.as_bytes());
        out.resize(out.len() + fill, b'0');
        out.extend_from_slice(body.as_bytes());
    } else {
        out.resize(fill, b' ');
        out.extend_from_slice(sign.as_bytes());
        out.extend_from_slice(prefix.as_bytes());
        out.extend_from_slice(body.as_bytes());
    }
    out
}

/// One of `%e %E %f %F %g %G` applied to `x`.
pub(crate) fn format_float(spec: &Spec, conv: u8, x: f64) -> Vec<u8> {
    let sign = if x.is_sign_negative() {
        "-"
    } else if spec.plus {
        "+"
    } else if spec.space {
        " "
    } else {
        ""
    };
    let upper = conv.is_ascii_uppercase();
    if !x.is_finite() {
        return pad(spec, sign, "", nonfinite(x, upper), false);
    }
    let a = x.abs();
    let body = match conv.to_ascii_lowercase() {
        b'e' => body_e(a, spec.prec.unwrap_or(6), spec.alt, upper),
        b'f' => body_f(a, spec.prec.unwrap_or(6), spec.alt),
        _ => body_g(a, spec.prec, spec.alt, upper),
    };
    pad(spec, sign, "", &body, true)
}

/// One of `%d %i` applied to `v`.
pub(crate) fn format_signed(spec: &Spec, v: i64) -> Vec<u8> {
    let sign = if v < 0 {
        "-"
    } else if spec.plus {
        "+"
    } else if spec.space {
        " "
    } else {
        ""
    };
    let mut digits = v.unsigned_abs().to_string();
    if let Some(p) = spec.prec {
        if p == 0 && v == 0 {
            digits.clear();
        }
        while digits.len() < p {
            digits.insert(0, '0');
        }
    }
    pad(spec, sign, "", &digits, spec.prec.is_none())
}

/// One of `%u %o %x %X` applied to `v`.
pub(crate) fn format_unsigned(spec: &Spec, conv: u8, v: u64) -> Vec<u8> {
    let mut digits = match conv {
        b'o' => format!("{:o}", v),
        b'x' => format!("{:x}", v),
        b'X' => format!("{:X}", v),
        _ => v.to_string(),
    };
    if let Some(p) = spec.prec {
        if p == 0 && v == 0 {
            digits.clear();
        }
        while digits.len() < p {
            digits.insert(0, '0');
        }
    }
    let mut prefix = "";
    if spec.alt {
        match conv {
            b'o' if !digits.starts_with('0') => digits.insert(0, '0'),
            b'x' if v != 0 => prefix = "0x",
            b'X' if v != 0 => prefix = "0X",
            _ => {}
        }
    }
    pad(spec, "", prefix, &digits, spec.prec.is_none())
}

/// `%s` and `%c`: plain padding of bytes.
pub(crate) fn format_bytes(spec: &Spec, s: &[u8]) -> Vec<u8> {
    let s = match spec.prec {
        Some(p) if p < s.len() => &s[..p],
        _ => s,
    };
    let fill = spec.width.saturating_sub(s.len());
    let mut out = Vec::with_capacity(s.len() + fill);
    if spec.minus {
        out.extend_from_slice(s);
        out.resize(out.len() + fill, b' ');
    } else {
        // glibc pads strings with zeros when asked to, odd as that is.
        out.resize(fill, if spec.zero { b'0' } else { b' ' });
        out.extend_from_slice(s);
    }
    out
}

// ----- doubles to C integers -----
//
// The reference converts a number to an integer with a C cast, and what a
// cast gives for a NaN or a value the integer type cannot hold is left to
// the processor. A build for an architecture answers as the reference built
// for that architecture does:
//
// * AArch64 (`fcvtzs`, `fcvtzu`): the value is truncated and then held to
//   the range of the destination type; a NaN is 0. This is what Rust's `as`
//   does everywhere.
// * x86-64 (`cvttsd2si`, as gcc uses it): the instruction converts to a
//   signed 32-bit or 64-bit integer and answers with the most negative one,
//   the "integer indefinite", for a NaN and for anything out of range. The
//   unsigned types have no instruction of their own and are built from the
//   signed 64-bit one.
//
// Any other architecture is given the AArch64 rule; none was checked.
//
// There is one function for each type the reference casts a double to. It
// never casts one straight to `unsigned int` or to a type narrower than
// `int`; gcc would convert to 64 bits (x86-64, `unsigned int`) or to an
// `int` (the narrower ones) and keep the low bits. `luaL_checkint` and
// `luaL_optint` are `(int)` of a `lua_Integer`, so they are `to_i64` and
// then the low 32 bits, not `to_i32`.

/// What `cvttsd2si` leaves in a 64-bit register.
#[inline]
fn x86_i64(x: f64) -> i64 {
    // No double lies between -2^63 - 1 and -2^63, so these bounds are the
    // values whose truncation fits. A NaN fails both comparisons.
    if (-9223372036854775808.0..9223372036854775808.0).contains(&x) {
        x as i64
    } else {
        i64::MIN
    }
}

/// What `cvttsd2si` leaves in a 32-bit register.
#[inline]
fn x86_i32(x: f64) -> i32 {
    if x > -2147483649.0 && x < 2147483648.0 {
        x as i32
    } else {
        i32::MIN
    }
}

/// gcc's sequence for a 64-bit unsigned destination: below 2^63 the signed
/// conversion, whose bits are taken as they are; from 2^63 up, 2^63 is
/// subtracted, the rest converted and the top bit flipped. A NaN is not
/// "2^63 or more", so it takes the first way.
#[inline]
fn x86_u64(x: f64) -> u64 {
    const TWO63: f64 = 9223372036854775808.0;
    if x >= TWO63 {
        (x86_i64(x - TWO63) as u64) ^ (1 << 63)
    } else {
        x86_i64(x) as u64
    }
}

/// A double as a C `long long`, `ptrdiff_t` or `lua_Integer` (64 bits all):
/// the reply a script's number becomes, `lua_tointeger`, `%d`.
///
/// AArch64: truncated, held to the range, NaN as 0. x86-64: truncated, and
/// -2^63 for a NaN and for anything outside the range, large or small.
#[inline]
pub(crate) fn to_i64(x: f64) -> i64 {
    if cfg!(target_arch = "x86_64") {
        x86_i64(x)
    } else {
        x as i64
    }
}

/// A double as a C `int`: `lua_number2int`, `%c`, and the places where the
/// reference stores a number in an `int` variable.
///
/// AArch64: truncated, held to the range, NaN as 0. x86-64: truncated, and
/// -2^31 for a NaN and for anything outside the range.
#[inline]
pub(crate) fn to_i32(x: f64) -> i32 {
    if cfg!(target_arch = "x86_64") {
        x86_i32(x)
    } else {
        x as i32
    }
}

/// A double as a C `unsigned long long`, `unsigned long` or `size_t`:
/// `%u %o %x %X`, the integers `struct.pack` writes.
///
/// AArch64: truncated, held to the range (so 0 for anything negative), NaN
/// as 0. x86-64: below 2^63 the bits of the signed conversion, so -1 is
/// 2^64 - 1, and 2^63 for a NaN and for anything below -2^63; from 2^63 to
/// below 2^64 the value; 0 from 2^64 up.
#[inline]
pub(crate) fn to_u64(x: f64) -> u64 {
    if cfg!(target_arch = "x86_64") {
        x86_u64(x)
    } else {
        x as u64
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn numbers_print_like_c() {
        assert_eq!(fmt_number(1e15), "1e+15");
        assert_eq!(fmt_number(0.1), "0.1");
        assert_eq!(fmt_number(-0.0), "-0");
        assert_eq!(fmt_number(2f64.powi(63)), "9.2233720368548e+18");
        assert_eq!(fmt_number(f64::INFINITY), "inf");
        assert_eq!(fmt_number(3.0), "3");
        assert_eq!(fmt_number(1e14), "1e+14");
        assert_eq!(fmt_number(123456789012345.0), "1.2345678901234e+14");
        assert_eq!(fmt_number(1.5e-7), "1.5e-07");
    }

    /// The answers of the AArch64 references, and on any other architecture
    /// what the separate product and subtraction of an x86-64 reference
    /// come to, which is arithmetic and has not been seen on a reference.
    #[test]
    fn modulo_rounds_like_the_reference_of_this_architecture() {
        let fused = cfg!(target_arch = "aarch64");
        assert_eq!(nummod(1.0, 0.3), if fused { 0.10000000000000003 } else { 0.10000000000000009 });
        assert_eq!(nummod(2.1, 0.3), if fused { 1.6653345369377348e-16 } else { 0.0 });
        assert_eq!(nummod(133512382121586334.0, 7.0), if fused { 8.0 } else { 0.0 });
        assert_eq!(nummod(5.5, -2.0), -0.5);
        assert_eq!(nummod(-1.0, 3.0), 2.0);
        assert!(nummod(1.0, f64::INFINITY).is_nan());
        assert!(nummod(1.0, 0.0).is_nan());
    }

    const NAN: f64 = f64::NAN;
    const INF: f64 = f64::INFINITY;
    const P31: f64 = 2147483648.0;
    const P32: f64 = 4294967296.0;
    const P63: f64 = 9223372036854775808.0;
    const P64: f64 = 18446744073709551616.0;

    /// The x86-64 rules, which are plain arithmetic and so can be checked
    /// on any machine.
    #[test]
    fn casts_follow_the_x86_instruction() {
        for (x, want) in [
            (0.0, 0),
            (-0.0, 0),
            (3.99, 3),
            (-3.99, -3),
            (-1.0, -1),
            (P31, 1 << 31),
            (P32 + 5.0, (1 << 32) + 5),
            (-P32, -(1 << 32)),
            (9223372036854774784.0, i64::MAX - 1023),
            (-P63, i64::MIN),
            (P63, i64::MIN),
            (-9223372036854777856.0, i64::MIN),
            (P64, i64::MIN),
            (1e30, i64::MIN),
            (-1e30, i64::MIN),
            (INF, i64::MIN),
            (-INF, i64::MIN),
            (NAN, i64::MIN),
            (-NAN, i64::MIN),
        ] {
            assert_eq!(x86_i64(x), want, "i64 of {x}");
        }
        for (x, want) in [
            (0.0, 0),
            (3.99, 3),
            (-3.99, -3),
            (-1.0, -1),
            (2147483647.0, i32::MAX),
            (2147483647.5, i32::MAX),
            (-P31, i32::MIN),
            (-2147483648.5, i32::MIN),
            (P31, i32::MIN),
            (-2147483649.0, i32::MIN),
            (P32, i32::MIN),
            (P32 + 5.0, i32::MIN),
            (-P32, i32::MIN),
            (P63, i32::MIN),
            (-P63, i32::MIN),
            (P64, i32::MIN),
            (INF, i32::MIN),
            (-INF, i32::MIN),
            (NAN, i32::MIN),
        ] {
            assert_eq!(x86_i32(x), want, "i32 of {x}");
        }
        for (x, want) in [
            (0.0, 0),
            (3.99, 3),
            (-0.5, 0),
            (-1.0, u64::MAX),
            (-3.99, u64::MAX - 2),
            (-P31, 0xffff_ffff_8000_0000),
            (P32 + 5.0, (1 << 32) + 5),
            (9223372036854774784.0, (1 << 63) - 1024),
            (P63, 1 << 63),
            (P63 + 2048.0, (1 << 63) + 2048),
            (18446744073709549568.0, u64::MAX - 2047),
            (P64, 0),
            (1e30, 0),
            (INF, 0),
            (-P63, 1 << 63),
            (-1e30, 1 << 63),
            (-INF, 1 << 63),
            (NAN, 1 << 63),
            (-NAN, 1 << 63),
        ] {
            assert_eq!(x86_u64(x), want, "u64 of {x}");
        }
    }

    /// What this build answers: the x86-64 rule there, the AArch64 rule
    /// anywhere else. Where the two agree there is one number.
    #[test]
    fn casts_follow_the_reference_of_this_architecture() {
        let x86 = cfg!(target_arch = "x86_64");
        let pick = |on_x86: i128, elsewhere: i128| if x86 { on_x86 } else { elsewhere };
        let min64 = i64::MIN as i128;
        let max64 = i64::MAX as i128;
        for (x, on_x86, elsewhere) in [
            (3.99, 3, 3),
            (-3.99, -3, -3),
            (P32 + 5.0, (1 << 32) + 5, (1 << 32) + 5),
            (-P63, min64, min64),
            (P63, min64, max64),
            (P64, min64, max64),
            (1e30, min64, max64),
            (-1e30, min64, min64),
            (INF, min64, max64),
            (-INF, min64, min64),
            (NAN, min64, 0),
        ] {
            assert_eq!(to_i64(x) as i128, pick(on_x86, elsewhere), "i64 of {x}");
        }
        let min32 = i32::MIN as i128;
        let max32 = i32::MAX as i128;
        for (x, on_x86, elsewhere) in [
            (3.99, 3, 3),
            (-3.99, -3, -3),
            (2147483647.5, max32, max32),
            (-P31, min32, min32),
            (-2147483648.5, min32, min32),
            (P31, min32, max32),
            (-2147483649.0, min32, min32),
            (P32 + 5.0, min32, max32),
            (-P32, min32, min32),
            (P63, min32, max32),
            (INF, min32, max32),
            (-INF, min32, min32),
            (NAN, min32, 0),
        ] {
            assert_eq!(to_i32(x) as i128, pick(on_x86, elsewhere), "i32 of {x}");
        }
        let top = 1i128 << 63;
        let all = u64::MAX as i128;
        for (x, on_x86, elsewhere) in [
            (3.99, 3, 3),
            (-0.5, 0, 0),
            (-1.0, all, 0),
            (-P31, 0xffff_ffff_8000_0000, 0),
            (P32 + 5.0, (1 << 32) + 5, (1 << 32) + 5),
            (P63, top, top),
            (18446744073709549568.0, all - 2047, all - 2047),
            (P64, 0, all),
            (1e30, 0, all),
            (INF, 0, all),
            (-P63, top, 0),
            (-INF, top, 0),
            (NAN, top, 0),
        ] {
            assert_eq!(to_u64(x) as i128, pick(on_x86, elsewhere), "u64 of {x}");
        }
        // `luaL_checkint`: a `lua_Integer` cut to its low 32 bits.
        for (x, on_x86, elsewhere) in [(P32 + 5.0, 5, 5), (P31, min32, min32), (1e30, 0, -1), (INF, 0, -1), (-INF, 0, 0), (NAN, 0, 0)] {
            assert_eq!(to_i64(x) as i32 as i128, pick(on_x86, elsewhere), "int of the integer of {x}");
        }
    }

    /// A NaN the processor makes carries the sign the processor gives it,
    /// and that sign is what a script sees printed: set on x86-64, clear
    /// on AArch64. A NaN read from text is positive on both.
    #[test]
    fn a_nan_has_the_sign_of_the_processor() {
        let zero = std::hint::black_box(0.0f64);
        let inf = std::hint::black_box(f64::INFINITY);
        let negative = cfg!(target_arch = "x86_64");
        assert_eq!((zero / zero).is_sign_negative(), negative);
        assert_eq!((inf - inf).is_sign_negative(), negative);
        assert_eq!((inf * zero).is_sign_negative(), negative);
        assert_eq!(std::hint::black_box(-1.0f64).sqrt().is_sign_negative(), negative);
        assert_eq!(nummod(std::hint::black_box(5.0), inf).is_sign_negative(), negative);
        assert_eq!(nummod(std::hint::black_box(1.0), zero).is_sign_negative(), negative);
        // The NaN of `0 / 0` goes through `%`: as it is on x86-64, negated
        // by the fused instruction on AArch64.
        if cfg!(any(target_arch = "x86_64", target_arch = "aarch64")) {
            assert!(nummod(zero, zero).is_sign_negative());
        }
        assert_eq!(fmt_number(zero / zero), if negative { "-nan" } else { "nan" });
        assert_eq!(fmt_number(-(zero / zero)), if negative { "nan" } else { "-nan" });
        assert_eq!(fmt_number(str2d(b"nan").unwrap()), "nan");
        assert_eq!(fmt_number(str2d(b"-nan").unwrap()), "-nan");
    }

    #[test]
    fn strings_parse_like_strtod() {
        assert_eq!(str2d(b"0x10"), Some(16.0));
        assert_eq!(str2d(b" 0x1p4 "), Some(16.0));
        assert_eq!(str2d(b"0x.8"), Some(0.5));
        assert_eq!(str2d(b"5."), Some(5.0));
        assert_eq!(str2d(b".5"), Some(0.5));
        assert_eq!(str2d(b"1e"), None);
        assert_eq!(str2d(b"0x"), None);
        assert_eq!(str2d(b""), None);
        assert_eq!(str2d(b"1 2"), None);
        assert_eq!(str2d(b"-0x10"), Some(-16.0));
        assert_eq!(str2d(b"infinity"), Some(f64::INFINITY));
        assert!(str2d(b"nan").unwrap().is_nan());
    }
}
