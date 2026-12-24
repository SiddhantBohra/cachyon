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
/// `133512382121586334 % 7` with 8. On x86-64, where the baseline has no
/// such instruction, the product is rounded first and the same expressions
/// give 0.10000000000000009 and 0. Each build follows the reference of its
/// own architecture; only the AArch64 one could be checked.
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

/// A double as a C `long long`: truncated, saturating, NaN as 0 (what the
/// reference's 64-bit ARM build does).
#[inline]
pub(crate) fn to_i64(x: f64) -> i64 {
    x as i64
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

    /// The answers of the AArch64 references; an x86-64 one is expected to
    /// give the others, which no reference at hand could confirm.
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
