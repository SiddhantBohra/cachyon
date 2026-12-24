//! Lua 5.1 patterns: the matcher behind `string.find`, `match`, `gmatch`
//! and `gsub`.
//!
//! A backtracking matcher over bytes with the reference's semantics,
//! including its quirks: a pattern ends at its first NUL byte (use `%z` to
//! match one), and reading "one past the end" of the subject sees a zero
//! byte, as the C code sees the string's terminator.

/// Most captures a pattern may have.
pub(crate) const MAXCAPTURES: usize = 32;

/// How deep the matcher may recurse before a pattern is "too complex".
/// Stock Lua 5.1 has no limit; the Lua inside Redis has the one later
/// versions of Lua added, and counts as they do (see `match_inner`).
const MAXDEPTH: u32 = 200;

const CAP_UNFINISHED: isize = -1;
const CAP_POSITION: isize = -2;

/// A capture: where it starts in the subject and its length, or one of the
/// two markers above.
#[derive(Clone, Copy)]
pub(crate) struct Capture {
    pub(crate) init: usize,
    pub(crate) len: isize,
}

/// A failed match is `Ok(None)`; a malformed pattern is `Err(message)`.
pub(crate) type MResult = Result<Option<usize>, &'static str>;

pub(crate) struct MatchState<'a> {
    pub(crate) src: &'a [u8],
    pub(crate) pat: &'a [u8],
    pub(crate) level: usize,
    pub(crate) capture: [Capture; MAXCAPTURES],
    depth: u32,
}

fn is_punct(c: u8) -> bool {
    c.is_ascii_punctuation()
}

fn is_space(c: u8) -> bool {
    matches!(c, 9..=13 | 32)
}

fn match_class(c: u8, cl: u8) -> bool {
    let res = match cl.to_ascii_lowercase() {
        b'a' => c.is_ascii_alphabetic(),
        b'c' => c.is_ascii_control(),
        b'd' => c.is_ascii_digit(),
        b'l' => c.is_ascii_lowercase(),
        b'p' => is_punct(c),
        b's' => is_space(c),
        b'u' => c.is_ascii_uppercase(),
        b'w' => c.is_ascii_alphanumeric(),
        b'x' => c.is_ascii_hexdigit(),
        b'z' => c == 0,
        _ => return cl == c,
    };
    if cl.is_ascii_lowercase() {
        res
    } else {
        !res
    }
}

impl<'a> MatchState<'a> {
    /// A matcher for `pat` over `src`. The pattern is cut at its first NUL.
    pub(crate) fn new(src: &'a [u8], pat: &'a [u8]) -> MatchState<'a> {
        let pat = &pat[..pat.iter().position(|&c| c == 0).unwrap_or(pat.len())];
        MatchState { src, pat, level: 0, capture: [Capture { init: 0, len: 0 }; MAXCAPTURES], depth: 0 }
    }

    /// Pattern byte at `i`; 0 past the end.
    #[inline]
    fn p(&self, i: usize) -> u8 {
        self.pat.get(i).copied().unwrap_or(0)
    }

    /// Subject byte at `i`; 0 past the end.
    #[inline]
    fn s(&self, i: usize) -> u8 {
        self.src.get(i).copied().unwrap_or(0)
    }

    fn check_capture(&self, l: u8) -> Result<usize, &'static str> {
        let l = l as isize - b'1' as isize;
        if l < 0 || l as usize >= self.level || self.capture[l as usize].len == CAP_UNFINISHED {
            return Err("invalid capture index");
        }
        Ok(l as usize)
    }

    fn capture_to_close(&self) -> Result<usize, &'static str> {
        let mut level = self.level;
        while level > 0 {
            level -= 1;
            if self.capture[level].len == CAP_UNFINISHED {
                return Ok(level);
            }
        }
        Err("invalid pattern capture")
    }

    /// The index just past the single-character class starting at `p`.
    fn class_end(&self, p: usize) -> Result<usize, &'static str> {
        let c = self.p(p);
        let mut p = p + 1;
        match c {
            b'%' => {
                if p >= self.pat.len() {
                    return Err("malformed pattern (ends with '%')");
                }
                Ok(p + 1)
            }
            b'[' => {
                if self.p(p) == b'^' {
                    p += 1;
                }
                loop {
                    if p >= self.pat.len() {
                        return Err("malformed pattern (missing ']')");
                    }
                    let c = self.p(p);
                    p += 1;
                    if c == b'%' && p < self.pat.len() {
                        p += 1;
                    }
                    if self.p(p) == b']' {
                        break;
                    }
                }
                Ok(p + 1)
            }
            _ => Ok(p),
        }
    }

    /// Does `c` belong to the set whose `[` is at `p` and `]` at `ec`?
    fn match_bracket_class(&self, c: u8, p: usize, ec: usize) -> bool {
        let mut p = p;
        let mut sig = true;
        if self.p(p + 1) == b'^' {
            sig = false;
            p += 1;
        }
        loop {
            p += 1;
            if p >= ec {
                break;
            }
            if self.p(p) == b'%' {
                p += 1;
                if match_class(c, self.p(p)) {
                    return sig;
                }
            } else if self.p(p + 1) == b'-' && p + 2 < ec {
                p += 2;
                if self.p(p - 2) <= c && c <= self.p(p) {
                    return sig;
                }
            } else if self.p(p) == c {
                return sig;
            }
        }
        !sig
    }

    fn single_match(&self, c: u8, p: usize, ep: usize) -> bool {
        match self.p(p) {
            b'.' => true,
            b'%' => match_class(c, self.p(p + 1)),
            b'[' => self.match_bracket_class(c, p, ep - 1),
            pc => pc == c,
        }
    }

    fn match_balance(&self, s: usize, p: usize) -> MResult {
        if p >= self.pat.len() || p + 1 >= self.pat.len() {
            return Err("unbalanced pattern");
        }
        if self.s(s) != self.p(p) || s >= self.src.len() {
            // At the end of the subject the C code compares with the
            // terminator, which no pattern byte can equal.
            return Ok(None);
        }
        let b = self.p(p);
        let e = self.p(p + 1);
        let mut cont = 1;
        let mut s = s + 1;
        while s < self.src.len() {
            let c = self.src[s];
            if c == e {
                cont -= 1;
                if cont == 0 {
                    return Ok(Some(s + 1));
                }
            } else if c == b {
                cont += 1;
            }
            s += 1;
        }
        Ok(None)
    }

    fn max_expand(&mut self, s: usize, p: usize, ep: usize) -> MResult {
        let mut i = 0usize;
        while s + i < self.src.len() && self.single_match(self.src[s + i], p, ep) {
            i += 1;
        }
        loop {
            if let Some(r) = self.do_match(s + i, ep + 1)? {
                return Ok(Some(r));
            }
            if i == 0 {
                return Ok(None);
            }
            i -= 1;
        }
    }

    fn min_expand(&mut self, s: usize, p: usize, ep: usize) -> MResult {
        let mut s = s;
        loop {
            if let Some(r) = self.do_match(s, ep + 1)? {
                return Ok(Some(r));
            }
            if s < self.src.len() && self.single_match(self.src[s], p, ep) {
                s += 1;
            } else {
                return Ok(None);
            }
        }
    }

    fn start_capture(&mut self, s: usize, p: usize, what: isize) -> MResult {
        let level = self.level;
        if level >= MAXCAPTURES {
            return Err("too many captures");
        }
        self.capture[level] = Capture { init: s, len: what };
        self.level = level + 1;
        let r = self.do_match(s, p)?;
        if r.is_none() {
            self.level -= 1;
        }
        Ok(r)
    }

    fn end_capture(&mut self, s: usize, p: usize) -> MResult {
        let l = self.capture_to_close()?;
        self.capture[l].len = s as isize - self.capture[l].init as isize;
        let r = self.do_match(s, p)?;
        if r.is_none() {
            self.capture[l].len = CAP_UNFINISHED;
        }
        Ok(r)
    }

    fn match_capture(&self, s: usize, l: u8) -> MResult {
        let l = self.check_capture(l)?;
        let c = self.capture[l];
        if c.len < 0 {
            // A position capture has no text: the reference takes its
            // marker for an enormous length, which nothing can match.
            return Ok(None);
        }
        let len = c.len as usize;
        if self.src.len() - s >= len && self.src[c.init..c.init + len] == self.src[s..s + len] {
            Ok(Some(s + len))
        } else {
            Ok(None)
        }
    }

    /// Matches the pattern from index `p` against the subject from `s`.
    /// Returns the index the match ends at.
    pub(crate) fn do_match(&mut self, s: usize, p: usize) -> MResult {
        self.depth += 1;
        if self.depth > MAXDEPTH {
            self.depth -= 1;
            return Err("pattern too complex");
        }
        let r = self.match_inner(s, p);
        self.depth -= 1;
        r
    }

    fn match_inner(&mut self, s: usize, p: usize) -> MResult {
        let mut s = s;
        let mut p = p;
        loop {
            if p >= self.pat.len() {
                return Ok(Some(s));
            }
            match self.pat[p] {
                b'(' => {
                    return if self.p(p + 1) == b')' {
                        self.start_capture(s, p + 2, CAP_POSITION)
                    } else {
                        self.start_capture(s, p + 1, CAP_UNFINISHED)
                    };
                }
                b')' => return self.end_capture(s, p + 1),
                b'%' if self.p(p + 1) == b'b' => {
                    match self.match_balance(s, p + 2)? {
                        Some(ns) => s = ns,
                        None => return Ok(None),
                    }
                    p += 4;
                    continue;
                }
                b'%' if self.p(p + 1) == b'f' => {
                    p += 2;
                    if self.p(p) != b'[' {
                        return Err("missing '[' after '%f' in pattern");
                    }
                    let ep = self.class_end(p)?;
                    let previous = if s == 0 { 0 } else { self.src[s - 1] };
                    if self.match_bracket_class(previous, p, ep - 1) || !self.match_bracket_class(self.s(s), p, ep - 1) {
                        return Ok(None);
                    }
                    p = ep;
                    continue;
                }
                b'%' if self.p(p + 1).is_ascii_digit() => {
                    match self.match_capture(s, self.p(p + 1))? {
                        Some(ns) => s = ns,
                        None => return Ok(None),
                    }
                    p += 2;
                    continue;
                }
                b'$' if p + 1 == self.pat.len() => {
                    return Ok(if s == self.src.len() { Some(s) } else { None });
                }
                _ => {}
            }
            let ep = self.class_end(p)?;
            let suffix = self.p(ep);
            if !(s < self.src.len() && self.single_match(self.src[s], p, ep)) {
                // Nothing here for the item to take. Where its suffix
                // allows that, the rest of the pattern is tried at this
                // depth, not one deeper: it is what keeps a run of items
                // that match nothing from counting against the limit.
                if matches!(suffix, b'*' | b'?' | b'-') {
                    p = ep + 1;
                    continue;
                }
                return Ok(None);
            }
            match suffix {
                b'?' => {
                    if let Some(r) = self.do_match(s + 1, ep + 1)? {
                        return Ok(Some(r));
                    }
                    p = ep + 1;
                }
                b'+' => return self.max_expand(s + 1, p, ep),
                b'*' => return self.max_expand(s, p, ep),
                b'-' => return self.min_expand(s, p, ep),
                _ => {
                    s += 1;
                    p = ep;
                }
            }
        }
    }

    /// Capture `i` of a match of the subject's `s..e`: its bytes, or its
    /// position for a `()` capture. With no captures, capture 0 is the
    /// whole match.
    pub(crate) fn get_capture(&self, i: usize, s: usize, e: usize) -> Result<CapValue<'a>, &'static str> {
        if i >= self.level {
            if i == 0 {
                Ok(CapValue::Str(&self.src[s..e]))
            } else {
                Err("invalid capture index")
            }
        } else {
            let c = self.capture[i];
            if c.len == CAP_UNFINISHED {
                return Err("unfinished capture");
            }
            if c.len == CAP_POSITION {
                Ok(CapValue::Pos(c.init + 1))
            } else {
                Ok(CapValue::Str(&self.src[c.init..c.init + c.len as usize]))
            }
        }
    }

    /// How many values a match yields: its captures, or the whole match.
    pub(crate) fn ncaptures(&self, whole: bool) -> usize {
        if self.level == 0 && whole {
            1
        } else {
            self.level
        }
    }
}

pub(crate) enum CapValue<'a> {
    Str(&'a [u8]),
    Pos(usize),
}

/// The first occurrence of `needle` in `hay`.
pub(crate) fn memfind(hay: &[u8], needle: &[u8]) -> Option<usize> {
    if needle.is_empty() {
        return Some(0);
    }
    if needle.len() > hay.len() {
        return None;
    }
    let first = needle[0];
    let last = hay.len() - needle.len();
    let mut i = 0;
    while i <= last {
        match hay[i..=last].iter().position(|&c| c == first) {
            None => return None,
            Some(off) => {
                i += off;
                if &hay[i..i + needle.len()] == needle {
                    return Some(i);
                }
                i += 1;
            }
        }
    }
    None
}
