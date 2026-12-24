//! The lexer: bytes of a chunk to tokens, with Lua 5.1's error messages.

use super::number;
use super::value::{LStr, StrPool};

#[derive(Clone, Copy, Debug, PartialEq)]
pub(crate) enum Tok {
    /// A single-byte token such as `+` or `(`.
    Ch(u8),
    And,
    Break,
    Do,
    Else,
    Elseif,
    End,
    False,
    For,
    Function,
    If,
    In,
    Local,
    Nil,
    Not,
    Or,
    Repeat,
    Return,
    Then,
    True,
    Until,
    While,
    Concat,
    Dots,
    Eq,
    Ge,
    Le,
    Ne,
    Number(f64),
    Name(LStr),
    Str(LStr),
    Eos,
}

const RESERVED: [(&str, Tok); 21] = [
    ("and", Tok::And),
    ("break", Tok::Break),
    ("do", Tok::Do),
    ("else", Tok::Else),
    ("elseif", Tok::Elseif),
    ("end", Tok::End),
    ("false", Tok::False),
    ("for", Tok::For),
    ("function", Tok::Function),
    ("if", Tok::If),
    ("in", Tok::In),
    ("local", Tok::Local),
    ("nil", Tok::Nil),
    ("not", Tok::Not),
    ("or", Tok::Or),
    ("repeat", Tok::Repeat),
    ("return", Tok::Return),
    ("then", Tok::Then),
    ("true", Tok::True),
    ("until", Tok::Until),
    ("while", Tok::While),
];

/// How a token reads in an error message.
pub(crate) fn tok2str(t: Tok) -> String {
    match t {
        Tok::Ch(c) => {
            if c.is_ascii_control() {
                format!("char({})", c)
            } else {
                // Bytes above 127 are written as they are.
                String::from_utf8_lossy(&[c]).into_owned()
            }
        }
        Tok::Concat => "..".into(),
        Tok::Dots => "...".into(),
        Tok::Eq => "==".into(),
        Tok::Ge => ">=".into(),
        Tok::Le => "<=".into(),
        Tok::Ne => "~=".into(),
        Tok::Number(_) => "<number>".into(),
        Tok::Name(_) => "<name>".into(),
        Tok::Str(_) => "<string>".into(),
        Tok::Eos => "<eof>".into(),
        other => {
            for (s, t) in RESERVED.iter() {
                if *t == other {
                    return (*s).into();
                }
            }
            "?".into()
        }
    }
}

/// A compile error: the finished message, as bytes (it may quote the
/// source, which need not be UTF-8).
pub(crate) struct SyntaxError(pub(crate) Vec<u8>);

/// What a chunk is called in messages: `@name` is a file name and shows as
/// `name`, `=name` shows as `name`, anything else is source text and shows
/// as `[string "first line..."]`. All are cut to fit `IDSIZE` bytes: the
/// reference gives a compile error [`SRC_COMPILE`] bytes of room and a
/// runtime error [`SRC_RUNTIME`].
pub(crate) fn chunkid<const IDSIZE: usize>(source: &[u8]) -> Vec<u8> {
    // A NUL ends the name, as it would a C string.
    let source = &source[..source.iter().position(|&c| c == 0).unwrap_or(source.len())];
    let mut out = Vec::new();
    if source.first() == Some(&b'=') {
        let s = &source[1..];
        out.extend_from_slice(&s[..s.len().min(IDSIZE - 1)]);
    } else if source.first() == Some(&b'@') {
        let s = &source[1..];
        // The reference's sizes count the terminating NUL of its buffers.
        let bufflen = IDSIZE - (" '...' ".len() + 1);
        if s.len() > bufflen {
            out.extend_from_slice(b"...");
            out.extend_from_slice(&s[s.len() - bufflen..]);
        } else {
            out.extend_from_slice(s);
        }
    } else {
        let cstr = source;
        let mut len = cstr.iter().position(|&c| c == b'\n' || c == b'\r').unwrap_or(cstr.len());
        let bufflen = IDSIZE - (" [string \"...\"] ".len() + 1);
        if len > bufflen {
            len = bufflen;
        }
        out.extend_from_slice(b"[string \"");
        out.extend_from_slice(&cstr[..len]);
        if len < cstr.len() {
            out.extend_from_slice(b"...");
        }
        out.extend_from_slice(b"\"]");
    }
    out
}

/// Room for a chunk's name in a compile error.
pub(crate) const SRC_COMPILE: usize = 80;
/// Room for a chunk's name in a runtime error.
pub(crate) const SRC_RUNTIME: usize = 60;

pub(crate) struct Lexer<'a> {
    src: &'a [u8],
    pos: usize,
    /// Current byte, or -1 at the end.
    cur: i32,
    pub(crate) line: i32,
    pub(crate) lastline: i32,
    pub(crate) t: Tok,
    ahead: Option<Tok>,
    buf: Vec<u8>,
    pub(crate) source: LStr,
    chunk: Vec<u8>,
    pub(crate) strs: &'a mut StrPool,
}

const EOZ: i32 = -1;

fn is_alpha(c: i32) -> bool {
    (0..256).contains(&c) && (c as u8).is_ascii_alphabetic()
}
fn is_digit(c: i32) -> bool {
    (0..256).contains(&c) && (c as u8).is_ascii_digit()
}
fn is_alnum(c: i32) -> bool {
    is_alpha(c) || is_digit(c)
}
fn is_space(c: i32) -> bool {
    matches!(c, 32 | 9 | 10 | 11 | 12 | 13)
}

impl<'a> Lexer<'a> {
    pub(crate) fn new(src: &'a [u8], source: LStr, strs: &'a mut StrPool) -> Lexer<'a> {
        let chunk = chunkid::<SRC_COMPILE>(strs.get(source));
        let mut l = Lexer {
            src,
            pos: 0,
            cur: EOZ,
            line: 1,
            lastline: 1,
            t: Tok::Eos,
            ahead: None,
            buf: Vec::new(),
            source,
            chunk,
            strs,
        };
        l.advance();
        l
    }

    #[inline]
    fn advance(&mut self) {
        if self.pos < self.src.len() {
            self.cur = self.src[self.pos] as i32;
            self.pos += 1;
        } else {
            self.cur = EOZ;
        }
    }

    #[inline]
    fn save_and_next(&mut self) {
        self.buf.push(self.cur as u8);
        self.advance();
    }

    fn txt_token(&self, t: Tok) -> Vec<u8> {
        match t {
            Tok::Name(_) | Tok::Str(_) | Tok::Number(_) => self.buf.clone(),
            // A byte that is no token of its own is quoted as it is, not
            // as text.
            Tok::Ch(c) if c >= 0x80 => vec![c],
            _ => tok2str(t).into_bytes(),
        }
    }

    fn error_at(&self, msg: &str, near: Option<Vec<u8>>) -> SyntaxError {
        let mut m = self.chunk.clone();
        m.extend_from_slice(format!(":{}: {}", self.line, msg).as_bytes());
        if let Some(n) = near {
            m.extend_from_slice(b" near '");
            // The reference prints the token with `%s`, which stops at a NUL.
            let end = n.iter().position(|&c| c == 0).unwrap_or(n.len());
            m.extend_from_slice(&n[..end]);
            m.push(b'\'');
        }
        SyntaxError(m)
    }

    /// An error found while scanning; `t` says what to quote.
    fn lex_error(&self, msg: &str, t: Option<Tok>) -> SyntaxError {
        // The reference numbers a one-byte token by its byte and takes
        // token 0 to mean "none": at a NUL it quotes nothing.
        let t = t.filter(|t| *t != Tok::Ch(0));
        self.error_at(msg, t.map(|t| self.txt_token(t)))
    }

    /// An error at the current token.
    pub(crate) fn syntax_error(&self, msg: &str) -> SyntaxError {
        self.lex_error(msg, Some(self.t))
    }

    /// An error message with the chunk and line but no token.
    pub(crate) fn plain_error(&self, msg: &str) -> SyntaxError {
        self.error_at(msg, None)
    }

    fn inc_line(&mut self) -> Result<(), SyntaxError> {
        let old = self.cur;
        self.advance();
        if (self.cur == b'\n' as i32 || self.cur == b'\r' as i32) && self.cur != old {
            self.advance();
        }
        self.line += 1;
        if self.line >= i32::MAX - 2 {
            return Err(self.syntax_error("chunk has too many lines"));
        }
        Ok(())
    }

    pub(crate) fn next(&mut self) -> Result<(), SyntaxError> {
        self.lastline = self.line;
        self.t = match self.ahead.take() {
            Some(t) => t,
            None => self.lex()?,
        };
        Ok(())
    }

    pub(crate) fn lookahead(&mut self) -> Result<Tok, SyntaxError> {
        let t = self.lex()?;
        self.ahead = Some(t);
        Ok(t)
    }

    /// Takes the current byte if it is one of `set`. The reference looks
    /// the byte up in a C string, where the terminator is found too: a NUL
    /// in the source passes for any of the set.
    fn check_next(&mut self, set: &[u8]) -> bool {
        if self.cur != 0 && !(self.cur > 0 && set.contains(&(self.cur as u8))) {
            return false;
        }
        self.save_and_next();
        true
    }

    fn read_numeral(&mut self) -> Result<Tok, SyntaxError> {
        loop {
            self.save_and_next();
            if !(is_digit(self.cur) || self.cur == b'.' as i32) {
                break;
            }
        }
        if self.check_next(b"Ee") {
            self.check_next(b"+-");
        }
        while is_alnum(self.cur) || self.cur == b'_' as i32 {
            self.save_and_next();
        }
        // The text is converted as a C string: a NUL taken above ends it.
        let end = self.buf.iter().position(|&c| c == 0).unwrap_or(self.buf.len());
        match number::str2d(&self.buf[..end]) {
            Some(n) => Ok(Tok::Number(n)),
            None => Err(self.lex_error("malformed number", Some(Tok::Number(0.0)))),
        }
    }

    /// Counts the `=` of a long bracket. Returns the count if a second `[`
    /// or `]` follows, else minus the count minus one.
    fn skip_sep(&mut self) -> i32 {
        let mut count = 0;
        let s = self.cur;
        self.save_and_next();
        while self.cur == b'=' as i32 {
            self.save_and_next();
            count += 1;
        }
        if self.cur == s {
            count
        } else {
            -count - 1
        }
    }

    fn read_long_string(&mut self, is_string: bool, sep: i32) -> Result<Option<LStr>, SyntaxError> {
        self.save_and_next();
        if self.cur == b'\n' as i32 || self.cur == b'\r' as i32 {
            self.inc_line()?;
        }
        loop {
            match self.cur {
                EOZ => {
                    let what = if is_string { "unfinished long string" } else { "unfinished long comment" };
                    return Err(self.lex_error(what, Some(Tok::Eos)));
                }
                // An opening bracket inside is ordinary text: the Lua
                // inside Redis is built without stock 5.1's complaint
                // about nested `[[`.
                c if c == b']' as i32 => {
                    if self.skip_sep() == sep {
                        self.save_and_next();
                        break;
                    }
                }
                c if c == b'\n' as i32 || c == b'\r' as i32 => {
                    self.buf.push(b'\n');
                    self.inc_line()?;
                    if !is_string {
                        self.buf.clear();
                    }
                }
                _ => {
                    if is_string {
                        self.save_and_next();
                    } else {
                        self.advance();
                    }
                }
            }
        }
        if is_string {
            let n = 2 + sep as usize;
            let s = &self.buf[n..self.buf.len() - n];
            Ok(Some(self.strs.intern(s)))
        } else {
            Ok(None)
        }
    }

    fn read_string(&mut self, del: i32) -> Result<Tok, SyntaxError> {
        self.save_and_next();
        while self.cur != del {
            match self.cur {
                EOZ => return Err(self.lex_error("unfinished string", Some(Tok::Eos))),
                c if c == b'\n' as i32 || c == b'\r' as i32 => {
                    return Err(self.lex_error("unfinished string", Some(Tok::Str(self.source))));
                }
                c if c == b'\\' as i32 => {
                    self.advance();
                    let c: u8 = match self.cur {
                        c if c == b'a' as i32 => 7,
                        c if c == b'b' as i32 => 8,
                        c if c == b'f' as i32 => 12,
                        c if c == b'n' as i32 => b'\n',
                        c if c == b'r' as i32 => b'\r',
                        c if c == b't' as i32 => b'\t',
                        c if c == b'v' as i32 => 11,
                        c if c == b'\n' as i32 || c == b'\r' as i32 => {
                            self.buf.push(b'\n');
                            self.inc_line()?;
                            continue;
                        }
                        EOZ => continue,
                        c => {
                            if !is_digit(c) {
                                // Any other character stands for itself.
                                self.save_and_next();
                            } else {
                                let mut i = 0;
                                let mut v: i32 = 0;
                                loop {
                                    v = 10 * v + (self.cur - b'0' as i32);
                                    self.advance();
                                    i += 1;
                                    if !(i < 3 && is_digit(self.cur)) {
                                        break;
                                    }
                                }
                                if v > 255 {
                                    return Err(self.lex_error("escape sequence too large", Some(Tok::Str(self.source))));
                                }
                                self.buf.push(v as u8);
                            }
                            continue;
                        }
                    };
                    self.buf.push(c);
                    self.advance();
                }
                _ => self.save_and_next(),
            }
        }
        self.save_and_next();
        let s = &self.buf[1..self.buf.len() - 1];
        Ok(Tok::Str(self.strs.intern(s)))
    }

    fn lex(&mut self) -> Result<Tok, SyntaxError> {
        self.buf.clear();
        loop {
            let c = self.cur;
            if c == EOZ {
                return Ok(Tok::Eos);
            }
            match c as u8 {
                b'\n' | b'\r' => {
                    self.inc_line()?;
                }
                b'-' => {
                    self.advance();
                    if self.cur != b'-' as i32 {
                        return Ok(Tok::Ch(b'-'));
                    }
                    self.advance();
                    if self.cur == b'[' as i32 {
                        let sep = self.skip_sep();
                        self.buf.clear();
                        if sep >= 0 {
                            self.read_long_string(false, sep)?;
                            self.buf.clear();
                            continue;
                        }
                    }
                    while self.cur != b'\n' as i32 && self.cur != b'\r' as i32 && self.cur != EOZ {
                        self.advance();
                    }
                }
                b'[' => {
                    let sep = self.skip_sep();
                    if sep >= 0 {
                        let s = self.read_long_string(true, sep)?;
                        return Ok(Tok::Str(s.unwrap_or(self.source)));
                    } else if sep == -1 {
                        return Ok(Tok::Ch(b'['));
                    } else {
                        return Err(self.lex_error("invalid long string delimiter", Some(Tok::Str(self.source))));
                    }
                }
                b'=' => {
                    self.advance();
                    if self.cur != b'=' as i32 {
                        return Ok(Tok::Ch(b'='));
                    }
                    self.advance();
                    return Ok(Tok::Eq);
                }
                b'<' => {
                    self.advance();
                    if self.cur != b'=' as i32 {
                        return Ok(Tok::Ch(b'<'));
                    }
                    self.advance();
                    return Ok(Tok::Le);
                }
                b'>' => {
                    self.advance();
                    if self.cur != b'=' as i32 {
                        return Ok(Tok::Ch(b'>'));
                    }
                    self.advance();
                    return Ok(Tok::Ge);
                }
                b'~' => {
                    self.advance();
                    if self.cur != b'=' as i32 {
                        return Ok(Tok::Ch(b'~'));
                    }
                    self.advance();
                    return Ok(Tok::Ne);
                }
                b'"' | b'\'' => {
                    return self.read_string(c);
                }
                b'.' => {
                    self.save_and_next();
                    if self.check_next(b".") {
                        if self.check_next(b".") {
                            return Ok(Tok::Dots);
                        }
                        return Ok(Tok::Concat);
                    }
                    if !is_digit(self.cur) {
                        return Ok(Tok::Ch(b'.'));
                    }
                    return self.read_numeral();
                }
                _ => {
                    if is_space(c) {
                        self.advance();
                        continue;
                    }
                    if is_digit(c) {
                        return self.read_numeral();
                    }
                    if is_alpha(c) || c == b'_' as i32 {
                        loop {
                            self.save_and_next();
                            if !(is_alnum(self.cur) || self.cur == b'_' as i32) {
                                break;
                            }
                        }
                        for (s, t) in RESERVED.iter() {
                            if s.as_bytes() == &self.buf[..] {
                                return Ok(*t);
                            }
                        }
                        return Ok(Tok::Name(self.strs.intern(&self.buf)));
                    }
                    self.advance();
                    return Ok(Tok::Ch(c as u8));
                }
            }
        }
    }
}
