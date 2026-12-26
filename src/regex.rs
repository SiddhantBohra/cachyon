//! The regular expressions of `ARGREP ... RE`: the dialect of the TRE library
//! Redis 8.12 compiles them with (POSIX extended syntax plus TRE's own
//! extensions), matched byte by byte, with only "does it match anywhere" as
//! the answer.
//!
//! Everything here was learnt from the replies of a Redis 8.12.2, pattern by
//! pattern; the tables in the tests are those replies. What the dialect has:
//!
//! * `|`, `(...)`, `(?:...)`, `*`, `+`, `?`, `{n}`, `{n,}`, `{,m}`, `{n,m}`
//!   (at most 255), each also with a `?` after it (lazy, which changes
//!   nothing for a yes-or-no answer); `.` (any byte, a newline too), `^`
//!   and `$` (the ends of the text only), bracket expressions with ranges
//!   and the classes `[:alnum:]` `[:alpha:]` `[:cntrl:]` `[:digit:]`
//!   `[:graph:]` `[:lower:]` `[:print:]` `[:punct:]` `[:space:]` `[:upper:]`
//!   `[:xdigit:]`, and no escapes inside brackets.
//! * `\w \W \s \S \d \D`, `\t \n \r \f \e \a`, `\b \B \< \>`, `\xHH` and
//!   `\x{H...}`, `\Q...\E` (everything literal), and any other escaped
//!   character standing for itself. `\1`..`\9` are back references, which
//!   Redis refuses.
//! * `(?i)`, `(?n)` (`.` stops matching a newline), `(?U)` and `(?r)` (no
//!   effect here), with `-` to turn off, `(?i:...)`, and `(?#comment)`.
//!
//! and its oddities, kept because the reference has them:
//!
//! * a quantifier with nothing before it applies to the empty string, so
//!   `*a` is `a` and `{2}` matches everything; a `)` that closes nothing is
//!   a literal;
//! * flags given as `(?i)` last to the end of the pattern and swallow what
//!   follows as one group: `x(?i)a|b` is `x(a|b)`, and a `)` after them
//!   closes the enclosing group early for alternation: `y(x(?i)a)c|d` is
//!   `y(xac|d)`;
//! * `*` or `+` right after `*`, `+`, `?` or `}` is an error, but after a
//!   lazy mark it is not (`a*?*`);
//! * inside `{}` TRE also reads the settings of its approximate matching
//!   (`{~1}`, `{+1}`, `{ 1i<2}`...). They are read by the same rules and
//!   then ignored: the match is exact. The reference could not be asked
//!   about most of them: several (`a{1,2~1}`) end its process;
//! * a zero byte in the text counts as the end of the text for `$`, `\b`
//!   and `\B` (though matching goes on beyond it): `a+$` matches `a\0b`;
//! * `\x` and `\Q` at the very end of the pattern stand for a zero byte.
//!
//! One thing is not kept: a pattern that ends inside a class name right
//! after its second colon (`[[:alpha:`) makes the reference read past the
//! end of the pattern, with answers that change from one time to the next
//! (a match, no match, `Out of memory`). Here it is `Missing ']'`.
//!
//! Redis does not hand every pattern to TRE. One that is only literal text,
//! optionally with `^` in front and `$` behind, or only literal alternatives
//! separated by `|`, it searches for itself, and there two things differ: a
//! zero byte is not an end for `$`, and with `NOCASE` an escaped letter
//! (`\A`, `\x41`) matches in either case, which under TRE it does not. That
//! path is followed here too ([`literal_form`]). The reference takes it for
//! some more shapes whose exact limits were not found (single groups such
//! as `(a)$`, small bracket sets such as `[ab]$`, some alternations in a
//! group): for those the TRE rules above are used, so they differ from the
//! reference in those same two things and nothing else.
//!
//! The matcher is a simulation of the pattern's automaton, one set of states
//! per byte of text, so its time is bounded by pattern size times text size
//! whatever the pattern. Counted repeats are written out; a pattern that
//! would need more than [`MAX_STATES`] states, or nests deeper than
//! [`MAX_DEPTH`], is refused with TRE's `Out of memory`. (The reference
//! accepts `(a{255}){255}`, as this does; `((a{255}){255}){255}` ends its
//! process.)

/// Why a pattern was refused.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum RegexError {
    /// The pattern is not a regular expression; the text is the library's
    /// message, as Redis passes it on (`Missing ')'`).
    Invalid(&'static str),
    /// The pattern is well formed but uses a back reference, which Redis
    /// refuses.
    BackReference,
}

/// The most automaton states a pattern may need.
pub const MAX_STATES: u64 = 1 << 20;

/// The deepest nesting of groups and repeats a pattern may have.
pub const MAX_DEPTH: u32 = 1000;

const BADPAT: &str = "Invalid regexp";
const ECOLLATE: &str = "Unknown collating element";
const ECTYPE: &str = "Unknown character class name";
const EESCAPE: &str = "Trailing backslash";
const ESUBREG: &str = "Invalid back reference";
const EBRACK: &str = "Missing ']'";
const EPAREN: &str = "Missing ')'";
const EBRACE: &str = "Missing '}'";
const BADBR: &str = "Invalid contents of {}";
const ERANGE: &str = "Invalid character range";
const ESPACE: &str = "Out of memory";
const BADRPT: &str = "Invalid use of repetition operators";
const BADMAX: &str = "Maximum repetition in {} larger than 255";

/// The largest count a `{}` may hold.
const DUP_MAX: i64 = 255;

/// A compiled pattern.
#[derive(Debug, Clone)]
pub struct Regex {
    kind: Kind,
}

#[derive(Debug, Clone)]
enum Kind {
    /// Literal text Redis searches for itself.
    Literal(Literal),
    /// Everything else.
    Program(Program),
}

impl Regex {
    /// Compile `pattern`; with `nocase`, letters match in either case.
    pub fn new(pattern: &[u8], nocase: bool) -> Result<Regex, RegexError> {
        if let Some(literal) = literal_form(pattern, nocase) {
            return Ok(Regex { kind: Kind::Literal(literal) });
        }
        let mut parser = Parser {
            text: pattern,
            pos: 0,
            end: pattern.len(),
            cflags: if nocase { ICASE } else { 0 },
            groups: 0,
            max_backref: -1,
        };
        let node = parser.parse().map_err(RegexError::Invalid)?;
        if parser.max_backref > parser.groups {
            return Err(RegexError::Invalid(ESUBREG));
        }
        if parser.max_backref >= 0 {
            return Err(RegexError::BackReference);
        }
        let program = Program::compile(&node.ast).map_err(RegexError::Invalid)?;
        Ok(Regex { kind: Kind::Program(program) })
    }

    /// True if the pattern matches somewhere in `text`.
    pub fn is_match(&self, text: &[u8]) -> bool {
        match &self.kind {
            Kind::Literal(literal) => literal.is_match(text),
            Kind::Program(program) => program.is_match(text),
        }
    }
}

// ---------------------------------------------------------------------------
// Literal patterns
// ---------------------------------------------------------------------------

/// A pattern that is only text: one string, perhaps tied to the start or
/// the end, or several alternatives.
#[derive(Debug, Clone)]
struct Literal {
    alternatives: Vec<Vec<u8>>,
    at_start: bool,
    at_end: bool,
    nocase: bool,
}

impl Literal {
    fn is_match(&self, text: &[u8]) -> bool {
        let same = |a: &[u8], b: &[u8]| {
            if self.nocase {
                a.eq_ignore_ascii_case(b)
            } else {
                a == b
            }
        };
        self.alternatives.iter().any(|wanted| {
            if wanted.len() > text.len() {
                return false;
            }
            match (self.at_start, self.at_end) {
                (true, true) => same(text, wanted),
                (true, false) => same(&text[..wanted.len()], wanted),
                (false, true) => same(&text[text.len() - wanted.len()..], wanted),
                (false, false) => {
                    wanted.is_empty() || text.windows(wanted.len()).any(|window| same(window, wanted))
                }
            }
        })
    }
}

/// The literal a pattern stands for, if it is one of the shapes Redis
/// searches for without TRE: `text`, `^text`, `text$`, `^text$`, or
/// `text|text|...`. `text` is made of ordinary characters and of escapes
/// that stand for one character.
fn literal_form(pattern: &[u8], nocase: bool) -> Option<Literal> {
    let at_start = pattern.first() == Some(&b'^');
    let mut alternatives = vec![Vec::new()];
    let mut at_end = false;
    let mut pos = usize::from(at_start);
    while pos < pattern.len() {
        let byte = pattern[pos];
        pos += 1;
        match byte {
            // A zero byte is left to the general rules.
            0 | b'(' | b'[' | b'{' | b'+' | b'.' | b'?' | b'^' | b'*' => return None,
            b'$' => {
                if pos != pattern.len() {
                    return None;
                }
                at_end = true;
            }
            b'|' => alternatives.push(Vec::new()),
            b'\\' => {
                let escaped = *pattern.get(pos)?;
                pos += 1;
                let literal = match escaped {
                    b'b' | b'd' | b's' | b'w' | b'B' | b'D' | b'S' | b'W' | b'<' | b'>' | b'Q' | 0 => return None,
                    b'0'..=b'9' => return None,
                    b't' => b'\t',
                    b'n' => b'\n',
                    b'r' => b'\r',
                    b'f' => 0x0c,
                    b'e' => 0x1b,
                    b'a' => 0x07,
                    b'x' => {
                        let (value, next) = literal_hex(pattern, pos)?;
                        pos = next;
                        value
                    }
                    other => other,
                };
                alternatives.last_mut()?.push(literal);
            }
            other => alternatives.last_mut()?.push(other),
        }
    }
    if (at_start || at_end) && alternatives.len() > 1 {
        return None;
    }
    // Nothing to search for (`^$`, `a|`): the general rules.
    if alternatives.iter().any(Vec::is_empty) {
        return None;
    }
    Some(Literal { alternatives, at_start, at_end, nocase })
}

/// A well-formed hexadecimal escape whose `\x` ends at `pos`: one or two
/// digits, or digits in braces, naming one byte. Its value and where it
/// ends.
fn literal_hex(pattern: &[u8], mut pos: usize) -> Option<(u8, usize)> {
    let digit = |at: usize| pattern.get(at).and_then(|&byte| char::from(byte).to_digit(16));
    if pattern.get(pos) == Some(&b'{') {
        pos += 1;
        let mut value = 0u32;
        let mut digits = 0;
        while let Some(next) = digit(pos) {
            value = value.checked_mul(16)?.checked_add(next)?;
            digits += 1;
            pos += 1;
        }
        if digits == 0 || digits > 8 || pattern.get(pos) != Some(&b'}') {
            return None;
        }
        return Some((u8::try_from(value).ok()?, pos + 1));
    }
    let mut value = digit(pos)?;
    pos += 1;
    if let Some(next) = digit(pos) {
        value = value * 16 + next;
        pos += 1;
    }
    Some((value as u8, pos))
}

// ---------------------------------------------------------------------------
// The syntax tree
// ---------------------------------------------------------------------------

/// A set of bytes.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
struct Set([u64; 4]);

impl Set {
    fn all() -> Set {
        Set([u64::MAX; 4])
    }

    fn one(byte: u8) -> Set {
        let mut set = Set::default();
        set.add(byte);
        set
    }

    fn add(&mut self, byte: u8) {
        self.0[usize::from(byte >> 6)] |= 1 << (byte & 63);
    }

    fn remove(&mut self, byte: u8) {
        self.0[usize::from(byte >> 6)] &= !(1 << (byte & 63));
    }

    fn has(&self, byte: u8) -> bool {
        self.0[usize::from(byte >> 6)] & (1 << (byte & 63)) != 0
    }


}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Assertion {
    /// `^`
    Start,
    /// `$`
    End,
    /// `\<`
    WordStart,
    /// `\>`
    WordEnd,
    /// `\b`
    Boundary,
    /// `\B`
    NotBoundary,
}

#[derive(Debug)]
enum Ast {
    Empty,
    Set(Set),
    Assert(Assertion),
    Cat(Vec<Ast>),
    Alt(Vec<Ast>),
    /// At least `min` and at most `max` times; no `max` is no limit.
    Repeat(Box<Ast>, u32, Option<u32>),
}

impl Drop for Ast {
    fn drop(&mut self) {
        if matches!(self, Ast::Empty | Ast::Set(_) | Ast::Assert(_)) {
            return;
        }
        let mut stack = Vec::new();
        let take = |node: &mut Ast, stack: &mut Vec<Ast>| match node {
            Ast::Cat(parts) | Ast::Alt(parts) => stack.append(parts),
            Ast::Repeat(inner, _, _) => stack.push(std::mem::replace(inner.as_mut(), Ast::Empty)),
            Ast::Empty | Ast::Set(_) | Ast::Assert(_) => {}
        };
        take(self, &mut stack);
        while let Some(mut node) = stack.pop() {
            take(&mut node, &mut stack);
        }
    }
}

/// A tree and how deeply it nests.
struct Node {
    ast: Ast,
    depth: u32,
}

impl Node {
    fn leaf(ast: Ast) -> Node {
        Node { ast, depth: 1 }
    }

    fn empty() -> Node {
        Node::leaf(Ast::Empty)
    }

    fn set(set: Set) -> Node {
        Node::leaf(Ast::Set(set))
    }

    fn cat(mut left: Node, right: Node) -> Node {
        let depth = left.depth.max(right.depth);
        if let Ast::Cat(parts) = &mut left.ast {
            // `depth` of a chain stays that of its deepest part plus one.
            parts.push(right.ast);
            Node { ast: left.ast, depth: left.depth.max(right.depth + 1) }
        } else {
            Node { ast: Ast::Cat(vec![left.ast, right.ast]), depth: depth + 1 }
        }
    }

    fn alt(mut left: Node, right: Node) -> Node {
        let depth = left.depth.max(right.depth);
        if let Ast::Alt(parts) = &mut left.ast {
            parts.push(right.ast);
            Node { ast: left.ast, depth: left.depth.max(right.depth + 1) }
        } else {
            Node { ast: Ast::Alt(vec![left.ast, right.ast]), depth: depth + 1 }
        }
    }

    fn repeat(inner: Node, min: u32, max: Option<u32>) -> Node {
        Node { ast: Ast::Repeat(Box::new(inner.ast), min, max), depth: inner.depth + 1 }
    }
}

// ---------------------------------------------------------------------------
// The parser
// ---------------------------------------------------------------------------

const ICASE: u32 = 1;
const NEWLINE: u32 = 2;
const LITERAL: u32 = 4;
const RIGHT_ASSOC: u32 = 8;
const UNGREEDY: u32 = 16;

/// What the parser has still to do, innermost last. The parser is the
/// reference library's own stack machine, step for step, because its
/// oddities (see the module documentation) come from the order of these
/// steps and not from any grammar.
enum Step {
    Re,
    Branch,
    Piece,
    Catenation,
    PostCatenation(Node),
    Union,
    PostUnion(Node),
    Postfix,
    Atom,
    RestoreFlags(u32),
}

struct Parser<'a> {
    text: &'a [u8],
    pos: usize,
    end: usize,
    cflags: u32,
    /// Capturing groups seen so far.
    groups: i32,
    /// The highest back reference seen, -1 for none.
    max_backref: i32,
}

/// The escapes that are short for a longer pattern.
fn expand_macro(name: u8) -> Option<&'static [u8]> {
    Some(match name {
        b't' => b"\t",
        b'n' => b"\n",
        b'r' => b"\r",
        b'f' => b"\x0c",
        b'e' => b"\x1b",
        b'a' => b"\x07",
        b'w' => b"[[:alnum:]_]",
        b'W' => b"[^[:alnum:]_]",
        b's' => b"[[:space:]]",
        b'S' => b"[^[:space:]]",
        b'd' => b"[[:digit:]]",
        b'D' => b"[^[:digit:]]",
        _ => return None,
    })
}

/// The bytes of a named class, in the C locale.
fn class_set(name: &[u8]) -> Option<Set> {
    let test: fn(u8) -> bool = match name {
        b"alnum" => |byte| byte.is_ascii_alphanumeric(),
        b"alpha" => |byte| byte.is_ascii_alphabetic(),
        b"cntrl" => |byte| byte.is_ascii_control(),
        b"digit" => |byte| byte.is_ascii_digit(),
        b"graph" => |byte| byte.is_ascii_graphic(),
        b"lower" => |byte| byte.is_ascii_lowercase(),
        b"print" => |byte| byte.is_ascii_graphic() || byte == b' ',
        b"punct" => |byte| byte.is_ascii_punctuation(),
        b"space" => |byte| matches!(byte, b' ' | b'\t' | b'\n' | b'\r' | 0x0b | 0x0c),
        b"upper" => |byte| byte.is_ascii_uppercase(),
        b"xdigit" => |byte| byte.is_ascii_hexdigit(),
        _ => return None,
    };
    let mut set = Set::default();
    for byte in 0..=255u8 {
        if test(byte) {
            set.add(byte);
        }
    }
    Some(set)
}

/// The same letter in the other case, for a letter.
fn other_case(byte: u8) -> Option<u8> {
    byte.is_ascii_alphabetic().then_some(byte ^ 0x20)
}

impl Parser<'_> {
    /// The byte `ahead` places on, or zero beyond the end: the reference
    /// reads its pattern as a C string in a few places, and finds the zero
    /// that ends it.
    fn at(&self, ahead: usize) -> u8 {
        match self.pos.checked_add(ahead) {
            Some(index) if index < self.end => self.text[index],
            _ => 0,
        }
    }

    fn literal(&self, byte: u8) -> Node {
        let mut set = Set::one(byte);
        if self.cflags & ICASE != 0 {
            if let Some(other) = other_case(byte) {
                set.add(other);
            }
        }
        Node::set(set)
    }

    fn parse(&mut self) -> Result<Node, &'static str> {
        let mut stack = vec![Step::Re];
        let mut result = Node::empty();
        let mut depth = 0u32;
        // Flags a `\Q` turned on, for `\E` to turn off.
        let mut temporary = 0u32;
        while let Some(step) = stack.pop() {
            if result.depth > MAX_DEPTH {
                return Err(ESPACE);
            }
            match step {
                Step::Re => {
                    if self.cflags & LITERAL == 0 {
                        stack.push(Step::Union);
                    }
                    stack.push(Step::Branch);
                }
                Step::Branch => {
                    stack.push(Step::Catenation);
                    stack.push(Step::Piece);
                }
                Step::Piece => {
                    if self.cflags & LITERAL == 0 {
                        stack.push(Step::Postfix);
                    }
                    stack.push(Step::Atom);
                }
                Step::Catenation => {
                    if self.pos >= self.end {
                        continue;
                    }
                    let byte = self.at(0);
                    if self.cflags & LITERAL == 0 && (byte == b'|' || (byte == b')' && depth > 0)) {
                        continue;
                    }
                    stack.push(Step::Catenation);
                    stack.push(Step::PostCatenation(std::mem::replace(&mut result, Node::empty())));
                    stack.push(Step::Piece);
                }
                Step::PostCatenation(left) => {
                    let right = std::mem::replace(&mut result, Node::empty());
                    result = Node::cat(left, right);
                }
                Step::Union => {
                    if self.pos >= self.end || self.cflags & LITERAL != 0 {
                        continue;
                    }
                    match self.at(0) {
                        b'|' => {
                            stack.push(Step::Union);
                            stack.push(Step::PostUnion(std::mem::replace(&mut result, Node::empty())));
                            stack.push(Step::Branch);
                            self.pos += 1;
                        }
                        b')' => {
                            self.pos += 1;
                            depth = depth.saturating_sub(1);
                        }
                        _ => {}
                    }
                }
                Step::PostUnion(left) => {
                    let right = std::mem::replace(&mut result, Node::empty());
                    result = Node::alt(left, right);
                }
                Step::Postfix => {
                    if self.pos >= self.end || self.cflags & LITERAL != 0 {
                        continue;
                    }
                    match self.at(0) {
                        operator @ (b'*' | b'+' | b'?') => {
                            if self.pos + 1 < self.end {
                                match self.at(1) {
                                    b'?' => self.pos += 1,
                                    b'*' | b'+' => return Err(BADRPT),
                                    _ => {}
                                }
                            }
                            self.pos += 1;
                            let (min, max) = match operator {
                                b'*' => (0, None),
                                b'+' => (1, None),
                                _ => (0, Some(1)),
                            };
                            let inner = std::mem::replace(&mut result, Node::empty());
                            result = Node::repeat(inner, min, max);
                            stack.push(Step::Postfix);
                        }
                        b'{' => {
                            self.pos += 1;
                            let inner = std::mem::replace(&mut result, Node::empty());
                            result = self.parse_bound(inner)?;
                            stack.push(Step::Postfix);
                        }
                        _ => {}
                    }
                }
                Step::RestoreFlags(flags) => self.cflags = flags,
                Step::Atom => {
                    let special = self.pos < self.end && self.cflags & LITERAL == 0;
                    match self.at(0) {
                        b'(' if special && self.at(1) == b'?' => {
                            let mut flags = self.cflags;
                            let mut on = true;
                            self.pos += 2;
                            loop {
                                let flag = match self.at(0) {
                                    b'i' => ICASE,
                                    b'n' => NEWLINE,
                                    b'r' => RIGHT_ASSOC,
                                    b'U' => UNGREEDY,
                                    b'-' => {
                                        self.pos += 1;
                                        on = false;
                                        continue;
                                    }
                                    b':' => {
                                        self.pos += 1;
                                        depth += 1;
                                        break;
                                    }
                                    b'#' => {
                                        while self.pos < self.end && self.at(0) != b')' {
                                            self.pos += 1;
                                        }
                                        if self.pos >= self.end {
                                            return Err(BADPAT);
                                        }
                                        self.pos += 1;
                                        break;
                                    }
                                    b')' => {
                                        self.pos += 1;
                                        break;
                                    }
                                    _ => return Err(BADPAT),
                                };
                                if on {
                                    flags |= flag;
                                } else {
                                    flags &= !flag;
                                }
                                self.pos += 1;
                            }
                            stack.push(Step::RestoreFlags(self.cflags));
                            stack.push(Step::Re);
                            self.cflags = flags;
                        }
                        b'(' if special => {
                            depth += 1;
                            self.pos += 1;
                            self.groups += 1;
                            stack.push(Step::Re);
                        }
                        b')' if special && depth > 0 => result = Node::empty(),
                        b'[' if special => {
                            self.pos += 1;
                            result = self.parse_bracket()?;
                        }
                        b'\\' if special => {
                            if let Some(node) = self.parse_escape(&mut stack, &mut temporary)? {
                                result = node;
                            }
                        }
                        b'.' if special => {
                            let mut set = Set::all();
                            if self.cflags & NEWLINE != 0 {
                                set.remove(b'\n');
                            }
                            result = Node::set(set);
                            self.pos += 1;
                        }
                        b'^' if special => {
                            result = Node::leaf(Ast::Assert(Assertion::Start));
                            self.pos += 1;
                        }
                        b'$' if special => {
                            result = Node::leaf(Ast::Assert(Assertion::End));
                            self.pos += 1;
                        }
                        byte => {
                            if temporary != 0 && self.pos + 1 < self.end && byte == b'\\' && self.at(1) == b'E' {
                                self.cflags &= !temporary;
                                temporary = 0;
                                self.pos += 2;
                                stack.push(Step::Piece);
                                continue;
                            }
                            if self.cflags & LITERAL == 0
                                && (self.pos >= self.end || matches!(byte, b'*' | b'|' | b'{' | b'+' | b'?'))
                            {
                                result = Node::empty();
                                continue;
                            }
                            result = self.literal(byte);
                            self.pos += 1;
                        }
                    }
                }
            }
        }
        if depth > 0 {
            return Err(EPAREN);
        }
        Ok(result)
    }

    /// An atom that starts with a backslash. `None` when the escape only
    /// changed the state of the parser (`\Q`).
    fn parse_escape(&mut self, stack: &mut Vec<Step>, temporary: &mut u32) -> Result<Option<Node>, &'static str> {
        if self.pos + 1 < self.end {
            if let Some(expansion) = expand_macro(self.at(1)) {
                let mut inner = Parser {
                    text: expansion,
                    pos: 0,
                    end: expansion.len(),
                    cflags: self.cflags,
                    groups: self.groups,
                    max_backref: self.max_backref,
                };
                let node = inner.parse()?;
                self.pos += 2;
                return Ok(Some(node));
            }
        }
        if self.pos + 1 >= self.end {
            return Err(EESCAPE);
        }
        if self.at(1) == b'Q' {
            self.cflags |= LITERAL;
            *temporary |= LITERAL;
            self.pos += 2;
            stack.push(Step::Atom);
            return Ok(None);
        }
        self.pos += 1;
        let assertion = match self.at(0) {
            b'b' => Some(Assertion::Boundary),
            b'B' => Some(Assertion::NotBoundary),
            b'<' => Some(Assertion::WordStart),
            b'>' => Some(Assertion::WordEnd),
            _ => None,
        };
        if let Some(assertion) = assertion {
            self.pos += 1;
            return Ok(Some(Node::leaf(Ast::Assert(assertion))));
        }
        if self.at(0) == b'x' {
            self.pos += 1;
            let hex = |byte: u8| char::from(byte).to_digit(16);
            if self.pos < self.end && self.at(0) != b'{' {
                let mut value = 0;
                for _ in 0..2 {
                    if let Some(digit) = (self.pos < self.end).then(|| hex(self.at(0))).flatten() {
                        value = value * 16 + digit;
                        self.pos += 1;
                    }
                }
                return Ok(Some(Node::set(Set::one(value as u8))));
            }
            if self.pos < self.end {
                self.pos += 1;
                let mut value = 0u32;
                let mut digits = 0;
                loop {
                    if self.pos < self.end && self.at(0) == b'}' {
                        break;
                    }
                    match (self.pos < self.end && digits < 8).then(|| hex(self.at(0))).flatten() {
                        Some(digit) => {
                            value = value.saturating_mul(16).saturating_add(digit);
                            digits += 1;
                            self.pos += 1;
                        }
                        None => return Err(EBRACE),
                    }
                }
                self.pos += 1;
                // A value no byte has matches nothing.
                let set = u8::try_from(value).map(Set::one).unwrap_or_default();
                return Ok(Some(Node::set(set)));
            }
            // `\x` at the very end: the zero that ends the pattern.
        }
        let byte = self.at(0);
        self.pos += 1;
        if byte.is_ascii_digit() {
            self.max_backref = self.max_backref.max(i32::from(byte - b'0'));
            return Ok(Some(Node::empty()));
        }
        Ok(Some(Node::set(Set::one(byte))))
    }

    /// A bracket expression, from after its `[`.
    fn parse_bracket(&mut self) -> Result<Node, &'static str> {
        let negate = self.pos < self.end && self.at(0) == b'^';
        if negate {
            self.pos += 1;
        }
        let start = self.pos;
        let icase = self.cflags & ICASE != 0;
        // The ranges, in the order the reference library collects them.
        let mut items: Vec<(i32, i32)> = Vec::new();
        loop {
            if self.pos >= self.end {
                // Beyond the end only after a class name that the end of
                // the pattern cut off (`[[:alpha:`), where the reference
                // reads on into memory that is not the pattern's.
                return Err(EBRACK);
            }
            let byte = self.at(0);
            if byte == b']' && self.pos > start {
                self.pos += 1;
                break;
            }
            let (min, max);
            if self.pos + 2 < self.end && self.at(1) == b'-' && self.at(2) != b']' {
                (min, max) = (byte, self.at(2));
                self.pos += 3;
                if min > max {
                    return Err(ERANGE);
                }
            } else if self.pos + 1 < self.end && byte == b'[' && matches!(self.at(1), b'.' | b'=') {
                return Err(ECOLLATE);
            } else if self.pos + 1 < self.end && byte == b'[' && self.at(1) == b':' {
                let mut close = self.pos + 2;
                while close < self.end && self.text[close] != b':' {
                    close += 1;
                }
                if close == self.end {
                    return Err(ECTYPE);
                }
                let class = class_set(&self.text[self.pos + 2..close]).ok_or(ECTYPE)?;
                // One item for every run of bytes in the class (or, without
                // regard to case, with a case in it).
                let member = |byte: u8| {
                    class.has(byte) || (icase && other_case(byte).is_some_and(|other| class.has(other)))
                };
                let mut run: Option<i32> = None;
                for candidate in 0..=256i32 {
                    let inside = candidate < 256 && member(candidate as u8);
                    match (run, inside) {
                        (None, true) => run = Some(candidate),
                        (Some(from), false) => {
                            items.push((from, candidate - 1));
                            run = None;
                        }
                        _ => {}
                    }
                }
                // Whatever follows the colon is taken for the `]`.
                self.pos = close + 2;
                continue;
            } else {
                if byte == b'-' && self.pos + 1 < self.end && self.at(1) != b']' && self.pos != start {
                    return Err(ERANGE);
                }
                (min, max) = (byte, byte);
                self.pos += 1;
            }
            items.push((i32::from(min), i32::from(max)));
            if icase {
                // The other case of every run of letters, a range each.
                let mut at = i32::from(min);
                while at <= i32::from(max) {
                    let Some(first) = other_case(at as u8) else {
                        at += 1;
                        continue;
                    };
                    let lower = (at as u8).is_ascii_lowercase();
                    let mut last = first;
                    at += 1;
                    while at <= i32::from(max)
                        && at < 256
                        && (at as u8).is_ascii_lowercase() == lower
                        && other_case(at as u8) == Some(last + 1)
                    {
                        last += 1;
                        at += 1;
                    }
                    items.push((i32::from(first), i32::from(last)));
                }
            }
        }
        let mut set = Set::default();
        let mut add = |from: i32, to: i32| {
            for member in from.max(0)..=to.min(255) {
                set.add(member as u8);
            }
        };
        if !negate {
            for (min, max) in items {
                add(min, max);
            }
            return Ok(Node::set(set));
        }
        // The complement, as the reference library builds it: the gaps
        // between the ranges in order of where they start. A range that
        // starts inside an earlier one moves the end of the covered stretch
        // but not the start of the next gap, so what it adds beyond the
        // earlier range is not left out: `[^aa-c]` matches `b`.
        items.sort_by_key(|&(min, _)| min);
        let (mut gap, mut covered) = (0, 0);
        for (min, max) in items {
            if min < covered {
                covered = covered.max(max + 1);
            } else {
                add(gap, min - 1);
                gap = max + 1;
                covered = max + 1;
            }
        }
        add(gap, 255);
        Ok(Node::set(set))
    }

    /// A run of digits as a number, or -1 if there is none. `at` is moved
    /// past it.
    fn parse_int(&self, at: &mut usize) -> i64 {
        let mut value = -1i64;
        while *at < self.end && self.text[*at].is_ascii_digit() {
            value = value.max(0).saturating_mul(10).saturating_add(i64::from(self.text[*at] - b'0'));
            *at += 1;
        }
        value
    }

    /// A `{...}` from after its `{`, applied to `inner`.
    fn parse_bound(&mut self, inner: Node) -> Result<Node, &'static str> {
        let byte = |at: usize| if at < self.end { self.text[at] } else { 0 };
        let mut at = self.pos;
        let mut min = self.parse_int(&mut at);
        let mut max = min;
        let mut comma = false;
        if at < self.end && self.text[at] == b',' {
            at += 1;
            max = self.parse_int(&mut at);
            comma = true;
        }
        if max >= 0 && min > max {
            return Err(BADBR);
        }
        if max > DUP_MAX || min > DUP_MAX {
            return Err(BADMAX);
        }
        // The settings of approximate matching, read as the library reads
        // them and then dropped.
        let mut settings = false;
        let (mut counts_set, mut costs_set) = (false, false);
        loop {
            let before = at;
            let mut done = false;
            if !counts_set {
                while at + 1 < self.end && !done {
                    match self.text[at] {
                        b'+' | b'-' | b'#' | b'~' => {
                            at += 1;
                            self.parse_int(&mut at);
                            counts_set = true;
                            settings = true;
                        }
                        b',' => {
                            at += 1;
                            done = true;
                            settings = true;
                        }
                        b' ' => {
                            at += 1;
                            settings = true;
                        }
                        _ => done = true,
                    }
                }
            }
            done = false;
            if !costs_set {
                while at + 1 < self.end && !done {
                    match self.text[at] {
                        b'+' | b' ' => {
                            at += 1;
                            settings = true;
                        }
                        b'<' => {
                            at += 1;
                            while byte(at) == b' ' {
                                at += 1;
                            }
                            self.parse_int(&mut at);
                            costs_set = true;
                            settings = true;
                        }
                        b',' => {
                            at += 1;
                            done = true;
                            settings = true;
                        }
                        b'0'..=b'9' => {
                            self.parse_int(&mut at);
                            if !matches!(byte(at), b'i' | b'd' | b's') {
                                return Err(BADBR);
                            }
                            at += 1;
                            costs_set = true;
                            settings = true;
                        }
                        _ => done = true,
                    }
                }
            }
            if before == at {
                break;
            }
        }
        if at >= self.end {
            return Err(EBRACE);
        }
        if self.text[at] != b'}' {
            return Err(BADBR);
        }
        at += 1;
        if min < 0 && max < 0 && !comma && !settings {
            return Err(BADBR);
        }
        if at < self.end {
            match self.text[at] {
                b'?' => at += 1,
                b'*' | b'+' => return Err(BADRPT),
                _ => {}
            }
        }
        self.pos = at;
        if comma {
            min = min.max(0);
        } else if min < 0 {
            // Only settings: once.
            (min, max) = (1, 1);
        }
        if min == 0 && max == 0 {
            return Ok(Node::empty());
        }
        Ok(Node::repeat(inner, min as u32, (max >= 0).then_some(max as u32)))
    }
}

// ---------------------------------------------------------------------------
// The automaton
// ---------------------------------------------------------------------------

/// The tree with what the reference library works out for every node: whether
/// it can match nothing, and which assertions it then insists on.
///
/// The library builds its automaton from the characters of the pattern alone.
/// A part that can match the empty string is not walked through when it does:
/// it is replaced by the assertions of one fixed empty path through it, the
/// first alternative that can be empty, and the body of a repeat if that can.
/// So `$*` and `$?` are `$`, and `(^|\b)x` is `(^|)x`... never `\bx`.
struct Info<'a> {
    kind: InfoKind<'a>,
    nullable: bool,
    /// The assertions of the empty path, a bit each.
    empty: u8,
}

enum InfoKind<'a> {
    /// Matches no character: the empty string or an assertion.
    Nothing,
    Set(&'a Set),
    Cat(Vec<Info<'a>>),
    Alt(Vec<Info<'a>>),
    Repeat(Box<Info<'a>>, u32, Option<u32>),
}

impl Drop for Info<'_> {
    fn drop(&mut self) {
        fn take<'a>(node: &mut Info<'a>, stack: &mut Vec<Info<'a>>) {
            match &mut node.kind {
                InfoKind::Cat(parts) | InfoKind::Alt(parts) => stack.append(parts),
                InfoKind::Repeat(inner, _, _) => {
                    let empty = Info { kind: InfoKind::Nothing, nullable: false, empty: 0 };
                    stack.push(std::mem::replace(inner.as_mut(), empty));
                }
                InfoKind::Nothing | InfoKind::Set(_) => {}
            }
        }
        if matches!(self.kind, InfoKind::Nothing | InfoKind::Set(_)) {
            return;
        }
        let mut stack = Vec::new();
        take(self, &mut stack);
        while let Some(mut node) = stack.pop() {
            take(&mut node, &mut stack);
        }
    }
}

fn info(ast: &Ast) -> Info<'_> {
    enum Step<'a> {
        Visit(&'a Ast),
        CombineCat(usize),
        CombineAlt(usize),
        CombineRepeat(u32, Option<u32>),
    }
    let mut stack = vec![Step::Visit(ast)];
    let mut values: Vec<Info<'_>> = Vec::new();
    while let Some(step) = stack.pop() {
        match step {
            Step::Visit(node) => match node {
                Ast::Empty => values.push(Info { kind: InfoKind::Nothing, nullable: true, empty: 0 }),
                Ast::Assert(assertion) => {
                    values.push(Info { kind: InfoKind::Nothing, nullable: true, empty: 1 << (*assertion as u8) })
                }
                Ast::Set(set) => values.push(Info { kind: InfoKind::Set(set), nullable: false, empty: 0 }),
                Ast::Cat(parts) => {
                    stack.push(Step::CombineCat(parts.len()));
                    for part in parts.iter().rev() {
                        stack.push(Step::Visit(part));
                    }
                }
                Ast::Alt(parts) => {
                    stack.push(Step::CombineAlt(parts.len()));
                    for part in parts.iter().rev() {
                        stack.push(Step::Visit(part));
                    }
                }
                Ast::Repeat(inner, min, max) => {
                    stack.push(Step::CombineRepeat(*min, *max));
                    stack.push(Step::Visit(inner));
                }
            },
            Step::CombineCat(count) => {
                let start = values.len() - count;
                let parts: Vec<Info<'_>> = values.drain(start..).collect();
                let nullable = parts.iter().all(|part| part.nullable);
                let empty = parts.iter().fold(0, |all, part| all | part.empty);
                values.push(Info { kind: InfoKind::Cat(parts), nullable, empty: if nullable { empty } else { 0 } });
            }
            Step::CombineAlt(count) => {
                let start = values.len() - count;
                let parts: Vec<Info<'_>> = values.drain(start..).collect();
                let first = parts.iter().find(|part| part.nullable);
                let (nullable, empty) = (first.is_some(), first.map_or(0, |part| part.empty));
                values.push(Info { kind: InfoKind::Alt(parts), nullable, empty });
            }
            Step::CombineRepeat(min, max) => {
                let inner = values.pop().unwrap();
                let (nullable, empty) = (min == 0 || inner.nullable, inner.empty);
                values.push(Info { kind: InfoKind::Repeat(Box::new(inner), min, max), nullable, empty });
            }
        }
    }
    values.pop().unwrap()
}

/// Whether the library writes a repeat out as copies: any count above one.
/// `x{2,}` becomes `xxx*` and `x{1,3}` becomes `x(x(x|)|)`, a sequence in
/// which every copy that takes no character is passed by the assertions of
/// `x`'s empty path. `x*`, `x+`, `x?` and `x{1}` stay one node, which is
/// left after any round without them: `a(b|^)+` matches `ab`, and
/// `a(b|^){1,2}` does not.
fn written_out(min: u32, max: Option<u32>) -> bool {
    min > 1 || max.is_some_and(|max| max > 1)
}

#[derive(Debug, Clone, Copy)]
enum Inst {
    /// Take this byte and go on to the next instruction.
    Byte(u8),
    /// Take a byte of the set with this index.
    Set(u32),
    /// Go on at either place.
    Split(u32, u32),
    Jump(u32),
    /// Go on if all these assertions hold.
    Assert(u8),
    Fail,
    Match,
}

#[derive(Debug, Clone)]
struct Program {
    insts: Vec<Inst>,
    sets: Vec<Set>,
}

/// One part of a sequence.
#[derive(Clone, Copy)]
struct Part<'a> {
    node: &'a Info<'a>,
    /// Whether it may be matched again and again.
    again: bool,
    /// The assertions that let it be passed without a character, if it can
    /// be.
    skip: Option<u8>,
}

/// An upper bound of the instructions `ast` compiles to, saturating.
fn size(ast: &Ast) -> u64 {
    enum Step<'a> {
        Visit(&'a Ast),
        CombineCat(usize),
        CombineAlt(usize),
        CombineRepeat(u64),
    }
    let mut stack = vec![Step::Visit(ast)];
    let mut values: Vec<u64> = Vec::new();
    while let Some(step) = stack.pop() {
        match step {
            Step::Visit(node) => match node {
                Ast::Empty | Ast::Set(_) | Ast::Assert(_) => values.push(1),
                Ast::Cat(parts) => {
                    stack.push(Step::CombineCat(parts.len()));
                    for part in parts.iter().rev() {
                        stack.push(Step::Visit(part));
                    }
                }
                Ast::Alt(parts) => {
                    stack.push(Step::CombineAlt(parts.len()));
                    for part in parts.iter().rev() {
                        stack.push(Step::Visit(part));
                    }
                }
                Ast::Repeat(inner, min, max) => {
                    let copies = u64::from(max.unwrap_or(min + 1).max(1));
                    stack.push(Step::CombineRepeat(copies));
                    stack.push(Step::Visit(inner));
                }
            },
            Step::CombineCat(count) => {
                let start = values.len() - count;
                let total = values.drain(start..).fold(2u64, u64::saturating_add).saturating_add(8 * count as u64);
                values.push(total);
            }
            Step::CombineAlt(count) => {
                let start = values.len() - count;
                let total = values.drain(start..).fold(0u64, u64::saturating_add).saturating_add(2 * count as u64);
                values.push(total);
            }
            Step::CombineRepeat(copies) => {
                let inner = values.pop().unwrap();
                values.push(inner.saturating_add(8).saturating_mul(copies).saturating_add(2));
            }
        }
    }
    values.pop().unwrap()
}

impl Program {
    fn compile(ast: &Ast) -> Result<Program, &'static str> {
        if size(ast) >= MAX_STATES {
            return Err(ESPACE);
        }
        let root = info(ast);
        let mut program = Program { insts: Vec::new(), sets: Vec::new() };
        if root.nullable {
            // split body, empty; empty: assert; jump match; body
            program.insts.push(Inst::Split(3, 1));
            program.insts.push(Inst::Assert(root.empty));
            program.insts.push(Inst::Jump(0));
            program.emit(&root);
            let end = program.here();
            program.insts[2] = Inst::Jump(end);
        } else {
            program.emit(&root);
        }
        program.insts.push(Inst::Match);
        Ok(program)
    }

    fn here(&self) -> u32 {
        self.insts.len() as u32
    }

    /// The code for every way `node` can match at least one character. It
    /// is entered at its first instruction and left past its last.
    ///
    /// Iterative so nesting up to [`MAX_DEPTH`] does not overflow the stack
    /// even in unoptimized builds.
    fn emit(&mut self, root: &Info) {
        enum Seq<'a> {
            Cat(&'a [Info<'a>]),
            Repeat { node: &'a Info<'a>, min: u32, max: Option<u32>, written: bool, total: usize },
        }
        impl<'a> Seq<'a> {
            fn len(&self) -> usize {
                match self {
                    Seq::Cat(parts) => parts.len(),
                    Seq::Repeat { total, .. } => *total,
                }
            }
            fn get(&self, index: usize) -> Part<'a> {
                match self {
                    Seq::Cat(parts) => {
                        let node = &parts[index];
                        Part { node, again: false, skip: node.nullable.then_some(node.empty) }
                    }
                    Seq::Repeat { node, min, max, written, .. } => {
                        if !*written {
                            Part { node, again: max.is_none(), skip: None }
                        } else if index < *min as usize {
                            Part { node, again: false, skip: node.nullable.then_some(node.empty) }
                        } else {
                            Part { node, again: max.is_none(), skip: Some(node.empty) }
                        }
                    }
                }
            }
        }
        enum Task<'a> {
            Node(&'a Info<'a>),
            AltStep { parts: &'a [Info<'a>], index: usize, jumps: Vec<u32> },
            AltAfter { parts: &'a [Info<'a>], index: usize, split: u32, jumps: Vec<u32> },
            SeqStep { seq: Seq<'a>, index: usize, to_fresh: Option<u32>, to_after: Vec<u32> },
            SeqAfterBody { seq: Seq<'a>, index: usize, body: u32, again: bool, to_fresh: Option<u32>, to_after: Vec<u32> },
        }

        let mut stack = vec![Task::Node(root)];
        while let Some(task) = stack.pop() {
            match task {
                Task::Node(node) => match &node.kind {
                    InfoKind::Nothing => self.insts.push(Inst::Fail),
                    InfoKind::Set(set) => {
                        let mut only = None;
                        if set.0.iter().map(|word| word.count_ones()).sum::<u32>() == 1 {
                            only = (0..=255u8).find(|&byte| set.has(byte));
                        }
                        match only {
                            Some(byte) => self.insts.push(Inst::Byte(byte)),
                            None => {
                                let index = match self.sets.iter().position(|known| known == *set) {
                                    Some(index) => index,
                                    None => {
                                        self.sets.push(**set);
                                        self.sets.len() - 1
                                    }
                                };
                                self.insts.push(Inst::Set(index as u32));
                            }
                        }
                    }
                    InfoKind::Alt(parts) => {
                        stack.push(Task::AltStep { parts, index: 0, jumps: Vec::new() });
                    }
                    InfoKind::Cat(parts) => {
                        stack.push(Task::SeqStep { seq: Seq::Cat(parts), index: 0, to_fresh: None, to_after: Vec::new() });
                    }
                    InfoKind::Repeat(inner, min, max) => {
                        let written = written_out(*min, *max);
                        let total = if !written {
                            1
                        } else {
                            *min as usize + max.map_or(1, |max| (max - *min) as usize)
                        };
                        stack.push(Task::SeqStep {
                            seq: Seq::Repeat { node: inner, min: *min, max: *max, written, total },
                            index: 0,
                            to_fresh: None,
                            to_after: Vec::new(),
                        });
                    }
                },
                Task::AltStep { parts, index, jumps } => {
                    // split A, next; A: part; jump end; next: ...
                    if index >= parts.len() {
                        let end = self.here();
                        for jump in jumps {
                            self.insts[jump as usize] = Inst::Jump(end);
                        }
                        continue;
                    }
                    let last = index + 1 == parts.len();
                    let split = self.here();
                    if !last {
                        self.insts.push(Inst::Split(split + 1, 0));
                    }
                    stack.push(Task::AltAfter { parts, index, split, jumps });
                    stack.push(Task::Node(&parts[index]));
                }
                Task::AltAfter { parts, index, split, mut jumps } => {
                    let last = index + 1 == parts.len();
                    if !last {
                        jumps.push(self.here());
                        self.insts.push(Inst::Jump(0));
                        let next = self.here();
                        self.insts[split as usize] = Inst::Split(split + 1, next);
                    }
                    stack.push(Task::AltStep { parts, index: index + 1, jumps });
                }
                Task::SeqStep { seq, index, mut to_fresh, mut to_after } => {
                    // See original `emit_sequence` comment: two entries per
                    // part (`fresh` and `after`) sharing the part's body.
                    if index >= seq.len() {
                        if let Some(jump) = to_fresh {
                            let fail = self.here();
                            self.insts.push(Inst::Fail);
                            self.insts[jump as usize] = Inst::Jump(fail);
                        }
                        let end = self.here();
                        for jump in to_after {
                            self.insts[jump as usize] = Inst::Jump(end);
                        }
                        continue;
                    }
                    let part = seq.get(index);
                    let skippable = part.skip.is_some();
                    let empty = part.skip.unwrap_or(0);
                    let fresh = self.here();
                    if let Some(jump) = to_fresh.take() {
                        self.insts[jump as usize] = Inst::Jump(fresh);
                    }
                    if skippable {
                        // fresh: split body, skip; skip: assert; jump next fresh
                        self.insts.push(Inst::Split(0, fresh + 1));
                        self.insts.push(Inst::Assert(empty));
                        to_fresh = Some(self.here());
                        self.insts.push(Inst::Jump(0));
                    }
                    let after = self.here();
                    for jump in to_after.drain(..) {
                        self.insts[jump as usize] = Inst::Jump(after);
                    }
                    if skippable && index > 0 {
                        // after: split body, skip; skip: assert; jump next after
                        self.insts.push(Inst::Split(0, after + 1));
                        self.insts.push(Inst::Assert(empty));
                        to_after.push(self.here());
                        self.insts.push(Inst::Jump(0));
                    }
                    let body = self.here();
                    if skippable {
                        self.insts[fresh as usize] = Inst::Split(body, fresh + 1);
                        if index > 0 {
                            self.insts[after as usize] = Inst::Split(body, after + 1);
                        }
                    }
                    stack.push(Task::SeqAfterBody { seq, index, body, again: part.again, to_fresh, to_after });
                    stack.push(Task::Node(part.node));
                }
                Task::SeqAfterBody { seq, index, body, again, to_fresh, mut to_after } => {
                    if again {
                        let here = self.here();
                        self.insts.push(Inst::Split(body, here + 1));
                    }
                    to_after.push(self.here());
                    self.insts.push(Inst::Jump(0));
                    stack.push(Task::SeqStep { seq, index: index + 1, to_fresh, to_after });
                }
            }
        }
    }

    fn is_match(&self, text: &[u8]) -> bool {
        let mut current = States::new(self.insts.len());
        let mut next = States::new(self.insts.len());
        let mut stack = Vec::new();
        for pos in 0..=text.len() {
            // A match may start here.
            if self.follow(&mut current, &mut stack, 0, text, pos) {
                return true;
            }
            let Some(&byte) = text.get(pos) else { break };
            next.clear();
            for index in 0..current.list.len() {
                let state = current.list[index];
                let taken = match self.insts[state as usize] {
                    Inst::Byte(wanted) => wanted == byte,
                    Inst::Set(set) => self.sets[set as usize].has(byte),
                    _ => false,
                };
                if taken && self.follow(&mut next, &mut stack, state + 1, text, pos + 1) {
                    return true;
                }
            }
            std::mem::swap(&mut current, &mut next);
        }
        false
    }

    /// Add to `states` every instruction that takes a byte and can be
    /// reached from `from` without taking one, at `pos` of `text`. True if
    /// the end of the pattern can.
    fn follow(&self, states: &mut States, stack: &mut Vec<u32>, from: u32, text: &[u8], pos: usize) -> bool {
        stack.clear();
        stack.push(from);
        while let Some(state) = stack.pop() {
            if !states.mark(state) {
                continue;
            }
            match self.insts[state as usize] {
                Inst::Byte(_) | Inst::Set(_) => states.list.push(state),
                Inst::Split(first, second) => {
                    stack.push(second);
                    stack.push(first);
                }
                Inst::Jump(target) => stack.push(target),
                Inst::Assert(assertions) => {
                    if ASSERTIONS.iter().all(|&one| assertions & (1 << (one as u8)) == 0 || holds(one, text, pos)) {
                        stack.push(state + 1);
                    }
                }
                Inst::Fail => {}
                Inst::Match => return true,
            }
        }
        false
    }
}

const ASSERTIONS: [Assertion; 6] = [
    Assertion::Start,
    Assertion::End,
    Assertion::WordStart,
    Assertion::WordEnd,
    Assertion::Boundary,
    Assertion::NotBoundary,
];

/// Whether `assertion` holds between the bytes before and after `pos`. The
/// byte after the end is zero, and a zero byte inside the text counts as the
/// end just the same: that is how the reference library tells.
fn holds(assertion: Assertion, text: &[u8], pos: usize) -> bool {
    let word = |byte: u8| byte == b'_' || byte.is_ascii_alphanumeric();
    let before = if pos == 0 { 0 } else { text[pos - 1] };
    let after = text.get(pos).copied().unwrap_or(0);
    match assertion {
        Assertion::Start => pos == 0,
        Assertion::End => after == 0,
        Assertion::WordStart => !word(before) && word(after),
        Assertion::WordEnd => word(before) && !word(after),
        Assertion::Boundary => pos == 0 || after == 0 || word(before) != word(after),
        Assertion::NotBoundary => pos != 0 && after != 0 && word(before) == word(after),
    }
}

/// The states the automaton is in, each at most once.
struct States {
    /// The instructions that take a byte.
    list: Vec<u32>,
    /// For every instruction, the round it was last reached in.
    seen: Vec<u32>,
    round: u32,
}

impl States {
    fn new(size: usize) -> States {
        States { list: Vec::new(), seen: vec![0; size], round: 1 }
    }

    fn clear(&mut self) {
        self.list.clear();
        self.round = self.round.wrapping_add(1);
        if self.round == 0 {
            self.seen.fill(0);
            self.round = 1;
        }
    }

    /// True if `state` was not yet reached in this round.
    fn mark(&mut self, state: u32) -> bool {
        let seen = &mut self.seen[state as usize];
        if *seen == self.round {
            return false;
        }
        *seen = self.round;
        true
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn show(bytes: &[u8]) -> String {
        bytes.iter().flat_map(|&byte| std::ascii::escape_default(byte)).map(char::from).collect()
    }

    #[test]
    fn matches_what_the_reference_matches() {
        let mut wrong = Vec::new();
        for &(pattern, nocase, texts) in MATCHES {
            let regex = match Regex::new(pattern, nocase) {
                Ok(regex) => regex,
                Err(error) => {
                    wrong.push(format!("\"{}\" is refused: {error:?}", show(pattern)));
                    continue;
                }
            };
            for &(text, expected) in texts {
                if regex.is_match(text) != expected {
                    wrong.push(format!(
                        "\"{}\"{} on \"{}\" should be {expected}",
                        show(pattern),
                        if nocase { " NOCASE" } else { "" },
                        show(text)
                    ));
                }
            }
        }
        assert!(wrong.is_empty(), "{} differ:\n{}", wrong.len(), wrong.join("\n"));
    }

    #[test]
    fn refuses_what_the_reference_refuses() {
        let mut wrong = Vec::new();
        for &(pattern, expected) in ERRORS {
            let reply = match Regex::new(pattern, false) {
                Ok(_) => "accepted".to_string(),
                Err(RegexError::Invalid(message)) => format!("ERR invalid regular expression: {message}"),
                Err(RegexError::BackReference) => "ERR regular expression backreferences are not supported".to_string(),
            };
            if reply != expected {
                wrong.push(format!("\"{}\": {reply}, not {expected}", show(pattern)));
            }
        }
        assert!(wrong.is_empty(), "{} differ:\n{}", wrong.len(), wrong.join("\n"));
    }

    /// The reference's process ends on these (and so they were never
    /// recorded); here they are refused or simply answered.
    #[test]
    fn patterns_the_reference_dies_of() {
        assert_eq!(Regex::new(b"((a{255}){255}){255}", false).unwrap_err(), RegexError::Invalid("Out of memory"));
        assert!(Regex::new(b"(a{255}){255}", false).is_ok());
        assert!(Regex::new(b"a{1,2~1}", false).unwrap().is_match(b"a"));
        assert!(!Regex::new(b"\\x{99999999}", false).unwrap().is_match(b"a"));
    }

    /// Nesting up to the limit needs no deep stack; beyond it is refused.
    #[test]
    fn nesting_is_bounded() {
        let check = || {
            let count = MAX_DEPTH as usize - 10;
            let text = vec![b'a'; count];
            for fits in ["(?i)a".repeat(count), "(a|".repeat(count) + &")".repeat(count), "{1}".repeat(count)] {
                assert!(Regex::new(fits.as_bytes(), false).is_ok_and(|regex| regex.is_match(&text)), "{fits}");
            }
            for piece in ["(?i)a", "{1}"] {
                let deep = piece.repeat(MAX_DEPTH as usize + 10);
                assert_eq!(Regex::new(deep.as_bytes(), false).unwrap_err(), RegexError::Invalid("Out of memory"));
            }
        };
        std::thread::Builder::new().stack_size(1 << 20).spawn(check).unwrap().join().unwrap();
    }

    /// A pattern a backtracking matcher needs ages for.
    #[test]
    fn time_does_not_explode() {
        let regex = Regex::new(b"^(a*)*(a|aa)+(a{0,40}){0,40}$", false).unwrap();
        let mut text = vec![b'a'; 4000];
        text.push(b'b');
        let start = std::time::Instant::now();
        assert!(!regex.is_match(&text));
        text.pop();
        assert!(regex.is_match(&text));
        assert!(start.elapsed() < std::time::Duration::from_secs(20));
    }

    /// What the reference answers: pattern, NOCASE, and for some texts
    /// whether they match.
    type Case = (&'static [u8], bool, &'static [(&'static [u8], bool)]);

    #[rustfmt::skip]
    const MATCHES: &[Case] = &[
        (b"a|b", false, &[(b"", false), (b"a", true), (b"A", false), (b"b", true), (b"ab", true), (b"aB", true), (b"abc", true), (b"xb", true), (b"b", true), (b"aa", true), (b"aaa", true), (b"a\nb", true), (b"a\x00c", true), (b"(a)b", true), (b"a)", true), (b"a*", true), (b"\\", false), (b"d", false), (b"7", false), (b"_", false), (b" ", false), (b"a b", true), (b"\xff", false), (b"\x00", false), (b"-", false), (b"]", false), (b"[", false), (b"xac", true), (b"yxac", true), (b"yxAc", false), (b"yd", false), (b"ac", true)]),
        (b"a|", false, &[(b"", true), (b"a", true), (b"A", true), (b"b", true), (b"ab", true), (b"aB", true), (b"abc", true), (b"xb", true), (b"b", true), (b"aa", true), (b"aaa", true), (b"a\nb", true), (b"a\x00c", true), (b"(a)b", true), (b"a)", true), (b"a*", true), (b"\\", true), (b"d", true), (b"7", true), (b"_", true), (b" ", true), (b"a b", true), (b"\xff", true), (b"\x00", true), (b"-", true), (b"]", true), (b"[", true), (b"xac", true), (b"yxac", true), (b"yxAc", true), (b"yd", true), (b"ac", true)]),
        (b"|a", false, &[(b"", true), (b"a", true), (b"A", true), (b"b", true), (b"ab", true), (b"aB", true), (b"abc", true), (b"xb", true), (b"b", true), (b"aa", true), (b"aaa", true), (b"a\nb", true), (b"a\x00c", true), (b"(a)b", true), (b"a)", true), (b"a*", true), (b"\\", true), (b"d", true), (b"7", true), (b"_", true), (b" ", true), (b"a b", true), (b"\xff", true), (b"\x00", true), (b"-", true), (b"]", true), (b"[", true), (b"xac", true), (b"yxac", true), (b"yxAc", true), (b"yd", true), (b"ac", true)]),
        (b"a||b", false, &[(b"", true), (b"a", true), (b"A", true), (b"b", true), (b"ab", true), (b"aB", true), (b"abc", true), (b"xb", true), (b"b", true), (b"aa", true), (b"aaa", true), (b"a\nb", true), (b"a\x00c", true), (b"(a)b", true), (b"a)", true), (b"a*", true), (b"\\", true), (b"d", true), (b"7", true), (b"_", true), (b" ", true), (b"a b", true), (b"\xff", true), (b"\x00", true), (b"-", true), (b"]", true), (b"[", true), (b"xac", true), (b"yxac", true), (b"yxAc", true), (b"yd", true), (b"ac", true)]),
        (b"()", false, &[(b"", true), (b"a", true), (b"A", true), (b"b", true), (b"ab", true), (b"aB", true), (b"abc", true), (b"xb", true), (b"b", true), (b"aa", true), (b"aaa", true), (b"a\nb", true), (b"a\x00c", true), (b"(a)b", true), (b"a)", true), (b"a*", true), (b"\\", true), (b"d", true), (b"7", true), (b"_", true), (b" ", true), (b"a b", true), (b"\xff", true), (b"\x00", true), (b"-", true), (b"]", true), (b"[", true), (b"xac", true), (b"yxac", true), (b"yxAc", true), (b"yd", true), (b"ac", true)]),
        (b"(|a)", false, &[(b"", true), (b"a", true), (b"A", true), (b"b", true), (b"ab", true), (b"aB", true), (b"abc", true), (b"xb", true), (b"b", true), (b"aa", true), (b"aaa", true), (b"a\nb", true), (b"a\x00c", true), (b"(a)b", true), (b"a)", true), (b"a*", true), (b"\\", true), (b"d", true), (b"7", true), (b"_", true), (b" ", true), (b"a b", true), (b"\xff", true), (b"\x00", true), (b"-", true), (b"]", true), (b"[", true), (b"xac", true), (b"yxac", true), (b"yxAc", true), (b"yd", true), (b"ac", true)]),
        (b"||", false, &[(b"", true), (b"a", true), (b"A", true), (b"b", true), (b"ab", true), (b"aB", true), (b"abc", true), (b"xb", true), (b"b", true), (b"aa", true), (b"aaa", true), (b"a\nb", true), (b"a\x00c", true), (b"(a)b", true), (b"a)", true), (b"a*", true), (b"\\", true), (b"d", true), (b"7", true), (b"_", true), (b" ", true), (b"a b", true), (b"\xff", true), (b"\x00", true), (b"-", true), (b"]", true), (b"[", true), (b"xac", true), (b"yxac", true), (b"yxAc", true), (b"yd", true), (b"ac", true)]),
        (b"(?:)", false, &[(b"", true), (b"a", true), (b"A", true), (b"b", true), (b"ab", true), (b"aB", true), (b"abc", true), (b"xb", true), (b"b", true), (b"aa", true), (b"aaa", true), (b"a\nb", true), (b"a\x00c", true), (b"(a)b", true), (b"a)", true), (b"a*", true), (b"\\", true), (b"d", true), (b"7", true), (b"_", true), (b" ", true), (b"a b", true), (b"\xff", true), (b"\x00", true), (b"-", true), (b"]", true), (b"[", true), (b"xac", true), (b"yxac", true), (b"yxAc", true), (b"yd", true), (b"ac", true)]),
        (b"(a)(b)", false, &[(b"", false), (b"a", false), (b"A", false), (b"b", false), (b"ab", true), (b"aB", false), (b"abc", true), (b"xb", false), (b"b", false), (b"aa", false), (b"aaa", false), (b"a\nb", false), (b"a\x00c", false), (b"(a)b", false), (b"a)", false), (b"a*", false), (b"\\", false), (b"d", false), (b"7", false), (b"_", false), (b" ", false), (b"a b", false), (b"\xff", false), (b"\x00", false), (b"-", false), (b"]", false), (b"[", false), (b"xac", false), (b"yxac", false), (b"yxAc", false), (b"yd", false), (b"ac", false)]),
        (b"(?:a|b)c", false, &[(b"", false), (b"a", false), (b"A", false), (b"b", false), (b"ab", false), (b"aB", false), (b"abc", true), (b"xb", false), (b"b", false), (b"aa", false), (b"aaa", false), (b"a\nb", false), (b"a\x00c", false), (b"(a)b", false), (b"a)", false), (b"a*", false), (b"\\", false), (b"d", false), (b"7", false), (b"_", false), (b" ", false), (b"a b", false), (b"\xff", false), (b"\x00", false), (b"-", false), (b"]", false), (b"[", false), (b"xac", true), (b"yxac", true), (b"yxAc", false), (b"yd", false), (b"ac", true)]),
        (b"a)", false, &[(b"", false), (b"a", false), (b"A", false), (b"b", false), (b"ab", false), (b"aB", false), (b"abc", false), (b"xb", false), (b"b", false), (b"aa", false), (b"aaa", false), (b"a\nb", false), (b"a\x00c", false), (b"(a)b", true), (b"a)", true), (b"a*", false), (b"\\", false), (b"d", false), (b"7", false), (b"_", false), (b" ", false), (b"a b", false), (b"\xff", false), (b"\x00", false), (b"-", false), (b"]", false), (b"[", false), (b"xac", false), (b"yxac", false), (b"yxAc", false), (b"yd", false), (b"ac", false)]),
        (b"(a))", false, &[(b"", false), (b"a", false), (b"A", false), (b"b", false), (b"ab", false), (b"aB", false), (b"abc", false), (b"xb", false), (b"b", false), (b"aa", false), (b"aaa", false), (b"a\nb", false), (b"a\x00c", false), (b"(a)b", true), (b"a)", true), (b"a*", false), (b"\\", false), (b"d", false), (b"7", false), (b"_", false), (b" ", false), (b"a b", false), (b"\xff", false), (b"\x00", false), (b"-", false), (b"]", false), (b"[", false), (b"xac", false), (b"yxac", false), (b"yxAc", false), (b"yd", false), (b"ac", false)]),
        (b"(?i)a)b", false, &[(b"", false), (b"a", false), (b"A", false), (b"b", false), (b"ab", false), (b"aB", false), (b"abc", false), (b"xb", false), (b"b", false), (b"aa", false), (b"aaa", false), (b"a\nb", false), (b"a\x00c", false), (b"(a)b", true), (b"a)", false), (b"a*", false), (b"\\", false), (b"d", false), (b"7", false), (b"_", false), (b" ", false), (b"a b", false), (b"\xff", false), (b"\x00", false), (b"-", false), (b"]", false), (b"[", false), (b"xac", false), (b"yxac", false), (b"yxAc", false), (b"yd", false), (b"ac", false)]),
        (b"x(a|b)c", false, &[(b"", false), (b"a", false), (b"A", false), (b"b", false), (b"ab", false), (b"aB", false), (b"abc", false), (b"xb", false), (b"b", false), (b"aa", false), (b"aaa", false), (b"a\nb", false), (b"a\x00c", false), (b"(a)b", false), (b"a)", false), (b"a*", false), (b"\\", false), (b"d", false), (b"7", false), (b"_", false), (b" ", false), (b"a b", false), (b"\xff", false), (b"\x00", false), (b"-", false), (b"]", false), (b"[", false), (b"xac", true), (b"yxac", true), (b"yxAc", false), (b"yd", false), (b"ac", false)]),
        (b"((a)|b)+c", false, &[(b"", false), (b"a", false), (b"A", false), (b"b", false), (b"ab", false), (b"aB", false), (b"abc", true), (b"xb", false), (b"b", false), (b"aa", false), (b"aaa", false), (b"a\nb", false), (b"a\x00c", false), (b"(a)b", false), (b"a)", false), (b"a*", false), (b"\\", false), (b"d", false), (b"7", false), (b"_", false), (b" ", false), (b"a b", false), (b"\xff", false), (b"\x00", false), (b"-", false), (b"]", false), (b"[", false), (b"xac", true), (b"yxac", true), (b"yxAc", false), (b"yd", false), (b"ac", true)]),
        (b"a*", false, &[(b"", true), (b"a", true), (b"A", true), (b"b", true), (b"ab", true), (b"aB", true), (b"abc", true), (b"xb", true), (b"b", true), (b"aa", true), (b"aaa", true), (b"a\nb", true), (b"a\x00c", true), (b"(a)b", true), (b"a)", true), (b"a*", true), (b"\\", true), (b"d", true), (b"7", true), (b"_", true), (b" ", true), (b"a b", true), (b"\xff", true), (b"\x00", true), (b"-", true), (b"]", true), (b"[", true), (b"xac", true), (b"yxac", true), (b"yxAc", true), (b"yd", true), (b"ac", true)]),
        (b"a+", false, &[(b"", false), (b"a", true), (b"A", false), (b"b", false), (b"ab", true), (b"aB", true), (b"abc", true), (b"xb", false), (b"b", false), (b"aa", true), (b"aaa", true), (b"a\nb", true), (b"a\x00c", true), (b"(a)b", true), (b"a)", true), (b"a*", true), (b"\\", false), (b"d", false), (b"7", false), (b"_", false), (b" ", false), (b"a b", true), (b"\xff", false), (b"\x00", false), (b"-", false), (b"]", false), (b"[", false), (b"xac", true), (b"yxac", true), (b"yxAc", false), (b"yd", false), (b"ac", true)]),
        (b"a?", false, &[(b"", true), (b"a", true), (b"A", true), (b"b", true), (b"ab", true), (b"aB", true), (b"abc", true), (b"xb", true), (b"b", true), (b"aa", true), (b"aaa", true), (b"a\nb", true), (b"a\x00c", true), (b"(a)b", true), (b"a)", true), (b"a*", true), (b"\\", true), (b"d", true), (b"7", true), (b"_", true), (b" ", true), (b"a b", true), (b"\xff", true), (b"\x00", true), (b"-", true), (b"]", true), (b"[", true), (b"xac", true), (b"yxac", true), (b"yxAc", true), (b"yd", true), (b"ac", true)]),
        (b"aa+", false, &[(b"", false), (b"a", false), (b"A", false), (b"b", false), (b"ab", false), (b"aB", false), (b"abc", false), (b"xb", false), (b"b", false), (b"aa", true), (b"aaa", true), (b"a\nb", false), (b"a\x00c", false), (b"(a)b", false), (b"a)", false), (b"a*", false), (b"\\", false), (b"d", false), (b"7", false), (b"_", false), (b" ", false), (b"a b", false), (b"\xff", false), (b"\x00", false), (b"-", false), (b"]", false), (b"[", false), (b"xac", false), (b"yxac", false), (b"yxAc", false), (b"yd", false), (b"ac", false)]),
        (b"aa?a", false, &[(b"", false), (b"a", false), (b"A", false), (b"b", false), (b"ab", false), (b"aB", false), (b"abc", false), (b"xb", false), (b"b", false), (b"aa", true), (b"aaa", true), (b"a\nb", false), (b"a\x00c", false), (b"(a)b", false), (b"a)", false), (b"a*", false), (b"\\", false), (b"d", false), (b"7", false), (b"_", false), (b" ", false), (b"a b", false), (b"\xff", false), (b"\x00", false), (b"-", false), (b"]", false), (b"[", false), (b"xac", false), (b"yxac", false), (b"yxAc", false), (b"yd", false), (b"ac", false)]),
        (b"a*?", false, &[(b"", true), (b"a", true), (b"A", true), (b"b", true), (b"ab", true), (b"aB", true), (b"abc", true), (b"xb", true), (b"b", true), (b"aa", true), (b"aaa", true), (b"a\nb", true), (b"a\x00c", true), (b"(a)b", true), (b"a)", true), (b"a*", true), (b"\\", true), (b"d", true), (b"7", true), (b"_", true), (b" ", true), (b"a b", true), (b"\xff", true), (b"\x00", true), (b"-", true), (b"]", true), (b"[", true), (b"xac", true), (b"yxac", true), (b"yxAc", true), (b"yd", true), (b"ac", true)]),
        (b"a+?", false, &[(b"", false), (b"a", true), (b"A", false), (b"b", false), (b"ab", true), (b"aB", true), (b"abc", true), (b"xb", false), (b"b", false), (b"aa", true), (b"aaa", true), (b"a\nb", true), (b"a\x00c", true), (b"(a)b", true), (b"a)", true), (b"a*", true), (b"\\", false), (b"d", false), (b"7", false), (b"_", false), (b" ", false), (b"a b", true), (b"\xff", false), (b"\x00", false), (b"-", false), (b"]", false), (b"[", false), (b"xac", true), (b"yxac", true), (b"yxAc", false), (b"yd", false), (b"ac", true)]),
        (b"a??", false, &[(b"", true), (b"a", true), (b"A", true), (b"b", true), (b"ab", true), (b"aB", true), (b"abc", true), (b"xb", true), (b"b", true), (b"aa", true), (b"aaa", true), (b"a\nb", true), (b"a\x00c", true), (b"(a)b", true), (b"a)", true), (b"a*", true), (b"\\", true), (b"d", true), (b"7", true), (b"_", true), (b" ", true), (b"a b", true), (b"\xff", true), (b"\x00", true), (b"-", true), (b"]", true), (b"[", true), (b"xac", true), (b"yxac", true), (b"yxAc", true), (b"yd", true), (b"ac", true)]),
        (b"a*?*", false, &[(b"", true), (b"a", true), (b"A", true), (b"b", true), (b"ab", true), (b"aB", true), (b"abc", true), (b"xb", true), (b"b", true), (b"aa", true), (b"aaa", true), (b"a\nb", true), (b"a\x00c", true), (b"(a)b", true), (b"a)", true), (b"a*", true), (b"\\", true), (b"d", true), (b"7", true), (b"_", true), (b" ", true), (b"a b", true), (b"\xff", true), (b"\x00", true), (b"-", true), (b"]", true), (b"[", true), (b"xac", true), (b"yxac", true), (b"yxAc", true), (b"yd", true), (b"ac", true)]),
        (b"a*??", false, &[(b"", true), (b"a", true), (b"A", true), (b"b", true), (b"ab", true), (b"aB", true), (b"abc", true), (b"xb", true), (b"b", true), (b"aa", true), (b"aaa", true), (b"a\nb", true), (b"a\x00c", true), (b"(a)b", true), (b"a)", true), (b"a*", true), (b"\\", true), (b"d", true), (b"7", true), (b"_", true), (b" ", true), (b"a b", true), (b"\xff", true), (b"\x00", true), (b"-", true), (b"]", true), (b"[", true), (b"xac", true), (b"yxac", true), (b"yxAc", true), (b"yd", true), (b"ac", true)]),
        (b"a*?+", false, &[(b"", true), (b"a", true), (b"A", true), (b"b", true), (b"ab", true), (b"aB", true), (b"abc", true), (b"xb", true), (b"b", true), (b"aa", true), (b"aaa", true), (b"a\nb", true), (b"a\x00c", true), (b"(a)b", true), (b"a)", true), (b"a*", true), (b"\\", true), (b"d", true), (b"7", true), (b"_", true), (b" ", true), (b"a b", true), (b"\xff", true), (b"\x00", true), (b"-", true), (b"]", true), (b"[", true), (b"xac", true), (b"yxac", true), (b"yxAc", true), (b"yd", true), (b"ac", true)]),
        (b"a{2}?", false, &[(b"", false), (b"a", false), (b"A", false), (b"b", false), (b"ab", false), (b"aB", false), (b"abc", false), (b"xb", false), (b"b", false), (b"aa", true), (b"aaa", true), (b"a\nb", false), (b"a\x00c", false), (b"(a)b", false), (b"a)", false), (b"a*", false), (b"\\", false), (b"d", false), (b"7", false), (b"_", false), (b" ", false), (b"a b", false), (b"\xff", false), (b"\x00", false), (b"-", false), (b"]", false), (b"[", false), (b"xac", false), (b"yxac", false), (b"yxAc", false), (b"yd", false), (b"ac", false)]),
        (b"a{1}?*", false, &[(b"", true), (b"a", true), (b"A", true), (b"b", true), (b"ab", true), (b"aB", true), (b"abc", true), (b"xb", true), (b"b", true), (b"aa", true), (b"aaa", true), (b"a\nb", true), (b"a\x00c", true), (b"(a)b", true), (b"a)", true), (b"a*", true), (b"\\", true), (b"d", true), (b"7", true), (b"_", true), (b" ", true), (b"a b", true), (b"\xff", true), (b"\x00", true), (b"-", true), (b"]", true), (b"[", true), (b"xac", true), (b"yxac", true), (b"yxAc", true), (b"yd", true), (b"ac", true)]),
        (b"a{2}??", false, &[(b"", true), (b"a", true), (b"A", true), (b"b", true), (b"ab", true), (b"aB", true), (b"abc", true), (b"xb", true), (b"b", true), (b"aa", true), (b"aaa", true), (b"a\nb", true), (b"a\x00c", true), (b"(a)b", true), (b"a)", true), (b"a*", true), (b"\\", true), (b"d", true), (b"7", true), (b"_", true), (b" ", true), (b"a b", true), (b"\xff", true), (b"\x00", true), (b"-", true), (b"]", true), (b"[", true), (b"xac", true), (b"yxac", true), (b"yxAc", true), (b"yd", true), (b"ac", true)]),
        (b"x{1}{2}", false, &[(b"", false), (b"a", false), (b"A", false), (b"b", false), (b"ab", false), (b"aB", false), (b"abc", false), (b"xb", false), (b"b", false), (b"aa", false), (b"aaa", false), (b"a\nb", false), (b"a\x00c", false), (b"(a)b", false), (b"a)", false), (b"a*", false), (b"\\", false), (b"d", false), (b"7", false), (b"_", false), (b" ", false), (b"a b", false), (b"\xff", false), (b"\x00", false), (b"-", false), (b"]", false), (b"[", false), (b"xac", false), (b"yxac", false), (b"yxAc", false), (b"yd", false), (b"ac", false)]),
        (b"a{2}{3}", false, &[(b"", false), (b"a", false), (b"A", false), (b"b", false), (b"ab", false), (b"aB", false), (b"abc", false), (b"xb", false), (b"b", false), (b"aa", false), (b"aaa", false), (b"a\nb", false), (b"a\x00c", false), (b"(a)b", false), (b"a)", false), (b"a*", false), (b"\\", false), (b"d", false), (b"7", false), (b"_", false), (b" ", false), (b"a b", false), (b"\xff", false), (b"\x00", false), (b"-", false), (b"]", false), (b"[", false), (b"xac", false), (b"yxac", false), (b"yxAc", false), (b"yd", false), (b"ac", false)]),
        (b"a{1,2}{3}", false, &[(b"", false), (b"a", false), (b"A", false), (b"b", false), (b"ab", false), (b"aB", false), (b"abc", false), (b"xb", false), (b"b", false), (b"aa", false), (b"aaa", true), (b"a\nb", false), (b"a\x00c", false), (b"(a)b", false), (b"a)", false), (b"a*", false), (b"\\", false), (b"d", false), (b"7", false), (b"_", false), (b" ", false), (b"a b", false), (b"\xff", false), (b"\x00", false), (b"-", false), (b"]", false), (b"[", false), (b"xac", false), (b"yxac", false), (b"yxAc", false), (b"yd", false), (b"ac", false)]),
        (b"*a", false, &[(b"", false), (b"a", true), (b"A", false), (b"b", false), (b"ab", true), (b"aB", true), (b"abc", true), (b"xb", false), (b"b", false), (b"aa", true), (b"aaa", true), (b"a\nb", true), (b"a\x00c", true), (b"(a)b", true), (b"a)", true), (b"a*", true), (b"\\", false), (b"d", false), (b"7", false), (b"_", false), (b" ", false), (b"a b", true), (b"\xff", false), (b"\x00", false), (b"-", false), (b"]", false), (b"[", false), (b"xac", true), (b"yxac", true), (b"yxAc", false), (b"yd", false), (b"ac", true)]),
        (b"+a", false, &[(b"", false), (b"a", true), (b"A", false), (b"b", false), (b"ab", true), (b"aB", true), (b"abc", true), (b"xb", false), (b"b", false), (b"aa", true), (b"aaa", true), (b"a\nb", true), (b"a\x00c", true), (b"(a)b", true), (b"a)", true), (b"a*", true), (b"\\", false), (b"d", false), (b"7", false), (b"_", false), (b" ", false), (b"a b", true), (b"\xff", false), (b"\x00", false), (b"-", false), (b"]", false), (b"[", false), (b"xac", true), (b"yxac", true), (b"yxAc", false), (b"yd", false), (b"ac", true)]),
        (b"?a", false, &[(b"", false), (b"a", true), (b"A", false), (b"b", false), (b"ab", true), (b"aB", true), (b"abc", true), (b"xb", false), (b"b", false), (b"aa", true), (b"aaa", true), (b"a\nb", true), (b"a\x00c", true), (b"(a)b", true), (b"a)", true), (b"a*", true), (b"\\", false), (b"d", false), (b"7", false), (b"_", false), (b" ", false), (b"a b", true), (b"\xff", false), (b"\x00", false), (b"-", false), (b"]", false), (b"[", false), (b"xac", true), (b"yxac", true), (b"yxAc", false), (b"yd", false), (b"ac", true)]),
        (b"{2}", false, &[(b"", true), (b"a", true), (b"A", true), (b"b", true), (b"ab", true), (b"aB", true), (b"abc", true), (b"xb", true), (b"b", true), (b"aa", true), (b"aaa", true), (b"a\nb", true), (b"a\x00c", true), (b"(a)b", true), (b"a)", true), (b"a*", true), (b"\\", true), (b"d", true), (b"7", true), (b"_", true), (b" ", true), (b"a b", true), (b"\xff", true), (b"\x00", true), (b"-", true), (b"]", true), (b"[", true), (b"xac", true), (b"yxac", true), (b"yxAc", true), (b"yd", true), (b"ac", true)]),
        (b"(*a)", false, &[(b"", false), (b"a", true), (b"A", false), (b"b", false), (b"ab", true), (b"aB", true), (b"abc", true), (b"xb", false), (b"b", false), (b"aa", true), (b"aaa", true), (b"a\nb", true), (b"a\x00c", true), (b"(a)b", true), (b"a)", true), (b"a*", true), (b"\\", false), (b"d", false), (b"7", false), (b"_", false), (b" ", false), (b"a b", true), (b"\xff", false), (b"\x00", false), (b"-", false), (b"]", false), (b"[", false), (b"xac", true), (b"yxac", true), (b"yxAc", false), (b"yd", false), (b"ac", true)]),
        (b"(+)", false, &[(b"", true), (b"a", true), (b"A", true), (b"b", true), (b"ab", true), (b"aB", true), (b"abc", true), (b"xb", true), (b"b", true), (b"aa", true), (b"aaa", true), (b"a\nb", true), (b"a\x00c", true), (b"(a)b", true), (b"a)", true), (b"a*", true), (b"\\", true), (b"d", true), (b"7", true), (b"_", true), (b" ", true), (b"a b", true), (b"\xff", true), (b"\x00", true), (b"-", true), (b"]", true), (b"[", true), (b"xac", true), (b"yxac", true), (b"yxAc", true), (b"yd", true), (b"ac", true)]),
        (b"a|*b", false, &[(b"", false), (b"a", true), (b"A", false), (b"b", true), (b"ab", true), (b"aB", true), (b"abc", true), (b"xb", true), (b"b", true), (b"aa", true), (b"aaa", true), (b"a\nb", true), (b"a\x00c", true), (b"(a)b", true), (b"a)", true), (b"a*", true), (b"\\", false), (b"d", false), (b"7", false), (b"_", false), (b" ", false), (b"a b", true), (b"\xff", false), (b"\x00", false), (b"-", false), (b"]", false), (b"[", false), (b"xac", true), (b"yxac", true), (b"yxAc", false), (b"yd", false), (b"ac", true)]),
        (b"a|{2}", false, &[(b"", true), (b"a", true), (b"A", true), (b"b", true), (b"ab", true), (b"aB", true), (b"abc", true), (b"xb", true), (b"b", true), (b"aa", true), (b"aaa", true), (b"a\nb", true), (b"a\x00c", true), (b"(a)b", true), (b"a)", true), (b"a*", true), (b"\\", true), (b"d", true), (b"7", true), (b"_", true), (b" ", true), (b"a b", true), (b"\xff", true), (b"\x00", true), (b"-", true), (b"]", true), (b"[", true), (b"xac", true), (b"yxac", true), (b"yxAc", true), (b"yd", true), (b"ac", true)]),
        (b"^*", false, &[(b"", true), (b"a", true), (b"A", true), (b"b", true), (b"ab", true), (b"aB", true), (b"abc", true), (b"xb", true), (b"b", true), (b"aa", true), (b"aaa", true), (b"a\nb", true), (b"a\x00c", true), (b"(a)b", true), (b"a)", true), (b"a*", true), (b"\\", true), (b"d", true), (b"7", true), (b"_", true), (b" ", true), (b"a b", true), (b"\xff", true), (b"\x00", true), (b"-", true), (b"]", true), (b"[", true), (b"xac", true), (b"yxac", true), (b"yxAc", true), (b"yd", true), (b"ac", true)]),
        (b"$*", false, &[(b"", true), (b"a", true), (b"A", true), (b"b", true), (b"ab", true), (b"aB", true), (b"abc", true), (b"xb", true), (b"b", true), (b"aa", true), (b"aaa", true), (b"a\nb", true), (b"a\x00c", true), (b"(a)b", true), (b"a)", true), (b"a*", true), (b"\\", true), (b"d", true), (b"7", true), (b"_", true), (b" ", true), (b"a b", true), (b"\xff", true), (b"\x00", true), (b"-", true), (b"]", true), (b"[", true), (b"xac", true), (b"yxac", true), (b"yxAc", true), (b"yd", true), (b"ac", true)]),
        (b"^+a", false, &[(b"", false), (b"a", true), (b"A", false), (b"b", false), (b"ab", true), (b"aB", true), (b"abc", true), (b"xb", false), (b"b", false), (b"aa", true), (b"aaa", true), (b"a\nb", true), (b"a\x00c", true), (b"(a)b", false), (b"a)", true), (b"a*", true), (b"\\", false), (b"d", false), (b"7", false), (b"_", false), (b" ", false), (b"a b", true), (b"\xff", false), (b"\x00", false), (b"-", false), (b"]", false), (b"[", false), (b"xac", false), (b"yxac", false), (b"yxAc", false), (b"yd", false), (b"ac", true)]),
        (b"^*a", false, &[(b"", false), (b"a", true), (b"A", false), (b"b", false), (b"ab", true), (b"aB", true), (b"abc", true), (b"xb", false), (b"b", false), (b"aa", true), (b"aaa", true), (b"a\nb", true), (b"a\x00c", true), (b"(a)b", false), (b"a)", true), (b"a*", true), (b"\\", false), (b"d", false), (b"7", false), (b"_", false), (b" ", false), (b"a b", true), (b"\xff", false), (b"\x00", false), (b"-", false), (b"]", false), (b"[", false), (b"xac", false), (b"yxac", false), (b"yxAc", false), (b"yd", false), (b"ac", true)]),
        (b"$?a", false, &[(b"", false), (b"a", false), (b"A", false), (b"b", false), (b"ab", false), (b"aB", false), (b"abc", false), (b"xb", false), (b"b", false), (b"aa", false), (b"aaa", false), (b"a\nb", false), (b"a\x00c", false), (b"(a)b", false), (b"a)", false), (b"a*", false), (b"\\", false), (b"d", false), (b"7", false), (b"_", false), (b" ", false), (b"a b", false), (b"\xff", false), (b"\x00", false), (b"-", false), (b"]", false), (b"[", false), (b"xac", false), (b"yxac", false), (b"yxAc", false), (b"yd", false), (b"ac", false)]),
        (b"a$?", false, &[(b"", false), (b"a", true), (b"A", false), (b"b", false), (b"ab", false), (b"aB", false), (b"abc", false), (b"xb", false), (b"b", false), (b"aa", true), (b"aaa", true), (b"a\nb", false), (b"a\x00c", true), (b"(a)b", false), (b"a)", false), (b"a*", false), (b"\\", false), (b"d", false), (b"7", false), (b"_", false), (b" ", false), (b"a b", false), (b"\xff", false), (b"\x00", false), (b"-", false), (b"]", false), (b"[", false), (b"xac", false), (b"yxac", false), (b"yxAc", false), (b"yd", false), (b"ac", false)]),
        (b"a$*", false, &[(b"", false), (b"a", true), (b"A", false), (b"b", false), (b"ab", false), (b"aB", false), (b"abc", false), (b"xb", false), (b"b", false), (b"aa", true), (b"aaa", true), (b"a\nb", false), (b"a\x00c", true), (b"(a)b", false), (b"a)", false), (b"a*", false), (b"\\", false), (b"d", false), (b"7", false), (b"_", false), (b" ", false), (b"a b", false), (b"\xff", false), (b"\x00", false), (b"-", false), (b"]", false), (b"[", false), (b"xac", false), (b"yxac", false), (b"yxAc", false), (b"yd", false), (b"ac", false)]),
        (b"(^|b)a", false, &[(b"", false), (b"a", true), (b"A", false), (b"b", false), (b"ab", true), (b"aB", true), (b"abc", true), (b"xb", false), (b"b", false), (b"aa", true), (b"aaa", true), (b"a\nb", true), (b"a\x00c", true), (b"(a)b", false), (b"a)", true), (b"a*", true), (b"\\", false), (b"d", false), (b"7", false), (b"_", false), (b" ", false), (b"a b", true), (b"\xff", false), (b"\x00", false), (b"-", false), (b"]", false), (b"[", false), (b"xac", false), (b"yxac", false), (b"yxAc", false), (b"yd", false), (b"ac", true)]),
        (b"(b|^)a", false, &[(b"", false), (b"a", true), (b"A", false), (b"b", false), (b"ab", true), (b"aB", true), (b"abc", true), (b"xb", false), (b"b", false), (b"aa", true), (b"aaa", true), (b"a\nb", true), (b"a\x00c", true), (b"(a)b", false), (b"a)", true), (b"a*", true), (b"\\", false), (b"d", false), (b"7", false), (b"_", false), (b" ", false), (b"a b", true), (b"\xff", false), (b"\x00", false), (b"-", false), (b"]", false), (b"[", false), (b"xac", false), (b"yxac", false), (b"yxAc", false), (b"yd", false), (b"ac", true)]),
        (b"a(^|a)+", false, &[(b"", false), (b"a", false), (b"A", false), (b"b", false), (b"ab", false), (b"aB", false), (b"abc", false), (b"xb", false), (b"b", false), (b"aa", true), (b"aaa", true), (b"a\nb", false), (b"a\x00c", false), (b"(a)b", false), (b"a)", false), (b"a*", false), (b"\\", false), (b"d", false), (b"7", false), (b"_", false), (b" ", false), (b"a b", false), (b"\xff", false), (b"\x00", false), (b"-", false), (b"]", false), (b"[", false), (b"xac", false), (b"yxac", false), (b"yxAc", false), (b"yd", false), (b"ac", false)]),
        (b"a(^|a){2}", false, &[(b"", false), (b"a", false), (b"A", false), (b"b", false), (b"ab", false), (b"aB", false), (b"abc", false), (b"xb", false), (b"b", false), (b"aa", false), (b"aaa", true), (b"a\nb", false), (b"a\x00c", false), (b"(a)b", false), (b"a)", false), (b"a*", false), (b"\\", false), (b"d", false), (b"7", false), (b"_", false), (b" ", false), (b"a b", false), (b"\xff", false), (b"\x00", false), (b"-", false), (b"]", false), (b"[", false), (b"xac", false), (b"yxac", false), (b"yxAc", false), (b"yd", false), (b"ac", false)]),
        (b"a(^|a){0,2}", false, &[(b"", false), (b"a", false), (b"A", false), (b"b", false), (b"ab", false), (b"aB", false), (b"abc", false), (b"xb", false), (b"b", false), (b"aa", false), (b"aaa", true), (b"a\nb", false), (b"a\x00c", false), (b"(a)b", false), (b"a)", false), (b"a*", false), (b"\\", false), (b"d", false), (b"7", false), (b"_", false), (b" ", false), (b"a b", false), (b"\xff", false), (b"\x00", false), (b"-", false), (b"]", false), (b"[", false), (b"xac", false), (b"yxac", false), (b"yxAc", false), (b"yd", false), (b"ac", false)]),
        (b"a${0,2}", false, &[(b"", false), (b"a", true), (b"A", false), (b"b", false), (b"ab", false), (b"aB", false), (b"abc", false), (b"xb", false), (b"b", false), (b"aa", true), (b"aaa", true), (b"a\nb", false), (b"a\x00c", true), (b"(a)b", false), (b"a)", false), (b"a*", false), (b"\\", false), (b"d", false), (b"7", false), (b"_", false), (b" ", false), (b"a b", false), (b"\xff", false), (b"\x00", false), (b"-", false), (b"]", false), (b"[", false), (b"xac", false), (b"yxac", false), (b"yxAc", false), (b"yd", false), (b"ac", false)]),
        (b"a${1,2}", false, &[(b"", false), (b"a", true), (b"A", false), (b"b", false), (b"ab", false), (b"aB", false), (b"abc", false), (b"xb", false), (b"b", false), (b"aa", true), (b"aaa", true), (b"a\nb", false), (b"a\x00c", true), (b"(a)b", false), (b"a)", false), (b"a*", false), (b"\\", false), (b"d", false), (b"7", false), (b"_", false), (b" ", false), (b"a b", false), (b"\xff", false), (b"\x00", false), (b"-", false), (b"]", false), (b"[", false), (b"xac", false), (b"yxac", false), (b"yxAc", false), (b"yd", false), (b"ac", false)]),
        (b"a${2,}", false, &[(b"", false), (b"a", true), (b"A", false), (b"b", false), (b"ab", false), (b"aB", false), (b"abc", false), (b"xb", false), (b"b", false), (b"aa", true), (b"aaa", true), (b"a\nb", false), (b"a\x00c", true), (b"(a)b", false), (b"a)", false), (b"a*", false), (b"\\", false), (b"d", false), (b"7", false), (b"_", false), (b" ", false), (b"a b", false), (b"\xff", false), (b"\x00", false), (b"-", false), (b"]", false), (b"[", false), (b"xac", false), (b"yxac", false), (b"yxAc", false), (b"yd", false), (b"ac", false)]),
        (b"(|a)+b", false, &[(b"", false), (b"a", false), (b"A", false), (b"b", true), (b"ab", true), (b"aB", false), (b"abc", true), (b"xb", true), (b"b", true), (b"aa", false), (b"aaa", false), (b"a\nb", true), (b"a\x00c", false), (b"(a)b", true), (b"a)", false), (b"a*", false), (b"\\", false), (b"d", false), (b"7", false), (b"_", false), (b" ", false), (b"a b", true), (b"\xff", false), (b"\x00", false), (b"-", false), (b"]", false), (b"[", false), (b"xac", false), (b"yxac", false), (b"yxAc", false), (b"yd", false), (b"ac", false)]),
        (b"a{2}", false, &[(b"", false), (b"a", false), (b"aa", true), (b"aaa", true), (b"aaaa", true), (b"abab", false), (b"ab", false), (b"b", false), (b"}", false), (b"a}", false), (b"a{1}", false)]),
        (b"a{2,}", false, &[(b"", false), (b"a", false), (b"aa", true), (b"aaa", true), (b"aaaa", true), (b"abab", false), (b"ab", false), (b"b", false), (b"}", false), (b"a}", false), (b"a{1}", false)]),
        (b"a{,2}", false, &[(b"", true), (b"a", true), (b"aa", true), (b"aaa", true), (b"aaaa", true), (b"abab", true), (b"ab", true), (b"b", true), (b"}", true), (b"a}", true), (b"a{1}", true)]),
        (b"a{,}", false, &[(b"", true), (b"a", true), (b"aa", true), (b"aaa", true), (b"aaaa", true), (b"abab", true), (b"ab", true), (b"b", true), (b"}", true), (b"a}", true), (b"a{1}", true)]),
        (b"a{0,}", false, &[(b"", true), (b"a", true), (b"aa", true), (b"aaa", true), (b"aaaa", true), (b"abab", true), (b"ab", true), (b"b", true), (b"}", true), (b"a}", true), (b"a{1}", true)]),
        (b"a{, }", false, &[(b"", true), (b"a", true), (b"aa", true), (b"aaa", true), (b"aaaa", true), (b"abab", true), (b"ab", true), (b"b", true), (b"}", true), (b"a}", true), (b"a{1}", true)]),
        (b"a{ ,}", false, &[(b"", false), (b"a", true), (b"aa", true), (b"aaa", true), (b"aaaa", true), (b"abab", true), (b"ab", true), (b"b", false), (b"}", false), (b"a}", true), (b"a{1}", true)]),
        (b"a{ }", false, &[(b"", false), (b"a", true), (b"aa", true), (b"aaa", true), (b"aaaa", true), (b"abab", true), (b"ab", true), (b"b", false), (b"}", false), (b"a}", true), (b"a{1}", true)]),
        (b"a{1  }", false, &[(b"", false), (b"a", true), (b"aa", true), (b"aaa", true), (b"aaaa", true), (b"abab", true), (b"ab", true), (b"b", false), (b"}", false), (b"a}", true), (b"a{1}", true)]),
        (b"a{,1 }", false, &[(b"", true), (b"a", true), (b"aa", true), (b"aaa", true), (b"aaaa", true), (b"abab", true), (b"ab", true), (b"b", true), (b"}", true), (b"a}", true), (b"a{1}", true)]),
        (b"a{0}", false, &[(b"", true), (b"a", true), (b"aa", true), (b"aaa", true), (b"aaaa", true), (b"abab", true), (b"ab", true), (b"b", true), (b"}", true), (b"a}", true), (b"a{1}", true)]),
        (b"a{0,0}", false, &[(b"", true), (b"a", true), (b"aa", true), (b"aaa", true), (b"aaaa", true), (b"abab", true), (b"ab", true), (b"b", true), (b"}", true), (b"a}", true), (b"a{1}", true)]),
        (b"a{00002}", false, &[(b"", false), (b"a", false), (b"aa", true), (b"aaa", true), (b"aaaa", true), (b"abab", false), (b"ab", false), (b"b", false), (b"}", false), (b"a}", false), (b"a{1}", false)]),
        (b"a{1,2}", false, &[(b"", false), (b"a", true), (b"aa", true), (b"aaa", true), (b"aaaa", true), (b"abab", true), (b"ab", true), (b"b", false), (b"}", false), (b"a}", true), (b"a{1}", true)]),
        (b"^a{2,3}$", false, &[(b"", false), (b"a", false), (b"aa", true), (b"aaa", true), (b"aaaa", false), (b"abab", false), (b"ab", false), (b"b", false), (b"}", false), (b"a}", false), (b"a{1}", false)]),
        (b"^a{0,1}$", false, &[(b"", true), (b"a", true), (b"aa", false), (b"aaa", false), (b"aaaa", false), (b"abab", false), (b"ab", false), (b"b", false), (b"}", false), (b"a}", false), (b"a{1}", false)]),
        (b"^(ab){2}$", false, &[(b"", false), (b"a", false), (b"aa", false), (b"aaa", false), (b"aaaa", false), (b"abab", true), (b"ab", false), (b"b", false), (b"}", false), (b"a}", false), (b"a{1}", false)]),
        (b"^a{3}$", false, &[(b"", false), (b"a", false), (b"aa", false), (b"aaa", true), (b"aaaa", false), (b"abab", false), (b"ab", false), (b"b", false), (b"}", false), (b"a}", false), (b"a{1}", false)]),
        (b"a{-1}", false, &[(b"", false), (b"a", true), (b"aa", true), (b"aaa", true), (b"aaaa", true), (b"abab", true), (b"ab", true), (b"b", false), (b"}", false), (b"a}", true), (b"a{1}", true)]),
        (b"a{~1}", false, &[(b"", false), (b"a", true), (b"aa", true), (b"aaa", true), (b"aaaa", true), (b"abab", true), (b"ab", true), (b"b", false), (b"}", false), (b"a}", true), (b"a{1}", true)]),
        (b"a{+1}", false, &[(b"", false), (b"a", true), (b"aa", true), (b"aaa", true), (b"aaaa", true), (b"abab", true), (b"ab", true), (b"b", false), (b"}", false), (b"a}", true), (b"a{1}", true)]),
        (b"a{#1}", false, &[(b"", false), (b"a", true), (b"aa", true), (b"aaa", true), (b"aaaa", true), (b"abab", true), (b"ab", true), (b"b", false), (b"}", false), (b"a}", true), (b"a{1}", true)]),
        (b"a{~}", false, &[(b"", false), (b"a", true), (b"aa", true), (b"aaa", true), (b"aaaa", true), (b"abab", true), (b"ab", true), (b"b", false), (b"}", false), (b"a}", true), (b"a{1}", true)]),
        (b"a{~1,}", false, &[(b"", false), (b"a", true), (b"aa", true), (b"aaa", true), (b"aaaa", true), (b"abab", true), (b"ab", true), (b"b", false), (b"}", false), (b"a}", true), (b"a{1}", true)]),
        (b"a{1~1}", false, &[(b"", false), (b"a", true), (b"aa", true), (b"aaa", true), (b"aaaa", true), (b"abab", true), (b"ab", true), (b"b", false), (b"}", false), (b"a}", true), (b"a{1}", true)]),
        (b"}", false, &[(b"", false), (b"a", false), (b"aa", false), (b"aaa", false), (b"aaaa", false), (b"abab", false), (b"ab", false), (b"b", false), (b"}", true), (b"a}", true), (b"a{1}", true)]),
        (b"a}", false, &[(b"", false), (b"a", false), (b"aa", false), (b"aaa", false), (b"aaaa", false), (b"abab", false), (b"ab", false), (b"b", false), (b"}", false), (b"a}", true), (b"a{1}", false)]),
        (b"a{0}b", false, &[(b"", false), (b"a", false), (b"aa", false), (b"aaa", false), (b"aaaa", false), (b"abab", true), (b"ab", true), (b"b", true), (b"}", false), (b"a}", false), (b"a{1}", false)]),
        (b"^a{255}$", false, &[(b"aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa", false), (b"aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa", true), (b"aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa", false), (b"aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa", false), (b"", false)]),
        (b"^a{255,}$", false, &[(b"aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa", false), (b"aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa", true), (b"aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa", true), (b"aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa", true), (b"", false)]),
        (b"^(a{15}){17}$", false, &[(b"aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa", false), (b"aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa", true), (b"aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa", false), (b"aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa", false), (b"", false)]),
        (b"^a{,255}$", false, &[(b"aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa", true), (b"aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa", true), (b"aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa", false), (b"aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa", false), (b"", true)]),
        (b".", false, &[(b"", false), (b"a", true), (b"A", true), (b"b", true), (b"ab", true), (b"aB", true), (b"abc", true), (b"xb", true), (b"b", true), (b"aa", true), (b"aaa", true), (b"a\nb", true), (b"a\x00c", true), (b"(a)b", true), (b"a)", true), (b"a*", true), (b"\\", true), (b"d", true), (b"7", true), (b"_", true), (b" ", true), (b"a b", true), (b"\xff", true), (b"\x00", true), (b"-", true), (b"]", true), (b"[", true), (b"xac", true), (b"yxac", true), (b"yxAc", true), (b"yd", true), (b"ac", true)]),
        (b"^.$", false, &[(b"", false), (b"a", true), (b"A", true), (b"b", true), (b"ab", false), (b"aB", false), (b"abc", false), (b"xb", false), (b"b", true), (b"aa", false), (b"aaa", false), (b"a\nb", false), (b"a\x00c", true), (b"(a)b", false), (b"a)", false), (b"a*", false), (b"\\", true), (b"d", true), (b"7", true), (b"_", true), (b" ", true), (b"a b", false), (b"\xff", true), (b"\x00", true), (b"-", true), (b"]", true), (b"[", true), (b"xac", false), (b"yxac", false), (b"yxAc", false), (b"yd", false), (b"ac", false)]),
        (b"a.b", false, &[(b"", false), (b"a", false), (b"A", false), (b"b", false), (b"ab", false), (b"aB", false), (b"abc", false), (b"xb", false), (b"b", false), (b"aa", false), (b"aaa", false), (b"a\nb", true), (b"a\x00c", false), (b"(a)b", true), (b"a)", false), (b"a*", false), (b"\\", false), (b"d", false), (b"7", false), (b"_", false), (b" ", false), (b"a b", true), (b"\xff", false), (b"\x00", false), (b"-", false), (b"]", false), (b"[", false), (b"xac", false), (b"yxac", false), (b"yxAc", false), (b"yd", false), (b"ac", false)]),
        (b"^a", false, &[(b"", false), (b"a", true), (b"A", false), (b"b", false), (b"ab", true), (b"aB", true), (b"abc", true), (b"xb", false), (b"b", false), (b"aa", true), (b"aaa", true), (b"a\nb", true), (b"a\x00c", true), (b"(a)b", false), (b"a)", true), (b"a*", true), (b"\\", false), (b"d", false), (b"7", false), (b"_", false), (b" ", false), (b"a b", true), (b"\xff", false), (b"\x00", false), (b"-", false), (b"]", false), (b"[", false), (b"xac", false), (b"yxac", false), (b"yxAc", false), (b"yd", false), (b"ac", true)]),
        (b"a$", false, &[(b"", false), (b"a", true), (b"A", false), (b"b", false), (b"ab", false), (b"aB", false), (b"abc", false), (b"xb", false), (b"b", false), (b"aa", true), (b"aaa", true), (b"a\nb", false), (b"a\x00c", false), (b"(a)b", false), (b"a)", false), (b"a*", false), (b"\\", false), (b"d", false), (b"7", false), (b"_", false), (b" ", false), (b"a b", false), (b"\xff", false), (b"\x00", false), (b"-", false), (b"]", false), (b"[", false), (b"xac", false), (b"yxac", false), (b"yxAc", false), (b"yd", false), (b"ac", false)]),
        (b"^a$", false, &[(b"", false), (b"a", true), (b"A", false), (b"b", false), (b"ab", false), (b"aB", false), (b"abc", false), (b"xb", false), (b"b", false), (b"aa", false), (b"aaa", false), (b"a\nb", false), (b"a\x00c", false), (b"(a)b", false), (b"a)", false), (b"a*", false), (b"\\", false), (b"d", false), (b"7", false), (b"_", false), (b" ", false), (b"a b", false), (b"\xff", false), (b"\x00", false), (b"-", false), (b"]", false), (b"[", false), (b"xac", false), (b"yxac", false), (b"yxAc", false), (b"yd", false), (b"ac", false)]),
        (b"^$", false, &[(b"", true), (b"a", false), (b"A", false), (b"b", false), (b"ab", false), (b"aB", false), (b"abc", false), (b"xb", false), (b"b", false), (b"aa", false), (b"aaa", false), (b"a\nb", false), (b"a\x00c", false), (b"(a)b", false), (b"a)", false), (b"a*", false), (b"\\", false), (b"d", false), (b"7", false), (b"_", false), (b" ", false), (b"a b", false), (b"\xff", false), (b"\x00", true), (b"-", false), (b"]", false), (b"[", false), (b"xac", false), (b"yxac", false), (b"yxAc", false), (b"yd", false), (b"ac", false)]),
        (b"^", false, &[(b"", true), (b"a", true), (b"A", true), (b"b", true), (b"ab", true), (b"aB", true), (b"abc", true), (b"xb", true), (b"b", true), (b"aa", true), (b"aaa", true), (b"a\nb", true), (b"a\x00c", true), (b"(a)b", true), (b"a)", true), (b"a*", true), (b"\\", true), (b"d", true), (b"7", true), (b"_", true), (b" ", true), (b"a b", true), (b"\xff", true), (b"\x00", true), (b"-", true), (b"]", true), (b"[", true), (b"xac", true), (b"yxac", true), (b"yxAc", true), (b"yd", true), (b"ac", true)]),
        (b"$", false, &[(b"", true), (b"a", true), (b"A", true), (b"b", true), (b"ab", true), (b"aB", true), (b"abc", true), (b"xb", true), (b"b", true), (b"aa", true), (b"aaa", true), (b"a\nb", true), (b"a\x00c", true), (b"(a)b", true), (b"a)", true), (b"a*", true), (b"\\", true), (b"d", true), (b"7", true), (b"_", true), (b" ", true), (b"a b", true), (b"\xff", true), (b"\x00", true), (b"-", true), (b"]", true), (b"[", true), (b"xac", true), (b"yxac", true), (b"yxAc", true), (b"yd", true), (b"ac", true)]),
        (b"a^", false, &[(b"", false), (b"a", false), (b"A", false), (b"b", false), (b"ab", false), (b"aB", false), (b"abc", false), (b"xb", false), (b"b", false), (b"aa", false), (b"aaa", false), (b"a\nb", false), (b"a\x00c", false), (b"(a)b", false), (b"a)", false), (b"a*", false), (b"\\", false), (b"d", false), (b"7", false), (b"_", false), (b" ", false), (b"a b", false), (b"\xff", false), (b"\x00", false), (b"-", false), (b"]", false), (b"[", false), (b"xac", false), (b"yxac", false), (b"yxAc", false), (b"yd", false), (b"ac", false)]),
        (b"$a", false, &[(b"", false), (b"a", false), (b"A", false), (b"b", false), (b"ab", false), (b"aB", false), (b"abc", false), (b"xb", false), (b"b", false), (b"aa", false), (b"aaa", false), (b"a\nb", false), (b"a\x00c", false), (b"(a)b", false), (b"a)", false), (b"a*", false), (b"\\", false), (b"d", false), (b"7", false), (b"_", false), (b" ", false), (b"a b", false), (b"\xff", false), (b"\x00", false), (b"-", false), (b"]", false), (b"[", false), (b"xac", false), (b"yxac", false), (b"yxAc", false), (b"yd", false), (b"ac", false)]),
        (b"a^b", false, &[(b"", false), (b"a", false), (b"A", false), (b"b", false), (b"ab", false), (b"aB", false), (b"abc", false), (b"xb", false), (b"b", false), (b"aa", false), (b"aaa", false), (b"a\nb", false), (b"a\x00c", false), (b"(a)b", false), (b"a)", false), (b"a*", false), (b"\\", false), (b"d", false), (b"7", false), (b"_", false), (b" ", false), (b"a b", false), (b"\xff", false), (b"\x00", false), (b"-", false), (b"]", false), (b"[", false), (b"xac", false), (b"yxac", false), (b"yxAc", false), (b"yd", false), (b"ac", false)]),
        (b"a$b", false, &[(b"", false), (b"a", false), (b"A", false), (b"b", false), (b"ab", false), (b"aB", false), (b"abc", false), (b"xb", false), (b"b", false), (b"aa", false), (b"aaa", false), (b"a\nb", false), (b"a\x00c", false), (b"(a)b", false), (b"a)", false), (b"a*", false), (b"\\", false), (b"d", false), (b"7", false), (b"_", false), (b" ", false), (b"a b", false), (b"\xff", false), (b"\x00", false), (b"-", false), (b"]", false), (b"[", false), (b"xac", false), (b"yxac", false), (b"yxAc", false), (b"yd", false), (b"ac", false)]),
        (b"(?n).", false, &[(b"", false), (b"a", true), (b"A", true), (b"b", true), (b"ab", true), (b"aB", true), (b"abc", true), (b"xb", true), (b"b", true), (b"aa", true), (b"aaa", true), (b"a\nb", true), (b"a\x00c", true), (b"(a)b", true), (b"a)", true), (b"a*", true), (b"\\", true), (b"d", true), (b"7", true), (b"_", true), (b" ", true), (b"a b", true), (b"\xff", true), (b"\x00", true), (b"-", true), (b"]", true), (b"[", true), (b"xac", true), (b"yxac", true), (b"yxAc", true), (b"yd", true), (b"ac", true)]),
        (b"(?n)a.b", false, &[(b"", false), (b"a", false), (b"A", false), (b"b", false), (b"ab", false), (b"aB", false), (b"abc", false), (b"xb", false), (b"b", false), (b"aa", false), (b"aaa", false), (b"a\nb", false), (b"a\x00c", false), (b"(a)b", true), (b"a)", false), (b"a*", false), (b"\\", false), (b"d", false), (b"7", false), (b"_", false), (b" ", false), (b"a b", true), (b"\xff", false), (b"\x00", false), (b"-", false), (b"]", false), (b"[", false), (b"xac", false), (b"yxac", false), (b"yxAc", false), (b"yd", false), (b"ac", false)]),
        (b"(?n)a[^x]b", false, &[(b"", false), (b"a", false), (b"A", false), (b"b", false), (b"ab", false), (b"aB", false), (b"abc", false), (b"xb", false), (b"b", false), (b"aa", false), (b"aaa", false), (b"a\nb", true), (b"a\x00c", false), (b"(a)b", true), (b"a)", false), (b"a*", false), (b"\\", false), (b"d", false), (b"7", false), (b"_", false), (b" ", false), (b"a b", true), (b"\xff", false), (b"\x00", false), (b"-", false), (b"]", false), (b"[", false), (b"xac", false), (b"yxac", false), (b"yxAc", false), (b"yd", false), (b"ac", false)]),
        (b"(?n)^b", false, &[(b"", false), (b"a", false), (b"A", false), (b"b", true), (b"ab", false), (b"aB", false), (b"abc", false), (b"xb", false), (b"b", true), (b"aa", false), (b"aaa", false), (b"a\nb", false), (b"a\x00c", false), (b"(a)b", false), (b"a)", false), (b"a*", false), (b"\\", false), (b"d", false), (b"7", false), (b"_", false), (b" ", false), (b"a b", false), (b"\xff", false), (b"\x00", false), (b"-", false), (b"]", false), (b"[", false), (b"xac", false), (b"yxac", false), (b"yxAc", false), (b"yd", false), (b"ac", false)]),
        (b"(?n)a$", false, &[(b"", false), (b"a", true), (b"A", false), (b"b", false), (b"ab", false), (b"aB", false), (b"abc", false), (b"xb", false), (b"b", false), (b"aa", true), (b"aaa", true), (b"a\nb", false), (b"a\x00c", true), (b"(a)b", false), (b"a)", false), (b"a*", false), (b"\\", false), (b"d", false), (b"7", false), (b"_", false), (b" ", false), (b"a b", false), (b"\xff", false), (b"\x00", false), (b"-", false), (b"]", false), (b"[", false), (b"xac", false), (b"yxac", false), (b"yxAc", false), (b"yd", false), (b"ac", false)]),
        (b"a.c", false, &[(b"", false), (b"a", false), (b"A", false), (b"b", false), (b"ab", false), (b"aB", false), (b"abc", true), (b"xb", false), (b"b", false), (b"aa", false), (b"aaa", false), (b"a\nb", false), (b"a\x00c", true), (b"(a)b", false), (b"a)", false), (b"a*", false), (b"\\", false), (b"d", false), (b"7", false), (b"_", false), (b" ", false), (b"a b", false), (b"\xff", false), (b"\x00", false), (b"-", false), (b"]", false), (b"[", false), (b"xac", false), (b"yxac", false), (b"yxAc", false), (b"yd", false), (b"ac", false)]),
        (b"..", false, &[(b"", false), (b"a", false), (b"A", false), (b"b", false), (b"ab", true), (b"aB", true), (b"abc", true), (b"xb", true), (b"b", false), (b"aa", true), (b"aaa", true), (b"a\nb", true), (b"a\x00c", true), (b"(a)b", true), (b"a)", true), (b"a*", true), (b"\\", false), (b"d", false), (b"7", false), (b"_", false), (b" ", false), (b"a b", true), (b"\xff", false), (b"\x00", false), (b"-", false), (b"]", false), (b"[", false), (b"xac", true), (b"yxac", true), (b"yxAc", true), (b"yd", true), (b"ac", true)]),
        (b"[ab]", false, &[(b"", false), (b"a", true), (b"A", false), (b"b", true), (b"ab", true), (b"aB", true), (b"abc", true), (b"xb", true), (b"b", true), (b"aa", true), (b"aaa", true), (b"a\nb", true), (b"a\x00c", true), (b"(a)b", true), (b"a)", true), (b"a*", true), (b"\\", false), (b"d", false), (b"7", false), (b"_", false), (b" ", false), (b"a b", true), (b"\xff", false), (b"\x00", false), (b"-", false), (b"]", false), (b"[", false), (b"xac", true), (b"yxac", true), (b"yxAc", false), (b"yd", false), (b"ac", true), (b"c", false), (b"0]", false), (b":", false), (b"a]", true), (b"\\]", false), (b"\x7f", false), (b"\x80", false), (b".", false), (b"*", false), (b"+", false), (b"$", false)]),
        (b"[^ab]", false, &[(b"", false), (b"a", false), (b"A", true), (b"b", false), (b"ab", false), (b"aB", true), (b"abc", true), (b"xb", true), (b"b", false), (b"aa", false), (b"aaa", false), (b"a\nb", true), (b"a\x00c", true), (b"(a)b", true), (b"a)", true), (b"a*", true), (b"\\", true), (b"d", true), (b"7", true), (b"_", true), (b" ", true), (b"a b", true), (b"\xff", true), (b"\x00", true), (b"-", true), (b"]", true), (b"[", true), (b"xac", true), (b"yxac", true), (b"yxAc", true), (b"yd", true), (b"ac", true), (b"c", true), (b"0]", true), (b":", true), (b"a]", true), (b"\\]", true), (b"\x7f", true), (b"\x80", true), (b".", true), (b"*", true), (b"+", true), (b"$", true)]),
        (b"[a-c]", false, &[(b"", false), (b"a", true), (b"A", false), (b"b", true), (b"ab", true), (b"aB", true), (b"abc", true), (b"xb", true), (b"b", true), (b"aa", true), (b"aaa", true), (b"a\nb", true), (b"a\x00c", true), (b"(a)b", true), (b"a)", true), (b"a*", true), (b"\\", false), (b"d", false), (b"7", false), (b"_", false), (b" ", false), (b"a b", true), (b"\xff", false), (b"\x00", false), (b"-", false), (b"]", false), (b"[", false), (b"xac", true), (b"yxac", true), (b"yxAc", true), (b"yd", false), (b"ac", true), (b"c", true), (b"0]", false), (b":", false), (b"a]", true), (b"\\]", false), (b"\x7f", false), (b"\x80", false), (b".", false), (b"*", false), (b"+", false), (b"$", false)]),
        (b"[^a-c]", false, &[(b"", false), (b"a", false), (b"A", true), (b"b", false), (b"ab", false), (b"aB", true), (b"abc", false), (b"xb", true), (b"b", false), (b"aa", false), (b"aaa", false), (b"a\nb", true), (b"a\x00c", true), (b"(a)b", true), (b"a)", true), (b"a*", true), (b"\\", true), (b"d", true), (b"7", true), (b"_", true), (b" ", true), (b"a b", true), (b"\xff", true), (b"\x00", true), (b"-", true), (b"]", true), (b"[", true), (b"xac", true), (b"yxac", true), (b"yxAc", true), (b"yd", true), (b"ac", false), (b"c", false), (b"0]", true), (b":", true), (b"a]", true), (b"\\]", true), (b"\x7f", true), (b"\x80", true), (b".", true), (b"*", true), (b"+", true), (b"$", true)]),
        (b"[]a]", false, &[(b"", false), (b"a", true), (b"A", false), (b"b", false), (b"ab", true), (b"aB", true), (b"abc", true), (b"xb", false), (b"b", false), (b"aa", true), (b"aaa", true), (b"a\nb", true), (b"a\x00c", true), (b"(a)b", true), (b"a)", true), (b"a*", true), (b"\\", false), (b"d", false), (b"7", false), (b"_", false), (b" ", false), (b"a b", true), (b"\xff", false), (b"\x00", false), (b"-", false), (b"]", true), (b"[", false), (b"xac", true), (b"yxac", true), (b"yxAc", false), (b"yd", false), (b"ac", true), (b"c", false), (b"0]", true), (b":", false), (b"a]", true), (b"\\]", true), (b"\x7f", false), (b"\x80", false), (b".", false), (b"*", false), (b"+", false), (b"$", false)]),
        (b"[^]a]", false, &[(b"", false), (b"a", false), (b"A", true), (b"b", true), (b"ab", true), (b"aB", true), (b"abc", true), (b"xb", true), (b"b", true), (b"aa", false), (b"aaa", false), (b"a\nb", true), (b"a\x00c", true), (b"(a)b", true), (b"a)", true), (b"a*", true), (b"\\", true), (b"d", true), (b"7", true), (b"_", true), (b" ", true), (b"a b", true), (b"\xff", true), (b"\x00", true), (b"-", true), (b"]", false), (b"[", true), (b"xac", true), (b"yxac", true), (b"yxAc", true), (b"yd", true), (b"ac", true), (b"c", true), (b"0]", true), (b":", true), (b"a]", false), (b"\\]", true), (b"\x7f", true), (b"\x80", true), (b".", true), (b"*", true), (b"+", true), (b"$", true)]),
        (b"[]-a]", false, &[(b"", false), (b"a", true), (b"A", false), (b"b", false), (b"ab", true), (b"aB", true), (b"abc", true), (b"xb", false), (b"b", false), (b"aa", true), (b"aaa", true), (b"a\nb", true), (b"a\x00c", true), (b"(a)b", true), (b"a)", true), (b"a*", true), (b"\\", false), (b"d", false), (b"7", false), (b"_", true), (b" ", false), (b"a b", true), (b"\xff", false), (b"\x00", false), (b"-", false), (b"]", true), (b"[", false), (b"xac", true), (b"yxac", true), (b"yxAc", false), (b"yd", false), (b"ac", true), (b"c", false), (b"0]", true), (b":", false), (b"a]", true), (b"\\]", true), (b"\x7f", false), (b"\x80", false), (b".", false), (b"*", false), (b"+", false), (b"$", false)]),
        (b"[a-]", false, &[(b"", false), (b"a", true), (b"A", false), (b"b", false), (b"ab", true), (b"aB", true), (b"abc", true), (b"xb", false), (b"b", false), (b"aa", true), (b"aaa", true), (b"a\nb", true), (b"a\x00c", true), (b"(a)b", true), (b"a)", true), (b"a*", true), (b"\\", false), (b"d", false), (b"7", false), (b"_", false), (b" ", false), (b"a b", true), (b"\xff", false), (b"\x00", false), (b"-", true), (b"]", false), (b"[", false), (b"xac", true), (b"yxac", true), (b"yxAc", false), (b"yd", false), (b"ac", true), (b"c", false), (b"0]", false), (b":", false), (b"a]", true), (b"\\]", false), (b"\x7f", false), (b"\x80", false), (b".", false), (b"*", false), (b"+", false), (b"$", false)]),
        (b"[-a]", false, &[(b"", false), (b"a", true), (b"A", false), (b"b", false), (b"ab", true), (b"aB", true), (b"abc", true), (b"xb", false), (b"b", false), (b"aa", true), (b"aaa", true), (b"a\nb", true), (b"a\x00c", true), (b"(a)b", true), (b"a)", true), (b"a*", true), (b"\\", false), (b"d", false), (b"7", false), (b"_", false), (b" ", false), (b"a b", true), (b"\xff", false), (b"\x00", false), (b"-", true), (b"]", false), (b"[", false), (b"xac", true), (b"yxac", true), (b"yxAc", false), (b"yd", false), (b"ac", true), (b"c", false), (b"0]", false), (b":", false), (b"a]", true), (b"\\]", false), (b"\x7f", false), (b"\x80", false), (b".", false), (b"*", false), (b"+", false), (b"$", false)]),
        (b"[^-a]", false, &[(b"", false), (b"a", false), (b"A", true), (b"b", true), (b"ab", true), (b"aB", true), (b"abc", true), (b"xb", true), (b"b", true), (b"aa", false), (b"aaa", false), (b"a\nb", true), (b"a\x00c", true), (b"(a)b", true), (b"a)", true), (b"a*", true), (b"\\", true), (b"d", true), (b"7", true), (b"_", true), (b" ", true), (b"a b", true), (b"\xff", true), (b"\x00", true), (b"-", false), (b"]", true), (b"[", true), (b"xac", true), (b"yxac", true), (b"yxAc", true), (b"yd", true), (b"ac", true), (b"c", true), (b"0]", true), (b":", true), (b"a]", true), (b"\\]", true), (b"\x7f", true), (b"\x80", true), (b".", true), (b"*", true), (b"+", true), (b"$", true)]),
        (b"[--a]", false, &[(b"", false), (b"a", true), (b"A", true), (b"b", false), (b"ab", true), (b"aB", true), (b"abc", true), (b"xb", false), (b"b", false), (b"aa", true), (b"aaa", true), (b"a\nb", true), (b"a\x00c", true), (b"(a)b", true), (b"a)", true), (b"a*", true), (b"\\", true), (b"d", false), (b"7", true), (b"_", true), (b" ", false), (b"a b", true), (b"\xff", false), (b"\x00", false), (b"-", true), (b"]", true), (b"[", true), (b"xac", true), (b"yxac", true), (b"yxAc", true), (b"yd", false), (b"ac", true), (b"c", false), (b"0]", true), (b":", true), (b"a]", true), (b"\\]", true), (b"\x7f", false), (b"\x80", false), (b".", true), (b"*", false), (b"+", false), (b"$", false)]),
        (b"[!--]", false, &[(b"", false), (b"a", false), (b"A", false), (b"b", false), (b"ab", false), (b"aB", false), (b"abc", false), (b"xb", false), (b"b", false), (b"aa", false), (b"aaa", false), (b"a\nb", false), (b"a\x00c", false), (b"(a)b", true), (b"a)", true), (b"a*", true), (b"\\", false), (b"d", false), (b"7", false), (b"_", false), (b" ", false), (b"a b", false), (b"\xff", false), (b"\x00", false), (b"-", true), (b"]", false), (b"[", false), (b"xac", false), (b"yxac", false), (b"yxAc", false), (b"yd", false), (b"ac", false), (b"c", false), (b"0]", false), (b":", false), (b"a]", false), (b"\\]", false), (b"\x7f", false), (b"\x80", false), (b".", false), (b"*", true), (b"+", true), (b"$", true)]),
        (b"[\\d]", false, &[(b"", false), (b"a", false), (b"A", false), (b"b", false), (b"ab", false), (b"aB", false), (b"abc", false), (b"xb", false), (b"b", false), (b"aa", false), (b"aaa", false), (b"a\nb", false), (b"a\x00c", false), (b"(a)b", false), (b"a)", false), (b"a*", false), (b"\\", true), (b"d", true), (b"7", false), (b"_", false), (b" ", false), (b"a b", false), (b"\xff", false), (b"\x00", false), (b"-", false), (b"]", false), (b"[", false), (b"xac", false), (b"yxac", false), (b"yxAc", false), (b"yd", true), (b"ac", false), (b"c", false), (b"0]", false), (b":", false), (b"a]", false), (b"\\]", true), (b"\x7f", false), (b"\x80", false), (b".", false), (b"*", false), (b"+", false), (b"$", false)]),
        (b"[[:alpha:]]", false, &[(b"", false), (b"a", true), (b"A", true), (b"b", true), (b"ab", true), (b"aB", true), (b"abc", true), (b"xb", true), (b"b", true), (b"aa", true), (b"aaa", true), (b"a\nb", true), (b"a\x00c", true), (b"(a)b", true), (b"a)", true), (b"a*", true), (b"\\", false), (b"d", true), (b"7", false), (b"_", false), (b" ", false), (b"a b", true), (b"\xff", false), (b"\x00", false), (b"-", false), (b"]", false), (b"[", false), (b"xac", true), (b"yxac", true), (b"yxAc", true), (b"yd", true), (b"ac", true), (b"c", true), (b"0]", false), (b":", false), (b"a]", true), (b"\\]", false), (b"\x7f", false), (b"\x80", false), (b".", false), (b"*", false), (b"+", false), (b"$", false)]),
        (b"[[:digit:]]", false, &[(b"", false), (b"a", false), (b"A", false), (b"b", false), (b"ab", false), (b"aB", false), (b"abc", false), (b"xb", false), (b"b", false), (b"aa", false), (b"aaa", false), (b"a\nb", false), (b"a\x00c", false), (b"(a)b", false), (b"a)", false), (b"a*", false), (b"\\", false), (b"d", false), (b"7", true), (b"_", false), (b" ", false), (b"a b", false), (b"\xff", false), (b"\x00", false), (b"-", false), (b"]", false), (b"[", false), (b"xac", false), (b"yxac", false), (b"yxAc", false), (b"yd", false), (b"ac", false), (b"c", false), (b"0]", true), (b":", false), (b"a]", false), (b"\\]", false), (b"\x7f", false), (b"\x80", false), (b".", false), (b"*", false), (b"+", false), (b"$", false)]),
        (b"[^[:alnum:]]", false, &[(b"", false), (b"a", false), (b"A", false), (b"b", false), (b"ab", false), (b"aB", false), (b"abc", false), (b"xb", false), (b"b", false), (b"aa", false), (b"aaa", false), (b"a\nb", true), (b"a\x00c", true), (b"(a)b", true), (b"a)", true), (b"a*", true), (b"\\", true), (b"d", false), (b"7", false), (b"_", true), (b" ", true), (b"a b", true), (b"\xff", true), (b"\x00", true), (b"-", true), (b"]", true), (b"[", true), (b"xac", false), (b"yxac", false), (b"yxAc", false), (b"yd", false), (b"ac", false), (b"c", false), (b"0]", true), (b":", true), (b"a]", true), (b"\\]", true), (b"\x7f", true), (b"\x80", true), (b".", true), (b"*", true), (b"+", true), (b"$", true)]),
        (b"[[:alpha:]x]", false, &[(b"", false), (b"a", true), (b"A", true), (b"b", true), (b"ab", true), (b"aB", true), (b"abc", true), (b"xb", true), (b"b", true), (b"aa", true), (b"aaa", true), (b"a\nb", true), (b"a\x00c", true), (b"(a)b", true), (b"a)", true), (b"a*", true), (b"\\", false), (b"d", true), (b"7", false), (b"_", false), (b" ", false), (b"a b", true), (b"\xff", false), (b"\x00", false), (b"-", false), (b"]", false), (b"[", false), (b"xac", true), (b"yxac", true), (b"yxAc", true), (b"yd", true), (b"ac", true), (b"c", true), (b"0]", false), (b":", false), (b"a]", true), (b"\\]", false), (b"\x7f", false), (b"\x80", false), (b".", false), (b"*", false), (b"+", false), (b"$", false)]),
        (b"[[:alpha:x]", false, &[(b"", false), (b"a", true), (b"A", true), (b"b", true), (b"ab", true), (b"aB", true), (b"abc", true), (b"xb", true), (b"b", true), (b"aa", true), (b"aaa", true), (b"a\nb", true), (b"a\x00c", true), (b"(a)b", true), (b"a)", true), (b"a*", true), (b"\\", false), (b"d", true), (b"7", false), (b"_", false), (b" ", false), (b"a b", true), (b"\xff", false), (b"\x00", false), (b"-", false), (b"]", false), (b"[", false), (b"xac", true), (b"yxac", true), (b"yxAc", true), (b"yd", true), (b"ac", true), (b"c", true), (b"0]", false), (b":", false), (b"a]", true), (b"\\]", false), (b"\x7f", false), (b"\x80", false), (b".", false), (b"*", false), (b"+", false), (b"$", false)]),
        (b"[0-[:digit:]]", false, &[(b"", false), (b"a", false), (b"A", false), (b"b", false), (b"ab", false), (b"aB", false), (b"abc", false), (b"xb", false), (b"b", false), (b"aa", false), (b"aaa", false), (b"a\nb", false), (b"a\x00c", false), (b"(a)b", false), (b"a)", false), (b"a*", false), (b"\\", false), (b"d", false), (b"7", false), (b"_", false), (b" ", false), (b"a b", false), (b"\xff", false), (b"\x00", false), (b"-", false), (b"]", false), (b"[", false), (b"xac", false), (b"yxac", false), (b"yxAc", false), (b"yd", false), (b"ac", false), (b"c", false), (b"0]", true), (b":", false), (b"a]", false), (b"\\]", false), (b"\x7f", false), (b"\x80", false), (b".", false), (b"*", false), (b"+", false), (b"$", false)]),
        (b"[[]", false, &[(b"", false), (b"a", false), (b"A", false), (b"b", false), (b"ab", false), (b"aB", false), (b"abc", false), (b"xb", false), (b"b", false), (b"aa", false), (b"aaa", false), (b"a\nb", false), (b"a\x00c", false), (b"(a)b", false), (b"a)", false), (b"a*", false), (b"\\", false), (b"d", false), (b"7", false), (b"_", false), (b" ", false), (b"a b", false), (b"\xff", false), (b"\x00", false), (b"-", false), (b"]", false), (b"[", true), (b"xac", false), (b"yxac", false), (b"yxAc", false), (b"yd", false), (b"ac", false), (b"c", false), (b"0]", false), (b":", false), (b"a]", false), (b"\\]", false), (b"\x7f", false), (b"\x80", false), (b".", false), (b"*", false), (b"+", false), (b"$", false)]),
        (b"[[a]", false, &[(b"", false), (b"a", true), (b"A", false), (b"b", false), (b"ab", true), (b"aB", true), (b"abc", true), (b"xb", false), (b"b", false), (b"aa", true), (b"aaa", true), (b"a\nb", true), (b"a\x00c", true), (b"(a)b", true), (b"a)", true), (b"a*", true), (b"\\", false), (b"d", false), (b"7", false), (b"_", false), (b" ", false), (b"a b", true), (b"\xff", false), (b"\x00", false), (b"-", false), (b"]", false), (b"[", true), (b"xac", true), (b"yxac", true), (b"yxAc", false), (b"yd", false), (b"ac", true), (b"c", false), (b"0]", false), (b":", false), (b"a]", true), (b"\\]", false), (b"\x7f", false), (b"\x80", false), (b".", false), (b"*", false), (b"+", false), (b"$", false)]),
        (b"[\x7f-\x80]", false, &[(b"", false), (b"a", false), (b"A", false), (b"b", false), (b"ab", false), (b"aB", false), (b"abc", false), (b"xb", false), (b"b", false), (b"aa", false), (b"aaa", false), (b"a\nb", false), (b"a\x00c", false), (b"(a)b", false), (b"a)", false), (b"a*", false), (b"\\", false), (b"d", false), (b"7", false), (b"_", false), (b" ", false), (b"a b", false), (b"\xff", false), (b"\x00", false), (b"-", false), (b"]", false), (b"[", false), (b"xac", false), (b"yxac", false), (b"yxAc", false), (b"yd", false), (b"ac", false), (b"c", false), (b"0]", false), (b":", false), (b"a]", false), (b"\\]", false), (b"\x7f", true), (b"\x80", true), (b".", false), (b"*", false), (b"+", false), (b"$", false)]),
        (b"[a\\]]", false, &[(b"", false), (b"a", false), (b"A", false), (b"b", false), (b"ab", false), (b"aB", false), (b"abc", false), (b"xb", false), (b"b", false), (b"aa", false), (b"aaa", false), (b"a\nb", false), (b"a\x00c", false), (b"(a)b", false), (b"a)", false), (b"a*", false), (b"\\", false), (b"d", false), (b"7", false), (b"_", false), (b" ", false), (b"a b", false), (b"\xff", false), (b"\x00", false), (b"-", false), (b"]", false), (b"[", false), (b"xac", false), (b"yxac", false), (b"yxAc", false), (b"yd", false), (b"ac", false), (b"c", false), (b"0]", false), (b":", false), (b"a]", true), (b"\\]", true), (b"\x7f", false), (b"\x80", false), (b".", false), (b"*", false), (b"+", false), (b"$", false)]),
        (b"]", false, &[(b"", false), (b"a", false), (b"A", false), (b"b", false), (b"ab", false), (b"aB", false), (b"abc", false), (b"xb", false), (b"b", false), (b"aa", false), (b"aaa", false), (b"a\nb", false), (b"a\x00c", false), (b"(a)b", false), (b"a)", false), (b"a*", false), (b"\\", false), (b"d", false), (b"7", false), (b"_", false), (b" ", false), (b"a b", false), (b"\xff", false), (b"\x00", false), (b"-", false), (b"]", true), (b"[", false), (b"xac", false), (b"yxac", false), (b"yxAc", false), (b"yd", false), (b"ac", false), (b"c", false), (b"0]", true), (b":", false), (b"a]", true), (b"\\]", true), (b"\x7f", false), (b"\x80", false), (b".", false), (b"*", false), (b"+", false), (b"$", false)]),
        (b"[^aa-c]", false, &[(b"", false), (b"a", false), (b"A", true), (b"b", true), (b"ab", true), (b"aB", true), (b"abc", true), (b"xb", true), (b"b", true), (b"aa", false), (b"aaa", false), (b"a\nb", true), (b"a\x00c", true), (b"(a)b", true), (b"a)", true), (b"a*", true), (b"\\", true), (b"d", true), (b"7", true), (b"_", true), (b" ", true), (b"a b", true), (b"\xff", true), (b"\x00", true), (b"-", true), (b"]", true), (b"[", true), (b"xac", true), (b"yxac", true), (b"yxAc", true), (b"yd", true), (b"ac", true), (b"c", true), (b"0]", true), (b":", true), (b"a]", true), (b"\\]", true), (b"\x7f", true), (b"\x80", true), (b".", true), (b"*", true), (b"+", true), (b"$", true)]),
        (b"[^a-ca]", false, &[(b"", false), (b"a", false), (b"A", true), (b"b", false), (b"ab", false), (b"aB", true), (b"abc", false), (b"xb", true), (b"b", false), (b"aa", false), (b"aaa", false), (b"a\nb", true), (b"a\x00c", true), (b"(a)b", true), (b"a)", true), (b"a*", true), (b"\\", true), (b"d", true), (b"7", true), (b"_", true), (b" ", true), (b"a b", true), (b"\xff", true), (b"\x00", true), (b"-", true), (b"]", true), (b"[", true), (b"xac", true), (b"yxac", true), (b"yxAc", true), (b"yd", true), (b"ac", false), (b"c", false), (b"0]", true), (b":", true), (b"a]", true), (b"\\]", true), (b"\x7f", true), (b"\x80", true), (b".", true), (b"*", true), (b"+", true), (b"$", true)]),
        (b"[^ba-c]", false, &[(b"", false), (b"a", false), (b"A", true), (b"b", false), (b"ab", false), (b"aB", true), (b"abc", false), (b"xb", true), (b"b", false), (b"aa", false), (b"aaa", false), (b"a\nb", true), (b"a\x00c", true), (b"(a)b", true), (b"a)", true), (b"a*", true), (b"\\", true), (b"d", true), (b"7", true), (b"_", true), (b" ", true), (b"a b", true), (b"\xff", true), (b"\x00", true), (b"-", true), (b"]", true), (b"[", true), (b"xac", true), (b"yxac", true), (b"yxAc", true), (b"yd", true), (b"ac", false), (b"c", false), (b"0]", true), (b":", true), (b"a]", true), (b"\\]", true), (b"\x7f", true), (b"\x80", true), (b".", true), (b"*", true), (b"+", true), (b"$", true)]),
        (b"[^]b-\xff]", false, &[(b"", false), (b"a", true), (b"A", true), (b"b", false), (b"ab", true), (b"aB", true), (b"abc", true), (b"xb", false), (b"b", false), (b"aa", true), (b"aaa", true), (b"a\nb", true), (b"a\x00c", true), (b"(a)b", true), (b"a)", true), (b"a*", true), (b"\\", true), (b"d", false), (b"7", true), (b"_", true), (b" ", true), (b"a b", true), (b"\xff", false), (b"\x00", true), (b"-", true), (b"]", false), (b"[", true), (b"xac", true), (b"yxac", true), (b"yxAc", true), (b"yd", false), (b"ac", true), (b"c", false), (b"0]", true), (b":", true), (b"a]", true), (b"\\]", true), (b"\x7f", false), (b"\x80", false), (b".", true), (b"*", true), (b"+", true), (b"$", true)]),
        (b"[.]", false, &[(b"", false), (b"a", false), (b"A", false), (b"b", false), (b"ab", false), (b"aB", false), (b"abc", false), (b"xb", false), (b"b", false), (b"aa", false), (b"aaa", false), (b"a\nb", false), (b"a\x00c", false), (b"(a)b", false), (b"a)", false), (b"a*", false), (b"\\", false), (b"d", false), (b"7", false), (b"_", false), (b" ", false), (b"a b", false), (b"\xff", false), (b"\x00", false), (b"-", false), (b"]", false), (b"[", false), (b"xac", false), (b"yxac", false), (b"yxAc", false), (b"yd", false), (b"ac", false), (b"c", false), (b"0]", false), (b":", false), (b"a]", false), (b"\\]", false), (b"\x7f", false), (b"\x80", false), (b".", true), (b"*", false), (b"+", false), (b"$", false)]),
        (b"[*+?{}()|^$]", false, &[(b"", false), (b"a", false), (b"A", false), (b"b", false), (b"ab", false), (b"aB", false), (b"abc", false), (b"xb", false), (b"b", false), (b"aa", false), (b"aaa", false), (b"a\nb", false), (b"a\x00c", false), (b"(a)b", true), (b"a)", true), (b"a*", true), (b"\\", false), (b"d", false), (b"7", false), (b"_", false), (b" ", false), (b"a b", false), (b"\xff", false), (b"\x00", false), (b"-", false), (b"]", false), (b"[", false), (b"xac", false), (b"yxac", false), (b"yxAc", false), (b"yd", false), (b"ac", false), (b"c", false), (b"0]", false), (b":", false), (b"a]", false), (b"\\]", false), (b"\x7f", false), (b"\x80", false), (b".", false), (b"*", true), (b"+", true), (b"$", true)]),
        (b"[[:alnum:]]", false, &[(b"a", true), (b"Z", true), (b"g", true), (b"G", true), (b"5", true), (b"_", false), (b" ", false), (b"\t", false), (b"\n", false), (b"\x0b", false), (b"\x0c", false), (b"\r", false), (b"\x00", false), (b"\x7f", false), (b"!", false), (b"~", false), (b"\x80", false), (b"\xff", false), (b"\x1b", false), (b"", false)]),
        (b"[[:alpha:]]", false, &[(b"a", true), (b"Z", true), (b"g", true), (b"G", true), (b"5", false), (b"_", false), (b" ", false), (b"\t", false), (b"\n", false), (b"\x0b", false), (b"\x0c", false), (b"\r", false), (b"\x00", false), (b"\x7f", false), (b"!", false), (b"~", false), (b"\x80", false), (b"\xff", false), (b"\x1b", false), (b"", false)]),
        (b"[[:cntrl:]]", false, &[(b"a", false), (b"Z", false), (b"g", false), (b"G", false), (b"5", false), (b"_", false), (b" ", false), (b"\t", true), (b"\n", true), (b"\x0b", true), (b"\x0c", true), (b"\r", true), (b"\x00", true), (b"\x7f", true), (b"!", false), (b"~", false), (b"\x80", false), (b"\xff", false), (b"\x1b", true), (b"", false)]),
        (b"[[:digit:]]", false, &[(b"a", false), (b"Z", false), (b"g", false), (b"G", false), (b"5", true), (b"_", false), (b" ", false), (b"\t", false), (b"\n", false), (b"\x0b", false), (b"\x0c", false), (b"\r", false), (b"\x00", false), (b"\x7f", false), (b"!", false), (b"~", false), (b"\x80", false), (b"\xff", false), (b"\x1b", false), (b"", false)]),
        (b"[[:graph:]]", false, &[(b"a", true), (b"Z", true), (b"g", true), (b"G", true), (b"5", true), (b"_", true), (b" ", false), (b"\t", false), (b"\n", false), (b"\x0b", false), (b"\x0c", false), (b"\r", false), (b"\x00", false), (b"\x7f", false), (b"!", true), (b"~", true), (b"\x80", false), (b"\xff", false), (b"\x1b", false), (b"", false)]),
        (b"[[:lower:]]", false, &[(b"a", true), (b"Z", false), (b"g", true), (b"G", false), (b"5", false), (b"_", false), (b" ", false), (b"\t", false), (b"\n", false), (b"\x0b", false), (b"\x0c", false), (b"\r", false), (b"\x00", false), (b"\x7f", false), (b"!", false), (b"~", false), (b"\x80", false), (b"\xff", false), (b"\x1b", false), (b"", false)]),
        (b"[[:print:]]", false, &[(b"a", true), (b"Z", true), (b"g", true), (b"G", true), (b"5", true), (b"_", true), (b" ", true), (b"\t", false), (b"\n", false), (b"\x0b", false), (b"\x0c", false), (b"\r", false), (b"\x00", false), (b"\x7f", false), (b"!", true), (b"~", true), (b"\x80", false), (b"\xff", false), (b"\x1b", false), (b"", false)]),
        (b"[[:punct:]]", false, &[(b"a", false), (b"Z", false), (b"g", false), (b"G", false), (b"5", false), (b"_", true), (b" ", false), (b"\t", false), (b"\n", false), (b"\x0b", false), (b"\x0c", false), (b"\r", false), (b"\x00", false), (b"\x7f", false), (b"!", true), (b"~", true), (b"\x80", false), (b"\xff", false), (b"\x1b", false), (b"", false)]),
        (b"[[:space:]]", false, &[(b"a", false), (b"Z", false), (b"g", false), (b"G", false), (b"5", false), (b"_", false), (b" ", true), (b"\t", true), (b"\n", true), (b"\x0b", true), (b"\x0c", true), (b"\r", true), (b"\x00", false), (b"\x7f", false), (b"!", false), (b"~", false), (b"\x80", false), (b"\xff", false), (b"\x1b", false), (b"", false)]),
        (b"[[:upper:]]", false, &[(b"a", false), (b"Z", true), (b"g", false), (b"G", true), (b"5", false), (b"_", false), (b" ", false), (b"\t", false), (b"\n", false), (b"\x0b", false), (b"\x0c", false), (b"\r", false), (b"\x00", false), (b"\x7f", false), (b"!", false), (b"~", false), (b"\x80", false), (b"\xff", false), (b"\x1b", false), (b"", false)]),
        (b"[[:xdigit:]]", false, &[(b"a", true), (b"Z", false), (b"g", false), (b"G", false), (b"5", true), (b"_", false), (b" ", false), (b"\t", false), (b"\n", false), (b"\x0b", false), (b"\x0c", false), (b"\r", false), (b"\x00", false), (b"\x7f", false), (b"!", false), (b"~", false), (b"\x80", false), (b"\xff", false), (b"\x1b", false), (b"", false)]),
        (b"[^[:space:][:alnum:]]", false, &[(b"a", false), (b"Z", false), (b"g", false), (b"G", false), (b"5", false), (b"_", true), (b" ", false), (b"\t", false), (b"\n", false), (b"\x0b", false), (b"\x0c", false), (b"\r", false), (b"\x00", true), (b"\x7f", true), (b"!", true), (b"~", true), (b"\x80", true), (b"\xff", true), (b"\x1b", true), (b"", false)]),
        (b"\\w", false, &[(b"", false), (b"a", true), (b"A", true), (b"b", true), (b"ab", true), (b"aB", true), (b"abc", true), (b"xb", true), (b"b", true), (b"aa", true), (b"aaa", true), (b"a\nb", true), (b"a\x00c", true), (b"(a)b", true), (b"a)", true), (b"a*", true), (b"\\", false), (b"d", true), (b"7", true), (b"_", true), (b" ", false), (b"a b", true), (b"\xff", false), (b"\x00", false), (b"-", false), (b"]", false), (b"[", false), (b"xac", true), (b"yxac", true), (b"yxAc", true), (b"yd", true), (b"ac", true), (b"\t", false), (b"\n", false), (b"\r", false), (b"\x0c", false), (b"\x1b", false), (b"\x07", false), (b"z", true), (b"y", true), (b"h", true), (b"Z", true), (b"G", true), (b"R", true), (b"N", true), (b"E", true), (b"u", true), (b"c", true), (b".", false), (b"*", false), (b"(", false), (b")", false), (b"{", false), (b"$", false), (b"^", false), (b"+", false), (b"?", false), (b"|", false), (b"a 7", true), (b"7a", true), (b"ab cd", true)]),
        (b"\\W", false, &[(b"", false), (b"a", false), (b"A", false), (b"b", false), (b"ab", false), (b"aB", false), (b"abc", false), (b"xb", false), (b"b", false), (b"aa", false), (b"aaa", false), (b"a\nb", true), (b"a\x00c", true), (b"(a)b", true), (b"a)", true), (b"a*", true), (b"\\", true), (b"d", false), (b"7", false), (b"_", false), (b" ", true), (b"a b", true), (b"\xff", true), (b"\x00", true), (b"-", true), (b"]", true), (b"[", true), (b"xac", false), (b"yxac", false), (b"yxAc", false), (b"yd", false), (b"ac", false), (b"\t", true), (b"\n", true), (b"\r", true), (b"\x0c", true), (b"\x1b", true), (b"\x07", true), (b"z", false), (b"y", false), (b"h", false), (b"Z", false), (b"G", false), (b"R", false), (b"N", false), (b"E", false), (b"u", false), (b"c", false), (b".", true), (b"*", true), (b"(", true), (b")", true), (b"{", true), (b"$", true), (b"^", true), (b"+", true), (b"?", true), (b"|", true), (b"a 7", true), (b"7a", false), (b"ab cd", true)]),
        (b"\\s", false, &[(b"", false), (b"a", false), (b"A", false), (b"b", false), (b"ab", false), (b"aB", false), (b"abc", false), (b"xb", false), (b"b", false), (b"aa", false), (b"aaa", false), (b"a\nb", true), (b"a\x00c", false), (b"(a)b", false), (b"a)", false), (b"a*", false), (b"\\", false), (b"d", false), (b"7", false), (b"_", false), (b" ", true), (b"a b", true), (b"\xff", false), (b"\x00", false), (b"-", false), (b"]", false), (b"[", false), (b"xac", false), (b"yxac", false), (b"yxAc", false), (b"yd", false), (b"ac", false), (b"\t", true), (b"\n", true), (b"\r", true), (b"\x0c", true), (b"\x1b", false), (b"\x07", false), (b"z", false), (b"y", false), (b"h", false), (b"Z", false), (b"G", false), (b"R", false), (b"N", false), (b"E", false), (b"u", false), (b"c", false), (b".", false), (b"*", false), (b"(", false), (b")", false), (b"{", false), (b"$", false), (b"^", false), (b"+", false), (b"?", false), (b"|", false), (b"a 7", true), (b"7a", false), (b"ab cd", true)]),
        (b"\\S", false, &[(b"", false), (b"a", true), (b"A", true), (b"b", true), (b"ab", true), (b"aB", true), (b"abc", true), (b"xb", true), (b"b", true), (b"aa", true), (b"aaa", true), (b"a\nb", true), (b"a\x00c", true), (b"(a)b", true), (b"a)", true), (b"a*", true), (b"\\", true), (b"d", true), (b"7", true), (b"_", true), (b" ", false), (b"a b", true), (b"\xff", true), (b"\x00", true), (b"-", true), (b"]", true), (b"[", true), (b"xac", true), (b"yxac", true), (b"yxAc", true), (b"yd", true), (b"ac", true), (b"\t", false), (b"\n", false), (b"\r", false), (b"\x0c", false), (b"\x1b", true), (b"\x07", true), (b"z", true), (b"y", true), (b"h", true), (b"Z", true), (b"G", true), (b"R", true), (b"N", true), (b"E", true), (b"u", true), (b"c", true), (b".", true), (b"*", true), (b"(", true), (b")", true), (b"{", true), (b"$", true), (b"^", true), (b"+", true), (b"?", true), (b"|", true), (b"a 7", true), (b"7a", true), (b"ab cd", true)]),
        (b"\\d", false, &[(b"", false), (b"a", false), (b"A", false), (b"b", false), (b"ab", false), (b"aB", false), (b"abc", false), (b"xb", false), (b"b", false), (b"aa", false), (b"aaa", false), (b"a\nb", false), (b"a\x00c", false), (b"(a)b", false), (b"a)", false), (b"a*", false), (b"\\", false), (b"d", false), (b"7", true), (b"_", false), (b" ", false), (b"a b", false), (b"\xff", false), (b"\x00", false), (b"-", false), (b"]", false), (b"[", false), (b"xac", false), (b"yxac", false), (b"yxAc", false), (b"yd", false), (b"ac", false), (b"\t", false), (b"\n", false), (b"\r", false), (b"\x0c", false), (b"\x1b", false), (b"\x07", false), (b"z", false), (b"y", false), (b"h", false), (b"Z", false), (b"G", false), (b"R", false), (b"N", false), (b"E", false), (b"u", false), (b"c", false), (b".", false), (b"*", false), (b"(", false), (b")", false), (b"{", false), (b"$", false), (b"^", false), (b"+", false), (b"?", false), (b"|", false), (b"a 7", true), (b"7a", true), (b"ab cd", false)]),
        (b"\\D", false, &[(b"", false), (b"a", true), (b"A", true), (b"b", true), (b"ab", true), (b"aB", true), (b"abc", true), (b"xb", true), (b"b", true), (b"aa", true), (b"aaa", true), (b"a\nb", true), (b"a\x00c", true), (b"(a)b", true), (b"a)", true), (b"a*", true), (b"\\", true), (b"d", true), (b"7", false), (b"_", true), (b" ", true), (b"a b", true), (b"\xff", true), (b"\x00", true), (b"-", true), (b"]", true), (b"[", true), (b"xac", true), (b"yxac", true), (b"yxAc", true), (b"yd", true), (b"ac", true), (b"\t", true), (b"\n", true), (b"\r", true), (b"\x0c", true), (b"\x1b", true), (b"\x07", true), (b"z", true), (b"y", true), (b"h", true), (b"Z", true), (b"G", true), (b"R", true), (b"N", true), (b"E", true), (b"u", true), (b"c", true), (b".", true), (b"*", true), (b"(", true), (b")", true), (b"{", true), (b"$", true), (b"^", true), (b"+", true), (b"?", true), (b"|", true), (b"a 7", true), (b"7a", true), (b"ab cd", true)]),
        (b"\\t", false, &[(b"", false), (b"a", false), (b"A", false), (b"b", false), (b"ab", false), (b"aB", false), (b"abc", false), (b"xb", false), (b"b", false), (b"aa", false), (b"aaa", false), (b"a\nb", false), (b"a\x00c", false), (b"(a)b", false), (b"a)", false), (b"a*", false), (b"\\", false), (b"d", false), (b"7", false), (b"_", false), (b" ", false), (b"a b", false), (b"\xff", false), (b"\x00", false), (b"-", false), (b"]", false), (b"[", false), (b"xac", false), (b"yxac", false), (b"yxAc", false), (b"yd", false), (b"ac", false), (b"\t", true), (b"\n", false), (b"\r", false), (b"\x0c", false), (b"\x1b", false), (b"\x07", false), (b"z", false), (b"y", false), (b"h", false), (b"Z", false), (b"G", false), (b"R", false), (b"N", false), (b"E", false), (b"u", false), (b"c", false), (b".", false), (b"*", false), (b"(", false), (b")", false), (b"{", false), (b"$", false), (b"^", false), (b"+", false), (b"?", false), (b"|", false), (b"a 7", false), (b"7a", false), (b"ab cd", false)]),
        (b"\\n", false, &[(b"", false), (b"a", false), (b"A", false), (b"b", false), (b"ab", false), (b"aB", false), (b"abc", false), (b"xb", false), (b"b", false), (b"aa", false), (b"aaa", false), (b"a\nb", true), (b"a\x00c", false), (b"(a)b", false), (b"a)", false), (b"a*", false), (b"\\", false), (b"d", false), (b"7", false), (b"_", false), (b" ", false), (b"a b", false), (b"\xff", false), (b"\x00", false), (b"-", false), (b"]", false), (b"[", false), (b"xac", false), (b"yxac", false), (b"yxAc", false), (b"yd", false), (b"ac", false), (b"\t", false), (b"\n", true), (b"\r", false), (b"\x0c", false), (b"\x1b", false), (b"\x07", false), (b"z", false), (b"y", false), (b"h", false), (b"Z", false), (b"G", false), (b"R", false), (b"N", false), (b"E", false), (b"u", false), (b"c", false), (b".", false), (b"*", false), (b"(", false), (b")", false), (b"{", false), (b"$", false), (b"^", false), (b"+", false), (b"?", false), (b"|", false), (b"a 7", false), (b"7a", false), (b"ab cd", false)]),
        (b"\\r", false, &[(b"", false), (b"a", false), (b"A", false), (b"b", false), (b"ab", false), (b"aB", false), (b"abc", false), (b"xb", false), (b"b", false), (b"aa", false), (b"aaa", false), (b"a\nb", false), (b"a\x00c", false), (b"(a)b", false), (b"a)", false), (b"a*", false), (b"\\", false), (b"d", false), (b"7", false), (b"_", false), (b" ", false), (b"a b", false), (b"\xff", false), (b"\x00", false), (b"-", false), (b"]", false), (b"[", false), (b"xac", false), (b"yxac", false), (b"yxAc", false), (b"yd", false), (b"ac", false), (b"\t", false), (b"\n", false), (b"\r", true), (b"\x0c", false), (b"\x1b", false), (b"\x07", false), (b"z", false), (b"y", false), (b"h", false), (b"Z", false), (b"G", false), (b"R", false), (b"N", false), (b"E", false), (b"u", false), (b"c", false), (b".", false), (b"*", false), (b"(", false), (b")", false), (b"{", false), (b"$", false), (b"^", false), (b"+", false), (b"?", false), (b"|", false), (b"a 7", false), (b"7a", false), (b"ab cd", false)]),
        (b"\\f", false, &[(b"", false), (b"a", false), (b"A", false), (b"b", false), (b"ab", false), (b"aB", false), (b"abc", false), (b"xb", false), (b"b", false), (b"aa", false), (b"aaa", false), (b"a\nb", false), (b"a\x00c", false), (b"(a)b", false), (b"a)", false), (b"a*", false), (b"\\", false), (b"d", false), (b"7", false), (b"_", false), (b" ", false), (b"a b", false), (b"\xff", false), (b"\x00", false), (b"-", false), (b"]", false), (b"[", false), (b"xac", false), (b"yxac", false), (b"yxAc", false), (b"yd", false), (b"ac", false), (b"\t", false), (b"\n", false), (b"\r", false), (b"\x0c", true), (b"\x1b", false), (b"\x07", false), (b"z", false), (b"y", false), (b"h", false), (b"Z", false), (b"G", false), (b"R", false), (b"N", false), (b"E", false), (b"u", false), (b"c", false), (b".", false), (b"*", false), (b"(", false), (b")", false), (b"{", false), (b"$", false), (b"^", false), (b"+", false), (b"?", false), (b"|", false), (b"a 7", false), (b"7a", false), (b"ab cd", false)]),
        (b"\\e", false, &[(b"", false), (b"a", false), (b"A", false), (b"b", false), (b"ab", false), (b"aB", false), (b"abc", false), (b"xb", false), (b"b", false), (b"aa", false), (b"aaa", false), (b"a\nb", false), (b"a\x00c", false), (b"(a)b", false), (b"a)", false), (b"a*", false), (b"\\", false), (b"d", false), (b"7", false), (b"_", false), (b" ", false), (b"a b", false), (b"\xff", false), (b"\x00", false), (b"-", false), (b"]", false), (b"[", false), (b"xac", false), (b"yxac", false), (b"yxAc", false), (b"yd", false), (b"ac", false), (b"\t", false), (b"\n", false), (b"\r", false), (b"\x0c", false), (b"\x1b", true), (b"\x07", false), (b"z", false), (b"y", false), (b"h", false), (b"Z", false), (b"G", false), (b"R", false), (b"N", false), (b"E", false), (b"u", false), (b"c", false), (b".", false), (b"*", false), (b"(", false), (b")", false), (b"{", false), (b"$", false), (b"^", false), (b"+", false), (b"?", false), (b"|", false), (b"a 7", false), (b"7a", false), (b"ab cd", false)]),
        (b"\\a", false, &[(b"", false), (b"a", false), (b"A", false), (b"b", false), (b"ab", false), (b"aB", false), (b"abc", false), (b"xb", false), (b"b", false), (b"aa", false), (b"aaa", false), (b"a\nb", false), (b"a\x00c", false), (b"(a)b", false), (b"a)", false), (b"a*", false), (b"\\", false), (b"d", false), (b"7", false), (b"_", false), (b" ", false), (b"a b", false), (b"\xff", false), (b"\x00", false), (b"-", false), (b"]", false), (b"[", false), (b"xac", false), (b"yxac", false), (b"yxAc", false), (b"yd", false), (b"ac", false), (b"\t", false), (b"\n", false), (b"\r", false), (b"\x0c", false), (b"\x1b", false), (b"\x07", true), (b"z", false), (b"y", false), (b"h", false), (b"Z", false), (b"G", false), (b"R", false), (b"N", false), (b"E", false), (b"u", false), (b"c", false), (b".", false), (b"*", false), (b"(", false), (b")", false), (b"{", false), (b"$", false), (b"^", false), (b"+", false), (b"?", false), (b"|", false), (b"a 7", false), (b"7a", false), (b"ab cd", false)]),
        (b"\\z", false, &[(b"", false), (b"a", false), (b"A", false), (b"b", false), (b"ab", false), (b"aB", false), (b"abc", false), (b"xb", false), (b"b", false), (b"aa", false), (b"aaa", false), (b"a\nb", false), (b"a\x00c", false), (b"(a)b", false), (b"a)", false), (b"a*", false), (b"\\", false), (b"d", false), (b"7", false), (b"_", false), (b" ", false), (b"a b", false), (b"\xff", false), (b"\x00", false), (b"-", false), (b"]", false), (b"[", false), (b"xac", false), (b"yxac", false), (b"yxAc", false), (b"yd", false), (b"ac", false), (b"\t", false), (b"\n", false), (b"\r", false), (b"\x0c", false), (b"\x1b", false), (b"\x07", false), (b"z", true), (b"y", false), (b"h", false), (b"Z", false), (b"G", false), (b"R", false), (b"N", false), (b"E", false), (b"u", false), (b"c", false), (b".", false), (b"*", false), (b"(", false), (b")", false), (b"{", false), (b"$", false), (b"^", false), (b"+", false), (b"?", false), (b"|", false), (b"a 7", false), (b"7a", false), (b"ab cd", false)]),
        (b"\\y", false, &[(b"", false), (b"a", false), (b"A", false), (b"b", false), (b"ab", false), (b"aB", false), (b"abc", false), (b"xb", false), (b"b", false), (b"aa", false), (b"aaa", false), (b"a\nb", false), (b"a\x00c", false), (b"(a)b", false), (b"a)", false), (b"a*", false), (b"\\", false), (b"d", false), (b"7", false), (b"_", false), (b" ", false), (b"a b", false), (b"\xff", false), (b"\x00", false), (b"-", false), (b"]", false), (b"[", false), (b"xac", false), (b"yxac", true), (b"yxAc", true), (b"yd", true), (b"ac", false), (b"\t", false), (b"\n", false), (b"\r", false), (b"\x0c", false), (b"\x1b", false), (b"\x07", false), (b"z", false), (b"y", true), (b"h", false), (b"Z", false), (b"G", false), (b"R", false), (b"N", false), (b"E", false), (b"u", false), (b"c", false), (b".", false), (b"*", false), (b"(", false), (b")", false), (b"{", false), (b"$", false), (b"^", false), (b"+", false), (b"?", false), (b"|", false), (b"a 7", false), (b"7a", false), (b"ab cd", false)]),
        (b"\\h", false, &[(b"", false), (b"a", false), (b"A", false), (b"b", false), (b"ab", false), (b"aB", false), (b"abc", false), (b"xb", false), (b"b", false), (b"aa", false), (b"aaa", false), (b"a\nb", false), (b"a\x00c", false), (b"(a)b", false), (b"a)", false), (b"a*", false), (b"\\", false), (b"d", false), (b"7", false), (b"_", false), (b" ", false), (b"a b", false), (b"\xff", false), (b"\x00", false), (b"-", false), (b"]", false), (b"[", false), (b"xac", false), (b"yxac", false), (b"yxAc", false), (b"yd", false), (b"ac", false), (b"\t", false), (b"\n", false), (b"\r", false), (b"\x0c", false), (b"\x1b", false), (b"\x07", false), (b"z", false), (b"y", false), (b"h", true), (b"Z", false), (b"G", false), (b"R", false), (b"N", false), (b"E", false), (b"u", false), (b"c", false), (b".", false), (b"*", false), (b"(", false), (b")", false), (b"{", false), (b"$", false), (b"^", false), (b"+", false), (b"?", false), (b"|", false), (b"a 7", false), (b"7a", false), (b"ab cd", false)]),
        (b"\\A", false, &[(b"", false), (b"a", false), (b"A", true), (b"b", false), (b"ab", false), (b"aB", false), (b"abc", false), (b"xb", false), (b"b", false), (b"aa", false), (b"aaa", false), (b"a\nb", false), (b"a\x00c", false), (b"(a)b", false), (b"a)", false), (b"a*", false), (b"\\", false), (b"d", false), (b"7", false), (b"_", false), (b" ", false), (b"a b", false), (b"\xff", false), (b"\x00", false), (b"-", false), (b"]", false), (b"[", false), (b"xac", false), (b"yxac", false), (b"yxAc", true), (b"yd", false), (b"ac", false), (b"\t", false), (b"\n", false), (b"\r", false), (b"\x0c", false), (b"\x1b", false), (b"\x07", false), (b"z", false), (b"y", false), (b"h", false), (b"Z", false), (b"G", false), (b"R", false), (b"N", false), (b"E", false), (b"u", false), (b"c", false), (b".", false), (b"*", false), (b"(", false), (b")", false), (b"{", false), (b"$", false), (b"^", false), (b"+", false), (b"?", false), (b"|", false), (b"a 7", false), (b"7a", false), (b"ab cd", false)]),
        (b"\\Z", false, &[(b"", false), (b"a", false), (b"A", false), (b"b", false), (b"ab", false), (b"aB", false), (b"abc", false), (b"xb", false), (b"b", false), (b"aa", false), (b"aaa", false), (b"a\nb", false), (b"a\x00c", false), (b"(a)b", false), (b"a)", false), (b"a*", false), (b"\\", false), (b"d", false), (b"7", false), (b"_", false), (b" ", false), (b"a b", false), (b"\xff", false), (b"\x00", false), (b"-", false), (b"]", false), (b"[", false), (b"xac", false), (b"yxac", false), (b"yxAc", false), (b"yd", false), (b"ac", false), (b"\t", false), (b"\n", false), (b"\r", false), (b"\x0c", false), (b"\x1b", false), (b"\x07", false), (b"z", false), (b"y", false), (b"h", false), (b"Z", true), (b"G", false), (b"R", false), (b"N", false), (b"E", false), (b"u", false), (b"c", false), (b".", false), (b"*", false), (b"(", false), (b")", false), (b"{", false), (b"$", false), (b"^", false), (b"+", false), (b"?", false), (b"|", false), (b"a 7", false), (b"7a", false), (b"ab cd", false)]),
        (b"\\G", false, &[(b"", false), (b"a", false), (b"A", false), (b"b", false), (b"ab", false), (b"aB", false), (b"abc", false), (b"xb", false), (b"b", false), (b"aa", false), (b"aaa", false), (b"a\nb", false), (b"a\x00c", false), (b"(a)b", false), (b"a)", false), (b"a*", false), (b"\\", false), (b"d", false), (b"7", false), (b"_", false), (b" ", false), (b"a b", false), (b"\xff", false), (b"\x00", false), (b"-", false), (b"]", false), (b"[", false), (b"xac", false), (b"yxac", false), (b"yxAc", false), (b"yd", false), (b"ac", false), (b"\t", false), (b"\n", false), (b"\r", false), (b"\x0c", false), (b"\x1b", false), (b"\x07", false), (b"z", false), (b"y", false), (b"h", false), (b"Z", false), (b"G", true), (b"R", false), (b"N", false), (b"E", false), (b"u", false), (b"c", false), (b".", false), (b"*", false), (b"(", false), (b")", false), (b"{", false), (b"$", false), (b"^", false), (b"+", false), (b"?", false), (b"|", false), (b"a 7", false), (b"7a", false), (b"ab cd", false)]),
        (b"\\R", false, &[(b"", false), (b"a", false), (b"A", false), (b"b", false), (b"ab", false), (b"aB", false), (b"abc", false), (b"xb", false), (b"b", false), (b"aa", false), (b"aaa", false), (b"a\nb", false), (b"a\x00c", false), (b"(a)b", false), (b"a)", false), (b"a*", false), (b"\\", false), (b"d", false), (b"7", false), (b"_", false), (b" ", false), (b"a b", false), (b"\xff", false), (b"\x00", false), (b"-", false), (b"]", false), (b"[", false), (b"xac", false), (b"yxac", false), (b"yxAc", false), (b"yd", false), (b"ac", false), (b"\t", false), (b"\n", false), (b"\r", false), (b"\x0c", false), (b"\x1b", false), (b"\x07", false), (b"z", false), (b"y", false), (b"h", false), (b"Z", false), (b"G", false), (b"R", true), (b"N", false), (b"E", false), (b"u", false), (b"c", false), (b".", false), (b"*", false), (b"(", false), (b")", false), (b"{", false), (b"$", false), (b"^", false), (b"+", false), (b"?", false), (b"|", false), (b"a 7", false), (b"7a", false), (b"ab cd", false)]),
        (b"\\N", false, &[(b"", false), (b"a", false), (b"A", false), (b"b", false), (b"ab", false), (b"aB", false), (b"abc", false), (b"xb", false), (b"b", false), (b"aa", false), (b"aaa", false), (b"a\nb", false), (b"a\x00c", false), (b"(a)b", false), (b"a)", false), (b"a*", false), (b"\\", false), (b"d", false), (b"7", false), (b"_", false), (b" ", false), (b"a b", false), (b"\xff", false), (b"\x00", false), (b"-", false), (b"]", false), (b"[", false), (b"xac", false), (b"yxac", false), (b"yxAc", false), (b"yd", false), (b"ac", false), (b"\t", false), (b"\n", false), (b"\r", false), (b"\x0c", false), (b"\x1b", false), (b"\x07", false), (b"z", false), (b"y", false), (b"h", false), (b"Z", false), (b"G", false), (b"R", false), (b"N", true), (b"E", false), (b"u", false), (b"c", false), (b".", false), (b"*", false), (b"(", false), (b")", false), (b"{", false), (b"$", false), (b"^", false), (b"+", false), (b"?", false), (b"|", false), (b"a 7", false), (b"7a", false), (b"ab cd", false)]),
        (b"\\E", false, &[(b"", false), (b"a", false), (b"A", false), (b"b", false), (b"ab", false), (b"aB", false), (b"abc", false), (b"xb", false), (b"b", false), (b"aa", false), (b"aaa", false), (b"a\nb", false), (b"a\x00c", false), (b"(a)b", false), (b"a)", false), (b"a*", false), (b"\\", false), (b"d", false), (b"7", false), (b"_", false), (b" ", false), (b"a b", false), (b"\xff", false), (b"\x00", false), (b"-", false), (b"]", false), (b"[", false), (b"xac", false), (b"yxac", false), (b"yxAc", false), (b"yd", false), (b"ac", false), (b"\t", false), (b"\n", false), (b"\r", false), (b"\x0c", false), (b"\x1b", false), (b"\x07", false), (b"z", false), (b"y", false), (b"h", false), (b"Z", false), (b"G", false), (b"R", false), (b"N", false), (b"E", true), (b"u", false), (b"c", false), (b".", false), (b"*", false), (b"(", false), (b")", false), (b"{", false), (b"$", false), (b"^", false), (b"+", false), (b"?", false), (b"|", false), (b"a 7", false), (b"7a", false), (b"ab cd", false)]),
        (b"\\u", false, &[(b"", false), (b"a", false), (b"A", false), (b"b", false), (b"ab", false), (b"aB", false), (b"abc", false), (b"xb", false), (b"b", false), (b"aa", false), (b"aaa", false), (b"a\nb", false), (b"a\x00c", false), (b"(a)b", false), (b"a)", false), (b"a*", false), (b"\\", false), (b"d", false), (b"7", false), (b"_", false), (b" ", false), (b"a b", false), (b"\xff", false), (b"\x00", false), (b"-", false), (b"]", false), (b"[", false), (b"xac", false), (b"yxac", false), (b"yxAc", false), (b"yd", false), (b"ac", false), (b"\t", false), (b"\n", false), (b"\r", false), (b"\x0c", false), (b"\x1b", false), (b"\x07", false), (b"z", false), (b"y", false), (b"h", false), (b"Z", false), (b"G", false), (b"R", false), (b"N", false), (b"E", false), (b"u", true), (b"c", false), (b".", false), (b"*", false), (b"(", false), (b")", false), (b"{", false), (b"$", false), (b"^", false), (b"+", false), (b"?", false), (b"|", false), (b"a 7", false), (b"7a", false), (b"ab cd", false)]),
        (b"\\c", false, &[(b"", false), (b"a", false), (b"A", false), (b"b", false), (b"ab", false), (b"aB", false), (b"abc", true), (b"xb", false), (b"b", false), (b"aa", false), (b"aaa", false), (b"a\nb", false), (b"a\x00c", true), (b"(a)b", false), (b"a)", false), (b"a*", false), (b"\\", false), (b"d", false), (b"7", false), (b"_", false), (b" ", false), (b"a b", false), (b"\xff", false), (b"\x00", false), (b"-", false), (b"]", false), (b"[", false), (b"xac", true), (b"yxac", true), (b"yxAc", true), (b"yd", false), (b"ac", true), (b"\t", false), (b"\n", false), (b"\r", false), (b"\x0c", false), (b"\x1b", false), (b"\x07", false), (b"z", false), (b"y", false), (b"h", false), (b"Z", false), (b"G", false), (b"R", false), (b"N", false), (b"E", false), (b"u", false), (b"c", true), (b".", false), (b"*", false), (b"(", false), (b")", false), (b"{", false), (b"$", false), (b"^", false), (b"+", false), (b"?", false), (b"|", false), (b"a 7", false), (b"7a", false), (b"ab cd", true)]),
        (b"\\-", false, &[(b"", false), (b"a", false), (b"A", false), (b"b", false), (b"ab", false), (b"aB", false), (b"abc", false), (b"xb", false), (b"b", false), (b"aa", false), (b"aaa", false), (b"a\nb", false), (b"a\x00c", false), (b"(a)b", false), (b"a)", false), (b"a*", false), (b"\\", false), (b"d", false), (b"7", false), (b"_", false), (b" ", false), (b"a b", false), (b"\xff", false), (b"\x00", false), (b"-", true), (b"]", false), (b"[", false), (b"xac", false), (b"yxac", false), (b"yxAc", false), (b"yd", false), (b"ac", false), (b"\t", false), (b"\n", false), (b"\r", false), (b"\x0c", false), (b"\x1b", false), (b"\x07", false), (b"z", false), (b"y", false), (b"h", false), (b"Z", false), (b"G", false), (b"R", false), (b"N", false), (b"E", false), (b"u", false), (b"c", false), (b".", false), (b"*", false), (b"(", false), (b")", false), (b"{", false), (b"$", false), (b"^", false), (b"+", false), (b"?", false), (b"|", false), (b"a 7", false), (b"7a", false), (b"ab cd", false)]),
        (b"\\_", false, &[(b"", false), (b"a", false), (b"A", false), (b"b", false), (b"ab", false), (b"aB", false), (b"abc", false), (b"xb", false), (b"b", false), (b"aa", false), (b"aaa", false), (b"a\nb", false), (b"a\x00c", false), (b"(a)b", false), (b"a)", false), (b"a*", false), (b"\\", false), (b"d", false), (b"7", false), (b"_", true), (b" ", false), (b"a b", false), (b"\xff", false), (b"\x00", false), (b"-", false), (b"]", false), (b"[", false), (b"xac", false), (b"yxac", false), (b"yxAc", false), (b"yd", false), (b"ac", false), (b"\t", false), (b"\n", false), (b"\r", false), (b"\x0c", false), (b"\x1b", false), (b"\x07", false), (b"z", false), (b"y", false), (b"h", false), (b"Z", false), (b"G", false), (b"R", false), (b"N", false), (b"E", false), (b"u", false), (b"c", false), (b".", false), (b"*", false), (b"(", false), (b")", false), (b"{", false), (b"$", false), (b"^", false), (b"+", false), (b"?", false), (b"|", false), (b"a 7", false), (b"7a", false), (b"ab cd", false)]),
        (b"\\.", false, &[(b"", false), (b"a", false), (b"A", false), (b"b", false), (b"ab", false), (b"aB", false), (b"abc", false), (b"xb", false), (b"b", false), (b"aa", false), (b"aaa", false), (b"a\nb", false), (b"a\x00c", false), (b"(a)b", false), (b"a)", false), (b"a*", false), (b"\\", false), (b"d", false), (b"7", false), (b"_", false), (b" ", false), (b"a b", false), (b"\xff", false), (b"\x00", false), (b"-", false), (b"]", false), (b"[", false), (b"xac", false), (b"yxac", false), (b"yxAc", false), (b"yd", false), (b"ac", false), (b"\t", false), (b"\n", false), (b"\r", false), (b"\x0c", false), (b"\x1b", false), (b"\x07", false), (b"z", false), (b"y", false), (b"h", false), (b"Z", false), (b"G", false), (b"R", false), (b"N", false), (b"E", false), (b"u", false), (b"c", false), (b".", true), (b"*", false), (b"(", false), (b")", false), (b"{", false), (b"$", false), (b"^", false), (b"+", false), (b"?", false), (b"|", false), (b"a 7", false), (b"7a", false), (b"ab cd", false)]),
        (b"\\*", false, &[(b"", false), (b"a", false), (b"A", false), (b"b", false), (b"ab", false), (b"aB", false), (b"abc", false), (b"xb", false), (b"b", false), (b"aa", false), (b"aaa", false), (b"a\nb", false), (b"a\x00c", false), (b"(a)b", false), (b"a)", false), (b"a*", true), (b"\\", false), (b"d", false), (b"7", false), (b"_", false), (b" ", false), (b"a b", false), (b"\xff", false), (b"\x00", false), (b"-", false), (b"]", false), (b"[", false), (b"xac", false), (b"yxac", false), (b"yxAc", false), (b"yd", false), (b"ac", false), (b"\t", false), (b"\n", false), (b"\r", false), (b"\x0c", false), (b"\x1b", false), (b"\x07", false), (b"z", false), (b"y", false), (b"h", false), (b"Z", false), (b"G", false), (b"R", false), (b"N", false), (b"E", false), (b"u", false), (b"c", false), (b".", false), (b"*", true), (b"(", false), (b")", false), (b"{", false), (b"$", false), (b"^", false), (b"+", false), (b"?", false), (b"|", false), (b"a 7", false), (b"7a", false), (b"ab cd", false)]),
        (b"\\(", false, &[(b"", false), (b"a", false), (b"A", false), (b"b", false), (b"ab", false), (b"aB", false), (b"abc", false), (b"xb", false), (b"b", false), (b"aa", false), (b"aaa", false), (b"a\nb", false), (b"a\x00c", false), (b"(a)b", true), (b"a)", false), (b"a*", false), (b"\\", false), (b"d", false), (b"7", false), (b"_", false), (b" ", false), (b"a b", false), (b"\xff", false), (b"\x00", false), (b"-", false), (b"]", false), (b"[", false), (b"xac", false), (b"yxac", false), (b"yxAc", false), (b"yd", false), (b"ac", false), (b"\t", false), (b"\n", false), (b"\r", false), (b"\x0c", false), (b"\x1b", false), (b"\x07", false), (b"z", false), (b"y", false), (b"h", false), (b"Z", false), (b"G", false), (b"R", false), (b"N", false), (b"E", false), (b"u", false), (b"c", false), (b".", false), (b"*", false), (b"(", true), (b")", false), (b"{", false), (b"$", false), (b"^", false), (b"+", false), (b"?", false), (b"|", false), (b"a 7", false), (b"7a", false), (b"ab cd", false)]),
        (b"\\)", false, &[(b"", false), (b"a", false), (b"A", false), (b"b", false), (b"ab", false), (b"aB", false), (b"abc", false), (b"xb", false), (b"b", false), (b"aa", false), (b"aaa", false), (b"a\nb", false), (b"a\x00c", false), (b"(a)b", true), (b"a)", true), (b"a*", false), (b"\\", false), (b"d", false), (b"7", false), (b"_", false), (b" ", false), (b"a b", false), (b"\xff", false), (b"\x00", false), (b"-", false), (b"]", false), (b"[", false), (b"xac", false), (b"yxac", false), (b"yxAc", false), (b"yd", false), (b"ac", false), (b"\t", false), (b"\n", false), (b"\r", false), (b"\x0c", false), (b"\x1b", false), (b"\x07", false), (b"z", false), (b"y", false), (b"h", false), (b"Z", false), (b"G", false), (b"R", false), (b"N", false), (b"E", false), (b"u", false), (b"c", false), (b".", false), (b"*", false), (b"(", false), (b")", true), (b"{", false), (b"$", false), (b"^", false), (b"+", false), (b"?", false), (b"|", false), (b"a 7", false), (b"7a", false), (b"ab cd", false)]),
        (b"\\[", false, &[(b"", false), (b"a", false), (b"A", false), (b"b", false), (b"ab", false), (b"aB", false), (b"abc", false), (b"xb", false), (b"b", false), (b"aa", false), (b"aaa", false), (b"a\nb", false), (b"a\x00c", false), (b"(a)b", false), (b"a)", false), (b"a*", false), (b"\\", false), (b"d", false), (b"7", false), (b"_", false), (b" ", false), (b"a b", false), (b"\xff", false), (b"\x00", false), (b"-", false), (b"]", false), (b"[", true), (b"xac", false), (b"yxac", false), (b"yxAc", false), (b"yd", false), (b"ac", false), (b"\t", false), (b"\n", false), (b"\r", false), (b"\x0c", false), (b"\x1b", false), (b"\x07", false), (b"z", false), (b"y", false), (b"h", false), (b"Z", false), (b"G", false), (b"R", false), (b"N", false), (b"E", false), (b"u", false), (b"c", false), (b".", false), (b"*", false), (b"(", false), (b")", false), (b"{", false), (b"$", false), (b"^", false), (b"+", false), (b"?", false), (b"|", false), (b"a 7", false), (b"7a", false), (b"ab cd", false)]),
        (b"\\\\", false, &[(b"", false), (b"a", false), (b"A", false), (b"b", false), (b"ab", false), (b"aB", false), (b"abc", false), (b"xb", false), (b"b", false), (b"aa", false), (b"aaa", false), (b"a\nb", false), (b"a\x00c", false), (b"(a)b", false), (b"a)", false), (b"a*", false), (b"\\", true), (b"d", false), (b"7", false), (b"_", false), (b" ", false), (b"a b", false), (b"\xff", false), (b"\x00", false), (b"-", false), (b"]", false), (b"[", false), (b"xac", false), (b"yxac", false), (b"yxAc", false), (b"yd", false), (b"ac", false), (b"\t", false), (b"\n", false), (b"\r", false), (b"\x0c", false), (b"\x1b", false), (b"\x07", false), (b"z", false), (b"y", false), (b"h", false), (b"Z", false), (b"G", false), (b"R", false), (b"N", false), (b"E", false), (b"u", false), (b"c", false), (b".", false), (b"*", false), (b"(", false), (b")", false), (b"{", false), (b"$", false), (b"^", false), (b"+", false), (b"?", false), (b"|", false), (b"a 7", false), (b"7a", false), (b"ab cd", false)]),
        (b"\\|", false, &[(b"", false), (b"a", false), (b"A", false), (b"b", false), (b"ab", false), (b"aB", false), (b"abc", false), (b"xb", false), (b"b", false), (b"aa", false), (b"aaa", false), (b"a\nb", false), (b"a\x00c", false), (b"(a)b", false), (b"a)", false), (b"a*", false), (b"\\", false), (b"d", false), (b"7", false), (b"_", false), (b" ", false), (b"a b", false), (b"\xff", false), (b"\x00", false), (b"-", false), (b"]", false), (b"[", false), (b"xac", false), (b"yxac", false), (b"yxAc", false), (b"yd", false), (b"ac", false), (b"\t", false), (b"\n", false), (b"\r", false), (b"\x0c", false), (b"\x1b", false), (b"\x07", false), (b"z", false), (b"y", false), (b"h", false), (b"Z", false), (b"G", false), (b"R", false), (b"N", false), (b"E", false), (b"u", false), (b"c", false), (b".", false), (b"*", false), (b"(", false), (b")", false), (b"{", false), (b"$", false), (b"^", false), (b"+", false), (b"?", false), (b"|", true), (b"a 7", false), (b"7a", false), (b"ab cd", false)]),
        (b"\\{", false, &[(b"", false), (b"a", false), (b"A", false), (b"b", false), (b"ab", false), (b"aB", false), (b"abc", false), (b"xb", false), (b"b", false), (b"aa", false), (b"aaa", false), (b"a\nb", false), (b"a\x00c", false), (b"(a)b", false), (b"a)", false), (b"a*", false), (b"\\", false), (b"d", false), (b"7", false), (b"_", false), (b" ", false), (b"a b", false), (b"\xff", false), (b"\x00", false), (b"-", false), (b"]", false), (b"[", false), (b"xac", false), (b"yxac", false), (b"yxAc", false), (b"yd", false), (b"ac", false), (b"\t", false), (b"\n", false), (b"\r", false), (b"\x0c", false), (b"\x1b", false), (b"\x07", false), (b"z", false), (b"y", false), (b"h", false), (b"Z", false), (b"G", false), (b"R", false), (b"N", false), (b"E", false), (b"u", false), (b"c", false), (b".", false), (b"*", false), (b"(", false), (b")", false), (b"{", true), (b"$", false), (b"^", false), (b"+", false), (b"?", false), (b"|", false), (b"a 7", false), (b"7a", false), (b"ab cd", false)]),
        (b"\\$", false, &[(b"", false), (b"a", false), (b"A", false), (b"b", false), (b"ab", false), (b"aB", false), (b"abc", false), (b"xb", false), (b"b", false), (b"aa", false), (b"aaa", false), (b"a\nb", false), (b"a\x00c", false), (b"(a)b", false), (b"a)", false), (b"a*", false), (b"\\", false), (b"d", false), (b"7", false), (b"_", false), (b" ", false), (b"a b", false), (b"\xff", false), (b"\x00", false), (b"-", false), (b"]", false), (b"[", false), (b"xac", false), (b"yxac", false), (b"yxAc", false), (b"yd", false), (b"ac", false), (b"\t", false), (b"\n", false), (b"\r", false), (b"\x0c", false), (b"\x1b", false), (b"\x07", false), (b"z", false), (b"y", false), (b"h", false), (b"Z", false), (b"G", false), (b"R", false), (b"N", false), (b"E", false), (b"u", false), (b"c", false), (b".", false), (b"*", false), (b"(", false), (b")", false), (b"{", false), (b"$", true), (b"^", false), (b"+", false), (b"?", false), (b"|", false), (b"a 7", false), (b"7a", false), (b"ab cd", false)]),
        (b"\\^", false, &[(b"", false), (b"a", false), (b"A", false), (b"b", false), (b"ab", false), (b"aB", false), (b"abc", false), (b"xb", false), (b"b", false), (b"aa", false), (b"aaa", false), (b"a\nb", false), (b"a\x00c", false), (b"(a)b", false), (b"a)", false), (b"a*", false), (b"\\", false), (b"d", false), (b"7", false), (b"_", false), (b" ", false), (b"a b", false), (b"\xff", false), (b"\x00", false), (b"-", false), (b"]", false), (b"[", false), (b"xac", false), (b"yxac", false), (b"yxAc", false), (b"yd", false), (b"ac", false), (b"\t", false), (b"\n", false), (b"\r", false), (b"\x0c", false), (b"\x1b", false), (b"\x07", false), (b"z", false), (b"y", false), (b"h", false), (b"Z", false), (b"G", false), (b"R", false), (b"N", false), (b"E", false), (b"u", false), (b"c", false), (b".", false), (b"*", false), (b"(", false), (b")", false), (b"{", false), (b"$", false), (b"^", true), (b"+", false), (b"?", false), (b"|", false), (b"a 7", false), (b"7a", false), (b"ab cd", false)]),
        (b"\\+", false, &[(b"", false), (b"a", false), (b"A", false), (b"b", false), (b"ab", false), (b"aB", false), (b"abc", false), (b"xb", false), (b"b", false), (b"aa", false), (b"aaa", false), (b"a\nb", false), (b"a\x00c", false), (b"(a)b", false), (b"a)", false), (b"a*", false), (b"\\", false), (b"d", false), (b"7", false), (b"_", false), (b" ", false), (b"a b", false), (b"\xff", false), (b"\x00", false), (b"-", false), (b"]", false), (b"[", false), (b"xac", false), (b"yxac", false), (b"yxAc", false), (b"yd", false), (b"ac", false), (b"\t", false), (b"\n", false), (b"\r", false), (b"\x0c", false), (b"\x1b", false), (b"\x07", false), (b"z", false), (b"y", false), (b"h", false), (b"Z", false), (b"G", false), (b"R", false), (b"N", false), (b"E", false), (b"u", false), (b"c", false), (b".", false), (b"*", false), (b"(", false), (b")", false), (b"{", false), (b"$", false), (b"^", false), (b"+", true), (b"?", false), (b"|", false), (b"a 7", false), (b"7a", false), (b"ab cd", false)]),
        (b"\\?", false, &[(b"", false), (b"a", false), (b"A", false), (b"b", false), (b"ab", false), (b"aB", false), (b"abc", false), (b"xb", false), (b"b", false), (b"aa", false), (b"aaa", false), (b"a\nb", false), (b"a\x00c", false), (b"(a)b", false), (b"a)", false), (b"a*", false), (b"\\", false), (b"d", false), (b"7", false), (b"_", false), (b" ", false), (b"a b", false), (b"\xff", false), (b"\x00", false), (b"-", false), (b"]", false), (b"[", false), (b"xac", false), (b"yxac", false), (b"yxAc", false), (b"yd", false), (b"ac", false), (b"\t", false), (b"\n", false), (b"\r", false), (b"\x0c", false), (b"\x1b", false), (b"\x07", false), (b"z", false), (b"y", false), (b"h", false), (b"Z", false), (b"G", false), (b"R", false), (b"N", false), (b"E", false), (b"u", false), (b"c", false), (b".", false), (b"*", false), (b"(", false), (b")", false), (b"{", false), (b"$", false), (b"^", false), (b"+", false), (b"?", true), (b"|", false), (b"a 7", false), (b"7a", false), (b"ab cd", false)]),
        (b"\\w+\\s\\w", false, &[(b"", false), (b"a", false), (b"A", false), (b"b", false), (b"ab", false), (b"aB", false), (b"abc", false), (b"xb", false), (b"b", false), (b"aa", false), (b"aaa", false), (b"a\nb", true), (b"a\x00c", false), (b"(a)b", false), (b"a)", false), (b"a*", false), (b"\\", false), (b"d", false), (b"7", false), (b"_", false), (b" ", false), (b"a b", true), (b"\xff", false), (b"\x00", false), (b"-", false), (b"]", false), (b"[", false), (b"xac", false), (b"yxac", false), (b"yxAc", false), (b"yd", false), (b"ac", false), (b"\t", false), (b"\n", false), (b"\r", false), (b"\x0c", false), (b"\x1b", false), (b"\x07", false), (b"z", false), (b"y", false), (b"h", false), (b"Z", false), (b"G", false), (b"R", false), (b"N", false), (b"E", false), (b"u", false), (b"c", false), (b".", false), (b"*", false), (b"(", false), (b")", false), (b"{", false), (b"$", false), (b"^", false), (b"+", false), (b"?", false), (b"|", false), (b"a 7", true), (b"7a", false), (b"ab cd", true)]),
        (b"^\\W+$", false, &[(b"", false), (b"a", false), (b"A", false), (b"b", false), (b"ab", false), (b"aB", false), (b"abc", false), (b"xb", false), (b"b", false), (b"aa", false), (b"aaa", false), (b"a\nb", false), (b"a\x00c", false), (b"(a)b", false), (b"a)", false), (b"a*", false), (b"\\", true), (b"d", false), (b"7", false), (b"_", false), (b" ", true), (b"a b", false), (b"\xff", true), (b"\x00", true), (b"-", true), (b"]", true), (b"[", true), (b"xac", false), (b"yxac", false), (b"yxAc", false), (b"yd", false), (b"ac", false), (b"\t", true), (b"\n", true), (b"\r", true), (b"\x0c", true), (b"\x1b", true), (b"\x07", true), (b"z", false), (b"y", false), (b"h", false), (b"Z", false), (b"G", false), (b"R", false), (b"N", false), (b"E", false), (b"u", false), (b"c", false), (b".", true), (b"*", true), (b"(", true), (b")", true), (b"{", true), (b"$", true), (b"^", true), (b"+", true), (b"?", true), (b"|", true), (b"a 7", false), (b"7a", false), (b"ab cd", false)]),
        (b"\\d\\D", false, &[(b"", false), (b"a", false), (b"A", false), (b"b", false), (b"ab", false), (b"aB", false), (b"abc", false), (b"xb", false), (b"b", false), (b"aa", false), (b"aaa", false), (b"a\nb", false), (b"a\x00c", false), (b"(a)b", false), (b"a)", false), (b"a*", false), (b"\\", false), (b"d", false), (b"7", false), (b"_", false), (b" ", false), (b"a b", false), (b"\xff", false), (b"\x00", false), (b"-", false), (b"]", false), (b"[", false), (b"xac", false), (b"yxac", false), (b"yxAc", false), (b"yd", false), (b"ac", false), (b"\t", false), (b"\n", false), (b"\r", false), (b"\x0c", false), (b"\x1b", false), (b"\x07", false), (b"z", false), (b"y", false), (b"h", false), (b"Z", false), (b"G", false), (b"R", false), (b"N", false), (b"E", false), (b"u", false), (b"c", false), (b".", false), (b"*", false), (b"(", false), (b")", false), (b"{", false), (b"$", false), (b"^", false), (b"+", false), (b"?", false), (b"|", false), (b"a 7", false), (b"7a", true), (b"ab cd", false)]),
        (b"\\x41", false, &[(b"A", true), (b"a", false), (b"J", false), (b"\x00", false), (b"Z", false), (b"\x00Z", false), (b"A4", true), (b"\xff", false), (b"\x04g", false), (b"a\x00", false), (b"x", false), (b"4", false), (b"1", false), (b"\\", false), (b"AAA", true), (b"", false)]),
        (b"\\x4a", false, &[(b"A", false), (b"a", false), (b"J", true), (b"\x00", false), (b"Z", false), (b"\x00Z", false), (b"A4", false), (b"\xff", false), (b"\x04g", false), (b"a\x00", false), (b"x", false), (b"4", false), (b"1", false), (b"\\", false), (b"AAA", false), (b"", false)]),
        (b"\\x4A", false, &[(b"A", false), (b"a", false), (b"J", true), (b"\x00", false), (b"Z", false), (b"\x00Z", false), (b"A4", false), (b"\xff", false), (b"\x04g", false), (b"a\x00", false), (b"x", false), (b"4", false), (b"1", false), (b"\\", false), (b"AAA", false), (b"", false)]),
        (b"\\x", false, &[(b"A", false), (b"a", false), (b"J", false), (b"\x00", true), (b"Z", false), (b"\x00Z", true), (b"A4", false), (b"\xff", false), (b"\x04g", false), (b"a\x00", true), (b"x", false), (b"4", false), (b"1", false), (b"\\", false), (b"AAA", false), (b"", false)]),
        (b"\\xZ", false, &[(b"A", false), (b"a", false), (b"J", false), (b"\x00", false), (b"Z", false), (b"\x00Z", true), (b"A4", false), (b"\xff", false), (b"\x04g", false), (b"a\x00", false), (b"x", false), (b"4", false), (b"1", false), (b"\\", false), (b"AAA", false), (b"", false)]),
        (b"\\x414", false, &[(b"A", false), (b"a", false), (b"J", false), (b"\x00", false), (b"Z", false), (b"\x00Z", false), (b"A4", true), (b"\xff", false), (b"\x04g", false), (b"a\x00", false), (b"x", false), (b"4", false), (b"1", false), (b"\\", false), (b"AAA", false), (b"", false)]),
        (b"\\x{41}", false, &[(b"A", true), (b"a", false), (b"J", false), (b"\x00", false), (b"Z", false), (b"\x00Z", false), (b"A4", true), (b"\xff", false), (b"\x04g", false), (b"a\x00", false), (b"x", false), (b"4", false), (b"1", false), (b"\\", false), (b"AAA", true), (b"", false)]),
        (b"\\x{}", false, &[(b"A", false), (b"a", false), (b"J", false), (b"\x00", true), (b"Z", false), (b"\x00Z", true), (b"A4", false), (b"\xff", false), (b"\x04g", false), (b"a\x00", true), (b"x", false), (b"4", false), (b"1", false), (b"\\", false), (b"AAA", false), (b"", false)]),
        (b"\\x{100}", false, &[(b"A", false), (b"a", false), (b"J", false), (b"\x00", false), (b"Z", false), (b"\x00Z", false), (b"A4", false), (b"\xff", false), (b"\x04g", false), (b"a\x00", false), (b"x", false), (b"4", false), (b"1", false), (b"\\", false), (b"AAA", false), (b"", false)]),
        (b"\\x{0041}", false, &[(b"A", true), (b"a", false), (b"J", false), (b"\x00", false), (b"Z", false), (b"\x00Z", false), (b"A4", true), (b"\xff", false), (b"\x04g", false), (b"a\x00", false), (b"x", false), (b"4", false), (b"1", false), (b"\\", false), (b"AAA", true), (b"", false)]),
        (b"\\x{00000041}", false, &[(b"A", true), (b"a", false), (b"J", false), (b"\x00", false), (b"Z", false), (b"\x00Z", false), (b"A4", true), (b"\xff", false), (b"\x04g", false), (b"a\x00", false), (b"x", false), (b"4", false), (b"1", false), (b"\\", false), (b"AAA", true), (b"", false)]),
        (b"\\xff", false, &[(b"A", false), (b"a", false), (b"J", false), (b"\x00", false), (b"Z", false), (b"\x00Z", false), (b"A4", false), (b"\xff", true), (b"\x04g", false), (b"a\x00", false), (b"x", false), (b"4", false), (b"1", false), (b"\\", false), (b"AAA", false), (b"", false)]),
        (b"\\x0", false, &[(b"A", false), (b"a", false), (b"J", false), (b"\x00", true), (b"Z", false), (b"\x00Z", true), (b"A4", false), (b"\xff", false), (b"\x04g", false), (b"a\x00", true), (b"x", false), (b"4", false), (b"1", false), (b"\\", false), (b"AAA", false), (b"", false)]),
        (b"\\x{ff}", false, &[(b"A", false), (b"a", false), (b"J", false), (b"\x00", false), (b"Z", false), (b"\x00Z", false), (b"A4", false), (b"\xff", true), (b"\x04g", false), (b"a\x00", false), (b"x", false), (b"4", false), (b"1", false), (b"\\", false), (b"AAA", false), (b"", false)]),
        (b"a\\x", false, &[(b"A", false), (b"a", false), (b"J", false), (b"\x00", false), (b"Z", false), (b"\x00Z", false), (b"A4", false), (b"\xff", false), (b"\x04g", false), (b"a\x00", true), (b"x", false), (b"4", false), (b"1", false), (b"\\", false), (b"AAA", false), (b"", false)]),
        (b"\\x4g", false, &[(b"A", false), (b"a", false), (b"J", false), (b"\x00", false), (b"Z", false), (b"\x00Z", false), (b"A4", false), (b"\xff", false), (b"\x04g", true), (b"a\x00", false), (b"x", false), (b"4", false), (b"1", false), (b"\\", false), (b"AAA", false), (b"", false)]),
        (b"[\\x41]", false, &[(b"A", false), (b"a", false), (b"J", false), (b"\x00", false), (b"Z", false), (b"\x00Z", false), (b"A4", true), (b"\xff", false), (b"\x04g", false), (b"a\x00", false), (b"x", true), (b"4", true), (b"1", true), (b"\\", true), (b"AAA", false), (b"", false)]),
        (b"\\x41+", false, &[(b"A", true), (b"a", false), (b"J", false), (b"\x00", false), (b"Z", false), (b"\x00Z", false), (b"A4", true), (b"\xff", false), (b"\x04g", false), (b"a\x00", false), (b"x", false), (b"4", false), (b"1", false), (b"\\", false), (b"AAA", true), (b"", false)]),
        (b"\\Qa*\\E", false, &[(b"a*", true), (b"(a)", false), (b"a", false), (b"\x00", false), (b"", false), (b"a.b", false), (b"axb", false), (b"a|bc", false), (b"ac", false), (b"a+b", false), (b"[a]", false), (b"[a]]", false), (b"\\", false), (b"xy", false), (b"ab", false), (b"c", false), (b"^a$", false), (b"aa", false)]),
        (b"\\Q(a)\\E*", false, &[(b"a*", false), (b"(a)", true), (b"a", false), (b"\x00", false), (b"", false), (b"a.b", false), (b"axb", false), (b"a|bc", false), (b"ac", false), (b"a+b", false), (b"[a]", false), (b"[a]]", false), (b"\\", false), (b"xy", false), (b"ab", false), (b"c", false), (b"^a$", false), (b"aa", false)]),
        (b"\\Qa\\E*", false, &[(b"a*", true), (b"(a)", true), (b"a", true), (b"\x00", false), (b"", false), (b"a.b", true), (b"axb", true), (b"a|bc", true), (b"ac", true), (b"a+b", true), (b"[a]", true), (b"[a]]", true), (b"\\", false), (b"xy", false), (b"ab", true), (b"c", false), (b"^a$", true), (b"aa", true)]),
        (b"\\Q", false, &[(b"a*", false), (b"(a)", false), (b"a", false), (b"\x00", true), (b"", false), (b"a.b", false), (b"axb", false), (b"a|bc", false), (b"ac", false), (b"a+b", false), (b"[a]", false), (b"[a]]", false), (b"\\", false), (b"xy", false), (b"ab", false), (b"c", false), (b"^a$", false), (b"aa", false)]),
        (b"\\Q\\E", false, &[(b"a*", true), (b"(a)", true), (b"a", true), (b"\x00", true), (b"", true), (b"a.b", true), (b"axb", true), (b"a|bc", true), (b"ac", true), (b"a+b", true), (b"[a]", true), (b"[a]]", true), (b"\\", true), (b"xy", true), (b"ab", true), (b"c", true), (b"^a$", true), (b"aa", true)]),
        (b"\\Qa.b", false, &[(b"a*", false), (b"(a)", false), (b"a", false), (b"\x00", false), (b"", false), (b"a.b", true), (b"axb", false), (b"a|bc", false), (b"ac", false), (b"a+b", false), (b"[a]", false), (b"[a]]", false), (b"\\", false), (b"xy", false), (b"ab", false), (b"c", false), (b"^a$", false), (b"aa", false)]),
        (b"\\Qa|b\\Ec", false, &[(b"a*", false), (b"(a)", false), (b"a", false), (b"\x00", false), (b"", false), (b"a.b", false), (b"axb", false), (b"a|bc", true), (b"ac", false), (b"a+b", false), (b"[a]", false), (b"[a]]", false), (b"\\", false), (b"xy", false), (b"ab", false), (b"c", false), (b"^a$", false), (b"aa", false)]),
        (b"a\\Q+\\Eb", false, &[(b"a*", false), (b"(a)", false), (b"a", false), (b"\x00", false), (b"", false), (b"a.b", false), (b"axb", false), (b"a|bc", false), (b"ac", false), (b"a+b", true), (b"[a]", false), (b"[a]]", false), (b"\\", false), (b"xy", false), (b"ab", false), (b"c", false), (b"^a$", false), (b"aa", false)]),
        (b"\\Q[a]\\E+", false, &[(b"a*", false), (b"(a)", false), (b"a", false), (b"\x00", false), (b"", false), (b"a.b", false), (b"axb", false), (b"a|bc", false), (b"ac", false), (b"a+b", false), (b"[a]", true), (b"[a]]", true), (b"\\", false), (b"xy", false), (b"ab", false), (b"c", false), (b"^a$", false), (b"aa", false)]),
        (b"\\Q\\\\E", false, &[(b"a*", false), (b"(a)", false), (b"a", false), (b"\x00", false), (b"", false), (b"a.b", false), (b"axb", false), (b"a|bc", false), (b"ac", false), (b"a+b", false), (b"[a]", false), (b"[a]]", false), (b"\\", true), (b"xy", false), (b"ab", false), (b"c", false), (b"^a$", false), (b"aa", false)]),
        (b"x\\Q\\Ey", false, &[(b"a*", false), (b"(a)", false), (b"a", false), (b"\x00", false), (b"", false), (b"a.b", false), (b"axb", false), (b"a|bc", false), (b"ac", false), (b"a+b", false), (b"[a]", false), (b"[a]]", false), (b"\\", false), (b"xy", true), (b"ab", false), (b"c", false), (b"^a$", false), (b"aa", false)]),
        (b"\\Qa\\Eb|c", false, &[(b"a*", false), (b"(a)", false), (b"a", false), (b"\x00", false), (b"", false), (b"a.b", false), (b"axb", false), (b"a|bc", true), (b"ac", true), (b"a+b", false), (b"[a]", false), (b"[a]]", false), (b"\\", false), (b"xy", false), (b"ab", true), (b"c", true), (b"^a$", false), (b"aa", false)]),
        (b"\\Q^a$", false, &[(b"a*", false), (b"(a)", false), (b"a", false), (b"\x00", false), (b"", false), (b"a.b", false), (b"axb", false), (b"a|bc", false), (b"ac", false), (b"a+b", false), (b"[a]", false), (b"[a]]", false), (b"\\", false), (b"xy", false), (b"ab", false), (b"c", false), (b"^a$", true), (b"aa", false)]),
        (b"\\bfoo\\b", false, &[(b"foo", true), (b"a foo b", true), (b"afoo", false), (b"foob", false), (b"afoob", false), (b"_foo", false), (b"foo_", false), (b"", false), (b"!", false), (b"!\x00", false), (b"\x00\x00", false), (b"\x00!", false), (b"a", false), (b"ab", false), (b" a", false), (b"a ", false), (b"!!", false), (b"a!", false), (b"!a", false), (b"abc", false)]),
        (b"\\Bfoo", false, &[(b"foo", false), (b"a foo b", false), (b"afoo", true), (b"foob", false), (b"afoob", true), (b"_foo", true), (b"foo_", false), (b"", false), (b"!", false), (b"!\x00", false), (b"\x00\x00", false), (b"\x00!", false), (b"a", false), (b"ab", false), (b" a", false), (b"a ", false), (b"!!", false), (b"a!", false), (b"!a", false), (b"abc", false)]),
        (b"foo\\B", false, &[(b"foo", false), (b"a foo b", false), (b"afoo", false), (b"foob", true), (b"afoob", true), (b"_foo", false), (b"foo_", true), (b"", false), (b"!", false), (b"!\x00", false), (b"\x00\x00", false), (b"\x00!", false), (b"a", false), (b"ab", false), (b" a", false), (b"a ", false), (b"!!", false), (b"a!", false), (b"!a", false), (b"abc", false)]),
        (b"\\<foo", false, &[(b"foo", true), (b"a foo b", true), (b"afoo", false), (b"foob", true), (b"afoob", false), (b"_foo", false), (b"foo_", true), (b"", false), (b"!", false), (b"!\x00", false), (b"\x00\x00", false), (b"\x00!", false), (b"a", false), (b"ab", false), (b" a", false), (b"a ", false), (b"!!", false), (b"a!", false), (b"!a", false), (b"abc", false)]),
        (b"foo\\>", false, &[(b"foo", true), (b"a foo b", true), (b"afoo", true), (b"foob", false), (b"afoob", false), (b"_foo", true), (b"foo_", false), (b"", false), (b"!", false), (b"!\x00", false), (b"\x00\x00", false), (b"\x00!", false), (b"a", false), (b"ab", false), (b" a", false), (b"a ", false), (b"!!", false), (b"a!", false), (b"!a", false), (b"abc", false)]),
        (b"\\<foo\\>", false, &[(b"foo", true), (b"a foo b", true), (b"afoo", false), (b"foob", false), (b"afoob", false), (b"_foo", false), (b"foo_", false), (b"", false), (b"!", false), (b"!\x00", false), (b"\x00\x00", false), (b"\x00!", false), (b"a", false), (b"ab", false), (b" a", false), (b"a ", false), (b"!!", false), (b"a!", false), (b"!a", false), (b"abc", false)]),
        (b"^\\b", false, &[(b"foo", true), (b"a foo b", true), (b"afoo", true), (b"foob", true), (b"afoob", true), (b"_foo", true), (b"foo_", true), (b"", true), (b"!", true), (b"!\x00", true), (b"\x00\x00", true), (b"\x00!", true), (b"a", true), (b"ab", true), (b" a", true), (b"a ", true), (b"!!", true), (b"a!", true), (b"!a", true), (b"abc", true)]),
        (b"\\b$", false, &[(b"foo", true), (b"a foo b", true), (b"afoo", true), (b"foob", true), (b"afoob", true), (b"_foo", true), (b"foo_", true), (b"", true), (b"!", true), (b"!\x00", true), (b"\x00\x00", true), (b"\x00!", true), (b"a", true), (b"ab", true), (b" a", true), (b"a ", true), (b"!!", true), (b"a!", true), (b"!a", true), (b"abc", true)]),
        (b"\\b", false, &[(b"foo", true), (b"a foo b", true), (b"afoo", true), (b"foob", true), (b"afoob", true), (b"_foo", true), (b"foo_", true), (b"", true), (b"!", true), (b"!\x00", true), (b"\x00\x00", true), (b"\x00!", true), (b"a", true), (b"ab", true), (b" a", true), (b"a ", true), (b"!!", true), (b"a!", true), (b"!a", true), (b"abc", true)]),
        (b"\\B", false, &[(b"foo", true), (b"a foo b", true), (b"afoo", true), (b"foob", true), (b"afoob", true), (b"_foo", true), (b"foo_", true), (b"", false), (b"!", false), (b"!\x00", false), (b"\x00\x00", false), (b"\x00!", true), (b"a", false), (b"ab", true), (b" a", false), (b"a ", false), (b"!!", true), (b"a!", false), (b"!a", false), (b"abc", true)]),
        (b"\\<", false, &[(b"foo", true), (b"a foo b", true), (b"afoo", true), (b"foob", true), (b"afoob", true), (b"_foo", true), (b"foo_", true), (b"", false), (b"!", false), (b"!\x00", false), (b"\x00\x00", false), (b"\x00!", false), (b"a", true), (b"ab", true), (b" a", true), (b"a ", true), (b"!!", false), (b"a!", true), (b"!a", true), (b"abc", true)]),
        (b"\\>", false, &[(b"foo", true), (b"a foo b", true), (b"afoo", true), (b"foob", true), (b"afoob", true), (b"_foo", true), (b"foo_", true), (b"", false), (b"!", false), (b"!\x00", false), (b"\x00\x00", false), (b"\x00!", false), (b"a", true), (b"ab", true), (b" a", true), (b"a ", true), (b"!!", false), (b"a!", true), (b"!a", true), (b"abc", true)]),
        (b"!\\b\\x00", false, &[(b"foo", false), (b"a foo b", false), (b"afoo", false), (b"foob", false), (b"afoob", false), (b"_foo", false), (b"foo_", false), (b"", false), (b"!", false), (b"!\x00", true), (b"\x00\x00", false), (b"\x00!", false), (b"a", false), (b"ab", false), (b" a", false), (b"a ", false), (b"!!", false), (b"a!", false), (b"!a", false), (b"abc", false)]),
        (b"\\x00\\b\\x00", false, &[(b"foo", false), (b"a foo b", false), (b"afoo", false), (b"foob", false), (b"afoob", false), (b"_foo", false), (b"foo_", false), (b"", false), (b"!", false), (b"!\x00", false), (b"\x00\x00", true), (b"\x00!", false), (b"a", false), (b"ab", false), (b" a", false), (b"a ", false), (b"!!", false), (b"a!", false), (b"!a", false), (b"abc", false)]),
        (b"!\\B\\x00", false, &[(b"foo", false), (b"a foo b", false), (b"afoo", false), (b"foob", false), (b"afoob", false), (b"_foo", false), (b"foo_", false), (b"", false), (b"!", false), (b"!\x00", false), (b"\x00\x00", false), (b"\x00!", false), (b"a", false), (b"ab", false), (b" a", false), (b"a ", false), (b"!!", false), (b"a!", false), (b"!a", false), (b"abc", false)]),
        (b"\\x00\\B!", false, &[(b"foo", false), (b"a foo b", false), (b"afoo", false), (b"foob", false), (b"afoob", false), (b"_foo", false), (b"foo_", false), (b"", false), (b"!", false), (b"!\x00", false), (b"\x00\x00", false), (b"\x00!", true), (b"a", false), (b"ab", false), (b" a", false), (b"a ", false), (b"!!", false), (b"a!", false), (b"!a", false), (b"abc", false)]),
        (b"\\b!", false, &[(b"foo", false), (b"a foo b", false), (b"afoo", false), (b"foob", false), (b"afoob", false), (b"_foo", false), (b"foo_", false), (b"", false), (b"!", true), (b"!\x00", true), (b"\x00\x00", false), (b"\x00!", false), (b"a", false), (b"ab", false), (b" a", false), (b"a ", false), (b"!!", true), (b"a!", true), (b"!a", true), (b"abc", false)]),
        (b"!\\b", false, &[(b"foo", false), (b"a foo b", false), (b"afoo", false), (b"foob", false), (b"afoob", false), (b"_foo", false), (b"foo_", false), (b"", false), (b"!", true), (b"!\x00", true), (b"\x00\x00", false), (b"\x00!", true), (b"a", false), (b"ab", false), (b" a", false), (b"a ", false), (b"!!", true), (b"a!", true), (b"!a", true), (b"abc", false)]),
        (b"a\\>b", false, &[(b"foo", false), (b"a foo b", false), (b"afoo", false), (b"foob", false), (b"afoob", false), (b"_foo", false), (b"foo_", false), (b"", false), (b"!", false), (b"!\x00", false), (b"\x00\x00", false), (b"\x00!", false), (b"a", false), (b"ab", false), (b" a", false), (b"a ", false), (b"!!", false), (b"a!", false), (b"!a", false), (b"abc", false)]),
        (b"a\\<b", false, &[(b"foo", false), (b"a foo b", false), (b"afoo", false), (b"foob", false), (b"afoob", false), (b"_foo", false), (b"foo_", false), (b"", false), (b"!", false), (b"!\x00", false), (b"\x00\x00", false), (b"\x00!", false), (b"a", false), (b"ab", false), (b" a", false), (b"a ", false), (b"!!", false), (b"a!", false), (b"!a", false), (b"abc", false)]),
        (b"\\>a", false, &[(b"foo", false), (b"a foo b", false), (b"afoo", false), (b"foob", false), (b"afoob", false), (b"_foo", false), (b"foo_", false), (b"", false), (b"!", false), (b"!\x00", false), (b"\x00\x00", false), (b"\x00!", false), (b"a", false), (b"ab", false), (b" a", false), (b"a ", false), (b"!!", false), (b"a!", false), (b"!a", false), (b"abc", false)]),
        (b"a\\<", false, &[(b"foo", false), (b"a foo b", false), (b"afoo", false), (b"foob", false), (b"afoob", false), (b"_foo", false), (b"foo_", false), (b"", false), (b"!", false), (b"!\x00", false), (b"\x00\x00", false), (b"\x00!", false), (b"a", false), (b"ab", false), (b" a", false), (b"a ", false), (b"!!", false), (b"a!", false), (b"!a", false), (b"abc", false)]),
        (b" \\<a", false, &[(b"foo", false), (b"a foo b", false), (b"afoo", false), (b"foob", false), (b"afoob", false), (b"_foo", false), (b"foo_", false), (b"", false), (b"!", false), (b"!\x00", false), (b"\x00\x00", false), (b"\x00!", false), (b"a", false), (b"ab", false), (b" a", true), (b"a ", false), (b"!!", false), (b"a!", false), (b"!a", false), (b"abc", false)]),
        (b"a\\> ", false, &[(b"foo", false), (b"a foo b", true), (b"afoo", false), (b"foob", false), (b"afoob", false), (b"_foo", false), (b"foo_", false), (b"", false), (b"!", false), (b"!\x00", false), (b"\x00\x00", false), (b"\x00!", false), (b"a", false), (b"ab", false), (b" a", false), (b"a ", true), (b"!!", false), (b"a!", false), (b"!a", false), (b"abc", false)]),
        (b"\\B.\\B", false, &[(b"foo", true), (b"a foo b", true), (b"afoo", true), (b"foob", true), (b"afoob", true), (b"_foo", true), (b"foo_", true), (b"", false), (b"!", false), (b"!\x00", false), (b"\x00\x00", false), (b"\x00!", false), (b"a", false), (b"ab", false), (b" a", false), (b"a ", false), (b"!!", false), (b"a!", false), (b"!a", false), (b"abc", true)]),
        (b"a$", false, &[(b"a", true), (b"a\x00c", false), (b"a\x00", false), (b"\x00a", true), (b"ab\x00", false), (b"a\x00\x00", false), (b"c\x00a", true), (b"\x00", false), (b"a\nc", false)]),
        (b"a+$", false, &[(b"a", true), (b"a\x00c", true), (b"a\x00", true), (b"\x00a", true), (b"ab\x00", false), (b"a\x00\x00", true), (b"c\x00a", true), (b"\x00", false), (b"a\nc", false)]),
        (b"((a))$", false, &[(b"a", true), (b"a\x00c", true), (b"a\x00", true), (b"\x00a", true), (b"ab\x00", false), (b"a\x00\x00", true), (b"c\x00a", true), (b"\x00", false), (b"a\nc", false)]),
        (b"a$\\x00", false, &[(b"a", false), (b"a\x00c", true), (b"a\x00", true), (b"\x00a", false), (b"ab\x00", false), (b"a\x00\x00", true), (b"c\x00a", false), (b"\x00", false), (b"a\nc", false)]),
        (b"a$|q", false, &[(b"a", true), (b"a\x00c", true), (b"a\x00", true), (b"\x00a", true), (b"ab\x00", false), (b"a\x00\x00", true), (b"c\x00a", true), (b"\x00", false), (b"a\nc", false)]),
        (b"[^c]$", false, &[(b"a", true), (b"a\x00c", true), (b"a\x00", true), (b"\x00a", true), (b"ab\x00", true), (b"a\x00\x00", true), (b"c\x00a", true), (b"\x00", true), (b"a\nc", false)]),
        (b"^a$", false, &[(b"a", true), (b"a\x00c", false), (b"a\x00", false), (b"\x00a", false), (b"ab\x00", false), (b"a\x00\x00", false), (b"c\x00a", false), (b"\x00", false), (b"a\nc", false)]),
        (b"ab$", false, &[(b"a", false), (b"a\x00c", false), (b"a\x00", false), (b"\x00a", false), (b"ab\x00", false), (b"a\x00\x00", false), (b"c\x00a", false), (b"\x00", false), (b"a\nc", false)]),
        (b"a\\b", false, &[(b"a", true), (b"a\x00c", true), (b"a\x00", true), (b"\x00a", true), (b"ab\x00", false), (b"a\x00\x00", true), (b"c\x00a", true), (b"\x00", false), (b"a\nc", true)]),
        (b"a\\B", false, &[(b"a", false), (b"a\x00c", false), (b"a\x00", false), (b"\x00a", false), (b"ab\x00", true), (b"a\x00\x00", false), (b"c\x00a", false), (b"\x00", false), (b"a\nc", false)]),
        (b"a\\>", false, &[(b"a", true), (b"a\x00c", true), (b"a\x00", true), (b"\x00a", true), (b"ab\x00", false), (b"a\x00\x00", true), (b"c\x00a", true), (b"\x00", false), (b"a\nc", true)]),
        (b"\\<c", false, &[(b"a", false), (b"a\x00c", true), (b"a\x00", false), (b"\x00a", false), (b"ab\x00", false), (b"a\x00\x00", false), (b"c\x00a", true), (b"\x00", false), (b"a\nc", true)]),
        (b"^\\x00", false, &[(b"a", false), (b"a\x00c", false), (b"a\x00", false), (b"\x00a", true), (b"ab\x00", false), (b"a\x00\x00", false), (b"c\x00a", false), (b"\x00", true), (b"a\nc", false)]),
        (b"a.c$", false, &[(b"a", false), (b"a\x00c", true), (b"a\x00", false), (b"\x00a", false), (b"ab\x00", false), (b"a\x00\x00", false), (b"c\x00a", false), (b"\x00", false), (b"a\nc", true)]),
        (b"(?i)a", false, &[(b"a", true), (b"A", true), (b"ab", true), (b"aB", true), (b"Ab", true), (b"AB", true), (b"b", false), (b"B", false), (b"c", false), (b"C", false), (b"x", false), (b"Y", false), (b"z", false), (b"[", false), (b"7", false), (b"", false), (b"ac", true), (b"AC", true), (b"bc", false), (b"bC", false)]),
        (b"(?-i)a", false, &[(b"a", true), (b"A", false), (b"ab", true), (b"aB", true), (b"Ab", false), (b"AB", false), (b"b", false), (b"B", false), (b"c", false), (b"C", false), (b"x", false), (b"Y", false), (b"z", false), (b"[", false), (b"7", false), (b"", false), (b"ac", true), (b"AC", false), (b"bc", false), (b"bC", false)]),
        (b"(?i:a)b", false, &[(b"a", false), (b"A", false), (b"ab", true), (b"aB", false), (b"Ab", true), (b"AB", false), (b"b", false), (b"B", false), (b"c", false), (b"C", false), (b"x", false), (b"Y", false), (b"z", false), (b"[", false), (b"7", false), (b"", false), (b"ac", false), (b"AC", false), (b"bc", false), (b"bC", false)]),
        (b"(?n)a", false, &[(b"a", true), (b"A", false), (b"ab", true), (b"aB", true), (b"Ab", false), (b"AB", false), (b"b", false), (b"B", false), (b"c", false), (b"C", false), (b"x", false), (b"Y", false), (b"z", false), (b"[", false), (b"7", false), (b"", false), (b"ac", true), (b"AC", false), (b"bc", false), (b"bC", false)]),
        (b"(?U)a", false, &[(b"a", true), (b"A", false), (b"ab", true), (b"aB", true), (b"Ab", false), (b"AB", false), (b"b", false), (b"B", false), (b"c", false), (b"C", false), (b"x", false), (b"Y", false), (b"z", false), (b"[", false), (b"7", false), (b"", false), (b"ac", true), (b"AC", false), (b"bc", false), (b"bC", false)]),
        (b"(?r)a", false, &[(b"a", true), (b"A", false), (b"ab", true), (b"aB", true), (b"Ab", false), (b"AB", false), (b"b", false), (b"B", false), (b"c", false), (b"C", false), (b"x", false), (b"Y", false), (b"z", false), (b"[", false), (b"7", false), (b"", false), (b"ac", true), (b"AC", false), (b"bc", false), (b"bC", false)]),
        (b"(?#x)a", false, &[(b"a", true), (b"A", false), (b"ab", true), (b"aB", true), (b"Ab", false), (b"AB", false), (b"b", false), (b"B", false), (b"c", false), (b"C", false), (b"x", false), (b"Y", false), (b"z", false), (b"[", false), (b"7", false), (b"", false), (b"ac", true), (b"AC", false), (b"bc", false), (b"bC", false)]),
        (b"(?)a", false, &[(b"a", true), (b"A", false), (b"ab", true), (b"aB", true), (b"Ab", false), (b"AB", false), (b"b", false), (b"B", false), (b"c", false), (b"C", false), (b"x", false), (b"Y", false), (b"z", false), (b"[", false), (b"7", false), (b"", false), (b"ac", true), (b"AC", false), (b"bc", false), (b"bC", false)]),
        (b"(?-)a", false, &[(b"a", true), (b"A", false), (b"ab", true), (b"aB", true), (b"Ab", false), (b"AB", false), (b"b", false), (b"B", false), (b"c", false), (b"C", false), (b"x", false), (b"Y", false), (b"z", false), (b"[", false), (b"7", false), (b"", false), (b"ac", true), (b"AC", false), (b"bc", false), (b"bC", false)]),
        (b"(?--i)a", false, &[(b"a", true), (b"A", false), (b"ab", true), (b"aB", true), (b"Ab", false), (b"AB", false), (b"b", false), (b"B", false), (b"c", false), (b"C", false), (b"x", false), (b"Y", false), (b"z", false), (b"[", false), (b"7", false), (b"", false), (b"ac", true), (b"AC", false), (b"bc", false), (b"bC", false)]),
        (b"(?ii)a", false, &[(b"a", true), (b"A", true), (b"ab", true), (b"aB", true), (b"Ab", true), (b"AB", true), (b"b", false), (b"B", false), (b"c", false), (b"C", false), (b"x", false), (b"Y", false), (b"z", false), (b"[", false), (b"7", false), (b"", false), (b"ac", true), (b"AC", true), (b"bc", false), (b"bC", false)]),
        (b"(?i-i)a", false, &[(b"a", true), (b"A", false), (b"ab", true), (b"aB", true), (b"Ab", false), (b"AB", false), (b"b", false), (b"B", false), (b"c", false), (b"C", false), (b"x", false), (b"Y", false), (b"z", false), (b"[", false), (b"7", false), (b"", false), (b"ac", true), (b"AC", false), (b"bc", false), (b"bC", false)]),
        (b"(?i#x)a", false, &[(b"a", true), (b"A", true), (b"ab", true), (b"aB", true), (b"Ab", true), (b"AB", true), (b"b", false), (b"B", false), (b"c", false), (b"C", false), (b"x", false), (b"Y", false), (b"z", false), (b"[", false), (b"7", false), (b"", false), (b"ac", true), (b"AC", true), (b"bc", false), (b"bC", false)]),
        (b"(?Ur)a", false, &[(b"a", true), (b"A", false), (b"ab", true), (b"aB", true), (b"Ab", false), (b"AB", false), (b"b", false), (b"B", false), (b"c", false), (b"C", false), (b"x", false), (b"Y", false), (b"z", false), (b"[", false), (b"7", false), (b"", false), (b"ac", true), (b"AC", false), (b"bc", false), (b"bC", false)]),
        (b"a(?i)b", false, &[(b"a", false), (b"A", false), (b"ab", true), (b"aB", true), (b"Ab", false), (b"AB", false), (b"b", false), (b"B", false), (b"c", false), (b"C", false), (b"x", false), (b"Y", false), (b"z", false), (b"[", false), (b"7", false), (b"", false), (b"ac", false), (b"AC", false), (b"bc", false), (b"bC", false)]),
        (b"((?i)a)b", false, &[(b"a", false), (b"A", false), (b"ab", true), (b"aB", false), (b"Ab", true), (b"AB", false), (b"b", false), (b"B", false), (b"c", false), (b"C", false), (b"x", false), (b"Y", false), (b"z", false), (b"[", false), (b"7", false), (b"", false), (b"ac", false), (b"AC", false), (b"bc", false), (b"bC", false)]),
        (b"(?i)(?-i)a", false, &[(b"a", true), (b"A", false), (b"ab", true), (b"aB", true), (b"Ab", false), (b"AB", false), (b"b", false), (b"B", false), (b"c", false), (b"C", false), (b"x", false), (b"Y", false), (b"z", false), (b"[", false), (b"7", false), (b"", false), (b"ac", true), (b"AC", false), (b"bc", false), (b"bC", false)]),
        (b"(?i)[a-c]", false, &[(b"a", true), (b"A", true), (b"ab", true), (b"aB", true), (b"Ab", true), (b"AB", true), (b"b", true), (b"B", true), (b"c", true), (b"C", true), (b"x", false), (b"Y", false), (b"z", false), (b"[", false), (b"7", false), (b"", false), (b"ac", true), (b"AC", true), (b"bc", true), (b"bC", true)]),
        (b"(?i)[^a]", false, &[(b"a", false), (b"A", false), (b"ab", true), (b"aB", true), (b"Ab", true), (b"AB", true), (b"b", true), (b"B", true), (b"c", true), (b"C", true), (b"x", true), (b"Y", true), (b"z", true), (b"[", true), (b"7", true), (b"", false), (b"ac", true), (b"AC", true), (b"bc", true), (b"bC", true)]),
        (b"(?i)[[:upper:]]", false, &[(b"a", true), (b"A", true), (b"ab", true), (b"aB", true), (b"Ab", true), (b"AB", true), (b"b", true), (b"B", true), (b"c", true), (b"C", true), (b"x", true), (b"Y", true), (b"z", true), (b"[", false), (b"7", false), (b"", false), (b"ac", true), (b"AC", true), (b"bc", true), (b"bC", true)]),
        (b"(?i)[^[:upper:]]", false, &[(b"a", false), (b"A", false), (b"ab", false), (b"aB", false), (b"Ab", false), (b"AB", false), (b"b", false), (b"B", false), (b"c", false), (b"C", false), (b"x", false), (b"Y", false), (b"z", false), (b"[", true), (b"7", true), (b"", false), (b"ac", false), (b"AC", false), (b"bc", false), (b"bC", false)]),
        (b"(?i)\\x61", false, &[(b"a", true), (b"A", false), (b"ab", true), (b"aB", true), (b"Ab", false), (b"AB", false), (b"b", false), (b"B", false), (b"c", false), (b"C", false), (b"x", false), (b"Y", false), (b"z", false), (b"[", false), (b"7", false), (b"", false), (b"ac", true), (b"AC", false), (b"bc", false), (b"bC", false)]),
        (b"(?i)\\A", false, &[(b"a", false), (b"A", true), (b"ab", false), (b"aB", false), (b"Ab", true), (b"AB", true), (b"b", false), (b"B", false), (b"c", false), (b"C", false), (b"x", false), (b"Y", false), (b"z", false), (b"[", false), (b"7", false), (b"", false), (b"ac", false), (b"AC", true), (b"bc", false), (b"bC", false)]),
        (b"(?i)\\x{61}", false, &[(b"a", true), (b"A", false), (b"ab", true), (b"aB", true), (b"Ab", false), (b"AB", false), (b"b", false), (b"B", false), (b"c", false), (b"C", false), (b"x", false), (b"Y", false), (b"z", false), (b"[", false), (b"7", false), (b"", false), (b"ac", true), (b"AC", false), (b"bc", false), (b"bC", false)]),
        (b"(?i)[X-b]", false, &[(b"a", true), (b"A", true), (b"ab", true), (b"aB", true), (b"Ab", true), (b"AB", true), (b"b", true), (b"B", true), (b"c", false), (b"C", false), (b"x", true), (b"Y", true), (b"z", true), (b"[", true), (b"7", false), (b"", false), (b"ac", true), (b"AC", true), (b"bc", true), (b"bC", true)]),
        (b"(?i)\\w", false, &[(b"a", true), (b"A", true), (b"ab", true), (b"aB", true), (b"Ab", true), (b"AB", true), (b"b", true), (b"B", true), (b"c", true), (b"C", true), (b"x", true), (b"Y", true), (b"z", true), (b"[", false), (b"7", true), (b"", false), (b"ac", true), (b"AC", true), (b"bc", true), (b"bC", true)]),
        (b"(?i:a|b)c", false, &[(b"a", false), (b"A", false), (b"ab", false), (b"aB", false), (b"Ab", false), (b"AB", false), (b"b", false), (b"B", false), (b"c", false), (b"C", false), (b"x", false), (b"Y", false), (b"z", false), (b"[", false), (b"7", false), (b"", false), (b"ac", true), (b"AC", false), (b"bc", true), (b"bC", false)]),
        (b"(?i)a|b", false, &[(b"a", true), (b"A", true), (b"ab", true), (b"aB", true), (b"Ab", true), (b"AB", true), (b"b", true), (b"B", true), (b"c", false), (b"C", false), (b"x", false), (b"Y", false), (b"z", false), (b"[", false), (b"7", false), (b"", false), (b"ac", true), (b"AC", true), (b"bc", true), (b"bC", true)]),
        (b"(?-i:a)b", false, &[(b"a", false), (b"A", false), (b"ab", true), (b"aB", false), (b"Ab", false), (b"AB", false), (b"b", false), (b"B", false), (b"c", false), (b"C", false), (b"x", false), (b"Y", false), (b"z", false), (b"[", false), (b"7", false), (b"", false), (b"ac", false), (b"AC", false), (b"bc", false), (b"bC", false)]),
        (b"x(?i)a|b", false, &[(b"xa", true), (b"xA", true), (b"xb", true), (b"xB", true), (b"b", false), (b"B", false), (b"yxac", true), (b"yxAc", true), (b"yxaC", true), (b"yd", false), (b"yD", false), (b"d", false), (b"xac", true), (b"xAc", true), (b"bc", false), (b"Bc", false), (b"xb", true), (b"(a)b", false), (b"xa)b", true), (b"a)b", false), (b"A)B", false), (b"a", false), (b"abd", false), (b"aBd", false), (b"ad", false), (b"cd", false), (b"aBD", false), (b"ab", false), (b"aB", false), (b"C", false), (b"c", false), (b"a\nb", false), (b"axb", true)]),
        (b"y(x(?i)a)c|d", false, &[(b"xa", false), (b"xA", false), (b"xb", false), (b"xB", false), (b"b", false), (b"B", false), (b"yxac", true), (b"yxAc", true), (b"yxaC", false), (b"yd", true), (b"yD", false), (b"d", false), (b"xac", false), (b"xAc", false), (b"bc", false), (b"Bc", false), (b"xb", false), (b"(a)b", false), (b"xa)b", false), (b"a)b", false), (b"A)B", false), (b"a", false), (b"abd", false), (b"aBd", false), (b"ad", false), (b"cd", false), (b"aBD", false), (b"ab", false), (b"aB", false), (b"C", false), (b"c", false), (b"a\nb", false), (b"axb", false)]),
        (b"(x(?i)a|b)c", false, &[(b"xa", false), (b"xA", false), (b"xb", false), (b"xB", false), (b"b", false), (b"B", false), (b"yxac", true), (b"yxAc", true), (b"yxaC", false), (b"yd", false), (b"yD", false), (b"d", false), (b"xac", true), (b"xAc", true), (b"bc", false), (b"Bc", false), (b"xb", false), (b"(a)b", false), (b"xa)b", false), (b"a)b", false), (b"A)B", false), (b"a", false), (b"abd", false), (b"aBd", false), (b"ad", false), (b"cd", false), (b"aBD", false), (b"ab", false), (b"aB", false), (b"C", false), (b"c", false), (b"a\nb", false), (b"axb", false)]),
        (b"x(?i)a)b", false, &[(b"xa", false), (b"xA", false), (b"xb", false), (b"xB", false), (b"b", false), (b"B", false), (b"yxac", false), (b"yxAc", false), (b"yxaC", false), (b"yd", false), (b"yD", false), (b"d", false), (b"xac", false), (b"xAc", false), (b"bc", false), (b"Bc", false), (b"xb", false), (b"(a)b", false), (b"xa)b", true), (b"a)b", false), (b"A)B", false), (b"a", false), (b"abd", false), (b"aBd", false), (b"ad", false), (b"cd", false), (b"aBD", false), (b"ab", false), (b"aB", false), (b"C", false), (b"c", false), (b"a\nb", false), (b"axb", false)]),
        (b"(?i)a)b", false, &[(b"xa", false), (b"xA", false), (b"xb", false), (b"xB", false), (b"b", false), (b"B", false), (b"yxac", false), (b"yxAc", false), (b"yxaC", false), (b"yd", false), (b"yD", false), (b"d", false), (b"xac", false), (b"xAc", false), (b"bc", false), (b"Bc", false), (b"xb", false), (b"(a)b", true), (b"xa)b", true), (b"a)b", true), (b"A)B", true), (b"a", false), (b"abd", false), (b"aBd", false), (b"ad", false), (b"cd", false), (b"aBD", false), (b"ab", false), (b"aB", false), (b"C", false), (b"c", false), (b"a\nb", false), (b"axb", false)]),
        (b"a(?i)|b", false, &[(b"xa", true), (b"xA", false), (b"xb", false), (b"xB", false), (b"b", false), (b"B", false), (b"yxac", true), (b"yxAc", false), (b"yxaC", true), (b"yd", false), (b"yD", false), (b"d", false), (b"xac", true), (b"xAc", false), (b"bc", false), (b"Bc", false), (b"xb", false), (b"(a)b", true), (b"xa)b", true), (b"a)b", true), (b"A)B", false), (b"a", true), (b"abd", true), (b"aBd", true), (b"ad", true), (b"cd", false), (b"aBD", true), (b"ab", true), (b"aB", true), (b"C", false), (b"c", false), (b"a\nb", true), (b"axb", true)]),
        (b"(a(?i)b|c)d", false, &[(b"xa", false), (b"xA", false), (b"xb", false), (b"xB", false), (b"b", false), (b"B", false), (b"yxac", false), (b"yxAc", false), (b"yxaC", false), (b"yd", false), (b"yD", false), (b"d", false), (b"xac", false), (b"xAc", false), (b"bc", false), (b"Bc", false), (b"xb", false), (b"(a)b", false), (b"xa)b", false), (b"a)b", false), (b"A)B", false), (b"a", false), (b"abd", true), (b"aBd", true), (b"ad", false), (b"cd", false), (b"aBD", false), (b"ab", false), (b"aB", false), (b"C", false), (b"c", false), (b"a\nb", false), (b"axb", false)]),
        (b"(?i)a(?-i)b|c", false, &[(b"xa", false), (b"xA", false), (b"xb", false), (b"xB", false), (b"b", false), (b"B", false), (b"yxac", true), (b"yxAc", true), (b"yxaC", false), (b"yd", false), (b"yD", false), (b"d", false), (b"xac", true), (b"xAc", true), (b"bc", false), (b"Bc", false), (b"xb", false), (b"(a)b", false), (b"xa)b", false), (b"a)b", false), (b"A)B", false), (b"a", false), (b"abd", true), (b"aBd", false), (b"ad", false), (b"cd", false), (b"aBD", false), (b"ab", true), (b"aB", false), (b"C", false), (b"c", false), (b"a\nb", false), (b"axb", false)]),
        (b"(a(?n).)b", false, &[(b"xa", false), (b"xA", false), (b"xb", false), (b"xB", false), (b"b", false), (b"B", false), (b"yxac", false), (b"yxAc", false), (b"yxaC", false), (b"yd", false), (b"yD", false), (b"d", false), (b"xac", false), (b"xAc", false), (b"bc", false), (b"Bc", false), (b"xb", false), (b"(a)b", true), (b"xa)b", true), (b"a)b", true), (b"A)B", false), (b"a", false), (b"abd", false), (b"aBd", false), (b"ad", false), (b"cd", false), (b"aBD", false), (b"ab", false), (b"aB", false), (b"C", false), (b"c", false), (b"a\nb", false), (b"axb", true)]),
        (b"a", true, &[(b"a", true), (b"A", true), (b"b", false), (b"B", false), (b"ab", true), (b"AB", true), (b"aB", true), (b"x", false), (b"X", false), (b"y", false), (b"Z", false), (b"[", false), (b"7", false), (b"", false), (b"cd", false), (b"Cd", false), (b"abc", true), (b"ABC", true), (b"axC", true), (b"aa", true), (b"AA", true), (b"Ab", true), (b"ab\x00", true), (b"\x00AB", true), (b"q", false), (b"Q", false)]),
        (b"A", true, &[(b"a", true), (b"A", true), (b"b", false), (b"B", false), (b"ab", true), (b"AB", true), (b"aB", true), (b"x", false), (b"X", false), (b"y", false), (b"Z", false), (b"[", false), (b"7", false), (b"", false), (b"cd", false), (b"Cd", false), (b"abc", true), (b"ABC", true), (b"axC", true), (b"aa", true), (b"AA", true), (b"Ab", true), (b"ab\x00", true), (b"\x00AB", true), (b"q", false), (b"Q", false)]),
        (b"[a-c]", true, &[(b"a", true), (b"A", true), (b"b", true), (b"B", true), (b"ab", true), (b"AB", true), (b"aB", true), (b"x", false), (b"X", false), (b"y", false), (b"Z", false), (b"[", false), (b"7", false), (b"", false), (b"cd", true), (b"Cd", true), (b"abc", true), (b"ABC", true), (b"axC", true), (b"aa", true), (b"AA", true), (b"Ab", true), (b"ab\x00", true), (b"\x00AB", true), (b"q", false), (b"Q", false)]),
        (b"[^a]", true, &[(b"a", false), (b"A", false), (b"b", true), (b"B", true), (b"ab", true), (b"AB", true), (b"aB", true), (b"x", true), (b"X", true), (b"y", true), (b"Z", true), (b"[", true), (b"7", true), (b"", false), (b"cd", true), (b"Cd", true), (b"abc", true), (b"ABC", true), (b"axC", true), (b"aa", false), (b"AA", false), (b"Ab", true), (b"ab\x00", true), (b"\x00AB", true), (b"q", true), (b"Q", true)]),
        (b"[X-b]", true, &[(b"a", true), (b"A", true), (b"b", true), (b"B", true), (b"ab", true), (b"AB", true), (b"aB", true), (b"x", true), (b"X", true), (b"y", true), (b"Z", true), (b"[", true), (b"7", false), (b"", false), (b"cd", false), (b"Cd", false), (b"abc", true), (b"ABC", true), (b"axC", true), (b"aa", true), (b"AA", true), (b"Ab", true), (b"ab\x00", true), (b"\x00AB", true), (b"q", false), (b"Q", false)]),
        (b"[[:upper:]]", true, &[(b"a", true), (b"A", true), (b"b", true), (b"B", true), (b"ab", true), (b"AB", true), (b"aB", true), (b"x", true), (b"X", true), (b"y", true), (b"Z", true), (b"[", false), (b"7", false), (b"", false), (b"cd", true), (b"Cd", true), (b"abc", true), (b"ABC", true), (b"axC", true), (b"aa", true), (b"AA", true), (b"Ab", true), (b"ab\x00", true), (b"\x00AB", true), (b"q", true), (b"Q", true)]),
        (b"[^[:upper:]]", true, &[(b"a", false), (b"A", false), (b"b", false), (b"B", false), (b"ab", false), (b"AB", false), (b"aB", false), (b"x", false), (b"X", false), (b"y", false), (b"Z", false), (b"[", true), (b"7", true), (b"", false), (b"cd", false), (b"Cd", false), (b"abc", false), (b"ABC", false), (b"axC", false), (b"aa", false), (b"AA", false), (b"Ab", false), (b"ab\x00", true), (b"\x00AB", true), (b"q", false), (b"Q", false)]),
        (b"[[:lower:]]+", true, &[(b"a", true), (b"A", true), (b"b", true), (b"B", true), (b"ab", true), (b"AB", true), (b"aB", true), (b"x", true), (b"X", true), (b"y", true), (b"Z", true), (b"[", false), (b"7", false), (b"", false), (b"cd", true), (b"Cd", true), (b"abc", true), (b"ABC", true), (b"axC", true), (b"aa", true), (b"AA", true), (b"Ab", true), (b"ab\x00", true), (b"\x00AB", true), (b"q", true), (b"Q", true)]),
        (b"(?-i)a", true, &[(b"a", true), (b"A", false), (b"b", false), (b"B", false), (b"ab", true), (b"AB", false), (b"aB", true), (b"x", false), (b"X", false), (b"y", false), (b"Z", false), (b"[", false), (b"7", false), (b"", false), (b"cd", false), (b"Cd", false), (b"abc", true), (b"ABC", false), (b"axC", true), (b"aa", true), (b"AA", false), (b"Ab", false), (b"ab\x00", true), (b"\x00AB", false), (b"q", false), (b"Q", false)]),
        (b"(?-i:a)b", true, &[(b"a", false), (b"A", false), (b"b", false), (b"B", false), (b"ab", true), (b"AB", false), (b"aB", true), (b"x", false), (b"X", false), (b"y", false), (b"Z", false), (b"[", false), (b"7", false), (b"", false), (b"cd", false), (b"Cd", false), (b"abc", true), (b"ABC", false), (b"axC", false), (b"aa", false), (b"AA", false), (b"Ab", false), (b"ab\x00", true), (b"\x00AB", false), (b"q", false), (b"Q", false)]),
        (b"\\w", true, &[(b"a", true), (b"A", true), (b"b", true), (b"B", true), (b"ab", true), (b"AB", true), (b"aB", true), (b"x", true), (b"X", true), (b"y", true), (b"Z", true), (b"[", false), (b"7", true), (b"", false), (b"cd", true), (b"Cd", true), (b"abc", true), (b"ABC", true), (b"axC", true), (b"aa", true), (b"AA", true), (b"Ab", true), (b"ab\x00", true), (b"\x00AB", true), (b"q", true), (b"Q", true)]),
        (b"ab|CD", true, &[(b"a", false), (b"A", false), (b"b", false), (b"B", false), (b"ab", true), (b"AB", true), (b"aB", true), (b"x", false), (b"X", false), (b"y", false), (b"Z", false), (b"[", false), (b"7", false), (b"", false), (b"cd", true), (b"Cd", true), (b"abc", true), (b"ABC", true), (b"axC", false), (b"aa", false), (b"AA", false), (b"Ab", true), (b"ab\x00", true), (b"\x00AB", true), (b"q", false), (b"Q", false)]),
        (b"(\\x41)", true, &[(b"a", false), (b"A", true), (b"b", false), (b"B", false), (b"ab", false), (b"AB", true), (b"aB", false), (b"x", false), (b"X", false), (b"y", false), (b"Z", false), (b"[", false), (b"7", false), (b"", false), (b"cd", false), (b"Cd", false), (b"abc", false), (b"ABC", true), (b"axC", false), (b"aa", false), (b"AA", true), (b"Ab", true), (b"ab\x00", false), (b"\x00AB", true), (b"q", false), (b"Q", false)]),
        (b"\\x41.", true, &[(b"a", false), (b"A", false), (b"b", false), (b"B", false), (b"ab", false), (b"AB", true), (b"aB", false), (b"x", false), (b"X", false), (b"y", false), (b"Z", false), (b"[", false), (b"7", false), (b"", false), (b"cd", false), (b"Cd", false), (b"abc", false), (b"ABC", true), (b"axC", false), (b"aa", false), (b"AA", true), (b"Ab", true), (b"ab\x00", false), (b"\x00AB", true), (b"q", false), (b"Q", false)]),
        (b"\\x41", true, &[(b"a", true), (b"A", true), (b"b", false), (b"B", false), (b"ab", true), (b"AB", true), (b"aB", true), (b"x", false), (b"X", false), (b"y", false), (b"Z", false), (b"[", false), (b"7", false), (b"", false), (b"cd", false), (b"Cd", false), (b"abc", true), (b"ABC", true), (b"axC", true), (b"aa", true), (b"AA", true), (b"Ab", true), (b"ab\x00", true), (b"\x00AB", true), (b"q", false), (b"Q", false)]),
        (b"\\A", true, &[(b"a", true), (b"A", true), (b"b", false), (b"B", false), (b"ab", true), (b"AB", true), (b"aB", true), (b"x", false), (b"X", false), (b"y", false), (b"Z", false), (b"[", false), (b"7", false), (b"", false), (b"cd", false), (b"Cd", false), (b"abc", true), (b"ABC", true), (b"axC", true), (b"aa", true), (b"AA", true), (b"Ab", true), (b"ab\x00", true), (b"\x00AB", true), (b"q", false), (b"Q", false)]),
        (b"\\x{41}", true, &[(b"a", true), (b"A", true), (b"b", false), (b"B", false), (b"ab", true), (b"AB", true), (b"aB", true), (b"x", false), (b"X", false), (b"y", false), (b"Z", false), (b"[", false), (b"7", false), (b"", false), (b"cd", false), (b"Cd", false), (b"abc", true), (b"ABC", true), (b"axC", true), (b"aa", true), (b"AA", true), (b"Ab", true), (b"ab\x00", true), (b"\x00AB", true), (b"q", false), (b"Q", false)]),
        (b"\\x41b", true, &[(b"a", false), (b"A", false), (b"b", false), (b"B", false), (b"ab", true), (b"AB", true), (b"aB", true), (b"x", false), (b"X", false), (b"y", false), (b"Z", false), (b"[", false), (b"7", false), (b"", false), (b"cd", false), (b"Cd", false), (b"abc", true), (b"ABC", true), (b"axC", false), (b"aa", false), (b"AA", false), (b"Ab", true), (b"ab\x00", true), (b"\x00AB", true), (b"q", false), (b"Q", false)]),
        (b"a\\x42", true, &[(b"a", false), (b"A", false), (b"b", false), (b"B", false), (b"ab", true), (b"AB", true), (b"aB", true), (b"x", false), (b"X", false), (b"y", false), (b"Z", false), (b"[", false), (b"7", false), (b"", false), (b"cd", false), (b"Cd", false), (b"abc", true), (b"ABC", true), (b"axC", false), (b"aa", false), (b"AA", false), (b"Ab", true), (b"ab\x00", true), (b"\x00AB", true), (b"q", false), (b"Q", false)]),
        (b"\\x41|q", true, &[(b"a", true), (b"A", true), (b"b", false), (b"B", false), (b"ab", true), (b"AB", true), (b"aB", true), (b"x", false), (b"X", false), (b"y", false), (b"Z", false), (b"[", false), (b"7", false), (b"", false), (b"cd", false), (b"Cd", false), (b"abc", true), (b"ABC", true), (b"axC", true), (b"aa", true), (b"AA", true), (b"Ab", true), (b"ab\x00", true), (b"\x00AB", true), (b"q", true), (b"Q", true)]),
        (b"^\\x41$", true, &[(b"a", true), (b"A", true), (b"b", false), (b"B", false), (b"ab", false), (b"AB", false), (b"aB", false), (b"x", false), (b"X", false), (b"y", false), (b"Z", false), (b"[", false), (b"7", false), (b"", false), (b"cd", false), (b"Cd", false), (b"abc", false), (b"ABC", false), (b"axC", false), (b"aa", false), (b"AA", false), (b"Ab", false), (b"ab\x00", false), (b"\x00AB", false), (b"q", false), (b"Q", false)]),
        (b"\\QA", true, &[(b"a", true), (b"A", true), (b"b", false), (b"B", false), (b"ab", true), (b"AB", true), (b"aB", true), (b"x", false), (b"X", false), (b"y", false), (b"Z", false), (b"[", false), (b"7", false), (b"", false), (b"cd", false), (b"Cd", false), (b"abc", true), (b"ABC", true), (b"axC", true), (b"aa", true), (b"AA", true), (b"Ab", true), (b"ab\x00", true), (b"\x00AB", true), (b"q", false), (b"Q", false)]),
        (b"a.c", true, &[(b"a", false), (b"A", false), (b"b", false), (b"B", false), (b"ab", false), (b"AB", false), (b"aB", false), (b"x", false), (b"X", false), (b"y", false), (b"Z", false), (b"[", false), (b"7", false), (b"", false), (b"cd", false), (b"Cd", false), (b"abc", true), (b"ABC", true), (b"axC", true), (b"aa", false), (b"AA", false), (b"Ab", false), (b"ab\x00", false), (b"\x00AB", false), (b"q", false), (b"Q", false)]),
        (b"\\Qab\\Ec", true, &[(b"a", false), (b"A", false), (b"b", false), (b"B", false), (b"ab", false), (b"AB", false), (b"aB", false), (b"x", false), (b"X", false), (b"y", false), (b"Z", false), (b"[", false), (b"7", false), (b"", false), (b"cd", false), (b"Cd", false), (b"abc", true), (b"ABC", true), (b"axC", false), (b"aa", false), (b"AA", false), (b"Ab", false), (b"ab\x00", false), (b"\x00AB", false), (b"q", false), (b"Q", false)]),
        (b"^ab", true, &[(b"a", false), (b"A", false), (b"b", false), (b"B", false), (b"ab", true), (b"AB", true), (b"aB", true), (b"x", false), (b"X", false), (b"y", false), (b"Z", false), (b"[", false), (b"7", false), (b"", false), (b"cd", false), (b"Cd", false), (b"abc", true), (b"ABC", true), (b"axC", false), (b"aa", false), (b"AA", false), (b"Ab", true), (b"ab\x00", true), (b"\x00AB", false), (b"q", false), (b"Q", false)]),
        (b"ab$", true, &[(b"a", false), (b"A", false), (b"b", false), (b"B", false), (b"ab", true), (b"AB", true), (b"aB", true), (b"x", false), (b"X", false), (b"y", false), (b"Z", false), (b"[", false), (b"7", false), (b"", false), (b"cd", false), (b"Cd", false), (b"abc", false), (b"ABC", false), (b"axC", false), (b"aa", false), (b"AA", false), (b"Ab", true), (b"ab\x00", false), (b"\x00AB", true), (b"q", false), (b"Q", false)]),
        (b"^ab$", true, &[(b"a", false), (b"A", false), (b"b", false), (b"B", false), (b"ab", true), (b"AB", true), (b"aB", true), (b"x", false), (b"X", false), (b"y", false), (b"Z", false), (b"[", false), (b"7", false), (b"", false), (b"cd", false), (b"Cd", false), (b"abc", false), (b"ABC", false), (b"axC", false), (b"aa", false), (b"AA", false), (b"Ab", true), (b"ab\x00", false), (b"\x00AB", false), (b"q", false), (b"Q", false)]),
        (b"\\x41+", true, &[(b"a", false), (b"A", true), (b"b", false), (b"B", false), (b"ab", false), (b"AB", true), (b"aB", false), (b"x", false), (b"X", false), (b"y", false), (b"Z", false), (b"[", false), (b"7", false), (b"", false), (b"cd", false), (b"Cd", false), (b"abc", false), (b"ABC", true), (b"axC", false), (b"aa", false), (b"AA", true), (b"Ab", true), (b"ab\x00", false), (b"\x00AB", true), (b"q", false), (b"Q", false)]),
        (b"[\\x41]", true, &[(b"a", false), (b"A", false), (b"b", false), (b"B", false), (b"ab", false), (b"AB", false), (b"aB", false), (b"x", true), (b"X", true), (b"y", false), (b"Z", false), (b"[", false), (b"7", false), (b"", false), (b"cd", false), (b"Cd", false), (b"abc", false), (b"ABC", false), (b"axC", true), (b"aa", false), (b"AA", false), (b"Ab", false), (b"ab\x00", false), (b"\x00AB", false), (b"q", false), (b"Q", false)]),
        (b"^\\x41|b", true, &[(b"a", false), (b"A", true), (b"b", true), (b"B", true), (b"ab", true), (b"AB", true), (b"aB", true), (b"x", false), (b"X", false), (b"y", false), (b"Z", false), (b"[", false), (b"7", false), (b"", false), (b"cd", false), (b"Cd", false), (b"abc", true), (b"ABC", true), (b"axC", false), (b"aa", false), (b"AA", true), (b"Ab", true), (b"ab\x00", true), (b"\x00AB", true), (b"q", false), (b"Q", false)]),
        (b"\\x41$$", true, &[(b"a", false), (b"A", true), (b"b", false), (b"B", false), (b"ab", false), (b"AB", false), (b"aB", false), (b"x", false), (b"X", false), (b"y", false), (b"Z", false), (b"[", false), (b"7", false), (b"", false), (b"cd", false), (b"Cd", false), (b"abc", false), (b"ABC", false), (b"axC", false), (b"aa", false), (b"AA", true), (b"Ab", false), (b"ab\x00", false), (b"\x00AB", false), (b"q", false), (b"Q", false)]),
        (b"a$", false, &[(b"a", true), (b"a\x00c", false), (b"a\x00", false), (b"ba", true), (b"ab", false), (b"b", false), (b"a.", false), (b"a$", false), (b"a$b", false), (b"a|b", false), (b"^a", true), (b".a", true), (b"\ta", true), (b"a\tb", false), (b"\x1b", false), (b"\x07", false), (b"\x06", false), (b"\x00a", true), (b"a\x00b", false), (b"", false)]),
        (b"^a", false, &[(b"a", true), (b"a\x00c", true), (b"a\x00", true), (b"ba", false), (b"ab", true), (b"b", false), (b"a.", true), (b"a$", true), (b"a$b", true), (b"a|b", true), (b"^a", false), (b".a", false), (b"\ta", false), (b"a\tb", true), (b"\x1b", false), (b"\x07", false), (b"\x06", false), (b"\x00a", false), (b"a\x00b", true), (b"", false)]),
        (b"^a$", false, &[(b"a", true), (b"a\x00c", false), (b"a\x00", false), (b"ba", false), (b"ab", false), (b"b", false), (b"a.", false), (b"a$", false), (b"a$b", false), (b"a|b", false), (b"^a", false), (b".a", false), (b"\ta", false), (b"a\tb", false), (b"\x1b", false), (b"\x07", false), (b"\x06", false), (b"\x00a", false), (b"a\x00b", false), (b"", false)]),
        (b"a|b", false, &[(b"a", true), (b"a\x00c", true), (b"a\x00", true), (b"ba", true), (b"ab", true), (b"b", true), (b"a.", true), (b"a$", true), (b"a$b", true), (b"a|b", true), (b"^a", true), (b".a", true), (b"\ta", true), (b"a\tb", true), (b"\x1b", false), (b"\x07", false), (b"\x06", false), (b"\x00a", true), (b"a\x00b", true), (b"", false)]),
        (b"ab$", false, &[(b"a", false), (b"a\x00c", false), (b"a\x00", false), (b"ba", false), (b"ab", true), (b"b", false), (b"a.", false), (b"a$", false), (b"a$b", false), (b"a|b", false), (b"^a", false), (b".a", false), (b"\ta", false), (b"a\tb", false), (b"\x1b", false), (b"\x07", false), (b"\x06", false), (b"\x00a", false), (b"a\x00b", false), (b"", false)]),
        (b"a\\.$", false, &[(b"a", false), (b"a\x00c", false), (b"a\x00", false), (b"ba", false), (b"ab", false), (b"b", false), (b"a.", true), (b"a$", false), (b"a$b", false), (b"a|b", false), (b"^a", false), (b".a", false), (b"\ta", false), (b"a\tb", false), (b"\x1b", false), (b"\x07", false), (b"\x06", false), (b"\x00a", false), (b"a\x00b", false), (b"", false)]),
        (b"\\x61$", false, &[(b"a", true), (b"a\x00c", false), (b"a\x00", false), (b"ba", true), (b"ab", false), (b"b", false), (b"a.", false), (b"a$", false), (b"a$b", false), (b"a|b", false), (b"^a", true), (b".a", true), (b"\ta", true), (b"a\tb", false), (b"\x1b", false), (b"\x07", false), (b"\x06", false), (b"\x00a", true), (b"a\x00b", false), (b"", false)]),
        (b"a\\$", false, &[(b"a", false), (b"a\x00c", false), (b"a\x00", false), (b"ba", false), (b"ab", false), (b"b", false), (b"a.", false), (b"a$", true), (b"a$b", true), (b"a|b", false), (b"^a", false), (b".a", false), (b"\ta", false), (b"a\tb", false), (b"\x1b", false), (b"\x07", false), (b"\x06", false), (b"\x00a", false), (b"a\x00b", false), (b"", false)]),
        (b"a$b", false, &[(b"a", false), (b"a\x00c", false), (b"a\x00", false), (b"ba", false), (b"ab", false), (b"b", false), (b"a.", false), (b"a$", false), (b"a$b", false), (b"a|b", false), (b"^a", false), (b".a", false), (b"\ta", false), (b"a\tb", false), (b"\x1b", false), (b"\x07", false), (b"\x06", false), (b"\x00a", false), (b"a\x00b", false), (b"", false)]),
        (b"^a|b", false, &[(b"a", true), (b"a\x00c", true), (b"a\x00", true), (b"ba", true), (b"ab", true), (b"b", true), (b"a.", true), (b"a$", true), (b"a$b", true), (b"a|b", true), (b"^a", false), (b".a", false), (b"\ta", false), (b"a\tb", true), (b"\x1b", false), (b"\x07", false), (b"\x06", false), (b"\x00a", false), (b"a\x00b", true), (b"", false)]),
        (b"a|b$", false, &[(b"a", true), (b"a\x00c", true), (b"a\x00", true), (b"ba", true), (b"ab", true), (b"b", true), (b"a.", true), (b"a$", true), (b"a$b", true), (b"a|b", true), (b"^a", true), (b".a", true), (b"\ta", true), (b"a\tb", true), (b"\x1b", false), (b"\x07", false), (b"\x06", false), (b"\x00a", true), (b"a\x00b", true), (b"", false)]),
        (b"a\\|b", false, &[(b"a", false), (b"a\x00c", false), (b"a\x00", false), (b"ba", false), (b"ab", false), (b"b", false), (b"a.", false), (b"a$", false), (b"a$b", false), (b"a|b", true), (b"^a", false), (b".a", false), (b"\ta", false), (b"a\tb", false), (b"\x1b", false), (b"\x07", false), (b"\x06", false), (b"\x00a", false), (b"a\x00b", false), (b"", false)]),
        (b"\\^a", false, &[(b"a", false), (b"a\x00c", false), (b"a\x00", false), (b"ba", false), (b"ab", false), (b"b", false), (b"a.", false), (b"a$", false), (b"a$b", false), (b"a|b", false), (b"^a", true), (b".a", false), (b"\ta", false), (b"a\tb", false), (b"\x1b", false), (b"\x07", false), (b"\x06", false), (b"\x00a", false), (b"a\x00b", false), (b"", false)]),
        (b"a\\x00", false, &[(b"a", false), (b"a\x00c", true), (b"a\x00", true), (b"ba", false), (b"ab", false), (b"b", false), (b"a.", false), (b"a$", false), (b"a$b", false), (b"a|b", false), (b"^a", false), (b".a", false), (b"\ta", false), (b"a\tb", false), (b"\x1b", false), (b"\x07", false), (b"\x06", false), (b"\x00a", false), (b"a\x00b", true), (b"", false)]),
        (b"a\x00", false, &[(b"a", false), (b"a\x00c", true), (b"a\x00", true), (b"ba", false), (b"ab", false), (b"b", false), (b"a.", false), (b"a$", false), (b"a$b", false), (b"a|b", false), (b"^a", false), (b".a", false), (b"\ta", false), (b"a\tb", false), (b"\x1b", false), (b"\x07", false), (b"\x06", false), (b"\x00a", false), (b"a\x00b", true), (b"", false)]),
        (b"^\\.", false, &[(b"a", false), (b"a\x00c", false), (b"a\x00", false), (b"ba", false), (b"ab", false), (b"b", false), (b"a.", false), (b"a$", false), (b"a$b", false), (b"a|b", false), (b"^a", false), (b".a", true), (b"\ta", false), (b"a\tb", false), (b"\x1b", false), (b"\x07", false), (b"\x06", false), (b"\x00a", false), (b"a\x00b", false), (b"", false)]),
        (b"\\ta", false, &[(b"a", false), (b"a\x00c", false), (b"a\x00", false), (b"ba", false), (b"ab", false), (b"b", false), (b"a.", false), (b"a$", false), (b"a$b", false), (b"a|b", false), (b"^a", false), (b".a", false), (b"\ta", true), (b"a\tb", false), (b"\x1b", false), (b"\x07", false), (b"\x06", false), (b"\x00a", false), (b"a\x00b", false), (b"", false)]),
        (b"a\\tb$", false, &[(b"a", false), (b"a\x00c", false), (b"a\x00", false), (b"ba", false), (b"ab", false), (b"b", false), (b"a.", false), (b"a$", false), (b"a$b", false), (b"a|b", false), (b"^a", false), (b".a", false), (b"\ta", false), (b"a\tb", true), (b"\x1b", false), (b"\x07", false), (b"\x06", false), (b"\x00a", false), (b"a\x00b", false), (b"", false)]),
        (b"\\e|\\a", false, &[(b"a", false), (b"a\x00c", false), (b"a\x00", false), (b"ba", false), (b"ab", false), (b"b", false), (b"a.", false), (b"a$", false), (b"a$b", false), (b"a|b", false), (b"^a", false), (b".a", false), (b"\ta", false), (b"a\tb", false), (b"\x1b", true), (b"\x07", true), (b"\x06", false), (b"\x00a", false), (b"a\x00b", false), (b"", false)]),
        (b"\\x{61}$", false, &[(b"a", true), (b"a\x00c", false), (b"a\x00", false), (b"ba", true), (b"ab", false), (b"b", false), (b"a.", false), (b"a$", false), (b"a$b", false), (b"a|b", false), (b"^a", true), (b".a", true), (b"\ta", true), (b"a\tb", false), (b"\x1b", false), (b"\x07", false), (b"\x06", false), (b"\x00a", true), (b"a\x00b", false), (b"", false)]),
        (b"\\x6", false, &[(b"a", false), (b"a\x00c", false), (b"a\x00", false), (b"ba", false), (b"ab", false), (b"b", false), (b"a.", false), (b"a$", false), (b"a$b", false), (b"a|b", false), (b"^a", false), (b".a", false), (b"\ta", false), (b"a\tb", false), (b"\x1b", false), (b"\x07", false), (b"\x06", true), (b"\x00a", false), (b"a\x00b", false), (b"", false)]),
        (b"\\x{}a", false, &[(b"a", false), (b"a\x00c", false), (b"a\x00", false), (b"ba", false), (b"ab", false), (b"b", false), (b"a.", false), (b"a$", false), (b"a$b", false), (b"a|b", false), (b"^a", false), (b".a", false), (b"\ta", false), (b"a\tb", false), (b"\x1b", false), (b"\x07", false), (b"\x06", false), (b"\x00a", true), (b"a\x00b", false), (b"", false)]),
    ];

    /// The reference's error reply for a pattern.
    #[rustfmt::skip]
    const ERRORS: &[(&[u8], &str)] = &[
        (b"(", "ERR invalid regular expression: Missing ')'"),
        (b"(a|b", "ERR invalid regular expression: Missing ')'"),
        (b"((a)", "ERR invalid regular expression: Missing ')'"),
        (b"(?:", "ERR invalid regular expression: Missing ')'"),
        (b"(?:a", "ERR invalid regular expression: Missing ')'"),
        (b"(?i)(", "ERR invalid regular expression: Missing ')'"),
        (b"(\\Qa)\\Eb", "ERR invalid regular expression: Missing ')'"),
        (b"a(b(c)", "ERR invalid regular expression: Missing ')'"),
        (b"[", "ERR invalid regular expression: Missing ']'"),
        (b"[a-", "ERR invalid regular expression: Missing ']'"),
        (b"[a", "ERR invalid regular expression: Missing ']'"),
        (b"[]", "ERR invalid regular expression: Missing ']'"),
        (b"[^]", "ERR invalid regular expression: Missing ']'"),
        (b"[^", "ERR invalid regular expression: Missing ']'"),
        (b"[[:alpha:]", "ERR invalid regular expression: Missing ']'"),
        (b"[a-c][", "ERR invalid regular expression: Missing ']'"),
        (b"[[:alpha:][", "ERR invalid regular expression: Missing ']'"),
        (b"[[:alpha:]$", "ERR invalid regular expression: Missing ']'"),
        (b"{", "ERR invalid regular expression: Missing '}'"),
        (b"a{", "ERR invalid regular expression: Missing '}'"),
        (b"a{2", "ERR invalid regular expression: Missing '}'"),
        (b"a{1", "ERR invalid regular expression: Missing '}'"),
        (b"a{,", "ERR invalid regular expression: Missing '}'"),
        (b"a{1,", "ERR invalid regular expression: Missing '}'"),
        (b"a{1,2", "ERR invalid regular expression: Missing '}'"),
        (b"){", "ERR invalid regular expression: Missing '}'"),
        (b"\\x{", "ERR invalid regular expression: Missing '}'"),
        (b"\\x{4", "ERR invalid regular expression: Missing '}'"),
        (b"\\x{g}", "ERR invalid regular expression: Missing '}'"),
        (b"\\x{000000041}", "ERR invalid regular expression: Missing '}'"),
        (b"a{2,1}", "ERR invalid regular expression: Invalid contents of {}"),
        (b"a{3,2}", "ERR invalid regular expression: Invalid contents of {}"),
        (b"a{3,2", "ERR invalid regular expression: Invalid contents of {}"),
        (b"a{300,2}", "ERR invalid regular expression: Invalid contents of {}"),
        (b"a{x}", "ERR invalid regular expression: Invalid contents of {}"),
        (b"a{1,x}", "ERR invalid regular expression: Invalid contents of {}"),
        (b"a{}", "ERR invalid regular expression: Invalid contents of {}"),
        (b"a{ 1}", "ERR invalid regular expression: Invalid contents of {}"),
        (b"a{  1}", "ERR invalid regular expression: Invalid contents of {}"),
        (b"a{1x}", "ERR invalid regular expression: Invalid contents of {}"),
        (b"a{1,2,3}", "ERR invalid regular expression: Invalid contents of {}"),
        (b"a{1 ,2}", "ERR invalid regular expression: Invalid contents of {}"),
        (b"a{1, 2}", "ERR invalid regular expression: Invalid contents of {}"),
        (b"a{ ,2}", "ERR invalid regular expression: Invalid contents of {}"),
        (b"a{1 ", "ERR invalid regular expression: Invalid contents of {}"),
        (b"a{ ", "ERR invalid regular expression: Invalid contents of {}"),
        (b"\\p{L}", "ERR invalid regular expression: Invalid contents of {}"),
        (b"a{256}", "ERR invalid regular expression: Maximum repetition in {} larger than 255"),
        (b"a{256", "ERR invalid regular expression: Maximum repetition in {} larger than 255"),
        (b"a{1,300}", "ERR invalid regular expression: Maximum repetition in {} larger than 255"),
        (b"a{2,300", "ERR invalid regular expression: Maximum repetition in {} larger than 255"),
        (b"a{256,}", "ERR invalid regular expression: Maximum repetition in {} larger than 255"),
        (b"a{2147483648}", "ERR invalid regular expression: Maximum repetition in {} larger than 255"),
        (b"a{99999999999}", "ERR invalid regular expression: Maximum repetition in {} larger than 255"),
        (b"a**", "ERR invalid regular expression: Invalid use of repetition operators"),
        (b"a+*", "ERR invalid regular expression: Invalid use of repetition operators"),
        (b"a?*", "ERR invalid regular expression: Invalid use of repetition operators"),
        (b"a?+", "ERR invalid regular expression: Invalid use of repetition operators"),
        (b"a{2}*", "ERR invalid regular expression: Invalid use of repetition operators"),
        (b"a{2}+", "ERR invalid regular expression: Invalid use of repetition operators"),
        (b"a{1}*", "ERR invalid regular expression: Invalid use of repetition operators"),
        (b"a{1,}*", "ERR invalid regular expression: Invalid use of repetition operators"),
        (b"a*+", "ERR invalid regular expression: Invalid use of repetition operators"),
        (b"a++", "ERR invalid regular expression: Invalid use of repetition operators"),
        (b"\\", "ERR invalid regular expression: Trailing backslash"),
        (b"a\\", "ERR invalid regular expression: Trailing backslash"),
        (b"(a)\\", "ERR invalid regular expression: Trailing backslash"),
        (b"[[:foo:]]", "ERR invalid regular expression: Unknown character class name"),
        (b"[[:ALPHA:]]", "ERR invalid regular expression: Unknown character class name"),
        (b"[[:blank:]]", "ERR invalid regular expression: Unknown character class name"),
        (b"[[:word:]]", "ERR invalid regular expression: Unknown character class name"),
        (b"[[:ascii:]]", "ERR invalid regular expression: Unknown character class name"),
        (b"[[::]]", "ERR invalid regular expression: Unknown character class name"),
        (b"[[:a:]", "ERR invalid regular expression: Unknown character class name"),
        (b"[x[:a", "ERR invalid regular expression: Unknown character class name"),
        (b"[[:alpha", "ERR invalid regular expression: Unknown character class name"),
        (b"[[:", "ERR invalid regular expression: Unknown character class name"),
        (b"[[:al:pha:]]", "ERR invalid regular expression: Unknown character class name"),
        (b"[[:<:]]w", "ERR invalid regular expression: Unknown character class name"),
        (b"[[.a.]]", "ERR invalid regular expression: Unknown collating element"),
        (b"[[=a=]]", "ERR invalid regular expression: Unknown collating element"),
        (b"[[.", "ERR invalid regular expression: Unknown collating element"),
        (b"[[=", "ERR invalid regular expression: Unknown collating element"),
        (b"[[.]", "ERR invalid regular expression: Unknown collating element"),
        (b"[a[.b.]]", "ERR invalid regular expression: Unknown collating element"),
        (b"[a-c-e]", "ERR invalid regular expression: Invalid character range"),
        (b"[z-a]", "ERR invalid regular expression: Invalid character range"),
        (b"[b-a]", "ERR invalid regular expression: Invalid character range"),
        (b"[a--]", "ERR invalid regular expression: Invalid character range"),
        (b"[a-\\]", "ERR invalid regular expression: Invalid character range"),
        (b"[a[:digit:]-z]", "ERR invalid regular expression: Invalid character range"),
        (b"[[:digit:]-z]", "ERR invalid regular expression: Invalid character range"),
        (b"[\x80-\x7f]", "ERR invalid regular expression: Invalid character range"),
        (b"(?s)", "ERR invalid regular expression: Invalid regexp"),
        (b"(?m)", "ERR invalid regular expression: Invalid regexp"),
        (b"(?x)", "ERR invalid regular expression: Invalid regexp"),
        (b"(?z)", "ERR invalid regular expression: Invalid regexp"),
        (b"(?=a)", "ERR invalid regular expression: Invalid regexp"),
        (b"(?!a)", "ERR invalid regular expression: Invalid regexp"),
        (b"(?<name>a)", "ERR invalid regular expression: Invalid regexp"),
        (b"(?P<n>a)", "ERR invalid regular expression: Invalid regexp"),
        (b"(?<=a)p", "ERR invalid regular expression: Invalid regexp"),
        (b"(?<!a)p", "ERR invalid regular expression: Invalid regexp"),
        (b"(?>a)", "ERR invalid regular expression: Invalid regexp"),
        (b"(?i", "ERR invalid regular expression: Invalid regexp"),
        (b"(?", "ERR invalid regular expression: Invalid regexp"),
        (b"(?^)", "ERR invalid regular expression: Invalid regexp"),
        (b"(?#x", "ERR invalid regular expression: Invalid regexp"),
        (b"\\1", "ERR invalid regular expression: Invalid back reference"),
        (b"\\8", "ERR invalid regular expression: Invalid back reference"),
        (b"\\9", "ERR invalid regular expression: Invalid back reference"),
        (b"\\101", "ERR invalid regular expression: Invalid back reference"),
        (b"(a)\\2", "ERR invalid regular expression: Invalid back reference"),
        (b"(a)(?:b)\\2", "ERR invalid regular expression: Invalid back reference"),
        (b"(a)\\1", "ERR regular expression backreferences are not supported"),
        (b"(a)\\0", "ERR regular expression backreferences are not supported"),
        (b"\\0", "ERR regular expression backreferences are not supported"),
        (b"()\\1", "ERR regular expression backreferences are not supported"),
        (b"(abc)\\1", "ERR regular expression backreferences are not supported"),
        (b"(a)(b)(c)\\3", "ERR regular expression backreferences are not supported"),
        (b"(a)\\1(", "ERR invalid regular expression: Missing ')'"),
        (b"(a)\\1[", "ERR invalid regular expression: Missing ']'"),
    ];
}
