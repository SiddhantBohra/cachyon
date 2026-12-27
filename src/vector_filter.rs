//! The expressions of `VSIM ... FILTER`: compiled once, then run against
//! the attributes (a JSON object) of each candidate element.
//!
//! Everything here follows the reference (Redis 8.12.2, `expr.c` of the
//! `vectorset` module) as it answers, quirks included, because a filter
//! decides which elements a reply holds:
//!
//! * A run of letters and operator characters is read as one word and the
//!   longest operator that starts it is taken, so `not(1)`, `1in[1]` and
//!   `.a==1and.b` work, `null==null` is no expression at all, and `.a!!=1`
//!   is `(!.a) != 1`.
//! * An operator is checked for its operands only when it is moved to the
//!   output, so `1 !` is `!1`, and `not not 1` is refused while
//!   `not (not 1)` is fine.
//! * `<`, `>` and arithmetic see every value as a number (a string that is
//!   not one counts as 0, so `"a" < "b"` is false); `==` compares two
//!   strings as bytes and anything else as numbers, except that null
//!   equals only null; `in` looks for an element of a list, or for a
//!   string inside a string.
//! * A string in an expression is taken as written, backslashes included;
//!   a string in the attributes has its JSON escapes resolved.
//! * The attributes are read only as far as the field that is asked for,
//!   and only if a field is asked for: what comes after it need not be
//!   JSON at all. An element whose attributes lack a field the expression
//!   names does not pass, whatever the rest of the expression says.

use crate::lua::number::strtod;

/// An operator.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Op {
    Open,
    Close,
    Not,
    Pow,
    Mul,
    Div,
    Mod,
    Add,
    Sub,
    Gt,
    Gte,
    Lt,
    Lte,
    Eq,
    Neq,
    In,
    And,
    Or,
}

/// The operators as they are written, with how tightly each binds.
const OPERATORS: &[(&[u8], Op, u8)] = &[
    (b"(", Op::Open, 7),
    (b")", Op::Close, 7),
    (b"!", Op::Not, 6),
    (b"not", Op::Not, 6),
    (b"**", Op::Pow, 5),
    (b"*", Op::Mul, 4),
    (b"/", Op::Div, 4),
    (b"%", Op::Mod, 4),
    (b"+", Op::Add, 3),
    (b"-", Op::Sub, 3),
    (b">", Op::Gt, 2),
    (b">=", Op::Gte, 2),
    (b"<", Op::Lt, 2),
    (b"<=", Op::Lte, 2),
    (b"==", Op::Eq, 2),
    (b"!=", Op::Neq, 2),
    (b"in", Op::In, 2),
    (b"and", Op::And, 1),
    (b"&&", Op::And, 1),
    (b"or", Op::Or, 0),
    (b"||", Op::Or, 0),
];

/// The characters, besides letters, that a word of operators is made of.
const OPERATOR_CHARS: &[u8] = b"+-*%/!()<>=|&";

/// A value: of a literal, of a field, or of a part of the expression.
#[derive(Debug, Clone, PartialEq)]
enum Value {
    Number(f64),
    Text(Vec<u8>),
    List(Vec<Value>),
    Null,
}

#[derive(Debug, Clone, PartialEq)]
enum Token {
    Value(Value),
    /// A field of the attributes, by name.
    Field(Vec<u8>),
    Op(Op, u8),
}

/// A compiled expression: its values and operators in the order a stack
/// machine runs them.
#[derive(Debug, Clone, PartialEq)]
pub struct Filter {
    program: Vec<Token>,
}

fn is_space(c: u8) -> bool {
    matches!(c, b' ' | b'\t' | b'\n' | 11 | 12 | b'\r')
}

fn is_field_char(c: u8) -> bool {
    c.is_ascii_alphanumeric() || c == b'_' || c == b'-'
}

/// The number that starts at `at`: an optional minus, then digits, dots
/// and `e`s, all of which must make a number. Returns it and where it ends,
/// or where the error is.
fn number_at(text: &[u8], at: usize) -> Result<(f64, usize), usize> {
    let mut end = at;
    if text.get(end) == Some(&b'-') {
        end += 1;
    }
    while text.get(end).is_some_and(|c| c.is_ascii_digit() || matches!(c, b'.' | b'e' | b'E')) {
        end += 1;
    }
    let (value, used) = strtod(&text[at..end]);
    if used == 0 || used != end - at {
        return Err(end);
    }
    Ok((value, end))
}

/// The string that starts with the quote at `at`: its bytes as written,
/// and where it ends.
fn string_at(text: &[u8], at: usize) -> Result<(Vec<u8>, usize), usize> {
    let quote = text[at];
    let mut end = at + 1;
    loop {
        match text.get(end) {
            None => return Err(text.len()),
            Some(b'\\') if end + 1 < text.len() => end += 2,
            Some(&c) if c == quote => return Ok((text[at + 1..end].to_vec(), end + 1)),
            Some(_) => end += 1,
        }
    }
}

/// The list that starts with the `[` at `at`: numbers and strings between
/// commas.
fn list_at(text: &[u8], at: usize) -> Result<(Vec<Value>, usize), usize> {
    let mut items = Vec::new();
    let mut p = at + 1;
    let skip = |mut p: usize| {
        while text.get(p).is_some_and(|&c| is_space(c)) {
            p += 1;
        }
        p
    };
    loop {
        p = skip(p);
        match text.get(p) {
            None => return Err(text.len()),
            Some(b']') => return Ok((items, p + 1)),
            Some(b'"' | b'\'') => {
                let (value, end) = string_at(text, p)?;
                items.push(Value::Text(value));
                p = end;
            }
            Some(&c) if c.is_ascii_digit() || c == b'-' => {
                let (value, end) = number_at(text, p)?;
                items.push(Value::Number(value));
                p = end;
            }
            Some(_) => return Err(p),
        }
        p = skip(p);
        match text.get(p) {
            None => return Err(text.len()),
            Some(b',') => p += 1,
            Some(b']') => return Ok((items, p + 1)),
            Some(_) => return Err(p),
        }
    }
}

fn tokenize(text: &[u8]) -> Result<Vec<Token>, usize> {
    let mut tokens: Vec<Token> = Vec::new();
    let mut p = 0;
    loop {
        while text.get(p).is_some_and(|&c| is_space(c)) {
            p += 1;
        }
        let Some(&c) = text.get(p) else {
            return Ok(tokens);
        };
        // A minus is the sign of a number unless something to subtract
        // from comes before it.
        let after_value = matches!(tokens.last(), Some(Token::Value(_) | Token::Field(_) | Token::Op(Op::Close, _)));
        let negative = c == b'-' && text.get(p + 1).is_some_and(u8::is_ascii_digit) && !after_value;
        if c.is_ascii_digit() || negative {
            let (value, end) = number_at(text, p)?;
            tokens.push(Token::Value(Value::Number(value)));
            p = end;
        } else if c == b'"' || c == b'\'' {
            let (value, end) = string_at(text, p)?;
            tokens.push(Token::Value(Value::Text(value)));
            p = end;
        } else if c == b'.' && text.get(p + 1).is_none_or(|&next| is_field_char(next)) {
            let mut end = p + 1;
            while text.get(end).is_some_and(|&c| is_field_char(c)) {
                end += 1;
            }
            tokens.push(Token::Field(text[p + 1..end].to_vec()));
            p = end;
        } else if c == b'[' {
            let (items, end) = list_at(text, p)?;
            tokens.push(Token::Value(Value::List(items)));
            p = end;
        } else if c.is_ascii_alphabetic() || OPERATOR_CHARS.contains(&c) {
            let mut end = p;
            while text.get(end).is_some_and(|c| c.is_ascii_alphabetic() || OPERATOR_CHARS.contains(c)) {
                end += 1;
            }
            let word = &text[p..end];
            if word == b"null" {
                tokens.push(Token::Value(Value::Null));
                p = end;
                continue;
            }
            let best = OPERATORS
                .iter()
                .filter(|(name, _, _)| word.starts_with(name))
                .max_by_key(|(name, _, _)| name.len());
            let Some(&(name, op, precedence)) = best else {
                return Err(end);
            };
            tokens.push(Token::Op(op, precedence));
            p += name.len();
        } else {
            return Err(p);
        }
    }
}

impl Filter {
    /// Compile `text`. An error is where in `text` the reference's message
    /// starts quoting it; one at or past the end quotes all of it, like an
    /// error that has no place of its own ([`Filter::quoted`]).
    pub fn compile(text: &[u8]) -> Result<Filter, usize> {
        // The reference reads the expression as a C string.
        let text = text.split(|&c| c == 0).next().unwrap_or(text);
        let tokens = tokenize(text)?;
        let mut program = Vec::with_capacity(tokens.len());
        let mut waiting: Vec<(Op, u8)> = Vec::new();
        // The values the program would have on its stack so far.
        let mut depth = 0usize;
        let emit = |program: &mut Vec<Token>, op: Op, precedence: u8, depth: &mut usize| -> Result<(), usize> {
            let operands = if op == Op::Not { 1 } else { 2 };
            if *depth < operands {
                return Err(0);
            }
            *depth = *depth - operands + 1;
            program.push(Token::Op(op, precedence));
            Ok(())
        };
        for token in tokens {
            match token {
                Token::Op(Op::Open, precedence) => waiting.push((Op::Open, precedence)),
                Token::Op(Op::Close, _) => loop {
                    match waiting.pop() {
                        None => return Err(0),
                        Some((Op::Open, _)) => break,
                        Some((op, precedence)) => emit(&mut program, op, precedence, &mut depth)?,
                    }
                },
                Token::Op(op, precedence) => {
                    while let Some(&(top, top_precedence)) = waiting.last() {
                        // `**` groups from the right.
                        let stays = top == Op::Open
                            || top_precedence < precedence
                            || (top_precedence == precedence && op == Op::Pow);
                        if stays {
                            break;
                        }
                        waiting.pop();
                        emit(&mut program, top, top_precedence, &mut depth)?;
                    }
                    waiting.push((op, precedence));
                }
                value => {
                    program.push(value);
                    depth += 1;
                }
            }
        }
        while let Some((op, precedence)) = waiting.pop() {
            if op == Op::Open {
                return Err(0);
            }
            emit(&mut program, op, precedence, &mut depth)?;
        }
        if depth != 1 {
            return Err(0);
        }
        Ok(Filter { program })
    }

    /// The part of `text` an error at `at` is reported with.
    pub fn quoted(text: &[u8], at: usize) -> &[u8] {
        let text = text.split(|&c| c == 0).next().unwrap_or(text);
        if at >= text.len() {
            text
        } else {
            &text[at..]
        }
    }

    /// Whether an element with the attributes `json` passes. One without
    /// attributes passes nothing.
    pub fn matches(&self, json: Option<&[u8]>) -> bool {
        let Some(json) = json else {
            return false;
        };
        let mut stack: Vec<Value> = Vec::with_capacity(8);
        for token in &self.program {
            match token {
                Token::Value(value) => stack.push(value.clone()),
                Token::Field(name) => match field(json, name) {
                    Some(value) => stack.push(value),
                    None => return false,
                },
                Token::Op(op, _) => {
                    let Some(b) = stack.pop() else {
                        return false;
                    };
                    if *op == Op::Not {
                        stack.push(truth(!b.is_true()));
                        continue;
                    }
                    let Some(a) = stack.pop() else {
                        return false;
                    };
                    let (x, y) = (a.number(), b.number());
                    stack.push(match op {
                        Op::Pow => Value::Number(x.powf(y)),
                        Op::Mul => Value::Number(x * y),
                        Op::Div => Value::Number(x / y),
                        Op::Mod => Value::Number(x % y),
                        Op::Add => Value::Number(x + y),
                        Op::Sub => Value::Number(x - y),
                        Op::Gt => truth(x > y),
                        Op::Gte => truth(x >= y),
                        Op::Lt => truth(x < y),
                        Op::Lte => truth(x <= y),
                        Op::Eq => truth(a.equals(&b)),
                        Op::Neq => truth(!a.equals(&b)),
                        Op::In => truth(a.is_in(&b)),
                        Op::And => truth(a.is_true() && b.is_true()),
                        Op::Or => truth(a.is_true() || b.is_true()),
                        Op::Not | Op::Open | Op::Close => return false,
                    });
                }
            }
        }
        stack.pop().is_some_and(|result| result.is_true())
    }
}

fn truth(yes: bool) -> Value {
    Value::Number(if yes { 1.0 } else { 0.0 })
}

impl Value {
    /// This value as a number: a string that is a number (all of it, after
    /// leading blanks) is that number, anything else that is not a number
    /// is 0.
    fn number(&self) -> f64 {
        match self {
            Value::Number(n) => *n,
            Value::Text(text) => {
                // As a C string.
                let text = text.split(|&c| c == 0).next().unwrap_or(text);
                match strtod(text) {
                    (value, used) if used == text.len() && used > 0 => value,
                    _ => 0.0,
                }
            }
            Value::List(_) | Value::Null => 0.0,
        }
    }

    fn is_true(&self) -> bool {
        match self {
            Value::Number(n) => *n != 0.0,
            Value::Text(text) => !text.is_empty(),
            Value::List(_) => true,
            Value::Null => false,
        }
    }

    fn equals(&self, other: &Value) -> bool {
        match (self, other) {
            (Value::Text(a), Value::Text(b)) => a == b,
            (Value::Number(a), Value::Number(b)) => a == b,
            (Value::Null, other) | (other, Value::Null) => *other == Value::Null,
            (a, b) => a.number() == b.number(),
        }
    }

    fn is_in(&self, other: &Value) -> bool {
        match (self, other) {
            (item, Value::List(items)) => items.iter().any(|other| item.equals(other)),
            (Value::Text(needle), Value::Text(hay)) => {
                needle.is_empty() || hay.windows(needle.len()).any(|window| window == needle.as_slice())
            }
            _ => false,
        }
    }
}

// ---------------------------------------------------------------------------
// The attributes
// ---------------------------------------------------------------------------

/// How many arrays a value may be inside of.
const MAX_DEPTH: usize = 1000;

/// A reader of JSON that goes no further than it must.
struct Json<'a> {
    text: &'a [u8],
    p: usize,
}

impl Json<'_> {
    fn peek(&self) -> Option<u8> {
        self.text.get(self.p).copied()
    }

    fn skip_space(&mut self) {
        while self.peek().is_some_and(is_space) {
            self.p += 1;
        }
    }

    /// Step over the string that starts here; false if it does not end.
    fn skip_string(&mut self) -> bool {
        self.p += 1;
        loop {
            match self.peek() {
                None => return false,
                Some(b'\\') => {
                    if self.p + 1 >= self.text.len() {
                        return false;
                    }
                    self.p += 2;
                }
                Some(b'"') => {
                    self.p += 1;
                    return true;
                }
                Some(_) => self.p += 1,
            }
        }
    }

    /// Step over the object or array that starts here, counting only its
    /// own kind of bracket and stepping over strings.
    fn skip_bracketed(&mut self, open: u8, close: u8) -> bool {
        let mut depth = 1;
        self.p += 1;
        while depth > 0 {
            match self.peek() {
                None => return false,
                Some(b'"') => {
                    if !self.skip_string() {
                        return false;
                    }
                    continue;
                }
                Some(c) if c == open => depth += 1,
                Some(c) if c == close => depth -= 1,
                Some(_) => {}
            }
            self.p += 1;
        }
        true
    }

    fn skip_literal(&mut self, word: &[u8]) -> bool {
        if self.text[self.p..].starts_with(word) {
            self.p += word.len();
            true
        } else {
            false
        }
    }

    fn skip_number(&mut self) {
        while self.peek().is_some_and(|c| c.is_ascii_digit() || matches!(c, b'-' | b'+' | b'.' | b'e' | b'E')) {
            self.p += 1;
        }
    }

    /// Step over the value that starts here.
    fn skip_value(&mut self) -> bool {
        self.skip_space();
        match self.peek() {
            Some(b'"') => self.skip_string(),
            Some(b'{') => self.skip_bracketed(b'{', b'}'),
            Some(b'[') => self.skip_bracketed(b'[', b']'),
            Some(b't') => self.skip_literal(b"true"),
            Some(b'f') => self.skip_literal(b"false"),
            Some(b'n') => self.skip_literal(b"null"),
            // Anything made of the characters of numbers, be it a number
            // or not.
            Some(c) if c.is_ascii_digit() || matches!(c, b'-' | b'+' | b'.' | b'e' | b'E') => {
                self.skip_number();
                true
            }
            _ => false,
        }
    }

    /// The string that starts here, its escapes resolved: `\n`, `\r` and
    /// `\t` are those characters, and a backslash before anything else,
    /// the `u` of `\u0041` included, stands for that character.
    fn string(&mut self) -> Option<Vec<u8>> {
        let mut out = Vec::new();
        self.p += 1;
        loop {
            match self.peek()? {
                b'"' => {
                    self.p += 1;
                    return Some(out);
                }
                b'\\' => {
                    let escaped = *self.text.get(self.p + 1)?;
                    self.p += 2;
                    match escaped {
                        b'n' => out.push(b'\n'),
                        b'r' => out.push(b'\r'),
                        b't' => out.push(b'\t'),
                        other => out.push(other),
                    }
                }
                c => {
                    out.push(c);
                    self.p += 1;
                }
            }
        }
    }

    /// The number that starts here: all of a run of the characters numbers
    /// are made of.
    fn number(&mut self) -> Option<f64> {
        let start = self.p;
        self.skip_number();
        let (value, used) = strtod(&self.text[start..self.p]);
        (used > 0 && used == self.p - start).then_some(value)
    }

    /// True, false or null, which must end where a value may end.
    fn literal(&mut self, word: &[u8], value: Value) -> Option<Value> {
        if !self.skip_literal(word) {
            return None;
        }
        match self.peek() {
            None | Some(b',' | b']' | b'}') => Some(value),
            Some(c) if is_space(c) => Some(value),
            Some(_) => None,
        }
    }

    /// The value that starts here: a string, a number, true (1), false
    /// (0), null, or an array of those, however deep. An object is not a
    /// value.
    fn value(&mut self) -> Option<Value> {
        // The arrays that are open, the outermost first.
        let mut open: Vec<Vec<Value>> = Vec::new();
        loop {
            // The reference gives up on a value this deep in arrays.
            if open.len() >= MAX_DEPTH {
                return None;
            }
            self.skip_space();
            let mut value = match self.peek()? {
                b'"' => self.string().map(Value::Text)?,
                b'[' => {
                    self.p += 1;
                    self.skip_space();
                    if self.peek()? != b']' {
                        open.push(Vec::new());
                        continue;
                    }
                    self.p += 1;
                    Value::List(Vec::new())
                }
                b't' => self.literal(b"true", Value::Number(1.0))?,
                b'f' => self.literal(b"false", Value::Number(0.0))?,
                b'n' => self.literal(b"null", Value::Null)?,
                c if c.is_ascii_digit() || c == b'-' || c == b'+' => self.number().map(Value::Number)?,
                _ => return None,
            };
            // The value ends every array that closes after it.
            loop {
                let Some(items) = open.last_mut() else {
                    return Some(value);
                };
                items.push(value);
                self.skip_space();
                match self.peek()? {
                    b',' => {
                        self.p += 1;
                        break;
                    }
                    b']' => {
                        self.p += 1;
                        value = Value::List(open.pop()?);
                    }
                    _ => return None,
                }
            }
        }
    }
}

/// The value of the top-level field `name` of the object `json`, if there
/// is one that can be a value. The first field of that name counts, and
/// nothing after it is looked at.
fn field(json: &[u8], name: &[u8]) -> Option<Value> {
    let mut json = Json { text: json, p: 0 };
    json.skip_space();
    if json.peek()? != b'{' {
        return None;
    }
    json.p += 1;
    loop {
        json.skip_space();
        if json.peek()? != b'"' {
            return None;
        }
        let start = json.p + 1;
        if !json.skip_string() {
            return None;
        }
        let key = &json.text[start..json.p - 1];
        json.skip_space();
        if json.peek()? != b':' {
            return None;
        }
        json.p += 1;
        if key == name {
            // A field without a name is never found.
            return if name.is_empty() { None } else { json.value() };
        }
        if !json.skip_value() {
            return None;
        }
        json.skip_space();
        if json.peek()? != b',' {
            return None;
        }
        json.p += 1;
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    const ATTRS: &str = r#"{"n":5,"s":"abc","b":true,"f":false,"z":null,"a":[1,2,"x"],"o":{"k":1},"neg":-2.5,"str5":"5","empty":""}"#;

    fn passes(expression: &str) -> bool {
        Filter::compile(expression.as_bytes())
            .unwrap_or_else(|at| panic!("{expression}: error at {at}"))
            .matches(Some(ATTRS.as_bytes()))
    }

    fn near(expression: &str) -> String {
        let at = Filter::compile(expression.as_bytes()).expect_err(expression);
        String::from_utf8_lossy(Filter::quoted(expression.as_bytes(), at)).into_owned()
    }

    /// Each as Redis 8.12.2 answers it.
    #[test]
    fn expressions_pass_as_in_the_reference() {
        for yes in [
            ".n == 5", ".n==5", ".n > 4", ".n >= 5", ".n == 5 and .s == \"abc\"", ".n == 7 || .s == 'abc'",
            "!(.n == 5) or 1", ".s", ".b", ".a", ".z == null", ".b == 1", ".f == 0", ".n in [1,5,7]",
            "\"b\" in .s", ".s in \"xabcx\"", "2 in .a", "\"x\" in .a", ".str5 == 5", ".n == \"5\"",
            ".n % 2 == 1", ".n ** 2 == 25", "2 ** 3 ** 2 == 512", ".neg == -2.5", "\"10\" > \"9\"", ".s + 1",
            "1 < 2 < 3", "1 or 0 and 0", "!0 == 1", "1 / 0", "0 / 0", "5 % 0", ".z or 1", ".z != 0",
            "not null", "[1,2] == [3]", "[1] + 1 == 1", "\"\" in \"abc\"", "\"1.0\" in [1]", "\" 5\" == 5",
            "\"0x10\" == 16", "\"abc\" == 0", "\"0\" and 1", "(0 or 5) == 1", ".n -1", ".n - -1 == 6",
            ".n --1 == 6", ".n +-1", ".n !!= 5", ".n and1", "1in[1]", "() 1", "(2)-1", "-2 ** 2 == 4",
            "[1,2,]", "[ 1 , 2 ]", "1E3 == 1000", "1. == 1", "not(0)", "1 + not 0 == 2", "2**-1 == 0.5",
            "null -1", "\"a\"-1", "[]", "not .empty", ".empty == 0",
        ] {
            assert!(passes(yes), "{yes}");
        }
        for no in [
            ".n != 5", "not .n == 5", ".f", ".z", ".o", ".missing", ".missing or 1", "1 or .missing", ".empty",
            ".z == 0", ".a == 1", ".n in [1, 2]", "\"x\" in .s", "\"a\" < \"b\"", ".s > 1", "3 > 2 > 1",
            "not 0 and 0", "0 / 0 == 0 / 0", "null == 0", "null == \"\"", "null", "[1] in [1]", "1 in 1",
            "1 in \"123\"", "\"5 \" == 5", "\"5x\" == 5", "\"1\" == \"1.0\"", "\"\" and 1", "-0", "1 !",
            "1 not", ".n-1 == 4", ".5 == 0.5", ".", "1 -1", "(1)-1", ".n notin [1]", "1 in1", "not []",
            ".n in .a", "\"a\\\"b\" == 'a\"b'", "1 and not 1", ".o == .o", ".n in 5",
        ] {
            assert!(!passes(no), "{no}");
        }
        // An element without attributes passes nothing.
        assert!(!Filter::compile(b"1").unwrap().matches(None));
        assert!(Filter::compile(b"1").unwrap().matches(Some(b"garbage")));
    }

    #[test]
    fn errors_are_quoted_as_in_the_reference() {
        for (expression, quoted) in [
            (".n = 5", " 5"),
            (".n === 5", " 5"),
            (".n & 1", " 1"),
            (".n == 5 AND .n == 5", " .n == 5"),
            ("0x10 == 16", "10 == 16"),
            ("1_0", "_0"),
            (".s == abc", ".s == abc"),
            ("-.n == -5", "-.n == -5"),
            ("(.n == 5", "(.n == 5"),
            ("()", "()"),
            (".n in [.n]", ".n]"),
            ("1 in [1,", "1 in [1,"),
            ("[1,2] in [[1,2]]", "[1,2]]"),
            ("1 * * 1 AND x", " x"),
            ("true and 1", " and 1"),
            ("1 abc", "1 abc"),
            ("1.2.3 == 1.2", " == 1.2"),
            ("1e-3 == 0.001", "-3 == 0.001"),
            (".a$", "$"),
            (".é == 1", ".é == 1"),
            (".n é", "é"),
            ("(.)", ".)"),
            ("[1 2]", "2]"),
            ("[- 1]", " 1]"),
            ("[null]", "null]"),
            ("(null) == null", " == null"),
            ("null==null", "null==null"),
            ("not not 1", "not not 1"),
            ("1 inn [1]", " [1]"),
            ("1 == \"abc", "1 == \"abc"),
            ("", ""),
            (" ", " "),
            ("1 ]", "]"),
            ("! = ", " "),
        ] {
            assert_eq!(near(expression), quoted, "{expression}");
        }
    }

    #[test]
    fn attributes_are_read_as_in_the_reference() {
        let n = |json: &str| field(json.as_bytes(), b"n");
        let five = Some(Value::Number(5.0));
        for json in [
            r#"{"n":5}"#, r#"{ "n" : 5 }"#, r#"{"n":5,}"#, r#"{"n":5"#, r#"{"n":5 x"#, r#"{"n":5x"#, r#"{"n":5:"#, r#"{"x":.5,"n":5}"#, r#"{"x":e,"n":5}"#, r#"{"x":..,"n":5}"#, r#"{"x":[1,{"n":9}],"n":5}"#,
            r#"{"n":5,"n":6}"#, r#"{"x":1e,"n":5}"#, r#"{"x":-,"n":5}"#, r#"{"n":+5}"#, r#"{"n":05}"#, r#"{"n":5.}"#,
            " {\"n\":5}", r#"{"n":5}trailing"#, r#"{"n":5x}"#, r#"{"a":"}","n":5}"#, r#"{"a":"\"","n":5}"#,
            r#"{"a":{"b":{"c":[1,2,{"d":"}"}]}},"n":5}"#,
        ] {
            assert_eq!(n(json), five, "{json}");
        }
        for json in [
            r#"{"x":bad,"n":5}"#, r#"{"x":"un,"n":5}"#, r#"{"x":1 "n":5}"#, r#"{"x":1,,"n":5}"#, r#"{"x":tru,"n":5}"#,
            r#"{"x":truex,"n":5}"#, r#"{"x":[1,2,"n":5}"#, r#"{"n":.5e1}"#, r#"{"n":{}}"#, r#"{"\u006e":5}"#,
            "{'n':5}", "{n:5}", r#"[{"n":5}]"#, "5", "{}", "", r#"{"n" 5}"#, r#"{"n":}"#, r#"{"n":inf}"#,
            r#"{"n":- 5}"#, r#"{"n":[1,{"a":1}]}"#, r#"{"N":5}"#, r#"{"n":5.5.5}"#, r#"{"x":,"n":5}"#, r#"{"x":x,"n":5}"#, r#"{"n":5e}"#, r#"{"n":5-3}"#,
            r#"{"n":truex}"#, r#"{"n":true5}"#, r#"{"n":null_}"#, r#"{"n":false"}"#, r#"{"n":[1,]}"#, r#"{"n":[,1]}"#,
            r#"{"n":[1 2]}"#, r#"{"n":[true5]}"#,
        ] {
            assert_eq!(n(json), None, "{json}");
        }
        assert_eq!(n(r#"{"n":0x5}"#), Some(Value::Number(0.0)));
        assert_eq!(n(r#"{"n":"5\n"}"#), Some(Value::Text(b"5\n".to_vec())));
        assert_eq!(n(r#"{"n":"a\"b"}"#), Some(Value::Text(b"a\"b".to_vec())));
        assert_eq!(n(r#"{"n":"\u0041\b\/\t"}"#), Some(Value::Text(b"u0041b/\t".to_vec())));
        assert_eq!(n(r#"{"n":true}"#), Some(Value::Number(1.0)));
        assert_eq!(n(r#"{"n":true ,"#), Some(Value::Number(1.0)));
        assert_eq!(n(r#"{"n":false]"#), Some(Value::Number(0.0)));
        assert_eq!(n(r#"{"n":[true ,null]}"#), Some(Value::List(vec![Value::Number(1.0), Value::Null])));
        assert_eq!(n(r#"{"n":[]}"#), Some(Value::List(Vec::new())));
        // A field without a name is never found.
        assert_eq!(field(br#"{"":5}"#, b""), None);
        // 999 arrays around a number are followed, 1000 are not; an empty
        // array may be the thousandth.
        let nested = |depth: usize, inside: &str| format!("{{\"n\":{}{inside}{}}}", "[".repeat(depth), "]".repeat(depth));
        assert!(n(&nested(999, "1")).is_some());
        assert!(n(&nested(1000, "1")).is_none());
        assert!(n(&nested(1000, "")).is_some());
        assert!(n(&nested(1001, "")).is_none());
        // What is only stepped over may be as deep as it likes.
        let skipped = format!("{{\"x\":{}1{},\"n\":5}}", "[".repeat(5000), "]".repeat(5000));
        assert_eq!(n(&skipped), five);
        assert_eq!(n(r#"{"n":null}"#), Some(Value::Null));
        assert_eq!(
            n(r#"{"n":[1,[2],"a"]}"#),
            Some(Value::List(vec![
                Value::Number(1.0),
                Value::List(vec![Value::Number(2.0)]),
                Value::Text(b"a".to_vec())
            ]))
        );
    }
}
