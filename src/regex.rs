//! The regular expressions of `ARGREP ... RE`: the dialect of the TRE library
//! Redis 8.12 compiles them with (POSIX extended syntax plus TRE's own
//! extensions), matched byte by byte, with only "does it match anywhere" as
//! the answer.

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

/// A compiled pattern.
#[derive(Debug, Clone)]
pub struct Regex {}

impl Regex {
    /// Compile `pattern`; with `nocase`, letters match in either case.
    pub fn new(_pattern: &[u8], _nocase: bool) -> Result<Regex, RegexError> {
        Err(RegexError::Invalid("Invalid regexp"))
    }

    /// True if the pattern matches somewhere in `text`.
    pub fn is_match(&self, _text: &[u8]) -> bool {
        false
    }
}
