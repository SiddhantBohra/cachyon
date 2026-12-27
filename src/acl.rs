//! Users and what each may do: Redis's access control lists.
//!
//! This module is the model, with nothing of connections in it: the users
//! and their rules ([`User`], [`Selector`]), the rule language `ACL SETUSER`
//! reads and the text `ACL LIST` writes, the permission check for one command
//! ([`User::check`]), the security log (`ACL LOG`), the ACL file, and the
//! SHA-256 passwords are kept as. What a connection does with it (`AUTH`,
//! the gate every command passes, `ACL` itself, who is disconnected when a
//! user changes) is in `server::access`.
//!
//! Every reply and rule text here was read off Redis 8.12.2, as
//! `tests/compat/acl.txt` checks.
//!
//! # Cost
//!
//! The users are behind one lock, and every change to them moves
//! [`Acl::epoch`] on. A connection keeps its user (an `Arc`) and the epoch it
//! read it at, so what a command costs a connection whose user may do
//! everything is one atomic load and two comparisons; only a connection of a
//! restricted user, or one that has not authenticated, looks further.

use crate::commands::command::{key_positions, variable_flags};
use crate::commands::keyspace::glob_match;
use crate::commands::table::{Command, COMMANDS};
use crate::resp::Resp;
use crate::store::now_ms;
use bytes::Bytes;
use parking_lot::{Mutex, RwLock};
use std::cell::RefCell;
use std::collections::{BTreeMap, VecDeque};
use std::path::PathBuf;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Arc;

// ------------------------------------------------------------------ SHA-256

const K: [u32; 64] = [
    0x428a2f98, 0x71374491, 0xb5c0fbcf, 0xe9b5dba5, 0x3956c25b, 0x59f111f1, 0x923f82a4, 0xab1c5ed5,
    0xd807aa98, 0x12835b01, 0x243185be, 0x550c7dc3, 0x72be5d74, 0x80deb1fe, 0x9bdc06a7, 0xc19bf174,
    0xe49b69c1, 0xefbe4786, 0x0fc19dc6, 0x240ca1cc, 0x2de92c6f, 0x4a7484aa, 0x5cb0a9dc, 0x76f988da,
    0x983e5152, 0xa831c66d, 0xb00327c8, 0xbf597fc7, 0xc6e00bf3, 0xd5a79147, 0x06ca6351, 0x14292967,
    0x27b70a85, 0x2e1b2138, 0x4d2c6dfc, 0x53380d13, 0x650a7354, 0x766a0abb, 0x81c2c92e, 0x92722c85,
    0xa2bfe8a1, 0xa81a664b, 0xc24b8b70, 0xc76c51a3, 0xd192e819, 0xd6990624, 0xf40e3585, 0x106aa070,
    0x19a4c116, 0x1e376c08, 0x2748774c, 0x34b0bcb5, 0x391c0cb3, 0x4ed8aa4a, 0x5b9cca4f, 0x682e6ff3,
    0x748f82ee, 0x78a5636f, 0x84c87814, 0x8cc70208, 0x90befffa, 0xa4506ceb, 0xbef9a3f7, 0xc67178f2,
];

/// The SHA-256 digest of `data` (FIPS 180-4), which is how the reference
/// keeps a password.
pub(crate) fn sha256(data: &[u8]) -> [u8; 32] {
    let mut state: [u32; 8] = [
        0x6a09e667, 0xbb67ae85, 0x3c6ef372, 0xa54ff53a, 0x510e527f, 0x9b05688c, 0x1f83d9ab, 0x5be0cd19,
    ];
    let mut message = data.to_vec();
    message.push(0x80);
    while message.len() % 64 != 56 {
        message.push(0);
    }
    message.extend_from_slice(&((data.len() as u64).wrapping_mul(8)).to_be_bytes());
    for block in message.chunks_exact(64) {
        let mut w = [0u32; 64];
        for (word, bytes) in w.iter_mut().zip(block.chunks_exact(4)) {
            *word = u32::from_be_bytes([bytes[0], bytes[1], bytes[2], bytes[3]]);
        }
        for i in 16..64 {
            let s0 = w[i - 15].rotate_right(7) ^ w[i - 15].rotate_right(18) ^ (w[i - 15] >> 3);
            let s1 = w[i - 2].rotate_right(17) ^ w[i - 2].rotate_right(19) ^ (w[i - 2] >> 10);
            w[i] = w[i - 16].wrapping_add(s0).wrapping_add(w[i - 7]).wrapping_add(s1);
        }
        let [mut a, mut b, mut c, mut d, mut e, mut f, mut g, mut h] = state;
        for i in 0..64 {
            let s1 = e.rotate_right(6) ^ e.rotate_right(11) ^ e.rotate_right(25);
            let ch = (e & f) ^ (!e & g);
            let t1 = h.wrapping_add(s1).wrapping_add(ch).wrapping_add(K[i]).wrapping_add(w[i]);
            let s0 = a.rotate_right(2) ^ a.rotate_right(13) ^ a.rotate_right(22);
            let maj = (a & b) ^ (a & c) ^ (b & c);
            let t2 = s0.wrapping_add(maj);
            h = g;
            g = f;
            f = e;
            e = d.wrapping_add(t1);
            d = c;
            c = b;
            b = a;
            a = t1.wrapping_add(t2);
        }
        for (word, add) in state.iter_mut().zip([a, b, c, d, e, f, g, h]) {
            *word = word.wrapping_add(add);
        }
    }
    let mut digest = [0u8; 32];
    for (bytes, word) in digest.chunks_exact_mut(4).zip(state) {
        bytes.copy_from_slice(&word.to_be_bytes());
    }
    digest
}

fn hex(bytes: &[u8]) -> String {
    bytes.iter().map(|byte| format!("{byte:02x}")).collect()
}

/// A digest written as 64 lowercase hexadecimal digits, as `#hash` gives it.
fn unhex(text: &[u8]) -> Option<[u8; 32]> {
    if text.len() != 64 {
        return None;
    }
    let digit = |byte: u8| match byte {
        b'0'..=b'9' => Some(byte - b'0'),
        b'a'..=b'f' => Some(byte - b'a' + 10),
        _ => None,
    };
    let mut digest = [0u8; 32];
    for (byte, pair) in digest.iter_mut().zip(text.chunks_exact(2)) {
        *byte = digit(pair[0])? << 4 | digit(pair[1])?;
    }
    Some(digest)
}

/// Whether two digests are the same, in time that does not depend on where
/// they differ.
fn same_digest(a: &[u8; 32], b: &[u8; 32]) -> bool {
    a.iter().zip(b).fold(0u8, |diff, (x, y)| diff | (x ^ y)) == 0
}

/// `ACL GENPASS [bits]`: that many random bits as hexadecimal digits.
pub(crate) fn genpass(bits: usize) -> String {
    let digits = bits.div_ceil(4);
    let mut random = vec![0u8; digits.div_ceil(2)];
    rand::Rng::fill_bytes(&mut rand::rng(), &mut random);
    let mut text = hex(&random);
    text.truncate(digits);
    text
}

// --------------------------------------------------------------- categories

/// The command categories, in the order `ACL CAT` lists them.
pub(crate) const CATEGORIES: &[&str] = &[
    "keyspace", "read", "write", "set", "sortedset", "list", "hash", "string", "array", "bitmap",
    "hyperloglog", "geo", "stream", "pubsub", "admin", "fast", "slow", "blocking", "dangerous",
    "connection", "transaction", "scripting", "bloom", "cuckoo", "cms", "topk", "tdigest", "search",
    "timeseries", "json",
];

/// The category `name` names (without its `@`, in any case), as the table
/// spells it (with the `@`).
fn category(name: &[u8]) -> Option<String> {
    CATEGORIES
        .iter()
        .find(|category| category.as_bytes().eq_ignore_ascii_case(name))
        .map(|category| format!("@{category}"))
}

/// `ACL CAT category`: the commands and subcommands in it, or `None` if
/// there is no such category.
pub(crate) fn commands_in(name: &[u8]) -> Option<Vec<&'static str>> {
    let category = category(name)?;
    Some(
        COMMANDS
            .iter()
            .filter(|row| row.acl_categories.contains(&category.as_str()))
            .map(|row| row.spelling)
            .collect(),
    )
}

/// Where the row called `upper` (`GET`, `CLIENT|ID`) is in the table: the
/// command's bit in a selector.
fn position(upper: &[u8]) -> Option<usize> {
    COMMANDS.binary_search_by(|row| row.name.as_bytes().cmp(upper)).ok()
}

/// The command or subcommand a rule names (`get`, `client|id`), in any
/// case, with its place in the table.
fn rule_command(name: &[u8]) -> Option<(usize, &'static Command)> {
    if name.split(|byte| *byte == b'|').count() > 2 {
        return None;
    }
    let at = position(&name.to_ascii_uppercase())?;
    Some((at, &COMMANDS[at]))
}

/// The row of the reference's table that `args` (a whole command) invokes,
/// implemented here or not: for `ACL DRYRUN`.
pub(crate) fn reference_command(args: &[Bytes]) -> Option<&'static Command> {
    let (name, rest) = args.split_first()?;
    if name.contains(&b'|') {
        return None;
    }
    let (_, row) = rule_command(name)?;
    match rest.first() {
        Some(sub) if !row.subcommands.is_empty() => {
            if sub.contains(&b'|') {
                return None;
            }
            let full = [name.as_ref(), b"|", sub.as_ref()].concat();
            rule_command(&full).map(|(_, row)| row)
        }
        _ => Some(row),
    }
}

// ---------------------------------------------------------------- selectors

/// Why a rule was refused, which `ACL SETUSER` says in these words.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum RuleError {
    Unknown,
    Syntax,
    AfterAllKeys,
    AfterAllChannels,
    NoSuchPassword,
    BadHash,
    FirstArgOfSubcommand,
}

impl RuleError {
    pub(crate) fn text(self) -> &'static str {
        match self {
            RuleError::Unknown => "Unknown command or category name in ACL",
            RuleError::Syntax => "Syntax error",
            RuleError::AfterAllKeys => {
                "Adding a pattern after the * pattern (or the 'allkeys' flag) is not valid and does \
                 not have any effect. Try 'resetkeys' to start with an empty list of patterns"
            }
            RuleError::AfterAllChannels => {
                "Adding a pattern after the * pattern (or the 'allchannels' flag) is not valid and \
                 does not have any effect. Try 'resetchannels' to start with an empty list of channels"
            }
            RuleError::NoSuchPassword => "The password you are trying to remove from the user does not exist",
            RuleError::BadHash => {
                "The password hash must be exactly 64 characters and contain only lowercase \
                 hexadecimal characters"
            }
            RuleError::FirstArgOfSubcommand => "Allowing first-arg of a subcommand is not supported",
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
struct KeyPattern {
    read: bool,
    write: bool,
    pattern: Bytes,
}

/// One set of permissions: commands, key patterns and channel patterns. A
/// user has a root selector and any number of others (`(...)`); a command is
/// allowed if one selector allows all of it.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct Selector {
    all_keys: bool,
    all_channels: bool,
    all_commands: bool,
    /// One bit per row of the command table.
    allowed: Vec<u64>,
    /// For a command that is not allowed: the first arguments it is allowed
    /// with (`+select|0`).
    first_args: Vec<(usize, Vec<Vec<u8>>)>,
    keys: Vec<KeyPattern>,
    channels: Vec<Bytes>,
    /// The command rules as the reference keeps them: the rules given, in
    /// order, each replacing an earlier rule about the same thing.
    rules: Vec<u8>,
}

fn has_space(text: &[u8]) -> bool {
    text.iter().any(|byte| byte.is_ascii_whitespace() || *byte == 0x0b || *byte == 0)
}

impl Selector {
    /// What a new user, and a new selector, may do: nothing.
    fn new() -> Selector {
        Selector {
            all_keys: false,
            all_channels: false,
            all_commands: false,
            allowed: vec![0; COMMANDS.len().div_ceil(64)],
            first_args: Vec::new(),
            keys: Vec::new(),
            channels: Vec::new(),
            rules: b"-@all".to_vec(),
        }
    }

    fn everything() -> Selector {
        let mut selector = Selector::new();
        selector.all_keys = true;
        selector.all_channels = true;
        selector.set_all_commands(true);
        selector
    }

    fn set_all_commands(&mut self, allow: bool) {
        self.allowed.fill(if allow { u64::MAX } else { 0 });
        self.all_commands = allow;
        self.first_args.clear();
        self.rules = if allow { b"+@all".to_vec() } else { b"-@all".to_vec() };
    }

    fn bit(&self, id: usize) -> bool {
        self.allowed[id / 64] & (1 << (id % 64)) != 0
    }

    fn set_bit(&mut self, id: usize, allow: bool) {
        if allow {
            self.allowed[id / 64] |= 1 << (id % 64);
        } else {
            self.allowed[id / 64] &= !(1 << (id % 64));
            self.all_commands = false;
        }
    }

    /// Allow or forbid a command, and with a container its subcommands; what
    /// first arguments it was allowed with is forgotten.
    fn change(&mut self, id: usize, allow: bool) {
        self.set_bit(id, allow);
        self.first_args.retain(|(command, _)| *command != id);
        for sub in COMMANDS[id].subcommands {
            if let Some(sub) = position(sub.as_bytes()) {
                self.set_bit(sub, allow);
            }
        }
    }

    /// Record `rule` (a command, `command|first-arg` or `@category`) as the
    /// latest word about it: an earlier rule about the same thing, or about
    /// something under it (`client|id` under `client`), is dropped.
    fn record(&mut self, rule: &[u8], allow: bool) {
        let rule = rule.to_ascii_lowercase();
        let mut rules: Vec<u8> = Vec::with_capacity(self.rules.len() + rule.len() + 2);
        for existing in self.rules.split(|byte| *byte == b' ').filter(|rule| !rule.is_empty()) {
            let body = &existing[1..];
            let same = body == rule.as_slice()
                || (body.len() > rule.len() && body.starts_with(&rule) && body[rule.len()] == b'|');
            if !same {
                if !rules.is_empty() {
                    rules.push(b' ');
                }
                rules.extend_from_slice(existing);
            }
        }
        if !rules.is_empty() {
            rules.push(b' ');
        }
        rules.push(if allow { b'+' } else { b'-' });
        rules.extend_from_slice(&rule);
        self.rules = rules;
    }

    /// Apply one rule that is about a selector.
    fn apply(&mut self, op: &[u8]) -> Result<(), RuleError> {
        let is = |word: &str| op.eq_ignore_ascii_case(word.as_bytes());
        if is("allkeys") || op == b"~*" {
            self.all_keys = true;
            self.keys.clear();
        } else if is("resetkeys") {
            self.all_keys = false;
            self.keys.clear();
        } else if is("allchannels") || op == b"&*" {
            self.all_channels = true;
            self.channels.clear();
        } else if is("resetchannels") {
            self.all_channels = false;
            self.channels.clear();
        } else if is("allcommands") || is("+@all") {
            self.set_all_commands(true);
        } else if is("nocommands") || is("-@all") {
            self.set_all_commands(false);
        } else if matches!(op.first(), Some(b'~' | b'%')) {
            if self.all_keys {
                return Err(RuleError::AfterAllKeys);
            }
            let (mut read, mut write, mut at) = (true, true, 1);
            if op[0] == b'%' {
                (read, write) = (false, false);
                while at < op.len() {
                    match op[at].to_ascii_uppercase() {
                        b'R' if !read => read = true,
                        b'W' if !write => write = true,
                        b'~' => {
                            at += 1;
                            break;
                        }
                        _ => return Err(RuleError::Syntax),
                    }
                    at += 1;
                }
                if !read && !write {
                    return Err(RuleError::Syntax);
                }
            }
            let pattern = &op[at..];
            if has_space(pattern) {
                return Err(RuleError::Syntax);
            }
            match self.keys.iter_mut().find(|known| known.pattern == pattern) {
                Some(known) => {
                    known.read |= read;
                    known.write |= write;
                }
                None => self.keys.push(KeyPattern { read, write, pattern: Bytes::copy_from_slice(pattern) }),
            }
        } else if op.first() == Some(&b'&') {
            if self.all_channels {
                return Err(RuleError::AfterAllChannels);
            }
            let pattern = &op[1..];
            if has_space(pattern) {
                return Err(RuleError::Syntax);
            }
            if !self.channels.iter().any(|known| known == pattern) {
                self.channels.push(Bytes::copy_from_slice(pattern));
            }
        } else if op.starts_with(b"+@") || op.starts_with(b"-@") {
            let allow = op[0] == b'+';
            let category = category(&op[2..]).ok_or(RuleError::Unknown)?;
            self.record(&op[1..], allow);
            for (id, row) in COMMANDS.iter().enumerate() {
                if row.acl_categories.contains(&category.as_str()) {
                    self.change(id, allow);
                }
            }
        } else if op.first() == Some(&b'+') {
            let name = &op[1..];
            match name.iter().rposition(|byte| *byte == b'|') {
                None => {
                    let (id, row) = rule_command(name).ok_or(RuleError::Unknown)?;
                    self.change(id, true);
                    self.record(row.spelling.as_bytes(), true);
                }
                Some(bar) => {
                    let (parent, argument) = (&name[..bar], &name[bar + 1..]);
                    let (id, row) = rule_command(parent).ok_or(RuleError::Unknown)?;
                    if row.name.contains('|') {
                        return Err(RuleError::FirstArgOfSubcommand);
                    }
                    if argument.is_empty() {
                        return Err(RuleError::Syntax);
                    }
                    if row.subcommands.is_empty() {
                        match self.first_args.iter_mut().find(|(command, _)| *command == id) {
                            Some((_, allowed)) => {
                                if !allowed.iter().any(|known| known.eq_ignore_ascii_case(argument)) {
                                    allowed.push(argument.to_vec());
                                }
                            }
                            None => self.first_args.push((id, vec![argument.to_vec()])),
                        }
                    } else {
                        let (sub, _) = rule_command(name).ok_or(RuleError::Unknown)?;
                        self.change(sub, true);
                    }
                    self.record(name, true);
                }
            }
        } else if op.first() == Some(&b'-') {
            let (id, row) = rule_command(&op[1..]).ok_or(RuleError::Unknown)?;
            self.change(id, false);
            self.record(row.spelling.as_bytes(), false);
        } else {
            return Err(RuleError::Syntax);
        }
        Ok(())
    }

    /// The key patterns as `ACL GETUSER` prints them.
    fn keys_text(&self) -> Vec<u8> {
        if self.all_keys {
            return b"~*".to_vec();
        }
        let mut text = Vec::new();
        for key in &self.keys {
            if !text.is_empty() {
                text.push(b' ');
            }
            text.extend_from_slice(match (key.read, key.write) {
                (true, false) => b"%R~",
                (false, true) => b"%W~",
                _ => b"~",
            });
            text.extend_from_slice(&key.pattern);
        }
        text
    }

    /// The channel patterns as `ACL GETUSER` prints them.
    fn channels_text(&self) -> Vec<u8> {
        if self.all_channels {
            return b"&*".to_vec();
        }
        let mut text = Vec::new();
        for channel in &self.channels {
            if !text.is_empty() {
                text.push(b' ');
            }
            text.push(b'&');
            text.extend_from_slice(channel);
        }
        text
    }

    /// The selector as `ACL LIST` prints it.
    fn describe(&self) -> Vec<u8> {
        let mut text = self.keys_text();
        if !text.is_empty() {
            text.push(b' ');
        }
        if !self.all_channels {
            text.extend_from_slice(b"resetchannels ");
        }
        let channels = self.channels_text();
        if !channels.is_empty() {
            text.extend_from_slice(&channels);
            text.push(b' ');
        }
        text.extend_from_slice(&self.rules);
        text
    }

    fn key_allowed(&self, key: &[u8], read: bool, write: bool) -> bool {
        self.all_keys
            || self.keys.iter().any(|pattern| {
                (!read || pattern.read) && (!write || pattern.write) && glob_match(&pattern.pattern, key)
            })
    }

    fn channel_allowed(&self, channel: &[u8], literal: bool) -> bool {
        self.all_channels
            || self.channels.iter().any(|pattern| {
                if literal {
                    pattern.as_ref() == channel
                } else {
                    glob_match(pattern, channel)
                }
            })
    }

    fn check(&self, id: usize, row: &Command, args: &[Bytes]) -> Result<(), Denied> {
        if !self.all_commands && !row.flags.contains(&"no_auth") && !self.bit(id) {
            let allowed_with = self.first_args.iter().find(|(command, _)| *command == id);
            let fits = match (allowed_with, args.get(1)) {
                (Some((_, allowed)), Some(first)) => {
                    allowed.iter().any(|argument| argument.eq_ignore_ascii_case(first))
                }
                _ => false,
            };
            if !fits {
                return Err(Denied::Command);
            }
        }
        if !self.all_keys && !row.key_specs.is_empty() {
            for (at, read, write) in keys_of(row, args) {
                if !self.key_allowed(&args[at], read, write) {
                    return Err(Denied::Key(at));
                }
            }
        }
        if !self.all_channels {
            if let Some((range, literal)) = channels_of(row, args) {
                for at in range {
                    if !self.channel_allowed(&args[at], literal) {
                        return Err(Denied::Channel(at));
                    }
                }
            }
        }
        Ok(())
    }
}

/// Where `row`'s keys are in `args`, and whether each is read and written,
/// as far as key permissions go (`%R~`, `%W~`). Arguments that do not fit
/// the command name no keys: the command is about to fail on its own.
fn keys_of(row: &Command, args: &[Bytes]) -> Vec<(usize, bool, bool)> {
    let word = |at: usize, word: &str| args[at].eq_ignore_ascii_case(word.as_bytes());
    match row.name {
        // The reference finds these commands' keys with code of their own;
        // their key specifications do not say where the stored key is.
        "SORT" if args.len() > 1 => {
            let mut keys = vec![(1, true, false)];
            let mut store = None;
            let mut at = 2;
            while at < args.len() {
                if word(at, "limit") {
                    at += 2;
                } else if word(at, "get") || word(at, "by") {
                    at += 1;
                } else if word(at, "store") && at + 1 < args.len() {
                    store = Some(at + 1);
                    at += 1;
                }
                at += 1;
            }
            keys.extend(store.map(|at| (at, false, true)));
            keys
        }
        "GEORADIUS" | "GEORADIUSBYMEMBER" if args.len() > 1 => {
            let mut keys = vec![(1, true, false)];
            let mut store = None;
            let mut at = 5;
            while at < args.len() {
                if (word(at, "store") || word(at, "storedist")) && at + 1 < args.len() {
                    store = Some(at + 1);
                    at += 1;
                }
                at += 1;
            }
            keys.extend(store.map(|at| (at, false, true)));
            keys
        }
        "MIGRATE" if args.len() > 3 => {
            let many = (6..args.len()).find(|&at| word(at, "keys"));
            match many {
                Some(at) if args[3].is_empty() => (at + 1..args.len()).map(|at| (at, true, true)).collect(),
                Some(_) => Vec::new(),
                None => vec![(3, true, true)],
            }
        }
        _ => {
            // What a command does to its key may depend on its arguments
            // (SET reads it only with GET).
            let variable = variable_flags(row, args);
            key_positions(row, args)
                .unwrap_or_default()
                .into_iter()
                .map(|(at, flags)| {
                    let flags = variable.unwrap_or(flags);
                    let has = |flag: &str| flags.contains(&flag);
                    (at, has("access"), has("insert") || has("delete") || has("update"))
                })
                .collect()
        }
    }
}

/// Where `row`'s channels are in `args`, and whether they are patterns,
/// which must be allowed as they are written.
fn channels_of(row: &Command, args: &[Bytes]) -> Option<(std::ops::Range<usize>, bool)> {
    match row.name {
        "SUBSCRIBE" | "SSUBSCRIBE" => Some((1..args.len(), false)),
        "PSUBSCRIBE" => Some((1..args.len(), true)),
        "PUBLISH" | "SPUBLISH" => Some((1..args.len().min(2), false)),
        _ => None,
    }
}

// -------------------------------------------------------------------- users

/// Why a user may not run a command; the number is the argument at fault.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Denied {
    Command,
    Key(usize),
    Channel(usize),
}

impl Denied {
    /// More telling than the other: what the reference reports when no
    /// selector allows the command.
    fn rank(self) -> (u8, usize) {
        match self {
            Denied::Command => (1, 0),
            Denied::Key(at) => (2, at),
            Denied::Channel(at) => (4, at),
        }
    }

    /// What the connection is told, after `NOPERM ` or `ERR ACL failure in
    /// script: `.
    pub(crate) fn text(self, user: &User, row: &Command) -> Vec<u8> {
        match self {
            Denied::Command => [
                b"User ",
                user.name.as_ref(),
                b" has no permissions to run the '",
                row.spelling.as_bytes(),
                b"' command",
            ]
            .concat(),
            Denied::Key(_) => b"No permissions to access a key".to_vec(),
            Denied::Channel(_) => b"No permissions to access a channel".to_vec(),
        }
    }

    /// What `EXEC` answers for a queued command that is no longer allowed.
    pub(crate) fn at_exec(self) -> String {
        let reason = match self {
            Denied::Command => "no permission to execute the command or subcommand",
            Denied::Key(_) => "no permission to touch the specified keys",
            Denied::Channel(_) => "no permission to access one of the channels used as arguments",
        };
        format!(
            "NOPERM ACLs rules changed between the moment the transaction was accumulated and the \
             EXEC call. This command is no longer allowed for the following reason: {reason}"
        )
    }

    /// What `ACL DRYRUN` answers.
    pub(crate) fn dry_run(self, user: &User, row: &Command, args: &[Bytes]) -> Vec<u8> {
        let (what, kind): (&[u8], &[u8]) = match self {
            Denied::Command => return self.text(user, row),
            Denied::Key(at) => (&args[at], b"key"),
            Denied::Channel(at) => (&args[at], b"channel"),
        };
        [b"User ", user.name.as_ref(), b" has no permissions to access the '", what, b"' ", kind].concat()
    }

    /// What the security log files the refusal under, and about what.
    pub(crate) fn logged(self, row: &Command, args: &[Bytes]) -> (Reason, Bytes) {
        match self {
            Denied::Command => (Reason::Command, Bytes::from_static(row.spelling.as_bytes())),
            Denied::Key(at) => (Reason::Key, crate::commands::owned(&args[at])),
            Denied::Channel(at) => (Reason::Channel, crate::commands::owned(&args[at])),
        }
    }
}

/// One user.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct User {
    pub(crate) name: Bytes,
    enabled: bool,
    nopass: bool,
    sanitize: bool,
    passwords: Vec<[u8; 32]>,
    root: Selector,
    selectors: Vec<Selector>,
}

impl User {
    /// A user as `ACL SETUSER name` makes it: off, with no password and no
    /// permission.
    fn new(name: &[u8]) -> User {
        User {
            name: Bytes::copy_from_slice(name),
            enabled: false,
            nopass: false,
            sanitize: true,
            passwords: Vec::new(),
            root: Selector::new(),
            selectors: Vec::new(),
        }
    }

    /// The `default` user of a server that was told nothing: anyone, with
    /// every permission.
    fn open_default() -> User {
        let mut user = User::new(b"default");
        user.enabled = true;
        user.nopass = true;
        user.root = Selector::everything();
        user
    }

    /// Whether there is nothing to check: every command, key and channel.
    pub(crate) fn unrestricted(&self) -> bool {
        self.root.all_commands && self.root.all_keys && self.root.all_channels
    }

    /// Whether anyone is this user without saying a password.
    fn open(&self) -> bool {
        self.enabled && self.nopass
    }

    /// Apply one rule of `ACL SETUSER`.
    fn apply(&mut self, op: &[u8]) -> Result<(), RuleError> {
        let is = |word: &str| op.eq_ignore_ascii_case(word.as_bytes());
        if op.is_empty() {
            // An empty rule is accepted, and is none.
        } else if is("on") {
            self.enabled = true;
        } else if is("off") {
            self.enabled = false;
        } else if is("skip-sanitize-payload") {
            self.sanitize = false;
        } else if is("sanitize-payload") {
            self.sanitize = true;
        } else if is("nopass") {
            self.nopass = true;
            self.passwords.clear();
        } else if is("resetpass") {
            self.nopass = false;
            self.passwords.clear();
        } else if matches!(op.first(), Some(b'>' | b'#')) {
            let digest = if op[0] == b'>' {
                sha256(&op[1..])
            } else {
                unhex(&op[1..]).ok_or(RuleError::BadHash)?
            };
            if !self.passwords.contains(&digest) {
                self.passwords.push(digest);
            }
            self.nopass = false;
        } else if matches!(op.first(), Some(b'<' | b'!')) {
            let digest = if op[0] == b'<' {
                sha256(&op[1..])
            } else {
                unhex(&op[1..]).ok_or(RuleError::BadHash)?
            };
            let at = self.passwords.iter().position(|known| *known == digest);
            self.passwords.remove(at.ok_or(RuleError::NoSuchPassword)?);
        } else if op.first() == Some(&b'(') && op.last() == Some(&b')') {
            let mut selector = Selector::new();
            for rule in op[1..op.len() - 1].split(|byte| byte.is_ascii_whitespace()) {
                if !rule.is_empty() {
                    selector.apply(rule)?;
                }
            }
            self.selectors.push(selector);
        } else if is("clearselectors") {
            self.selectors.clear();
        } else if is("reset") {
            let name = self.name.clone();
            *self = User::new(&name);
        } else {
            return self.root.apply(op);
        }
        Ok(())
    }

    /// The user as a line of `ACL LIST`, and of the ACL file.
    pub(crate) fn describe(&self) -> Vec<u8> {
        let mut text = [b"user ", self.name.as_ref(), b" "].concat();
        for flag in self.flags() {
            text.extend_from_slice(flag.as_bytes());
            text.push(b' ');
        }
        for password in &self.passwords {
            text.push(b'#');
            text.extend_from_slice(hex(password).as_bytes());
            text.push(b' ');
        }
        text.extend_from_slice(&self.root.describe());
        for selector in &self.selectors {
            text.extend_from_slice(b" (");
            text.extend_from_slice(&selector.describe());
            text.push(b')');
        }
        text
    }

    fn flags(&self) -> Vec<&'static str> {
        let mut flags = vec![if self.enabled { "on" } else { "off" }];
        if self.nopass {
            flags.push("nopass");
        }
        flags.push(if self.sanitize { "sanitize-payload" } else { "skip-sanitize-payload" });
        flags
    }

    /// `ACL GETUSER`'s reply.
    pub(crate) fn details(&self) -> Resp {
        let bulk = |text: Vec<u8>| Resp::Bulk(Bytes::from(text));
        let permissions = |selector: &Selector| {
            vec![
                Resp::bulk("commands"),
                bulk(selector.rules.clone()),
                Resp::bulk("keys"),
                bulk(selector.keys_text()),
                Resp::bulk("channels"),
                bulk(selector.channels_text()),
            ]
        };
        let mut reply = vec![
            Resp::bulk("flags"),
            Resp::Set(self.flags().into_iter().map(Resp::bulk).collect()),
            Resp::bulk("passwords"),
            Resp::Array(self.passwords.iter().map(|password| Resp::bulk(hex(password))).collect()),
        ];
        reply.extend(permissions(&self.root));
        reply.push(Resp::bulk("selectors"));
        reply.push(Resp::Array(
            self.selectors.iter().map(|selector| Resp::Map(permissions(selector))).collect(),
        ));
        Resp::Map(reply)
    }

    /// Whether the user may run `args`, which invokes `row`.
    pub(crate) fn check(&self, row: &Command, args: &[Bytes]) -> Result<(), Denied> {
        if self.unrestricted() {
            return Ok(());
        }
        let Some(id) = position(row.name.as_bytes()) else {
            return Err(Denied::Command);
        };
        let mut worst = match self.root.check(id, row, args) {
            Ok(()) => return Ok(()),
            Err(denied) => denied,
        };
        for selector in &self.selectors {
            match selector.check(id, row, args) {
                Ok(()) => return Ok(()),
                Err(denied) if denied.rank() > worst.rank() => worst = denied,
                Err(_) => {}
            }
        }
        Err(worst)
    }

    /// Whether the user may be subscribed to `channel` (a pattern is
    /// `literal`): what a subscriber is held to when its user changes.
    pub(crate) fn may_hear(&self, channel: &[u8], literal: bool) -> bool {
        std::iter::once(&self.root)
            .chain(&self.selectors)
            .any(|selector| selector.channel_allowed(channel, literal))
    }

    fn accepts(&self, password: &[u8]) -> bool {
        if !self.enabled {
            return false;
        }
        if self.nopass {
            return true;
        }
        let digest = sha256(password);
        // Every password is compared, so that the time taken says nothing.
        self.passwords
            .iter()
            .fold(false, |found, known| found | same_digest(known, &digest))
    }
}

/// `ACL SETUSER`'s arguments with each selector made one rule: a `(` opens
/// one, which runs to the argument that ends in `)`.
fn merge_selectors(rules: &[&[u8]]) -> Result<Vec<Vec<u8>>, Resp> {
    let mut merged = Vec::with_capacity(rules.len());
    let mut open: Option<(usize, Vec<u8>)> = None;
    for (at, rule) in rules.iter().enumerate() {
        match open.take() {
            None if rule.first() == Some(&b'(') && rule.last() != Some(&b')') => {
                open = Some((at, rule.to_vec()));
            }
            None => merged.push(rule.to_vec()),
            Some((start, mut selector)) => {
                selector.push(b' ');
                selector.extend_from_slice(rule);
                if rule.last() == Some(&b')') {
                    merged.push(selector);
                } else {
                    open = Some((start, selector));
                }
            }
        }
    }
    if let Some((start, _)) = open {
        let message =
            [b"ERR Unmatched parenthesis in acl selector starting at '", rules[start], b"'."].concat();
        return Err(crate::engine::error_from_bytes(&message));
    }
    Ok(merged)
}

/// Apply `rules` to `user`; the error names the rule that was refused.
fn apply_rules(user: &mut User, rules: &[&[u8]]) -> Result<(), (Vec<u8>, Result<RuleError, Resp>)> {
    let merged = merge_selectors(rules).map_err(|error| (Vec::new(), Err(error)))?;
    for rule in merged {
        if let Err(error) = user.apply(&rule) {
            return Err((rule, Ok(error)));
        }
    }
    Ok(())
}

// ---------------------------------------------------------------------- log

/// What a refusal was about.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Reason {
    Command,
    Key,
    Channel,
    Auth,
}

/// Where the refused command came from.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Context {
    Toplevel,
    Multi,
    Lua,
}

struct Entry {
    count: i64,
    reason: Reason,
    context: Context,
    object: Bytes,
    username: Bytes,
    client: Bytes,
    id: i64,
    created: u64,
    updated: u64,
}

/// Most entries the log keeps (`acllog-max-len`).
const LOG_LENGTH: usize = 128;
/// A refusal like one of the latest this many entries, no older than
/// [`LOG_GROUPING_MS`], is counted with it instead of making an entry.
const LOG_GROUPING: usize = 10;
const LOG_GROUPING_MS: u64 = 60_000;

#[derive(Default)]
struct Log {
    entries: VecDeque<Entry>,
    next_id: i64,
}

// ----------------------------------------------------------------- the ACL

/// The users of one server, its security log and its ACL file.
pub(crate) struct Acl {
    /// Moved on by every change to the users.
    epoch: AtomicU64,
    users: RwLock<BTreeMap<Bytes, Arc<User>>>,
    log: Mutex<Log>,
    file: Option<PathBuf>,
    /// What `CONFIG GET requirepass` reports: the last value set, whatever
    /// `ACL SETUSER default` did since.
    requirepass: Mutex<Bytes>,
}

impl Default for Acl {
    fn default() -> Acl {
        let default = User::open_default();
        Acl {
            epoch: AtomicU64::new(0),
            users: RwLock::new(BTreeMap::from([(default.name.clone(), Arc::new(default))])),
            log: Mutex::new(Log::default()),
            file: None,
            requirepass: Mutex::new(Bytes::new()),
        }
    }
}

/// What `ACL SAVE` and `ACL LOAD` answer on a server with no ACL file.
const NO_FILE: &str = "ERR This Redis instance is not configured to use an ACL file. You may want to \
    specify users via the ACL SETUSER command and then issue a CONFIG REWRITE (assuming you have a \
    Redis configuration file set) in order to store users in the Redis configuration.";

/// A change to the users: who a connection's user is now, by the name it
/// had.
pub(crate) struct Change {
    /// Users that are no more: their connections are closed.
    pub(crate) removed: Vec<Bytes>,
    /// Users that are still there and may have changed: a subscriber that
    /// may no longer hear a channel of its own is closed.
    pub(crate) changed: Vec<Arc<User>>,
}

impl Acl {
    /// The users of a server started with `--requirepass` and `--aclfile`.
    /// The file is read if it exists; a server may be started before its
    /// file is first saved.
    pub(crate) fn new(requirepass: Option<&str>, file: Option<PathBuf>) -> Result<Acl, String> {
        let mut acl = Acl::default();
        if let Some(password) = requirepass.filter(|password| !password.is_empty()) {
            acl.set_requirepass(password.as_bytes());
        }
        if let Some(path) = &file {
            match std::fs::read(path) {
                Ok(text) => {
                    let users = parse_file(&path.to_string_lossy(), &text)?;
                    *acl.users.write() = users;
                }
                Err(error) if error.kind() == std::io::ErrorKind::NotFound => {}
                Err(error) => {
                    return Err(format!("Error loading ACLs, opening file '{}': {error}", path.display()))
                }
            }
        }
        acl.file = file;
        Ok(acl)
    }

    #[inline]
    pub(crate) fn epoch(&self) -> u64 {
        self.epoch.load(Ordering::Relaxed)
    }

    pub(crate) fn user(&self, name: &[u8]) -> Option<Arc<User>> {
        self.users.read().get(name).cloned()
    }

    /// The user called `name` if there is one, whether the `default` user
    /// lets anyone in without a password, and the epoch both were read at.
    pub(crate) fn look(&self, name: &[u8]) -> (Option<Arc<User>>, bool, u64) {
        let users = self.users.read();
        let open = users.get(b"default".as_slice()).is_some_and(|user| user.open());
        (users.get(name).cloned(), open, self.epoch())
    }

    /// Whether `AUTH password` has a password to be compared with.
    pub(crate) fn default_has_password(&self) -> bool {
        self.user(b"default").is_some_and(|user| !user.nopass)
    }

    /// The user `name`, if `password` is one of its passwords (or it needs
    /// none) and it is not disabled.
    pub(crate) fn authenticate(&self, name: &[u8], password: &[u8]) -> Option<Arc<User>> {
        self.user(name).filter(|user| user.accepts(password))
    }

    /// `ACL SETUSER name rule...`: all the rules, or none.
    pub(crate) fn set_user(&self, name: &[u8], rules: &[&[u8]]) -> Result<Change, Resp> {
        if has_space(name) {
            return Err(Resp::error("ERR Usernames can't contain spaces or null characters"));
        }
        let mut users = self.users.write();
        let mut user = users.get(name).map_or_else(|| User::new(name), |user| User::clone(user));
        apply_rules(&mut user, rules).map_err(|(rule, error)| match error {
            Err(reply) => reply,
            Ok(error) => crate::engine::error_from_bytes(
                &[b"ERR Error in ACL SETUSER modifier '", rule.as_slice(), b"': ", error.text().as_bytes()].concat(),
            ),
        })?;
        let user = Arc::new(user);
        users.insert(user.name.clone(), Arc::clone(&user));
        self.epoch.fetch_add(1, Ordering::Relaxed);
        Ok(Change { removed: Vec::new(), changed: vec![user] })
    }

    /// `ACL DELUSER name...`: the users that were there.
    pub(crate) fn delete(&self, names: &[Bytes]) -> Result<Change, Resp> {
        if names.iter().any(|name| name.as_ref() == b"default") {
            return Err(Resp::error("ERR The 'default' user cannot be removed"));
        }
        let mut users = self.users.write();
        let removed: Vec<Bytes> = names
            .iter()
            .filter_map(|name| users.remove(name.as_ref()).map(|user| user.name.clone()))
            .collect();
        self.epoch.fetch_add(1, Ordering::Relaxed);
        Ok(Change { removed, changed: Vec::new() })
    }

    /// Every user, in name order, as `ACL LIST` prints them.
    pub(crate) fn list(&self) -> Vec<Vec<u8>> {
        self.users.read().values().map(|user| user.describe()).collect()
    }

    pub(crate) fn names(&self) -> Vec<Bytes> {
        self.users.read().keys().cloned().collect()
    }

    pub(crate) fn requirepass(&self) -> Bytes {
        self.requirepass.lock().clone()
    }

    /// `CONFIG SET requirepass`: the `default` user's one password, or with
    /// an empty one no password at all.
    pub(crate) fn set_requirepass(&self, password: &[u8]) {
        *self.requirepass.lock() = Bytes::copy_from_slice(password);
        let mut users = self.users.write();
        let mut user = users.get(b"default".as_slice()).map_or_else(User::open_default, |user| User::clone(user));
        user.passwords.clear();
        user.nopass = password.is_empty();
        if !password.is_empty() {
            user.passwords.push(sha256(password));
        }
        users.insert(user.name.clone(), Arc::new(user));
        self.epoch.fetch_add(1, Ordering::Relaxed);
    }

    /// `ACL SAVE`: the users to the ACL file, which is replaced whole.
    pub(crate) fn save(&self) -> Result<(), Resp> {
        let path = self.file.as_ref().ok_or_else(|| Resp::error(NO_FILE))?;
        let mut text = Vec::new();
        for line in self.list() {
            text.extend_from_slice(&line);
            text.push(b'\n');
        }
        let mut temporary = path.clone().into_os_string();
        temporary.push(format!(".tmp-{}", std::process::id()));
        let temporary = PathBuf::from(temporary);
        let written = std::fs::write(&temporary, &text).and_then(|()| std::fs::rename(&temporary, path));
        written.map_err(|error| {
            let _ = std::fs::remove_file(&temporary);
            Resp::error(format!("ERR There was an error trying to save the ACLs. {error}"))
        })
    }

    /// `ACL LOAD`: the users of the ACL file in place of those there are,
    /// or on any error in the file those there are, unchanged.
    pub(crate) fn load(&self) -> Result<Change, Resp> {
        let path = self.file.as_ref().ok_or_else(|| Resp::error(NO_FILE))?;
        let name = path.to_string_lossy();
        let text = std::fs::read(path).map_err(|error| {
            Resp::error(format!("ERR Error loading ACLs, opening file '{name}': {error}"))
        })?;
        let loaded = parse_file(&name, &text).map_err(|error| Resp::error(format!("ERR {error}")))?;
        let mut users = self.users.write();
        let removed = users.keys().filter(|name| !loaded.contains_key(*name)).cloned().collect();
        let changed = loaded.values().cloned().collect();
        *users = loaded;
        self.epoch.fetch_add(1, Ordering::Relaxed);
        Ok(Change { removed, changed })
    }

    /// File a refusal in the security log.
    pub(crate) fn log(&self, reason: Reason, context: Context, object: Bytes, username: Bytes, client: Bytes) {
        let now = now_ms();
        let mut log = self.log.lock();
        let like = log.entries.iter().take(LOG_GROUPING).position(|entry| {
            entry.reason == reason
                && entry.context == context
                && entry.object == object
                && entry.username == username
                && now.saturating_sub(entry.updated) < LOG_GROUPING_MS
        });
        let entry = match like.and_then(|at| log.entries.remove(at)) {
            Some(mut entry) => {
                entry.count += 1;
                entry.updated = now;
                entry.client = client;
                entry
            }
            None => {
                let id = log.next_id;
                log.next_id += 1;
                Entry { count: 1, reason, context, object, username, client, id, created: now, updated: now }
            }
        };
        log.entries.push_front(entry);
        log.entries.truncate(LOG_LENGTH);
    }

    pub(crate) fn log_reset(&self) {
        self.log.lock().entries.clear();
    }

    /// `ACL LOG [count]`: the latest entries, the latest first.
    pub(crate) fn log_entries(&self, count: usize) -> Resp {
        let now = now_ms();
        let log = self.log.lock();
        let entries = log.entries.iter().take(count).map(|entry| {
            let reason = match entry.reason {
                Reason::Command => "command",
                Reason::Key => "key",
                Reason::Channel => "channel",
                Reason::Auth => "auth",
            };
            let context = match entry.context {
                Context::Toplevel => "toplevel",
                Context::Multi => "multi",
                Context::Lua => "lua",
            };
            let age = now.saturating_sub(entry.updated) as f64 / 1000.0;
            Resp::Map(vec![
                Resp::bulk("count"),
                Resp::Integer(entry.count),
                Resp::bulk("reason"),
                Resp::bulk(reason),
                Resp::bulk("context"),
                Resp::bulk(context),
                Resp::bulk("object"),
                Resp::Bulk(entry.object.clone()),
                Resp::bulk("username"),
                Resp::Bulk(entry.username.clone()),
                Resp::bulk("age-seconds"),
                Resp::Double(Bytes::from(format!("{age}"))),
                Resp::bulk("client-info"),
                Resp::Bulk(entry.client.clone()),
                Resp::bulk("entry-id"),
                Resp::Integer(entry.id),
                Resp::bulk("timestamp-created"),
                Resp::Integer(entry.created as i64),
                Resp::bulk("timestamp-last-updated"),
                Resp::Integer(entry.updated as i64),
            ])
        });
        Resp::Array(entries.collect())
    }
}

/// The users an ACL file describes, one `user name rule...` a line. Every
/// error in it is told, with its line.
fn parse_file(name: &str, text: &[u8]) -> Result<BTreeMap<Bytes, Arc<User>>, String> {
    let mut users: BTreeMap<Bytes, Arc<User>> = BTreeMap::new();
    let mut errors = String::new();
    for (number, line) in text.split(|byte| *byte == b'\n').enumerate() {
        let number = number + 1;
        let words: Vec<&[u8]> =
            line.split(|byte| byte.is_ascii_whitespace()).filter(|word| !word.is_empty()).collect();
        let Some((keyword, rest)) = words.split_first() else {
            continue;
        };
        let Some((username, rules)) = rest.split_first().filter(|_| *keyword == b"user") else {
            errors.push_str(&format!(
                "{name}:{number} should start with user keyword followed by the username. "
            ));
            continue;
        };
        if users.contains_key(*username) {
            errors.push_str(&format!(
                "WARNING: Duplicate user '{}' found on line {number}. ",
                String::from_utf8_lossy(username)
            ));
            continue;
        }
        let mut user = User::new(username);
        match apply_rules(&mut user, rules) {
            Ok(()) => {
                users.insert(user.name.clone(), Arc::new(user));
            }
            Err((_, Ok(error))) => errors.push_str(&format!("{name}:{number}: {}. ", error.text())),
            Err((_, Err(_))) => {
                errors.push_str(&format!("{name}:{number}: Unmatched parenthesis in selector definition. "))
            }
        }
    }
    if !errors.is_empty() {
        return Err(format!(
            "{errors}WARNING: ACL errors detected, no change to the previously active ACL rules was performed"
        ));
    }
    users
        .entry(Bytes::from_static(b"default"))
        .or_insert_with(|| Arc::new(User::open_default()));
    Ok(users)
}

// ------------------------------------------------------------------ scripts

/// Who a script runs for, when that user may not do everything: what
/// `redis.call` checks each command against.
pub(crate) struct Caller {
    pub(crate) acl: Arc<Acl>,
    pub(crate) user: Arc<User>,
    /// The connection's line of `CLIENT LIST`, for the security log.
    pub(crate) client: Bytes,
}

thread_local! {
    static CALLER: RefCell<Option<Arc<Caller>>> = const { RefCell::new(None) };
}

/// While this lives, scripts run on this thread run for a restricted user.
pub(crate) struct Scope(Option<Arc<Caller>>);

impl Scope {
    pub(crate) fn enter(caller: Option<Arc<Caller>>) -> Scope {
        Scope(CALLER.with(|current| current.replace(caller)))
    }
}

impl Drop for Scope {
    fn drop(&mut self) {
        CALLER.with(|current| *current.borrow_mut() = self.0.take());
    }
}

/// The restricted user scripts on this thread run for, if any.
pub(crate) fn caller() -> Option<Arc<Caller>> {
    CALLER.with(|current| current.borrow().clone())
}

/// What `redis.call` answers instead of running `args`, if the script's
/// caller may not run it; the refusal is logged.
pub(crate) fn refused_in_script(row: &Command, args: &[Bytes]) -> Option<Resp> {
    let caller = caller()?;
    let denied = caller.user.check(row, args).err()?;
    let (reason, object) = denied.logged(row, args);
    caller.acl.log(reason, Context::Lua, object, caller.user.name.clone(), caller.client.clone());
    let message = [b"ERR ACL failure in script: ".as_slice(), &denied.text(&caller.user, row)].concat();
    Some(crate::engine::error_from_bytes(&message))
}

/// `redis.acl_check_cmd`: whether the script's caller may run `args`.
pub(crate) fn permitted_in_script(row: &Command, args: &[Bytes]) -> bool {
    caller().is_none_or(|caller| caller.user.check(row, args).is_ok())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn sha256_matches_the_standard_vectors() {
        let cases: [(&[u8], &str); 4] = [
            (b"", "e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855"),
            (b"abc", "ba7816bf8f01cfea414140de5dae2223b00361a396177a9cb410ff61f20015ad"),
            (
                b"abcdbcdecdefdefgefghfghighijhijkijkljklmklmnlmnomnopnopq",
                "248d6a61d20638b8e5c026930c3e6039a33ce45964ff2167f6ecedd419db06c1",
            ),
            (b"pw", "30c952fab122c3f9759f02a6d95c3758b246b4fee239957b2d4fee46e26170c4"),
        ];
        for (text, digest) in cases {
            assert_eq!(hex(&sha256(text)), digest);
        }
        // Lengths around the padding boundaries, against a million 'a's.
        assert_eq!(
            hex(&sha256(&vec![b'a'; 1_000_000])),
            "cdc76e5c9914fb9281a1c7e284d73e67f1809a48a497200e046d39ccc7112cd0"
        );
        assert_eq!(
            hex(&sha256(&[b'a'; 55])),
            "9f4390f8d30c2dd92ec9f095b65e2b9ae9b0a925a5258e241c9f1e910f734318"
        );
        assert_eq!(
            hex(&sha256(&[b'a'; 64])),
            "ffe054fe7ae0cb6dc65c3af9b61d5209f439851db43d0ba5997337df154668eb"
        );
        assert_eq!(unhex(hex(&sha256(b"abc")).as_bytes()), Some(sha256(b"abc")));
        assert_eq!(unhex(b"ABC"), None);
    }

    fn listed(rules: &str) -> String {
        let acl = Acl::default();
        let rules: Vec<&[u8]> = rules.split(' ').map(str::as_bytes).collect();
        acl.set_user(b"u", &rules).unwrap();
        String::from_utf8(acl.user(b"u").unwrap().describe()).unwrap()
    }

    #[test]
    fn rules_are_kept_as_the_reference_keeps_them() {
        assert_eq!(listed("on"), "user u on sanitize-payload resetchannels -@all");
        assert_eq!(
            listed("+GET +Set -get +client|ID -client|id +client|id +@read -@read +@read +select|0 +SELECT|1"),
            "user u off sanitize-payload resetchannels -@all +set -get +client|id +@read +select|0 +select|1"
        );
        assert_eq!(
            listed("+set -get +@read +select|0 -select -client +client|id +client|setname -client|id"),
            "user u off sanitize-payload resetchannels -@all +set -get +@read -select -client +client|setname -client|id"
        );
        assert_eq!(listed("+getex +get -get"), "user u off sanitize-payload resetchannels -@all +getex -get");
        assert_eq!(
            listed("%R~r* %W~w* %RW~rw* %WR~wr* %R~x %W~x ~k*"),
            "user u off sanitize-payload %R~r* %W~w* ~rw* ~wr* ~x ~k* resetchannels -@all"
        );
        assert_eq!(
            listed("nopass ~* &* +@all (~sel* +set) (%R~q +@hash -hget)"),
            "user u off nopass sanitize-payload ~* &* +@all (~sel* resetchannels -@all +set) \
             (%R~q resetchannels -@all +@hash -hget)"
        );
    }

    fn args(line: &str) -> Vec<Bytes> {
        line.split(' ').map(|word| Bytes::copy_from_slice(word.as_bytes())).collect()
    }

    fn allowed(user: &User, line: &str) -> Result<(), Denied> {
        let args = args(line);
        user.check(reference_command(&args).unwrap(), &args)
    }

    #[test]
    fn checks_commands_keys_and_channels() {
        let acl = Acl::default();
        let rules = "on >pw ~k* %R~r* %W~w* &ch* +get +set +exists +select|0 +subscribe +psubscribe +sort -@all +get +set +exists +select|0 +subscribe +psubscribe +sort +client|id";
        let rules: Vec<&[u8]> = rules.split(' ').map(str::as_bytes).collect();
        acl.set_user(b"t", &rules).unwrap();
        let user = acl.user(b"t").unwrap();
        assert_eq!(allowed(&user, "GET k1"), Ok(()));
        assert_eq!(allowed(&user, "GET x"), Err(Denied::Key(1)));
        assert_eq!(allowed(&user, "GET r1"), Ok(()));
        assert_eq!(allowed(&user, "SET r1 v"), Err(Denied::Key(1)));
        assert_eq!(allowed(&user, "SET w1 v"), Ok(()));
        assert_eq!(allowed(&user, "GET w1"), Err(Denied::Key(1)));
        assert_eq!(allowed(&user, "EXISTS w1 r1"), Ok(()));
        assert_eq!(allowed(&user, "DEL k1"), Err(Denied::Command));
        assert_eq!(allowed(&user, "SELECT 0"), Ok(()));
        assert_eq!(allowed(&user, "SELECT 1"), Err(Denied::Command));
        assert_eq!(allowed(&user, "CLIENT ID"), Ok(()));
        assert_eq!(allowed(&user, "CLIENT GETNAME"), Err(Denied::Command));
        assert_eq!(allowed(&user, "SUBSCRIBE ch1 zz"), Err(Denied::Channel(2)));
        assert_eq!(allowed(&user, "PSUBSCRIBE ch*"), Ok(()));
        assert_eq!(allowed(&user, "PSUBSCRIBE ch1"), Err(Denied::Channel(1)));
        assert_eq!(allowed(&user, "SORT k1 BY x STORE zz"), Err(Denied::Key(5)));
        assert_eq!(allowed(&user, "SORT k1 BY x STORE k2"), Ok(()));
        assert_eq!(allowed(&user, "AUTH x"), Ok(()));
        assert!(acl.authenticate(b"t", b"pw").is_some());
        assert!(acl.authenticate(b"t", b"no").is_none());
        assert!(acl.authenticate(b"nobody", b"pw").is_none());
    }

    #[test]
    fn an_acl_file_is_all_or_nothing() {
        let good = b"user a on nopass ~* &* +@all\n\nuser b off (~x +get)\n";
        let users = parse_file("f", good).unwrap();
        assert_eq!(users.len(), 3);
        assert!(users[b"default".as_slice()].unrestricted());
        let error = parse_file("f", b"user a on\nuser y bogus\n").unwrap_err();
        assert_eq!(
            error,
            "f:2: Syntax error. WARNING: ACL errors detected, no change to the previously active ACL \
             rules was performed"
        );
    }
}
