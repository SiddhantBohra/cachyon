//! Differential test of the Lua interpreter against real Lua 5.1 inside a
//! reference Redis.
//!
//! The files `tests/lua/corpus_*.txt` hold Lua snippets, each followed by the reply
//! `EVAL snippet 0` gets from Redis 8.12.2, in the text form described in
//! `lua_support`. Every snippet is run in Cachyon's interpreter, its return
//! value is converted the way Redis converts a script's result, and the two
//! are compared.
//!
//! * With `CACHYON_COMPAT_REDIS=host:port` set, each snippet is also sent to
//!   that Redis and the interpreter must agree with the live answer. The
//!   recorded answer must agree too, so the corpus cannot go stale.
//! * Without it, the interpreter is checked against the recorded answers,
//!   so a plain `cargo test` needs no Redis.
//! * `CACHYON_LUA_RECORD=1` (with the reference set) rewrites the recorded
//!   answers from the reference instead of checking them.
//! * `CACHYON_LUA_ONLY=text` runs only the cases whose code contains `text`.
//! * `CACHYON_LUA_FILE=corpus_x.txt` runs only that corpus file.
//!
//! # Corpus syntax
//!
//! A case is one or more lines of Lua followed by a line `=> reply`. Lines
//! starting with `#` between cases are comments. A case that is known to
//! differ from the reference carries a second line `=! reply` with what
//! Cachyon answers and, before it, a `#` comment saying why; the test fails
//! if that case starts to agree, so the note cannot outlive the difference.
//!
//! Some replies follow the processor the reference was built for: what a C
//! cast makes of a NaN or of a number too large for the integer, the sign
//! of a NaN the processor produced, the last bits of `%`. A build of
//! Cachyon for an architecture is to answer as Redis built for that
//! architecture does, so such a case carries a reply for each:
//!
//! ```text
//! return {tostring(0/0), 0/0}
//! => [$nan, :0]
//! =>[x86_64] [$-nan, :-9223372036854775808]
//! ```
//!
//! The `=> ` line is the reply on AArch64, where the corpora were first
//! recorded, and on every architecture without a line of its own; a line
//! `=>[arch] reply` after it is the reply on that architecture, named as
//! `std::env::consts::ARCH` names it. The test uses the reply of the
//! architecture it was built for, with and without a reference (which is
//! taken to be of that architecture too). Recording on AArch64 rewrites
//! the `=> ` lines and keeps the others; recording elsewhere keeps the
//! `=> ` lines and writes, or removes, that architecture's line according
//! to whether the reference's reply differs from the `=> ` one.
//!
//! Every snippet must be bounded: no loop that can run long and no huge
//! reply. The reference is a shared server.

mod lua_support;

use lua_support::{new_lua, run_local, with_big_stack, Reference};

struct Case {
    /// Line of the corpus the case starts on.
    line: usize,
    code: String,
    /// The `=> ` reply: AArch64's, and that of every architecture without
    /// one of its own.
    expected: String,
    /// The `=>[arch] ` replies, in the order they are written.
    per_arch: Vec<(String, String)>,
    ours: Option<String>,
    /// Comment lines before the case, kept when the corpus is rewritten.
    comments: Vec<String>,
}

/// The architecture whose replies the `=> ` lines hold.
const RECORDED_ON: &str = "aarch64";

impl Case {
    /// The recorded reply for `arch`.
    fn expected_on(&self, arch: &str) -> &str {
        match self.per_arch.iter().find(|(a, _)| a == arch) {
            Some((_, reply)) => reply,
            None => &self.expected,
        }
    }

    /// The recorded reply for the architecture this test was built for.
    fn wanted(&self) -> &str {
        self.expected_on(std::env::consts::ARCH)
    }

    /// Takes `live` as the reference's reply on `arch`.
    fn record(&mut self, arch: &str, live: &str) {
        self.per_arch.retain(|(a, _)| a != arch);
        if arch == RECORDED_ON {
            self.expected = live.to_string();
        } else if live != self.expected {
            self.per_arch.push((arch.to_string(), live.to_string()));
        }
    }
}

/// Splits a line `=>[arch] reply` into the architecture and the reply.
fn tagged_reply(line: &str) -> Option<(&str, &str)> {
    let (arch, reply) = line.strip_prefix("=>[")?.split_once(']')?;
    Some((arch, reply.strip_prefix(' ').unwrap_or(reply)))
}

fn parse_corpus(text: &str) -> Vec<Case> {
    let mut cases: Vec<Case> = Vec::new();
    let mut code: Vec<&str> = Vec::new();
    let mut comments: Vec<String> = Vec::new();
    let mut start = 0;
    for (n, line) in text.lines().enumerate() {
        if let Some(rest) = line.strip_prefix("=> ").or(if line == "=>" { Some("") } else { None }) {
            assert!(!code.is_empty(), "corpus line {}: a reply without a snippet", n + 1);
            cases.push(Case {
                line: start,
                code: code.join("\n"),
                expected: rest.to_string(),
                per_arch: Vec::new(),
                ours: None,
                comments: std::mem::take(&mut comments),
            });
            code.clear();
        } else if let Some((arch, reply)) = if code.is_empty() { tagged_reply(line) } else { None } {
            let last = cases.last_mut().expect("a `=>[arch]` line follows a case");
            assert!(last.ours.is_none() && comments.is_empty(), "corpus line {}: `=>[{}]` must follow `=>`", n + 1, arch);
            assert!(last.per_arch.iter().all(|(a, _)| a != arch), "corpus line {}: a second reply for {}", n + 1, arch);
            assert!(arch != RECORDED_ON, "corpus line {}: the reply for {} is the `=>` line", n + 1, arch);
            last.per_arch.push((arch.to_string(), reply.to_string()));
        } else if let Some(rest) = line.strip_prefix("=! ") {
            let last = cases.last_mut().expect("a `=!` line follows a case");
            assert!(code.is_empty(), "corpus line {}: `=!` must follow `=>`", n + 1);
            last.ours = Some(rest.to_string());
        } else if code.is_empty() && (line.starts_with('#') || line.trim().is_empty()) {
            comments.push(line.to_string());
        } else {
            if code.is_empty() {
                start = n + 1;
            }
            code.push(line);
        }
    }
    assert!(code.is_empty(), "the corpus ends in a snippet without a reply");
    cases
}

fn write_corpus(path: &str, cases: &[Case]) {
    std::fs::write(path, corpus_text(cases)).expect("write the corpus");
}

/// The cases as a corpus file holds them.
fn corpus_text(cases: &[Case]) -> String {
    let mut out = String::new();
    for c in cases {
        for l in &c.comments {
            out.push_str(l);
            out.push('\n');
        }
        out.push_str(&c.code);
        out.push('\n');
        out.push_str("=> ");
        out.push_str(&c.expected);
        out.push('\n');
        for (arch, reply) in &c.per_arch {
            out.push_str(&format!("=>[{}] {}\n", arch, reply));
        }
        if let Some(o) = &c.ours {
            out.push_str("=! ");
            out.push_str(o);
            out.push('\n');
        }
    }
    out
}

/// A case holds the reply of each architecture that answers in a way of
/// its own; recording writes only the lines of the architecture recorded
/// on.
#[test]
fn a_case_carries_a_reply_for_each_architecture() {
    let text = "# A comment.\nreturn 0/0\n=> :0\n=>[x86_64] :-9223372036854775808\nreturn 1\n=> :1\n=! :2\n";
    let mut cases = parse_corpus(text);
    assert_eq!(cases.len(), 2);
    assert_eq!(cases[0].expected_on("aarch64"), ":0");
    assert_eq!(cases[0].expected_on("x86_64"), ":-9223372036854775808");
    assert_eq!(cases[0].expected_on("riscv64"), ":0");
    assert_eq!(cases[0].wanted(), cases[0].expected_on(std::env::consts::ARCH));
    assert_eq!(cases[1].expected_on("x86_64"), ":1");
    assert_eq!(cases[1].ours.as_deref(), Some(":2"));
    assert_eq!(corpus_text(&cases), text);

    // What is there already, recorded again, changes nothing.
    cases[0].record("aarch64", ":0");
    cases[0].record("x86_64", ":-9223372036854775808");
    cases[1].record("x86_64", ":1");
    assert_eq!(corpus_text(&cases), text);
    // On the architecture of the `=> ` lines those are rewritten and the
    // others kept.
    cases[0].record("aarch64", ":7");
    assert_eq!(corpus_text(&cases), text.replace("=> :0", "=> :7"));
    // On another one the `=> ` lines are kept; a reply that is the `=> `
    // one loses its line and one that is not gains it.
    cases[0].record("x86_64", ":7");
    cases[1].record("x86_64", ":3");
    assert_eq!(corpus_text(&cases), "# A comment.\nreturn 0/0\n=> :7\nreturn 1\n=> :1\n=>[x86_64] :3\n=! :2\n");
}

/// No case says twice what one line says: a reply for an architecture is
/// there only where it is not the `=> ` one.
#[test]
fn no_architecture_repeats_the_general_reply() {
    for file in corpus_files() {
        let text = std::fs::read_to_string(format!("{}/tests/lua/{}", env!("CARGO_MANIFEST_DIR"), file)).expect("read the corpus");
        for c in parse_corpus(&text) {
            for (arch, reply) in &c.per_arch {
                assert!(arch != RECORDED_ON, "{} line {}: the reply for {} is the `=> ` line", file, c.line, arch);
                assert!(reply != &c.expected, "{} line {}: the reply for {} is the `=> ` one", file, c.line, arch);
            }
        }
    }
}

fn run_corpus(file: &str, gc_stress: bool) {
    assert!(!gc_stress, "use run_corpus_offline");
    let path = format!("{}/tests/lua/{}", env!("CARGO_MANIFEST_DIR"), file);
    let text = std::fs::read_to_string(&path).expect("read the corpus");
    let mut cases = parse_corpus(&text);
    let only = std::env::var("CACHYON_LUA_ONLY").ok();
    let record = std::env::var("CACHYON_LUA_RECORD").is_ok() && !gc_stress;
    let mut reference = Reference::from_env();
    let mut lua = new_lua();
    lua.set_gc_stress(gc_stress);
    let mut failures = Vec::new();
    let mut known = 0;
    let mut ran = 0;
    for c in cases.iter_mut() {
        if let Some(o) = &only {
            if !c.code.contains(o.as_str()) {
                continue;
            }
        }
        ran += 1;
        let got = run_local(&mut lua, c.code.as_bytes(), &[], &[]).text();
        if let Some(r) = reference.as_mut() {
            let live = r.eval(c.code.as_bytes(), &[], &[]).text();
            if record {
                c.record(std::env::consts::ARCH, &live);
            } else if live != c.wanted() {
                failures.push(format!(
                    "line {}: the recorded reply is not the reference's\n  code:     {}\n  recorded: {}\n  live:     {}",
                    c.line,
                    c.code,
                    c.wanted(),
                    live
                ));
                continue;
            }
        }
        if record {
            // A known difference is kept only while it is one.
            c.ours = if got != c.wanted() { c.ours.clone() } else { None };
        }
        let wanted = c.wanted();
        match &c.ours {
            Some(o) => {
                known += 1;
                if got == wanted {
                    failures.push(format!("line {}: marked as a known difference but now agrees\n  code: {}", c.line, c.code));
                } else if &got != o {
                    failures.push(format!(
                        "line {}: known difference changed\n  code:      {}\n  reference: {}\n  noted:     {}\n  got:       {}",
                        c.line, c.code, wanted, o, got
                    ));
                }
            }
            None => {
                if got != wanted {
                    failures.push(format!("line {}:\n  code:     {}\n  expected: {}\n  got:      {}", c.line, c.code, wanted, got));
                }
            }
        }
    }
    if record {
        write_corpus(&path, &cases);
    }
    let how = if reference.is_some() { "the live reference" } else { "recorded replies" };
    println!(
        "lua corpus {}{}: {} cases against {}, {} failed, {} known differences, {} collections",
        file,
        if gc_stress { " (collecting at every safe point)" } else { "" },
        ran,
        how,
        failures.len(),
        known,
        lua.gc_runs()
    );
    if !failures.is_empty() {
        for f in &failures {
            println!("{}\n", f);
        }
        panic!("{} of {} corpus cases failed", failures.len(), ran);
    }
}

/// The corpus files: every `tests/lua/corpus_*.txt` (`corpus.txt` is the
/// shared corpus, in another format, run by `tests/lua_corpus.rs`), or only the one named
/// by `CACHYON_LUA_FILE`.
fn corpus_files() -> Vec<String> {
    let dir = format!("{}/tests/lua", env!("CARGO_MANIFEST_DIR"));
    let only = std::env::var("CACHYON_LUA_FILE").ok();
    let mut files: Vec<String> = std::fs::read_dir(dir)
        .expect("tests/lua exists")
        .filter_map(|e| e.ok().and_then(|e| e.file_name().into_string().ok()))
        .filter(|n| n.starts_with("corpus_") && n.ends_with(".txt"))
        .filter(|n| only.as_ref().map(|o| o == n).unwrap_or(true))
        .collect();
    files.sort();
    files
}

#[test]
fn corpus_matches_reference() {
    with_big_stack(|| run_each(|f| run_corpus(f, false)));
}

/// The same corpus with a collection at every safe point: a value the
/// collector could lose while it is still in use shows up as a wrong
/// answer here. The reference is not asked again; the recorded replies
/// are compared.
#[test]
fn corpus_survives_constant_collection() {
    with_big_stack(|| run_each(run_corpus_offline));
}

/// Runs every corpus file, so one failing file does not hide the others.
fn run_each(run: fn(&str)) {
    let mut failed = Vec::new();
    for f in corpus_files() {
        if std::panic::catch_unwind(|| run(&f)).is_err() {
            failed.push(f);
        }
    }
    assert!(failed.is_empty(), "corpus files with failures: {:?}", failed);
}

fn run_corpus_offline(file: &str) {
    let path = format!("{}/tests/lua/{}", env!("CARGO_MANIFEST_DIR"), file);
    let text = std::fs::read_to_string(&path).expect("read the corpus");
    let cases = parse_corpus(&text);
    let mut lua = new_lua();
    lua.set_gc_stress(true);
    let mut failures = Vec::new();
    for c in &cases {
        let got = run_local(&mut lua, c.code.as_bytes(), &[], &[]).text();
        let want = c.ours.as_deref().unwrap_or(c.wanted());
        if got != want {
            failures.push(format!("line {}:\n  code:     {}\n  expected: {}\n  got:      {}", c.line, c.code, want, got));
        }
    }
    println!("lua corpus {} under constant collection: {} cases, {} failed, {} collections", file, cases.len(), failures.len(), lua.gc_runs());
    if !failures.is_empty() {
        for f in &failures {
            println!("{}\n", f);
        }
        panic!("{} of {} corpus cases failed under constant collection", failures.len(), cases.len());
    }
}
