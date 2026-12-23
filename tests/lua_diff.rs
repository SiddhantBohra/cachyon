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
//! Every snippet must be bounded: no loop that can run long and no huge
//! reply. The reference is a shared server.

mod lua_support;

use lua_support::{new_lua, run_local, with_big_stack, Reference};

struct Case {
    /// Line of the corpus the case starts on.
    line: usize,
    code: String,
    expected: String,
    ours: Option<String>,
    /// Comment lines before the case, kept when the corpus is rewritten.
    comments: Vec<String>,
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
                ours: None,
                comments: std::mem::take(&mut comments),
            });
            code.clear();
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
        if let Some(o) = &c.ours {
            out.push_str("=! ");
            out.push_str(o);
            out.push('\n');
        }
    }
    std::fs::write(path, out).expect("write the corpus");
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
                c.expected = live.clone();
            } else if live != c.expected {
                failures.push(format!(
                    "line {}: the recorded reply is not the reference's\n  code:     {}\n  recorded: {}\n  live:     {}",
                    c.line, c.code, c.expected, live
                ));
                continue;
            }
        }
        if record {
            // A known difference is kept only while it is one.
            c.ours = if got != c.expected { c.ours.clone() } else { None };
        }
        match &c.ours {
            Some(o) => {
                known += 1;
                if got == c.expected {
                    failures.push(format!("line {}: marked as a known difference but now agrees\n  code: {}", c.line, c.code));
                } else if &got != o {
                    failures.push(format!(
                        "line {}: known difference changed\n  code:      {}\n  reference: {}\n  noted:     {}\n  got:       {}",
                        c.line, c.code, c.expected, o, got
                    ));
                }
            }
            None => {
                if got != c.expected {
                    failures.push(format!("line {}:\n  code:     {}\n  expected: {}\n  got:      {}", c.line, c.code, c.expected, got));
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
        let want = c.ours.as_ref().unwrap_or(&c.expected);
        if &got != want {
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
