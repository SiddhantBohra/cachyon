//! The interactive prompt.

use crate::commands::{self, COMMANDS, GROUPS};
use crate::format::{format, Mode};
use crate::Target;
use rustyline::completion::{Completer, Pair};
use rustyline::error::ReadlineError;
use rustyline::highlight::Highlighter;
use rustyline::hint::Hinter;
use rustyline::history::DefaultHistory;
use rustyline::validate::Validator;
use rustyline::{Context, Editor, Helper};
use std::borrow::Cow;
use std::io::{self, Write};
use std::path::PathBuf;

/// Run the prompt until the user leaves. Returns the exit code.
pub fn run(initial_target: &Target, mode: Mode, cluster_mode: bool) -> i32 {
    let mut target = initial_target.clone();
    let mut editor = match Editor::<CliHelper, DefaultHistory>::new() {
        Ok(editor) => editor,
        Err(error) => {
            eprintln!("cannot start the prompt: {error}");
            return 2;
        }
    };
    editor.set_helper(Some(CliHelper));
    let history = history_path();
    if let Some(path) = &history {
        let _ = editor.load_history(path);
    }

    let mut client = match target.connect() {
        Ok(client) => Some(client),
        Err(error) => {
            eprintln!("{}", target.connect_error(&error));
            None
        }
    };
    loop {
        let prompt = if client.is_some() {
            format!("{}> ", target.label())
        } else {
            "not connected> ".to_string()
        };
        let line = match editor.readline(&prompt) {
            Ok(line) => line,
            Err(ReadlineError::Interrupted) => continue,
            Err(ReadlineError::Eof) => break,
            Err(error) => {
                eprintln!("prompt error: {error}");
                break;
            }
        };
        let trimmed = line.trim();
        if trimmed.is_empty() {
            continue;
        }
        let _ = editor.add_history_entry(trimmed);

        let (word, rest) = trimmed
            .split_once(char::is_whitespace)
            .unwrap_or((trimmed, ""));
        if word.eq_ignore_ascii_case("quit") || word.eq_ignore_ascii_case("exit") {
            break;
        }
        if word.eq_ignore_ascii_case("help") {
            print!("{}", commands::help(rest));
            continue;
        }
        if word.eq_ignore_ascii_case("clear") {
            print!("\x1b[2J\x1b[H");
            let _ = io::stdout().flush();
            continue;
        }

        let args = match cachyon::resp::split_inline(trimmed.as_bytes()) {
            Ok(args) => args,
            Err(error) => {
                println!("(error) {error}");
                continue;
            }
        };
        // Reconnect lazily: a command is never sent twice, so one that may
        // have run before the connection dropped is not repeated.
        if client.is_none() {
            match target.connect() {
                Ok(fresh) => client = Some(fresh),
                Err(error) => {
                    println!("{}", target.connect_error(&error));
                    continue;
                }
            }
        }
        let connection = client.as_mut().expect("connected above");
        let slices: Vec<&[u8]> = args.iter().map(|a| a.as_ref()).collect();
        match crate::call_with_redirects(
            &mut target,
            connection,
            &slices,
            cluster_mode,
            mode == Mode::Human,
        ) {
            Ok(reply) => {
                let _ = io::stdout().write_all(&format(&reply, mode));
            }
            Err(error) => {
                println!("(error) {error}");
                client = None;
            }
        }
    }
    if let Some(path) = &history {
        let _ = editor.save_history(path);
    }
    0
}

fn history_path() -> Option<PathBuf> {
    std::env::var_os("HOME").map(|home| PathBuf::from(home).join(".cachyon_history"))
}

/// Completion, argument hints and hint colouring.
struct CliHelper;

impl Completer for CliHelper {
    type Candidate = Pair;

    fn complete(
        &self,
        line: &str,
        pos: usize,
        _ctx: &Context<'_>,
    ) -> rustyline::Result<(usize, Vec<Pair>)> {
        let before = &line[..pos];
        let start = before
            .rfind(char::is_whitespace)
            .map_or(0, |i| i + 1);
        let word = &before[start..];
        let words_before = before[..start].split_whitespace().count();
        let mut names: Vec<String> = Vec::new();
        if words_before == 0 {
            names.extend(COMMANDS.iter().map(|c| c.name.to_string()));
            names.extend(["HELP", "QUIT", "EXIT", "CLEAR"].map(String::from));
        } else if words_before == 1
            && before.split_whitespace().next().is_some_and(|w| w.eq_ignore_ascii_case("help"))
        {
            names.extend(COMMANDS.iter().map(|c| c.name.to_string()));
            names.extend(GROUPS.iter().map(|(g, _)| format!("@{g}")));
        } else {
            return Ok((pos, Vec::new()));
        }
        // Follow the case the user is typing in.
        let lower = word.chars().next().is_some_and(|c| c.is_ascii_lowercase());
        let mut candidates: Vec<Pair> = names
            .into_iter()
            .filter(|name| name.len() >= word.len() && name[..word.len()].eq_ignore_ascii_case(word))
            .map(|name| {
                let name = if lower { name.to_ascii_lowercase() } else { name };
                Pair {
                    display: name.clone(),
                    replacement: format!("{name} "),
                }
            })
            .collect();
        candidates.sort_by(|a, b| a.display.cmp(&b.display));
        Ok((start, candidates))
    }
}

impl Hinter for CliHelper {
    type Hint = String;

    /// The command's arguments, while the user has typed only its name.
    fn hint(&self, line: &str, pos: usize, _ctx: &Context<'_>) -> Option<String> {
        if pos != line.len() {
            return None;
        }
        let mut words = line.split_whitespace();
        let cmd = commands::find(words.next()?)?;
        if words.next().is_some() || cmd.args.is_empty() {
            return None;
        }
        Some(if line.ends_with(char::is_whitespace) {
            cmd.args.to_string()
        } else {
            format!(" {}", cmd.args)
        })
    }
}

impl Highlighter for CliHelper {
    fn highlight_hint<'h>(&self, hint: &'h str) -> Cow<'h, str> {
        Cow::Owned(format!("\x1b[2m{hint}\x1b[0m"))
    }
}

impl Validator for CliHelper {}
impl Helper for CliHelper {}
