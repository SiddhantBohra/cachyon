//! End-to-end tests of `cachyon-cli` against a server on a real socket.

use bytes::Bytes;
use cachyon::engine::Engine;
use cachyon::resp::Resp;
use cachyon::server;
use cachyon::store::Store;
use std::io::{Read, Write};
use std::process::{Command, Output, Stdio};
use std::sync::Arc;
use std::time::{Duration, Instant};

#[path = "../src/bin/cli/commands.rs"]
#[allow(dead_code)]
mod commands;

const CLI: &str = env!("CARGO_BIN_EXE_cachyon-cli");

/// Start a server on its own thread; returns its port. `prepare` runs on the
/// engine before the server accepts anyone.
fn start_server(prepare: impl FnOnce(&Engine)) -> u16 {
    let engine = Arc::new(Engine::new(Store::new(4)));
    prepare(&engine);
    let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    let port = listener.local_addr().unwrap().port();
    listener.set_nonblocking(true).unwrap();
    std::thread::spawn(move || {
        let runtime = tokio::runtime::Builder::new_multi_thread()
            .worker_threads(2)
            .enable_all()
            .build()
            .unwrap();
        runtime.block_on(async move {
            let listener = tokio::net::TcpListener::from_std(listener).unwrap();
            server::serve(listener, engine).await.unwrap();
        });
    });
    port
}

fn cli(port: u16, args: &[&str]) -> Output {
    Command::new(CLI)
        .arg("-p")
        .arg(port.to_string())
        .args(args)
        .stdin(Stdio::null())
        .output()
        .unwrap()
}

fn cli_stdin(port: u16, args: &[&str], input: &[u8]) -> Output {
    let mut child = Command::new(CLI)
        .arg("-p")
        .arg(port.to_string())
        .args(args)
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()
        .unwrap();
    let mut stdin = child.stdin.take().unwrap();
    let input = input.to_vec();
    let writer = std::thread::spawn(move || stdin.write_all(&input));
    let output = child.wait_with_output().unwrap();
    writer.join().unwrap().unwrap();
    output
}

fn stdout(output: &Output) -> String {
    String::from_utf8(output.stdout.clone()).unwrap()
}

fn stderr(output: &Output) -> String {
    String::from_utf8(output.stderr.clone()).unwrap()
}

#[test]
fn one_shot_prints_plain_values_when_piped() {
    let port = start_server(|_| {});
    let set = cli(port, &["SET", "greeting", "hello world"]);
    assert_eq!(stdout(&set), "OK\n");
    assert!(set.status.success());
    assert_eq!(stdout(&cli(port, &["GET", "greeting"])), "hello world\n");
    assert_eq!(stdout(&cli(port, &["GET", "missing"])), "\n");
    assert_eq!(stdout(&cli(port, &["INCR", "n"])), "1\n");
}

#[test]
fn readable_and_json_output() {
    let port = start_server(|_| {});
    cli(port, &["RPUSH", "l", "a", "b c"]);
    assert_eq!(
        stdout(&cli(port, &["--no-raw", "LRANGE", "l", "0", "-1"])),
        "1) \"a\"\n2) \"b c\"\n"
    );
    assert_eq!(stdout(&cli(port, &["--no-raw", "LLEN", "l"])), "(integer) 2\n");
    assert_eq!(stdout(&cli(port, &["--no-raw", "GET", "none"])), "(nil)\n");
    assert_eq!(
        stdout(&cli(port, &["--json", "LRANGE", "l", "0", "-1"])),
        "[\"a\",\"b c\"]\n"
    );
    assert_eq!(stdout(&cli(port, &["--json", "GET", "none"])), "null\n");
}

#[test]
fn arguments_are_sent_byte_for_byte() {
    let port = start_server(|_| {});
    // Quotes, spaces and an option-like word are just data here.
    cli(port, &["SET", "k", "say \"hi\" --raw"]);
    assert_eq!(stdout(&cli(port, &["GET", "k"])), "say \"hi\" --raw\n");
}

#[test]
fn an_error_reply_exits_1_and_goes_to_stderr_in_raw_mode() {
    let port = start_server(|_| {});
    cli(port, &["SET", "s", "text"]);
    let out = cli(port, &["INCR", "s"]);
    assert_eq!(out.status.code(), Some(1));
    assert_eq!(stdout(&out), "");
    assert_eq!(stderr(&out), "ERR value is not an integer or out of range\n");

    let out = cli(port, &["--json", "INCR", "s"]);
    assert_eq!(out.status.code(), Some(1));
    assert_eq!(
        stdout(&out),
        "{\"error\":\"ERR value is not an integer or out of range\"}\n"
    );
}

#[test]
fn connection_failure_exits_2() {
    // Bind and drop to get a port nobody listens on.
    let port = std::net::TcpListener::bind("127.0.0.1:0")
        .unwrap()
        .local_addr()
        .unwrap()
        .port();
    let out = cli(port, &["PING"]);
    assert_eq!(out.status.code(), Some(2));
    assert!(stderr(&out).starts_with("Could not connect to Cachyon at 127.0.0.1:"));
}

#[test]
fn usage_errors_exit_2() {
    let out = Command::new(CLI).arg("--bogus").output().unwrap();
    assert_eq!(out.status.code(), Some(2));
    assert!(stderr(&out).contains("unknown option --bogus"));
    let help = Command::new(CLI).arg("--help").output().unwrap();
    assert!(help.status.success());
    assert!(stdout(&help).starts_with("Usage: cachyon-cli"));
}

#[test]
fn repeat_runs_the_command_n_times() {
    let port = start_server(|_| {});
    assert_eq!(stdout(&cli(port, &["-r", "3", "INCR", "c"])), "1\n2\n3\n");
}

#[test]
fn piped_commands_run_in_order() {
    let port = start_server(|_| {});
    let input = b"SET a 1\n\n# a comment\nINCR a\r\nGET a\nSET q \"two words\"\nGET q\n";
    let out = cli_stdin(port, &[], input);
    assert!(out.status.success(), "{}", stderr(&out));
    assert_eq!(stdout(&out), "OK\n2\n2\nOK\ntwo words\n");
}

#[test]
fn piped_errors_continue_and_exit_1() {
    let port = start_server(|_| {});
    let out = cli_stdin(port, &[], b"SET a x\nINCR a\nSET b \"open\nGET a\n");
    assert_eq!(out.status.code(), Some(1));
    assert_eq!(stdout(&out), "OK\nx\n");
    let err = stderr(&out);
    assert!(err.contains("ERR value is not an integer"), "{err}");
    assert!(err.contains("unbalanced quotes"), "{err}");
}

#[test]
fn many_piped_commands_keep_their_order() {
    let port = start_server(|_| {});
    let input = "INCR n\n".repeat(3000);
    let out = cli_stdin(port, &[], input.as_bytes());
    assert!(out.status.success());
    let text = stdout(&out);
    let lines: Vec<&str> = text.lines().collect();
    assert_eq!(lines.len(), 3000);
    assert!(lines.iter().enumerate().all(|(i, l)| *l == (i + 1).to_string()));
}

#[test]
fn a_reply_larger_than_the_server_parser_cap_is_printed() {
    // More elements than `cachyon::resp::MAX_ARRAY_LEN`.
    let keys = 1_200_000;
    let port = start_server(|engine| {
        for chunk in (0..keys).collect::<Vec<_>>().chunks(10_000) {
            let mut args = vec![Bytes::from_static(b"MSET")];
            for i in chunk {
                args.push(Bytes::from(format!("key:{i}")));
                args.push(Bytes::from_static(b"v"));
            }
            assert_eq!(engine.execute(&args), Resp::ok());
        }
    });
    let started = Instant::now();
    let out = cli(port, &["KEYS", "*"]);
    assert!(out.status.success(), "{}", stderr(&out));
    assert_eq!(out.stdout.iter().filter(|&&b| b == b'\n').count(), keys);
    assert!(started.elapsed() < Duration::from_secs(60));
}

#[test]
fn a_closed_stdout_ends_quietly() {
    let port = start_server(|engine| {
        for i in 0..200_000 {
            engine.execute(&[
                Bytes::from_static(b"SET"),
                Bytes::from(format!("k{i}")),
                Bytes::from_static(b"v"),
            ]);
        }
    });
    let mut child = Command::new(CLI)
        .args(["-p", &port.to_string(), "KEYS", "*"])
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()
        .unwrap();
    // Read a little, then hang up, as `| head` does.
    let mut first = [0; 16];
    child.stdout.as_mut().unwrap().read_exact(&mut first).unwrap();
    drop(child.stdout.take());
    let out = child.wait_with_output().unwrap();
    let err = stderr(&out);
    assert!(!err.contains("panicked"), "{err}");
    assert!(out.status.success() || out.status.code().is_none(), "{:?}", out.status);
}

/// Every command in the CLI's help table is one the server knows.
#[test]
fn the_command_table_matches_the_server() {
    let engine = Engine::new(Store::new(1));
    for cmd in commands::COMMANDS {
        let reply = engine.execute(&[Bytes::from_static(cmd.name.as_bytes())]);
        if let Resp::Error(message) = &reply {
            assert!(
                !message.starts_with(b"ERR unknown command"),
                "{} is in the CLI's table but the server does not know it",
                cmd.name
            );
        }
    }
}

/// A producer that waits for each reply before writing the next command
/// gets it: replies are not held back until standard input closes.
#[test]
fn piped_replies_arrive_before_standard_input_closes() {
    let port = start_server(|_| {});
    let mut child = Command::new(CLI)
        .args(["-p", &port.to_string()])
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()
        .unwrap();
    let mut stdin = child.stdin.take().unwrap();
    let mut stdout = child.stdout.take().unwrap();
    for round in 1..=3 {
        stdin.write_all(b"INCR n\n").unwrap();
        stdin.flush().unwrap();
        let expected = format!("{round}\n");
        let mut got = vec![0; expected.len()];
        stdout.read_exact(&mut got).unwrap();
        assert_eq!(String::from_utf8(got).unwrap(), expected);
    }
    drop(stdin);
    assert!(child.wait().unwrap().success());
}

/// Large replies and large commands in one input do not deadlock: more data
/// each way than the socket buffers hold.
#[test]
fn large_replies_and_large_commands_together() {
    let big = "x".repeat(1024 * 1024);
    let port = start_server(|engine| {
        engine.execute(&[
            Bytes::from_static(b"SET"),
            Bytes::from_static(b"big"),
            Bytes::from(big.clone()),
        ]);
    });
    let mut input = String::new();
    for _ in 0..40 {
        input.push_str("GET big\n");
    }
    for i in 0..40 {
        input.push_str(&format!("SET k{i} {big}\n"));
    }
    let out = cli_stdin(port, &[], input.as_bytes());
    assert!(out.status.success(), "{}", stderr(&out));
    let text = stdout(&out);
    let lines: Vec<&str> = text.lines().collect();
    assert_eq!(lines.len(), 80);
    assert!(lines[..40].iter().all(|l| *l == big));
    assert!(lines[40..].iter().all(|l| *l == "OK"));
}
