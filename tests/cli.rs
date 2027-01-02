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
    start_server_with_options(server::Options::default(), prepare)
}

fn start_server_with_options(options: server::Options, prepare: impl FnOnce(&Engine)) -> u16 {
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
            server::serve_until(listener, engine, options, std::future::pending())
                .await
                .unwrap();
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

/// Every command in the CLI's help table is recognized by the server, and
/// every top-level command in the server's `COMMAND LIST` is in the CLI's
/// help table.
#[test]
fn the_command_table_matches_the_server() {
    use std::collections::BTreeSet;

    let engine = Engine::new(Store::new(1));
    let Resp::Array(listed) = engine.execute(&[
        Bytes::from_static(b"COMMAND"),
        Bytes::from_static(b"LIST"),
    ]) else {
        panic!("COMMAND LIST did not return an array");
    };
    let server_commands: BTreeSet<String> = listed
        .into_iter()
        .filter_map(|item| match item {
            Resp::Bulk(name) => Some(String::from_utf8(name.to_vec()).unwrap()),
            _ => None,
        })
        .filter(|name| !name.contains('|'))
        .map(|name| name.to_ascii_uppercase())
        .collect();

    for cmd in commands::COMMANDS {
        assert!(
            server_commands.contains(cmd.name),
            "{} is in the CLI's table but not in the server's COMMAND LIST",
            cmd.name
        );
        let info = engine.execute(&[
            Bytes::from_static(b"COMMAND"),
            Bytes::from_static(b"INFO"),
            Bytes::from_static(cmd.name.as_bytes()),
        ]);
        assert!(
            !matches!(&info, Resp::Array(entries) if entries.first() == Some(&Resp::Null)),
            "{} is in the CLI's table but COMMAND INFO does not recognize it",
            cmd.name
        );
    }

    let cli_commands: BTreeSet<&str> = commands::COMMANDS.iter().map(|cmd| cmd.name).collect();
    let missing: Vec<&String> = server_commands
        .iter()
        .filter(|name| !cli_commands.contains(name.as_str()))
        .collect();
    assert!(
        missing.is_empty(),
        "top-level commands in COMMAND LIST missing from src/bin/cli/commands.rs: {missing:?}"
    );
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

/// The number after `"name":` in a line of the bench's JSON report, the
/// first one at or after `from`.
fn json_number(text: &str, from: &str, name: &str) -> f64 {
    let start = text.find(from).unwrap_or_else(|| panic!("{from} not in {text}"));
    let key = format!("\"{name}\":");
    let at = start + text[start..].find(&key).unwrap_or_else(|| panic!("{name} not in {text}")) + key.len();
    let end = text[at..].find([',', '}']).unwrap() + at;
    text[at..end].parse().unwrap()
}

#[test]
fn bench_sends_every_request_exactly_once() {
    let port = start_server(|_| {});
    let out = cli(
        port,
        &["bench", "-t", "incr", "-k", "1", "-n", "5000", "-c", "4", "-T", "2", "-P", "16", "--json"],
    );
    assert!(out.status.success(), "{}", stderr(&out));
    let report = stdout(&out);
    assert_eq!(json_number(&report, "\"INCR\"", "requests"), 5000.0);
    assert_eq!(json_number(&report, "\"INCR\"", "errors"), 0.0);
    assert_eq!(stdout(&cli(port, &["GET", "counter:0"])), "5000\n");
}

#[test]
fn bench_json_report_is_consistent() {
    let port = start_server(|_| {});
    let out = cli(
        port,
        &["--json", "bench", "-t", "mixed,ping", "--ratio", "1:3", "-n", "4000", "-c", "8", "-P", "4"],
    );
    assert!(out.status.success(), "{}", stderr(&out));
    let report = stdout(&out);
    assert_eq!(report.lines().count(), 1, "{report}");
    assert!(report.starts_with("{\"tests\":[{\"test\":\"mixed\""), "{report}");
    assert!(report.contains("{\"test\":\"ping\""), "{report}");
    let sets = json_number(&report, "\"SET\"", "requests");
    let gets = json_number(&report, "\"GET\"", "requests");
    assert_eq!(sets + gets, 4000.0);
    // About a quarter SETs: far outside chance if the ratio were ignored.
    assert!((700.0..1300.0).contains(&sets), "{sets} SETs");
    for command in ["\"SET\"", "\"GET\"", "\"ALL\"", "\"PING\""] {
        let p = |name| json_number(&report, command, name);
        assert!(p("min_ms") <= p("p50_ms"), "{command}");
        assert!(p("p50_ms") <= p("p99_ms"), "{command}");
        assert!(p("p99_ms") <= p("p999_ms"), "{command}");
        assert!(p("p999_ms") <= p("max_ms"), "{command}");
        assert!(p("ops_per_sec") > 0.0, "{command}");
    }
}

#[test]
fn bench_preload_fills_the_key_space_with_ttls() {
    let port = start_server(|_| {});
    let out = cli(
        port,
        &["bench", "--preload", "-k", "100", "-t", "get", "-n", "500", "-d", "10", "--ttl", "1000"],
    );
    assert!(out.status.success(), "{}", stderr(&out));
    let text = stdout(&out);
    assert!(text.starts_with("Preloaded 100 keys"), "{text}");
    assert!(text.contains("== get =="), "{text}");
    assert!(text.lines().any(|l| l.starts_with("GET ")), "{text}");
    assert_eq!(stdout(&cli(port, &["DBSIZE"])), "100\n");
    assert_eq!(stdout(&cli(port, &["GET", "key:42"])), format!("{}\n", "x".repeat(10)));
    let ttl: i64 = stdout(&cli(port, &["TTL", "key:99"])).trim().parse().unwrap();
    assert!((990..=1000).contains(&ttl), "{ttl}");
}

#[test]
fn bench_counts_error_replies_and_exits_1() {
    let port = start_server(|engine| {
        engine.execute(&[
            Bytes::from_static(b"SET"),
            Bytes::from_static(b"counter:0"),
            Bytes::from_static(b"text"),
        ]);
    });
    let out = cli(port, &["bench", "-t", "incr", "-k", "1", "-n", "100", "-c", "2", "--json"]);
    assert_eq!(out.status.code(), Some(1), "{}", stderr(&out));
    assert_eq!(json_number(&stdout(&out), "\"INCR\"", "errors"), 100.0);
}

/// A server that answers each pipeline of four PINGs one reply at a time,
/// 10 ms apart: each request must get its own latency, not the batch's.
#[test]
fn bench_times_each_pipelined_request_separately() {
    let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    let port = listener.local_addr().unwrap().port();
    std::thread::spawn(move || {
        let (mut socket, _) = listener.accept().unwrap();
        let mut received = Vec::new();
        let mut buf = [0; 1024];
        loop {
            let n = socket.read(&mut buf).unwrap();
            if n == 0 {
                return;
            }
            received.extend_from_slice(&buf[..n]);
            // PING encodes to 14 bytes; wait for a whole batch.
            while received.len() >= 4 * 14 {
                received.drain(..4 * 14);
                for _ in 0..4 {
                    std::thread::sleep(Duration::from_millis(10));
                    socket.write_all(b"+PONG\r\n").unwrap();
                }
            }
        }
    });
    let out = cli(port, &["bench", "-t", "ping", "-c", "1", "-P", "4", "-n", "8", "--json"]);
    assert!(out.status.success(), "{}", stderr(&out));
    let report = stdout(&out);
    let min = json_number(&report, "\"PING\"", "min_ms");
    let max = json_number(&report, "\"PING\"", "max_ms");
    let avg = json_number(&report, "\"PING\"", "avg_ms");
    // Replies come 10, 20, 30 and 40 ms after each batch is sent. Timing
    // the whole batch would make every request ~40 ms; sleeps may overshoot
    // on a busy machine, so check the spread rather than exact values.
    assert!(min >= 10.0, "min {min}: {report}");
    assert!(max >= 40.0, "max {max}: {report}");
    assert!(max - min >= 20.0, "min {min}, max {max}: {report}");
    assert!(avg >= 25.0 && avg < max - 5.0, "avg {avg}: {report}");
}

#[test]
fn a_command_named_like_a_tool_runs_after_double_dash() {
    let port = start_server(|_| {});
    let out = cli(port, &["--", "bench"]);
    assert_eq!(out.status.code(), Some(1));
    assert!(stderr(&out).contains("unknown command 'bench'"), "{}", stderr(&out));
    assert_eq!(stdout(&cli(port, &["SET", "bench", "1"])), "OK\n");
    assert_eq!(stdout(&cli(port, &["--", "GET", "bench"])), "1\n");
    let help = cli(port, &["bench", "--help"]);
    assert!(help.status.success());
    assert!(stdout(&help).starts_with("Usage: cachyon-cli [-h HOST] [-p PORT] bench"));
    let main_help = stdout(&cli(port, &["--help"]));
    assert!(main_help.contains("cachyon-cli -- bench"), "{main_help}");
    let bad = cli(port, &["bench", "--bogus"]);
    assert_eq!(bad.status.code(), Some(2));
    assert!(stderr(&bad).contains("Try 'cachyon-cli bench --help'"), "{}", stderr(&bad));
}

#[test]
fn latency_prints_min_avg_max() {
    let port = start_server(|_| {});
    let out = cli(port, &["latency", "-n", "20", "-i", "0"]);
    assert!(out.status.success(), "{}", stderr(&out));
    let text = stdout(&out);
    assert!(text.starts_with("min: "), "{text}");
    assert!(text.ends_with(" (20 samples) ms\n"), "{text}");
    let out = cli(port, &["latency", "-n", "5", "-i", "0.001", "--json"]);
    let json = stdout(&out);
    assert_eq!(json_number(&json, "{", "samples"), 5.0);
    let p = |name| json_number(&json, "{", name);
    assert!(p("min_ms") <= p("avg_ms") && p("avg_ms") <= p("max_ms"), "{json}");
    // Unreachable server: a connection error, exit 2.
    let closed = std::net::TcpListener::bind("127.0.0.1:0").unwrap().local_addr().unwrap().port();
    assert_eq!(cli(closed, &["latency", "-n", "1"]).status.code(), Some(2));
    assert_eq!(cli(closed, &["bench", "-n", "1"]).status.code(), Some(2));
}

/// A pipeline of large values is more than the socket buffers hold both
/// ways: the bench must read replies while it writes, or both sides wait.
#[test]
fn bench_large_pipelined_values_do_not_deadlock() {
    let port = start_server(|_| {});
    let out = cli(
        port,
        &["bench", "--preload", "-k", "4", "--ratio", "1:1", "-d", "300000", "-P", "32", "-c", "1", "-n", "128", "--json"],
    );
    assert!(out.status.success(), "{}", stderr(&out));
    let report = stdout(&out);
    assert_eq!(json_number(&report, "\"ALL\"", "requests"), 128.0);
    assert_eq!(json_number(&report, "\"ALL\"", "errors"), 0.0);
    assert_eq!(cli(port, &["GET", "key:3"]).stdout.len(), 300_000 + 1);
}

#[test]
fn bench_runs_for_a_duration() {
    let port = start_server(|_| {});
    let started = Instant::now();
    let out = cli(port, &["bench", "-t", "set", "--duration", "0.3", "-c", "4", "--json"]);
    assert!(out.status.success(), "{}", stderr(&out));
    assert!(started.elapsed() >= Duration::from_millis(300));
    let report = stdout(&out);
    assert!(json_number(&report, "\"SET\"", "requests") > 0.0, "{report}");
    let seconds = json_number(&report, "{\"test\"", "seconds");
    // The bench times its own run, which starts a little after the process:
    // it may report a hair under what it was asked for.
    assert!((0.29..5.0).contains(&seconds), "{report}");
}

#[test]
fn url_selects_database_and_reports_invalid_db() {
    let port = start_server(|_| {});
    let out = cli_stdin(port, &[], b"SELECT 2\nSET k in-db-2\n");
    assert!(out.status.success(), "{}", stderr(&out));

    // One-shot reads from DB 2 using cachyon:// and redis:// URLs.
    let url = format!("cachyon://127.0.0.1:{port}/2");
    let out = Command::new(CLI)
        .args(["-u", &url, "GET", "k"])
        .stdin(Stdio::null())
        .output()
        .unwrap();
    assert!(out.status.success(), "{}", stderr(&out));
    assert_eq!(stdout(&out), "in-db-2\n");

    let redis_url = format!("redis://127.0.0.1:{port}/2");
    let out = Command::new(CLI)
        .args(["-u", &redis_url, "GET", "k"])
        .stdin(Stdio::null())
        .output()
        .unwrap();
    assert!(out.status.success(), "{}", stderr(&out));
    assert_eq!(stdout(&out), "in-db-2\n");

    // DB 0 does not see DB 2's key.
    assert_eq!(stdout(&cli(port, &["GET", "k"])), "\n");

    // Piped mode also selects the URL database.
    let mut child = Command::new(CLI)
        .args(["-u", &url])
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()
        .unwrap();
    child.stdin.take().unwrap().write_all(b"GET k\n").unwrap();
    let out = child.wait_with_output().unwrap();
    assert!(out.status.success(), "{}", stderr(&out));
    assert_eq!(stdout(&out), "in-db-2\n");

    // bench and latency select the URL database cleanly.
    let out = Command::new(CLI)
        .args(["-u", &url, "bench", "-t", "get", "-k", "1", "-c", "1", "-n", "10", "--json"])
        .stdin(Stdio::null())
        .output()
        .unwrap();
    assert!(out.status.success(), "{}", stderr(&out));
    let out = Command::new(CLI)
        .args(["-u", &url, "latency", "-n", "2", "-i", "0"])
        .stdin(Stdio::null())
        .output()
        .unwrap();
    assert!(out.status.success(), "{}", stderr(&out));

    // Out-of-range DB fails cleanly with server error (exit 1).
    let bad_db_url = format!("cachyon://127.0.0.1:{port}/99");
    let out = Command::new(CLI)
        .args(["-u", &bad_db_url, "GET", "k"])
        .stdin(Stdio::null())
        .output()
        .unwrap();
    assert_eq!(out.status.code(), Some(1), "{}", stderr(&out));
    assert!(stderr(&out).contains("Could not select database 99"), "{}", stderr(&out));
    assert!(stderr(&out).contains("ERR DB index is out of range"), "{}", stderr(&out));

    // Invalid URL databases fail cleanly as usage errors (exit 2).
    for invalid in ["/foo", "/1/2", "/-1"] {
        let bad_url = format!("cachyon://127.0.0.1:{port}{invalid}");
        let out = Command::new(CLI)
            .args(["-u", &bad_url, "GET", "k"])
            .stdin(Stdio::null())
            .output()
            .unwrap();
        assert_eq!(out.status.code(), Some(2), "{invalid}: {}", stderr(&out));
        assert!(stderr(&out).contains("invalid database"), "{invalid}: {}", stderr(&out));
    }
}

#[test]
fn authentication_and_db_flags_and_urls() {
    let options = server::Options {
        requirepass: Some("rootpass".to_string()),
        ..server::Options::default()
    };
    let port = start_server_with_options(options, |_| {});

    // Unauthenticated commands are rejected with NOAUTH (exit 1).
    let out = cli(port, &["PING"]);
    assert_eq!(out.status.code(), Some(1), "{}", stderr(&out));
    assert!(stderr(&out).contains("NOAUTH"), "{}", stderr(&out));

    // Wrong password fails cleanly during connect AUTH with exit 1.
    let out = cli(port, &["-a", "wrongpass", "PING"]);
    assert_eq!(out.status.code(), Some(1), "{}", stderr(&out));
    assert!(stderr(&out).contains("Could not authenticate"), "{}", stderr(&out));
    assert!(stderr(&out).contains("WRONGPASS"), "{}", stderr(&out));

    // Default user authenticates with -a and --pass (sending 1-arg AUTH <pw>).
    let out = cli(port, &["-a", "rootpass", "PING"]);
    assert!(out.status.success(), "{}", stderr(&out));
    assert_eq!(stdout(&out), "PONG\n");

    let out = cli(port, &["--pass", "rootpass", "ACL", "WHOAMI"]);
    assert!(out.status.success(), "{}", stderr(&out));
    assert_eq!(stdout(&out), "default\n");

    // Configure an ACL user `alice` and test --user + -a + -n.
    let out = cli(
        port,
        &["-a", "rootpass", "ACL", "SETUSER", "alice", "on", ">s3cret", "~*", "&*", "+@all"],
    );
    assert!(out.status.success(), "{}", stderr(&out));
    assert_eq!(stdout(&out), "OK\n");

    let out = cli(port, &["--user", "alice", "-a", "s3cret", "ACL", "WHOAMI"]);
    assert!(out.status.success(), "{}", stderr(&out));
    assert_eq!(stdout(&out), "alice\n");

    // Wrong password for alice exits 1.
    let out = cli(port, &["--user", "alice", "-a", "wrong", "PING"]);
    assert_eq!(out.status.code(), Some(1), "{}", stderr(&out));
    assert!(stderr(&out).contains("WRONGPASS"), "{}", stderr(&out));

    // -n DB selects database 3 after authenticating.
    let out = cli(
        port,
        &["--user", "alice", "-a", "s3cret", "-n", "3", "SET", "k", "in-db-3"],
    );
    assert!(out.status.success(), "{}", stderr(&out));
    assert_eq!(stdout(&out), "OK\n");
    assert_eq!(stdout(&cli(port, &["-a", "rootpass", "GET", "k"])), "\n");
    assert_eq!(
        stdout(&cli(port, &["-a", "rootpass", "-n", "3", "GET", "k"])),
        "in-db-3\n"
    );

    // URLs with user:pass@, :pass@, and pass@ + /db.
    let alice_url = format!("cachyon://alice:s3cret@127.0.0.1:{port}/3");
    let out = Command::new(CLI)
        .args(["-u", &alice_url, "GET", "k"])
        .stdin(Stdio::null())
        .output()
        .unwrap();
    assert!(out.status.success(), "{}", stderr(&out));
    assert_eq!(stdout(&out), "in-db-3\n");

    let out = Command::new(CLI)
        .args(["-u", &alice_url, "ACL", "WHOAMI"])
        .stdin(Stdio::null())
        .output()
        .unwrap();
    assert!(out.status.success(), "{}", stderr(&out));
    assert_eq!(stdout(&out), "alice\n");

    for default_url in [
        format!("cachyon://:rootpass@127.0.0.1:{port}/3"),
        format!("redis://rootpass@127.0.0.1:{port}/3"),
    ] {
        let out = Command::new(CLI)
            .args(["-u", &default_url, "GET", "k"])
            .stdin(Stdio::null())
            .output()
            .unwrap();
        assert!(out.status.success(), "{default_url}: {}", stderr(&out));
        assert_eq!(stdout(&out), "in-db-3\n");
    }

    // Explicit -a and -n after -u override URL credentials and database.
    let bad_url = format!("cachyon://alice:badpass@127.0.0.1:{port}/0");
    let out = Command::new(CLI)
        .args(["-u", &bad_url, "-a", "s3cret", "-n", "3", "GET", "k"])
        .stdin(Stdio::null())
        .output()
        .unwrap();
    assert!(out.status.success(), "{}", stderr(&out));
    assert_eq!(stdout(&out), "in-db-3\n");

    // Piped, bench, and latency modes all support --user / -a / -n.
    let out = cli_stdin(
        port,
        &["--user", "alice", "-a", "s3cret", "-n", "3"],
        b"ACL WHOAMI\nGET k\n",
    );
    assert!(out.status.success(), "{}", stderr(&out));
    assert_eq!(stdout(&out), "alice\nin-db-3\n");

    let out = cli(
        port,
        &[
            "--user", "alice", "-a", "s3cret", "-n", "3", "bench", "-t", "ping", "-c", "2", "-T",
            "1", "-n", "20", "--json",
        ],
    );
    assert!(out.status.success(), "{}", stderr(&out));
    assert_eq!(json_number(&stdout(&out), "\"PING\"", "requests"), 20.0);

    let out = cli(
        port,
        &["--user", "alice", "-a", "s3cret", "-n", "3", "latency", "-n", "3", "-i", "0"],
    );
    assert!(out.status.success(), "{}", stderr(&out));
    assert!(stdout(&out).ends_with(" (3 samples) ms\n"));
}

#[test]
fn cluster_cli_create_check_info_redirect_add_rebalance_reshard_fix_del_call() {
    use cachyon::cluster::ClusterConfig;
    use std::path::PathBuf;

    let tmp_dir = std::env::temp_dir().join(format!(
        "cachyon-cli-cluster-test-{}-{}",
        std::process::id(),
        rand::random::<u32>()
    ));
    std::fs::create_dir_all(&tmp_dir).unwrap();

    struct ClusterTestNode {
        port: u16,
        _stop: tokio::sync::oneshot::Sender<()>,
    }

    let start_cluster_node = |idx: usize, dir: &PathBuf| -> ClusterTestNode {
        let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
        let port = listener.local_addr().unwrap().port();
        listener.set_nonblocking(true).unwrap();
        let engine = Arc::new(Engine::new(Store::new(4)));
        let cfg = ClusterConfig {
            enabled: true,
            config_file: dir.join(format!("nodes-{idx}.conf")),
            node_timeout_ms: 2000,
            cluster_port: Some(0),
            announce_ip: Some("127.0.0.1".to_string()),
            announce_port: Some(port),
            announce_bus_port: None,
            require_full_coverage: true,
            replica_no_failover: false,
        };
        let options = server::Options {
            cluster: Some(cfg),
            ..server::Options::default()
        };
        let (stop_tx, stop_rx) = tokio::sync::oneshot::channel::<()>();
        let eng_ready = Arc::clone(&engine);
        std::thread::spawn(move || {
            let runtime = tokio::runtime::Builder::new_multi_thread()
                .worker_threads(2)
                .enable_all()
                .build()
                .unwrap();
            runtime.block_on(async move {
                let listener = tokio::net::TcpListener::from_std(listener).unwrap();
                let _ = server::serve_until(listener, engine, options, async move {
                    let _ = stop_rx.await;
                })
                .await;
            });
        });
        let deadline = Instant::now() + Duration::from_secs(5);
        while !eng_ready.cluster().is_enabled() || eng_ready.cluster().bus_port() == 0 {
            assert!(Instant::now() < deadline, "cluster node {idx} did not init");
            std::thread::sleep(Duration::from_millis(10));
        }
        ClusterTestNode {
            port,
            _stop: stop_tx,
        }
    };

    // Start 7 nodes: 6 for initial 3P+3R cluster, plus 1 extra for add-node/rebalance/reshard/del-node.
    let nodes: Vec<ClusterTestNode> = (0..7).map(|i| start_cluster_node(i, &tmp_dir)).collect();
    let addrs: Vec<String> = nodes.iter().map(|n| format!("127.0.0.1:{}", n.port)).collect();

    let run_cli = |args: &[&str]| -> Output {
        Command::new(CLI)
            .args(args)
            .stdin(Stdio::null())
            .output()
            .unwrap()
    };

    // 1. --cluster create (3 primaries + 3 replicas)
    let create = run_cli(&[
        "--cluster",
        "create",
        &addrs[0],
        &addrs[1],
        &addrs[2],
        &addrs[3],
        &addrs[4],
        &addrs[5],
        "--cluster-replicas",
        "1",
        "--cluster-yes",
    ]);
    assert!(
        create.status.success(),
        "create failed:\nstdout={}\nstderr={}",
        stdout(&create),
        stderr(&create)
    );
    assert!(stdout(&create).contains("[OK] All 16384 slots covered."));

    // 2. --cluster check & --cluster info
    let check = run_cli(&["--cluster", "check", &addrs[0], "--cluster-search-multiple-owners"]);
    assert!(check.status.success(), "check failed: {}", stdout(&check));
    assert!(stdout(&check).contains("[OK] All nodes agree about slots configuration."));

    let info = run_cli(&["--cluster", "info", &addrs[0]]);
    assert!(info.status.success(), "info failed: {}", stdout(&info));
    assert!(stdout(&info).contains("in 3 masters (16384 slots)"));

    // 3. Populate 30 keys across slots via `cachyon-cli -c` (automatic MOVED redirect following!)
    for i in 0..30 {
        let k = format!("cli:k:{i}");
        let v = format!("val-{i}");
        let set = run_cli(&["-c", "-p", &nodes[0].port.to_string(), "SET", &k, &v]);
        assert!(
            set.status.success() && stdout(&set) == "OK\n",
            "SET {k} failed: stdout={} stderr={}",
            stdout(&set),
            stderr(&set)
        );
    }
    for i in 0..30 {
        let k = format!("cli:k:{i}");
        let v = format!("val-{i}\n");
        let get = run_cli(&["-c", "-p", &nodes[1].port.to_string(), "GET", &k]);
        assert!(get.status.success(), "GET {k} failed: {}", stderr(&get));
        assert_eq!(stdout(&get), v);
    }

    // 4. --cluster add-node (add 4th empty primary)
    let add = run_cli(&["--cluster", "add-node", &addrs[6], &addrs[0]]);
    assert!(
        add.status.success(),
        "add-node failed:\nstdout={}\nstderr={}",
        stdout(&add),
        stderr(&add)
    );
    let p4_id = stdout(&cli(nodes[6].port, &["CLUSTER", "MYID"])).trim().to_string();
    let p1_id = stdout(&cli(nodes[0].port, &["CLUSTER", "MYID"])).trim().to_string();

    // 5. --cluster rebalance --cluster-use-empty-masters (move ~4096 slots onto P4)
    let rebal = run_cli(&[
        "--cluster",
        "rebalance",
        &addrs[0],
        "--cluster-use-empty-masters",
        "--cluster-pipeline",
        "64",
    ]);
    assert!(
        rebal.status.success(),
        "rebalance failed:\nstdout={}\nstderr={}",
        stdout(&rebal),
        stderr(&rebal)
    );
    let check2 = run_cli(&["--cluster", "check", &addrs[0]]);
    assert!(check2.status.success(), "check after rebalance: {}", stdout(&check2));
    assert!(stdout(&check2).contains("in 4 masters (16384 slots)"));

    // All 30 keys survive rebalance intact via `-c`!
    for i in 0..30 {
        let k = format!("cli:k:{i}");
        let get = run_cli(&["-c", "-p", &nodes[6].port.to_string(), "GET", &k]);
        assert!(get.status.success());
        assert_eq!(stdout(&get), format!("val-{i}\n"));
    }

    // 6. --cluster reshard (drain all 4096 slots off P4 back to P1)
    let reshard = run_cli(&[
        "--cluster",
        "reshard",
        &addrs[0],
        "--cluster-from",
        &p4_id,
        "--cluster-to",
        &p1_id,
        "--cluster-slots",
        "4096",
        "--cluster-pipeline",
        "64",
        "--cluster-yes",
    ]);
    assert!(
        reshard.status.success(),
        "reshard failed:\nstdout={}\nstderr={}",
        stdout(&reshard),
        stderr(&reshard)
    );

    // 7. --cluster del-node (remove drained P4)
    let del = run_cli(&["--cluster", "del-node", &addrs[0], &p4_id]);
    assert!(
        del.status.success(),
        "del-node failed:\nstdout={}\nstderr={}",
        stdout(&del),
        stderr(&del)
    );

    // 8. --cluster fix on an intentionally left-open MIGRATING / IMPORTING slot (slot 0 on P1 -> P2)
    let p2_id = stdout(&cli(nodes[1].port, &["CLUSTER", "MYID"])).trim().to_string();
    assert!(cli(nodes[1].port, &["CLUSTER", "SETSLOT", "0", "IMPORTING", &p1_id]).status.success());
    assert!(cli(nodes[0].port, &["CLUSTER", "SETSLOT", "0", "MIGRATING", &p2_id]).status.success());
    let check_open = run_cli(&["--cluster", "check", &addrs[0]]);
    assert!(!check_open.status.success(), "expected check to report open slot");
    let fix = run_cli(&["--cluster", "fix", &addrs[0]]);
    assert!(
        fix.status.success(),
        "fix failed:\nstdout={}\nstderr={}",
        stdout(&fix),
        stderr(&fix)
    );
    assert!(stdout(&fix).contains("[OK] No open slots found."));
    assert!(stdout(&fix).contains("[OK] All 16384 slots covered."));

    // 9. --cluster call PING across all nodes
    let call = run_cli(&["--cluster", "call", &addrs[0], "PING"]);
    assert!(call.status.success(), "call failed: {}", stderr(&call));
    assert_eq!(stdout(&call).matches("PONG").count(), 6);

    // Final key verification after rebalance + reshard + del-node + fix!
    for i in 0..30 {
        let k = format!("cli:k:{i}");
        let get = run_cli(&["-c", "-p", &nodes[2].port.to_string(), "GET", &k]);
        assert!(get.status.success());
        assert_eq!(stdout(&get), format!("val-{i}\n"));
    }

    drop(nodes);
    let _ = std::fs::remove_dir_all(&tmp_dir);
}
