//! `cachyon-cli`: the command-line client for Cachyon.
//!
//! Runs one command given as arguments, the commands piped to it on standard
//! input, or an interactive prompt; or, as `bench` and `latency`, measures
//! the server.
//!
//! Exit codes: 0 when every command succeeded, 1 when the server answered
//! any command with an error, 2 for a usage or connection problem.

mod bench;
mod client;
mod cluster;
mod commands;
mod format;
mod histogram;
mod latency;
mod reply;
mod repl;

use client::Client;
use format::{format, Mode};
use reply::Reply;
use std::io::{self, BufRead, IsTerminal, Write};
use std::process::ExitCode;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{mpsc, Arc};
use std::time::Duration;

const USAGE: &str = "\
Usage: cachyon-cli [OPTIONS] [COMMAND [ARG ...]]
       cachyon-cli [OPTIONS] --cluster <SUBCOMMAND> [ARGS] [CLUSTER OPTIONS]
       cachyon-cli [OPTIONS] bench [BENCH OPTIONS]
       cachyon-cli [OPTIONS] latency [LATENCY OPTIONS]

With a command, run it and print the reply. Without one, read commands
from standard input if it is piped, or else open an interactive prompt.

Tools:
  --cluster SUBCOMMAND  manage a Cachyon Cluster (create, check, info,
                        add-node, del-node, reshard, rebalance, fix, call;
                        try 'cachyon-cli --cluster help')
  bench                 load the server and report ops/s and latency
                        percentiles (cachyon-cli bench --help)
  latency               measure PING round trips, like redis-cli --latency
                        (cachyon-cli latency --help)

The first word after the options picks a tool only if it is exactly
'bench' or 'latency' in lower case. Any other word starts a command, and
'--' ends the options so that what follows is always a command: run a
server command or key named bench as 'cachyon-cli -- bench ...' (or in
upper case, 'cachyon-cli LATENCY DOCTOR').

Options:
  -h, --host HOST       server host (default: 127.0.0.1)
  -p, --port PORT       server port (default: 6379)
  -a, --pass PASSWORD   password to use when connecting
      --user USER       ACL username to authenticate with
  -n DB                 database number
  -u, --url URL         cachyon://[USER:PASSWORD@]HOST[:PORT][/DB]
                        (redis://... also works)
  -c                    enable cluster mode (follow MOVED / ASK redirects)
      --raw             print values as they are, one per line
                        (the default when output is not a terminal)
      --no-raw          print typed, quoted values even when piped
      --json            print each reply as one line of JSON
  -r, --repeat N        run the command N times
  -i, --interval SECS   wait SECS between repeats (decimals allowed)
      --connect-timeout SECS
                        give up connecting after SECS (default: 5)
      --help            show this help
      --version         show the version
      --                end of options: the rest is a command

Exit status: 0 on success, 1 if the server answered any command with an
error, 2 for a usage or connection problem.

Examples:
  cachyon-cli SET greeting hello
  cachyon-cli -c -p 7001 GET foo
  cachyon-cli --cluster create 127.0.0.1:7001 ... --cluster-replicas 1 --cluster-yes
  cachyon-cli --json HGETALL user:1
  printf 'SET a 1\\nINCR a\\n' | cachyon-cli
  cachyon-cli bench -t set,get -c 50 -P 16
  cachyon-cli latency -n 100
";

/// Where to connect.
#[derive(Clone)]
pub struct Target {
    pub(crate) host: String,
    pub(crate) port: u16,
    pub(crate) user: Option<String>,
    pub(crate) password: Option<String>,
    pub(crate) db: Option<u32>,
    pub(crate) timeout: Duration,
}

/// Failure opening a connection, authenticating, or selecting a database.
pub enum ConnectError {
    Io(io::Error),
    Auth { message: String },
    Select { db: u32, message: String },
}

impl ConnectError {
    pub fn exit_code(&self) -> i32 {
        match self {
            ConnectError::Io(_) => 2,
            ConnectError::Auth { .. } | ConnectError::Select { .. } => 1,
        }
    }
}

impl Default for Target {
    fn default() -> Self {
        Target {
            host: "127.0.0.1".to_string(),
            port: 6379,
            user: None,
            password: None,
            db: None,
            timeout: Duration::from_secs(5),
        }
    }
}

fn auth_client(client: &mut Client, user: Option<&str>, password: &str) -> Result<(), ConnectError> {
    let reply = match user.filter(|u| !u.is_empty()) {
        Some(user) => client.call([b"AUTH".as_slice(), user.as_bytes(), password.as_bytes()]),
        None => client.call([b"AUTH".as_slice(), password.as_bytes()]),
    }
    .map_err(ConnectError::Io)?;
    match reply {
        Reply::Error(message) => Err(ConnectError::Auth {
            message: String::from_utf8_lossy(&message).into_owned(),
        }),
        _ => Ok(()),
    }
}

fn select_db(client: &mut Client, db: u32) -> Result<(), ConnectError> {
    let db_arg = db.to_string();
    match client
        .call([b"SELECT".as_slice(), db_arg.as_bytes()])
        .map_err(ConnectError::Io)?
    {
        Reply::Error(message) => Err(ConnectError::Select {
            db,
            message: String::from_utf8_lossy(&message).into_owned(),
        }),
        _ => Ok(()),
    }
}

impl Target {
    pub fn connect(&self) -> Result<Client, ConnectError> {
        let mut client =
            Client::connect(&self.host, self.port, self.timeout).map_err(ConnectError::Io)?;
        if let Some(password) = &self.password {
            auth_client(&mut client, self.user.as_deref(), password)?;
        }
        if let Some(db) = self.db {
            select_db(&mut client, db)?;
        }
        Ok(client)
    }

    pub fn connect_stream(&self) -> Result<std::net::TcpStream, ConnectError> {
        let stream =
            client::connect_stream(&self.host, self.port, self.timeout).map_err(ConnectError::Io)?;
        if self.password.is_some() || self.db.is_some() {
            let mut client = Client::from_stream(stream).map_err(ConnectError::Io)?;
            if let Some(password) = &self.password {
                auth_client(&mut client, self.user.as_deref(), password)?;
            }
            if let Some(db) = self.db {
                select_db(&mut client, db)?;
            }
            return Ok(client.into_stream());
        }
        Ok(stream)
    }

    pub fn label(&self) -> String {
        if self.host.contains(':') {
            format!("[{}]:{}", self.host, self.port)
        } else {
            format!("{}:{}", self.host, self.port)
        }
    }

    pub fn connect_error(&self, error: &ConnectError) -> String {
        match error {
            ConnectError::Io(error) => {
                format!("Could not connect to Cachyon at {}: {error}", self.label())
            }
            ConnectError::Auth { message } => {
                format!("Could not authenticate at {}: {message}", self.label())
            }
            ConnectError::Select { db, message } => {
                format!(
                    "Could not select database {db} at {}: {message}",
                    self.label()
                )
            }
        }
    }
}

struct Options {
    target: Target,
    mode: Option<Mode>,
    repeat: u64,
    interval: Duration,
    cluster_mode: bool,
    command: Vec<Vec<u8>>,
}

enum Parsed {
    Run(Options),
    Bench(Target, bench::Config),
    Latency(Target, latency::Config),
    Cluster(Target, cluster::Command),
    Exit(ExitCode),
}

fn main() -> ExitCode {
    let options = match parse_args(std::env::args_os().skip(1).map(os_bytes).collect()) {
        Ok(Parsed::Run(options)) => options,
        Ok(Parsed::Bench(target, config)) => return ExitCode::from(bench::run(&target, &config) as u8),
        Ok(Parsed::Latency(target, config)) => {
            return ExitCode::from(latency::run(&target, &config) as u8)
        }
        Ok(Parsed::Cluster(target, command)) => {
            return ExitCode::from(cluster::run(&target, &command) as u8)
        }
        Ok(Parsed::Exit(code)) => return code,
        Err(message) => {
            let help = match message.split_once(':') {
                Some((tool @ ("bench" | "latency"), _)) => format!("cachyon-cli {tool} --help"),
                Some(("cluster", _)) => "cachyon-cli --cluster help".to_string(),
                _ => "cachyon-cli --help".to_string(),
            };
            eprintln!("cachyon-cli: {message}\nTry '{help}'.");
            return ExitCode::from(2);
        }
    };
    let stdout_tty = io::stdout().is_terminal();
    let code = if !options.command.is_empty() {
        let mode = options.mode.unwrap_or(if stdout_tty { Mode::Human } else { Mode::Raw });
        one_shot(&options, mode)
    } else if io::stdin().is_terminal() {
        repl::run(
            &options.target,
            options.mode.unwrap_or(Mode::Human),
            options.cluster_mode,
        )
    } else {
        let mode = options.mode.unwrap_or(if stdout_tty { Mode::Human } else { Mode::Raw });
        piped(&options.target, mode)
    };
    ExitCode::from(code as u8)
}

#[cfg(unix)]
fn os_bytes(arg: std::ffi::OsString) -> Vec<u8> {
    use std::os::unix::ffi::OsStringExt;
    arg.into_vec()
}

#[cfg(not(unix))]
fn os_bytes(arg: std::ffi::OsString) -> Vec<u8> {
    arg.to_string_lossy().into_owned().into_bytes()
}

/// Handle `name` if it is an option that says where to connect; `value`
/// takes the option's argument. Shared by the tools' own option parsers.
pub(crate) fn target_option(
    target: &mut Target,
    name: &str,
    value: &mut dyn FnMut() -> Result<String, String>,
) -> Result<bool, String> {
    match name {
        "-h" | "--host" => target.host = value()?,
        "-p" | "--port" => target.port = parse_port(&value()?)?,
        "-a" | "--pass" => target.password = Some(value()?),
        "--user" => {
            let user = value()?;
            target.user = (!user.is_empty()).then_some(user);
        }
        "-u" | "--url" => {
            let parsed = parse_url(&value()?)?;
            target.host = parsed.host;
            target.port = parsed.port;
            if parsed.has_auth {
                target.user = parsed.user;
                target.password = parsed.password;
            }
            if parsed.db.is_some() {
                target.db = parsed.db;
            }
        }
        "--connect-timeout" => target.timeout = parse_seconds(name, &value()?)?,
        _ => return Ok(false),
    }
    Ok(true)
}

fn parse_args(args: Vec<Vec<u8>>) -> Result<Parsed, String> {
    let mut target = Target::default();
    let mut mode = None;
    let mut repeat = 1;
    let mut interval = Duration::ZERO;
    let mut cluster_mode = false;
    let mut args = args.into_iter();
    let mut command = Vec::new();
    while let Some(arg) = args.next() {
        let text = String::from_utf8_lossy(&arg).into_owned();
        // The first argument that is not an option starts the command; the
        // rest belong to it, even if they look like options.
        if text == "--" {
            command.extend(args.by_ref());
            break;
        }
        if !text.starts_with('-') || text == "-" {
            if text == "bench" || text == "latency" {
                if repeat != 1 || !interval.is_zero() {
                    return Err(format!("--repeat and --interval do not apply to {text}"));
                }
                let json = mode == Some(Mode::Json);
                let rest = args.collect();
                let tool = |e: String| format!("{text}: {e}");
                return Ok(if text == "bench" {
                    match bench::parse(rest, &mut target, json).map_err(tool)? {
                        Some(config) => Parsed::Bench(target, config),
                        None => Parsed::Exit(ExitCode::SUCCESS),
                    }
                } else {
                    match latency::parse(rest, &mut target, json).map_err(tool)? {
                        Some(config) => Parsed::Latency(target, config),
                        None => Parsed::Exit(ExitCode::SUCCESS),
                    }
                });
            }
            command.push(arg);
            command.extend(args.by_ref());
            break;
        }
        let mut value = || -> Result<String, String> {
            args.next()
                .map(|v| String::from_utf8_lossy(&v).into_owned())
                .ok_or_else(|| format!("{text} needs a value"))
        };
        if target_option(&mut target, &text, &mut value)? {
            continue;
        }
        match text.as_str() {
            "--help" => {
                print!("{USAGE}");
                return Ok(Parsed::Exit(ExitCode::SUCCESS));
            }
            "--version" => {
                println!("cachyon-cli {}", env!("CARGO_PKG_VERSION"));
                return Ok(Parsed::Exit(ExitCode::SUCCESS));
            }
            "--raw" => mode = Some(Mode::Raw),
            "--no-raw" => mode = Some(Mode::Human),
            "--json" => mode = Some(Mode::Json),
            "-c" => cluster_mode = true,
            "--cluster" => {
                let rest: Vec<Vec<u8>> = args.collect();
                return Ok(match cluster::parse(rest, &mut target)
                    .map_err(|e| format!("cluster: {e}"))?
                {
                    Some(cmd) => Parsed::Cluster(target, cmd),
                    None => Parsed::Exit(ExitCode::SUCCESS),
                });
            }
            "-n" => target.db = Some(parse_db_option(&value()?)?),
            "-r" | "--repeat" => {
                let v = value()?;
                repeat = v
                    .parse::<u64>()
                    .ok()
                    .filter(|&n| n > 0)
                    .ok_or_else(|| format!("--repeat needs a positive whole number, not {v:?}"))?;
            }
            "-i" | "--interval" => interval = parse_seconds(&text, &value()?)?,
            _ => return Err(format!("unknown option {text}")),
        }
    }
    Ok(Parsed::Run(Options {
        target,
        mode,
        repeat,
        interval,
        cluster_mode,
        command,
    }))
}

fn parse_port(text: &str) -> Result<u16, String> {
    text.parse::<u16>()
        .ok()
        .filter(|&p| p > 0)
        .ok_or_else(|| format!("invalid port {text:?}"))
}

fn parse_seconds(option: &str, text: &str) -> Result<Duration, String> {
    text.parse::<f64>()
        .ok()
        .filter(|s| s.is_finite() && *s >= 0.0)
        .map(Duration::from_secs_f64)
        .ok_or_else(|| format!("{option} needs a number of seconds, not {text:?}"))
}

fn parse_db_option(raw: &str) -> Result<u32, String> {
    if raw.is_empty() || !raw.bytes().all(|b| b.is_ascii_digit()) {
        return Err(format!("invalid database {raw:?}"));
    }
    raw.parse::<u32>()
        .map_err(|_| format!("invalid database {raw:?}"))
}

fn parse_db(raw: &str, url: &str) -> Result<u32, String> {
    if raw.contains('/') || !raw.bytes().all(|b| b.is_ascii_digit()) {
        return Err(format!("invalid database {raw:?} in URL {url:?}"));
    }
    raw.parse::<u32>()
        .map_err(|_| format!("invalid database {raw:?} in URL {url:?}"))
}

#[derive(Debug, PartialEq, Eq)]
struct ParsedUrl {
    host: String,
    port: u16,
    user: Option<String>,
    password: Option<String>,
    has_auth: bool,
    db: Option<u32>,
}

/// `cachyon://[[user]:password@]host[:port][/db]` or `redis://...`
/// (also `cachyon://password@host[:port][/db]`).
fn parse_url(url: &str) -> Result<ParsedUrl, String> {
    let rest = url
        .strip_prefix("cachyon://")
        .or_else(|| url.strip_prefix("redis://"))
        .ok_or_else(|| format!("URL must start with cachyon:// or redis://, not {url:?}"))?;
    let (authority, path) = match rest.split_once('/') {
        Some((authority, path)) => (authority, Some(path)),
        None => (rest, None),
    };
    let (userinfo, hostport) = match authority.rsplit_once('@') {
        Some((userinfo, hostport)) => (Some(userinfo), hostport),
        None => (None, authority),
    };
    let (user, password, has_auth) = match userinfo {
        None | Some("") => (None, None, false),
        Some(info) => match info.split_once(':') {
            Some(("", "")) => (None, None, false),
            Some(("", pass)) => (None, Some(pass.to_string()), true),
            Some((user, pass)) => (Some(user.to_string()), Some(pass.to_string()), true),
            None => (None, Some(info.to_string()), true),
        },
    };
    let db = match path {
        None | Some("") => None,
        Some(raw) => Some(parse_db(raw, url)?),
    };
    let (host, port) = if let Some(inner) = hostport.strip_prefix('[') {
        let (host, after) = inner
            .split_once(']')
            .ok_or_else(|| format!("unclosed [ in {url:?}"))?;
        let port = if after.is_empty() {
            None
        } else {
            Some(after.strip_prefix(':').ok_or_else(|| format!("invalid port in {url:?}"))?)
        };
        (host, port)
    } else {
        match hostport.rsplit_once(':') {
            Some((host, port)) => (host, Some(port)),
            None => (hostport, None),
        }
    };
    let host = if host.is_empty() { "127.0.0.1" } else { host };
    let port = match port {
        Some(port) => parse_port(port)?,
        None => 6379,
    };
    Ok(ParsedUrl {
        host: host.to_string(),
        port,
        user,
        password,
        has_auth,
        db,
    })
}

/// Print `reply`. An error reply goes to standard error in raw mode, so that
/// a script reading standard output sees only values.
fn emit(reply: &Reply, mode: Mode) -> io::Result<()> {
    let text = format(reply, mode);
    if mode == Mode::Raw && reply.is_error() {
        io::stderr().write_all(&text)
    } else {
        io::stdout().write_all(&text)
    }
}

/// Exit code for a failed write: a closed pipe (`| head`) is not a failure.
fn write_failed(error: &io::Error) -> i32 {
    if error.kind() == io::ErrorKind::BrokenPipe {
        0
    } else {
        eprintln!("cachyon-cli: cannot write output: {error}");
        2
    }
}

/// Execute one command, following `MOVED` / `ASK` redirects up to 5 hops when
/// `cluster_mode` is enabled. Updates `target` and `client` on `MOVED`.
pub(crate) fn call_with_redirects(
    target: &mut Target,
    client: &mut Client,
    args: &[&[u8]],
    cluster_mode: bool,
    announce_redirect: bool,
) -> Result<Reply, String> {
    let mut reply = client
        .call(args.iter().copied())
        .map_err(|e| format!("connection lost: {e}"))?;
    if !cluster_mode {
        return Ok(reply);
    }
    for _ in 0..5 {
        let Reply::Error(ref msg) = reply else {
            return Ok(reply);
        };
        let Some((kind, slot, host, port)) = cluster::parse_redirect(msg) else {
            return Ok(reply);
        };
        let next_target = Target {
            host: host.clone(),
            port,
            user: target.user.clone(),
            password: target.password.clone(),
            db: None,
            timeout: target.timeout,
        };
        let mut next_client = next_target
            .connect()
            .map_err(|e| next_target.connect_error(&e))?;
        if kind == "ASK" {
            let _ = next_client
                .call([b"ASKING".as_slice()])
                .map_err(|e| format!("connection lost during ASKING: {e}"))?;
            reply = next_client
                .call(args.iter().copied())
                .map_err(|e| format!("connection lost after ASK redirect: {e}"))?;
        } else {
            if announce_redirect {
                println!(
                    "-> Redirected to slot [{slot}] located at {}",
                    next_target.label()
                );
            }
            *target = next_target;
            *client = next_client;
            reply = client
                .call(args.iter().copied())
                .map_err(|e| format!("connection lost after MOVED redirect: {e}"))?;
        }
    }
    Ok(reply)
}

fn one_shot(options: &Options, mode: Mode) -> i32 {
    let mut target = options.target.clone();
    let mut client = match target.connect() {
        Ok(client) => client,
        Err(error) => {
            eprintln!("{}", target.connect_error(&error));
            return error.exit_code();
        }
    };
    let cmd_slices: Vec<&[u8]> = options.command.iter().map(Vec::as_slice).collect();
    let mut failed = false;
    for i in 0..options.repeat {
        if i > 0 && !options.interval.is_zero() {
            std::thread::sleep(options.interval);
        }
        let reply = match call_with_redirects(
            &mut target,
            &mut client,
            &cmd_slices,
            options.cluster_mode,
            false,
        ) {
            Ok(reply) => reply,
            Err(error) => {
                eprintln!("cachyon-cli: {error}");
                return 2;
            }
        };
        failed |= reply.is_error();
        if let Err(error) = emit(&reply, mode) {
            return write_failed(&error);
        }
    }
    i32::from(failed)
}

/// Run the commands piped on standard input. One thread sends each command
/// as soon as its line arrives (flushing whenever standard input has nothing
/// more buffered) while another prints replies as they come, so a slow
/// producer sees each reply promptly and large replies never stall the
/// sending of large commands.
fn piped(target: &Target, mode: Mode) -> i32 {
    let client = match target.connect() {
        Ok(client) => client,
        Err(error) => {
            eprintln!("{}", target.connect_error(&error));
            return error.exit_code();
        }
    };
    let (mut sender, mut receiver) = client.split();
    let failed = Arc::new(AtomicBool::new(false));
    // One message per command sent: the printer reads that many replies.
    let (sent, pending) = mpsc::channel::<()>();
    let printer = {
        let failed = Arc::clone(&failed);
        std::thread::spawn(move || -> i32 {
            for () in pending {
                let reply = match receiver.read() {
                    Ok(reply) => reply,
                    Err(error) => {
                        eprintln!("cachyon-cli: connection lost: {error}");
                        receiver.close();
                        return 2;
                    }
                };
                if reply.is_error() {
                    failed.store(true, Ordering::Relaxed);
                }
                if let Err(error) = emit(&reply, mode) {
                    receiver.close();
                    return write_failed(&error);
                }
            }
            0
        })
    };

    let mut stdin = io::BufReader::with_capacity(64 * 1024, io::stdin());
    let mut line = Vec::new();
    let mut input_code = 0;
    loop {
        line.clear();
        match stdin.read_until(b'\n', &mut line) {
            Ok(0) => break,
            Ok(_) => {}
            Err(error) => {
                eprintln!("cachyon-cli: cannot read standard input: {error}");
                input_code = 2;
                break;
            }
        }
        let text = line.strip_suffix(b"\n").unwrap_or(&line);
        let text = text.strip_suffix(b"\r").unwrap_or(text);
        let first = text.iter().find(|b| !b.is_ascii_whitespace());
        if first.is_some() && first != Some(&b'#') {
            match cachyon::resp::split_inline(text) {
                Ok(args) if !args.is_empty() => {
                    // A failure here means the printer has stopped and closed
                    // the connection; it reports why.
                    if sender.send(args.iter().map(|a| a.as_ref())).is_err()
                        || sent.send(()).is_err()
                    {
                        break;
                    }
                }
                Ok(_) => {}
                Err(error) => {
                    eprintln!("(error) {error}: {}", String::from_utf8_lossy(text));
                    failed.store(true, Ordering::Relaxed);
                }
            }
        }
        if stdin.buffer().is_empty() && sender.flush().is_err() {
            break;
        }
    }
    let _ = sender.flush();
    drop(sent);
    let printer_code = printer.join().unwrap_or(2);
    if printer_code != 0 {
        printer_code
    } else if input_code != 0 {
        input_code
    } else {
        i32::from(failed.load(Ordering::Relaxed))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn args(list: &[&str]) -> Vec<Vec<u8>> {
        list.iter().map(|a| a.as_bytes().to_vec()).collect()
    }

    fn run(list: &[&str]) -> Options {
        match parse_args(args(list)).unwrap() {
            Parsed::Run(options) => options,
            _ => panic!("not a command"),
        }
    }

    #[test]
    fn options_stop_at_the_command() {
        let o = run(&["-p", "7000", "--json", "SET", "k", "--raw"]);
        assert_eq!(o.target.port, 7000);
        assert_eq!(o.mode, Some(Mode::Json));
        assert_eq!(o.command, args(&["SET", "k", "--raw"]));
    }

    #[test]
    fn tools_are_exact_lower_case_words_and_double_dash_escapes_them() {
        match parse_args(args(&["-p", "7000", "--json", "bench", "-n", "10"])).unwrap() {
            Parsed::Bench(target, config) => {
                assert_eq!(target.port, 7000);
                assert!(config.json);
                assert_eq!(config.limit, bench::Limit::Requests(10));
            }
            _ => panic!("not bench"),
        }
        match parse_args(args(&["latency", "-p", "7001", "-n", "3"])).unwrap() {
            Parsed::Latency(target, config) => {
                assert_eq!(target.port, 7001);
                assert_eq!(config.samples, Some(3));
            }
            _ => panic!("not latency"),
        }
        assert_eq!(run(&["--", "bench"]).command, args(&["bench"]));
        assert_eq!(run(&["--", "--raw"]).command, args(&["--raw"]));
        assert_eq!(run(&["BENCH", "x"]).command, args(&["BENCH", "x"]));
        assert_eq!(run(&["LATENCY", "DOCTOR"]).command, args(&["LATENCY", "DOCTOR"]));
        assert_eq!(run(&["SET", "bench", "1"]).command, args(&["SET", "bench", "1"]));
        assert!(run(&["--"]).command.is_empty());
        assert!(parse_args(args(&["-r", "2", "bench"])).is_err());
    }

    #[test]
    fn bad_options_are_reported() {
        assert!(parse_args(args(&["--bogus"])).is_err());
        assert!(parse_args(args(&["-p", "0"])).is_err());
        assert!(parse_args(args(&["-p"])).is_err());
        assert!(parse_args(args(&["-a"])).is_err());
        assert!(parse_args(args(&["--pass"])).is_err());
        assert!(parse_args(args(&["--user"])).is_err());
        assert!(parse_args(args(&["-n"])).is_err());
        assert!(parse_args(args(&["-n", "-1"])).is_err());
        assert!(parse_args(args(&["-n", "+1"])).is_err());
        assert!(parse_args(args(&["-n", "foo"])).is_err());
        assert!(parse_args(args(&["-n", "4294967296"])).is_err());
        assert!(parse_args(args(&["-r", "0", "PING"])).is_err());
    }

    #[test]
    fn urls_and_auth_db_options() {
        let url = |host: &str, port: u16, user: Option<&str>, password: Option<&str>, db: Option<u32>| {
            ParsedUrl {
                host: host.into(),
                port,
                has_auth: user.is_some() || password.is_some(),
                user: user.map(Into::into),
                password: password.map(Into::into),
                db,
            }
        };
        assert_eq!(parse_url("cachyon://db.local:7000").unwrap(), url("db.local", 7000, None, None, None));
        assert_eq!(parse_url("redis://localhost").unwrap(), url("localhost", 6379, None, None, None));
        assert_eq!(parse_url("cachyon://[::1]:6380/0").unwrap(), url("::1", 6380, None, None, Some(0)));
        assert_eq!(parse_url("cachyon://127.0.0.1:6379/2").unwrap(), url("127.0.0.1", 6379, None, None, Some(2)));
        assert_eq!(parse_url("redis://db.local/15").unwrap(), url("db.local", 6379, None, None, Some(15)));
        assert_eq!(parse_url("cachyon://db.local:7000/").unwrap(), url("db.local", 7000, None, None, None));
        assert_eq!(
            parse_url("cachyon://alice:s3cret@127.0.0.1:6380/3").unwrap(),
            url("127.0.0.1", 6380, Some("alice"), Some("s3cret"), Some(3))
        );
        assert_eq!(
            parse_url("redis://:s3cret@localhost:6379/1").unwrap(),
            url("localhost", 6379, None, Some("s3cret"), Some(1))
        );
        assert_eq!(
            parse_url("cachyon://s3cret@localhost").unwrap(),
            url("localhost", 6379, None, Some("s3cret"), None)
        );
        assert_eq!(
            parse_url("cachyon://alice:p@ss:w@rd@[::1]:6380/4").unwrap(),
            url("::1", 6380, Some("alice"), Some("p@ss:w@rd"), Some(4))
        );
        assert_eq!(
            parse_url("cachyon://:p@ss@[::1]/2").unwrap(),
            url("::1", 6379, None, Some("p@ss"), Some(2))
        );
        assert_eq!(
            parse_url("cachyon://alice:@127.0.0.1:6379").unwrap(),
            url("127.0.0.1", 6379, Some("alice"), Some(""), None)
        );

        let o = run(&["-u", "cachyon://127.0.0.1:6380/3", "GET", "k"]);
        assert_eq!(o.target.db, Some(3));
        assert_eq!(o.target.user, None);
        assert_eq!(o.target.password, None);

        // Explicit -a / --pass / --user / -n flags.
        let o = run(&["-a", "pw1", "-n", "4", "PING"]);
        assert_eq!(o.target.user, None);
        assert_eq!(o.target.password.as_deref(), Some("pw1"));
        assert_eq!(o.target.db, Some(4));

        let o = run(&["--user", "alice", "--pass", "s3cret", "-n", "0", "PING"]);
        assert_eq!(o.target.user.as_deref(), Some("alice"));
        assert_eq!(o.target.password.as_deref(), Some("s3cret"));
        assert_eq!(o.target.db, Some(0));

        // Flags after -u override the URL's credentials and database.
        let o = run(&[
            "-u",
            "cachyon://alice:old@db.local:7000/2",
            "--user",
            "bob",
            "-a",
            "new",
            "-n",
            "7",
            "PING",
        ]);
        assert_eq!(o.target.host, "db.local");
        assert_eq!(o.target.port, 7000);
        assert_eq!(o.target.user.as_deref(), Some("bob"));
        assert_eq!(o.target.password.as_deref(), Some("new"));
        assert_eq!(o.target.db, Some(7));

        // Empty --user resets back to default user (AUTH <password>).
        let o = run(&["-u", "cachyon://alice:pw@db.local:7000", "--user", "", "PING"]);
        assert_eq!(o.target.user, None);
        assert_eq!(o.target.password.as_deref(), Some("pw"));

        // -u after -a/-n overrides if present in URL, and preserves if omitted in URL.
        let o = run(&["--user", "alice", "-a", "pw1", "-n", "2", "-u", "cachyon://:pw2@other:7001/9", "PING"]);
        assert_eq!(o.target.host, "other");
        assert_eq!(o.target.port, 7001);
        assert_eq!(o.target.user, None);
        assert_eq!(o.target.password.as_deref(), Some("pw2"));
        assert_eq!(o.target.db, Some(9));

        let o = run(&["--user", "alice", "-a", "pw1", "-n", "2", "-u", "cachyon://other:7001", "PING"]);
        assert_eq!(o.target.host, "other");
        assert_eq!(o.target.port, 7001);
        assert_eq!(o.target.user.as_deref(), Some("alice"));
        assert_eq!(o.target.password.as_deref(), Some("pw1"));
        assert_eq!(o.target.db, Some(2));

        // Top-level -n selects DB while bench/latency -n still controls requests/samples.
        match parse_args(args(&["-n", "5", "--user", "alice", "-a", "pw", "bench", "-n", "20"])).unwrap() {
            Parsed::Bench(target, config) => {
                assert_eq!(target.db, Some(5));
                assert_eq!(target.user.as_deref(), Some("alice"));
                assert_eq!(target.password.as_deref(), Some("pw"));
                assert_eq!(config.limit, bench::Limit::Requests(20));
            }
            _ => panic!("not bench"),
        }
        match parse_args(args(&["-n", "6", "latency", "--pass", "pw", "-n", "4"])).unwrap() {
            Parsed::Latency(target, config) => {
                assert_eq!(target.db, Some(6));
                assert_eq!(target.password.as_deref(), Some("pw"));
                assert_eq!(config.samples, Some(4));
            }
            _ => panic!("not latency"),
        }

        assert!(parse_url("http://x").is_err());
        assert!(parse_url("cachyon://[::1:6379").is_err());
        assert!(parse_url("cachyon://[::1]junk").is_err());
        assert!(parse_url("cachyon://x:1/foo").is_err());
        assert!(parse_url("cachyon://x:1/1/2").is_err());
        assert!(parse_url("cachyon://x:1/-1").is_err());
        assert!(parse_url("cachyon://x:1/+1").is_err());
        assert!(parse_url("cachyon://x:1/4294967296").is_err());
    }
}
