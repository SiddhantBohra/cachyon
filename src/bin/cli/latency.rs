//! `cachyon-cli latency`: round-trip time of PING, like `redis-cli --latency`.

use crate::Target;
use std::io::{self, IsTerminal, Write};
use std::time::{Duration, Instant};

pub const USAGE: &str = "\
Usage: cachyon-cli [-h HOST] [-p PORT] latency [OPTIONS]

Send PING over one connection again and again and print the minimum,
average and maximum round trip in milliseconds, like redis-cli --latency.
On a terminal the line updates in place until you press Ctrl-C; otherwise
a line is printed every second.

Options:
  -n, --samples N       stop after N PINGs and print the result
  -i, --interval SECS   wait SECS between PINGs (default: 0.01)
      --history SECS    start a new line, with fresh numbers, every SECS
      --json            print the result as JSON (needs --samples)
      --help            show this help

Also accepted here: -h/--host, -p/--port, -u/--url, -a/--pass, --user,
--connect-timeout.

Examples:
  cachyon-cli latency
  cachyon-cli latency -n 1000 -i 0
  cachyon-cli latency --history 15
";

#[derive(Debug)]
pub struct Config {
    pub samples: Option<u64>,
    pub interval: Duration,
    pub history: Option<Duration>,
    pub json: bool,
}

/// Parse the arguments after `latency`. `Ok(None)` means help was printed.
pub fn parse(args: Vec<Vec<u8>>, target: &mut Target, json: bool) -> Result<Option<Config>, String> {
    let mut config = Config {
        samples: None,
        interval: Duration::from_millis(10),
        history: None,
        json,
    };
    let mut args = args.into_iter();
    while let Some(arg) = args.next() {
        let text = String::from_utf8_lossy(&arg).into_owned();
        let mut value = || -> Result<String, String> {
            args.next()
                .map(|v| String::from_utf8_lossy(&v).into_owned())
                .ok_or_else(|| format!("{text} needs a value"))
        };
        if crate::target_option(target, &text, &mut value)? {
            continue;
        }
        match text.as_str() {
            "--help" => {
                print!("{USAGE}");
                return Ok(None);
            }
            "-n" | "--samples" => {
                let v = value()?;
                config.samples = Some(
                    v.parse::<u64>()
                        .ok()
                        .filter(|&n| n > 0)
                        .ok_or_else(|| format!("{text} needs a positive whole number, not {v:?}"))?,
                );
            }
            "-i" | "--interval" => config.interval = crate::parse_seconds(&text, &value()?)?,
            "--history" => {
                let d = crate::parse_seconds(&text, &value()?)?;
                if d.is_zero() {
                    return Err(format!("{text} needs more than 0 seconds"));
                }
                config.history = Some(d);
            }
            "--json" => config.json = true,
            _ => return Err(format!("unknown option {text}")),
        }
    }
    if config.json && config.samples.is_none() {
        return Err("--json needs --samples, so that there is an end".into());
    }
    Ok(Some(config))
}

#[derive(Clone, Copy)]
struct Window {
    count: u64,
    total: Duration,
    min: Duration,
    max: Duration,
}

impl Window {
    fn new() -> Window {
        Window {
            count: 0,
            total: Duration::ZERO,
            min: Duration::MAX,
            max: Duration::ZERO,
        }
    }

    fn add(&mut self, rtt: Duration) {
        self.count += 1;
        self.total += rtt;
        self.min = self.min.min(rtt);
        self.max = self.max.max(rtt);
    }

    fn ms(d: Duration) -> f64 {
        d.as_secs_f64() * 1000.0
    }

    fn avg(&self) -> f64 {
        Self::ms(self.total) / self.count.max(1) as f64
    }

    fn line(&self) -> String {
        format!(
            "min: {:.3}, max: {:.3}, avg: {:.3} ({} samples) ms",
            Self::ms(self.min),
            Self::ms(self.max),
            self.avg(),
            self.count
        )
    }

    fn json(&self) -> String {
        format!(
            "{{\"samples\":{},\"min_ms\":{:.4},\"avg_ms\":{:.4},\"max_ms\":{:.4}}}",
            self.count,
            Self::ms(self.min),
            self.avg(),
            Self::ms(self.max)
        )
    }
}

pub fn run(target: &Target, config: &Config) -> i32 {
    let mut client = match target.connect() {
        Ok(client) => client,
        Err(error) => {
            eprintln!("{}", target.connect_error(&error));
            return error.exit_code();
        }
    };
    let tty = io::stdout().is_terminal() && !config.json;
    let mut out = io::stdout().lock();
    let mut window = Window::new();
    let mut window_start = Instant::now();
    let mut last_print = Instant::now();
    let mut sent = 0;
    loop {
        let started = Instant::now();
        let reply = match client.call([&b"PING"[..]]) {
            Ok(reply) => reply,
            Err(error) => {
                eprintln!("cachyon-cli: connection lost: {error}");
                return 2;
            }
        };
        let rtt = started.elapsed();
        if reply.is_error() {
            let _ = out.write_all(&crate::format::format(&reply, crate::format::Mode::Human));
            return 1;
        }
        window.add(rtt);
        sent += 1;
        let done = config.samples.is_some_and(|n| sent >= n);
        let now = Instant::now();
        let result = if config.history.is_some_and(|h| now - window_start >= h) {
            // Close this window with a newline and start a fresh one.
            let line = window.line();
            window = Window::new();
            window_start = now;
            if tty {
                write!(out, "\r\x1b[2K{line}\n")
            } else {
                writeln!(out, "{line}")
            }
        } else if done {
            Ok(())
        } else if tty {
            write!(out, "\r\x1b[2K{}", window.line()).and_then(|()| out.flush())
        } else if config.samples.is_none() && now - last_print >= Duration::from_secs(1) {
            last_print = now;
            writeln!(out, "{}", window.line())
        } else {
            Ok(())
        };
        if let Err(error) = result {
            return crate::write_failed(&error);
        }
        if done {
            break;
        }
        if !config.interval.is_zero() {
            std::thread::sleep(config.interval);
        }
    }
    let result = if window.count == 0 {
        Ok(())
    } else if config.json {
        writeln!(out, "{}", window.json())
    } else if tty {
        write!(out, "\r\x1b[2K{}\n", window.line())
    } else {
        writeln!(out, "{}", window.line())
    };
    match result {
        Ok(()) => 0,
        Err(error) => crate::write_failed(&error),
    }
}
