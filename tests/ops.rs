//! End-to-end operability tests: `cachyon.conf` + `include` + CLI overrides,
//! atomic `CONFIG REWRITE` round-trip & restart, Prometheus `/metrics`,
//! `/healthz`, `/readyz`, and graceful SIGTERM shutdown with metrics enabled.

use cachyon::config_file;
use cachyon::resp::Resp;
use std::collections::HashMap;
use std::io::{BufRead, BufReader, Read, Write};
use std::net::{TcpListener, TcpStream};
use std::path::{Path, PathBuf};
use std::process::{Child, Command, Stdio};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::mpsc;
use std::time::{Duration, Instant};

static TMP_ID: AtomicU64 = AtomicU64::new(0);

struct TempDir {
    path: PathBuf,
}

impl TempDir {
    fn new(prefix: &str) -> TempDir {
        let id = TMP_ID.fetch_add(1, Ordering::Relaxed);
        let path = std::env::temp_dir().join(format!(
            "cachyon-ops-{prefix}-{}-{id}",
            std::process::id()
        ));
        let _ = std::fs::remove_dir_all(&path);
        std::fs::create_dir_all(&path).unwrap();
        TempDir { path }
    }

    fn path(&self) -> &Path {
        &self.path
    }

    fn write(&self, name: &str, content: &str) -> PathBuf {
        let p = self.path.join(name);
        if let Some(parent) = p.parent() {
            std::fs::create_dir_all(parent).unwrap();
        }
        std::fs::write(&p, content).unwrap();
        p
    }
}

impl Drop for TempDir {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.path);
    }
}

fn free_port() -> u16 {
    let listener = TcpListener::bind(("127.0.0.1", 0)).unwrap();
    listener.local_addr().unwrap().port()
}

struct SpawnedServer {
    child: Child,
    port: u16,
    startup_logs: Vec<String>,
    _logs: mpsc::Receiver<String>,
}

impl SpawnedServer {
    fn start(args: &[String]) -> SpawnedServer {
        let mut child = Command::new(env!("CARGO_BIN_EXE_cachyon"))
            .args(args)
            .env("NO_COLOR", "1")
            .env("RUST_LOG", "info")
            .stdout(Stdio::piped())
            .stderr(Stdio::piped())
            .spawn()
            .expect("failed to spawn cachyon");

        let (tx, rx) = mpsc::channel();
        for stream in [
            Box::new(child.stdout.take().unwrap()) as Box<dyn Read + Send>,
            Box::new(child.stderr.take().unwrap()),
        ] {
            let tx = tx.clone();
            std::thread::spawn(move || {
                for line in BufReader::new(stream).lines().map_while(Result::ok) {
                    let _ = tx.send(line);
                }
            });
        }

        let deadline = Instant::now() + Duration::from_secs(10);
        let mut seen = Vec::new();
        let port = loop {
            let remaining = deadline.saturating_duration_since(Instant::now());
            match rx.recv_timeout(remaining) {
                Ok(line) => {
                    if line.contains("cachyon listening") {
                        if let Some(p) = extract_listening_port(&line) {
                            break p;
                        }
                    }
                    seen.push(line);
                }
                Err(_) => {
                    let _ = child.kill();
                    panic!(
                        "cachyon did not start listening in time; logs:\n{}",
                        seen.join("\n")
                    );
                }
            }
        };

        SpawnedServer {
            child,
            port,
            startup_logs: seen,
            _logs: rx,
        }
    }

    #[cfg(unix)]
    fn signal(&self, sig: &str) {
        let status = Command::new("kill")
            .args([&format!("-{sig}"), &self.child.id().to_string()])
            .status()
            .unwrap();
        assert!(status.success(), "kill -{sig} failed");
    }

    fn wait(mut self) -> std::process::ExitStatus {
        self.child.wait().unwrap()
    }

    fn stop(mut self) {
        #[cfg(unix)]
        self.signal("TERM");
        #[cfg(not(unix))]
        let _ = self.child.kill();
        let status = self.child.wait().unwrap();
        assert!(status.success(), "server exited with {status:?}");
    }
}

impl Drop for SpawnedServer {
    fn drop(&mut self) {
        let _ = self.child.kill();
        let _ = self.child.wait();
    }
}

fn extract_listening_port(line: &str) -> Option<u16> {
    // Matches `addr=127.0.0.1:12345`
    let after = line.split("addr=").nth(1)?;
    let addr = after.split_whitespace().next()?;
    let port_str = addr.rsplit(':').next()?;
    port_str.parse().ok()
}

struct RespClient {
    stream: TcpStream,
    buf: Vec<u8>,
}

impl RespClient {
    fn connect(port: u16) -> RespClient {
        let stream = TcpStream::connect(("127.0.0.1", port)).unwrap();
        stream.set_nodelay(true).unwrap();
        stream
            .set_read_timeout(Some(Duration::from_secs(5)))
            .unwrap();
        RespClient {
            stream,
            buf: Vec::new(),
        }
    }

    fn send(&mut self, args: &[&str]) -> Resp {
        let bytes = Resp::bulk_array(args.iter().map(|s| s.as_bytes().to_vec())).to_bytes();
        self.stream.write_all(&bytes).unwrap();
        self.stream.flush().unwrap();
        loop {
            if let Some(reply) = parse_one_resp(&mut self.buf) {
                return reply;
            }
            let mut tmp = [0u8; 4096];
            let n = self.stream.read(&mut tmp).unwrap();
            assert!(n > 0, "server closed connection unexpectedly");
            self.buf.extend_from_slice(&tmp[..n]);
        }
    }

    fn config_get(&mut self, key: &str) -> String {
        let Resp::Array(items) = self.send(&["CONFIG", "GET", key]) else {
            panic!("CONFIG GET {key} did not return array");
        };
        assert_eq!(items.len(), 2, "CONFIG GET {key} returned {items:?}");
        match &items[1] {
            Resp::Bulk(b) => String::from_utf8(b.to_vec()).unwrap(),
            other => panic!("unexpected value for {key}: {other:?}"),
        }
    }
}

/// Minimal RESP2 reply parser for E2E test client.
fn parse_one_resp(buf: &mut Vec<u8>) -> Option<Resp> {
    fn parse_at(data: &[u8], pos: usize) -> Option<(Resp, usize)> {
        if pos >= data.len() {
            return None;
        }
        let crlf = data[pos..].windows(2).position(|w| w == b"\r\n")?;
        let line_end = pos + crlf;
        let next = line_end + 2;
        match data[pos] {
            b'+' => Some((
                Resp::Simple(bytes::Bytes::copy_from_slice(&data[pos + 1..line_end])),
                next,
            )),
            b'-' => Some((
                Resp::Error(bytes::Bytes::copy_from_slice(&data[pos + 1..line_end])),
                next,
            )),
            b':' => {
                let n: i64 = std::str::from_utf8(&data[pos + 1..line_end])
                    .ok()?
                    .parse()
                    .ok()?;
                Some((Resp::Integer(n), next))
            }
            b'$' => {
                let len: i64 = std::str::from_utf8(&data[pos + 1..line_end])
                    .ok()?
                    .parse()
                    .ok()?;
                if len < 0 {
                    return Some((Resp::Null, next));
                }
                let len = len as usize;
                if data.len() < next + len + 2 {
                    return None;
                }
                let body = bytes::Bytes::copy_from_slice(&data[next..next + len]);
                Some((Resp::Bulk(body), next + len + 2))
            }
            b'*' => {
                let count: i64 = std::str::from_utf8(&data[pos + 1..line_end])
                    .ok()?
                    .parse()
                    .ok()?;
                if count < 0 {
                    return Some((Resp::Null, next));
                }
                let mut cur = next;
                let mut items = Vec::with_capacity(count as usize);
                for _ in 0..count {
                    let (item, after) = parse_at(data, cur)?;
                    items.push(item);
                    cur = after;
                }
                Some((Resp::Array(items), cur))
            }
            other => panic!("unexpected RESP prefix byte: {}", other as char),
        }
    }
    let (resp, consumed) = parse_at(buf, 0)?;
    buf.drain(..consumed);
    Some(resp)
}

struct HttpResponse {
    status: u16,
    headers: HashMap<String, String>,
    body: String,
}

fn http_request(port: u16, raw_request: &str) -> HttpResponse {
    let mut stream = TcpStream::connect(("127.0.0.1", port)).unwrap();
    stream
        .set_read_timeout(Some(Duration::from_secs(5)))
        .unwrap();
    stream.write_all(raw_request.as_bytes()).unwrap();
    stream.flush().unwrap();
    let mut data = Vec::new();
    stream.read_to_end(&mut data).unwrap();
    let text = String::from_utf8(data).unwrap();
    let (head, body) = text
        .split_once("\r\n\r\n")
        .expect("HTTP response missing header separator");
    let mut lines = head.split("\r\n");
    let status_line = lines.next().unwrap();
    let status: u16 = status_line
        .split_whitespace()
        .nth(1)
        .unwrap()
        .parse()
        .unwrap();
    let mut headers = HashMap::new();
    for line in lines {
        if let Some((k, v)) = line.split_once(':') {
            headers.insert(k.trim().to_ascii_lowercase(), v.trim().to_string());
        }
    }
    HttpResponse {
        status,
        headers,
        body: body.to_string(),
    }
}

fn parse_prometheus_samples(body: &str) -> HashMap<String, f64> {
    let mut helps = HashMap::new();
    let mut types = HashMap::new();
    let mut samples = HashMap::new();

    for line in body.lines() {
        if line.is_empty() {
            continue;
        }
        if let Some(rest) = line.strip_prefix("# HELP ") {
            let (name, desc) = rest.split_once(' ').expect("HELP must have description");
            assert!(!desc.is_empty(), "empty HELP for {name}");
            helps.insert(name.to_string(), desc.to_string());
        } else if let Some(rest) = line.strip_prefix("# TYPE ") {
            let (name, kind) = rest.split_once(' ').expect("TYPE must have kind");
            assert!(
                matches!(kind, "gauge" | "counter" | "histogram" | "summary"),
                "invalid TYPE '{kind}' for {name}"
            );
            types.insert(name.to_string(), kind.to_string());
        } else {
            assert!(!line.starts_with('#'), "unexpected comment line: {line}");
            let (metric_key, val_str) = line
                .rsplit_once(' ')
                .unwrap_or_else(|| panic!("invalid sample line: {line}"));
            let family = metric_key.split('{').next().unwrap();
            assert!(
                helps.contains_key(family) && types.contains_key(family),
                "sample {metric_key} missing HELP/TYPE"
            );
            let val: f64 = val_str
                .parse()
                .unwrap_or_else(|_| panic!("invalid float value in line: {line}"));
            samples.insert(metric_key.to_string(), val);
        }
    }
    assert_eq!(helps.len(), types.len(), "HELP/TYPE count mismatch");
    samples
}

// ---------------------------------------------------------------------------
// 1. cachyon.conf parsing, includes, errors, and CLI overrides
// ---------------------------------------------------------------------------

#[test]
fn example_config_file_parses_cleanly() {
    let manifest_dir = Path::new(env!("CARGO_MANIFEST_DIR"));
    let example = manifest_dir.join("cachyon.conf.example");
    let cfg = config_file::parse_file(&example).expect("cachyon.conf.example must parse");
    assert_eq!(cfg.bind.as_deref(), Some("127.0.0.1"));
    assert_eq!(cfg.port, Some(6379));
    assert_eq!(cfg.maxclients, Some(10000));
    assert_eq!(cfg.metrics_port, Some(0));
}

#[test]
fn config_include_nested_cycle_depth_and_missing_errors() {
    let dir = TempDir::new("includes");

    // Relative nested include + override order.
    dir.write("sub/base.conf", "maxclients 2000\nmaxmemory 4mb\n");
    let main = dir.write(
        "main.conf",
        "include sub/base.conf\nmaxclients 3000\n",
    );
    let parsed = config_file::parse_file(&main).unwrap();
    assert_eq!(parsed.maxclients, Some(3000));
    assert_eq!(parsed.maxmemory, Some(4 * 1024 * 1024));

    // Missing include fails fast with path:line:.
    let missing = dir.write("missing.conf", "# header\ninclude does-not-exist.conf\n");
    let err = config_file::parse_file(&missing).unwrap_err().to_string();
    assert!(
        err.contains("missing.conf:2:"),
        "expected path:line in error, got: {err}"
    );

    // Cycle detection (a -> b -> a).
    let a = dir.write("cycle_a.conf", "include cycle_b.conf\n");
    dir.write("cycle_b.conf", "include cycle_a.conf\n");
    let err = config_file::parse_file(&a).unwrap_err().to_string();
    assert!(err.contains("cycle"), "expected cycle error, got: {err}");

    // Depth 16 succeeds; depth 17 fails.
    for i in (1..=16).rev() {
        let content = if i == 16 {
            "maxclients 1234\n".to_string()
        } else {
            format!("include d{}.conf\n", i + 1)
        };
        dir.write(&format!("d{i}.conf"), &content);
    }
    let root16 = dir.write("root16.conf", "include d1.conf\n");
    let ok16 = config_file::parse_file(&root16).unwrap();
    assert_eq!(ok16.maxclients, Some(1234));

    dir.write("d16.conf", "include d17.conf\n");
    dir.write("d17.conf", "maxclients 999\n");
    let err17 = config_file::parse_file(&root16).unwrap_err().to_string();
    assert!(
        err17.contains("depth limit"),
        "expected include depth limit error, got: {err17}"
    );
}

#[test]
fn config_file_cli_overrides_and_fast_failure() {
    let dir = TempDir::new("cli-override");

    // Bad config fails fast with path:line: on stderr.
    let bad = dir.write("bad.conf", "# ok\nport 6379\nunknown-directive foo\n");
    let output = Command::new(env!("CARGO_BIN_EXE_cachyon"))
        .arg(&bad)
        .output()
        .unwrap();
    assert!(!output.status.success());
    let stderr = String::from_utf8_lossy(&output.stderr);
    assert!(
        stderr.contains("bad.conf:3:") && stderr.contains("unknown directive"),
        "unexpected stderr: {stderr}"
    );

    // Valid config with include + quoted password + CLI flag override.
    dir.write("extra.conf", "maxmemory 10mb\nmaxmemory-policy allkeys-lru\n");
    let conf = dir.write(
        "cachyon.conf",
        r#"
# Main config
include extra.conf
bind 127.0.0.1
port 0
maxclients 4000
requirepass "p@ss \"word\" \x41"
lua-time-limit 2500
slowlog-log-slower-than 5000
slowlog-max-len 64
repl-backlog-size 2mb
"#,
    );

    // 1) Positional config file + CLI overrides (--maxclients, --maxmemory) + non-zero latency-monitor-threshold warning.
    let server = SpawnedServer::start(&[
        conf.to_string_lossy().into_owned(),
        "--maxclients".into(),
        "4500".into(),
        "--maxmemory".into(),
        "12mb".into(),
        "--latency-monitor-threshold".into(),
        "50".into(),
    ]);
    assert!(
        server
            .startup_logs
            .iter()
            .any(|line| line.contains("latency-monitor-threshold")),
        "expected startup warning for non-zero latency-monitor-threshold, logs: {:?}",
        server.startup_logs
    );
    let mut client = RespClient::connect(server.port);
    // Auth required using unescaped password from config file.
    assert_eq!(client.send(&["AUTH", "p@ss \"word\" A"]), Resp::ok());
    assert_eq!(client.config_get("maxclients"), "4500");
    assert_eq!(client.config_get("maxmemory"), (12 * 1024 * 1024).to_string());
    assert_eq!(client.config_get("maxmemory-policy"), "allkeys-lru");
    assert_eq!(client.config_get("lua-time-limit"), "2500");
    assert_eq!(client.config_get("slowlog-log-slower-than"), "5000");
    assert_eq!(client.config_get("slowlog-max-len"), "64");
    assert_eq!(
        client.config_get("repl-backlog-size"),
        (2 * 1024 * 1024).to_string()
    );
    server.stop();

    // 2) Explicit `--config PATH` form also works.
    let server2 = SpawnedServer::start(&[
        "--config".into(),
        conf.to_string_lossy().into_owned(),
        "--requirepass".into(),
        "".into(),
    ]);
    let mut client2 = RespClient::connect(server2.port);
    assert_eq!(client2.send(&["PING"]), Resp::simple("PONG"));
    assert_eq!(client2.config_get("maxclients"), "4000");
    assert_eq!(
        client2.config_get("maxmemory"),
        (10 * 1024 * 1024).to_string()
    );
    server2.stop();
}

// ---------------------------------------------------------------------------
// 2. CONFIG REWRITE round-trip + restart persistence
// ---------------------------------------------------------------------------

#[test]
fn config_rewrite_without_file_returns_exact_redis_error() {
    let server = SpawnedServer::start(&["--port".into(), "0".into()]);
    let mut client = RespClient::connect(server.port);
    assert_eq!(
        client.send(&["CONFIG", "REWRITE"]),
        Resp::error("ERR The server is running without a config file")
    );
    server.stop();
}

#[test]
fn config_rewrite_round_trip_and_restart_preserves_mutations_and_comments() {
    let dir = TempDir::new("rewrite");
    let data_dir = dir.path().join("data");
    let unreachable_port = free_port();
    let conf_path = dir.write(
        "cachyon.conf",
        &format!(
            "\
# Cachyon production config
# Keep this comment intact!

bind 127.0.0.1
port 0
dir {}
appendonly yes
appendfsync everysec

# Tunables
maxclients 5000
maxmemory 10mb
slaveof 127.0.0.1 {unreachable_port}
",
            data_dir.display()
        ),
    );
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        std::fs::set_permissions(&conf_path, std::fs::Permissions::from_mode(0o600)).unwrap();
    }

    let server = SpawnedServer::start(&[conf_path.to_string_lossy().into_owned()]);
    let mut client = RespClient::connect(server.port);

    // Mutate runtime settings, promote to master, and rewrite.
    assert_eq!(client.send(&["REPLICAOF", "NO", "ONE"]), Resp::ok());
    assert_eq!(
        client.send(&[
            "CONFIG",
            "SET",
            "maxmemory",
            "24mb",
            "maxmemory-policy",
            "allkeys-lru",
            "lua-time-limit",
            "1234",
            "slowlog-log-slower-than",
            "500",
            "slowlog-max-len",
            "64",
            "requirepass",
            "s3cr3t \"quoted\" #pass",
            "masterauth",
            "m-pass",
            "replica-read-only",
            "no",
            "repl-backlog-size",
            "2mb",
            "min-replicas-to-write",
            "1",
            "min-replicas-max-lag",
            "7",
        ]),
        Resp::ok()
    );
    assert_eq!(client.send(&["CONFIG", "REWRITE"]), Resp::ok());

    // Calling CONFIG REWRITE a second time must not duplicate the generated header.
    assert_eq!(client.send(&["CONFIG", "REWRITE"]), Resp::ok());
    server.stop();

    let rewritten = std::fs::read_to_string(&conf_path).unwrap();
    assert!(rewritten.contains("# Cachyon production config\n# Keep this comment intact!\n"));
    assert!(rewritten.contains("# Tunables\nmaxclients 5000\n"));
    assert!(rewritten.contains(&format!("maxmemory {}\n", 24 * 1024 * 1024)));
    assert!(!rewritten.contains("slaveof"));
    assert!(!rewritten.contains("replicaof"));
    assert_eq!(
        rewritten
            .matches("# Generated by CONFIG REWRITE")
            .count(),
        1,
        "header duplicated:\n{rewritten}"
    );

    // Ensure no temp files were left behind.
    for entry in std::fs::read_dir(dir.path()).unwrap() {
        let name = entry.unwrap().file_name().to_string_lossy().into_owned();
        assert!(!name.ends_with(".tmp"), "leftover tmp file: {name}");
    }

    // Verify original restrictive Unix permissions (0600) were preserved across rewrite.
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        let mode = std::fs::metadata(&conf_path).unwrap().permissions().mode() & 0o777;
        assert_eq!(mode, 0o600, "CONFIG REWRITE changed mode to {mode:o}");
    }

    // Restart server from the rewritten file and verify every mutated setting.
    let restarted = SpawnedServer::start(&[conf_path.to_string_lossy().into_owned()]);
    let mut client2 = RespClient::connect(restarted.port);
    // Unauthenticated command must be refused.
    assert!(matches!(client2.send(&["PING"]), Resp::Error(_)));
    assert_eq!(
        client2.send(&["AUTH", "s3cr3t \"quoted\" #pass"]),
        Resp::ok()
    );
    assert_eq!(client2.config_get("maxclients"), "5000");
    assert_eq!(
        client2.config_get("maxmemory"),
        (24 * 1024 * 1024).to_string()
    );
    assert_eq!(client2.config_get("maxmemory-policy"), "allkeys-lru");
    assert_eq!(client2.config_get("lua-time-limit"), "1234");
    assert_eq!(client2.config_get("slowlog-log-slower-than"), "500");
    assert_eq!(client2.config_get("slowlog-max-len"), "64");
    assert_eq!(client2.config_get("masterauth"), "m-pass");
    assert_eq!(client2.config_get("replica-read-only"), "no");
    assert_eq!(
        client2.config_get("repl-backlog-size"),
        (2 * 1024 * 1024).to_string()
    );
    assert_eq!(client2.config_get("min-replicas-to-write"), "1");
    assert_eq!(client2.config_get("min-replicas-max-lag"), "7");

    // Verify server started as master.
    let Resp::Array(role) = client2.send(&["ROLE"]) else {
        panic!("ROLE did not return array");
    };
    assert_eq!(role[0], Resp::bulk("master"));

    // Now configure REPLICAOF dynamically, rewrite, and verify replicaof is persisted.
    let target_port = free_port();
    assert_eq!(
        client2.send(&["REPLICAOF", "127.0.0.1", &target_port.to_string()]),
        Resp::ok()
    );
    assert_eq!(client2.send(&["CONFIG", "REWRITE"]), Resp::ok());
    restarted.stop();

    let rewritten2 = std::fs::read_to_string(&conf_path).unwrap();
    assert!(
        rewritten2.contains(&format!("replicaof 127.0.0.1 {target_port}\n")),
        "missing replicaof in:\n{rewritten2}"
    );
}

// ---------------------------------------------------------------------------
// 3. Prometheus /metrics, /healthz, /readyz & live metrics / replication
// ---------------------------------------------------------------------------

#[test]
fn metrics_http_endpoints_exposition_and_live_counters() {
    let dir = TempDir::new("metrics");
    let metrics_port = free_port();
    let server = SpawnedServer::start(&[
        "--bind".into(),
        "127.0.0.1".into(),
        "--port".into(),
        "0".into(),
        "--dir".into(),
        dir.path().to_string_lossy().into_owned(),
        "--metrics-port".into(),
        metrics_port.to_string(),
        "--metrics-bind".into(),
        "127.0.0.1".into(),
    ]);

    let mut client = RespClient::connect(server.port);
    assert_eq!(client.config_get("metrics-port"), metrics_port.to_string());
    assert_eq!(client.config_get("metrics-bind"), "127.0.0.1");
    assert!(matches!(
        client.send(&["CONFIG", "SET", "metrics-port", "9999"]),
        Resp::Error(_)
    ));

    // Populate keys across db0 (with & without expiry) and db2, plus hits/misses.
    assert_eq!(client.send(&["CONFIG", "SET", "maxmemory", "64mb"]), Resp::ok());
    assert_eq!(client.send(&["SET", "k1", "value-one"]), Resp::ok());
    assert_eq!(
        client.send(&["SET", "k2", "expiring", "EX", "300"]),
        Resp::ok()
    );
    assert_eq!(client.send(&["GET", "k1"]), Resp::bulk("value-one"));
    assert_eq!(client.send(&["GET", "missing"]), Resp::Null);
    assert_eq!(client.send(&["SELECT", "2"]), Resp::ok());
    assert_eq!(client.send(&["SET", "db2key", "v2"]), Resp::ok());

    // GET /metrics
    let resp = http_request(
        metrics_port,
        "GET /metrics HTTP/1.1\r\nHost: localhost\r\n\r\n",
    );
    assert_eq!(resp.status, 200);
    assert_eq!(
        resp.headers.get("content-type").map(String::as_str),
        Some("text/plain; version=0.0.4; charset=utf-8")
    );
    let samples = parse_prometheus_samples(&resp.body);

    assert_eq!(samples.get("cachyon_up"), Some(&1.0));
    assert!(samples["cachyon_connected_clients"] >= 1.0);
    assert_eq!(samples["cachyon_max_clients"], 10000.0);
    assert_eq!(samples["cachyon_blocked_clients"], 0.0);
    assert!(samples["cachyon_used_memory_bytes"] > 0.0);
    assert_eq!(samples["cachyon_used_memory_cow_bytes"], 0.0);
    assert_eq!(
        samples["cachyon_maxmemory_bytes"],
        (64 * 1024 * 1024) as f64
    );
    assert!(samples["cachyon_commands_processed_total"] >= 7.0);
    assert!(samples["cachyon_connections_received_total"] >= 1.0);
    assert_eq!(samples["cachyon_rejected_connections_total"], 0.0);
    assert!(samples["cachyon_keyspace_hits_total"] >= 1.0);
    assert!(samples["cachyon_keyspace_misses_total"] >= 1.0);
    assert_eq!(samples["cachyon_expired_keys_total"], 0.0);
    assert_eq!(samples["cachyon_evicted_keys_total"], 0.0);
    assert!(samples["cachyon_net_input_bytes_total"] > 0.0);
    assert!(samples["cachyon_net_output_bytes_total"] > 0.0);
    assert_eq!(samples.get("cachyon_db_keys{db=\"db0\"}"), Some(&2.0));
    assert_eq!(
        samples.get("cachyon_db_keys_expiring{db=\"db0\"}"),
        Some(&1.0)
    );
    assert_eq!(samples.get("cachyon_db_keys{db=\"db2\"}"), Some(&1.0));
    assert_eq!(
        samples.get("cachyon_db_keys_expiring{db=\"db2\"}"),
        Some(&0.0)
    );
    assert_eq!(samples["cachyon_persistence_enabled"], 1.0);
    assert!(samples["cachyon_last_save_timestamp_seconds"] > 0.0);
    assert_eq!(samples["cachyon_bgsave_in_progress"], 0.0);
    assert_eq!(
        samples.get("cachyon_instance_role{role=\"master\"}"),
        Some(&1.0)
    );
    assert_eq!(samples["cachyon_connected_replicas"], 0.0);
    assert_eq!(samples["cachyon_master_repl_offset"], 0.0);
    assert_eq!(samples["cachyon_replica_repl_offset"], 0.0);
    assert_eq!(samples["cachyon_master_link_up"], 0.0);

    // HEAD /metrics returns 200 with Content-Length and empty body.
    let head = http_request(
        metrics_port,
        "HEAD /metrics HTTP/1.1\r\nHost: localhost\r\n\r\n",
    );
    assert_eq!(head.status, 200);
    assert!(head.body.is_empty());
    let cl: usize = head.headers["content-length"].parse().unwrap();
    assert!(cl > 200);

    // /healthz and /readyz on master.
    let healthz = http_request(
        metrics_port,
        "GET /healthz HTTP/1.1\r\nHost: localhost\r\n\r\n",
    );
    assert_eq!(healthz.status, 200);
    let readyz = http_request(
        metrics_port,
        "GET /readyz HTTP/1.1\r\nHost: localhost\r\n\r\n",
    );
    assert_eq!(readyz.status, 200);

    // 404 on unknown path, 405 on POST, 431 on oversized headers (> 4 KiB).
    let not_found = http_request(
        metrics_port,
        "GET /does-not-exist HTTP/1.1\r\nHost: localhost\r\n\r\n",
    );
    assert_eq!(not_found.status, 404);

    let method_not_allowed = http_request(
        metrics_port,
        "POST /metrics HTTP/1.1\r\nHost: localhost\r\nContent-Length: 0\r\n\r\n",
    );
    assert_eq!(method_not_allowed.status, 405);
    assert_eq!(
        method_not_allowed.headers.get("allow").map(String::as_str),
        Some("GET, HEAD")
    );

    let big_header = format!(
        "GET /metrics HTTP/1.1\r\nHost: localhost\r\nX-Pad: {}\r\n\r\n",
        "a".repeat(5000)
    );
    let too_large = http_request(metrics_port, &big_header);
    assert_eq!(too_large.status, 431);

    server.stop();
}

#[test]
fn readyz_and_replication_metrics_reflect_unsynced_then_synced_replica() {
    let primary_metrics = free_port();
    let replica_metrics = free_port();
    let dead_port = free_port();

    let primary = SpawnedServer::start(&[
        "--port".into(),
        "0".into(),
        "--metrics-port".into(),
        primary_metrics.to_string(),
    ]);
    let mut p_client = RespClient::connect(primary.port);
    assert_eq!(p_client.send(&["SET", "hello", "world"]), Resp::ok());

    // Start replica pointed at a dead port: /readyz must be 503 and master_link_up = 0.
    let replica = SpawnedServer::start(&[
        "--port".into(),
        "0".into(),
        "--replicaof".into(),
        "127.0.0.1".into(),
        dead_port.to_string(),
        "--metrics-port".into(),
        replica_metrics.to_string(),
    ]);

    let unsynced = http_request(
        replica_metrics,
        "GET /readyz HTTP/1.1\r\nHost: localhost\r\n\r\n",
    );
    assert_eq!(unsynced.status, 503);
    let r_samples_down = parse_prometheus_samples(
        &http_request(
            replica_metrics,
            "GET /metrics HTTP/1.1\r\nHost: localhost\r\n\r\n",
        )
        .body,
    );
    assert_eq!(
        r_samples_down.get("cachyon_instance_role{role=\"slave\"}"),
        Some(&1.0)
    );
    assert_eq!(r_samples_down["cachyon_master_link_up"], 0.0);

    // Point replica at live primary and wait for sync.
    let mut r_client = RespClient::connect(replica.port);
    assert_eq!(
        r_client.send(&["REPLICAOF", "127.0.0.1", &primary.port.to_string()]),
        Resp::ok()
    );

    let deadline = Instant::now() + Duration::from_secs(5);
    loop {
        let ready = http_request(
            replica_metrics,
            "GET /readyz HTTP/1.1\r\nHost: localhost\r\n\r\n",
        );
        if ready.status == 200 {
            break;
        }
        assert!(
            Instant::now() < deadline,
            "replica did not become ready in time"
        );
        std::thread::sleep(Duration::from_millis(25));
    }

    // Write another key so replication offsets advance measurably.
    assert_eq!(p_client.send(&["SET", "after", "sync"]), Resp::ok());
    let deadline = Instant::now() + Duration::from_secs(5);
    loop {
        if r_client.send(&["GET", "after"]) == Resp::bulk("sync") {
            break;
        }
        assert!(
            Instant::now() < deadline,
            "replicated key did not arrive in time"
        );
        std::thread::sleep(Duration::from_millis(20));
    }

    let r_samples_up = parse_prometheus_samples(
        &http_request(
            replica_metrics,
            "GET /metrics HTTP/1.1\r\nHost: localhost\r\n\r\n",
        )
        .body,
    );
    assert_eq!(
        r_samples_up.get("cachyon_instance_role{role=\"slave\"}"),
        Some(&1.0)
    );
    assert_eq!(r_samples_up["cachyon_master_link_up"], 1.0);
    assert!(r_samples_up["cachyon_replica_repl_offset"] > 0.0);

    let p_samples = parse_prometheus_samples(
        &http_request(
            primary_metrics,
            "GET /metrics HTTP/1.1\r\nHost: localhost\r\n\r\n",
        )
        .body,
    );
    assert_eq!(
        p_samples.get("cachyon_instance_role{role=\"master\"}"),
        Some(&1.0)
    );
    assert_eq!(p_samples["cachyon_connected_replicas"], 1.0);
    assert!(p_samples["cachyon_master_repl_offset"] > 0.0);

    replica.stop();
    primary.stop();
}

// ---------------------------------------------------------------------------
// 4. Graceful SIGTERM shutdown with metrics enabled
// ---------------------------------------------------------------------------

#[cfg(unix)]
#[test]
fn sigterm_shutdown_with_metrics_enabled_is_immediate() {
    let metrics_port = free_port();
    let server = SpawnedServer::start(&[
        "--port".into(),
        "0".into(),
        "--metrics-port".into(),
        metrics_port.to_string(),
    ]);

    // Hold an idle RESP connection and perform a metrics scrape before SIGTERM.
    let _idle_resp = TcpStream::connect(("127.0.0.1", server.port)).unwrap();
    let resp = http_request(
        metrics_port,
        "GET /metrics HTTP/1.1\r\nHost: localhost\r\n\r\n",
    );
    assert_eq!(resp.status, 200);

    let started = Instant::now();
    server.signal("TERM");
    let status = server.wait();
    assert_eq!(status.code(), Some(0));
    assert!(
        started.elapsed() < Duration::from_secs(1),
        "SIGTERM shutdown with metrics enabled took {:?}",
        started.elapsed()
    );
}
