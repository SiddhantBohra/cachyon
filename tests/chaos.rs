//! Distributed Chaos / Fault-Injection Nemesis & Crash/Eviction RSS Soak Suite.
//!
//! Covers:
//! 1. Programmable async Tokio TCP fault-injection proxy (`Pass`, `Blackhole`,
//!    `Drop`, `Delay(Duration)`, `CutAfterBytes(usize)`).
//! 2. Scenario 1 — 6-node Cluster asymmetric primary isolation, quorum FAIL
//!    detection, replica failover, majority `WAIT 1` writes, and partition-heal
//!    `configEpoch` step-down & convergence.
//! 3. Scenario 2 — Mid-`MIGRATE` / live slot-migration TCP drop & blackhole
//!    nemesis with zero lost or duplicated keys across all 16,384 hash slots.
//! 4. Scenario 3 — Replication partial (`+CONTINUE`) & mid-stream full resync
//!    (`$CACHYON-STREAM`) nemesis with exact key/value/TTL digest convergence.
//! 5. Scenario 4 — Real child-process `SIGKILL` crash-loop + `allkeys-lru`
//!    eviction + `BGREWRITEAOF` compaction recovery under `--appendfsync always`
//!    and `everysec`.
//! 6. Bounded CI soak (~6s) + `#[ignore]` configurable long soak
//!    (`CACHYON_SOAK_SECS`, default 60s) asserting flat, bounded process RSS
//!    under `maxmemory 24mb` + `allkeys-lru`, reconnect churn, `EVALSHA`,
//!    `BLPOP`, and replica streaming.
#![cfg(unix)]

use bytes::{Buf, Bytes, BytesMut};
use cachyon::cluster::{key_hash_slot, ClusterConfig, NodeRole, NUM_SLOTS};
use cachyon::engine::Engine;
use cachyon::resp::{parse, ParseError, Resp};
use cachyon::server::{self, Options};
use cachyon::store::Store;
use parking_lot::{Mutex, RwLock};
use std::collections::{BTreeMap, BTreeSet, HashMap};
use std::ffi::OsString;
use std::fs;
use std::io::{BufRead, BufReader, Read};
use std::net::SocketAddr;
use std::path::{Path, PathBuf};
use std::process::{Child, Command, Stdio};
use std::sync::atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering};
use std::sync::Arc;
use std::time::{Duration, Instant};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream};
use tokio::sync::{oneshot, watch};

// ============================================================================
// Common Utilities (TempDir, AsyncClient, ChildServer, Condition Polling, RSS)
// ============================================================================

struct TempDir(PathBuf);

impl TempDir {
    fn new(tag: &str) -> Self {
        static NEXT: AtomicU64 = AtomicU64::new(0);
        let dir = std::env::temp_dir().join(format!(
            "cachyon-chaos-{tag}-{}-{}-{}",
            std::process::id(),
            NEXT.fetch_add(1, Ordering::Relaxed),
            rand::random::<u32>()
        ));
        let _ = fs::remove_dir_all(&dir);
        fs::create_dir_all(&dir).expect("create tempdir");
        Self(dir)
    }

    fn path(&self) -> &Path {
        &self.0
    }
}

impl Drop for TempDir {
    fn drop(&mut self) {
        let _ = fs::remove_dir_all(&self.0);
    }
}

async fn wait_stop(stop: &mut watch::Receiver<bool>) {
    let _ = stop.wait_for(|&s| s).await;
}

/// Count currently `online` replicas reported by `INFO replication` on `engine`.
fn online_replicas(engine: &Engine) -> usize {
    let resp = engine.execute(&[
        Bytes::from_static(b"INFO"),
        Bytes::from_static(b"replication"),
    ]);
    let text = as_str(&resp);
    text.lines()
        .filter(|line| line.starts_with("slave") && line.contains("state=online"))
        .count()
}

async fn wait_evicted_at_least(client: &mut AsyncClient, min_evicted: u64, timeout: Duration) {
    let deadline = Instant::now() + timeout;
    while Instant::now() < deadline {
        let info = as_str(&client.cmd(&["INFO", "stats"]).await);
        if info_u64(&info, "evicted_keys") >= min_evicted {
            return;
        }
        tokio::time::sleep(Duration::from_millis(25)).await;
    }
    let info = as_str(&client.cmd(&["INFO", "stats"]).await);
    panic!("timed out waiting for evicted_keys >= {min_evicted}; INFO stats:\n{info}");
}

async fn wait_replica_link_up(client: &mut AsyncClient, timeout: Duration) {
    let deadline = Instant::now() + timeout;
    while Instant::now() < deadline {
        let info = as_str(&client.cmd(&["INFO", "replication"]).await);
        if info_field(&info, "master_link_status").as_deref() == Some("up") {
            return;
        }
        tokio::time::sleep(Duration::from_millis(25)).await;
    }
    let info = as_str(&client.cmd(&["INFO", "replication"]).await);
    panic!("timed out waiting for master_link_status:up; INFO replication:\n{info}");
}

async fn wait_until<F, Fut>(timeout: Duration, desc: &str, mut cond: F)
where
    F: FnMut() -> Fut,
    Fut: std::future::Future<Output = bool>,
{
    let deadline = Instant::now() + timeout;
    while Instant::now() < deadline {
        if cond().await {
            return;
        }
        tokio::time::sleep(Duration::from_millis(25)).await;
    }
    panic!("timed out after {timeout:?} waiting for: {desc}");
}

struct AsyncClient {
    stream: TcpStream,
    buf: BytesMut,
}

impl AsyncClient {
    async fn connect(addr: SocketAddr) -> Self {
        let stream = TcpStream::connect(addr).await.expect("connect to server");
        let _ = stream.set_nodelay(true);
        Self {
            stream,
            buf: BytesMut::with_capacity(8192),
        }
    }

    async fn try_connect(addr: SocketAddr) -> std::io::Result<Self> {
        let stream = TcpStream::connect(addr).await?;
        let _ = stream.set_nodelay(true);
        Ok(Self {
            stream,
            buf: BytesMut::with_capacity(8192),
        })
    }

    async fn cmd(&mut self, args: &[&str]) -> Resp {
        self.try_cmd_timeout(args, Duration::from_secs(10))
            .await
            .unwrap_or_else(|e| panic!("command {:?} failed: {e}", args.first()))
    }

    async fn try_cmd(&mut self, args: &[&str]) -> std::io::Result<Resp> {
        self.try_cmd_timeout(args, Duration::from_secs(10)).await
    }

    async fn try_cmd_timeout(&mut self, args: &[&str], timeout: Duration) -> std::io::Result<Resp> {
        let mut wire = Vec::with_capacity(64);
        wire.extend_from_slice(format!("*{}\r\n", args.len()).as_bytes());
        for arg in args {
            wire.extend_from_slice(format!("${}\r\n", arg.len()).as_bytes());
            wire.extend_from_slice(arg.as_bytes());
            wire.extend_from_slice(b"\r\n");
        }
        tokio::time::timeout(timeout, self.stream.write_all(&wire))
            .await
            .map_err(|_| std::io::Error::new(std::io::ErrorKind::TimedOut, "write timed out"))??;
        self.read_reply_timeout(timeout).await
    }

    async fn read_reply_timeout(&mut self, timeout: Duration) -> std::io::Result<Resp> {
        let deadline = Instant::now() + timeout;
        loop {
            match parse(&self.buf) {
                Ok((reply, consumed)) => {
                    self.buf.advance(consumed);
                    return Ok(reply);
                }
                Err(ParseError::Incomplete) => {
                    let rem = deadline.saturating_duration_since(Instant::now());
                    if rem.is_zero() {
                        return Err(std::io::Error::new(
                            std::io::ErrorKind::TimedOut,
                            "read reply timed out",
                        ));
                    }
                    let n = tokio::time::timeout(rem, self.stream.read_buf(&mut self.buf))
                        .await
                        .map_err(|_| {
                            std::io::Error::new(std::io::ErrorKind::TimedOut, "read timed out")
                        })??;
                    if n == 0 {
                        return Err(std::io::Error::new(
                            std::io::ErrorKind::UnexpectedEof,
                            "connection closed",
                        ));
                    }
                }
                Err(e) => {
                    return Err(std::io::Error::new(
                        std::io::ErrorKind::InvalidData,
                        format!("RESP parse error: {e}"),
                    ));
                }
            }
        }
    }
}

fn as_str(r: &Resp) -> String {
    match r {
        Resp::Bulk(b) | Resp::Simple(b) | Resp::Verbatim(b) => {
            String::from_utf8_lossy(b).into_owned()
        }
        other => panic!("expected bulk/simple/verbatim string, got {other:?}"),
    }
}

fn err_str(r: &Resp) -> String {
    match r {
        Resp::Error(b) => String::from_utf8_lossy(b).into_owned(),
        other => panic!("expected error reply, got {other:?}"),
    }
}

fn info_field(info: &str, key: &str) -> Option<String> {
    info.lines()
        .find_map(|line| line.strip_prefix(key)?.strip_prefix(':'))
        .map(str::to_string)
}

fn info_u64(info: &str, key: &str) -> u64 {
    info_field(info, key)
        .unwrap_or_else(|| panic!("missing INFO field '{key}' in:\n{info}"))
        .parse()
        .unwrap_or_else(|e| panic!("invalid u64 for INFO field '{key}': {e}"))
}

fn strip_ansi(line: &str) -> String {
    let mut out = String::with_capacity(line.len());
    let mut chars = line.chars();
    while let Some(c) = chars.next() {
        if c == '\x1b' {
            for ch in chars.by_ref() {
                if ch.is_ascii_alphabetic() {
                    break;
                }
            }
        } else {
            out.push(c);
        }
    }
    out
}

/// Real `cachyon` child-process handle with deterministic cleanup on `Drop`.
struct ChildServer {
    child: Child,
    addr: SocketAddr,
    logs: Arc<Mutex<Vec<String>>>,
}

impl ChildServer {
    fn start(extra_args: &[OsString]) -> Self {
        let mut args: Vec<OsString> = vec!["--port".into(), "0".into(), "--shards".into(), "4".into()];
        args.extend(extra_args.iter().cloned());

        let mut child = Command::new(env!("CARGO_BIN_EXE_cachyon"))
            .args(&args)
            .env("NO_COLOR", "1")
            .env("RUST_LOG", "info")
            .stdout(Stdio::piped())
            .stderr(Stdio::piped())
            .spawn()
            .expect("spawn cachyon binary");

        let logs = Arc::new(Mutex::new(Vec::<String>::new()));
        let (tx, rx) = std::sync::mpsc::channel::<String>();

        for stream in [
            Box::new(child.stdout.take().expect("stdout")) as Box<dyn Read + Send>,
            Box::new(child.stderr.take().expect("stderr")),
        ] {
            let tx = tx.clone();
            let logs_ref = Arc::clone(&logs);
            std::thread::spawn(move || {
                for line in BufReader::new(stream).lines() {
                    let Ok(line) = line else { break };
                    let clean = strip_ansi(&line);
                    logs_ref.lock().push(clean.clone());
                    let _ = tx.send(clean);
                }
            });
        }
        drop(tx);

        let deadline = Instant::now() + Duration::from_secs(20);
        let mut listen_addr: Option<SocketAddr> = None;
        while Instant::now() < deadline {
            if let Some(status) = child.try_wait().expect("try_wait") {
                panic!(
                    "cachyon exited prematurely with {status}; logs:\n{}",
                    logs.lock().join("\n")
                );
            }
            let rem = deadline.saturating_duration_since(Instant::now());
            match rx.recv_timeout(rem.min(Duration::from_millis(200))) {
                Ok(line) => {
                    if line.contains("cachyon listening") {
                        if let Some(after) = line.split("addr=").nth(1) {
                            let tok: String = after
                                .chars()
                                .take_while(|c| c.is_ascii_digit() || *c == '.' || *c == ':')
                                .collect();
                            if let Ok(addr) = tok.parse::<SocketAddr>() {
                                listen_addr = Some(addr);
                                break;
                            }
                        }
                    }
                }
                Err(std::sync::mpsc::RecvTimeoutError::Timeout) => {}
                Err(std::sync::mpsc::RecvTimeoutError::Disconnected) => break,
            }
        }
        let addr = listen_addr.unwrap_or_else(|| {
            let _ = child.kill();
            let _ = child.wait();
            panic!(
                "cachyon did not log listening address in time; logs:\n{}",
                logs.lock().join("\n")
            );
        });

        Self { child, addr, logs }
    }

    fn pid(&self) -> u32 {
        self.child.id()
    }

    fn addr(&self) -> SocketAddr {
        self.addr
    }

    fn logs_snapshot(&self) -> Vec<String> {
        self.logs.lock().clone()
    }

    /// Hard `SIGKILL` (`kill -9`) and reap child process.
    fn sigkill(mut self) {
        let _ = self.child.kill();
        let _ = self.child.wait();
    }

    /// Graceful `SHUTDOWN NOSAVE` or `SIGTERM` + reap.
    fn stop_gracefully(mut self) {
        let pid_str = self.child.id().to_string();
        let _ = Command::new("kill").args(["-TERM", &pid_str]).status();
        let deadline = Instant::now() + Duration::from_secs(10);
        while Instant::now() < deadline {
            if let Ok(Some(_)) = self.child.try_wait() {
                return;
            }
            std::thread::sleep(Duration::from_millis(20));
        }
        let _ = self.child.kill();
        let _ = self.child.wait();
    }
}

impl Drop for ChildServer {
    fn drop(&mut self) {
        if let Ok(None) = self.child.try_wait() {
            let _ = self.child.kill();
            let _ = self.child.wait();
        }
    }
}

/// Sample resident set size (RSS) in bytes for process `pid`.
///
/// - On macOS: uses Darwin `proc_pid_rusage(RUSAGE_INFO_V2)` (`ri_resident_size`),
///   falling back to `ps -o rss= -p <pid>`.
/// - On Linux: reads `/proc/<pid>/status` (`VmRSS:`), falling back to
///   `/proc/<pid>/statm` and `ps -o rss= -p <pid>`.
fn sample_process_rss_bytes(pid: u32) -> Option<u64> {
    #[cfg(target_os = "macos")]
    {
        if let Some(bytes) = sample_rss_macos_rusage(pid) {
            return Some(bytes);
        }
    }
    #[cfg(target_os = "linux")]
    {
        if let Some(bytes) = sample_rss_linux_proc(pid) {
            return Some(bytes);
        }
    }
    sample_rss_via_ps(pid)
}

#[cfg(target_os = "macos")]
fn sample_rss_macos_rusage(pid: u32) -> Option<u64> {
    const RUSAGE_INFO_V2: i32 = 2;

    #[repr(C)]
    struct RusageInfoV2 {
        ri_uuid: [u8; 16],
        ri_user_time: u64,
        ri_system_time: u64,
        ri_pkg_idle_wkups: u64,
        ri_interrupt_wkups: u64,
        ri_pageins: u64,
        ri_wired_size: u64,
        ri_resident_size: u64,
        ri_phys_footprint: u64,
        ri_proc_start_abstime: u64,
        ri_proc_exit_abstime: u64,
        ri_child_user_time: u64,
        ri_child_system_time: u64,
        ri_child_pkg_idle_wkups: u64,
        ri_child_interrupt_wkups: u64,
        ri_child_pageins: u64,
        ri_child_elapsed_abstime: u64,
        ri_diskio_bytesread: u64,
        ri_diskio_byteswritten: u64,
    }

    extern "C" {
        fn proc_pid_rusage(pid: i32, flavor: i32, buffer: *mut RusageInfoV2) -> i32;
    }

    let mut info = RusageInfoV2 {
        ri_uuid: [0; 16],
        ri_user_time: 0,
        ri_system_time: 0,
        ri_pkg_idle_wkups: 0,
        ri_interrupt_wkups: 0,
        ri_pageins: 0,
        ri_wired_size: 0,
        ri_resident_size: 0,
        ri_phys_footprint: 0,
        ri_proc_start_abstime: 0,
        ri_proc_exit_abstime: 0,
        ri_child_user_time: 0,
        ri_child_system_time: 0,
        ri_child_pkg_idle_wkups: 0,
        ri_child_interrupt_wkups: 0,
        ri_child_pageins: 0,
        ri_child_elapsed_abstime: 0,
        ri_diskio_bytesread: 0,
        ri_diskio_byteswritten: 0,
    };

    // SAFETY: `info` is a valid, properly aligned `RusageInfoV2` struct matching
    // Darwin's `<sys/resource.h>` definition for `RUSAGE_INFO_V2`.
    let rc = unsafe { proc_pid_rusage(pid as i32, RUSAGE_INFO_V2, &mut info) };
    if rc == 0 && info.ri_resident_size > 0 {
        Some(info.ri_resident_size)
    } else {
        None
    }
}

#[cfg(target_os = "linux")]
fn sample_rss_linux_proc(pid: u32) -> Option<u64> {
    if let Ok(status) = fs::read_to_string(format!("/proc/{pid}/status")) {
        for line in status.lines() {
            if let Some(rest) = line.strip_prefix("VmRSS:") {
                if let Some(kb_str) = rest.split_whitespace().next() {
                    if let Ok(kb) = kb_str.parse::<u64>() {
                        return Some(kb * 1024);
                    }
                }
            }
        }
    }
    if let Ok(statm) = fs::read_to_string(format!("/proc/{pid}/statm")) {
        let mut fields = statm.split_whitespace();
        let _total = fields.next()?;
        let resident_pages: u64 = fields.next()?.parse().ok()?;
        return Some(resident_pages * 4096);
    }
    None
}

fn sample_rss_via_ps(pid: u32) -> Option<u64> {
    let out = Command::new("ps")
        .args(["-o", "rss=", "-p", &pid.to_string()])
        .output()
        .ok()?;
    if !out.status.success() {
        return None;
    }
    let text = String::from_utf8_lossy(&out.stdout);
    let kb: u64 = text.trim().parse().ok()?;
    Some(kb * 1024)
}

// ============================================================================
// 1. Programmable Async Tokio TCP Fault-Injection Proxy
// ============================================================================

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum LinkRule {
    /// Forward all bytes transparently.
    Pass,
    /// Silently stall all bytes in this direction without closing or sending RST/FIN.
    Blackhole,
    /// Immediately disconnect/reject connections.
    Drop,
    /// Delay forwarded chunks by the specified duration.
    Delay(Duration),
    /// Forward up to `usize` bytes in this direction, then immediately sever the link.
    CutAfterBytes(usize),
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
struct LinkPolicy {
    c2s: LinkRule,
    s2c: LinkRule,
}

impl Default for LinkPolicy {
    fn default() -> Self {
        Self {
            c2s: LinkRule::Pass,
            s2c: LinkRule::Pass,
        }
    }
}

struct ProxyStats {
    accepted: AtomicU64,
    active: AtomicUsize,
    cuts_triggered: AtomicU64,
    bytes_c2s: AtomicU64,
    bytes_s2c: AtomicU64,
}

impl ProxyStats {
    fn new() -> Self {
        Self {
            accepted: AtomicU64::new(0),
            active: AtomicUsize::new(0),
            cuts_triggered: AtomicU64::new(0),
            bytes_c2s: AtomicU64::new(0),
            bytes_s2c: AtomicU64::new(0),
        }
    }
}

/// Forward one half-duplex direction under live dynamic `LinkRule`s.
/// Returns `Ok(())` on normal EOF, or `Err(())` when severed by `Drop` / `CutAfterBytes`.
#[allow(clippy::too_many_arguments)]
async fn forward_half<R, W, F>(
    mut reader: R,
    mut writer: W,
    initial: Option<Vec<u8>>,
    mut rule_fn: F,
    mut rev_rx: watch::Receiver<u64>,
    mut stop_rx: watch::Receiver<bool>,
    bytes_counter: &AtomicU64,
    cuts_counter: &AtomicU64,
) -> Result<(), ()>
where
    R: tokio::io::AsyncRead + Unpin,
    W: tokio::io::AsyncWrite + Unpin,
    F: FnMut() -> LinkRule,
{
    let mut forwarded: usize = 0;
    let mut pending: Option<Vec<u8>> = initial.filter(|b| !b.is_empty());
    let mut buf = vec![0u8; 16 * 1024];

    loop {
        if *stop_rx.borrow() {
            return Err(());
        }
        let rule = rule_fn();
        match rule {
            LinkRule::Drop => return Err(()),
            LinkRule::Blackhole => {
                // Silently hold the socket open without reading or writing until
                // the rule changes or the proxy shuts down.
                tokio::select! {
                    biased;
                    () = wait_stop(&mut stop_rx) => return Err(()),
                    res = rev_rx.changed() => {
                        if res.is_err() {
                            return Err(());
                        }
                    }
                }
                continue;
            }
            LinkRule::Pass | LinkRule::Delay(_) | LinkRule::CutAfterBytes(_) => {}
        }

        // Obtain next chunk either from `pending` (e.g. peeked cluster header) or socket.
        let chunk: Vec<u8> = if let Some(p) = pending.take() {
            p
        } else {
            tokio::select! {
                biased;
                () = wait_stop(&mut stop_rx) => return Err(()),
                res = rev_rx.changed() => {
                    if res.is_err() {
                        return Err(());
                    }
                    continue;
                }
                read_res = reader.read(&mut buf) => {
                    match read_res {
                        Ok(0) => {
                            let _ = writer.shutdown().await;
                            return Ok(());
                        }
                        Ok(n) => buf[..n].to_vec(),
                        Err(_) => return Err(()),
                    }
                }
            }
        };

        // Re-check rule right before forwarding so transitions take effect immediately.
        match rule_fn() {
            LinkRule::Drop => return Err(()),
            LinkRule::Blackhole => {
                // Hold the buffered chunk in `pending` while blackholed; if the
                // rule later transitions to `Pass`, it is delivered seamlessly.
                pending = Some(chunk);
                continue;
            }
            LinkRule::Delay(delay) => {
                tokio::select! {
                    biased;
                    () = wait_stop(&mut stop_rx) => return Err(()),
                    res = rev_rx.changed() => {
                        if res.is_err() {
                            return Err(());
                        }
                        pending = Some(chunk);
                        continue;
                    }
                    () = tokio::time::sleep(delay) => {}
                }
                if writer.write_all(&chunk).await.is_err() {
                    return Err(());
                }
                forwarded = forwarded.saturating_add(chunk.len());
                bytes_counter.fetch_add(chunk.len() as u64, Ordering::Relaxed);
            }
            LinkRule::CutAfterBytes(limit) => {
                let remaining = limit.saturating_sub(forwarded);
                if remaining > 0 {
                    let take = chunk.len().min(remaining);
                    if writer.write_all(&chunk[..take]).await.is_err() {
                        return Err(());
                    }
                    let _ = writer.flush().await;
                    forwarded = forwarded.saturating_add(take);
                    bytes_counter.fetch_add(take as u64, Ordering::Relaxed);
                }
                if forwarded >= limit {
                    cuts_counter.fetch_add(1, Ordering::Release);
                    return Err(());
                }
            }
            LinkRule::Pass => {
                if writer.write_all(&chunk).await.is_err() {
                    return Err(());
                }
                forwarded = forwarded.saturating_add(chunk.len());
                bytes_counter.fetch_add(chunk.len() as u64, Ordering::Relaxed);
            }
        }
    }
}

/// Single-target programmable TCP fault-injection proxy (`listen_addr -> target`).
struct ProxyLink {
    listen_addr: SocketAddr,
    policy: Arc<RwLock<LinkPolicy>>,
    rev_tx: watch::Sender<u64>,
    stop_tx: watch::Sender<bool>,
    stats: Arc<ProxyStats>,
    task: Option<tokio::task::JoinHandle<()>>,
}

impl ProxyLink {
    async fn start(target: SocketAddr) -> Self {
        let listener = TcpListener::bind("127.0.0.1:0").await.expect("bind proxy");
        Self::start_with_listener(listener, target)
    }

    fn start_with_listener(listener: TcpListener, target: SocketAddr) -> Self {
        let listen_addr = listener.local_addr().expect("proxy local_addr");
        let policy = Arc::new(RwLock::new(LinkPolicy::default()));
        let (rev_tx, rev_rx) = watch::channel(0u64);
        let (stop_tx, mut stop_rx) = watch::channel(false);
        let stats = Arc::new(ProxyStats::new());

        let pol_acc = Arc::clone(&policy);
        let stats_acc = Arc::clone(&stats);
        let task = tokio::spawn(async move {
            let mut conns = tokio::task::JoinSet::new();
            loop {
                tokio::select! {
                    biased;
                    () = wait_stop(&mut stop_rx) => break,
                    accepted = listener.accept() => {
                        let Ok((client, _)) = accepted else { break };
                        let _ = client.set_nodelay(true);
                        stats_acc.accepted.fetch_add(1, Ordering::Relaxed);

                        let pol_snap = *pol_acc.read();
                        if pol_snap.c2s == LinkRule::Drop || pol_snap.s2c == LinkRule::Drop {
                            drop(client);
                            continue;
                        }

                        let pol = Arc::clone(&pol_acc);
                        let rev = rev_rx.clone();
                        let stop = stop_rx.clone();
                        let st = Arc::clone(&stats_acc);
                        conns.spawn(async move {
                            st.active.fetch_add(1, Ordering::Relaxed);
                            let _guard = ActiveGuard(&st.active);

                            let Ok(upstream) = TcpStream::connect(target).await else {
                                return;
                            };
                            let _ = upstream.set_nodelay(true);

                            let (cr, cw) = client.into_split();
                            let (ur, uw) = upstream.into_split();
                            let pol_c2s = Arc::clone(&pol);
                            let pol_s2c = Arc::clone(&pol);
                            let rev_c2s = rev.clone();
                            let rev_s2c = rev;
                            let stop_c2s = stop.clone();
                            let stop_s2c = stop;

                            let f1 = forward_half(
                                cr,
                                uw,
                                None,
                                move || pol_c2s.read().c2s,
                                rev_c2s,
                                stop_c2s,
                                &st.bytes_c2s,
                                &st.cuts_triggered,
                            );
                            let f2 = forward_half(
                                ur,
                                cw,
                                None,
                                move || pol_s2c.read().s2c,
                                rev_s2c,
                                stop_s2c,
                                &st.bytes_s2c,
                                &st.cuts_triggered,
                            );
                            tokio::select! {
                                _ = f1 => {}
                                _ = f2 => {}
                            }
                        });
                    }
                    Some(_) = conns.join_next(), if !conns.is_empty() => {}
                }
            }
            conns.abort_all();
            while conns.join_next().await.is_some() {}
        });

        Self {
            listen_addr,
            policy,
            rev_tx,
            stop_tx,
            stats,
            task: Some(task),
        }
    }

    fn addr(&self) -> SocketAddr {
        self.listen_addr
    }

    fn set_policy(&self, policy: LinkPolicy) {
        *self.policy.write() = policy;
        self.rev_tx.send_modify(|r| *r = r.wrapping_add(1));
    }

    fn set_both(&self, rule: LinkRule) {
        self.set_policy(LinkPolicy {
            c2s: rule,
            s2c: rule,
        });
    }

    fn cuts_triggered(&self) -> u64 {
        self.stats.cuts_triggered.load(Ordering::Acquire)
    }

    fn reset_cuts(&self) {
        self.stats.cuts_triggered.store(0, Ordering::Release);
    }

    async fn shutdown(mut self) {
        let _ = self.stop_tx.send(true);
        if let Some(task) = self.task.take() {
            let _ = tokio::time::timeout(Duration::from_secs(3), task).await;
        }
    }
}

impl Drop for ProxyLink {
    fn drop(&mut self) {
        let _ = self.stop_tx.send(true);
        if let Some(task) = self.task.take() {
            task.abort();
        }
    }
}

struct ActiveGuard<'a>(&'a AtomicUsize);
impl Drop for ActiveGuard<'_> {
    fn drop(&mut self) {
        self.0.fetch_sub(1, Ordering::Relaxed);
    }
}

/// Shared cluster-bus directional rule matrix keyed by `(src_id, dst_id)`.
/// Supports exact `(src, dst)` rules as well as wildcards `("*", dst)` and `(src, "*")`.
struct ClusterBusMesh {
    rules: RwLock<HashMap<(String, String), LinkPolicy>>,
    rev_tx: watch::Sender<u64>,
}

impl ClusterBusMesh {
    fn new() -> Arc<Self> {
        let (rev_tx, _) = watch::channel(0u64);
        Arc::new(Self {
            rules: RwLock::new(HashMap::new()),
            rev_tx,
        })
    }

    fn set_link_policy(&self, src: &str, dst: &str, policy: LinkPolicy) {
        self.rules
            .write()
            .insert((src.to_string(), dst.to_string()), policy);
        self.rev_tx.send_modify(|r| *r = r.wrapping_add(1));
    }

    fn clear_all(&self) {
        self.rules.write().clear();
        self.rev_tx.send_modify(|r| *r = r.wrapping_add(1));
    }

    fn resolve(&self, src: &str, dst: &str) -> LinkPolicy {
        let map = self.rules.read();
        if let Some(&p) = map.get(&(src.to_string(), dst.to_string())) {
            return p;
        }
        if let Some(&p) = map.get(&(src.to_string(), "*".to_string())) {
            return p;
        }
        if let Some(&p) = map.get(&("*".to_string(), dst.to_string())) {
            return p;
        }
        LinkPolicy::default()
    }

    fn subscribe(&self) -> watch::Receiver<u64> {
        self.rev_tx.subscribe()
    }
}

/// Cluster-bus proxy listening on `announce_bus_port` for destination node `dst_id`.
/// Peeks the first 50 bytes of each `CCHB` frame to identify `src_id` and apply
/// per-link directional rules from `ClusterBusMesh`.
struct ClusterBusProxy {
    stop_tx: watch::Sender<bool>,
    task: Option<tokio::task::JoinHandle<()>>,
}

impl ClusterBusProxy {
    fn start(
        listener: TcpListener,
        real_bus_addr: SocketAddr,
        dst_id: String,
        mesh: Arc<ClusterBusMesh>,
    ) -> Self {
        let (stop_tx, mut stop_rx) = watch::channel(false);
        let stats = Arc::new(ProxyStats::new());

        let task = tokio::spawn(async move {
            let mut conns = tokio::task::JoinSet::new();
            loop {
                tokio::select! {
                    biased;
                    () = wait_stop(&mut stop_rx) => break,
                    accepted = listener.accept() => {
                        let Ok((mut client, _)) = accepted else { break };
                        let _ = client.set_nodelay(true);
                        let mesh = Arc::clone(&mesh);
                        let dst_id = dst_id.clone();
                        let mut stop = stop_rx.clone();
                        let st = Arc::clone(&stats);

                        conns.spawn(async move {
                            // Read up to 50 bytes of the opening CCHB frame to identify `src_id`:
                            // [0..4] = "CCHB", [4] = ver, [5] = type, [6..10] = len, [10..50] = sender_id.
                            let mut hdr = Vec::with_capacity(50);
                            let mut tmp = [0u8; 50];
                            let read_deadline = Instant::now() + Duration::from_millis(500);
                            while hdr.len() < 50 {
                                let rem = read_deadline.saturating_duration_since(Instant::now());
                                if rem.is_zero() {
                                    break;
                                }
                                let need = 50 - hdr.len();
                                tokio::select! {
                                    biased;
                                    () = wait_stop(&mut stop) => return,
                                    res = tokio::time::timeout(rem, client.read(&mut tmp[..need])) => {
                                        match res {
                                            Ok(Ok(0)) | Ok(Err(_)) => return,
                                            Ok(Ok(n)) => {
                                                hdr.extend_from_slice(&tmp[..n]);
                                                if hdr.len() >= 4 && &hdr[..4] != b"CCHB" {
                                                    break;
                                                }
                                            }
                                            Err(_) => break,
                                        }
                                    }
                                }
                            }

                            let src_id = if hdr.len() >= 50 && &hdr[..4] == b"CCHB" {
                                String::from_utf8_lossy(&hdr[10..50]).into_owned()
                            } else {
                                "*".to_string()
                            };

                            let init_pol = mesh.resolve(&src_id, &dst_id);
                            if init_pol.c2s == LinkRule::Drop || init_pol.s2c == LinkRule::Drop {
                                return;
                            }

                            let mut rev_rx = mesh.subscribe();
                            // If `c2s` is currently blackholed, hold the socket open without even
                            // connecting to `real_bus_addr` (so `dst` never receives anything) until
                            // either the rule heals or the peer times out and closes.
                            while mesh.resolve(&src_id, &dst_id).c2s == LinkRule::Blackhole {
                                let mut discard = [0u8; 64];
                                tokio::select! {
                                    biased;
                                    () = wait_stop(&mut stop) => return,
                                    res = rev_rx.changed() => {
                                        if res.is_err() {
                                            return;
                                        }
                                    }
                                    res = client.read(&mut discard) => {
                                        match res {
                                            Ok(0) | Err(_) => return,
                                            Ok(_) => {}
                                        }
                                    }
                                }
                            }

                            if mesh.resolve(&src_id, &dst_id).c2s == LinkRule::Drop {
                                return;
                            }

                            let Ok(upstream) = TcpStream::connect(real_bus_addr).await else {
                                return;
                            };
                            let _ = upstream.set_nodelay(true);

                            let (cr, cw) = client.into_split();
                            let (ur, uw) = upstream.into_split();
                            let mesh_c2s = Arc::clone(&mesh);
                            let mesh_s2c = Arc::clone(&mesh);
                            let src_c2s = src_id.clone();
                            let dst_c2s = dst_id.clone();
                            let src_s2c = src_id;
                            let dst_s2c = dst_id;
                            let rev_c2s = mesh.subscribe();
                            let rev_s2c = mesh.subscribe();
                            let stop_c2s = stop.clone();
                            let stop_s2c = stop;

                            let f1 = forward_half(
                                cr,
                                uw,
                                Some(hdr),
                                move || mesh_c2s.resolve(&src_c2s, &dst_c2s).c2s,
                                rev_c2s,
                                stop_c2s,
                                &st.bytes_c2s,
                                &st.cuts_triggered,
                            );
                            let f2 = forward_half(
                                ur,
                                cw,
                                None,
                                move || mesh_s2c.resolve(&src_s2c, &dst_s2c).s2c,
                                rev_s2c,
                                stop_s2c,
                                &st.bytes_s2c,
                                &st.cuts_triggered,
                            );
                            tokio::select! {
                                _ = f1 => {}
                                _ = f2 => {}
                            }
                        });
                    }
                    Some(_) = conns.join_next(), if !conns.is_empty() => {}
                }
            }
            conns.abort_all();
            while conns.join_next().await.is_some() {}
        });

        Self {
            stop_tx,
            task: Some(task),
        }
    }

    async fn shutdown(mut self) {
        let _ = self.stop_tx.send(true);
        if let Some(task) = self.task.take() {
            let _ = tokio::time::timeout(Duration::from_secs(3), task).await;
        }
    }
}

impl Drop for ClusterBusProxy {
    fn drop(&mut self) {
        let _ = self.stop_tx.send(true);
        if let Some(task) = self.task.take() {
            task.abort();
        }
    }
}

// ============================================================================
// Embedded Cluster & Replication Test Node Harnesses
// ============================================================================

struct ProxiedClusterNode {
    real_addr: SocketAddr,
    proxy_client: ProxyLink,
    proxy_bus_port: u16,
    bus_proxy: Option<ClusterBusProxy>,
    engine: Arc<Engine>,
    node_id: String,
    stop: Option<oneshot::Sender<()>>,
    task: Option<tokio::task::JoinHandle<()>>,
    _dir: TempDir,
}

impl ProxiedClusterNode {
    async fn start(tag: &str, timeout_ms: u64, mesh: Arc<ClusterBusMesh>) -> Self {
        let dir = TempDir::new(tag);
        let config_file = dir.path().join("nodes.conf");

        let real_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let real_addr = real_listener.local_addr().unwrap();

        let proxy_client_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let proxy_client_port = proxy_client_listener.local_addr().unwrap().port();
        let proxy_bus_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let proxy_bus_port = proxy_bus_listener.local_addr().unwrap().port();

        let engine = Arc::new(Engine::new(Store::new(4)));
        engine.replication().set_repl_timeout(2);
        engine.replication().set_repl_ping_replica_period(1);

        let cfg = ClusterConfig {
            enabled: true,
            config_file,
            node_timeout_ms: timeout_ms,
            cluster_port: Some(0),
            announce_ip: Some("127.0.0.1".to_string()),
            announce_port: Some(proxy_client_port),
            announce_bus_port: Some(proxy_bus_port),
            require_full_coverage: true,
            replica_no_failover: false,
        };
        let options = Options {
            cluster: Some(cfg),
            ..Options::default()
        };
        let (stop_tx, stop_rx) = oneshot::channel::<()>();
        let eng = Arc::clone(&engine);
        let task = tokio::spawn(async move {
            let _ = server::serve_until(real_listener, eng, options, async move {
                let _ = stop_rx.await;
            })
            .await;
        });

        wait_until(
            Duration::from_secs(5),
            "proxied cluster node initializes bus",
            || async { engine.cluster().is_enabled() && engine.cluster().bus_port() != 0 },
        )
        .await;

        let node_id = engine.cluster().my_id();
        let real_bus_addr: SocketAddr = format!("127.0.0.1:{}", engine.cluster().bus_port())
            .parse()
            .unwrap();

        let proxy_client = ProxyLink::start_with_listener(proxy_client_listener, real_addr);
        let bus_proxy = ClusterBusProxy::start(proxy_bus_listener, real_bus_addr, node_id.clone(), mesh);

        Self {
            real_addr,
            proxy_client,
            proxy_bus_port,
            bus_proxy: Some(bus_proxy),
            engine,
            node_id,
            stop: Some(stop_tx),
            task: Some(task),
            _dir: dir,
        }
    }

    /// Connect directly to the node's real client port (bypasses inter-node proxy,
    /// modeling a client partitioned into the same side as this node).
    async fn direct_client(&self) -> AsyncClient {
        AsyncClient::connect(self.real_addr).await
    }

    async fn shutdown(mut self) {
        if let Some(bp) = self.bus_proxy.take() {
            bp.shutdown().await;
        }
        if let Some(tx) = self.stop.take() {
            let _ = tx.send(());
        }
        if let Some(task) = self.task.take() {
            let _ = tokio::time::timeout(Duration::from_secs(3), task).await;
        }
        let _ = self.proxy_client.stop_tx.send(true);
    }
}

impl Drop for ProxiedClusterNode {
    fn drop(&mut self) {
        if let Some(tx) = self.stop.take() {
            let _ = tx.send(());
        }
    }
}

struct ReplNode {
    addr: SocketAddr,
    engine: Arc<Engine>,
    stop: Option<oneshot::Sender<()>>,
    task: Option<tokio::task::JoinHandle<()>>,
    sweeper: Option<tokio::task::JoinHandle<()>>,
}

impl ReplNode {
    async fn start() -> Self {
        let engine = Arc::new(Engine::new(Store::new(4)));
        engine.replication().set_repl_timeout(2);
        engine.replication().set_repl_ping_replica_period(1);
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let (stop_tx, stop_rx) = oneshot::channel::<()>();
        let eng = Arc::clone(&engine);
        let sweeper = tokio::spawn(server::sweep_expired(Arc::clone(&engine)));
        let task = tokio::spawn(async move {
            let _ = server::serve_until(listener, eng, Options::default(), async move {
                let _ = stop_rx.await;
            })
            .await;
        });
        Self {
            addr,
            engine,
            stop: Some(stop_tx),
            task: Some(task),
            sweeper: Some(sweeper),
        }
    }

    async fn client(&self) -> AsyncClient {
        AsyncClient::connect(self.addr).await
    }

    async fn shutdown(mut self) {
        if let Some(tx) = self.stop.take() {
            let _ = tx.send(());
        }
        if let Some(task) = self.task.take() {
            let _ = tokio::time::timeout(Duration::from_secs(3), task).await;
        }
        if let Some(sw) = self.sweeper.take() {
            sw.abort();
            let _ = sw.await;
        }
    }
}

impl Drop for ReplNode {
    fn drop(&mut self) {
        if let Some(tx) = self.stop.take() {
            let _ = tx.send(());
        }
        if let Some(sw) = self.sweeper.take() {
            sw.abort();
        }
    }
}

fn key_in_range(prefix: &str, start: u16, end: u16) -> String {
    for i in 0..200_000 {
        let candidate = format!("{prefix}:{i}");
        let slot = key_hash_slot(candidate.as_bytes());
        if slot >= start && slot <= end {
            return candidate;
        }
    }
    panic!("no key found in slot range {start}..={end}");
}

// ============================================================================
// Test 0: Verify All 5 Proxy Fault-Injection Rules Deterministically
// ============================================================================

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn proxy_fault_injection_rules_pass_blackhole_drop_delay_cut() {
    let node = ReplNode::start().await;
    let proxy = ProxyLink::start(node.addr).await;

    // 1. Pass
    {
        let mut c = AsyncClient::connect(proxy.addr()).await;
        assert_eq!(c.cmd(&["PING"]).await, Resp::simple("PONG"));
    }

    // 2. Delay(60ms)
    proxy.set_policy(LinkPolicy {
        c2s: LinkRule::Delay(Duration::from_millis(60)),
        s2c: LinkRule::Pass,
    });
    {
        let mut c = AsyncClient::connect(proxy.addr()).await;
        let t0 = Instant::now();
        assert_eq!(c.cmd(&["PING"]).await, Resp::simple("PONG"));
        assert!(
            t0.elapsed() >= Duration::from_millis(50),
            "expected >=50ms delay, got {:?}",
            t0.elapsed()
        );
    }

    // 3. Blackhole (stalls silently without RST; times out cleanly; heals on Pass!)
    proxy.set_both(LinkRule::Pass);
    {
        let mut c = AsyncClient::connect(proxy.addr()).await;
        assert_eq!(c.cmd(&["PING"]).await, Resp::simple("PONG"));
        proxy.set_policy(LinkPolicy {
            c2s: LinkRule::Pass,
            s2c: LinkRule::Blackhole,
        });
        let err = c
            .try_cmd_timeout(&["PING"], Duration::from_millis(120))
            .await
            .expect_err("expected timeout while blackholed");
        assert_eq!(err.kind(), std::io::ErrorKind::TimedOut);

        // Heal to Pass -> buffered PONG arrives cleanly on the exact same open socket!
        proxy.set_both(LinkRule::Pass);
        let reply = c
            .read_reply_timeout(Duration::from_secs(2))
            .await
            .expect("buffered reply should arrive after heal");
        assert_eq!(reply, Resp::simple("PONG"));
    }

    // 4. Drop (immediate disconnect)
    proxy.set_both(LinkRule::Drop);
    {
        let res = match AsyncClient::try_connect(proxy.addr()).await {
            Ok(mut c) => c.try_cmd_timeout(&["PING"], Duration::from_secs(1)).await,
            Err(e) => Err(e),
        };
        assert!(res.is_err(), "expected disconnect on Drop rule");
    }

    // 5. CutAfterBytes(32) on server->client (cuts mid-reply on a large GET)
    proxy.set_both(LinkRule::Pass);
    proxy.reset_cuts();
    {
        let mut direct = node.client().await;
        let big = "A".repeat(4096);
        assert_eq!(direct.cmd(&["SET", "bigkey", &big]).await, Resp::ok());
    }
    proxy.set_policy(LinkPolicy {
        c2s: LinkRule::Pass,
        s2c: LinkRule::CutAfterBytes(32),
    });
    {
        let mut c = AsyncClient::connect(proxy.addr()).await;
        let res = c.try_cmd_timeout(&["GET", "bigkey"], Duration::from_secs(2)).await;
        assert!(res.is_err(), "expected mid-stream cut");
        assert!(proxy.cuts_triggered() >= 1, "expected cut counter >= 1");
    }

    proxy.shutdown().await;
    node.shutdown().await;
}

// ============================================================================
// Scenario 1: 6-Node Cluster Asymmetric Primary Isolation & Quorum Failover
// ============================================================================

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn scenario_1_cluster_asymmetric_isolation_quorum_failover() {
    let mesh = ClusterBusMesh::new();
    let timeout_ms = 500;

    // 6-node cluster: 3 primaries (A, B, C) + 3 replicas (A1, A2 on Shard A; B1 on Shard B).
    let pa = ProxiedClusterNode::start("s1-pa", timeout_ms, Arc::clone(&mesh)).await;
    let pb = ProxiedClusterNode::start("s1-pb", timeout_ms, Arc::clone(&mesh)).await;
    let pc = ProxiedClusterNode::start("s1-pc", timeout_ms, Arc::clone(&mesh)).await;
    let ra1 = ProxiedClusterNode::start("s1-ra1", timeout_ms, Arc::clone(&mesh)).await;
    let ra2 = ProxiedClusterNode::start("s1-ra2", timeout_ms, Arc::clone(&mesh)).await;
    let rb1 = ProxiedClusterNode::start("s1-rb1", timeout_ms, Arc::clone(&mesh)).await;

    let mut ca = pa.direct_client().await;
    let mut cb = pb.direct_client().await;
    let mut cc = pc.direct_client().await;
    let mut cra1 = ra1.direct_client().await;
    let mut cra2 = ra2.direct_client().await;
    let mut crb1 = rb1.direct_client().await;

    // Assign distinct initial config epochs and full 16,384 slot coverage.
    assert_eq!(ca.cmd(&["CLUSTER", "SET-CONFIG-EPOCH", "1"]).await, Resp::ok());
    assert_eq!(cb.cmd(&["CLUSTER", "SET-CONFIG-EPOCH", "2"]).await, Resp::ok());
    assert_eq!(cc.cmd(&["CLUSTER", "SET-CONFIG-EPOCH", "3"]).await, Resp::ok());

    assert_eq!(ca.cmd(&["CLUSTER", "ADDSLOTSRANGE", "0", "5460"]).await, Resp::ok());
    assert_eq!(cb.cmd(&["CLUSTER", "ADDSLOTSRANGE", "5461", "10922"]).await, Resp::ok());
    assert_eq!(cc.cmd(&["CLUSTER", "ADDSLOTSRANGE", "10923", "16383"]).await, Resp::ok());

    // Chain MEET all 6 nodes via their proxied announce_port / announce_bus_port.
    let meet_pairs = [
        (&mut ca, pb.proxy_client.addr().port(), pb.proxy_bus_port),
        (&mut cb, pc.proxy_client.addr().port(), pc.proxy_bus_port),
        (&mut cra1, pa.proxy_client.addr().port(), pa.proxy_bus_port),
        (&mut cra2, pb.proxy_client.addr().port(), pb.proxy_bus_port),
        (&mut crb1, pc.proxy_client.addr().port(), pc.proxy_bus_port),
    ];
    for (client, pport, bport) in meet_pairs {
        assert_eq!(
            client
                .cmd(&["CLUSTER", "MEET", "127.0.0.1", &pport.to_string(), &bport.to_string()])
                .await,
            Resp::ok()
        );
    }

    // Wait for full 6-node gossip convergence and cluster_state:ok.
    wait_until(Duration::from_secs(6), "all 6 nodes converge", || async {
        for n in [&pa, &pb, &pc, &ra1, &ra2, &rb1] {
            let st = n.engine.cluster().state_read();
            let known = st.nodes.values().filter(|x| !x.handshake).count();
            let (assigned, ok, _, fail, state_ok) = st.slot_health(true);
            if known < 6 || assigned != NUM_SLOTS || ok != NUM_SLOTS || fail != 0 || !state_ok {
                return false;
            }
        }
        true
    })
    .await;

    // Attach replicas: A1 & A2 -> Primary A; B1 -> Primary B.
    assert_eq!(cra1.cmd(&["CLUSTER", "REPLICATE", &pa.node_id]).await, Resp::ok());
    assert_eq!(cra2.cmd(&["CLUSTER", "REPLICATE", &pa.node_id]).await, Resp::ok());
    assert_eq!(crb1.cmd(&["CLUSTER", "REPLICATE", &pb.node_id]).await, Resp::ok());
    // This scenario explicitly asserts manual `CLUSTER FAILOVER` / `FORCE` behavior
    // (autonomous gossip failover is tested in Scenario 5 below).
    for c in [&mut cra1, &mut cra2, &mut crb1] {
        assert_eq!(
            c.cmd(&["CONFIG", "SET", "cluster-replica-no-failover", "yes"]).await,
            Resp::ok()
        );
    }

    wait_until(Duration::from_secs(6), "all 3 replicas online and acking", || async {
        online_replicas(&pa.engine) == 2 && online_replicas(&pb.engine) == 1
    })
    .await;

    // Seed pre-partition data on Shard A (acked by BOTH A1 & A2) and Shard B (acked by B1).
    let k_shared = key_in_range("s1:shared", 0, 5460);
    let k_pre = key_in_range("s1:pre", 0, 5460);
    let k_b = key_in_range("s1:shardb", 5461, 10922);

    assert_eq!(ca.cmd(&["SET", &k_shared, "v0"]).await, Resp::ok());
    assert_eq!(ca.cmd(&["SET", &k_pre, "pre_partition_ok"]).await, Resp::ok());
    assert_eq!(ca.cmd(&["WAIT", "2", "5000"]).await, Resp::Integer(2));

    assert_eq!(cb.cmd(&["SET", &k_b, "b_initial"]).await, Resp::ok());
    assert_eq!(cb.cmd(&["WAIT", "1", "5000"]).await, Resp::Integer(1));

    // ------------------------------------------------------------------
    // Fault Injection: Asymmetrically blackhole Primary A from cluster!
    // ------------------------------------------------------------------
    // - B -> A and C -> A bus: c2s=Pass, s2c=Blackhole (PINGs reach A so A still
    //   considers B & C reachable, while A's PONG replies silently vanish!)
    // - A -> * bus: Blackhole (A's outbound heartbeats never reach peers)
    // - {A1, A2, B1} -> A bus: Blackhole
    // - A's inter-node replication/client proxy: Blackhole (stalls A's replication
    //   streams to A1/A2 without RST while direct minority client reaches A!).
    mesh.set_link_policy(
        &pb.node_id,
        &pa.node_id,
        LinkPolicy {
            c2s: LinkRule::Pass,
            s2c: LinkRule::Blackhole,
        },
    );
    mesh.set_link_policy(
        &pc.node_id,
        &pa.node_id,
        LinkPolicy {
            c2s: LinkRule::Pass,
            s2c: LinkRule::Blackhole,
        },
    );
    mesh.set_link_policy(
        &pa.node_id,
        "*",
        LinkPolicy {
            c2s: LinkRule::Blackhole,
            s2c: LinkRule::Blackhole,
        },
    );
    for peer in [&ra1.node_id, &ra2.node_id, &rb1.node_id] {
        mesh.set_link_policy(
            peer,
            &pa.node_id,
            LinkPolicy {
                c2s: LinkRule::Blackhole,
                s2c: LinkRule::Blackhole,
            },
        );
    }
    pa.proxy_client.set_both(LinkRule::Blackhole);

    // Minority client connected directly to isolated Primary A attempts SET + WAIT 1:
    // Primary A cannot reach any replica -> WAIT 1 MUST return 0!
    let k_minority = key_in_range("s1:minority", 0, 5460);
    assert_eq!(ca.cmd(&["SET", &k_minority, "stale_minority_write"]).await, Resp::ok());
    assert_eq!(ca.cmd(&["SET", &k_shared, "stale_overwrite"]).await, Resp::ok());
    assert_eq!(
        ca.cmd(&["WAIT", "1", "250"]).await,
        Resp::Integer(0),
        "isolated minority primary must not satisfy WAIT 1"
    );

    // Majority masters (B & C) detect PFAIL -> reach quorum FAIL on Primary A
    // and broadcast MSG_FAIL to Replica A1 & A2.
    wait_until(
        Duration::from_secs(6),
        "majority (B, C, A1) marks isolated Primary A as FAIL",
        || async {
            let b_fail = pb
                .engine
                .cluster()
                .state_read()
                .nodes
                .get(&pa.node_id)
                .is_some_and(|n| n.fail);
            let c_fail = pc
                .engine
                .cluster()
                .state_read()
                .nodes
                .get(&pa.node_id)
                .is_some_and(|n| n.fail);
            let a1_fail = ra1
                .engine
                .cluster()
                .state_read()
                .nodes
                .get(&pa.node_id)
                .is_some_and(|n| n.fail);
            b_fail && c_fail && a1_fail
        },
    )
    .await;

    // Plain CLUSTER FAILOVER refuses while master is failed; FORCE promotes A1.
    let err = err_str(&cra1.cmd(&["CLUSTER", "FAILOVER"]).await);
    assert!(err.contains("FORCE"), "expected FORCE error, got: {err}");
    assert_eq!(cra1.cmd(&["CLUSTER", "FAILOVER", "FORCE"]).await, Resp::ok());

    let promoted_epoch = ra1.engine.cluster().state_read().me().config_epoch;
    let old_a_epoch = pa.engine.cluster().state_read().me().config_epoch;
    assert!(
        promoted_epoch > old_a_epoch,
        "promoted A1 epoch ({promoted_epoch}) must exceed old Primary A epoch ({old_a_epoch})"
    );

    // Wait for majority (B, C, A2, B1) to recognize A1 as owner of slots 0..=5460.
    wait_until(
        Duration::from_secs(5),
        "majority converges on promoted A1 owning 0..=5460",
        || async {
            for n in [&pb, &pc, &ra1, &ra2, &rb1] {
                let st = n.engine.cluster().state_read();
                if st.slot_owners[0].as_deref() != Some(ra1.node_id.as_str())
                    || st.slot_owners[5460].as_deref() != Some(ra1.node_id.as_str())
                    || !st.slot_health(true).4
                {
                    return false;
                }
            }
            true
        },
    )
    .await;

    // Re-point sibling replica A2 to newly promoted primary A1 so Shard A has a
    // live majority quorum replica while old Primary A is STILL partitioned!
    assert_eq!(cra2.cmd(&["CLUSTER", "REPLICATE", &ra1.node_id]).await, Resp::ok());
    wait_until(
        Duration::from_secs(5),
        "sibling replica A2 online on promoted A1",
        || async { online_replicas(&ra1.engine) == 1 },
    )
    .await;

    // Majority WAIT 1 writes on promoted A1 WHILE old Primary A is still blackholed!
    let mut majority_writes = Vec::new();
    for i in 0..20 {
        let k = key_in_range(&format!("s1:maj:{i}"), 0, 5460);
        let v = format!("majority_acked_{i}");
        assert_eq!(cra1.cmd(&["SET", &k, &v]).await, Resp::ok());
        majority_writes.push((k, v));
    }
    assert_eq!(cra1.cmd(&["SET", &k_shared, "majority_v2"]).await, Resp::ok());
    assert_eq!(
        cra1.cmd(&["WAIT", "1", "5000"]).await,
        Resp::Integer(1),
        "promoted A1 must satisfy WAIT 1 on majority side"
    );

    // Shard B also continues accepting WAIT 1 writes throughout the partition.
    assert_eq!(cb.cmd(&["SET", &k_b, "b_during_partition"]).await, Resp::ok());
    assert_eq!(cb.cmd(&["WAIT", "1", "5000"]).await, Resp::Integer(1));

    // ------------------------------------------------------------------
    // Partition Heal: old Primary A must auto-step-down on higher configEpoch
    // and converge to A1 with zero lost majority writes & zero split-brain!
    // ------------------------------------------------------------------
    mesh.clear_all();
    pa.proxy_client.set_both(LinkRule::Pass);

    wait_until(
        Duration::from_secs(8),
        "old Primary A steps down to Replica(A1) and syncs",
        || async {
            let role_ok = pa.engine.cluster().state_read().me().role
                == NodeRole::Replica(ra1.node_id.clone());
            let online_2 = online_replicas(&ra1.engine) == 2;
            role_ok && online_2
        },
    )
    .await;

    // All 6 nodes agree on identical ownership across all 16,384 slots & cluster_state:ok.
    wait_until(
        Duration::from_secs(6),
        "all 6 nodes converge to cluster_state:ok with identical slot owners",
        || async {
            let ref_owners = ra1.engine.cluster().state_read().slot_owners.clone();
            for n in [&pa, &pb, &pc, &ra1, &ra2, &rb1] {
                let st = n.engine.cluster().state_read();
                if !st.slot_health(true).4 || st.slot_owners != ref_owners {
                    return false;
                }
            }
            true
        },
    )
    .await;

    // Post-heal write on A1 acknowledged by BOTH replicas (A2 + demoted old Primary A)!
    let k_post = key_in_range("s1:postheal", 0, 5460);
    assert_eq!(cra1.cmd(&["SET", &k_post, "converged_ok"]).await, Resp::ok());
    assert_eq!(cra1.cmd(&["WAIT", "2", "5000"]).await, Resp::Integer(2));

    // Verify READONLY reads on BOTH demoted old Primary A and sibling A2 match A1 bit-for-bit:
    // - 100% of pre-partition, WAIT 1 majority writes, and post-heal writes present
    // - 0% of unacknowledged minority writes remain (zero split-brain divergence!)
    assert_eq!(ca.cmd(&["READONLY"]).await, Resp::ok());
    assert_eq!(cra2.cmd(&["READONLY"]).await, Resp::ok());

    // Writes attempted against demoted A must now redirect MOVED to A1.
    let moved = err_str(&ca.cmd(&["SET", &k_pre, "rejected"]).await);
    assert!(
        moved.starts_with("MOVED "),
        "demoted old primary A must redirect writes with MOVED, got: {moved}"
    );

    for (label, client) in [("A1", &mut cra1), ("A2", &mut cra2), ("demoted-A", &mut ca)] {
        assert_eq!(
            client.cmd(&["GET", &k_pre]).await,
            Resp::bulk("pre_partition_ok"),
            "{label} missing pre-partition key"
        );
        assert_eq!(
            client.cmd(&["GET", &k_shared]).await,
            Resp::bulk("majority_v2"),
            "{label} diverged on shared key"
        );
        assert_eq!(
            client.cmd(&["GET", &k_minority]).await,
            Resp::Null,
            "{label} retained unacknowledged minority write (split-brain!)"
        );
        assert_eq!(
            client.cmd(&["GET", &k_post]).await,
            Resp::bulk("converged_ok"),
            "{label} missing post-heal key"
        );
        for (k, v) in &majority_writes {
            assert_eq!(
                client.cmd(&["GET", k]).await,
                Resp::bulk(v.clone()),
                "{label} lost WAIT-1 acknowledged majority key {k}"
            );
        }
    }

    // Shutdown cleanly.
    pa.shutdown().await;
    pb.shutdown().await;
    pc.shutdown().await;
    ra1.shutdown().await;
    ra2.shutdown().await;
    rb1.shutdown().await;
}

// ============================================================================
// Scenario 5: Autonomous Cluster Gossip Failover, Half-Duplex Blackhole & Flapping
// ============================================================================

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn scenario_5_cluster_autonomous_gossip_failover_and_flapping_links() {
    let mesh = ClusterBusMesh::new();
    let timeout_ms = 500;

    // 6-node cluster: 3 primaries (A, B, C) + 3 replicas (A1, A2 on Shard A; B1 on Shard B).
    let pa = ProxiedClusterNode::start("s5-pa", timeout_ms, Arc::clone(&mesh)).await;
    let pb = ProxiedClusterNode::start("s5-pb", timeout_ms, Arc::clone(&mesh)).await;
    let pc = ProxiedClusterNode::start("s5-pc", timeout_ms, Arc::clone(&mesh)).await;
    let ra1 = ProxiedClusterNode::start("s5-ra1", timeout_ms, Arc::clone(&mesh)).await;
    let ra2 = ProxiedClusterNode::start("s5-ra2", timeout_ms, Arc::clone(&mesh)).await;
    let rb1 = ProxiedClusterNode::start("s5-rb1", timeout_ms, Arc::clone(&mesh)).await;

    let mut ca = pa.direct_client().await;
    let mut cb = pb.direct_client().await;
    let mut cc = pc.direct_client().await;
    let mut cra1 = ra1.direct_client().await;
    let mut cra2 = ra2.direct_client().await;
    let mut crb1 = rb1.direct_client().await;

    assert_eq!(ca.cmd(&["CLUSTER", "SET-CONFIG-EPOCH", "1"]).await, Resp::ok());
    assert_eq!(cb.cmd(&["CLUSTER", "SET-CONFIG-EPOCH", "2"]).await, Resp::ok());
    assert_eq!(cc.cmd(&["CLUSTER", "SET-CONFIG-EPOCH", "3"]).await, Resp::ok());

    assert_eq!(ca.cmd(&["CLUSTER", "ADDSLOTSRANGE", "0", "5460"]).await, Resp::ok());
    assert_eq!(cb.cmd(&["CLUSTER", "ADDSLOTSRANGE", "5461", "10922"]).await, Resp::ok());
    assert_eq!(cc.cmd(&["CLUSTER", "ADDSLOTSRANGE", "10923", "16383"]).await, Resp::ok());

    for (client, pport, bport) in [
        (&mut ca, pb.proxy_client.addr().port(), pb.proxy_bus_port),
        (&mut cb, pc.proxy_client.addr().port(), pc.proxy_bus_port),
        (&mut cra1, pa.proxy_client.addr().port(), pa.proxy_bus_port),
        (&mut cra2, pb.proxy_client.addr().port(), pb.proxy_bus_port),
        (&mut crb1, pc.proxy_client.addr().port(), pc.proxy_bus_port),
    ] {
        assert_eq!(
            client
                .cmd(&["CLUSTER", "MEET", "127.0.0.1", &pport.to_string(), &bport.to_string()])
                .await,
            Resp::ok()
        );
    }

    wait_until(Duration::from_secs(6), "all 6 nodes converge", || async {
        for n in [&pa, &pb, &pc, &ra1, &ra2, &rb1] {
            let st = n.engine.cluster().state_read();
            let known = st.nodes.values().filter(|x| !x.handshake).count();
            if known < 6 || !st.slot_health(true).4 {
                return false;
            }
        }
        true
    })
    .await;

    // Attach replicas with automatic failover enabled (default cluster-replica-no-failover=no).
    assert_eq!(cra1.cmd(&["CLUSTER", "REPLICATE", &pa.node_id]).await, Resp::ok());
    assert_eq!(cra2.cmd(&["CLUSTER", "REPLICATE", &pa.node_id]).await, Resp::ok());
    assert_eq!(crb1.cmd(&["CLUSTER", "REPLICATE", &pb.node_id]).await, Resp::ok());

    wait_until(Duration::from_secs(6), "all 3 replicas online", || async {
        online_replicas(&pa.engine) == 2 && online_replicas(&pb.engine) == 1
    })
    .await;

    let k_pre = key_in_range("s5:pre", 0, 5460);
    let k_shared = key_in_range("s5:shared", 0, 5460);
    let k_b = key_in_range("s5:shardb", 5461, 10922);
    assert_eq!(ca.cmd(&["SET", &k_pre, "pre_ok"]).await, Resp::ok());
    assert_eq!(ca.cmd(&["SET", &k_shared, "v0"]).await, Resp::ok());
    assert_eq!(ca.cmd(&["WAIT", "2", "5000"]).await, Resp::Integer(2));
    assert_eq!(cb.cmd(&["SET", &k_b, "b_ok"]).await, Resp::ok());
    assert_eq!(cb.cmd(&["WAIT", "1", "5000"]).await, Resp::Integer(1));

    // Brief sub-timeout link jitter on Shard B must NOT trigger false FAIL or echo loops.
    mesh.set_link_policy(
        &pc.node_id,
        &pb.node_id,
        LinkPolicy {
            c2s: LinkRule::Delay(Duration::from_millis(60)),
            s2c: LinkRule::Delay(Duration::from_millis(60)),
        },
    );
    tokio::time::sleep(Duration::from_millis(200)).await;
    mesh.clear_all();
    assert!(
        !pc.engine
            .cluster()
            .state_read()
            .nodes
            .get(&pb.node_id)
            .is_some_and(|n| n.fail),
        "brief link jitter must not mark healthy Primary B as FAIL"
    );

    // Reverse half-duplex asymmetric blackhole on Primary A:
    // - A -> {B, C}: c2s=Pass, s2c=Blackhole (A's inbound MSG_PING STILL reaches B & C,
    //   but PONGs back to A vanish and {B, C}'s outbound PINGs to A fail!).
    // - {B, C, A1, A2, B1} -> A: Blackhole
    // - A -> {A1, A2, B1}: Blackhole
    // - A's client/replication proxy: Blackhole
    for peer in [&pb.node_id, &pc.node_id] {
        mesh.set_link_policy(
            &pa.node_id,
            peer,
            LinkPolicy {
                c2s: LinkRule::Pass,
                s2c: LinkRule::Blackhole,
            },
        );
        mesh.set_link_policy(
            peer,
            &pa.node_id,
            LinkPolicy {
                c2s: LinkRule::Blackhole,
                s2c: LinkRule::Blackhole,
            },
        );
    }
    for peer in [&ra1.node_id, &ra2.node_id, &rb1.node_id] {
        mesh.set_link_policy(
            &pa.node_id,
            peer,
            LinkPolicy {
                c2s: LinkRule::Blackhole,
                s2c: LinkRule::Blackhole,
            },
        );
        mesh.set_link_policy(
            peer,
            &pa.node_id,
            LinkPolicy {
                c2s: LinkRule::Blackhole,
                s2c: LinkRule::Blackhole,
            },
        );
    }
    pa.proxy_client.set_both(LinkRule::Blackhole);

    // Unacknowledged minority write on isolated A must fail WAIT 1.
    let k_minority = key_in_range("s5:minority", 0, 5460);
    assert_eq!(ca.cmd(&["SET", &k_minority, "stale"]).await, Resp::ok());
    assert_eq!(ca.cmd(&["SET", &k_shared, "stale_v1"]).await, Resp::ok());
    assert_eq!(ca.cmd(&["WAIT", "1", "250"]).await, Resp::Integer(0));

    // With ZERO manual CLUSTER FAILOVER or CLUSTER REPLICATE commands:
    // 1. Majority (B & C) detects A as FAIL despite A's one-way inbound PINGs.
    // 2. One of {A1, A2} autonomously wins quorum MSG_FAILOVER_AUTH_REQUEST/ACK election.
    // 3. The sibling replica automatically switches to replicate the winner!
    wait_until(
        Duration::from_secs(10),
        "autonomous quorum failover promotes one Shard A replica and converges majority",
        || async {
            let a1_master = ra1.engine.cluster().state_read().me().is_master()
                && ra1.engine.cluster().state_read().me().slots.count() == 5461;
            let a2_master = ra2.engine.cluster().state_read().me().is_master()
                && ra2.engine.cluster().state_read().me().slots.count() == 5461;
            if a1_master == a2_master {
                return false;
            }
            let winner_id = if a1_master { &ra1.node_id } else { &ra2.node_id };
            let sibling = if a1_master { &ra2 } else { &ra1 };
            let winner = if a1_master { &ra1 } else { &ra2 };
            let sibling_repointed = sibling.engine.cluster().state_read().me().role
                == NodeRole::Replica(winner_id.clone());
            let majority_ok = [&pb, &pc, &ra1, &ra2, &rb1].iter().all(|n| {
                let st = n.engine.cluster().state_read();
                st.slot_owners[0].as_deref() == Some(winner_id.as_str())
                    && st.slot_owners[5460].as_deref() == Some(winner_id.as_str())
                    && st.slot_health(true).4
            });
            sibling_repointed && majority_ok && online_replicas(&winner.engine) == 1
        },
    )
    .await;

    let a1_won = ra1.engine.cluster().state_read().me().is_master();
    let (winner, sibling, c_win, c_sib) = if a1_won {
        (&ra1, &ra2, &mut cra1, &mut cra2)
    } else {
        (&ra2, &ra1, &mut cra2, &mut cra1)
    };
    assert!(
        winner.engine.cluster().state_read().me().config_epoch
            > pa.engine.cluster().state_read().me().config_epoch
    );

    // Majority writes on the autonomously promoted winner succeed with WAIT 1 while A is still isolated!
    let mut maj_keys = Vec::new();
    for i in 0..15 {
        let k = key_in_range(&format!("s5:maj:{i}"), 0, 5460);
        let v = format!("maj_{i}");
        assert_eq!(c_win.cmd(&["SET", &k, &v]).await, Resp::ok());
        maj_keys.push((k, v));
    }
    assert_eq!(c_win.cmd(&["SET", &k_shared, "majority_v2"]).await, Resp::ok());
    assert_eq!(c_win.cmd(&["WAIT", "1", "5000"]).await, Resp::Integer(1));

    // Heal partition -> old Primary A auto-demotes to Replica(winner) and syncs with zero split-brain.
    mesh.clear_all();
    pa.proxy_client.set_both(LinkRule::Pass);

    wait_until(
        Duration::from_secs(10),
        "healed old Primary A demotes to winner and all 6 nodes converge",
        || async {
            let a_demoted = pa.engine.cluster().state_read().me().role
                == NodeRole::Replica(winner.node_id.clone());
            let two_online = online_replicas(&winner.engine) == 2;
            let ref_owners = winner.engine.cluster().state_read().slot_owners.clone();
            let all_agree = [&pa, &pb, &pc, &ra1, &ra2, &rb1].iter().all(|n| {
                let st = n.engine.cluster().state_read();
                st.slot_health(true).4 && st.slot_owners == ref_owners
            });
            a_demoted && two_online && all_agree
        },
    )
    .await;

    let k_post = key_in_range("s5:post", 0, 5460);
    assert_eq!(c_win.cmd(&["SET", &k_post, "post_ok"]).await, Resp::ok());
    assert_eq!(c_win.cmd(&["WAIT", "2", "5000"]).await, Resp::Integer(2));

    assert_eq!(ca.cmd(&["READONLY"]).await, Resp::ok());
    assert_eq!(c_sib.cmd(&["READONLY"]).await, Resp::ok());
    for (label, client) in [("winner", c_win), ("sibling", c_sib), ("demoted-A", &mut ca)] {
        assert_eq!(client.cmd(&["GET", &k_pre]).await, Resp::bulk("pre_ok"), "{label}");
        assert_eq!(client.cmd(&["GET", &k_shared]).await, Resp::bulk("majority_v2"), "{label}");
        assert_eq!(client.cmd(&["GET", &k_minority]).await, Resp::Null, "{label}");
        assert_eq!(client.cmd(&["GET", &k_post]).await, Resp::bulk("post_ok"), "{label}");
        for (k, v) in &maj_keys {
            assert_eq!(client.cmd(&["GET", k]).await, Resp::bulk(v.clone()), "{label} {k}");
        }
    }
    let _ = sibling;

    pa.shutdown().await;
    pb.shutdown().await;
    pc.shutdown().await;
    ra1.shutdown().await;
    ra2.shutdown().await;
    rb1.shutdown().await;
}

// ============================================================================
// Scenario 2: Mid-MIGRATE / Live Slot-Migration Drop Nemesis
// ============================================================================

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn scenario_2_mid_migrate_drop_nemesis() {
    let mesh = ClusterBusMesh::new();
    let n1 = ProxiedClusterNode::start("s2-n1", 1000, Arc::clone(&mesh)).await;
    let n2 = ProxiedClusterNode::start("s2-n2", 1000, Arc::clone(&mesh)).await;
    let n3 = ProxiedClusterNode::start("s2-n3", 1000, Arc::clone(&mesh)).await;

    let mut c1 = n1.direct_client().await;
    let mut c2 = n2.direct_client().await;
    let mut c3 = n3.direct_client().await;

    assert_eq!(c1.cmd(&["CLUSTER", "SET-CONFIG-EPOCH", "1"]).await, Resp::ok());
    assert_eq!(c2.cmd(&["CLUSTER", "SET-CONFIG-EPOCH", "2"]).await, Resp::ok());
    assert_eq!(c3.cmd(&["CLUSTER", "SET-CONFIG-EPOCH", "3"]).await, Resp::ok());

    assert_eq!(c1.cmd(&["CLUSTER", "ADDSLOTSRANGE", "0", "5460"]).await, Resp::ok());
    assert_eq!(c2.cmd(&["CLUSTER", "ADDSLOTSRANGE", "5461", "10922"]).await, Resp::ok());
    assert_eq!(c3.cmd(&["CLUSTER", "ADDSLOTSRANGE", "10923", "16383"]).await, Resp::ok());

    assert_eq!(
        c1.cmd(&[
            "CLUSTER",
            "MEET",
            "127.0.0.1",
            &n2.proxy_client.addr().port().to_string(),
            &n2.proxy_bus_port.to_string(),
        ])
        .await,
        Resp::ok()
    );
    assert_eq!(
        c2.cmd(&[
            "CLUSTER",
            "MEET",
            "127.0.0.1",
            &n3.proxy_client.addr().port().to_string(),
            &n3.proxy_bus_port.to_string(),
        ])
        .await,
        Resp::ok()
    );

    wait_until(Duration::from_secs(5), "3-node cluster converges", || async {
        for n in [&n1, &n2, &n3] {
            let st = n.engine.cluster().state_read();
            if st.nodes.values().filter(|x| !x.handshake).count() < 3 || !st.slot_health(true).4 {
                return false;
            }
        }
        true
    })
    .await;

    // Seed background keys across all 3 shards spanning all 16,384 hash slots.
    let mut expected_strings: BTreeMap<String, String> = BTreeMap::new();
    for i in 0..80 {
        let k1 = key_in_range(&format!("bg1:{i}"), 0, 5460);
        let k2 = key_in_range(&format!("bg2:{i}"), 5461, 10922);
        let k3 = key_in_range(&format!("bg3:{i}"), 10923, 16383);
        assert_eq!(c1.cmd(&["SET", &k1, &format!("v1:{i}")]).await, Resp::ok());
        assert_eq!(c2.cmd(&["SET", &k2, &format!("v2:{i}")]).await, Resp::ok());
        assert_eq!(c3.cmd(&["SET", &k3, &format!("v3:{i}")]).await, Resp::ok());
        expected_strings.insert(k1, format!("v1:{i}"));
        expected_strings.insert(k2, format!("v2:{i}"));
        expected_strings.insert(k3, format!("v3:{i}"));
    }

    // Populate a target migrating slot `mig_slot` on N1 with 36 keys of mixed types + TTLs.
    let mig_tag = key_in_range("migslot", 0, 5460);
    let mig_slot = key_hash_slot(mig_tag.as_bytes());
    let mig_slot_str = mig_slot.to_string();

    let mut mig_keys_all: Vec<String> = Vec::new();
    let mut mig_ttl_keys: Vec<String> = Vec::new();
    for i in 0..24 {
        let k = format!("{{{mig_tag}}}:str:{i}");
        let v = format!("payload-{i}-{}", "z".repeat(128));
        if i % 3 == 0 {
            assert_eq!(c1.cmd(&["SET", &k, &v, "PX", "60000"]).await, Resp::ok());
            mig_ttl_keys.push(k.clone());
        } else {
            assert_eq!(c1.cmd(&["SET", &k, &v]).await, Resp::ok());
        }
        expected_strings.insert(k.clone(), v);
        mig_keys_all.push(k);
    }
    let mut mig_hashes: Vec<(String, String, String)> = Vec::new();
    for i in 0..6 {
        let k = format!("{{{mig_tag}}}:hash:{i}");
        let f = format!("f{i}");
        let v = format!("hv{i}");
        assert_eq!(c1.cmd(&["HSET", &k, &f, &v]).await, Resp::Integer(1));
        mig_hashes.push((k.clone(), f, v));
        mig_keys_all.push(k);
    }
    let mut mig_lists: Vec<(String, Vec<String>)> = Vec::new();
    for i in 0..6 {
        let k = format!("{{{mig_tag}}}:list:{i}");
        let items = vec![format!("a{i}"), format!("b{i}"), format!("c{i}")];
        assert_eq!(
            c1.cmd(&["RPUSH", &k, &items[0], &items[1], &items[2]]).await,
            Resp::Integer(3)
        );
        mig_lists.push((k.clone(), items));
        mig_keys_all.push(k);
    }

    assert_eq!(
        c1.cmd(&["CLUSTER", "COUNTKEYSINSLOT", &mig_slot_str]).await,
        Resp::Integer(mig_keys_all.len() as i64)
    );

    // Put `mig_slot` into IMPORTING on N2 and MIGRATING on N1.
    assert_eq!(
        c2.cmd(&["CLUSTER", "SETSLOT", &mig_slot_str, "IMPORTING", &n1.node_id])
            .await,
        Resp::ok()
    );
    assert_eq!(
        c1.cmd(&["CLUSTER", "SETSLOT", &mig_slot_str, "MIGRATING", &n2.node_id])
            .await,
        Resp::ok()
    );

    let n2_proxy_port = n2.proxy_client.addr().port().to_string();

    // Fault 1: Mid-MIGRATE CutAfterBytes(180) on c2s (severs TCP partway through RESTORE-ASKING batch).
    n2.proxy_client.reset_cuts();
    n2.proxy_client.set_policy(LinkPolicy {
        c2s: LinkRule::CutAfterBytes(180),
        s2c: LinkRule::Pass,
    });
    {
        let mut args: Vec<&str> = vec!["MIGRATE", "127.0.0.1", &n2_proxy_port, "", "0", "2000", "KEYS"];
        for k in &mig_keys_all[0..12] {
            args.push(k);
        }
        let err = err_str(&c1.cmd(&args).await);
        assert!(err.starts_with("IOERR"), "expected IOERR on mid-stream cut, got: {err}");
        assert!(n2.proxy_client.cuts_triggered() >= 1);
    }

    // Fault 2: Mid-MIGRATE CutAfterBytes(6) on s2c (some RESTORE-ASKING replies succeed on N2,
    // then reply stream cuts BEFORE N1 finishes reading replies -> N1 MUST NOT delete source keys!).
    n2.proxy_client.reset_cuts();
    n2.proxy_client.set_policy(LinkPolicy {
        c2s: LinkRule::Pass,
        s2c: LinkRule::CutAfterBytes(6),
    });
    {
        let mut args: Vec<&str> = vec!["MIGRATE", "127.0.0.1", &n2_proxy_port, "", "0", "2000", "KEYS"];
        for k in &mig_keys_all[12..24] {
            args.push(k);
        }
        let err = err_str(&c1.cmd(&args).await);
        assert!(err.starts_with("IOERR"), "expected IOERR on s2c cut, got: {err}");
        assert!(n2.proxy_client.cuts_triggered() >= 1);
        // Zero keys from batch 2 may have been deleted on N1 because MIGRATE errored!
        for k in &mig_keys_all[12..24] {
            assert_eq!(c1.cmd(&["EXISTS", k]).await, Resp::Integer(1));
        }
    }

    // Fault 3: Immediate Drop on MIGRATE.
    n2.proxy_client.set_both(LinkRule::Drop);
    {
        let mut args: Vec<&str> = vec!["MIGRATE", "127.0.0.1", &n2_proxy_port, "", "0", "2000", "KEYS"];
        for k in &mig_keys_all[24..30] {
            args.push(k);
        }
        let err = err_str(&c1.cmd(&args).await);
        assert!(err.starts_with("IOERR"), "expected IOERR on Drop, got: {err}");
    }

    // Fault 4: Silent Blackhole timeout on MIGRATE.
    n2.proxy_client.set_both(LinkRule::Blackhole);
    {
        let mut args: Vec<&str> = vec!["MIGRATE", "127.0.0.1", &n2_proxy_port, "", "0", "250", "KEYS"];
        for k in &mig_keys_all[30..] {
            args.push(k);
        }
        let err = err_str(&c1.cmd(&args).await);
        assert!(err.starts_with("IOERR"), "expected IOERR on Blackhole timeout, got: {err}");
    }

    // Concurrent ASKING write on N2 for a brand-new key in `mig_slot` while migrating!
    let k_asking = format!("{{{mig_tag}}}:asking_new");
    let ask_err = err_str(&c1.cmd(&["GET", &k_asking]).await);
    assert!(ask_err.starts_with(&format!("ASK {mig_slot} ")), "got {ask_err}");
    assert_eq!(c2.cmd(&["ASKING"]).await, Resp::ok());
    assert_eq!(c2.cmd(&["SET", &k_asking, "created_during_mig"]).await, Resp::ok());
    expected_strings.insert(k_asking.clone(), "created_during_mig".to_string());

    // Heal proxy & recover/complete migration using GETKEYSINSLOT + MIGRATE ... REPLACE.
    n2.proxy_client.set_both(LinkRule::Pass);
    loop {
        let Resp::Array(batch) = c1
            .cmd(&["CLUSTER", "GETKEYSINSLOT", &mig_slot_str, "10"])
            .await
        else {
            panic!("expected GETKEYSINSLOT array");
        };
        if batch.is_empty() {
            break;
        }
        let keys: Vec<String> = batch.iter().map(as_str).collect();
        let mut args: Vec<&str> = vec![
            "MIGRATE",
            "127.0.0.1",
            &n2_proxy_port,
            "",
            "0",
            "5000",
            "REPLACE",
            "KEYS",
        ];
        for k in &keys {
            args.push(k);
        }
        assert_eq!(c1.cmd(&args).await, Resp::ok());
    }
    assert_eq!(
        c1.cmd(&["CLUSTER", "COUNTKEYSINSLOT", &mig_slot_str]).await,
        Resp::Integer(0)
    );

    // Finalize slot ownership on N2, N1, and N3.
    assert_eq!(
        c2.cmd(&["CLUSTER", "SETSLOT", &mig_slot_str, "NODE", &n2.node_id])
            .await,
        Resp::ok()
    );
    assert_eq!(
        c1.cmd(&["CLUSTER", "SETSLOT", &mig_slot_str, "NODE", &n2.node_id])
            .await,
        Resp::ok()
    );
    assert_eq!(
        c3.cmd(&["CLUSTER", "SETSLOT", &mig_slot_str, "NODE", &n2.node_id])
            .await,
        Resp::ok()
    );

    wait_until(
        Duration::from_secs(5),
        "all 3 nodes agree on migrated slot ownership",
        || async {
            let ref_owners = n2.engine.cluster().state_read().slot_owners.clone();
            ref_owners[usize::from(mig_slot)].as_deref() == Some(n2.node_id.as_str())
                && [&n1, &n2, &n3]
                    .iter()
                    .all(|n| {
                        let st = n.engine.cluster().state_read();
                        st.slot_health(true).4 && st.slot_owners == ref_owners
                    })
        },
    )
    .await;

    // ------------------------------------------------------------------
    // Exhaustive Audit Across ALL 16,384 Hash Slots: Zero Loss, Zero Duplication!
    // ------------------------------------------------------------------
    let owners = n2.engine.cluster().state_read().slot_owners.clone();
    assert_eq!(owners.iter().filter(|o| o.is_some()).count(), NUM_SLOTS);

    let mut seen_keys: HashMap<String, String> = HashMap::new();
    for (node, client) in [(&n1, &mut c1), (&n2, &mut c2), (&n3, &mut c3)] {
        let Resp::Array(keys_resp) = client.cmd(&["KEYS", "*"]).await else {
            panic!("expected KEYS * array");
        };
        for kr in keys_resp {
            let k = as_str(&kr);
            let slot = key_hash_slot(k.as_bytes());
            assert_eq!(
                owners[usize::from(slot)].as_deref(),
                Some(node.node_id.as_str()),
                "key {k} (slot {slot}) found on non-owning node {}",
                node.node_id
            );
            let prev = seen_keys.insert(k.clone(), node.node_id.clone());
            assert!(
                prev.is_none(),
                "DUPLICATE key {k} present on both {:?} and {}",
                prev,
                node.node_id
            );
        }
    }

    let expected_total = expected_strings.len() + mig_hashes.len() + mig_lists.len();
    assert_eq!(
        seen_keys.len(),
        expected_total,
        "key count mismatch (lost or unexpected keys)"
    );

    // Verify exact values & preserved TTLs on owning nodes.
    for (k, expected_v) in &expected_strings {
        let owner = &seen_keys[k];
        let client = if owner == &n1.node_id {
            &mut c1
        } else if owner == &n2.node_id {
            &mut c2
        } else {
            &mut c3
        };
        assert_eq!(client.cmd(&["GET", k]).await, Resp::bulk(expected_v.clone()));
    }
    for k in &mig_ttl_keys {
        let Resp::Integer(pttl) = c2.cmd(&["PTTL", k]).await else {
            panic!("expected PTTL integer");
        };
        assert!(
            pttl > 1_000 && pttl <= 60_000,
            "migrated key {k} lost TTL (pttl={pttl})"
        );
    }
    for (k, f, v) in &mig_hashes {
        assert_eq!(c2.cmd(&["HGET", k, f]).await, Resp::bulk(v.clone()));
    }
    for (k, items) in &mig_lists {
        let expected: Vec<Resp> = items.iter().map(|s| Resp::bulk(s.clone())).collect();
        assert_eq!(c2.cmd(&["LRANGE", k, "0", "-1"]).await, Resp::Array(expected));
    }

    n1.shutdown().await;
    n2.shutdown().await;
    n3.shutdown().await;
}

// ============================================================================
// Scenario 3: Replication Partial (+CONTINUE) & Mid-Stream Full Resync Nemesis
// ============================================================================

#[derive(Debug, PartialEq, Eq)]
struct KeySnapshot {
    kind: String,
    value: String,
    has_ttl: bool,
    pttl_ms: i64,
}

async fn capture_db_snapshot(client: &mut AsyncClient, db: u32) -> BTreeMap<String, KeySnapshot> {
    assert_eq!(client.cmd(&["SELECT", &db.to_string()]).await, Resp::ok());
    let Resp::Array(raw_keys) = client.cmd(&["KEYS", "*"]).await else {
        panic!("expected KEYS * array");
    };
    let mut keys: Vec<String> = raw_keys.iter().map(as_str).collect();
    keys.sort();

    let mut out = BTreeMap::new();
    for k in keys {
        let kind = as_str(&client.cmd(&["TYPE", &k]).await);
        let Resp::Integer(pttl_ms) = client.cmd(&["PTTL", &k]).await else {
            panic!("expected PTTL integer");
        };
        let value = match kind.as_str() {
            "string" => as_str(&client.cmd(&["GET", &k]).await),
            "hash" => {
                let Resp::Array(flat) = client.cmd(&["HGETALL", &k]).await else {
                    panic!("expected HGETALL array");
                };
                let mut pairs: Vec<(String, String)> = flat
                    .chunks_exact(2)
                    .map(|p| (as_str(&p[0]), as_str(&p[1])))
                    .collect();
                pairs.sort();
                format!("{pairs:?}")
            }
            "list" => {
                let Resp::Array(items) = client.cmd(&["LRANGE", &k, "0", "-1"]).await else {
                    panic!("expected LRANGE array");
                };
                let vals: Vec<String> = items.iter().map(as_str).collect();
                format!("{vals:?}")
            }
            "set" => {
                let Resp::Array(items) = client.cmd(&["SMEMBERS", &k]).await else {
                    panic!("expected SMEMBERS array");
                };
                let mut vals: Vec<String> = items.iter().map(as_str).collect();
                vals.sort();
                format!("{vals:?}")
            }
            "zset" => {
                let Resp::Array(items) = client.cmd(&["ZRANGE", &k, "0", "-1", "WITHSCORES"]).await
                else {
                    panic!("expected ZRANGE array");
                };
                let vals: Vec<String> = items.iter().map(as_str).collect();
                format!("{vals:?}")
            }
            other => panic!("unexpected key type {other} for {k}"),
        };
        out.insert(
            k,
            KeySnapshot {
                kind,
                value,
                has_ttl: pttl_ms > 0,
                pttl_ms,
            },
        );
    }
    assert_eq!(client.cmd(&["SELECT", "0"]).await, Resp::ok());
    out
}

fn assert_snapshots_converged(
    label: &str,
    expected: &BTreeMap<String, KeySnapshot>,
    actual: &BTreeMap<String, KeySnapshot>,
) {
    let exp_keys: BTreeSet<&String> = expected.keys().collect();
    let act_keys: BTreeSet<&String> = actual.keys().collect();
    assert_eq!(exp_keys, act_keys, "{label}: keyset mismatch");

    for (k, exp) in expected {
        let act = &actual[k];
        assert_eq!(exp.kind, act.kind, "{label}: type mismatch on {k}");
        assert_eq!(exp.value, act.value, "{label}: value mismatch on {k}");
        assert_eq!(exp.has_ttl, act.has_ttl, "{label}: TTL presence mismatch on {k}");
        if exp.has_ttl {
            let diff = (exp.pttl_ms - act.pttl_ms).abs();
            assert!(
                diff <= 2_000,
                "{label}: TTL drift too large on {k}: primary={}ms vs replica={}ms",
                exp.pttl_ms,
                act.pttl_ms
            );
        } else {
            assert_eq!(act.pttl_ms, -1, "{label}: unexpected TTL on persistent key {k}");
        }
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn scenario_3_replication_partial_and_mid_stream_full_resync_nemesis() {
    let primary = ReplNode::start().await;
    let r1 = ReplNode::start().await;
    let r2 = ReplNode::start().await;

    // Small snapshot wire frames so `$CACHYON-STREAM` spans multiple frames.
    primary.engine.replication().set_snapshot_frame_bytes(4096);

    let proxy_r1 = ProxyLink::start(primary.addr).await;
    let proxy_r2 = ProxyLink::start(primary.addr).await;

    let mut pc = primary.client().await;
    let mut rc1 = r1.client().await;
    let mut rc2 = r2.client().await;

    // Seed diverse dataset across DB 0 and DB 2 (enough bytes to span multiple 4 KiB snapshot frames).
    for i in 0..40 {
        let k = format!("snap:str:{i}");
        let v = format!("v{i}-{}", "X".repeat(512));
        if i % 4 == 0 {
            assert_eq!(pc.cmd(&["SET", &k, &v, "PX", "90000"]).await, Resp::ok());
        } else {
            assert_eq!(pc.cmd(&["SET", &k, &v]).await, Resp::ok());
        }
    }
    assert_eq!(pc.cmd(&["HSET", "snap:hash", "a", "1", "b", "2", "c", "3"]).await, Resp::Integer(3));
    assert_eq!(pc.cmd(&["RPUSH", "snap:list", "x", "y", "z"]).await, Resp::Integer(3));
    assert_eq!(pc.cmd(&["SADD", "snap:set", "m1", "m2", "m3"]).await, Resp::Integer(3));
    assert_eq!(pc.cmd(&["ZADD", "snap:zset", "1.5", "one", "2.5", "two"]).await, Resp::Integer(2));
    assert_eq!(pc.cmd(&["SELECT", "2"]).await, Resp::ok());
    for i in 0..10 {
        assert_eq!(
            pc.cmd(&["SET", &format!("db2:k:{i}"), &format!("db2v:{i}"), "PX", "90000"])
                .await,
            Resp::ok()
        );
    }
    assert_eq!(pc.cmd(&["SELECT", "0"]).await, Resp::ok());

    // ------------------------------------------------------------------
    // Phase A: Mid-$CACHYON-STREAM CutAfterBytes drops on R1
    // ------------------------------------------------------------------
    proxy_r1.reset_cuts();
    proxy_r1.set_policy(LinkPolicy {
        c2s: LinkRule::Pass,
        s2c: LinkRule::CutAfterBytes(512),
    });
    assert_eq!(
        rc1.cmd(&["REPLICAOF", "127.0.0.1", &proxy_r1.addr().port().to_string()])
            .await,
        Resp::ok()
    );
    wait_until(
        Duration::from_secs(5),
        "first mid-snapshot CutAfterBytes(512) triggers",
        || async { proxy_r1.cuts_triggered() >= 1 },
    )
    .await;

    // Replica R1 must NOT expose half-loaded snapshot state after mid-stream cut!
    assert_eq!(rc1.cmd(&["DBSIZE"]).await, Resp::Integer(0));

    // Second mid-stream cut deeper into the $CACHYON-STREAM payload while Primary writes concurrently.
    let cuts_before = proxy_r1.cuts_triggered();
    proxy_r1.set_policy(LinkPolicy {
        c2s: LinkRule::Pass,
        s2c: LinkRule::CutAfterBytes(6144),
    });
    for i in 0..10 {
        assert_eq!(
            pc.cmd(&["SET", &format!("during_cut:{i}"), &format!("val:{i}")])
                .await,
            Resp::ok()
        );
    }
    wait_until(
        Duration::from_secs(5),
        "second mid-snapshot CutAfterBytes(6144) triggers",
        || async { proxy_r1.cuts_triggered() > cuts_before },
    )
    .await;
    assert_eq!(rc1.cmd(&["DBSIZE"]).await, Resp::Integer(0));

    // Heal R1 proxy and attach R2; wait for both replicas online.
    proxy_r1.set_both(LinkRule::Pass);
    assert_eq!(
        rc2.cmd(&["REPLICAOF", "127.0.0.1", &proxy_r2.addr().port().to_string()])
            .await,
        Resp::ok()
    );
    wait_until(Duration::from_secs(6), "both R1 and R2 come online", || async {
        online_replicas(&primary.engine) == 2
    })
    .await;
    assert_eq!(pc.cmd(&["WAIT", "2", "5000"]).await, Resp::Integer(2));

    // ------------------------------------------------------------------
    // Phase B: Silent Blackhole on R1 -> Timeout -> Partial Resync (+CONTINUE)
    // ------------------------------------------------------------------
    let full_before_bh = primary.engine.replication().full_sync_count();
    let partial_before_bh = primary.engine.replication().partial_sync_count();

    proxy_r1.set_both(LinkRule::Blackhole);

    // Write updates while R1 is blackholed (well inside default 1 MiB backlog).
    for i in 0..25 {
        assert_eq!(
            pc.cmd(&["SET", &format!("bh_missed:{i}"), &format!("bh_val:{i}"), "PX", "80000"])
                .await,
            Resp::ok()
        );
    }
    assert_eq!(pc.cmd(&["DEL", "snap:str:1"]).await, Resp::Integer(1));
    assert_eq!(pc.cmd(&["HSET", "snap:hash", "d", "4"]).await, Resp::Integer(1));

    // R2 stays healthy and acknowledges immediately while R1 is stalled.
    assert_eq!(pc.cmd(&["WAIT", "1", "2000"]).await, Resp::Integer(1));

    // Wait for R1's link to trip repl-timeout (2s) while blackholed.
    wait_until(Duration::from_secs(6), "R1 trips repl-timeout under Blackhole", || async {
        online_replicas(&primary.engine) == 1
    })
    .await;

    // Heal R1 -> MUST recover via partial resync (+CONTINUE) with zero extra full resync!
    proxy_r1.set_both(LinkRule::Pass);
    wait_until(Duration::from_secs(6), "R1 reconnects via +CONTINUE", || async {
        primary.engine.replication().partial_sync_count() > partial_before_bh
            && online_replicas(&primary.engine) == 2
    })
    .await;
    assert_eq!(
        primary.engine.replication().full_sync_count(),
        full_before_bh,
        "R1 should have used +CONTINUE partial resync, not FULLRESYNC"
    );
    assert_eq!(pc.cmd(&["WAIT", "2", "5000"]).await, Resp::Integer(2));

    // ------------------------------------------------------------------
    // Phase C: Backlog Overflow Forced Full Resync ($CACHYON-STREAM) on R2
    // ------------------------------------------------------------------
    let full_before_ovf = primary.engine.replication().full_sync_count();
    assert_eq!(
        pc.cmd(&["CONFIG", "SET", "repl-backlog-size", "1024"]).await,
        Resp::ok()
    );
    proxy_r2.set_both(LinkRule::Drop);
    wait_until(Duration::from_secs(4), "R2 disconnects on Drop", || async {
        online_replicas(&primary.engine) == 1
    })
    .await;

    // Write > 10 KiB burst to evict R2's offset from the 1 KiB backlog.
    for i in 0..16 {
        let big = format!("ovf-{i}-{}", "Q".repeat(768));
        assert_eq!(pc.cmd(&["SET", &format!("ovf:{i}"), &big]).await, Resp::ok());
    }
    assert_eq!(pc.cmd(&["SELECT", "2"]).await, Resp::ok());
    assert_eq!(pc.cmd(&["SET", "db2:post_ovf", "ok2", "PX", "80000"]).await, Resp::ok());
    assert_eq!(pc.cmd(&["SELECT", "0"]).await, Resp::ok());

    // Heal R2 with small jitter delay and verify forced FULLRESYNC completes cleanly.
    proxy_r2.set_policy(LinkPolicy {
        c2s: LinkRule::Pass,
        s2c: LinkRule::Delay(Duration::from_millis(2)),
    });
    wait_until(Duration::from_secs(8), "R2 completes forced FULLRESYNC", || async {
        primary.engine.replication().full_sync_count() > full_before_ovf
            && online_replicas(&primary.engine) == 2
    })
    .await;
    proxy_r2.set_both(LinkRule::Pass);
    assert_eq!(pc.cmd(&["WAIT", "2", "5000"]).await, Resp::Integer(2));

    // ------------------------------------------------------------------
    // Assert Exact Key / Value / Type / TTL Digest Convergence Across DB 0 & DB 2!
    // ------------------------------------------------------------------
    for db in [0u32, 2u32] {
        let snap_p = capture_db_snapshot(&mut pc, db).await;
        let snap_r1 = capture_db_snapshot(&mut rc1, db).await;
        let snap_r2 = capture_db_snapshot(&mut rc2, db).await;
        assert!(!snap_p.is_empty(), "DB {db} unexpectedly empty");
        assert_snapshots_converged(&format!("R1 db{db}"), &snap_p, &snap_r1);
        assert_snapshots_converged(&format!("R2 db{db}"), &snap_p, &snap_r2);
    }

    proxy_r1.shutdown().await;
    proxy_r2.shutdown().await;
    r1.shutdown().await;
    r2.shutdown().await;
    primary.shutdown().await;
}

// ============================================================================
// Scenario 4: Real Child-Process SIGKILL Crash-Loop + allkeys-lru + Compaction
// ============================================================================

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn scenario_4_sigkill_crash_loop_lru_eviction_compaction_recovery() {
    // ------------------------------------------------------------------
    // Part A: `--appendfsync always` + concurrent writers + BGREWRITEAOF + 3x SIGKILL
    // Assert ZERO corruption and 100% survival of ALL acknowledged writes!
    // ------------------------------------------------------------------
    {
        let dir = TempDir::new("s4-always");
        let acked: Arc<Mutex<BTreeMap<String, String>>> = Arc::new(Mutex::new(BTreeMap::new()));
        let base_args: Vec<OsString> = vec![
            "--dir".into(),
            dir.path().as_os_str().to_os_string(),
            "--appendonly".into(),
            "yes".into(),
            "--appendfsync".into(),
            "always".into(),
            "--snapshot-threshold".into(),
            "32kb".into(),
        ];

        for round in 0..3u32 {
            let server = ChildServer::start(&base_args);
            let addr = server.addr();

            // Verify every single acknowledged write from all prior rounds survived!
            {
                let mut c = AsyncClient::connect(addr).await;
                let expected = acked.lock().clone();
                for (k, v) in &expected {
                    assert_eq!(
                        c.cmd(&["GET", k]).await,
                        Resp::bulk(v.clone()),
                        "Part A round {round}: lost acknowledged write for {k}"
                    );
                }
            }

            let round_acked = Arc::new(AtomicUsize::new(0));
            let stop_writers = Arc::new(AtomicBool::new(false));
            let mut handles = Vec::new();

            // 4 concurrent writers recording keys ONLY AFTER receiving `+OK`.
            for w in 0..4u32 {
                let acked = Arc::clone(&acked);
                let round_acked = Arc::clone(&round_acked);
                let stop_writers = Arc::clone(&stop_writers);
                handles.push(tokio::spawn(async move {
                    let Ok(mut c) = AsyncClient::try_connect(addr).await else {
                        return;
                    };
                    let mut seq = 0u32;
                    while !stop_writers.load(Ordering::Relaxed) {
                        let k = format!("always:r{round}:w{w}:{seq}");
                        let v = format!("val-r{round}-w{w}-{seq}-{}", "P".repeat(96));
                        match c.try_cmd(&["SET", &k, &v]).await {
                            Ok(reply) if reply == Resp::ok() => {
                                acked.lock().insert(k, v);
                                round_acked.fetch_add(1, Ordering::Relaxed);
                                seq += 1;
                            }
                            _ => break,
                        }
                    }
                }));
            }

            // Concurrent BGREWRITEAOF compaction driver.
            let stop_bg = Arc::clone(&stop_writers);
            handles.push(tokio::spawn(async move {
                let Ok(mut c) = AsyncClient::try_connect(addr).await else {
                    return;
                };
                while !stop_bg.load(Ordering::Relaxed) {
                    if c.try_cmd(&["BGREWRITEAOF"]).await.is_err() {
                        break;
                    }
                    tokio::time::sleep(Duration::from_millis(35)).await;
                }
            }));

            // Wait until meaningful writes landed in this round, then SIGKILL mid-flight!
            wait_until(
                Duration::from_secs(6),
                "writers acknowledge >= 40 writes before SIGKILL",
                || async { round_acked.load(Ordering::Relaxed) >= 40 },
            )
            .await;

            // SIGKILL while writers & BGREWRITEAOF are actively racing!
            server.sigkill();
            stop_writers.store(true, Ordering::Relaxed);
            for h in handles {
                let _ = h.await;
            }
        }

        // Final restart after 3 SIGKILL rounds: verify 100% survival of ALL acknowledged writes.
        let final_server = ChildServer::start(&base_args);
        let mut c = AsyncClient::connect(final_server.addr()).await;
        let expected = acked.lock().clone();
        assert!(
            expected.len() >= 120,
            "expected >= 120 acknowledged writes across 3 rounds, got {}",
            expected.len()
        );
        for (k, v) in &expected {
            assert_eq!(
                c.cmd(&["GET", k]).await,
                Resp::bulk(v.clone()),
                "Part A final recovery: lost acknowledged write {k}"
            );
        }
        // Check logs show zero corruption errors.
        let log_text = final_server.logs_snapshot().join("\n");
        assert!(
            !log_text.to_lowercase().contains("corrupt"),
            "unexpected corruption log:\n{log_text}"
        );
        final_server.stop_gracefully();
    }

    // ------------------------------------------------------------------
    // Part B: `--appendfsync always` + `--maxmemory 1mb` + `allkeys-lru` +
    //         pinned `BLESS NO-EVICT` keys + `BGREWRITEAOF` + 2x SIGKILL
    // ------------------------------------------------------------------
    {
        let dir = TempDir::new("s4-always-lru");
        let blessed: Arc<Mutex<BTreeMap<String, String>>> = Arc::new(Mutex::new(BTreeMap::new()));
        let base_args: Vec<OsString> = vec![
            "--dir".into(),
            dir.path().as_os_str().to_os_string(),
            "--appendonly".into(),
            "yes".into(),
            "--appendfsync".into(),
            "always".into(),
            "--snapshot-threshold".into(),
            "64kb".into(),
            "--maxmemory".into(),
            "1mb".into(),
            "--maxmemory-policy".into(),
            "allkeys-lru".into(),
        ];

        for round in 0..2u32 {
            let server = ChildServer::start(&base_args);
            let addr = server.addr();
            let mut admin = AsyncClient::connect(addr).await;

            // Verify all previously blessed (NO-EVICT) acknowledged keys survived!
            let blessed_snap = blessed.lock().clone();
            for (k, v) in &blessed_snap {
                assert_eq!(
                    admin.cmd(&["GET", k]).await,
                    Resp::bulk(v.clone()),
                    "Part B round {round}: lost blessed key {k}"
                );
            }

            // Write and bless 10 canary keys under `--appendfsync always`.
            for i in 0..10 {
                let k = format!("bless:r{round}:{i}");
                let v = format!("pinned-val-r{round}-{i}");
                assert_eq!(admin.cmd(&["SET", &k, &v]).await, Resp::ok());
                assert_eq!(admin.cmd(&["BLESS", "SET", &k, "NO-EVICT"]).await, Resp::Integer(1));
                blessed.lock().insert(k, v);
            }

            // Drive heavy allkeys-lru eviction churn + concurrent BGREWRITEAOF until
            // evicted_keys > 0, then SIGKILL mid-flight!
            let stop_churn = Arc::new(AtomicBool::new(false));
            let mut handles = Vec::new();
            for w in 0..3u32 {
                let stop = Arc::clone(&stop_churn);
                handles.push(tokio::spawn(async move {
                    let Ok(mut c) = AsyncClient::try_connect(addr).await else {
                        return;
                    };
                    let val = "E".repeat(8192);
                    let mut seq = 0u32;
                    while !stop.load(Ordering::Relaxed) {
                        let k = format!("churn:r{round}:w{w}:{seq}");
                        if c.try_cmd(&["SET", &k, &val]).await.is_err() {
                            break;
                        }
                        if seq.is_multiple_of(25) {
                            let _ = c.try_cmd(&["BGREWRITEAOF"]).await;
                        }
                        seq += 1;
                    }
                }));
            }

            wait_evicted_at_least(&mut admin, 20, Duration::from_secs(6)).await;

            server.sigkill();
            stop_churn.store(true, Ordering::Relaxed);
            for h in handles {
                let _ = h.await;
            }
        }

        // Restart and verify zero corruption + 100% survival of blessed keys + intact values.
        let recovered = ChildServer::start(&base_args);
        let mut c = AsyncClient::connect(recovered.addr()).await;
        let blessed_snap = blessed.lock().clone();
        for (k, v) in &blessed_snap {
            assert_eq!(c.cmd(&["GET", k]).await, Resp::bulk(v.clone()));
        }
        let Resp::Array(all_keys) = c.cmd(&["KEYS", "churn:*"]).await else {
            panic!("expected KEYS array");
        };
        for kr in all_keys.iter().take(50) {
            let k = as_str(kr);
            let v = as_str(&c.cmd(&["GET", &k]).await);
            assert_eq!(v.len(), 8192, "torn/corrupted churn value on {k}");
            assert!(v.bytes().all(|b| b == b'E'), "corrupted bytes on {k}");
        }
        recovered.stop_gracefully();
    }

    // ------------------------------------------------------------------
    // Part C: `--appendfsync everysec` + `allkeys-lru` + `BGREWRITEAOF` + 2x SIGKILL
    // Assert clean recovery (zero corruption), WAITAOF-synced keys survive, and
    // server stays healthy for post-recovery writes.
    // ------------------------------------------------------------------
    {
        let dir = TempDir::new("s4-everysec-lru");
        let synced_canaries: Arc<Mutex<BTreeMap<String, String>>> =
            Arc::new(Mutex::new(BTreeMap::new()));
        let base_args: Vec<OsString> = vec![
            "--dir".into(),
            dir.path().as_os_str().to_os_string(),
            "--appendonly".into(),
            "yes".into(),
            "--appendfsync".into(),
            "everysec".into(),
            "--snapshot-threshold".into(),
            "64kb".into(),
            "--maxmemory".into(),
            "1mb".into(),
            "--maxmemory-policy".into(),
            "allkeys-lru".into(),
        ];

        for round in 0..2u32 {
            let server = ChildServer::start(&base_args);
            let addr = server.addr();
            let mut admin = AsyncClient::connect(addr).await;

            let canaries_snap = synced_canaries.lock().clone();
            for (k, v) in &canaries_snap {
                assert_eq!(admin.cmd(&["GET", k]).await, Resp::bulk(v.clone()));
            }

            // Write and fsync via WAITAOF a blessed canary key in this round.
            let ck = format!("everysec:canary:{round}");
            let cv = format!("fsynced-{round}");
            assert_eq!(admin.cmd(&["SET", &ck, &cv]).await, Resp::ok());
            assert_eq!(admin.cmd(&["BLESS", "SET", &ck, "NO-EVICT"]).await, Resp::Integer(1));
            assert_eq!(
                admin.cmd(&["WAITAOF", "1", "0", "5000"]).await,
                Resp::Array(vec![Resp::Integer(1), Resp::Integer(0)])
            );
            synced_canaries.lock().insert(ck, cv);

            // Concurrent churn + BGREWRITEAOF -> SIGKILL mid-flight.
            let stop = Arc::new(AtomicBool::new(false));
            let stop_w = Arc::clone(&stop);
            let writer = tokio::spawn(async move {
                let Ok(mut c) = AsyncClient::try_connect(addr).await else {
                    return;
                };
                let val = "M".repeat(8192);
                let mut seq = 0u32;
                while !stop_w.load(Ordering::Relaxed) {
                    let k = format!("es:r{round}:{seq}");
                    if c.try_cmd(&["SET", &k, &val]).await.is_err() {
                        break;
                    }
                    if seq.is_multiple_of(20) {
                        let _ = c.try_cmd(&["BGREWRITEAOF"]).await;
                    }
                    seq += 1;
                }
            });

            wait_evicted_at_least(&mut admin, 20, Duration::from_secs(6)).await;

            server.sigkill();
            stop.store(true, Ordering::Relaxed);
            let _ = writer.await;
        }

        let recovered = ChildServer::start(&base_args);
        let mut c = AsyncClient::connect(recovered.addr()).await;
        let canaries_snap = synced_canaries.lock().clone();
        for (k, v) in &canaries_snap {
            assert_eq!(c.cmd(&["GET", k]).await, Resp::bulk(v.clone()));
        }
        assert_eq!(c.cmd(&["SET", "post_recovery_probe", "alive"]).await, Resp::ok());
        assert_eq!(c.cmd(&["GET", "post_recovery_probe"]).await, Resp::bulk("alive"));
        recovered.stop_gracefully();
    }
}

// ============================================================================
// 5. Eviction + Replication + Churn RSS Flatness Soak Engine
// ============================================================================

struct SoakSample {
    elapsed_secs: f64,
    primary_rss_bytes: u64,
    replica_rss_bytes: u64,
    primary_used_mem: u64,
    evicted_keys: u64,
    total_commands: u64,
}

fn median_u64(vals: &[u64]) -> u64 {
    assert!(!vals.is_empty());
    let mut s = vals.to_vec();
    s.sort_unstable();
    s[s.len() / 2]
}

fn linear_slope_bytes_per_sec(samples: &[SoakSample]) -> f64 {
    if samples.len() < 2 {
        return 0.0;
    }
    let n = samples.len() as f64;
    let mean_x = samples.iter().map(|s| s.elapsed_secs).sum::<f64>() / n;
    let mean_y = samples.iter().map(|s| s.primary_rss_bytes as f64).sum::<f64>() / n;
    let mut num = 0.0;
    let mut den = 0.0;
    for s in samples {
        let dx = s.elapsed_secs - mean_x;
        let dy = s.primary_rss_bytes as f64 - mean_y;
        num += dx * dy;
        den += dx * dx;
    }
    if den == 0.0 {
        0.0
    } else {
        num / den
    }
}

async fn run_eviction_repl_rss_soak(total_duration: Duration) {
    let maxmemory_bytes: u64 = 24 * 1024 * 1024;
    let primary_args: Vec<OsString> = vec![
        "--maxmemory".into(),
        "24mb".into(),
        "--maxmemory-policy".into(),
        "allkeys-lru".into(),
        "--repl-backlog-size".into(),
        "16mb".into(),
    ];
    let primary = ChildServer::start(&primary_args);
    let primary_addr = primary.addr();
    let primary_pid = primary.pid();

    let replica_args: Vec<OsString> = vec![
        "--replicaof".into(),
        "127.0.0.1".into(),
        primary_addr.port().to_string().into(),
        "--maxmemory".into(),
        "24mb".into(),
        "--maxmemory-policy".into(),
        "allkeys-lru".into(),
    ];
    let replica = ChildServer::start(&replica_args);
    let replica_addr = replica.addr();
    let replica_pid = replica.pid();

    let mut admin_p = AsyncClient::connect(primary_addr).await;
    let mut admin_r = AsyncClient::connect(replica_addr).await;

    // Wait for replica link to come online.
    wait_replica_link_up(&mut admin_r, Duration::from_secs(10)).await;

    // Preload Lua script for EVALSHA workload.
    let lua_script = "local c = redis.call('INCR', KEYS[1]); redis.call('SET', KEYS[2], ARGV[1], 'PX', 30000); return c";
    let sha = as_str(&admin_p.cmd(&["SCRIPT", "LOAD", lua_script]).await);
    assert_eq!(sha.len(), 40);

    let stop = Arc::new(AtomicBool::new(false));
    let evalsha_ops = Arc::new(AtomicU64::new(0));
    let blpop_ops = Arc::new(AtomicU64::new(0));
    let reconnect_ops = Arc::new(AtomicU64::new(0));
    let mut workers = Vec::new();

    // 1. LRU eviction churn writers (3 concurrent tasks writing 8 KiB payloads across wide keyspace).
    for w in 0..3u32 {
        let stop = Arc::clone(&stop);
        workers.push(tokio::spawn(async move {
            let mut c = AsyncClient::connect(primary_addr).await;
            let payload_8k = format!("w{w}-{}", "S".repeat(8192));
            let payload_4k = format!("t{w}-{}", "T".repeat(4096));
            let mut seq = 0u64;
            while !stop.load(Ordering::Relaxed) {
                let k = format!("soak:lru:{w}:{}", seq % 15_000);
                let _ = if seq.is_multiple_of(5) {
                    c.try_cmd(&["SET", &k, &payload_4k, "PX", "15000"]).await
                } else {
                    c.try_cmd(&["SET", &k, &payload_8k]).await
                };
                if seq.is_multiple_of(16) {
                    let hk = format!("soak:h:{w}:{}", seq % 500);
                    let _ = c
                        .try_cmd(&["HSET", &hk, "f1", &payload_4k[..256], "f2", "v2"])
                        .await;
                }
                seq += 1;
            }
        }));
    }

    // 2. EVALSHA worker.
    {
        let stop = Arc::clone(&stop);
        let counter = Arc::clone(&evalsha_ops);
        let sha = sha.clone();
        workers.push(tokio::spawn(async move {
            let mut c = AsyncClient::connect(primary_addr).await;
            let mut seq = 0u64;
            while !stop.load(Ordering::Relaxed) {
                let k1 = format!("soak:lua:cnt:{}", seq % 256);
                let k2 = format!("soak:lua:val:{}", seq % 1024);
                let arg = format!("lua-payload-{seq}");
                if c.try_cmd(&["EVALSHA", &sha, "2", &k1, &k2, &arg])
                    .await
                    .is_ok()
                {
                    counter.fetch_add(1, Ordering::Relaxed);
                }
                seq += 1;
            }
        }));
    }

    // 3. BLPOP consumer + RPUSH producer pair.
    {
        let stop_c = Arc::clone(&stop);
        let counter = Arc::clone(&blpop_ops);
        workers.push(tokio::spawn(async move {
            let mut c = AsyncClient::connect(primary_addr).await;
            while !stop_c.load(Ordering::Relaxed) {
                if let Ok(Resp::Array(arr)) =
                    c.try_cmd(&["BLPOP", "soak:q:0", "soak:q:1", "1"]).await
                {
                    if arr.len() == 2 {
                        counter.fetch_add(1, Ordering::Relaxed);
                    }
                }
            }
        }));
        let stop_p = Arc::clone(&stop);
        workers.push(tokio::spawn(async move {
            let mut c = AsyncClient::connect(primary_addr).await;
            let mut seq = 0u64;
            while !stop_p.load(Ordering::Relaxed) {
                let q = if seq.is_multiple_of(2) { "soak:q:0" } else { "soak:q:1" };
                let _ = c.try_cmd(&["RPUSH", q, &format!("job-{seq}")]).await;
                seq += 1;
                tokio::time::sleep(Duration::from_millis(2)).await;
            }
        }));
    }

    // 4. Reconnect churn worker (repeated connect + PING + GET + SET + close).
    {
        let stop = Arc::clone(&stop);
        let counter = Arc::clone(&reconnect_ops);
        workers.push(tokio::spawn(async move {
            let mut seq = 0u64;
            while !stop.load(Ordering::Relaxed) {
                if let Ok(mut c) = AsyncClient::try_connect(primary_addr).await {
                    let _ = c.try_cmd(&["CLIENT", "SETNAME", "soak-churn"]).await;
                    let _ = c.try_cmd(&["PING"]).await;
                    let k = format!("soak:conn:{}", seq % 64);
                    let _ = c.try_cmd(&["SET", &k, "ok", "PX", "5000"]).await;
                    let _ = c.try_cmd(&["GET", &k]).await;
                    counter.fetch_add(1, Ordering::Relaxed);
                }
                seq += 1;
                tokio::time::sleep(Duration::from_millis(5)).await;
            }
        }));
    }

    // Warmup phase: wait until maxmemory 24mb is saturated and evictions are actively firing
    // (at least `min(total_duration / 4, 10s)` so mimalloc slabs reach steady state).
    let soak_start = Instant::now();
    let min_warmup = (total_duration / 4).clamp(Duration::from_secs(2), Duration::from_secs(10));
    let warmup_deadline = soak_start + (total_duration / 2).max(Duration::from_secs(4));
    while Instant::now() < warmup_deadline {
        let stats_info = as_str(&admin_p.cmd(&["INFO", "stats"]).await);
        let evicted = info_u64(&stats_info, "evicted_keys");
        if soak_start.elapsed() >= min_warmup && evicted >= 200 {
            break;
        }
        tokio::time::sleep(Duration::from_millis(200)).await;
    }

    // Steady-state RSS & INFO MEMORY sampling loop.
    let sample_interval = if total_duration >= Duration::from_secs(20) {
        Duration::from_secs(1)
    } else {
        Duration::from_millis(400)
    };
    let end_time = soak_start + total_duration;
    let mut samples: Vec<SoakSample> = Vec::new();

    while Instant::now() < end_time || samples.len() < 4 {
        let mem_info = as_str(&admin_p.cmd(&["INFO", "memory"]).await);
        let stats_info = as_str(&admin_p.cmd(&["INFO", "stats"]).await);
        let rep_info = as_str(&admin_r.cmd(&["INFO", "replication"]).await);
        assert_eq!(
            info_field(&rep_info, "master_link_status").as_deref(),
            Some("up"),
            "replica link dropped during soak:\n{rep_info}"
        );

        let primary_used_mem = info_u64(&mem_info, "used_memory");
        let evicted_keys = info_u64(&stats_info, "evicted_keys");
        let total_commands = info_u64(&stats_info, "total_commands_processed");
        let primary_rss_bytes = sample_process_rss_bytes(primary_pid)
            .or_else(|| info_field(&mem_info, "used_memory_rss").and_then(|s| s.parse().ok()))
            .expect("unable to sample primary RSS");
        let replica_rss_bytes = sample_process_rss_bytes(replica_pid).unwrap_or(0);

        samples.push(SoakSample {
            elapsed_secs: soak_start.elapsed().as_secs_f64(),
            primary_rss_bytes,
            replica_rss_bytes,
            primary_used_mem,
            evicted_keys,
            total_commands,
        });

        if Instant::now() >= end_time && samples.len() >= 4 {
            break;
        }
        tokio::time::sleep(sample_interval).await;
    }

    // Stop workers cleanly.
    stop.store(true, Ordering::Relaxed);
    for w in workers {
        let _ = tokio::time::timeout(Duration::from_secs(5), w).await;
    }

    // Final replica catchup sanity check.
    assert_eq!(admin_p.cmd(&["SET", "soak:final_probe", "done"]).await, Resp::ok());
    assert_eq!(admin_p.cmd(&["WAIT", "1", "5000"]).await, Resp::Integer(1));
    assert_eq!(admin_r.cmd(&["GET", "soak:final_probe"]).await, Resp::bulk("done"));

    // Summarize telemetry.
    let first = samples.first().unwrap();
    let mid = &samples[samples.len() / 2];
    let last = samples.last().unwrap();
    let max_primary_rss = samples.iter().map(|s| s.primary_rss_bytes).max().unwrap();
    let max_replica_rss = samples.iter().map(|s| s.replica_rss_bytes).max().unwrap();
    let max_used_mem = samples.iter().map(|s| s.primary_used_mem).max().unwrap();

    let quarter = (samples.len() / 4).max(1);
    let early_rss: Vec<u64> = samples[..quarter].iter().map(|s| s.primary_rss_bytes).collect();
    let late_rss: Vec<u64> = samples[samples.len() - quarter..]
        .iter()
        .map(|s| s.primary_rss_bytes)
        .collect();
    let early_med = median_u64(&early_rss);
    let late_med = median_u64(&late_rss);
    let slope_bps = linear_slope_bytes_per_sec(&samples);

    let mib = |b: u64| b as f64 / (1024.0 * 1024.0);
    println!(
        "[soak {:.1}s] ops={} evictions={} evalsha={} blpop={} reconnects={} | \
         primary_rss start={:.2}MiB mid={:.2}MiB end={:.2}MiB max={:.2}MiB (early_med={:.2}MiB late_med={:.2}MiB slope={:.1}KiB/s) | \
         used_mem_max={:.2}MiB | replica_rss_max={:.2}MiB",
        last.elapsed_secs,
        last.total_commands,
        last.evicted_keys,
        evalsha_ops.load(Ordering::Relaxed),
        blpop_ops.load(Ordering::Relaxed),
        reconnect_ops.load(Ordering::Relaxed),
        mib(first.primary_rss_bytes),
        mib(mid.primary_rss_bytes),
        mib(last.primary_rss_bytes),
        mib(max_primary_rss),
        mib(early_med),
        mib(late_med),
        slope_bps / 1024.0,
        mib(max_used_mem),
        mib(max_replica_rss),
    );

    // Workload activity assertions.
    assert!(last.evicted_keys >= 200, "expected heavy LRU eviction, got {}", last.evicted_keys);
    assert!(evalsha_ops.load(Ordering::Relaxed) > 0, "expected EVALSHA ops > 0");
    assert!(blpop_ops.load(Ordering::Relaxed) > 0, "expected BLPOP ops > 0");
    assert!(reconnect_ops.load(Ordering::Relaxed) > 0, "expected reconnect churn > 0");

    // Memory & RSS boundedness assertions.
    assert!(
        max_used_mem <= maxmemory_bytes + 4 * 1024 * 1024,
        "used_memory exceeded maxmemory budget: {:.2}MiB vs 24MiB",
        mib(max_used_mem)
    );
    let rss_ceiling = 128 * 1024 * 1024;
    assert!(
        max_primary_rss <= rss_ceiling,
        "primary RSS exceeded bounded ceiling: {:.2}MiB > 128MiB",
        mib(max_primary_rss)
    );
    assert!(
        max_replica_rss <= rss_ceiling,
        "replica RSS exceeded bounded ceiling: {:.2}MiB > 128MiB",
        mib(max_replica_rss)
    );

    // RSS flatness assertion (post-warmup steady-state growth must be bounded).
    let allowed_growth = (24 * 1024 * 1024).max((early_med as f64 * 0.40) as u64);
    assert!(
        late_med <= early_med.saturating_add(allowed_growth),
        "primary RSS grew excessively after warmup: early_med={:.2}MiB late_med={:.2}MiB",
        mib(early_med),
        mib(late_med)
    );
    if total_duration >= Duration::from_secs(20) {
        assert!(
            slope_bps < 512.0 * 1024.0,
            "unbounded RSS growth slope detected: {:.1} KiB/s",
            slope_bps / 1024.0
        );
    }

    replica.stop_gracefully();
    primary.stop_gracefully();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn ci_soak_eviction_repl_rss_flatness() {
    run_eviction_repl_rss_soak(Duration::from_secs(6)).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore]
async fn soak_eviction_repl_rss_flatness() {
    let secs: u64 = std::env::var("CACHYON_SOAK_SECS")
        .ok()
        .and_then(|v| v.parse().ok())
        .unwrap_or(60);
    run_eviction_repl_rss_soak(Duration::from_secs(secs)).await;
}
