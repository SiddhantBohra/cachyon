//! Cachyon Warden — Redis Sentinel-compatible High Availability (HA) coordinator.
//!
//! Runs as a standalone RESP2/RESP3 server (`cachyon --warden [warden.conf]`,
//! with `--sentinel` accepted as a Redis-compatible alias) implementing:
//! - `warden.conf` / `sentinel.conf` parsing (`warden ...` and `sentinel ...`
//!   directives) and crash-safe atomic rewriting
//! - Full `WARDEN` / `SENTINEL` RESP command protocol compatible with
//!   unmodified `redis-py`, `ioredis`, `go-redis`, and `redis-cli` clients
//! - Autonomous `PING` + `INFO` health & topology monitoring for primaries and
//!   discovered replicas
//! - `__sentinel__:hello` Pub/Sub peer discovery and cross-Warden failover
//!   gossip
//! - Quorum-based SDOWN -> ODOWN detection, Raft-style one-vote-per-epoch leader
//!   election (`SENTINEL IS-MASTER-DOWN-BY-ADDR`), replica selection, automated
//!   promotion (`REPLICAOF NO ONE`), sibling reconfiguration (`parallel-syncs`),
//!   live Pub/Sub event broadcasting (`+sdown`, `+odown`, `+switch-master`, ...),
//!   and automatic split-brain demotion when an old primary returns.

use crate::commands::keyspace::{glob_match, REDIS_VERSION};
use crate::config_file::tokenize_line;
use crate::pubsub::{Event, Hub, Kind as PubSubKind, Mailbox};
use crate::replication::{encode_resp_command, random_replid};
use crate::resp::{self, CommandParser, ParseError, Resp};
use anyhow::{bail, Context, Result};
use bytes::{Buf, Bytes, BytesMut};
use parking_lot::Mutex;
use std::collections::{BTreeMap, BTreeSet, HashMap, HashSet};
use std::fmt::Write as _;
use std::future::Future;
use std::io::{self, Write as _};
use std::net::SocketAddr;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU16, AtomicU64, AtomicUsize, Ordering};
use std::sync::Arc;
use std::time::{Duration, Instant};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream};
use tokio::sync::{watch, Notify};

/// Default TCP port for Warden / Sentinel mode (matches Redis Sentinel).
pub const DEFAULT_WARDEN_PORT: u16 = 26379;
/// Alias for [`DEFAULT_WARDEN_PORT`].
pub const DEFAULT_SENTINEL_PORT: u16 = DEFAULT_WARDEN_PORT;
/// Primary Cachyon Warden configuration type.
pub type WardenConfig = SentinelConfig;
pub use parse_sentinel_conf as parse_warden_conf;
pub use parse_sentinel_conf_str as parse_warden_conf_str;
pub use serve_sentinel as serve_warden;
pub use write_sentinel_conf as write_warden_conf;
/// Default `down-after-milliseconds` for a monitored master.
pub const DEFAULT_DOWN_AFTER_MS: u64 = 30_000;
/// Default `failover-timeout` in milliseconds.
pub const DEFAULT_FAILOVER_TIMEOUT_MS: u64 = 180_000;
/// Default `parallel-syncs` count during replica reconfiguration.
pub const DEFAULT_PARALLEL_SYNCS: u32 = 1;

/// Compute the Warden quorum lease duration in milliseconds for a given
/// `down-after-milliseconds` threshold.
///
/// Always strictly less than `down_after_ms` (80% of `down_after_ms`, clamped
/// to `[50, down_after_ms - 1]`) so an isolated primary self-fences before a
/// Warden quorum can declare SDOWN/ODOWN and promote a replica.
pub fn compute_warden_lease_ms(down_after_ms: u64) -> u64 {
    if down_after_ms <= 50 {
        return 50;
    }
    ((down_after_ms.saturating_mul(4)) / 5)
        .min(down_after_ms - 1)
        .max(50)
}

fn parse_bool_yes_no(val: &str) -> Option<bool> {
    match val.to_ascii_lowercase().as_str() {
        "yes" | "true" | "1" => Some(true),
        "no" | "false" | "0" => Some(false),
        _ => None,
    }
}

const HELLO_CHANNEL: &str = "__sentinel__:hello";
const SHUTDOWN_GRACE: Duration = Duration::from_secs(2);

static TMP_SEQ: AtomicU64 = AtomicU64::new(0);

// ---------------------------------------------------------------------------
// Configuration & Atomic Rewriting
// ---------------------------------------------------------------------------

/// Configuration for a single monitored primary in `sentinel.conf`.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct MonitoredMasterConfig {
    pub name: String,
    pub ip: String,
    pub port: u16,
    pub quorum: u32,
    pub down_after_ms: u64,
    pub failover_timeout_ms: u64,
    pub parallel_syncs: u32,
    pub quorum_lease: bool,
    pub auth_pass: Option<String>,
    pub auth_user: Option<String>,
    pub config_epoch: u64,
    pub leader_epoch: u64,
    pub known_replicas: Vec<(String, u16)>,
    pub known_sentinels: Vec<(String, u16, String)>,
}

impl MonitoredMasterConfig {
    pub fn new(name: impl Into<String>, ip: impl Into<String>, port: u16, quorum: u32) -> Self {
        Self {
            name: name.into(),
            ip: ip.into(),
            port,
            quorum,
            down_after_ms: DEFAULT_DOWN_AFTER_MS,
            failover_timeout_ms: DEFAULT_FAILOVER_TIMEOUT_MS,
            parallel_syncs: DEFAULT_PARALLEL_SYNCS,
            quorum_lease: true,
            auth_pass: None,
            auth_user: None,
            config_epoch: 0,
            leader_epoch: 0,
            known_replicas: Vec::new(),
            known_sentinels: Vec::new(),
        }
    }
}

/// Complete configuration for a Sentinel instance.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct SentinelConfig {
    pub config_file: Option<PathBuf>,
    pub bind: String,
    pub port: u16,
    pub dir: Option<PathBuf>,
    pub requirepass: Option<String>,
    pub myid: String,
    pub announce_ip: Option<String>,
    pub announce_port: Option<u16>,
    pub current_epoch: u64,
    pub masters: Vec<MonitoredMasterConfig>,
}

impl Default for SentinelConfig {
    fn default() -> Self {
        Self {
            config_file: None,
            bind: "127.0.0.1".to_string(),
            port: DEFAULT_SENTINEL_PORT,
            dir: None,
            requirepass: None,
            myid: random_replid(),
            announce_ip: None,
            announce_port: None,
            current_epoch: 0,
            masters: Vec::new(),
        }
    }
}

/// Parse a `sentinel.conf` file from disk.
pub fn parse_sentinel_conf(path: &Path) -> Result<SentinelConfig> {
    let text = std::fs::read_to_string(path)
        .with_context(|| format!("cannot read sentinel config '{}'", path.display()))?;
    let mut cfg = parse_sentinel_conf_str(&path.display().to_string(), &text)?;
    let abs = if path.is_absolute() {
        path.to_path_buf()
    } else {
        std::env::current_dir()
            .context("cannot determine working directory")?
            .join(path)
    };
    cfg.config_file = Some(abs);
    Ok(cfg)
}

/// Parse `sentinel.conf` content directly from a string.
pub fn parse_sentinel_conf_str(source_name: &str, text: &str) -> Result<SentinelConfig> {
    let mut cfg = SentinelConfig {
        myid: String::new(),
        ..SentinelConfig::default()
    };
    let mut master_index: HashMap<String, usize> = HashMap::new();

    for (idx, raw_line) in text.lines().enumerate() {
        let line_no = idx + 1;
        let tokens = tokenize_line(raw_line)
            .map_err(|msg| anyhow::anyhow!("{source_name}:{line_no}: {msg}"))?;
        if tokens.is_empty() {
            continue;
        }
        let directive = tokens[0].to_ascii_lowercase();
        let args = &tokens[1..];
        match directive.as_str() {
            "port" => {
                require_arity(source_name, line_no, "port", args, 1)?;
                cfg.port = args[0].parse().map_err(|_| {
                    anyhow::anyhow!("{source_name}:{line_no}: invalid port '{}'", args[0])
                })?;
            }
            "bind" => {
                if args.is_empty() {
                    bail!("{source_name}:{line_no}: 'bind' requires at least 1 argument");
                }
                cfg.bind = args[0].clone();
            }
            "dir" => {
                require_arity(source_name, line_no, "dir", args, 1)?;
                cfg.dir = Some(PathBuf::from(&args[0]));
            }
            "requirepass" => {
                require_arity(source_name, line_no, "requirepass", args, 1)?;
                cfg.requirepass = if args[0].is_empty() {
                    None
                } else {
                    Some(args[0].clone())
                };
            }
            // Standard Redis directives tolerated in warden.conf / sentinel.conf.
            "protected-mode" | "daemonize" | "pidfile" | "logfile" | "loglevel" => {}
            "warden" | "sentinel" => {
                if args.is_empty() {
                    bail!("{source_name}:{line_no}: '{directive}' directive requires a subcommand");
                }
                let sub = args[0].to_ascii_lowercase();
                let sub_args = &args[1..];
                match sub.as_str() {
                    "myid" => {
                        require_arity(source_name, line_no, "sentinel myid", sub_args, 1)?;
                        if !is_valid_sentinel_id(&sub_args[0]) {
                            bail!(
                                "{source_name}:{line_no}: invalid sentinel myid '{}'",
                                sub_args[0]
                            );
                        }
                        cfg.myid = sub_args[0].to_ascii_lowercase();
                    }
                    "announce-ip" => {
                        require_arity(source_name, line_no, "sentinel announce-ip", sub_args, 1)?;
                        cfg.announce_ip = if sub_args[0].is_empty() {
                            None
                        } else {
                            Some(sub_args[0].clone())
                        };
                    }
                    "announce-port" => {
                        require_arity(source_name, line_no, "sentinel announce-port", sub_args, 1)?;
                        let p: u16 = sub_args[0].parse().map_err(|_| {
                            anyhow::anyhow!(
                                "{source_name}:{line_no}: invalid announce-port '{}'",
                                sub_args[0]
                            )
                        })?;
                        cfg.announce_port = (p != 0).then_some(p);
                    }
                    "current-epoch" => {
                        require_arity(source_name, line_no, "sentinel current-epoch", sub_args, 1)?;
                        cfg.current_epoch = sub_args[0].parse().map_err(|_| {
                            anyhow::anyhow!(
                                "{source_name}:{line_no}: invalid current-epoch '{}'",
                                sub_args[0]
                            )
                        })?;
                    }
                    "monitor" => {
                        require_arity(source_name, line_no, "sentinel monitor", sub_args, 4)?;
                        let name = sub_args[0].clone();
                        let ip = sub_args[1].clone();
                        let port: u16 = sub_args[2].parse().map_err(|_| {
                            anyhow::anyhow!(
                                "{source_name}:{line_no}: invalid master port '{}'",
                                sub_args[2]
                            )
                        })?;
                        let quorum: u32 = sub_args[3].parse().map_err(|_| {
                            anyhow::anyhow!(
                                "{source_name}:{line_no}: invalid quorum '{}'",
                                sub_args[3]
                            )
                        })?;
                        if port == 0 {
                            bail!("{source_name}:{line_no}: master port must be > 0");
                        }
                        if quorum == 0 {
                            bail!("{source_name}:{line_no}: quorum must be >= 1");
                        }
                        if master_index.contains_key(&name) {
                            bail!("{source_name}:{line_no}: duplicate monitored master '{name}'");
                        }
                        let pos = cfg.masters.len();
                        master_index.insert(name.clone(), pos);
                        cfg.masters
                            .push(MonitoredMasterConfig::new(name, ip, port, quorum));
                    }
                    "down-after-milliseconds" => {
                        require_arity(
                            source_name,
                            line_no,
                            "sentinel down-after-milliseconds",
                            sub_args,
                            2,
                        )?;
                        let m = find_master_mut(
                            &mut cfg.masters,
                            &master_index,
                            &sub_args[0],
                            source_name,
                            line_no,
                        )?;
                        let ms: u64 = sub_args[1].parse().map_err(|_| {
                            anyhow::anyhow!(
                                "{source_name}:{line_no}: invalid down-after-milliseconds '{}'",
                                sub_args[1]
                            )
                        })?;
                        if ms == 0 {
                            bail!("{source_name}:{line_no}: down-after-milliseconds must be > 0");
                        }
                        m.down_after_ms = ms;
                    }
                    "failover-timeout" => {
                        require_arity(
                            source_name,
                            line_no,
                            "sentinel failover-timeout",
                            sub_args,
                            2,
                        )?;
                        let m = find_master_mut(
                            &mut cfg.masters,
                            &master_index,
                            &sub_args[0],
                            source_name,
                            line_no,
                        )?;
                        let ms: u64 = sub_args[1].parse().map_err(|_| {
                            anyhow::anyhow!(
                                "{source_name}:{line_no}: invalid failover-timeout '{}'",
                                sub_args[1]
                            )
                        })?;
                        if ms == 0 {
                            bail!("{source_name}:{line_no}: failover-timeout must be > 0");
                        }
                        m.failover_timeout_ms = ms;
                    }
                    "parallel-syncs" => {
                        require_arity(
                            source_name,
                            line_no,
                            "sentinel parallel-syncs",
                            sub_args,
                            2,
                        )?;
                        let m = find_master_mut(
                            &mut cfg.masters,
                            &master_index,
                            &sub_args[0],
                            source_name,
                            line_no,
                        )?;
                        let count: u32 = sub_args[1].parse().map_err(|_| {
                            anyhow::anyhow!(
                                "{source_name}:{line_no}: invalid parallel-syncs '{}'",
                                sub_args[1]
                            )
                        })?;
                        if count == 0 {
                            bail!("{source_name}:{line_no}: parallel-syncs must be >= 1");
                        }
                        m.parallel_syncs = count;
                    }
                    "quorum-lease" => {
                        require_arity(
                            source_name,
                            line_no,
                            "warden quorum-lease",
                            sub_args,
                            2,
                        )?;
                        let m = find_master_mut(
                            &mut cfg.masters,
                            &master_index,
                            &sub_args[0],
                            source_name,
                            line_no,
                        )?;
                        let enabled = parse_bool_yes_no(&sub_args[1]).ok_or_else(|| {
                            anyhow::anyhow!(
                                "{source_name}:{line_no}: invalid quorum-lease '{}' (expected yes or no)",
                                sub_args[1]
                            )
                        })?;
                        m.quorum_lease = enabled;
                    }
                    "auth-pass" => {
                        require_arity(source_name, line_no, "sentinel auth-pass", sub_args, 2)?;
                        let m = find_master_mut(
                            &mut cfg.masters,
                            &master_index,
                            &sub_args[0],
                            source_name,
                            line_no,
                        )?;
                        m.auth_pass = if sub_args[1].is_empty() {
                            None
                        } else {
                            Some(sub_args[1].clone())
                        };
                    }
                    "auth-user" => {
                        require_arity(source_name, line_no, "sentinel auth-user", sub_args, 2)?;
                        let m = find_master_mut(
                            &mut cfg.masters,
                            &master_index,
                            &sub_args[0],
                            source_name,
                            line_no,
                        )?;
                        m.auth_user = if sub_args[1].is_empty() {
                            None
                        } else {
                            Some(sub_args[1].clone())
                        };
                    }
                    "config-epoch" => {
                        require_arity(source_name, line_no, "sentinel config-epoch", sub_args, 2)?;
                        let m = find_master_mut(
                            &mut cfg.masters,
                            &master_index,
                            &sub_args[0],
                            source_name,
                            line_no,
                        )?;
                        m.config_epoch = sub_args[1].parse().map_err(|_| {
                            anyhow::anyhow!(
                                "{source_name}:{line_no}: invalid config-epoch '{}'",
                                sub_args[1]
                            )
                        })?;
                    }
                    "leader-epoch" => {
                        require_arity(source_name, line_no, "sentinel leader-epoch", sub_args, 2)?;
                        let m = find_master_mut(
                            &mut cfg.masters,
                            &master_index,
                            &sub_args[0],
                            source_name,
                            line_no,
                        )?;
                        m.leader_epoch = sub_args[1].parse().map_err(|_| {
                            anyhow::anyhow!(
                                "{source_name}:{line_no}: invalid leader-epoch '{}'",
                                sub_args[1]
                            )
                        })?;
                    }
                    "known-replica" | "known-slave" => {
                        require_arity(
                            source_name,
                            line_no,
                            "sentinel known-replica",
                            sub_args,
                            3,
                        )?;
                        let m = find_master_mut(
                            &mut cfg.masters,
                            &master_index,
                            &sub_args[0],
                            source_name,
                            line_no,
                        )?;
                        let port: u16 = sub_args[2].parse().map_err(|_| {
                            anyhow::anyhow!(
                                "{source_name}:{line_no}: invalid replica port '{}'",
                                sub_args[2]
                            )
                        })?;
                        let entry = (sub_args[1].clone(), port);
                        if !m.known_replicas.contains(&entry) {
                            m.known_replicas.push(entry);
                        }
                    }
                    "known-sentinel" => {
                        require_arity(
                            source_name,
                            line_no,
                            "sentinel known-sentinel",
                            sub_args,
                            4,
                        )?;
                        let m = find_master_mut(
                            &mut cfg.masters,
                            &master_index,
                            &sub_args[0],
                            source_name,
                            line_no,
                        )?;
                        let port: u16 = sub_args[2].parse().map_err(|_| {
                            anyhow::anyhow!(
                                "{source_name}:{line_no}: invalid sentinel port '{}'",
                                sub_args[2]
                            )
                        })?;
                        let entry = (sub_args[1].clone(), port, sub_args[3].clone());
                        if !m.known_sentinels.iter().any(|(_, _, id)| id == &entry.2) {
                            m.known_sentinels.push(entry);
                        }
                    }
                    "resolve-hostnames" | "announce-hostnames" | "deny-scripts-reconfig" => {}
                    other => {
                        bail!("{source_name}:{line_no}: unknown sentinel directive '{other}'");
                    }
                }
            }
            other => {
                bail!("{source_name}:{line_no}: unknown directive '{other}'");
            }
        }
    }

    if cfg.myid.is_empty() {
        cfg.myid = random_replid();
    }
    Ok(cfg)
}

fn require_arity(
    source_name: &str,
    line_no: usize,
    directive: &str,
    args: &[String],
    expected: usize,
) -> Result<()> {
    if args.len() != expected {
        bail!(
            "{source_name}:{line_no}: '{directive}' requires {expected} argument(s), got {}",
            args.len()
        );
    }
    Ok(())
}

fn find_master_mut<'a>(
    masters: &'a mut [MonitoredMasterConfig],
    index: &HashMap<String, usize>,
    name: &str,
    source_name: &str,
    line_no: usize,
) -> Result<&'a mut MonitoredMasterConfig> {
    let Some(&pos) = index.get(name) else {
        bail!("{source_name}:{line_no}: no such master '{name}'");
    };
    Ok(&mut masters[pos])
}

fn is_valid_sentinel_id(id: &str) -> bool {
    id.len() == 40 && id.bytes().all(|b| b.is_ascii_hexdigit())
}

fn format_conf_token(token: &str) -> String {
    if !token.is_empty()
        && token
            .bytes()
            .all(|b| b.is_ascii_graphic() && !matches!(b, b'"' | b'\'' | b'\\'))
    {
        token.to_string()
    } else {
        let mut out = String::with_capacity(token.len() + 2);
        out.push('"');
        for ch in token.chars() {
            match ch {
                '\\' => out.push_str("\\\\"),
                '"' => out.push_str("\\\""),
                '\n' => out.push_str("\\n"),
                '\r' => out.push_str("\\r"),
                '\t' => out.push_str("\\t"),
                other => out.push(other),
            }
        }
        out.push('"');
        out
    }
}

/// Atomically serialize and write a `sentinel.conf` file (temp file + fsync + rename).
pub fn write_sentinel_conf(path: &Path, config: &SentinelConfig) -> Result<()> {
    let mut out = String::new();
    let _ = writeln!(out, "# Generated by Cachyon Sentinel");
    let _ = writeln!(out, "bind {}", format_conf_token(&config.bind));
    let _ = writeln!(out, "port {}", config.port);
    if let Some(dir) = &config.dir {
        let _ = writeln!(out, "dir {}", format_conf_token(&dir.display().to_string()));
    }
    if let Some(pass) = &config.requirepass {
        let _ = writeln!(out, "requirepass {}", format_conf_token(pass));
    }
    let _ = writeln!(out, "sentinel myid {}", config.myid);
    if let Some(ip) = &config.announce_ip {
        let _ = writeln!(out, "sentinel announce-ip {}", format_conf_token(ip));
    }
    if let Some(port) = config.announce_port {
        let _ = writeln!(out, "sentinel announce-port {port}");
    }

    for master in &config.masters {
        let name = format_conf_token(&master.name);
        let _ = writeln!(
            out,
            "sentinel monitor {name} {} {} {}",
            format_conf_token(&master.ip),
            master.port,
            master.quorum
        );
        if master.down_after_ms != DEFAULT_DOWN_AFTER_MS {
            let _ = writeln!(
                out,
                "sentinel down-after-milliseconds {name} {}",
                master.down_after_ms
            );
        }
        if master.failover_timeout_ms != DEFAULT_FAILOVER_TIMEOUT_MS {
            let _ = writeln!(
                out,
                "sentinel failover-timeout {name} {}",
                master.failover_timeout_ms
            );
        }
        if master.parallel_syncs != DEFAULT_PARALLEL_SYNCS {
            let _ = writeln!(
                out,
                "sentinel parallel-syncs {name} {}",
                master.parallel_syncs
            );
        }
        if !master.quorum_lease {
            let _ = writeln!(out, "warden quorum-lease {name} no");
        }
        if let Some(user) = &master.auth_user {
            let _ = writeln!(
                out,
                "sentinel auth-user {name} {}",
                format_conf_token(user)
            );
        }
        if let Some(pass) = &master.auth_pass {
            let _ = writeln!(
                out,
                "sentinel auth-pass {name} {}",
                format_conf_token(pass)
            );
        }
        let _ = writeln!(out, "sentinel config-epoch {name} {}", master.config_epoch);
        let _ = writeln!(out, "sentinel leader-epoch {name} {}", master.leader_epoch);
        for (rip, rport) in &master.known_replicas {
            let _ = writeln!(
                out,
                "sentinel known-replica {name} {} {rport}",
                format_conf_token(rip)
            );
        }
        for (sip, sport, srunid) in &master.known_sentinels {
            let _ = writeln!(
                out,
                "sentinel known-sentinel {name} {} {sport} {srunid}",
                format_conf_token(sip)
            );
        }
    }

    let _ = writeln!(out, "sentinel current-epoch {}", config.current_epoch);

    let parent = path.parent().unwrap_or_else(|| Path::new("."));
    if !parent.as_os_str().is_empty() {
        std::fs::create_dir_all(parent)
            .with_context(|| format!("cannot create directory '{}'", parent.display()))?;
    }
    let seq = TMP_SEQ.fetch_add(1, Ordering::Relaxed);
    let tmp_name = format!(
        ".sentinel.conf.tmp.{}.{seq}",
        std::process::id()
    );
    let tmp_path = parent.join(tmp_name);
    {
        let mut file = std::fs::OpenOptions::new()
            .write(true)
            .create_new(true)
            .open(&tmp_path)
            .with_context(|| format!("cannot create temp config '{}'", tmp_path.display()))?;
        file.write_all(out.as_bytes())
            .and_then(|()| file.sync_all())
            .with_context(|| format!("cannot write temp config '{}'", tmp_path.display()))?;
    }
    std::fs::rename(&tmp_path, path).with_context(|| {
        let _ = std::fs::remove_file(&tmp_path);
        format!("cannot atomically replace '{}'", path.display())
    })?;
    Ok(())
}

// ---------------------------------------------------------------------------
// Runtime State Machine
// ---------------------------------------------------------------------------

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum FailoverState {
    None,
    WaitStart,
    SelectSlave,
    SendSlaveofNoone,
    WaitPromotion,
    ReconfSlaves,
    UpdateConfig,
}

impl FailoverState {
    fn as_str(self) -> &'static str {
        match self {
            FailoverState::None => "none",
            FailoverState::WaitStart => "wait_start",
            FailoverState::SelectSlave => "select_slave",
            FailoverState::SendSlaveofNoone => "send_slaveof_noone",
            FailoverState::WaitPromotion => "wait_promotion",
            FailoverState::ReconfSlaves => "reconf_slaves",
            FailoverState::UpdateConfig => "update_config",
        }
    }
}

#[derive(Clone, Debug)]
struct ReplicaState {
    name: String,
    ip: String,
    port: u16,
    runid: String,
    s_down: bool,
    s_down_since: Option<Instant>,
    last_ping_sent: Instant,
    last_ok_ping_reply: Instant,
    last_ping_reply: Instant,
    info_refresh: Option<Instant>,
    role_reported: String,
    role_reported_time: Instant,
    master_link_down_time: u64,
    master_link_status: String,
    master_host: String,
    master_port: u16,
    slave_priority: u32,
    slave_repl_offset: u64,
    reconf_sent: bool,
    reconf_inprog: bool,
    reconf_done: bool,
}

impl ReplicaState {
    fn new(ip: String, port: u16, master_ip: String, master_port: u16) -> Self {
        let now = Instant::now();
        let name = format!("{ip}:{port}");
        Self {
            name,
            ip,
            port,
            runid: String::new(),
            s_down: false,
            s_down_since: None,
            last_ping_sent: now,
            last_ok_ping_reply: now,
            last_ping_reply: now,
            info_refresh: None,
            role_reported: "slave".to_string(),
            role_reported_time: now,
            master_link_down_time: 0,
            master_link_status: "ok".to_string(),
            master_host: master_ip,
            master_port,
            slave_priority: 100,
            slave_repl_offset: 0,
            reconf_sent: false,
            reconf_inprog: false,
            reconf_done: false,
        }
    }

    fn flags(&self) -> String {
        let mut flags = Vec::new();
        if self.s_down {
            flags.push("s_down");
        }
        flags.push("slave");
        if self.reconf_sent {
            flags.push("reconf_sent");
        }
        if self.reconf_inprog {
            flags.push("reconf_inprog");
        }
        if self.reconf_done {
            flags.push("reconf_done");
        }
        flags.join(",")
    }
}

#[derive(Clone, Debug)]
struct PeerSentinelState {
    name: String,
    ip: String,
    port: u16,
    runid: String,
    s_down: bool,
    s_down_since: Option<Instant>,
    last_ping_sent: Instant,
    last_ok_ping_reply: Instant,
    last_ping_reply: Instant,
    last_hello_message: Instant,
    voted_leader: Option<String>,
    voted_leader_epoch: u64,
}

impl PeerSentinelState {
    fn new(ip: String, port: u16, runid: String) -> Self {
        let now = Instant::now();
        let name = if runid.is_empty() {
            format!("{ip}:{port}")
        } else {
            runid.clone()
        };
        Self {
            name,
            ip,
            port,
            runid,
            s_down: false,
            s_down_since: None,
            last_ping_sent: now,
            last_ok_ping_reply: now,
            last_ping_reply: now,
            last_hello_message: now,
            voted_leader: None,
            voted_leader_epoch: 0,
        }
    }

    fn flags(&self) -> String {
        if self.s_down {
            "s_down,sentinel".to_string()
        } else {
            "sentinel".to_string()
        }
    }
}

struct MasterState {
    name: String,
    ip: String,
    port: u16,
    runid: String,
    quorum: u32,
    down_after_ms: u64,
    failover_timeout_ms: u64,
    parallel_syncs: u32,
    quorum_lease: bool,
    auth_pass: Option<String>,
    auth_user: Option<String>,

    config_epoch: u64,
    leader: Option<String>,
    leader_epoch: u64,

    s_down: bool,
    s_down_since: Option<Instant>,
    o_down: bool,
    o_down_since: Option<Instant>,
    last_ping_sent: Instant,
    last_ok_ping_reply: Instant,
    last_ping_reply: Instant,
    info_refresh: Option<Instant>,
    role_reported: String,
    role_reported_time: Instant,
    master_repl_offset: u64,

    failover_state: FailoverState,
    failover_epoch: u64,
    failover_start_time: Option<Instant>,
    next_election_after: Option<Instant>,
    manual_failover_requested: bool,

    replicas: BTreeMap<String, ReplicaState>,
    sentinels: BTreeMap<String, PeerSentinelState>,

    monitor_cancel: Option<watch::Sender<bool>>,
    failover_notify: Arc<Notify>,
}

impl MasterState {
    fn from_config(cfg: &MonitoredMasterConfig) -> Self {
        let now = Instant::now();
        let mut replicas = BTreeMap::new();
        for (rip, rport) in &cfg.known_replicas {
            let key = format!("{rip}:{rport}");
            replicas.insert(
                key,
                ReplicaState::new(rip.clone(), *rport, cfg.ip.clone(), cfg.port),
            );
        }
        let mut sentinels = BTreeMap::new();
        for (sip, sport, srunid) in &cfg.known_sentinels {
            let key = if srunid.is_empty() {
                format!("{sip}:{sport}")
            } else {
                srunid.clone()
            };
            sentinels.insert(
                key,
                PeerSentinelState::new(sip.clone(), *sport, srunid.clone()),
            );
        }
        Self {
            name: cfg.name.clone(),
            ip: cfg.ip.clone(),
            port: cfg.port,
            runid: String::new(),
            quorum: cfg.quorum,
            down_after_ms: cfg.down_after_ms,
            failover_timeout_ms: cfg.failover_timeout_ms,
            parallel_syncs: cfg.parallel_syncs,
            quorum_lease: cfg.quorum_lease,
            auth_pass: cfg.auth_pass.clone(),
            auth_user: cfg.auth_user.clone(),
            config_epoch: cfg.config_epoch,
            leader: None,
            leader_epoch: cfg.leader_epoch,
            s_down: false,
            s_down_since: None,
            o_down: false,
            o_down_since: None,
            last_ping_sent: now,
            last_ok_ping_reply: now,
            last_ping_reply: now,
            info_refresh: None,
            role_reported: "master".to_string(),
            role_reported_time: now,
            master_repl_offset: 0,
            failover_state: FailoverState::None,
            failover_epoch: 0,
            failover_start_time: None,
            next_election_after: None,
            manual_failover_requested: false,
            replicas,
            sentinels,
            monitor_cancel: None,
            failover_notify: Arc::new(Notify::new()),
        }
    }

    fn to_config(&self) -> MonitoredMasterConfig {
        MonitoredMasterConfig {
            name: self.name.clone(),
            ip: self.ip.clone(),
            port: self.port,
            quorum: self.quorum,
            down_after_ms: self.down_after_ms,
            failover_timeout_ms: self.failover_timeout_ms,
            parallel_syncs: self.parallel_syncs,
            quorum_lease: self.quorum_lease,
            auth_pass: self.auth_pass.clone(),
            auth_user: self.auth_user.clone(),
            config_epoch: self.config_epoch,
            leader_epoch: self.leader_epoch,
            known_replicas: self
                .replicas
                .values()
                .map(|r| (r.ip.clone(), r.port))
                .collect(),
            known_sentinels: self
                .sentinels
                .values()
                .map(|s| (s.ip.clone(), s.port, s.runid.clone()))
                .collect(),
        }
    }

    fn flags(&self) -> String {
        let mut flags = Vec::new();
        if self.s_down {
            flags.push("s_down");
        }
        if self.o_down {
            flags.push("o_down");
        }
        flags.push("master");
        if self.failover_state != FailoverState::None {
            flags.push("failover_in_progress");
        }
        flags.join(",")
    }

    fn status_str(&self) -> &'static str {
        if self.o_down {
            "odown"
        } else if self.s_down {
            "sdown"
        } else {
            "ok"
        }
    }
}

struct SentinelInner {
    current_epoch: u64,
    masters: BTreeMap<String, MasterState>,
}

/// Shared runtime state of one Sentinel server instance.
pub struct Sentinel {
    myid: String,
    bind: String,
    listen_port: AtomicU16,
    announce_ip: Option<String>,
    announce_port: Option<u16>,
    dir: Option<PathBuf>,
    requirepass: Option<String>,
    config_file: Option<PathBuf>,
    started_at: Instant,
    next_client_id: AtomicU64,
    connected_clients: AtomicUsize,
    total_connections: AtomicU64,
    total_commands: AtomicU64,
    pubsub: Hub,
    inner: Mutex<SentinelInner>,
    config_write_lock: Mutex<()>,
    shutdown_tx: watch::Sender<bool>,
}

impl Sentinel {
    fn new(config: SentinelConfig, actual_port: u16, shutdown_tx: watch::Sender<bool>) -> Arc<Self> {
        let mut masters = BTreeMap::new();
        for m in &config.masters {
            masters.insert(m.name.clone(), MasterState::from_config(m));
        }
        let myid = if config.myid.is_empty() {
            random_replid()
        } else {
            config.myid
        };
        Arc::new(Self {
            myid,
            bind: config.bind,
            listen_port: AtomicU16::new(actual_port),
            announce_ip: config.announce_ip,
            announce_port: config.announce_port,
            dir: config.dir,
            requirepass: config.requirepass,
            config_file: config.config_file,
            started_at: Instant::now(),
            next_client_id: AtomicU64::new(1),
            connected_clients: AtomicUsize::new(0),
            total_connections: AtomicU64::new(0),
            total_commands: AtomicU64::new(0),
            pubsub: Hub::default(),
            inner: Mutex::new(SentinelInner {
                current_epoch: config.current_epoch,
                masters,
            }),
            config_write_lock: Mutex::new(()),
            shutdown_tx,
        })
    }

    fn advertised_ip(&self) -> String {
        if let Some(ip) = &self.announce_ip {
            return ip.clone();
        }
        if self.bind == "0.0.0.0" || self.bind == "::" || self.bind.is_empty() {
            "127.0.0.1".to_string()
        } else {
            self.bind.clone()
        }
    }

    fn advertised_port(&self) -> u16 {
        self.announce_port
            .unwrap_or_else(|| self.listen_port.load(Ordering::Relaxed))
    }

    fn publish_event(&self, channel: &str, message: impl AsRef<str>) {
        let ch = Bytes::copy_from_slice(channel.as_bytes());
        let msg = Bytes::copy_from_slice(message.as_ref().as_bytes());
        self.pubsub.publish(&ch, &msg);
        tracing::debug!(myid = %self.myid, channel, message = message.as_ref(), "sentinel event");
    }

    fn snapshot_config(&self) -> SentinelConfig {
        let inner = self.inner.lock();
        SentinelConfig {
            config_file: self.config_file.clone(),
            bind: self.bind.clone(),
            port: self.listen_port.load(Ordering::Relaxed),
            dir: self.dir.clone(),
            requirepass: self.requirepass.clone(),
            myid: self.myid.clone(),
            announce_ip: self.announce_ip.clone(),
            announce_port: self.announce_port,
            current_epoch: inner.current_epoch,
            masters: inner.masters.values().map(MasterState::to_config).collect(),
        }
    }

    fn flush_config(&self) -> Result<()> {
        let Some(path) = &self.config_file else {
            return Ok(());
        };
        let cfg = self.snapshot_config();
        let _guard = self.config_write_lock.lock();
        write_sentinel_conf(path, &cfg)
    }

    fn flush_config_best_effort(&self) {
        if let Err(err) = self.flush_config() {
            tracing::warn!(%err, "failed to rewrite sentinel.conf");
        }
    }

    fn spawn_master_monitor(self: &Arc<Self>, master_name: String) {
        let (cancel_tx, cancel_rx) = watch::channel(false);
        let notify = {
            let mut inner = self.inner.lock();
            let Some(m) = inner.masters.get_mut(&master_name) else {
                return;
            };
            if let Some(prev) = m.monitor_cancel.replace(cancel_tx) {
                let _ = prev.send(true);
            }
            Arc::clone(&m.failover_notify)
        };
        let sentinel = Arc::clone(self);
        let mut shutdown_rx = self.shutdown_tx.subscribe();
        tokio::spawn(async move {
            run_master_monitor(sentinel, master_name, cancel_rx, &mut shutdown_rx, notify).await;
        });
    }

    fn spawn_all_monitors(self: &Arc<Self>) {
        let names: Vec<String> = self.inner.lock().masters.keys().cloned().collect();
        for name in names {
            self.spawn_master_monitor(name);
        }
    }
}

// ---------------------------------------------------------------------------
// Public Server Entrypoint
// ---------------------------------------------------------------------------

/// Serve Redis Sentinel protocol on `listener` until `shutdown` resolves or a
/// client sends `SHUTDOWN`.
pub async fn serve_sentinel(
    listener: TcpListener,
    config: SentinelConfig,
    shutdown: impl Future<Output = ()>,
) -> io::Result<()> {
    let actual_port = listener.local_addr()?.port();
    let (shutdown_tx, mut shutdown_rx) = watch::channel(false);
    let sentinel = Sentinel::new(config, actual_port, shutdown_tx.clone());
    sentinel.spawn_all_monitors();

    let mut conn_tasks: Vec<tokio::task::JoinHandle<()>> = Vec::new();
    tokio::pin!(shutdown);

    loop {
        tokio::select! {
            _ = &mut shutdown => {
                let _ = shutdown_tx.send(true);
                break;
            }
            _ = shutdown_rx.changed() => {
                if *shutdown_rx.borrow() {
                    break;
                }
            }
            accept = listener.accept() => {
                match accept {
                    Ok((stream, peer_addr)) => {
                        let _ = stream.set_nodelay(true);
                        let s = Arc::clone(&sentinel);
                        let stop = shutdown_tx.subscribe();
                        conn_tasks.retain(|h| !h.is_finished());
                        conn_tasks.push(tokio::spawn(async move {
                            handle_connection(s, stream, peer_addr, stop).await;
                        }));
                    }
                    Err(err) => {
                        tracing::warn!(%err, "sentinel accept error");
                        tokio::time::sleep(Duration::from_millis(20)).await;
                    }
                }
            }
        }
    }

    // Cancel all master monitors.
    {
        let mut inner = sentinel.inner.lock();
        for master in inner.masters.values_mut() {
            if let Some(tx) = master.monitor_cancel.take() {
                let _ = tx.send(true);
            }
        }
    }

    let deadline = tokio::time::Instant::now() + SHUTDOWN_GRACE;
    for task in conn_tasks {
        let remaining = deadline.saturating_duration_since(tokio::time::Instant::now());
        if remaining.is_zero() {
            task.abort();
        } else if tokio::time::timeout(remaining, task).await.is_err() {
            // Timed out waiting for client drain.
        }
    }

    Ok(())
}

// ---------------------------------------------------------------------------
// Client Connection Loop & Command Dispatch
// ---------------------------------------------------------------------------

struct ClientState {
    id: u64,
    peer_addr: SocketAddr,
    name: Option<String>,
    authenticated: bool,
    resp3: bool,
    channels: HashSet<Bytes>,
    patterns: HashSet<Bytes>,
    mailbox: Arc<Mailbox>,
}

impl ClientState {
    fn is_subscribed(&self) -> bool {
        !self.channels.is_empty() || !self.patterns.is_empty()
    }

    fn sub_count(&self) -> i64 {
        (self.channels.len() + self.patterns.len()) as i64
    }

    fn leave_all(&mut self, hub: &Hub) {
        for ch in self.channels.drain() {
            hub.unsubscribe(PubSubKind::Channel, &ch, self.id);
        }
        for pat in self.patterns.drain() {
            hub.unsubscribe(PubSubKind::Pattern, &pat, self.id);
        }
    }
}

async fn handle_connection(
    sentinel: Arc<Sentinel>,
    mut stream: TcpStream,
    peer_addr: SocketAddr,
    mut stop_rx: watch::Receiver<bool>,
) {
    let id = sentinel.next_client_id.fetch_add(1, Ordering::Relaxed);
    sentinel.connected_clients.fetch_add(1, Ordering::Relaxed);
    sentinel.total_connections.fetch_add(1, Ordering::Relaxed);

    let (mailbox, mut mailbox_rx) = Mailbox::new(id);
    let mut client = ClientState {
        id,
        peer_addr,
        name: None,
        authenticated: sentinel.requirepass.is_none(),
        resp3: false,
        channels: HashSet::new(),
        patterns: HashSet::new(),
        mailbox: Arc::clone(&mailbox),
    };

    let mut read_buf = BytesMut::with_capacity(8 * 1024);
    let mut write_buf = BytesMut::with_capacity(8 * 1024);
    let mut parser = CommandParser::new();

    'conn: loop {
        // First drain any already-buffered commands.
        let mut close_after_flush = false;
        loop {
            match parser.next(&mut read_buf) {
                Ok(Some(args)) => {
                    if args.is_empty() {
                        continue;
                    }
                    sentinel.total_commands.fetch_add(1, Ordering::Relaxed);
                    let (reply, should_close) = dispatch_command(&sentinel, &mut client, args);
                    encode_resp(&reply, client.resp3, &mut write_buf);
                    if should_close {
                        close_after_flush = true;
                        break;
                    }
                }
                Ok(None) => break,
                Err(err) => {
                    let reply = Resp::error(format!("ERR {err}"));
                    encode_resp(&reply, client.resp3, &mut write_buf);
                    close_after_flush = true;
                    break;
                }
            }
        }

        // Also drain any immediately ready pub/sub pushes.
        while let Ok(event) = mailbox_rx.try_recv() {
            match event {
                Event::Push(frame) => {
                    client.mailbox.taken(frame.len());
                    write_push_frame(&frame, client.resp3, &mut write_buf);
                }
                Event::Kill => {
                    close_after_flush = true;
                    break;
                }
                _ => {}
            }
        }

        if !write_buf.is_empty() {
            if stream.write_all(&write_buf).await.is_err() {
                break 'conn;
            }
            write_buf.clear();
        }
        if close_after_flush {
            break 'conn;
        }

        tokio::select! {
            _ = stop_rx.changed() => {
                if *stop_rx.borrow() {
                    break 'conn;
                }
            }
            maybe_event = mailbox_rx.recv() => {
                match maybe_event {
                    Some(Event::Push(frame)) => {
                        client.mailbox.taken(frame.len());
                        write_push_frame(&frame, client.resp3, &mut write_buf);
                        while let Ok(ev) = mailbox_rx.try_recv() {
                            match ev {
                                Event::Push(f) => {
                                    client.mailbox.taken(f.len());
                                    write_push_frame(&f, client.resp3, &mut write_buf);
                                }
                                Event::Kill => {
                                    let _ = stream.write_all(&write_buf).await;
                                    break 'conn;
                                }
                                _ => {}
                            }
                        }
                        if stream.write_all(&write_buf).await.is_err() {
                            break 'conn;
                        }
                        write_buf.clear();
                    }
                    Some(Event::Kill) | None => break 'conn,
                    Some(_) => {}
                }
            }
            read_res = stream.read_buf(&mut read_buf) => {
                match read_res {
                    Ok(0) | Err(_) => break 'conn,
                    Ok(_) => {}
                }
            }
        }
    }

    client.leave_all(&sentinel.pubsub);
    client.mailbox.disconnected();
    sentinel.connected_clients.fetch_sub(1, Ordering::Relaxed);
}

fn encode_resp(resp: &Resp, resp3: bool, out: &mut BytesMut) {
    if resp3 {
        resp.encode3(out);
    } else {
        resp.encode(out);
    }
}

fn write_push_frame(frame: &Bytes, resp3: bool, out: &mut BytesMut) {
    if resp3 && frame.first() == Some(&b'*') {
        out.extend_from_slice(b">");
        out.extend_from_slice(&frame[1..]);
    } else {
        out.extend_from_slice(frame);
    }
}

fn dispatch_command(sentinel: &Arc<Sentinel>, client: &mut ClientState, args: &[Bytes]) -> (Resp, bool) {
    let cmd = args[0].to_ascii_uppercase();
    let rest = &args[1..];

    // Enforce authentication when `requirepass` is configured.
    if !client.authenticated
        && !matches!(cmd.as_slice(), b"AUTH" | b"HELLO" | b"QUIT")
    {
        return (Resp::error("NOAUTH Authentication required."), false);
    }

    // In RESP2 subscribed mode, only pub/sub, PING, QUIT, and RESET are allowed.
    if !client.resp3
        && client.is_subscribed()
        && !matches!(
            cmd.as_slice(),
            b"SUBSCRIBE"
                | b"UNSUBSCRIBE"
                | b"PSUBSCRIBE"
                | b"PUNSUBSCRIBE"
                | b"PING"
                | b"QUIT"
                | b"RESET"
        )
    {
        let name = String::from_utf8_lossy(&args[0]);
        return (
            Resp::error(format!(
                "ERR Can't execute '{name}': only (P|S)SUBSCRIBE / (P|S)UNSUBSCRIBE / PING / QUIT / RESET are allowed in this context"
            )),
            false,
        );
    }

    match cmd.as_slice() {
        b"PING" => {
            if rest.len() > 1 {
                return (wrong_arity("ping"), false);
            }
            if !client.resp3 && client.is_subscribed() {
                let msg = rest.first().cloned().unwrap_or_default();
                (Resp::Array(vec![Resp::bulk("pong"), Resp::Bulk(msg)]), false)
            } else if let Some(msg) = rest.first() {
                (Resp::Bulk(msg.clone()), false)
            } else {
                (Resp::simple("PONG"), false)
            }
        }
        b"QUIT" => (Resp::ok(), true),
        b"AUTH" => (cmd_auth(sentinel, client, rest), false),
        b"HELLO" => (cmd_hello(sentinel, client, rest), false),
        b"RESET" => {
            if !rest.is_empty() {
                return (wrong_arity("reset"), false);
            }
            client.leave_all(&sentinel.pubsub);
            client.name = None;
            client.resp3 = false;
            client.authenticated = sentinel.requirepass.is_none();
            (Resp::simple("RESET"), false)
        }
        b"CLIENT" => (cmd_client(client, rest), false),
        b"COMMAND" => (cmd_command(rest), false),
        b"INFO" => (cmd_info(sentinel, rest), false),
        b"ROLE" => (cmd_role(sentinel, rest), false),
        b"SUBSCRIBE" => (cmd_subscribe(sentinel, client, rest, PubSubKind::Channel), false),
        b"PSUBSCRIBE" => (cmd_subscribe(sentinel, client, rest, PubSubKind::Pattern), false),
        b"UNSUBSCRIBE" => (cmd_unsubscribe(sentinel, client, rest, PubSubKind::Channel), false),
        b"PUNSUBSCRIBE" => (cmd_unsubscribe(sentinel, client, rest, PubSubKind::Pattern), false),
        b"SHUTDOWN" => {
            sentinel.flush_config_best_effort();
            let _ = sentinel.shutdown_tx.send(true);
            (Resp::ok(), true)
        }
        b"WARDEN" | b"SENTINEL" => (cmd_sentinel(sentinel, rest), false),
        _ => {
            let name = String::from_utf8_lossy(&args[0]);
            (Resp::error(format!("ERR unknown command '{name}'")), false)
        }
    }
}

fn wrong_arity(cmd: &str) -> Resp {
    Resp::error(format!(
        "ERR wrong number of arguments for '{cmd}' command"
    ))
}

fn cmd_auth(sentinel: &Sentinel, client: &mut ClientState, args: &[Bytes]) -> Resp {
    let (user, pass) = match args {
        [pass] => (b"default".as_slice(), pass.as_ref()),
        [user, pass] => (user.as_ref(), pass.as_ref()),
        _ => return wrong_arity("auth"),
    };
    let Some(expected) = &sentinel.requirepass else {
        return Resp::error(
            "ERR AUTH <password> called without any password configured for the default user. Are you sure your configuration is correct?",
        );
    };
    if user == b"default" && pass == expected.as_bytes() {
        client.authenticated = true;
        Resp::ok()
    } else {
        Resp::error("WRONGPASS invalid username-password pair or user is disabled.")
    }
}

fn cmd_hello(sentinel: &Sentinel, client: &mut ClientState, args: &[Bytes]) -> Resp {
    let mut resp3 = client.resp3;
    let mut rest = args;
    if let Some((ver, tail)) = args.split_first() {
        match std::str::from_utf8(ver).ok().and_then(|s| s.parse::<i64>().ok()) {
            None => {
                return Resp::error("ERR Protocol version is not an integer or out of range");
            }
            Some(2) => resp3 = false,
            Some(3) => resp3 = true,
            Some(_) => return Resp::error("NOPROTO unsupported protocol version"),
        }
        rest = tail;
    }

    let mut setname: Option<String> = None;
    let mut creds: Option<(&[u8], &[u8])> = None;
    let mut iter = rest.iter();
    while let Some(opt) = iter.next() {
        match opt.to_ascii_uppercase().as_slice() {
            b"AUTH" => match (iter.next(), iter.next()) {
                (Some(u), Some(p)) => creds = Some((u.as_ref(), p.as_ref())),
                _ => {
                    return Resp::error(format!(
                        "ERR Syntax error in HELLO option '{}'",
                        String::from_utf8_lossy(opt)
                    ));
                }
            },
            b"SETNAME" => match iter.next() {
                Some(n) => setname = Some(String::from_utf8_lossy(n).into_owned()),
                None => {
                    return Resp::error(format!(
                        "ERR Syntax error in HELLO option '{}'",
                        String::from_utf8_lossy(opt)
                    ));
                }
            },
            _ => {
                return Resp::error(format!(
                    "ERR Syntax error in HELLO option '{}'",
                    String::from_utf8_lossy(opt)
                ));
            }
        }
    }

    if let Some((user, pass)) = creds {
        if let Some(expected) = &sentinel.requirepass {
            if user == b"default" && pass == expected.as_bytes() {
                client.authenticated = true;
            } else {
                return Resp::error("WRONGPASS invalid username-password pair or user is disabled.");
            }
        } else if user != b"default" || !pass.is_empty() {
            return Resp::error("WRONGPASS invalid username-password pair or user is disabled.");
        }
    }

    if !client.authenticated {
        return Resp::error("NOAUTH HELLO must be called with the client already authenticated, otherwise the HELLO <proto> AUTH <user> <pass> option can be used to authenticate the client and select the RESP protocol version at the same time");
    }

    if let Some(name) = setname {
        if name.bytes().any(|b| b <= 0x20 || b == 0x7f) {
            return Resp::error("ERR Client names cannot contain spaces, newlines or special characters.");
        }
        client.name = if name.is_empty() { None } else { Some(name) };
    }

    client.resp3 = resp3;
    Resp::Map(vec![
        Resp::bulk("server"),
        Resp::bulk("redis"),
        Resp::bulk("version"),
        Resp::bulk(REDIS_VERSION),
        Resp::bulk("proto"),
        Resp::Integer(if resp3 { 3 } else { 2 }),
        Resp::bulk("id"),
        Resp::Integer(client.id as i64),
        Resp::bulk("mode"),
        Resp::bulk("sentinel"),
        Resp::bulk("role"),
        Resp::bulk("sentinel"),
        Resp::bulk("modules"),
        Resp::Array(Vec::new()),
    ])
}

fn cmd_client(client: &mut ClientState, args: &[Bytes]) -> Resp {
    let Some((sub, rest)) = args.split_first() else {
        return wrong_arity("client");
    };
    match sub.to_ascii_uppercase().as_slice() {
        b"SETNAME" => {
            if rest.len() != 1 {
                return wrong_arity("client|setname");
            }
            let raw = &rest[0];
            if raw.iter().any(|&b| b <= 0x20 || b == 0x7f) {
                return Resp::error(
                    "ERR Client names cannot contain spaces, newlines or special characters.",
                );
            }
            client.name = if raw.is_empty() {
                None
            } else {
                Some(String::from_utf8_lossy(raw).into_owned())
            };
            Resp::ok()
        }
        b"GETNAME" => {
            if !rest.is_empty() {
                return wrong_arity("client|getname");
            }
            match &client.name {
                Some(name) => Resp::bulk(name.clone()),
                None => Resp::Null,
            }
        }
        b"ID" => {
            if !rest.is_empty() {
                return wrong_arity("client|id");
            }
            Resp::Integer(client.id as i64)
        }
        b"INFO" => {
            if !rest.is_empty() {
                return wrong_arity("client|info");
            }
            let flags = if client.is_subscribed() { "P" } else { "N" };
            let line = format!(
                "id={} addr={} name={} flags={} sub={} psub={} resp={}\n",
                client.id,
                client.peer_addr,
                client.name.as_deref().unwrap_or(""),
                flags,
                client.channels.len(),
                client.patterns.len(),
                if client.resp3 { 3 } else { 2 }
            );
            Resp::bulk(line)
        }
        b"SETINFO" => {
            if rest.len() != 2 {
                return wrong_arity("client|setinfo");
            }
            // Accept LIB-NAME / LIB-VER gracefully for redis-py / ioredis / go-redis.
            Resp::ok()
        }
        _ => Resp::error(format!(
            "ERR Unknown subcommand or wrong number of arguments for 'client|{}'",
            String::from_utf8_lossy(sub).to_ascii_lowercase()
        )),
    }
}

fn cmd_command(args: &[Bytes]) -> Resp {
    match args.first().map(|b| b.to_ascii_uppercase()) {
        None => Resp::Array(Vec::new()),
        Some(sub) if sub.as_slice() == b"DOCS" => Resp::Map(Vec::new()),
        Some(sub) if sub.as_slice() == b"COUNT" => Resp::Integer(14),
        Some(sub) if sub.as_slice() == b"INFO" => Resp::Array(Vec::new()),
        Some(_) => Resp::Array(Vec::new()),
    }
}

fn cmd_info(sentinel: &Sentinel, args: &[Bytes]) -> Resp {
    let section = args
        .first()
        .map(|b| String::from_utf8_lossy(b).to_ascii_lowercase());
    let include = |name: &str| match section.as_deref() {
        None | Some("default") | Some("all") | Some("everything") => true,
        Some(s) => s == name,
    };

    let mut out = String::new();
    let mut first_section = true;

    if include("server") {
        first_section = false;
        let _ = write!(
            out,
            "# Server\r\n\
             redis_version:{REDIS_VERSION}\r\n\
             redis_mode:sentinel\r\n\
             tcp_port:{}\r\n\
             run_id:{}\r\n\
             uptime_in_seconds:{}\r\n",
            sentinel.listen_port.load(Ordering::Relaxed),
            sentinel.myid,
            sentinel.started_at.elapsed().as_secs()
        );
    }

    if include("clients") {
        if !first_section {
            out.push_str("\r\n");
        }
        first_section = false;
        let _ = write!(
            out,
            "# Clients\r\n\
             connected_clients:{}\r\n",
            sentinel.connected_clients.load(Ordering::Relaxed)
        );
    }

    if include("stats") {
        if !first_section {
            out.push_str("\r\n");
        }
        first_section = false;
        let _ = write!(
            out,
            "# Stats\r\n\
             total_connections_received:{}\r\n\
             total_commands_processed:{}\r\n",
            sentinel.total_connections.load(Ordering::Relaxed),
            sentinel.total_commands.load(Ordering::Relaxed)
        );
    }

    if include("sentinel") {
        if !first_section {
            out.push_str("\r\n");
        }
        let inner = sentinel.inner.lock();
        let _ = write!(
            out,
            "# Sentinel\r\n\
             sentinel_masters:{}\r\n\
             sentinel_tilt:0\r\n\
             sentinel_tilt_since_seconds:-1\r\n\
             sentinel_running_scripts:0\r\n\
             sentinel_scripts_queue_length:0\r\n\
             sentinel_simulate_failure_flags:0\r\n",
            inner.masters.len()
        );
        for (idx, m) in inner.masters.values().enumerate() {
            let _ = write!(
                out,
                "master{idx}:name={},status={},address={}:{},slaves={},sentinels={}\r\n",
                m.name,
                m.status_str(),
                m.ip,
                m.port,
                m.replicas.len(),
                1 + m.sentinels.len()
            );
        }
    }

    Resp::bulk(out)
}

fn cmd_role(sentinel: &Sentinel, args: &[Bytes]) -> Resp {
    if !args.is_empty() {
        return wrong_arity("role");
    }
    let names: Vec<Resp> = sentinel
        .inner
        .lock()
        .masters
        .keys()
        .map(|k| Resp::bulk(k.clone()))
        .collect();
    Resp::Array(vec![Resp::bulk("sentinel"), Resp::Array(names)])
}

fn cmd_subscribe(
    sentinel: &Sentinel,
    client: &mut ClientState,
    args: &[Bytes],
    kind: PubSubKind,
) -> Resp {
    if args.is_empty() {
        return wrong_arity(if kind == PubSubKind::Pattern {
            "psubscribe"
        } else {
            "subscribe"
        });
    }
    let tag = if kind == PubSubKind::Pattern {
        "psubscribe"
    } else {
        "subscribe"
    };
    let mut replies = Vec::with_capacity(args.len());
    for name in args {
        let added = match kind {
            PubSubKind::Channel => client.channels.insert(name.clone()),
            PubSubKind::Pattern => client.patterns.insert(name.clone()),
            PubSubKind::Shard => false,
        };
        if added {
            sentinel.pubsub.subscribe(kind, name, &client.mailbox);
        }
        replies.push(Resp::Push(vec![
            Resp::bulk(tag),
            Resp::Bulk(name.clone()),
            Resp::Integer(client.sub_count()),
        ]));
    }
    Resp::Several(replies)
}

fn cmd_unsubscribe(
    sentinel: &Sentinel,
    client: &mut ClientState,
    args: &[Bytes],
    kind: PubSubKind,
) -> Resp {
    let tag = if kind == PubSubKind::Pattern {
        "punsubscribe"
    } else {
        "unsubscribe"
    };
    let targets: Vec<Bytes> = if args.is_empty() {
        match kind {
            PubSubKind::Channel => client.channels.iter().cloned().collect(),
            PubSubKind::Pattern => client.patterns.iter().cloned().collect(),
            PubSubKind::Shard => Vec::new(),
        }
    } else {
        args.to_vec()
    };
    if targets.is_empty() {
        return Resp::Push(vec![
            Resp::bulk(tag),
            Resp::Null,
            Resp::Integer(client.sub_count()),
        ]);
    }
    let mut replies = Vec::with_capacity(targets.len());
    for name in targets {
        let removed = match kind {
            PubSubKind::Channel => client.channels.remove(&name),
            PubSubKind::Pattern => client.patterns.remove(&name),
            PubSubKind::Shard => false,
        };
        if removed {
            sentinel.pubsub.unsubscribe(kind, &name, client.id);
        }
        replies.push(Resp::Push(vec![
            Resp::bulk(tag),
            Resp::Bulk(name),
            Resp::Integer(client.sub_count()),
        ]));
    }
    Resp::Several(replies)
}

// ---------------------------------------------------------------------------
// SENTINEL Subcommands
// ---------------------------------------------------------------------------

fn cmd_sentinel(sentinel: &Arc<Sentinel>, args: &[Bytes]) -> Resp {
    let Some((sub, rest)) = args.split_first() else {
        return wrong_arity("sentinel");
    };
    match sub.to_ascii_uppercase().as_slice() {
        b"MASTERS" => {
            if !rest.is_empty() {
                return wrong_arity("sentinel|masters");
            }
            let inner = sentinel.inner.lock();
            Resp::Array(inner.masters.values().map(format_master_dict).collect())
        }
        b"MASTER" => {
            if rest.len() != 1 {
                return wrong_arity("sentinel|master");
            }
            let name = String::from_utf8_lossy(&rest[0]);
            let inner = sentinel.inner.lock();
            match inner.masters.get(name.as_ref()) {
                Some(m) => format_master_dict(m),
                None => Resp::error("ERR No such master with that name"),
            }
        }
        b"REPLICAS" | b"SLAVES" => {
            if rest.len() != 1 {
                return wrong_arity("sentinel|replicas");
            }
            let name = String::from_utf8_lossy(&rest[0]);
            let inner = sentinel.inner.lock();
            match inner.masters.get(name.as_ref()) {
                Some(m) => Resp::Array(
                    m.replicas
                        .values()
                        .map(|r| format_replica_dict(r, m.down_after_ms))
                        .collect(),
                ),
                None => Resp::error("ERR No such master with that name"),
            }
        }
        b"SENTINELS" => {
            if rest.len() != 1 {
                return wrong_arity("sentinel|sentinels");
            }
            let name = String::from_utf8_lossy(&rest[0]);
            let inner = sentinel.inner.lock();
            match inner.masters.get(name.as_ref()) {
                Some(m) => Resp::Array(
                    m.sentinels
                        .values()
                        .map(|s| format_peer_sentinel_dict(s, m.down_after_ms))
                        .collect(),
                ),
                None => Resp::error("ERR No such master with that name"),
            }
        }
        b"GET-MASTER-ADDR-BY-NAME" => {
            if rest.len() != 1 {
                return wrong_arity("sentinel|get-master-addr-by-name");
            }
            let name = String::from_utf8_lossy(&rest[0]);
            let inner = sentinel.inner.lock();
            match inner.masters.get(name.as_ref()) {
                Some(m) => Resp::Array(vec![
                    Resp::bulk(m.ip.clone()),
                    Resp::bulk(m.port.to_string()),
                ]),
                None => Resp::Null,
            }
        }
        b"CKQUORUM" => {
            if rest.len() != 1 {
                return wrong_arity("sentinel|ckquorum");
            }
            let name = String::from_utf8_lossy(&rest[0]);
            let inner = sentinel.inner.lock();
            let Some(m) = inner.masters.get(name.as_ref()) else {
                return Resp::error("ERR No such master with that name");
            };
            let usable = 1 + m.sentinels.values().filter(|s| !s.s_down).count();
            let total = 1 + m.sentinels.len();
            let majority = (total / 2) + 1;
            if usable < m.quorum as usize {
                Resp::error(format!(
                    "NOQUORUM {usable} usable Sentinels. Not enough available Sentinels to reach the specified quorum for this master. Not enough available Sentinels to reach the majority and authorize a failover"
                ))
            } else if usable < majority {
                Resp::error(format!(
                    "NOQUORUM {usable} usable Sentinels. Quorum can be reached, failover authorization cannot be reached"
                ))
            } else {
                Resp::Simple(Bytes::from(format!(
                    "OK {usable} usable Sentinels. Quorum and failover authorization can be reached"
                )))
            }
        }
        b"FAILOVER" => {
            if rest.len() != 1 {
                return wrong_arity("sentinel|failover");
            }
            let name = String::from_utf8_lossy(&rest[0]);
            let notify = {
                let mut inner = sentinel.inner.lock();
                let Some(m) = inner.masters.get_mut(name.as_ref()) else {
                    return Resp::error("ERR No such master with that name");
                };
                if m.failover_state != FailoverState::None {
                    return Resp::error("INPROG Failover already in progress");
                }
                let has_eligible = m
                    .replicas
                    .values()
                    .any(|r| !r.s_down && r.slave_priority > 0);
                if !has_eligible {
                    return Resp::error("NOGOODSLAVE No suitable replica to promote");
                }
                m.manual_failover_requested = true;
                m.next_election_after = None;
                Arc::clone(&m.failover_notify)
            };
            notify.notify_one();
            Resp::ok()
        }
        b"MONITOR" => {
            if rest.len() != 4 {
                return wrong_arity("sentinel|monitor");
            }
            let name = String::from_utf8_lossy(&rest[0]).into_owned();
            let ip = String::from_utf8_lossy(&rest[1]).into_owned();
            let Ok(port) = std::str::from_utf8(&rest[2])
                .unwrap_or("")
                .parse::<u16>()
            else {
                return Resp::error("ERR Invalid port");
            };
            let Ok(quorum) = std::str::from_utf8(&rest[3])
                .unwrap_or("")
                .parse::<u32>()
            else {
                return Resp::error("ERR Invalid quorum");
            };
            if name.is_empty() || name.bytes().any(|b| b <= 0x20) {
                return Resp::error("ERR Invalid master name");
            }
            if port == 0 {
                return Resp::error("ERR Invalid port");
            }
            if quorum == 0 {
                return Resp::error("ERR Quorum must be at least 1");
            }
            {
                let mut inner = sentinel.inner.lock();
                if inner.masters.contains_key(&name) {
                    return Resp::error("ERR Duplicated master name.");
                }
                let cfg = MonitoredMasterConfig::new(name.clone(), ip.clone(), port, quorum);
                inner.masters.insert(name.clone(), MasterState::from_config(&cfg));
            }
            sentinel.spawn_master_monitor(name.clone());
            sentinel.publish_event("+monitor", format!("master {name} {ip} {port} {quorum}"));
            sentinel.flush_config_best_effort();
            Resp::ok()
        }
        b"REMOVE" => {
            if rest.len() != 1 {
                return wrong_arity("sentinel|remove");
            }
            let name = String::from_utf8_lossy(&rest[0]).into_owned();
            let removed = {
                let mut inner = sentinel.inner.lock();
                inner.masters.remove(&name)
            };
            let Some(mut m) = removed else {
                return Resp::error("ERR No such master with that name");
            };
            if let Some(cancel) = m.monitor_cancel.take() {
                let _ = cancel.send(true);
            }
            sentinel.publish_event(
                "-monitor",
                format!("master {} {} {} {}", m.name, m.ip, m.port, m.quorum),
            );
            sentinel.flush_config_best_effort();
            Resp::ok()
        }
        b"SET" => cmd_sentinel_set(sentinel, rest),
        b"RESET" => {
            if rest.len() != 1 {
                return wrong_arity("sentinel|reset");
            }
            let pattern = &rest[0];
            let matched = {
                let mut inner = sentinel.inner.lock();
                let mut count = 0i64;
                for (name, m) in inner.masters.iter_mut() {
                    if glob_match(pattern, name.as_bytes()) {
                        m.replicas.clear();
                        m.sentinels.clear();
                        m.s_down = false;
                        m.s_down_since = None;
                        m.o_down = false;
                        m.o_down_since = None;
                        m.failover_state = FailoverState::None;
                        m.manual_failover_requested = false;
                        m.next_election_after = None;
                        count += 1;
                    }
                }
                count
            };
            if matched > 0 {
                sentinel.flush_config_best_effort();
            }
            Resp::Integer(matched)
        }
        b"IS-MASTER-DOWN-BY-ADDR" => cmd_is_master_down_by_addr(sentinel, rest),
        b"MYID" => {
            if !rest.is_empty() {
                return wrong_arity("sentinel|myid");
            }
            Resp::bulk(sentinel.myid.clone())
        }
        b"FLUSHCONFIG" => {
            if !rest.is_empty() {
                return wrong_arity("sentinel|flushconfig");
            }
            match sentinel.flush_config() {
                Ok(()) => Resp::ok(),
                Err(err) => Resp::error(format!("ERR Failed to flush sentinel config: {err}")),
            }
        }
        b"HELP" => Resp::bulk_array([
            "SENTINEL <subcommand> [<arg> [value] [opt] ...]. Subcommands are:",
            "CKQUORUM <master-name> -- Check if the current Sentinel configuration is able to reach the quorum needed to failover a master.",
            "FAILOVER <master-name> -- Force a failover as if the master was not reachable.",
            "FLUSHCONFIG -- Force Sentinel to rewrite its configuration on disk.",
            "GET-MASTER-ADDR-BY-NAME <master-name> -- Return the ip and port number of the master with that name.",
            "IS-MASTER-DOWN-BY-ADDR <ip> <port> <current-epoch> <runid> -- Check master down state or request leader vote.",
            "MASTER <master-name> -- Show the state and info of the specified master.",
            "MASTERS -- Show a list of monitored masters and their state.",
            "MONITOR <name> <ip> <port> <quorum> -- Start monitoring a new master.",
            "MYID -- Return the ID of the Sentinel instance.",
            "REMOVE <master-name> -- Stop monitoring the specified master.",
            "REPLICAS <master-name> -- Show a list of replicas for this master.",
            "RESET <pattern> -- Reset all the masters with matching name.",
            "SENTINELS <master-name> -- Show a list of sentinel instances for this master.",
            "SET <master-name> <option> <value> ... -- Change configuration parameters of a specific master.",
            "SLAVES <master-name> -- Legacy alias for REPLICAS.",
        ]),
        _ => Resp::error(format!(
            "ERR Unknown subcommand or wrong number of arguments for 'sentinel|{}'",
            String::from_utf8_lossy(sub).to_ascii_lowercase()
        )),
    }
}

fn cmd_sentinel_set(sentinel: &Sentinel, args: &[Bytes]) -> Resp {
    if args.len() < 3 || !(args.len() - 1).is_multiple_of(2) {
        return wrong_arity("sentinel|set");
    }
    let name = String::from_utf8_lossy(&args[0]);
    let pairs = &args[1..];

    // Validate all pairs before mutating.
    enum Change {
        DownAfter(u64),
        FailoverTimeout(u64),
        ParallelSyncs(u32),
        Quorum(u32),
        QuorumLease(bool),
        AuthPass(Option<String>),
        AuthUser(Option<String>),
    }
    let mut changes = Vec::with_capacity(pairs.len() / 2);
    for chunk in pairs.chunks_exact(2) {
        let opt = String::from_utf8_lossy(&chunk[0]).to_ascii_lowercase();
        let val = String::from_utf8_lossy(&chunk[1]);
        match opt.as_str() {
            "down-after-milliseconds" => match val.parse::<u64>() {
                Ok(ms) if ms > 0 => changes.push(Change::DownAfter(ms)),
                _ => return Resp::error("ERR Invalid down-after-milliseconds value"),
            },
            "failover-timeout" => match val.parse::<u64>() {
                Ok(ms) if ms > 0 => changes.push(Change::FailoverTimeout(ms)),
                _ => return Resp::error("ERR Invalid failover-timeout value"),
            },
            "parallel-syncs" => match val.parse::<u32>() {
                Ok(n) if n > 0 => changes.push(Change::ParallelSyncs(n)),
                _ => return Resp::error("ERR Invalid parallel-syncs value"),
            },
            "quorum" => match val.parse::<u32>() {
                Ok(q) if q > 0 => changes.push(Change::Quorum(q)),
                _ => return Resp::error("ERR Invalid quorum value"),
            },
            "quorum-lease" => match parse_bool_yes_no(&val) {
                Some(b) => changes.push(Change::QuorumLease(b)),
                None => return Resp::error("ERR Invalid quorum-lease value (expected yes or no)"),
            },
            "auth-pass" => {
                changes.push(Change::AuthPass(if val.is_empty() {
                    None
                } else {
                    Some(val.into_owned())
                }));
            }
            "auth-user" => {
                changes.push(Change::AuthUser(if val.is_empty() {
                    None
                } else {
                    Some(val.into_owned())
                }));
            }
            _ => {
                return Resp::error(format!(
                    "ERR Invalid argument '{opt}' for SENTINEL SET"
                ));
            }
        }
    }

    let mut disarm_target: Option<(String, u16, Option<String>, Option<String>)> = None;
    {
        let mut inner = sentinel.inner.lock();
        let Some(m) = inner.masters.get_mut(name.as_ref()) else {
            return Resp::error("ERR No such master with that name");
        };
        let was_lease = m.quorum_lease;
        for change in changes {
            match change {
                Change::DownAfter(ms) => m.down_after_ms = ms,
                Change::FailoverTimeout(ms) => m.failover_timeout_ms = ms,
                Change::ParallelSyncs(n) => m.parallel_syncs = n,
                Change::Quorum(q) => m.quorum = q,
                Change::QuorumLease(b) => m.quorum_lease = b,
                Change::AuthPass(p) => m.auth_pass = p,
                Change::AuthUser(u) => m.auth_user = u,
            }
        }
        if was_lease && !m.quorum_lease {
            disarm_target = Some((
                m.ip.clone(),
                m.port,
                m.auth_user.clone(),
                m.auth_pass.clone(),
            ));
        }
    }
    if let Some((ip, port, auth_user, auth_pass)) = disarm_target {
        if let Ok(handle) = tokio::runtime::Handle::try_current() {
            handle.spawn(async move {
                let timeout = Duration::from_millis(500);
                if let Ok(mut client) = RespClient::connect(
                    &ip,
                    port,
                    auth_user.as_deref(),
                    auth_pass.as_deref(),
                    timeout,
                )
                .await
                {
                    let _ = client
                        .command(&[b"REPLCONF", b"WARDEN-LEASE", b"OFF"], timeout)
                        .await;
                }
            });
        }
    }
    sentinel.flush_config_best_effort();
    Resp::ok()
}

fn cmd_is_master_down_by_addr(sentinel: &Sentinel, args: &[Bytes]) -> Resp {
    if args.len() != 4 {
        return wrong_arity("sentinel|is-master-down-by-addr");
    }
    let ip = String::from_utf8_lossy(&args[0]);
    let Ok(port) = std::str::from_utf8(&args[1]).unwrap_or("").parse::<u16>() else {
        return Resp::error("ERR Invalid port");
    };
    let Ok(req_epoch) = std::str::from_utf8(&args[2]).unwrap_or("").parse::<u64>() else {
        return Resp::error("ERR Invalid epoch");
    };
    let req_runid = String::from_utf8_lossy(&args[3]);

    let mut voted_event: Option<(String, u64)> = None;
    let reply = {
        let mut inner = sentinel.inner.lock();
        if req_runid != "*" && req_epoch > inner.current_epoch {
            inner.current_epoch = req_epoch;
        }
        let current_epoch = inner.current_epoch;
        let master = inner
            .masters
            .values_mut()
            .find(|m| m.ip == ip.as_ref() && m.port == port);
        match master {
            None => Resp::Array(vec![
                Resp::Integer(0),
                Resp::bulk("*"),
                Resp::Integer(0),
            ]),
            Some(m) => {
                let is_down = i64::from(m.s_down || m.o_down);
                if req_runid == "*" {
                    Resp::Array(vec![
                        Resp::Integer(is_down),
                        Resp::bulk("*"),
                        Resp::Integer(0),
                    ])
                } else {
                    // Raft-style one-vote-per-epoch persistence, plus cooldown so
                    // this voter lets the elected leader finish promoting and
                    // broadcasting __sentinel__:hello instead of starting a
                    // competing higher-epoch election mid-failover.
                    if m.leader_epoch < req_epoch && current_epoch <= req_epoch {
                        m.leader = Some(req_runid.into_owned());
                        m.leader_epoch = req_epoch;
                        let cooldown_ms = m.failover_timeout_ms.clamp(1000, 2500);
                        m.next_election_after =
                            Some(Instant::now() + Duration::from_millis(cooldown_ms));
                        voted_event = Some((
                            m.leader.clone().unwrap_or_else(|| "*".to_string()),
                            m.leader_epoch,
                        ));
                    }
                    let leader = m.leader.clone().unwrap_or_else(|| "*".to_string());
                    let leader_epoch = m.leader_epoch as i64;
                    Resp::Array(vec![
                        Resp::Integer(is_down),
                        Resp::bulk(leader),
                        Resp::Integer(leader_epoch),
                    ])
                }
            }
        }
    };

    if let Some((leader, epoch)) = voted_event {
        sentinel.publish_event("+vote-for-leader", format!("{leader} {epoch}"));
        sentinel.flush_config_best_effort();
    }
    reply
}

fn format_master_dict(m: &MasterState) -> Resp {
    let now = Instant::now();
    let last_ping_sent = if m.last_ok_ping_reply >= m.last_ping_sent {
        0
    } else {
        now.saturating_duration_since(m.last_ping_sent).as_millis() as u64
    };
    let last_ok_ping_reply = now.saturating_duration_since(m.last_ok_ping_reply).as_millis() as u64;
    let last_ping_reply = now.saturating_duration_since(m.last_ping_reply).as_millis() as u64;
    let info_refresh = m
        .info_refresh
        .map_or(0, |t| now.saturating_duration_since(t).as_millis() as u64);
    let role_reported_time = now.saturating_duration_since(m.role_reported_time).as_millis() as u64;

    let mut pairs = vec![
        Resp::bulk("name"),
        Resp::bulk(m.name.clone()),
        Resp::bulk("ip"),
        Resp::bulk(m.ip.clone()),
        Resp::bulk("port"),
        Resp::bulk(m.port.to_string()),
        Resp::bulk("runid"),
        Resp::bulk(m.runid.clone()),
        Resp::bulk("flags"),
        Resp::bulk(m.flags()),
        Resp::bulk("link-pending-commands"),
        Resp::bulk("0"),
        Resp::bulk("link-refcount"),
        Resp::bulk("1"),
        Resp::bulk("last-ping-sent"),
        Resp::bulk(last_ping_sent.to_string()),
        Resp::bulk("last-ok-ping-reply"),
        Resp::bulk(last_ok_ping_reply.to_string()),
        Resp::bulk("last-ping-reply"),
        Resp::bulk(last_ping_reply.to_string()),
        Resp::bulk("down-after-milliseconds"),
        Resp::bulk(m.down_after_ms.to_string()),
        Resp::bulk("info-refresh"),
        Resp::bulk(info_refresh.to_string()),
        Resp::bulk("role-reported"),
        Resp::bulk(m.role_reported.clone()),
        Resp::bulk("role-reported-time"),
        Resp::bulk(role_reported_time.to_string()),
        Resp::bulk("config-epoch"),
        Resp::bulk(m.config_epoch.to_string()),
        Resp::bulk("num-slaves"),
        Resp::bulk(m.replicas.len().to_string()),
        Resp::bulk("num-other-sentinels"),
        Resp::bulk(m.sentinels.len().to_string()),
        Resp::bulk("quorum"),
        Resp::bulk(m.quorum.to_string()),
        Resp::bulk("failover-timeout"),
        Resp::bulk(m.failover_timeout_ms.to_string()),
        Resp::bulk("parallel-syncs"),
        Resp::bulk(m.parallel_syncs.to_string()),
    ];
    if m.failover_state != FailoverState::None {
        pairs.push(Resp::bulk("failover-state"));
        pairs.push(Resp::bulk(m.failover_state.as_str()));
    }
    Resp::Map(pairs)
}

fn format_replica_dict(r: &ReplicaState, down_after_ms: u64) -> Resp {
    let now = Instant::now();
    let last_ping_sent = if r.last_ok_ping_reply >= r.last_ping_sent {
        0
    } else {
        now.saturating_duration_since(r.last_ping_sent).as_millis() as u64
    };
    let last_ok_ping_reply = now.saturating_duration_since(r.last_ok_ping_reply).as_millis() as u64;
    let last_ping_reply = now.saturating_duration_since(r.last_ping_reply).as_millis() as u64;
    let info_refresh = r
        .info_refresh
        .map_or(0, |t| now.saturating_duration_since(t).as_millis() as u64);
    let role_reported_time = now.saturating_duration_since(r.role_reported_time).as_millis() as u64;

    Resp::Map(vec![
        Resp::bulk("name"),
        Resp::bulk(r.name.clone()),
        Resp::bulk("ip"),
        Resp::bulk(r.ip.clone()),
        Resp::bulk("port"),
        Resp::bulk(r.port.to_string()),
        Resp::bulk("runid"),
        Resp::bulk(r.runid.clone()),
        Resp::bulk("flags"),
        Resp::bulk(r.flags()),
        Resp::bulk("link-pending-commands"),
        Resp::bulk("0"),
        Resp::bulk("link-refcount"),
        Resp::bulk("1"),
        Resp::bulk("last-ping-sent"),
        Resp::bulk(last_ping_sent.to_string()),
        Resp::bulk("last-ok-ping-reply"),
        Resp::bulk(last_ok_ping_reply.to_string()),
        Resp::bulk("last-ping-reply"),
        Resp::bulk(last_ping_reply.to_string()),
        Resp::bulk("down-after-milliseconds"),
        Resp::bulk(down_after_ms.to_string()),
        Resp::bulk("info-refresh"),
        Resp::bulk(info_refresh.to_string()),
        Resp::bulk("role-reported"),
        Resp::bulk(r.role_reported.clone()),
        Resp::bulk("role-reported-time"),
        Resp::bulk(role_reported_time.to_string()),
        Resp::bulk("master-link-down-time"),
        Resp::bulk(r.master_link_down_time.to_string()),
        Resp::bulk("master-link-status"),
        Resp::bulk(r.master_link_status.clone()),
        Resp::bulk("master-host"),
        Resp::bulk(r.master_host.clone()),
        Resp::bulk("master-port"),
        Resp::bulk(r.master_port.to_string()),
        Resp::bulk("slave-priority"),
        Resp::bulk(r.slave_priority.to_string()),
        Resp::bulk("slave-repl-offset"),
        Resp::bulk(r.slave_repl_offset.to_string()),
    ])
}

fn format_peer_sentinel_dict(s: &PeerSentinelState, down_after_ms: u64) -> Resp {
    let now = Instant::now();
    let last_ping_sent = if s.last_ok_ping_reply >= s.last_ping_sent {
        0
    } else {
        now.saturating_duration_since(s.last_ping_sent).as_millis() as u64
    };
    let last_ok_ping_reply = now.saturating_duration_since(s.last_ok_ping_reply).as_millis() as u64;
    let last_ping_reply = now.saturating_duration_since(s.last_ping_reply).as_millis() as u64;
    let last_hello = now.saturating_duration_since(s.last_hello_message).as_millis() as u64;

    Resp::Map(vec![
        Resp::bulk("name"),
        Resp::bulk(s.name.clone()),
        Resp::bulk("ip"),
        Resp::bulk(s.ip.clone()),
        Resp::bulk("port"),
        Resp::bulk(s.port.to_string()),
        Resp::bulk("runid"),
        Resp::bulk(s.runid.clone()),
        Resp::bulk("flags"),
        Resp::bulk(s.flags()),
        Resp::bulk("link-pending-commands"),
        Resp::bulk("0"),
        Resp::bulk("link-refcount"),
        Resp::bulk("1"),
        Resp::bulk("last-ping-sent"),
        Resp::bulk(last_ping_sent.to_string()),
        Resp::bulk("last-ok-ping-reply"),
        Resp::bulk(last_ok_ping_reply.to_string()),
        Resp::bulk("last-ping-reply"),
        Resp::bulk(last_ping_reply.to_string()),
        Resp::bulk("down-after-milliseconds"),
        Resp::bulk(down_after_ms.to_string()),
        Resp::bulk("last-hello-message"),
        Resp::bulk(last_hello.to_string()),
        Resp::bulk("voted-leader"),
        Resp::bulk(s.voted_leader.clone().unwrap_or_else(|| "?".to_string())),
        Resp::bulk("voted-leader-epoch"),
        Resp::bulk(s.voted_leader_epoch.to_string()),
    ])
}

// ---------------------------------------------------------------------------
// Outbound Lightweight Async RESP Client
// ---------------------------------------------------------------------------

struct RespClient {
    stream: TcpStream,
    buf: BytesMut,
}

impl RespClient {
    async fn connect(
        ip: &str,
        port: u16,
        auth_user: Option<&str>,
        auth_pass: Option<&str>,
        timeout: Duration,
    ) -> Result<Self> {
        let stream = tokio::time::timeout(timeout, TcpStream::connect((ip, port)))
            .await
            .context("connect timeout")?
            .context("connect failed")?;
        let _ = stream.set_nodelay(true);
        let mut client = Self {
            stream,
            buf: BytesMut::with_capacity(4096),
        };
        if let Some(pass) = auth_pass {
            let reply = if let Some(user) = auth_user {
                client
                    .command(&[b"AUTH", user.as_bytes(), pass.as_bytes()], timeout)
                    .await?
            } else {
                client.command(&[b"AUTH", pass.as_bytes()], timeout).await?
            };
            match reply {
                Resp::Simple(s) if s.eq_ignore_ascii_case(b"OK") => {}
                Resp::Error(e) => {
                    bail!("AUTH error: {}", String::from_utf8_lossy(&e));
                }
                other => bail!("unexpected AUTH reply: {other:?}"),
            }
        }
        Ok(client)
    }

    async fn command(&mut self, args: &[&[u8]], timeout: Duration) -> Result<Resp> {
        let mut wire = Vec::with_capacity(64);
        encode_resp_command(&mut wire, args);
        tokio::time::timeout(timeout, self.stream.write_all(&wire))
            .await
            .context("write timeout")?
            .context("write failed")?;
        self.read_reply(timeout).await
    }

    async fn read_reply(&mut self, timeout: Duration) -> Result<Resp> {
        tokio::time::timeout(timeout, async {
            loop {
                match resp::parse(&self.buf) {
                    Ok((val, used)) => {
                        self.buf.advance(used);
                        return Ok(val);
                    }
                    Err(ParseError::Incomplete) => {
                        let n = self.stream.read_buf(&mut self.buf).await?;
                        if n == 0 {
                            bail!("unexpected EOF");
                        }
                    }
                    Err(ParseError::Invalid(msg)) => {
                        bail!("RESP parse error: {msg}");
                    }
                }
            }
        })
        .await
        .context("read timeout")?
    }
}

// ---------------------------------------------------------------------------
// INFO Parser
// ---------------------------------------------------------------------------

#[derive(Default, Debug)]
struct ParsedInfo {
    run_id: Option<String>,
    role: Option<String>,
    master_host: Option<String>,
    master_port: Option<u16>,
    master_link_status: Option<String>,
    master_link_down_since_seconds: Option<u64>,
    master_repl_offset: Option<u64>,
    slave_repl_offset: Option<u64>,
    slave_priority: Option<u32>,
    warden_lease_epoch: Option<u64>,
    slaves: Vec<DiscoveredSlave>,
}

#[derive(Debug)]
struct DiscoveredSlave {
    ip: String,
    port: u16,
    state: String,
    offset: u64,
}

fn parse_info(text: &str) -> ParsedInfo {
    let mut info = ParsedInfo::default();
    for raw_line in text.lines() {
        let line = raw_line.trim();
        if line.is_empty() || line.starts_with('#') {
            continue;
        }
        let Some((key, val)) = line.split_once(':') else {
            continue;
        };
        match key {
            "run_id" => info.run_id = Some(val.to_string()),
            "role" => info.role = Some(val.to_string()),
            "master_host" => info.master_host = Some(val.to_string()),
            "master_port" => info.master_port = val.parse().ok(),
            "master_link_status" => info.master_link_status = Some(val.to_string()),
            "master_link_down_since_seconds" => {
                info.master_link_down_since_seconds = val.parse().ok();
            }
            "master_repl_offset" => info.master_repl_offset = val.parse().ok(),
            "slave_repl_offset" => info.slave_repl_offset = val.parse().ok(),
            "slave_priority" => info.slave_priority = val.parse().ok(),
            "warden_lease_epoch" => info.warden_lease_epoch = val.parse().ok(),
            k if k.starts_with("slave") && k[5..].bytes().all(|b| b.is_ascii_digit()) && k.len() > 5 => {
                let mut ip = None;
                let mut port = None;
                let mut state = String::new();
                let mut offset = 0u64;
                for part in val.split(',') {
                    if let Some((pk, pv)) = part.split_once('=') {
                        match pk {
                            "ip" => ip = Some(pv.to_string()),
                            "port" => port = pv.parse::<u16>().ok(),
                            "state" => state = pv.to_string(),
                            "offset" => offset = pv.parse().unwrap_or(0),
                            _ => {}
                        }
                    }
                }
                if let (Some(ip), Some(port)) = (ip, port) {
                    if port > 0 {
                        info.slaves.push(DiscoveredSlave {
                            ip,
                            port,
                            state,
                            offset,
                        });
                    }
                }
            }
            _ => {}
        }
    }
    info
}

// ---------------------------------------------------------------------------
// Autonomous Monitoring, __sentinel__:hello Gossip, ODOWN & Failover Loop
// ---------------------------------------------------------------------------

#[derive(Clone)]
struct MasterSnapshot {
    name: String,
    ip: String,
    port: u16,
    down_after_ms: u64,
    quorum_lease: bool,
    auth_user: Option<String>,
    auth_pass: Option<String>,
    current_epoch: u64,
    s_down: bool,
    o_down: bool,
    failover_state: FailoverState,
    manual_failover_requested: bool,
    next_election_after: Option<Instant>,
    replicas: Vec<(String, String, u16)>, // (key, ip, port)
    peers: Vec<(String, String, u16)>,    // (key, ip, port)
}

fn snapshot_master(sentinel: &Sentinel, master_name: &str) -> Option<MasterSnapshot> {
    let inner = sentinel.inner.lock();
    let m = inner.masters.get(master_name)?;
    Some(MasterSnapshot {
        name: m.name.clone(),
        ip: m.ip.clone(),
        port: m.port,
        down_after_ms: m.down_after_ms,
        quorum_lease: m.quorum_lease,
        auth_user: m.auth_user.clone(),
        auth_pass: m.auth_pass.clone(),
        current_epoch: inner.current_epoch,
        s_down: m.s_down,
        o_down: m.o_down,
        failover_state: m.failover_state,
        manual_failover_requested: m.manual_failover_requested,
        next_election_after: m.next_election_after,
        replicas: m
            .replicas
            .iter()
            .map(|(k, r)| (k.clone(), r.ip.clone(), r.port))
            .collect(),
        peers: m
            .sentinels
            .iter()
            .map(|(k, s)| (k.clone(), s.ip.clone(), s.port))
            .collect(),
    })
}

async fn run_master_monitor(
    sentinel: Arc<Sentinel>,
    master_name: String,
    mut cancel_rx: watch::Receiver<bool>,
    shutdown_rx: &mut watch::Receiver<bool>,
    failover_notify: Arc<Notify>,
) {
    let mut info_conn: Option<(String, u16, RespClient)> = None;
    let mut last_info_poll: Option<Instant> = None;
    let mut last_hello_pub: Option<Instant> = None;
    let mut hello_subs: HashMap<(String, u16), watch::Sender<bool>> = HashMap::new();

    // Dedicated primary heartbeat & Warden quorum-lease renewal task, isolated
    // from slow/blackholed peer, replica, and INFO probes so an active primary's
    // quorum lease can never expire while a partitioned peer/replica stalls TCP.
    let (hb_stop_tx, hb_stop_rx) = watch::channel(false);
    let hb_notify = Arc::new(Notify::new());
    let hb_handle = tokio::spawn(run_primary_heartbeat(
        Arc::clone(&sentinel),
        master_name.clone(),
        hb_stop_rx,
        Arc::clone(&hb_notify),
        Arc::clone(&failover_notify),
    ));

    loop {
        if *cancel_rx.borrow() || *shutdown_rx.borrow() {
            break;
        }
        let Some(snap) = snapshot_master(&sentinel, &master_name) else {
            break;
        };

        let iter_start = Instant::now();
        let prev_target = (snap.ip.clone(), snap.port);
        let down_after = Duration::from_millis(snap.down_after_ms);
        let ping_divisor = if snap.quorum_lease { 4 } else { 3 };
        let ping_interval = (down_after / ping_divisor)
            .clamp(Duration::from_millis(50), Duration::from_millis(1000));
        let info_interval =
            (down_after / 2).clamp(Duration::from_millis(100), Duration::from_millis(2000));
        let hello_interval =
            (down_after / 2).clamp(Duration::from_millis(120), Duration::from_millis(2000));
        let rpc_timeout =
            (down_after / 2).clamp(Duration::from_millis(150), Duration::from_millis(2000));

        // 1. Keep __sentinel__:hello subscribers running on primary + all known replicas.
        sync_hello_subscribers(&sentinel, &snap, &mut hello_subs);

        // 2. Poll primary INFO + PUBLISH __sentinel__:hello (liveness PING and
        //    REPLCONF WARDEN-LEASE renewal run concurrently in run_primary_heartbeat).
        let do_info = last_info_poll.is_none_or(|t| t.elapsed() >= info_interval);
        let do_hello = last_hello_pub.is_none_or(|t| t.elapsed() >= hello_interval);

        if info_conn
            .as_ref()
            .is_some_and(|(ip, port, _)| *ip != snap.ip || *port != snap.port)
        {
            info_conn = None;
        }

        if !snap.s_down && (do_info || do_hello) {
            poll_primary_info_and_hello(
                &sentinel,
                &snap,
                &mut info_conn,
                rpc_timeout,
                do_info,
                do_hello,
                &failover_notify,
            )
            .await;

            if do_info {
                last_info_poll = Some(Instant::now());
            }
            if do_hello {
                last_hello_pub = Some(Instant::now());
            }
        }

        // Refresh snapshot after primary INFO poll (new replicas may have appeared).
        let Some(snap) = snapshot_master(&sentinel, &master_name) else {
            break;
        };
        sync_hello_subscribers(&sentinel, &snap, &mut hello_subs);

        // 3. Probe peer Sentinels concurrently for liveness & higher-epoch master
        //    convergence BEFORE probing replicas so a freshly healed minority Warden
        //    never sends a stale REPLICAOF to a newly promoted primary.
        if !snap.peers.is_empty() {
            probe_peers(&sentinel, &snap, rpc_timeout, do_info).await;
        }

        // Refresh snapshot after peer probes (a higher-epoch master may have been adopted).
        let Some(snap) = snapshot_master(&sentinel, &master_name) else {
            break;
        };
        if (snap.ip.clone(), snap.port) != prev_target {
            info_conn = None;
            hb_notify.notify_one();
        }
        sync_hello_subscribers(&sentinel, &snap, &mut hello_subs);

        // 4. Probe known replicas concurrently (PING + periodic INFO + hello + split-brain demotion).
        if !snap.replicas.is_empty() {
            probe_replicas(&sentinel, &snap, rpc_timeout, do_info, do_hello).await;
        }

        // 5. Check SDOWN -> ODOWN quorum via peer Sentinels.
        let Some(snap) = snapshot_master(&sentinel, &master_name) else {
            break;
        };
        if snap.s_down {
            check_odown(&sentinel, &snap, rpc_timeout).await;
        }

        // 6. Trigger leader election & failover if ODOWN or manual failover requested.
        let Some(snap) = snapshot_master(&sentinel, &master_name) else {
            break;
        };
        let can_attempt_failover = (snap.o_down || snap.manual_failover_requested)
            && snap.failover_state == FailoverState::None
            && (snap.manual_failover_requested
                || snap
                    .next_election_after
                    .is_none_or(|t| Instant::now() >= t));
        if can_attempt_failover {
            attempt_failover(&sentinel, &master_name, rpc_timeout).await;
            info_conn = None;
            last_info_poll = None;
            last_hello_pub = None;
            hb_notify.notify_one();
        }

        let sleep_for = ping_interval
            .saturating_sub(iter_start.elapsed())
            .max(Duration::from_millis(10));
        tokio::select! {
            _ = tokio::time::sleep(sleep_for) => {}
            _ = failover_notify.notified() => {}
            _ = cancel_rx.changed() => {
                if *cancel_rx.borrow() {
                    break;
                }
            }
            _ = shutdown_rx.changed() => {
                if *shutdown_rx.borrow() {
                    break;
                }
            }
        }
    }

    // Tear down dedicated heartbeat task and all __sentinel__:hello subscriber tasks.
    let _ = hb_stop_tx.send(true);
    let _ = hb_handle.await;
    for (_, tx) in hello_subs.drain() {
        let _ = tx.send(true);
    }
}

async fn run_primary_heartbeat(
    sentinel: Arc<Sentinel>,
    master_name: String,
    mut stop_rx: watch::Receiver<bool>,
    hb_notify: Arc<Notify>,
    failover_notify: Arc<Notify>,
) {
    let mut primary_conn: Option<(String, u16, RespClient)> = None;

    loop {
        if *stop_rx.borrow() {
            break;
        }
        let Some(snap) = snapshot_master(&sentinel, &master_name) else {
            break;
        };

        let tick_start = Instant::now();
        let down_after = Duration::from_millis(snap.down_after_ms);
        let (hb_interval, hb_rpc_timeout) = if snap.quorum_lease {
            let lease_ms = compute_warden_lease_ms(snap.down_after_ms);
            (
                Duration::from_millis((lease_ms / 4).clamp(25, 300)),
                (down_after / 3).clamp(Duration::from_millis(80), Duration::from_millis(800)),
            )
        } else {
            (
                (down_after / 3).clamp(Duration::from_millis(50), Duration::from_millis(1000)),
                (down_after / 2).clamp(Duration::from_millis(150), Duration::from_millis(2000)),
            )
        };

        if primary_conn
            .as_ref()
            .is_some_and(|(ip, port, _)| *ip != snap.ip || *port != snap.port)
        {
            primary_conn = None;
        }

        heartbeat_primary(
            &sentinel,
            &snap,
            &mut primary_conn,
            hb_rpc_timeout,
            &failover_notify,
        )
        .await;

        let sleep_for = hb_interval
            .saturating_sub(tick_start.elapsed())
            .max(Duration::from_millis(10));
        tokio::select! {
            _ = tokio::time::sleep(sleep_for) => {}
            _ = hb_notify.notified() => {}
            res = stop_rx.changed() => {
                if res.is_err() || *stop_rx.borrow() {
                    break;
                }
            }
        }
    }
}

fn sync_hello_subscribers(
    sentinel: &Arc<Sentinel>,
    snap: &MasterSnapshot,
    hello_subs: &mut HashMap<(String, u16), watch::Sender<bool>>,
) {
    let mut desired: BTreeSet<(String, u16)> = BTreeSet::new();
    desired.insert((snap.ip.clone(), snap.port));
    for (_, rip, rport) in &snap.replicas {
        desired.insert((rip.clone(), *rport));
    }

    // Cancel stale subscribers.
    hello_subs.retain(|endpoint, tx| {
        if desired.contains(endpoint) {
            true
        } else {
            let _ = tx.send(true);
            false
        }
    });

    // Spawn missing subscribers.
    for (ip, port) in desired {
        if hello_subs.contains_key(&(ip.clone(), port)) {
            continue;
        }
        let (tx, rx) = watch::channel(false);
        hello_subs.insert((ip.clone(), port), tx);
        let s = Arc::clone(sentinel);
        let mname = snap.name.clone();
        tokio::spawn(async move {
            run_hello_subscriber(s, mname, ip, port, rx).await;
        });
    }
}

async fn run_hello_subscriber(
    sentinel: Arc<Sentinel>,
    master_name: String,
    ip: String,
    port: u16,
    mut cancel_rx: watch::Receiver<bool>,
) {
    loop {
        if *cancel_rx.borrow() {
            return;
        }
        let (auth_user, auth_pass) = {
            let inner = sentinel.inner.lock();
            match inner.masters.get(&master_name) {
                Some(m) => (m.auth_user.clone(), m.auth_pass.clone()),
                None => return,
            }
        };

        let connect_fut = RespClient::connect(
            &ip,
            port,
            auth_user.as_deref(),
            auth_pass.as_deref(),
            Duration::from_millis(800),
        );
        let mut client = tokio::select! {
            _ = cancel_rx.changed() => return,
            res = connect_fut => match res {
                Ok(c) => c,
                Err(_) => {
                    tokio::select! {
                        _ = cancel_rx.changed() => return,
                        _ = tokio::time::sleep(Duration::from_millis(200)) => continue,
                    }
                }
            }
        };

        let sub_res = client
            .command(
                &[b"SUBSCRIBE", HELLO_CHANNEL.as_bytes()],
                Duration::from_millis(800),
            )
            .await;
        if sub_res.is_err() {
            tokio::select! {
                _ = cancel_rx.changed() => return,
                _ = tokio::time::sleep(Duration::from_millis(200)) => continue,
            }
        }

        loop {
            let read_fut = client.read_reply(Duration::from_secs(5));
            let msg = tokio::select! {
                _ = cancel_rx.changed() => return,
                res = read_fut => match res {
                    Ok(v) => v,
                    Err(_) => break,
                }
            };

            if let Resp::Array(items) = msg {
                if items.len() == 3 {
                    if let (Resp::Bulk(kind), Resp::Bulk(ch), Resp::Bulk(payload)) =
                        (&items[0], &items[1], &items[2])
                    {
                        if kind.eq_ignore_ascii_case(b"message")
                            && ch.as_ref() == HELLO_CHANNEL.as_bytes()
                        {
                            if let Ok(text) = std::str::from_utf8(payload) {
                                process_hello_message(&sentinel, &master_name, text);
                            }
                        }
                    }
                }
            }
        }

        tokio::select! {
            _ = cancel_rx.changed() => return,
            _ = tokio::time::sleep(Duration::from_millis(150)) => {}
        }
    }
}

fn format_hello_payload(sentinel: &Sentinel, master_name: &str) -> Option<String> {
    let inner = sentinel.inner.lock();
    let m = inner.masters.get(master_name)?;
    Some(format!(
        "{},{},{},{},{},{},{},{}",
        sentinel.advertised_ip(),
        sentinel.advertised_port(),
        sentinel.myid,
        inner.current_epoch,
        m.name,
        m.ip,
        m.port,
        m.config_epoch
    ))
}

fn process_hello_message(sentinel: &Sentinel, expected_master: &str, payload: &str) {
    let parts: Vec<&str> = payload.split(',').collect();
    if parts.len() != 8 {
        return;
    }
    let s_ip = parts[0];
    let Ok(s_port) = parts[1].parse::<u16>() else {
        return;
    };
    let s_runid = parts[2];
    let Ok(s_epoch) = parts[3].parse::<u64>() else {
        return;
    };
    let m_name = parts[4];
    let m_ip = parts[5];
    let Ok(m_port) = parts[6].parse::<u16>() else {
        return;
    };
    let Ok(m_epoch) = parts[7].parse::<u64>() else {
        return;
    };

    if s_runid == sentinel.myid || m_name != expected_master || s_port == 0 || m_port == 0 {
        return;
    }

    let mut new_sentinel_event: Option<String> = None;
    let mut switch_event: Option<String> = None;
    let mut dirty = false;

    {
        let mut inner = sentinel.inner.lock();
        if s_epoch > inner.current_epoch {
            inner.current_epoch = s_epoch;
            dirty = true;
        }
        let Some(m) = inner.masters.get_mut(m_name) else {
            return;
        };

        // Upsert peer sentinel keyed by runid (also deduplicate any prior ip:port entry).
        let now = Instant::now();
        let addr_key = format!("{s_ip}:{s_port}");
        if addr_key != s_runid {
            m.sentinels.remove(&addr_key);
        }
        if let Some(peer) = m.sentinels.get_mut(s_runid) {
            if peer.ip != s_ip || peer.port != s_port {
                peer.ip = s_ip.to_string();
                peer.port = s_port;
                dirty = true;
            }
            peer.last_hello_message = now;
            peer.last_ok_ping_reply = now;
            peer.last_ping_reply = now;
            peer.s_down = false;
            peer.s_down_since = None;
        } else {
            let peer = PeerSentinelState::new(s_ip.to_string(), s_port, s_runid.to_string());
            m.sentinels.insert(s_runid.to_string(), peer);
            new_sentinel_event = Some(format!(
                "sentinel {s_runid} {s_ip} {s_port} @ {} {} {}",
                m.name, m.ip, m.port
            ));
            dirty = true;
        }

        // Apply higher-epoch master configuration learned via gossip!
        if let Some(ev) = apply_higher_epoch_master_locked(m, m_ip, m_port, m_epoch, now) {
            dirty = true;
            switch_event = Some(ev);
        } else if m_epoch > m.config_epoch {
            m.config_epoch = m_epoch;
            dirty = true;
        }
    }

    if let Some(ev) = new_sentinel_event {
        sentinel.publish_event("+sentinel", ev);
    }
    if let Some(ev) = switch_event {
        sentinel.publish_event("+switch-master", ev);
    }
    if dirty {
        sentinel.flush_config_best_effort();
    }
}

/// Apply a higher-epoch master configuration `(m_ip, m_port, m_epoch)` onto
/// `m`, returning a `+switch-master` payload if the master address changed.
fn apply_higher_epoch_master_locked(
    m: &mut MasterState,
    m_ip: &str,
    m_port: u16,
    m_epoch: u64,
    now: Instant,
) -> Option<String> {
    if m_epoch <= m.config_epoch {
        return None;
    }
    let old_ip = m.ip.clone();
    let old_port = m.port;
    m.config_epoch = m_epoch;
    if old_ip == m_ip && old_port == m_port {
        return None;
    }
    let new_key = format!("{m_ip}:{m_port}");
    let promoted_runid = m
        .replicas
        .remove(&new_key)
        .map(|r| r.runid)
        .unwrap_or_default();
    // Track old primary as a replica so if it comes back up it gets demoted.
    let old_key = format!("{old_ip}:{old_port}");
    let mut demoted = ReplicaState::new(old_ip.clone(), old_port, m_ip.to_string(), m_port);
    demoted.s_down = true;
    demoted.s_down_since = Some(now);
    demoted.role_reported = "master".to_string();
    m.replicas.insert(old_key, demoted);

    m.ip = m_ip.to_string();
    m.port = m_port;
    m.runid = promoted_runid;
    m.s_down = false;
    m.s_down_since = None;
    m.o_down = false;
    m.o_down_since = None;
    m.failover_state = FailoverState::None;
    m.manual_failover_requested = false;
    m.next_election_after = None;
    m.last_ok_ping_reply = now;
    m.last_ping_reply = now;
    m.role_reported = "master".to_string();
    m.role_reported_time = now;

    Some(format!("{} {old_ip} {old_port} {m_ip} {m_port}", m.name))
}

async fn heartbeat_primary(
    sentinel: &Sentinel,
    snap: &MasterSnapshot,
    conn_slot: &mut Option<(String, u16, RespClient)>,
    rpc_timeout: Duration,
    failover_notify: &Notify,
) {
    // Record ping sent timestamp.
    {
        let mut inner = sentinel.inner.lock();
        if let Some(m) = inner.masters.get_mut(&snap.name) {
            if m.ip == snap.ip && m.port == snap.port {
                m.last_ping_sent = Instant::now();
            }
        }
    }

    if conn_slot.is_none() {
        match RespClient::connect(
            &snap.ip,
            snap.port,
            snap.auth_user.as_deref(),
            snap.auth_pass.as_deref(),
            rpc_timeout,
        )
        .await
        {
            Ok(client) => *conn_slot = Some((snap.ip.clone(), snap.port, client)),
            Err(_) => {
                if mark_primary_ping_failed(sentinel, snap) {
                    failover_notify.notify_one();
                }
                return;
            }
        }
    }

    let Some((_, _, client)) = conn_slot.as_mut() else {
        return;
    };

    // PING
    match client.command(&[b"PING"], rpc_timeout).await {
        Ok(Resp::Simple(s)) if s.eq_ignore_ascii_case(b"PONG") => {
            if mark_primary_ping_ok(sentinel, snap) {
                failover_notify.notify_one();
            }
        }
        Ok(Resp::Error(e)) if e.starts_with(b"LOADING") || e.starts_with(b"BUSY") => {
            if mark_primary_ping_ok(sentinel, snap) {
                failover_notify.notify_one();
            }
        }
        _ => {
            *conn_slot = None;
            if mark_primary_ping_failed(sentinel, snap) {
                failover_notify.notify_one();
            }
            return;
        }
    }

    // Renew Warden quorum lease when healthy and not failing over so the
    // primary self-fences before SDOWN/ODOWN if isolated from a quorum.
    let lease_params = {
        let inner = sentinel.inner.lock();
        inner.masters.get(&snap.name).and_then(|m| {
            if m.ip == snap.ip
                && m.port == snap.port
                && m.quorum_lease
                && !m.s_down
                && !m.o_down
                && m.failover_state == FailoverState::None
                && !m.manual_failover_requested
            {
                let total_wardens = 1 + m.sentinels.len();
                let majority = (total_wardens / 2 + 1) as u32;
                let lease_quorum = m.quorum.max(majority);
                let lease_ms = compute_warden_lease_ms(m.down_after_ms);
                Some((m.config_epoch, lease_quorum, lease_ms))
            } else {
                None
            }
        })
    };
    if let Some((epoch, lease_quorum, lease_ms)) = lease_params {
        let epoch_s = epoch.to_string();
        let quorum_s = lease_quorum.to_string();
        let lease_s = lease_ms.to_string();
        match client
            .command(
                &[
                    b"REPLCONF",
                    b"WARDEN-LEASE",
                    sentinel.myid.as_bytes(),
                    epoch_s.as_bytes(),
                    quorum_s.as_bytes(),
                    lease_s.as_bytes(),
                ],
                rpc_timeout,
            )
            .await
        {
            Ok(Resp::Simple(_)) | Ok(Resp::Error(_)) | Ok(_) => {}
            Err(_) => {
                *conn_slot = None;
            }
        }
    }
}

async fn poll_primary_info_and_hello(
    sentinel: &Sentinel,
    snap: &MasterSnapshot,
    conn_slot: &mut Option<(String, u16, RespClient)>,
    rpc_timeout: Duration,
    do_info: bool,
    do_hello: bool,
    failover_notify: &Notify,
) {
    if conn_slot.is_none() {
        match RespClient::connect(
            &snap.ip,
            snap.port,
            snap.auth_user.as_deref(),
            snap.auth_pass.as_deref(),
            rpc_timeout,
        )
        .await
        {
            Ok(client) => *conn_slot = Some((snap.ip.clone(), snap.port, client)),
            Err(_) => return,
        }
    }

    let Some((_, _, client)) = conn_slot.as_mut() else {
        return;
    };

    // Periodic INFO
    if do_info {
        match client.command(&[b"INFO"], rpc_timeout).await {
            Ok(Resp::Bulk(body)) => {
                let text = String::from_utf8_lossy(&body);
                let parsed = parse_info(&text);
                if apply_primary_info(sentinel, snap, parsed) {
                    failover_notify.notify_one();
                }
            }
            Ok(_) => {}
            Err(_) => {
                *conn_slot = None;
                return;
            }
        }
    }

    // Periodic PUBLISH __sentinel__:hello
    if do_hello {
        if let Some(payload) = format_hello_payload(sentinel, &snap.name) {
            if client
                .command(
                    &[b"PUBLISH", HELLO_CHANNEL.as_bytes(), payload.as_bytes()],
                    rpc_timeout,
                )
                .await
                .is_err()
            {
                *conn_slot = None;
            }
        }
    }
}

fn is_role_mismatch_sdown(m: &MasterState, now: Instant) -> bool {
    m.role_reported == "slave"
        && now.duration_since(m.role_reported_time)
            >= Duration::from_millis(m.down_after_ms.saturating_add(2000))
}

fn mark_primary_ping_ok(sentinel: &Sentinel, snap: &MasterSnapshot) -> bool {
    let mut entered_sdown = None;
    let mut cleared_sdown = None;
    let mut cleared_odown = None;
    {
        let mut inner = sentinel.inner.lock();
        let Some(m) = inner.masters.get_mut(&snap.name) else {
            return false;
        };
        if m.ip != snap.ip || m.port != snap.port {
            return false;
        }
        let now = Instant::now();
        m.last_ok_ping_reply = now;
        m.last_ping_reply = now;
        if is_role_mismatch_sdown(m, now) {
            if !m.s_down {
                m.s_down = true;
                m.s_down_since = Some(now);
                entered_sdown = Some(format!("master {} {} {}", m.name, m.ip, m.port));
            }
        } else {
            if m.s_down {
                m.s_down = false;
                m.s_down_since = None;
                cleared_sdown = Some(format!("master {} {} {}", m.name, m.ip, m.port));
            }
            if m.o_down {
                m.o_down = false;
                m.o_down_since = None;
                cleared_odown = Some(format!("master {} {} {}", m.name, m.ip, m.port));
            }
        }
    }
    let newly_sdown = entered_sdown.is_some();
    if let Some(ev) = entered_sdown {
        sentinel.publish_event("+sdown", ev);
    }
    if let Some(ev) = cleared_sdown {
        sentinel.publish_event("-sdown", ev);
    }
    if let Some(ev) = cleared_odown {
        sentinel.publish_event("-odown", ev);
    }
    newly_sdown
}

fn mark_primary_ping_failed(sentinel: &Sentinel, snap: &MasterSnapshot) -> bool {
    let mut entered_sdown = None;
    {
        let mut inner = sentinel.inner.lock();
        let Some(m) = inner.masters.get_mut(&snap.name) else {
            return false;
        };
        if m.ip != snap.ip || m.port != snap.port {
            return false;
        }
        let now = Instant::now();
        if !m.s_down
            && now.duration_since(m.last_ok_ping_reply) >= Duration::from_millis(m.down_after_ms)
        {
            m.s_down = true;
            m.s_down_since = Some(now);
            entered_sdown = Some(format!("master {} {} {}", m.name, m.ip, m.port));
        }
    }
    let newly_sdown = entered_sdown.is_some();
    if let Some(ev) = entered_sdown {
        sentinel.publish_event("+sdown", ev);
    }
    newly_sdown
}

fn apply_primary_info(sentinel: &Sentinel, snap: &MasterSnapshot, info: ParsedInfo) -> bool {
    let mut new_slave_events = Vec::new();
    let mut entered_sdown = None;
    let mut dirty = false;
    {
        let mut inner = sentinel.inner.lock();
        let Some(m) = inner.masters.get_mut(&snap.name) else {
            return false;
        };
        if m.ip != snap.ip || m.port != snap.port {
            return false;
        }
        let now = Instant::now();
        m.info_refresh = Some(now);
        if let Some(rid) = info.run_id {
            m.runid = rid;
        }
        if let Some(role) = info.role {
            if m.role_reported != role {
                m.role_reported = role;
                m.role_reported_time = now;
            }
        }
        if is_role_mismatch_sdown(m, now) && !m.s_down {
            m.s_down = true;
            m.s_down_since = Some(now);
            entered_sdown = Some(format!("master {} {} {}", m.name, m.ip, m.port));
        }
        if let Some(offset) = info.master_repl_offset {
            m.master_repl_offset = offset;
        }

        for sl in info.slaves {
            if sl.ip == m.ip && sl.port == m.port {
                continue;
            }
            let key = format!("{}:{}", sl.ip, sl.port);
            if let Some(existing) = m.replicas.get_mut(&key) {
                if sl.offset > existing.slave_repl_offset {
                    existing.slave_repl_offset = sl.offset;
                }
                if sl.state == "online" {
                    existing.master_link_status = "ok".to_string();
                }
            } else {
                let mut r = ReplicaState::new(sl.ip.clone(), sl.port, m.ip.clone(), m.port);
                r.slave_repl_offset = sl.offset;
                r.master_link_status = if sl.state == "online" {
                    "ok".to_string()
                } else {
                    "err".to_string()
                };
                m.replicas.insert(key.clone(), r);
                new_slave_events.push(format!(
                    "slave {key} {} {} @ {} {} {}",
                    sl.ip, sl.port, m.name, m.ip, m.port
                ));
                dirty = true;
            }
        }
    }
    let newly_sdown = entered_sdown.is_some();
    if let Some(ev) = entered_sdown {
        sentinel.publish_event("+sdown", ev);
    }
    for ev in new_slave_events {
        sentinel.publish_event("+slave", ev);
    }
    if dirty {
        sentinel.flush_config_best_effort();
    }
    newly_sdown
}

async fn probe_replicas(
    sentinel: &Arc<Sentinel>,
    snap: &MasterSnapshot,
    rpc_timeout: Duration,
    do_info: bool,
    do_hello: bool,
) {
    let mut handles = Vec::with_capacity(snap.replicas.len());
    for (key, rip, rport) in snap.replicas.clone() {
        let s = Arc::clone(sentinel);
        let snap = snap.clone();
        handles.push(tokio::spawn(async move {
            probe_one_replica(&s, &snap, &key, &rip, rport, rpc_timeout, do_info, do_hello).await;
        }));
    }
    for h in handles {
        let _ = h.await;
    }
}

#[allow(clippy::too_many_arguments)]
async fn probe_one_replica(
    sentinel: &Sentinel,
    snap: &MasterSnapshot,
    key: &str,
    rip: &str,
    rport: u16,
    rpc_timeout: Duration,
    do_info: bool,
    do_hello: bool,
) {
    let mut client = match RespClient::connect(
        rip,
        rport,
        snap.auth_user.as_deref(),
        snap.auth_pass.as_deref(),
        rpc_timeout,
    )
    .await
    {
        Ok(c) => c,
        Err(_) => {
            mark_replica_ping_failed(sentinel, snap, key);
            return;
        }
    };

    let ping_ok = matches!(
        client.command(&[b"PING"], rpc_timeout).await,
        Ok(Resp::Simple(s)) if s.eq_ignore_ascii_case(b"PONG")
    );
    if !ping_ok {
        mark_replica_ping_failed(sentinel, snap, key);
        return;
    }

    let need_info = do_info || {
        let inner = sentinel.inner.lock();
        inner
            .masters
            .get(&snap.name)
            .and_then(|m| m.replicas.get(key))
            .is_none_or(|r| r.info_refresh.is_none() || r.role_reported != "slave")
    };
    let recovered = mark_replica_ping_ok(sentinel, snap, key);

    if need_info {
        if let Ok(Resp::Bulk(body)) = client.command(&[b"INFO"], rpc_timeout).await {
            let parsed = parse_info(&String::from_utf8_lossy(&body));
            let need_demote = apply_replica_info(sentinel, snap, key, &parsed);
            if let Some((target_ip, target_port)) = need_demote {
                // Re-verify under lock right before issuing REPLICAOF so a
                // concurrent __sentinel__:hello or peer-sync epoch switch cannot
                // race into a stale demotion of a newly promoted primary.
                let still_valid = {
                    let inner = sentinel.inner.lock();
                    inner.masters.get(&snap.name).is_some_and(|m| {
                        m.ip == target_ip
                            && m.port == target_port
                            && m.failover_state == FailoverState::None
                            && !m.s_down
                            && !m.o_down
                            && (m.ip != rip || m.port != rport)
                    })
                };
                if !still_valid {
                    return;
                }
                if let Some(pass) = &snap.auth_pass {
                    let _ = client
                        .command(&[b"CONFIG", b"SET", b"masterauth", pass.as_bytes()], rpc_timeout)
                        .await;
                }
                let port_str = target_port.to_string();
                if let Ok(Resp::Simple(ok)) = client
                    .command(
                        &[b"REPLICAOF", target_ip.as_bytes(), port_str.as_bytes()],
                        rpc_timeout,
                    )
                    .await
                {
                    if ok.eq_ignore_ascii_case(b"OK") {
                        sentinel.publish_event(
                            "+convert-to-slave",
                            format!(
                                "slave {key} {rip} {rport} @ {} {target_ip} {target_port}",
                                snap.name
                            ),
                        );
                    }
                }
            }
        }
    }

    if do_hello || recovered {
        if let Some(payload) = format_hello_payload(sentinel, &snap.name) {
            let _ = client
                .command(
                    &[b"PUBLISH", HELLO_CHANNEL.as_bytes(), payload.as_bytes()],
                    rpc_timeout,
                )
                .await;
        }
    }
}

fn mark_replica_ping_ok(sentinel: &Sentinel, snap: &MasterSnapshot, key: &str) -> bool {
    let mut cleared = None;
    {
        let mut inner = sentinel.inner.lock();
        if let Some(m) = inner.masters.get_mut(&snap.name) {
            let (m_name, m_ip, m_port) = (m.name.clone(), m.ip.clone(), m.port);
            if let Some(r) = m.replicas.get_mut(key) {
                let now = Instant::now();
                r.last_ping_sent = now;
                r.last_ok_ping_reply = now;
                r.last_ping_reply = now;
                if r.s_down {
                    r.s_down = false;
                    r.s_down_since = None;
                    cleared = Some(format!(
                        "slave {} {} {} @ {m_name} {m_ip} {m_port}",
                        r.name, r.ip, r.port
                    ));
                }
            }
        }
    }
    let recovered = cleared.is_some();
    if let Some(ev) = cleared {
        sentinel.publish_event("-sdown", ev);
    }
    recovered
}

fn mark_replica_ping_failed(sentinel: &Sentinel, snap: &MasterSnapshot, key: &str) {
    let mut entered = None;
    {
        let mut inner = sentinel.inner.lock();
        if let Some(m) = inner.masters.get_mut(&snap.name) {
            let down_after = Duration::from_millis(m.down_after_ms);
            let (m_name, m_ip, m_port) = (m.name.clone(), m.ip.clone(), m.port);
            if let Some(r) = m.replicas.get_mut(key) {
                let now = Instant::now();
                r.last_ping_sent = now;
                if !r.s_down && now.duration_since(r.last_ok_ping_reply) >= down_after {
                    r.s_down = true;
                    r.s_down_since = Some(now);
                    entered = Some(format!(
                        "slave {} {} {} @ {m_name} {m_ip} {m_port}",
                        r.name, r.ip, r.port
                    ));
                }
            }
        }
    }
    if let Some(ev) = entered {
        sentinel.publish_event("+sdown", ev);
    }
}

/// Apply parsed `INFO` to a replica state. Returns `Some((master_ip, master_port))`
/// if this replica needs `REPLICAOF <master_ip> <master_port>` (e.g., an old
/// primary restarted as `role:master`, or a replica pointing to the wrong master).
fn apply_replica_info(
    sentinel: &Sentinel,
    snap: &MasterSnapshot,
    key: &str,
    info: &ParsedInfo,
) -> Option<(String, u16)> {
    let mut inner = sentinel.inner.lock();
    let m = inner.masters.get_mut(&snap.name)?;
    let has_quorum = if m.sentinels.is_empty() && m.quorum <= 1 {
        true
    } else {
        let total = 1 + m.sentinels.len();
        let majority = total / 2 + 1;
        let live = 1 + m.sentinels.values().filter(|p| !p.s_down).count();
        live >= (m.quorum as usize).max(majority)
    };
    let lease_epoch_ok = info
        .warden_lease_epoch
        .is_none_or(|lease_ep| lease_ep <= m.config_epoch);
    let (m_ip, m_port, can_demote) = (
        m.ip.clone(),
        m.port,
        has_quorum
            && lease_epoch_ok
            && m.failover_state == FailoverState::None
            && !m.s_down
            && !m.o_down
            && m.next_election_after.is_none_or(|t| Instant::now() >= t),
    );
    let r = m.replicas.get_mut(key)?;
    let now = Instant::now();
    r.info_refresh = Some(now);
    if let Some(rid) = &info.run_id {
        r.runid = rid.clone();
    }
    if let Some(role) = &info.role {
        if &r.role_reported != role {
            r.role_reported = role.clone();
            r.role_reported_time = now;
        }
    }
    if let Some(mh) = &info.master_host {
        r.master_host = mh.clone();
    }
    if let Some(mp) = info.master_port {
        r.master_port = mp;
    }
    if let Some(status) = &info.master_link_status {
        r.master_link_status = if status == "up" {
            "ok".to_string()
        } else {
            "err".to_string()
        };
    }
    if let Some(down_secs) = info.master_link_down_since_seconds {
        r.master_link_down_time = down_secs.saturating_mul(1000);
    } else if r.master_link_status == "ok" {
        r.master_link_down_time = 0;
    }
    if let Some(prio) = info.slave_priority {
        r.slave_priority = prio;
    }
    if let Some(off) = info.slave_repl_offset.or(info.master_repl_offset) {
        r.slave_repl_offset = off;
    }

    // Split-brain & stale-master reconfiguration guard: only demote a node
    // back to `m.ip:m.port` when this Warden believes the current primary is
    // healthy and no failover/election cooldown is active (otherwise we could
    // accidentally demote a newly promoted primary mid-failover before gossip
    // arrives!).
    if can_demote && (r.ip != m_ip || r.port != m_port) {
        let role = info.role.as_deref().unwrap_or("");
        let wrong_master = role == "master"
            || (role == "slave"
                && (info.master_host.as_deref() != Some(m_ip.as_str())
                    || info.master_port != Some(m_port)));
        if wrong_master {
            return Some((m_ip, m_port));
        }
    }
    None
}

fn parse_peer_master_reply(reply: &Resp) -> Option<(String, u16, u64)> {
    let Resp::Array(items) = reply else {
        return None;
    };
    let mut ip = None;
    let mut port = None;
    let mut config_epoch = None;
    for pair in items.chunks_exact(2) {
        let (Resp::Bulk(k), Resp::Bulk(v)) = (&pair[0], &pair[1]) else {
            continue;
        };
        let key = std::str::from_utf8(k).ok()?;
        let val = std::str::from_utf8(v).ok()?;
        match key {
            "ip" => ip = Some(val.to_string()),
            "port" => port = val.parse::<u16>().ok(),
            "config-epoch" => config_epoch = val.parse::<u64>().ok(),
            _ => {}
        }
    }
    Some((ip?, port?, config_epoch?))
}

async fn probe_peers(
    sentinel: &Arc<Sentinel>,
    snap: &MasterSnapshot,
    rpc_timeout: Duration,
    do_info: bool,
) {
    let mut handles = Vec::with_capacity(snap.peers.len());
    for (key, sip, sport) in snap.peers.clone() {
        let s = Arc::clone(sentinel);
        let mname = snap.name.clone();
        handles.push(tokio::spawn(async move {
            let was_s_down = {
                let inner = s.inner.lock();
                inner
                    .masters
                    .get(&mname)
                    .and_then(|m| m.sentinels.get(&key))
                    .is_some_and(|p| p.s_down)
            };
            let (ok, peer_master) = match RespClient::connect(
                &sip,
                sport,
                None,
                s.requirepass.as_deref(),
                rpc_timeout,
            )
            .await
            {
                Ok(mut client) => {
                    let ping_ok = matches!(
                        client.command(&[b"PING"], rpc_timeout).await,
                        Ok(Resp::Simple(p)) if p.eq_ignore_ascii_case(b"PONG")
                    );
                    let master_info = if ping_ok && (was_s_down || do_info) {
                        client
                            .command(&[b"SENTINEL", b"MASTER", mname.as_bytes()], rpc_timeout)
                            .await
                            .ok()
                            .and_then(|r| parse_peer_master_reply(&r))
                    } else {
                        None
                    };
                    (ping_ok, master_info)
                }
                Err(_) => (false, None),
            };
            let mut event: Option<(&'static str, String)> = None;
            let mut switch_event: Option<String> = None;
            let mut dirty = false;
            {
                let mut inner = s.inner.lock();
                if let Some(m) = inner.masters.get_mut(&mname) {
                    let down_after = Duration::from_millis(m.down_after_ms);
                    let (mn, mi, mp) = (m.name.clone(), m.ip.clone(), m.port);
                    let now = Instant::now();
                    if let Some(peer) = m.sentinels.get_mut(&key) {
                        peer.last_ping_sent = now;
                        if ok {
                            peer.last_ok_ping_reply = now;
                            peer.last_ping_reply = now;
                            if peer.s_down {
                                peer.s_down = false;
                                peer.s_down_since = None;
                                event = Some((
                                    "-sdown",
                                    format!(
                                        "sentinel {} {} {} @ {mn} {mi} {mp}",
                                        peer.name, peer.ip, peer.port
                                    ),
                                ));
                            }
                        } else if !peer.s_down
                            && now.duration_since(peer.last_ok_ping_reply) >= down_after
                        {
                            peer.s_down = true;
                            peer.s_down_since = Some(now);
                            event = Some((
                                "+sdown",
                                format!(
                                    "sentinel {} {} {} @ {mn} {mi} {mp}",
                                    peer.name, peer.ip, peer.port
                                ),
                            ));
                        }
                    }
                    if let Some((pm_ip, pm_port, pm_epoch)) = peer_master {
                        if pm_port > 0 && pm_epoch > m.config_epoch {
                            if let Some(ev) =
                                apply_higher_epoch_master_locked(m, &pm_ip, pm_port, pm_epoch, now)
                            {
                                switch_event = Some(ev);
                            }
                            dirty = true;
                        }
                    }
                }
            }
            if let Some((ch, msg)) = event {
                s.publish_event(ch, msg);
            }
            if let Some(ev) = switch_event {
                s.publish_event("+switch-master", ev);
            }
            if dirty {
                s.flush_config_best_effort();
            }
        }));
    }
    for h in handles {
        let _ = h.await;
    }
}

async fn check_odown(sentinel: &Arc<Sentinel>, snap: &MasterSnapshot, rpc_timeout: Duration) {
    let mut handles = Vec::with_capacity(snap.peers.len());
    for (_, sip, sport) in snap.peers.clone() {
        let pass = sentinel.requirepass.clone();
        let mip = snap.ip.clone();
        let mport = snap.port.to_string();
        let epoch = snap.current_epoch.to_string();
        handles.push(tokio::spawn(async move {
            let Ok(mut client) =
                RespClient::connect(&sip, sport, None, pass.as_deref(), rpc_timeout).await
            else {
                return false;
            };
            match client
                .command(
                    &[
                        b"SENTINEL",
                        b"IS-MASTER-DOWN-BY-ADDR",
                        mip.as_bytes(),
                        mport.as_bytes(),
                        epoch.as_bytes(),
                        b"*",
                    ],
                    rpc_timeout,
                )
                .await
            {
                Ok(Resp::Array(items)) => matches!(items.first(), Some(Resp::Integer(1))),
                _ => false,
            }
        }));
    }

    let mut votes: u32 = 1; // self agrees master is s_down
    for h in handles {
        if matches!(h.await, Ok(true)) {
            votes += 1;
        }
    }

    let mut event: Option<(&'static str, String)> = None;
    {
        let mut inner = sentinel.inner.lock();
        if let Some(m) = inner.masters.get_mut(&snap.name) {
            if m.ip == snap.ip && m.port == snap.port && m.s_down {
                if votes >= m.quorum {
                    if !m.o_down {
                        m.o_down = true;
                        m.o_down_since = Some(Instant::now());
                        event = Some((
                            "+odown",
                            format!("master {} {} {} #{}/{}", m.name, m.ip, m.port, m.quorum, votes),
                        ));
                    }
                } else if m.o_down {
                    m.o_down = false;
                    m.o_down_since = None;
                    event = Some((
                        "-odown",
                        format!("master {} {} {}", m.name, m.ip, m.port),
                    ));
                }
            }
        }
    }
    if let Some((ch, msg)) = event {
        sentinel.publish_event(ch, msg);
    }
}

async fn attempt_failover(sentinel: &Arc<Sentinel>, master_name: &str, rpc_timeout: Duration) {
    // Small randomized jitter on automatic failover reduces split-vote races across peers.
    let is_manual = {
        let inner = sentinel.inner.lock();
        inner
            .masters
            .get(master_name)
            .is_some_and(|m| m.manual_failover_requested)
    };
    if !is_manual {
        let jitter_ms = u64::from(rand::random::<u8>() % 120);
        tokio::time::sleep(Duration::from_millis(jitter_ms)).await;
    }

    // 1. Begin election: increment current_epoch and vote for self.
    let election_ctx = {
        let mut inner = sentinel.inner.lock();
        let next_epoch = inner.current_epoch + 1;
        let Some(m) = inner.masters.get_mut(master_name) else {
            return;
        };
        if (!m.o_down && !m.manual_failover_requested)
            || m.failover_state != FailoverState::None
            || (!m.manual_failover_requested
                && m.next_election_after.is_some_and(|t| Instant::now() < t))
        {
            return;
        }
        let was_manual = m.manual_failover_requested;
        m.failover_state = FailoverState::WaitStart;
        m.failover_epoch = next_epoch;
        m.failover_start_time = Some(Instant::now());
        m.leader = Some(sentinel.myid.clone());
        m.leader_epoch = next_epoch;
        let peers: Vec<(String, String, u16)> = m
            .sentinels
            .iter()
            .map(|(k, p)| (k.clone(), p.ip.clone(), p.port))
            .collect();
        let quorum = m.quorum as usize;
        let old_ip = m.ip.clone();
        let old_port = m.port;
        inner.current_epoch = next_epoch;
        (next_epoch, was_manual, peers, quorum, old_ip, old_port)
    };

    let (epoch, was_manual, peers, quorum, old_ip, old_port) = election_ctx;
    sentinel.publish_event("+new-epoch", epoch.to_string());
    sentinel.publish_event(
        "+try-failover",
        format!("master {master_name} {old_ip} {old_port}"),
    );
    sentinel.publish_event("+vote-for-leader", format!("{} {epoch}", sentinel.myid));
    sentinel.flush_config_best_effort();

    // 2. Request votes from all known peer Sentinels.
    let total_sentinels = 1 + peers.len();
    let majority = (total_sentinels / 2) + 1;
    let required_votes = if was_manual {
        majority
    } else {
        quorum.max(majority)
    };

    let mut handles = Vec::with_capacity(peers.len());
    for (peer_key, sip, sport) in peers {
        let pass = sentinel.requirepass.clone();
        let mip = old_ip.clone();
        let mport = old_port.to_string();
        let ep = epoch.to_string();
        let myid = sentinel.myid.clone();
        handles.push(tokio::spawn(async move {
            let Ok(mut client) =
                RespClient::connect(&sip, sport, None, pass.as_deref(), rpc_timeout).await
            else {
                return (peer_key, None);
            };
            let reply = client
                .command(
                    &[
                        b"SENTINEL",
                        b"IS-MASTER-DOWN-BY-ADDR",
                        mip.as_bytes(),
                        mport.as_bytes(),
                        ep.as_bytes(),
                        myid.as_bytes(),
                    ],
                    rpc_timeout,
                )
                .await;
            match reply {
                Ok(Resp::Array(items)) if items.len() >= 3 => {
                    let leader = match &items[1] {
                        Resp::Bulk(b) => String::from_utf8_lossy(b).into_owned(),
                        _ => "*".to_string(),
                    };
                    let voted_epoch = match items[2] {
                        Resp::Integer(n) if n >= 0 => n as u64,
                        _ => 0,
                    };
                    (peer_key, Some((leader, voted_epoch)))
                }
                _ => (peer_key, None),
            }
        }));
    }

    let mut votes: usize = 1; // self vote
    for h in handles {
        if let Ok((peer_key, Some((leader, voted_epoch)))) = h.await {
            if leader == sentinel.myid && voted_epoch == epoch {
                votes += 1;
            }
            let mut inner = sentinel.inner.lock();
            if let Some(m) = inner.masters.get_mut(master_name) {
                if let Some(peer) = m.sentinels.get_mut(&peer_key) {
                    peer.voted_leader = Some(leader);
                    peer.voted_leader_epoch = voted_epoch;
                }
            }
        }
    }

    if votes < required_votes {
        let backoff_ms = 1000 + u64::from(rand::random::<u8>()) * 2;
        let mut inner = sentinel.inner.lock();
        if let Some(m) = inner.masters.get_mut(master_name) {
            if m.failover_epoch == epoch {
                m.failover_state = FailoverState::None;
                m.manual_failover_requested = false;
                m.next_election_after = Some(Instant::now() + Duration::from_millis(backoff_ms));
            }
        }
        return;
    }

    // 3. Won election! Select best eligible replica.
    sentinel.publish_event(
        "+elected-leader",
        format!("master {master_name} {old_ip} {old_port}"),
    );
    let (auth_user, auth_pass, parallel_syncs, quorum_lease, lease_quorum, lease_ms, candidates) = {
        let mut inner = sentinel.inner.lock();
        let Some(m) = inner.masters.get_mut(master_name) else {
            return;
        };
        if m.ip != old_ip || m.port != old_port {
            m.failover_state = FailoverState::None;
            m.manual_failover_requested = false;
            return;
        }
        m.failover_state = FailoverState::SelectSlave;
        let list: Vec<(String, String, u16)> = m
            .replicas
            .iter()
            .filter(|(_, r)| !r.s_down && r.slave_priority > 0)
            .map(|(k, r)| (k.clone(), r.ip.clone(), r.port))
            .collect();
        let total_wardens = 1 + m.sentinels.len();
        let majority = (total_wardens / 2 + 1) as u32;
        let lease_quorum = m.quorum.max(majority);
        let lease_ms = compute_warden_lease_ms(m.down_after_ms);
        (
            m.auth_user.clone(),
            m.auth_pass.clone(),
            m.parallel_syncs.max(1) as usize,
            m.quorum_lease,
            lease_quorum,
            lease_ms,
            list,
        )
    };
    if quorum_lease {
        // Best-effort active fence of the old primary at the newly elected
        // epoch. Runs asynchronously so an unreachable/blackholed old primary
        // adds zero latency to failover, while a reachable old primary (e.g.
        // manual failover or partial recovery) stops accepting writes right away.
        let fence_ip = old_ip.clone();
        let fence_port = old_port;
        let fence_user = auth_user.clone();
        let fence_pass = auth_pass.clone();
        let fence_timeout = rpc_timeout.min(Duration::from_millis(400));
        let epoch_s = epoch.to_string();
        tokio::spawn(async move {
            if let Ok(mut old_client) = RespClient::connect(
                &fence_ip,
                fence_port,
                fence_user.as_deref(),
                fence_pass.as_deref(),
                fence_timeout,
            )
            .await
            {
                let _ = old_client
                    .command(
                        &[b"REPLCONF", b"WARDEN-FENCE", epoch_s.as_bytes()],
                        fence_timeout,
                    )
                    .await;
            }
        });
    }
    sentinel.publish_event(
        "+failover-state-select-slave",
        format!("master {master_name} {old_ip} {old_port}"),
    );

    // Refresh INFO on every candidate replica concurrently right now so we pick
    // the replica with the genuinely highest live replication offset.
    let mut refresh_handles = Vec::with_capacity(candidates.len());
    for (key, rip, rport) in &candidates {
        let key = key.clone();
        let rip = rip.clone();
        let rport = *rport;
        let au = auth_user.clone();
        let ap = auth_pass.clone();
        refresh_handles.push(tokio::spawn(async move {
            let Ok(mut client) =
                RespClient::connect(&rip, rport, au.as_deref(), ap.as_deref(), rpc_timeout).await
            else {
                return (key, None);
            };
            match client.command(&[b"INFO"], rpc_timeout).await {
                Ok(Resp::Bulk(body)) => {
                    let parsed = parse_info(&String::from_utf8_lossy(&body));
                    (key, Some(parsed))
                }
                _ => (key, None),
            }
        }));
    }

    let mut live_candidates: Vec<(String, String, u16, u32, u64, String)> = Vec::new();
    for h in refresh_handles {
        if let Ok((key, Some(info))) = h.await {
            let mut inner = sentinel.inner.lock();
            if let Some(m) = inner.masters.get_mut(master_name) {
                if let Some(r) = m.replicas.get_mut(&key) {
                    if let Some(rid) = info.run_id {
                        r.runid = rid;
                    }
                    if let Some(prio) = info.slave_priority {
                        r.slave_priority = prio;
                    }
                    if let Some(off) = info.slave_repl_offset.or(info.master_repl_offset) {
                        r.slave_repl_offset = off;
                    }
                    if r.slave_priority > 0 && (r.ip != old_ip || r.port != old_port) {
                        live_candidates.push((
                            key,
                            r.ip.clone(),
                            r.port,
                            r.slave_priority,
                            r.slave_repl_offset,
                            r.runid.clone(),
                        ));
                    }
                }
            }
        }
    }

    // Exact Redis Sentinel replica ordering:
    // 1. Lowest slave_priority
    // 2. Highest slave_repl_offset
    // 3. Lexicographically smallest runid, then (ip, port)
    sort_replica_candidates(&mut live_candidates);

    let Some((chosen_key, new_ip, new_port, _, _, chosen_runid)) = live_candidates.into_iter().next()
    else {
        sentinel.publish_event(
            "-failover-abort-no-good-slave",
            format!("master {master_name} {old_ip} {old_port}"),
        );
        let mut inner = sentinel.inner.lock();
        if let Some(m) = inner.masters.get_mut(master_name) {
            m.failover_state = FailoverState::None;
            m.manual_failover_requested = false;
            m.next_election_after = Some(Instant::now() + Duration::from_millis(300));
        }
        return;
    };

    sentinel.publish_event(
        "+selected-slave",
        format!("slave {chosen_key} {new_ip} {new_port} @ {master_name} {old_ip} {old_port}"),
    );

    // 4. Promote chosen replica via REPLICAOF NO ONE and wait for role:master.
    {
        let mut inner = sentinel.inner.lock();
        if let Some(m) = inner.masters.get_mut(master_name) {
            m.failover_state = FailoverState::SendSlaveofNoone;
        }
    }
    sentinel.publish_event(
        "+failover-state-send-slaveof-noone",
        format!("slave {chosen_key} {new_ip} {new_port} @ {master_name} {old_ip} {old_port}"),
    );

    let promote_res = async {
        let mut client = RespClient::connect(
            &new_ip,
            new_port,
            auth_user.as_deref(),
            auth_pass.as_deref(),
            rpc_timeout,
        )
        .await?;
        match client
            .command(&[b"REPLICAOF", b"NO", b"ONE"], rpc_timeout)
            .await?
        {
            Resp::Simple(s) if s.eq_ignore_ascii_case(b"OK") => {}
            other => bail!("REPLICAOF NO ONE failed: {other:?}"),
        }

        {
            let mut inner = sentinel.inner.lock();
            if let Some(m) = inner.masters.get_mut(master_name) {
                m.failover_state = FailoverState::WaitPromotion;
            }
        }
        sentinel.publish_event(
            "+failover-state-wait-promotion",
            format!("slave {chosen_key} {new_ip} {new_port} @ {master_name} {old_ip} {old_port}"),
        );

        let deadline = Instant::now() + Duration::from_secs(5);
        loop {
            if let Ok(Resp::Bulk(body)) = client.command(&[b"INFO"], rpc_timeout).await {
                let parsed = parse_info(&String::from_utf8_lossy(&body));
                if parsed.role.as_deref() == Some("master") {
                    if quorum_lease {
                        let epoch_s = epoch.to_string();
                        let quorum_s = lease_quorum.to_string();
                        let lease_s = lease_ms.to_string();
                        let _ = client
                            .command(
                                &[
                                    b"REPLCONF",
                                    b"WARDEN-LEASE",
                                    sentinel.myid.as_bytes(),
                                    epoch_s.as_bytes(),
                                    quorum_s.as_bytes(),
                                    lease_s.as_bytes(),
                                ],
                                rpc_timeout,
                            )
                            .await;
                    }
                    return Ok::<Option<String>, anyhow::Error>(parsed.run_id);
                }
            }
            if Instant::now() >= deadline {
                bail!("timed out waiting for promoted replica to report role:master");
            }
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
    }
    .await;

    let promoted_runid = match promote_res {
        Ok(rid) => rid.unwrap_or(chosen_runid),
        Err(err) => {
            tracing::warn!(%err, master = master_name, "failover promotion failed");
            let mut inner = sentinel.inner.lock();
            if let Some(m) = inner.masters.get_mut(master_name) {
                m.failover_state = FailoverState::None;
                m.manual_failover_requested = false;
                m.next_election_after = Some(Instant::now() + Duration::from_millis(300));
            }
            return;
        }
    };

    sentinel.publish_event(
        "+promoted-slave",
        format!("slave {chosen_key} {new_ip} {new_port} @ {master_name} {old_ip} {old_port}"),
    );

    // 5. Reconfigure remaining replicas in batches of `parallel_syncs`.
    let remaining_replicas: Vec<(String, String, u16)> = {
        let mut inner = sentinel.inner.lock();
        let Some(m) = inner.masters.get_mut(master_name) else {
            return;
        };
        m.failover_state = FailoverState::ReconfSlaves;
        m.replicas
            .iter()
            .filter(|(k, r)| k.as_str() != chosen_key.as_str() && !r.s_down)
            .map(|(k, r)| (k.clone(), r.ip.clone(), r.port))
            .collect()
    };
    sentinel.publish_event(
        "+failover-state-reconf-slaves",
        format!("master {master_name} {old_ip} {old_port}"),
    );

    for batch in remaining_replicas.chunks(parallel_syncs) {
        let mut batch_handles = Vec::with_capacity(batch.len());
        for (rkey, rip, rport) in batch {
            let s = Arc::clone(sentinel);
            let mname = master_name.to_string();
            let rkey = rkey.clone();
            let rip = rip.clone();
            let rport = *rport;
            let new_ip = new_ip.clone();
            let old_ip = old_ip.clone();
            let au = auth_user.clone();
            let ap = auth_pass.clone();
            batch_handles.push(tokio::spawn(async move {
                reconfigure_replica(
                    &s,
                    &mname,
                    &rkey,
                    &rip,
                    rport,
                    &old_ip,
                    old_port,
                    &new_ip,
                    new_port,
                    au.as_deref(),
                    ap.as_deref(),
                    rpc_timeout,
                )
                .await;
            }));
        }
        for h in batch_handles {
            let _ = h.await;
        }
    }

    // 6. Commit new master configuration, persist sentinel.conf, emit +switch-master,
    //    and broadcast updated __sentinel__:hello to all peers!
    {
        let mut inner = sentinel.inner.lock();
        let Some(m) = inner.masters.get_mut(master_name) else {
            return;
        };
        m.failover_state = FailoverState::UpdateConfig;
        let now = Instant::now();
        m.replicas.remove(&chosen_key);
        for r in m.replicas.values_mut() {
            r.reconf_sent = false;
            r.reconf_inprog = false;
            r.reconf_done = false;
        }
        let old_key = format!("{old_ip}:{old_port}");
        let mut demoted = ReplicaState::new(old_ip.clone(), old_port, new_ip.clone(), new_port);
        demoted.s_down = !was_manual;
        if demoted.s_down {
            demoted.s_down_since = Some(now);
        }
        demoted.role_reported = "master".to_string();
        m.replicas.insert(old_key, demoted);

        m.ip = new_ip.clone();
        m.port = new_port;
        m.runid = promoted_runid;
        m.config_epoch = epoch;
        m.s_down = false;
        m.s_down_since = None;
        m.o_down = false;
        m.o_down_since = None;
        m.manual_failover_requested = false;
        m.next_election_after = None;
        m.last_ok_ping_reply = now;
        m.last_ping_reply = now;
        m.role_reported = "master".to_string();
        m.role_reported_time = now;
        m.failover_state = FailoverState::None;
    }

    // If this was a manual failover (old primary still alive), immediately demote it.
    if was_manual {
        if let Ok(mut old_client) = RespClient::connect(
            &old_ip,
            old_port,
            auth_user.as_deref(),
            auth_pass.as_deref(),
            rpc_timeout,
        )
        .await
        {
            if let Some(pass) = &auth_pass {
                let _ = old_client
                    .command(
                        &[b"CONFIG", b"SET", b"masterauth", pass.as_bytes()],
                        rpc_timeout,
                    )
                    .await;
            }
            let port_str = new_port.to_string();
            let _ = old_client
                .command(
                    &[b"REPLICAOF", new_ip.as_bytes(), port_str.as_bytes()],
                    rpc_timeout,
                )
                .await;
        }
    }

    sentinel.flush_config_best_effort();
    sentinel.publish_event(
        "+failover-end",
        format!("master {master_name} {old_ip} {old_port}"),
    );
    sentinel.publish_event(
        "+switch-master",
        format!("{master_name} {old_ip} {old_port} {new_ip} {new_port}"),
    );

    // Immediately broadcast updated __sentinel__:hello on the new primary and all replicas
    // so peer Sentinels learn the higher-epoch switchover right away.
    if let Some(payload) = format_hello_payload(sentinel, master_name) {
        let mut targets = vec![(new_ip.clone(), new_port)];
        for (_, rip, rport) in &remaining_replicas {
            targets.push((rip.clone(), *rport));
        }
        for (tip, tport) in targets {
            if let Ok(mut client) = RespClient::connect(
                &tip,
                tport,
                auth_user.as_deref(),
                auth_pass.as_deref(),
                rpc_timeout,
            )
            .await
            {
                let _ = client
                    .command(
                        &[b"PUBLISH", HELLO_CHANNEL.as_bytes(), payload.as_bytes()],
                        rpc_timeout,
                    )
                    .await;
            }
        }
    }
}

fn sort_replica_candidates(candidates: &mut [(String, String, u16, u32, u64, String)]) {
    candidates.sort_by(|a, b| {
        a.3.cmp(&b.3)
            .then_with(|| b.4.cmp(&a.4))
            .then_with(|| a.5.cmp(&b.5))
            .then_with(|| a.1.cmp(&b.1))
            .then_with(|| a.2.cmp(&b.2))
    });
}

#[allow(clippy::too_many_arguments)]
async fn reconfigure_replica(
    sentinel: &Sentinel,
    master_name: &str,
    rkey: &str,
    rip: &str,
    rport: u16,
    old_ip: &str,
    old_port: u16,
    new_ip: &str,
    new_port: u16,
    auth_user: Option<&str>,
    auth_pass: Option<&str>,
    rpc_timeout: Duration,
) {
    let Ok(mut client) =
        RespClient::connect(rip, rport, auth_user, auth_pass, rpc_timeout).await
    else {
        return;
    };
    if let Some(pass) = auth_pass {
        let _ = client
            .command(
                &[b"CONFIG", b"SET", b"masterauth", pass.as_bytes()],
                rpc_timeout,
            )
            .await;
    }
    let port_str = new_port.to_string();
    if client
        .command(
            &[b"REPLICAOF", new_ip.as_bytes(), port_str.as_bytes()],
            rpc_timeout,
        )
        .await
        .is_err()
    {
        return;
    }

    {
        let mut inner = sentinel.inner.lock();
        if let Some(m) = inner.masters.get_mut(master_name) {
            if let Some(r) = m.replicas.get_mut(rkey) {
                r.reconf_sent = true;
            }
        }
    }
    sentinel.publish_event(
        "+slave-reconf-sent",
        format!("slave {rkey} {rip} {rport} @ {master_name} {old_ip} {old_port}"),
    );

    {
        let mut inner = sentinel.inner.lock();
        if let Some(m) = inner.masters.get_mut(master_name) {
            if let Some(r) = m.replicas.get_mut(rkey) {
                r.reconf_sent = false;
                r.reconf_inprog = true;
            }
        }
    }
    sentinel.publish_event(
        "+slave-reconf-inprog",
        format!("slave {rkey} {rip} {rport} @ {master_name} {old_ip} {old_port}"),
    );

    let deadline = Instant::now() + Duration::from_secs(2);
    loop {
        if let Ok(Resp::Bulk(body)) = client.command(&[b"INFO"], rpc_timeout).await {
            let parsed = parse_info(&String::from_utf8_lossy(&body));
            if parsed.role.as_deref() == Some("slave")
                && parsed.master_host.as_deref() == Some(new_ip)
                && parsed.master_port == Some(new_port)
                && parsed.master_link_status.as_deref() == Some("up")
            {
                break;
            }
        }
        if Instant::now() >= deadline {
            break;
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
    }

    {
        let mut inner = sentinel.inner.lock();
        if let Some(m) = inner.masters.get_mut(master_name) {
            if let Some(r) = m.replicas.get_mut(rkey) {
                r.reconf_inprog = false;
                r.reconf_done = true;
                r.master_host = new_ip.to_string();
                r.master_port = new_port;
                r.master_link_status = "ok".to_string();
            }
        }
    }
    sentinel.publish_event(
        "+slave-reconf-done",
        format!("slave {rkey} {rip} {rport} @ {master_name} {old_ip} {old_port}"),
    );
}

// ---------------------------------------------------------------------------
// Unit Tests
// ---------------------------------------------------------------------------

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn parse_and_rewrite_sentinel_conf_round_trip() {
        let raw = r#"
# Redis Sentinel configuration
bind 127.0.0.1
port 26380
dir "/tmp/sentinel-work"
requirepass "top secret"
sentinel myid 0123456789abcdef0123456789abcdef01234567
sentinel announce-ip 10.0.0.5
sentinel announce-port 26381
sentinel monitor mymaster 127.0.0.1 6379 2
sentinel down-after-milliseconds mymaster 5000
sentinel failover-timeout mymaster 60000
sentinel parallel-syncs mymaster 2
sentinel auth-user mymaster default
sentinel auth-pass mymaster "p@ss word"
sentinel config-epoch mymaster 3
sentinel leader-epoch mymaster 4
sentinel known-replica mymaster 127.0.0.1 6380
sentinel known-sentinel mymaster 127.0.0.1 26381 abcdef0123456789abcdef0123456789abcdef01
sentinel current-epoch 5
"#;
        let parsed = parse_sentinel_conf_str("sentinel.conf", raw).unwrap();
        assert_eq!(parsed.bind, "127.0.0.1");
        assert_eq!(parsed.port, 26380);
        assert_eq!(parsed.dir, Some(PathBuf::from("/tmp/sentinel-work")));
        assert_eq!(parsed.requirepass.as_deref(), Some("top secret"));
        assert_eq!(parsed.myid, "0123456789abcdef0123456789abcdef01234567");
        assert_eq!(parsed.announce_ip.as_deref(), Some("10.0.0.5"));
        assert_eq!(parsed.announce_port, Some(26381));
        assert_eq!(parsed.current_epoch, 5);
        assert_eq!(parsed.masters.len(), 1);
        let m = &parsed.masters[0];
        assert_eq!(m.name, "mymaster");
        assert_eq!(m.ip, "127.0.0.1");
        assert_eq!(m.port, 6379);
        assert_eq!(m.quorum, 2);
        assert_eq!(m.down_after_ms, 5000);
        assert_eq!(m.failover_timeout_ms, 60000);
        assert_eq!(m.parallel_syncs, 2);
        assert_eq!(m.auth_user.as_deref(), Some("default"));
        assert_eq!(m.auth_pass.as_deref(), Some("p@ss word"));
        assert_eq!(m.config_epoch, 3);
        assert_eq!(m.leader_epoch, 4);
        assert_eq!(m.known_replicas, vec![("127.0.0.1".to_string(), 6380)]);
        assert_eq!(
            m.known_sentinels,
            vec![(
                "127.0.0.1".to_string(),
                26381,
                "abcdef0123456789abcdef0123456789abcdef01".to_string()
            )]
        );

        let dir = std::env::temp_dir().join(format!(
            "cachyon-sentinel-unit-{}-{}",
            std::process::id(),
            rand::random::<u32>()
        ));
        std::fs::create_dir_all(&dir).unwrap();
        let conf_path = dir.join("sentinel.conf");
        write_sentinel_conf(&conf_path, &parsed).unwrap();
        let reloaded = parse_sentinel_conf(&conf_path).unwrap();
        assert_eq!(reloaded.bind, parsed.bind);
        assert_eq!(reloaded.port, parsed.port);
        assert_eq!(reloaded.dir, parsed.dir);
        assert_eq!(reloaded.requirepass, parsed.requirepass);
        assert_eq!(reloaded.myid, parsed.myid);
        assert_eq!(reloaded.announce_ip, parsed.announce_ip);
        assert_eq!(reloaded.announce_port, parsed.announce_port);
        assert_eq!(reloaded.current_epoch, parsed.current_epoch);
        assert_eq!(reloaded.masters, parsed.masters);
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn auto_generates_valid_myid_when_omitted() {
        let cfg = parse_sentinel_conf_str("empty.conf", "port 26379\n").unwrap();
        assert_eq!(cfg.myid.len(), 40);
        assert!(cfg.myid.bytes().all(|b| b.is_ascii_hexdigit()));
    }

    #[test]
    fn parses_info_replication_output() {
        let sample = "\
# Server\r\n\
run_id:aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa\r\n\
# Replication\r\n\
role:master\r\n\
connected_slaves:2\r\n\
slave0:ip=127.0.0.1,port=6380,state=online,offset=1024,lag=0\r\n\
slave1:ip=127.0.0.1,port=6381,state=online,offset=2048,lag=1\r\n\
master_repl_offset:2048\r\n";
        let info = parse_info(sample);
        assert_eq!(
            info.run_id.as_deref(),
            Some("aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa")
        );
        assert_eq!(info.role.as_deref(), Some("master"));
        assert_eq!(info.master_repl_offset, Some(2048));
        assert_eq!(info.slaves.len(), 2);
        assert_eq!(info.slaves[0].port, 6380);
        assert_eq!(info.slaves[0].offset, 1024);
        assert_eq!(info.slaves[1].port, 6381);
        assert_eq!(info.slaves[1].offset, 2048);
    }

    #[test]
    fn replica_selection_prefers_priority_then_highest_offset_then_runid() {
        let mut cands = vec![
            (
                "127.0.0.1:6381".to_string(),
                "127.0.0.1".to_string(),
                6381,
                100,
                500,
                "bbbb".to_string(),
            ),
            (
                "127.0.0.1:6382".to_string(),
                "127.0.0.1".to_string(),
                6382,
                100,
                900,
                "cccc".to_string(),
            ),
            (
                "127.0.0.1:6383".to_string(),
                "127.0.0.1".to_string(),
                6383,
                100,
                900,
                "aaaa".to_string(),
            ),
            (
                "127.0.0.1:6384".to_string(),
                "127.0.0.1".to_string(),
                6384,
                50,
                100,
                "zzzz".to_string(),
            ),
        ];
        sort_replica_candidates(&mut cands);
        // Priority 50 beats priority 100 even with lower offset.
        assert_eq!(cands[0].2, 6384);
        // Among priority 100, offset 900 beats offset 500, and runid "aaaa" beats "cccc".
        assert_eq!(cands[1].2, 6383);
        assert_eq!(cands[2].2, 6382);
        assert_eq!(cands[3].2, 6381);
    }
}
