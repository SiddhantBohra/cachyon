use anyhow::{bail, Context, Result};
use cachyon::cluster::{ClusterConfig, DEFAULT_CONFIG_FILE, DEFAULT_NODE_TIMEOUT_MS};
use cachyon::commands::config::apply_slowlog_settings;
use cachyon::config_file::{self, parse_memory_bytes, FileConfig, MAX_SHARDS};
use cachyon::diagnostics::DebugCommand;
use cachyon::engine::Engine;
use cachyon::journal::{Journal, DEFAULT_SNAPSHOT_THRESHOLD};
use cachyon::metrics;
use cachyon::persist::FsyncPolicy;
use cachyon::rdb;
use cachyon::scripting;
use cachyon::warden::{self, WardenConfig};
use cachyon::server::{self, Listeners, Options};
use cachyon::store::{now_ms, EvictionPolicy, Store};
use cachyon::tls::{self, ClientAuth, TlsConfig};
use mimalloc::MiMalloc;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::Duration;
use tokio::net::TcpListener;

#[global_allocator]
static GLOBAL: MiMalloc = MiMalloc;

const USAGE: &str = "\
Usage: cachyon [PATH/TO/cachyon.conf] [--config PATH]
               [--bind ADDR] [--port PORT] [--shards N] [--maxclients N]
               [--requirepass PASSWORD] [--aclfile PATH]
               [--replicaof HOST PORT] [--masterauth PASSWORD]
               [--enable-debug-command no|local|yes]
               [--tls-port PORT --tls-cert-file PATH --tls-key-file PATH
                 [--tls-ca-cert-file PATH] [--tls-auth-clients yes|optional|no]]
               [--tls-replication yes|no]
               [--cluster-enabled yes|no [--cluster-config-file PATH]
                 [--cluster-node-timeout MS] [--cluster-port PORT]
                 [--cluster-announce-ip IP] [--cluster-announce-port PORT]
                 [--cluster-announce-bus-port PORT]
                 [--cluster-require-full-coverage yes|no]]
               [--dir PATH [--dbfilename NAME] [--appendonly yes|no]
                 [--appendfsync always|everysec] [--snapshot-threshold SIZE]]
               [--rdb-import PATH] [--export-rdb PATH]
               [--maxmemory SIZE] [--maxmemory-policy POLICY]
               [--metrics-port PORT [--metrics-bind ADDR]]
       cachyon --warden [PATH/TO/warden.conf] [--port PORT] [--bind ADDR]

  --warden          start Cachyon Warden HA monitoring/failover mode (Redis
                    Sentinel-compatible; `--sentinel` accepted as alias,
                    default port 26379)

  PATH/TO/cachyon.conf, --config PATH
                    load configuration from a Redis-style config file; any CLI
                    flags given alongside it override the file's directives
  --bind ADDR       address to listen on (default 127.0.0.1)
  --port PORT       plaintext TCP port (default 6379; set to 0 alongside
                    --tls-port to disable plaintext for TLS-only mode)
  --shards N        number of shards, 1 to 1024 (default: 16 per CPU core, up to 256)
  --maxclients N    most clients connected at once (default 10000)
  --requirepass PASSWORD
                    the password of the default user: a client must AUTH
                    with it before anything else (default: none)
  --aclfile PATH    the file ACL SAVE writes the users to and ACL LOAD reads
                    them from; read at startup if it exists
  --replicaof HOST PORT
                    start as a replica of the primary at HOST:PORT
  --masterauth PASSWORD
                    password used to authenticate with the primary
  --tls-replication yes|no
                    use TLS for outbound replication connections (requires
                    --tls-ca-cert-file; default: no)
  --enable-debug-command no|local|yes
                    who may send DEBUG: nobody (default), connections from
                    this machine, or everybody

Metrics (off unless --metrics-port is non-zero):
  --metrics-port PORT
                    HTTP port for Prometheus /metrics, /healthz and /readyz
                    (default: 0 = disabled)
  --metrics-bind ADDR
                    address for the metrics HTTP endpoint (default: --bind)

TLS (off unless --tls-port is given and non-zero):
  --tls-port PORT   port to listen on for TLS connections (default: disabled;
                    0 disables TLS)
  --tls-cert-file PATH
                    PEM certificate chain for the server (required with --tls-port)
  --tls-key-file PATH
                    PEM private key for the server, PKCS#8/RSA/EC (required with
                    --tls-port)
  --tls-ca-cert-file PATH
                    PEM CA certificate bundle for verifying client certificates
                    (optional; required when --tls-auth-clients is yes or optional)
  --tls-auth-clients yes|optional|no
                    client certificate authentication policy (default: yes when
                    --tls-ca-cert-file is given, otherwise no)

Persistence (off unless --dir or appendonly yes is given):
  --dir PATH        keep data in PATH (created if missing): a write-ahead log
                    of every change, compacted now and then into a snapshot;
                    both are replayed at startup. One server per directory.
                    If PATH contains dump.rdb (or --dbfilename) and no Cachyon
                    snapshot/WAL yet, it is imported automatically at startup.
  --dbfilename NAME filename in --dir to auto-import on a fresh directory
                    (default: dump.rdb; empty string disables auto-import)
  --rdb-import PATH import a Redis .rdb file at startup before listening (if
                    --dir is enabled, snapshots immediately for durability)
  --export-rdb PATH export the loaded dataset (from --dir and/or --rdb-import)
                    to a Redis-compatible .rdb file and exit without listening
  --appendonly yes|no
                    enable or disable write-ahead log persistence
  --appendfsync always|everysec
                    always: reply to a write only once it is fsynced (writes
                    arriving together share one fsync); everysec (default):
                    reply once it is written to the log file, and fsync
                    about once a second, so killing the server loses no
                    acknowledged write, but an OS crash or power failure
                    can lose up to about a second of them
  --snapshot-threshold SIZE
                    compact the log into a snapshot once it reaches SIZE
                    bytes (suffixes k/kb, m/mb, g/gb; default 64m; 0 never compacts)

SIGTERM, SIGINT or a client's SHUTDOWN shuts the server down: it stops
accepting clients, lets each connection finish its running command and send
its replies, flushes and fsyncs the log, then exits. SHUTDOWN also compacts
the log into a snapshot first, unless it is SHUTDOWN NOSAVE; SAVE and BGSAVE
do so at any time.";

struct Config {
    config_file: Option<PathBuf>,
    bind: String,
    port: u16,
    tls_port: Option<u16>,
    tls: Option<TlsConfig>,
    shards: Option<usize>,
    max_clients: usize,
    requirepass: Option<String>,
    aclfile: Option<PathBuf>,
    replicaof: Option<(String, u16)>,
    masterauth: Option<String>,
    tls_replication: bool,
    tls_ca_cert_file: Option<PathBuf>,
    tls_cert_file: Option<PathBuf>,
    tls_key_file: Option<PathBuf>,
    debug_command: DebugCommand,
    dir: Option<PathBuf>,
    dbfilename: String,
    rdb_import: Option<PathBuf>,
    export_rdb: Option<PathBuf>,
    fsync: FsyncPolicy,
    snapshot_threshold: u64,
    maxmemory: Option<u64>,
    maxmemory_policy: Option<EvictionPolicy>,
    lua_time_limit: Option<u64>,
    slowlog_log_slower_than: Option<i64>,
    slowlog_max_len: Option<u64>,
    slowlog_entry_max_argc: Option<u64>,
    slowlog_entry_max_string_len: Option<u64>,
    latency_monitor_threshold: Option<u64>,
    replica_read_only: Option<bool>,
    repl_backlog_size: Option<u64>,
    repl_ping_replica_period: Option<u64>,
    repl_timeout: Option<u64>,
    min_replicas_to_write: Option<u64>,
    min_replicas_max_lag: Option<u64>,
    metrics_port: u16,
    metrics_bind: Option<String>,
    cluster: ClusterConfig,
    tracking_table_max_keys: Option<u64>,
}

fn dir_has_cachyon_state(dir: &Path) -> Result<bool> {
    if !dir.exists() {
        return Ok(false);
    }
    if dir.join("snapshot.resp").exists() {
        return Ok(true);
    }
    for entry in std::fs::read_dir(dir)
        .with_context(|| format!("cannot read directory {}", dir.display()))?
    {
        let entry = entry?;
        if let Some(name) = entry.file_name().to_str() {
            if name.starts_with("wal-") && name.ends_with(".log") {
                return Ok(true);
            }
        }
    }
    Ok(false)
}

fn parse_yes_no_flag(flag: &str, text: &str) -> Result<bool> {
    if text.eq_ignore_ascii_case("yes") {
        Ok(true)
    } else if text.eq_ignore_ascii_case("no") {
        Ok(false)
    } else {
        bail!("{flag} must be yes or no, not '{text}'")
    }
}

fn merge_file_and_cli(file: FileConfig, cli: FileConfig) -> FileConfig {
    FileConfig {
        bind: cli.bind.or(file.bind),
        port: cli.port.or(file.port),
        tls_port: cli.tls_port.or(file.tls_port),
        tls_cert_file: cli.tls_cert_file.or(file.tls_cert_file),
        tls_key_file: cli.tls_key_file.or(file.tls_key_file),
        tls_ca_cert_file: cli.tls_ca_cert_file.or(file.tls_ca_cert_file),
        tls_auth_clients: cli.tls_auth_clients.or(file.tls_auth_clients),
        tls_replication: cli.tls_replication.or(file.tls_replication),
        shards: cli.shards.or(file.shards),
        maxclients: cli.maxclients.or(file.maxclients),
        requirepass: cli.requirepass.or(file.requirepass),
        aclfile: cli.aclfile.or(file.aclfile),
        dir: cli.dir.or(file.dir),
        dbfilename: cli.dbfilename.or(file.dbfilename),
        appendonly: cli.appendonly.or(file.appendonly),
        appendfsync: cli.appendfsync.or(file.appendfsync),
        snapshot_threshold: cli.snapshot_threshold.or(file.snapshot_threshold),
        maxmemory: cli.maxmemory.or(file.maxmemory),
        maxmemory_policy: cli.maxmemory_policy.or(file.maxmemory_policy),
        lua_time_limit: cli.lua_time_limit.or(file.lua_time_limit),
        slowlog_log_slower_than: cli.slowlog_log_slower_than.or(file.slowlog_log_slower_than),
        slowlog_max_len: cli.slowlog_max_len.or(file.slowlog_max_len),
        slowlog_entry_max_argc: cli.slowlog_entry_max_argc.or(file.slowlog_entry_max_argc),
        slowlog_entry_max_string_len: cli
            .slowlog_entry_max_string_len
            .or(file.slowlog_entry_max_string_len),
        latency_monitor_threshold: cli
            .latency_monitor_threshold
            .or(file.latency_monitor_threshold),
        enable_debug_command: cli.enable_debug_command.or(file.enable_debug_command),
        replicaof: cli.replicaof.or(file.replicaof),
        masterauth: cli.masterauth.or(file.masterauth),
        replica_read_only: cli.replica_read_only.or(file.replica_read_only),
        repl_backlog_size: cli.repl_backlog_size.or(file.repl_backlog_size),
        repl_ping_replica_period: cli
            .repl_ping_replica_period
            .or(file.repl_ping_replica_period),
        repl_timeout: cli.repl_timeout.or(file.repl_timeout),
        min_replicas_to_write: cli.min_replicas_to_write.or(file.min_replicas_to_write),
        min_replicas_max_lag: cli.min_replicas_max_lag.or(file.min_replicas_max_lag),
        metrics_port: cli.metrics_port.or(file.metrics_port),
        metrics_bind: cli.metrics_bind.or(file.metrics_bind),
        cluster_enabled: cli.cluster_enabled.or(file.cluster_enabled),
        cluster_config_file: cli.cluster_config_file.or(file.cluster_config_file),
        cluster_node_timeout: cli.cluster_node_timeout.or(file.cluster_node_timeout),
        cluster_port: cli.cluster_port.or(file.cluster_port),
        cluster_announce_ip: cli.cluster_announce_ip.or(file.cluster_announce_ip),
        cluster_announce_port: cli.cluster_announce_port.or(file.cluster_announce_port),
        cluster_announce_bus_port: cli
            .cluster_announce_bus_port
            .or(file.cluster_announce_bus_port),
        cluster_replica_no_failover: cli
            .cluster_replica_no_failover
            .or(file.cluster_replica_no_failover),
        cluster_require_full_coverage: cli
            .cluster_require_full_coverage
            .or(file.cluster_require_full_coverage),
        tracking_table_max_keys: cli
            .tracking_table_max_keys
            .or(file.tracking_table_max_keys),
    }
}

enum LaunchMode {
    Server(Box<Config>),
    Warden(WardenConfig),
}

fn parse_warden_args(raw_args: &[String]) -> Result<WardenConfig> {
    let mut config_path: Option<PathBuf> = None;
    let mut cli_port: Option<u16> = None;
    let mut cli_bind: Option<String> = None;
    let mut cli_dir: Option<PathBuf> = None;
    let mut cli_requirepass: Option<String> = None;

    let mut iter = raw_args.iter().peekable();
    while let Some(arg) = iter.next() {
        match arg.as_str() {
            "--warden" | "--sentinel" => {}
            "-h" | "--help" => {
                println!("{USAGE}");
                std::process::exit(0);
            }
            "--config" => {
                if config_path.is_some() {
                    bail!("configuration file specified more than once");
                }
                let p = iter.next().context("--config needs a value")?;
                config_path = Some(PathBuf::from(p));
            }
            "--port" => {
                let v = iter.next().context("--port needs a value")?;
                cli_port = Some(v.parse().context("invalid --port")?);
            }
            "--bind" => {
                let v = iter.next().context("--bind needs a value")?;
                cli_bind = Some(v.clone());
            }
            "--dir" => {
                let v = iter.next().context("--dir needs a value")?;
                cli_dir = Some(PathBuf::from(v));
            }
            "--requirepass" => {
                let v = iter.next().context("--requirepass needs a value")?;
                cli_requirepass = if v.is_empty() { None } else { Some(v.clone()) };
            }
            other if !other.starts_with('-') => {
                if config_path.is_some() {
                    bail!("configuration file specified more than once ('{other}')");
                }
                config_path = Some(PathBuf::from(other));
            }
            other => bail!("unknown warden argument '{other}'\n{USAGE}"),
        }
    }

    let mut cfg = match config_path {
        Some(path) => warden::parse_warden_conf(&path)?,
        None => WardenConfig::default(),
    };
    if let Some(port) = cli_port {
        cfg.port = port;
    }
    if let Some(bind) = cli_bind {
        cfg.bind = bind;
    }
    if let Some(dir) = cli_dir {
        cfg.dir = Some(dir);
    }
    if let Some(pass) = cli_requirepass {
        cfg.requirepass = Some(pass);
    }
    Ok(cfg)
}

fn parse_args() -> Result<LaunchMode> {
    let raw_args: Vec<String> = std::env::args().skip(1).collect();
    if raw_args.iter().any(|a| a == "--warden" || a == "--sentinel") {
        return Ok(LaunchMode::Warden(parse_warden_args(&raw_args)?));
    }
    let mut config_path: Option<PathBuf> = None;
    let mut cli = FileConfig::default();
    let mut cli_needs_dir: Option<&'static str> = None;
    let mut cli_needs_tls_port: Option<&'static str> = None;
    let mut cli_dir_given = false;
    let mut cli_appendonly_given = false;
    let mut rdb_import: Option<PathBuf> = None;
    let mut export_rdb: Option<PathBuf> = None;

    let mut args = raw_args.into_iter().peekable();
    // Redis CLI convention: first positional argument not starting with '-'
    // is the configuration file path.
    if let Some(first) = args.peek() {
        if !first.starts_with('-') {
            config_path = Some(PathBuf::from(args.next().unwrap()));
        }
    }
    while let Some(flag) = args.next() {
        let mut value = || args.next().with_context(|| format!("{flag} needs a value"));
        match flag.as_str() {
            "--config" => {
                if config_path.is_some() {
                    bail!("configuration file specified more than once");
                }
                config_path = Some(PathBuf::from(value()?));
            }
            "--bind" => cli.bind = Some(value()?),
            "--port" => cli.port = Some(value()?.parse().context("invalid --port")?),
            "--tls-port" => {
                cli.tls_port = Some(value()?.parse().context("invalid --tls-port")?);
            }
            "--tls-cert-file" => {
                cli_needs_tls_port = Some("--tls-cert-file");
                cli.tls_cert_file = Some(PathBuf::from(value()?));
            }
            "--tls-key-file" => {
                cli_needs_tls_port = Some("--tls-key-file");
                cli.tls_key_file = Some(PathBuf::from(value()?));
            }
            "--tls-ca-cert-file" => {
                cli_needs_tls_port = Some("--tls-ca-cert-file");
                cli.tls_ca_cert_file = Some(PathBuf::from(value()?));
            }
            "--tls-auth-clients" => {
                cli_needs_tls_port = Some("--tls-auth-clients");
                let text = value()?;
                cli.tls_auth_clients =
                    Some(text.parse::<ClientAuth>().map_err(anyhow::Error::msg)?);
            }
            "--shards" => {
                let shards: usize = value()?.parse().context("invalid --shards")?;
                if !(1..=MAX_SHARDS).contains(&shards) {
                    bail!("--shards must be between 1 and {MAX_SHARDS}, not {shards}");
                }
                cli.shards = Some(shards);
            }
            "--maxclients" => {
                let max: usize = value()?.parse().context("invalid --maxclients")?;
                if max == 0 {
                    bail!("--maxclients must be at least 1");
                }
                cli.maxclients = Some(max);
            }
            "--requirepass" => cli.requirepass = Some(value()?),
            "--aclfile" => cli.aclfile = Some(PathBuf::from(value()?)),
            "--replicaof" | "--slaveof" => {
                let host = args.next().with_context(|| format!("{flag} needs HOST PORT"))?;
                let port_str = args.next().with_context(|| format!("{flag} needs HOST PORT"))?;
                if host.eq_ignore_ascii_case("no") && port_str.eq_ignore_ascii_case("one") {
                    cli.replicaof = Some(None);
                } else {
                    let port: u16 = port_str
                        .parse()
                        .with_context(|| format!("invalid {flag} port"))?;
                    cli.replicaof = Some(Some((host, port)));
                }
            }
            "--masterauth" => cli.masterauth = Some(value()?),
            "--replica-read-only" | "--slave-read-only" => {
                cli.replica_read_only = Some(parse_yes_no_flag(&flag, &value()?)?);
            }
            "--repl-backlog-size" => {
                let text = value()?;
                let bytes = parse_memory_bytes(text.as_bytes())
                    .with_context(|| format!("invalid --repl-backlog-size '{text}'"))?;
                if bytes == 0 {
                    bail!("--repl-backlog-size must be at least 1");
                }
                cli.repl_backlog_size = Some(bytes);
            }
            "--repl-ping-replica-period" => {
                let secs: u64 = value()?
                    .parse()
                    .context("invalid --repl-ping-replica-period")?;
                if secs == 0 || secs > u64::from(u32::MAX) {
                    bail!("--repl-ping-replica-period must be between 1 and {}", u32::MAX);
                }
                cli.repl_ping_replica_period = Some(secs);
            }
            "--repl-timeout" => {
                let secs: u64 = value()?.parse().context("invalid --repl-timeout")?;
                if secs == 0 || secs > u64::from(u32::MAX) {
                    bail!("--repl-timeout must be between 1 and {}", u32::MAX);
                }
                cli.repl_timeout = Some(secs);
            }
            "--min-replicas-to-write" => {
                let n: i64 = value()?.parse().context("invalid --min-replicas-to-write")?;
                if n < 0 {
                    bail!("--min-replicas-to-write must be >= 0");
                }
                cli.min_replicas_to_write = Some(n as u64);
            }
            "--min-replicas-max-lag" => {
                let secs: i64 = value()?.parse().context("invalid --min-replicas-max-lag")?;
                if secs < 0 {
                    bail!("--min-replicas-max-lag must be >= 0");
                }
                cli.min_replicas_max_lag = Some(secs as u64);
            }
            "--tls-replication" => {
                cli.tls_replication = Some(parse_yes_no_flag("--tls-replication", &value()?)?);
            }
            "--enable-debug-command" => {
                cli.enable_debug_command = Some(match value()?.to_ascii_lowercase().as_str() {
                    "no" => DebugCommand::No,
                    "local" => DebugCommand::Local,
                    "yes" => DebugCommand::Yes,
                    other => {
                        bail!("--enable-debug-command must be no, local or yes, not '{other}'")
                    }
                });
            }
            "--dir" => {
                cli_dir_given = true;
                cli.dir = Some(PathBuf::from(value()?));
            }
            "--dbfilename" => {
                cli.dbfilename = Some(value()?);
            }
            "--rdb-import" => {
                rdb_import = Some(PathBuf::from(value()?));
            }
            "--export-rdb" => {
                export_rdb = Some(PathBuf::from(value()?));
            }
            "--appendonly" => {
                cli_appendonly_given = true;
                cli.appendonly = Some(parse_yes_no_flag("--appendonly", &value()?)?);
            }
            "--appendfsync" => {
                cli_needs_dir = Some("--appendfsync");
                cli.appendfsync = Some(match value()?.to_ascii_lowercase().as_str() {
                    "always" => FsyncPolicy::Always,
                    "everysec" => FsyncPolicy::EverySec,
                    other => bail!("--appendfsync must be always or everysec, not '{other}'"),
                });
            }
            "--snapshot-threshold" => {
                cli_needs_dir = Some("--snapshot-threshold");
                let text = value()?;
                cli.snapshot_threshold = Some(
                    parse_memory_bytes(text.as_bytes())
                        .with_context(|| format!("invalid --snapshot-threshold '{text}'"))?,
                );
            }
            "--maxmemory" => {
                let text = value()?;
                cli.maxmemory = Some(
                    parse_memory_bytes(text.as_bytes())
                        .with_context(|| format!("invalid --maxmemory '{text}'"))?,
                );
            }
            "--maxmemory-policy" => {
                let text = value()?;
                cli.maxmemory_policy = Some(
                    EvictionPolicy::parse(text.as_bytes())
                        .with_context(|| format!("invalid --maxmemory-policy '{text}'"))?,
                );
            }
            "--lua-time-limit" | "--busy-reply-threshold" => {
                let ms: i64 = value()?
                    .parse()
                    .with_context(|| format!("invalid {flag}"))?;
                if ms < 0 {
                    bail!("{flag} must be >= 0");
                }
                cli.lua_time_limit = Some(ms as u64);
            }
            "--slowlog-log-slower-than" => {
                let micros: i64 = value()?
                    .parse()
                    .context("invalid --slowlog-log-slower-than")?;
                if micros < -1 {
                    bail!("--slowlog-log-slower-than must be >= -1");
                }
                cli.slowlog_log_slower_than = Some(micros);
            }
            "--slowlog-max-len" => {
                let n: i64 = value()?.parse().context("invalid --slowlog-max-len")?;
                if n < 0 {
                    bail!("--slowlog-max-len must be >= 0");
                }
                cli.slowlog_max_len = Some(n as u64);
            }
            "--latency-monitor-threshold" => {
                let ms: i64 = value()?
                    .parse()
                    .context("invalid --latency-monitor-threshold")?;
                if ms < 0 {
                    bail!("--latency-monitor-threshold must be >= 0");
                }
                cli.latency_monitor_threshold = Some(ms as u64);
            }
            "--metrics-port" => {
                cli.metrics_port = Some(value()?.parse().context("invalid --metrics-port")?);
            }
            "--metrics-bind" => {
                cli.metrics_bind = Some(value()?);
            }
            "--cluster-enabled" => {
                cli.cluster_enabled = Some(parse_yes_no_flag("--cluster-enabled", &value()?)?);
            }
            "--cluster-config-file" => {
                cli.cluster_config_file = Some(PathBuf::from(value()?));
            }
            "--cluster-node-timeout" => {
                let ms: u64 = value()?.parse().context("invalid --cluster-node-timeout")?;
                if ms == 0 {
                    bail!("--cluster-node-timeout must be at least 1");
                }
                cli.cluster_node_timeout = Some(ms);
            }
            "--cluster-port" => {
                let p: u16 = value()?.parse().context("invalid --cluster-port")?;
                cli.cluster_port = Some(p);
            }
            "--cluster-announce-ip" => {
                cli.cluster_announce_ip = Some(value()?);
            }
            "--cluster-announce-port" => {
                cli.cluster_announce_port =
                    Some(value()?.parse().context("invalid --cluster-announce-port")?);
            }
            "--cluster-announce-bus-port" => {
                cli.cluster_announce_bus_port =
                    Some(value()?.parse().context("invalid --cluster-announce-bus-port")?);
            }
            "--cluster-replica-no-failover" | "--cluster-slave-no-failover" => {
                cli.cluster_replica_no_failover =
                    Some(parse_yes_no_flag("--cluster-replica-no-failover", &value()?)?);
            }
            "--cluster-require-full-coverage" => {
                cli.cluster_require_full_coverage =
                    Some(parse_yes_no_flag("--cluster-require-full-coverage", &value()?)?);
            }
            "--tracking-table-max-keys" => {
                let max: i64 = value()?
                    .parse()
                    .context("invalid --tracking-table-max-keys")?;
                if max < 0 {
                    bail!("--tracking-table-max-keys must be >= 0");
                }
                cli.tracking_table_max_keys = Some(max as u64);
            }
            "-h" | "--help" => {
                println!("{USAGE}");
                std::process::exit(0);
            }
            other => bail!("unknown argument '{other}'\n{USAGE}"),
        }
    }

    let (file_cfg, resolved_config_path) = match config_path {
        Some(path) => {
            let parsed = config_file::parse_file(&path)?;
            let abs = if path.is_absolute() {
                path
            } else {
                std::env::current_dir()
                    .context("cannot determine working directory")?
                    .join(path)
            };
            (parsed, Some(abs))
        }
        None => (FileConfig::default(), None),
    };

    let merged = merge_file_and_cli(file_cfg, cli);

    // Resolve persistence enablement:
    // - Explicit `--appendonly` on CLI always wins.
    // - Explicit `--dir` on CLI (without `--appendonly no`) enables persistence.
    // - Otherwise config file `appendonly` controls it, defaulting to enabled
    //   when `dir` is configured.
    let persistence_enabled = if cli_appendonly_given {
        merged.appendonly.unwrap_or(false)
    } else if cli_dir_given {
        true
    } else {
        merged.appendonly.unwrap_or(merged.dir.is_some())
    };
    let effective_dir = if persistence_enabled {
        Some(merged.dir.clone().unwrap_or_else(|| PathBuf::from(".")))
    } else {
        None
    };

    if let (Some(flag), None) = (cli_needs_dir, &effective_dir) {
        bail!("{flag} needs --dir");
    }
    if export_rdb.is_some() && effective_dir.is_none() && rdb_import.is_none() {
        bail!("--export-rdb needs --dir or --rdb-import");
    }

    let tls_port_given = merged.tls_port.is_some();
    let tls_port = merged.tls_port.filter(|&p| p != 0);
    let tls_replication = merged.tls_replication.unwrap_or(false);

    if let (Some(flag), false) = (cli_needs_tls_port, tls_port_given || tls_replication) {
        bail!("{flag} needs --tls-port");
    }
    if tls_replication && merged.tls_ca_cert_file.is_none() {
        bail!("--tls-replication yes requires --tls-ca-cert-file");
    }

    let port = merged.port.unwrap_or(6379);
    let tls = if let Some(tp) = tls_port {
        if port != 0 && port == tp {
            bail!("--port and --tls-port cannot both be {tp}");
        }
        let cert_file = merged
            .tls_cert_file
            .clone()
            .context("--tls-port requires --tls-cert-file")?;
        let key_file = merged
            .tls_key_file
            .clone()
            .context("--tls-port requires --tls-key-file")?;
        let client_auth = match merged.tls_auth_clients {
            Some(mode) => mode,
            None => {
                if merged.tls_ca_cert_file.is_some() {
                    ClientAuth::Yes
                } else {
                    ClientAuth::No
                }
            }
        };
        if matches!(client_auth, ClientAuth::Yes | ClientAuth::Optional)
            && merged.tls_ca_cert_file.is_none()
        {
            bail!("--tls-auth-clients {client_auth} requires --tls-ca-cert-file");
        }
        Some(TlsConfig {
            cert_file,
            key_file,
            ca_cert_file: merged.tls_ca_cert_file.clone(),
            client_auth,
        })
    } else {
        None
    };

    let requirepass = merged.requirepass.filter(|p| !p.is_empty());
    let masterauth = merged.masterauth.filter(|p| !p.is_empty());
    let replicaof = merged.replicaof.flatten();

    Ok(LaunchMode::Server(Box::new(Config {
        config_file: resolved_config_path,
        bind: merged.bind.unwrap_or_else(|| "127.0.0.1".to_string()),
        port,
        tls_port,
        tls,
        shards: merged.shards,
        max_clients: merged.maxclients.unwrap_or(server::DEFAULT_MAX_CLIENTS),
        requirepass,
        aclfile: merged.aclfile,
        replicaof,
        masterauth,
        tls_replication,
        tls_ca_cert_file: merged.tls_ca_cert_file,
        tls_cert_file: merged.tls_cert_file,
        tls_key_file: merged.tls_key_file,
        debug_command: merged.enable_debug_command.unwrap_or(DebugCommand::No),
        dir: effective_dir,
        dbfilename: merged.dbfilename.unwrap_or_else(|| "dump.rdb".to_string()),
        rdb_import,
        export_rdb,
        fsync: merged.appendfsync.unwrap_or(FsyncPolicy::EverySec),
        snapshot_threshold: merged
            .snapshot_threshold
            .unwrap_or(DEFAULT_SNAPSHOT_THRESHOLD),
        maxmemory: merged.maxmemory,
        maxmemory_policy: merged.maxmemory_policy,
        lua_time_limit: merged.lua_time_limit,
        slowlog_log_slower_than: merged.slowlog_log_slower_than,
        slowlog_max_len: merged.slowlog_max_len,
        slowlog_entry_max_argc: merged.slowlog_entry_max_argc,
        slowlog_entry_max_string_len: merged.slowlog_entry_max_string_len,
        latency_monitor_threshold: merged.latency_monitor_threshold,
        replica_read_only: merged.replica_read_only,
        repl_backlog_size: merged.repl_backlog_size,
        repl_ping_replica_period: merged.repl_ping_replica_period,
        repl_timeout: merged.repl_timeout,
        min_replicas_to_write: merged.min_replicas_to_write,
        min_replicas_max_lag: merged.min_replicas_max_lag,
        metrics_port: merged.metrics_port.unwrap_or(0),
        metrics_bind: merged.metrics_bind,
        cluster: ClusterConfig {
            enabled: merged.cluster_enabled.unwrap_or(false),
            config_file: merged
                .cluster_config_file
                .unwrap_or_else(|| PathBuf::from(DEFAULT_CONFIG_FILE)),
            node_timeout_ms: merged
                .cluster_node_timeout
                .unwrap_or(DEFAULT_NODE_TIMEOUT_MS),
            cluster_port: merged.cluster_port.filter(|&p| p != 0),
            announce_ip: merged.cluster_announce_ip.filter(|s| !s.is_empty()),
            announce_port: merged.cluster_announce_port.filter(|&p| p != 0),
            announce_bus_port: merged.cluster_announce_bus_port.filter(|&p| p != 0),
            require_full_coverage: merged.cluster_require_full_coverage.unwrap_or(true),
            replica_no_failover: merged.cluster_replica_no_failover.unwrap_or(false),
        },
        tracking_table_max_keys: merged.tracking_table_max_keys,
    })))
}

/// Registers the SIGTERM and SIGINT handlers at once (so a signal arriving
/// from now on is never given its default action), and returns a future that
/// completes when either arrives.
#[cfg(unix)]
fn shutdown_signals() -> Result<impl std::future::Future<Output = ()>> {
    use tokio::signal::unix::{signal, SignalKind};
    let mut terminate = signal(SignalKind::terminate()).context("cannot handle SIGTERM")?;
    let mut interrupt = signal(SignalKind::interrupt()).context("cannot handle SIGINT")?;
    Ok(async move {
        tokio::select! {
            _ = terminate.recv() => tracing::info!("received SIGTERM, shutting down"),
            _ = interrupt.recv() => tracing::info!("received SIGINT, shutting down"),
        }
    })
}

#[cfg(not(unix))]
fn shutdown_signals() -> Result<impl std::future::Future<Output = ()>> {
    Ok(async {
        if tokio::signal::ctrl_c().await.is_err() {
            std::future::pending::<()>().await;
        }
        tracing::info!("received Ctrl-C, shutting down");
    })
}

/// The server's runtime. Each of its threads has the stack a script needs
/// and says so, so a script runs on the thread of the connection that sent
/// it (see [`cachyon::scripting`]). There are at least two workers, so that
/// one is left to read `SCRIPT KILL` while another runs the script.
fn main() -> Result<()> {
    cachyon::configure_allocator();
    let mut runtime = tokio::runtime::Builder::new_multi_thread();
    runtime
        .enable_all()
        .thread_stack_size(scripting::THREAD_STACK)
        .on_thread_start(scripting::this_thread_runs_scripts);
    // The runtime's own count is `TOKIO_WORKER_THREADS` if that is set, and
    // the number of cores otherwise: either may be one.
    let asked = std::env::var("TOKIO_WORKER_THREADS")
        .ok()
        .and_then(|text| text.parse::<usize>().ok());
    let cores = std::thread::available_parallelism().map_or(1, |cores| cores.get());
    if asked.unwrap_or(cores) < 2 {
        runtime.worker_threads(2);
    }
    runtime
        .build()
        .context("cannot start the runtime")?
        .block_on(run())
}

async fn run() -> Result<()> {
    tracing_subscriber::fmt()
        .with_env_filter(
            tracing_subscriber::EnvFilter::try_from_default_env().unwrap_or_else(|_| "info".into()),
        )
        .init();

    let config = match parse_args()? {
        LaunchMode::Warden(warden_cfg) => {
            let shutdown = shutdown_signals()?;
            let listener = TcpListener::bind((warden_cfg.bind.as_str(), warden_cfg.port))
                .await
                .with_context(|| {
                    format!(
                        "cannot listen for Warden on {}:{}",
                        warden_cfg.bind, warden_cfg.port
                    )
                })?;
            tracing::info!(
                addr = %listener.local_addr()?,
                myid = %warden_cfg.myid,
                masters = warden_cfg.masters.len(),
                "cachyon warden listening"
            );
            warden::serve_warden(listener, warden_cfg, shutdown).await?;
            tracing::info!("cachyon warden stopped");
            return Ok(());
        }
        LaunchMode::Server(cfg) => cfg,
    };
    // Load and validate TLS certificates/keys before replaying the WAL or
    // binding ports, so configuration mistakes fail fast.
    let tls_acceptor = match &config.tls {
        Some(tls_cfg) => Some(tls::build_acceptor(tls_cfg).context("cannot initialize TLS")?),
        None => None,
    };
    let tls_connector = if config.tls_replication {
        let ca = config
            .tls_ca_cert_file
            .as_deref()
            .context("--tls-replication yes requires --tls-ca-cert-file")?;
        Some(
            tls::build_connector(
                ca,
                config.tls_cert_file.as_deref(),
                config.tls_key_file.as_deref(),
            )
            .context("cannot initialize TLS replication connector")?,
        )
    } else {
        None
    };
    let shutdown = shutdown_signals()?;
    let store = match config.shards {
        Some(shards) => Store::new(shards),
        None => Store::with_default_shards(),
    };
    let shards = store.shard_count();
    let mut engine = Engine::new(store);
    if let Some(path) = &config.config_file {
        engine.set_config_file(path.clone());
    }
    if let Some(maxmemory) = config.maxmemory {
        engine.store().set_maxmemory(maxmemory);
    }
    if let Some(policy) = config.maxmemory_policy {
        engine.store().set_maxmemory_policy(policy);
    }
    if let Some(ms) = config.lua_time_limit {
        engine.set_script_time_limit(Duration::from_millis(ms));
    }
    apply_slowlog_settings(
        &engine,
        config.slowlog_log_slower_than,
        config.slowlog_max_len,
        config.slowlog_entry_max_argc,
        config.slowlog_entry_max_string_len,
    );
    if let Some(ms) = config.latency_monitor_threshold {
        if ms > 0 {
            tracing::warn!(
                latency_monitor_threshold_ms = ms,
                "latency-monitor-threshold is accepted for Redis config compatibility, \
                 but spike monitoring is disabled (LATENCY HISTOGRAM is always active)"
            );
        }
    }
    if let Some(ro) = config.replica_read_only {
        engine.replication().set_replica_read_only(ro);
    }
    if let Some(size) = config.repl_backlog_size {
        engine.replication().set_repl_backlog_size(size);
    }
    if let Some(secs) = config.repl_ping_replica_period {
        engine.replication().set_repl_ping_replica_period(secs);
    }
    if let Some(secs) = config.repl_timeout {
        engine.replication().set_repl_timeout(secs);
    }
    if let Some(n) = config.min_replicas_to_write {
        engine.replication().set_min_replicas_to_write(n);
    }
    if let Some(secs) = config.min_replicas_max_lag {
        engine.replication().set_min_replicas_max_lag(secs);
    }
    if let Some(max) = config.tracking_table_max_keys {
        engine.store().set_tracking_table_max_keys(max);
    }

    // Check whether --dir is a fresh Redis data directory containing a dump.rdb
    // (before Journal::open creates wal-00000000000000000000.log).
    let auto_rdb_path = match (&config.dir, &config.rdb_import) {
        (Some(dir), None)
            if !config.dbfilename.is_empty() && !dir_has_cachyon_state(dir)? =>
        {
            let candidate = dir.join(&config.dbfilename);
            candidate.is_file().then_some(candidate)
        }
        _ => None,
    };

    // Recover before listening. On failure the partial state is dropped and
    // the server does not start.
    let journal = match &config.dir {
        None => None,
        Some(dir) => {
            let started = std::time::Instant::now();
            let (journal, recovery) =
                Journal::open(&engine, dir, config.fsync, config.snapshot_threshold)
                    .with_context(|| format!("cannot recover from {}", dir.display()))?;
            tracing::info!(
                dir = %dir.display(),
                snapshot_records = recovery.snapshot_records,
                log_records = recovery.wal_records,
                truncated_bytes = recovery.truncated_bytes,
                keys = engine.store().len_of_all(),
                ms = started.elapsed().as_millis() as u64,
                "recovered"
            );
            engine.set_journal(Arc::clone(&journal));
            Some(journal)
        }
    };

    if let Some(import_path) = config.rdb_import.as_deref().or(auto_rdb_path.as_deref()) {
        let started = std::time::Instant::now();
        let stats = rdb::load_rdb_file(&engine, import_path, now_ms())
            .with_context(|| format!("cannot import RDB from {}", import_path.display()))?;
        tracing::info!(
            path = %import_path.display(),
            rdb_version = stats.rdb_version,
            keys = stats.keys_loaded,
            expired_skipped = stats.expired_skipped,
            functions = stats.functions_loaded,
            databases = stats.databases,
            ms = started.elapsed().as_millis() as u64,
            "imported Redis RDB"
        );
    }

    if let Some(export_path) = &config.export_rdb {
        let started = std::time::Instant::now();
        let stats = rdb::save_rdb_file(&engine, export_path, now_ms())
            .with_context(|| format!("cannot export RDB to {}", export_path.display()))?;
        tracing::info!(
            path = %export_path.display(),
            rdb_version = stats.rdb_version,
            keys = stats.keys_saved,
            skipped = stats.skipped_unsupported,
            functions = stats.functions_saved,
            databases = stats.databases,
            bytes = stats.bytes,
            ms = started.elapsed().as_millis() as u64,
            "exported Redis RDB"
        );
        if let Some(journal) = &journal {
            journal.close().context("cannot close the write-ahead log")?;
        }
        return Ok(());
    }

    let metrics_listener = if config.metrics_port != 0 {
        let bind_addr = config
            .metrics_bind
            .as_deref()
            .unwrap_or(config.bind.as_str());
        let listener = TcpListener::bind((bind_addr, config.metrics_port))
            .await
            .with_context(|| {
                format!(
                    "cannot listen for metrics on {bind_addr}:{}",
                    config.metrics_port
                )
            })?;
        let local = listener.local_addr()?;
        engine.set_metrics_config(bind_addr, local.port());
        tracing::info!(metrics_addr = %local, "cachyon metrics listening");
        Some(listener)
    } else {
        if let Some(bind_addr) = &config.metrics_bind {
            engine.set_metrics_config(bind_addr.as_str(), 0);
        }
        None
    };

    let engine = Arc::new(engine);
    if let Some(journal) = &journal {
        journal
            .start(Arc::clone(&engine))
            .context("cannot start the snapshot thread")?;
    }

    let tcp_listener = if config.port == 0 && config.tls_port.is_some() {
        None
    } else {
        Some(
            TcpListener::bind((config.bind.as_str(), config.port))
                .await
                .with_context(|| format!("cannot listen on {}:{}", config.bind, config.port))?,
        )
    };
    let tls_pair = match (config.tls_port, tls_acceptor) {
        (Some(tls_port), Some(acceptor)) => {
            let listener = TcpListener::bind((config.bind.as_str(), tls_port))
                .await
                .with_context(|| {
                    format!("cannot listen for TLS on {}:{}", config.bind, tls_port)
                })?;
            Some((listener, acceptor))
        }
        _ => None,
    };

    match (tcp_listener.as_ref(), tls_pair.as_ref()) {
        (Some(tcp), Some((tls, _))) => tracing::info!(
            addr = %tcp.local_addr()?,
            tls_addr = %tls.local_addr()?,
            shards,
            maxclients = config.max_clients,
            "cachyon listening"
        ),
        (Some(tcp), None) => tracing::info!(
            addr = %tcp.local_addr()?,
            shards,
            maxclients = config.max_clients,
            "cachyon listening"
        ),
        (None, Some((tls, _))) => tracing::info!(
            tls_addr = %tls.local_addr()?,
            shards,
            maxclients = config.max_clients,
            "cachyon listening"
        ),
        (None, None) => bail!("no listening port configured"),
    }

    // Transition to replica role *before* spawning the HTTP metrics server so
    // the very first `/readyz` probe on a freshly started replica returns 503
    // instead of racing ahead and falsely reporting 200 OK as a master.
    engine.replication().attach_engine(&engine);
    if let Some(pw) = &config.masterauth {
        engine.replication().set_masterauth(pw.clone());
    }
    if let Some(connector) = &tls_connector {
        engine.replication().set_tls_connector(Some(connector.clone()));
    }
    if let Some((host, port)) = &config.replicaof {
        engine.replication().set_replicaof(host.clone(), *port);
    }

    let (metrics_stop_tx, mut metrics_stop_rx) = tokio::sync::watch::channel(false);
    let metrics_task = metrics_listener.map(|listener| {
        let engine = Arc::clone(&engine);
        tokio::spawn(async move {
            let stop = async move {
                let _ = metrics_stop_rx.changed().await;
            };
            if let Err(err) = metrics::serve_until(listener, engine, stop).await {
                tracing::warn!(%err, "metrics HTTP server stopped with error");
            }
        })
    });
    let metrics_stop_for_signal = metrics_stop_tx.clone();
    let shutdown = async move {
        shutdown.await;
        let _ = metrics_stop_for_signal.send(true);
    };

    let sweeper = tokio::spawn(server::sweep_expired(Arc::clone(&engine)));
    let options = Options {
        max_clients: config.max_clients,
        requirepass: config.requirepass.clone(),
        aclfile: config.aclfile.clone(),
        enable_debug_command: config.debug_command,
        replicaof: None,
        masterauth: config.masterauth.clone(),
        tls_connector,
        cluster: config.cluster.enabled.then_some(config.cluster.clone()),
        ..Options::default()
    };
    let listeners = Listeners {
        tcp: tcp_listener,
        tls: tls_pair,
    };
    // Returns once a shutdown signal or a client's SHUTDOWN has arrived and
    // every connection has finished (or the grace period has run out). No
    // command runs after this.
    let serve_result =
        server::serve_until(listeners, Arc::clone(&engine), options, shutdown).await;
    let _ = metrics_stop_tx.send(true);
    if let Some(task) = metrics_task {
        let _ = task.await;
    }
    sweeper.abort();
    let _ = sweeper.await;
    serve_result?;

    // ---- Final persistence hook -------------------------------------------
    // Every connection is closed and the sweeper has stopped, so the data set
    // is quiescent here: flush and fsync the write-ahead log before exiting.
    // -------------------------------------------------------------------------
    if let Some(journal) = &journal {
        journal.close().context("cannot flush the write-ahead log")?;
    }

    tracing::info!("cachyon stopped");
    Ok(())
}
