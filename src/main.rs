use anyhow::{bail, Context, Result};
use cachyon::cluster::{ClusterConfig, DEFAULT_CONFIG_FILE, DEFAULT_NODE_TIMEOUT_MS};
use cachyon::diagnostics::DebugCommand;
use cachyon::engine::Engine;
use cachyon::journal::{Journal, DEFAULT_SNAPSHOT_THRESHOLD};
use cachyon::persist::FsyncPolicy;
use cachyon::scripting;
use cachyon::server::{self, Listeners, Options};
use cachyon::store::Store;
use cachyon::tls::{self, ClientAuth, TlsConfig};
use mimalloc::MiMalloc;
use std::path::PathBuf;
use std::sync::Arc;
use tokio::net::TcpListener;

#[global_allocator]
static GLOBAL: MiMalloc = MiMalloc;

/// Most shards `--shards` accepts. Each shard is a lock and a map; far more
/// shards than cores buys nothing and a huge count only exhausts memory.
const MAX_SHARDS: usize = 1024;

const USAGE: &str = "\
Usage: cachyon [--bind ADDR] [--port PORT] [--shards N] [--maxclients N]
               [--requirepass PASSWORD] [--aclfile PATH]
               [--replicaof HOST PORT] [--masterauth PASSWORD]
               [--enable-debug-command no|local|yes]
               [--tls-port PORT --tls-cert-file PATH --tls-key-file PATH
                 [--tls-ca-cert-file PATH] [--tls-auth-clients yes|optional|no]]
               [--tls-replication yes|no]
               [--cluster-enabled yes|no [--cluster-config-file PATH]
                 [--cluster-node-timeout MS] [--cluster-port PORT]
                 [--cluster-announce-ip IP] [--cluster-announce-port PORT]
                 [--cluster-announce-bus-port PORT]]
               [--dir PATH [--appendfsync always|everysec] [--snapshot-threshold SIZE]]

  --bind ADDR       address to listen on (default 127.0.0.1)
  --port PORT       plaintext TCP port (default 6379; set to 0 alongside
                    --tls-port to disable plaintext for TLS-only mode)
  --shards N        number of shards, 1 to 1024 (default: 8 per CPU core)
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

Persistence (off unless --dir is given):
  --dir PATH        keep data in PATH (created if missing): a write-ahead log
                    of every change, compacted now and then into a snapshot;
                    both are replayed at startup. One server per directory.
  --appendfsync always|everysec
                    always: reply to a write only once it is fsynced (writes
                    arriving together share one fsync); everysec (default):
                    reply once it is written to the log file, and fsync
                    about once a second, so killing the server loses no
                    acknowledged write, but an OS crash or power failure
                    can lose up to about a second of them
  --snapshot-threshold SIZE
                    compact the log into a snapshot once it reaches SIZE
                    bytes (suffixes k, m, g; default 64m; 0 never compacts)

SIGTERM, SIGINT or a client's SHUTDOWN shuts the server down: it stops
accepting clients, lets each connection finish its running command and send
its replies, flushes and fsyncs the log, then exits. SHUTDOWN also compacts
the log into a snapshot first, unless it is SHUTDOWN NOSAVE; SAVE and BGSAVE
do so at any time.";

struct Config {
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
    fsync: FsyncPolicy,
    snapshot_threshold: u64,
    cluster: ClusterConfig,
}

/// A size in bytes: digits, optionally followed by k, m or g (powers of 1024,
/// with or without a trailing b).
fn parse_size(text: &str) -> Option<u64> {
    let lower = text.to_ascii_lowercase();
    let lower = lower.strip_suffix('b').unwrap_or(&lower);
    let (digits, scale) = match lower.char_indices().last()? {
        (at, 'k') => (&lower[..at], 1 << 10),
        (at, 'm') => (&lower[..at], 1 << 20),
        (at, 'g') => (&lower[..at], 1 << 30),
        _ => (lower, 1),
    };
    if digits.is_empty() || !digits.bytes().all(|b| b.is_ascii_digit()) {
        return None;
    }
    digits.parse::<u64>().ok()?.checked_mul(scale)
}

fn parse_args() -> Result<Config> {
    let mut config = Config {
        bind: "127.0.0.1".to_string(),
        port: 6379,
        tls_port: None,
        tls: None,
        shards: None,
        max_clients: server::DEFAULT_MAX_CLIENTS,
        requirepass: None,
        aclfile: None,
        replicaof: None,
        masterauth: None,
        tls_replication: false,
        tls_ca_cert_file: None,
        tls_cert_file: None,
        tls_key_file: None,
        debug_command: DebugCommand::No,
        dir: None,
        fsync: FsyncPolicy::EverySec,
        snapshot_threshold: DEFAULT_SNAPSHOT_THRESHOLD,
        cluster: ClusterConfig {
            enabled: false,
            config_file: PathBuf::from(DEFAULT_CONFIG_FILE),
            node_timeout_ms: DEFAULT_NODE_TIMEOUT_MS,
            ..ClusterConfig::default()
        },
    };
    let mut needs_dir = None;
    let mut needs_tls_port = None;
    let mut tls_port_given = false;
    let mut tls_cert_file: Option<PathBuf> = None;
    let mut tls_key_file: Option<PathBuf> = None;
    let mut tls_ca_cert_file: Option<PathBuf> = None;
    let mut tls_auth_clients: Option<ClientAuth> = None;
    let mut args = std::env::args().skip(1);
    while let Some(flag) = args.next() {
        let mut value = || args.next().with_context(|| format!("{flag} needs a value"));
        match flag.as_str() {
            "--bind" => config.bind = value()?,
            "--port" => config.port = value()?.parse().context("invalid --port")?,
            "--tls-port" => {
                tls_port_given = true;
                let port: u16 = value()?.parse().context("invalid --tls-port")?;
                config.tls_port = (port != 0).then_some(port);
            }
            "--tls-cert-file" => {
                needs_tls_port = Some("--tls-cert-file");
                tls_cert_file = Some(PathBuf::from(value()?));
            }
            "--tls-key-file" => {
                needs_tls_port = Some("--tls-key-file");
                tls_key_file = Some(PathBuf::from(value()?));
            }
            "--tls-ca-cert-file" => {
                needs_tls_port = Some("--tls-ca-cert-file");
                tls_ca_cert_file = Some(PathBuf::from(value()?));
            }
            "--tls-auth-clients" => {
                needs_tls_port = Some("--tls-auth-clients");
                let text = value()?;
                tls_auth_clients = Some(text.parse::<ClientAuth>().map_err(anyhow::Error::msg)?);
            }
            "--shards" => {
                let shards: usize = value()?.parse().context("invalid --shards")?;
                if !(1..=MAX_SHARDS).contains(&shards) {
                    bail!("--shards must be between 1 and {MAX_SHARDS}, not {shards}");
                }
                config.shards = Some(shards);
            }
            "--maxclients" => {
                let max: usize = value()?.parse().context("invalid --maxclients")?;
                if max == 0 {
                    bail!("--maxclients must be at least 1");
                }
                config.max_clients = max;
            }
            "--requirepass" => config.requirepass = Some(value()?),
            "--aclfile" => config.aclfile = Some(PathBuf::from(value()?)),
            "--replicaof" => {
                let host = args.next().context("--replicaof needs HOST PORT")?;
                let port_str = args.next().context("--replicaof needs HOST PORT")?;
                let port: u16 = port_str.parse().context("invalid --replicaof port")?;
                config.replicaof = Some((host, port));
            }
            "--masterauth" => config.masterauth = Some(value()?),
            "--tls-replication" => {
                config.tls_replication = match value()?.to_ascii_lowercase().as_str() {
                    "yes" => true,
                    "no" => false,
                    other => bail!("--tls-replication must be yes or no, not '{other}'"),
                };
            }
            "--enable-debug-command" => {
                config.debug_command = match value()?.to_ascii_lowercase().as_str() {
                    "no" => DebugCommand::No,
                    "local" => DebugCommand::Local,
                    "yes" => DebugCommand::Yes,
                    other => bail!("--enable-debug-command must be no, local or yes, not '{other}'"),
                }
            }
            "--dir" => config.dir = Some(PathBuf::from(value()?)),
            "--appendfsync" => {
                needs_dir = Some("--appendfsync");
                config.fsync = match value()?.to_ascii_lowercase().as_str() {
                    "always" => FsyncPolicy::Always,
                    "everysec" => FsyncPolicy::EverySec,
                    other => bail!("--appendfsync must be always or everysec, not '{other}'"),
                }
            }
            "--snapshot-threshold" => {
                needs_dir = Some("--snapshot-threshold");
                let text = value()?;
                config.snapshot_threshold = parse_size(&text)
                    .with_context(|| format!("invalid --snapshot-threshold '{text}'"))?;
            }
            "--cluster-enabled" => {
                config.cluster.enabled = match value()?.to_ascii_lowercase().as_str() {
                    "yes" => true,
                    "no" => false,
                    other => bail!("--cluster-enabled must be yes or no, not '{other}'"),
                };
            }
            "--cluster-config-file" => {
                config.cluster.config_file = PathBuf::from(value()?);
            }
            "--cluster-node-timeout" => {
                let ms: u64 = value()?.parse().context("invalid --cluster-node-timeout")?;
                if ms == 0 {
                    bail!("--cluster-node-timeout must be at least 1");
                }
                config.cluster.node_timeout_ms = ms;
            }
            "--cluster-port" => {
                let p: u16 = value()?.parse().context("invalid --cluster-port")?;
                config.cluster.cluster_port = (p != 0).then_some(p);
            }
            "--cluster-announce-ip" => {
                config.cluster.announce_ip = Some(value()?);
            }
            "--cluster-announce-port" => {
                config.cluster.announce_port =
                    Some(value()?.parse().context("invalid --cluster-announce-port")?);
            }
            "--cluster-announce-bus-port" => {
                config.cluster.announce_bus_port =
                    Some(value()?.parse().context("invalid --cluster-announce-bus-port")?);
            }
            "-h" | "--help" => {
                println!("{USAGE}");
                std::process::exit(0);
            }
            other => bail!("unknown argument '{other}'\n{USAGE}"),
        }
    }
    if let (Some(flag), None) = (needs_dir, &config.dir) {
        bail!("{flag} needs --dir");
    }
    if let (Some(flag), false) = (needs_tls_port, tls_port_given || config.tls_replication) {
        bail!("{flag} needs --tls-port");
    }
    config.tls_ca_cert_file = tls_ca_cert_file.clone();
    config.tls_cert_file = tls_cert_file.clone();
    config.tls_key_file = tls_key_file.clone();
    if config.tls_replication && config.tls_ca_cert_file.is_none() {
        bail!("--tls-replication yes requires --tls-ca-cert-file");
    }
    if let Some(tls_port) = config.tls_port {
        if config.port != 0 && config.port == tls_port {
            bail!("--port and --tls-port cannot both be {tls_port}");
        }
        let cert_file = tls_cert_file.context("--tls-port requires --tls-cert-file")?;
        let key_file = tls_key_file.context("--tls-port requires --tls-key-file")?;
        let client_auth = match tls_auth_clients {
            Some(mode) => mode,
            None => {
                if tls_ca_cert_file.is_some() {
                    ClientAuth::Yes
                } else {
                    ClientAuth::No
                }
            }
        };
        if matches!(client_auth, ClientAuth::Yes | ClientAuth::Optional)
            && tls_ca_cert_file.is_none()
        {
            bail!("--tls-auth-clients {client_auth} requires --tls-ca-cert-file");
        }
        config.tls = Some(TlsConfig {
            cert_file,
            key_file,
            ca_cert_file: tls_ca_cert_file,
            client_auth,
        });
    }
    Ok(config)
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
    let mut runtime = tokio::runtime::Builder::new_multi_thread();
    runtime
        .enable_all()
        .thread_stack_size(scripting::THREAD_STACK)
        .on_thread_start(scripting::this_thread_runs_scripts);
    // The runtime's own count is `TOKIO_WORKER_THREADS` if that is set, and
    // the number of cores otherwise: either may be one.
    let asked = std::env::var("TOKIO_WORKER_THREADS").ok().and_then(|text| text.parse::<usize>().ok());
    let cores = std::thread::available_parallelism().map_or(1, |cores| cores.get());
    if asked.unwrap_or(cores) < 2 {
        runtime.worker_threads(2);
    }
    runtime.build().context("cannot start the runtime")?.block_on(run())
}

async fn run() -> Result<()> {
    tracing_subscriber::fmt()
        .with_env_filter(
            tracing_subscriber::EnvFilter::try_from_default_env().unwrap_or_else(|_| "info".into()),
        )
        .init();

    let config = parse_args()?;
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

    let sweeper = tokio::spawn(server::sweep_expired(Arc::clone(&engine)));
    let options = Options {
        max_clients: config.max_clients,
        requirepass: config.requirepass.clone(),
        aclfile: config.aclfile.clone(),
        enable_debug_command: config.debug_command,
        replicaof: config.replicaof.clone(),
        masterauth: config.masterauth.clone(),
        tls_connector,
        cluster: config.cluster.enabled.then_some(config.cluster.clone()),
        ..Options::default()
    };
    let listeners = Listeners { tcp: tcp_listener, tls: tls_pair };
    // Returns once a shutdown signal or a client's SHUTDOWN has arrived and
    // every connection has finished (or the grace period has run out). No
    // command runs after this.
    server::serve_until(listeners, Arc::clone(&engine), options, shutdown).await?;
    sweeper.abort();
    let _ = sweeper.await;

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
