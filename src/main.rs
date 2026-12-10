use anyhow::{bail, Context, Result};
use larderdb::engine::Engine;
use larderdb::server::{self, Options};
use larderdb::store::Store;
use std::sync::Arc;
use tokio::net::TcpListener;

/// Most shards `--shards` accepts. Each shard is a lock and a map; far more
/// shards than cores buys nothing and a huge count only exhausts memory.
const MAX_SHARDS: usize = 1024;

const USAGE: &str = "\
Usage: larderdb [--bind ADDR] [--port PORT] [--shards N] [--maxclients N]

  --bind ADDR       address to listen on (default 127.0.0.1)
  --port PORT       port to listen on (default 6379)
  --shards N        number of shards, 1 to 1024 (default: one per CPU core)
  --maxclients N    most clients connected at once (default 10000)

SIGTERM or SIGINT shuts the server down: it stops accepting clients, lets each
connection finish its running command and send its replies, then exits.";

struct Config {
    bind: String,
    port: u16,
    shards: Option<usize>,
    max_clients: usize,
}

fn parse_args() -> Result<Config> {
    let mut config = Config {
        bind: "127.0.0.1".to_string(),
        port: 6379,
        shards: None,
        max_clients: server::DEFAULT_MAX_CLIENTS,
    };
    let mut args = std::env::args().skip(1);
    while let Some(flag) = args.next() {
        let mut value = || args.next().with_context(|| format!("{flag} needs a value"));
        match flag.as_str() {
            "--bind" => config.bind = value()?,
            "--port" => config.port = value()?.parse().context("invalid --port")?,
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
            "-h" | "--help" => {
                println!("{USAGE}");
                std::process::exit(0);
            }
            other => bail!("unknown argument '{other}'\n{USAGE}"),
        }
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

#[tokio::main]
async fn main() -> Result<()> {
    tracing_subscriber::fmt()
        .with_env_filter(
            tracing_subscriber::EnvFilter::try_from_default_env().unwrap_or_else(|_| "info".into()),
        )
        .init();

    let config = parse_args()?;
    let shutdown = shutdown_signals()?;
    let store = match config.shards {
        Some(shards) => Store::new(shards),
        None => Store::with_default_shards(),
    };
    let shards = store.shard_count();
    let engine = Arc::new(Engine::new(store));

    let listener = TcpListener::bind((config.bind.as_str(), config.port))
        .await
        .with_context(|| format!("cannot listen on {}:{}", config.bind, config.port))?;
    tracing::info!(
        addr = %listener.local_addr()?,
        shards,
        maxclients = config.max_clients,
        "larderdb listening"
    );

    let sweeper = tokio::spawn(server::sweep_expired(Arc::clone(&engine)));
    let options = Options {
        max_clients: config.max_clients,
        ..Options::default()
    };
    // Returns once a shutdown signal has arrived and every connection has
    // finished (or the grace period has run out). No command runs after this.
    server::serve_until(listener, Arc::clone(&engine), options, shutdown).await?;
    sweeper.abort();
    let _ = sweeper.await;

    // ---- Final persistence hook -------------------------------------------
    // Every connection is closed and the sweeper has stopped, so the data set
    // is quiescent here. When persistence is wired into the engine, flush and
    // fsync the write-ahead log (or write a final snapshot) at this point,
    // before the process exits, and return an error if that fails.
    // -------------------------------------------------------------------------

    tracing::info!("larderdb stopped");
    Ok(())
}
