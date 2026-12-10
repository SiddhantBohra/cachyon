use anyhow::{bail, Context, Result};
use larderdb::engine::Engine;
use larderdb::server;
use larderdb::store::Store;
use std::sync::Arc;
use tokio::net::TcpListener;

const USAGE: &str = "\
Usage: larderdb [--bind ADDR] [--port PORT] [--shards N]

  --bind ADDR   address to listen on (default 127.0.0.1)
  --port PORT   port to listen on (default 6379)
  --shards N    number of shards (default: one per CPU core)";

struct Config {
    bind: String,
    port: u16,
    shards: Option<usize>,
}

fn parse_args() -> Result<Config> {
    let mut config = Config {
        bind: "127.0.0.1".to_string(),
        port: 6379,
        shards: None,
    };
    let mut args = std::env::args().skip(1);
    while let Some(flag) = args.next() {
        let mut value = || args.next().with_context(|| format!("{flag} needs a value"));
        match flag.as_str() {
            "--bind" => config.bind = value()?,
            "--port" => config.port = value()?.parse().context("invalid --port")?,
            "--shards" => {
                let shards: usize = value()?.parse().context("invalid --shards")?;
                if shards == 0 {
                    bail!("--shards must be at least 1");
                }
                config.shards = Some(shards);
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

#[tokio::main]
async fn main() -> Result<()> {
    tracing_subscriber::fmt()
        .with_env_filter(
            tracing_subscriber::EnvFilter::try_from_default_env()
                .unwrap_or_else(|_| "info".into()),
        )
        .init();

    let config = parse_args()?;
    let store = match config.shards {
        Some(shards) => Store::new(shards),
        None => Store::with_default_shards(),
    };
    let shards = store.shard_count();
    let engine = Arc::new(Engine::new(store));

    let listener = TcpListener::bind((config.bind.as_str(), config.port))
        .await
        .with_context(|| format!("cannot listen on {}:{}", config.bind, config.port))?;
    tracing::info!(addr = %listener.local_addr()?, shards, "larderdb listening");

    tokio::spawn(server::sweep_expired(Arc::clone(&engine)));
    tokio::select! {
        result = server::serve(listener, engine) => result?,
        _ = tokio::signal::ctrl_c() => tracing::info!("shutting down"),
    }
    Ok(())
}
