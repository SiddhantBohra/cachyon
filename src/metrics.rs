//! Opt-in Prometheus `/metrics` and Kubernetes `/healthz` + `/readyz` HTTP/1.1
//! endpoint.
//!
//! Designed with zero external HTTP crate dependencies: a tiny bounded
//! Tokio HTTP/1.1 handler capped at 4 KiB request headers and a 5-second read
//! timeout, shutting down immediately alongside the main RESP server.

use crate::engine::Engine;
use crate::store::now_ms;
use std::fmt::Write as _;
use std::future::Future;
use std::io;
use std::sync::Arc;
use std::time::Duration;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream};
use tokio::task::JoinSet;

/// Maximum bytes read for an HTTP request header block.
pub const MAX_HEADER_BYTES: usize = 4 * 1024;
/// Maximum time allowed for a client to finish sending its HTTP request headers.
pub const READ_TIMEOUT: Duration = Duration::from_secs(5);

const CONTENT_TYPE_PROMETHEUS: &str = "text/plain; version=0.0.4; charset=utf-8";
const CONTENT_TYPE_PLAIN: &str = "text/plain; charset=utf-8";

#[derive(Clone, Debug, Default)]
struct ReplMetrics {
    is_replica: bool,
    connected_replicas: u64,
    master_repl_offset: u64,
    replica_repl_offset: u64,
    master_link_up: bool,
}

fn snapshot_repl_metrics(engine: &Engine) -> ReplMetrics {
    let mut raw = String::new();
    engine.replication().format_info(&mut raw);
    let mut m = ReplMetrics::default();
    for line in raw.lines() {
        if let Some((key, val)) = line.split_once(':') {
            match key {
                "role" => m.is_replica = val == "slave",
                "connected_slaves" => m.connected_replicas = val.parse().unwrap_or(0),
                "master_repl_offset" => m.master_repl_offset = val.parse().unwrap_or(0),
                "slave_repl_offset" => m.replica_repl_offset = val.parse().unwrap_or(0),
                "master_link_status" => m.master_link_up = val == "up",
                _ => {}
            }
        }
    }
    m
}

/// Render all Cachyon Prometheus metrics in text exposition format 0.0.4.
pub fn render_prometheus(engine: &Engine) -> String {
    let stats = engine.stats();
    let store = engine.store();
    let (connections_received, rejected_connections) = stats.connections();
    let traffic = stats.traffic();
    let tally = store.tally();
    let keyspace = store.keyspace(now_ms());
    let repl = snapshot_repl_metrics(engine);
    let persistence_enabled = u8::from(engine.journal().is_some());
    let last_save = engine
        .journal()
        .map_or(engine.lifecycle().started(), |j| j.last_save());
    let bgsave_in_progress = u8::from(engine.journal().is_some_and(|j| j.saving()));

    let mut out = String::with_capacity(4096);
    macro_rules! metric {
        ($name:expr, $kind:expr, $help:expr, $val:expr) => {{
            let _ = writeln!(out, "# HELP {} {}", $name, $help);
            let _ = writeln!(out, "# TYPE {} {}", $name, $kind);
            let _ = writeln!(out, "{} {}", $name, $val);
        }};
    }

    metric!("cachyon_up", "gauge", "Whether the Cachyon server is up.", 1);
    metric!(
        "cachyon_uptime_in_seconds",
        "gauge",
        "Time in seconds since the Cachyon server started.",
        stats.uptime()
    );
    metric!(
        "cachyon_connected_clients",
        "gauge",
        "Number of currently connected client connections.",
        stats.connected()
    );
    metric!(
        "cachyon_max_clients",
        "gauge",
        "Maximum number of simultaneous client connections allowed.",
        stats.max_clients()
    );
    metric!(
        "cachyon_blocked_clients",
        "gauge",
        "Number of clients pending on a blocking command.",
        store.blocked()
    );
    metric!(
        "cachyon_used_memory_bytes",
        "gauge",
        "Total bytes allocated by the keyspace store.",
        store.used_memory()
    );
    metric!(
        "cachyon_used_memory_cow_bytes",
        "gauge",
        "Bytes currently held by snapshot copy-on-write overlays.",
        store.cow_memory()
    );
    metric!(
        "cachyon_maxmemory_bytes",
        "gauge",
        "Configured maxmemory limit in bytes (0 means unlimited).",
        store.maxmemory()
    );
    metric!(
        "cachyon_commands_processed_total",
        "counter",
        "Total number of commands processed by the server.",
        traffic.commands
    );
    metric!(
        "cachyon_connections_received_total",
        "counter",
        "Total number of client connections accepted by the server.",
        connections_received
    );
    metric!(
        "cachyon_rejected_connections_total",
        "counter",
        "Total number of client connections rejected due to maxclients.",
        rejected_connections
    );
    metric!(
        "cachyon_keyspace_hits_total",
        "counter",
        "Total number of successful key lookups.",
        tally.hits
    );
    metric!(
        "cachyon_keyspace_misses_total",
        "counter",
        "Total number of failed key lookups.",
        tally.misses
    );
    metric!(
        "cachyon_expired_keys_total",
        "counter",
        "Total number of key expiration events.",
        tally.expired_keys
    );
    metric!(
        "cachyon_evicted_keys_total",
        "counter",
        "Total number of keys evicted due to maxmemory.",
        tally.evicted_keys
    );
    metric!(
        "cachyon_net_input_bytes_total",
        "counter",
        "Total number of bytes read from client connections.",
        traffic.input
    );
    metric!(
        "cachyon_net_output_bytes_total",
        "counter",
        "Total number of bytes written to client connections.",
        traffic.output
    );

    let _ = writeln!(out, "# HELP cachyon_db_keys Number of keys in each database.");
    let _ = writeln!(out, "# TYPE cachyon_db_keys gauge");
    for (db, space) in keyspace.iter().enumerate() {
        if space.keys > 0 {
            let _ = writeln!(out, "cachyon_db_keys{{db=\"db{db}\"}} {}", space.keys);
        }
    }

    let _ = writeln!(
        out,
        "# HELP cachyon_db_keys_expiring Number of keys with an expiration set in each database."
    );
    let _ = writeln!(out, "# TYPE cachyon_db_keys_expiring gauge");
    for (db, space) in keyspace.iter().enumerate() {
        if space.keys > 0 {
            let _ = writeln!(
                out,
                "cachyon_db_keys_expiring{{db=\"db{db}\"}} {}",
                space.expires
            );
        }
    }

    metric!(
        "cachyon_persistence_enabled",
        "gauge",
        "Whether on-disk WAL and snapshot persistence is enabled.",
        persistence_enabled
    );
    metric!(
        "cachyon_last_save_timestamp_seconds",
        "gauge",
        "Unix timestamp in seconds of the last successful snapshot save.",
        last_save
    );
    metric!(
        "cachyon_bgsave_in_progress",
        "gauge",
        "Whether a background snapshot save is currently in progress.",
        bgsave_in_progress
    );

    let role_label = if repl.is_replica { "slave" } else { "master" };
    let _ = writeln!(
        out,
        "# HELP cachyon_instance_role Replication role of this Cachyon instance."
    );
    let _ = writeln!(out, "# TYPE cachyon_instance_role gauge");
    let _ = writeln!(out, "cachyon_instance_role{{role=\"{role_label}\"}} 1");

    metric!(
        "cachyon_connected_replicas",
        "gauge",
        "Number of currently connected replicas.",
        repl.connected_replicas
    );
    metric!(
        "cachyon_master_repl_offset",
        "gauge",
        "Current primary replication stream offset in bytes.",
        repl.master_repl_offset
    );
    metric!(
        "cachyon_replica_repl_offset",
        "gauge",
        "Current replica applied replication offset in bytes.",
        repl.replica_repl_offset
    );
    metric!(
        "cachyon_master_link_up",
        "gauge",
        "Whether the replica link to the primary is up (1 = up, 0 = down or master).",
        u8::from(repl.is_replica && repl.master_link_up)
    );

    let cluster = engine.cluster();
    let cluster_enabled = cluster.is_enabled();
    let (cluster_state, cluster_slots_assigned, cluster_known_nodes) = if cluster_enabled {
        let req_full = cluster.require_full_coverage();
        let st = cluster.state_read();
        let (assigned, _ok, _pfail, _fail, state_ok) = st.slot_health(req_full);
        let known = st.nodes.values().filter(|n| !n.handshake).count();
        (u8::from(state_ok), assigned, known)
    } else {
        (0, 0, 0)
    };
    metric!(
        "cachyon_cluster_enabled",
        "gauge",
        "Whether Redis Cluster mode is enabled (1 = enabled, 0 = standalone).",
        u8::from(cluster_enabled)
    );
    metric!(
        "cachyon_cluster_state",
        "gauge",
        "Cluster health state (1 = ok, 0 = fail or standalone).",
        cluster_state
    );
    metric!(
        "cachyon_cluster_slots_assigned",
        "gauge",
        "Number of hash slots currently assigned across the cluster (0..16384).",
        cluster_slots_assigned
    );
    metric!(
        "cachyon_cluster_known_nodes",
        "gauge",
        "Number of known nodes in the cluster topology.",
        cluster_known_nodes
    );

    out
}

/// Returns `true` when the server is ready to serve traffic: always ready on a
/// primary, and ready on a replica once its master link is up (synced).
pub fn is_ready(engine: &Engine) -> bool {
    let repl = snapshot_repl_metrics(engine);
    !repl.is_replica || repl.master_link_up
}

/// Serve Prometheus `/metrics`, `/healthz`, and `/readyz` on `listener` until
/// `shutdown` completes or `engine.lifecycle().stop_requested()` fires.
pub async fn serve_until(
    listener: TcpListener,
    engine: Arc<Engine>,
    shutdown: impl Future<Output = ()>,
) -> io::Result<()> {
    let mut tasks = JoinSet::new();
    tokio::pin!(shutdown);
    loop {
        tokio::select! {
            () = &mut shutdown => break,
            () = engine.lifecycle().stop_requested() => break,
            accepted = listener.accept() => {
                match accepted {
                    Ok((stream, _peer)) => {
                        let engine = Arc::clone(&engine);
                        tasks.spawn(async move {
                            let _ = handle_connection(stream, engine).await;
                        });
                        // Reap any finished connection tasks opportunistically.
                        while tasks.try_join_next().is_some() {}
                    }
                    Err(err) => {
                        tracing::warn!(%err, "metrics HTTP accept failed");
                    }
                }
            }
        }
    }
    // Give brief in-flight scrapes a short window to finish, then cancel any
    // stalled readers so shutdown stays immediate.
    let drain = async {
        while tasks.join_next().await.is_some() {}
    };
    if tokio::time::timeout(Duration::from_millis(200), drain)
        .await
        .is_err()
    {
        tasks.abort_all();
        while tasks.join_next().await.is_some() {}
    }
    Ok(())
}

async fn handle_connection(mut stream: TcpStream, engine: Arc<Engine>) -> io::Result<()> {
    let _ = stream.set_nodelay(true);
    let mut buf = Vec::with_capacity(512);
    let mut chunk = [0u8; 1024];

    let read_result = tokio::time::timeout(READ_TIMEOUT, async {
        loop {
            let n = stream.read(&mut chunk).await?;
            if n == 0 {
                return Ok::<ReadOutcome, io::Error>(ReadOutcome::Eof);
            }
            if buf.len() + n > MAX_HEADER_BYTES {
                // Append up to cap and check if header terminator already arrived.
                let take = MAX_HEADER_BYTES - buf.len();
                buf.extend_from_slice(&chunk[..take]);
                if find_header_end(&buf).is_some() {
                    return Ok(ReadOutcome::Complete);
                }
                return Ok(ReadOutcome::TooLarge);
            }
            buf.extend_from_slice(&chunk[..n]);
            if find_header_end(&buf).is_some() {
                return Ok(ReadOutcome::Complete);
            }
        }
    })
    .await;

    match read_result {
        Err(_) => {
            write_response(
                &mut stream,
                "408 Request Timeout",
                CONTENT_TYPE_PLAIN,
                &[],
                "request timeout\n",
                false,
            )
            .await
        }
        Ok(Err(err)) => Err(err),
        Ok(Ok(ReadOutcome::Eof)) => Ok(()),
        Ok(Ok(ReadOutcome::TooLarge)) => {
            write_response(
                &mut stream,
                "431 Request Header Fields Too Large",
                CONTENT_TYPE_PLAIN,
                &[],
                "request headers too large\n",
                false,
            )
            .await
        }
        Ok(Ok(ReadOutcome::Complete)) => {
            let Some(request_line) = first_line(&buf) else {
                return write_response(
                    &mut stream,
                    "400 Bad Request",
                    CONTENT_TYPE_PLAIN,
                    &[],
                    "bad request\n",
                    false,
                )
                .await;
            };
            let mut parts = request_line.split_ascii_whitespace();
            let (Some(method), Some(target), Some(version), None) =
                (parts.next(), parts.next(), parts.next(), parts.next())
            else {
                return write_response(
                    &mut stream,
                    "400 Bad Request",
                    CONTENT_TYPE_PLAIN,
                    &[],
                    "bad request\n",
                    false,
                )
                .await;
            };
            if !version.starts_with("HTTP/1.") {
                return write_response(
                    &mut stream,
                    "400 Bad Request",
                    CONTENT_TYPE_PLAIN,
                    &[],
                    "unsupported HTTP version\n",
                    false,
                )
                .await;
            }
            let head_only = match method {
                "GET" => false,
                "HEAD" => true,
                _ => {
                    return write_response(
                        &mut stream,
                        "405 Method Not Allowed",
                        CONTENT_TYPE_PLAIN,
                        &[("Allow", "GET, HEAD")],
                        "method not allowed\n",
                        false,
                    )
                    .await;
                }
            };
            let path = target.split('?').next().unwrap_or(target);
            match path {
                "/metrics" => {
                    let body = render_prometheus(&engine);
                    write_response(
                        &mut stream,
                        "200 OK",
                        CONTENT_TYPE_PROMETHEUS,
                        &[],
                        &body,
                        head_only,
                    )
                    .await
                }
                "/healthz" => {
                    write_response(
                        &mut stream,
                        "200 OK",
                        CONTENT_TYPE_PLAIN,
                        &[],
                        "ok\n",
                        head_only,
                    )
                    .await
                }
                "/readyz" => {
                    if is_ready(&engine) {
                        write_response(
                            &mut stream,
                            "200 OK",
                            CONTENT_TYPE_PLAIN,
                            &[],
                            "ready\n",
                            head_only,
                        )
                        .await
                    } else {
                        write_response(
                            &mut stream,
                            "503 Service Unavailable",
                            CONTENT_TYPE_PLAIN,
                            &[],
                            "replica not synced\n",
                            head_only,
                        )
                        .await
                    }
                }
                _ => {
                    write_response(
                        &mut stream,
                        "404 Not Found",
                        CONTENT_TYPE_PLAIN,
                        &[],
                        "not found\n",
                        head_only,
                    )
                    .await
                }
            }
        }
    }
}

enum ReadOutcome {
    Complete,
    Eof,
    TooLarge,
}

fn find_header_end(buf: &[u8]) -> Option<usize> {
    buf.windows(4).position(|w| w == b"\r\n\r\n")
}

fn first_line(buf: &[u8]) -> Option<&str> {
    let end = buf.windows(2).position(|w| w == b"\r\n")?;
    std::str::from_utf8(&buf[..end]).ok()
}

async fn write_response(
    stream: &mut TcpStream,
    status: &str,
    content_type: &str,
    extra_headers: &[(&str, &str)],
    body: &str,
    head_only: bool,
) -> io::Result<()> {
    let mut header = format!(
        "HTTP/1.1 {status}\r\nContent-Type: {content_type}\r\nContent-Length: {}\r\nConnection: close\r\n",
        body.len()
    );
    for (k, v) in extra_headers {
        let _ = write!(header, "{k}: {v}\r\n");
    }
    header.push_str("\r\n");
    stream.write_all(header.as_bytes()).await?;
    if !head_only && !body.is_empty() {
        stream.write_all(body.as_bytes()).await?;
    }
    stream.flush().await
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::store::Store;

    #[test]
    fn prometheus_output_contains_all_expected_families() {
        let engine = Engine::new(Store::new(2));
        let text = render_prometheus(&engine);
        for name in [
            "cachyon_up",
            "cachyon_uptime_in_seconds",
            "cachyon_connected_clients",
            "cachyon_max_clients",
            "cachyon_blocked_clients",
            "cachyon_used_memory_bytes",
            "cachyon_used_memory_cow_bytes",
            "cachyon_maxmemory_bytes",
            "cachyon_commands_processed_total",
            "cachyon_connections_received_total",
            "cachyon_rejected_connections_total",
            "cachyon_keyspace_hits_total",
            "cachyon_keyspace_misses_total",
            "cachyon_expired_keys_total",
            "cachyon_evicted_keys_total",
            "cachyon_net_input_bytes_total",
            "cachyon_net_output_bytes_total",
            "cachyon_db_keys",
            "cachyon_db_keys_expiring",
            "cachyon_persistence_enabled",
            "cachyon_last_save_timestamp_seconds",
            "cachyon_bgsave_in_progress",
            "cachyon_instance_role",
            "cachyon_connected_replicas",
            "cachyon_master_repl_offset",
            "cachyon_replica_repl_offset",
            "cachyon_master_link_up",
        ] {
            assert!(text.contains(&format!("# HELP {name} ")), "missing HELP for {name}");
            assert!(text.contains(&format!("# TYPE {name} ")), "missing TYPE for {name}");
        }
        assert!(text.contains("cachyon_up 1\n"));
        assert!(text.contains("cachyon_instance_role{role=\"master\"} 1\n"));
        assert!(text.contains("cachyon_master_link_up 0\n"));
    }
}
