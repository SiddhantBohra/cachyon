//! `CONFIG GET|SET|RESETSTAT|REWRITE|HELP`.
//!
//! Cachyon is configured on its command line, and has far fewer settings
//! than Redis. `CONFIG` knows exactly the ones in [`PARAMETERS`], each of
//! which is true of the running server:
//!
//! * what a running server can be told to change (`maxclients`, `maxmemory`,
//!   `maxmemory-policy`, and `lua-time-limit` with its newer name
//!   `busy-reply-threshold`) is read and set here, and the change takes effect
//!   at once;
//! * how the server was started (`port`, `bind`, `dir`, `appendonly`,
//!   `appendfsync`) is reported and cannot be changed without starting it
//!   again;
//! * what Cachyon is (sixteen databases, no password, no keyspace
//!   notifications, no idle timeout, nothing saved on a schedule) is reported
//!   as the value Redis has for the same thing.
//!
//! A parameter of Redis that is not here is not reported by `CONFIG GET`
//! (an invented value would be a lie) and is unknown to `CONFIG SET`. One
//! that is here and cannot be changed is refused in the words Redis has
//! for its own immutable settings, so a client is never told `+OK` for a
//! change that did not happen.

use super::keyspace::glob_match;
use crate::acl::Acl;
use crate::config_file::{self, parse_memory_bytes, RewriteState};
use crate::diagnostics;
use crate::engine::{c_str, error_from_bytes, parse_i64, wrong_arity, Engine, Reply, SYNTAX};
use crate::persist::FsyncPolicy;
use crate::resp::Resp;
use crate::store::EvictionPolicy;
use bytes::Bytes;
use std::time::Duration;

const HELP: &[&str] = &[
    "CONFIG <subcommand> [<arg> [value] [opt] ...]. Subcommands are:",
    "GET <pattern>",
    "    Return parameters matching the glob-like <pattern> and their values.",
    "SET <directive> <value>",
    "    Set the configuration <directive> to <value>.",
    "RESETSTAT",
    "    Reset statistics reported by the INFO command.",
    "REWRITE",
    "    Rewrite the configuration file.",
    "HELP",
    "    Print this help.",
];

/// What a parameter is the name of.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Setting {
    /// A fact about Cachyon, with the value Redis gives the same thing.
    Fixed(&'static str),
    /// Most clients connected at once.
    MaxClients,
    /// Memory limit in bytes (`0` = unlimited).
    MaxMemory,
    /// Eviction policy when `used_memory > maxmemory`.
    MaxMemoryPolicy,
    /// Prometheus metrics HTTP bind address (`--metrics-bind`).
    MetricsBind,
    /// Prometheus metrics HTTP port (`--metrics-port`, `0` = disabled).
    MetricsPort,
    /// Milliseconds a script may run before the server answers that it is
    /// busy.
    ScriptTimeLimit,
    /// Whether changes are logged (`--dir`).
    AppendOnly,
    /// When the log is fsynced (`--appendfsync`).
    AppendFsync,
    /// Where the log and the snapshots are (`--dir`).
    Dir,
    /// The port and the address the server listens on (`--port`, `--bind`).
    Port,
    Bind,
    /// Password of the `default` user (`--requirepass`).
    RequirePass,
    /// Password used by a replica to authenticate with its primary.
    MasterAuth,
    /// Whether a replica rejects client write commands (`yes` by default).
    ReplicaReadOnly,
    /// Replication backlog ring buffer size in bytes (1 MiB by default).
    ReplBacklogSize,
    /// Interval in seconds between primary keepalive PINGs to replicas.
    ReplPingReplicaPeriod,
    /// Replication link idle timeout in seconds.
    ReplTimeout,
    /// Minimum online healthy replicas required for a primary to accept writes.
    MinReplicasToWrite,
    /// Maximum replica ACK lag in seconds for `min-replicas-to-write`.
    MinReplicasMaxLag,
    /// One of the slow log settings (`crate::diagnostics`).
    Slowlog(&'static str),
    /// Cluster settings (`crate::cluster`).
    ClusterEnabled,
    ClusterConfigFile,
    ClusterNodeTimeout,
    ClusterPort,
    ClusterReplicaNoFailover,
    ClusterRequireFullCoverage,
    /// Maximum remembered keys in the `CLIENT TRACKING` table (`0` = unlimited).
    TrackingTableMaxKeys,
}

/// Every parameter `CONFIG` knows, by name. Two names may be one setting.
const PARAMETERS: &[(&str, Setting)] = &[
    ("appendfsync", Setting::AppendFsync),
    ("appendonly", Setting::AppendOnly),
    ("bind", Setting::Bind),
    ("busy-reply-threshold", Setting::ScriptTimeLimit),
    ("cluster-config-file", Setting::ClusterConfigFile),
    ("cluster-enabled", Setting::ClusterEnabled),
    ("cluster-node-timeout", Setting::ClusterNodeTimeout),
    ("cluster-port", Setting::ClusterPort),
    ("cluster-replica-no-failover", Setting::ClusterReplicaNoFailover),
    ("cluster-require-full-coverage", Setting::ClusterRequireFullCoverage),
    ("cluster-slave-no-failover", Setting::ClusterReplicaNoFailover),
    ("databases", Setting::Fixed("16")),
    ("dir", Setting::Dir),
    ("lua-time-limit", Setting::ScriptTimeLimit),
    ("masterauth", Setting::MasterAuth),
    ("maxclients", Setting::MaxClients),
    ("maxmemory", Setting::MaxMemory),
    ("maxmemory-policy", Setting::MaxMemoryPolicy),
    ("metrics-bind", Setting::MetricsBind),
    ("metrics-port", Setting::MetricsPort),
    ("min-replicas-max-lag", Setting::MinReplicasMaxLag),
    ("min-replicas-to-write", Setting::MinReplicasToWrite),
    ("notify-keyspace-events", Setting::Fixed("")),
    ("port", Setting::Port),
    ("proto-max-bulk-len", Setting::Fixed("536870912")),
    ("repl-backlog-size", Setting::ReplBacklogSize),
    ("repl-ping-replica-period", Setting::ReplPingReplicaPeriod),
    ("repl-timeout", Setting::ReplTimeout),
    ("replica-read-only", Setting::ReplicaReadOnly),
    ("requirepass", Setting::RequirePass),
    ("save", Setting::Fixed("")),
    ("slave-read-only", Setting::ReplicaReadOnly),
    ("slowlog-entry-max-argc", Setting::Slowlog("slowlog-entry-max-argc")),
    ("slowlog-entry-max-string-len", Setting::Slowlog("slowlog-entry-max-string-len")),
    ("slowlog-log-slower-than", Setting::Slowlog("slowlog-log-slower-than")),
    ("slowlog-max-len", Setting::Slowlog("slowlog-max-len")),
    ("timeout", Setting::Fixed("0")),
    ("tracking-table-max-keys", Setting::TrackingTableMaxKeys),
];

/// The parameter called `name`, compared without regard to case.
fn parameter(name: &[u8]) -> Option<(&'static str, Setting)> {
    PARAMETERS
        .iter()
        .copied()
        .find(|(parameter, _)| parameter.as_bytes().eq_ignore_ascii_case(name))
}

/// The value of `setting` now, or `None` if this server has none: it does
/// not log (`dir`, `appendfsync`), or does not listen (`port`, `bind`).
fn value(engine: &Engine, acl: Option<&Acl>, setting: Setting) -> Option<Resp> {
    Some(match setting {
        Setting::Fixed(value) => Resp::bulk(value),
        Setting::MaxClients => Resp::bulk(engine.stats().max_clients().to_string()),
        Setting::MaxMemory => Resp::bulk(engine.store().maxmemory().to_string()),
        Setting::MaxMemoryPolicy => Resp::bulk(engine.store().maxmemory_policy().as_str()),
        Setting::MetricsBind => Resp::bulk(engine.metrics_bind()),
        Setting::MetricsPort => Resp::bulk(engine.metrics_port().to_string()),
        Setting::ScriptTimeLimit => Resp::bulk(engine.script_time_limit().as_millis().to_string()),
        Setting::AppendOnly => Resp::bulk(if engine.journal().is_some() { "yes" } else { "no" }),
        Setting::AppendFsync => Resp::bulk(match engine.journal()?.policy() {
            FsyncPolicy::Always => "always",
            FsyncPolicy::EverySec => "everysec",
        }),
        Setting::Dir => Resp::bulk(engine.journal()?.dir().path().display().to_string()),
        Setting::Port => Resp::bulk(engine.stats().listening()?.port().to_string()),
        Setting::Bind => Resp::bulk(engine.stats().listening()?.ip().to_string()),
        Setting::RequirePass => match acl {
            Some(acl) => Resp::Bulk(acl.requirepass()),
            None => Resp::bulk(""),
        },
        Setting::MasterAuth => Resp::bulk(engine.replication().masterauth()),
        Setting::ReplicaReadOnly => {
            Resp::bulk(if engine.replication().replica_read_only() { "yes" } else { "no" })
        }
        Setting::ReplBacklogSize => Resp::bulk(engine.replication().repl_backlog_size().to_string()),
        Setting::ReplPingReplicaPeriod => {
            Resp::bulk(engine.replication().repl_ping_replica_period().to_string())
        }
        Setting::ReplTimeout => Resp::bulk(engine.replication().repl_timeout().to_string()),
        Setting::MinReplicasToWrite => {
            Resp::bulk(engine.replication().min_replicas_to_write().to_string())
        }
        Setting::MinReplicasMaxLag => {
            Resp::bulk(engine.replication().min_replicas_max_lag().to_string())
        }
        Setting::Slowlog(name) => {
            let value = engine
                .diagnostics()
                .settings()
                .into_iter()
                .find(|(setting, _)| *setting == name)?
                .1;
            Resp::bulk(value)
        }
        Setting::ClusterEnabled => {
            Resp::bulk(if engine.cluster().is_enabled() { "yes" } else { "no" })
        }
        Setting::ClusterConfigFile => {
            Resp::bulk(engine.cluster().config_file().display().to_string())
        }
        Setting::ClusterNodeTimeout => {
            Resp::bulk(engine.cluster().node_timeout_ms().to_string())
        }
        Setting::ClusterPort => Resp::bulk(engine.cluster().configured_port().to_string()),
        Setting::ClusterReplicaNoFailover => Resp::bulk(
            if engine.cluster().replica_no_failover() {
                "yes"
            } else {
                "no"
            },
        ),
        Setting::ClusterRequireFullCoverage => Resp::bulk(
            if engine.cluster().require_full_coverage() {
                "yes"
            } else {
                "no"
            },
        ),
        Setting::TrackingTableMaxKeys => {
            Resp::bulk(engine.store().tracking_table_max_keys().to_string())
        }
    })
}

pub(crate) fn config(engine: &Engine, args: &[Bytes]) -> Reply {
    config_with_acl(engine, None, args)
}

pub(crate) fn config_with_acl(engine: &Engine, acl: Option<&Acl>, args: &[Bytes]) -> Reply {
    let [subcommand, rest @ ..] = args else {
        return Err(wrong_arity("config"));
    };
    let no_arguments = |name: &str| if rest.is_empty() { Ok(()) } else { Err(wrong_arity(name)) };
    match subcommand.to_ascii_uppercase().as_slice() {
        b"GET" if !rest.is_empty() => Ok(get(engine, acl, rest)),
        b"GET" => Err(wrong_arity("config|get")),
        b"SET" => set(engine, acl, rest),
        b"RESETSTAT" => {
            no_arguments("config|resetstat")?;
            engine.stats().reset(engine.store());
            Ok(Resp::ok())
        }
        b"REWRITE" => {
            no_arguments("config|rewrite")?;
            rewrite(engine, acl)
        }
        b"HELP" => {
            no_arguments("config|help")?;
            Ok(Resp::Array(HELP.iter().map(|line| Resp::simple(line)).collect()))
        }
        _ => {
            let name = c_str(subcommand);
            let name = &name[..name.len().min(128)];
            Err(error_from_bytes(&[b"ERR unknown subcommand '", name, b"'. Try CONFIG HELP."].concat()))
        }
    }
}

/// `CONFIG GET pattern [pattern ...]`: a map of names to values (a flat
/// array of name/value pairs to a RESP2 connection), in pattern order and
/// each parameter once. A pattern with no wildcard is looked up as it is
/// and echoed as the client spelled it, so a client can see which name it
/// asked for; a pattern with one is matched against the names, which are
/// reported in lower case. An unknown name matches nothing, which is not an
/// error.
fn get(engine: &Engine, acl: Option<&Acl>, patterns: &[Bytes]) -> Resp {
    let mut found = Vec::new();
    let mut reported: Vec<&'static str> = Vec::new();
    let mut report = |name: &'static str, spelled: Resp, setting: Setting| {
        if !reported.contains(&name) {
            if let Some(value) = value(engine, acl, setting) {
                reported.push(name);
                found.push(spelled);
                found.push(value);
            }
        }
    };
    for pattern in patterns {
        let pattern = c_str(pattern);
        if pattern.iter().any(|byte| matches!(byte, b'*' | b'?' | b'[')) {
            // Names are matched without regard to case, as Redis matches
            // them.
            let pattern = pattern.to_ascii_lowercase();
            for &(name, setting) in PARAMETERS {
                if glob_match(&pattern, name.as_bytes()) {
                    report(name, Resp::bulk(name), setting);
                }
            }
        } else if let Some((name, setting)) = parameter(pattern) {
            report(name, Resp::Bulk(Bytes::copy_from_slice(pattern)), setting);
        }
    }
    Resp::Map(found)
}

/// `CONFIG SET name value [name value ...]`: all of the changes, or none.
///
/// As in Redis, the names are looked at first, in order: one that is
/// unknown, cannot be changed, or is given twice (under either of its
/// names) ends the command. Then the values are, in order. Only when every
/// value is good is anything changed.
fn set(engine: &Engine, acl: Option<&Acl>, args: &[Bytes]) -> Reply {
    // One name without a value is Redis's arity error; an odd number of
    // arguments after that is a syntax error.
    if args.len() < 2 {
        return Err(wrong_arity("config|set"));
    }
    if !args.len().is_multiple_of(2) {
        return Err(Resp::error(SYNTAX));
    }
    let failed = |name: &[u8], why: &str| {
        error_from_bytes(
            &[b"ERR CONFIG SET failed (possibly related to argument '", name, b"') - ", why.as_bytes()].concat(),
        )
    };
    let mut settings: Vec<Setting> = Vec::new();
    for pair in args.chunks_exact(2) {
        let name = c_str(&pair[0]);
        let Some((_, setting)) = parameter(name) else {
            return Err(error_from_bytes(
                &[b"ERR Unknown option or number of arguments for CONFIG SET - '", name, b"'"].concat(),
            ));
        };
        match setting {
            Setting::MaxClients
            | Setting::MaxMemory
            | Setting::MaxMemoryPolicy
            | Setting::ScriptTimeLimit
            | Setting::MasterAuth
            | Setting::ReplicaReadOnly
            | Setting::ReplBacklogSize
            | Setting::ReplPingReplicaPeriod
            | Setting::ReplTimeout
            | Setting::MinReplicasToWrite
            | Setting::MinReplicasMaxLag
            | Setting::Slowlog(_)
            | Setting::ClusterNodeTimeout
            | Setting::ClusterReplicaNoFailover
            | Setting::ClusterRequireFullCoverage
            | Setting::TrackingTableMaxKeys => {}
            Setting::RequirePass if acl.is_some() => {}
            // Redis fsyncs as it is told from one write to the next;
            // Cachyon's log is opened with its policy and keeps it.
            Setting::AppendFsync if engine.journal().is_some() => {
                return Err(failed(name, "the fsync policy is set when the server starts (--appendfsync)"));
            }
            Setting::AppendFsync => {
                return Err(failed(name, "the server does not log: it was started without --dir"));
            }
            _ => return Err(failed(name, "can't set immutable config")),
        }
        if settings.contains(&setting) {
            return Err(failed(name, "duplicate parameter"));
        }
        settings.push(setting);
    }
    enum Change<'a> {
        MaxClients(u64),
        MaxMemory(u64),
        MaxMemoryPolicy(EvictionPolicy),
        ScriptTimeLimit(u64),
        RequirePass(&'a Bytes),
        MasterAuth(String),
        ReplicaReadOnly(bool),
        ReplBacklogSize(u64),
        ReplPingReplicaPeriod(u64),
        ReplTimeout(u64),
        MinReplicasToWrite(u64),
        MinReplicasMaxLag(u64),
        Slowlog(diagnostics::Setting),
        ClusterNodeTimeout(u64),
        ClusterReplicaNoFailover(bool),
        ClusterRequireFullCoverage(bool),
        TrackingTableMaxKeys(u64),
    }
    let mut changes: Vec<Change<'_>> = Vec::new();
    for (pair, &setting) in args.chunks_exact(2).zip(&settings) {
        let name = c_str(&pair[0]);
        if setting == Setting::RequirePass {
            changes.push(Change::RequirePass(&pair[1]));
            continue;
        }
        if setting == Setting::MasterAuth {
            changes.push(Change::MasterAuth(String::from_utf8_lossy(&pair[1]).into_owned()));
            continue;
        }
        if setting == Setting::ReplicaReadOnly {
            let val = c_str(&pair[1]);
            let enabled = if val.eq_ignore_ascii_case(b"yes") {
                true
            } else if val.eq_ignore_ascii_case(b"no") {
                false
            } else {
                return Err(failed(name, "argument must be 'yes' or 'no'"));
            };
            changes.push(Change::ReplicaReadOnly(enabled));
            continue;
        }
        if setting == Setting::ReplBacklogSize {
            let Some(bytes) = parse_memory_bytes(&pair[1]) else {
                return Err(failed(name, "argument couldn't be parsed into a memory size"));
            };
            if bytes == 0 {
                return Err(failed(name, "argument must be at least 1"));
            }
            changes.push(Change::ReplBacklogSize(bytes));
            continue;
        }
        if setting == Setting::MaxMemory {
            let Some(bytes) = parse_memory_bytes(&pair[1]) else {
                return Err(failed(name, "argument couldn't be parsed into a memory size"));
            };
            changes.push(Change::MaxMemory(bytes));
            continue;
        }
        if setting == Setting::MaxMemoryPolicy {
            let Some(policy) = EvictionPolicy::parse(&pair[1]) else {
                return Err(failed(
                    name,
                    "argument must be one of the following: noeviction, allkeys-lru, volatile-lru, allkeys-random, volatile-random, volatile-ttl",
                ));
            };
            changes.push(Change::MaxMemoryPolicy(policy));
            continue;
        }
        if let Setting::Slowlog(canonical) = setting {
            match diagnostics::Setting::parse(canonical.as_bytes(), &pair[1]) {
                Some(Ok(parsed)) => changes.push(Change::Slowlog(parsed)),
                Some(Err(why)) => return Err(failed(name, &why)),
                None => {}
            }
            continue;
        }
        if setting == Setting::ClusterReplicaNoFailover {
            let val = c_str(&pair[1]);
            let enabled = if val.eq_ignore_ascii_case(b"yes") {
                true
            } else if val.eq_ignore_ascii_case(b"no") {
                false
            } else {
                return Err(failed(name, "argument must be 'yes' or 'no'"));
            };
            changes.push(Change::ClusterReplicaNoFailover(enabled));
            continue;
        }
        if setting == Setting::ClusterRequireFullCoverage {
            let val = c_str(&pair[1]);
            let enabled = if val.eq_ignore_ascii_case(b"yes") {
                true
            } else if val.eq_ignore_ascii_case(b"no") {
                false
            } else {
                return Err(failed(name, "argument must be 'yes' or 'no'"));
            };
            changes.push(Change::ClusterRequireFullCoverage(enabled));
            continue;
        }
        let (least, most) = match setting {
            Setting::MaxClients => (1, i64::from(u32::MAX)),
            Setting::ReplPingReplicaPeriod | Setting::ReplTimeout => (1, i64::from(u32::MAX)),
            Setting::ClusterNodeTimeout => (1, i64::MAX),
            _ => (0, i64::MAX),
        };
        let Some(value) = parse_i64(&pair[1]) else {
            return Err(failed(name, "argument couldn't be parsed into an integer"));
        };
        if !(least..=most).contains(&value) {
            return Err(failed(name, &format!("argument must be between {least} and {most} inclusive")));
        }
        changes.push(match setting {
            Setting::MaxClients => Change::MaxClients(value as u64),
            Setting::ReplPingReplicaPeriod => Change::ReplPingReplicaPeriod(value as u64),
            Setting::ReplTimeout => Change::ReplTimeout(value as u64),
            Setting::MinReplicasToWrite => Change::MinReplicasToWrite(value as u64),
            Setting::MinReplicasMaxLag => Change::MinReplicasMaxLag(value as u64),
            Setting::ClusterNodeTimeout => Change::ClusterNodeTimeout(value as u64),
            Setting::TrackingTableMaxKeys => Change::TrackingTableMaxKeys(value as u64),
            _ => Change::ScriptTimeLimit(value as u64),
        });
    }
    for change in changes {
        match change {
            Change::MaxClients(value) => engine.stats().set_max_clients(usize::try_from(value).unwrap_or(usize::MAX)),
            Change::MaxMemory(bytes) => engine.store().set_maxmemory(bytes),
            Change::MaxMemoryPolicy(policy) => engine.store().set_maxmemory_policy(policy),
            Change::ScriptTimeLimit(value) => engine.set_script_time_limit(Duration::from_millis(value)),
            Change::RequirePass(password) => {
                if let Some(acl) = acl {
                    acl.set_requirepass(password);
                }
            }
            Change::MasterAuth(password) => engine.replication().set_masterauth(password),
            Change::ReplicaReadOnly(enabled) => engine.replication().set_replica_read_only(enabled),
            Change::ReplBacklogSize(bytes) => engine.replication().set_repl_backlog_size(bytes),
            Change::ReplPingReplicaPeriod(secs) => {
                engine.replication().set_repl_ping_replica_period(secs)
            }
            Change::ReplTimeout(secs) => engine.replication().set_repl_timeout(secs),
            Change::MinReplicasToWrite(n) => engine.replication().set_min_replicas_to_write(n),
            Change::MinReplicasMaxLag(secs) => engine.replication().set_min_replicas_max_lag(secs),
            Change::Slowlog(setting) => engine.diagnostics().set(setting),
            Change::ClusterNodeTimeout(ms) => engine.cluster().set_node_timeout_ms(ms),
            Change::ClusterReplicaNoFailover(yes) => {
                engine.cluster().set_replica_no_failover(yes)
            }
            Change::ClusterRequireFullCoverage(yes) => {
                engine.cluster().set_require_full_coverage(yes)
            }
            Change::TrackingTableMaxKeys(max) => engine.store().set_tracking_table_max_keys(max),
        }
    }
    Ok(Resp::ok())
}

/// Apply startup slowlog settings parsed from `cachyon.conf` or CLI flags.
pub fn apply_slowlog_settings(
    engine: &Engine,
    slower_than: Option<i64>,
    max_len: Option<u64>,
    entry_max_argc: Option<u64>,
    entry_max_string_len: Option<u64>,
) {
    let apply = |name: &[u8], val: String| {
        if let Some(Ok(parsed)) = diagnostics::Setting::parse(name, val.as_bytes()) {
            engine.diagnostics().set(parsed);
        }
    };
    if let Some(v) = slower_than {
        apply(b"slowlog-log-slower-than", v.to_string());
    }
    if let Some(v) = max_len {
        apply(b"slowlog-max-len", v.to_string());
    }
    if let Some(v) = entry_max_argc {
        apply(b"slowlog-entry-max-argc", v.to_string());
    }
    if let Some(v) = entry_max_string_len {
        apply(b"slowlog-entry-max-string-len", v.to_string());
    }
}

fn current_replicaof(engine: &Engine) -> Option<(String, u16)> {
    let Resp::Array(items) = engine.replication().role_reply() else {
        return None;
    };
    let [Resp::Bulk(role), Resp::Bulk(host), Resp::Integer(port), ..] = items.as_slice() else {
        return None;
    };
    if role.as_ref() == b"slave" {
        let host = String::from_utf8_lossy(host).into_owned();
        let port = u16::try_from(*port).ok()?;
        Some((host, port))
    } else {
        None
    }
}

fn rewrite(engine: &Engine, acl: Option<&Acl>) -> Reply {
    let Some(path) = engine.config_file() else {
        return Err(Resp::error("ERR The server is running without a config file"));
    };
    let _guard = engine.lock_config_rewrite();
    let diag = engine.diagnostics().settings();
    let diag_val = |name: &str| {
        diag.iter()
            .find(|(k, _)| *k == name)
            .map(|(_, v)| v.as_str())
    };
    let state = RewriteState {
        maxclients: engine.stats().max_clients(),
        maxmemory: engine.store().maxmemory(),
        maxmemory_policy: engine.store().maxmemory_policy(),
        lua_time_limit: engine.script_time_limit().as_millis() as u64,
        requirepass: acl
            .map(|a| String::from_utf8_lossy(&a.requirepass()).into_owned())
            .unwrap_or_default(),
        masterauth: engine.replication().masterauth(),
        replica_read_only: engine.replication().replica_read_only(),
        repl_backlog_size: engine.replication().repl_backlog_size(),
        repl_ping_replica_period: engine.replication().repl_ping_replica_period(),
        repl_timeout: engine.replication().repl_timeout(),
        min_replicas_to_write: engine.replication().min_replicas_to_write(),
        min_replicas_max_lag: engine.replication().min_replicas_max_lag(),
        slowlog_log_slower_than: diag_val("slowlog-log-slower-than")
            .and_then(|v| v.parse().ok())
            .unwrap_or(config_file::DEFAULT_SLOWLOG_SLOWER_THAN),
        slowlog_max_len: diag_val("slowlog-max-len")
            .and_then(|v| v.parse().ok())
            .unwrap_or(config_file::DEFAULT_SLOWLOG_MAX_LEN),
        slowlog_entry_max_argc: diag_val("slowlog-entry-max-argc")
            .and_then(|v| v.parse().ok())
            .unwrap_or(config_file::DEFAULT_SLOWLOG_ENTRY_MAX_ARGC),
        slowlog_entry_max_string_len: diag_val("slowlog-entry-max-string-len")
            .and_then(|v| v.parse().ok())
            .unwrap_or(config_file::DEFAULT_SLOWLOG_ENTRY_MAX_STRING_LEN),
        replicaof: current_replicaof(engine),
        cluster_node_timeout: engine.cluster().node_timeout_ms(),
        cluster_replica_no_failover: engine.cluster().replica_no_failover(),
        cluster_require_full_coverage: engine.cluster().require_full_coverage(),
        tracking_table_max_keys: engine.store().tracking_table_max_keys(),
    };
    match config_file::rewrite_config_file(&path, &state) {
        Ok(()) => Ok(Resp::ok()),
        Err(err) => Err(Resp::error(format!("ERR Rewriting config file: {err}"))),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::commands::testutil::{bulks, engine, run};

    fn error(reply: Resp) -> String {
        match reply {
            Resp::Error(message) => String::from_utf8_lossy(&message).into_owned(),
            other => panic!("not an error: {other:?}"),
        }
    }

    fn raw(e: &Engine, args: &[&[u8]]) -> Resp {
        let args: Vec<Bytes> = args.iter().map(|arg| Bytes::copy_from_slice(arg)).collect();
        e.execute(&args)
    }

    #[test]
    fn get_reports_what_is_true_of_the_server() {
        let e = engine();
        assert_eq!(run(&e, "CONFIG GET databases"), bulks(&["databases", "16"]));
        assert_eq!(run(&e, "CONFIG GET maxmemory-policy"), bulks(&["maxmemory-policy", "noeviction"]));
        assert_eq!(run(&e, "CONFIG GET proto-max-bulk-len"), bulks(&["proto-max-bulk-len", "536870912"]));
        assert_eq!(run(&e, "CONFIG GET maxclients"), bulks(&["maxclients", "10000"]));
        assert_eq!(run(&e, "CONFIG GET lua-time-limit"), bulks(&["lua-time-limit", "5000"]));
        assert_eq!(run(&e, "CONFIG GET busy-reply-threshold"), bulks(&["busy-reply-threshold", "5000"]));
        assert_eq!(run(&e, "CONFIG GET appendonly"), bulks(&["appendonly", "no"]));
        assert_eq!(
            run(&e, "CONFIG GET tracking-table-max-keys"),
            bulks(&["tracking-table-max-keys", "1000000"])
        );
        // A name is echoed as it was spelled, and reported once.
        assert_eq!(run(&e, "CONFIG GET MaxClients maxclients"), bulks(&["MaxClients", "10000"]));
        assert_eq!(run(&e, "CONFIG GET MAXCLIENT?"), bulks(&["maxclients", "10000"]));
        assert_eq!(
            run(&e, "CONFIG GET maxmemory* nosuch maxmemory"),
            bulks(&["maxmemory", "0", "maxmemory-policy", "noeviction"])
        );
        assert_eq!(
            run(&e, "CONFIG GET *time-limit* busy*"),
            bulks(&["lua-time-limit", "5000", "busy-reply-threshold", "5000"])
        );
        // What Cachyon has no value for is not reported: no log, no
        // listener, and settings of Redis it does not have.
        for line in ["CONFIG GET dir", "CONFIG GET appendfsync", "CONFIG GET port", "CONFIG GET bind",
            "CONFIG GET hz", "CONFIG GET nosuch", "CONFIG GET io-threads"]
        {
            assert_eq!(run(&e, line), Resp::Array(Vec::new()), "{line}");
        }
        assert_eq!(raw(&e, &[b"CONFIG", b"GET", b""]), Resp::Array(Vec::new()));
        // Every parameter has its place in the list, in name order.
        assert!(PARAMETERS.windows(2).all(|pair| pair[0].0 < pair[1].0));
        let Resp::Array(all) = run(&e, "CONFIG GET *") else { panic!() };
        assert_eq!(all.len(), 2 * (PARAMETERS.len() - 4));
    }

    /// What `CONFIG GET` answered when every setting was a constant, which
    /// it still answers for those that are.
    #[test]
    fn get_reports_the_constant_settings() {
        let e = engine();
        for (line, name, value) in [
            ("CONFIG GET maxmemory", "maxmemory", "0"),
            ("CONFIG GET maxmemory-policy", "maxmemory-policy", "noeviction"),
            ("CONFIG GET requirepass", "requirepass", ""),
            ("CONFIG GET timeout", "timeout", "0"),
            ("CONFIG GET notify-keyspace-events", "notify-keyspace-events", ""),
            ("CONFIG GET save", "save", ""),
            ("CONFIG GET databases", "databases", "16"),
        ] {
            assert_eq!(run(&e, line), bulks(&[name, value]), "{line}");
        }
        // Names are matched without regard to case, and a plain name is echoed
        // as the client spelled it.
        assert_eq!(run(&e, "CONFIG GET MAXMEMORY"), bulks(&["MAXMEMORY", "0"]));
        assert_eq!(run(&e, "CONFIG GET MaxMemory"), bulks(&["MaxMemory", "0"]));
        // A wildcard reports the names in lower case, in table order.
        assert_eq!(run(&e, "CONFIG GET maxmemory*"), bulks(&["maxmemory", "0", "maxmemory-policy", "noeviction"]));
        assert_eq!(run(&e, "CONFIG GET *base*"), bulks(&["databases", "16"]));
        // An unknown name matches nothing, which is not an error, and each
        // parameter is reported once, in pattern order.
        assert_eq!(run(&e, "CONFIG GET nosuch"), Resp::Array(vec![]));
        assert_eq!(run(&e, "CONFIG GET nosuch1 nosuch2"), Resp::Array(vec![]));
        assert_eq!(run(&e, "CONFIG GET timeout maxmemory timeout"), bulks(&["timeout", "0", "maxmemory", "0"]));
    }

    /// The settings that are constants are refused, as every setting was
    /// when all of them were.
    #[test]
    fn set_refuses_the_constant_settings() {
        let e = engine();
        let immutable = |name: &str| {
            format!("ERR CONFIG SET failed (possibly related to argument '{name}') - can't set immutable config")
        };
        assert_eq!(error(run(&e, "CONFIG SET databases 1")), immutable("databases"));
        assert_eq!(error(run(&e, "CONFIG SET save 60")), immutable("save"));
        assert_eq!(error(run(&e, "CONFIG SET timeout 0 save x")), immutable("timeout"));
        // An odd number of arguments is a syntax error, before any name is
        // looked at.
        assert_eq!(error(run(&e, "CONFIG SET nosuch 1 x")), "ERR syntax error");
        for line in ["CONFIG SET", "CONFIG SET maxmemory"] {
            assert_eq!(error(run(&e, line)), "ERR wrong number of arguments for 'config|set' command");
        }
        // The names are looked at in order, and an unknown one is told
        // from one that cannot be set.
        assert_eq!(
            error(run(&e, "CONFIG SET nosuch 1 databases 2")),
            "ERR Unknown option or number of arguments for CONFIG SET - 'nosuch'"
        );
        assert_eq!(error(run(&e, "CONFIG SET databases 2 nosuch 1")), immutable("databases"));
        assert_eq!(error(run(&e, "CONFIG SET Databases 1")), immutable("Databases"));
    }

    #[test]
    fn a_listening_server_reports_its_address() {
        let e = engine();
        e.stats().listen("127.0.0.1:6400".parse().unwrap());
        assert_eq!(run(&e, "CONFIG GET port"), bulks(&["port", "6400"]));
        assert_eq!(run(&e, "CONFIG GET bind"), bulks(&["bind", "127.0.0.1"]));
    }

    #[test]
    fn set_changes_what_can_be_changed() {
        let e = engine();
        assert_eq!(run(&e, "CONFIG SET maxclients 100"), Resp::ok());
        assert_eq!(e.stats().max_clients(), 100);
        assert_eq!(run(&e, "CONFIG GET maxclients"), bulks(&["maxclients", "100"]));
        assert_eq!(run(&e, "CONFIG SET MAXCLIENTS 4294967295"), Resp::ok());
        assert_eq!(run(&e, "CONFIG GET maxclients"), bulks(&["maxclients", "4294967295"]));
        assert_eq!(run(&e, "CONFIG SET lua-time-limit 100"), Resp::ok());
        assert_eq!(e.script_time_limit(), Duration::from_millis(100));
        assert_eq!(run(&e, "CONFIG GET busy-reply-threshold"), bulks(&["busy-reply-threshold", "100"]));
        assert_eq!(run(&e, "CONFIG SET busy-reply-threshold 0"), Resp::ok());
        assert_eq!(run(&e, "CONFIG GET lua-time-limit"), bulks(&["lua-time-limit", "0"]));
        assert_eq!(run(&e, "CONFIG SET lua-time-limit 9223372036854775807"), Resp::ok());
        assert_eq!(run(&e, "CONFIG GET lua-time-limit"), bulks(&["lua-time-limit", "9223372036854775807"]));
        // Several at once.
        assert_eq!(run(&e, "CONFIG SET maxclients 7 lua-time-limit 8"), Resp::ok());
        assert_eq!(
            run(&e, "CONFIG GET maxclients lua-time-limit"),
            bulks(&["maxclients", "7", "lua-time-limit", "8"])
        );
        assert_eq!(run(&e, "CONFIG SET tracking-table-max-keys 500"), Resp::ok());
        assert_eq!(e.store().tracking_table_max_keys(), 500);
        assert_eq!(
            run(&e, "CONFIG GET tracking-table-max-keys"),
            bulks(&["tracking-table-max-keys", "500"])
        );
        assert_eq!(run(&e, "CONFIG SET tracking-table-max-keys 0"), Resp::ok());
        assert_eq!(e.store().tracking_table_max_keys(), 0);
        assert_eq!(
            run(&e, "CONFIG SET tracking-table-max-keys 9223372036854775807"),
            Resp::ok()
        );
        assert_eq!(e.store().tracking_table_max_keys(), i64::MAX as u64);
    }

    #[test]
    fn set_refuses_as_redis_does_and_then_changes_nothing() {
        let e = engine();
        let failed = |name: &str, why: &str| format!("ERR CONFIG SET failed (possibly related to argument '{name}') - {why}");
        let unparsed = "argument couldn't be parsed into an integer";
        for (line, refusal) in [
            ("CONFIG SET maxclients", "ERR wrong number of arguments for 'config|set' command".to_string()),
            ("CONFIG SET maxclients 1 2", "ERR syntax error".to_string()),
            ("CONFIG SET maxclients abc nosuch", "ERR syntax error".to_string()),
            ("CONFIG SET nosuch 1", "ERR Unknown option or number of arguments for CONFIG SET - 'nosuch'".to_string()),
            (
                "CONFIG SET maxclients 5 NOSUCH 1 nosuch2 2",
                "ERR Unknown option or number of arguments for CONFIG SET - 'NOSUCH'".to_string(),
            ),
            ("CONFIG SET databases 16", failed("databases", "can't set immutable config")),
            ("CONFIG SET maxclients abc databases 1", failed("databases", "can't set immutable config")),
            ("CONFIG SET timeout 100", failed("timeout", "can't set immutable config")),
            ("CONFIG SET port 1", failed("port", "can't set immutable config")),
            ("CONFIG SET maxclients 1 maxclients abc", failed("maxclients", "duplicate parameter")),
            ("CONFIG SET MAXCLIENTS 5 maxclients 6", failed("maxclients", "duplicate parameter")),
            (
                "CONFIG SET lua-time-limit 100 busy-reply-threshold 200",
                failed("busy-reply-threshold", "duplicate parameter"),
            ),
            ("CONFIG SET maxclients 0", failed("maxclients", "argument must be between 1 and 4294967295 inclusive")),
            ("CONFIG SET maxclients -1", failed("maxclients", "argument must be between 1 and 4294967295 inclusive")),
            (
                "CONFIG SET maxclients 4294967296",
                failed("maxclients", "argument must be between 1 and 4294967295 inclusive"),
            ),
            (
                "CONFIG SET maxclients 0 lua-time-limit abc",
                failed("maxclients", "argument must be between 1 and 4294967295 inclusive"),
            ),
            ("CONFIG SET maxclients abc", failed("maxclients", unparsed)),
            ("CONFIG SET maxclients 1k", failed("maxclients", unparsed)),
            ("CONFIG SET maxclients +5", failed("maxclients", unparsed)),
            ("CONFIG SET maxclients 012", failed("maxclients", unparsed)),
            ("CONFIG SET maxclients 9223372036854775808", failed("maxclients", unparsed)),
            ("CONFIG SET maxclients abc lua-time-limit abc", failed("maxclients", unparsed)),
            ("CONFIG SET maxclients 100 lua-time-limit abc", failed("lua-time-limit", unparsed)),
            (
                "CONFIG SET lua-time-limit -1",
                failed("lua-time-limit", "argument must be between 0 and 9223372036854775807 inclusive"),
            ),
            (
                "CONFIG SET tracking-table-max-keys -1",
                failed(
                    "tracking-table-max-keys",
                    "argument must be between 0 and 9223372036854775807 inclusive",
                ),
            ),
            ("CONFIG SET tracking-table-max-keys abc", failed("tracking-table-max-keys", unparsed)),
            ("CONFIG SET tracking-table-max-keys 1k", failed("tracking-table-max-keys", unparsed)),
            ("CONFIG SET tracking-table-max-keys +5", failed("tracking-table-max-keys", unparsed)),
            ("CONFIG SET tracking-table-max-keys 012", failed("tracking-table-max-keys", unparsed)),
            (
                "CONFIG SET tracking-table-max-keys 9223372036854775808",
                failed("tracking-table-max-keys", unparsed),
            ),
            (
                "CONFIG SET appendfsync always",
                failed("appendfsync", "the server does not log: it was started without --dir"),
            ),
        ] {
            assert_eq!(error(run(&e, line)), refusal, "{line}");
        }
        assert_eq!(
            run(&e, "CONFIG GET maxclients lua-time-limit"),
            bulks(&["maxclients", "10000", "lua-time-limit", "5000"])
        );
        // A name ends at its first NUL in the reply, as in Redis.
        assert_eq!(
            error(raw(&e, &[b"CONFIG", b"SET", b"no\0such", b"1"])),
            "ERR Unknown option or number of arguments for CONFIG SET - 'no'"
        );
    }

    #[test]
    fn the_other_subcommands() {
        let e = engine();
        assert_eq!(error(run(&e, "CONFIG")), "ERR wrong number of arguments for 'config' command");
        assert_eq!(error(run(&e, "CONFIG GET")), "ERR wrong number of arguments for 'config|get' command");
        assert_eq!(error(run(&e, "CONFIG NOPE")), "ERR unknown subcommand 'NOPE'. Try CONFIG HELP.");
        assert_eq!(error(run(&e, "CONFIG REWRITE")), "ERR The server is running without a config file");
        for (line, name) in [("CONFIG REWRITE x", "rewrite"), ("CONFIG RESETSTAT x", "resetstat"), ("CONFIG HELP x", "help")] {
            assert_eq!(error(run(&e, line)), format!("ERR wrong number of arguments for 'config|{name}' command"));
        }
        let Resp::Array(help) = run(&e, "config help") else { panic!() };
        assert_eq!(help.len(), HELP.len());
        assert_eq!(help[0], Resp::simple(HELP[0]));
    }

    #[test]
    fn resetstat_starts_the_counts_again() {
        let e = engine();
        run(&e, "SET a 1");
        run(&e, "GET a");
        run(&e, "GET b");
        e.stats().failed(b"ERR something");
        assert_eq!(e.store().tally().hits, 1);
        assert_eq!(e.stats().errors().0, 1);
        assert_eq!(run(&e, "CONFIG RESETSTAT"), Resp::ok());
        assert_eq!(e.store().tally(), crate::store::Tally::default());
        assert_eq!(e.stats().errors(), (0, Vec::new()));
        // The data is as it was.
        assert_eq!(run(&e, "GET a"), Resp::bulk("1"));
    }

    #[test]
    fn set_maxmemory_and_policy_accept_redis_units_and_validate() {
        let e = engine();
        for (input, expected) in [
            ("0", "0"),
            ("512", "512"),
            ("512b", "512"),
            ("10k", "10000"),
            ("10K", "10000"),
            ("10kb", "10240"),
            ("10KB", "10240"),
            ("2m", "2000000"),
            ("2mb", "2097152"),
            ("1g", "1000000000"),
            ("1gb", "1073741824"),
            ("0mb", "0"),
        ] {
            assert_eq!(run(&e, &format!("CONFIG SET maxmemory {input}")), Resp::ok(), "{input}");
            assert_eq!(run(&e, "CONFIG GET maxmemory"), bulks(&["maxmemory", expected]), "{input}");
        }
        for bad in ["-1", "abc", "10tb", "kb", "+10", "99999999999999999999gb"] {
            assert!(
                error(run(&e, &format!("CONFIG SET maxmemory {bad}")))
                    .contains("argument couldn't be parsed into a memory size"),
                "{bad}"
            );
        }
        for policy in [
            "noeviction",
            "allkeys-lru",
            "volatile-lru",
            "allkeys-random",
            "volatile-random",
            "volatile-ttl",
            "ALLKEYS-LRU",
        ] {
            assert_eq!(
                run(&e, &format!("CONFIG SET maxmemory-policy {policy}")),
                Resp::ok(),
                "{policy}"
            );
            assert_eq!(
                run(&e, "CONFIG GET maxmemory-policy"),
                bulks(&["maxmemory-policy", &policy.to_ascii_lowercase()]),
                "{policy}"
            );
        }
        assert!(error(run(&e, "CONFIG SET maxmemory-policy bogus")).contains("maxmemory-policy"));
        // Atomic multi-parameter CONFIG SET: invalid second arg leaves first unchanged.
        assert_eq!(run(&e, "CONFIG SET maxmemory 1024 maxmemory-policy noeviction"), Resp::ok());
        assert!(error(run(&e, "CONFIG SET maxmemory 2048 maxmemory-policy bogus")).contains("maxmemory-policy"));
        assert_eq!(run(&e, "CONFIG GET maxmemory"), bulks(&["maxmemory", "1024"]));
    }

    #[test]
    fn replication_config_settings_get_set_and_validate() {
        let e = engine();
        assert_eq!(run(&e, "CONFIG GET masterauth"), bulks(&["masterauth", ""]));
        assert_eq!(run(&e, "CONFIG GET replica-read-only"), bulks(&["replica-read-only", "yes"]));
        assert_eq!(run(&e, "CONFIG GET slave-read-only"), bulks(&["slave-read-only", "yes"]));
        assert_eq!(run(&e, "CONFIG GET repl-backlog-size"), bulks(&["repl-backlog-size", "16777216"]));
        assert_eq!(run(&e, "CONFIG GET repl-ping-replica-period"), bulks(&["repl-ping-replica-period", "10"]));
        assert_eq!(run(&e, "CONFIG GET repl-timeout"), bulks(&["repl-timeout", "60"]));
        assert_eq!(run(&e, "CONFIG GET min-replicas-to-write"), bulks(&["min-replicas-to-write", "0"]));
        assert_eq!(run(&e, "CONFIG GET min-replicas-max-lag"), bulks(&["min-replicas-max-lag", "10"]));

        assert_eq!(run(&e, "CONFIG SET masterauth s3cr3t"), Resp::ok());
        assert_eq!(run(&e, "CONFIG GET masterauth"), bulks(&["masterauth", "s3cr3t"]));

        assert_eq!(run(&e, "CONFIG SET replica-read-only no"), Resp::ok());
        assert_eq!(run(&e, "CONFIG GET slave-read-only"), bulks(&["slave-read-only", "no"]));
        assert_eq!(run(&e, "CONFIG SET slave-read-only YES"), Resp::ok());
        assert_eq!(run(&e, "CONFIG GET replica-read-only"), bulks(&["replica-read-only", "yes"]));
        assert!(error(run(&e, "CONFIG SET replica-read-only maybe")).contains("yes"));
        assert!(error(run(&e, "CONFIG SET replica-read-only yes slave-read-only no")).contains("duplicate"));

        assert_eq!(run(&e, "CONFIG SET repl-backlog-size 2mb"), Resp::ok());
        assert_eq!(run(&e, "CONFIG GET repl-backlog-size"), bulks(&["repl-backlog-size", "2097152"]));
        assert!(error(run(&e, "CONFIG SET repl-backlog-size 0")).contains("at least 1"));
        assert!(error(run(&e, "CONFIG SET repl-backlog-size bogus")).contains("memory size"));

        assert_eq!(run(&e, "CONFIG SET repl-ping-replica-period 5 repl-timeout 30"), Resp::ok());
        assert_eq!(run(&e, "CONFIG GET repl-ping-replica-period"), bulks(&["repl-ping-replica-period", "5"]));
        assert_eq!(run(&e, "CONFIG GET repl-timeout"), bulks(&["repl-timeout", "30"]));
        assert!(error(run(&e, "CONFIG SET repl-ping-replica-period 0")).contains("between 1"));
        assert!(error(run(&e, "CONFIG SET repl-timeout 0")).contains("between 1"));

        assert_eq!(run(&e, "CONFIG SET min-replicas-to-write 2 min-replicas-max-lag 5"), Resp::ok());
        assert_eq!(run(&e, "CONFIG GET min-replicas-to-write"), bulks(&["min-replicas-to-write", "2"]));
        assert_eq!(run(&e, "CONFIG GET min-replicas-max-lag"), bulks(&["min-replicas-max-lag", "5"]));
        assert!(error(run(&e, "CONFIG SET min-replicas-to-write -1")).contains("between 0"));
        assert!(error(run(&e, "CONFIG SET min-replicas-max-lag -1")).contains("between 0"));
    }
}
