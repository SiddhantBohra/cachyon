//! `cachyon-cli --cluster`: Redis-compatible cluster management tool and
//! `-c` redirect parser (`MOVED` / `ASK`).

use crate::client::Client;
use crate::format::{format, Mode};
use crate::reply::Reply;
use crate::Target;
use cachyon::cluster::NUM_SLOTS;
use std::collections::{BTreeMap, BTreeSet, HashMap};
use std::io::{self, Write};
use std::time::{Duration, Instant};

pub const USAGE: &str = "\
Cluster Manager Commands:
  cachyon-cli [AUTH OPTIONS] --cluster <subcommand> [ARGS] [CLUSTER OPTIONS]

Subcommands:
  create host1:port1 ... hostN:portN
                 --cluster-replicas <arg>
                 --cluster-yes
  check          host:port
                 --cluster-search-multiple-owners
  info           host:port
  fix            host:port
                 --cluster-timeout <ms>
                 --cluster-pipeline <count>
  reshard        host:port
                 --cluster-from <node-id,...|all>
                 --cluster-to <node-id>
                 --cluster-slots <count>
                 --cluster-yes
                 --cluster-timeout <ms>
                 --cluster-pipeline <count>
                 --cluster-replace
  rebalance      host:port
                 --cluster-weight <node1=w1...nodeN=wN>
                 --cluster-use-empty-masters
                 --cluster-timeout <ms>
                 --cluster-simulate
                 --cluster-pipeline <count>
                 --cluster-threshold <percent>
                 --cluster-replace
  add-node       new_host:new_port existing_host:existing_port
                 --cluster-slave | --cluster-replica
                 --cluster-master-id <id>
  del-node       host:port node_id
  call           host:port command [arg ...]
                 --cluster-only-masters
  help

Auth / Connection Options (accepted before or after --cluster):
  -a, --pass PASSWORD   password to use when connecting to cluster nodes
      --user USER       ACL username
  -u, --url URL         cachyon://[USER:PASSWORD@]HOST[:PORT] (extracts auth)
      --connect-timeout SECS
";

/// Parse a `MOVED <slot> <host>:<port>` or `ASK <slot> <host>:<port>` error reply.
pub fn parse_redirect(msg: &[u8]) -> Option<(&'static str, u16, String, u16)> {
    let text = std::str::from_utf8(msg).ok()?.trim();
    let mut parts = text.split_whitespace();
    let kind = match parts.next()? {
        "MOVED" => "MOVED",
        "ASK" => "ASK",
        _ => return None,
    };
    let slot: u16 = parts.next()?.parse().ok()?;
    let addr = parts.next()?;
    let (host, port) = parse_host_port(addr).ok()?;
    Some((kind, slot, host, port))
}

/// Parse `host:port` or `[ipv6]:port`.
pub fn parse_host_port(spec: &str) -> Result<(String, u16), String> {
    let (host, port_str) = if let Some(rest) = spec.strip_prefix('[') {
        let (h, after) = rest
            .split_once(']')
            .ok_or_else(|| format!("invalid address {spec:?}: missing ']'"))?;
        let p = after
            .strip_prefix(':')
            .ok_or_else(|| format!("invalid address {spec:?}: expected ':port'"))?;
        (h, p)
    } else {
        spec.rsplit_once(':')
            .ok_or_else(|| format!("invalid address {spec:?}: expected host:port"))?
    };
    if host.is_empty() {
        return Err(format!("invalid address {spec:?}: empty host"));
    }
    let port: u16 = port_str
        .parse()
        .ok()
        .filter(|&p| p > 0)
        .ok_or_else(|| format!("invalid port in {spec:?}"))?;
    Ok((host.to_string(), port))
}

fn format_host_port(host: &str, port: u16) -> String {
    if host.contains(':') {
        format!("[{host}]:{port}")
    } else {
        format!("{host}:{port}")
    }
}

#[derive(Debug, Clone)]
pub enum Command {
    Create {
        addrs: Vec<(String, u16)>,
        replicas: usize,
        yes: bool,
    },
    Check {
        addr: (String, u16),
        search_multiple_owners: bool,
    },
    Info {
        addr: (String, u16),
    },
    Fix {
        addr: (String, u16),
        timeout_ms: u64,
        pipeline: usize,
    },
    Reshard {
        addr: (String, u16),
        from: Option<String>,
        to: Option<String>,
        slots: Option<usize>,
        yes: bool,
        timeout_ms: u64,
        pipeline: usize,
        replace: bool,
    },
    Rebalance {
        addr: (String, u16),
        weights: HashMap<String, f64>,
        use_empty_masters: bool,
        threshold: f64,
        simulate: bool,
        timeout_ms: u64,
        pipeline: usize,
        replace: bool,
    },
    AddNode {
        new_addr: (String, u16),
        existing_addr: (String, u16),
        replica: bool,
        master_id: Option<String>,
    },
    DelNode {
        addr: (String, u16),
        node_id: String,
    },
    Call {
        addr: (String, u16),
        args: Vec<Vec<u8>>,
        only_masters: bool,
    },
}

/// Parse arguments after `--cluster`. Returns `Ok(None)` when `help` was printed.
pub fn parse(raw_args: Vec<Vec<u8>>, target: &mut Target) -> Result<Option<Command>, String> {
    if raw_args.is_empty() {
        print!("{USAGE}");
        return Ok(None);
    }
    let sub = String::from_utf8_lossy(&raw_args[0]).to_ascii_lowercase();
    if matches!(sub.as_str(), "help" | "--help" | "-h") {
        print!("{USAGE}");
        return Ok(None);
    }

    // Special-case `call` because arguments after `<host:port>` belong to the
    // server command rather than CLI flags (except `--cluster-only-masters`
    // and auth flags before the command).
    if sub == "call" {
        let mut iter = raw_args.into_iter().skip(1);
        let mut addr: Option<(String, u16)> = None;
        let mut only_masters = false;
        let mut cmd_args: Vec<Vec<u8>> = Vec::new();
        while let Some(arg) = iter.next() {
            let text = String::from_utf8_lossy(&arg).into_owned();
            if addr.is_none() {
                if text == "--cluster-only-masters" {
                    only_masters = true;
                    continue;
                }
                let mut val = || -> Result<String, String> {
                    iter.next()
                        .map(|v| String::from_utf8_lossy(&v).into_owned())
                        .ok_or_else(|| format!("{text} needs a value"))
                };
                if crate::target_option(target, &text, &mut val)? {
                    continue;
                }
                if text == "--help" {
                    print!("{USAGE}");
                    return Ok(None);
                }
                addr = Some(parse_host_port(&text)?);
            } else if cmd_args.is_empty() && text == "--cluster-only-masters" {
                only_masters = true;
            } else {
                cmd_args.push(arg);
                cmd_args.extend(iter.by_ref());
                break;
            }
        }
        let Some(addr) = addr else {
            return Err("cluster call requires <host:port> <command> [arg ...]".into());
        };
        if cmd_args.is_empty() {
            return Err("cluster call requires a command to run".into());
        }
        // Also allow trailing `--cluster-only-masters` at the end if passed there.
        if cmd_args.last().is_some_and(|a| a == b"--cluster-only-masters") && cmd_args.len() > 1 {
            cmd_args.pop();
            only_masters = true;
        }
        return Ok(Some(Command::Call {
            addr,
            args: cmd_args,
            only_masters,
        }));
    }

    let mut pos: Vec<String> = Vec::new();
    let mut replicas: usize = 0;
    let mut yes = false;
    let mut search_multiple_owners = false;
    let mut from: Option<String> = None;
    let mut to: Option<String> = None;
    let mut slots: Option<usize> = None;
    let mut timeout_ms: u64 = 60_000;
    let mut pipeline: usize = 64;
    let mut replace = false;
    let mut weights: HashMap<String, f64> = HashMap::new();
    let mut use_empty_masters = false;
    let mut threshold: f64 = 2.0;
    let mut simulate = false;
    let mut replica = false;
    let mut master_id: Option<String> = None;

    let mut iter = raw_args.into_iter().skip(1);
    while let Some(arg) = iter.next() {
        let text = String::from_utf8_lossy(&arg).into_owned();
        if !text.starts_with('-') {
            pos.push(text);
            continue;
        }
        let mut val = || -> Result<String, String> {
            iter.next()
                .map(|v| String::from_utf8_lossy(&v).into_owned())
                .ok_or_else(|| format!("{text} needs a value"))
        };
        if crate::target_option(target, &text, &mut val)? {
            continue;
        }
        match text.as_str() {
            "--help" => {
                print!("{USAGE}");
                return Ok(None);
            }
            "--cluster-replicas" => {
                let v = val()?;
                replicas = v
                    .parse::<usize>()
                    .map_err(|_| format!("invalid --cluster-replicas {v:?}"))?;
            }
            "--cluster-yes" => yes = true,
            "--cluster-search-multiple-owners" => search_multiple_owners = true,
            "--cluster-from" => from = Some(val()?),
            "--cluster-to" => to = Some(val()?),
            "--cluster-slots" => {
                let v = val()?;
                let n = v
                    .parse::<usize>()
                    .ok()
                    .filter(|n| (1..=NUM_SLOTS).contains(n))
                    .ok_or_else(|| format!("--cluster-slots must be between 1 and {NUM_SLOTS}, not {v:?}"))?;
                slots = Some(n);
            }
            "--cluster-timeout" => {
                let v = val()?;
                timeout_ms = v
                    .parse::<u64>()
                    .ok()
                    .filter(|&n| n > 0)
                    .ok_or_else(|| format!("invalid --cluster-timeout {v:?}"))?;
            }
            "--cluster-pipeline" => {
                let v = val()?;
                pipeline = v
                    .parse::<usize>()
                    .ok()
                    .filter(|&n| n > 0)
                    .ok_or_else(|| format!("invalid --cluster-pipeline {v:?}"))?;
            }
            "--cluster-replace" => replace = true,
            "--cluster-weight" => {
                let v = val()?;
                for entry in v.split_whitespace() {
                    let Some((id, w_str)) = entry.split_once('=') else {
                        return Err(format!("invalid --cluster-weight entry {entry:?}: expected node_id=weight"));
                    };
                    let w: f64 = w_str
                        .parse()
                        .ok()
                        .filter(|w: &f64| w.is_finite() && *w >= 0.0)
                        .ok_or_else(|| format!("invalid weight {w_str:?} for {id}"))?;
                    weights.insert(id.to_string(), w);
                }
            }
            "--cluster-use-empty-masters" => use_empty_masters = true,
            "--cluster-threshold" => {
                let v = val()?;
                threshold = v
                    .parse::<f64>()
                    .ok()
                    .filter(|t: &f64| t.is_finite() && *t >= 0.0)
                    .ok_or_else(|| format!("invalid --cluster-threshold {v:?}"))?;
            }
            "--cluster-simulate" => simulate = true,
            "--cluster-slave" | "--cluster-replica" => replica = true,
            "--cluster-master-id" => master_id = Some(val()?),
            other => return Err(format!("unknown cluster option {other}")),
        }
    }

    match sub.as_str() {
        "create" => {
            if pos.is_empty() {
                return Err("cluster create requires at least 3 host:port addresses".into());
            }
            let mut addrs = Vec::with_capacity(pos.len());
            for p in pos {
                addrs.push(parse_host_port(&p)?);
            }
            Ok(Some(Command::Create {
                addrs,
                replicas,
                yes,
            }))
        }
        "check" => {
            if pos.len() != 1 {
                return Err("cluster check requires exactly 1 <host:port>".into());
            }
            Ok(Some(Command::Check {
                addr: parse_host_port(&pos[0])?,
                search_multiple_owners,
            }))
        }
        "info" => {
            if pos.len() != 1 {
                return Err("cluster info requires exactly 1 <host:port>".into());
            }
            Ok(Some(Command::Info {
                addr: parse_host_port(&pos[0])?,
            }))
        }
        "fix" => {
            if pos.len() != 1 {
                return Err("cluster fix requires exactly 1 <host:port>".into());
            }
            Ok(Some(Command::Fix {
                addr: parse_host_port(&pos[0])?,
                timeout_ms,
                pipeline,
            }))
        }
        "reshard" => {
            if pos.len() != 1 {
                return Err("cluster reshard requires exactly 1 <host:port>".into());
            }
            Ok(Some(Command::Reshard {
                addr: parse_host_port(&pos[0])?,
                from,
                to,
                slots,
                yes,
                timeout_ms,
                pipeline,
                replace,
            }))
        }
        "rebalance" => {
            if pos.len() != 1 {
                return Err("cluster rebalance requires exactly 1 <host:port>".into());
            }
            Ok(Some(Command::Rebalance {
                addr: parse_host_port(&pos[0])?,
                weights,
                use_empty_masters,
                threshold,
                simulate,
                timeout_ms,
                pipeline,
                replace,
            }))
        }
        "add-node" => {
            if pos.len() != 2 {
                return Err("cluster add-node requires <new_host:new_port> <existing_host:existing_port>".into());
            }
            Ok(Some(Command::AddNode {
                new_addr: parse_host_port(&pos[0])?,
                existing_addr: parse_host_port(&pos[1])?,
                replica,
                master_id,
            }))
        }
        "del-node" => {
            if pos.len() != 2 {
                return Err("cluster del-node requires <host:port> <node_id>".into());
            }
            Ok(Some(Command::DelNode {
                addr: parse_host_port(&pos[0])?,
                node_id: pos[1].clone(),
            }))
        }
        other => Err(format!("unknown cluster subcommand {other:?} (try --cluster help)")),
    }
}

pub fn run(base_target: &Target, command: &Command) -> i32 {
    let res = match command {
        Command::Create {
            addrs,
            replicas,
            yes,
        } => cmd_create(base_target, addrs, *replicas, *yes),
        Command::Check {
            addr,
            search_multiple_owners,
        } => cmd_check(base_target, addr, *search_multiple_owners),
        Command::Info { addr } => cmd_info(base_target, addr),
        Command::Fix {
            addr,
            timeout_ms,
            pipeline,
        } => cmd_fix(base_target, addr, *timeout_ms, *pipeline),
        Command::Reshard {
            addr,
            from,
            to,
            slots,
            yes,
            timeout_ms,
            pipeline,
            replace,
        } => cmd_reshard(
            base_target,
            addr,
            from.as_deref(),
            to.as_deref(),
            *slots,
            *yes,
            *timeout_ms,
            *pipeline,
            *replace,
        ),
        Command::Rebalance {
            addr,
            weights,
            use_empty_masters,
            threshold,
            simulate,
            timeout_ms,
            pipeline,
            replace,
        } => cmd_rebalance(
            base_target,
            addr,
            weights,
            *use_empty_masters,
            *threshold,
            *simulate,
            *timeout_ms,
            *pipeline,
            *replace,
        ),
        Command::AddNode {
            new_addr,
            existing_addr,
            replica,
            master_id,
        } => cmd_add_node(
            base_target,
            new_addr,
            existing_addr,
            *replica,
            master_id.as_deref(),
        ),
        Command::DelNode { addr, node_id } => cmd_del_node(base_target, addr, node_id),
        Command::Call {
            addr,
            args,
            only_masters,
        } => cmd_call(base_target, addr, args, *only_masters),
    };
    match res {
        Ok(code) => code,
        Err(msg) => {
            eprintln!("[ERR] {msg}");
            1
        }
    }
}

// ---------------------------------------------------------------------------
// Node Connection & CLUSTER NODES Parsing Helpers
// ---------------------------------------------------------------------------

#[derive(Clone, Debug)]
struct NodeInfo {
    id: String,
    host: String,
    port: u16,
    bus_port: u16,
    is_master: bool,
    master_id: Option<String>,
    is_myself: bool,
    is_fail: bool,
    is_handshake: bool,
    slots: BTreeSet<u16>,
    migrating: BTreeMap<u16, String>,
    importing: BTreeMap<u16, String>,
}

impl NodeInfo {
    fn addr_str(&self) -> String {
        format_host_port(&self.host, self.port)
    }
}

fn connect_node(base: &Target, host: &str, port: u16) -> Result<Client, String> {
    let target = Target {
        host: host.to_string(),
        port,
        user: base.user.clone(),
        password: base.password.clone(),
        db: None,
        timeout: base.timeout,
    };
    target
        .connect()
        .map_err(|e| target.connect_error(&e))
}

fn call_str(client: &mut Client, args: &[&str]) -> Result<Reply, String> {
    let reply = client
        .call(args.iter().map(|s| s.as_bytes()))
        .map_err(|e| format!("I/O error on {}: {e}", args.first().copied().unwrap_or("")))?;
    if let Reply::Error(msg) = reply {
        return Err(String::from_utf8_lossy(&msg).into_owned());
    }
    Ok(reply)
}

fn reply_to_string(reply: Reply) -> Result<String, String> {
    match reply {
        Reply::Bulk(b) | Reply::Simple(b) => Ok(String::from_utf8_lossy(&b).into_owned()),
        Reply::Error(e) => Err(String::from_utf8_lossy(&e).into_owned()),
        other => Err(format!("unexpected reply: {other:?}")),
    }
}

fn reply_to_i64(reply: Reply) -> Result<i64, String> {
    match reply {
        Reply::Integer(n) => Ok(n),
        Reply::Error(e) => Err(String::from_utf8_lossy(&e).into_owned()),
        other => Err(format!("expected integer reply, got {other:?}")),
    }
}

fn parse_cluster_nodes(raw: &str, fallback_host: &str) -> Result<Vec<NodeInfo>, String> {
    let mut nodes = Vec::new();
    for line in raw.lines() {
        let line = line.trim();
        if line.is_empty() {
            continue;
        }
        let parts: Vec<&str> = line.split_whitespace().collect();
        if parts.len() < 8 {
            continue;
        }
        let id = parts[0].to_string();
        let addr_field = parts[1].split(',').next().unwrap_or(parts[1]);
        let (hp, bus_opt) = match addr_field.split_once('@') {
            Some((hp, bp)) => (hp, Some(bp)),
            None => (addr_field, None),
        };
        let (mut host, port) = parse_host_port(hp)?;
        if host.is_empty() || host == "0.0.0.0" || host == "::" {
            host = fallback_host.to_string();
        }
        let bus_port = bus_opt
            .and_then(|s| s.parse::<u16>().ok())
            .unwrap_or_else(|| port.saturating_add(10_000));
        let flags: Vec<&str> = parts[2].split(',').collect();
        let is_myself = flags.contains(&"myself");
        let is_master = flags.contains(&"master");
        let is_fail = flags.contains(&"fail") || flags.contains(&"fail?");
        let is_handshake = flags.contains(&"handshake") || flags.contains(&"noaddr");
        let master_id = if !is_master && parts[3] != "-" {
            Some(parts[3].to_string())
        } else {
            None
        };
        let mut slots = BTreeSet::new();
        let mut migrating = BTreeMap::new();
        let mut importing = BTreeMap::new();
        for tok in &parts[8..] {
            if tok.starts_with('[') && tok.ends_with(']') {
                let inner = &tok[1..tok.len() - 1];
                if let Some((s, target)) = inner.split_once("->-") {
                    if let Ok(slot) = s.parse::<u16>() {
                        migrating.insert(slot, target.to_string());
                    }
                } else if let Some((s, source)) = inner.split_once("-<-") {
                    if let Ok(slot) = s.parse::<u16>() {
                        importing.insert(slot, source.to_string());
                    }
                }
            } else if let Some((a, b)) = tok.split_once('-') {
                if let (Ok(s), Ok(e)) = (a.parse::<u16>(), b.parse::<u16>()) {
                    for slot in s..=e.min((NUM_SLOTS - 1) as u16) {
                        slots.insert(slot);
                    }
                }
            } else if let Ok(s) = tok.parse::<u16>() {
                if usize::from(s) < NUM_SLOTS {
                    slots.insert(s);
                }
            }
        }
        nodes.push(NodeInfo {
            id,
            host,
            port,
            bus_port,
            is_master,
            master_id,
            is_myself,
            is_fail,
            is_handshake,
            slots,
            migrating,
            importing,
        });
    }
    Ok(nodes)
}

fn fetch_cluster_nodes(base: &Target, host: &str, port: u16) -> Result<Vec<NodeInfo>, String> {
    let mut client = connect_node(base, host, port)?;
    let raw = reply_to_string(call_str(&mut client, &["CLUSTER", "NODES"])?)?;
    let mut nodes = parse_cluster_nodes(&raw, host)?;
    nodes.retain(|n| !n.is_handshake);
    nodes.sort_by(|a, b| a.id.cmp(&b.id));
    Ok(nodes)
}

fn cluster_info_field(raw: &str, field: &str) -> Option<String> {
    let prefix = format!("{field}:");
    raw.lines()
        .find_map(|l| l.trim().strip_prefix(&prefix).map(str::to_string))
}

fn confirm_yes(yes: bool, prompt: &str) -> Result<bool, String> {
    if yes {
        return Ok(true);
    }
    print!("{prompt}");
    io::stdout().flush().map_err(|e| e.to_string())?;
    let mut line = String::new();
    io::stdin().read_line(&mut line).map_err(|e| e.to_string())?;
    Ok(line.trim().eq_ignore_ascii_case("yes"))
}

/// Partition `0..NUM_SLOTS` into `masters` balanced contiguous inclusive ranges.
fn compute_slot_ranges(masters: usize) -> Vec<(u16, u16)> {
    let base = NUM_SLOTS / masters;
    let rem = NUM_SLOTS % masters;
    let mut out = Vec::with_capacity(masters);
    let mut cursor = 0usize;
    for i in 0..masters {
        let count = base + usize::from(i < rem);
        let start = cursor as u16;
        let end = (cursor + count - 1) as u16;
        out.push((start, end));
        cursor += count;
    }
    out
}

/// Assign replicas to primaries preferring a different host IP (anti-affinity)
/// when multiple distinct hosts exist.
fn assign_replicas(
    master_hosts: &[&str],
    replica_hosts: &[&str],
    replicas_per_master: usize,
) -> Vec<usize> {
    let mut counts = vec![0usize; master_hosts.len()];
    let mut assignments = Vec::with_capacity(replica_hosts.len());
    for &rhost in replica_hosts {
        // Prefer a master with fewest replicas (under target) on a different host.
        let best = (0..master_hosts.len())
            .filter(|&m| counts[m] < replicas_per_master)
            .min_by_key(|&m| (usize::from(master_hosts[m] == rhost), counts[m], m))
            .unwrap_or_else(|| {
                (0..master_hosts.len())
                    .min_by_key(|&m| (usize::from(master_hosts[m] == rhost), counts[m], m))
                    .unwrap_or(0)
            });
        counts[best] += 1;
        assignments.push(best);
    }
    assignments
}

// ---------------------------------------------------------------------------
// Persistent Per-Node Connection Pool & Live Slot Migration Engine
// ---------------------------------------------------------------------------

struct ConnPool<'a> {
    base: &'a Target,
    conns: HashMap<String, Client>,
}

impl<'a> ConnPool<'a> {
    fn new(base: &'a Target) -> Self {
        Self {
            base,
            conns: HashMap::new(),
        }
    }

    fn call_str(&mut self, node: &NodeInfo, args: &[&str]) -> Result<Reply, String> {
        let bytes: Vec<&[u8]> = args.iter().map(|s| s.as_bytes()).collect();
        self.call_bytes(node, &bytes)
    }

    fn call_bytes(&mut self, node: &NodeInfo, args: &[&[u8]]) -> Result<Reply, String> {
        if let Some(client) = self.conns.get_mut(&node.id) {
            match client.call(args.iter().copied()) {
                Ok(Reply::Error(msg)) => {
                    return Err(String::from_utf8_lossy(&msg).into_owned());
                }
                Ok(reply) => return Ok(reply),
                Err(_) => {
                    self.conns.remove(&node.id);
                }
            }
        }
        let mut client = connect_node(self.base, &node.host, node.port)?;
        let reply = client
            .call(args.iter().copied())
            .map_err(|e| format!("I/O error on {}: {e}", node.addr_str()))?;
        self.conns.insert(node.id.clone(), client);
        if let Reply::Error(msg) = reply {
            return Err(String::from_utf8_lossy(&msg).into_owned());
        }
        Ok(reply)
    }
}

#[allow(clippy::too_many_arguments)]
fn move_slot(
    pool: &mut ConnPool<'_>,
    base: &Target,
    masters: &[NodeInfo],
    slot: u16,
    source: &NodeInfo,
    target: &NodeInfo,
    timeout_ms: u64,
    pipeline: usize,
    replace: bool,
) -> Result<usize, String> {
    let slot_s = slot.to_string();
    let pipe_s = pipeline.to_string();
    let dst_port_s = target.port.to_string();
    let timeout_s = timeout_ms.to_string();

    pool.call_str(
        target,
        &["CLUSTER", "SETSLOT", &slot_s, "IMPORTING", &source.id],
    )?;
    pool.call_str(
        source,
        &["CLUSTER", "SETSLOT", &slot_s, "MIGRATING", &target.id],
    )?;

    let mut moved_keys = 0usize;
    loop {
        let reply = pool.call_str(source, &["CLUSTER", "GETKEYSINSLOT", &slot_s, &pipe_s])?;
        let keys: Vec<Vec<u8>> = match reply {
            Reply::Array(items) => items
                .into_iter()
                .filter_map(|item| match item {
                    Reply::Bulk(b) => Some(b),
                    _ => None,
                })
                .collect(),
            other => return Err(format!("unexpected GETKEYSINSLOT reply: {other:?}")),
        };
        if keys.is_empty() {
            break;
        }
        let mut cmd: Vec<&[u8]> = vec![
            b"MIGRATE",
            target.host.as_bytes(),
            dst_port_s.as_bytes(),
            b"",
            b"0",
            timeout_s.as_bytes(),
        ];
        if replace {
            cmd.push(b"REPLACE");
        }
        if let Some(pass) = &base.password {
            if let Some(user) = base.user.as_deref().filter(|u| !u.is_empty()) {
                cmd.push(b"AUTH2");
                cmd.push(user.as_bytes());
                cmd.push(pass.as_bytes());
            } else {
                cmd.push(b"AUTH");
                cmd.push(pass.as_bytes());
            }
        }
        cmd.push(b"KEYS");
        for k in &keys {
            cmd.push(k.as_slice());
        }
        pool.call_bytes(source, &cmd)
            .map_err(|e| format!("MIGRATE failed on slot {slot}: {e}"))?;
        moved_keys += keys.len();
    }

    // Commit ownership on target, source, and every other reachable master.
    pool.call_str(target, &["CLUSTER", "SETSLOT", &slot_s, "NODE", &target.id])?;
    pool.call_str(source, &["CLUSTER", "SETSLOT", &slot_s, "NODE", &target.id])?;
    for m in masters {
        if m.id == source.id || m.id == target.id || m.is_fail {
            continue;
        }
        let _ = pool.call_str(m, &["CLUSTER", "SETSLOT", &slot_s, "NODE", &target.id]);
    }
    Ok(moved_keys)
}

fn wait_for_slot_convergence(
    base: &Target,
    seed: &(String, u16),
    timeout: Duration,
) -> Result<(), String> {
    let slot_map = |view: &[NodeInfo]| -> Vec<Option<String>> {
        let mut map = vec![None; NUM_SLOTS];
        for n in view {
            if n.is_master {
                for &s in &n.slots {
                    map[usize::from(s)] = Some(n.id.clone());
                }
            }
        }
        map
    };

    let deadline = Instant::now() + timeout;
    loop {
        if let Ok(nodes) = fetch_cluster_nodes(base, &seed.0, seed.1) {
            let mut ref_map: Option<Vec<Option<String>>> = None;
            let mut all_agree = true;
            for n in &nodes {
                if n.is_fail {
                    continue;
                }
                let Ok(view) = fetch_cluster_nodes(base, &n.host, n.port) else {
                    continue;
                };
                if view
                    .iter()
                    .find(|x| x.is_myself)
                    .is_some_and(|me| !me.migrating.is_empty() || !me.importing.is_empty())
                {
                    all_agree = false;
                    break;
                }
                let m = slot_map(&view);
                match &ref_map {
                    None => ref_map = Some(m),
                    Some(r) if r != &m => {
                        all_agree = false;
                        break;
                    }
                    Some(_) => {}
                }
            }
            if all_agree && ref_map.is_some() {
                return Ok(());
            }
        }
        if Instant::now() >= deadline {
            return Err("Timed out waiting for cluster nodes to converge on slot configuration".into());
        }
        std::thread::sleep(Duration::from_millis(50));
    }
}

// ---------------------------------------------------------------------------
// Subcommands
// ---------------------------------------------------------------------------

fn cmd_create(
    base: &Target,
    addrs: &[(String, u16)],
    replicas: usize,
    yes: bool,
) -> Result<i32, String> {
    let min_nodes = 3 * (1 + replicas);
    if addrs.len() < min_nodes {
        return Err(format!(
            "Creating a cluster with --cluster-replicas {replicas} requires at least {min_nodes} nodes (got {})",
            addrs.len()
        ));
    }

    // 1. Inspect every candidate node: cluster-enabled, empty DB, 0 slots, solo.
    struct InitNode {
        host: String,
        port: u16,
        bus_port: u16,
        id: String,
    }
    let mut nodes = Vec::with_capacity(addrs.len());
    for (host, port) in addrs {
        let mut c = connect_node(base, host, *port)?;
        let info = reply_to_string(call_str(&mut c, &["CLUSTER", "INFO"])?)?;
        if cluster_info_field(&info, "cluster_slots_assigned")
            .and_then(|s| s.parse::<usize>().ok())
            .unwrap_or(0)
            > 0
        {
            return Err(format!(
                "Node {} is not empty (already has assigned slots)",
                format_host_port(host, *port)
            ));
        }
        let dbsize = reply_to_i64(call_str(&mut c, &["DBSIZE"])?)?;
        if dbsize > 0 {
            return Err(format!(
                "Node {} is not empty (DBSIZE = {dbsize})",
                format_host_port(host, *port)
            ));
        }
        let raw_nodes = reply_to_string(call_str(&mut c, &["CLUSTER", "NODES"])?)?;
        let parsed = parse_cluster_nodes(&raw_nodes, host)?;
        let me = parsed
            .iter()
            .find(|n| n.is_myself)
            .ok_or_else(|| format!("Node {} missing myself in CLUSTER NODES", format_host_port(host, *port)))?;
        if parsed.len() > 1 {
            return Err(format!(
                "Node {} already knows other cluster peers ({})",
                format_host_port(host, *port),
                parsed.len()
            ));
        }
        nodes.push(InitNode {
            host: host.clone(),
            port: *port,
            bus_port: me.bus_port,
            id: me.id.clone(),
        });
    }

    let num_masters = nodes.len() / (1 + replicas);
    let slot_ranges = compute_slot_ranges(num_masters);
    let master_hosts: Vec<&str> = nodes[..num_masters].iter().map(|n| n.host.as_str()).collect();
    let replica_hosts: Vec<&str> = nodes[num_masters..].iter().map(|n| n.host.as_str()).collect();
    let replica_assignments = if replicas > 0 {
        assign_replicas(&master_hosts, &replica_hosts, replicas)
    } else {
        Vec::new()
    };

    println!(">>> Performing hash slots allocation on {} nodes...", nodes.len());
    for (i, &(start, end)) in slot_ranges.iter().enumerate() {
        let m = &nodes[i];
        println!(
            "Master[{i}] -> Slots {start} - {end} ({} slots) {}",
            usize::from(end) - usize::from(start) + 1,
            format_host_port(&m.host, m.port)
        );
    }
    for (r_offset, &master_idx) in replica_assignments.iter().enumerate() {
        let r = &nodes[num_masters + r_offset];
        let m = &nodes[master_idx];
        println!(
            "Adding replica {} to {}",
            format_host_port(&r.host, r.port),
            format_host_port(&m.host, m.port)
        );
    }
    for (i, &(start, end)) in slot_ranges.iter().enumerate() {
        let m = &nodes[i];
        println!(
            "M: {} {}\n   slots:[{start}-{end}] ({} slots) master",
            m.id,
            format_host_port(&m.host, m.port),
            usize::from(end) - usize::from(start) + 1
        );
    }
    for (r_offset, &master_idx) in replica_assignments.iter().enumerate() {
        let r = &nodes[num_masters + r_offset];
        let m = &nodes[master_idx];
        println!(
            "S: {} {}\n   replicates {}",
            r.id,
            format_host_port(&r.host, r.port),
            m.id
        );
    }

    if !confirm_yes(
        yes,
        "Can I set the above configuration? (type 'yes' to accept): ",
    )? {
        println!("Aborted.");
        return Ok(1);
    }

    println!(">>> Nodes configuration updated");
    println!(">>> Assign a different config epoch to each node");
    for (idx, n) in nodes.iter().enumerate() {
        let mut c = connect_node(base, &n.host, n.port)?;
        let ep = (idx + 1).to_string();
        let _ = call_str(&mut c, &["CLUSTER", "SET-CONFIG-EPOCH", &ep]);
    }

    for (i, &(start, end)) in slot_ranges.iter().enumerate() {
        let m = &nodes[i];
        let mut c = connect_node(base, &m.host, m.port)?;
        let s = start.to_string();
        let e = end.to_string();
        call_str(&mut c, &["CLUSTER", "ADDSLOTSRANGE", &s, &e])?;
    }

    println!(">>> Sending CLUSTER MEET messages to join the cluster");
    let first = &nodes[0];
    let first_port = first.port.to_string();
    let first_bus = first.bus_port.to_string();
    for n in &nodes[1..] {
        let mut c = connect_node(base, &n.host, n.port)?;
        call_str(&mut c, &["CLUSTER", "MEET", &first.host, &first_port, &first_bus])?;
    }

    print!("Waiting for the cluster to join");
    let _ = io::stdout().flush();
    let deadline = Instant::now() + Duration::from_secs(15);
    loop {
        let mut all_joined = true;
        for n in &nodes {
            let view = fetch_cluster_nodes(base, &n.host, n.port)?;
            if view.len() < nodes.len() {
                all_joined = false;
                break;
            }
        }
        if all_joined {
            break;
        }
        if Instant::now() >= deadline {
            println!();
            return Err("Timed out waiting for nodes to join via CLUSTER MEET".into());
        }
        print!(".");
        let _ = io::stdout().flush();
        std::thread::sleep(Duration::from_millis(200));
    }
    println!();

    for (r_offset, &master_idx) in replica_assignments.iter().enumerate() {
        let r = &nodes[num_masters + r_offset];
        let m = &nodes[master_idx];
        let mut c = connect_node(base, &r.host, r.port)?;
        call_str(&mut c, &["CLUSTER", "REPLICATE", &m.id])?;
    }

    // Wait for cluster_state:ok across all nodes.
    let ok_deadline = Instant::now() + Duration::from_secs(15);
    loop {
        let mut all_ok = true;
        for n in &nodes {
            let mut c = connect_node(base, &n.host, n.port)?;
            let info = reply_to_string(call_str(&mut c, &["CLUSTER", "INFO"])?)?;
            if cluster_info_field(&info, "cluster_state").as_deref() != Some("ok") {
                all_ok = false;
                break;
            }
        }
        if all_ok {
            break;
        }
        if Instant::now() >= ok_deadline {
            return Err("Timed out waiting for cluster_state:ok".into());
        }
        std::thread::sleep(Duration::from_millis(150));
    }

    cmd_check(base, &(first.host.clone(), first.port), false)
}

fn cmd_check(
    base: &Target,
    addr: &(String, u16),
    search_multiple_owners: bool,
) -> Result<i32, String> {
    let nodes = fetch_cluster_nodes(base, &addr.0, addr.1)?;
    let mut errors = 0usize;

    let mut views: Vec<(NodeInfo, Vec<NodeInfo>)> = Vec::new();
    for n in &nodes {
        match fetch_cluster_nodes(base, &n.host, n.port) {
            Ok(v) => views.push((n.clone(), v)),
            Err(err) => {
                println!("[ERR] Cannot reach {}: {err}", n.addr_str());
                errors += 1;
            }
        }
    }

    // Print master summary (keys, slots, replicas).
    let mut total_keys: i64 = 0;
    let mut total_slots = 0usize;
    let masters: Vec<&NodeInfo> = nodes.iter().filter(|n| n.is_master).collect();
    for m in &masters {
        let keys = connect_node(base, &m.host, m.port)
            .and_then(|mut c| reply_to_i64(call_str(&mut c, &["DBSIZE"])?))
            .unwrap_or(0);
        let repl_count = nodes
            .iter()
            .filter(|r| !r.is_master && r.master_id.as_deref() == Some(m.id.as_str()))
            .count();
        total_keys += keys;
        total_slots += m.slots.len();
        println!(
            "M: {} {}\n   slots:{} ({} slots) master\n   {} additional replica(s) | {} keys",
            m.id,
            m.addr_str(),
            format_slot_set(&m.slots),
            m.slots.len(),
            repl_count,
            keys
        );
    }
    println!(
        "[OK] {total_keys} keys in {} masters ({total_slots} slots).",
        masters.len()
    );

    // 1. Check that all reachable nodes agree on slot ownership.
    let slot_map = |view: &[NodeInfo]| -> Vec<Option<String>> {
        let mut map = vec![None; NUM_SLOTS];
        for n in view {
            if n.is_master {
                for &s in &n.slots {
                    map[usize::from(s)] = Some(n.id.clone());
                }
            }
        }
        map
    };
    if let Some((ref_node, ref_view)) = views.first() {
        let ref_map = slot_map(ref_view);
        let mut agree = true;
        for (n, v) in &views[1..] {
            if slot_map(v) != ref_map {
                println!(
                    "[ERR] Nodes {} and {} disagree about slot configuration.",
                    ref_node.addr_str(),
                    n.addr_str()
                );
                agree = false;
                errors += 1;
            }
        }
        if agree {
            println!("[OK] All nodes agree about slots configuration.");
        }
    }

    // 2. Check for open MIGRATING / IMPORTING slots across all nodes.
    let mut open_slots = 0usize;
    for (n, v) in &views {
        if let Some(me) = v.iter().find(|x| x.is_myself) {
            for (&slot, target) in &me.migrating {
                println!(
                    "[ERR] Slot {slot} is in migrating state on {} -> {target}",
                    n.addr_str()
                );
                open_slots += 1;
                errors += 1;
            }
            for (&slot, source) in &me.importing {
                println!(
                    "[ERR] Slot {slot} is in importing state on {} <- {source}",
                    n.addr_str()
                );
                open_slots += 1;
                errors += 1;
            }
        }
    }
    if open_slots == 0 {
        println!(">>> Check for open slots...\n[OK] No open slots found.");
    }

    // 3. Check full 16,384-slot coverage (and optional multi-owner check).
    let mut owners: Vec<Vec<String>> = vec![Vec::new(); NUM_SLOTS];
    for (n, v) in &views {
        if let Some(me) = v.iter().find(|x| x.is_myself && x.is_master) {
            for &s in &me.slots {
                owners[usize::from(s)].push(n.id.clone());
            }
        }
    }
    let uncovered: Vec<u16> = owners
        .iter()
        .enumerate()
        .filter_map(|(s, o)| o.is_empty().then_some(s as u16))
        .collect();
    if uncovered.is_empty() {
        println!("[OK] All {NUM_SLOTS} slots covered.");
    } else {
        println!(
            "[ERR] Not all {NUM_SLOTS} slots are covered by nodes ({} uncovered).",
            uncovered.len()
        );
        errors += 1;
    }
    if search_multiple_owners {
        for (s, o) in owners.iter().enumerate() {
            if o.len() > 1 {
                println!("[ERR] Slot {s} has multiple owners: {}", o.join(", "));
                errors += 1;
            }
        }
    }

    Ok(i32::from(errors > 0))
}

fn cmd_info(base: &Target, addr: &(String, u16)) -> Result<i32, String> {
    let nodes = fetch_cluster_nodes(base, &addr.0, addr.1)?;
    let masters: Vec<&NodeInfo> = nodes.iter().filter(|n| n.is_master).collect();
    let mut total_keys = 0i64;
    let mut total_slots = 0usize;
    for m in &masters {
        let keys = connect_node(base, &m.host, m.port)
            .and_then(|mut c| reply_to_i64(call_str(&mut c, &["DBSIZE"])?))
            .unwrap_or(0);
        let repls = nodes
            .iter()
            .filter(|r| !r.is_master && r.master_id.as_deref() == Some(m.id.as_str()))
            .count();
        total_keys += keys;
        total_slots += m.slots.len();
        println!(
            "{} ({}...) -> {keys} keys | {} slots | {repls} slaves.",
            m.addr_str(),
            &m.id[..m.id.len().min(8)],
            m.slots.len()
        );
    }
    println!(
        "[OK] {total_keys} keys in {} masters ({total_slots} slots).",
        masters.len()
    );
    Ok(0)
}

fn cmd_add_node(
    base: &Target,
    new_addr: &(String, u16),
    existing_addr: &(String, u16),
    as_replica: bool,
    master_id: Option<&str>,
) -> Result<i32, String> {
    let existing_nodes = fetch_cluster_nodes(base, &existing_addr.0, existing_addr.1)?;
    let mut new_c = connect_node(base, &new_addr.0, new_addr.1)?;
    let dbsize = reply_to_i64(call_str(&mut new_c, &["DBSIZE"])?)?;
    if dbsize > 0 {
        return Err(format!(
            "New node {} is not empty (DBSIZE = {dbsize})",
            format_host_port(&new_addr.0, new_addr.1)
        ));
    }
    let raw_new = reply_to_string(call_str(&mut new_c, &["CLUSTER", "NODES"])?)?;
    let parsed_new = parse_cluster_nodes(&raw_new, &new_addr.0)?;
    let new_me = parsed_new
        .iter()
        .find(|n| n.is_myself)
        .ok_or_else(|| "new node missing myself in CLUSTER NODES".to_string())?;
    if !new_me.slots.is_empty() || parsed_new.len() > 1 {
        return Err(format!(
            "New node {} is already part of a cluster",
            format_host_port(&new_addr.0, new_addr.1)
        ));
    }
    if existing_nodes.iter().any(|n| n.id == new_me.id) {
        return Err(format!("Node {} is already in the cluster", new_me.id));
    }

    let chosen_master = if as_replica {
        let masters: Vec<&NodeInfo> = existing_nodes
            .iter()
            .filter(|n| n.is_master && !n.is_fail)
            .collect();
        if let Some(mid) = master_id {
            if !masters.iter().any(|m| m.id == mid) {
                return Err(format!("Unknown or non-master --cluster-master-id {mid}"));
            }
            Some(mid.to_string())
        } else {
            // Pick the primary with the fewest replicas.
            let best = masters
                .iter()
                .min_by_key(|m| {
                    let count = existing_nodes
                        .iter()
                        .filter(|r| !r.is_master && r.master_id.as_deref() == Some(m.id.as_str()))
                        .count();
                    (count, &m.id)
                })
                .ok_or_else(|| "no eligible master found for new replica".to_string())?;
            Some(best.id.clone())
        }
    } else {
        None
    };

    let mut ex_c = connect_node(base, &existing_addr.0, existing_addr.1)?;
    let new_port_s = new_addr.1.to_string();
    let new_bus_s = new_me.bus_port.to_string();
    println!(
        ">>> Adding node {} to cluster {}",
        format_host_port(&new_addr.0, new_addr.1),
        format_host_port(&existing_addr.0, existing_addr.1)
    );
    call_str(
        &mut ex_c,
        &["CLUSTER", "MEET", &new_addr.0, &new_port_s, &new_bus_s],
    )?;

    let expected_count = existing_nodes.len() + 1;
    let deadline = Instant::now() + Duration::from_secs(10);
    loop {
        let new_view = fetch_cluster_nodes(base, &new_addr.0, new_addr.1)?;
        let ex_view = fetch_cluster_nodes(base, &existing_addr.0, existing_addr.1)?;
        if new_view.len() >= expected_count && ex_view.iter().any(|n| n.id == new_me.id) {
            break;
        }
        if Instant::now() >= deadline {
            return Err("Timed out waiting for new node to join cluster".into());
        }
        std::thread::sleep(Duration::from_millis(100));
    }

    if let Some(mid) = chosen_master {
        println!(">>> Configure node as replica of {mid}.");
        call_str(&mut new_c, &["CLUSTER", "REPLICATE", &mid])?;
    }

    println!("[OK] New node added correctly.");
    Ok(0)
}

fn cmd_del_node(base: &Target, addr: &(String, u16), node_id: &str) -> Result<i32, String> {
    let nodes = fetch_cluster_nodes(base, &addr.0, addr.1)?;
    let Some(target) = nodes.iter().find(|n| n.id == node_id) else {
        return Err(format!("No such node ID {node_id} in the cluster"));
    };
    if target.is_master && !target.slots.is_empty() {
        return Err(format!(
            "Node {} ({}) is not empty! Reshard data away ({} slots) and try again.",
            target.id,
            target.addr_str(),
            target.slots.len()
        ));
    }
    println!(
        ">>> Removing node {} ({}) from cluster",
        target.id,
        target.addr_str()
    );

    // If removing an empty master that still has replicas, repoint them to another master.
    let fallback_master = nodes
        .iter()
        .find(|n| n.is_master && n.id != target.id && !n.is_fail)
        .map(|n| n.id.clone());
    for n in &nodes {
        if n.id == target.id {
            continue;
        }
        if !n.is_master && n.master_id.as_deref() == Some(target.id.as_str()) {
            if let Some(fm) = &fallback_master {
                if let Ok(mut c) = connect_node(base, &n.host, n.port) {
                    let _ = call_str(&mut c, &["CLUSTER", "REPLICATE", fm]);
                }
            }
        }
    }

    for n in &nodes {
        if n.id == target.id {
            continue;
        }
        if let Ok(mut c) = connect_node(base, &n.host, n.port) {
            let _ = call_str(&mut c, &["CLUSTER", "FORGET", &target.id]);
        }
    }

    if let Ok(mut c) = connect_node(base, &target.host, target.port) {
        let _ = call_str(&mut c, &["CLUSTER", "RESET", "SOFT"]);
    }
    println!("[OK] Node {} removed from cluster.", target.id);
    Ok(0)
}

#[allow(clippy::too_many_arguments)]
fn cmd_reshard(
    base: &Target,
    addr: &(String, u16),
    from_arg: Option<&str>,
    to_arg: Option<&str>,
    slots_arg: Option<usize>,
    yes: bool,
    timeout_ms: u64,
    pipeline: usize,
    replace: bool,
) -> Result<i32, String> {
    let nodes = fetch_cluster_nodes(base, &addr.0, addr.1)?;
    let masters: Vec<NodeInfo> = nodes
        .iter()
        .filter(|n| n.is_master && !n.is_fail)
        .cloned()
        .collect();
    if masters.len() < 2 {
        return Err("Need at least 2 healthy masters to reshard".into());
    }

    let num_slots = slots_arg.ok_or_else(|| "reshard requires --cluster-slots <N>".to_string())?;
    let to_id = to_arg.ok_or_else(|| "reshard requires --cluster-to <node-id>".to_string())?;
    let target = masters
        .iter()
        .find(|m| m.id == to_id)
        .ok_or_else(|| format!("Target node {to_id} is not a healthy master"))?
        .clone();

    let from_spec = from_arg.unwrap_or("all");
    let mut sources: Vec<NodeInfo> = if from_spec.eq_ignore_ascii_case("all") {
        masters
            .iter()
            .filter(|m| m.id != target.id && !m.slots.is_empty())
            .cloned()
            .collect()
    } else {
        let ids: Vec<&str> = from_spec.split(',').map(str::trim).filter(|s| !s.is_empty()).collect();
        let mut out = Vec::new();
        for sid in ids {
            if sid == target.id {
                return Err("Source node cannot be the same as target node".into());
            }
            let src = masters
                .iter()
                .find(|m| m.id == sid)
                .ok_or_else(|| format!("Source node {sid} is not a healthy master"))?;
            out.push(src.clone());
        }
        out
    };
    sources.sort_by(|a, b| b.slots.len().cmp(&a.slots.len()).then_with(|| a.id.cmp(&b.id)));

    let total_avail: usize = sources.iter().map(|s| s.slots.len()).sum();
    if total_avail < num_slots {
        return Err(format!(
            "Requested {num_slots} slots but source node(s) only hold {total_avail} slots"
        ));
    }

    // Proportional slot selection across source primaries.
    let mut plan: Vec<(u16, NodeInfo)> = Vec::with_capacity(num_slots);
    let mut remaining = num_slots;
    for (idx, src) in sources.iter().enumerate() {
        if remaining == 0 {
            break;
        }
        let share = if idx + 1 == sources.len() {
            remaining.min(src.slots.len())
        } else {
            let prop = ((src.slots.len() as f64 / total_avail as f64) * num_slots as f64).floor()
                as usize;
            prop.max(usize::from(remaining > 0 && !src.slots.is_empty()))
                .min(src.slots.len())
                .min(remaining)
        };
        for &slot in src.slots.iter().take(share) {
            plan.push((slot, src.clone()));
            remaining -= 1;
            if remaining == 0 {
                break;
            }
        }
    }
    // Top up if floor rounding left any remainder.
    if remaining > 0 {
        let planned_slots: BTreeSet<u16> = plan.iter().map(|&(s, _)| s).collect();
        'outer: for src in &sources {
            for &slot in &src.slots {
                if !planned_slots.contains(&slot) {
                    plan.push((slot, src.clone()));
                    remaining -= 1;
                    if remaining == 0 {
                        break 'outer;
                    }
                }
            }
        }
    }

    println!(
        "Ready to move {} slots to {} ({}).",
        plan.len(),
        target.id,
        target.addr_str()
    );
    if !confirm_yes(yes, "Do you want to proceed with the proposed reshard plan (yes/no)? ")? {
        println!("Aborted.");
        return Ok(1);
    }

    let mut pool = ConnPool::new(base);
    let mut total_keys = 0usize;
    for (slot, src) in &plan {
        total_keys += move_slot(
            &mut pool,
            base,
            &masters,
            *slot,
            src,
            &target,
            timeout_ms,
            pipeline,
            replace,
        )?;
    }
    wait_for_slot_convergence(base, addr, Duration::from_secs(5))?;
    println!(
        "[OK] Moved {} slots ({total_keys} keys) to {} ({}).",
        plan.len(),
        target.id,
        target.addr_str()
    );
    Ok(0)
}

/// Compute target slot counts for each participating master given weights,
/// guaranteeing the sum equals `NUM_SLOTS`.
fn compute_rebalance_targets(weights: &[f64]) -> Vec<usize> {
    let total_weight: f64 = weights.iter().sum();
    if total_weight <= 0.0 || weights.is_empty() {
        return vec![0; weights.len()];
    }
    let mut targets: Vec<usize> = weights
        .iter()
        .map(|&w| ((w / total_weight) * NUM_SLOTS as f64).floor() as usize)
        .collect();
    let assigned: usize = targets.iter().sum();
    let mut rem = NUM_SLOTS.saturating_sub(assigned);
    // Distribute rounding remainder to highest-fractional-part positive-weight masters.
    let mut order: Vec<(usize, f64)> = weights
        .iter()
        .enumerate()
        .filter(|(_, &w)| w > 0.0)
        .map(|(i, &w)| {
            let exact = (w / total_weight) * NUM_SLOTS as f64;
            (i, exact - exact.floor())
        })
        .collect();
    order.sort_by(|a, b| b.1.total_cmp(&a.1).then_with(|| a.0.cmp(&b.0)));
    for (idx, _) in order {
        if rem == 0 {
            break;
        }
        targets[idx] += 1;
        rem -= 1;
    }
    targets
}

#[allow(clippy::too_many_arguments)]
fn cmd_rebalance(
    base: &Target,
    addr: &(String, u16),
    weights_map: &HashMap<String, f64>,
    use_empty_masters: bool,
    threshold: f64,
    simulate: bool,
    timeout_ms: u64,
    pipeline: usize,
    replace: bool,
) -> Result<i32, String> {
    let nodes = fetch_cluster_nodes(base, &addr.0, addr.1)?;
    let masters: Vec<NodeInfo> = nodes
        .iter()
        .filter(|n| n.is_master && !n.is_fail)
        .cloned()
        .collect();

    let participating: Vec<NodeInfo> = masters
        .iter()
        .filter(|m| {
            let explicit_w = weights_map.get(&m.id).copied();
            if let Some(w) = explicit_w {
                w > 0.0 || !m.slots.is_empty()
            } else {
                use_empty_masters || !m.slots.is_empty()
            }
        })
        .cloned()
        .collect();

    if participating.is_empty() {
        return Err("No eligible masters to rebalance".into());
    }
    let weights: Vec<f64> = participating
        .iter()
        .map(|m| weights_map.get(&m.id).copied().unwrap_or(1.0))
        .collect();
    if weights.iter().all(|&w| w <= 0.0) {
        return Err("At least one master must have a positive weight".into());
    }

    let targets = compute_rebalance_targets(&weights);
    let mut needs_rebalance = false;
    let mut balances: Vec<isize> = Vec::with_capacity(participating.len());
    for (m, (&target_slots, &w)) in participating.iter().zip(targets.iter().zip(weights.iter())) {
        let cur = m.slots.len() as isize;
        let diff = cur - target_slots as isize;
        balances.push(diff);
        if (w == 0.0 && cur > 0) || (cur == 0 && target_slots > 0) {
            needs_rebalance = true;
        } else if target_slots > 0 {
            let pct = (diff.unsigned_abs() as f64 / target_slots as f64) * 100.0;
            if pct >= threshold {
                needs_rebalance = true;
            }
        }
    }

    if !needs_rebalance {
        println!("*** No rebalancing needed! All nodes are within the {threshold:.2}% threshold.");
        return Ok(0);
    }

    // Build concrete `(slot, donor_idx, recipient_idx)` movement plan.
    let mut donor_slots: Vec<Vec<u16>> = participating
        .iter()
        .map(|m| m.slots.iter().copied().collect())
        .collect();
    let mut moves: Vec<(u16, usize, usize)> = Vec::new();
    let mut donors: Vec<usize> = (0..participating.len()).filter(|&i| balances[i] > 0).collect();
    let mut recipients: Vec<usize> = (0..participating.len()).filter(|&i| balances[i] < 0).collect();
    donors.sort_by(|&a, &b| balances[b].cmp(&balances[a]));
    recipients.sort_by(|&a, &b| balances[a].cmp(&balances[b]));

    let mut d_idx = 0;
    let mut r_idx = 0;
    while d_idx < donors.len() && r_idx < recipients.len() {
        let d = donors[d_idx];
        let r = recipients[r_idx];
        let take = (balances[d] as usize).min((-balances[r]) as usize);
        for _ in 0..take {
            if let Some(slot) = donor_slots[d].pop() {
                moves.push((slot, d, r));
            }
        }
        balances[d] -= take as isize;
        balances[r] += take as isize;
        if balances[d] == 0 {
            d_idx += 1;
        }
        if balances[r] == 0 {
            r_idx += 1;
        }
    }

    println!(
        ">>> Rebalancing {} slots across {} masters...",
        moves.len(),
        participating.len()
    );
    if simulate {
        let mut per_pair: BTreeMap<(usize, usize), usize> = BTreeMap::new();
        for &(_, d, r) in &moves {
            *per_pair.entry((d, r)).or_default() += 1;
        }
        for ((d, r), cnt) in per_pair {
            println!(
                "  [SIMULATE] Move {cnt} slots from {} -> {}",
                participating[d].addr_str(),
                participating[r].addr_str()
            );
        }
        return Ok(0);
    }

    let mut pool = ConnPool::new(base);
    let mut total_keys = 0usize;
    for (slot, d, r) in &moves {
        total_keys += move_slot(
            &mut pool,
            base,
            &masters,
            *slot,
            &participating[*d],
            &participating[*r],
            timeout_ms,
            pipeline,
            replace,
        )?;
    }
    wait_for_slot_convergence(base, addr, Duration::from_secs(5))?;
    println!(
        "[OK] Rebalanced {} slots ({total_keys} keys moved).",
        moves.len()
    );
    Ok(0)
}

fn cmd_fix(
    base: &Target,
    addr: &(String, u16),
    timeout_ms: u64,
    pipeline: usize,
) -> Result<i32, String> {
    let nodes = fetch_cluster_nodes(base, &addr.0, addr.1)?;
    let mut views: BTreeMap<String, NodeInfo> = BTreeMap::new();
    for n in &nodes {
        if let Ok(v) = fetch_cluster_nodes(base, &n.host, n.port) {
            if let Some(me) = v.into_iter().find(|x| x.is_myself) {
                views.insert(me.id.clone(), me);
            }
        }
    }
    let masters: Vec<NodeInfo> = views
        .values()
        .filter(|n| n.is_master && !n.is_fail)
        .cloned()
        .collect();

    // 1. Collect all open MIGRATING / IMPORTING slots.
    let mut migrating_map: BTreeMap<u16, (String, String)> = BTreeMap::new(); // slot -> (src, dst)
    let mut importing_map: BTreeMap<u16, (String, String)> = BTreeMap::new(); // slot -> (dst, src)
    for n in views.values() {
        for (&slot, dst) in &n.migrating {
            migrating_map.insert(slot, (n.id.clone(), dst.clone()));
        }
        for (&slot, src) in &n.importing {
            importing_map.insert(slot, (n.id.clone(), src.clone()));
        }
    }

    let mut pool = ConnPool::new(base);
    let open_slots: BTreeSet<u16> = migrating_map
        .keys()
        .chain(importing_map.keys())
        .copied()
        .collect();
    for slot in open_slots {
        match (migrating_map.get(&slot), importing_map.get(&slot)) {
            (Some((src_id, dst_id)), Some((imp_dst_id, imp_src_id)))
                if src_id == imp_src_id && dst_id == imp_dst_id =>
            {
                if let (Some(src), Some(dst)) = (views.get(src_id), views.get(dst_id)) {
                    println!(
                        ">>> Completing open migration for slot {slot}: {} -> {}",
                        src.addr_str(),
                        dst.addr_str()
                    );
                    move_slot(
                        &mut pool,
                        base,
                        &masters,
                        slot,
                        src,
                        dst,
                        timeout_ms,
                        pipeline,
                        true,
                    )?;
                }
            }
            _ => {
                // Single-sided orphan MIGRATING or IMPORTING state -> stabilize.
                let slot_s = slot.to_string();
                if let Some((src_id, _)) = migrating_map.get(&slot) {
                    if let Some(src) = views.get(src_id) {
                        println!(">>> Stabilizing orphan MIGRATING slot {slot} on {}", src.addr_str());
                        if let Ok(mut c) = connect_node(base, &src.host, src.port) {
                            let _ = call_str(&mut c, &["CLUSTER", "SETSLOT", &slot_s, "STABLE"]);
                        }
                    }
                }
                if let Some((dst_id, _)) = importing_map.get(&slot) {
                    if let Some(dst) = views.get(dst_id) {
                        println!(">>> Stabilizing orphan IMPORTING slot {slot} on {}", dst.addr_str());
                        if let Ok(mut c) = connect_node(base, &dst.host, dst.port) {
                            let _ = call_str(&mut c, &["CLUSTER", "SETSLOT", &slot_s, "STABLE"]);
                        }
                    }
                }
            }
        }
    }

    // 2. Assign any uncovered slots to the master holding keys in that slot
    //    (or the master with the fewest slots).
    let refreshed = fetch_cluster_nodes(base, &addr.0, addr.1)?;
    let mut covered = [false; NUM_SLOTS];
    let mut master_counts: Vec<(NodeInfo, usize)> = refreshed
        .iter()
        .filter(|n| n.is_master && !n.is_fail)
        .map(|m| {
            for &s in &m.slots {
                covered[usize::from(s)] = true;
            }
            (m.clone(), m.slots.len())
        })
        .collect();

    if !master_counts.is_empty() {
        for (slot, is_cov) in covered.iter().enumerate() {
            if *is_cov {
                continue;
            }
            let slot_s = slot.to_string();
            let mut chosen: Option<usize> = None;
            for (idx, (m, _)) in master_counts.iter().enumerate() {
                if let Ok(mut c) = connect_node(base, &m.host, m.port) {
                    if let Ok(cnt) = call_str(&mut c, &["CLUSTER", "COUNTKEYSINSLOT", &slot_s])
                        .and_then(reply_to_i64)
                    {
                        if cnt > 0 {
                            chosen = Some(idx);
                            break;
                        }
                    }
                }
            }
            let idx = chosen.unwrap_or_else(|| {
                master_counts
                    .iter()
                    .enumerate()
                    .min_by_key(|(_, (m, cnt))| (*cnt, &m.id))
                    .map(|(i, _)| i)
                    .unwrap_or(0)
            });
            let target = &master_counts[idx].0;
            println!(">>> Assigning uncovered slot {slot} to {}", target.addr_str());
            let mut c = connect_node(base, &target.host, target.port)?;
            call_str(&mut c, &["CLUSTER", "ADDSLOTS", &slot_s])?;
            master_counts[idx].1 += 1;
        }
    }

    cmd_check(base, addr, false)
}

fn cmd_call(
    base: &Target,
    addr: &(String, u16),
    cmd_args: &[Vec<u8>],
    only_masters: bool,
) -> Result<i32, String> {
    let mut nodes = fetch_cluster_nodes(base, &addr.0, addr.1)?;
    if only_masters {
        nodes.retain(|n| n.is_master);
    }
    nodes.sort_by_key(|a| a.addr_str());
    let mut any_err = false;
    for n in &nodes {
        match connect_node(base, &n.host, n.port) {
            Ok(mut c) => match c.call(cmd_args.iter().map(Vec::as_slice)) {
                Ok(reply) => {
                    if reply.is_error() {
                        any_err = true;
                    }
                    let rendered = format(&reply, Mode::Human);
                    let text = String::from_utf8_lossy(&rendered);
                    println!("{}: {}", n.addr_str(), text.trim_end());
                }
                Err(e) => {
                    any_err = true;
                    eprintln!("{}: (error) {e}", n.addr_str());
                }
            },
            Err(e) => {
                any_err = true;
                eprintln!("{}: (error) {e}", n.addr_str());
            }
        }
    }
    Ok(i32::from(any_err))
}

fn format_slot_set(slots: &BTreeSet<u16>) -> String {
    if slots.is_empty() {
        return "[]".to_string();
    }
    let mut ranges: Vec<(u16, u16)> = Vec::new();
    let mut cur: Option<(u16, u16)> = None;
    for &s in slots {
        match cur {
            Some((start, end)) if s == end + 1 => cur = Some((start, s)),
            Some(r) => {
                ranges.push(r);
                cur = Some((s, s));
            }
            None => cur = Some((s, s)),
        }
    }
    if let Some(r) = cur {
        ranges.push(r);
    }
    let parts: Vec<String> = ranges
        .into_iter()
        .map(|(s, e)| {
            if s == e {
                format!("[{s}]")
            } else {
                format!("[{s}-{e}]")
            }
        })
        .collect();
    parts.join(",")
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn parses_host_port_and_redirects() {
        assert_eq!(parse_host_port("127.0.0.1:7000").unwrap(), ("127.0.0.1".into(), 7000));
        assert_eq!(parse_host_port("[::1]:7001").unwrap(), ("::1".into(), 7001));
        assert!(parse_host_port("127.0.0.1").is_err());
        assert!(parse_host_port("127.0.0.1:0").is_err());

        assert_eq!(
            parse_redirect(b"MOVED 12182 127.0.0.1:7002"),
            Some(("MOVED", 12182, "127.0.0.1".into(), 7002))
        );
        assert_eq!(
            parse_redirect(b"ASK 42 [::1]:7003"),
            Some(("ASK", 42, "::1".into(), 7003))
        );
        assert_eq!(parse_redirect(b"ERR something else"), None);
    }

    #[test]
    fn slot_ranges_cover_all_16384_slots_evenly() {
        for masters in [3, 4, 5, 7] {
            let ranges = compute_slot_ranges(masters);
            assert_eq!(ranges.len(), masters);
            assert_eq!(ranges[0].0, 0);
            assert_eq!(ranges.last().unwrap().1, (NUM_SLOTS - 1) as u16);
            let mut total = 0usize;
            for w in ranges.windows(2) {
                assert_eq!(w[0].1 + 1, w[1].0);
            }
            for (s, e) in ranges {
                total += usize::from(e) - usize::from(s) + 1;
            }
            assert_eq!(total, NUM_SLOTS);
        }
    }

    #[test]
    fn rebalance_targets_sum_to_num_slots_and_respect_weights() {
        let equal = compute_rebalance_targets(&[1.0, 1.0, 1.0, 1.0]);
        assert_eq!(equal, vec![4096, 4096, 4096, 4096]);
        let weighted = compute_rebalance_targets(&[2.0, 1.0, 1.0]);
        assert_eq!(weighted, vec![8192, 4096, 4096]);
        let drained = compute_rebalance_targets(&[0.0, 1.0, 1.0, 1.0]);
        assert_eq!(drained[0], 0);
        assert_eq!(drained.iter().sum::<usize>(), NUM_SLOTS);
    }

    #[test]
    fn parses_cluster_nodes_with_open_slots() {
        let raw = "\
1111111111111111111111111111111111111111 127.0.0.1:7001@17001 myself,master - 0 0 1 connected 0-5460 [42->-2222222222222222222222222222222222222222]\n\
2222222222222222222222222222222222222222 127.0.0.1:7002@17002 master - 0 0 2 connected 5461-10922 [42-<-1111111111111111111111111111111111111111]\n";
        let nodes = parse_cluster_nodes(raw, "127.0.0.1").unwrap();
        assert_eq!(nodes.len(), 2);
        assert_eq!(nodes[0].slots.len(), 5461);
        assert_eq!(
            nodes[0].migrating.get(&42).map(String::as_str),
            Some("2222222222222222222222222222222222222222")
        );
        assert_eq!(
            nodes[1].importing.get(&42).map(String::as_str),
            Some("1111111111111111111111111111111111111111")
        );
    }
}
