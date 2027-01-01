//! `CLUSTER *`, `ASKING`, `READONLY`, `READWRITE`, `MIGRATE`, and `TRIMSLOTS`.

use crate::cluster::{
    key_hash_slot, random_node_id, ClusterNode, LinkState, MigrationTask, NodeRole,
    CLUSTER_BUS_PORT_OFFSET, CLUSTER_DISABLED_ERR, FORGET_BLACKLIST_TTL, NUM_SLOTS,
};
use crate::commands::dump;
use crate::engine::{
    c_str, error_from_bytes, parse_i64, wrong_arity, Engine, Reply, NOT_INTEGER, SYNTAX,
};
use crate::persist::Ticket;
use crate::replication::encode_resp_command;
use crate::resp::Resp;
use crate::store::{now_ms, Store};
use bytes::Bytes;
use std::collections::{BTreeMap, HashMap, HashSet};
use std::fmt::Write as _;
use std::io::{BufRead, BufReader, Write as _};
use std::net::{TcpStream as StdTcpStream, ToSocketAddrs};
use std::time::{Duration, Instant};
use tokio::io::{AsyncBufReadExt, AsyncWriteExt, BufReader as TokioBufReader};
use tokio::net::TcpStream as TokioTcpStream;

const HELP: &[&str] = &[
    "CLUSTER <subcommand> [<arg> [value] [opt] ...]. Subcommands are:",
    "ADDSLOTS <slot> [<slot> ...]",
    "    Assign slots to current node.",
    "ADDSLOTSRANGE <start slot> <end slot> [<start slot> <end slot> ...]",
    "    Assign slot ranges to current node.",
    "BUMPEPOCH",
    "    Advance the cluster config epoch.",
    "COUNT-FAILURE-REPORTS <node-id>",
    "    Return number of failure reports for <node-id>.",
    "COUNTKEYSINSLOT <slot>",
    "    Return the number of keys in <slot>.",
    "DELSLOTS <slot> [<slot> ...]",
    "    Delete slots information from current node.",
    "DELSLOTSRANGE <start slot> <end slot> [<start slot> <end slot> ...]",
    "    Delete slot ranges information from current node.",
    "FAILOVER [FORCE|TAKEOVER]",
    "    Promote current replica node to being a master.",
    "FLUSHSLOTS",
    "    Delete current node own slots information.",
    "FORGET <node-id>",
    "    Remove a node from the cluster.",
    "GETKEYSINSLOT <slot> <count>",
    "    Return key names stored by current node in a specific slot.",
    "HELP",
    "    Print this help.",
    "INFO",
    "    Return information about the cluster.",
    "KEYSLOT <key>",
    "    Return the hash slot for <key>.",
    "LINKS",
    "    Return a list of all TCP links to and from peer nodes.",
    "MEET <ip> <port> [<cluster-bus-port>]",
    "    Connect nodes into a working cluster.",
    "MIGRATION <IMPORT|STATUS|CANCEL> [...]",
    "    Manage atomic slot migrations.",
    "MYID",
    "    Return the node id.",
    "MYSHARDID",
    "    Return the node's shard id.",
    "NODES",
    "    Return cluster configuration seen by node.",
    "REPLICAS <node-id>",
    "    Return <node-id> replicas.",
    "REPLICATE <node-id>",
    "    Configure current node as replica to <node-id>.",
    "RESET [HARD|SOFT]",
    "    Reset current node cluster state.",
    "SAVECONFIG",
    "    Force saving cluster state on disk.",
    "SET-CONFIG-EPOCH <epoch>",
    "    Set config epoch of current node.",
    "SETSLOT <slot> (IMPORTING|MIGRATING|STABLE|NODE <node-id>)",
    "    Set slot state.",
    "SHARDS",
    "    Return information about slot range mappings and the nodes serving them.",
    "SLAVES <node-id>",
    "    Return <node-id> replicas (deprecated alias of REPLICAS).",
    "SLOT-STATS <SLOTSRANGE start end | ORDERBY metric [LIMIT n] [ASC|DESC]>",
    "    Return an array of slot usage statistics for slots assigned to the current shard.",
    "SLOTS",
    "    Return information about slots range mappings.",
    "SYNCSLOTS <subcommand> [...]",
    "    Internal command used during atomic slot migration.",
];

/// Dispatch `CLUSTER` and its 31 subcommands.
pub(crate) fn cluster(engine: &Engine, store: &Store, args: &[Bytes], now: u64) -> Reply {
    let [subcommand, rest @ ..] = args else {
        return Err(wrong_arity("cluster"));
    };
    let upper = subcommand.to_ascii_uppercase();
    // Validate subcommand and arity first so standalone mode matches Redis 8.12.2
    // and `implemented_list_is_exact`.
    let arity_ok = match upper.as_slice() {
        b"ADDSLOTS" => (!rest.is_empty(), "cluster|addslots"),
        b"ADDSLOTSRANGE" => (rest.len() >= 2, "cluster|addslotsrange"),
        b"BUMPEPOCH" => (rest.is_empty(), "cluster|bumpepoch"),
        b"COUNT-FAILURE-REPORTS" => (rest.len() == 1, "cluster|count-failure-reports"),
        b"COUNTKEYSINSLOT" => (rest.len() == 1, "cluster|countkeysinslot"),
        b"DELSLOTS" => (!rest.is_empty(), "cluster|delslots"),
        b"DELSLOTSRANGE" => (rest.len() >= 2, "cluster|delslotsrange"),
        b"FAILOVER" => (true, "cluster|failover"),
        b"FLUSHSLOTS" => (rest.is_empty(), "cluster|flushslots"),
        b"FORGET" => (rest.len() == 1, "cluster|forget"),
        b"GETKEYSINSLOT" => (rest.len() == 2, "cluster|getkeysinslot"),
        b"HELP" => (rest.is_empty(), "cluster|help"),
        b"INFO" => (rest.is_empty(), "cluster|info"),
        b"KEYSLOT" => (rest.len() == 1, "cluster|keyslot"),
        b"LINKS" => (rest.is_empty(), "cluster|links"),
        b"MEET" => (rest.len() >= 2, "cluster|meet"),
        b"MIGRATION" => (rest.len() >= 2, "cluster|migration"),
        b"MYID" => (rest.is_empty(), "cluster|myid"),
        b"MYSHARDID" => (rest.is_empty(), "cluster|myshardid"),
        b"NODES" => (rest.is_empty(), "cluster|nodes"),
        b"REPLICAS" => (rest.len() == 1, "cluster|replicas"),
        b"REPLICATE" => (rest.len() == 1, "cluster|replicate"),
        b"RESET" => (true, "cluster|reset"),
        b"SAVECONFIG" => (rest.is_empty(), "cluster|saveconfig"),
        b"SET-CONFIG-EPOCH" => (rest.len() == 1, "cluster|set-config-epoch"),
        b"SETSLOT" => (rest.len() >= 2, "cluster|setslot"),
        b"SHARDS" => (rest.is_empty(), "cluster|shards"),
        b"SLAVES" => (rest.len() == 1, "cluster|slaves"),
        b"SLOT-STATS" => (rest.len() >= 2, "cluster|slot-stats"),
        b"SLOTS" => (rest.is_empty(), "cluster|slots"),
        b"SYNCSLOTS" => (!rest.is_empty(), "cluster|syncslots"),
        _ => {
            let name = c_str(subcommand);
            let name = &name[..name.len().min(128)];
            return Err(error_from_bytes(
                &[b"ERR unknown subcommand '", name, b"'. Try CLUSTER HELP."].concat(),
            ));
        }
    };
    if !arity_ok.0 {
        return Err(wrong_arity(arity_ok.1));
    }
    if !engine.cluster().is_enabled() {
        return Err(Resp::error(CLUSTER_DISABLED_ERR));
    }

    match upper.as_slice() {
        b"ADDSLOTS" => cmd_addslots(engine, rest),
        b"ADDSLOTSRANGE" => cmd_addslotsrange(engine, rest),
        b"BUMPEPOCH" => cmd_bumpepoch(engine),
        b"COUNT-FAILURE-REPORTS" => cmd_count_failure_reports(engine, &rest[0]),
        b"COUNTKEYSINSLOT" => cmd_countkeysinslot(store, &rest[0], now),
        b"DELSLOTS" => cmd_delslots(engine, rest),
        b"DELSLOTSRANGE" => cmd_delslotsrange(engine, rest),
        b"FAILOVER" => cmd_failover(engine, rest),
        b"FLUSHSLOTS" => cmd_flushslots(engine),
        b"FORGET" => cmd_forget(engine, &rest[0]),
        b"GETKEYSINSLOT" => cmd_getkeysinslot(store, &rest[0], &rest[1], now),
        b"HELP" => Ok(Resp::Array(
            HELP.iter().map(|line| Resp::simple(line)).collect(),
        )),
        b"INFO" => cmd_info(engine),
        b"KEYSLOT" => Ok(Resp::Integer(i64::from(key_hash_slot(&rest[0])))),
        b"LINKS" => cmd_links(engine),
        b"MEET" => cmd_meet(engine, rest),
        b"MIGRATION" => cmd_migration(engine, rest),
        b"MYID" => Ok(Resp::bulk(engine.cluster().my_id())),
        b"MYSHARDID" => Ok(Resp::bulk(engine.cluster().my_shard_id())),
        b"NODES" => cmd_nodes(engine),
        b"REPLICAS" | b"SLAVES" => cmd_replicas(engine, &rest[0]),
        b"REPLICATE" => cmd_replicate(engine, &rest[0]),
        b"RESET" => cmd_reset(engine, store, rest),
        b"SAVECONFIG" => engine
            .cluster()
            .save_config()
            .map(|()| Resp::ok())
            .map_err(|e| Resp::error(format!("ERR Error saving cluster config: {e}"))),
        b"SET-CONFIG-EPOCH" => cmd_set_config_epoch(engine, &rest[0]),
        b"SETSLOT" => cmd_setslot(engine, store, rest, now),
        b"SHARDS" => cmd_shards(engine),
        b"SLOT-STATS" => cmd_slot_stats(engine, store, rest, now),
        b"SLOTS" => cmd_slots(engine),
        b"SYNCSLOTS" => cmd_syncslots(rest),
        _ => unreachable!(),
    }
}

/// Engine-level fallback for `ASKING`, `READONLY`, `READWRITE` (used when
/// invoked directly via `Engine::execute` without a TCP connection).
pub(crate) fn connection_flag_fallback(engine: &Engine, name: &[u8], args: &[Bytes]) -> Reply {
    let spelling = match name {
        b"ASKING" => "asking",
        b"READONLY" => "readonly",
        b"READWRITE" => "readwrite",
        _ => unreachable!(),
    };
    if !args.is_empty() {
        return Err(wrong_arity(spelling));
    }
    if !engine.cluster().is_enabled() {
        return Err(Resp::error(CLUSTER_DISABLED_ERR));
    }
    Ok(Resp::ok())
}

// ---------------------------------------------------------------------------
// Slot Parsing Helpers
// ---------------------------------------------------------------------------

fn parse_slot(arg: &[u8]) -> Result<u16, Resp> {
    let Some(n) = parse_i64(arg) else {
        return Err(Resp::error("ERR Invalid or out of range slot"));
    };
    if !(0..NUM_SLOTS as i64).contains(&n) {
        return Err(Resp::error("ERR Invalid or out of range slot"));
    }
    Ok(n as u16)
}

fn parse_slot_ranges(args: &[Bytes], arity_name: &str) -> Result<Vec<(u16, u16)>, Resp> {
    if args.len() < 2 || !args.len().is_multiple_of(2) {
        return Err(wrong_arity(arity_name));
    }
    let mut ranges = Vec::with_capacity(args.len() / 2);
    for pair in args.chunks_exact(2) {
        let start = parse_slot(&pair[0])?;
        let end = parse_slot(&pair[1])?;
        if start > end {
            return Err(Resp::error(format!(
                "ERR start slot number {start} is greater than end slot number {end}"
            )));
        }
        ranges.push((start, end));
    }
    Ok(ranges)
}

// ---------------------------------------------------------------------------
// CLUSTER Subcommand Implementations
// ---------------------------------------------------------------------------

fn cmd_addslots(engine: &Engine, args: &[Bytes]) -> Reply {
    let mut slots = Vec::with_capacity(args.len());
    let mut seen = HashSet::with_capacity(args.len());
    for arg in args {
        let slot = parse_slot(arg)?;
        if !seen.insert(slot) {
            return Err(Resp::error(format!("ERR Slot {slot} specified multiple times")));
        }
        slots.push(slot);
    }
    {
        let mut st = engine.cluster().state_write();
        for &slot in &slots {
            if st.slot_owners[usize::from(slot)].is_some() {
                return Err(Resp::error(format!("ERR Slot {slot} is already busy")));
            }
        }
        let my_id = st.my_id.clone();
        for slot in slots {
            st.set_slot_owner(slot, &my_id);
        }
    }
    let _ = engine.cluster().save_config();
    engine.cluster().broadcast_update();
    Ok(Resp::ok())
}

fn cmd_addslotsrange(engine: &Engine, args: &[Bytes]) -> Reply {
    let ranges = parse_slot_ranges(args, "cluster|addslotsrange")?;
    let mut seen = vec![false; NUM_SLOTS];
    for &(start, end) in &ranges {
        for s in start..=end {
            if seen[usize::from(s)] {
                return Err(Resp::error(format!("ERR Slot {s} specified multiple times")));
            }
            seen[usize::from(s)] = true;
        }
    }
    {
        let mut st = engine.cluster().state_write();
        for &(start, end) in &ranges {
            for s in start..=end {
                if st.slot_owners[usize::from(s)].is_some() {
                    return Err(Resp::error(format!("ERR Slot {s} is already busy")));
                }
            }
        }
        let my_id = st.my_id.clone();
        for (start, end) in ranges {
            for s in start..=end {
                st.set_slot_owner(s, &my_id);
            }
        }
    }
    let _ = engine.cluster().save_config();
    engine.cluster().broadcast_update();
    Ok(Resp::ok())
}

fn cmd_delslots(engine: &Engine, args: &[Bytes]) -> Reply {
    let mut slots = Vec::with_capacity(args.len());
    for arg in args {
        slots.push(parse_slot(arg)?);
    }
    {
        let mut st = engine.cluster().state_write();
        let my_id = st.my_id.clone();
        for slot in slots {
            if st.slot_owners[usize::from(slot)].as_deref() == Some(my_id.as_str()) {
                st.clear_slot_owner(slot);
            }
            st.migrating.remove(&slot);
            st.importing.remove(&slot);
        }
    }
    let _ = engine.cluster().save_config();
    engine.cluster().broadcast_update();
    Ok(Resp::ok())
}

fn cmd_delslotsrange(engine: &Engine, args: &[Bytes]) -> Reply {
    let ranges = parse_slot_ranges(args, "cluster|delslotsrange")?;
    {
        let mut st = engine.cluster().state_write();
        let my_id = st.my_id.clone();
        for (start, end) in ranges {
            for s in start..=end {
                if st.slot_owners[usize::from(s)].as_deref() == Some(my_id.as_str()) {
                    st.clear_slot_owner(s);
                }
                st.migrating.remove(&s);
                st.importing.remove(&s);
            }
        }
    }
    let _ = engine.cluster().save_config();
    engine.cluster().broadcast_update();
    Ok(Resp::ok())
}

fn cmd_flushslots(engine: &Engine) -> Reply {
    {
        let mut st = engine.cluster().state_write();
        let my_id = st.my_id.clone();
        for s in 0..NUM_SLOTS as u16 {
            if st.slot_owners[usize::from(s)].as_deref() == Some(my_id.as_str()) {
                st.clear_slot_owner(s);
            }
        }
        st.migrating.clear();
        st.importing.clear();
    }
    let _ = engine.cluster().save_config();
    engine.cluster().broadcast_update();
    Ok(Resp::ok())
}

fn cmd_bumpepoch(engine: &Engine) -> Reply {
    let reply = {
        let mut st = engine.cluster().state_write();
        let is_master = st.me().is_master();
        if !is_master {
            format!("STILL {}", st.me().config_epoch)
        } else {
            st.current_epoch += 1;
            let new_epoch = st.current_epoch;
            st.me_mut().config_epoch = new_epoch;
            format!("BUMPED {new_epoch}")
        }
    };
    let _ = engine.cluster().save_config();
    engine.cluster().broadcast_update();
    Ok(Resp::Simple(Bytes::from(reply)))
}

fn cmd_set_config_epoch(engine: &Engine, arg: &[u8]) -> Reply {
    let Some(epoch) = parse_i64(arg).and_then(|v| u64::try_from(v).ok()) else {
        return Err(Resp::error("ERR Invalid config epoch specified"));
    };
    {
        let mut st = engine.cluster().state_write();
        if st.nodes.len() > 1 {
            return Err(Resp::error(
                "ERR The user can assign a config epoch only when the node does not know any other node.",
            ));
        }
        if st.me().config_epoch != 0 {
            return Err(Resp::error("ERR Node config epoch is already non-zero"));
        }
        st.me_mut().config_epoch = epoch;
        if epoch > st.current_epoch {
            st.current_epoch = epoch;
        }
    }
    let _ = engine.cluster().save_config();
    Ok(Resp::ok())
}

fn cmd_count_failure_reports(engine: &Engine, arg: &[u8]) -> Reply {
    let id = String::from_utf8_lossy(arg);
    let window = engine.cluster().node_timeout_ms().saturating_mul(2);
    let now = now_ms();
    let st = engine.cluster().state_read();
    let Some(node) = st.nodes.get(id.as_ref()) else {
        return Err(Resp::error(format!("ERR Unknown node {id}")));
    };
    let count = node
        .fail_reports
        .values()
        .filter(|&&ts| now.saturating_sub(ts) <= window)
        .count();
    Ok(Resp::Integer(count as i64))
}

fn cmd_countkeysinslot(store: &Store, arg: &[u8], now: u64) -> Reply {
    let slot = parse_slot(arg)?;
    let count = store.count_keys_in_slot(slot, now);
    Ok(Resp::Integer(count as i64))
}

fn cmd_getkeysinslot(store: &Store, slot_arg: &[u8], count_arg: &[u8], now: u64) -> Reply {
    let slot = parse_slot(slot_arg)?;
    let Some(count) = parse_i64(count_arg) else {
        return Err(Resp::error(NOT_INTEGER));
    };
    if count < 0 {
        return Err(Resp::error("ERR Invalid count"));
    }
    let keys = store.get_keys_in_slot(slot, count as usize, now);
    Ok(Resp::Array(keys.into_iter().map(Resp::Bulk).collect()))
}

fn cmd_info(engine: &Engine) -> Reply {
    let req_full = engine.cluster().require_full_coverage();
    let st = engine.cluster().state_read();
    let (assigned, ok, pfail, fail, state_ok) = st.slot_health(req_full);
    let state_str = if state_ok { "ok" } else { "fail" };
    let known_nodes = st.nodes.values().filter(|n| !n.handshake).count();
    let cluster_size = st.cluster_size();
    let my_epoch = st.me().config_epoch;
    let s = &st.stats;
    let mut out = String::with_capacity(512);
    let _ = write!(
        out,
        "cluster_state:{state_str}\r\n\
         cluster_slots_assigned:{assigned}\r\n\
         cluster_slots_ok:{ok}\r\n\
         cluster_slots_pfail:{pfail}\r\n\
         cluster_slots_fail:{fail}\r\n\
         cluster_known_nodes:{known_nodes}\r\n\
         cluster_size:{cluster_size}\r\n\
         cluster_current_epoch:{}\r\n\
         cluster_my_epoch:{my_epoch}\r\n\
         cluster_stats_messages_ping_sent:{}\r\n\
         cluster_stats_messages_pong_sent:{}\r\n\
         cluster_stats_messages_meet_sent:{}\r\n\
         cluster_stats_messages_fail_sent:{}\r\n\
         cluster_stats_messages_update_sent:{}\r\n\
         cluster_stats_messages_sent:{}\r\n\
         cluster_stats_messages_ping_received:{}\r\n\
         cluster_stats_messages_pong_received:{}\r\n\
         cluster_stats_messages_meet_received:{}\r\n\
         cluster_stats_messages_fail_received:{}\r\n\
         cluster_stats_messages_update_received:{}\r\n\
         cluster_stats_messages_received:{}\r\n\
         total_cluster_links_buffer_limit_exceeded:0\r\n",
        st.current_epoch,
        s.ping_sent,
        s.pong_sent,
        s.meet_sent,
        s.fail_sent,
        s.update_sent,
        s.total_sent(),
        s.ping_received,
        s.pong_received,
        s.meet_received,
        s.fail_received,
        s.update_received,
        s.total_received(),
    );
    Ok(Resp::Bulk(Bytes::from(out)))
}

fn cmd_nodes(engine: &Engine) -> Reply {
    let st = engine.cluster().state_read();
    let mut out = String::new();
    for node in st.nodes.values() {
        let is_myself = node.id == st.my_id;
        out.push_str(&node.format_nodes_line(is_myself, &st.migrating, &st.importing));
        out.push('\n');
    }
    Ok(Resp::Bulk(Bytes::from(out)))
}

fn cmd_replicas(engine: &Engine, arg: &[u8]) -> Reply {
    let id = String::from_utf8_lossy(arg);
    let st = engine.cluster().state_read();
    let Some(target) = st.nodes.get(id.as_ref()) else {
        return Err(Resp::error(format!("ERR Unknown node {id}")));
    };
    if !target.is_master() {
        return Err(Resp::error("ERR The specified node is not a master"));
    }
    let lines: Vec<Resp> = st
        .nodes
        .values()
        .filter(|n| n.master_id() == Some(id.as_ref()))
        .map(|n| {
            let is_myself = n.id == st.my_id;
            Resp::bulk(n.format_nodes_line(is_myself, &st.migrating, &st.importing))
        })
        .collect();
    Ok(Resp::Array(lines))
}

fn cmd_slots(engine: &Engine) -> Reply {
    let st = engine.cluster().state_read();
    let mut entries: Vec<(u16, u16, &ClusterNode, Vec<&ClusterNode>)> = Vec::new();
    for node in st.nodes.values() {
        if !node.is_master() || node.handshake || node.slots.is_empty() {
            continue;
        }
        let replicas: Vec<&ClusterNode> = st
            .nodes
            .values()
            .filter(|r| r.master_id() == Some(node.id.as_str()) && !r.handshake)
            .collect();
        for (start, end) in node.slots.ranges() {
            entries.push((start, end, node, replicas.clone()));
        }
    }
    entries.sort_by_key(|&(start, _, _, _)| start);
    let out = entries
        .into_iter()
        .map(|(start, end, master, replicas)| {
            let mut row = Vec::with_capacity(3 + replicas.len());
            row.push(Resp::Integer(i64::from(start)));
            row.push(Resp::Integer(i64::from(end)));
            row.push(Resp::Array(vec![
                Resp::bulk(master.ip.clone()),
                Resp::Integer(i64::from(master.port)),
                Resp::bulk(master.id.clone()),
                Resp::Array(Vec::new()),
            ]));
            for rep in replicas {
                row.push(Resp::Array(vec![
                    Resp::bulk(rep.ip.clone()),
                    Resp::Integer(i64::from(rep.port)),
                    Resp::bulk(rep.id.clone()),
                    Resp::Array(Vec::new()),
                ]));
            }
            Resp::Array(row)
        })
        .collect();
    Ok(Resp::Array(out))
}

fn cmd_shards(engine: &Engine) -> Reply {
    let my_offset = engine.replication().master_offset();
    let st = engine.cluster().state_read();
    let mut shards = Vec::new();
    for master in st.nodes.values() {
        if !master.is_master() || master.handshake {
            continue;
        }
        let mut slot_list = Vec::new();
        for (start, end) in master.slots.ranges() {
            slot_list.push(Resp::Integer(i64::from(start)));
            slot_list.push(Resp::Integer(i64::from(end)));
        }
        let mut shard_nodes = Vec::new();
        shard_nodes.push(shard_node_map(master, master.id == st.my_id, my_offset));
        for rep in st.nodes.values() {
            if rep.master_id() == Some(master.id.as_str()) && !rep.handshake {
                shard_nodes.push(shard_node_map(rep, rep.id == st.my_id, my_offset));
            }
        }
        shards.push(Resp::Map(vec![
            Resp::bulk("slots"),
            Resp::Array(slot_list),
            Resp::bulk("nodes"),
            Resp::Array(shard_nodes),
        ]));
    }
    Ok(Resp::Array(shards))
}

fn shard_node_map(node: &ClusterNode, is_myself: bool, my_offset: u64) -> Resp {
    let role = if node.is_master() { "master" } else { "replica" };
    let health = if node.fail {
        "failed"
    } else if node.link_state == LinkState::Connected || is_myself {
        "online"
    } else {
        "loading"
    };
    let offset = if is_myself { my_offset } else { node.repl_offset };
    Resp::Map(vec![
        Resp::bulk("id"),
        Resp::bulk(node.id.clone()),
        Resp::bulk("port"),
        Resp::Integer(i64::from(node.port)),
        Resp::bulk("ip"),
        Resp::bulk(node.ip.clone()),
        Resp::bulk("endpoint"),
        Resp::bulk(node.ip.clone()),
        Resp::bulk("role"),
        Resp::bulk(role),
        Resp::bulk("replication-offset"),
        Resp::Integer(offset as i64),
        Resp::bulk("health"),
        Resp::bulk(health),
    ])
}

fn cmd_links(engine: &Engine) -> Reply {
    let st = engine.cluster().state_read();
    let out: Vec<Resp> = st
        .links
        .values()
        .map(|link| {
            Resp::Map(vec![
                Resp::bulk("direction"),
                Resp::bulk(link.direction),
                Resp::bulk("node"),
                Resp::bulk(link.node_id.clone()),
                Resp::bulk("create-time"),
                Resp::Integer(link.create_time_ms as i64),
                Resp::bulk("events"),
                Resp::bulk(link.events),
                Resp::bulk("send-buffer-allocated"),
                Resp::Integer(link.send_buffer_allocated as i64),
                Resp::bulk("send-buffer-used"),
                Resp::Integer(link.send_buffer_used as i64),
            ])
        })
        .collect();
    Ok(Resp::Array(out))
}

fn cmd_meet(engine: &Engine, args: &[Bytes]) -> Reply {
    if args.len() > 3 {
        return Err(wrong_arity("cluster|meet"));
    }
    let ip = String::from_utf8_lossy(&args[0]).into_owned();
    if ip.is_empty() {
        return Err(Resp::error("ERR Invalid IP address in MEET"));
    }
    let Some(port) = parse_i64(&args[1]).and_then(|v| u16::try_from(v).ok()) else {
        return Err(Resp::error("ERR Invalid TCP base or bus port specified"));
    };
    if port == 0 {
        return Err(Resp::error("ERR Invalid TCP base or bus port specified"));
    }
    let bus_port = if let Some(bp_arg) = args.get(2) {
        let Some(bp) = parse_i64(bp_arg).and_then(|v| u16::try_from(v).ok()) else {
            return Err(Resp::error("ERR Invalid TCP base or bus port specified"));
        };
        if bp == 0 {
            return Err(Resp::error("ERR Invalid TCP base or bus port specified"));
        }
        bp
    } else {
        match port.checked_add(CLUSTER_BUS_PORT_OFFSET) {
            Some(bp) => bp,
            None => {
                return Err(Resp::error("ERR Invalid TCP base or bus port specified"));
            }
        }
    };

    // Add a temporary handshake entry if not already known.
    {
        let mut st = engine.cluster().state_write();
        let exists = st
            .nodes
            .values()
            .any(|n| n.ip == ip && n.port == port && n.bus_port == bus_port);
        if !exists {
            let hid = random_node_id();
            st.nodes.insert(
                hid.clone(),
                ClusterNode {
                    id: hid.clone(),
                    shard_id: hid,
                    ip: ip.clone(),
                    port,
                    bus_port,
                    role: NodeRole::Master,
                    config_epoch: 0,
                    slots: Default::default(),
                    link_state: LinkState::Disconnected,
                    pfail: false,
                    fail: false,
                    handshake: true,
                    noaddr: false,
                    fail_reports: HashMap::new(),
                    ping_sent: 0,
                    pong_received: 0,
                    last_pong: Instant::now(),
                    repl_offset: 0,
                },
            );
        }
    }
    engine.cluster().notify_meet(ip, port, bus_port);
    Ok(Resp::ok())
}

fn cmd_forget(engine: &Engine, arg: &[u8]) -> Reply {
    let id = String::from_utf8_lossy(arg).into_owned();
    {
        let mut st = engine.cluster().state_write();
        if id == st.my_id {
            return Err(Resp::error(
                "ERR I tried hard but I can't forget myself...",
            ));
        }
        if st.me().master_id() == Some(id.as_str()) {
            return Err(Resp::error("ERR Can't forget my master!"));
        }
        if !st.nodes.contains_key(&id) {
            return Err(Resp::error(format!("ERR Unknown node {id}")));
        }
        for s in 0..NUM_SLOTS as u16 {
            if st.slot_owners[usize::from(s)].as_deref() == Some(id.as_str()) {
                st.clear_slot_owner(s);
            }
        }
        st.nodes.remove(&id);
        st.links.retain(|(nid, _), _| nid != &id);
        engine.cluster().sync_active_links(st.links.len());
        st.blacklist
            .insert(id, Instant::now() + FORGET_BLACKLIST_TTL);
    }
    let _ = engine.cluster().save_config();
    Ok(Resp::ok())
}

fn cmd_replicate(engine: &Engine, arg: &[u8]) -> Reply {
    let target_id = String::from_utf8_lossy(arg).into_owned();
    let (target_ip, target_port) = {
        let mut st = engine.cluster().state_write();
        if target_id == st.my_id {
            return Err(Resp::error("ERR Can't replicate myself"));
        }
        if !st.me().slots.is_empty() {
            return Err(Resp::error(
                "ERR To set a master the node must be empty and without assigned slots.",
            ));
        }
        let Some(target) = st.nodes.get(&target_id) else {
            return Err(Resp::error(format!("ERR Unknown node {target_id}")));
        };
        if !target.is_master() {
            return Err(Resp::error(
                "ERR I can only replicate a master, not a replica.",
            ));
        }
        let target_ip = target.ip.clone();
        let target_port = target.port;
        let target_shard = target.shard_id.clone();

        st.my_shard_id = target_shard.clone();
        let me = st.me_mut();
        me.role = NodeRole::Replica(target_id);
        me.shard_id = target_shard;
        (target_ip, target_port)
    };
    engine.replication().set_replicaof(target_ip, target_port);
    let _ = engine.cluster().save_config();
    engine.cluster().broadcast_update();
    Ok(Resp::ok())
}

fn cmd_failover(engine: &Engine, args: &[Bytes]) -> Reply {
    let (mut force, mut takeover) = (false, false);
    match args {
        [] => {}
        [opt] => {
            let up = c_str(opt).to_ascii_uppercase();
            match up.as_slice() {
                b"FORCE" => force = true,
                b"TAKEOVER" => takeover = true,
                _ => return Err(Resp::error(SYNTAX)),
            }
        }
        _ => return Err(Resp::error(SYNTAX)),
    }

    {
        let mut st = engine.cluster().state_write();
        let Some(master_id) = st.me().master_id().map(str::to_string) else {
            return Err(Resp::error(
                "ERR You should send CLUSTER FAILOVER to a replica",
            ));
        };
        if !force && !takeover {
            let master_down = st
                .nodes
                .get(&master_id)
                .is_none_or(|m| m.fail || m.link_state == LinkState::Disconnected);
            if master_down {
                return Err(Resp::error(
                    "ERR Master is down or failed, please use CLUSTER FAILOVER FORCE",
                ));
            }
        }

        // Bump epoch and claim all slots from old master.
        st.current_epoch += 1;
        let new_epoch = st.current_epoch;
        let my_id = st.my_id.clone();

        let master_slots = st
            .nodes
            .get(&master_id)
            .map(|m| m.slots)
            .unwrap_or_default();

        // Demote old master in our local view.
        if let Some(old_master) = st.nodes.get_mut(&master_id) {
            old_master.slots.clear_all();
            old_master.role = NodeRole::Replica(my_id.clone());
        }
        {
            let me = st.me_mut();
            me.role = NodeRole::Master;
            me.config_epoch = new_epoch;
        }
        for (start, end) in master_slots.ranges() {
            for s in start..=end {
                st.set_slot_owner(s, &my_id);
            }
        }
    }

    // Promote replication layer to primary.
    if engine.replication().is_replica() {
        engine.replication().promote_to_master();
    }
    let _ = engine.cluster().save_config();
    engine.cluster().broadcast_update();
    Ok(Resp::ok())
}

fn cmd_setslot(engine: &Engine, store: &Store, args: &[Bytes], now: u64) -> Reply {
    let slot = parse_slot(&args[0])?;
    let action = c_str(&args[1]).to_ascii_uppercase();
    match action.as_slice() {
        b"STABLE" => {
            if args.len() != 2 {
                return Err(Resp::error(
                    "ERR Invalid CLUSTER SETSLOT action or number of arguments. Try CLUSTER HELP",
                ));
            }
            let mut st = engine.cluster().state_write();
            st.migrating.remove(&slot);
            st.importing.remove(&slot);
            drop(st);
            let _ = engine.cluster().save_config();
            Ok(Resp::ok())
        }
        b"IMPORTING" => {
            if args.len() != 3 {
                return Err(Resp::error(
                    "ERR Invalid CLUSTER SETSLOT action or number of arguments. Try CLUSTER HELP",
                ));
            }
            let source_id = String::from_utf8_lossy(&args[2]).into_owned();
            let mut st = engine.cluster().state_write();
            if !st.nodes.contains_key(&source_id) {
                return Err(Resp::error(format!("ERR I don't know about node {source_id}")));
            }
            if st.slot_owners[usize::from(slot)].as_deref() == Some(st.my_id.as_str()) {
                return Err(Resp::error(format!(
                    "ERR I'm already the owner of hash slot {slot}"
                )));
            }
            st.importing.insert(slot, source_id);
            drop(st);
            let _ = engine.cluster().save_config();
            Ok(Resp::ok())
        }
        b"MIGRATING" => {
            if args.len() != 3 {
                return Err(Resp::error(
                    "ERR Invalid CLUSTER SETSLOT action or number of arguments. Try CLUSTER HELP",
                ));
            }
            let target_id = String::from_utf8_lossy(&args[2]).into_owned();
            let mut st = engine.cluster().state_write();
            if !st.nodes.contains_key(&target_id) {
                return Err(Resp::error(format!("ERR I don't know about node {target_id}")));
            }
            if st.slot_owners[usize::from(slot)].as_deref() != Some(st.my_id.as_str()) {
                return Err(Resp::error(format!(
                    "ERR I'm not the owner of hash slot {slot}"
                )));
            }
            st.migrating.insert(slot, target_id);
            drop(st);
            let _ = engine.cluster().save_config();
            Ok(Resp::ok())
        }
        b"NODE" => {
            if args.len() != 3 {
                return Err(Resp::error(
                    "ERR Invalid CLUSTER SETSLOT action or number of arguments. Try CLUSTER HELP",
                ));
            }
            let target_id = String::from_utf8_lossy(&args[2]).into_owned();
            let need_empty_check = {
                let st = engine.cluster().state_read();
                if !st.nodes.contains_key(&target_id) {
                    return Err(Resp::error(format!("ERR Unknown node {target_id}")));
                }
                st.slot_owners[usize::from(slot)].as_deref() == Some(st.my_id.as_str())
                    && target_id != st.my_id
            };
            if need_empty_check && store.count_keys_in_slot(slot, now) > 0 {
                return Err(Resp::error(format!(
                    "ERR Can't assign hashslot {slot} to a different node while I still hold keys for this hash slot."
                )));
            }
            {
                let mut st = engine.cluster().state_write();
                st.migrating.remove(&slot);
                st.importing.remove(&slot);
                if target_id == st.my_id {
                    st.current_epoch += 1;
                    let new_epoch = st.current_epoch;
                    st.me_mut().config_epoch = new_epoch;
                }
                st.set_slot_owner(slot, &target_id);
            }
            let _ = engine.cluster().save_config();
            engine.cluster().broadcast_update();
            Ok(Resp::ok())
        }
        _ => Err(Resp::error(
            "ERR Invalid CLUSTER SETSLOT action or number of arguments. Try CLUSTER HELP",
        )),
    }
}

fn cmd_reset(engine: &Engine, store: &Store, args: &[Bytes]) -> Reply {
    let hard = match args {
        [] => false,
        [opt] => {
            let up = c_str(opt).to_ascii_uppercase();
            match up.as_slice() {
                b"SOFT" => false,
                b"HARD" => true,
                _ => return Err(Resp::error(SYNTAX)),
            }
        }
        _ => return Err(Resp::error(SYNTAX)),
    };
    store.clear_all();
    if engine.replication().is_replica() {
        engine.replication().promote_to_master();
    }
    {
        let mut st = engine.cluster().state_write();
        let old_me = st.me().clone();
        let (new_id, new_shard_id, new_epoch) = if hard {
            (random_node_id(), random_node_id(), 0)
        } else {
            (old_me.id.clone(), old_me.shard_id.clone(), old_me.config_epoch)
        };
        st.my_id = new_id.clone();
        st.my_shard_id = new_shard_id.clone();
        if hard {
            st.current_epoch = 0;
            st.last_vote_epoch = 0;
        }
        st.nodes.clear();
        st.nodes.insert(
            new_id.clone(),
            ClusterNode {
                id: new_id,
                shard_id: new_shard_id,
                ip: old_me.ip,
                port: old_me.port,
                bus_port: old_me.bus_port,
                role: NodeRole::Master,
                config_epoch: new_epoch,
                slots: Default::default(),
                link_state: LinkState::Connected,
                pfail: false,
                fail: false,
                handshake: false,
                noaddr: false,
                fail_reports: HashMap::new(),
                ping_sent: 0,
                pong_received: now_ms(),
                last_pong: Instant::now(),
                repl_offset: 0,
            },
        );
        for owner in st.slot_owners.iter_mut() {
            *owner = None;
        }
        st.migrating.clear();
        st.importing.clear();
        st.blacklist.clear();
        st.links.clear();
        engine.cluster().sync_active_links(0);
        st.migrations.clear();
    }
    let _ = engine.cluster().save_config();
    Ok(Resp::ok())
}

fn cmd_slot_stats(engine: &Engine, store: &Store, args: &[Bytes], now: u64) -> Reply {
    let mode = c_str(&args[0]).to_ascii_uppercase();
    let my_slots = engine.cluster().state_read().me().slots;
    let counts = store.slot_key_counts(now);

    let mut rows: Vec<(u16, usize)> = Vec::new();
    match mode.as_slice() {
        b"SLOTSRANGE" => {
            if args.len() != 3 {
                return Err(Resp::error(SYNTAX));
            }
            let start = parse_slot(&args[1])?;
            let end = parse_slot(&args[2])?;
            if start > end {
                return Err(Resp::error(format!(
                    "ERR start slot number {start} is greater than end slot number {end}"
                )));
            }
            for s in start..=end {
                if my_slots.contains(s) {
                    rows.push((s, counts.get(&s).copied().unwrap_or(0)));
                }
            }
        }
        b"ORDERBY" => {
            let metric = c_str(&args[1]).to_ascii_uppercase();
            if !matches!(
                metric.as_slice(),
                b"KEY-COUNT"
                    | b"CPU-USEC"
                    | b"MEMORY-BYTES"
                    | b"NETWORK-BYTES-IN"
                    | b"NETWORK-BYTES-OUT"
            ) {
                return Err(Resp::error(SYNTAX));
            }
            let mut limit: Option<usize> = None;
            let mut desc = true;
            let mut i = 2;
            while i < args.len() {
                let tok = c_str(&args[i]).to_ascii_uppercase();
                match tok.as_slice() {
                    b"LIMIT" => {
                        i += 1;
                        let Some(v) = args.get(i).and_then(|a| parse_i64(a)) else {
                            return Err(Resp::error(SYNTAX));
                        };
                        if v < 0 {
                            return Err(Resp::error(SYNTAX));
                        }
                        limit = Some(v as usize);
                    }
                    b"ASC" => desc = false,
                    b"DESC" => desc = true,
                    _ => return Err(Resp::error(SYNTAX)),
                }
                i += 1;
            }
            for (start, end) in my_slots.ranges() {
                for s in start..=end {
                    rows.push((s, counts.get(&s).copied().unwrap_or(0)));
                }
            }
            let use_keys = metric.as_slice() == b"KEY-COUNT";
            rows.sort_by(|&(s1, c1), &(s2, c2)| {
                let m1 = if use_keys { c1 } else { 0 };
                let m2 = if use_keys { c2 } else { 0 };
                let ord = if desc { m2.cmp(&m1) } else { m1.cmp(&m2) };
                ord.then_with(|| s1.cmp(&s2))
            });
            if let Some(lim) = limit {
                rows.truncate(lim);
            }
        }
        _ => return Err(Resp::error(SYNTAX)),
    }

    let out: Vec<Resp> = rows
        .into_iter()
        .map(|(slot, key_count)| {
            Resp::Array(vec![
                Resp::Integer(i64::from(slot)),
                Resp::Map(vec![
                    Resp::bulk("key-count"),
                    Resp::Integer(key_count as i64),
                    Resp::bulk("cpu-usec"),
                    Resp::Integer(0),
                    Resp::bulk("memory-bytes"),
                    Resp::Integer(0),
                    Resp::bulk("network-bytes-in"),
                    Resp::Integer(0),
                    Resp::bulk("network-bytes-out"),
                    Resp::Integer(0),
                ]),
            ])
        })
        .collect();
    Ok(Resp::Array(out))
}

fn cmd_migration(engine: &Engine, args: &[Bytes]) -> Reply {
    let action = c_str(&args[0]).to_ascii_uppercase();
    match action.as_slice() {
        b"STATUS" => {
            let filter_id = match &args[1..] {
                [tok] if c_str(tok).eq_ignore_ascii_case(b"ALL") => None,
                [tok, id] if c_str(tok).eq_ignore_ascii_case(b"ID") => {
                    Some(String::from_utf8_lossy(id).into_owned())
                }
                _ => return Err(Resp::error(SYNTAX)),
            };
            let st = engine.cluster().state_read();
            let list: Vec<Resp> = st
                .migrations
                .values()
                .filter(|t| filter_id.as_ref().is_none_or(|id| id == &t.id))
                .map(|t| {
                    let mut ranges = Vec::with_capacity(t.slot_ranges.len() * 2);
                    for &(s, e) in &t.slot_ranges {
                        ranges.push(Resp::Integer(i64::from(s)));
                        ranges.push(Resp::Integer(i64::from(e)));
                    }
                    Resp::Map(vec![
                        Resp::bulk("id"),
                        Resp::bulk(t.id.clone()),
                        Resp::bulk("slots"),
                        Resp::Array(ranges),
                        Resp::bulk("state"),
                        Resp::bulk(t.state.clone()),
                    ])
                })
                .collect();
            Ok(Resp::Array(list))
        }
        b"CANCEL" => {
            let mut st = engine.cluster().state_write();
            match &args[1..] {
                [tok] if c_str(tok).eq_ignore_ascii_case(b"ALL") => {
                    let tasks: Vec<MigrationTask> =
                        std::mem::take(&mut st.migrations).into_values().collect();
                    for task in tasks {
                        for (s, e) in task.slot_ranges {
                            for slot in s..=e {
                                st.importing.remove(&slot);
                            }
                        }
                    }
                    Ok(Resp::ok())
                }
                [tok, id] if c_str(tok).eq_ignore_ascii_case(b"ID") => {
                    let id_str = String::from_utf8_lossy(id);
                    let Some(task) = st.migrations.remove(id_str.as_ref()) else {
                        return Err(Resp::error(format!("ERR Unknown migration task {id_str}")));
                    };
                    for (s, e) in task.slot_ranges {
                        for slot in s..=e {
                            st.importing.remove(&slot);
                        }
                    }
                    Ok(Resp::ok())
                }
                _ => Err(Resp::error(SYNTAX)),
            }
        }
        b"IMPORT" => {
            let ranges = parse_slot_ranges(&args[1..], "cluster|migration")?;
            let task_id = random_node_id();
            {
                let mut st = engine.cluster().state_write();
                let my_id = st.my_id.clone();
                for &(s, e) in &ranges {
                    for slot in s..=e {
                        if st.slot_owners[usize::from(slot)].as_deref() == Some(my_id.as_str()) {
                            return Err(Resp::error(format!(
                                "ERR I'm already the owner of hash slot {slot}"
                            )));
                        }
                    }
                }
                for &(s, e) in &ranges {
                    for slot in s..=e {
                        if let Some(owner) = st.slot_owners[usize::from(slot)].clone() {
                            st.importing.insert(slot, owner);
                        }
                    }
                }
                st.migrations.insert(
                    task_id.clone(),
                    MigrationTask {
                        id: task_id.clone(),
                        slot_ranges: ranges,
                        state: "importing".to_string(),
                        created_ms: now_ms(),
                    },
                );
            }
            Ok(Resp::bulk(task_id))
        }
        _ => Err(Resp::error(SYNTAX)),
    }
}

fn cmd_syncslots(args: &[Bytes]) -> Reply {
    let sub = c_str(&args[0]).to_ascii_uppercase();
    match sub.as_slice() {
        b"SYNC" | b"RDBCHANNEL" | b"SNAPSHOT-EOF" | b"STREAM-EOF" | b"ACK" | b"CONF" | b"FAIL" => {
            Ok(Resp::ok())
        }
        _ => Err(Resp::error(SYNTAX)),
    }
}

// ---------------------------------------------------------------------------
// TRIMSLOTS
// ---------------------------------------------------------------------------

/// `TRIMSLOTS RANGES <num_ranges> <start> <end> [<start> <end> ...]`
///
/// Requires cluster mode enabled (matching Redis 8.12.2, `arity -5`).
pub(crate) fn trimslots(engine: &Engine, store: &Store, args: &[Bytes], now: u64) -> Reply {
    if args.len() < 4 {
        return Err(wrong_arity("trimslots"));
    }
    if !engine.cluster().is_enabled() {
        return Err(Resp::error(CLUSTER_DISABLED_ERR));
    }
    if !c_str(&args[0]).eq_ignore_ascii_case(b"RANGES") {
        return Err(Resp::error(SYNTAX));
    }
    let Some(num_ranges) = parse_i64(&args[1]) else {
        return Err(Resp::error(NOT_INTEGER));
    };
    if num_ranges <= 0 {
        return Err(Resp::error(SYNTAX));
    }
    let expected_args = usize::try_from(num_ranges)
        .ok()
        .and_then(|n| n.checked_mul(2))
        .and_then(|n| n.checked_add(2));
    if expected_args != Some(args.len()) {
        return Err(Resp::error(SYNTAX));
    }
    let mut ranges = Vec::with_capacity(num_ranges as usize);
    for pair in args[2..].chunks_exact(2) {
        let start = parse_slot(&pair[0])?;
        let end = parse_slot(&pair[1])?;
        if start > end {
            return Err(Resp::error(format!(
                "ERR start slot number {start} is greater than end slot number {end}"
            )));
        }
        ranges.push((start, end));
    }
    let deleted = store.trim_slots(&ranges, now);
    if !deleted.is_empty() && crate::journal::recording() {
        let mut del_cmd = Vec::with_capacity(1 + deleted.len());
        del_cmd.push(Bytes::from_static(b"DEL"));
        del_cmd.extend(deleted);
        crate::journal::set_effect(vec![del_cmd]);
    }
    Ok(Resp::ok())
}

// ---------------------------------------------------------------------------
// MIGRATE (Shared Plan + Sync and Async Executors)
// ---------------------------------------------------------------------------

pub(crate) struct MigratePlan {
    pub host: String,
    pub port: String,
    pub dest_db: i64,
    pub timeout_ms: u64,
    pub copy: bool,
    pub replace: bool,
    pub auth: Option<(Option<Bytes>, Bytes)>,
    pub keys: Vec<Bytes>,
}

pub(crate) fn parse_migrate(args: &[Bytes]) -> Result<MigratePlan, Resp> {
    if args.len() < 5 {
        return Err(wrong_arity("migrate"));
    }
    let host = String::from_utf8_lossy(&args[0]).into_owned();
    let port = String::from_utf8_lossy(&args[1]).into_owned();
    let key_arg = &args[2];
    let Some(dest_db) = parse_i64(&args[3]) else {
        return Err(Resp::error(NOT_INTEGER));
    };
    let Some(timeout_raw) = parse_i64(&args[4]) else {
        return Err(Resp::error(NOT_INTEGER));
    };
    let timeout_ms = if timeout_raw <= 0 {
        1000
    } else {
        timeout_raw as u64
    };

    let mut copy = false;
    let mut replace = false;
    let mut auth: Option<(Option<Bytes>, Bytes)> = None;
    let mut keys: Vec<Bytes> = Vec::new();
    let mut saw_keys_opt = false;

    let mut i = 5;
    while i < args.len() {
        let opt = c_str(&args[i]).to_ascii_uppercase();
        match opt.as_slice() {
            b"COPY" => {
                copy = true;
                i += 1;
            }
            b"REPLACE" => {
                replace = true;
                i += 1;
            }
            b"AUTH" => {
                let Some(pass) = args.get(i + 1) else {
                    return Err(Resp::error(SYNTAX));
                };
                auth = Some((None, pass.clone()));
                i += 2;
            }
            b"AUTH2" => {
                let (Some(user), Some(pass)) = (args.get(i + 1), args.get(i + 2)) else {
                    return Err(Resp::error(SYNTAX));
                };
                auth = Some((Some(user.clone()), pass.clone()));
                i += 3;
            }
            b"KEYS" => {
                if !key_arg.is_empty() {
                    return Err(Resp::error(
                        "ERR When using MIGRATE KEYS option, the key argument must be set to the empty string",
                    ));
                }
                saw_keys_opt = true;
                keys.extend(args[i + 1..].iter().cloned());
                break;
            }
            _ => return Err(Resp::error(SYNTAX)),
        }
    }

    if !saw_keys_opt {
        keys.push(key_arg.clone());
    }

    Ok(MigratePlan {
        host,
        port,
        dest_db,
        timeout_ms,
        copy,
        replace,
        auth,
        keys,
    })
}

/// Dump all existing keys in `plan.keys` from `store` at `now`.
fn dump_migrate_keys(store: &Store, keys: &[Bytes], now: u64) -> Vec<(Bytes, u64, Vec<u8>)> {
    let mut dumped = Vec::new();
    let mut seen = BTreeMap::new();
    for key in keys {
        if seen.contains_key(key.as_ref()) {
            continue;
        }
        seen.insert(key.as_ref(), ());
        if let Some((pttl, payload)) = dump::dump_with_pttl(store, key, now) {
            dumped.push((key.clone(), pttl, payload));
        }
    }
    dumped
}

/// Build the `AUTH` + `SELECT` prefix commands sent and verified BEFORE any
/// `RESTORE-ASKING` is sent, so a failed `AUTH` or `SELECT` never restores
/// into the wrong DB or deletes local keys.
fn build_migrate_prefix_wire(plan: &MigratePlan) -> (Vec<u8>, usize) {
    let mut wire = Vec::new();
    let mut count = 0usize;
    if let Some((user_opt, pass)) = &plan.auth {
        match user_opt {
            Some(user) => {
                encode_resp_command(&mut wire, &[&b"AUTH"[..], user.as_ref(), pass.as_ref()])
            }
            None => encode_resp_command(&mut wire, &[&b"AUTH"[..], pass.as_ref()]),
        }
        count += 1;
    }
    if plan.dest_db != 0 {
        let db_str = plan.dest_db.to_string();
        encode_resp_command(&mut wire, &[&b"SELECT"[..], db_str.as_bytes()]);
        count += 1;
    }
    (wire, count)
}

/// Build the pipelined `RESTORE-ASKING` commands for `dumped`.
fn build_migrate_restore_wire(
    plan: &MigratePlan,
    dumped: &[(Bytes, u64, Vec<u8>)],
) -> Vec<u8> {
    let mut wire = Vec::new();
    for (key, pttl, payload) in dumped {
        let pttl_str = pttl.to_string();
        if plan.replace {
            encode_resp_command(
                &mut wire,
                &[
                    &b"RESTORE-ASKING"[..],
                    key.as_ref(),
                    pttl_str.as_bytes(),
                    payload.as_slice(),
                    &b"REPLACE"[..],
                ],
            );
        } else {
            encode_resp_command(
                &mut wire,
                &[
                    &b"RESTORE-ASKING"[..],
                    key.as_ref(),
                    pttl_str.as_bytes(),
                    payload.as_slice(),
                ],
            );
        }
    }
    wire
}

fn check_target_reply_line(line: &str) -> Result<(), Resp> {
    let trimmed = line.trim_end_matches(['\r', '\n']);
    if let Some(err_msg) = trimmed.strip_prefix('-') {
        return Err(Resp::error(format!(
            "ERR Target instance replied with error: {err_msg}"
        )));
    }
    if trimmed.starts_with('+') {
        return Ok(());
    }
    Err(Resp::error(
        "IOERR error or timeout reading from target instance",
    ))
}

/// Synchronous `MIGRATE` (used inside `Engine::execute` / `MULTI` `EXEC`).
pub(crate) fn migrate_sync(store: &Store, args: &[Bytes], now: u64) -> Reply {
    let plan = parse_migrate(args)?;
    if plan.keys.is_empty() {
        return Ok(Resp::simple("NOKEY"));
    }
    let dumped = dump_migrate_keys(store, &plan.keys, now);
    if dumped.is_empty() {
        return Ok(Resp::simple("NOKEY"));
    }

    let timeout = Duration::from_millis(plan.timeout_ms);
    let port: u16 = plan
        .port
        .parse()
        .map_err(|_| Resp::error("IOERR error or timeout connecting to the client"))?;
    let addr = format!("{}:{port}", plan.host);
    let sock_addr = addr
        .to_socket_addrs()
        .ok()
        .and_then(|mut it| it.next())
        .ok_or_else(|| Resp::error("IOERR error or timeout connecting to the client"))?;
    let stream = StdTcpStream::connect_timeout(&sock_addr, timeout)
        .map_err(|_| Resp::error("IOERR error or timeout connecting to the client"))?;
    let _ = stream.set_nodelay(true);
    let _ = stream.set_read_timeout(Some(timeout));
    let _ = stream.set_write_timeout(Some(timeout));

    let mut reader = BufReader::new(stream);
    let (prefix_wire, prefix_replies) = build_migrate_prefix_wire(&plan);
    if prefix_replies > 0 {
        reader
            .get_mut()
            .write_all(&prefix_wire)
            .and_then(|()| reader.get_mut().flush())
            .map_err(|_| Resp::error("IOERR error or timeout writing to target instance"))?;
        for _ in 0..prefix_replies {
            let mut line = String::new();
            let n = reader
                .read_line(&mut line)
                .map_err(|_| Resp::error("IOERR error or timeout reading from target instance"))?;
            if n == 0 {
                return Err(Resp::error(
                    "IOERR error or timeout reading from target instance",
                ));
            }
            check_target_reply_line(&line)?;
        }
    }

    let restore_wire = build_migrate_restore_wire(&plan, &dumped);
    reader
        .get_mut()
        .write_all(&restore_wire)
        .and_then(|()| reader.get_mut().flush())
        .map_err(|_| Resp::error("IOERR error or timeout writing to target instance"))?;

    let mut first_err: Option<Resp> = None;
    let mut migrated_keys = Vec::with_capacity(dumped.len());
    for (key, _, _) in &dumped {
        let mut line = String::new();
        let n = reader
            .read_line(&mut line)
            .map_err(|_| Resp::error("IOERR error or timeout reading from target instance"))?;
        if n == 0 {
            return Err(Resp::error(
                "IOERR error or timeout reading from target instance",
            ));
        }
        match check_target_reply_line(&line) {
            Ok(()) => migrated_keys.push(key.clone()),
            Err(e) => {
                if first_err.is_none() {
                    first_err = Some(e);
                }
            }
        }
    }

    if !plan.copy && !migrated_keys.is_empty() {
        let mut deleted = Vec::with_capacity(migrated_keys.len());
        for key in &migrated_keys {
            let mut shard = store.lock(key);
            if shard.delete(key, now) {
                deleted.push(key.clone());
            }
        }
        if !deleted.is_empty() && crate::journal::recording() {
            let mut del_cmd = Vec::with_capacity(1 + deleted.len());
            del_cmd.push(Bytes::from_static(b"DEL"));
            del_cmd.extend(deleted);
            crate::journal::set_effect(vec![del_cmd]);
        }
    }

    if let Some(err) = first_err {
        return Err(err);
    }
    Ok(Resp::ok())
}

/// Async `MIGRATE` for TCP connections in `server.rs`, avoiding blocking any
/// Tokio worker thread when talking to another Cachyon/Redis instance.
pub(crate) async fn migrate_async(
    engine: &Engine,
    db: u32,
    args: &[Bytes],
) -> (Resp, Option<Ticket>) {
    let plan = match parse_migrate(args) {
        Ok(p) => p,
        Err(err) => return (err, None),
    };
    if plan.keys.is_empty() {
        return (Resp::simple("NOKEY"), None);
    }
    let store = engine.database(db);
    let now = now_ms();
    let dumped = dump_migrate_keys(store, &plan.keys, now);
    if dumped.is_empty() {
        return (Resp::simple("NOKEY"), None);
    }

    let timeout = Duration::from_millis(plan.timeout_ms);
    let Ok(port) = plan.port.parse::<u16>() else {
        return (
            Resp::error("IOERR error or timeout connecting to the client"),
            None,
        );
    };
    let addr = format!("{}:{port}", plan.host);
    let stream = match tokio::time::timeout(timeout, TokioTcpStream::connect(&addr)).await {
        Ok(Ok(s)) => s,
        _ => return (Resp::error("IOERR error or timeout connecting to the client"), None),
    };
    let _ = stream.set_nodelay(true);

    let mut reader = TokioBufReader::new(stream);
    let (prefix_wire, prefix_replies) = build_migrate_prefix_wire(&plan);
    if prefix_replies > 0 {
        let write_res = tokio::time::timeout(timeout, async {
            reader.get_mut().write_all(&prefix_wire).await?;
            reader.get_mut().flush().await
        })
        .await;
        if !matches!(write_res, Ok(Ok(()))) {
            return (
                Resp::error("IOERR error or timeout writing to target instance"),
                None,
            );
        }
        for _ in 0..prefix_replies {
            let mut line = String::new();
            let read_res = tokio::time::timeout(timeout, reader.read_line(&mut line)).await;
            match read_res {
                Ok(Ok(n)) if n > 0 => {
                    if let Err(err) = check_target_reply_line(&line) {
                        return (err, None);
                    }
                }
                _ => {
                    return (
                        Resp::error("IOERR error or timeout reading from target instance"),
                        None,
                    )
                }
            }
        }
    }

    let restore_wire = build_migrate_restore_wire(&plan, &dumped);
    let write_res = tokio::time::timeout(timeout, async {
        reader.get_mut().write_all(&restore_wire).await?;
        reader.get_mut().flush().await
    })
    .await;
    if !matches!(write_res, Ok(Ok(()))) {
        return (
            Resp::error("IOERR error or timeout writing to target instance"),
            None,
        );
    }

    let mut first_err: Option<Resp> = None;
    let mut migrated_keys = Vec::with_capacity(dumped.len());
    for (key, _, _) in &dumped {
        let mut line = String::new();
        let read_res = tokio::time::timeout(timeout, reader.read_line(&mut line)).await;
        match read_res {
            Ok(Ok(n)) if n > 0 => match check_target_reply_line(&line) {
                Ok(()) => migrated_keys.push(key.clone()),
                Err(e) => {
                    if first_err.is_none() {
                        first_err = Some(e);
                    }
                }
            },
            _ => {
                return (
                    Resp::error("IOERR error or timeout reading from target instance"),
                    None,
                )
            }
        }
    }

    let mut ticket = None;
    if !plan.copy && !migrated_keys.is_empty() {
        let mut del_args = Vec::with_capacity(1 + migrated_keys.len());
        del_args.push(Bytes::from_static(b"DEL"));
        del_args.extend(migrated_keys);
        let (_, t) = engine.execute_deferred_in(db, &del_args);
        ticket = t;
    }

    if let Some(err) = first_err {
        return (err, ticket);
    }
    (Resp::ok(), ticket)
}
