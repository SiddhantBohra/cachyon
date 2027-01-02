//! Redis-compatible multi-node clustering, hash-slot routing, TCP cluster bus,
//! `nodes.conf` persistence, and live slot migration state.
//!
//! # Hot-path cost when disabled
//!
//! Every [`Engine`] owns one [`Cluster`] coordinator. When `cluster-enabled no`
//! (the default standalone mode), hot-path commands observe only a single
//! relaxed [`AtomicBool`] load (`Cluster::is_enabled()` == `false`), adding
//! zero heap allocations, zero locks, and zero background tasks.

use crate::commands::command;
use crate::engine::Engine;
use crate::resp::Resp;
use crate::store::now_ms;
use bytes::Bytes;
use parking_lot::{Mutex, RwLock};
use std::cell::Cell;
use std::collections::{BTreeMap, HashMap, HashSet};
use std::fmt::Write as _;
use std::io;
use std::net::SocketAddr;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, AtomicU16, AtomicU64, AtomicU8, AtomicUsize, Ordering};
use std::sync::{Arc, Weak};
use std::time::{Duration, Instant};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream};
use tokio::sync::{mpsc, watch};

thread_local! {
    /// Per-connection cluster flags `(readonly, asking)` propagated into Lua
    /// scripts (`EVAL`/`FCALL`) and transactions (`EXEC`) executing on this thread.
    static CLIENT_FLAGS: Cell<(bool, bool)> = const { Cell::new((false, false)) };
}

/// RAII scope setting the active connection's `(cluster_readonly, cluster_asking)`
/// flags for the duration of a script or transaction.
pub(crate) struct ClientFlagsScope((bool, bool));

impl ClientFlagsScope {
    pub(crate) fn enter(readonly: bool, asking: bool) -> Self {
        let prev = CLIENT_FLAGS.with(|c| c.replace((readonly, asking)));
        ClientFlagsScope(prev)
    }
}

impl Drop for ClientFlagsScope {
    fn drop(&mut self) {
        CLIENT_FLAGS.with(|c| c.set(self.0));
    }
}

/// Return the current thread's `(cluster_readonly, cluster_asking)` flags.
#[inline]
pub(crate) fn current_client_flags() -> (bool, bool) {
    CLIENT_FLAGS.with(Cell::get)
}

/// Total number of Redis Cluster hash slots (`0..16384`).
pub const NUM_SLOTS: usize = 16_384;
/// Default `cluster-node-timeout` in milliseconds (matches Redis).
pub const DEFAULT_NODE_TIMEOUT_MS: u64 = 15_000;
/// Default `cluster-config-file` path (matches Redis).
pub const DEFAULT_CONFIG_FILE: &str = "nodes.conf";
/// Offset added to client port when `--cluster-port` is not specified.
pub const CLUSTER_BUS_PORT_OFFSET: u16 = 10_000;
/// Exact Redis error reply when cluster commands are sent with `cluster-enabled no`.
pub const CLUSTER_DISABLED_ERR: &str = "ERR This instance has cluster support disabled";
/// Duration a forgotten node stays in the blacklist (matches Redis: 60s).
pub(crate) const FORGET_BLACKLIST_TTL: Duration = Duration::from_secs(60);

/// Peer endpoint `(ip, client_port, bus_port)`.
type PeerEndpoint = (String, u16, u16);

/// Magic header for Cachyon's TCP cluster bus binary frames.
const BUS_MAGIC: &[u8; 4] = b"CCHB";
const BUS_VERSION: u8 = 1;
const BUS_MAX_FRAME_LEN: usize = 4 * 1024 * 1024;
/// Maximum payload size for cluster bus `MSG_PUBLISH` / `MSG_SPUBLISH` frames
/// (large enough to carry any message up to `pubsub::MAILBOX_LIMIT` plus channel
/// and header while keeping gossip frames bounded by [`BUS_MAX_FRAME_LEN`]).
const BUS_MAX_PUBLISH_FRAME_LEN: usize = 64 * 1024 * 1024;

// Cluster bus message types.
const MSG_MEET: u8 = 1;
const MSG_PING: u8 = 2;
const MSG_PONG: u8 = 3;
const MSG_FAIL: u8 = 4;
const MSG_UPDATE: u8 = 5;
const MSG_PUBLISH: u8 = 6;
const MSG_SPUBLISH: u8 = 7;
const MSG_FAILOVER_AUTH_REQUEST: u8 = 8;
const MSG_FAILOVER_AUTH_ACK: u8 = 9;

// Node flag bits on the wire.
const WIRE_FLAG_MASTER: u16 = 1 << 0;
const WIRE_FLAG_REPLICA: u16 = 1 << 1;
const WIRE_FLAG_PFAIL: u16 = 1 << 2;
const WIRE_FLAG_FAIL: u16 = 1 << 3;

// ---------------------------------------------------------------------------
// CRC16-XMODEM & Hash Slot
// ---------------------------------------------------------------------------

/// Lookup table for CRC16-XMODEM (`poly = 0x1021`, `init = 0x0000`, no reflect).
const CRC16_TABLE: [u16; 256] = {
    let mut table = [0u16; 256];
    let mut i = 0usize;
    while i < 256 {
        let mut crc = (i as u16) << 8;
        let mut bit = 0;
        while bit < 8 {
            if crc & 0x8000 != 0 {
                crc = (crc << 1) ^ 0x1021;
            } else {
                crc <<= 1;
            }
            bit += 1;
        }
        table[i] = crc;
        i += 1;
    }
    table
};

/// Compute exact Redis CRC16-XMODEM checksum.
#[inline]
pub fn crc16(data: &[u8]) -> u16 {
    let mut crc = 0u16;
    for &b in data {
        crc = (crc << 8) ^ CRC16_TABLE[(((crc >> 8) ^ u16::from(b)) & 0xff) as usize];
    }
    crc
}

/// Compute the Redis Cluster hash slot (`0..16384`) for `key`, implementing the
/// `{hash_tag}` rule: if `key` contains `{` followed by a non-empty substring
/// before the first `}`, hash only that substring; otherwise hash the whole key.
#[inline]
pub fn key_hash_slot(key: &[u8]) -> u16 {
    let slice = match key.iter().position(|&b| b == b'{') {
        Some(s) => match key[s + 1..].iter().position(|&b| b == b'}') {
            Some(e) if e > 0 => &key[s + 1..s + 1 + e],
            _ => key,
        },
        None => key,
    };
    crc16(slice) & 0x3fff
}

/// Generate a random 40-character lowercase hex cluster node / shard ID.
pub fn random_node_id() -> String {
    (0..40)
        .map(|_| char::from(b"0123456789abcdef"[usize::from(rand::random::<u8>() % 16)]))
        .collect()
}

// ---------------------------------------------------------------------------
// Slot Bitmap (16,384 bits = 2048 bytes)
// ---------------------------------------------------------------------------

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct SlotBitmap {
    words: [u64; 256],
}

impl Default for SlotBitmap {
    fn default() -> Self {
        Self { words: [0u64; 256] }
    }
}

impl SlotBitmap {
    #[inline]
    pub fn set(&mut self, slot: u16) {
        let s = usize::from(slot);
        if s < NUM_SLOTS {
            self.words[s / 64] |= 1u64 << (s % 64);
        }
    }

    #[inline]
    pub fn clear(&mut self, slot: u16) {
        let s = usize::from(slot);
        if s < NUM_SLOTS {
            self.words[s / 64] &= !(1u64 << (s % 64));
        }
    }

    #[inline]
    pub fn contains(&self, slot: u16) -> bool {
        let s = usize::from(slot);
        s < NUM_SLOTS && (self.words[s / 64] & (1u64 << (s % 64))) != 0
    }

    pub fn count(&self) -> usize {
        self.words.iter().map(|w| w.count_ones() as usize).sum()
    }

    pub fn is_empty(&self) -> bool {
        self.words.iter().all(|&w| w == 0)
    }

    pub fn clear_all(&mut self) {
        self.words = [0u64; 256];
    }

    /// Return sorted contiguous inclusive `(start, end)` slot ranges.
    pub fn ranges(&self) -> Vec<(u16, u16)> {
        let mut out = Vec::new();
        let mut start: Option<u16> = None;
        for s in 0..NUM_SLOTS as u16 {
            if self.contains(s) {
                if start.is_none() {
                    start = Some(s);
                }
            } else if let Some(st) = start.take() {
                out.push((st, s - 1));
            }
        }
        if let Some(st) = start {
            out.push((st, (NUM_SLOTS - 1) as u16));
        }
        out
    }

    pub fn to_bytes(&self) -> [u8; 2048] {
        let mut out = [0u8; 2048];
        for (i, &w) in self.words.iter().enumerate() {
            out[i * 8..(i + 1) * 8].copy_from_slice(&w.to_le_bytes());
        }
        out
    }

    pub fn from_bytes(bytes: &[u8; 2048]) -> Self {
        let mut words = [0u64; 256];
        for (i, w) in words.iter_mut().enumerate() {
            let chunk: [u8; 8] = bytes[i * 8..(i + 1) * 8].try_into().unwrap();
            *w = u64::from_le_bytes(chunk);
        }
        Self { words }
    }
}

// ---------------------------------------------------------------------------
// Configuration & State Types
// ---------------------------------------------------------------------------

/// Cluster startup configuration passed from CLI / `server::Options`.
#[derive(Clone, Debug)]
pub struct ClusterConfig {
    pub enabled: bool,
    pub config_file: PathBuf,
    pub node_timeout_ms: u64,
    pub cluster_port: Option<u16>,
    pub announce_ip: Option<String>,
    pub announce_port: Option<u16>,
    pub announce_bus_port: Option<u16>,
    pub require_full_coverage: bool,
    pub replica_no_failover: bool,
}

impl Default for ClusterConfig {
    fn default() -> Self {
        Self {
            enabled: false,
            config_file: PathBuf::from(DEFAULT_CONFIG_FILE),
            node_timeout_ms: DEFAULT_NODE_TIMEOUT_MS,
            cluster_port: None,
            announce_ip: None,
            announce_port: None,
            announce_bus_port: None,
            require_full_coverage: true,
            replica_no_failover: false,
        }
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum NodeRole {
    Master,
    Replica(String),
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum LinkState {
    Connected,
    Disconnected,
}

impl LinkState {
    pub fn as_str(self) -> &'static str {
        match self {
            LinkState::Connected => "connected",
            LinkState::Disconnected => "disconnected",
        }
    }
}

#[derive(Clone, Debug)]
pub struct ClusterNode {
    pub id: String,
    pub shard_id: String,
    pub ip: String,
    pub port: u16,
    pub bus_port: u16,
    pub role: NodeRole,
    pub config_epoch: u64,
    pub slots: SlotBitmap,
    pub link_state: LinkState,
    pub pfail: bool,
    pub fail: bool,
    pub handshake: bool,
    pub noaddr: bool,
    pub fail_reports: HashMap<String, u64>,
    pub ping_sent: u64,
    pub pong_received: u64,
    pub last_pong: Instant,
    pub repl_offset: u64,
}

impl ClusterNode {
    pub fn is_master(&self) -> bool {
        matches!(self.role, NodeRole::Master)
    }

    pub fn master_id(&self) -> Option<&str> {
        match &self.role {
            NodeRole::Replica(id) => Some(id.as_str()),
            NodeRole::Master => None,
        }
    }

    pub fn flags_string(&self, is_myself: bool) -> String {
        let mut parts = Vec::with_capacity(4);
        if is_myself {
            parts.push("myself");
        }
        match self.role {
            NodeRole::Master => parts.push("master"),
            NodeRole::Replica(_) => parts.push("slave"),
        }
        if self.pfail {
            parts.push("fail?");
        }
        if self.fail {
            parts.push("fail");
        }
        if self.handshake {
            parts.push("handshake");
        }
        if self.noaddr {
            parts.push("noaddr");
        }
        parts.join(",")
    }

    pub fn format_nodes_line(
        &self,
        is_myself: bool,
        migrating: &HashMap<u16, String>,
        importing: &HashMap<u16, String>,
    ) -> String {
        let master = self.master_id().unwrap_or("-");
        let mut line = format!(
            "{} {}:{}@{} {} {} {} {} {} {}",
            self.id,
            self.ip,
            self.port,
            self.bus_port,
            self.flags_string(is_myself),
            master,
            self.ping_sent,
            self.pong_received,
            self.config_epoch,
            self.link_state.as_str(),
        );
        if self.is_master() {
            for (start, end) in self.slots.ranges() {
                if start == end {
                    let _ = write!(line, " {start}");
                } else {
                    let _ = write!(line, " {start}-{end}");
                }
            }
            if is_myself {
                let mut mig: Vec<(u16, &String)> = migrating.iter().map(|(&s, t)| (s, t)).collect();
                mig.sort_by_key(|&(s, _)| s);
                for (slot, target) in mig {
                    let _ = write!(line, " [{slot}->-{target}]");
                }
                let mut imp: Vec<(u16, &String)> = importing.iter().map(|(&s, s_id)| (s, s_id)).collect();
                imp.sort_by_key(|&(s, _)| s);
                for (slot, source) in imp {
                    let _ = write!(line, " [{slot}-<-{source}]");
                }
            }
        }
        line
    }
}

#[derive(Clone, Debug)]
pub struct BusLinkInfo {
    pub direction: &'static str, // "to" or "from"
    pub node_id: String,
    pub create_time_ms: u64,
    pub events: &'static str,
    pub send_buffer_allocated: u64,
    pub send_buffer_used: u64,
}

#[derive(Clone, Debug)]
pub struct MigrationTask {
    pub id: String,
    pub slot_ranges: Vec<(u16, u16)>,
    pub state: String,
    pub created_ms: u64,
}

#[derive(Default, Clone, Debug)]
pub struct ClusterStats {
    pub ping_sent: u64,
    pub pong_sent: u64,
    pub meet_sent: u64,
    pub fail_sent: u64,
    pub update_sent: u64,
    pub publish_sent: u64,
    pub spublish_sent: u64,
    pub auth_req_sent: u64,
    pub auth_ack_sent: u64,
    pub ping_received: u64,
    pub pong_received: u64,
    pub meet_received: u64,
    pub fail_received: u64,
    pub update_received: u64,
    pub publish_received: u64,
    pub spublish_received: u64,
    pub auth_req_received: u64,
    pub auth_ack_received: u64,
}

impl ClusterStats {
    pub fn total_sent(&self) -> u64 {
        self.ping_sent
            + self.pong_sent
            + self.meet_sent
            + self.fail_sent
            + self.update_sent
            + self.publish_sent
            + self.spublish_sent
            + self.auth_req_sent
            + self.auth_ack_sent
    }

    pub fn total_received(&self) -> u64 {
        self.ping_received
            + self.pong_received
            + self.meet_received
            + self.fail_received
            + self.update_received
            + self.publish_received
            + self.spublish_received
            + self.auth_req_received
            + self.auth_ack_received
    }
}

pub struct ClusterState {
    pub my_id: String,
    pub my_shard_id: String,
    pub current_epoch: u64,
    pub last_vote_epoch: u64,
    pub failover_auth_time: Option<Instant>,
    pub failover_auth_sent: bool,
    pub failover_auth_epoch: u64,
    pub failover_voters: HashSet<String>,
    pub last_vote_for_master: HashMap<String, Instant>,
    pub nodes: BTreeMap<String, ClusterNode>,
    pub slot_owners: Box<[Option<String>; NUM_SLOTS]>,
    pub migrating: HashMap<u16, String>,
    pub importing: HashMap<u16, String>,
    pub blacklist: HashMap<String, Instant>,
    pub stats: ClusterStats,
    pub config_file: PathBuf,
    pub announce_ip: Option<String>,
    pub announce_port: Option<u16>,
    pub announce_bus_port: Option<u16>,
    pub links: BTreeMap<(String, bool), BusLinkInfo>,
    pub migrations: BTreeMap<String, MigrationTask>,
}

impl ClusterState {
    fn new(config: &ClusterConfig) -> Self {
        let my_id = random_node_id();
        let my_shard_id = random_node_id();
        let now = now_ms();
        let me = ClusterNode {
            id: my_id.clone(),
            shard_id: my_shard_id.clone(),
            ip: config
                .announce_ip
                .clone()
                .unwrap_or_else(|| "127.0.0.1".to_string()),
            port: config.announce_port.unwrap_or(6379),
            bus_port: config.announce_bus_port.unwrap_or(16379),
            role: NodeRole::Master,
            config_epoch: 0,
            slots: SlotBitmap::default(),
            link_state: LinkState::Connected,
            pfail: false,
            fail: false,
            handshake: false,
            noaddr: false,
            fail_reports: HashMap::new(),
            ping_sent: 0,
            pong_received: now,
            last_pong: Instant::now(),
            repl_offset: 0,
        };
        let mut nodes = BTreeMap::new();
        nodes.insert(my_id.clone(), me);
        Self {
            my_id,
            my_shard_id,
            current_epoch: 0,
            last_vote_epoch: 0,
            failover_auth_time: None,
            failover_auth_sent: false,
            failover_auth_epoch: 0,
            failover_voters: HashSet::new(),
            last_vote_for_master: HashMap::new(),
            nodes,
            slot_owners: vec![None; NUM_SLOTS].into_boxed_slice().try_into().unwrap(),
            migrating: HashMap::new(),
            importing: HashMap::new(),
            blacklist: HashMap::new(),
            stats: ClusterStats::default(),
            config_file: config.config_file.clone(),
            announce_ip: config.announce_ip.clone(),
            announce_port: config.announce_port,
            announce_bus_port: config.announce_bus_port,
            links: BTreeMap::new(),
            migrations: BTreeMap::new(),
        }
    }

    pub fn me(&self) -> &ClusterNode {
        &self.nodes[&self.my_id]
    }

    pub fn me_mut(&mut self) -> &mut ClusterNode {
        self.nodes.get_mut(&self.my_id).expect("myself always in nodes")
    }

    /// Recompute `slot_owners` from `nodes` (masters only) and enforce the
    /// strict partition invariant that every node's `slots` bitmap mirrors
    /// `slot_owners` with zero overlap or stale bits.
    pub fn rebuild_slot_owners(&mut self) {
        for owner in self.slot_owners.iter_mut() {
            *owner = None;
        }
        // Higher config_epoch wins on any overlap.
        let mut masters: Vec<(String, u64, SlotBitmap)> = self
            .nodes
            .values()
            .filter(|n| n.is_master() && !n.handshake)
            .map(|n| (n.id.clone(), n.config_epoch, n.slots))
            .collect();
        masters.sort_by_key(|&(_, epoch, _)| epoch);
        for (id, _, bitmap) in masters {
            for (start, end) in bitmap.ranges() {
                for s in start..=end {
                    self.slot_owners[usize::from(s)] = Some(id.clone());
                }
            }
        }
        for node in self.nodes.values_mut() {
            node.slots.clear_all();
        }
        for (s, owner) in self.slot_owners.iter().enumerate() {
            if let Some(id) = owner {
                if let Some(node) = self.nodes.get_mut(id) {
                    node.slots.set(s as u16);
                }
            }
        }
    }

    /// Assign `slot` to `owner_id`, clearing any prior owner's bitmap bit.
    pub fn set_slot_owner(&mut self, slot: u16, owner_id: &str) {
        if let Some(prev) = self.slot_owners[usize::from(slot)].take() {
            if let Some(node) = self.nodes.get_mut(&prev) {
                node.slots.clear(slot);
            }
        }
        if let Some(node) = self.nodes.get_mut(owner_id) {
            node.slots.set(slot);
            self.slot_owners[usize::from(slot)] = Some(owner_id.to_string());
        }
    }

    /// Unassign `slot` if currently owned.
    pub fn clear_slot_owner(&mut self, slot: u16) {
        if let Some(prev) = self.slot_owners[usize::from(slot)].take() {
            if let Some(node) = self.nodes.get_mut(&prev) {
                node.slots.clear(slot);
            }
        }
    }

    /// Compute `(assigned, ok, pfail, fail)` slot counts and whether the cluster
    /// state is `ok` in O(nodes) using the strict `slot_owners` <-> `node.slots`
    /// partition invariant.
    pub fn slot_health(&self, require_full_coverage: bool) -> (usize, usize, usize, usize, bool) {
        let mut assigned = 0usize;
        let mut ok = 0usize;
        let mut pfail = 0usize;
        let mut fail = 0usize;
        for node in self.nodes.values() {
            let n = node.slots.count();
            if n == 0 {
                continue;
            }
            assigned += n;
            if node.fail {
                fail += n;
            } else if node.pfail {
                pfail += n;
            } else {
                ok += n;
            }
        }
        let state_ok = if require_full_coverage {
            assigned == NUM_SLOTS && fail == 0
        } else {
            assigned > 0 && fail == 0
        };
        (assigned, ok, pfail, fail, state_ok)
    }

    pub fn prune_blacklist(&mut self) {
        let now = Instant::now();
        self.blacklist.retain(|_, until| *until > now);
    }

    pub fn is_blacklisted(&self, id: &str) -> bool {
        self.blacklist
            .get(id)
            .is_some_and(|&until| until > Instant::now())
    }

    pub fn master_count(&self) -> usize {
        self.nodes
            .values()
            .filter(|n| n.is_master() && !n.handshake)
            .count()
    }

    pub fn cluster_size(&self) -> usize {
        self.nodes
            .values()
            .filter(|n| n.is_master() && !n.handshake && !n.slots.is_empty())
            .count()
    }

    /// Format `nodes.conf` content.
    pub fn format_nodes_conf(&self) -> String {
        let mut out = String::new();
        for node in self.nodes.values() {
            if node.handshake {
                continue;
            }
            let is_myself = node.id == self.my_id;
            let line = node.format_nodes_line(is_myself, &self.migrating, &self.importing);
            out.push_str(&line);
            out.push('\n');
        }
        let _ = writeln!(
            out,
            "vars currentEpoch {} lastVoteEpoch {}",
            self.current_epoch, self.last_vote_epoch
        );
        out
    }

    /// Load `nodes.conf` into this state, preserving `myself` identity, peers,
    /// epochs, and slots.
    pub fn load_nodes_conf(&mut self, content: &str) -> io::Result<()> {
        let mut parsed_nodes = BTreeMap::new();
        let mut my_id: Option<String> = None;
        let mut current_epoch = 0u64;
        let mut last_vote_epoch = 0u64;
        let mut migrating = HashMap::new();
        let mut importing = HashMap::new();
        let now = now_ms();

        for raw_line in content.lines() {
            let line = raw_line.trim();
            if line.is_empty() || line.starts_with('#') {
                continue;
            }
            let parts: Vec<&str> = line.split_whitespace().collect();
            if parts.is_empty() {
                continue;
            }
            if parts[0] == "vars" {
                let mut i = 1;
                while i + 1 < parts.len() {
                    match parts[i] {
                        "currentEpoch" => {
                            if let Ok(v) = parts[i + 1].parse::<u64>() {
                                current_epoch = v;
                            }
                        }
                        "lastVoteEpoch" => {
                            if let Ok(v) = parts[i + 1].parse::<u64>() {
                                last_vote_epoch = v;
                            }
                        }
                        _ => {}
                    }
                    i += 2;
                }
                continue;
            }
            if parts.len() < 8 {
                continue;
            }
            let id = parts[0].to_string();
            let (ip, port, bus_port) = parse_node_addr(parts[1])?;
            let flags: Vec<&str> = parts[2].split(',').collect();
            let is_myself = flags.contains(&"myself");
            let is_slave = flags.contains(&"slave") || flags.contains(&"replica");
            let master_field = parts[3];
            let role = if is_slave && master_field != "-" {
                NodeRole::Replica(master_field.to_string())
            } else {
                NodeRole::Master
            };
            let config_epoch = parts[6].parse::<u64>().unwrap_or(0);
            let mut slots = SlotBitmap::default();
            for token in &parts[8..] {
                if token.starts_with('[') && token.ends_with(']') {
                    let inner = &token[1..token.len() - 1];
                    if let Some((s, target)) = inner.split_once("->-") {
                        if let Ok(slot) = s.parse::<u16>() {
                            if is_myself && usize::from(slot) < NUM_SLOTS {
                                migrating.insert(slot, target.to_string());
                            }
                        }
                    } else if let Some((s, source)) = inner.split_once("-<-") {
                        if let Ok(slot) = s.parse::<u16>() {
                            if is_myself && usize::from(slot) < NUM_SLOTS {
                                importing.insert(slot, source.to_string());
                            }
                        }
                    }
                } else if let Some((a, b)) = token.split_once('-') {
                    if let (Ok(start), Ok(end)) = (a.parse::<u16>(), b.parse::<u16>()) {
                        for s in start..=end.min((NUM_SLOTS - 1) as u16) {
                            slots.set(s);
                        }
                    }
                } else if let Ok(s) = token.parse::<u16>() {
                    if usize::from(s) < NUM_SLOTS {
                        slots.set(s);
                    }
                }
            }
            if is_myself {
                my_id = Some(id.clone());
            }
            let shard_id = match &role {
                NodeRole::Master => id.clone(),
                NodeRole::Replica(m) => m.clone(),
            };
            parsed_nodes.insert(
                id.clone(),
                ClusterNode {
                    id,
                    shard_id,
                    ip,
                    port,
                    bus_port,
                    role,
                    config_epoch,
                    slots,
                    link_state: if is_myself {
                        LinkState::Connected
                    } else {
                        LinkState::Disconnected
                    },
                    pfail: false,
                    fail: false,
                    handshake: false,
                    noaddr: false,
                    fail_reports: HashMap::new(),
                    ping_sent: 0,
                    pong_received: now,
                    last_pong: Instant::now(),
                    repl_offset: 0,
                },
            );
        }

        if let Some(id) = my_id {
            self.my_id = id.clone();
            self.my_shard_id = parsed_nodes
                .get(&id)
                .map(|n| n.shard_id.clone())
                .unwrap_or_else(random_node_id);
            self.nodes = parsed_nodes;
            self.current_epoch = current_epoch;
            self.last_vote_epoch = last_vote_epoch;
            self.migrating = migrating;
            self.importing = importing;
            self.rebuild_slot_owners();
        }
        Ok(())
    }
}

fn parse_node_addr(raw: &str) -> io::Result<(String, u16, u16)> {
    // Format: `<ip>:<port>@<bus_port>[,hostname]` or `<ip>:<port>`
    let base = raw.split(',').next().unwrap_or(raw);
    let (host_port, bus_opt) = match base.split_once('@') {
        Some((hp, b)) => (hp, Some(b)),
        None => (base, None),
    };
    let (ip, port_str) = host_port
        .rsplit_once(':')
        .ok_or_else(|| io::Error::new(io::ErrorKind::InvalidData, "invalid node addr"))?;
    let port: u16 = port_str
        .parse()
        .map_err(|_| io::Error::new(io::ErrorKind::InvalidData, "invalid node port"))?;
    let bus_port = match bus_opt {
        Some(b) => b
            .parse()
            .map_err(|_| io::Error::new(io::ErrorKind::InvalidData, "invalid bus port"))?,
        None => port.saturating_add(CLUSTER_BUS_PORT_OFFSET),
    };
    let ip = ip.trim_matches(|c| c == '[' || c == ']').to_string();
    Ok((ip, port, bus_port))
}

// ---------------------------------------------------------------------------
// Outbound Bus Command Channel
// ---------------------------------------------------------------------------

#[derive(Debug)]
enum BusCommand {
    Meet {
        ip: String,
        port: u16,
        bus_port: u16,
    },
    BroadcastUpdate,
    BroadcastFail(String),
    BroadcastPublish {
        kind: crate::pubsub::Kind,
        channel: Bytes,
        message: Bytes,
    },
    BroadcastAuthRequest(Vec<u8>),
    SendAuthAck {
        ip: String,
        bus_port: u16,
        frame: Vec<u8>,
    },
}

// ---------------------------------------------------------------------------
// Cluster Coordinator (owned by Engine)
// ---------------------------------------------------------------------------

const SLOT_OTHER: u8 = 0;
const SLOT_LOCAL_MASTER_CLEAN: u8 = 1;
const SLOT_MY_MASTER_CLEAN: u8 = 2;

const HEALTH_FULL_OK: u8 = 1;
const HEALTH_PARTIAL_OK: u8 = 2;

/// Write guard for [`ClusterState`] that automatically refreshes the
/// lock-free L1-resident slot routing table when dropped.
pub struct ClusterWriteGuard<'a> {
    cluster: &'a Cluster,
    guard: parking_lot::RwLockWriteGuard<'a, ClusterState>,
}

impl std::ops::Deref for ClusterWriteGuard<'_> {
    type Target = ClusterState;

    #[inline]
    fn deref(&self) -> &ClusterState {
        &self.guard
    }
}

impl std::ops::DerefMut for ClusterWriteGuard<'_> {
    #[inline]
    fn deref_mut(&mut self) -> &mut ClusterState {
        &mut self.guard
    }
}

impl Drop for ClusterWriteGuard<'_> {
    fn drop(&mut self) {
        self.cluster.refresh_fast_routing(&self.guard);
    }
}

/// Cluster coordinator owned by [`Engine`].
pub struct Cluster {
    /// Hot-path lock-free predicate: `false` in standalone mode.
    enabled: AtomicBool,
    node_timeout_ms: AtomicU64,
    require_full_coverage: AtomicBool,
    replica_no_failover: AtomicBool,
    /// Configured `--cluster-port` (0 if unset / default `port + 10000`).
    configured_port: AtomicU16,
    /// Actual bound cluster bus port.
    bus_port: AtomicU16,
    /// Active inbound + outbound cluster bus TCP links.
    active_links: AtomicUsize,
    /// Lock-free cluster health bits (`HEALTH_FULL_OK`, `HEALTH_PARTIAL_OK`).
    fast_health: AtomicU8,
    /// Lock-free per-slot ownership/migration cache (`SLOT_*`).
    fast_slots: Box<[AtomicU8; NUM_SLOTS]>,
    state: RwLock<ClusterState>,
    engine: Mutex<Option<Weak<Engine>>>,
    hub: Mutex<Option<Weak<crate::pubsub::Hub>>>,
    bus_tx: Mutex<Option<mpsc::UnboundedSender<BusCommand>>>,
}

impl Default for Cluster {
    fn default() -> Self {
        Self::new_disabled()
    }
}

impl Cluster {
    /// Create a disabled standalone cluster coordinator (zero background work).
    pub fn new_disabled() -> Self {
        let cfg = ClusterConfig::default();
        let fast_slots = (0..NUM_SLOTS)
            .map(|_| AtomicU8::new(SLOT_OTHER))
            .collect::<Vec<_>>()
            .into_boxed_slice()
            .try_into()
            .unwrap();
        Self {
            enabled: AtomicBool::new(false),
            node_timeout_ms: AtomicU64::new(DEFAULT_NODE_TIMEOUT_MS),
            require_full_coverage: AtomicBool::new(true),
            replica_no_failover: AtomicBool::new(false),
            configured_port: AtomicU16::new(0),
            bus_port: AtomicU16::new(0),
            active_links: AtomicUsize::new(0),
            fast_health: AtomicU8::new(0),
            fast_slots,
            state: RwLock::new(ClusterState::new(&cfg)),
            engine: Mutex::new(None),
            hub: Mutex::new(None),
            bus_tx: Mutex::new(None),
        }
    }

    fn refresh_fast_routing(&self, st: &ClusterState) {
        let mut table = [SLOT_OTHER; NUM_SLOTS];
        let (assigned, _ok, _pfail, fail, _) = st.slot_health(true);
        let me_role = &st.me().role;
        let my_id = &st.my_id;
        for (id, node) in &st.nodes {
            if node.slots.is_empty() {
                continue;
            }
            let kind = match me_role {
                NodeRole::Master if id == my_id => SLOT_LOCAL_MASTER_CLEAN,
                NodeRole::Replica(mid) if id == mid => SLOT_MY_MASTER_CLEAN,
                _ => SLOT_OTHER,
            };
            if kind != SLOT_OTHER {
                for (start, end) in node.slots.ranges() {
                    table[usize::from(start)..=usize::from(end)].fill(kind);
                }
            }
        }
        for &s in st.migrating.keys() {
            table[usize::from(s)] = SLOT_OTHER;
        }
        for &s in st.importing.keys() {
            table[usize::from(s)] = SLOT_OTHER;
        }
        for (dst, &val) in self.fast_slots.iter().zip(table.iter()) {
            dst.store(val, Ordering::Relaxed);
        }
        let mut health_bits = 0u8;
        if assigned == NUM_SLOTS && fail == 0 {
            health_bits |= HEALTH_FULL_OK;
        }
        if assigned > 0 && fail == 0 {
            health_bits |= HEALTH_PARTIAL_OK;
        }
        self.fast_health.store(health_bits, Ordering::Release);
    }

    /// Lock-free check for whether a single-key read (e.g. direct `GET`) may
    /// execute directly on this node without acquiring `ClusterState`.
    #[inline]
    pub fn fast_allows_read(&self, key: &[u8], client_readonly: bool) -> bool {
        let need = if self.require_full_coverage() {
            HEALTH_FULL_OK
        } else {
            HEALTH_PARTIAL_OK
        };
        if (self.fast_health.load(Ordering::Acquire) & need) == 0 {
            return false;
        }
        let slot = key_hash_slot(key);
        match self.fast_slots[usize::from(slot)].load(Ordering::Relaxed) {
            SLOT_LOCAL_MASTER_CLEAN => true,
            SLOT_MY_MASTER_CLEAN => client_readonly,
            _ => false,
        }
    }

    /// Attach a weak pointer to the server's pub/sub [`crate::pubsub::Hub`] so
    /// inbound `MSG_PUBLISH` / `MSG_SPUBLISH` frames on the cluster bus deliver
    /// to local subscribers.
    pub(crate) fn attach_hub(&self, hub: &Arc<crate::pubsub::Hub>) {
        *self.hub.lock() = Some(Arc::downgrade(hub));
    }

    /// Hot-path lock-free check: is cluster mode enabled?
    #[inline(always)]
    pub fn is_enabled(&self) -> bool {
        self.enabled.load(Ordering::Relaxed)
    }

    pub fn node_timeout_ms(&self) -> u64 {
        self.node_timeout_ms.load(Ordering::Relaxed)
    }

    pub fn set_node_timeout_ms(&self, ms: u64) {
        self.node_timeout_ms.store(ms.max(1), Ordering::Release);
    }

    pub fn require_full_coverage(&self) -> bool {
        self.require_full_coverage.load(Ordering::Relaxed)
    }

    pub fn set_require_full_coverage(&self, yes: bool) {
        self.require_full_coverage.store(yes, Ordering::Release);
    }

    pub fn replica_no_failover(&self) -> bool {
        self.replica_no_failover.load(Ordering::Relaxed)
    }

    pub fn set_replica_no_failover(&self, yes: bool) {
        self.replica_no_failover.store(yes, Ordering::Release);
    }

    pub fn configured_port(&self) -> u16 {
        self.configured_port.load(Ordering::Relaxed)
    }

    pub fn bus_port(&self) -> u16 {
        self.bus_port.load(Ordering::Relaxed)
    }

    pub fn config_file(&self) -> PathBuf {
        self.state.read().config_file.clone()
    }

    pub fn active_connections(&self) -> usize {
        self.active_links.load(Ordering::Relaxed)
    }

    pub fn state_read(&self) -> parking_lot::RwLockReadGuard<'_, ClusterState> {
        self.state.read()
    }

    pub fn state_write(&self) -> ClusterWriteGuard<'_> {
        ClusterWriteGuard {
            cluster: self,
            guard: self.state.write(),
        }
    }

    /// Initialize cluster mode with configuration, listening address, and bus
    /// port. Loads `nodes.conf` if it already exists on disk.
    pub fn enable(
        &self,
        config: &ClusterConfig,
        listen_addr: SocketAddr,
        actual_bus_port: u16,
        engine: &Arc<Engine>,
    ) -> io::Result<()> {
        *self.engine.lock() = Some(Arc::downgrade(engine));
        self.node_timeout_ms
            .store(config.node_timeout_ms.max(1), Ordering::Release);
        self.require_full_coverage
            .store(config.require_full_coverage, Ordering::Release);
        self.replica_no_failover
            .store(config.replica_no_failover, Ordering::Release);
        self.configured_port
            .store(config.cluster_port.unwrap_or(0), Ordering::Release);
        self.bus_port.store(actual_bus_port, Ordering::Release);

        let ip = config.announce_ip.clone().unwrap_or_else(|| {
            let ip = listen_addr.ip();
            if ip.is_unspecified() {
                "127.0.0.1".to_string()
            } else {
                ip.to_string()
            }
        });
        let port = config.announce_port.unwrap_or_else(|| listen_addr.port());
        let bus_port = config.announce_bus_port.unwrap_or(actual_bus_port);

        let replica_target: Option<(String, u16)>;
        {
            let mut st = self.state_write();
            st.config_file = config.config_file.clone();
            st.announce_ip = config.announce_ip.clone();
            st.announce_port = config.announce_port;
            st.announce_bus_port = config.announce_bus_port;

            if config.config_file.exists() {
                let text = std::fs::read_to_string(&config.config_file)?;
                st.load_nodes_conf(&text)?;
            }

            {
                let me = st.me_mut();
                me.ip = ip;
                me.port = port;
                me.bus_port = bus_port;
                me.link_state = LinkState::Connected;
            }
            replica_target = match &st.me().role {
                NodeRole::Replica(mid) => st.nodes.get(mid).map(|m| (m.ip.clone(), m.port)),
                NodeRole::Master => None,
            };
        }

        engine.store().enable_slot_index();
        self.enabled.store(true, Ordering::Release);
        if let Some((host, port)) = replica_target {
            engine.replication().set_replicaof(host, port);
        }
        let _ = self.save_config();
        Ok(())
    }

    /// Enable cluster mode directly for unit tests without spawning a bus.
    pub fn enable_for_test(&self, ip: &str, port: u16, bus_port: u16) {
        self.bus_port.store(bus_port, Ordering::Release);
        let mut st = self.state_write();
        let me = st.me_mut();
        me.ip = ip.to_string();
        me.port = port;
        me.bus_port = bus_port;
        self.enabled.store(true, Ordering::Release);
    }

    /// Persist `nodes.conf` atomically to disk.
    pub fn save_config(&self) -> io::Result<()> {
        let (path, content) = {
            let st = self.state.read();
            (st.config_file.clone(), st.format_nodes_conf())
        };
        if path.as_os_str().is_empty() {
            return Ok(());
        }
        if let Some(parent) = path.parent() {
            if !parent.as_os_str().is_empty() {
                std::fs::create_dir_all(parent)?;
            }
        }
        write_atomic(&path, content.as_bytes())
    }

    pub fn notify_meet(&self, ip: String, port: u16, bus_port: u16) {
        if let Some(tx) = self.bus_tx.lock().as_ref() {
            let _ = tx.send(BusCommand::Meet { ip, port, bus_port });
        }
    }

    pub fn broadcast_update(&self) {
        if let Some(tx) = self.bus_tx.lock().as_ref() {
            let _ = tx.send(BusCommand::BroadcastUpdate);
        }
    }

    pub fn broadcast_fail(&self, node_id: String) {
        if let Some(tx) = self.bus_tx.lock().as_ref() {
            let _ = tx.send(BusCommand::BroadcastFail(node_id));
        }
    }

    fn broadcast_auth_request(&self, frame: Vec<u8>) {
        if let Some(tx) = self.bus_tx.lock().as_ref() {
            let _ = tx.send(BusCommand::BroadcastAuthRequest(frame));
        }
    }

    fn send_auth_ack(&self, ip: String, bus_port: u16, frame: Vec<u8>) {
        if let Some(tx) = self.bus_tx.lock().as_ref() {
            let _ = tx.send(BusCommand::SendAuthAck { ip, bus_port, frame });
        }
    }

    /// Broadcast a `PUBLISH` (`Kind::Channel`) to all cluster peers or an
    /// `SPUBLISH` (`Kind::Shard`) to peers in the same shard over the TCP
    /// cluster bus.
    pub(crate) fn broadcast_publish(
        &self,
        kind: crate::pubsub::Kind,
        channel: &[u8],
        message: &[u8],
    ) {
        let Some(payload_len) = 40usize
            .checked_add(4)
            .and_then(|n| n.checked_add(channel.len()))
            .and_then(|n| n.checked_add(4))
            .and_then(|n| n.checked_add(message.len()))
        else {
            return;
        };
        if payload_len > BUS_MAX_PUBLISH_FRAME_LEN
            || u32::try_from(channel.len()).is_err()
            || u32::try_from(message.len()).is_err()
        {
            tracing::warn!(
                channel_len = channel.len(),
                message_len = message.len(),
                "dropping oversized cluster bus publish frame"
            );
            return;
        }
        if let Some(tx) = self.bus_tx.lock().as_ref() {
            let _ = tx.send(BusCommand::BroadcastPublish {
                kind,
                channel: Bytes::copy_from_slice(channel),
                message: Bytes::copy_from_slice(message),
            });
        }
    }

    pub fn detach_bus(&self) {
        *self.bus_tx.lock() = None;
        self.active_links.store(0, Ordering::Relaxed);
        self.state.write().links.clear();
    }

    pub fn my_id(&self) -> String {
        self.state.read().my_id.clone()
    }

    pub fn my_shard_id(&self) -> String {
        self.state.read().my_shard_id.clone()
    }

    pub fn is_cluster_ok(&self) -> bool {
        self.state
            .read()
            .slot_health(self.require_full_coverage())
            .4
    }

    // -----------------------------------------------------------------------
    // Slot Routing & Redirect Checks
    // -----------------------------------------------------------------------

    /// Check whether `keys` can be served on this node for a command with
    /// `is_write`, `is_restore_asking`, and connection flags `readonly` / `asking`.
    /// Returns `Ok(slot)` if allowed, or `Err(Resp)` with `CROSSSLOT`,
    /// `CLUSTERDOWN`, `MOVED`, `ASK`, or `TRYAGAIN`.
    pub fn check_keys(
        &self,
        engine: &Engine,
        keys: &[&Bytes],
        is_write: bool,
        is_restore_asking: bool,
        client_readonly: bool,
        client_asking: bool,
    ) -> Result<u16, Resp> {
        debug_assert!(!keys.is_empty());
        let slot = key_hash_slot(keys[0]);
        for k in &keys[1..] {
            if key_hash_slot(k) != slot {
                return Err(Resp::error(
                    "CROSSSLOT Keys in request don't hash to the same slot",
                ));
            }
        }
        self.check_slot_for_keys(
            engine,
            slot,
            keys,
            is_write,
            is_restore_asking,
            client_readonly,
            client_asking,
        )?;
        Ok(slot)
    }

    /// Check slot routing when `slot` is already known for `keys`.
    #[allow(clippy::too_many_arguments)]
    pub fn check_slot_for_keys(
        &self,
        engine: &Engine,
        slot: u16,
        keys: &[&Bytes],
        is_write: bool,
        is_restore_asking: bool,
        client_readonly: bool,
        client_asking: bool,
    ) -> Result<(), Resp> {
        let req_full = self.require_full_coverage();
        let need = if req_full {
            HEALTH_FULL_OK
        } else {
            HEALTH_PARTIAL_OK
        };
        if (self.fast_health.load(Ordering::Acquire) & need) != 0 {
            match self.fast_slots[usize::from(slot)].load(Ordering::Relaxed) {
                SLOT_LOCAL_MASTER_CLEAN => return Ok(()),
                SLOT_MY_MASTER_CLEAN if !is_write && client_readonly => return Ok(()),
                _ => {}
            }
        }
        let migrating_target: Option<(String, u16)>;
        {
            let st = self.state.read();
            let (assigned, _ok, _pfail, fail, state_ok) = st.slot_health(req_full);
            let owner_id = st.slot_owners[usize::from(slot)].as_deref();

            // Check importing slot with ASKING / RESTORE-ASKING first (allowed
            // during migration even while another node still owns the slot).
            if st.importing.contains_key(&slot) && (client_asking || is_restore_asking) {
                if !state_ok && req_full && assigned < NUM_SLOTS {
                    return Err(Resp::error("CLUSTERDOWN The cluster is down"));
                }
                return Ok(());
            }

            if !state_ok {
                if req_full {
                    return Err(Resp::error("CLUSTERDOWN The cluster is down"));
                }
                if owner_id.is_none() || fail > 0 {
                    return Err(Resp::error("CLUSTERDOWN Hash slot not served"));
                }
            }

            let Some(owner_id) = owner_id else {
                return Err(Resp::error("CLUSTERDOWN Hash slot not served"));
            };

            let me = st.me();
            // Replica routing: only allow reads for our own master's slots when
            // the client sent `READONLY`.
            if let NodeRole::Replica(my_master_id) = &me.role {
                if owner_id == my_master_id.as_str() && !is_write && client_readonly {
                    return Ok(());
                }
                return Err(moved_error(&st, slot, owner_id));
            }

            // Primary routing:
            if owner_id != st.my_id.as_str() {
                return Err(moved_error(&st, slot, owner_id));
            }

            // We own this slot. Check if it is currently MIGRATING.
            if let Some(target_id) = st.migrating.get(&slot) {
                migrating_target = st.nodes.get(target_id).map(|n| (n.ip.clone(), n.port));
            } else {
                return Ok(());
            }
        }

        // Slot is migrating: check whether the requested keys still exist locally.
        if let Some((target_ip, target_port)) = migrating_target {
            let store = engine.database(0);
            let now = now_ms();
            let mut present = 0usize;
            for k in keys {
                if store.contains_key(k, now) {
                    present += 1;
                }
            }
            if present == keys.len() {
                return Ok(());
            }
            if present == 0 {
                return Err(Resp::error(format!("ASK {slot} {target_ip}:{target_port}")));
            }
            return Err(Resp::error(
                "TRYAGAIN Multiple keys request during rehashing of slot",
            ));
        }
        Ok(())
    }

    /// Check shard-slot routing for `SPUBLISH` and `SSUBSCRIBE`.
    /// Allows execution on either the owning primary or any replica of that
    /// primary (even without `READONLY`).
    pub fn check_shard_slot(&self, channels: &[Bytes]) -> Result<u16, Resp> {
        debug_assert!(!channels.is_empty());
        let req_full = self.require_full_coverage();
        let st = self.state.read();
        let (_assigned, _ok, _pfail, fail, state_ok) = st.slot_health(req_full);
        if !state_ok && req_full {
            return Err(Resp::error("CLUSTERDOWN The cluster is down"));
        }
        let slot = key_hash_slot(&channels[0]);
        for ch in &channels[1..] {
            if key_hash_slot(ch) != slot {
                return Err(Resp::error(
                    "CROSSSLOT Keys in request don't hash to the same slot",
                ));
            }
        }
        let Some(owner_id) = st.slot_owners[usize::from(slot)].as_deref() else {
            return Err(Resp::error("CLUSTERDOWN Hash slot not served"));
        };
        if (!state_ok && fail > 0) || st.nodes.get(owner_id).is_none_or(|n| n.fail) {
            return Err(Resp::error("CLUSTERDOWN Hash slot not served"));
        }
        let allowed = match &st.me().role {
            NodeRole::Master => owner_id == st.my_id.as_str(),
            NodeRole::Replica(my_master_id) => owner_id == my_master_id.as_str(),
        };
        if allowed {
            Ok(slot)
        } else {
            Err(moved_error(&st, slot, owner_id))
        }
    }

    /// Check routing for a full client command `args`.
    /// Returns `Ok(Option<u16>)` (the slot if the command touched keys) or
    /// `Err(Resp)` if rejected/redirected.
    pub fn check_command(
        &self,
        engine: &Engine,
        args: &[Bytes],
        client_readonly: bool,
        client_asking: bool,
    ) -> Result<Option<u16>, Resp> {
        if !self.is_enabled() {
            return Ok(None);
        }
        let Ok(row) = command::describe(args) else {
            // Let normal command dispatch produce unknown command / arity errors.
            return Ok(None);
        };
        // Special commands that bypass slot routing.
        match row.name {
            "MIGRATE" | "TRIMSLOTS" | "ASKING" | "READONLY" | "READWRITE" | "FLUSHALL"
            | "FLUSHDB" | "DBSIZE" | "KEYS" | "SCAN" | "RANDOMKEY" | "SWAPDB" | "SELECT"
            | "SUNSUBSCRIBE" => {
                return Ok(None);
            }
            "SPUBLISH" => {
                if args.len() >= 2 {
                    let slot = self.check_shard_slot(&args[1..2])?;
                    return Ok(Some(slot));
                }
                return Ok(None);
            }
            "SSUBSCRIBE" => {
                if args.len() >= 2 {
                    let slot = self.check_shard_slot(&args[1..])?;
                    return Ok(Some(slot));
                }
                return Ok(None);
            }
            "WATCH" => {
                if args.len() > 1 {
                    let keys: Vec<&Bytes> = args[1..].iter().collect();
                    let slot = self.check_keys(
                        engine,
                        &keys,
                        false,
                        false,
                        client_readonly,
                        client_asking,
                    )?;
                    return Ok(Some(slot));
                }
                return Ok(None);
            }
            "EVAL" | "EVALSHA" | "EVAL_RO" | "EVALSHA_RO" | "FCALL" | "FCALL_RO" => {
                let is_write = !matches!(row.name, "EVAL_RO" | "EVALSHA_RO" | "FCALL_RO");
                if let Some(keys) = extract_script_keys(args) {
                    if !keys.is_empty() {
                        let slot = self.check_keys(
                            engine,
                            &keys,
                            is_write,
                            false,
                            client_readonly,
                            client_asking,
                        )?;
                        return Ok(Some(slot));
                    }
                }
                return Ok(None);
            }
            _ => {}
        }
        if row.key_specs.is_empty() {
            return Ok(None);
        }
        let is_write = !command::has_flag(row, "readonly");
        let is_restore_asking = row.name == "RESTORE-ASKING";
        if !row.movable_keys && row.first_key > 0 && row.first_key == row.last_key {
            if let Some(key) = args.get(row.first_key as usize) {
                let slot = key_hash_slot(key);
                self.check_slot_for_keys(
                    engine,
                    slot,
                    &[key],
                    is_write,
                    is_restore_asking,
                    client_readonly,
                    client_asking,
                )?;
                return Ok(Some(slot));
            }
            return Ok(None);
        }
        let Ok(keys) = command::keys(row, args) else {
            return Ok(None);
        };
        if keys.is_empty() {
            return Ok(None);
        }
        let slot = self.check_keys(
            engine,
            &keys,
            is_write,
            is_restore_asking,
            client_readonly,
            client_asking,
        )?;
        Ok(Some(slot))
    }

    // -----------------------------------------------------------------------
    // Cluster Bus Frame Handling
    // -----------------------------------------------------------------------

    /// Build a bus packet describing `myself` and our gossip table.
    fn build_packet(&self, msg_type: u8, engine: Option<&Engine>) -> Vec<u8> {
        let repl_offset = engine.map_or(0, |e| e.replication().master_offset());
        let st = self.state.read();
        let me = st.me();
        let mut flags = match me.role {
            NodeRole::Master => WIRE_FLAG_MASTER,
            NodeRole::Replica(_) => WIRE_FLAG_REPLICA,
        };
        if me.pfail {
            flags |= WIRE_FLAG_PFAIL;
        }
        if me.fail {
            flags |= WIRE_FLAG_FAIL;
        }
        let mut payload = Vec::with_capacity(2560);
        write_fixed_40(&mut payload, &me.id);
        write_fixed_40(&mut payload, &me.shard_id);
        write_str(&mut payload, &me.ip);
        payload.extend_from_slice(&me.port.to_be_bytes());
        payload.extend_from_slice(&me.bus_port.to_be_bytes());
        payload.extend_from_slice(&st.current_epoch.to_be_bytes());
        payload.extend_from_slice(&me.config_epoch.to_be_bytes());
        payload.extend_from_slice(&flags.to_be_bytes());
        write_str(&mut payload, me.master_id().unwrap_or(""));
        payload.extend_from_slice(&repl_offset.to_be_bytes());
        payload.extend_from_slice(&me.slots.to_bytes());

        // Gossip entries: include all non-self, non-handshake nodes.
        let gossip: Vec<&ClusterNode> = st
            .nodes
            .values()
            .filter(|n| n.id != st.my_id && !n.handshake)
            .collect();
        payload.extend_from_slice(&(gossip.len() as u16).to_be_bytes());
        for g in gossip {
            write_fixed_40(&mut payload, &g.id);
            write_fixed_40(&mut payload, &g.shard_id);
            write_str(&mut payload, &g.ip);
            payload.extend_from_slice(&g.port.to_be_bytes());
            payload.extend_from_slice(&g.bus_port.to_be_bytes());
            let mut gf = match g.role {
                NodeRole::Master => WIRE_FLAG_MASTER,
                NodeRole::Replica(_) => WIRE_FLAG_REPLICA,
            };
            if g.pfail {
                gf |= WIRE_FLAG_PFAIL;
            }
            if g.fail {
                gf |= WIRE_FLAG_FAIL;
            }
            payload.extend_from_slice(&gf.to_be_bytes());
            write_str(&mut payload, g.master_id().unwrap_or(""));
            payload.extend_from_slice(&g.config_epoch.to_be_bytes());
            let ranges = g.slots.ranges();
            payload.extend_from_slice(&(ranges.len() as u16).to_be_bytes());
            for (s, e) in ranges {
                payload.extend_from_slice(&s.to_be_bytes());
                payload.extend_from_slice(&e.to_be_bytes());
            }
        }
        frame_packet(msg_type, &payload)
    }

    fn build_fail_packet(&self, failed_node_id: &str) -> Vec<u8> {
        let my_id = self.my_id();
        let mut payload = Vec::with_capacity(80);
        write_fixed_40(&mut payload, &my_id);
        write_fixed_40(&mut payload, failed_node_id);
        frame_packet(MSG_FAIL, &payload)
    }

    fn build_auth_request_packet(
        sender_id: &str,
        master_id: &str,
        request_epoch: u64,
        config_epoch: u64,
        repl_offset: u64,
        claimed_slots: &SlotBitmap,
    ) -> Vec<u8> {
        let mut payload = Vec::with_capacity(40 + 40 + 8 + 8 + 8 + 2048);
        write_fixed_40(&mut payload, sender_id);
        write_fixed_40(&mut payload, master_id);
        payload.extend_from_slice(&request_epoch.to_be_bytes());
        payload.extend_from_slice(&config_epoch.to_be_bytes());
        payload.extend_from_slice(&repl_offset.to_be_bytes());
        payload.extend_from_slice(&claimed_slots.to_bytes());
        frame_packet(MSG_FAILOVER_AUTH_REQUEST, &payload)
    }

    fn build_auth_ack_packet(
        voter_id: &str,
        candidate_id: &str,
        claimed_epoch: u64,
        current_epoch: u64,
    ) -> Vec<u8> {
        let mut payload = Vec::with_capacity(40 + 40 + 8 + 8);
        write_fixed_40(&mut payload, voter_id);
        write_fixed_40(&mut payload, candidate_id);
        payload.extend_from_slice(&claimed_epoch.to_be_bytes());
        payload.extend_from_slice(&current_epoch.to_be_bytes());
        frame_packet(MSG_FAILOVER_AUTH_ACK, &payload)
    }

    fn build_publish_packet(
        &self,
        msg_type: u8,
        channel: &[u8],
        message: &[u8],
    ) -> Option<Vec<u8>> {
        let ch_len = u32::try_from(channel.len()).ok()?;
        let msg_len = u32::try_from(message.len()).ok()?;
        let payload_len = 40usize
            .checked_add(4)?
            .checked_add(channel.len())?
            .checked_add(4)?
            .checked_add(message.len())?;
        if payload_len > BUS_MAX_PUBLISH_FRAME_LEN {
            return None;
        }
        let my_id = self.my_id();
        let mut payload = Vec::with_capacity(payload_len);
        write_fixed_40(&mut payload, &my_id);
        payload.extend_from_slice(&ch_len.to_be_bytes());
        payload.extend_from_slice(channel);
        payload.extend_from_slice(&msg_len.to_be_bytes());
        payload.extend_from_slice(message);
        Some(frame_packet(msg_type, &payload))
    }

    /// Process a received cluster bus message. Returns newly discovered peers
    /// to immediately `MEET` (if any) and sender's node ID.
    fn handle_packet(
        &self,
        msg_type: u8,
        payload: &[u8],
        peer_ip: &str,
    ) -> Option<(String, Vec<PeerEndpoint>)> {
        if msg_type == MSG_FAIL {
            let mut cur = payload;
            let reporter = read_fixed_40(&mut cur)?;
            let failed = read_fixed_40(&mut cur)?;
            let timeout_ms = self.node_timeout_ms();
            let mut st = self.state_write();
            st.stats.fail_received += 1;
            if failed != st.my_id {
                if let Some(node) = st.nodes.get_mut(&failed) {
                    if !has_fresh_pong(node, timeout_ms) {
                        node.fail = true;
                        node.pfail = false;
                        node.fail_reports.insert(reporter.clone(), now_ms());
                    }
                }
            }
            return Some((reporter, Vec::new()));
        }

        if msg_type == MSG_FAILOVER_AUTH_REQUEST {
            let mut cur = payload;
            let sender_id = read_fixed_40(&mut cur)?;
            let master_id = read_fixed_40(&mut cur)?;
            let req_epoch = read_u64(&mut cur)?;
            let _cand_config_epoch = read_u64(&mut cur)?;
            let cand_offset = read_u64(&mut cur)?;
            let _slot_bytes: &[u8; 2048] = read_bytes(&mut cur, 2048)?.try_into().ok()?;
            if !cur.is_empty() {
                return None;
            }
            let timeout_ms = self.node_timeout_ms();
            let mut ack_target: Option<(String, u16, Vec<u8>)> = None;
            let mut should_save = false;
            {
                let mut st = self.state_write();
                st.stats.auth_req_received += 1;
                if sender_id == st.my_id {
                    return None;
                }
                st.prune_blacklist();
                if st.is_blacklisted(&sender_id) {
                    return None;
                }
                if let Some(cand) = st.nodes.get_mut(&sender_id) {
                    cand.repl_offset = cand.repl_offset.max(cand_offset);
                }
                if req_epoch > st.current_epoch {
                    st.current_epoch = req_epoch;
                    should_save = true;
                }
                let can_vote = st.me().is_master()
                    && !st.me().slots.is_empty()
                    && req_epoch > st.last_vote_epoch
                    && st.nodes.get(&master_id).is_some_and(|m| {
                        m.is_master() && !m.slots.is_empty() && (m.fail || m.pfail)
                    })
                    && st
                        .last_vote_for_master
                        .get(&master_id)
                        .is_none_or(|t| t.elapsed() >= Duration::from_millis(timeout_ms));
                if can_vote {
                    if let Some((cand_ip, cand_bus_port)) = st
                        .nodes
                        .get(&sender_id)
                        .filter(|c| c.bus_port != 0)
                        .map(|c| {
                            let ip = if c.ip.is_empty() || c.ip == "0.0.0.0" {
                                peer_ip.to_string()
                            } else {
                                c.ip.clone()
                            };
                            (ip, c.bus_port)
                        })
                    {
                        st.last_vote_epoch = req_epoch;
                        st.last_vote_for_master.insert(master_id, Instant::now());
                        let frame = Self::build_auth_ack_packet(
                            &st.my_id,
                            &sender_id,
                            req_epoch,
                            st.current_epoch,
                        );
                        ack_target = Some((cand_ip, cand_bus_port, frame));
                        should_save = true;
                    }
                }
            }
            if should_save {
                let _ = self.save_config();
            }
            if let Some((ip, bus_port, frame)) = ack_target {
                self.send_auth_ack(ip, bus_port, frame);
            }
            return Some((sender_id, Vec::new()));
        }

        if msg_type == MSG_FAILOVER_AUTH_ACK {
            let mut cur = payload;
            let voter_id = read_fixed_40(&mut cur)?;
            let candidate_id = read_fixed_40(&mut cur)?;
            let claimed_epoch = read_u64(&mut cur)?;
            let voter_current_epoch = read_u64(&mut cur)?;
            if !cur.is_empty() {
                return None;
            }
            let mut promoted = false;
            {
                let mut st = self.state_write();
                st.stats.auth_ack_received += 1;
                if voter_id == st.my_id {
                    return None;
                }
                st.prune_blacklist();
                if st.is_blacklisted(&voter_id) {
                    return None;
                }
                if voter_current_epoch > st.current_epoch {
                    st.current_epoch = voter_current_epoch;
                }
                let my_id = st.my_id.clone();
                let master_id = st.me().master_id().map(str::to_string);
                let valid_voter = st
                    .nodes
                    .get(&voter_id)
                    .is_some_and(|v| v.is_master() && !v.slots.is_empty());
                if candidate_id == my_id
                    && st.failover_auth_sent
                    && claimed_epoch == st.failover_auth_epoch
                    && valid_voter
                {
                    if let Some(master_id) = master_id {
                        st.failover_voters.insert(voter_id.clone());
                        let quorum = (st.cluster_size() / 2) + 1;
                        if st.failover_voters.len() >= quorum {
                            let master_slots = st
                                .nodes
                                .get(&master_id)
                                .map(|m| m.slots)
                                .unwrap_or_default();
                            if !master_slots.is_empty() {
                                let win_epoch = st.failover_auth_epoch.max(st.current_epoch);
                                st.current_epoch = win_epoch;
                                st.failover_auth_sent = false;
                                st.failover_auth_time = None;
                                st.failover_voters.clear();

                                if let Some(old_master) = st.nodes.get_mut(&master_id) {
                                    old_master.slots.clear_all();
                                    old_master.role = NodeRole::Replica(my_id.clone());
                                }
                                {
                                    let me = st.me_mut();
                                    me.role = NodeRole::Master;
                                    me.config_epoch = win_epoch;
                                }
                                for (start, end) in master_slots.ranges() {
                                    for s in start..=end {
                                        st.set_slot_owner(s, &my_id);
                                    }
                                }
                                st.migrating.retain(|_, target| target != &master_id);
                                st.importing.retain(|_, source| source != &master_id);
                                promoted = true;
                            }
                        }
                    }
                }
            }
            if promoted {
                if let Some(eng) = self.engine.lock().as_ref().and_then(Weak::upgrade) {
                    if eng.replication().is_replica() {
                        eng.replication().promote_to_master();
                    }
                }
                let _ = self.save_config();
                self.broadcast_update();
            }
            return Some((voter_id, Vec::new()));
        }

        if matches!(msg_type, MSG_PUBLISH | MSG_SPUBLISH) {
            let mut cur = payload;
            let sender_id = read_fixed_40(&mut cur)?;
            let ch_len = read_u32(&mut cur)? as usize;
            let channel_bytes = read_bytes(&mut cur, ch_len)?;
            let msg_len = read_u32(&mut cur)? as usize;
            let message_bytes = read_bytes(&mut cur, msg_len)?;
            if !cur.is_empty() {
                return None;
            }
            {
                let mut st = self.state.write();
                if sender_id == st.my_id {
                    return None;
                }
                st.prune_blacklist();
                if st.is_blacklisted(&sender_id) {
                    return None;
                }
                if msg_type == MSG_SPUBLISH {
                    st.stats.spublish_received += 1;
                } else {
                    st.stats.publish_received += 1;
                }
            }
            let hub = self.hub.lock().as_ref().and_then(Weak::upgrade);
            if let Some(hub) = hub {
                let channel = Bytes::copy_from_slice(channel_bytes);
                let message = Bytes::copy_from_slice(message_bytes);
                if msg_type == MSG_SPUBLISH {
                    hub.publish_shard(&channel, &message);
                } else {
                    hub.publish(&channel, &message);
                }
            }
            return Some((sender_id, Vec::new()));
        }

        let pkt = decode_packet(payload)?;
        let sender_ip = if pkt.ip.is_empty() || pkt.ip == "0.0.0.0" {
            peer_ip.to_string()
        } else {
            pkt.ip
        };

        let mut new_peers_to_meet = Vec::new();
        let mut topology_changed = false;
        let mut demote_to: Option<(String, u16)> = None;
        let now = now_ms();

        {
            let mut st = self.state_write();
            match msg_type {
                MSG_MEET => st.stats.meet_received += 1,
                MSG_PING => st.stats.ping_received += 1,
                MSG_PONG => st.stats.pong_received += 1,
                MSG_UPDATE => st.stats.update_received += 1,
                _ => {}
            }
            if pkt.sender_id == st.my_id {
                return None;
            }
            st.prune_blacklist();
            if st.is_blacklisted(&pkt.sender_id) {
                return None;
            }

            if pkt.current_epoch > st.current_epoch {
                st.current_epoch = pkt.current_epoch;
            }

            // Remove any temporary handshake node matching this (ip, port) or bus_port.
            let handshake_ids: Vec<String> = st
                .nodes
                .iter()
                .filter(|(_, n)| {
                    n.handshake
                        && n.ip == sender_ip
                        && (n.port == pkt.port || n.bus_port == pkt.bus_port)
                })
                .map(|(k, _)| k.clone())
                .collect();
            for hid in handshake_ids {
                for s in 0..NUM_SLOTS as u16 {
                    if st.slot_owners[usize::from(s)].as_deref() == Some(hid.as_str()) {
                        st.clear_slot_owner(s);
                    }
                }
                st.nodes.remove(&hid);
                topology_changed = true;
            }

            let sender_role = if pkt.flags & WIRE_FLAG_REPLICA != 0 && !pkt.master_id.is_empty() {
                NodeRole::Replica(pkt.master_id.clone())
            } else {
                NodeRole::Master
            };

            let known = st.nodes.contains_key(&pkt.sender_id);
            if !known {
                topology_changed = true;
                st.nodes.insert(
                    pkt.sender_id.clone(),
                    ClusterNode {
                        id: pkt.sender_id.clone(),
                        shard_id: pkt.shard_id.clone(),
                        ip: sender_ip.clone(),
                        port: pkt.port,
                        bus_port: pkt.bus_port,
                        role: sender_role.clone(),
                        config_epoch: pkt.config_epoch,
                        slots: SlotBitmap::default(),
                        link_state: LinkState::Connected,
                        pfail: false,
                        fail: false,
                        handshake: false,
                        noaddr: false,
                        fail_reports: HashMap::new(),
                        ping_sent: 0,
                        pong_received: now,
                        last_pong: Instant::now(),
                        repl_offset: pkt.repl_offset,
                    },
                );
                new_peers_to_meet.push((sender_ip.clone(), pkt.port, pkt.bus_port));
            } else if let Some(node) = st.nodes.get_mut(&pkt.sender_id) {
                if node.ip != sender_ip
                    || node.port != pkt.port
                    || node.bus_port != pkt.bus_port
                    || node.role != sender_role
                    || node.config_epoch != pkt.config_epoch
                {
                    topology_changed = true;
                }
                node.shard_id = pkt.shard_id.clone();
                node.ip = sender_ip.clone();
                node.port = pkt.port;
                node.bus_port = pkt.bus_port;
                node.role = sender_role.clone();
                node.config_epoch = node.config_epoch.max(pkt.config_epoch);
                node.handshake = false;
                node.repl_offset = pkt.repl_offset;
                // Only MSG_PONG proves round-trip reachability; one-way inbound
                // MSG_PING / MSG_MEET / MSG_UPDATE must not mask half-duplex
                // asymmetric blackholes.
                if msg_type == MSG_PONG {
                    node.link_state = LinkState::Connected;
                    node.pfail = false;
                    node.fail = false;
                    node.fail_reports.clear();
                    node.ping_sent = 0;
                    node.pong_received = now;
                    node.last_pong = Instant::now();
                }
            }

            // Reconcile sender's slot bitmap.
            if matches!(sender_role, NodeRole::Master) {
                let mut my_slots_overtaken = false;
                let mut overtaken_owners: HashSet<String> = HashSet::new();
                let my_id = st.my_id.clone();
                let my_was_master = st.me().is_master();
                let my_had_slots = !st.me().slots.is_empty();

                // First clear slots that previously belonged to sender but are
                // no longer in sender's bitmap.
                for s in 0..NUM_SLOTS as u16 {
                    if st.slot_owners[usize::from(s)].as_deref() == Some(pkt.sender_id.as_str())
                        && !pkt.slots.contains(s)
                    {
                        st.clear_slot_owner(s);
                        topology_changed = true;
                    }
                }
                // Then apply slots claimed by sender.
                for (start, end) in pkt.slots.ranges() {
                    for s in start..=end {
                        let cur_owner = st.slot_owners[usize::from(s)].clone();
                        match cur_owner {
                            None => {
                                st.set_slot_owner(s, &pkt.sender_id);
                                topology_changed = true;
                            }
                            Some(ref old_id) if old_id == &pkt.sender_id => {}
                            Some(ref old_id) => {
                                let old_epoch =
                                    st.nodes.get(old_id).map_or(0, |n| n.config_epoch);
                                if pkt.config_epoch > old_epoch {
                                    if old_id == &my_id {
                                        my_slots_overtaken = true;
                                    }
                                    overtaken_owners.insert(old_id.clone());
                                    st.set_slot_owner(s, &pkt.sender_id);
                                    topology_changed = true;
                                }
                            }
                        }
                    }
                }

                // If a promoted replica took over all of our slots with a higher
                // configEpoch, demote ourselves to replicate the new primary.
                if my_slots_overtaken && my_was_master && my_had_slots && st.me().slots.is_empty() {
                    let sender_shard = pkt.shard_id.clone();
                    let me = st.me_mut();
                    me.role = NodeRole::Replica(pkt.sender_id.clone());
                    me.shard_id = sender_shard;
                    st.my_shard_id = me.shard_id.clone();
                    demote_to = Some((sender_ip.clone(), pkt.port));
                    topology_changed = true;
                } else if let NodeRole::Replica(cur_master_id) = st.me().role.clone() {
                    // Sibling replica auto-repointing: if a sibling took over all
                    // slots of our current master with a higher configEpoch, switch
                    // replication over to the newly promoted primary automatically.
                    if cur_master_id != pkt.sender_id
                        && overtaken_owners.contains(&cur_master_id)
                        && st
                            .nodes
                            .get(&cur_master_id)
                            .is_none_or(|m| m.slots.is_empty())
                    {
                        let sender_shard = pkt.shard_id.clone();
                        let me = st.me_mut();
                        me.role = NodeRole::Replica(pkt.sender_id.clone());
                        me.shard_id = sender_shard;
                        st.my_shard_id = me.shard_id.clone();
                        st.failover_auth_time = None;
                        st.failover_auth_sent = false;
                        st.failover_voters.clear();
                        demote_to = Some((sender_ip.clone(), pkt.port));
                        topology_changed = true;
                    }
                }
            } else {
                // Sender is now a replica: clear any slots it previously owned.
                for s in 0..NUM_SLOTS as u16 {
                    if st.slot_owners[usize::from(s)].as_deref() == Some(pkt.sender_id.as_str()) {
                        st.clear_slot_owner(s);
                        topology_changed = true;
                    }
                }
            }

            // Process gossip entries.
            for g in pkt.gossip {
                if g.id == st.my_id || st.is_blacklisted(&g.id) {
                    continue;
                }
                if !st.nodes.contains_key(&g.id) {
                    // Learn about peer via gossip and initiate MEET.
                    let g_role = if g.flags & WIRE_FLAG_REPLICA != 0 && !g.master_id.is_empty() {
                        NodeRole::Replica(g.master_id.clone())
                    } else {
                        NodeRole::Master
                    };
                    let mut g_bitmap = SlotBitmap::default();
                    for &(s, e) in &g.slot_ranges {
                        for slot in s..=e.min((NUM_SLOTS - 1) as u16) {
                            g_bitmap.set(slot);
                        }
                    }
                    st.nodes.insert(
                        g.id.clone(),
                        ClusterNode {
                            id: g.id.clone(),
                            shard_id: g.shard_id.clone(),
                            ip: g.ip.clone(),
                            port: g.port,
                            bus_port: g.bus_port,
                            role: g_role.clone(),
                            config_epoch: g.config_epoch,
                            slots: SlotBitmap::default(),
                            link_state: LinkState::Disconnected,
                            pfail: g.flags & WIRE_FLAG_PFAIL != 0,
                            fail: g.flags & WIRE_FLAG_FAIL != 0,
                            handshake: false,
                            noaddr: false,
                            fail_reports: HashMap::new(),
                            ping_sent: 0,
                            pong_received: 0,
                            last_pong: Instant::now(),
                            repl_offset: 0,
                        },
                    );
                    if matches!(g_role, NodeRole::Master) {
                        for &(s, e) in &g.slot_ranges {
                            for slot in s..=e.min((NUM_SLOTS - 1) as u16) {
                                if st.slot_owners[usize::from(slot)].is_none() {
                                    st.set_slot_owner(slot, &g.id);
                                }
                            }
                        }
                    }
                    new_peers_to_meet.push((g.ip, g.port, g.bus_port));
                    topology_changed = true;
                } else {
                    // Record PFAIL / FAIL reports from this sender.
                    let reported_pfail = g.flags & (WIRE_FLAG_PFAIL | WIRE_FLAG_FAIL) != 0;
                    let sender_is_master = matches!(sender_role, NodeRole::Master);
                    if reported_pfail && sender_is_master {
                        if let Some(target) = st.nodes.get_mut(&g.id) {
                            target.fail_reports.insert(pkt.sender_id.clone(), now);
                        }
                    } else if let Some(target) = st.nodes.get_mut(&g.id) {
                        target.fail_reports.remove(&pkt.sender_id);
                    }
                    if g.flags & WIRE_FLAG_FAIL != 0 {
                        let timeout_ms = self.node_timeout_ms();
                        if let Some(target) = st.nodes.get_mut(&g.id) {
                            if !has_fresh_pong(target, timeout_ms) {
                                target.fail = true;
                                target.pfail = false;
                            }
                        }
                    }
                }
            }
        }

        if let Some((host, port)) = demote_to {
            if let Some(eng) = self.engine.lock().as_ref().and_then(Weak::upgrade) {
                eng.replication().set_replicaof(host, port);
            }
        }
        if topology_changed {
            let _ = self.save_config();
        }
        Some((pkt.sender_id, new_peers_to_meet))
    }

    /// Periodic failure-detection check run on each cron tick.
    fn check_timeouts(&self) -> Vec<String> {
        let timeout_ms = self.node_timeout_ms();
        let timeout = Duration::from_millis(timeout_ms);
        let report_window = timeout_ms.saturating_mul(2);
        let now = now_ms();
        let mut newly_failed = Vec::new();
        let mut st = self.state_write();
        let master_count = st.master_count();
        let quorum = (master_count / 2) + 1;
        let my_id = st.my_id.clone();

        for node in st.nodes.values_mut() {
            if node.id == my_id || node.handshake {
                continue;
            }
            node.fail_reports
                .retain(|_, &mut ts| now.saturating_sub(ts) <= report_window);
            if node.ping_sent > 0 && node.last_pong.elapsed() > timeout {
                node.pfail = true;
            }
            if node.pfail && !node.fail {
                let votes = 1 + node.fail_reports.len();
                if votes >= quorum {
                    node.fail = true;
                    node.pfail = false;
                    newly_failed.push(node.id.clone());
                }
            }
        }
        newly_failed
    }

    /// Autonomous replica failover election driven from the cluster bus cron.
    /// When our master enters `FAIL` with assigned slots, rank replicas by
    /// replication offset (highest first) so the most up-to-date replica
    /// requests `MSG_FAILOVER_AUTH_REQUEST` quorum votes from slot-owning
    /// primaries first.
    fn tick_replica_failover(&self, engine: &Engine) {
        let timeout_ms = self.node_timeout_ms();
        let my_offset = engine.replication().master_offset();
        let mut req_frame: Option<Vec<u8>> = None;
        let mut should_save = false;

        {
            let mut st = self.state_write();
            if self.replica_no_failover() {
                st.failover_auth_time = None;
                st.failover_auth_sent = false;
                st.failover_voters.clear();
                return;
            }
            let Some(master_id) = st.me().master_id().map(str::to_string) else {
                st.failover_auth_time = None;
                st.failover_auth_sent = false;
                st.failover_voters.clear();
                return;
            };
            st.me_mut().repl_offset = my_offset;

            let Some(master_slots) = st
                .nodes
                .get(&master_id)
                .filter(|m| m.is_master() && m.fail && !m.slots.is_empty())
                .map(|m| m.slots)
            else {
                st.failover_auth_time = None;
                st.failover_auth_sent = false;
                st.failover_voters.clear();
                return;
            };

            let my_id = st.my_id.clone();
            let rank = st
                .nodes
                .values()
                .filter(|n| {
                    n.id != my_id
                        && !n.handshake
                        && !n.fail
                        && n.master_id() == Some(master_id.as_str())
                        && (n.repl_offset > my_offset
                            || (n.repl_offset == my_offset && n.id < my_id))
                })
                .count();

            let election_timeout = Duration::from_millis((timeout_ms * 2).clamp(800, 10_000));
            match st.failover_auth_time {
                None => {
                    let delay_ms = (timeout_ms / 2).clamp(150, 500)
                        + u64::from(rand::random::<u8>() % 120)
                        + (rank as u64) * timeout_ms.clamp(350, 1000);
                    st.failover_auth_time =
                        Some(Instant::now() + Duration::from_millis(delay_ms));
                    st.failover_auth_sent = false;
                    st.failover_voters.clear();
                }
                Some(auth_time) if !st.failover_auth_sent => {
                    if Instant::now() >= auth_time {
                        st.current_epoch += 1;
                        let req_epoch = st.current_epoch;
                        let config_epoch = st.me().config_epoch;
                        st.failover_auth_epoch = req_epoch;
                        st.failover_auth_sent = true;
                        st.failover_voters.clear();
                        st.failover_auth_time = Some(Instant::now());
                        req_frame = Some(Self::build_auth_request_packet(
                            &my_id,
                            &master_id,
                            req_epoch,
                            config_epoch,
                            my_offset,
                            &master_slots,
                        ));
                        should_save = true;
                    }
                }
                Some(sent_at) => {
                    if sent_at.elapsed() >= election_timeout {
                        st.failover_auth_time = None;
                        st.failover_auth_sent = false;
                        st.failover_voters.clear();
                    }
                }
            }
        }

        if should_save {
            let _ = self.save_config();
        }
        if let Some(frame) = req_frame {
            self.broadcast_auth_request(frame);
        }
    }

    fn note_sent(&self, msg_type: u8) {
        let mut st = self.state.write();
        match msg_type {
            MSG_MEET => st.stats.meet_sent += 1,
            MSG_PING => st.stats.ping_sent += 1,
            MSG_PONG => st.stats.pong_sent += 1,
            MSG_FAIL => st.stats.fail_sent += 1,
            MSG_UPDATE => st.stats.update_sent += 1,
            MSG_PUBLISH => st.stats.publish_sent += 1,
            MSG_SPUBLISH => st.stats.spublish_sent += 1,
            MSG_FAILOVER_AUTH_REQUEST => st.stats.auth_req_sent += 1,
            MSG_FAILOVER_AUTH_ACK => st.stats.auth_ack_sent += 1,
            _ => {}
        }
    }

    pub fn sync_active_links(&self, count: usize) {
        self.active_links.store(count, Ordering::Relaxed);
    }

    fn record_link(&self, node_id: &str, outbound: bool) {
        let mut st = self.state.write();
        let key = (node_id.to_string(), outbound);
        st.links.insert(
            key,
            BusLinkInfo {
                direction: if outbound { "to" } else { "from" },
                node_id: node_id.to_string(),
                create_time_ms: now_ms(),
                events: if outbound { "rw" } else { "r" },
                send_buffer_allocated: 4096,
                send_buffer_used: 0,
            },
        );
        self.active_links.store(st.links.len(), Ordering::Relaxed);
    }

    fn remove_link(&self, node_id: &str, outbound: bool) {
        let mut st = self.state.write();
        if st.links.remove(&(node_id.to_string(), outbound)).is_some() {
            self.active_links.store(st.links.len(), Ordering::Relaxed);
        }
    }
}

fn has_fresh_pong(node: &ClusterNode, timeout_ms: u64) -> bool {
    node.link_state == LinkState::Connected
        && node.ping_sent == 0
        && node.pong_received > 0
        && node.last_pong.elapsed() < Duration::from_millis((timeout_ms / 2).max(50))
}

fn moved_error(st: &ClusterState, slot: u16, owner_id: &str) -> Resp {
    if let Some(node) = st.nodes.get(owner_id) {
        Resp::error(format!("MOVED {slot} {}:{}", node.ip, node.port))
    } else {
        Resp::error("CLUSTERDOWN Hash slot not served")
    }
}

/// Extract declared `KEYS` from `EVAL`/`EVALSHA`/`FCALL` (+ `_RO`) arguments.
pub fn extract_script_keys(args: &[Bytes]) -> Option<Vec<&Bytes>> {
    if args.len() < 3 {
        return None;
    }
    let numkeys = crate::engine::parse_i64(&args[2])?;
    if numkeys <= 0 {
        return Some(Vec::new());
    }
    let numkeys = usize::try_from(numkeys).ok()?;
    if 3 + numkeys > args.len() {
        return None;
    }
    Some(args[3..3 + numkeys].iter().collect())
}

// ---------------------------------------------------------------------------
// Cluster Bus Wire Serialization
// ---------------------------------------------------------------------------

struct DecodedGossip {
    id: String,
    shard_id: String,
    ip: String,
    port: u16,
    bus_port: u16,
    flags: u16,
    master_id: String,
    config_epoch: u64,
    slot_ranges: Vec<(u16, u16)>,
}

struct DecodedPacket {
    sender_id: String,
    shard_id: String,
    ip: String,
    port: u16,
    bus_port: u16,
    current_epoch: u64,
    config_epoch: u64,
    flags: u16,
    master_id: String,
    repl_offset: u64,
    slots: SlotBitmap,
    gossip: Vec<DecodedGossip>,
}

fn frame_packet(msg_type: u8, payload: &[u8]) -> Vec<u8> {
    let mut buf = Vec::with_capacity(10 + payload.len());
    buf.extend_from_slice(BUS_MAGIC);
    buf.push(BUS_VERSION);
    buf.push(msg_type);
    buf.extend_from_slice(&(payload.len() as u32).to_be_bytes());
    buf.extend_from_slice(payload);
    buf
}

fn write_fixed_40(out: &mut Vec<u8>, id: &str) {
    let mut buf = [b'0'; 40];
    let bytes = id.as_bytes();
    let len = bytes.len().min(40);
    buf[..len].copy_from_slice(&bytes[..len]);
    out.extend_from_slice(&buf);
}

fn write_str(out: &mut Vec<u8>, s: &str) {
    let b = s.as_bytes();
    let len = b.len().min(u16::MAX as usize);
    out.extend_from_slice(&(len as u16).to_be_bytes());
    out.extend_from_slice(&b[..len]);
}

fn read_bytes<'a>(cur: &mut &'a [u8], n: usize) -> Option<&'a [u8]> {
    if cur.len() < n {
        return None;
    }
    let (head, tail) = cur.split_at(n);
    *cur = tail;
    Some(head)
}

fn read_u16(cur: &mut &[u8]) -> Option<u16> {
    let b: [u8; 2] = read_bytes(cur, 2)?.try_into().ok()?;
    Some(u16::from_be_bytes(b))
}

fn read_u32(cur: &mut &[u8]) -> Option<u32> {
    let b: [u8; 4] = read_bytes(cur, 4)?.try_into().ok()?;
    Some(u32::from_be_bytes(b))
}

fn read_u64(cur: &mut &[u8]) -> Option<u64> {
    let b: [u8; 8] = read_bytes(cur, 8)?.try_into().ok()?;
    Some(u64::from_be_bytes(b))
}

fn read_fixed_40(cur: &mut &[u8]) -> Option<String> {
    let b = read_bytes(cur, 40)?;
    Some(String::from_utf8_lossy(b).into_owned())
}

fn read_str(cur: &mut &[u8]) -> Option<String> {
    let len = usize::from(read_u16(cur)?);
    let b = read_bytes(cur, len)?;
    Some(String::from_utf8_lossy(b).into_owned())
}

fn decode_packet(mut cur: &[u8]) -> Option<DecodedPacket> {
    let sender_id = read_fixed_40(&mut cur)?;
    let shard_id = read_fixed_40(&mut cur)?;
    let ip = read_str(&mut cur)?;
    let port = read_u16(&mut cur)?;
    let bus_port = read_u16(&mut cur)?;
    let current_epoch = read_u64(&mut cur)?;
    let config_epoch = read_u64(&mut cur)?;
    let flags = read_u16(&mut cur)?;
    let master_id = read_str(&mut cur)?;
    let repl_offset = read_u64(&mut cur)?;
    let slot_bytes: &[u8; 2048] = read_bytes(&mut cur, 2048)?.try_into().ok()?;
    let slots = SlotBitmap::from_bytes(slot_bytes);
    let gossip_count = usize::from(read_u16(&mut cur)?);
    let mut gossip = Vec::with_capacity(gossip_count.min(256));
    for _ in 0..gossip_count {
        let id = read_fixed_40(&mut cur)?;
        let g_shard = read_fixed_40(&mut cur)?;
        let g_ip = read_str(&mut cur)?;
        let g_port = read_u16(&mut cur)?;
        let g_bus = read_u16(&mut cur)?;
        let g_flags = read_u16(&mut cur)?;
        let g_master = read_str(&mut cur)?;
        let g_epoch = read_u64(&mut cur)?;
        let range_count = usize::from(read_u16(&mut cur)?);
        let mut slot_ranges = Vec::with_capacity(range_count.min(256));
        for _ in 0..range_count {
            let s = read_u16(&mut cur)?;
            let e = read_u16(&mut cur)?;
            slot_ranges.push((s, e));
        }
        gossip.push(DecodedGossip {
            id,
            shard_id: g_shard,
            ip: g_ip,
            port: g_port,
            bus_port: g_bus,
            flags: g_flags,
            master_id: g_master,
            config_epoch: g_epoch,
            slot_ranges,
        });
    }
    Some(DecodedPacket {
        sender_id,
        shard_id,
        ip,
        port,
        bus_port,
        current_epoch,
        config_epoch,
        flags,
        master_id,
        repl_offset,
        slots,
        gossip,
    })
}

async fn read_frame(stream: &mut TcpStream) -> io::Result<Option<(u8, Vec<u8>)>> {
    let mut hdr = [0u8; 10];
    match stream.read_exact(&mut hdr).await {
        Ok(_) => {}
        Err(e) if e.kind() == io::ErrorKind::UnexpectedEof => return Ok(None),
        Err(e) => return Err(e),
    }
    if &hdr[0..4] != BUS_MAGIC || hdr[4] != BUS_VERSION {
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            "invalid cluster bus frame header",
        ));
    }
    let msg_type = hdr[5];
    let len = u32::from_be_bytes([hdr[6], hdr[7], hdr[8], hdr[9]]) as usize;
    let max_len = if matches!(msg_type, MSG_PUBLISH | MSG_SPUBLISH) {
        BUS_MAX_PUBLISH_FRAME_LEN
    } else {
        BUS_MAX_FRAME_LEN
    };
    if len > max_len {
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            "cluster bus frame too large",
        ));
    }
    let mut payload = vec![0u8; len];
    if len > 0 {
        stream.read_exact(&mut payload).await?;
    }
    Ok(Some((msg_type, payload)))
}

// ---------------------------------------------------------------------------
// Cluster Bus TCP Runtime (Listener + Heartbeat Cron)
// ---------------------------------------------------------------------------

/// Bind the cluster bus TCP listener according to `ClusterConfig` and the
/// server's actual client TCP port.
pub async fn bind_bus_listener(
    bind: &str,
    client_port: u16,
    explicit_client_port: bool,
    config: &ClusterConfig,
) -> io::Result<TcpListener> {
    let target_port = match config.cluster_port {
        Some(p) => p,
        None if !explicit_client_port && client_port > u16::MAX - CLUSTER_BUS_PORT_OFFSET => 0,
        None => client_port.checked_add(CLUSTER_BUS_PORT_OFFSET).ok_or_else(|| {
            io::Error::new(
                io::ErrorKind::InvalidInput,
                format!(
                    "client port {client_port} + {CLUSTER_BUS_PORT_OFFSET} exceeds 65535; pass --cluster-port"
                ),
            )
        })?,
    };
    TcpListener::bind((bind, target_port)).await
}

/// Start the TCP cluster bus listener and periodic heartbeat/gossip task.
/// Exits promptly when `stop_rx` transitions to `true`.
pub fn spawn_bus(
    engine: Arc<Engine>,
    listener: TcpListener,
    stop_rx: watch::Receiver<bool>,
) -> tokio::task::JoinHandle<()> {
    let (tx, mut rx) = mpsc::unbounded_channel::<BusCommand>();
    *engine.cluster().bus_tx.lock() = Some(tx);

    tokio::spawn(async move {
        let mut stop_accept = stop_rx.clone();
        let mut stop_cron = stop_rx.clone();
        let engine_accept = Arc::clone(&engine);
        let engine_cron = Arc::clone(&engine);

        let accept_task = tokio::spawn(async move {
            let mut inbound_tasks = tokio::task::JoinSet::new();
            loop {
                let mut backoff = false;
                tokio::select! {
                    biased;
                    () = wait_stop(&mut stop_accept) => break,
                    accepted = listener.accept() => {
                        match accepted {
                            Ok((stream, peer)) => {
                                let _ = stream.set_nodelay(true);
                                let eng = Arc::clone(&engine_accept);
                                let stop_conn = stop_accept.clone();
                                inbound_tasks.spawn(async move {
                                    handle_inbound(stream, peer, eng, stop_conn).await;
                                });
                            }
                            Err(e) => {
                                tracing::debug!(%e, "cluster bus accept error");
                                backoff = true;
                            }
                        }
                    }
                    Some(_) = inbound_tasks.join_next(), if !inbound_tasks.is_empty() => {}
                }
                if backoff {
                    tokio::time::sleep(Duration::from_millis(50)).await;
                }
            }
            inbound_tasks.abort_all();
            while inbound_tasks.join_next().await.is_some() {}
        });

        // Cron + command processor task.
        let mut tick = tokio::time::interval(Duration::from_millis(100));
        tick.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
        let mut last_ping_cycle = Instant::now() - Duration::from_secs(10);
        let mut last_update_broadcast = Instant::now() - Duration::from_secs(10);
        let mut update_pending = false;
        let mut outbound_tasks = tokio::task::JoinSet::new();

        loop {
            tokio::select! {
                biased;
                () = wait_stop(&mut stop_cron) => break,
                cmd = rx.recv() => {
                    let Some(cmd) = cmd else { break };
                    match cmd {
                        BusCommand::Meet { ip, port, bus_port } => {
                            let eng = Arc::clone(&engine_cron);
                            outbound_tasks.spawn(async move {
                                send_one_shot(&eng, &ip, bus_port, MSG_MEET, None).await;
                                let _ = port;
                            });
                        }
                        BusCommand::BroadcastUpdate => {
                            // Coalesce burst slot updates (e.g. 4,096-slot rebalance) so
                            // each MSG_UPDATE carries the full slot bitmap without spawning
                            // tens of thousands of short-lived bus sockets.
                            if last_update_broadcast.elapsed() >= Duration::from_millis(50) {
                                last_update_broadcast = Instant::now();
                                update_pending = false;
                                let targets = peer_targets(&engine_cron);
                                for (id, ip, bus_port) in targets {
                                    let eng = Arc::clone(&engine_cron);
                                    outbound_tasks.spawn(async move {
                                        send_one_shot(&eng, &ip, bus_port, MSG_UPDATE, Some(id))
                                            .await;
                                    });
                                }
                            } else {
                                update_pending = true;
                            }
                        }
                        BusCommand::BroadcastFail(failed_id) => {
                            let targets = peer_targets(&engine_cron);
                            let frame = engine_cron.cluster().build_fail_packet(&failed_id);
                            for (_id, ip, bus_port) in targets {
                                let eng = Arc::clone(&engine_cron);
                                let frame = frame.clone();
                                outbound_tasks.spawn(async move {
                                    send_raw(&eng, &ip, bus_port, MSG_FAIL, &frame).await;
                                });
                            }
                        }
                        BusCommand::BroadcastPublish {
                            kind,
                            channel,
                            message,
                        } => {
                            let (msg_type, targets) = match kind {
                                crate::pubsub::Kind::Shard => {
                                    (MSG_SPUBLISH, shard_peer_targets(&engine_cron))
                                }
                                _ => (MSG_PUBLISH, peer_targets(&engine_cron)),
                            };
                            if !targets.is_empty() {
                                if let Some(frame) = engine_cron
                                    .cluster()
                                    .build_publish_packet(msg_type, &channel, &message)
                                {
                                    let frame = Arc::new(frame);
                                    for (_id, ip, bus_port) in targets {
                                        let eng = Arc::clone(&engine_cron);
                                        let frame = Arc::clone(&frame);
                                        outbound_tasks.spawn(async move {
                                            send_raw(&eng, &ip, bus_port, msg_type, &frame).await;
                                        });
                                    }
                                }
                            }
                        }
                        BusCommand::BroadcastAuthRequest(frame) => {
                            let targets = peer_targets(&engine_cron);
                            let frame = Arc::new(frame);
                            for (_id, ip, bus_port) in targets {
                                let eng = Arc::clone(&engine_cron);
                                let frame = Arc::clone(&frame);
                                outbound_tasks.spawn(async move {
                                    send_raw(
                                        &eng,
                                        &ip,
                                        bus_port,
                                        MSG_FAILOVER_AUTH_REQUEST,
                                        &frame,
                                    )
                                    .await;
                                });
                            }
                        }
                        BusCommand::SendAuthAck { ip, bus_port, frame } => {
                            let eng = Arc::clone(&engine_cron);
                            outbound_tasks.spawn(async move {
                                send_raw(&eng, &ip, bus_port, MSG_FAILOVER_AUTH_ACK, &frame).await;
                            });
                        }
                    }
                }
                _ = tick.tick() => {
                    if update_pending && last_update_broadcast.elapsed() >= Duration::from_millis(50)
                    {
                        last_update_broadcast = Instant::now();
                        update_pending = false;
                        let targets = peer_targets(&engine_cron);
                        for (id, ip, bus_port) in targets {
                            let eng = Arc::clone(&engine_cron);
                            outbound_tasks.spawn(async move {
                                send_one_shot(&eng, &ip, bus_port, MSG_UPDATE, Some(id)).await;
                            });
                        }
                    }
                    let timeout_ms = engine_cron.cluster().node_timeout_ms();
                    let ping_interval = Duration::from_millis((timeout_ms / 4).clamp(100, 1000));
                    if last_ping_cycle.elapsed() >= ping_interval {
                        last_ping_cycle = Instant::now();
                        let targets = peer_targets(&engine_cron);
                        let now = now_ms();
                        {
                            let mut st = engine_cron.cluster().state_write();
                            for (id, _, _) in &targets {
                                if let Some(n) = st.nodes.get_mut(id) {
                                    if n.ping_sent == 0 {
                                        n.ping_sent = now;
                                    }
                                }
                            }
                        }
                        for (id, ip, bus_port) in targets {
                            let eng = Arc::clone(&engine_cron);
                            outbound_tasks.spawn(async move {
                                send_one_shot(&eng, &ip, bus_port, MSG_PING, Some(id)).await;
                            });
                        }
                    }
                    let newly_failed = engine_cron.cluster().check_timeouts();
                    for fid in newly_failed {
                        engine_cron.cluster().broadcast_fail(fid);
                    }
                    engine_cron.cluster().tick_replica_failover(&engine_cron);
                }
                Some(_) = outbound_tasks.join_next(), if !outbound_tasks.is_empty() => {}
            }
        }

        outbound_tasks.abort_all();
        while outbound_tasks.join_next().await.is_some() {}
        let _ = accept_task.await;
        engine.cluster().detach_bus();
    })
}

fn peer_targets(engine: &Engine) -> Vec<(String, String, u16)> {
    let st = engine.cluster().state_read();
    st.nodes
        .values()
        .filter(|n| n.id != st.my_id && !n.handshake && n.bus_port != 0)
        .map(|n| (n.id.clone(), n.ip.clone(), n.bus_port))
        .collect()
}

fn same_shard(st: &ClusterState, n: &ClusterNode) -> bool {
    let me = st.me();
    if !me.shard_id.is_empty() && n.shard_id == me.shard_id {
        return true;
    }
    match (&me.role, &n.role) {
        (NodeRole::Master, NodeRole::Replica(m)) => m == &st.my_id,
        (NodeRole::Replica(my_master), NodeRole::Master) => &n.id == my_master,
        (NodeRole::Replica(my_master), NodeRole::Replica(other_master)) => {
            other_master == my_master
        }
        (NodeRole::Master, NodeRole::Master) => false,
    }
}

fn shard_peer_targets(engine: &Engine) -> Vec<(String, String, u16)> {
    let st = engine.cluster().state_read();
    st.nodes
        .values()
        .filter(|n| n.id != st.my_id && !n.handshake && n.bus_port != 0 && same_shard(&st, n))
        .map(|n| (n.id.clone(), n.ip.clone(), n.bus_port))
        .collect()
}

async fn wait_stop(stop: &mut watch::Receiver<bool>) {
    let _ = stop.wait_for(|&s| s).await;
}

async fn handle_inbound(
    mut stream: TcpStream,
    peer: SocketAddr,
    engine: Arc<Engine>,
    mut stop: watch::Receiver<bool>,
) {
    let peer_ip = peer.ip().to_string();
    let mut linked_id: Option<String> = None;
    loop {
        let frame = tokio::select! {
            biased;
            () = wait_stop(&mut stop) => break,
            res = tokio::time::timeout(Duration::from_secs(5), read_frame(&mut stream)) => {
                match res {
                    Ok(Ok(Some(f))) => f,
                    _ => break,
                }
            }
        };
        let (msg_type, payload) = frame;
        let cluster = engine.cluster();
        if let Some((sender_id, new_peers)) = cluster.handle_packet(msg_type, &payload, &peer_ip) {
            if linked_id.is_none() {
                cluster.record_link(&sender_id, false);
                linked_id = Some(sender_id);
            }
            for (ip, port, bus_port) in new_peers {
                cluster.notify_meet(ip, port, bus_port);
            }
            if matches!(msg_type, MSG_MEET | MSG_PING | MSG_UPDATE) {
                let pong = cluster.build_packet(MSG_PONG, Some(&engine));
                cluster.note_sent(MSG_PONG);
                if stream.write_all(&pong).await.is_err() {
                    break;
                }
            }
        }
    }
    if let Some(id) = linked_id {
        engine.cluster().remove_link(&id, false);
    }
}

async fn send_one_shot(
    engine: &Arc<Engine>,
    ip: &str,
    bus_port: u16,
    msg_type: u8,
    known_id: Option<String>,
) {
    let addr = format!("{ip}:{bus_port}");
    let connect_timeout = Duration::from_millis(
        engine.cluster().node_timeout_ms().clamp(500, 3000),
    );
    let mark_disconnected = |id: &Option<String>| {
        if let Some(id) = id {
            let mut st = engine.cluster().state_write();
            if let Some(node) = st.nodes.get_mut(id) {
                node.link_state = LinkState::Disconnected;
            }
            if st.links.remove(&(id.clone(), true)).is_some() {
                engine.cluster().sync_active_links(st.links.len());
            }
        }
    };
    let Ok(Ok(mut stream)) = tokio::time::timeout(connect_timeout, TcpStream::connect(&addr)).await
    else {
        mark_disconnected(&known_id);
        return;
    };
    let _ = stream.set_nodelay(true);
    let cluster = engine.cluster();
    let packet = cluster.build_packet(msg_type, Some(engine));
    cluster.note_sent(msg_type);
    if tokio::time::timeout(connect_timeout, stream.write_all(&packet))
        .await
        .is_err()
    {
        mark_disconnected(&known_id);
        return;
    }
    // Wait for PONG reply.
    match tokio::time::timeout(connect_timeout, read_frame(&mut stream)).await {
        Ok(Ok(Some((reply_type, reply_payload)))) => {
            if let Some((sender_id, new_peers)) =
                cluster.handle_packet(reply_type, &reply_payload, ip)
            {
                cluster.record_link(&sender_id, true);
                for (nip, nport, nbus) in new_peers {
                    cluster.notify_meet(nip, nport, nbus);
                }
            }
        }
        _ => {
            mark_disconnected(&known_id);
        }
    }
}

async fn send_raw(engine: &Arc<Engine>, ip: &str, bus_port: u16, msg_type: u8, frame: &[u8]) {
    let addr = format!("{ip}:{bus_port}");
    let Ok(Ok(mut stream)) =
        tokio::time::timeout(Duration::from_millis(1000), TcpStream::connect(&addr)).await
    else {
        return;
    };
    let _ = stream.set_nodelay(true);
    engine.cluster().note_sent(msg_type);
    let _ = tokio::time::timeout(Duration::from_millis(1000), stream.write_all(frame)).await;
}

// ---------------------------------------------------------------------------
// Atomic File Helper
// ---------------------------------------------------------------------------

fn write_atomic(path: &Path, data: &[u8]) -> io::Result<()> {
    let file_name = path
        .file_name()
        .and_then(|n| n.to_str())
        .unwrap_or("nodes.conf");
    let tmp = path.with_file_name(format!(
        ".{file_name}.tmp.{}.{}",
        std::process::id(),
        rand::random::<u32>()
    ));
    std::fs::write(&tmp, data)?;
    if let Err(e) = std::fs::rename(&tmp, path) {
        let _ = std::fs::remove_file(&tmp);
        return Err(e);
    }
    Ok(())
}

// ---------------------------------------------------------------------------
// Unit Tests
// ---------------------------------------------------------------------------

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn crc16_and_hash_slot_match_redis_vectors() {
        assert_eq!(crc16(b"123456789"), 0x31C3);
        assert_eq!(key_hash_slot(b"123456789"), 0x31C3 & 0x3fff);
        assert_eq!(key_hash_slot(b""), 0);
        assert_eq!(key_hash_slot(b"foo"), 12182);
        assert_eq!(key_hash_slot(b"bar"), 5061);
        assert_eq!(key_hash_slot(b"hello"), 866);
        // Hash tags
        assert_eq!(
            key_hash_slot(b"{user1000}.following"),
            key_hash_slot(b"{user1000}.followers")
        );
        assert_eq!(key_hash_slot(b"{user1000}.following"), key_hash_slot(b"user1000"));
        // Empty tag `{}` is ignored and full key is hashed
        assert_eq!(key_hash_slot(b"foo{}{bar}"), crc16(b"foo{}{bar}") & 0x3fff);
        // Nested `{`
        assert_eq!(key_hash_slot(b"foo{{bar}}zap"), key_hash_slot(b"{bar"));
        // First tag wins
        assert_eq!(key_hash_slot(b"foo{bar}{zap}"), key_hash_slot(b"bar"));
        // Unclosed `{` hashes full key
        assert_eq!(key_hash_slot(b"foo{bar"), crc16(b"foo{bar") & 0x3fff);
    }

    #[test]
    fn slot_bitmap_ranges_and_roundtrip() {
        let mut bm = SlotBitmap::default();
        assert!(bm.is_empty());
        for s in 0..=10 {
            bm.set(s);
        }
        bm.set(42);
        for s in 100..=200 {
            bm.set(s);
        }
        assert_eq!(bm.count(), 11 + 1 + 101);
        assert_eq!(bm.ranges(), vec![(0, 10), (42, 42), (100, 200)]);
        let bytes = bm.to_bytes();
        let bm2 = SlotBitmap::from_bytes(&bytes);
        assert_eq!(bm, bm2);
    }

    #[test]
    fn nodes_conf_roundtrip() {
        let cfg = ClusterConfig::default();
        let mut st = ClusterState::new(&cfg);
        let my_id = st.my_id.clone();
        st.current_epoch = 7;
        st.me_mut().config_epoch = 3;
        for s in 0..=5460 {
            st.set_slot_owner(s, &my_id);
        }
        let peer_id = random_node_id();
        st.nodes.insert(
            peer_id.clone(),
            ClusterNode {
                id: peer_id.clone(),
                shard_id: peer_id.clone(),
                ip: "127.0.0.1".to_string(),
                port: 7002,
                bus_port: 17002,
                role: NodeRole::Master,
                config_epoch: 4,
                slots: SlotBitmap::default(),
                link_state: LinkState::Connected,
                pfail: false,
                fail: false,
                handshake: false,
                noaddr: false,
                fail_reports: HashMap::new(),
                ping_sent: 0,
                pong_received: 0,
                last_pong: Instant::now(),
                repl_offset: 0,
            },
        );
        for s in 5461..=16383 {
            st.set_slot_owner(s, &peer_id);
        }
        let text = st.format_nodes_conf();

        let mut loaded = ClusterState::new(&cfg);
        loaded.load_nodes_conf(&text).unwrap();
        assert_eq!(loaded.my_id, my_id);
        assert_eq!(loaded.current_epoch, 7);
        assert_eq!(loaded.me().config_epoch, 3);
        assert_eq!(loaded.me().slots.count(), 5461);
        assert_eq!(loaded.nodes.len(), 2);
        assert_eq!(loaded.nodes[&peer_id].slots.count(), 10923);
        assert_eq!(loaded.slot_owners[0].as_deref(), Some(my_id.as_str()));
        assert_eq!(loaded.slot_owners[16383].as_deref(), Some(peer_id.as_str()));
    }

    #[test]
    fn publish_packet_roundtrip_and_safety() {
        let sender = Cluster::new_disabled();
        sender.enable_for_test("127.0.0.1", 7001, 17001);
        let receiver = Cluster::new_disabled();
        receiver.enable_for_test("127.0.0.1", 7002, 17002);

        let hub = Arc::new(crate::pubsub::Hub::default());
        receiver.attach_hub(&hub);
        let (mb, mut rx) = crate::pubsub::Mailbox::new(1);
        hub.subscribe(crate::pubsub::Kind::Channel, &Bytes::from_static(b"ch"), &mb);
        hub.subscribe(crate::pubsub::Kind::Shard, &Bytes::from_static(b"sch"), &mb);

        // MSG_PUBLISH roundtrip
        let frame = sender
            .build_publish_packet(MSG_PUBLISH, b"ch", b"hello")
            .unwrap();
        assert_eq!(&frame[0..4], BUS_MAGIC);
        assert_eq!(frame[5], MSG_PUBLISH);
        let payload = &frame[10..];
        let res = receiver.handle_packet(MSG_PUBLISH, payload, "127.0.0.1");
        assert_eq!(res.as_ref().map(|(id, _)| id.as_str()), Some(sender.my_id().as_str()));
        assert!(matches!(rx.try_recv(), Ok(crate::pubsub::Event::Push(_))));
        assert_eq!(receiver.state_read().stats.publish_received, 1);

        // MSG_SPUBLISH roundtrip
        let sframe = sender
            .build_publish_packet(MSG_SPUBLISH, b"sch", b"shard-msg")
            .unwrap();
        let res = receiver.handle_packet(MSG_SPUBLISH, &sframe[10..], "127.0.0.1");
        assert_eq!(res.as_ref().map(|(id, _)| id.as_str()), Some(sender.my_id().as_str()));
        assert!(matches!(rx.try_recv(), Ok(crate::pubsub::Event::Push(_))));
        assert_eq!(receiver.state_read().stats.spublish_received, 1);

        // Self-sender is ignored
        assert!(sender.handle_packet(MSG_PUBLISH, payload, "127.0.0.1").is_none());

        // Truncated or trailing-garbage payloads are rejected
        assert!(receiver
            .handle_packet(MSG_PUBLISH, &payload[..payload.len() - 1], "127.0.0.1")
            .is_none());
        let mut with_extra = payload.to_vec();
        with_extra.push(0);
        assert!(receiver
            .handle_packet(MSG_PUBLISH, &with_extra, "127.0.0.1")
            .is_none());
    }

    #[test]
    fn shard_pubsub_routing_primary_replica_and_errors() {
        let engine = Engine::new(crate::store::Store::new(2));
        let cluster = engine.cluster();
        cluster.enable_for_test("127.0.0.1", 7001, 17001);

        let args = |parts: &[&str]| -> Vec<Bytes> {
            parts.iter().map(|s| Bytes::copy_from_slice(s.as_bytes())).collect()
        };

        // Incomplete cluster -> CLUSTERDOWN
        let err = cluster
            .check_command(&engine, &args(&["SPUBLISH", "foo", "m"]), false, false)
            .unwrap_err();
        assert_eq!(err, Resp::error("CLUSTERDOWN The cluster is down"));
        let err = cluster
            .check_command(&engine, &args(&["SSUBSCRIBE", "foo"]), false, false)
            .unwrap_err();
        assert_eq!(err, Resp::error("CLUSTERDOWN The cluster is down"));

        // Partial coverage: unowned slot -> CLUSTERDOWN Hash slot not served
        cluster.set_require_full_coverage(false);
        let my_id = cluster.my_id();
        let peer_id = random_node_id();
        {
            let mut st = cluster.state_write();
            st.nodes.insert(
                peer_id.clone(),
                ClusterNode {
                    id: peer_id.clone(),
                    shard_id: peer_id.clone(),
                    ip: "127.0.0.1".to_string(),
                    port: 7002,
                    bus_port: 17002,
                    role: NodeRole::Master,
                    config_epoch: 1,
                    slots: SlotBitmap::default(),
                    link_state: LinkState::Connected,
                    pfail: false,
                    fail: false,
                    handshake: false,
                    noaddr: false,
                    fail_reports: HashMap::new(),
                    ping_sent: 0,
                    pong_received: 0,
                    last_pong: Instant::now(),
                    repl_offset: 0,
                },
            );
            st.set_slot_owner(key_hash_slot(b"foo"), &my_id);
            st.set_slot_owner(key_hash_slot(b"bar"), &peer_id);
        }
        let err = cluster
            .check_command(&engine, &args(&["SPUBLISH", "hello", "m"]), false, false)
            .unwrap_err();
        assert_eq!(err, Resp::error("CLUSTERDOWN Hash slot not served"));

        // Multi-channel CROSSSLOT on SSUBSCRIBE
        let err = cluster
            .check_command(&engine, &args(&["SSUBSCRIBE", "foo", "bar"]), false, false)
            .unwrap_err();
        assert_eq!(
            err,
            Resp::error("CROSSSLOT Keys in request don't hash to the same slot")
        );

        // Owning primary allowed for SPUBLISH and SSUBSCRIBE (same-slot hash tag)
        assert_eq!(
            cluster.check_command(&engine, &args(&["SPUBLISH", "{foo}:1", "m"]), false, false),
            Ok(Some(key_hash_slot(b"foo")))
        );
        assert_eq!(
            cluster.check_command(
                &engine,
                &args(&["SSUBSCRIBE", "{foo}:1", "{foo}:2"]),
                false,
                false
            ),
            Ok(Some(key_hash_slot(b"foo")))
        );

        // Wrong shard -> MOVED
        let bar_slot = key_hash_slot(b"bar");
        assert_eq!(
            cluster
                .check_command(&engine, &args(&["SPUBLISH", "bar", "m"]), false, false)
                .unwrap_err(),
            Resp::error(format!("MOVED {bar_slot} 127.0.0.1:7002"))
        );

        // Replica of peer_id allowed for peer_id's slots even without READONLY,
        // and redirected for other slots; SUNSUBSCRIBE always allowed.
        {
            let mut st = cluster.state_write();
            st.me_mut().role = NodeRole::Replica(peer_id.clone());
            st.me_mut().shard_id = peer_id.clone();
            st.my_shard_id = peer_id.clone();
        }
        assert_eq!(
            cluster.check_command(&engine, &args(&["SPUBLISH", "bar", "m"]), false, false),
            Ok(Some(bar_slot))
        );
        assert_eq!(
            cluster.check_command(&engine, &args(&["SSUBSCRIBE", "bar"]), false, false),
            Ok(Some(bar_slot))
        );
        assert_eq!(
            cluster.check_command(&engine, &args(&["SUNSUBSCRIBE", "foo"]), false, false),
            Ok(None)
        );
        let foo_slot = key_hash_slot(b"foo");
        assert_eq!(
            cluster
                .check_command(&engine, &args(&["SSUBSCRIBE", "foo"]), false, false)
                .unwrap_err(),
            Resp::error(format!("MOVED {foo_slot} 127.0.0.1:7001"))
        );
    }

    #[test]
    fn fast_routing_matches_state_across_roles_migration_fail_and_reset() {
        let args = |parts: &[&str]| -> Vec<Bytes> {
            parts.iter().map(|s| Bytes::copy_from_slice(s.as_bytes())).collect()
        };
        let engine = Engine::new(crate::store::Store::new(4));
        let cluster = engine.cluster();
        cluster.enable_for_test("127.0.0.1", 7001, 17001);
        let peer_id = "2".repeat(40);
        let my_id = cluster.my_id();

        {
            let mut st = cluster.state_write();
            st.nodes.insert(
                peer_id.clone(),
                ClusterNode {
                    id: peer_id.clone(),
                    shard_id: peer_id.clone(),
                    ip: "127.0.0.1".into(),
                    port: 7002,
                    bus_port: 17002,
                    role: NodeRole::Master,
                    config_epoch: 1,
                    slots: SlotBitmap::default(),
                    link_state: LinkState::Connected,
                    pfail: false,
                    fail: false,
                    handshake: false,
                    noaddr: false,
                    fail_reports: HashMap::new(),
                    ping_sent: 0,
                    pong_received: 0,
                    last_pong: Instant::now(),
                    repl_offset: 0,
                },
            );
            for s in 0..8192u16 {
                st.set_slot_owner(s, &my_id);
            }
            for s in 8192..NUM_SLOTS as u16 {
                st.set_slot_owner(s, &peer_id);
            }
        }

        // Local master clean slot allows both read and write via fast path.
        let lkey = (0..1000u32)
            .map(|i| format!("l{i}"))
            .find(|k| key_hash_slot(k.as_bytes()) < 8192)
            .unwrap();
        let lslot = key_hash_slot(lkey.as_bytes());
        let rkey = (0..1000u32)
            .map(|i| format!("r{i}"))
            .find(|k| key_hash_slot(k.as_bytes()) >= 8192)
            .unwrap();
        assert!(cluster.fast_allows_read(lkey.as_bytes(), false));
        assert!(!cluster.fast_allows_read(rkey.as_bytes(), false));
        assert!(cluster
            .check_command(&engine, &args(&["SET", &lkey, "v"]), false, false)
            .is_ok());
        assert!(matches!(
            cluster.check_command(&engine, &args(&["GET", &rkey]), false, false),
            Err(Resp::Error(e)) if String::from_utf8_lossy(&e).starts_with("MOVED ")
        ));

        // MIGRATING disables fast path and returns ASK when key absent.
        {
            let mut st = cluster.state_write();
            st.migrating.insert(lslot, peer_id.clone());
        }
        assert!(!cluster.fast_allows_read(lkey.as_bytes(), false));
        assert!(matches!(
            cluster.check_command(&engine, &args(&["GET", &lkey]), false, false),
            Err(Resp::Error(e)) if String::from_utf8_lossy(&e).starts_with("ASK ")
        ));

        // IMPORTING disables fast path; ASKING allows access on peer slot.
        let rslot = key_hash_slot(rkey.as_bytes());
        {
            let mut st = cluster.state_write();
            st.migrating.clear();
            st.importing.insert(rslot, peer_id.clone());
        }
        assert!(!cluster.fast_allows_read(rkey.as_bytes(), false));
        assert!(cluster
            .check_command(&engine, &args(&["GET", &rkey]), false, true)
            .is_ok());
        assert!(matches!(
            cluster.check_command(&engine, &args(&["GET", &rkey]), false, false),
            Err(Resp::Error(e)) if String::from_utf8_lossy(&e).starts_with("MOVED ")
        ));

        // Replica of peer_id allows READONLY reads on peer's clean slots, not writes.
        {
            let mut st = cluster.state_write();
            st.importing.clear();
            st.me_mut().role = NodeRole::Replica(peer_id.clone());
            for s in 0..8192u16 {
                st.set_slot_owner(s, &peer_id);
            }
            // Clear my stale ownership bits via rebuild_slot_owners partition invariant.
            st.rebuild_slot_owners();
        }
        assert!(!cluster.fast_allows_read(rkey.as_bytes(), false));
        assert!(cluster.fast_allows_read(rkey.as_bytes(), true));
        assert!(matches!(
            cluster.check_command(&engine, &args(&["SET", &rkey, "v"]), true, false),
            Err(Resp::Error(e)) if String::from_utf8_lossy(&e).starts_with("MOVED ")
        ));

        // Node FAIL marks fast_health down -> CLUSTERDOWN.
        {
            let mut st = cluster.state_write();
            st.nodes.get_mut(&peer_id).unwrap().fail = true;
        }
        assert!(!cluster.fast_allows_read(rkey.as_bytes(), true));
        assert!(matches!(
            cluster.check_command(&engine, &args(&["GET", &rkey]), true, false),
            Err(Resp::Error(e)) if String::from_utf8_lossy(&e).starts_with("CLUSTERDOWN")
        ));

        // Recover & FAILOVER back to myself; then RESET clears fast table.
        {
            let mut st = cluster.state_write();
            st.nodes.get_mut(&peer_id).unwrap().fail = false;
            st.nodes.get_mut(&peer_id).unwrap().slots.clear_all();
            st.me_mut().role = NodeRole::Master;
            for s in 0..NUM_SLOTS as u16 {
                st.set_slot_owner(s, &my_id);
            }
            st.rebuild_slot_owners();
        }
        assert!(cluster.fast_allows_read(rkey.as_bytes(), false));
        assert_eq!(cluster.state_read().slot_health(true).0, NUM_SLOTS);
        {
            let mut st = cluster.state_write();
            for owner in st.slot_owners.iter_mut() {
                *owner = None;
            }
            st.nodes.get_mut(&my_id).unwrap().slots.clear_all();
            st.nodes.remove(&peer_id);
        }
        assert!(!cluster.fast_allows_read(rkey.as_bytes(), false));
    }
}
