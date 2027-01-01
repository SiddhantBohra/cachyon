//! `INFO [section ...]`: what the server reports about itself.
//!
//! The sections and their order are Redis's. A line is here only if what
//! it says is true of Cachyon: a number Cachyon counts, a fact about how it
//! runs, or a constant of what it is (it is never a replica). What Redis
//! reports and Cachyon has no way to know is left out, so a section is
//! shorter here than there, and a few are missing: see [`SECTIONS`].
//!
//! Three sections need the operating system: `# Memory` (the resident set
//! size and the machine's memory) and `# CPU` are read from `/proc`, which
//! is Linux's; elsewhere `# CPU` has only its heading and `# Memory` only
//! the lines that need no measuring.

use super::keyspace::REDIS_VERSION;
use super::stats::unix_micros;
use crate::engine::{Engine, Reply};
use crate::resp::Resp;
use bytes::Bytes;
use std::fmt::Write;

/// A section of `INFO`.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Section {
    Server,
    Clients,
    Memory,
    Persistence,
    Stats,
    Replication,
    Cpu,
    Hotkeys,
    Errorstats,
    Cluster,
    Keyspace,
}

/// Every section Cachyon has, by the name a client asks for it with, in
/// the order they are printed. All of them are in the default selection.
///
/// Of Redis's others, `threads`, `modules`, `keysizes` and `streams`
/// describe machinery Cachyon does not have, and `commandstats` and
/// `latencystats` would cost every command two readings of the clock:
/// asking for one of those prints nothing, as asking for any unknown
/// section does.
const SECTIONS: [(&str, Section); 11] = [
    ("server", Section::Server),
    ("clients", Section::Clients),
    ("memory", Section::Memory),
    ("persistence", Section::Persistence),
    ("stats", Section::Stats),
    ("replication", Section::Replication),
    ("cpu", Section::Cpu),
    ("hotkeys", Section::Hotkeys),
    ("errorstats", Section::Errorstats),
    ("cluster", Section::Cluster),
    ("keyspace", Section::Keyspace),
];

/// `INFO [section ...]`: with no argument, or for `default`, `all` or
/// `everything`, every section; otherwise the named ones, each once and in
/// the order `INFO` always prints them. Unknown names are ignored, as in
/// Redis.
pub(crate) fn info(engine: &Engine, args: &[Bytes], now: u64) -> Reply {
    let wanted: Vec<Vec<u8>> = args.iter().map(|arg| arg.to_ascii_lowercase()).collect();
    let everything = wanted.is_empty()
        || wanted
            .iter()
            .any(|name| matches!(name.as_slice(), b"default" | b"all" | b"everything"));
    let sections: Vec<String> = SECTIONS
        .iter()
        .filter(|(name, _)| everything || wanted.iter().any(|wanted| wanted == name.as_bytes()))
        .map(|&(_, section)| print(engine, section, now))
        .collect();
    Ok(Resp::Verbatim(Bytes::from(sections.join("\r\n"))))
}

/// One section: its heading and its lines, each ended by `\r\n`.
fn print(engine: &Engine, section: Section, now: u64) -> String {
    let stats = engine.stats();
    let mut out = String::new();
    // Writing to a `String` cannot fail.
    macro_rules! line {
        ($($arg:tt)*) => {{ let _ = write!(out, $($arg)*); out.push_str("\r\n"); }};
    }
    match section {
        Section::Server => {
            line!("# Server");
            line!("redis_version:{REDIS_VERSION}");
            line!(
                "redis_mode:{}",
                if engine.cluster().is_enabled() { "cluster" } else { "standalone" }
            );
            line!("cachyon_version:{}", env!("CARGO_PKG_VERSION"));
            line!("os:{} {}", std::env::consts::OS, std::env::consts::ARCH);
            line!("arch_bits:{}", usize::BITS);
            line!("process_id:{}", std::process::id());
            line!("run_id:{}", stats.run_id);
            if let Some(address) = stats.listening() {
                line!("tcp_port:{}", address.port());
            }
            line!("server_time_usec:{}", unix_micros());
            let uptime = stats.uptime();
            line!("uptime_in_seconds:{uptime}");
            line!("uptime_in_days:{}", uptime / 86_400);
            if let Ok(executable) = std::env::current_exe() {
                line!("executable:{}", executable.display());
            }
            // There is none: Cachyon is configured on its command line.
            line!("config_file:");
        }
        Section::Clients => {
            line!("# Clients");
            line!("connected_clients:{}", stats.connected());
            line!("cluster_connections:{}", engine.cluster().active_connections());
            line!("maxclients:{}", stats.max_clients());
            line!("blocked_clients:{}", engine.store().blocked());
        }
        Section::Memory => {
            line!("# Memory");
            let used = engine.store().used_memory();
            line!("used_memory:{used}");
            line!("used_memory_human:{}", human(used));
            let cow = engine.store().cow_memory();
            line!("used_memory_cow:{cow}");
            line!("used_memory_cow_human:{}", human(cow));
            if let Some(resident) = resident_memory() {
                line!("used_memory_rss:{resident}");
                line!("used_memory_rss_human:{}", human(resident));
            }
            if let Some(total) = system_memory() {
                line!("total_system_memory:{total}");
                line!("total_system_memory_human:{}", human(total));
            }
            let maxmemory = engine.store().maxmemory();
            line!("maxmemory:{maxmemory}");
            line!("maxmemory_human:{}", human(maxmemory));
            line!("maxmemory_policy:{}", engine.store().maxmemory_policy().as_str());
            line!("mem_allocator:libc");
        }
        Section::Persistence => {
            line!("# Persistence");
            // Recovery is over before the first command is read.
            line!("loading:0");
            line!("async_loading:0");
            // The write-ahead log is to Cachyon what the append-only file
            // is to Redis.
            line!("aof_enabled:{}", u8::from(engine.journal().is_some()));
        }
        Section::Stats => {
            let (received, rejected) = stats.connections();
            let traffic = stats.traffic();
            let tally = engine.store().tally();
            let (error_replies, _) = stats.errors();
            line!("# Stats");
            line!("total_connections_received:{received}");
            line!("total_commands_processed:{}", traffic.commands);
            line!("total_net_input_bytes:{}", traffic.input);
            line!("total_net_output_bytes:{}", traffic.output);
            line!("rejected_connections:{rejected}");
            line!("expired_subkeys:{}", tally.expired_subkeys);
            line!("expired_keys:{}", tally.expired_keys);
            line!("evicted_keys:{}", tally.evicted_keys);
            line!("keyspace_hits:{}", tally.hits);
            line!("keyspace_misses:{}", tally.misses);
            line!("total_error_replies:{error_replies}");
        }
        Section::Replication => {
            engine.replication().format_info(&mut out);
        }
        Section::Cpu => {
            line!("# CPU");
            if let Some((user, system)) = cpu_times() {
                line!("used_cpu_sys:{}.{:03}000", system / 1000, system % 1000);
                line!("used_cpu_user:{}.{:03}000", user / 1000, user % 1000);
            }
        }
        Section::Hotkeys => {
            line!("# Hotkeys");
            if let Some(active) = stats.hotkeys.state() {
                line!("hotkeys-tracking-active:{}", u8::from(active));
            }
        }
        Section::Errorstats => {
            line!("# Errorstats");
            for (code, count) in stats.errors().1 {
                line!("errorstat_{}:count={count}", String::from_utf8_lossy(&code));
            }
        }
        Section::Cluster => {
            line!("# Cluster");
            line!("cluster_enabled:{}", u8::from(engine.cluster().is_enabled()));
        }
        Section::Keyspace => {
            // A line for each database that holds a key.
            line!("# Keyspace");
            for (db, space) in engine.store().keyspace(now).iter().enumerate() {
                if space.keys > 0 {
                    line!(
                        "db{db}:keys={},expires={},avg_ttl={},subexpiry={}",
                        space.keys,
                        space.expires,
                        space.avg_ttl,
                        space.subexpiry
                    );
                }
            }
        }
    }
    out
}

/// `bytes` as Redis writes a size for people: `1.75M`.
fn human(bytes: u64) -> String {
    const UNITS: [(u64, &str); 4] = [(1 << 40, "T"), (1 << 30, "G"), (1 << 20, "M"), (1 << 10, "K")];
    for (unit, name) in UNITS {
        if bytes >= unit {
            return format!("{:.2}{name}", bytes as f64 / unit as f64);
        }
    }
    format!("{bytes}B")
}

/// The CPU time the process has used, in user mode and in the kernel, in
/// milliseconds. Known on Linux only, where `/proc/self/stat` reports both
/// in ticks of a hundredth of a second (`USER_HZ`, which is 100 on every
/// architecture Rust's Linux targets run on).
pub(crate) fn cpu_times() -> Option<(u64, u64)> {
    if !cfg!(target_os = "linux") {
        return None;
    }
    let stat = std::fs::read_to_string("/proc/self/stat").ok()?;
    // The second field is the program's name in parentheses, and may hold
    // spaces: the fields are counted from after it. `utime` and `stime`
    // are the 14th and 15th of all.
    let mut fields = stat.rsplit_once(')')?.1.split_ascii_whitespace().skip(11);
    let user: u64 = fields.next()?.parse().ok()?;
    let system: u64 = fields.next()?.parse().ok()?;
    Some((user * 10, system * 10))
}

/// The bytes of physical memory the process occupies. Known on Linux only.
pub(crate) fn resident_memory() -> Option<u64> {
    if !cfg!(target_os = "linux") {
        return None;
    }
    let status = std::fs::read_to_string("/proc/self/status").ok()?;
    kilobytes(&status, "VmRSS:")
}

/// The bytes of physical memory the machine has. Known on Linux only.
fn system_memory() -> Option<u64> {
    if !cfg!(target_os = "linux") {
        return None;
    }
    let meminfo = std::fs::read_to_string("/proc/meminfo").ok()?;
    kilobytes(&meminfo, "MemTotal:")
}

/// The value of the line of `text` that starts with `name`, which the
/// kernel gives in kilobytes, in bytes.
fn kilobytes(text: &str, name: &str) -> Option<u64> {
    let line = text.lines().find_map(|line| line.strip_prefix(name))?;
    let amount: u64 = line.split_ascii_whitespace().next()?.parse().ok()?;
    Some(amount * 1024)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::commands::testutil::{engine, run, run_at, NOW};

    fn text(reply: Resp) -> String {
        match reply {
            Resp::Bulk(text) | Resp::Verbatim(text) => String::from_utf8(text.to_vec()).unwrap(),
            other => panic!("not text: {other:?}"),
        }
    }

    /// The headings of the sections `line` prints, in order.
    fn headings(e: &Engine, line: &str) -> Vec<String> {
        text(run(e, line))
            .lines()
            .filter_map(|line| line.strip_prefix("# ").map(str::to_string))
            .collect()
    }

    /// The value of `field` in what `line` prints.
    fn value(e: &Engine, line: &str, field: &str) -> String {
        let text = text(run(e, line));
        let found = text.lines().find_map(|line| line.strip_prefix(field)?.strip_prefix(':'));
        found.unwrap_or_else(|| panic!("no {field} in {text}")).to_string()
    }

    const ALL: [&str; 11] = [
        "Server", "Clients", "Memory", "Persistence", "Stats", "Replication", "CPU", "Hotkeys", "Errorstats",
        "Cluster", "Keyspace",
    ];

    #[test]
    fn sections_are_chosen_by_name_and_printed_in_one_order() {
        let e = engine();
        for line in ["INFO", "INFO default", "INFO ALL", "INFO everything", "INFO nosuch all"] {
            assert_eq!(headings(&e, line), ALL, "{line}");
        }
        assert_eq!(headings(&e, "INFO cpu KEYSPACE cpu"), ["CPU", "Keyspace"]);
        assert_eq!(headings(&e, "INFO stats server"), ["Server", "Stats"]);
        assert!(headings(&e, "INFO nosuch").is_empty());
        assert_eq!(text(run(&e, "INFO nosuch commandstats")), "");
        // Sections are parted by an empty line, and each line ends in CRLF.
        let two = text(run(&e, "INFO cluster replication"));
        assert!(two.starts_with("# Replication\r\nrole:master\r\nconnected_slaves:0\r\n"));
        assert!(two.contains("\r\n\r\n# Cluster\r\ncluster_enabled:0\r\n"));
        assert!(two.ends_with("# Cluster\r\ncluster_enabled:0\r\n"));
    }

    #[test]
    fn server_section_says_what_is_running() {
        let e = engine();
        assert_eq!(value(&e, "INFO server", "redis_version"), REDIS_VERSION);
        assert_eq!(value(&e, "INFO server", "redis_mode"), "standalone");
        assert_eq!(value(&e, "INFO server", "process_id"), std::process::id().to_string());
        let run_id = value(&e, "INFO server", "run_id");
        assert_eq!(run_id.len(), 40);
        assert!(run_id.bytes().all(|byte| byte.is_ascii_hexdigit()));
        assert_eq!(value(&e, "INFO server", "run_id"), run_id, "one run, one id");
        assert_ne!(value(&engine(), "INFO server", "run_id"), run_id);
        assert_eq!(value(&e, "INFO server", "uptime_in_days"), "0");
        let now = unix_micros();
        let reported: u128 = value(&e, "INFO server", "server_time_usec").parse().unwrap();
        assert!(reported >= now && reported < now + 60_000_000);
        // No port until a server listens for this engine.
        assert!(!text(run(&e, "INFO server")).contains("tcp_port"));
    }

    #[test]
    fn stats_count_lookups_and_expiries() {
        let e = engine();
        let stat = |field: &str| value(&e, "INFO stats", field);
        assert_eq!(stat("keyspace_hits"), "0");
        assert_eq!(stat("keyspace_misses"), "0");
        run(&e, "SET a 1");
        run(&e, "GET a");
        run(&e, "GET nokey");
        run(&e, "EXISTS a nokey other");
        run(&e, "MGET a nokey");
        run(&e, "TTL a");
        run(&e, "TTL nokey");
        assert_eq!(stat("keyspace_hits"), "4");
        assert_eq!(stat("keyspace_misses"), "5");
        // A key whose time has come is taken out by whoever finds it, or
        // by the sweep; either way it is counted once.
        run(&e, "SET gone 1 PX 10");
        run(&e, "SET swept 1 PX 10");
        run(&e, "HSET h f v g w");
        run(&e, "HPEXPIRE h 10 FIELDS 1 f");
        assert_eq!(run_at(&e, NOW + 20, "GET gone"), Resp::Null);
        assert_eq!(e.sweep(NOW + 20, 100), 2);
        let stat = |field: &str| value(&e, "INFO stats", field);
        assert_eq!(stat("expired_keys"), "2");
        assert_eq!(stat("expired_subkeys"), "1");
        assert_eq!(stat("keyspace_misses"), "6");
        assert_eq!(stat("evicted_keys"), "0");
    }

    #[test]
    fn keyspace_reports_the_average_time_to_live() {
        let e = engine();
        run(&e, "SET forever 1");
        assert_eq!(text(run(&e, "INFO keyspace")), "# Keyspace\r\ndb0:keys=1,expires=0,avg_ttl=0,subexpiry=0\r\n");
        run(&e, "SET a 1 PX 1000");
        run(&e, "SET b 1 PX 3000");
        assert_eq!(text(run(&e, "INFO keyspace")), "# Keyspace\r\ndb0:keys=3,expires=2,avg_ttl=2000,subexpiry=0\r\n");
        // Time passes for both.
        assert_eq!(
            text(run_at(&e, NOW + 500, "INFO keyspace")),
            "# Keyspace\r\ndb0:keys=3,expires=2,avg_ttl=1500,subexpiry=0\r\n"
        );
        // A key that has expired but is still held does not count.
        assert_eq!(
            text(run_at(&e, NOW + 1000, "INFO keyspace")),
            "# Keyspace\r\ndb0:keys=2,expires=1,avg_ttl=2000,subexpiry=0\r\n"
        );
        // Nor does one whose expiry is taken away, replaced or deleted.
        run(&e, "PERSIST b");
        assert_eq!(text(run(&e, "INFO keyspace")), "# Keyspace\r\ndb0:keys=3,expires=1,avg_ttl=1000,subexpiry=0\r\n");
        run(&e, "SET a 2");
        assert_eq!(text(run(&e, "INFO keyspace")), "# Keyspace\r\ndb0:keys=3,expires=0,avg_ttl=0,subexpiry=0\r\n");
        // Each database has its own average.
        let in_db = |db: u32, line: &str| {
            let args: Vec<Bytes> = line.split(' ').map(|word| Bytes::copy_from_slice(word.as_bytes())).collect();
            e.execute_in(db, &args, NOW)
        };
        in_db(3, "SET x 1 PX 600");
        in_db(0, "PEXPIRE forever 100");
        assert_eq!(
            text(run(&e, "INFO keyspace")),
            "# Keyspace\r\ndb0:keys=3,expires=1,avg_ttl=100,subexpiry=0\r\ndb3:keys=1,expires=1,avg_ttl=600,subexpiry=0\r\n"
        );
        run(&e, "FLUSHALL");
        assert_eq!(text(run(&e, "INFO keyspace")), "# Keyspace\r\n");
    }

    #[test]
    fn many_keys_sharing_a_time_keep_the_average_right() {
        // Enough keys on one time to move them into a bucket and back.
        let e = engine();
        for i in 0..40 {
            run(&e, &format!("SET same{i} 1 PX 1000"));
        }
        run(&e, "SET late 1 PX 42000");
        assert_eq!(value(&e, "INFO keyspace", "db0"), "keys=41,expires=41,avg_ttl=2000,subexpiry=0");
        for i in 0..39 {
            run(&e, &format!("DEL same{i}"));
        }
        assert_eq!(value(&e, "INFO keyspace", "db0"), "keys=2,expires=2,avg_ttl=21500,subexpiry=0");
        assert_eq!(e.sweep(NOW + 1000, 100), 1);
        assert_eq!(
            text(run_at(&e, NOW + 2000, "INFO keyspace")),
            "# Keyspace\r\ndb0:keys=1,expires=1,avg_ttl=40000,subexpiry=0\r\n"
        );
    }

    #[test]
    fn the_other_sections_say_what_cachyon_is() {
        let e = engine();
        assert_eq!(value(&e, "INFO clients", "connected_clients"), "0");
        assert_eq!(value(&e, "INFO clients", "maxclients"), "10000");
        assert_eq!(value(&e, "INFO clients", "blocked_clients"), "0");
        assert_eq!(value(&e, "INFO memory", "maxmemory"), "0");
        assert_eq!(value(&e, "INFO memory", "maxmemory_policy"), "noeviction");
        assert_eq!(value(&e, "INFO persistence", "loading"), "0");
        assert_eq!(value(&e, "INFO persistence", "aof_enabled"), "0");
        assert_eq!(value(&e, "INFO replication", "role"), "master");
        assert_eq!(value(&e, "INFO cluster", "cluster_enabled"), "0");
        assert_eq!(text(run(&e, "INFO hotkeys")), "# Hotkeys\r\n");
        run(&e, "HOTKEYS START METRICS 1 CPU");
        assert_eq!(value(&e, "INFO hotkeys", "hotkeys-tracking-active"), "1");
        run(&e, "HOTKEYS STOP");
        assert_eq!(value(&e, "INFO hotkeys", "hotkeys-tracking-active"), "0");
    }

    #[test]
    fn what_the_system_reports_is_read_where_it_can_be() {
        let e = engine();
        let memory = text(run(&e, "INFO memory"));
        let cpu = text(run(&e, "INFO cpu"));
        if cfg!(target_os = "linux") {
            let resident: u64 = value(&e, "INFO memory", "used_memory_rss").parse().unwrap();
            let total: u64 = value(&e, "INFO memory", "total_system_memory").parse().unwrap();
            assert!(resident > 0 && resident < total, "{memory}");
            let seconds: f64 = value(&e, "INFO cpu", "used_cpu_user").parse().unwrap();
            assert!(seconds >= 0.0, "{cpu}");
            assert!(cpu.contains("used_cpu_sys:"));
        } else {
            assert!(!memory.contains("used_memory_rss"));
            assert_eq!(cpu, "# CPU\r\n");
        }
    }

    #[test]
    fn sizes_are_written_for_people_as_redis_writes_them() {
        assert_eq!(human(0), "0B");
        assert_eq!(human(192), "192B");
        assert_eq!(human(32_768), "32.00K");
        assert_eq!(human(1_832_872), "1.75M");
        assert_eq!(human(8_321_376_256), "7.75G");
    }
}
