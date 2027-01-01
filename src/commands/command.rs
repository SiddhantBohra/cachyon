//! What Cachyon knows about its own commands, and the `COMMAND` command that
//! reports it.
//!
//! [`super::table`] holds the reference Redis's whole command table;
//! [`IMPLEMENTED`] says which of those commands Cachyon has. Together they
//! answer `COMMAND`, check a command when a transaction queues it
//! ([`check`]), and say which keys a command names ([`keys`]), which is how
//! `EXEC` knows the shards to lock ([`shards`]).

use super::keyspace::glob_match;
use super::table::{self, BeginSearch, Command, FindKeys};
use crate::engine::{c_str, error_from_bytes, unknown_command, wrong_arity, Reply, SYNTAX};
use crate::resp::Resp;
use bytes::Bytes;

/// Every command and subcommand Cachyon implements, by its
/// [`Command::name`], sorted. A subcommand is listed with its container
/// (`CLIENT|ID` and `CLIENT`).
///
/// `COMMAND` reports exactly these, and a transaction queues nothing else.
/// The test `server::tests::implemented_list_is_exact` keeps the list true:
/// every name here must be answered with something other than "unknown
/// command", and every other command of the table must not be. A command
/// added to the engine goes here, and into the samples of
/// `transaction::tests::every_command_runs_inside_exec`.
pub(crate) static IMPLEMENTED: &[&str] = &[
    "ACL",
    "ACL|CAT",
    "ACL|DELUSER",
    "ACL|DRYRUN",
    "ACL|GENPASS",
    "ACL|GETUSER",
    "ACL|HELP",
    "ACL|LIST",
    "ACL|LOAD",
    "ACL|LOG",
    "ACL|SAVE",
    "ACL|SETUSER",
    "ACL|USERS",
    "ACL|WHOAMI",
    "APPEND",
    "ARCOUNT",
    "ARDEL",
    "ARDELRANGE",
    "ARGET",
    "ARGETRANGE",
    "ARGREP",
    "ARINFO",
    "ARINSERT",
    "ARLASTITEMS",
    "ARLEN",
    "ARMGET",
    "ARMSET",
    "ARNEXT",
    "AROP",
    "ARRING",
    "ARSCAN",
    "ARSEEK",
    "ARSET",
    "ASKING",
    "AUTH",
    "BGREWRITEAOF",
    "BGSAVE",
    "BITCOUNT",
    "BITFIELD",
    "BITFIELD_RO",
    "BITOP",
    "BITPOS",
    "BITRANGEINTARRAY",
    "BLESS",
    "BLESS|CLEAR",
    "BLESS|GET",
    "BLESS|SCAN",
    "BLESS|SET",
    "BLMOVE",
    "BLMOVEM",
    "BLMPOP",
    "BLPOP",
    "BRPOP",
    "BRPOPLPUSH",
    "BZMOVE",
    "BZMPOP",
    "BZPOPMAX",
    "BZPOPMIN",
    "CLIENT",
    "CLIENT|CACHING",
    "CLIENT|GETNAME",
    "CLIENT|GETREDIR",
    "CLIENT|HELP",
    "CLIENT|ID",
    "CLIENT|INFO",
    "CLIENT|KILL",
    "CLIENT|LIST",
    "CLIENT|NO-EVICT",
    "CLIENT|NO-TOUCH",
    "CLIENT|PAUSE",
    "CLIENT|REPLY",
    "CLIENT|SETINFO",
    "CLIENT|SETNAME",
    "CLIENT|TRACKING",
    "CLIENT|TRACKINGINFO",
    "CLIENT|UNBLOCK",
    "CLIENT|UNPAUSE",
    "CLUSTER",
    "CLUSTER|ADDSLOTS",
    "CLUSTER|ADDSLOTSRANGE",
    "CLUSTER|BUMPEPOCH",
    "CLUSTER|COUNT-FAILURE-REPORTS",
    "CLUSTER|COUNTKEYSINSLOT",
    "CLUSTER|DELSLOTS",
    "CLUSTER|DELSLOTSRANGE",
    "CLUSTER|FAILOVER",
    "CLUSTER|FLUSHSLOTS",
    "CLUSTER|FORGET",
    "CLUSTER|GETKEYSINSLOT",
    "CLUSTER|HELP",
    "CLUSTER|INFO",
    "CLUSTER|KEYSLOT",
    "CLUSTER|LINKS",
    "CLUSTER|MEET",
    "CLUSTER|MIGRATION",
    "CLUSTER|MYID",
    "CLUSTER|MYSHARDID",
    "CLUSTER|NODES",
    "CLUSTER|REPLICAS",
    "CLUSTER|REPLICATE",
    "CLUSTER|RESET",
    "CLUSTER|SAVECONFIG",
    "CLUSTER|SET-CONFIG-EPOCH",
    "CLUSTER|SETSLOT",
    "CLUSTER|SHARDS",
    "CLUSTER|SLAVES",
    "CLUSTER|SLOT-STATS",
    "CLUSTER|SLOTS",
    "CLUSTER|SYNCSLOTS",
    "COMMAND",
    "COMMAND|COUNT",
    "COMMAND|DOCS",
    "COMMAND|GETKEYS",
    "COMMAND|GETKEYSANDFLAGS",
    "COMMAND|HELP",
    "COMMAND|INFO",
    "COMMAND|LIST",
    "CONFIG",
    "CONFIG|GET",
    "CONFIG|HELP",
    "CONFIG|RESETSTAT",
    "CONFIG|REWRITE",
    "CONFIG|SET",
    "COPY",
    "DBSIZE",
    "DEBUG",
    "DECR",
    "DECRBY",
    "DEL",
    "DELEX",
    "DIGEST",
    "DISCARD",
    "DUMP",
    "ECHO",
    "EVAL",
    "EVALSHA",
    "EVALSHA_RO",
    "EVAL_RO",
    "EXEC",
    "EXISTS",
    "EXPIRE",
    "EXPIREAT",
    "EXPIRETIME",
    "FCALL",
    "FCALL_RO",
    "FLUSHALL",
    "FLUSHDB",
    "FUNCTION",
    "FUNCTION|DELETE",
    "FUNCTION|DUMP",
    "FUNCTION|FLUSH",
    "FUNCTION|HELP",
    "FUNCTION|KILL",
    "FUNCTION|LIST",
    "FUNCTION|LOAD",
    "FUNCTION|RESTORE",
    "FUNCTION|STATS",
    "GEOADD",
    "GEODIST",
    "GEOHASH",
    "GEOPOS",
    "GEORADIUS",
    "GEORADIUSBYMEMBER",
    "GEORADIUSBYMEMBER_RO",
    "GEORADIUS_RO",
    "GEOSEARCH",
    "GEOSEARCHSTORE",
    "GET",
    "GETBIT",
    "GETDEL",
    "GETEX",
    "GETRANGE",
    "GETSET",
    "HDEL",
    "HELLO",
    "HEXISTS",
    "HEXPIRE",
    "HEXPIREAT",
    "HEXPIRETIME",
    "HGET",
    "HGETALL",
    "HGETDEL",
    "HGETEX",
    "HIMPORT",
    "HIMPORT|DISCARD",
    "HIMPORT|DISCARDALL",
    "HIMPORT|PREPARE",
    "HIMPORT|SET",
    "HINCRBY",
    "HINCRBYFLOAT",
    "HKEYS",
    "HLEN",
    "HMGET",
    "HMSET",
    "HOTKEYS",
    "HOTKEYS|GET",
    "HOTKEYS|HELP",
    "HOTKEYS|RESET",
    "HOTKEYS|START",
    "HOTKEYS|STOP",
    "HPERSIST",
    "HPEXPIRE",
    "HPEXPIREAT",
    "HPEXPIRETIME",
    "HPTTL",
    "HRANDFIELD",
    "HSCAN",
    "HSET",
    "HSETEX",
    "HSETNX",
    "HSTRLEN",
    "HTTL",
    "HVALS",
    "INCR",
    "INCRBY",
    "INCRBYFLOAT",
    "INCREX",
    "INFO",
    "JSON.ARRAPPEND",
    "JSON.ARRINDEX",
    "JSON.ARRINSERT",
    "JSON.ARRLEN",
    "JSON.ARRPOP",
    "JSON.ARRTRIM",
    "JSON.CLEAR",
    "JSON.DEBUG",
    "JSON.DEL",
    "JSON.FORGET",
    "JSON.GET",
    "JSON.MERGE",
    "JSON.MGET",
    "JSON.MSET",
    "JSON.NUMINCRBY",
    "JSON.NUMMULTBY",
    "JSON.NUMPOWBY",
    "JSON.OBJKEYS",
    "JSON.OBJLEN",
    "JSON.RESP",
    "JSON.SET",
    "JSON.STRAPPEND",
    "JSON.STRLEN",
    "JSON.TOGGLE",
    "JSON.TYPE",
    "KEYS",
    "LASTSAVE",
    "LATENCY",
    "LATENCY|DOCTOR",
    "LATENCY|GRAPH",
    "LATENCY|HELP",
    "LATENCY|HISTOGRAM",
    "LATENCY|HISTORY",
    "LATENCY|LATEST",
    "LATENCY|RESET",
    "LCS",
    "LINDEX",
    "LINSERT",
    "LLEN",
    "LMOVE",
    "LMOVEM",
    "LMPOP",
    "LOLWUT",
    "LPOP",
    "LPOS",
    "LPUSH",
    "LPUSHX",
    "LRANGE",
    "LREM",
    "LSET",
    "LTRIM",
    "MEMORY",
    "MEMORY|DOCTOR",
    "MEMORY|HELP",
    "MEMORY|MALLOC-STATS",
    "MEMORY|PURGE",
    "MEMORY|STATS",
    "MEMORY|USAGE",
    "MGET",
    "MIGRATE",
    "MONITOR",
    "MOVE",
    "MSET",
    "MSETEX",
    "MSETNX",
    "MULTI",
    "OBJECT",
    "OBJECT|ENCODING",
    "OBJECT|FREQ",
    "OBJECT|HELP",
    "OBJECT|IDLETIME",
    "OBJECT|REFCOUNT",
    "PERSIST",
    "PEXPIRE",
    "PEXPIREAT",
    "PEXPIRETIME",
    "PFADD",
    "PFCOUNT",
    "PFDEBUG",
    "PFMERGE",
    "PFSELFTEST",
    "PING",
    "PSETEX",
    "PSUBSCRIBE",
    "PSYNC",
    "PTTL",
    "PUBLISH",
    "PUBSUB",
    "PUBSUB|CHANNELS",
    "PUBSUB|HELP",
    "PUBSUB|NUMPAT",
    "PUBSUB|NUMSUB",
    "PUBSUB|SHARDCHANNELS",
    "PUBSUB|SHARDNUMSUB",
    "PUNSUBSCRIBE",
    "QUIT",
    "RANDOMKEY",
    "READONLY",
    "READWRITE",
    "RENAME",
    "RENAMENX",
    "REPLCONF",
    "REPLICAOF",
    "RESET",
    "RESTORE",
    "RESTORE-ASKING",
    "ROLE",
    "RPOP",
    "RPOPLPUSH",
    "RPUSH",
    "RPUSHX",
    "SADD",
    "SADDEX",
    "SAVE",
    "SCAN",
    "SCARD",
    "SCRIPT",
    "SCRIPT|DEBUG",
    "SCRIPT|EXISTS",
    "SCRIPT|FLUSH",
    "SCRIPT|HELP",
    "SCRIPT|KILL",
    "SCRIPT|LOAD",
    "SDIFF",
    "SDIFFCARD",
    "SDIFFSTORE",
    "SELECT",
    "SET",
    "SETBIT",
    "SETEX",
    "SETNX",
    "SETRANGE",
    "SEXPIRE",
    "SEXPIREAT",
    "SEXPIRETIME",
    "SHUTDOWN",
    "SINTER",
    "SINTERCARD",
    "SINTERSTORE",
    "SISMEMBER",
    "SLAVEOF",
    "SLOWLOG",
    "SLOWLOG|GET",
    "SLOWLOG|HELP",
    "SLOWLOG|LEN",
    "SLOWLOG|RESET",
    "SMEMBERS",
    "SMISMEMBER",
    "SMOVE",
    "SORT",
    "SORT_RO",
    "SPERSIST",
    "SPEXPIRE",
    "SPEXPIREAT",
    "SPEXPIRETIME",
    "SPOP",
    "SPTTL",
    "SPUBLISH",
    "SRANDMEMBER",
    "SREM",
    "SSCAN",
    "SSUBSCRIBE",
    "STRLEN",
    "STTL",
    "SUBSCRIBE",
    "SUBSTR",
    "SUNION",
    "SUNIONCARD",
    "SUNIONSTORE",
    "SUNSUBSCRIBE",
    "SWAPDB",
    "SYNC",
    "TIME",
    "TOUCH",
    "TRIMSLOTS",
    "TTL",
    "TYPE",
    "UNLINK",
    "UNSUBSCRIBE",
    "UNWATCH",
    "VADD",
    "VCARD",
    "VDIM",
    "VEMB",
    "VGETATTR",
    "VINFO",
    "VISMEMBER",
    "VLINKS",
    "VRANDMEMBER",
    "VRANGE",
    "VREM",
    "VSETATTR",
    "VSIM",
    "WAIT",
    "WAITAOF",
    "WATCH",
    "XACK",
    "XACKDEL",
    "XADD",
    "XAUTOCLAIM",
    "XCFGSET",
    "XCLAIM",
    "XDEL",
    "XDELEX",
    "XGROUP",
    "XGROUP|CREATE",
    "XGROUP|CREATECONSUMER",
    "XGROUP|DELCONSUMER",
    "XGROUP|DESTROY",
    "XGROUP|HELP",
    "XGROUP|SETID",
    "XIDMPRECORD",
    "XINFO",
    "XINFO|CONSUMERS",
    "XINFO|GROUPS",
    "XINFO|HELP",
    "XINFO|STREAM",
    "XLEN",
    "XNACK",
    "XPENDING",
    "XRANGE",
    "XREAD",
    "XREADGROUP",
    "XREVRANGE",
    "XSETID",
    "XTRIM",
    "ZADD",
    "ZCARD",
    "ZCOUNT",
    "ZDIFF",
    "ZDIFFSTORE",
    "ZINCRBY",
    "ZINTER",
    "ZINTERCARD",
    "ZINTERSTORE",
    "ZLEXCOUNT",
    "ZMOVE",
    "ZMOVEMEMBER",
    "ZMPOP",
    "ZMSCORE",
    "ZPOPMAX",
    "ZPOPMIN",
    "ZRANDMEMBER",
    "ZRANGE",
    "ZRANGEBYLEX",
    "ZRANGEBYSCORE",
    "ZRANGESTORE",
    "ZRANK",
    "ZREM",
    "ZREMRANGEBYLEX",
    "ZREMRANGEBYRANK",
    "ZREMRANGEBYSCORE",
    "ZREVRANGE",
    "ZREVRANGEBYLEX",
    "ZREVRANGEBYSCORE",
    "ZREVRANK",
    "ZSCAN",
    "ZSCORE",
    "ZUNION",
    "ZUNIONSTORE",
];

/// Longest `CONTAINER|SUBCOMMAND` a lookup can match; longer names name no
/// command, so they are not even copied.
const MAX_NAME: usize = 64;

/// The implemented command called `name` (in any case), or its subcommand
/// `subcommand` if one is given.
fn find(name: &[u8], subcommand: Option<&[u8]>) -> Option<&'static Command> {
    // A top-level name never holds the separator: `COMMAND INFO client|id`
    // names a subcommand, but `client|id foo` is no command.
    if name.contains(&b'|') || subcommand.is_some_and(|sub| sub.contains(&b'|')) {
        return None;
    }
    let mut buffer = [0u8; MAX_NAME];
    let length = name.len() + subcommand.map_or(0, |sub| sub.len() + 1);
    let upper = buffer.get_mut(..length)?;
    upper[..name.len()].copy_from_slice(name);
    if let Some(sub) = subcommand {
        upper[name.len()] = b'|';
        upper[name.len() + 1..].copy_from_slice(sub);
    }
    upper.make_ascii_uppercase();
    IMPLEMENTED
        .binary_search_by(|listed| listed.as_bytes().cmp(upper))
        .ok()?;
    table::lookup(upper)
}

/// The implemented command or subcommand that `args` (a whole command)
/// invokes: `CLIENT ID` is `client|id`, and a container with no argument is
/// the container itself. `None` if it is not implemented.
fn invoked(args: &[Bytes]) -> Option<&'static Command> {
    let (name, rest) = args.split_first()?;
    of_words(name, rest.first().map(|subcommand| &subcommand[..]))
}

/// [`invoked`], of a command's first word and its second, if it has one:
/// what `CLIENT LIST` says a connection's last command was.
pub(crate) fn of_words(name: &[u8], second: Option<&[u8]>) -> Option<&'static Command> {
    let command = find(name, None)?;
    match second {
        Some(subcommand) if !command.subcommands.is_empty() => find(name, Some(subcommand)),
        _ => Some(command),
    }
}

pub(crate) fn has_flag(command: &Command, flag: &str) -> bool {
    command.flags.contains(&flag)
}

/// Whether a command of `count` arguments (its name included) fits
/// `command`'s arity.
fn arity_fits(command: &Command, count: usize) -> bool {
    let count = i64::try_from(count).unwrap_or(i64::MAX);
    let arity = i64::from(command.arity);
    if arity >= 0 {
        count == arity
    } else {
        count >= -arity
    }
}

/// Redis's reply to a subcommand its container does not have.
fn unknown_subcommand(container: &Command, subcommand: &[u8]) -> Resp {
    let subcommand = c_str(subcommand);
    let subcommand = &subcommand[..subcommand.len().min(128)];
    let message = [
        b"ERR unknown subcommand '",
        subcommand,
        b"'. Try ",
        container.name.as_bytes(),
        b" HELP.",
    ]
    .concat();
    error_from_bytes(&message)
}

/// The row of the command `args` invokes, checked the way Redis checks
/// every command before it does anything else with it: the command must
/// exist (and, if it is a container, the subcommand too) and have the right
/// number of arguments. The errors are the reference's, word for word.
pub(crate) fn describe(args: &[Bytes]) -> Result<&'static Command, Resp> {
    let Some((name, rest)) = args.split_first() else {
        return Err(Resp::error("ERR empty command"));
    };
    let Some(mut command) = find(name, None) else {
        return Err(unknown_command(name, rest));
    };
    if !arity_fits(command, args.len()) {
        return Err(wrong_arity(command.spelling));
    }
    // A container with no argument (only COMMAND's arity allows that) is
    // the container's own command.
    if let (false, Some(subcommand)) = (command.subcommands.is_empty(), rest.first()) {
        command = match find(name, Some(subcommand)) {
            Some(subcommand) => subcommand,
            None => return Err(unknown_subcommand(command, subcommand)),
        };
        if !arity_fits(command, args.len()) {
            return Err(wrong_arity(command.spelling));
        }
    }
    Ok(command)
}

/// Check `args` the way Redis checks a command before queueing it in a
/// transaction, and return its row: [`describe`]'s checks, and the command
/// must be allowed inside `MULTI`.
pub(crate) fn check(args: &[Bytes]) -> Result<&'static Command, Resp> {
    let command = describe(args)?;
    if has_flag(command, "no_multi") {
        return Err(Resp::error("ERR Command not allowed inside a transaction"));
    }
    Ok(command)
}

// ---------------------------------------------------------------- scripts

/// Why a script may not call a command.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Refused {
    /// There is no such command, or no such subcommand.
    Unknown,
    /// It has the wrong number of arguments.
    Arity,
    /// It is one of those no script may call (`noscript`).
    NotFromScripts,
    /// It writes, and the script may not.
    Writes,
}

impl Refused {
    /// What `redis.call` is told, word for word as on the reference.
    pub(crate) fn message(self) -> &'static str {
        match self {
            Refused::Unknown => "ERR Unknown Redis command called from script",
            Refused::Arity => "ERR Wrong number of args calling Redis command from script",
            Refused::NotFromScripts => "ERR This Redis command is not allowed from script",
            Refused::Writes => "ERR Write commands are not allowed from read-only scripts.",
        }
    }
}

/// The commands the reference marks as ones that may replicate though they
/// do not write, which a read-only script may not call either. The flag is
/// not among those `COMMAND INFO` prints, so it is not in the table.
const MAY_REPLICATE: &[&str] = &["PFCOUNT", "PFDEBUG", "PUBLISH", "SPUBLISH"];

/// Whether `command` writes or may be replicated: what `CLIENT PAUSE ...
/// WRITE` holds. The reference marks the commands that run a script that
/// may write as ones that may replicate too.
pub(crate) fn may_replicate(command: &Command) -> bool {
    has_flag(command, "write")
        || MAY_REPLICATE.contains(&command.name)
        || (has_flag(command, "script_runner") && !has_flag(command, "readonly"))
}

/// Whether `command` directly mutates keyspace state and must be refused on a
/// read-only replica (`READONLY`) or when `min-replicas-to-write` is not met
/// (`NOREPLICAS`). Script runners (`EVAL`/`EVALSHA`/`FCALL`) are allowed to
/// start on read-only replicas and are checked per command inside the script,
/// matching Redis.
pub(crate) fn is_write(command: &Command) -> bool {
    has_flag(command, "write")
}

/// The row of the command `args` invokes, without any check but that it
/// exists: for `redis.acl_check_cmd`, and for a server that is busy.
pub(crate) fn lookup(args: &[Bytes]) -> Result<&'static Command, Refused> {
    let (name, rest) = args.split_first().ok_or(Refused::Unknown)?;
    let command = find(name, None).ok_or(Refused::Unknown)?;
    let command = match rest.first() {
        Some(subcommand) if !command.subcommands.is_empty() => {
            find(name, Some(subcommand)).ok_or(Refused::Unknown)?
        }
        _ => command,
    };
    if !arity_fits(command, args.len()) {
        return Err(Refused::Arity);
    }
    Ok(command)
}

/// Check `args` the way the reference checks a command a script calls,
/// in its order: the command exists, has the right number of arguments, may
/// be called from a script, and does not write if the script may not
/// (`read_only`). The row comes back with whether the command is one that
/// writes: from the first such command on, a script cannot be killed.
pub(crate) fn from_script(args: &[Bytes], read_only: bool) -> Result<(&'static Command, bool), Refused> {
    let command = lookup(args)?;
    if has_flag(command, "noscript") {
        return Err(Refused::NotFromScripts);
    }
    let writes = has_flag(command, "write");
    if read_only && (writes || MAY_REPLICATE.contains(&command.name)) {
        return Err(Refused::Writes);
    }
    Ok((command, writes))
}

/// Whether a server that is busy with a script still runs `command`.
pub(crate) fn allowed_when_busy(command: &Command) -> bool {
    has_flag(command, "allow_busy")
}

// ------------------------------------------------------------------- keys

/// A command's keys could not be found: its arguments do not fit its key
/// specifications, or a specification says the keys are not in a place it
/// can describe.
#[derive(Debug, PartialEq, Eq)]
pub(crate) struct NoKeys;

/// Where `command`'s keys are in `args` (the whole command, name first), as
/// (argument index, the key specification's flags), in specification order.
/// This is Redis's `getKeysUsingKeySpecs`.
pub(crate) fn key_positions(
    command: &Command,
    args: &[Bytes],
) -> Result<Vec<(usize, &'static [&'static str])>, NoKeys> {
    let count = i64::try_from(args.len()).map_err(|_| NoKeys)?;
    let mut found = Vec::new();
    for spec in command.key_specs {
        if spec.flags.contains(&"not_key") {
            continue;
        }
        let mut first = match spec.begin {
            BeginSearch::Index(index) => i64::from(index),
            BeginSearch::Keyword { keyword, startfrom } => {
                // Forwards from `startfrom`, or backwards from that far
                // before the end. As in Redis, the search stops one short
                // of the far end.
                let (start, end, step) = if startfrom > 0 {
                    (i64::from(startfrom), count - 1, 1)
                } else {
                    (count + i64::from(startfrom), 1, -1)
                };
                let mut at = start;
                let mut first = None;
                while at != end && at >= 1 && at < count {
                    if c_str(&args[at as usize]).eq_ignore_ascii_case(keyword.as_bytes()) {
                        first = Some(at + 1);
                        break;
                    }
                    at += step;
                }
                match first {
                    Some(first) => first,
                    // The keyword is optional: no keys from this one.
                    None => continue,
                }
            }
            BeginSearch::Unknown => return Err(NoKeys),
        };
        let (last, step) = match spec.find {
            FindKeys::Range { lastkey, keystep, limit } => {
                let last = if lastkey >= 0 {
                    first + i64::from(lastkey)
                } else if limit == 0 {
                    count + i64::from(lastkey)
                } else {
                    first + ((count - first) / i64::from(limit) + i64::from(lastkey))
                };
                (last, keystep)
            }
            FindKeys::Keynum { keynumidx, firstkey, keystep } => {
                if i64::from(keynumidx) >= count - first {
                    continue;
                }
                let number = crate::engine::parse_i64(&args[(first + i64::from(keynumidx)) as usize])
                    .filter(|number| *number >= 0)
                    .ok_or(NoKeys)?;
                first += i64::from(firstkey);
                // `number` keys, `keystep` apart (MSETEX's are two apart,
                // each followed by its value).
                let span = number.checked_sub(1).and_then(|n| n.checked_mul(i64::from(keystep.max(1))));
                (span.and_then(|span| first.checked_add(span)).ok_or(NoKeys)?, keystep)
            }
            FindKeys::Unknown => return Err(NoKeys),
        };
        if last >= count || last < first || first >= count || step < 1 {
            return Err(NoKeys);
        }
        found.extend(
            (first..=last)
                .step_by(step as usize)
                .map(|at| (at as usize, spec.flags)),
        );
    }
    Ok(found)
}

/// The keys `args` (a whole command, implemented or not checked) names,
/// according to `command`'s key specifications.
pub(crate) fn keys<'a>(command: &Command, args: &'a [Bytes]) -> Result<Vec<&'a Bytes>, NoKeys> {
    Ok(key_positions(command, args)?
        .into_iter()
        .map(|(at, _)| &args[at])
        .collect())
}

/// The shards a command needs locked to run inside a transaction.
#[derive(Debug, PartialEq, Eq)]
pub(crate) enum Shards<'a> {
    /// None: the command does not touch the key space.
    None,
    /// The shards of these keys.
    Of(Vec<&'a Bytes>),
    /// Every shard.
    All,
}

/// Commands with no key that are known not to touch the key space, besides
/// those Redis itself files under `@connection` or `@transaction` (PING,
/// ECHO, SELECT, HELLO, AUTH, RESET, QUIT, CLIENT, COMMAND; UNWATCH):
/// TIME reads the clock, CONFIG reads or refuses constant settings, OBJECT
/// HELP prints a fixed text, PFSELFTEST works on values of its own and
/// SCRIPT is about the scripts the server keeps, not about keys. So is
/// what FUNCTION reads; what it changes is changed under a shard's lock
/// (see `crate::scripting`), and those subcommands are not here.
const KEYLESS_AND_STORELESS: &[&str] = &[
    "ACL|CAT", "ACL|DELUSER", "ACL|DRYRUN", "ACL|GENPASS", "ACL|GETUSER", "ACL|HELP", "ACL|LIST", "ACL|LOAD",
    "ACL|LOG", "ACL|SAVE", "ACL|SETUSER", "ACL|USERS", "ACL|WHOAMI",
    "CLUSTER|ADDSLOTS", "CLUSTER|ADDSLOTSRANGE", "CLUSTER|BUMPEPOCH", "CLUSTER|COUNT-FAILURE-REPORTS",
    "CLUSTER|DELSLOTS", "CLUSTER|DELSLOTSRANGE", "CLUSTER|FAILOVER", "CLUSTER|FLUSHSLOTS",
    "CLUSTER|FORGET", "CLUSTER|HELP", "CLUSTER|INFO", "CLUSTER|KEYSLOT", "CLUSTER|LINKS",
    "CLUSTER|MEET", "CLUSTER|MIGRATION", "CLUSTER|MYID", "CLUSTER|MYSHARDID", "CLUSTER|NODES",
    "CLUSTER|REPLICAS", "CLUSTER|REPLICATE", "CLUSTER|SAVECONFIG", "CLUSTER|SET-CONFIG-EPOCH",
    "CLUSTER|SHARDS", "CLUSTER|SLAVES", "CLUSTER|SLOTS", "CLUSTER|SYNCSLOTS",
    "CONFIG|GET", "CONFIG|HELP", "CONFIG|REWRITE", "CONFIG|SET",
    "HIMPORT|DISCARD", "HIMPORT|DISCARDALL", "HIMPORT|PREPARE",
    "HOTKEYS|GET", "HOTKEYS|HELP",
    "HOTKEYS|RESET", "HOTKEYS|START", "HOTKEYS|STOP", "LOLWUT", "MEMORY|HELP", "MEMORY|MALLOC-STATS",
    "MEMORY|PURGE", "REPLCONF", "REPLICAOF", "ROLE", "SLAVEOF", "FUNCTION|DUMP", "FUNCTION|HELP", "FUNCTION|KILL", "FUNCTION|LIST",
    "FUNCTION|STATS", "OBJECT|HELP", "PFSELFTEST", "PUBSUB|HELP", "SCRIPT|DEBUG", "SCRIPT|EXISTS",
    "SCRIPT|FLUSH", "SCRIPT|HELP", "SCRIPT|KILL", "SCRIPT|LOAD", "TIME", "XGROUP|HELP", "XINFO|HELP",
    // Inside `EXEC` these only ask the snapshot thread, or read a time.
    "BGREWRITEAOF", "BGSAVE", "LASTSAVE",
    // What the server tells about itself: see `crate::diagnostics`. (DEBUG is
    // not here: it sleeps on every shard, and reads and makes keys.)
    "LATENCY|DOCTOR", "LATENCY|GRAPH", "LATENCY|HELP", "LATENCY|HISTOGRAM", "LATENCY|HISTORY",
    "LATENCY|LATEST", "LATENCY|RESET", "MONITOR", "SLOWLOG|GET", "SLOWLOG|HELP", "SLOWLOG|LEN",
    "SLOWLOG|RESET",
];

/// Which shards `args` (a whole command, already accepted by [`check`])
/// must find locked when it runs inside `EXEC`.
///
/// A command with key specifications needs the shards of the keys they
/// yield. Every shard is locked instead, to stay on the safe side, when
///
/// * the keys cannot be found from the arguments (a specification is
///   incomplete, or the arguments do not fit it, in which case the command
///   is about to fail anyway);
/// * the command has no key specification and is not known to leave the key
///   space alone: FLUSHALL, FLUSHDB, KEYS, SCAN, DBSIZE and INFO walk all of
///   it, and so might any keyless command added later, which is why the
///   list of exceptions ([`KEYLESS_AND_STORELESS`], plus the ACL categories
///   `@connection` and `@transaction`) names those that do *not* need it.
///
/// `transaction::tests::every_command_runs_inside_exec` runs every
/// implemented command under exactly these locks and fails if one of them
/// asks for a shard it was not given.
pub(crate) fn shards(args: &[Bytes]) -> Shards<'_> {
    let Some(command) = invoked(args) else {
        return Shards::All;
    };
    // A script may name keys it did not declare, and call commands that
    // walk the whole key space: see `crate::scripting`.
    if has_flag(command, "script_runner") {
        return Shards::All;
    }
    // Pub/sub is about connections, not keys: a shard channel stands where
    // a key would in SPUBLISH and SSUBSCRIBE, and is not one.
    if command.acl_categories.contains(&"@pubsub") {
        return Shards::None;
    }
    if command.key_specs.is_empty() {
        let storeless = KEYLESS_AND_STORELESS.contains(&command.name)
            || command
                .acl_categories
                .iter()
                .any(|category| matches!(*category, "@connection" | "@transaction"));
        return if storeless { Shards::None } else { Shards::All };
    }
    match keys(command, args) {
        Ok(keys) => Shards::Of(keys),
        Err(NoKeys) => Shards::All,
    }
}

// ---------------------------------------------------------------- COMMAND

/// The `COMMAND INFO` entry of `command`, as the reference sends it (with
/// subcommands in name order; the reference's order is that of a hash
/// table).
fn info_entry(command: &Command) -> Resp {
    // Sets and maps to a RESP3 client, arrays to a RESP2 one.
    let statuses =
        |items: &[&'static str]| Resp::Set(items.iter().map(|item| Resp::simple(item)).collect());
    let pair = |name: &'static str, value: i32| [Resp::bulk(name), Resp::Integer(i64::from(value))];
    let key_specs = command
        .key_specs
        .iter()
        .map(|spec| {
            let (begin_type, begin) = match spec.begin {
                BeginSearch::Index(index) => ("index", pair("index", index).to_vec()),
                BeginSearch::Keyword { keyword, startfrom } => (
                    "keyword",
                    [vec![Resp::bulk("keyword"), Resp::bulk(keyword)], pair("startfrom", startfrom).to_vec()]
                        .concat(),
                ),
                BeginSearch::Unknown => ("unknown", Vec::new()),
            };
            let (find_type, find) = match spec.find {
                FindKeys::Range { lastkey, keystep, limit } => (
                    "range",
                    [pair("lastkey", lastkey), pair("keystep", keystep), pair("limit", limit)].concat(),
                ),
                FindKeys::Keynum { keynumidx, firstkey, keystep } => (
                    "keynum",
                    [pair("keynumidx", keynumidx), pair("firstkey", firstkey), pair("keystep", keystep)]
                        .concat(),
                ),
                FindKeys::Unknown => ("unknown", Vec::new()),
            };
            let search = |kind: &'static str, spec: Vec<Resp>| {
                Resp::Map(vec![
                    Resp::bulk("type"),
                    Resp::bulk(kind),
                    Resp::bulk("spec"),
                    Resp::Map(spec),
                ])
            };
            let mut entry = Vec::with_capacity(8);
            if let Some(notes) = spec.notes {
                entry.extend([Resp::bulk("notes"), Resp::bulk(notes)]);
            }
            entry.extend([
                Resp::bulk("flags"),
                statuses(spec.flags),
                Resp::bulk("begin_search"),
                search(begin_type, begin),
                Resp::bulk("find_keys"),
                search(find_type, find),
            ]);
            Resp::Map(entry)
        })
        .collect();
    let subcommands: Vec<Resp> = command
        .subcommands
        .iter()
        .filter_map(|name| table::lookup(name.as_bytes()))
        .map(info_entry)
        .collect();
    Resp::Array(vec![
        Resp::bulk(command.spelling),
        Resp::Integer(i64::from(command.arity)),
        statuses(command.flags),
        Resp::Integer(i64::from(command.first_key)),
        Resp::Integer(i64::from(command.last_key)),
        Resp::Integer(i64::from(command.key_step)),
        statuses(command.acl_categories),
        Resp::Set(command.tips.iter().map(|tip| Resp::bulk(*tip)).collect()),
        Resp::Set(key_specs),
        // The reference's own asymmetry: an empty set, or an array of entries.
        if subcommands.is_empty() { Resp::Set(subcommands) } else { Resp::Array(subcommands) },
    ])
}

/// The implemented rows: commands only, or subcommands too.
fn implemented(subcommands: bool) -> impl Iterator<Item = &'static Command> {
    IMPLEMENTED
        .iter()
        .filter(move |name| subcommands || !name.contains('|'))
        .filter_map(|name| table::lookup(name.as_bytes()))
}

/// What `COMMAND HELP` prints.
const HELP: &[&str] = &[
    "COMMAND <subcommand> [<arg> [value] [opt] ...]. Subcommands are:",
    "(no subcommand)",
    "    Return details about all Redis commands.",
    "COUNT",
    "    Return the total number of commands in this Redis server.",
    "LIST",
    "    Return a list of all commands in this Redis server.",
    "INFO [<command-name> ...]",
    "    Return details about multiple Redis commands.",
    "    If no command names are given, documentation details for all",
    "    commands are returned.",
    "DOCS [<command-name> ...]",
    "    Return documentation details about multiple Redis commands.",
    "    If no command names are given, documentation details for all",
    "    commands are returned.",
    "GETKEYS <full-command>",
    "    Return the keys from a full Redis command.",
    "GETKEYSANDFLAGS <full-command>",
    "    Return the keys and the access flags from a full Redis command.",
    "HELP",
    "    Print this help.",
];

/// `COMMAND [COUNT | LIST [FILTERBY ...] | INFO [name ...] | DOCS [name ...]
/// | GETKEYS command | GETKEYSANDFLAGS command | HELP]`
///
/// Only the commands Cachyon implements ([`IMPLEMENTED`]) are reported, so
/// a client that asks what the server can do is told the truth; each one's
/// entry is the reference's own. Two things differ from the reference on
/// purpose:
///
/// * the order of commands, and of subcommands within an entry, is by name
///   (the reference's is that of a hash table, different on every start);
/// * `COMMAND DOCS` answers with an empty map, for every name: the
///   documentation is some 180 kB of prose that no command depends on, and
///   clients that ask for it (`redis-cli`, for its hints) treat a missing
///   entry as "no documentation".
pub(crate) fn command(args: &[Bytes]) -> Reply {
    let Some((subcommand, rest)) = args.split_first() else {
        return Ok(Resp::Array(implemented(false).map(info_entry).collect()));
    };
    let container = table::lookup(b"COMMAND").expect("COMMAND is in the table");
    let Some(row) = find(b"COMMAND", Some(subcommand)) else {
        return Err(unknown_subcommand(container, subcommand));
    };
    if !arity_fits(row, args.len() + 1) {
        return Err(wrong_arity(row.spelling));
    }
    match row.name {
        "COMMAND|COUNT" => Ok(Resp::Integer(implemented(false).count() as i64)),
        "COMMAND|LIST" => list(rest),
        "COMMAND|INFO" if rest.is_empty() => {
            Ok(Resp::Array(implemented(false).map(info_entry).collect()))
        }
        "COMMAND|INFO" => Ok(Resp::Array(
            rest.iter()
                .map(|name| named(name).map_or(Resp::Null, info_entry))
                .collect(),
        )),
        "COMMAND|DOCS" => Ok(Resp::Map(Vec::new())),
        "COMMAND|GETKEYS" => getkeys(rest, false),
        "COMMAND|GETKEYSANDFLAGS" => getkeys(rest, true),
        _ => Ok(Resp::Array(HELP.iter().map(|line| Resp::simple(line)).collect())),
    }
}

/// The implemented command `COMMAND INFO` calls `name`: `get`, or a
/// subcommand as `client|id`.
fn named(name: &[u8]) -> Option<&'static Command> {
    match name.iter().position(|&byte| byte == b'|') {
        None => find(name, None),
        Some(bar) => find(&name[..bar], Some(&name[bar + 1..])),
    }
}

/// `COMMAND LIST [FILTERBY MODULE name | ACLCAT category | PATTERN glob]`:
/// the names of commands and subcommands.
fn list(args: &[Bytes]) -> Reply {
    let keep: Box<dyn Fn(&Command) -> bool> = match args {
        [] => Box::new(|_| true),
        [filterby, kind, value] if filterby.eq_ignore_ascii_case(b"FILTERBY") => {
            if kind.eq_ignore_ascii_case(b"MODULE") {
                // There are no modules, so no command belongs to one.
                Box::new(|_| false)
            } else if kind.eq_ignore_ascii_case(b"ACLCAT") {
                Box::new(move |command| {
                    command
                        .acl_categories
                        .iter()
                        .any(|category| category.as_bytes()[1..].eq_ignore_ascii_case(value))
                })
            } else if kind.eq_ignore_ascii_case(b"PATTERN") {
                // Matched without regard to case, as Redis matches it.
                let pattern = value.to_ascii_lowercase();
                Box::new(move |command| {
                    glob_match(&pattern, command.spelling.to_ascii_lowercase().as_bytes())
                })
            } else {
                return Err(Resp::error(SYNTAX));
            }
        }
        _ => return Err(Resp::error(SYNTAX)),
    };
    Ok(Resp::Array(
        implemented(true)
            .filter(|command| keep(command))
            .map(|command| Resp::bulk(command.spelling))
            .collect(),
    ))
}

/// `COMMAND GETKEYS command [arg ...]` and `COMMAND GETKEYSANDFLAGS`: the
/// keys of a full command, each with its key specification's flags for the
/// latter. The checks come in Redis's order: the command must exist, then
/// have keys at all, then the right number of arguments.
fn getkeys(args: &[Bytes], with_flags: bool) -> Reply {
    let Some(command) = invoked(args) else {
        return Err(Resp::error("ERR Invalid command specified"));
    };
    if command.key_specs.is_empty() {
        return Err(Resp::error("ERR The command has no key arguments"));
    }
    if !arity_fits(command, args.len()) {
        return Err(Resp::error(
            "ERR Invalid number of arguments specified for command",
        ));
    }
    let positions = key_positions(command, args).unwrap_or_default();
    // A script may have no keys: for a command that runs one, finding none
    // (or a number of keys that cannot be) is an answer and not an error.
    if positions.is_empty() && !command.flags.contains(&"no_mandatory_keys") {
        return Err(Resp::error("ERR Invalid arguments specified for command"));
    }
    Ok(Resp::Array(
        positions
            .into_iter()
            .map(|(at, flags)| {
                let key = Resp::Bulk(Bytes::copy_from_slice(&args[at]));
                if with_flags {
                    let flags = variable_flags(command, args).unwrap_or(flags);
                    let flags = flags.iter().map(|flag| Resp::simple(flag)).collect();
                    Resp::Array(vec![key, Resp::Set(flags)])
                } else {
                    key
                }
            })
            .collect(),
    ))
}

/// What `command` does to its key when that depends on its arguments (the
/// key specification says `variable_flags`, and gives the most it can do):
/// the flags the reference reports for `args`, or `None` for every other
/// command. Each rule reads the arguments as the reference does, which is
/// more loosely than the command itself would.
pub(crate) fn variable_flags(command: &Command, args: &[Bytes]) -> Option<&'static [&'static str]> {
    let is = |arg: &Bytes, word: &str| arg.eq_ignore_ascii_case(word.as_bytes());
    match command.name {
        // SET reads the old value only with GET, wherever it comes after
        // the value.
        "SET" => Some(if args.iter().skip(3).any(|arg| is(arg, "GET")) {
            &["RW", "access", "update"]
        } else {
            &["OW", "update"]
        }),
        // DELEX reads the value only to compare it.
        "DELEX" => {
            let compares = args
                .get(2)
                .is_some_and(|arg| ["IFEQ", "IFNE", "IFDEQ", "IFDNE"].iter().any(|word| is(arg, word)));
            Some(if compares { &["RW", "delete"] } else { &["RM", "delete"] })
        }
        // BITFIELD only reads if every operation is a complete GET (or an
        // OVERFLOW, which is none).
        "BITFIELD" => {
            let mut at = 2;
            while at < args.len() {
                let after = args.len() - at - 1;
                if is(&args[at], "GET") && after >= 2 {
                    at += 3;
                } else if is(&args[at], "OVERFLOW") && after >= 1 {
                    at += 2;
                } else {
                    return Some(&["RW", "access", "update"]);
                }
            }
            Some(&["RO", "access"])
        }
        _ => None,
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::commands::testutil::{bulk, bulks, engine, run};

    /// Every command whose key flags depend on its arguments has a rule, so
    /// none reports `variable_flags` itself; and no rule is for a command
    /// that needs none.
    #[test]
    fn every_command_with_variable_flags_has_a_rule() {
        for command in table::COMMANDS {
            let variable =
                command.key_specs.iter().any(|spec| spec.flags.contains(&"variable_flags"));
            let args = [Bytes::from(command.spelling), Bytes::from("k")];
            assert_eq!(variable_flags(command, &args).is_some(), variable, "{}", command.name);
        }
        let flags = |line: &str| {
            let args = args(line);
            let command = table::lookup(&args[0].to_ascii_uppercase()).unwrap();
            variable_flags(command, &args).unwrap().join(" ")
        };
        for (line, expected) in [
            ("set k v", "OW update"),
            ("set k v GET", "RW access update"),
            ("set k v EX 10 gEt", "RW access update"),
            ("set k GET", "OW update"),
            ("set k v GETX", "OW update"),
            ("delex k", "RM delete"),
            ("delex k ifeq", "RW delete"),
            ("delex k IFDNE v", "RW delete"),
            ("delex k a b c", "RM delete"),
            ("bitfield k", "RO access"),
            ("bitfield k get u8 0 GET u4 0", "RO access"),
            ("bitfield k OVERFLOW SAT GET u8 0", "RO access"),
            ("bitfield k GET u8 0 SET u8 0 1", "RW access update"),
            ("bitfield k GET u8", "RW access update"),
            ("bitfield k OVERFLOW", "RW access update"),
            ("bitfield k nonsense", "RW access update"),
        ] {
            assert_eq!(flags(line), expected, "{line}");
        }
    }

    fn args(line: &str) -> Vec<Bytes> {
        line.split_whitespace()
            .map(|part| Bytes::copy_from_slice(part.as_bytes()))
            .collect()
    }

    #[test]
    fn the_lists_are_sorted_and_name_table_rows() {
        assert!(table::COMMANDS.windows(2).all(|pair| pair[0].name < pair[1].name));
        assert!(IMPLEMENTED.windows(2).all(|pair| pair[0] < pair[1]), "IMPLEMENTED is not sorted");
        for name in IMPLEMENTED {
            let row = table::lookup(name.as_bytes())
                .unwrap_or_else(|| panic!("{name} is not a command of the reference"));
            assert_eq!(row.name, row.spelling.to_ascii_uppercase());
            assert_eq!(row.movable_keys, has_flag(row, "movablekeys"));
            // A subcommand's container is implemented too.
            if let Some((container, _)) = name.split_once('|') {
                assert!(IMPLEMENTED.contains(&container), "{name} without {container}");
            }
            assert!(name.len() <= MAX_NAME);
        }
        for row in table::COMMANDS {
            for subcommand in row.subcommands {
                assert!(table::lookup(subcommand.as_bytes()).is_some(), "{subcommand}");
            }
        }
    }

    #[test]
    fn lookup_is_by_upper_case_name() {
        assert_eq!(table::lookup(b"GET").unwrap().arity, 2);
        assert!(table::lookup(b"get").is_none());
        assert_eq!(find(b"get", None).unwrap().name, "GET");
        assert_eq!(find(b"Client", Some(b"setName")).unwrap().name, "CLIENT|SETNAME");
        assert!(find(b"client|setname", None).is_none());
        assert!(find(b"backup", Some(b"list")).is_none(), "in the table, not implemented");
        assert!(find(&[b'x'; 100], None).is_none());
        assert!(find(b"", None).is_none());
    }

    #[test]
    fn count_list_and_info_report_what_is_implemented() {
        let e = engine();
        let commands = IMPLEMENTED.iter().filter(|name| !name.contains('|')).count();
        assert_eq!(run(&e, "COMMAND COUNT"), Resp::Integer(commands as i64));
        let Resp::Array(all) = run(&e, "COMMAND") else { panic!("not an array") };
        assert_eq!(all.len(), commands);
        assert_eq!(run(&e, "COMMAND INFO"), Resp::Array(all));
        let Resp::Array(names) = run(&e, "COMMAND LIST") else { panic!("not an array") };
        assert_eq!(names.len(), IMPLEMENTED.len());
        assert!(names.contains(&bulk("get")) && names.contains(&bulk("client|id")));
        assert!(names.contains(&bulk("cluster|info")) && names.contains(&bulk("migrate")));
        assert!(!names.contains(&bulk("backup|list")) && !names.contains(&bulk("bf.add")));
        assert_eq!(
            run(&e, "COMMAND LIST FILTERBY ACLCAT transaction"),
            bulks(&["discard", "exec", "multi", "unwatch", "watch"])
        );
        assert_eq!(
            run(&e, "command list filterby pattern COMMAND|C*"),
            bulks(&["command|count"])
        );
        assert_eq!(run(&e, "COMMAND LIST FILTERBY MODULE vectorset"), bulks(&[]));
        assert_eq!(run(&e, "COMMAND LIST FILTERBY ACLCAT nosuch"), bulks(&[]));
        for line in ["COMMAND LIST x", "COMMAND LIST FILTERBY", "COMMAND LIST FILTERBY BOGUS x",
            "COMMAND LIST FILTERBY PATTERN a b"]
        {
            assert_eq!(run(&e, line), Resp::error("ERR syntax error"), "{line}");
        }
        assert_eq!(run(&e, "COMMAND DOCS"), bulks(&[]));
        assert_eq!(run(&e, "COMMAND DOCS get"), bulks(&[]));
        assert_eq!(
            run(&e, "COMMAND x"),
            Resp::error("ERR unknown subcommand 'x'. Try COMMAND HELP.")
        );
        assert_eq!(
            run(&e, "COMMAND COUNT x"),
            Resp::error("ERR wrong number of arguments for 'command|count' command")
        );
        assert!(matches!(run(&e, "COMMAND HELP"), Resp::Array(lines) if lines.len() == HELP.len()));
    }

    #[test]
    fn info_entries_are_the_references() {
        let e = engine();
        // The entry Redis 8.12.2 sends for GET, byte for byte.
        let get = "*10\r\n$3\r\nget\r\n:2\r\n*2\r\n+readonly\r\n+fast\r\n:1\r\n:1\r\n:1\r\n\
                   *3\r\n+@read\r\n+@string\r\n+@fast\r\n*0\r\n*1\r\n*6\r\n$5\r\nflags\r\n\
                   *2\r\n+RO\r\n+access\r\n$12\r\nbegin_search\r\n*4\r\n$4\r\ntype\r\n$5\r\nindex\r\n\
                   $4\r\nspec\r\n*2\r\n$5\r\nindex\r\n:1\r\n$9\r\nfind_keys\r\n*4\r\n$4\r\ntype\r\n\
                   $5\r\nrange\r\n$4\r\nspec\r\n*6\r\n$7\r\nlastkey\r\n:0\r\n$7\r\nkeystep\r\n:1\r\n\
                   $5\r\nlimit\r\n:0\r\n*0\r\n";
        let reply = run(&e, "COMMAND INFO GET nosuch bf.add backup|list");
        let expected = format!("*4\r\n{get}$-1\r\n$-1\r\n$-1\r\n");
        assert_eq!(reply.to_bytes(), expected.as_bytes());
        // A subcommand by its full name, and a container with all of the
        // reference's subcommands, implemented or not.
        let Resp::Array(entries) = run(&e, "COMMAND INFO client|id CLIENT get|x") else {
            panic!("not an array")
        };
        let mut id = info_entry(table::lookup(b"CLIENT|ID").unwrap());
        id.make_resp2();
        assert_eq!(entries[0], id);
        // To a RESP3 client the flags are sets and the key specifications
        // maps, as the reference sends them.
        let args = [Bytes::from("COMMAND"), Bytes::from("INFO"), Bytes::from("get")];
        let get3 = get
            .replacen("*2\r\n+readonly", "~2\r\n+readonly", 1)
            .replacen("*3\r\n+@read", "~3\r\n+@read", 1)
            .replacen("*0\r\n*1\r\n*6\r\n$5\r\nflags\r\n*2", "~0\r\n~1\r\n%3\r\n$5\r\nflags\r\n~2", 1)
            .replacen("begin_search\r\n*4", "begin_search\r\n%2", 1)
            .replacen("spec\r\n*2", "spec\r\n%1", 1)
            .replacen("find_keys\r\n*4", "find_keys\r\n%2", 1)
            .replacen("spec\r\n*6", "spec\r\n%3", 1)
            .replacen("limit\r\n:0\r\n*0", "limit\r\n:0\r\n~0", 1);
        assert_eq!(command(&args[1..]).unwrap().to_bytes3(), format!("*1\r\n{get3}").as_bytes());
        let Resp::Array(client) = &entries[1] else { panic!("not an entry") };
        assert!(matches!(&client[9], Resp::Array(subcommands) if subcommands.len() == 18));
        assert_eq!(entries[2], Resp::Null);
    }

    #[test]
    fn getkeys_follows_the_key_specifications() {
        let e = engine();
        for (line, keys) in [
            ("COMMAND GETKEYS get a", &["a"][..]),
            ("COMMAND GETKEYS SET a b c d", &["a"]),
            ("COMMAND GETKEYS mset a 1 b 2", &["a", "b"]),
            ("COMMAND GETKEYS mset a 1 b", &["a", "b"]),
            ("COMMAND GETKEYS mget a a b", &["a", "a", "b"]),
            ("COMMAND GETKEYS del a b c", &["a", "b", "c"]),
            ("COMMAND GETKEYS rename a b", &["a", "b"]),
            ("COMMAND GETKEYS lmove a b LEFT RIGHT", &["a", "b"]),
            ("COMMAND GETKEYS sintercard 2 a b LIMIT 1", &["a", "b"]),
            ("COMMAND GETKEYS watch a b", &["a", "b"]),
            ("COMMAND GETKEYS sunionstore d a b", &["d", "a", "b"]),
            ("COMMAND GETKEYS eval s 2 a b c", &["a", "b"]),
            ("COMMAND GETKEYS evalsha_ro s 1 a b", &["a"]),
            ("COMMAND GETKEYS eval s 0 a b", &[]),
            ("COMMAND GETKEYS eval s 3 a b", &[]),
            ("COMMAND GETKEYS eval s x a b", &[]),
            ("COMMAND GETKEYS eval s -1 a b", &[]),
        ] {
            assert_eq!(run(&e, line), bulks(keys), "{line}");
        }
        for (line, error) in [
            ("COMMAND GETKEYS nosuch", "ERR Invalid command specified"),
            ("COMMAND GETKEYS bf.add k v", "ERR Invalid command specified"),
            ("COMMAND GETKEYS eval s", "ERR Invalid number of arguments specified for command"),
            ("COMMAND GETKEYS script load x", "ERR The command has no key arguments"),
            ("COMMAND GETKEYS client bogus", "ERR Invalid command specified"),
            ("COMMAND GETKEYS command|count", "ERR Invalid command specified"),
            ("COMMAND GETKEYS ping", "ERR The command has no key arguments"),
            ("COMMAND GETKEYS client id", "ERR The command has no key arguments"),
            ("COMMAND GETKEYS client", "ERR The command has no key arguments"),
            ("COMMAND GETKEYS multi", "ERR The command has no key arguments"),
            ("COMMAND GETKEYS flushall", "ERR The command has no key arguments"),
            ("COMMAND GETKEYS get", "ERR Invalid number of arguments specified for command"),
            ("COMMAND GETKEYS get a b", "ERR Invalid number of arguments specified for command"),
            ("COMMAND GETKEYS sintercard 0 a", "ERR Invalid arguments specified for command"),
            ("COMMAND GETKEYS sintercard x a", "ERR Invalid arguments specified for command"),
            ("COMMAND GETKEYS sintercard 5 a", "ERR Invalid arguments specified for command"),
            ("COMMAND GETKEYS", "ERR wrong number of arguments for 'command|getkeys' command"),
            (
                "COMMAND GETKEYSANDFLAGS",
                "ERR wrong number of arguments for 'command|getkeysandflags' command",
            ),
        ] {
            assert_eq!(run(&e, line), Resp::error(error), "{line}");
        }
        let flags = |flags: &[&'static str]| {
            Resp::Array(flags.iter().map(|flag| Resp::simple(flag)).collect())
        };
        assert_eq!(
            run(&e, "COMMAND GETKEYSANDFLAGS mset a 1 b 2"),
            Resp::Array(vec![
                Resp::Array(vec![bulk("a"), flags(&["OW", "update"])]),
                Resp::Array(vec![bulk("b"), flags(&["OW", "update"])]),
            ])
        );
    }

    /// Key specifications of every shape in the table, including those of
    /// commands Cachyon does not implement yet.
    #[test]
    fn key_specifications_of_every_shape() {
        let keys_of = |line: &str| {
            let args = args(line);
            let name = args[0].to_ascii_uppercase();
            let found = keys(table::lookup(&name).unwrap(), &args).map(|keys| {
                keys.iter().map(|key| String::from_utf8_lossy(key).into_owned()).collect::<Vec<_>>()
            });
            found.map(|keys| keys.join(" "))
        };
        // keynum after an index; the destination first.
        assert_eq!(keys_of("ZUNIONSTORE d 2 a b WEIGHTS 1 2"), Ok("d a b".into()));
        assert_eq!(keys_of("ZUNIONSTORE d 1 a b"), Ok("d a".into()));
        assert_eq!(keys_of("ZUNIONSTORE d 0 a"), Err(NoKeys));
        assert_eq!(keys_of("ZUNIONSTORE d x a"), Err(NoKeys));
        assert_eq!(keys_of("ZUNIONSTORE d 5 a"), Err(NoKeys));
        assert_eq!(keys_of("LMPOP 2 a b LEFT"), Ok("a b".into()));
        // A keyword searched forwards, and one searched from the end.
        assert_eq!(keys_of("XREAD COUNT 2 STREAMS a b 0 0"), Ok("a b".into()));
        assert_eq!(keys_of("GEORADIUS src 1 2 3 km STORE dst"), Ok("src dst".into()));
        assert_eq!(keys_of("GEORADIUS src 1 2 3 km"), Ok("src".into()));
        // A range to the end with a step, and one that stops before the end.
        assert_eq!(keys_of("MSET a 1 b 2 c 3"), Ok("a b c".into()));
        assert_eq!(keys_of("BLPOP a b c 0"), Ok("a b c".into()));
        // Specifications that say they cannot tell.
        assert_eq!(keys_of("SORT k BY x STORE d"), Err(NoKeys));
        assert_eq!(keys_of("PING"), Ok(String::new()));
    }

    #[test]
    fn shards_a_queued_command_needs() {
        let of = |line: &str| match shards(&args(line)) {
            Shards::None => "none".to_owned(),
            Shards::All => "all".to_owned(),
            Shards::Of(keys) => keys
                .iter()
                .map(|key| String::from_utf8_lossy(key).into_owned())
                .collect::<Vec<_>>()
                .join(" "),
        };
        assert_eq!(of("GET a"), "a");
        assert_eq!(of("MSET a 1 b 2"), "a b");
        assert_eq!(of("SINTERCARD 2 a b"), "a b");
        assert_eq!(of("SINTERCARD x a b"), "all");
        for line in ["PING", "ECHO x", "TIME", "SELECT 0", "CLIENT ID", "CONFIG GET x", "HELLO",
            "COMMAND COUNT", "UNWATCH"]
        {
            assert_eq!(of(line), "none", "{line}");
        }
        for line in ["FLUSHALL", "FLUSHDB", "KEYS *", "SCAN 0", "DBSIZE", "INFO", "NOSUCH x"] {
            assert_eq!(of(line), "all", "{line}");
        }
    }

    #[test]
    fn queue_time_checks_give_the_references_errors() {
        let error = |line: &str| check(&args(line)).map(|command| command.name).unwrap_err();
        assert_eq!(check(&args("get k")).unwrap().name, "GET");
        assert_eq!(check(&args("CLIENT setname x")).unwrap().name, "CLIENT|SETNAME");
        assert_eq!(check(&args("COMMAND")).unwrap().name, "COMMAND");
        assert_eq!(
            error("NOSUCH a b"),
            Resp::error("ERR unknown command 'NOSUCH', with args beginning with: 'a' 'b' ")
        );
        // In the reference's table, but not implemented here.
        assert_eq!(
            error("BF.ADD k v"),
            Resp::error("ERR unknown command 'BF.ADD', with args beginning with: 'k' 'v' ")
        );
        assert_eq!(error("GET"), Resp::error("ERR wrong number of arguments for 'get' command"));
        assert_eq!(error("get a b"), Resp::error("ERR wrong number of arguments for 'get' command"));
        assert_eq!(error("MSET a"), Resp::error("ERR wrong number of arguments for 'mset' command"));
        assert_eq!(error("CLIENT"), Resp::error("ERR wrong number of arguments for 'client' command"));
        assert_eq!(
            error("CLIENT SETNAME"),
            Resp::error("ERR wrong number of arguments for 'client|setname' command")
        );
        assert_eq!(
            error("CLIENT BOGUS"),
            Resp::error("ERR unknown subcommand 'BOGUS'. Try CLIENT HELP.")
        );
        assert_eq!(
            error("config bogus"),
            Resp::error("ERR unknown subcommand 'bogus'. Try CONFIG HELP.")
        );
    }
}
