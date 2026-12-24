//! The commands the server implements, for help, completion and hints.
//!
//! The server answers `COMMAND` with an empty list, so this table is kept by
//! hand. A test runs every entry through the engine to catch drift.

pub struct Command {
    pub name: &'static str,
    pub args: &'static str,
    pub group: &'static str,
    pub summary: &'static str,
}

const fn c(
    name: &'static str,
    args: &'static str,
    group: &'static str,
    summary: &'static str,
) -> Command {
    Command {
        name,
        args,
        group,
        summary,
    }
}

/// Groups in the order `help` lists them.
pub const GROUPS: &[(&str, &str)] = &[
    ("string", "Strings and counters"),
    ("keyspace", "Keys and expiry"),
    ("hash", "Hashes"),
    ("list", "Lists"),
    ("set", "Sets"),
    ("zset", "Sorted sets"),
    ("server", "Connection and server"),
];

pub const COMMANDS: &[Command] = &[
    // Strings and counters
    c("GET", "key", "string", "Get the value of a key"),
    c(
        "SET",
        "key value [NX|XX|IFEQ v|IFNE v|IFDEQ d|IFDNE d] [GET] [EX s|PX ms|EXAT t|PXAT t|KEEPTTL]",
        "string",
        "Set a key to a string value",
    ),
    c("SETNX", "key value", "string", "Set a key only if it does not exist"),
    c("SETEX", "key seconds value", "string", "Set a key with an expiry in seconds"),
    c("GETSET", "key value", "string", "Set a key and return its old value"),
    c("MGET", "key [key ...]", "string", "Get the values of several keys"),
    c("MSET", "key value [key value ...]", "string", "Set several keys"),
    c("APPEND", "key value", "string", "Append to a string; returns the new length"),
    c("INCR", "key", "string", "Add 1 to an integer"),
    c("DECR", "key", "string", "Subtract 1 from an integer"),
    c("INCRBY", "key increment", "string", "Add to an integer"),
    c("DECRBY", "key decrement", "string", "Subtract from an integer"),
    c("DIGEST", "key", "string", "XXH3 hash of a string value, in hex"),
    // Keys and expiry
    c("DEL", "key [key ...]", "keyspace", "Delete keys; returns how many existed"),
    c("EXISTS", "key [key ...]", "keyspace", "Count how many of the keys exist"),
    c("TYPE", "key", "keyspace", "The type of the value at a key"),
    c("RENAME", "key newkey", "keyspace", "Rename a key"),
    c("KEYS", "pattern", "keyspace", "List keys matching a glob pattern (slow on big data sets)"),
    c("SCAN", "cursor [MATCH pattern] [COUNT n] [TYPE type]", "keyspace", "Iterate over keys a batch at a time"),
    c("EXPIRE", "key seconds [NX|XX|GT|LT]", "keyspace", "Set a key's time to live in seconds"),
    c("PEXPIRE", "key milliseconds [NX|XX|GT|LT]", "keyspace", "Set a key's time to live in milliseconds"),
    c("TTL", "key", "keyspace", "Time to live in seconds (-1 none, -2 no key)"),
    c("PTTL", "key", "keyspace", "Time to live in milliseconds (-1 none, -2 no key)"),
    c("PERSIST", "key", "keyspace", "Remove a key's expiry"),
    c("DBSIZE", "", "keyspace", "Number of keys"),
    c("FLUSHDB", "[ASYNC|SYNC]", "keyspace", "Delete every key of the selected database"),
    c("FLUSHALL", "[ASYNC|SYNC]", "keyspace", "Delete every key of every database"),
    // Hashes
    c("HSET", "key field value [field value ...]", "hash", "Set fields of a hash"),
    c("HMSET", "key field value [field value ...]", "hash", "Set fields of a hash (replies OK)"),
    c("HGET", "key field", "hash", "Get one field of a hash"),
    c("HMGET", "key field [field ...]", "hash", "Get several fields of a hash"),
    c("HGETALL", "key", "hash", "Get every field and value of a hash"),
    c("HDEL", "key field [field ...]", "hash", "Delete fields of a hash"),
    c("HEXISTS", "key field", "hash", "Whether a hash has a field"),
    c("HLEN", "key", "hash", "Number of fields in a hash"),
    c("HKEYS", "key", "hash", "Every field name of a hash"),
    c("HVALS", "key", "hash", "Every value of a hash"),
    c("HINCRBY", "key field increment", "hash", "Add to an integer field of a hash"),
    // Lists
    c("LPUSH", "key element [element ...]", "list", "Add elements to the head of a list"),
    c("RPUSH", "key element [element ...]", "list", "Add elements to the tail of a list"),
    c("LPOP", "key [count]", "list", "Remove and return elements from the head"),
    c("RPOP", "key [count]", "list", "Remove and return elements from the tail"),
    c("LRANGE", "key start stop", "list", "Elements in a range of positions"),
    c("LINDEX", "key index", "list", "The element at a position"),
    c("LSET", "key index element", "list", "Replace the element at a position"),
    c("LLEN", "key", "list", "Length of a list"),
    c("LTRIM", "key start stop", "list", "Keep only a range of positions"),
    // Sets
    c("SADD", "key member [member ...]", "set", "Add members to a set"),
    c("SREM", "key member [member ...]", "set", "Remove members from a set"),
    c("SISMEMBER", "key member", "set", "Whether a value is a member"),
    c("SMEMBERS", "key", "set", "Every member of a set"),
    c("SCARD", "key", "set", "Number of members"),
    c("SPOP", "key [count]", "set", "Remove and return random members"),
    c("SRANDMEMBER", "key [count]", "set", "Random members, without removing them"),
    c("SUNION", "key [key ...]", "set", "Union of sets"),
    c("SINTER", "key [key ...]", "set", "Intersection of sets"),
    c("SDIFF", "key [key ...]", "set", "Members of the first set not in the others"),
    // Sorted sets
    c("ZADD", "key [NX|XX] [GT|LT] [CH] [INCR] score member [score member ...]", "zset", "Add members with scores"),
    c("ZINCRBY", "key increment member", "zset", "Add to a member's score"),
    c("ZREM", "key member [member ...]", "zset", "Remove members"),
    c("ZSCORE", "key member", "zset", "A member's score"),
    c("ZRANK", "key member [WITHSCORE]", "zset", "A member's position, lowest score first"),
    c("ZCARD", "key", "zset", "Number of members"),
    c("ZRANGE", "key start stop [WITHSCORES]", "zset", "Members by position, lowest score first"),
    c("ZREVRANGE", "key start stop [WITHSCORES]", "zset", "Members by position, highest score first"),
    c("ZRANGEBYSCORE", "key min max [WITHSCORES] [LIMIT offset count]", "zset", "Members with scores in a range"),
    // Connection and server
    c("PING", "[message]", "server", "Check the connection"),
    c("ECHO", "message", "server", "Return the message"),
    c("INFO", "[section ...]", "server", "Server information and statistics"),
    c("SELECT", "index", "server", "Select the database the connection uses (0 to 15)"),
    c("CLIENT", "SETNAME name|GETNAME|ID|SETINFO attr value", "server", "Connection details"),
    c("COMMAND", "", "server", "Command list (empty for now)"),
];

/// The command named `name`, in any case.
pub fn find(name: &str) -> Option<&'static Command> {
    COMMANDS.iter().find(|c| c.name.eq_ignore_ascii_case(name))
}

/// The group named `name` (without the `@`), in any case.
pub fn group(name: &str) -> Option<(&'static str, &'static str)> {
    GROUPS
        .iter()
        .find(|(g, _)| g.eq_ignore_ascii_case(name))
        .copied()
}

/// The `help` text for `topic` (empty for the overview).
pub fn help(topic: &str) -> String {
    let topic = topic.trim();
    if topic.is_empty() {
        let mut out = String::from(
            "Type a command and press Enter, for example: SET greeting hello\n\
             Tab completes command names; a hint shows each command's arguments.\n\n\
             help <command>   details of one command, for example: help SET\n\
             help @<group>    the commands of a group:\n",
        );
        for (name, title) in GROUPS {
            out.push_str(&format!("                   @{name:<9} {title}\n"));
        }
        out.push_str("clear            clear the screen\nquit, exit       leave\n");
        return out;
    }
    if let Some(name) = topic.strip_prefix('@') {
        let Some((group, title)) = group(name) else {
            return format!("No group named @{name}. Type help to list them.\n");
        };
        let mut out = format!("{title}\n\n");
        for cmd in COMMANDS.iter().filter(|c| c.group == group) {
            out.push_str(&format!("  {:<14} {}\n", cmd.name, cmd.summary));
        }
        return out;
    }
    match find(topic) {
        Some(cmd) => format!(
            "  {} {}\n  {}\n  group: @{}\n",
            cmd.name, cmd.args, cmd.summary, cmd.group
        ),
        None => format!("No command named {topic}. Type help to list the groups.\n"),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn every_command_belongs_to_a_listed_group() {
        for cmd in COMMANDS {
            assert!(group(cmd.group).is_some(), "{} has group {}", cmd.name, cmd.group);
        }
    }

    #[test]
    fn names_are_unique_and_upper_case() {
        let mut names: Vec<_> = COMMANDS.iter().map(|c| c.name).collect();
        assert!(names.iter().all(|n| n.bytes().all(|b| b.is_ascii_uppercase())));
        names.sort_unstable();
        let len = names.len();
        names.dedup();
        assert_eq!(names.len(), len);
    }

    #[test]
    fn help_covers_commands_and_groups() {
        assert!(help("set").contains("KEEPTTL"));
        assert!(help("@hash").contains("HGETALL"));
        assert!(help("").contains("@zset"));
        assert!(help("nope").starts_with("No command"));
    }
}
