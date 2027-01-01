//! The commands the server implements, for help, completion and hints.
//!
//! `COMMAND DOCS` on the server returns an empty map rather than prose, so
//! argument hints and one-line summaries live in this table. Tests check
//! both directions against the server's `COMMAND LIST` to catch drift.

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
    ("bitmap", "Bitmaps and bitfields"),
    ("keyspace", "Keys and expiry"),
    ("hash", "Hashes"),
    ("list", "Lists"),
    ("set", "Sets"),
    ("zset", "Sorted sets"),
    ("stream", "Streams"),
    ("geo", "Geospatial indexes"),
    ("hll", "HyperLogLog"),
    ("array", "Sparse arrays"),
    ("vector", "Vector sets"),
    ("json", "JSON documents"),
    ("pubsub", "Pub/Sub"),
    ("transaction", "Transactions"),
    ("scripting", "Lua scripts and functions"),
    ("acl", "Access control"),
    ("cluster", "Clustering and slot migration"),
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
    c("PSETEX", "key milliseconds value", "string", "Set a key with an expiry in milliseconds"),
    c("GETSET", "key value", "string", "Set a key and return its old value"),
    c("GETDEL", "key", "string", "Get a key's value and delete the key"),
    c("GETEX", "key [EX s|PX ms|EXAT t|PXAT t|PERSIST]", "string", "Get a key's value and update its expiry"),
    c("MGET", "key [key ...]", "string", "Get the values of several keys"),
    c("MSET", "key value [key value ...]", "string", "Set several keys"),
    c("MSETNX", "key value [key value ...]", "string", "Set several keys only if none of them exist"),
    c(
        "MSETEX",
        "numkeys key value [key value ...] [NX|XX] [EX s|PX ms|EXAT t|PXAT t|KEEPTTL]",
        "string",
        "Set several keys together with one condition and expiry",
    ),
    c("APPEND", "key value", "string", "Append to a string; returns the new length"),
    c("STRLEN", "key", "string", "Length of a string value in bytes"),
    c("GETRANGE", "key start end", "string", "Substring of a string by inclusive byte offsets"),
    c("SUBSTR", "key start end", "string", "Substring of a string (alias of GETRANGE)"),
    c("SETRANGE", "key offset value", "string", "Overwrite part of a string starting at a byte offset"),
    c(
        "LCS",
        "key1 key2 [LEN] [IDX] [MINMATCHLEN len] [WITHMATCHLEN]",
        "string",
        "Longest common substring of two strings",
    ),
    c("INCR", "key", "string", "Add 1 to an integer"),
    c("DECR", "key", "string", "Subtract 1 from an integer"),
    c("INCRBY", "key increment", "string", "Add to an integer"),
    c("DECRBY", "key decrement", "string", "Subtract from an integer"),
    c("INCRBYFLOAT", "key increment", "string", "Add a decimal increment to a number"),
    c(
        "INCREX",
        "key [BYINT n|BYFLOAT x] [SATURATE] [LBOUND min] [UBOUND max] [EX s|PX ms|EXAT t|PXAT t|PERSIST] [ENX]",
        "string",
        "Increment a number within bounds and update its expiry",
    ),
    c("DELEX", "key [IFEQ v|IFNE v|IFDEQ d|IFDNE d]", "string", "Delete a key conditionally by value or digest"),
    c("DIGEST", "key", "string", "XXH3 hash of a string value, in hex"),

    // Bitmaps and bitfields
    c("SETBIT", "key offset value", "bitmap", "Set or clear the bit at an offset; returns the old bit"),
    c("GETBIT", "key offset", "bitmap", "Read the bit at an offset"),
    c("BITCOUNT", "key [start end [BYTE|BIT]]", "bitmap", "Count set bits in a string"),
    c("BITPOS", "key bit [start [end [BYTE|BIT]]]", "bitmap", "First position of a 0 or 1 bit"),
    c(
        "BITOP",
        "AND|OR|XOR|NOT|DIFF|DIFF1|ANDOR|ONE destkey key [key ...]",
        "bitmap",
        "Bitwise operation across strings into destkey",
    ),
    c(
        "BITFIELD",
        "key [GET encoding offset | [OVERFLOW WRAP|SAT|FAIL] SET encoding offset value | INCRBY encoding offset increment ...]",
        "bitmap",
        "Read, set and increment integer bitfields",
    ),
    c("BITFIELD_RO", "key [GET encoding offset ...]", "bitmap", "Read integer bitfields (read-only)"),
    c(
        "BITRANGEINTARRAY",
        "key start end [BYTE|BIT] [LIMIT count] [ZEROS]",
        "bitmap",
        "Offsets of set (or clear) bits in a range",
    ),

    // Keys and expiry
    c("DEL", "key [key ...]", "keyspace", "Delete keys; returns how many existed"),
    c("UNLINK", "key [key ...]", "keyspace", "Delete keys; returns how many existed"),
    c("EXISTS", "key [key ...]", "keyspace", "Count how many of the keys exist"),
    c("TOUCH", "key [key ...]", "keyspace", "Touch keys and count how many exist"),
    c("TYPE", "key", "keyspace", "The type of the value at a key"),
    c("RENAME", "key newkey", "keyspace", "Rename a key"),
    c("RENAMENX", "key newkey", "keyspace", "Rename a key only if the new name is unused"),
    c("COPY", "source destination [DB destination-db] [REPLACE]", "keyspace", "Copy the value at a key to another key"),
    c("MOVE", "key db", "keyspace", "Move a key to another database"),
    c("SWAPDB", "index1 index2", "keyspace", "Exchange two databases"),
    c("KEYS", "pattern", "keyspace", "List keys matching a glob pattern (slow on big data sets)"),
    c("SCAN", "cursor [MATCH pattern] [COUNT n] [TYPE type]", "keyspace", "Iterate over keys a batch at a time"),
    c("RANDOMKEY", "", "keyspace", "Return a random key from the selected database"),
    c(
        "SORT",
        "key [BY pattern] [LIMIT offset count] [GET pattern ...] [ASC|DESC] [ALPHA] [STORE destination]",
        "keyspace",
        "Sort elements of a list, set or sorted set",
    ),
    c(
        "SORT_RO",
        "key [BY pattern] [LIMIT offset count] [GET pattern ...] [ASC|DESC] [ALPHA]",
        "keyspace",
        "Sort elements without storing (read-only)",
    ),
    c("DUMP", "key", "keyspace", "Serialize the value at a key in RDB format"),
    c(
        "RESTORE",
        "key ttl serialized-value [REPLACE] [ABSTTL] [IDLETIME seconds] [FREQ frequency]",
        "keyspace",
        "Create a key from a DUMP payload",
    ),
    c("OBJECT", "ENCODING key|FREQ key|IDLETIME key|REFCOUNT key|HELP", "keyspace", "Inspect internal properties of a key's value"),
    c("BLESS", "SET key NO-EVICT|GET key|CLEAR key NO-EVICT|SCAN cursor NO-EVICT [COUNT count]", "keyspace", "Manage eviction-protection flags on keys"),
    c("EXPIRE", "key seconds [NX|XX|GT|LT]", "keyspace", "Set a key's time to live in seconds"),
    c("PEXPIRE", "key milliseconds [NX|XX|GT|LT]", "keyspace", "Set a key's time to live in milliseconds"),
    c("EXPIREAT", "key unix-time-seconds [NX|XX|GT|LT]", "keyspace", "Set a key's expiry as a Unix timestamp in seconds"),
    c("PEXPIREAT", "key unix-time-milliseconds [NX|XX|GT|LT]", "keyspace", "Set a key's expiry as a Unix timestamp in milliseconds"),
    c("TTL", "key", "keyspace", "Time to live in seconds (-1 none, -2 no key)"),
    c("PTTL", "key", "keyspace", "Time to live in milliseconds (-1 none, -2 no key)"),
    c("EXPIRETIME", "key", "keyspace", "Expiry Unix timestamp in seconds (-1 none, -2 no key)"),
    c("PEXPIRETIME", "key", "keyspace", "Expiry Unix timestamp in milliseconds (-1 none, -2 no key)"),
    c("PERSIST", "key", "keyspace", "Remove a key's expiry"),
    c("DBSIZE", "", "keyspace", "Number of keys in the selected database"),
    c("FLUSHDB", "[ASYNC|SYNC]", "keyspace", "Delete every key of the selected database"),
    c("FLUSHALL", "[ASYNC|SYNC]", "keyspace", "Delete every key of every database"),

    // Hashes
    c("HSET", "key field value [field value ...]", "hash", "Set fields of a hash"),
    c("HSETNX", "key field value", "hash", "Set a hash field only if it does not exist"),
    c(
        "HSETEX",
        "key [FNX|FXX] [EX s|PX ms|EXAT t|PXAT t|KEEPTTL] FIELDS numfields field value [field value ...]",
        "hash",
        "Set hash fields together with an expiry",
    ),
    c("HMSET", "key field value [field value ...]", "hash", "Set fields of a hash (replies OK)"),
    c("HGET", "key field", "hash", "Get one field of a hash"),
    c(
        "HGETEX",
        "key [EX s|PX ms|EXAT t|PXAT t|PERSIST] FIELDS numfields field [field ...]",
        "hash",
        "Get hash fields and update their expiry",
    ),
    c("HGETDEL", "key FIELDS numfields field [field ...]", "hash", "Get hash fields and delete them"),
    c("HMGET", "key field [field ...]", "hash", "Get several fields of a hash"),
    c("HGETALL", "key", "hash", "Get every field and value of a hash"),
    c("HDEL", "key field [field ...]", "hash", "Delete fields of a hash"),
    c("HEXISTS", "key field", "hash", "Whether a hash has a field"),
    c("HLEN", "key", "hash", "Number of fields in a hash"),
    c("HSTRLEN", "key field", "hash", "Byte length of a hash field's value"),
    c("HKEYS", "key", "hash", "Every field name of a hash"),
    c("HVALS", "key", "hash", "Every value of a hash"),
    c("HINCRBY", "key field increment", "hash", "Add to an integer field of a hash"),
    c("HINCRBYFLOAT", "key field increment", "hash", "Add a decimal increment to a hash field"),
    c("HRANDFIELD", "key [count [WITHVALUES]]", "hash", "Random fields from a hash"),
    c("HSCAN", "key cursor [MATCH pattern] [COUNT count] [NOVALUES]", "hash", "Iterate over fields of a hash"),
    c("HEXPIRE", "key seconds [NX|XX|GT|LT] FIELDS numfields field [field ...]", "hash", "Set hash fields' time to live in seconds"),
    c("HPEXPIRE", "key milliseconds [NX|XX|GT|LT] FIELDS numfields field [field ...]", "hash", "Set hash fields' time to live in milliseconds"),
    c("HEXPIREAT", "key unix-time-seconds [NX|XX|GT|LT] FIELDS numfields field [field ...]", "hash", "Set hash fields' expiry timestamp in seconds"),
    c("HPEXPIREAT", "key unix-time-milliseconds [NX|XX|GT|LT] FIELDS numfields field [field ...]", "hash", "Set hash fields' expiry timestamp in milliseconds"),
    c("HTTL", "key FIELDS numfields field [field ...]", "hash", "Time to live of hash fields in seconds"),
    c("HPTTL", "key FIELDS numfields field [field ...]", "hash", "Time to live of hash fields in milliseconds"),
    c("HEXPIRETIME", "key FIELDS numfields field [field ...]", "hash", "Expiry timestamp of hash fields in seconds"),
    c("HPEXPIRETIME", "key FIELDS numfields field [field ...]", "hash", "Expiry timestamp of hash fields in milliseconds"),
    c("HPERSIST", "key FIELDS numfields field [field ...]", "hash", "Remove the expiry from hash fields"),
    c("HIMPORT", "PREPARE fieldset field [field ...]|SET key fieldset value [value ...]|DISCARD fieldset|DISCARDALL", "hash", "Import hashes using session-local prepared fieldsets"),

    // Lists
    c("LPUSH", "key element [element ...]", "list", "Add elements to the head of a list"),
    c("LPUSHX", "key element [element ...]", "list", "Add elements to the head only if the list exists"),
    c("RPUSH", "key element [element ...]", "list", "Add elements to the tail of a list"),
    c("RPUSHX", "key element [element ...]", "list", "Add elements to the tail only if the list exists"),
    c("LPOP", "key [count]", "list", "Remove and return elements from the head"),
    c("RPOP", "key [count]", "list", "Remove and return elements from the tail"),
    c("LMPOP", "numkeys key [key ...] LEFT|RIGHT [COUNT count]", "list", "Pop elements from the first non-empty list"),
    c("LRANGE", "key start stop", "list", "Elements in a range of positions"),
    c("LINDEX", "key index", "list", "The element at a position"),
    c("LPOS", "key element [RANK rank] [COUNT num-matches] [MAXLEN len]", "list", "Positions of matching elements in a list"),
    c("LINSERT", "key BEFORE|AFTER pivot element", "list", "Insert an element before or after a pivot"),
    c("LSET", "key index element", "list", "Replace the element at a position"),
    c("LREM", "key count element", "list", "Remove occurrences of an element from a list"),
    c("LLEN", "key", "list", "Length of a list"),
    c("LTRIM", "key start stop", "list", "Keep only a range of positions"),
    c("LMOVE", "source destination LEFT|RIGHT LEFT|RIGHT", "list", "Pop from one list and push onto another"),
    c(
        "LMOVEM",
        "source destination LEFT|RIGHT LEFT|RIGHT [COUNT count|EXACTLY count OBO|BULK]",
        "list",
        "Move multiple elements between lists",
    ),
    c("RPOPLPUSH", "source destination", "list", "Pop from the tail of one list and push to the head of another"),
    c("BLPOP", "key [key ...] timeout", "list", "Pop from the head of the first non-empty list, or wait"),
    c("BRPOP", "key [key ...] timeout", "list", "Pop from the tail of the first non-empty list, or wait"),
    c("BLMPOP", "timeout numkeys key [key ...] LEFT|RIGHT [COUNT count]", "list", "Pop elements from the first non-empty list, or wait"),
    c("BLMOVE", "source destination LEFT|RIGHT LEFT|RIGHT timeout", "list", "Move an element between lists, waiting if empty"),
    c(
        "BLMOVEM",
        "source destination LEFT|RIGHT LEFT|RIGHT timeout [COUNT count|EXACTLY count OBO|BULK]",
        "list",
        "Move multiple elements between lists, waiting if needed",
    ),
    c("BRPOPLPUSH", "source destination timeout", "list", "Pop tail and push to head of another list, or wait"),

    // Sets
    c("SADD", "key member [member ...]", "set", "Add members to a set"),
    c(
        "SADDEX",
        "key [MNX|MXX] [EX s|PX ms|EXAT t|PXAT t|KEEPTTL] MEMBERS nummembers member [member ...]",
        "set",
        "Add set members together with an expiry",
    ),
    c("SREM", "key member [member ...]", "set", "Remove members from a set"),
    c("SISMEMBER", "key member", "set", "Whether a value is a member"),
    c("SMISMEMBER", "key member [member ...]", "set", "Whether each value is a member of a set"),
    c("SMEMBERS", "key", "set", "Every member of a set"),
    c("SCARD", "key", "set", "Number of members"),
    c("SPOP", "key [count]", "set", "Remove and return random members"),
    c("SRANDMEMBER", "key [count]", "set", "Random members, without removing them"),
    c("SMOVE", "source destination member", "set", "Move a member from one set to another"),
    c("SSCAN", "key cursor [MATCH pattern] [COUNT count]", "set", "Iterate over members of a set"),
    c("SUNION", "key [key ...]", "set", "Union of sets"),
    c("SUNIONSTORE", "destination key [key ...]", "set", "Store the union of sets into destination"),
    c("SUNIONCARD", "numkeys key [key ...] [LIMIT limit] [APPROX]", "set", "Cardinality of the union of sets"),
    c("SINTER", "key [key ...]", "set", "Intersection of sets"),
    c("SINTERSTORE", "destination key [key ...]", "set", "Store the intersection of sets into destination"),
    c("SINTERCARD", "numkeys key [key ...] [LIMIT limit]", "set", "Cardinality of the intersection of sets"),
    c("SDIFF", "key [key ...]", "set", "Members of the first set not in the others"),
    c("SDIFFSTORE", "destination key [key ...]", "set", "Store the difference of sets into destination"),
    c("SDIFFCARD", "numkeys key [key ...] [LIMIT limit]", "set", "Cardinality of the difference of sets"),
    c("SEXPIRE", "key seconds [NX|XX|GT|LT] MEMBERS nummembers member [member ...]", "set", "Set set members' time to live in seconds"),
    c("SPEXPIRE", "key milliseconds [NX|XX|GT|LT] MEMBERS nummembers member [member ...]", "set", "Set set members' time to live in milliseconds"),
    c("SEXPIREAT", "key unix-time-seconds [NX|XX|GT|LT] MEMBERS nummembers member [member ...]", "set", "Set set members' expiry timestamp in seconds"),
    c("SPEXPIREAT", "key unix-time-milliseconds [NX|XX|GT|LT] MEMBERS nummembers member [member ...]", "set", "Set set members' expiry timestamp in milliseconds"),
    c("STTL", "key MEMBERS nummembers member [member ...]", "set", "Time to live of set members in seconds"),
    c("SPTTL", "key MEMBERS nummembers member [member ...]", "set", "Time to live of set members in milliseconds"),
    c("SEXPIRETIME", "key MEMBERS nummembers member [member ...]", "set", "Expiry timestamp of set members in seconds"),
    c("SPEXPIRETIME", "key MEMBERS nummembers member [member ...]", "set", "Expiry timestamp of set members in milliseconds"),
    c("SPERSIST", "key MEMBERS nummembers member [member ...]", "set", "Remove the expiry from set members"),

    // Sorted sets
    c("ZADD", "key [NX|XX] [GT|LT] [CH] [INCR] score member [score member ...]", "zset", "Add members with scores"),
    c("ZINCRBY", "key increment member", "zset", "Add to a member's score"),
    c("ZREM", "key member [member ...]", "zset", "Remove members"),
    c("ZSCORE", "key member", "zset", "A member's score"),
    c("ZMSCORE", "key member [member ...]", "zset", "Scores of several members"),
    c("ZRANK", "key member [WITHSCORE]", "zset", "A member's position, lowest score first"),
    c("ZREVRANK", "key member [WITHSCORE]", "zset", "A member's position, highest score first"),
    c("ZCARD", "key", "zset", "Number of members"),
    c("ZCOUNT", "key min max", "zset", "Count members with scores in a range"),
    c("ZLEXCOUNT", "key min max", "zset", "Count members in a lexicographical range"),
    c(
        "ZRANGE",
        "key start stop [BYSCORE|BYLEX] [REV] [LIMIT offset count] [WITHSCORES]",
        "zset",
        "Members in a range by rank, score or lex order",
    ),
    c(
        "ZRANGESTORE",
        "dst src min max [BYSCORE|BYLEX] [REV] [LIMIT offset count]",
        "zset",
        "Store a ZRANGE slice into another sorted set",
    ),
    c("ZREVRANGE", "key start stop [WITHSCORES]", "zset", "Members by position, highest score first"),
    c("ZRANGEBYSCORE", "key min max [WITHSCORES] [LIMIT offset count]", "zset", "Members with scores in a range"),
    c("ZREVRANGEBYSCORE", "key max min [WITHSCORES] [LIMIT offset count]", "zset", "Members with scores in a range, highest first"),
    c("ZRANGEBYLEX", "key min max [LIMIT offset count]", "zset", "Members in a lexicographical range, lowest first"),
    c("ZREVRANGEBYLEX", "key max min [LIMIT offset count]", "zset", "Members in a lexicographical range, highest first"),
    c("ZREMRANGEBYRANK", "key start stop", "zset", "Remove members in a range of positions"),
    c("ZREMRANGEBYSCORE", "key min max", "zset", "Remove members with scores in a range"),
    c("ZREMRANGEBYLEX", "key min max", "zset", "Remove members in a lexicographical range"),
    c("ZPOPMIN", "key [count]", "zset", "Remove and return lowest-scoring members"),
    c("ZPOPMAX", "key [count]", "zset", "Remove and return highest-scoring members"),
    c("ZMPOP", "numkeys key [key ...] MIN|MAX [COUNT count]", "zset", "Pop lowest or highest members from the first non-empty sorted set"),
    c("ZMOVE", "source destination MIN|MAX|BYSCORE min max [COUNT count]", "zset", "Move members by score or end to another sorted set"),
    c("ZMOVEMEMBER", "source destination [NX|XX] MEMBERS nummembers member [member ...]", "zset", "Move named members to another sorted set"),
    c("ZRANDMEMBER", "key [count [WITHSCORES]]", "zset", "Random members from a sorted set"),
    c("ZSCAN", "key cursor [MATCH pattern] [COUNT count]", "zset", "Iterate over members and scores of a sorted set"),
    c("ZUNION", "numkeys key [key ...] [WEIGHTS weight ...] [AGGREGATE SUM|MIN|MAX] [WITHSCORES]", "zset", "Union of sorted sets"),
    c("ZUNIONSTORE", "destination numkeys key [key ...] [WEIGHTS weight ...] [AGGREGATE SUM|MIN|MAX]", "zset", "Store the union of sorted sets"),
    c("ZINTER", "numkeys key [key ...] [WEIGHTS weight ...] [AGGREGATE SUM|MIN|MAX] [WITHSCORES]", "zset", "Intersection of sorted sets"),
    c("ZINTERSTORE", "destination numkeys key [key ...] [WEIGHTS weight ...] [AGGREGATE SUM|MIN|MAX]", "zset", "Store the intersection of sorted sets"),
    c("ZINTERCARD", "numkeys key [key ...] [LIMIT limit]", "zset", "Cardinality of the intersection of sorted sets"),
    c("ZDIFF", "numkeys key [key ...] [WITHSCORES]", "zset", "Difference of sorted sets"),
    c("ZDIFFSTORE", "destination numkeys key [key ...]", "zset", "Store the difference of sorted sets"),
    c("BZPOPMIN", "key [key ...] timeout", "zset", "Pop the lowest-scoring member from the first sorted set, or wait"),
    c("BZPOPMAX", "key [key ...] timeout", "zset", "Pop the highest-scoring member from the first sorted set, or wait"),
    c("BZMPOP", "timeout numkeys key [key ...] MIN|MAX [COUNT count]", "zset", "Pop members from the first non-empty sorted set, or wait"),
    c("BZMOVE", "source destination MIN|MAX timeout [COUNT count]", "zset", "Move lowest or highest members between sorted sets, or wait"),

    // Streams
    c(
        "XADD",
        "key [NOMKSTREAM] [KEEPREF|DELREF|ACKED] [IDMP pid iid|IDMPAUTO pid] [MAXLEN|MINID [=|~] threshold [LIMIT n]] *|id field value [field value ...]",
        "stream",
        "Append an entry to a stream",
    ),
    c("XLEN", "key", "stream", "Number of entries in a stream"),
    c("XRANGE", "key start end [COUNT count]", "stream", "Entries of a stream in an ID range"),
    c("XREVRANGE", "key end start [COUNT count]", "stream", "Entries of a stream in reverse ID order"),
    c(
        "XREAD",
        "[COUNT count] [MAXCOUNT n] [MAXSIZE bytes] [BLOCK ms] STREAMS key [key ...] id [id ...]",
        "stream",
        "Read entries from one or more streams",
    ),
    c(
        "XREADGROUP",
        "GROUP group consumer [COUNT count] [MAXCOUNT n] [MAXSIZE bytes] [BLOCK ms] [NOACK] [CLAIM ms] STREAMS key [key ...] id [id ...]",
        "stream",
        "Read stream entries as part of a consumer group",
    ),
    c("XACK", "key group id [id ...]", "stream", "Acknowledge pending stream entries"),
    c("XACKDEL", "key group [KEEPREF|DELREF|ACKED] IDS numids id [id ...]", "stream", "Acknowledge and delete stream entries"),
    c("XNACK", "key group SILENT|FAIL|FATAL IDS numids id [id ...] [RETRYCOUNT count] [FORCE]", "stream", "Release or fail pending stream entries"),
    c("XPENDING", "key group [[IDLE min-idle-time] start end count [consumer]]", "stream", "Inspect pending entries of a consumer group"),
    c(
        "XCLAIM",
        "key group consumer min-idle-time id [id ...] [IDLE ms] [TIME ms] [RETRYCOUNT n] [FORCE] [JUSTID] [LASTID id]",
        "stream",
        "Claim ownership of pending stream entries",
    ),
    c("XAUTOCLAIM", "key group consumer min-idle-time start [COUNT count] [JUSTID]", "stream", "Automatically claim idle pending stream entries"),
    c("XDEL", "key id [id ...]", "stream", "Delete entries from a stream"),
    c("XDELEX", "key [KEEPREF|DELREF|ACKED] IDS numids id [id ...]", "stream", "Delete stream entries with reference policy"),
    c("XTRIM", "key MAXLEN|MINID [=|~] threshold [LIMIT count] [KEEPREF|DELREF|ACKED]", "stream", "Trim a stream by length or minimum ID"),
    c("XSETID", "key last-id [ENTRIESADDED entries-added] [MAXDELETEDID max-deleted-id]", "stream", "Set a stream's last generated ID"),
    c("XCFGSET", "key [IDMP-DURATION seconds] [IDMP-MAXSIZE entries]", "stream", "Configure idempotent producer tracking for a stream"),
    c("XIDMPRECORD", "key producer iid id", "stream", "Record an idempotent producer ID for a stream entry"),
    c("XGROUP", "CREATE|SETID|DESTROY|CREATECONSUMER|DELCONSUMER|HELP ...", "stream", "Manage stream consumer groups"),
    c("XINFO", "STREAM key [FULL [COUNT n]]|GROUPS key|CONSUMERS key group|HELP", "stream", "Inspect a stream and its consumer groups"),

    // Geospatial indexes
    c("GEOADD", "key [NX|XX] [CH] longitude latitude member [longitude latitude member ...]", "geo", "Add geospatial items (longitude, latitude, name)"),
    c("GEOPOS", "key [member ...]", "geo", "Longitude and latitude of members"),
    c("GEODIST", "key member1 member2 [M|KM|FT|MI]", "geo", "Distance between two geospatial members"),
    c("GEOHASH", "key [member ...]", "geo", "Geohash strings of members"),
    c(
        "GEOSEARCH",
        "key FROMMEMBER member|FROMLONLAT lon lat BYRADIUS r M|KM|FT|MI|BYBOX w h M|KM|FT|MI [ASC|DESC] [COUNT n [ANY]] [WITHCOORD] [WITHDIST] [WITHHASH]",
        "geo",
        "Query geospatial members within a circle or box",
    ),
    c(
        "GEOSEARCHSTORE",
        "destination source FROMMEMBER member|FROMLONLAT lon lat BYRADIUS r M|KM|FT|MI|BYBOX w h M|KM|FT|MI [ASC|DESC] [COUNT n [ANY]] [STOREDIST]",
        "geo",
        "Store GEOSEARCH results into a sorted set",
    ),
    c(
        "GEORADIUS",
        "key longitude latitude radius M|KM|FT|MI [WITHCOORD] [WITHDIST] [WITHHASH] [COUNT n [ANY]] [ASC|DESC] [STORE key|STOREDIST key]",
        "geo",
        "Query members within a radius of coordinates",
    ),
    c(
        "GEORADIUS_RO",
        "key longitude latitude radius M|KM|FT|MI [WITHCOORD] [WITHDIST] [WITHHASH] [COUNT n [ANY]] [ASC|DESC]",
        "geo",
        "Query members within a radius (read-only)",
    ),
    c(
        "GEORADIUSBYMEMBER",
        "key member radius M|KM|FT|MI [WITHCOORD] [WITHDIST] [WITHHASH] [COUNT n [ANY]] [ASC|DESC] [STORE key|STOREDIST key]",
        "geo",
        "Query members within a radius of an existing member",
    ),
    c(
        "GEORADIUSBYMEMBER_RO",
        "key member radius M|KM|FT|MI [WITHCOORD] [WITHDIST] [WITHHASH] [COUNT n [ANY]] [ASC|DESC]",
        "geo",
        "Query members within a radius of a member (read-only)",
    ),

    // HyperLogLog
    c("PFADD", "key [element ...]", "hll", "Add elements to a HyperLogLog sketch"),
    c("PFCOUNT", "key [key ...]", "hll", "Approximate cardinality of one or more HyperLogLogs"),
    c("PFMERGE", "destkey [sourcekey ...]", "hll", "Merge HyperLogLogs into destkey"),
    c("PFDEBUG", "subcommand key", "hll", "Inspect or transform a HyperLogLog's internal representation"),
    c("PFSELFTEST", "", "hll", "Run an internal HyperLogLog self-test"),

    // Sparse arrays
    c("ARSET", "key index value [value ...]", "array", "Set array elements at an index and following indexes"),
    c("ARMSET", "key index value [index value ...]", "array", "Set elements at specified array indexes"),
    c("ARGET", "key index", "array", "Get the element at an array index"),
    c("ARMGET", "key index [index ...]", "array", "Get elements at several array indexes"),
    c("ARGETRANGE", "key start end", "array", "Get every element (or nil) across an index range"),
    c("ARDEL", "key index [index ...]", "array", "Delete elements at specified array indexes"),
    c("ARDELRANGE", "key start end [start end ...]", "array", "Delete elements across one or more index ranges"),
    c("ARLEN", "key", "array", "Highest populated index plus one"),
    c("ARCOUNT", "key", "array", "Number of populated elements in an array"),
    c("ARNEXT", "key", "array", "Next insert index of an array"),
    c("ARSEEK", "key index", "array", "Set the next insert index of an array"),
    c("ARINSERT", "key value [value ...]", "array", "Write values at the array's insert position and advance it"),
    c("ARRING", "key size value [value ...]", "array", "Write values into a fixed-size ring array"),
    c("ARLASTITEMS", "key count [REV]", "array", "Elements before the insert position, wrapping around"),
    c("ARSCAN", "key start end [LIMIT count]", "array", "Scan populated index-value pairs in a range"),
    c(
        "ARGREP",
        "key start end EXACT s|MATCH s|GLOB p|RE r [...] [AND|OR] [LIMIT count] [WITHVALUES] [NOCASE]",
        "array",
        "Search array elements matching predicates",
    ),
    c("AROP", "key start end SUM|MIN|MAX|AND|OR|XOR|USED|MATCH value", "array", "Aggregate or count elements over an index range"),
    c("ARINFO", "key [FULL]", "array", "Inspect slice and directory layout of an array"),

    // Vector sets
    c(
        "VADD",
        "key [REDUCE dim] FP32 blob|VALUES n v ... element [CAS] [NOQUANT|Q8|BIN] [EF ef] [SETATTR json] [M m]",
        "vector",
        "Add or update an element and its vector in a vector set",
    ),
    c("VREM", "key element", "vector", "Remove an element from a vector set"),
    c(
        "VSIM",
        "key ELE element|FP32 blob|VALUES n v ... [WITHSCORES] [WITHATTRIBS] [COUNT n] [EPSILON d] [EF ef] [FILTER expr] [FILTER-EF n] [TRUTH] [NOTHREAD]",
        "vector",
        "Find nearest neighbours in a vector set",
    ),
    c("VCARD", "key", "vector", "Number of elements in a vector set"),
    c("VDIM", "key", "vector", "Vector dimension of a vector set"),
    c("VEMB", "key element [RAW]", "vector", "Stored embedding vector of an element"),
    c("VISMEMBER", "key element", "vector", "Whether an element belongs to a vector set"),
    c("VGETATTR", "key element", "vector", "Get the JSON attributes of a vector set element"),
    c("VSETATTR", "key element json", "vector", "Set or clear the JSON attributes of a vector set element"),
    c("VINFO", "key", "vector", "Metadata and HNSW parameters of a vector set"),
    c("VLINKS", "key element [WITHSCORES]", "vector", "HNSW graph neighbours of an element per layer"),
    c("VRANDMEMBER", "key [count]", "vector", "Random elements from a vector set"),
    c("VRANGE", "key start end [count]", "vector", "Elements of a vector set in lexicographical range"),

    // JSON documents
    c("JSON.SET", "key path value [NX|XX]", "json", "Set the JSON value at path in key"),
    c("JSON.GET", "key [INDENT s] [NEWLINE s] [SPACE s] [NOESCAPE] [path ...]", "json", "Return the JSON value at path(s) in key"),
    c("JSON.DEL", "key [path]", "json", "Delete a value at path in key"),
    c("JSON.FORGET", "key [path]", "json", "Delete a value at path in key (alias of JSON.DEL)"),
    c("JSON.MGET", "key [key ...] path", "json", "Return the values at path from multiple keys"),
    c("JSON.MSET", "key path value [key path value ...]", "json", "Set or update one or more JSON values atomically"),
    c("JSON.MERGE", "key path value", "json", "Merge a given JSON value into matching paths (RFC 7396)"),
    c("JSON.TYPE", "key [path]", "json", "Report the type of JSON value at path"),
    c("JSON.STRLEN", "key [path]", "json", "Report the length of the JSON string at path"),
    c("JSON.STRAPPEND", "key [path] value", "json", "Append a JSON string to the string value(s) at path"),
    c("JSON.ARRLEN", "key [path]", "json", "Report the length of the JSON array at path"),
    c("JSON.ARRAPPEND", "key [path] value [value ...]", "json", "Append JSON values into the array at path"),
    c("JSON.ARRINDEX", "key path value [start [stop]]", "json", "Search for the first occurrence of a JSON value in an array"),
    c("JSON.ARRINSERT", "key path index value [value ...]", "json", "Insert JSON values into the array at path before index"),
    c("JSON.ARRPOP", "key [path [index]]", "json", "Remove and return an element from the index in the array"),
    c("JSON.ARRTRIM", "key path start stop", "json", "Trim an array so that it contains only the specified inclusive range"),
    c("JSON.OBJKEYS", "key [path]", "json", "Return the keys in the object referenced by path"),
    c("JSON.OBJLEN", "key [path]", "json", "Report the number of keys in the JSON object at path"),
    c("JSON.NUMINCRBY", "key path value", "json", "Increment the number value stored at path by value"),
    c("JSON.NUMMULTBY", "key path value", "json", "Multiply the number value stored at path by value"),
    c("JSON.NUMPOWBY", "key path value", "json", "Raise the number value stored at path to the power of value"),
    c("JSON.TOGGLE", "key path", "json", "Toggle a boolean value stored at path"),
    c("JSON.CLEAR", "key [path]", "json", "Clear container values and set numeric values to 0"),
    c("JSON.RESP", "key [path]", "json", "Return the JSON in key in Redis Serialization Protocol (RESP)"),
    c("JSON.DEBUG", "MEMORY key [path]|HELP", "json", "Report a value's memory usage in bytes or show help"),

    // Pub/Sub
    c("PUBLISH", "channel message", "pubsub", "Post a message to a channel"),
    c("SPUBLISH", "shardchannel message", "pubsub", "Post a message to a shard channel"),
    c("SUBSCRIBE", "channel [channel ...]", "pubsub", "Listen for messages published to channels"),
    c("PSUBSCRIBE", "pattern [pattern ...]", "pubsub", "Listen for messages on channels matching glob patterns"),
    c("SSUBSCRIBE", "shardchannel [shardchannel ...]", "pubsub", "Listen for messages published to shard channels"),
    c("UNSUBSCRIBE", "[channel ...]", "pubsub", "Stop listening to channels"),
    c("PUNSUBSCRIBE", "[pattern ...]", "pubsub", "Stop listening to channel patterns"),
    c("SUNSUBSCRIBE", "[shardchannel ...]", "pubsub", "Stop listening to shard channels"),
    c(
        "PUBSUB",
        "CHANNELS [pattern]|NUMSUB [channel ...]|NUMPAT|SHARDCHANNELS [pattern]|SHARDNUMSUB [shardchannel ...]|HELP",
        "pubsub",
        "Inspect Pub/Sub channels and subscribers",
    ),

    // Transactions
    c("MULTI", "", "transaction", "Start queueing commands for an atomic transaction"),
    c("EXEC", "", "transaction", "Execute all commands queued after MULTI"),
    c("DISCARD", "", "transaction", "Discard all commands queued after MULTI"),
    c("WATCH", "key [key ...]", "transaction", "Watch keys to abort the next EXEC if any of them changes"),
    c("UNWATCH", "", "transaction", "Forget all watched keys"),

    // Lua scripts and functions
    c("EVAL", "script numkeys [key ...] [arg ...]", "scripting", "Execute a Lua script"),
    c("EVAL_RO", "script numkeys [key ...] [arg ...]", "scripting", "Execute a read-only Lua script"),
    c("EVALSHA", "sha1 numkeys [key ...] [arg ...]", "scripting", "Execute a cached Lua script by its SHA-1"),
    c("EVALSHA_RO", "sha1 numkeys [key ...] [arg ...]", "scripting", "Execute a cached read-only Lua script by its SHA-1"),
    c(
        "SCRIPT",
        "LOAD script|EXISTS sha1 ...|FLUSH [ASYNC|SYNC]|KILL|DEBUG YES|SYNC|NO|HELP",
        "scripting",
        "Manage the Lua script cache",
    ),
    c("FCALL", "function numkeys [key ...] [arg ...]", "scripting", "Invoke a loaded Lua function"),
    c("FCALL_RO", "function numkeys [key ...] [arg ...]", "scripting", "Invoke a loaded read-only Lua function"),
    c(
        "FUNCTION",
        "LOAD [REPLACE] code|DELETE lib|LIST [LIBRARYNAME pat] [WITHCODE]|STATS|KILL|FLUSH [ASYNC|SYNC]|DUMP|RESTORE payload [FLUSH|APPEND|REPLACE]|HELP",
        "scripting",
        "Manage loaded Lua function libraries",
    ),

    // Access control
    c("AUTH", "[username] password", "acl", "Authenticate the connection"),
    c(
        "ACL",
        "LIST|USERS|GETUSER user|SETUSER user [rule ...]|DELUSER user ...|CAT [category]|GENPASS [bits]|WHOAMI|LOG [count|RESET]|DRYRUN user cmd ...|LOAD|SAVE|HELP",
        "acl",
        "Manage users, permissions and the ACL security log",
    ),

    // Connection and server
    c("PING", "[message]", "server", "Check the connection"),
    c("ECHO", "message", "server", "Return the message"),
    c("HELLO", "[protover [AUTH username password] [SETNAME clientname]]", "server", "Handshake protocol version (2 or 3) and connection options"),
    c("SELECT", "index", "server", "Select the database the connection uses (0 to 15)"),
    c("RESET", "", "server", "Reset connection state back to a fresh connection"),
    c("QUIT", "", "server", "Close the connection"),
    c(
        "CLIENT",
        "ID|INFO|LIST ...|GETNAME|SETNAME name|SETINFO attr val|KILL ...|PAUSE ms [WRITE|ALL]|UNPAUSE|REPLY ON|OFF|SKIP|TRACKING ...|TRACKINGINFO|GETREDIR|CACHING YES|NO|UNBLOCK id [TIMEOUT|ERROR]|NO-EVICT ON|OFF|NO-TOUCH ON|OFF|HELP",
        "server",
        "Inspect and control client connections",
    ),
    c(
        "COMMAND",
        "[COUNT|LIST [FILTERBY ...]|INFO [command ...]|DOCS [command ...]|GETKEYS command ...|GETKEYSANDFLAGS command ...|HELP]",
        "server",
        "Introspect supported commands and their key specs",
    ),
    c(
        "CONFIG",
        "GET pattern [pattern ...]|SET parameter value [parameter value ...]|RESETSTAT|REWRITE|HELP",
        "server",
        "Read or modify server configuration parameters",
    ),
    c("INFO", "[section ...]", "server", "Server information and statistics"),
    c("TIME", "", "server", "Current server Unix time as [seconds, microseconds]"),
    c("ROLE", "", "server", "Replication role of the server"),
    c("REPLICAOF", "host port|NO ONE", "server", "Make the server a replica of another instance, or promote it to primary"),
    c("SLAVEOF", "host port|NO ONE", "server", "Alias for REPLICAOF"),
    c("REPLCONF", "option value [option value ...]", "server", "Internal replication configuration and ACK handshake"),
    c("PSYNC", "replicationid offset", "server", "Internal replication partial/full synchronization"),
    c("SYNC", "", "server", "Internal legacy full replication synchronization"),
    c("MEMORY", "USAGE key [SAMPLES count]|STATS|DOCTOR|MALLOC-STATS|PURGE|HELP", "server", "Inspect memory usage"),
    c("SLOWLOG", "GET [count]|LEN|RESET|HELP", "server", "Inspect or reset the slow queries log"),
    c(
        "LATENCY",
        "HISTOGRAM [command ...]|LATEST|HISTORY event|GRAPH event|RESET [event ...]|DOCTOR|HELP",
        "server",
        "Inspect command latency histograms and diagnostics",
    ),
    c(
        "HOTKEYS",
        "START METRICS count [CPU] [NET] [COUNT k] [DURATION s] [SAMPLE ratio]|STOP|GET|RESET|HELP",
        "server",
        "Track hot keys by CPU time or network bytes",
    ),
    c("MONITOR", "", "server", "Stream every command processed by the server in real time"),
    c(
        "DEBUG",
        "SLEEP seconds|OBJECT key|POPULATE count [prefix] [size]|PROTOCOL type|ERROR msg|LOG msg|SET-ACTIVE-EXPIRE 0|1|HELP",
        "server",
        "Debugging and testing utilities",
    ),
    c("SAVE", "", "server", "Synchronously save a snapshot to disk"),
    c("BGSAVE", "[SCHEDULE]", "server", "Asynchronously save a snapshot in the background"),
    c("BGREWRITEAOF", "", "server", "Asynchronously compact the append-only journal"),
    c("LASTSAVE", "", "server", "Unix timestamp of the last successful snapshot"),
    c("WAIT", "numreplicas timeout", "server", "Wait for replicas to acknowledge writes"),
    c("WAITAOF", "numlocal numreplicas timeout", "server", "Wait for local and replica AOF sync"),
    c("SHUTDOWN", "[NOSAVE|SAVE] [NOW] [FORCE] [ABORT]", "server", "Save data and shut down the server"),
    c("LOLWUT", "[VERSION version] [argument ...]", "server", "Display generative computer art and the server version"),

    // Clustering and slot migration
    c(
        "CLUSTER",
        "subcommand [arg ...]",
        "cluster",
        "Manage Redis Cluster nodes, hash slots, failover, and migrations",
    ),
    c("ASKING", "", "cluster", "Allow the next command to run against an importing hash slot"),
    c("READONLY", "", "cluster", "Enable read queries on a cluster replica connection"),
    c("READWRITE", "", "cluster", "Disable read queries on a cluster replica connection"),
    c(
        "MIGRATE",
        "host port key|\"\" destination-db timeout [COPY] [REPLACE] [AUTH password|AUTH2 user password] [KEYS key ...]",
        "cluster",
        "Atomically transfer one or more keys to another instance",
    ),
    c(
        "RESTORE-ASKING",
        "key ttl serialized-value [REPLACE] [ABSTTL] [IDLETIME seconds] [FREQ frequency]",
        "cluster",
        "Restore a serialized key onto an importing cluster hash slot",
    ),
    c(
        "TRIMSLOTS",
        "RANGES numranges start end [start end ...]",
        "cluster",
        "Delete all keys belonging to the specified hash slot ranges",
    ),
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
            out.push_str(&format!("                   @{name:<12} {title}\n"));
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
            out.push_str(&format!("  {:<21} {}\n", cmd.name, cmd.summary));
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
    fn every_command_belongs_to_a_listed_group_and_every_group_has_commands() {
        for cmd in COMMANDS {
            assert!(group(cmd.group).is_some(), "{} has group {}", cmd.name, cmd.group);
            assert!(!cmd.summary.is_empty(), "{} has empty summary", cmd.name);
        }
        for (g, _) in GROUPS {
            assert!(COMMANDS.iter().any(|c| c.group == *g), "group @{g} has no commands");
        }
    }

    #[test]
    fn names_are_unique_and_upper_case() {
        let mut names: Vec<_> = COMMANDS.iter().map(|c| c.name).collect();
        assert!(names.iter().all(|n| {
            !n.is_empty()
                && n.bytes()
                    .all(|b| b.is_ascii_uppercase() || b == b'_' || b == b'.' || b == b'-')
        }));
        names.sort_unstable();
        let len = names.len();
        names.dedup();
        assert_eq!(names.len(), len);
    }

    #[test]
    fn help_covers_commands_and_groups() {
        assert!(help("set").contains("KEEPTTL"));
        assert!(help("@hash").contains("HGETALL"));
        assert!(help("@vector").contains("VSIM"));
        assert!(help("@array").contains("ARSET"));
        assert!(help("@acl").contains("ACL"));
        assert!(help("").contains("@zset"));
        assert!(help("nope").starts_with("No command"));
    }

    #[test]
    fn catalog_matches_server_command_list_both_ways() {
        use bytes::Bytes;
        use cachyon::engine::Engine;
        use cachyon::resp::Resp;
        use cachyon::store::Store;
        use std::collections::BTreeSet;

        let engine = Engine::new(Store::new(1));
        let Resp::Array(items) = engine.execute(&[
            Bytes::from_static(b"COMMAND"),
            Bytes::from_static(b"LIST"),
        ]) else {
            panic!("COMMAND LIST did not return an array");
        };
        let server_top: BTreeSet<String> = items
            .into_iter()
            .filter_map(|item| match item {
                Resp::Bulk(name) => Some(String::from_utf8(name.to_vec()).unwrap()),
                _ => None,
            })
            .filter(|name| !name.contains('|'))
            .map(|name| name.to_ascii_uppercase())
            .collect();

        let cli_top: BTreeSet<&str> = COMMANDS.iter().map(|cmd| cmd.name).collect();

        for name in &cli_top {
            assert!(
                server_top.contains(*name),
                "{name} is in COMMANDS but not in server COMMAND LIST"
            );
        }
        let missing: Vec<&String> = server_top
            .iter()
            .filter(|name| !cli_top.contains(name.as_str()))
            .collect();
        assert!(
            missing.is_empty(),
            "top-level commands in server COMMAND LIST missing from cli::commands::COMMANDS: {missing:?}"
        );
    }
}
