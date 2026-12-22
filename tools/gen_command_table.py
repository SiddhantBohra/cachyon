#!/usr/bin/env python3
"""Generate src/commands/table.rs from a reference Redis.

    docker run --rm -d -p 6431:6379 redis:8.12.2
    python3 tools/gen_command_table.py [HOST:]PORT > src/commands/table.rs

Sends the reference `COMMAND` (the same reply as `redis-cli COMMAND INFO`
shows, read here as raw RESP2 so that status strings and bulk strings stay
apart) and writes one table row per command and per subcommand: its name,
arity, flags, first key, last key, key step, ACL categories, tips, key
specifications and subcommands, which is everything a `COMMAND INFO` entry
holds. `commands::command` rebuilds the reference's entries from these rows.

The reference lists commands and subcommands in hash-table order, which
changes from one process to the next; rows and subcommands are sorted by
name here, so regenerating against the same Redis version gives the same
file.

Before writing anything the script checks itself: every entry, rebuilt from
its row the way `commands::command::info_entry` rebuilds it, must be the
entry the reference sent, byte for byte (with subcommands in sorted order).
"""

import socket
import sys


def fetch(host, port, *args):
    """Send one command, return its reply as a tree of (type, value)."""
    with socket.create_connection((host, port)) as sock:
        request = b"*%d\r\n" % len(args)
        for arg in args:
            request += b"$%d\r\n%s\r\n" % (len(arg), arg)
        sock.sendall(request)
        stream = sock.makefile("rb")

        def one():
            line = stream.readline()[:-2]
            kind, rest = line[:1], line[1:]
            if kind in (b"+", b"-"):
                return (kind.decode(), rest.decode())
            if kind == b":":
                return (":", int(rest))
            if kind == b"$":
                return ("$", stream.read(int(rest) + 2)[:-2].decode())
            if kind == b"*":
                return ("*", [one() for _ in range(int(rest))])
            raise ValueError(f"not RESP2: {line!r}")

        return one()


def encode(node):
    kind, value = node
    if kind == "+":
        return b"+" + value.encode() + b"\r\n"
    if kind == ":":
        return b":%d\r\n" % value
    if kind == "$":
        return b"$%d\r\n%s\r\n" % (len(value.encode()), value.encode())
    return b"*%d\r\n" % len(value) + b"".join(encode(item) for item in value)


def texts(node, kind):
    assert node[0] == "*" and all(item[0] == kind for item in node[1]), node
    return [item[1] for item in node[1]]


def fields(node):
    """A flat RESP2 map as an ordered list of (name, value)."""
    items = node[1]
    assert len(items) % 2 == 0 and all(item[0] == "$" for item in items[::2]), node
    return [(items[i][1], items[i + 1]) for i in range(0, len(items), 2)]


def parse_key_spec(node):
    spec = {"notes": None}
    for name, value in fields(node):
        if name == "notes":
            assert value[0] == "$"
            spec["notes"] = value[1]
        elif name == "flags":
            spec["flags"] = texts(value, "+")
        elif name == "begin_search":
            inner = dict(fields(value))
            kind = inner["type"][1]
            args = dict(fields(inner["spec"]))
            if kind == "index":
                spec["begin"] = ("index", args["index"][1])
            elif kind == "keyword":
                spec["begin"] = ("keyword", args["keyword"][1], args["startfrom"][1])
            else:
                assert kind == "unknown" and not args, node
                spec["begin"] = ("unknown",)
        elif name == "find_keys":
            inner = dict(fields(value))
            kind = inner["type"][1]
            args = dict(fields(inner["spec"]))
            if kind == "range":
                spec["find"] = ("range", args["lastkey"][1], args["keystep"][1], args["limit"][1])
            elif kind == "keynum":
                spec["find"] = ("keynum", args["keynumidx"][1], args["firstkey"][1], args["keystep"][1])
            else:
                assert kind == "unknown" and not args, node
                spec["find"] = ("unknown",)
        else:
            raise ValueError(f"unknown key spec field {name}")
    return spec


def parse_entry(node, rows):
    """Add the row of `node`, and of each of its subcommands, to `rows`."""
    kind, items = node
    assert kind == "*" and len(items) == 10, node
    row = {
        "name": items[0][1],
        "arity": items[1][1],
        "flags": texts(items[2], "+"),
        "first_key": items[3][1],
        "last_key": items[4][1],
        "key_step": items[5][1],
        "acl_categories": texts(items[6], "+"),
        "tips": texts(items[7], "$"),
        "key_specs": [parse_key_spec(spec) for spec in items[8][1]],
        "subcommands": sorted(sub[1][0][1] for sub in items[9][1]),
    }
    assert row["name"].upper() not in rows, row["name"]
    rows[row["name"].upper()] = row
    for sub in items[9][1]:
        parse_entry(sub, rows)
    return row


def bulk(text):
    return ("$", text)


def rebuild(row, rows):
    """The COMMAND INFO entry of `row`: what `info_entry` builds in Rust."""
    specs = []
    for spec in row["key_specs"]:
        begin, find = spec["begin"], spec["find"]
        if begin[0] == "index":
            begin_spec = [bulk("index"), (":", begin[1])]
        elif begin[0] == "keyword":
            begin_spec = [bulk("keyword"), bulk(begin[1]), bulk("startfrom"), (":", begin[2])]
        else:
            begin_spec = []
        if find[0] == "range":
            find_spec = [bulk("lastkey"), (":", find[1]), bulk("keystep"), (":", find[2]),
                         bulk("limit"), (":", find[3])]
        elif find[0] == "keynum":
            find_spec = [bulk("keynumidx"), (":", find[1]), bulk("firstkey"), (":", find[2]),
                         bulk("keystep"), (":", find[3])]
        else:
            find_spec = []
        items = []
        if spec["notes"] is not None:
            items += [bulk("notes"), bulk(spec["notes"])]
        items += [
            bulk("flags"), ("*", [("+", flag) for flag in spec["flags"]]),
            bulk("begin_search"),
            ("*", [bulk("type"), bulk(begin[0]), bulk("spec"), ("*", begin_spec)]),
            bulk("find_keys"),
            ("*", [bulk("type"), bulk(find[0]), bulk("spec"), ("*", find_spec)]),
        ]
        specs.append(("*", items))
    return ("*", [
        bulk(row["name"]),
        (":", row["arity"]),
        ("*", [("+", flag) for flag in row["flags"]]),
        (":", row["first_key"]),
        (":", row["last_key"]),
        (":", row["key_step"]),
        ("*", [("+", category) for category in row["acl_categories"]]),
        ("*", [bulk(tip) for tip in row["tips"]]),
        ("*", specs),
        ("*", [rebuild(rows[name.upper()], rows) for name in row["subcommands"]]),
    ])


def with_sorted_subcommands(node):
    items = list(node[1])
    subcommands = sorted((with_sorted_subcommands(sub) for sub in items[9][1]),
                         key=lambda sub: sub[1][0][1])
    items[9] = ("*", subcommands)
    return ("*", items)


def rust_str(text):
    assert all(32 <= ord(ch) < 127 for ch in text), text
    return '"' + text.replace("\\", "\\\\").replace('"', '\\"') + '"'


def rust_strs(items):
    return "&[" + ", ".join(rust_str(item) for item in items) + "]"


def rust_key_spec(spec):
    begin, find = spec["begin"], spec["find"]
    if begin[0] == "index":
        begin_text = f"BeginSearch::Index({begin[1]})"
    elif begin[0] == "keyword":
        begin_text = f"BeginSearch::Keyword {{ keyword: {rust_str(begin[1])}, startfrom: {begin[2]} }}"
    else:
        begin_text = "BeginSearch::Unknown"
    if find[0] == "range":
        find_text = f"FindKeys::Range {{ lastkey: {find[1]}, keystep: {find[2]}, limit: {find[3]} }}"
    elif find[0] == "keynum":
        find_text = f"FindKeys::Keynum {{ keynumidx: {find[1]}, firstkey: {find[2]}, keystep: {find[3]} }}"
    else:
        find_text = "FindKeys::Unknown"
    notes = "None" if spec["notes"] is None else f"Some({rust_str(spec['notes'])})"
    return (f"KeySpec {{ notes: {notes}, flags: {rust_strs(spec['flags'])}, "
            f"begin: {begin_text}, find: {find_text} }}")


HEADER = '''//! The reference Redis's command table: every command and subcommand of
//! Redis {version}, with what `COMMAND INFO` reports for it.
//!
//! GENERATED by `tools/gen_command_table.py` from the reference's `COMMAND`
//! reply; do not edit by hand. The reference is the official Docker image
//! (`redis:{version}`, the one `tests/compat.rs` names), which loads the
//! Redis Stack modules: their commands (`JSON.*`, `FT.*`, `TS.*`, `BF.*`
//! and the rest) are rows here too. A Redis built without them has the
//! same rows for everything else. To regenerate, with that image listening
//! on a port:
//!
//! ```text
//! python3 tools/gen_command_table.py PORT > src/commands/table.rs
//! ```
//!
//! This is what Redis has, not what Cachyon implements: that list is
//! `commands::command::IMPLEMENTED`, and a test keeps it exact.

/// One command (`get`) or subcommand (`client|setname`) of the reference.
#[derive(Debug)]
pub struct Command {{
    /// The name in upper case, which is what [`lookup`] searches by. A
    /// subcommand is `CONTAINER|SUBCOMMAND`.
    pub name: &'static str,
    /// The name as the reference spells it.
    pub spelling: &'static str,
    /// Number of arguments, the name included; `-N` means at least `N`.
    pub arity: i32,
    /// Command flags, in the reference's order.
    pub flags: &'static [&'static str],
    /// The legacy key range: first key, last key and step (0 when the
    /// command has no key, or none in a fixed place).
    pub first_key: i32,
    pub last_key: i32,
    pub key_step: i32,
    /// Whether the keys are not where the legacy range says: the
    /// `movablekeys` flag.
    pub movable_keys: bool,
    /// ACL categories, in the reference's order, each starting with `@`.
    pub acl_categories: &'static [&'static str],
    /// Command tips.
    pub tips: &'static [&'static str],
    /// Where the keys are among the arguments.
    pub key_specs: &'static [KeySpec],
    /// The names (as [`Command::name`]) of this command's subcommands,
    /// sorted; each has a row of its own.
    pub subcommands: &'static [&'static str],
}}

/// One key specification: where to start looking for keys, and how many
/// there are from there.
#[derive(Debug)]
pub struct KeySpec {{
    pub notes: Option<&'static str>,
    pub flags: &'static [&'static str],
    pub begin: BeginSearch,
    pub find: FindKeys,
}}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum BeginSearch {{
    /// The argument at this index (the name is 0).
    Index(i32),
    /// The argument after `keyword`, searched for from `startfrom` (from
    /// the end, backwards, when negative).
    Keyword {{ keyword: &'static str, startfrom: i32 }},
    Unknown,
}}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum FindKeys {{
    /// Keys from the start up to `lastkey` (relative to the start; counted
    /// from the last argument when negative), every `keystep` arguments.
    /// With `lastkey` -1, a `limit` of 2 or more stops at 1/`limit` of the
    /// remaining arguments.
    Range {{ lastkey: i32, keystep: i32, limit: i32 }},
    /// The argument `keynumidx` after the start holds the number of keys;
    /// they begin `firstkey` after the start, every `keystep` arguments.
    Keynum {{ keynumidx: i32, firstkey: i32, keystep: i32 }},
    Unknown,
}}

/// The row for `name`, which must be in upper case (a subcommand as
/// `CONTAINER|SUBCOMMAND`).
pub fn lookup(name: &[u8]) -> Option<&'static Command> {{
    COMMANDS
        .binary_search_by(|command| command.name.as_bytes().cmp(name))
        .ok()
        .map(|at| &COMMANDS[at])
}}

/// Every command and subcommand, sorted by [`Command::name`].
pub static COMMANDS: &[Command] = &[
'''


def main():
    target = sys.argv[1] if len(sys.argv) > 1 else "6379"
    host, _, port = target.rpartition(":")
    host = host or "127.0.0.1"
    reply = fetch(host, int(port), b"COMMAND")
    info = fetch(host, int(port), b"INFO", b"server")[1]
    version = next(line.split(":")[1] for line in info.splitlines()
                   if line.startswith("redis_version:"))

    rows = {}
    top = [(entry, parse_entry(entry, rows)) for entry in reply[1]]
    for entry, row in top:
        expected = encode(with_sorted_subcommands(entry))
        assert encode(rebuild(row, rows)) == expected, f"{row['name']} does not round-trip"

    out = [HEADER.format(version=version)]
    for name in sorted(rows, key=lambda name: name.encode()):
        row = rows[name]
        specs = ", ".join(rust_key_spec(spec) for spec in row["key_specs"])
        movable = "true" if "movablekeys" in row["flags"] else "false"
        out.append(
            f"    Command {{ name: {rust_str(name)}, spelling: {rust_str(row['name'])}, "
            f"arity: {row['arity']}, flags: {rust_strs(row['flags'])}, "
            f"first_key: {row['first_key']}, last_key: {row['last_key']}, "
            f"key_step: {row['key_step']}, movable_keys: {movable}, "
            f"acl_categories: {rust_strs(row['acl_categories'])}, "
            f"tips: {rust_strs(row['tips'])}, key_specs: &[{specs}], "
            f"subcommands: {rust_strs(sub.upper() for sub in row['subcommands'])} }},\n"
        )
    out.append("];\n")
    sys.stdout.write("".join(out))
    print(f"{len(top)} commands, {len(rows) - len(top)} subcommands of Redis {version}",
          file=sys.stderr)


if __name__ == "__main__":
    main()
