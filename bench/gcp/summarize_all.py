"""Summarize an all_commands.py GCP benchmark log into Markdown tables.

Usage: python3 bench/gcp/summarize_all.py bench-out/2027-01-01-gcp-all-commands.log
"""
import collections
import json
import statistics
import sys

SERVERS_ORDER = [
    "cachyon-t16", "cachyon-t8", "cachyon-t4", "cachyon-t2", "cachyon-t1",
    "redis-1t", "redis-io4", "redis-io8",
    "valkey-io4", "valkey-io8",
    "dragonfly-t16", "dragonfly-t8", "dragonfly-t4", "dragonfly-t2",
]
NAMES = {
    "cachyon-t16": "Cachyon 16 thr",
    "cachyon-t8": "Cachyon 8 thr",
    "cachyon-t4": "Cachyon 4 thr",
    "cachyon-t2": "Cachyon 2 thr",
    "cachyon-t1": "Cachyon 1 thr",
    "redis-1t": "Redis 8.12 (1 thr)",
    "redis-io4": "Redis 8.12 (4 I/O)",
    "redis-io8": "Redis 8.12 (8 I/O)",
    "valkey-io4": "Valkey 9.2 (4 I/O)",
    "valkey-io8": "Valkey 9.2 (8 I/O)",
    "dragonfly-t16": "Dragonfly 16 thr (io_uring)",
    "dragonfly-t8": "Dragonfly 8 thr (io_uring)",
    "dragonfly-t4": "Dragonfly 4 thr (io_uring)",
    "dragonfly-t2": "Dragonfly 2 thr (io_uring)",
}

results = collections.defaultdict(lambda: collections.defaultdict(list))
skips = collections.defaultdict(set)
meta = {}  # wl -> (family, desc, tool)
order = []
verify = []
errors = []
net = {}

for line in open(sys.argv[1]):
    kind, _, body = line.partition(" ")
    if kind == "RESULT":
        r = json.loads(body)
        wl = r["workload"]
        if wl not in meta:
            meta[wl] = (r["family"], r["desc"], r["tool"])
            order.append(wl)
        results[wl][r["server"]].append(r)
    elif kind == "SKIP":
        s = json.loads(body)
        wl = s["workload"]
        if wl not in meta:
            meta[wl] = (s["family"], s["desc"], "memtier")
            order.append(wl)
        skips[wl].add(s["server"])
    elif kind == "VERIFY":
        verify.append(json.loads(body))
    elif kind == "ERROR":
        errors.append(json.loads(body))
    elif kind == "NETWORK":
        net = json.loads(body)
    elif kind == "SERVER_LOG":
        sl = json.loads(body)
        srv = sl.get("server", "")
        if srv.startswith("dragonfly-"):
            low = sl.get("log", "").lower()
            if "epoll" in low and "io_uring" not in low:
                NAMES[srv] = NAMES.get(srv, srv).replace("io_uring", "epoll")

seen = []
for wl in order:
    for s in results[wl]:
        if s not in seen:
            seen.append(s)
servers = [s for s in SERVERS_ORDER if s in seen] + [s for s in seen if s not in SERVERS_ORDER]


def med(rows, key):
    vals = [r[key] for r in rows if r.get(key) is not None]
    return statistics.median(vals) if vals else None


def fmt_ops(x):
    if x >= 1_000_000:
        return f"{x / 1e6:.2f}M"
    if x >= 10_000:
        return f"{x / 1e3:,.0f}k"
    if x >= 1_000:
        return f"{x / 1e3:,.1f}k"
    return f"{x:,.0f}"


def fmt_gbps(rows):
    kb = med(rows, "kb_per_sec")
    if not kb:
        return "–"
    gbps = kb * 8 / 1e6
    gbs = kb / 1e6
    return f"{gbps:.2f} Gbit/s ({gbs:.2f} GB/s)"


if net:
    print(f"Network: {net}\n")

print("### Throughput (ops/sec, median across rounds)\n")
print("| Family | Workload | " + " | ".join(NAMES.get(s, s) for s in servers) + " |")
print("|---|---|" + "---:|" * len(servers))
for wl in order:
    family, desc, _ = meta[wl]
    cells = []
    for s in servers:
        rows = results[wl].get(s)
        if rows:
            cells.append(fmt_ops(med(rows, "ops")))
        elif s in skips[wl]:
            cells.append("n/a")
        else:
            cells.append("–")
    print(f"| {family} | {desc} | " + " | ".join(cells) + " |")

print("\n### Large KV-Cache Bandwidth (Gbit/s & GB/s, median)\n")
print("| Workload | " + " | ".join(NAMES.get(s, s) for s in servers) + " |")
print("|---|" + "---:|" * len(servers))
for wl in order:
    family, desc, _ = meta[wl]
    if family != "KV-Cache":
        continue
    cells = [fmt_gbps(results[wl][s]) if results[wl].get(s) else "–" for s in servers]
    print(f"| {desc} | " + " | ".join(cells) + " |")

print("\n### p99 Latency (ms, median)\n")
print("| Family | Workload | " + " | ".join(NAMES.get(s, s) for s in servers) + " |")
print("|---|---|" + "---:|" * len(servers))
for wl in order:
    family, desc, _ = meta[wl]
    cells = []
    for s in servers:
        rows = results[wl].get(s)
        if rows and med(rows, "p99_ms") is not None:
            cells.append(f"{med(rows, 'p99_ms'):.2f}")
        elif s in skips[wl]:
            cells.append("n/a")
        else:
            cells.append("–")
    print(f"| {family} | {desc} | " + " | ".join(cells) + " |")

if verify:
    print(f"\nReply checks: {len(verify)} runs × {verify[0]['checked']} keys, "
          f"{sum(v['wrong'] for v in verify)} wrong values.")
if errors:
    print(f"Errors ({len(errors)}):")
    for e in errors:
        print(" ", e)
