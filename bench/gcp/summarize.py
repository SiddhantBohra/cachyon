"""Turn a GCP fair-run log (RESULT/VERIFY lines from fair.py) into Markdown tables.

Usage: python3 bench/gcp/summarize.py bench-out/2026-12-31-fair-gcp.log
Prints medians over rounds, with the half-range across rounds as ±%.
"""
import collections
import json
import statistics
import sys

MAIN = ["cachyon-t16", "redis-1t", "redis-io8", "valkey-io8", "dragonfly-t16"]
NAMES = {
    "cachyon-t16": "Cachyon 16 thr",
    "redis-1t": "Redis 1 thr",
    "redis-io8": "Redis 8 I/O thr",
    "valkey-io8": "Valkey 8 I/O thr",
    "dragonfly-t16": "Dragonfly 16 thr (io_uring)",
}
SWEEP = ["cachyon-t1", "cachyon-t2", "cachyon-t4", "cachyon-t8", "cachyon-t16"]

results = collections.defaultdict(lambda: collections.defaultdict(list))
desc = {}
verify = []
server_cpus = 16
client_cpus = 16
for line in open(sys.argv[1]):
    kind, _, body = line.partition(" ")
    if kind == "RESULT":
        r = json.loads(body)
        results[r["workload"]][r["server"]].append(r)
        desc[r["workload"]] = f"{r['desc']} ({r['tool']})"
    elif kind == "VERIFY":
        verify.append(json.loads(body))
    elif kind == "MACHINE":
        m = json.loads(body)
        if m.get("role") == "client" and m.get("cpus"):
            client_cpus = m["cpus"]
        elif m.get("role") == "server" and "cpus=" in m.get("info", ""):
            server_cpus = int(m["info"].split("cpus=")[1].split()[0])
    elif kind == "SERVER_LOG":
        sl = json.loads(body)
        if sl.get("server") == "dragonfly-t16" and "epoll" in sl.get("log", "").lower() and "io_uring" not in sl.get("log", "").lower():
            NAMES["dragonfly-t16"] = "Dragonfly 16 thr (epoll)"


def med(rows, key):
    vals = [r[key] for r in rows if r.get(key) is not None]
    return statistics.median(vals) if vals else None


def spread(rows):
    ops = [r["ops"] for r in rows]
    m = statistics.median(ops)
    return (max(ops) - min(ops)) / 2 / m * 100 if m else 0.0


def k(x):
    return f"{x / 1e3:,.0f}k"


def table(title, servers, value):
    print(f"\n### {title}\n")
    print("| Workload | " + " | ".join(NAMES.get(s, s) for s in servers) + " |")
    print("|---|" + "---:|" * len(servers))
    for wl, by_server in results.items():
        cells = []
        for s in servers:
            rows = by_server.get(s)
            cells.append(value(rows) if rows else "–")
        if any(c != "–" for c in cells):
            print(f"| {desc[wl]} | " + " | ".join(cells) + " |")


table("Throughput (ops/sec, median of 3 rounds, ±half-range)", MAIN,
      lambda rows: f"{k(med(rows, 'ops'))} ±{spread(rows):.0f}%")
table("p99 latency (ms, median)", MAIN, lambda rows: f"{med(rows, 'p99_ms'):.1f}")
table(f"Server CPU during the measurement (vCPUs of {server_cpus}, median)", MAIN,
      lambda rows: f"{med(rows, 'server_vcpu'):.1f}")
table(f"Client CPU during the measurement (vCPUs of {client_cpus}, median)", MAIN,
      lambda rows: f"{med(rows, 'client_vcpu'):.1f}")
table("Network data rate (Gbit/s, memtier only, median)", MAIN,
      lambda rows: (f"{med(rows, 'kb_per_sec') * 8 / 1e6:.2f}"
                    if med(rows, 'kb_per_sec') else "–"))
table("Cachyon thread sweep: throughput (server vCPUs)", SWEEP,
      lambda rows: f"{k(med(rows, 'ops'))} ({med(rows, 'server_vcpu'):.1f})")

if verify:
    print(f"\nReply check: {len(verify)} checks of {verify[0]['checked']} keys, "
          f"{sum(v['wrong'] for v in verify)} wrong values.")
counts = {s: sum(len(b.get(s, [])) for b in results.values()) for s in MAIN + SWEEP[:-1]}
print("Measurements per server:", counts)
