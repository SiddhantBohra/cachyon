"""Turn a fair-run log (RESULT/VERIFY lines from fair.py) into Markdown tables.

Usage: python3 summarize.py docs/benchmarks/2026-12-11-fair-railway.log
Prints medians over rounds, with the half-range across rounds as ±%.
"""
import collections
import json
import statistics
import sys

MAIN = ["cachyon-t8", "redis-1t", "redis-io7", "valkey-io7", "dragonfly-t8"]
NAMES = {"cachyon-t8": "Cachyon 8 thr", "redis-1t": "Redis 1 thr",
         "redis-io7": "Redis 7 I/O thr", "valkey-io7": "Valkey 7 I/O thr",
         "dragonfly-t8": "Dragonfly 8 thr (epoll)"}
SWEEP = ["cachyon-t1", "cachyon-t2", "cachyon-t4", "cachyon-t8"]

results = collections.defaultdict(lambda: collections.defaultdict(list))
desc = {}
verify = []
for line in open(sys.argv[1]):
    kind, _, body = line.partition(" ")
    if kind == "RESULT":
        r = json.loads(body)
        results[r["workload"]][r["server"]].append(r)
        desc[r["workload"]] = f"{r['desc']} ({r['tool']})"
    elif kind == "VERIFY":
        verify.append(json.loads(body))


def med(rows, key):
    vals = [r[key] for r in rows if r.get(key) is not None]
    return statistics.median(vals) if vals else None


def spread(rows):
    ops = [r["ops"] for r in rows]
    m = statistics.median(ops)
    return (max(ops) - min(ops)) / 2 / m * 100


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
table("Server CPU during the measurement (vCPUs of 8, median)", MAIN,
      lambda rows: f"{med(rows, 'server_vcpu'):.1f}")
table("Client CPU during the measurement (vCPUs of 8, median)", MAIN,
      lambda rows: f"{med(rows, 'client_vcpu'):.1f}")
table("Network data rate (Gbit/s, memtier only, median)", MAIN,
      lambda rows: (f"{med(rows, 'kb_per_sec') * 8 / 1e6:.2f}"
                    if med(rows, 'kb_per_sec') else "–"))
table("Cachyon thread sweep: throughput (server vCPUs)", SWEEP,
      lambda rows: f"{k(med(rows, 'ops'))} ({med(rows, 'server_vcpu'):.1f})")

bad = [v for v in verify if v["wrong"]]
print(f"\nReply check: {len(verify)} checks of {verify[0]['checked']} keys, "
      f"{sum(v['wrong'] for v in verify)} wrong values.")
counts = {s: sum(len(b.get(s, [])) for b in results.values()) for s in MAIN + SWEEP[:-1]}
print("Measurements per server:", counts)
