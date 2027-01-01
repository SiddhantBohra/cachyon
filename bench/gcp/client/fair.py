"""Fair benchmark driver for GCP: every server on one VM, two load generators.

The server VM runs bench/gcp/server/control.py, which starts one server at a
time on port 6379. For each round (order alternates: forward, reverse,
forward, ...) and each server, this script:

  1. asks the control program to start the server (and records its startup log
     on round 1 so we can verify Dragonfly's io_uring mode and Cachyon's shards),
  2. runs every workload, flushing the data set first and prefilling it for
     reads, and records client and server CPU use during each measurement,
  3. writes known values and reads them back to check replies.

Output, one JSON object per line on stdout:
  MACHINE {...}      client and server machine descriptions
  SERVER_LOG {...}   startup log excerpt on round 1 per server
  RESULT {...}       one measurement: server, round, workload, ops/sec, latency,
                     client and server CPU in vCPUs
  VERIFY {...}       reply check per server and round
  BENCH DONE         end.

Settings (environment): SERVER_HOST, ROUNDS, DURATION (seconds per memtier
run), MAIN and SWEEP (space-separated server names), ONLY (workload names to
run, for testing), RB_P1 and RB_P64 (redis-benchmark requests per run),
CLIENT_THREADS, CONNS_PER_THREAD.
"""
import json
import os
import socket
import subprocess
import tempfile
import time
import urllib.request

HOST = os.environ.get("SERVER_HOST", "127.0.0.1")
CONTROL = f"http://[{HOST}]:7000" if ":" in HOST else f"http://{HOST}:7000"
ROUNDS = int(os.environ.get("ROUNDS", "3"))
DURATION = int(os.environ.get("DURATION", "20"))
CPUS = os.cpu_count() or 1
MAIN = os.environ.get(
    "MAIN", "cachyon-t16 redis-1t redis-io8 valkey-io8 dragonfly-t16").split()
SWEEP = os.environ.get("SWEEP", "cachyon-t1 cachyon-t2 cachyon-t4 cachyon-t8").split()
ONLY = set(os.environ.get("ONLY", "").split())
RB_P1 = int(os.environ.get("RB_P1", "2000000"))    # requests per unbatched run
RB_P64 = int(os.environ.get("RB_P64", "40000000"))  # requests per batched run
THREADS = int(os.environ.get("CLIENT_THREADS", CPUS))
CONNS_PER_THREAD = int(os.environ.get("CONNS_PER_THREAD", "25"))  # 400 conns on 16 vCPU


def emit(kind, obj):
    print(f"{kind} {json.dumps(obj, sort_keys=True)}", flush=True)


def control(path, timeout=60):
    with urllib.request.urlopen(CONTROL + path, timeout=timeout) as r:
        return r.read().decode()


def local_cpu():
    with open("/proc/stat") as f:
        fields = [int(x) for x in f.readline().split()[1:]]
    idle = fields[3] + fields[4]
    total = sum(fields[:8])
    return total - idle, total


def server_cpu():
    busy, total = control("/cpu").split()
    return int(busy), int(total)


def vcpus_used(before, after, cpus):
    busy = after[0] - before[0]
    total = after[1] - before[1]
    return round(cpus * busy / total, 2) if total else None


def redis_cli(*args):
    return subprocess.run(["redis-cli", "-h", HOST, *args], capture_output=True,
                          text=True, timeout=600).stdout.strip()


def measure(server_cpus, fn):
    c0, s0 = local_cpu(), server_cpu()
    start = time.time()
    result = fn()
    elapsed = time.time() - start
    c1, s1 = local_cpu(), server_cpu()
    result["client_vcpu"] = vcpus_used(c0, c1, CPUS)
    result["server_vcpu"] = vcpus_used(s0, s1, server_cpus)
    result["seconds"] = round(elapsed, 1)
    return result


# --- redis-benchmark ---------------------------------------------------------

def redis_benchmark(test, pipeline, requests):
    out = subprocess.run(
        ["redis-benchmark", "-h", HOST, "-t", test, "-n", str(requests),
         "-c", str(THREADS * CONNS_PER_THREAD), "-P", str(pipeline), "-d", "64",
         "-r", "1000000", "--threads", str(THREADS), "--csv", "-q"],
        capture_output=True, text=True, timeout=1800).stdout
    rows = [l.replace('"', "").split(",") for l in out.strip().splitlines()]
    header, values = rows[0], rows[1]
    row = dict(zip(header, values))
    return {"ops": float(row["rps"]), "p50_ms": float(row["p50_latency_ms"]),
            "p99_ms": float(row["p99_latency_ms"])}


# --- memtier_benchmark -------------------------------------------------------

def memtier(args, duration=None):
    with tempfile.NamedTemporaryFile(suffix=".json") as f:
        cmd = ["memtier_benchmark", "-s", HOST, "-p", "6379", "--protocol=redis",
               "-t", str(THREADS), "-c", str(CONNS_PER_THREAD),
               "--hide-histogram", "--json-out-file", f.name, *args]
        if duration:
            cmd += [f"--test-time={duration}"]
        proc = subprocess.run(cmd, capture_output=True, text=True, timeout=3600)
        if proc.returncode != 0:
            raise RuntimeError(proc.stderr[-1000:])
        data = json.load(open(f.name))
    totals = data["ALL STATS"]["Totals"]
    pct = totals.get("Percentile Latencies", {})
    return {"ops": float(totals["Ops/sec"]),
            "p50_ms": pct.get("p50.00"), "p99_ms": pct.get("p99.00"),
            "p999_ms": pct.get("p99.90"),
            "kb_per_sec": totals.get("KB/sec")}


def prefill(keys, size):
    memtier(["--ratio=1:0", "--key-pattern=P:P", f"--key-maximum={keys}",
             f"-d{size}", f"--requests={keys // (THREADS * CONNS_PER_THREAD) + 1}"])


def mt(ratio, pipeline, size, keys, pattern="R:R", extra=()):
    def run():
        redis_cli("FLUSHALL")
        prefill(keys, size)
        return memtier([f"--ratio={ratio}", f"--key-pattern={pattern}",
                        f"--key-maximum={keys}", f"-d{size}",
                        f"--pipeline={pipeline}", "--distinct-client-seed",
                        *extra], DURATION)
    return run


def rb(test, pipeline, requests):
    def run():
        redis_cli("FLUSHALL")
        if test == "get":  # GETs read keys the SET run wrote
            redis_benchmark("set", 64, min(RB_P64, 2_000_000))
        return redis_benchmark(test, pipeline, requests)
    return run


WORKLOADS = {
    # name: (tool, description, function, in the quick set for the sweep)
    "rb-set-p1": ("redis-benchmark", "SET, unbatched, 64 B", rb("set", 1, RB_P1), False),
    "rb-get-p1": ("redis-benchmark", "GET, unbatched, 64 B", rb("get", 1, RB_P1), False),
    "rb-set-p64": ("redis-benchmark", "SET, batches of 64, 64 B", rb("set", 64, RB_P64), True),
    "rb-get-p64": ("redis-benchmark", "GET, batches of 64, 64 B", rb("get", 64, RB_P64), True),
    "mt-1to10-p1": ("memtier", "1:10 SET:GET, unbatched, 64 B, uniform keys",
                    mt("1:10", 1, 64, 1_000_000), False),
    "mt-1to10-p16": ("memtier", "1:10 SET:GET, batches of 16, 64 B, uniform keys",
                     mt("1:10", 16, 64, 1_000_000), True),
    "mt-1to1-p16": ("memtier", "1:1 SET:GET, batches of 16, 64 B, uniform keys",
                    mt("1:1", 16, 64, 1_000_000), False),
    "mt-hot-p16": ("memtier", "1:10 SET:GET, batches of 16, 64 B, Gaussian hot keys",
                   mt("1:10", 16, 64, 1_000_000, "G:G",
                      ["--key-median=500000", "--key-stddev=1000"]), False),
    "mt-1kb-p8": ("memtier", "1:10 SET:GET, batches of 8, 1 KB, uniform keys",
                  mt("1:10", 8, 1024, 1_000_000), False),
    "mt-16kb-p8": ("memtier", "1:10 SET:GET, batches of 8, 16 KB, uniform keys",
                   mt("1:10", 8, 16384, 100_000), False),
}


def verify():
    pipe = "".join(f"SET verify:{i} value-{i}-{'x' * (i % 97)}\n" for i in range(2000))
    subprocess.run(["redis-cli", "-h", HOST], input=pipe, capture_output=True,
                   text=True, timeout=120)
    keys = [f"verify:{i}" for i in range(2000)]
    got = subprocess.run(["redis-cli", "-h", HOST, "--raw", "MGET", *keys],
                         capture_output=True, text=True, timeout=120).stdout.splitlines()
    want = [f"value-{i}-{'x' * (i % 97)}" for i in range(2000)]
    wrong = sum(1 for g, w in zip(got, want) if g != w) + abs(len(got) - len(want))
    return {"checked": len(want), "wrong": wrong}


def ping_ms():
    """Median and minimum round trip, from 200 PINGs on one connection."""
    with socket.create_connection((HOST, 6379), timeout=5) as s:
        times = []
        for _ in range(200):
            t = time.perf_counter()
            s.sendall(b"PING\r\n")
            s.recv(64)
            times.append((time.perf_counter() - t) * 1000)
    times.sort()
    return {"min": round(times[0], 3), "median": round(times[len(times) // 2], 3)}


def run_server(name, round_no, workloads, server_cpus):
    reply = control(f"/start/{name}", timeout=120)
    if not reply.startswith("ok"):
        emit("ERROR", {"server": name, "round": round_no, "reply": reply})
        return
    if round_no == 1:
        try:
            emit("SERVER_LOG", {"server": name, "log": control("/log")[-1500:]})
        except Exception:
            pass
    rtt = ping_ms()
    for wl in workloads:
        tool, desc, fn, _ = WORKLOADS[wl]
        try:
            res = measure(server_cpus, fn)
        except Exception as e:  # keep going; record the failure
            emit("ERROR", {"server": name, "round": round_no, "workload": wl,
                           "error": str(e)[-500:]})
            continue
        emit("RESULT", {"server": name, "round": round_no, "workload": wl,
                        "tool": tool, "desc": desc, "rtt_ms": rtt, **res})
    emit("VERIFY", {"server": name, "round": round_no, **verify()})
    redis_cli("FLUSHALL")


def main():
    for _ in range(300):
        try:
            server_info = control("/info")
            break
        except OSError:
            time.sleep(2)
    else:
        raise SystemExit("control program unreachable")
    server_cpus = int(server_info.split("cpus=")[1].split()[0])
    with open("/proc/cpuinfo") as f:
        model = next((l.split(":", 1)[1].strip() for l in f
                      if l.startswith("model name")), "unknown")
    emit("MACHINE", {"role": "client", "cpus": CPUS, "model": model,
                     "kernel": os.uname().release,
                     "client_threads": THREADS,
                     "connections": THREADS * CONNS_PER_THREAD,
                     "memtier": subprocess.run(["memtier_benchmark", "--version"],
                                               capture_output=True, text=True).stdout.split("\n")[0],
                     "redis_benchmark": subprocess.run(["redis-benchmark", "--version"],
                                                       capture_output=True, text=True).stdout.strip()})
    emit("MACHINE", {"role": "server", "info": server_info})

    full = [w for w in WORKLOADS if (w in ONLY if ONLY else w != "mt-1to1-p16")]
    quick = [w for w in full if WORKLOADS[w][3]]
    for round_no in range(1, ROUNDS + 1):
        order = MAIN if round_no % 2 else list(reversed(MAIN))
        sweep = SWEEP if round_no % 2 else list(reversed(SWEEP))
        for name in order:
            run_server(name, round_no, full, server_cpus)
        for name in sweep:
            run_server(name, round_no, quick, server_cpus)
    control("/stop")
    print("BENCH DONE", flush=True)


if __name__ == "__main__":
    main()
