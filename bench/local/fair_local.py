"""Run the fair-benchmark workloads against one server on this machine.

Usage: python3 bench/local/fair_local.py SERVER ROUND

Starts SERVER natively on 127.0.0.1:6379, runs the workloads from
bench/gcp/client/fair.py (the full set, or the quick set for the
Cachyon sweep), checks replies, stops the server, and appends MACHINE /
RESULT / VERIFY lines to bench-out/local-fair.log (and prints them).

No containers and no core pinning (macOS cannot pin), so client and server
share the machine: by default the client uses 4 threads and every server is
limited to 4 threads. CPU use is measured per process: the server's from
`ps`, the client's from the benchmark processes' own CPU time.

Environment: CLIENT_THREADS (default 4), DURATION (memtier seconds, 20),
RB_P1 / RB_P64 (redis-benchmark requests), CACHYON (path to the binary),
LOG_NAME (log file in bench-out/), FULL=1 (every workload for the sweep too),
FIRST (server whose round 1 records the MACHINE line).
"""
import importlib.util
import os
import platform
import resource
import socket
import subprocess
import sys
import time

ROOT = os.path.dirname(os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
os.environ.setdefault("SERVER_HOST", "127.0.0.1")
os.environ.setdefault("CLIENT_THREADS", "4")
os.environ.setdefault("CONNS_PER_THREAD", "50")
LOG = os.path.join(ROOT, "bench-out", os.environ.get("LOG_NAME", "local-fair.log"))

spec = importlib.util.spec_from_file_location(
    "fair", os.path.join(ROOT, "bench/gcp/client/fair.py"))
fair = importlib.util.module_from_spec(spec)
spec.loader.exec_module(fair)

CACHYON = os.environ.get("CACHYON", os.path.join(ROOT, "target/release/cachyon"))
PLAIN = ["--port", "6379", "--bind", "127.0.0.1", "--save", "", "--appendonly", "no"]


def cachyon(threads):
    return [CACHYON, "--bind", "127.0.0.1", "--port", "6379"], {"TOKIO_WORKER_THREADS": str(threads)}


SERVERS = {
    "cachyon-t4": cachyon(4),
    "cachyon-t2": cachyon(2),
    "cachyon-t1": cachyon(1),
    "redis-1t": (["redis-server", *PLAIN], {}),
    "redis-io3": (["redis-server", *PLAIN, "--io-threads", "3"], {}),
    "valkey-io3": (["/opt/homebrew/opt/valkey/bin/valkey-server", *PLAIN, "--io-threads", "3"], {}),
    "valkey-1t": (["/opt/homebrew/opt/valkey/bin/valkey-server", *PLAIN], {}),
}
# The sweep runs only the quick workloads, unless FULL=1.
SWEEP = set() if os.environ.get("FULL") == "1" else {"cachyon-t1", "cachyon-t2"}


def cputime(pid):
    """CPU seconds used so far by process pid, from ps ([[dd-]hh:]mm:ss.cc)."""
    text = subprocess.run(["ps", "-o", "time=", "-p", str(pid)], capture_output=True,
                          text=True).stdout.strip()
    days = 0
    if "-" in text:
        d, text = text.split("-", 1)
        days = int(d)
    secs = 0.0
    for part in text.split(":"):
        secs = secs * 60 + float(part)
    return days * 86400 + secs


def children_cpu():
    r = resource.getrusage(resource.RUSAGE_CHILDREN)
    return r.ru_utime + r.ru_stime


def ping():
    try:
        with socket.create_connection(("127.0.0.1", 6379), timeout=0.5) as s:
            s.sendall(b"PING\r\n")
            return s.recv(64).startswith(b"+PONG")
    except OSError:
        return False


def main():
    name, round_no = sys.argv[1], int(sys.argv[2])
    if ping():
        raise SystemExit("something is already listening on 127.0.0.1:6379")
    os.makedirs(os.path.dirname(LOG), exist_ok=True)
    log = open(LOG, "a")
    emit_orig = fair.emit

    def emit(kind, obj):
        emit_orig(kind, obj)
        log.write(f"{kind} {fair.json.dumps(obj, sort_keys=True)}\n")
        log.flush()
    fair.emit = emit

    argv, env = SERVERS[name]
    server = subprocess.Popen(argv, env={**os.environ, **env}, stdout=subprocess.DEVNULL,
                              stderr=subprocess.DEVNULL)
    try:
        for _ in range(100):
            if ping():
                break
            time.sleep(0.1)
        else:
            raise SystemExit(f"{name} did not start")

        # vCPUs used = CPU seconds / wall seconds: fair.vcpus_used(before,
        # after, 1) computes exactly that from (cpu, wall) pairs.
        fair.server_cpu = lambda: (cputime(server.pid), time.monotonic())
        fair.local_cpu = lambda: (children_cpu(), time.monotonic())
        fair.CPUS = 1

        if round_no == 1 and name == os.environ.get("FIRST", "cachyon-t4"):
            emit("MACHINE", {"role": "local", "machine": platform.machine(),
                             "os": platform.platform(), "cpus": os.cpu_count(),
                             "client_threads": fair.THREADS,
                             "connections": fair.THREADS * fair.CONNS_PER_THREAD})
        rtt = fair.ping_ms()
        workloads = [w for w in fair.WORKLOADS
                     if (not fair.ONLY or w in fair.ONLY)
                     and (name not in SWEEP or fair.WORKLOADS[w][3])]
        for wl in workloads:
            tool, desc, fn, _ = fair.WORKLOADS[wl]
            try:
                res = fair.measure(1, fn)
            except Exception as e:
                emit("ERROR", {"server": name, "round": round_no, "workload": wl,
                               "error": str(e)[-500:]})
                continue
            emit("RESULT", {"server": name, "round": round_no, "workload": wl,
                            "tool": tool, "desc": desc, "rtt_ms": rtt, **res})
        emit("VERIFY", {"server": name, "round": round_no, **fair.verify()})
    finally:
        server.terminate()
        try:
            server.wait(10)
        except subprocess.TimeoutExpired:
            server.kill()
        log.close()


if __name__ == "__main__":
    main()
