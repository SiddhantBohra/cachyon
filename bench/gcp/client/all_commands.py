"""Comprehensive multi-family Redis benchmark driver for GCP.

Benchmarks 44 workloads spanning 12 Redis command families (Strings, Large
LLM KV-Cache blobs 16 KB-4 MB, Hashes, Lists, Sets, Sorted Sets, Streams,
HyperLogLog, Bitmaps, Geo, JSON.*, Vector Sets VSIM, Lua EVALSHA, Keyspace,
and PING) using redis-benchmark and memtier_benchmark across every server on
the same GCP VM (one at a time via control.py).

Output (JSONL on stdout):
  MACHINE {...}      client and server hardware/software details
  SERVER_LOG {...}   startup log tail on round 1 per server
  RESULT {...}       measurement: server, round, family, workload, ops, p50/p99,
                     kb_per_sec, client/server vCPUs, seconds
  SKIP {...}         workload skipped because server does not implement command
  ERROR {...}        workload error (non-fatal; driver continues)
  VERIFY {...}       2,000-key reply integrity check per server/round
  BENCH DONE         completion sentinel.
"""
import json
import math
import os
import random
import socket
import subprocess
import tempfile
import time
import urllib.request

HOST = os.environ.get("SERVER_HOST", "127.0.0.1")
CONTROL = f"http://[{HOST}]:7000" if ":" in HOST else f"http://{HOST}:7000"
ROUNDS = int(os.environ.get("ROUNDS", "2"))
DURATION = int(os.environ.get("DURATION", "6"))
CPUS = os.cpu_count() or 1
SERVERS = os.environ.get(
    "SERVERS", "cachyon-t16 cachyon-t8 redis-io8 valkey-io8 dragonfly-t16"
).split()
ONLY = set(os.environ.get("ONLY", "").split())
RB_P1 = int(os.environ.get("RB_P1", "1000000"))
RB_P64 = int(os.environ.get("RB_P64", "20000000"))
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


# --- Fast raw-socket RESP helpers (zero-overhead prefill & probes) -----------

def encode_resp(*args):
    parts = [f"*{len(args)}\r\n".encode()]
    for a in args:
        b = a if isinstance(a, bytes) else str(a).encode()
        parts.append(f"${len(b)}\r\n".encode())
        parts.append(b)
        parts.append(b"\r\n")
    return b"".join(parts)


class RespConn:
    def __init__(self, host=HOST, port=6379, timeout=30.0):
        self.sock = socket.create_connection((host, port), timeout=timeout)
        self.sock.setsockopt(socket.IPPROTO_TCP, socket.TCP_NODELAY, 1)
        self.buf = bytearray()

    def close(self):
        try:
            self.sock.close()
        except OSError:
            pass

    def _readline(self):
        while True:
            idx = self.buf.find(b"\r\n")
            if idx != -1:
                line = bytes(self.buf[:idx])
                del self.buf[:idx + 2]
                return line
            chunk = self.sock.recv(65536)
            if not chunk:
                raise EOFError("unexpected EOF from server")
            self.buf.extend(chunk)

    def _readexact(self, n):
        while len(self.buf) < n:
            chunk = self.sock.recv(max(65536, n - len(self.buf)))
            if not chunk:
                raise EOFError("unexpected EOF from server")
            self.buf.extend(chunk)
        out = bytes(self.buf[:n])
        del self.buf[:n]
        return out

    def read_reply(self):
        line = self._readline()
        kind, body = line[:1], line[1:]
        if kind == b"+":
            return ("ok", body.decode(errors="replace"))
        if kind == b"-":
            return ("err", body.decode(errors="replace"))
        if kind == b":":
            return ("int", int(body))
        if kind == b"$":
            n = int(body)
            if n < 0:
                return ("null", None)
            data = self._readexact(n + 2)[:-2]
            return ("bulk", data)
        if kind == b"*":
            n = int(body)
            if n < 0:
                return ("null", None)
            return ("arr", [self.read_reply() for _ in range(n)])
        return ("raw", line)

    def cmd(self, *args):
        self.sock.sendall(encode_resp(*args))
        return self.read_reply()

    def pipeline(self, commands, batch=1000):
        buf = []
        pending = 0
        for args in commands:
            buf.append(encode_resp(*args))
            pending += 1
            if pending >= batch:
                self.sock.sendall(b"".join(buf))
                buf.clear()
                for _ in range(pending):
                    self.read_reply()
                pending = 0
        if pending:
            self.sock.sendall(b"".join(buf))
            for _ in range(pending):
                self.read_reply()


def flushall():
    c = RespConn()
    try:
        c.cmd("FLUSHALL")
    finally:
        c.close()


def probe_cmd(*args):
    """Return None if command succeeds, or error string if unsupported/failed."""
    c = RespConn()
    try:
        kind, val = c.cmd(*args)
        c.cmd("FLUSHALL")
        if kind == "err":
            return val
        return None
    finally:
        c.close()


# --- Benchmark runners -------------------------------------------------------

def redis_benchmark(test, pipeline, requests, extra=()):
    cmd = [
        "redis-benchmark", "-h", HOST, "-t", test, "-n", str(requests),
        "-c", str(THREADS * CONNS_PER_THREAD), "-P", str(pipeline), "-d", "64",
        "-r", "1000000", "--threads", str(THREADS), "--csv", "-q", *extra,
    ]
    proc = subprocess.run(cmd, capture_output=True, text=True, timeout=1800)
    if proc.returncode != 0:
        raise RuntimeError(proc.stderr[-1000:] or proc.stdout[-1000:])
    rows = [l.replace('"', "").split(",") for l in proc.stdout.strip().splitlines() if l.strip()]
    header, values = rows[0], rows[1]
    row = dict(zip(header, values))
    return {
        "ops": float(row["rps"]),
        "p50_ms": float(row["p50_latency_ms"]),
        "p99_ms": float(row["p99_latency_ms"]),
    }


def memtier(args, duration=None, threads=None, conns=None):
    t = threads or THREADS
    c = conns or CONNS_PER_THREAD
    with tempfile.NamedTemporaryFile(suffix=".json") as f:
        cmd = [
            "memtier_benchmark", "-s", HOST, "-p", "6379", "--protocol=redis",
            "-t", str(t), "-c", str(c), "--key-prefix=memtier-",
            "--hide-histogram", "--json-out-file", f.name, *args,
        ]
        if duration:
            cmd += [f"--test-time={duration}"]
        proc = subprocess.run(cmd, capture_output=True, text=True, timeout=1800)
        if proc.returncode != 0:
            raise RuntimeError(proc.stderr[-1000:] or proc.stdout[-1000:])
        data = json.load(open(f.name))
    totals = data["ALL STATS"]["Totals"]
    pct = totals.get("Percentile Latencies", {})
    # Sum any error responses across command buckets so silent command errors
    # (e.g. quoting or WRONGTYPE bugs) are never counted as valid throughput.
    err_ops = 0.0
    for k, v in data["ALL STATS"].items():
        if isinstance(v, dict) and k != "Totals":
            err_ops += float(v.get("Errors/sec", 0.0) or 0.0)
    if err_ops > 0:
        raise RuntimeError(f"memtier observed {err_ops:.1f} Errors/sec")
    return {
        "ops": float(totals["Ops/sec"]),
        "p50_ms": pct.get("p50.00"),
        "p99_ms": pct.get("p99.00"),
        "p999_ms": pct.get("p99.90"),
        "kb_per_sec": totals.get("KB/sec"),
    }


def prefill_strings_memtier(keys, size, threads=None, conns=None):
    t = threads or THREADS
    c = conns or min(CONNS_PER_THREAD, 16)
    reqs = max(1, (keys + t * c - 1) // (t * c))
    memtier(
        ["--ratio=1:0", "--key-pattern=P:P", "--key-minimum=1",
         f"--key-maximum={keys}", f"-d{size}", f"--requests={reqs}"],
        threads=t, conns=c,
    )


def prefill_strings_socket(keys, size):
    payload = (b"X" * size)
    c = RespConn(timeout=120.0)
    try:
        batch = max(1, min(200, (4 * 1024 * 1024) // max(1, size)))
        c.pipeline((("SET", f"memtier-{i}", payload) for i in range(1, keys + 1)), batch=batch)
    finally:
        c.close()


# --- Workload definitions ----------------------------------------------------

def w_rb(test, pipeline, requests, prefill_set=False):
    def run():
        flushall()
        if prefill_set:
            redis_benchmark("set", 64, min(RB_P64, 1_000_000))
        return redis_benchmark(test, pipeline, requests)
    return (None, run)


def w_mt_kv(ratio, pipeline, size, keys, threads=None, conns=None, do_prefill=True, socket_prefill=False):
    def run():
        flushall()
        if do_prefill:
            if socket_prefill:
                prefill_strings_socket(keys, size)
            else:
                prefill_strings_memtier(keys, size, threads=threads, conns=conns)
        return memtier(
            [f"--ratio={ratio}", "--key-pattern=R:R", "--key-minimum=1",
             f"--key-maximum={keys}", f"-d{size}", f"--pipeline={pipeline}",
             "--distinct-client-seed"],
            duration=DURATION, threads=threads, conns=conns,
        )
    return (None, run)


def w_mset_10():
    cmd_str = "MSET " + " ".join(f"__key__:{i} __data__" for i in range(10))
    def run():
        flushall()
        return memtier(
            [f"--command={cmd_str}", "--command-key-pattern=R",
             "--key-minimum=1", "--key-maximum=50000", "-d64",
             "--pipeline=8", "--distinct-client-seed"],
            duration=DURATION,
        )
    return (None, run)


def w_mget_10():
    def run():
        flushall()
        prefill_strings_memtier(100_000, 64)
        return memtier(
            ["--ratio=0:1", "--multi-key-get=10", "--key-pattern=R:R",
             "--key-minimum=1", "--key-maximum=100000", "-d64",
             "--pipeline=8", "--distinct-client-seed"],
            duration=DURATION,
        )
    return (None, run)


def w_cmd(command_str, keys=100_000, size=64, pipeline=16, extra=(), prefill_fn=None, probe=None, threads=None, conns=None):
    def run():
        flushall()
        if prefill_fn:
            prefill_fn()
        return memtier(
            [f"--command={command_str}", "--command-key-pattern=R",
             "--key-minimum=1", f"--key-maximum={keys}", f"-d{size}",
             f"--pipeline={pipeline}", "--distinct-client-seed", *extra],
            duration=DURATION, threads=threads, conns=conns,
        )
    return (probe, run)


def prefill_hashes(n_keys=2000, n_fields=20):
    val = "v" * 32
    c = RespConn()
    try:
        cmds = []
        for i in range(1, n_keys + 1):
            args = ["HSET", f"memtier-{i}"]
            for f in range(n_fields):
                args.extend([f"f{f}", val])
            cmds.append(args)
        c.pipeline(cmds, batch=200)
    finally:
        c.close()


def prefill_lists(n_keys=2000, n_items=100):
    val = "item-" + "x" * 27
    c = RespConn()
    try:
        cmds = [["RPUSH", f"memtier-{i}", *[val for _ in range(n_items)]] for i in range(1, n_keys + 1)]
        c.pipeline(cmds, batch=100)
    finally:
        c.close()


def w_list_queue():
    def run():
        flushall()
        prefill_lists(2000, 100)
        return memtier(
            ["--command=LPUSH __key__ __data__", "--command-ratio=1",
             "--command=RPOP __key__", "--command-ratio=1",
             "--command-key-pattern=R", "--key-minimum=1", "--key-maximum=2000",
             "-d64", "--pipeline=16", "--distinct-client-seed"],
            duration=DURATION,
        )
    return (None, run)


def prefill_sets(n_keys=2000, n_members=50):
    members = [f"m{j}" for j in range(n_members)]
    c = RespConn()
    try:
        cmds = [["SADD", f"memtier-{i}", *members] for i in range(1, n_keys + 1)]
        c.pipeline(cmds, batch=100)
    finally:
        c.close()


def prefill_zsets(n_keys=1000, n_members=100):
    c = RespConn()
    try:
        cmds = []
        for i in range(1, n_keys + 1):
            args = ["ZADD", f"memtier-{i}"]
            for j in range(n_members):
                args.extend([str(j * 10), f"m{j:04d}"])
            cmds.append(args)
        c.pipeline(cmds, batch=50)
    finally:
        c.close()


def prefill_streams(n_keys=1000, n_entries=100):
    c = RespConn()
    try:
        def gen():
            for i in range(1, n_keys + 1):
                k = f"memtier-{i}"
                for j in range(n_entries):
                    yield ("XADD", k, "*", "f1", f"val{j}", "f2", "payload")
        c.pipeline(gen(), batch=500)
    finally:
        c.close()


def prefill_geo(n_keys=1000, n_pts=50):
    c = RespConn()
    try:
        cmds = []
        for i in range(1, n_keys + 1):
            args = ["GEOADD", f"memtier-{i}"]
            for j in range(n_pts):
                lon = 13.0 + (j % 10) * 0.08
                lat = 37.8 + (j // 10) * 0.08
                args.extend([f"{lon:.6f}", f"{lat:.6f}", f"p{j}"])
            cmds.append(args)
        c.pipeline(cmds, batch=50)
    finally:
        c.close()


JSON_DOC = '{"id":1,"name":"alice","score":42,"tags":["a","b"]}'
# memtier_benchmark --command uses shell-like quoting: outer quotes + escaped \"
JSON_DOC_MT = '"{\\"id\\":1,\\"name\\":\\"alice\\",\\"score\\":42,\\"tags\\":[\\"a\\",\\"b\\"]}"'


def w_json_set():
    def run():
        flushall()
        chosen = JSON_DOC_MT
        try:
            memtier(
                [f"--command=JSON.SET __key__ $ {JSON_DOC_MT}", "--command-key-pattern=R",
                 "--key-minimum=1", "--key-maximum=10", "-d16", "--requests=1"],
                threads=1, conns=1,
            )
        except Exception:
            chosen = JSON_DOC
        flushall()
        return memtier(
            [f"--command=JSON.SET __key__ $ {chosen}", "--command-key-pattern=R",
             "--key-minimum=1", "--key-maximum=50000", "-d16",
             "--pipeline=16", "--distinct-client-seed"],
            duration=DURATION,
        )
    return (("JSON.SET", "_j", "$", JSON_DOC), run)


def prefill_json(n_keys=50000):
    c = RespConn()
    try:
        c.pipeline((("JSON.SET", f"memtier-{i}", "$", JSON_DOC) for i in range(1, n_keys + 1)), batch=500)
    finally:
        c.close()


VEC_DIM = 32
VEC_QUERY = " ".join(f"{math.sin(d + 1):.4f}" for d in range(VEC_DIM))


def prefill_vectors(n_keys=64, n_vecs=400):
    rng = random.Random(42)
    c = RespConn(timeout=120.0)
    try:
        def gen():
            for i in range(1, n_keys + 1):
                k = f"memtier-{i}"
                for j in range(n_vecs):
                    vals = [f"{rng.uniform(-1.0, 1.0):.4f}" for _ in range(VEC_DIM)]
                    yield ("VADD", k, "VALUES", str(VEC_DIM), *vals, f"e{j}")
        c.pipeline(gen(), batch=200)
    finally:
        c.close()


def w_lua_evalsha():
    script = "local v = redis.call('INCR', KEYS[1]); return v"
    def run():
        flushall()
        c = RespConn()
        try:
            kind, sha = c.cmd("SCRIPT", "LOAD", script)
            if kind != "bulk":
                raise RuntimeError(f"SCRIPT LOAD failed: {kind} {sha}")
            sha_s = sha.decode()
        finally:
            c.close()
        return memtier(
            [f"--command=EVALSHA {sha_s} 1 __key__", "--command-key-pattern=R",
             "--key-minimum=1", "--key-maximum=100000", "-d16",
             "--pipeline=16", "--distinct-client-seed"],
            duration=DURATION,
        )
    return (("EVAL", "return 1", "0"), run)


# Ordered list: (workload_id, family, tool, description, (probe_cmd, run_fn))
WORKLOADS = [
    # --- Strings & Counters ---
    ("str-set-p1", "Strings", "redis-benchmark", "SET, unbatched (64 B)", w_rb("set", 1, RB_P1)),
    ("str-get-p1", "Strings", "redis-benchmark", "GET, unbatched (64 B)", w_rb("get", 1, RB_P1, prefill_set=True)),
    ("str-set-p64", "Strings", "redis-benchmark", "SET, p=64 (64 B)", w_rb("set", 64, RB_P64)),
    ("str-get-p64", "Strings", "redis-benchmark", "GET, p=64 (64 B)", w_rb("get", 64, RB_P64, prefill_set=True)),
    ("str-1to10-p16", "Strings", "memtier", "1:10 SET:GET, p=16 (64 B)", w_mt_kv("1:10", 16, 64, 500_000)),
    ("str-mset-10", "Strings", "memtier", "MSET 10 keys, p=8 (64 B)", w_mset_10()),
    ("str-mget-10", "Strings", "memtier", "MGET 10 keys, p=8 (64 B)", w_mget_10()),
    ("str-incr", "Strings", "memtier", "INCR, p=16", w_cmd("INCR __key__", keys=100_000, size=16, pipeline=16)),
    ("str-append", "Strings", "memtier", "APPEND 32 B, p=16", w_cmd("APPEND __key__ __data__", keys=500_000, size=32, pipeline=16)),
    ("str-getex", "Strings", "memtier", "GETEX EX 3600, p=16 (64 B)", w_cmd("GETEX __key__ EX 3600", keys=100_000, size=64, pipeline=16, prefill_fn=lambda: prefill_strings_memtier(100_000, 64), probe=("GETEX", "_p", "EX", "60"))),

    # --- LLM KV-Cache / Large Blobs ---
    ("kv-16kb-1to10", "KV-Cache", "memtier", "1:10 SET:GET, 16 KB, p=8", w_mt_kv("1:10", 8, 16_384, 50_000)),
    ("kv-256kb-get", "KV-Cache", "memtier", "GET 256 KB KV block, p=4 (32 conns)", w_mt_kv("0:1", 4, 262_144, 4_000, threads=THREADS, conns=max(2, 32 // THREADS), socket_prefill=True)),
    ("kv-256kb-set", "KV-Cache", "memtier", "SET 256 KB KV block, p=4 (32 conns)", w_mt_kv("1:0", 4, 262_144, 4_000, threads=THREADS, conns=max(2, 32 // THREADS), do_prefill=False)),
    ("kv-1mb-get", "KV-Cache", "memtier", "GET 1 MB KV block, p=2 (32 conns)", w_mt_kv("0:1", 2, 1_048_576, 1_000, threads=THREADS, conns=max(2, 32 // THREADS), socket_prefill=True)),
    ("kv-1mb-set", "KV-Cache", "memtier", "SET 1 MB KV block, p=2 (32 conns)", w_mt_kv("1:0", 2, 1_048_576, 1_000, threads=THREADS, conns=max(2, 32 // THREADS), do_prefill=False)),
    ("kv-4mb-get", "KV-Cache", "memtier", "GET 4 MB KV block, p=1 (16 conns)", w_mt_kv("0:1", 1, 4_194_304, 256, threads=THREADS, conns=max(1, 16 // THREADS), socket_prefill=True)),
    ("kv-4mb-set", "KV-Cache", "memtier", "SET 4 MB KV block, p=1 (16 conns)", w_mt_kv("1:0", 1, 4_194_304, 256, threads=THREADS, conns=max(1, 16 // THREADS), do_prefill=False)),

    # --- Hashes ---
    ("hash-hset", "Hashes", "memtier", "HSET, p=16 (64 B)", w_cmd("HSET __key__ f1 __data__", keys=100_000, size=64, pipeline=16)),
    ("hash-hget", "Hashes", "memtier", "HGET (20-field hash), p=16", w_cmd("HGET __key__ f5", keys=2_000, size=16, pipeline=16, prefill_fn=prefill_hashes)),
    ("hash-hgetall", "Hashes", "memtier", "HGETALL (20 fields), p=8", w_cmd("HGETALL __key__", keys=2_000, size=16, pipeline=8, prefill_fn=prefill_hashes)),
    ("hash-hincrby", "Hashes", "memtier", "HINCRBY, p=16", w_cmd("HINCRBY __key__ c 1", keys=100_000, size=16, pipeline=16)),

    # --- Lists ---
    ("list-lpush", "Lists", "memtier", "LPUSH, p=16 (64 B)", w_cmd("LPUSH __key__ __data__", keys=100_000, size=64, pipeline=16)),
    ("list-lpush-rpop", "Lists", "memtier", "1:1 LPUSH:RPOP queue, p=16", w_list_queue()),
    ("list-lrange-50", "Lists", "memtier", "LRANGE 0 49 (100-item list), p=8", w_cmd("LRANGE __key__ 0 49", keys=2_000, size=16, pipeline=8, prefill_fn=prefill_lists)),

    # --- Sets ---
    ("set-sadd", "Sets", "redis-benchmark", "SADD, p=64", w_rb("sadd", 64, RB_P64)),
    ("set-sismember", "Sets", "memtier", "SISMEMBER (50-member set), p=16", w_cmd("SISMEMBER __key__ m25", keys=2_000, size=16, pipeline=16, prefill_fn=prefill_sets)),
    ("set-smembers", "Sets", "memtier", "SMEMBERS (50 members), p=8", w_cmd("SMEMBERS __key__", keys=2_000, size=16, pipeline=8, prefill_fn=prefill_sets)),

    # --- Sorted Sets ---
    ("zset-zadd", "Sorted Sets", "memtier", "ZADD (random 16 B member), p=16", w_cmd("ZADD __key__ 100 __data__", keys=10_000, size=16, pipeline=16, extra=("--random-data",))),
    ("zset-zscore", "Sorted Sets", "memtier", "ZSCORE (100-member zset), p=16", w_cmd("ZSCORE __key__ m0050", keys=1_000, size=16, pipeline=16, prefill_fn=prefill_zsets)),
    ("zset-zrange-50", "Sorted Sets", "memtier", "ZRANGE 0 49 (100-member zset), p=8", w_cmd("ZRANGE __key__ 0 49", keys=1_000, size=16, pipeline=8, prefill_fn=prefill_zsets)),
    ("zset-zincrby", "Sorted Sets", "memtier", "ZINCRBY, p=16", w_cmd("ZINCRBY __key__ 1 m0050", keys=1_000, size=16, pipeline=16, prefill_fn=prefill_zsets)),

    # --- Streams ---
    ("stream-xadd", "Streams", "memtier", "XADD MAXLEN ~ 1000, p=16", w_cmd("XADD __key__ MAXLEN ~ 1000 * f1 v1 f2 v2", keys=1_000, size=16, pipeline=16)),
    ("stream-xrange-50", "Streams", "memtier", "XRANGE COUNT 50, p=8", w_cmd("XRANGE __key__ - + COUNT 50", keys=1_000, size=16, pipeline=8, prefill_fn=prefill_streams)),

    # --- Probabilistic, Bitmaps & Geo ---
    ("hll-pfadd", "HLL/Bitmap/Geo", "memtier", "PFADD (HyperLogLog), p=16", w_cmd("PFADD __key__ __data__", keys=2_000, size=16, pipeline=16, extra=("--random-data",))),
    ("bmp-bitcount", "HLL/Bitmap/Geo", "memtier", "BITCOUNT (1 KB bitmap), p=16", w_cmd("BITCOUNT __key__", keys=2_000, size=16, pipeline=16, prefill_fn=lambda: prefill_strings_socket(2_000, 1024))),
    ("geo-geosearch", "HLL/Bitmap/Geo", "memtier", "GEOSEARCH 100 km COUNT 10, p=8", w_cmd("GEOSEARCH __key__ FROMLONLAT 13.361389 38.115556 BYRADIUS 100 km ASC COUNT 10", keys=1_000, size=16, pipeline=8, prefill_fn=prefill_geo, probe=("GEOSEARCH", "_g", "FROMLONLAT", "13.36", "38.11", "BYRADIUS", "10", "km"))),

    # --- JSON (JSON.*) ---
    ("json-set", "JSON", "memtier", "JSON.SET document, p=16", w_json_set()),
    ("json-get", "JSON", "memtier", "JSON.GET $.score, p=16", w_cmd("JSON.GET __key__ $.score", keys=50_000, size=16, pipeline=16, prefill_fn=prefill_json, probe=("JSON.SET", "_j", "$", JSON_DOC))),
    ("json-numincrby", "JSON", "memtier", "JSON.NUMINCRBY $.score 1, p=16", w_cmd("JSON.NUMINCRBY __key__ $.score 1", keys=50_000, size=16, pipeline=16, prefill_fn=prefill_json, probe=("JSON.SET", "_j", "$", JSON_DOC))),

    # --- Vector Sets (HNSW k-NN) ---
    ("vec-vsim", "Vector Sets", "memtier", "VSIM 32-dim k-NN COUNT 10, p=4", w_cmd(f"VSIM __key__ VALUES {VEC_DIM} {VEC_QUERY} COUNT 10", keys=64, size=16, pipeline=4, threads=THREADS, conns=max(4, 64 // THREADS), prefill_fn=prefill_vectors, probe=("VADD", "_v", "VALUES", "4", "1", "0", "0", "0", "e0"))),

    # --- Scripting & Keyspace ---
    ("lua-evalsha", "Scripting/Keyspace", "memtier", "EVALSHA atomic INCR, p=16", w_lua_evalsha()),
    ("key-exists", "Scripting/Keyspace", "memtier", "EXISTS (LMCache lookup), p=16", w_cmd("EXISTS __key__", keys=100_000, size=16, pipeline=16, prefill_fn=lambda: prefill_strings_memtier(100_000, 64))),
    ("key-expire", "Scripting/Keyspace", "memtier", "EXPIRE 3600, p=16", w_cmd("EXPIRE __key__ 3600", keys=100_000, size=16, pipeline=16, prefill_fn=lambda: prefill_strings_memtier(100_000, 64))),
    ("sys-ping-p64", "Scripting/Keyspace", "redis-benchmark", "PING, p=64", w_rb("ping_inline", 64, RB_P64)),
]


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


def verify():
    flushall()
    c = RespConn()
    try:
        c.pipeline((("SET", f"verify:{i}", f"value-{i}-{'x' * (i % 97)}") for i in range(2000)), batch=500)
        keys = [f"verify:{i}" for i in range(2000)]
        kind, items = c.cmd("MGET", *keys)
        if kind != "arr":
            return {"checked": 2000, "wrong": 2000}
        wrong = 0
        for i, item in enumerate(items):
            want = f"value-{i}-{'x' * (i % 97)}".encode()
            if item != ("bulk", want):
                wrong += 1
        return {"checked": 2000, "wrong": wrong}
    finally:
        c.close()


def ping_ms():
    with socket.create_connection((HOST, 6379), timeout=5) as s:
        s.setsockopt(socket.IPPROTO_TCP, socket.TCP_NODELAY, 1)
        times = []
        for _ in range(200):
            t = time.perf_counter()
            s.sendall(b"PING\r\n")
            s.recv(64)
            times.append((time.perf_counter() - t) * 1000)
    times.sort()
    return {"min": round(times[0], 3), "median": round(times[len(times) // 2], 3)}


def run_server(name, round_no, selected, server_cpus):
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
    for wl_id, family, tool, desc, (probe, fn) in selected:
        if probe is not None:
            try:
                err = probe_cmd(*probe)
            except Exception as e:
                err = str(e)
            if err is not None:
                emit("SKIP", {"server": name, "round": round_no, "family": family,
                              "workload": wl_id, "desc": desc, "reason": err[:200]})
                continue
        try:
            res = measure(server_cpus, fn)
        except Exception as e:
            emit("ERROR", {"server": name, "round": round_no, "family": family,
                           "workload": wl_id, "error": str(e)[-500:]})
            continue
        emit("RESULT", {"server": name, "round": round_no, "family": family,
                        "workload": wl_id, "tool": tool, "desc": desc,
                        "rtt_ms": rtt, **res})
    emit("VERIFY", {"server": name, "round": round_no, **verify()})
    flushall()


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
    emit("MACHINE", {
        "role": "client", "cpus": CPUS, "model": model,
        "kernel": os.uname().release,
        "client_threads": THREADS,
        "connections": THREADS * CONNS_PER_THREAD,
        "memtier": subprocess.run(["memtier_benchmark", "--version"],
                                  capture_output=True, text=True).stdout.split("\n")[0],
        "redis_benchmark": subprocess.run(["redis-benchmark", "--version"],
                                          capture_output=True, text=True).stdout.strip(),
    })
    emit("MACHINE", {"role": "server", "info": server_info})

    selected = [w for w in WORKLOADS if (not ONLY or w[0] in ONLY)]
    for round_no in range(1, ROUNDS + 1):
        order = SERVERS if round_no % 2 else list(reversed(SERVERS))
        for name in order:
            run_server(name, round_no, selected, server_cpus)
    control("/stop")
    print("BENCH DONE", flush=True)


if __name__ == "__main__":
    main()
