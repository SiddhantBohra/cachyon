"""Run one key-value server at a time on port 6379, driven over HTTP.

GET /start/<name>  stop whatever runs, start <name>, wait until it answers
                   PING, then reply "ok <name>" (or 500 with its log tail)
GET /stop          stop the running server
GET /cpu           cumulative CPU counters from /proc/stat: "busy total"
GET /info          machine description + server versions
GET /log           last 4 KB of the running server's stdout/stderr log
Listens on 0.0.0.0:7000 (or dual-stack). Every server listens on 0.0.0.0:6379
with persistence off.
"""
import http.server
import os
import shutil
import signal
import socket
import subprocess
import time

THREADS = os.cpu_count() or 1
DATA_DIR = os.environ.get("DATA_DIR", "/tmp/bench-data")
BIND = ["--bind", "0.0.0.0", "--port", "6379", "--protected-mode", "no",
        "--save", "", "--appendonly", "no"]
BIND_AOF = ["--bind", "0.0.0.0", "--port", "6379", "--protected-mode", "no",
            "--save", "", "--appendonly", "yes", "--appendfsync", "everysec"]
REDIS_JSON_MOD = (
    ["--loadmodule", "/usr/local/lib/redis/modules/rejson.so"]
    if os.path.exists("/usr/local/lib/redis/modules/rejson.so")
    else []
)


def cachyon(threads, pin_single_core=False):
    cmd = ["cachyon", "--bind", "0.0.0.0", "--port", "6379"]
    if pin_single_core:
        # Cachyon's runtime enforces >=2 Tokio worker threads for SCRIPT KILL;
        # pinning cachyon-t1 to CPU 0 gives a true 1-vCPU comparison vs redis-1t.
        cmd = ["taskset", "-c", "0", *cmd]
    return (cmd, {"TOKIO_WORKER_THREADS": str(threads)})


def total_mem_gb():
    try:
        with open("/proc/meminfo") as f:
            for line in f:
                if line.startswith("MemTotal:"):
                    return int(line.split()[1]) // (1024 * 1024)
    except OSError:
        pass
    return 16


DF_MAXMEM = f"{max(6, int(total_mem_gb() * 0.75))}gb"

SERVERS = {
    "cachyon-t16": cachyon(16),
    "cachyon-t16-lru": cachyon(16),
    "cachyon-t8": cachyon(8),
    "cachyon-t4": cachyon(4),
    "cachyon-t2": cachyon(2),
    "cachyon-t1": cachyon(1, pin_single_core=True),
    "redis-1t": (["redis-server", *BIND, *REDIS_JSON_MOD], {}),
    "redis-io4": (["redis-server", *BIND, *REDIS_JSON_MOD, "--io-threads", "4"], {}),
    "redis-io8": (["redis-server", *BIND, *REDIS_JSON_MOD, "--io-threads", "8"], {}),
    "valkey-io4": (["valkey-server", *BIND, "--io-threads", "4"], {}),
    "valkey-io8": (["valkey-server", *BIND, "--io-threads", "8"], {}),
    # Standard GCE Linux kernels support io_uring; run Dragonfly on its fast path.
    "dragonfly-t16": (["dragonfly", "--logtostderr", "--bind", "0.0.0.0",
                       "--port", "6379", "--proactor_threads", "16",
                       "--maxmemory", DF_MAXMEM, "--dbfilename", ""], {}),
    "dragonfly-t8": (["dragonfly", "--logtostderr", "--bind", "0.0.0.0",
                      "--port", "6379", "--proactor_threads", "8",
                      "--maxmemory", DF_MAXMEM, "--dbfilename", ""], {}),
    "dragonfly-t4": (["dragonfly", "--logtostderr", "--bind", "0.0.0.0",
                      "--port", "6379", "--proactor_threads", "4",
                      "--maxmemory", DF_MAXMEM, "--dbfilename", ""], {}),
    "dragonfly-t2": (["dragonfly", "--logtostderr", "--bind", "0.0.0.0",
                      "--port", "6379", "--proactor_threads", "2",
                      "--maxmemory", DF_MAXMEM, "--dbfilename", ""], {}),
    # Persistence everysec (WAL + growth-based snapshots vs Redis/Valkey AOF).
    "cachyon-persist": (["cachyon", "--bind", "0.0.0.0", "--port", "6379",
                         "--dir", os.path.join(DATA_DIR, "cachyon"),
                         "--appendfsync", "everysec"],
                        {"TOKIO_WORKER_THREADS": "16"}),
    "redis-aof": (["redis-server", *BIND_AOF, "--io-threads", "8",
                   "--dir", os.path.join(DATA_DIR, "redis")], {}),
    "valkey-aof": (["valkey-server", *BIND_AOF, "--io-threads", "8",
                    "--dir", os.path.join(DATA_DIR, "valkey")], {}),
}

PERSIST_DIRS = {
    "cachyon-persist": os.path.join(DATA_DIR, "cachyon"),
    "redis-aof": os.path.join(DATA_DIR, "redis"),
    "valkey-aof": os.path.join(DATA_DIR, "valkey"),
}

POST_START_CMDS = {
    "cachyon-t16-lru": [
        ["CONFIG", "SET", "maxmemory", DF_MAXMEM],
        ["CONFIG", "SET", "maxmemory-policy", "allkeys-lru"],
    ],
}

current = None
LOG = "/tmp/server.log"


def ping():
    try:
        with socket.create_connection(("127.0.0.1", 6379), timeout=0.5) as s:
            s.sendall(b"PING\r\n")
            return s.recv(64).startswith(b"+PONG")
    except OSError:
        return False


def stop():
    global current
    if current is not None:
        try:
            os.killpg(current.pid, signal.SIGKILL)
        except ProcessLookupError:
            pass
        current.wait()
        current = None
    for _ in range(100):  # wait until the port is free
        if not ping():
            return
        time.sleep(0.1)


def start(name):
    global current
    stop()
    if name in PERSIST_DIRS:
        pdir = PERSIST_DIRS[name]
        shutil.rmtree(pdir, ignore_errors=True)
        os.makedirs(pdir, exist_ok=True)
    argv, env = SERVERS[name]
    log = open(LOG, "wb")
    current = subprocess.Popen(argv, env={**os.environ, **env}, stdout=log,
                               stderr=subprocess.STDOUT, start_new_session=True)
    for _ in range(300):
        if ping():
            for cmd in POST_START_CMDS.get(name, ()):
                res = subprocess.run(["redis-cli", "-h", "127.0.0.1", *cmd],
                                     capture_output=True, text=True, timeout=10)
                if res.returncode != 0 or "OK" not in res.stdout:
                    return False
            return True
        if current.poll() is not None:
            return False
        time.sleep(0.1)
    return False


def cpu():
    with open("/proc/stat") as f:
        fields = [int(x) for x in f.readline().split()[1:]]
    idle = fields[3] + fields[4]
    total = sum(fields[:8])
    return f"{total - idle} {total}"


def version_line(cmd):
    try:
        out = subprocess.run(cmd, capture_output=True, text=True, timeout=5)
        text = (out.stdout or out.stderr).strip()
        return text.splitlines()[0] if text else "?"
    except Exception:
        return "?"


def info():
    def read(path):
        try:
            with open(path) as f:
                return f.read()
        except OSError:
            return ""
    cpuinfo = read("/proc/cpuinfo")
    model = next((l.split(":", 1)[1].strip() for l in cpuinfo.splitlines()
                  if l.startswith("model name")), "?")
    mem = next((l for l in read("/proc/meminfo").splitlines()
                if l.startswith("MemTotal")), "?")
    redis_v = version_line(["redis-server", "--version"])
    valkey_v = version_line(["valkey-server", "--version"])
    df_v = version_line(["dragonfly", "--version"])
    return (f"cpus={THREADS} model={model} kernel={os.uname().release} "
            f"{mem.split()[1] if mem != '?' else '?'}kB "
            f"vendor={read('/sys/class/dmi/id/sys_vendor').strip()} "
            f"df_maxmem={DF_MAXMEM} | redis={redis_v} | valkey={valkey_v} | dragonfly={df_v}")


class Handler(http.server.BaseHTTPRequestHandler):
    def reply(self, code, text):
        body = text.encode()
        self.send_response(code)
        self.send_header("Content-Length", str(len(body)))
        self.end_headers()
        self.wfile.write(body)

    def do_GET(self):
        parts = self.path.strip("/").split("/")
        if parts[0] == "start" and len(parts) == 2 and parts[1] in SERVERS:
            if start(parts[1]):
                self.reply(200, f"ok {parts[1]}")
            else:
                with open(LOG, "rb") as f:
                    tail = f.read()[-4000:].decode(errors="replace")
                self.reply(500, f"failed {parts[1]}\n{tail}")
        elif parts[0] == "stop":
            stop()
            self.reply(200, "stopped")
        elif parts[0] == "cpu":
            self.reply(200, cpu())
        elif parts[0] == "info":
            self.reply(200, info())
        elif parts[0] == "log":
            try:
                with open(LOG, "rb") as f:
                    tail = f.read()[-4000:].decode(errors="replace")
            except OSError:
                tail = ""
            self.reply(200, tail)
        else:
            self.reply(404, "unknown")

    def log_message(self, *args):
        pass


class Server(http.server.ThreadingHTTPServer):
    allow_reuse_address = True


if __name__ == "__main__":
    print("control: " + info(), flush=True)
    Server(("0.0.0.0", 7000), Handler).serve_forever()
