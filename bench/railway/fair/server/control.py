"""Run one key-value server at a time on port 6379, driven over HTTP.

GET /start/<name>  stop whatever runs, start <name>, wait until it answers
                   PING, then reply "ok <name>" (or 500 with its log tail)
GET /stop          stop the running server
GET /cpu           cumulative CPU counters from /proc/stat: "busy total"
GET /info          machine description
Listens on [::]:7000. Every server listens on [::]:6379 with persistence off.
"""
import http.server
import os
import signal
import socket
import subprocess
import time

THREADS = os.cpu_count() or 1
BIND = ["--bind", "0.0.0.0", "::", "--port", "6379", "--protected-mode", "no",
        "--save", "", "--appendonly", "no"]


def cachyon(threads):
    return (["cachyon", "--bind", "::", "--port", "6379"],
            {"TOKIO_WORKER_THREADS": str(threads)})


SERVERS = {
    "cachyon-t8": cachyon(8),
    "cachyon-t4": cachyon(4),
    "cachyon-t2": cachyon(2),
    "cachyon-t1": cachyon(1),
    "redis-1t": (["redis-server", *BIND], {}),
    "redis-io7": (["redis-server", *BIND, "--io-threads", "7"], {}),
    "valkey-io7": (["valkey-server", *BIND, "--io-threads", "7"], {}),
    # Railway VMs have no io_uring; Dragonfly falls back to epoll.
    "dragonfly-t8": (["dragonfly", "--logtostderr", "--bind", "::", "--port", "6379",
                      "--proactor_threads", "8", "--maxmemory", "6gb",
                      "--dbfilename", ""], {}),
}

current = None
LOG = "/tmp/server.log"


def ping():
    try:
        with socket.create_connection(("::1", 6379), timeout=0.5) as s:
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
    argv, env = SERVERS[name]
    log = open(LOG, "wb")
    current = subprocess.Popen(argv, env={**os.environ, **env}, stdout=log,
                               stderr=subprocess.STDOUT, start_new_session=True)
    for _ in range(300):
        if ping():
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
    return (f"cpus={THREADS} model={model} kernel={os.uname().release} "
            f"{mem.split()[1] if mem != '?' else '?'}kB "
            f"vendor={read('/sys/class/dmi/id/sys_vendor').strip()}")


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
                    tail = f.read()[-2000:].decode(errors="replace")
                self.reply(500, f"failed {parts[1]}\n{tail}")
        elif parts[0] == "stop":
            stop()
            self.reply(200, "stopped")
        elif parts[0] == "cpu":
            self.reply(200, cpu())
        elif parts[0] == "info":
            self.reply(200, info())
        else:
            self.reply(404, "unknown")

    def log_message(self, *args):
        pass


class Server(http.server.ThreadingHTTPServer):
    address_family = socket.AF_INET6


if __name__ == "__main__":
    print("control: " + info(), flush=True)
    Server(("::", 7000), Handler).serve_forever()
