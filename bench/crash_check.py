"""Check that every acknowledged write survived a restart.

Usage: crash_check.py PORT '<json from crash_writer>'
For each writer w and every i <= last acked: GET w:<i> must equal i, and keys
with i % 10 == 0 must have a TTL in (0, 3600].
"""
import json
import socket
import sys

PORT = int(sys.argv[1])
acked = {int(k): v for k, v in json.loads(sys.argv[2]).items()}
s = socket.create_connection(("127.0.0.1", PORT))
f = s.makefile("rb")


def cmd(*parts):
    out = b"*%d\r\n" % len(parts)
    for p in parts:
        p = p if isinstance(p, bytes) else str(p).encode()
        out += b"$%d\r\n%s\r\n" % (len(p), p)
    return out


def reply():
    line = f.readline()
    if line[:1] == b"$":
        n = int(line[1:])
        if n < 0:
            return None
        data = f.read(n + 2)[:-2]
        return data.decode()
    if line[:1] == b":":
        return int(line[1:])
    return line.decode().strip()


missing = wrong = bad_ttl = checked = 0
for w, last in acked.items():
    # Pipeline in batches for speed.
    for start in range(0, last + 1, 1000):
        idx = range(start, min(start + 1000, last + 1))
        buf = b""
        for i in idx:
            buf += cmd("GET", "%d:%d" % (w, i))
            if i % 10 == 0:
                buf += cmd("TTL", "%d:%d" % (w, i))
        s.sendall(buf)
        for i in idx:
            v = reply()
            checked += 1
            if v is None:
                missing += 1
            elif v != str(i):
                wrong += 1
            if i % 10 == 0:
                t = reply()
                if not (isinstance(t, int) and 0 < t <= 3600):
                    bad_ttl += 1

# Keys written but never acknowledged may or may not be there; just report.
s.sendall(cmd("DBSIZE"))
dbsize = reply()
print(json.dumps({"acked_keys_checked": checked, "missing": missing,
                  "wrong_value": wrong, "bad_ttl": bad_ttl, "dbsize": dbsize}))
sys.exit(1 if missing or wrong or bad_ttl else 0)
