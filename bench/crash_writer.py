"""Write numbered keys over N connections until the server dies.

Each connection w writes SET w:<i> <i> (every 10th key with EX 3600) one at a
time and records the highest i the server acknowledged. Prints a JSON map
{w: last_acked_i} when every connection has failed.
"""
import json
import socket
import sys
import threading

PORT = int(sys.argv[1])
WRITERS = int(sys.argv[2]) if len(sys.argv) > 2 else 4
acked = {}


def cmd(*parts):
    out = b"*%d\r\n" % len(parts)
    for p in parts:
        p = p if isinstance(p, bytes) else str(p).encode()
        out += b"$%d\r\n%s\r\n" % (len(p), p)
    return out


def writer(w):
    s = socket.create_connection(("127.0.0.1", PORT))
    f = s.makefile("rb")
    i = 0
    acked[w] = -1
    try:
        while True:
            key = "%d:%d" % (w, i)
            if i % 10 == 0:
                s.sendall(cmd("SET", key, i, "EX", 3600))
            else:
                s.sendall(cmd("SET", key, i))
            line = f.readline()
            if line != b"+OK\r\n":
                break
            acked[w] = i
            i += 1
    except OSError:
        pass


threads = [threading.Thread(target=writer, args=(w,)) for w in range(WRITERS)]
for t in threads:
    t.start()
for t in threads:
    t.join()
print(json.dumps(acked))
