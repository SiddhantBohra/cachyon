#!/usr/bin/env python3
"""Minimal zero-dependency Redis/Cachyon 6-node cluster bootstrapper (3 primaries + 3 replicas)."""

import os
import socket
import sys
import time


class RespClient:
    def __init__(self, host: str, port: int, timeout: float = 5.0):
        self.host = host
        self.port = port
        self.sock = socket.create_connection((host, port), timeout=timeout)
        self.sock.settimeout(timeout)
        self.buf = bytearray()

    def close(self) -> None:
        try:
            self.sock.close()
        except OSError:
            pass

    def _read_line(self) -> bytes:
        while True:
            idx = self.buf.find(b"\r\n")
            if idx != -1:
                line = bytes(self.buf[:idx])
                del self.buf[: idx + 2]
                return line
            chunk = self.sock.recv(65536)
            if not chunk:
                raise ConnectionError(f"EOF from {self.host}:{self.port}")
            self.buf.extend(chunk)

    def _read_exact(self, n: int) -> bytes:
        while len(self.buf) < n:
            chunk = self.sock.recv(65536)
            if not chunk:
                raise ConnectionError(f"EOF from {self.host}:{self.port}")
            self.buf.extend(chunk)
        out = bytes(self.buf[:n])
        del self.buf[:n]
        return out

    def _read_resp(self):
        line = self._read_line()
        prefix = line[:1]
        rest = line[1:]
        if prefix == b"+":
            return rest.decode("utf-8", "replace")
        if prefix == b"-":
            raise RuntimeError(f"RESP error from {self.host}:{self.port}: {rest.decode('utf-8', 'replace')}")
        if prefix == b":":
            return int(rest)
        if prefix == b"$":
            n = int(rest)
            if n == -1:
                return None
            data = self._read_exact(n)
            crlf = self._read_exact(2)
            assert crlf == b"\r\n"
            return data.decode("utf-8", "replace")
        if prefix == b"*":
            n = int(rest)
            if n == -1:
                return None
            return [self._read_resp() for _ in range(n)]
        raise RuntimeError(f"Unexpected RESP prefix {prefix!r}: {line!r}")

    def cmd(self, *args):
        parts = [f"*{len(args)}\r\n".encode("ascii")]
        for a in args:
            b = str(a).encode("utf-8")
            parts.append(f"${len(b)}\r\n".encode("ascii"))
            parts.append(b)
            parts.append(b"\r\n")
        self.sock.sendall(b"".join(parts))
        return self._read_resp()


def wait_until(desc: str, predicate, timeout: float = 20.0, interval: float = 0.1):
    deadline = time.monotonic() + timeout
    last_err = None
    while time.monotonic() < deadline:
        try:
            if predicate():
                return
        except Exception as e:
            last_err = e
        time.sleep(interval)
    raise RuntimeError(f"Timed out waiting for {desc} (last_err={last_err})")


def parse_info(text: str) -> dict:
    out = {}
    for line in text.splitlines():
        line = line.strip()
        if not line or line.startswith("#") or ":" not in line:
            continue
        k, v = line.split(":", 1)
        out[k] = v
    return out


def main():
    specs = sys.argv[1:]
    if len(specs) != 6:
        raise SystemExit(f"Expected 6 cluster port:bus_port specs (3 primaries + 3 replicas), got {len(specs)}")

    ports = []
    bus_ports = []
    for s in specs:
        if ":" in s:
            cp, bp = s.split(":", 1)
            ports.append(int(cp))
            bus_ports.append(int(bp))
        else:
            cp = int(s)
            ports.append(cp)
            bus_ports.append(cp + 10000)

    host = "127.0.0.1"
    clients = [RespClient(host, p) for p in ports]
    try:
        node_ids = [c.cmd("CLUSTER", "MYID") for c in clients]
        print(f"Cluster node IDs: {dict(zip(ports, node_ids))}")

        # Set deterministic config epochs 1..6 before MEET
        for idx, c in enumerate(clients, start=1):
            assert c.cmd("CLUSTER", "SET-CONFIG-EPOCH", idx) == "OK"

        # Assign all 16,384 slots across the 3 primaries
        slot_ranges = [(0, 5460), (5461, 10922), (10923, 16383)]
        for i, (start, end) in enumerate(slot_ranges):
            assert clients[i].cmd("CLUSTER", "ADDSLOTSRANGE", start, end) == "OK"

        # Mesh MEET from node 0 to all others (explicit bus port for ephemeral ports > 55535)
        for p, bp in zip(ports[1:], bus_ports[1:]):
            assert clients[0].cmd("CLUSTER", "MEET", host, p, bp) == "OK"

        def all_nodes_discovered():
            for c in clients:
                info = parse_info(c.cmd("CLUSTER", "INFO"))
                if int(info.get("cluster_known_nodes", "0")) != 6:
                    return False
                if info.get("cluster_state") != "ok":
                    return False
            return True

        wait_until("all 6 nodes to join gossip and reach cluster_state:ok", all_nodes_discovered)

        # Configure replicas: node 3 -> 0, node 4 -> 1, node 5 -> 2
        for i in range(3):
            assert clients[3 + i].cmd("CLUSTER", "REPLICATE", node_ids[i]) == "OK"

        def replicas_linked():
            for i in range(3):
                rep_info = parse_info(clients[3 + i].cmd("INFO", "replication"))
                if rep_info.get("role") != "slave":
                    return False
                if rep_info.get("master_link_status") != "up":
                    return False
            # Also verify CLUSTER SLOTS advertises 3 ranges, each with 1 primary + 1 replica
            slots = clients[0].cmd("CLUSTER", "SLOTS")
            if len(slots) != 3:
                return False
            for entry in slots:
                # [start, end, master, replica1, ...]
                if len(entry) < 4:
                    return False
            return True

        wait_until("all 3 replicas to sync and appear in CLUSTER SLOTS", replicas_linked)

        # Verify each primary sees its replica
        for i in range(3):
            p_info = parse_info(clients[i].cmd("INFO", "replication"))
            assert p_info.get("role") == "master", p_info
            assert int(p_info.get("connected_slaves", "0")) >= 1, p_info

        print(f"6-node cluster ready: primaries={ports[:3]}, replicas={ports[3:]}")
    finally:
        for c in clients:
            c.close()


if __name__ == "__main__":
    main()
