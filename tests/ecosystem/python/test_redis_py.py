#!/usr/bin/env python3
"""Unmodified redis-py E2E tests against Cachyon (RESP2, RESP3 + CLIENT TRACKING, RedisCluster, RedisJSON, MOVED/ASK)."""

import os
import threading
import time
from concurrent.futures import ThreadPoolExecutor

import redis
from redis.cluster import ClusterNode, RedisCluster
from redis.exceptions import AskError, MovedError

STANDALONE_PORT = int(os.environ["CACHYON_STANDALONE_PORT"])
CLUSTER_PORTS = [int(p) for p in os.environ["CACHYON_CLUSTER_PORTS"].split(",")]


def wait_until(desc: str, fn, timeout: float = 15.0, interval: float = 0.05):
    deadline = time.monotonic() + timeout
    last_err = None
    while time.monotonic() < deadline:
        try:
            if fn():
                return
        except Exception as e:
            last_err = e
        time.sleep(interval)
    raise RuntimeError(f"Timed out waiting for {desc} (last_err={last_err})")


# ---------------------------------------------------------------------------
# Part 1: Standalone RESP2 with ConnectionPool
# ---------------------------------------------------------------------------
def test_standalone_resp2():
    print("[redis-py] Standalone RESP2 tests...")
    pool = redis.ConnectionPool(host="127.0.0.1", port=STANDALONE_PORT, max_connections=16, protocol=2, decode_responses=True)
    r = redis.Redis(connection_pool=pool)

    assert r.ping() is True
    hello = r.execute_command("HELLO")
    # In RESP2 HELLO returns a flat list [b'server', ..., b'proto', 2, ...]
    assert isinstance(hello, list), f"Expected RESP2 list from HELLO, got {type(hello)}: {hello!r}"
    proto_idx = hello.index("proto")
    assert hello[proto_idx + 1] == 2

    # Concurrent connection pool + pipelines
    def worker(wid: int):
        c = redis.Redis(connection_pool=pool)
        pipe = c.pipeline()
        for i in range(25):
            pipe.set(f"rp2:w{wid}:{i}", f"v-{wid}-{i}")
        pipe.hset(f"rp2:h:{wid}", mapping={"x": "1", "y": "2"})
        pipe.incrby("rp2:total", 1)
        res = pipe.execute()
        assert all(res[:25])
        assert c.hgetall(f"rp2:h:{wid}") == {"x": "1", "y": "2"}
        assert c.get(f"rp2:w{wid}:24") == f"v-{wid}-24"

    with ThreadPoolExecutor(max_workers=8) as ex:
        for f in [ex.submit(worker, i) for i in range(8)]:
            f.result()

    assert int(r.get("rp2:total")) == 8

    # register_script (EVALSHA with automatic NOSCRIPT load)
    lua_add = r.register_script("""
        local v = tonumber(redis.call('GET', KEYS[1]) or '0')
        v = v + tonumber(ARGV[1])
        redis.call('SET', KEYS[1], tostring(v))
        return v
    """)
    r.delete("rp2:lua")
    assert lua_add(keys=["rp2:lua"], args=[15]) == 15
    assert lua_add(keys=["rp2:lua"], args=[27]) == 42

    pool.disconnect()
    print("  PASS standalone RESP2 (ConnectionPool, 8 threads, pipelines, register_script)")


# ---------------------------------------------------------------------------
# Part 2: Standalone RESP3 + CLIENT TRACKING push invalidations
# ---------------------------------------------------------------------------
def test_standalone_resp3_tracking():
    print("[redis-py] Standalone RESP3 + CLIENT TRACKING tests...")
    pool = redis.ConnectionPool(host="127.0.0.1", port=STANDALONE_PORT, max_connections=8, protocol=3, decode_responses=True)
    r = redis.Redis(connection_pool=pool)
    writer = redis.Redis(host="127.0.0.1", port=STANDALONE_PORT, protocol=3, decode_responses=True)

    hello = r.execute_command("HELLO")
    assert isinstance(hello, dict), f"Expected RESP3 dict from HELLO, got {type(hello)}: {hello!r}"
    assert hello["proto"] == 3, f"Expected proto=3, got {hello}"

    # Verify CLIENT TRACKING push invalidations on a dedicated RESP3 connection
    conn = pool.get_connection()
    invalidations = []
    inv_lock = threading.Lock()

    def on_invalidate(msg):
        # RESP3 push message format: ['invalidate', ['key1', ...]] (or None for FLUSH)
        with inv_lock:
            invalidations.append(msg)

    try:
        conn._parser.set_invalidation_push_handler(on_invalidate)
        # Enable client tracking (default mode)
        conn.send_command("CLIENT", "TRACKING", "ON")
        assert conn.read_response() == "OK"

        # Seed keys via separate writer, then read via tracked connection
        writer.set("trk:a", "one")
        writer.set("trk:b", "two")
        writer.set("trk:untouched", "stay")

        conn.send_command("GET", "trk:a")
        assert conn.read_response() == "one"
        conn.send_command("GET", "trk:b")
        assert conn.read_response() == "two"

        # Mutate trk:a and delete trk:b from the writer connection
        writer.set("trk:a", "one-updated")
        writer.delete("trk:b")
        writer.set("trk:untouched", "changed-not-tracked")

        # Issue a follow-up command on tracked connection to drain pending RESP3 push frames
        conn.send_command("PING")
        assert conn.read_response() == "PONG"

        # Flatten invalidated keys
        inv_keys = set()
        with inv_lock:
            for msg in invalidations:
                assert msg[0] == "invalidate", f"Unexpected push msg: {msg!r}"
                for k in msg[1]:
                    inv_keys.add(k)

        assert "trk:a" in inv_keys, f"Expected 'trk:a' in invalidations, got {invalidations!r}"
        assert "trk:b" in inv_keys, f"Expected 'trk:b' in invalidations, got {invalidations!r}"
        assert "trk:untouched" not in inv_keys, f"Unexpected invalidation for untracked key: {invalidations!r}"
        print(f"  PASS RESP3 HELLO 3 & CLIENT TRACKING invalidations (received={sorted(inv_keys)})")

        # Also test redis-py's built-in client-side caching (CacheConfig) if available in this version
        conn.send_command("CLIENT", "TRACKING", "OFF")
        assert conn.read_response() == "OK"
    finally:
        pool.release(conn)
        writer.close()
        pool.disconnect()


# ---------------------------------------------------------------------------
# Part 3: RedisCluster (discovery, pipelines, register_script, RedisJSON, MOVED/ASK)
# ---------------------------------------------------------------------------
def test_redis_cluster():
    print("[redis-py] RedisCluster tests (6-node: 3P + 3R)...")
    rc = RedisCluster(
        startup_nodes=[ClusterNode("127.0.0.1", CLUSTER_PORTS[0])],
        decode_responses=True,
        require_full_coverage=True,
    )
    try:
        primaries = rc.get_primaries()
        replicas = rc.get_replicas()
        assert len(primaries) == 3, f"Expected 3 primaries, got {len(primaries)}"
        assert len(replicas) == 3, f"Expected 3 replicas, got {len(replicas)}"
        print(f"  PASS cluster discovery (primaries={len(primaries)}, replicas={len(replicas)})")

        # 1. Multi-slot cluster pipeline
        pipe = rc.pipeline()
        for i in range(60):
            pipe.set(f"rpc:pipe:{i}", f"val-{i}")
        res = pipe.execute()
        assert len(res) == 60 and all(x is True for x in res)

        rpipe = rc.pipeline()
        for i in range(60):
            rpipe.get(f"rpc:pipe:{i}")
        vals = rpipe.execute()
        assert vals == [f"val-{i}" for i in range(60)]
        print("  PASS cluster pipeline (60 keys across 3 primaries)")

        # 2. register_script with {hash-tag} keys
        script = rc.register_script("""
            local cur = tonumber(redis.call('GET', KEYS[1]) or '0')
            local nxt = cur + tonumber(ARGV[1])
            redis.call('SET', KEYS[1], tostring(nxt))
            redis.call('SET', KEYS[2], ARGV[2])
            return nxt
        """)
        rc.delete("{rpc-lua}:n", "{rpc-lua}:tag")
        assert script(keys=["{rpc-lua}:n", "{rpc-lua}:tag"], args=[12, "alpha"]) == 12
        assert script(keys=["{rpc-lua}:n", "{rpc-lua}:tag"], args=[30, "beta"]) == 42
        assert rc.get("{rpc-lua}:tag") == "beta"
        print("  PASS cluster register_script with {hash-tag}")

        # 3. RedisJSON (set / get / numincrby / arrappend)
        jk = "{rpc-json}:doc1"
        assert rc.json().set(jk, "$", {"name": "cachyon", "count": 10, "tags": ["fast"]}) is True
        assert rc.json().get(jk, "$") == [{"name": "cachyon", "count": 10, "tags": ["fast"]}]
        inc_res = rc.json().numincrby(jk, "$.count", 32)
        assert inc_res == [42], f"Unexpected JSON.NUMINCRBY result: {inc_res!r}"
        arr_res = rc.json().arrappend(jk, "$.tags", "redis", "rust")
        assert arr_res == [3], f"Unexpected JSON.ARRAPPEND result: {arr_res!r}"
        final_doc = rc.json().get(jk, "$")
        assert final_doc == [{"name": "cachyon", "count": 42, "tags": ["fast", "redis", "rust"]}]
        print("  PASS cluster RedisJSON (set / get / numincrby / arrappend)")

        # 4. MOVED and ASK redirect handling
        test_moved_and_ask(rc, primaries)
    finally:
        rc.close()


def test_moved_and_ask(rc: RedisCluster, primaries):
    tag = "{rp-mig}"
    stay_key = f"{tag}:stay"
    moved_key = f"{tag}:move"
    new_key = f"{tag}:created_during_ask"

    rc.set(stay_key, "still-on-src")
    rc.set(moved_key, "moving-to-dst")

    slot = rc.keyslot(stay_key)
    slots_info = rc.execute_command("CLUSTER", "SLOTS")
    owner_port = None
    for s, e, master, *_ in slots_info:
        if s <= slot <= e:
            owner_port = master[1]
            break
    assert owner_port is not None

    primary_clients = [redis.Redis(host="127.0.0.1", port=p.port, decode_responses=True) for p in primaries]
    try:
        src = next(c for c in primary_clients if c.connection_pool.connection_kwargs["port"] == owner_port)
        dst = next(c for c in primary_clients if c.connection_pool.connection_kwargs["port"] != owner_port)
        src_port = src.connection_pool.connection_kwargs["port"]
        dst_port = dst.connection_pool.connection_kwargs["port"]
        src_id = src.execute_command("CLUSTER", "MYID")
        dst_id = dst.execute_command("CLUSTER", "MYID")

        # --- Verify raw MOVED from non-owner ---
        moved_raised = False
        try:
            dst.get(stay_key)
        except MovedError as e:
            assert str(slot) in str(e) or str(src_port) in str(e)
            moved_raised = True
        assert moved_raised, "Expected direct GET on non-owner primary to raise MOVED"

        # --- Enter ASK window: IMPORTING on dst, MIGRATING on src ---
        dst.execute_command("CLUSTER", "SETSLOT", slot, "IMPORTING", src_id)
        src.execute_command("CLUSTER", "SETSLOT", slot, "MIGRATING", dst_id)
        # Migrate ONLY moved_key; leave stay_key on src
        src.execute_command("MIGRATE", "127.0.0.1", dst_port, moved_key, 0, 5000)

        # Direct GET of migrated key on src MUST return ASK pointing to dst
        ask_raised = False
        try:
            src.get(moved_key)
        except AskError as e:
            assert str(dst_port) in str(e)
            ask_raised = True
        assert ask_raised, f"Expected direct GET of migrated key on src to raise ASK, slot={slot}"

        # Unmodified RedisCluster must transparently handle ASK + ASKING!
        assert rc.get(stay_key) == "still-on-src"
        assert rc.get(moved_key) == "moving-to-dst"
        rc.set(new_key, "written-via-ask")
        assert rc.get(new_key) == "written-via-ask"

        # --- Finish migration -> test transparent MOVED handling on stale RedisCluster ---
        src.execute_command("MIGRATE", "127.0.0.1", dst_port, stay_key, 0, 5000)
        for c in primary_clients:
            c.execute_command("CLUSTER", "SETSLOT", slot, "NODE", dst_id)

        # rc's cached slot map still points to src -> these ops MUST follow MOVED and succeed
        assert rc.get(stay_key) == "still-on-src"
        assert rc.get(moved_key) == "moving-to-dst"
        assert rc.get(new_key) == "written-via-ask"
        rc.set(f"{tag}:after_moved", "ok")
        assert rc.get(f"{tag}:after_moved") == "ok"

        # Restore slot cleanly back to src
        src.execute_command("CLUSTER", "SETSLOT", slot, "IMPORTING", dst_id)
        dst.execute_command("CLUSTER", "SETSLOT", slot, "MIGRATING", src_id)
        while True:
            keys = dst.execute_command("CLUSTER", "GETKEYSINSLOT", slot, 100)
            if not keys:
                break
            dst.execute_command("MIGRATE", "127.0.0.1", src_port, "", 0, 5000, "KEYS", *keys)
        for c in primary_clients:
            c.execute_command("CLUSTER", "SETSLOT", slot, "NODE", src_id)
        print(f"  PASS cluster MOVED & ASK redirect handling (slot={slot}, {src_port}<->{dst_port})")
    finally:
        for c in primary_clients:
            c.close()


def main():
    test_standalone_resp2()
    test_standalone_resp3_tracking()
    test_redis_cluster()
    print("[redis-py] ALL PASSED")


if __name__ == "__main__":
    main()
