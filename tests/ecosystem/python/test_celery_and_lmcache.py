#!/usr/bin/env python3
"""Unmodified celery + LMCache-style KV-cache E2E tests against Cachyon."""

import hashlib
import os
import random
import subprocess
import sys
import tempfile
import threading
import time
from concurrent.futures import ThreadPoolExecutor

import redis
from celery import Celery, chain, group

STANDALONE_PORT = int(os.environ["CACHYON_STANDALONE_PORT"])
KV_PORT = int(os.environ["CACHYON_KV_PORT"])


def wait_until(desc: str, fn, timeout: float = 20.0, interval: float = 0.1):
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
# Part 1: Real Celery app (redis:// broker + result backend)
# ---------------------------------------------------------------------------
CELERY_APP_CODE = f'''
from celery import Celery

app = Celery(
    "cachyon_eco",
    broker="redis://127.0.0.1:{STANDALONE_PORT}/0",
    backend="redis://127.0.0.1:{STANDALONE_PORT}/1",
)
app.conf.update(
    task_serializer="json",
    result_serializer="json",
    accept_content=["json"],
    worker_hijack_root_logger=False,
    broker_connection_retry_on_startup=True,
    result_expires=60,
    worker_concurrency=1,
    worker_prefetch_multiplier=1,
)

@app.task(name="cachyon_eco.add")
def add(x, y):
    return x + y

@app.task(name="cachyon_eco.mul")
def mul(x, y):
    return x * y

@app.task(name="cachyon_eco.echo")
def echo(payload):
    return {{"ok": True, "payload": payload}}
'''


def test_celery():
    print("[celery] Starting Celery worker + client E2E tests...")
    tmpdir = tempfile.mkdtemp(prefix="cachyon-celery-")
    app_file = os.path.join(tmpdir, "eco_app.py")
    with open(app_file, "w", encoding="utf-8") as f:
        f.write(CELERY_APP_CODE)

    env = os.environ.copy()
    env["PYTHONPATH"] = tmpdir + (os.pathsep + env["PYTHONPATH"] if env.get("PYTHONPATH") else "")
    env["C_FORCE_ROOT"] = "1"

    celery_bin = os.path.join(os.path.dirname(sys.executable), "celery")
    worker_proc = subprocess.Popen(
        [
            celery_bin,
            "-A",
            "eco_app:app",
            "worker",
            "--pool=solo",
            "--loglevel=warning",
            "--without-gossip",
            "--without-mingle",
            "--without-heartbeat",
            "-n",
            f"eco-worker-{os.getpid()}@localhost",
        ],
        cwd=tmpdir,
        env=env,
        stdout=subprocess.PIPE,
        stderr=subprocess.STDOUT,
        text=True,
    )

    try:
        sys.path.insert(0, tmpdir)
        import eco_app  # type: ignore

        app = eco_app.app
        # Wait for worker to register & process a warm-up task
        t0 = time.monotonic()
        wait_until(
            "Celery worker to become ready and execute ping task",
            lambda: worker_proc.poll() is None and eco_app.add.delay(1, 1).get(timeout=5) == 2,
            timeout=25.0,
            interval=0.25,
        )
        assert worker_proc.poll() is None, f"Celery worker exited early: {worker_proc.stdout.read() if worker_proc.stdout else ''}"
        print(f"  PASS worker startup & warm-up ({time.monotonic() - t0:.2f}s)")

        # 1. Single delay().get()
        res = eco_app.add.delay(19, 23).get(timeout=15)
        assert res == 42, f"Expected 42, got {res!r}"
        res_echo = eco_app.echo.delay({"model": "cachyon", "items": [1, 2, 3]}).get(timeout=15)
        assert res_echo == {"ok": True, "payload": {"model": "cachyon", "items": [1, 2, 3]}}
        print("  PASS single tasks (delay().get())")

        # 2. Group execution
        grp = group(eco_app.mul.s(i, i) for i in range(1, 9))
        grp_res = grp().get(timeout=20)
        assert grp_res == [1, 4, 9, 16, 25, 36, 49, 64], f"Unexpected group result: {grp_res!r}"
        print(f"  PASS group execution ({grp_res})")

        # 3. Chain execution
        ch = chain(eco_app.add.s(2, 3), eco_app.mul.s(10))
        ch_res = ch().get(timeout=15)
        assert ch_res == 50, f"Expected 50, got {ch_res!r}"
        print(f"  PASS chain execution ({ch_res})")
    except Exception:
        if worker_proc.poll() is None:
            worker_proc.terminate()
            try:
                out, _ = worker_proc.communicate(timeout=5)
            except subprocess.TimeoutExpired:
                worker_proc.kill()
                out, _ = worker_proc.communicate()
        else:
            out = worker_proc.stdout.read() if worker_proc.stdout else ""
        print(f"[celery] Worker output:\n{out}", file=sys.stderr)
        raise
    finally:
        if worker_proc.poll() is None:
            worker_proc.terminate()
            try:
                worker_proc.wait(timeout=5)
            except subprocess.TimeoutExpired:
                worker_proc.kill()
                worker_proc.wait(timeout=5)
        try:
            os.remove(app_file)
            os.rmdir(tmpdir)
        except OSError:
            pass
    print("[celery] ALL PASSED")


# ---------------------------------------------------------------------------
# Part 2: High-concurrency LMCache-style LLM KV-Cache stress test
# ---------------------------------------------------------------------------
def make_chunk(seed: int, size_bytes: int) -> tuple[bytes, str]:
    """Build a deterministic pseudo-random binary KV chunk of exact size_bytes + SHA-256 hex."""
    rng = random.Random(seed)
    # Generate a 16 KiB base block and xor/tile quickly so payload generation doesn't bottleneck the test
    base = bytearray(rng.randbytes(16384))
    out = bytearray(size_bytes)
    pos = 0
    block_idx = 0
    while pos < size_bytes:
        take = min(16384, size_bytes - pos)
        out[pos : pos + take] = base[:take]
        # Stamp block index + seed so every chunk and every offset is unique
        if take >= 8:
            stamp = (seed * 1315423911 + block_idx) & 0xFFFFFFFFFFFFFFFF
            out[pos : pos + 8] = stamp.to_bytes(8, "little")
        pos += take
        block_idx += 1
    data = bytes(out)
    return data, hashlib.sha256(data).hexdigest()


def test_lmcache_kv_stress():
    print("[lmcache] Starting high-concurrency KV-cache stress test (maxmemory=64mb, allkeys-lru)...")
    pool = redis.ConnectionPool(host="127.0.0.1", port=KV_PORT, max_connections=24, decode_responses=False)
    admin = redis.Redis(connection_pool=pool)

    cfg_mm = admin.config_get("maxmemory")
    cfg_pol = admin.config_get("maxmemory-policy")
    assert int(cfg_mm["maxmemory"]) == 64 * 1024 * 1024, f"Unexpected maxmemory: {cfg_mm}"
    assert cfg_pol["maxmemory-policy"] == "allkeys-lru", f"Unexpected maxmemory-policy: {cfg_pol}"

    # Chunk sizes spanning 256 KB to 2 MB
    sizes = [256 * 1024, 512 * 1024, 1024 * 1024, 1536 * 1024, 2048 * 1024]
    # Pre-generate a pool of 20 distinct binary chunks (~21 MB total) reused under distinct keys
    # so CPU stays focused on network/server throughput & memory eviction rather than randbytes.
    templates = [make_chunk(1000 + i, sizes[i % len(sizes)]) for i in range(20)]

    lock = threading.Lock()
    expected_sha: dict[str, str] = {}
    stats = {
        "sets": 0,
        "bytes_written": 0,
        "exists_hits": 0,
        "exists_misses": 0,
        "get_hits": 0,
        "get_misses": 0,
        "mget_hits": 0,
        "mget_misses": 0,
        "corruptions": 0,
    }
    first_error: list[str] = []

    num_workers = 8
    rounds_per_worker = 16
    # 8 * 16 = 128 chunks written * ~1.05 MB avg ≈ ~134 MB written + batching ≈ >2x maxmemory (64 MB)!
    # Guarantee even higher eviction pressure with 2 chunks per round per worker (~268 MB total).
    chunks_per_round = 2

    def worker_fn(wid: int):
        r = redis.Redis(connection_pool=pool)
        rng = random.Random(42 + wid)
        local_keys: list[str] = []
        for rnd in range(rounds_per_worker):
            # 1. Pipeline SET 2 binary KV chunks (256 KB - 2 MB)
            batch = []
            pipe = r.pipeline(transaction=False)
            for c in range(chunks_per_round):
                key = f"kv:w{wid}:r{rnd}:c{c}"
                payload, digest = templates[(wid * 7 + rnd * 3 + c) % len(templates)]
                pipe.set(key, payload)
                batch.append((key, digest, len(payload)))
            res = pipe.execute()
            assert all(x is True for x in res), f"SET pipeline failed: {res}"

            with lock:
                for key, digest, nbytes in batch:
                    expected_sha[key] = digest
                    stats["sets"] += 1
                    stats["bytes_written"] += nbytes
                local_keys.extend(k for k, _, _ in batch)

            # 2. Check EXISTS on a random subset of recent keys (simulate prefix cache probe)
            probe_keys = rng.sample(local_keys, k=min(4, len(local_keys)))
            ex_pipe = r.pipeline(transaction=False)
            for k in probe_keys:
                ex_pipe.exists(k)
            ex_res = ex_pipe.execute()
            with lock:
                for v in ex_res:
                    if v:
                        stats["exists_hits"] += 1
                    else:
                        stats["exists_misses"] += 1

            # 3. Pipelined GET on probe_keys — verify exact SHA-256 on every hit
            g_pipe = r.pipeline(transaction=False)
            for k in probe_keys:
                g_pipe.get(k)
            g_res = g_pipe.execute()
            for k, raw in zip(probe_keys, g_res):
                if raw is None:
                    with lock:
                        stats["get_misses"] += 1
                else:
                    actual = hashlib.sha256(raw).hexdigest()
                    want = expected_sha[k]
                    if actual != want:
                        with lock:
                            stats["corruptions"] += 1
                            if not first_error:
                                first_error.append(f"GET SHA mismatch for {k}: got {actual}, want {want} (len={len(raw)})")
                    else:
                        with lock:
                            stats["get_hits"] += 1

            # 4. MGET across a wider window (including older keys likely evicted)
            mget_keys = rng.sample(local_keys, k=min(6, len(local_keys)))
            m_res = r.mget(mget_keys)
            for k, raw in zip(mget_keys, m_res):
                if raw is None:
                    with lock:
                        stats["mget_misses"] += 1
                else:
                    actual = hashlib.sha256(raw).hexdigest()
                    want = expected_sha[k]
                    if actual != want:
                        with lock:
                            stats["corruptions"] += 1
                            if not first_error:
                                first_error.append(f"MGET SHA mismatch for {k}: got {actual}, want {want} (len={len(raw)})")
                    else:
                        with lock:
                            stats["mget_hits"] += 1

    t0 = time.monotonic()
    with ThreadPoolExecutor(max_workers=num_workers) as pool_exec:
        futs = [pool_exec.submit(worker_fn, wid) for wid in range(num_workers)]
        for f in futs:
            f.result()
    elapsed = time.monotonic() - t0

    info_stats = admin.info("stats")
    info_mem = admin.info("memory")
    evicted_keys = int(info_stats.get("evicted_keys", 0))
    used_memory = int(info_mem.get("used_memory", 0))
    used_mb = used_memory / (1024 * 1024)
    written_mb = stats["bytes_written"] / (1024 * 1024)

    assert stats["corruptions"] == 0, f"KV-cache data corruption detected! {first_error}"
    assert evicted_keys > 0, f"Expected active LRU evictions (evicted_keys > 0), wrote {written_mb:.1f} MB into 64 MB cap"
    assert stats["get_hits"] + stats["mget_hits"] > 0, "Expected non-zero cache hits to verify SHA-256 integrity"
    assert used_memory <= 72 * 1024 * 1024, f"used_memory {used_mb:.1f} MB significantly exceeded 64 MB cap"

    print(
        f"  PASS LMCache stress ({stats['sets']} chunks, {written_mb:.1f} MB written in {elapsed:.2f}s, "
        f"evicted={evicted_keys}, used_mem={used_mb:.1f} MB, "
        f"GET hits={stats['get_hits']}/misses={stats['get_misses']}, "
        f"MGET hits={stats['mget_hits']}/misses={stats['mget_misses']}, "
        f"0 corruptions)"
    )
    print("[lmcache] ALL PASSED")


def main():
    test_celery()
    test_lmcache_kv_stress()


if __name__ == "__main__":
    main()
