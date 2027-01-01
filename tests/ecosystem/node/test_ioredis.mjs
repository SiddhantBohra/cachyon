import assert from "node:assert/strict";
import Redis, { Cluster } from "ioredis";

const STANDALONE_PORT = Number(process.env.CACHYON_STANDALONE_PORT);
const CLUSTER_PORTS = process.env.CACHYON_CLUSTER_PORTS.split(",").map(Number);

assert.ok(STANDALONE_PORT > 0, "CACHYON_STANDALONE_PORT must be set");
assert.equal(CLUSTER_PORTS.length, 6, "Expected 6 cluster ports (3 primaries + 3 replicas)");

const sleep = (ms) => new Promise((r) => setTimeout(r, ms));

async function waitFor(desc, fn, timeoutMs = 15000, intervalMs = 50) {
  const deadline = Date.now() + timeoutMs;
  let lastErr;
  while (Date.now() < deadline) {
    try {
      const ok = await fn();
      if (ok) return;
    } catch (err) {
      lastErr = err;
    }
    await sleep(intervalMs);
  }
  throw new Error(`Timed out waiting for ${desc}: ${lastErr ?? "predicate returned false"}`);
}

function parseInfo(text) {
  const out = {};
  for (const line of text.split(/\r?\n/)) {
    if (!line || line.startsWith("#") || !line.includes(":")) continue;
    const idx = line.indexOf(":");
    out[line.slice(0, idx)] = line.slice(idx + 1);
  }
  return out;
}

function getInfoInt(infoText, field) {
  const info = parseInfo(infoText);
  return Number(info[field] ?? 0);
}

// ---------------------------------------------------------------------------
// Part 1: ioredis Standalone
// ---------------------------------------------------------------------------
async function testStandalone() {
  console.log("[ioredis] Standalone tests...");
  const r = new Redis({ host: "127.0.0.1", port: STANDALONE_PORT });
  const sub = new Redis({ host: "127.0.0.1", port: STANDALONE_PORT });
  try {
    assert.equal(await r.ping(), "PONG");

    // 1. Pipelines
    const pipe = r.pipeline();
    for (let i = 0; i < 50; i++) {
      pipe.set(`io:pipe:${i}`, `val-${i}`);
    }
    pipe.hset("io:pipe:hash", { a: "1", b: "2", c: "3" });
    pipe.hgetall("io:pipe:hash");
    pipe.incrby("io:pipe:counter", 7);
    const pipeRes = await pipe.exec();
    assert.ok(pipeRes.every(([err]) => err === null), `pipeline error: ${JSON.stringify(pipeRes)}`);
    assert.deepEqual(pipeRes[51][1], { a: "1", b: "2", c: "3" });
    assert.equal(pipeRes[52][1], 7);

    const getPipe = r.pipeline();
    for (let i = 0; i < 50; i++) getPipe.get(`io:pipe:${i}`);
    const getRes = await getPipe.exec();
    for (let i = 0; i < 50; i++) {
      assert.equal(getRes[i][0], null);
      assert.equal(getRes[i][1], `val-${i}`);
    }
    console.log("  PASS standalone pipeline (53 write ops + 50 reads)");

    // 2. MULTI/EXEC + WATCH conflict
    const txRes = await r
      .multi()
      .set("io:tx:a", "10")
      .incrby("io:tx:a", 5)
      .hset("io:tx:h", "k", "v")
      .get("io:tx:a")
      .exec();
    assert.deepEqual(txRes, [
      [null, "OK"],
      [null, 15],
      [null, 1],
      [null, "15"],
    ]);

    const other = new Redis({ host: "127.0.0.1", port: STANDALONE_PORT });
    try {
      await r.set("io:tx:watch", "1");
      await r.watch("io:tx:watch");
      await other.set("io:tx:watch", "999");
      const aborted = await r.multi().set("io:tx:watch", "2").exec();
      assert.equal(aborted, null, "WATCHed key modified externally must abort MULTI/EXEC");
      assert.equal(await r.get("io:tx:watch"), "999");
    } finally {
      await other.quit();
    }
    console.log("  PASS standalone MULTI/EXEC & WATCH abort");

    // 3. EVAL / EVALSHA
    const script = `
      local cur = tonumber(redis.call('GET', KEYS[1]) or '0')
      cur = cur + tonumber(ARGV[1])
      redis.call('SET', KEYS[1], tostring(cur))
      return cur
    `;
    const sha = await r.script("LOAD", script);
    assert.equal(await r.eval(script, 1, "io:lua:sum", 10), 10);
    assert.equal(await r.evalsha(sha, 1, "io:lua:sum", 32), 42);
    // defineCommand exercises EVALSHA with automatic NOSCRIPT fallback
    r.defineCommand("addToKey", { numberOfKeys: 1, lua: script });
    assert.equal(await r.addToKey("io:lua:sum", 8), 50);
    console.log("  PASS standalone EVAL / EVALSHA / defineCommand");

    // 4. Pub/Sub (channel + pattern)
    const received = [];
    const pReceived = [];
    sub.on("message", (ch, msg) => received.push({ ch, msg }));
    sub.on("pmessage", (pat, ch, msg) => pReceived.push({ pat, ch, msg }));
    await sub.subscribe("io:chan:news");
    await sub.psubscribe("io:pat:*");
    const n1 = await r.publish("io:chan:news", "hello-world");
    const n2 = await r.publish("io:pat:events", "evt-42");
    assert.equal(n1, 1);
    assert.equal(n2, 1);
    await waitFor("pub/sub messages", () => received.length === 1 && pReceived.length === 1);
    assert.deepEqual(received[0], { ch: "io:chan:news", msg: "hello-world" });
    assert.deepEqual(pReceived[0], { pat: "io:pat:*", ch: "io:pat:events", msg: "evt-42" });
    await sub.unsubscribe("io:chan:news");
    await sub.punsubscribe("io:pat:*");
    console.log("  PASS standalone Pub/Sub (subscribe + psubscribe)");

    // 5. Streams XREADGROUP
    const stream = "io:stream:orders";
    const group = "workers";
    await r.del(stream);
    const id1 = await r.xadd(stream, "*", "order", "101", "amount", "55");
    const id2 = await r.xadd(stream, "*", "order", "102", "amount", "88");
    await r.xgroup("CREATE", stream, group, "0");

    const read1 = await r.xreadgroup("GROUP", group, "c1", "COUNT", 10, "STREAMS", stream, ">");
    assert.equal(read1.length, 1);
    assert.equal(read1[0][1].length, 2);
    assert.equal(read1[0][1][0][0], id1);
    assert.equal(read1[0][1][1][0], id2);

    // Pending must show 2 before XACK
    const pendBefore = await r.xpending(stream, group);
    assert.equal(Number(pendBefore[0]), 2);

    // ACK first entry, verify second remains pending and readable via "0"
    assert.equal(await r.xack(stream, group, id1), 1);
    const pendAfter = await r.xpending(stream, group);
    assert.equal(Number(pendAfter[0]), 1);

    const replay = await r.xreadgroup("GROUP", group, "c1", "COUNT", 10, "STREAMS", stream, "0");
    assert.equal(replay[0][1].length, 1);
    assert.equal(replay[0][1][0][0], id2);
    assert.equal(await r.xack(stream, group, id2), 1);
    const pendDone = await r.xpending(stream, group);
    assert.equal(Number(pendDone[0]), 0);
    console.log("  PASS standalone Streams XREADGROUP / XPENDING / XACK");
  } finally {
    await sub.quit();
    await r.quit();
  }
}

// ---------------------------------------------------------------------------
// Part 2: ioredis.Cluster (3 primaries + 3 replicas)
// ---------------------------------------------------------------------------
async function testCluster() {
  console.log("[ioredis] Cluster tests (6-node: 3P + 3R)...");
  const startupNodes = [{ host: "127.0.0.1", port: CLUSTER_PORTS[0] }];

  const cluster = new Cluster(startupNodes, {
    scaleReads: "master",
    redisOptions: { connectTimeout: 5000 },
  });
  const readCluster = new Cluster(startupNodes, {
    scaleReads: "slave",
    redisOptions: { connectTimeout: 5000 },
  });
  const subCluster = new Cluster(startupNodes, {
    scaleReads: "master",
    redisOptions: { connectTimeout: 5000 },
  });

  try {
    await waitFor("ioredis.Cluster ready", () => cluster.status === "ready" && readCluster.status === "ready" && subCluster.status === "ready");
    const masters = cluster.nodes("master");
    const slaves = cluster.nodes("slave");
    assert.equal(masters.length, 3, `Expected 3 masters, got ${masters.length}`);
    assert.equal(slaves.length, 3, `Expected 3 slaves, got ${slaves.length}`);
    console.log(`  PASS cluster discovery (masters=${masters.length}, replicas=${slaves.length})`);

    // 1. Cluster pipelines (ioredis requires a single Cluster pipeline to target one slot allocation group)
    // Run one pipeline per primary (using hash tags that map to each of the 3 primaries) + cross-slot batch
    const ownerTags = new Map();
    for (let t = 0; t < 200 && ownerTags.size < 3; t++) {
      const candidate = `{pipe:${t}}`;
      const slot = await cluster.cluster("KEYSLOT", candidate);
      const owner = await findSlotOwner(cluster, slot);
      if (!ownerTags.has(owner.port)) ownerTags.set(owner.port, candidate);
    }
    assert.equal(ownerTags.size, 3, "Failed to find hash tags covering all 3 primaries");

    const perPrimaryPipeCount = 20;
    const pipeGroups = await Promise.all(
      [...ownerTags.entries()].map(async ([port, ptag]) => {
        const wPipe = cluster.pipeline();
        for (let i = 0; i < perPrimaryPipeCount; i++) {
          wPipe.set(`${ptag}:k:${i}`, `cluster-val-${port}-${i}`);
        }
        const wRes = await wPipe.exec();
        assert.ok(wRes.every(([err, val]) => err === null && val === "OK"), `cluster write pipe err: ${JSON.stringify(wRes)}`);

        const rPipe = cluster.pipeline();
        for (let i = 0; i < perPrimaryPipeCount; i++) {
          rPipe.get(`${ptag}:k:${i}`);
        }
        const rRes = await rPipe.exec();
        for (let i = 0; i < perPrimaryPipeCount; i++) {
          assert.equal(rRes[i][0], null);
          assert.equal(rRes[i][1], `cluster-val-${port}-${i}`);
        }
        return port;
      })
    );
    // Also verify cross-slot concurrent writes/reads across all 3 primaries
    const keyCount = 60;
    await Promise.all(
      Array.from({ length: keyCount }, (_, i) => cluster.set(`ioc:slot:${i}`, `sv-${i}`))
    );
    const crossVals = await Promise.all(
      Array.from({ length: keyCount }, (_, i) => cluster.get(`ioc:slot:${i}`))
    );
    for (let i = 0; i < keyCount; i++) {
      assert.equal(crossVals[i], `sv-${i}`);
    }
    for (const m of masters) {
      const dbsize = await m.dbsize();
      assert.ok(dbsize > 0, `Expected every primary to hold keys, got dbsize=0 on port ${m.options.port}`);
    }
    console.log(`  PASS cluster pipelines (3x${perPrimaryPipeCount} per-slot ops across ports ${pipeGroups.join(",")}) + ${keyCount} cross-slot ops`);

    // 2. MULTI/EXEC with {hash-tag}
    const tag = "{acct:42}";
    const txRes = await cluster
      .multi()
      .set(`${tag}:balance`, "100")
      .incrby(`${tag}:balance`, 50)
      .rpush(`${tag}:ledger`, "+50")
      .get(`${tag}:balance`)
      .exec();
    assert.deepEqual(txRes, [
      [null, "OK"],
      [null, 150],
      [null, 1],
      [null, "150"],
    ]);
    console.log("  PASS cluster MULTI/EXEC with {hash-tag}");

    // 3. EVAL / EVALSHA with {hash-tag}
    const lua = `
      local v = tonumber(redis.call('GET', KEYS[1]) or '0')
      local n = v + tonumber(ARGV[1])
      redis.call('SET', KEYS[1], tostring(n))
      redis.call('SET', KEYS[2], 'updated')
      return n
    `;
    const sha = await cluster.script("LOAD", lua);
    assert.equal(await cluster.eval(lua, 2, "{lua:99}:a", "{lua:99}:b", 20), 20);
    // Load script on the owner primary (SCRIPT LOAD in cluster may go to any node)
    const ownerPort = await cluster.cluster("KEYSLOT", "{lua:99}:a").then(async (slot) => {
      const slots = await cluster.cluster("SLOTS");
      const entry = slots.find(([s, e]) => slot >= s && slot <= e);
      return entry[2][1];
    });
    const ownerNode = masters.find((m) => m.options.port === ownerPort);
    const ownerSha = await ownerNode.script("LOAD", lua);
    assert.equal(ownerSha, sha);
    assert.equal(await cluster.evalsha(ownerSha, 2, "{lua:99}:a", "{lua:99}:b", 22), 42);
    assert.equal(await cluster.get("{lua:99}:b"), "updated");
    console.log("  PASS cluster EVAL / EVALSHA with {hash-tag}");

    // 4. Pub/Sub across cluster nodes (both via Cluster client and deterministic cross-primary delivery)
    const msgs = [];
    subCluster.on("message", (ch, msg) => msgs.push({ ch, msg }));
    await subCluster.subscribe("ioc:chan:broadcast");
    await sleep(100);
    await cluster.publish("ioc:chan:broadcast", "hello-cluster");
    await waitFor("cluster pub/sub message", () => msgs.length === 1);
    assert.deepEqual(msgs[0], { ch: "ioc:chan:broadcast", msg: "hello-cluster" });
    await subCluster.unsubscribe("ioc:chan:broadcast");

    // Deterministic cross-primary PUBLISH -> SUBSCRIBE (masters[0] sub, masters[1] pub)
    const crossSub = new Redis({ host: "127.0.0.1", port: masters[0].options.port });
    const crossPub = new Redis({ host: "127.0.0.1", port: masters[1].options.port });
    try {
      const crossMsgs = [];
      crossSub.on("message", (ch, msg) => crossMsgs.push({ ch, msg }));
      await crossSub.subscribe("ioc:chan:cross-node");
      await sleep(100);
      await crossPub.publish("ioc:chan:cross-node", "from-peer-primary");
      await waitFor("cross-primary pub/sub message", () => crossMsgs.length === 1);
      assert.deepEqual(crossMsgs[0], { ch: "ioc:chan:cross-node", msg: "from-peer-primary" });
      await crossSub.unsubscribe("ioc:chan:cross-node");
    } finally {
      await crossSub.quit();
      await crossPub.quit();
    }

    // Sharded Pub/Sub (SSUBSCRIBE / SPUBLISH) within the owning shard (primary <-> replica)
    const shardChan = "{ioc-shard-ps}:events";
    const shardSlot = await cluster.cluster("KEYSLOT", shardChan);
    const shardOwner = await findSlotOwner(cluster, shardSlot);
    const shardSub = new Redis({ host: "127.0.0.1", port: shardOwner.port });
    try {
      const sMsgs = [];
      shardSub.on("smessage", (ch, msg) => sMsgs.push({ ch, msg }));
      await shardSub.ssubscribe(shardChan);
      await sleep(50);
      const sReceivers = await cluster.spublish(shardChan, "hello-shard");
      assert.equal(sReceivers, 1);
      await waitFor("sharded pub/sub smessage", () => sMsgs.length === 1);
      assert.deepEqual(sMsgs[0], { ch: shardChan, msg: "hello-shard" });
      await shardSub.sunsubscribe(shardChan);
    } finally {
      await shardSub.quit();
    }
    console.log("  PASS cluster Pub/Sub (Cluster + cross-primary + sharded SSUBSCRIBE/SPUBLISH)");

    // 5. Streams XREADGROUP in cluster
    const cs = "{ioc:stream}:jobs";
    const cg = "cluster-workers";
    const sid = await cluster.xadd(cs, "*", "job", "alpha");
    await cluster.xgroup("CREATE", cs, cg, "0");
    const cread = await cluster.xreadgroup("GROUP", cg, "c1", "COUNT", 5, "STREAMS", cs, ">");
    assert.equal(cread[0][1][0][0], sid);
    assert.equal(await cluster.xack(cs, cg, sid), 1);
    console.log("  PASS cluster Streams XREADGROUP / XACK");

    // 6. Replica scaleReads: "slave" (READONLY)
    const beforeHits = await Promise.all(
      readCluster.nodes("slave").map(async (s) => getInfoInt(await s.info("stats"), "keyspace_hits"))
    );
    const replicaKey = "ioc:replica:check";
    await cluster.set(replicaKey, "replicated-ok");
    await waitFor("replica to return replicated-ok via scaleReads:slave", async () => {
      const v = await readCluster.get(replicaKey);
      return v === "replicated-ok";
    });
    // Do several reads to ensure replica keyspace_hits advance
    for (let i = 0; i < 15; i++) {
      assert.equal(await readCluster.get(replicaKey), "replicated-ok");
    }
    const afterHits = await Promise.all(
      readCluster.nodes("slave").map(async (s) => getInfoInt(await s.info("stats"), "keyspace_hits"))
    );
    const totalReplicaHitDelta = afterHits.reduce((acc, v, i) => acc + (v - beforeHits[i]), 0);
    assert.ok(totalReplicaHitDelta >= 15, `Expected replica keyspace_hits delta >= 15, before=${beforeHits} after=${afterHits}`);
    console.log(`  PASS cluster scaleReads: "slave" (READONLY) served ${totalReplicaHitDelta} GET hit(s) on replicas`);

    // 7. Live slot migration (IMPORTING / MIGRATING / MIGRATE / ASKING / MOVED) under active reads & writes
    await testLiveSlotMigration(cluster, masters);
  } finally {
    await subCluster.quit();
    await readCluster.quit();
    await cluster.quit();
  }
}

async function findSlotOwner(node, slot) {
  const slots = await node.cluster("SLOTS");
  const entry = slots.find(([s, e]) => slot >= s && slot <= e);
  assert.ok(entry, `No owner found for slot ${slot}`);
  return { host: entry[2][0], port: entry[2][1], id: entry[2][2] };
}

async function migrateAllKeysInSlot(srcNode, dstHost, dstPort, slot) {
  let migrated = 0;
  while (true) {
    const keys = await srcNode.cluster("GETKEYSINSLOT", slot, 100);
    if (!keys.length) break;
    await srcNode.migrate(dstHost, dstPort, "", 0, 5000, "KEYS", ...keys);
    migrated += keys.length;
  }
  return migrated;
}

async function testLiveSlotMigration(cluster, masters) {
  const tag = "{mig-ioredis}";
  const slot = await cluster.cluster("KEYSLOT", `${tag}:seed`);
  const srcInfo = await findSlotOwner(cluster, slot);
  const srcNode = masters.find((m) => m.options.port === srcInfo.port);
  const dstNode = masters.find((m) => m.options.port !== srcInfo.port);
  assert.ok(srcNode && dstNode);

  const srcId = await srcNode.cluster("MYID");
  const dstId = await dstNode.cluster("MYID");
  const dstHost = "127.0.0.1";
  const dstPort = dstNode.options.port;

  // Seed initial keys in the slot
  const seedCount = 20;
  const seedPipe = cluster.pipeline();
  for (let i = 0; i < seedCount; i++) {
    seedPipe.set(`${tag}:seed:${i}`, `s-${i}`);
  }
  seedPipe.set(`${tag}:counter`, "0");
  await seedPipe.exec();

  // Active concurrent reader/writer workload during migration
  let stopLoad = false;
  let writes = 0;
  let reads = 0;
  let incs = 0;
  const writtenKeys = new Map();
  const loadErrors = [];

  const writerTask = (async () => {
    let i = 0;
    while (!stopLoad) {
      const k = `${tag}:live:${i}`;
      const v = `lv-${i}`;
      try {
        await cluster.set(k, v);
        writtenKeys.set(k, v);
        writes++;
        const n = await cluster.incr(`${tag}:counter`);
        assert.ok(n >= 1);
        incs++;
      } catch (err) {
        loadErrors.push(`writer(${k}): ${err.message}`);
      }
      i++;
      await sleep(5);
    }
  })();

  const readerTask = (async () => {
    let i = 0;
    while (!stopLoad) {
      const k = `${tag}:seed:${i % seedCount}`;
      try {
        const v = await cluster.get(k);
        assert.equal(v, `s-${i % seedCount}`);
        reads++;
      } catch (err) {
        loadErrors.push(`reader(${k}): ${err.message}`);
      }
      i++;
      await sleep(4);
    }
  })();

  // Start migration while traffic is active
  await sleep(60);
  await dstNode.cluster("SETSLOT", slot, "IMPORTING", srcId);
  await srcNode.cluster("SETSLOT", slot, "MIGRATING", dstId);

  let migratedCount = await migrateAllKeysInSlot(srcNode, dstHost, dstPort, slot);
  // Keep traffic running briefly in the IMPORTING/MIGRATING window so ASKING is exercised!
  await sleep(120);
  // Drain any keys written during the window, then finalize ownership on all primaries
  migratedCount += await migrateAllKeysInSlot(srcNode, dstHost, dstPort, slot);

  for (const m of masters) {
    await m.cluster("SETSLOT", slot, "NODE", dstId);
  }
  // Drain any straggler key that slipped in just before SETSLOT NODE propagated
  migratedCount += await migrateAllKeysInSlot(srcNode, dstHost, dstPort, slot);

  // Continue active traffic briefly after ownership flipped (exercises MOVED redirects!)
  await sleep(120);
  stopLoad = true;
  await Promise.all([writerTask, readerTask]);

  assert.equal(loadErrors.length, 0, `Errors during live slot migration: ${loadErrors.slice(0, 5).join("; ")}`);

  // Verify direct MOVED from old owner
  let sawMoved = false;
  try {
    await srcNode.get(`${tag}:seed:0`);
  } catch (err) {
    if (err.message.includes(`MOVED ${slot} ${dstHost}:${dstPort}`)) sawMoved = true;
  }
  assert.ok(sawMoved, `Expected old owner ${srcNode.options.port} to return MOVED ${slot} ${dstHost}:${dstPort}`);

  // Verify every seeded key, live key, and counter survived intact
  for (let i = 0; i < seedCount; i++) {
    assert.equal(await cluster.get(`${tag}:seed:${i}`), `s-${i}`);
  }
  for (const [k, v] of writtenKeys.entries()) {
    assert.equal(await cluster.get(k), v);
  }
  assert.equal(Number(await cluster.get(`${tag}:counter`)), incs);

  console.log(
    `  PASS cluster live slot migration (slot=${slot}, ${srcNode.options.port}->${dstPort}, migrated=${migratedCount}, live_writes=${writes}, live_reads=${reads}, incs=${incs}, MOVED verified, 0 errors)`
  );

  // Restore slot back to srcNode so later suites start from balanced topology
  await srcNode.cluster("SETSLOT", slot, "IMPORTING", dstId);
  await dstNode.cluster("SETSLOT", slot, "MIGRATING", srcId);
  await migrateAllKeysInSlot(dstNode, "127.0.0.1", srcNode.options.port, slot);
  for (const m of masters) {
    await m.cluster("SETSLOT", slot, "NODE", srcId);
  }
  await migrateAllKeysInSlot(dstNode, "127.0.0.1", srcNode.options.port, slot);
  await waitFor("slot restoration reflected in cluster.slots", async () => {
    const owner = await findSlotOwner(cluster, slot);
    return owner.port === srcInfo.port;
  });
}

await testStandalone();
await testCluster();
console.log("[ioredis] ALL PASSED");
