import assert from "node:assert/strict";
import Redis from "ioredis";
import { Queue, Worker, QueueEvents, FlowProducer } from "bullmq";

const STANDALONE_PORT = Number(process.env.CACHYON_STANDALONE_PORT);
assert.ok(STANDALONE_PORT > 0, "CACHYON_STANDALONE_PORT must be set");

const connOpts = {
  host: "127.0.0.1",
  port: STANDALONE_PORT,
  maxRetriesPerRequest: null,
};

const sleep = (ms) => new Promise((r) => setTimeout(r, ms));

async function main() {
  console.log("[bullmq] Starting BullMQ E2E suite...");
  const prefix = `bull-eco-${Date.now()}`;
  const queueName = "orders";
  const flowParentQueueName = "flow-parent";
  const flowChildQueueName = "flow-child";

  const sharedConn = new Redis(connOpts);
  const queue = new Queue(queueName, { connection: connOpts, prefix });
  const queueEvents = new QueueEvents(queueName, { connection: connOpts, prefix });

  // Track concurrency & progress & attempts across all job types
  let activeConcurrent = 0;
  let peakConcurrent = 0;
  const attemptCounts = new Map();
  const progressEvents = [];

  queueEvents.on("progress", ({ jobId, data }) => {
    progressEvents.push({ jobId, data });
  });

  const worker = new Worker(
    queueName,
    async (job) => {
      if (job.name === "concurrent") {
        activeConcurrent++;
        if (activeConcurrent > peakConcurrent) peakConcurrent = activeConcurrent;
        await sleep(80);
        activeConcurrent--;
        return { idx: job.data.idx, doubled: job.data.idx * 2 };
      }
      if (job.name === "delayed") {
        return { ranAt: Date.now(), tag: job.data.tag };
      }
      if (job.name === "retry") {
        const count = (attemptCounts.get(job.id) ?? 0) + 1;
        attemptCounts.set(job.id, count);
        if (count < 3) {
          throw new Error(`transient failure #${count}`);
        }
        return { succeededOnAttempt: count };
      }
      if (job.name === "progress") {
        await job.updateProgress(25);
        await sleep(20);
        await job.updateProgress(60);
        await sleep(20);
        await job.updateProgress(100);
        return { done: true };
      }
      throw new Error(`Unknown job name: ${job.name}`);
    },
    { connection: connOpts, prefix, concurrency: 5 }
  );

  await Promise.all([queueEvents.waitUntilReady(), worker.waitUntilReady()]);

  // 1. Concurrent jobs
  const jobs = await Promise.all(
    Array.from({ length: 15 }, (_, idx) => queue.add("concurrent", { idx }))
  );
  const results = await Promise.all(jobs.map((j) => j.waitUntilFinished(queueEvents, 15000)));
  for (let i = 0; i < 15; i++) {
    assert.deepEqual(results[i], { idx: i, doubled: i * 2 });
  }
  assert.ok(peakConcurrent >= 2, `Expected concurrent execution (>=2), got peak=${peakConcurrent}`);
  console.log(`  PASS concurrent jobs (15 jobs, peak concurrency=${peakConcurrent})`);

  // 2. Delayed ZSet job
  const scheduledAt = Date.now();
  const delayMs = 350;
  const delayedJob = await queue.add("delayed", { tag: "late" }, { delay: delayMs });
  const initialState = await delayedJob.getState();
  assert.equal(initialState, "delayed", `Expected delayed state initially, got ${initialState}`);
  const delayedRes = await delayedJob.waitUntilFinished(queueEvents, 15000);
  const elapsed = delayedRes.ranAt - scheduledAt;
  assert.equal(delayedRes.tag, "late");
  assert.ok(elapsed >= delayMs - 50, `Delayed job ran too early: ${elapsed}ms < ${delayMs}ms`);
  console.log(`  PASS delayed ZSet job (delay=${delayMs}ms, actual=${elapsed}ms)`);

  // 3. Retries & backoff
  const retryJob = await queue.add(
    "retry",
    { id: "r1" },
    { attempts: 3, backoff: { type: "fixed", delay: 150 } }
  );
  const retryStart = Date.now();
  const retryRes = await retryJob.waitUntilFinished(queueEvents, 15000);
  const retryElapsed = Date.now() - retryStart;
  assert.deepEqual(retryRes, { succeededOnAttempt: 3 });
  assert.ok(retryElapsed >= 250, `Expected fixed backoff elapsed >= 250ms, got ${retryElapsed}ms`);
  console.log(`  PASS retries/backoff (3 attempts, elapsed=${retryElapsed}ms)`);

  // 4. Job progress updates via QueueEvents
  const progJob = await queue.add("progress", { step: "all" });
  const progRes = await progJob.waitUntilFinished(queueEvents, 15000);
  assert.deepEqual(progRes, { done: true });
  const progVals = progressEvents.filter((e) => e.jobId === progJob.id).map((e) => e.data);
  assert.deepEqual(progVals, [25, 60, 100], `Unexpected progress events: ${JSON.stringify(progVals)}`);
  console.log(`  PASS job progress events (${JSON.stringify(progVals)})`);

  // 5. Parent-child flows via FlowProducer
  const flowProducer = new FlowProducer({ connection: connOpts, prefix });
  const parentEvents = new QueueEvents(flowParentQueueName, { connection: connOpts, prefix });
  const childOrder = [];

  const childWorker = new Worker(
    flowChildQueueName,
    async (job) => {
      await sleep(30 * job.data.n);
      childOrder.push(job.data.n);
      return job.data.n * 10;
    },
    { connection: connOpts, prefix, concurrency: 3 }
  );

  const parentWorker = new Worker(
    flowParentQueueName,
    async (job) => {
      const childrenValues = await job.getChildrenValues();
      const values = Object.values(childrenValues).sort((a, b) => a - b);
      const sum = values.reduce((a, b) => a + b, 0);
      return { childrenCount: values.length, values, sum, orderSeen: [...childOrder] };
    },
    { connection: connOpts, prefix, concurrency: 1 }
  );

  await Promise.all([
    parentEvents.waitUntilReady(),
    childWorker.waitUntilReady(),
    parentWorker.waitUntilReady(),
  ]);

  const flow = await flowProducer.add({
    name: "aggregate",
    queueName: flowParentQueueName,
    data: { root: true },
    children: [
      { name: "part", queueName: flowChildQueueName, data: { n: 1 } },
      { name: "part", queueName: flowChildQueueName, data: { n: 2 } },
      { name: "part", queueName: flowChildQueueName, data: { n: 3 } },
    ],
  });
  const parentRes = await flow.job.waitUntilFinished(parentEvents, 15000);
  assert.equal(parentRes.childrenCount, 3);
  assert.deepEqual(parentRes.values, [10, 20, 30]);
  assert.equal(parentRes.sum, 60);
  assert.equal(parentRes.orderSeen.length, 3);
  console.log(`  PASS FlowProducer parent-child flow (sum=${parentRes.sum}, children=${JSON.stringify(parentRes.values)})`);

  // Graceful close of all BullMQ resources
  await Promise.all([
    parentWorker.close(),
    childWorker.close(),
    worker.close(),
  ]);
  await Promise.all([
    parentEvents.close(),
    queueEvents.close(),
    flowProducer.close(),
    queue.close(),
  ]);
  await sharedConn.quit();
  console.log("[bullmq] ALL PASSED");
}

main().catch((err) => {
  console.error("[bullmq] FAILED:", err);
  process.exit(1);
});
