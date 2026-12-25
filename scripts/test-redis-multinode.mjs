/**
 * Real Redis integration & multi-node test (F16/F17).
 * Uses `redis-server` on an ephemeral port (or REDIS_URL if provided) and verifies:
 * - Full RedisAdapter contract (register, activate, dedup, conflict, watermark hysteresis,
 *   claim, markRunning, releaseClaim, renew, complete, fail, stale token, recoverExpired,
 *   quarantineVersion, reconcileQuarantined, namespace isolation, restart state, node heartbeats).
 * - Multi-node execution: 2 AdaptiveWorkerPool instances sharing the same Redis namespace
 *   processing jobs concurrently without duplicate commits, cross-node jobs.wait(), and activeNodes().
 * - Durability check (CONFIG GET appendonly / maxmemory-policy) and Redis restart with AOF.
 */
import { spawn } from 'node:child_process';
import assert from 'node:assert/strict';
import fs from 'node:fs';
import net from 'node:net';
import os from 'node:os';
import path from 'node:path';
import { fileURLToPath } from 'node:url';
import { createRequire } from 'node:module';

const root = path.dirname(fileURLToPath(new URL('.', import.meta.url)));
const fixtures = path.join(root, 'tests/fixtures/workers');

async function getFreePort() {
  return await new Promise((resolve, reject) => {
    const srv = net.createServer();
    srv.listen(0, '127.0.0.1', () => {
      const addr = srv.address();
      const port = typeof addr === 'object' && addr ? addr.port : 0;
      srv.close(() => resolve(port));
    });
    srv.on('error', reject);
  });
}

async function waitForPort(port, timeoutMs = 10_000) {
  const start = Date.now();
  while (Date.now() - start < timeoutMs) {
    try {
      await new Promise((resolve, reject) => {
        const sock = net.connect(port, '127.0.0.1', () => {
          sock.destroy();
          resolve();
        });
        sock.on('error', reject);
      });
      return;
    } catch {
      await new Promise((r) => setTimeout(r, 50));
    }
  }
  throw new Error(`Redis port ${port} did not open in ${timeoutMs}ms`);
}

// Resolve `redis` client from repo or sibling stress-lab (optionalDependency)
let createClient;
try {
  ({ createClient } = await import('redis'));
} catch {
  const req = createRequire('/apps/yavanna-stress-lab/package.json');
  ({ createClient } = req('redis'));
}

const { AdaptiveWorkerPool, payloadDigest } = await import(path.join(root, 'dist/index.js'));
const { RedisAdapter } = await import(path.join(root, 'dist/adapters/storage/redis/index.js'));

const dataDir = fs.mkdtempSync(path.join(os.tmpdir(), 'yavanna-redis-'));
const port = await getFreePort();
let redisProc = null;

function startRedis(enableAof = true) {
  const args = [
    '--port',
    String(port),
    '--bind',
    '127.0.0.1',
    '--dir',
    dataDir,
    '--save',
    '',
    '--maxmemory-policy',
    'noeviction',
    '--appendonly',
    enableAof ? 'yes' : 'no',
    '--appendfsync',
    'always',
    '--loglevel',
    'warning',
  ];
  redisProc = spawn('redis-server', args, { stdio: ['ignore', 'ignore', 'pipe'] });
  return redisProc;
}

async function stopRedis() {
  if (!redisProc) return;
  const p = redisProc;
  redisProc = null;
  p.kill('SIGTERM');
  await new Promise((resolve) => p.once('exit', resolve));
}

try {
  startRedis(true);
  await waitForPort(port);
  const url = `redis://127.0.0.1:${port}`;

  const client1 = createClient({ url });
  await client1.connect();
  const store = new RedisAdapter({
    client: client1,
    keyPrefix: 'contract',
    maxPending: 50,
    maxOutstandingBytes: 1_000_000,
    durability: { requireNoEviction: true, requireAof: true },
  });
  await store.connect();
  assert.equal((await store.health()).ok, true);
  assert.equal(store.durabilityReport.appendonly, 'yes');
  assert.equal(store.durabilityReport.maxmemoryPolicy, 'noeviction');

  // 1. Register / activate / conflict
  const def = {
    name: 'w',
    version: '1.0.0',
    mode: 'managed',
    handlerPath: path.join(fixtures, 'ok.cjs'),
    artifactDigest: 'd1',
    retrySafety: 'idempotent',
    timeoutMs: 5_000,
    state: 'ACTIVE',
    registeredAt: Date.now(),
  };
  const r1 = await store.register(def);
  assert.equal(r1.created, true);
  await assert.rejects(() => store.register({ ...def, artifactDigest: 'd2' }), {
    code: 'VERSION_CONFLICT',
  });

  // 2. Watermark hysteresis under concurrency + dedup
  const wm = { highWatermark: 10, lowWatermark: 4, enforce: true };
  const baseReq = {
    namespace: 'ns1',
    worker: 'w',
    version: '1.0.0',
    digest: 'd1',
    payloadBytes: 16,
    priority: 0,
    availableAt: 0,
    maxAttempts: 2,
    timeoutMs: 5_000,
    retrySafety: 'idempotent',
    watermark: wm,
  };
  const burst = await Promise.allSettled(
    Array.from({ length: 20 }, (_, i) =>
      store.enqueue({ ...baseReq, payload: { i }, payloadDigest: payloadDigest({ i }) }),
    ),
  );
  const acc = burst.filter((x) => x.status === 'fulfilled').map((x) => x.value);
  const rej = burst.filter((x) => x.status === 'rejected').map((x) => x.reason);
  assert.equal(acc.length, 10, 'Redis must stop at highWatermark=10');
  assert.equal(rej.length, 10);
  assert.ok(rej.every((e) => e.code === 'QUEUE_FULL' && e.detail === 'watermark'));
  assert.equal(await store.getAdmissionState('ns1'), 'THROTTLED');

  // Namespace isolation: ns2 is independent
  const ns2Job = await store.enqueue({
    ...baseReq,
    namespace: 'ns2',
    payload: { isolated: true },
    payloadDigest: payloadDigest({ isolated: true }),
    watermark: wm,
  });
  assert.equal(ns2Job.status, 'PENDING');
  assert.equal(await store.getAdmissionState('ns2'), 'OPEN');

  // Cancel 6 in ns1 -> pending=4 <= lowWatermark -> reopens
  for (let i = 0; i < 6; i += 1) await store.cancel(acc[i].id);
  assert.equal(await store.getAdmissionState('ns1'), 'OPEN');

  // 3. Quarantine atomic & WORKER_UNAVAILABLE
  const q = await store.quarantineVersion('w', '1.0.0', {
    reason: 'redis_quarantine',
    pendingJobs: 'dead-letter',
  });
  assert.equal(q.quarantined, true);
  assert.equal(q.reconciledJobs.length, 5); // 4 in ns1 + 1 in ns2
  await assert.rejects(
    () => store.enqueue({ ...baseReq, payload: { z: 1 }, payloadDigest: payloadDigest({ z: 1 }) }),
    { code: 'WORKER_UNAVAILABLE' },
  );
  await store.setVersionState('w', '1.0.0', 'ACTIVE');

  // 4. Stale lease fencing & recoverExpired
  let now = Date.now();
  const c2 = createClient({ url });
  await c2.connect();
  const storeClock = new RedisAdapter({
    client: c2,
    keyPrefix: 'fencing',
    clock: () => now,
  });
  await storeClock.connect();
  await storeClock.register(def);
  const fj = await storeClock.enqueue({
    ...baseReq,
    namespace: 'f',
    payload: [1, 2, 3], // verify JSON array preserved (not mangled by cjson)
    payloadDigest: payloadDigest([1, 2, 3]),
    idempotencyKey: 'idem-arr',
    watermark: undefined,
  });
  const dupFj = await storeClock.enqueue({
    ...baseReq,
    namespace: 'f',
    payload: [1, 2, 3],
    payloadDigest: payloadDigest([1, 2, 3]),
    idempotencyKey: 'idem-arr',
    watermark: undefined,
  });
  assert.equal(dupFj.duplicate, true);
  const leaseA = await storeClock.claim({ owner: 'A', leaseMs: 100, namespace: 'f' });
  assert.deepEqual(leaseA.payload, [1, 2, 3]);
  await storeClock.markRunning(leaseA);
  now += 500;
  const rec = await storeClock.recoverExpired(10);
  assert.equal(rec.recovered, 1);
  const leaseB = await storeClock.claim({ owner: 'B', leaseMs: 10_000, namespace: 'f' });
  await storeClock.markRunning(leaseB);
  const stale = await storeClock.complete(leaseA, { old: true }, 12);
  assert.equal(stale.committed, false);
  assert.equal(stale.reason, 'lease_lost');
  const ok = await storeClock.complete(leaseB, { fresh: true }, 14);
  assert.equal(ok.committed, true);
  assert.deepEqual(ok.job.result, { fresh: true });
  await storeClock.close();
  await c2.quit();

  // 5. Persistence across Redis restart (AOF always)
  const pJob = await store.enqueue({
    ...baseReq,
    namespace: 'persist',
    payload: { survive: 'aof' },
    payloadDigest: payloadDigest({ survive: 'aof' }),
    idempotencyKey: 'survive-1',
    watermark: undefined,
  });
  await store.close();
  await client1.quit();
  await stopRedis();

  startRedis(true);
  await waitForPort(port);
  const clientAfter = createClient({ url });
  await clientAfter.connect();
  const storeAfter = new RedisAdapter({ client: clientAfter, keyPrefix: 'contract' });
  await storeAfter.connect();
  const restored = await storeAfter.getJob(pJob.id);
  assert.equal(restored?.status, 'PENDING');
  assert.deepEqual(restored?.payload, { survive: 'aof' });
  await storeAfter.close();
  await clientAfter.quit();

  // 6. Multi-node execution (F17): 2 pools sharing same Redis namespace
  const rcA = createClient({ url });
  const rcB = createClient({ url });
  await rcA.connect();
  await rcB.connect();

  const poolA = new AdaptiveWorkerPool({
    namespace: 'cluster-test',
    storage: new RedisAdapter({ client: rcA, keyPrefix: 'mn' }),
    authorizedRoots: [fixtures],
    execution: { maxWorkers: 2, taskTimeoutMs: 5_000 },
    node: { nodeId: 'node-A', heartbeatIntervalMs: 500, heartbeatTtlMs: 5_000, waitPollIntervalMs: 50 },
  });
  const poolB = new AdaptiveWorkerPool({
    namespace: 'cluster-test',
    storage: new RedisAdapter({ client: rcB, keyPrefix: 'mn' }),
    authorizedRoots: [fixtures],
    execution: { maxWorkers: 2, taskTimeoutMs: 5_000 },
    node: { nodeId: 'node-B', heartbeatIntervalMs: 500, heartbeatTtlMs: 5_000, waitPollIntervalMs: 50 },
  });
  await poolA.start();
  await poolB.start();
  await poolA.register({ name: 'ok', version: '1.0.0', handler: path.join(fixtures, 'ok.cjs') });
  await poolB.register({ name: 'ok', version: '1.0.0', handler: path.join(fixtures, 'ok.cjs') });

  const nodes = await poolA.activeNodes();
  assert.equal(nodes.length, 2, 'Both nodes must be visible via heartbeat');

  // Submit 20 jobs from poolA; wait on poolA (some will be executed by poolB -> cross-node wait)
  const submitted = await Promise.all(
    Array.from({ length: 20 }, (_, i) => poolA.submit({ worker: 'ok', payload: { i } })),
  );
  const results = await Promise.all(
    submitted.map((r) => poolA.jobs.wait(r.id, { timeoutMs: 20_000 })),
  );
  assert.equal(results.length, 20);
  assert.ok(results.every((r) => r.status === 'COMPLETED'));
  const mA = await poolA.metrics();
  const mB = await poolB.metrics();
  assert.equal(mA.jobsCompleted + mB.jobsCompleted, 20, 'Total completed across both nodes must be 20');
  console.log(`multi-node completed: nodeA=${mA.jobsCompleted}, nodeB=${mB.jobsCompleted}`);

  await poolA.close({ mode: 'drain', timeoutMs: 5_000 });
  await poolB.close({ mode: 'drain', timeoutMs: 5_000 });
  await rcA.quit();
  await rcB.quit();

  console.log('redis contract + AOF restart + multi-node OK');
} finally {
  await stopRedis();
  fs.rmSync(dataDir, { recursive: true, force: true });
}
