import assert from 'node:assert/strict';
import { spawn } from 'node:child_process';
import fs from 'node:fs/promises';
import net from 'node:net';
import os from 'node:os';
import path from 'node:path';
import { createRequire } from 'node:module';
import { AdaptiveWorkerPool } from '../dist/index.js';
import { RedisAdapter } from '../dist/adapters/storage/redis/index.js';

const require = createRequire(import.meta.url);
const { createClient } = require('/apps/yavanna-stress-lab/node_modules/redis');

async function freePort() {
  return await new Promise((resolve, reject) => {
    const s = net.createServer();
    s.listen(0, '127.0.0.1', () => {
      const addr = s.address();
      s.close(() => resolve(addr.port));
    });
    s.on('error', reject);
  });
}

async function waitForRedis(port, timeoutMs = 5000) {
  const deadline = Date.now() + timeoutMs;
  while (Date.now() < deadline) {
    const c = createClient({ url: `redis://127.0.0.1:${port}`, socket: { reconnectStrategy: false } });
    c.on('error', () => {});
    try {
      await c.connect();
      const pong = await c.ping();
      await c.quit();
      if (pong === 'PONG') return;
    } catch {
      await c.disconnect().catch(() => {});
    }
    await new Promise((r) => setTimeout(r, 100));
  }
  throw new Error(`Redis on port ${port} did not start`);
}

function startRedis(port, dir) {
  return spawn(
    'redis-server',
    ['--port', String(port), '--bind', '127.0.0.1', '--dir', dir, '--appendonly', 'yes', '--save', '', '--loglevel', 'warning'],
    { stdio: 'ignore' },
  );
}

const tmp = await fs.mkdtemp(path.join(os.tmpdir(), 'yav-rchaos-'));
const port = await freePort();
const url = `redis://127.0.0.1:${port}`;
const handlerPath = path.join(tmp, 'slow.mjs');
await fs.writeFile(
  handlerPath,
  `export default async (p) => { await new Promise(r => setTimeout(r, p.ms || 200)); return { id: p.id, pid: process.pid }; };`,
);

let redis = startRedis(port, tmp);
try {
  await waitForRedis(port);

  // 1. SIGKILL of node A during multi-node processing -> node B recovers & completes, stale token rejected
  const workerScript = path.join(tmp, 'nodeA.mjs');
  await fs.writeFile(
    workerScript,
    `
    import { createRequire } from 'node:module';
    import { AdaptiveWorkerPool } from '/apps/yavanna/dist/index.js';
    import { RedisAdapter } from '/apps/yavanna/dist/adapters/storage/redis/index.js';
    const req = createRequire(import.meta.url);
    const { createClient } = req('/apps/yavanna-stress-lab/node_modules/redis');
    const client = createClient({ url: ${JSON.stringify(url)} });
    client.on('error', () => {});
    await client.connect();
    const store = new RedisAdapter({ client, keyPrefix: 'chaos1' });
    const pool = new AdaptiveWorkerPool({
      storage: store,
      authorizedRoots: [${JSON.stringify(tmp)}],
      queue: { leaseMs: 400, renewIntervalMs: 120 },
      retry: { maxAttempts: 3, requireSafeRetry: false },
      execution: { maxWorkers: 1, minWorkers: 1 },
    });
    await pool.start();
    await pool.register({ name: 'slow', version: '1.0.0', handler: ${JSON.stringify(handlerPath)} });
    const r = await pool.submit({ worker: 'slow', payload: { id: 'j-kill', ms: 1500 }, retrySafe: true });
    console.log('SUBMITTED:' + r.id);
    // Wait briefly so nodeA claims it, then hang until SIGKILL
    await new Promise(() => {});
    `,
  );

  const nodeA = spawn(process.execPath, [workerScript], { stdio: ['ignore', 'pipe', 'pipe'] });
  const jobId = await new Promise((resolve, reject) => {
    let out = '';
    nodeA.stdout.on('data', (d) => {
      out += d.toString();
      const m = out.match(/SUBMITTED:(\S+)/);
      if (m) resolve(m[1]);
    });
    nodeA.stderr.on('data', (d) => { out += d.toString(); });
    nodeA.on('exit', (code) => reject(new Error(`nodeA exited early (${code}): ${out}`)));
  });

  // Let nodeA claim and start executing
  await new Promise((r) => setTimeout(r, 250));
  nodeA.kill('SIGKILL');
  await new Promise((r) => nodeA.once('exit', r));

  // Verify stale token rejection directly via RedisAdapter + nodeB recovery
  const cB = createClient({ url });
  cB.on('error', () => {});
  await cB.connect();
  const storeB = new RedisAdapter({ client: cB, keyPrefix: 'chaos1' });
  await storeB.connect();
  const staleRes = await storeB.complete(
    {
      jobId,
      namespace: 'default',
      worker: 'slow',
      version: '1.0.0',
      digest: 'dead',
      payload: {},
      leaseOwner: 'dead-node',
      leaseToken: 'stale-token',
      generation: 0,
      attempt: 1,
      timeoutMs: 1000,
      expiresAt: 0,
    },
    { fake: true },
    12,
  );
  assert.equal(staleRes.committed, false, 'stale token commit must be rejected');

  const poolB = new AdaptiveWorkerPool({
    storage: storeB,
    authorizedRoots: [tmp],
    queue: { leaseMs: 600, renewIntervalMs: 150 },
    retry: { maxAttempts: 3, requireSafeRetry: false },
    execution: { maxWorkers: 1, minWorkers: 1 },
  });
  await poolB.start();
  await poolB.register({ name: 'slow', version: '1.0.0', handler: handlerPath });
  const finalJob = await poolB.jobs.wait(jobId, { timeoutMs: 8000 });
  assert.ok(
    finalJob.status === 'COMPLETED' || finalJob.status === 'UNKNOWN_OUTCOME',
    `expected recovered job COMPLETED or UNKNOWN_OUTCOME, got ${finalJob.status}`,
  );
  console.log(`SIGKILL multi-node recovery OK: status=${finalJob.status}`);

  // 2. Shared restart budget persistence & contention
  await storeB.saveRestartState('default', {
    versions: { 'w@1.0.0': { restarts: [Date.now(), Date.now()], startupFailures: 1, quarantined: false } },
    globalSpawns: [Date.now()],
  });
  const loaded = await storeB.getRestartState('default');
  assert.equal(loaded.versions['w@1.0.0'].restarts.length, 2);
  console.log('Shared restart budget OK');

  // 3. Redis unavailability & reconnection during processing
  const rBefore = await poolB.submit({ worker: 'slow', payload: { id: 'j-recon', ms: 100 }, retrySafe: true });
  redis.kill('SIGTERM');
  await new Promise((r) => redis.once('exit', r));
  await new Promise((r) => setTimeout(r, 1200));
  const degradedStatus = await poolB.status();
  assert.equal(degradedStatus.health, 'DEGRADED', `expected DEGRADED when Redis down, got ${degradedStatus.health}`);
  // New submit must fail closed
  await assert.rejects(() => poolB.submit({ worker: 'slow', payload: { id: 'j-fail', ms: 50 } }));

  // Restart Redis and wait for automatic reconnect + recovery
  redis = startRedis(port, tmp);
  await waitForRedis(port);
  const recDeadline = Date.now() + 8000;
  while (Date.now() < recDeadline) {
    const st = await poolB.status();
    if (st.health === 'HEALTHY') break;
    await new Promise((r) => setTimeout(r, 250));
  }
  assert.equal((await poolB.status()).health, 'HEALTHY', 'expected HEALTHY after Redis reconnect');
  const rAfter = await poolB.submit({ worker: 'slow', payload: { id: 'j-after', ms: 50 }, retrySafe: true });
  const doneAfter = await poolB.jobs.wait(rAfter.id, { timeoutMs: 5000 });
  assert.equal(doneAfter.status, 'COMPLETED');
  console.log(`Redis outage & reconnect OK: before=${rBefore.id} after=${doneAfter.status}`);

  await poolB.close({ mode: 'abort', timeoutMs: 1000 });
  await cB.quit().catch(() => {});
} finally {
  try {
    redis.kill('SIGKILL');
  } catch {
    // ignore
  }
  await fs.rm(tmp, { recursive: true, force: true });
}
