/**
 * Real SIGKILL crash recovery test for SQLiteAdapter (F12).
 * Spawns Process A with a temporary SQLite DB, inserts jobs in multiple states,
 * sends SIGKILL to Process A, then spawns Process B to reopen the DB and verify
 * recovery, lease fencing, watermark hysteresis, and persisted restart budgets.
 */
import { spawn } from 'node:child_process';
import assert from 'node:assert/strict';
import fs from 'node:fs';
import os from 'node:os';
import path from 'node:path';
import { fileURLToPath } from 'node:url';

const root = path.dirname(fileURLToPath(new URL('.', import.meta.url)));
const fixtures = path.join(root, 'tests/fixtures/workers');
const mode = process.argv[2] ?? 'orchestrate';
const tmpDir =
  mode === 'process-a' && process.env.YAVANNA_CRASH_DIR
    ? process.env.YAVANNA_CRASH_DIR
    : fs.mkdtempSync(path.join(os.tmpdir(), 'yavanna-sqlite-crash-'));
const dbPath = path.join(tmpDir, 'pool.db');
const stateFile = path.join(tmpDir, 'state.json');

if (mode === 'process-a') {
  const { SQLiteAdapter } = await import(path.join(root, 'dist/adapters/storage/sqlite/index.js'));
  const { payloadDigest } = await import(path.join(root, 'dist/index.js'));
  const store = new SQLiteAdapter({ path: dbPath, maxPending: 50, maxOutstandingBytes: 10_000_000 });
  await store.connect();

  const okPath = path.join(fixtures, 'ok.cjs');
  const okDigest = 'digest-ok';
  await store.register({
    name: 'ok-idem',
    version: '1.0.0',
    mode: 'managed',
    handlerPath: okPath,
    artifactDigest: okDigest,
    retrySafety: 'idempotent',
    timeoutMs: 5_000,
    state: 'ACTIVE',
    registeredAt: Date.now(),
  });
  await store.register({
    name: 'ok-unk',
    version: '1.0.0',
    mode: 'managed',
    handlerPath: okPath,
    artifactDigest: okDigest,
    retrySafety: 'unknown',
    timeoutMs: 5_000,
    state: 'ACTIVE',
    registeredAt: Date.now(),
  });

  const now = Date.now();
  const base = {
    namespace: 'crash-ns',
    version: '1.0.0',
    digest: okDigest,
    payloadBytes: 32,
    priority: 0,
    maxAttempts: 3,
    timeoutMs: 5_000,
  };

  // 1. Completed job (must never be re-executed)
  const cRec = await store.enqueue({
    ...base,
    worker: 'ok-idem',
    payload: { kind: 'completed' },
    payloadDigest: payloadDigest({ kind: 'completed' }),
    availableAt: now,
    retrySafety: 'idempotent',
    idempotencyKey: 'k-comp',
  });
  const cLease = await store.claim({ owner: 'procA', leaseMs: 10_000, namespace: 'crash-ns' });
  await store.markRunning(cLease);
  await store.complete(cLease, { done: true }, 16);

  // 2. Running idempotent job (short lease -> will recover to PENDING after SIGKILL)
  const rIdem = await store.enqueue({
    ...base,
    worker: 'ok-idem',
    payload: { kind: 'running-idem' },
    payloadDigest: payloadDigest({ kind: 'running-idem' }),
    availableAt: now,
    retrySafety: 'idempotent',
  });
  const rIdemLease = await store.claim({ owner: 'procA', leaseMs: 100, namespace: 'crash-ns' });
  await store.markRunning(rIdemLease);

  // 3. Running unknown-retry-safety job (short lease -> must become UNKNOWN_OUTCOME)
  const rUnk = await store.enqueue({
    ...base,
    worker: 'ok-unk',
    payload: { kind: 'running-unk' },
    payloadDigest: payloadDigest({ kind: 'running-unk' }),
    availableAt: now,
    retrySafety: 'unknown',
  });
  const rUnkLease = await store.claim({ owner: 'procA', leaseMs: 100, namespace: 'crash-ns' });
  await store.markRunning(rUnkLease);

  // 4. Running idempotent job with maxAttempts=1 exhausted -> must become DEAD_LETTER
  const rDead = await store.enqueue({
    ...base,
    worker: 'ok-idem',
    payload: { kind: 'running-dead' },
    payloadDigest: payloadDigest({ kind: 'running-dead' }),
    availableAt: now,
    maxAttempts: 1,
    retrySafety: 'idempotent',
  });
  const rDeadLease = await store.claim({ owner: 'procA', leaseMs: 100, namespace: 'crash-ns' });
  await store.markRunning(rDeadLease);

  // 5. Pending job
  const pending = await store.enqueue({
    ...base,
    worker: 'ok-idem',
    payload: { kind: 'pending' },
    payloadDigest: payloadDigest({ kind: 'pending' }),
    availableAt: now,
    retrySafety: 'idempotent',
  });

  // 6. Delayed job
  const delayed = await store.enqueue({
    ...base,
    worker: 'ok-idem',
    payload: { kind: 'delayed' },
    payloadDigest: payloadDigest({ kind: 'delayed' }),
    availableAt: now + 60_000,
    retrySafety: 'idempotent',
  });

  // 7. Persist restart budget state
  await store.saveRestartState('crash-ns', {
    globalTimestamps: [now],
    globalCooldownUntil: now + 5000,
    versions: {
      'ok-idem@1.0.0': {
        timestamps: [now, now],
        cooldownUntil: now + 5000,
        everSpawned: true,
        consecutiveStartupFailures: 0,
      },
    },
  });

  fs.writeFileSync(
    stateFile,
    JSON.stringify({
      completedId: cRec.id,
      runningIdemId: rIdem.id,
      runningIdemLease: rIdemLease,
      runningUnkId: rUnk.id,
      runningDeadId: rDead.id,
      pendingId: pending.id,
      delayedId: delayed.id,
    }),
  );

  // Signal orchestrator and hang without closing DB cleanly
  console.log('READY_FOR_KILL');
  setInterval(() => {}, 10_000);
} else {
  // Orchestrator
  const child = spawn(process.execPath, [fileURLToPath(import.meta.url), 'process-a'], {
    stdio: ['ignore', 'pipe', 'inherit'],
    env: { ...process.env, YAVANNA_CRASH_DIR: tmpDir },
  });
  await new Promise((resolve, reject) => {
    let out = '';
    const t = setTimeout(() => reject(new Error('Process A timed out')), 15_000);
    child.stdout.on('data', (chunk) => {
      out += chunk.toString();
      if (out.includes('READY_FOR_KILL')) {
        clearTimeout(t);
        resolve();
      }
    });
    child.on('exit', (code) => {
      clearTimeout(t);
      reject(new Error(`Process A exited prematurely with ${code}`));
    });
  });

  // Abrupt SIGKILL (no graceful shutdown)
  child.kill('SIGKILL');
  await new Promise((resolve) => child.once('exit', resolve));

  // Wait for short leases (100ms) to expire
  await new Promise((r) => setTimeout(r, 250));

  // Process B: reopen same SQLite DB and verify
  const saved = JSON.parse(fs.readFileSync(stateFile, 'utf8'));
  const { SQLiteAdapter } = await import(path.join(root, 'dist/adapters/storage/sqlite/index.js'));
  const { payloadDigest } = await import(path.join(root, 'dist/index.js'));
  const store = new SQLiteAdapter({ path: dbPath, maxPending: 50, maxOutstandingBytes: 10_000_000 });
  await store.connect();

  const summary = await store.recoverExpired(50);
  assert.equal(summary.recovered, 1, 'Expected 1 idempotent running job recovered');
  assert.equal(summary.unknownOutcomes, 1, 'Expected 1 unknown-safety running job -> UNKNOWN_OUTCOME');
  assert.equal(summary.deadLetters, 1, 'Expected 1 exhausted running job -> DEAD_LETTER');

  assert.equal((await store.getJob(saved.completedId)).status, 'COMPLETED');
  assert.equal((await store.getJob(saved.runningIdemId)).status, 'PENDING');
  assert.equal((await store.getJob(saved.runningUnkId)).status, 'UNKNOWN_OUTCOME');
  assert.equal((await store.getJob(saved.runningDeadId)).status, 'DEAD_LETTER');
  assert.equal((await store.getJob(saved.pendingId)).status, 'PENDING');
  assert.equal((await store.getJob(saved.delayedId)).status, 'PENDING');

  // Stale lease from dead Process A must be rejected
  const staleCommit = await store.complete(saved.runningIdemLease, { stale: true }, 16);
  assert.equal(staleCommit.committed, false, 'Stale lease must be rejected');

  // Idempotent duplicate of completed job must not re-enqueue
  const dup = await store.enqueue({
    namespace: 'crash-ns',
    worker: 'ok-idem',
    version: '1.0.0',
    digest: 'digest-ok',
    payload: { kind: 'completed' },
    payloadDigest: payloadDigest({ kind: 'completed' }),
    payloadBytes: 32,
    priority: 0,
    availableAt: Date.now(),
    maxAttempts: 3,
    timeoutMs: 5_000,
    retrySafety: 'idempotent',
    idempotencyKey: 'k-comp',
  });
  assert.equal(dup.duplicate, true);
  assert.equal(dup.id, saved.completedId);

  // Persisted restart budget survived SIGKILL
  const rb = await store.getRestartState('crash-ns');
  assert.equal(rb.versions['ok-idem@1.0.0'].timestamps.length, 2);

  // Quarantine atomic test on SQLite
  const q = await store.quarantineVersion('ok-idem', '1.0.0', {
    reason: 'post_crash_quarantine',
    pendingJobs: 'dead-letter',
  });
  assert.equal(q.quarantined, true);
  assert.equal(q.remaining, 0);
  // pending + delayed + recovered runningIdem = 3 dead-lettered
  assert.equal(q.reconciledJobs.length, 3);
  assert.equal((await store.getJob(saved.pendingId)).error.code, 'WORKER_QUARANTINED');

  // Watermark hysteresis on SQLite
  await store.setVersionState('ok-idem', '1.0.0', 'ACTIVE');
  const wm = { highWatermark: 5, lowWatermark: 2, enforce: true };
  const ids = [];
  for (let i = 0; i < 8; i += 1) {
    try {
      const r = await store.enqueue({
        namespace: 'wm-ns',
        worker: 'ok-idem',
        version: '1.0.0',
        digest: 'digest-ok',
        payload: { i },
        payloadDigest: payloadDigest({ i }),
        payloadBytes: 16,
        priority: 0,
        availableAt: Date.now(),
        maxAttempts: 1,
        timeoutMs: 1_000,
        retrySafety: 'idempotent',
        watermark: wm,
      });
      ids.push(r.id);
    } catch (e) {
      assert.equal(e.code, 'QUEUE_FULL');
      assert.equal(e.detail, 'watermark');
    }
  }
  assert.equal(ids.length, 5, 'SQLite must stop accepting at highWatermark=5');
  assert.equal(await store.getAdmissionState('wm-ns'), 'THROTTLED');
  await store.cancel(ids[0]);
  await store.cancel(ids[1]);
  assert.equal(await store.getAdmissionState('wm-ns'), 'THROTTLED'); // 3 > 2
  await store.cancel(ids[2]);
  assert.equal(await store.getAdmissionState('wm-ns'), 'OPEN'); // 2 <= 2

  await store.close();
  fs.rmSync(tmpDir, { recursive: true, force: true });
  console.log('sqlite SIGKILL crash recovery + watermark + quarantine OK');
}
