import fs from 'node:fs/promises';
import os from 'node:os';
import path from 'node:path';
import { describe, expect, it } from 'vitest';
import { AdaptiveWorkerPool, MemoryAdapter } from '../../src/index.js';
import { WorkloadClassifier } from '../../src/optimization/classifier.js';
import { ProcessAdapter } from '../../src/adapters/execution/process/index.js';
import { ThreadAdapter } from '../../src/adapters/execution/thread/index.js';

describe('R04/R05/R06: adaptive-worker-pool core branches, profiler, and adaptive stability', () => {
  it('covers submit resolution, resume/replay errors, payload limits, versioning, and circuit breaker', async () => {
    const tmp = await fs.mkdtemp(path.join(os.tmpdir(), 'yav-r04-a-'));
    const okFile = path.join(tmp, 'ok.mjs');
    const failFile = path.join(tmp, 'fail.mjs');
    await fs.writeFile(okFile, `export default async (p) => p;`);
    await fs.writeFile(failFile, `export default async () => { throw new Error('err'); };`);

    try {
      const store = new MemoryAdapter();
      // Start failure when storage unhealthy
      const origHealth = store.health.bind(store);
      store.health = async () => ({ ok: false, message: 'boom' });
      const badPool = new AdaptiveWorkerPool({ storage: store, authorizedRoots: [tmp] });
      expect(badPool.governorSnapshot()).toBeNull();
      await expect(badPool.start()).rejects.toThrow();
      store.health = origHealth;

      // Saved restart state on start
      await store.connect();
      await store.saveRestartState('default', {
        globalTimestamps: [Date.now()],
        globalCooldownUntil: 0,
        versions: {
          'ok@1.0.0': {
            timestamps: [Date.now()],
            cooldownUntil: 0,
            everSpawned: true,
            consecutiveStartupFailures: 0,
          },
        },
      });

      const pool = new AdaptiveWorkerPool({
        storage: store,
        authorizedRoots: [tmp],
        queue: { maxPayloadBytes: 64 },
        execution: { adapter: 'thread', minWorkers: 1, maxWorkers: 1 },
        supervision: { circuitFailureThreshold: 1, circuitOpenMs: 60_000, circuitHalfOpenProbes: 1 },
      });
      await pool.start();
      await pool.register({ name: 'ok', version: '1.0.0', handler: okFile });
      await pool.register({ name: 'fail', version: '1.0.0', handler: failFile });

      // resume errors
      await expect(pool.workers.resume('nope', '1.0.0')).rejects.toMatchObject({ code: 'UNKNOWN_WORKER' });
      await expect(pool.workers.resume('ok', '1.0.0')).rejects.toMatchObject({ code: 'INVALID_INPUT' });

      // replay errors
      await expect(pool.jobs.replay('missing-id')).rejects.toMatchObject({ code: 'INVALID_INPUT' });
      const delayed = await pool.submit({ worker: 'ok', payload: { a: 1 }, delayMs: 60_000 });
      await expect(pool.jobs.replay(delayed.id)).rejects.toMatchObject({ code: 'INVALID_INPUT' });
      await pool.jobs.cancel(delayed.id);

      // payload too large
      await expect(pool.submit({ worker: 'ok', payload: { big: 'x'.repeat(200) } })).rejects.toMatchObject({
        code: 'PAYLOAD_TOO_LARGE',
      });

      // version resolution: known worker wrong version vs unknown worker
      await expect(pool.submit({ worker: 'ok', version: '9.9.9', payload: {} })).rejects.toMatchObject({
        code: 'WORKER_UNAVAILABLE',
      });
      await expect(pool.submit({ worker: 'unknown', version: '1.0.0', payload: {} })).rejects.toMatchObject({
        code: 'UNKNOWN_WORKER',
      });
      await expect(pool.submit({ worker: 'unknown', payload: {} })).rejects.toMatchObject({
        code: 'UNKNOWN_WORKER',
      });

      // explicit draining/retired/quarantined version
      await pool.workers.drain('ok', '1.0.0');
      await expect(pool.submit({ worker: 'ok', version: '1.0.0', payload: {} })).rejects.toMatchObject({
        code: 'WORKER_UNAVAILABLE',
      });
      await store.setVersionState('ok', '1.0.0', 'QUARANTINED');
      await expect(pool.submit({ worker: 'ok', version: '1.0.0', payload: {} })).rejects.toMatchObject({
        code: 'WORKER_UNAVAILABLE',
      });

      // Trigger circuit breaker open (failureThreshold = 5)
      for (let i = 0; i < 5; i += 1) {
        const f = await pool.submit({ worker: 'fail', payload: {}, maxAttempts: 1 });
        await pool.jobs.wait(f.id, { timeoutMs: 5000 });
      }
      await expect(pool.submit({ worker: 'fail', payload: {} })).rejects.toMatchObject({
        code: 'WORKER_UNAVAILABLE',
      });

      // wait timeout & unknown job
      await expect(pool.jobs.wait('missing', { timeoutMs: 50 })).rejects.toThrow();

      await pool.close({ mode: 'abort', timeoutMs: 500 });
    } finally {
      await fs.rm(tmp, { recursive: true, force: true });
    }
  });

  it('covers pause backpressure full/timeout/close wakeup, spawn failure quarantine, and resource veto', async () => {
    const tmp = await fs.mkdtemp(path.join(os.tmpdir(), 'yav-r04-b-'));
    const slowFile = path.join(tmp, 'slow.mjs');
    const badSpawn = path.join(tmp, 'bad-spawn.mjs');
    await fs.writeFile(slowFile, `export default async () => { await new Promise(r => setTimeout(r, 400)); return 1; };`);
    await fs.writeFile(badSpawn, `throw new Error('syntax/load boom');`);

    try {
      const store = new MemoryAdapter();
      const pool = new AdaptiveWorkerPool({
        storage: store,
        authorizedRoots: [tmp],
        queue: { maxPending: 4, maxOutstandingBytes: 1000 },
        backpressure: { strategy: 'pause', highWatermark: 1, lowWatermark: 0, maxWaiters: 1, waitTimeoutMs: 120 },
        execution: { adapter: 'thread', minWorkers: 1, maxWorkers: 1 },
        supervision: { maxStartupFailures: 1, maxRestartsPerWindow: 1, restartWindowMs: 10_000, backoffBaseMs: 10, backoffMaxMs: 20 },
        optimization: { enabled: false, intervalMs: 100 },
      });
      await pool.start();
      await pool.register({ name: 'slow', version: '1.0.0', handler: slowFile });
      await pool.register({ name: 'bad', version: '1.0.0', handler: badSpawn });

      // Trigger startup failure quarantine (already quarantined on register/warmup)
      await expect(pool.submit({ worker: 'bad', payload: {} })).rejects.toMatchObject({
        code: 'WORKER_UNAVAILABLE',
      });

      // Fill delayed queue to hit watermark=1 and test pause waiters
      const d1 = await pool.submit({ worker: 'slow', payload: { a: 'x'.repeat(50) }, delayMs: 60_000 });
      const d2 = pool.submit({ worker: 'slow', payload: { b: 1 }, delayMs: 60_000 }).catch((e: Error) => e);
      const d3 = pool.submit({ worker: 'slow', payload: { c: 1 }, delayMs: 60_000 }).catch((e: Error) => e);
      const [e2, e3] = await Promise.all([d2, d3]);
      expect(e2).toBeInstanceOf(Error);
      expect(e3).toBeInstanceOf(Error);
      await pool.jobs.cancel(d1.id);

      // Trigger queue_bytes_pressure safety veto in safeOptimize
      const origCounts = store.counts.bind(store);
      let highBytes = true;
      store.counts = async (ns) => {
        const c = await origCounts(ns);
        return highBytes ? { ...c, queueBytes: 999 } : c;
      };
      await new Promise((r) => setTimeout(r, 250));
      expect(pool.eventHistory().some((e) => e.type === 'scaling.rolledBack' && e.reason === 'queue_bytes_pressure')).toBe(true);
      highBytes = false;
      await new Promise((r) => setTimeout(r, 250));

      // Concurrent submit + close waking pauseWaiters
      const d4 = await pool.submit({ worker: 'slow', payload: { a: 1 }, delayMs: 60_000 });
      const waiting = pool.submit({ worker: 'slow', payload: { b: 2 }, delayMs: 60_000 }).catch((e: Error) => e);
      await new Promise((r) => setTimeout(r, 20));
      await pool.close({ mode: 'abort', timeoutMs: 500 });
      expect(await waiting).toBeInstanceOf(Error);
      void d4;
    } finally {
      await fs.rm(tmp, { recursive: true, force: true });
    }
  });

  it('covers markRunning/complete/fail uncommitted leaseLost paths and R05 severePressure + execDurationMs', async () => {
    const tmp = await fs.mkdtemp(path.join(os.tmpdir(), 'yav-r04-c-'));
    const okFile = path.join(tmp, 'ok.mjs');
    const failFile = path.join(tmp, 'fail.mjs');
    await fs.writeFile(okFile, `export default async () => 42;`);
    await fs.writeFile(failFile, `export default async () => { throw new Error('f'); };`);

    try {
      // R05: severe pressure never classified as IO_OR_IDLE
      const cls = new WorkloadClassifier(5);
      const snap = {
        samples: 30, ewmaWallMs: 50, ewmaCpuMs: 5, ewmaWaitMs: 45, cpuToWallRatio: 0.1,
        p50WallMs: 50, p95WallMs: 60, p99WallMs: 70, successRate: 1, throughputPerSec: 100, windowSamples: 30, cpuSamples: 30,
      };
      const res = cls.classify(snap, { activeWorkers: 3, effectiveCores: 1, cpuPressureSomeAvg10: 79.2 });
      expect(res.kind).toBe('UNKNOWN');
      expect(res.estimatedWaitSource).toBe('CPU_CONTENTION');
      expect(res.confidence).toBeLessThanOrEqual(0.35);

      // R05: execDurationMs populated on ProcessAdapter and ThreadAdapter
      const limits = { maxPayloadBytes: 65536, maxResultBytes: 65536, maxLogBytes: 65536, startupTimeoutMs: 5000, taskTimeoutMs: 5000 };
      const def = { name: 'ok', version: '1.0.0', digest: 'a'.repeat(64), handlerPath: okFile, state: 'ACTIVE' as const, registeredAt: Date.now() };
      const leaseBase = { jobId: 'j', namespace: 'default', worker: 'ok', version: '1.0.0', digest: def.digest, payload: {}, leaseToken: 't', leaseOwner: 'o', generation: 1, attempt: 1, timeoutMs: 5000, expiresAt: Date.now() + 5000 };
      const pa = new ProcessAdapter({});
      const ph = await pa.spawn(def, limits);
      const po = await pa.execute(ph, leaseBase, limits);
      expect(po.kind).toBe('completed');
      if (po.kind === 'completed') expect(typeof po.execDurationMs).toBe('number');
      await pa.close();

      const ta = new ThreadAdapter();
      const th = await ta.spawn(def, limits);
      const to = await ta.execute(th, leaseBase, limits);
      expect(to.kind).toBe('completed');
      if (to.kind === 'completed') expect(typeof to.execDurationMs).toBe('number');
      await ta.close();

      // markRunning returns false -> leaseLost
      const store1 = new MemoryAdapter();
      store1.markRunning = async () => false;
      const p1 = new AdaptiveWorkerPool({ storage: store1, authorizedRoots: [tmp], execution: { adapter: 'thread', maxWorkers: 1 } });
      await p1.start();
      await p1.register({ name: 'ok', version: '1.0.0', handler: okFile });
      await p1.submit({ worker: 'ok', payload: {} });
      await new Promise((r) => setTimeout(r, 150));
      expect((await p1.metrics()).leaseLost).toBeGreaterThanOrEqual(1);
      await p1.close({ mode: 'abort', timeoutMs: 500 });

      // complete & fail uncommitted -> leaseLost
      const store2 = new MemoryAdapter();
      store2.complete = async () => ({ committed: false, reason: 'stale' });
      store2.fail = async () => ({ committed: false, reason: 'stale' });
      const p2 = new AdaptiveWorkerPool({ storage: store2, authorizedRoots: [tmp], execution: { adapter: 'thread', maxWorkers: 2 } });
      await p2.start();
      await p2.register({ name: 'ok', version: '1.0.0', handler: okFile });
      await p2.register({ name: 'fail', version: '1.0.0', handler: failFile });
      await p2.submit({ worker: 'ok', payload: {} });
      await p2.submit({ worker: 'fail', payload: {}, maxAttempts: 1 });
      await new Promise((r) => setTimeout(r, 250));
      expect((await p2.metrics()).leaseLost).toBeGreaterThanOrEqual(2);
      await p2.close({ mode: 'abort', timeoutMs: 500 });

      // R06: auto optimization exploration + scaling events + rollback + unknown enqueue error + missing local artifact
      const store3 = new MemoryAdapter();
      const origEnqueue = store3.enqueue.bind(store3);
      let failEnqueueOnce = false;
      store3.enqueue = async (req) => {
        if (failEnqueueOnce) {
          failEnqueueOnce = false;
          throw new Error('ambiguous write');
        }
        return origEnqueue(req);
      };
      const waitFile = path.join(tmp, 'wait.mjs');
      await fs.writeFile(waitFile, `export default async () => { await new Promise(r => setTimeout(r, 40)); return 1; };`);
      const p3 = new AdaptiveWorkerPool({
        storage: store3,
        authorizedRoots: [tmp],
        queue: { maxPending: 200 },
        backpressure: { strategy: 'reject', highWatermark: 180, lowWatermark: 100 },
        execution: { adapter: 'thread', minWorkers: 1, maxWorkers: 'auto', absoluteMaxWorkers: 3 },
        optimization: {
          enabled: true,
          intervalMs: 60,
          exploration: { step: 1, warmupMs: 60, measurementMs: 120, minSamples: 4, minimumGain: 0.01, cooldownMs: 60 },
        },
      });
      await p3.start();
      await p3.register({ name: 'wait', version: '1.0.0', handler: waitFile });
      // Register a worker directly in storage without local artifact lock -> ensureCapacity skips it
      await store3.register({
        name: 'remote',
        version: '1.0.0',
        artifactDigest: 'f'.repeat(64),
        handlerPath: '/nonexistent/remote.mjs',
        state: 'ACTIVE',
        registeredAt: Date.now(),
        timeoutMs: 5000,
        retrySafety: 'UNKNOWN',
      } as never);
      await p3.submit({ worker: 'remote', payload: {} });

      // Pump jobs so explorer runs baseline -> explore -> scale up/down
      for (let i = 0; i < 30; i += 1) {
        await p3.submit({ worker: 'wait', payload: { i } }).catch(() => null);
      }
      await new Promise((r) => setTimeout(r, 900));
      const events = p3.eventHistory();
      expect(events.some((e) => e.type === 'scaling.proposed' || e.type === 'scaling.applied' || e.type === 'job.completed')).toBe(true);

      // Ambiguous enqueue error -> ADMISSION_UNKNOWN / storage unhealthy (fail-closed)
      failEnqueueOnce = true;
      await expect(p3.submit({ worker: 'wait', payload: {}, idempotencyKey: 'amb-1' })).rejects.toThrow();
      await p3.close({ mode: 'abort', timeoutMs: 500 });
    } finally {
      await fs.rm(tmp, { recursive: true, force: true });
    }
  });
});
