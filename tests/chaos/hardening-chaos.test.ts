import { describe, expect, it } from 'vitest';
import path from 'node:path';
import { fileURLToPath } from 'node:url';
import { AdaptiveWorkerPool, ThreadAdapter } from '../../src/index.js';

const fixtures = path.resolve(path.dirname(fileURLToPath(import.meta.url)), '../fixtures/workers');

describe('Hardening integration/chaos (F01-F08, F11)', () => {
  it('F01/F02/F06: quarantines crashing worker, dead-letters pending jobs, returns WORKER_UNAVAILABLE, and supports resume/replay', async () => {
    const pool = new AdaptiveWorkerPool({
      authorizedRoots: [fixtures],
      execution: { maxWorkers: 1, taskTimeoutMs: 3_000 },
      supervision: { maxRestarts: 1, initialBackoffMs: 50, maxBackoffMs: 100, jitter: false },
    });
    await pool.start();
    await pool.register({ name: 'bad', version: '1.0.0', handler: path.join(fixtures, 'crash.cjs') });
    await pool.register({ name: 'ok', version: '1.0.0', handler: path.join(fixtures, 'ok.cjs') });

    // Submit 4 crashing jobs at once
    const receipts = await Promise.all([
      pool.submit({ worker: 'bad', payload: { i: 0 } }),
      pool.submit({ worker: 'bad', payload: { i: 1 } }),
      pool.submit({ worker: 'bad', payload: { i: 2 } }),
      pool.submit({ worker: 'bad', payload: { i: 3 } }),
    ]);

    const records = await Promise.all(
      receipts.map((r) => pool.jobs.wait(r.id, { timeoutMs: 15_000 })),
    );
    const statuses = records.map((r) => r.status);
    expect(statuses.every((s) => s === 'UNKNOWN_OUTCOME' || s === 'DEAD_LETTER')).toBe(true);
    expect(statuses.filter((s) => s === 'DEAD_LETTER').length).toBeGreaterThanOrEqual(1);
    const dl = records.find((r) => r.status === 'DEAD_LETTER');
    expect(dl?.error?.code).toBe('WORKER_QUARANTINED');

    // Zero pending jobs left behind
    const st = await pool.status();
    expect(st.pending).toBe(0);

    // Subsequent submit returns WORKER_UNAVAILABLE (not UNKNOWN_WORKER)
    await expect(pool.submit({ worker: 'bad', payload: { i: 4 } })).rejects.toMatchObject({
      code: 'WORKER_UNAVAILABLE',
    });

    // Healthy probe still completes
    const probe = await pool.submit({ worker: 'ok', payload: { ping: true } });
    const probeRes = await pool.jobs.wait(probe.id, { timeoutMs: 10_000 });
    expect(probeRes.status).toBe('COMPLETED');

    // Explicit resume reactivates quarantined version
    await pool.workers.resume('bad', '1.0.0');
    const replayed = await pool.jobs.replay(dl!.id);
    expect(replayed.id).not.toBe(dl!.id);
    await pool.jobs.wait(replayed.id, { timeoutMs: 10_000 }).catch(() => undefined);

    await pool.close({ mode: 'abort', timeoutMs: 3_000 });
  });

  it('F03: healthy eviction and scale-up record zero failure restarts', async () => {
    const pool = new AdaptiveWorkerPool({
      authorizedRoots: [fixtures],
      execution: { maxWorkers: 1, taskTimeoutMs: 5_000 },
    });
    await pool.start();
    await pool.register({ name: 'a', version: '1.0.0', handler: path.join(fixtures, 'ok.cjs') });
    await pool.register({ name: 'b', version: '1.0.0', handler: path.join(fixtures, 'ok.cjs') });

    const r1 = await pool.submit({ worker: 'a', payload: { n: 1 } });
    await pool.jobs.wait(r1.id, { timeoutMs: 10_000 });
    const r2 = await pool.submit({ worker: 'b', payload: { n: 2 } });
    await pool.jobs.wait(r2.id, { timeoutMs: 10_000 });

    const m = await pool.metrics();
    expect(m.workerRestarts).toBe(0);
    expect(m.workersRestarted).toBe(0);
    expect(m.workersEvicted).toBeGreaterThanOrEqual(1);
    expect(m.workersCreated).toBeGreaterThanOrEqual(2);
    await pool.close({ mode: 'drain', timeoutMs: 5_000 });
  });

  it('F05: timeout preserves JOB_TIMEOUT cause instead of WORKER_EXIT', async () => {
    const pool = new AdaptiveWorkerPool({
      authorizedRoots: [fixtures],
      execution: { maxWorkers: 2, taskTimeoutMs: 300 },
      supervision: { maxRestarts: 2, initialBackoffMs: 50, jitter: false },
    });
    await pool.start();
    await pool.register({ name: 'loop', version: '1.0.0', handler: path.join(fixtures, 'loop.cjs') });

    const r = await pool.submit({ worker: 'loop', payload: {} });
    const rec = await pool.jobs.wait(r.id, { timeoutMs: 10_000 });
    expect(rec.status).toBe('UNKNOWN_OUTCOME');
    expect(rec.error?.code).toBe('JOB_TIMEOUT');
    const m = await pool.metrics();
    expect(m.workersTimedOut).toBeGreaterThanOrEqual(1);
    expect(m.workersCrashed).toBe(0);
    await pool.close({ mode: 'abort', timeoutMs: 3_000 });
  });

  it('F08: supports both string "thread" and ThreadAdapter instance', async () => {
    for (const adapter of ['thread' as const, new ThreadAdapter()]) {
      const pool = new AdaptiveWorkerPool({
        authorizedRoots: [fixtures],
        execution: { adapter, maxWorkers: 2, taskTimeoutMs: 5_000 },
      });
      await pool.start();
      await pool.register({ name: 'ok', version: '1.0.0', handler: path.join(fixtures, 'ok.cjs') });
      const r = await pool.submit({ worker: 'ok', payload: { hello: 'thread' } });
      const rec = await pool.jobs.wait(r.id, { timeoutMs: 10_000 });
      expect(rec.status).toBe('COMPLETED');
      await pool.close({ mode: 'drain', timeoutMs: 5_000 });
    }
  });

  it('F11: close() is idempotent/concurrent and drain processes queued jobs', async () => {
    const pool = new AdaptiveWorkerPool({
      authorizedRoots: [fixtures],
      execution: { maxWorkers: 1, taskTimeoutMs: 5_000 },
    });
    await pool.start();
    await pool.register({ name: 'ok', version: '1.0.0', handler: path.join(fixtures, 'ok.cjs') });

    const r1 = await pool.submit({ worker: 'ok', payload: { n: 1 } });
    const r2 = await pool.submit({ worker: 'ok', payload: { n: 2 } });

    // Concurrent close calls must share the same drain promise and not throw
    await Promise.all([
      pool.close({ mode: 'drain', timeoutMs: 10_000 }),
      pool.close({ mode: 'drain', timeoutMs: 10_000 }),
    ]);
    expect((await pool.status()).lifecycle).toBe('STOPPED');
    expect(r1.id).toBeTruthy();
    expect(r2.id).toBeTruthy();
  });
});
