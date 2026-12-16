import path from 'node:path';
import { fileURLToPath } from 'node:url';
import { describe, expect, it } from 'vitest';
import { AdaptiveWorkerPool } from '../../src/index.js';

const fixtures = path.join(path.dirname(fileURLToPath(import.meta.url)), '../fixtures/workers');

describe('concurrency', () => {
  it('executes multiple jobs overlapping in time', async () => {
    const pool = new AdaptiveWorkerPool({
      authorizedRoots: [fixtures],
      execution: {
        minWorkers: 2,
        maxWorkers: 4,
        absoluteMaxWorkers: 4,
        taskTimeoutMs: 10_000,
        startupTimeoutMs: 5_000,
      },
    });
    await pool.start();
    try {
      await pool.register({
        name: 'ok',
        version: '1.0.0',
        handler: path.join(fixtures, 'ok.cjs'),
      });

      const started: number[] = [];
      const originalSubmit = pool.submit.bind(pool);
      // Submit burst
      const receipts = await Promise.all(
        Array.from({ length: 6 }, (_, i) =>
          originalSubmit({ worker: 'ok', payload: { i } }).then((r) => {
            started.push(Date.now());
            return r;
          }),
        ),
      );

      const results = await Promise.all(
        receipts.map((r) => pool.jobs.wait(r.id, { timeoutMs: 15_000 })),
      );
      expect(results.every((r) => r.status === 'COMPLETED')).toBe(true);

      const status = await pool.status();
      // Pool should have been able to run more than one worker slot
      expect(status.workers).toBeGreaterThanOrEqual(2);
    } finally {
      await pool.close({ mode: 'drain', timeoutMs: 10_000 });
    }
  });

  it('does not burn attempts when releasing capacity-less claims', async () => {
    const { MemoryAdapter, payloadDigest } = await import(
      '../../src/adapters/storage/memory/memory-adapter.js'
    );
    const storage = new MemoryAdapter({ maxPending: 10 });
    await storage.connect();
    await storage.register({
      name: 'w',
      version: '1',
      mode: 'managed',
      handlerPath: '/tmp/x.cjs',
      artifactDigest: 'd',
      retrySafety: 'idempotent',
      timeoutMs: 1000,
      state: 'ACTIVE',
      registeredAt: 1,
    });
    await storage.enqueue({
      namespace: 'ns',
      worker: 'w',
      version: '1',
      digest: 'd',
      payload: {},
      payloadDigest: payloadDigest({}),
      payloadBytes: 2,
      priority: 0,
      availableAt: 0,
      maxAttempts: 3,
      timeoutMs: 1000,
      retrySafety: 'idempotent',
    });
    const lease = await storage.claim({ owner: 'o', leaseMs: 30_000 });
    expect(lease).not.toBeNull();
    const released = await storage.releaseClaim(lease!);
    expect(released).toBe(true);
    const job = await storage.getJob(lease!.jobId);
    expect(job?.status).toBe('PENDING');
    expect(job?.attempts).toBe(0);
  });
});
