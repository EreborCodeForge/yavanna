import path from 'node:path';
import { fileURLToPath } from 'node:url';
import { describe, expect, it } from 'vitest';
import { AdaptiveWorkerPool, YavannaError } from '../../src/index.js';
import { isTerminalJob } from '../../src/state/transitions.js';

const fixtures = path.join(path.dirname(fileURLToPath(import.meta.url)), '../fixtures/workers');

describe('AdaptiveWorkerPool integration', () => {
  it('registers, submits, waits, and closes cleanly', async () => {
    const pool = new AdaptiveWorkerPool({
      authorizedRoots: [fixtures],
      execution: { minWorkers: 1, maxWorkers: 2, taskTimeoutMs: 5_000, startupTimeoutMs: 5_000 },
      queue: { maxPending: 100, leaseMs: 10_000, renewIntervalMs: 2_000 },
    });
    await pool.start();
    try {
      await pool.register({
        name: 'ok',
        version: '1.0.0',
        handler: path.join(fixtures, 'ok.cjs'),
      });
      const receipt = await pool.submit({ worker: 'ok', payload: { hello: 'world' } });
      const result = await pool.jobs.wait(receipt.id, { timeoutMs: 10_000 });
      expect(result.status).toBe('COMPLETED');
      expect(result.result).toEqual({ ok: true, echo: { hello: 'world' } });
    } finally {
      await pool.close({ mode: 'drain', timeoutMs: 10_000 });
    }
  });

  it('captures business exceptions without discarding the job', async () => {
    const pool = new AdaptiveWorkerPool({
      authorizedRoots: [fixtures],
      execution: { taskTimeoutMs: 5_000 },
      retry: { maxAttempts: 1, requireSafeRetry: true },
    });
    await pool.start();
    try {
      await pool.register({
        name: 'throws',
        version: '1.0.0',
        handler: path.join(fixtures, 'throws.cjs'),
        retrySafety: 'unknown',
      });
      const receipt = await pool.submit({ worker: 'throws', payload: {} });
      const result = await pool.jobs.wait(receipt.id, { timeoutMs: 10_000 });
      expect(isTerminalJob(result.status)).toBe(true);
      expect(['FAILED', 'DEAD_LETTER']).toContain(result.status);
      expect(result.error?.message).toContain('business boom');
    } finally {
      await pool.close({ mode: 'abort', timeoutMs: 5_000 });
    }
  });

  it('rejects when the queue is full under backpressure', async () => {
    const pool = new AdaptiveWorkerPool({
      authorizedRoots: [fixtures],
      queue: { maxPending: 2, maxOutstandingBytes: 1024 * 1024 },
      backpressure: { highWatermark: 2, lowWatermark: 0, strategy: 'reject' },
      execution: {
        minWorkers: 1,
        maxWorkers: 1,
        taskTimeoutMs: 5_000,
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
      // Delayed jobs remain PENDING and consume capacity without execution.
      await pool.submit({ worker: 'ok', payload: { i: 0 }, delayMs: 60_000 });
      await pool.submit({ worker: 'ok', payload: { i: 1 }, delayMs: 60_000 });
      await expect(
        pool.submit({ worker: 'ok', payload: { i: 2 }, delayMs: 60_000 }),
      ).rejects.toBeInstanceOf(YavannaError);
      await expect(
        pool.submit({ worker: 'ok', payload: { i: 2 }, delayMs: 60_000 }),
      ).rejects.toMatchObject({ code: 'QUEUE_FULL' });
    } finally {
      await pool.close({ mode: 'abort', timeoutMs: 5_000 });
    }
  });

  it('deduplicates submissions by idempotency key', async () => {
    const pool = new AdaptiveWorkerPool({ authorizedRoots: [fixtures] });
    await pool.start();
    try {
      await pool.register({
        name: 'ok',
        version: '1.0.0',
        handler: path.join(fixtures, 'ok.cjs'),
      });
      const a = await pool.submit({
        worker: 'ok',
        payload: { n: 1 },
        idempotencyKey: 'same',
      });
      const b = await pool.submit({
        worker: 'ok',
        payload: { n: 1 },
        idempotencyKey: 'same',
      });
      expect(b.duplicate).toBe(true);
      expect(b.id).toBe(a.id);
    } finally {
      await pool.close({ mode: 'drain', timeoutMs: 10_000 });
    }
  });
});
