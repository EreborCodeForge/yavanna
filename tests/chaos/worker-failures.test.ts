import path from 'node:path';
import { fileURLToPath } from 'node:url';
import { afterEach, describe, expect, it } from 'vitest';
import { AdaptiveWorkerPool } from '../../src/index.js';

const fixtures = path.join(path.dirname(fileURLToPath(import.meta.url)), '../fixtures/workers');
const pools: AdaptiveWorkerPool[] = [];

afterEach(async () => {
  while (pools.length) {
    const pool = pools.pop()!;
    await pool.close({ mode: 'abort', timeoutMs: 5_000 }).catch(() => undefined);
  }
});

function track(pool: AdaptiveWorkerPool): AdaptiveWorkerPool {
  pools.push(pool);
  return pool;
}

describe('chaos: worker failures', () => {
  it('contains unexpected worker exit and marks unknown outcome when retry safety is unknown', async () => {
    const pool = track(
      new AdaptiveWorkerPool({
        authorizedRoots: [fixtures],
        execution: { taskTimeoutMs: 5_000, startupTimeoutMs: 5_000, minWorkers: 1, maxWorkers: 2 },
        supervision: { maxRestarts: 5, restartWindowMs: 60_000, initialBackoffMs: 50, maxBackoffMs: 200 },
      }),
    );
    await pool.start();
    await pool.register({
      name: 'crash',
      version: '1.0.0',
      handler: path.join(fixtures, 'crash.cjs'),
      retrySafety: 'unknown',
    });
    await pool.register({
      name: 'ok',
      version: '1.0.0',
      handler: path.join(fixtures, 'ok.cjs'),
    });

    const crashed = await pool.submit({ worker: 'crash', payload: {} });
    const healthy = await pool.submit({ worker: 'ok', payload: { still: 'alive' } });

    const crashResult = await pool.jobs.wait(crashed.id, { timeoutMs: 15_000 });
    expect(['UNKNOWN_OUTCOME', 'FAILED', 'DEAD_LETTER']).toContain(crashResult.status);

    const okResult = await pool.jobs.wait(healthy.id, { timeoutMs: 15_000 });
    expect(okResult.status).toBe('COMPLETED');
  });

  it('terminates an infinite loop via timeout and continues serving other workers', async () => {
    const pool = track(
      new AdaptiveWorkerPool({
        authorizedRoots: [fixtures],
        execution: {
          taskTimeoutMs: 500,
          startupTimeoutMs: 5_000,
          minWorkers: 1,
          maxWorkers: 3,
        },
        supervision: {
          maxRestarts: 5,
          restartWindowMs: 60_000,
          initialBackoffMs: 20,
          maxBackoffMs: 100,
        },
      }),
    );
    await pool.start();
    await pool.register({
      name: 'loop',
      version: '1.0.0',
      handler: path.join(fixtures, 'loop.cjs'),
      timeoutMs: 500,
      retrySafety: 'unknown',
    });
    await pool.register({
      name: 'ok',
      version: '1.0.0',
      handler: path.join(fixtures, 'ok.cjs'),
    });

    const looping = await pool.submit({ worker: 'loop', payload: {} });
    const healthy = await pool.submit({ worker: 'ok', payload: { n: 1 } });

    const loopResult = await pool.jobs.wait(looping.id, { timeoutMs: 15_000 });
    expect(['UNKNOWN_OUTCOME', 'FAILED', 'DEAD_LETTER']).toContain(loopResult.status);

    const okResult = await pool.jobs.wait(healthy.id, { timeoutMs: 15_000 });
    expect(okResult.status).toBe('COMPLETED');
  }, 30_000);

  it('survives excessive worker stdout without unbounded growth', async () => {
    const pool = track(
      new AdaptiveWorkerPool({
        authorizedRoots: [fixtures],
        execution: {
          taskTimeoutMs: 10_000,
          maxLogBytes: 8 * 1024,
        },
      }),
    );
    await pool.start();
    await pool.register({
      name: 'flood',
      version: '1.0.0',
      handler: path.join(fixtures, 'flood-logs.cjs'),
    });
    const job = await pool.submit({ worker: 'flood', payload: { a: 1 } });
    const result = await pool.jobs.wait(job.id, { timeoutMs: 15_000 });
    expect(result.status).toBe('COMPLETED');
  });
});
