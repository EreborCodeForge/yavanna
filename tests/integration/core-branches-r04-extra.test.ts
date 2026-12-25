import fs from 'node:fs/promises';
import os from 'node:os';
import path from 'node:path';
import { describe, expect, it } from 'vitest';
import { AdaptiveWorkerPool, MemoryAdapter } from '../../src/index.js';
import { ThreadAdapter } from '../../src/adapters/execution/thread/index.js';
import type {
  ExecutionAdapter,
  ExecutionOutcome,
  InstanceHandle,
  InstanceHealth,
  ResourceLimits,
} from '../../src/contracts/execution.js';
import type { JobLease, ResolvedWorkerDefinition } from '../../src/contracts/types.js';

class ClosingAdapter implements ExecutionAdapter {
  readonly capabilities;
  constructor(private readonly inner: ThreadAdapter) {
    this.capabilities = inner.capabilities;
  }
  spawn(spec: ResolvedWorkerDefinition, limits: ResourceLimits): Promise<InstanceHandle> {
    return this.inner.spawn(spec, limits);
  }
  execute(
    instance: InstanceHandle,
    job: JobLease,
    limits: ResourceLimits,
    signal?: AbortSignal,
  ): Promise<ExecutionOutcome> {
    return this.inner.execute(instance, job, limits, signal);
  }
  health(instance: InstanceHandle): Promise<InstanceHealth> {
    return this.inner.health(instance);
  }
  terminate(instance: InstanceHandle, deadlineMs: number): Promise<void> {
    return this.inner.terminate(instance, deadlineMs);
  }
  async close(): Promise<void> {
    await this.inner.close();
    throw new Error('adapter close failed');
  }
}

class SpawnStringAdapter implements ExecutionAdapter {
  readonly capabilities;
  constructor(private readonly inner: ThreadAdapter) {
    this.capabilities = inner.capabilities;
  }
  async spawn(_spec: ResolvedWorkerDefinition, _limits: ResourceLimits): Promise<InstanceHandle> {
    throw 'spawn-string';
  }
  execute(
    instance: InstanceHandle,
    job: JobLease,
    limits: ResourceLimits,
    signal?: AbortSignal,
  ): Promise<ExecutionOutcome> {
    return this.inner.execute(instance, job, limits, signal);
  }
  health(instance: InstanceHandle): Promise<InstanceHealth> {
    return this.inner.health(instance);
  }
  terminate(instance: InstanceHandle, deadlineMs: number): Promise<void> {
    return this.inner.terminate(instance, deadlineMs);
  }
  close(): Promise<void> {
    return this.inner.close();
  }
}

describe('R04 extra core branches', () => {
  it('covers register validation, schemas, optional storage methods, wait abort, and drain close', async () => {
    const tmp = await fs.mkdtemp(path.join(os.tmpdir(), 'yav-r04-x-'));
    const okFile = path.join(tmp, 'ok.mjs');
    const ok2File = path.join(tmp, 'ok2.mjs');
    await fs.writeFile(okFile, `export default async (p) => p;`);
    await fs.writeFile(ok2File, `export default async (p) => ({ ...p, v: 2 });`);

    try {
      const store = new MemoryAdapter();
      Object.defineProperty(store, 'listActiveNodes', { value: undefined });
      Object.defineProperty(store, 'heartbeatNode', { value: undefined });
      Object.defineProperty(store, 'saveRestartState', { value: undefined });

      const pool = new AdaptiveWorkerPool({
        storage: store,
        authorizedRoots: [tmp],
        execution: { adapter: 'thread', minWorkers: 1, maxWorkers: 1 },
        backpressure: { maxWaiters: 1, waitTimeoutMs: 200 },
        optimization: { enabled: false },
        quarantine: { pendingJobs: 'wait', waitTtlMs: 1_000, batchLimit: 10 },
      });

      await expect(pool.submit({ worker: 'ok', payload: {} })).rejects.toMatchObject({
        code: 'POOL_CLOSED',
      });

      store.health = async () => ({ ok: false });
      await expect(pool.start()).rejects.toMatchObject({ code: 'STORAGE_UNAVAILABLE' });
      await expect(pool.submit({ worker: 'ok', payload: {} })).rejects.toMatchObject({
        code: 'POOL_CLOSED',
      });
      store.health = async () => ({ ok: true });

      const origConnect = store.connect.bind(store);
      store.connect = async () => {
        await new Promise((r) => setTimeout(r, 80));
        await origConnect();
      };
      const starting = pool.start();
      await new Promise((r) => setTimeout(r, 20));
      await expect(pool.submit({ worker: 'ok', payload: {} })).rejects.toMatchObject({
        code: 'POOL_NOT_STARTED',
      });
      await starting;
      store.connect = origConnect;
      expect(await pool.activeNodes()).toEqual([]);

      await expect(
        pool.register({ name: '', version: '1.0.0', handler: okFile }),
      ).rejects.toMatchObject({
        code: 'INVALID_INPUT',
      });
      await expect(
        pool.register({ name: 'ok', version: '', handler: okFile }),
      ).rejects.toMatchObject({
        code: 'INVALID_INPUT',
      });
      await expect(
        pool.register({ name: 'bad name', version: '1.0.0', handler: okFile }),
      ).rejects.toMatchObject({
        code: 'INVALID_INPUT',
      });

      await pool.register({
        name: 'ok',
        version: '1.0.0',
        handler: okFile,
        inputSchema: { type: 'object' },
        outputSchema: { type: 'object' },
      });
      await pool.register({
        name: 'ok',
        version: '1.0.0',
        handler: okFile,
        inputSchema: { type: 'object' },
        outputSchema: { type: 'object' },
      });
      await pool.register({ name: 'ok', version: '2.0.0', handler: ok2File });

      const delayed = await pool.submit({ worker: 'ok', payload: { a: 1 }, delayMs: 60_000 });
      const ac = new AbortController();
      const abortWait = pool.jobs.wait(delayed.id, { signal: ac.signal, timeoutMs: 5_000 });
      await new Promise((r) => setTimeout(r, 30));
      ac.abort();
      await expect(abortWait).rejects.toMatchObject({ code: 'JOB_CANCELLED' });

      const firstWait = pool.jobs.wait(delayed.id, { timeoutMs: 5_000 });
      await expect(pool.jobs.wait(delayed.id, { timeoutMs: 5_000 })).rejects.toMatchObject({
        code: 'QUEUE_FULL',
      });

      const origCounts = store.counts.bind(store);
      store.counts = async () => {
        throw new Error('counts down');
      };
      const metrics = await pool.metrics();
      expect(metrics.jobsPending).toBeGreaterThanOrEqual(0);
      store.counts = origCounts;

      const closeWait = firstWait.catch((err: Error) => err);
      await pool.close();
      expect(await closeWait).toBeInstanceOf(Error);
      await expect(pool.jobs.get(delayed.id)).rejects.toMatchObject({ code: 'POOL_NOT_STARTED' });
    } finally {
      await fs.rm(tmp, { recursive: true, force: true });
    }
  });

  it('covers idle eviction with injected clock and distributed wait polling', async () => {
    const tmp = await fs.mkdtemp(path.join(os.tmpdir(), 'yav-r04-y-'));
    const okFile = path.join(tmp, 'ok.mjs');
    await fs.writeFile(okFile, `export default async () => 1;`);

    try {
      let now = Date.now();
      const store = new MemoryAdapter({ clock: () => now });
      Object.defineProperty(store, 'capabilities', {
        value: { ...store.capabilities, distributed: true },
      });

      const pool = new AdaptiveWorkerPool({
        storage: store,
        authorizedRoots: [tmp],
        clock: () => now,
        execution: { adapter: 'thread', minWorkers: 1, maxWorkers: 1 },
        optimization: { enabled: false, intervalMs: 200 },
        node: { waitPollIntervalMs: 20, heartbeatIntervalMs: 200, heartbeatTtlMs: 1_000 },
      });
      await pool.start();
      await pool.register({ name: 'ok', version: '1.0.0', handler: okFile });

      const done = await pool.submit({ worker: 'ok', payload: {} });
      const completed = await pool.jobs.wait(done.id);
      expect(completed.status).toBe('COMPLETED');

      const delayed = await pool.submit({
        worker: 'ok',
        payload: { later: true },
        delayMs: 30_000,
      });
      const polled = pool.jobs.wait(delayed.id, { timeoutMs: 2_000 });
      await store.cancel(delayed.id);
      const cancelled = await polled;
      expect(['CANCELLED', 'DEAD_LETTER', 'FAILED']).toContain(cancelled.status);

      now += 61_000;
      await new Promise((r) => setTimeout(r, 1_150));

      await pool.close({ mode: 'abort', timeoutMs: 500 });
    } finally {
      await fs.rm(tmp, { recursive: true, force: true });
    }
  });

  it('covers adapter/storage close failures, non-Error spawn, and drain of delayed backlog', async () => {
    const tmp = await fs.mkdtemp(path.join(os.tmpdir(), 'yav-r04-z-'));
    const okFile = path.join(tmp, 'ok.mjs');
    const slowFile = path.join(tmp, 'slow.mjs');
    await fs.writeFile(okFile, `export default async () => 1;`);
    await fs.writeFile(
      slowFile,
      `export default async () => { await new Promise((r) => setTimeout(r, 80)); return 1; };`,
    );

    try {
      const spawnPool = new AdaptiveWorkerPool({
        storage: new MemoryAdapter(),
        authorizedRoots: [tmp],
        execution: {
          adapter: new SpawnStringAdapter(new ThreadAdapter()),
          minWorkers: 1,
          maxWorkers: 1,
        },
        supervision: { maxStartupFailures: 1, jitter: false, initialBackoffMs: 1, maxBackoffMs: 2 },
        optimization: { enabled: false },
      });
      await spawnPool.start();
      await spawnPool.register({ name: 'ok', version: '1.0.0', handler: okFile });
      await spawnPool.submit({ worker: 'ok', payload: {} }).catch(() => null);
      await new Promise((r) => setTimeout(r, 200));
      await spawnPool.close({ mode: 'abort', timeoutMs: 500 });

      const store = new MemoryAdapter();
      const origClose = store.close.bind(store);
      store.close = async () => {
        await origClose();
        throw new Error('storage close failed');
      };
      const origRemove = store.removeNode?.bind(store);
      if (origRemove) {
        store.removeNode = async (ns, id) => {
          await origRemove(ns, id);
          throw new Error('remove node failed');
        };
      }

      const pool = new AdaptiveWorkerPool({
        storage: store,
        authorizedRoots: [tmp],
        execution: {
          adapter: new ClosingAdapter(new ThreadAdapter()),
          minWorkers: 1,
          maxWorkers: 1,
        },
        optimization: { enabled: false },
      });
      await pool.start();
      await pool.register({ name: 'slow', version: '1.0.0', handler: slowFile });
      const running = await pool.submit({ worker: 'slow', payload: {} });
      const delayed = await pool.submit({ worker: 'slow', payload: {}, delayMs: 60_000 });
      await pool.close({ mode: 'drain', timeoutMs: 1_500 });
      void running;
      void delayed;
    } finally {
      await fs.rm(tmp, { recursive: true, force: true });
    }
  });
});
