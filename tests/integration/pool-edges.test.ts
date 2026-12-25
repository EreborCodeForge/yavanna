import fs from 'node:fs/promises';
import os from 'node:os';
import path from 'node:path';
import { describe, expect, it } from 'vitest';
import { AdaptiveWorkerPool, MemoryAdapter } from '../../src/index.js';
import { ThreadAdapter } from '../../src/adapters/execution/thread/index.js';

describe('Pool operational edges, recovery, and observability', () => {
  it('covers status, snapshots, cancel, worker lifecycle ops, idempotency, storage recovery, and pause backpressure', async () => {
    const tmp = await fs.mkdtemp(path.join(os.tmpdir(), 'yav-edge-'));
    const okFile = path.join(tmp, 'ok.mjs');
    const slowFile = path.join(tmp, 'slow.mjs');
    await fs.writeFile(okFile, `export default async (p) => ({ v: p.v });`);
    await fs.writeFile(
      slowFile,
      `export default async (p) => { await new Promise(r => setTimeout(r, p.ms || 200)); return { ok: true }; };`,
    );

    try {
      const store = new MemoryAdapter();
      const pool = new AdaptiveWorkerPool({
        storage: store,
        authorizedRoots: [tmp],
        execution: { adapter: 'thread', minWorkers: 1, maxWorkers: 2 },
        queue: { maxPending: 4 },
        backpressure: { strategy: 'pause', highWatermark: 2, lowWatermark: 1, maxPauseWaiters: 2, pauseTimeoutMs: 120 },
      });

      // Before start
      await expect(pool.submit({ worker: 'ok', payload: { v: 1 } })).rejects.toThrow();

      await pool.start();
      // Idempotent start
      await pool.start();

      expect(pool.nodeId).toBeTruthy();
      expect(pool.governorSnapshot()).not.toBeNull();
      expect(await pool.activeNodes()).toEqual(expect.any(Array));

      const seen: string[] = [];
      const off = pool.on((e) => seen.push(e.type));

      await pool.register({ name: 'ok', version: '1.0.0', handler: okFile });
      await pool.register({ name: 'slow', version: '1.0.0', handler: slowFile });
      await pool.workers.activate('ok', '1.0.0');
      await expect(pool.workers.activate('missing', '1.0.0')).rejects.toThrow();

      // Idempotent submit + duplicate + payload conflict
      const r1 = await pool.submit({ worker: 'ok', payload: { v: 1 }, idempotencyKey: 'k1' });
      const r2 = await pool.submit({ worker: 'ok', payload: { v: 1 }, idempotencyKey: 'k1' });
      expect(r2.id).toBe(r1.id);
      await expect(
        pool.submit({ worker: 'ok', payload: { v: 2 }, idempotencyKey: 'k1' }),
      ).rejects.toThrow();

      const done = await pool.jobs.wait(r1.id, { timeoutMs: 5000 });
      expect(done.status).toBe('COMPLETED');
      expect((await pool.jobs.get(r1.id))?.status).toBe('COMPLETED');
      expect(pool.workloadClassifications()).toBeTypeOf('object');
      expect(pool.eventHistory().length).toBeGreaterThan(0);

      // Delayed job cancel
      const delayed = await pool.submit({ worker: 'ok', payload: { v: 9 }, delayMs: 60_000 });
      await pool.jobs.cancel(delayed.id);
      expect((await pool.jobs.get(delayed.id))?.status).toBe('CANCELLED');

      // Status
      const st = await pool.status();
      expect(st.lifecycle).toBe('RUNNING');
      expect(st.health).toBe('HEALTHY');

      // Storage unavailable -> recover
      let healthy = false;
      const origHealth = store.health.bind(store);
      store.health = async () => (healthy ? origHealth() : { ok: false, message: 'down' });
      await new Promise((r) => setTimeout(r, 1150));
      expect((await pool.status()).health).toBe('DEGRADED');
      healthy = true;
      await new Promise((r) => setTimeout(r, 1150));
      expect((await pool.status()).health).toBe('HEALTHY');

      // Drain / disable worker
      await pool.workers.drain('ok', '1.0.0');
      await pool.workers.disable('ok', '1.0.0');
      await expect(pool.submit({ worker: 'ok', payload: { v: 3 } })).rejects.toThrow();

      // Pause backpressure timeout
      const s1 = await pool.submit({ worker: 'slow', payload: { ms: 400 } });
      const s2 = await pool.submit({ worker: 'slow', payload: { ms: 400 } });
      const s3 = await pool.submit({ worker: 'slow', payload: { ms: 400 } }).catch(() => null);
      const s4 = await pool.submit({ worker: 'slow', payload: { ms: 400 } }).catch(() => null);
      expect(s1.id).toBeTruthy();
      expect(s2.id).toBeTruthy();
      void s3;
      void s4;

      off();
      expect(seen.length).toBeGreaterThan(0);

      await pool.close({ mode: 'abort', timeoutMs: 1000 });
      // After close
      await pool.close();
      await expect(pool.submit({ worker: 'slow', payload: { ms: 10 } })).rejects.toThrow();
    } finally {
      await fs.rm(tmp, { recursive: true, force: true });
    }
  });

  it('ThreadAdapter handles pre-aborted and mid-flight AbortSignal', async () => {
    const tmp = await fs.mkdtemp(path.join(os.tmpdir(), 'yav-ta-'));
    const slowFile = path.join(tmp, 'slow.mjs');
    await fs.writeFile(
      slowFile,
      `export default async () => { await new Promise(r => setTimeout(r, 2000)); return 1; };`,
    );
    const adapter = new ThreadAdapter();
    try {
      const limits = {
        maxPayloadBytes: 65536,
        maxResultBytes: 65536,
        maxLogBytes: 65536,
        startupTimeoutMs: 5000,
        taskTimeoutMs: 5000,
      };
      const def = {
        name: 's',
        version: '1.0.0',
        digest: 'c'.repeat(64),
        handlerPath: slowFile,
        state: 'ACTIVE' as const,
        registeredAt: Date.now(),
      };
      const h1 = await adapter.spawn(def, limits);
      const ac1 = new AbortController();
      ac1.abort();
      const o1 = await adapter.execute(
        h1,
        {
          jobId: 'a1',
          namespace: 'default',
          worker: 's',
          version: '1.0.0',
          digest: def.digest,
          payload: {},
          leaseToken: 't',
          generation: 1,
          attempt: 1,
          timeoutMs: 5000,
          expiresAt: Date.now() + 5000,
        },
        limits,
        ac1.signal,
      );
      expect(o1.kind).toBe('cancelled');

      const h2 = await adapter.spawn(def, limits);
      const ac2 = new AbortController();
      setTimeout(() => ac2.abort(), 40);
      const o2 = await adapter.execute(
        h2,
        {
          jobId: 'a2',
          namespace: 'default',
          worker: 's',
          version: '1.0.0',
          digest: def.digest,
          payload: {},
          leaseToken: 't',
          generation: 1,
          attempt: 1,
          timeoutMs: 5000,
          expiresAt: Date.now() + 5000,
        },
        limits,
        ac2.signal,
      );
      expect(o2.kind).toBe('cancelled');
      expect((await adapter.health(h2)).ok).toBe(false);
    } finally {
      await adapter.close();
      await fs.rm(tmp, { recursive: true, force: true });
    }
  });

  it('ProcessAdapter pre-aborted AbortSignal and MemoryAdapter cancel/releaseClaim/purge edges', async () => {
    const tmp = await fs.mkdtemp(path.join(os.tmpdir(), 'yav-pa-'));
    const okFile = path.join(tmp, 'ok.mjs');
    await fs.writeFile(okFile, `export default async () => 1;`);
    const { ProcessAdapter } = await import('../../src/adapters/execution/process/index.js');
    const pa = new ProcessAdapter({});
    try {
      const limits = {
        maxPayloadBytes: 65536,
        maxResultBytes: 65536,
        maxLogBytes: 65536,
        startupTimeoutMs: 5000,
        taskTimeoutMs: 5000,
      };
      const def = {
        name: 'p',
        version: '1.0.0',
        digest: 'd'.repeat(64),
        handlerPath: okFile,
        state: 'ACTIVE' as const,
        registeredAt: Date.now(),
      };
      const h = await pa.spawn(def, limits);
      const ac = new AbortController();
      ac.abort();
      const o = await pa.execute(
        h,
        {
          jobId: 'p1',
          namespace: 'default',
          worker: 'p',
          version: '1.0.0',
          digest: def.digest,
          payload: {},
          leaseToken: 't',
          generation: 1,
          attempt: 1,
          timeoutMs: 5000,
          expiresAt: Date.now() + 5000,
        },
        limits,
        ac.signal,
      );
      expect(o.kind).toBe('cancelled');
    } finally {
      await pa.close();
      await fs.rm(tmp, { recursive: true, force: true });
    }

    const store = new MemoryAdapter();
    await store.connect();
    expect((await store.cancel('nonexistent')).cancelled).toBe(false);
    await store.register({
      name: 'm',
      version: '1.0.0',
      digest: 'e'.repeat(64),
      handlerPath: '/tmp/m.mjs',
      state: 'ACTIVE',
      registeredAt: Date.now(),
    });
    const rec = await store.enqueue({
      namespace: 'default',
      worker: 'm',
      version: '1.0.0',
      payload: {},
      payloadBytes: 2,
      maxAttempts: 1,
      retrySafe: false,
    });
    const lease = await store.claim({ ownerId: 'o1', leaseMs: 1000, namespace: 'default' });
    expect(lease).not.toBeNull();
    await store.releaseClaim(lease!, 'no_capacity');
    expect((await store.getJob(lease!.jobId))?.status).toBe('PENDING');
    await store.purgeTerminal(0);
    expect(await store.getRestartState?.('default')).toBeNull();
    await store.saveRestartState?.('default', {
      versions: { 'm@1.0.0': { restarts: [100], startupFailures: 0, quarantined: false } },
      globalSpawns: [100],
    });
    expect(await store.getRestartState?.('default')).not.toBeNull();
    await store.heartbeatNode?.({
      nodeId: 'n1',
      namespace: 'default',
      lastSeenAt: Date.now(),
      ttlMs: 5000,
      workers: [],
    });
    expect((await store.listActiveNodes?.('default'))?.length).toBe(1);
    await store.removeNode?.('default', 'n1');
    expect((await store.listActiveNodes?.('default'))?.length).toBe(0);
    await store.setWatermarkPolicy?.('default', { highWatermark: 2, lowWatermark: 1, enforce: true });
    expect(await store.getAdmissionState?.('default')).toBe('OPEN');
    expect((await store.fail(lease!, { code: 'E', message: 'm', retryable: false, unknownOutcome: true })).committed).toBe(false);
    expect(await store.renew(lease!, 100)).toBe(false);
    expect((await store.complete(lease!, 1, 1)).committed).toBe(false);
    void rec;
    await store.close();
  });
});
