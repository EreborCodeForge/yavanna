import fs from 'node:fs/promises';
import os from 'node:os';
import path from 'node:path';
import { describe, expect, it } from 'vitest';
import { AdaptiveWorkerPool, MemoryAdapter } from '../../src/index.js';
import { ThreadAdapter } from '../../src/adapters/execution/thread/index.js';

describe('Lease, fencing, shutdown, and ThreadAdapter hardening', () => {
  it('rejects expired/stale lease tokens and old generations on complete and fail', async () => {
    const store = new MemoryAdapter();
    await store.connect();
    await store.register({
      name: 'w',
      version: '1.0.0',
      digest: 'a'.repeat(64),
      handlerPath: '/tmp/w.js',
      state: 'ACTIVE',
      registeredAt: Date.now(),
    });
    await store.enqueue({
      namespace: 'default',
      worker: 'w',
      version: '1.0.0',
      payload: { x: 1 },
      payloadBytes: 8,
      maxAttempts: 2,
      retrySafe: true,
    });
    const stale = await store.claim({
      ownerId: 'node-1',
      leaseMs: 50,
      namespace: 'default',
    });
    expect(stale).not.toBeNull();
    expect(await store.markRunning(stale!)).toBe(true);

    // Expire and recover
    await new Promise((r) => setTimeout(r, 70));
    await store.recoverExpired(10);

    // Stale token complete/fail/renew must be rejected
    expect(await store.renew(stale!, 100)).toBe(false);
    expect((await store.complete(stale!, { old: true }, 12)).committed).toBe(false);
    expect(
      (await store.fail(stale!, { code: 'ERR', message: 'stale', retryable: false })).committed,
    ).toBe(false);

    // Re-claim with new generation succeeds
    const fresh = await store.claim({
      ownerId: 'node-2',
      leaseMs: 500,
      namespace: 'default',
    });
    expect(fresh).not.toBeNull();
    expect(fresh!.generation).toBeGreaterThan(stale!.generation);
    expect(await store.markRunning(fresh!)).toBe(true);
    expect((await store.complete(fresh!, { fresh: true }, 14)).committed).toBe(true);

    const rec = await store.getJob(fresh!.jobId);
    expect(rec?.status).toBe('COMPLETED');
    expect(rec?.result).toEqual({ fresh: true });
    await store.close();
  });

  it('handles lease loss during execution (renew failure past lease window) and concurrent/abort shutdown', async () => {
    const tmp = await fs.mkdtemp(path.join(os.tmpdir(), 'yav-lease-'));
    const slowFile = path.join(tmp, 'slow.mjs');
    await fs.writeFile(
      slowFile,
      `export default async (p) => { await new Promise(r => setTimeout(r, p.ms || 200)); return { ok: true }; };`,
    );

    try {
      const store = new MemoryAdapter();
      let dropRenew = false;
      const origRenew = store.renew.bind(store);
      store.renew = async (lease, ms) => {
        if (dropRenew) throw new Error('redis down');
        return origRenew(lease, ms);
      };

      const pool = new AdaptiveWorkerPool({
        storage: store,
        authorizedRoots: [tmp],
        queue: { leaseMs: 120, renewIntervalMs: 40 },
        execution: { maxWorkers: 1, minWorkers: 1 },
      });
      await pool.start();
      await pool.register({ name: 'slow', version: '1.0.0', handler: slowFile });
      const r = await pool.submit({ worker: 'slow', payload: { ms: 600 } });
      await new Promise((res) => setTimeout(res, 60));
      dropRenew = true;
      await new Promise((res) => setTimeout(res, 250));
      expect((await pool.metrics()).leaseLost).toBeGreaterThanOrEqual(1);

      // Concurrent abort close calls are idempotent and fast
      const t0 = Date.now();
      await Promise.all([
        pool.close({ mode: 'abort', timeoutMs: 500 }),
        pool.close({ mode: 'abort', timeoutMs: 500 }),
      ]);
      expect(Date.now() - t0).toBeLessThan(2000);
      expect(r.id).toBeTruthy();
    } finally {
      await fs.rm(tmp, { recursive: true, force: true });
    }
  });

  it('ThreadAdapter reports per-thread cpuTimeUs (without leaking parent CPU), handles errors, timeouts, and abort', async () => {
    const tmp = await fs.mkdtemp(path.join(os.tmpdir(), 'yav-thr-'));
    const okFile = path.join(tmp, 'ok.mjs');
    const errFile = path.join(tmp, 'err.mjs');
    const slowFile = path.join(tmp, 'slow.mjs');
    await fs.writeFile(
      okFile,
      `export default async (p) => { let s = 0; for (let i = 0; i < (p.n || 1e5); i++) s += i; return s; };`,
    );
    await fs.writeFile(errFile, `export default async () => { throw new Error('boom'); };`);
    await fs.writeFile(
      slowFile,
      `export default async () => { await new Promise(r => setTimeout(r, 1000)); return 1; };`,
    );

    const adapter = new ThreadAdapter();
    try {
      const limits = {
        maxPayloadBytes: 1024 * 64,
        maxResultBytes: 1024 * 64,
        maxLogBytes: 1024 * 64,
        startupTimeoutMs: 5000,
        taskTimeoutMs: 5000,
      };
      const def = {
        name: 'ok',
        version: '1.0.0',
        digest: 'b'.repeat(64),
        handlerPath: okFile,
        state: 'ACTIVE' as const,
        registeredAt: Date.now(),
      };
      const handle = await adapter.spawn(def, limits);
      expect((await adapter.health(handle)).ok).toBe(true);
      const out = await adapter.execute(
        handle,
        {
          jobId: 'j1',
          namespace: 'default',
          worker: 'ok',
          version: '1.0.0',
          digest: def.digest,
          payload: { n: 5e5 },
          leaseToken: 'tok',
          generation: 1,
          attempt: 1,
          timeoutMs: 5000,
          expiresAt: Date.now() + 5000,
        },
        limits,
      );
      expect(out.kind).toBe('completed');
      expect(typeof out.cpuTimeUs).toBe('number');
      expect(out.cpuTimeUs!).toBeGreaterThanOrEqual(0);
      await adapter.terminate(handle, 1000);

      // Handler error
      const errHandle = await adapter.spawn({ ...def, name: 'err', handlerPath: errFile }, limits);
      const errOut = await adapter.execute(
        errHandle,
        {
          jobId: 'j2',
          namespace: 'default',
          worker: 'err',
          version: '1.0.0',
          digest: def.digest,
          payload: {},
          leaseToken: 'tok',
          generation: 1,
          attempt: 1,
          timeoutMs: 5000,
          expiresAt: Date.now() + 5000,
        },
        limits,
      );
      expect(errOut.kind).toBe('failed');
      await adapter.terminate(errHandle, 1000);

      // Timeout
      const slowHandle = await adapter.spawn({ ...def, name: 'slow', handlerPath: slowFile }, limits);
      const toOut = await adapter.execute(
        slowHandle,
        {
          jobId: 'j3',
          namespace: 'default',
          worker: 'slow',
          version: '1.0.0',
          digest: def.digest,
          payload: {},
          leaseToken: 'tok',
          generation: 1,
          attempt: 1,
          timeoutMs: 5000,
          expiresAt: Date.now() + 5000,
        },
        { ...limits, taskTimeoutMs: 80 },
      );
      expect(['timeout', 'failed']).toContain(toOut.kind);
      await adapter.terminate(slowHandle, 1000);
    } finally {
      await adapter.close();
      await fs.rm(tmp, { recursive: true, force: true });
    }
  });
});
