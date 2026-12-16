import { describe, expect, it } from 'vitest';
import { MemoryAdapter, payloadDigest } from '../../src/adapters/storage/memory/memory-adapter.js';
import type { ResolvedWorkerDefinition } from '../../src/contracts/types.js';

function def(name = 'w', version = '1.0.0'): ResolvedWorkerDefinition {
  return {
    name,
    version,
    mode: 'managed',
    handlerPath: '/tmp/w.cjs',
    artifactDigest: 'abc',
    retrySafety: 'idempotent',
    timeoutMs: 5_000,
    state: 'ACTIVE',
    registeredAt: Date.now(),
  };
}

describe('MemoryAdapter', () => {
  it('enforces queue capacity atomically', async () => {
    const storage = new MemoryAdapter({ maxPending: 2, maxOutstandingBytes: 10_000 });
    await storage.connect();
    await storage.register(def());
    await storage.activate({ name: 'w', version: '1.0.0', digest: 'abc' });

    const payload = { n: 1 };
    const base = {
      namespace: 'ns',
      worker: 'w',
      version: '1.0.0',
      digest: 'abc',
      payload,
      payloadDigest: payloadDigest(payload),
      payloadBytes: 10,
      priority: 0,
      availableAt: 0,
      maxAttempts: 3,
      timeoutMs: 1000,
      retrySafety: 'idempotent' as const,
    };
    await storage.enqueue(base);
    await storage.enqueue({ ...base, payload: { n: 2 }, payloadDigest: payloadDigest({ n: 2 }) });
    await expect(storage.enqueue({ ...base, payload: { n: 3 }, payloadDigest: payloadDigest({ n: 3 }) })).rejects.toMatchObject({
      code: 'QUEUE_FULL',
    });
  });

  it('deduplicates idempotent submissions and conflicts on payload mismatch', async () => {
    const storage = new MemoryAdapter();
    await storage.connect();
    await storage.register(def());
    const payload = { a: 1 };
    const req = {
      namespace: 'ns',
      worker: 'w',
      version: '1.0.0',
      digest: 'abc',
      payload,
      payloadDigest: payloadDigest(payload),
      payloadBytes: 8,
      priority: 0,
      availableAt: 0,
      maxAttempts: 3,
      timeoutMs: 1000,
      retrySafety: 'idempotent' as const,
      idempotencyKey: 'k1',
    };
    const first = await storage.enqueue(req);
    const second = await storage.enqueue(req);
    expect(second.duplicate).toBe(true);
    expect(second.id).toBe(first.id);
    await expect(
      storage.enqueue({
        ...req,
        payload: { a: 2 },
        payloadDigest: payloadDigest({ a: 2 }),
      }),
    ).rejects.toMatchObject({ code: 'IDEMPOTENCY_CONFLICT' });
  });

  it('rejects stale lease commits after a new generation', async () => {
    const storage = new MemoryAdapter();
    await storage.connect();
    await storage.register(def());
    const payload = { x: 1 };
    await storage.enqueue({
      namespace: 'ns',
      worker: 'w',
      version: '1.0.0',
      digest: 'abc',
      payload,
      payloadDigest: payloadDigest(payload),
      payloadBytes: 8,
      priority: 0,
      availableAt: 0,
      maxAttempts: 3,
      timeoutMs: 1000,
      retrySafety: 'idempotent',
    });
    const leaseA = await storage.claim({ owner: 'a', leaseMs: 1 });
    expect(leaseA).not.toBeNull();
    // Expire and recover
    await new Promise((r) => setTimeout(r, 5));
    await storage.recoverExpired(10);
    const leaseB = await storage.claim({ owner: 'b', leaseMs: 30_000 });
    expect(leaseB).not.toBeNull();
    await storage.markRunning(leaseB!);
    const stale = await storage.complete(leaseA!, { old: true }, 10);
    expect(stale.committed).toBe(false);
    expect(stale.reason).toBe('lease_lost');
    const ok = await storage.complete(leaseB!, { new: true }, 10);
    expect(ok.committed).toBe(true);
    const job = await storage.getJob(leaseB!.jobId);
    expect(job?.result).toEqual({ new: true });
  });
});
