import { describe, expect, it } from 'vitest';
import { MemoryAdapter, payloadDigest } from '../../src/adapters/storage/memory/memory-adapter.js';
import type { ResolvedWorkerDefinition } from '../../src/contracts/types.js';

const worker: ResolvedWorkerDefinition = {
  name: 'contract',
  version: '1.0.0',
  mode: 'managed',
  handlerPath: '/tmp/x.cjs',
  artifactDigest: 'digest',
  retrySafety: 'unknown',
  timeoutMs: 1000,
  state: 'ACTIVE',
  registeredAt: 1,
};

describe('storage contract: MemoryAdapter', () => {
  it('claims at most one owner for a job', async () => {
    const storage = new MemoryAdapter();
    await storage.connect();
    await storage.register(worker);
    await storage.enqueue({
      namespace: 'ns',
      worker: 'contract',
      version: '1.0.0',
      digest: 'digest',
      payload: { v: 1 },
      payloadDigest: payloadDigest({ v: 1 }),
      payloadBytes: 8,
      priority: 0,
      availableAt: 0,
      maxAttempts: 2,
      timeoutMs: 1000,
      retrySafety: 'unknown',
    });

    const results = await Promise.all([
      storage.claim({ owner: 'a', leaseMs: 30_000 }),
      storage.claim({ owner: 'b', leaseMs: 30_000 }),
      storage.claim({ owner: 'c', leaseMs: 30_000 }),
    ]);
    const leases = results.filter(Boolean);
    expect(leases).toHaveLength(1);
  });

  it('preserves UNKNOWN_OUTCOME without auto-retry', async () => {
    const storage = new MemoryAdapter();
    await storage.connect();
    await storage.register(worker);
    await storage.enqueue({
      namespace: 'ns',
      worker: 'contract',
      version: '1.0.0',
      digest: 'digest',
      payload: {},
      payloadDigest: payloadDigest({}),
      payloadBytes: 2,
      priority: 0,
      availableAt: 0,
      maxAttempts: 5,
      timeoutMs: 1000,
      retrySafety: 'unknown',
    });
    const lease = await storage.claim({ owner: 'o', leaseMs: 30_000 });
    expect(lease).not.toBeNull();
    await storage.markRunning(lease!);
    const commit = await storage.fail(lease!, {
      code: 'CRASH',
      message: 'boom',
      retryable: false,
      unknownOutcome: true,
    });
    expect(commit.job?.status).toBe('UNKNOWN_OUTCOME');
    const again = await storage.claim({ owner: 'o2', leaseMs: 30_000 });
    expect(again).toBeNull();
  });
});
