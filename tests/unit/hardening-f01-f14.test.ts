import { describe, expect, it } from 'vitest';
import {
  MemoryAdapter,
  payloadDigest,
} from '../../src/adapters/storage/memory/memory-adapter.js';
import { DEFAULT_SUPERVISION } from '../../src/contracts/config.js';
import type { ResolvedWorkerDefinition } from '../../src/contracts/types.js';
import {
  cgroupAncestorDirs,
  discoverInfrastructure,
  intersectCpuLists,
  parseCgroupFile,
  parseCgroupPositiveLimit,
  parseCgroupV2CpuMax,
  parseCpuList,
  parseMountinfo,
  parseProcStatusAffinity,
  type DiscoveryFs,
} from '../../src/resources/discovery.js';
import { ResourceGovernor } from '../../src/resources/governor.js';
import { RestartGuard } from '../../src/safety/restart-guard.js';
import { WorkloadProfiler } from '../../src/optimization/profiler.js';
import { WorkloadClassifier } from '../../src/optimization/classifier.js';
import { ConcurrencyExplorer } from '../../src/optimization/hill-climb.js';
import {
  PerformanceEvaluator,
  RegressionDetector,
  StableConfigurationStore,
} from '../../src/optimization/evaluator.js';

function makeDef(name = 'w', version = '1.0.0', digest = 'd1'): ResolvedWorkerDefinition {
  return {
    name,
    version,
    mode: 'managed',
    handlerPath: '/tmp/w.cjs',
    artifactDigest: digest,
    retrySafety: 'idempotent',
    timeoutMs: 5_000,
    state: 'ACTIVE',
    registeredAt: 1_000,
  };
}

function makeReq(overrides: Partial<Parameters<MemoryAdapter['enqueue']>[0]> = {}) {
  const payload = overrides.payload ?? { x: 1 };
  return {
    namespace: 'ns',
    worker: 'w',
    version: '1.0.0',
    digest: 'd1',
    payload,
    payloadDigest: payloadDigest(payload),
    payloadBytes: 16,
    priority: 0,
    availableAt: 0,
    maxAttempts: 3,
    timeoutMs: 5_000,
    retrySafety: 'idempotent' as const,
    ...overrides,
  };
}

describe('F01/F02/F06: Quarantine and atomic registry barrier', () => {
  it('atomically quarantines version and dead-letters queued/leased jobs without burning attempts', async () => {
    const store = new MemoryAdapter();
    await store.connect();
    await store.register(makeDef('w', '1.0.0', 'd1'));
    const r1 = await store.enqueue(makeReq({ payload: { n: 1 } }));
    const r2 = await store.enqueue(makeReq({ payload: { n: 2 } }));
    const r3 = await store.enqueue(makeReq({ payload: { n: 3 } }));

    // Claim r1 and mark RUNNING; claim r2 and leave LEASED (unstarted); r3 stays PENDING
    const l1 = await store.claim({ owner: 'n1', leaseMs: 10_000, namespace: 'ns' });
    expect(l1).not.toBeNull();
    await store.markRunning(l1!);
    const l2 = await store.claim({ owner: 'n1', leaseMs: 10_000, namespace: 'ns' });
    expect(l2).not.toBeNull();

    const q = await store.quarantineVersion('w', '1.0.0', {
      reason: 'version_restart_budget_exhausted',
      pendingJobs: 'dead-letter',
    });
    expect(q.quarantined).toBe(true);
    expect(q.previousState).toBe('ACTIVE');
    expect(q.remaining).toBe(0);
    expect(q.reconciledJobs.length).toBe(2);

    const j1 = await store.getJob(r1.id);
    const j2 = await store.getJob(r2.id);
    const j3 = await store.getJob(r3.id);
    // Healthy RUNNING job is preserved under its valid lease
    expect(j1?.status).toBe('RUNNING');
    // Unstarted LEASED and PENDING jobs are DEAD_LETTER with WORKER_QUARANTINED and 0 attempts burned
    expect(j2?.status).toBe('DEAD_LETTER');
    expect(j2?.error?.code).toBe('WORKER_QUARANTINED');
    expect(j2?.attempts).toBe(0);
    expect(j3?.status).toBe('DEAD_LETTER');
    expect(j3?.error?.code).toBe('WORKER_QUARANTINED');
    expect(j3?.attempts).toBe(0);

    // Subsequent enqueue must fail with WORKER_UNAVAILABLE (not UNKNOWN_WORKER)
    await expect(store.enqueue(makeReq({ payload: { n: 4 } }))).rejects.toMatchObject({
      code: 'WORKER_UNAVAILABLE',
    });
    // Unknown worker name still returns UNKNOWN_WORKER
    await expect(store.enqueue(makeReq({ worker: 'nope' }))).rejects.toMatchObject({
      code: 'UNKNOWN_WORKER',
    });
  });

  it('reconciles quarantined jobs in batches via reconcileQuarantined', async () => {
    const store = new MemoryAdapter();
    await store.connect();
    await store.register(makeDef('w', '1.0.0', 'd1'));
    for (let i = 0; i < 5; i += 1) {
      await store.enqueue(makeReq({ payload: { i } }));
    }
    const q = await store.quarantineVersion('w', '1.0.0', {
      reason: 'crash_loop',
      batchLimit: 2,
    });
    expect(q.reconciledJobs.length).toBe(2);
    expect(q.remaining).toBe(3);

    const r = await store.reconcileQuarantined(10);
    expect(r.reconciledJobs.length).toBe(3);
    expect(r.remaining).toBe(0);
  });

  it('prevents quarantine x enqueue race from leaving orphaned pending jobs', async () => {
    const store = new MemoryAdapter();
    await store.connect();
    await store.register(makeDef('w', '1.0.0', 'd1'));

    const ops = [
      ...Array.from({ length: 10 }, (_, i) =>
        store.enqueue(makeReq({ payload: { i } })).catch((e: unknown) => e),
      ),
      store.quarantineVersion('w', '1.0.0', { reason: 'race' }),
      ...Array.from({ length: 10 }, (_, i) =>
        store.enqueue(makeReq({ payload: { i: i + 10 } })).catch((e: unknown) => e),
      ),
    ];
    await Promise.all(ops);
    const counts = await store.counts('ns');
    expect(counts.pending).toBe(0);
  });
});

describe('F03: RestartGuard lifecycle separation & persistence', () => {
  it('does not consume restart budget for normal lifecycle spawns', () => {
    const now = 1_000;
    const guard = new RestartGuard({ ...DEFAULT_SUPERVISION, maxRestarts: 2, jitter: false }, () => now);

    for (const reason of ['INITIAL', 'SCALE_UP', 'IDLE_REPLACEMENT', 'VERSION_UPDATE'] as const) {
      const dec = guard.authorize('w', '1.0.0', { existingInstances: 1, spawnReason: reason });
      expect(dec.allowed).toBe(true);
      expect(dec.consumesBudget).toBe(false);
      guard.begin('w', '1.0.0');
      guard.markSpawned('w', '1.0.0');
    }
    expect(guard.snapshot().global).toBe(0);
    expect(guard.snapshot().versions['w@1.0.0']).toBe(0);
  });

  it('consumes restart budget only for failure recovery and enforces startup failure budget', () => {
    let now = 1_000;
    const guard = new RestartGuard(
      { ...DEFAULT_SUPERVISION, maxRestarts: 2, maxStartupFailures: 2, jitter: false },
      () => now,
    );

    const d1 = guard.authorize('w', '1.0.0', { spawnReason: 'CRASH_RECOVERY' });
    expect(d1.allowed).toBe(true);
    expect(d1.consumesBudget).toBe(true);
    guard.begin('w', '1.0.0');
    guard.commit('w', '1.0.0', 0);
    now += 10;

    const d2 = guard.authorize('w', '1.0.0', { spawnReason: 'TIMEOUT_RECOVERY' });
    expect(d2.allowed).toBe(true);
    expect(d2.consumesBudget).toBe(true);
    guard.begin('w', '1.0.0');
    guard.commit('w', '1.0.0', 0);
    now += 10;

    const d3 = guard.authorize('w', '1.0.0', { spawnReason: 'CRASH_RECOVERY' });
    expect(d3.allowed).toBe(false);
    expect(d3.reason).toBe('version_restart_budget_exhausted');

    // Startup failure budget
    expect(guard.recordStartupFailure('bad', '1.0.0')).toBe(false);
    expect(guard.recordStartupFailure('bad', '1.0.0')).toBe(true);
    now += 10_000;
    expect(guard.authorize('bad', '1.0.0', { spawnReason: 'INITIAL' }).reason).toBe(
      'startup_failure_budget_exhausted',
    );

    // Export / import preserves budget
    const exported = guard.exportState();
    const restored = new RestartGuard(
      { ...DEFAULT_SUPERVISION, maxRestarts: 2, maxStartupFailures: 2, jitter: false },
      () => now,
    );
    restored.importState(exported);
    expect(restored.authorize('w', '1.0.0', { spawnReason: 'CRASH_RECOVERY' }).allowed).toBe(false);

    // Reset restores version
    restored.resetVersion('w', '1.0.0');
    expect(restored.authorize('w', '1.0.0', { spawnReason: 'INITIAL' }).allowed).toBe(true);
  });
});

describe('F04: Atomic admission & watermark hysteresis', () => {
  it('never exceeds highWatermark under concurrent burst and reopens at lowWatermark', async () => {
    const store = new MemoryAdapter({ maxPending: 50, maxOutstandingBytes: 100_000 });
    await store.connect();
    await store.register(makeDef('w', '1.0.0', 'd1'));
    const watermark = { highWatermark: 40, lowWatermark: 20, enforce: true };

    const results = await Promise.allSettled(
      Array.from({ length: 100 }, (_, i) =>
        store.enqueue(makeReq({ payload: { i }, watermark })),
      ),
    );
    const accepted = results.filter((r) => r.status === 'fulfilled');
    const rejected = results.filter((r) => r.status === 'rejected');
    expect(accepted.length).toBe(40);
    expect(rejected.length).toBe(60);
    for (const r of rejected) {
      expect(r.reason).toMatchObject({ code: 'QUEUE_FULL', detail: 'watermark' });
    }
    expect(await store.getAdmissionState('ns')).toBe('THROTTLED');

    // Cancel 19 jobs -> pending=21 (> lowWatermark=20) -> still THROTTLED
    for (let i = 0; i < 19; i += 1) {
      const rec = accepted[i]!;
      if (rec.status === 'fulfilled') await store.cancel(rec.value.id);
    }
    expect(await store.getAdmissionState('ns')).toBe('THROTTLED');
    await expect(store.enqueue(makeReq({ payload: { i: 200 }, watermark }))).rejects.toMatchObject({
      code: 'QUEUE_FULL',
      detail: 'watermark',
    });

    // Cancel 1 more -> pending=20 (<= lowWatermark) -> reopens to OPEN
    const rec20 = accepted[19]!;
    if (rec20.status === 'fulfilled') await store.cancel(rec20.value.id);
    expect(await store.getAdmissionState('ns')).toBe('OPEN');
    const reopened = await store.enqueue(makeReq({ payload: { i: 201 }, watermark }));
    expect(reopened.status).toBe('PENDING');
  });

  it('allows idempotent duplicate even when queue is at high watermark or hard cap', async () => {
    const store = new MemoryAdapter({ maxPending: 1 });
    await store.connect();
    await store.register(makeDef('w', '1.0.0', 'd1'));
    const first = await store.enqueue(makeReq({ idempotencyKey: 'dup-1', payload: { a: 1 } }));
    const second = await store.enqueue(makeReq({ idempotencyKey: 'dup-1', payload: { a: 1 } }));
    expect(second.duplicate).toBe(true);
    expect(second.id).toBe(first.id);
  });
});

describe('F09: Infrastructure discovery parsers & cgroup fixtures', () => {
  it('parses CPU lists, masks, and cgroup files accurately', () => {
    expect(parseCpuList('0')).toEqual([0]);
    expect(parseCpuList('0-3')).toEqual([0, 1, 2, 3]);
    expect(parseCpuList('0,2,4-5')).toEqual([0, 2, 4, 5]);
    expect(parseCpuList('')).toBeNull();
    expect(intersectCpuLists([0, 1, 2, 3], [2, 3, 4])).toEqual([2, 3]);
    expect(parseCgroupV2CpuMax('50000 100000')).toBe(0.5);
    expect(parseCgroupV2CpuMax('max 100000')).toBeNull();
    expect(parseCgroupPositiveLimit('max')).toBeNull();
    expect(parseCgroupPositiveLimit('268435456')).toBe(268435456);
    expect(cgroupAncestorDirs('/sys/fs/cgroup', '/a/b/c')).toEqual([
      '/sys/fs/cgroup/a/b/c',
      '/sys/fs/cgroup/a/b',
      '/sys/fs/cgroup/a',
      '/sys/fs/cgroup',
    ]);
    expect(parseProcStatusAffinity('Name:\tnode\nCpus_allowed_list:\t0,2\n')).toBe('0,2');
  });

  it('discovers hierarchical cgroup v2 limits with minimum/intersection', async () => {
    const files: Record<string, string> = {
      '/proc/self/status': 'Cpus_allowed_list:\t0-3\n',
      '/proc/self/cgroup': '0::/docker/container1\n',
      '/proc/self/mountinfo': '36 25 0:30 / /sys/fs/cgroup rw - cgroup2 cgroup2 rw\n',
      '/sys/fs/cgroup/docker/container1/cpu.max': '200000 100000\n',
      '/sys/fs/cgroup/docker/cpu.max': '150000 100000\n',
      '/sys/fs/cgroup/cpu.max': 'max 100000\n',
      '/sys/fs/cgroup/docker/container1/memory.max': '536870912\n',
      '/sys/fs/cgroup/docker/memory.max': '1073741824\n',
      '/sys/fs/cgroup/docker/container1/cpuset.cpus.effective': '0,1\n',
      '/sys/fs/cgroup/docker/container1/pids.max': '128\n',
    };
    const fakeFs: DiscoveryFs = {
      readFile: async (p) => files[p] ?? null,
    };
    const snap = await discoverInfrastructure({
      fs: fakeFs,
      platform: 'linux',
      logicalCpus: 8,
      availableParallelism: 8,
      totalMemoryBytes: 8 * 1024 ** 3,
      freeMemoryBytes: 4 * 1024 ** 3,
    });
    expect(snap.cgroupVersion).toBe('v2');
    expect(snap.affinityMask).toBe('0-3');
    expect(snap.eligibleLogicalCpus).toBe(2); // intersection of 0-3 and 0,1
    expect(snap.cpuQuotaCores).toBe(1.5); // min(2.0, 1.5)
    expect(snap.effectiveCpuCapacity).toBe(1.5);
    expect(snap.memoryLimitBytes).toBe(536870912);
    expect(snap.pidsMax).toBe(128);
    expect(snap.capabilities.affinity).toBe(true);
    expect(snap.capabilities.cgroup).toBe(true);
    expect(snap.quality).toBe('measured');
  });

  it('discovers cgroup v1 limits and falls back to unknown on unsupported platforms', async () => {
    const cg = parseCgroupFile('1:cpu:/kubepods/p1\n2:memory:/kubepods/p1\n');
    expect(cg.v1Controllers['cpu']).toBe('/kubepods/p1');
    const mi = parseMountinfo(
      '40 25 0:31 / /sys/fs/cgroup/cpu rw - cgroup cgroup rw,cpu\n41 25 0:32 / /sys/fs/cgroup/memory rw - cgroup cgroup rw,memory\n',
    );
    expect(mi.v1Mounts['cpu']).toBe('/sys/fs/cgroup/cpu');

    const files: Record<string, string> = {
      '/proc/self/status': 'Cpus_allowed_list:\t0\n',
      '/proc/self/cgroup': '1:cpu:/kubepods/p1\n2:memory:/kubepods/p1\n',
      '/proc/self/mountinfo':
        '40 25 0:31 / /sys/fs/cgroup/cpu rw - cgroup cgroup rw,cpu\n41 25 0:32 / /sys/fs/cgroup/memory rw - cgroup cgroup rw,memory\n',
      '/sys/fs/cgroup/cpu/kubepods/p1/cpu.cfs_quota_us': '50000\n',
      '/sys/fs/cgroup/cpu/kubepods/p1/cpu.cfs_period_us': '100000\n',
      '/sys/fs/cgroup/memory/kubepods/p1/memory.limit_in_bytes': '268435456\n',
    };
    const v1 = await discoverInfrastructure({
      fs: { readFile: async (p) => files[p] ?? null },
      platform: 'linux',
      logicalCpus: 4,
      availableParallelism: 4,
      totalMemoryBytes: 4 * 1024 ** 3,
    });
    expect(v1.cgroupVersion).toBe('v1');
    expect(v1.cpuQuotaCores).toBe(0.5);
    expect(v1.effectiveCpuCapacity).toBe(0.5);
    expect(v1.memoryLimitBytes).toBe(268435456);

    const win = await discoverInfrastructure({
      fs: { readFile: async () => null },
      platform: 'win32',
      logicalCpus: 4,
      availableParallelism: 4,
    });
    expect(win.quality).toBe('unknown');
    expect(win.capabilities.affinity).toBe(false);
  });

  it('detects real Linux host affinity', async () => {
    if (process.platform !== 'linux') return;
    const snap = await discoverInfrastructure();
    expect(snap.capabilities.affinity).toBe(true);
    expect(snap.eligibleLogicalCpus).toBeGreaterThanOrEqual(1);
    expect(snap.effectiveCpuCapacity).toBeGreaterThan(0);
  });
});

describe('F10: ResourceGovernor', () => {
  it('enforces safeConcurrencyCeiling even when numeric maxWorkers override is higher', async () => {
    const infra = await discoverInfrastructure({
      fs: { readFile: async () => null },
      platform: 'darwin',
      logicalCpus: 1,
      availableParallelism: 1,
      totalMemoryBytes: 256 * 1024 * 1024,
      freeMemoryBytes: 128 * 1024 * 1024,
    });
    const gov = new ResourceGovernor(
      infra,
      {
        controlPlaneHeadroomBytes: 96 * 1024 * 1024,
        memoryReserveRatio: 0.2,
        estimatedProcessRssBytes: 64 * 1024 * 1024,
        estimatedThreadRssBytes: 16 * 1024 * 1024,
        maxOversubscriptionFactor: 5,
      },
      { minWorkers: 1, configuredMaxWorkers: 16, absoluteMaxWorkers: 16, isolation: 'process' },
    );
    // 256MB * 0.8 - 96MB = 108.8MB -> floor(108.8 / 64) = 1
    expect(gov.safeCeiling()).toBe(1);
    expect(gov.effectiveCeiling()).toBe(1);
    expect(gov.targetConcurrency()).toBe(1);
  });

  it('handles atomic slot reservation and safety veto', async () => {
    const infra = await discoverInfrastructure({
      fs: { readFile: async () => null },
      platform: 'darwin',
      logicalCpus: 2,
      availableParallelism: 2,
      totalMemoryBytes: 8 * 1024 ** 3,
    });
    const gov = new ResourceGovernor(
      infra,
      {
        controlPlaneHeadroomBytes: 64 * 1024 * 1024,
        memoryReserveRatio: 0.2,
        estimatedProcessRssBytes: 64 * 1024 * 1024,
        estimatedThreadRssBytes: 16 * 1024 * 1024,
        maxOversubscriptionFactor: 3,
      },
      { minWorkers: 1, configuredMaxWorkers: 'auto', absoluteMaxWorkers: 16, isolation: 'process' },
    );
    expect(gov.safeCeiling()).toBe(6);
    gov.setDesiredConcurrency(4);
    expect(gov.tryReserveSlot()).toBe(true);
    gov.commitReservation();
    expect(gov.snapshot().actualConcurrency).toBe(1);
    gov.applySafetyVeto('memory_pressure');
    expect(gov.targetConcurrency()).toBe(1);
    expect(gov.tryReserveSlot()).toBe(false);
    gov.clearSafetyVeto();
    gov.releaseActual();
    expect(gov.tryReserveSlot()).toBe(true);
    gov.releaseReservation();
  });
});

describe('F13/F14: Profiler, Classifier, Evaluator, ConcurrencyExplorer', () => {
  it('classifies CPU-bound, mixed, wait-heavy, and does not clamp cpu/wall > 1', () => {
    const profiler = new WorkloadProfiler();
    const classifier = new WorkloadClassifier(5);

    expect(classifier.classify(null).kind).toBe('UNKNOWN');

    for (let i = 0; i < 10; i += 1) {
      profiler.record('cpu', '1', { wallMs: 100, cpuMs: 95, success: true }, 1000 + i * 100);
      profiler.record('wait', '1', { wallMs: 100, cpuMs: 10, success: true }, 1000 + i * 100);
      profiler.record('mix', '1', { wallMs: 100, cpuMs: 50, success: true }, 1000 + i * 100);
      profiler.record('mt', '1', { wallMs: 100, cpuMs: 250, success: true }, 1000 + i * 100);
    }

    expect(classifier.classify(profiler.snapshot('cpu', '1', 2000)).kind).toBe('CPU_BOUND');
    expect(classifier.classify(profiler.snapshot('wait', '1', 2000)).kind).toBe('WAIT_HEAVY');
    expect(classifier.classify(profiler.snapshot('mix', '1', 2000)).kind).toBe('MIXED');
    const mt = profiler.snapshot('mt', '1', 2000);
    expect(mt?.cpuToWallRatio).toBeGreaterThan(1);
  });

  it('explores >1 on throughput gain and rolls back on regression', () => {
    const explorer = new ConcurrencyExplorer(
      1,
      1,
      5,
      {
        step: 1,
        warmupMs: 100,
        measurementMs: 200,
        minSamples: 5,
        minimumGain: 0.05,
        cooldownMs: 100,
      },
      true,
    );

    // Init phase
    explorer.propose({ now: 1000, throughput: 0, samples: 0, backlog: 10, safetyOk: true });
    // Baseline at 1 slot = 10 jobs/s -> proposes 2
    const p1 = explorer.propose({ now: 1300, throughput: 10, samples: 10, backlog: 10, safetyOk: true });
    expect(p1.proposal?.slots).toBe(2);
    // Warmup done
    explorer.propose({ now: 1450, throughput: 12, samples: 5, backlog: 10, safetyOk: true });
    // Measurement at 2 slots = 15 jobs/s (+50%) -> accepts & proposes 3
    const p2 = explorer.propose({ now: 1700, throughput: 15, samples: 10, backlog: 10, safetyOk: true });
    expect(p2.proposal?.slots).toBe(3);
    // Warmup done
    explorer.propose({ now: 1850, throughput: 10, samples: 5, backlog: 10, safetyOk: true });
    // Measurement at 3 slots = 11 jobs/s (regression vs 15) -> rolls back to 2
    const p3 = explorer.propose({ now: 2100, throughput: 11, samples: 10, backlog: 10, safetyOk: true });
    expect(p3.proposal?.isRollback).toBe(true);
    expect(p3.proposal?.slots).toBe(2);

    // Evaluator, RegressionDetector, StableConfigurationStore smoke
    const ev = new PerformanceEvaluator(0.05);
    expect(
      ev.compare(
        { slots: 1, throughputPerSec: 10, samples: 10, successRate: 1, p95WallMs: 50, measuredAt: 0 },
        { slots: 2, throughputPerSec: 8, samples: 10, successRate: 1, p95WallMs: 50, measuredAt: 1 },
      ).verdict,
    ).toBe('regress');
    const rd = new RegressionDetector(1);
    expect(rd.record('regress')).toBe(true);
    const store = new StableConfigurationStore();
    store.set({ contextKey: 'ctx', slots: 2, throughputPerSec: 15, updatedAt: 1 });
    expect(store.get('ctx')?.slots).toBe(2);
    store.invalidate('ctx');
    expect(store.get('ctx')).toBeNull();
  });
});
