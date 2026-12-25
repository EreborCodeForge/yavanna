import fs from 'node:fs/promises';
import os from 'node:os';
import path from 'node:path';
import { describe, expect, it } from 'vitest';
import { resolveConfig } from '../../src/contracts/config.js';
import {
  admissionUnknown,
  invalidInput,
  queueFull,
  storageUnavailable,
  unsupportedCapability,
  workerUnavailable,
} from '../../src/contracts/errors.js';
import { assertJsonValue, estimateJsonBytes, isJsonValue } from '../../src/contracts/json.js';
import { WorkloadClassifier } from '../../src/optimization/classifier.js';
import {
  PerformanceEvaluator,
  RegressionDetector,
  StableConfigurationStore,
} from '../../src/optimization/evaluator.js';
import { ConcurrencyExplorer, HillClimber } from '../../src/optimization/hill-climb.js';
import { WorkloadProfiler } from '../../src/optimization/profiler.js';
import { resolveAuthorizedHandlerPath } from '../../src/registry/artifact.js';
import { computeResourceBudget } from '../../src/resources/budget.js';
import {
  discoverInfrastructure,
  parseCgroupV2CpuStat,
  parseCpuList,
  parsePsiAvg10,
} from '../../src/resources/discovery.js';
import { ResourceGovernor } from '../../src/resources/governor.js';
import { BackpressureController, evaluateAdmissionMode } from '../../src/safety/backpressure.js';
import { CircuitBreaker } from '../../src/safety/circuit-breaker.js';
import { FairnessScheduler } from '../../src/safety/fairness.js';
import { EventBus } from '../../src/telemetry/events.js';
import { estimateMessageBytes, parseWorkerMessage } from '../../src/adapters/execution/process/ipc.js';

describe('Release hardening unit coverage', () => {
  it('WorkloadClassifier differentiates CPU contention from I/O wait', () => {
    const c = new WorkloadClassifier(5);
    expect(c.classify(null).kind).toBe('UNKNOWN');
    const base = {
      samples: 20,
      ewmaWallMs: 100,
      ewmaCpuMs: 37,
      ewmaWaitMs: 63,
      cpuToWallRatio: 0.37,
      p50WallMs: 100,
      p95WallMs: 110,
      p99WallMs: 120,
      successRate: 1,
      throughputPerSec: 17,
      windowSamples: 20,
      cpuSamples: 20,
    };
    // Without oversubscription, 0.37 is MIXED with IO_OR_IDLE wait source.
    const uncontended = c.classify(base, { activeWorkers: 1, effectiveCores: 1 });
    expect(uncontended.kind).toBe('MIXED');
    expect(uncontended.estimatedWaitSource).toBe('IO_OR_IDLE');

    // With 3 workers on 1 core (or 2 with pressure/aggHigh), adjusted ratio >= 0.75 -> CPU_BOUND
    const contended = c.classify(base, {
      activeWorkers: 3,
      effectiveCores: 1,
      cpuPressureSomeAvg10: 35,
    });
    expect(contended.kind).toBe('CPU_BOUND');
    expect(contended.estimatedWaitSource).toBe('CPU_CONTENTION');
    expect(contended.cpuToWallRatio).toBe(0.37); // raw unclamped

    // Contended but adjusted ratio < 0.75 remains MIXED with CPU_CONTENTION
    const mixedContended = c.classify(
      { ...base, cpuToWallRatio: 0.3, ewmaCpuMs: 30 },
      { activeWorkers: 2, effectiveCores: 1, aggregateCpuUtilization: 0.85 },
    );
    expect(mixedContended.kind).toBe('MIXED');
    expect(mixedContended.estimatedWaitSource).toBe('CPU_CONTENTION');

    // Truly wait-heavy workload stays WAIT_HEAVY even at 5 workers on 1 core
    const waitHeavy = c.classify(
      { ...base, cpuToWallRatio: 0.08, ewmaCpuMs: 8 },
      { activeWorkers: 5, effectiveCores: 1 },
    );
    expect(waitHeavy.kind).toBe('WAIT_HEAVY');
    expect(waitHeavy.estimatedWaitSource).toBe('IO_OR_IDLE');

    // Native multi-threaded cpu/wall > 1 is not clamped
    const multi = c.classify({ ...base, cpuToWallRatio: 1.8, ewmaCpuMs: 180 });
    expect(multi.kind).toBe('CPU_BOUND');
    expect(multi.cpuToWallRatio).toBe(1.8);
    expect(multi.estimatedWaitSource).toBe('NONE');
  });

  it('ConcurrencyExplorer backs off cooldown, shifts on dynamic workload drift, and respects backlog', () => {
    const exp = new ConcurrencyExplorer(
      1,
      1,
      4,
      {
        step: 1,
        warmupMs: 100,
        measurementMs: 200,
        minSamples: 10,
        minimumGain: 0.05,
        cooldownMs: 100,
      },
      true,
    );
    expect(exp.currentPhase).toBe('BASELINE');
    expect(exp.bestKnown).toBeNull();

    // No safety -> no proposal
    expect(exp.propose({ now: 0, throughput: 10, samples: 10, backlog: 5, safetyOk: false }).proposal).toBeNull();
    // Initialize baseline clock
    exp.propose({ now: 100, throughput: 10, samples: 10, backlog: 5, safetyOk: true });
    // Still waiting for samples/elapsed
    expect(exp.propose({ now: 150, throughput: 10, samples: 2, backlog: 5, safetyOk: true }).proposal).toBeNull();
    // Baseline completes -> explores 1 -> 2
    const p1 = exp.propose({ now: 400, throughput: 10, samples: 10, backlog: 5, safetyOk: true });
    expect(p1.proposal?.slots).toBe(2);
    expect(exp.currentPhase).toBe('WARMUP');
    // Warmup not elapsed
    expect(exp.propose({ now: 450, throughput: 20, samples: 10, backlog: 5, safetyOk: true }).proposal).toBeNull();
    // Warmup elapsed -> MEASURING
    exp.propose({ now: 550, throughput: 20, samples: 10, backlog: 5, safetyOk: true });
    expect(exp.currentPhase).toBe('MEASURING');
    // Accept 2 -> explore 3
    const p2 = exp.propose({ now: 800, throughput: 20, samples: 10, backlog: 5, safetyOk: true });
    expect(p2.proposal?.slots).toBe(3);
    // Warmup -> Measuring -> Reject 3 (only 2% gain) -> rollback to 2
    exp.propose({ now: 950, throughput: 20, samples: 10, backlog: 5, safetyOk: true });
    const p3 = exp.propose({ now: 1200, throughput: 20.4, samples: 10, backlog: 5, safetyOk: true });
    expect(p3.proposal?.isRollback).toBe(true);
    expect(p3.proposal?.slots).toBe(2);
    expect(exp.currentPhase).toBe('COOLDOWN');

    // With 1 consecutive rejection, cooldown backed off to 200ms (100 * 2^1)
    expect(exp.propose({ now: 1350, throughput: 20, samples: 10, backlog: 5, safetyOk: true }).proposal).toBeNull();
    expect(exp.currentPhase).toBe('COOLDOWN');
    // Cooldown elapsed but no backlog -> stay in COOLDOWN
    expect(exp.propose({ now: 1450, throughput: 20, samples: 10, backlog: 0, safetyOk: true }).proposal).toBeNull();
    expect(exp.currentPhase).toBe('COOLDOWN');
    // Backlog returns -> MEASURING at current best (2)
    exp.propose({ now: 1460, throughput: 20, samples: 10, backlog: 5, safetyOk: true });
    expect(exp.currentPhase).toBe('MEASURING');
    // Dynamic workload shift: throughput drops >20% (20 -> 10) -> reverses to -1 (2 -> 1)
    const p4 = exp.propose({ now: 1700, throughput: 10, samples: 10, backlog: 5, safetyOk: true });
    expect(p4.proposal?.slots).toBe(1);

    // setBounds clamping and best invalidation
    exp.setBounds(2, 3);
    expect(exp.slots).toBe(2);
    exp.setBounds(1, 1);
    expect(exp.slots).toBe(1);
    expect(exp.bestKnown).toBeNull();

    // vetoTo drops to min and resets
    exp.setBounds(1, 5);
    exp.vetoTo(1, 2000);
    expect(exp.slots).toBe(1);
    expect(exp.currentPhase).toBe('COOLDOWN');

    // Backward-compatible HillClimber wrapper
    const hc = new HillClimber(1, 1, 3, 50, 2);
    expect(hc.slots).toBe(1);
    hc.propose({ now: 0, throughput: 5, samples: 2, backlog: 2, safetyOk: true });
    hc.vetoTo(1, 100);
    expect(hc.slots).toBe(1);

    // rollbackOnRegression = false and single-slot bounds
    const noRb = new ConcurrencyExplorer(
      1,
      1,
      2,
      { step: 1, warmupMs: 0, measurementMs: 0, minSamples: 2, minimumGain: 0.1, cooldownMs: 10 },
      false,
    );
    noRb.propose({ now: 0, throughput: 10, samples: 2, backlog: 2, safetyOk: true });
    noRb.propose({ now: 1, throughput: 10, samples: 2, backlog: 2, safetyOk: true }); // baseline -> 2
    noRb.propose({ now: 2, throughput: 8, samples: 2, backlog: 2, safetyOk: true }); // warmup -> measuring
    const rNoRb = noRb.propose({ now: 3, throughput: 8, samples: 2, backlog: 2, safetyOk: true });
    expect(rNoRb.proposal).toBeNull();
    expect(noRb.slots).toBe(2);

    const fixed = new ConcurrencyExplorer(
      1,
      1,
      1,
      { step: 1, warmupMs: 0, measurementMs: 0, minSamples: 2, minimumGain: 0.05, cooldownMs: 10 },
    );
    fixed.propose({ now: 0, throughput: 10, samples: 2, backlog: 2, safetyOk: true });
    expect(fixed.propose({ now: 1, throughput: 10, samples: 2, backlog: 2, safetyOk: true }).proposal).toBeNull();
  });

  it('PerformanceEvaluator, RegressionDetector, StableConfigurationStore, and WorkloadProfiler', () => {
    const ev = new PerformanceEvaluator(0.05, 0.9, 3.0);
    const base = { slots: 1, throughputPerSec: 10, samples: 10, successRate: 1, p95WallMs: 50, measuredAt: 0 };
    expect(ev.compare(base, { ...base, successRate: 0.8 }).verdict).toBe('regress');
    expect(ev.compare(base, { ...base, p95WallMs: 200, throughputPerSec: 10.2 }).verdict).toBe('regress');
    expect(ev.compare({ ...base, throughputPerSec: 0 }, { ...base, throughputPerSec: 5 }).verdict).toBe('accept');
    expect(ev.compare({ ...base, throughputPerSec: 0 }, { ...base, throughputPerSec: 0 }).verdict).toBe('inconclusive');
    expect(ev.compare(base, { ...base, throughputPerSec: 11 }).verdict).toBe('accept');
    expect(ev.compare(base, { ...base, throughputPerSec: 9 }).verdict).toBe('regress');
    expect(ev.compare(base, { ...base, throughputPerSec: 10.2 }).verdict).toBe('reject');

    const rd = new RegressionDetector(2);
    expect(rd.record('regress')).toBe(false);
    expect(rd.record('regress')).toBe(true);
    expect(rd.record('accept')).toBe(false);
    rd.reset();

    const store = new StableConfigurationStore();
    expect(store.get('k')).toBeNull();
    store.set({ contextKey: 'k', slots: 2, throughputPerSec: 15, updatedAt: 1 });
    expect(store.get('k')?.slots).toBe(2);
    store.invalidate('k');
    expect(store.get('k')).toBeNull();
    store.set({ contextKey: 'k', slots: 2, throughputPerSec: 15, updatedAt: 1 });
    store.clear();
    expect(store.get('k')).toBeNull();

    const prof = new WorkloadProfiler();
    expect(prof.globalWindow(0).samples).toBe(0);
    expect(prof.snapshot('w', '1')).toBeNull();
    for (let i = 0; i < 205; i += 1) {
      prof.record('w', '1', { wallMs: 10 + (i % 5), cpuMs: i === 0 ? -1 : 5, success: i % 20 !== 0 }, 100 + i * 10);
    }
    const snap = prof.snapshot('w', '1', 3000);
    expect(snap?.samples).toBe(205);
    expect(snap?.p95WallMs).toBeGreaterThanOrEqual(13);
    expect(Object.keys(prof.allSnapshots(3000))).toContain('w@1');
    const win = prof.globalWindow(3000, true);
    expect(win.samples).toBe(205);
    expect(prof.globalWindow(3100).samples).toBe(0);
  });

  it('CircuitBreaker, FairnessScheduler, BackpressureController, and EventBus', () => {
    let now = 1000;
    const cb = new CircuitBreaker({ failureThreshold: 2, openMs: 500, halfOpenProbes: 1, clock: () => now });
    expect(cb.current).toBe('CLOSED');
    expect(cb.allow()).toBe(true);
    cb.failure();
    cb.failure();
    expect(cb.current).toBe('OPEN');
    expect(cb.allow()).toBe(false);
    now += 600;
    expect(cb.current).toBe('HALF_OPEN');
    expect(cb.allow()).toBe(true);
    expect(cb.allow()).toBe(false); // probe exhausted
    cb.failure();
    expect(cb.current).toBe('OPEN');
    now += 600;
    expect(cb.allow()).toBe(true);
    cb.success();
    expect(cb.current).toBe('CLOSED');

    const fsSched = new FairnessScheduler();
    const g1 = { name: 'a', version: '1', digest: '111111111111' };
    const g2 = { name: 'b', version: '1', digest: '222222222222' };
    expect(fsSched.order([g1], 100)).toEqual([g1]);
    fsSched.markServed('a', '1', g1.digest, 90);
    const ordered = fsSched.order([g1, g2], 100);
    expect(ordered[0]?.name).toBe('b');

    expect(evaluateAdmissionMode('OPEN', 5, 1000, 50, 500)).toBe('CLOSED');
    expect(evaluateAdmissionMode('OPEN', 45, 0, 50, 500, { highWatermark: 40, lowWatermark: 20, enforce: false })).toBe('OPEN');
    const bp = new BackpressureController({ strategy: 'reject', highWatermark: 40, lowWatermark: 20, maxPauseWaiters: 10, pauseTimeoutMs: 100 });
    expect(bp.shouldReject({ pending: 40, queueBytes: 0, maxPending: 50, maxBytes: 1000 })).toBe(true);
    expect(bp.shouldReject({ pending: 30, queueBytes: 0, maxPending: 50, maxBytes: 1000 })).toBe(true);
    expect(bp.shouldReject({ pending: 20, queueBytes: 0, maxPending: 50, maxBytes: 1000 })).toBe(false);
    bp.forceClose();
    expect(bp.admission).toBe('CLOSED');
    bp.open();
    expect(bp.admission).toBe('OPEN');

    const bus = new EventBus(2);
    const seen: string[] = [];
    const off = bus.on((e) => seen.push(e.type));
    bus.on(() => {
      throw new Error('subscriber crash');
    });
    bus.emit({ type: 'pool.started', at: 1 });
    bus.emit({ type: 'pool.closed', at: 2 });
    bus.emit({ type: 'job.completed', at: 3 });
    expect(seen).toHaveLength(3);
    expect(bus.history()).toHaveLength(2);
    off();
  });

  it('config, errors, json, ipc, and discovery parsers handle edge cases', async () => {
    const cfg = resolveConfig({ queue: { maxPending: 5 }, backpressure: { highWatermark: 40, lowWatermark: 20 } });
    expect(cfg.backpressure.highWatermark).toBe(5);
    expect(cfg.backpressure.lowWatermark).toBe(4);
    expect(() => resolveConfig({ queue: { maxPending: 0 }, backpressure: { highWatermark: 0, lowWatermark: 0 } })).toThrow();
    expect(() => resolveConfig({ optimization: { oversubscription: { enabled: true, maxFactor: 0 } } })).toThrow();
    expect(() => resolveConfig({ optimization: { exploration: { step: 0, warmupMs: 1, measurementMs: 1, minSamples: 1, minimumGain: 0.05, cooldownMs: 1 } } })).toThrow();

    expect(admissionUnknown('x').code).toBe('ADMISSION_UNKNOWN');
    expect(queueFull(1, 'watermark').detail).toBe('watermark');
    expect(invalidInput('bad').code).toBe('INVALID_INPUT');
    expect(storageUnavailable().code).toBe('STORAGE_UNAVAILABLE');
    expect(unsupportedCapability('x').code).toBe('UNSUPPORTED_CAPABILITY');
    expect(workerUnavailable('w').code).toBe('WORKER_UNAVAILABLE');

    expect(isJsonValue(new Date())).toBe(false);
    expect(isJsonValue(Number.NaN)).toBe(false);
    expect(isJsonValue([1, { a: true }])).toBe(true);
    expect(() => assertJsonValue(() => undefined)).toThrow(TypeError);
    assertJsonValue({ ok: 1 });
    expect(estimateJsonBytes({ a: 1 })).toBeGreaterThan(0);

    expect(parseWorkerMessage(null)).toBeNull();
    expect(parseWorkerMessage({ v: 2, type: 'ready' })).toBeNull();
    expect(parseWorkerMessage({ v: 1, type: 'ready' })).toBeNull();
    expect(parseWorkerMessage({ v: 1, type: 'ready', instanceId: 'i' })?.type).toBe('ready');
    expect(parseWorkerMessage({ v: 1, type: 'completed', jobId: '1' })).toBeNull();
    expect(parseWorkerMessage({ v: 1, type: 'completed', jobId: '1', leaseToken: 't', generation: 1, result: [], cpuTimeUs: 123 })).toMatchObject({ cpuTimeUs: 123 });
    expect(parseWorkerMessage({ v: 1, type: 'failed', jobId: '1' })).toBeNull();
    expect(parseWorkerMessage({ v: 1, type: 'failed', jobId: '1', leaseToken: 't', generation: 1, error: { code: 'E', message: 'm', retryable: false }, cpuTimeUs: 50 })?.type).toBe('failed');
    expect(parseWorkerMessage({ v: 1, type: 'log', level: 'debug', message: 'x' })).toBeNull();
    expect(parseWorkerMessage({ v: 1, type: 'log', level: 'info', message: 'hi' })?.type).toBe('log');
    expect(parseWorkerMessage({ v: 1, type: 'unknown' })).toBeNull();
    const circ: Record<string, unknown> = {};
    circ['self'] = circ;
    expect(estimateMessageBytes(circ)).toBe(Number.POSITIVE_INFINITY);

    expect(parseCpuList('')).toBeNull();
    expect(parseCpuList('5-2')).toBeNull();
    expect(parseCpuList('abc')).toBeNull();
    expect(parseCpuList('0,2-3')).toEqual([0, 2, 3]);
    expect(parsePsiAvg10('some avg10=26.06 avg60=24.40 avg300=22.72 total=123')).toBeCloseTo(26.06);
    expect(parsePsiAvg10('invalid')).toBeNull();
    expect(parseCgroupV2CpuStat('nr_periods 100\nnr_throttled 12\nthrottled_usec 45000\n')).toEqual({
      throttledPeriods: 12,
      throttledUsec: 45000,
    });

    // Artifact errors
    const tmp = await fs.mkdtemp(path.join(os.tmpdir(), 'yav-art-'));
    try {
      await expect(resolveAuthorizedHandlerPath(path.join(tmp, 'missing.js'), [tmp])).rejects.toThrow();
      await expect(resolveAuthorizedHandlerPath(tmp, [tmp])).rejects.toThrow();
      await expect(resolveAuthorizedHandlerPath(new URL('https://example.com/a.js'), [tmp])).rejects.toThrow();
      const f = path.join(tmp, 'ok.js');
      await fs.writeFile(f, 'export default () => 1;');
      const ok = await resolveAuthorizedHandlerPath(new URL(`file://${f}`), [path.join(tmp, 'nope'), tmp]);
      expect(ok.digest).toHaveLength(64);
      await expect(resolveAuthorizedHandlerPath(f, [path.join(tmp, 'other')])).rejects.toThrow();
    } finally {
      await fs.rm(tmp, { recursive: true, force: true });
    }

    // Discovery synthetic cgroup v1 + non-linux
    const v1 = await discoverInfrastructure({
      platform: 'linux',
      fs: {
        readFile: async (p) => {
          if (p === '/proc/self/status') return 'Cpus_allowed_list:\t0-3\n';
          if (p === '/proc/self/cgroup') return '2:cpu:/g\n3:memory:/g\n4:pids:/g\n5:cpuset:/g\n';
          if (p === '/proc/self/mountinfo') return '1 1 0:1 / /sys/fs/cgroup/cpu rw - cgroup cgroup cpu\n';
          if (p.endsWith('cpu.cfs_quota_us')) return '50000\n';
          if (p.endsWith('cpu.cfs_period_us')) return '100000\n';
          if (p.endsWith('memory.limit_in_bytes')) return String(256 * 1024 * 1024);
          if (p.endsWith('pids.max')) return '64\n';
          if (p.endsWith('cpuset.cpus')) return '0-1\n';
          return null;
        },
      },
    });
    expect(v1.cgroupVersion).toBe('v1');
    expect(v1.effectiveCpuCapacity).toBeCloseTo(0.5);
    expect(v1.pidsMax).toBe(64);
    const darwin = await discoverInfrastructure({ platform: 'darwin', fs: { readFile: async () => null } });
    expect(darwin.quality).toBe('unknown');

    // Governor & budget edge cases
    const infra = await discoverInfrastructure();
    const b = computeResourceBudget(infra, {
      cpuTarget: 0.85,
      memoryReserveRatio: 0.2,
      absoluteMaxWorkers: 16,
      minWorkers: 1,
      allowOversubscription: true,
    });
    expect(b.safeConcurrencyCeiling).toBeGreaterThanOrEqual(1);
    const bNoOver = computeResourceBudget(infra, {
      cpuTarget: 0.85,
      memoryReserveRatio: 0.2,
      absoluteMaxWorkers: 16,
      minWorkers: 1,
      allowOversubscription: false,
    });
    expect(bNoOver.safeConcurrencyCeiling).toBeGreaterThanOrEqual(1);
    const gov = new ResourceGovernor(
      infra,
      resolveConfig().resources,
      { minWorkers: 1, configuredMaxWorkers: 'auto', absoluteMaxWorkers: 4, isolation: 'thread' },
    );
    expect(gov.tryReserveSlot()).toBe(true);
    gov.releaseReservation();
    gov.applySafetyVeto('mem');
    expect(gov.isVetoActive).toBe(true);
    expect(gov.targetConcurrency()).toBeLessThanOrEqual(4);
    gov.clearSafetyVeto();
    expect(gov.isVetoActive).toBe(false);
  });
});
