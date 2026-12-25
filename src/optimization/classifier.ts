import type { ProfileSnapshot } from './profiler.js';

export type WorkloadClass = 'UNKNOWN' | 'CPU_BOUND' | 'MIXED' | 'WAIT_HEAVY';
export type EstimatedWaitSource = 'NONE' | 'IO_OR_IDLE' | 'CPU_CONTENTION' | 'UNKNOWN';

export interface ClassificationContext {
  readonly activeWorkers?: number;
  readonly effectiveCores?: number;
  readonly aggregateCpuUtilization?: number | null;
  readonly cpuPressureSomeAvg10?: number | null;
  readonly throttled?: boolean;
}

export interface ClassificationResult {
  readonly kind: WorkloadClass;
  /** Confidence between 0 and 1 based on sample count and CPU telemetry availability. */
  readonly confidence: number;
  readonly sampleCount: number;
  /** Raw unclamped EWMA cpu/wall ratio. */
  readonly cpuToWallRatio: number | null;
  /** Contention-adjusted cpu/wall ratio when oversubscribed under CPU saturation. */
  readonly adjustedCpuToWallRatio: number | null;
  /** Best-effort distinction between CPU scheduler contention and I/O or idle waiting. */
  readonly estimatedWaitSource: EstimatedWaitSource;
  readonly reason: string;
}

/**
 * Probabilistic, conservative, contention-aware workload classifier.
 * Note: wall - cpu difference estimates waiting time, which may reflect I/O, scheduler delay,
 * GC, or contention — it does NOT prove pure I/O. When activeWorkers > effectiveCores,
 * scheduler contention is accounted for so CPU-bound workloads are not misclassified as MIXED.
 */
export class WorkloadClassifier {
  constructor(private readonly minSamples = 5) {}

  classify(
    profile: ProfileSnapshot | null,
    context: ClassificationContext = {},
  ): ClassificationResult {
    if (!profile || profile.samples < this.minSamples || profile.cpuToWallRatio === null) {
      return {
        kind: 'UNKNOWN',
        confidence: 0,
        sampleCount: profile?.samples ?? 0,
        cpuToWallRatio: profile?.cpuToWallRatio ?? null,
        adjustedCpuToWallRatio: null,
        estimatedWaitSource: 'UNKNOWN',
        reason: 'insufficient_samples_or_cpu_telemetry',
      };
    }

    const ratio = profile.cpuToWallRatio;
    const confidence = Math.min(1, profile.cpuSamples / Math.max(this.minSamples * 3, 15));
    const activeWorkers = context.activeWorkers ?? 1;
    const effectiveCores = Math.max(0.1, context.effectiveCores ?? 1);
    const contentionFactor = activeWorkers > effectiveCores ? activeWorkers / effectiveCores : 1;
    const adjustedRatio = ratio * contentionFactor;

    const severePressure =
      context.throttled === true ||
      (context.cpuPressureSomeAvg10 !== null &&
        context.cpuPressureSomeAvg10 !== undefined &&
        context.cpuPressureSomeAvg10 >= 50);
    const pressureHigh =
      severePressure ||
      (context.cpuPressureSomeAvg10 !== null &&
        context.cpuPressureSomeAvg10 !== undefined &&
        context.cpuPressureSomeAvg10 >= 25);
    const aggHigh =
      context.aggregateCpuUtilization !== null &&
      context.aggregateCpuUtilization !== undefined &&
      context.aggregateCpuUtilization >= 0.7;

    if (ratio >= 0.75) {
      return {
        kind: 'CPU_BOUND',
        confidence,
        sampleCount: profile.samples,
        cpuToWallRatio: ratio,
        adjustedCpuToWallRatio: ratio,
        estimatedWaitSource: 'NONE',
        reason: `cpu/wall=${ratio.toFixed(2)} >= 0.75`,
      };
    }

    // Distinguish CPU scheduler contention from genuine I/O wait when oversubscribed.
    const isContended =
      contentionFactor > 1.05 &&
      ratio > 0.15 &&
      (aggHigh || adjustedRatio >= 0.75 || (pressureHigh && adjustedRatio >= 0.6));

    if (isContended && adjustedRatio >= 0.75) {
      return {
        kind: 'CPU_BOUND',
        confidence: Math.max(0.4, confidence * 0.85),
        sampleCount: profile.samples,
        cpuToWallRatio: ratio,
        adjustedCpuToWallRatio: adjustedRatio,
        estimatedWaitSource: 'CPU_CONTENTION',
        reason: `cpu/wall=${ratio.toFixed(2)} adjusted=${adjustedRatio.toFixed(2)} (workers=${activeWorkers}, cores=${effectiveCores.toFixed(2)})`,
      };
    }

    // Under severe host CPU contention or throttling, never classify low cpu/wall as I/O wait.
    if (severePressure && ratio <= 0.25 && ratio > 0.02) {
      return {
        kind: 'UNKNOWN',
        confidence: Math.min(0.35, confidence * 0.4),
        sampleCount: profile.samples,
        cpuToWallRatio: ratio,
        adjustedCpuToWallRatio: adjustedRatio,
        estimatedWaitSource: 'CPU_CONTENTION',
        reason: `cpu/wall=${ratio.toFixed(2)} under severe CPU pressure/throttling (cannot attribute wait to I/O)`,
      };
    }

    if (ratio <= 0.25 && !isContended) {
      return {
        kind: 'WAIT_HEAVY',
        confidence,
        sampleCount: profile.samples,
        cpuToWallRatio: ratio,
        adjustedCpuToWallRatio: adjustedRatio,
        estimatedWaitSource: 'IO_OR_IDLE',
        reason: `cpu/wall=${ratio.toFixed(2)} <= 0.25 (estimated wait-dominated)`,
      };
    }

    return {
      kind: 'MIXED',
      confidence,
      sampleCount: profile.samples,
      cpuToWallRatio: ratio,
      adjustedCpuToWallRatio: adjustedRatio,
      estimatedWaitSource: isContended || (contentionFactor > 1.05 && adjustedRatio >= 0.65)
        ? 'CPU_CONTENTION'
        : 'IO_OR_IDLE',
      reason: isContended
        ? `0.25 < cpu/wall=${ratio.toFixed(2)} < 0.75 (adjusted=${adjustedRatio.toFixed(2)}, contended)`
        : `0.25 < cpu/wall=${ratio.toFixed(2)} < 0.75`,
    };
  }
}
