export interface WindowMetrics {
  readonly slots: number;
  readonly throughputPerSec: number;
  readonly samples: number;
  readonly successRate: number;
  readonly p95WallMs: number;
  readonly measuredAt: number;
}

export interface EvaluationDecision {
  readonly verdict: 'accept' | 'reject' | 'regress' | 'inconclusive';
  readonly gainRatio: number;
  readonly reason: string;
}

export class PerformanceEvaluator {
  constructor(
    private readonly minimumGain = 0.05,
    private readonly minSuccessRate = 0.9,
    private readonly maxLatencyRegressionFactor = 3.0,
  ) {}

  compare(baseline: WindowMetrics, candidate: WindowMetrics): EvaluationDecision {
    if (candidate.successRate < this.minSuccessRate && candidate.successRate < baseline.successRate) {
      return {
        verdict: 'regress',
        gainRatio: -1,
        reason: `success_rate_drop (${candidate.successRate.toFixed(2)} < ${baseline.successRate.toFixed(2)})`,
      };
    }
    if (
      baseline.p95WallMs > 0 &&
      candidate.p95WallMs > baseline.p95WallMs * this.maxLatencyRegressionFactor &&
      candidate.throughputPerSec <= baseline.throughputPerSec * (1 + this.minimumGain)
    ) {
      return {
        verdict: 'regress',
        gainRatio:
          baseline.throughputPerSec > 0
            ? (candidate.throughputPerSec - baseline.throughputPerSec) / baseline.throughputPerSec
            : 0,
        reason: `p95_latency_regression (${candidate.p95WallMs.toFixed(0)}ms vs ${baseline.p95WallMs.toFixed(0)}ms)`,
      };
    }
    if (baseline.throughputPerSec <= 0) {
      return candidate.throughputPerSec > 0
        ? { verdict: 'accept', gainRatio: 1, reason: 'initial_positive_throughput' }
        : { verdict: 'inconclusive', gainRatio: 0, reason: 'zero_throughput' };
    }
    const gainRatio =
      (candidate.throughputPerSec - baseline.throughputPerSec) / baseline.throughputPerSec;
    if (gainRatio >= this.minimumGain) {
      return {
        verdict: 'accept',
        gainRatio,
        reason: `throughput_gain=${(gainRatio * 100).toFixed(1)}% >= ${(this.minimumGain * 100).toFixed(1)}%`,
      };
    }
    if (gainRatio <= -this.minimumGain) {
      return {
        verdict: 'regress',
        gainRatio,
        reason: `throughput_regression=${(gainRatio * 100).toFixed(1)}%`,
      };
    }
    return {
      verdict: 'reject',
      gainRatio,
      reason: `gain_below_threshold=${(gainRatio * 100).toFixed(1)}%`,
    };
  }
}

export class RegressionDetector {
  private consecutiveRegressions = 0;

  constructor(private readonly threshold = 1) {}

  record(verdict: EvaluationDecision['verdict']): boolean {
    if (verdict === 'regress') {
      this.consecutiveRegressions += 1;
      return this.consecutiveRegressions >= this.threshold;
    }
    this.consecutiveRegressions = 0;
    return false;
  }

  reset(): void {
    this.consecutiveRegressions = 0;
  }
}

export interface StableConfigEntry {
  readonly contextKey: string;
  readonly slots: number;
  readonly throughputPerSec: number;
  readonly updatedAt: number;
}

export class StableConfigurationStore {
  private readonly entries = new Map<string, StableConfigEntry>();

  get(contextKey: string): StableConfigEntry | null {
    return this.entries.get(contextKey) ?? null;
  }

  set(entry: StableConfigEntry): void {
    this.entries.set(entry.contextKey, entry);
  }

  invalidate(contextKey: string): void {
    this.entries.delete(contextKey);
  }

  clear(): void {
    this.entries.clear();
  }
}
