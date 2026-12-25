import type { ExplorationConfig } from '../contracts/config.js';
import {
  PerformanceEvaluator,
  RegressionDetector,
  type WindowMetrics,
} from './evaluator.js';

export interface HillClimbProposal {
  readonly slots: number;
  readonly reason: string;
  readonly isRollback?: boolean;
}

export type ExplorerPhase = 'BASELINE' | 'WARMUP' | 'MEASURING' | 'COOLDOWN';

export interface ExplorerInput {
  readonly now: number;
  readonly throughput: number;
  readonly samples: number;
  readonly successRate?: number;
  readonly p95WallMs?: number;
  readonly backlog: number;
  readonly safetyOk: boolean;
  readonly maxSlots?: number;
  readonly minSlots?: number;
}

/**
 * Concurrency explorer implementing safe hill-climbing with warmup, measurement,
 * regression rollback, cooldown, and bidirectional exploration (F14).
 */
export class ConcurrencyExplorer {
  private currentSlots: number;
  private best: WindowMetrics | null = null;
  private phase: ExplorerPhase = 'BASELINE';
  private phaseStartedAt = 0;
  private direction: 1 | -1 = 1;
  private consecutiveRejections = 0;
  private readonly evaluator: PerformanceEvaluator;
  private readonly regressionDetector: RegressionDetector;

  constructor(
    initialSlots: number,
    private minSlots: number,
    private maxSlots: number,
    private readonly config: ExplorationConfig,
    private readonly rollbackOnRegression = true,
  ) {
    this.currentSlots = Math.min(maxSlots, Math.max(minSlots, initialSlots));
    this.evaluator = new PerformanceEvaluator(config.minimumGain);
    this.regressionDetector = new RegressionDetector(1);
  }

  get slots(): number {
    return this.currentSlots;
  }

  get currentPhase(): ExplorerPhase {
    return this.phase;
  }

  get bestKnown(): WindowMetrics | null {
    return this.best;
  }

  setBounds(minSlots: number, maxSlots: number): void {
    this.minSlots = Math.max(1, minSlots);
    this.maxSlots = Math.max(this.minSlots, maxSlots);
    if (this.currentSlots > this.maxSlots) {
      this.currentSlots = this.maxSlots;
    }
    if (this.currentSlots < this.minSlots) {
      this.currentSlots = this.minSlots;
    }
    if (this.best && this.best.slots > this.maxSlots) {
      this.best = null;
      this.phase = 'BASELINE';
    }
  }

  /**
   * Safety loop veto — immediately drops concurrency and enters cooldown.
   */
  vetoTo(slots: number, now: number): void {
    this.currentSlots = Math.min(this.maxSlots, Math.max(this.minSlots, slots));
    this.phase = 'COOLDOWN';
    this.phaseStartedAt = now;
    this.best = null;
    this.direction = 1;
    this.consecutiveRejections = 0;
    this.regressionDetector.reset();
  }

  propose(input: ExplorerInput): { proposal: HillClimbProposal | null; resetWindow: boolean } {
    if (input.minSlots !== undefined || input.maxSlots !== undefined) {
      this.setBounds(input.minSlots ?? this.minSlots, input.maxSlots ?? this.maxSlots);
    }
    if (!input.safetyOk) return { proposal: null, resetWindow: false };
    // Never treat absence of backlog as regression or spawn extra workers.
    if (input.backlog <= 0 && input.samples < this.config.minSamples) {
      return { proposal: null, resetWindow: false };
    }

    if (this.phaseStartedAt === 0) {
      this.phaseStartedAt = input.now;
      return { proposal: null, resetWindow: true };
    }

    const elapsed = input.now - this.phaseStartedAt;

    if (this.phase === 'COOLDOWN') {
      const effectiveCooldown =
        this.config.cooldownMs * Math.pow(2, Math.min(this.consecutiveRejections, 3));
      if (elapsed < effectiveCooldown) {
        return { proposal: null, resetWindow: false };
      }
      if (input.backlog <= 0) {
        return { proposal: null, resetWindow: false };
      }
      this.phase = this.best ? 'MEASURING' : 'BASELINE';
      this.phaseStartedAt = input.now;
      return { proposal: null, resetWindow: true };
    }

    if (this.phase === 'WARMUP') {
      if (elapsed < this.config.warmupMs) {
        return { proposal: null, resetWindow: false };
      }
      this.phase = 'MEASURING';
      this.phaseStartedAt = input.now;
      return { proposal: null, resetWindow: true };
    }

    // BASELINE or MEASURING: wait for sufficient window & samples.
    if (elapsed < this.config.measurementMs && input.samples < this.config.minSamples) {
      return { proposal: null, resetWindow: false };
    }
    if (input.samples < Math.max(1, Math.floor(this.config.minSamples / 2))) {
      return { proposal: null, resetWindow: false };
    }

    const candidate: WindowMetrics = {
      slots: this.currentSlots,
      throughputPerSec: input.throughput,
      samples: input.samples,
      successRate: input.successRate ?? 1,
      p95WallMs: input.p95WallMs ?? 0,
      measuredAt: input.now,
    };

    if (this.phase === 'BASELINE' || !this.best) {
      this.best = candidate;
      const next = Math.min(
        this.maxSlots,
        Math.max(this.minSlots, this.currentSlots + this.direction * this.config.step),
      );
      if (next === this.currentSlots || input.backlog <= 0) {
        this.phase = 'COOLDOWN';
        this.phaseStartedAt = input.now;
        return { proposal: null, resetWindow: true };
      }
      this.currentSlots = next;
      this.phase = 'WARMUP';
      this.phaseStartedAt = input.now;
      return {
        proposal: { slots: next, reason: `explore_from_baseline (${candidate.slots} -> ${next})` },
        resetWindow: true,
      };
    }

    // MEASURING after a probe (or re-evaluating current best)
    if (candidate.slots === this.best.slots) {
      const prevTp = this.best.throughputPerSec;
      const drift =
        prevTp > 0 ? (candidate.throughputPerSec - prevTp) / prevTp : 0;
      // Detect dynamic workload shift (e.g. wait-heavy -> cpu-bound) and adapt direction.
      if (Math.abs(drift) > 0.2) {
        this.consecutiveRejections = 0;
        this.direction = drift < -0.2 && this.currentSlots > this.minSlots ? -1 : 1;
      }
      this.best = candidate;
      if (input.backlog <= 0) {
        this.phase = 'COOLDOWN';
        this.phaseStartedAt = input.now;
        return { proposal: null, resetWindow: true };
      }
      const next = Math.min(
        this.maxSlots,
        Math.max(this.minSlots, this.currentSlots + this.direction * this.config.step),
      );
      if (next === this.currentSlots) {
        this.direction = this.direction === 1 ? -1 : 1;
        this.phase = 'COOLDOWN';
        this.phaseStartedAt = input.now;
        return { proposal: null, resetWindow: true };
      }
      this.currentSlots = next;
      this.phase = 'WARMUP';
      this.phaseStartedAt = input.now;
      return {
        proposal: { slots: next, reason: `explore_step (${candidate.slots} -> ${next})` },
        resetWindow: true,
      };
    }

    const decision = this.evaluator.compare(this.best, candidate);
    const shouldRollback = this.regressionDetector.record(decision.verdict);

    if (decision.verdict === 'accept') {
      this.best = candidate;
      this.consecutiveRejections = 0;
      const next = Math.min(
        this.maxSlots,
        Math.max(this.minSlots, this.currentSlots + this.direction * this.config.step),
      );
      if (next === this.currentSlots || input.backlog <= 0) {
        this.phase = 'COOLDOWN';
        this.phaseStartedAt = input.now;
        return { proposal: null, resetWindow: true };
      }
      this.currentSlots = next;
      this.phase = 'WARMUP';
      this.phaseStartedAt = input.now;
      return {
        proposal: {
          slots: next,
          reason: `accepted_${decision.reason}; explore (${candidate.slots} -> ${next})`,
        },
        resetWindow: true,
      };
    }

    // Reject or regress: rollback to best, reverse direction, and back off cooldown to avoid oscillation.
    this.consecutiveRejections += 1;
    const rollbackTarget = Math.min(this.maxSlots, Math.max(this.minSlots, this.best.slots));
    this.direction = this.direction === 1 ? -1 : 1;
    this.phase = 'COOLDOWN';
    this.phaseStartedAt = input.now;
    if (this.rollbackOnRegression && rollbackTarget !== this.currentSlots) {
      this.currentSlots = rollbackTarget;
      return {
        proposal: {
          slots: rollbackTarget,
          reason: `rollback_${decision.reason}${shouldRollback ? '_confirmed' : ''}`,
          isRollback: true,
        },
        resetWindow: true,
      };
    }
    return { proposal: null, resetWindow: true };
  }
}

/**
 * Backward-compatible wrapper preserving the 0.2.0 HillClimber API.
 */
export class HillClimber {
  private readonly explorer: ConcurrencyExplorer;

  constructor(
    initialSlots: number,
    minSlots: number,
    maxSlots: number,
    cooldownMs: number,
    minSamples: number,
  ) {
    this.explorer = new ConcurrencyExplorer(initialSlots, minSlots, maxSlots, {
      step: 1,
      warmupMs: 0,
      measurementMs: 0,
      minSamples,
      minimumGain: 0.05,
      cooldownMs,
    });
  }

  get slots(): number {
    return this.explorer.slots;
  }

  propose(input: {
    now: number;
    throughput: number;
    samples: number;
    backlog: number;
    safetyOk: boolean;
  }): HillClimbProposal | null {
    return this.explorer.propose(input).proposal;
  }

  vetoTo(slots: number, now: number): void {
    this.explorer.vetoTo(slots, now);
  }
}
