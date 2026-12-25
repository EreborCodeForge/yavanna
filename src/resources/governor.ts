import type { ResourceConfig } from '../contracts/config.js';
import type { InfraSnapshot } from './discovery.js';
import { computeResourceBudget, type ResourceBudget } from './budget.js';

export interface GovernorSnapshot {
  readonly effectiveCpuCapacity: number;
  readonly eligibleLogicalCpus: number;
  readonly resourceBudget: ResourceBudget;
  readonly configuredMaxWorkers: number | 'auto';
  readonly safeConcurrencyCeiling: number;
  readonly desiredConcurrency: number;
  readonly actualConcurrency: number;
  readonly reservedSlots: number;
  readonly enforcementMode: 'cooperative' | 'cgroup-hard';
  readonly safetyVetoActive: boolean;
  readonly vetoReason?: string;
}

export class ResourceGovernor {
  private reserved = 0;
  private actual = 0;
  private desired: number;
  private budget: ResourceBudget;
  private infra: InfraSnapshot;
  private safetyVeto = false;
  private vetoReason: string | undefined;

  constructor(
    infra: InfraSnapshot,
    private readonly resourceConfig: ResourceConfig,
    private readonly options: {
      readonly minWorkers: number;
      readonly configuredMaxWorkers: number | 'auto';
      readonly absoluteMaxWorkers: number;
      readonly isolation: 'process' | 'thread' | 'container' | 'remote' | 'wasm';
    },
  ) {
    this.infra = infra;
    this.budget = this.compute(infra);
    this.desired = Math.max(
      this.options.minWorkers,
      Math.min(this.safeCeiling(), Math.ceil(infra.effectiveCpuCapacity)),
    );
  }

  private compute(infra: InfraSnapshot): ResourceBudget {
    const perWorker =
      this.options.isolation === 'thread'
        ? this.resourceConfig.estimatedThreadRssBytes
        : this.resourceConfig.estimatedProcessRssBytes;
    return computeResourceBudget(infra, {
      cpuTarget: 0.85,
      memoryReserveRatio: this.resourceConfig.memoryReserveRatio,
      absoluteMaxWorkers: this.options.absoluteMaxWorkers,
      minWorkers: this.options.minWorkers,
      allowOversubscription: this.resourceConfig.maxOversubscriptionFactor > 1,
      maxOversubscriptionFactor: this.resourceConfig.maxOversubscriptionFactor,
      controlPlaneHeadroomBytes: this.resourceConfig.controlPlaneHeadroomBytes,
      estimatedWorkerRssBytes: perWorker,
    });
  }

  updateInfra(infra: InfraSnapshot): ResourceBudget {
    this.infra = infra;
    this.budget = this.compute(infra);
    // Clamp desired concurrency if quotas shrank dynamically.
    const ceiling = this.effectiveCeiling();
    if (this.desired > ceiling) {
      this.desired = Math.max(this.options.minWorkers, ceiling);
    }
    return this.budget;
  }

  /**
   * Hard safety ceiling computed from OS resources & governor config (overrides cannot exceed this).
   */
  safeCeiling(): number {
    return this.budget.safeConcurrencyCeiling;
  }

  /**
   * Effective ceiling combining configuredMaxWorkers (if numeric) with safeConcurrencyCeiling.
   * Numeric maxWorkers is a requested ceiling, never a guarantee to exceed safety limits (F10).
   */
  effectiveCeiling(): number {
    const safe = this.safeCeiling();
    if (this.options.configuredMaxWorkers === 'auto') {
      return safe;
    }
    return Math.max(
      this.options.minWorkers,
      Math.min(this.options.configuredMaxWorkers, safe, this.options.absoluteMaxWorkers),
    );
  }

  setDesiredConcurrency(slots: number): number {
    if (this.safetyVeto) {
      this.desired = this.options.minWorkers;
      return this.desired;
    }
    this.desired = Math.max(this.options.minWorkers, Math.min(this.effectiveCeiling(), Math.floor(slots)));
    return this.desired;
  }

  applySafetyVeto(reason: string): void {
    this.safetyVeto = true;
    this.vetoReason = reason;
    this.desired = this.options.minWorkers;
  }

  clearSafetyVeto(): void {
    this.safetyVeto = false;
    this.vetoReason = undefined;
  }

  get isVetoActive(): boolean {
    return this.safetyVeto;
  }

  targetConcurrency(): number {
    if (this.safetyVeto) return this.options.minWorkers;
    if (this.options.configuredMaxWorkers === 'auto') {
      return Math.max(this.options.minWorkers, Math.min(this.desired, this.effectiveCeiling()));
    }
    return this.effectiveCeiling();
  }

  /**
   * Atomically reserve a slot for spawning a new worker instance.
   */
  tryReserveSlot(): boolean {
    if (this.actual + this.reserved >= this.targetConcurrency()) {
      return false;
    }
    this.reserved += 1;
    return true;
  }

  commitReservation(): void {
    if (this.reserved > 0) this.reserved -= 1;
    this.actual += 1;
  }

  releaseReservation(): void {
    if (this.reserved > 0) this.reserved -= 1;
  }

  releaseActual(): void {
    if (this.actual > 0) this.actual -= 1;
  }

  syncActual(count: number): void {
    this.actual = Math.max(0, count);
  }

  snapshot(): GovernorSnapshot {
    return {
      effectiveCpuCapacity: this.infra.effectiveCpuCapacity,
      eligibleLogicalCpus: this.infra.eligibleLogicalCpus,
      resourceBudget: this.budget,
      configuredMaxWorkers: this.options.configuredMaxWorkers,
      safeConcurrencyCeiling: this.safeCeiling(),
      desiredConcurrency: this.desired,
      actualConcurrency: this.actual,
      reservedSlots: this.reserved,
      enforcementMode: this.budget.enforcementMode,
      safetyVetoActive: this.safetyVeto,
      ...(this.vetoReason !== undefined ? { vetoReason: this.vetoReason } : {}),
    };
  }
}
