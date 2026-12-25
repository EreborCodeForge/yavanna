import type { SupervisionConfig } from '../contracts/config.js';
import type { Clock, RestartBudgetState, SpawnReason } from '../contracts/types.js';

export interface RestartDecision {
  readonly allowed: boolean;
  readonly reason: string;
  readonly backoffMs: number;
  readonly consumesBudget: boolean;
}

interface RestartBucket {
  timestamps: number[];
  cooldownUntil: number;
  everSpawned: boolean;
  consecutiveStartupFailures: number;
}

const FAILURE_RECOVERY_REASONS = new Set<SpawnReason>([
  'CRASH_RECOVERY',
  'TIMEOUT_RECOVERY',
  'HEALTH_RECOVERY',
]);

export function isFailureRecoveryReason(reason: SpawnReason): boolean {
  return FAILURE_RECOVERY_REASONS.has(reason);
}

export class RestartGuard {
  private readonly global: RestartBucket = {
    timestamps: [],
    cooldownUntil: 0,
    everSpawned: false,
    consecutiveStartupFailures: 0,
  };
  private readonly byVersion = new Map<string, RestartBucket>();
  private globalSpawnTimestamps: number[] = [];
  private readonly inFlight = new Set<string>();

  constructor(
    private readonly config: SupervisionConfig,
    private readonly clock: Clock,
  ) {}

  private key(name: string, version: string): string {
    return `${name}@${version}`;
  }

  private bucket(name: string, version: string): RestartBucket {
    const key = this.key(name, version);
    let bucket = this.byVersion.get(key);
    if (!bucket) {
      bucket = {
        timestamps: [],
        cooldownUntil: 0,
        everSpawned: false,
        consecutiveStartupFailures: 0,
      };
      this.byVersion.set(key, bucket);
    }
    return bucket;
  }

  private prune(bucket: RestartBucket, now: number): void {
    bucket.timestamps = bucket.timestamps.filter((t) => now - t <= this.config.restartWindowMs);
  }

  private pruneSpawns(now: number): void {
    const windowMs = this.config.spawnWindowMs ?? 60_000;
    this.globalSpawnTimestamps = this.globalSpawnTimestamps.filter((t) => now - t <= windowMs);
  }

  private backoff(attemptIndex: number): number {
    const exp = Math.min(
      this.config.maxBackoffMs,
      this.config.initialBackoffMs * 2 ** Math.max(0, attemptIndex),
    );
    if (!this.config.jitter) return exp;
    const jitter = Math.floor(Math.random() * Math.max(1, exp * 0.2));
    return Math.min(this.config.maxBackoffMs, exp + jitter);
  }

  hasHistory(name: string, version: string): boolean {
    return this.bucket(name, version).everSpawned;
  }

  /**
   * Authorize a spawn.
   * - Normal lifecycle spawns (INITIAL, SCALE_UP, IDLE_REPLACEMENT, VERSION_UPDATE) do NOT
   *   consume restart budget. They are still subject to global spawn churn rate limits and
   *   startup failure quarantine.
   * - Failure recovery spawns (CRASH_RECOVERY, TIMEOUT_RECOVERY, HEALTH_RECOVERY) consume
   *   restart budget and enforce exponential backoff + sliding window + cooldown.
   * - For backward compatibility, if `spawnReason` is omitted, falls back to the legacy
   *   `existingInstances === 0 && !everSpawned` rule.
   */
  authorize(
    name: string,
    version: string,
    opts: { existingInstances?: number; spawnReason?: SpawnReason } = {},
  ): RestartDecision {
    const now = this.clock();
    const key = this.key(name, version);
    if (this.inFlight.has(key)) {
      return { allowed: false, reason: 'restart_in_flight', backoffMs: 0, consumesBudget: false };
    }

    const bucket = this.bucket(name, version);
    this.prune(bucket, now);
    this.prune(this.global, now);
    this.pruneSpawns(now);

    const maxStartupFailures = this.config.maxStartupFailures ?? this.config.maxRestarts;
    if (bucket.consecutiveStartupFailures >= maxStartupFailures) {
      return {
        allowed: false,
        reason: 'startup_failure_budget_exhausted',
        backoffMs: 0,
        consumesBudget: false,
      };
    }

    const maxSpawns = this.config.maxSpawnsPerWindow ?? 64;
    if (this.globalSpawnTimestamps.length >= maxSpawns) {
      return {
        allowed: false,
        reason: 'global_spawn_rate_limited',
        backoffMs: this.config.initialBackoffMs,
        consumesBudget: false,
      };
    }

    if (opts.spawnReason !== undefined) {
      if (!isFailureRecoveryReason(opts.spawnReason)) {
        const isFirst = !bucket.everSpawned && (opts.existingInstances ?? 0) === 0;
        const backoffMs =
          bucket.consecutiveStartupFailures > 0
            ? this.backoff(bucket.consecutiveStartupFailures - 1)
            : 0;
        if (backoffMs > 0 && now < bucket.cooldownUntil) {
          return {
            allowed: false,
            reason: 'cooldown',
            backoffMs: bucket.cooldownUntil - now,
            consumesBudget: false,
          };
        }
        return {
          allowed: true,
          reason: isFirst ? 'first_spawn' : opts.spawnReason.toLowerCase(),
          backoffMs: 0,
          consumesBudget: false,
        };
      }
    } else {
      const isFirstEver = !bucket.everSpawned && (opts.existingInstances ?? 0) === 0;
      if (isFirstEver) {
        return { allowed: true, reason: 'first_spawn', backoffMs: 0, consumesBudget: false };
      }
    }

    if (now < bucket.cooldownUntil || now < this.global.cooldownUntil) {
      return {
        allowed: false,
        reason: 'cooldown',
        backoffMs: Math.max(bucket.cooldownUntil, this.global.cooldownUntil) - now,
        consumesBudget: true,
      };
    }

    if (bucket.timestamps.length >= this.config.maxRestarts) {
      return {
        allowed: false,
        reason: 'version_restart_budget_exhausted',
        backoffMs: 0,
        consumesBudget: true,
      };
    }
    if (this.global.timestamps.length >= this.config.maxRestarts * 4) {
      return {
        allowed: false,
        reason: 'global_restart_budget_exhausted',
        backoffMs: 0,
        consumesBudget: true,
      };
    }

    const backoffMs = this.backoff(bucket.timestamps.length);
    return { allowed: true, reason: 'authorized', backoffMs, consumesBudget: true };
  }

  begin(name: string, version: string): void {
    this.inFlight.add(this.key(name, version));
  }

  /** Record a successful normal spawn without consuming restart budget. */
  markSpawned(name: string, version: string): void {
    const now = this.clock();
    const bucket = this.bucket(name, version);
    bucket.everSpawned = true;
    bucket.consecutiveStartupFailures = 0;
    this.globalSpawnTimestamps.push(now);
    this.inFlight.delete(this.key(name, version));
  }

  /** Record a successful failure-recovery restart, consuming restart budget. */
  commit(name: string, version: string, backoffMs: number): void {
    const now = this.clock();
    const key = this.key(name, version);
    this.inFlight.delete(key);
    const bucket = this.bucket(name, version);
    bucket.everSpawned = true;
    bucket.consecutiveStartupFailures = 0;
    bucket.timestamps.push(now);
    bucket.cooldownUntil = now + backoffMs;
    this.global.timestamps.push(now);
    this.global.everSpawned = true;
    this.global.cooldownUntil = now + Math.min(backoffMs, this.config.initialBackoffMs);
    this.globalSpawnTimestamps.push(now);
  }

  /** Record a failed startup/spawn attempt. Returns true if startup budget is now exhausted. */
  recordStartupFailure(name: string, version: string): boolean {
    const now = this.clock();
    const key = this.key(name, version);
    this.inFlight.delete(key);
    const bucket = this.bucket(name, version);
    bucket.consecutiveStartupFailures += 1;
    bucket.cooldownUntil = now + this.backoff(bucket.consecutiveStartupFailures - 1);
    const maxStartupFailures = this.config.maxStartupFailures ?? this.config.maxRestarts;
    return bucket.consecutiveStartupFailures >= maxStartupFailures;
  }

  abort(name: string, version: string): void {
    this.inFlight.delete(this.key(name, version));
  }

  /** Reset restart and startup failure budget for a version (e.g. on explicit resume). */
  resetVersion(name: string, version: string): void {
    const key = this.key(name, version);
    const bucket = this.byVersion.get(key);
    if (bucket) {
      bucket.timestamps = [];
      bucket.cooldownUntil = 0;
      bucket.consecutiveStartupFailures = 0;
    }
    this.inFlight.delete(key);
  }

  exportState(): RestartBudgetState {
    const now = this.clock();
    this.prune(this.global, now);
    const versions: Record<
      string,
      {
        timestamps: number[];
        cooldownUntil: number;
        everSpawned: boolean;
        consecutiveStartupFailures: number;
      }
    > = {};
    for (const [k, b] of this.byVersion) {
      this.prune(b, now);
      versions[k] = {
        timestamps: [...b.timestamps],
        cooldownUntil: b.cooldownUntil,
        everSpawned: b.everSpawned,
        consecutiveStartupFailures: b.consecutiveStartupFailures,
      };
    }
    return {
      globalTimestamps: [...this.global.timestamps],
      globalCooldownUntil: this.global.cooldownUntil,
      versions,
    };
  }

  importState(state: RestartBudgetState): void {
    const now = this.clock();
    this.global.timestamps = state.globalTimestamps.filter(
      (t) => now - t <= this.config.restartWindowMs,
    );
    this.global.cooldownUntil = state.globalCooldownUntil;
    this.byVersion.clear();
    for (const [k, v] of Object.entries(state.versions)) {
      this.byVersion.set(k, {
        timestamps: v.timestamps.filter((t) => now - t <= this.config.restartWindowMs),
        cooldownUntil: v.cooldownUntil,
        everSpawned: v.everSpawned,
        consecutiveStartupFailures: v.consecutiveStartupFailures,
      });
    }
  }

  snapshot(): {
    global: number;
    versions: Record<string, number>;
    startupFailures: Record<string, number>;
  } {
    const now = this.clock();
    this.prune(this.global, now);
    const versions: Record<string, number> = {};
    const startupFailures: Record<string, number> = {};
    for (const [key, bucket] of this.byVersion) {
      this.prune(bucket, now);
      versions[key] = bucket.timestamps.length;
      startupFailures[key] = bucket.consecutiveStartupFailures;
    }
    return { global: this.global.timestamps.length, versions, startupFailures };
  }
}
