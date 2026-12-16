import type { SupervisionConfig } from '../contracts/config.js';
import type { Clock } from '../contracts/types.js';

export interface RestartDecision {
  readonly allowed: boolean;
  readonly reason: string;
  readonly backoffMs: number;
}

interface RestartBucket {
  timestamps: number[];
  cooldownUntil: number;
  everSpawned: boolean;
}

export class RestartGuard {
  private readonly global: RestartBucket = { timestamps: [], cooldownUntil: 0, everSpawned: false };
  private readonly byVersion = new Map<string, RestartBucket>();
  private inFlight = new Set<string>();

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
      bucket = { timestamps: [], cooldownUntil: 0, everSpawned: false };
      this.byVersion.set(key, bucket);
    }
    return bucket;
  }

  private prune(bucket: RestartBucket, now: number): void {
    bucket.timestamps = bucket.timestamps.filter((t) => now - t <= this.config.restartWindowMs);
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
   * Authorize a spawn. First-ever spawn for a version bypasses restart budget.
   * Subsequent spawns (including after all instances died) consume the budget.
   */
  authorize(name: string, version: string, opts: { existingInstances: number } = { existingInstances: 0 }): RestartDecision {
    const now = this.clock();
    const key = this.key(name, version);
    if (this.inFlight.has(key)) {
      return { allowed: false, reason: 'restart_in_flight', backoffMs: 0 };
    }

    const bucket = this.bucket(name, version);
    this.prune(bucket, now);
    this.prune(this.global, now);

    const isFirstEver = !bucket.everSpawned && opts.existingInstances === 0;
    if (isFirstEver) {
      return { allowed: true, reason: 'first_spawn', backoffMs: 0 };
    }

    if (now < bucket.cooldownUntil || now < this.global.cooldownUntil) {
      return {
        allowed: false,
        reason: 'cooldown',
        backoffMs: Math.max(bucket.cooldownUntil, this.global.cooldownUntil) - now,
      };
    }

    if (bucket.timestamps.length >= this.config.maxRestarts) {
      return { allowed: false, reason: 'version_restart_budget_exhausted', backoffMs: 0 };
    }
    if (this.global.timestamps.length >= this.config.maxRestarts * 4) {
      return { allowed: false, reason: 'global_restart_budget_exhausted', backoffMs: 0 };
    }

    const backoffMs = this.backoff(bucket.timestamps.length);
    return { allowed: true, reason: 'authorized', backoffMs };
  }

  begin(name: string, version: string): void {
    this.inFlight.add(this.key(name, version));
  }

  /** Record a successful first spawn without consuming restart budget. */
  markSpawned(name: string, version: string): void {
    const bucket = this.bucket(name, version);
    bucket.everSpawned = true;
    this.inFlight.delete(this.key(name, version));
  }

  commit(name: string, version: string, backoffMs: number): void {
    const now = this.clock();
    const key = this.key(name, version);
    this.inFlight.delete(key);
    const bucket = this.bucket(name, version);
    bucket.everSpawned = true;
    bucket.timestamps.push(now);
    bucket.cooldownUntil = now + backoffMs;
    this.global.timestamps.push(now);
    this.global.everSpawned = true;
    this.global.cooldownUntil = now + Math.min(backoffMs, this.config.initialBackoffMs);
  }

  abort(name: string, version: string): void {
    this.inFlight.delete(this.key(name, version));
  }

  snapshot(): { global: number; versions: Record<string, number> } {
    const now = this.clock();
    this.prune(this.global, now);
    const versions: Record<string, number> = {};
    for (const [key, bucket] of this.byVersion) {
      this.prune(bucket, now);
      versions[key] = bucket.timestamps.length;
    }
    return { global: this.global.timestamps.length, versions };
  }
}
