import type { StorageAdapter } from './storage.js';
import type { ExecutionAdapter } from './execution.js';
import type { Clock } from './types.js';

export interface QueueConfig {
  readonly maxPending: number;
  readonly maxOutstandingBytes: number;
  readonly maxPayloadBytes: number;
  readonly maxResultBytes: number;
  readonly leaseMs: number;
  readonly renewIntervalMs: number;
}

export interface BackpressureConfig {
  readonly strategy: 'reject' | 'pause';
  readonly highWatermark: number;
  readonly lowWatermark: number;
  readonly maxWaiters: number;
  readonly waitTimeoutMs: number;
}

export interface SupervisionConfig {
  readonly maxRestarts: number;
  readonly restartWindowMs: number;
  readonly initialBackoffMs: number;
  readonly maxBackoffMs: number;
  readonly jitter: boolean;
}

export interface ExecutionConfig {
  readonly adapter?: 'process' | 'thread' | ExecutionAdapter;
  readonly minWorkers: number;
  readonly maxWorkers: number | 'auto';
  readonly absoluteMaxWorkers: number;
  readonly startupTimeoutMs: number;
  readonly taskTimeoutMs: number;
  readonly maxLogBytes: number;
}

export interface RetryConfig {
  readonly maxAttempts: number;
  readonly requireSafeRetry: boolean;
}

export interface SafetyConfig {
  readonly failClosed: boolean;
  readonly allowVolatileFallback: boolean;
}

export interface AdaptiveWorkerPoolOptions {
  readonly namespace?: string;
  readonly storage?: StorageAdapter;
  readonly execution?: Partial<ExecutionConfig> & {
    readonly adapter?: 'process' | 'thread' | ExecutionAdapter;
  };
  readonly queue?: Partial<QueueConfig>;
  readonly backpressure?: Partial<BackpressureConfig>;
  readonly supervision?: Partial<SupervisionConfig>;
  readonly retry?: Partial<RetryConfig>;
  readonly safety?: Partial<SafetyConfig>;
  readonly authorizedRoots?: readonly string[];
  readonly clock?: Clock;
  readonly envAllowlist?: readonly string[];
}

export interface ResolvedPoolConfig {
  readonly namespace: string;
  readonly queue: QueueConfig;
  readonly backpressure: BackpressureConfig;
  readonly supervision: SupervisionConfig;
  readonly execution: ExecutionConfig;
  readonly retry: RetryConfig;
  readonly safety: SafetyConfig;
  readonly authorizedRoots: readonly string[];
  readonly envAllowlist: readonly string[];
  readonly clock: Clock;
}

export const DEFAULT_QUEUE: QueueConfig = {
  maxPending: 1000,
  maxOutstandingBytes: 64 * 1024 * 1024,
  maxPayloadBytes: 1024 * 1024,
  maxResultBytes: 1024 * 1024,
  leaseMs: 30_000,
  renewIntervalMs: 5_000,
};

export const DEFAULT_BACKPRESSURE: BackpressureConfig = {
  strategy: 'reject',
  highWatermark: 800,
  lowWatermark: 400,
  maxWaiters: 100,
  waitTimeoutMs: 5_000,
};

export const DEFAULT_SUPERVISION: SupervisionConfig = {
  maxRestarts: 3,
  restartWindowMs: 60_000,
  initialBackoffMs: 1000,
  maxBackoffMs: 30_000,
  jitter: true,
};

export const DEFAULT_EXECUTION: ExecutionConfig = {
  adapter: 'process',
  minWorkers: 1,
  maxWorkers: 'auto',
  absoluteMaxWorkers: 16,
  startupTimeoutMs: 10_000,
  taskTimeoutMs: 60_000,
  maxLogBytes: 256 * 1024,
};

export const DEFAULT_RETRY: RetryConfig = {
  maxAttempts: 3,
  requireSafeRetry: true,
};

export const DEFAULT_SAFETY: SafetyConfig = {
  failClosed: true,
  allowVolatileFallback: false,
};

export function resolveConfig(options: AdaptiveWorkerPoolOptions = {}): ResolvedPoolConfig {
  const queue = { ...DEFAULT_QUEUE, ...options.queue };
  const backpressure = { ...DEFAULT_BACKPRESSURE, ...options.backpressure };
  // Clamp watermarks when the consumer lowers maxPending without retuning backpressure.
  if (backpressure.highWatermark > queue.maxPending) {
    (backpressure as { highWatermark: number }).highWatermark = queue.maxPending;
  }
  if (backpressure.lowWatermark >= backpressure.highWatermark) {
    (backpressure as { lowWatermark: number }).lowWatermark = Math.max(
      0,
      backpressure.highWatermark - 1,
    );
  }
  if (backpressure.lowWatermark >= backpressure.highWatermark) {
    throw new Error('backpressure.lowWatermark must be < highWatermark');
  }

  return {
    namespace: options.namespace ?? 'default',
    queue,
    backpressure,
    supervision: { ...DEFAULT_SUPERVISION, ...options.supervision },
    execution: { ...DEFAULT_EXECUTION, ...options.execution },
    retry: { ...DEFAULT_RETRY, ...options.retry },
    safety: { ...DEFAULT_SAFETY, ...options.safety },
    authorizedRoots: options.authorizedRoots ?? [process.cwd()],
    envAllowlist: options.envAllowlist ?? ['PATH', 'LANG', 'LC_ALL', 'TZ', 'NODE_ENV'],
    clock: options.clock ?? (() => Date.now()),
  };
}
