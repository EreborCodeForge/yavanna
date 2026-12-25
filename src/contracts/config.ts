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
  readonly maxStartupFailures: number;
  readonly maxSpawnsPerWindow: number;
  readonly spawnWindowMs: number;
}

export interface QuarantineConfig {
  readonly pendingJobs: 'dead-letter' | 'wait';
  readonly waitTtlMs: number;
  readonly batchLimit: number;
}

export interface OversubscriptionConfig {
  readonly enabled: boolean;
  readonly maxFactor: number;
}

export interface ExplorationConfig {
  readonly step: number;
  readonly warmupMs: number;
  readonly measurementMs: number;
  readonly minSamples: number;
  readonly minimumGain: number;
  readonly cooldownMs: number;
}

export interface OptimizationConfig {
  readonly enabled: boolean;
  readonly strategy: 'hill-climbing' | 'fixed';
  readonly oversubscription: OversubscriptionConfig;
  readonly exploration: ExplorationConfig;
  readonly rollbackOnRegression: boolean;
  readonly intervalMs: number;
}

export interface ResourceConfig {
  readonly controlPlaneHeadroomBytes: number;
  readonly memoryReserveRatio: number;
  readonly estimatedProcessRssBytes: number;
  readonly estimatedThreadRssBytes: number;
  readonly maxOversubscriptionFactor: number;
}

export interface NodeConfig {
  readonly nodeId?: string;
  readonly heartbeatIntervalMs: number;
  readonly heartbeatTtlMs: number;
  readonly waitPollIntervalMs: number;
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
  readonly quarantine?: Partial<QuarantineConfig>;
  readonly optimization?: {
    readonly enabled?: boolean;
    readonly strategy?: 'hill-climbing' | 'fixed';
    readonly oversubscription?: Partial<OversubscriptionConfig>;
    readonly exploration?: Partial<ExplorationConfig>;
    readonly rollbackOnRegression?: boolean;
    readonly intervalMs?: number;
  };
  readonly resources?: Partial<ResourceConfig>;
  readonly node?: Partial<NodeConfig>;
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
  readonly quarantine: QuarantineConfig;
  readonly optimization: OptimizationConfig;
  readonly resources: ResourceConfig;
  readonly node: NodeConfig;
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
  maxStartupFailures: 3,
  maxSpawnsPerWindow: 64,
  spawnWindowMs: 60_000,
};

export const DEFAULT_QUARANTINE: QuarantineConfig = {
  pendingJobs: 'dead-letter',
  waitTtlMs: 300_000,
  batchLimit: 100,
};

export const DEFAULT_OPTIMIZATION: OptimizationConfig = {
  enabled: true,
  strategy: 'hill-climbing',
  oversubscription: { enabled: true, maxFactor: 5 },
  exploration: {
    step: 1,
    warmupMs: 2_000,
    measurementMs: 5_000,
    minSamples: 10,
    minimumGain: 0.05,
    cooldownMs: 3_000,
  },
  rollbackOnRegression: true,
  intervalMs: 1_000,
};

export const DEFAULT_RESOURCES: ResourceConfig = {
  controlPlaneHeadroomBytes: 96 * 1024 * 1024,
  memoryReserveRatio: 0.2,
  estimatedProcessRssBytes: 64 * 1024 * 1024,
  estimatedThreadRssBytes: 16 * 1024 * 1024,
  maxOversubscriptionFactor: 5,
};

export const DEFAULT_NODE: NodeConfig = {
  heartbeatIntervalMs: 5_000,
  heartbeatTtlMs: 15_000,
  waitPollIntervalMs: 100,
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

  const optimization: OptimizationConfig = {
    enabled: options.optimization?.enabled ?? DEFAULT_OPTIMIZATION.enabled,
    strategy: options.optimization?.strategy ?? DEFAULT_OPTIMIZATION.strategy,
    oversubscription: {
      ...DEFAULT_OPTIMIZATION.oversubscription,
      ...options.optimization?.oversubscription,
    },
    exploration: {
      ...DEFAULT_OPTIMIZATION.exploration,
      ...options.optimization?.exploration,
    },
    rollbackOnRegression:
      options.optimization?.rollbackOnRegression ?? DEFAULT_OPTIMIZATION.rollbackOnRegression,
    intervalMs: options.optimization?.intervalMs ?? DEFAULT_OPTIMIZATION.intervalMs,
  };
  if (optimization.oversubscription.maxFactor < 1) {
    throw new Error('optimization.oversubscription.maxFactor must be >= 1');
  }
  if (optimization.exploration.step < 1) {
    throw new Error('optimization.exploration.step must be >= 1');
  }

  const resources: ResourceConfig = {
    ...DEFAULT_RESOURCES,
    ...options.resources,
    maxOversubscriptionFactor:
      options.resources?.maxOversubscriptionFactor ??
      (optimization.oversubscription.enabled ? optimization.oversubscription.maxFactor : 1),
  };

  return {
    namespace: options.namespace ?? 'default',
    queue,
    backpressure,
    supervision: { ...DEFAULT_SUPERVISION, ...options.supervision },
    quarantine: { ...DEFAULT_QUARANTINE, ...options.quarantine },
    optimization,
    resources,
    node: { ...DEFAULT_NODE, ...options.node },
    execution: { ...DEFAULT_EXECUTION, ...options.execution },
    retry: { ...DEFAULT_RETRY, ...options.retry },
    safety: { ...DEFAULT_SAFETY, ...options.safety },
    authorizedRoots: options.authorizedRoots ?? [process.cwd()],
    envAllowlist: options.envAllowlist ?? ['PATH', 'LANG', 'LC_ALL', 'TZ', 'NODE_ENV'],
    clock: options.clock ?? (() => Date.now()),
  };
}
