import type { InfraSnapshot } from './discovery.js';

export interface ResourceBudgetConfig {
  readonly cpuTarget: number;
  readonly memoryReserveRatio: number;
  readonly absoluteMaxWorkers: number;
  readonly minWorkers: number;
  readonly allowOversubscription: boolean;
}

export interface ResourceBudget {
  readonly maxConcurrentWorkers: number;
  readonly effectiveCores: number;
  readonly memoryBudgetBytes: number;
  readonly reason: string;
}

export function computeResourceBudget(
  infra: InfraSnapshot,
  config: ResourceBudgetConfig,
): ResourceBudget {
  const cores = infra.effectiveCores;
  const targetSlots = Math.max(
    config.minWorkers,
    Math.floor(cores * config.cpuTarget * (config.allowOversubscription ? 2 : 1)),
  );
  const memoryCeiling =
    (infra.memoryLimitBytes ?? infra.totalMemoryBytes) * (1 - config.memoryReserveRatio);
  // Conservative ~64MiB reservation estimate per worker process
  const byMemory = Math.max(1, Math.floor(memoryCeiling / (64 * 1024 * 1024)));
  const maxConcurrentWorkers = Math.min(
    config.absoluteMaxWorkers,
    Math.max(config.minWorkers, Math.min(targetSlots, byMemory)),
  );

  return {
    maxConcurrentWorkers,
    effectiveCores: cores,
    memoryBudgetBytes: memoryCeiling,
    reason: `cores=${cores.toFixed(2)} memSlots=${byMemory} target=${targetSlots}`,
  };
}
