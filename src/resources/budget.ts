import type { InfraSnapshot } from './discovery.js';

export interface ResourceBudgetConfig {
  readonly cpuTarget: number;
  readonly memoryReserveRatio: number;
  readonly absoluteMaxWorkers: number;
  readonly minWorkers: number;
  readonly allowOversubscription: boolean;
  readonly maxOversubscriptionFactor?: number;
  readonly controlPlaneHeadroomBytes?: number;
  readonly estimatedWorkerRssBytes?: number;
}

export interface ResourceBudget {
  readonly maxConcurrentWorkers: number;
  readonly safeConcurrencyCeiling: number;
  readonly effectiveCores: number;
  readonly memoryBudgetBytes: number;
  readonly enforcementMode: 'cooperative' | 'cgroup-hard';
  readonly reason: string;
}

export function computeResourceBudget(
  infra: InfraSnapshot,
  config: ResourceBudgetConfig,
): ResourceBudget {
  const cores = infra.effectiveCpuCapacity ?? infra.effectiveCores;
  const factor = config.allowOversubscription
    ? Math.max(1, config.maxOversubscriptionFactor ?? 5)
    : 1;
  // Use ceil so fractional cores (e.g. 0.5) and 1-core hosts can safely explore controlled oversubscription.
  const cpuCeiling = Math.max(config.minWorkers, Math.ceil(cores * factor));

  const totalMem = infra.memoryLimitBytes ?? infra.totalMemoryBytes;
  const headroom = config.controlPlaneHeadroomBytes ?? 64 * 1024 * 1024;
  const usableMem = Math.max(0, totalMem * (1 - config.memoryReserveRatio) - headroom);
  const perWorker = Math.max(8 * 1024 * 1024, config.estimatedWorkerRssBytes ?? 64 * 1024 * 1024);
  const byMemory = Math.max(1, Math.floor(usableMem / perWorker));

  // Reserve ~16 PIDs for control plane/threads/system when pidsMax is known.
  const byPids =
    infra.pidsMax !== null ? Math.max(1, Math.floor((infra.pidsMax - 16) / 4)) : config.absoluteMaxWorkers;

  const safeConcurrencyCeiling = Math.min(
    config.absoluteMaxWorkers,
    Math.max(config.minWorkers, Math.min(cpuCeiling, byMemory, byPids)),
  );

  return {
    maxConcurrentWorkers: safeConcurrencyCeiling,
    safeConcurrencyCeiling,
    effectiveCores: cores,
    memoryBudgetBytes: usableMem,
    enforcementMode: 'cooperative',
    reason: `cores=${cores.toFixed(2)} factor=${factor} cpuCeiling=${cpuCeiling} memSlots=${byMemory} pidSlots=${byPids} safe=${safeConcurrencyCeiling}`,
  };
}
