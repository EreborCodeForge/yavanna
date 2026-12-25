export { AdaptiveWorkerPool } from './core/adaptive-worker-pool.js';
export { MemoryAdapter, payloadDigest } from './adapters/storage/memory/index.js';
export { ProcessAdapter } from './adapters/execution/process/index.js';
export { ThreadAdapter } from './adapters/execution/thread/index.js';
export { YavannaError } from './contracts/errors.js';
export type { YavannaErrorCode } from './contracts/errors.js';
export type {
  AdaptiveWorkerPoolOptions,
  CloseOptions,
  JobReceipt,
  JobRecord,
  JobWaitOptions,
  NodeSession,
  PoolMetrics,
  PoolStatus,
  QuarantineOptions,
  QuarantineResult,
  ReconcileResult,
  RegisterWorkerRequest,
  RegistrationReceipt,
  RestartBudgetState,
  SpawnReason,
  SubmitJobRequest,
  JsonValue,
  RetrySafety,
} from './contracts/index.js';
export type { StorageAdapter, StorageCapabilities, WatermarkPolicy } from './contracts/index.js';
export type { ExecutionAdapter, ExecutionCapabilities } from './contracts/index.js';
export {
  discoverInfrastructure,
  parseCpuList,
  parseCgroupFile,
  parseMountinfo,
  parseProcStatusAffinity,
  parseCgroupV2CpuMax,
  parseCgroupPositiveLimit,
  intersectCpuLists,
  cgroupAncestorDirs,
} from './resources/discovery.js';
export type { InfraSnapshot, MetricQuality, CgroupVersion, DiscoveryFs, DiscoveryOptions } from './resources/discovery.js';
export { computeResourceBudget } from './resources/budget.js';
export type { ResourceBudget, ResourceBudgetConfig } from './resources/budget.js';
export { ResourceGovernor } from './resources/governor.js';
export type { GovernorSnapshot } from './resources/governor.js';
export { WorkloadProfiler } from './optimization/profiler.js';
export { WorkloadClassifier } from './optimization/classifier.js';
export { PerformanceEvaluator, RegressionDetector, StableConfigurationStore } from './optimization/evaluator.js';
export { ConcurrencyExplorer, HillClimber } from './optimization/hill-climb.js';
export type { PoolEvent, PoolEventType, PoolEventListener } from './telemetry/events.js';

// SQLite / Redis are available via subpath exports to keep optional native deps out of the core graph:
//   @ereborcodeforge/yavanna/sqlite
//   @ereborcodeforge/yavanna/redis
