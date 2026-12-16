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
  PoolMetrics,
  PoolStatus,
  RegisterWorkerRequest,
  RegistrationReceipt,
  SubmitJobRequest,
  JsonValue,
  RetrySafety,
} from './contracts/index.js';
export type { StorageAdapter, StorageCapabilities } from './contracts/index.js';
export type { ExecutionAdapter, ExecutionCapabilities } from './contracts/index.js';
export { discoverInfrastructure } from './resources/discovery.js';
export { computeResourceBudget } from './resources/budget.js';

// SQLite / Redis are available via subpath exports to keep optional native deps out of the core graph:
//   @ereborcodeforge/yavanna/sqlite
//   import { RedisAdapter } from '@ereborcodeforge/yavanna/dist/adapters/storage/redis/redis-adapter.js'
