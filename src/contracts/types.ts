import type { JsonValue } from './json.js';

export type RetrySafety = 'unknown' | 'idempotent' | 'checkpointed';

export type JobStatus =
  | 'PENDING'
  | 'LEASED'
  | 'RUNNING'
  | 'COMPLETED'
  | 'FAILED'
  | 'RETRY_WAIT'
  | 'UNKNOWN_OUTCOME'
  | 'DEAD_LETTER'
  | 'CANCELLED';

export type PoolLifecycleState =
  | 'STOPPED'
  | 'BOOTING'
  | 'RECOVERING'
  | 'RUNNING'
  | 'DRAINING';

export type PoolHealth = 'HEALTHY' | 'DEGRADED' | 'FAILED';
export type AdmissionMode = 'OPEN' | 'THROTTLED' | 'CLOSED';

export type WorkerVersionState =
  | 'REGISTERED'
  | 'VALIDATING'
  | 'READY'
  | 'ACTIVE'
  | 'DRAINING'
  | 'RETIRED'
  | 'REJECTED'
  | 'QUARANTINED';

export type InstanceState =
  | 'STARTING'
  | 'IDLE'
  | 'BUSY'
  | 'UNHEALTHY'
  | 'TERMINATING'
  | 'TERMINATED';

export type SpawnReason =
  | 'INITIAL'
  | 'SCALE_UP'
  | 'IDLE_REPLACEMENT'
  | 'VERSION_UPDATE'
  | 'CRASH_RECOVERY'
  | 'TIMEOUT_RECOVERY'
  | 'HEALTH_RECOVERY';

export type QuarantinePendingPolicy = 'dead-letter' | 'wait';

export interface QuarantineOptions {
  readonly pendingJobs?: QuarantinePendingPolicy;
  readonly reason: string;
  readonly batchLimit?: number;
  readonly waitTtlMs?: number;
}

export interface QuarantineResult {
  readonly quarantined: boolean;
  readonly previousState: WorkerVersionState | null;
  readonly reconciledJobs: readonly JobRecord[];
  readonly remaining: number;
}

export interface ReconcileResult {
  readonly reconciledJobs: readonly JobRecord[];
  readonly remaining: number;
}

export interface RestartBudgetState {
  readonly globalTimestamps: readonly number[];
  readonly globalCooldownUntil: number;
  readonly versions: Readonly<
    Record<
      string,
      {
        readonly timestamps: readonly number[];
        readonly cooldownUntil: number;
        readonly everSpawned: boolean;
        readonly consecutiveStartupFailures: number;
      }
    >
  >;
}

export interface NodeSession {
  readonly nodeId: string;
  readonly namespace: string;
  readonly startedAt: number;
  readonly lastHeartbeatAt: number;
  readonly expiresAt: number;
  readonly workers: readonly WorkerRef[];
  readonly maxWorkers: number;
  readonly activeWorkers: number;
}

export interface WorkerRef {
  readonly name: string;
  readonly version: string;
  readonly digest: string;
}

export interface RegisterWorkerRequest {
  readonly name: string;
  readonly version: string;
  readonly handler: URL | string;
  readonly retrySafety?: RetrySafety;
  readonly timeoutMs?: number;
  readonly inputSchema?: JsonValue;
  readonly outputSchema?: JsonValue;
}

export interface ResolvedWorkerDefinition {
  readonly name: string;
  readonly version: string;
  readonly mode: 'managed' | 'external';
  readonly handlerPath: string;
  readonly artifactDigest: string;
  readonly retrySafety: RetrySafety;
  readonly timeoutMs: number;
  readonly inputSchema?: JsonValue;
  readonly outputSchema?: JsonValue;
  readonly state: WorkerVersionState;
  readonly registeredAt: number;
}

export interface SubmitJobRequest {
  readonly worker: string;
  readonly payload: JsonValue;
  readonly version?: string;
  readonly priority?: number;
  readonly idempotencyKey?: string;
  readonly delayMs?: number;
  readonly maxAttempts?: number;
}

export interface JobReceipt {
  readonly id: string;
  readonly worker: string;
  readonly version: string;
  readonly digest: string;
  readonly status: JobStatus;
  readonly acceptedAt: number;
  readonly idempotencyKey?: string;
  readonly duplicate: boolean;
  readonly admissionMode?: AdmissionMode;
  readonly admissionTransitioned?: boolean;
  readonly previousAdmissionMode?: AdmissionMode;
}

export interface JobFailure {
  readonly code: string;
  readonly message: string;
  readonly retryable: boolean;
  readonly unknownOutcome?: boolean;
}

export interface JobRecord {
  readonly id: string;
  readonly namespace: string;
  readonly worker: string;
  readonly version: string;
  readonly digest: string;
  readonly payload: JsonValue;
  readonly payloadDigest: string;
  readonly priority: number;
  readonly status: JobStatus;
  readonly attempts: number;
  readonly maxAttempts: number;
  readonly availableAt: number;
  readonly createdAt: number;
  readonly updatedAt: number;
  readonly leaseOwner?: string;
  readonly leaseToken?: string;
  readonly generation: number;
  readonly leaseUntil?: number;
  readonly idempotencyKey?: string;
  readonly result?: JsonValue;
  readonly error?: JobFailure;
  readonly checkpoint?: JsonValue;
}

export interface JobLease {
  readonly jobId: string;
  readonly worker: string;
  readonly version: string;
  readonly digest: string;
  readonly payload: JsonValue;
  readonly attempt: number;
  readonly leaseOwner: string;
  readonly leaseToken: string;
  readonly generation: number;
  readonly leaseUntil: number;
  readonly idempotencyKey?: string;
  readonly previousCheckpoint?: JsonValue;
  readonly timeoutMs: number;
}

export interface WorkerMatch {
  readonly name: string;
  readonly version?: string;
  readonly digest?: string;
}

export interface ClaimRequest {
  readonly namespace?: string;
  readonly owner: string;
  readonly leaseMs: number;
  readonly limit?: number;
  /** Match by worker name only (legacy). Prefer workerMatches for version/digest. */
  readonly workers?: readonly string[];
  readonly workerMatches?: readonly WorkerMatch[];
}

export interface CommitResult {
  readonly committed: boolean;
  readonly reason?: 'ok' | 'lease_lost' | 'invalid_state' | 'result_too_large';
  readonly job?: JobRecord;
}

export interface CancelResult {
  readonly cancelled: boolean;
  readonly status: JobStatus;
  readonly reason?: string;
}

export interface RecoverySummary {
  readonly recovered: number;
  readonly unknownOutcomes: number;
  readonly deadLetters: number;
}

export interface RegistrationReceipt {
  readonly name: string;
  readonly version: string;
  readonly digest: string;
  readonly state: WorkerVersionState;
  readonly created: boolean;
}

export interface JobWaitOptions {
  readonly timeoutMs?: number;
  readonly signal?: AbortSignal;
}

export interface CloseOptions {
  readonly mode?: 'drain' | 'abort';
  readonly timeoutMs?: number;
}

export interface PoolStatus {
  readonly lifecycle: PoolLifecycleState;
  readonly health: PoolHealth;
  readonly admission: AdmissionMode;
  readonly pending: number;
  readonly running: number;
  readonly workers: number;
  readonly queueBytes: number;
}

export interface PoolMetrics {
  jobsAccepted: number;
  jobsCompleted: number;
  jobsFailed: number;
  jobsUnknown: number;
  jobsPending: number;
  jobsRunning: number;
  queueBytes: number;
  workersActive: number;
  workerRestarts: number;
  leaseLost: number;
  backpressureEvents: number;
  // Extended counters (F07)
  workersCreated: number;
  workersTerminated: number;
  workersEvicted: number;
  workersRestarted: number;
  restartAttempts: number;
  restartDenied: number;
  startupFailures: number;
  workersCrashed: number;
  workersTimedOut: number;
  workersQuarantined: number;
  scaleUpEvents: number;
  scaleDownEvents: number;
  backpressureTransitions: number;
  admissionRejected: number;
  queueHardLimitRejected: number;
  watermarkRejected: number;
  jobTerminalByStatus: Record<
    'COMPLETED' | 'FAILED' | 'DEAD_LETTER' | 'CANCELLED' | 'UNKNOWN_OUTCOME',
    number
  >;
}

export type Clock = () => number;

export function createId(prefix = 'job'): string {
  return `${prefix}_${Date.now().toString(36)}_${Math.random().toString(36).slice(2, 10)}`;
}
