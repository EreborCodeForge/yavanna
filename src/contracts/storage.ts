import type { StorageCapabilities } from './capabilities.js';
import type { JsonValue } from './json.js';
import type {
  AdmissionMode,
  CancelResult,
  ClaimRequest,
  CommitResult,
  JobFailure,
  JobLease,
  JobReceipt,
  JobRecord,
  NodeSession,
  QuarantineOptions,
  QuarantineResult,
  ReconcileResult,
  RecoverySummary,
  RegistrationReceipt,
  ResolvedWorkerDefinition,
  RestartBudgetState,
  WorkerRef,
} from './types.js';

export interface WatermarkPolicy {
  readonly highWatermark: number;
  readonly lowWatermark: number;
  readonly enforce: boolean;
}

export interface AdmissionRequest {
  readonly namespace: string;
  readonly worker: string;
  readonly version: string;
  readonly digest: string;
  readonly payload: JsonValue;
  readonly payloadDigest: string;
  readonly payloadBytes: number;
  readonly priority: number;
  readonly availableAt: number;
  readonly maxAttempts: number;
  readonly timeoutMs: number;
  readonly idempotencyKey?: string;
  readonly retrySafety: 'unknown' | 'idempotent' | 'checkpointed';
  readonly watermark?: WatermarkPolicy;
}

export interface StorageHealth {
  readonly ok: boolean;
  readonly message?: string;
}

export interface QueueCounts {
  readonly pending: number;
  readonly running: number;
  readonly queueBytes: number;
  readonly admissionMode?: AdmissionMode;
}

export interface StorageAdapter {
  readonly capabilities: StorageCapabilities;
  connect(): Promise<void>;
  health(): Promise<StorageHealth>;
  register(def: ResolvedWorkerDefinition): Promise<RegistrationReceipt>;
  activate(ref: WorkerRef): Promise<void>;
  getActiveVersion(name: string): Promise<ResolvedWorkerDefinition | null>;
  getVersion(name: string, version: string): Promise<ResolvedWorkerDefinition | null>;
  listVersions(name?: string): Promise<readonly ResolvedWorkerDefinition[]>;
  setVersionState(
    name: string,
    version: string,
    state: ResolvedWorkerDefinition['state'],
  ): Promise<void>;
  /**
   * Atomically transition a worker version to QUARANTINED and reconcile queued/unstarted
   * jobs according to policy (default: dead-letter with WORKER_QUARANTINED).
   */
  quarantineVersion(
    name: string,
    version: string,
    options: QuarantineOptions,
  ): Promise<QuarantineResult>;
  /**
   * Idempotently reconcile remaining queued jobs for quarantined worker versions (e.g. after crash/batch).
   */
  reconcileQuarantined(limit: number): Promise<ReconcileResult>;
  /**
   * Atomically enqueue a job, enforcing idempotency, worker version availability,
   * watermark hysteresis, and hard capacity limits.
   */
  enqueue(req: AdmissionRequest): Promise<JobReceipt>;
  claim(req: ClaimRequest): Promise<JobLease | null>;
  /** Return a LEASED job to PENDING without consuming an execution attempt. */
  releaseClaim(lease: JobLease): Promise<boolean>;
  markRunning(lease: JobLease): Promise<boolean>;
  renew(lease: JobLease, leaseMs: number): Promise<boolean>;
  complete(lease: JobLease, result: JsonValue, resultBytes: number): Promise<CommitResult>;
  fail(lease: JobLease, error: JobFailure): Promise<CommitResult>;
  recoverExpired(limit: number): Promise<RecoverySummary>;
  cancel(id: string): Promise<CancelResult>;
  getJob(id: string): Promise<JobRecord | null>;
  listEligible(limit?: number, namespace?: string): Promise<readonly JobRecord[]>;
  purgeTerminal(retain: number): Promise<number>;
  counts(namespace?: string): Promise<QueueCounts>;
  getAdmissionState?(namespace: string): Promise<AdmissionMode>;
  setWatermarkPolicy?(namespace: string, policy: WatermarkPolicy): Promise<void>;
  getRestartState?(namespace: string): Promise<RestartBudgetState | null>;
  saveRestartState?(namespace: string, state: RestartBudgetState): Promise<void>;
  heartbeatNode?(session: NodeSession): Promise<void>;
  listActiveNodes?(namespace: string): Promise<readonly NodeSession[]>;
  removeNode?(namespace: string, nodeId: string): Promise<void>;
  close(): Promise<void>;
}
