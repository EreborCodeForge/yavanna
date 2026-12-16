import type { StorageCapabilities } from './capabilities.js';
import type { JsonValue } from './json.js';
import type {
  CancelResult,
  ClaimRequest,
  CommitResult,
  JobFailure,
  JobLease,
  JobReceipt,
  JobRecord,
  RecoverySummary,
  RegistrationReceipt,
  ResolvedWorkerDefinition,
  WorkerRef,
} from './types.js';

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
}

export interface StorageHealth {
  readonly ok: boolean;
  readonly message?: string;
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
  listEligible(limit?: number): Promise<readonly JobRecord[]>;
  purgeTerminal(retain: number): Promise<number>;
  counts(): Promise<{ pending: number; running: number; queueBytes: number }>;
  close(): Promise<void>;
}
