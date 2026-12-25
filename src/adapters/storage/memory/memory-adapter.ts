import { createHash } from 'node:crypto';
import {
  MEMORY_STORAGE_CAPABILITIES,
  type StorageCapabilities,
} from '../../../contracts/capabilities.js';
import {
  idempotencyConflict,
  invalidInput,
  queueFull,
  storageUnavailable,
  unknownWorker,
  versionConflict,
  workerUnavailable,
} from '../../../contracts/errors.js';
import type { JsonValue } from '../../../contracts/json.js';
import type {
  AdmissionRequest,
  QueueCounts,
  StorageAdapter,
  StorageHealth,
  WatermarkPolicy,
} from '../../../contracts/storage.js';
import type {
  AdmissionMode,
  CancelResult,
  ClaimRequest,
  Clock,
  CommitResult,
  JobFailure,
  JobLease,
  JobReceipt,
  JobRecord,
  JobStatus,
  NodeSession,
  QuarantineOptions,
  QuarantineResult,
  ReconcileResult,
  RecoverySummary,
  RegistrationReceipt,
  ResolvedWorkerDefinition,
  RestartBudgetState,
  WorkerRef,
  WorkerVersionState,
} from '../../../contracts/types.js';
import { createId } from '../../../contracts/types.js';
import { evaluateAdmissionMode } from '../../../safety/backpressure.js';
import { assertJobTransition, canTransitionJob, isTerminalJob } from '../../../state/transitions.js';

export interface MemoryAdapterOptions {
  readonly maxPending?: number;
  readonly maxOutstandingBytes?: number;
  readonly maxResultBytes?: number;
  readonly clock?: Clock;
}

interface MutableJob extends JobRecord {
  payload: JsonValue;
  status: JobStatus;
  attempts: number;
  availableAt: number;
  updatedAt: number;
  leaseOwner?: string;
  leaseToken?: string;
  generation: number;
  leaseUntil?: number;
  result?: JsonValue;
  error?: JobFailure;
  checkpoint?: JsonValue;
  payloadBytes: number;
  resultBytes: number;
  retrySafety: 'unknown' | 'idempotent' | 'checkpointed';
  timeoutMs: number;
}

interface NamespaceState {
  admissionMode: AdmissionMode;
  watermark?: WatermarkPolicy;
  queueBytes: number;
  restartState?: RestartBudgetState;
}

function digestOf(value: string | Buffer): string {
  return createHash('sha256').update(value).digest('hex');
}

export class MemoryAdapter implements StorageAdapter {
  readonly capabilities: StorageCapabilities;

  private connected = false;
  private closed = false;
  private readonly clock: Clock;
  private readonly maxResultBytes: number;
  private readonly versions = new Map<string, ResolvedWorkerDefinition>();
  private readonly active = new Map<string, string>();
  private readonly quarantineReasons = new Map<string, string>();
  private readonly jobs = new Map<string, MutableJob>();
  private readonly dedup = new Map<string, string>();
  private readonly namespaces = new Map<string, NamespaceState>();
  private readonly nodes = new Map<string, NodeSession>();
  private chain: Promise<unknown> = Promise.resolve();

  constructor(options: MemoryAdapterOptions = {}) {
    this.clock = options.clock ?? (() => Date.now());
    this.maxResultBytes = options.maxResultBytes ?? 1024 * 1024;
    this.capabilities = {
      ...MEMORY_STORAGE_CAPABILITIES,
      maxPendingJobs: options.maxPending ?? MEMORY_STORAGE_CAPABILITIES.maxPendingJobs,
      maxOutstandingBytes:
        options.maxOutstandingBytes ?? MEMORY_STORAGE_CAPABILITIES.maxOutstandingBytes,
    };
  }

  private async serial<T>(fn: () => T | Promise<T>): Promise<T> {
    const run = this.chain.then(fn, fn);
    this.chain = run.then(
      () => undefined,
      () => undefined,
    );
    return run;
  }

  private ensureOpen(): void {
    if (this.closed || !this.connected) {
      throw storageUnavailable();
    }
  }

  private nsState(namespace: string): NamespaceState {
    let st = this.namespaces.get(namespace);
    if (!st) {
      st = { admissionMode: 'OPEN', queueBytes: 0 };
      this.namespaces.set(namespace, st);
    }
    return st;
  }

  private versionKey(name: string, version: string): string {
    return `${name}@${version}`;
  }

  private dedupKey(namespace: string, worker: string, key: string): string {
    return `${namespace}:${worker}:${key}`;
  }

  private countActive(namespace?: string): { pending: number; running: number; total: number; queueBytes: number } {
    let pending = 0;
    let running = 0;
    let queueBytes = 0;
    for (const job of this.jobs.values()) {
      if (namespace !== undefined && job.namespace !== namespace) continue;
      if (job.status === 'PENDING' || job.status === 'RETRY_WAIT' || job.status === 'LEASED') {
        pending += 1;
        queueBytes += job.payloadBytes;
      } else if (job.status === 'RUNNING') {
        running += 1;
        queueBytes += job.payloadBytes;
      }
    }
    return { pending, running, total: pending + running, queueBytes };
  }

  private refreshAdmission(namespace: string, policyOverride?: WatermarkPolicy): {
    previous: AdmissionMode;
    current: AdmissionMode;
  } {
    const st = this.nsState(namespace);
    if (policyOverride) st.watermark = policyOverride;
    const { total, queueBytes } = this.countActive(namespace);
    st.queueBytes = queueBytes;
    const previous = st.admissionMode;
    st.admissionMode = evaluateAdmissionMode(
      previous,
      total,
      queueBytes,
      this.capabilities.maxPendingJobs,
      this.capabilities.maxOutstandingBytes,
      st.watermark,
    );
    return { previous, current: st.admissionMode };
  }

  async connect(): Promise<void> {
    await this.serial(() => {
      if (this.closed) throw storageUnavailable(new Error('adapter closed'));
      this.connected = true;
    });
  }

  async health(): Promise<StorageHealth> {
    return this.serial(() => {
      if (this.closed || !this.connected) {
        return { ok: false, message: 'not connected' };
      }
      return { ok: true };
    });
  }

  async register(def: ResolvedWorkerDefinition): Promise<RegistrationReceipt> {
    return this.serial(() => {
      this.ensureOpen();
      const key = this.versionKey(def.name, def.version);
      const existing = this.versions.get(key);
      if (existing) {
        if (existing.artifactDigest !== def.artifactDigest) {
          throw versionConflict(def.name, def.version);
        }
        return {
          name: def.name,
          version: def.version,
          digest: def.artifactDigest,
          state: existing.state,
          created: false,
        };
      }
      this.versions.set(key, { ...def });
      if (!this.active.has(def.name) && def.state === 'ACTIVE') {
        this.active.set(def.name, def.version);
      }
      return {
        name: def.name,
        version: def.version,
        digest: def.artifactDigest,
        state: def.state,
        created: true,
      };
    });
  }

  async activate(ref: WorkerRef): Promise<void> {
    return this.serial(() => {
      this.ensureOpen();
      const key = this.versionKey(ref.name, ref.version);
      const def = this.versions.get(key);
      if (!def || def.artifactDigest !== ref.digest) {
        throw invalidInput(`Cannot activate unknown version ${ref.name}@${ref.version}`);
      }
      if (def.state === 'QUARANTINED' || def.state === 'REJECTED' || def.state === 'RETIRED') {
        throw invalidInput(`Cannot activate worker in state ${def.state}`);
      }
      const previous = this.active.get(ref.name);
      if (previous && previous !== ref.version) {
        const prev = this.versions.get(this.versionKey(ref.name, previous));
        if (prev && prev.state === 'ACTIVE') {
          this.versions.set(this.versionKey(ref.name, previous), {
            ...prev,
            state: 'DRAINING',
          });
        }
      }
      this.versions.set(key, { ...def, state: 'ACTIVE' });
      this.active.set(ref.name, ref.version);
      this.quarantineReasons.delete(key);
    });
  }

  async getActiveVersion(name: string): Promise<ResolvedWorkerDefinition | null> {
    return this.serial(() => {
      this.ensureOpen();
      const version = this.active.get(name);
      if (!version) return null;
      return this.versions.get(this.versionKey(name, version)) ?? null;
    });
  }

  async getVersion(name: string, version: string): Promise<ResolvedWorkerDefinition | null> {
    return this.serial(() => {
      this.ensureOpen();
      return this.versions.get(this.versionKey(name, version)) ?? null;
    });
  }

  async listVersions(name?: string): Promise<readonly ResolvedWorkerDefinition[]> {
    return this.serial(() => {
      this.ensureOpen();
      const all = [...this.versions.values()];
      return name ? all.filter((v) => v.name === name) : all;
    });
  }

  async setVersionState(name: string, version: string, state: WorkerVersionState): Promise<void> {
    return this.serial(() => {
      this.ensureOpen();
      const key = this.versionKey(name, version);
      const def = this.versions.get(key);
      if (!def) throw invalidInput(`Unknown version ${name}@${version}`);
      this.versions.set(key, { ...def, state });
      if (state === 'ACTIVE') {
        this.active.set(name, version);
        this.quarantineReasons.delete(key);
      } else if (this.active.get(name) === version) {
        this.active.delete(name);
      }
    });
  }

  private reconcileVersionJobs(
    name: string,
    version: string,
    digest: string | undefined,
    reason: string,
    limit: number,
  ): { reconciled: JobRecord[]; remaining: number } {
    const now = this.clock();
    const candidates = [...this.jobs.values()].filter(
      (j) =>
        j.worker === name &&
        j.version === version &&
        (digest === undefined || j.digest === digest) &&
        (j.status === 'PENDING' || j.status === 'RETRY_WAIT' || j.status === 'LEASED'),
    );
    const batch = candidates.slice(0, limit);
    const reconciled: JobRecord[] = [];
    const touchedNamespaces = new Set<string>();
    for (const job of batch) {
      if (!canTransitionJob(job.status, 'DEAD_LETTER')) continue;
      this.releaseQueueBytes(job);
      job.status = 'DEAD_LETTER';
      job.error = {
        code: 'WORKER_QUARANTINED',
        message: `Worker ${name}@${version} quarantined: ${reason}`,
        retryable: false,
      };
      delete job.leaseOwner;
      delete job.leaseToken;
      delete job.leaseUntil;
      job.updatedAt = now;
      touchedNamespaces.add(job.namespace);
      reconciled.push(this.toRecord(job));
    }
    for (const ns of touchedNamespaces) {
      this.refreshAdmission(ns);
    }
    return { reconciled, remaining: Math.max(0, candidates.length - batch.length) };
  }

  async quarantineVersion(
    name: string,
    version: string,
    options: QuarantineOptions,
  ): Promise<QuarantineResult> {
    return this.serial(() => {
      this.ensureOpen();
      const key = this.versionKey(name, version);
      const def = this.versions.get(key);
      if (!def) {
        return { quarantined: false, previousState: null, reconciledJobs: [], remaining: 0 };
      }
      const previousState = def.state;
      this.versions.set(key, { ...def, state: 'QUARANTINED' });
      this.quarantineReasons.set(key, options.reason);
      if (this.active.get(name) === version) {
        this.active.delete(name);
      }
      const policy = options.pendingJobs ?? 'dead-letter';
      if (policy === 'wait') {
        const remaining = [...this.jobs.values()].filter(
          (j) =>
            j.worker === name &&
            j.version === version &&
            (j.status === 'PENDING' || j.status === 'RETRY_WAIT' || j.status === 'LEASED'),
        ).length;
        return { quarantined: true, previousState, reconciledJobs: [], remaining };
      }
      const { reconciled, remaining } = this.reconcileVersionJobs(
        name,
        version,
        def.artifactDigest,
        options.reason,
        options.batchLimit ?? 100,
      );
      return { quarantined: true, previousState, reconciledJobs: reconciled, remaining };
    });
  }

  async reconcileQuarantined(limit: number): Promise<ReconcileResult> {
    return this.serial(() => {
      this.ensureOpen();
      const quarantined = [...this.versions.values()].filter((v) => v.state === 'QUARANTINED');
      const reconciledJobs: JobRecord[] = [];
      let remaining = 0;
      let budget = limit;
      for (const def of quarantined) {
        if (budget <= 0) {
          remaining += [...this.jobs.values()].filter(
            (j) =>
              j.worker === def.name &&
              j.version === def.version &&
              (j.status === 'PENDING' || j.status === 'RETRY_WAIT' || j.status === 'LEASED'),
          ).length;
          continue;
        }
        const reason = this.quarantineReasons.get(this.versionKey(def.name, def.version)) ?? 'quarantined';
        const res = this.reconcileVersionJobs(def.name, def.version, def.artifactDigest, reason, budget);
        reconciledJobs.push(...res.reconciled);
        remaining += res.remaining;
        budget -= res.reconciled.length;
      }
      return { reconciledJobs, remaining };
    });
  }

  async enqueue(req: AdmissionRequest): Promise<JobReceipt> {
    return this.serial(() => {
      this.ensureOpen();
      // 1. Idempotent deduplication NEVER consumes new capacity (F04).
      if (req.idempotencyKey) {
        const dKey = this.dedupKey(req.namespace, req.worker, req.idempotencyKey);
        const existingId = this.dedup.get(dKey);
        if (existingId) {
          const existing = this.jobs.get(existingId);
          if (!existing) {
            this.dedup.delete(dKey);
          } else if (existing.payloadDigest !== req.payloadDigest) {
            throw idempotencyConflict(req.idempotencyKey);
          } else {
            return {
              id: existing.id,
              worker: existing.worker,
              version: existing.version,
              digest: existing.digest,
              status: existing.status,
              acceptedAt: existing.createdAt,
              idempotencyKey: req.idempotencyKey,
              duplicate: true,
              admissionMode: this.nsState(req.namespace).admissionMode,
            };
          }
        }
      }

      // 2. Atomic registry availability barrier (F02/F06).
      const def = this.versions.get(this.versionKey(req.worker, req.version));
      if (!def) {
        const hasAny = [...this.versions.values()].some((v) => v.name === req.worker);
        if (hasAny) {
          throw workerUnavailable(req.worker, `version ${req.version} not found`);
        }
        throw unknownWorker(req.worker);
      }
      if (def.artifactDigest !== req.digest) {
        throw workerUnavailable(req.worker, 'artifact_digest_mismatch');
      }
      if (def.state === 'QUARANTINED') {
        throw workerUnavailable(req.worker, 'quarantined');
      }
      if (def.state === 'DRAINING' || def.state === 'RETIRED' || def.state === 'REJECTED') {
        throw workerUnavailable(req.worker, `state=${def.state}`);
      }

      // 3. Atomic hard limits & watermark hysteresis (F04).
      const st = this.nsState(req.namespace);
      const policy = req.watermark ?? st.watermark;
      if (req.watermark) st.watermark = req.watermark;
      const { total, queueBytes } = this.countActive(req.namespace);
      const previousMode = st.admissionMode;

      // Hard limits are independent and never exceeded.
      if (total >= this.capabilities.maxPendingJobs) {
        st.admissionMode = 'CLOSED';
        throw queueFull(250, 'hard_limit');
      }
      if (queueBytes + req.payloadBytes > this.capabilities.maxOutstandingBytes) {
        st.admissionMode = 'CLOSED';
        throw queueFull(250, 'hard_limit');
      }

      if (policy?.enforce) {
        const currentMode = evaluateAdmissionMode(
          previousMode,
          total,
          queueBytes,
          this.capabilities.maxPendingJobs,
          this.capabilities.maxOutstandingBytes,
          policy,
        );
        if (currentMode === 'CLOSED' || currentMode === 'THROTTLED') {
          st.admissionMode = currentMode;
          throw queueFull(250, 'watermark');
        }
        // Reject if this transaction would exceed highWatermark.
        if (total + 1 > policy.highWatermark) {
          st.admissionMode = 'THROTTLED';
          throw queueFull(250, 'watermark');
        }
      }

      const now = this.clock();
      const id = createId('job');
      const job: MutableJob = {
        id,
        namespace: req.namespace,
        worker: req.worker,
        version: req.version,
        digest: req.digest,
        payload: req.payload,
        payloadDigest: req.payloadDigest,
        priority: req.priority,
        status: 'PENDING',
        attempts: 0,
        maxAttempts: req.maxAttempts,
        availableAt: req.availableAt,
        createdAt: now,
        updatedAt: now,
        generation: 0,
        ...(req.idempotencyKey !== undefined ? { idempotencyKey: req.idempotencyKey } : {}),
        payloadBytes: req.payloadBytes,
        resultBytes: 0,
        retrySafety: req.retrySafety,
        timeoutMs: req.timeoutMs,
      };
      this.jobs.set(id, job);
      if (req.idempotencyKey) {
        this.dedup.set(this.dedupKey(req.namespace, req.worker, req.idempotencyKey), id);
      }

      const newTotal = total + 1;
      const newBytes = queueBytes + req.payloadBytes;
      st.queueBytes = newBytes;
      const nextMode = evaluateAdmissionMode(
        previousMode,
        newTotal,
        newBytes,
        this.capabilities.maxPendingJobs,
        this.capabilities.maxOutstandingBytes,
        policy,
      );
      st.admissionMode = nextMode;

      return {
        id,
        worker: job.worker,
        version: job.version,
        digest: job.digest,
        status: job.status,
        acceptedAt: now,
        ...(req.idempotencyKey !== undefined ? { idempotencyKey: req.idempotencyKey } : {}),
        duplicate: false,
        admissionMode: nextMode,
        admissionTransitioned: nextMode !== previousMode,
        ...(nextMode !== previousMode ? { previousAdmissionMode: previousMode } : {}),
      };
    });
  }

  async claim(req: ClaimRequest): Promise<JobLease | null> {
    return this.serial(() => {
      this.ensureOpen();
      const now = this.clock();
      const candidates = [...this.jobs.values()]
        .filter((j) => {
          if (req.namespace !== undefined && j.namespace !== req.namespace) return false;
          if (j.status !== 'PENDING' && j.status !== 'RETRY_WAIT') return false;
          if (j.availableAt > now) return false;
          if (req.workers && !req.workers.includes(j.worker)) return false;
          if (req.workerMatches && req.workerMatches.length > 0) {
            const ok = req.workerMatches.some(
              (m) =>
                m.name === j.worker &&
                (m.version === undefined || m.version === j.version) &&
                (m.digest === undefined || m.digest === j.digest),
            );
            if (!ok) return false;
          }
          const def = this.versions.get(this.versionKey(j.worker, j.version));
          if (!def) return false;
          if (def.artifactDigest !== j.digest) return false;
          if (def.state === 'QUARANTINED' || def.state === 'REJECTED' || def.state === 'RETIRED') {
            return false;
          }
          return true;
        })
        .sort((a, b) => {
          if (b.priority !== a.priority) return b.priority - a.priority;
          return a.createdAt - b.createdAt;
        });

      const job = candidates[0];
      if (!job) return null;

      if (job.status === 'RETRY_WAIT') {
        assertJobTransition('RETRY_WAIT', 'PENDING');
        job.status = 'PENDING';
        job.updatedAt = now;
      }

      assertJobTransition(job.status, 'LEASED');
      job.status = 'LEASED';
      job.generation += 1;
      job.leaseOwner = req.owner;
      job.leaseToken = createId('lease');
      job.leaseUntil = now + req.leaseMs;
      job.updatedAt = now;

      return {
        jobId: job.id,
        worker: job.worker,
        version: job.version,
        digest: job.digest,
        payload: job.payload,
        attempt: job.attempts + 1,
        leaseOwner: job.leaseOwner,
        leaseToken: job.leaseToken,
        generation: job.generation,
        leaseUntil: job.leaseUntil,
        timeoutMs: job.timeoutMs,
        ...(job.idempotencyKey !== undefined ? { idempotencyKey: job.idempotencyKey } : {}),
        ...(job.checkpoint !== undefined ? { previousCheckpoint: job.checkpoint } : {}),
      };
    });
  }

  async releaseClaim(lease: JobLease): Promise<boolean> {
    return this.serial(() => {
      this.ensureOpen();
      const job = this.jobs.get(lease.jobId);
      if (!job || !this.matchesLease(job, lease)) return false;
      if (job.status !== 'LEASED') return false;
      assertJobTransition(job.status, 'PENDING');
      job.status = 'PENDING';
      delete job.leaseOwner;
      delete job.leaseToken;
      delete job.leaseUntil;
      job.availableAt = this.clock();
      job.updatedAt = this.clock();
      return true;
    });
  }

  async markRunning(lease: JobLease): Promise<boolean> {
    return this.serial(() => {
      this.ensureOpen();
      const job = this.jobs.get(lease.jobId);
      if (!job || !this.matchesLease(job, lease)) return false;
      if (job.status !== 'LEASED') return false;
      assertJobTransition(job.status, 'RUNNING');
      job.attempts += 1;
      job.status = 'RUNNING';
      job.updatedAt = this.clock();
      return true;
    });
  }

  async renew(lease: JobLease, leaseMs: number): Promise<boolean> {
    return this.serial(() => {
      this.ensureOpen();
      const job = this.jobs.get(lease.jobId);
      if (!job || !this.matchesLease(job, lease)) return false;
      if (job.status !== 'LEASED' && job.status !== 'RUNNING') return false;
      job.leaseUntil = this.clock() + leaseMs;
      job.updatedAt = this.clock();
      return true;
    });
  }

  async complete(lease: JobLease, result: JsonValue, resultBytes: number): Promise<CommitResult> {
    return this.serial(() => {
      this.ensureOpen();
      const job = this.jobs.get(lease.jobId);
      if (!job) return { committed: false, reason: 'invalid_state' };
      if (!this.matchesLease(job, lease)) {
        return { committed: false, reason: 'lease_lost' };
      }
      if (job.status !== 'RUNNING' && job.status !== 'LEASED') {
        return { committed: false, reason: 'invalid_state' };
      }
      if (resultBytes > this.maxResultBytes) {
        return { committed: false, reason: 'result_too_large' };
      }
      if (!canTransitionJob(job.status, 'COMPLETED')) {
        return { committed: false, reason: 'invalid_state' };
      }
      this.releaseQueueBytes(job);
      job.status = 'COMPLETED';
      job.result = result;
      job.resultBytes = resultBytes;
      delete job.leaseOwner;
      delete job.leaseToken;
      delete job.leaseUntil;
      job.updatedAt = this.clock();
      this.refreshAdmission(job.namespace);
      return { committed: true, reason: 'ok', job: this.toRecord(job) };
    });
  }

  async fail(lease: JobLease, error: JobFailure): Promise<CommitResult> {
    return this.serial(() => {
      this.ensureOpen();
      const job = this.jobs.get(lease.jobId);
      if (!job) return { committed: false, reason: 'invalid_state' };
      if (!this.matchesLease(job, lease)) {
        return { committed: false, reason: 'lease_lost' };
      }
      if (job.status !== 'RUNNING' && job.status !== 'LEASED') {
        return { committed: false, reason: 'invalid_state' };
      }

      const now = this.clock();
      if (error.unknownOutcome) {
        if (!canTransitionJob(job.status, 'UNKNOWN_OUTCOME')) {
          return { committed: false, reason: 'invalid_state' };
        }
        this.releaseQueueBytes(job);
        job.status = 'UNKNOWN_OUTCOME';
        job.error = error;
        delete job.leaseOwner;
        delete job.leaseToken;
        delete job.leaseUntil;
        job.updatedAt = now;
        this.refreshAdmission(job.namespace);
        return { committed: true, reason: 'ok', job: this.toRecord(job) };
      }

      const canRetry =
        error.retryable &&
        job.attempts < job.maxAttempts &&
        (job.retrySafety === 'idempotent' || job.retrySafety === 'checkpointed');

      if (canRetry) {
        if (!canTransitionJob(job.status, 'RETRY_WAIT')) {
          return { committed: false, reason: 'invalid_state' };
        }
        job.status = 'RETRY_WAIT';
        job.error = error;
        job.availableAt = now + Math.min(30_000, 250 * 2 ** Math.max(0, job.attempts - 1));
        delete job.leaseOwner;
        delete job.leaseToken;
        delete job.leaseUntil;
        job.updatedAt = now;
        return { committed: true, reason: 'ok', job: this.toRecord(job) };
      }

      if (!canTransitionJob(job.status, 'FAILED')) {
        return { committed: false, reason: 'invalid_state' };
      }
      this.releaseQueueBytes(job);
      job.status = 'FAILED';
      job.error = error;
      delete job.leaseOwner;
      delete job.leaseToken;
      delete job.leaseUntil;
      job.updatedAt = now;
      this.refreshAdmission(job.namespace);
      return { committed: true, reason: 'ok', job: this.toRecord(job) };
    });
  }

  async recoverExpired(limit: number): Promise<RecoverySummary> {
    return this.serial(() => {
      this.ensureOpen();
      const now = this.clock();
      let recovered = 0;
      let unknownOutcomes = 0;
      let deadLetters = 0;
      const expired = [...this.jobs.values()]
        .filter(
          (j) =>
            (j.status === 'LEASED' || j.status === 'RUNNING') &&
            j.leaseUntil !== undefined &&
            j.leaseUntil < now,
        )
        .slice(0, limit);

      const touched = new Set<string>();
      for (const job of expired) {
        const wasRunning = job.status === 'RUNNING';
        if (wasRunning && job.retrySafety === 'unknown') {
          this.releaseQueueBytes(job);
          job.status = 'UNKNOWN_OUTCOME';
          job.error = {
            code: 'LEASE_EXPIRED',
            message: 'Lease expired while running with unknown retry safety',
            retryable: false,
            unknownOutcome: true,
          };
          unknownOutcomes += 1;
          touched.add(job.namespace);
        } else if (wasRunning && job.attempts >= job.maxAttempts) {
          this.releaseQueueBytes(job);
          job.status = 'DEAD_LETTER';
          job.error = {
            code: 'LEASE_EXPIRED',
            message: 'Lease expired; max attempts exhausted',
            retryable: false,
          };
          deadLetters += 1;
          touched.add(job.namespace);
        } else {
          job.status = 'PENDING';
          job.availableAt = now;
          recovered += 1;
        }
        delete job.leaseOwner;
        delete job.leaseToken;
        delete job.leaseUntil;
        job.updatedAt = now;
      }
      for (const ns of touched) this.refreshAdmission(ns);
      return { recovered, unknownOutcomes, deadLetters };
    });
  }

  async cancel(id: string): Promise<CancelResult> {
    return this.serial(() => {
      this.ensureOpen();
      const job = this.jobs.get(id);
      if (!job) return { cancelled: false, status: 'FAILED', reason: 'not_found' };
      if (isTerminalJob(job.status)) {
        return { cancelled: false, status: job.status, reason: 'already_terminal' };
      }
      if (job.status === 'PENDING' || job.status === 'RETRY_WAIT' || job.status === 'LEASED') {
        if (canTransitionJob(job.status, 'CANCELLED')) {
          this.releaseQueueBytes(job);
          job.status = 'CANCELLED';
          delete job.leaseOwner;
          delete job.leaseToken;
          delete job.leaseUntil;
          job.updatedAt = this.clock();
          this.refreshAdmission(job.namespace);
          return { cancelled: true, status: 'CANCELLED' };
        }
      }
      return {
        cancelled: false,
        status: job.status,
        reason: 'cancellation_requested_but_outcome_uncertain',
      };
    });
  }

  async getJob(id: string): Promise<JobRecord | null> {
    return this.serial(() => {
      this.ensureOpen();
      const job = this.jobs.get(id);
      return job ? this.toRecord(job) : null;
    });
  }

  async listEligible(limit = 50, namespace?: string): Promise<readonly JobRecord[]> {
    return this.serial(() => {
      this.ensureOpen();
      const now = this.clock();
      return [...this.jobs.values()]
        .filter((j) => {
          if (namespace !== undefined && j.namespace !== namespace) return false;
          if ((j.status !== 'PENDING' && j.status !== 'RETRY_WAIT') || j.availableAt > now) {
            return false;
          }
          const def = this.versions.get(this.versionKey(j.worker, j.version));
          if (!def) return false;
          if (def.state === 'QUARANTINED' || def.state === 'REJECTED' || def.state === 'RETIRED') {
            return false;
          }
          return true;
        })
        .sort((a, b) => {
          if (b.priority !== a.priority) return b.priority - a.priority;
          return a.createdAt - b.createdAt;
        })
        .slice(0, limit)
        .map((j) => this.toRecord(j));
    });
  }

  async purgeTerminal(retain: number): Promise<number> {
    return this.serial(() => {
      this.ensureOpen();
      const terminal = [...this.jobs.values()]
        .filter((j) => isTerminalJob(j.status))
        .sort((a, b) => b.updatedAt - a.updatedAt);
      const toDelete = terminal.slice(Math.max(0, retain));
      for (const job of toDelete) {
        this.jobs.delete(job.id);
        if (job.idempotencyKey) {
          const key = this.dedupKey(job.namespace, job.worker, job.idempotencyKey);
          if (this.dedup.get(key) === job.id) this.dedup.delete(key);
        }
      }
      return toDelete.length;
    });
  }

  async counts(namespace?: string): Promise<QueueCounts> {
    return this.serial(() => {
      this.ensureOpen();
      const { pending, running, queueBytes } = this.countActive(namespace);
      const mode = namespace !== undefined ? this.nsState(namespace).admissionMode : undefined;
      return {
        pending,
        running,
        queueBytes,
        ...(mode !== undefined ? { admissionMode: mode } : {}),
      };
    });
  }

  async getAdmissionState(namespace: string): Promise<AdmissionMode> {
    return this.serial(() => {
      this.ensureOpen();
      return this.refreshAdmission(namespace).current;
    });
  }

  async setWatermarkPolicy(namespace: string, policy: WatermarkPolicy): Promise<void> {
    await this.serial(() => {
      this.ensureOpen();
      this.refreshAdmission(namespace, policy);
    });
  }

  async getRestartState(namespace: string): Promise<RestartBudgetState | null> {
    return this.serial(() => {
      this.ensureOpen();
      return this.nsState(namespace).restartState ?? null;
    });
  }

  async saveRestartState(namespace: string, state: RestartBudgetState): Promise<void> {
    await this.serial(() => {
      this.ensureOpen();
      this.nsState(namespace).restartState = state;
    });
  }

  async heartbeatNode(session: NodeSession): Promise<void> {
    await this.serial(() => {
      this.ensureOpen();
      this.nodes.set(`${session.namespace}:${session.nodeId}`, session);
    });
  }

  async listActiveNodes(namespace: string): Promise<readonly NodeSession[]> {
    return this.serial(() => {
      this.ensureOpen();
      const now = this.clock();
      const out: NodeSession[] = [];
      for (const [k, s] of this.nodes) {
        if (s.expiresAt <= now) {
          this.nodes.delete(k);
          continue;
        }
        if (s.namespace === namespace) out.push(s);
      }
      return out;
    });
  }

  async removeNode(namespace: string, nodeId: string): Promise<void> {
    await this.serial(() => {
      this.ensureOpen();
      this.nodes.delete(`${namespace}:${nodeId}`);
    });
  }

  async close(): Promise<void> {
    await this.serial(() => {
      this.closed = true;
      this.connected = false;
    });
  }

  /** Test helper: force unavailable without closing permanently. */
  async disconnectForTests(): Promise<void> {
    await this.serial(() => {
      this.connected = false;
    });
  }

  async reconnectForTests(): Promise<void> {
    await this.serial(() => {
      if (this.closed) throw storageUnavailable();
      this.connected = true;
    });
  }

  private matchesLease(job: MutableJob, lease: JobLease): boolean {
    return (
      job.leaseOwner === lease.leaseOwner &&
      job.leaseToken === lease.leaseToken &&
      job.generation === lease.generation
    );
  }

  private releaseQueueBytes(job: MutableJob): void {
    if (job.payloadBytes > 0) {
      job.payloadBytes = 0;
    }
  }

  private toRecord(job: MutableJob): JobRecord {
    return {
      id: job.id,
      namespace: job.namespace,
      worker: job.worker,
      version: job.version,
      digest: job.digest,
      payload: job.payload,
      payloadDigest: job.payloadDigest,
      priority: job.priority,
      status: job.status,
      attempts: job.attempts,
      maxAttempts: job.maxAttempts,
      availableAt: job.availableAt,
      createdAt: job.createdAt,
      updatedAt: job.updatedAt,
      generation: job.generation,
      ...(job.leaseOwner !== undefined ? { leaseOwner: job.leaseOwner } : {}),
      ...(job.leaseToken !== undefined ? { leaseToken: job.leaseToken } : {}),
      ...(job.leaseUntil !== undefined ? { leaseUntil: job.leaseUntil } : {}),
      ...(job.idempotencyKey !== undefined ? { idempotencyKey: job.idempotencyKey } : {}),
      ...(job.result !== undefined ? { result: job.result } : {}),
      ...(job.error !== undefined ? { error: job.error } : {}),
      ...(job.checkpoint !== undefined ? { checkpoint: job.checkpoint } : {}),
    };
  }
}

export function payloadDigest(payload: JsonValue): string {
  return digestOf(JSON.stringify(payload));
}
