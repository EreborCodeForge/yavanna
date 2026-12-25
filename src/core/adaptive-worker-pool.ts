import { MemoryAdapter, payloadDigest } from '../adapters/storage/memory/memory-adapter.js';
import { ProcessAdapter } from '../adapters/execution/process/process-adapter.js';
import { ThreadAdapter } from '../adapters/execution/thread/thread-adapter.js';
import {
  resolveConfig,
  type AdaptiveWorkerPoolOptions,
  type ResolvedPoolConfig,
} from '../contracts/config.js';
import {
  invalidInput,
  poolClosed,
  poolNotStarted,
  queueFull,
  payloadTooLarge,
  storageUnavailable,
  unknownWorker,
  waitTimeout,
  workerUnavailable,
  YavannaError,
} from '../contracts/errors.js';
import { assertJsonValue, estimateJsonBytes, type JsonValue } from '../contracts/json.js';
import type { ExecutionAdapter, InstanceHandle } from '../contracts/execution.js';
import type { StorageAdapter, WatermarkPolicy } from '../contracts/storage.js';
import type {
  CloseOptions,
  JobLease,
  JobReceipt,
  JobRecord,
  JobStatus,
  JobWaitOptions,
  NodeSession,
  PoolMetrics,
  PoolStatus,
  RegisterWorkerRequest,
  RegistrationReceipt,
  ResolvedWorkerDefinition,
  SpawnReason,
  SubmitJobRequest,
  PoolLifecycleState,
  PoolHealth,
} from '../contracts/types.js';
import { resolveAuthorizedHandlerPath } from '../registry/artifact.js';
import { type ResourceBudget } from '../resources/budget.js';
import { discoverInfrastructure, type InfraSnapshot } from '../resources/discovery.js';
import { ResourceGovernor, type GovernorSnapshot } from '../resources/governor.js';
import { ConcurrencyExplorer } from '../optimization/hill-climb.js';
import { WorkloadClassifier, type ClassificationResult } from '../optimization/classifier.js';
import { WorkloadProfiler } from '../optimization/profiler.js';
import { BackpressureController } from '../safety/backpressure.js';
import { CircuitBreaker } from '../safety/circuit-breaker.js';
import { FairnessScheduler } from '../safety/fairness.js';
import { isFailureRecoveryReason, RestartGuard } from '../safety/restart-guard.js';
import { assertPoolTransition, isTerminalJob } from '../state/transitions.js';
import { EventBus, type PoolEventListener } from '../telemetry/events.js';
import { createHash } from 'node:crypto';
import fs from 'node:fs/promises';

interface ManagedInstance {
  handle: InstanceHandle;
  definition: ResolvedWorkerDefinition;
  busy: boolean;
  lastUsedAt: number;
  abort?: AbortController;
}

interface ArtifactLock {
  path: string;
  digest: string;
  mtimeMs: number;
  size: number;
}

const IDLE_EVICT_MS = 30_000;
const MAX_TERMINAL_RETAIN = 500;
const MAX_WAITERS_TOTAL = 1_000;

export class AdaptiveWorkerPool {
  private readonly config: ResolvedPoolConfig;
  private readonly storage: StorageAdapter;
  private readonly execution: ExecutionAdapter;
  private readonly backpressure: BackpressureController;
  private readonly restartGuard: RestartGuard;
  private readonly fairness = new FairnessScheduler();
  private readonly profiler = new WorkloadProfiler();
  private readonly classifier = new WorkloadClassifier();
  private readonly events = new EventBus();
  private readonly breakers = new Map<string, CircuitBreaker>();
  private readonly artifactLocks = new Map<string, ArtifactLock>();
  private readonly pendingRecoveryReason = new Map<string, SpawnReason>();
  private readonly ownerId: string;

  private lifecycle: PoolLifecycleState = 'STOPPED';
  private health: PoolHealth = 'HEALTHY';
  private started = false;
  private startedAt = 0;
  private dispatchTimer: NodeJS.Timeout | null = null;
  private recoverTimer: NodeJS.Timeout | null = null;
  private optimizeTimer: NodeJS.Timeout | null = null;
  private heartbeatTimer: NodeJS.Timeout | null = null;
  private instances = new Map<string, ManagedInstance>();
  private allocating = 0;
  private dispatchRunning = false;
  private recoverRunning = false;
  private abortingDispatch = false;
  private closePromise: Promise<void> | null = null;
  private storageHealthy = true;
  private readonly inflight = new Set<Promise<void>>();
  private explorer: ConcurrencyExplorer | null = null;
  private infra: InfraSnapshot | null = null;
  private budget: ResourceBudget | null = null;
  private governor: ResourceGovernor | null = null;

  private readonly waiters = new Map<
    string,
    Set<{
      resolve: (job: JobRecord) => void;
      reject: (err: Error) => void;
    }>
  >();

  private readonly pauseWaiters = new Set<{
    resolve: () => void;
    reject: (err: Error) => void;
  }>();

  private readonly counters: PoolMetrics = {
    jobsAccepted: 0,
    jobsCompleted: 0,
    jobsFailed: 0,
    jobsUnknown: 0,
    jobsPending: 0,
    jobsRunning: 0,
    queueBytes: 0,
    workersActive: 0,
    workerRestarts: 0,
    leaseLost: 0,
    backpressureEvents: 0,
    workersCreated: 0,
    workersTerminated: 0,
    workersEvicted: 0,
    workersRestarted: 0,
    restartAttempts: 0,
    restartDenied: 0,
    startupFailures: 0,
    workersCrashed: 0,
    workersTimedOut: 0,
    workersQuarantined: 0,
    scaleUpEvents: 0,
    scaleDownEvents: 0,
    backpressureTransitions: 0,
    admissionRejected: 0,
    queueHardLimitRejected: 0,
    watermarkRejected: 0,
    jobTerminalByStatus: {
      COMPLETED: 0,
      FAILED: 0,
      DEAD_LETTER: 0,
      CANCELLED: 0,
      UNKNOWN_OUTCOME: 0,
    },
  };

  readonly jobs: {
    get: (id: string) => Promise<JobRecord | null>;
    wait: (id: string, opts?: JobWaitOptions) => Promise<JobRecord>;
    cancel: (id: string) => Promise<void>;
    replay: (id: string) => Promise<JobReceipt>;
  };

  readonly workers: {
    activate: (name: string, version: string) => Promise<void>;
    drain: (name: string, version: string) => Promise<void>;
    disable: (name: string, version: string) => Promise<void>;
    resume: (name: string, version: string) => Promise<void>;
  };

  constructor(options: AdaptiveWorkerPoolOptions = {}) {
    this.config = resolveConfig(options);
    this.storage =
      options.storage ??
      new MemoryAdapter({
        maxPending: this.config.queue.maxPending,
        maxOutstandingBytes: this.config.queue.maxOutstandingBytes,
        maxResultBytes: this.config.queue.maxResultBytes,
        clock: this.config.clock,
      });
    if (options.execution?.adapter && typeof options.execution.adapter !== 'string') {
      this.execution = options.execution.adapter;
    } else if (options.execution?.adapter === 'thread') {
      this.execution = new ThreadAdapter();
    } else {
      this.execution = new ProcessAdapter({
        envAllowlist: this.config.envAllowlist,
      });
    }
    this.backpressure = new BackpressureController(this.config.backpressure);
    this.restartGuard = new RestartGuard(this.config.supervision, this.config.clock);
    this.ownerId =
      this.config.node.nodeId ??
      `pool_${process.pid}_${Math.random().toString(36).slice(2, 8)}`;

    this.jobs = {
      get: (id) => this.getJob(id),
      wait: (id, opts) => this.waitJob(id, opts),
      cancel: async (id) => {
        const res = await this.storage.cancel(id);
        if (res.cancelled) {
          const job = await this.storage.getJob(id);
          if (job) {
            this.recordTerminal(job);
            this.notifyWaiters(job);
            this.events.emit({
              type: 'job.cancelled',
              at: this.config.clock(),
              namespace: this.config.namespace,
              jobId: job.id,
              worker: job.worker,
              version: job.version,
              digest: job.digest,
            });
          }
          this.wakePauseWaiters();
        }
      },
      replay: (id) => this.replayJob(id),
    };

    this.workers = {
      activate: async (name, version) => {
        const def = await this.storage.getVersion(name, version);
        if (!def) throw unknownWorker(`${name}@${version}`);
        await this.storage.activate({
          name,
          version,
          digest: def.artifactDigest,
        });
      },
      drain: async (name, version) => {
        await this.storage.setVersionState(name, version, 'DRAINING');
      },
      disable: async (name, version) => {
        await this.storage.setVersionState(name, version, 'RETIRED');
      },
      resume: (name, version) => this.resumeWorker(name, version),
    };
  }

  get nodeId(): string {
    return this.ownerId;
  }

  on(listener: PoolEventListener): () => void {
    return this.events.on(listener);
  }

  eventHistory() {
    return this.events.history();
  }

  governorSnapshot(): GovernorSnapshot | null {
    return this.governor?.snapshot() ?? null;
  }

  workloadClassifications(): Record<string, ClassificationResult> {
    const out: Record<string, ClassificationResult> = {};
    const ctx = {
      activeWorkers: Math.max(1, this.instances.size),
      effectiveCores: this.infra?.effectiveCores ?? 1,
      cpuPressureSomeAvg10: this.infra?.cpuPressureSomeAvg10 ?? null,
    };
    for (const [k, snap] of Object.entries(this.profiler.allSnapshots(this.config.clock()))) {
      out[k] = this.classifier.classify(snap, ctx);
    }
    return out;
  }

  async activeNodes(): Promise<readonly NodeSession[]> {
    this.ensureAcceptingCommands();
    if (!this.storage.listActiveNodes) return [];
    return this.storage.listActiveNodes(this.config.namespace);
  }

  private watermarkPolicy(): WatermarkPolicy {
    return {
      highWatermark: this.config.backpressure.highWatermark,
      lowWatermark: this.config.backpressure.lowWatermark,
      enforce: true,
    };
  }

  async start(): Promise<void> {
    if (this.lifecycle === 'RUNNING' || this.lifecycle === 'RECOVERING') return;
    assertPoolTransition(this.lifecycle, 'BOOTING');
    this.lifecycle = 'BOOTING';
    this.abortingDispatch = false;
    this.closePromise = null;
    try {
      await this.storage.connect();
      const health = await this.storage.health();
      if (!health.ok) {
        throw storageUnavailable(new Error(health.message ?? 'storage unhealthy'));
      }
      this.storageHealthy = true;
      await this.storage.setWatermarkPolicy?.(this.config.namespace, this.watermarkPolicy());

      assertPoolTransition(this.lifecycle, 'RECOVERING');
      this.lifecycle = 'RECOVERING';
      this.events.emit({
        type: 'recovery.started',
        at: this.config.clock(),
        namespace: this.config.namespace,
      });

      // Restore persisted restart budgets if available (F03/F12).
      const savedRestart = await this.storage.getRestartState?.(this.config.namespace);
      if (savedRestart) {
        this.restartGuard.importState(savedRestart);
      }

      // Recover expired leases & reconcile any leftover quarantined jobs in batches.
      const summary = await this.storage.recoverExpired(100);
      await this.reconcileQuarantinedBatch();
      this.events.emit({
        type: 'recovery.completed',
        at: this.config.clock(),
        namespace: this.config.namespace,
        data: {
          recovered: summary.recovered,
          unknownOutcomes: summary.unknownOutcomes,
          deadLetters: summary.deadLetters,
        },
      });

      this.infra = await discoverInfrastructure();
      this.governor = new ResourceGovernor(this.infra, this.config.resources, {
        minWorkers: this.config.execution.minWorkers,
        configuredMaxWorkers: this.config.execution.maxWorkers,
        absoluteMaxWorkers: this.config.execution.absoluteMaxWorkers,
        isolation: this.execution.capabilities.isolation,
      });
      this.budget = this.governor.snapshot().resourceBudget;
      const initialSlots = Math.max(
        this.config.execution.minWorkers,
        Math.min(this.governor.effectiveCeiling(), Math.ceil(this.infra.effectiveCpuCapacity)),
      );
      this.explorer = new ConcurrencyExplorer(
        initialSlots,
        this.config.execution.minWorkers,
        this.governor.effectiveCeiling(),
        this.config.optimization.exploration,
        this.config.optimization.rollbackOnRegression,
      );

      assertPoolTransition(this.lifecycle, 'RUNNING');
      this.lifecycle = 'RUNNING';
      this.started = true;
      this.startedAt = this.config.clock();
      this.backpressure.open();

      this.dispatchTimer = setInterval(() => {
        void this.safeDispatch();
      }, 25);
      this.recoverTimer = setInterval(() => {
        void this.safeRecover();
      }, 1_000);
      this.optimizeTimer = setInterval(() => {
        void this.safeOptimize();
      }, this.config.optimization.intervalMs);
      this.dispatchTimer.unref?.();
      this.recoverTimer.unref?.();
      this.optimizeTimer.unref?.();

      if (this.storage.heartbeatNode) {
        await this.sendHeartbeat().catch(() => undefined);
        this.heartbeatTimer = setInterval(() => {
          void this.sendHeartbeat().catch(() => undefined);
        }, this.config.node.heartbeatIntervalMs);
        this.heartbeatTimer.unref?.();
      }

      this.events.emit({
        type: 'pool.started',
        at: this.config.clock(),
        namespace: this.config.namespace,
        data: {
          maxWorkers: this.maxWorkerSlots(),
          safeCeiling: this.governor.safeCeiling(),
        },
      });
      void this.safeDispatch();
    } catch (err) {
      this.lifecycle = 'STOPPED';
      this.health = 'FAILED';
      throw err;
    }
  }

  private async sendHeartbeat(): Promise<void> {
    if (!this.storage.heartbeatNode) return;
    const now = this.config.clock();
    const workers = [...this.artifactLocks.entries()].map(([key, lock]) => {
      const idx = key.lastIndexOf('@');
      return {
        name: key.slice(0, idx),
        version: key.slice(idx + 1),
        digest: lock.digest,
      };
    });
    await this.storage.heartbeatNode({
      nodeId: this.ownerId,
      namespace: this.config.namespace,
      startedAt: this.startedAt,
      lastHeartbeatAt: now,
      expiresAt: now + this.config.node.heartbeatTtlMs,
      workers,
      maxWorkers: this.maxWorkerSlots(),
      activeWorkers: this.instances.size,
    });
  }

  async register(request: RegisterWorkerRequest): Promise<RegistrationReceipt> {
    this.ensureAcceptingCommands();
    if (!request.name || !/^[a-zA-Z0-9][a-zA-Z0-9._-]{0,127}$/.test(request.name)) {
      throw invalidInput('Invalid worker name');
    }
    if (!request.version || !/^[a-zA-Z0-9][a-zA-Z0-9._-]{0,63}$/.test(request.version)) {
      throw invalidInput('Invalid worker version');
    }

    const { absolutePath, digest } = await resolveAuthorizedHandlerPath(
      request.handler,
      this.config.authorizedRoots,
    );
    const stat = await fs.stat(absolutePath);
    this.artifactLocks.set(`${request.name}@${request.version}`, {
      path: absolutePath,
      digest,
      mtimeMs: stat.mtimeMs,
      size: stat.size,
    });

    const def: ResolvedWorkerDefinition = {
      name: request.name,
      version: request.version,
      mode: 'managed',
      handlerPath: absolutePath,
      artifactDigest: digest,
      retrySafety: request.retrySafety ?? 'unknown',
      timeoutMs: request.timeoutMs ?? this.config.execution.taskTimeoutMs,
      state: 'ACTIVE',
      registeredAt: this.config.clock(),
      ...(request.inputSchema !== undefined ? { inputSchema: request.inputSchema } : {}),
      ...(request.outputSchema !== undefined ? { outputSchema: request.outputSchema } : {}),
    };

    const receipt = await this.storage.register(def);
    if (
      receipt.state !== 'QUARANTINED' &&
      (receipt.created || (await this.storage.getActiveVersion(request.name)) === null)
    ) {
      await this.storage.activate({
        name: def.name,
        version: def.version,
        digest: def.artifactDigest,
      });
    }
    this.events.emit({
      type: 'worker.registered',
      at: this.config.clock(),
      namespace: this.config.namespace,
      worker: def.name,
      version: def.version,
      digest: def.artifactDigest,
      data: { worker: def.name, version: def.version },
    });
    if (receipt.state !== 'QUARANTINED') {
      await this.ensureCapacity(def, 'INITIAL');
    }
    void this.sendHeartbeat().catch(() => undefined);
    return receipt;
  }

  private async resumeWorker(name: string, version: string): Promise<void> {
    this.ensureAcceptingCommands();
    const def = await this.storage.getVersion(name, version);
    if (!def) throw unknownWorker(`${name}@${version}`);
    if (def.state !== 'QUARANTINED') {
      throw invalidInput(`Worker ${name}@${version} is not quarantined (state=${def.state})`);
    }
    const prevState = def.state;
    await this.storage.setVersionState(name, version, 'READY');
    await this.storage.activate({ name, version, digest: def.artifactDigest });
    this.restartGuard.resetVersion(name, version);
    this.pendingRecoveryReason.delete(`${name}@${version}`);
    this.breakers.delete(`${name}@${version}`);
    await this.persistRestartState();
    this.events.emit({
      type: 'worker.resumed',
      at: this.config.clock(),
      namespace: this.config.namespace,
      worker: name,
      version,
      digest: def.artifactDigest,
      oldState: prevState,
      newState: 'ACTIVE',
    });
    void this.safeDispatch();
  }

  private async replayJob(id: string): Promise<JobReceipt> {
    this.ensureRunning();
    const orig = await this.storage.getJob(id);
    if (!orig) throw invalidInput(`Job not found: ${id}`);
    if (!isTerminalJob(orig.status)) {
      throw invalidInput(`Cannot replay non-terminal job ${id} (status=${orig.status})`);
    }
    const receipt = await this.submit({
      worker: orig.worker,
      version: orig.version,
      payload: orig.payload,
      priority: orig.priority,
      maxAttempts: orig.maxAttempts,
    });
    this.events.emit({
      type: 'job.replayed',
      at: this.config.clock(),
      namespace: this.config.namespace,
      jobId: receipt.id,
      worker: receipt.worker,
      version: receipt.version,
      digest: receipt.digest,
      data: { originalJobId: orig.id },
    });
    return receipt;
  }

  private async waitForAdmissionSlot(timeoutMs: number): Promise<void> {
    if (this.pauseWaiters.size >= this.config.backpressure.maxWaiters) {
      throw queueFull(this.config.backpressure.waitTimeoutMs, 'pause_waiters_full');
    }
    await new Promise<void>((resolve, reject) => {
      const entry = { resolve, reject };
      this.pauseWaiters.add(entry);
      const timer = setTimeout(() => {
        this.pauseWaiters.delete(entry);
        reject(queueFull(250, 'watermark'));
      }, timeoutMs);
      entry.resolve = () => {
        clearTimeout(timer);
        this.pauseWaiters.delete(entry);
        resolve();
      };
      entry.reject = (err: Error) => {
        clearTimeout(timer);
        this.pauseWaiters.delete(entry);
        reject(err);
      };
    });
  }

  private wakePauseWaiters(): void {
    if (this.pauseWaiters.size === 0) return;
    for (const w of [...this.pauseWaiters]) {
      w.resolve();
    }
  }

  async submit(request: SubmitJobRequest): Promise<JobReceipt> {
    this.ensureRunning();
    assertJsonValue(request.payload, 'payload');
    const payloadBytes = estimateJsonBytes(request.payload);
    if (payloadBytes > this.config.queue.maxPayloadBytes) {
      throw payloadTooLarge(this.config.queue.maxPayloadBytes);
    }

    const waiterCount = [...this.waiters.values()].reduce((n, s) => n + s.size, 0);
    if (waiterCount >= Math.min(MAX_WAITERS_TOTAL, this.config.backpressure.maxWaiters * 10)) {
      this.counters.backpressureEvents += 1;
      this.counters.admissionRejected += 1;
      throw queueFull(250, 'waiters_limit');
    }

    // Resolve worker definition, distinguishing UNKNOWN_WORKER vs WORKER_UNAVAILABLE (F06).
    let active: ResolvedWorkerDefinition | null;
    if (request.version !== undefined) {
      active = await this.storage.getVersion(request.worker, request.version);
      if (!active) {
        const versions = await this.storage.listVersions(request.worker);
        if (versions.length > 0) {
          throw workerUnavailable(request.worker, `version ${request.version} not found`);
        }
        throw unknownWorker(request.worker);
      }
    } else {
      active = await this.storage.getActiveVersion(request.worker);
      if (!active) {
        const versions = await this.storage.listVersions(request.worker);
        if (versions.length > 0) {
          const states = [...new Set(versions.map((v) => v.state))].join(',');
          throw workerUnavailable(request.worker, `no active version (states=${states})`);
        }
        throw unknownWorker(request.worker);
      }
    }

    if (active.state === 'QUARANTINED') {
      throw workerUnavailable(request.worker, 'quarantined');
    }
    if (active.state === 'DRAINING' || active.state === 'RETIRED' || active.state === 'REJECTED') {
      throw workerUnavailable(request.worker, `state=${active.state}`);
    }
    const breaker = this.breakerFor(active.name, active.version);
    if (!breaker.allow()) {
      throw workerUnavailable(request.worker, 'circuit_open');
    }

    const attemptEnqueue = async (): Promise<JobReceipt> => {
      const receipt = await this.storage.enqueue({
        namespace: this.config.namespace,
        worker: active!.name,
        version: active!.version,
        digest: active!.artifactDigest,
        payload: request.payload,
        payloadDigest: payloadDigest(request.payload),
        payloadBytes,
        priority: request.priority ?? 0,
        availableAt: this.config.clock() + (request.delayMs ?? 0),
        maxAttempts: request.maxAttempts ?? this.config.retry.maxAttempts,
        timeoutMs: active!.timeoutMs,
        retrySafety: active!.retrySafety,
        watermark: this.watermarkPolicy(),
        ...(request.idempotencyKey !== undefined
          ? { idempotencyKey: request.idempotencyKey }
          : {}),
      });
      if (receipt.admissionMode) {
        const sync = this.backpressure.sync(receipt.admissionMode);
        if (receipt.admissionTransitioned || sync.changed) {
          this.counters.backpressureTransitions += 1;
          const prev = receipt.previousAdmissionMode ?? sync.previous;
          this.events.emit({
            type: 'backpressure.transition',
            at: this.config.clock(),
            namespace: this.config.namespace,
            oldState: prev,
            newState: receipt.admissionMode,
          });
          if (receipt.admissionMode === 'THROTTLED' || receipt.admissionMode === 'CLOSED') {
            this.counters.backpressureEvents += 1;
            this.events.emit({
              type: 'backpressure.enabled',
              at: this.config.clock(),
              namespace: this.config.namespace,
              reason: receipt.admissionMode === 'CLOSED' ? 'hard_limit' : 'high_watermark',
            });
          } else if (receipt.admissionMode === 'OPEN') {
            this.events.emit({
              type: 'backpressure.disabled',
              at: this.config.clock(),
              namespace: this.config.namespace,
              reason: 'low_watermark_recovered',
            });
          }
        }
      }
      return receipt;
    };

    const pauseDeadline =
      this.config.backpressure.strategy === 'pause'
        ? this.config.clock() + this.config.backpressure.waitTimeoutMs
        : 0;

    while (true) {
      try {
        const receipt = await attemptEnqueue();
        if (!receipt.duplicate) {
          this.counters.jobsAccepted += 1;
          this.events.emit({
            type: 'job.accepted',
            at: this.config.clock(),
            namespace: this.config.namespace,
            jobId: receipt.id,
            worker: receipt.worker,
            version: receipt.version,
            digest: receipt.digest,
            data: { jobId: receipt.id, worker: receipt.worker },
          });
        }
        void this.safeDispatch();
        return receipt;
      } catch (err) {
        if (err instanceof YavannaError) {
          if (err.code === 'QUEUE_FULL') {
            if (
              this.config.backpressure.strategy === 'pause' &&
              err.detail === 'watermark' &&
              this.config.clock() < pauseDeadline
            ) {
              const remaining = Math.max(10, pauseDeadline - this.config.clock());
              await this.waitForAdmissionSlot(remaining);
              this.ensureRunning();
              continue;
            }
            this.counters.admissionRejected += 1;
            this.counters.backpressureEvents += 1;
            if (err.detail === 'watermark') {
              this.counters.watermarkRejected += 1;
              this.backpressure.sync('THROTTLED');
            } else {
              this.counters.queueHardLimitRejected += 1;
              this.backpressure.sync('CLOSED');
            }
          }
          throw err;
        }
        this.storageHealthy = false;
        this.health = 'DEGRADED';
        throw storageUnavailable(err);
      }
    }
  }

  async status(): Promise<PoolStatus> {
    const counts = this.started
      ? await this.storage
          .counts(this.config.namespace)
          .catch(() => ({ pending: 0, running: 0, queueBytes: 0, admissionMode: undefined }))
      : { pending: 0, running: 0, queueBytes: 0, admissionMode: undefined };
    return {
      lifecycle: this.lifecycle,
      health: this.health,
      admission: counts.admissionMode ?? this.backpressure.admission,
      pending: counts.pending,
      running: counts.running,
      workers: this.instances.size,
      queueBytes: counts.queueBytes,
    };
  }

  async metrics(): Promise<PoolMetrics> {
    const counts = this.started
      ? await this.storage
          .counts(this.config.namespace)
          .catch(() => ({ pending: 0, running: 0, queueBytes: 0 }))
      : { pending: 0, running: 0, queueBytes: 0 };
    return {
      ...this.counters,
      jobTerminalByStatus: { ...this.counters.jobTerminalByStatus },
      jobsPending: counts.pending,
      jobsRunning: counts.running,
      queueBytes: counts.queueBytes,
      workersActive: [...this.instances.values()].filter((i) => i.busy).length,
    };
  }

  async close(opts: CloseOptions = {}): Promise<void> {
    if (this.closePromise) return this.closePromise;
    if (this.lifecycle === 'STOPPED') return;
    this.closePromise = this.performClose(opts).finally(() => {
      this.closePromise = null;
    });
    return this.closePromise;
  }

  private async performClose(opts: CloseOptions): Promise<void> {
    const mode = opts.mode ?? 'drain';
    const timeoutMs = opts.timeoutMs ?? (mode === 'abort' ? 2_000 : 30_000);
    if (this.lifecycle === 'RUNNING') {
      assertPoolTransition(this.lifecycle, 'DRAINING');
      this.lifecycle = 'DRAINING';
    }
    this.backpressure.forceClose();

    for (const w of [...this.pauseWaiters]) {
      w.reject(poolClosed());
    }
    this.pauseWaiters.clear();

    if (this.dispatchTimer) {
      clearInterval(this.dispatchTimer);
      this.dispatchTimer = null;
    }
    if (this.recoverTimer) {
      clearInterval(this.recoverTimer);
      this.recoverTimer = null;
    }
    if (this.optimizeTimer) {
      clearInterval(this.optimizeTimer);
      this.optimizeTimer = null;
    }

    const deadline = this.config.clock() + timeoutMs;
    if (mode === 'drain') {
      // Keep dispatching eligible jobs during drain while keeping admission closed (F11).
      while (this.config.clock() < deadline) {
        const counts = await this.storage
          .counts(this.config.namespace)
          .catch(() => ({ pending: 0, running: 0, queueBytes: 0 }));
        if (counts.running === 0 && counts.pending === 0 && this.inflight.size === 0) break;
        const eligible = await this.storage
          .listEligible(1, this.config.namespace)
          .catch(() => []);
        if (counts.running === 0 && eligible.length === 0 && this.inflight.size === 0) {
          // Only delayed/future or quarantined jobs remain; stop waiting.
          break;
        }
        await this.safeDispatch();
        await sleep(25);
      }
    }

    // Stop new dispatch cycles and abort remaining in-flight work.
    this.abortingDispatch = true;
    for (const inst of this.instances.values()) {
      inst.abort?.abort();
    }
    const settle = Promise.allSettled([...this.inflight]);
    await Promise.race([settle, sleep(Math.max(50, deadline - this.config.clock()))]);

    if (this.heartbeatTimer) {
      clearInterval(this.heartbeatTimer);
      this.heartbeatTimer = null;
    }

    // Always clean up execution adapter even if storage fails (F11).
    try {
      await this.execution.close();
    } catch {
      // best-effort cleanup
    }
    this.instances.clear();
    this.governor?.syncActual(0);

    try {
      await this.storage.removeNode?.(this.config.namespace, this.ownerId);
    } catch {
      // ignore
    }
    try {
      await this.storage.close();
    } catch {
      // ignore
    }

    this.lifecycle = 'STOPPED';
    this.started = false;
    this.abortingDispatch = false;
    for (const [, set] of this.waiters) {
      for (const waiter of set) waiter.reject(poolClosed());
    }
    this.waiters.clear();
    this.events.emit({
      type: 'pool.closed',
      at: this.config.clock(),
      namespace: this.config.namespace,
    });
  }

  private ensureRunning(): void {
    if (!this.started || this.lifecycle !== 'RUNNING') {
      if (this.lifecycle === 'DRAINING' || this.lifecycle === 'STOPPED') throw poolClosed();
      throw poolNotStarted();
    }
  }

  private ensureAcceptingCommands(): void {
    if (!this.started) throw poolNotStarted();
    if (this.lifecycle === 'STOPPED' || this.lifecycle === 'DRAINING') throw poolClosed();
  }

  private async getJob(id: string): Promise<JobRecord | null> {
    this.ensureAcceptingCommands();
    return this.storage.getJob(id);
  }

  private async waitJob(id: string, opts: JobWaitOptions = {}): Promise<JobRecord> {
    this.ensureAcceptingCommands();
    const existing = await this.storage.getJob(id);
    if (existing && isTerminalJob(existing.status)) return existing;

    const timeoutMs = opts.timeoutMs ?? 60_000;
    const totalWaiters = [...this.waiters.values()].reduce((n, s) => n + s.size, 0);
    if (totalWaiters >= this.config.backpressure.maxWaiters) {
      throw queueFull(this.config.backpressure.waitTimeoutMs, 'max_waiters');
    }

    return new Promise<JobRecord>((resolve, reject) => {
      const entry = { resolve, reject };
      let set = this.waiters.get(id);
      if (!set) {
        set = new Set();
        this.waiters.set(id, set);
      }
      set.add(entry);

      let pollTimer: NodeJS.Timeout | null = null;
      const cleanup = () => {
        clearTimeout(timer);
        if (pollTimer) clearInterval(pollTimer);
        opts.signal?.removeEventListener('abort', onAbort);
        set!.delete(entry);
        if (set!.size === 0) this.waiters.delete(id);
      };

      const timer = setTimeout(() => {
        cleanup();
        reject(waitTimeout(id, timeoutMs));
      }, timeoutMs);

      const onAbort = () => {
        cleanup();
        reject(
          new YavannaError({ code: 'JOB_CANCELLED', message: 'Wait aborted', retryable: false }),
        );
      };
      opts.signal?.addEventListener('abort', onAbort, { once: true });

      entry.resolve = (job) => {
        cleanup();
        resolve(job);
      };
      entry.reject = (err) => {
        cleanup();
        reject(err);
      };

      // Cross-node completion polling for distributed storage (F17).
      if (this.storage.capabilities.distributed) {
        pollTimer = setInterval(() => {
          void this.storage
            .getJob(id)
            .then((rec) => {
              if (rec && isTerminalJob(rec.status)) {
                entry.resolve(rec);
              }
            })
            .catch(() => undefined);
        }, this.config.node.waitPollIntervalMs);
        pollTimer.unref?.();
      }
    });
  }

  private notifyWaiters(job: JobRecord): void {
    const set = this.waiters.get(job.id);
    if (!set) return;
    for (const waiter of [...set]) waiter.resolve(job);
    this.waiters.delete(job.id);
  }

  private recordTerminal(job: JobRecord): void {
    const st = job.status as JobStatus;
    if (
      st === 'COMPLETED' ||
      st === 'FAILED' ||
      st === 'DEAD_LETTER' ||
      st === 'CANCELLED' ||
      st === 'UNKNOWN_OUTCOME'
    ) {
      this.counters.jobTerminalByStatus[st] += 1;
    }
  }

  private breakerFor(name: string, version: string): CircuitBreaker {
    const key = `${name}@${version}`;
    let breaker = this.breakers.get(key);
    if (!breaker) {
      breaker = new CircuitBreaker({
        failureThreshold: 5,
        openMs: 15_000,
        halfOpenProbes: 1,
        clock: this.config.clock,
      });
      this.breakers.set(key, breaker);
    }
    return breaker;
  }

  private maxWorkerSlots(): number {
    if (this.governor) {
      return this.governor.targetConcurrency();
    }
    const configured = this.config.execution.maxWorkers;
    const absolute = this.config.execution.absoluteMaxWorkers;
    if (configured === 'auto') {
      return Math.max(this.config.execution.minWorkers, Math.min(absolute, 1));
    }
    return Math.max(this.config.execution.minWorkers, Math.min(absolute, configured));
  }

  private async verifyArtifact(def: ResolvedWorkerDefinition): Promise<boolean> {
    const lock = this.artifactLocks.get(`${def.name}@${def.version}`);
    if (!lock) return false;
    try {
      const stat = await fs.stat(lock.path);
      if (stat.mtimeMs !== lock.mtimeMs || stat.size !== lock.size) return false;
      const buf = await fs.readFile(lock.path);
      const digest = createHash('sha256').update(buf).digest('hex');
      return digest === lock.digest && digest === def.artifactDigest;
    } catch {
      return false;
    }
  }

  private async persistRestartState(): Promise<void> {
    if (!this.storage.saveRestartState) return;
    await this.storage
      .saveRestartState(this.config.namespace, this.restartGuard.exportState())
      .catch(() => undefined);
  }

  private async quarantineAndReconcile(
    def: ResolvedWorkerDefinition,
    reason: string,
  ): Promise<void> {
    const res = await this.storage.quarantineVersion(def.name, def.version, {
      pendingJobs: this.config.quarantine.pendingJobs,
      reason,
      batchLimit: this.config.quarantine.batchLimit,
      waitTtlMs: this.config.quarantine.waitTtlMs,
    });
    if (res.quarantined && res.previousState !== 'QUARANTINED') {
      this.counters.workersQuarantined += 1;
      this.health = 'DEGRADED';
      this.events.emit({
        type: 'worker.quarantined',
        at: this.config.clock(),
        namespace: this.config.namespace,
        reason,
        cause: reason,
        worker: def.name,
        version: def.version,
        digest: def.artifactDigest,
        oldState: res.previousState ?? 'UNKNOWN',
        newState: 'QUARANTINED',
        data: { worker: def.name, version: def.version, reconciled: res.reconciledJobs.length },
      });
    }
    this.handleReconciledJobs(res.reconciledJobs, reason);
    if (res.remaining > 0) {
      void this.reconcileQuarantinedBatch();
    }
  }

  private handleReconciledJobs(jobs: readonly JobRecord[], reason: string): void {
    for (const job of jobs) {
      this.recordTerminal(job);
      this.notifyWaiters(job);
      this.events.emit({
        type: 'job.deadLettered',
        at: this.config.clock(),
        namespace: this.config.namespace,
        jobId: job.id,
        worker: job.worker,
        version: job.version,
        digest: job.digest,
        cause: 'WORKER_QUARANTINED',
        reason,
        newState: 'DEAD_LETTER',
      });
    }
    if (jobs.length > 0) {
      this.wakePauseWaiters();
    }
  }

  private async reconcileQuarantinedBatch(): Promise<void> {
    if (this.config.quarantine.pendingJobs !== 'dead-letter') return;
    let guard = 0;
    while (guard < 50) {
      guard += 1;
      const res = await this.storage
        .reconcileQuarantined(this.config.quarantine.batchLimit)
        .catch(() => ({ reconciledJobs: [], remaining: 0 }));
      this.handleReconciledJobs(res.reconciledJobs, 'quarantine_reconciliation');
      if (res.reconciledJobs.length > 0) {
        this.events.emit({
          type: 'quarantine.reconciled',
          at: this.config.clock(),
          namespace: this.config.namespace,
          data: { count: res.reconciledJobs.length, remaining: res.remaining },
        });
      }
      if (res.remaining === 0 || res.reconciledJobs.length === 0) break;
    }
  }

  private async ensureCapacity(
    def: ResolvedWorkerDefinition,
    reason?: SpawnReason,
  ): Promise<ManagedInstance | null> {
    // Only spawn definitions that have a locally authorized artifact matching digest (F17).
    const lock = this.artifactLocks.get(`${def.name}@${def.version}`);
    if (!lock || lock.digest !== def.artifactDigest) return null;

    const forVersion = [...this.instances.values()].filter(
      (i) =>
        i.definition.name === def.name &&
        i.definition.version === def.version &&
        i.definition.artifactDigest === def.artifactDigest,
    );
    const idle = forVersion.find((i) => !i.busy);
    if (idle) return idle;

    // Evict idle workers from other definitions if at capacity
    const ceiling = this.maxWorkerSlots();
    if (this.instances.size + this.allocating >= ceiling) {
      const evicted = await this.evictIdleOther(def);
      if (!evicted && this.instances.size + this.allocating >= ceiling) {
        return null;
      }
    }

    const vKey = `${def.name}@${def.version}`;
    const pendingReason = this.pendingRecoveryReason.get(vKey);
    const spawnReason: SpawnReason =
      reason ??
      pendingReason ??
      (!this.restartGuard.hasHistory(def.name, def.version)
        ? 'INITIAL'
        : forVersion.length > 0
          ? 'SCALE_UP'
          : 'IDLE_REPLACEMENT');

    const decision = this.restartGuard.authorize(def.name, def.version, {
      existingInstances: forVersion.length,
      spawnReason,
    });
    if (isFailureRecoveryReason(spawnReason)) {
      this.counters.restartAttempts += 1;
    }
    if (!decision.allowed) {
      if (isFailureRecoveryReason(spawnReason) || decision.reason.includes('budget')) {
        this.counters.restartDenied += 1;
      }
      if (
        decision.reason === 'version_restart_budget_exhausted' ||
        decision.reason === 'startup_failure_budget_exhausted'
      ) {
        this.pendingRecoveryReason.delete(vKey);
        await this.quarantineAndReconcile(def, decision.reason);
      }
      return null;
    }

    this.allocating += 1;
    this.restartGuard.begin(def.name, def.version);
    try {
      if (decision.backoffMs > 0) await sleep(decision.backoffMs);
      if (this.abortingDispatch || this.lifecycle === 'STOPPED') {
        this.restartGuard.abort(def.name, def.version);
        return null;
      }
      // Re-check version state after backoff sleep (may have been quarantined concurrently).
      const freshDef = await this.storage.getVersion(def.name, def.version);
      if (!freshDef || freshDef.state === 'QUARANTINED' || freshDef.state === 'RETIRED') {
        this.restartGuard.abort(def.name, def.version);
        return null;
      }
      if (!(await this.verifyArtifact(def))) {
        throw invalidInput('Worker artifact changed after registration (immutability violation)');
      }
      const handle = await this.execution.spawn(def, {
        maxPayloadBytes: this.config.queue.maxPayloadBytes,
        maxResultBytes: this.config.queue.maxResultBytes,
        maxLogBytes: this.config.execution.maxLogBytes,
        startupTimeoutMs: this.config.execution.startupTimeoutMs,
        taskTimeoutMs: this.config.execution.taskTimeoutMs,
      });
      const managed: ManagedInstance = {
        handle,
        definition: def,
        busy: false,
        lastUsedAt: this.config.clock(),
      };
      this.instances.set(handle.id, managed);
      this.governor?.syncActual(this.instances.size);
      this.counters.workersCreated += 1;

      if (decision.consumesBudget) {
        this.restartGuard.commit(def.name, def.version, decision.backoffMs);
        this.pendingRecoveryReason.delete(vKey);
        this.counters.workerRestarts += 1;
        this.counters.workersRestarted += 1;
        await this.persistRestartState();
        this.events.emit({
          type: 'worker.restarted',
          at: this.config.clock(),
          namespace: this.config.namespace,
          worker: def.name,
          version: def.version,
          digest: def.artifactDigest,
          instanceId: handle.id,
          reason: spawnReason,
        });
      } else {
        this.restartGuard.markSpawned(def.name, def.version);
        if (spawnReason === 'SCALE_UP') {
          this.counters.scaleUpEvents += 1;
        }
        this.events.emit({
          type: 'worker.created',
          at: this.config.clock(),
          namespace: this.config.namespace,
          worker: def.name,
          version: def.version,
          digest: def.artifactDigest,
          instanceId: handle.id,
          reason: spawnReason,
        });
      }
      return managed;
    } catch (err) {
      const exhausted = this.restartGuard.recordStartupFailure(def.name, def.version);
      this.counters.startupFailures += 1;
      await this.persistRestartState();
      this.health = 'DEGRADED';
      const errMsg = err instanceof Error ? err.message : 'spawn_failed';
      this.events.emit({
        type: 'worker.startupFailed',
        at: this.config.clock(),
        namespace: this.config.namespace,
        worker: def.name,
        version: def.version,
        digest: def.artifactDigest,
        reason: errMsg,
      });
      if (exhausted) {
        this.pendingRecoveryReason.delete(vKey);
        await this.quarantineAndReconcile(def, 'startup_failure_budget_exhausted');
      }
      return null;
    } finally {
      this.allocating -= 1;
    }
  }

  private async evictIdleOther(needed: ResolvedWorkerDefinition): Promise<boolean> {
    const foreignIdle = [...this.instances.values()]
      .filter(
        (i) =>
          !i.busy &&
          (i.definition.name !== needed.name ||
            i.definition.version !== needed.version ||
            i.definition.artifactDigest !== needed.artifactDigest),
      )
      .sort((a, b) => a.lastUsedAt - b.lastUsedAt);
    const now = this.config.clock();
    const candidate =
      foreignIdle.find((i) => now - i.lastUsedAt >= IDLE_EVICT_MS) ?? foreignIdle[0];
    if (!candidate) return false;
    this.instances.delete(candidate.handle.id);
    this.governor?.syncActual(this.instances.size);
    this.counters.workersEvicted += 1;
    this.counters.workersTerminated += 1;
    this.events.emit({
      type: 'worker.evicted',
      at: now,
      namespace: this.config.namespace,
      worker: candidate.definition.name,
      version: candidate.definition.version,
      instanceId: candidate.handle.id,
      reason: 'slot_reclaimed_for_other_definition',
    });
    try {
      await this.execution.terminate(candidate.handle, 2_000);
    } catch {
      // ignore
    }
    return true;
  }

  private async safeDispatch(): Promise<void> {
    try {
      await this.dispatchLoop();
    } catch {
      this.storageHealthy = false;
      this.health = 'DEGRADED';
    }
  }

  private async safeRecover(): Promise<void> {
    if (this.recoverRunning) return;
    this.recoverRunning = true;
    try {
      if (this.lifecycle !== 'RUNNING' && this.lifecycle !== 'DRAINING') return;
      const health = await this.storage.health();
      if (!health.ok) {
        this.storageHealthy = false;
        this.health = 'DEGRADED';
        this.backpressure.forceClose();
        return;
      }
      if (!this.storageHealthy) {
        this.storageHealthy = true;
        this.health = 'HEALTHY';
        const mode = await this.storage.getAdmissionState?.(this.config.namespace);
        this.backpressure.sync(mode ?? 'OPEN');
        this.wakePauseWaiters();
        void this.safeDispatch();
      }
      await this.storage.recoverExpired(50);
      await this.reconcileQuarantinedBatch();
      await this.storage.purgeTerminal(MAX_TERMINAL_RETAIN);

      // Evict long-idle workers
      const now = this.config.clock();
      for (const [id, inst] of this.instances) {
        if (!inst.busy && now - inst.lastUsedAt > IDLE_EVICT_MS * 2) {
          this.instances.delete(id);
          this.governor?.syncActual(this.instances.size);
          this.counters.workersEvicted += 1;
          this.counters.workersTerminated += 1;
          await this.execution.terminate(inst.handle, 1_000).catch(() => undefined);
        }
      }

      // Sync admission state and wake pause waiters if reopened
      const mode = await this.storage.getAdmissionState?.(this.config.namespace);
      if (mode) {
        const sync = this.backpressure.sync(mode);
        if (sync.changed && mode === 'OPEN') {
          this.counters.backpressureTransitions += 1;
          this.events.emit({
            type: 'backpressure.disabled',
            at: now,
            namespace: this.config.namespace,
            oldState: sync.previous,
            newState: 'OPEN',
          });
          this.wakePauseWaiters();
        }
      }
    } catch {
      this.storageHealthy = false;
      this.health = 'DEGRADED';
      this.backpressure.forceClose();
    } finally {
      this.recoverRunning = false;
    }
  }

  private async trimExcessIdleWorkers(target: number): Promise<void> {
    if (this.instances.size <= target) return;
    const idle = [...this.instances.values()]
      .filter((i) => !i.busy)
      .sort((a, b) => a.lastUsedAt - b.lastUsedAt);
    for (const inst of idle) {
      if (this.instances.size <= target) break;
      this.instances.delete(inst.handle.id);
      this.governor?.syncActual(this.instances.size);
      this.counters.workersTerminated += 1;
      await this.execution.terminate(inst.handle, 2_000).catch(() => undefined);
    }
  }

  private async safeOptimize(): Promise<void> {
    try {
      if (this.lifecycle !== 'RUNNING' || !this.governor || !this.explorer) return;
      this.infra = await discoverInfrastructure();
      this.budget = this.governor.updateInfra(this.infra);
      const now = this.config.clock();
      const counts = await this.storage.counts(this.config.namespace);

      // Independent Safety Loop veto (highest priority).
      const memPressure =
        this.infra.memoryLimitBytes !== null &&
        this.infra.memoryCurrentBytes !== null &&
        this.infra.memoryCurrentBytes > this.infra.memoryLimitBytes * 0.92;
      const queuePressure = counts.queueBytes > this.config.queue.maxOutstandingBytes * 0.9;
      const pressure =
        !this.storageHealthy || this.health === 'FAILED' || memPressure || queuePressure;

      if (pressure) {
        const vetoReason = !this.storageHealthy
          ? 'storage_unhealthy'
          : memPressure
            ? 'memory_pressure'
            : queuePressure
              ? 'queue_bytes_pressure'
              : 'pool_failed';
        this.governor.applySafetyVeto(vetoReason);
        this.explorer.vetoTo(this.config.execution.minWorkers, now);
        await this.trimExcessIdleWorkers(this.config.execution.minWorkers);
        this.events.emit({
          type: 'scaling.rolledBack',
          at: now,
          namespace: this.config.namespace,
          reason: vetoReason,
          data: { slots: this.config.execution.minWorkers },
        });
        return;
      }

      if (this.governor.isVetoActive) {
        this.governor.clearSafetyVeto();
      }

      // Only run adaptive exploration in `auto` mode when optimization is enabled.
      if (this.config.execution.maxWorkers !== 'auto' || !this.config.optimization.enabled) {
        await this.trimExcessIdleWorkers(this.governor.targetConcurrency());
        return;
      }

      const win = this.profiler.globalWindow(now, false);
      const { proposal, resetWindow } = this.explorer.propose({
        now,
        throughput: win.throughputPerSec,
        samples: win.samples,
        successRate: win.successRate,
        p95WallMs: win.p95WallMs,
        backlog: counts.pending,
        safetyOk: true,
        minSlots: this.config.execution.minWorkers,
        maxSlots: this.governor.effectiveCeiling(),
      });
      if (resetWindow) {
        this.profiler.globalWindow(now, true);
      }
      if (proposal) {
        const prev = this.governor.targetConcurrency();
        const applied = this.governor.setDesiredConcurrency(proposal.slots);
        this.events.emit({
          type: 'scaling.proposed',
          at: now,
          namespace: this.config.namespace,
          reason: proposal.reason,
          data: { slots: proposal.slots, previous: prev },
        });
        if (proposal.isRollback || applied < prev) {
          this.counters.scaleDownEvents += 1;
          await this.trimExcessIdleWorkers(applied);
          this.events.emit({
            type: proposal.isRollback ? 'scaling.rolledBack' : 'scaling.applied',
            at: now,
            namespace: this.config.namespace,
            reason: proposal.reason,
            data: { slots: applied, previous: prev },
          });
        } else if (applied > prev) {
          this.events.emit({
            type: 'scaling.applied',
            at: now,
            namespace: this.config.namespace,
            reason: proposal.reason,
            data: { slots: applied, previous: prev },
          });
          void this.safeDispatch();
        }
      }
    } catch {
      // optimization must never crash the pool
    }
  }

  private async dispatchLoop(): Promise<void> {
    if (this.dispatchRunning || this.abortingDispatch || !this.storageHealthy) return;
    if (this.lifecycle !== 'RUNNING' && this.lifecycle !== 'DRAINING') return;
    this.dispatchRunning = true;
    try {
      while (!this.abortingDispatch) {
        const idleSlots =
          this.maxWorkerSlots() -
          [...this.instances.values()].filter((i) => i.busy).length -
          this.allocating;
        if (idleSlots <= 0) break;

        const eligible = await this.storage.listEligible(32, this.config.namespace);
        if (eligible.length === 0) break;

        // Group by worker ref and filter strictly to locally authorized artifacts (F17).
        const groups = new Map<string, { name: string; version: string; digest: string }>();
        for (const job of eligible) {
          const lock = this.artifactLocks.get(`${job.worker}@${job.version}`);
          if (!lock || lock.digest !== job.digest) continue;
          groups.set(`${job.worker}@${job.version}#${job.digest}`, {
            name: job.worker,
            version: job.version,
            digest: job.digest,
          });
        }
        if (groups.size === 0) break;
        const ordered = this.fairness.order([...groups.values()], this.config.clock());
        let started = 0;

        for (const group of ordered) {
          if (started >= idleSlots || this.abortingDispatch) break;
          const breaker = this.breakerFor(group.name, group.version);
          if (!breaker.allow()) continue;

          let instance =
            [...this.instances.values()].find(
              (i) =>
                !i.busy &&
                i.definition.name === group.name &&
                i.definition.version === group.version &&
                i.definition.artifactDigest === group.digest,
            ) ?? null;

          if (!instance) {
            const def = await this.storage.getVersion(group.name, group.version);
            if (!def || def.artifactDigest !== group.digest) continue;
            if (def.state === 'QUARANTINED' || def.state === 'RETIRED' || def.state === 'REJECTED') {
              continue;
            }
            instance = await this.ensureCapacity(def);
            if (!instance) continue;
          }

          // Capacity-aware claim: only claim for this exact match now that we have capacity.
          instance.busy = true;
          const lease = await this.storage.claim({
            namespace: this.config.namespace,
            owner: this.ownerId,
            leaseMs: this.config.queue.leaseMs,
            workerMatches: [
              { name: group.name, version: group.version, digest: group.digest },
            ],
          });
          if (!lease) {
            instance.busy = false;
            continue;
          }

          // Version/digest mismatch protection
          if (
            lease.worker !== instance.definition.name ||
            lease.version !== instance.definition.version ||
            lease.digest !== instance.definition.artifactDigest
          ) {
            await this.storage.releaseClaim(lease);
            instance.busy = false;
            continue;
          }

          this.fairness.markServed(group.name, group.version, group.digest, this.config.clock());
          const task = this.runLease(instance, lease).catch(() => undefined);
          this.inflight.add(task);
          void task.finally(() => this.inflight.delete(task));
          started += 1;
        }

        if (started === 0) break;
      }
    } finally {
      this.dispatchRunning = false;
    }
  }

  private async runLease(instance: ManagedInstance, lease: JobLease): Promise<void> {
    instance.busy = true;
    instance.lastUsedAt = this.config.clock();
    const abort = new AbortController();
    instance.abort = abort;
    const started = this.config.clock();
    const adapterLabel = this.execution.capabilities.isolation;
    try {
      const marked = await this.storage.markRunning(lease);
      if (!marked) {
        this.counters.leaseLost += 1;
        this.events.emit({
          type: 'lease.lost',
          at: this.config.clock(),
          namespace: this.config.namespace,
          jobId: lease.jobId,
          worker: lease.worker,
          version: lease.version,
          instanceId: instance.handle.id,
          data: { jobId: lease.jobId },
        });
        return;
      }

      let leaseLost = false;
      let lastRenewedAt = started;
      const triggerLeaseLost = () => {
        if (leaseLost) return;
        leaseLost = true;
        this.counters.leaseLost += 1;
        abort.abort();
        this.instances.delete(instance.handle.id);
        this.governor?.syncActual(this.instances.size);
        void this.execution.terminate(instance.handle, 1_000).catch(() => undefined);
        this.events.emit({
          type: 'lease.lost',
          at: this.config.clock(),
          namespace: this.config.namespace,
          jobId: lease.jobId,
          worker: lease.worker,
          version: lease.version,
          instanceId: instance.handle.id,
          data: { jobId: lease.jobId },
        });
      };
      const renewTimer = setInterval(() => {
        void this.storage
          .renew(lease, this.config.queue.leaseMs)
          .then((ok) => {
            if (ok) {
              lastRenewedAt = this.config.clock();
            } else {
              triggerLeaseLost();
            }
          })
          .catch(() => {
            // If storage stays unreachable past the lease window, lease can no longer be guaranteed.
            if (this.config.clock() - lastRenewedAt >= this.config.queue.leaseMs) {
              triggerLeaseLost();
            }
          });
      }, this.config.queue.renewIntervalMs);
      renewTimer.unref?.();

      let outcome;
      try {
        if (abort.signal.aborted) {
          outcome = {
            kind: 'cancelled' as const,
            error: { code: 'LEASE_LOST', message: 'Lease lost before execution' },
            durationMs: 0,
          };
        } else {
          outcome = await this.execution.execute(
            instance.handle,
            lease,
            {
              maxPayloadBytes: this.config.queue.maxPayloadBytes,
              maxResultBytes: this.config.queue.maxResultBytes,
              maxLogBytes: this.config.execution.maxLogBytes,
              startupTimeoutMs: this.config.execution.startupTimeoutMs,
              taskTimeoutMs: this.config.execution.taskTimeoutMs,
            },
            abort.signal,
          );
        }
      } finally {
        clearInterval(renewTimer);
      }

      const cpuMs = outcome.cpuTimeUs !== undefined ? outcome.cpuTimeUs / 1000 : undefined;

      if (leaseLost || abort.signal.aborted) {
        this.profiler.record(
          lease.worker,
          lease.version,
          { wallMs: this.config.clock() - started, ...(cpuMs !== undefined ? { cpuMs } : {}), success: false },
          this.config.clock(),
          lease.digest,
          adapterLabel,
        );
        // Isolate instance that may still be executing after lease loss/abort (F11).
        if (this.instances.has(instance.handle.id)) {
          this.instances.delete(instance.handle.id);
          this.governor?.syncActual(this.instances.size);
          await this.execution.terminate(instance.handle, 2_000).catch(() => undefined);
        }
        return;
      }

      if (outcome.kind === 'completed') {
        const bytes = estimateJsonBytes(outcome.result);
        const commit = await this.storage.complete(lease, outcome.result, bytes);
        if (!commit.committed) {
          this.counters.leaseLost += 1;
        } else {
          this.counters.jobsCompleted += 1;
          this.breakerFor(lease.worker, lease.version).success();
          this.profiler.record(
            lease.worker,
            lease.version,
            { wallMs: outcome.execDurationMs ?? outcome.durationMs, ...(cpuMs !== undefined ? { cpuMs } : {}), success: true },
            this.config.clock(),
            lease.digest,
            adapterLabel,
          );
          if (commit.job) {
            this.recordTerminal(commit.job);
            this.notifyWaiters(commit.job);
            this.events.emit({
              type: 'job.completed',
              at: this.config.clock(),
              namespace: this.config.namespace,
              jobId: commit.job.id,
              worker: lease.worker,
              version: lease.version,
              attempt: lease.attempt,
              instanceId: instance.handle.id,
              data: { jobId: commit.job.id },
            });
          }
          this.wakePauseWaiters();
        }
        return;
      }

      if (outcome.kind === 'failed' || outcome.kind === 'cancelled') {
        const commit = await this.storage.fail(lease, {
          code: outcome.error.code,
          message: outcome.error.message,
          retryable: outcome.kind === 'failed' ? outcome.error.retryable : false,
        });
        this.breakerFor(lease.worker, lease.version).failure();
        this.profiler.record(
          lease.worker,
          lease.version,
          { wallMs: outcome.durationMs, ...(cpuMs !== undefined ? { cpuMs } : {}), success: false },
          this.config.clock(),
          lease.digest,
          adapterLabel,
        );
        if (!commit.committed) {
          this.counters.leaseLost += 1;
        } else if (commit.job && isTerminalJob(commit.job.status)) {
          this.counters.jobsFailed += 1;
          this.recordTerminal(commit.job);
          this.notifyWaiters(commit.job);
          this.events.emit({
            type: 'job.failed',
            at: this.config.clock(),
            namespace: this.config.namespace,
            jobId: commit.job.id,
            worker: lease.worker,
            version: lease.version,
            cause: outcome.error.code,
            data: { jobId: commit.job.id, code: outcome.error.code },
          });
          this.wakePauseWaiters();
        }
        return;
      }

      // Crashed or timeout (F05): preserve primary cause code (JOB_TIMEOUT vs WORKER_EXIT).
      const isTimeout = outcome.kind === 'timeout';
      if (isTimeout) {
        this.counters.workersTimedOut += 1;
      } else {
        this.counters.workersCrashed += 1;
      }

      const unknown =
        outcome.kind === 'crashed' || (outcome.kind === 'timeout' && outcome.unknownOutcome);
      const commit = await this.storage.fail(lease, {
        code: outcome.error.code,
        message: outcome.error.message,
        retryable: false,
        unknownOutcome: unknown,
      });
      this.breakerFor(lease.worker, lease.version).failure();
      if (!commit.committed) {
        this.counters.leaseLost += 1;
      } else if (commit.job) {
        this.recordTerminal(commit.job);
        if (commit.job.status === 'UNKNOWN_OUTCOME') this.counters.jobsUnknown += 1;
        else this.counters.jobsFailed += 1;
        this.notifyWaiters(commit.job);
        this.events.emit({
          type: 'job.unknown',
          at: this.config.clock(),
          namespace: this.config.namespace,
          jobId: commit.job.id,
          worker: lease.worker,
          version: lease.version,
          attempt: lease.attempt,
          instanceId: instance.handle.id,
          cause: outcome.error.code,
          data: { jobId: commit.job.id, code: outcome.error.code },
        });
        this.wakePauseWaiters();
      }

      this.instances.delete(instance.handle.id);
      this.governor?.syncActual(this.instances.size);
      this.counters.workersTerminated += 1;
      this.events.emit({
        type: 'worker.terminated',
        at: this.config.clock(),
        namespace: this.config.namespace,
        worker: lease.worker,
        version: lease.version,
        instanceId: instance.handle.id,
        cause: outcome.error.code,
      });
      try {
        await this.execution.terminate(instance.handle, 2_000);
      } catch {
        // ignore
      }

      const recoveryReason: SpawnReason = isTimeout ? 'TIMEOUT_RECOVERY' : 'CRASH_RECOVERY';
      const vKey = `${instance.definition.name}@${instance.definition.version}`;
      this.pendingRecoveryReason.set(vKey, recoveryReason);

      if (!this.abortingDispatch && this.lifecycle === 'RUNNING') {
        await this.ensureCapacity(instance.definition, recoveryReason);
      }
    } finally {
      if (this.instances.has(instance.handle.id)) {
        instance.busy = false;
        instance.lastUsedAt = this.config.clock();
        delete instance.abort;
      }
      if (!this.abortingDispatch) {
        void this.safeDispatch();
      }
    }
  }
}

function sleep(ms: number): Promise<void> {
  return new Promise((resolve) => setTimeout(resolve, ms));
}

export type { AdaptiveWorkerPoolOptions, JsonValue };
