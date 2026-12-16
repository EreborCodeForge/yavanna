import { availableParallelism } from 'node:os';
import { MemoryAdapter, payloadDigest } from '../adapters/storage/memory/memory-adapter.js';
import { ProcessAdapter } from '../adapters/execution/process/process-adapter.js';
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
import type { StorageAdapter } from '../contracts/storage.js';
import type {
  CloseOptions,
  JobReceipt,
  JobRecord,
  JobWaitOptions,
  PoolMetrics,
  PoolStatus,
  RegisterWorkerRequest,
  RegistrationReceipt,
  ResolvedWorkerDefinition,
  SubmitJobRequest,
  PoolLifecycleState,
  PoolHealth,
} from '../contracts/types.js';
import { resolveAuthorizedHandlerPath } from '../registry/artifact.js';
import { BackpressureController } from '../safety/backpressure.js';
import { RestartGuard } from '../safety/restart-guard.js';
import { assertPoolTransition, isTerminalJob } from '../state/transitions.js';

interface ManagedInstance {
  handle: InstanceHandle;
  definition: ResolvedWorkerDefinition;
  busy: boolean;
}

export class AdaptiveWorkerPool {
  private readonly config: ResolvedPoolConfig;
  private readonly storage: StorageAdapter;
  private readonly execution: ExecutionAdapter;
  private readonly backpressure: BackpressureController;
  private readonly restartGuard: RestartGuard;
  private readonly ownerId: string;

  private lifecycle: PoolLifecycleState = 'STOPPED';
  private health: PoolHealth = 'HEALTHY';
  private started = false;
  private dispatchTimer: NodeJS.Timeout | null = null;
  private recoverTimer: NodeJS.Timeout | null = null;
  private instances = new Map<string, ManagedInstance>();
  private dispatching = false;
  private readonly waiters = new Map<
    string,
    Set<{
      resolve: (job: JobRecord) => void;
      reject: (err: Error) => void;
    }>
  >();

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
  };

  readonly jobs: {
    get: (id: string) => Promise<JobRecord | null>;
    wait: (id: string, opts?: JobWaitOptions) => Promise<JobRecord>;
    cancel: (id: string) => Promise<void>;
  };

  readonly workers: {
    activate: (name: string, version: string) => Promise<void>;
    drain: (name: string, version: string) => Promise<void>;
    disable: (name: string, version: string) => Promise<void>;
  };

  constructor(options: AdaptiveWorkerPoolOptions = {}) {
    this.config = resolveConfig(options);
    this.storage = options.storage ?? new MemoryAdapter({
      maxPending: this.config.queue.maxPending,
      maxOutstandingBytes: this.config.queue.maxOutstandingBytes,
      maxResultBytes: this.config.queue.maxResultBytes,
      clock: this.config.clock,
    });
    if (
      options.execution?.adapter &&
      typeof options.execution.adapter !== 'string'
    ) {
      this.execution = options.execution.adapter;
    } else {
      this.execution = new ProcessAdapter({
        envAllowlist: this.config.envAllowlist,
      });
    }
    this.backpressure = new BackpressureController(this.config.backpressure);
    this.restartGuard = new RestartGuard(this.config.supervision, this.config.clock);
    this.ownerId = `pool_${process.pid}_${Math.random().toString(36).slice(2, 8)}`;

    this.jobs = {
      get: (id) => this.getJob(id),
      wait: (id, opts) => this.waitJob(id, opts),
      cancel: async (id) => {
        await this.storage.cancel(id);
      },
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
    };
  }

  async start(): Promise<void> {
    if (this.lifecycle === 'RUNNING' || this.lifecycle === 'RECOVERING') return;
    assertPoolTransition(this.lifecycle, 'BOOTING');
    this.lifecycle = 'BOOTING';
    try {
      await this.storage.connect();
      const health = await this.storage.health();
      if (!health.ok) {
        throw storageUnavailable(new Error(health.message ?? 'storage unhealthy'));
      }
      assertPoolTransition(this.lifecycle, 'RECOVERING');
      this.lifecycle = 'RECOVERING';
      await this.storage.recoverExpired(100);
      assertPoolTransition(this.lifecycle, 'RUNNING');
      this.lifecycle = 'RUNNING';
      this.started = true;
      this.backpressure.open();
      this.dispatchTimer = setInterval(() => {
        void this.dispatchLoop();
      }, 25);
      this.recoverTimer = setInterval(() => {
        void this.recoverLoop();
      }, 1_000);
      // Unref so tests/process can exit if pool forgotten — close() still clears them.
      this.dispatchTimer.unref?.();
      this.recoverTimer.unref?.();
      void this.dispatchLoop();
    } catch (err) {
      this.lifecycle = 'STOPPED';
      this.health = 'FAILED';
      throw err;
    }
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
    if (receipt.created || (await this.storage.getActiveVersion(request.name)) === null) {
      await this.storage.activate({
        name: def.name,
        version: def.version,
        digest: def.artifactDigest,
      });
    }
    await this.ensureCapacity(def);
    return receipt;
  }

  async submit(request: SubmitJobRequest): Promise<JobReceipt> {
    this.ensureRunning();
    assertJsonValue(request.payload, 'payload');
    const payloadBytes = estimateJsonBytes(request.payload);
    if (payloadBytes > this.config.queue.maxPayloadBytes) {
      throw payloadTooLarge(this.config.queue.maxPayloadBytes);
    }

    const counts = await this.storage.counts();
    if (
      this.backpressure.shouldReject({
        pending: counts.pending,
        queueBytes: counts.queueBytes,
        maxPending: this.config.queue.maxPending,
        maxBytes: this.config.queue.maxOutstandingBytes,
      })
    ) {
      this.counters.backpressureEvents += 1;
      throw queueFull(250);
    }

    const active =
      request.version !== undefined
        ? await this.storage.getVersion(request.worker, request.version)
        : await this.storage.getActiveVersion(request.worker);
    if (!active) throw unknownWorker(request.worker);
    if (active.state === 'QUARANTINED') {
      throw workerUnavailable(request.worker, 'quarantined');
    }
    if (active.state === 'DRAINING' || active.state === 'RETIRED' || active.state === 'REJECTED') {
      throw workerUnavailable(request.worker, `state=${active.state}`);
    }

    try {
      const receipt = await this.storage.enqueue({
        namespace: this.config.namespace,
        worker: active.name,
        version: active.version,
        digest: active.artifactDigest,
        payload: request.payload,
        payloadDigest: payloadDigest(request.payload),
        payloadBytes,
        priority: request.priority ?? 0,
        availableAt: this.config.clock() + (request.delayMs ?? 0),
        maxAttempts: request.maxAttempts ?? this.config.retry.maxAttempts,
        timeoutMs: active.timeoutMs,
        retrySafety: active.retrySafety,
        ...(request.idempotencyKey !== undefined
          ? { idempotencyKey: request.idempotencyKey }
          : {}),
      });
      if (!receipt.duplicate) this.counters.jobsAccepted += 1;
      void this.dispatchLoop();
      return receipt;
    } catch (err) {
      if (err instanceof YavannaError) throw err;
      throw storageUnavailable(err);
    }
  }

  async status(): Promise<PoolStatus> {
    const counts = this.started
      ? await this.storage.counts().catch(() => ({ pending: 0, running: 0, queueBytes: 0 }))
      : { pending: 0, running: 0, queueBytes: 0 };
    return {
      lifecycle: this.lifecycle,
      health: this.health,
      admission: this.backpressure.admission,
      pending: counts.pending,
      running: counts.running,
      workers: this.instances.size,
      queueBytes: counts.queueBytes,
    };
  }

  async metrics(): Promise<PoolMetrics> {
    const counts = this.started
      ? await this.storage.counts().catch(() => ({ pending: 0, running: 0, queueBytes: 0 }))
      : { pending: 0, running: 0, queueBytes: 0 };
    return {
      ...this.counters,
      jobsPending: counts.pending,
      jobsRunning: counts.running,
      queueBytes: counts.queueBytes,
      workersActive: [...this.instances.values()].filter((i) => i.busy).length,
    };
  }

  async close(opts: CloseOptions = {}): Promise<void> {
    if (this.lifecycle === 'STOPPED') return;
    const mode = opts.mode ?? 'drain';
    const timeoutMs = opts.timeoutMs ?? 30_000;
    if (this.lifecycle === 'RUNNING') {
      assertPoolTransition(this.lifecycle, 'DRAINING');
      this.lifecycle = 'DRAINING';
    }
    this.backpressure.forceClose();
    if (this.dispatchTimer) {
      clearInterval(this.dispatchTimer);
      this.dispatchTimer = null;
    }
    if (this.recoverTimer) {
      clearInterval(this.recoverTimer);
      this.recoverTimer = null;
    }

    const deadline = this.config.clock() + timeoutMs;
    if (mode === 'drain') {
      while (this.config.clock() < deadline) {
        const counts = await this.storage.counts();
        if (counts.running === 0 && counts.pending === 0) break;
        await this.dispatchLoop();
        await sleep(25);
      }
    }

    await this.execution.close();
    this.instances.clear();
    await this.storage.close();
    this.lifecycle = 'STOPPED';
    this.started = false;
    for (const [, set] of this.waiters) {
      for (const waiter of set) {
        waiter.reject(poolClosed());
      }
    }
    this.waiters.clear();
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
    return new Promise<JobRecord>((resolve, reject) => {
      const entry = { resolve, reject };
      let set = this.waiters.get(id);
      if (!set) {
        set = new Set();
        this.waiters.set(id, set);
      }
      set.add(entry);

      const timer = setTimeout(() => {
        set!.delete(entry);
        reject(waitTimeout(id, timeoutMs));
      }, timeoutMs);

      const onAbort = () => {
        clearTimeout(timer);
        set!.delete(entry);
        reject(new YavannaError({ code: 'JOB_CANCELLED', message: 'Wait aborted', retryable: false }));
      };
      opts.signal?.addEventListener('abort', onAbort, { once: true });

      const originalResolve = entry.resolve;
      entry.resolve = (job) => {
        clearTimeout(timer);
        opts.signal?.removeEventListener('abort', onAbort);
        originalResolve(job);
      };
      const originalReject = entry.reject;
      entry.reject = (err) => {
        clearTimeout(timer);
        opts.signal?.removeEventListener('abort', onAbort);
        originalReject(err);
      };
    });
  }

  private notifyWaiters(job: JobRecord): void {
    const set = this.waiters.get(job.id);
    if (!set) return;
    for (const waiter of set) waiter.resolve(job);
    this.waiters.delete(job.id);
  }

  private maxWorkerSlots(): number {
    const configured = this.config.execution.maxWorkers;
    if (configured === 'auto') {
      return Math.min(
        this.config.execution.absoluteMaxWorkers,
        Math.max(this.config.execution.minWorkers, availableParallelism()),
      );
    }
    return Math.min(this.config.execution.absoluteMaxWorkers, configured);
  }

  private async ensureCapacity(def: ResolvedWorkerDefinition): Promise<void> {
    const forVersion = [...this.instances.values()].filter(
      (i) => i.definition.name === def.name && i.definition.version === def.version,
    );
    const idle = forVersion.filter((i) => !i.busy);
    if (idle.length > 0) return;
    if (this.instances.size >= this.maxWorkerSlots()) return;

    const decision = this.restartGuard.authorize(def.name, def.version);
    // First spawn is not a restart — allow even if budget says no only when zero instances
    const isFirst = forVersion.length === 0;
    if (!isFirst && !decision.allowed) {
      await this.storage.setVersionState(def.name, def.version, 'QUARANTINED');
      this.health = 'DEGRADED';
      return;
    }
    if (!isFirst) {
      this.restartGuard.begin(def.name, def.version);
      if (decision.backoffMs > 0) await sleep(decision.backoffMs);
    }
    try {
      const handle = await this.execution.spawn(def, {
        maxPayloadBytes: this.config.queue.maxPayloadBytes,
        maxResultBytes: this.config.queue.maxResultBytes,
        maxLogBytes: this.config.execution.maxLogBytes,
        startupTimeoutMs: this.config.execution.startupTimeoutMs,
        taskTimeoutMs: this.config.execution.taskTimeoutMs,
      });
      this.instances.set(handle.id, { handle, definition: def, busy: false });
      if (!isFirst) {
        this.restartGuard.commit(def.name, def.version, decision.backoffMs);
        this.counters.workerRestarts += 1;
      }
    } catch (err) {
      if (!isFirst) this.restartGuard.abort(def.name, def.version);
      this.health = 'DEGRADED';
      throw err;
    }
  }

  private async recoverLoop(): Promise<void> {
    if (this.lifecycle !== 'RUNNING' && this.lifecycle !== 'DRAINING') return;
    try {
      await this.storage.recoverExpired(50);
    } catch {
      this.health = 'DEGRADED';
      this.backpressure.forceClose();
    }
  }

  private async dispatchLoop(): Promise<void> {
    if (this.dispatching) return;
    if (this.lifecycle !== 'RUNNING' && this.lifecycle !== 'DRAINING') return;
    this.dispatching = true;
    try {
      while (true) {
        const idle = [...this.instances.values()].find((i) => !i.busy);
        let instance = idle;
        if (!instance) {
          // Try to spawn for any pending work by peeking via claim after ensuring capacity
          const probe = await this.storage.claim({
            owner: this.ownerId,
            leaseMs: this.config.queue.leaseMs,
          });
          if (!probe) break;
          // Put it back conceptually by failing claim ownership — we already claimed.
          // Better approach: ensure capacity first using active versions.
          const def = await this.storage.getVersion(probe.worker, probe.version);
          if (!def) {
            await this.storage.fail(probe, {
              code: 'UNKNOWN_WORKER',
              message: 'Worker definition missing',
              retryable: false,
            });
            continue;
          }
          try {
            await this.ensureCapacity(def);
          } catch {
            await this.storage.fail(probe, {
              code: 'SPAWN_FAILED',
              message: 'Unable to spawn worker',
              retryable: true,
              unknownOutcome: false,
            });
            continue;
          }
          instance = [...this.instances.values()].find(
            (i) =>
              !i.busy &&
              i.definition.name === def.name &&
              i.definition.version === def.version &&
              i.definition.artifactDigest === def.artifactDigest,
          );
          if (!instance) {
            // No slot — return job to pending by failing with retry if safe, else unknown
            await this.storage.fail(probe, {
              code: 'NO_CAPACITY',
              message: 'No execution capacity available',
              retryable: true,
            });
            break;
          }
          await this.runLease(instance, probe);
          continue;
        }

        const matchingDefs = new Set(
          [...this.instances.values()]
            .filter((i) => !i.busy)
            .map((i) => i.definition.name),
        );
        const lease = await this.storage.claim({
          owner: this.ownerId,
          leaseMs: this.config.queue.leaseMs,
          workers: [...matchingDefs],
        });
        if (!lease) break;
        const target =
          [...this.instances.values()].find(
            (i) =>
              !i.busy &&
              i.definition.name === lease.worker &&
              i.definition.version === lease.version &&
              i.definition.artifactDigest === lease.digest,
          ) ?? null;
        if (!target) {
          await this.storage.fail(lease, {
            code: 'NO_MATCHING_INSTANCE',
            message: 'No matching idle instance for claimed job',
            retryable: true,
          });
          continue;
        }
        await this.runLease(target, lease);
      }
    } finally {
      this.dispatching = false;
    }
  }

  private async runLease(
    instance: ManagedInstance,
    lease: Awaited<ReturnType<StorageAdapter['claim']>> & object,
  ): Promise<void> {
    instance.busy = true;
    try {
      const marked = await this.storage.markRunning(lease);
      if (!marked) {
        this.counters.leaseLost += 1;
        return;
      }

      const renewTimer = setInterval(() => {
        void this.storage.renew(lease, this.config.queue.leaseMs).then((ok) => {
          if (!ok) this.counters.leaseLost += 1;
        });
      }, this.config.queue.renewIntervalMs);
      renewTimer.unref?.();

      let outcome;
      try {
        outcome = await this.execution.execute(instance.handle, lease, {
          maxPayloadBytes: this.config.queue.maxPayloadBytes,
          maxResultBytes: this.config.queue.maxResultBytes,
          maxLogBytes: this.config.execution.maxLogBytes,
          startupTimeoutMs: this.config.execution.startupTimeoutMs,
          taskTimeoutMs: this.config.execution.taskTimeoutMs,
        });
      } finally {
        clearInterval(renewTimer);
      }

      if (outcome.kind === 'completed') {
        const bytes = estimateJsonBytes(outcome.result);
        const commit = await this.storage.complete(lease, outcome.result, bytes);
        if (!commit.committed) {
          this.counters.leaseLost += 1;
        } else {
          this.counters.jobsCompleted += 1;
          if (commit.job) this.notifyWaiters(commit.job);
        }
        return;
      }

      if (outcome.kind === 'failed') {
        const commit = await this.storage.fail(lease, {
          code: outcome.error.code,
          message: outcome.error.message,
          retryable: outcome.error.retryable,
        });
        if (commit.committed && commit.job) {
          if (isTerminalJob(commit.job.status)) {
            this.counters.jobsFailed += 1;
            this.notifyWaiters(commit.job);
          }
        }
        // Business failure: keep instance (C09)
        return;
      }

      // crash / timeout with unknown outcome — isolate instance
      const unknown =
        outcome.kind === 'crashed' ||
        (outcome.kind === 'timeout' && outcome.unknownOutcome);
      const commit = await this.storage.fail(lease, {
        code: outcome.error.code,
        message: outcome.error.message,
        retryable: false,
        unknownOutcome: unknown,
      });
      if (commit.committed && commit.job) {
        if (commit.job.status === 'UNKNOWN_OUTCOME') this.counters.jobsUnknown += 1;
        else this.counters.jobsFailed += 1;
        this.notifyWaiters(commit.job);
      }

      this.instances.delete(instance.handle.id);
      try {
        await this.execution.terminate(instance.handle, 2_000);
      } catch {
        // ignore
      }
      try {
        await this.ensureCapacity(instance.definition);
      } catch {
        this.health = 'DEGRADED';
      }
    } finally {
      if (this.instances.has(instance.handle.id)) {
        instance.busy = false;
      }
    }
  }
}

function sleep(ms: number): Promise<void> {
  return new Promise((resolve) => setTimeout(resolve, ms));
}

export type { AdaptiveWorkerPoolOptions, JsonValue };
