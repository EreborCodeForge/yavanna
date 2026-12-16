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
  JobLease,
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
import { computeResourceBudget, type ResourceBudget } from '../resources/budget.js';
import { discoverInfrastructure, type InfraSnapshot } from '../resources/discovery.js';
import { HillClimber } from '../optimization/hill-climb.js';
import { WorkloadProfiler } from '../optimization/profiler.js';
import { BackpressureController } from '../safety/backpressure.js';
import { CircuitBreaker } from '../safety/circuit-breaker.js';
import { FairnessScheduler } from '../safety/fairness.js';
import { RestartGuard } from '../safety/restart-guard.js';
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
  private readonly events = new EventBus();
  private readonly breakers = new Map<string, CircuitBreaker>();
  private readonly artifactLocks = new Map<string, ArtifactLock>();
  private readonly ownerId: string;

  private lifecycle: PoolLifecycleState = 'STOPPED';
  private health: PoolHealth = 'HEALTHY';
  private started = false;
  private dispatchTimer: NodeJS.Timeout | null = null;
  private recoverTimer: NodeJS.Timeout | null = null;
  private optimizeTimer: NodeJS.Timeout | null = null;
  private instances = new Map<string, ManagedInstance>();
  private allocating = 0;
  private dispatchRunning = false;
  private readonly inflight = new Set<Promise<void>>();
  private climber: HillClimber | null = null;
  private infra: InfraSnapshot | null = null;
  private budget: ResourceBudget | null = null;
  private closing = false;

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
      // Lazy: ThreadAdapter resolved at start to avoid circular imports in CJS bundle edge cases
      throw invalidInput('Pass a ThreadAdapter instance via execution.adapter');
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

  on(listener: PoolEventListener): () => void {
    return this.events.on(listener);
  }

  eventHistory() {
    return this.events.history();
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
      this.events.emit({
        type: 'recovery.started',
        at: this.config.clock(),
        namespace: this.config.namespace,
      });
      await this.storage.recoverExpired(100);

      this.infra = await discoverInfrastructure();
      this.budget = computeResourceBudget(this.infra, {
        cpuTarget: 0.85,
        memoryReserveRatio: 0.2,
        absoluteMaxWorkers: this.config.execution.absoluteMaxWorkers,
        minWorkers: this.config.execution.minWorkers,
        allowOversubscription: true,
      });
      this.climber = new HillClimber(
        Math.max(1, this.config.execution.minWorkers),
        this.config.execution.minWorkers,
        this.maxWorkerSlots(),
        15_000,
        10,
      );

      assertPoolTransition(this.lifecycle, 'RUNNING');
      this.lifecycle = 'RUNNING';
      this.started = true;
      this.backpressure.open();
      this.dispatchTimer = setInterval(() => {
        void this.safeDispatch();
      }, 25);
      this.recoverTimer = setInterval(() => {
        void this.safeRecover();
      }, 1_000);
      this.optimizeTimer = setInterval(() => {
        void this.safeOptimize();
      }, 5_000);
      this.dispatchTimer.unref?.();
      this.recoverTimer.unref?.();
      this.optimizeTimer.unref?.();
      this.events.emit({
        type: 'pool.started',
        at: this.config.clock(),
        namespace: this.config.namespace,
        data: { maxWorkers: this.maxWorkerSlots() },
      });
      void this.safeDispatch();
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
    if (receipt.created || (await this.storage.getActiveVersion(request.name)) === null) {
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
      data: { worker: def.name, version: def.version },
    });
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

    const waiterCount = [...this.waiters.values()].reduce((n, s) => n + s.size, 0);
    if (waiterCount >= Math.min(MAX_WAITERS_TOTAL, this.config.backpressure.maxWaiters * 10)) {
      this.counters.backpressureEvents += 1;
      throw queueFull(250);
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
      this.events.emit({
        type: 'backpressure.enabled',
        at: this.config.clock(),
        namespace: this.config.namespace,
        reason: 'queue_pressure',
      });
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
    const breaker = this.breakerFor(active.name, active.version);
    if (!breaker.allow()) {
      throw workerUnavailable(request.worker, 'circuit_open');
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
      if (!receipt.duplicate) {
        this.counters.jobsAccepted += 1;
        this.events.emit({
          type: 'job.accepted',
          at: this.config.clock(),
          namespace: this.config.namespace,
          data: { jobId: receipt.id, worker: receipt.worker },
        });
      }
      void this.safeDispatch();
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
    this.closing = true;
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
    if (this.optimizeTimer) {
      clearInterval(this.optimizeTimer);
      this.optimizeTimer = null;
    }

    const deadline = this.config.clock() + timeoutMs;
    if (mode === 'drain') {
      while (this.config.clock() < deadline) {
        const counts = await this.storage.counts();
        if (counts.running === 0 && counts.pending === 0 && this.inflight.size === 0) break;
        await this.safeDispatch();
        await sleep(25);
      }
    }

    // Abort in-flight work and wait briefly
    for (const inst of this.instances.values()) {
      inst.abort?.abort();
    }
    const settle = Promise.allSettled([...this.inflight]);
    await Promise.race([settle, sleep(Math.max(0, deadline - this.config.clock()))]);

    await this.execution.close();
    this.instances.clear();
    await this.storage.close();
    this.lifecycle = 'STOPPED';
    this.started = false;
    this.closing = false;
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
      throw queueFull(this.config.backpressure.waitTimeoutMs);
    }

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
        reject(
          new YavannaError({ code: 'JOB_CANCELLED', message: 'Wait aborted', retryable: false }),
        );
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
    const configured = this.config.execution.maxWorkers;
    const absolute = this.config.execution.absoluteMaxWorkers;
    const budgetMax = this.budget?.maxConcurrentWorkers ?? absolute;
    const climbMax = this.climber?.slots ?? budgetMax;
    // Explicit maxWorkers is honored (capped by absoluteMax). Budget/climber guide `auto` mode.
    if (configured === 'auto') {
      return Math.max(
        this.config.execution.minWorkers,
        Math.min(absolute, budgetMax, climbMax),
      );
    }
    return Math.max(this.config.execution.minWorkers, Math.min(absolute, configured));
  }

  private async verifyArtifact(def: ResolvedWorkerDefinition): Promise<boolean> {
    const lock = this.artifactLocks.get(`${def.name}@${def.version}`);
    if (!lock) return true;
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

  private async ensureCapacity(def: ResolvedWorkerDefinition): Promise<ManagedInstance | null> {
    const forVersion = [...this.instances.values()].filter(
      (i) =>
        i.definition.name === def.name &&
        i.definition.version === def.version &&
        i.definition.artifactDigest === def.artifactDigest,
    );
    const idle = forVersion.find((i) => !i.busy);
    if (idle) return idle;

    // Evict idle workers from other definitions if at capacity
    if (this.instances.size + this.allocating >= this.maxWorkerSlots()) {
      const evicted = await this.evictIdleOther(def);
      if (!evicted && this.instances.size + this.allocating >= this.maxWorkerSlots()) {
        return null;
      }
    }

    const decision = this.restartGuard.authorize(def.name, def.version, {
      existingInstances: forVersion.length,
    });
    if (!decision.allowed) {
      if (decision.reason.includes('budget')) {
        await this.storage.setVersionState(def.name, def.version, 'QUARANTINED');
        this.health = 'DEGRADED';
        this.events.emit({
          type: 'worker.quarantined',
          at: this.config.clock(),
          namespace: this.config.namespace,
          reason: decision.reason,
          data: { worker: def.name, version: def.version },
        });
      }
      return null;
    }

    const isFirstEver = decision.reason === 'first_spawn';
    this.allocating += 1;
    this.restartGuard.begin(def.name, def.version);
    try {
      if (!isFirstEver && decision.backoffMs > 0) await sleep(decision.backoffMs);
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
      if (isFirstEver) {
        this.restartGuard.markSpawned(def.name, def.version);
      } else {
        this.restartGuard.commit(def.name, def.version, decision.backoffMs);
        this.counters.workerRestarts += 1;
      }
      return managed;
    } catch (err) {
      this.restartGuard.abort(def.name, def.version);
      this.health = 'DEGRADED';
      this.events.emit({
        type: 'pool.degraded',
        at: this.config.clock(),
        namespace: this.config.namespace,
        reason: err instanceof Error ? err.message : 'spawn_failed',
      });
      return null;
    } finally {
      this.allocating -= 1;
    }
  }

  private async evictIdleOther(needed: ResolvedWorkerDefinition): Promise<boolean> {
    // Prefer long-idle workers; if none, still evict any idle foreign definition to free a slot.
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
      this.health = 'DEGRADED';
    }
  }

  private async safeRecover(): Promise<void> {
    try {
      if (this.lifecycle !== 'RUNNING' && this.lifecycle !== 'DRAINING') return;
      await this.storage.recoverExpired(50);
      await this.storage.purgeTerminal(MAX_TERMINAL_RETAIN);
      // Evict long-idle workers
      const now = this.config.clock();
      for (const [id, inst] of this.instances) {
        if (!inst.busy && now - inst.lastUsedAt > IDLE_EVICT_MS * 2) {
          this.instances.delete(id);
          await this.execution.terminate(inst.handle, 1_000).catch(() => undefined);
        }
      }
    } catch {
      this.health = 'DEGRADED';
      this.backpressure.forceClose();
    }
  }

  private async safeOptimize(): Promise<void> {
    try {
      if (this.lifecycle !== 'RUNNING' || !this.climber) return;
      this.infra = await discoverInfrastructure();
      this.budget = computeResourceBudget(this.infra, {
        cpuTarget: 0.85,
        memoryReserveRatio: 0.2,
        absoluteMaxWorkers: this.config.execution.absoluteMaxWorkers,
        minWorkers: this.config.execution.minWorkers,
        allowOversubscription: true,
      });
      const counts = await this.storage.counts();
      const pressure =
        this.backpressure.admission === 'CLOSED' ||
        this.health === 'FAILED' ||
        counts.queueBytes > this.config.queue.maxOutstandingBytes * 0.9;
      if (pressure) {
        this.climber.vetoTo(this.config.execution.minWorkers, this.config.clock());
        this.events.emit({
          type: 'scaling.rolledBack',
          at: this.config.clock(),
          namespace: this.config.namespace,
          reason: 'safety_veto',
        });
        return;
      }
      const proposal = this.climber.propose({
        now: this.config.clock(),
        throughput: this.counters.jobsCompleted / Math.max(1, (this.config.clock() % 60_000) / 1000),
        samples: this.counters.jobsCompleted + this.counters.jobsFailed,
        backlog: counts.pending,
        safetyOk: this.health !== 'FAILED' && !pressure,
      });
      if (proposal) {
        this.events.emit({
          type: 'scaling.proposed',
          at: this.config.clock(),
          namespace: this.config.namespace,
          reason: proposal.reason,
          data: { slots: proposal.slots },
        });
        this.events.emit({
          type: 'scaling.applied',
          at: this.config.clock(),
          namespace: this.config.namespace,
          data: { slots: proposal.slots },
        });
      }
    } catch {
      // optimization must never crash the pool
    }
  }

  private async dispatchLoop(): Promise<void> {
    if (this.dispatchRunning || this.closing) return;
    if (this.lifecycle !== 'RUNNING' && this.lifecycle !== 'DRAINING') return;
    this.dispatchRunning = true;
    try {
      // Fill as many idle slots as possible concurrently
      while (!this.closing) {
        const idleSlots = this.maxWorkerSlots() - [...this.instances.values()].filter((i) => i.busy).length - this.allocating;
        if (idleSlots <= 0) break;

        const eligible = await this.storage.listEligible(32);
        if (eligible.length === 0) break;

        // Group by worker ref and apply fairness
        const groups = new Map<string, { name: string; version: string; digest: string }>();
        for (const job of eligible) {
          groups.set(`${job.worker}@${job.version}#${job.digest}`, {
            name: job.worker,
            version: job.version,
            digest: job.digest,
          });
        }
        const ordered = this.fairness.order([...groups.values()], this.config.clock());
        let started = 0;

        for (const group of ordered) {
          if (started >= idleSlots) break;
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
            instance = await this.ensureCapacity(def);
            if (!instance) continue;
          }

          // Capacity-aware claim: only claim for this exact match now that we have capacity
          instance.busy = true;
          const lease = await this.storage.claim({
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

          // Version mismatch protection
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
    try {
      const marked = await this.storage.markRunning(lease);
      if (!marked) {
        this.counters.leaseLost += 1;
        this.events.emit({
          type: 'lease.lost',
          at: this.config.clock(),
          namespace: this.config.namespace,
          data: { jobId: lease.jobId },
        });
        return;
      }

      let leaseLost = false;
      const renewTimer = setInterval(() => {
        void this.storage
          .renew(lease, this.config.queue.leaseMs)
          .then((ok) => {
            if (!ok && !leaseLost) {
              leaseLost = true;
              this.counters.leaseLost += 1;
              abort.abort();
              void this.execution.terminate(instance.handle, 1_000).catch(() => undefined);
              this.events.emit({
                type: 'lease.lost',
                at: this.config.clock(),
                namespace: this.config.namespace,
                data: { jobId: lease.jobId },
              });
            }
          })
          .catch(() => {
            // contain renew failures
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
          outcome = await this.execution.execute(instance.handle, lease, {
            maxPayloadBytes: this.config.queue.maxPayloadBytes,
            maxResultBytes: this.config.queue.maxResultBytes,
            maxLogBytes: this.config.execution.maxLogBytes,
            startupTimeoutMs: this.config.execution.startupTimeoutMs,
            taskTimeoutMs: this.config.execution.taskTimeoutMs,
          });
        }
      } finally {
        clearInterval(renewTimer);
      }

      if (leaseLost || abort.signal.aborted) {
        // Do not commit results after lease loss
        this.profiler.record(lease.worker, lease.version, {
          wallMs: this.config.clock() - started,
          success: false,
        });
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
          this.profiler.record(lease.worker, lease.version, {
            wallMs: outcome.durationMs,
            success: true,
          });
          if (commit.job) {
            this.notifyWaiters(commit.job);
            this.events.emit({
              type: 'job.completed',
              at: this.config.clock(),
              namespace: this.config.namespace,
              data: { jobId: commit.job.id },
            });
          }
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
        this.profiler.record(lease.worker, lease.version, {
          wallMs: outcome.durationMs,
          success: false,
        });
        if (commit.committed && commit.job && isTerminalJob(commit.job.status)) {
          this.counters.jobsFailed += 1;
          this.notifyWaiters(commit.job);
          this.events.emit({
            type: 'job.failed',
            at: this.config.clock(),
            namespace: this.config.namespace,
            data: { jobId: commit.job.id },
          });
        }
        return;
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
      if (commit.committed && commit.job) {
        if (commit.job.status === 'UNKNOWN_OUTCOME') this.counters.jobsUnknown += 1;
        else this.counters.jobsFailed += 1;
        this.notifyWaiters(commit.job);
        this.events.emit({
          type: 'job.unknown',
          at: this.config.clock(),
          namespace: this.config.namespace,
          data: { jobId: commit.job.id },
        });
      }

      this.instances.delete(instance.handle.id);
      try {
        await this.execution.terminate(instance.handle, 2_000);
      } catch {
        // ignore
      }
      await this.ensureCapacity(instance.definition);
    } finally {
      if (this.instances.has(instance.handle.id)) {
        instance.busy = false;
        instance.lastUsedAt = this.config.clock();
        delete instance.abort;
      }
      // Kick dispatcher to fill freed slot
      void this.safeDispatch();
    }
  }
}

function sleep(ms: number): Promise<void> {
  return new Promise((resolve) => setTimeout(resolve, ms));
}

export type { AdaptiveWorkerPoolOptions, JsonValue };
