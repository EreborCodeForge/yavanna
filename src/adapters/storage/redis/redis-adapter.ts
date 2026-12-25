/**
 * RedisAdapter — shared durable queue for multi-engine pull (F16).
 * Requires optional dependency `redis` (v4+).
 *
 * Guarantees depend on Redis persistence configuration (AOF/appendfsync, noeviction, replication).
 * No silent fallback to memory (C05).
 *
 * Topology: all keys within a keyPrefix share the same Redis Cluster hash tag `{yavanna:<prefix>}`
 * so transactions are atomic within that hash slot. Cross-shard/multi-prefix atomic transactions
 * are NOT supported.
 */
import type { StorageCapabilities } from '../../../contracts/capabilities.js';
import {
  idempotencyConflict,
  invalidInput,
  queueFull,
  storageUnavailable,
  unknownWorker,
  unsupportedCapability,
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
import {
  LUA_ACTIVATE,
  LUA_CANCEL,
  LUA_CLAIM,
  LUA_COMPLETE,
  LUA_ENQUEUE,
  LUA_FAIL,
  LUA_MARK_RUNNING,
  LUA_QUARANTINE_AND_RECONCILE,
  LUA_RECOVER_EXPIRED,
  LUA_REGISTER,
  LUA_RELEASE_CLAIM,
  LUA_RENEW,
  LUA_SET_VERSION_STATE,
} from './lua-scripts.js';

export interface RedisDurabilityConfig {
  /** If true, reject connect() if `maxmemory-policy` is not `noeviction` (when CONFIG GET is allowed). */
  readonly requireNoEviction?: boolean;
  /** If true, reject connect() if `appendonly` is not `yes` (when CONFIG GET is allowed). */
  readonly requireAof?: boolean;
}

export interface RedisAdapterOptions {
  readonly url?: string;
  readonly keyPrefix?: string;
  readonly maxPending?: number;
  readonly maxOutstandingBytes?: number;
  readonly maxResultBytes?: number;
  readonly clock?: Clock;
  readonly durability?: RedisDurabilityConfig;
  /** Injected node-redis v4 client for tests; otherwise dynamically imported from `redis`. */
  readonly client?: RedisLike;
}

export interface RedisLike {
  connect(): Promise<unknown>;
  quit(): Promise<unknown>;
  disconnect?(): Promise<unknown>;
  ping(): Promise<string>;
  isOpen?: boolean;
  isReady?: boolean;
  eval(
    script: string,
    options: { keys: string[]; arguments: string[] },
  ): Promise<unknown>;
  get(key: string): Promise<string | null>;
  set(key: string, value: string): Promise<unknown>;
  del(key: string | string[]): Promise<number>;
  hGet(key: string, field: string): Promise<string | null | undefined>;
  hGetAll(key: string): Promise<Record<string, string>>;
  hSet(key: string, field: string | Record<string, string>, value?: string): Promise<number>;
  hDel(key: string, field: string): Promise<number>;
  sMembers(key: string): Promise<string[]>;
  zRange(key: string, start: number, stop: number): Promise<string[]>;
  zRangeByScore(
    key: string,
    min: number | string,
    max: number | string,
    options?: { LIMIT?: { offset: number; count: number } },
  ): Promise<string[]>;
  zRem(key: string, member: string | string[]): Promise<number>;
  zCard(key: string): Promise<number>;
  sendCommand?<T = unknown>(args: string[]): Promise<T>;
  on?(event: string, listener: (...args: unknown[]) => void): void;
}

export interface RedisDurabilityReport {
  readonly checked: boolean;
  readonly appendonly: string | null;
  readonly maxmemoryPolicy: string | null;
  readonly warnings: readonly string[];
}

function parseHgetallReply(raw: unknown): Record<string, string> | null {
  if (!raw) return null;
  if (Array.isArray(raw)) {
    if (raw.length === 0) return null;
    const obj: Record<string, string> = {};
    for (let i = 0; i < raw.length; i += 2) {
      obj[String(raw[i])] = String(raw[i + 1] ?? '');
    }
    return obj;
  }
  if (typeof raw === 'object') {
    const entries = Object.entries(raw as Record<string, unknown>);
    if (entries.length === 0) return null;
    const obj: Record<string, string> = {};
    for (const [k, v] of entries) obj[k] = String(v ?? '');
    return obj;
  }
  return null;
}

export class RedisAdapter implements StorageAdapter {
  readonly capabilities: StorageCapabilities;

  private client: RedisLike | null = null;
  private ownsClient = false;
  private readonly options: RedisAdapterOptions;
  private readonly prefix: string;
  private readonly clock: Clock;
  private readonly maxResultBytes: number;
  private connected = false;
  private closed = false;
  private lastDurability: RedisDurabilityReport = {
    checked: false,
    appendonly: null,
    maxmemoryPolicy: null,
    warnings: [],
  };

  constructor(options: RedisAdapterOptions = {}) {
    this.options = options;
    const tag = options.keyPrefix ?? 'default';
    // Hash tag guarantees all keys under this prefix land in the same Redis Cluster hash slot.
    this.prefix = `{yavanna:${tag}}`;
    this.clock = options.clock ?? (() => Date.now());
    this.maxResultBytes = options.maxResultBytes ?? 1024 * 1024;
    this.capabilities = {
      persistent: true,
      distributed: true,
      atomicClaim: true,
      lease: true,
      // Single-node Redis acks to memory/AOF depending on server config; do not overclaim replica sync unless configured.
      ackLevel: options.durability?.requireAof ? 'disk' : 'memory',
      maxPendingJobs: options.maxPending ?? 10_000,
      maxOutstandingBytes: options.maxOutstandingBytes ?? 256 * 1024 * 1024,
    };
  }

  get durabilityReport(): RedisDurabilityReport {
    return this.lastDurability;
  }

  private k(suffix: string): string {
    return `${this.prefix}:${suffix}`;
  }

  private ensure(): RedisLike {
    if (
      this.closed ||
      !this.connected ||
      !this.client ||
      this.client.isOpen === false ||
      this.client.isReady === false
    ) {
      throw storageUnavailable();
    }
    return this.client;
  }

  async connect(): Promise<void> {
    if (this.closed) throw storageUnavailable(new Error('adapter closed'));
    if (this.options.client) {
      this.client = this.options.client;
      this.ownsClient = false;
      if (!this.client.isOpen) await this.client.connect();
      this.connected = true;
    } else {
      try {
        const dynamicImport = new Function('m', 'return import(m)') as (m: string) => Promise<{
          createClient: (opts: { url?: string }) => RedisLike;
        }>;
        const mod = await dynamicImport('redis');
        this.client = mod.createClient({ url: this.options.url ?? 'redis://127.0.0.1:6379' });
        this.ownsClient = true;
        this.client.on?.('error', () => {
          // Errors are surfaced via health() and command failures; never emit unhandled error events.
        });
        await this.client.connect();
        this.connected = true;
      } catch (err) {
        throw unsupportedCapability(
          `redis (install optional dependency "redis" and ensure server availability): ${
            err instanceof Error ? err.message : String(err)
          }`,
        );
      }
    }

    await this.verifyDurability();
  }

  private async verifyDurability(): Promise<void> {
    const client = this.client;
    if (!client?.sendCommand) return;
    const warnings: string[] = [];
    let appendonly: string | null = null;
    let maxmemoryPolicy: string | null = null;
    try {
      const aofRes = await client.sendCommand<string[] | Record<string, string>>([
        'CONFIG',
        'GET',
        'appendonly',
      ]);
      const aofObj = parseHgetallReply(aofRes);
      appendonly = aofObj?.['appendonly'] ?? null;

      const polRes = await client.sendCommand<string[] | Record<string, string>>([
        'CONFIG',
        'GET',
        'maxmemory-policy',
      ]);
      const polObj = parseHgetallReply(polRes);
      maxmemoryPolicy = polObj?.['maxmemory-policy'] ?? null;

      if (maxmemoryPolicy && maxmemoryPolicy !== 'noeviction') {
        warnings.push(`maxmemory-policy is ${maxmemoryPolicy}; recommended noeviction`);
      }
      if (appendonly && appendonly !== 'yes') {
        warnings.push(`appendonly is ${appendonly}; durability across abrupt crash is not guaranteed`);
      }
      this.lastDurability = { checked: true, appendonly, maxmemoryPolicy, warnings };
    } catch {
      // CONFIG GET may be disabled on managed Redis — record as unchecked rather than crashing unless strict.
      this.lastDurability = {
        checked: false,
        appendonly: null,
        maxmemoryPolicy: null,
        warnings: ['CONFIG GET unavailable; durability settings could not be verified'],
      };
    }

    if (this.options.durability?.requireNoEviction && maxmemoryPolicy !== 'noeviction') {
      await this.close();
      throw invalidInput(
        `Redis maxmemory-policy must be "noeviction" (observed: ${maxmemoryPolicy ?? 'unknown'})`,
      );
    }
    if (this.options.durability?.requireAof && appendonly !== 'yes') {
      await this.close();
      throw invalidInput(`Redis appendonly must be "yes" (observed: ${appendonly ?? 'unknown'})`);
    }
  }

  async health(): Promise<StorageHealth> {
    if (
      this.closed ||
      !this.connected ||
      !this.client ||
      this.client.isOpen === false ||
      this.client.isReady === false
    ) {
      return { ok: false, message: 'not connected' };
    }
    try {
      const pong = await this.client.ping();
      return pong === 'PONG' ? { ok: true } : { ok: false, message: `unexpected ping: ${pong}` };
    } catch (err) {
      return { ok: false, message: err instanceof Error ? err.message : 'redis unhealthy' };
    }
  }

  async register(def: ResolvedWorkerDefinition): Promise<RegistrationReceipt> {
    const c = this.ensure();
    const vKey = `${def.name}@${def.version}`;
    const res = (await c.eval(LUA_REGISTER, {
      keys: [
        this.k('versions'),
        this.k('version_names'),
        this.k(`name_versions:${def.name}`),
        this.k('active'),
      ],
      arguments: [vKey, def.name, def.version, def.artifactDigest, def.state, JSON.stringify(def)],
    })) as string[];
    if (res[0] === 'CONFLICT') throw versionConflict(def.name, def.version);
    return {
      name: def.name,
      version: def.version,
      digest: def.artifactDigest,
      state: (res[1] as WorkerVersionState) ?? def.state,
      created: res[0] === 'CREATED',
    };
  }

  async activate(ref: WorkerRef): Promise<void> {
    const c = this.ensure();
    const res = (await c.eval(LUA_ACTIVATE, {
      keys: [this.k('versions'), this.k('active'), this.k('quarantine_reason')],
      arguments: [ref.name, ref.version, ref.digest, `${ref.name}@${ref.version}`],
    })) as string[];
    if (res[0] === 'NOT_FOUND' || res[0] === 'DIGEST_MISMATCH') {
      throw invalidInput(`Cannot activate unknown version ${ref.name}@${ref.version}`);
    }
    if (res[0] === 'INVALID_STATE') {
      throw invalidInput(`Cannot activate worker in state ${res[1]}`);
    }
  }

  async getActiveVersion(name: string): Promise<ResolvedWorkerDefinition | null> {
    const c = this.ensure();
    const ver = await c.hGet(this.k('active'), name);
    if (!ver) return null;
    return this.getVersion(name, ver);
  }

  async getVersion(name: string, version: string): Promise<ResolvedWorkerDefinition | null> {
    const c = this.ensure();
    const raw = await c.hGet(this.k('versions'), `${name}@${version}`);
    if (!raw) return null;
    return JSON.parse(raw) as ResolvedWorkerDefinition;
  }

  async listVersions(name?: string): Promise<readonly ResolvedWorkerDefinition[]> {
    const c = this.ensure();
    const all = await c.hGetAll(this.k('versions'));
    const defs = Object.values(all).map((v) => JSON.parse(v) as ResolvedWorkerDefinition);
    return name ? defs.filter((d) => d.name === name) : defs;
  }

  async setVersionState(name: string, version: string, state: WorkerVersionState): Promise<void> {
    const c = this.ensure();
    const res = (await c.eval(LUA_SET_VERSION_STATE, {
      keys: [this.k('versions'), this.k('active'), this.k('quarantine_reason')],
      arguments: [name, version, `${name}@${version}`, state],
    })) as string[];
    if (res[0] === 'NOT_FOUND') throw invalidInput(`Unknown version ${name}@${version}`);
  }

  async quarantineVersion(
    name: string,
    version: string,
    options: QuarantineOptions,
  ): Promise<QuarantineResult> {
    const c = this.ensure();
    const vKey = `${name}@${version}`;
    const errJson = JSON.stringify({
      code: 'WORKER_QUARANTINED',
      message: `Worker ${vKey} quarantined: ${options.reason}`,
      retryable: false,
    });
    const res = (await c.eval(LUA_QUARANTINE_AND_RECONCILE, {
      keys: [
        this.k('versions'),
        this.k('active'),
        this.k('quarantine_reason'),
        this.k('ns_set'),
      ],
      arguments: [
        name,
        version,
        vKey,
        options.reason,
        options.pendingJobs ?? 'dead-letter',
        String(options.batchLimit ?? 100),
        String(this.clock()),
        this.prefix,
        String(this.capabilities.maxPendingJobs),
        String(this.capabilities.maxOutstandingBytes),
        errJson,
      ],
    })) as string[];
    if (res[0] === 'NOT_FOUND') {
      return { quarantined: false, previousState: null, reconciledJobs: [], remaining: 0 };
    }
    const previousState = (res[1] as WorkerVersionState) ?? null;
    const remaining = Number(res[2] ?? 0);
    const ids = res.slice(3);
    const reconciledJobs: JobRecord[] = [];
    for (const id of ids) {
      const rec = await this.getJob(id);
      if (rec) reconciledJobs.push(rec);
    }
    return { quarantined: true, previousState, reconciledJobs, remaining };
  }

  async reconcileQuarantined(limit: number): Promise<ReconcileResult> {
    const defs = await this.listVersions();
    const quarantined = defs.filter((d) => d.state === 'QUARANTINED');
    const reconciledJobs: JobRecord[] = [];
    let remaining = 0;
    let budget = limit;
    const c = this.ensure();
    for (const def of quarantined) {
      if (budget <= 0) break;
      const reason =
        (await c.hGet(this.k('quarantine_reason'), `${def.name}@${def.version}`)) ?? 'quarantined';
      const res = await this.quarantineVersion(def.name, def.version, {
        pendingJobs: 'dead-letter',
        reason,
        batchLimit: budget,
      });
      reconciledJobs.push(...res.reconciledJobs);
      remaining += res.remaining;
      budget -= res.reconciledJobs.length;
    }
    return { reconciledJobs, remaining };
  }

  async enqueue(req: AdmissionRequest): Promise<JobReceipt> {
    const c = this.ensure();
    const id = createId('job');
    const now = this.clock();
    const vKey = `${req.worker}@${req.version}`;
    const dedupKey = req.idempotencyKey
      ? this.k(`dedup:${req.namespace}:${req.worker}:${req.idempotencyKey}`)
      : this.k('dedup:__unused__');
    const res = (await c.eval(LUA_ENQUEUE, {
      keys: [
        this.k('versions'),
        this.k('version_names'),
        this.k(`ns:${req.namespace}:state`),
        this.k(`ns:${req.namespace}:ready`),
        this.k(`ns:${req.namespace}:delayed`),
        this.k(`ns:${req.namespace}:wv_queued:${vKey}`),
        this.k('ns_set'),
        this.k(`job:${id}`),
        dedupKey,
      ],
      arguments: [
        id,
        req.namespace,
        req.worker,
        req.version,
        req.digest,
        JSON.stringify(req.payload),
        req.payloadDigest,
        String(req.payloadBytes),
        String(req.priority),
        String(req.availableAt),
        String(now),
        String(req.maxAttempts),
        String(req.timeoutMs),
        req.retrySafety,
        req.idempotencyKey ?? '',
        String(this.capabilities.maxPendingJobs),
        String(this.capabilities.maxOutstandingBytes),
        req.watermark ? String(req.watermark.highWatermark) : '-1',
        req.watermark ? String(req.watermark.lowWatermark) : '-1',
        req.watermark?.enforce ? '1' : '0',
        vKey,
        this.prefix,
      ],
    })) as string[];

    if (res[0] === 'IDEMPOTENCY_CONFLICT') {
      throw idempotencyConflict(req.idempotencyKey ?? '');
    }
    if (res[0] === 'UNKNOWN_WORKER') {
      throw unknownWorker(req.worker);
    }
    if (res[0] === 'WORKER_UNAVAILABLE') {
      throw workerUnavailable(req.worker, res[1] ?? 'unavailable');
    }
    if (res[0] === 'QUEUE_FULL') {
      throw queueFull(250, res[1] ?? 'hard_limit');
    }
    if (res[0] === 'DUPLICATE') {
      return {
        id: res[1]!,
        worker: req.worker,
        version: res[2]!,
        digest: res[3]!,
        status: res[4] as JobStatus,
        acceptedAt: Number(res[5]),
        ...(req.idempotencyKey !== undefined ? { idempotencyKey: req.idempotencyKey } : {}),
        duplicate: true,
        admissionMode: (res[6] as AdmissionMode) ?? 'OPEN',
      };
    }

    const nextMode = (res[2] as AdmissionMode) ?? 'OPEN';
    const prevMode = (res[3] as AdmissionMode) ?? 'OPEN';
    return {
      id: res[1]!,
      worker: req.worker,
      version: req.version,
      digest: req.digest,
      status: 'PENDING',
      acceptedAt: now,
      ...(req.idempotencyKey !== undefined ? { idempotencyKey: req.idempotencyKey } : {}),
      duplicate: false,
      admissionMode: nextMode,
      admissionTransitioned: nextMode !== prevMode,
      ...(nextMode !== prevMode ? { previousAdmissionMode: prevMode } : {}),
    };
  }

  async claim(req: ClaimRequest): Promise<JobLease | null> {
    const c = this.ensure();
    const now = this.clock();
    const token = createId('lease');
    const matches =
      req.workerMatches ??
      (req.workers ? req.workers.map((name) => ({ name })) : undefined);
    const matchesJson = matches && matches.length > 0 ? JSON.stringify(matches) : '';
    const namespaces =
      req.namespace !== undefined ? [req.namespace] : await c.sMembers(this.k('ns_set'));

    for (const ns of namespaces) {
      const raw = await c.eval(LUA_CLAIM, {
        keys: [
          this.k('versions'),
          this.k(`ns:${ns}:ready`),
          this.k(`ns:${ns}:delayed`),
          this.k(`ns:${ns}:leased`),
        ],
        arguments: [String(now), req.owner, token, String(req.leaseMs), this.prefix, matchesJson],
      });
      const map = parseHgetallReply(raw);
      if (map) {
        return {
          jobId: map['id']!,
          worker: map['worker']!,
          version: map['version']!,
          digest: map['digest']!,
          payload: JSON.parse(map['payload'] ?? 'null') as JsonValue,
          attempt: Number(map['attempts'] ?? 0) + 1,
          leaseOwner: map['leaseOwner']!,
          leaseToken: map['leaseToken']!,
          generation: Number(map['generation'] ?? 0),
          leaseUntil: Number(map['leaseUntil'] ?? 0),
          timeoutMs: Number(map['timeoutMs'] ?? 60_000),
          ...(map['idempotencyKey'] ? { idempotencyKey: map['idempotencyKey'] } : {}),
        };
      }
    }
    return null;
  }

  async releaseClaim(lease: JobLease): Promise<boolean> {
    const c = this.ensure();
    const job = await this.getJob(lease.jobId);
    if (!job) return false;
    const res = await c.eval(LUA_RELEASE_CLAIM, {
      keys: [
        this.k(`job:${lease.jobId}`),
        this.k(`ns:${job.namespace}:ready`),
        this.k(`ns:${job.namespace}:leased`),
      ],
      arguments: [
        lease.leaseOwner,
        lease.leaseToken,
        String(lease.generation),
        String(this.clock()),
        lease.jobId,
      ],
    });
    return Number(res) === 1;
  }

  async markRunning(lease: JobLease): Promise<boolean> {
    const c = this.ensure();
    const job = await this.getJob(lease.jobId);
    if (!job) return false;
    const res = await c.eval(LUA_MARK_RUNNING, {
      keys: [
        this.k(`job:${lease.jobId}`),
        this.k(`ns:${job.namespace}:state`),
        this.k(`ns:${job.namespace}:wv_queued:${job.worker}@${job.version}`),
      ],
      arguments: [
        lease.leaseOwner,
        lease.leaseToken,
        String(lease.generation),
        String(this.clock()),
        lease.jobId,
      ],
    });
    return Number(res) === 1;
  }

  async renew(lease: JobLease, leaseMs: number): Promise<boolean> {
    const c = this.ensure();
    const ns = await c.hGet(this.k(`job:${lease.jobId}`), 'namespace');
    if (!ns) return false;
    const now = this.clock();
    const res = await c.eval(LUA_RENEW, {
      keys: [this.k(`job:${lease.jobId}`), this.k(`ns:${ns}:leased`)],
      arguments: [
        lease.leaseOwner,
        lease.leaseToken,
        String(lease.generation),
        String(now),
        String(now + leaseMs),
        lease.jobId,
      ],
    });
    return Number(res) === 1;
  }

  async complete(lease: JobLease, result: JsonValue, resultBytes: number): Promise<CommitResult> {
    if (resultBytes > this.maxResultBytes) return { committed: false, reason: 'result_too_large' };
    const c = this.ensure();
    const ns = await c.hGet(this.k(`job:${lease.jobId}`), 'namespace');
    if (!ns) return { committed: false, reason: 'invalid_state' };
    const res = (await c.eval(LUA_COMPLETE, {
      keys: [
        this.k(`job:${lease.jobId}`),
        this.k(`ns:${ns}:state`),
        this.k(`ns:${ns}:leased`),
        this.k(`ns:${ns}:terminal`),
        this.k(`ns:${ns}:wv_queued:${lease.worker}@${lease.version}`),
      ],
      arguments: [
        lease.leaseOwner,
        lease.leaseToken,
        String(lease.generation),
        JSON.stringify(result),
        String(this.clock()),
        lease.jobId,
        String(this.capabilities.maxPendingJobs),
        String(this.capabilities.maxOutstandingBytes),
      ],
    })) as string[];
    if (res[0] === 'LEASE_LOST') return { committed: false, reason: 'lease_lost' };
    if (res[0] !== 'OK') return { committed: false, reason: 'invalid_state' };
    const job = await this.getJob(lease.jobId);
    return { committed: true, reason: 'ok', ...(job ? { job } : {}) };
  }

  async fail(lease: JobLease, error: JobFailure): Promise<CommitResult> {
    const c = this.ensure();
    const ns = await c.hGet(this.k(`job:${lease.jobId}`), 'namespace');
    if (!ns) return { committed: false, reason: 'invalid_state' };
    const res = (await c.eval(LUA_FAIL, {
      keys: [
        this.k(`job:${lease.jobId}`),
        this.k(`ns:${ns}:state`),
        this.k(`ns:${ns}:leased`),
        this.k(`ns:${ns}:delayed`),
        this.k(`ns:${ns}:terminal`),
        this.k(`ns:${ns}:wv_queued:${lease.worker}@${lease.version}`),
      ],
      arguments: [
        lease.leaseOwner,
        lease.leaseToken,
        String(lease.generation),
        JSON.stringify(error),
        error.retryable ? '1' : '0',
        error.unknownOutcome ? '1' : '0',
        String(this.clock()),
        lease.jobId,
        String(this.capabilities.maxPendingJobs),
        String(this.capabilities.maxOutstandingBytes),
      ],
    })) as string[];
    if (res[0] === 'LEASE_LOST') return { committed: false, reason: 'lease_lost' };
    if (res[0] !== 'OK') return { committed: false, reason: 'invalid_state' };
    const job = await this.getJob(lease.jobId);
    return { committed: true, reason: 'ok', ...(job ? { job } : {}) };
  }

  async recoverExpired(limit: number): Promise<RecoverySummary> {
    const c = this.ensure();
    const now = this.clock();
    const namespaces = await c.sMembers(this.k('ns_set'));
    let recovered = 0;
    let unknownOutcomes = 0;
    let deadLetters = 0;
    let remaining = limit;
    for (const ns of namespaces) {
      if (remaining <= 0) break;
      const res = (await c.eval(LUA_RECOVER_EXPIRED, {
        keys: [
          this.k(`ns:${ns}:leased`),
          this.k(`ns:${ns}:ready`),
          this.k(`ns:${ns}:terminal`),
          this.k(`ns:${ns}:state`),
        ],
        arguments: [
          String(now),
          String(remaining),
          this.prefix,
          ns,
          String(this.capabilities.maxPendingJobs),
          String(this.capabilities.maxOutstandingBytes),
        ],
      })) as number[];
      const r = Number(res[0] ?? 0);
      const u = Number(res[1] ?? 0);
      const d = Number(res[2] ?? 0);
      recovered += r;
      unknownOutcomes += u;
      deadLetters += d;
      remaining -= r + u + d;
    }
    return { recovered, unknownOutcomes, deadLetters };
  }

  async cancel(id: string): Promise<CancelResult> {
    const c = this.ensure();
    const map = await c.hGetAll(this.k(`job:${id}`));
    if (!map || !map['id']) return { cancelled: false, status: 'FAILED', reason: 'not_found' };
    const ns = map['namespace']!;
    const res = (await c.eval(LUA_CANCEL, {
      keys: [
        this.k(`job:${id}`),
        this.k(`ns:${ns}:state`),
        this.k(`ns:${ns}:ready`),
        this.k(`ns:${ns}:delayed`),
        this.k(`ns:${ns}:leased`),
        this.k(`ns:${ns}:terminal`),
        this.k(`ns:${ns}:wv_queued:${map['worker']}@${map['version']}`),
      ],
      arguments: [
        String(this.clock()),
        id,
        String(this.capabilities.maxPendingJobs),
        String(this.capabilities.maxOutstandingBytes),
      ],
    })) as string[];
    if (res[0] === 'NOT_FOUND') return { cancelled: false, status: 'FAILED', reason: 'not_found' };
    if (res[0] === 'ALREADY_TERMINAL') {
      return { cancelled: false, status: res[1] as JobStatus, reason: 'already_terminal' };
    }
    if (res[0] === 'CANCELLED') return { cancelled: true, status: 'CANCELLED' };
    return {
      cancelled: false,
      status: res[1] as JobStatus,
      reason: 'cancellation_requested_but_outcome_uncertain',
    };
  }

  async getJob(id: string): Promise<JobRecord | null> {
    const c = this.ensure();
    const map = await c.hGetAll(this.k(`job:${id}`));
    if (!map || !map['id']) return null;
    return this.toJob(map);
  }

  async listEligible(limit = 50, namespace?: string): Promise<readonly JobRecord[]> {
    const c = this.ensure();
    const now = this.clock();
    const namespaces = namespace !== undefined ? [namespace] : await c.sMembers(this.k('ns_set'));
    const out: JobRecord[] = [];
    for (const ns of namespaces) {
      if (out.length >= limit) break;
      const readyIds = await c.zRange(this.k(`ns:${ns}:ready`), 0, limit - 1);
      const dueDelayedIds = await c.zRangeByScore(this.k(`ns:${ns}:delayed`), '-inf', now, {
        LIMIT: { offset: 0, count: limit },
      });
      const seen = new Set<string>();
      for (const id of [...readyIds, ...dueDelayedIds]) {
        if (seen.has(id) || out.length >= limit) continue;
        seen.add(id);
        const rec = await this.getJob(id);
        if (!rec || (rec.status !== 'PENDING' && rec.status !== 'RETRY_WAIT')) continue;
        if (rec.availableAt > now) continue;
        const def = await this.getVersion(rec.worker, rec.version);
        if (!def || def.state === 'QUARANTINED' || def.state === 'REJECTED' || def.state === 'RETIRED') {
          continue;
        }
        out.push(rec);
      }
    }
    return out
      .sort((a, b) => (b.priority !== a.priority ? b.priority - a.priority : a.createdAt - b.createdAt))
      .slice(0, limit);
  }

  async purgeTerminal(retain: number): Promise<number> {
    const c = this.ensure();
    const namespaces = await c.sMembers(this.k('ns_set'));
    let deleted = 0;
    for (const ns of namespaces) {
      const tKey = this.k(`ns:${ns}:terminal`);
      const total = await c.zCard(tKey);
      const excess = total - Math.max(0, retain);
      if (excess <= 0) continue;
      const oldest = await c.zRange(tKey, 0, excess - 1);
      for (const id of oldest) {
        const map = await c.hGetAll(this.k(`job:${id}`));
        await c.del(this.k(`job:${id}`));
        await c.zRem(tKey, id);
        if (map['idempotencyKey']) {
          const dk = this.k(`dedup:${ns}:${map['worker']}:${map['idempotencyKey']}`);
          const cur = await c.get(dk);
          if (cur === id) await c.del(dk);
        }
        deleted += 1;
      }
    }
    return deleted;
  }

  async counts(namespace?: string): Promise<QueueCounts> {
    const c = this.ensure();
    if (namespace !== undefined) {
      const st = await c.hGetAll(this.k(`ns:${namespace}:state`));
      return {
        pending: Number(st['pending_count'] ?? 0),
        running: Number(st['running_count'] ?? 0),
        queueBytes: Number(st['queue_bytes'] ?? 0),
        admissionMode: (st['admission_mode'] as AdmissionMode) ?? 'OPEN',
      };
    }
    const namespaces = await c.sMembers(this.k('ns_set'));
    let pending = 0;
    let running = 0;
    let queueBytes = 0;
    for (const ns of namespaces) {
      const st = await c.hGetAll(this.k(`ns:${ns}:state`));
      pending += Number(st['pending_count'] ?? 0);
      running += Number(st['running_count'] ?? 0);
      queueBytes += Number(st['queue_bytes'] ?? 0);
    }
    return { pending, running, queueBytes };
  }

  async getAdmissionState(namespace: string): Promise<AdmissionMode> {
    const c = this.ensure();
    const mode = await c.hGet(this.k(`ns:${namespace}:state`), 'admission_mode');
    return (mode as AdmissionMode) ?? 'OPEN';
  }

  async setWatermarkPolicy(namespace: string, policy: WatermarkPolicy): Promise<void> {
    const c = this.ensure();
    await c.hSet(this.k(`ns:${namespace}:state`), {
      high_watermark: String(policy.highWatermark),
      low_watermark: String(policy.lowWatermark),
      enforce_watermark: policy.enforce ? '1' : '0',
    });
  }

  async getRestartState(namespace: string): Promise<RestartBudgetState | null> {
    const c = this.ensure();
    const raw = await c.get(this.k(`restart:${namespace}`));
    if (!raw) return null;
    try {
      return JSON.parse(raw) as RestartBudgetState;
    } catch {
      return null;
    }
  }

  async saveRestartState(namespace: string, state: RestartBudgetState): Promise<void> {
    const c = this.ensure();
    await c.set(this.k(`restart:${namespace}`), JSON.stringify(state));
  }

  async heartbeatNode(session: NodeSession): Promise<void> {
    const c = this.ensure();
    await c.hSet(this.k(`nodes:${session.namespace}`), session.nodeId, JSON.stringify(session));
  }

  async listActiveNodes(namespace: string): Promise<readonly NodeSession[]> {
    const c = this.ensure();
    const now = this.clock();
    const all = await c.hGetAll(this.k(`nodes:${namespace}`));
    const out: NodeSession[] = [];
    for (const [nodeId, raw] of Object.entries(all)) {
      try {
        const s = JSON.parse(raw) as NodeSession;
        if (s.expiresAt <= now) {
          await c.hDel(this.k(`nodes:${namespace}`), nodeId);
        } else {
          out.push(s);
        }
      } catch {
        await c.hDel(this.k(`nodes:${namespace}`), nodeId);
      }
    }
    return out;
  }

  async removeNode(namespace: string, nodeId: string): Promise<void> {
    const c = this.ensure();
    await c.hDel(this.k(`nodes:${namespace}`), nodeId);
  }

  async close(): Promise<void> {
    this.closed = true;
    this.connected = false;
    if (this.ownsClient && this.client?.isOpen) {
      await this.client.quit().catch(() => this.client?.disconnect?.().catch(() => undefined));
    }
    this.client = null;
  }

  private toJob(map: Record<string, string>): JobRecord {
    return {
      id: map['id']!,
      namespace: map['namespace']!,
      worker: map['worker']!,
      version: map['version']!,
      digest: map['digest']!,
      payload: JSON.parse(map['payload'] ?? 'null') as JsonValue,
      payloadDigest: map['payloadDigest']!,
      priority: Number(map['priority'] ?? 0),
      status: map['status'] as JobStatus,
      attempts: Number(map['attempts'] ?? 0),
      maxAttempts: Number(map['maxAttempts'] ?? 1),
      availableAt: Number(map['availableAt'] ?? 0),
      createdAt: Number(map['createdAt'] ?? 0),
      updatedAt: Number(map['updatedAt'] ?? 0),
      generation: Number(map['generation'] ?? 0),
      ...(map['leaseOwner'] ? { leaseOwner: map['leaseOwner'] } : {}),
      ...(map['leaseToken'] ? { leaseToken: map['leaseToken'] } : {}),
      ...(map['leaseUntil'] ? { leaseUntil: Number(map['leaseUntil']) } : {}),
      ...(map['idempotencyKey'] ? { idempotencyKey: map['idempotencyKey'] } : {}),
      ...(map['result'] !== undefined ? { result: JSON.parse(map['result']) as JsonValue } : {}),
      ...(map['error'] !== undefined ? { error: JSON.parse(map['error']) as JobFailure } : {}),
    };
  }
}
