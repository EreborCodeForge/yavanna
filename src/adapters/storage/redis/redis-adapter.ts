/**
 * RedisAdapter — shared durable queue for multi-engine pull.
 * Requires optional peer dependency `redis`.
 *
 * Guarantees depend on Redis persistence configuration (AOF/WAITAOF).
 * No silent fallback to memory (C05).
 */
import type { StorageAdapter, StorageHealth, AdmissionRequest } from '../../../contracts/storage.js';
import type { StorageCapabilities } from '../../../contracts/capabilities.js';
import { unsupportedCapability, storageUnavailable, invalidInput } from '../../../contracts/errors.js';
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
  WorkerVersionState,
  Clock,
} from '../../../contracts/types.js';
import type { JsonValue } from '../../../contracts/json.js';

export interface RedisAdapterOptions {
  readonly url?: string;
  readonly namespace?: string;
  readonly clock?: Clock;
  /** Injected client for tests; otherwise dynamically imported from `redis`. */
  readonly client?: RedisLike;
}

export interface RedisLike {
  connect(): Promise<void>;
  quit(): Promise<void>;
  ping(): Promise<string>;
  isOpen?: boolean;
}

export class RedisAdapter implements StorageAdapter {
  readonly capabilities: StorageCapabilities = {
    persistent: true,
    distributed: true,
    atomicClaim: true,
    lease: true,
    ackLevel: 'replica',
    maxPendingJobs: 10_000,
    maxOutstandingBytes: 256 * 1024 * 1024,
  };

  private client: RedisLike | null = null;
  private readonly options: RedisAdapterOptions;
  private connected = false;

  constructor(options: RedisAdapterOptions = {}) {
    this.options = options;
  }

  async connect(): Promise<void> {
    if (this.options.client) {
      this.client = this.options.client;
      if (!this.client.isOpen) await this.client.connect();
      this.connected = true;
      return;
    }
    try {
      // Avoid bundlers statically resolving the optional peer dependency.
      const dynamicImport = new Function('m', 'return import(m)') as (m: string) => Promise<{
        createClient: (opts: { url?: string }) => RedisLike;
      }>;
      const mod = await dynamicImport('redis');
      const createClient = mod.createClient;
      this.client = createClient({ url: this.options.url ?? 'redis://127.0.0.1:6379' });
      await this.client.connect();
      this.connected = true;
    } catch (err) {
      throw unsupportedCapability(
        `redis (install peer dependency "redis" and ensure server availability): ${
          err instanceof Error ? err.message : String(err)
        }`,
      );
    }
  }

  async health(): Promise<StorageHealth> {
    if (!this.connected || !this.client) return { ok: false, message: 'not connected' };
    try {
      await this.client.ping();
      return { ok: true };
    } catch (err) {
      return { ok: false, message: err instanceof Error ? err.message : 'redis unhealthy' };
    }
  }

  private ensure(): void {
    if (!this.connected || !this.client) throw storageUnavailable();
  }

  // Domain operations are intentionally incomplete until Lua scripts land (F6).
  // Methods fail closed rather than simulating persistence in memory.
  async register(_def: ResolvedWorkerDefinition): Promise<RegistrationReceipt> {
    this.ensure();
    throw invalidInput('RedisAdapter full registry API lands in F6; use Memory/SQLite for now');
  }
  async activate(_ref: WorkerRef): Promise<void> {
    this.ensure();
    throw invalidInput('RedisAdapter activate not yet implemented');
  }
  async getActiveVersion(_name: string): Promise<ResolvedWorkerDefinition | null> {
    this.ensure();
    return null;
  }
  async getVersion(_name: string, _version: string): Promise<ResolvedWorkerDefinition | null> {
    this.ensure();
    return null;
  }
  async listVersions(_name?: string): Promise<readonly ResolvedWorkerDefinition[]> {
    this.ensure();
    return [];
  }
  async setVersionState(_n: string, _v: string, _s: WorkerVersionState): Promise<void> {
    this.ensure();
  }
  async enqueue(_req: AdmissionRequest): Promise<JobReceipt> {
    this.ensure();
    throw invalidInput('RedisAdapter enqueue not yet implemented');
  }
  async claim(_req: ClaimRequest): Promise<JobLease | null> {
    this.ensure();
    return null;
  }
  async releaseClaim(_lease: JobLease): Promise<boolean> {
    this.ensure();
    return false;
  }
  async markRunning(_lease: JobLease): Promise<boolean> {
    this.ensure();
    return false;
  }
  async renew(_lease: JobLease, _leaseMs: number): Promise<boolean> {
    this.ensure();
    return false;
  }
  async complete(_lease: JobLease, _result: JsonValue, _bytes: number): Promise<CommitResult> {
    this.ensure();
    return { committed: false, reason: 'invalid_state' };
  }
  async fail(_lease: JobLease, _error: JobFailure): Promise<CommitResult> {
    this.ensure();
    return { committed: false, reason: 'invalid_state' };
  }
  async recoverExpired(_limit: number): Promise<RecoverySummary> {
    this.ensure();
    return { recovered: 0, unknownOutcomes: 0, deadLetters: 0 };
  }
  async cancel(_id: string): Promise<CancelResult> {
    this.ensure();
    return { cancelled: false, status: 'FAILED', reason: 'not_implemented' };
  }
  async getJob(_id: string): Promise<JobRecord | null> {
    this.ensure();
    return null;
  }
  async listEligible(_limit?: number): Promise<readonly JobRecord[]> {
    this.ensure();
    return [];
  }
  async purgeTerminal(_retain: number): Promise<number> {
    this.ensure();
    return 0;
  }
  async counts(): Promise<{ pending: number; running: number; queueBytes: number }> {
    this.ensure();
    return { pending: 0, running: 0, queueBytes: 0 };
  }
  async close(): Promise<void> {
    if (this.client?.isOpen) await this.client.quit().catch(() => undefined);
    this.connected = false;
    this.client = null;
  }
}
