import { createHash } from 'node:crypto';
import fs from 'node:fs';
import path from 'node:path';
import type { StorageCapabilities } from '../../../contracts/capabilities.js';
import {
  idempotencyConflict,
  invalidInput,
  queueFull,
  storageUnavailable,
  versionConflict,
} from '../../../contracts/errors.js';
import type { JsonValue } from '../../../contracts/json.js';
import type { AdmissionRequest, StorageAdapter, StorageHealth } from '../../../contracts/storage.js';
import type {
  CancelResult,
  ClaimRequest,
  Clock,
  CommitResult,
  JobFailure,
  JobLease,
  JobReceipt,
  JobRecord,
  JobStatus,
  RecoverySummary,
  RegistrationReceipt,
  ResolvedWorkerDefinition,
  WorkerRef,
  WorkerVersionState,
} from '../../../contracts/types.js';
import { createId } from '../../../contracts/types.js';
import { isTerminalJob } from '../../../state/transitions.js';

type DatabaseSync = {
  exec(sql: string): void;
  prepare(sql: string): {
    get(...params: unknown[]): unknown;
    all(...params: unknown[]): unknown[];
    run(...params: unknown[]): { changes: number | bigint };
  };
  close(): void;
};

type DatabaseSyncCtor = new (path: string) => DatabaseSync;

export interface SQLiteAdapterOptions {
  readonly path: string;
  readonly maxPending?: number;
  readonly maxOutstandingBytes?: number;
  readonly maxResultBytes?: number;
  readonly clock?: Clock;
}

function digestOf(value: string): string {
  return createHash('sha256').update(value).digest('hex');
}

async function loadDatabaseSync(): Promise<DatabaseSyncCtor> {
  // Build specifier at runtime so Vite/Vitest cannot rewrite `node:sqlite` → `sqlite`.
  const specifier = `${'node'}:${'sqlite'}`;
  const mod = (await import(specifier)) as { DatabaseSync: DatabaseSyncCtor };
  return mod.DatabaseSync;
}

export class SQLiteAdapter implements StorageAdapter {
  readonly capabilities: StorageCapabilities;
  private db: DatabaseSync | null = null;
  private readonly filePath: string;
  private readonly clock: Clock;
  private readonly maxResultBytes: number;
  private closed = false;

  constructor(options: SQLiteAdapterOptions) {
    this.filePath = path.resolve(options.path);
    this.clock = options.clock ?? (() => Date.now());
    this.maxResultBytes = options.maxResultBytes ?? 1024 * 1024;
    this.capabilities = {
      persistent: true,
      distributed: false,
      atomicClaim: true,
      lease: true,
      ackLevel: 'disk',
      maxPendingJobs: options.maxPending ?? 1000,
      maxOutstandingBytes: options.maxOutstandingBytes ?? 64 * 1024 * 1024,
    };
  }

  private ensure(): DatabaseSync {
    if (!this.db || this.closed) throw storageUnavailable();
    return this.db;
  }

  async connect(): Promise<void> {
    if (this.closed) throw storageUnavailable(new Error('adapter closed'));
    fs.mkdirSync(path.dirname(this.filePath), { recursive: true });
    const DatabaseSync = await loadDatabaseSync();
    this.db = new DatabaseSync(this.filePath);
    this.db.exec('PRAGMA journal_mode = WAL;');
    this.db.exec('PRAGMA synchronous = FULL;');
    this.db.exec('PRAGMA busy_timeout = 5000;');
    this.db.exec('PRAGMA foreign_keys = ON;');
    this.db.exec(`
      CREATE TABLE IF NOT EXISTS schema_version (version INTEGER NOT NULL);
      CREATE TABLE IF NOT EXISTS worker_versions (
        name TEXT NOT NULL,
        version TEXT NOT NULL,
        mode TEXT NOT NULL,
        handler_path TEXT NOT NULL,
        artifact_digest TEXT NOT NULL,
        retry_safety TEXT NOT NULL,
        timeout_ms INTEGER NOT NULL,
        state TEXT NOT NULL,
        registered_at INTEGER NOT NULL,
        PRIMARY KEY (name, version)
      );
      CREATE TABLE IF NOT EXISTS worker_active (
        name TEXT PRIMARY KEY,
        version TEXT NOT NULL
      );
      CREATE TABLE IF NOT EXISTS jobs (
        id TEXT PRIMARY KEY,
        namespace TEXT NOT NULL,
        worker TEXT NOT NULL,
        version TEXT NOT NULL,
        digest TEXT NOT NULL,
        payload TEXT NOT NULL,
        payload_digest TEXT NOT NULL,
        payload_bytes INTEGER NOT NULL,
        priority INTEGER NOT NULL,
        status TEXT NOT NULL,
        attempts INTEGER NOT NULL,
        max_attempts INTEGER NOT NULL,
        available_at INTEGER NOT NULL,
        created_at INTEGER NOT NULL,
        updated_at INTEGER NOT NULL,
        generation INTEGER NOT NULL,
        lease_owner TEXT,
        lease_token TEXT,
        lease_until INTEGER,
        idempotency_key TEXT,
        result TEXT,
        error TEXT,
        retry_safety TEXT NOT NULL,
        timeout_ms INTEGER NOT NULL
      );
      CREATE UNIQUE INDEX IF NOT EXISTS jobs_dedup
        ON jobs(namespace, worker, idempotency_key)
        WHERE idempotency_key IS NOT NULL;
      CREATE INDEX IF NOT EXISTS jobs_ready
        ON jobs(status, available_at, priority DESC, created_at);
    `);
    const row = this.db.prepare('SELECT version FROM schema_version LIMIT 1').get() as
      | { version: number }
      | undefined;
    if (!row) {
      this.db.prepare('INSERT INTO schema_version(version) VALUES (1)').run();
    }
  }

  async health(): Promise<StorageHealth> {
    try {
      this.ensure().prepare('SELECT 1').get();
      return { ok: true };
    } catch (err) {
      return { ok: false, message: err instanceof Error ? err.message : 'sqlite unhealthy' };
    }
  }

  async register(def: ResolvedWorkerDefinition): Promise<RegistrationReceipt> {
    const db = this.ensure();
    const existing = db
      .prepare('SELECT artifact_digest, state FROM worker_versions WHERE name = ? AND version = ?')
      .get(def.name, def.version) as { artifact_digest: string; state: WorkerVersionState } | undefined;
    if (existing) {
      if (existing.artifact_digest !== def.artifactDigest) {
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
    db.prepare(
      `INSERT INTO worker_versions
      (name, version, mode, handler_path, artifact_digest, retry_safety, timeout_ms, state, registered_at)
      VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)`,
    ).run(
      def.name,
      def.version,
      def.mode,
      def.handlerPath,
      def.artifactDigest,
      def.retrySafety,
      def.timeoutMs,
      def.state,
      def.registeredAt,
    );
    return {
      name: def.name,
      version: def.version,
      digest: def.artifactDigest,
      state: def.state,
      created: true,
    };
  }

  async activate(ref: WorkerRef): Promise<void> {
    const db = this.ensure();
    const row = db
      .prepare('SELECT artifact_digest, state FROM worker_versions WHERE name = ? AND version = ?')
      .get(ref.name, ref.version) as { artifact_digest: string; state: string } | undefined;
    if (!row || row.artifact_digest !== ref.digest) {
      throw invalidInput(`Cannot activate unknown version ${ref.name}@${ref.version}`);
    }
    if (row.state === 'QUARANTINED' || row.state === 'REJECTED' || row.state === 'RETIRED') {
      throw invalidInput(`Cannot activate worker in state ${row.state}`);
    }
    db.exec('BEGIN IMMEDIATE');
    try {
      const prev = db.prepare('SELECT version FROM worker_active WHERE name = ?').get(ref.name) as
        | { version: string }
        | undefined;
      if (prev && prev.version !== ref.version) {
        db.prepare(
          `UPDATE worker_versions SET state = 'DRAINING' WHERE name = ? AND version = ? AND state = 'ACTIVE'`,
        ).run(ref.name, prev.version);
      }
      db.prepare(
        `INSERT INTO worker_active(name, version) VALUES (?, ?)
         ON CONFLICT(name) DO UPDATE SET version = excluded.version`,
      ).run(ref.name, ref.version);
      db.prepare(`UPDATE worker_versions SET state = 'ACTIVE' WHERE name = ? AND version = ?`).run(
        ref.name,
        ref.version,
      );
      db.exec('COMMIT');
    } catch (err) {
      db.exec('ROLLBACK');
      throw err;
    }
  }

  async getActiveVersion(name: string): Promise<ResolvedWorkerDefinition | null> {
    const db = this.ensure();
    const active = db.prepare('SELECT version FROM worker_active WHERE name = ?').get(name) as
      | { version: string }
      | undefined;
    if (!active) return null;
    return this.getVersion(name, active.version);
  }

  async getVersion(name: string, version: string): Promise<ResolvedWorkerDefinition | null> {
    const db = this.ensure();
    const row = db
      .prepare('SELECT * FROM worker_versions WHERE name = ? AND version = ?')
      .get(name, version) as Record<string, unknown> | undefined;
    if (!row) return null;
    return this.toDef(row);
  }

  async listVersions(name?: string): Promise<readonly ResolvedWorkerDefinition[]> {
    const db = this.ensure();
    const rows = name
      ? (db.prepare('SELECT * FROM worker_versions WHERE name = ?').all(name) as Record<string, unknown>[])
      : (db.prepare('SELECT * FROM worker_versions').all() as Record<string, unknown>[]);
    return rows.map((r) => this.toDef(r));
  }

  async setVersionState(name: string, version: string, state: WorkerVersionState): Promise<void> {
    const db = this.ensure();
    db.prepare('UPDATE worker_versions SET state = ? WHERE name = ? AND version = ?').run(
      state,
      name,
      version,
    );
    if (state !== 'ACTIVE') {
      db.prepare('DELETE FROM worker_active WHERE name = ? AND version = ?').run(name, version);
    }
  }

  async enqueue(req: AdmissionRequest): Promise<JobReceipt> {
    const db = this.ensure();
    if (req.idempotencyKey) {
      const existing = db
        .prepare(
          `SELECT id, payload_digest, version, digest, status, created_at
           FROM jobs WHERE namespace = ? AND worker = ? AND idempotency_key = ?`,
        )
        .get(req.namespace, req.worker, req.idempotencyKey) as
        | {
            id: string;
            payload_digest: string;
            version: string;
            digest: string;
            status: JobStatus;
            created_at: number;
          }
        | undefined;
      if (existing) {
        if (existing.payload_digest !== req.payloadDigest) throw idempotencyConflict(req.idempotencyKey);
        return {
          id: existing.id,
          worker: req.worker,
          version: existing.version,
          digest: existing.digest,
          status: existing.status,
          acceptedAt: existing.created_at,
          idempotencyKey: req.idempotencyKey,
          duplicate: true,
        };
      }
    }

    const pending = (
      db
        .prepare(
          `SELECT COUNT(*) AS c FROM jobs WHERE status IN ('PENDING','LEASED','RUNNING','RETRY_WAIT')`,
        )
        .get() as { c: number }
    ).c;
    if (pending >= this.capabilities.maxPendingJobs) throw queueFull();
    const bytes = (
      db
        .prepare(
          `SELECT COALESCE(SUM(payload_bytes),0) AS b FROM jobs WHERE status IN ('PENDING','LEASED','RUNNING','RETRY_WAIT')`,
        )
        .get() as { b: number }
    ).b;
    if (bytes + req.payloadBytes > this.capabilities.maxOutstandingBytes) throw queueFull();

    const now = this.clock();
    const id = createId('job');
    db.prepare(
      `INSERT INTO jobs (
        id, namespace, worker, version, digest, payload, payload_digest, payload_bytes,
        priority, status, attempts, max_attempts, available_at, created_at, updated_at,
        generation, idempotency_key, retry_safety, timeout_ms
      ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, 'PENDING', 0, ?, ?, ?, ?, 0, ?, ?, ?)`,
    ).run(
      id,
      req.namespace,
      req.worker,
      req.version,
      req.digest,
      JSON.stringify(req.payload),
      req.payloadDigest,
      req.payloadBytes,
      req.priority,
      req.maxAttempts,
      req.availableAt,
      now,
      now,
      req.idempotencyKey ?? null,
      req.retrySafety,
      req.timeoutMs,
    );
    return {
      id,
      worker: req.worker,
      version: req.version,
      digest: req.digest,
      status: 'PENDING',
      acceptedAt: now,
      ...(req.idempotencyKey !== undefined ? { idempotencyKey: req.idempotencyKey } : {}),
      duplicate: false,
    };
  }

  async claim(req: ClaimRequest): Promise<JobLease | null> {
    const db = this.ensure();
    const now = this.clock();
    db.exec('BEGIN IMMEDIATE');
    try {
      const rows = db
        .prepare(
          `SELECT * FROM jobs
           WHERE status IN ('PENDING','RETRY_WAIT') AND available_at <= ?
           ORDER BY priority DESC, created_at ASC LIMIT 50`,
        )
        .all(now) as Record<string, unknown>[];

      const job = rows.find((r) => {
        const worker = String(r.worker);
        const version = String(r.version);
        const digest = String(r.digest);
        if (req.workers && !req.workers.includes(worker)) return false;
        if (req.workerMatches && req.workerMatches.length > 0) {
          const ok = req.workerMatches.some(
            (m) =>
              m.name === worker &&
              (m.version === undefined || m.version === version) &&
              (m.digest === undefined || m.digest === digest),
          );
          if (!ok) return false;
        }
        const def = db
          .prepare('SELECT state FROM worker_versions WHERE name = ? AND version = ?')
          .get(worker, version) as { state: string } | undefined;
        if (!def) return false;
        if (def.state === 'QUARANTINED' || def.state === 'REJECTED' || def.state === 'RETIRED') return false;
        return true;
      });
      if (!job) {
        db.exec('COMMIT');
        return null;
      }

      const id = String(job.id);
      const generation = Number(job.generation) + 1;
      const token = createId('lease');
      db.prepare(
        `UPDATE jobs SET status = 'LEASED', generation = ?, lease_owner = ?, lease_token = ?,
         lease_until = ?, updated_at = ? WHERE id = ?`,
      ).run(generation, req.owner, token, now + req.leaseMs, now, id);
      db.exec('COMMIT');
      return {
        jobId: id,
        worker: String(job.worker),
        version: String(job.version),
        digest: String(job.digest),
        payload: JSON.parse(String(job.payload)) as JsonValue,
        attempt: Number(job.attempts) + 1,
        leaseOwner: req.owner,
        leaseToken: token,
        generation,
        leaseUntil: now + req.leaseMs,
        timeoutMs: Number(job.timeout_ms),
        ...(job.idempotency_key ? { idempotencyKey: String(job.idempotency_key) } : {}),
      };
    } catch (err) {
      db.exec('ROLLBACK');
      throw err;
    }
  }

  async releaseClaim(lease: JobLease): Promise<boolean> {
    const db = this.ensure();
    const result = db
      .prepare(
        `UPDATE jobs SET status = 'PENDING', lease_owner = NULL, lease_token = NULL, lease_until = NULL,
         available_at = ?, updated_at = ?
         WHERE id = ? AND lease_owner = ? AND lease_token = ? AND generation = ? AND status = 'LEASED'`,
      )
      .run(this.clock(), this.clock(), lease.jobId, lease.leaseOwner, lease.leaseToken, lease.generation);
    return Number(result.changes) > 0;
  }

  async markRunning(lease: JobLease): Promise<boolean> {
    const db = this.ensure();
    const result = db
      .prepare(
        `UPDATE jobs SET status = 'RUNNING', attempts = attempts + 1, updated_at = ?
         WHERE id = ? AND lease_owner = ? AND lease_token = ? AND generation = ? AND status = 'LEASED'`,
      )
      .run(this.clock(), lease.jobId, lease.leaseOwner, lease.leaseToken, lease.generation);
    return Number(result.changes) > 0;
  }

  async renew(lease: JobLease, leaseMs: number): Promise<boolean> {
    const db = this.ensure();
    const result = db
      .prepare(
        `UPDATE jobs SET lease_until = ?, updated_at = ?
         WHERE id = ? AND lease_owner = ? AND lease_token = ? AND generation = ?
           AND status IN ('LEASED','RUNNING')`,
      )
      .run(
        this.clock() + leaseMs,
        this.clock(),
        lease.jobId,
        lease.leaseOwner,
        lease.leaseToken,
        lease.generation,
      );
    return Number(result.changes) > 0;
  }

  async complete(lease: JobLease, result: JsonValue, resultBytes: number): Promise<CommitResult> {
    if (resultBytes > this.maxResultBytes) return { committed: false, reason: 'result_too_large' };
    const db = this.ensure();
    const res = db
      .prepare(
        `UPDATE jobs SET status = 'COMPLETED', result = ?, error = NULL,
         lease_owner = NULL, lease_token = NULL, lease_until = NULL, payload_bytes = 0, updated_at = ?
         WHERE id = ? AND lease_owner = ? AND lease_token = ? AND generation = ?
           AND status IN ('LEASED','RUNNING')`,
      )
      .run(
        JSON.stringify(result),
        this.clock(),
        lease.jobId,
        lease.leaseOwner,
        lease.leaseToken,
        lease.generation,
      );
    if (Number(res.changes) === 0) {
      const current = await this.getJob(lease.jobId);
      if (!current) return { committed: false, reason: 'invalid_state' };
      if (current.leaseToken !== lease.leaseToken) return { committed: false, reason: 'lease_lost' };
      return { committed: false, reason: 'invalid_state' };
    }
    const job = await this.getJob(lease.jobId);
    return { committed: true, reason: 'ok', ...(job ? { job } : {}) };
  }

  async fail(lease: JobLease, error: JobFailure): Promise<CommitResult> {
    const db = this.ensure();
    const row = db
      .prepare(
        `SELECT * FROM jobs WHERE id = ? AND lease_owner = ? AND lease_token = ? AND generation = ?`,
      )
      .get(lease.jobId, lease.leaseOwner, lease.leaseToken, lease.generation) as
      | Record<string, unknown>
      | undefined;
    if (!row) return { committed: false, reason: 'lease_lost' };
    const now = this.clock();
    let status: JobStatus = 'FAILED';
    let availableAt = now;
    if (error.unknownOutcome) {
      status = 'UNKNOWN_OUTCOME';
    } else {
      const canRetry =
        error.retryable &&
        Number(row.attempts) < Number(row.max_attempts) &&
        (row.retry_safety === 'idempotent' || row.retry_safety === 'checkpointed');
      if (canRetry) {
        status = 'RETRY_WAIT';
        availableAt = now + Math.min(30_000, 250 * 2 ** Math.max(0, Number(row.attempts) - 1));
      }
    }
    db.prepare(
      `UPDATE jobs SET status = ?, error = ?, available_at = ?,
       lease_owner = NULL, lease_token = NULL, lease_until = NULL,
       payload_bytes = CASE WHEN ? IN ('FAILED','UNKNOWN_OUTCOME','DEAD_LETTER') THEN 0 ELSE payload_bytes END,
       updated_at = ?
       WHERE id = ?`,
    ).run(status, JSON.stringify(error), availableAt, status, now, lease.jobId);
    const job = await this.getJob(lease.jobId);
    return { committed: true, reason: 'ok', ...(job ? { job } : {}) };
  }

  async recoverExpired(limit: number): Promise<RecoverySummary> {
    const db = this.ensure();
    const now = this.clock();
    const rows = db
      .prepare(
        `SELECT * FROM jobs WHERE status IN ('LEASED','RUNNING') AND lease_until IS NOT NULL AND lease_until < ?
         LIMIT ?`,
      )
      .all(now, limit) as Record<string, unknown>[];
    let recovered = 0;
    let unknownOutcomes = 0;
    let deadLetters = 0;
    for (const row of rows) {
      const wasRunning = row.status === 'RUNNING';
      if (wasRunning && row.retry_safety === 'unknown') {
        db.prepare(
          `UPDATE jobs SET status = 'UNKNOWN_OUTCOME', lease_owner = NULL, lease_token = NULL, lease_until = NULL,
           payload_bytes = 0, error = ?, updated_at = ? WHERE id = ?`,
        ).run(
          JSON.stringify({
            code: 'LEASE_EXPIRED',
            message: 'Lease expired while running with unknown retry safety',
            retryable: false,
            unknownOutcome: true,
          }),
          now,
          String(row.id),
        );
        unknownOutcomes += 1;
      } else {
        db.prepare(
          `UPDATE jobs SET status = 'PENDING', available_at = ?, lease_owner = NULL, lease_token = NULL,
           lease_until = NULL, updated_at = ? WHERE id = ?`,
        ).run(now, now, String(row.id));
        recovered += 1;
      }
    }
    return { recovered, unknownOutcomes, deadLetters };
  }

  async cancel(id: string): Promise<CancelResult> {
    const job = await this.getJob(id);
    if (!job) return { cancelled: false, status: 'FAILED', reason: 'not_found' };
    if (isTerminalJob(job.status)) {
      return { cancelled: false, status: job.status, reason: 'already_terminal' };
    }
    if (job.status === 'PENDING' || job.status === 'RETRY_WAIT' || job.status === 'LEASED') {
      this.ensure()
        .prepare(
          `UPDATE jobs SET status = 'CANCELLED', lease_owner = NULL, lease_token = NULL, lease_until = NULL,
           payload_bytes = 0, updated_at = ? WHERE id = ?`,
        )
        .run(this.clock(), id);
      return { cancelled: true, status: 'CANCELLED' };
    }
    return {
      cancelled: false,
      status: job.status,
      reason: 'cancellation_requested_but_outcome_uncertain',
    };
  }

  async getJob(id: string): Promise<JobRecord | null> {
    const row = this.ensure().prepare('SELECT * FROM jobs WHERE id = ?').get(id) as
      | Record<string, unknown>
      | undefined;
    return row ? this.toJob(row) : null;
  }

  async listEligible(limit = 50): Promise<readonly JobRecord[]> {
    const now = this.clock();
    const rows = this.ensure()
      .prepare(
        `SELECT * FROM jobs WHERE status IN ('PENDING','RETRY_WAIT') AND available_at <= ?
         ORDER BY priority DESC, created_at ASC LIMIT ?`,
      )
      .all(now, limit) as Record<string, unknown>[];
    return rows.map((r) => this.toJob(r));
  }

  async purgeTerminal(retain: number): Promise<number> {
    const db = this.ensure();
    const rows = db
      .prepare(
        `SELECT id FROM jobs WHERE status IN ('COMPLETED','FAILED','DEAD_LETTER','CANCELLED','UNKNOWN_OUTCOME')
         ORDER BY updated_at DESC`,
      )
      .all() as { id: string }[];
    const toDelete = rows.slice(Math.max(0, retain));
    for (const row of toDelete) {
      db.prepare('DELETE FROM jobs WHERE id = ?').run(row.id);
    }
    return toDelete.length;
  }

  async counts(): Promise<{ pending: number; running: number; queueBytes: number }> {
    const db = this.ensure();
    const pending = (
      db
        .prepare(
          `SELECT COUNT(*) AS c FROM jobs WHERE status IN ('PENDING','RETRY_WAIT','LEASED')`,
        )
        .get() as { c: number }
    ).c;
    const running = (
      db.prepare(`SELECT COUNT(*) AS c FROM jobs WHERE status = 'RUNNING'`).get() as { c: number }
    ).c;
    const queueBytes = (
      db
        .prepare(
          `SELECT COALESCE(SUM(payload_bytes),0) AS b FROM jobs WHERE status IN ('PENDING','LEASED','RUNNING','RETRY_WAIT')`,
        )
        .get() as { b: number }
    ).b;
    return { pending, running, queueBytes };
  }

  async close(): Promise<void> {
    this.closed = true;
    this.db?.close();
    this.db = null;
  }

  private toDef(row: Record<string, unknown>): ResolvedWorkerDefinition {
    return {
      name: String(row.name),
      version: String(row.version),
      mode: row.mode as 'managed' | 'external',
      handlerPath: String(row.handler_path),
      artifactDigest: String(row.artifact_digest),
      retrySafety: row.retry_safety as ResolvedWorkerDefinition['retrySafety'],
      timeoutMs: Number(row.timeout_ms),
      state: row.state as WorkerVersionState,
      registeredAt: Number(row.registered_at),
    };
  }

  private toJob(row: Record<string, unknown>): JobRecord {
    return {
      id: String(row.id),
      namespace: String(row.namespace),
      worker: String(row.worker),
      version: String(row.version),
      digest: String(row.digest),
      payload: JSON.parse(String(row.payload)) as JsonValue,
      payloadDigest: String(row.payload_digest),
      priority: Number(row.priority),
      status: row.status as JobStatus,
      attempts: Number(row.attempts),
      maxAttempts: Number(row.max_attempts),
      availableAt: Number(row.available_at),
      createdAt: Number(row.created_at),
      updatedAt: Number(row.updated_at),
      generation: Number(row.generation),
      ...(row.lease_owner ? { leaseOwner: String(row.lease_owner) } : {}),
      ...(row.lease_token ? { leaseToken: String(row.lease_token) } : {}),
      ...(row.lease_until != null ? { leaseUntil: Number(row.lease_until) } : {}),
      ...(row.idempotency_key ? { idempotencyKey: String(row.idempotency_key) } : {}),
      ...(row.result ? { result: JSON.parse(String(row.result)) as JsonValue } : {}),
      ...(row.error ? { error: JSON.parse(String(row.error)) as JobFailure } : {}),
    };
  }
}

export function payloadDigest(payload: JsonValue): string {
  return digestOf(JSON.stringify(payload));
}
