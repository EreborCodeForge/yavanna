import { createHash } from 'node:crypto';
import fs from 'node:fs';
import path from 'node:path';
import type { StorageCapabilities } from '../../../contracts/capabilities.js';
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
  readonly busyTimeoutMs?: number;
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
  private readonly busyTimeoutMs: number;
  private closed = false;

  constructor(options: SQLiteAdapterOptions) {
    this.filePath = path.resolve(options.path);
    this.clock = options.clock ?? (() => Date.now());
    this.maxResultBytes = options.maxResultBytes ?? 1024 * 1024;
    this.busyTimeoutMs = options.busyTimeoutMs ?? 5_000;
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

  private inTx<T>(fn: (db: DatabaseSync) => T): T {
    const db = this.ensure();
    db.exec('BEGIN IMMEDIATE');
    try {
      const result = fn(db);
      db.exec('COMMIT');
      return result;
    } catch (err) {
      try {
        db.exec('ROLLBACK');
      } catch {
        // ignore rollback error if connection already aborted
      }
      throw err;
    }
  }

  async connect(): Promise<void> {
    if (this.closed) throw storageUnavailable(new Error('adapter closed'));
    fs.mkdirSync(path.dirname(this.filePath), { recursive: true });
    const DatabaseSync = await loadDatabaseSync();
    this.db = new DatabaseSync(this.filePath);
    this.db.exec('PRAGMA journal_mode = WAL;');
    this.db.exec('PRAGMA synchronous = FULL;');
    this.db.exec(`PRAGMA busy_timeout = ${Math.max(100, Math.floor(this.busyTimeoutMs))};`);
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
        quarantine_reason TEXT,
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
        ON jobs(namespace, status, available_at, priority DESC, created_at);
      CREATE INDEX IF NOT EXISTS jobs_worker_version
        ON jobs(worker, version, status);
      CREATE INDEX IF NOT EXISTS jobs_lease_exp
        ON jobs(status, lease_until)
        WHERE lease_until IS NOT NULL;
      CREATE TABLE IF NOT EXISTS namespace_state (
        namespace TEXT PRIMARY KEY,
        admission_mode TEXT NOT NULL,
        high_watermark INTEGER,
        low_watermark INTEGER,
        enforce_watermark INTEGER NOT NULL DEFAULT 0,
        updated_at INTEGER NOT NULL
      );
      CREATE TABLE IF NOT EXISTS restart_budgets (
        namespace TEXT PRIMARY KEY,
        state_json TEXT NOT NULL,
        updated_at INTEGER NOT NULL
      );
      CREATE TABLE IF NOT EXISTS node_sessions (
        namespace TEXT NOT NULL,
        node_id TEXT NOT NULL,
        session_json TEXT NOT NULL,
        expires_at INTEGER NOT NULL,
        PRIMARY KEY (namespace, node_id)
      );
    `);

    const row = this.db.prepare('SELECT version FROM schema_version LIMIT 1').get() as
      | { version: number }
      | undefined;
    if (!row) {
      this.db.prepare('INSERT INTO schema_version(version) VALUES (2)').run();
    } else if (row.version < 2) {
      // Migration v1 -> v2: add quarantine_reason column if missing.
      const cols = this.db.prepare('PRAGMA table_info(worker_versions)').all() as {
        name: string;
      }[];
      if (!cols.some((c) => c.name === 'quarantine_reason')) {
        this.db.exec('ALTER TABLE worker_versions ADD COLUMN quarantine_reason TEXT;');
      }
      this.db.prepare('UPDATE schema_version SET version = 2').run();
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

  private getNsState(
    db: DatabaseSync,
    namespace: string,
  ): { mode: AdmissionMode; policy?: WatermarkPolicy } {
    const row = db
      .prepare(
        `SELECT admission_mode, high_watermark, low_watermark, enforce_watermark
         FROM namespace_state WHERE namespace = ?`,
      )
      .get(namespace) as
      | {
          admission_mode: AdmissionMode;
          high_watermark: number | null;
          low_watermark: number | null;
          enforce_watermark: number;
        }
      | undefined;
    if (!row) return { mode: 'OPEN' };
    const policy =
      row.high_watermark !== null && row.low_watermark !== null
        ? {
            highWatermark: row.high_watermark,
            lowWatermark: row.low_watermark,
            enforce: row.enforce_watermark === 1,
          }
        : undefined;
    return { mode: row.admission_mode, ...(policy ? { policy } : {}) };
  }

  private setNsState(
    db: DatabaseSync,
    namespace: string,
    mode: AdmissionMode,
    policy?: WatermarkPolicy,
  ): void {
    db.prepare(
      `INSERT INTO namespace_state(namespace, admission_mode, high_watermark, low_watermark, enforce_watermark, updated_at)
       VALUES (?, ?, ?, ?, ?, ?)
       ON CONFLICT(namespace) DO UPDATE SET
         admission_mode = excluded.admission_mode,
         high_watermark = COALESCE(excluded.high_watermark, namespace_state.high_watermark),
         low_watermark = COALESCE(excluded.low_watermark, namespace_state.low_watermark),
         enforce_watermark = CASE WHEN excluded.high_watermark IS NOT NULL THEN excluded.enforce_watermark ELSE namespace_state.enforce_watermark END,
         updated_at = excluded.updated_at`,
    ).run(
      namespace,
      mode,
      policy ? policy.highWatermark : null,
      policy ? policy.lowWatermark : null,
      policy?.enforce ? 1 : 0,
      this.clock(),
    );
  }

  private countActiveTx(
    db: DatabaseSync,
    namespace?: string,
  ): { pending: number; running: number; total: number; queueBytes: number } {
    const where = namespace !== undefined ? 'AND namespace = ?' : '';
    const args = namespace !== undefined ? [namespace] : [];
    const pending = (
      db
        .prepare(
          `SELECT COUNT(*) AS c FROM jobs WHERE status IN ('PENDING','RETRY_WAIT','LEASED') ${where}`,
        )
        .get(...args) as { c: number }
    ).c;
    const running = (
      db
        .prepare(`SELECT COUNT(*) AS c FROM jobs WHERE status = 'RUNNING' ${where}`)
        .get(...args) as { c: number }
    ).c;
    const queueBytes = (
      db
        .prepare(
          `SELECT COALESCE(SUM(payload_bytes),0) AS b FROM jobs WHERE status IN ('PENDING','LEASED','RUNNING','RETRY_WAIT') ${where}`,
        )
        .get(...args) as { b: number }
    ).b;
    return { pending, running, total: pending + running, queueBytes };
  }

  private refreshAdmissionTx(
    db: DatabaseSync,
    namespace: string,
    policyOverride?: WatermarkPolicy,
  ): { previous: AdmissionMode; current: AdmissionMode } {
    const cur = this.getNsState(db, namespace);
    const policy = policyOverride ?? cur.policy;
    const { total, queueBytes } = this.countActiveTx(db, namespace);
    const next = evaluateAdmissionMode(
      cur.mode,
      total,
      queueBytes,
      this.capabilities.maxPendingJobs,
      this.capabilities.maxOutstandingBytes,
      policy,
    );
    if (next !== cur.mode || policyOverride) {
      this.setNsState(db, namespace, next, policy);
    }
    return { previous: cur.mode, current: next };
  }

  async register(def: ResolvedWorkerDefinition): Promise<RegistrationReceipt> {
    return this.inTx((db) => {
      const existing = db
        .prepare('SELECT artifact_digest, state FROM worker_versions WHERE name = ? AND version = ?')
        .get(def.name, def.version) as
        | { artifact_digest: string; state: WorkerVersionState }
        | undefined;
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
      if (def.state === 'ACTIVE') {
        const hasActive = db
          .prepare('SELECT version FROM worker_active WHERE name = ?')
          .get(def.name) as { version: string } | undefined;
        if (!hasActive) {
          db.prepare('INSERT INTO worker_active(name, version) VALUES (?, ?)').run(
            def.name,
            def.version,
          );
        }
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
    this.inTx((db) => {
      const row = db
        .prepare('SELECT artifact_digest, state FROM worker_versions WHERE name = ? AND version = ?')
        .get(ref.name, ref.version) as { artifact_digest: string; state: string } | undefined;
      if (!row || row.artifact_digest !== ref.digest) {
        throw invalidInput(`Cannot activate unknown version ${ref.name}@${ref.version}`);
      }
      if (row.state === 'QUARANTINED' || row.state === 'REJECTED' || row.state === 'RETIRED') {
        throw invalidInput(`Cannot activate worker in state ${row.state}`);
      }
      const prev = db
        .prepare('SELECT version FROM worker_active WHERE name = ?')
        .get(ref.name) as { version: string } | undefined;
      if (prev && prev.version !== ref.version) {
        db.prepare(
          `UPDATE worker_versions SET state = 'DRAINING' WHERE name = ? AND version = ? AND state = 'ACTIVE'`,
        ).run(ref.name, prev.version);
      }
      db.prepare(
        `INSERT INTO worker_active(name, version) VALUES (?, ?)
         ON CONFLICT(name) DO UPDATE SET version = excluded.version`,
      ).run(ref.name, ref.version);
      db.prepare(
        `UPDATE worker_versions SET state = 'ACTIVE', quarantine_reason = NULL WHERE name = ? AND version = ?`,
      ).run(ref.name, ref.version);
    });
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
      ? (db.prepare('SELECT * FROM worker_versions WHERE name = ?').all(name) as Record<
          string,
          unknown
        >[])
      : (db.prepare('SELECT * FROM worker_versions').all() as Record<string, unknown>[]);
    return rows.map((r) => this.toDef(r));
  }

  async setVersionState(name: string, version: string, state: WorkerVersionState): Promise<void> {
    this.inTx((db) => {
      db.prepare(
        `UPDATE worker_versions SET state = ?, quarantine_reason = CASE WHEN ? = 'ACTIVE' THEN NULL ELSE quarantine_reason END
         WHERE name = ? AND version = ?`,
      ).run(state, state, name, version);
      if (state === 'ACTIVE') {
        db.prepare(
          `INSERT INTO worker_active(name, version) VALUES (?, ?)
           ON CONFLICT(name) DO UPDATE SET version = excluded.version`,
        ).run(name, version);
      } else {
        db.prepare('DELETE FROM worker_active WHERE name = ? AND version = ?').run(name, version);
      }
    });
  }

  private reconcileVersionJobsTx(
    db: DatabaseSync,
    name: string,
    version: string,
    digest: string,
    reason: string,
    limit: number,
  ): { reconciled: JobRecord[]; remaining: number } {
    const now = this.clock();
    const rows = db
      .prepare(
        `SELECT * FROM jobs
         WHERE worker = ? AND version = ? AND digest = ?
           AND status IN ('PENDING','RETRY_WAIT','LEASED')
         ORDER BY created_at ASC LIMIT ?`,
      )
      .all(name, version, digest, limit) as Record<string, unknown>[];
    const errorJson = JSON.stringify({
      code: 'WORKER_QUARANTINED',
      message: `Worker ${name}@${version} quarantined: ${reason}`,
      retryable: false,
    });
    const reconciled: JobRecord[] = [];
    const touched = new Set<string>();
    for (const row of rows) {
      const id = String(row.id);
      const res = db
        .prepare(
          `UPDATE jobs SET status = 'DEAD_LETTER', error = ?, lease_owner = NULL, lease_token = NULL,
           lease_until = NULL, payload_bytes = 0, updated_at = ?
           WHERE id = ? AND status IN ('PENDING','RETRY_WAIT','LEASED')`,
        )
        .run(errorJson, now, id);
      if (Number(res.changes) > 0) {
        const updated = db.prepare('SELECT * FROM jobs WHERE id = ?').get(id) as
          | Record<string, unknown>
          | undefined;
        if (updated) reconciled.push(this.toJob(updated));
        touched.add(String(row.namespace));
      }
    }
    for (const ns of touched) {
      this.refreshAdmissionTx(db, ns);
    }
    const remRow = db
      .prepare(
        `SELECT COUNT(*) AS c FROM jobs
         WHERE worker = ? AND version = ? AND digest = ?
           AND status IN ('PENDING','RETRY_WAIT','LEASED')`,
      )
      .get(name, version, digest) as { c: number };
    return { reconciled, remaining: remRow.c };
  }

  async quarantineVersion(
    name: string,
    version: string,
    options: QuarantineOptions,
  ): Promise<QuarantineResult> {
    return this.inTx((db) => {
      const def = db
        .prepare('SELECT state, artifact_digest FROM worker_versions WHERE name = ? AND version = ?')
        .get(name, version) as { state: WorkerVersionState; artifact_digest: string } | undefined;
      if (!def) {
        return { quarantined: false, previousState: null, reconciledJobs: [], remaining: 0 };
      }
      db.prepare(
        `UPDATE worker_versions SET state = 'QUARANTINED', quarantine_reason = ?
         WHERE name = ? AND version = ?`,
      ).run(options.reason, name, version);
      db.prepare('DELETE FROM worker_active WHERE name = ? AND version = ?').run(name, version);

      const policy = options.pendingJobs ?? 'dead-letter';
      if (policy === 'wait') {
        const remRow = db
          .prepare(
            `SELECT COUNT(*) AS c FROM jobs
             WHERE worker = ? AND version = ? AND status IN ('PENDING','RETRY_WAIT','LEASED')`,
          )
          .get(name, version) as { c: number };
        return {
          quarantined: true,
          previousState: def.state,
          reconciledJobs: [],
          remaining: remRow.c,
        };
      }
      const { reconciled, remaining } = this.reconcileVersionJobsTx(
        db,
        name,
        version,
        def.artifact_digest,
        options.reason,
        options.batchLimit ?? 100,
      );
      return {
        quarantined: true,
        previousState: def.state,
        reconciledJobs: reconciled,
        remaining,
      };
    });
  }

  async reconcileQuarantined(limit: number): Promise<ReconcileResult> {
    return this.inTx((db) => {
      const defs = db
        .prepare(
          `SELECT name, version, artifact_digest, quarantine_reason FROM worker_versions WHERE state = 'QUARANTINED'`,
        )
        .all() as {
        name: string;
        version: string;
        artifact_digest: string;
        quarantine_reason: string | null;
      }[];
      const reconciledJobs: JobRecord[] = [];
      let remaining = 0;
      let budget = limit;
      for (const def of defs) {
        if (budget <= 0) {
          const remRow = db
            .prepare(
              `SELECT COUNT(*) AS c FROM jobs
               WHERE worker = ? AND version = ? AND digest = ?
                 AND status IN ('PENDING','RETRY_WAIT','LEASED')`,
            )
            .get(def.name, def.version, def.artifact_digest) as { c: number };
          remaining += remRow.c;
          continue;
        }
        const res = this.reconcileVersionJobsTx(
          db,
          def.name,
          def.version,
          def.artifact_digest,
          def.quarantine_reason ?? 'quarantined',
          budget,
        );
        reconciledJobs.push(...res.reconciled);
        remaining += res.remaining;
        budget -= res.reconciled.length;
      }
      return { reconciledJobs, remaining };
    });
  }

  async enqueue(req: AdmissionRequest): Promise<JobReceipt> {
    return this.inTx((db) => {
      // 1. Idempotent dedup never consumes capacity.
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
          if (existing.payload_digest !== req.payloadDigest) {
            throw idempotencyConflict(req.idempotencyKey);
          }
          const ns = this.getNsState(db, req.namespace);
          return {
            id: existing.id,
            worker: req.worker,
            version: existing.version,
            digest: existing.digest,
            status: existing.status,
            acceptedAt: existing.created_at,
            idempotencyKey: req.idempotencyKey,
            duplicate: true,
            admissionMode: ns.mode,
          };
        }
      }

      // 2. Atomic registry availability barrier.
      const def = db
        .prepare('SELECT state, artifact_digest FROM worker_versions WHERE name = ? AND version = ?')
        .get(req.worker, req.version) as
        | { state: WorkerVersionState; artifact_digest: string }
        | undefined;
      if (!def) {
        const hasAny = db
          .prepare('SELECT 1 FROM worker_versions WHERE name = ? LIMIT 1')
          .get(req.worker);
        if (hasAny) throw workerUnavailable(req.worker, `version ${req.version} not found`);
        throw unknownWorker(req.worker);
      }
      if (def.artifact_digest !== req.digest) {
        throw workerUnavailable(req.worker, 'artifact_digest_mismatch');
      }
      if (def.state === 'QUARANTINED') {
        throw workerUnavailable(req.worker, 'quarantined');
      }
      if (def.state === 'DRAINING' || def.state === 'RETIRED' || def.state === 'REJECTED') {
        throw workerUnavailable(req.worker, `state=${def.state}`);
      }

      // 3. Atomic hard limits & watermark hysteresis.
      const ns = this.getNsState(db, req.namespace);
      const policy = req.watermark ?? ns.policy;
      const previousMode = ns.mode;
      const { total, queueBytes } = this.countActiveTx(db, req.namespace);

      if (total >= this.capabilities.maxPendingJobs) {
        this.setNsState(db, req.namespace, 'CLOSED', policy);
        throw queueFull(250, 'hard_limit');
      }
      if (queueBytes + req.payloadBytes > this.capabilities.maxOutstandingBytes) {
        this.setNsState(db, req.namespace, 'CLOSED', policy);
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
          this.setNsState(db, req.namespace, currentMode, policy);
          throw queueFull(250, 'watermark');
        }
        if (total + 1 > policy.highWatermark) {
          this.setNsState(db, req.namespace, 'THROTTLED', policy);
          throw queueFull(250, 'watermark');
        }
      }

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

      const nextMode = evaluateAdmissionMode(
        previousMode,
        total + 1,
        queueBytes + req.payloadBytes,
        this.capabilities.maxPendingJobs,
        this.capabilities.maxOutstandingBytes,
        policy,
      );
      if (nextMode !== previousMode || req.watermark) {
        this.setNsState(db, req.namespace, nextMode, policy);
      }

      return {
        id,
        worker: req.worker,
        version: req.version,
        digest: req.digest,
        status: 'PENDING',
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
    const now = this.clock();
    return this.inTx((db) => {
      const whereNs = req.namespace !== undefined ? 'AND namespace = ?' : '';
      const args = req.namespace !== undefined ? [now, req.namespace] : [now];
      const rows = db
        .prepare(
          `SELECT * FROM jobs
           WHERE status IN ('PENDING','RETRY_WAIT') AND available_at <= ? ${whereNs}
           ORDER BY priority DESC, created_at ASC LIMIT 50`,
        )
        .all(...args) as Record<string, unknown>[];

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
          .prepare('SELECT state, artifact_digest FROM worker_versions WHERE name = ? AND version = ?')
          .get(worker, version) as { state: string; artifact_digest: string } | undefined;
        if (!def) return false;
        if (def.artifact_digest !== digest) return false;
        if (def.state === 'QUARANTINED' || def.state === 'REJECTED' || def.state === 'RETIRED') {
          return false;
        }
        return true;
      });
      if (!job) return null;

      const id = String(job.id);
      const generation = Number(job.generation) + 1;
      const token = createId('lease');
      const res = db
        .prepare(
          `UPDATE jobs SET status = 'LEASED', generation = ?, lease_owner = ?, lease_token = ?,
           lease_until = ?, updated_at = ?
           WHERE id = ? AND status IN ('PENDING','RETRY_WAIT')`,
        )
        .run(generation, req.owner, token, now + req.leaseMs, now, id);
      if (Number(res.changes) === 0) return null;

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
    });
  }

  async releaseClaim(lease: JobLease): Promise<boolean> {
    const now = this.clock();
    const result = this.ensure()
      .prepare(
        `UPDATE jobs SET status = 'PENDING', lease_owner = NULL, lease_token = NULL, lease_until = NULL,
         available_at = ?, updated_at = ?
         WHERE id = ? AND lease_owner = ? AND lease_token = ? AND generation = ? AND status = 'LEASED'`,
      )
      .run(now, now, lease.jobId, lease.leaseOwner, lease.leaseToken, lease.generation);
    return Number(result.changes) > 0;
  }

  async markRunning(lease: JobLease): Promise<boolean> {
    const result = this.ensure()
      .prepare(
        `UPDATE jobs SET status = 'RUNNING', attempts = attempts + 1, updated_at = ?
         WHERE id = ? AND lease_owner = ? AND lease_token = ? AND generation = ? AND status = 'LEASED'`,
      )
      .run(this.clock(), lease.jobId, lease.leaseOwner, lease.leaseToken, lease.generation);
    return Number(result.changes) > 0;
  }

  async renew(lease: JobLease, leaseMs: number): Promise<boolean> {
    const now = this.clock();
    const result = this.ensure()
      .prepare(
        `UPDATE jobs SET lease_until = ?, updated_at = ?
         WHERE id = ? AND lease_owner = ? AND lease_token = ? AND generation = ?
           AND status IN ('LEASED','RUNNING')`,
      )
      .run(now + leaseMs, now, lease.jobId, lease.leaseOwner, lease.leaseToken, lease.generation);
    return Number(result.changes) > 0;
  }

  async complete(lease: JobLease, result: JsonValue, resultBytes: number): Promise<CommitResult> {
    if (resultBytes > this.maxResultBytes) return { committed: false, reason: 'result_too_large' };
    return this.inTx((db) => {
      const res = db
        .prepare(
          `UPDATE jobs SET status = 'COMPLETED', result = ?, error = NULL,
           lease_owner = NULL, lease_token = NULL, lease_until = NULL, payload_bytes = 0, updated_at = ?
           WHERE id = ? AND lease_owner = ? AND lease_token = ? AND generation = ?
             AND status = 'RUNNING'`,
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
        const current = db.prepare('SELECT lease_token, status FROM jobs WHERE id = ?').get(
          lease.jobId,
        ) as { lease_token: string | null; status: string } | undefined;
        if (!current) return { committed: false, reason: 'invalid_state' };
        if (current.lease_token !== lease.leaseToken) {
          return { committed: false, reason: 'lease_lost' };
        }
        return { committed: false, reason: 'invalid_state' };
      }
      const row = db.prepare('SELECT * FROM jobs WHERE id = ?').get(lease.jobId) as Record<
        string,
        unknown
      >;
      this.refreshAdmissionTx(db, String(row.namespace));
      return { committed: true, reason: 'ok', job: this.toJob(row) };
    });
  }

  async fail(lease: JobLease, error: JobFailure): Promise<CommitResult> {
    return this.inTx((db) => {
      const row = db
        .prepare(
          `SELECT * FROM jobs WHERE id = ? AND lease_owner = ? AND lease_token = ? AND generation = ?
           AND status IN ('LEASED','RUNNING')`,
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
         WHERE id = ? AND lease_token = ? AND generation = ?`,
      ).run(
        status,
        JSON.stringify(error),
        availableAt,
        status,
        now,
        lease.jobId,
        lease.leaseToken,
        lease.generation,
      );
      if (status !== 'RETRY_WAIT') {
        this.refreshAdmissionTx(db, String(row.namespace));
      }
      const updated = db.prepare('SELECT * FROM jobs WHERE id = ?').get(lease.jobId) as Record<
        string,
        unknown
      >;
      return { committed: true, reason: 'ok', job: this.toJob(updated) };
    });
  }

  async recoverExpired(limit: number): Promise<RecoverySummary> {
    return this.inTx((db) => {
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
      const touched = new Set<string>();
      for (const row of rows) {
        const wasRunning = row.status === 'RUNNING';
        const attempts = Number(row.attempts);
        const maxAttempts = Number(row.max_attempts);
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
          touched.add(String(row.namespace));
        } else if (wasRunning && attempts >= maxAttempts) {
          db.prepare(
            `UPDATE jobs SET status = 'DEAD_LETTER', lease_owner = NULL, lease_token = NULL, lease_until = NULL,
             payload_bytes = 0, error = ?, updated_at = ? WHERE id = ?`,
          ).run(
            JSON.stringify({
              code: 'LEASE_EXPIRED',
              message: 'Lease expired; max attempts exhausted',
              retryable: false,
            }),
            now,
            String(row.id),
          );
          deadLetters += 1;
          touched.add(String(row.namespace));
        } else {
          db.prepare(
            `UPDATE jobs SET status = 'PENDING', available_at = ?, lease_owner = NULL, lease_token = NULL,
             lease_until = NULL, updated_at = ? WHERE id = ?`,
          ).run(now, now, String(row.id));
          recovered += 1;
        }
      }
      for (const ns of touched) this.refreshAdmissionTx(db, ns);
      return { recovered, unknownOutcomes, deadLetters };
    });
  }

  async cancel(id: string): Promise<CancelResult> {
    return this.inTx((db) => {
      const row = db.prepare('SELECT status, namespace FROM jobs WHERE id = ?').get(id) as
        | { status: JobStatus; namespace: string }
        | undefined;
      if (!row) return { cancelled: false, status: 'FAILED', reason: 'not_found' };
      if (isTerminalJob(row.status)) {
        return { cancelled: false, status: row.status, reason: 'already_terminal' };
      }
      if (row.status === 'PENDING' || row.status === 'RETRY_WAIT' || row.status === 'LEASED') {
        db.prepare(
          `UPDATE jobs SET status = 'CANCELLED', lease_owner = NULL, lease_token = NULL, lease_until = NULL,
           payload_bytes = 0, updated_at = ? WHERE id = ?`,
        ).run(this.clock(), id);
        this.refreshAdmissionTx(db, row.namespace);
        return { cancelled: true, status: 'CANCELLED' };
      }
      return {
        cancelled: false,
        status: row.status,
        reason: 'cancellation_requested_but_outcome_uncertain',
      };
    });
  }

  async getJob(id: string): Promise<JobRecord | null> {
    const row = this.ensure().prepare('SELECT * FROM jobs WHERE id = ?').get(id) as
      | Record<string, unknown>
      | undefined;
    return row ? this.toJob(row) : null;
  }

  async listEligible(limit = 50, namespace?: string): Promise<readonly JobRecord[]> {
    const now = this.clock();
    const whereNs = namespace !== undefined ? 'AND j.namespace = ?' : '';
    const args = namespace !== undefined ? [now, namespace, limit] : [now, limit];
    const rows = this.ensure()
      .prepare(
        `SELECT j.* FROM jobs j
         INNER JOIN worker_versions wv ON wv.name = j.worker AND wv.version = j.version
         WHERE j.status IN ('PENDING','RETRY_WAIT') AND j.available_at <= ? ${whereNs}
           AND wv.state NOT IN ('QUARANTINED','REJECTED','RETIRED')
         ORDER BY j.priority DESC, j.created_at ASC LIMIT ?`,
      )
      .all(...args) as Record<string, unknown>[];
    return rows.map((r) => this.toJob(r));
  }

  async purgeTerminal(retain: number): Promise<number> {
    return this.inTx((db) => {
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
    });
  }

  async counts(namespace?: string): Promise<QueueCounts> {
    const db = this.ensure();
    const { pending, running, queueBytes } = this.countActiveTx(db, namespace);
    const mode = namespace !== undefined ? this.getNsState(db, namespace).mode : undefined;
    return { pending, running, queueBytes, ...(mode !== undefined ? { admissionMode: mode } : {}) };
  }

  async getAdmissionState(namespace: string): Promise<AdmissionMode> {
    return this.inTx((db) => this.refreshAdmissionTx(db, namespace).current);
  }

  async setWatermarkPolicy(namespace: string, policy: WatermarkPolicy): Promise<void> {
    this.inTx((db) => {
      this.refreshAdmissionTx(db, namespace, policy);
    });
  }

  async getRestartState(namespace: string): Promise<RestartBudgetState | null> {
    const row = this.ensure()
      .prepare('SELECT state_json FROM restart_budgets WHERE namespace = ?')
      .get(namespace) as { state_json: string } | undefined;
    if (!row) return null;
    try {
      return JSON.parse(row.state_json) as RestartBudgetState;
    } catch {
      return null;
    }
  }

  async saveRestartState(namespace: string, state: RestartBudgetState): Promise<void> {
    this.ensure()
      .prepare(
        `INSERT INTO restart_budgets(namespace, state_json, updated_at) VALUES (?, ?, ?)
         ON CONFLICT(namespace) DO UPDATE SET state_json = excluded.state_json, updated_at = excluded.updated_at`,
      )
      .run(namespace, JSON.stringify(state), this.clock());
  }

  async heartbeatNode(session: NodeSession): Promise<void> {
    this.ensure()
      .prepare(
        `INSERT INTO node_sessions(namespace, node_id, session_json, expires_at) VALUES (?, ?, ?, ?)
         ON CONFLICT(namespace, node_id) DO UPDATE SET session_json = excluded.session_json, expires_at = excluded.expires_at`,
      )
      .run(session.namespace, session.nodeId, JSON.stringify(session), session.expiresAt);
  }

  async listActiveNodes(namespace: string): Promise<readonly NodeSession[]> {
    const now = this.clock();
    const db = this.ensure();
    db.prepare('DELETE FROM node_sessions WHERE expires_at <= ?').run(now);
    const rows = db
      .prepare('SELECT session_json FROM node_sessions WHERE namespace = ? AND expires_at > ?')
      .all(namespace, now) as { session_json: string }[];
    return rows.map((r) => JSON.parse(r.session_json) as NodeSession);
  }

  async removeNode(namespace: string, nodeId: string): Promise<void> {
    this.ensure()
      .prepare('DELETE FROM node_sessions WHERE namespace = ? AND node_id = ?')
      .run(namespace, nodeId);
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
