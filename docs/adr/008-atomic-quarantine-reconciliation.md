# ADR 008: Atomic Quarantine and Job Reconciliation

## Status
Accepted (0.3.0)

## Context
In 0.2.0, exhausting the restart budget called `setVersionState(name, version, 'QUARANTINED')`, which deleted the active alias from `worker_active` and left already-queued (`PENDING`, `RETRY_WAIT`, `LEASED`) jobs orphaned forever. Subsequent submissions received `UNKNOWN_WORKER` instead of `WORKER_UNAVAILABLE`, and concurrent `submit()` calls could race past the quarantine check.

## Decision
1. Introduce `StorageAdapter.quarantineVersion(name, version, options)` and `reconcileQuarantined(limit)` as atomic storage domain operations (single serial tick in Memory, `BEGIN IMMEDIATE` transaction in SQLite, Lua script in Redis).
2. `quarantineVersion` preserves the worker version record and digest, marks it `QUARANTINED`, removes it from the active alias, and reconciles queued/unstarted jobs (`PENDING`, `RETRY_WAIT`, `LEASED`) in bounded batches:
   - Default policy `pendingJobs: 'dead-letter'` transitions them to `DEAD_LETTER` with `error.code = 'WORKER_QUARANTINED'`, releasing `queueBytes` without consuming execution attempts.
   - Optional policy `pendingJobs: 'wait'` leaves them queued with a finite observable state until explicit resume or expiry.
   - Healthy `RUNNING` jobs are allowed to finish under their valid lease; terminal states are never overwritten.
3. Enforce the availability barrier atomically inside `StorageAdapter.enqueue()` and `claim()`.
4. Distinguish unknown worker names (`UNKNOWN_WORKER`) from known workers with no active version (`WORKER_UNAVAILABLE`).
5. Provide explicit `pool.workers.resume(name, version)` (resets restart budget and reactivates) and `pool.jobs.replay(id)` (creates a new auditable job).

## Consequences
- Zero orphaned pending jobs after quarantine, even under concurrent enqueue/claim bursts or crash mid-batch (resumed on boot and periodic recovery).
