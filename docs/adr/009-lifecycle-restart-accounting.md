# ADR 009: Lifecycle & Restart Accounting Separation

## Status
Accepted (0.3.0)

## Context
In 0.2.0, `RestartGuard` charged every spawn after the first against the restart budget. Healthy scale-up and idle eviction between two worker definitions sharing a single slot incremented `workerRestarts` and could eventually quarantine healthy workers.

## Decision
1. Classify every spawn with an explicit `SpawnReason`:
   - Normal lifecycle (do NOT consume restart budget): `INITIAL`, `SCALE_UP`, `IDLE_REPLACEMENT`, `VERSION_UPDATE`.
   - Failure recovery (consume restart budget): `CRASH_RECOVERY`, `TIMEOUT_RECOVERY`, `HEALTH_RECOVERY`.
2. Track consecutive startup failures in a separate budget (`maxStartupFailures`), triggering quarantine on exhaustion (including first spawn).
3. Enforce a global spawn churn limit (`maxSpawnsPerWindow` / `spawnWindowMs`) independently of failure restart budgets.
4. Persist restart budget state in durable storage (`getRestartState` / `saveRestartState`) so restart budgets survive control-plane restarts.
5. Expand `PoolMetrics` with granular monotonic counters (`workersCreated`, `workersTerminated`, `workersEvicted`, `workersRestarted`, `restartAttempts`, `restartDenied`, `startupFailures`, `workersCrashed`, `workersTimedOut`, `workersQuarantined`, `scaleUpEvents`, `scaleDownEvents`, `jobTerminalByStatus`) while keeping `workerRestarts` backward-compatible (aligned with `workersRestarted`).
