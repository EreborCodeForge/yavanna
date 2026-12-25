# Changelog

## 0.3.0 — Consolidated hardening, adaptive execution, Redis & multi-node (F01–F18)

### Fixed
- **F01/F02/F06 (Quarantine & registry):** Atomic `quarantineVersion()` and `reconcileQuarantined()` in Memory, SQLite, and Redis. Queued/unstarted jobs (`PENDING`, `RETRY_WAIT`, `LEASED`) transition to `DEAD_LETTER` with `error.code = 'WORKER_QUARANTINED'` without consuming attempts. Preserves version records and returns `WORKER_UNAVAILABLE` instead of `UNKNOWN_WORKER` when a known worker has no active version. Enforces availability barrier atomically inside `enqueue()` and `claim()`.
- **F03 (Lifecycle accounting):** Separated `SpawnReason` (`INITIAL`, `SCALE_UP`, `IDLE_REPLACEMENT`, `VERSION_UPDATE` vs `CRASH_RECOVERY`, `TIMEOUT_RECOVERY`, `HEALTH_RECOVERY`). Normal scale-up and eviction no longer consume restart budget or increment `workerRestarts`.
- **F04 (Atomic admission & watermarks):** Moved watermark hysteresis (`OPEN`/`THROTTLED`/`CLOSED`) into atomic `enqueue()` transactions per namespace. Idempotent duplicates are checked first and never consume capacity. Added bounded `pause` waiting with timeout and cleanup.
- **F05 (Causal timeout/crash):** Fixed primary-cause settlement in `ProcessAdapter` and `ThreadAdapter` before `SIGKILL`/`terminate()`, preserving `JOB_TIMEOUT` instead of overwriting it with secondary `WORKER_EXIT`.
- **F08 (DX & packaging):** Enabled `execution.adapter: 'thread'` string option alongside `ThreadAdapter` instance. Added CJS shims and fixed bootstrap path resolution for all public subpath exports (`.`, `./memory`, `./sqlite`, `./redis`, `./thread`).
- **F11 (Shutdown & leases):** Made `close()` idempotent and concurrent (shared promise), with bounded `abort` default timeout (`2s`). Fixed `drain` bug where `closing` flag stopped `dispatchLoop` prematurely. Added `recoverRunning` guard, `leaseLost` accounting when `fail()` commits are rejected or `renew()` stays unreachable past `leaseMs`, pre-aborted `AbortSignal` TDZ fix in both `ProcessAdapter` and `ThreadAdapter`, `ThreadAdapter.health()` reporting `ok: false` when `unhealthy`, and ensured execution cleanup runs even if storage close fails.
- **F12 (SQLite):** Wrapped multi-step mutations in `BEGIN IMMEDIATE ... COMMIT/ROLLBACK`. Fixed `recoverExpired()` to transition exhausted jobs to `DEAD_LETTER`. Added schema migration v2 (`namespace_state`, `restart_budgets`, `node_sessions`, `quarantine_reason`).
- **F13/F14 (Adaptive accuracy & stability):** Switched `ThreadAdapter` CPU telemetry to `process.threadCpuUsage()` (omitting `cpuTimeUs` instead of leaking parent `process.cpuUsage()`). Added contention-aware classification (`adjustedCpuToWallRatio`, `estimatedWaitSource: 'CPU_CONTENTION' | 'IO_OR_IDLE'`) using `activeWorkers / effectiveCores`, PSI `/proc/pressure/cpu`, and cgroup v2 `cpu.stat`. Added exponential cooldown backoff on consecutive rejections and dynamic workload-shift drift detection in `ConcurrencyExplorer`.
- **F16 (Redis reconnect fail-closed):** Checked `client.isReady === false` in `ensure()` and `health()` so reconnecting clients fail closed immediately; triggered `safeDispatch()` automatically upon returning to `HEALTHY`.

### Added
- **F01/F02:** Explicit `pool.workers.resume(name, version)` and `pool.jobs.replay(id)`.
- **F03:** Separate consecutive startup failure budget (`maxStartupFailures`), global spawn churn limit (`maxSpawnsPerWindow`), and durable restart state persistence.
- **F07:** Granular monotonic `PoolMetrics` (`workersCreated`, `workersTerminated`, `workersEvicted`, `workersRestarted`, `restartAttempts`, `restartDenied`, `startupFailures`, `workersCrashed`, `workersTimedOut`, `workersQuarantined`, `scaleUpEvents`, `scaleDownEvents`, `backpressureTransitions`, `admissionRejected`, `queueHardLimitRejected`, `watermarkRejected`, `jobTerminalByStatus`) and structured `PoolEvent` fields.
- **F09:** Linux `/proc/self/status` (`Cpus_allowed_list`), `/proc/self/cgroup`, and `/proc/self/mountinfo` discovery with hierarchical cgroup v1/v2 ancestor traversal, fractional CPU quotas, cpuset intersection, `pids.max`, and provenance/quality metadata.
- **F10:** `ResourceGovernor` with `safeConcurrencyCeiling`, control-plane headroom, thread vs process RSS estimation, controlled oversubscription, atomic slot reservation, dynamic quota revalidation, and Safety Loop veto. Numeric `maxWorkers` is capped by `safeConcurrencyCeiling`.
- **F13/F14:** `WorkloadProfiler` (real windowed throughput, p50/p95/p99, CPU time via `process.cpuUsage()`), `WorkloadClassifier` (`UNKNOWN`, `CPU_BOUND`, `MIXED`, `WAIT_HEAVY`), `PerformanceEvaluator`, `RegressionDetector`, `StableConfigurationStore`, and `ConcurrencyExplorer` integrated with `AdaptiveWorkerPool`.
- **F16:** Complete `RedisAdapter` (`@ereborcodeforge/yavanna/redis`) using versioned Lua scripts, hash-tag scoping (`{yavanna:<keyPrefix>}`), no `KEYS`/`SCAN`, and durability config inspection (`appendonly`, `maxmemory-policy`).
- **F17:** Basic multi-node execution: node session heartbeats with TTL (`pool.activeNodes()`), bounded cross-node `jobs.wait()` polling, and strict local artifact digest matching before `claim()`.
- **ADRs:** 008–012 covering quarantine, lifecycle accounting, atomic watermarks, ResourceGovernor, and Redis/multi-node.

## 0.2.0 — P0 integrity + P1 scheduler/persistence foundations

### Fixed
- Concurrent dispatch: jobs run in parallel instead of serial `await runLease`
- Atomic worker slot reservation (`allocating` counter) to respect global max workers
- Capacity-aware claim with `releaseClaim` (no attempt burn without execution)
- Restart budget applies after first spawn even when zero instances remain
- Lease-loss aborts in-flight execution and skips invalid commits
- Contained async failures in dispatch/recover/optimize/renew loops
- Graceful shutdown waits for in-flight work and clears timers

### Added
- Fairness scheduler and idle worker eviction
- Version/digest-aware claim matching
- Artifact immutability re-check before spawn
- Circuit breaker per worker version
- Infrastructure discovery + resource budget
- Workload profiler + hill-climbing with safety veto
- SQLiteAdapter (WAL, recovery after restart)
- ThreadAdapter
- RedisAdapter scaffold (fail-closed until F6 Lua scripts)
- Event bus / observability hooks
- Terminal job retention purge
- Concurrency, SQLite recovery, and packaging tests

## 0.1.0 — F0 + F1

### Added
- `AdaptiveWorkerPool` public SDK
- `MemoryAdapter`, `ProcessAdapter`
- Bounded queue, leases, fencing, backpressure, restart guard
- Docs, CI, examples
