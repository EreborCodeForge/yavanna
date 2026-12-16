# Changelog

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
