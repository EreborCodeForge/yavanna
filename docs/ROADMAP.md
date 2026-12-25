# Roadmap

| Phase | Status | Delivery |
| --- | --- | --- |
| F0 | **done** | Foundation, contracts, docs, CI, state machines |
| F1 | **done** | MemoryAdapter, ProcessAdapter, SDK, queue, supervisor basics |
| F2 | **done (0.2.0)** | Concurrent dispatch, fairness, circuit breaker, artifact immutability |
| F3 | **done (0.3.0)** | SQLiteAdapter hardened (migrations v2, `BEGIN IMMEDIATE`, `SIGKILL` crash recovery) |
| F4 | **done (0.3.0)** | Infrastructure discovery (cgroups v1/v2, affinity, mountinfo), `ResourceGovernor`, profiler |
| F5 | **done (0.3.0)** | Adaptive optimization (`ConcurrencyExplorer`, classifier, evaluator, safety veto) |
| F6 | **done (0.3.0)** | `RedisAdapter` (atomic Lua scripts, durability checks, `./redis` export) & basic multi-node |
| F7 | **done (0.3.0)** | `ThreadAdapter` string DX, chaos hardening, causal classification, atomic quarantine/watermarks |
| F8 | **candidate (0.3.0)** | Tarball validated in independent Stress Lab; awaiting release authorization for npm publish |

## Consolidated Hardening (F01–F18)

- [x] F01–F02: Atomic quarantine & bounded-batch job reconciliation
- [x] F03: Lifecycle vs failure-restart accounting & startup failure budget
- [x] F04: Atomic admission & watermark hysteresis (reject + pause)
- [x] F05: Causal timeout/crash classification (`JOB_TIMEOUT` vs `WORKER_EXIT`)
- [x] F06: Registry semantics (`UNKNOWN_WORKER` vs `WORKER_UNAVAILABLE`)
- [x] F07: Coherent monotonic metrics & structured events
- [x] F08: Public API DX (`adapter: 'thread'`, ESM/CJS dual subpaths, `./redis`)
- [x] F09: Linux affinity & hierarchical cgroup v1/v2 discovery
- [x] F10: `ResourceGovernor` with safe concurrency ceiling & controlled oversubscription
- [x] F11: Lease fencing, idempotent concurrent `close()`, `drain` fix
- [x] F12: SQLite `BEGIN IMMEDIATE`, migration v2, `SIGKILL` crash recovery
- [x] F13–F14: Workload profiler, classifier, and `ConcurrencyExplorer` integrated with Safety Loop
- [x] F15: Unit, chaos, concurrency, SQLite crash, Redis multi-node, and packaging tests
- [x] F16: Complete `RedisAdapter` with versioned Lua scripts
- [x] F17: Basic multi-node execution (heartbeats, cross-node wait, local digest verification)
- [x] F18: Documentation, ADRs 008–012, CHANGELOG, tarball candidate
