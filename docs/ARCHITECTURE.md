# Architecture (0.3.0)

## Planes

- **Control Plane** — `AdaptiveWorkerPool`, admission, scheduling, supervision, `ResourceGovernor`, adaptive optimization loop, and `StorageAdapter` port. Never loads business handlers.
- **Execution Plane** — `ProcessAdapter` (child processes speaking a versioned IPC protocol) and `ThreadAdapter` (`worker_threads`, trusted code only).

## Ports

- `StorageAdapter` — domain operations (`enqueue`, `claim`, `complete`, `fail`, `recoverExpired`, `quarantineVersion`, `reconcileQuarantined`, `getAdmissionState`, `getRestartState`, `saveRestartState`, `heartbeatNode`, `listActiveNodes`, `removeNode`), not generic CRUD.
- `ExecutionAdapter` — `spawn` / `execute` / `health` / `terminate` (with `cpuTimeUs` accounting and optional `AbortSignal`).

## Adapters

| Adapter | Role |
| --- | --- |
| `MemoryAdapter` | Volatile, process-local atomicity via serialized mutation queue |
| `SqliteAdapter` | Durable local persistence via `node:sqlite` (WAL, `BEGIN IMMEDIATE`, migration v2) |
| `RedisAdapter` | Distributed persistence via versioned Lua scripts, Hash storage, `{yavanna:<prefix>}` hash tags, zero `KEYS`/`SCAN` |
| `ProcessAdapter` | `child_process.fork` + handshake + bounded IPC/logs + primary causal failure tracking |
| `ThreadAdapter` | `worker_threads` + bounded message protocol + `AbortSignal` |

## Loops (0.3.0)

- **Safety Loop (authoritative)** — atomic watermark hysteresis backpressure per namespace, restart budget accounting separated by `SpawnReason` (with startup failure budget and global churn limit), atomic version quarantine and pending-job reconciliation to `DEAD_LETTER` (`WORKER_QUARANTINED`), lease-loss isolation when renew fails past `leaseMs`, and `ResourceGovernor` hard ceilings (affinity, cgroup v1/v2, memory headroom, `pids.max`).
- **Optimization Loop (subordinate to Safety)** — `WorkloadProfiler` (using `process.cpuUsage()` for child processes and `process.threadCpuUsage()` for `worker_threads` so parent/sibling CPU is never mixed) -> `WorkloadClassifier` (contention-aware, distinguishing `CPU_CONTENTION` from `IO_OR_IDLE` using `activeWorkers / effectiveCores`, PSI `/proc/pressure/cpu`, and cgroup v2 `cpu.stat` throttling) -> `ConcurrencyExplorer` (warmup, measurement, compare, accept/rollback, exponential cooldown backoff, and dynamic workload-shift adaptation). Any safety veto immediately overrides exploration.

## Cooperative vs. Kernel-Enforced Limits

- **Kernel-enforced (read-only discovery):** Linux cgroup v1/v2 CPU quotas (`cpu.max`, `cpu.cfs_quota_us`), memory limits (`memory.max`, `memory.limit_in_bytes`), `pids.max`, `cpuset.cpus.effective`, and `Cpus_allowed_list` affinity. Yavanna never mutates host cgroups or moves processes without authorization.
- **Cooperative (enforced by `ResourceGovernor`):** `safeConcurrencyCeiling`, memory headroom reservation, estimated RSS per process/thread, clamping of numeric `maxWorkers` and `auto` concurrency, and safety vetoes. Individual worker CPU/RSS caps are cooperative unless externally constrained by a container/cgroup/systemd slice.

## Multi-node Coordination

`RedisAdapter` shares queue state, lease fencing, watermark admission, restart budgets, and `node_sessions` heartbeats. Each node claims only `(worker, version)` tuples whose artifact digest is verified locally, and `jobs.wait` polls across nodes when a job completes elsewhere.

## Package layout

See repository `src/` tree. Public subpaths: `.`, `./memory`, `./sqlite`, `./redis`, `./thread` (ESM and CJS bundles).
