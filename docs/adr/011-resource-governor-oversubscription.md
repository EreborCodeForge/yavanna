# ADR 011: ResourceGovernor & Controlled Oversubscription

## Status
Accepted (0.3.0)

## Context
In 0.2.0, `computeResourceBudget` computed `Math.floor(cores * 0.85 * 2) = 1` on a 1-vCPU host, keeping `maxWorkers: 'auto'` permanently stuck at 1 worker even on mixed/I/O-waiting workloads. Conversely, numeric `maxWorkers` (e.g., `16`) completely ignored the memory and resource budget.

## Decision
1. Upgrade `discoverInfrastructure()` to read `/proc/self/status` (`Cpus_allowed_list`), `/proc/self/cgroup`, and `/proc/self/mountinfo`, traversing ancestor cgroups (v1 and v2) and combining restrictions by intersection/minimum. Report provenance, timestamp, and quality (`measured` | `estimated` | `unknown`).
2. Introduce `ResourceGovernor` distinguishing `effectiveCpuCapacity`, `eligibleLogicalCpus`, `safeConcurrencyCeiling`, `desiredConcurrency`, `actualConcurrency`, and `reservedSlots`.
3. Compute `safeConcurrencyCeiling` from memory (subtracting control-plane headroom and reserve ratio; using lower per-worker estimate for `thread` vs `process`), `pids.max` when available, and `Math.ceil(effectiveCpuCapacity * maxOversubscriptionFactor)` (default `5`).
4. Numeric `maxWorkers` is treated as a requested ceiling, capped by `safeConcurrencyCeiling` and `absoluteMaxWorkers`.
5. Keep enforcement explicitly declared as `'cooperative'` when OS-level hard cgroup limits per worker are not configured.
6. Subordinate `ConcurrencyExplorer` to the independent Safety Loop veto.
