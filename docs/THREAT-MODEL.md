# Threat Model (F1)

## Assets

- Job payloads and results
- Control-plane integrity (queue state, leases)
- Host resources (CPU, memory, FDs, child processes)

## Trust boundaries

| Zone | Trust |
| --- | --- |
| Application embedding the pool | Trusted configuration |
| Business worker modules | Trusted privileges, possibly defective logic |
| Child process IPC | Untrusted message content; must validate |
| Persistent storage (future) | Trusted service with declared durability |

## Key threats and mitigations

| Threat | Mitigation (F1) |
| --- | --- |
| Path traversal / symlink escape on register | `realpath` + authorized roots |
| Oversized payload/result/IPC | Hard byte limits; reject |
| Log flood from worker | Cap stdout/stderr bytes then discard |
| Infinite loop | External timeout + SIGKILL |
| Stale result commit | Lease token + generation fencing |
| Secret leakage to workers | Env allowlist; no core credential inheritance |
| Silent data loss on storage failure | Fail-closed admission (C05) |
| Orphan jobs on quarantined worker | Atomic `quarantineVersion` + `reconcileQuarantined` to `DEAD_LETTER` (`WORKER_QUARANTINED`) without consuming attempts |
| Backpressure race / split-brain | Atomic watermark hysteresis stored inside storage adapter per namespace |
| Unbounded oversubscription / OOM | `ResourceGovernor` clamps numeric and `auto` concurrency to `safeConcurrencyCeiling` (memory headroom, RSS, `pids.max`, cgroup quota) |
| Cross-node artifact mismatch | Nodes only claim `(worker, version)` whose locally loaded digest matches the registry |
| Redis key eviction / volatile loss | Optional startup inspection of `appendonly` and `maxmemory-policy` (`durability.requireAof` / `requireNoEviction`) |
| `KEYS`/`SCAN` stall on Redis | Strictly forbidden; all indexing uses bounded Hash/Set/ZSet structures and atomic Lua scripts |

## Out of scope (0.3.0)

Hard multi-tenant sandbox, hostile binary handlers, network-facing artifact upload, and automatic Redis Cluster failover.
