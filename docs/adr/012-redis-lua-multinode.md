# ADR 012: RedisAdapter with Atomic Lua Scripts & Basic Multi-Node Execution

## Status
Accepted (0.3.0)

## Context
In 0.2.0, `RedisAdapter` was a fail-closed scaffold. To support multi-node execution while preserving all local integrity invariants (dedup, watermark hysteresis, lease fencing, atomic quarantine), domain operations must execute atomically inside Redis.

## Decision
1. Implement `RedisAdapter` (exported via `@ereborcodeforge/yavanna/redis`) using versioned Lua scripts that validate all preconditions before mutating state (since Redis Lua does not auto-rollback on runtime error).
2. Store jobs as Redis Hashes keeping `payload`, `result`, and `error` as raw JSON strings so Lua's `cjson` never alters empty arrays `[]` vs objects `{}`.
3. Scope all keys under a Redis Cluster hash tag `{yavanna:<keyPrefix>}` so single-node and single-slot transactions are atomic. Cross-shard/multi-prefix atomic transactions are explicitly not supported.
4. Avoid blocking `KEYS`/`SCAN` commands in critical paths by using ZSETs (`ready`, `delayed`, `leased`, `terminal`) and Sets (`wv_queued`, `ns_set`).
5. Inspect `CONFIG GET appendonly` and `maxmemory-policy` on connect when permitted, reporting warnings and supporting strict `durability.requireAof` / `requireNoEviction`. No silent fallback to memory.
6. Basic multi-node execution: pools share a namespace/queue, publish heartbeats with TTL, poll bounded cross-node completion in `jobs.wait`, and only claim/execute jobs whose worker `name@version` and artifact `digest` are locally registered and authorized. No remote code upload or execution.
