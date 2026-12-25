# Yavanna

> Adaptive execution. Protected infrastructure.

**Yavanna** (`@ereborcodeforge/yavanna`) is a Node.js/TypeScript adaptive worker pool. The application declares **what** to run; the pool decides **how**, with bounded queues, process/thread isolation, supervision, fail-closed admission, atomic quarantine reconciliation, and safety-first adaptive concurrency.

## Install

```bash
npm install @ereborcodeforge/yavanna
```

Node.js **22+** is required (validated on Node 22 and Node 24).

Optional backends have zero mandatory runtime dependencies in local `MemoryAdapter` or `SQLiteAdapter` (`node:sqlite`) mode. For `RedisAdapter`, install `redis` (`^4.7.0`).

## Quick start

```ts
import { AdaptiveWorkerPool } from '@ereborcodeforge/yavanna';

const pool = new AdaptiveWorkerPool({
  execution: {
    adapter: 'process', // or 'thread' or new ThreadAdapter()
    maxWorkers: 'auto', // or a numeric ceiling (capped by ResourceGovernor)
  },
});
await pool.start();

await pool.register({
  name: 'data-processor',
  version: '1.0.0',
  handler: new URL('./worker.js', import.meta.url),
  retrySafety: 'idempotent',
});

const job = await pool.submit({
  worker: 'data-processor',
  payload: { id: 123 },
  idempotencyKey: 'order-123',
});

const result = await pool.jobs.wait(job.id);
await pool.close({ mode: 'drain', timeoutMs: 10_000 });
```

Business workers are plain modules (CJS or ESM) and **must not** import Yavanna:

```js
module.exports = async function execute(payload, ctx) {
  return { processed: true, data: payload, attempt: ctx.attempt };
};
```

## Subpath exports (ESM & CJS)

| Import path | Contents |
| --- | --- |
| `@ereborcodeforge/yavanna` | `AdaptiveWorkerPool`, `MemoryAdapter`, `ProcessAdapter`, `ThreadAdapter`, `ResourceGovernor`, `discoverInfrastructure`, optimization & error helpers |
| `@ereborcodeforge/yavanna/memory` | `MemoryAdapter`, `payloadDigest` |
| `@ereborcodeforge/yavanna/sqlite` | `SQLiteAdapter` (uses built-in `node:sqlite`, WAL + `synchronous=FULL`) |
| `@ereborcodeforge/yavanna/redis` | `RedisAdapter` (atomic Lua scripts, optional `redis` v4+ peer) |
| `@ereborcodeforge/yavanna/thread` | `ThreadAdapter` (opt-in `worker_threads` for trusted code) |

## Storage & Execution Adapters

### Execution
- **`ProcessAdapter` (default):** runs handlers in child processes (`fork`) with versioned IPC, env allowlist, stdout/stderr log bounding, and causal timeout/crash classification (`JOB_TIMEOUT` vs `WORKER_EXIT`).
- **`ThreadAdapter` (opt-in):** runs trusted handlers in `worker_threads`. Lower per-worker memory overhead, but **no** OOM or `process.exit()` isolation from the control plane.

### Storage
- **`MemoryAdapter` (default):** in-process, non-persistent, serialized atomic operations.
- **`SQLiteAdapter`:** durable single-host storage via `node:sqlite` (`WAL`, `synchronous=FULL`, `BEGIN IMMEDIATE` transactions, schema migrations, persisted restart budgets and watermark hysteresis).
- **`RedisAdapter`:** shared distributed storage via versioned Lua scripts, hash-tag scoped (`{yavanna:<keyPrefix>}`), no `KEYS`/`SCAN` on critical paths, durability config inspection (`appendonly`, `maxmemory-policy`).

## Adaptive Mode vs Fixed Mode

- **`maxWorkers: 'auto'`:** starts at a safe baseline and uses `ConcurrencyExplorer` (warmup → measurement → compare → accept/rollback → cooldown) with controlled oversubscription (`optimization.oversubscription.maxFactor`, default `5`) capped by `ResourceGovernor.safeConcurrencyCeiling` and `absoluteMaxWorkers`. Subordinate to the independent Safety Loop veto.
- **Numeric `maxWorkers`:** treated as a requested ceiling, capped by `ResourceGovernor.safeConcurrencyCeiling` and `absoluteMaxWorkers` so overrides cannot exhaust memory or PID budgets.

## Guarantees (and non-guarantees)

| Offered | Not offered |
| --- | --- |
| Bounded queues, payloads, results, and waiters | Exactly-once external side effects |
| Atomic watermark hysteresis & fail-closed admission | Perfect process sandbox for untrusted code |
| Atomic quarantine & bounded-batch job reconciliation (`DEAD_LETTER` / `WORKER_QUARANTINED`) | Absolute availability without an external process supervisor |
| Lease fencing (owner + token + monotonic generation) | Silent fallback from durable storage to memory |
| Causal error classification (`JOB_TIMEOUT`, `WORKER_EXIT`, `WORKER_UNAVAILABLE`) | Cross-shard atomic transactions in Redis Cluster |
| Local-only artifact execution with SHA-256 digest verification | Remote code upload or arbitrary execution |
| Cooperative resource governance (OS hard limits only if externally configured) | Hard cgroup enforcement without host privileges |

**Integrity is a requirement. Performance is an optimization.**

## Documentation

- [Architecture](docs/ARCHITECTURE.md)
- [Specification](docs/SPEC.md)
- [Constitution](docs/CONSTITUTION.md)
- [Roadmap](docs/ROADMAP.md)
- [Threat Model](docs/THREAT-MODEL.md)
- [ADRs](docs/adr/)
- [Changelog](CHANGELOG.md)
