# Yavanna

> Adaptive execution. Protected infrastructure.

**Yavanna** (`@ereborcodeforge/yavanna`) is a Node.js/TypeScript adaptive worker pool. The application declares **what** to run; the pool decides **how**, with bounded queues, process isolation, supervision, and fail-closed admission.

This repository currently delivers **F0 + F1** (foundation + local execution core). Persistence beyond memory, Redis, adaptive optimization, and ThreadAdapter are on the roadmap.

## Install (local / upcoming npm)

```bash
npm install @ereborcodeforge/yavanna
```

Node.js **22+** is required.

## Quick start

```ts
import { AdaptiveWorkerPool } from '@ereborcodeforge/yavanna';

const pool = new AdaptiveWorkerPool();
await pool.start();

await pool.register({
  name: 'data-processor',
  version: '1.0.0',
  handler: new URL('./worker.js', import.meta.url),
});

const job = await pool.submit({
  worker: 'data-processor',
  payload: { id: 123 },
});

const result = await pool.jobs.wait(job.id);
await pool.close();
```

Business workers are plain modules and **must not** import Yavanna:

```js
module.exports = async function execute(payload) {
  return { processed: true, data: payload };
};
```

TypeScript workers must be compiled to JS before registration (F1).

## Guarantees (and non-guarantees)

| Offered | Not offered |
| --- | --- |
| Bounded queues and payloads | Exactly-once external side effects |
| Fail-closed admission when storage is unavailable | Perfect process sandbox for untrusted code |
| Lease fencing for internal job state | Absolute availability of the control plane |
| Isolation of common JS crashes via child processes | Silent fallback from durable storage to memory |

**Integrity is a requirement. Performance is an optimization.**

## Scripts

```bash
npm run build
npm run typecheck
npm run lint
npm run test
npm run test:integration
npm run test:contract
npm run test:chaos
npm run test:coverage
npm run example:basic
npm pack
```

## Documentation

- [Constitution](docs/CONSTITUTION.md)
- [Architecture](docs/ARCHITECTURE.md)
- [Product requirements](docs/PRD.md)
- [Full specification](docs/SPEC.md)
- [Roadmap](docs/ROADMAP.md)
- [Threat model](docs/THREAT-MODEL.md)
- [ADRs](docs/adr/)

## License

MIT © Erebor Code Forge
