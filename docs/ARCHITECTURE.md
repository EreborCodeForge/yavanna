# Architecture (F0–F1)

## Planes

- **Control Plane** — `AdaptiveWorkerPool`, admission, scheduling, supervision, storage port. Never loads business handlers.
- **Execution Plane** — `ProcessAdapter` child processes speaking a versioned IPC protocol.

## Ports

- `StorageAdapter` — domain operations (`enqueue`, `claim`, `complete`, `fail`, `recoverExpired`, …), not generic CRUD.
- `ExecutionAdapter` — `spawn` / `execute` / `health` / `terminate`.

## F1 adapters

| Adapter | Role |
| --- | --- |
| `MemoryAdapter` | Volatile, process-local atomicity via serialized mutation queue |
| `ProcessAdapter` | `child_process.fork` + handshake + bounded IPC/logs |

## Loops (stubs beyond F1)

Safety and optimization loops are specified for F4–F5. F1 provides recovery polling, restart budgets, and backpressure evaluation only.

## Package layout

See repository `src/` tree. Public surface is exported from `src/index.ts` and the `./memory` subpath.
