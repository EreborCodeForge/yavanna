# ADR 001 — Process isolation as default execution

## Decision

Use `child_process.fork` (`ProcessAdapter`) as the default execution adapter.

## Consequences

Better fault containment for JS crashes than in-process handlers. Higher spawn overhead than threads. Not a security sandbox.
