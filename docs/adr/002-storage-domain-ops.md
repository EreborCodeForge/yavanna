# ADR 002 — Storage via domain operations

## Decision

`StorageAdapter` exposes atomic domain operations (enqueue/claim/complete/…), not generic CRUD.

## Consequences

Prevents bypassing state machines; enables interchangeable Memory/SQLite/Redis backends with a shared contract suite.
