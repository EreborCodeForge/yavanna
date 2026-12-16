# ADR 007 — JSON payloads and immutable versions

## Decision

Payloads/results are finite JSON values. Worker versions are immutable and pinned on each job via digest.

## Consequences

Predictable IPC serialization; no silent artifact substitution mid-flight.
