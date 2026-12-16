# ADR 003 — Lease fencing and retry semantics

## Decision

Every claim issues a unique lease token and monotonic generation. Only the current lease may commit. Uncertain outcomes default to `UNKNOWN_OUTCOME` without automatic retry.

## Consequences

Protects internal state integrity; does not provide exactly-once external effects.
