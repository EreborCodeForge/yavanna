# ADR 004 — Registry via SDK only

## Decision

Workers are registered through `AdaptiveWorkerPool.register`. Consumers never insert registry rows directly into storage.

## Consequences

Centralizes validation, digests, path authorization, and activation policy.
