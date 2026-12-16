# ADR 005 — Safety precedes optimization

## Decision

Any future optimization loop is gated by a safety evaluator with veto power.

## Consequences

Throughput improvements cannot disable admission controls, budgets, or invariants.
