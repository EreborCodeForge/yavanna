# ADR 006 — SQLite default durable; Redis optional

## Decision

Memory is for volatile/dev. SQLite will be the default local durable adapter. Redis is opt-in for shared engines. Neither is required to install the Memory-only core.

## Consequences

Optional peer dependencies / subpath exports keep the base package lean.
