# Agent instructions — Yavanna

Permanent guidance for human and automated contributors.

## Source of truth

1. Read `docs/SPEC.md` and `docs/CONSTITUTION.md` before changing behavior.
2. Priority on conflict: integrity > security > stability > availability > performance > implementation simplicity.
3. Architectural changes require an ADR under `docs/adr/`.

## Non-negotiables

- Do not load business code into the control plane.
- Do not add silent memory fallback for durable storage failures.
- Do not auto-retry `UNKNOWN_OUTCOME`.
- Do not promise exactly-once external effects or perfect sandboxing.
- Do not use LLMs for operational control decisions.
- Do not publish to npm or create external releases without explicit authorization.
- Never add AI tooling as a `Co-authored-by` trailer on commits unless the human explicitly requests it.

## Implementation style

- Ports & adapters; keep Redis/SQLite out of the core import graph.
- Prefer small vertical slices with tests.
- Update `docs/ROADMAP.md` when phase status changes.
- Run `npm run typecheck && npm test` after relevant changes.

## Phase discipline

Do not implement future-phase features only to look complete. Finish the current phase gates first.
