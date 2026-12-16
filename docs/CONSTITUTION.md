# Yavanna Constitution

Normative rules. On conflict: **integrity > security > stability > availability > throughput**.

| ID | Rule |
| --- | --- |
| C01 | Workers are disposable; durable state belongs to the core. |
| C02 | Never load business code into the Control Plane. |
| C03 | Every queue, payload, log, process, retry, and retention is bounded. |
| C04 | Durable admission ACK only after storage confirms at the declared level. |
| C05 | No silent fallback to memory when persistent storage fails. |
| C06 | Transitions, dedup, capacity reservation, and claim are atomic within the adapter. |
| C07 | Only the current lease may commit; stale commits are rejected. |
| C08 | Retry of uncertain outcomes is forbidden by default. |
| C09 | Business failures do not automatically restart a healthy worker. |
| C10 | The optimizer may not exceed guardrails; missing metrics imply conservative behavior. |
| C11 | Restarts have budget, backoff, jitter, timeout, and quarantine. |
| C12 | Invalid state or critical unavailability implies fail-closed. |
| C13 | Worker versions are immutable; each job pins definition, version, and digest. |
| C14 | Workers never access internal storage, admin credentials, or other workers' control. |
| C15 | Admission, scaling, recovery, and admin operations are auditable. |
| C16 | Adapters pass a shared conformance suite; unimplemented capabilities are rejected. |
| C17 | Safety and consistency are release gates, not post-optimization features. |

Full narrative: [SPEC.md](./SPEC.md).
