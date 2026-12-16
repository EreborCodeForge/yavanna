# Threat Model (F1)

## Assets

- Job payloads and results
- Control-plane integrity (queue state, leases)
- Host resources (CPU, memory, FDs, child processes)

## Trust boundaries

| Zone | Trust |
| --- | --- |
| Application embedding the pool | Trusted configuration |
| Business worker modules | Trusted privileges, possibly defective logic |
| Child process IPC | Untrusted message content; must validate |
| Persistent storage (future) | Trusted service with declared durability |

## Key threats and mitigations

| Threat | Mitigation (F1) |
| --- | --- |
| Path traversal / symlink escape on register | `realpath` + authorized roots |
| Oversized payload/result/IPC | Hard byte limits; reject |
| Log flood from worker | Cap stdout/stderr bytes then discard |
| Infinite loop | External timeout + SIGKILL |
| Stale result commit | Lease token + generation fencing |
| Secret leakage to workers | Env allowlist; no core credential inheritance |
| Silent data loss on storage failure | Fail-closed admission (C05) |

## Out of scope (F1)

Hard multi-tenant sandbox, hostile binary handlers, network-facing artifact upload.
