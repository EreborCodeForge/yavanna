# Roadmap

| Phase | Status | Delivery |
| --- | --- | --- |
| F0 | **done** | Foundation, contracts, docs, CI, state machines |
| F1 | **done** | MemoryAdapter, ProcessAdapter, SDK, queue, supervisor basics |
| F2 | next | Full dynamic registry, fairness, quarantine UX, admission polish |
| F3 | planned | SQLiteAdapter, durable leases, restart recovery |
| F4 | planned | Infrastructure discovery, resource budget, profiler |
| F5 | planned | Adaptive optimization + benchmarks |
| F6 | planned | RedisAdapter |
| F7 | planned | ThreadAdapter, chaos hardening, beta |
| F8 | planned | npm release readiness |

## Backlog after F1

- [ ] F2-01 Registry digest graph / activate-drain API polish
- [ ] F2-02 Fairness across worker groups
- [ ] F2-03 Circuit breaker + audit events
- [ ] F3-01 SQLite schema and contract suite
- [ ] Packaging smoke in CI matrix Node 22/24
