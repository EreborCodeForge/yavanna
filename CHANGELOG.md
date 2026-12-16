# Changelog

## 0.1.0 — F0 + F1

### Added

- `AdaptiveWorkerPool` public SDK (`start`, `register`, `submit`, `jobs.*`, `close`)
- `MemoryAdapter` with bounded queue, dedup, leases, and fencing
- `ProcessAdapter` with IPC handshake, timeouts, log caps, and cleanup
- Restart budget guard and basic backpressure
- State machine tables for pool, jobs, workers, and instances
- Unit, contract, integration, chaos, and security tests
- Documentation set under `docs/`
