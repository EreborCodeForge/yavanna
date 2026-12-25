# ADR 010: Atomic Watermark Backpressure & Hysteresis

## Status
Accepted (0.3.0)

## Context
In 0.2.0, `submit()` checked `storage.counts()` and `BackpressureController.shouldReject()` before calling `storage.enqueue()`. Under concurrent bursts (`Promise.allSettled`), all callers read the same initial count, bypassed `highWatermark`, recorded `backpressureEvents = 0`, and only hit the hard `maxPending` cap.

## Decision
1. Move watermark hysteresis evaluation (`OPEN`, `THROTTLED`, `CLOSED`) into the atomic `StorageAdapter.enqueue()` transaction per namespace, and refresh admission state on capacity release (`complete`, `fail`, `cancel`, `recoverExpired`, `quarantineVersion`).
2. Semantics:
   - With `highWatermark = 40`, `lowWatermark = 20`, `maxPending = 50`: an admission succeeds only if `active + 1 <= highWatermark`. Upon reaching `40`, admission transitions to `THROTTLED` and rejects subsequent new jobs with `QUEUE_FULL` (`detail: 'watermark'`).
   - Admission reopens to `OPEN` only when `active <= lowWatermark`.
   - Hard limits (`maxPending`, `maxOutstandingBytes`) remain independent and reject with `QUEUE_FULL` (`detail: 'hard_limit'`).
   - Idempotent duplicates are checked first and never consume capacity.
3. For `strategy: 'pause'`, `submit()` waits on a bounded `pauseWaiters` queue with `waitTimeoutMs` until capacity reopens or the pool closes.
