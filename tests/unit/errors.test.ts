import { describe, expect, it } from 'vitest';
import {
  idempotencyConflict,
  invalidInput,
  invalidTransition,
  jobTimeout,
  leaseLost,
  payloadTooLarge,
  poolClosed,
  poolNotStarted,
  queueFull,
  storageUnavailable,
  unknownWorker,
  unsupportedCapability,
  versionConflict,
  waitTimeout,
  workerUnavailable,
  YavannaError,
} from '../../src/contracts/errors.js';

describe('public error factories', () => {
  it('builds typed errors with expected codes', () => {
    expect(queueFull(100)).toMatchObject({ code: 'QUEUE_FULL', retryable: true, retryAfterMs: 100 });
    expect(queueFull().retryAfterMs).toBeUndefined();
    expect(payloadTooLarge(10).code).toBe('PAYLOAD_TOO_LARGE');
    expect(unknownWorker('w').code).toBe('UNKNOWN_WORKER');
    expect(workerUnavailable('w', 'down').code).toBe('WORKER_UNAVAILABLE');
    expect(versionConflict('w', '1').code).toBe('VERSION_CONFLICT');
    expect(idempotencyConflict('k').code).toBe('IDEMPOTENCY_CONFLICT');
    expect(storageUnavailable(new Error('x')).code).toBe('STORAGE_UNAVAILABLE');
    expect(invalidTransition('job', 'A', 'B').code).toBe('INVALID_TRANSITION');
    expect(leaseLost('j1').code).toBe('LEASE_LOST');
    expect(waitTimeout('j1', 5).code).toBe('WAIT_TIMEOUT');
    expect(poolClosed().code).toBe('POOL_CLOSED');
    expect(poolNotStarted().code).toBe('POOL_NOT_STARTED');
    expect(unsupportedCapability('redis').code).toBe('UNSUPPORTED_CAPABILITY');
    expect(invalidInput('bad').code).toBe('INVALID_INPUT');
    expect(jobTimeout('j1', 9).code).toBe('JOB_TIMEOUT');
  });

  it('preserves cause on YavannaError', () => {
    const cause = new Error('root');
    const err = new YavannaError({
      code: 'INTERNAL',
      message: 'boom',
      cause,
    });
    expect(err).toBeInstanceOf(YavannaError);
    expect(err.cause).toBe(cause);
  });
});
