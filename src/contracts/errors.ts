export type YavannaErrorCode =
  | 'QUEUE_FULL'
  | 'PAYLOAD_TOO_LARGE'
  | 'RESULT_TOO_LARGE'
  | 'UNKNOWN_WORKER'
  | 'WORKER_UNAVAILABLE'
  | 'VERSION_CONFLICT'
  | 'IDEMPOTENCY_CONFLICT'
  | 'STORAGE_UNAVAILABLE'
  | 'ADMISSION_UNKNOWN'
  | 'INVALID_TRANSITION'
  | 'LEASE_LOST'
  | 'WAIT_TIMEOUT'
  | 'POOL_CLOSED'
  | 'POOL_NOT_STARTED'
  | 'UNSUPPORTED_CAPABILITY'
  | 'INVALID_INPUT'
  | 'JOB_TIMEOUT'
  | 'JOB_CANCELLED'
  | 'INTERNAL';

export interface YavannaErrorOptions {
  readonly code: YavannaErrorCode;
  readonly message: string;
  readonly retryable?: boolean;
  readonly retryAfterMs?: number;
  readonly detail?: string;
  readonly cause?: unknown;
}

export class YavannaError extends Error {
  readonly code: YavannaErrorCode;
  readonly retryable: boolean;
  readonly retryAfterMs?: number;
  readonly detail?: string;

  constructor(options: YavannaErrorOptions) {
    super(options.message, options.cause !== undefined ? { cause: options.cause } : undefined);
    this.name = 'YavannaError';
    this.code = options.code;
    this.retryable = options.retryable ?? false;
    if (options.retryAfterMs !== undefined) {
      this.retryAfterMs = options.retryAfterMs;
    }
    if (options.detail !== undefined) {
      this.detail = options.detail;
    }
  }
}

export function queueFull(retryAfterMs?: number, detail?: string): YavannaError {
  return new YavannaError({
    code: 'QUEUE_FULL',
    message:
      detail === 'watermark'
        ? 'Job queue high watermark exceeded (backpressure active)'
        : 'Job queue capacity exceeded',
    retryable: true,
    ...(retryAfterMs !== undefined ? { retryAfterMs } : {}),
    ...(detail !== undefined ? { detail } : {}),
  });
}

export function payloadTooLarge(maxBytes: number): YavannaError {
  return new YavannaError({
    code: 'PAYLOAD_TOO_LARGE',
    message: `Payload exceeds maxPayloadBytes (${maxBytes})`,
    retryable: false,
  });
}

export function unknownWorker(name: string): YavannaError {
  return new YavannaError({
    code: 'UNKNOWN_WORKER',
    message: `Unknown worker: ${name}`,
    retryable: false,
  });
}

export function workerUnavailable(name: string, reason: string): YavannaError {
  return new YavannaError({
    code: 'WORKER_UNAVAILABLE',
    message: `Worker ${name} unavailable: ${reason}`,
    retryable: true,
  });
}

export function versionConflict(name: string, version: string): YavannaError {
  return new YavannaError({
    code: 'VERSION_CONFLICT',
    message: `Worker ${name}@${version} already registered with a different artifact digest`,
    retryable: false,
  });
}

export function idempotencyConflict(key: string): YavannaError {
  return new YavannaError({
    code: 'IDEMPOTENCY_CONFLICT',
    message: `Idempotency key conflict: ${key}`,
    retryable: false,
  });
}

export function storageUnavailable(cause?: unknown): YavannaError {
  return new YavannaError({
    code: 'STORAGE_UNAVAILABLE',
    message: 'Storage unavailable; refusing admission (fail-closed)',
    retryable: true,
    cause,
  });
}

export function invalidTransition(entity: string, from: string, to: string): YavannaError {
  return new YavannaError({
    code: 'INVALID_TRANSITION',
    message: `Invalid ${entity} transition: ${from} -> ${to}`,
    retryable: false,
  });
}

export function leaseLost(jobId: string): YavannaError {
  return new YavannaError({
    code: 'LEASE_LOST',
    message: `Lease lost or superseded for job ${jobId}`,
    retryable: false,
  });
}

export function waitTimeout(jobId: string, timeoutMs: number): YavannaError {
  return new YavannaError({
    code: 'WAIT_TIMEOUT',
    message: `Timed out waiting for job ${jobId} after ${timeoutMs}ms`,
    retryable: true,
  });
}

export function poolClosed(): YavannaError {
  return new YavannaError({
    code: 'POOL_CLOSED',
    message: 'Pool is closed or draining; admission rejected',
    retryable: false,
  });
}

export function poolNotStarted(): YavannaError {
  return new YavannaError({
    code: 'POOL_NOT_STARTED',
    message: 'Pool has not been started',
    retryable: false,
  });
}

export function unsupportedCapability(name: string): YavannaError {
  return new YavannaError({
    code: 'UNSUPPORTED_CAPABILITY',
    message: `Unsupported capability: ${name}`,
    retryable: false,
  });
}

export function invalidInput(message: string): YavannaError {
  return new YavannaError({
    code: 'INVALID_INPUT',
    message,
    retryable: false,
  });
}

export function jobTimeout(jobId: string, timeoutMs: number): YavannaError {
  return new YavannaError({
    code: 'JOB_TIMEOUT',
    message: `Job ${jobId} exceeded timeout of ${timeoutMs}ms`,
    retryable: false,
  });
}

export function admissionUnknown(message: string, cause?: unknown): YavannaError {
  return new YavannaError({
    code: 'ADMISSION_UNKNOWN',
    message,
    retryable: true,
    cause,
  });
}
