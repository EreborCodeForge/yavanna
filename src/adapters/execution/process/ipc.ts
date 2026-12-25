import { isJsonValue, type JsonValue } from '../../../contracts/json.js';

export const IPC_PROTOCOL_VERSION = 1 as const;

export type ControlToWorkerMessage =
  | { readonly v: 1; readonly type: 'handshake'; readonly instanceId: string }
  | {
      readonly v: 1;
      readonly type: 'execute';
      readonly jobId: string;
      readonly leaseToken: string;
      readonly generation: number;
      readonly attempt: number;
      readonly payload: JsonValue;
      readonly timeoutMs: number;
      readonly idempotencyKey?: string;
    }
  | { readonly v: 1; readonly type: 'cancel'; readonly jobId: string }
  | { readonly v: 1; readonly type: 'shutdown' };

export type WorkerToControlMessage =
  | { readonly v: 1; readonly type: 'ready'; readonly instanceId: string }
  | {
      readonly v: 1;
      readonly type: 'completed';
      readonly jobId: string;
      readonly leaseToken: string;
      readonly generation: number;
      readonly result: JsonValue;
      readonly cpuTimeUs?: number;
      readonly execWallUs?: number;
    }
  | {
      readonly v: 1;
      readonly type: 'failed';
      readonly jobId: string;
      readonly leaseToken: string;
      readonly generation: number;
      readonly error: { readonly code: string; readonly message: string; readonly retryable: boolean };
      readonly cpuTimeUs?: number;
      readonly execWallUs?: number;
    }
  | {
      readonly v: 1;
      readonly type: 'log';
      readonly level: 'info' | 'warn' | 'error';
      readonly message: string;
    };

function isObject(value: unknown): value is Record<string, unknown> {
  return value !== null && typeof value === 'object' && !Array.isArray(value);
}

export function parseWorkerMessage(raw: unknown): WorkerToControlMessage | null {
  if (!isObject(raw) || raw.v !== IPC_PROTOCOL_VERSION || typeof raw.type !== 'string') {
    return null;
  }
  switch (raw.type) {
    case 'ready':
      if (typeof raw.instanceId !== 'string') return null;
      return { v: 1, type: 'ready', instanceId: raw.instanceId };
    case 'completed':
      if (
        typeof raw.jobId !== 'string' ||
        typeof raw.leaseToken !== 'string' ||
        typeof raw.generation !== 'number' ||
        !isJsonValue(raw.result)
      ) {
        return null;
      }
      return {
        v: 1,
        type: 'completed',
        jobId: raw.jobId,
        leaseToken: raw.leaseToken,
        generation: raw.generation,
        result: raw.result,
        ...(typeof raw.cpuTimeUs === 'number' && Number.isFinite(raw.cpuTimeUs)
          ? { cpuTimeUs: raw.cpuTimeUs }
          : {}),
        ...(typeof raw.execWallUs === 'number' && Number.isFinite(raw.execWallUs) && raw.execWallUs >= 0
          ? { execWallUs: raw.execWallUs }
          : {}),
      };
    case 'failed': {
      if (
        typeof raw.jobId !== 'string' ||
        typeof raw.leaseToken !== 'string' ||
        typeof raw.generation !== 'number' ||
        !isObject(raw.error) ||
        typeof raw.error.code !== 'string' ||
        typeof raw.error.message !== 'string' ||
        typeof raw.error.retryable !== 'boolean'
      ) {
        return null;
      }
      return {
        v: 1,
        type: 'failed',
        jobId: raw.jobId,
        leaseToken: raw.leaseToken,
        generation: raw.generation,
        error: {
          code: raw.error.code,
          message: raw.error.message,
          retryable: raw.error.retryable,
        },
        ...(typeof raw.cpuTimeUs === 'number' && Number.isFinite(raw.cpuTimeUs)
          ? { cpuTimeUs: raw.cpuTimeUs }
          : {}),
        ...(typeof raw.execWallUs === 'number' && Number.isFinite(raw.execWallUs) && raw.execWallUs >= 0
          ? { execWallUs: raw.execWallUs }
          : {}),
      };
    }
    case 'log':
      if (
        (raw.level !== 'info' && raw.level !== 'warn' && raw.level !== 'error') ||
        typeof raw.message !== 'string'
      ) {
        return null;
      }
      return { v: 1, type: 'log', level: raw.level, message: raw.message.slice(0, 2048) };
    default:
      return null;
  }
}

export function estimateMessageBytes(value: unknown): number {
  try {
    return Buffer.byteLength(JSON.stringify(value), 'utf8');
  } catch {
    return Number.POSITIVE_INFINITY;
  }
}
