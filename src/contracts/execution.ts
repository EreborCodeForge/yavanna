import type { ExecutionCapabilities } from './capabilities.js';
import type { JsonValue } from './json.js';
import type { JobLease, ResolvedWorkerDefinition } from './types.js';

export interface ResourceLimits {
  readonly maxPayloadBytes: number;
  readonly maxResultBytes: number;
  readonly maxLogBytes: number;
  readonly startupTimeoutMs: number;
  readonly taskTimeoutMs: number;
}

export interface InstanceHandle {
  readonly id: string;
  readonly worker: string;
  readonly version: string;
  readonly digest: string;
  readonly pid?: number;
}

export interface InstanceHealth {
  readonly ok: boolean;
  readonly state: 'starting' | 'idle' | 'busy' | 'unhealthy' | 'terminated';
  readonly message?: string;
  readonly rssBytes?: number;
}

export type ExecutionOutcome =
  | {
      readonly kind: 'completed';
      readonly result: JsonValue;
      readonly durationMs: number;
      /** In-worker handler wall time excluding IPC/event-loop round-trip overhead. */
      readonly execDurationMs?: number;
      readonly cpuTimeUs?: number;
    }
  | {
      readonly kind: 'failed';
      readonly error: { readonly code: string; readonly message: string; readonly retryable: boolean };
      readonly durationMs: number;
      readonly execDurationMs?: number;
      readonly cpuTimeUs?: number;
    }
  | {
      readonly kind: 'crashed';
      readonly error: { readonly code: string; readonly message: string };
      readonly durationMs: number;
      readonly unknownOutcome: true;
      readonly cpuTimeUs?: number;
    }
  | {
      readonly kind: 'timeout';
      readonly error: { readonly code: string; readonly message: string };
      readonly durationMs: number;
      readonly unknownOutcome: boolean;
      readonly cpuTimeUs?: number;
    }
  | {
      readonly kind: 'cancelled';
      readonly error: { readonly code: string; readonly message: string };
      readonly durationMs: number;
      readonly cpuTimeUs?: number;
    };

export interface ExecutionAdapter {
  readonly capabilities: ExecutionCapabilities;
  spawn(spec: ResolvedWorkerDefinition, limits: ResourceLimits): Promise<InstanceHandle>;
  execute(
    instance: InstanceHandle,
    job: JobLease,
    limits: ResourceLimits,
    signal?: AbortSignal,
  ): Promise<ExecutionOutcome>;
  health(instance: InstanceHandle): Promise<InstanceHealth>;
  terminate(instance: InstanceHandle, deadlineMs: number): Promise<void>;
  close(): Promise<void>;
}
