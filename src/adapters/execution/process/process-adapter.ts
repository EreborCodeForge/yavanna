import { fork, type ChildProcess } from 'node:child_process';
import { createRequire } from 'node:module';
import path from 'node:path';
import { fileURLToPath } from 'node:url';
import { PROCESS_EXECUTION_CAPABILITIES } from '../../../contracts/capabilities.js';
import { invalidInput } from '../../../contracts/errors.js';
import { estimateJsonBytes, isJsonValue } from '../../../contracts/json.js';
import type {
  ExecutionAdapter,
  ExecutionOutcome,
  InstanceHandle,
  InstanceHealth,
  ResourceLimits,
} from '../../../contracts/execution.js';
import type { JobLease, ResolvedWorkerDefinition } from '../../../contracts/types.js';
import { createId } from '../../../contracts/types.js';
import {
  estimateMessageBytes,
  parseWorkerMessage,
  type ControlToWorkerMessage,
  type WorkerToControlMessage,
} from './ipc.js';

function moduleFilename(): string {
  // Prefer import.meta.url in ESM (even under `node -e` where global __filename is '[eval]').
  if (typeof import.meta?.url === 'string' && import.meta.url.startsWith('file:')) {
    return fileURLToPath(import.meta.url);
  }
  if (typeof __filename === 'string' && path.isAbsolute(__filename)) {
    return __filename;
  }
  return path.join(process.cwd(), 'index.js');
}

function moduleDirname(): string {
  return path.dirname(moduleFilename());
}

const requireFromHere = createRequire(moduleFilename());

function resolveBootstrapPath(): string {
  // Prefer compiled/copied bootstrap next to this module; fall back to src during tests.
  const candidates = [
    path.join(moduleDirname(), 'worker-bootstrap.cjs'),
    path.join(moduleDirname(), 'adapters/execution/process/worker-bootstrap.cjs'),
    path.join(process.cwd(), 'src/adapters/execution/process/worker-bootstrap.cjs'),
    path.join(process.cwd(), 'dist/adapters/execution/process/worker-bootstrap.cjs'),
  ];
  for (const candidate of candidates) {
    try {
      requireFromHere.resolve(candidate);
      return candidate;
    } catch {
      // continue
    }
  }
  return candidates[0]!;
}

interface LiveInstance {
  readonly handle: InstanceHandle;
  readonly child: ChildProcess;
  readonly worker: string;
  readonly version: string;
  readonly digest: string;
  state: InstanceHealth['state'];
  logBytes: number;
  ready: boolean;
  busy: boolean;
  currentJobId?: string;
  terminateRequested: boolean;
}

export interface ProcessAdapterOptions {
  readonly envAllowlist?: readonly string[];
  readonly maxMessageBytes?: number;
}

export class ProcessAdapter implements ExecutionAdapter {
  readonly capabilities = PROCESS_EXECUTION_CAPABILITIES;
  private readonly instances = new Map<string, LiveInstance>();
  private readonly envAllowlist: readonly string[];
  private readonly maxMessageBytes: number;
  private closed = false;

  constructor(options: ProcessAdapterOptions = {}) {
    this.envAllowlist = options.envAllowlist ?? ['PATH', 'LANG', 'LC_ALL', 'TZ', 'NODE_ENV'];
    this.maxMessageBytes = options.maxMessageBytes ?? 2 * 1024 * 1024;
  }

  private buildEnv(handlerPath: string): NodeJS.ProcessEnv {
    const env: NodeJS.ProcessEnv = {
      YAVANNA_HANDLER_PATH: handlerPath,
    };
    for (const key of this.envAllowlist) {
      const value = process.env[key];
      if (value !== undefined) env[key] = value;
    }
    return env;
  }

  async spawn(spec: ResolvedWorkerDefinition, limits: ResourceLimits): Promise<InstanceHandle> {
    if (this.closed) throw invalidInput('ProcessAdapter is closed');
    const id = createId('inst');
    const bootstrap = resolveBootstrapPath();
    const child = fork(bootstrap, [], {
      stdio: ['ignore', 'pipe', 'pipe', 'ipc'],
      env: this.buildEnv(spec.handlerPath),
      serialization: 'json',
      // Do not use shell
    });

    const handle: InstanceHandle = {
      id,
      worker: spec.name,
      version: spec.version,
      digest: spec.artifactDigest,
      ...(child.pid !== undefined ? { pid: child.pid } : {}),
    };

    const live: LiveInstance = {
      handle,
      child,
      worker: spec.name,
      version: spec.version,
      digest: spec.artifactDigest,
      state: 'starting',
      logBytes: 0,
      ready: false,
      busy: false,
      terminateRequested: false,
    };
    this.instances.set(id, live);

    const onStdout = (chunk: Buffer) => this.consumeLogs(live, limits, chunk);
    const onStderr = (chunk: Buffer) => this.consumeLogs(live, limits, chunk);
    child.stdout?.on('data', onStdout);
    child.stderr?.on('data', onStderr);

    child.on('exit', () => {
      live.state = 'terminated';
      live.ready = false;
      live.busy = false;
    });
    child.on('error', () => {
      live.state = 'unhealthy';
    });

    try {
      await this.handshake(live, limits.startupTimeoutMs);
    } catch (err) {
      await this.forceKill(live).catch(() => undefined);
      this.instances.delete(id);
      throw err;
    }
    return handle;
  }

  private consumeLogs(live: LiveInstance, limits: ResourceLimits, chunk: Buffer): void {
    live.logBytes += chunk.length;
    if (live.logBytes > limits.maxLogBytes) {
      // Bound logs: stop attaching more; do not grow indefinitely.
      live.child.stdout?.removeAllListeners('data');
      live.child.stderr?.removeAllListeners('data');
      live.child.stdout?.resume();
      live.child.stderr?.resume();
    }
  }

  private async handshake(live: LiveInstance, timeoutMs: number): Promise<void> {
    const msg: ControlToWorkerMessage = {
      v: 1,
      type: 'handshake',
      instanceId: live.handle.id,
    };
    await this.send(live, msg);

    await new Promise<void>((resolve, reject) => {
      const timer = setTimeout(() => {
        cleanup();
        reject(new Error(`Worker handshake timeout after ${timeoutMs}ms`));
      }, timeoutMs);

      const onMessage = (raw: unknown) => {
        const parsed = parseWorkerMessage(raw);
        if (parsed?.type === 'ready' && parsed.instanceId === live.handle.id) {
          cleanup();
          live.ready = true;
          live.state = 'idle';
          resolve();
        }
      };
      const onExit = (code: number | null) => {
        cleanup();
        reject(new Error(`Worker exited during handshake with code ${code}`));
      };
      const cleanup = () => {
        clearTimeout(timer);
        live.child.off('message', onMessage);
        live.child.off('exit', onExit);
      };
      live.child.on('message', onMessage);
      live.child.once('exit', onExit);
    });
  }

  private async send(live: LiveInstance, msg: ControlToWorkerMessage): Promise<void> {
    if (!live.child.connected) {
      throw new Error('Worker IPC disconnected');
    }
    const bytes = estimateMessageBytes(msg);
    if (bytes > this.maxMessageBytes) {
      throw invalidInput(`IPC message exceeds maxMessageBytes (${this.maxMessageBytes})`);
    }
    await new Promise<void>((resolve, reject) => {
      live.child.send(msg, (err) => {
        if (err) reject(err);
        else resolve();
      });
    });
  }

  async execute(
    instance: InstanceHandle,
    job: JobLease,
    limits: ResourceLimits,
    signal?: AbortSignal,
  ): Promise<ExecutionOutcome> {
    const live = this.instances.get(instance.id);
    if (!live || live.state === 'terminated') {
      return {
        kind: 'crashed',
        error: { code: 'INSTANCE_GONE', message: 'Worker instance is not available' },
        durationMs: 0,
        unknownOutcome: true,
      };
    }
    if (live.busy) {
      return {
        kind: 'failed',
        error: { code: 'WORKER_BUSY', message: 'Instance already busy', retryable: true },
        durationMs: 0,
      };
    }

    const payloadBytes = estimateJsonBytes(job.payload);
    if (payloadBytes > limits.maxPayloadBytes) {
      return {
        kind: 'failed',
        error: {
          code: 'PAYLOAD_TOO_LARGE',
          message: 'Payload exceeds execution limit',
          retryable: false,
        },
        durationMs: 0,
      };
    }

    live.busy = true;
    live.state = 'busy';
    live.currentJobId = job.jobId;
    const started = Date.now();
    const timeoutMs = Math.min(job.timeoutMs, limits.taskTimeoutMs);

    const executeMsg: ControlToWorkerMessage = {
      v: 1,
      type: 'execute',
      jobId: job.jobId,
      leaseToken: job.leaseToken,
      generation: job.generation,
      attempt: job.attempt,
      payload: job.payload,
      timeoutMs,
      ...(job.idempotencyKey !== undefined ? { idempotencyKey: job.idempotencyKey } : {}),
    };

    if (signal?.aborted) {
      live.busy = false;
      live.state = 'unhealthy';
      return {
        kind: 'cancelled',
        error: { code: 'JOB_CANCELLED', message: 'Job execution aborted by control plane' },
        durationMs: 0,
      };
    }

    return await new Promise<ExecutionOutcome>((resolve) => {
      let settled = false;
      const finish = (outcome: ExecutionOutcome) => {
        if (settled) return;
        settled = true;
        clearTimeout(timer);
        signal?.removeEventListener('abort', onAbort);
        live.child.off('message', onMessage);
        live.child.off('exit', onExit);
        live.busy = false;
        delete live.currentJobId;
        if (live.state !== 'terminated' && live.state !== 'unhealthy') {
          live.state = live.child.exitCode === null && live.child.connected ? 'idle' : 'terminated';
        }
        resolve(outcome);
      };

      const onAbort = () => {
        // Fix primary cause before terminating so secondary exit does not overwrite it.
        live.state = 'unhealthy';
        finish({
          kind: 'cancelled',
          error: { code: 'JOB_CANCELLED', message: 'Job execution aborted by control plane' },
          durationMs: Date.now() - started,
        });
        void this.send(live, { v: 1, type: 'cancel', jobId: job.jobId }).catch(() => undefined);
      };

      const timer = setTimeout(() => {
        // Fix primary cause JOB_TIMEOUT before SIGKILL triggers secondary `exit` (F05).
        live.state = 'unhealthy';
        finish({
          kind: 'timeout',
          error: { code: 'JOB_TIMEOUT', message: `Job exceeded ${timeoutMs}ms` },
          durationMs: Date.now() - started,
          unknownOutcome: true,
        });
        void this.forceKill(live);
      }, timeoutMs + 250);
      signal?.addEventListener('abort', onAbort, { once: true });

      const onMessage = (raw: unknown) => {
        if (estimateMessageBytes(raw) > this.maxMessageBytes) {
          live.state = 'unhealthy';
          finish({
            kind: 'crashed',
            error: { code: 'IPC_MESSAGE_TOO_LARGE', message: 'Worker response too large' },
            durationMs: Date.now() - started,
            unknownOutcome: true,
          });
          void this.forceKill(live);
          return;
        }
        const parsed = parseWorkerMessage(raw);
        if (!parsed) {
          live.state = 'unhealthy';
          finish({
            kind: 'crashed',
            error: { code: 'INVALID_IPC', message: 'Invalid worker IPC message' },
            durationMs: Date.now() - started,
            unknownOutcome: true,
          });
          void this.forceKill(live);
          return;
        }
        this.handleWorkerMessage(live, job, parsed, started, limits, finish);
      };

      const onExit = (code: number | null, sig: NodeJS.Signals | null) => {
        finish({
          kind: 'crashed',
          error: {
            code: 'WORKER_EXIT',
            message: `Worker exited unexpectedly with code ${code}${sig ? ` signal ${sig}` : ''}`,
          },
          durationMs: Date.now() - started,
          unknownOutcome: true,
        });
      };

      // Attach listeners before send to avoid missing immediate crash/exit races.
      live.child.on('message', onMessage);
      live.child.once('exit', onExit);

      if (live.child.exitCode !== null || live.child.signalCode !== null) {
        onExit(live.child.exitCode, live.child.signalCode);
        return;
      }

      void this.send(live, executeMsg).catch((err) => {
        finish({
          kind: 'crashed',
          error: {
            code: 'IPC_SEND_FAILED',
            message: err instanceof Error ? err.message : 'IPC send failed',
          },
          durationMs: Date.now() - started,
          unknownOutcome: true,
        });
      });
    });
  }

  private handleWorkerMessage(
    live: LiveInstance,
    job: JobLease,
    parsed: WorkerToControlMessage,
    started: number,
    limits: ResourceLimits,
    finish: (outcome: ExecutionOutcome) => void,
  ): void {
    if (parsed.type === 'log') return;
    if (parsed.type === 'ready') return;
    if (parsed.type !== 'completed' && parsed.type !== 'failed') return;
    if (
      parsed.jobId !== job.jobId ||
      parsed.leaseToken !== job.leaseToken ||
      parsed.generation !== job.generation
    ) {
      return;
    }
    if (parsed.type === 'completed') {
      if (!isJsonValue(parsed.result)) {
        finish({
          kind: 'failed',
          error: {
            code: 'INVALID_RESULT',
            message: 'Worker returned a non-JSON result',
            retryable: false,
          },
          durationMs: Date.now() - started,
        });
        return;
      }
      const bytes = estimateJsonBytes(parsed.result);
      if (bytes > limits.maxResultBytes) {
        finish({
          kind: 'failed',
          error: {
            code: 'RESULT_TOO_LARGE',
            message: 'Worker result exceeds maxResultBytes',
            retryable: false,
          },
          durationMs: Date.now() - started,
        });
        return;
      }
      finish({
        kind: 'completed',
        result: parsed.result,
        durationMs: Date.now() - started,
        ...(parsed.execWallUs !== undefined ? { execDurationMs: parsed.execWallUs / 1000 } : {}),
        ...(parsed.cpuTimeUs !== undefined ? { cpuTimeUs: parsed.cpuTimeUs } : {}),
      });
      return;
    }
    if (parsed.error.code === 'JOB_TIMEOUT') {
      finish({
        kind: 'timeout',
        error: { code: 'JOB_TIMEOUT', message: parsed.error.message },
        durationMs: Date.now() - started,
        unknownOutcome: true,
        ...(parsed.cpuTimeUs !== undefined ? { cpuTimeUs: parsed.cpuTimeUs } : {}),
      });
      return;
    }
    finish({
      kind: 'failed',
      error: parsed.error,
      durationMs: Date.now() - started,
      ...(parsed.execWallUs !== undefined ? { execDurationMs: parsed.execWallUs / 1000 } : {}),
      ...(parsed.cpuTimeUs !== undefined ? { cpuTimeUs: parsed.cpuTimeUs } : {}),
    });
  }

  async health(instance: InstanceHandle): Promise<InstanceHealth> {
    const live = this.instances.get(instance.id);
    if (!live) {
      return { ok: false, state: 'terminated', message: 'unknown instance' };
    }
    return {
      ok: live.ready && live.state !== 'unhealthy' && live.state !== 'terminated',
      state: live.state,
      ...(live.handle.pid !== undefined ? { message: `pid=${live.handle.pid}` } : {}),
    };
  }

  async terminate(instance: InstanceHandle, deadlineMs: number): Promise<void> {
    const live = this.instances.get(instance.id);
    if (!live) return;
    live.terminateRequested = true;
    live.state = 'unhealthy';
    try {
      await this.send(live, { v: 1, type: 'shutdown' });
    } catch {
      // ignore
    }
    await this.waitExit(live, deadlineMs);
    if (live.child.exitCode === null && live.child.signalCode === null) {
      await this.forceKill(live);
    }
    this.instances.delete(instance.id);
  }

  private async waitExit(live: LiveInstance, deadlineMs: number): Promise<void> {
    if (live.child.exitCode !== null || live.child.signalCode !== null) return;
    await new Promise<void>((resolve) => {
      const timer = setTimeout(() => resolve(), deadlineMs);
      live.child.once('exit', () => {
        clearTimeout(timer);
        resolve();
      });
    });
  }

  private async forceKill(live: LiveInstance): Promise<void> {
    if (live.child.killed || live.child.exitCode !== null) return;
    live.child.kill('SIGKILL');
    await this.waitExit(live, 2_000);
  }

  async close(): Promise<void> {
    this.closed = true;
    const all = [...this.instances.values()];
    await Promise.all(all.map((live) => this.terminate(live.handle, 3_000)));
    this.instances.clear();
  }
}
