import { Worker } from 'node:worker_threads';
import { createRequire } from 'node:module';
import path from 'node:path';
import { fileURLToPath } from 'node:url';
import type {
  ExecutionAdapter,
  ExecutionOutcome,
  InstanceHandle,
  InstanceHealth,
  ResourceLimits,
} from '../../../contracts/execution.js';
import { invalidInput } from '../../../contracts/errors.js';
import { estimateJsonBytes, isJsonValue } from '../../../contracts/json.js';
import type { JobLease, ResolvedWorkerDefinition } from '../../../contracts/types.js';
import { createId } from '../../../contracts/types.js';

const THREAD_CAPABILITIES = {
  isolation: 'thread' as const,
  reusable: true,
  hardMemoryLimit: false,
  hardCpuLimit: false,
  trustedCodeOnly: true,
};

function bootstrapPath(): string {
  const here =
    typeof import.meta?.url === 'string' && import.meta.url.startsWith('file:')
      ? fileURLToPath(import.meta.url)
      : typeof __filename === 'string' && path.isAbsolute(__filename)
        ? __filename
        : path.join(process.cwd(), 'index.js');
  const candidates = [
    path.join(path.dirname(here), 'thread-bootstrap.cjs'),
    path.join(path.dirname(here), 'adapters/execution/thread/thread-bootstrap.cjs'),
    path.join(process.cwd(), 'src/adapters/execution/thread/thread-bootstrap.cjs'),
    path.join(process.cwd(), 'dist/adapters/execution/thread/thread-bootstrap.cjs'),
  ];
  const req = createRequire(here);
  for (const c of candidates) {
    try {
      req.resolve(c);
      return c;
    } catch {
      // continue
    }
  }
  return candidates[0]!;
}

interface Live {
  handle: InstanceHandle;
  worker: Worker;
  ready: boolean;
  busy: boolean;
  state: InstanceHealth['state'];
}

export class ThreadAdapter implements ExecutionAdapter {
  readonly capabilities = THREAD_CAPABILITIES;
  private readonly instances = new Map<string, Live>();
  private closed = false;

  async spawn(spec: ResolvedWorkerDefinition, limits: ResourceLimits): Promise<InstanceHandle> {
    if (this.closed) throw invalidInput('ThreadAdapter is closed');
    const id = createId('thr');
    const worker = new Worker(bootstrapPath(), {
      workerData: { handlerPath: spec.handlerPath, instanceId: id },
    });
    const handle: InstanceHandle = { id, worker: spec.name, version: spec.version, digest: spec.artifactDigest };
    const live: Live = { handle, worker, ready: false, busy: false, state: 'starting' };
    this.instances.set(id, live);

    try {
      await new Promise<void>((resolve, reject) => {
        const timer = setTimeout(
          () => reject(new Error('Thread handshake timeout')),
          limits.startupTimeoutMs,
        );
        worker.once('message', (msg: { type?: string }) => {
          clearTimeout(timer);
          if (msg?.type === 'ready') {
            live.ready = true;
            live.state = 'idle';
            resolve();
          } else reject(new Error('Invalid thread handshake'));
        });
        worker.once('error', (err) => {
          clearTimeout(timer);
          reject(err);
        });
        worker.once('exit', (code) => {
          clearTimeout(timer);
          reject(new Error(`Thread exited during handshake with code ${code}`));
        });
      });
    } catch (err) {
      await worker.terminate().catch(() => undefined);
      this.instances.delete(id);
      throw err;
    }
    return handle;
  }

  async execute(
    instance: InstanceHandle,
    job: JobLease,
    limits: ResourceLimits,
    signal?: AbortSignal,
  ): Promise<ExecutionOutcome> {
    const live = this.instances.get(instance.id);
    if (!live || !live.ready || live.state === 'terminated') {
      return {
        kind: 'crashed',
        error: { code: 'INSTANCE_GONE', message: 'Thread instance unavailable' },
        durationMs: 0,
        unknownOutcome: true,
      };
    }
    if (live.busy) {
      return {
        kind: 'failed',
        error: { code: 'WORKER_BUSY', message: 'Thread busy', retryable: true },
        durationMs: 0,
      };
    }
    live.busy = true;
    live.state = 'busy';
    const started = Date.now();
    const timeoutMs = Math.min(job.timeoutMs, limits.taskTimeoutMs);

    if (signal?.aborted) {
      live.busy = false;
      live.state = 'unhealthy';
      void live.worker.terminate().catch(() => undefined);
      return {
        kind: 'cancelled',
        error: { code: 'JOB_CANCELLED', message: 'Job execution aborted' },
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
        live.worker.off('message', onMessage);
        live.worker.off('exit', onExit);
        live.busy = false;
        if (live.state !== 'terminated' && live.state !== 'unhealthy') live.state = 'idle';
        resolve(outcome);
      };

      const onAbort = () => {
        live.state = 'unhealthy';
        finish({
          kind: 'cancelled',
          error: { code: 'JOB_CANCELLED', message: 'Job execution aborted' },
          durationMs: Date.now() - started,
        });
        void live.worker.terminate().catch(() => undefined);
      };

      if (signal?.aborted) {
        onAbort();
        return;
      }
      signal?.addEventListener('abort', onAbort, { once: true });

      const timer = setTimeout(() => {
        // Fix primary cause JOB_TIMEOUT before terminating so secondary exit does not overwrite it.
        live.state = 'terminated';
        finish({
          kind: 'timeout',
          error: { code: 'JOB_TIMEOUT', message: `Job exceeded ${timeoutMs}ms` },
          durationMs: Date.now() - started,
          unknownOutcome: true,
        });
        void live.worker.terminate().catch(() => undefined);
      }, timeoutMs + 250);

      const onMessage = (msg: {
        type?: string;
        jobId?: string;
        result?: unknown;
        cpuTimeUs?: number;
        execWallUs?: number;
        error?: { code: string; message: string; retryable: boolean };
      }) => {
        if (msg.jobId !== job.jobId) return;
        const cpu =
          typeof msg.cpuTimeUs === 'number' && Number.isFinite(msg.cpuTimeUs)
            ? { cpuTimeUs: msg.cpuTimeUs }
            : {};
        const execWall =
          typeof msg.execWallUs === 'number' && Number.isFinite(msg.execWallUs) && msg.execWallUs >= 0
            ? { execDurationMs: msg.execWallUs / 1000 }
            : {};
        if (msg.type === 'completed' && isJsonValue(msg.result)) {
          const bytes = estimateJsonBytes(msg.result);
          if (bytes > limits.maxResultBytes) {
            finish({
              kind: 'failed',
              error: { code: 'RESULT_TOO_LARGE', message: 'Result too large', retryable: false },
              durationMs: Date.now() - started,
              ...cpu,
            });
            return;
          }
          finish({
            kind: 'completed',
            result: msg.result,
            durationMs: Date.now() - started,
            ...execWall,
            ...cpu,
          });
          return;
        }
        if (msg.type === 'failed' && msg.error) {
          if (msg.error.code === 'JOB_TIMEOUT') {
            finish({
              kind: 'timeout',
              error: { code: 'JOB_TIMEOUT', message: msg.error.message },
              durationMs: Date.now() - started,
              unknownOutcome: true,
              ...cpu,
            });
            return;
          }
          finish({ kind: 'failed', error: msg.error, durationMs: Date.now() - started, ...execWall, ...cpu });
        }
      };

      const onExit = (code: number) => {
        live.state = 'terminated';
        finish({
          kind: 'crashed',
          error: { code: 'THREAD_EXIT', message: `Worker thread exited with code ${code}` },
          durationMs: Date.now() - started,
          unknownOutcome: true,
        });
      };

      live.worker.on('message', onMessage);
      live.worker.once('exit', onExit);
      live.worker.postMessage({
        type: 'execute',
        jobId: job.jobId,
        payload: job.payload,
        attempt: job.attempt,
        timeoutMs,
      });
    });
  }

  async health(instance: InstanceHandle): Promise<InstanceHealth> {
    const live = this.instances.get(instance.id);
    if (!live) return { ok: false, state: 'terminated' };
    return {
      ok: live.ready && live.state !== 'terminated' && live.state !== 'unhealthy',
      state: live.state,
    };
  }

  async terminate(instance: InstanceHandle, _deadlineMs: number): Promise<void> {
    const live = this.instances.get(instance.id);
    if (!live) return;
    await live.worker.terminate();
    live.state = 'terminated';
    this.instances.delete(instance.id);
  }

  async close(): Promise<void> {
    this.closed = true;
    await Promise.all([...this.instances.values()].map((l) => l.worker.terminate()));
    this.instances.clear();
  }
}
