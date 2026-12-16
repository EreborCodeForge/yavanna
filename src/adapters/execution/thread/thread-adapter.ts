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
    typeof __filename !== 'undefined' ? __filename : fileURLToPath(import.meta.url);
  const candidates = [
    path.join(path.dirname(here), 'thread-bootstrap.cjs'),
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

    await new Promise<void>((resolve, reject) => {
      const timer = setTimeout(() => reject(new Error('Thread handshake timeout')), limits.startupTimeoutMs);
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
    });
    return handle;
  }

  async execute(
    instance: InstanceHandle,
    job: JobLease,
    limits: ResourceLimits,
  ): Promise<ExecutionOutcome> {
    const live = this.instances.get(instance.id);
    if (!live || !live.ready) {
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

    return await new Promise<ExecutionOutcome>((resolve) => {
      const timer = setTimeout(() => {
        void live.worker.terminate().finally(() => {
          live.state = 'terminated';
          finish({
            kind: 'timeout',
            error: { code: 'JOB_TIMEOUT', message: `Job exceeded ${timeoutMs}ms` },
            durationMs: Date.now() - started,
            unknownOutcome: true,
          });
        });
      }, timeoutMs + 250);

      const onMessage = (msg: {
        type?: string;
        jobId?: string;
        result?: unknown;
        error?: { code: string; message: string; retryable: boolean };
      }) => {
        if (msg.jobId !== job.jobId) return;
        if (msg.type === 'completed' && isJsonValue(msg.result)) {
          const bytes = estimateJsonBytes(msg.result);
          if (bytes > limits.maxResultBytes) {
            finish({
              kind: 'failed',
              error: { code: 'RESULT_TOO_LARGE', message: 'Result too large', retryable: false },
              durationMs: Date.now() - started,
            });
            return;
          }
          finish({ kind: 'completed', result: msg.result, durationMs: Date.now() - started });
          return;
        }
        if (msg.type === 'failed' && msg.error) {
          finish({ kind: 'failed', error: msg.error, durationMs: Date.now() - started });
        }
      };

      const onExit = () => {
        finish({
          kind: 'crashed',
          error: { code: 'THREAD_EXIT', message: 'Worker thread exited' },
          durationMs: Date.now() - started,
          unknownOutcome: true,
        });
      };

      let settled = false;
      const finish = (outcome: ExecutionOutcome) => {
        if (settled) return;
        settled = true;
        clearTimeout(timer);
        live.worker.off('message', onMessage);
        live.worker.off('exit', onExit);
        live.busy = false;
        if (live.state !== 'terminated') live.state = 'idle';
        resolve(outcome);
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
    return { ok: live.ready && live.state !== 'terminated', state: live.state };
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
