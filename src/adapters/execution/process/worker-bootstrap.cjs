'use strict';

/**
 * Yavanna ProcessAdapter worker bootstrap.
 * Loads a business handler module and speaks the versioned IPC protocol.
 * Business code must NOT import Yavanna.
 */

const IPC_VERSION = 1;

let handler = null;
let instanceId = null;
let currentController = null;
let busy = false;

function send(msg) {
  if (typeof process.send === 'function') {
    process.send(msg);
  }
}

function failJob(jobId, leaseToken, generation, code, message, retryable) {
  send({
    v: IPC_VERSION,
    type: 'failed',
    jobId,
    leaseToken,
    generation,
    error: { code, message, retryable: Boolean(retryable) },
  });
}

async function loadHandler(handlerPath) {
  // Support both CJS and ESM via dynamic import (file URL for Windows-safe paths)
  const { pathToFileURL } = require('node:url');
  const mod = await import(pathToFileURL(handlerPath).href);
  const fn = mod.default ?? mod;
  if (typeof fn !== 'function') {
    throw new Error('Worker module must export a function as default or module.exports');
  }
  return fn;
}

async function onMessage(msg) {
  if (!msg || msg.v !== IPC_VERSION || typeof msg.type !== 'string') {
    send({
      v: IPC_VERSION,
      type: 'log',
      level: 'error',
      message: 'invalid_ipc_message',
    });
    return;
  }

  if (msg.type === 'handshake') {
    instanceId = msg.instanceId;
    const handlerPath = process.env.YAVANNA_HANDLER_PATH;
    if (!handlerPath) {
      process.exitCode = 2;
      throw new Error('YAVANNA_HANDLER_PATH is required');
    }
    handler = await loadHandler(handlerPath);
    send({ v: IPC_VERSION, type: 'ready', instanceId });
    return;
  }

  if (msg.type === 'shutdown') {
    if (currentController) {
      currentController.abort();
    }
    process.exit(0);
    return;
  }

  if (msg.type === 'cancel') {
    if (currentController) {
      currentController.abort();
    }
    return;
  }

  if (msg.type === 'execute') {
    if (busy) {
      failJob(msg.jobId, msg.leaseToken, msg.generation, 'WORKER_BUSY', 'Instance already busy', false);
      return;
    }
    if (typeof handler !== 'function') {
      failJob(msg.jobId, msg.leaseToken, msg.generation, 'NOT_READY', 'Handler not loaded', false);
      return;
    }

    busy = true;
    currentController = new AbortController();
    const signal = currentController.signal;
    let timedOut = false;
    const cpuStart = process.cpuUsage();
    const wallStartNs = process.hrtime.bigint();
    const timer = setTimeout(() => {
      timedOut = true;
      currentController.abort();
    }, Math.max(1, Number(msg.timeoutMs) || 60_000));

    try {
      const context = {
        jobId: msg.jobId,
        attempt: msg.attempt,
        idempotencyKey: msg.idempotencyKey,
        signal,
        checkpoint: async () => {
          // Checkpoint persistence is handled by the control plane in later phases.
        },
      };
      const result = await handler(msg.payload, context);
      const cpuDelta = process.cpuUsage(cpuStart);
      const cpuTimeUs = cpuDelta.user + cpuDelta.system;
      const execWallUs = Number(process.hrtime.bigint() - wallStartNs) / 1000;
      if (signal.aborted) {
        send({
          v: IPC_VERSION,
          type: 'failed',
          jobId: msg.jobId,
          leaseToken: msg.leaseToken,
          generation: msg.generation,
          error: timedOut
            ? { code: 'JOB_TIMEOUT', message: 'Job timed out in worker', retryable: false }
            : { code: 'JOB_CANCELLED', message: 'Job cancelled in worker', retryable: false },
          cpuTimeUs,
          execWallUs,
        });
      } else {
        send({
          v: IPC_VERSION,
          type: 'completed',
          jobId: msg.jobId,
          leaseToken: msg.leaseToken,
          generation: msg.generation,
          result: result === undefined ? null : result,
          cpuTimeUs,
          execWallUs,
        });
      }
    } catch (err) {
      const cpuDelta = process.cpuUsage(cpuStart);
      const cpuTimeUs = cpuDelta.user + cpuDelta.system;
      const execWallUs = Number(process.hrtime.bigint() - wallStartNs) / 1000;
      const message = err && typeof err.message === 'string' ? err.message : 'Worker execution failed';
      const code = timedOut
        ? 'JOB_TIMEOUT'
        : err && typeof err.code === 'string'
          ? err.code
          : 'HANDLER_ERROR';
      send({
        v: IPC_VERSION,
        type: 'failed',
        jobId: msg.jobId,
        leaseToken: msg.leaseToken,
        generation: msg.generation,
      error: { code, message, retryable: false },
      cpuTimeUs,
      execWallUs,
      });
    } finally {
      clearTimeout(timer);
      currentController = null;
      busy = false;
    }
  }
}

process.on('message', (msg) => {
  Promise.resolve(onMessage(msg)).catch((err) => {
    send({
      v: IPC_VERSION,
      type: 'log',
      level: 'error',
      message: String(err && err.message ? err.message : err),
    });
    process.exitCode = 1;
  });
});

process.on('uncaughtException', (err) => {
  send({
    v: IPC_VERSION,
    type: 'log',
    level: 'error',
    message: `uncaughtException: ${err && err.message ? err.message : err}`,
  });
  process.exit(1);
});

process.on('unhandledRejection', (err) => {
  send({
    v: IPC_VERSION,
    type: 'log',
    level: 'error',
    message: `unhandledRejection: ${err && err.message ? err.message : err}`,
  });
  process.exit(1);
});
