'use strict';

const { parentPort, workerData } = require('node:worker_threads');
const { pathToFileURL } = require('node:url');

let handler = null;

async function load() {
  const mod = await import(pathToFileURL(workerData.handlerPath).href);
  const fn = mod.default ?? mod;
  if (typeof fn !== 'function') {
    throw new Error('Worker module must export a function');
  }
  handler = fn;
  parentPort.postMessage({ type: 'ready', instanceId: workerData.instanceId });
}

parentPort.on('message', async (msg) => {
  if (!msg || msg.type !== 'execute') return;
  try {
    const result = await handler(msg.payload, {
      jobId: msg.jobId,
      attempt: msg.attempt,
      signal: AbortSignal.timeout(Math.max(1, msg.timeoutMs || 60_000)),
      checkpoint: async () => undefined,
    });
    parentPort.postMessage({
      type: 'completed',
      jobId: msg.jobId,
      result: result === undefined ? null : result,
    });
  } catch (err) {
    parentPort.postMessage({
      type: 'failed',
      jobId: msg.jobId,
      error: {
        code: err && err.code ? String(err.code) : 'HANDLER_ERROR',
        message: err && err.message ? String(err.message) : 'handler failed',
        retryable: false,
      },
    });
  }
});

load().catch((err) => {
  parentPort.postMessage({ type: 'log', message: String(err && err.message ? err.message : err) });
  process.exit(1);
});
