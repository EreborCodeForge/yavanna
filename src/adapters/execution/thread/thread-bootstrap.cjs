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

function readThreadCpu(prev) {
  if (typeof process.threadCpuUsage === 'function') {
    return prev ? process.threadCpuUsage(prev) : process.threadCpuUsage();
  }
  return null;
}

parentPort.on('message', async (msg) => {
  if (!msg || msg.type !== 'execute') return;
  const cpuStart = readThreadCpu();
  const wallStartNs = process.hrtime.bigint();
  let timedOut = false;
  const controller = new AbortController();
  const timer = setTimeout(() => {
    timedOut = true;
    controller.abort();
  }, Math.max(1, msg.timeoutMs || 60_000));
  try {
    const result = await handler(msg.payload, {
      jobId: msg.jobId,
      attempt: msg.attempt,
      signal: controller.signal,
      checkpoint: async () => undefined,
    });
    const cpuDelta = cpuStart ? readThreadCpu(cpuStart) : null;
    const cpuTimeUs = cpuDelta ? cpuDelta.user + cpuDelta.system : undefined;
    const execWallUs = Number(process.hrtime.bigint() - wallStartNs) / 1000;
    if (controller.signal.aborted && timedOut) {
      parentPort.postMessage({
        type: 'failed',
        jobId: msg.jobId,
        error: { code: 'JOB_TIMEOUT', message: 'Job timed out in thread worker', retryable: false },
        cpuTimeUs,
        execWallUs,
      });
    } else {
      parentPort.postMessage({
        type: 'completed',
        jobId: msg.jobId,
        result: result === undefined ? null : result,
        cpuTimeUs,
        execWallUs,
      });
    }
  } catch (err) {
    const cpuDelta = cpuStart ? readThreadCpu(cpuStart) : null;
    const cpuTimeUs = cpuDelta ? cpuDelta.user + cpuDelta.system : undefined;
    const execWallUs = Number(process.hrtime.bigint() - wallStartNs) / 1000;
    parentPort.postMessage({
      type: 'failed',
      jobId: msg.jobId,
      error: {
        code: timedOut ? 'JOB_TIMEOUT' : err && err.code ? String(err.code) : 'HANDLER_ERROR',
        message: err && err.message ? String(err.message) : 'handler failed',
        retryable: false,
      },
      cpuTimeUs,
      execWallUs,
    });
  } finally {
    clearTimeout(timer);
  }
});

load().catch((err) => {
  parentPort.postMessage({ type: 'log', message: String(err && err.message ? err.message : err) });
  process.exit(1);
});
