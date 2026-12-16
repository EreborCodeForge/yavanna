import path from 'node:path';
import { fileURLToPath } from 'node:url';
import { AdaptiveWorkerPool } from '../../dist/index.js';

const root = path.dirname(fileURLToPath(import.meta.url));

const pool = new AdaptiveWorkerPool({
  authorizedRoots: [root],
});

await pool.start();

try {
  await pool.register({
    name: 'data-processor',
    version: '1.0.0',
    handler: path.join(root, 'worker.cjs'),
  });

  const job = await pool.submit({
    worker: 'data-processor',
    payload: { id: 123 },
  });

  const result = await pool.jobs.wait(job.id, { timeoutMs: 15_000 });
  console.log(JSON.stringify(result, null, 2));
} finally {
  await pool.close({ mode: 'drain', timeoutMs: 10_000 });
}
