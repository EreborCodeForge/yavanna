import path from 'node:path';
import fs from 'node:fs';
import os from 'node:os';
import { fileURLToPath } from 'node:url';
import { AdaptiveWorkerPool } from '../dist/index.js';
import { SQLiteAdapter } from '../dist/adapters/storage/sqlite/index.js';

const root = path.dirname(fileURLToPath(import.meta.url));
const fixtures = path.join(root, '../tests/fixtures/workers');
const dir = fs.mkdtempSync(path.join(os.tmpdir(), 'yavanna-sqlite-'));
const dbPath = path.join(dir, 'pool.db');

const storage1 = new SQLiteAdapter({ path: dbPath });
const pool1 = new AdaptiveWorkerPool({
  storage: storage1,
  authorizedRoots: [fixtures],
  execution: { maxWorkers: 1, taskTimeoutMs: 5_000 },
});
await pool1.start();
await pool1.register({
  name: 'ok',
  version: '1.0.0',
  handler: path.join(fixtures, 'ok.cjs'),
});
const delayed = await pool1.submit({
  worker: 'ok',
  payload: { n: 1 },
  delayMs: 60_000,
  idempotencyKey: 'persist-1',
});
await pool1.close({ mode: 'abort', timeoutMs: 3_000 });

const storage2 = new SQLiteAdapter({ path: dbPath });
const pool2 = new AdaptiveWorkerPool({
  storage: storage2,
  authorizedRoots: [fixtures],
  execution: { maxWorkers: 1, taskTimeoutMs: 5_000 },
});
await pool2.start();
const job = await pool2.jobs.get(delayed.id);
if (!job || job.status !== 'PENDING' || job.idempotencyKey !== 'persist-1') {
  console.error('SQLite recovery failed', job);
  process.exit(1);
}
await pool2.close({ mode: 'abort', timeoutMs: 3_000 });
console.log('sqlite recovery ok');
