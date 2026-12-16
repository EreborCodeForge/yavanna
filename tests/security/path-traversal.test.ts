import path from 'node:path';
import { fileURLToPath } from 'node:url';
import { describe, expect, it } from 'vitest';
import { AdaptiveWorkerPool, YavannaError } from '../../src/index.js';

const fixtures = path.join(path.dirname(fileURLToPath(import.meta.url)), '../fixtures/workers');

describe('security: artifact paths', () => {
  it('rejects handlers outside authorized roots', async () => {
    const pool = new AdaptiveWorkerPool({
      authorizedRoots: [fixtures],
    });
    await pool.start();
    try {
      await expect(
        pool.register({
          name: 'escape',
          version: '1.0.0',
          handler: path.join(fixtures, '..', '..', '..', 'etc', 'passwd'),
        }),
      ).rejects.toBeInstanceOf(YavannaError);
    } finally {
      await pool.close({ mode: 'abort', timeoutMs: 3_000 });
    }
  });
});
