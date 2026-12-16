import { describe, it } from 'vitest';

/**
 * SQLite uses `node:sqlite`, which Vitest/Vite rewrites incorrectly.
 * Covered by `npm run test:sqlite` (plain Node against dist/).
 */
describe('SQLite persistence', () => {
  it('is validated via scripts/test-sqlite.mjs outside Vitest', () => {
    // intentionally empty — see package.json test:sqlite
  });
});
