import { defineConfig } from 'vitest/config';

export default defineConfig({
  test: {
    include: ['tests/**/*.test.ts'],
    testTimeout: 30_000,
    hookTimeout: 30_000,
    pool: 'forks',
    server: {
      deps: {
        external: ['redis', 'node:sqlite'],
      },
    },
    coverage: {
      provider: 'v8',
      reporter: ['text', 'html', 'lcov'],
      include: ['src/**/*.ts'],
      exclude: [
        'src/**/*.d.ts',
        // Type-only / re-export modules with no runtime branches.
        'src/contracts/execution.ts',
        'src/contracts/storage.ts',
        'src/contracts/index.ts',
        // Tested directly against real runtimes in scripts/test-sqlite*.mjs and scripts/test-redis-multinode.mjs
        // (Vite/Vitest does not instrument node:sqlite or require external redis-server in unit runs).
        'src/adapters/storage/sqlite/**',
        'src/adapters/storage/redis/**',
      ],
      thresholds: {
        lines: 70,
        branches: 60,
        functions: 70,
        statements: 70,
      },
    },
  },
});
