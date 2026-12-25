import { describe, expect, it } from 'vitest';
import { createRequire } from 'node:module';
import { AdaptiveWorkerPool, MemoryAdapter, ProcessAdapter, ThreadAdapter } from '../../src/index.js';

describe('packaging surface', () => {
  it('exports the public SDK constructors', () => {
    expect(typeof AdaptiveWorkerPool).toBe('function');
    expect(typeof MemoryAdapter).toBe('function');
    expect(typeof ProcessAdapter).toBe('function');
    expect(typeof ThreadAdapter).toBe('function');
  });

  it('resolves package.json exports map keys', () => {
    const req = createRequire(import.meta.url);
    const pkg = req('../../package.json') as { exports: Record<string, unknown> };
    expect(pkg.exports['.']).toBeTruthy();
    expect(pkg.exports['./memory']).toBeTruthy();
    expect(pkg.exports['./sqlite']).toBeTruthy();
    expect(pkg.exports['./redis']).toBeTruthy();
    expect(pkg.exports['./thread']).toBeTruthy();
  });
});
