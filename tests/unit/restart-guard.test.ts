import { describe, expect, it } from 'vitest';
import { RestartGuard } from '../../src/safety/restart-guard.js';
import { DEFAULT_SUPERVISION } from '../../src/contracts/config.js';

describe('RestartGuard', () => {
  it('enforces per-version restart budget', () => {
    let now = 1_000;
    const guard = new RestartGuard(
      { ...DEFAULT_SUPERVISION, maxRestarts: 2, restartWindowMs: 60_000, jitter: false },
      () => now,
    );

    expect(guard.authorize('w', '1').allowed).toBe(true);
    guard.begin('w', '1');
    guard.commit('w', '1', 0);
    now += 1;
    expect(guard.authorize('w', '1').allowed).toBe(true);
    guard.begin('w', '1');
    guard.commit('w', '1', 0);
    now += 1;
    expect(guard.authorize('w', '1').allowed).toBe(false);
    expect(guard.authorize('w', '1').reason).toBe('version_restart_budget_exhausted');
  });
});
