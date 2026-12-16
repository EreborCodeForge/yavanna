import { describe, expect, it } from 'vitest';
import { RestartGuard } from '../../src/safety/restart-guard.js';
import { DEFAULT_SUPERVISION } from '../../src/contracts/config.js';

describe('RestartGuard', () => {
  it('allows first spawn then enforces restart budget even with zero live instances', () => {
    let now = 1_000;
    const guard = new RestartGuard(
      { ...DEFAULT_SUPERVISION, maxRestarts: 2, restartWindowMs: 60_000, jitter: false },
      () => now,
    );

    expect(guard.authorize('w', '1', { existingInstances: 0 }).reason).toBe('first_spawn');
    guard.begin('w', '1');
    guard.markSpawned('w', '1');

    // All instances died — still counts as restart, not first spawn
    expect(guard.authorize('w', '1', { existingInstances: 0 }).allowed).toBe(true);
    guard.begin('w', '1');
    guard.commit('w', '1', 0);
    now += 1;

    expect(guard.authorize('w', '1', { existingInstances: 0 }).allowed).toBe(true);
    guard.begin('w', '1');
    guard.commit('w', '1', 0);
    now += 1;

    expect(guard.authorize('w', '1', { existingInstances: 0 }).allowed).toBe(false);
    expect(guard.authorize('w', '1', { existingInstances: 0 }).reason).toBe(
      'version_restart_budget_exhausted',
    );
  });
});
