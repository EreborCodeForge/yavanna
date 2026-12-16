import { describe, expect, it } from 'vitest';
import {
  assertJobTransition,
  assertPoolTransition,
  canTransitionJob,
  canTransitionPool,
  isTerminalJob,
  JOB_TRANSITIONS,
  POOL_TRANSITIONS,
} from '../../src/state/transitions.js';
import { YavannaError } from '../../src/contracts/errors.js';

describe('state transitions', () => {
  it('allows the documented pool lifecycle', () => {
    expect(canTransitionPool('STOPPED', 'BOOTING')).toBe(true);
    expect(canTransitionPool('RUNNING', 'DRAINING')).toBe(true);
    expect(canTransitionPool('RUNNING', 'BOOTING')).toBe(false);
    assertPoolTransition('DRAINING', 'STOPPED');
  });

  it('rejects illegal job transitions', () => {
    expect(canTransitionJob('COMPLETED', 'PENDING')).toBe(false);
    expect(() => assertJobTransition('FAILED', 'RUNNING')).toThrow(YavannaError);
  });

  it('marks terminal job statuses', () => {
    expect(isTerminalJob('COMPLETED')).toBe(true);
    expect(isTerminalJob('UNKNOWN_OUTCOME')).toBe(true);
    expect(isTerminalJob('PENDING')).toBe(false);
  });

  it('has no unrestricted self-loops on terminal states', () => {
    for (const [from, tos] of Object.entries(JOB_TRANSITIONS)) {
      if (isTerminalJob(from as never)) {
        expect(tos).toEqual([]);
      }
    }
    expect(POOL_TRANSITIONS.STOPPED).toEqual(['BOOTING']);
  });
});
