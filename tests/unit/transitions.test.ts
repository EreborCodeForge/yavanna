import { describe, expect, it } from 'vitest';
import {
  assertInstanceTransition,
  assertJobTransition,
  assertPoolTransition,
  assertWorkerTransition,
  canTransitionInstance,
  canTransitionJob,
  canTransitionPool,
  canTransitionWorker,
  combineHealth,
  isHealthyAdmission,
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

  it('covers worker and instance transition helpers', () => {
    expect(canTransitionWorker('READY', 'ACTIVE')).toBe(true);
    expect(canTransitionWorker('RETIRED', 'ACTIVE')).toBe(false);
    assertWorkerTransition('REGISTERED', 'VALIDATING');
    expect(() => assertWorkerTransition('RETIRED', 'ACTIVE')).toThrow(YavannaError);

    expect(canTransitionInstance('IDLE', 'BUSY')).toBe(true);
    expect(canTransitionInstance('TERMINATED', 'IDLE')).toBe(false);
    assertInstanceTransition('STARTING', 'IDLE');
    expect(() => assertInstanceTransition('TERMINATED', 'IDLE')).toThrow(YavannaError);
  });

  it('marks terminal job statuses', () => {
    expect(isTerminalJob('COMPLETED')).toBe(true);
    expect(isTerminalJob('UNKNOWN_OUTCOME')).toBe(true);
    expect(isTerminalJob('PENDING')).toBe(false);
  });

  it('combines health and admission helpers', () => {
    expect(isHealthyAdmission('OPEN')).toBe(true);
    expect(isHealthyAdmission('CLOSED')).toBe(false);
    expect(combineHealth('HEALTHY', 'DEGRADED')).toBe('DEGRADED');
    expect(combineHealth('FAILED', 'DEGRADED')).toBe('FAILED');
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
