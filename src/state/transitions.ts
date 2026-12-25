import { invalidTransition } from '../contracts/errors.js';
import type {
  AdmissionMode,
  InstanceState,
  JobStatus,
  PoolHealth,
  PoolLifecycleState,
  WorkerVersionState,
} from '../contracts/types.js';

const POOL_TRANSITIONS: Record<PoolLifecycleState, readonly PoolLifecycleState[]> = {
  STOPPED: ['BOOTING'],
  BOOTING: ['RECOVERING', 'STOPPED'],
  RECOVERING: ['RUNNING', 'STOPPED'],
  RUNNING: ['DRAINING', 'STOPPED'],
  DRAINING: ['STOPPED'],
};

const JOB_TRANSITIONS: Record<JobStatus, readonly JobStatus[]> = {
  PENDING: ['LEASED', 'CANCELLED', 'DEAD_LETTER'],
  LEASED: ['RUNNING', 'PENDING', 'UNKNOWN_OUTCOME', 'CANCELLED', 'DEAD_LETTER'],
  RUNNING: ['COMPLETED', 'FAILED', 'RETRY_WAIT', 'UNKNOWN_OUTCOME', 'CANCELLED'],
  COMPLETED: [],
  FAILED: [],
  RETRY_WAIT: ['PENDING', 'DEAD_LETTER', 'CANCELLED'],
  UNKNOWN_OUTCOME: [],
  DEAD_LETTER: [],
  CANCELLED: [],
};

const WORKER_TRANSITIONS: Record<WorkerVersionState, readonly WorkerVersionState[]> = {
  REGISTERED: ['VALIDATING', 'REJECTED'],
  VALIDATING: ['READY', 'REJECTED'],
  READY: ['ACTIVE', 'RETIRED', 'QUARANTINED'],
  ACTIVE: ['DRAINING', 'QUARANTINED', 'RETIRED'],
  DRAINING: ['RETIRED', 'QUARANTINED'],
  RETIRED: [],
  REJECTED: [],
  QUARANTINED: ['READY', 'ACTIVE', 'RETIRED'],
};

const INSTANCE_TRANSITIONS: Record<InstanceState, readonly InstanceState[]> = {
  STARTING: ['IDLE', 'UNHEALTHY', 'TERMINATING'],
  IDLE: ['BUSY', 'UNHEALTHY', 'TERMINATING'],
  BUSY: ['IDLE', 'UNHEALTHY', 'TERMINATING'],
  UNHEALTHY: ['TERMINATING'],
  TERMINATING: ['TERMINATED'],
  TERMINATED: [],
};

export function canTransitionPool(from: PoolLifecycleState, to: PoolLifecycleState): boolean {
  return POOL_TRANSITIONS[from].includes(to);
}

export function assertPoolTransition(from: PoolLifecycleState, to: PoolLifecycleState): void {
  if (!canTransitionPool(from, to)) {
    throw invalidTransition('pool', from, to);
  }
}

export function canTransitionJob(from: JobStatus, to: JobStatus): boolean {
  return JOB_TRANSITIONS[from].includes(to);
}

export function assertJobTransition(from: JobStatus, to: JobStatus): boolean {
  if (!canTransitionJob(from, to)) {
    throw invalidTransition('job', from, to);
  }
  return true;
}

export function canTransitionWorker(from: WorkerVersionState, to: WorkerVersionState): boolean {
  return WORKER_TRANSITIONS[from].includes(to);
}

export function assertWorkerTransition(from: WorkerVersionState, to: WorkerVersionState): void {
  if (!canTransitionWorker(from, to)) {
    throw invalidTransition('worker', from, to);
  }
}

export function canTransitionInstance(from: InstanceState, to: InstanceState): boolean {
  return INSTANCE_TRANSITIONS[from].includes(to);
}

export function assertInstanceTransition(from: InstanceState, to: InstanceState): void {
  if (!canTransitionInstance(from, to)) {
    throw invalidTransition('instance', from, to);
  }
}

export function isTerminalJob(status: JobStatus): boolean {
  return (
    status === 'COMPLETED' ||
    status === 'FAILED' ||
    status === 'DEAD_LETTER' ||
    status === 'CANCELLED' ||
    status === 'UNKNOWN_OUTCOME'
  );
}

export function isHealthyAdmission(mode: AdmissionMode): boolean {
  return mode === 'OPEN' || mode === 'THROTTLED';
}

export function combineHealth(current: PoolHealth, next: PoolHealth): PoolHealth {
  const rank: Record<PoolHealth, number> = { HEALTHY: 0, DEGRADED: 1, FAILED: 2 };
  return rank[next] > rank[current] ? next : current;
}

export {
  POOL_TRANSITIONS,
  JOB_TRANSITIONS,
  WORKER_TRANSITIONS,
  INSTANCE_TRANSITIONS,
};
