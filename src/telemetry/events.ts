export type PoolEventType =
  | 'pool.started'
  | 'pool.degraded'
  | 'pool.closed'
  | 'worker.registered'
  | 'worker.quarantined'
  | 'worker.resumed'
  | 'worker.created'
  | 'worker.terminated'
  | 'worker.evicted'
  | 'worker.restarted'
  | 'worker.startupFailed'
  | 'job.accepted'
  | 'job.completed'
  | 'job.failed'
  | 'job.unknown'
  | 'job.deadLettered'
  | 'job.cancelled'
  | 'job.replayed'
  | 'backpressure.enabled'
  | 'backpressure.disabled'
  | 'backpressure.transition'
  | 'quarantine.reconciled'
  | 'scaling.proposed'
  | 'scaling.applied'
  | 'scaling.rolledBack'
  | 'recovery.started'
  | 'recovery.completed'
  | 'circuit.opened'
  | 'lease.lost'
  | 'node.heartbeat'
  | 'node.disconnected';

export interface PoolEvent {
  readonly type: PoolEventType;
  readonly at: number;
  readonly namespace: string;
  readonly reason?: string;
  readonly cause?: string;
  readonly worker?: string;
  readonly version?: string;
  readonly digest?: string;
  readonly jobId?: string;
  readonly attempt?: number;
  readonly instanceId?: string;
  readonly oldState?: string;
  readonly newState?: string;
  readonly data?: Readonly<Record<string, string | number | boolean>>;
}

export type PoolEventListener = (event: PoolEvent) => void;

export class EventBus {
  private readonly listeners = new Set<PoolEventListener>();
  private readonly recent: PoolEvent[] = [];
  private readonly maxRecent: number;

  constructor(maxRecent = 500) {
    this.maxRecent = maxRecent;
  }

  on(listener: PoolEventListener): () => void {
    this.listeners.add(listener);
    return () => this.listeners.delete(listener);
  }

  emit(event: PoolEvent): void {
    this.recent.push(event);
    if (this.recent.length > this.maxRecent) this.recent.shift();
    for (const listener of this.listeners) {
      try {
        listener(event);
      } catch {
        // Isolate consumer failures
      }
    }
  }

  history(): readonly PoolEvent[] {
    return [...this.recent];
  }
}
