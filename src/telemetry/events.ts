export type PoolEventType =
  | 'pool.started'
  | 'pool.degraded'
  | 'pool.closed'
  | 'worker.registered'
  | 'worker.quarantined'
  | 'job.accepted'
  | 'job.completed'
  | 'job.failed'
  | 'job.unknown'
  | 'backpressure.enabled'
  | 'scaling.proposed'
  | 'scaling.applied'
  | 'scaling.rolledBack'
  | 'recovery.started'
  | 'circuit.opened'
  | 'lease.lost';

export interface PoolEvent {
  readonly type: PoolEventType;
  readonly at: number;
  readonly namespace: string;
  readonly reason?: string;
  readonly data?: Readonly<Record<string, string | number | boolean>>;
}

export type PoolEventListener = (event: PoolEvent) => void;

export class EventBus {
  private readonly listeners = new Set<PoolEventListener>();
  private readonly recent: PoolEvent[] = [];
  private readonly maxRecent: number;

  constructor(maxRecent = 200) {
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
