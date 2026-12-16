import type { AdmissionMode } from '../contracts/types.js';
import type { BackpressureConfig } from '../contracts/config.js';

export interface BackpressureSnapshot {
  readonly pending: number;
  readonly queueBytes: number;
  readonly maxPending: number;
  readonly maxBytes: number;
}

export class BackpressureController {
  private mode: AdmissionMode = 'OPEN';

  constructor(private readonly config: BackpressureConfig) {}

  get admission(): AdmissionMode {
    return this.mode;
  }

  evaluate(snapshot: BackpressureSnapshot): AdmissionMode {
    if (snapshot.pending >= snapshot.maxPending || snapshot.queueBytes >= snapshot.maxBytes) {
      this.mode = 'CLOSED';
      return this.mode;
    }
    if (this.mode === 'CLOSED' || this.mode === 'THROTTLED') {
      if (snapshot.pending <= this.config.lowWatermark) {
        this.mode = 'OPEN';
      } else if (snapshot.pending >= this.config.highWatermark) {
        this.mode = 'THROTTLED';
      }
      return this.mode;
    }
    if (snapshot.pending >= this.config.highWatermark) {
      this.mode = 'THROTTLED';
    }
    return this.mode;
  }

  shouldReject(snapshot: BackpressureSnapshot): boolean {
    const mode = this.evaluate(snapshot);
    if (this.config.strategy !== 'reject') return mode === 'CLOSED';
    return mode === 'CLOSED' || mode === 'THROTTLED';
  }

  forceClose(): void {
    this.mode = 'CLOSED';
  }

  open(): void {
    this.mode = 'OPEN';
  }
}
