import type { AdmissionMode } from '../contracts/types.js';
import type { BackpressureConfig } from '../contracts/config.js';
import type { WatermarkPolicy } from '../contracts/storage.js';

export interface BackpressureSnapshot {
  readonly pending: number;
  readonly queueBytes: number;
  readonly maxPending: number;
  readonly maxBytes: number;
}

/**
 * Pure watermark hysteresis evaluator shared by storage adapters and the pool controller.
 *
 * Semantics (F04):
 * - When mode is OPEN and pending >= highWatermark -> transitions to THROTTLED.
 * - When mode is THROTTLED and pending <= lowWatermark -> transitions back to OPEN.
 * - When pending >= maxPending or queueBytes >= maxBytes -> CLOSED (hard limit).
 */
export function evaluateAdmissionMode(
  current: AdmissionMode,
  pending: number,
  queueBytes: number,
  maxPending: number,
  maxBytes: number,
  policy?: WatermarkPolicy,
): AdmissionMode {
  if (pending >= maxPending || queueBytes >= maxBytes) {
    return 'CLOSED';
  }
  if (!policy || !policy.enforce) {
    return 'OPEN';
  }
  if (current === 'CLOSED' || current === 'THROTTLED') {
    if (pending <= policy.lowWatermark) {
      return 'OPEN';
    }
    return 'THROTTLED';
  }
  if (pending >= policy.highWatermark) {
    return 'THROTTLED';
  }
  return 'OPEN';
}

export class BackpressureController {
  private mode: AdmissionMode = 'OPEN';

  constructor(private readonly config: BackpressureConfig) {}

  get admission(): AdmissionMode {
    return this.mode;
  }

  sync(mode: AdmissionMode): { changed: boolean; previous: AdmissionMode; current: AdmissionMode } {
    const previous = this.mode;
    this.mode = mode;
    return { changed: previous !== mode, previous, current: mode };
  }

  evaluate(snapshot: BackpressureSnapshot): AdmissionMode {
    this.mode = evaluateAdmissionMode(
      this.mode,
      snapshot.pending,
      snapshot.queueBytes,
      snapshot.maxPending,
      snapshot.maxBytes,
      {
        highWatermark: this.config.highWatermark,
        lowWatermark: this.config.lowWatermark,
        enforce: this.config.strategy === 'reject',
      },
    );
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
