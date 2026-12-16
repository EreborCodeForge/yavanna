export interface Sample {
  readonly wallMs: number;
  readonly success: boolean;
}

export interface ProfileSnapshot {
  readonly samples: number;
  readonly ewmaWallMs: number;
  readonly successRate: number;
  readonly throughputPerSec: number;
}

export class WorkloadProfiler {
  private readonly profiles = new Map<
    string,
    { samples: number; ewmaWallMs: number; successes: number; windowStart: number; windowOk: number }
  >();

  private key(name: string, version: string): string {
    return `${name}@${version}`;
  }

  record(name: string, version: string, sample: Sample, now = Date.now()): void {
    const k = this.key(name, version);
    const prev = this.profiles.get(k) ?? {
      samples: 0,
      ewmaWallMs: sample.wallMs,
      successes: 0,
      windowStart: now,
      windowOk: 0,
    };
    const alpha = 0.2;
    prev.ewmaWallMs = prev.samples === 0 ? sample.wallMs : prev.ewmaWallMs * (1 - alpha) + sample.wallMs * alpha;
    prev.samples += 1;
    if (sample.success) {
      prev.successes += 1;
      prev.windowOk += 1;
    }
    if (now - prev.windowStart > 5_000) {
      prev.windowStart = now;
      prev.windowOk = sample.success ? 1 : 0;
    }
    this.profiles.set(k, prev);
  }

  snapshot(name: string, version: string, now = Date.now()): ProfileSnapshot | null {
    const prev = this.profiles.get(this.key(name, version));
    if (!prev || prev.samples === 0) return null;
    const windowSec = Math.max(0.001, (now - prev.windowStart) / 1000);
    return {
      samples: prev.samples,
      ewmaWallMs: prev.ewmaWallMs,
      successRate: prev.successes / prev.samples,
      throughputPerSec: prev.windowOk / windowSec,
    };
  }
}
