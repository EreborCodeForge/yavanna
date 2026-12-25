export interface Sample {
  readonly wallMs: number;
  readonly cpuMs?: number;
  readonly queueWaitMs?: number;
  readonly rssBytes?: number;
  readonly success: boolean;
}

export interface ProfileSnapshot {
  readonly samples: number;
  readonly ewmaWallMs: number;
  readonly ewmaCpuMs: number | null;
  readonly ewmaWaitMs: number | null;
  readonly cpuToWallRatio: number | null;
  readonly p50WallMs: number;
  readonly p95WallMs: number;
  readonly p99WallMs: number;
  readonly successRate: number;
  readonly throughputPerSec: number;
  readonly windowSamples: number;
  readonly cpuSamples: number;
}

interface InternalProfile {
  samples: number;
  successes: number;
  ewmaWallMs: number;
  ewmaCpuMs: number;
  cpuSamples: number;
  ewmaWaitMs: number;
  recentWalls: number[];
  windowStart: number;
  windowOk: number;
  windowTotal: number;
}

const MAX_RECENT_WALLS = 200;

function percentile(sorted: readonly number[], p: number): number {
  if (sorted.length === 0) return 0;
  const idx = Math.min(sorted.length - 1, Math.max(0, Math.ceil((p / 100) * sorted.length) - 1));
  return sorted[idx] ?? 0;
}

export class WorkloadProfiler {
  private readonly profiles = new Map<string, InternalProfile>();
  private globalWindowStart = 0;
  private globalWindowOk = 0;
  private globalWindowTotal = 0;
  private globalRecentWalls: number[] = [];

  private key(name: string, version: string, digest?: string, adapter?: string): string {
    return `${name}@${version}${digest ? `#${digest}` : ''}${adapter ? `:${adapter}` : ''}`;
  }

  record(
    name: string,
    version: string,
    sample: Sample,
    now = Date.now(),
    digest?: string,
    adapter?: string,
  ): void {
    const k = this.key(name, version, digest, adapter);
    const prev: InternalProfile = this.profiles.get(k) ?? {
      samples: 0,
      successes: 0,
      ewmaWallMs: sample.wallMs,
      ewmaCpuMs: 0,
      cpuSamples: 0,
      ewmaWaitMs: 0,
      recentWalls: [],
      windowStart: now,
      windowOk: 0,
      windowTotal: 0,
    };
    const alpha = 0.2;
    prev.ewmaWallMs =
      prev.samples === 0 ? sample.wallMs : prev.ewmaWallMs * (1 - alpha) + sample.wallMs * alpha;
    if (sample.cpuMs !== undefined && Number.isFinite(sample.cpuMs) && sample.cpuMs >= 0) {
      prev.ewmaCpuMs =
        prev.cpuSamples === 0 ? sample.cpuMs : prev.ewmaCpuMs * (1 - alpha) + sample.cpuMs * alpha;
      // Do not clamp cpu/wall > 1 (native/multi-thread workers can exceed 1 core).
      const waitEst = Math.max(0, sample.wallMs - sample.cpuMs);
      prev.ewmaWaitMs =
        prev.cpuSamples === 0 ? waitEst : prev.ewmaWaitMs * (1 - alpha) + waitEst * alpha;
      prev.cpuSamples += 1;
    }
    prev.samples += 1;
    prev.windowTotal += 1;
    if (sample.success) {
      prev.successes += 1;
      prev.windowOk += 1;
    }
    prev.recentWalls.push(sample.wallMs);
    if (prev.recentWalls.length > MAX_RECENT_WALLS) prev.recentWalls.shift();

    this.profiles.set(k, prev);

    // Update global measurement window
    if (this.globalWindowStart === 0) this.globalWindowStart = now;
    this.globalWindowTotal += 1;
    if (sample.success) this.globalWindowOk += 1;
    this.globalRecentWalls.push(sample.wallMs);
    if (this.globalRecentWalls.length > MAX_RECENT_WALLS) this.globalRecentWalls.shift();
  }

  /**
   * Read and optionally reset the global measurement window for accurate throughput sampling.
   */
  globalWindow(now = Date.now(), reset = false): {
    throughputPerSec: number;
    samples: number;
    successRate: number;
    p95WallMs: number;
    elapsedMs: number;
  } {
    if (this.globalWindowStart === 0) {
      this.globalWindowStart = now;
      return { throughputPerSec: 0, samples: 0, successRate: 1, p95WallMs: 0, elapsedMs: 0 };
    }
    const elapsedMs = Math.max(1, now - this.globalWindowStart);
    const throughputPerSec = this.globalWindowOk / (elapsedMs / 1000);
    const samples = this.globalWindowTotal;
    const successRate = samples > 0 ? this.globalWindowOk / samples : 1;
    const sorted = [...this.globalRecentWalls].sort((a, b) => a - b);
    const p95WallMs = percentile(sorted, 95);
    if (reset) {
      this.globalWindowStart = now;
      this.globalWindowOk = 0;
      this.globalWindowTotal = 0;
      this.globalRecentWalls = [];
    }
    return { throughputPerSec, samples, successRate, p95WallMs, elapsedMs };
  }

  snapshot(
    name: string,
    version: string,
    now = Date.now(),
    digest?: string,
    adapter?: string,
  ): ProfileSnapshot | null {
    const prev = this.profiles.get(this.key(name, version, digest, adapter));
    if (!prev || prev.samples === 0) return null;
    const windowSec = Math.max(0.001, (now - prev.windowStart) / 1000);
    const sorted = [...prev.recentWalls].sort((a, b) => a - b);
    const cpuToWallRatio =
      prev.cpuSamples > 0 && prev.ewmaWallMs > 0 ? prev.ewmaCpuMs / prev.ewmaWallMs : null;
    return {
      samples: prev.samples,
      ewmaWallMs: prev.ewmaWallMs,
      ewmaCpuMs: prev.cpuSamples > 0 ? prev.ewmaCpuMs : null,
      ewmaWaitMs: prev.cpuSamples > 0 ? prev.ewmaWaitMs : null,
      cpuToWallRatio,
      p50WallMs: percentile(sorted, 50),
      p95WallMs: percentile(sorted, 95),
      p99WallMs: percentile(sorted, 99),
      successRate: prev.successes / prev.samples,
      throughputPerSec: prev.windowOk / windowSec,
      windowSamples: prev.windowTotal,
      cpuSamples: prev.cpuSamples,
    };
  }

  allSnapshots(now = Date.now()): Record<string, ProfileSnapshot> {
    const out: Record<string, ProfileSnapshot> = {};
    for (const [k, prev] of this.profiles) {
      const windowSec = Math.max(0.001, (now - prev.windowStart) / 1000);
      const sorted = [...prev.recentWalls].sort((a, b) => a - b);
      out[k] = {
        samples: prev.samples,
        ewmaWallMs: prev.ewmaWallMs,
        ewmaCpuMs: prev.cpuSamples > 0 ? prev.ewmaCpuMs : null,
        ewmaWaitMs: prev.cpuSamples > 0 ? prev.ewmaWaitMs : null,
        cpuToWallRatio:
          prev.cpuSamples > 0 && prev.ewmaWallMs > 0 ? prev.ewmaCpuMs / prev.ewmaWallMs : null,
        p50WallMs: percentile(sorted, 50),
        p95WallMs: percentile(sorted, 95),
        p99WallMs: percentile(sorted, 99),
        successRate: prev.successes / prev.samples,
        throughputPerSec: prev.windowOk / windowSec,
        windowSamples: prev.windowTotal,
        cpuSamples: prev.cpuSamples,
      };
    }
    return out;
  }
}
