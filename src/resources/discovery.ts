import { availableParallelism, cpus, freemem, totalmem } from 'node:os';
import fs from 'node:fs/promises';

export interface InfraSnapshot {
  readonly logicalCpus: number;
  readonly availableParallelism: number;
  readonly cpuQuotaCores: number | null;
  readonly effectiveCores: number;
  readonly totalMemoryBytes: number;
  readonly freeMemoryBytes: number;
  readonly memoryLimitBytes: number | null;
  readonly platform: NodeJS.Platform;
  readonly capabilities: {
    readonly cgroup: boolean;
    readonly affinity: boolean;
  };
}

async function readCgroupCpuQuota(): Promise<number | null> {
  try {
    // cgroup v2
    const max = await fs.readFile('/sys/fs/cgroup/cpu.max', 'utf8').catch(() => null);
    if (max) {
      const [quotaRaw, periodRaw] = max.trim().split(/\s+/);
      if (quotaRaw && quotaRaw !== 'max' && periodRaw) {
        const quota = Number(quotaRaw);
        const period = Number(periodRaw);
        if (quota > 0 && period > 0) return quota / period;
      }
    }
    // cgroup v1
    const quota = Number(
      await fs.readFile('/sys/fs/cgroup/cpu/cpu.cfs_quota_us', 'utf8').catch(() => '-1'),
    );
    const period = Number(
      await fs.readFile('/sys/fs/cgroup/cpu/cpu.cfs_period_us', 'utf8').catch(() => '100000'),
    );
    if (quota > 0 && period > 0) return quota / period;
  } catch {
    // best-effort
  }
  return null;
}

async function readCgroupMemoryLimit(): Promise<number | null> {
  try {
    const v2 = await fs.readFile('/sys/fs/cgroup/memory.max', 'utf8').catch(() => null);
    if (v2 && v2.trim() !== 'max') {
      const n = Number(v2.trim());
      if (Number.isFinite(n) && n > 0) return n;
    }
    const v1 = await fs
      .readFile('/sys/fs/cgroup/memory/memory.limit_in_bytes', 'utf8')
      .catch(() => null);
    if (v1) {
      const n = Number(v1.trim());
      // Ignore absurdly large "unlimited" values
      if (Number.isFinite(n) && n > 0 && n < Number.MAX_SAFE_INTEGER / 2) return n;
    }
  } catch {
    // best-effort
  }
  return null;
}

export async function discoverInfrastructure(): Promise<InfraSnapshot> {
  const logicalCpus = cpus().length || 1;
  const parallelism = availableParallelism();
  const cpuQuotaCores = await readCgroupCpuQuota();
  const memoryLimitBytes = await readCgroupMemoryLimit();
  const effectiveCores = Math.max(
    0.1,
    Math.min(parallelism, cpuQuotaCores ?? parallelism),
  );

  return {
    logicalCpus,
    availableParallelism: parallelism,
    cpuQuotaCores,
    effectiveCores,
    totalMemoryBytes: totalmem(),
    freeMemoryBytes: freemem(),
    memoryLimitBytes,
    platform: process.platform,
    capabilities: {
      cgroup: cpuQuotaCores !== null || memoryLimitBytes !== null,
      affinity: false,
    },
  };
}
