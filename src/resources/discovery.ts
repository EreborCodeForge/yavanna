import { availableParallelism, cpus, freemem, totalmem } from 'node:os';
import fs from 'node:fs/promises';
import path from 'node:path';

export type MetricQuality = 'measured' | 'estimated' | 'unknown';
export type CgroupVersion = 'v2' | 'v1' | 'hybrid' | 'unknown';

export interface InfraSnapshot {
  readonly logicalCpus: number;
  readonly availableParallelism: number;
  readonly cpuQuotaCores: number | null;
  readonly effectiveCores: number;
  readonly effectiveCpuCapacity: number;
  readonly eligibleLogicalCpus: number;
  readonly affinityMask: string | null;
  readonly cpusetMask: string | null;
  readonly totalMemoryBytes: number;
  readonly freeMemoryBytes: number;
  readonly memoryLimitBytes: number | null;
  readonly memoryCurrentBytes: number | null;
  readonly pidsMax: number | null;
  readonly cpuPressureSomeAvg10?: number | null;
  readonly cpuThrottledPeriods?: number | null;
  readonly cpuThrottledUsec?: number | null;
  readonly cgroupVersion: CgroupVersion;
  readonly timestamp: number;
  readonly quality: MetricQuality;
  readonly sources: {
    readonly affinity: string;
    readonly cgroup: string;
    readonly memory: string;
  };
  readonly platform: NodeJS.Platform;
  readonly capabilities: {
    readonly cgroup: boolean;
    readonly affinity: boolean;
  };
}

/**
 * Parse Linux PSI `/proc/pressure/cpu` `some avg10=<float>` value.
 */
export function parsePsiAvg10(raw: string): number | null {
  const m = raw.match(/some\s+[^\n]*?avg10=([0-9]+(?:\.[0-9]+)?)/);
  if (!m?.[1]) return null;
  const val = Number(m[1]);
  return Number.isFinite(val) && val >= 0 ? val : null;
}

/**
 * Parse Linux cgroup v2 `cpu.stat` throttling counters.
 */
export function parseCgroupV2CpuStat(raw: string): {
  throttledPeriods: number | null;
  throttledUsec: number | null;
} {
  let throttledPeriods: number | null = null;
  let throttledUsec: number | null = null;
  for (const line of raw.split('\n')) {
    const trimmed = line.trim();
    if (trimmed.startsWith('nr_throttled ')) {
      const n = Number(trimmed.slice('nr_throttled '.length).trim());
      if (Number.isFinite(n) && n >= 0) throttledPeriods = n;
    } else if (trimmed.startsWith('throttled_usec ')) {
      const n = Number(trimmed.slice('throttled_usec '.length).trim());
      if (Number.isFinite(n) && n >= 0) throttledUsec = n;
    }
  }
  return { throttledPeriods, throttledUsec };
}

/**
 * Parse a Linux CPU list string (e.g. "0", "0-3", "0,2,4-5") into a sorted deduplicated array of CPU IDs.
 */
export function parseCpuList(raw: string): number[] | null {
  const trimmed = raw.trim();
  if (!trimmed) return null;
  const set = new Set<number>();
  for (const part of trimmed.split(',')) {
    const seg = part.trim();
    if (!seg) continue;
    if (seg.includes('-')) {
      const [aRaw, bRaw] = seg.split('-');
      const a = Number(aRaw);
      const b = Number(bRaw);
      if (!Number.isInteger(a) || !Number.isInteger(b) || a < 0 || b < a || b > 100_000) {
        return null;
      }
      for (let i = a; i <= b; i += 1) set.add(i);
    } else {
      const n = Number(seg);
      if (!Number.isInteger(n) || n < 0 || n > 100_000) return null;
      set.add(n);
    }
  }
  if (set.size === 0) return null;
  return [...set].sort((a, b) => a - b);
}

export function intersectCpuLists(a: readonly number[], b: readonly number[]): number[] {
  const setB = new Set(b);
  return a.filter((id) => setB.has(id));
}

export interface CgroupEntries {
  readonly v2Path: string | null;
  readonly v1Controllers: Record<string, string>;
}

/**
 * Parse /proc/self/cgroup content.
 */
export function parseCgroupFile(content: string): CgroupEntries {
  let v2Path: string | null = null;
  const v1Controllers: Record<string, string> = {};
  for (const line of content.split('\n')) {
    const trimmed = line.trim();
    if (!trimmed) continue;
    const firstColon = trimmed.indexOf(':');
    const secondColon = trimmed.indexOf(':', firstColon + 1);
    if (firstColon < 0 || secondColon < 0) continue;
    const id = trimmed.slice(0, firstColon);
    const controllers = trimmed.slice(firstColon + 1, secondColon);
    const cgPath = trimmed.slice(secondColon + 1) || '/';
    if (id === '0' && controllers === '') {
      v2Path = cgPath;
    } else if (controllers) {
      for (const ctrl of controllers.split(',')) {
        v1Controllers[ctrl] = cgPath;
      }
    }
  }
  return { v2Path, v1Controllers };
}

export interface CgroupMounts {
  readonly v2Mount: string | null;
  readonly v1Mounts: Record<string, string>;
}

/**
 * Parse /proc/self/mountinfo to discover cgroup v2 and v1 mount points without assuming fixed paths.
 */
export function parseMountinfo(content: string): CgroupMounts {
  let v2Mount: string | null = null;
  const v1Mounts: Record<string, string> = {};
  for (const line of content.split('\n')) {
    const trimmed = line.trim();
    if (!trimmed) continue;
    const sepIdx = trimmed.indexOf(' - ');
    if (sepIdx < 0) continue;
    const left = trimmed.slice(0, sepIdx).split(' ');
    const right = trimmed.slice(sepIdx + 3).split(' ');
    const mountPoint = left[4];
    const fsType = right[0];
    const superOpts = right[2] ?? '';
    if (!mountPoint || !fsType) continue;
    if (fsType === 'cgroup2' && !v2Mount) {
      v2Mount = mountPoint;
    } else if (fsType === 'cgroup') {
      for (const opt of superOpts.split(',')) {
        if (['cpu', 'cpuacct', 'cpuset', 'memory', 'pids'].includes(opt)) {
          v1Mounts[opt] = mountPoint;
        }
      }
    }
  }
  return { v2Mount, v1Mounts };
}

/**
 * Parse /proc/self/status for Cpus_allowed_list.
 */
export function parseProcStatusAffinity(content: string): string | null {
  for (const line of content.split('\n')) {
    if (line.startsWith('Cpus_allowed_list:')) {
      const value = line.slice('Cpus_allowed_list:'.length).trim();
      return value || null;
    }
  }
  return null;
}

export function parseCgroupV2CpuMax(content: string): number | null {
  const [quotaRaw, periodRaw] = content.trim().split(/\s+/);
  if (!quotaRaw || quotaRaw === 'max' || !periodRaw) return null;
  const quota = Number(quotaRaw);
  const period = Number(periodRaw);
  if (!Number.isFinite(quota) || !Number.isFinite(period) || quota <= 0 || period <= 0) {
    return null;
  }
  return quota / period;
}

export function parseCgroupPositiveLimit(content: string, maxReasonable?: number): number | null {
  const trimmed = content.trim();
  if (!trimmed || trimmed === 'max') return null;
  const n = Number(trimmed);
  if (!Number.isFinite(n) || n <= 0) return null;
  if (maxReasonable !== undefined && n >= maxReasonable) return null;
  return n;
}

/**
 * Return ancestor directories from `mountPoint/relPath` up to `mountPoint` (inclusive).
 */
export function cgroupAncestorDirs(mountPoint: string, relPath: string): string[] {
  const normalizedRel = path.posix.normalize('/' + relPath);
  const dirs: string[] = [];
  let cur = normalizedRel;
  while (true) {
    dirs.push(cur === '/' ? mountPoint : path.posix.join(mountPoint, cur));
    if (cur === '/') break;
    const parent = path.posix.dirname(cur);
    if (parent === cur) break;
    cur = parent;
  }
  return dirs;
}

export interface DiscoveryFs {
  readFile(filePath: string): Promise<string | null>;
}

const defaultFs: DiscoveryFs = {
  async readFile(filePath: string): Promise<string | null> {
    try {
      return await fs.readFile(filePath, 'utf8');
    } catch {
      return null;
    }
  },
};

export interface DiscoveryOptions {
  readonly fs?: DiscoveryFs;
  readonly platform?: NodeJS.Platform;
  readonly logicalCpus?: number;
  readonly availableParallelism?: number;
  readonly totalMemoryBytes?: number;
  readonly freeMemoryBytes?: number;
  readonly now?: number;
}

function minNullable(a: number | null, b: number | null): number | null {
  if (a === null) return b;
  if (b === null) return a;
  return Math.min(a, b);
}

export async function discoverInfrastructure(
  options: DiscoveryOptions = {},
): Promise<InfraSnapshot> {
  const rfs = options.fs ?? defaultFs;
  const platform = options.platform ?? process.platform;
  const logicalCpus = options.logicalCpus ?? (cpus().length || 1);
  const parallelism = options.availableParallelism ?? availableParallelism();
  const totalMemoryBytes = options.totalMemoryBytes ?? totalmem();
  const freeMemoryBytes = options.freeMemoryBytes ?? freemem();
  const timestamp = options.now ?? Date.now();

  let affinityMask: string | null = null;
  let affinityCpus: number[] | null = null;
  let cpusetMask: string | null = null;
  let cpusetCpus: number[] | null = null;
  let cpuQuotaCores: number | null = null;
  let memoryLimitBytes: number | null = null;
  let memoryCurrentBytes: number | null = null;
  let pidsMax: number | null = null;
  let cgroupVersion: CgroupVersion = 'unknown';
  let cgroupSource = 'none';
  let affinitySource = 'os.availableParallelism';
  let memorySource = 'os.totalmem';

  const UNLIMITED_MEM_THRESHOLD = Number.MAX_SAFE_INTEGER / 2;

  let cpuPressureSomeAvg10: number | null = null;
  let cpuThrottledPeriods: number | null = null;
  let cpuThrottledUsec: number | null = null;

  if (platform === 'linux') {
    const [statusRaw, psiRaw] = await Promise.all([
      rfs.readFile('/proc/self/status'),
      rfs.readFile('/proc/pressure/cpu'),
    ]);
    if (psiRaw) {
      cpuPressureSomeAvg10 = parsePsiAvg10(psiRaw);
    }
    if (statusRaw) {
      const mask = parseProcStatusAffinity(statusRaw);
      if (mask) {
        const parsed = parseCpuList(mask);
        if (parsed && parsed.length > 0) {
          affinityMask = mask;
          affinityCpus = parsed;
          affinitySource = '/proc/self/status:Cpus_allowed_list';
        }
      }
    }

    const [cgRaw, mountRaw] = await Promise.all([
      rfs.readFile('/proc/self/cgroup'),
      rfs.readFile('/proc/self/mountinfo'),
    ]);
    const entries = cgRaw ? parseCgroupFile(cgRaw) : { v2Path: null, v1Controllers: {} };
    const mounts = mountRaw ? parseMountinfo(mountRaw) : { v2Mount: null, v1Mounts: {} };

    const hasV2 = entries.v2Path !== null && mounts.v2Mount !== null;
    const hasV1 = Object.keys(entries.v1Controllers).length > 0;
    if (hasV2 && hasV1) cgroupVersion = 'hybrid';
    else if (hasV2) cgroupVersion = 'v2';
    else if (hasV1) cgroupVersion = 'v1';

    if (hasV2 && mounts.v2Mount && entries.v2Path) {
      cgroupSource = `cgroup2:${mounts.v2Mount}${entries.v2Path}`;
      const dirs = cgroupAncestorDirs(mounts.v2Mount, entries.v2Path);
      const leafDir = dirs[0];
      if (leafDir) {
        const cpuStatRaw = await rfs.readFile(path.posix.join(leafDir, 'cpu.stat'));
        if (cpuStatRaw) {
          const parsed = parseCgroupV2CpuStat(cpuStatRaw);
          cpuThrottledPeriods = parsed.throttledPeriods;
          cpuThrottledUsec = parsed.throttledUsec;
        }
      }
      for (const dir of dirs) {
        const cpuMaxRaw = await rfs.readFile(path.posix.join(dir, 'cpu.max'));
        if (cpuMaxRaw) {
          cpuQuotaCores = minNullable(cpuQuotaCores, parseCgroupV2CpuMax(cpuMaxRaw));
        }
        const memMaxRaw = await rfs.readFile(path.posix.join(dir, 'memory.max'));
        if (memMaxRaw) {
          const parsedMem = parseCgroupPositiveLimit(memMaxRaw, UNLIMITED_MEM_THRESHOLD);
          if (parsedMem !== null) {
            memoryLimitBytes = minNullable(memoryLimitBytes, parsedMem);
            memorySource = 'cgroup2:memory.max';
          }
        }
        if (memoryCurrentBytes === null) {
          const memCurRaw = await rfs.readFile(path.posix.join(dir, 'memory.current'));
          if (memCurRaw) {
            memoryCurrentBytes = parseCgroupPositiveLimit(memCurRaw, UNLIMITED_MEM_THRESHOLD);
          }
        }
        const pidsRaw = await rfs.readFile(path.posix.join(dir, 'pids.max'));
        if (pidsRaw) {
          pidsMax = minNullable(pidsMax, parseCgroupPositiveLimit(pidsRaw, 10_000_000));
        }
        const cpusetRaw =
          (await rfs.readFile(path.posix.join(dir, 'cpuset.cpus.effective'))) ??
          (await rfs.readFile(path.posix.join(dir, 'cpuset.cpus')));
        if (cpusetRaw) {
          const parsedSet = parseCpuList(cpusetRaw);
          if (parsedSet && parsedSet.length > 0) {
            cpusetMask = cpusetMask ?? cpusetRaw.trim();
            cpusetCpus = cpusetCpus ? intersectCpuLists(cpusetCpus, parsedSet) : parsedSet;
          }
        }
      }
    }

    // cgroup v1 fallback / hybrid intersection
    if (hasV1) {
      const cpuCtrlPath = entries.v1Controllers['cpu'];
      const cpuMount = mounts.v1Mounts['cpu'] ?? '/sys/fs/cgroup/cpu';
      if (cpuCtrlPath) {
        cgroupSource = cgroupSource === 'none' ? `cgroup1:${cpuMount}${cpuCtrlPath}` : cgroupSource;
        for (const dir of cgroupAncestorDirs(cpuMount, cpuCtrlPath)) {
          const qRaw = await rfs.readFile(path.posix.join(dir, 'cpu.cfs_quota_us'));
          const pRaw = await rfs.readFile(path.posix.join(dir, 'cpu.cfs_period_us'));
          if (qRaw && pRaw) {
            const q = Number(qRaw.trim());
            const p = Number(pRaw.trim());
            if (Number.isFinite(q) && Number.isFinite(p) && q > 0 && p > 0) {
              cpuQuotaCores = minNullable(cpuQuotaCores, q / p);
            }
          }
        }
      }
      const memCtrlPath = entries.v1Controllers['memory'];
      const memMount = mounts.v1Mounts['memory'] ?? '/sys/fs/cgroup/memory';
      if (memCtrlPath) {
        for (const dir of cgroupAncestorDirs(memMount, memCtrlPath)) {
          const mRaw = await rfs.readFile(path.posix.join(dir, 'memory.limit_in_bytes'));
          if (mRaw) {
            const parsedMem = parseCgroupPositiveLimit(mRaw, UNLIMITED_MEM_THRESHOLD);
            if (parsedMem !== null && parsedMem < totalMemoryBytes * 4) {
              memoryLimitBytes = minNullable(memoryLimitBytes, parsedMem);
              memorySource = 'cgroup1:memory.limit_in_bytes';
            }
          }
        }
      }
      const pidsCtrlPath = entries.v1Controllers['pids'];
      const pidsMount = mounts.v1Mounts['pids'] ?? '/sys/fs/cgroup/pids';
      if (pidsCtrlPath) {
        for (const dir of cgroupAncestorDirs(pidsMount, pidsCtrlPath)) {
          const pRaw = await rfs.readFile(path.posix.join(dir, 'pids.max'));
          if (pRaw) {
            pidsMax = minNullable(pidsMax, parseCgroupPositiveLimit(pRaw, 10_000_000));
          }
        }
      }
      const cpusetCtrlPath = entries.v1Controllers['cpuset'];
      const cpusetMount = mounts.v1Mounts['cpuset'] ?? '/sys/fs/cgroup/cpuset';
      if (cpusetCtrlPath) {
        for (const dir of cgroupAncestorDirs(cpusetMount, cpusetCtrlPath)) {
          const csRaw = await rfs.readFile(path.posix.join(dir, 'cpuset.cpus'));
          if (csRaw) {
            const parsedSet = parseCpuList(csRaw);
            if (parsedSet && parsedSet.length > 0) {
              cpusetMask = cpusetMask ?? csRaw.trim();
              cpusetCpus = cpusetCpus ? intersectCpuLists(cpusetCpus, parsedSet) : parsedSet;
            }
          }
        }
      }
    }

    // Legacy direct fallback if /proc/self/mountinfo was not readable
    if (cgroupVersion === 'unknown') {
      const directCpu = await rfs.readFile('/sys/fs/cgroup/cpu.max');
      if (directCpu) {
        cpuQuotaCores = parseCgroupV2CpuMax(directCpu);
        cgroupVersion = 'v2';
        cgroupSource = 'cgroup2:/sys/fs/cgroup';
      }
      const directMem = await rfs.readFile('/sys/fs/cgroup/memory.max');
      if (directMem) {
        const parsedMem = parseCgroupPositiveLimit(directMem, UNLIMITED_MEM_THRESHOLD);
        if (parsedMem !== null) {
          memoryLimitBytes = parsedMem;
          memorySource = 'cgroup2:/sys/fs/cgroup/memory.max';
        }
      }
    }
  }

  // Combine affinity and cpuset via intersection
  let eligibleCpus: number[] | null = null;
  if (affinityCpus && cpusetCpus) {
    const inter = intersectCpuLists(affinityCpus, cpusetCpus);
    eligibleCpus = inter.length > 0 ? inter : affinityCpus;
  } else {
    eligibleCpus = affinityCpus ?? cpusetCpus;
  }
  const eligibleLogicalCpus = eligibleCpus
    ? eligibleCpus.length
    : Math.max(1, Math.min(logicalCpus, parallelism));

  const effectiveCpuCapacity = Math.max(
    0.1,
    Math.min(eligibleLogicalCpus, cpuQuotaCores ?? eligibleLogicalCpus),
  );

  const hasCgroup =
    cgroupVersion !== 'unknown' || cpuQuotaCores !== null || memoryLimitBytes !== null;
  const hasAffinity = affinityMask !== null;
  const quality: MetricQuality =
    platform === 'linux' && (hasAffinity || hasCgroup) ? 'measured' : 'unknown';

  return {
    logicalCpus,
    availableParallelism: parallelism,
    cpuQuotaCores,
    effectiveCores: effectiveCpuCapacity,
    effectiveCpuCapacity,
    eligibleLogicalCpus,
    affinityMask,
    cpusetMask,
    totalMemoryBytes,
    freeMemoryBytes,
    memoryLimitBytes,
    memoryCurrentBytes,
    pidsMax,
    cpuPressureSomeAvg10,
    cpuThrottledPeriods,
    cpuThrottledUsec,
    cgroupVersion,
    timestamp,
    quality,
    sources: {
      affinity: affinitySource,
      cgroup: cgroupSource,
      memory: memorySource,
    },
    platform,
    capabilities: {
      cgroup: hasCgroup,
      affinity: hasAffinity,
    },
  };
}
