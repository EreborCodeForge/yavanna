export interface StorageCapabilities {
  readonly persistent: boolean;
  readonly distributed: boolean;
  readonly atomicClaim: boolean;
  readonly lease: boolean;
  readonly ackLevel: 'memory' | 'disk' | 'replica';
  readonly maxPendingJobs: number;
  readonly maxOutstandingBytes: number;
}

export interface ExecutionCapabilities {
  readonly isolation: 'process' | 'thread' | 'container' | 'remote' | 'wasm';
  readonly reusable: boolean;
  readonly hardMemoryLimit: boolean;
  readonly hardCpuLimit: boolean;
  readonly trustedCodeOnly: boolean;
}

export const MEMORY_STORAGE_CAPABILITIES: StorageCapabilities = {
  persistent: false,
  distributed: false,
  atomicClaim: true,
  lease: true,
  ackLevel: 'memory',
  maxPendingJobs: 1000,
  maxOutstandingBytes: 64 * 1024 * 1024,
};

export const PROCESS_EXECUTION_CAPABILITIES: ExecutionCapabilities = {
  isolation: 'process',
  reusable: true,
  hardMemoryLimit: false,
  hardCpuLimit: false,
  trustedCodeOnly: true,
};
