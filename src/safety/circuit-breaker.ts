export type CircuitState = 'CLOSED' | 'OPEN' | 'HALF_OPEN';

export interface CircuitBreakerOptions {
  readonly failureThreshold: number;
  readonly openMs: number;
  readonly halfOpenProbes: number;
  readonly clock?: () => number;
}

export class CircuitBreaker {
  private failures = 0;
  private state: CircuitState = 'CLOSED';
  private openedAt = 0;
  private probesRemaining = 0;
  private readonly clock: () => number;

  constructor(private readonly options: CircuitBreakerOptions) {
    this.clock = options.clock ?? (() => Date.now());
  }

  get current(): CircuitState {
    this.maybeHalfOpen();
    return this.state;
  }

  allow(): boolean {
    this.maybeHalfOpen();
    if (this.state === 'OPEN') return false;
    if (this.state === 'HALF_OPEN') {
      if (this.probesRemaining <= 0) return false;
      this.probesRemaining -= 1;
      return true;
    }
    return true;
  }

  success(): void {
    this.failures = 0;
    this.state = 'CLOSED';
    this.probesRemaining = 0;
  }

  failure(): void {
    this.failures += 1;
    if (this.state === 'HALF_OPEN' || this.failures >= this.options.failureThreshold) {
      this.state = 'OPEN';
      this.openedAt = this.clock();
      this.probesRemaining = 0;
    }
  }

  private maybeHalfOpen(): void {
    if (this.state !== 'OPEN') return;
    if (this.clock() - this.openedAt < this.options.openMs) return;
    this.state = 'HALF_OPEN';
    this.probesRemaining = this.options.halfOpenProbes;
  }
}
