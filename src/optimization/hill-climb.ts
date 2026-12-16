export interface HillClimbState {
  slots: number;
  bestSlots: number;
  bestThroughput: number;
  cooldownUntil: number;
  direction: 1 | -1;
}

export interface HillClimbProposal {
  readonly slots: number;
  readonly reason: string;
}

export class HillClimber {
  private state: HillClimbState;

  constructor(
    initialSlots: number,
    private readonly minSlots: number,
    private readonly maxSlots: number,
    private readonly cooldownMs: number,
    private readonly minSamples: number,
  ) {
    this.state = {
      slots: initialSlots,
      bestSlots: initialSlots,
      bestThroughput: 0,
      cooldownUntil: 0,
      direction: 1,
    };
  }

  get slots(): number {
    return this.state.slots;
  }

  propose(input: {
    now: number;
    throughput: number;
    samples: number;
    backlog: number;
    safetyOk: boolean;
  }): HillClimbProposal | null {
    if (!input.safetyOk) return null;
    if (input.backlog <= 0) return null;
    if (input.samples < this.minSamples) return null;
    if (input.now < this.state.cooldownUntil) return null;

    const improved = input.throughput > this.state.bestThroughput * 1.05;
    if (improved) {
      this.state.bestThroughput = input.throughput;
      this.state.bestSlots = this.state.slots;
      const next = Math.min(this.maxSlots, Math.max(this.minSlots, this.state.slots + this.state.direction));
      if (next === this.state.slots) return null;
      this.state.slots = next;
      this.state.cooldownUntil = input.now + this.cooldownMs;
      return { slots: next, reason: 'hill_climb_explore' };
    }

    // Rollback to best and reverse direction
    this.state.slots = this.state.bestSlots;
    this.state.direction = this.state.direction === 1 ? -1 : 1;
    const next = Math.min(this.maxSlots, Math.max(this.minSlots, this.state.slots + this.state.direction));
    this.state.slots = next;
    this.state.cooldownUntil = input.now + this.cooldownMs;
    return { slots: next, reason: 'hill_climb_rollback_explore' };
  }

  vetoTo(slots: number, now: number): void {
    this.state.slots = Math.min(this.maxSlots, Math.max(this.minSlots, slots));
    this.state.cooldownUntil = now + this.cooldownMs;
  }
}
