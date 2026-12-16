/**
 * Weighted round-robin / aging fairness across worker definitions.
 * Prevents a single definition from monopolizing claim opportunities.
 */
export class FairnessScheduler {
  private readonly lastServed = new Map<string, number>();
  private cursor = 0;

  key(name: string, version: string, digest: string): string {
    return `${name}@${version}#${digest.slice(0, 12)}`;
  }

  /**
   * Order candidate groups by least-recently-served, with aging boost.
   */
  order<T extends { name: string; version: string; digest: string }>(
    groups: readonly T[],
    now: number,
  ): T[] {
    if (groups.length <= 1) return [...groups];
    const scored = groups.map((g, index) => {
      const k = this.key(g.name, g.version, g.digest);
      const last = this.lastServed.get(k) ?? 0;
      const age = now - last;
      return { g, score: age, index };
    });
    scored.sort((a, b) => {
      if (b.score !== a.score) return b.score - a.score;
      return a.index - b.index;
    });
    // Rotate starting point slightly to avoid permanent ties.
    this.cursor = (this.cursor + 1) % groups.length;
    return scored.map((s) => s.g);
  }

  markServed(name: string, version: string, digest: string, now: number): void {
    this.lastServed.set(this.key(name, version, digest), now);
  }
}
