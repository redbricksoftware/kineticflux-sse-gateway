/**
 * What waits for the viewers in memory. All viewers of a run get the same buffer, so one that
 * waits for many of them is there once, and counts once (sse-gateway-004-04).
 */
export class WaitingEvents {
  private readonly waitingFor = new Map<Buffer, number>();
  private total = 0;

  get bytes(): number {
    return this.total;
  }

  /** Call the answer once the viewer has the chunk, or is gone. Only the first call counts. */
  hold(chunk: Buffer): () => void {
    const viewers = this.waitingFor.get(chunk) ?? 0;
    if (viewers === 0) this.total += chunk.length;
    this.waitingFor.set(chunk, viewers + 1);
    let held = true;
    return () => {
      if (!held) return;
      held = false;
      const left = (this.waitingFor.get(chunk) ?? 1) - 1;
      if (left > 0) {
        this.waitingFor.set(chunk, left);
        return;
      }
      this.waitingFor.delete(chunk);
      this.total -= chunk.length;
    };
  }
}
