/** A process-local limit for work that holds request resources until its response completes. */
export class ConcurrencyLimiter {
  private active = 0;

  constructor(private readonly limit: number) {
    if (!Number.isSafeInteger(limit) || limit < 1) {
      throw new Error('Concurrency limit must be a positive safe integer');
    }
  }

  get activeRequests(): number {
    return this.active;
  }

  /** Reserves a slot; returns undefined when the limit is reached. */
  tryAcquire(): (() => void) | undefined {
    if (this.active >= this.limit) return undefined;
    this.active += 1;
    let released = false;
    return () => {
      if (released) return;
      released = true;
      this.active -= 1;
    };
  }
}
