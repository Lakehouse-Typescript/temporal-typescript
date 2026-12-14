const repeatedFailureLogIntervalMs = 60_000;

/** Reports failed History lease refreshes without repeating the same database outage on every timer tick. */
export class HistoryShardLeaseRefreshLogger {
  private failingSince: number | undefined;
  private lastLoggedAt = 0;
  private suppressedFailures = 0;

  constructor(private readonly component: string) {}

  failure(ownerId: string, error: unknown, now = Date.now()): void {
    if (this.failingSince === undefined) {
      this.failingSince = now;
      this.lastLoggedAt = now;
      console.error(`[${this.component}] lease refresh failed for host=${ownerId}`, error);
      return;
    }
    if (now - this.lastLoggedAt >= repeatedFailureLogIntervalMs) {
      console.error(`[${this.component}] lease refresh is still failing for host=${ownerId}; ` +
        `suppressed_failures=${this.suppressedFailures}`, error);
      this.lastLoggedAt = now;
      this.suppressedFailures = 0;
      return;
    }
    this.suppressedFailures += 1;
  }

  recovered(ownerId: string, now = Date.now()): void {
    if (this.failingSince === undefined) return;
    console.info(`[${this.component}] lease refresh recovered for host=${ownerId} after ` +
      `${now - this.failingSince}ms; suppressed_failures=${this.suppressedFailures}`);
    this.failingSince = undefined;
    this.lastLoggedAt = 0;
    this.suppressedFailures = 0;
  }
}
