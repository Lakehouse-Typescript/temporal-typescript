export interface PollDelays {
  activeMs: number;
  idleMs: number;
  maxIdleMs: number;
}

/** Back off empty polls while keeping the active processing cadence. */
export function nextPollDelayMs(previousMs: number, hasWork: boolean, delays: PollDelays): number {
  return hasWork ? delays.activeMs : Math.min(delays.maxIdleMs, Math.max(delays.idleMs, previousMs * 2));
}
