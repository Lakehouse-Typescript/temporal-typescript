/** Process state shared by the health endpoint, the background processors, and shutdown. */
export interface ServerLifecycle {
  /** Set once when shutdown starts: /healthz reports NOT_SERVING and processors stop starting new runs. */
  shuttingDown: boolean;
  /** Timer handles of every background processor; shutdown clears them first. */
  readonly processors: ReturnType<typeof setInterval>[];
  /** In-flight processor runs and metrics snapshots that shutdown waits for. */
  readonly activeBackgroundRuns: Set<Promise<unknown>>;
}

export function createServerLifecycle(): ServerLifecycle {
  return { shuttingDown: false, processors: [], activeBackgroundRuns: new Set() };
}

/** Waits until no background run is in flight, including runs that start while waiting. */
export async function waitForBackgroundRuns(lifecycle: ServerLifecycle): Promise<void> {
  while (lifecycle.activeBackgroundRuns.size > 0) {
    await Promise.allSettled([...lifecycle.activeBackgroundRuns]);
  }
}
