/**
 * A trigger for a background run that must not overlap itself. A trigger while no run is in progress starts one;
 * any number of triggers during a run start exactly one more right after it, since that run may have begun before
 * whatever they announced. Nothing starts once `stopped` returns true.
 */
export function coalescedRun(start: (finished: () => void) => void, stopped: () => boolean = () => false): () => void {
  let running = false;
  let triggeredDuringRun = false;
  const trigger = (): void => {
    if (stopped()) return;
    if (running) {
      triggeredDuringRun = true;
      return;
    }
    running = true;
    triggeredDuringRun = false;
    start(() => {
      running = false;
      if (triggeredDuringRun) setImmediate(trigger);
    });
  };
  return trigger;
}
