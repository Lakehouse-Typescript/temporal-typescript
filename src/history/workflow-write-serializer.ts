/**
 * Serializes, within one History process, the read-modify-write cycles that change one workflow's History.
 *
 * Every such cycle reads the run and its History, builds events, and appends them only if the run's next event ID is
 * still the one it read (`WorkflowHistoryConflictError` otherwise). Concurrent cycles on one workflow therefore retry
 * each other's conflicts, and under a burst of signals they can exhaust their retries: signals fail with ABORTED and a
 * workflow task completion fails, leaving the workflow idle until the task times out. A History shard is owned by
 * one process, so serializing the cycles here removes those conflicts for every request routed to the owner; the
 * fencing in the store still decides between processes during a shard handoff.
 *
 * Signals, cancel requests, terminations, workflow task completions, activity outcomes and heartbeats, and timer and
 * timeout processing use it. Update admission also serializes its short state change with workflow task completion;
 * the Update RPC releases the serializer before waiting for a workflow task. Task starts cannot (the store picks the
 * task, and so the workflow, inside its transaction), nor can child, parent and external-workflow tasks, which act on
 * a second workflow. Those still rely on the store's conflict check and their own retries. No user of the serializer
 * calls an operation on another workflow while it holds its own, so two workflows never wait on each other.
 *
 * `run` is re-entrant within one async call chain, so a cycle that calls another operation on the same workflow does
 * not wait for itself. Work started inside `run` and left running after it returns stays marked as holding the
 * workflow; such work must not change the workflow's History.
 */
import { AsyncLocalStorage } from 'node:async_hooks';

export interface WorkflowWriteTarget {
  namespaceId: string;
  workflowId: string;
}

export class WorkflowWriteSerializer {
  private readonly tails = new Map<string, Promise<void>>();
  private readonly held = new AsyncLocalStorage<ReadonlySet<string>>();

  /** Runs `work` after every earlier `run` for the same workflow has finished, and before any later one starts. */
  async run<T>(target: WorkflowWriteTarget, work: () => Promise<T>): Promise<T> {
    const key = `${target.namespaceId}\u0000${target.workflowId}`;
    const held = this.held.getStore();
    if (held?.has(key)) return work();
    const previous = this.tails.get(key);
    let release!: () => void;
    const finished = new Promise<void>(resolve => { release = resolve; });
    const tail = previous ? previous.then(() => finished) : finished;
    this.tails.set(key, tail);
    try {
      if (previous) await previous;
      return await this.held.run(new Set([...(held ?? []), key]), work);
    } finally {
      release();
      if (this.tails.get(key) === tail) this.tails.delete(key);
    }
  }

  /** The number of workflows with a cycle running or waiting; zero when idle. */
  get activeWorkflows(): number {
    return this.tails.size;
  }
}
