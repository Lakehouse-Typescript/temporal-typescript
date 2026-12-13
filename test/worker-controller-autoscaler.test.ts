import assert from 'node:assert/strict';
import { test } from 'node:test';
import {
  RateBasedWorkerScalingAlgorithm,
  type WorkerScalingStatus,
} from '../src/worker-controller/providers.js';

interface Load {
  backlogCount: number;
  tasksAddRate: number;
  tasksDispatchRate: number;
  arrival: boolean;
}

/** Drives the scaler the way the Worker Controller does: one reconcile per tick, carrying status forward. */
class Simulation {
  readonly scaler = new RateBasedWorkerScalingAlgorithm();
  readonly config = {};
  status: WorkerScalingStatus = {};
  workers = 0;
  now = 1_000_000;
  arrivalRevision = 0;
  lastArrivalAt: number | undefined;
  peak = 0;

  run(durationMs: number, stepMs: number, load: (now: number) => Load): void {
    const end = this.now + durationMs;
    for (; this.now < end; this.now += stepMs) {
      const current = load(this.now);
      if (current.arrival) {
        this.arrivalRevision += 1;
        this.lastArrivalAt = this.now;
      }
      const decision = this.scaler.reconcileWorkerSet(this.config, {
        backlogCount: current.backlogCount,
        backlogAgeMs: 0,
        tasksAddRate: current.tasksAddRate,
        tasksDispatchRate: current.tasksDispatchRate,
        now: this.now,
        currentWorkerCount: this.workers,
        hasMetrics: true,
        ...(this.lastArrivalAt === undefined ? {} : { lastTaskArrivalAt: this.lastArrivalAt }),
        ...(this.arrivalRevision > 0 ? { lastTaskArrivalRevision: this.arrivalRevision } : {}),
        status: this.status,
      });
      this.status = decision.status;
      this.workers = decision.desiredWorkerCount;
      this.peak = Math.max(this.peak, this.workers);
    }
  }
}

const trickle = (): Load => ({ backlogCount: 0, tasksAddRate: 0.2, tasksDispatchRate: 0.2, arrival: true });
const burst = (): Load => ({ backlogCount: 800, tasksAddRate: 40, tasksDispatchRate: 8, arrival: true });
const idle = (): Load => ({ backlogCount: 0, tasksAddRate: 0, tasksDispatchRate: 0, arrival: false });

test('a steady trickle of tasks keeps the worker set small instead of ratcheting to max_count', () => {
  const simulation = new Simulation();
  // One task every 5 seconds for 30 minutes, each promptly picked up by an idle worker.
  simulation.run(30 * 60_000, 5_000, trickle);
  assert.equal(simulation.workers, 1);
  assert.ok(simulation.peak <= 2, `peak ${simulation.peak} workers for a trickle`);
});

test('a burst with a material backlog scales up quickly within the cooldown and step limits', () => {
  const simulation = new Simulation();
  simulation.run(2_000, 1_000, trickle);
  assert.equal(simulation.workers, 1);
  simulation.run(20_000, 1_000, burst);
  assert.ok(simulation.workers >= 16, `scaled to ${simulation.workers} workers for a burst`);
  assert.ok(simulation.workers <= 30);
});

test('surplus workers are released under light steady load and all workers when idle', () => {
  const simulation = new Simulation();
  simulation.run(30_000, 1_000, burst);
  const afterBurst = simulation.workers;
  assert.ok(afterBurst >= 16);

  // Load drops to a trickle: tasks keep arriving, so the quiet period never elapses, yet workers go away.
  simulation.run(30 * 60_000, 5_000, trickle);
  assert.ok(simulation.workers <= 2, `still ${simulation.workers} workers under light load`);
  assert.ok(simulation.workers >= 1, 'a worker is kept while tasks keep arriving');

  simulation.run(10 * 60_000, 10_000, idle);
  assert.equal(simulation.workers, 0);
});

test('the first arrival on an empty worker set starts a worker immediately', () => {
  const simulation = new Simulation();
  simulation.run(1_000, 1_000, () => ({ backlogCount: 1, tasksAddRate: 0, tasksDispatchRate: 0, arrival: true }));
  assert.equal(simulation.workers, 1);
});
