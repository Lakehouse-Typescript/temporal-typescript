import assert from 'node:assert/strict';
import { test } from 'node:test';
import { setImmediate as nextTurn } from 'node:timers/promises';
import { coalescedRun } from '../src/server/coalesced-run.js';

function recorder() {
  const finishers: Array<() => void> = [];
  return { finishers, start: (finished: () => void) => { finishers.push(finished); } };
}

test('a trigger while idle starts a run at once', () => {
  const runs = recorder();
  const trigger = coalescedRun(runs.start);
  trigger();
  assert.equal(runs.finishers.length, 1);
  runs.finishers[0]!();
  trigger();
  assert.equal(runs.finishers.length, 2);
});

test('triggers during a run start exactly one more run after it', async () => {
  const runs = recorder();
  const trigger = coalescedRun(runs.start);
  trigger();
  trigger();
  trigger();
  trigger();
  assert.equal(runs.finishers.length, 1, 'runs never overlap');
  runs.finishers[0]!();
  await nextTurn();
  assert.equal(runs.finishers.length, 2, 'the triggers during the run start one more');
  runs.finishers[1]!();
  await nextTurn();
  assert.equal(runs.finishers.length, 2, 'nothing triggered during the second run');
});

test('nothing starts once stopped', async () => {
  const runs = recorder();
  let stopped = false;
  const trigger = coalescedRun(runs.start, () => stopped);
  trigger();
  trigger();
  stopped = true;
  runs.finishers[0]!();
  await nextTurn();
  trigger();
  assert.equal(runs.finishers.length, 1);
});
