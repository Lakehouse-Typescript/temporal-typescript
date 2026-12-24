import assert from 'node:assert/strict';
import { test } from 'node:test';
import { matchingTaskFairnessFinish, matchingTaskFairnessVirtualTime } from '../src/matching/matching-task-store.js';

interface KeyState {
  weight: number;
  hasFairnessState: boolean;
  virtualFinish: number;
  initialVirtualFinishOffset: number;
  served: number;
}

function key(weight: number): KeyState {
  return { weight, hasFairnessState: false, virtualFinish: 0, initialVirtualFinishOffset: 0, served: 0 };
}

/** Serves one of the keys and returns the virtual time the stores keep for the next turn. */
function serve(keys: KeyState[], storedVirtualTime = 0): number {
  const time = matchingTaskFairnessVirtualTime(keys, storedVirtualTime);
  const ranked = keys.map(state => ({ state, finish: matchingTaskFairnessFinish(time, state) }));
  ranked.sort((left, right) => left.finish - right.finish);
  const selected = ranked[0]!;
  selected.state.virtualFinish = selected.finish;
  selected.state.hasFairnessState = true;
  selected.state.served += 1;
  return selected.finish;
}

test('continuous keys converge to their configured weights', () => {
  const keys = [key(1), key(2), key(4)];
  for (let index = 0; index < 7_000; index += 1) serve(keys);
  assert.deepEqual(keys.map(state => state.served), [1_000, 2_000, 4_000]);
});

test('a new key joins an established round without a catch-up burst', () => {
  const existing = key(1);
  for (let index = 0; index < 1_000; index += 1) serve([existing]);
  const newcomer = key(1);
  for (let index = 0; index < 100; index += 1) serve([existing, newcomer]);
  assert.ok(Math.abs(existing.served - 1_000 - newcomer.served) <= 2);
});

test('continuous keys keep their weights with a stored virtual time, seen by every turn or not', () => {
  const [light, heavy] = [key(1), key(4)];
  let time = 0;
  for (let index = 0; index < 5_000; index += 1) time = serve([light, heavy], time);
  assert.deepEqual([light.served, heavy.served], [1_000, 4_000]);

  // Turns that only offer other keys move the virtual time on; they must not push the light key back forever.
  const [rare, common] = [key(0.1), key(1)];
  time = 0;
  for (let index = 0; index < 1_000; index += 1) {
    time = serve([rare, common], time);
    time = serve([common], time);
  }
  assert.ok(rare.served >= 150, `the light key was served ${rare.served} of 2000 turns`);
});

test('a key that returns after an idle spell shares the queue instead of catching up', () => {
  const [busy, idle] = [key(1), key(1)];
  let time = serve([busy, idle], serve([busy, idle]));
  for (let index = 0; index < 1_000; index += 1) time = serve([busy], time);
  const before = busy.served;
  for (let index = 0; index < 100; index += 1) time = serve([busy, idle], time);
  assert.ok(busy.served - before >= 49, `the busy key got ${busy.served - before} of 100 turns`);
});
