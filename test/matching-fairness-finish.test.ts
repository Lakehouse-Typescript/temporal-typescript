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

function serve(keys: KeyState[]): void {
  const time = matchingTaskFairnessVirtualTime(keys);
  const ranked = keys.map(state => ({ state, finish: matchingTaskFairnessFinish(time, state, true) }));
  ranked.sort((left, right) => left.finish - right.finish);
  const selected = ranked[0]!;
  selected.state.virtualFinish = selected.finish;
  selected.state.hasFairnessState = true;
  selected.state.served += 1;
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
