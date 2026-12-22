import assert from 'node:assert/strict';
import { test } from 'node:test';
import { nextPollDelayMs } from '../src/server/polling.js';

test('background polls back off while idle and return to the active cadence after work', () => {
  const delays = { activeMs: 10, idleMs: 100, maxIdleMs: 1_000 };
  let delay = delays.activeMs;
  const idle: number[] = [];
  for (let index = 0; index < 6; index++) {
    delay = nextPollDelayMs(delay, false, delays);
    idle.push(delay);
  }
  assert.deepEqual(idle, [100, 200, 400, 800, 1_000, 1_000]);
  assert.equal(nextPollDelayMs(delay, true, delays), 10);
  assert.equal(nextPollDelayMs(10, false, delays), 100);
});
