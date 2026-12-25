import assert from 'node:assert/strict';
import { test } from 'node:test';
import { waitForFrontend } from '../../docs/wait-for-frontend.mjs';

function probe(codes) {
  const state = { attempts: 0, closes: 0 };
  const Connection = { lazy: () => ({
    withDeadline: (_deadline, run) => run(),
    workflowService: {
      async getSystemInfo() {
        state.attempts++;
        const code = codes.shift();
        if (code) throw Object.assign(new Error('probe failed'), { code });
      },
    },
    async close() { state.closes++; },
  }) };
  return { state, Connection };
}

test('worker startup retries a transient History outage and closes its probe', async () => {
  const { state, Connection } = probe([14, 4]);
  await waitForFrontend(Connection, {});
  assert.deepEqual(state, { attempts: 3, closes: 1 });
});

test('worker startup surfaces permission errors and honors its deadline', async () => {
  const { state, Connection } = probe([7]);
  await assert.rejects(waitForFrontend(Connection, {}), { code: 7 });
  assert.deepEqual(state, { attempts: 1, closes: 1 });
  await assert.rejects(waitForFrontend(Connection, {}, 0), /deadline expired/);
  assert.deepEqual(state, { attempts: 1, closes: 2 });
});
