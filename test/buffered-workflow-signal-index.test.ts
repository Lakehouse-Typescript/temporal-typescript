import assert from 'node:assert/strict';
import { test } from 'node:test';
import { BufferedWorkflowSignalIndex } from '../src/history/buffered-workflow-signal-index.js';
import { EventType, historyEvent } from '../src/history/events.js';

const key = { namespaceId: 'ns', workflowId: 'workflow', runId: 'run' };

function signal(requestId: string): Uint8Array {
  return historyEvent(0, EventType.EVENT_TYPE_WORKFLOW_EXECUTION_SIGNALED,
    'workflowExecutionSignaledEventAttributes', { signalName: 'signal', requestId });
}

test('buffered signal lookups read only the new tail and discard old branches', async () => {
  let events = Array.from({ length: 600 }, (_, index) => signal(`signal-${index}`));
  let version: string | undefined = 'branch:1';
  const cursors: number[] = [];
  const index = new BufferedWorkflowSignalIndex({
    listBufferedWorkflowEvents: async () => events,
    getBufferedWorkflowEventsReadVersion: async () => version,
    listBufferedWorkflowEventsPage: async (_key, after, limit) => {
      cursors.push(after);
      return events.slice(after, after + limit).map((eventData, offset) => ({ sequenceId: after + offset + 1, eventData }));
    },
  });
  assert.deepEqual(await index.lookup(key, 'signal-5'), { found: true });
  assert.deepEqual(cursors.splice(0), [0]);
  assert.deepEqual(await index.lookup(key, 'missing'), { found: false, count: 600 });
  assert.deepEqual(cursors.splice(0), [256, 512]);
  events = [...events, signal('new')];
  assert.equal((await index.lookup(key, 'new')).found, true);
  assert.deepEqual(cursors.splice(0), [600]);
  assert.equal((await index.lookup(key, 'signal-5')).found, true);
  assert.deepEqual(cursors.splice(0), []);
  events = [signal('replacement')];
  version = 'other:1';
  assert.deepEqual(await index.lookup(key, 'signal-5'), { found: false, count: 1 });
  assert.equal((await index.lookup(key, 'replacement')).found, true);
  assert.deepEqual(cursors.splice(0), [0]);
  version = undefined;
  assert.equal((await index.lookup(key, 'replacement')).found, true, 'unversioned stores use the full buffer');
});

test('buffered signal lookups fall back when cache reads fail', async () => {
  const events = [signal('legacy')];
  const store = {
    listBufferedWorkflowEvents: async () => events,
    getBufferedWorkflowEventsReadVersion: async (): Promise<string | undefined> => { throw new Error('version unavailable'); },
    listBufferedWorkflowEventsPage: async (): Promise<never> => { throw new Error('page unavailable'); },
  };
  assert.equal((await new BufferedWorkflowSignalIndex(store).lookup(key, 'legacy')).found, true);
  store.getBufferedWorkflowEventsReadVersion = async () => 'branch:1';
  const index = new BufferedWorkflowSignalIndex(store);
  assert.deepEqual(await index.lookup(key, 'legacy'), { found: true });
  assert.deepEqual(await index.lookup(key, ''), { found: false, count: 1 });
});
