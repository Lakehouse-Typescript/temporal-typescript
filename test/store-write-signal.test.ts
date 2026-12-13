import assert from 'node:assert/strict';
import { test } from 'node:test';
import { signalStoreWrites, StoreWriteSignal, writesMatchingTasks } from '../src/persistence/store-write-signal.js';

class FakeStore {
  readonly label = 'fake';
  calls: string[] = [];
  async startWorkflow(id: string): Promise<boolean> {
    this.calls.push(`start ${id}`);
    return true;
  }
  async completeTaskAndAppendHistory(): Promise<void> {
    throw new Error('conflict');
  }
  appendHistory(): number {
    return 7;
  }
  async getWorkflow(): Promise<undefined> {
    return undefined;
  }
  async observeTaskQueuePoller(): Promise<void> {}
}

function signalled() {
  const signal = new StoreWriteSignal();
  let notified = 0;
  const unsubscribe = signal.subscribe(() => { notified++; });
  const store = signalStoreWrites(new FakeStore(), signal);
  return { store, notified: () => notified, unsubscribe };
}

test('a successful task-writing call notifies once it has settled', async () => {
  const { store, notified } = signalled();
  const pending = store.startWorkflow('w');
  assert.equal(notified(), 0, 'not before the write has committed');
  assert.equal(await pending, true);
  assert.equal(notified(), 1);
  assert.deepEqual(store.calls, ['start w'], 'the call reaches the store with its arguments and `this`');
  assert.equal(store.appendHistory(), 7, 'a synchronous store method returns its value');
  assert.equal(notified(), 2);
});

test('reads, writes that queue no tasks, failed writes and non-methods do not notify', async () => {
  const { store, notified } = signalled();
  await store.getWorkflow();
  await store.observeTaskQueuePoller();
  await assert.rejects(store.completeTaskAndAppendHistory(), /conflict/);
  assert.equal(store.label, 'fake');
  assert.equal(notified(), 0);
});

test('an unsubscribed listener is no longer called', async () => {
  const { store, notified, unsubscribe } = signalled();
  unsubscribe();
  await store.startWorkflow('w');
  assert.equal(notified(), 0);
});

test('the methods that create or change workflow and activity tasks are task-writing', () => {
  for (const method of ['startWorkflow', 'completeTaskAndAppendHistory', 'appendSignalHistory', 'enqueueWorkflowQuery',
    'startQueuedTaskAndAppendHistory', 'terminateWorkflowAndStartSuccessor', 'resetWorkflowExecution']) {
    assert.equal(writesMatchingTasks(method), true, method);
  }
  for (const method of ['getWorkflow', 'listHistory', 'claimMatchingTaskOutbox', 'completeMatchingTaskOutbox',
    'retryMatchingTaskOutbox', 'observeTaskQueuePoller', 'recordActivityHeartbeat']) {
    assert.equal(writesMatchingTasks(method), false, method);
  }
});
