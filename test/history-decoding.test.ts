import assert from 'node:assert/strict';
import { test } from 'node:test';
import {
  decodeHistoryEvent, EventType, historyEvent, historyEventVersion, historyEventWithVersion,
  historyEventsForWorkflowStart, historyVersionHistoryItems,
} from '../src/history/events.js';
import { SQLiteCallbackDeliveryStore } from '../src/persistence/sqlite-store-callbacks.js';
import { SQLiteStoreSchema } from '../src/persistence/sqlite-store-schema.js';
import { SQLiteEventStore } from '../src/persistence/sqlite-store.js';
import {
  workflowUpdateAdmissionChanges,
  workflowUpdateAdmissionsFromHistory,
} from '../src/persistence/workflow-update-admissions.js';

const key = { namespaceId: 'namespace', workflowId: 'workflow', runId: 'run' };
const time = 1_700_000_000_000;

test('history versions reuse decoded events when starting from a prior history', () => {
  const signal = (id: number) => historyEvent(id, EventType.EVENT_TYPE_WORKFLOW_EXECUTION_SIGNALED,
    'workflowExecutionSignaledEventAttributes', { signalName: 'signal' }, time + id);
  const first = historyEventWithVersion(signal(1), 5);
  const second = signal(2);
  const third = signal(3);
  const decoded = decodeHistoryEvent(first);
  assert.equal(historyEventVersion(first, decoded), historyEventVersion(first));
  const versions = historyEventsForWorkflowStart([first, second, third], 0, 3, 11);
  assert.deepEqual(versions.map(data => historyEventVersion(data)), [5n, 11n, 11n]);
  assert.deepEqual(versions.map(data => Number(decodeHistoryEvent(data).eventId)), [1, 2, 3]);
});

test('callback registration prepares an insert only for events with callbacks', () => {
  const calls: unknown[][] = [];
  let preparations = 0;
  const host = { db: { prepare: () => {
    preparations++;
    return { run: (...args: unknown[]) => { calls.push(args); } };
  } } };
  const store = new SQLiteCallbackDeliveryStore(host as unknown as ConstructorParameters<typeof SQLiteCallbackDeliveryStore>[0]);
  store.registerCallbackDeliveriesFromEventInsideTransaction(key, historyEvent(2,
    EventType.EVENT_TYPE_WORKFLOW_TASK_STARTED, 'workflowTaskStartedEventAttributes', {}, time), 'Example');
  store.registerCallbackDeliveriesFromEventInsideTransaction(key, historyEvent(1,
    EventType.EVENT_TYPE_WORKFLOW_EXECUTION_STARTED, 'workflowExecutionStartedEventAttributes', {}, time), 'Example');
  assert.equal(preparations, 0);

  const callbacks = ['first', 'second'].map(name => ({ nexus: { url: `http://localhost/${name}` } }));
  store.registerCallbackDeliveriesFromEventInsideTransaction(key, historyEvent(1,
    EventType.EVENT_TYPE_WORKFLOW_EXECUTION_STARTED, 'workflowExecutionStartedEventAttributes',
    { completionCallbacks: callbacks }, time), 'Example');
  assert.equal(preparations, 1);
  assert.equal(calls.length, 2);
  assert.deepEqual(calls.map(call => call.slice(1, 8)), [
    ['namespace', 'workflow', 'run', 1, 0, 'workflow-closed', null],
    ['namespace', 'workflow', 'run', 1, 1, 'workflow-closed', null],
  ]);
  assert.deepEqual(calls.map(call => JSON.parse(String(call[8])).nexus.url),
    ['http://localhost/first', 'http://localhost/second']);
});

test('update admissions and version history use the decoded event attributes', () => {
  const admitted = historyEvent(1, EventType.EVENT_TYPE_WORKFLOW_EXECUTION_UPDATE_ADMITTED,
    'workflowExecutionUpdateAdmittedEventAttributes', { request: { meta: { updateId: 'update' } } }, time);
  const accepted = historyEvent(2, EventType.EVENT_TYPE_WORKFLOW_EXECUTION_UPDATE_ACCEPTED,
    'workflowExecutionUpdateAcceptedEventAttributes', { protocolInstanceId: 'update' }, time + 1);
  const record = { ...key, updateId: 'update', admittedEventId: 1, admittedAt: time };
  assert.deepEqual(workflowUpdateAdmissionChanges(key, [admitted]), {
    clearWorkflow: false, mutations: [{ kind: 'upsert', record }],
  });
  assert.deepEqual(workflowUpdateAdmissionChanges(key, [admitted, accepted]), {
    clearWorkflow: false, mutations: [{ kind: 'delete', updateId: 'update' }],
  });
  assert.deepEqual(workflowUpdateAdmissionsFromHistory(key, [admitted]), [record]);
  assert.deepEqual(workflowUpdateAdmissionsFromHistory(key, [admitted, accepted]), []);
  assert.deepEqual(historyVersionHistoryItems([admitted, accepted]), [{ eventId: 2n, version: 0n }]);
});

test('time-skipping history respects options and fast-forward transitions', () => {
  const schema = new SQLiteStoreSchema({} as ConstructorParameters<typeof SQLiteStoreSchema>[0]);
  const started = historyEvent(1, EventType.EVENT_TYPE_WORKFLOW_EXECUTION_STARTED,
    'workflowExecutionStartedEventAttributes', { timeSkippingConfig: { enabled: true } }, time);
  const transition = historyEvent(2, EventType.EVENT_TYPE_WORKFLOW_EXECUTION_TIME_SKIPPING_TRANSITIONED,
    'workflowExecutionTimeSkippingTransitionedEventAttributes', { disabledAfterFastForward: true }, time + 1);
  const updated = historyEvent(3, EventType.EVENT_TYPE_WORKFLOW_EXECUTION_OPTIONS_UPDATED,
    'workflowExecutionOptionsUpdatedEventAttributes', {
      timeSkippingConfigUpdated: true, timeSkippingConfig: { enabled: true },
    }, time + 2);
  assert.equal(schema.workflowTimeSkippingEnabled([started]), true);
  assert.equal(schema.workflowTimeSkippingEnabled([started, transition]), false);
  assert.equal(schema.workflowTimeSkippingEnabled([started, transition, updated]), true);
});

test('SQLite appends preserve payloads when versions and timestamps are normalized', () => {
  const store = new SQLiteEventStore(':memory:', 'test-cluster');
  try {
    store.ensureNamespace({ id: key.namespaceId, name: 'default', description: '', ownerEmail: '',
      retentionSeconds: 86400, createdAt: time });
    for (const shared of [false, true]) {
      const workflow = { ...key, workflowId: `workflow-${shared}` };
      const started = historyEvent(1, EventType.EVENT_TYPE_WORKFLOW_EXECUTION_STARTED,
        'workflowExecutionStartedEventAttributes', { workflowType: { name: 'Example' }, taskQueue: { name: 'queue' } }, time);
      assert.equal(store.startWorkflow({ ...workflow, requestId: workflow.workflowId, workflowType: 'Example',
        taskQueue: 'queue', startedAt: time, events: [started], taskScheduledEventId: 1, scheduleWorkflowTask: false }), true);
      const signal = (id: number, at: number) => historyEvent(id, EventType.EVENT_TYPE_WORKFLOW_EXECUTION_SIGNALED,
        'workflowExecutionSignaledEventAttributes', { signalName: 'signal', input: { payloads: [{ data: Uint8Array.of(id, 9) }] } }, at);
      const first = signal(2, time + 100);
      const input = shared ? new Uint8Array(new SharedArrayBuffer(first.length)) : first;
      if (shared) input.set(first);
      store.appendHistory(workflow, [input, historyEventWithVersion(signal(3, time - 100), 42)], []);
      const events = store.listHistory(workflow).map(decodeHistoryEvent);
      assert.deepEqual(events.map(event => String(event.version ?? 0)), ['0', '0', '0']);
      assert.deepEqual(events.slice(1).map(event => Number(event.eventTime?.seconds) * 1000 +
        Number(event.eventTime?.nanos) / 1_000_000), [time + 100, time + 100]);
      assert.deepEqual(events.slice(1).map(event => [...event.workflowExecutionSignaledEventAttributes!.input!.payloads![0]!.data!]),
        [[2, 9], [3, 9]]);
    }
  } finally { store.close(); }
});
