import assert from 'node:assert/strict';
import { test } from 'node:test';
import { EventType, historyEvent } from '../src/history/events.js';
import {
  decodeCassandraWorkflowRecord,
  encodeCassandraWorkflowRecord,
  updateCassandraWorkflowRecordSnapshot,
} from '../src/persistence/cassandra-workflow-record-codec.js';

test('Cassandra preserves the transient task suffix across execution updates and clears it on completion', () => {
  const initial = encodeCassandraWorkflowRecord({
    namespaceId: '10000000-0000-0000-0000-000000000001', workflowId: 'workflow',
    runId: '30000000-0000-0000-0000-000000000001', historyShardId: 1,
    workflowType: 'example', taskQueue: 'queue', stickyTaskQueue: '', stickyScheduleToStartTimeoutMs: 0,
    status: 'running', nextEventId: 5, startTime: 1000, closeTime: null,
  }, { workflowLastWriteVersion: 0n });
  const events = [
    historyEvent(5, EventType.EVENT_TYPE_WORKFLOW_TASK_SCHEDULED, 'workflowTaskScheduledEventAttributes', { attempt: 2 }, 2000),
    historyEvent(6, EventType.EVENT_TYPE_WORKFLOW_TASK_STARTED, 'workflowTaskStartedEventAttributes', { scheduledEventId: 5 }, 2001),
  ];
  const mutation = { status: 'running' as const, nextEventId: 5n, databaseRecordVersion: 2n,
    workflowLastWriteVersion: 0n, historySizeBytes: 0n, stateTransitionCount: 2n };
  const started = updateCassandraWorkflowRecordSnapshot(initial, {
    ...mutation, transientWorkflowTaskHistory: { attempt: 2, events },
  });
  const updated = updateCassandraWorkflowRecordSnapshot(started, { ...mutation, databaseRecordVersion: 3n });
  const decoded = decodeCassandraWorkflowRecord(updated);
  assert.equal(decoded.nextEventId, 7);
  assert.deepEqual(decoded.transientWorkflowTask, { scheduledEventId: 5, startedEventId: 6, attempt: 2 });
  assert.deepEqual(decoded.transientWorkflowTaskHistory, events.map(event => new Uint8Array(event)));
  const cleared = updateCassandraWorkflowRecordSnapshot(updated, { ...mutation, transientWorkflowTaskHistory: null });
  assert.equal(decodeCassandraWorkflowRecord(cleared).nextEventId, 5);
  assert.equal(decodeCassandraWorkflowRecord(cleared).transientWorkflowTask, undefined);
});
