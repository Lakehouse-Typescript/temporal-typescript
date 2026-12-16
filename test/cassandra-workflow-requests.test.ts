import assert from 'node:assert/strict';
import { randomUUID } from 'node:crypto';
import { test } from 'node:test';
import { EventType, historyEvent } from '../src/history/events.js';
import { createFakeHistoryRuntime } from './support/cassandra-fake.js';
import { eventTypes, signalEvent, workflowStart, workflowTaskStartedEvent } from './support/history-contract-fixtures.js';

test('Cassandra claims a target without advancing workflow history', async () => {
  const { runtime } = await createFakeHistoryRuntime();
  try {
    const namespace = await runtime.ensureNamespace({
      id: randomUUID(), name: `claim-${randomUUID()}`, description: '', ownerEmail: '',
      retentionSeconds: 86_400, createdAt: Date.now(),
    });
    const key = { namespaceId: namespace.id, workflowId: 'sender', runId: randomUUID() };
    await runtime.startWorkflow(workflowStart(key));
    const claim = { requestType: 'external-workflow-target-claim', requestId: '5' };
    const mutation = (runId: string) => ({ activityExecutionRequestDataUpdates: [{
      requestType: 'external-workflow-target', requestId: '5', requestData: Buffer.from(runId),
    }] });
    assert.equal(await runtime.appendSignalHistory(key, 2, [], [], undefined, claim, undefined, mutation('run-a')), 'appended');
    assert.equal(await runtime.appendSignalHistory(key, 2, [], [], undefined, claim, undefined, mutation('run-b')), 'duplicate');
    assert.equal(Buffer.from((await runtime.getActivityExecutionRequestData(key, 'external-workflow-target', '5')) ?? []).toString(), 'run-a');
    assert.equal((await runtime.getWorkflow(key))?.nextEventId, 2);
    assert.equal((await runtime.listHistory(key)).length, 1);
  } finally {
    await runtime.close();
  }
});

test('Cassandra retains request records for buffered signals', async () => {
  const { runtime } = await createFakeHistoryRuntime();
  try {
    const namespace = await runtime.ensureNamespace({
      id: randomUUID(), name: `buffered-${randomUUID()}`, description: '', ownerEmail: '',
      retentionSeconds: 86_400, createdAt: Date.now(),
    });
    const key = { namespaceId: namespace.id, workflowId: 'buffered', runId: randomUUID() };
    assert.equal(await runtime.startWorkflow(workflowStart(key, { scheduleWorkflowTask: true })), true);
    await runtime.appendHistory(key, [workflowTaskStartedEvent(3, 2)]);
    const request = { requestType: 'workflow-signal', requestId: 'signal-1' };
    assert.equal(await runtime.appendSignalHistory(key, 4, [signalEvent(4, 'first')], [], undefined, request), 'appended');
    assert.equal(await runtime.hasActivityExecutionRequest(key, request.requestType, request.requestId), true);
    assert.equal(await runtime.appendSignalHistory(key, 4, [signalEvent(4, 'retry')], [], undefined, request), 'duplicate');
    assert.deepEqual(eventTypes(await runtime.listBufferedWorkflowEvents(key)), [EventType.EVENT_TYPE_WORKFLOW_EXECUTION_SIGNALED]);
  } finally {
    await runtime.close();
  }
});

test('Cassandra retains the current workflow task attempt before Matching projects it', async () => {
  const { runtime } = await createFakeHistoryRuntime();
  try {
    const namespace = await runtime.ensureNamespace({
      id: randomUUID(), name: `attempts-${randomUUID()}`, description: '', ownerEmail: '',
      retentionSeconds: 86_400, createdAt: Date.now(),
    });
    const key = { namespaceId: namespace.id, workflowId: 'attempts', runId: randomUUID() };
    assert.equal(await runtime.startWorkflow(workflowStart(key, { scheduleWorkflowTask: true })), true);
    const retry = (attempt: number) => ({
      ...key, kind: 'workflow' as const, taskQueue: 'contract-queue', scheduledEventId: 2, attempt,
    });
    await runtime.appendHistory(key, [], [retry(2)]);
    assert.equal((await runtime.getWorkflow(key))?.workflowTaskAttempt, 3);
    await runtime.appendHistory(key, [], [retry(1)]);
    assert.equal((await runtime.getWorkflow(key))?.workflowTaskAttempt, 2);
    await runtime.appendHistory(key, [workflowTaskStartedEvent(3, 2)]);
    await runtime.appendHistory(key, [historyEvent(4, EventType.EVENT_TYPE_WORKFLOW_TASK_COMPLETED,
      'workflowTaskCompletedEventAttributes', { scheduledEventId: 2, startedEventId: 3 })]);
    assert.equal((await runtime.getWorkflow(key))?.workflowTaskAttempt, 1);
  } finally {
    await runtime.close();
  }
});
