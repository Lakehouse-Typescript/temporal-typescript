import assert from 'node:assert/strict';
import { test } from 'node:test';
import type { WorkflowKey } from '../src/domain.js';
import { EventType, historyEvent } from '../src/history/events.js';
import { TemporalWorkflowService } from '../src/history/workflow-service.js';
import { applyWorkflowUpdateMessages, pendingWorkflowUpdateMessages } from '../src/history/workflow-update-protocol.js';
import { temporal } from '../src/temporal-proto.js';
import { asyncifySQLiteEventStore, SQLiteEventStore } from '../src/persistence/sqlite-store.js';
import {
  committedWorkflowUpdateState,
  finalizeWorkflowUpdateState,
  markWorkflowUpdateStateProvisional,
  restoreWorkflowUpdateStates,
  type WorkflowUpdateState,
  workflowUpdateStateFromHistory,
} from '../src/history/workflow-update-state.js';

test('sequences reapplied updates from their admission events', () => {
  const key: WorkflowKey = { namespaceId: 'namespace-1', workflowId: 'workflow-1', runId: 'run-1' };
  const request = { meta: { updateId: 'update-1' }, input: { name: 'rename' } };
  const history = [historyEvent(5, EventType.EVENT_TYPE_WORKFLOW_EXECUTION_UPDATE_ADMITTED,
    'workflowExecutionUpdateAdmittedEventAttributes', {
      request, origin: temporal.api.enums.v1.UpdateAdmittedEventOrigin.UPDATE_ADMITTED_EVENT_ORIGIN_REAPPLY,
    })];
  const states = new Map<string, WorkflowUpdateState>();
  assert.deepEqual(pendingWorkflowUpdateMessages(states, key, history, 'task', 9), []);
  const message = {
    protocolInstanceId: 'update-1',
    body: {
      type_url: 'type.googleapis.com/temporal.api.update.v1.Acceptance',
      value: temporal.api.update.v1.Acceptance.encode(temporal.api.update.v1.Acceptance.fromObject({
        acceptedRequestMessageId: 'update-1/request', acceptedRequestSequencingEventId: 5,
      })).finish(),
    },
  };
  const applied = applyWorkflowUpdateMessages(states, [message], history, 10, key, undefined, 9);
  const accepted = workflowUpdateStateFromHistory([...history, ...applied.events], 'update-1', key);
  assert.equal(accepted?.acceptedEventId, 10);
  assert.equal(accepted?.request?.input?.name, 'rename');
  assert.throws(() => applyWorkflowUpdateMessages(new Map(), [{ ...message, body: {
    ...message.body, value: temporal.api.update.v1.Acceptance.encode(temporal.api.update.v1.Acceptance.fromObject({
      acceptedRequestMessageId: 'update-1/request', acceptedRequestSequencingEventId: 9,
    })).finish(),
  } }], history, 10, key, undefined, 9), /does not match/);
});

test('keeps lifecycle reads at the last committed stage while update changes are pending', () => {
  const key: WorkflowKey = { namespaceId: 'namespace-1', workflowId: 'workflow-1', runId: 'run-1' };
  const admitted: WorkflowUpdateState = {
    key,
    updateId: 'update-1',
    request: { meta: { updateId: 'update-1' } },
    stage: 1,
    waiters: 1,
  };
  const accepted: WorkflowUpdateState = {
    ...markWorkflowUpdateStateProvisional(admitted),
    stage: 2,
    acceptedEventId: 8,
  };

  const visible = committedWorkflowUpdateState(accepted);
  assert.equal(visible.stage, 1);
  assert.equal(visible.acceptedEventId, undefined);
  assert.equal(visible.waiters, 1);

  const committed = finalizeWorkflowUpdateState(accepted);
  assert.equal(committed.stage, 2);
  assert.equal(committed.acceptedEventId, 8);
  assert.equal(committed.provisionalLifecycle, undefined);

  const acceptedCommitted = finalizeWorkflowUpdateState(accepted);
  const completed: WorkflowUpdateState = {
    ...markWorkflowUpdateStateProvisional(acceptedCommitted),
    stage: 3,
    outcome: { success: {} },
  };
  const visibleCompletion = committedWorkflowUpdateState(completed);
  assert.equal(visibleCompletion.stage, 2);
  assert.equal(visibleCompletion.acceptedEventId, 8);
  assert.equal(visibleCompletion.outcome, undefined);
});

test('workflow update client reads use committed state while worker processing uses provisional state', () => {
  const store = new SQLiteEventStore(':memory:', 'test-cluster');
  try {
    const service = new TemporalWorkflowService(asyncifySQLiteEventStore(store), { pollTimeoutMs: 50, clusterName: 'test-cluster' });
    const internals = service as unknown as {
      workflowUpdates: Map<string, WorkflowUpdateState>;
      workflowUpdateKey(key: WorkflowKey, updateId: string): string;
      workflowUpdateState(
        history: Uint8Array[],
        updateId: string,
        key: WorkflowKey,
        committedOnly?: boolean,
      ): WorkflowUpdateState | undefined;
    };
    const key: WorkflowKey = { namespaceId: 'namespace-1', workflowId: 'workflow-1', runId: 'run-1' };
    const admitted: WorkflowUpdateState = {
      key,
      updateId: 'update-1',
      request: { meta: { updateId: 'update-1' } },
      stage: 1,
    };
    const provisional: WorkflowUpdateState = {
      ...markWorkflowUpdateStateProvisional(admitted),
      stage: 2,
      acceptedEventId: 8,
    };
    internals.workflowUpdates.set(internals.workflowUpdateKey(key, 'update-1'), provisional);

    assert.equal(internals.workflowUpdateState([], 'update-1', key)?.stage, 2);
    assert.equal(internals.workflowUpdateState([], 'update-1', key, true)?.stage, 1);
  } finally {
    store.close();
  }
});

test('reconstructs the durable lifecycle from accepted and completed history events', () => {
  const key: WorkflowKey = { namespaceId: 'namespace-1', workflowId: 'workflow-1', runId: 'run-1' };
  const request = { meta: { updateId: 'update-1' }, input: { name: 'rename' } };
  const acceptedBaseline: WorkflowUpdateState = {
    key,
    updateId: 'update-1',
    request,
    stage: 1,
  };
  const staleProvisional: WorkflowUpdateState = {
    ...markWorkflowUpdateStateProvisional(acceptedBaseline),
    stage: 2,
    acceptedEventId: 8,
  };
  const history = [
    historyEvent(7, EventType.EVENT_TYPE_WORKFLOW_EXECUTION_UPDATE_ADMITTED,
      'workflowExecutionUpdateAdmittedEventAttributes', { request }),
    historyEvent(8, EventType.EVENT_TYPE_WORKFLOW_EXECUTION_UPDATE_ACCEPTED,
      'workflowExecutionUpdateAcceptedEventAttributes', { protocolInstanceId: 'update-1', acceptedRequest: request }),
    historyEvent(9, EventType.EVENT_TYPE_WORKFLOW_EXECUTION_UPDATE_COMPLETED,
      'workflowExecutionUpdateCompletedEventAttributes', {
        meta: request.meta,
        acceptedEventId: 8,
        outcome: { success: { payloads: [] } },
      }),
  ];

  const state = workflowUpdateStateFromHistory(history, 'update-1', key, staleProvisional, true);

  assert.equal(state?.stage, 3);
  assert.equal(state?.admittedEventId, 7);
  assert.equal(state?.acceptedEventId, 8);
  assert.equal(state?.outcome?.success?.payloads?.length, 0);
});

test('rolls back provisional update outcomes while preserving concurrent waiters and admissions', () => {
  const key: WorkflowKey = { namespaceId: 'namespace-1', workflowId: 'workflow-1', runId: 'run-1' };
  const original: WorkflowUpdateState = {
    key,
    updateId: 'update-1',
    request: { meta: { updateId: 'update-1' } },
    stage: 1,
    waiters: 1,
    preRegisteredWaiter: true,
  };
  const workflowUpdates = new Map<string, WorkflowUpdateState>([['existing', original]]);
  const snapshot = { states: new Map([['existing', { ...original }]]) };

  workflowUpdates.set('existing', {
    ...original,
    stage: 2,
    acceptedEventId: 8,
    outcome: { success: {} },
    waiters: 2,
    preRegisteredWaiter: false,
  });
  workflowUpdates.set('new', {
    key,
    updateId: 'update-2',
    request: { meta: { updateId: 'update-2' } },
    stage: 1,
    waiters: 1,
  });

  restoreWorkflowUpdateStates(workflowUpdates, key, snapshot, 1);

  const restoredExisting = workflowUpdates.get('existing');
  assert.equal(restoredExisting?.stage, 1);
  assert.equal(restoredExisting?.acceptedEventId, undefined);
  assert.equal(restoredExisting?.outcome, undefined);
  assert.equal(restoredExisting?.waiters, 2);
  assert.equal(restoredExisting?.preRegisteredWaiter, false);
  assert.equal(workflowUpdates.get('new')?.stage, 1);
  assert.equal(workflowUpdates.get('new')?.waiters, 1);
});
