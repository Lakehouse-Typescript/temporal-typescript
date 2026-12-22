import assert from 'node:assert/strict';
import { test } from 'node:test';
import type { LeasedTask, WorkflowRecord } from '../src/domain.js';
import { EventType, historyEvent } from '../src/history/events.js';
import { InternalHistoryRpcs, type InternalHistoryRpcsHost } from '../src/history/workflows/internal-history-rpcs.js';
import { WorkerVersioningDispatch, type WorkerVersioningDispatchHost } from '../src/history/workflows/worker-versioning.js';
import type { AsyncTaskStartTransactionContext } from '../src/persistence/store.js';

const workflow = {
  namespaceId: 'ns', workflowId: 'workflow', runId: 'run', workflowType: 'Orders',
  taskQueue: 'queue', stickyTaskQueue: '', status: 'running',
} as WorkflowRecord;
const task: LeasedTask = {
  namespaceId: 'ns', workflowId: 'workflow', runId: 'run', id: 'task', kind: 'workflow',
  taskQueue: 'queue', scheduledEventId: 3, taskToken: 'token', leaseOwner: 'worker', leaseUntil: 0, attempt: 1,
};

function history(buildId: string): Uint8Array[] {
  return [
    historyEvent(1, EventType.EVENT_TYPE_WORKFLOW_EXECUTION_STARTED,
      'workflowExecutionStartedEventAttributes', { workflowType: { name: 'Orders' } }),
    historyEvent(2, EventType.EVENT_TYPE_WORKFLOW_TASK_COMPLETED,
      'workflowTaskCompletedEventAttributes', { workerVersion: { buildId, useVersioning: true } }),
    historyEvent(3, EventType.EVENT_TYPE_WORKFLOW_TASK_SCHEDULED, 'workflowTaskScheduledEventAttributes', {}),
  ];
}

test('matching uses the same History for candidate checks and worker versioning', async () => {
  const events = history('build-a');
  let historyReads = 0;
  const store = {
    async getNamespaceById() { return { state: 1, replicationConfig: { activeClusterName: 'local' } }; },
    async getWorkflow() { return workflow; },
    async listHistory() { historyReads++; return events; },
    async getWorkerVersioningRules() { return { compatibleRedirectRules: [] }; },
    async getTaskQueueConfig() { return undefined; },
  };
  const dispatch = new WorkerVersioningDispatch({ asyncStore: store } as unknown as WorkerVersioningDispatchHost);
  const host = {
    asyncStore: store,
    clusterName: 'local',
    async requireNamespaceByIdAsync() { return store.getNamespaceById(); },
    workerSessionInfoForPollRequest() { return undefined; },
    workerBuildIdPollOptions() { return { buildId: 'build-a', useVersioning: true }; },
    workerCanStartWorkflowSessionTask() { return true; },
    canWorkerLeaseTaskAsync: dispatch.canWorkerLeaseTaskAsync.bind(dispatch),
    workflowTaskCompletionPaginationConfigProvider: {
      fairnessEnabledForTaskQueue() { return false; },
      fairnessPassDitherForTaskQueue() { return 0; },
    },
  };
  const rpcs = new InternalHistoryRpcs(host as unknown as InternalHistoryRpcsHost);
  const response = await rpcs.evaluateMatchingTaskCandidates({
    namespaceId: 'ns', taskQueue: 'queue', taskQueueType: 1, kind: 'workflow',
    pollRequestJson: '{}', candidatesJson: JSON.stringify([task]),
  });
  assert.equal(JSON.parse(String(response.decisionsJson)).task.eligible, true);
  assert.equal(JSON.parse(String(response.queueConfigJson)).requiresEagerCandidateEvaluation, false);
  assert.equal(historyReads, 1);
});

test('activity and query candidates reuse their checked History for worker versioning', async () => {
  for (const kind of ['activity', 'workflow-query'] as const) {
    const events = history('build-a').slice(0, 2);
    if (kind === 'activity') {
      events.push(historyEvent(3, EventType.EVENT_TYPE_ACTIVITY_TASK_SCHEDULED,
        'activityTaskScheduledEventAttributes', { useWorkflowBuildId: true }));
    }
    let historyReads = 0;
    let pauseChecked = false;
    const store = {
      async getNamespaceById() { return { state: 1, replicationConfig: { activeClusterName: 'local' } }; },
      async getWorkflow() { return workflow; },
      async listHistory() {
        if (kind === 'activity') assert.equal(pauseChecked, true);
        historyReads++;
        return events;
      },
      async getTaskState() { return undefined; },
      async getActivityExecutionState() { return undefined; },
      async getActivityPause() { pauseChecked = true; return undefined; },
      async getWorkflowQuery() { return { state: 'pending', expiresAt: Date.now() + 60_000 }; },
      async getWorkerVersioningRules() { return { assignmentRules: [], compatibleRedirectRules: [] }; },
      async getWorkerBuildIdCompatibility() { return []; },
      async getTaskQueueConfig() { return undefined; },
    };
    const dispatch = new WorkerVersioningDispatch({ asyncStore: store } as unknown as WorkerVersioningDispatchHost);
    const host = {
      asyncStore: store,
      clusterName: 'local',
      async requireNamespaceByIdAsync() { return store.getNamespaceById(); },
      workerSessionInfoForPollRequest() { return undefined; },
      workerBuildIdPollOptions() { return { buildId: 'build-a', useVersioning: true }; },
      workerCanStartSessionActivity() { return true; },
      key(value: WorkflowRecord) { return value; },
      workflowRules: { async applyActivityStartRulesAsync() { return false; } },
      async activityOptionsForAsync() { return {}; },
      activityLeaseDuration() { return 1000; },
      canWorkerLeaseTaskAsync: dispatch.canWorkerLeaseTaskAsync.bind(dispatch),
      workflowTaskCompletionPaginationConfigProvider: {
        fairnessEnabledForTaskQueue() { return false; },
        fairnessPassDitherForTaskQueue() { return 0; },
      },
    };
    const rpcs = new InternalHistoryRpcs(host as unknown as InternalHistoryRpcsHost);
    const response = await rpcs.evaluateMatchingTaskCandidates({
      namespaceId: 'ns', taskQueue: 'queue', taskQueueType: kind === 'activity' ? 2 : 1, kind,
      pollRequestJson: '{}', candidatesJson: JSON.stringify([{ ...task, kind, queryId: 'query' }]),
    });
    assert.equal(JSON.parse(String(response.decisionsJson)).task.eligible, true, kind);
    assert.equal(historyReads, 1, kind);
  }
});

test('matching refreshes History after a bad-binary check that can read storage', async () => {
  let historyReads = 0;
  const store = {
    async getNamespaceById() {
      return { state: 1, badBinaries: { bad: {} }, replicationConfig: { activeClusterName: 'local' } };
    },
    async getWorkflow() { return workflow; },
    async getCurrentWorkflow() { return undefined; },
    async listHistory() { return history(++historyReads === 1 ? 'build-a' : 'build-b'); },
    async getWorkerVersioningRules() { return { compatibleRedirectRules: [] }; },
    async getWorkerBuildIdCompatibility() { return []; },
    async getTaskQueueConfig() { return undefined; },
  };
  const dispatch = new WorkerVersioningDispatch({ asyncStore: store } as unknown as WorkerVersioningDispatchHost);
  const host = {
    asyncStore: store,
    clusterName: 'local',
    async requireNamespaceByIdAsync() { return store.getNamespaceById(); },
    workerSessionInfoForPollRequest() { return undefined; },
    workerBuildIdPollOptions() { return { buildId: 'build-a', useVersioning: true }; },
    pendingChildExecutions() { return []; },
    workerCanStartWorkflowSessionTask() { return true; },
    canWorkerLeaseTaskAsync: dispatch.canWorkerLeaseTaskAsync.bind(dispatch),
    workflowTaskCompletionPaginationConfigProvider: {
      fairnessEnabledForTaskQueue() { return false; },
      fairnessPassDitherForTaskQueue() { return 0; },
    },
  };
  const rpcs = new InternalHistoryRpcs(host as unknown as InternalHistoryRpcsHost);
  const response = await rpcs.evaluateMatchingTaskCandidates({
    namespaceId: 'ns', taskQueue: 'queue', taskQueueType: 1, kind: 'workflow',
    pollRequestJson: '{}', candidatesJson: JSON.stringify([task]),
  });
  assert.equal(JSON.parse(String(response.decisionsJson)).task.eligible, false);
  assert.equal(JSON.parse(String(response.queueConfigJson)).requiresEagerCandidateEvaluation, true);
  assert.equal(historyReads, 2);
});

test('task-start transactions use their own History even when a candidate snapshot is supplied', async () => {
  let historyReads = 0;
  let transactionReads = 0;
  const store = {
    async listHistory() { historyReads++; return history('build-a'); },
    async getWorkerVersioningRules() { return { compatibleRedirectRules: [] }; },
  };
  const dispatch = new WorkerVersioningDispatch({
    asyncStore: store,
    async taskStartTransactionHistoryView() { transactionReads++; return history('build-b'); },
  } as unknown as WorkerVersioningDispatchHost);
  const transaction = {
    getWorkerVersioningRules: store.getWorkerVersioningRules,
    async getWorkerBuildIdCompatibility() { return []; },
  } as unknown as AsyncTaskStartTransactionContext;
  const capabilities = { buildId: 'build-a', useVersioning: true };
  assert.equal(await dispatch.canWorkerLeaseTaskAsync('ns', task, workflow, undefined, capabilities, 'queue', 1), true);
  assert.equal(await dispatch.canWorkerLeaseTaskAsync('ns', task, workflow, undefined, capabilities, 'queue', 1,
    transaction, history('build-a')), false);
  assert.equal(historyReads, 1);
  assert.equal(transactionReads, 1);
});
