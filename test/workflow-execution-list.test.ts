import assert from 'node:assert/strict';
import { test } from 'node:test';
import { TemporalWorkflowService } from '../src/history/workflow-service.js';
import { EventType, historyEvent, historyEventId } from '../src/history/events.js';
import { readWorkflowExecutionInfoHistory } from '../src/history/workflow-execution-info.js';
import type { WorkflowFilter, WorkflowListCursor, WorkflowRecord } from '../src/domain.js';
import type { NativeAsyncEventStore } from '../src/persistence/store.js';

test('workflow execution listings bound history reads and preserve result order', async () => {
  const records: WorkflowRecord[] = Array.from({ length: 17 }, (_, index) => ({
    namespaceId: 'namespace-id',
    workflowId: `workflow-${index}`,
    runId: `run-${index}`,
    workflowType: 'test-workflow',
    taskQueue: 'workflow-queue',
    stickyTaskQueue: '',
    stickyScheduleToStartTimeoutMs: 0,
    status: 'completed',
    nextEventId: 1,
    startTime: index + 1,
    closeTime: index + 2,
  }));
  let activeHistoryPageReads = 0;
  let maxActiveHistoryPageReads = 0;
  let fullHistoryReads = 0;
  const store = {
    async listWorkflows(_namespaceId: string, _filter: WorkflowFilter, pageSize: number, offset: number) {
      return records.slice(offset, offset + pageSize);
    },
    async listWorkflowsPage(_namespaceId: string, _filter: WorkflowFilter, pageSize: number, cursor?: WorkflowListCursor) {
      const offset = cursor ? Number(cursor.sortValues[0]) : 0;
      const page = records.slice(offset, offset + pageSize);
      return { records: page, cursors: page.map((_, index) => ({ sortValues: [offset + index + 1] })) };
    },
    async countWorkflows() {
      return records.length;
    },
    async listHistory() {
      fullHistoryReads += 1;
      throw new Error('Execution listing should page history');
    },
    async listHistoryPage() {
      activeHistoryPageReads += 1;
      maxActiveHistoryPageReads = Math.max(maxActiveHistoryPageReads, activeHistoryPageReads);
      await new Promise(resolve => setTimeout(resolve, 5));
      activeHistoryPageReads -= 1;
      return [];
    },
  } as unknown as NativeAsyncEventStore;
  const service = new TemporalWorkflowService(store);
  const listPage = (service as unknown as {
    listExecutionsPage(
      namespace: { id: string },
      filter: WorkflowFilter,
      requestedSize: unknown,
      nextPageToken: Uint8Array | undefined,
    ): Promise<{ executions: Array<{ execution: { workflowId: string } }> }>;
  }).listExecutionsPage;

  const response = await listPage.call(service, { id: 'namespace-id' }, {}, records.length, undefined);

  assert.equal(maxActiveHistoryPageReads, 8);
  assert.equal(fullHistoryReads, 0);
  assert.deepEqual(response.executions.map(execution => execution.execution.workflowId),
    records.map(record => record.workflowId));
});

test('workflow execution info history pages retain projection events and count all bytes', async () => {
  const history = [
    historyEvent(1, EventType.EVENT_TYPE_WORKFLOW_EXECUTION_STARTED, 'workflowExecutionStartedEventAttributes', {}),
    historyEvent(2, EventType.EVENT_TYPE_WORKFLOW_EXECUTION_SIGNALED, 'workflowExecutionSignaledEventAttributes', {}),
    historyEvent(3, EventType.EVENT_TYPE_WORKFLOW_EXECUTION_OPTIONS_UPDATED, 'workflowExecutionOptionsUpdatedEventAttributes', {}),
    historyEvent(4, EventType.EVENT_TYPE_WORKFLOW_TASK_COMPLETED, 'workflowTaskCompletedEventAttributes', {}),
    historyEvent(5, EventType.EVENT_TYPE_UPSERT_WORKFLOW_SEARCH_ATTRIBUTES, 'upsertWorkflowSearchAttributesEventAttributes', {}),
  ];
  let pagesRead = 0;
  const store = {
    async listHistoryPage(_key: unknown, afterEventId: number, pageSize: number) {
      pagesRead += 1;
      return history.filter(event => historyEventId(event) > afterEventId).slice(0, pageSize);
    },
  } as unknown as NativeAsyncEventStore;

  const result = await readWorkflowExecutionInfoHistory(store, {
    namespaceId: 'namespace-id',
    workflowId: 'workflow-id',
    runId: 'run-id',
  }, 2);

  assert.equal(pagesRead, 3);
  assert.deepEqual(result.events.map(historyEventId), [1, 3, 4, 5]);
  assert.equal(result.historySizeBytes, history.reduce((size, event) => size + event.byteLength, 0));
});
