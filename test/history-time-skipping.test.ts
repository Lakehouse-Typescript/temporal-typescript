import assert from 'node:assert/strict';
import { test } from 'node:test';
import { status } from '@grpc/grpc-js';
import { temporal } from '../src/temporal-proto.js';
import type { NamespaceRecord, WorkflowKey, WorkflowRecord } from '../src/domain.js';
import { decodeHistoryEvent, eventAttributes, EventType, historyEvent } from '../src/history/events.js';
import {
  TimeSkippingService,
  validateTimeSkippingConfig,
  workflowTimeSkippingState,
  type TimeSkippingServiceDependencies,
  type TimeSkippingStore,
} from '../src/history/time-skipping/time-skipping-service.js';
import type { RpcError } from '../src/transport/grpc.js';

const { FastForwardPollingResult } = temporal.api.enums.v1;
const startTime = Date.UTC(2026, 0, 1);
const hour = 3_600_000;

function startedEvent(timeSkippingConfig: Record<string, unknown>): Uint8Array {
  return historyEvent(1, EventType.EVENT_TYPE_WORKFLOW_EXECUTION_STARTED, 'workflowExecutionStartedEventAttributes', {
    workflowType: { name: 'Sleepy' },
    timeSkippingConfig,
  }, startTime);
}

function transitionedEvent(eventId: number, targetTime: number, disabledAfterFastForward = false): Uint8Array {
  return historyEvent(eventId, EventType.EVENT_TYPE_WORKFLOW_EXECUTION_TIME_SKIPPING_TRANSITIONED,
    'workflowExecutionTimeSkippingTransitionedEventAttributes', {
      targetTime: { seconds: Math.floor(targetTime / 1000), nanos: 0 },
      disabledAfterFastForward,
    }, targetTime);
}

const fastForwardTwoHours = {
  enabled: true,
  fastForwardConfig: { id: 'ff-1', duration: { seconds: 2 * 3600 } },
  maxSessionSkipCount: 10,
};

function runningWorkflow(nextEventId: number): WorkflowRecord {
  return {
    namespaceId: 'namespace-id', workflowId: 'sleepy', runId: 'run', status: 'running', startTime, nextEventId,
  } as WorkflowRecord;
}

/** A single-workflow store: History is an array the service appends to. */
function fakeStore(history: Uint8Array[], overrides: Partial<TimeSkippingStore> = {}) {
  const appended: Uint8Array[] = [];
  const clockAdvances: number[] = [];
  let workflow = runningWorkflow(history.length + 1);
  const store: Partial<TimeSkippingStore> = {
    async getTestServiceTimeSkippingState() {
      return undefined;
    },
    async hasWorkflowInFlightTasks() {
      return false;
    },
    async getWorkflow() {
      return workflow;
    },
    async getNamespaceById(id) {
      return id === 'namespace-id' ? { id, name: 'default' } as NamespaceRecord : undefined;
    },
    async listHistory() {
      return [...history];
    },
    async appendHistory(_key: WorkflowKey, events: Uint8Array[]) {
      history.push(...events);
      appended.push(...events);
      workflow = runningWorkflow(history.length + 1);
    },
    async advanceTestServiceTimeSkipping(targetTime: number) {
      clockAdvances.push(targetTime);
      return undefined;
    },
    ...overrides,
  };
  return { store: store as TimeSkippingStore, appended, clockAdvances, workflow: () => workflow };
}

function timeSkippingService(store: TimeSkippingStore, overrides: Partial<TimeSkippingServiceDependencies> = {}) {
  return new TimeSkippingService({
    store,
    config: {
      workflowTimeSkippingEnabledForNamespace: namespaceName => namespaceName === 'default',
      workflowTimeSkippingMaxSessionSkipCountForNamespace: () => 100,
    },
    clusterRuntimeInfo: { historyShardCount: 1 },
    pollTimeoutMs: 1_000,
    runsBackgroundProcessors: false,
    chasmTaskTypeIds: () => [],
    async resolveExecutionAsync() {
      return { namespace: { id: 'namespace-id', name: 'default' } as NamespaceRecord, record: runningWorkflow(2) };
    },
    async processDueTimers() {
      return 0;
    },
    ...overrides,
  });
}

test('time-skipping state is derived from History: target, skip count and fast-forward completion', () => {
  const history = [startedEvent(fastForwardTwoHours), transitionedEvent(2, startTime + hour)];
  const state = workflowTimeSkippingState(runningWorkflow(3), history);
  assert.equal(state.fastForwardTargetTime, startTime + 2 * hour);
  assert.equal(state.sessionSkipCount, 1);
  assert.equal(state.fastForwardCompleted, false);
  assert.equal(state.maxSessionSkipCount, 10);

  history.push(transitionedEvent(3, startTime + 2 * hour, true));
  assert.equal(workflowTimeSkippingState(runningWorkflow(4), history).fastForwardCompleted, true);

  // An unset maxSessionSkipCount is decoded from History as 0 (proto3 int32), which means the default of 100.
  const { maxSessionSkipCount: _unset, ...withoutMax } = fastForwardTwoHours;
  assert.equal(workflowTimeSkippingState(runningWorkflow(3), [startedEvent(withoutMax)]).maxSessionSkipCount, 100);
  assert.equal(workflowTimeSkippingState(runningWorkflow(3),
    [startedEvent({ ...withoutMax, maxSessionSkipCount: 0 })]).maxSessionSkipCount, 100);

  assert.throws(() => validateTimeSkippingConfig({ enabled: 'yes' }, 'timeSkippingConfig'),
    /timeSkippingConfig.enabled must be a boolean/);
});

test('an idle workflow skips to its next timer and records the transition; a busy one does not move', async () => {
  const busy = fakeStore([startedEvent(fastForwardTwoHours)], {
    async hasWorkflowInFlightTasks() {
      return true;
    },
  });
  const busyService = timeSkippingService(busy.store);
  const busyHistory = [startedEvent(fastForwardTwoHours)];
  assert.equal(await busyService.advanceWorkflowTimeSkippingExecution(
    busy.workflow(), workflowTimeSkippingState(busy.workflow(), busyHistory), busyHistory,
  ), false);
  assert.equal(busy.appended.length, 0);

  const history = [startedEvent(fastForwardTwoHours)];
  const idle = fakeStore(history, {
    async advanceWorkflowTimeSkippingTasks(_key, maxTime) {
      assert.equal(maxTime, startTime + 2 * hour, 'never skips past the fast-forward target');
      return { taskCount: 1, targetTime: startTime + hour } as Awaited<ReturnType<TimeSkippingStore['advanceWorkflowTimeSkippingTasks']>>;
    },
  });
  const service = timeSkippingService(idle.store);
  const snapshot = [...history];
  assert.equal(await service.advanceWorkflowTimeSkippingExecution(
    idle.workflow(), workflowTimeSkippingState(idle.workflow(), snapshot), snapshot,
  ), true);

  assert.equal(idle.appended.length, 1);
  const event = decodeHistoryEvent(idle.appended[0]!);
  assert.equal(event.eventType, EventType.EVENT_TYPE_WORKFLOW_EXECUTION_TIME_SKIPPING_TRANSITIONED);
  assert.equal(eventAttributes(idle.appended[0]!, 'workflowExecutionTimeSkippingTransitionedEventAttributes')
    ?.disabledAfterFastForward, false);
  assert.deepEqual(idle.clockAdvances, [startTime + hour]);
});

test('fast-forward polling completes once History reaches the target and checks the namespace gate', async () => {
  const history = [startedEvent(fastForwardTwoHours), transitionedEvent(2, startTime + 2 * hour)];
  const { store, appended } = fakeStore(history);
  const service = timeSkippingService(store);

  const response = await service.pollWorkflowExecutionTimeSkipping({
    namespace: 'default', workflowExecution: { workflowId: 'sleepy' }, fastForwardId: 'ff-1',
  }, () => false) as Record<string, any>;

  assert.equal(response.fastForwardPollingResult, FastForwardPollingResult.FAST_FORWARD_POLLING_RESULT_FAST_FORWARD_COMPLETED);
  assert.equal(appended.length, 1, 'the completion transition is appended exactly once');
  assert.equal(response.fastForwardInfo.hasCompleted, true);

  const mismatch = await service.pollWorkflowExecutionTimeSkipping({
    namespace: 'default', workflowExecution: { workflowId: 'sleepy' }, fastForwardId: 'other',
  }, () => false) as Record<string, any>;
  assert.equal(mismatch.fastForwardPollingResult, FastForwardPollingResult.FAST_FORWARD_POLLING_RESULT_FAST_FORWARD_FAILED);

  await assert.rejects(service.pollWorkflowExecutionTimeSkipping({
    namespace: 'disabled', workflowExecution: { workflowId: 'sleepy' }, fastForwardId: 'ff-1',
  }, () => false), (error: RpcError) => error.code === status.PERMISSION_DENIED);
});
