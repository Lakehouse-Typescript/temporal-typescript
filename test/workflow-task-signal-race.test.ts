import assert from 'node:assert/strict';
import { test } from 'node:test';
import { temporal } from '../src/temporal-proto.js';
import {
  interposeOnce, startInProcessService, startPeerService, type InProcessService, type RpcResponse,
} from './support/in-process-service.js';

const { CommandType, EventType } = temporal.api.enums.v1;

const lateSignal = {
  namespace: 'signals', workflowExecution: { workflowId: 'signal-race' }, signalName: 'late',
  identity: 'signaler', requestId: 'late-signal',
};

test('a signal committed by another History process while a workflow task completes is kept and wakes the workflow', async () => {
  let workflowTaskToken: string | undefined;
  // Another process (a peer service over the same store, as during a shard handoff) commits the signal between the
  // completion's read and its commit; the completion conflicts and is rebuilt against the new History.
  const peers: Array<Omit<InProcessService, 'store'>> = [];
  const harness: InProcessService = await startInProcessService(interposeOnce(
    'completeTaskAndAppendHistory',
    args => args[0] === workflowTaskToken,
    () => peers[0]!.rpc('signalWorkflowExecution', lateSignal),
  ));
  const peer = await startPeerService(harness.store);
  peers.push(peer);
  try {
    await harness.rpc('registerNamespace', { namespace: 'signals', workflowExecutionRetentionPeriod: { seconds: 86_400 } });
    const started = await harness.rpc('startWorkflowExecution', {
      namespace: 'signals', workflowId: 'signal-race', workflowType: { name: 'signals' },
      taskQueue: { name: 'signal-queue' }, requestId: 'start-signal-race', identity: 'test',
    });
    const workflowTask = await harness.rpc('pollWorkflowTaskQueue', {
      namespace: 'signals', taskQueue: { name: 'signal-queue' }, identity: 'worker',
    });
    // The store keys tasks by the base64url form of the token the worker receives.
    workflowTaskToken = Buffer.from(workflowTask.taskToken).toString('base64url');

    await harness.rpc('respondWorkflowTaskCompleted', {
      namespace: 'signals', taskToken: workflowTask.taskToken, identity: 'worker',
      commands: [{
        commandType: CommandType.COMMAND_TYPE_START_TIMER,
        startTimerCommandAttributes: { timerId: 'timer-1', startToFireTimeout: { seconds: 60 } },
      }],
    });

    const history = await harness.rpc('getWorkflowExecutionHistory', {
      namespace: 'signals', execution: { workflowId: 'signal-race', runId: started.runId },
    });
    const events = (history.history?.events ?? []) as RpcResponse[];
    const types = events.map(event => event.eventType);
    assert.deepEqual(types, [
      EventType.EVENT_TYPE_WORKFLOW_EXECUTION_STARTED,
      EventType.EVENT_TYPE_WORKFLOW_TASK_SCHEDULED,
      EventType.EVENT_TYPE_WORKFLOW_TASK_STARTED,
      EventType.EVENT_TYPE_WORKFLOW_TASK_COMPLETED,
      EventType.EVENT_TYPE_TIMER_STARTED,
      EventType.EVENT_TYPE_WORKFLOW_EXECUTION_SIGNALED,
      EventType.EVENT_TYPE_WORKFLOW_TASK_SCHEDULED,
    ]);
    events.forEach((event, index) => assert.equal(Number(event.eventId), index + 1));
    const completed = events[3]!.workflowTaskCompletedEventAttributes;
    assert.equal(Number(completed.scheduledEventId), 2);
    assert.equal(Number(completed.startedEventId), 3);
    assert.equal(Number(events[4]!.timerStartedEventAttributes.workflowTaskCompletedEventId), 4);

    const next = await harness.rpc('pollWorkflowTaskQueue', {
      namespace: 'signals', taskQueue: { name: 'signal-queue' }, identity: 'worker',
    });
    assert.ok(next.taskToken instanceof Uint8Array, 'the signal wakes the workflow with a new workflow task');
  } finally {
    await peer.close();
    await harness.close();
  }
});

test('a signal sent to the same History process while a workflow task completes waits for the completion', async () => {
  let workflowTaskToken: string | undefined;
  let signal: Promise<RpcResponse> | undefined;
  // The signal is sent just before the completion commits and given 100 ms, ample time to commit on its own; the
  // process serializes the two, so it is appended after the completion instead of making the commit conflict.
  const harness: InProcessService = await startInProcessService(interposeOnce(
    'completeTaskAndAppendHistory',
    args => args[0] === workflowTaskToken,
    async () => {
      signal = harness.rpc('signalWorkflowExecution', lateSignal);
      await new Promise(resolve => setTimeout(resolve, 100));
    },
  ));
  try {
    await harness.rpc('registerNamespace', { namespace: 'signals', workflowExecutionRetentionPeriod: { seconds: 86_400 } });
    await harness.rpc('startWorkflowExecution', {
      namespace: 'signals', workflowId: 'signal-race', workflowType: { name: 'signals' },
      taskQueue: { name: 'signal-queue' }, requestId: 'start-signal-race', identity: 'test',
    });
    const workflowTask = await harness.rpc('pollWorkflowTaskQueue', {
      namespace: 'signals', taskQueue: { name: 'signal-queue' }, identity: 'worker',
    });
    workflowTaskToken = Buffer.from(workflowTask.taskToken).toString('base64url');
    await harness.rpc('respondWorkflowTaskCompleted', {
      namespace: 'signals', taskToken: workflowTask.taskToken, identity: 'worker',
      commands: [{
        commandType: CommandType.COMMAND_TYPE_START_TIMER,
        startTimerCommandAttributes: { timerId: 'timer-1', startToFireTimeout: { seconds: 60 } },
      }],
    });
    assert.ok(signal, 'the signal was sent during the commit');
    await signal;

    const history = await harness.rpc('getWorkflowExecutionHistory', {
      namespace: 'signals', execution: { workflowId: 'signal-race' },
    });
    assert.deepEqual(((history.history?.events ?? []) as RpcResponse[]).map(event => event.eventType), [
      EventType.EVENT_TYPE_WORKFLOW_EXECUTION_STARTED,
      EventType.EVENT_TYPE_WORKFLOW_TASK_SCHEDULED,
      EventType.EVENT_TYPE_WORKFLOW_TASK_STARTED,
      EventType.EVENT_TYPE_WORKFLOW_TASK_COMPLETED,
      EventType.EVENT_TYPE_TIMER_STARTED,
      EventType.EVENT_TYPE_WORKFLOW_EXECUTION_SIGNALED,
      EventType.EVENT_TYPE_WORKFLOW_TASK_SCHEDULED,
    ]);
    const next = await harness.rpc('pollWorkflowTaskQueue', {
      namespace: 'signals', taskQueue: { name: 'signal-queue' }, identity: 'worker',
    });
    assert.ok(next.taskToken instanceof Uint8Array, 'the signal wakes the workflow with a new workflow task');
  } finally {
    await harness.close();
  }
});
