import assert from 'node:assert/strict';
import { test } from 'node:test';
import { WorkflowHistoryConflictError } from '../src/domain.js';
import { decodeHistoryEvent, EventType } from '../src/history/events.js';
import { interposeOnce, startInProcessService, type InProcessService } from './support/in-process-service.js';
import { command, eventNames, registerNamespace, WorkflowDriver } from './support/workflow-driver.js';

for (const kind of ['signal', 'cancel'] as const) {
  for (const reuse of [false, true]) for (const alreadyCancelled of kind === 'cancel' ? [false, true] : [false]) {
    test(`an external ${kind} resolves when the target ${reuse ? 'is reused' : 'closes'} after ${alreadyCancelled ? 'a prior cancellation' : 'delivery'}`, async () => {
      const resolutionType = kind === 'signal'
        ? EventType.EVENT_TYPE_EXTERNAL_WORKFLOW_EXECUTION_SIGNALED
        : EventType.EVENT_TYPE_EXTERNAL_WORKFLOW_EXECUTION_CANCEL_REQUESTED;
      let interrupted = false;
      const harness: InProcessService = await startInProcessService(interposeOnce('completeTaskAndAppendHistory', args => {
        const events = args[2];
        return Array.isArray(events) && events.some((data: Uint8Array) => decodeHistoryEvent(data).eventType === resolutionType);
      }, async () => {
        interrupted = true;
        await harness.rpc('terminateWorkflowExecution', {
          namespace: 'external-retry', workflowExecution: { workflowId: 'receiver' }, reason: 'Close after delivery',
        });
        if (reuse) await new WorkflowDriver(harness, 'external-retry').start('receiver');
        throw new WorkflowHistoryConflictError(1, 2);
      }));
      try {
        await registerNamespace(harness, 'external-retry');
        const driver = new WorkflowDriver(harness, 'external-retry');
        await driver.start('receiver');
        if (alreadyCancelled) await driver.rpc('requestCancelWorkflowExecution', {
          workflowExecution: { workflowId: 'receiver' }, requestId: 'prior-cancel',
        });
        await driver.start('sender');
        const task = await driver.pollWorkflowTask('sender-queue');
        await driver.completeWorkflowTask(task, [kind === 'signal'
          ? command.signalExternal('receiver', 'go') : command.cancelExternal('receiver')]);
        await harness.service.processDueTimers();
        assert.equal(interrupted, true);
        const events = await driver.history('sender');
        assert.ok(events.some(event => event.eventType === resolutionType), eventNames(events).join(', '));
        if (reuse) assert.deepEqual(await driver.historyNames('receiver'), ['WORKFLOW_EXECUTION_STARTED', 'WORKFLOW_TASK_SCHEDULED']);
      } finally {
        await harness.close();
      }
    });
  }
}

for (const kind of ['signal', 'cancel'] as const) {
  test(`an external ${kind} fails when the target closes before delivery`, async () => {
    const harness: InProcessService = await startInProcessService(interposeOnce('appendSignalHistory', args => {
      const claim = args[5] as { requestType?: string } | undefined;
      return claim?.requestType === 'external-workflow-target-claim';
    }, async () => {
      await harness.rpc('terminateWorkflowExecution', {
        namespace: 'external-close', workflowExecution: { workflowId: 'receiver' }, reason: 'Close before delivery',
      });
    }));
    try {
      await registerNamespace(harness, 'external-close');
      const driver = new WorkflowDriver(harness, 'external-close');
      await driver.start('receiver');
      await driver.start('sender');
      const task = await driver.pollWorkflowTask('sender-queue');
      await driver.completeWorkflowTask(task, [kind === 'signal'
        ? command.signalExternal('receiver', 'go') : command.cancelExternal('receiver')]);
      await harness.service.processDueTimers();
      const names = await driver.historyNames('sender');
      assert.ok(names.includes(kind === 'signal'
        ? 'SIGNAL_EXTERNAL_WORKFLOW_EXECUTION_FAILED' : 'REQUEST_CANCEL_EXTERNAL_WORKFLOW_EXECUTION_FAILED'), names.join(', '));
    } finally {
      await harness.close();
    }
  });
}
