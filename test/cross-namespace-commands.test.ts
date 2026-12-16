import assert from 'node:assert/strict';
import { mkdtempSync, rmSync, writeFileSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { test } from 'node:test';
import { Server, ServerCredentials, status, type ServiceError } from '@grpc/grpc-js';
import { WorkflowTaskCompletionPaginationConfigProvider } from '../src/history/workflow-task-completion-pagination.js';
import { TemporalWorkflowService } from '../src/history/workflow-service.js';
import { asyncifySQLiteEventStore } from '../src/persistence/sqlite-store.js';
import type { RpcOperation } from '../src/transport/grpc.js';
import { GrpcServiceProxy, type UnaryMethodDefinition } from '../src/transport/grpc-proxy.js';
import type { HistoryShardRequestRouter } from '../src/transport/history-shard-router.js';
import { internalWorkflowSourceMetadataKey } from '../src/transport/internal-request-fields.js';
import { workflowServiceDefinition } from '../src/transport/proto-service.js';
import { startInProcessService, type InProcessService } from './support/in-process-service.js';
import { command, enums, eventNames, registerNamespace, WorkflowDriver } from './support/workflow-driver.js';

async function drain(harness: InProcessService): Promise<void> {
  for (let pass = 0; pass < 20; pass++) if (await harness.service.processDueTimers() === 0) return;
  assert.fail('Background tasks did not settle');
}

for (const [name, build, cause] of [
  ['child', () => command.startChild('child', { namespace: 'target' }), 'WORKFLOW_TASK_FAILED_CAUSE_BAD_START_CHILD_EXECUTION_ATTRIBUTES'],
  ['signal', () => command.signalExternal('receiver', 'go', { namespace: 'target' }), 'WORKFLOW_TASK_FAILED_CAUSE_BAD_SIGNAL_WORKFLOW_EXECUTION_ATTRIBUTES'],
  ['cancel', () => command.cancelExternal('receiver', { namespace: 'target' }), 'WORKFLOW_TASK_FAILED_CAUSE_BAD_REQUEST_CANCEL_EXTERNAL_WORKFLOW_EXECUTION_ATTRIBUTES'],
] as const) {
  test(`cross-namespace ${name} is rejected at workflow task completion by default`, async () => {
    const harness = await startInProcessService();
    try {
      await registerNamespace(harness, 'source');
      await registerNamespace(harness, 'target');
      const source = new WorkflowDriver(harness, 'source');
      await source.start('sender');
      const task = await source.pollWorkflowTask('sender-queue');
      try {
        await source.completeWorkflowTask(task, [build()]);
      } catch (error) {
        if ((error as ServiceError).code !== status.INVALID_ARGUMENT) throw error;
      }
      const events = await source.history('sender');
      assert.deepEqual(eventNames(events).slice(-2), ['WORKFLOW_TASK_FAILED', 'WORKFLOW_TASK_SCHEDULED']);
      const failed = events.at(-2)!.workflowTaskFailedEventAttributes;
      assert.equal((enums.WorkflowTaskFailedCause as unknown as Record<number, string>)[failed.cause], cause);
      assert.match(failed.failure.message, /cross namespace commands are not allowed/);
    } finally {
      await harness.close();
    }
  });
}

for (const forwarded of [false, true]) test(`enabled cross-namespace commands ${forwarded ? 'forwarded over gRPC' : 'locally'} deliver`, async () => {
  const directory = mkdtempSync(join(tmpdir(), 'temporal-cross-namespace-'));
  const config = new WorkflowTaskCompletionPaginationConfigProvider();
  const path = join(directory, 'config.yaml');
  writeFileSync(path, 'system.enableCrossNamespaceCommands:\n  - value: true\n');
  config.watch(path);
  let proxy: GrpcServiceProxy | undefined;
  let peer: TemporalWorkflowService | undefined;
  let server: Server | undefined;
  const forwardedMethods: string[] = [];
  const router = {
    route(definition: Record<string, unknown>, method: string, operation: RpcOperation): RpcOperation {
      return (request, cancelled, context) => {
        if (!forwarded || !context?.metadata.get(internalWorkflowSourceMetadataKey).length) {
          return operation(request, cancelled, context);
        }
        assert.ok(proxy);
        forwardedMethods.push(method);
        return proxy.call(definition[method] as UnaryMethodDefinition, request, cancelled, context);
      };
    },
    close() { proxy?.close(); },
  } as unknown as HistoryShardRequestRouter;
  const harness = await startInProcessService(undefined, {
    workflowTaskCompletionPaginationConfigProvider: config, historyShardRouter: router,
  });
  try {
    if (forwarded) {
      peer = new TemporalWorkflowService(asyncifySQLiteEventStore(harness.store), {
        clusterName: 'test-cluster', runsBackgroundProcessors: false, workflowTaskCompletionPaginationConfigProvider: config,
      });
      await peer.initialize();
      server = new Server();
      server.addService(workflowServiceDefinition, peer.handlers(true));
      const port = await new Promise<number>((resolve, reject) => server!.bindAsync(
        '127.0.0.1:0', ServerCredentials.createInsecure(), (error, bound) => error ? reject(error) : resolve(bound),
      ));
      proxy = new GrpcServiceProxy(`127.0.0.1:${port}`);
    }
    await registerNamespace(harness, 'source');
    await registerNamespace(harness, 'target');
    const source = new WorkflowDriver(harness, 'source');
    const target = new WorkflowDriver(harness, 'target');
    await source.startAndComplete('parent', [command.startChild('child', {
      namespace: 'target', parentClosePolicy: enums.ParentClosePolicy.PARENT_CLOSE_POLICY_ABANDON,
    })]);
    await drain(harness);
    const parentHistory = await source.history('parent');
    const started = parentHistory.find(event => event.childWorkflowExecutionStartedEventAttributes);
    assert.equal(started?.childWorkflowExecutionStartedEventAttributes.namespace, 'target',
      `${eventNames(parentHistory).join(', ')}; forwarded ${forwardedMethods.join(', ')}`);
    const childTask = await target.pollWorkflowTask('child-queue');
    await target.completeWorkflowTask(childTask, [command.completeWorkflow('child result')]);
    await drain(harness);
    const completedHistory = await source.history('parent');
    const completed = completedHistory.find(event => event.childWorkflowExecutionCompletedEventAttributes);
    assert.equal(completed?.childWorkflowExecutionCompletedEventAttributes.namespace, 'target',
      `${eventNames(completedHistory).join(', ')}; forwarded ${forwardedMethods.join(', ')}`);

    await target.start('duplicate');
    await source.startAndComplete('duplicate-parent', [command.startChild('duplicate', { namespace: 'target' })]);
    await drain(harness);
    const duplicate = (await source.history('duplicate-parent')).find(event => event.startChildWorkflowExecutionFailedEventAttributes);
    assert.equal(duplicate?.startChildWorkflowExecutionFailedEventAttributes.cause,
      enums.StartChildWorkflowExecutionFailedCause.START_CHILD_WORKFLOW_EXECUTION_FAILED_CAUSE_WORKFLOW_ALREADY_EXISTS);

    for (const [parentId, childId, policy, terminalEvent] of [
      ['cancel-parent', 'cancel-child', enums.ParentClosePolicy.PARENT_CLOSE_POLICY_REQUEST_CANCEL, 'WORKFLOW_EXECUTION_CANCEL_REQUESTED'],
      ['terminate-parent', 'terminate-child', enums.ParentClosePolicy.PARENT_CLOSE_POLICY_TERMINATE, 'WORKFLOW_EXECUTION_TERMINATED'],
    ] as const) {
      await source.startAndComplete(parentId, [command.startChild(childId, { namespace: 'target', parentClosePolicy: policy })]);
      await drain(harness);
      const parentTask = await source.pollWorkflowTask(`${parentId}-queue`);
      await source.completeWorkflowTask(parentTask, [command.completeWorkflow()]);
      await drain(harness);
      assert.ok((await target.historyNames(childId)).includes(terminalEvent));
    }

    await target.start('receiver');
    await source.startAndComplete('sender', [
      command.signalExternal('receiver', 'go', { namespace: 'target' }),
      command.cancelExternal('receiver', { namespace: 'target' }),
    ]);
    await drain(harness);
    const received = await target.historyNames('receiver');
    assert.ok(received.includes('WORKFLOW_EXECUTION_SIGNALED'));
    assert.ok(received.includes('WORKFLOW_EXECUTION_CANCEL_REQUESTED'));
    const sent = await source.historyNames('sender');
    assert.ok(sent.includes('EXTERNAL_WORKFLOW_EXECUTION_SIGNALED'));
    assert.ok(sent.includes('EXTERNAL_WORKFLOW_EXECUTION_CANCEL_REQUESTED'));
    if (forwarded) assert.deepEqual(forwardedMethods.sort(), [
      'startWorkflowExecution', 'startWorkflowExecution', 'startWorkflowExecution', 'startWorkflowExecution', 'signalWorkflowExecution',
      'requestCancelWorkflowExecution', 'signalWorkflowExecution',
    ].sort());
  } finally {
    proxy?.close();
    if (server) await new Promise<void>(resolve => server!.tryShutdown(() => resolve()));
    await peer?.close();
    await harness.close();
    config.close();
    rmSync(directory, { recursive: true, force: true });
  }
});
