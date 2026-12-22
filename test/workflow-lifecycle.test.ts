import assert from 'node:assert/strict';
import { test } from 'node:test';
import {
  credentials,
  makeGenericClientConstructor,
  Server,
  ServerCredentials,
  status,
  type ServiceError,
} from '@grpc/grpc-js';
import { temporal } from '../src/temporal-proto.js';
import { TemporalWorkflowService } from '../src/history/workflow-service.js';
import { asyncifySQLiteEventStore, SQLiteEventStore } from '../src/persistence/sqlite-store.js';
import { workflowServiceDefinition } from '../src/transport/proto-service.js';

type RpcResponse = Record<string, any>;
type UnaryMethod = (
  request: Record<string, unknown>,
  options: { deadline: Date },
  callback: (error: ServiceError | null, response?: RpcResponse) => void,
) => unknown;

function callRpc(
  client: object,
  methodName: string,
  request: Record<string, unknown>,
): Promise<RpcResponse> {
  const method = (client as Record<string, UnaryMethod>)[methodName];
  if (!method) throw new Error(`WorkflowService client has no ${methodName} method`);
  return new Promise((resolve, reject) => {
    method.call(client, request, { deadline: new Date(Date.now() + 5_000) }, (error, response) => {
      if (error) reject(error);
      else resolve(response ?? {});
    });
  });
}

test('completes a workflow and activity over the gRPC service', async () => {
  const store = new SQLiteEventStore(':memory:', 'test-cluster');
  const service = new TemporalWorkflowService(asyncifySQLiteEventStore(store), { pollTimeoutMs: 50, clusterName: 'test-cluster' });
  await service.initialize();

  const server = new Server();
  server.addService(workflowServiceDefinition, service.handlers());
  let client: { close(): void } | undefined;
  let serverBound = false;

  try {
    const port = await new Promise<number>((resolve, reject) => {
      server.bindAsync('127.0.0.1:0', ServerCredentials.createInsecure(), (error, boundPort) => {
        if (error) reject(error);
        else {
          serverBound = true;
          resolve(boundPort);
        }
      });
    });
    const WorkflowClient = makeGenericClientConstructor(workflowServiceDefinition, 'WorkflowService');
    const rpcClient = new WorkflowClient(`127.0.0.1:${port}`, credentials.createInsecure());
    client = rpcClient;

    await callRpc(rpcClient, 'registerNamespace', {
      namespace: 'lifecycle-test',
      workflowExecutionRetentionPeriod: { seconds: 86_400 },
    });
    await callRpc(rpcClient, 'registerNamespace', {
      namespace: 'other-namespace',
      workflowExecutionRetentionPeriod: { seconds: 86_400 },
    });
    const started = await callRpc(rpcClient, 'startWorkflowExecution', {
      namespace: 'lifecycle-test',
      workflowId: 'workflow-1',
      workflowType: { name: 'lifecycle-workflow' },
      taskQueue: { name: 'workflow-queue' },
      requestId: 'start-1',
      identity: 'lifecycle-test',
    });
    const pollWorkflowRequest = {
      namespace: 'lifecycle-test',
      taskQueue: { name: 'workflow-queue' },
      identity: 'workflow-worker',
    };
    const firstWorkflowTask = await callRpc(rpcClient, 'pollWorkflowTaskQueue', pollWorkflowRequest);
    assert.ok(firstWorkflowTask.taskToken instanceof Uint8Array);

    await callRpc(rpcClient, 'respondWorkflowTaskCompleted', {
      namespace: 'lifecycle-test',
      taskToken: firstWorkflowTask.taskToken,
      identity: 'workflow-worker',
      commands: [{
        commandType: temporal.api.enums.v1.CommandType.COMMAND_TYPE_SCHEDULE_ACTIVITY_TASK,
        scheduleActivityTaskCommandAttributes: {
          activityId: 'activity-1',
          activityType: { name: 'lifecycle-activity' },
          taskQueue: { name: 'activity-queue' },
          scheduleToCloseTimeout: { seconds: 30 },
          startToCloseTimeout: { seconds: 10 },
        },
      }],
    });

    const activityTask = await callRpc(rpcClient, 'pollActivityTaskQueue', {
      namespace: 'lifecycle-test',
      taskQueue: { name: 'activity-queue' },
      identity: 'activity-worker',
    });
    assert.ok(activityTask.taskToken instanceof Uint8Array);
    await assert.rejects(callRpc(rpcClient, 'respondActivityTaskCompleted', {
      namespace: 'other-namespace',
      taskToken: activityTask.taskToken,
      identity: 'activity-worker',
    }), (error: ServiceError) => error.code === status.PERMISSION_DENIED);
    const completionRequest = {
      namespace: 'lifecycle-test',
      taskToken: activityTask.taskToken,
      identity: 'activity-worker',
      result: { payloads: [] },
    };
    const completionResults = await Promise.allSettled([
      callRpc(rpcClient, 'respondActivityTaskCompleted', completionRequest),
      callRpc(rpcClient, 'respondActivityTaskCompleted', completionRequest),
    ]);
    assert.equal(completionResults.filter(result => result.status === 'fulfilled').length, 1);
    const rejectedCompletion = completionResults.find(result => result.status === 'rejected');
    assert.ok(rejectedCompletion && rejectedCompletion.status === 'rejected');
    assert.equal((rejectedCompletion.reason as ServiceError).code, status.NOT_FOUND);

    const finalWorkflowTask = await callRpc(rpcClient, 'pollWorkflowTaskQueue', pollWorkflowRequest);
    assert.ok(finalWorkflowTask.taskToken instanceof Uint8Array);
    await callRpc(rpcClient, 'respondWorkflowTaskCompleted', {
      namespace: 'lifecycle-test',
      taskToken: finalWorkflowTask.taskToken,
      identity: 'workflow-worker',
      commands: [{
        commandType: temporal.api.enums.v1.CommandType.COMMAND_TYPE_COMPLETE_WORKFLOW_EXECUTION,
        completeWorkflowExecutionCommandAttributes: { result: { payloads: [] } },
      }],
    });

    const historyResponse = await callRpc(rpcClient, 'getWorkflowExecutionHistory', {
      namespace: 'lifecycle-test',
      execution: { workflowId: 'workflow-1', runId: started.runId },
    });
    const events = historyResponse.history?.events ?? [];
    assert.ok(events.length > 1, 'omitting maximumPageSize returns multiple history events');
    assert.ok(events.some((event: RpcResponse) =>
      event.eventType === temporal.api.enums.v1.EventType.EVENT_TYPE_ACTIVITY_TASK_COMPLETED));
    assert.ok(events.some((event: RpcResponse) =>
      event.eventType === temporal.api.enums.v1.EventType.EVENT_TYPE_WORKFLOW_EXECUTION_COMPLETED));
  } finally {
    client?.close();
    if (serverBound) await new Promise<void>(resolve => server.tryShutdown(() => resolve()));
    await service.close();
    store.close();
  }
});

test('request cancel validates the execution chain, keeps its reason and links, and deduplicates request IDs', async () => {
  const store = new SQLiteEventStore(':memory:', 'cancel-test-cluster');
  const service = new TemporalWorkflowService(asyncifySQLiteEventStore(store), { pollTimeoutMs: 50, clusterName: 'cancel-test-cluster' });
  await service.initialize();

  const server = new Server();
  server.addService(workflowServiceDefinition, service.handlers());
  let client: { close(): void } | undefined;
  let serverBound = false;

  try {
    const port = await new Promise<number>((resolve, reject) => {
      server.bindAsync('127.0.0.1:0', ServerCredentials.createInsecure(), (error, boundPort) => {
        if (error) reject(error);
        else {
          serverBound = true;
          resolve(boundPort);
        }
      });
    });
    const WorkflowClient = makeGenericClientConstructor(workflowServiceDefinition, 'WorkflowService');
    const rpcClient = new WorkflowClient(`127.0.0.1:${port}`, credentials.createInsecure());
    client = rpcClient;

    await callRpc(rpcClient, 'registerNamespace', {
      namespace: 'cancel-test',
      workflowExecutionRetentionPeriod: { seconds: 86_400 },
    });
    const started = await callRpc(rpcClient, 'startWorkflowExecution', {
      namespace: 'cancel-test',
      workflowId: 'cancel-workflow',
      workflowType: { name: 'cancel-workflow-type' },
      taskQueue: { name: 'cancel-queue' },
      requestId: 'cancel-start-1',
      identity: 'cancel-test-client',
    });
    const execution = { workflowId: 'cancel-workflow', runId: started.runId };
    await assert.rejects(callRpc(rpcClient, 'requestCancelWorkflowExecution', {
      namespace: 'cancel-test',
      workflowExecution: execution,
      requestId: 'cancel-request-wrong-chain',
      firstExecutionRunId: 'wrong-first-run-id',
      reason: 'should not be recorded',
    }), (error: ServiceError) => error.code === status.FAILED_PRECONDITION);

    const link = {
      workflowEvent: {
        namespace: 'cancel-test',
        workflowId: 'source-workflow',
        runId: 'source-run-id',
        eventRef: {
          eventId: 1,
          eventType: temporal.api.enums.v1.EventType.EVENT_TYPE_WORKFLOW_EXECUTION_STARTED,
        },
        reference: 'eventRef',
      },
      variant: 'workflowEvent',
    };
    const cancelRequest = {
      namespace: 'cancel-test',
      workflowExecution: execution,
      requestId: 'cancel-request-1',
      firstExecutionRunId: started.runId,
      reason: 'deployment is no longer needed',
      identity: 'cancel-test-client',
      links: [link],
    };
    await Promise.all([
      callRpc(rpcClient, 'requestCancelWorkflowExecution', cancelRequest),
      callRpc(rpcClient, 'requestCancelWorkflowExecution', cancelRequest),
    ]);
    // A later request with a new request ID is a no-op: cancellation is requested once per run.
    await callRpc(rpcClient, 'requestCancelWorkflowExecution', {
      ...cancelRequest, requestId: 'cancel-request-2', reason: 'repeated request',
    });

    const pendingHistory = await callRpc(rpcClient, 'getWorkflowExecutionHistory', {
      namespace: 'cancel-test',
      execution,
    });
    const cancelRequestedType = temporal.api.enums.v1.EventType.EVENT_TYPE_WORKFLOW_EXECUTION_CANCEL_REQUESTED;
    const cancelRequestedEvents = (pendingHistory.history?.events ?? []).filter((event: RpcResponse) =>
      event.eventType === cancelRequestedType);
    assert.equal(cancelRequestedEvents.length, 1);
    assert.equal(cancelRequestedEvents[0].workflowExecutionCancelRequestedEventAttributes?.cause,
      'deployment is no longer needed');

    const workflowTask = await callRpc(rpcClient, 'pollWorkflowTaskQueue', {
      namespace: 'cancel-test',
      taskQueue: { name: 'cancel-queue' },
      identity: 'cancel-test-worker',
    });
    assert.ok(workflowTask.taskToken instanceof Uint8Array);
    await callRpc(rpcClient, 'respondWorkflowTaskCompleted', {
      namespace: 'cancel-test',
      taskToken: workflowTask.taskToken,
      identity: 'cancel-test-worker',
      commands: [{
        commandType: temporal.api.enums.v1.CommandType.COMMAND_TYPE_CANCEL_WORKFLOW_EXECUTION,
        cancelWorkflowExecutionCommandAttributes: {},
      }],
    });

    const completedHistory = await callRpc(rpcClient, 'getWorkflowExecutionHistory', {
      namespace: 'cancel-test',
      execution,
    });
    const canceledType = temporal.api.enums.v1.EventType.EVENT_TYPE_WORKFLOW_EXECUTION_CANCELED;
    const canceledEvent = (completedHistory.history?.events ?? []).find((event: RpcResponse) =>
      event.eventType === canceledType);
    assert.ok(canceledEvent, 'workflow cancellation closes the execution');
    assert.equal(canceledEvent.links?.[0]?.workflowEvent?.workflowId, 'source-workflow');

    const activityId = 'cancel-activity';
    const activity = await callRpc(rpcClient, 'startActivityExecution', {
      namespace: 'cancel-test',
      activityId,
      activityType: { name: 'cancel-activity-type' },
      taskQueue: { name: 'cancel-activity-queue' },
      scheduleToCloseTimeout: { seconds: 60 },
      startToCloseTimeout: { seconds: 30 },
      requestId: 'cancel-activity-start-1',
      identity: 'cancel-test-client',
    });
    await callRpc(rpcClient, 'requestCancelActivityExecution', {
      namespace: 'cancel-test',
      activityId,
      runId: activity.runId,
      requestId: 'cancel-activity-request-1',
      reason: 'activity is no longer needed',
      identity: 'cancel-test-client',
    });
    const activityHistory = await callRpc(rpcClient, 'getWorkflowExecutionHistory', {
      namespace: 'cancel-test',
      execution: {
        workflowId: `__temporal_activity__/${Buffer.from(activityId).toString('base64url')}`,
        runId: activity.runId,
      },
    });
    const activityCancelEvent = (activityHistory.history?.events ?? []).find((event: RpcResponse) =>
      event.eventType === cancelRequestedType);
    assert.equal(activityCancelEvent?.workflowExecutionCancelRequestedEventAttributes?.cause,
      'activity is no longer needed');
    const described = await callRpc(rpcClient, 'describeActivityExecution', {
      namespace: 'cancel-test', activityId, runId: activity.runId,
    });
    assert.equal(described.info?.canceledReason, 'activity is no longer needed', 'describe reports the cancel reason');
  } finally {
    client?.close();
    if (serverBound) await new Promise<void>(resolve => server.tryShutdown(() => resolve()));
    await service.close();
    store.close();
  }
});
