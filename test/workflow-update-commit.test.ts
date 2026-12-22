import assert from 'node:assert/strict';
import { test } from 'node:test';
import {
  credentials,
  makeGenericClientConstructor,
  Server,
  ServerCredentials,
  type ClientUnaryCall,
  type ServiceError,
} from '@grpc/grpc-js';
import { temporal } from '../src/temporal-proto.js';
import { TemporalWorkflowService } from '../src/history/workflow-service.js';
import { asyncifySQLiteEventStore, SQLiteEventStore } from '../src/persistence/sqlite-store.js';
import type { NativeAsyncEventStore } from '../src/persistence/store.js';
import { workflowServiceDefinition } from '../src/transport/proto-service.js';

type RpcResponse = Record<string, any>;
type UnaryMethod = (
  request: Record<string, unknown>,
  options: { deadline: Date },
  callback: (error: ServiceError | null, response?: RpcResponse) => void,
) => unknown;

test('canceling update-with-start releases its waiting caller', async () => {
  const store = new SQLiteEventStore(':memory:', 'test-cluster');
  const service = new TemporalWorkflowService(asyncifySQLiteEventStore(store), { pollTimeoutMs: 5_000, clusterName: 'test-cluster' });
  await service.initialize();
  const server = new Server();
  server.addService(workflowServiceDefinition, service.handlers());
  let client: { close(): void } | undefined;
  let bound = false;
  try {
    const port = await new Promise<number>((resolve, reject) => server.bindAsync('127.0.0.1:0', ServerCredentials.createInsecure(),
      (error, value) => { if (error) reject(error); else { bound = true; resolve(value); } }));
    const WorkflowClient = makeGenericClientConstructor(workflowServiceDefinition, 'WorkflowService');
    const rpcClient = new WorkflowClient(`127.0.0.1:${port}`, credentials.createInsecure());
    client = rpcClient;
    const namespace = 'cancel-multi';
    await callRpc(rpcClient, 'registerNamespace', { namespace, workflowExecutionRetentionPeriod: { seconds: 86_400 } });
    const method = (rpcClient as unknown as Record<string, UnaryMethod>).executeMultiOperation!;
    let call!: ClientUnaryCall;
    const result = new Promise<void>(resolve => {
      call = method.call(rpcClient, {
        namespace,
        operations: [{ startWorkflow: {
          namespace, workflowId: 'cancel-multi', workflowType: { name: 'workflow' },
          taskQueue: { name: 'queue' }, requestId: 'start',
          workflowIdConflictPolicy: temporal.api.enums.v1.WorkflowIdConflictPolicy.WORKFLOW_ID_CONFLICT_POLICY_USE_EXISTING,
        } }, { updateWorkflow: {
          namespace, workflowExecution: { workflowId: 'cancel-multi' },
          request: { meta: { updateId: 'update' }, input: { name: 'update' } },
          waitPolicy: { lifecycleStage: temporal.api.enums.v1.UpdateWorkflowExecutionLifecycleStage.UPDATE_WORKFLOW_EXECUTION_LIFECYCLE_STAGE_COMPLETED },
        } }],
      }, { deadline: new Date(Date.now() + 8_000) }, () => resolve()) as ClientUnaryCall;
    });
    const states = (service as unknown as { workflowUpdates: Map<string, { waiters?: number }> }).workflowUpdates;
    const waitFor = async (condition: () => boolean): Promise<void> => {
      const deadline = Date.now() + 2_000;
      while (!condition()) {
        if (Date.now() >= deadline) throw new Error('Update waiter did not reach the expected state');
        await new Promise(resolve => setTimeout(resolve, 10));
      }
    };
    await waitFor(() => [...states.values()].some(state => (state.waiters ?? 0) > 0));
    call.cancel();
    await result;
    await waitFor(() => [...states.values()].every(state => !state.waiters));
  } finally {
    client?.close();
    if (bound) await new Promise<void>(resolve => server.tryShutdown(() => resolve()));
    await service.close();
    store.close();
  }
});

function callRpc(client: object, methodName: string, request: Record<string, unknown>): Promise<RpcResponse> {
  const method = (client as Record<string, UnaryMethod>)[methodName];
  if (!method) throw new Error(`WorkflowService client has no ${methodName} method`);
  return new Promise((resolve, reject) => {
    method.call(client, request, { deadline: new Date(Date.now() + 5_000) }, (error, response) => {
      if (error) reject(error);
      else resolve(response ?? {});
    });
  });
}

test('Update and Poll wait for Workflow Update acceptance to commit', async () => {
  const store = new SQLiteEventStore(':memory:', 'test-cluster');
  let releaseCommit!: () => void;
  let signalCommitStarted!: () => void;
  const commitGate = new Promise<void>(resolve => { releaseCommit = resolve; });
  const commitStarted = new Promise<void>(resolve => { signalCommitStarted = resolve; });
  let commitBlocked = false;
  const baseAsyncStore = asyncifySQLiteEventStore(store);
  const asyncStore = new Proxy(baseAsyncStore, {
    get(target, property, receiver) {
      const value = Reflect.get(target, property, receiver) as unknown;
      if (property !== 'completeTaskAndAppendHistory' || typeof value !== 'function') return value;
      return async (...args: unknown[]) => {
        if (!commitBlocked) {
          commitBlocked = true;
          signalCommitStarted();
          await commitGate;
        }
        return Reflect.apply(value, target, args);
      };
    },
  }) as unknown as NativeAsyncEventStore;
  const service = new TemporalWorkflowService(asyncStore, { pollTimeoutMs: 5_000, clusterName: 'test-cluster' });
  await service.initialize();

  const server = new Server();
  server.addService(workflowServiceDefinition, service.handlers());
  let client: { close(): void } | undefined;
  let serverBound = false;
  const pendingCalls: Promise<unknown>[] = [];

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
    const namespace = 'workflow-update-commit-test';
    const workflowId = 'workflow-1';
    const updateId = 'update-1';
    const execution: Record<string, unknown> = { workflowId };
    const updateRequest = {
      namespace,
      workflowExecution: execution,
      request: { meta: { updateId }, input: { name: 'test-update', args: { payloads: [] } } },
    };
    const updateStages = temporal.api.enums.v1.UpdateWorkflowExecutionLifecycleStage;
    await callRpc(rpcClient, 'registerNamespace', {
      namespace,
      workflowExecutionRetentionPeriod: { seconds: 86_400 },
    });
    const started = await callRpc(rpcClient, 'startWorkflowExecution', {
      namespace,
      workflowId,
      workflowType: { name: 'update-commit-workflow' },
      taskQueue: { name: 'workflow-queue' },
      requestId: 'start-1',
    });
    execution.runId = started.runId;

    let initialUpdateSettled = false;
    const initialUpdate = callRpc(rpcClient, 'updateWorkflowExecution', {
      ...updateRequest,
      waitPolicy: { lifecycleStage: updateStages.UPDATE_WORKFLOW_EXECUTION_LIFECYCLE_STAGE_ACCEPTED },
    }).then(value => { initialUpdateSettled = true; return value; }, error => { initialUpdateSettled = true; throw error; });
    pendingCalls.push(initialUpdate);
    const updateStates = (service as unknown as { workflowUpdates: Map<string, { updateId: string }> }).workflowUpdates;
    const admissionDeadline = Date.now() + 1_000;
    while (![...updateStates.values()].some(state => state.updateId === updateId)) {
      if (Date.now() >= admissionDeadline) throw new Error('Update request was not admitted');
      await new Promise(resolve => setTimeout(resolve, 5));
    }

    const workflowTask = await callRpc(rpcClient, 'pollWorkflowTaskQueue', {
      namespace,
      taskQueue: { name: 'workflow-queue' },
      identity: 'workflow-worker',
    });
    const updateMessage = workflowTask.messages?.find((message: RpcResponse) => message.protocolInstanceId === updateId);
    assert.ok(updateMessage, 'workflow task includes the admitted update request');
    assert.equal(updateMessage.body?.type_url, 'type.googleapis.com/temporal.api.update.v1.Request');

    const acceptance = temporal.api.update.v1.Acceptance.encode({
      acceptedRequestMessageId: updateMessage.id,
      acceptedRequestSequencingEventId: updateMessage.eventId ?? 0,
    }).finish();
    const completionCall = callRpc(rpcClient, 'respondWorkflowTaskCompleted', {
      namespace,
      taskToken: workflowTask.taskToken,
      identity: 'workflow-worker',
      messages: [{
        id: 'acceptance-1',
        protocolInstanceId: updateId,
        body: {
          type_url: 'type.googleapis.com/temporal.api.update.v1.Acceptance',
          value: acceptance,
        },
      }],
      commands: [{
        commandType: temporal.api.enums.v1.CommandType.COMMAND_TYPE_PROTOCOL_MESSAGE,
        protocolMessageCommandAttributes: { messageId: 'acceptance-1' },
      }],
    });
    pendingCalls.push(completionCall);
    await commitStarted;

    let updateSettled = false;
    let pollSettled = false;
    const waitingUpdate = callRpc(rpcClient, 'updateWorkflowExecution', {
      ...updateRequest,
      waitPolicy: { lifecycleStage: updateStages.UPDATE_WORKFLOW_EXECUTION_LIFECYCLE_STAGE_ACCEPTED },
    }).then(value => { updateSettled = true; return value; }, error => { updateSettled = true; throw error; });
    const waitingPoll = callRpc(rpcClient, 'pollWorkflowExecutionUpdate', {
      namespace,
      updateRef: { workflowExecution: execution, updateId },
      waitPolicy: { lifecycleStage: updateStages.UPDATE_WORKFLOW_EXECUTION_LIFECYCLE_STAGE_ACCEPTED },
    }).then(value => { pollSettled = true; return value; }, error => { pollSettled = true; throw error; });
    pendingCalls.push(waitingUpdate, waitingPoll);

    await new Promise(resolve => setTimeout(resolve, 60));
    assert.equal(initialUpdateSettled, false, 'original Update does not expose provisional acceptance');
    assert.equal(updateSettled, false, 'Update does not expose provisional acceptance');
    assert.equal(pollSettled, false, 'Poll does not expose provisional acceptance');

    releaseCommit();
    await completionCall;
    const [updateResult, pollResult] = await Promise.all([waitingUpdate, waitingPoll]);
    assert.equal(updateResult.stage, updateStages.UPDATE_WORKFLOW_EXECUTION_LIFECYCLE_STAGE_ACCEPTED);
    assert.equal(pollResult.stage, updateStages.UPDATE_WORKFLOW_EXECUTION_LIFECYCLE_STAGE_ACCEPTED);
  } finally {
    releaseCommit();
    await Promise.allSettled(pendingCalls);
    client?.close();
    if (serverBound) await new Promise<void>(resolve => server.tryShutdown(() => resolve()));
    await service.close();
    store.close();
  }
});
