import assert from 'node:assert/strict';
import { test } from 'node:test';
import {
  credentials,
  makeGenericClientConstructor,
  Server,
  ServerCredentials,
  type ServiceError,
} from '@grpc/grpc-js';
import type { temporal as Temporal } from '@temporalio/proto';
import { historyEvent } from '../src/history/events.js';
import { TemporalWorkflowService } from '../src/history/workflow-service.js';
import { asyncifySQLiteEventStore, SQLiteEventStore } from '../src/persistence/sqlite-store.js';
import { temporal, temporalProtoRoot } from '../src/temporal-proto.js';
import { defaultWorkflowUpdateLimits, type WorkflowUpdateLimitProvider } from '../src/history/workflow-update-limits.js';
import { workflowServiceDefinition } from '../src/transport/proto-service.js';
import type { InProcessService } from './support/in-process-service.js';
import {
  CommandType,
  command,
  decodePayloads,
  enums,
  eventNames,
  expectRpcError,
  jsonPayloads,
  registerNamespace,
  status,
  withDriver,
  WorkflowDriver,
  type RpcResponse,
} from './support/workflow-driver.js';

const Stage = enums.UpdateWorkflowExecutionLifecycleStage;
const ADMITTED = Stage.UPDATE_WORKFLOW_EXECUTION_LIFECYCLE_STAGE_ADMITTED;
const ACCEPTED = Stage.UPDATE_WORKFLOW_EXECUTION_LIFECYCLE_STAGE_ACCEPTED;
const COMPLETED = Stage.UPDATE_WORKFLOW_EXECUTION_LIFECYCLE_STAGE_COMPLETED;
const UPDATE_TYPE_URL = 'type.googleapis.com/temporal.api.update.v1.';

type UnaryMethod = (
  request: Record<string, unknown>,
  options: { deadline: Date },
  callback: (error: ServiceError | null, response?: RpcResponse) => void,
) => unknown;

/**
 * The shared harness long-polls for 50ms, so an Update call returns ADMITTED (the server's long-poll
 * timeout) before a worker can answer. Tests where the caller must still be waiting when the worker
 * responds use this copy of the harness with a longer long-poll; they never poll an empty queue.
 */
async function startLongPollHarness(
  pollTimeoutMs = 4_000,
  workflowUpdateLimitProvider?: WorkflowUpdateLimitProvider,
): Promise<InProcessService> {
  const store = new SQLiteEventStore(':memory:', 'test-cluster');
  const service = new TemporalWorkflowService(asyncifySQLiteEventStore(store), {
    pollTimeoutMs,
    clusterName: 'test-cluster',
    ...(workflowUpdateLimitProvider ? { workflowUpdateLimitProvider } : {}),
  });
  await service.initialize();
  const server = new Server();
  server.addService(workflowServiceDefinition, service.handlers());
  const port = await new Promise<number>((resolve, reject) => {
    server.bindAsync('127.0.0.1:0', ServerCredentials.createInsecure(), (error, boundPort) => {
      if (error) reject(error);
      else resolve(boundPort);
    });
  });
  const WorkflowClient = makeGenericClientConstructor(workflowServiceDefinition, 'WorkflowService');
  const client = new WorkflowClient(`127.0.0.1:${port}`, credentials.createInsecure());
  return {
    store,
    service,
    rpc(methodName, request) {
      const method = (client as unknown as Record<string, UnaryMethod>)[methodName];
      if (!method) throw new Error(`WorkflowService client has no ${methodName} method`);
      return new Promise((resolve, reject) => {
        method.call(client, request, { deadline: new Date(Date.now() + 5_000) }, (error, response) => {
          if (error) reject(error);
          else resolve(response ?? {});
        });
      });
    },
    async close() {
      client.close();
      await new Promise<void>(resolve => server.tryShutdown(() => resolve()));
      await service.close();
      store.close();
    },
  };
}

/**
 * Runs `body` against a long-poll harness. `track` registers in-flight calls so they settle (at the
 * latest at the server's long-poll timeout) before the harness closes, even if an assertion fails.
 */
async function withLongPollDriver(
  namespace: string,
  body: (driver: WorkflowDriver, track: <T>(promise: Promise<T>) => Promise<T>) => Promise<void>,
  workflowUpdateLimitProvider?: WorkflowUpdateLimitProvider,
): Promise<void> {
  const harness = await startLongPollHarness(4_000, workflowUpdateLimitProvider);
  const pending: Promise<unknown>[] = [];
  const track = <T>(promise: Promise<T>): Promise<T> => {
    promise.catch(() => undefined);
    pending.push(promise);
    return promise;
  };
  try {
    await registerNamespace(harness, namespace);
    await body(new WorkflowDriver(harness, namespace), track);
  } finally {
    await Promise.allSettled(pending);
    await harness.close();
  }
}

function updateRequest(
  workflowId: string,
  updateId: string,
  lifecycleStage: number,
  input: Record<string, unknown> = { name: 'setValue', args: jsonPayloads(42) },
): Record<string, unknown> {
  return {
    workflowExecution: { workflowId },
    request: { meta: { updateId, identity: 'update-client' }, input },
    waitPolicy: { lifecycleStage },
    identity: 'update-client',
  };
}

function requestMessages(task: RpcResponse): RpcResponse[] {
  return (task.messages as RpcResponse[]).filter(message => message.body?.type_url === `${UPDATE_TYPE_URL}Request`);
}

function decodeRequest(message: RpcResponse): RpcResponse {
  return temporal.api.update.v1.Request.decode(message.body.value as Uint8Array) as unknown as RpcResponse;
}

function protocolMessage(id: string, protocolInstanceId: string, type: string, value: Uint8Array): Record<string, unknown> {
  return { id, protocolInstanceId, body: { type_url: `${UPDATE_TYPE_URL}${type}`, value } };
}

function acceptance(request: RpcResponse, id = `${request.protocolInstanceId}/accept`): Record<string, unknown> {
  return protocolMessage(id, String(request.protocolInstanceId), 'Acceptance', temporal.api.update.v1.Acceptance.encode({
    acceptedRequestMessageId: request.id,
    acceptedRequestSequencingEventId: request.eventId ?? 0,
  }).finish());
}

function success(updateId: string, ...values: unknown[]): Record<string, unknown> {
  return protocolMessage(`${updateId}/complete`, updateId, 'Response', temporal.api.update.v1.Response.encode({
    meta: { updateId },
    outcome: { success: jsonPayloads(...values) },
  }).finish());
}

function rejection(request: RpcResponse, message: string): Record<string, unknown> {
  return protocolMessage(`${request.protocolInstanceId}/reject`, String(request.protocolInstanceId), 'Rejection',
    temporal.api.update.v1.Rejection.encode({
      rejectedRequestMessageId: request.id,
      rejectedRequestSequencingEventId: request.eventId ?? 0,
      failure: { message, applicationFailureInfo: { type: 'ValidationError', nonRetryable: true } },
    }).finish());
}

/** One PROTOCOL_MESSAGE command per message, in order, as current SDKs send them. */
function protocolCommands(...messages: Array<Record<string, unknown>>): Array<Record<string, unknown>> {
  return messages.map(message => ({
    commandType: CommandType.COMMAND_TYPE_PROTOCOL_MESSAGE,
    protocolMessageCommandAttributes: { messageId: message.id },
  }));
}

function attributesOf(events: RpcResponse[], eventId: number, field: string): RpcResponse {
  const event = events.find(candidate => Number(candidate.eventId) === eventId);
  assert.ok(event?.[field], `event ${eventId} has ${field}`);
  return event[field] as RpcResponse;
}

const IDLE_HISTORY = ['WORKFLOW_EXECUTION_STARTED', 'WORKFLOW_TASK_SCHEDULED', 'WORKFLOW_TASK_STARTED', 'WORKFLOW_TASK_COMPLETED'];
const UPDATE_TASK_COMPLETED = ['WORKFLOW_TASK_SCHEDULED', 'WORKFLOW_TASK_STARTED', 'WORKFLOW_TASK_COMPLETED'];

test('a durable admission after task start wakes the workflow once without a registry entry', async () => {
  await withDriver('updates', async driver => {
    const { store } = driver.harness;
    const workflowId = 'late-admission';
    const runId = await driver.start(workflowId);
    const task = await driver.pollWorkflowTask('late-admission-queue');
    const key = { namespaceId: store.getNamespaceByName('updates')!.id, workflowId, runId };
    // Simulate a durable admission absent from this process's in-memory Update registry.
    store.appendHistory(key, [historyEvent(Number(task.startedEventId) + 1,
      enums.EventType.EVENT_TYPE_WORKFLOW_EXECUTION_UPDATE_ADMITTED, 'workflowExecutionUpdateAdmittedEventAttributes',
      { request: { meta: { updateId: 'late' }, input: { name: 'rename' } } })]);
    await driver.completeWorkflowTask(task);
    const next = await driver.pollWorkflowTask('late-admission-queue');
    await driver.completeWorkflowTask(next);
    const history = await driver.history(workflowId, runId);
    assert.equal(history.filter(event => event.workflowTaskScheduledEventAttributes).length, 2);
  });
});

test('an in-memory Update admitted after task start is delivered on the next task', async () => {
  await withDriver('updates', async driver => {
    const workflowId = 'late-request';
    await driver.start(workflowId);
    const task = await driver.pollWorkflowTask('late-request-queue');
    const update = await driver.rpc('updateWorkflowExecution', updateRequest(workflowId, 'late', ADMITTED));
    assert.equal(update.stage, ADMITTED);
    await driver.completeWorkflowTask(task);
    const next = await driver.pollWorkflowTask('late-request-queue');
    const requests = requestMessages(next);
    assert.deepEqual(requests.map(message => message.protocolInstanceId), ['late']);
    const messages = [acceptance(requests[0]!), success('late', 'ok')];
    await driver.completeWorkflowTask(next, protocolCommands(...messages), { messages });
    assert.deepEqual(await driver.historyNames(workflowId), [
      ...IDLE_HISTORY, ...UPDATE_TASK_COMPLETED, 'WORKFLOW_EXECUTION_UPDATE_ACCEPTED', 'WORKFLOW_EXECUTION_UPDATE_COMPLETED',
    ]);
  });
});

test('an Update at the in-flight payload limit is rejected', async () => {
  const workflowId = 'wf-payload-limit';
  const id = 'payload-limit';
  const request = updateRequest(workflowId, id, ADMITTED);
  const payloadLimit = temporal.api.update.v1.Request.encode(request.request as Temporal.api.update.v1.IRequest)
    .finish().byteLength + Buffer.byteLength(id, 'utf8') * 2;
  const limitProvider: WorkflowUpdateLimitProvider = () => ({
    ...defaultWorkflowUpdateLimits,
    maxInFlightUpdatePayloads: payloadLimit,
  });

  await withLongPollDriver('updates-payload-limit', async driver => {
    await driver.startAndComplete(workflowId, []);
    await expectRpcError(
      driver.rpc('updateWorkflowExecution', request),
      status.RESOURCE_EXHAUSTED,
      /limit on total payload size of in-flight updates/,
    );
    assert.deepEqual(await driver.historyNames(workflowId), IDLE_HISTORY,
      'an Update rejected at the payload limit is not admitted');
  }, limitProvider);
});

test('a new Update fails fast while repeated Workflow Task failures leave the workflow unready', async () => {
  await withDriver('updates-task-failures', async driver => {
    const workflowId = 'wf-task-failures';
    const taskQueue = `${workflowId}-queue`;
    await driver.start(workflowId);
    for (let attempt = 1; attempt <= 2; attempt++) {
      const task = await driver.pollWorkflowTask(taskQueue);
      assert.equal(task.attempt, attempt);
      await driver.rpc('respondWorkflowTaskFailed', {
        taskToken: task.taskToken, identity: 'workflow-worker', cause: 1,
      });
    }

    const historyBefore = await driver.historyNames(workflowId);
    await expectRpcError(
      driver.rpc('updateWorkflowExecution', updateRequest(workflowId, 'not-ready', ADMITTED)),
      status.FAILED_PRECONDITION,
      /Workflow Task in failed state/,
    );
    assert.deepEqual(await driver.historyNames(workflowId), historyBefore,
      'an Update rejected while its workflow is unready is not admitted');
  });
});

test('the in-flight payload limit counts resident Any-wrapped requests', async () => {
  const workflowId = 'wf-payload-resident';
  const existingId = 'existing-update';
  const candidateId = 'candidate-update';
  const existingRequest = updateRequest(workflowId, existingId, ADMITTED);
  const candidateRequest = updateRequest(workflowId, candidateId, ADMITTED);
  const requestTypeUrl = 'type.googleapis.com/temporal.api.update.v1.Request';
  const existingRequestBytes = temporal.api.update.v1.Request.encode(
    existingRequest.request as Temporal.api.update.v1.IRequest,
  ).finish();
  const residentRequestBytes = temporalProtoRoot.google.protobuf.Any.encode({
    type_url: requestTypeUrl,
    value: existingRequestBytes,
  }).finish().byteLength;
  const existingUsage = Buffer.byteLength(existingId, 'utf8') * 2 + residentRequestBytes;
  const candidateUsage = temporal.api.update.v1.Request.encode(
    candidateRequest.request as Temporal.api.update.v1.IRequest,
  ).finish().byteLength + Buffer.byteLength(candidateId, 'utf8') * 2;
  const limitProvider: WorkflowUpdateLimitProvider = () => ({
    ...defaultWorkflowUpdateLimits,
    maxInFlightUpdatePayloads: existingUsage + candidateUsage,
  });

  await withLongPollDriver('updates-payload-resident', async driver => {
    await driver.startAndComplete(workflowId, []);
    assert.equal((await driver.rpc('updateWorkflowExecution', existingRequest)).stage, ADMITTED);
    await expectRpcError(
      driver.rpc('updateWorkflowExecution', candidateRequest),
      status.RESOURCE_EXHAUSTED,
      /limit on total payload size of in-flight updates/,
    );
  }, limitProvider);
});

test('Update payload usage follows whether the registry retains the request after a history read', async () => {
  const workflowId = 'wf-payload-recovered';
  const recoveredId = 'recovered-update';
  const request = updateRequest(workflowId, recoveredId, ADMITTED).request as Temporal.api.update.v1.IRequest;
  const requestBytes = temporal.api.update.v1.Request.encode(request).finish();
  const requestPayloadBytes = requestBytes.byteLength;
  const idBytes = Buffer.byteLength(recoveredId, 'utf8');
  const state = {
    key: { namespaceId: 'test-namespace', workflowId, runId: 'test-run' },
    updateId: recoveredId,
    request,
    stage: ADMITTED,
  };
  const summary = {
    usage: { total: 1, inFlight: 1, payloadBytes: idBytes * 2 + requestPayloadBytes },
    trackedUpdateStates: new Map([[recoveredId, {
      stage: 'admitted' as const,
      rejected: false,
      requestPayloadBytes,
    }]]),
    localStates: [state],
  };

  await withLongPollDriver('updates-payload-recovered', async driver => {
    const updateService = (driver.harness.service as unknown as {
      updates: { workflowUpdateUsageFromSummary: (value: unknown) => { payloadBytes: number } };
    }).updates;
    assert.equal(updateService.workflowUpdateUsageFromSummary(summary).payloadBytes, idBytes * 2,
      'a request restored from durable history does not consume registry payload bytes');

    const residentSummary = {
      ...summary,
      localStates: [{ ...state, requestPayloadInRegistry: true }],
    };
    const wrappedRequestBytes = temporalProtoRoot.google.protobuf.Any.encode({
      type_url: 'type.googleapis.com/temporal.api.update.v1.Request',
      value: requestBytes,
    }).finish().byteLength;
    assert.equal(updateService.workflowUpdateUsageFromSummary(residentSummary).payloadBytes,
      idBytes * 2 + wrappedRequestBytes,
      'a request retained by the live registry includes its Any envelope');
  });
});

test('an update the worker accepts and completes records ACCEPTED/COMPLETED events and returns the outcome to the waiting caller', async () => {
  await withLongPollDriver('updates-happy', async (driver, track) => {
    const { runId, taskQueue } = await driver.startAndComplete('wf-update', []);
    const update = track(driver.rpc('updateWorkflowExecution', updateRequest('wf-update', 'set-1', COMPLETED)));

    const task = await driver.pollWorkflowTask(taskQueue);
    assert.deepEqual(eventNames(task.history.events), [...IDLE_HISTORY, 'WORKFLOW_TASK_SCHEDULED', 'WORKFLOW_TASK_STARTED'],
      'the update is delivered on a new workflow task');
    assert.equal(Number(task.startedEventId), 6);
    const requests = requestMessages(task);
    assert.equal(requests.length, 1);
    const request = requests[0]!;
    assert.equal(request.protocolInstanceId, 'set-1');
    assert.equal(Number(request.eventId), Number(task.startedEventId) - 1,
      'the update is sequenced immediately before the workflow task starts');
    assert.equal(request.id, 'set-1/request');
    const decoded = decodeRequest(request);
    assert.equal(decoded.meta.updateId, 'set-1');
    assert.equal(decoded.input.name, 'setValue');
    assert.deepEqual(decodePayloads(decoded.input.args), [42]);

    const messages = [acceptance(request), success('set-1', 'value-set')];
    await driver.completeWorkflowTask(task, protocolCommands(...messages), { messages });

    const result = await update;
    assert.equal(result.stage, COMPLETED);
    assert.deepEqual(decodePayloads(result.outcome.success), ['value-set']);
    assert.equal(result.outcome.failure, null);
    assert.equal(result.updateRef.updateId, 'set-1');
    assert.equal(result.updateRef.workflowExecution.workflowId, 'wf-update');
    assert.equal(result.updateRef.workflowExecution.runId, runId);

    const history = await driver.history('wf-update');
    assert.deepEqual(eventNames(history), [
      ...IDLE_HISTORY, ...UPDATE_TASK_COMPLETED,
      'WORKFLOW_EXECUTION_UPDATE_ACCEPTED', 'WORKFLOW_EXECUTION_UPDATE_COMPLETED',
    ]);
    const taskCompleted = attributesOf(history, 7, 'workflowTaskCompletedEventAttributes');
    assert.equal(Number(taskCompleted.scheduledEventId), 5);
    assert.equal(Number(taskCompleted.startedEventId), 6);
    const accepted = attributesOf(history, 8, 'workflowExecutionUpdateAcceptedEventAttributes');
    assert.equal(accepted.protocolInstanceId, 'set-1');
    assert.equal(accepted.acceptedRequestMessageId, request.id);
    assert.equal(Number(accepted.acceptedRequestSequencingEventId), Number(request.eventId ?? 0));
    assert.equal(accepted.acceptedRequest.meta.updateId, 'set-1');
    assert.equal(accepted.acceptedRequest.input.name, 'setValue');
    assert.deepEqual(decodePayloads(accepted.acceptedRequest.input.args), [42]);
    const completed = attributesOf(history, 9, 'workflowExecutionUpdateCompletedEventAttributes');
    assert.equal(completed.meta.updateId, 'set-1');
    assert.equal(Number(completed.acceptedEventId), 8);
    assert.deepEqual(decodePayloads(completed.outcome.success), ['value-set']);
  });
});

test('waitPolicy ACCEPTED returns at acceptance; the update completes in a later workflow task referencing the accepted event', async () => {
  await withLongPollDriver('updates-accepted', async (driver, track) => {
    const { runId, taskQueue } = await driver.startAndComplete('wf-accept', []);
    const update = track(driver.rpc('updateWorkflowExecution', updateRequest('wf-accept', 'two-step', ACCEPTED)));
    const task = await driver.pollWorkflowTask(taskQueue);
    const accept = acceptance(requestMessages(task)[0]!);
    await driver.completeWorkflowTask(task, protocolCommands(accept), { messages: [accept] });

    const accepted = await update;
    assert.equal(accepted.stage, ACCEPTED);
    assert.equal(accepted.outcome, null);
    assert.deepEqual(await driver.historyNames('wf-accept'), [
      ...IDLE_HISTORY, ...UPDATE_TASK_COMPLETED, 'WORKFLOW_EXECUTION_UPDATE_ACCEPTED',
    ]);
    const updateRef = { workflowExecution: { workflowId: 'wf-accept', runId }, updateId: 'two-step' };
    const polled = await driver.rpc('pollWorkflowExecutionUpdate', { updateRef });
    assert.equal(polled.stage, ACCEPTED, 'polling without a wait policy reports the current stage');
    assert.equal(polled.outcome, null);
    assert.equal(polled.updateRef.updateId, 'two-step');
    assert.equal(polled.updateRef.workflowExecution.workflowId, 'wf-accept');
    assert.equal(polled.updateRef.workflowExecution.runId, runId);

    await driver.rpc('signalWorkflowExecution', {
      workflowExecution: { workflowId: 'wf-accept' }, signalName: 'finish', identity: 'client', requestId: 'signal-1',
    });
    const next = await driver.pollWorkflowTask(taskQueue);
    assert.equal(requestMessages(next).length, 0, 'an accepted update is not redelivered');
    const completion = track(driver.rpc('pollWorkflowExecutionUpdate', { updateRef, waitPolicy: { lifecycleStage: COMPLETED } }));
    const response = success('two-step', 'finished');
    await driver.completeWorkflowTask(next, protocolCommands(response), { messages: [response] });

    const completed = await completion;
    assert.equal(completed.stage, COMPLETED);
    assert.deepEqual(decodePayloads(completed.outcome.success), ['finished']);
    const history = await driver.history('wf-accept');
    assert.deepEqual(eventNames(history), [
      ...IDLE_HISTORY, ...UPDATE_TASK_COMPLETED, 'WORKFLOW_EXECUTION_UPDATE_ACCEPTED',
      'WORKFLOW_EXECUTION_SIGNALED', ...UPDATE_TASK_COMPLETED, 'WORKFLOW_EXECUTION_UPDATE_COMPLETED',
    ]);
    const completedEvent = attributesOf(history, 13, 'workflowExecutionUpdateCompletedEventAttributes');
    assert.equal(Number(completedEvent.acceptedEventId), 8);
    assert.equal(completedEvent.meta.updateId, 'two-step');
  });
});

test('a rejected update returns its failure outcome and its speculative workflow task leaves no trace in history', async () => {
  await withLongPollDriver('updates-rejected', async (driver, track) => {
    const { runId, taskQueue } = await driver.startAndComplete('wf-reject', []);
    const update = track(driver.rpc('updateWorkflowExecution', updateRequest('wf-reject', 'bad-value', COMPLETED)));
    const task = await driver.pollWorkflowTask(taskQueue);
    const reject = rejection(requestMessages(task)[0]!, 'value out of range');
    const completion = await driver.completeWorkflowTask(task, protocolCommands(reject), { messages: [reject] });
    assert.equal(Number(completion.resetHistoryEventId), 3,
      'the dropped speculative task tells the worker to reset to the last completed workflow task');

    const result = await update;
    assert.equal(result.stage, COMPLETED);
    assert.equal(result.outcome.success, null);
    assert.equal(result.outcome.failure.message, 'value out of range');
    assert.equal(result.outcome.failure.applicationFailureInfo.type, 'ValidationError');
    assert.equal(result.updateRef.updateId, 'bad-value');

    assert.deepEqual(await driver.historyNames('wf-reject'), IDLE_HISTORY);
    assert.equal((await driver.describe('wf-reject')).pendingWorkflowTask, null);
    await expectRpcError(driver.rpc('pollWorkflowExecutionUpdate', {
      updateRef: { workflowExecution: { workflowId: 'wf-reject', runId }, updateId: 'bad-value' },
    }), status.NOT_FOUND);
  });
});

test('an update can complete after the task delivery state is lost', async () => {
  for (const useCommands of [true, false]) {
    await withLongPollDriver(`updates-recovered-${useCommands}`, async (driver, track) => {
      const { taskQueue } = await driver.startAndComplete('wf-recovered', []);
      const update = track(driver.rpc('updateWorkflowExecution', updateRequest('wf-recovered', 'recovered', COMPLETED)));
      const task = await driver.pollWorkflowTask(taskQueue);
      const request = requestMessages(task)[0]!;
      const states = (driver.harness.service as unknown as {
        workflowUpdates: Map<string, { sentSequencingEventId?: number }>;
      }).workflowUpdates;
      for (const [key, state] of states) {
        const { sentSequencingEventId: _sequence, ...recovered } = state;
        states.set(key, recovered);
      }
      const messages = [acceptance(request), success('recovered', 'done')];
      await driver.completeWorkflowTask(task, useCommands ? protocolCommands(...messages) : [], { messages });
      assert.equal((await update).stage, COMPLETED);
    });
  }
});

test('polling an admitted update resolves the execution reference', async () => {
  await withLongPollDriver('updates-poll-admitted', async (driver, track) => {
    const { runId, taskQueue } = await driver.startAndComplete('wf-admitted', []);
    const admitted = await driver.rpc('updateWorkflowExecution', updateRequest('wf-admitted', 'pending', ADMITTED));
    const polled = await driver.rpc('pollWorkflowExecutionUpdate', {
      updateRef: { workflowExecution: { workflowId: 'wf-admitted' }, updateId: 'pending' },
    });
    assert.equal(admitted.stage, ADMITTED);
    assert.equal(polled.stage, ADMITTED);
    assert.equal(polled.updateRef.workflowExecution.runId, runId);
    const completion = track(driver.rpc('pollWorkflowExecutionUpdate', {
      updateRef: admitted.updateRef, waitPolicy: { lifecycleStage: COMPLETED },
    }));
    const task = await driver.pollWorkflowTask(taskQueue);
    const messages = [acceptance(requestMessages(task)[0]!), success('pending', 'done')];
    await driver.completeWorkflowTask(task, protocolCommands(...messages), { messages });
    assert.equal((await completion).stage, COMPLETED);
  });
});

test('a rejection resolves a caller waiting for ACCEPTED with the failure outcome and stage COMPLETED',
  async () => {
    await withLongPollDriver('updates-rejected-accepted', async (driver, track) => {
      const { taskQueue } = await driver.startAndComplete('wf-reject-accepted', []);
      const update = track(driver.rpc('updateWorkflowExecution', updateRequest('wf-reject-accepted', 'bad-value', ACCEPTED)));
      const task = await driver.pollWorkflowTask(taskQueue);
      const reject = rejection(requestMessages(task)[0]!, 'value out of range');
      await driver.completeWorkflowTask(task, protocolCommands(reject), { messages: [reject] });

      const result = await update;
      assert.equal(result.stage, COMPLETED);
      assert.equal(result.outcome.failure.message, 'value out of range');
      assert.deepEqual(await driver.historyNames('wf-reject-accepted'), IDLE_HISTORY);
    });
  });

test('concurrent requests with the same update ID are delivered once and share one outcome', async () => {
  await withLongPollDriver('updates-dedupe-inflight', async (driver, track) => {
    const { taskQueue } = await driver.startAndComplete('wf-dedupe', []);
    const first = track(driver.rpc('updateWorkflowExecution', updateRequest('wf-dedupe', 'once', COMPLETED)));
    const second = track(driver.rpc('updateWorkflowExecution', updateRequest('wf-dedupe', 'once', COMPLETED)));

    const task = await driver.pollWorkflowTask(taskQueue);
    const requests = requestMessages(task);
    assert.deepEqual(requests.map(message => message.protocolInstanceId), ['once'], 'one request per update ID');
    const messages = [acceptance(requests[0]!), success('once', 'applied')];
    await driver.completeWorkflowTask(task, protocolCommands(...messages), { messages });

    for (const result of await Promise.all([first, second])) {
      assert.equal(result.stage, COMPLETED);
      assert.deepEqual(decodePayloads(result.outcome.success), ['applied']);
    }
    assert.deepEqual(await driver.historyNames('wf-dedupe'), [
      ...IDLE_HISTORY, ...UPDATE_TASK_COMPLETED,
      'WORKFLOW_EXECUTION_UPDATE_ACCEPTED', 'WORKFLOW_EXECUTION_UPDATE_COMPLETED',
    ]);
  });
});

test('a completed update is deduplicated by ID and its outcome stays pollable, even after the workflow closes', async () => {
  await withDriver('updates-dedupe-completed', async driver => {
    const { runId, taskQueue } = await driver.startAndComplete('wf-done', []);
    // No worker is polling: the call returns at the server long-poll timeout with the update admitted.
    const admitted = await driver.rpc('updateWorkflowExecution', updateRequest('wf-done', 'set-1', COMPLETED));
    assert.equal(admitted.stage, ADMITTED);
    assert.equal(admitted.outcome, null);
    assert.equal(admitted.updateRef.updateId, 'set-1');

    const task = await driver.pollWorkflowTask(taskQueue);
    const messages = [acceptance(requestMessages(task)[0]!), success('set-1', 'stored')];
    await driver.completeWorkflowTask(task, protocolCommands(...messages), { messages });
    const historyAfterUpdate = await driver.historyNames('wf-done');

    const repeated = await driver.rpc('updateWorkflowExecution', updateRequest('wf-done', 'set-1', COMPLETED));
    assert.equal(repeated.stage, COMPLETED);
    assert.deepEqual(decodePayloads(repeated.outcome.success), ['stored']);
    assert.equal(repeated.updateRef.workflowExecution.runId, runId);
    const updateRef = { workflowExecution: { workflowId: 'wf-done', runId }, updateId: 'set-1' };
    const polled = await driver.rpc('pollWorkflowExecutionUpdate', { updateRef });
    assert.equal(polled.stage, COMPLETED);
    assert.deepEqual(decodePayloads(polled.outcome.success), ['stored']);
    await expectRpcError(driver.rpc('pollWorkflowExecutionUpdate', {
      updateRef: { ...updateRef, updateId: 'never-sent' },
    }), status.NOT_FOUND);
    assert.deepEqual(await driver.historyNames('wf-done'), historyAfterUpdate, 'a duplicate adds no events');
    assert.equal(await driver.pollWorkflowTaskOrNone(taskQueue), undefined, 'a duplicate schedules no workflow task');

    await driver.rpc('signalWorkflowExecution', {
      workflowExecution: { workflowId: 'wf-done' }, signalName: 'finish', identity: 'client', requestId: 'signal-1',
    });
    await driver.completeWorkflowTask(await driver.pollWorkflowTask(taskQueue), [command.completeWorkflow()]);
    const afterClose = await driver.rpc('pollWorkflowExecutionUpdate', {
      updateRef, waitPolicy: { lifecycleStage: COMPLETED },
    });
    assert.equal(afterClose.stage, COMPLETED);
    assert.deepEqual(decodePayloads(afterClose.outcome.success), ['stored']);
  });
});

test('an update to a closed workflow fails with NOT_FOUND ("workflow execution already completed")',
  async () => {
    await withDriver('updates-closed', async driver => {
      const { taskQueue } = await driver.startAndComplete('wf-closed', [command.completeWorkflow('done')]);
      const closedHistory = await driver.historyNames('wf-closed');
      await expectRpcError(driver.rpc('updateWorkflowExecution', updateRequest('wf-closed', 'late', COMPLETED)),
        status.NOT_FOUND, /already completed/);
      assert.deepEqual(await driver.historyNames('wf-closed'), closedHistory);
      assert.equal(await driver.pollWorkflowTaskOrNone(taskQueue), undefined);
    });
  });

test('UpdateWorkflowExecution validation: unknown workflow is NOT_FOUND; a missing request, meta or name is INVALID_ARGUMENT', async () => {
  await withDriver('updates-validation', async driver => {
    const { taskQueue } = await driver.startAndComplete('wf-valid', []);
    await expectRpcError(driver.rpc('updateWorkflowExecution', updateRequest('missing-workflow', 'u-1', COMPLETED)),
      status.NOT_FOUND);
    await expectRpcError(driver.rpc('updateWorkflowExecution', {
      workflowExecution: { workflowId: 'wf-valid' }, waitPolicy: { lifecycleStage: COMPLETED },
    }), status.INVALID_ARGUMENT);
    await expectRpcError(driver.rpc('updateWorkflowExecution', {
      workflowExecution: { workflowId: 'wf-valid' }, request: { input: { name: 'setValue' } },
    }), status.INVALID_ARGUMENT);
    await expectRpcError(driver.rpc('updateWorkflowExecution', updateRequest('wf-valid', 'u-1', COMPLETED, { name: '' })),
      status.INVALID_ARGUMENT);
    assert.deepEqual(await driver.historyNames('wf-valid'), IDLE_HISTORY);
    assert.equal(await driver.pollWorkflowTaskOrNone(taskQueue), undefined, 'invalid updates are not admitted');
  });
});

test('an empty update ID is replaced by a server-generated one that the worker sees as the protocol instance', async () => {
  await withDriver('updates-generated-id', async driver => {
    const { taskQueue } = await driver.startAndComplete('wf-generated', []);
    const admitted = await driver.rpc('updateWorkflowExecution', updateRequest('wf-generated', '', ACCEPTED));
    const updateId = String(admitted.updateRef.updateId);
    assert.ok(updateId.length > 0, 'the server assigns an update ID');
    assert.equal(admitted.stage, ADMITTED);

    const task = await driver.pollWorkflowTask(taskQueue);
    const requests = requestMessages(task);
    assert.deepEqual(requests.map(message => message.protocolInstanceId), [updateId]);
    assert.equal(decodeRequest(requests[0]!).meta.updateId, updateId);

    const messages = [acceptance(requests[0]!), success(updateId, 'ok')];
    await driver.completeWorkflowTask(task, protocolCommands(...messages), { messages });
    const history = await driver.history('wf-generated');
    assert.equal(attributesOf(history, 8, 'workflowExecutionUpdateAcceptedEventAttributes').protocolInstanceId, updateId);
    assert.equal(attributesOf(history, 9, 'workflowExecutionUpdateCompletedEventAttributes').meta.updateId, updateId);
  });
});

test('update-with-start starts the workflow and delivers the update on its first workflow task', async () => {
  await withLongPollDriver('updates-with-start', async (driver, track) => {
    const multi = track(driver.rpc('executeMultiOperation', {
      operations: [
        {
          startWorkflow: {
            workflowId: 'wf-uws',
            workflowType: { name: 'cart' },
            taskQueue: { name: 'uws-queue' },
            requestId: 'start-uws',
            identity: 'client',
          },
        },
        { updateWorkflow: updateRequest('wf-uws', 'add-item', COMPLETED, { name: 'addItem', args: jsonPayloads('apple') }) },
      ],
    }));

    const task = await driver.pollWorkflowTask('uws-queue');
    assert.deepEqual(eventNames(task.history.events),
      ['WORKFLOW_EXECUTION_STARTED', 'WORKFLOW_TASK_SCHEDULED', 'WORKFLOW_TASK_STARTED']);
    const requests = requestMessages(task);
    assert.deepEqual(requests.map(message => message.protocolInstanceId), ['add-item']);
    assert.equal(Number(requests[0]!.eventId), Number(task.startedEventId) - 1);
    const decoded = decodeRequest(requests[0]!);
    assert.equal(decoded.input.name, 'addItem');
    assert.deepEqual(decodePayloads(decoded.input.args), ['apple']);
    const messages = [acceptance(requests[0]!), success('add-item', 1)];
    await driver.completeWorkflowTask(task, protocolCommands(...messages), { messages });

    const { responses } = await multi;
    assert.equal(responses.length, 2);
    const started = responses[0].startWorkflow;
    assert.equal(started.started, true);
    assert.equal(started.runId, task.workflowExecution.runId);
    const updated = responses[1].updateWorkflow;
    assert.equal(updated.stage, COMPLETED);
    assert.deepEqual(decodePayloads(updated.outcome.success), [1]);
    assert.equal(updated.updateRef.updateId, 'add-item');
    assert.equal(updated.updateRef.workflowExecution.runId, started.runId);

    const history = await driver.history('wf-uws');
    assert.deepEqual(eventNames(history), [
      'WORKFLOW_EXECUTION_STARTED', 'WORKFLOW_TASK_SCHEDULED', 'WORKFLOW_TASK_STARTED', 'WORKFLOW_TASK_COMPLETED',
      'WORKFLOW_EXECUTION_UPDATE_ACCEPTED', 'WORKFLOW_EXECUTION_UPDATE_COMPLETED',
    ]);
    assert.equal(attributesOf(history, 5, 'workflowExecutionUpdateAcceptedEventAttributes').protocolInstanceId, 'add-item');
    assert.equal(Number(attributesOf(history, 6, 'workflowExecutionUpdateCompletedEventAttributes').acceptedEventId), 5);
  });
});

test('update-with-start whose update targets another workflow ID is INVALID_ARGUMENT and starts nothing', async () => {
  await withDriver('updates-with-start-invalid', async driver => {
    await expectRpcError(driver.rpc('executeMultiOperation', {
      operations: [
        {
          startWorkflow: {
            workflowId: 'wf-start', workflowType: { name: 'cart' }, taskQueue: { name: 'uws-queue' }, requestId: 'start-1',
          },
        },
        { updateWorkflow: updateRequest('wf-other', 'add-item', COMPLETED) },
      ],
    }), status.INVALID_ARGUMENT);
    await expectRpcError(driver.describe('wf-start'), status.NOT_FOUND);
    await expectRpcError(driver.describe('wf-other'), status.NOT_FOUND);
  });
});

test('protocol messages sent without PROTOCOL_MESSAGE commands (older SDKs) are still processed after the commands',
  async () => {
    await withDriver('updates-messages-only', async driver => {
      const { runId, taskQueue } = await driver.startAndComplete('wf-messages', []);
      await driver.rpc('updateWorkflowExecution', updateRequest('wf-messages', 'legacy', COMPLETED));
      const task = await driver.pollWorkflowTask(taskQueue);
      await driver.completeWorkflowTask(task, [], {
        messages: [acceptance(requestMessages(task)[0]!), success('legacy', 'ok')],
      });

      const polled = await driver.rpc('pollWorkflowExecutionUpdate', {
        updateRef: { workflowExecution: { workflowId: 'wf-messages', runId }, updateId: 'legacy' },
        waitPolicy: { lifecycleStage: COMPLETED },
      });
      assert.equal(polled.stage, COMPLETED);
      assert.deepEqual(decodePayloads(polled.outcome?.success), ['ok']);
      assert.deepEqual(await driver.historyNames('wf-messages'), [
        ...IDLE_HISTORY, ...UPDATE_TASK_COMPLETED,
        'WORKFLOW_EXECUTION_UPDATE_ACCEPTED', 'WORKFLOW_EXECUTION_UPDATE_COMPLETED',
      ]);
    });
  });
