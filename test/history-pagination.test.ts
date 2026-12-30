import assert from 'node:assert/strict';
import { test } from 'node:test';
import {
  credentials,
  makeGenericClientConstructor,
  Server,
  ServerCredentials,
  type ServiceError,
} from '@grpc/grpc-js';
import { TemporalWorkflowService } from '../src/history/workflow-service.js';
import { asyncifySQLiteEventStore, SQLiteEventStore } from '../src/persistence/sqlite-store.js';
import { workflowServiceDefinition } from '../src/transport/proto-service.js';
import { startControlPlaneHarness } from './support/control-plane-harness.js';
import {
  interposeOnce, startInProcessService, type InProcessService, type RpcResponse,
} from './support/in-process-service.js';
import {
  command,
  decodePayload,
  decodePayloads,
  durationMs,
  enums,
  eventNames,
  expectRpcError,
  jsonPayload,
  jsonPayloads,
  registerNamespace,
  seconds,
  status,
  timestampMs,
  withDriver,
  WorkflowDriver,
} from './support/workflow-driver.js';

const {
  HistoryEventFilterType,
  IndexedValueType,
  PendingActivityState,
  PendingWorkflowTaskState,
  WorkflowExecutionStatus,
} = enums;
const CLOSE_EVENT = HistoryEventFilterType.HISTORY_EVENT_FILTER_TYPE_CLOSE_EVENT;

type UnaryMethod = (
  request: Record<string, unknown>,
  options: { deadline: Date },
  callback: (error: ServiceError | null, response?: RpcResponse) => void,
) => unknown;

/**
 * The shared in-process harness polls for only 50ms, too short to watch a history long poll wait
 * for an event. This builds the same WorkflowService over in-memory SQLite with a chosen poll
 * timeout (which bounds `waitNewEvent` history polls).
 */
async function startServiceWithPollTimeout(pollTimeoutMs: number): Promise<InProcessService> {
  const store = new SQLiteEventStore(':memory:', 'test-cluster');
  const service = new TemporalWorkflowService(asyncifySQLiteEventStore(store), { pollTimeoutMs, clusterName: 'test-cluster' });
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

async function withLongPollDriver(
  namespace: string,
  pollTimeoutMs: number,
  body: (driver: WorkflowDriver) => Promise<void>,
): Promise<void> {
  const harness = await startServiceWithPollTimeout(pollTimeoutMs);
  try {
    await registerNamespace(harness, namespace);
    await body(new WorkflowDriver(harness, namespace));
  } finally {
    await harness.close();
  }
}

const sleep = (ms: number): Promise<void> => new Promise(resolve => setTimeout(resolve, ms));

function pageEvents(page: RpcResponse): RpcResponse[] {
  return (page.history?.events ?? []) as RpcResponse[];
}

function pageEventIds(page: RpcResponse): number[] {
  return pageEvents(page).map(event => Number(event.eventId));
}

/** The page token as a Buffer; an unset bytes field decodes as an empty array. */
function tokenOf(page: RpcResponse): Buffer {
  return Buffer.from(page.nextPageToken ?? []);
}

/** Watches a pending RPC without leaving its rejection unhandled. */
function track(promise: Promise<RpcResponse>): { promise: Promise<RpcResponse>; settled: () => boolean } {
  let done = false;
  promise.then(() => { done = true; }, () => { done = true; });
  return { promise, settled: () => done };
}

async function signal(driver: WorkflowDriver, workflowId: string, signalName: string): Promise<void> {
  await driver.rpc('signalWorkflowExecution', {
    workflowExecution: { workflowId },
    signalName,
    input: jsonPayloads(signalName),
    identity: 'test-client',
    requestId: `${workflowId}-${signalName}`,
  });
}

/**
 * Starts a workflow, completes its first workflow task without commands (events 1-4), then sends
 * `signals` signals. The first signal also schedules a workflow task (events 5-6); each later
 * signal appends one WorkflowExecutionSignaled event, so the run has 4 + 1 + signals events.
 */
async function startWithSignals(driver: WorkflowDriver, workflowId: string, signals: number): Promise<string> {
  const runId = await driver.start(workflowId);
  const task = await driver.pollWorkflowTask(`${workflowId}-queue`);
  await driver.completeWorkflowTask(task);
  for (let index = 1; index <= signals; index += 1) await signal(driver, workflowId, `signal-${index}`);
  return runId;
}

const elevenEventNames = [
  'WORKFLOW_EXECUTION_STARTED',
  'WORKFLOW_TASK_SCHEDULED',
  'WORKFLOW_TASK_STARTED',
  'WORKFLOW_TASK_COMPLETED',
  'WORKFLOW_EXECUTION_SIGNALED',
  'WORKFLOW_TASK_SCHEDULED',
  'WORKFLOW_EXECUTION_SIGNALED',
  'WORKFLOW_EXECUTION_SIGNALED',
  'WORKFLOW_EXECUTION_SIGNALED',
  'WORKFLOW_EXECUTION_SIGNALED',
  'WORKFLOW_EXECUTION_SIGNALED',
];

test('forward history pages hold maximumPageSize consecutive events, chain tokens to an empty last token, and reject malformed tokens', async () => {
  await withDriver('history-pages', async driver => {
    const runId = await startWithSignals(driver, 'paged', 6);
    const execution = { workflowId: 'paged', runId };

    const pages: number[][] = [];
    const names: string[] = [];
    const tokenPresent: boolean[] = [];
    let token: Buffer = Buffer.alloc(0);
    do {
      const page = await driver.rpc('getWorkflowExecutionHistory', {
        execution, maximumPageSize: 4, ...(token.length ? { nextPageToken: token } : {}),
      });
      pages.push(pageEventIds(page));
      names.push(...eventNames(pageEvents(page)));
      token = tokenOf(page);
      tokenPresent.push(token.length > 0);
    } while (token.length > 0 && pages.length < 10);

    assert.deepEqual(pages, [[1, 2, 3, 4], [5, 6, 7, 8], [9, 10, 11]]);
    assert.deepEqual(tokenPresent, [true, true, false]);
    assert.deepEqual(names, elevenEventNames);

    // maximumPageSize 0 means the server default page size, which covers this whole run.
    const whole = await driver.rpc('getWorkflowExecutionHistory', { execution, maximumPageSize: 0 });
    assert.deepEqual(pageEventIds(whole), [1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11]);
    assert.equal(tokenOf(whole).length, 0);
    const signalNames = pageEvents(whole)
      .filter(event => event.workflowExecutionSignaledEventAttributes)
      .map(event => event.workflowExecutionSignaledEventAttributes.signalName);
    assert.deepEqual(signalNames, ['signal-1', 'signal-2', 'signal-3', 'signal-4', 'signal-5', 'signal-6']);
    assert.deepEqual(decodePayloads(pageEvents(whole)[4]!.workflowExecutionSignaledEventAttributes.input), ['signal-1']);

    for (const malformed of ['not-a-token', '-3', '1.5']) {
      await expectRpcError(driver.rpc('getWorkflowExecutionHistory', {
        execution, maximumPageSize: 4, nextPageToken: Buffer.from(malformed),
      }), status.INVALID_ARGUMENT);
    }
  });
});

test('a history page token from one run is rejected for a different run', async () => {
    await withDriver('history-token-run', async driver => {
      const runA = await startWithSignals(driver, 'token-a', 3);
      const runB = await startWithSignals(driver, 'token-b', 3);
      const first = await driver.rpc('getWorkflowExecutionHistory', {
        execution: { workflowId: 'token-a', runId: runA }, maximumPageSize: 2,
      });
      assert.ok(tokenOf(first).length > 0);
      await expectRpcError(driver.rpc('getWorkflowExecutionHistory', {
        execution: { workflowId: 'token-b', runId: runB }, maximumPageSize: 2, nextPageToken: tokenOf(first),
      }), status.INVALID_ARGUMENT);
    });
  });

test('a forward cursor switches to CLOSE_EVENT after signal retries and still finds the result', async t => {
  await withDriver('history-signal-receipt', async driver => {
    const workflowId = 'settled';
    const runId = await driver.start(workflowId);
    const execution = { workflowId, runId };
    for (const receipt of ['9007199254740993', '9007199254740994', '9007199254740995']) {
      await signal(driver, workflowId, receipt);
      await signal(driver, workflowId, receipt);
    }
    const first = await driver.rpc('getWorkflowExecutionHistory', { execution, maximumPageSize: 2 });
    assert.deepEqual(pageEventIds(first), [1, 2]);
    const nextPageToken = tokenOf(first);
    assert.ok(nextPageToken.length);
    const task = await driver.pollWorkflowTask(workflowId + '-queue');
    await driver.completeWorkflowTask(task, [command.completeWorkflow('309.00')]);

    const versions = t.mock.method(driver.harness.store, 'getWorkflowHistoryChangeVersion');
    const result = await driver.rpc('getWorkflowExecutionHistory', {
      execution: { workflowId }, nextPageToken, historyEventFilterType: CLOSE_EVENT, waitNewEvent: true,
    });
    assert.deepEqual(eventNames(pageEvents(result)), ['WORKFLOW_EXECUTION_COMPLETED']);
    assert.deepEqual(decodePayloads(pageEvents(result)[0]!.workflowExecutionCompletedEventAttributes.result), ['309.00']);
    assert.equal(tokenOf(result).length, 0);
    const rest = await driver.rpc('getWorkflowExecutionHistory', { execution, nextPageToken });
    assert.deepEqual(pageEventIds(rest), [3, 4, 5, 6, 7, 8]);
    assert.deepEqual(pageEventIds(result), [8]);
    assert.equal(versions.mock.callCount(), 0);
  });
});

test('the CLOSE_EVENT filter returns only the close event of a closed run and nothing for a running one', async () => {
  await withDriver('history-close-filter', async driver => {
    const runningRunId = await driver.start('still-running');
    const running = await driver.rpc('getWorkflowExecutionHistory', {
      execution: { workflowId: 'still-running', runId: runningRunId }, historyEventFilterType: CLOSE_EVENT,
    });
    assert.deepEqual(pageEventIds(running), []);
    assert.equal(tokenOf(running).length, 0);

    await driver.startAndComplete('completed', [command.completeWorkflow('done')]);
    const completed = await driver.rpc('getWorkflowExecutionHistory', {
      execution: { workflowId: 'completed' }, historyEventFilterType: CLOSE_EVENT,
    });
    assert.deepEqual(pageEventIds(completed), [5]);
    assert.deepEqual(eventNames(pageEvents(completed)), ['WORKFLOW_EXECUTION_COMPLETED']);
    assert.deepEqual(decodePayloads(pageEvents(completed)[0]!.workflowExecutionCompletedEventAttributes.result), ['done']);
    assert.equal(tokenOf(completed).length, 0);

    await driver.startAndComplete('failed', [command.failWorkflow('boom')]);
    const failed = await driver.rpc('getWorkflowExecutionHistory', {
      execution: { workflowId: 'failed' }, historyEventFilterType: CLOSE_EVENT,
    });
    assert.deepEqual(eventNames(pageEvents(failed)), ['WORKFLOW_EXECUTION_FAILED']);
    assert.equal(pageEvents(failed)[0]!.workflowExecutionFailedEventAttributes.failure.message, 'boom');

    await driver.start('terminated');
    await driver.rpc('terminateWorkflowExecution', { workflowExecution: { workflowId: 'terminated' }, reason: 'stop' });
    const terminated = await driver.rpc('getWorkflowExecutionHistory', {
      execution: { workflowId: 'terminated' }, historyEventFilterType: CLOSE_EVENT,
    });
    const fullTerminated = await driver.history('terminated');
    assert.deepEqual(eventNames(pageEvents(terminated)), ['WORKFLOW_EXECUTION_TERMINATED']);
    assert.deepEqual(pageEventIds(terminated), [Number(fullTerminated.at(-1)!.eventId)]);
    assert.equal(pageEvents(terminated)[0]!.workflowExecutionTerminatedEventAttributes.reason, 'stop');
  });
});

test('a long poll that reaches the end of a running history returns a token that waits for the next events',
  async () => {
    await withLongPollDriver('history-long-poll', 3_000, async driver => {
      const runId = await startWithSignals(driver, 'long-poll', 0);
      const execution = { workflowId: 'long-poll', runId };
      const first = await driver.rpc('getWorkflowExecutionHistory', { execution, waitNewEvent: true });
      assert.deepEqual(pageEventIds(first), [1, 2, 3, 4]);
      assert.ok(tokenOf(first).length > 0, 'a long poll of a running workflow keeps a continuation token');

      const pending = track(driver.rpc('getWorkflowExecutionHistory', {
        execution, waitNewEvent: true, nextPageToken: tokenOf(first),
      }));
      try {
        await sleep(100);
        assert.equal(pending.settled(), false, 'the long poll waits for a new event');
        await signal(driver, 'long-poll', 'wake-up');
        const next = await pending.promise;
        assert.deepEqual(pageEventIds(next), [5, 6]);
        assert.deepEqual(eventNames(pageEvents(next)), ['WORKFLOW_EXECUTION_SIGNALED', 'WORKFLOW_TASK_SCHEDULED']);
        assert.ok(tokenOf(next).length > 0, 'the run is still open, so polling can continue');
      } finally {
        await pending.promise.catch(() => undefined);
      }
    });
  });

test('a completion between execution lookup and subscribing to CLOSE_EVENT needs no polling interval', async t => {
  const namespace = 'history-close-race';
  let armed = false;
  const harness = await startInProcessService(interposeOnce(
    'getWorkflowHistoryChangeVersion', () => armed,
    async () => driver.completeWorkflowTask(task, [command.completeWorkflow('orders-ready')]),
  ), { pollTimeoutMs: 2_000 });
  t.after(() => harness.close());
  await registerNamespace(harness, namespace);
  const driver = new WorkflowDriver(harness, namespace);
  const workflowId = 'warehouse-export';
  const runId = await driver.start(workflowId);
  const task = await driver.pollWorkflowTask(workflowId + '-queue');
  const waits = t.mock.method(harness.store, 'waitForWorkflowHistoryChange');
  armed = true;

  const result = await driver.rpc('getWorkflowExecutionHistory', {
    execution: { workflowId, runId }, waitNewEvent: true, historyEventFilterType: CLOSE_EVENT,
  });
  assert.deepEqual(eventNames(pageEvents(result)), ['WORKFLOW_EXECUTION_COMPLETED']);
  assert.deepEqual(decodePayloads(pageEvents(result)[0]!.workflowExecutionCompletedEventAttributes.result), ['orders-ready']);
  assert.equal(tokenOf(result).length, 0);
  assert.equal(waits.mock.callCount(), 0);
});

test('a CLOSE_EVENT long poll waits for the run to close; long polls of a closed run return immediately', async () => {
  await withLongPollDriver('history-close-long-poll', 3_000, async driver => {
    const runId = await driver.start('awaited');
    const task = await driver.pollWorkflowTask('awaited-queue');
    const pending = track(driver.rpc('getWorkflowExecutionHistory', {
      execution: { workflowId: 'awaited', runId }, waitNewEvent: true, historyEventFilterType: CLOSE_EVENT,
    }));
    try {
      await sleep(100);
      assert.equal(pending.settled(), false, 'the long poll waits while the run is open');
      await driver.completeWorkflowTask(task, [command.completeWorkflow('result')]);
      const page = await pending.promise;
      assert.deepEqual(pageEventIds(page), [5]);
      assert.deepEqual(eventNames(pageEvents(page)), ['WORKFLOW_EXECUTION_COMPLETED']);
      assert.deepEqual(decodePayloads(pageEvents(page)[0]!.workflowExecutionCompletedEventAttributes.result), ['result']);
      assert.equal(tokenOf(page).length, 0);
    } finally {
      await pending.promise.catch(() => undefined);
    }

    // Once the run is closed, long polls answer immediately instead of waiting for the poll timeout.
    const execution = { workflowId: 'awaited', runId };
    const startedAt = Date.now();
    const all = await driver.rpc('getWorkflowExecutionHistory', { execution, waitNewEvent: true });
    const close = await driver.rpc('getWorkflowExecutionHistory', {
      execution, waitNewEvent: true, historyEventFilterType: CLOSE_EVENT,
    });
    const elapsed = Date.now() - startedAt;
    assert.deepEqual(pageEventIds(all), [1, 2, 3, 4, 5]);
    assert.equal(tokenOf(all).length, 0);
    assert.deepEqual(pageEventIds(close), [5]);
    assert.equal(tokenOf(close).length, 0);
    assert.ok(elapsed < 2_000, `closed-run long polls should not wait for the 3s poll timeout (took ${elapsed}ms)`);
  });
});

test('a CLOSE_EVENT long poll that times out on a running run returns a token to poll again',
  async () => {
    await withLongPollDriver('history-close-timeout', 150, async driver => {
      const runId = await driver.start('slow');
      const execution = { workflowId: 'slow', runId };
      const timedOut = await driver.rpc('getWorkflowExecutionHistory', {
        execution, waitNewEvent: true, historyEventFilterType: CLOSE_EVENT,
      });
      assert.deepEqual(pageEventIds(timedOut), []);
      assert.ok(tokenOf(timedOut).length > 0, 'the caller can continue long polling for the close event');

      const task = await driver.pollWorkflowTask('slow-queue');
      await driver.completeWorkflowTask(task, [command.completeWorkflow()]);
      const closed = await driver.rpc('getWorkflowExecutionHistory', {
        execution, waitNewEvent: true, historyEventFilterType: CLOSE_EVENT, nextPageToken: tokenOf(timedOut),
      });
      assert.deepEqual(eventNames(pageEvents(closed)), ['WORKFLOW_EXECUTION_COMPLETED']);
      assert.equal(tokenOf(closed).length, 0);
    });
  });

test('reverse history pages run newest-first and chain tokens down to the first event', async () => {
  await withDriver('history-reverse', async driver => {
    const runId = await startWithSignals(driver, 'reverse', 6);
    const execution = { workflowId: 'reverse', runId };

    const pages: number[][] = [];
    const names: string[] = [];
    const tokenPresent: boolean[] = [];
    let firstToken: Buffer = Buffer.alloc(0);
    let token: Buffer = Buffer.alloc(0);
    do {
      const page = await driver.rpc('getWorkflowExecutionHistoryReverse', {
        execution, maximumPageSize: 4, ...(token.length ? { nextPageToken: token } : {}),
      });
      pages.push(pageEventIds(page));
      names.push(...eventNames(pageEvents(page)));
      token = tokenOf(page);
      if (pages.length === 1) firstToken = token;
      tokenPresent.push(token.length > 0);
    } while (token.length > 0 && pages.length < 10);

    assert.deepEqual(pages, [[11, 10, 9, 8], [7, 6, 5, 4], [3, 2, 1]]);
    assert.deepEqual(tokenPresent, [true, true, false]);
    assert.deepEqual(names, [...elevenEventNames].reverse());

    const whole = await driver.rpc('getWorkflowExecutionHistoryReverse', { execution });
    assert.deepEqual(pageEventIds(whole), [11, 10, 9, 8, 7, 6, 5, 4, 3, 2, 1]);
    assert.equal(tokenOf(whole).length, 0);

    // A reverse token is bound to its run.
    const otherRunId = await startWithSignals(driver, 'reverse-other', 6);
    await expectRpcError(driver.rpc('getWorkflowExecutionHistoryReverse', {
      execution: { workflowId: 'reverse-other', runId: otherRunId }, maximumPageSize: 4, nextPageToken: firstToken,
    }), status.INVALID_ARGUMENT);
    await expectRpcError(driver.rpc('getWorkflowExecutionHistoryReverse', {
      execution: { workflowId: 'reverse-missing' },
    }), status.NOT_FOUND);
  });
});

test('history and describe of an unknown workflow, run, or namespace fail with NOT_FOUND; a missing workflow ID is INVALID_ARGUMENT', async () => {
  await withDriver('history-missing', async driver => {
    await driver.start('known');
    const unknownRun = '6f1d2c3b-4a59-4e8f-9d7c-0b1a2c3d4e5f';
    for (const execution of [{ workflowId: 'unknown' }, { workflowId: 'known', runId: unknownRun }]) {
      await expectRpcError(driver.rpc('getWorkflowExecutionHistory', { execution }), status.NOT_FOUND);
      await expectRpcError(driver.rpc('describeWorkflowExecution', { execution }), status.NOT_FOUND);
    }
    await expectRpcError(driver.harness.rpc('getWorkflowExecutionHistory', {
      namespace: 'no-such-namespace', execution: { workflowId: 'known' },
    }), status.NOT_FOUND);
    await expectRpcError(driver.harness.rpc('describeWorkflowExecution', {
      namespace: 'no-such-namespace', execution: { workflowId: 'known' },
    }), status.NOT_FOUND);
    await expectRpcError(driver.rpc('getWorkflowExecutionHistory', { execution: { workflowId: '' } }),
      status.INVALID_ARGUMENT);
  });
});

test('a run ID that is not a UUID is rejected with INVALID_ARGUMENT',
  async () => {
    await withDriver('history-bad-run-id', async driver => {
      await driver.start('known');
      const execution = { workflowId: 'known', runId: 'not-a-uuid' };
      await expectRpcError(driver.rpc('getWorkflowExecutionHistory', { execution }), status.INVALID_ARGUMENT);
      await expectRpcError(driver.rpc('describeWorkflowExecution', { execution }), status.INVALID_ARGUMENT);
    });
  });

test('an empty runId reads the current run after continue-as-new and after the workflow ID is reused', async () => {
  await withDriver('history-current-run', async driver => {
    const { runId: firstRunId } = await driver.startAndComplete('chain', [
      command.continueAsNew({ taskQueue: { name: 'chain-queue' }, input: jsonPayloads('next') }),
    ]);
    const current = await driver.describe('chain');
    const secondRunId = String(current.workflowExecutionInfo.execution.runId);
    assert.notEqual(secondRunId, firstRunId);
    assert.equal(current.workflowExecutionInfo.status, WorkflowExecutionStatus.WORKFLOW_EXECUTION_STATUS_RUNNING);

    const secondHistory = await driver.history('chain');
    assert.deepEqual(eventNames(secondHistory), ['WORKFLOW_EXECUTION_STARTED', 'WORKFLOW_TASK_SCHEDULED']);
    const secondStarted = secondHistory[0]!.workflowExecutionStartedEventAttributes;
    assert.equal(secondStarted.continuedExecutionRunId, firstRunId);
    assert.deepEqual(decodePayloads(secondStarted.input), ['next']);

    const firstHistory = await driver.history('chain', firstRunId);
    assert.equal(eventNames(firstHistory).at(-1), 'WORKFLOW_EXECUTION_CONTINUED_AS_NEW');
    assert.equal(firstHistory.at(-1)!.workflowExecutionContinuedAsNewEventAttributes.newExecutionRunId, secondRunId);
    const firstDescribed = await driver.describe('chain', firstRunId);
    assert.equal(firstDescribed.workflowExecutionInfo.status,
      WorkflowExecutionStatus.WORKFLOW_EXECUTION_STATUS_CONTINUED_AS_NEW);

    const task = await driver.pollWorkflowTask('chain-queue');
    await driver.completeWorkflowTask(task, [command.completeWorkflow('second')]);
    const thirdRunId = await driver.start('chain', { taskQueue: 'chain-queue' });
    assert.notEqual(thirdRunId, secondRunId);

    const latest = await driver.rpc('getWorkflowExecutionHistory', { execution: { workflowId: 'chain', runId: '' } });
    assert.deepEqual(eventNames(pageEvents(latest)), ['WORKFLOW_EXECUTION_STARTED', 'WORKFLOW_TASK_SCHEDULED']);
    assert.equal((await driver.describe('chain')).workflowExecutionInfo.execution.runId, thirdRunId);
    assert.equal(eventNames(await driver.history('chain', secondRunId)).at(-1), 'WORKFLOW_EXECUTION_COMPLETED');
  });
});

test('describe reports the execution info and config of a running workflow', async () => {
  const harness = await startControlPlaneHarness();
  try {
    await registerNamespace(harness, 'describe-info');
    await harness.operator('addSearchAttributes', {
      namespace: 'describe-info',
      searchAttributes: { CustomerId: IndexedValueType.INDEXED_VALUE_TYPE_KEYWORD },
    });
    const driver = new WorkflowDriver(harness, 'describe-info');
    const before = Date.now();
    const runId = await driver.start('described', {
      workflowType: 'order-workflow',
      taskQueue: 'orders',
      workflowExecutionTimeout: seconds(3_600),
      workflowRunTimeout: seconds(1_800),
      workflowTaskTimeout: seconds(7),
      memo: { fields: { note: jsonPayload('hello') } },
      searchAttributes: { indexedFields: { CustomerId: jsonPayload('customer-1') } },
    });
    const after = Date.now();

    const described = await driver.describe('described');
    const info = described.workflowExecutionInfo;
    assert.equal(info.execution.workflowId, 'described');
    assert.equal(info.execution.runId, runId);
    assert.equal(info.type.name, 'order-workflow');
    assert.equal(info.taskQueue, 'orders');
    assert.equal(info.status, WorkflowExecutionStatus.WORKFLOW_EXECUTION_STATUS_RUNNING);
    assert.equal(Number(info.historyLength), 2);
    assert.ok(Number(info.historySizeBytes) > 0);
    assert.ok(Number(info.stateTransitionCount) >= 1);
    const startTime = timestampMs(info.startTime);
    assert.ok(startTime >= before - 1 && startTime <= after + 1, 'startTime is the start request time');
    assert.equal(timestampMs(info.executionTime), startTime, 'without a start delay execution begins at start');
    assert.equal(info.closeTime, null);
    assert.equal(decodePayload(info.memo.fields.note), 'hello');
    assert.equal(decodePayload(info.searchAttributes.indexedFields.CustomerId), 'customer-1');

    const config = described.executionConfig;
    assert.equal(config.taskQueue.name, 'orders');
    assert.equal(durationMs(config.workflowExecutionTimeout), 3_600_000);
    assert.equal(durationMs(config.workflowRunTimeout), 1_800_000);
    assert.equal(durationMs(config.defaultWorkflowTaskTimeout), 7_000);

    assert.equal(described.pendingWorkflowTask.state, PendingWorkflowTaskState.PENDING_WORKFLOW_TASK_STATE_SCHEDULED);
    assert.deepEqual(described.pendingActivities, []);
  } finally {
    await harness.close();
  }
});

test('describe tracks the pending workflow task state and summarizes pending activities', async () => {
  await withDriver('describe-pending', async driver => {
    const startedAt = Date.now();
    await driver.start('pending');
    const scheduled = await driver.describe('pending');
    assert.equal(scheduled.pendingWorkflowTask.state, PendingWorkflowTaskState.PENDING_WORKFLOW_TASK_STATE_SCHEDULED);

    const task = await driver.pollWorkflowTask('pending-queue');
    const started = await driver.describe('pending');
    assert.equal(started.pendingWorkflowTask.state, PendingWorkflowTaskState.PENDING_WORKFLOW_TASK_STATE_STARTED);
    assert.equal(Number(started.workflowExecutionInfo.historyLength), 3);
    assert.ok(Number(started.workflowExecutionInfo.stateTransitionCount) >
      Number(scheduled.workflowExecutionInfo.stateTransitionCount));

    await driver.completeWorkflowTask(task, [
      command.scheduleActivity('first', { retryPolicy: { maximumAttempts: 3 } }),
      command.scheduleActivity('second'),
    ]);
    const withActivities = await driver.describe('pending');
    assert.equal(withActivities.pendingWorkflowTask, null);
    const activities = withActivities.pendingActivities as RpcResponse[];
    assert.deepEqual(activities.map(activity => activity.activityId), ['first', 'second']);
    for (const activity of activities) {
      assert.equal(activity.activityType.name, 'test-activity');
      assert.equal(activity.state, PendingActivityState.PENDING_ACTIVITY_STATE_SCHEDULED);
      assert.equal(activity.attempt, 1);
      assert.ok(timestampMs(activity.scheduledTime) >= startedAt);
      assert.equal(activity.lastStartedTime, null);
    }
    assert.equal(activities[0]!.maximumAttempts, 3);

    const activityTask = await driver.pollActivityTask('activity-queue');
    const polledId = String(activityTask.activityId);
    const afterPoll = (await driver.describe('pending')).pendingActivities as RpcResponse[];
    const polled = afterPoll.find(activity => activity.activityId === polledId)!;
    const waiting = afterPoll.find(activity => activity.activityId !== polledId)!;
    assert.equal(polled.state, PendingActivityState.PENDING_ACTIVITY_STATE_STARTED);
    assert.equal(polled.lastWorkerIdentity, 'activity-worker');
    assert.ok(timestampMs(polled.lastStartedTime) >= startedAt);
    assert.equal(waiting.state, PendingActivityState.PENDING_ACTIVITY_STATE_SCHEDULED);
  });
});

test('describe reports when the pending workflow task was scheduled and started, and its attempt',
  async () => {
    await withDriver('describe-task-times', async driver => {
      await driver.start('timed');
      const [, scheduledEvent] = await driver.history('timed');
      const scheduled = (await driver.describe('timed')).pendingWorkflowTask;
      assert.equal(timestampMs(scheduled.scheduledTime), timestampMs(scheduledEvent!.eventTime));
      assert.equal(timestampMs(scheduled.originalScheduledTime), timestampMs(scheduledEvent!.eventTime));
      assert.equal(scheduled.attempt, 1);
      assert.equal(scheduled.startedTime, null);

      await driver.pollWorkflowTask('timed-queue');
      const startedEvent = (await driver.history('timed'))[2]!;
      const started = (await driver.describe('timed')).pendingWorkflowTask;
      assert.equal(timestampMs(started.startedTime), timestampMs(startedEvent.eventTime));
      assert.equal(started.attempt, 1);
    });
  });

test('describe of a closed workflow reports its status, close time and final history length', async () => {
  await withDriver('describe-closed', async driver => {
    await driver.startAndComplete('closed', [command.completeWorkflow('ok')]);
    const history = await driver.history('closed');
    const described = await driver.describe('closed');
    const info = described.workflowExecutionInfo;
    assert.equal(info.status, WorkflowExecutionStatus.WORKFLOW_EXECUTION_STATUS_COMPLETED);
    assert.equal(Number(info.historyLength), history.length);
    assert.equal(history.length, 5);
    assert.equal(timestampMs(info.closeTime), timestampMs(history.at(-1)!.eventTime));
    assert.ok(timestampMs(info.closeTime) >= timestampMs(info.startTime));
    assert.equal(described.pendingWorkflowTask, null);
    assert.deepEqual(described.pendingActivities, []);

    await driver.startAndComplete('failed', [command.failWorkflow('nope')]);
    assert.equal((await driver.describe('failed')).workflowExecutionInfo.status,
      WorkflowExecutionStatus.WORKFLOW_EXECUTION_STATUS_FAILED);
  });
});

test('describe of a closed workflow reports its execution duration', async () => {
    await withDriver('describe-duration', async driver => {
      await driver.startAndComplete('timed', [command.completeWorkflow()]);
      const info = (await driver.describe('timed')).workflowExecutionInfo;
      assert.ok(info.executionDuration, 'executionDuration is set once the run closes');
      assert.equal(durationMs(info.executionDuration), timestampMs(info.closeTime) - timestampMs(info.executionTime));
    });
  });

test('describe reports the first run ID of a continue-as-new chain', async () => {
    await withDriver('describe-first-run', async driver => {
      const { runId: firstRunId } = await driver.startAndComplete('chained', [
        command.continueAsNew({ taskQueue: { name: 'chained-queue' } }),
      ]);
      const current = (await driver.describe('chained')).workflowExecutionInfo;
      assert.notEqual(current.execution.runId, firstRunId);
      assert.equal(current.firstRunId, firstRunId);
      assert.equal((await driver.describe('chained', firstRunId)).workflowExecutionInfo.firstRunId, firstRunId);
    });
  });

test('describe of a delayed start reports executionTime = startTime + workflowStartDelay',
  async () => {
    await withDriver('describe-delayed', async driver => {
      await driver.start('delayed', { workflowStartDelay: seconds(30) });
      const info = (await driver.describe('delayed')).workflowExecutionInfo;
      assert.equal(timestampMs(info.executionTime) - timestampMs(info.startTime), 30_000);
    });
  });

test('a delayed start records only WorkflowExecutionStarted until the start delay elapses', async () => {
    await withDriver('history-delayed', async driver => {
      await driver.start('delayed', { workflowStartDelay: seconds(30) });
      const history = await driver.history('delayed');
      assert.equal(durationMs(history[0]!.workflowExecutionStartedEventAttributes.firstWorkflowTaskBackoff), 30_000);
      assert.deepEqual(eventNames(history), ['WORKFLOW_EXECUTION_STARTED']);
      const described = await driver.describe('delayed');
      assert.equal(Number(described.workflowExecutionInfo.historyLength), 1);
      assert.equal(described.pendingWorkflowTask, null);
    });
  });
