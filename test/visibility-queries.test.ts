import assert from 'node:assert/strict';
import { test } from 'node:test';
import { startControlPlaneHarness } from './support/control-plane-harness.js';
import type { RpcResponse } from './support/in-process-service.js';
import {
  command,
  decodePayload,
  durationMs,
  enums,
  expectRpcError,
  jsonPayload,
  registerNamespace,
  status,
  timestampMs,
  withDriver,
  WorkflowDriver,
} from './support/workflow-driver.js';

const { IndexedValueType, WorkflowExecutionStatus } = enums;

const sleep = (ms: number): Promise<void> => new Promise(resolve => setTimeout(resolve, ms));
const iso = (ms: number): string => new Date(ms).toISOString();
const timestamp = (ms: number): { seconds: number; nanos: number } =>
  ({ seconds: Math.floor(ms / 1_000), nanos: (ms % 1_000) * 1_000_000 });

function executions(response: RpcResponse): RpcResponse[] {
  return (response.executions ?? []) as RpcResponse[];
}

function ids(response: RpcResponse): string[] {
  return executions(response).map(execution => String(execution.execution.workflowId));
}

function tokenOf(response: RpcResponse): Buffer {
  return Buffer.from(response.nextPageToken ?? []);
}

async function listIds(driver: WorkflowDriver, query: string): Promise<string[]> {
  return ids(await driver.rpc('listWorkflowExecutions', { query }));
}

/** Matching IDs regardless of order, for filters whose assertions are about membership. */
async function matching(driver: WorkflowDriver, query: string): Promise<string[]> {
  return (await listIds(driver, query)).sort();
}

async function startTimeOf(driver: WorkflowDriver, workflowId: string): Promise<number> {
  return timestampMs((await driver.describe(workflowId)).workflowExecutionInfo.startTime);
}

/** Starts workflows one after another with distinct (millisecond) start times. */
async function startInOrder(driver: WorkflowDriver, workflowIds: string[], options: Record<string, unknown> = {}): Promise<void> {
  for (const workflowId of workflowIds) {
    await driver.start(workflowId, options);
    await sleep(3);
  }
}

async function complete(driver: WorkflowDriver, workflowId: string, commands = [command.completeWorkflow()]): Promise<void> {
  const task = await driver.pollWorkflowTask(`${workflowId}-queue`);
  await driver.completeWorkflowTask(task, commands);
  await sleep(3);
}

async function terminate(driver: WorkflowDriver, workflowId: string): Promise<void> {
  await driver.rpc('terminateWorkflowExecution', { workflowExecution: { workflowId }, reason: 'test' });
  await sleep(3);
}

/** A start-time filter wide enough to cover every run of a test, with both bounds set. */
function wideStartTimeFilter(): Record<string, unknown> {
  return { earliestTime: timestamp(Date.now() - 3_600_000), latestTime: timestamp(Date.now() + 3_600_000) };
}

test('listWorkflowExecutions filters on system search attributes and returns execution info', async () => {
  await withDriver('visibility-system', async driver => {
    const runningRunId = await driver.start('order-1', {
      workflowType: 'order', memo: { fields: { note: jsonPayload('hello') } },
    });
    const { runId: completedRunId } = await driver.startAndComplete('order-2', [command.completeWorkflow('ok')], {
      workflowType: 'order',
    });
    await driver.startAndComplete('invoice-1', [command.failWorkflow('declined')], { workflowType: 'invoice' });

    assert.deepEqual(await matching(driver, "WorkflowType = 'order'"), ['order-1', 'order-2']);
    assert.deepEqual(await matching(driver, "WorkflowId = 'order-2'"), ['order-2']);
    assert.deepEqual(await matching(driver, "ExecutionStatus = 'Running'"), ['order-1']);
    assert.deepEqual(await matching(driver, "ExecutionStatus = 'Completed'"), ['order-2']);
    assert.deepEqual(await matching(driver, "ExecutionStatus = 'Failed'"), ['invoice-1']);
    assert.deepEqual(await matching(driver, "ExecutionStatus != 'Running'"), ['invoice-1', 'order-2']);
    assert.deepEqual(await matching(driver, "TaskQueue = 'invoice-1-queue'"), ['invoice-1']);
    assert.deepEqual(await matching(driver, "RunId = '" + completedRunId + "'"), ['order-2']);
    assert.deepEqual(await matching(driver, 'CloseTime IS NULL'), ['order-1']);

    const listed = executions(await driver.rpc('listWorkflowExecutions', { query: "WorkflowType = 'order'" }));
    const running = listed.find(execution => execution.execution.workflowId === 'order-1')!;
    const runningDescribed = (await driver.describe('order-1')).workflowExecutionInfo;
    assert.equal(running.execution.runId, runningRunId);
    assert.equal(running.type.name, 'order');
    assert.equal(running.taskQueue, 'order-1-queue');
    assert.equal(running.status, WorkflowExecutionStatus.WORKFLOW_EXECUTION_STATUS_RUNNING);
    assert.equal(timestampMs(running.startTime), timestampMs(runningDescribed.startTime));
    assert.equal(timestampMs(running.executionTime), timestampMs(runningDescribed.startTime));
    assert.equal(running.closeTime, null);
    assert.equal(decodePayload(running.memo.fields.note), 'hello');

    const completed = listed.find(execution => execution.execution.workflowId === 'order-2')!;
    const completedDescribed = (await driver.describe('order-2')).workflowExecutionInfo;
    assert.equal(completed.execution.runId, completedRunId);
    assert.equal(completed.status, WorkflowExecutionStatus.WORKFLOW_EXECUTION_STATUS_COMPLETED);
    assert.equal(timestampMs(completed.startTime), timestampMs(completedDescribed.startTime));
    assert.equal(timestampMs(completed.closeTime), timestampMs(completedDescribed.closeTime));
    assert.equal(Number(completed.historyLength), 5);
  });
});

test('StartTime ranges combine with AND, OR, IN, STARTS_WITH and parentheses', async () => {
  await withDriver('visibility-ranges', async driver => {
    await startInOrder(driver, ['range-a', 'range-b', 'range-c', 'range-d']);
    await driver.start('other');
    const [a, b, c] = [
      await startTimeOf(driver, 'range-a'),
      await startTimeOf(driver, 'range-b'),
      await startTimeOf(driver, 'range-c'),
    ];
    assert.ok(a < b && b < c, 'start times are distinct and ordered');

    const rangeOnly = (query: string) => matching(driver, `WorkflowId STARTS_WITH 'range-' AND (${query})`);
    assert.deepEqual(await matching(driver, "WorkflowId STARTS_WITH 'range-'"), ['range-a', 'range-b', 'range-c', 'range-d']);
    assert.deepEqual(await rangeOnly(`StartTime >= '${iso(b)}'`), ['range-b', 'range-c', 'range-d']);
    assert.deepEqual(await rangeOnly(`StartTime > '${iso(b)}'`), ['range-c', 'range-d']);
    assert.deepEqual(await rangeOnly(`StartTime BETWEEN '${iso(b)}' AND '${iso(c)}'`), ['range-b', 'range-c']);
    assert.deepEqual(await rangeOnly(`StartTime < '${iso(b)}' OR WorkflowId = 'range-d'`), ['range-a', 'range-d']);
    assert.deepEqual(await matching(driver, `(WorkflowId = 'range-a' OR WorkflowId = 'range-b') AND StartTime > '${iso(a)}'`),
      ['range-b']);
    assert.deepEqual(await matching(driver, "WorkflowId IN ('range-a', 'range-c', 'missing')"), ['range-a', 'range-c']);
    assert.deepEqual(await matching(driver, `WorkflowId != 'range-a' AND StartTime <= '${iso(c)}'`), ['range-b', 'range-c']);
  });
});

test('executions list open runs newest-first before closed runs by close time, and ORDER BY overrides it', async () => {
  await withDriver('visibility-order', async driver => {
    await startInOrder(driver, ['q1', 'q2', 'q3', 'q4']);
    await complete(driver, 'q2');
    await complete(driver, 'q1');

    assert.deepEqual(await listIds(driver, ''), ['q4', 'q3', 'q1', 'q2']);
    assert.deepEqual(await listIds(driver, 'ORDER BY StartTime ASC'), ['q1', 'q2', 'q3', 'q4']);
    assert.deepEqual(await listIds(driver, 'ORDER BY WorkflowId DESC'), ['q4', 'q3', 'q2', 'q1']);
    assert.deepEqual(await listIds(driver, "ExecutionStatus = 'Completed' ORDER BY CloseTime ASC"), ['q2', 'q1']);
  });
});

test('list and scan pagination return every execution once, ignore runs started after the cursor, and reject bad tokens', async () => {
  await withDriver('visibility-pages', async driver => {
    await startInOrder(driver, ['p1', 'p2', 'p3', 'p4', 'p5']);

    const first = await driver.rpc('listWorkflowExecutions', { query: '', pageSize: 2 });
    assert.deepEqual(ids(first), ['p5', 'p4']);
    assert.ok(tokenOf(first).length > 0);
    // A run started after the first page sorts ahead of the cursor, so later pages do not repeat or include it.
    await driver.start('p6');
    const second = await driver.rpc('listWorkflowExecutions', { query: '', pageSize: 2, nextPageToken: tokenOf(first) });
    assert.deepEqual(ids(second), ['p3', 'p2']);
    assert.ok(tokenOf(second).length > 0);
    const third = await driver.rpc('listWorkflowExecutions', { query: '', pageSize: 2, nextPageToken: tokenOf(second) });
    assert.deepEqual(ids(third), ['p1']);
    assert.equal(tokenOf(third).length, 0);

    const everything = await driver.rpc('listWorkflowExecutions', { query: '', pageSize: 0 });
    assert.deepEqual(ids(everything), ['p6', 'p5', 'p4', 'p3', 'p2', 'p1']);
    assert.equal(tokenOf(everything).length, 0);

    const scanned: string[] = [];
    let token: Buffer = Buffer.alloc(0);
    let pages = 0;
    do {
      const page = await driver.rpc('scanWorkflowExecutions', {
        query: "WorkflowId != 'p3'", pageSize: 2, ...(token.length ? { nextPageToken: token } : {}),
      });
      assert.ok(ids(page).length <= 2);
      scanned.push(...ids(page));
      token = tokenOf(page);
      pages += 1;
    } while (token.length > 0 && pages < 10);
    assert.deepEqual([...scanned].sort(), ['p1', 'p2', 'p4', 'p5', 'p6']);
    assert.equal(pages, 3);

    await expectRpcError(driver.rpc('listWorkflowExecutions', {
      query: '', pageSize: 2, nextPageToken: Buffer.from('not-a-page-token'),
    }), status.INVALID_ARGUMENT);
  });
});

test('custom Keyword, Int, Bool and Datetime search attributes are queryable and listed', async () => {
  const harness = await startControlPlaneHarness();
  try {
    await registerNamespace(harness, 'visibility-custom');
    await harness.operator('addSearchAttributes', {
      namespace: 'visibility-custom',
      searchAttributes: {
        CustomerId: IndexedValueType.INDEXED_VALUE_TYPE_KEYWORD,
        Priority: IndexedValueType.INDEXED_VALUE_TYPE_INT,
        Vip: IndexedValueType.INDEXED_VALUE_TYPE_BOOL,
        DueAt: IndexedValueType.INDEXED_VALUE_TYPE_DATETIME,
      },
    });
    const driver = new WorkflowDriver(harness, 'visibility-custom');
    const attributes = (customer: string, priority: number, vip: boolean, dueAt: string) => ({
      indexedFields: {
        CustomerId: jsonPayload(customer),
        Priority: jsonPayload(priority),
        Vip: jsonPayload(vip),
        DueAt: jsonPayload(dueAt),
      },
    });
    await driver.start('sa-1', { searchAttributes: attributes('c1', 1, true, '2030-01-01T00:00:00Z') });
    await sleep(3);
    await driver.start('sa-2', { searchAttributes: attributes('c2', 5, false, '2031-01-01T00:00:00Z') });
    await sleep(3);
    await driver.startAndComplete('sa-3', [command.completeWorkflow()], {
      searchAttributes: attributes('c1', 10, false, '2032-01-01T00:00:00Z'),
    });

    assert.deepEqual(await matching(driver, "CustomerId = 'c1'"), ['sa-1', 'sa-3']);
    assert.deepEqual(await matching(driver, "CustomerId IN ('c2', 'c9')"), ['sa-2']);
    assert.deepEqual(await matching(driver, 'Priority >= 5'), ['sa-2', 'sa-3']);
    assert.deepEqual(await matching(driver, 'Priority < 5'), ['sa-1']);
    assert.deepEqual(await matching(driver, 'Priority BETWEEN 2 AND 7'), ['sa-2']);
    assert.deepEqual(await matching(driver, 'Priority NOT BETWEEN 2 AND 7'), ['sa-1', 'sa-3']);
    assert.deepEqual(await matching(driver, 'Vip = true'), ['sa-1']);
    assert.deepEqual(await matching(driver, 'Vip = false'), ['sa-2', 'sa-3']);
    assert.deepEqual(await matching(driver, "DueAt > '2030-06-01T00:00:00Z'"), ['sa-2', 'sa-3']);
    assert.deepEqual(await matching(driver, "DueAt <= '2031-01-01T00:00:00Z'"), ['sa-1', 'sa-2']);
    assert.deepEqual(await matching(driver, "CustomerId = 'c1' AND ExecutionStatus = 'Running'"), ['sa-1']);
    assert.deepEqual(await listIds(driver, 'ORDER BY Priority DESC'), ['sa-3', 'sa-2', 'sa-1']);

    const listed = executions(await driver.rpc('listWorkflowExecutions', { query: "WorkflowId = 'sa-2'" }));
    const fields = listed[0]!.searchAttributes.indexedFields;
    assert.equal(decodePayload(fields.CustomerId), 'c2');
    assert.equal(decodePayload(fields.Priority), 5);
    assert.equal(decodePayload(fields.Vip), false);
    assert.equal(decodePayload(fields.DueAt), '2031-01-01T00:00:00Z');

    // An upsert from the workflow is visible to later queries.
    await complete(driver, 'sa-1', [command.upsertSearchAttributes({ Priority: jsonPayload(7) })]);
    assert.deepEqual(await matching(driver, 'Priority BETWEEN 2 AND 7'), ['sa-1', 'sa-2']);
    const upserted = executions(await driver.rpc('listWorkflowExecutions', { query: "WorkflowId = 'sa-1'" }))[0]!;
    assert.equal(decodePayload(upserted.searchAttributes.indexedFields.Priority), 7);

    await expectRpcError(driver.rpc('listWorkflowExecutions', { query: "Priority = 'high'" }), status.INVALID_ARGUMENT);
    await expectRpcError(driver.rpc('listWorkflowExecutions', { query: 'Vip = 1' }), status.INVALID_ARGUMENT);
    await expectRpcError(driver.startRaw('sa-bad', {
      searchAttributes: { indexedFields: { Priority: jsonPayload('high') } },
    }), status.INVALID_ARGUMENT);
  } finally {
    await harness.close();
  }
});

test('legacy single-value attributes and root IDs are available in visibility', async () => {
  const harness = await startControlPlaneHarness();
  try {
    await registerNamespace(harness, 'visibility-legacy');
    await harness.operator('addSearchAttributes', {
      namespace: 'visibility-legacy', searchAttributes: { Priority: IndexedValueType.INDEXED_VALUE_TYPE_INT },
    });
    const driver = new WorkflowDriver(harness, 'visibility-legacy');
    const runId = await driver.start('legacy', { searchAttributes: { indexedFields: { Priority: jsonPayload([42]) } } });
    assert.deepEqual(await matching(driver, 'Priority = 42'), ['legacy']);
    assert.deepEqual(await matching(driver, "RootWorkflowId = 'legacy'"), ['legacy']);
    assert.deepEqual(await matching(driver, `RootRunId = '${runId}'`), ['legacy']);
    await expectRpcError(driver.startRaw('invalid-list', {
      searchAttributes: { indexedFields: { Priority: jsonPayload([1, 2]) } },
    }), status.INVALID_ARGUMENT);
    await complete(driver, 'legacy', [command.upsertSearchAttributes({ Priority: jsonPayload([43]) })]);
    assert.deepEqual(await matching(driver, 'Priority = 43'), ['legacy']);
  } finally {
    await harness.close();
  }
});

test('countWorkflowExecutions counts matches and groups by ExecutionStatus', async () => {
  await withDriver('visibility-count', async driver => {
    await driver.start('run-1', { workflowType: 'count-wf' });
    await driver.start('run-2', { workflowType: 'other-wf' });
    await driver.startAndComplete('done-1', [command.completeWorkflow()], { workflowType: 'count-wf' });
    await driver.startAndComplete('done-2', [command.completeWorkflow()], { workflowType: 'count-wf' });
    await driver.startAndComplete('fail-1', [command.failWorkflow('boom')], { workflowType: 'count-wf' });
    await driver.start('term-1', { workflowType: 'count-wf' });
    await terminate(driver, 'term-1');

    const count = async (query: string) => Number((await driver.rpc('countWorkflowExecutions', { query })).count);
    assert.equal(await count(''), 6);
    assert.equal(await count("WorkflowType = 'count-wf'"), 5);
    assert.equal(await count("ExecutionStatus = 'Completed'"), 2);
    assert.equal(await count("WorkflowType = 'missing'"), 0);

    const grouped = async (query: string) => {
      const response = await driver.rpc('countWorkflowExecutions', { query });
      const groups = Object.fromEntries((response.groups as RpcResponse[]).map(group => {
        assert.equal(group.groupValues.length, 1);
        return [String(decodePayload(group.groupValues[0])), Number(group.count)];
      }));
      return { total: Number(response.count), groups };
    };
    assert.deepEqual(await grouped('GROUP BY ExecutionStatus'), {
      total: 6, groups: { Running: 2, Completed: 2, Failed: 1, Terminated: 1 },
    });
    assert.deepEqual(await grouped("WorkflowType = 'count-wf' GROUP BY ExecutionStatus"), {
      total: 5, groups: { Running: 1, Completed: 2, Failed: 1, Terminated: 1 },
    });

    await expectRpcError(driver.rpc('countWorkflowExecutions', { query: 'GROUP BY WorkflowType' }), status.INVALID_ARGUMENT);
    await expectRpcError(driver.rpc('countWorkflowExecutions', { query: 'Bogus = 1' }), status.INVALID_ARGUMENT);
  });
});

test('getSearchAttributes lists the system search attributes with their types', async () => {
  await withDriver('visibility-keys', async driver => {
    const { keys } = await driver.harness.rpc('getSearchAttributes', {});
    const expected: Record<string, number> = {
      WorkflowId: IndexedValueType.INDEXED_VALUE_TYPE_KEYWORD,
      RunId: IndexedValueType.INDEXED_VALUE_TYPE_KEYWORD,
      WorkflowType: IndexedValueType.INDEXED_VALUE_TYPE_KEYWORD,
      TaskQueue: IndexedValueType.INDEXED_VALUE_TYPE_KEYWORD,
      ExecutionStatus: IndexedValueType.INDEXED_VALUE_TYPE_KEYWORD,
      StartTime: IndexedValueType.INDEXED_VALUE_TYPE_DATETIME,
      CloseTime: IndexedValueType.INDEXED_VALUE_TYPE_DATETIME,
      ExecutionTime: IndexedValueType.INDEXED_VALUE_TYPE_DATETIME,
      ExecutionDuration: IndexedValueType.INDEXED_VALUE_TYPE_INT,
      HistoryLength: IndexedValueType.INDEXED_VALUE_TYPE_INT,
      HistorySizeBytes: IndexedValueType.INDEXED_VALUE_TYPE_INT,
      StateTransitionCount: IndexedValueType.INDEXED_VALUE_TYPE_INT,
      BuildIds: IndexedValueType.INDEXED_VALUE_TYPE_KEYWORD_LIST,
      TemporalChangeVersion: IndexedValueType.INDEXED_VALUE_TYPE_KEYWORD_LIST,
      TemporalScheduledStartTime: IndexedValueType.INDEXED_VALUE_TYPE_DATETIME,
      TemporalSchedulePaused: IndexedValueType.INDEXED_VALUE_TYPE_BOOL,
    };
    for (const [name, type] of Object.entries(expected)) {
      assert.equal(keys[name], type, `${name} has indexed value type ${type}`);
    }
  });
});

test('listOpenWorkflowExecutions filters by workflow ID, type and start time and pages newest-first', async () => {
  await withDriver('visibility-open', async driver => {
    await startInOrder(driver, ['open-a'], { workflowType: 'alpha' });
    await startInOrder(driver, ['open-b'], { workflowType: 'beta' });
    await startInOrder(driver, ['open-c'], { workflowType: 'alpha' });
    await driver.startAndComplete('closed-a', [command.completeWorkflow()], { workflowType: 'alpha' });
    // Follow-up pages must repeat the original request, so the time window is fixed once.
    const window = wideStartTimeFilter();
    const listOpen = (request: Record<string, unknown>) => driver.rpc('listOpenWorkflowExecutions', {
      maximumPageSize: 10, startTimeFilter: window, ...request,
    });

    const all = await listOpen({});
    assert.deepEqual(ids(all), ['open-c', 'open-b', 'open-a']);
    assert.ok(executions(all).every(execution =>
      execution.status === WorkflowExecutionStatus.WORKFLOW_EXECUTION_STATUS_RUNNING && execution.closeTime === null));
    assert.deepEqual(ids(await listOpen({ executionFilter: { workflowId: 'open-b' } })), ['open-b']);
    assert.deepEqual(ids(await listOpen({ typeFilter: { name: 'alpha' } })), ['open-c', 'open-a']);
    const startedB = await startTimeOf(driver, 'open-b');
    assert.deepEqual(ids(await listOpen({
      startTimeFilter: { earliestTime: timestamp(startedB), latestTime: timestamp(Date.now() + 60_000) },
    })), ['open-c', 'open-b']);
    assert.deepEqual(ids(await listOpen({
      startTimeFilter: { earliestTime: timestamp(startedB - 60_000), latestTime: timestamp(startedB) },
    })), ['open-b', 'open-a']);

    const first = await listOpen({ maximumPageSize: 2 });
    assert.deepEqual(ids(first), ['open-c', 'open-b']);
    const second = await listOpen({ maximumPageSize: 2, nextPageToken: tokenOf(first) });
    assert.deepEqual(ids(second), ['open-a']);
    assert.equal(tokenOf(second).length, 0);
  });
});

test('listClosedWorkflowExecutions filters by status, type and workflow ID and pages by close time', async () => {
  await withDriver('visibility-closed', async driver => {
    await driver.start('still-open');
    await driver.startAndComplete('done-1', [command.completeWorkflow()]);
    await sleep(3);
    await driver.startAndComplete('fail-1', [command.failWorkflow('boom')]);
    await sleep(3);
    await driver.start('term-1');
    await terminate(driver, 'term-1');
    await driver.startAndComplete('done-2', [command.completeWorkflow()], { workflowType: 'other' });
    const window = wideStartTimeFilter();
    const listClosed = (request: Record<string, unknown>) => driver.rpc('listClosedWorkflowExecutions', {
      maximumPageSize: 10, startTimeFilter: window, ...request,
    });

    const all = await listClosed({});
    assert.deepEqual(ids(all), ['done-2', 'term-1', 'fail-1', 'done-1']);
    assert.deepEqual(executions(all).map(execution => execution.status), [
      WorkflowExecutionStatus.WORKFLOW_EXECUTION_STATUS_COMPLETED,
      WorkflowExecutionStatus.WORKFLOW_EXECUTION_STATUS_TERMINATED,
      WorkflowExecutionStatus.WORKFLOW_EXECUTION_STATUS_FAILED,
      WorkflowExecutionStatus.WORKFLOW_EXECUTION_STATUS_COMPLETED,
    ]);
    assert.ok(executions(all).every(execution => timestampMs(execution.closeTime) >= timestampMs(execution.startTime)));
    assert.deepEqual(ids(await listClosed({
      statusFilter: { status: WorkflowExecutionStatus.WORKFLOW_EXECUTION_STATUS_FAILED },
    })), ['fail-1']);
    assert.deepEqual(ids(await listClosed({
      statusFilter: { status: WorkflowExecutionStatus.WORKFLOW_EXECUTION_STATUS_COMPLETED },
    })), ['done-2', 'done-1']);
    assert.deepEqual(ids(await listClosed({ typeFilter: { name: 'other' } })), ['done-2']);
    assert.deepEqual(ids(await listClosed({ executionFilter: { workflowId: 'term-1' } })), ['term-1']);
    assert.deepEqual(ids(await listClosed({ executionFilter: { workflowId: 'still-open' } })), []);

    const first = await listClosed({ maximumPageSize: 3 });
    assert.deepEqual(ids(first), ['done-2', 'term-1', 'fail-1']);
    const second = await listClosed({ maximumPageSize: 3, nextPageToken: tokenOf(first) });
    assert.deepEqual(ids(second), ['done-1']);
    assert.equal(tokenOf(second).length, 0);
  });
});

test('listClosedWorkflowExecutions applies its startTimeFilter to the close time',
  async () => {
    await withDriver('visibility-closed-time', async driver => {
      await driver.start('slow-close');
      const task = await driver.pollWorkflowTask('slow-close-queue');
      const startTime = await startTimeOf(driver, 'slow-close');
      await sleep(40);
      await driver.completeWorkflowTask(task, [command.completeWorkflow()]);
      const closeTime = timestampMs((await driver.describe('slow-close')).workflowExecutionInfo.closeTime);
      const between = startTime + 10;
      assert.ok(closeTime > between);

      const closedAfter = await driver.rpc('listClosedWorkflowExecutions', {
        maximumPageSize: 10,
        startTimeFilter: { earliestTime: timestamp(between), latestTime: timestamp(closeTime + 60_000) },
      });
      assert.deepEqual(ids(closedAfter), ['slow-close']);
      const closedBefore = await driver.rpc('listClosedWorkflowExecutions', {
        maximumPageSize: 10,
        startTimeFilter: { earliestTime: timestamp(startTime - 60_000), latestTime: timestamp(between) },
      });
      assert.deepEqual(ids(closedBefore), []);
    });
  });

test('legacy list requests whose earliestTime is after latestTime are rejected with INVALID_ARGUMENT', async () => {
    await withDriver('visibility-bad-range', async driver => {
      await driver.start('any');
      const now = Date.now();
      for (const method of ['listOpenWorkflowExecutions', 'listClosedWorkflowExecutions']) {
        await expectRpcError(driver.rpc(method, {
          maximumPageSize: 10,
          startTimeFilter: { earliestTime: timestamp(now + 60_000), latestTime: timestamp(now - 60_000) },
        }), status.INVALID_ARGUMENT);
      }
    });
  });

test('malformed queries fail with INVALID_ARGUMENT and unknown namespaces with NOT_FOUND', async () => {
  await withDriver('visibility-errors', async driver => {
    await driver.start('present');
    for (const query of [
      'Bogus = 1',
      'WorkflowId = ',
      "WorkflowId = 'present' AND",
      "(WorkflowId = 'present'",
      "HistoryLength = 'long'",
      'WorkflowId = present',
      "WorkflowId ~ 'present'",
    ]) {
      await expectRpcError(driver.rpc('listWorkflowExecutions', { query }), status.INVALID_ARGUMENT);
    }
    await expectRpcError(driver.rpc('scanWorkflowExecutions', { query: 'Bogus = 1' }), status.INVALID_ARGUMENT);
    await expectRpcError(driver.rpc('countWorkflowExecutions', { query: 'WorkflowId = ' }), status.INVALID_ARGUMENT);

    await expectRpcError(driver.startRaw('unregistered', {
      searchAttributes: { indexedFields: { NotRegistered: jsonPayload('x') } },
    }), status.INVALID_ARGUMENT);
    await expectRpcError(driver.startRaw('system-owned', {
      searchAttributes: { indexedFields: { HistoryLength: jsonPayload(3) } },
    }), status.INVALID_ARGUMENT);
    assert.deepEqual(await listIds(driver, ''), ['present']);

    const elsewhere = { namespace: 'no-such-namespace' };
    await expectRpcError(driver.harness.rpc('listWorkflowExecutions', { ...elsewhere, query: '' }), status.NOT_FOUND);
    await expectRpcError(driver.harness.rpc('scanWorkflowExecutions', { ...elsewhere, query: '' }), status.NOT_FOUND);
    await expectRpcError(driver.harness.rpc('countWorkflowExecutions', { ...elsewhere, query: '' }), status.NOT_FOUND);
    await expectRpcError(driver.harness.rpc('listOpenWorkflowExecutions', {
      ...elsewhere, maximumPageSize: 10, startTimeFilter: wideStartTimeFilter(),
    }), status.NOT_FOUND);
    await expectRpcError(driver.harness.rpc('listClosedWorkflowExecutions', {
      ...elsewhere, maximumPageSize: 10, startTimeFilter: wideStartTimeFilter(),
    }), status.NOT_FOUND);
  });
});

test('listed closed executions report their execution duration', async () => {
    await withDriver('visibility-duration', async driver => {
      await driver.start('measured');
      await sleep(5);
      await complete(driver, 'measured');
      const [listed] = executions(await driver.rpc('listWorkflowExecutions', { query: "WorkflowId = 'measured'" }));
      assert.ok(listed?.executionDuration, 'executionDuration is set for a closed execution');
      assert.equal(durationMs(listed.executionDuration),
        timestampMs(listed.closeTime) - timestampMs(listed.executionTime));
    });
  });
