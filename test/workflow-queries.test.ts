import assert from 'node:assert/strict';
import { test } from 'node:test';
import { temporalProtoRoot } from '../src/temporal-proto.js';
import { interposeOnce, startInProcessService, startPeerService, type InProcessService } from './support/in-process-service.js';
import {
  command,
  decodePayloads,
  enums,
  eventNames,
  expectRpcError,
  jsonPayload,
  jsonPayloads,
  registerNamespace,
  seconds,
  status,
  withDriver,
  type RpcResponse,
  WorkflowDriver,
} from './support/workflow-driver.js';

const { QueryRejectCondition, QueryResultType, WorkflowExecutionStatus } = enums;
const ANSWERED = QueryResultType.QUERY_RESULT_TYPE_ANSWERED;

test('a delayed first task rejects queries that cannot wait and accepts them after a signal bypasses the delay', async () => {
  await withDriver('queries-start-delay', async driver => {
    const workflowId = 'wf-delayed-query';
    const taskQueue = `${workflowId}-queue`;
    await driver.start(workflowId, { workflowStartDelay: seconds(30) });
    const request = { namespace: driver.namespace, execution: { workflowId }, query: { queryType: 'state' } };
    for (const deadline of [new Date(Date.now() + 5_000), Infinity]) {
      const error = await expectRpcError(driver.harness.rpc('queryWorkflow', request, deadline),
        status.FAILED_PRECONDITION, /Workflow task is not scheduled yet/);
      const encoded = error.metadata.get('grpc-status-details-bin')[0];
      assert.ok(encoded instanceof Buffer);
      assert.equal(temporalProtoRoot.google.rpc.Status.decode(encoded).details[0]?.type_url,
        'type.googleapis.com/temporal.api.errordetails.v1.WorkflowNotReadyFailure');
    }
    await driver.rpc('signalWithStartWorkflowExecution', {
      workflowId, workflowType: { name: 'test-workflow' }, taskQueue: { name: taskQueue },
      identity: 'client', requestId: 'bypass-delay', signalName: 'wake',
    });
    const pending = driver.harness.rpc('queryWorkflow', request, Infinity);
    void pending.catch(() => undefined);
    const task = await driver.pollWorkflowTask(taskQueue);
    await answerQueries(driver, task);
    await pending;
  });
});

test('a query with enough time waits for the delayed first workflow task', async () => {
  await withDriver('queries-start-delay-wait', async driver => {
    const workflowId = 'wf-delayed-query-wait';
    const taskQueue = `${workflowId}-queue`;
    await driver.start(workflowId, { workflowStartDelay: seconds(1) });
    await withQueries(driver, taskQueue, async query => {
      const pending = query({ execution: { workflowId }, query: { queryType: 'state' } });
      await new Promise(resolve => setTimeout(resolve, 1_100));
      await driver.harness.service.processDueTimers();
      const task = await driver.pollWorkflowTask(taskQueue);
      await answerQueries(driver, task);
      await pending;
    });
  });
});

test('queries fail fast after repeated workflow task failures and recover after a successful task', async () => {
  await withDriver('queries-task-failures', async driver => {
    const workflowId = 'wf-task-failures';
    const taskQueue = `${workflowId}-queue`;
    await driver.start(workflowId);
    for (let attempt = 1; attempt <= 2; attempt++) {
      const task = await driver.pollWorkflowTask(taskQueue);
      assert.equal(task.attempt, attempt);
      await driver.rpc('respondWorkflowTaskFailed', { taskToken: task.taskToken, identity: 'worker', cause: 1 });
    }
    const request = { execution: { workflowId }, query: { queryType: 'state' } };
    const checkNotReady = async (): Promise<void> => {
      const error = await expectRpcError(driver.rpc('queryWorkflow', request), status.FAILED_PRECONDITION,
        /Workflow Task in failed state/);
      const encoded = error.metadata.get('grpc-status-details-bin')[0];
      assert.ok(encoded instanceof Buffer);
      const detail = temporalProtoRoot.google.rpc.Status.decode(encoded).details[0];
      assert.equal(detail?.type_url, 'type.googleapis.com/temporal.api.errordetails.v1.WorkflowNotReadyFailure');
    };
    await checkNotReady();
    const retry = await driver.pollWorkflowTask(taskQueue);
    assert.equal(retry.attempt, 3);
    await checkNotReady();
    await driver.completeWorkflowTask(retry);
    await withQueries(driver, taskQueue, async query => {
      const pending = query(request);
      const task = await driver.pollWorkflowTask(taskQueue);
      await answerQueries(driver, task);
      await pending;
    });
  });
});

test('a reset workflow task attempt allows queries despite earlier failures', async () => {
  await withDriver('queries-task-reset', async driver => {
    const workflowId = 'wf-task-reset';
    const taskQueue = `${workflowId}-queue`;
    await driver.start(workflowId);
    const first = await driver.pollWorkflowTask(taskQueue);
    await driver.rpc('respondWorkflowTaskFailed', { taskToken: first.taskToken, identity: 'worker', cause: 1 });
    const second = await driver.pollWorkflowTask(taskQueue);
    await driver.rpc('respondWorkflowTaskFailed', {
      taskToken: second.taskToken, identity: 'worker',
      cause: enums.WorkflowTaskFailedCause.WORKFLOW_TASK_FAILED_CAUSE_RESET_WORKFLOW,
    });
    await withQueries(driver, taskQueue, async query => {
      const pending = query({ execution: { workflowId }, query: { queryType: 'state' } });
      await new Promise(resolve => setTimeout(resolve, 100));
      const task = await driver.pollWorkflowTask(taskQueue);
      assert.equal(task.attempt, 2);
      await answerQueries(driver, task);
      await pending;
    });
  });
});

type QueryCall = (request: Record<string, unknown>) => Promise<RpcResponse>;

/**
 * Runs `body` with a `query` function that issues QueryWorkflow calls without awaiting them. If the
 * body fails while a query still waits for a worker, the outstanding query tasks are answered so
 * every call settles before the harness closes, instead of hanging until the client deadline.
 */
async function withQueries(
  driver: WorkflowDriver,
  taskQueue: string,
  body: (query: QueryCall) => Promise<void>,
): Promise<void> {
  const calls: Array<{ promise: Promise<RpcResponse>; settled: boolean }> = [];
  const query: QueryCall = request => {
    const call = { promise: driver.rpc('queryWorkflow', request), settled: false };
    call.promise.then(() => { call.settled = true; }, () => { call.settled = true; });
    calls.push(call);
    return call.promise;
  };
  try {
    await body(query);
  } finally {
    for (let attempt = 0; attempt < 3 && calls.some(call => !call.settled); attempt++) {
      const task = await driver.pollWorkflowTaskOrNone(taskQueue).catch(() => undefined);
      if (task) await answerQueries(driver, task);
    }
    await Promise.allSettled(calls.map(call => call.promise));
  }
}

/** Answers whatever queries `task` carries, as a query-only task or as a workflow task. */
async function answerQueries(driver: WorkflowDriver, task: RpcResponse): Promise<void> {
  const queryIds = Object.keys(task.queries ?? {});
  if (!task.query && queryIds.length === 0) return;
  try {
    await driver.rpc('respondQueryTaskCompleted', {
      taskToken: task.taskToken, completedType: ANSWERED, queryResult: jsonPayloads(null),
    });
  } catch {
    await driver.completeWorkflowTask(task, [], {
      queryResults: Object.fromEntries(queryIds.map(id => [id, { resultType: ANSWERED, answer: jsonPayloads(null) }])),
    }).catch(() => undefined);
  }
}

/**
 * The query a query-only task carries. Temporal sets the legacy `query` field; the sole `queries`
 * entry is accepted too so the round-trip tests stay independent of that (separately tested) shape.
 */
function carriedQuery(task: RpcResponse): RpcResponse {
  if (task.query) return task.query as RpcResponse;
  const queries = Object.values(task.queries ?? {}) as RpcResponse[];
  assert.equal(queries.length, 1, 'the query task carries exactly one query');
  return queries[0]!;
}

const START_AND_FIRST_TASK = [
  'WORKFLOW_EXECUTION_STARTED', 'WORKFLOW_TASK_SCHEDULED', 'WORKFLOW_TASK_STARTED', 'WORKFLOW_TASK_COMPLETED',
];

test('a query with no workflow task outstanding is dispatched as a query task and answered by RespondQueryTaskCompleted', async () => {
  await withDriver('queries-legacy', async driver => {
    const { runId, taskQueue } = await driver.startAndComplete('wf-legacy', []);
    await withQueries(driver, taskQueue, async query => {
      // NOT_OPEN only rejects closed workflows: a running one is still queried.
      const pending = query({
        execution: { workflowId: 'wf-legacy' },
        query: {
          queryType: 'getState',
          queryArgs: jsonPayloads('verbose'),
          header: { fields: { trace: jsonPayload('trace-1') } },
        },
        queryRejectCondition: QueryRejectCondition.QUERY_REJECT_CONDITION_NOT_OPEN,
      });

      const task = await driver.pollWorkflowTask(taskQueue);
      assert.equal(task.workflowExecution.workflowId, 'wf-legacy');
      assert.equal(task.workflowExecution.runId, runId);
      assert.equal(task.workflowType.name, 'test-workflow');
      assert.deepEqual(eventNames(task.history.events), START_AND_FIRST_TASK,
        'the query task replays the full history and schedules no workflow task events');
      assert.equal(task.messages.length, 0);
      const carried = carriedQuery(task);
      assert.equal(carried.queryType, 'getState');
      assert.deepEqual(decodePayloads(carried.queryArgs), ['verbose']);
      assert.deepEqual(decodePayloads({ payloads: [carried.header.fields.trace] }), ['trace-1']);

      await driver.rpc('respondQueryTaskCompleted', {
        taskToken: task.taskToken,
        completedType: ANSWERED,
        queryResult: jsonPayloads({ count: 3 }),
      });
      const response = await pending;
      assert.deepEqual(decodePayloads(response.queryResult), [{ count: 3 }]);
      assert.equal(response.queryRejected, null);
      assert.deepEqual({ ...response.link?.workflow }, {
        namespace: driver.namespace,
        workflowId: 'wf-legacy',
        runId,
        reason: 'Query processed',
      });
    });

    assert.deepEqual(await driver.historyNames('wf-legacy'), START_AND_FIRST_TASK, 'queries never write history');
    assert.equal((await driver.describe('wf-legacy')).pendingWorkflowTask, null);
    assert.equal(await driver.pollWorkflowTaskOrNone(taskQueue), undefined, 'answering a query schedules nothing');
  });
});

test('a query-only task carries the query in the legacy `query` field, not in the `queries` map',
  async () => {
    await withDriver('queries-legacy-shape', async driver => {
      const { taskQueue } = await driver.startAndComplete('wf-shape', []);
      await withQueries(driver, taskQueue, async query => {
        const pending = query({ execution: { workflowId: 'wf-shape' }, query: { queryType: 'getState' } });
        const task = await driver.pollWorkflowTask(taskQueue);
        try {
          assert.equal(task.query?.queryType, 'getState');
          assert.deepEqual(Object.keys(task.queries), [], 'the queries map is reserved for queries attached to workflow tasks');
        } finally {
          await answerQueries(driver, task);
        }
        await pending;
      });
    });
  });

test('a FAILED query answer fails QueryWorkflow with INVALID_ARGUMENT (QueryFailed) carrying the worker message',
  async () => {
    await withDriver('queries-failed', async driver => {
      const { taskQueue } = await driver.startAndComplete('wf-failed-query', []);
      await withQueries(driver, taskQueue, async query => {
        const pending = query({ execution: { workflowId: 'wf-failed-query' }, query: { queryType: 'unknownQuery' } });
        const task = await driver.pollWorkflowTask(taskQueue);
        await driver.rpc('respondQueryTaskCompleted', {
          taskToken: task.taskToken,
          completedType: QueryResultType.QUERY_RESULT_TYPE_FAILED,
          errorMessage: 'unknown queryType unknownQuery',
        });
        await expectRpcError(pending, status.INVALID_ARGUMENT, /unknown queryType unknownQuery/);
      });
      assert.deepEqual(await driver.historyNames('wf-failed-query'), START_AND_FIRST_TASK);
    });
  });

test('a query arriving while a workflow task is pending is delivered with that workflow task and answered through queryResults',
  async () => {
    await withDriver('queries-buffered', async driver => {
      const { taskQueue } = await driver.startAndComplete('wf-buffered', []);
      await driver.rpc('signalWorkflowExecution', {
        workflowExecution: { workflowId: 'wf-buffered' }, signalName: 'advance', identity: 'client', requestId: 'signal-1',
      });
      await withQueries(driver, taskQueue, async query => {
        const pending = query({ execution: { workflowId: 'wf-buffered' }, query: { queryType: 'progress' } });
        // Let the server register the query before the worker picks up the pending workflow task.
        await new Promise(resolve => setTimeout(resolve, 100));

        const task = await driver.pollWorkflowTask(taskQueue);
        assert.deepEqual(eventNames(task.history.events).slice(4),
          ['WORKFLOW_EXECUTION_SIGNALED', 'WORKFLOW_TASK_SCHEDULED', 'WORKFLOW_TASK_STARTED'],
          'the query rides on the workflow task that delivers the signal');
        assert.equal(task.query, null);
        const queryIds = Object.keys(task.queries);
        assert.equal(queryIds.length, 1, 'the buffered query is attached to the workflow task');
        assert.equal(task.queries[queryIds[0]!].queryType, 'progress');

        await driver.completeWorkflowTask(task, [], {
          queryResults: { [queryIds[0]!]: { resultType: ANSWERED, answer: jsonPayloads('after-signal') } },
        });
        assert.deepEqual(decodePayloads((await pending).queryResult), ['after-signal'],
          'the answer reflects the state after the signal was processed');
      });
      assert.deepEqual(await driver.historyNames('wf-buffered'), [
        ...START_AND_FIRST_TASK,
        'WORKFLOW_EXECUTION_SIGNALED', 'WORKFLOW_TASK_SCHEDULED', 'WORKFLOW_TASK_STARTED', 'WORKFLOW_TASK_COMPLETED',
      ]);
      assert.equal(await driver.pollWorkflowTaskOrNone(taskQueue), undefined, 'no separate query task is left behind');
    });
  });

test('concurrent queries are answered independently and each result reaches its own caller', async () => {
  await withDriver('queries-concurrent', async driver => {
    const { taskQueue } = await driver.startAndComplete('wf-concurrent', []);
    await withQueries(driver, taskQueue, async query => {
      const first = query({ execution: { workflowId: 'wf-concurrent' }, query: { queryType: 'first' } });
      const second = query({ execution: { workflowId: 'wf-concurrent' }, query: { queryType: 'second' } });
      const tasks = [await driver.pollWorkflowTask(taskQueue), await driver.pollWorkflowTask(taskQueue)];
      const byType = new Map(tasks.map(task => [String(carriedQuery(task).queryType), task]));
      assert.deepEqual([...byType.keys()].sort(), ['first', 'second'], 'each query gets its own task');

      await driver.rpc('respondQueryTaskCompleted', {
        taskToken: byType.get('second')!.taskToken, completedType: ANSWERED, queryResult: jsonPayloads('answer-2'),
      });
      assert.deepEqual(decodePayloads((await second).queryResult), ['answer-2']);
      await driver.rpc('respondQueryTaskCompleted', {
        taskToken: byType.get('first')!.taskToken, completedType: ANSWERED, queryResult: jsonPayloads('answer-1'),
      });
      assert.deepEqual(decodePayloads((await first).queryResult), ['answer-1']);
    });
  });
});

test('a query task can be answered only once; the second RespondQueryTaskCompleted is NOT_FOUND', async () => {
  await withDriver('queries-answer-twice', async driver => {
    const { taskQueue } = await driver.startAndComplete('wf-twice', []);
    await withQueries(driver, taskQueue, async query => {
      const pending = query({ execution: { workflowId: 'wf-twice' }, query: { queryType: 'state' } });
      const task = await driver.pollWorkflowTask(taskQueue);
      await driver.rpc('respondQueryTaskCompleted', {
        taskToken: task.taskToken, completedType: ANSWERED, queryResult: jsonPayloads('first'),
      });
      await expectRpcError(driver.rpc('respondQueryTaskCompleted', {
        taskToken: task.taskToken, completedType: ANSWERED, queryResult: jsonPayloads('second'),
      }), status.NOT_FOUND);
      assert.deepEqual(decodePayloads((await pending).queryResult), ['first']);
    });
  });
});

test('NOT_OPEN rejects queries on closed workflows with their close status and dispatches nothing', async () => {
  await withDriver('queries-not-open', async driver => {
    const { taskQueue: completedQueue, runId } = await driver.startAndComplete('wf-completed', [command.completeWorkflow('done')]);
    const completed = await driver.rpc('queryWorkflow', {
      execution: { workflowId: 'wf-completed' },
      query: { queryType: 'state' },
      queryRejectCondition: QueryRejectCondition.QUERY_REJECT_CONDITION_NOT_OPEN,
    });
    assert.equal(completed.queryRejected?.status, WorkflowExecutionStatus.WORKFLOW_EXECUTION_STATUS_COMPLETED);
    assert.deepEqual({ ...completed.link?.workflow }, {
      namespace: driver.namespace,
      workflowId: 'wf-completed',
      runId,
      reason: 'Query rejected',
    });
    assert.equal(completed.queryResult, null);
    assert.equal(await driver.pollWorkflowTaskOrNone(completedQueue), undefined);

    const { taskQueue: terminatedQueue } = await driver.startAndComplete('wf-terminated', []);
    await driver.rpc('terminateWorkflowExecution', {
      workflowExecution: { workflowId: 'wf-terminated' }, reason: 'test', identity: 'client',
    });
    const terminated = await driver.rpc('queryWorkflow', {
      execution: { workflowId: 'wf-terminated' },
      query: { queryType: 'state' },
      queryRejectCondition: QueryRejectCondition.QUERY_REJECT_CONDITION_NOT_OPEN,
    });
    assert.equal(terminated.queryRejected?.status, WorkflowExecutionStatus.WORKFLOW_EXECUTION_STATUS_TERMINATED);
    assert.equal(await driver.pollWorkflowTaskOrNone(terminatedQueue), undefined);
  });
});

test('NOT_COMPLETED_CLEANLY rejects a failed workflow but still queries a completed one', async () => {
  await withDriver('queries-not-completed-cleanly', async driver => {
    const { taskQueue: failedQueue } = await driver.startAndComplete('wf-failed', [command.failWorkflow('boom')]);
    const failed = await driver.rpc('queryWorkflow', {
      execution: { workflowId: 'wf-failed' },
      query: { queryType: 'state' },
      queryRejectCondition: QueryRejectCondition.QUERY_REJECT_CONDITION_NOT_COMPLETED_CLEANLY,
    });
    assert.equal(failed.queryRejected?.status, WorkflowExecutionStatus.WORKFLOW_EXECUTION_STATUS_FAILED);
    assert.equal(failed.queryResult, null);
    assert.equal(await driver.pollWorkflowTaskOrNone(failedQueue), undefined);

    const { taskQueue } = await driver.startAndComplete('wf-completed', [command.completeWorkflow('done')]);
    await withQueries(driver, taskQueue, async query => {
      const pending = query({
        execution: { workflowId: 'wf-completed' },
        query: { queryType: 'state' },
        queryRejectCondition: QueryRejectCondition.QUERY_REJECT_CONDITION_NOT_COMPLETED_CLEANLY,
      });
      const task = await driver.pollWorkflowTask(taskQueue);
      assert.equal(eventNames(task.history.events).at(-1), 'WORKFLOW_EXECUTION_COMPLETED');
      await driver.rpc('respondQueryTaskCompleted', {
        taskToken: task.taskToken, completedType: ANSWERED, queryResult: jsonPayloads('final-state'),
      });
      const response = await pending;
      assert.equal(response.queryRejected, null);
      assert.deepEqual(decodePayloads(response.queryResult), ['final-state']);
    });
  });
});

test('a closed workflow is still queried through a worker when the reject condition is NONE', async () => {
  await withDriver('queries-closed-none', async driver => {
    const { taskQueue } = await driver.startAndComplete('wf-closed', [command.failWorkflow('boom')]);
    const closedHistory = await driver.historyNames('wf-closed');
    await withQueries(driver, taskQueue, async query => {
      const pending = query({
        execution: { workflowId: 'wf-closed' },
        query: { queryType: 'lastError' },
        queryRejectCondition: QueryRejectCondition.QUERY_REJECT_CONDITION_NONE,
      });
      const task = await driver.pollWorkflowTask(taskQueue);
      assert.equal(carriedQuery(task).queryType, 'lastError');
      assert.deepEqual(eventNames(task.history.events), closedHistory, 'the worker replays the closed history');
      await driver.rpc('respondQueryTaskCompleted', {
        taskToken: task.taskToken, completedType: ANSWERED, queryResult: jsonPayloads('boom'),
      });
      assert.deepEqual(decodePayloads((await pending).queryResult), ['boom']);
    });
    assert.deepEqual(await driver.historyNames('wf-closed'), closedHistory);
  });
});

test('a terminated workflow can be queried after a completed workflow task', async () => {
  await withDriver('queries-terminated', async driver => {
    const { runId, taskQueue } = await driver.startAndComplete('wf-terminated', []);
    await driver.rpc('terminateWorkflowExecution', {
      workflowExecution: { workflowId: 'wf-terminated' }, reason: 'test', identity: 'client',
    });
    await withQueries(driver, taskQueue, async query => {
      const pending = query({
        execution: { workflowId: 'wf-terminated' },
        query: { queryType: 'state' },
        queryRejectCondition: QueryRejectCondition.QUERY_REJECT_CONDITION_NONE,
      });
      const task = await driver.pollWorkflowTask(taskQueue);
      assert.equal(carriedQuery(task).queryType, 'state');
      await driver.rpc('respondQueryTaskCompleted', {
        taskToken: task.taskToken, completedType: ANSWERED, queryResult: jsonPayloads('last state'),
      });
      const response = await pending;
      assert.deepEqual(decodePayloads(response.queryResult), ['last state']);
      assert.equal(response.link?.workflow?.runId, runId);
    });
  });
});

test('a workflow closed before its first completed task cannot be queried', async () => {
  await withDriver('queries-before-first-task', async driver => {
    await driver.start('wf-early');
    await driver.rpc('terminateWorkflowExecution', {
      workflowExecution: { workflowId: 'wf-early' }, reason: 'test', identity: 'client',
    });
    const request = { execution: { workflowId: 'wf-early' }, query: { queryType: 'state' } };
    await expectRpcError(driver.rpc('queryWorkflow', {
      ...request, queryRejectCondition: QueryRejectCondition.QUERY_REJECT_CONDITION_NONE,
    }), status.FAILED_PRECONDITION);
    const rejected = await driver.rpc('queryWorkflow', {
      ...request, queryRejectCondition: QueryRejectCondition.QUERY_REJECT_CONDITION_NOT_OPEN,
    });
    assert.equal(rejected.queryRejected?.status, WorkflowExecutionStatus.WORKFLOW_EXECUTION_STATUS_TERMINATED);
  });
});

test('termination racing query enqueue respects the reject condition and completed task history', async () => {
  for (const scenario of ['answered', 'early', 'rejected'] as const) {
    const namespace = `query-race-${scenario}`;
    const harness: InProcessService = await startInProcessService(interposeOnce(
      'enqueueWorkflowQuery', () => true, () => harness.rpc('terminateWorkflowExecution', {
        namespace, workflowExecution: { workflowId: 'wf-race' }, reason: 'test', identity: 'client',
      }),
    ));
    try {
      await registerNamespace(harness, namespace);
      const driver = new WorkflowDriver(harness, namespace);
      if (scenario === 'answered') await driver.startAndComplete('wf-race', []);
      else await driver.start('wf-race');
      const request = {
        execution: { workflowId: 'wf-race' }, query: { queryType: 'state' },
        queryRejectCondition: scenario === 'rejected'
          ? QueryRejectCondition.QUERY_REJECT_CONDITION_NOT_OPEN : QueryRejectCondition.QUERY_REJECT_CONDITION_NONE,
      };
      if (scenario === 'early') {
        await expectRpcError(driver.rpc('queryWorkflow', request), status.FAILED_PRECONDITION);
      } else if (scenario === 'rejected') {
        const response = await driver.rpc('queryWorkflow', request);
        assert.equal(response.queryRejected?.status, WorkflowExecutionStatus.WORKFLOW_EXECUTION_STATUS_TERMINATED);
      } else {
        await withQueries(driver, 'wf-race-queue', async query => {
          const pending = query(request);
          let task: RpcResponse | undefined;
          for (let attempt = 0; attempt < 10 && !task; attempt++) {
            task = await driver.pollWorkflowTaskOrNone('wf-race-queue');
          }
          assert.ok(task, 'the query is dispatched after termination');
          await driver.rpc('respondQueryTaskCompleted', {
            taskToken: task.taskToken, completedType: ANSWERED, queryResult: jsonPayloads('state'),
          });
          assert.deepEqual(decodePayloads((await pending).queryResult), ['state']);
        });
      }
    } finally {
      await harness.close();
    }
  }
});

test('a query buffered on a workflow task is dispatched when the workflow is terminated', async () => {
  await withDriver('queries-terminate-buffered', async driver => {
    const { runId, taskQueue } = await driver.startAndComplete('wf-buffered', []);
    await driver.rpc('signalWorkflowExecution', {
      workflowExecution: { workflowId: 'wf-buffered' }, signalName: 'change', requestId: 'signal-change',
    });
    const namespaceId = driver.harness.store.getNamespaceByName(driver.namespace)!.id;
    await withQueries(driver, taskQueue, async query => {
      const pending = query({
        execution: { workflowId: 'wf-buffered' }, query: { queryType: 'state' },
        queryRejectCondition: QueryRejectCondition.QUERY_REJECT_CONDITION_NONE,
      });
      const deadline = Date.now() + 2_000;
      while (!driver.harness.store.listPendingWorkflowQueries({ namespaceId, workflowId: 'wf-buffered', runId }).length) {
        assert.ok(Date.now() < deadline, 'the query was buffered');
        await new Promise(resolve => setImmediate(resolve));
      }
      await driver.rpc('terminateWorkflowExecution', {
        workflowExecution: { workflowId: 'wf-buffered' }, reason: 'test', identity: 'client',
      });
      let task: RpcResponse | undefined;
      for (let attempt = 0; attempt < 10 && !task; attempt++) task = await driver.pollWorkflowTaskOrNone(taskQueue);
      assert.ok(task, 'the buffered query is released to a worker');
      await driver.rpc('respondQueryTaskCompleted', {
        taskToken: task.taskToken, completedType: ANSWERED, queryResult: jsonPayloads('terminated state'),
      });
      assert.deepEqual(decodePayloads((await pending).queryResult), ['terminated state']);
    });
  });
});

test('a query waiting on another host fails when the workflow closes before its first task', async () => {
  await withDriver('queries-early-peer', async driver => {
    const peer = await startPeerService(driver.harness.store);
    try {
      const runId = await driver.start('wf-early-peer');
      const namespaceId = driver.harness.store.getNamespaceByName(driver.namespace)!.id;
      const pending = driver.rpc('queryWorkflow', {
        execution: { workflowId: 'wf-early-peer' }, query: { queryType: 'state' },
      });
      const failed = expectRpcError(pending, status.FAILED_PRECONDITION);
      const deadline = Date.now() + 2_000;
      while (!driver.harness.store.listPendingWorkflowQueries({ namespaceId, workflowId: 'wf-early-peer', runId }).length) {
        assert.ok(Date.now() < deadline, 'the query was buffered');
        await new Promise(resolve => setImmediate(resolve));
      }
      await peer.rpc('terminateWorkflowExecution', {
        namespace: driver.namespace, workflowExecution: { workflowId: 'wf-early-peer' }, reason: 'test', identity: 'client',
      });
      await failed;
    } finally {
      await peer.close();
    }
  });
});

test('QueryWorkflow validation: unknown executions are NOT_FOUND and a missing query or queryType is INVALID_ARGUMENT', async () => {
  await withDriver('queries-validation', async driver => {
    const { taskQueue } = await driver.startAndComplete('wf-valid', []);
    await expectRpcError(driver.rpc('queryWorkflow', {
      execution: { workflowId: 'missing-workflow' }, query: { queryType: 'state' },
    }), status.NOT_FOUND);
    await expectRpcError(driver.rpc('queryWorkflow', {
      execution: { workflowId: 'wf-valid', runId: '6f1c1c1e-0000-4000-8000-000000000000' }, query: { queryType: 'state' },
    }), status.NOT_FOUND);
    await expectRpcError(driver.rpc('queryWorkflow', { execution: { workflowId: 'wf-valid' } }), status.INVALID_ARGUMENT);
    await expectRpcError(driver.rpc('queryWorkflow', {
      execution: { workflowId: 'wf-valid' }, query: { queryType: '' },
    }), status.INVALID_ARGUMENT);
    assert.equal(await driver.pollWorkflowTaskOrNone(taskQueue), undefined, 'rejected queries dispatch no task');
  });
});
