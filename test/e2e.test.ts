import assert from 'node:assert/strict';
import { after, before, describe, test } from 'node:test';
import { status } from '@grpc/grpc-js';
import { temporal } from '../src/temporal-proto.js';
import {
  adminClient,
  availableBackends,
  eventually,
  launchServer,
  operatorClient,
  temporaryDataDirectory,
  workflowClient,
  type RpcResponse,
  type ServerProcess,
  type WorkflowClient,
} from './support/server-process.js';
import { jsonPayload } from './support/workflow-driver.js';

const { CommandType, EventType, WorkflowExecutionStatus } = temporal.api.enums.v1;
const POLL_TIMEOUT_MS = 70_000;

function numeric(value: unknown): number {
  if (typeof value === 'number') return value;
  if (typeof value === 'string') return Number(value);
  if (value && typeof value === 'object' && 'toNumber' in value) return (value as { toNumber(): number }).toNumber();
  return Number.NaN;
}

function eventsOfType(events: RpcResponse[], type: number): RpcResponse[] {
  return events.filter(event => event.eventType === type);
}

class Harness {
  constructor(readonly client: WorkflowClient, readonly namespace: string) {}

  async startWorkflow(workflowId: string, taskQueue: string, extra: Record<string, unknown> = {}): Promise<string> {
    const started = await this.client.call('startWorkflowExecution', {
      namespace: this.namespace,
      workflowId,
      workflowType: { name: 'e2e-workflow' },
      taskQueue: { name: taskQueue },
      requestId: `${workflowId}-start`,
      identity: 'e2e',
      workflowTaskTimeout: { seconds: 10 },
      ...extra,
    });
    assert.equal(typeof started.runId, 'string');
    return started.runId as string;
  }

  async pollWorkflowTask(taskQueue: string): Promise<RpcResponse> {
    const task = await this.client.call('pollWorkflowTaskQueue', {
      namespace: this.namespace,
      taskQueue: { name: taskQueue },
      identity: 'e2e-workflow-worker',
    }, POLL_TIMEOUT_MS);
    assert.ok(task.taskToken instanceof Uint8Array && task.taskToken.length > 0, `workflow task on ${taskQueue}`);
    return task;
  }

  async completeWorkflowTask(task: RpcResponse, commands: Record<string, unknown>[]): Promise<void> {
    await this.client.call('respondWorkflowTaskCompleted', {
      namespace: this.namespace,
      taskToken: task.taskToken,
      identity: 'e2e-workflow-worker',
      commands,
    });
  }

  async history(workflowId: string, runId?: string): Promise<RpcResponse[]> {
    const events: RpcResponse[] = [];
    let nextPageToken: Uint8Array | undefined;
    do {
      const page = await this.client.call('getWorkflowExecutionHistory', {
        namespace: this.namespace,
        execution: { workflowId, ...(runId ? { runId } : {}) },
        ...(nextPageToken?.length ? { nextPageToken } : {}),
      });
      events.push(...(page.history?.events ?? []));
      nextPageToken = page.nextPageToken;
    } while (nextPageToken?.length);
    return events;
  }

  async describe(workflowId: string, runId?: string): Promise<RpcResponse> {
    return this.client.call('describeWorkflowExecution', {
      namespace: this.namespace,
      execution: { workflowId, ...(runId ? { runId } : {}) },
    });
  }
}

const completeWorkflow = {
  commandType: CommandType.COMMAND_TYPE_COMPLETE_WORKFLOW_EXECUTION,
  completeWorkflowExecutionCommandAttributes: { result: { payloads: [] } },
};

/** Every event reference in a history must point at an earlier event of the expected type. */
function assertEventReferences(events: RpcResponse[]): void {
  const byId = new Map(events.map(event => [numeric(event.eventId), event]));
  events.forEach((event, index) => assert.equal(numeric(event.eventId), index + 1, 'event IDs are contiguous'));
  const expectType = (id: unknown, type: number, context: string) => {
    const referenced = byId.get(numeric(id));
    assert.ok(referenced, `${context} references missing event ${numeric(id)}`);
    assert.equal(referenced.eventType, type,
      `${context} references event ${numeric(id)} of type ${referenced.eventType}, expected ${type}`);
  };
  for (const event of events) {
    const id = numeric(event.eventId);
    if (event.eventType === EventType.EVENT_TYPE_WORKFLOW_TASK_STARTED) {
      expectType(event.workflowTaskStartedEventAttributes?.scheduledEventId,
        EventType.EVENT_TYPE_WORKFLOW_TASK_SCHEDULED, `WorkflowTaskStarted ${id}`);
    }
    if (event.eventType === EventType.EVENT_TYPE_WORKFLOW_TASK_COMPLETED) {
      expectType(event.workflowTaskCompletedEventAttributes?.scheduledEventId,
        EventType.EVENT_TYPE_WORKFLOW_TASK_SCHEDULED, `WorkflowTaskCompleted ${id}`);
      expectType(event.workflowTaskCompletedEventAttributes?.startedEventId,
        EventType.EVENT_TYPE_WORKFLOW_TASK_STARTED, `WorkflowTaskCompleted ${id}`);
    }
    if (event.eventType === EventType.EVENT_TYPE_ACTIVITY_TASK_STARTED) {
      expectType(event.activityTaskStartedEventAttributes?.scheduledEventId,
        EventType.EVENT_TYPE_ACTIVITY_TASK_SCHEDULED, `ActivityTaskStarted ${id}`);
    }
    if (event.eventType === EventType.EVENT_TYPE_ACTIVITY_TASK_COMPLETED) {
      expectType(event.activityTaskCompletedEventAttributes?.scheduledEventId,
        EventType.EVENT_TYPE_ACTIVITY_TASK_SCHEDULED, `ActivityTaskCompleted ${id}`);
      expectType(event.activityTaskCompletedEventAttributes?.startedEventId,
        EventType.EVENT_TYPE_ACTIVITY_TASK_STARTED, `ActivityTaskCompleted ${id}`);
    }
    if (event.eventType === EventType.EVENT_TYPE_TIMER_FIRED) {
      expectType(event.timerFiredEventAttributes?.startedEventId,
        EventType.EVENT_TYPE_TIMER_STARTED, `TimerFired ${id}`);
    }
  }
}

for (const backend of availableBackends()) {
  describe(`end-to-end on ${backend.name}`, { timeout: 900_000 }, () => {
    const data = temporaryDataDirectory();
    let environment: Record<string, string> | undefined;
    let server: ServerProcess | undefined;
    let harness: Harness;

    before(async () => {
      environment = await backend.environment(data.path);
      server = await launchServer({
        environment, dataDirectory: data.path, ...(backend.startupTimeoutMs ? { startupTimeoutMs: backend.startupTimeoutMs } : {}),
      });
      const client = workflowClient(server.frontendAddress);
      harness = new Harness(client, 'e2e');
      await client.call('registerNamespace', {
        namespace: 'e2e',
        workflowExecutionRetentionPeriod: { seconds: 86_400 },
      });
    });

    after(async () => {
      harness?.client.close();
      await server?.stop();
      if (environment) await backend.release?.(environment);
      data.remove();
    });

    test('exposes transient workflow task retries and completes them with contiguous history', async () => {
      const runId = await harness.startWorkflow('task-retry', 'task-retry-queue');
      const first = await harness.pollWorkflowTask('task-retry-queue');
      await harness.client.call('respondWorkflowTaskFailed', {
        namespace: harness.namespace, taskToken: first.taskToken, cause: 1, identity: 'e2e-worker',
      });
      const queued = await harness.history('task-retry', runId);
      assert.equal(queued.at(-1)?.eventType, EventType.EVENT_TYPE_WORKFLOW_TASK_SCHEDULED);
      assert.equal(queued.at(-1)?.workflowTaskScheduledEventAttributes?.attempt, 2);
      const retry = await harness.pollWorkflowTask('task-retry-queue');
      assert.equal(retry.attempt, 2);
      const started = await harness.history('task-retry', runId);
      assert.equal(started.at(-1)?.eventType, EventType.EVENT_TYPE_WORKFLOW_TASK_STARTED);
      await harness.completeWorkflowTask(retry, [completeWorkflow]);
      const closed = await harness.history('task-retry', runId);
      assert.equal(closed.at(-1)?.eventType, EventType.EVENT_TYPE_WORKFLOW_EXECUTION_COMPLETED);
      assertEventReferences(closed);
    });

    test('persists delayed Cron Workflow runs and their successors', async () => {
      const workflowId = 'cron-workflow';
      const queue = 'cron-workflow-tq';
      const runId = await harness.startWorkflow(workflowId, queue, { cronSchedule: '@every 1s' });
      const initial = await harness.history(workflowId, runId);
      assert.equal(initial[0]!.eventType, EventType.EVENT_TYPE_WORKFLOW_EXECUTION_STARTED);
      assert.equal(numeric(initial[0]!.workflowExecutionStartedEventAttributes.firstWorkflowTaskBackoff.seconds), 1);
      const task = await harness.pollWorkflowTask(queue);
      await harness.completeWorkflowTask(task, [completeWorkflow]);
      const completed = eventsOfType(await harness.history(workflowId, runId),
        EventType.EVENT_TYPE_WORKFLOW_EXECUTION_COMPLETED)[0]!;
      const nextRunId = String(completed.workflowExecutionCompletedEventAttributes.newExecutionRunId);
      assert.ok(nextRunId);
      try {
        const next = (await harness.history(workflowId, nextRunId))[0]!.workflowExecutionStartedEventAttributes;
        assert.equal(next.continuedExecutionRunId, runId);
        assert.equal(next.cronSchedule, '@every 1s');
        const info = (await harness.describe(workflowId, nextRunId)).workflowExecutionInfo;
        assert.ok(info.executionTime);
      } finally {
        await harness.client.call('terminateWorkflowExecution', {
          namespace: harness.namespace, workflowExecution: { workflowId, runId: nextRunId },
        });
      }
    });

    test('refreshes a workflow task with a fractional timeout', async () => {
      const workflowId = 'fractional-task-timeout';
      const runId = await harness.startWorkflow(workflowId, 'fractional-task-queue', {
        workflowTaskTimeout: { seconds: 10, nanos: 500_000 },
      });
      await harness.pollWorkflowTask('fractional-task-queue');
      const namespace = await harness.client.call('describeNamespace', { namespace: harness.namespace });
      const admin = adminClient(server!.adminAddress);
      try {
        await admin.call('refreshWorkflowTasks', {
          namespaceId: namespace.namespaceInfo.id, execution: { workflowId, runId },
        });
        await harness.client.call('terminateWorkflowExecution', {
          namespace: harness.namespace, workflowExecution: { workflowId, runId },
        });
      } finally {
        admin.close();
      }
    });

    test('preserves a signal received while a transient workflow task is running', async () => {
      const runId = await harness.startWorkflow('retry-signal', 'retry-signal-queue');
      const first = await harness.pollWorkflowTask('retry-signal-queue');
      await harness.client.call('respondWorkflowTaskFailed', {
        namespace: harness.namespace, taskToken: first.taskToken, cause: 1,
      });
      const retry = await harness.pollWorkflowTask('retry-signal-queue');
      await harness.client.call('signalWorkflowExecution', {
        namespace: harness.namespace, workflowExecution: { workflowId: 'retry-signal', runId }, signalName: 'wake',
      });
      await harness.completeWorkflowTask(retry, []);
      const followUp = await harness.pollWorkflowTask('retry-signal-queue');
      await harness.completeWorkflowTask(followUp, [completeWorkflow]);
      const closed = await harness.history('retry-signal', runId);
      assert.equal(closed.filter(event => event.eventType === EventType.EVENT_TYPE_WORKFLOW_EXECUTION_SIGNALED).length, 1);
      assert.equal(closed.at(-1)?.eventType, EventType.EVENT_TYPE_WORKFLOW_EXECUTION_COMPLETED);
      assertEventReferences(closed);
    });

    test('runs an activity and records consistent event references', async () => {
      const runId = await harness.startWorkflow('activity-workflow', 'activity-wf');
      const first = await harness.pollWorkflowTask('activity-wf');
      await harness.completeWorkflowTask(first, [{
        commandType: CommandType.COMMAND_TYPE_SCHEDULE_ACTIVITY_TASK,
        scheduleActivityTaskCommandAttributes: {
          activityId: 'activity-1',
          activityType: { name: 'e2e-activity' },
          taskQueue: { name: 'activity-tq' },
          scheduleToCloseTimeout: { seconds: 60 },
          startToCloseTimeout: { seconds: 30 },
        },
      }]);
      const activity = await harness.client.call('pollActivityTaskQueue', {
        namespace: 'e2e',
        taskQueue: { name: 'activity-tq' },
        identity: 'e2e-activity-worker',
      }, POLL_TIMEOUT_MS);
      assert.ok(activity.taskToken instanceof Uint8Array && activity.taskToken.length > 0);
      await harness.client.call('respondActivityTaskCompleted', {
        namespace: 'e2e',
        taskToken: activity.taskToken,
        identity: 'e2e-activity-worker',
        result: { payloads: [] },
      });
      const second = await harness.pollWorkflowTask('activity-wf');
      await harness.completeWorkflowTask(second, [completeWorkflow]);

      const events = await harness.history('activity-workflow', runId);
      assertEventReferences(events);
      assert.equal(eventsOfType(events, EventType.EVENT_TYPE_WORKFLOW_EXECUTION_COMPLETED).length, 1);
      assert.equal(eventsOfType(events, EventType.EVENT_TYPE_ACTIVITY_TASK_COMPLETED).length, 1);
    });

    test('exposes History store latency per operation on the metrics endpoint', async () => {
      await harness.startWorkflow('metrics-workflow', 'metrics-tq');
      const response = await fetch(server!.metricsUrl);
      assert.equal(response.status, 200);
      const text = await response.text();
      const counts = [...text.matchAll(/^temporal_persistence_latency_seconds_count\{operation="([^"]+)"\} (\d+)$/gm)];
      assert.ok(counts.length > 0, 'store operations are timed');
      assert.ok(counts.every(([, , count]) => Number(count) > 0));
      assert.match(text, /^temporal_persistence_errors_total\{operation="[^"]+"\} \d+$/m);
    });

    test('lists every execution across pages', async () => {
      const ids = ['list-a', 'list-b', 'list-c'];
      for (const id of ids) await harness.startWorkflow(id, 'list-tq');
      const query = `WorkflowType = 'e2e-workflow' AND TaskQueue = 'list-tq'`;
      const count = await eventually(
        () => harness.client.call('countWorkflowExecutions', { namespace: 'e2e', query }),
        response => numeric(response.count) === ids.length,
      );
      assert.equal(numeric(count.count), ids.length, 'count includes each started execution before pagination');
      const seen: string[] = [];
      let nextPageToken: Uint8Array | undefined;
      let pages = 0;
      do {
        const page = await harness.client.call('listWorkflowExecutions', {
          namespace: 'e2e',
          pageSize: 1,
          query,
          ...(nextPageToken?.length ? { nextPageToken } : {}),
        });
        pages += 1;
        seen.push(...(page.executions ?? []).map((execution: RpcResponse) => execution.execution.workflowId as string));
        nextPageToken = page.nextPageToken;
      } while (nextPageToken?.length && pages < 10);
      assert.deepEqual([...seen].sort(), ids);
      assert.ok(pages >= ids.length, 'page size 1 needs one page per execution');
    });

    test('queries and orders custom search attributes', async () => {
      const operator = operatorClient(server!.frontendAddress);
      const types = temporal.api.enums.v1.IndexedValueType;
      try {
        await operator.call('addSearchAttributes', {
          namespace: 'e2e',
          searchAttributes: {
            CustomerId: types.INDEXED_VALUE_TYPE_KEYWORD,
            Priority: types.INDEXED_VALUE_TYPE_INT,
            Vip: types.INDEXED_VALUE_TYPE_BOOL,
            Tags: types.INDEXED_VALUE_TYPE_KEYWORD_LIST,
          },
        });
      } finally {
        operator.close();
      }
      const attributes = (fields: Record<string, unknown>) => ({
        indexedFields: Object.fromEntries(Object.entries(fields).map(([key, value]) => [key, jsonPayload(value)])),
      });
      await harness.startWorkflow('search-a', 'search-tq', {
        searchAttributes: attributes({ CustomerId: 'c1', Priority: 1, Vip: true, Tags: ['x', 'y'] }),
      });
      await harness.startWorkflow('search-b', 'search-tq', {
        searchAttributes: attributes({ CustomerId: 'c2', Priority: 5, Vip: false, Tags: ['y'] }),
      });
      await harness.startWorkflow('search-none', 'search-tq');
      const count = await eventually(
        () => harness.client.call('countWorkflowExecutions', { namespace: 'e2e', query: "TaskQueue = 'search-tq'" }),
        response => numeric(response.count) === 3,
        backend.name === 'cassandra' ? 60_000 : 20_000,
      );
      assert.equal(numeric(count.count), 3);
      const matching = async (expression: string): Promise<string[]> => {
        // Visibility requests share a per-namespace rate limit.
        await new Promise(resolve => setTimeout(resolve, 120));
        const page = await harness.client.call('listWorkflowExecutions', {
          namespace: 'e2e', query: `TaskQueue = 'search-tq' AND ${expression}`,
        });
        return (page.executions ?? []).map((entry: RpcResponse) => entry.execution.workflowId as string).sort();
      };
      const cases: Array<[string, string[]]> = [
        ["CustomerId = 'c1'", ['search-a']],
        ["CustomerId != 'c1'", ['search-b']],
        ["CustomerId NOT IN ('c1')", ['search-b']],
        ["CustomerId NOT STARTS_WITH 'c1'", ['search-b']],
        ['Priority BETWEEN 0 AND 4', ['search-a']],
        ['Vip = true', ['search-a']],
        ["Tags != 'y'", ['search-none']],
        ["CustomerId != 'c1' AND Priority != 1", ['search-b']],
        ['NOT (Priority > 3)', ['search-a']],
        ["NOT (Priority > 3 AND CustomerId = 'c1')", ['search-a', 'search-b']],
      ];
      for (const [expression, expected] of cases) assert.deepEqual(await matching(expression), expected, expression);
      await new Promise(resolve => setTimeout(resolve, 120));
      const ordered = await harness.client.call('listWorkflowExecutions', {
        namespace: 'e2e', query: "TaskQueue = 'search-tq' AND Priority IS NOT NULL ORDER BY Priority DESC",
      });
      assert.deepEqual((ordered.executions ?? []).map((entry: RpcResponse) => entry.execution.workflowId),
        ['search-b', 'search-a']);
    });

    test('queries a terminated execution after its first completed task', async () => {
      const runId = await harness.startWorkflow('query-terminated', 'query-terminated-tq');
      const first = await harness.pollWorkflowTask('query-terminated-tq');
      await harness.completeWorkflowTask(first, []);
      const terminate = async (workflowId: string) => harness.client.call('terminateWorkflowExecution', {
        namespace: 'e2e', workflowExecution: { workflowId }, reason: 'test', identity: 'e2e',
      });
      await terminate('query-terminated');
      const pending = harness.client.call('queryWorkflow', {
        namespace: 'e2e', execution: { workflowId: 'query-terminated' }, query: { queryType: 'state' },
        queryRejectCondition: temporal.api.enums.v1.QueryRejectCondition.QUERY_REJECT_CONDITION_NONE,
      }, POLL_TIMEOUT_MS);
      void pending.catch(() => undefined);
      const task = await harness.client.call('pollWorkflowTaskQueue', {
        namespace: 'e2e', taskQueue: { name: 'query-terminated-tq' }, identity: 'e2e-workflow-worker',
      }, POLL_TIMEOUT_MS);
      assert.equal(task.query?.queryType, 'state');
      await harness.client.call('respondQueryTaskCompleted', {
        namespace: 'e2e', taskToken: task.taskToken,
        completedType: temporal.api.enums.v1.QueryResultType.QUERY_RESULT_TYPE_ANSWERED,
        queryResult: { payloads: [jsonPayload('last state')] },
      });
      const response = await pending;
      assert.equal(response.link?.workflow?.runId, runId);
      assert.equal(response.link?.workflow?.reason, 'Query processed');

      await harness.startWorkflow('query-early', 'query-early-tq');
      await terminate('query-early');
      await assert.rejects(harness.client.call('queryWorkflow', {
        namespace: 'e2e', execution: { workflowId: 'query-early' }, query: { queryType: 'state' },
      }), { code: status.FAILED_PRECONDITION });
    });

    test('queries report a delayed or repeatedly failing workflow task', async () => {
      await harness.startWorkflow('query-delayed', 'query-delayed-tq', { workflowStartDelay: { seconds: 30 } });
      const query = (workflowId: string) => harness.client.call('queryWorkflow', {
        namespace: 'e2e', execution: { workflowId }, query: { queryType: 'state' },
      }, 5_000);
      await assert.rejects(query('query-delayed'), {
        code: status.FAILED_PRECONDITION, details: 'Workflow task is not scheduled yet.',
      });

      await harness.startWorkflow('query-failing', 'query-failing-tq');
      for (let attempt = 1; attempt <= 2; attempt++) {
        const task = await harness.pollWorkflowTask('query-failing-tq');
        assert.equal(task.attempt, attempt);
        await harness.client.call('respondWorkflowTaskFailed', {
          namespace: 'e2e', taskToken: task.taskToken, identity: 'e2e-workflow-worker', cause: 1,
        });
      }
      await assert.rejects(query('query-failing'), {
        code: status.FAILED_PRECONDITION, details: 'Unable to query workflow due to Workflow Task in failed state.',
      });
      await harness.completeWorkflowTask(await harness.pollWorkflowTask('query-failing-tq'), []);
    });

    test('fires a durable timer', async () => {
      const runId = await harness.startWorkflow('timer-workflow', 'timer-tq');
      const first = await harness.pollWorkflowTask('timer-tq');
      await harness.completeWorkflowTask(first, [{
        commandType: CommandType.COMMAND_TYPE_START_TIMER,
        startTimerCommandAttributes: { timerId: 'timer-1', startToFireTimeout: { seconds: 1 } },
      }]);
      const second = await harness.pollWorkflowTask('timer-tq');
      const fired = (second.history?.events ?? []).filter((event: RpcResponse) =>
        event.eventType === EventType.EVENT_TYPE_TIMER_FIRED);
      assert.equal(fired.length, 1, 'the next workflow task carries the TimerFired event');
      await harness.completeWorkflowTask(second, [completeWorkflow]);
      assertEventReferences(await harness.history('timer-workflow', runId));
    });

    test('delivers a signal to the next workflow task', async () => {
      const runId = await harness.startWorkflow('signal-workflow', 'signal-tq');
      const first = await harness.pollWorkflowTask('signal-tq');
      await harness.completeWorkflowTask(first, []);
      await harness.client.call('signalWorkflowExecution', {
        namespace: 'e2e',
        workflowExecution: { workflowId: 'signal-workflow', runId },
        signalName: 'go',
        identity: 'e2e',
        requestId: 'signal-1',
      });
      const second = await harness.pollWorkflowTask('signal-tq');
      const signals = (second.history?.events ?? []).filter((event: RpcResponse) =>
        event.eventType === EventType.EVENT_TYPE_WORKFLOW_EXECUTION_SIGNALED);
      assert.equal(signals.length, 1);
      await harness.completeWorkflowTask(second, [completeWorkflow]);
      assertEventReferences(await harness.history('signal-workflow', runId));
    });

    test('terminates a running child when the parent closes', async () => {
      const parentRunId = await harness.startWorkflow('parent-workflow', 'parent-tq');
      const first = await harness.pollWorkflowTask('parent-tq');
      await harness.completeWorkflowTask(first, [{
        commandType: CommandType.COMMAND_TYPE_START_CHILD_WORKFLOW_EXECUTION,
        startChildWorkflowExecutionCommandAttributes: {
          namespace: 'e2e',
          workflowId: 'child-workflow',
          workflowType: { name: 'e2e-child' },
          taskQueue: { name: 'child-tq' },
          workflowTaskTimeout: { seconds: 10 },
        },
      }]);
      const second = await harness.pollWorkflowTask('parent-tq');
      const childStarted = (second.history?.events ?? []).some((event: RpcResponse) =>
        event.eventType === EventType.EVENT_TYPE_CHILD_WORKFLOW_EXECUTION_STARTED);
      assert.ok(childStarted, 'the parent observes the child start');
      await harness.completeWorkflowTask(second, [completeWorkflow]);

      const parent = await harness.describe('parent-workflow', parentRunId);
      assert.equal(parent.workflowExecutionInfo?.status, WorkflowExecutionStatus.WORKFLOW_EXECUTION_STATUS_COMPLETED);
      const child = await eventually(
        () => harness.describe('child-workflow'),
        response => response.workflowExecutionInfo?.status === WorkflowExecutionStatus.WORKFLOW_EXECUTION_STATUS_TERMINATED,
      );
      assert.equal(child.workflowExecutionInfo?.status, WorkflowExecutionStatus.WORKFLOW_EXECUTION_STATUS_TERMINATED,
        'the default TERMINATE parent close policy ends the child');
    });

    test('keeps workflow state across a server restart', async () => {
      const runId = await harness.startWorkflow('restart-workflow', 'restart-tq');
      harness.client.close();
      const exitCode = await server!.stop();
      assert.equal(exitCode, 0, `graceful shutdown exits cleanly:\n${server!.output().slice(-2_000)}`);
      assert.ok(environment, 'the suite set up its backend');
      server = await launchServer({
        environment, dataDirectory: data.path, ...(backend.startupTimeoutMs ? { startupTimeoutMs: backend.startupTimeoutMs } : {}),
      });
      harness = new Harness(workflowClient(server.frontendAddress), 'e2e');
      const described = await harness.describe('restart-workflow', runId);
      assert.equal(described.workflowExecutionInfo?.status, WorkflowExecutionStatus.WORKFLOW_EXECUTION_STATUS_RUNNING);
      const task = await harness.pollWorkflowTask('restart-tq');
      await harness.completeWorkflowTask(task, [completeWorkflow]);
    });
  });
}
