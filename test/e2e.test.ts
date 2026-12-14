import assert from 'node:assert/strict';
import { after, before, describe, test } from 'node:test';
import { temporal } from '../src/temporal-proto.js';
import {
  availableBackends,
  eventually,
  launchServer,
  temporaryDataDirectory,
  workflowClient,
  type RpcResponse,
  type ServerProcess,
  type WorkflowClient,
} from './support/server-process.js';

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
