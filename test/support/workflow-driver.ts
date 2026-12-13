import assert from 'node:assert/strict';
import { status, type ServiceError } from '@grpc/grpc-js';
import { temporal } from '../../src/temporal-proto.js';
import { startInProcessService, type InProcessService, type RpcResponse } from './in-process-service.js';

export type { RpcResponse } from './in-process-service.js';
export { status };

export const { CommandType, EventType } = temporal.api.enums.v1;
export const enums = temporal.api.enums.v1;

const eventTypeNames = EventType as unknown as Record<number, string>;

/** `EVENT_TYPE_WORKFLOW_TASK_SCHEDULED` -> `WORKFLOW_TASK_SCHEDULED`, for readable sequence assertions. */
export function eventTypeName(type: number): string {
  return String(eventTypeNames[type] ?? `UNKNOWN_${type}`).replace(/^EVENT_TYPE_/, '');
}

export function eventNames(events: readonly RpcResponse[]): string[] {
  return events.map(event => eventTypeName(Number(event.eventType)));
}

/** A `Payloads` message holding each value as a `json/plain` payload. */
export function jsonPayloads(...values: unknown[]): { payloads: Array<Record<string, unknown>> } {
  return { payloads: values.map(jsonPayload) };
}

export function jsonPayload(value: unknown): Record<string, unknown> {
  return {
    metadata: { encoding: Buffer.from('json/plain') },
    data: Buffer.from(JSON.stringify(value)),
  };
}

/** Decodes the `json/plain` payloads of a `Payloads` message (or a single payload). */
export function decodePayloads(payloads: RpcResponse | null | undefined): unknown[] {
  const list = (payloads?.payloads ?? []) as RpcResponse[];
  return list.map(decodePayload);
}

export function decodePayload(payload: RpcResponse | null | undefined): unknown {
  if (!payload?.data || (payload.data as Uint8Array).byteLength === 0) return undefined;
  return JSON.parse(Buffer.from(payload.data as Uint8Array).toString('utf8'));
}

/** Asserts that `promise` rejects with the gRPC `code`, and optionally that the message matches. */
export async function expectRpcError(
  promise: Promise<unknown>,
  code: status,
  message?: RegExp,
): Promise<ServiceError> {
  let caught: unknown;
  try {
    await promise;
  } catch (error) {
    caught = error;
  }
  assert.ok(caught, `expected the call to fail with ${status[code]}`);
  const serviceError = caught as ServiceError;
  assert.equal(serviceError.code, code,
    `expected ${status[code]} but got ${status[serviceError.code] ?? serviceError.code}: ${serviceError.message}`);
  if (message) assert.match(serviceError.details ?? serviceError.message, message);
  return serviceError;
}

/** A gRPC Duration from seconds, possibly fractional. */
export function seconds(value: number): { seconds: number; nanos: number } {
  const whole = Math.floor(value);
  return { seconds: whole, nanos: Math.round((value - whole) * 1e9) };
}

export function durationMs(duration: RpcResponse | null | undefined): number {
  if (!duration) return 0;
  return Number(duration.seconds ?? 0) * 1000 + Number(duration.nanos ?? 0) / 1e6;
}

export function timestampMs(value: RpcResponse | null | undefined): number {
  if (!value) return 0;
  return Number(value.seconds ?? 0) * 1000 + Math.floor(Number(value.nanos ?? 0) / 1e6);
}

export interface StartOptions extends Record<string, unknown> {
  taskQueue?: string;
  workflowType?: string;
}

/**
 * Drives one namespace of an in-process WorkflowService through its public gRPC surface: the
 * helpers fill in `namespace`, identities, and the common start/poll/complete fields.
 */
export class WorkflowDriver {
  constructor(readonly harness: InProcessService, readonly namespace: string) {}

  rpc(method: string, request: Record<string, unknown> = {}): Promise<RpcResponse> {
    return this.harness.rpc(method, { namespace: this.namespace, ...request });
  }

  async start(workflowId: string, options: StartOptions = {}): Promise<string> {
    const response = await this.startRaw(workflowId, options);
    assert.ok(response.runId, 'start returned a run ID');
    return String(response.runId);
  }

  startRaw(workflowId: string, options: StartOptions = {}): Promise<RpcResponse> {
    const { taskQueue, workflowType, ...rest } = options;
    return this.rpc('startWorkflowExecution', {
      workflowId,
      workflowType: { name: workflowType ?? 'test-workflow' },
      taskQueue: { name: taskQueue ?? `${workflowId}-queue` },
      requestId: `start-${workflowId}-${Math.random().toString(36).slice(2)}`,
      identity: 'test-client',
      ...rest,
    });
  }

  /** Polls a workflow task and asserts that one was delivered. */
  async pollWorkflowTask(taskQueue: string, extra: Record<string, unknown> = {}): Promise<RpcResponse> {
    const task = await this.rpc('pollWorkflowTaskQueue', {
      taskQueue: { name: taskQueue }, identity: 'workflow-worker', ...extra,
    });
    assert.ok(task.taskToken instanceof Uint8Array && task.taskToken.byteLength > 0,
      `a workflow task is available on ${taskQueue}`);
    return task;
  }

  /** Polls once; resolves to undefined if the poll times out without a task. */
  async pollWorkflowTaskOrNone(taskQueue: string, extra: Record<string, unknown> = {}): Promise<RpcResponse | undefined> {
    const task = await this.rpc('pollWorkflowTaskQueue', {
      taskQueue: { name: taskQueue }, identity: 'workflow-worker', ...extra,
    });
    return task.taskToken instanceof Uint8Array && task.taskToken.byteLength > 0 ? task : undefined;
  }

  completeWorkflowTask(
    task: RpcResponse,
    commands: Array<Record<string, unknown>> = [],
    extra: Record<string, unknown> = {},
  ): Promise<RpcResponse> {
    return this.rpc('respondWorkflowTaskCompleted', {
      taskToken: task.taskToken, identity: 'workflow-worker', commands, ...extra,
    });
  }

  async pollActivityTask(taskQueue: string, extra: Record<string, unknown> = {}): Promise<RpcResponse> {
    const task = await this.rpc('pollActivityTaskQueue', {
      taskQueue: { name: taskQueue }, identity: 'activity-worker', ...extra,
    });
    assert.ok(task.taskToken instanceof Uint8Array && task.taskToken.byteLength > 0,
      `an activity task is available on ${taskQueue}`);
    return task;
  }

  async pollActivityTaskOrNone(taskQueue: string): Promise<RpcResponse | undefined> {
    const task = await this.rpc('pollActivityTaskQueue', {
      taskQueue: { name: taskQueue }, identity: 'activity-worker',
    });
    return task.taskToken instanceof Uint8Array && task.taskToken.byteLength > 0 ? task : undefined;
  }

  /** Every event of the run, following page tokens. */
  async history(workflowId: string, runId = ''): Promise<RpcResponse[]> {
    const events: RpcResponse[] = [];
    let nextPageToken: Uint8Array | undefined;
    do {
      const page = await this.rpc('getWorkflowExecutionHistory', {
        execution: { workflowId, runId }, ...(nextPageToken ? { nextPageToken } : {}),
      });
      events.push(...(page.history?.events ?? []) as RpcResponse[]);
      nextPageToken = page.nextPageToken instanceof Uint8Array && page.nextPageToken.byteLength > 0
        ? page.nextPageToken : undefined;
    } while (nextPageToken);
    return events;
  }

  async historyNames(workflowId: string, runId = ''): Promise<string[]> {
    return eventNames(await this.history(workflowId, runId));
  }

  describe(workflowId: string, runId = ''): Promise<RpcResponse> {
    return this.rpc('describeWorkflowExecution', { execution: { workflowId, runId } });
  }

  /** Starts a workflow, takes its first workflow task, and completes it with `commands`. */
  async startAndComplete(
    workflowId: string,
    commands: Array<Record<string, unknown>>,
    options: StartOptions = {},
  ): Promise<{ runId: string; taskQueue: string }> {
    const taskQueue = options.taskQueue ?? `${workflowId}-queue`;
    const runId = await this.start(workflowId, { ...options, taskQueue });
    const task = await this.pollWorkflowTask(taskQueue);
    await this.completeWorkflowTask(task, commands);
    return { runId, taskQueue };
  }
}

export async function registerNamespace(
  harness: InProcessService,
  namespace: string,
  extra: Record<string, unknown> = {},
): Promise<void> {
  await harness.rpc('registerNamespace', {
    namespace, workflowExecutionRetentionPeriod: { seconds: 86_400 }, ...extra,
  });
}

/** Runs `body` against a fresh in-process service with `namespace` registered, then closes it. */
export async function withDriver(
  namespace: string,
  body: (driver: WorkflowDriver) => Promise<void>,
): Promise<void> {
  const harness = await startInProcessService();
  try {
    await registerNamespace(harness, namespace);
    await body(new WorkflowDriver(harness, namespace));
  } finally {
    await harness.close();
  }
}

/** Command builders for RespondWorkflowTaskCompleted. */
export const command = {
  completeWorkflow(...result: unknown[]): Record<string, unknown> {
    return {
      commandType: CommandType.COMMAND_TYPE_COMPLETE_WORKFLOW_EXECUTION,
      completeWorkflowExecutionCommandAttributes: { result: jsonPayloads(...result) },
    };
  },
  failWorkflow(message: string, extra: Record<string, unknown> = {}): Record<string, unknown> {
    return {
      commandType: CommandType.COMMAND_TYPE_FAIL_WORKFLOW_EXECUTION,
      failWorkflowExecutionCommandAttributes: {
        failure: { message, applicationFailureInfo: { type: 'TestFailure' }, ...extra },
      },
    };
  },
  cancelWorkflow(): Record<string, unknown> {
    return {
      commandType: CommandType.COMMAND_TYPE_CANCEL_WORKFLOW_EXECUTION,
      cancelWorkflowExecutionCommandAttributes: {},
    };
  },
  startTimer(timerId: string, timeoutSeconds: number): Record<string, unknown> {
    return {
      commandType: CommandType.COMMAND_TYPE_START_TIMER,
      startTimerCommandAttributes: { timerId, startToFireTimeout: seconds(timeoutSeconds) },
    };
  },
  cancelTimer(timerId: string): Record<string, unknown> {
    return {
      commandType: CommandType.COMMAND_TYPE_CANCEL_TIMER,
      cancelTimerCommandAttributes: { timerId },
    };
  },
  scheduleActivity(activityId: string, attributes: Record<string, unknown> = {}): Record<string, unknown> {
    return {
      commandType: CommandType.COMMAND_TYPE_SCHEDULE_ACTIVITY_TASK,
      scheduleActivityTaskCommandAttributes: {
        activityId,
        activityType: { name: 'test-activity' },
        taskQueue: { name: 'activity-queue' },
        scheduleToCloseTimeout: { seconds: 60 },
        startToCloseTimeout: { seconds: 30 },
        ...attributes,
      },
    };
  },
  requestCancelActivity(scheduledEventId: number): Record<string, unknown> {
    return {
      commandType: CommandType.COMMAND_TYPE_REQUEST_CANCEL_ACTIVITY_TASK,
      requestCancelActivityTaskCommandAttributes: { scheduledEventId },
    };
  },
  startChild(workflowId: string, attributes: Record<string, unknown> = {}): Record<string, unknown> {
    return {
      commandType: CommandType.COMMAND_TYPE_START_CHILD_WORKFLOW_EXECUTION,
      startChildWorkflowExecutionCommandAttributes: {
        workflowId,
        workflowType: { name: 'child-workflow' },
        taskQueue: { name: `${workflowId}-queue` },
        ...attributes,
      },
    };
  },
  continueAsNew(attributes: Record<string, unknown> = {}): Record<string, unknown> {
    return {
      commandType: CommandType.COMMAND_TYPE_CONTINUE_AS_NEW_WORKFLOW_EXECUTION,
      continueAsNewWorkflowExecutionCommandAttributes: {
        workflowType: { name: 'test-workflow' },
        ...attributes,
      },
    };
  },
  signalExternal(workflowId: string, signalName: string, attributes: Record<string, unknown> = {}): Record<string, unknown> {
    return {
      commandType: CommandType.COMMAND_TYPE_SIGNAL_EXTERNAL_WORKFLOW_EXECUTION,
      signalExternalWorkflowExecutionCommandAttributes: {
        execution: { workflowId },
        signalName,
        ...attributes,
      },
    };
  },
  cancelExternal(workflowId: string, attributes: Record<string, unknown> = {}): Record<string, unknown> {
    return {
      commandType: CommandType.COMMAND_TYPE_REQUEST_CANCEL_EXTERNAL_WORKFLOW_EXECUTION,
      requestCancelExternalWorkflowExecutionCommandAttributes: {
        workflowId,
        ...attributes,
      },
    };
  },
  recordMarker(markerName: string, details: Record<string, unknown> = {}): Record<string, unknown> {
    return {
      commandType: CommandType.COMMAND_TYPE_RECORD_MARKER,
      recordMarkerCommandAttributes: { markerName, details },
    };
  },
  upsertSearchAttributes(indexedFields: Record<string, unknown>): Record<string, unknown> {
    return {
      commandType: CommandType.COMMAND_TYPE_UPSERT_WORKFLOW_SEARCH_ATTRIBUTES,
      upsertWorkflowSearchAttributesCommandAttributes: { searchAttributes: { indexedFields } },
    };
  },
  modifyMemo(fields: Record<string, unknown>): Record<string, unknown> {
    return {
      commandType: CommandType.COMMAND_TYPE_MODIFY_WORKFLOW_PROPERTIES,
      modifyWorkflowPropertiesCommandAttributes: { upsertedMemo: { fields } },
    };
  },
};
