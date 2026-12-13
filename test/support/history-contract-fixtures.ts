/**
 * Shared fixtures for the History store contract suites (`test/history-store-contract-*.test.ts`).
 * `historyContract` defines one test per relational backend (SQLite always; PostgreSQL / MySQL when
 * their URLs are set) and hands each a freshly opened store plus a registered namespace, so every
 * expectation in a contract test must hold on all three backends.
 */
import { randomUUID } from 'node:crypto';
import { test, type TestContext } from 'node:test';
import type { NamespaceRecord, NewNamespace, NewTask, WorkflowKey, WorkflowStart } from '../../src/domain.js';
import { decodeHistoryEvent, EventType, historyEvent } from '../../src/history/events.js';
import type { NativeAsyncEventStore } from '../../src/persistence/store.js';
import {
  historyStoreBackends,
  historyStoreTestOptions,
  openHistoryStore,
  type HistoryStoreBackend,
  type HistoryStoreTestOptions,
} from './history-store-backends.js';

export interface HistoryContractContext {
  backend: HistoryStoreBackend;
  store: NativeAsyncEventStore;
  namespace: NamespaceRecord;
  t: TestContext;
}

export interface HistoryContractOptions {
  /** Marks the test `todo` on the listed backends (for bugs, `BUG: …`). */
  todo?: Partial<Record<HistoryStoreBackend, string>>;
  storeOptions?: HistoryStoreTestOptions;
}

export function newNamespace(overrides: Partial<NewNamespace> = {}): NewNamespace {
  const id = overrides.id ?? randomUUID();
  return {
    id,
    name: `contract-${id}`,
    description: 'contract namespace',
    ownerEmail: 'owner@example.com',
    retentionSeconds: 86_400,
    createdAt: 1_700_000_000_000,
    ...overrides,
  };
}

/** Defines `${backend}: ${name}` for every backend, each with a fresh store and namespace. */
export function historyContract(
  name: string,
  body: (context: HistoryContractContext) => Promise<void>,
  options: HistoryContractOptions = {},
): void {
  for (const backend of historyStoreBackends) {
    const todo = options.todo?.[backend];
    test(`${backend}: ${name}`, { ...historyStoreTestOptions(backend), ...(todo ? { todo } : {}) }, async t => {
      // The SQL stores only run retention / namespace deletion as the cluster's background-processor leader.
      const { store } = await openHistoryStore(t, backend, { backgroundProcessor: true, ...options.storeOptions });
      const namespace = await store.ensureNamespace(newNamespace());
      await body({ backend, store, namespace, t });
    });
  }
}

export function workflowKey(namespaceId: string, workflowId: string, runId = randomUUID()): WorkflowKey {
  return { namespaceId, workflowId, runId };
}

export function startedEvent(eventId: number, workflowType: string, taskQueue: string, time: number,
  attributes: Record<string, unknown> = {}): Uint8Array {
  return historyEvent(eventId, EventType.EVENT_TYPE_WORKFLOW_EXECUTION_STARTED, 'workflowExecutionStartedEventAttributes', {
    workflowType: { name: workflowType },
    taskQueue: { name: taskQueue },
    ...attributes,
  }, time);
}

export function markerEvent(eventId: number, time = 1_700_000_000_000, markerName = `marker-${eventId}`): Uint8Array {
  return historyEvent(eventId, EventType.EVENT_TYPE_MARKER_RECORDED, 'markerRecordedEventAttributes', { markerName }, time);
}

export function signalEvent(eventId: number, signalName: string, time = 1_700_000_000_000): Uint8Array {
  return historyEvent(eventId, EventType.EVENT_TYPE_WORKFLOW_EXECUTION_SIGNALED,
    'workflowExecutionSignaledEventAttributes', { signalName, identity: 'contract' }, time);
}

export function completedEvent(eventId: number, time: number): Uint8Array {
  return historyEvent(eventId, EventType.EVENT_TYPE_WORKFLOW_EXECUTION_COMPLETED,
    'workflowExecutionCompletedEventAttributes', {}, time);
}

export function workflowTaskScheduledEvent(eventId: number, taskQueue: string, time = 1_700_000_000_000): Uint8Array {
  return historyEvent(eventId, EventType.EVENT_TYPE_WORKFLOW_TASK_SCHEDULED, 'workflowTaskScheduledEventAttributes', {
    taskQueue: { name: taskQueue },
    startToCloseTimeout: { seconds: 10 },
    attempt: 1,
  }, time);
}

export function workflowTaskStartedEvent(eventId: number, scheduledEventId: number, time = 1_700_000_000_000): Uint8Array {
  return historyEvent(eventId, EventType.EVENT_TYPE_WORKFLOW_TASK_STARTED, 'workflowTaskStartedEventAttributes', {
    scheduledEventId,
    identity: 'contract-worker',
    requestId: randomUUID(),
  }, time);
}

export interface StartOptions {
  workflowType?: string;
  taskQueue?: string;
  startedAt?: number;
  requestId?: string;
  /** Also writes a WorkflowTaskScheduled event (event 2) and queues the workflow task for it. */
  scheduleWorkflowTask?: boolean;
  startAttributes?: Record<string, unknown>;
  additionalTasks?: NewTask[];
}

export function workflowStart(key: WorkflowKey, options: StartOptions = {}): WorkflowStart {
  const workflowType = options.workflowType ?? 'contract-workflow';
  const taskQueue = options.taskQueue ?? 'contract-queue';
  const startedAt = options.startedAt ?? 1_700_000_000_000;
  const events = [startedEvent(1, workflowType, taskQueue, startedAt, options.startAttributes)];
  if (options.scheduleWorkflowTask) events.push(workflowTaskScheduledEvent(2, taskQueue, startedAt));
  return {
    ...key,
    requestId: options.requestId ?? `request-${key.workflowId}-${key.runId}`,
    workflowType,
    taskQueue,
    startedAt,
    events,
    taskScheduledEventId: options.scheduleWorkflowTask ? 2 : 1,
    scheduleWorkflowTask: options.scheduleWorkflowTask ?? false,
    ...(options.additionalTasks ? { additionalTasks: options.additionalTasks } : {}),
  };
}

export function eventIds(events: readonly Uint8Array[]): number[] {
  return events.map(event => Number(decodeHistoryEvent(event).eventId));
}

export function eventTypes(events: readonly Uint8Array[]): number[] {
  return events.map(event => Number(decodeHistoryEvent(event).eventType));
}

/** Pages through `fetch` until it returns an empty page or `maxPages` is reached. */
export async function collectPages<T, C>(
  fetch: (cursor: C | undefined) => Promise<{ records: T[]; next: C | undefined }>,
  maxPages = 50,
): Promise<{ pages: T[][]; all: T[] }> {
  const pages: T[][] = [];
  let cursor: C | undefined;
  for (let page = 0; page < maxPages; page++) {
    const result = await fetch(cursor);
    if (result.records.length) pages.push(result.records);
    if (result.next === undefined || result.records.length === 0) break;
    cursor = result.next;
  }
  return { pages, all: pages.flat() };
}
