/**
 * Pure helpers shared by the Cassandra History runtime and its components: history task ID and time
 * bounds, matching task snapshot revisions, workflow versions and event times read from history,
 * time-skipping and archived-workflow row keys and statements, task queue user data keys, and
 * visibility paging over a cursor API. No I/O except building statements for the caller to execute.
 */
import { types } from 'cassandra-driver';
import { cassandraInt64, type CassandraStatement } from './cassandra.js';
import type { CassandraHistoryTaskLease } from './cassandra-history-task-leases.js';
import type { CassandraDecodedWorkflowRecord } from './cassandra-workflow-record-codec.js';
import type { WorkflowStickyQueueUpdate } from './store.js';
import type { ActivityCommitCondition } from './activity-commit.js';
import type {
  WorkflowKey,
  WorkflowVersioningTransitionUpdate,
  ActivityExecutionStateRecord,
  WorkflowStart,
  MatchingTaskSnapshot,
  TaskKind,
  MatchingTaskKind,
  WorkflowStatus,
  WorkflowListCursor,
  WorkflowListPage,
} from '../domain.js';
import { eventAttributes } from '../history/events.js';
import { temporal } from '../temporal-proto.js';
import { CassandraRowType } from './cassandra-row-types.js';

export function taskQueueUserDataWorkflowKey(namespaceId: string, taskQueue: string): WorkflowKey {
  return {
    namespaceId,
    workflowId: `__task_queue_user_data__/${taskQueue}`,
    runId: '00000000-0000-0000-0000-000000000000',
  };
}

export function replicationNumber(value: unknown, field: string, minimum = 0): number {
  const parsed = Number(value);
  if (!Number.isSafeInteger(parsed) || parsed < minimum) {
    throw new RangeError(`Replication snapshot ${field} is invalid`);
  }
  return parsed;
}

export interface CassandraWorkflowHistoryMutableStateUpdate {
  activityCondition?: ActivityCommitCondition | undefined;
  transientWorkflowTaskHistory?: { attempt: number; events: Uint8Array[] } | null;
  stickyTaskQueueUpdate?: WorkflowStickyQueueUpdate | null;
  versioningRevisionNumber?: number;
  versioningTransition?: WorkflowVersioningTransitionUpdate;
  workflowTaskAttemptsSinceLastSuccess?: number;
  workflowTaskHeartbeatStartedAt?: number | null;
  activityExecutionStateUpdate?: ActivityExecutionStateRecord | null;
  activityExecutionStateClearScheduledEventId?: number;
  activityExecutionStateClearScheduledEventIds?: number[];
  successorWorkflow?: WorkflowStart;
  reportedProblemsUpdate?: string[];
  taskLeaseCompletion?: CassandraHistoryTaskLease;
  bufferedWorkflowEventsAppend?: readonly Uint8Array[];
  expectedBufferedWorkflowEvents?: readonly Uint8Array[];
  clearBufferedWorkflowEvents?: boolean;
  additionalStatements?: readonly CassandraStatement[];
}

export function completedMatchingTaskSnapshot(snapshot: MatchingTaskSnapshot): MatchingTaskSnapshot {
  if (!Number.isSafeInteger(snapshot.revision) || snapshot.revision < 1 ||
    snapshot.revision >= Number.MAX_SAFE_INTEGER) {
    throw new RangeError(`Cassandra Matching task ${snapshot.id} revision cannot advance`);
  }
  const { taskToken: _taskToken, leaseOwner: _leaseOwner, leaseUntil: _leaseUntil, ...completed } = snapshot;
  return { ...completed, state: 'completed', revision: snapshot.revision + 1 };
}

export function reviseMatchingTaskSnapshot(
  snapshot: MatchingTaskSnapshot,
  update: Partial<MatchingTaskSnapshot>,
): MatchingTaskSnapshot {
  if (!Number.isSafeInteger(snapshot.revision) || snapshot.revision < 1 ||
    snapshot.revision >= Number.MAX_SAFE_INTEGER) {
    throw new RangeError(`Cassandra Matching task ${snapshot.id} revision cannot advance`);
  }
  return { ...snapshot, ...update, revision: snapshot.revision + 1 };
}

export function isMatchingTaskKind(kind: TaskKind | undefined): kind is MatchingTaskKind {
  return kind === 'workflow' || kind === 'workflow-query' || kind === 'activity' || kind === 'nexus' ||
    kind === 'nexus-cancel' || kind === 'nexus-handler-callback';
}

export const maximumExclusiveHistoryTaskId = (1n << 63n) - 1n;

export const workflowTimeSkippingRowType = CassandraRowType.workflowTimeSkipping;

export const archivedWorkflowRowType = CassandraRowType.archivedWorkflow;

export const archivedWorkflowEventRowType = CassandraRowType.archivedWorkflowEvent;

export const reportedProblemsVisibilityTime = new Date(Date.UTC(2000, 0, 1));

export const workflowTimeSkippingVisibilityTime = new Date(Date.UTC(2000, 0, 1));

export const minimumHistoryTaskTime = -8_640_000_000_000_000;

export const maximumHistoryTaskTime = 8_640_000_000_000_000;

export function safeHistoryTaskNumber(value: bigint, field: string): number {
  if (value < 0n || value > BigInt(Number.MAX_SAFE_INTEGER)) {
    throw new RangeError(`Cassandra History task ${field} exceeds the safe integer range`);
  }
  return Number(value);
}

export function terminalWorkflowStatus(eventType: number): WorkflowStatus | undefined {
  switch (eventType) {
    case temporal.api.enums.v1.EventType.EVENT_TYPE_WORKFLOW_EXECUTION_COMPLETED:
      return 'completed';
    case temporal.api.enums.v1.EventType.EVENT_TYPE_WORKFLOW_EXECUTION_FAILED:
      return 'failed';
    case temporal.api.enums.v1.EventType.EVENT_TYPE_WORKFLOW_EXECUTION_CANCELED:
      return 'canceled';
    case temporal.api.enums.v1.EventType.EVENT_TYPE_WORKFLOW_EXECUTION_TERMINATED:
      return 'terminated';
    case temporal.api.enums.v1.EventType.EVENT_TYPE_WORKFLOW_EXECUTION_CONTINUED_AS_NEW:
      return 'continued-as-new';
    case temporal.api.enums.v1.EventType.EVENT_TYPE_WORKFLOW_EXECUTION_TIMED_OUT:
      return 'timed-out';
    default:
      return undefined;
  }
}

export function workflowTimeSkippingState(events: readonly Uint8Array[]): boolean | undefined {
  let enabled: boolean | undefined;
  let fastForwardCompleted = false;
  for (const data of events) {
    const event = temporal.api.history.v1.HistoryEvent.decode(data);
    if (event.eventType === temporal.api.enums.v1.EventType.EVENT_TYPE_WORKFLOW_EXECUTION_STARTED) {
      const attributes = eventAttributes(data, 'workflowExecutionStartedEventAttributes');
      if (attributes?.timeSkippingConfig == null) continue;
      enabled = (attributes.timeSkippingConfig as Record<string, unknown>).enabled === true;
      fastForwardCompleted = false;
    } else if (event.eventType === temporal.api.enums.v1.EventType.EVENT_TYPE_WORKFLOW_EXECUTION_OPTIONS_UPDATED) {
      const attributes = eventAttributes(data, 'workflowExecutionOptionsUpdatedEventAttributes');
      if (!attributes?.timeSkippingConfigUpdated) continue;
      enabled = (attributes.timeSkippingConfig as Record<string, unknown> | undefined)?.enabled === true;
      fastForwardCompleted = false;
    } else if (event.eventType === temporal.api.enums.v1.EventType.EVENT_TYPE_WORKFLOW_EXECUTION_TIME_SKIPPING_TRANSITIONED) {
      fastForwardCompleted ||= eventAttributes(data,
        'workflowExecutionTimeSkippingTransitionedEventAttributes')?.disabledAfterFastForward === true;
    }
  }
  return enabled === true && fastForwardCompleted ? false : enabled;
}

export function workflowTimeSkippingIndexStatement(
  key: WorkflowKey,
  shardId: number,
  enabled: boolean,
): CassandraStatement {
  const rowKey = [
    shardId,
    workflowTimeSkippingRowType,
    types.Uuid.fromString(key.namespaceId),
    key.workflowId,
    types.Uuid.fromString(key.runId),
    workflowTimeSkippingVisibilityTime,
    0n,
  ];
  return enabled ? {
    query: `INSERT INTO executions(shard_id, type, namespace_id, workflow_id, run_id, visibility_ts, task_id)
      VALUES (?, ?, ?, ?, ?, ?, ?)`,
    parameters: rowKey,
  } : {
    query: `DELETE FROM executions WHERE shard_id = ? AND type = ? AND namespace_id = ? AND workflow_id = ?
      AND run_id = ? AND visibility_ts = ? AND task_id = ?`,
    parameters: rowKey,
  };
}

export function archivedWorkflowRowKey(
  shardId: number,
  key: WorkflowKey,
  rowType: number,
  taskId: bigint,
): unknown[] {
  return [
    shardId,
    rowType,
    types.Uuid.fromString(key.namespaceId),
    key.workflowId,
    types.Uuid.fromString(key.runId),
    reportedProblemsVisibilityTime,
    cassandraInt64(taskId, 'archived workflow row task ID'),
  ];
}

export function archivedWorkflowDeleteStatements(shardId: number, key: WorkflowKey): CassandraStatement[] {
  return [archivedWorkflowRowType, archivedWorkflowEventRowType].map(rowType => ({
    query: `DELETE FROM executions WHERE shard_id = ? AND type = ? AND namespace_id = ? AND workflow_id = ?
      AND run_id = ? AND visibility_ts = ?`,
    parameters: archivedWorkflowRowKey(shardId, key, rowType, 0n).slice(0, 6),
  }));
}

export function workflowVersionAtEvent(
  record: CassandraDecodedWorkflowRecord,
  eventId: number,
  appendedEventVersions: ReadonlyMap<number, bigint>,
  fallback: bigint,
): bigint {
  const appendedVersion = appendedEventVersions.get(eventId);
  if (appendedVersion !== undefined) return appendedVersion;
  const histories = record.historyVersionHistories;
  const current = histories?.histories[histories.currentVersionHistoryIndex];
  const item = current?.items.find(candidate => BigInt(eventId) <= candidate.eventId);
  return item?.version ?? current?.items.at(-1)?.version ?? fallback;
}

export function historyEventTimeMilliseconds(
  event: ReturnType<typeof temporal.api.history.v1.HistoryEvent.decode>,
): number {
  const value = event.eventTime;
  const seconds = Number(value?.seconds ?? 0);
  const nanos = Number(value?.nanos ?? 0);
  if (!Number.isSafeInteger(seconds) || !Number.isInteger(nanos) || nanos < 0 || nanos >= 1_000_000_000) {
    throw new RangeError('Workflow History event timestamp is invalid');
  }
  const milliseconds = seconds * 1000 + nanos / 1_000_000;
  if (!Number.isSafeInteger(Math.floor(milliseconds))) {
    throw new RangeError('Workflow History event time exceeds safe integer milliseconds');
  }
  return Math.floor(milliseconds);
}

export function validateWorkflowVisibilityPage(pageSize: number, offset: number): void {
  if (!Number.isSafeInteger(pageSize) || pageSize < 1 || !Number.isSafeInteger(offset) || offset < 0 ||
    !Number.isSafeInteger(pageSize + offset)) {
    throw new RangeError('Cassandra Workflow Visibility page size or offset is invalid');
  }
}

export async function listWorkflowVisibilityAtOffset<T>(
  pageSize: number,
  offset: number,
  listPage: (pageSize: number, cursor?: WorkflowListCursor) => Promise<WorkflowListPage<T>>,
): Promise<T[]> {
  const records: T[] = [];
  let remainingOffset = offset;
  let cursor: WorkflowListCursor | undefined;
  while (records.length < pageSize) {
    const requestedPageSize = Math.min(1_001, remainingOffset + pageSize - records.length);
    const page = await listPage(requestedPageSize, cursor);
    if (page.records.length !== page.cursors.length) {
      throw new TypeError('Workflow visibility page records and cursors do not match');
    }
    if (page.records.length === 0) break;
    const skipped = Math.min(remainingOffset, page.records.length);
    remainingOffset -= skipped;
    records.push(...page.records.slice(skipped, skipped + pageSize - records.length));
    const nextCursor = page.cursors[page.cursors.length - 1];
    if (!nextCursor) throw new TypeError('Workflow visibility page cursor is missing');
    cursor = nextCursor;
  }
  return records;
}
