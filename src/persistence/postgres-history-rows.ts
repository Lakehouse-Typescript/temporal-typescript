/**
 * Row shapes and row-to-record mappers shared by the PostgreSQL History store and its components:
 * workflow, namespace, task and CHASM rows, the JSON and number coercions applied to driver values,
 * and the priority and time-skipping fields derived from a workflow row. Pure functions with no
 * database access.
 */
import type {
  ChasmExecutionRecord,
  ChasmNodeRecord,
  ChasmTaskRecord,
  LeasedTask,
  MatchingTaskKind,
  NamespaceFailoverStatusRecord,
  NamespaceRecord,
  NamespaceReplicationConfigRecord,
  NewTask,
  WorkflowRecord,
  WorkflowStatus,
} from '../domain.js';
import { decodeHistoryEvent, eventAttributes, timestamp } from '../history/events.js';
import { temporal } from '../temporal-proto.js';
import { matchingTaskFairnessWeight } from '../matching/matching-task-store.js';

export interface WorkflowRow {
  namespace_id: string;
  workflow_id: string;
  run_id: string;
  history_shard_id: string | number;
  workflow_type: string;
  task_queue: string;
  sticky_task_queue: string;
  sticky_schedule_to_start_timeout_ms: string | number;
  request_id: string;
  status: WorkflowStatus;
  next_event_id: string | number;
  start_time: string | number;
  start_failover_version: string | number | null;
  execution_time: string | number;
  close_time: string | number | null;
  history_size_bytes: string | number;
  state_transition_count: string | number | null;
  workflow_task_attempts_since_last_success: string | number;
  workflow_task_heartbeat_started_at: string | number | null;
  reported_problems_json: string | null;
  versioning_revision_number: string | number;
  versioning_transition_active: boolean;
  versioning_transition_target: unknown;
  transient_workflow_task_json: unknown;
  priority_key: string | number;
  fairness_key: string;
  fairness_weight: string | number;
}

export interface ChasmExecutionRow {
  namespace_id: string;
  business_id: string;
  archetype_id: string | number;
  run_id: string;
  history_shard_id: string | number;
  create_request_id: string;
  state: ChasmExecutionRecord['state'];
  transition_count: string | number;
  start_time: string | number;
  last_update_time: string | number;
  close_time: string | number | null;
  data: Uint8Array | null;
  data_encoding: string;
}

export interface ChasmNodeRow {
  namespace_id: string;
  business_id: string;
  archetype_id: string | number;
  run_id: string;
  path_json: string;
  type_id: string | number;
  kind: ChasmNodeRecord['kind'];
  initial_transition_count: string | number;
  last_update_transition_count: string | number;
  metadata: Uint8Array;
  metadata_encoding: string;
  data: Uint8Array | null;
  data_encoding: string;
}

export interface ChasmTaskRow {
  id: string;
  namespace_id: string;
  business_id: string;
  archetype_id: string | number;
  run_id: string;
  path_json: string;
  task_type_id: string | number;
  kind: ChasmTaskRecord['kind'];
  destination: string;
  scheduled_time: string | number | null;
  available_at: string | number;
  transition_count: string | number;
  transition_offset: string | number;
  state: ChasmTaskRecord['state'];
  attempt: number;
  data: Uint8Array | null;
  data_encoding: string;
  lease_owner: string | null;
  lease_until: string | number | null;
}

export interface TaskQueueRateBucketState {
  tokens: number;
  updatedAt: number;
}

export interface NamespaceRow {
  id: string;
  name: string;
  description: string;
  owner_email: string;
  retention_seconds: string | number;
  config_version: string | number;
  state: number;
  created_at: string | number;
  data_json: Record<string, string>;
  bad_binaries_json: NamespaceRecord['badBinaries'];
  active_cluster_name: string;
  clusters_json: NamespaceReplicationConfigRecord['clusters'];
  failover_version: string | number;
  failover_history_json: NamespaceFailoverStatusRecord[];
  is_global_namespace: boolean;
  history_archival_state: number;
  history_archival_uri: string;
  visibility_archival_state: number;
  visibility_archival_uri: string;
  custom_search_attribute_aliases_json: Record<string, string>;
}

export interface TaskRow {
  id: string;
  temporal_task_id: string | number;
  namespace_id: string;
  poll_namespace_id: string;
  workflow_id: string;
  run_id: string;
  history_shard_id: string | number;
  task_kind: NewTask['kind'];
  task_queue: string;
  scheduled_event_id: string | number;
  task_version: string | number | null;
  available_at: string | number;
  state: 'queued' | 'leased' | 'completed';
  task_token: string | null;
  lease_owner: string | null;
  lease_until: string | number | null;
  attempt: number;
  started_event_id: string | number | null;
  start_request_id: string;
  transient_history_json: string | null;
  timeout_type: Exclude<NewTask['timeoutType'], undefined> | null;
  trigger_event_id: string | number | null;
  trigger_attempt: number | null;
  query_id: string | null;
  callback_delivery_id: string | null;
  callback_delivery_attempt: number | null;
  worker_command_task_token?: string | null;
  priority_key: number;
  fairness_key: string;
  fairness_weight: number;
  reset_attempt: boolean;
  versioning_revision_number: number;
  created_at: string | number;
}

export const matchingKinds = new Set<MatchingTaskKind>([
  'workflow', 'workflow-query', 'activity', 'nexus', 'nexus-cancel', 'nexus-handler-callback',
]);

/**
 * SQL for a parameter compared with an integer column. PostgreSQL rejects a fraction or an out-of-range number as
 * integer input, so those are compared as double precision; integers keep the column's type and its indexes.
 */
export function integerColumnParameter(placeholder: string, value: unknown): string {
  return typeof value === 'number' && !Number.isSafeInteger(value) ? `${placeholder}::double precision` : placeholder;
}

export const numberValue = (value: string | number | null | undefined): number | null =>
  value === null || value === undefined ? null : Number(value);

export function namespaceRecord(row: NamespaceRow): NamespaceRecord {
  return {
    id: row.id,
    name: row.name,
    description: row.description,
    ownerEmail: row.owner_email,
    retentionSeconds: Number(row.retention_seconds),
    configVersion: Number(row.config_version),
    state: Number(row.state),
    createdAt: Number(row.created_at),
    data: row.data_json,
    badBinaries: row.bad_binaries_json ?? {},
    replicationConfig: {
      activeClusterName: row.active_cluster_name,
      clusters: row.clusters_json,
    },
    failoverVersion: Number(row.failover_version),
    failoverHistory: row.failover_history_json,
    isGlobalNamespace: row.is_global_namespace,
    historyArchivalState: Number(row.history_archival_state ?? 0),
    historyArchivalUri: row.history_archival_uri ?? '',
    visibilityArchivalState: Number(row.visibility_archival_state ?? 0),
    visibilityArchivalUri: row.visibility_archival_uri ?? '',
    customSearchAttributeAliases: row.custom_search_attribute_aliases_json ?? {},
  };
}

export function workflowRecord(row: WorkflowRow): WorkflowRecord {
  return {
    ...(row.request_id ? { startRequestId: row.request_id } : {}),
    namespaceId: row.namespace_id,
    workflowId: row.workflow_id,
    runId: row.run_id,
    historyShardId: Number(row.history_shard_id),
    workflowType: row.workflow_type,
    taskQueue: row.task_queue,
    stickyTaskQueue: row.sticky_task_queue,
    stickyScheduleToStartTimeoutMs: Number(row.sticky_schedule_to_start_timeout_ms),
    status: row.status,
    nextEventId: Number(row.next_event_id),
    startTime: Number(row.start_time),
    ...(numberValue(row.start_failover_version) === null ? {} : {
      startFailoverVersion: Number(row.start_failover_version),
    }),
    executionTime: Number(row.execution_time),
    closeTime: numberValue(row.close_time),
    historySizeBytes: Number(row.history_size_bytes),
    ...(numberValue(row.state_transition_count) === null ? {} : {
      stateTransitionCount: Number(row.state_transition_count),
    }),
    workflowTaskAttemptsSinceLastSuccess: Number(row.workflow_task_attempts_since_last_success),
    ...(numberValue(row.workflow_task_heartbeat_started_at) === null ? {} : {
      workflowTaskHeartbeatStartedAt: Number(row.workflow_task_heartbeat_started_at),
    }),
    ...(row.reported_problems_json === null ? {} : {
      reportedProblems: jsonValue<string[]>(row.reported_problems_json),
    }),
    versioningRevisionNumber: Number(row.versioning_revision_number),
    versioningTransitionActive: row.versioning_transition_active,
    ...(row.versioning_transition_active
      ? { versioningTransitionTarget: row.versioning_transition_target as NonNullable<WorkflowRecord['versioningTransitionTarget']> }
      : {}),
    ...(row.transient_workflow_task_json ? {
      transientWorkflowTask: jsonValue(row.transient_workflow_task_json as string | NonNullable<WorkflowRecord['transientWorkflowTask']>),
    } : {}),
  };
}

export function chasmExecutionRecord(row: ChasmExecutionRow): ChasmExecutionRecord {
  return {
    namespaceId: row.namespace_id,
    businessId: row.business_id,
    archetypeId: Number(row.archetype_id),
    runId: row.run_id,
    historyShardId: Number(row.history_shard_id),
    createRequestId: row.create_request_id,
    state: row.state,
    transitionCount: Number(row.transition_count),
    startTime: Number(row.start_time),
    lastUpdateTime: Number(row.last_update_time),
    ...(row.close_time === null ? {} : { closeTime: Number(row.close_time) }),
    ...(row.data === null ? {} : { data: new Uint8Array(row.data) }),
    dataEncoding: row.data_encoding,
  };
}

export function chasmNodeRecord(row: ChasmNodeRow): ChasmNodeRecord {
  return {
    namespaceId: row.namespace_id,
    businessId: row.business_id,
    archetypeId: Number(row.archetype_id),
    runId: row.run_id,
    path: JSON.parse(row.path_json) as string[],
    typeId: Number(row.type_id),
    kind: row.kind,
    initialTransitionCount: Number(row.initial_transition_count),
    lastUpdateTransitionCount: Number(row.last_update_transition_count),
    metadata: new Uint8Array(row.metadata),
    metadataEncoding: row.metadata_encoding,
    ...(row.data === null ? {} : { data: new Uint8Array(row.data) }),
    dataEncoding: row.data_encoding,
  };
}

export function chasmTaskRecord(row: ChasmTaskRow): ChasmTaskRecord {
  return {
    id: row.id,
    namespaceId: row.namespace_id,
    businessId: row.business_id,
    archetypeId: Number(row.archetype_id),
    runId: row.run_id,
    path: JSON.parse(row.path_json) as string[],
    taskTypeId: Number(row.task_type_id),
    kind: row.kind,
    destination: row.destination,
    ...(row.scheduled_time === null ? {} : { scheduledTime: Number(row.scheduled_time) }),
    availableAt: Number(row.available_at),
    transitionCount: Number(row.transition_count),
    transitionOffset: Number(row.transition_offset),
    state: row.state,
    attempt: Number(row.attempt),
    ...(row.data === null ? {} : { data: new Uint8Array(row.data) }),
    dataEncoding: row.data_encoding,
    ...(row.lease_owner === null ? {} : { leaseOwner: row.lease_owner }),
    ...(row.lease_until === null ? {} : { leaseUntil: Number(row.lease_until) }),
  };
}

export function leasedTask(row: TaskRow, allowCompleted = false): LeasedTask | undefined {
  if (row.task_token === null || (!allowCompleted && (row.lease_owner === null || row.lease_until === null))) return undefined;
  return {
    id: row.id,
    historyShardId: Number(row.history_shard_id),
    namespaceId: row.namespace_id,
    workflowId: row.workflow_id,
    runId: row.run_id,
    kind: row.task_kind,
    taskQueue: row.task_queue,
    ...(row.poll_namespace_id !== row.namespace_id ? { taskQueueNamespaceId: row.poll_namespace_id } : {}),
    scheduledEventId: Number(row.scheduled_event_id),
    availableAt: Number(row.available_at),
    taskToken: row.task_token,
    leaseOwner: row.lease_owner ?? '',
    leaseUntil: Number(row.lease_until ?? 0),
    attempt: Number(row.attempt),
    ...(row.timeout_type === null ? {} : { timeoutType: row.timeout_type }),
    ...(row.trigger_attempt === null ? {} : { triggerAttempt: Number(row.trigger_attempt) }),
    ...(row.transient_history_json ? {
      transientHistory: (JSON.parse(row.transient_history_json) as string[])
        .map(event => new Uint8Array(Buffer.from(event, 'base64'))),
    } : {}),
    ...(row.trigger_event_id === null ? {} : { triggerEventId: Number(row.trigger_event_id) }),
    ...(row.query_id === null ? {} : { queryId: row.query_id }),
    ...(row.callback_delivery_id === null ? {} : { callbackDeliveryId: row.callback_delivery_id }),
    ...(row.callback_delivery_attempt === null ? {} : { callbackDeliveryAttempt: Number(row.callback_delivery_attempt) }),
    ...(row.worker_command_task_token == null ? {} : { workerCommandTaskToken: row.worker_command_task_token }),
    ...(row.reset_attempt ? { resetAttempt: true } : {}),
    ...(row.started_event_id === null ? {} : { startedEventId: Number(row.started_event_id) }),
    versioningRevisionNumber: Number(row.versioning_revision_number),
  };
}

export function jsonValue<T>(value: T | string): T {
  return typeof value === 'string' ? JSON.parse(value) as T : value;
}

export function priorityValues(priority: Record<string, unknown> | undefined): {
  priorityKey: number;
  fairnessKey: string;
  fairnessWeight: number;
} {
  const requestedPriority = Number(priority?.priorityKey ?? 0) || 3;
  const requestedWeight = Number(priority?.fairnessWeight ?? 0) || 1;
  const result = {
    priorityKey: Math.max(1, Math.min(5, Math.trunc(requestedPriority))),
    fairnessKey: String(priority?.fairnessKey ?? ''),
    fairnessWeight: matchingTaskFairnessWeight(requestedWeight),
  };
  if (Buffer.byteLength(result.fairnessKey, 'utf8') > 64) {
    throw new Error('Task fairness keys are limited to 64 bytes');
  }
  return result;
}

export function workflowPriority(data: Uint8Array | undefined): {
  priorityKey: number;
  fairnessKey: string;
  fairnessWeight: number;
} {
  const priority = data
    ? eventAttributes(data, 'workflowExecutionStartedEventAttributes')?.priority as Record<string, unknown> | undefined
    : undefined;
  return priorityValues(priority);
}

export function normalizeEventTimes(events: Uint8Array[], minimumTime: number): Uint8Array[] {
  let lastEventTime = minimumTime;
  return events.map(eventData => {
    const event = decodeHistoryEvent(eventData);
    const eventTime = Number(event.eventTime?.seconds ?? 0) * 1000 + Number(event.eventTime?.nanos ?? 0) / 1_000_000;
    if (eventTime < lastEventTime) {
      return new Uint8Array(temporal.api.history.v1.HistoryEvent.encode({
        ...event,
        eventTime: timestamp(lastEventTime) as unknown as NonNullable<typeof event.eventTime>,
      } as unknown as Parameters<typeof temporal.api.history.v1.HistoryEvent.encode>[0]).finish());
    }
    lastEventTime = eventTime;
    return eventData;
  });
}

export function workflowTimeSkippingState(events: Uint8Array[]): boolean | undefined {
  let enabled: boolean | undefined;
  let fastForwardCompleted = false;
  for (const data of events) {
    const event = decodeHistoryEvent(data);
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
