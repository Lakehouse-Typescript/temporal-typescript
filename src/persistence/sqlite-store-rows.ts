/**
 * Row shapes and row-to-record mappers shared by the SQLite store and its components: namespace,
 * workflow, task and CHASM execution rows, and the coercions applied to stored values. Pure
 * functions with no database access.
 */
import { matchingTaskFairnessWeight } from '../matching/matching-task-store.js';
import type {
  LeasedTask,
  NamespaceFailoverStatusRecord,
  NamespaceRecord,
  NamespaceReplicationConfigRecord,
  NewTask,
  WorkflowRecord,
  TimeoutKind,
  TaskStatus,
  WorkerDeploymentTargetRecord,
  ChasmExecutionRecord,
} from '../domain.js';

export interface NamespaceRow {
  id: string;
  name: string;
  description: string;
  owner_email: string;
  retention_seconds: number;
  config_version: number;
  state: number;
  created_at: number;
  data_json: string;
  bad_binaries_json: string;
  active_cluster_name: string;
  clusters_json: string;
  failover_version: number;
  failover_history_json: string;
  is_global_namespace: number;
  history_archival_state: number;
  history_archival_uri: string;
  visibility_archival_state: number;
  visibility_archival_uri: string;
  custom_search_attribute_aliases_json: string;
}

export interface WorkflowRow {
  namespace_id: string;
  workflow_id: string;
  run_id: string;
  history_shard_id: number;
  workflow_type: string;
  task_queue: string;
  sticky_task_queue: string;
  sticky_schedule_to_start_timeout_ms: number;
  priority_key: number;
  fairness_key: string;
  fairness_weight: number;
  request_id: string;
  status: WorkflowRecord['status'];
  next_event_id: number;
  start_time: number;
  start_failover_version: number | null;
  execution_time: number;
  close_time: number | null;
  history_size_bytes: number;
  state_transition_count: number | null;
  workflow_task_attempts_since_last_success: number;
  workflow_task_heartbeat_started_at: number | null;
  reported_problems_json: string | null;
  versioning_revision_number: number;
  versioning_transition_active: number;
  versioning_transition_target_json: string | null;
  transient_workflow_task_json: string | null;
}

export interface ChasmExecutionRow {
  namespace_id: string;
  business_id: string;
  archetype_id: number;
  run_id: string;
  history_shard_id: number;
  create_request_id: string;
  state: ChasmExecutionRecord['state'];
  transition_count: number;
  start_time: number;
  last_update_time: number;
  close_time: number | null;
  data: Uint8Array | null;
  data_encoding: string;
}

export interface TaskRow {
  id: string;
  created_at: number;
  namespace_id: string;
  poll_namespace_id: string;
  workflow_id: string;
  run_id: string;
  history_shard_id: number;
  task_kind: NewTask['kind'];
  task_queue: string;
  scheduled_event_id: number;
  task_version: number | null;
  available_at: number;
  state: TaskStatus;
  task_token: string | null;
  lease_owner: string | null;
  lease_until: number | null;
  attempt: number;
  started_event_id: number | null;
  start_request_id: string;
  timeout_type: TimeoutKind | null;
  trigger_event_id: number | null;
  trigger_attempt: number | null;
  query_id: string | null;
  callback_delivery_id: string | null;
  callback_delivery_attempt: number | null;
  worker_command_task_token?: string | null;
  reset_attempt?: number;
  priority_key: number;
  fairness_key: string;
  fairness_weight: number;
  versioning_revision_number: number;
  transient_history_json: string | null;
}

export interface WorkerHeartbeatGroupRow {
  namespace_id: string;
  worker_grouping_key: string;
  revision: number;
  state: string;
  lease_expires_at: number | null;
  expiry_scan_at: number | null;
  group_data: string;
}

export const namespaceRecord = (row: NamespaceRow): NamespaceRecord => ({
  id: row.id,
  name: row.name,
  description: row.description,
  ownerEmail: row.owner_email,
  retentionSeconds: row.retention_seconds,
  configVersion: row.config_version,
  state: row.state,
  createdAt: row.created_at,
  data: JSON.parse(row.data_json) as Record<string, string>,
  badBinaries: JSON.parse(row.bad_binaries_json) as NamespaceRecord['badBinaries'],
  replicationConfig: {
    activeClusterName: row.active_cluster_name,
    clusters: JSON.parse(row.clusters_json) as NamespaceReplicationConfigRecord['clusters'],
  },
  failoverVersion: row.failover_version,
  failoverHistory: JSON.parse(row.failover_history_json) as NamespaceFailoverStatusRecord[],
  isGlobalNamespace: row.is_global_namespace === 1,
  historyArchivalState: row.history_archival_state,
  historyArchivalUri: row.history_archival_uri,
  visibilityArchivalState: row.visibility_archival_state,
  visibilityArchivalUri: row.visibility_archival_uri,
  customSearchAttributeAliases: JSON.parse(row.custom_search_attribute_aliases_json) as Record<string, string>,
});

export const workflowRecord = (row: WorkflowRow): WorkflowRecord => ({
  ...(row.request_id ? { startRequestId: row.request_id } : {}),
  namespaceId: row.namespace_id,
  workflowId: row.workflow_id,
  runId: row.run_id,
  historyShardId: row.history_shard_id,
  workflowType: row.workflow_type,
  taskQueue: row.task_queue,
  stickyTaskQueue: row.sticky_task_queue,
  stickyScheduleToStartTimeoutMs: row.sticky_schedule_to_start_timeout_ms,
  status: row.status,
  nextEventId: row.next_event_id,
  startTime: row.start_time,
  ...(row.start_failover_version === null ? {} : { startFailoverVersion: row.start_failover_version }),
  executionTime: row.execution_time,
  closeTime: row.close_time,
  historySizeBytes: row.history_size_bytes,
  ...(row.state_transition_count === null ? {} : { stateTransitionCount: row.state_transition_count }),
  workflowTaskAttemptsSinceLastSuccess: row.workflow_task_attempts_since_last_success,
  ...(row.workflow_task_heartbeat_started_at == null ? {} : {
    workflowTaskHeartbeatStartedAt: row.workflow_task_heartbeat_started_at,
  }),
  ...(row.reported_problems_json === null ? {} : {
    reportedProblems: JSON.parse(row.reported_problems_json) as string[],
  }),
  versioningRevisionNumber: row.versioning_revision_number,
  versioningTransitionActive: row.versioning_transition_active === 1,
  ...(row.versioning_transition_active === 1 ? {
    versioningTransitionTarget: row.versioning_transition_target_json
      ? JSON.parse(row.versioning_transition_target_json) as WorkerDeploymentTargetRecord
      : null,
  } : {}),
  ...(row.transient_workflow_task_json ? {
    transientWorkflowTask: JSON.parse(row.transient_workflow_task_json) as NonNullable<WorkflowRecord['transientWorkflowTask']>,
  } : {}),
});

export const chasmExecutionRecord = (row: ChasmExecutionRow): ChasmExecutionRecord => ({
  namespaceId: row.namespace_id,
  businessId: row.business_id,
  archetypeId: row.archetype_id,
  runId: row.run_id,
  historyShardId: row.history_shard_id,
  createRequestId: row.create_request_id,
  state: row.state,
  transitionCount: row.transition_count,
  startTime: row.start_time,
  lastUpdateTime: row.last_update_time,
  ...(row.close_time === null ? {} : { closeTime: row.close_time }),
  ...(row.data === null ? {} : { data: new Uint8Array(row.data) }),
  dataEncoding: row.data_encoding,
});

export const workflowPriorityValues = (priority: Record<string, unknown> | undefined): {
  priorityKey: number;
  fairnessKey: string;
  fairnessWeight: number;
} => {
  const priorityKey = Number(priority?.priorityKey ?? 0) || 3;
  const fairnessWeight = Number(priority?.fairnessWeight ?? 0) || 1;
  return {
    priorityKey: Math.max(1, Math.min(5, Math.trunc(priorityKey))),
    fairnessKey: String(priority?.fairnessKey ?? ''),
    fairnessWeight: matchingTaskFairnessWeight(fairnessWeight),
  };
};

export const leasedTask = (row: TaskRow, allowCompleted = false): LeasedTask | undefined => {
  if (!row.task_token || (!allowCompleted && (!row.lease_owner || row.lease_until === null))) return undefined;
  return {
    id: row.id,
    historyShardId: row.history_shard_id,
    namespaceId: row.namespace_id,
    workflowId: row.workflow_id,
    runId: row.run_id,
    kind: row.task_kind,
    taskQueue: row.task_queue,
    ...(row.poll_namespace_id !== row.namespace_id ? { taskQueueNamespaceId: row.poll_namespace_id } : {}),
    scheduledEventId: row.scheduled_event_id,
    availableAt: row.available_at,
    taskToken: row.task_token,
    leaseOwner: row.lease_owner ?? '',
    leaseUntil: row.lease_until ?? 0,
    attempt: row.attempt,
    ...(row.started_event_id === null ? {} : { startedEventId: row.started_event_id }),
    versioningRevisionNumber: row.versioning_revision_number,
    ...(row.transient_history_json ? {
      transientHistory: (JSON.parse(row.transient_history_json) as string[])
        .map(event => new Uint8Array(Buffer.from(event, 'base64'))),
    } : {}),
    ...(row.timeout_type === null ? {} : { timeoutType: row.timeout_type }),
    ...(row.trigger_event_id === null ? {} : { triggerEventId: row.trigger_event_id }),
    ...(row.trigger_attempt === null ? {} : { triggerAttempt: row.trigger_attempt }),
    ...(row.query_id === null ? {} : { queryId: row.query_id }),
    ...(row.callback_delivery_id === null ? {} : { callbackDeliveryId: row.callback_delivery_id }),
    ...(row.callback_delivery_attempt === null ? {} : { callbackDeliveryAttempt: row.callback_delivery_attempt }),
    ...(row.worker_command_task_token == null ? {} : { workerCommandTaskToken: row.worker_command_task_token }),
    ...(row.reset_attempt ? { resetAttempt: true } : {}),
  };
};
