/**
 * Outbound multi-cluster replication: building workflow, namespace and CHASM snapshots, the
 * statements that queue them in the replication outbox, namespace markers, task queue user data
 * replication, and the outbox claim, complete and retry protocol.
 *
 * Invariants: outbox statements are built for the caller's fenced write, so a change and its
 * replication record commit together; claims walk owned shards round-robin
 * (replicationOutboxShardCursor, namespaceReplicationShardCursor) and pass each shard's range ID to
 * the outbox store; completion and retry match the item's revision.
 */
import { types } from 'cassandra-driver';
import type { CassandraStatement } from './cassandra.js';
import { commitCassandraHistoryShardBatch } from './cassandra-history-shards.js';
import { encodeChasmNamespaceReplicationSnapshot } from './chasm-replication.js';
import {
  type WorkflowKey,
  type ChasmExecutionKey,
  HistoryShardOwnershipLostError,
  type TaskQueueUserDataReplicationResult,
  type InboundTaskQueueUserDataReplicationOutboxRecord,
  type ReplicationOutboxClaimResult,
  type ReplicationOutboxRecord,
} from '../domain.js';
import { workflowHistoryShardId } from '../history/history-shards.js';
import { historyEventId } from '../history/events.js';
import { compareStringsOrdinal } from '../string-order.js';
import { temporal } from '../temporal-proto.js';
import {
  getCassandraActivityExecutionState,
  decodeCassandraWorkflowRecord,
  readCassandraWorkflowCreateRequestId,
} from './cassandra-workflow-record-codec.js';
import {
  workflowTimeSkippingState,
  taskQueueUserDataWorkflowKey,
  replicationNumber,
} from './cassandra-primary-history-helpers.js';
import type { CassandraPrimaryHistoryRuntimeHost } from './cassandra-primary-history-runtime-host.js';

export function encodePortableReplicationRow(row: Record<string, unknown>): Record<string, unknown> {
  return Object.fromEntries(Object.entries(row).map(([key, value]) => [
    key,
    Buffer.isBuffer(value) || value instanceof Uint8Array
      ? { __temporalBase64: Buffer.from(value).toString('base64') }
      : typeof value === 'boolean'
        ? Number(value)
        : typeof value === 'bigint' || value instanceof types.Long || value instanceof types.Uuid
          ? String(value)
        : key.endsWith('_json') && value !== null && typeof value !== 'string'
          ? JSON.stringify(value)
          : value,
  ]));
}

const workflowRuleReplicationReadConcurrency = 16;

/** Members of the owning store that this component reads; see CassandraPrimaryHistoryRuntimeHost. */
export type CassandraPrimaryReplicationOutboundHost = Pick<CassandraPrimaryHistoryRuntimeHost,
  'executions' | 'chasm' | 'namespaces' | 'schedules' | 'batchOperations' | 'activityMetadata'
  | 'workerDeployments' | 'workflowRules' | 'workflowVisibility' | 'localClusterName' | 'taskIds'
  | 'historyTasks' | 'callbackDeliveries' | 'replicationOutbox' | 'matchingTaskStartReader'
  | 'shardCoordinator' | 'connection' | 'historyShardCount' | 'listHistoryPage'
  | 'forEachWorkflowKeyForNamespace' | 'withWorkflowWriteLock' | 'withNamespaceWriteLock'
  | 'requiredOwnedShardRangeId'
>;

export class CassandraPrimaryReplicationOutbound {
  private replicationOutboxShardCursor = 0;
  private namespaceReplicationShardCursor = 0;

  constructor(private readonly host: CassandraPrimaryReplicationOutboundHost) {}

  private async buildWorkflowReplicationSnapshot(
    key: WorkflowKey,
    markerSequence: number,
  ): Promise<{ snapshot: Record<string, unknown>; snapshotSequence: number } | undefined> {
    const namespace = await this.host.namespaces.getNamespaceById(key.namespaceId);
    if (!namespace) return undefined;
    const shardId = workflowHistoryShardId(key.namespaceId, key.workflowId, this.host.historyShardCount);
    const execution = await this.host.executions.getWorkflowExecution({ ...key, shardId });
    if (!execution) {
      return {
        snapshot: {
          schemaVersion: 1,
          kind: 'workflow-expired',
          sourceClusterName: this.host.localClusterName,
          namespace,
          workflow: { namespace_id: key.namespaceId, workflow_id: key.workflowId, run_id: key.runId },
          events: [],
        },
        snapshotSequence: markerSequence,
      };
    }
    const workflow = decodeCassandraWorkflowRecord(execution);
    if (execution.databaseRecordVersion < 1n) throw new RangeError('Cassandra workflow database record version is invalid');

    const eventData: Uint8Array[] = [];
    let afterEventId = 0;
    for (;;) {
      const page = await this.host.listHistoryPage(key, afterEventId, 1_000);
      if (page.length === 0) break;
      eventData.push(...page);
      afterEventId = historyEventId(page[page.length - 1]!);
      if (page.length < 1_000) break;
    }
    if (eventData.length === 0) throw new Error('Cassandra workflow replication snapshot has no History events');

    const requestId = readCassandraWorkflowCreateRequestId(execution.executionState);
    const workflowRow = encodePortableReplicationRow({
      namespace_id: key.namespaceId,
      workflow_id: key.workflowId,
      run_id: key.runId,
      history_shard_id: shardId,
      workflow_type: workflow.workflowType,
      task_queue: workflow.taskQueue,
      sticky_task_queue: workflow.stickyTaskQueue,
      sticky_schedule_to_start_timeout_ms: workflow.stickyScheduleToStartTimeoutMs,
      priority_key: 3,
      fairness_key: '',
      fairness_weight: 1,
      request_id: requestId,
      status: workflow.status,
      // Transient tasks are requeued on the receiving cluster. Only committed events are replicated.
      next_event_id: workflow.transientWorkflowTask?.scheduledEventId ?? workflow.nextEventId,
      start_time: workflow.startTime,
      execution_time: workflow.executionTime ?? workflow.startTime,
      close_time: workflow.closeTime,
      history_size_bytes: workflow.historySizeBytes ?? 0,
      state_transition_count: workflow.stateTransitionCount ?? null,
      workflow_task_attempts_since_last_success: workflow.workflowTaskAttemptsSinceLastSuccess ?? 0,
      workflow_task_heartbeat_started_at: workflow.workflowTaskHeartbeatStartedAt ?? null,
      reported_problems_json: workflow.reportedProblems ?? [],
      versioning_revision_number: workflow.versioningRevisionNumber ?? 0,
      versioning_behavior: 0,
      versioning_transition_active: workflow.versioningTransitionActive ?? false,
      versioning_transition_target_json: workflow.versioningTransitionTarget ?? null,
      transient_workflow_task_json: null,
    });

    const taskRows = new Map<string, Record<string, unknown>>();
    for (const task of await this.host.historyTasks.getTasksForWorkflow(shardId, key)) {
      const lookup = task.lookup;
      const kind = lookup?.taskKind;
      if (!kind || kind === 'workflow-query' || kind === 'worker-command') continue;
      const scheduledEventId = lookup.scheduledEventId ?? 0;
      const attempt = lookup.attempt ?? 0;
      const row: Record<string, unknown> = {
        id: `cassandra-${shardId}-${task.taskId}`,
        temporal_task_id: task.taskId.toString(),
        namespace_id: key.namespaceId,
        poll_namespace_id: lookup.taskQueueNamespaceId ?? key.namespaceId,
        workflow_id: key.workflowId,
        run_id: key.runId,
        history_shard_id: shardId,
        task_kind: kind,
        task_queue: lookup.taskQueue ?? '',
        scheduled_event_id: scheduledEventId,
        available_at: task.visibilityTimeMs,
        state: 'queued',
        task_token: null,
        lease_owner: null,
        lease_until: null,
        attempt,
        started_event_id: null,
        start_request_id: '',
        transient_history_json: null,
        timeout_type: lookup.timeoutType ?? null,
        trigger_event_id: lookup.triggerEventId ?? null,
        trigger_attempt: lookup.triggerAttempt ?? null,
        query_id: lookup.queryId ?? null,
        callback_delivery_id: lookup.callbackDeliveryId ?? null,
        callback_delivery_attempt: lookup.callbackDeliveryAttempt ?? null,
        worker_command_task_token: lookup.workerCommandTaskToken ?? null,
        priority_key: 3,
        fairness_key: '',
        fairness_weight: 1,
        reset_attempt: Number(lookup.resetAttempt ?? false),
        versioning_revision_number: 0,
        created_at: task.visibilityTimeMs,
      };
      taskRows.set(`${kind}:${scheduledEventId}:${attempt}`, encodePortableReplicationRow(row));
    }

    const matchingSnapshots = await this.host.matchingTaskStartReader?.listWorkflowTaskSnapshots?.(key) ?? [];
    for (const task of matchingSnapshots) {
      if (task.state === 'deleted' || task.kind === 'workflow-query') continue;
      const scheduledEventId = task.scheduledEventId;
      const attempt = task.kind === 'workflow' && workflow.transientWorkflowTask?.scheduledEventId === scheduledEventId
        ? Math.max(0, workflow.transientWorkflowTask.attempt - 1) : task.attempt ?? 0;
      const row: Record<string, unknown> = {
        id: task.id,
        temporal_task_id: task.temporalTaskId ?? '1',
        namespace_id: task.namespaceId,
        poll_namespace_id: task.pollNamespaceId,
        workflow_id: task.workflowId,
        run_id: task.runId,
        history_shard_id: task.historyShardId ?? shardId,
        task_kind: task.kind,
        task_queue: task.taskQueue,
        scheduled_event_id: scheduledEventId,
        available_at: task.availableAt ?? task.createdAt,
        state: task.state === 'leased' ? 'queued' : task.state,
        task_token: null,
        lease_owner: null,
        lease_until: null,
        attempt,
        started_event_id: task.state === 'leased' ? null : task.startedEventId ?? null,
        start_request_id: '',
        transient_history_json: null,
        timeout_type: task.timeoutType ?? null,
        trigger_event_id: task.triggerEventId ?? null,
        trigger_attempt: task.triggerAttempt ?? null,
        query_id: task.queryId ?? null,
        callback_delivery_id: task.callbackDeliveryId ?? null,
        callback_delivery_attempt: task.callbackDeliveryAttempt ?? null,
        worker_command_task_token: task.workerCommandTaskToken ?? null,
        priority_key: task.priorityKey,
        fairness_key: task.fairnessKey,
        fairness_weight: task.fairnessWeight,
        reset_attempt: Number(task.resetAttempt ?? false),
        versioning_revision_number: task.versioningRevisionNumber ?? 0,
        created_at: task.createdAt,
      };
      taskRows.set(`${task.kind}:${scheduledEventId}:${attempt}`, encodePortableReplicationRow(row));
    }

    const [related, workflowRuleApplications] = await Promise.all([
      this.host.activityMetadata.listReplicationSidecarRows(key),
      this.host.workflowRules.listWorkflowRuleApplications(key),
    ]);
    const embeddedRuleIds = new Set<string>();
    for (const pause of related.activityPauseStates) {
      if (!Array.isArray(pause.applied_workflow_rule_applications)) continue;
      for (const application of pause.applied_workflow_rule_applications) {
        if (application && typeof application === 'object' && !Array.isArray(application)) {
          const ruleId = String((application as Record<string, unknown>).ruleId ?? '');
          if (ruleId.trim()) embeddedRuleIds.add(ruleId);
        }
      }
    }
    const activeEmbeddedRules = new Map<string, string | undefined>();
    const embeddedRuleIdList = [...embeddedRuleIds];
    for (let offset = 0; offset < embeddedRuleIdList.length; offset += workflowRuleReplicationReadConcurrency) {
      const activeRules = await Promise.all(embeddedRuleIdList
        .slice(offset, offset + workflowRuleReplicationReadConcurrency)
        .map(async ruleId => {
          const rule = await this.host.workflowRules.getWorkflowRule(key.namespaceId, ruleId);
          return [ruleId, rule?.generation] as const;
        }));
      for (const [ruleId, generation] of activeRules) activeEmbeddedRules.set(ruleId, generation);
    }
    const pauseStatesByScheduledEventId = new Map(related.activityPauseStates.map(pause => [
      Number(pause.scheduled_event_id), pause,
    ]));
    const workflowRuleApplicationSnapshots = new Map<string, (typeof workflowRuleApplications)[number]>();
    for (const application of workflowRuleApplications) {
      const pause = pauseStatesByScheduledEventId.get(application.scheduledEventId);
      if (!pause || Object.prototype.hasOwnProperty.call(pause, 'applied_workflow_rule_applications')) continue;
      workflowRuleApplicationSnapshots.set(`${application.ruleId}\u0000${application.scheduledEventId}`, application);
    }
    for (const pause of related.activityPauseStates) {
      const embeddedApplications = pause.applied_workflow_rule_applications;
      if (!Array.isArray(embeddedApplications)) continue;
      const scheduledEventId = Number(pause.scheduled_event_id);
      const appliedAt = Number(pause.updated_at);
      for (const application of embeddedApplications) {
        if (!application || typeof application !== 'object' || Array.isArray(application)) {
          throw new TypeError('Cassandra Activity pause contains an invalid Workflow Rule application');
        }
        const ruleId = String((application as Record<string, unknown>).ruleId ?? '');
        const generation = (application as Record<string, unknown>).generation;
        if (!ruleId.trim() || !Number.isSafeInteger(scheduledEventId) || scheduledEventId < 0 ||
          !Number.isSafeInteger(appliedAt) || appliedAt < 0) {
          throw new TypeError('Cassandra Activity pause contains an invalid Workflow Rule application');
        }
        const activeGeneration = activeEmbeddedRules.get(ruleId);
        if (!activeGeneration || generation !== undefined && generation !== activeGeneration) continue;
        const identity = `${ruleId}\u0000${scheduledEventId}`;
        if (!workflowRuleApplicationSnapshots.has(identity)) {
          workflowRuleApplicationSnapshots.set(identity, { ruleId, scheduledEventId, appliedAt });
        }
      }
    }
    const workflowRuleApplicationsToReplicate = [...workflowRuleApplicationSnapshots.values()]
      .sort((left, right) => compareStringsOrdinal(left.ruleId, right.ruleId) ||
        left.scheduledEventId - right.scheduledEventId);
    const activityExecutionStates: Array<Record<string, unknown>> = [];
    for (const mapKey of execution.maps.activities.values.keys()) {
      const scheduledEventId = Number(mapKey);
      if (!Number.isSafeInteger(scheduledEventId) || scheduledEventId < 1) continue;
      const state = getCassandraActivityExecutionState(execution.maps, key, scheduledEventId);
      if (!state) continue;
      activityExecutionStates.push(encodePortableReplicationRow({
        namespace_id: key.namespaceId,
        workflow_id: key.workflowId,
        run_id: key.runId,
        scheduled_event_id: scheduledEventId,
        state_json: state,
        updated_at: state.lastStartedTime ?? state.currentAttemptScheduledTime ?? 0,
      }));
    }
    const callbacks = await this.host.callbackDeliveries.listForWorkflow(shardId, key);
    const callbackDeliveries = callbacks.map(({ record }) => encodePortableReplicationRow({
      id: record.id,
      namespace_id: record.namespaceId,
      workflow_id: record.workflowId,
      run_id: record.runId,
      registration_event_id: record.registrationEventId,
      callback_index: record.callbackIndex,
      trigger_kind: record.trigger,
      update_id: record.updateId ?? null,
      callback_json: record.callback,
      state: record.state,
      attempt: record.attempt,
      registration_time: record.registrationTime,
      last_attempt_complete_time: record.lastAttemptCompleteTime ?? null,
      last_attempt_failure_json: record.lastAttemptFailure ?? null,
      next_attempt_schedule_time: record.nextAttemptScheduleTime ?? null,
      blocked_reason: record.blockedReason,
      request_id: record.requestId,
      trigger_event_id: record.triggerEventId ?? null,
      lease_owner: null,
      lease_until: null,
      created_at: record.registrationTime,
    }));
    let bufferedSequence = 0;
    const bufferedWorkflowEvents = execution.maps.bufferedEvents.flatMap(batch => {
      if (batch.encoding_type !== 'proto3') {
        throw new TypeError(`Cassandra buffered event encoding ${batch.encoding_type} is not supported`);
      }
      return temporal.api.history.v1.History.decode(batch.data).events.map(event => {
        bufferedSequence += 1;
        return encodePortableReplicationRow({
          namespace_id: key.namespaceId,
          workflow_id: key.workflowId,
          run_id: key.runId,
          sequence_id: bufferedSequence,
          event_data: temporal.api.history.v1.HistoryEvent.encode(event).finish(),
        });
      });
    });

    return {
      snapshotSequence: markerSequence,
      snapshot: {
        schemaVersion: 1,
        kind: 'workflow',
        sourceClusterName: this.host.localClusterName,
        namespace,
        workflow: workflowRow,
        ...(workflow.workflowTaskAttempt === undefined ? {} : { workflowTaskAttempt: workflow.workflowTaskAttempt }),
        events: eventData.map(data => encodePortableReplicationRow({
          event_id: historyEventId(data),
          event_data: Buffer.from(data),
        })),
        bufferedWorkflowEvents,
        tasks: [...taskRows.values()],
        activityHeartbeats: related.activityHeartbeats.map(encodePortableReplicationRow),
        activityPauseStates: related.activityPauseStates.map(pause => {
          const portable = { ...pause };
          delete portable.applied_workflow_rule_applications;
          return encodePortableReplicationRow(portable);
        }),
        activityExecutionStates,
        activityExecutionRequests: related.activityExecutionRequests.map(encodePortableReplicationRow),
        activityExecutionOptions: related.activityExecutionOptions.map(encodePortableReplicationRow),
        scheduledActivityOptions: related.scheduledActivityOptions.map(encodePortableReplicationRow),
        callbackDeliveries,
        workflowRuleApplications: workflowRuleApplicationsToReplicate.map(application => encodePortableReplicationRow({
          namespace_id: key.namespaceId,
          rule_id: application.ruleId,
          workflow_id: key.workflowId,
          run_id: key.runId,
          scheduled_event_id: application.scheduledEventId,
          applied_at: application.appliedAt,
        })),
        timeSkippingEnabled: workflowTimeSkippingState(eventData) === true,
      },
    };
  }

  async *streamNamespaceReplicationRows(
    query: string,
    parameters: readonly unknown[],
  ): AsyncGenerator<Record<string, unknown>> {
    let pageState: string | undefined;
    do {
      const page = await this.host.connection.execute(query, [...parameters], {
        fetchSize: 500,
        ...(pageState ? { pageState } : {}),
      });
      for (const row of page.rows) yield row as unknown as Record<string, unknown>;
      pageState = page.pageState || undefined;
    } while (pageState);
  }

  /**
   * Yields the partition keys of `table` (partitioned by `namespace_id` plus `otherKeys`) that
   * belong to one namespace. Uses SELECT DISTINCT over the complete partition key, which Cassandra
   * accepts without ALLOW FILTERING and which reads partition keys only; the namespace match is
   * applied client-side. Only namespace-wide maintenance (deletion, snapshots) uses this.
   */
  async *namespacePartitionKeys(
    table: 'ts_task_queue_configs_by_namespace' | 'ts_worker_configs_by_resource' |
      'ts_workflow_sticky_queues_by_namespace_bucket' | 'ts_worker_deployment_pollers_by_queue' |
      'ts_workflow_visibility_sort_by_attribute_bucket_v2',
    otherKeys: readonly string[],
    namespaceId: types.Uuid,
  ): AsyncGenerator<Record<string, unknown>> {
    const expected = namespaceId.toString();
    for await (const row of this.streamNamespaceReplicationRows(
      `SELECT DISTINCT namespace_id, ${otherKeys.join(', ')} FROM ${table}`, [],
    )) {
      if (String(row.namespace_id) !== expected) continue;
      if (otherKeys.some(key => row[key] === null || row[key] === undefined)) continue;
      yield row;
    }
  }

  async buildNamespaceReplicationSnapshot(
    namespaceId: string,
    markerSequence: number,
  ): Promise<{ snapshot: Record<string, unknown>; snapshotSequence: number } | undefined> {
    const namespace = await this.host.namespaces.getNamespaceById(namespaceId);
    if (!namespace) return undefined;
    const lifecycle = await this.host.namespaces.getNamespaceDeletionLifecycle(namespaceId);
    const restoreData = await this.host.namespaces.getNamespaceRestore(namespaceId);

    const customSearchAttributes = Object.entries(
      await this.host.workflowVisibility.listNamespaceCustomSearchAttributes(namespaceId),
    ).map(([attributeName, attributeType]) => ({
      namespace_id: namespaceId,
      attribute_name: attributeName,
      attribute_type: attributeType,
    })).map(encodePortableReplicationRow);

    const schedules: Array<Record<string, unknown>> = [];
    let afterScheduleId: string | undefined;
    for (;;) {
      const page = await this.host.schedules.listSchedulesAfter(namespaceId, 500, afterScheduleId);
      for (const schedule of page) schedules.push(encodePortableReplicationRow({
        namespace_id: schedule.namespaceId,
        schedule_id: schedule.scheduleId,
        schedule_data: schedule.scheduleData,
        info_data: schedule.infoData,
        memo_data: schedule.memoData,
        search_attributes_data: schedule.searchAttributesData,
        conflict_token: schedule.conflictToken,
        next_scheduled_time: schedule.nextScheduledTime,
        next_scheduled_action_time: schedule.nextScheduledActionTime,
        next_action_time: schedule.nextActionTime,
        buffered_time: schedule.bufferedTime,
        buffered_scheduled_time: schedule.bufferedScheduledTime,
        manual_actions_data: schedule.manualActionsData,
        action_count: schedule.actionCount,
        created_at: schedule.createdAt,
        updated_at: schedule.updatedAt,
      }));
      if (page.length < 500) break;
      afterScheduleId = page.at(-1)!.scheduleId;
    }

    const batchOperations: Array<Record<string, unknown>> = [];
    for (let offset = 0; ; offset += 500) {
      const page = await this.host.batchOperations.list(namespaceId, 500, offset);
      for (const operation of page) batchOperations.push(encodePortableReplicationRow({
        namespace_id: operation.namespaceId,
        job_id: operation.jobId,
        request_data: operation.requestData,
        executions_data: operation.executionsData,
        progress_data: operation.progressData,
        operation_type: operation.operationType,
        state: operation.state,
        start_time: operation.startTime,
        close_time: operation.closeTime,
        next_action_time: operation.nextActionTime,
        reason: operation.reason,
      }));
      if (page.length < 500) break;
    }

    const deployments: Array<Record<string, unknown>> = [];
    const deploymentVersions: Array<Record<string, unknown>> = [];
    let deploymentCursor: import('./store.js').WorkerDeploymentListCursor | undefined;
    for (;;) {
      const page = await this.host.workerDeployments.listWorkerDeploymentsPage(namespaceId, 500, deploymentCursor);
      for (const deployment of page.records) {
        deployments.push(encodePortableReplicationRow({
          namespace_id: deployment.namespaceId,
          deployment_name: deployment.name,
          info_data: deployment.infoData,
          conflict_version: deployment.conflictVersion,
          create_request_id: deployment.createRequestId,
          created_at: deployment.createdAt,
        }));
        for await (const version of this.host.workerDeployments.streamWorkerDeploymentVersions(
          namespaceId, deployment.name,
        )) {
          deploymentVersions.push(encodePortableReplicationRow({
            namespace_id: version.namespaceId,
            deployment_name: version.deploymentName,
            build_id: version.buildId,
            info_data: version.infoData,
            create_request_id: version.createRequestId,
            created_at: version.createdAt,
          }));
        }
      }
      if (!page.hasMore) break;
      if (!page.nextCursor) throw new Error('Worker Deployment page cursor is missing');
      deploymentCursor = page.nextCursor;
    }

    const taskQueueConfigs: Array<Record<string, unknown>> = [];
    const taskQueueConfigRows = async function* (
      runtime: CassandraPrimaryReplicationOutbound,
    ): AsyncGenerator<Record<string, unknown>> {
      const ns = types.Uuid.fromString(namespaceId);
      for await (const partition of runtime.namespacePartitionKeys('ts_task_queue_configs_by_namespace', ['task_queue'], ns)) {
        yield* runtime.streamNamespaceReplicationRows(`SELECT task_queue, task_queue_type, config_data, updated_at
          FROM ts_task_queue_configs_by_namespace WHERE namespace_id = ? AND task_queue = ?`, [ns, partition.task_queue]);
      }
    };
    for await (const row of taskQueueConfigRows(this)) {
      if (typeof row.task_queue !== 'string' || !(row.config_data instanceof Uint8Array)) {
        throw new TypeError('Cassandra task queue config snapshot row is invalid');
      }
      let config: unknown;
      try {
        config = JSON.parse(Buffer.from(row.config_data).toString('utf8')) as unknown;
      } catch (error) {
        throw new TypeError('Cassandra task queue config snapshot JSON is invalid', { cause: error });
      }
      taskQueueConfigs.push(encodePortableReplicationRow({
        namespace_id: namespaceId,
        task_queue: row.task_queue,
        task_queue_type: row.task_queue_type,
        config_json: config,
        updated_at: row.updated_at,
      }));
    }

    const workerConfigs: Array<Record<string, unknown>> = [];
    const workerConfigRows = async function* (
      runtime: CassandraPrimaryReplicationOutbound,
    ): AsyncGenerator<Record<string, unknown>> {
      const ns = types.Uuid.fromString(namespaceId);
      for await (const partition of runtime.namespacePartitionKeys('ts_worker_configs_by_resource', ['resource_id'], ns)) {
        yield* runtime.streamNamespaceReplicationRows(`SELECT resource_id, worker_instance_key, config_json, updated_at
          FROM ts_worker_configs_by_resource WHERE namespace_id = ? AND resource_id = ?`, [ns, partition.resource_id]);
      }
    };
    for await (const row of workerConfigRows(this)) {
      if (typeof row.resource_id !== 'string' || typeof row.worker_instance_key !== 'string' ||
        typeof row.config_json !== 'string') {
        throw new TypeError('Cassandra worker config snapshot row is invalid');
      }
      let config: unknown;
      try {
        config = JSON.parse(row.config_json) as unknown;
      } catch (error) {
        throw new TypeError('Cassandra worker config snapshot JSON is invalid', { cause: error });
      }
      workerConfigs.push(encodePortableReplicationRow({
        namespace_id: namespaceId,
        resource_id: row.resource_id,
        worker_instance_key: row.worker_instance_key,
        config_json: config,
        updated_at: row.updated_at,
      }));
    }

    const workerBuildIdCompatibility: Array<Record<string, unknown>> = [];
    const workerVersioningRules: Array<Record<string, unknown>> = [];
    for await (const row of this.streamNamespaceReplicationRows(`SELECT task_queue, sets_json,
        compatibility_updated_at, assignment_rules_json, compatible_redirect_rules_json, conflict_version, updated_at
      FROM ts_worker_versioning_by_queue WHERE namespace_id = ?`, [types.Uuid.fromString(namespaceId)])) {
      if (typeof row.task_queue !== 'string') throw new TypeError('Cassandra worker versioning snapshot key is invalid');
      const parseJson = (value: unknown, field: string): unknown => {
        if (typeof value !== 'string') throw new TypeError(`Cassandra worker versioning ${field} is invalid`);
        try {
          return JSON.parse(value) as unknown;
        } catch (error) {
          throw new TypeError(`Cassandra worker versioning ${field} is invalid JSON`, { cause: error });
        }
      };
      workerBuildIdCompatibility.push(encodePortableReplicationRow({
        namespace_id: namespaceId,
        task_queue: row.task_queue,
        sets_json: parseJson(row.sets_json, 'compatibility sets'),
        updated_at: row.compatibility_updated_at ?? row.updated_at,
      }));
      workerVersioningRules.push(encodePortableReplicationRow({
        namespace_id: namespaceId,
        task_queue: row.task_queue,
        assignment_rules_json: parseJson(row.assignment_rules_json, 'assignment rules'),
        compatible_redirect_rules_json: parseJson(row.compatible_redirect_rules_json, 'redirect rules'),
        conflict_version: row.conflict_version,
        updated_at: row.updated_at,
      }));
    }

    const workflowRules: Array<Record<string, unknown>> = [];
    for (let offset = 0; ; offset += 500) {
      const page = await this.host.workflowRules.listWorkflowRules(namespaceId, 500, offset);
      for (const rule of page) workflowRules.push(encodePortableReplicationRow({
        namespace_id: rule.namespaceId,
        rule_id: rule.ruleId,
        rule_data: rule.ruleData,
        create_request_id: rule.createRequestId,
        scan_job_id: rule.scanJobId,
        created_at: rule.createdAt,
        expiration_time: rule.expirationTime,
      }));
      if (page.length < 500) break;
    }

    return {
      snapshotSequence: markerSequence,
      snapshot: {
        schemaVersion: 1,
        kind: 'namespace',
        sourceClusterName: this.host.localClusterName,
        namespace,
        namespaceResources: {
          customSearchAttributes,
          clusterSearchAttributes: await this.host.workflowVisibility.listClusterCustomSearchAttributes(),
          chasmExecutions: encodeChasmNamespaceReplicationSnapshot(
            await this.host.chasm.listNamespaceReplicationSnapshot(namespaceId),
          ),
          schedules,
          batchOperations,
          workerDeployments: deployments,
          workerDeploymentVersions: deploymentVersions,
          taskQueueConfigs,
          workerConfigs,
          workerBuildIdCompatibility,
          workerVersioningRules,
          workflowRules,
        },
        namespaceLifecycle: encodePortableReplicationRow({
          namespace_id: namespaceId,
          delete_after: lifecycle?.deleteAfter ?? null,
          delete_delay_ms: lifecycle?.deleteDelayMs ?? 0,
          resources_deleted: lifecycle?.resourcesDeleted ?? false,
          restore_data_json: restoreData ?? null,
        }),
      },
    };
  }

  async workflowReplicationOutboxStatements(
    key: WorkflowKey,
    shardId: number,
    rangeId: bigint,
    databaseRecordVersion: bigint,
  ): Promise<CassandraStatement[]> {
    const namespace = await this.host.namespaces.getNamespaceById(key.namespaceId);
    if (!namespace?.isGlobalNamespace || namespace.replicationConfig.activeClusterName !== this.host.localClusterName) {
      return [];
    }
    if (databaseRecordVersion < 1n) throw new RangeError('Cassandra workflow database record version is invalid');
    const peers = [...new Set(namespace.replicationConfig.clusters
      .map(cluster => cluster.clusterName)
      .filter(clusterName => clusterName !== this.host.localClusterName))];
    const statements: CassandraStatement[] = [];
    for (const peerClusterName of peers) {
      const taskId = await this.host.taskIds.allocate(shardId, rangeId);
      const snapshotSequence = Number(taskId);
      if (!Number.isSafeInteger(snapshotSequence) || snapshotSequence < 1) {
        throw new RangeError('Cassandra replication task ID exceeds the supported snapshot sequence range');
      }
      statements.push(this.host.replicationOutbox.insertStatement(shardId, taskId, {
        peerClusterName,
        namespaceId: key.namespaceId,
        workflowId: key.workflowId,
        runId: key.runId,
        revision: snapshotSequence,
        snapshotSequence,
        snapshot: { schemaVersion: 0, kind: 'workflow-marker' },
      }));
    }
    return statements;
  }

  async chasmReplicationMarkerStatements(
    key: ChasmExecutionKey,
    shardId: number,
    rangeId: bigint,
  ): Promise<CassandraStatement[]> {
    const namespace = await this.host.namespaces.getNamespaceById(key.namespaceId);
    if (!namespace?.isGlobalNamespace || namespace.replicationConfig.activeClusterName !== this.host.localClusterName) {
      return [];
    }
    const peers = [...new Set(namespace.replicationConfig.clusters
      .map(cluster => cluster.clusterName)
      .filter(clusterName => clusterName !== this.host.localClusterName))];
    if (peers.length === 0) return [];
    const snapshotSequence = await this.host.namespaces.allocateReplicationSequence(key.namespaceId);
    const statements: CassandraStatement[] = [];
    for (const peerClusterName of peers) {
      const taskId = await this.host.taskIds.allocate(shardId, rangeId);
      statements.push(this.host.replicationOutbox.insertStatement(shardId, taskId, {
        peerClusterName,
        namespaceId: key.namespaceId,
        workflowId: key.businessId,
        runId: '00000000-0000-0000-0000-000000000001',
        revision: snapshotSequence,
        snapshotSequence,
        snapshot: { schemaVersion: 0, kind: 'chasm-marker', archetypeId: key.archetypeId },
      }));
    }
    return statements;
  }

  private async buildChasmReplicationSnapshot(
    namespaceId: string,
    businessId: string,
    archetypeId: number,
    markerSequence: number,
  ): Promise<{ snapshot: Record<string, unknown>; snapshotSequence: number } | undefined> {
    const namespace = await this.host.namespaces.getNamespaceById(namespaceId);
    if (!namespace) return undefined;
    const chasmExecutions = await this.host.chasm.buildReplicationSnapshot(namespaceId, businessId, archetypeId);
    return {
      snapshotSequence: markerSequence,
      snapshot: {
        schemaVersion: 1,
        kind: 'chasm',
        sourceClusterName: this.host.localClusterName,
        namespace,
        businessId,
        archetypeId,
        chasmExecutions: encodeChasmNamespaceReplicationSnapshot(chasmExecutions),
      },
    };
  }

  async enqueueNamespaceReplicationMarker(namespaceId: string, allowFailoverUpdate = false): Promise<void> {
    const namespace = await this.host.namespaces.getNamespaceById(namespaceId);
    if (!namespace?.isGlobalNamespace || namespace.replicationConfig.activeClusterName !== this.host.localClusterName &&
      !allowFailoverUpdate) return;
    const peers = [...new Set(namespace.replicationConfig.clusters
      .map(cluster => cluster.clusterName)
      .filter(clusterName => clusterName !== this.host.localClusterName))];
    if (peers.length === 0) return;
    const ownedShards = await this.host.shardCoordinator.ownedShardIds();
    if (ownedShards.length === 0) throw new Error('Cassandra namespace replication requires an owned History shard');
    const index = this.namespaceReplicationShardCursor % ownedShards.length;
    this.namespaceReplicationShardCursor = (index + 1) % ownedShards.length;
    const shardId = ownedShards[index]!;
    const rangeId = await this.host.requiredOwnedShardRangeId(shardId);
    const snapshotSequence = await this.host.namespaces.allocateReplicationSequence(namespaceId);
    const statements: CassandraStatement[] = [];
    for (const peerClusterName of peers) {
      const taskId = await this.host.taskIds.allocate(shardId, rangeId);
      statements.push(this.host.replicationOutbox.insertStatement(shardId, taskId, {
        peerClusterName,
        namespaceId,
        workflowId: '__namespace__',
        runId: '00000000-0000-0000-0000-000000000000',
        revision: snapshotSequence,
        snapshotSequence,
        snapshot: { schemaVersion: 0, kind: 'namespace-marker', allowFailoverUpdate },
      }));
    }
    const committed = await commitCassandraHistoryShardBatch(this.host.connection, shardId, rangeId, statements);
    if (!committed) throw new HistoryShardOwnershipLostError(shardId);
  }

  async enqueueNamespaceWorkflowMarkers(namespaceId: string): Promise<void> {
    const ownedShards = new Set(await this.host.shardCoordinator.ownedShardIds());
    await this.host.forEachWorkflowKeyForNamespace(namespaceId, async key => {
      const shardId = workflowHistoryShardId(key.namespaceId, key.workflowId, this.host.historyShardCount);
      if (!ownedShards.has(shardId)) return;
      const rangeId = await this.host.shardCoordinator.ownedShardRangeId(shardId);
      if (rangeId === undefined) return;
      const execution = await this.host.executions.getWorkflowExecution({ ...key, shardId });
      if (!execution) return;
      const statements = await this.workflowReplicationOutboxStatements(
        key, shardId, rangeId, execution.databaseRecordVersion,
      );
      if (statements.length === 0) return;
      const committed = await commitCassandraHistoryShardBatch(this.host.connection, shardId, rangeId, statements);
      if (!committed) throw new HistoryShardOwnershipLostError(shardId);
    });
  }

  async workflowReplicationMarkerStatements(
    key: WorkflowKey,
    shardId: number,
    rangeId: bigint,
    databaseRecordVersion?: bigint,
  ): Promise<CassandraStatement[]> {
    const version = databaseRecordVersion ?? (await this.host.executions.getWorkflowExecution({ ...key, shardId }))
      ?.databaseRecordVersion;
    if (version === undefined) return [];
    return this.workflowReplicationOutboxStatements(key, shardId, rangeId, version);
  }

  async queueTaskQueueUserDataReplication(
    namespaceId: string,
    taskQueue: string,
    sourceVersion: number,
    dataBase64: string,
  ): Promise<TaskQueueUserDataReplicationResult> {
    if (!namespaceId.trim() || !taskQueue.trim() || !Number.isSafeInteger(sourceVersion) || sourceVersion < 1 ||
      typeof dataBase64 !== 'string' || Buffer.from(dataBase64, 'base64').toString('base64') !== dataBase64) {
      throw new TypeError('Cassandra task queue user data replication input is invalid');
    }
    const key = taskQueueUserDataWorkflowKey(namespaceId, taskQueue);
    return this.host.withWorkflowWriteLock(key, async () => {
      const namespace = await this.host.namespaces.getNamespaceById(namespaceId);
      if (!namespace) return 'ignored';
      if (!namespace.isGlobalNamespace) return 'ignored';
      if (namespace.replicationConfig.activeClusterName !== this.host.localClusterName) return 'deferred';
      if (!namespace.replicationConfig.clusters.some(cluster => cluster.clusterName === this.host.localClusterName)) {
        throw new Error('Active cluster is not a member of the global namespace');
      }
      await this.host.namespaces.assertNamespaceCanProgress(namespaceId);
      const shardId = workflowHistoryShardId(namespaceId, key.workflowId, this.host.historyShardCount);
      const rangeId = await this.host.requiredOwnedShardRangeId(shardId);
      const current = await this.host.replicationOutbox.getTaskQueueUserDataSourceVersion(shardId, namespaceId, taskQueue);
      if (sourceVersion <= (current?.sourceVersion ?? 0)) return 'stale';
      const snapshot = {
        schemaVersion: 1,
        kind: 'task-queue-user-data',
        sourceClusterName: this.host.localClusterName,
        namespace,
        taskQueue,
        userDataBase64: dataBase64,
      };
      const statements: CassandraStatement[] = [this.host.replicationOutbox.taskQueueUserDataSourceStatement(
        shardId, namespaceId, taskQueue, sourceVersion, current?.payload,
      )];
      for (const cluster of namespace.replicationConfig.clusters) {
        if (cluster.clusterName === this.host.localClusterName) continue;
        const taskId = await this.host.taskIds.allocate(shardId, rangeId);
        const snapshotSequence = Number(taskId);
        if (!Number.isSafeInteger(snapshotSequence) || snapshotSequence < 1) {
          throw new RangeError('Cassandra task queue replication sequence exceeds the safe integer range');
        }
        statements.push(this.host.replicationOutbox.insertStatement(shardId, taskId, {
          peerClusterName: cluster.clusterName,
          namespaceId,
          // Outbox identities are never empty on Cassandra: like '__namespace__' for namespace snapshots, the task
          // queue's sentinel workflow ID (the key this write is locked and sharded by) stands in for ''.
          workflowId: key.workflowId,
          runId: taskQueue,
          revision: snapshotSequence,
          snapshotSequence,
          snapshot,
        }));
      }
      const committed = await commitCassandraHistoryShardBatch(this.host.connection, shardId, rangeId, statements);
      return committed ? 'queued' : 'deferred';
    });
  }

  async claimInboundTaskQueueUserDataReplicationOutbox(
    now: number,
    leaseMs: number,
    limit: number,
  ): Promise<InboundTaskQueueUserDataReplicationOutboxRecord[]> {
    if (!Number.isSafeInteger(now) || now < 0 || !Number.isSafeInteger(leaseMs) || leaseMs < 1 ||
      !Number.isSafeInteger(limit) || limit < 1) {
      throw new RangeError('Cassandra inbound task queue user data claim options are invalid');
    }
    const leaseUntil = now + leaseMs;
    if (!Number.isSafeInteger(leaseUntil)) throw new RangeError('Cassandra task queue user data lease expiration is invalid');
    const claimed: InboundTaskQueueUserDataReplicationOutboxRecord[] = [];
    const shardIds = await this.host.shardCoordinator.ownedShardIds();
    for (const shardId of shardIds) {
      if (claimed.length >= Math.min(500, limit)) break;
      const rangeId = await this.host.requiredOwnedShardRangeId(shardId);
      const items = await this.host.replicationOutbox.listInboundTaskQueueUserData(
        shardId, now, Math.min(500, limit) - claimed.length,
      );
      for (const item of items) {
        const applied = await commitCassandraHistoryShardBatch(this.host.connection, shardId, rangeId, [
          this.host.replicationOutbox.inboundTaskQueueUserDataLeaseStatement(shardId, item, leaseUntil),
        ]);
        if (!applied) continue;
        claimed.push({
          namespaceId: item.namespaceId,
          taskQueue: item.taskQueue,
          revision: item.revision,
          dataBase64: item.dataBase64,
          attempts: item.attempts,
          leaseUntil,
        });
        if (claimed.length >= Math.min(500, limit)) break;
      }
    }
    return claimed;
  }

  async completeInboundTaskQueueUserDataReplicationOutbox(
    namespaceId: string,
    taskQueue: string,
    revision: number,
    leaseUntil: number,
  ): Promise<boolean> {
    const key = taskQueueUserDataWorkflowKey(namespaceId, taskQueue);
    const shardId = workflowHistoryShardId(namespaceId, key.workflowId, this.host.historyShardCount);
    const rangeId = await this.host.requiredOwnedShardRangeId(shardId);
    const item = await this.host.replicationOutbox.getInboundTaskQueueUserData(shardId, namespaceId, taskQueue);
    if (!item || item.revision !== revision || item.leaseUntil !== leaseUntil) return false;
    return commitCassandraHistoryShardBatch(this.host.connection, shardId, rangeId, [
      this.host.replicationOutbox.inboundTaskQueueUserDataCompleteStatement(shardId, item),
    ]);
  }

  async retryInboundTaskQueueUserDataReplicationOutbox(
    namespaceId: string,
    taskQueue: string,
    revision: number,
    leaseUntil: number,
    availableAt: number,
    error: string,
  ): Promise<boolean> {
    const key = taskQueueUserDataWorkflowKey(namespaceId, taskQueue);
    const shardId = workflowHistoryShardId(namespaceId, key.workflowId, this.host.historyShardCount);
    const rangeId = await this.host.requiredOwnedShardRangeId(shardId);
    const item = await this.host.replicationOutbox.getInboundTaskQueueUserData(shardId, namespaceId, taskQueue);
    if (!item || item.revision !== revision || item.leaseUntil !== leaseUntil) return false;
    return commitCassandraHistoryShardBatch(this.host.connection, shardId, rangeId, [
      this.host.replicationOutbox.inboundTaskQueueUserDataRetryStatement(shardId, item, availableAt, error),
    ]);
  }

  async claimReplicationOutboxWithDiagnostics(now: number, leaseMs: number): Promise<ReplicationOutboxClaimResult> {
    if (!Number.isSafeInteger(now) || now < 0 || !Number.isSafeInteger(leaseMs) || leaseMs < 1) {
      throw new RangeError('Cassandra replication outbox claim time and lease are invalid');
    }
    const ownedShards = await this.host.shardCoordinator.ownedShardIds();
    if (ownedShards.length === 0) return { failures: 0 };
    const firstShard = this.replicationOutboxShardCursor % ownedShards.length;
    this.replicationOutboxShardCursor = (firstShard + 1) % ownedShards.length;
    let failures = 0;
    for (let offset = 0; offset < ownedShards.length; offset += 1) {
      const shardId = ownedShards[(firstShard + offset) % ownedShards.length]!;
      const rangeId = await this.host.requiredOwnedShardRangeId(shardId);
      const claim = await this.host.replicationOutbox.claim(shardId, rangeId, now, leaseMs);
      failures += claim.failures;
      const item = claim.item;
      if (!item) continue;
      let marker: unknown;
      try {
        marker = JSON.parse(item.snapshotJson) as unknown;
      } catch (error) {
        await this.retryReplicationOutbox(item.id, item.revision, item.leaseUntil, now + 5_000, String(error));
        throw error;
      }
      const markerRecord = marker && typeof marker === 'object' && !Array.isArray(marker)
        ? marker as Record<string, unknown> : undefined;
      const failoverNamespaceMarker = markerRecord?.kind === 'namespace-marker' &&
        markerRecord.allowFailoverUpdate === true;
      const namespace = await this.host.namespaces.getNamespaceById(item.namespaceId);
      const peerIsCurrent = namespace?.isGlobalNamespace === true &&
        (namespace.replicationConfig.activeClusterName === this.host.localClusterName || failoverNamespaceMarker) &&
        namespace.replicationConfig.clusters.some(cluster => cluster.clusterName === item.peerClusterName);
      if (!peerIsCurrent) {
        await this.completeReplicationOutbox(item.id, item.revision, item.leaseUntil);
        continue;
      }
      if (markerRecord?.kind === 'workflow-marker') {
        try {
          const built = await this.buildWorkflowReplicationSnapshot({
            namespaceId: item.namespaceId,
            workflowId: item.workflowId,
            runId: item.runId,
          }, item.snapshotSequence);
          if (!built) {
            await this.retryReplicationOutbox(item.id, item.revision, item.leaseUntil, now + 5_000,
              'The replicated workflow namespace is not available');
            return { failures: failures + 1 };
          }
          item.snapshotJson = JSON.stringify(built.snapshot);
          item.snapshotSequence = built.snapshotSequence;
        } catch (error) {
          await this.retryReplicationOutbox(item.id, item.revision, item.leaseUntil, now + 5_000, String(error));
          throw error;
        }
      } else if (markerRecord?.kind === 'namespace-marker') {
        try {
          const built = await this.host.withNamespaceWriteLock(item.namespaceId, () =>
            this.buildNamespaceReplicationSnapshot(item.namespaceId, item.snapshotSequence));
          if (!built) {
            await this.retryReplicationOutbox(item.id, item.revision, item.leaseUntil, now + 5_000,
              'The replicated namespace is not available');
            return { failures: failures + 1 };
          }
          item.snapshotJson = JSON.stringify(built.snapshot);
          item.snapshotSequence = built.snapshotSequence;
        } catch (error) {
          await this.retryReplicationOutbox(item.id, item.revision, item.leaseUntil, now + 5_000, String(error));
          throw error;
        }
      } else if (markerRecord?.kind === 'chasm-marker') {
        try {
          const archetypeId = replicationNumber(markerRecord.archetypeId, 'CHASM marker archetype ID', 1);
          const built = await this.buildChasmReplicationSnapshot(
            item.namespaceId,
            item.workflowId,
            archetypeId,
            item.snapshotSequence,
          );
          if (!built) {
            await this.retryReplicationOutbox(item.id, item.revision, item.leaseUntil, now + 5_000,
              'The replicated CHASM namespace is not available');
            return { failures: failures + 1 };
          }
          item.snapshotJson = JSON.stringify(built.snapshot);
          item.snapshotSequence = built.snapshotSequence;
        } catch (error) {
          await this.retryReplicationOutbox(item.id, item.revision, item.leaseUntil, now + 5_000, String(error));
          throw error;
        }
      }
      return { item, failures };
    }
    return { failures };
  }

  async claimReplicationOutbox(now: number, leaseMs: number): Promise<ReplicationOutboxRecord | undefined> {
    return (await this.claimReplicationOutboxWithDiagnostics(now, leaseMs)).item;
  }

  completeReplicationOutbox(id: number, revision: number, leaseUntil: number): Promise<boolean> {
    return this.host.replicationOutbox.complete(
      id, revision, leaseUntil, shardId => this.host.requiredOwnedShardRangeId(shardId),
    );
  }

  retryReplicationOutbox(
    id: number,
    revision: number,
    leaseUntil: number,
    availableAt: number,
    error: string,
  ): Promise<boolean> {
    return this.host.replicationOutbox.retry(
      id,
      revision,
      leaseUntil,
      availableAt,
      error,
      shardId => this.host.requiredOwnedShardRangeId(shardId),
    );
  }
}
