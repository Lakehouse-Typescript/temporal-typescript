/**
 * Inbound multi-cluster replication: applying namespace resources, workflow and CHASM snapshots
 * received from other clusters, and deleting replicated workflows.
 *
 * Invariants: workflow snapshots are applied under withWorkflowWriteLock with the shard range
 * fence. A snapshot whose failover version is not on the active cluster's lane is rejected
 * (validateReplicationFailoverLane), and the per-execution receipt written with each applied
 * snapshot makes older snapshots return 'stale'.
 */
import { randomUUID } from 'node:crypto';
import { types } from 'cassandra-driver';
import { forEachConcurrent } from '../async-concurrency.js';
import { cassandraInt64, type CassandraStatement } from './cassandra.js';
import type { CassandraHistoryTaskInput } from './cassandra-history-tasks.js';
import type { CassandraReplicationSnapshotReceipt } from './cassandra-history-replication-outbox.js';
import { commitCassandraHistoryShardBatch } from './cassandra-history-shards.js';
import { workflowRuleExpirationBucket } from './cassandra-workflow-rules.js';
import { scheduleIsPaused } from './schedule-query.js';
import { decodeChasmNamespaceReplicationSnapshot } from './chasm-replication.js';
import type { CassandraWorkflowExecutionKey } from './cassandra-workflows.js';
import {
  encodeCassandraWorkflowRecord,
  setCassandraActivityExecutionState,
  type CassandraDecodedWorkflowRecord,
} from './cassandra-workflow-record-codec.js';
import type { ActivityHeartbeatRecord, WorkerVersioningRulesRecord } from './store.js';
import { NamespaceFailoverPendingError } from '../domain.js';
import type {
  NamespaceRecord,
  WorkflowKey,
  ChasmNamespaceReplicationSnapshot,
  ChasmExecutionReplicationSnapshot,
  WorkflowStatus,
  ActivityExecutionStateRecord,
  ActivityPauseRecord,
  CallbackTriggerKind,
  CallbackDeliveryRecord,
  TaskKind,
  NewTask,
  WorkflowRuleRecord,
} from '../domain.js';
import { workflowHistoryShardId } from '../history/history-shards.js';
import { compareStringsOrdinal } from '../string-order.js';
import { workflowUpdateAdmissionsFromHistory } from './workflow-update-admissions.js';
import { temporal } from '../temporal-proto.js';
import {
  validateReplicatedClusterSearchAttributes,
  validateReplicatedCustomSearchAttributeRow,
} from './sql-replication-rows.js';
import { encodeCassandraWorkflowStartTask } from './cassandra-history-task-codec.js';
import {
  replicationNumber,
  taskQueueUserDataWorkflowKey,
  workflowTimeSkippingIndexStatement,
  workflowTimeSkippingState,
  archivedWorkflowDeleteStatements,
} from './cassandra-primary-history-helpers.js';
import type { CassandraPrimaryHistoryRuntimeHost } from './cassandra-primary-history-runtime-host.js';

const replicationReadConcurrency = 16;

export function replicationRecord(value: unknown, field: string): Record<string, unknown> {
  if (!value || typeof value !== 'object' || Array.isArray(value)) {
    throw new TypeError(`Replication snapshot ${field} must be an object`);
  }
  return value as Record<string, unknown>;
}

export function isReplicationRecord(value: unknown): value is Record<string, unknown> {
  return value !== null && typeof value === 'object' && !Array.isArray(value);
}

export function decodePortableReplicationRow(value: unknown, field: string): Record<string, unknown> {
  const row = replicationRecord(value, field);
  return Object.fromEntries(Object.entries(row).map(([key, entry]) => {
    if (entry && typeof entry === 'object' && !Array.isArray(entry) &&
      typeof (entry as Record<string, unknown>).__temporalBase64 === 'string') {
      const encoded = String((entry as Record<string, unknown>).__temporalBase64);
      const bytes = Buffer.from(encoded, 'base64');
      if (bytes.toString('base64') !== encoded) throw new TypeError(`Replication snapshot ${field}.${key} is not canonical base64`);
      return [key, bytes];
    }
    return [key, entry];
  }));
}

export function replicationJson(value: unknown, field: string): unknown {
  if (typeof value !== 'string') return value;
  try {
    return JSON.parse(value) as unknown;
  } catch (error) {
    throw new TypeError(`Replication snapshot ${field} is invalid JSON`, { cause: error });
  }
}

export function decodeReplicationNamespace(value: unknown): NamespaceRecord {
  const row = replicationRecord(value, 'namespace');
  const config = replicationRecord(row.replicationConfig, 'namespace.replicationConfig');
  if (typeof row.id !== 'string' || !row.id || typeof row.name !== 'string' || !row.name ||
    typeof config.activeClusterName !== 'string' || !Array.isArray(config.clusters)) {
    throw new TypeError('Replication snapshot namespace identity or configuration is incomplete');
  }
  const clusters = config.clusters.map((item, index) => {
    const cluster = replicationRecord(item, `namespace.replicationConfig.clusters[${index}]`);
    if (typeof cluster.clusterName !== 'string' || !cluster.clusterName.trim()) {
      throw new TypeError(`Replication snapshot namespace cluster ${index} is invalid`);
    }
    return { clusterName: cluster.clusterName.trim() };
  });
  const failoverHistory = Array.isArray(row.failoverHistory) ? row.failoverHistory.map((item, index) => {
    const status = replicationRecord(item, `namespace.failoverHistory[${index}]`);
    return {
      failoverVersion: replicationNumber(status.failoverVersion, `namespace.failoverHistory[${index}].failoverVersion`, 1),
      failoverTime: replicationNumber(status.failoverTime, `namespace.failoverHistory[${index}].failoverTime`),
    };
  }) : [];
  const data = row.data && typeof row.data === 'object' && !Array.isArray(row.data)
    ? Object.fromEntries(Object.entries(row.data as Record<string, unknown>).map(([key, item]) => [key, String(item)]))
    : {};
  const badBinaries = replicationRecord(row.badBinaries ?? {}, 'namespace.badBinaries');
  const retentionSeconds = Number(row.retentionSeconds);
  if (!Number.isFinite(retentionSeconds) || retentionSeconds <= 0) {
    throw new RangeError('Replication snapshot namespace retention is invalid');
  }
  return {
    id: row.id,
    name: row.name,
    description: String(row.description ?? ''),
    ownerEmail: String(row.ownerEmail ?? ''),
    retentionSeconds,
    configVersion: replicationNumber(row.configVersion, 'namespace.configVersion', 1),
    state: replicationNumber(row.state, 'namespace.state', 1),
    createdAt: replicationNumber(row.createdAt, 'namespace.createdAt'),
    data,
    badBinaries: Object.fromEntries(Object.entries(badBinaries).map(([checksum, value]) => {
      const info = replicationRecord(value, `namespace.badBinaries.${checksum}`);
      return [checksum, {
        reason: String(info.reason ?? ''),
        operator: String(info.operator ?? ''),
        createTime: info.createTime === undefined || info.createTime === null
          ? null : replicationNumber(info.createTime, `namespace.badBinaries.${checksum}.createTime`),
      }];
    })),
    replicationConfig: { activeClusterName: config.activeClusterName, clusters },
    failoverVersion: replicationNumber(row.failoverVersion, 'namespace.failoverVersion', 1),
    failoverHistory,
    isGlobalNamespace: row.isGlobalNamespace === true,
    historyArchivalState: replicationNumber(row.historyArchivalState ?? 0, 'namespace.historyArchivalState'),
    historyArchivalUri: String(row.historyArchivalUri ?? ''),
    visibilityArchivalState: replicationNumber(row.visibilityArchivalState ?? 0, 'namespace.visibilityArchivalState'),
    visibilityArchivalUri: String(row.visibilityArchivalUri ?? ''),
  };
}

/** Concurrent single-statement writes used when applying a replicated namespace snapshot. */
export const namespaceReplicationWriteConcurrency = 16;

/** Members of the owning store that this component reads; see CassandraPrimaryHistoryRuntimeHost. */
export type CassandraPrimaryReplicationInboundHost = Pick<CassandraPrimaryHistoryRuntimeHost,
  'executions' | 'chasm' | 'namespaces' | 'activityMetadata' | 'workerVersioning' | 'workflowRules'
  | 'workflowVisibility' | 'localClusterName' | 'initialFailoverVersion' | 'failoverVersionIncrement'
  | 'taskIds' | 'historyTasks' | 'historyTaskLeases' | 'callbackDeliveries' | 'replicationOutbox'
  | 'workflowHistoryChanges' | 'workflowStateChanges' | 'connection' | 'historyShardCount' | 'workflowUpdateAdmissionInsertStatement'
  | 'writeWorkflowUpdateAdmissionStatements' | 'deleteWorkflowUpdateAdmissionsAfterCommit'
  | 'deleteReportedProblemsStatement' | 'getArchivedWorkflowPayload' | 'removeArchivedWorkflowSortIndex'
  | 'removeArchivedWorkflowKeyIndex' | 'listRemoteClusters' | 'streamNamespaceReplicationRows'
  | 'namespacePartitionKeys' | 'namespaceFailoverFences' | 'enqueueNamespaceReplicationMarker' | 'enqueueNamespaceWorkflowMarkers'
  | 'withNamespaceWriteLock' | 'withWorkflowWriteLock' | 'requiredOwnedShardRangeId'
  | 'withNamespaceFailoverFence'
>;

export class CassandraPrimaryReplicationInbound {
  constructor(private readonly host: CassandraPrimaryReplicationInboundHost) {}

  async applyNamespaceReplicationResources(namespaceId: string, value: unknown): Promise<void> {
    const resourceObject = replicationRecord(value, 'namespaceResources');
    const resourceSpecs = [
      ['customSearchAttributes', ['namespace_id', 'attribute_name']],
      ['schedules', ['namespace_id', 'schedule_id']],
      ['batchOperations', ['namespace_id', 'job_id']],
      ['workerDeployments', ['namespace_id', 'deployment_name']],
      ['workerDeploymentVersions', ['namespace_id', 'deployment_name', 'build_id']],
      ['taskQueueConfigs', ['namespace_id', 'task_queue', 'task_queue_type']],
      ['workerConfigs', ['namespace_id', 'resource_id', 'worker_instance_key']],
      ['workerBuildIdCompatibility', ['namespace_id', 'task_queue']],
      ['workerVersioningRules', ['namespace_id', 'task_queue']],
      ['workflowRules', ['namespace_id', 'rule_id']],
    ] as const;
    const resources = new Map<string, { entries: unknown[]; primaryKey: readonly string[] }>();
    for (const [property, primaryKey] of resourceSpecs) {
      const entries = resourceObject[property];
      if (!Array.isArray(entries)) throw new TypeError(`Replication namespace resources are missing ${property}`);
      resources.set(property, { entries, primaryKey });
    }
    const clusterSearchAttributes = validateReplicatedClusterSearchAttributes(resourceObject.clusterSearchAttributes);
    const previousNamespaceAttributeTypes = await this.host.workflowVisibility
      .listNamespaceCustomSearchAttributes(namespaceId);

    const rows = function* (property: string): Generator<Record<string, unknown>> {
      const resource = resources.get(property);
      if (!resource) throw new TypeError(`Replication namespace resources are missing ${property}`);
      const keys = new Set<string>();
      for (let index = 0; index < resource.entries.length; index += 1) {
        const entry = resource.entries[index];
        const row = decodePortableReplicationRow(entry, `namespaceResources.${property}[${index}]`);
        let rowNamespaceId: string;
        try {
          rowNamespaceId = types.Uuid.fromString(String(row.namespace_id ?? '')).toString();
        } catch {
          throw new TypeError(`Replication snapshot contains an invalid namespace ID in ${property}`);
        }
        if (rowNamespaceId !== namespaceId.toLowerCase() ||
          resource.primaryKey.some(column => row[column] === undefined || row[column] === null)) {
          throw new TypeError(`Replication snapshot contains an invalid row for ${property}`);
        }
        const identity = JSON.stringify(resource.primaryKey.map(column => String(row[column])));
        if (keys.has(identity)) throw new TypeError(`Replication snapshot contains duplicate ${property} rows`);
        keys.add(identity);
        yield row;
      }
    };

    const ns = types.Uuid.fromString(namespaceId);
    const nextTaskQueues = new Set<string>();
    // Retain existing queue keys so queues omitted from the incoming snapshot get empty projections.
    for await (const row of this.host.streamNamespaceReplicationRows(`SELECT task_queue FROM ts_worker_versioning_by_queue
      WHERE namespace_id = ?`, [ns])) {
      const taskQueue = String(row.task_queue ?? '');
      if (taskQueue) nextTaskQueues.add(taskQueue);
    }

    const buildStatements = async (write: boolean): Promise<{
      compatibilityByQueue: Map<string, { sets: string[][]; updatedAt: number }>;
      rulesByQueue: Map<string, WorkerVersioningRulesRecord>;
    }> => {
    const requiredString = (row: Record<string, unknown>, key: string, property: string): string => {
      if (typeof row[key] !== 'string') throw new TypeError(`Replication ${property}.${key} must be text`);
      return row[key] as string;
    };
    const integer = (row: Record<string, unknown>, key: string, property: string, minimum = 0): number =>
      replicationNumber(row[key], `${property}.${key}`, minimum);
    const nullableInteger = (row: Record<string, unknown>, key: string, property: string): number | null =>
      row[key] === null ? null : integer(row, key, property);
    const bytes = (row: Record<string, unknown>, key: string, property: string): Buffer => {
      if (!(row[key] instanceof Uint8Array)) throw new TypeError(`Replication ${property}.${key} must be bytes`);
      return Buffer.isBuffer(row[key]) ? row[key] as Buffer : Buffer.from(row[key] as Uint8Array);
    };
    const jsonObject = (row: Record<string, unknown>, key: string, property: string): Record<string, unknown> => {
      const parsed = typeof row[key] === 'string' ? JSON.parse(row[key] as string) as unknown : row[key];
      return replicationRecord(parsed, `${property}.${key}`);
    };
    const jsonArray = (row: Record<string, unknown>, key: string, property: string): unknown[] => {
      const parsed = typeof row[key] === 'string' ? JSON.parse(row[key] as string) as unknown : row[key];
      if (!Array.isArray(parsed)) throw new TypeError(`Replication ${property}.${key} must be an array`);
      return parsed;
    };
    // Idempotent upserts let retries resume after a failed application. Statements run individually
    // with bounded concurrency because a logged batch across these tables could overload the batchlog.
    const statements: CassandraStatement[] = [];
    const flushStatements = async (): Promise<void> => {
      if (statements.length === 0) return;
      const pending = statements.splice(0);
      if (!write) return;
      for (let offset = 0; offset < pending.length; offset += namespaceReplicationWriteConcurrency) {
        await Promise.all(pending.slice(offset, offset + namespaceReplicationWriteConcurrency)
          .map(statement => this.host.connection.execute(statement.query, statement.parameters ?? [])));
      }
    };
    const add = async (query: string, parameters: unknown[]): Promise<void> => {
      statements.push({ query, parameters });
      if (statements.length >= 500) await flushStatements();
    };

    if (resources.get('customSearchAttributes')!.entries.length > 0) {
      const values: Record<string, number> = {};
      for (const row of rows('customSearchAttributes')) {
        validateReplicatedCustomSearchAttributeRow(row);
        const name = requiredString(row, 'attribute_name', 'customSearchAttributes');
        const type = integer(row, 'attribute_type', 'customSearchAttributes', 1);
        values[name] = type;
      }
      await add(`INSERT INTO ts_custom_search_attributes_by_namespace(namespace_id, attributes_json, conflict_version)
        VALUES (?, ?, 1)`, [ns, JSON.stringify(values)]);
    }

    for (const row of rows('schedules')) {
      const scheduleId = requiredString(row, 'schedule_id', 'schedules');
      const scheduleData = bytes(row, 'schedule_data', 'schedules');
      const nextActionTime = nullableInteger(row, 'next_action_time', 'schedules');
      const paused = scheduleIsPaused(scheduleData);
      await add(`INSERT INTO ts_schedules_by_namespace(namespace_id, schedule_id, schedule_data, info_data, memo_data,
        search_attributes_data, conflict_token, next_scheduled_time, next_scheduled_action_time, next_action_time,
        buffered_time, buffered_scheduled_time, manual_actions_data, action_count, created_at, updated_at)
        VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)`, [
        ns, scheduleId, scheduleData, bytes(row, 'info_data', 'schedules'),
        bytes(row, 'memo_data', 'schedules'), bytes(row, 'search_attributes_data', 'schedules'),
        bytes(row, 'conflict_token', 'schedules'),
        nullableInteger(row, 'next_scheduled_time', 'schedules') === null ? null :
          cassandraInt64(nullableInteger(row, 'next_scheduled_time', 'schedules')!, 'schedule next time'),
        nullableInteger(row, 'next_scheduled_action_time', 'schedules') === null ? null :
          cassandraInt64(nullableInteger(row, 'next_scheduled_action_time', 'schedules')!, 'schedule next action time'),
        nextActionTime === null ? null : cassandraInt64(nextActionTime, 'schedule action time'),
        nullableInteger(row, 'buffered_time', 'schedules') === null ? null :
          cassandraInt64(nullableInteger(row, 'buffered_time', 'schedules')!, 'schedule buffered time'),
        nullableInteger(row, 'buffered_scheduled_time', 'schedules') === null ? null :
          cassandraInt64(nullableInteger(row, 'buffered_scheduled_time', 'schedules')!, 'schedule buffered scheduled time'),
        requiredString(row, 'manual_actions_data', 'schedules'),
        cassandraInt64(integer(row, 'action_count', 'schedules'), 'schedule action count'),
        cassandraInt64(integer(row, 'created_at', 'schedules'), 'schedule creation time'),
        cassandraInt64(integer(row, 'updated_at', 'schedules'), 'schedule update time'),
      ]);
      if (nextActionTime !== null) await add(`INSERT INTO ts_schedules_due_by_namespace(
        namespace_id, next_action_time, schedule_id) VALUES (?, ?, ?)`, [
        ns, cassandraInt64(nextActionTime, 'schedule action time'), scheduleId,
      ]);
      await add(`INSERT INTO ts_schedules_paused_by_namespace(namespace_id, paused, schedule_id)
        VALUES (?, ?, ?)`, [ns, paused, scheduleId]);
    }
    await add(`INSERT INTO ts_schedules_paused_index_state_by_namespace(namespace_id, completed_at)
      VALUES (?, ?)`, [ns, cassandraInt64(Date.now(), 'paused index completion time')]);

    let activeBatchOperationCount = 0;
    for (const row of rows('batchOperations')) {
      const jobId = requiredString(row, 'job_id', 'batchOperations');
      const operationType = integer(row, 'operation_type', 'batchOperations');
      const state = integer(row, 'state', 'batchOperations');
      const startTime = integer(row, 'start_time', 'batchOperations');
      const closeTime = nullableInteger(row, 'close_time', 'batchOperations');
      const nextActionTime = nullableInteger(row, 'next_action_time', 'batchOperations');
      const requestData = bytes(row, 'request_data', 'batchOperations');
      const executionsData = bytes(row, 'executions_data', 'batchOperations');
      const progressData = bytes(row, 'progress_data', 'batchOperations');
      const payload = JSON.stringify({
        namespaceId: namespaceId.toLowerCase(),
        jobId,
        requestDataBase64: requestData.toString('base64'),
        executionsDataBase64: executionsData.toString('base64'),
        progressDataBase64: progressData.toString('base64'),
        operationType,
        state,
        startTime,
        closeTime,
        nextActionTime,
        reason: requiredString(row, 'reason', 'batchOperations'),
      });
      await add(`INSERT INTO ts_batch_operations_by_namespace(namespace_id, row_kind, entry_key, entry_data)
        VALUES (?, 0, ?, ?)`, [ns, jobId, payload]);
      if (state === 1 && operationType !== 0) activeBatchOperationCount++;
      if (state === 1 && nextActionTime !== null) {
        await add(`INSERT INTO ts_batch_operations_by_namespace(namespace_id, row_kind, entry_key, entry_data)
          VALUES (?, 1, ?, ?)`, [ns, `${String(nextActionTime).padStart(16, '0')}!${jobId}`, jobId]);
      }
    }
    await add(`INSERT INTO ts_batch_operations_by_namespace(namespace_id, row_kind, entry_key, active_count)
      VALUES (?, 2, 'active-count', ?)`, [ns, activeBatchOperationCount]);

    const deploymentGenerations = new Map<string, string>();
    for (const row of rows('workerDeployments')) {
      const name = requiredString(row, 'deployment_name', 'workerDeployments');
      const createRequestId = requiredString(row, 'create_request_id', 'workerDeployments');
      deploymentGenerations.set(name, createRequestId);
      await add(`INSERT INTO ts_worker_deployments_by_namespace(namespace_id, deployment_name, info_data,
        conflict_version, create_request_id, created_at, deleted) VALUES (?, ?, ?, ?, ?, ?, false)`, [
        ns, name, bytes(row, 'info_data', 'workerDeployments'),
        cassandraInt64(integer(row, 'conflict_version', 'workerDeployments'), 'deployment conflict version'),
        createRequestId, cassandraInt64(integer(row, 'created_at', 'workerDeployments'), 'deployment creation time'),
      ]);
    }
    for (const row of rows('workerDeploymentVersions')) {
      const deploymentName = requiredString(row, 'deployment_name', 'workerDeploymentVersions');
      const generation = deploymentGenerations.get(deploymentName);
      if (generation === undefined) throw new TypeError('Replication snapshot contains a version without its deployment');
      await add(`INSERT INTO ts_worker_deployment_versions_by_deployment(namespace_id, deployment_name, build_id,
        info_data, create_request_id, deployment_create_request_id, created_at) VALUES (?, ?, ?, ?, ?, ?, ?)`, [
        ns, deploymentName, requiredString(row, 'build_id', 'workerDeploymentVersions'),
        bytes(row, 'info_data', 'workerDeploymentVersions'),
        requiredString(row, 'create_request_id', 'workerDeploymentVersions'), generation,
        cassandraInt64(integer(row, 'created_at', 'workerDeploymentVersions'), 'deployment version creation time'),
      ]);
    }

    for (const row of rows('taskQueueConfigs')) {
      await add(`INSERT INTO ts_task_queue_configs_by_namespace(namespace_id, task_queue, task_queue_type, config_data, updated_at)
        VALUES (?, ?, ?, ?, ?)`, [
        ns, requiredString(row, 'task_queue', 'taskQueueConfigs'),
        integer(row, 'task_queue_type', 'taskQueueConfigs'),
        Buffer.from(JSON.stringify(jsonObject(row, 'config_json', 'taskQueueConfigs')), 'utf8'),
        cassandraInt64(integer(row, 'updated_at', 'taskQueueConfigs'), 'task queue config update time'),
      ]);
    }
    for (const row of rows('workerConfigs')) {
      await add(`INSERT INTO ts_worker_configs_by_resource(namespace_id, resource_id, worker_instance_key, config_json, updated_at)
        VALUES (?, ?, ?, ?, ?)`, [
        ns, requiredString(row, 'resource_id', 'workerConfigs'),
        requiredString(row, 'worker_instance_key', 'workerConfigs'),
        JSON.stringify(jsonObject(row, 'config_json', 'workerConfigs')),
        cassandraInt64(integer(row, 'updated_at', 'workerConfigs'), 'worker config update time'),
      ]);
    }

    const compatibilityByQueue = new Map<string, { sets: string[][]; updatedAt: number }>();
    for (const row of rows('workerBuildIdCompatibility')) {
      const queue = requiredString(row, 'task_queue', 'workerBuildIdCompatibility');
      const sets = jsonArray(row, 'sets_json', 'workerBuildIdCompatibility');
      if (!sets.every(set => Array.isArray(set) && set.every(item => typeof item === 'string'))) {
        throw new TypeError('Replication worker build ID compatibility sets are invalid');
      }
      compatibilityByQueue.set(queue, {
        sets: sets as string[][],
        updatedAt: integer(row, 'updated_at', 'workerBuildIdCompatibility'),
      });
    }
    const rulesByQueue = new Map<string, WorkerVersioningRulesRecord>();
    for (const row of rows('workerVersioningRules')) {
      const queue = requiredString(row, 'task_queue', 'workerVersioningRules');
      const assignmentRules = jsonArray(row, 'assignment_rules_json', 'workerVersioningRules');
      const redirectRules = jsonArray(row, 'compatible_redirect_rules_json', 'workerVersioningRules');
      if (!assignmentRules.every(isReplicationRecord) || !redirectRules.every(isReplicationRecord)) {
        throw new TypeError('Replication worker versioning rules are invalid');
      }
      rulesByQueue.set(queue, {
        namespaceId,
        taskQueue: queue,
        assignmentRules: assignmentRules as Array<Record<string, unknown>>,
        compatibleRedirectRules: redirectRules as Array<Record<string, unknown>>,
        conflictVersion: integer(row, 'conflict_version', 'workerVersioningRules'),
        updatedAt: integer(row, 'updated_at', 'workerVersioningRules'),
      });
    }
    for (const taskQueue of compatibilityByQueue.keys()) nextTaskQueues.add(taskQueue);
    for (const taskQueue of rulesByQueue.keys()) nextTaskQueues.add(taskQueue);

    for (const row of rows('workflowRules')) {
      const ruleId = requiredString(row, 'rule_id', 'workflowRules');
      const createRequestId = requiredString(row, 'create_request_id', 'workflowRules');
      const expirationTime = row.expiration_time == null
        ? null : cassandraInt64(integer(row, 'expiration_time', 'workflowRules'), 'workflow rule expiration time');
      await add(`INSERT INTO ts_workflow_rules_by_namespace(namespace_id, rule_id, rule_data, create_request_id,
        scan_job_id, created_at, expiration_time, generation, deleted) VALUES (?, ?, ?, ?, ?, ?, ?, ?, false)`, [
        ns, ruleId, bytes(row, 'rule_data', 'workflowRules'), createRequestId,
        requiredString(row, 'scan_job_id', 'workflowRules'),
        cassandraInt64(integer(row, 'created_at', 'workflowRules'), 'workflow rule creation time'), expirationTime,
        randomUUID(),
      ]);
      if (expirationTime !== null && integer(row, 'expiration_time', 'workflowRules') > 0) {
        await add(`INSERT INTO ts_workflow_rule_expirations_by_bucket(bucket, expiration_time, namespace_id, rule_id)
          VALUES (?, ?, ?, ?)`, [workflowRuleExpirationBucket(String(ns), ruleId), expirationTime, ns, ruleId]);
      }
      if (createRequestId) await add(`INSERT INTO ts_workflow_rule_requests_by_namespace(
        namespace_id, create_request_id, rule_id) VALUES (?, ?, ?)`, [ns, createRequestId, ruleId]);
    }

    await flushStatements();
    return { compatibilityByQueue, rulesByQueue };
    };
    const { compatibilityByQueue, rulesByQueue } = await buildStatements(false);
    const nextNamespaceAttributeTypes = Object.fromEntries([...rows('customSearchAttributes')].map(row => [
      String(row.attribute_name), Number(row.attribute_type),
    ]));
    const emptyRules: Array<Record<string, unknown>> = [];

    for await (const deployment of this.host.streamNamespaceReplicationRows(`SELECT deployment_name FROM ts_worker_deployments_by_namespace
      WHERE namespace_id = ?`, [ns])) {
      const deploymentName = String(deployment.deployment_name ?? '');
      if (!deploymentName) continue;
      for await (const version of this.host.streamNamespaceReplicationRows(`SELECT build_id FROM ts_worker_deployment_versions_by_deployment
        WHERE namespace_id = ? AND deployment_name = ?`, [ns, deploymentName])) {
        const buildId = String(version.build_id ?? '');
        if (buildId) await this.host.connection.execute(`DELETE FROM ts_worker_deployment_pollers_by_version
          WHERE namespace_id = ? AND deployment_name = ? AND build_id = ?`, [ns, deploymentName, buildId]);
      }
      await this.host.connection.execute(`DELETE FROM ts_worker_deployment_versions_by_deployment
        WHERE namespace_id = ? AND deployment_name = ?`, [ns, deploymentName]);
    }
    for await (const rule of this.host.streamNamespaceReplicationRows(`SELECT rule_id, expiration_time
      FROM ts_workflow_rules_by_namespace WHERE namespace_id = ?`, [ns])) {
      if (typeof rule.rule_id !== 'string') continue;
      const expirationTime = Number(rule.expiration_time);
      if (Number.isSafeInteger(expirationTime) && expirationTime > 0) {
        await this.host.workflowRules.deleteWorkflowRuleExpirationIndex(namespaceId, rule.rule_id, expirationTime);
      }
      await this.host.connection.execute(`DELETE FROM ts_workflow_rule_applications_by_rule
        WHERE namespace_id = ? AND rule_id = ?`, [ns, rule.rule_id]);
    }
    for await (const row of this.host.namespacePartitionKeys('ts_task_queue_configs_by_namespace', ['task_queue'], ns)) {
      await this.host.connection.execute(`DELETE FROM ts_task_queue_configs_by_namespace
        WHERE namespace_id = ? AND task_queue = ?`, [ns, row.task_queue]);
    }
    for await (const row of this.host.namespacePartitionKeys('ts_worker_configs_by_resource', ['resource_id'], ns)) {
      await this.host.connection.execute(`DELETE FROM ts_worker_configs_by_resource
        WHERE namespace_id = ? AND resource_id = ?`, [ns, row.resource_id]);
    }
    // Keep versioning rows so their local projection revisions remain monotonic for Matching.
    await this.host.connection.batch([
      { query: 'DELETE FROM ts_custom_search_attributes_by_namespace WHERE namespace_id = ?', parameters: [ns] },
      { query: 'DELETE FROM ts_schedules_by_namespace WHERE namespace_id = ?', parameters: [ns] },
      { query: 'DELETE FROM ts_schedules_paused_by_namespace WHERE namespace_id = ?', parameters: [ns] },
      { query: 'DELETE FROM ts_schedules_paused_index_state_by_namespace WHERE namespace_id = ?', parameters: [ns] },
      { query: 'DELETE FROM ts_schedules_due_by_namespace WHERE namespace_id = ?', parameters: [ns] },
      { query: 'DELETE FROM ts_batch_operations_by_namespace WHERE namespace_id = ?', parameters: [ns] },
      { query: 'DELETE FROM ts_worker_deployments_by_namespace WHERE namespace_id = ?', parameters: [ns] },
      { query: 'DELETE FROM ts_workflow_rules_by_namespace WHERE namespace_id = ?', parameters: [ns] },
      { query: 'DELETE FROM ts_workflow_rule_requests_by_namespace WHERE namespace_id = ?', parameters: [ns] },
    ]);

    for (const taskQueue of nextTaskQueues) {
      const compatibility = compatibilityByQueue.get(taskQueue) ?? { sets: [], updatedAt: 0 };
      const rules = rulesByQueue.get(taskQueue) ?? {
        namespaceId, taskQueue, assignmentRules: emptyRules, compatibleRedirectRules: emptyRules,
        conflictVersion: 0, updatedAt: compatibility.updatedAt,
      };
      await this.host.workerVersioning.applyReplicatedWorkerVersioningState(
        namespaceId, taskQueue, compatibility.sets, compatibility.updatedAt, rules,
      );
    }

    await buildStatements(true);
    const removedNamespaceAttributeTypes = Object.fromEntries(Object.entries(previousNamespaceAttributeTypes)
      .filter(([name, type]) => nextNamespaceAttributeTypes[name] !== type));
    let removedClusterAttributeTypes: Record<string, number> = {};
    if (clusterSearchAttributes) {
      removedClusterAttributeTypes = await this.host.workflowVisibility.applyReplicatedClusterCustomSearchAttributes(
        clusterSearchAttributes.attributes,
        clusterSearchAttributes.conflictVersion,
      );
    }
    if (Object.keys(removedNamespaceAttributeTypes).length) {
      await this.host.workflowVisibility.removeObsoleteVisibilitySortIndexEntries(
        namespaceId, removedNamespaceAttributeTypes,
      );
    }
    if (Object.keys(removedClusterAttributeTypes).length) {
      const namespaces = await this.host.namespaces.listNamespaces();
      await forEachConcurrent(namespaces, 2, namespace =>
        this.host.workflowVisibility.removeObsoleteVisibilitySortIndexEntries(
          namespace.id, removedClusterAttributeTypes,
        ));
    }
  }

  async applyReplicationSnapshot(
    senderClusterName: string,
    snapshot: unknown,
    snapshotSequence = 0,
  ): Promise<'applied' | 'stale' | 'deferred'> {
    if (!senderClusterName.trim() || !Number.isSafeInteger(snapshotSequence) || snapshotSequence < 0) {
      throw new TypeError('Cassandra replication snapshot sender or sequence is invalid');
    }
    const value = replicationRecord(snapshot, 'root');
    const supportedKinds = new Set(['namespace', 'workflow', 'workflow-expired', 'task-queue-user-data', 'chasm']);
    if (value.schemaVersion !== 1 || typeof value.kind !== 'string' || !supportedKinds.has(value.kind) ||
      value.sourceClusterName !== senderClusterName) {
      throw new TypeError('Cassandra replication snapshot has an unsupported shape or sender');
    }
    if (value.namespaceBootstrap !== undefined && typeof value.namespaceBootstrap !== 'boolean') {
      throw new TypeError('Cassandra replication snapshot namespace bootstrap flag is invalid');
    }
    const namespaceBootstrap = value.kind === 'chasm' && value.namespaceBootstrap === true;
    const namespace = decodeReplicationNamespace(value.namespace);
    const clusters = namespace.replicationConfig.clusters.map(cluster => cluster.clusterName);
    if (!namespace.isGlobalNamespace || new Set(clusters).size !== clusters.length ||
      !clusters.includes(senderClusterName) || !clusters.includes(namespace.replicationConfig.activeClusterName)) {
      throw new TypeError('Cassandra replication snapshot namespace membership is invalid');
    }
    const namespaceState = await this.replicationNamespaceState(
      namespaceBootstrap ? 'namespace' : value.kind,
      namespace,
      senderClusterName,
      snapshotSequence,
    );
    if (namespaceState !== 'ready') return namespaceState;
    await this.validateReplicationFailoverLane(namespace);
    const namespaceChasmSnapshot = value.kind === 'namespace' &&
      value.namespaceResources !== undefined && value.namespaceResources !== null
      ? this.prepareNamespaceChasmReplicationSnapshot(namespace.id, value.namespaceResources)
      : undefined;

    return this.host.withNamespaceFailoverFence(namespace, true, async () => {
    if (value.kind === 'namespace') {
      if (snapshotSequence < 1) throw new RangeError('Cassandra namespace replication sequence must be positive');
      if (!clusters.includes(this.host.localClusterName)) {
        const current = await this.host.namespaces.getNamespaceById(namespace.id);
        if (current?.isGlobalNamespace && !current.replicationConfig.clusters.some(
          cluster => cluster.clusterName === this.host.localClusterName)) return 'stale';
        throw new TypeError('Cassandra replication snapshot namespace omits the local cluster');
      }
      const key: WorkflowKey = {
        namespaceId: namespace.id,
        workflowId: '__namespace__',
        runId: '00000000-0000-0000-0000-000000000000',
      };
      const shardId = workflowHistoryShardId(namespace.id, key.workflowId, this.host.historyShardCount);
      return this.host.withNamespaceWriteLock(namespace.id, async () => {
        const latestState = await this.replicationNamespaceState(
          'namespace', namespace, senderClusterName, snapshotSequence,
        );
        if (latestState !== 'ready') return latestState;
        const rangeId = await this.host.requiredOwnedShardRangeId(shardId);
        const currentNamespace = await this.host.namespaces.getNamespaceById(namespace.id);
        let transition = await this.host.namespaces.getNamespaceFailoverTransition(namespace.id);
        const transitionMatchesSnapshot = transition?.origin === 'replicated' &&
          transition.replicationSourceClusterName === senderClusterName &&
          transition.replicationSnapshotSequence === snapshotSequence &&
          transition.target.failoverVersion === namespace.failoverVersion &&
          transition.target.replicationConfig?.activeClusterName === namespace.replicationConfig.activeClusterName;
        if (transition && !transitionMatchesSnapshot) {
          if (transition.origin === 'replicated' && transition.target.failoverVersion === namespace.failoverVersion &&
            transition.target.replicationConfig?.activeClusterName === namespace.replicationConfig.activeClusterName &&
            senderClusterName === namespace.replicationConfig.activeClusterName) {
            transition = await this.host.namespaces.adoptReplicatedNamespaceFailoverSnapshot(
              namespace, senderClusterName, snapshotSequence,
            );
          } else {
            throw new NamespaceFailoverPendingError(namespace.id);
          }
        }
        if (transition && transition.origin !== 'replicated') {
          throw new NamespaceFailoverPendingError(namespace.id);
        }
        await this.host.namespaces.applyReplicatedNamespaceSnapshot(
          namespace, value.namespaceLifecycle, transition?.id, true,
        );
        const receipt = await this.replicationSnapshotReceiptStatement(
          shardId, key, senderClusterName, namespace.failoverVersion, snapshotSequence, clusters,
          namespace.replicationConfig.activeClusterName,
        );
        if (receipt.result) {
          if (transition?.phase === 'replication-published') {
            const priorReceipt = await this.host.replicationOutbox.getSnapshotReceipt(
              shardId, key, senderClusterName,
            );
            if (priorReceipt?.receipt.failoverVersion === namespace.failoverVersion &&
              priorReceipt.receipt.snapshotSequence === snapshotSequence) {
              await this.host.namespaces.clearNamespaceFailoverTransition(namespace.id, transition.id);
            }
          }
          return receipt.result;
        }
        if (!transition && currentNamespace?.isGlobalNamespace &&
          namespace.failoverVersion > currentNamespace.failoverVersion &&
          namespace.replicationConfig.activeClusterName !== currentNamespace.replicationConfig.activeClusterName) {
          transition = await this.host.namespaces.stageReplicatedNamespaceFailoverTransition(
            namespace, currentNamespace.failoverVersion, senderClusterName, snapshotSequence,
          );
        }
        if (transition?.phase === 'fencing') {
          await this.host.namespaceFailoverFences.fenceNamespaceAcrossShards(
            namespace.id,
            transition.previousFailoverVersion,
            namespace.failoverVersion,
            this.host.historyShardCount,
          );
          transition = await this.host.namespaces.markReplicatedNamespaceFailoverFenced(namespace.id, transition.id);
        }
        if (value.namespaceResources !== undefined && value.namespaceResources !== null) {
          await this.applyNamespaceReplicationResources(namespace.id, value.namespaceResources);
          const chasmResult = await this.applyNamespaceChasmReplicationSnapshots(
            senderClusterName,
            namespace,
            namespaceChasmSnapshot,
            snapshotSequence,
            clusters,
            true,
          );
          if (chasmResult !== 'applied') return chasmResult;
        }
        await this.host.namespaces.applyReplicatedNamespaceSnapshot(
          namespace, value.namespaceLifecycle, transition?.id,
        );
        if (namespace.replicationConfig.activeClusterName === this.host.localClusterName &&
          senderClusterName !== this.host.localClusterName) {
          await this.host.enqueueNamespaceReplicationMarker(namespace.id);
          await this.host.enqueueNamespaceWorkflowMarkers(namespace.id);
        }
        const committed = await commitCassandraHistoryShardBatch(this.host.connection, shardId, rangeId, [receipt.statement!]);
        if (committed && transition) {
          await this.host.namespaces.clearNamespaceFailoverTransition(namespace.id, transition.id);
        }
        return committed ? 'applied' : 'deferred';
      });
    }

    if (value.kind === 'chasm') {
      if (snapshotSequence < 1 || typeof value.businessId !== 'string' || !value.businessId.trim()) {
        throw new TypeError('Cassandra CHASM replication snapshot identity or sequence is invalid');
      }
      const archetypeId = replicationNumber(value.archetypeId, 'CHASM replication archetype ID', 1);
      const chasmExecutions = decodeChasmNamespaceReplicationSnapshot(value.chasmExecutions, namespace.id);
      if (chasmExecutions.executions.some(entry => entry.record.businessId !== value.businessId ||
        entry.record.archetypeId !== archetypeId)) {
        throw new TypeError('Cassandra CHASM replication snapshot contains another business execution');
      }
      return this.applyReplicatedChasmBusinessSnapshot(
        senderClusterName,
        namespace,
        value.businessId,
        archetypeId,
        chasmExecutions,
        snapshotSequence,
        clusters,
        namespaceBootstrap,
      );
    }

    if (value.kind === 'task-queue-user-data') {
      const taskQueue = typeof value.taskQueue === 'string' ? value.taskQueue : '';
      const dataBase64 = typeof value.userDataBase64 === 'string' ? value.userDataBase64 : '';
      if (!taskQueue.trim() || Buffer.from(dataBase64, 'base64').toString('base64') !== dataBase64 ||
        snapshotSequence < 1) {
        throw new TypeError('Cassandra task queue user data replication snapshot is invalid');
      }
      const receiptKey: WorkflowKey = { namespaceId: namespace.id, workflowId: '', runId: taskQueue };
      const writeKey = taskQueueUserDataWorkflowKey(namespace.id, taskQueue);
      const shardId = workflowHistoryShardId(writeKey.namespaceId, writeKey.workflowId, this.host.historyShardCount);
      return this.host.withWorkflowWriteLock(writeKey, async () => {
        const receipt = await this.replicationSnapshotReceiptStatement(
          shardId, receiptKey, senderClusterName, namespace.failoverVersion, snapshotSequence, clusters,
          namespace.replicationConfig.activeClusterName,
        );
        if (receipt.result) return receipt.result;
        if (!receipt.statement) throw new Error('Cassandra task queue replication receipt is missing');
        const current = await this.host.replicationOutbox.getInboundTaskQueueUserData(
          shardId, namespace.id, taskQueue,
        );
        const rangeId = await this.host.requiredOwnedShardRangeId(shardId);
        const statements = [
          this.host.replicationOutbox.inboundTaskQueueUserDataStatement(
            shardId, namespace.id, taskQueue, dataBase64, Date.now(), current?.payload,
          ),
          receipt.statement,
        ];
        const committed = await commitCassandraHistoryShardBatch(this.host.connection, shardId, rangeId, statements);
        return committed ? 'applied' : 'deferred';
      });
    }

    const workflow = decodePortableReplicationRow(value.workflow, 'workflow');
    const key = {
      namespaceId: namespace.id,
      workflowId: String(workflow.workflow_id ?? ''),
      runId: String(workflow.run_id ?? ''),
    };
    if (!key.workflowId || !key.runId || workflow.namespace_id !== namespace.id) {
      throw new TypeError('Cassandra replication snapshot workflow key is invalid');
    }
    if (value.kind === 'workflow-expired' && (!Array.isArray(value.events) || value.events.length !== 0)) {
      throw new TypeError('Cassandra expired-workflow snapshot must not contain History events');
    }
    const shardId = workflowHistoryShardId(key.namespaceId, key.workflowId, this.host.historyShardCount);
    return this.host.withWorkflowWriteLock(key, () => this.applyReplicatedWorkflowSnapshot(
      senderClusterName, namespace, key, workflow, value, snapshotSequence, shardId, clusters,
    ));
    });
  }

  private async applyReplicatedChasmBusinessSnapshot(
    senderClusterName: string,
    namespace: NamespaceRecord,
    businessId: string,
    archetypeId: number,
    snapshot: ChasmNamespaceReplicationSnapshot,
    snapshotSequence: number,
    clusters: string[],
    namespaceTransitionAuthorized = false,
  ): Promise<'applied' | 'stale' | 'deferred'> {
    const workflowId = `__ts_chasm_replication__:${archetypeId}:${businessId}`;
    const lockKey: WorkflowKey = {
      namespaceId: namespace.id,
      workflowId,
      runId: '00000000-0000-0000-0000-000000000001',
    };
    const shardId = workflowHistoryShardId(namespace.id, businessId, this.host.historyShardCount);
    return this.host.withWorkflowWriteLock(lockKey, async () => {
      if (!namespaceTransitionAuthorized) {
        const latestState = await this.replicationNamespaceState('chasm', namespace, senderClusterName);
        if (latestState !== 'ready') return latestState;
      }
      const rangeId = await this.host.requiredOwnedShardRangeId(shardId);
      const receiptKey: WorkflowKey = {
        namespaceId: namespace.id,
        workflowId,
        runId: '00000000-0000-0000-0000-000000000001',
      };
      const receipt = await this.replicationSnapshotReceiptStatement(
        shardId,
        receiptKey,
        senderClusterName,
        namespace.failoverVersion,
        snapshotSequence,
        clusters,
        namespace.replicationConfig.activeClusterName,
      );
      if (receipt.result) return receipt.result;
      if (!receipt.statement) throw new Error('Cassandra CHASM replication receipt is missing');
      const applied = await this.host.chasm.replaceReplicatedBusinessSnapshot(
        namespace.id,
        businessId,
        archetypeId,
        snapshot,
        rangeId,
      );
      if (!applied) return 'deferred';
      const committed = await commitCassandraHistoryShardBatch(this.host.connection, shardId, rangeId, [receipt.statement]);
      return committed ? 'applied' : 'deferred';
    });
  }

  private async applyNamespaceChasmReplicationSnapshots(
    senderClusterName: string,
    namespace: NamespaceRecord,
    incomingSnapshot: ChasmNamespaceReplicationSnapshot | undefined,
    snapshotSequence: number,
    clusters: string[],
    namespaceTransitionAuthorized = false,
  ): Promise<'applied' | 'stale' | 'deferred'> {
    if (!incomingSnapshot) return 'applied';
    const grouped = new Map<string, { businessId: string; archetypeId: number; executions: ChasmExecutionReplicationSnapshot[] }>();
    for (const entry of incomingSnapshot.executions) {
      const businessId = entry.record.businessId;
      const archetypeId = entry.record.archetypeId;
      const id = `${archetypeId}\0${businessId}`;
      const group = grouped.get(id) ?? { businessId, archetypeId, executions: [] };
      group.executions.push(entry);
      grouped.set(id, group);
    }
    const existingSnapshot = await this.host.chasm.listNamespaceReplicationSnapshot(namespace.id);
    for (const entry of existingSnapshot.executions) {
      const businessId = entry.record.businessId;
      const archetypeId = entry.record.archetypeId;
      const id = `${archetypeId}\0${businessId}`;
      if (!grouped.has(id)) grouped.set(id, { businessId, archetypeId, executions: [] });
    }
    for (const group of grouped.values()) {
      const normalized: ChasmNamespaceReplicationSnapshot = {
        executions: group.executions,
      };
      const result = await this.applyReplicatedChasmBusinessSnapshot(
        senderClusterName,
        namespace,
        group.businessId,
        group.archetypeId,
        normalized,
        snapshotSequence,
        clusters,
        namespaceTransitionAuthorized,
      );
      if (result === 'deferred') return result;
    }
    return 'applied';
  }

  private prepareNamespaceChasmReplicationSnapshot(
    namespaceId: string,
    namespaceResourcesValue: unknown,
  ): ChasmNamespaceReplicationSnapshot | undefined {
    const resources = replicationRecord(namespaceResourcesValue, 'namespaceResources');
    if (resources.chasmExecutions === undefined || resources.chasmExecutions === null) return undefined;
    const incomingSnapshot = decodeChasmNamespaceReplicationSnapshot(resources.chasmExecutions, namespaceId);
    const grouped = new Map<string, {
      businessId: string;
      archetypeId: number;
      executions: ChasmExecutionReplicationSnapshot[];
    }>();
    for (const entry of incomingSnapshot.executions) {
      const businessId = entry.record.businessId;
      const archetypeId = entry.record.archetypeId;
      const id = `${archetypeId}\0${businessId}`;
      const group = grouped.get(id) ?? { businessId, archetypeId, executions: [] };
      group.executions.push(entry);
      grouped.set(id, group);
    }
    const executions: ChasmExecutionReplicationSnapshot[] = [];
    for (const group of grouped.values()) {
      const entries = group.executions;
      const markedCurrent = entries.filter(entry => entry.current === true);
      if (markedCurrent.length > 1) throw new TypeError('CHASM namespace snapshot contains multiple current runs');
      const hasCurrentMetadata = entries.some(entry => entry.current !== undefined);
      const currentRunId = markedCurrent[0]?.record.runId ?? (!hasCurrentMetadata
        ? [...entries].sort((left, right) => right.record.startTime - left.record.startTime ||
          compareStringsOrdinal(right.record.runId, left.record.runId))[0]?.record.runId
        : undefined);
      const normalized: ChasmNamespaceReplicationSnapshot = {
        executions: entries.map(entry => ({
          ...entry,
          current: entry.current ?? entry.record.runId === currentRunId,
        })),
      };
      this.host.chasm.validateReplicatedBusinessSnapshot(
        namespaceId, group.businessId, group.archetypeId, normalized,
      );
      executions.push(...normalized.executions);
    }
    return { executions };
  }

  private async replicationNamespaceState(
    kind: string,
    incoming: NamespaceRecord,
    senderClusterName: string,
    snapshotSequence?: number,
  ): Promise<'ready' | 'stale' | 'deferred'> {
    const current = await this.host.namespaces.getNamespaceById(incoming.id);
    const activeClusterName = incoming.replicationConfig.activeClusterName;
    if (!current) {
      if (kind !== 'namespace') return 'deferred';
      if (activeClusterName !== senderClusterName) {
        throw new TypeError('A global namespace must first arrive from its active cluster');
      }
    } else if (kind === 'namespace') {
      if (current.name !== incoming.name) {
        throw new TypeError('Replication snapshot namespace ID conflicts with the Cassandra namespace name');
      }
      if (current.isGlobalNamespace) {
        if (incoming.failoverVersion < current.failoverVersion ||
          !current.replicationConfig.clusters.some(cluster => cluster.clusterName === senderClusterName)) return 'stale';
        const senderIsCurrentActive = current.replicationConfig.activeClusterName === senderClusterName;
        const pendingTransition = kind === 'namespace'
          ? await this.host.namespaces.getNamespaceFailoverTransition(incoming.id)
          : undefined;
        const retryingPublishedTransition = pendingTransition?.origin === 'replicated' &&
          pendingTransition.phase === 'replication-published' &&
          pendingTransition.replicationSourceClusterName === senderClusterName &&
          pendingTransition.replicationSnapshotSequence === snapshotSequence &&
          pendingTransition.target.failoverVersion === incoming.failoverVersion &&
          pendingTransition.target.replicationConfig?.activeClusterName === activeClusterName &&
          current.configVersion === incoming.configVersion;
        if (incoming.failoverVersion === current.failoverVersion) {
          if (!senderIsCurrentActive && !retryingPublishedTransition) return 'stale';
          if (activeClusterName !== current.replicationConfig.activeClusterName) {
            throw new TypeError('A namespace failover must advance the failover version');
          }
        } else {
          const oldMembers = current.replicationConfig.clusters.map(cluster => cluster.clusterName).sort();
          const nextMembers = incoming.replicationConfig.clusters.map(cluster => cluster.clusterName).sort();
          const hasHistory = incoming.failoverHistory.some(item => item.failoverVersion === incoming.failoverVersion);
          if (activeClusterName === current.replicationConfig.activeClusterName || !hasHistory ||
            oldMembers.join('\n') !== nextMembers.join('\n')) {
            throw new TypeError('A namespace failover requires an advancing version, failover history, and unchanged membership');
          }
          if (!senderIsCurrentActive && activeClusterName !== senderClusterName) return 'stale';
        }
      } else if (current.replicationConfig.activeClusterName !== senderClusterName &&
        activeClusterName !== senderClusterName) {
        throw new TypeError('Only the namespace active cluster can promote it to global');
      }
    } else {
      if (!current.isGlobalNamespace) return 'deferred';
      if (!current.replicationConfig.clusters.some(cluster => cluster.clusterName === this.host.localClusterName) ||
        !current.replicationConfig.clusters.some(cluster => cluster.clusterName === senderClusterName)) return 'stale';
      if (current.replicationConfig.activeClusterName !== senderClusterName) {
        return incoming.failoverVersion > current.failoverVersion && activeClusterName === senderClusterName
          ? 'deferred' : 'stale';
      }
      if (incoming.failoverVersion < current.failoverVersion) return 'stale';
      if (incoming.failoverVersion > current.failoverVersion) return 'deferred';
      if (activeClusterName !== current.replicationConfig.activeClusterName) return 'stale';
      if (incoming.replicationConfig.clusters.map(cluster => cluster.clusterName).sort().join('\n') !==
        current.replicationConfig.clusters.map(cluster => cluster.clusterName).sort().join('\n')) return 'deferred';
    }
    if (!current && kind !== 'namespace') return 'deferred';
    return 'ready';
  }

  private async validateReplicationFailoverLane(namespace: NamespaceRecord): Promise<void> {
    const activeCluster = namespace.replicationConfig.activeClusterName === this.host.localClusterName
      ? {
        initialFailoverVersion: this.host.initialFailoverVersion,
        failoverVersionIncrement: this.host.failoverVersionIncrement,
      }
      : (await this.host.listRemoteClusters(1_000, 0)).find(cluster =>
        cluster.clusterName === namespace.replicationConfig.activeClusterName);
    if (!activeCluster || activeCluster.failoverVersionIncrement !== this.host.failoverVersionIncrement ||
      namespace.failoverVersion % this.host.failoverVersionIncrement !==
        activeCluster.initialFailoverVersion % this.host.failoverVersionIncrement) {
      throw new TypeError('Cassandra replication snapshot failover version does not match the active cluster lane');
    }
  }

  private async replicationSnapshotReceiptStatement(
    shardId: number,
    key: WorkflowKey,
    senderClusterName: string,
    failoverVersion: number,
    snapshotSequence: number,
    clusterNames: readonly string[],
    activeClusterName: string,
  ): Promise<{ result?: 'stale'; statement?: CassandraStatement }> {
    const names = [...new Set([...clusterNames, this.host.localClusterName])];
    type SnapshotReceipt = Awaited<ReturnType<CassandraPrimaryReplicationInboundHost['replicationOutbox']['getSnapshotReceipt']>>;
    const receipts: Array<{
      source: string;
      row: SnapshotReceipt;
    }> = [];
    for (let offset = 0; offset < names.length; offset += replicationReadConcurrency) {
      const batch = names.slice(offset, offset + replicationReadConcurrency);
      receipts.push(...await Promise.all(batch.map(async source => ({
        source,
        row: await this.host.replicationOutbox.getSnapshotReceipt(shardId, key, source),
      }))));
    }
    const existingReceipts = receipts.filter((item): item is { source: string; row: NonNullable<SnapshotReceipt> } =>
      item.row !== undefined);
    existingReceipts.sort((left, right) => right.row.receipt.failoverVersion - left.row.receipt.failoverVersion ||
      right.row.receipt.snapshotSequence - left.row.receipt.snapshotSequence);
    const newest = existingReceipts[0];
    if (newest && failoverVersion < newest.row.receipt.failoverVersion) return { result: 'stale' };
    if (newest && failoverVersion === newest.row.receipt.failoverVersion) {
      if (senderClusterName === newest.source && snapshotSequence <= newest.row.receipt.snapshotSequence) {
        return { result: 'stale' };
      }
      if (senderClusterName !== newest.source && activeClusterName !== senderClusterName) return { result: 'stale' };
    }
    const current = existingReceipts.find(item => item.source === senderClusterName)?.row;
    const receipt: CassandraReplicationSnapshotReceipt = { sourceClusterName: senderClusterName, failoverVersion, snapshotSequence };
    return {
      statement: this.host.replicationOutbox.snapshotReceiptStatement(shardId, key, receipt, current?.payload),
    };
  }

  private async applyReplicatedWorkflowSnapshot(
    senderClusterName: string,
    namespace: NamespaceRecord,
    key: WorkflowKey,
    workflow: Record<string, unknown>,
    snapshot: Record<string, unknown>,
    snapshotSequence: number,
    shardId: number,
    clusters: readonly string[],
  ): Promise<'applied' | 'stale' | 'deferred'> {
    const kind = String(snapshot.kind);
    if (kind !== 'workflow' && kind !== 'workflow-expired') {
      throw new TypeError(`Cassandra replication snapshot kind ${kind} is not supported`);
    }
    if (snapshotSequence < 1) throw new RangeError('Cassandra workflow replication sequence must be positive');
    const receipt = await this.replicationSnapshotReceiptStatement(
      shardId, key, senderClusterName, namespace.failoverVersion, snapshotSequence, clusters,
      namespace.replicationConfig.activeClusterName,
    );
    if (receipt.result) return receipt.result;
    const rangeId = await this.host.requiredOwnedShardRangeId(shardId);
    if (kind === 'workflow-expired') {
      if (!await this.host.workflowRules.replaceWorkflowRuleApplications(key, [])) return 'deferred';
      await this.deleteReplicatedWorkflowExecution({ ...key, shardId }, rangeId, [receipt.statement!]);
      return 'applied';
    }

    if (!Array.isArray(snapshot.events) || !Array.isArray(snapshot.tasks)) {
      throw new TypeError('Cassandra workflow replication snapshot requires History events and tasks');
    }
    const nextEventId = replicationNumber(workflow.next_event_id, 'workflow.next_event_id', 2);
    const startFailoverVersion = workflow.start_failover_version === undefined || workflow.start_failover_version === null
      ? undefined : replicationNumber(workflow.start_failover_version, 'workflow.start_failover_version');
    const eventRows = snapshot.events.map((event, index) =>
      decodePortableReplicationRow(event, `events[${index}]`));
    eventRows.sort((left, right) => Number(left.event_id) - Number(right.event_id));
    if (eventRows.length !== nextEventId - 1 || eventRows.some((event, index) =>
      replicationNumber(event.event_id, `events[${index}].event_id`, 1) !== index + 1 ||
      !(event.event_data instanceof Uint8Array))) {
      throw new TypeError('Cassandra workflow replication snapshot History is incomplete');
    }
    const eventData = eventRows.map((row, index) => {
      const data = Buffer.from(row.event_data as Uint8Array);
      const event = temporal.api.history.v1.HistoryEvent.decode(data);
      if (cassandraInt64(event.eventId, `replication History event ${index + 1} ID`) !== BigInt(index + 1)) {
        throw new TypeError('Cassandra workflow replication History event ID does not match its row');
      }
      const storedVersion = cassandraInt64(event.version, `replication History event ${index + 1} version`);
      const version = storedVersion === 0n && startFailoverVersion !== undefined
        ? BigInt(startFailoverVersion) : storedVersion;
      const normalizedData = version === storedVersion ? data : temporal.api.history.v1.HistoryEvent.encode({
        ...event,
        version: version.toString(),
      } as unknown as Parameters<typeof temporal.api.history.v1.HistoryEvent.encode>[0]).finish();
      return { data: normalizedData, event, version };
    });
    if (eventData[0]!.event.eventType !== temporal.api.enums.v1.EventType.EVENT_TYPE_WORKFLOW_EXECUTION_STARTED) {
      throw new TypeError('Cassandra workflow replication History does not start with WorkflowExecutionStarted');
    }
    let previousVersion = eventData[0]!.version;
    for (const event of eventData.slice(1)) {
      if (event.version < previousVersion) throw new TypeError('Cassandra workflow replication History versions move backward');
      previousVersion = event.version;
    }

    const status = String(workflow.status) as WorkflowStatus;
    const validStatuses = new Set<WorkflowStatus>([
      'running', 'completed', 'failed', 'canceled', 'terminated', 'continued-as-new', 'timed-out', 'paused',
    ]);
    if (!validStatuses.has(status)) throw new TypeError('Cassandra workflow replication status is invalid');
    const transitionTarget = replicationJson(workflow.versioning_transition_target_json, 'workflow.versioning_transition_target_json');
    const transientTask = replicationJson(workflow.transient_workflow_task_json, 'workflow.transient_workflow_task_json');
    const reportedProblems = replicationJson(workflow.reported_problems_json, 'workflow.reported_problems_json');
    const workflowTaskHeartbeatStartedAt = workflow.workflow_task_heartbeat_started_at == null
      ? undefined
      : replicationNumber(workflow.workflow_task_heartbeat_started_at,
        'workflow.workflow_task_heartbeat_started_at');
    const decodedTarget = transitionTarget === undefined ? undefined : transitionTarget === null ? null : (() => {
      const target = replicationRecord(transitionTarget, 'workflow.versioning_transition_target_json');
      if (typeof target.deploymentName !== 'string' || typeof target.buildId !== 'string') {
        throw new TypeError('Cassandra workflow replication versioning target is invalid');
      }
      return { deploymentName: target.deploymentName, buildId: target.buildId };
    })();
    const record: CassandraDecodedWorkflowRecord = {
      ...key,
      historyShardId: shardId,
      workflowType: String(workflow.workflow_type ?? ''),
      taskQueue: String(workflow.task_queue ?? ''),
      stickyTaskQueue: String(workflow.sticky_task_queue ?? ''),
      stickyScheduleToStartTimeoutMs: replicationNumber(
        workflow.sticky_schedule_to_start_timeout_ms ?? 0, 'workflow.sticky_schedule_to_start_timeout_ms'),
      status,
      nextEventId,
      startTime: replicationNumber(workflow.start_time, 'workflow.start_time'),
      ...(startFailoverVersion === undefined ? {} : { startFailoverVersion }),
      executionTime: replicationNumber(workflow.execution_time, 'workflow.execution_time'),
      closeTime: workflow.close_time === null || workflow.close_time === undefined
        ? null : replicationNumber(workflow.close_time, 'workflow.close_time'),
      historySizeBytes: replicationNumber(workflow.history_size_bytes ?? 0, 'workflow.history_size_bytes'),
      ...(workflow.state_transition_count === null || workflow.state_transition_count === undefined ? {} : {
        stateTransitionCount: replicationNumber(workflow.state_transition_count, 'workflow.state_transition_count'),
      }),
      ...(snapshot.workflowTaskAttempt === undefined ? {} : {
        workflowTaskAttempt: replicationNumber(snapshot.workflowTaskAttempt, 'workflowTaskAttempt', 1),
      }),
      workflowTaskAttemptsSinceLastSuccess: replicationNumber(
        workflow.workflow_task_attempts_since_last_success ?? 0, 'workflow.workflow_task_attempts_since_last_success'),
      ...(workflowTaskHeartbeatStartedAt === undefined ? {} : { workflowTaskHeartbeatStartedAt }),
      reportedProblems: Array.isArray(reportedProblems) ? reportedProblems.map(String) : [],
      versioningRevisionNumber: replicationNumber(workflow.versioning_revision_number ?? 0,
        'workflow.versioning_revision_number'),
      versioningTransitionActive: workflow.versioning_transition_active === true ||
        Number(workflow.versioning_transition_active) === 1,
      ...(decodedTarget === undefined ? {} : { versioningTransitionTarget: decodedTarget }),
      ...(transientTask == null ? {} : {
        transientWorkflowTask: replicationRecord(
          transientTask, 'workflow.transient_workflow_task_json',
        ) as NonNullable<CassandraDecodedWorkflowRecord['transientWorkflowTask']>,
      }),
    };
    if (!record.workflowType || !record.taskQueue || typeof workflow.request_id !== 'string') {
      throw new TypeError('Cassandra workflow replication record is incomplete');
    }

    const rows = (property: string, required = true): Array<Record<string, unknown>> => {
      const value = snapshot[property];
      if (value === undefined && !required) return [];
      if (!Array.isArray(value)) throw new TypeError(`Cassandra workflow replication snapshot is missing ${property}`);
      const result = value.map((row, index) => decodePortableReplicationRow(row, `${property}[${index}]`));
      for (const row of result) {
        if (row.namespace_id !== key.namespaceId || row.workflow_id !== key.workflowId || row.run_id !== key.runId) {
          throw new TypeError(`Cassandra workflow replication snapshot contains unrelated ${property} data`);
        }
      }
      return result;
    };
    const activityStates = rows('activityExecutionStates');
    const heartbeats = rows('activityHeartbeats');
    const pauses = rows('activityPauseStates');
    const requests = rows('activityExecutionRequests');
    const activityOptions = rows('activityExecutionOptions');
    const scheduledOptions = rows('scheduledActivityOptions');
    const callbackRows = rows('callbackDeliveries', false);
    const workflowRuleApplicationRows = snapshot.workflowRuleApplications === undefined
      ? undefined : rows('workflowRuleApplications', false);
    const workflowRuleApplicationsByScheduledEventId = new Map<
      number,
      Array<{ ruleId: string; generation: string }>
    >();
    const workflowRuleApplicationTimesByScheduledEventId = new Map<number, number>();
    if (workflowRuleApplicationRows !== undefined) {
      const applications = workflowRuleApplicationRows.map((row, index) => {
        const ruleId = String(row.rule_id ?? '');
        if (!ruleId.trim()) throw new TypeError(`Cassandra replicated Workflow Rule application ${index} has no rule ID`);
        return {
          ruleId,
          scheduledEventId: replicationNumber(
            row.scheduled_event_id,
            `workflowRuleApplications[${index}].scheduled_event_id`,
            1,
          ),
          appliedAt: replicationNumber(row.applied_at, `workflowRuleApplications[${index}].applied_at`),
        };
      });
      const seenApplications = new Set<string>();
      for (const application of applications) {
        const identity = `${application.ruleId}\u0000${application.scheduledEventId}`;
        if (seenApplications.has(identity)) {
          throw new TypeError('Cassandra workflow replication snapshot contains a duplicate Workflow Rule application');
        }
        seenApplications.add(identity);
      }
      const ruleIds = [...new Set(applications.map(application => application.ruleId))];
      const rulesById = new Map<string, WorkflowRuleRecord | undefined>();
      for (let offset = 0; offset < ruleIds.length; offset += replicationReadConcurrency) {
        const rules = await Promise.all(ruleIds
          .slice(offset, offset + replicationReadConcurrency)
          .map(ruleId => this.host.workflowRules.getWorkflowRule(key.namespaceId, ruleId)));
        for (let index = 0; index < rules.length; index += 1) {
          rulesById.set(ruleIds[offset + index]!, rules[index]);
        }
      }
      if (applications.some(application => !rulesById.has(application.ruleId))) return 'deferred';
      for (const application of applications) {
        const rule = rulesById.get(application.ruleId)!;
        if (!rule.generation) throw new TypeError(`Cassandra Workflow Rule ${rule.ruleId} has no generation`);
        const markers = workflowRuleApplicationsByScheduledEventId.get(application.scheduledEventId) ?? [];
        markers.push({ ruleId: application.ruleId, generation: rule.generation });
        workflowRuleApplicationsByScheduledEventId.set(application.scheduledEventId, markers);
        workflowRuleApplicationTimesByScheduledEventId.set(
          application.scheduledEventId,
          Math.max(workflowRuleApplicationTimesByScheduledEventId.get(application.scheduledEventId) ?? 0,
            application.appliedAt),
        );
      }
    }

    const execution = await this.host.executions.getWorkflowExecution({ ...key, shardId });
    const currentExecution = await this.host.executions.getCurrentExecution({
      namespaceId: key.namespaceId, workflowId: key.workflowId, shardId,
    });
    const databaseRecordVersion = execution ? execution.databaseRecordVersion + 1n : 1n;
    if (databaseRecordVersion > 9_223_372_036_854_775_807n) {
      throw new RangeError('Cassandra workflow replication database record version is exhausted');
    }
    let maps = encodeCassandraWorkflowRecord(record, {
      historyShardCount: this.host.historyShardCount,
      databaseRecordVersion,
      workflowLastWriteVersion: eventData.at(-1)!.version,
      requestId: String(workflow.request_id),
    }).maps;
    const bufferedRows = snapshot.bufferedWorkflowEvents === undefined
      ? [] : Array.isArray(snapshot.bufferedWorkflowEvents)
        ? snapshot.bufferedWorkflowEvents.map((row, index) =>
          decodePortableReplicationRow(row, `bufferedWorkflowEvents[${index}]`))
        : (() => { throw new TypeError('Cassandra workflow replication bufferedWorkflowEvents must be an array'); })();
    bufferedRows.sort((left, right) => Number(left.sequence_id) - Number(right.sequence_id));
    const bufferedEvents = bufferedRows.map((row, index) => {
      if (row.namespace_id !== key.namespaceId || row.workflow_id !== key.workflowId || row.run_id !== key.runId ||
        replicationNumber(row.sequence_id, `bufferedWorkflowEvents[${index}].sequence_id`, 1) !== index + 1 ||
        !(row.event_data instanceof Uint8Array)) {
        throw new TypeError(`Cassandra workflow replication buffered event ${index} is invalid`);
      }
      const event = temporal.api.history.v1.HistoryEvent.decode(row.event_data);
      if (cassandraInt64(event.eventId, `bufferedWorkflowEvents[${index}].event_id`) !== 0n) {
        throw new TypeError(`Cassandra workflow replication buffered event ${index} must not have a History event ID`);
      }
      return event;
    });
    maps = {
      ...maps,
      bufferedEvents: bufferedEvents.length > 0 ? [{
        encoding_type: 'proto3',
        version: 1,
        data: temporal.api.history.v1.History.encode({ events: bufferedEvents }).finish(),
      }] : [],
    };
    for (const [index, row] of activityStates.entries()) {
      const decoded = replicationJson(row.state_json, `activityExecutionStates[${index}].state_json`);
      const state = replicationRecord(decoded, `activityExecutionStates[${index}].state_json`) as unknown as ActivityExecutionStateRecord;
      if (state.namespaceId !== key.namespaceId || state.workflowId !== key.workflowId || state.runId !== key.runId) {
        throw new TypeError('Cassandra replicated ActivityInfo belongs to another workflow');
      }
      maps = setCassandraActivityExecutionState(maps, state);
    }

    const extraStatements: CassandraStatement[] = [
      this.host.workflowVisibility.outboxStatement(shardId, key, databaseRecordVersion, record.startTime),
      workflowTimeSkippingIndexStatement(key, shardId,
        workflowTimeSkippingState(eventData.map(item => item.data)) === true &&
          (status === 'running' || status === 'paused')),
    ];
    // Written idempotently before the guarded create below (see workflowUpdateAdmissionPlan); the
    // previous run state, including its admission rows, is removed by deleteReplicatedWorkflowExecution.
    const replicatedAdmissions = workflowUpdateAdmissionsFromHistory(key, eventData.map(item => item.data))
      .map(admission => this.host.workflowUpdateAdmissionInsertStatement(admission));
    for (const [index, row] of heartbeats.entries()) {
      if (!(row.details instanceof Uint8Array)) throw new TypeError(`Cassandra replicated Activity heartbeat ${index} has no details`);
      const heartbeat: ActivityHeartbeatRecord = {
        details: Uint8Array.from(row.details),
        updatedAt: replicationNumber(row.updated_at, `activityHeartbeats[${index}].updated_at`),
        count: replicationNumber(row.heartbeat_count, `activityHeartbeats[${index}].heartbeat_count`),
      };
      extraStatements.push(this.host.activityMetadata.activityHeartbeatStatement(
        key, replicationNumber(row.scheduled_event_id, `activityHeartbeats[${index}].scheduled_event_id`, 1), heartbeat,
      ));
    }
    const pauseRecordsByScheduledEventId = new Map<number, ActivityPauseRecord>();
    for (const [index, row] of pauses.entries()) {
      const scheduledEventId = replicationNumber(row.scheduled_event_id,
        `activityPauseStates[${index}].scheduled_event_id`, 1);
      if (pauseRecordsByScheduledEventId.has(scheduledEventId)) {
        throw new TypeError(`Cassandra workflow replication snapshot contains duplicate Activity pause ${scheduledEventId}`);
      }
      const rawApplications = row.applied_workflow_rule_applications;
      if (rawApplications !== undefined && !Array.isArray(rawApplications)) {
        throw new TypeError(`Cassandra replicated Activity pause ${scheduledEventId} has invalid Workflow Rule markers`);
      }
      const embeddedApplications = (rawApplications as unknown[] | undefined)?.map(value => {
        if (!value || typeof value !== 'object' || Array.isArray(value)) {
          throw new TypeError(`Cassandra replicated Activity pause ${scheduledEventId} has an invalid Workflow Rule marker`);
        }
        const marker = value as Record<string, unknown>;
        const ruleId = String(marker.ruleId ?? '');
        if (!ruleId.trim() || marker.generation !== undefined && typeof marker.generation !== 'string') {
          throw new TypeError(`Cassandra replicated Activity pause ${scheduledEventId} has an invalid Workflow Rule marker`);
        }
        return {
          ruleId,
          ...(typeof marker.generation === 'string' ? { generation: marker.generation } : {}),
        };
      });
      const pause: ActivityPauseRecord = {
        ...key,
        scheduledEventId,
        paused: Number(row.paused) === 1 || row.paused === true,
        resetAttempts: Number(row.reset_attempts) === 1 || row.reset_attempts === true,
        pausedAt: replicationNumber(row.paused_at, `activityPauseStates[${index}].paused_at`),
        identity: String(row.identity ?? ''),
        reason: String(row.reason ?? ''),
        updatedAt: replicationNumber(row.updated_at, `activityPauseStates[${index}].updated_at`),
        ...(workflowRuleApplicationRows !== undefined
          ? { appliedWorkflowRuleApplications: workflowRuleApplicationsByScheduledEventId.get(scheduledEventId) ?? [] }
          : embeddedApplications === undefined ? {} : { appliedWorkflowRuleApplications: embeddedApplications }),
      };
      pauseRecordsByScheduledEventId.set(scheduledEventId, pause);
    }
    for (const [scheduledEventId, applications] of workflowRuleApplicationsByScheduledEventId) {
      if (pauseRecordsByScheduledEventId.has(scheduledEventId)) continue;
      const appliedAt = workflowRuleApplicationTimesByScheduledEventId.get(scheduledEventId) ?? 0;
      pauseRecordsByScheduledEventId.set(scheduledEventId, {
        ...key,
        scheduledEventId,
        paused: false,
        resetAttempts: false,
        pausedAt: 0,
        identity: '',
        reason: '',
        updatedAt: appliedAt,
        appliedWorkflowRuleApplications: applications,
      });
    }
    for (const pause of pauseRecordsByScheduledEventId.values()) {
      extraStatements.push(await this.host.activityMetadata.activityPauseStatement(pause, false));
    }
    for (const row of requests) {
      const requestType = String(row.request_type ?? '');
      const requestId = String(row.request_id ?? '');
      if (row.request_data instanceof Uint8Array) {
        extraStatements.push(this.host.activityMetadata.activityExecutionRequestDataStatement(
          key, requestType, requestId, row.request_data,
        ));
      } else {
        extraStatements.push(this.host.activityMetadata.activityExecutionRequestStatement(key, requestType, requestId));
      }
    }
    for (const [index, row] of activityOptions.entries()) {
      if (!(row.options_data instanceof Uint8Array)) throw new TypeError(`Cassandra replicated Activity options ${index} have no payload`);
      extraStatements.push(this.host.activityMetadata.activityExecutionOptionsStatement(key, row.options_data));
    }
    for (const [index, row] of scheduledOptions.entries()) {
      if (!(row.options_data instanceof Uint8Array)) throw new TypeError(`Cassandra replicated scheduled Activity options ${index} have no payload`);
      extraStatements.push(this.host.activityMetadata.scheduledActivityOptionsStatement(
        key, replicationNumber(row.scheduled_event_id, `scheduledActivityOptions[${index}].scheduled_event_id`, 1),
        row.options_data,
      ));
    }
    for (const [index, row] of activityStates.entries()) {
      const decoded = replicationRecord(
        replicationJson(row.state_json, `activityExecutionStates[${index}].state_json`),
        `activityExecutionStates[${index}].state_json`,
      );
      if (typeof decoded.workerTaskToken === 'string' && decoded.workerTaskToken) {
        extraStatements.push(this.host.activityMetadata.activityTaskTokenStatement(
          key, replicationNumber(decoded.scheduledEventId, `activityExecutionStates[${index}].scheduledEventId`, 1),
          decoded.workerTaskToken,
        ));
      }
    }

    const callbackIds = new Map<string, string>();
    for (const [index, row] of callbackRows.entries()) {
      const callback = replicationJson(row.callback_json, `callbackDeliveries[${index}].callback_json`);
      const callbackRecord = replicationRecord(callback, `callbackDeliveries[${index}].callback_json`);
      const trigger = String(row.trigger_kind) as CallbackTriggerKind;
      const taskId = await this.host.taskIds.allocate(shardId, rangeId);
      const created = this.host.callbackDeliveries.create(shardId, key, taskId, {
        callback: callbackRecord,
        trigger,
        registrationEventId: replicationNumber(row.registration_event_id, `callbackDeliveries[${index}].registration_event_id`, 1),
        callbackIndex: replicationNumber(row.callback_index, `callbackDeliveries[${index}].callback_index`),
        registrationTime: replicationNumber(row.registration_time, `callbackDeliveries[${index}].registration_time`),
        ...(row.update_id == null ? {} : { updateId: String(row.update_id) }),
        requestId: String(row.request_id ?? ''),
        state: String(row.state) as CallbackDeliveryRecord['state'],
        ...(row.trigger_event_id == null ? {} : {
          triggerEventId: replicationNumber(row.trigger_event_id, `callbackDeliveries[${index}].trigger_event_id`, 1),
        }),
        ...(row.next_attempt_schedule_time == null ? {} : {
          nextAttemptScheduleTime: replicationNumber(row.next_attempt_schedule_time,
            `callbackDeliveries[${index}].next_attempt_schedule_time`),
        }),
      });
      const restored = this.host.callbackDeliveries.updatedRow(created, {
        attempt: replicationNumber(row.attempt, `callbackDeliveries[${index}].attempt`),
        blockedReason: String(row.blocked_reason ?? ''),
        ...(row.last_attempt_complete_time == null ? {} : {
          lastAttemptCompleteTime: replicationNumber(row.last_attempt_complete_time,
            `callbackDeliveries[${index}].last_attempt_complete_time`),
        }),
        ...(row.last_attempt_failure_json == null ? {} : {
          lastAttemptFailure: replicationRecord(
            replicationJson(row.last_attempt_failure_json, `callbackDeliveries[${index}].last_attempt_failure_json`),
            `callbackDeliveries[${index}].last_attempt_failure_json`,
          ),
        }),
        ...(row.trigger_event_id == null ? {} : {
          triggerEventId: replicationNumber(row.trigger_event_id, `callbackDeliveries[${index}].trigger_event_id`, 1),
        }),
      });
      if (typeof row.id !== 'string' || !row.id) throw new TypeError(`Cassandra replicated callback ${index} has no ID`);
      callbackIds.set(row.id, restored.record.id);
      extraStatements.push(this.host.callbackDeliveries.insertStatement(restored));
      extraStatements.push(...this.host.callbackDeliveries.dueIndexStatements(undefined, restored));
    }

    const taskInputs: CassandraHistoryTaskInput[] = [];
    const taskKinds = new Set<TaskKind>([
      'workflow', 'workflow-query', 'activity', 'timer', 'timeout', 'child-start', 'child-close', 'parent-close',
      'external-signal', 'external-cancel', 'nexus', 'nexus-cancel', 'nexus-handler-callback', 'nexus-external',
      'nexus-external-cancel', 'nexus-http-callback',
    ]);
    for (const [index, row] of snapshot.tasks.map((item, taskIndex) =>
      decodePortableReplicationRow(item, `tasks[${taskIndex}]`)).entries()) {
      if (row.namespace_id !== key.namespaceId || row.workflow_id !== key.workflowId || row.run_id !== key.runId) {
        throw new TypeError(`Cassandra workflow replication task ${index} belongs to another execution`);
      }
      const kind = String(row.task_kind) as TaskKind;
      if (kind === 'worker-command') continue;
      if (!taskKinds.has(kind)) throw new TypeError(`Cassandra workflow replication task kind ${kind} is unsupported`);
      const scheduledEventId = replicationNumber(row.scheduled_event_id ?? 0,
        `tasks[${index}].scheduled_event_id`);
      const sourceCallbackId = row.callback_delivery_id == null ? undefined : String(row.callback_delivery_id);
      const callbackDeliveryId = sourceCallbackId === undefined ? undefined : callbackIds.get(sourceCallbackId);
      if (sourceCallbackId !== undefined && !callbackDeliveryId) {
        throw new TypeError(`Cassandra workflow replication task ${index} references an unknown callback`);
      }
      const task: NewTask = {
        ...key,
        kind,
        taskQueue: String(row.task_queue ?? ''),
        scheduledEventId,
        ...(row.poll_namespace_id && row.poll_namespace_id !== key.namespaceId
          ? { taskQueueNamespaceId: String(row.poll_namespace_id) } : {}),
        ...(row.available_at == null ? {} : { availableAt: replicationNumber(row.available_at, `tasks[${index}].available_at`) }),
        ...(row.attempt == null ? {} : { attempt: replicationNumber(row.attempt, `tasks[${index}].attempt`) }),
        ...(row.timeout_type == null ? {} : { timeoutType: String(row.timeout_type) as NonNullable<NewTask['timeoutType']> }),
        ...(row.trigger_event_id == null ? {} : { triggerEventId: replicationNumber(row.trigger_event_id, `tasks[${index}].trigger_event_id`, 1) }),
        ...(row.trigger_attempt == null ? {} : { triggerAttempt: replicationNumber(row.trigger_attempt, `tasks[${index}].trigger_attempt`) }),
        ...(row.query_id == null ? {} : { queryId: String(row.query_id) }),
        ...(callbackDeliveryId ? { callbackDeliveryId } : {}),
        ...(row.callback_delivery_attempt == null ? {} : {
          callbackDeliveryAttempt: replicationNumber(row.callback_delivery_attempt,
            `tasks[${index}].callback_delivery_attempt`),
        }),
        ...(row.reset_attempt == null ? {} : { resetAttempt: Number(row.reset_attempt) === 1 || row.reset_attempt === true }),
      };
      const taskId = await this.host.taskIds.allocate(shardId, rangeId);
      const taskVersion = row.task_version === undefined || row.task_version === null
        ? eventData[scheduledEventId - 1]?.version ?? eventData.at(-1)!.version
        : BigInt(replicationNumber(row.task_version, `tasks[${index}].task_version`));
      taskInputs.push(encodeCassandraWorkflowStartTask(task, taskId, taskVersion, record.startTime));
    }

    await this.deleteReplicatedWorkflowExecution({ ...key, shardId }, rangeId);
    await this.host.writeWorkflowUpdateAdmissionStatements(replicatedAdmissions);
    const expectedCurrentExecution = currentExecution && currentExecution.runId !== key.runId
      ? { kind: 'bypass' as const }
      : { kind: 'missing' as const };
    const transactionId = await this.host.taskIds.allocate(shardId, rangeId);
    const snapshotRecord = encodeCassandraWorkflowRecord(record, {
      historyShardCount: this.host.historyShardCount,
      databaseRecordVersion,
      workflowLastWriteVersion: eventData.at(-1)!.version,
      requestId: String(workflow.request_id),
    });
    const created = await this.host.executions.createWorkflowExecution({
      mutableState: {
        snapshot: { ...snapshotRecord, maps },
        expectedShardRangeId: rangeId,
        expectedCurrentExecution,
        ...(taskInputs.length ? { tasks: taskInputs } : {}),
        additionalStatements: [...extraStatements, receipt.statement!],
      },
      firstHistoryNode: {
        treeId: key.runId,
        nodeId: 1n,
        previousTransactionId: 0n,
        transactionId,
        events: eventData.map(item => item.data),
      },
    });
    if (!created.applied) {
      const rechecked = await this.host.replicationOutbox.getSnapshotReceipt(shardId, key, senderClusterName);
      if (rechecked && rechecked.receipt.snapshotSequence >= snapshotSequence &&
        rechecked.receipt.failoverVersion >= namespace.failoverVersion) return 'stale';
      return 'deferred';
    }
    this.host.workflowHistoryChanges.notify(key);
    this.host.workflowStateChanges.notify(key);
    return 'applied';
  }

  private async deleteReplicatedWorkflowExecution(
    key: CassandraWorkflowExecutionKey,
    rangeId: bigint,
    additionalStatements: readonly CassandraStatement[] = [],
  ): Promise<void> {
    const [execution, sidecarStatements, archived] = await Promise.all([
      this.host.executions.getWorkflowExecution(key),
      this.host.activityMetadata.replicationSidecarDeletionStatements(key),
      this.host.getArchivedWorkflowPayload(key),
    ]);
    if (!execution) {
      await this.host.executions.deleteHistoryTree(key.runId);
      const applied = await commitCassandraHistoryShardBatch(this.host.connection, key.shardId, rangeId, [
        ...sidecarStatements,
        ...additionalStatements,
        ...archivedWorkflowDeleteStatements(key.shardId, key),
        this.host.deleteReportedProblemsStatement(key),
        workflowTimeSkippingIndexStatement(key, key.shardId, false),
      ]);
      if (!applied) throw new Error('Cassandra replication receipt changed during workflow expiration');
      await this.host.deleteWorkflowUpdateAdmissionsAfterCommit(key);
      await this.host.removeArchivedWorkflowKeyIndex(key);
      if (archived?.complete) await this.host.removeArchivedWorkflowSortIndex(key, archived);
      return;
    }
    const tasks = await this.host.historyTasks.getTasksForWorkflow(key.shardId, key);
    const callbacks = await this.host.callbackDeliveries.listForWorkflow(key.shardId, key);
    await this.host.executions.deleteWorkflowExecution(key, rangeId, tasks, [
      ...tasks.flatMap(task => {
        const statement = this.host.historyTaskLeases.deleteStatementForTask(task);
        return statement ? [statement] : [];
      }),
      ...callbacks.flatMap(callback => this.host.callbackDeliveries.deleteStatements(callback)),
      ...sidecarStatements,
      ...additionalStatements,
      ...archivedWorkflowDeleteStatements(key.shardId, key),
      this.host.deleteReportedProblemsStatement(key),
      this.host.workflowVisibility.outboxStatement(key.shardId, key, execution.databaseRecordVersion + 1n),
    ]);
    await this.host.deleteWorkflowUpdateAdmissionsAfterCommit(key);
    await this.host.removeArchivedWorkflowKeyIndex(key);
    if (archived?.complete) await this.host.removeArchivedWorkflowSortIndex(key, archived);
    await this.host.executions.deleteHistoryTree(key.runId);
    this.host.workflowHistoryChanges.notify(key);
    this.host.workflowStateChanges.notify(key);
  }
}
