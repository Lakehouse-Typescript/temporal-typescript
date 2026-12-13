/**
 * Multi-cluster replication: the outbound replication outbox (workflow, namespace, CHASM and task
 * queue user data snapshots), its claim, complete and retry protocol, and applying snapshots
 * received from other clusters.
 *
 * Invariants: outbound snapshots are queued inside the transaction that made the change
 * (*InsideTransaction), so a change commits together with its replication record. Applying a
 * snapshot runs in one transaction.
 */
import { decodeHistoryEvent, durationMilliseconds, eventAttributes } from '../history/events.js';
import {
  decodeChasmNamespaceReplicationSnapshot,
  encodeChasmNamespaceReplicationSnapshot,
} from './chasm-replication.js';
import type {
  NamespaceRecord,
  ReplicationOutboxClaimResult,
  ReplicationOutboxRecord,
  InboundTaskQueueUserDataReplicationOutboxRecord,
  TaskQueueUserDataReplicationResult,
  WorkflowKey,
  ChasmNamespaceReplicationSnapshot,
} from '../domain.js';
import { workflowHistoryShardId } from '../history/history-shards.js';
import {
  namespaceReplicationTableSpecs,
  isRecord,
  decodeReplicationRow,
  decodeWorkflowHistoryBatches,
  validateReplicatedClusterSearchAttributes,
  validateReplicatedCustomSearchAttributeRow,
} from './sql-replication-rows.js';
import {
  type NamespaceRow,
  namespaceRecord,
  type ChasmExecutionRow,
  chasmExecutionRecord,
} from './sqlite-store-rows.js';
import type { SQLiteEventStoreHost } from './sqlite-store-host.js';
import { isDeletedNamespaceRename } from './deleted-namespace-name.js';

export interface ReplicationOutboxRow {
  id: number;
  peer_cluster_name: string;
  namespace_id: string;
  workflow_id: string;
  run_id: string;
  revision: number;
  snapshot_sequence: number;
  attempts: number;
  snapshot_json: string;
  lease_until: number | null;
}

export function encodeReplicationRow(row: Record<string, unknown>): Record<string, unknown> {
  return Object.fromEntries(Object.entries(row).map(([key, value]) => [
    key,
    Buffer.isBuffer(value) ? { __temporalBase64: value.toString('base64') } : value,
  ]));
}

/** Members of the owning store that this component reads; see SQLiteEventStoreHost. */
export type SQLiteReplicationStoreHost = Pick<SQLiteEventStoreHost,
  'db' | 'localClusterName' | 'initialFailoverVersion' | 'failoverVersionIncrement' | 'historyShardCount'
  | 'queueWorkerVersioningProjectionInsideTransaction'
  | 'rebuildWorkflowSearchAttributeValuesInsideTransaction' | 'clusterSearchAttributesInsideTransaction'
  | 'writeClusterSearchAttributesInsideTransaction' | 'listChasmNodes' | 'listChasmTasks'
  | 'validateChasmExecutionRecord' | 'validateChasmNode' | 'validateChasmTask'
  | 'upsertChasmNodeInsideTransaction' | 'replaceChasmVisibilityInsideTransaction'
  | 'insertChasmTaskInsideTransaction' | 'nextHistoryTaskId'
  | 'replaceWorkflowUpdateAdmissionsInsideTransaction' | 'indexWorkflowTaskStartedEventsInsideTransaction'
  | 'archiveWorkflowInsideTransaction'
>;

export class SQLiteReplicationStore {
  constructor(private readonly host: SQLiteReplicationStoreHost) {}

  claimReplicationOutboxWithDiagnostics(now: number, leaseMs: number): ReplicationOutboxClaimResult {
    return this.host.db.transaction(() => {
      const candidate = this.host.db.prepare(`SELECT * FROM replication_outbox
        WHERE available_at <= ? AND (lease_until IS NULL OR lease_until <= ?)
        ORDER BY available_at, id LIMIT 1`).get(now, now) as ReplicationOutboxRow | undefined;
      if (!candidate) return { failures: 0 };
      const leaseUntil = now + leaseMs;
      const claimed = this.host.db.prepare(`UPDATE replication_outbox SET lease_until = ?
        WHERE id = ? AND revision = ? AND (lease_until IS NULL OR lease_until <= ?)`)
        .run(leaseUntil, candidate.id, candidate.revision, now);
      if (!claimed.changes) return { failures: 0 };
      return { item: {
        id: candidate.id,
        peerClusterName: candidate.peer_cluster_name,
        namespaceId: candidate.namespace_id,
        workflowId: candidate.workflow_id,
        runId: candidate.run_id,
        revision: candidate.revision,
        snapshotSequence: candidate.snapshot_sequence,
        attempts: candidate.attempts,
        snapshotJson: candidate.snapshot_json,
        leaseUntil,
      }, failures: 0 };
    })();
  }

  claimReplicationOutbox(now: number, leaseMs: number): ReplicationOutboxRecord | undefined {
    return this.claimReplicationOutboxWithDiagnostics(now, leaseMs).item;
  }

  completeReplicationOutbox(id: number, revision: number, leaseUntil: number): boolean {
    return this.host.db.prepare('DELETE FROM replication_outbox WHERE id = ? AND revision = ? AND lease_until = ?')
      .run(id, revision, leaseUntil).changes > 0;
  }

  retryReplicationOutbox(id: number, revision: number, leaseUntil: number, availableAt: number, error: string): boolean {
    return this.host.db.prepare(`UPDATE replication_outbox SET attempts = attempts + 1, available_at = ?,
      lease_until = NULL, last_error = ? WHERE id = ? AND revision = ? AND lease_until = ?`)
      .run(availableAt, error.slice(0, 2000), id, revision, leaseUntil).changes > 0;
  }

  queueTaskQueueUserDataReplication(
    namespaceId: string,
    taskQueue: string,
    sourceVersion: number,
    dataBase64: string,
  ): TaskQueueUserDataReplicationResult {
    if (!namespaceId.trim() || !taskQueue.trim() || !Number.isSafeInteger(sourceVersion) || sourceVersion < 1 ||
      typeof dataBase64 !== 'string' || Buffer.from(dataBase64, 'base64').toString('base64') !== dataBase64) {
      throw new Error('Task queue user data replication input is invalid');
    }
    return this.host.db.transaction(() => {
      const row = this.host.db.prepare('SELECT * FROM namespaces WHERE id = ?').get(namespaceId) as NamespaceRow | undefined;
      if (!row) return 'ignored';
      const namespace = namespaceRecord(row);
      if (!namespace.isGlobalNamespace) return 'ignored';
      if (namespace.replicationConfig.activeClusterName !== this.host.localClusterName) return 'deferred';
      if (!namespace.replicationConfig.clusters.some(cluster => cluster.clusterName === this.host.localClusterName)) {
        throw new Error('Active cluster is not a member of the global namespace');
      }
      this.host.db.prepare(`INSERT OR IGNORE INTO task_queue_user_data_replication_sources(
        namespace_id, task_queue, source_version
      ) VALUES (?, ?, 0)`).run(namespaceId, taskQueue);
      const source = this.host.db.prepare(`SELECT source_version FROM task_queue_user_data_replication_sources
        WHERE namespace_id = ? AND task_queue = ?`).get(namespaceId, taskQueue) as { source_version: number };
      if (sourceVersion <= source.source_version) return 'stale';
      this.host.db.prepare(`UPDATE task_queue_user_data_replication_sources SET source_version = ?
        WHERE namespace_id = ? AND task_queue = ?`).run(sourceVersion, namespaceId, taskQueue);
      const snapshot = {
        schemaVersion: 1,
        kind: 'task-queue-user-data',
        sourceClusterName: this.host.localClusterName,
        namespace,
        taskQueue,
        userDataBase64: dataBase64,
      };
      for (const cluster of namespace.replicationConfig.clusters) {
        if (cluster.clusterName === this.host.localClusterName) continue;
        this.enqueueReplicationSnapshotInsideTransaction(
          cluster.clusterName, namespaceId, '', taskQueue, snapshot,
        );
      }
      return 'queued';
    }).immediate();
  }

  claimInboundTaskQueueUserDataReplicationOutbox(
    now: number,
    leaseMs: number,
    limit: number,
  ): InboundTaskQueueUserDataReplicationOutboxRecord[] {
    return this.host.db.transaction(() => {
      const rows = this.host.db.prepare(`SELECT * FROM inbound_task_queue_user_data_replication_outbox
        WHERE available_at <= ? AND (lease_until IS NULL OR lease_until <= ?)
        ORDER BY available_at, namespace_id, task_queue LIMIT ?`)
        .all(now, now, Math.max(1, Math.min(500, limit))) as Array<{
          namespace_id: string;
          task_queue: string;
          revision: number;
          data_base64: string;
          attempts: number;
        }>;
      const claim = this.host.db.prepare(`UPDATE inbound_task_queue_user_data_replication_outbox SET lease_until = ?
        WHERE namespace_id = ? AND task_queue = ? AND revision = ?
          AND (lease_until IS NULL OR lease_until <= ?)`);
      const leaseUntil = now + leaseMs;
      const claimed: InboundTaskQueueUserDataReplicationOutboxRecord[] = [];
      for (const row of rows) {
        if (claim.run(leaseUntil, row.namespace_id, row.task_queue, row.revision, now).changes !== 1) continue;
        claimed.push({
          namespaceId: row.namespace_id,
          taskQueue: row.task_queue,
          revision: row.revision,
          dataBase64: row.data_base64,
          attempts: row.attempts,
          leaseUntil,
        });
      }
      return claimed;
    }).immediate();
  }

  completeInboundTaskQueueUserDataReplicationOutbox(
    namespaceId: string,
    taskQueue: string,
    revision: number,
    leaseUntil: number,
  ): boolean {
    return this.host.db.prepare(`DELETE FROM inbound_task_queue_user_data_replication_outbox
      WHERE namespace_id = ? AND task_queue = ? AND revision = ? AND lease_until = ?`)
      .run(namespaceId, taskQueue, revision, leaseUntil).changes === 1;
  }

  retryInboundTaskQueueUserDataReplicationOutbox(
    namespaceId: string,
    taskQueue: string,
    revision: number,
    leaseUntil: number,
    availableAt: number,
    error: string,
  ): boolean {
    return this.host.db.prepare(`UPDATE inbound_task_queue_user_data_replication_outbox
      SET attempts = attempts + 1, available_at = ?, lease_until = NULL, last_error = ?
      WHERE namespace_id = ? AND task_queue = ? AND revision = ? AND lease_until = ?`)
      .run(availableAt, error.slice(0, 2000), namespaceId, taskQueue, revision, leaseUntil).changes === 1;
  }

  applyReplicationSnapshot(
    senderClusterName: string,
    snapshot: unknown,
    snapshotSequence = 0,
  ): 'applied' | 'stale' | 'deferred' {
    if (!Number.isSafeInteger(snapshotSequence) || snapshotSequence < 0) {
      throw new Error('Replication snapshot sequence is invalid');
    }
    return this.host.db.transaction(() => this.applyReplicationSnapshotInsideTransaction(
      senderClusterName,
      snapshot,
      snapshotSequence,
    ))();
  }

  private enqueueReplicationSnapshotInsideTransaction(
    peerClusterName: string,
    namespaceId: string,
    workflowId: string,
    runId: string,
    snapshot: unknown,
  ): void {
    const now = Date.now();
    this.host.db.prepare(`INSERT INTO replication_outbox_sequences(
      peer_cluster_name, namespace_id, workflow_id, run_id, sequence
    ) VALUES (?, ?, ?, ?, 1)
    ON CONFLICT(peer_cluster_name, namespace_id, workflow_id, run_id) DO UPDATE SET
      sequence = replication_outbox_sequences.sequence + 1`)
      .run(peerClusterName, namespaceId, workflowId, runId);
    const sequence = (this.host.db.prepare(`SELECT sequence FROM replication_outbox_sequences
      WHERE peer_cluster_name = ? AND namespace_id = ? AND workflow_id = ? AND run_id = ?`)
      .get(peerClusterName, namespaceId, workflowId, runId) as { sequence: number }).sequence;
    this.host.db.prepare(`INSERT INTO replication_outbox(
      peer_cluster_name, namespace_id, workflow_id, run_id, revision, snapshot_sequence, attempts,
      snapshot_json, available_at, lease_until, last_error, created_at
    ) VALUES (?, ?, ?, ?, 1, ?, 0, ?, ?, NULL, NULL, ?)
    ON CONFLICT(peer_cluster_name, namespace_id, workflow_id, run_id) DO UPDATE SET
      revision = replication_outbox.revision + 1,
      snapshot_sequence = excluded.snapshot_sequence,
      snapshot_json = excluded.snapshot_json,
      available_at = excluded.available_at,
      lease_until = NULL,
      last_error = NULL`)
      .run(peerClusterName, namespaceId, workflowId, runId, sequence, JSON.stringify(snapshot), now, now);
  }

  queueNamespaceReplicationInsideTransaction(namespaceId: string, allowFailoverUpdate = false): void {
    const row = this.host.db.prepare('SELECT * FROM namespaces WHERE id = ?').get(namespaceId) as NamespaceRow | undefined;
    if (!row) return;
    const namespace = namespaceRecord(row);
    if (!namespace.isGlobalNamespace) {
      this.host.db.prepare('DELETE FROM replication_outbox WHERE namespace_id = ?').run(namespaceId);
      return;
    }
    if (namespace.replicationConfig.activeClusterName !== this.host.localClusterName && !allowFailoverUpdate) return;
    const peers = namespace.replicationConfig.clusters
      .map(cluster => cluster.clusterName)
      .filter(clusterName => clusterName !== this.host.localClusterName);
    if (!peers.length) {
      this.host.db.prepare('DELETE FROM replication_outbox WHERE namespace_id = ?').run(namespaceId);
      return;
    }
    this.host.db.prepare(`DELETE FROM replication_outbox WHERE namespace_id = ?
      AND peer_cluster_name NOT IN (${peers.map(() => '?').join(', ')})`)
      .run(namespaceId, ...peers);
    const snapshot = {
      schemaVersion: 1,
      kind: 'namespace',
      sourceClusterName: this.host.localClusterName,
      namespace,
      namespaceResources: this.namespaceReplicationResourcesInsideTransaction(namespaceId),
      namespaceLifecycle: this.host.db.prepare('SELECT * FROM namespace_lifecycle WHERE namespace_id = ?')
        .get(namespaceId) as Record<string, unknown> | undefined,
    };
    for (const peer of peers) this.enqueueReplicationSnapshotInsideTransaction(peer, namespaceId, '', '', snapshot);
  }

  queueWorkflowReplicationInsideTransaction(key: WorkflowKey): void {
    const namespaceRow = this.host.db.prepare('SELECT * FROM namespaces WHERE id = ?').get(key.namespaceId) as NamespaceRow | undefined;
    if (!namespaceRow) return;
    const namespace = namespaceRecord(namespaceRow);
    if (!namespace.isGlobalNamespace || namespace.replicationConfig.activeClusterName !== this.host.localClusterName) return;
    const snapshot = this.workflowReplicationSnapshotInsideTransaction(key, namespace);
    if (!snapshot) return;
    for (const cluster of namespace.replicationConfig.clusters) {
      if (cluster.clusterName === this.host.localClusterName) continue;
      this.enqueueReplicationSnapshotInsideTransaction(
        cluster.clusterName,
        key.namespaceId,
        key.workflowId,
        key.runId,
        snapshot,
      );
    }
  }

  queueWorkflowDeletionReplicationInsideTransaction(key: WorkflowKey): void {
    const namespaceRow = this.host.db.prepare('SELECT * FROM namespaces WHERE id = ?').get(key.namespaceId) as NamespaceRow | undefined;
    if (!namespaceRow) return;
    const namespace = namespaceRecord(namespaceRow);
    if (!namespace.isGlobalNamespace || namespace.replicationConfig.activeClusterName !== this.host.localClusterName) return;
    const workflow = this.host.db.prepare(`SELECT * FROM archived_workflow_executions
      WHERE namespace_id = ? AND workflow_id = ? AND run_id = ?`)
      .get(key.namespaceId, key.workflowId, key.runId) as Record<string, unknown> | undefined;
    if (!workflow) return;
    const events = (this.host.db.prepare(`SELECT event_id, event_data FROM archived_workflow_events
      WHERE namespace_id = ? AND workflow_id = ? AND run_id = ? ORDER BY event_id`)
      .all(key.namespaceId, key.workflowId, key.runId) as Array<Record<string, unknown>>)
      .map(encodeReplicationRow);
    const historyBatches = (this.host.db.prepare(`SELECT first_event_id, last_event_id FROM archived_workflow_history_batches
      WHERE namespace_id = ? AND workflow_id = ? AND run_id = ? ORDER BY first_event_id`)
      .all(key.namespaceId, key.workflowId, key.runId) as Array<Record<string, unknown>>)
      .map(encodeReplicationRow);
    const snapshot = {
      schemaVersion: 1,
      kind: 'workflow-deleted',
      sourceClusterName: this.host.localClusterName,
      namespace,
      namespaceLifecycle: this.host.db.prepare('SELECT * FROM namespace_lifecycle WHERE namespace_id = ?')
        .get(key.namespaceId) as Record<string, unknown> | undefined,
      workflow: encodeReplicationRow(workflow),
      events,
      historyBatches,
    };
    for (const cluster of namespace.replicationConfig.clusters) {
      if (cluster.clusterName === this.host.localClusterName) continue;
      this.enqueueReplicationSnapshotInsideTransaction(
        cluster.clusterName,
        key.namespaceId,
        key.workflowId,
        key.runId,
        snapshot,
      );
    }
  }

  queueWorkflowExpirationReplicationInsideTransaction(key: WorkflowKey): void {
    const namespaceRow = this.host.db.prepare('SELECT * FROM namespaces WHERE id = ?').get(key.namespaceId) as NamespaceRow | undefined;
    if (!namespaceRow) return;
    const namespace = namespaceRecord(namespaceRow);
    if (!namespace.isGlobalNamespace || namespace.replicationConfig.activeClusterName !== this.host.localClusterName) return;
    const snapshot = {
      schemaVersion: 1,
      kind: 'workflow-expired',
      sourceClusterName: this.host.localClusterName,
      namespace,
      namespaceLifecycle: this.host.db.prepare('SELECT * FROM namespace_lifecycle WHERE namespace_id = ?')
        .get(key.namespaceId) as Record<string, unknown> | undefined,
      workflow: encodeReplicationRow({
        namespace_id: key.namespaceId,
        workflow_id: key.workflowId,
        run_id: key.runId,
      }),
      events: [],
    };
    for (const cluster of namespace.replicationConfig.clusters) {
      if (cluster.clusterName === this.host.localClusterName) continue;
      this.enqueueReplicationSnapshotInsideTransaction(
        cluster.clusterName,
        key.namespaceId,
        key.workflowId,
        key.runId,
        snapshot,
      );
    }
  }

  private workflowReplicationSnapshotInsideTransaction(
    key: WorkflowKey,
    namespace: NamespaceRecord,
  ): Record<string, unknown> | undefined {
    const workflow = this.host.db.prepare(`SELECT * FROM workflow_executions
      WHERE namespace_id = ? AND workflow_id = ? AND run_id = ?`)
      .get(key.namespaceId, key.workflowId, key.runId) as Record<string, unknown> | undefined;
    if (!workflow) return undefined;
    const readRows = (table: string): Record<string, unknown>[] =>
      (this.host.db.prepare(`SELECT * FROM ${table} WHERE namespace_id = ? AND workflow_id = ? AND run_id = ?`)
        .all(key.namespaceId, key.workflowId, key.runId) as Array<Record<string, unknown>>)
        .map(encodeReplicationRow);
    const tasks = (this.host.db.prepare(`SELECT * FROM tasks
      WHERE namespace_id = ? AND workflow_id = ? AND run_id = ?
        AND task_kind NOT IN ('workflow-query', 'worker-command')`)
      .all(key.namespaceId, key.workflowId, key.runId) as Array<Record<string, unknown>>)
      .map(row => encodeReplicationRow({
        ...row,
        state: row.state === 'leased' ? 'queued' : row.state,
        task_token: null,
        lease_owner: null,
        lease_until: null,
        started_event_id: row.state === 'leased' ? null : row.started_event_id,
      }));
    const events = (this.host.db.prepare(`SELECT event_id, event_data FROM workflow_events
      WHERE namespace_id = ? AND workflow_id = ? AND run_id = ? ORDER BY event_id`)
      .all(key.namespaceId, key.workflowId, key.runId) as Array<Record<string, unknown>>)
      .map(encodeReplicationRow);
    const historyBatches = (this.host.db.prepare(`SELECT first_event_id, last_event_id FROM workflow_history_batches
      WHERE namespace_id = ? AND workflow_id = ? AND run_id = ? ORDER BY first_event_id`)
      .all(key.namespaceId, key.workflowId, key.runId) as Array<Record<string, unknown>>)
      .map(encodeReplicationRow);
    const bufferedWorkflowEvents = (this.host.db.prepare(`SELECT sequence_id, event_data FROM workflow_buffered_events
      WHERE namespace_id = ? AND workflow_id = ? AND run_id = ? ORDER BY sequence_id`)
      .all(key.namespaceId, key.workflowId, key.runId) as Array<Record<string, unknown>>)
      .map(encodeReplicationRow);
    return {
      schemaVersion: 1,
      kind: 'workflow',
      sourceClusterName: this.host.localClusterName,
      namespace,
      namespaceLifecycle: this.host.db.prepare('SELECT * FROM namespace_lifecycle WHERE namespace_id = ?')
        .get(key.namespaceId) as Record<string, unknown> | undefined,
      workflow: encodeReplicationRow(workflow),
      events,
      historyBatches,
      bufferedWorkflowEvents,
      tasks,
      activityHeartbeats: readRows('activity_heartbeats'),
      activityPauseStates: readRows('activity_pause_states'),
      activityExecutionStates: readRows('activity_execution_states'),
      activityExecutionRequests: readRows('activity_execution_requests'),
      activityExecutionOptions: readRows('activity_execution_options'),
      scheduledActivityOptions: readRows('scheduled_activity_options'),
      callbackDeliveries: readRows('callback_deliveries').map(row => ({
        ...row,
        lease_owner: null,
        lease_until: null,
      })),
      workflowRuleApplications: readRows('workflow_rule_applications'),
      timeSkippingEnabled: Boolean(this.host.db.prepare(`SELECT 1 FROM workflow_time_skipping
        WHERE namespace_id = ? AND workflow_id = ? AND run_id = ?`)
        .get(key.namespaceId, key.workflowId, key.runId)),
    };
  }

  private namespaceReplicationResourcesInsideTransaction(namespaceId: string): Record<string, unknown> {
    return {
      ...Object.fromEntries(namespaceReplicationTableSpecs.map(spec => [
        spec.property,
        (this.host.db.prepare(`SELECT * FROM ${spec.table} WHERE namespace_id = ? ORDER BY ${spec.primaryKey.map(column => `"${column}"`).join(', ')}`)
          .all(namespaceId) as Array<Record<string, unknown>>).map(encodeReplicationRow),
      ])),
      chasmExecutions: encodeChasmNamespaceReplicationSnapshot(
        this.chasmNamespaceReplicationSnapshotInsideTransaction(namespaceId),
      ),
      clusterSearchAttributes: this.host.clusterSearchAttributesInsideTransaction(),
    };
  }

  private chasmNamespaceReplicationSnapshotInsideTransaction(namespaceId: string): ChasmNamespaceReplicationSnapshot {
    const executions = this.host.db.prepare(`SELECT * FROM chasm_executions WHERE namespace_id = ?
      ORDER BY archetype_id, business_id, start_time, run_id`).all(namespaceId) as ChasmExecutionRow[];
    return {
      executions: executions.map(row => {
        const record = chasmExecutionRecord(row);
        const key = {
          namespaceId: record.namespaceId,
          businessId: record.businessId,
          archetypeId: record.archetypeId,
          runId: record.runId,
        };
        const visibilityRow = this.host.db.prepare(`SELECT memo, search_attributes_json, search_attribute_types_json
          FROM chasm_execution_visibility WHERE namespace_id = ? AND archetype_id = ? AND business_id = ? AND run_id = ?`)
          .get(key.namespaceId, key.archetypeId, key.businessId, key.runId) as {
            memo: Uint8Array | null;
            search_attributes_json: string | null;
            search_attribute_types_json: string | null;
          } | undefined;
        const updateRequests = this.host.db.prepare(`SELECT request_id, run_id, created FROM chasm_update_requests
          WHERE namespace_id = ? AND archetype_id = ? AND business_id = ? AND run_id = ? ORDER BY request_id`)
          .all(key.namespaceId, key.archetypeId, key.businessId, key.runId) as Array<{
            request_id: string;
            run_id: string;
            created: number;
          }>;
        const searchAttributes = visibilityRow?.search_attributes_json
          ? JSON.parse(visibilityRow.search_attributes_json) as Record<string, unknown> : {};
        const searchAttributeTypes = visibilityRow?.search_attribute_types_json
          ? JSON.parse(visibilityRow.search_attribute_types_json) as Record<string, number> : {};
        if (Object.keys(searchAttributeTypes).length === 0 && Object.keys(searchAttributes).length > 0) {
          const indexedTypes = this.host.db.prepare(`SELECT DISTINCT attribute_name, attribute_type
            FROM chasm_search_attribute_values WHERE namespace_id = ? AND archetype_id = ? AND business_id = ? AND run_id = ?`)
            .all(key.namespaceId, key.archetypeId, key.businessId, key.runId) as Array<{
              attribute_name: string;
              attribute_type: number;
            }>;
          for (const indexedType of indexedTypes) searchAttributeTypes[indexedType.attribute_name] = indexedType.attribute_type;
        }
        return {
          record,
          nodes: this.host.listChasmNodes(key),
          tasks: this.host.listChasmTasks(key).filter(task => task.state !== 'completed').map(task => {
            const { leaseOwner: _leaseOwner, leaseUntil: _leaseUntil, ...queued } = task;
            return { ...queued, state: 'queued' as const };
          }),
          ...(visibilityRow ? { visibility: {
            ...(visibilityRow.memo === null ? {} : { memo: new Uint8Array(visibilityRow.memo) }),
            searchAttributes,
            searchAttributeTypes,
          } } : {}),
          updateRequests: updateRequests.map(request => ({
            ...key,
            requestId: request.request_id,
            runId: request.run_id,
            created: request.created !== 0,
          })),
        };
      }),
    };
  }

  private applyReplicationSnapshotInsideTransaction(
    senderClusterName: string,
    value: unknown,
    snapshotSequence: number,
  ): 'applied' | 'stale' | 'deferred' {
    if (!isRecord(value) || value.schemaVersion !== 1 ||
      (value.kind !== 'namespace' && value.kind !== 'workflow' && value.kind !== 'workflow-deleted' &&
        value.kind !== 'workflow-expired' && value.kind !== 'task-queue-user-data') ||
      value.sourceClusterName !== senderClusterName || !isRecord(value.namespace)) {
      throw new Error('Replication snapshot has an unsupported shape or sender');
    }
    const namespace = value.namespace;
    const namespaceId = String(namespace.id ?? '');
    const namespaceName = String(namespace.name ?? '');
    const replicationConfigValue = namespace.replicationConfig;
    if (!namespaceId || !namespaceName || !isRecord(replicationConfigValue) ||
      !Array.isArray(replicationConfigValue.clusters)) {
      throw new Error('Replication snapshot namespace metadata is incomplete');
    }
    const clusters = replicationConfigValue.clusters.map(cluster => {
      if (!isRecord(cluster) || typeof cluster.clusterName !== 'string' || !cluster.clusterName.trim()) {
        throw new Error('Replication snapshot contains an invalid cluster name');
      }
      return { clusterName: cluster.clusterName.trim() };
    });
    const clusterNames = clusters.map(cluster => cluster.clusterName);
    const activeClusterName = String(replicationConfigValue.activeClusterName ?? '');
    const failoverVersion = Number(namespace.failoverVersion);
    if (namespace.isGlobalNamespace !== true || !clusterNames.includes(senderClusterName) ||
      !clusterNames.includes(activeClusterName) ||
      new Set(clusterNames).size !== clusterNames.length || !Number.isSafeInteger(failoverVersion) || failoverVersion < 1) {
      throw new Error('Replication snapshot namespace membership or failover version is invalid');
    }
    const activeClusterInfo = activeClusterName === this.host.localClusterName
      ? { initial_failover_version: this.host.initialFailoverVersion, failover_version_increment: this.host.failoverVersionIncrement }
      : this.host.db.prepare(`SELECT initial_failover_version, failover_version_increment FROM remote_clusters
          WHERE cluster_name = ?`).get(activeClusterName) as {
            initial_failover_version: number;
            failover_version_increment: number;
          } | undefined;
    if (!activeClusterInfo || activeClusterInfo.failover_version_increment !== this.host.failoverVersionIncrement ||
      failoverVersion % this.host.failoverVersionIncrement !==
        activeClusterInfo.initial_failover_version % this.host.failoverVersionIncrement) {
      throw new Error('Replication snapshot failover version does not match the active cluster lane');
    }
    const hasFailoverHistoryEntry = Array.isArray(namespace.failoverHistory) && namespace.failoverHistory.some(entry =>
      isRecord(entry) && Number(entry.failoverVersion) === failoverVersion &&
      Number.isSafeInteger(Number(entry.failoverTime)) && Number(entry.failoverTime) >= 0);
    if (value.kind === 'task-queue-user-data' &&
      (typeof value.taskQueue !== 'string' || !value.taskQueue || typeof value.userDataBase64 !== 'string' ||
        Buffer.from(value.userDataBase64, 'base64').toString('base64') !== value.userDataBase64 || snapshotSequence < 1)) {
      throw new Error('Task queue user data replication snapshot is incomplete');
    }
    if (value.kind !== 'namespace' && value.kind !== 'task-queue-user-data' &&
      (!isRecord(value.workflow) || !Array.isArray(value.events) ||
      (value.kind === 'workflow' && !Array.isArray(value.tasks)) ||
      (value.kind === 'workflow-expired' && value.events.length !== 0))) {
      throw new Error('Workflow replication snapshot is incomplete');
    }

    const currentRow = this.host.db.prepare('SELECT * FROM namespaces WHERE id = ?').get(namespaceId) as NamespaceRow | undefined;
    const current = currentRow ? namespaceRecord(currentRow) : undefined;
    if (current) {
      if (value.kind === 'namespace') {
        if (current.isGlobalNamespace) {
          if (failoverVersion < current.failoverVersion ||
            !current.replicationConfig.clusters.some(cluster => cluster.clusterName === senderClusterName)) return 'stale';
          const senderIsCurrentActive = current.replicationConfig.activeClusterName === senderClusterName;
          if (failoverVersion === current.failoverVersion) {
            if (!senderIsCurrentActive) return 'stale';
            if (activeClusterName !== current.replicationConfig.activeClusterName) {
              throw new Error('A namespace failover must advance the failover version');
            }
          } else {
            const currentMembers = current.replicationConfig.clusters.map(cluster => cluster.clusterName).sort();
            const incomingMembers = clusterNames.slice().sort();
            if (activeClusterName === current.replicationConfig.activeClusterName || !hasFailoverHistoryEntry ||
              currentMembers.join('\n') !== incomingMembers.join('\n')) {
              throw new Error('A namespace failover requires an advancing version, failover record, and unchanged membership');
            }
            if (!senderIsCurrentActive && activeClusterName !== senderClusterName) return 'stale';
          }
        } else if (current.replicationConfig.activeClusterName !== senderClusterName && activeClusterName !== senderClusterName) {
          throw new Error('Only the local namespace active cluster can promote it to global');
        }
      } else {
        if (!current.isGlobalNamespace) return 'deferred';
        if (!current.replicationConfig.clusters.some(cluster => cluster.clusterName === this.host.localClusterName)) return 'stale';
        if (!current.replicationConfig.clusters.some(cluster => cluster.clusterName === senderClusterName)) return 'stale';
        if (current.replicationConfig.activeClusterName !== senderClusterName) {
          if (failoverVersion > current.failoverVersion && activeClusterName === senderClusterName) return 'deferred';
          return 'stale';
        }
        if (failoverVersion < current.failoverVersion) return 'stale';
        if (failoverVersion > current.failoverVersion) return 'deferred';
        if (activeClusterName !== current.replicationConfig.activeClusterName) return 'stale';
        if ((value.kind === 'workflow' || value.kind === 'task-queue-user-data') &&
          clusterNames.slice().sort().join('\n') !== current.replicationConfig.clusters
          .map(cluster => cluster.clusterName).sort().join('\n')) return 'deferred';
      }
      const tombstoneRename = Number(namespace.state) === 3 && isDeletedNamespaceRename(namespaceId, current.name, namespaceName);
      if (current.name !== namespaceName && !tombstoneRename) {
        if (value.kind !== 'namespace') return 'stale';
        throw new Error('Replication snapshot namespace ID conflicts with a local namespace');
      }
    } else if (activeClusterName !== senderClusterName) {
      if (value.kind !== 'namespace') return 'deferred';
      throw new Error('A global namespace must first be replicated from its active cluster');
    }
    if (value.kind === 'namespace' && !clusterNames.includes(this.host.localClusterName)) {
      if (current?.isGlobalNamespace && !current.replicationConfig.clusters.some(cluster => cluster.clusterName === this.host.localClusterName)) {
        return 'stale';
      }
      throw new Error('Replication snapshot does not include the local cluster');
    }

    const snapshotWorkflow = value.kind === 'namespace' || value.kind === 'task-queue-user-data'
      ? undefined : decodeReplicationRow(value.workflow);
    const snapshotWorkflowId = String(snapshotWorkflow?.workflow_id ?? '');
    const snapshotRunId = value.kind === 'task-queue-user-data' ? String(value.taskQueue) :
      String(snapshotWorkflow?.run_id ?? '');
    if (value.kind !== 'namespace' && value.kind !== 'task-queue-user-data' &&
      (!snapshotWorkflowId || !snapshotRunId || snapshotWorkflow?.namespace_id !== namespaceId)) {
      throw new Error('Workflow replication snapshot has an invalid execution key');
    }
    const receipt = this.host.db.prepare(`SELECT source_cluster_name, failover_version, snapshot_sequence
      FROM replication_snapshot_receipts WHERE namespace_id = ? AND workflow_id = ? AND run_id = ?`)
      .get(namespaceId, snapshotWorkflowId, snapshotRunId) as {
        source_cluster_name: string;
        failover_version: number;
        snapshot_sequence: number;
      } | undefined;
    if (receipt) {
      if (failoverVersion < receipt.failover_version) return 'stale';
      if (failoverVersion === receipt.failover_version) {
        if (senderClusterName === receipt.source_cluster_name && snapshotSequence <= receipt.snapshot_sequence) return 'stale';
        if (senderClusterName !== receipt.source_cluster_name &&
          current?.replicationConfig.activeClusterName !== senderClusterName) return 'stale';
      }
    }
    if (value.kind === 'workflow-expired') {
      this.host.db.prepare('DELETE FROM workflow_executions WHERE namespace_id = ? AND workflow_id = ? AND run_id = ?')
        .run(namespaceId, snapshotWorkflowId, snapshotRunId);
      this.host.db.prepare('DELETE FROM archived_workflow_executions WHERE namespace_id = ? AND workflow_id = ? AND run_id = ?')
        .run(namespaceId, snapshotWorkflowId, snapshotRunId);
      this.recordReplicationSnapshotReceiptInsideTransaction(
        namespaceId, snapshotWorkflowId, snapshotRunId, senderClusterName, failoverVersion, snapshotSequence,
      );
      return 'applied';
    }
    if (value.kind === 'task-queue-user-data') {
      const now = Date.now();
      this.host.db.prepare(`INSERT INTO inbound_task_queue_user_data_replication_outbox(
          namespace_id, task_queue, revision, data_base64, attempts, available_at, lease_until, last_error
        ) VALUES (?, ?, 1, ?, 0, ?, NULL, NULL)
        ON CONFLICT(namespace_id, task_queue) DO UPDATE SET
          revision = inbound_task_queue_user_data_replication_outbox.revision + 1,
          data_base64 = excluded.data_base64,
          attempts = 0,
          available_at = excluded.available_at,
          lease_until = NULL,
          last_error = NULL`)
        .run(namespaceId, snapshotRunId, value.userDataBase64, now);
      this.recordReplicationSnapshotReceiptInsideTransaction(
        namespaceId, '', snapshotRunId, senderClusterName, failoverVersion, snapshotSequence,
      );
      return 'applied';
    }
    if (snapshotSequence === 0 && value.kind === 'workflow') {
      const executionBefore = this.host.db.prepare(`SELECT next_event_id FROM workflow_executions
        WHERE namespace_id = ? AND workflow_id = ? AND run_id = ?`)
        .get(namespaceId, snapshotWorkflowId, snapshotRunId) as { next_event_id: number } | undefined;
      if (executionBefore && Number(snapshotWorkflow?.next_event_id) <= executionBefore.next_event_id) return 'stale';
    }

    if (value.kind === 'namespace') {
      const failoverHistory = Array.isArray(namespace.failoverHistory)
        ? namespace.failoverHistory as NamespaceRecord['failoverHistory']
        : [];
      const data = isRecord(namespace.data)
        ? Object.fromEntries(Object.entries(namespace.data).map(([key, item]) => [key, String(item)]))
        : {};
      const receivedNamespace: NamespaceRecord = {
        id: namespaceId,
        name: namespaceName,
        description: String(namespace.description ?? ''),
        ownerEmail: String(namespace.ownerEmail ?? ''),
        retentionSeconds: Math.max(1, Number(namespace.retentionSeconds ?? 1)),
        configVersion: Math.max(1, Number(namespace.configVersion ?? 1)),
        state: Number(namespace.state ?? 1),
        createdAt: Number(namespace.createdAt ?? Date.now()),
        data,
        badBinaries: isRecord(namespace.badBinaries)
          ? namespace.badBinaries as NamespaceRecord['badBinaries'] : {},
        replicationConfig: { activeClusterName, clusters },
        failoverVersion,
        failoverHistory,
        isGlobalNamespace: true,
        historyArchivalState: Number(namespace.historyArchivalState ?? 0),
        historyArchivalUri: String(namespace.historyArchivalUri ?? ''),
        visibilityArchivalState: Number(namespace.visibilityArchivalState ?? 0),
        visibilityArchivalUri: String(namespace.visibilityArchivalUri ?? ''),
      };
      if (!Number.isSafeInteger(receivedNamespace.state) || receivedNamespace.state < 1 || receivedNamespace.state > 4 ||
        !Number.isSafeInteger(receivedNamespace.retentionSeconds) || receivedNamespace.retentionSeconds < 1 ||
        !Number.isSafeInteger(receivedNamespace.configVersion) || receivedNamespace.configVersion < 1) {
        throw new Error('Replication snapshot namespace state, retention, or config version is invalid');
      }
      this.host.db.prepare(`INSERT INTO namespaces(
        id, name, description, owner_email, retention_seconds, state, created_at, data_json, bad_binaries_json,
        active_cluster_name, clusters_json, failover_version, failover_history_json, config_version, is_global_namespace,
        history_archival_state, history_archival_uri, visibility_archival_state, visibility_archival_uri
      ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, 1, ?, ?, ?, ?)
      ON CONFLICT(id) DO UPDATE SET
        name = excluded.name,
        description = excluded.description,
        owner_email = excluded.owner_email,
        retention_seconds = excluded.retention_seconds,
        state = excluded.state,
        created_at = excluded.created_at,
        data_json = excluded.data_json,
        bad_binaries_json = excluded.bad_binaries_json,
        active_cluster_name = excluded.active_cluster_name,
        clusters_json = excluded.clusters_json,
        failover_version = excluded.failover_version,
        failover_history_json = excluded.failover_history_json,
        config_version = excluded.config_version,
        history_archival_state = excluded.history_archival_state,
        history_archival_uri = excluded.history_archival_uri,
        visibility_archival_state = excluded.visibility_archival_state,
        visibility_archival_uri = excluded.visibility_archival_uri`)
        .run(receivedNamespace.id, receivedNamespace.name, receivedNamespace.description, receivedNamespace.ownerEmail,
          receivedNamespace.retentionSeconds, receivedNamespace.state, receivedNamespace.createdAt,
          JSON.stringify(receivedNamespace.data), JSON.stringify(receivedNamespace.badBinaries),
          receivedNamespace.replicationConfig.activeClusterName,
          JSON.stringify(receivedNamespace.replicationConfig.clusters), receivedNamespace.failoverVersion,
          JSON.stringify(receivedNamespace.failoverHistory), receivedNamespace.configVersion,
          receivedNamespace.historyArchivalState, receivedNamespace.historyArchivalUri,
          receivedNamespace.visibilityArchivalState, receivedNamespace.visibilityArchivalUri);
      this.host.db.prepare('INSERT OR IGNORE INTO namespace_lifecycle(namespace_id) VALUES (?)').run(namespaceId);
      if (isRecord(value.namespaceLifecycle)) {
        const lifecycle = value.namespaceLifecycle;
        if (lifecycle.namespace_id !== namespaceId) throw new Error('Replication snapshot namespace lifecycle key is invalid');
        this.host.db.prepare(`INSERT INTO namespace_lifecycle(
          namespace_id, delete_after, delete_delay_ms, resources_deleted, restore_data_json
        ) VALUES (?, ?, ?, ?, ?)
        ON CONFLICT(namespace_id) DO UPDATE SET
          delete_after = excluded.delete_after,
          delete_delay_ms = excluded.delete_delay_ms,
          resources_deleted = excluded.resources_deleted,
          restore_data_json = excluded.restore_data_json`)
          .run(namespaceId, lifecycle.delete_after ?? null, lifecycle.delete_delay_ms ?? 0,
            lifecycle.resources_deleted ?? 0, lifecycle.restore_data_json ?? null);
      }
      if (value.namespaceResources !== undefined) {
        this.applyNamespaceReplicationResources(namespaceId, value.namespaceResources);
      }
    }
    if (value.kind === 'namespace') {
      this.recordReplicationSnapshotReceiptInsideTransaction(
        namespaceId, '', '', senderClusterName, failoverVersion, snapshotSequence,
      );
      if (activeClusterName === this.host.localClusterName && senderClusterName !== this.host.localClusterName) {
        this.queueNamespaceReplicationInsideTransaction(namespaceId);
        const workflows = this.host.db.prepare(`SELECT namespace_id, workflow_id, run_id FROM workflow_executions
          WHERE namespace_id = ?`).all(namespaceId) as Array<{
            namespace_id: string;
            workflow_id: string;
            run_id: string;
          }>;
        for (const workflow of workflows) this.queueWorkflowReplicationInsideTransaction({
          namespaceId: workflow.namespace_id,
          workflowId: workflow.workflow_id,
          runId: workflow.run_id,
        });
      }
      return 'applied';
    }

    const workflow = snapshotWorkflow!;
    const workflowId = String(workflow.workflow_id ?? '');
    const runId = String(workflow.run_id ?? '');
    const nextEventId = Number(workflow.next_event_id);
    if (workflow.namespace_id !== namespaceId || !workflowId || !runId ||
      !Number.isSafeInteger(nextEventId) || nextEventId < 2) {
      throw new Error('Workflow replication snapshot has an invalid execution key');
    }
    // Snapshot events carry only event_id and event_data: the run they belong to is the snapshot's workflow.
    const events = (value.events as unknown[]).map(decodeReplicationRow)
      .map(event => ({
        namespace_id: namespaceId, workflow_id: workflowId, run_id: runId, event_id: event.event_id, event_data: event.event_data,
      }))
      .sort((left, right) => Number(left.event_id) - Number(right.event_id));
    if (events.length !== nextEventId - 1 || events.some((event, index) =>
      Number(event.event_id) !== index + 1 || !Buffer.isBuffer(event.event_data))) {
      throw new Error('Workflow replication snapshot history is incomplete');
    }
    const key: WorkflowKey = { namespaceId, workflowId, runId };
    const historyBatches = decodeWorkflowHistoryBatches(value.historyBatches, key, events.length);
    for (const event of events) decodeHistoryEvent(event.event_data as Buffer);
    const bufferedWorkflowEvents = value.bufferedWorkflowEvents === undefined
      ? [] : Array.isArray(value.bufferedWorkflowEvents)
        ? value.bufferedWorkflowEvents.map(decodeReplicationRow)
        : (() => { throw new Error('Workflow replication snapshot has invalid bufferedWorkflowEvents'); })();
    bufferedWorkflowEvents.sort((left, right) => Number(left.sequence_id) - Number(right.sequence_id));
    if (bufferedWorkflowEvents.some((event, index) =>
      event.namespace_id !== namespaceId || event.workflow_id !== workflowId || event.run_id !== runId ||
      !Number.isSafeInteger(Number(event.sequence_id)) || Number(event.sequence_id) !== index + 1 ||
      !Buffer.isBuffer(event.event_data) || Number(decodeHistoryEvent(event.event_data as Buffer).eventId) !== 0)) {
      throw new Error('Workflow replication snapshot has invalid buffered input events');
    }
    if (workflow.execution_time === undefined || workflow.execution_time === null) {
      const startEvent = events.find(event => Number(event.event_id) === 1);
      const started = startEvent
        ? eventAttributes(startEvent.event_data as Buffer, 'workflowExecutionStartedEventAttributes')
        : undefined;
      workflow.execution_time = Number(workflow.start_time) + durationMilliseconds(started?.firstWorkflowTaskBackoff);
    }
    if (value.kind === 'workflow-deleted') {
      this.host.db.prepare('DELETE FROM workflow_executions WHERE namespace_id = ? AND workflow_id = ? AND run_id = ?')
        .run(namespaceId, workflowId, runId);
      this.host.db.prepare('DELETE FROM archived_workflow_executions WHERE namespace_id = ? AND workflow_id = ? AND run_id = ?')
        .run(namespaceId, workflowId, runId);
      this.insertReplicationRow('archived_workflow_executions', workflow);
      this.insertReplicationRows('archived_workflow_events', events);
      this.insertReplicationRows('archived_workflow_history_batches', historyBatches);
      this.host.rebuildWorkflowSearchAttributeValuesInsideTransaction(key, true);
      this.recordReplicationSnapshotReceiptInsideTransaction(
        namespaceId, workflowId, runId, senderClusterName, failoverVersion, snapshotSequence,
      );
      return 'applied';
    }

    const replicatedTasks = (value.tasks as unknown[]).map(decodeReplicationRow);
    for (const task of replicatedTasks) {
      if (task.namespace_id !== namespaceId || task.workflow_id !== workflowId || task.run_id !== runId) {
        throw new Error('Workflow replication snapshot contains a task for another execution');
      }
    }
    const taskRows = replicatedTasks.filter(task => task.task_kind !== 'worker-command').map(task => ({
        ...task,
        state: task.state === 'leased' ? 'queued' : task.state,
        task_token: null,
        lease_owner: null,
        lease_until: null,
        started_event_id: task.state === 'leased' ? null : task.started_event_id,
      }));
    const relatedTables: Array<[string, string]> = [
      ['activity_heartbeats', 'activityHeartbeats'],
      ['activity_pause_states', 'activityPauseStates'],
      ['activity_execution_states', 'activityExecutionStates'],
      ['activity_execution_requests', 'activityExecutionRequests'],
      ['activity_execution_options', 'activityExecutionOptions'],
      ['scheduled_activity_options', 'scheduledActivityOptions'],
    ];
    const relatedRows = relatedTables.map(([table, property]) => {
      const entries = value[property];
      if (!Array.isArray(entries)) throw new Error(`Workflow replication snapshot is missing ${property}`);
      const rows = entries.map(decodeReplicationRow);
      for (const related of rows) {
        if (related.namespace_id !== namespaceId || related.workflow_id !== workflowId || related.run_id !== runId) {
          throw new Error(`Workflow replication snapshot contains unrelated ${table} data`);
        }
      }
      return [table, rows] as const;
    });
    if (value.callbackDeliveries !== undefined) {
      if (!Array.isArray(value.callbackDeliveries)) {
        throw new Error('Workflow replication snapshot has invalid callbackDeliveries');
      }
      const rows = value.callbackDeliveries.map(decodeReplicationRow);
      for (const related of rows) {
        if (related.namespace_id !== namespaceId || related.workflow_id !== workflowId || related.run_id !== runId) {
          throw new Error('Workflow replication snapshot contains unrelated callback deliveries');
        }
      }
      relatedRows.push(['callback_deliveries', rows]);
    }
    if (value.workflowRuleApplications !== undefined) {
      if (!Array.isArray(value.workflowRuleApplications)) {
        throw new Error('Workflow replication snapshot has invalid workflowRuleApplications');
      }
      const rows = value.workflowRuleApplications.map(decodeReplicationRow);
      for (const related of rows) {
        if (related.namespace_id !== namespaceId || related.workflow_id !== workflowId || related.run_id !== runId) {
          throw new Error('Workflow replication snapshot contains unrelated workflow rule applications');
        }
      }
      relatedRows.push(['workflow_rule_applications', rows]);
    }

    this.host.db.prepare('DELETE FROM archived_workflow_executions WHERE namespace_id = ? AND workflow_id = ? AND run_id = ?')
      .run(namespaceId, workflowId, runId);
    this.host.db.prepare('DELETE FROM workflow_executions WHERE namespace_id = ? AND workflow_id = ? AND run_id = ?')
      .run(namespaceId, workflowId, runId);
    this.insertReplicationRow('workflow_executions', workflow);
    this.insertReplicationRows('workflow_events', events);
    this.insertReplicationRows('workflow_history_batches', historyBatches);
    this.insertReplicationRows('workflow_buffered_events', bufferedWorkflowEvents);
    this.host.replaceWorkflowUpdateAdmissionsInsideTransaction(key, events.map(event => event.event_data as Uint8Array));
    this.host.indexWorkflowTaskStartedEventsInsideTransaction(key, events.map(event => event.event_data as Uint8Array));
    this.host.rebuildWorkflowSearchAttributeValuesInsideTransaction(key, false);
    this.insertReplicationRows('tasks', taskRows);
    for (const [table, rows] of relatedRows) this.insertReplicationRows(table, rows);
    this.host.db.prepare('DELETE FROM workflow_time_skipping WHERE namespace_id = ? AND workflow_id = ? AND run_id = ?')
      .run(namespaceId, workflowId, runId);
    if (value.timeSkippingEnabled === true) {
      this.host.db.prepare('INSERT INTO workflow_time_skipping(namespace_id, workflow_id, run_id) VALUES (?, ?, ?)')
        .run(namespaceId, workflowId, runId);
    }
    if (typeof workflow.status === 'string' && workflow.status !== 'running' && workflow.status !== 'paused') {
      this.host.archiveWorkflowInsideTransaction(key);
    }
    this.recordReplicationSnapshotReceiptInsideTransaction(
      namespaceId, workflowId, runId, senderClusterName, failoverVersion, snapshotSequence,
    );
    return 'applied';
  }

  private recordReplicationSnapshotReceiptInsideTransaction(
    namespaceId: string,
    workflowId: string,
    runId: string,
    senderClusterName: string,
    failoverVersion: number,
    snapshotSequence: number,
  ): void {
    this.host.db.prepare(`INSERT INTO replication_snapshot_receipts(
      namespace_id, workflow_id, run_id, source_cluster_name, failover_version, snapshot_sequence
    ) VALUES (?, ?, ?, ?, ?, ?)
    ON CONFLICT(namespace_id, workflow_id, run_id) DO UPDATE SET
      source_cluster_name = excluded.source_cluster_name,
      failover_version = excluded.failover_version,
      snapshot_sequence = excluded.snapshot_sequence`)
      .run(namespaceId, workflowId, runId, senderClusterName, failoverVersion, snapshotSequence);
  }

  private applyNamespaceReplicationResources(namespaceId: string, value: unknown): void {
    if (!isRecord(value)) throw new Error('Replication namespace resources must be an object');
    const priorVersioningQueues = this.host.db.prepare(`SELECT task_queue FROM worker_build_id_compatibility
      WHERE namespace_id = ? UNION SELECT task_queue FROM worker_versioning_rules WHERE namespace_id = ?`)
      .all(namespaceId, namespaceId) as Array<{ task_queue: string }>;
    for (const spec of namespaceReplicationTableSpecs) {
      const entries = value[spec.property];
      if (!Array.isArray(entries)) throw new Error(`Replication namespace resources are missing ${spec.property}`);
      const rows = entries.map(decodeReplicationRow);
      const primaryKey = spec.primaryKey as readonly string[];
      const validColumns = new Set((this.host.db.prepare(`PRAGMA table_info(${spec.table})`).all() as Array<{ name: string }>)
        .map(column => column.name));
      const incomingKeys = new Set<string>();
      for (const row of rows) {
        if (spec.property === 'customSearchAttributes') validateReplicatedCustomSearchAttributeRow(row);
        const columns = Object.keys(row);
        if (row.namespace_id !== namespaceId || !columns.length || columns.some(column => !validColumns.has(column)) ||
          primaryKey.some(column => row[column] === undefined || row[column] === null)) {
          throw new Error(`Replication snapshot contains an invalid row for ${spec.table}`);
        }
        const identity = JSON.stringify(primaryKey.map(column => String(row[column])));
        if (incomingKeys.has(identity)) {
          throw new TypeError(`Replication snapshot contains duplicate ${spec.property} rows`);
        }
        incomingKeys.add(identity);
      }

      const existingRows = this.host.db.prepare(`SELECT ${primaryKey.map(column => `"${column}"`).join(', ')}
        FROM ${spec.table} WHERE namespace_id = ?`).all(namespaceId) as Array<Record<string, unknown>>;
      for (const existing of existingRows) {
        const key = JSON.stringify(primaryKey.map(column => existing[column]));
        if (incomingKeys.has(key)) continue;
        const where = primaryKey.map(column => `"${column}" = ?`).join(' AND ');
        this.host.db.prepare(`DELETE FROM ${spec.table} WHERE ${where}`)
          .run(...primaryKey.map(column => existing[column]));
      }

      for (const row of rows) {
        const columns = Object.keys(row);
        const names = columns.map(column => `"${column}"`).join(', ');
        const placeholders = columns.map(() => '?').join(', ');
        const conflictColumns = primaryKey.map(column => `"${column}"`).join(', ');
        const updateColumns = columns.filter(column => !primaryKey.includes(column));
        const conflictAction = updateColumns.length
          ? `DO UPDATE SET ${updateColumns.map(column => `"${column}" = excluded."${column}"`).join(', ')}`
          : 'DO NOTHING';
        this.host.db.prepare(`INSERT INTO ${spec.table} (${names}) VALUES (${placeholders})
          ON CONFLICT (${conflictColumns}) ${conflictAction}`)
          .run(...columns.map(column => row[column]));
      }
    }
    if (Object.hasOwn(value, 'chasmExecutions')) {
      this.replaceChasmNamespaceReplicationSnapshotInsideTransaction(
        namespaceId,
        decodeChasmNamespaceReplicationSnapshot(value.chasmExecutions, namespaceId),
      );
    }
    const incomingClusterSearchAttributes = validateReplicatedClusterSearchAttributes(value.clusterSearchAttributes);
    if (incomingClusterSearchAttributes) {
      const incomingVersion = incomingClusterSearchAttributes.conflictVersion;
      const current = this.host.clusterSearchAttributesInsideTransaction();
      if (incomingVersion > current.conflictVersion) {
        this.host.writeClusterSearchAttributesInsideTransaction(
          incomingClusterSearchAttributes.attributes,
          incomingVersion,
        );
      }
    }
    const active = this.host.db.prepare(`SELECT namespace_id, workflow_id, run_id FROM workflow_executions
      WHERE namespace_id = ?`).all(namespaceId) as Array<{ namespace_id: string; workflow_id: string; run_id: string }>;
    const archived = this.host.db.prepare(`SELECT namespace_id, workflow_id, run_id FROM archived_workflow_executions
      WHERE namespace_id = ?`).all(namespaceId) as Array<{ namespace_id: string; workflow_id: string; run_id: string }>;
    for (const row of active) this.host.rebuildWorkflowSearchAttributeValuesInsideTransaction({
      namespaceId: row.namespace_id, workflowId: row.workflow_id, runId: row.run_id,
    }, false);
    for (const row of archived) this.host.rebuildWorkflowSearchAttributeValuesInsideTransaction({
      namespaceId: row.namespace_id, workflowId: row.workflow_id, runId: row.run_id,
    }, true);
    const versioningQueues = this.host.db.prepare(`SELECT task_queue FROM worker_build_id_compatibility
      WHERE namespace_id = ? UNION SELECT task_queue FROM worker_versioning_rules WHERE namespace_id = ?`)
      .all(namespaceId, namespaceId) as Array<{ task_queue: string }>;
    for (const taskQueue of new Set([...priorVersioningQueues, ...versioningQueues].map(row => row.task_queue))) {
      this.host.queueWorkerVersioningProjectionInsideTransaction(namespaceId, taskQueue);
    }
  }

  private replaceChasmNamespaceReplicationSnapshotInsideTransaction(
    namespaceId: string,
    snapshot: ChasmNamespaceReplicationSnapshot,
  ): void {
    const executionKeys = new Set<string>();
    const requestKeys = new Set<string>();
    for (const execution of snapshot.executions) {
      const { record } = execution;
      this.host.validateChasmExecutionRecord(record, record.transitionCount);
      const executionKey = JSON.stringify([record.archetypeId, record.businessId, record.runId]);
      if (executionKeys.has(executionKey)) throw new Error('CHASM replication snapshot contains a duplicate execution');
      executionKeys.add(executionKey);
      for (const node of execution.nodes) this.host.validateChasmNode(record, node, record.transitionCount);
      for (const task of execution.tasks) this.host.validateChasmTask(record, task, record.transitionCount);
      for (const request of execution.updateRequests) {
        if (request.namespaceId !== namespaceId || request.businessId !== record.businessId ||
          request.archetypeId !== record.archetypeId || request.runId !== record.runId || !request.requestId) {
          throw new Error('CHASM replication snapshot contains an unrelated update request');
        }
        const requestKey = JSON.stringify([request.archetypeId, request.businessId, request.requestId]);
        if (requestKeys.has(requestKey)) throw new Error('CHASM replication snapshot contains a duplicate update request');
        requestKeys.add(requestKey);
      }
    }

    this.host.db.prepare('DELETE FROM chasm_update_requests WHERE namespace_id = ?').run(namespaceId);
    this.host.db.prepare('DELETE FROM chasm_tasks WHERE namespace_id = ?').run(namespaceId);
    this.host.db.prepare('DELETE FROM chasm_nodes WHERE namespace_id = ?').run(namespaceId);
    this.host.db.prepare('DELETE FROM chasm_search_attribute_values WHERE namespace_id = ?').run(namespaceId);
    this.host.db.prepare('DELETE FROM chasm_execution_visibility WHERE namespace_id = ?').run(namespaceId);
    this.host.db.prepare('DELETE FROM chasm_executions WHERE namespace_id = ?').run(namespaceId);

    for (const execution of snapshot.executions) {
      const { record } = execution;
      this.host.db.prepare(`INSERT INTO chasm_executions(
          namespace_id, archetype_id, business_id, run_id, history_shard_id, create_request_id,
          state, transition_count, start_time, last_update_time, close_time, data, data_encoding
        ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)`)
        .run(record.namespaceId, record.archetypeId, record.businessId, record.runId, record.historyShardId,
          record.createRequestId, record.state, record.transitionCount, record.startTime, record.lastUpdateTime,
          record.closeTime ?? null, record.data ?? null, record.dataEncoding);
      if (execution.visibility) this.host.replaceChasmVisibilityInsideTransaction(record, execution.visibility);
      for (const node of execution.nodes) this.host.upsertChasmNodeInsideTransaction(node);
      for (const task of execution.tasks) this.host.insertChasmTaskInsideTransaction(task);
      for (const request of execution.updateRequests) {
        this.host.db.prepare(`INSERT INTO chasm_update_requests(
            namespace_id, archetype_id, business_id, request_id, run_id, created
          ) VALUES (?, ?, ?, ?, ?, ?)`)
          .run(request.namespaceId, request.archetypeId, request.businessId, request.requestId,
            request.runId, Number(request.created));
      }
    }
  }

  private insertReplicationRow(table: string, row: Record<string, unknown>): void {
    this.insertReplicationRows(table, [row]);
  }

  private insertReplicationRows(table: string, rows: Array<Record<string, unknown>>): void {
    const allowedTables = new Set([
      'workflow_executions',
      'workflow_events',
      'workflow_history_batches',
      'workflow_buffered_events',
      'archived_workflow_executions',
      'archived_workflow_events',
      'archived_workflow_history_batches',
      'tasks',
      'activity_heartbeats',
      'activity_pause_states',
      'activity_execution_states',
      'activity_execution_requests',
      'activity_execution_options',
      'scheduled_activity_options',
      'workflow_rule_applications',
      'callback_deliveries',
    ]);
    if (!allowedTables.has(table)) throw new Error(`Replication snapshot referenced unsupported table ${table}`);
    if (!rows.length) return;
    const validColumns = new Set((this.host.db.prepare(`PRAGMA table_info(${table})`).all() as Array<{ name: string }>).map(column => column.name));
    for (const incomingRow of rows) {
      let row = incomingRow;
      if (table === 'workflow_executions' || table === 'archived_workflow_executions' || table === 'tasks') {
        if (typeof incomingRow.namespace_id !== 'string' || typeof incomingRow.workflow_id !== 'string') {
          throw new Error(`Replication snapshot contains an invalid execution key for ${table}`);
        }
        row = {
          ...incomingRow,
          history_shard_id: workflowHistoryShardId(incomingRow.namespace_id, incomingRow.workflow_id, this.host.historyShardCount),
          ...(table === 'tasks' ? { temporal_task_id: this.host.nextHistoryTaskId() } : {}),
        };
      }
      const columns = Object.keys(row);
      if (!columns.length || columns.some(column => !validColumns.has(column))) {
        throw new Error(`Replication snapshot contains invalid columns for ${table}`);
      }
      const names = columns.map(column => `"${column.replace(/"/g, '""')}"`).join(', ');
      const placeholders = columns.map(() => '?').join(', ');
      this.host.db.prepare(`INSERT INTO ${table} (${names}) VALUES (${placeholders})`)
        .run(...columns.map(column => row[column]));
    }
  }
}
