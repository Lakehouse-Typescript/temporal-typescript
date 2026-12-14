/**
 * Multi-cluster replication: the outbound replication outbox (workflow, namespace, CHASM and task
 * queue user data snapshots), its claim, complete and retry protocol, and applying snapshots
 * received from other clusters.
 *
 * Invariants:
 * - Outbound snapshots are queued inside the transaction that made the change (*InsideTransaction),
 *   so a change commits together with its replication record.
 * - Outbox claims use FOR UPDATE SKIP LOCKED with a lease; completion and retry match the row's
 *   revision.
 * - applyReplicationSnapshot applies workflow snapshots in withActiveShardLeasesTransaction for the
 *   workflow's shard and other snapshots in a plain transaction. A per-execution receipt (failover
 *   version, sender, snapshot sequence) makes it return 'stale' for a snapshot that is not newer
 *   than the last one applied.
 */
import type { PoolClient } from 'pg';
import type {
  ChasmNamespaceReplicationSnapshot,
  InboundTaskQueueUserDataReplicationOutboxRecord,
  TaskQueueUserDataReplicationResult,
  ReplicationOutboxClaimResult,
  ReplicationOutboxRecord,
  NamespaceRecord,
  WorkflowKey,
} from '../domain.js';
import { decodeHistoryEvent, durationMilliseconds, eventAttributes } from '../history/events.js';
import { workflowHistoryShardId } from '../history/history-shards.js';
import {
  decodeChasmNamespaceReplicationSnapshot,
  encodeChasmNamespaceReplicationSnapshot,
} from './chasm-replication.js';
import { withPostgresTransaction } from './postgres.js';
import {
  isRecord,
  namespaceReplicationTableSpecs,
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
  type ChasmNodeRow,
  type ChasmTaskRow,
  chasmTaskRecord,
  chasmNodeRecord,
} from './postgres-history-rows.js';
import type { PostgresHistoryStoreHost } from './postgres-history-store-host.js';
import { isDeletedNamespaceRename } from './deleted-namespace-name.js';

const chasmNamespaceReplicationReadConcurrency = 16;

export interface ReplicationOutboxRow {
  id: string | number;
  peer_cluster_name: string;
  namespace_id: string;
  workflow_id: string;
  run_id: string;
  revision: string | number;
  snapshot_sequence: string | number;
  attempts: number;
  snapshot_json: unknown;
  lease_until: string | number | null;
}

export function encodeReplicationRow(row: Record<string, unknown>): Record<string, unknown> {
  return Object.fromEntries(Object.entries(row).map(([key, value]) => [
    key,
    Buffer.isBuffer(value)
      ? { __temporalBase64: value.toString('base64') }
      : typeof value === 'boolean'
        ? Number(value)
      : key.endsWith('_json') && value !== null && typeof value !== 'string'
        ? JSON.stringify(value)
        : value,
  ]));
}

/** Members of the owning store that this component reads; see PostgresHistoryStoreHost. */
export type PostgresReplicationStoreHost = Pick<PostgresHistoryStoreHost,
  'historyShardCount' | 'localClusterName' | 'initialFailoverVersion' | 'failoverVersionIncrement'
  | 'coordinator' | 'pool' | 'clusterSearchAttributesInsideTransaction'
  | 'writeClusterSearchAttributesInsideTransaction' | 'validateChasmExecutionRecord' | 'validateChasmNode'
  | 'validateChasmTask' | 'upsertChasmNodeInsideTransaction' | 'replaceChasmVisibilityInsideTransaction'
  | 'insertChasmTaskInsideTransaction' | 'queueWorkerVersioningProjectionInsideTransaction'
  | 'archiveWorkflowInsideTransaction' | 'rebuildWorkflowSearchAttributeValuesInsideTransaction'
  | 'replaceWorkflowUpdateAdmissionsInsideTransaction' | 'queueCassandraHistoryOutbox'
  | 'queueCassandraHistoryDeletionOutbox' | 'indexWorkflowTaskStartedEvents' | 'assertStarted'
>;

export class PostgresReplicationStore {
  constructor(private readonly host: PostgresReplicationStoreHost) {}

  async claimReplicationOutboxWithDiagnostics(now: number, leaseMs: number): Promise<ReplicationOutboxClaimResult> {
    this.host.assertStarted();
    return withPostgresTransaction(this.host.pool, async client => {
      const result = await client.query<ReplicationOutboxRow>(`WITH candidate AS (
          SELECT id FROM replication_outbox
          WHERE available_at <= $1 AND (lease_until IS NULL OR lease_until <= $1)
          ORDER BY available_at, id LIMIT 1 FOR UPDATE SKIP LOCKED
        )
        UPDATE replication_outbox AS outbox SET lease_until = $2
        FROM candidate WHERE outbox.id = candidate.id
        RETURNING outbox.id, outbox.peer_cluster_name, outbox.namespace_id, outbox.workflow_id,
          outbox.run_id, outbox.revision, outbox.snapshot_sequence, outbox.attempts, outbox.snapshot_json,
          outbox.lease_until`,
      [now, now + leaseMs]);
      const row = result.rows[0];
      if (!row) return { failures: 0 };
      return { item: {
        id: Number(row.id),
        peerClusterName: row.peer_cluster_name,
        namespaceId: row.namespace_id,
        workflowId: row.workflow_id,
        runId: row.run_id,
        revision: Number(row.revision),
        snapshotSequence: Number(row.snapshot_sequence),
        attempts: Number(row.attempts),
        snapshotJson: typeof row.snapshot_json === 'string' ? row.snapshot_json : JSON.stringify(row.snapshot_json),
        leaseUntil: Number(row.lease_until),
      }, failures: 0 };
    });
  }

  async claimReplicationOutbox(now: number, leaseMs: number): Promise<ReplicationOutboxRecord | undefined> {
    return (await this.claimReplicationOutboxWithDiagnostics(now, leaseMs)).item;
  }

  async completeReplicationOutbox(id: number, revision: number, leaseUntil: number): Promise<boolean> {
    this.host.assertStarted();
    const result = await this.host.pool.query(
      'DELETE FROM replication_outbox WHERE id = $1 AND revision = $2 AND lease_until = $3',
      [id, revision, leaseUntil]);
    return result.rowCount === 1;
  }

  async retryReplicationOutbox(
    id: number,
    revision: number,
    leaseUntil: number,
    availableAt: number,
    error: string,
  ): Promise<boolean> {
    this.host.assertStarted();
    const result = await this.host.pool.query(`UPDATE replication_outbox SET attempts = attempts + 1,
        available_at = $1, lease_until = NULL, last_error = $2
      WHERE id = $3 AND revision = $4 AND lease_until = $5`,
    [availableAt, error.slice(0, 2000), id, revision, leaseUntil]);
    return result.rowCount === 1;
  }

  async queueTaskQueueUserDataReplication(
    namespaceId: string,
    taskQueue: string,
    sourceVersion: number,
    dataBase64: string,
  ): Promise<TaskQueueUserDataReplicationResult> {
    this.host.assertStarted();
    if (!namespaceId.trim() || !taskQueue.trim() || !Number.isSafeInteger(sourceVersion) || sourceVersion < 1 ||
      typeof dataBase64 !== 'string' || Buffer.from(dataBase64, 'base64').toString('base64') !== dataBase64) {
      throw new Error('Task queue user data replication input is invalid');
    }
    return withPostgresTransaction(this.host.pool, async client => {
      const namespaceResult = await client.query<NamespaceRow>('SELECT * FROM namespaces WHERE id = $1 FOR UPDATE', [namespaceId]);
      const row = namespaceResult.rows[0];
      if (!row) return 'ignored';
      const namespace = namespaceRecord(row);
      if (!namespace.isGlobalNamespace) return 'ignored';
      if (namespace.replicationConfig.activeClusterName !== this.host.localClusterName) return 'deferred';
      if (!namespace.replicationConfig.clusters.some(cluster => cluster.clusterName === this.host.localClusterName)) {
        throw new Error('Active cluster is not a member of the global namespace');
      }
      await client.query(`INSERT INTO task_queue_user_data_replication_sources(namespace_id, task_queue, source_version)
        VALUES ($1, $2, 0) ON CONFLICT(namespace_id, task_queue) DO NOTHING`, [namespaceId, taskQueue]);
      const sourceResult = await client.query<{ source_version: string | number }>(`SELECT source_version
        FROM task_queue_user_data_replication_sources WHERE namespace_id = $1 AND task_queue = $2 FOR UPDATE`,
      [namespaceId, taskQueue]);
      if (sourceVersion <= Number(sourceResult.rows[0]?.source_version ?? 0)) return 'stale';
      await client.query(`UPDATE task_queue_user_data_replication_sources SET source_version = $1
        WHERE namespace_id = $2 AND task_queue = $3`, [sourceVersion, namespaceId, taskQueue]);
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
        await this.enqueueReplicationSnapshotInsideTransaction(
          client, cluster.clusterName, namespaceId, '', taskQueue, snapshot,
        );
      }
      return 'queued';
    });
  }

  async claimInboundTaskQueueUserDataReplicationOutbox(
    now: number,
    leaseMs: number,
    limit: number,
  ): Promise<InboundTaskQueueUserDataReplicationOutboxRecord[]> {
    this.host.assertStarted();
    return withPostgresTransaction(this.host.pool, async client => {
      const result = await client.query<{
        namespace_id: string;
        task_queue: string;
        revision: string | number;
        data_base64: string;
        attempts: number;
        lease_until: string | number | null;
      }>(`WITH candidate AS (
          SELECT namespace_id, task_queue FROM inbound_task_queue_user_data_replication_outbox
          WHERE available_at <= $1 AND (lease_until IS NULL OR lease_until <= $1)
          ORDER BY available_at, namespace_id, task_queue
          LIMIT $3 FOR UPDATE SKIP LOCKED
        )
        UPDATE inbound_task_queue_user_data_replication_outbox AS outbox SET lease_until = $2
        FROM candidate WHERE outbox.namespace_id = candidate.namespace_id AND outbox.task_queue = candidate.task_queue
        RETURNING outbox.namespace_id, outbox.task_queue, outbox.revision, outbox.data_base64, outbox.attempts,
          outbox.lease_until`,
      [now, now + leaseMs, Math.max(1, Math.min(500, limit))]);
      return result.rows.map(row => ({
        namespaceId: row.namespace_id,
        taskQueue: row.task_queue,
        revision: Number(row.revision),
        dataBase64: row.data_base64,
        attempts: Number(row.attempts),
        leaseUntil: Number(row.lease_until),
      }));
    });
  }

  async completeInboundTaskQueueUserDataReplicationOutbox(
    namespaceId: string,
    taskQueue: string,
    revision: number,
    leaseUntil: number,
  ): Promise<boolean> {
    this.host.assertStarted();
    const result = await this.host.pool.query(`DELETE FROM inbound_task_queue_user_data_replication_outbox
      WHERE namespace_id = $1 AND task_queue = $2 AND revision = $3 AND lease_until = $4`,
    [namespaceId, taskQueue, revision, leaseUntil]);
    return result.rowCount === 1;
  }

  async retryInboundTaskQueueUserDataReplicationOutbox(
    namespaceId: string,
    taskQueue: string,
    revision: number,
    leaseUntil: number,
    availableAt: number,
    error: string,
  ): Promise<boolean> {
    this.host.assertStarted();
    const result = await this.host.pool.query(`UPDATE inbound_task_queue_user_data_replication_outbox
      SET attempts = attempts + 1, available_at = $1, lease_until = NULL, last_error = $2
      WHERE namespace_id = $3 AND task_queue = $4 AND revision = $5 AND lease_until = $6`,
    [availableAt, error.slice(0, 2000), namespaceId, taskQueue, revision, leaseUntil]);
    return result.rowCount === 1;
  }

  async applyReplicationSnapshot(
    senderClusterName: string,
    snapshot: unknown,
    snapshotSequence = 0,
  ): Promise<'applied' | 'stale' | 'deferred'> {
    this.host.assertStarted();
    if (!Number.isSafeInteger(snapshotSequence) || snapshotSequence < 0) {
      throw new Error('Replication snapshot sequence is invalid');
    }
    if (isRecord(snapshot) &&
      (snapshot.kind === 'workflow' || snapshot.kind === 'workflow-deleted' || snapshot.kind === 'workflow-expired') &&
      isRecord(snapshot.namespace) && isRecord(snapshot.workflow) &&
      typeof snapshot.namespace.id === 'string' && typeof snapshot.workflow.workflow_id === 'string' &&
      typeof snapshot.workflow.run_id === 'string') {
      const shardId = workflowHistoryShardId(
        snapshot.namespace.id, snapshot.workflow.workflow_id, this.host.historyShardCount,
      );
      return this.host.coordinator.withActiveShardLeasesTransaction([shardId], client =>
        this.applyReplicationSnapshotInsideTransaction(client, senderClusterName, snapshot, snapshotSequence));
    }
    return withPostgresTransaction(this.host.pool, client =>
      this.applyReplicationSnapshotInsideTransaction(client, senderClusterName, snapshot, snapshotSequence));
  }

  private async enqueueReplicationSnapshotInsideTransaction(
    client: PoolClient,
    peerClusterName: string,
    namespaceId: string,
    workflowId: string,
    runId: string,
    snapshot: unknown,
  ): Promise<void> {
    const now = Date.now();
    const sequence = await client.query<{ sequence: string | number }>(`INSERT INTO replication_outbox_sequences(
        peer_cluster_name, namespace_id, workflow_id, run_id, sequence
      ) VALUES ($1, $2, $3, $4, 1)
      ON CONFLICT(peer_cluster_name, namespace_id, workflow_id, run_id) DO UPDATE SET
        sequence = replication_outbox_sequences.sequence + 1
      RETURNING sequence`, [peerClusterName, namespaceId, workflowId, runId]);
    const snapshotSequence = Number(sequence.rows[0]?.sequence ?? 1);
    await client.query(`INSERT INTO replication_outbox(
        peer_cluster_name, namespace_id, workflow_id, run_id, revision, snapshot_sequence,
        attempts, snapshot_json, available_at, lease_until, last_error, created_at
      ) VALUES ($1, $2, $3, $4, 1, $5, 0, $6::jsonb, $7, NULL, NULL, $7)
      ON CONFLICT(peer_cluster_name, namespace_id, workflow_id, run_id) DO UPDATE SET
        revision = replication_outbox.revision + 1,
        snapshot_sequence = EXCLUDED.snapshot_sequence,
        attempts = 0,
        snapshot_json = EXCLUDED.snapshot_json,
        available_at = EXCLUDED.available_at,
        lease_until = NULL,
        last_error = NULL`, [
      peerClusterName, namespaceId, workflowId, runId, snapshotSequence, JSON.stringify(snapshot), now,
    ]);
  }

  private async namespaceReplicationResourcesInsideTransaction(
    client: PoolClient,
    namespaceId: string,
  ): Promise<Record<string, unknown>> {
    const resources: Record<string, unknown> = {};
    for (const spec of namespaceReplicationTableSpecs) {
      const result = await client.query<Record<string, unknown>>(`SELECT * FROM ${spec.table}
        WHERE namespace_id = $1 ORDER BY ${spec.primaryKey.map(column => `"${column}"`).join(', ')}`,
      [namespaceId]);
      resources[spec.property] = result.rows.map(row => encodeReplicationRow(row));
    }
    resources.chasmExecutions = encodeChasmNamespaceReplicationSnapshot(
      await this.chasmNamespaceReplicationSnapshotInsideTransaction(client, namespaceId),
    );
    resources.clusterSearchAttributes = await this.host.clusterSearchAttributesInsideTransaction(client);
    return resources;
  }

  private async chasmNamespaceReplicationSnapshotInsideTransaction(
    client: PoolClient,
    namespaceId: string,
  ): Promise<ChasmNamespaceReplicationSnapshot> {
    const result = await client.query<ChasmExecutionRow>(`SELECT * FROM chasm_executions
      WHERE namespace_id = $1 ORDER BY archetype_id, business_id, start_time, run_id`, [namespaceId]);
    const executions: ChasmNamespaceReplicationSnapshot['executions'] = [];
    for (let offset = 0; offset < result.rows.length; offset += chasmNamespaceReplicationReadConcurrency) {
      const batch = result.rows.slice(offset, offset + chasmNamespaceReplicationReadConcurrency);
      executions.push(...await Promise.all(batch.map(async row => {
        const record = chasmExecutionRecord(row);
        const key = {
          namespaceId: record.namespaceId,
          businessId: record.businessId,
          archetypeId: record.archetypeId,
          runId: record.runId,
        };
        const [visibilityResult, nodesResult, tasksResult, requestsResult] = await Promise.all([
          client.query<{ memo: Uint8Array | null; search_attributes_json: unknown; search_attribute_types_json: unknown }>(
            `SELECT memo, search_attributes_json, search_attribute_types_json FROM chasm_execution_visibility
              WHERE namespace_id = $1 AND archetype_id = $2 AND business_id = $3 AND run_id = $4`,
            [key.namespaceId, key.archetypeId, key.businessId, key.runId]),
          client.query<ChasmNodeRow>(`SELECT * FROM chasm_nodes
            WHERE namespace_id = $1 AND archetype_id = $2 AND business_id = $3 AND run_id = $4 ORDER BY path_json`,
          [key.namespaceId, key.archetypeId, key.businessId, key.runId]),
          client.query<ChasmTaskRow>(`SELECT * FROM chasm_tasks
            WHERE namespace_id = $1 AND archetype_id = $2 AND business_id = $3 AND run_id = $4
              AND state <> 'completed' ORDER BY transition_count, transition_offset`,
          [key.namespaceId, key.archetypeId, key.businessId, key.runId]),
          client.query<{ request_id: string; run_id: string; created: boolean }>(`SELECT request_id, run_id, created
            FROM chasm_update_requests WHERE namespace_id = $1 AND archetype_id = $2 AND business_id = $3 AND run_id = $4
            ORDER BY request_id`, [key.namespaceId, key.archetypeId, key.businessId, key.runId]),
        ]);
        const visibilityRow = visibilityResult.rows[0];
        const jsonObject = (value: unknown): Record<string, unknown> => {
          if (typeof value === 'string') return JSON.parse(value) as Record<string, unknown>;
          return value && typeof value === 'object' && !Array.isArray(value)
            ? value as Record<string, unknown> : {};
        };
        const searchAttributes = visibilityRow ? jsonObject(visibilityRow.search_attributes_json) : {};
        const searchAttributeTypes = visibilityRow
          ? jsonObject(visibilityRow.search_attribute_types_json) as Record<string, number> : {};
        if (Object.keys(searchAttributeTypes).length === 0 && Object.keys(searchAttributes).length > 0) {
          const indexedTypes = await client.query<{ attribute_name: string; attribute_type: number }>(`SELECT DISTINCT attribute_name, attribute_type
            FROM chasm_search_attribute_values
            WHERE namespace_id = $1 AND archetype_id = $2 AND business_id = $3 AND run_id = $4`,
          [key.namespaceId, key.archetypeId, key.businessId, key.runId]);
          for (const indexedType of indexedTypes.rows) searchAttributeTypes[indexedType.attribute_name] = indexedType.attribute_type;
        }
        const tasks = tasksResult.rows.map(chasmTaskRecord).map(task => {
          const { leaseOwner: _leaseOwner, leaseUntil: _leaseUntil, ...queued } = task;
          return { ...queued, state: 'queued' as const };
        });
        return {
          record,
          nodes: nodesResult.rows.map(chasmNodeRecord),
          tasks,
          ...(visibilityRow ? { visibility: {
            ...(visibilityRow.memo === null ? {} : { memo: new Uint8Array(visibilityRow.memo) }),
            searchAttributes,
            searchAttributeTypes,
          } } : {}),
          updateRequests: requestsResult.rows.map(request => ({
            ...key,
            requestId: request.request_id,
            runId: request.run_id,
            created: request.created,
          })),
        };
      })));
    }
    return { executions };
  }

  async queueNamespaceReplicationInsideTransaction(
    client: PoolClient,
    namespaceId: string,
    allowFailoverUpdate = false,
  ): Promise<void> {
    const result = await client.query<NamespaceRow>('SELECT * FROM namespaces WHERE id = $1', [namespaceId]);
    const row = result.rows[0];
    if (!row) return;
    const namespace = namespaceRecord(row);
    if (!namespace.isGlobalNamespace) {
      await client.query('DELETE FROM replication_outbox WHERE namespace_id = $1', [namespaceId]);
      return;
    }
    if (namespace.replicationConfig.activeClusterName !== this.host.localClusterName && !allowFailoverUpdate) return;
    const peers = namespace.replicationConfig.clusters
      .map(cluster => cluster.clusterName)
      .filter(clusterName => clusterName !== this.host.localClusterName);
    if (!peers.length) {
      await client.query('DELETE FROM replication_outbox WHERE namespace_id = $1', [namespaceId]);
      return;
    }
    await client.query(`DELETE FROM replication_outbox
      WHERE namespace_id = $1 AND NOT (peer_cluster_name = ANY($2::text[]))`, [namespaceId, peers]);
    const lifecycle = await client.query<Record<string, unknown>>(
      'SELECT * FROM namespace_lifecycle WHERE namespace_id = $1', [namespaceId]);
    const snapshot = {
      schemaVersion: 1,
      kind: 'namespace',
      sourceClusterName: this.host.localClusterName,
      namespace,
      namespaceResources: await this.namespaceReplicationResourcesInsideTransaction(client, namespaceId),
      namespaceLifecycle: lifecycle.rows[0] ? encodeReplicationRow(lifecycle.rows[0]) : undefined,
    };
    for (const peer of peers) {
      await this.enqueueReplicationSnapshotInsideTransaction(client, peer, namespaceId, '', '', snapshot);
    }
  }

  async queueWorkflowReplicationInsideTransaction(client: PoolClient, key: WorkflowKey): Promise<void> {
    const namespaceResult = await client.query<NamespaceRow>('SELECT * FROM namespaces WHERE id = $1', [key.namespaceId]);
    const namespaceRow = namespaceResult.rows[0];
    if (!namespaceRow) return;
    const namespace = namespaceRecord(namespaceRow);
    if (!namespace.isGlobalNamespace || namespace.replicationConfig.activeClusterName !== this.host.localClusterName) return;
    const snapshot = await this.workflowReplicationSnapshotInsideTransaction(client, key, namespace);
    if (!snapshot) return;
    for (const cluster of namespace.replicationConfig.clusters) {
      if (cluster.clusterName === this.host.localClusterName) continue;
      await this.enqueueReplicationSnapshotInsideTransaction(
        client, cluster.clusterName, key.namespaceId, key.workflowId, key.runId, snapshot,
      );
    }
  }

  async queueWorkflowDeletionReplicationInsideTransaction(client: PoolClient, key: WorkflowKey): Promise<void> {
    const namespaceResult = await client.query<NamespaceRow>('SELECT * FROM namespaces WHERE id = $1', [key.namespaceId]);
    const namespaceRow = namespaceResult.rows[0];
    if (!namespaceRow) return;
    const namespace = namespaceRecord(namespaceRow);
    if (!namespace.isGlobalNamespace || namespace.replicationConfig.activeClusterName !== this.host.localClusterName) return;
    const workflowResult = await client.query<Record<string, unknown>>(`SELECT * FROM archived_workflow_executions
      WHERE namespace_id = $1 AND workflow_id = $2 AND run_id = $3`,
    [key.namespaceId, key.workflowId, key.runId]);
    const workflow = workflowResult.rows[0];
    if (!workflow) return;
    const events = await client.query<Record<string, unknown>>(`SELECT event_id, event_data FROM archived_workflow_events
      WHERE namespace_id = $1 AND workflow_id = $2 AND run_id = $3 ORDER BY event_id`,
    [key.namespaceId, key.workflowId, key.runId]);
    const historyBatches = await client.query<Record<string, unknown>>(`SELECT first_event_id, last_event_id
      FROM archived_workflow_history_batches WHERE namespace_id = $1 AND workflow_id = $2 AND run_id = $3
      ORDER BY first_event_id`, [key.namespaceId, key.workflowId, key.runId]);
    const lifecycle = await client.query<Record<string, unknown>>(
      'SELECT * FROM namespace_lifecycle WHERE namespace_id = $1', [key.namespaceId]);
    const snapshot = {
      schemaVersion: 1,
      kind: 'workflow-deleted',
      sourceClusterName: this.host.localClusterName,
      namespace,
      namespaceLifecycle: lifecycle.rows[0] ? encodeReplicationRow(lifecycle.rows[0]) : undefined,
      workflow: this.encodeWorkflowReplicationRow(workflow),
      events: events.rows.map(event => encodeReplicationRow(event)),
      historyBatches: historyBatches.rows.map(batch => encodeReplicationRow(batch)),
    };
    for (const cluster of namespace.replicationConfig.clusters) {
      if (cluster.clusterName === this.host.localClusterName) continue;
      await this.enqueueReplicationSnapshotInsideTransaction(
        client, cluster.clusterName, key.namespaceId, key.workflowId, key.runId, snapshot,
      );
    }
  }

  async queueWorkflowExpirationReplicationInsideTransaction(client: PoolClient, key: WorkflowKey): Promise<void> {
    const namespaceResult = await client.query<NamespaceRow>('SELECT * FROM namespaces WHERE id = $1', [key.namespaceId]);
    const namespaceRow = namespaceResult.rows[0];
    if (!namespaceRow) return;
    const namespace = namespaceRecord(namespaceRow);
    if (!namespace.isGlobalNamespace || namespace.replicationConfig.activeClusterName !== this.host.localClusterName) return;
    const lifecycle = await client.query<Record<string, unknown>>(
      'SELECT * FROM namespace_lifecycle WHERE namespace_id = $1', [key.namespaceId]);
    const snapshot = {
      schemaVersion: 1,
      kind: 'workflow-expired',
      sourceClusterName: this.host.localClusterName,
      namespace,
      namespaceLifecycle: lifecycle.rows[0] ? encodeReplicationRow(lifecycle.rows[0]) : undefined,
      workflow: { namespace_id: key.namespaceId, workflow_id: key.workflowId, run_id: key.runId },
      events: [],
    };
    for (const cluster of namespace.replicationConfig.clusters) {
      if (cluster.clusterName === this.host.localClusterName) continue;
      await this.enqueueReplicationSnapshotInsideTransaction(
        client, cluster.clusterName, key.namespaceId, key.workflowId, key.runId, snapshot,
      );
    }
  }

  private encodeWorkflowReplicationRow(row: Record<string, unknown>): Record<string, unknown> {
    const { versioning_transition_target, versioning_transition_target_json, ...rest } = row;
    return encodeReplicationRow({
      ...rest,
      versioning_transition_active: row.versioning_transition_active ? 1 : 0,
      versioning_transition_target_json: versioning_transition_target_json ??
        (versioning_transition_target == null ? null : JSON.stringify(versioning_transition_target)),
    });
  }

  private async workflowReplicationSnapshotInsideTransaction(
    client: PoolClient,
    key: WorkflowKey,
    namespace: NamespaceRecord,
  ): Promise<Record<string, unknown> | undefined> {
    const workflowResult = await client.query<Record<string, unknown>>(`SELECT * FROM workflow_executions
      WHERE namespace_id = $1 AND workflow_id = $2 AND run_id = $3`,
    [key.namespaceId, key.workflowId, key.runId]);
    const workflow = workflowResult.rows[0];
    if (!workflow) return undefined;
    const readRows = async (table: string): Promise<Record<string, unknown>[]> => {
      const result = await client.query<Record<string, unknown>>(`SELECT * FROM ${table}
        WHERE namespace_id = $1 AND workflow_id = $2 AND run_id = $3`,
      [key.namespaceId, key.workflowId, key.runId]);
      return result.rows.map(row => table === 'workflow_rule_applications' || table === 'callback_deliveries'
        ? encodeReplicationRow(row)
        : encodeReplicationRow(row));
    };
    const taskResult = await client.query<Record<string, unknown>>(`SELECT * FROM tasks
      WHERE namespace_id = $1 AND workflow_id = $2 AND run_id = $3
        AND task_kind NOT IN ('workflow-query', 'worker-command')`,
    [key.namespaceId, key.workflowId, key.runId]);
    const tasks = taskResult.rows.map(row => encodeReplicationRow({
      ...row,
      state: row.state === 'leased' ? 'queued' : row.state,
      task_token: null,
      lease_owner: null,
      lease_until: null,
      started_event_id: row.state === 'leased' ? null : row.started_event_id,
      reset_attempt: row.reset_attempt ? 1 : 0,
    }));
    const events = await client.query<Record<string, unknown>>(`SELECT event_id, event_data FROM workflow_events
      WHERE namespace_id = $1 AND workflow_id = $2 AND run_id = $3 ORDER BY event_id`,
    [key.namespaceId, key.workflowId, key.runId]);
    const historyBatches = await client.query<Record<string, unknown>>(`SELECT first_event_id, last_event_id
      FROM workflow_history_batches WHERE namespace_id = $1 AND workflow_id = $2 AND run_id = $3
      ORDER BY first_event_id`, [key.namespaceId, key.workflowId, key.runId]);
    const bufferedEvents = await client.query<Record<string, unknown>>(`SELECT sequence_id, event_data
      FROM workflow_buffered_events WHERE namespace_id = $1 AND workflow_id = $2 AND run_id = $3 ORDER BY sequence_id`,
    [key.namespaceId, key.workflowId, key.runId]);
    const lifecycle = await client.query<Record<string, unknown>>(
      'SELECT * FROM namespace_lifecycle WHERE namespace_id = $1', [key.namespaceId]);
    const timeSkipping = await client.query(`SELECT 1 FROM workflow_time_skipping
      WHERE namespace_id = $1 AND workflow_id = $2 AND run_id = $3`,
    [key.namespaceId, key.workflowId, key.runId]);
    return {
      schemaVersion: 1,
      kind: 'workflow',
      sourceClusterName: this.host.localClusterName,
      namespace,
      namespaceLifecycle: lifecycle.rows[0] ? encodeReplicationRow(lifecycle.rows[0]) : undefined,
      workflow: this.encodeWorkflowReplicationRow(workflow),
      events: events.rows.map(event => encodeReplicationRow(event)),
      historyBatches: historyBatches.rows.map(batch => encodeReplicationRow(batch)),
      bufferedWorkflowEvents: bufferedEvents.rows.map(event => encodeReplicationRow(event)),
      tasks,
      activityHeartbeats: await readRows('activity_heartbeats'),
      activityPauseStates: (await readRows('activity_pause_states')).map(row => ({
        ...row,
        paused: Number(Boolean(row.paused)),
        reset_attempts: Number(Boolean(row.reset_attempts)),
      })),
      activityExecutionStates: await readRows('activity_execution_states'),
      activityExecutionRequests: await readRows('activity_execution_requests'),
      activityExecutionOptions: await readRows('activity_execution_options'),
      scheduledActivityOptions: await readRows('scheduled_activity_options'),
      callbackDeliveries: (await readRows('callback_deliveries')).map(row => ({
        ...row,
        lease_owner: null,
        lease_until: null,
      })),
      workflowRuleApplications: await readRows('workflow_rule_applications'),
      timeSkippingEnabled: timeSkipping.rowCount === 1,
    };
  }

  private async applyReplicationSnapshotInsideTransaction(
    client: PoolClient,
    senderClusterName: string,
    value: unknown,
    snapshotSequence: number,
  ): Promise<'applied' | 'stale' | 'deferred'> {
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
      !clusterNames.includes(activeClusterName) || new Set(clusterNames).size !== clusterNames.length ||
      !Number.isSafeInteger(failoverVersion) || failoverVersion < 1) {
      throw new Error('Replication snapshot namespace membership or failover version is invalid');
    }
    const activeClusterInfo = activeClusterName === this.host.localClusterName
      ? { initial_failover_version: this.host.initialFailoverVersion, failover_version_increment: this.host.failoverVersionIncrement }
      : (await client.query<{ initial_failover_version: string | number; failover_version_increment: string | number }>(
        `SELECT initial_failover_version, failover_version_increment FROM remote_clusters WHERE cluster_name = $1`,
        [activeClusterName])).rows[0];
    if (!activeClusterInfo || Number(activeClusterInfo.failover_version_increment) !== this.host.failoverVersionIncrement ||
      failoverVersion % this.host.failoverVersionIncrement !==
        Number(activeClusterInfo.initial_failover_version) % this.host.failoverVersionIncrement) {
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

    const currentResult = await client.query<NamespaceRow>('SELECT * FROM namespaces WHERE id = $1 FOR UPDATE', [namespaceId]);
    const current = currentResult.rows[0] ? namespaceRecord(currentResult.rows[0]) : undefined;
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
    const receiptResult = await client.query<{
      source_cluster_name: string; failover_version: string | number; snapshot_sequence: string | number;
    }>(`SELECT source_cluster_name, failover_version, snapshot_sequence FROM replication_snapshot_receipts
      WHERE namespace_id = $1 AND workflow_id = $2 AND run_id = $3`,
    [namespaceId, snapshotWorkflowId, snapshotRunId]);
    const receipt = receiptResult.rows[0];
    if (receipt) {
      const receiptVersion = Number(receipt.failover_version);
      if (failoverVersion < receiptVersion) return 'stale';
      if (failoverVersion === receiptVersion) {
        if (senderClusterName === receipt.source_cluster_name && snapshotSequence <= Number(receipt.snapshot_sequence)) return 'stale';
        if (senderClusterName !== receipt.source_cluster_name &&
          current?.replicationConfig.activeClusterName !== senderClusterName) return 'stale';
      }
    }
    if (value.kind === 'workflow-expired') {
      await this.host.queueCassandraHistoryDeletionOutbox(client, {
        namespaceId, workflowId: snapshotWorkflowId, runId: snapshotRunId,
      });
      await client.query(`DELETE FROM workflow_executions
        WHERE namespace_id = $1 AND workflow_id = $2 AND run_id = $3`, [namespaceId, snapshotWorkflowId, snapshotRunId]);
      await client.query(`DELETE FROM archived_workflow_executions
        WHERE namespace_id = $1 AND workflow_id = $2 AND run_id = $3`, [namespaceId, snapshotWorkflowId, snapshotRunId]);
      await this.recordReplicationSnapshotReceiptInsideTransaction(
        client, namespaceId, snapshotWorkflowId, snapshotRunId, senderClusterName, failoverVersion, snapshotSequence);
      return 'applied';
    }
    if (value.kind === 'task-queue-user-data') {
      const now = Date.now();
      await client.query(`INSERT INTO inbound_task_queue_user_data_replication_outbox(
          namespace_id, task_queue, revision, data_base64, attempts, available_at, lease_until, last_error
        ) VALUES ($1, $2, 1, $3, 0, $4, NULL, NULL)
        ON CONFLICT(namespace_id, task_queue) DO UPDATE SET
          revision = inbound_task_queue_user_data_replication_outbox.revision + 1,
          data_base64 = EXCLUDED.data_base64,
          attempts = 0,
          available_at = EXCLUDED.available_at,
          lease_until = NULL,
          last_error = NULL`, [namespaceId, snapshotRunId, value.userDataBase64, now]);
      await this.recordReplicationSnapshotReceiptInsideTransaction(
        client, namespaceId, '', snapshotRunId, senderClusterName, failoverVersion, snapshotSequence);
      return 'applied';
    }
    if (snapshotSequence === 0 && value.kind === 'workflow') {
      const executionBefore = await client.query<{ next_event_id: string | number }>(`SELECT next_event_id FROM workflow_executions
        WHERE namespace_id = $1 AND workflow_id = $2 AND run_id = $3`,
      [namespaceId, snapshotWorkflowId, snapshotRunId]);
      if (executionBefore.rows[0] && Number(snapshotWorkflow?.next_event_id) <= Number(executionBefore.rows[0].next_event_id)) {
        return 'stale';
      }
    }

    if (value.kind === 'namespace') {
      const failoverHistory = Array.isArray(namespace.failoverHistory)
        ? namespace.failoverHistory as NamespaceRecord['failoverHistory'] : [];
      const data = isRecord(namespace.data)
        ? Object.fromEntries(Object.entries(namespace.data).map(([key, item]) => [key, String(item)])) : {};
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
      await client.query(`INSERT INTO namespaces(
          id, name, description, owner_email, retention_seconds, state, created_at, data_json, bad_binaries_json,
          active_cluster_name, clusters_json, failover_version, failover_history_json, config_version, is_global_namespace,
          history_archival_state, history_archival_uri, visibility_archival_state, visibility_archival_uri
        ) VALUES ($1, $2, $3, $4, $5, $6, $7, $8::jsonb, $9::jsonb, $10, $11::jsonb, $12, $13::jsonb, $14, true, $15, $16, $17, $18)
        ON CONFLICT(id) DO UPDATE SET name = EXCLUDED.name, description = EXCLUDED.description,
          owner_email = EXCLUDED.owner_email, retention_seconds = EXCLUDED.retention_seconds,
          state = EXCLUDED.state, created_at = EXCLUDED.created_at, data_json = EXCLUDED.data_json,
          bad_binaries_json = EXCLUDED.bad_binaries_json,
          active_cluster_name = EXCLUDED.active_cluster_name, clusters_json = EXCLUDED.clusters_json,
          failover_version = EXCLUDED.failover_version, failover_history_json = EXCLUDED.failover_history_json,
          config_version = EXCLUDED.config_version,
          history_archival_state = EXCLUDED.history_archival_state,
          history_archival_uri = EXCLUDED.history_archival_uri,
          visibility_archival_state = EXCLUDED.visibility_archival_state,
          visibility_archival_uri = EXCLUDED.visibility_archival_uri`, [
        receivedNamespace.id, receivedNamespace.name, receivedNamespace.description, receivedNamespace.ownerEmail,
        receivedNamespace.retentionSeconds, receivedNamespace.state, receivedNamespace.createdAt,
        JSON.stringify(receivedNamespace.data), JSON.stringify(receivedNamespace.badBinaries),
        activeClusterName, JSON.stringify(clusters), failoverVersion,
        JSON.stringify(receivedNamespace.failoverHistory), receivedNamespace.configVersion,
        receivedNamespace.historyArchivalState, receivedNamespace.historyArchivalUri,
        receivedNamespace.visibilityArchivalState, receivedNamespace.visibilityArchivalUri,
      ]);
      await client.query(`INSERT INTO namespace_lifecycle(namespace_id) VALUES ($1)
        ON CONFLICT(namespace_id) DO NOTHING`, [namespaceId]);
      if (isRecord(value.namespaceLifecycle)) {
        const lifecycle = decodeReplicationRow(value.namespaceLifecycle);
        if (lifecycle.namespace_id !== namespaceId) throw new Error('Replication snapshot namespace lifecycle key is invalid');
        await this.insertReplicationRows(client, 'namespace_lifecycle', [lifecycle], {
          conflictColumns: ['namespace_id'],
        });
      }
      if (value.namespaceResources !== undefined) {
        await this.applyNamespaceReplicationResources(client, namespaceId, value.namespaceResources);
      }
      await this.recordReplicationSnapshotReceiptInsideTransaction(
        client, namespaceId, '', '', senderClusterName, failoverVersion, snapshotSequence);
      if (activeClusterName === this.host.localClusterName && senderClusterName !== this.host.localClusterName) {
        await this.queueNamespaceReplicationInsideTransaction(client, namespaceId);
        const workflows = await client.query<{ namespace_id: string; workflow_id: string; run_id: string }>(`SELECT namespace_id, workflow_id, run_id
          FROM workflow_executions WHERE namespace_id = $1`, [namespaceId]);
        for (const workflow of workflows.rows) await this.queueWorkflowReplicationInsideTransaction(client, {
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
      !(event.event_data instanceof Uint8Array) ||
      Number(decodeHistoryEvent(event.event_data as Uint8Array).eventId) !== 0)) {
      throw new Error('Workflow replication snapshot has invalid buffered input events');
    }
    if (workflow.execution_time === undefined || workflow.execution_time === null) {
      const startEvent = events.find(event => Number(event.event_id) === 1);
      const started = startEvent
        ? eventAttributes(startEvent.event_data as Buffer, 'workflowExecutionStartedEventAttributes') : undefined;
      workflow.execution_time = Number(workflow.start_time) + durationMilliseconds(started?.firstWorkflowTaskBackoff);
    }
    if (value.kind === 'workflow-deleted') {
      await client.query(`DELETE FROM workflow_executions WHERE namespace_id = $1 AND workflow_id = $2 AND run_id = $3`,
        [namespaceId, workflowId, runId]);
      await client.query(`DELETE FROM archived_workflow_executions WHERE namespace_id = $1 AND workflow_id = $2 AND run_id = $3`,
        [namespaceId, workflowId, runId]);
      await this.insertReplicationRows(client, 'archived_workflow_executions', [workflow]);
      await this.insertReplicationRows(client, 'archived_workflow_events', events);
      await this.insertReplicationRows(client, 'archived_workflow_history_batches', historyBatches);
      await this.host.rebuildWorkflowSearchAttributeValuesInsideTransaction(client, key, true);
      await this.recordReplicationSnapshotReceiptInsideTransaction(
        client, namespaceId, workflowId, runId, senderClusterName, failoverVersion, snapshotSequence);
      return 'applied';
    }

    const replicatedTasks = (value.tasks as unknown[]).map(decodeReplicationRow);
    for (const task of replicatedTasks) {
      if (task.namespace_id !== namespaceId || task.workflow_id !== workflowId || task.run_id !== runId) {
        throw new Error('Replication snapshot contains a task for another execution');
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
    const relatedRows: Array<{ table: string; rows: Array<Record<string, unknown>> }> = [];
    const relatedTableSpecs: Array<[string, string]> = [
      ['activity_heartbeats', 'activityHeartbeats'],
      ['activity_pause_states', 'activityPauseStates'],
      ['activity_execution_states', 'activityExecutionStates'],
      ['activity_execution_requests', 'activityExecutionRequests'],
      ['activity_execution_options', 'activityExecutionOptions'],
      ['scheduled_activity_options', 'scheduledActivityOptions'],
    ];
    for (const [table, property] of relatedTableSpecs) {
      const entries = value[property];
      if (!Array.isArray(entries)) throw new Error(`Replication snapshot is missing ${property}`);
      const rows = entries.map(decodeReplicationRow);
      for (const related of rows) {
        if (related.namespace_id !== namespaceId || related.workflow_id !== workflowId || related.run_id !== runId) {
          throw new Error(`Replication snapshot contains unrelated ${table} data`);
        }
      }
      relatedRows.push({ table, rows });
    }
    const optionalRelatedTableSpecs: Array<[string, string]> = [
      ['callbackDeliveries', 'callback_deliveries'],
      ['workflowRuleApplications', 'workflow_rule_applications'],
    ];
    for (const [property, table] of optionalRelatedTableSpecs) {
      const entries = value[property];
      if (entries === undefined && property === 'callbackDeliveries') continue;
      if (entries === undefined && property === 'workflowRuleApplications') continue;
      if (!Array.isArray(entries)) throw new Error(`Replication snapshot has invalid ${property}`);
      const rows = entries.map(decodeReplicationRow);
      for (const related of rows) {
        if (related.namespace_id !== namespaceId || related.workflow_id !== workflowId || related.run_id !== runId) {
          throw new Error(`Replication snapshot contains unrelated ${table} data`);
        }
      }
      relatedRows.push({ table, rows });
    }

    await client.query(`DELETE FROM archived_workflow_executions WHERE namespace_id = $1 AND workflow_id = $2 AND run_id = $3`,
      [namespaceId, workflowId, runId]);
    await client.query(`DELETE FROM workflow_executions WHERE namespace_id = $1 AND workflow_id = $2 AND run_id = $3`,
      [namespaceId, workflowId, runId]);
    await this.insertReplicationRows(client, 'workflow_executions', [workflow]);
    await this.insertReplicationRows(client, 'workflow_events', events);
    await this.insertReplicationRows(client, 'workflow_history_batches', historyBatches);
    await this.insertReplicationRows(client, 'workflow_buffered_events', bufferedWorkflowEvents);
    await this.host.replaceWorkflowUpdateAdmissionsInsideTransaction(
      client,
      { namespaceId, workflowId, runId },
      events.map(event => event.event_data as Uint8Array),
    );
    await this.host.queueCassandraHistoryOutbox(client, key, 1, events.length);
    await this.host.indexWorkflowTaskStartedEvents(client, key, events.map(event => event.event_data as Uint8Array));
    await this.host.rebuildWorkflowSearchAttributeValuesInsideTransaction(client, key, false);
    await this.insertReplicationRows(client, 'tasks', taskRows);
    for (const item of relatedRows) await this.insertReplicationRows(client, item.table, item.rows);
    await client.query(`DELETE FROM workflow_time_skipping WHERE namespace_id = $1 AND workflow_id = $2 AND run_id = $3`,
      [namespaceId, workflowId, runId]);
    if (value.timeSkippingEnabled === true) {
      await client.query(`INSERT INTO workflow_time_skipping(namespace_id, workflow_id, run_id)
        VALUES ($1, $2, $3) ON CONFLICT DO NOTHING`, [namespaceId, workflowId, runId]);
    }
    if (typeof workflow.status === 'string' && workflow.status !== 'running' && workflow.status !== 'paused') {
      await this.host.archiveWorkflowInsideTransaction(client, key);
    }
    await this.recordReplicationSnapshotReceiptInsideTransaction(
      client, namespaceId, workflowId, runId, senderClusterName, failoverVersion, snapshotSequence);
    return 'applied';
  }

  private async recordReplicationSnapshotReceiptInsideTransaction(
    client: PoolClient,
    namespaceId: string,
    workflowId: string,
    runId: string,
    senderClusterName: string,
    failoverVersion: number,
    snapshotSequence: number,
  ): Promise<void> {
    await client.query(`INSERT INTO replication_snapshot_receipts(
        namespace_id, workflow_id, run_id, source_cluster_name, failover_version, snapshot_sequence
      ) VALUES ($1, $2, $3, $4, $5, $6)
      ON CONFLICT(namespace_id, workflow_id, run_id) DO UPDATE SET
        source_cluster_name = EXCLUDED.source_cluster_name,
        failover_version = EXCLUDED.failover_version,
        snapshot_sequence = EXCLUDED.snapshot_sequence`, [
      namespaceId, workflowId, runId, senderClusterName, failoverVersion, snapshotSequence,
    ]);
  }

  private async applyNamespaceReplicationResources(client: PoolClient, namespaceId: string, value: unknown): Promise<void> {
    if (!isRecord(value)) throw new Error('Replication namespace resources must be an object');
    const priorVersioningQueues = await client.query<{ task_queue: string }>(`SELECT task_queue
      FROM worker_build_id_compatibility WHERE namespace_id = $1
      UNION SELECT task_queue FROM worker_versioning_rules WHERE namespace_id = $1`, [namespaceId]);
    const decoded = namespaceReplicationTableSpecs.map(spec => {
      const entries = value[spec.property];
      if (!Array.isArray(entries)) throw new Error(`Replication namespace resources are missing ${spec.property}`);
      const rows = entries.map(decodeReplicationRow);
      const primaryKey = spec.primaryKey as readonly string[];
      const incomingKeys = new Set<string>();
      for (const row of rows) {
        if (spec.property === 'customSearchAttributes') validateReplicatedCustomSearchAttributeRow(row);
        if (row.namespace_id !== namespaceId || !Object.keys(row).length ||
          primaryKey.some(column => row[column] === undefined || row[column] === null)) {
          throw new Error(`Replication snapshot contains an invalid row for ${spec.table}`);
        }
        const identity = JSON.stringify(primaryKey.map(column => String(row[column])));
        if (incomingKeys.has(identity)) {
          throw new TypeError(`Replication snapshot contains duplicate ${spec.property} rows`);
        }
        incomingKeys.add(identity);
      }
      return { spec, rows };
    });
    for (const { spec } of decoded) {
      await client.query(`DELETE FROM ${spec.table} WHERE namespace_id = $1`, [namespaceId]);
    }
    for (const { spec, rows } of decoded) {
      await this.insertReplicationRows(client, spec.table, rows, {
        conflictColumns: [...spec.primaryKey],
      });
    }
    if (Object.hasOwn(value, 'chasmExecutions')) {
      await this.replaceChasmNamespaceReplicationSnapshotInsideTransaction(
        client,
        namespaceId,
        decodeChasmNamespaceReplicationSnapshot(value.chasmExecutions, namespaceId),
      );
    }
    const incomingClusterSearchAttributes = validateReplicatedClusterSearchAttributes(value.clusterSearchAttributes);
    if (incomingClusterSearchAttributes) {
      const incomingVersion = incomingClusterSearchAttributes.conflictVersion;
      const current = await this.host.clusterSearchAttributesInsideTransaction(client, true);
      if (incomingVersion > current.conflictVersion) {
        await this.host.writeClusterSearchAttributesInsideTransaction(
          client,
          incomingClusterSearchAttributes.attributes,
          incomingVersion,
        );
      }
    }
    const versioningQueues = await client.query<{ task_queue: string }>(`SELECT task_queue
      FROM worker_build_id_compatibility WHERE namespace_id = $1
      UNION SELECT task_queue FROM worker_versioning_rules WHERE namespace_id = $1`, [namespaceId]);
    const availableAt = Date.now();
    for (const taskQueue of new Set([...priorVersioningQueues.rows, ...versioningQueues.rows].map(row => row.task_queue))) {
      await this.host.queueWorkerVersioningProjectionInsideTransaction(client, namespaceId, taskQueue, availableAt);
    }
    const active = await client.query<{ namespace_id: string; workflow_id: string; run_id: string }>(`SELECT namespace_id, workflow_id, run_id
      FROM workflow_executions WHERE namespace_id = $1`, [namespaceId]);
    const archived = await client.query<{ namespace_id: string; workflow_id: string; run_id: string }>(`SELECT namespace_id, workflow_id, run_id
      FROM archived_workflow_executions WHERE namespace_id = $1`, [namespaceId]);
    for (const row of active.rows) await this.host.rebuildWorkflowSearchAttributeValuesInsideTransaction(client, {
      namespaceId: row.namespace_id, workflowId: row.workflow_id, runId: row.run_id,
    }, false);
    for (const row of archived.rows) await this.host.rebuildWorkflowSearchAttributeValuesInsideTransaction(client, {
      namespaceId: row.namespace_id, workflowId: row.workflow_id, runId: row.run_id,
    }, true);
  }

  private async replaceChasmNamespaceReplicationSnapshotInsideTransaction(
    client: PoolClient,
    namespaceId: string,
    snapshot: ChasmNamespaceReplicationSnapshot,
  ): Promise<void> {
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

    await client.query('DELETE FROM chasm_update_requests WHERE namespace_id = $1', [namespaceId]);
    await client.query('DELETE FROM chasm_tasks WHERE namespace_id = $1', [namespaceId]);
    await client.query('DELETE FROM chasm_nodes WHERE namespace_id = $1', [namespaceId]);
    await client.query('DELETE FROM chasm_search_attribute_values WHERE namespace_id = $1', [namespaceId]);
    await client.query('DELETE FROM chasm_execution_visibility WHERE namespace_id = $1', [namespaceId]);
    await client.query('DELETE FROM chasm_executions WHERE namespace_id = $1', [namespaceId]);

    for (const execution of snapshot.executions) {
      const { record } = execution;
      await client.query(`INSERT INTO chasm_executions(
          namespace_id, archetype_id, business_id, run_id, history_shard_id, create_request_id,
          state, transition_count, start_time, last_update_time, close_time, data, data_encoding
        ) VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12, $13)`, [
        record.namespaceId, record.archetypeId, record.businessId, record.runId, record.historyShardId,
        record.createRequestId, record.state, record.transitionCount, record.startTime, record.lastUpdateTime,
        record.closeTime ?? null, record.data ?? null, record.dataEncoding,
      ]);
      if (execution.visibility) await this.host.replaceChasmVisibilityInsideTransaction(client, record, execution.visibility);
      for (const node of execution.nodes) await this.host.upsertChasmNodeInsideTransaction(client, node);
      for (const task of execution.tasks) await this.host.insertChasmTaskInsideTransaction(client, task);
      for (const request of execution.updateRequests) {
        await client.query(`INSERT INTO chasm_update_requests(
            namespace_id, archetype_id, business_id, request_id, run_id, created
          ) VALUES ($1, $2, $3, $4, $5, $6)`, [
          request.namespaceId, request.archetypeId, request.businessId, request.requestId,
          request.runId, request.created,
        ]);
      }
    }
  }

  private async insertReplicationRows(
    client: PoolClient,
    table: string,
    rows: Array<Record<string, unknown>>,
    options: { conflictColumns?: string[] } = {},
  ): Promise<void> {
    const allowedTables = new Set([
      'namespace_lifecycle', 'workflow_executions', 'workflow_events', 'workflow_history_batches', 'workflow_buffered_events',
      'archived_workflow_executions', 'archived_workflow_events', 'archived_workflow_history_batches',
      'tasks', 'activity_heartbeats', 'activity_pause_states',
      'activity_execution_states', 'activity_execution_requests', 'activity_execution_options', 'scheduled_activity_options',
      'workflow_rule_applications', 'callback_deliveries',
      ...namespaceReplicationTableSpecs.map(spec => spec.table),
    ]);
    if (!allowedTables.has(table)) throw new Error(`Replication snapshot referenced an unsupported table: ${table}`);
    if (!rows.length) return;
    const metadata = await client.query<{ column_name: string; data_type: string }>(`SELECT column_name, data_type
      FROM information_schema.columns WHERE table_schema = current_schema() AND table_name = $1`, [table]);
    const columnTypes = new Map(metadata.rows.map(column => [column.column_name, column.data_type]));
    const primaryColumns = options.conflictColumns ?? (namespaceReplicationTableSpecs.find(spec => spec.table === table)
      ?.primaryKey as string[] | undefined);
    for (const incomingRow of rows) {
      let row = incomingRow;
      if (table === 'workflow_executions' || table === 'archived_workflow_executions' || table === 'tasks') {
        if (typeof incomingRow.namespace_id !== 'string' || typeof incomingRow.workflow_id !== 'string') {
          throw new Error(`Replication snapshot contains an invalid execution key for ${table}`);
        }
        row = { ...incomingRow,
          history_shard_id: workflowHistoryShardId(incomingRow.namespace_id, incomingRow.workflow_id, this.host.historyShardCount),
        };
      }
      if (table === 'tasks') {
        const taskId = await client.query<{ task_id: string }>(
          `SELECT nextval('temporal_history_task_id_seq')::text AS task_id`,
        );
        row = { ...row, temporal_task_id: taskId.rows[0]?.task_id };
      }
      if (table === 'workflow_executions' || table === 'archived_workflow_executions') {
        const target = row.versioning_transition_target ?? row.versioning_transition_target_json;
        row = { ...row, versioning_transition_active: this.replicationBoolean(row.versioning_transition_active) };
        delete row.versioning_transition_target_json;
        if (target !== undefined) row.versioning_transition_target = typeof target === 'string'
          ? JSON.parse(target) as unknown : target;
      }
      if (table === 'tasks') row = { ...row, reset_attempt: this.replicationBoolean(row.reset_attempt) };
      if (table === 'activity_pause_states') {
        row = {
          ...row,
          paused: this.replicationBoolean(row.paused),
          reset_attempts: this.replicationBoolean(row.reset_attempts),
        };
      }
      const columns = Object.keys(row);
      if (!columns.length || columns.some(column => !columnTypes.has(column))) {
        throw new Error(`Replication snapshot contains invalid columns for ${table}`);
      }
      const values = columns.map(column => columnTypes.get(column) === 'boolean' && row[column] !== null && row[column] !== undefined
        ? this.replicationBoolean(row[column])
        : row[column]);
      const placeholders = columns.map((column, index) => {
        const parameter = `$${index + 1}`;
        return columnTypes.get(column) === 'jsonb' ? `${parameter}::jsonb` : parameter;
      });
      let conflict = '';
      if (options.conflictColumns?.length && primaryColumns?.length) {
        const target = options.conflictColumns.map(column => `"${column}"`).join(', ');
        const updates = columns.filter(column => !primaryColumns.includes(column));
        conflict = updates.length
          ? ` ON CONFLICT (${target}) DO UPDATE SET ${updates.map(column => `"${column}" = EXCLUDED."${column}"`).join(', ')}`
          : ` ON CONFLICT (${target}) DO NOTHING`;
      }
      await client.query(`INSERT INTO ${table} (${columns.map(column => `"${column}"`).join(', ')})
        VALUES (${placeholders.join(', ')})${conflict}`, values);
    }
  }

  private replicationBoolean(value: unknown): boolean {
    return value === true || value === 1 || value === '1';
  }
}
