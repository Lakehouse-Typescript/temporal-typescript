/**
 * Namespace registry operations: create, read, update, soft delete and restore, hard delete
 * scheduling, and the custom and cluster-scoped search attribute definitions stored with
 * namespaces.
 *
 * Invariants:
 * - Each public mutation runs in its own transaction (withPostgresTransaction) and locks the
 *   namespace rows it changes with FOR UPDATE; namespaces are not History-shard scoped, so these
 *   transactions are not shard-fenced.
 * - Changes that other clusters must see queue a namespace replication record in the same
 *   transaction.
 * - Methods named *InsideTransaction never open, commit or roll back a transaction: they run on the
 *   caller's client inside a transaction the caller already opened and fenced.
 */
import type { Pool, PoolClient } from 'pg';
import { compareStringsOrdinal } from '../string-order.js';
import {
  NamespaceConfigConflictError,
  NamespaceReplicationPendingError,
  NamespaceProgressStoppedError,
  type NamespaceRecord,
  type NamespaceRestoreRecord,
  type NewNamespace,
} from '../domain.js';
import { temporal } from '../temporal-proto.js';
import { assertSearchAttributeTypeLimits, isValidCustomSearchAttributeDefinition } from '../search-attributes.js';
import { withPostgresTransaction } from './postgres.js';
import { type NamespaceRow, namespaceRecord, jsonValue } from './postgres-history-rows.js';
import type { PostgresHistoryStoreHost } from './postgres-history-store-host.js';

/** Members of the owning store that this component reads; see PostgresHistoryStoreHost. */
export type PostgresNamespaceStoreHost = Pick<PostgresHistoryStoreHost,
  'localClusterName' | 'initialFailoverVersion' | 'clusterSearchAttributesEnabled' | 'pool'
  | 'queueNamespaceReplicationInsideTransaction' | 'queueWorkflowReplicationInsideTransaction'
  | 'rebuildWorkflowSearchAttributeValuesInsideTransaction' | 'assertNamespaceCanProgress' | 'assertStarted'
>;

export class PostgresNamespaceStore {
  constructor(private readonly host: PostgresNamespaceStoreHost) {}

  async ensureNamespace(input: NewNamespace): Promise<NamespaceRecord> {
    this.host.assertStarted();
    const replicationConfig = input.replicationConfig ?? {
      activeClusterName: this.host.localClusterName,
      clusters: [{ clusterName: this.host.localClusterName }],
    };
    return withPostgresTransaction(this.host.pool, async client => {
      const inserted = await client.query(`INSERT INTO namespaces(
          id, name, description, owner_email, retention_seconds, state, created_at, data_json, bad_binaries_json,
          active_cluster_name, clusters_json, failover_version, failover_history_json, is_global_namespace,
          history_archival_state, history_archival_uri, visibility_archival_state, visibility_archival_uri,
          custom_search_attribute_aliases_json
        ) VALUES ($1, $2, $3, $4, $5, 1, $6, $7::jsonb, $8::jsonb, $9, $10::jsonb, $11, $12::jsonb, $13, $14, $15, $16, $17, $18::jsonb)
        ON CONFLICT(name) DO NOTHING`, [
        input.id,
        input.name,
        input.description,
        input.ownerEmail,
        input.retentionSeconds,
        input.createdAt,
        JSON.stringify(input.data ?? {}),
        JSON.stringify(input.badBinaries ?? {}),
        replicationConfig.activeClusterName,
        JSON.stringify(replicationConfig.clusters),
        input.failoverVersion ?? this.host.initialFailoverVersion,
        JSON.stringify(input.failoverHistory ?? []),
        input.isGlobalNamespace ?? false,
        input.historyArchivalState ?? 0,
        input.historyArchivalUri ?? '',
        input.visibilityArchivalState ?? 0,
        input.visibilityArchivalUri ?? '',
        JSON.stringify(input.customSearchAttributeAliases ?? {}),
      ]);
      const result = await client.query<NamespaceRow>('SELECT * FROM namespaces WHERE name = $1', [input.name]);
      const row = result.rows[0];
      if (!row) throw new Error(`Namespace ${input.name} could not be loaded after creation`);
      await client.query(`INSERT INTO namespace_lifecycle(namespace_id) VALUES ($1)
        ON CONFLICT(namespace_id) DO NOTHING`, [row.id]);
      if (inserted.rowCount) await this.host.queueNamespaceReplicationInsideTransaction(client, row.id);
      return namespaceRecord(row);
    });
  }

  async getNamespaceById(namespaceId: string): Promise<NamespaceRecord | undefined> {
    this.host.assertStarted();
    const result = await this.host.pool.query<NamespaceRow>('SELECT * FROM namespaces WHERE id = $1', [namespaceId]);
    return result.rows[0] ? namespaceRecord(result.rows[0]) : undefined;
  }

  async getNamespaceByName(name: string): Promise<NamespaceRecord | undefined> {
    this.host.assertStarted();
    const result = await this.host.pool.query<NamespaceRow>('SELECT * FROM namespaces WHERE name = $1', [name]);
    return result.rows[0] ? namespaceRecord(result.rows[0]) : undefined;
  }

  async updateNamespace(input: NewNamespace): Promise<NamespaceRecord> {
    this.host.assertStarted();
    return withPostgresTransaction(this.host.pool, async client => {
      const current = await client.query<NamespaceRow>('SELECT * FROM namespaces WHERE id = $1 FOR UPDATE', [input.id]);
      const existingRow = current.rows[0];
      if (!existingRow) throw new Error(`Namespace ${input.name} could not be loaded before update`);
      const existing = namespaceRecord(existingRow);
      if (input.expectedConfigVersion !== undefined && input.expectedConfigVersion !== existing.configVersion) {
        throw new NamespaceConfigConflictError(input.id, input.expectedConfigVersion, existing.configVersion);
      }
      if (existing.isGlobalNamespace && existing.replicationConfig.activeClusterName !== this.host.localClusterName) {
        throw new NamespaceProgressStoppedError(input.id, existing.state,
          existing.replicationConfig.activeClusterName, this.host.localClusterName);
      }
      if (input.replicationConfig && input.replicationConfig.activeClusterName !== existing.replicationConfig.activeClusterName) {
        const pending = await client.query<{ count: string | number }>(
          'SELECT COUNT(*) AS count FROM replication_outbox WHERE namespace_id = $1', [input.id]);
        const pendingCount = Number(pending.rows[0]?.count ?? 0);
        if (pendingCount > 0) throw new NamespaceReplicationPendingError(input.id, pendingCount);
      }
      await client.query(`UPDATE namespaces
        SET description = $1, owner_email = $2, retention_seconds = $3, data_json = $4::jsonb, state = $5,
          config_version = config_version + 1,
          active_cluster_name = COALESCE($6, active_cluster_name), clusters_json = COALESCE($7::jsonb, clusters_json),
          failover_version = COALESCE($8, failover_version), failover_history_json = COALESCE($9::jsonb, failover_history_json),
          is_global_namespace = COALESCE($10, is_global_namespace),
          history_archival_state = COALESCE($11, history_archival_state),
          history_archival_uri = COALESCE($12, history_archival_uri),
          visibility_archival_state = COALESCE($13, visibility_archival_state),
          visibility_archival_uri = COALESCE($14, visibility_archival_uri),
          bad_binaries_json = COALESCE($16::jsonb, bad_binaries_json),
          custom_search_attribute_aliases_json = COALESCE($17::jsonb, custom_search_attribute_aliases_json)
        WHERE id = $15`, [
        input.description,
        input.ownerEmail,
        input.retentionSeconds,
        JSON.stringify(input.data ?? {}),
        input.state ?? 1,
        input.replicationConfig?.activeClusterName ?? null,
        input.replicationConfig ? JSON.stringify(input.replicationConfig.clusters) : null,
        input.failoverVersion ?? null,
        input.failoverHistory ? JSON.stringify(input.failoverHistory) : null,
        input.isGlobalNamespace === undefined ? null : input.isGlobalNamespace,
        input.historyArchivalState ?? null,
        input.historyArchivalUri ?? null,
        input.visibilityArchivalState ?? null,
        input.visibilityArchivalUri ?? null,
        input.id,
        input.badBinaries === undefined ? null : JSON.stringify(input.badBinaries),
        input.customSearchAttributeAliases === undefined ? null : JSON.stringify(input.customSearchAttributeAliases),
      ]);
      const result = await client.query<NamespaceRow>('SELECT * FROM namespaces WHERE id = $1', [input.id]);
      const row = result.rows[0];
      if (!row) throw new Error(`Namespace ${input.name} could not be loaded after update`);
      const updated = namespaceRecord(row);
      await this.host.queueNamespaceReplicationInsideTransaction(client, row.id,
        existing.replicationConfig.activeClusterName === this.host.localClusterName);
      if (updated.isGlobalNamespace && updated.replicationConfig.activeClusterName === this.host.localClusterName &&
        existing.replicationConfig.activeClusterName === updated.replicationConfig.activeClusterName &&
        (!existing.isGlobalNamespace || JSON.stringify(existing.replicationConfig.clusters) !== JSON.stringify(updated.replicationConfig.clusters))) {
        const workflows = await client.query<{ namespace_id: string; workflow_id: string; run_id: string }>(`SELECT namespace_id, workflow_id, run_id
          FROM workflow_executions WHERE namespace_id = $1`, [row.id]);
        for (const workflow of workflows.rows) await this.host.queueWorkflowReplicationInsideTransaction(client, {
          namespaceId: workflow.namespace_id, workflowId: workflow.workflow_id, runId: workflow.run_id,
        });
      }
      return updated;
    });
  }

  async softDeleteNamespace(namespaceId: string): Promise<boolean> {
    this.host.assertStarted();
    return withPostgresTransaction(this.host.pool, async client => {
      const result = await client.query<{
        state: number;
        active_cluster_name: string;
        is_global_namespace: boolean;
      }>('SELECT state, active_cluster_name, is_global_namespace FROM namespaces WHERE id = $1 FOR UPDATE', [namespaceId]);
      const current = result.rows[0];
      if (!current || current.state === 3) return false;
      if (current.is_global_namespace && current.active_cluster_name !== this.host.localClusterName) {
        throw new NamespaceProgressStoppedError(namespaceId, current.state, current.active_cluster_name, this.host.localClusterName);
      }
      const lifecycle = await client.query<{ restore_data_json: unknown }>(
        'SELECT restore_data_json FROM namespace_lifecycle WHERE namespace_id = $1 FOR UPDATE', [namespaceId]);
      const restoreValue = lifecycle.rows[0]?.restore_data_json;
      const currentRestore = restoreValue === null || restoreValue === undefined
        ? undefined
        : jsonValue(restoreValue as string | NamespaceRestoreRecord);
      const failedRestore = currentRestore?.state ===
        temporal.api.enums.v1.NamespaceRestoreState.NAMESPACE_RESTORE_STATE_RUNNING
        ? {
          ...currentRestore,
          state: temporal.api.enums.v1.NamespaceRestoreState.NAMESPACE_RESTORE_STATE_FAILED,
          closeTime: Date.now(),
        }
        : undefined;
      if (current.state === 4) {
        if (failedRestore) {
          await client.query(`UPDATE namespace_lifecycle SET restore_data_json = $1::jsonb WHERE namespace_id = $2`,
            [JSON.stringify(failedRestore), namespaceId]);
          await this.host.queueNamespaceReplicationInsideTransaction(client, namespaceId);
        }
        return true;
      }
      const updated = await client.query(`UPDATE namespaces SET state = 4, config_version = config_version + 1
        WHERE id = $1 AND state = $2`, [namespaceId, current.state]);
      if (updated.rowCount) {
        if (failedRestore) await client.query(`UPDATE namespace_lifecycle SET restore_data_json = $1::jsonb
          WHERE namespace_id = $2`, [JSON.stringify(failedRestore), namespaceId]);
        await this.host.queueNamespaceReplicationInsideTransaction(client, namespaceId);
      }
      return updated.rowCount === 1;
    });
  }

  async restoreNamespace(
    namespaceId: string,
    restore: NamespaceRestoreRecord,
    expectedRestore?: Pick<NamespaceRestoreRecord, 'runId' | 'state'> | null,
  ): Promise<boolean> {
    this.host.assertStarted();
    return withPostgresTransaction(this.host.pool, async client => {
      const current = await client.query<{ state: number; is_global_namespace: boolean; active_cluster_name: string }>(
        'SELECT state, is_global_namespace, active_cluster_name FROM namespaces WHERE id = $1 FOR UPDATE', [namespaceId]);
      const namespace = current.rows[0];
      if (!namespace || namespace.state !== 1 && namespace.state !== 4) return false;
      if (expectedRestore !== undefined && namespace.state !== 1) return false;
      if (namespace?.is_global_namespace && namespace.active_cluster_name !== this.host.localClusterName) {
        throw new NamespaceProgressStoppedError(namespaceId, namespace.state,
          namespace.active_cluster_name, this.host.localClusterName);
      }
      if (namespace.state === 1) {
        if (expectedRestore === undefined) return false;
        const lifecycle = await client.query<{ restore_data_json: unknown }>(
          'SELECT restore_data_json FROM namespace_lifecycle WHERE namespace_id = $1 FOR UPDATE', [namespaceId]);
        const value = lifecycle.rows[0]?.restore_data_json;
        const previousRestore = value === null || value === undefined
          ? undefined
          : jsonValue(value as string | NamespaceRestoreRecord);
        if (expectedRestore === null ? previousRestore !== undefined
          : previousRestore?.runId !== expectedRestore.runId || previousRestore?.state !== expectedRestore.state) {
          return false;
        }
      }
      const updated = await client.query(`UPDATE namespaces SET state = 1, config_version = config_version + 1
        WHERE id = $1 AND state = $2`, [namespaceId, namespace.state]);
      if (updated.rowCount !== 1) return false;
      await client.query(`INSERT INTO namespace_lifecycle(namespace_id) VALUES ($1)
        ON CONFLICT(namespace_id) DO NOTHING`, [namespaceId]);
      await client.query(`UPDATE namespace_lifecycle SET delete_after = NULL, delete_delay_ms = 0,
        resources_deleted = false, restore_data_json = $1::jsonb WHERE namespace_id = $2`,
      [JSON.stringify(restore), namespaceId]);
      await this.host.queueNamespaceReplicationInsideTransaction(client, namespaceId);
      return true;
    });
  }

  async getNamespaceRestore(namespaceId: string): Promise<NamespaceRestoreRecord | undefined> {
    this.host.assertStarted();
    const result = await this.host.pool.query<{ restore_data_json: unknown }>(
      'SELECT restore_data_json FROM namespace_lifecycle WHERE namespace_id = $1', [namespaceId]);
    const value = result.rows[0]?.restore_data_json;
    return value === null || value === undefined ? undefined : jsonValue(value as string | NamespaceRestoreRecord);
  }

  async updateNamespaceRestore(
    namespaceId: string,
    expectedRunId: string,
    restore: NamespaceRestoreRecord,
  ): Promise<boolean> {
    this.host.assertStarted();
    if (restore.runId !== expectedRunId) return false;
    return withPostgresTransaction(this.host.pool, async client => {
      const namespaceResult = await client.query<{
        state: number;
        active_cluster_name: string;
        is_global_namespace: boolean;
      }>('SELECT state, active_cluster_name, is_global_namespace FROM namespaces WHERE id = $1 FOR UPDATE', [namespaceId]);
      const namespace = namespaceResult.rows[0];
      if (!namespace || namespace.state !== 1 ||
        namespace.is_global_namespace && namespace.active_cluster_name !== this.host.localClusterName) return false;
      const current = await client.query<{ restore_data_json: unknown }>(
        'SELECT restore_data_json FROM namespace_lifecycle WHERE namespace_id = $1 FOR UPDATE', [namespaceId]);
      const value = current.rows[0]?.restore_data_json;
      if (value === null || value === undefined) return false;
      const record = jsonValue(value as string | NamespaceRestoreRecord);
      if (record.runId !== expectedRunId ||
        record.state !== temporal.api.enums.v1.NamespaceRestoreState.NAMESPACE_RESTORE_STATE_RUNNING ||
        restore.processedExecutionCount < record.processedExecutionCount) return false;
      await client.query('UPDATE namespace_lifecycle SET restore_data_json = $1::jsonb WHERE namespace_id = $2',
        [JSON.stringify(restore), namespaceId]);
      await this.host.queueNamespaceReplicationInsideTransaction(client, namespaceId);
      return true;
    });
  }

  async hasPendingNamespaceSnapshot(namespaceId: string): Promise<boolean> {
    this.host.assertStarted();
    const result = await this.host.pool.query<{ pending: boolean }>(`SELECT EXISTS (
      SELECT 1 FROM replication_outbox WHERE namespace_id = $1 AND workflow_id = '' AND run_id = ''
    ) AS pending`, [namespaceId]);
    return result.rows[0]?.pending ?? false;
  }

  async deleteNamespace(namespaceId: string, temporaryName: string, deleteDelayMs: number): Promise<boolean> {
    this.host.assertStarted();
    return withPostgresTransaction(this.host.pool, async client => {
      const result = await client.query<{
        state: number;
        is_global_namespace: boolean;
        active_cluster_name: string;
      }>('SELECT state, is_global_namespace, active_cluster_name FROM namespaces WHERE id = $1 FOR UPDATE', [namespaceId]);
      const namespace = result.rows[0];
      if (!namespace) return false;
      if (namespace.is_global_namespace && namespace.active_cluster_name !== this.host.localClusterName) {
        throw new NamespaceProgressStoppedError(namespaceId, namespace.state,
          namespace.active_cluster_name, this.host.localClusterName);
      }
      if (namespace.state === 3) return true;
      await client.query('UPDATE namespaces SET name = $1, state = 3 WHERE id = $2', [temporaryName, namespaceId]);
      await client.query(`INSERT INTO namespace_lifecycle(namespace_id) VALUES ($1)
        ON CONFLICT(namespace_id) DO NOTHING`, [namespaceId]);
      await client.query(`UPDATE namespace_lifecycle SET delete_after = NULL, delete_delay_ms = $1,
        resources_deleted = false, restore_data_json = NULL WHERE namespace_id = $2`, [deleteDelayMs, namespaceId]);
      await this.host.queueNamespaceReplicationInsideTransaction(client, namespaceId);
      return true;
    });
  }

  async listNamespaces(): Promise<NamespaceRecord[]> {
    this.host.assertStarted();
    const result = await this.host.pool.query<NamespaceRow>('SELECT * FROM namespaces WHERE state <> 3');
    return result.rows.map(namespaceRecord)
      .sort((left, right) => compareStringsOrdinal(left.name, right.name));
  }

  async listCustomSearchAttributes(namespaceId: string): Promise<Record<string, number>> {
    this.host.assertStarted();
    const result = await this.host.pool.query<{ attribute_name: string; indexed_value_type: string | number }>(`SELECT attribute_name,
        indexed_value_type FROM custom_search_attributes WHERE namespace_id = $1 ORDER BY attribute_name`, [namespaceId]);
    const namespaceAttributes = Object.fromEntries(result.rows.map(row => [row.attribute_name, Number(row.indexed_value_type)]));
    if (!this.host.clusterSearchAttributesEnabled) return namespaceAttributes;
    const cluster = await this.clusterSearchAttributesInsideTransaction(this.host.pool);
    return { ...cluster.attributes, ...namespaceAttributes };
  }

  async addCustomSearchAttributes(
    namespaceId: string,
    attributes: Record<string, number>,
    typeLimits?: Readonly<Record<number, number>>,
  ): Promise<boolean> {
    this.host.assertStarted();
    const entries = Object.entries(attributes);
    if (!entries.length) return false;
    for (const [name, type] of entries) {
      if (!isValidCustomSearchAttributeDefinition(name, type)) {
        throw new TypeError('PostgreSQL Search Attribute names and indexed value types must be valid');
      }
    }
    if (this.host.clusterSearchAttributesEnabled) {
      return withPostgresTransaction(this.host.pool, async client => {
        await this.host.assertNamespaceCanProgress(client, namespaceId, true);
        const { attributes: current, conflictVersion } = await this.clusterSearchAttributesInsideTransaction(client, true);
        for (const [name] of entries) {
          if (Object.hasOwn(current, name)) return false;
          const legacy = await client.query(`SELECT 1 FROM custom_search_attributes
            JOIN namespaces ON namespaces.id = custom_search_attributes.namespace_id
            WHERE namespaces.state <> 3 AND attribute_name = $1 LIMIT 1`, [name]);
          if (legacy.rowCount) return false;
        }
        await this.writeClusterSearchAttributesInsideTransaction(client, { ...current, ...attributes }, conflictVersion + 1);
        await this.queueClusterSearchAttributesReplicationInsideTransaction(client, namespaceId);
        return true;
      });
    }
    return withPostgresTransaction(this.host.pool, async client => {
      // Keep workflow writes out while the new registry is used to rebuild every workflow index.
      await this.host.assertNamespaceCanProgress(client, namespaceId, true);
      for (const [name] of entries) {
        const existing = await client.query('SELECT 1 FROM custom_search_attributes WHERE namespace_id = $1 AND attribute_name = $2',
        [namespaceId, name]);
        if (existing.rowCount) return false;
      }
      if (typeLimits) {
        const existing = await client.query<{ attribute_name: string; indexed_value_type: number }>(`SELECT attribute_name,
          indexed_value_type FROM custom_search_attributes WHERE namespace_id = $1`, [namespaceId]);
        assertSearchAttributeTypeLimits(
          Object.fromEntries(existing.rows.map(row => [row.attribute_name, Number(row.indexed_value_type)])),
          attributes,
          typeLimits,
        );
      }
      for (const [name, type] of entries) {
        await client.query(`INSERT INTO custom_search_attributes(namespace_id, attribute_name, indexed_value_type, created_at)
          VALUES ($1, $2, $3, $4)`, [namespaceId, name, type, Date.now()]);
      }
      const workflows = await client.query<{ workflow_id: string; run_id: string }>(`SELECT workflow_id, run_id
        FROM workflow_executions WHERE namespace_id = $1 ORDER BY workflow_id, run_id`, [namespaceId]);
      for (const workflow of workflows.rows) {
        await this.host.rebuildWorkflowSearchAttributeValuesInsideTransaction(client, {
          namespaceId, workflowId: workflow.workflow_id, runId: workflow.run_id,
        }, false);
      }
      const archivedWorkflows = await client.query<{ workflow_id: string; run_id: string }>(`SELECT workflow_id, run_id
        FROM archived_workflow_executions WHERE namespace_id = $1 ORDER BY workflow_id, run_id`, [namespaceId]);
      for (const workflow of archivedWorkflows.rows) {
        await this.host.rebuildWorkflowSearchAttributeValuesInsideTransaction(client, {
          namespaceId, workflowId: workflow.workflow_id, runId: workflow.run_id,
        }, true);
      }
      await this.host.queueNamespaceReplicationInsideTransaction(client, namespaceId);
      return true;
    });
  }

  async removeCustomSearchAttributes(namespaceId: string, names: string[]): Promise<boolean> {
    this.host.assertStarted();
    if (!names.length) return false;
    if (this.host.clusterSearchAttributesEnabled) {
      return withPostgresTransaction(this.host.pool, async client => {
        await this.host.assertNamespaceCanProgress(client, namespaceId, true);
        const { attributes: clusterAttributes, conflictVersion } = await this.clusterSearchAttributesInsideTransaction(client, true);
        const namespaceResult = await client.query<{ attribute_name: string }>(`SELECT attribute_name
          FROM custom_search_attributes WHERE namespace_id = $1`, [namespaceId]);
        const namespaceNames = new Set(namespaceResult.rows.map(row => row.attribute_name));
        if (names.some(name => !Object.hasOwn(clusterAttributes, name) && !namespaceNames.has(name))) return false;
        const nextClusterAttributes = { ...clusterAttributes };
        let clusterChanged = false;
        for (const name of names) {
          if (Object.hasOwn(nextClusterAttributes, name)) {
            delete nextClusterAttributes[name];
            clusterChanged = true;
          }
        }
        if (clusterChanged) {
          await this.writeClusterSearchAttributesInsideTransaction(client, nextClusterAttributes, conflictVersion + 1);
        }
        const localNames = names.filter(name => namespaceNames.has(name) && !Object.hasOwn(clusterAttributes, name));
        for (const name of localNames) {
          await client.query('DELETE FROM custom_search_attributes WHERE namespace_id = $1 AND attribute_name = $2',
            [namespaceId, name]);
          await client.query('DELETE FROM workflow_search_attribute_values WHERE namespace_id = $1 AND attribute_name = $2',
            [namespaceId, name]);
          await client.query('DELETE FROM archived_workflow_search_attribute_values WHERE namespace_id = $1 AND attribute_name = $2',
            [namespaceId, name]);
        }
        await this.queueClusterSearchAttributesReplicationInsideTransaction(client, namespaceId);
        return true;
      });
    }
    return withPostgresTransaction(this.host.pool, async client => {
      await this.host.assertNamespaceCanProgress(client, namespaceId, true);
      for (const name of names) {
        const existing = await client.query('SELECT 1 FROM custom_search_attributes WHERE namespace_id = $1 AND attribute_name = $2',
        [namespaceId, name]);
        if (!existing.rowCount) return false;
      }
      for (const name of names) {
        await client.query('DELETE FROM custom_search_attributes WHERE namespace_id = $1 AND attribute_name = $2',
        [namespaceId, name]);
        await client.query('DELETE FROM workflow_search_attribute_values WHERE namespace_id = $1 AND attribute_name = $2',
        [namespaceId, name]);
        await client.query('DELETE FROM archived_workflow_search_attribute_values WHERE namespace_id = $1 AND attribute_name = $2',
        [namespaceId, name]);
      }
      await this.host.queueNamespaceReplicationInsideTransaction(client, namespaceId);
      return true;
    });
  }

  async clusterSearchAttributesInsideTransaction(
    client: Pool | PoolClient,
    lock: boolean | 'share' = false,
  ): Promise<{ attributes: Record<string, number>; conflictVersion: number }> {
    const result = await client.query<{
      attributes_json: Record<string, number> | string;
      conflict_version: string | number;
    }>(`SELECT attributes_json, conflict_version FROM cluster_custom_search_attributes
      WHERE singleton_id = 1${lock === 'share' ? ' FOR SHARE' : lock ? ' FOR UPDATE' : ''}`);
    const row = result.rows[0];
    if (!row) return { attributes: {}, conflictVersion: 0 };
    return {
      attributes: typeof row.attributes_json === 'string'
        ? JSON.parse(row.attributes_json) as Record<string, number>
        : row.attributes_json,
      conflictVersion: Number(row.conflict_version),
    };
  }

  async writeClusterSearchAttributesInsideTransaction(
    client: PoolClient,
    attributes: Record<string, number>,
    conflictVersion: number,
  ): Promise<void> {
    for (const [name, type] of Object.entries(attributes)) {
      if (!isValidCustomSearchAttributeDefinition(name, type)) {
        throw new TypeError('PostgreSQL cluster Search Attributes contain an invalid entry');
      }
    }
    await client.query(`UPDATE cluster_custom_search_attributes SET attributes_json = $1::jsonb, conflict_version = $2
      WHERE singleton_id = 1`, [JSON.stringify(attributes), conflictVersion]);
  }

  private async queueClusterSearchAttributesReplicationInsideTransaction(
    client: PoolClient,
    fallbackNamespaceId: string,
  ): Promise<void> {
    const result = await client.query<{ id: string }>(`SELECT id FROM namespaces WHERE state <> 3
      AND is_global_namespace = true AND active_cluster_name = $1 ORDER BY id`, [this.host.localClusterName]);
    for (const namespace of result.rows) await this.host.queueNamespaceReplicationInsideTransaction(client, namespace.id);
    if (!result.rowCount) await this.host.queueNamespaceReplicationInsideTransaction(client, fallbackNamespaceId);
  }

  async restoreClusterSearchAttributesToNamespaces(): Promise<void> {
    await withPostgresTransaction(this.host.pool, async client => {
      const { attributes, conflictVersion } = await this.clusterSearchAttributesInsideTransaction(client, true);
      const entries = Object.entries(attributes);
      if (!entries.length) return;
      const namespaces = await client.query<{ id: string }>(`SELECT id FROM namespaces WHERE state <> 3 ORDER BY id`);
      const localRows = await client.query<{
        namespace_id: string;
        attribute_name: string;
        indexed_value_type: string | number;
      }>(`SELECT namespace_id, attribute_name, indexed_value_type FROM custom_search_attributes`);
      const localTypes = new Map(localRows.rows.map(row => [
        `${row.namespace_id}\0${row.attribute_name}`, Number(row.indexed_value_type),
      ]));
      for (const namespace of namespaces.rows) {
        for (const [name, type] of entries) {
          const existing = localTypes.get(`${namespace.id}\0${name}`);
          if (existing !== undefined && existing !== type) {
            throw new Error(`Cannot restore cluster Search Attribute ${name}: namespace ${namespace.id} has a different type`);
          }
        }
      }
      for (const namespace of namespaces.rows) {
        let changed = false;
        for (const [name, type] of entries) {
          if (localTypes.has(`${namespace.id}\0${name}`)) continue;
          await client.query(`INSERT INTO custom_search_attributes(
            namespace_id, attribute_name, indexed_value_type, created_at
          ) VALUES ($1, $2, $3, $4) ON CONFLICT(namespace_id, attribute_name) DO NOTHING`,
          [namespace.id, name, type, Date.now()]);
          changed = true;
        }
        if (!changed) continue;
        const active = await client.query<{ workflow_id: string; run_id: string }>(`SELECT workflow_id, run_id
          FROM workflow_executions WHERE namespace_id = $1 ORDER BY workflow_id, run_id`, [namespace.id]);
        const archived = await client.query<{ workflow_id: string; run_id: string }>(`SELECT workflow_id, run_id
          FROM archived_workflow_executions WHERE namespace_id = $1 ORDER BY workflow_id, run_id`, [namespace.id]);
        for (const workflow of active.rows) await this.host.rebuildWorkflowSearchAttributeValuesInsideTransaction(client, {
          namespaceId: namespace.id, workflowId: workflow.workflow_id, runId: workflow.run_id,
        }, false);
        for (const workflow of archived.rows) await this.host.rebuildWorkflowSearchAttributeValuesInsideTransaction(client, {
          namespaceId: namespace.id, workflowId: workflow.workflow_id, runId: workflow.run_id,
        }, true);
      }
      await this.writeClusterSearchAttributesInsideTransaction(client, {}, conflictVersion + 1);
      for (const namespaceId of namespaces.rows.map(row => row.id)) {
        await this.host.queueNamespaceReplicationInsideTransaction(client, namespaceId);
      }
    });
  }
}
