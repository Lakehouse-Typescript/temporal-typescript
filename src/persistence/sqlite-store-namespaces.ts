/**
 * Namespace registry operations: create, read, update, soft delete and restore, deletion
 * scheduling, and the custom and cluster-scoped search attribute definitions stored with
 * namespaces.
 *
 * Invariants: All work is synchronous on the store's single better-sqlite3 connection. A
 * transaction (host.db.transaction) runs to completion before any other call on the store; nested
 * transaction functions become savepoints of the outer one. Namespaces are not shard-scoped;
 * changes that other clusters must see queue a namespace replication record in the same
 * transaction. Methods named *InsideTransaction never open a transaction of their own; they run
 * inside the caller's transaction.
 */
import { temporal } from '../temporal-proto.js';
import { compareStringsOrdinal } from '../string-order.js';
import { assertSearchAttributeTypeLimits, isValidCustomSearchAttributeDefinition } from '../search-attributes.js';
import {
  NamespaceConfigConflictError,
  type NamespaceRecord,
  type NamespaceRestoreRecord,
  type NewNamespace,
  NamespaceProgressStoppedError,
  NamespaceReplicationPendingError,
} from '../domain.js';
import { type NamespaceRow, namespaceRecord } from './sqlite-store-rows.js';
import type { SQLiteEventStoreHost } from './sqlite-store-host.js';

/** Members of the owning store that this component reads; see SQLiteEventStoreHost. */
export type SQLiteNamespaceStoreHost = Pick<SQLiteEventStoreHost,
  'db' | 'statement' | 'localClusterName' | 'initialFailoverVersion' | 'clusterSearchAttributesEnabled' | 'statements'
  | 'rebuildWorkflowSearchAttributeValuesInsideTransaction' | 'queueNamespaceReplicationInsideTransaction'
  | 'queueWorkflowReplicationInsideTransaction' | 'assertNamespaceCanProgress'
>;

export class SQLiteNamespaceStore {
  constructor(private readonly host: SQLiteNamespaceStoreHost) {}

  ensureNamespace(input: NewNamespace): NamespaceRecord {
    return this.host.db.transaction(() => {
      const replicationConfig = input.replicationConfig ?? {
        activeClusterName: this.host.localClusterName,
        clusters: [{ clusterName: this.host.localClusterName }],
      };
      const inserted = this.host.db.prepare(`
        INSERT INTO namespaces(
          id, name, description, owner_email, retention_seconds, state, created_at, data_json, bad_binaries_json,
          active_cluster_name, clusters_json, failover_version, failover_history_json, is_global_namespace,
          history_archival_state, history_archival_uri, visibility_archival_state, visibility_archival_uri,
          custom_search_attribute_aliases_json
        ) VALUES (
          @id, @name, @description, @ownerEmail, @retentionSeconds, 1, @createdAt, @dataJson, @badBinariesJson,
          @activeClusterName, @clustersJson, @failoverVersion, @failoverHistoryJson, @isGlobalNamespace,
          @historyArchivalState, @historyArchivalUri, @visibilityArchivalState, @visibilityArchivalUri,
          @customSearchAttributeAliasesJson
        )
        ON CONFLICT(name) DO NOTHING
      `).run({
        ...input,
        dataJson: JSON.stringify(input.data ?? {}),
        badBinariesJson: JSON.stringify(input.badBinaries ?? {}),
        activeClusterName: replicationConfig.activeClusterName,
        clustersJson: JSON.stringify(replicationConfig.clusters),
        failoverVersion: input.failoverVersion ?? this.host.initialFailoverVersion,
        failoverHistoryJson: JSON.stringify(input.failoverHistory ?? []),
        isGlobalNamespace: input.isGlobalNamespace ? 1 : 0,
        historyArchivalState: input.historyArchivalState ?? 0,
        historyArchivalUri: input.historyArchivalUri ?? '',
        visibilityArchivalState: input.visibilityArchivalState ?? 0,
        visibilityArchivalUri: input.visibilityArchivalUri ?? '',
        customSearchAttributeAliasesJson: JSON.stringify(input.customSearchAttributeAliases ?? {}),
      });
      const row = this.host.statements.getNamespaceByName.get(input.name) as NamespaceRow | undefined;
      if (!row) throw new Error(`Namespace ${input.name} could not be loaded after creation`);
      this.host.db.prepare('INSERT OR IGNORE INTO namespace_lifecycle(namespace_id) VALUES (?)').run(row.id);
      if (inserted.changes > 0) this.host.queueNamespaceReplicationInsideTransaction(row.id);
      return namespaceRecord(row);
    })();
  }

  updateNamespace(input: NewNamespace): NamespaceRecord {
    return this.host.db.transaction(() => {
      const existing = this.host.statements.getNamespaceById.get(input.id) as NamespaceRow | undefined;
      if (!existing) throw new Error(`Namespace ${input.name} could not be loaded before update`);
      const existingConfigVersion = namespaceRecord(existing).configVersion;
      if (input.expectedConfigVersion !== undefined && input.expectedConfigVersion !== existingConfigVersion) {
        throw new NamespaceConfigConflictError(input.id, input.expectedConfigVersion, existingConfigVersion);
      }
      if (existing.is_global_namespace === 1 && existing.active_cluster_name !== this.host.localClusterName) {
        throw new NamespaceProgressStoppedError(input.id, existing.state, existing.active_cluster_name, this.host.localClusterName);
      }
      if (input.replicationConfig && input.replicationConfig.activeClusterName !== existing.active_cluster_name) {
        const pending = this.host.db.prepare('SELECT COUNT(*) AS count FROM replication_outbox WHERE namespace_id = ?')
          .get(input.id) as { count: number };
        if (pending.count > 0) throw new NamespaceReplicationPendingError(input.id, pending.count);
      }
      this.host.db.prepare(`
        UPDATE namespaces
        SET description = ?, owner_email = ?, retention_seconds = ?, data_json = ?,
          bad_binaries_json = COALESCE(?, bad_binaries_json), state = ?,
          config_version = config_version + 1,
          active_cluster_name = COALESCE(?, active_cluster_name),
          clusters_json = COALESCE(?, clusters_json),
          failover_version = COALESCE(?, failover_version),
          failover_history_json = COALESCE(?, failover_history_json),
          is_global_namespace = COALESCE(?, is_global_namespace),
          history_archival_state = COALESCE(?, history_archival_state),
          history_archival_uri = COALESCE(?, history_archival_uri),
          visibility_archival_state = COALESCE(?, visibility_archival_state),
          visibility_archival_uri = COALESCE(?, visibility_archival_uri),
          custom_search_attribute_aliases_json = COALESCE(?, custom_search_attribute_aliases_json)
        WHERE id = ?
      `).run(
        input.description,
        input.ownerEmail,
        input.retentionSeconds,
        JSON.stringify(input.data ?? {}),
        input.badBinaries === undefined ? null : JSON.stringify(input.badBinaries),
        input.state ?? 1,
        input.replicationConfig?.activeClusterName ?? null,
        input.replicationConfig ? JSON.stringify(input.replicationConfig.clusters) : null,
        input.failoverVersion ?? null,
        input.failoverHistory ? JSON.stringify(input.failoverHistory) : null,
        input.isGlobalNamespace === undefined ? null : input.isGlobalNamespace ? 1 : 0,
        input.historyArchivalState ?? null,
        input.historyArchivalUri ?? null,
        input.visibilityArchivalState ?? null,
        input.visibilityArchivalUri ?? null,
        input.customSearchAttributeAliases === undefined ? null : JSON.stringify(input.customSearchAttributeAliases),
        input.id,
      );
      const row = this.host.statements.getNamespaceById.get(input.id) as NamespaceRow | undefined;
      if (!row) throw new Error(`Namespace ${input.name} could not be loaded after update`);
      this.host.queueNamespaceReplicationInsideTransaction(row.id, existing.active_cluster_name === this.host.localClusterName);
      if (row.is_global_namespace === 1 && row.active_cluster_name === this.host.localClusterName &&
        existing.active_cluster_name === row.active_cluster_name &&
        (existing.is_global_namespace !== 1 || existing.clusters_json !== row.clusters_json)) {
        const workflows = this.host.db.prepare(`SELECT namespace_id, workflow_id, run_id FROM workflow_executions
          WHERE namespace_id = ?`).all(row.id) as Array<{
            namespace_id: string;
            workflow_id: string;
            run_id: string;
          }>;
        for (const workflow of workflows) this.host.queueWorkflowReplicationInsideTransaction({
          namespaceId: workflow.namespace_id,
          workflowId: workflow.workflow_id,
          runId: workflow.run_id,
        });
      }
      return namespaceRecord(row);
    })();
  }

  softDeleteNamespace(namespaceId: string): boolean {
    return this.host.db.transaction(() => {
      const current = this.host.db.prepare('SELECT state, active_cluster_name, is_global_namespace FROM namespaces WHERE id = ?')
        .get(namespaceId) as { state: number; active_cluster_name: string; is_global_namespace: number } | undefined;
      if (!current || current.state === 3) return false;
      if (current.is_global_namespace === 1 && current.active_cluster_name !== this.host.localClusterName) {
        throw new NamespaceProgressStoppedError(namespaceId, current.state, current.active_cluster_name, this.host.localClusterName);
      }
      const currentRestore = this.getNamespaceRestore(namespaceId);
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
          this.host.db.prepare(`UPDATE namespace_lifecycle SET restore_data_json = ? WHERE namespace_id = ?`)
            .run(JSON.stringify(failedRestore), namespaceId);
          this.host.queueNamespaceReplicationInsideTransaction(namespaceId);
        }
        return true;
      }
      const updated = this.host.db.prepare(`UPDATE namespaces SET state = 4, config_version = config_version + 1
        WHERE id = ? AND state <> 3`).run(namespaceId);
      if (updated.changes) {
        if (failedRestore) this.host.db.prepare(`UPDATE namespace_lifecycle SET restore_data_json = ?
          WHERE namespace_id = ?`).run(JSON.stringify(failedRestore), namespaceId);
        this.host.queueNamespaceReplicationInsideTransaction(namespaceId);
      }
      return updated.changes > 0;
    })();
  }

  restoreNamespace(
    namespaceId: string,
    restore: NamespaceRestoreRecord,
    expectedRestore?: Pick<NamespaceRestoreRecord, 'runId' | 'state'> | null,
  ): boolean {
    return this.host.db.transaction(() => {
      const current = this.host.db.prepare('SELECT state, active_cluster_name, is_global_namespace FROM namespaces WHERE id = ?')
        .get(namespaceId) as { state: number; active_cluster_name: string; is_global_namespace: number } | undefined;
      if (!current || current.state !== 1 && current.state !== 4) return false;
      if (expectedRestore !== undefined && current.state !== 1) return false;
      if (current?.is_global_namespace === 1 && current.active_cluster_name !== this.host.localClusterName) {
        throw new NamespaceProgressStoppedError(namespaceId, current.state, current.active_cluster_name, this.host.localClusterName);
      }
      if (current.state === 1) {
        if (expectedRestore === undefined) return false;
        const previousRestore = this.getNamespaceRestore(namespaceId);
        if (expectedRestore === null ? previousRestore !== undefined
          : previousRestore?.runId !== expectedRestore.runId || previousRestore?.state !== expectedRestore.state) {
          return false;
        }
      }
      const updated = this.host.db.prepare(`UPDATE namespaces SET state = 1, config_version = config_version + 1
        WHERE id = ? AND state = ?`).run(namespaceId, current.state);
      if (!updated.changes) return false;
      this.host.db.prepare('INSERT OR IGNORE INTO namespace_lifecycle(namespace_id) VALUES (?)').run(namespaceId);
      this.host.db.prepare('UPDATE namespace_lifecycle SET delete_after = NULL, delete_delay_ms = 0, resources_deleted = 0, restore_data_json = ? WHERE namespace_id = ?')
        .run(JSON.stringify(restore), namespaceId);
      this.host.queueNamespaceReplicationInsideTransaction(namespaceId);
      return true;
    })();
  }

  getNamespaceRestore(namespaceId: string): NamespaceRestoreRecord | undefined {
    const row = this.host.db.prepare('SELECT restore_data_json FROM namespace_lifecycle WHERE namespace_id = ?')
      .get(namespaceId) as { restore_data_json: string | null } | undefined;
    if (!row?.restore_data_json) return undefined;
    return JSON.parse(row.restore_data_json) as NamespaceRestoreRecord;
  }

  updateNamespaceRestore(
    namespaceId: string,
    expectedRunId: string,
    restore: NamespaceRestoreRecord,
  ): boolean {
    if (restore.runId !== expectedRunId) return false;
    return this.host.db.transaction(() => {
      const current = this.host.db.prepare(`SELECT namespace_lifecycle.restore_data_json, namespaces.state,
          namespaces.active_cluster_name, namespaces.is_global_namespace
        FROM namespace_lifecycle JOIN namespaces ON namespaces.id = namespace_lifecycle.namespace_id
        WHERE namespace_lifecycle.namespace_id = ?`).get(namespaceId) as {
          restore_data_json: string | null;
          state: number;
          active_cluster_name: string;
          is_global_namespace: number;
        } | undefined;
      if (!current?.restore_data_json || current.state !== 1) return false;
      if (current.is_global_namespace === 1 && current.active_cluster_name !== this.host.localClusterName) return false;
      const record = JSON.parse(current.restore_data_json) as NamespaceRestoreRecord;
      if (record.runId !== expectedRunId ||
        record.state !== temporal.api.enums.v1.NamespaceRestoreState.NAMESPACE_RESTORE_STATE_RUNNING ||
        restore.processedExecutionCount < record.processedExecutionCount) return false;
      const updated = this.host.db.prepare(`UPDATE namespace_lifecycle SET restore_data_json = ?
        WHERE namespace_id = ?`).run(JSON.stringify(restore), namespaceId);
      if (!updated.changes) return false;
      this.host.queueNamespaceReplicationInsideTransaction(namespaceId);
      return true;
    })();
  }

  hasPendingNamespaceSnapshot(namespaceId: string): boolean {
    const pending = this.host.db.prepare(`SELECT 1 FROM replication_outbox WHERE namespace_id = ?
      AND workflow_id = '' AND run_id = '' LIMIT 1`).get(namespaceId);
    return pending !== undefined;
  }

  deleteNamespace(namespaceId: string, temporaryName: string, deleteDelayMs: number): boolean {
    return this.host.db.transaction(() => {
      const namespace = this.host.db.prepare(`SELECT id, state, active_cluster_name, is_global_namespace FROM namespaces WHERE id = ?`)
        .get(namespaceId) as { id: string; state: number; active_cluster_name: string; is_global_namespace: number } | undefined;
      if (!namespace) return false;
      if (namespace.is_global_namespace === 1 && namespace.active_cluster_name !== this.host.localClusterName) {
        throw new NamespaceProgressStoppedError(namespaceId, namespace.state, namespace.active_cluster_name, this.host.localClusterName);
      }
      if (namespace.state === 3) return true;
      this.host.db.prepare('UPDATE namespaces SET name = ?, state = 3 WHERE id = ?').run(temporaryName, namespaceId);
      this.host.db.prepare('INSERT OR IGNORE INTO namespace_lifecycle(namespace_id) VALUES (?)').run(namespaceId);
      this.host.db.prepare('UPDATE namespace_lifecycle SET delete_after = NULL, delete_delay_ms = ?, resources_deleted = 0, restore_data_json = NULL WHERE namespace_id = ?')
        .run(deleteDelayMs, namespaceId);
      this.host.queueNamespaceReplicationInsideTransaction(namespaceId);
      return true;
    })();
  }

  // Unlike the store's internal lookups (statements.getNamespaceBy*), these return a DELETED (state 3)
  // namespace under its temporary name until processDueNamespaceDeletions removes the row, as the
  // PostgreSQL, MySQL and Cassandra stores do.
  getNamespaceByName(name: string): NamespaceRecord | undefined {
    const row = this.host.statement('SELECT * FROM namespaces WHERE name = ?').get(name) as NamespaceRow | undefined;
    return row ? namespaceRecord(row) : undefined;
  }

  getNamespaceById(id: string): NamespaceRecord | undefined {
    const row = this.host.statement('SELECT * FROM namespaces WHERE id = ?').get(id) as NamespaceRow | undefined;
    return row ? namespaceRecord(row) : undefined;
  }

  listNamespaces(): NamespaceRecord[] {
    return (this.host.db.prepare('SELECT * FROM namespaces WHERE state <> 3').all() as NamespaceRow[])
      .map(namespaceRecord)
      .sort((left, right) => compareStringsOrdinal(left.name, right.name));
  }

  listCustomSearchAttributes(namespaceId: string): Record<string, number> {
    const rows = this.host.db.prepare(`SELECT attribute_name, indexed_value_type FROM custom_search_attributes
      WHERE namespace_id = ? ORDER BY attribute_name`).all(namespaceId) as Array<{
        attribute_name: string;
        indexed_value_type: number;
      }>;
    const namespaceAttributes = Object.fromEntries(rows.map(row => [row.attribute_name, row.indexed_value_type]));
    if (!this.host.clusterSearchAttributesEnabled) return namespaceAttributes;
    return { ...this.clusterSearchAttributesInsideTransaction().attributes, ...namespaceAttributes };
  }

  addCustomSearchAttributes(
    namespaceId: string,
    attributes: Record<string, number>,
    typeLimits?: Readonly<Record<number, number>>,
  ): boolean {
    const entries = Object.entries(attributes);
    if (!entries.length) return false;
    for (const [name, type] of entries) {
      if (!isValidCustomSearchAttributeDefinition(name, type)) {
        throw new TypeError('SQLite Search Attribute names and indexed value types must be valid');
      }
    }
    if (this.host.clusterSearchAttributesEnabled) {
      return this.host.db.transaction(() => {
        this.host.assertNamespaceCanProgress(namespaceId);
        const { attributes: current, conflictVersion } = this.clusterSearchAttributesInsideTransaction();
        for (const [name] of entries) {
          if (Object.hasOwn(current, name) || this.host.db.prepare(`SELECT 1 FROM custom_search_attributes
            JOIN namespaces ON namespaces.id = custom_search_attributes.namespace_id
            WHERE namespaces.state <> 3 AND attribute_name = ? LIMIT 1`).get(name)) return false;
        }
        this.writeClusterSearchAttributesInsideTransaction({ ...current, ...attributes }, conflictVersion + 1);
        this.queueClusterSearchAttributesReplicationInsideTransaction(namespaceId);
        return true;
      })();
    }
    return this.host.db.transaction(() => {
      this.host.assertNamespaceCanProgress(namespaceId);
      const exists = this.host.db.prepare(`SELECT 1 FROM custom_search_attributes
        WHERE namespace_id = ? AND attribute_name = ?`);
      for (const [name] of entries) if (exists.get(namespaceId, name)) return false;
      if (typeLimits) {
        assertSearchAttributeTypeLimits(this.listCustomSearchAttributes(namespaceId), attributes, typeLimits);
      }
      const insert = this.host.db.prepare(`INSERT INTO custom_search_attributes(
        namespace_id, attribute_name, indexed_value_type, created_at
      ) VALUES (?, ?, ?, ?)`);
      for (const [name, type] of entries) insert.run(namespaceId, name, type, Date.now());
      const active = this.host.db.prepare(`SELECT workflow_id, run_id FROM workflow_executions WHERE namespace_id = ?`)
        .all(namespaceId) as Array<{ workflow_id: string; run_id: string }>;
      const archived = this.host.db.prepare(`SELECT workflow_id, run_id FROM archived_workflow_executions WHERE namespace_id = ?`)
        .all(namespaceId) as Array<{ workflow_id: string; run_id: string }>;
      for (const row of active) this.host.rebuildWorkflowSearchAttributeValuesInsideTransaction({
        namespaceId, workflowId: row.workflow_id, runId: row.run_id,
      }, false);
      for (const row of archived) this.host.rebuildWorkflowSearchAttributeValuesInsideTransaction({
        namespaceId, workflowId: row.workflow_id, runId: row.run_id,
      }, true);
      this.host.queueNamespaceReplicationInsideTransaction(namespaceId);
      return true;
    })();
  }

  removeCustomSearchAttributes(namespaceId: string, names: string[]): boolean {
    if (!names.length) return false;
    if (this.host.clusterSearchAttributesEnabled) {
      return this.host.db.transaction(() => {
        this.host.assertNamespaceCanProgress(namespaceId);
        const { attributes: clusterAttributes, conflictVersion } = this.clusterSearchAttributesInsideTransaction();
        const namespaceAttributes = this.host.db.prepare(`SELECT attribute_name FROM custom_search_attributes
          WHERE namespace_id = ?`).all(namespaceId) as Array<{ attribute_name: string }>;
        const namespaceNames = new Set(namespaceAttributes.map(row => row.attribute_name));
        if (names.some(name => !Object.hasOwn(clusterAttributes, name) && !namespaceNames.has(name))) return false;
        const nextClusterAttributes = { ...clusterAttributes };
        let clusterChanged = false;
        for (const name of names) {
          if (Object.hasOwn(nextClusterAttributes, name)) {
            delete nextClusterAttributes[name];
            clusterChanged = true;
          }
        }
        if (clusterChanged) this.writeClusterSearchAttributesInsideTransaction(nextClusterAttributes, conflictVersion + 1);
        const localNames = names.filter(name => namespaceNames.has(name) && !Object.hasOwn(clusterAttributes, name));
        if (localNames.length) {
          const remove = this.host.db.prepare(`DELETE FROM custom_search_attributes
            WHERE namespace_id = ? AND attribute_name = ?`);
          const removeValues = this.host.db.prepare(`DELETE FROM workflow_search_attribute_values
            WHERE namespace_id = ? AND attribute_name = ?`);
          const removeArchivedValues = this.host.db.prepare(`DELETE FROM archived_workflow_search_attribute_values
            WHERE namespace_id = ? AND attribute_name = ?`);
          for (const name of localNames) {
            remove.run(namespaceId, name);
            removeValues.run(namespaceId, name);
            removeArchivedValues.run(namespaceId, name);
          }
        }
        this.queueClusterSearchAttributesReplicationInsideTransaction(namespaceId);
        return true;
      })();
    }
    return this.host.db.transaction(() => {
      this.host.assertNamespaceCanProgress(namespaceId);
      const exists = this.host.db.prepare(`SELECT 1 FROM custom_search_attributes
        WHERE namespace_id = ? AND attribute_name = ?`);
      for (const name of names) if (!exists.get(namespaceId, name)) return false;
      const remove = this.host.db.prepare(`DELETE FROM custom_search_attributes
        WHERE namespace_id = ? AND attribute_name = ?`);
      const removeValues = this.host.db.prepare(`DELETE FROM workflow_search_attribute_values
        WHERE namespace_id = ? AND attribute_name = ?`);
      const removeArchivedValues = this.host.db.prepare(`DELETE FROM archived_workflow_search_attribute_values
        WHERE namespace_id = ? AND attribute_name = ?`);
      for (const name of names) remove.run(namespaceId, name);
      for (const name of names) {
        removeValues.run(namespaceId, name);
        removeArchivedValues.run(namespaceId, name);
      }
      this.host.queueNamespaceReplicationInsideTransaction(namespaceId);
      return true;
    })();
  }

  clusterSearchAttributesInsideTransaction(): { attributes: Record<string, number>; conflictVersion: number } {
    const row = this.host.db.prepare(`SELECT attributes_json, conflict_version
      FROM cluster_custom_search_attributes WHERE singleton_id = 1`).get() as {
        attributes_json: string;
        conflict_version: number;
      } | undefined;
    if (!row) return { attributes: {}, conflictVersion: 0 };
    return {
      attributes: JSON.parse(row.attributes_json) as Record<string, number>,
      conflictVersion: row.conflict_version,
    };
  }

  writeClusterSearchAttributesInsideTransaction(attributes: Record<string, number>, conflictVersion: number): void {
    for (const [name, type] of Object.entries(attributes)) {
      if (!isValidCustomSearchAttributeDefinition(name, type)) {
        throw new TypeError('SQLite cluster Search Attributes contain an invalid entry');
      }
    }
    this.host.db.prepare(`UPDATE cluster_custom_search_attributes SET attributes_json = ?, conflict_version = ?
      WHERE singleton_id = 1`).run(JSON.stringify(attributes), conflictVersion);
  }

  private queueClusterSearchAttributesReplicationInsideTransaction(fallbackNamespaceId: string): void {
    const namespaces = this.host.db.prepare(`SELECT id FROM namespaces WHERE state <> 3
      AND is_global_namespace = 1 AND active_cluster_name = ? ORDER BY id`)
      .all(this.host.localClusterName) as Array<{ id: string }>;
    for (const namespace of namespaces) this.host.queueNamespaceReplicationInsideTransaction(namespace.id);
    if (!namespaces.length) this.host.queueNamespaceReplicationInsideTransaction(fallbackNamespaceId);
  }

  promoteNamespaceSearchAttributesToCluster(): void {
    const rows = this.host.db.prepare(`SELECT custom_search_attributes.namespace_id, attribute_name, indexed_value_type
      FROM custom_search_attributes JOIN namespaces ON namespaces.id = custom_search_attributes.namespace_id
      WHERE namespaces.state <> 3 ORDER BY namespace_id, attribute_name`).all() as Array<{
        namespace_id: string;
        attribute_name: string;
        indexed_value_type: number;
      }>;
    if (!rows.length) return;
    this.host.db.transaction(() => {
      const { attributes: current, conflictVersion } = this.clusterSearchAttributesInsideTransaction();
      const types = new Map<string, number | null>();
      for (const row of rows) {
        const existing = types.get(row.attribute_name);
        if (existing === undefined) types.set(row.attribute_name, row.indexed_value_type);
        else if (existing !== row.indexed_value_type) types.set(row.attribute_name, null);
      }
      const promoted = Object.fromEntries([...types]
        .filter(([name, type]) => type !== null && (current[name] === undefined || current[name] === type))
        .map(([name, type]) => [name, type as number]));
      const names = Object.keys(promoted);
      if (!names.length) return;
      const next = { ...current, ...promoted };
      const changed = names.some(name => current[name] === undefined);
      if (changed) this.writeClusterSearchAttributesInsideTransaction(next, conflictVersion + 1);
      const promotedNames = new Set(names);
      const deleteAttribute = this.host.db.prepare(`DELETE FROM custom_search_attributes
        WHERE namespace_id = ? AND attribute_name = ?`);
      const affected = new Set<string>();
      for (const row of rows) {
        if (!promotedNames.has(row.attribute_name)) continue;
        deleteAttribute.run(row.namespace_id, row.attribute_name);
        affected.add(row.namespace_id);
      }
      for (const namespaceId of affected) this.host.queueNamespaceReplicationInsideTransaction(namespaceId);
    })();
  }

  restoreClusterSearchAttributesToNamespaces(): void {
    const { attributes, conflictVersion } = this.clusterSearchAttributesInsideTransaction();
    const entries = Object.entries(attributes);
    if (!entries.length) return;
    this.host.db.transaction(() => {
      const namespaces = this.host.db.prepare('SELECT id FROM namespaces WHERE state <> 3 ORDER BY id').all() as Array<{ id: string }>;
      for (const namespace of namespaces) {
        for (const [name, type] of entries) {
          const existing = this.host.db.prepare(`SELECT indexed_value_type FROM custom_search_attributes
            WHERE namespace_id = ? AND attribute_name = ?`).get(namespace.id, name) as { indexed_value_type: number } | undefined;
          if (existing && Number(existing.indexed_value_type) !== type) {
            throw new Error(`Cannot restore cluster Search Attribute ${name}: namespace ${namespace.id} has a different type`);
          }
        }
      }
      const insert = this.host.db.prepare(`INSERT OR IGNORE INTO custom_search_attributes(
        namespace_id, attribute_name, indexed_value_type, created_at
      ) VALUES (?, ?, ?, ?)`);
      for (const namespace of namespaces) {
        let changed = false;
        for (const [name, type] of entries) {
          changed = insert.run(namespace.id, name, type, Date.now()).changes > 0 || changed;
        }
        if (changed) {
          const active = this.host.db.prepare(`SELECT workflow_id, run_id FROM workflow_executions WHERE namespace_id = ?`)
            .all(namespace.id) as Array<{ workflow_id: string; run_id: string }>;
          const archived = this.host.db.prepare(`SELECT workflow_id, run_id FROM archived_workflow_executions WHERE namespace_id = ?`)
            .all(namespace.id) as Array<{ workflow_id: string; run_id: string }>;
          for (const row of active) this.host.rebuildWorkflowSearchAttributeValuesInsideTransaction({
            namespaceId: namespace.id, workflowId: row.workflow_id, runId: row.run_id,
          }, false);
          for (const row of archived) this.host.rebuildWorkflowSearchAttributeValuesInsideTransaction({
            namespaceId: namespace.id, workflowId: row.workflow_id, runId: row.run_id,
          }, true);
        }
      }
      this.writeClusterSearchAttributesInsideTransaction({}, conflictVersion + 1);
      for (const namespace of namespaces) this.host.queueNamespaceReplicationInsideTransaction(namespace.id);
    })();
  }
}
