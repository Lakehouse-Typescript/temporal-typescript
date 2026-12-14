/**
 * Namespace mutations: create, update, soft delete and restore, delete, and the custom and
 * cluster-scoped search attribute definitions.
 *
 * Invariants: namespace record mutations run under withNamespaceWriteLock and enqueue a namespace
 * replication marker when they change something; cluster-scoped search attribute changes enqueue a
 * marker for every other namespace, each under its own namespace lock.
 */
import { NamespaceFailoverPendingError, type NewNamespace, type NamespaceRecord, type NamespaceRestoreRecord } from '../domain.js';
import { randomUUID } from 'node:crypto';
import { forEachConcurrent } from '../async-concurrency.js';
import { workflowHistoryShardId } from '../history/history-shards.js';
import { cassandraInt64 } from './cassandra.js';
import type { CassandraNamespaceFailoverTransition } from './cassandra-namespaces.js';
import type { CassandraPrimaryHistoryRuntimeHost } from './cassandra-primary-history-runtime-host.js';
import { leaseRefreshIntervalMs } from '../timers.js';

const CLUSTER_SEARCH_ATTRIBUTE_REPLICATION_BATCH_SIZE = 100;
const CLUSTER_SEARCH_ATTRIBUTE_REPLICATION_MAX_ATTEMPTS = 32;
const CLUSTER_SEARCH_ATTRIBUTE_REPLICATION_LEASE_MS = 30_000;

interface ClusterSearchAttributeReplicationState {
  completedVersion: bigint;
  scanVersion: bigint;
  namespaceCursor: string;
}

/** Members of the owning store that this component reads; see CassandraPrimaryHistoryRuntimeHost. */
export type CassandraPrimaryNamespacesHost = Pick<CassandraPrimaryHistoryRuntimeHost,
  'namespaces' | 'namespaceFailoverFences' | 'replicationOutbox' | 'historyShardCount' | 'workflowVisibility' | 'localClusterName'
  | 'clusterSearchAttributesEnabled' | 'enqueueNamespaceReplicationMarker' | 'withNamespaceWriteLock'
  | 'withNamespaceFailoverFence' | 'connection'
>;

export class CassandraPrimaryNamespaces {
  constructor(private readonly host: CassandraPrimaryNamespacesHost) {}

  async ensureNamespace(input: NewNamespace): Promise<NamespaceRecord> {
    for (let attempt = 0; attempt < 32; attempt += 1) {
      const ensured = await this.host.namespaces.ensureNamespace(input);
      const namespace = await this.host.withNamespaceWriteLock(ensured.id, async () => {
        const current = await this.host.namespaces.getNamespaceById(ensured.id);
        if (!current || current.name !== ensured.name) return undefined;
        await this.host.withNamespaceFailoverFence(current, false, () =>
          this.host.enqueueNamespaceReplicationMarker(current.id));
        return current;
      });
      if (namespace) return namespace;
    }
    throw new Error(`Cassandra namespace ${input.name} changed too often during ensure`);
  }

  async updateNamespace(input: NewNamespace): Promise<NamespaceRecord> {
    return this.host.withNamespaceWriteLock(input.id, async () => {
      const pending = await this.host.namespaces.getNamespaceFailoverTransition(input.id);
      if (pending) {
        if (pending.origin !== 'local' ||
          input.replicationConfig?.activeClusterName !== pending.target.replicationConfig?.activeClusterName ||
          input.failoverVersion !== pending.target.failoverVersion) {
          throw new NamespaceFailoverPendingError(input.id);
        }
        const retry = await this.host.namespaces.stageNamespaceFailoverTransition({
          ...input,
          expectedConfigVersion: input.expectedConfigVersion ?? pending.target.expectedConfigVersion!,
        }, pending.previousFailoverVersion);
        return this.finishNamespaceFailoverTransition(input.id, retry);
      }
      const previous = await this.host.namespaces.getNamespaceById(input.id);
      const failover = previous?.isGlobalNamespace === true &&
        previous.replicationConfig.activeClusterName === this.host.localClusterName &&
        input.replicationConfig?.activeClusterName !== undefined &&
        input.replicationConfig.activeClusterName !== previous.replicationConfig.activeClusterName;
      if (failover) {
        if (input.failoverVersion === undefined || input.failoverVersion <= previous.failoverVersion) {
          throw new TypeError('A Cassandra namespace failover must advance its failover version');
        }
        const transition = await this.host.namespaces.stageNamespaceFailoverTransition({
          ...input,
          expectedConfigVersion: input.expectedConfigVersion ?? previous.configVersion,
        }, previous.failoverVersion);
        return this.finishNamespaceFailoverTransition(input.id, transition);
      }
      const namespace = await this.host.namespaces.updateNamespace({
        ...input,
        ...(input.expectedConfigVersion === undefined && previous
          ? { expectedConfigVersion: previous.configVersion }
          : {}),
      });
      await this.host.withNamespaceFailoverFence(namespace, failover, () =>
        this.host.enqueueNamespaceReplicationMarker(namespace.id, failover));
      return namespace;
    });
  }

  async processPendingNamespaceFailoverTransitions(limit = 100): Promise<number> {
    const pending = await this.host.namespaces.listPendingNamespaceFailoverTransitions(limit);
    let processed = 0;
    let firstError: unknown;
    for (const { namespaceId, transition } of pending) {
      try {
        const recover = async (): Promise<boolean> => {
          if (transition.origin === 'replicated') {
            if (transition.phase === 'fencing') {
              await this.host.namespaceFailoverFences.fenceNamespaceAcrossShards(
                namespaceId,
                transition.previousFailoverVersion,
                transition.target.failoverVersion!,
                this.host.historyShardCount,
              );
              await this.host.namespaces.markReplicatedNamespaceFailoverFenced(namespaceId, transition.id);
              return true;
            }
            if (transition.phase === 'replication-published' &&
              transition.replicationSourceClusterName && transition.replicationSnapshotSequence !== undefined) {
              const key = {
                namespaceId,
                workflowId: '__namespace__',
                runId: '00000000-0000-0000-0000-000000000000',
              };
              const shardId = workflowHistoryShardId(namespaceId, key.workflowId, this.host.historyShardCount);
              const receipt = await this.host.replicationOutbox.getSnapshotReceipt(
                shardId, key, transition.replicationSourceClusterName,
              );
              if (receipt?.receipt.sourceClusterName === transition.replicationSourceClusterName &&
                receipt.receipt.failoverVersion === transition.target.failoverVersion &&
                receipt.receipt.snapshotSequence === transition.replicationSnapshotSequence) {
                await this.host.namespaces.clearNamespaceFailoverTransition(namespaceId, transition.id);
                return true;
              }
            }
            return false;
          }
          await this.finishNamespaceFailoverTransition(namespaceId, transition);
          return true;
        };
        let didWork: boolean;
        if (transition.origin === 'replicated') {
          const namespace = await this.host.namespaces.getNamespaceById(namespaceId);
          if (!namespace) throw new NamespaceFailoverPendingError(namespaceId);
          didWork = await this.host.withNamespaceFailoverFence(namespace, true, () =>
            this.host.withNamespaceWriteLock(namespaceId, recover));
        } else {
          didWork = await this.host.withNamespaceWriteLock(namespaceId, recover);
        }
        if (didWork) processed += 1;
      } catch (error) {
        firstError ??= error;
      }
    }
    if (firstError) throw firstError;
    return processed;
  }

  processClusterSearchAttributeReplicationBatch(
    limit = CLUSTER_SEARCH_ATTRIBUTE_REPLICATION_BATCH_SIZE,
  ): Promise<number> {
    return this.reconcileClusterSearchAttributeReplication(limit, false);
  }

  private async finishNamespaceFailoverTransition(
    namespaceId: string,
    transition: CassandraNamespaceFailoverTransition,
  ): Promise<NamespaceRecord> {
    if (transition.origin !== 'local') throw new NamespaceFailoverPendingError(namespaceId);
    if (transition.phase === 'fencing') {
      await this.host.namespaceFailoverFences.fenceNamespaceAcrossShards(
        namespaceId,
        transition.previousFailoverVersion,
        transition.target.failoverVersion!,
        this.host.historyShardCount,
      );
    }
    const namespace = await this.host.namespaces.publishNamespaceFailoverTransition(namespaceId, transition.id);
    await this.host.withNamespaceFailoverFence(namespace, true, () =>
      this.host.enqueueNamespaceReplicationMarker(namespace.id, true));
    await this.host.namespaces.clearNamespaceFailoverTransition(namespaceId, transition.id);
    return namespace;
  }

  async softDeleteNamespace(namespaceId: string): Promise<boolean> {
    return this.host.withNamespaceWriteLock(namespaceId, async () => {
      const changed = await this.host.namespaces.softDeleteNamespace(namespaceId);
      if (changed) await this.host.enqueueNamespaceReplicationMarker(namespaceId);
      return changed;
    });
  }

  async restoreNamespace(
    namespaceId: string,
    restore: NamespaceRestoreRecord,
    expectedRestore?: Pick<NamespaceRestoreRecord, 'runId' | 'state'> | null,
  ): Promise<boolean> {
    return this.host.withNamespaceWriteLock(namespaceId, async () => {
      const changed = await this.host.namespaces.restoreNamespace(namespaceId, restore, expectedRestore);
      if (changed) await this.host.enqueueNamespaceReplicationMarker(namespaceId);
      return changed;
    });
  }

  async updateNamespaceRestore(
    namespaceId: string,
    expectedRunId: string,
    restore: NamespaceRestoreRecord,
  ): Promise<boolean> {
    return this.host.withNamespaceWriteLock(namespaceId, async () => {
      const changed = await this.host.namespaces.updateNamespaceRestore(namespaceId, expectedRunId, restore);
      if (changed) await this.host.enqueueNamespaceReplicationMarker(namespaceId);
      return changed;
    });
  }

  async deleteNamespace(namespaceId: string, temporaryName: string, deleteDelayMs: number): Promise<boolean> {
    return this.host.withNamespaceWriteLock(namespaceId, async () => {
      const changed = await this.host.namespaces.deleteNamespace(namespaceId, temporaryName, deleteDelayMs);
      if (changed) await this.host.enqueueNamespaceReplicationMarker(namespaceId);
      return changed;
    });
  }

  mutateNamespaceResource<T>(
    namespaceId: string,
    operation: () => Promise<T>,
    changed: (result: T) => boolean = () => true,
  ): Promise<T> {
    return this.host.withNamespaceWriteLock(namespaceId, async () => {
      await this.host.namespaces.assertNamespaceCanProgress(namespaceId);
      const result = await operation();
      if (changed(result)) await this.host.enqueueNamespaceReplicationMarker(namespaceId);
      return result;
    });
  }

  listCustomSearchAttributes(namespaceId: string): Promise<Record<string, number>> {
    if (!this.host.clusterSearchAttributesEnabled) return this.host.workflowVisibility.listCustomSearchAttributes(namespaceId);
    return Promise.all([
      this.host.workflowVisibility.listCustomSearchAttributes(namespaceId),
      this.host.workflowVisibility.listClusterCustomSearchAttributes(),
    ]).then(([namespaceAttributes, cluster]) => ({ ...cluster.attributes, ...namespaceAttributes }));
  }

  addCustomSearchAttributes(
    namespaceId: string,
    attributes: Record<string, number>,
    typeLimits?: Readonly<Record<number, number>>,
  ): Promise<boolean> {
    if (this.host.clusterSearchAttributesEnabled) {
      return this.addClusterSearchAttributes(namespaceId, attributes);
    }
    return this.mutateNamespaceResource(
      namespaceId,
      () => this.host.workflowVisibility.addCustomSearchAttributes(namespaceId, attributes, typeLimits),
      changed => changed,
    );
  }

  removeCustomSearchAttributes(namespaceId: string, names: string[]): Promise<boolean> {
    if (this.host.clusterSearchAttributesEnabled) {
      return this.removeScopedSearchAttributes(namespaceId, names);
    }
    let removedAttributeTypes: Record<string, number> = {};
    return this.mutateNamespaceResource(
      namespaceId,
      async () => {
        const current = await this.host.workflowVisibility.listNamespaceCustomSearchAttributes(namespaceId);
        removedAttributeTypes = Object.fromEntries(names.flatMap(name =>
          current[name] === undefined ? [] : [[name, current[name]!]]));
        return this.host.workflowVisibility.removeCustomSearchAttributes(namespaceId, names);
      },
      changed => changed,
    ).then(async changed => {
      if (changed) {
        await this.host.workflowVisibility.removeObsoleteVisibilitySortIndexEntries(namespaceId, removedAttributeTypes);
      }
      return changed;
    });
  }

  private async addClusterSearchAttributes(namespaceId: string, attributes: Record<string, number>): Promise<boolean> {
    const cluster = await this.host.workflowVisibility.listClusterCustomSearchAttributes();
    if (Object.keys(attributes).some(name => Object.hasOwn(cluster.attributes, name))) return false;
    const namespaces = await this.host.namespaces.listNamespaces();
    for (const namespace of namespaces) {
      const legacy = await this.host.workflowVisibility.listNamespaceCustomSearchAttributes(namespace.id);
      if (Object.keys(attributes).some(name => Object.hasOwn(legacy, name))) return false;
    }
    const added = await this.mutateNamespaceResource(
      namespaceId,
      () => this.host.workflowVisibility.addClusterCustomSearchAttributes(attributes),
      changed => changed,
    );
    if (added) await this.enqueueClusterSearchAttributesReplication(namespaceId);
    return added;
  }

  private async removeScopedSearchAttributes(namespaceId: string, names: string[]): Promise<boolean> {
    const [namespaceAttributes, cluster] = await Promise.all([
      this.host.workflowVisibility.listNamespaceCustomSearchAttributes(namespaceId),
      this.host.workflowVisibility.listClusterCustomSearchAttributes(),
    ]);
    if (names.some(name => !Object.hasOwn(cluster.attributes, name) && !Object.hasOwn(namespaceAttributes, name))) {
      return false;
    }
    const clusterNames = names.filter(name => Object.hasOwn(cluster.attributes, name));
    const namespaceNames = names.filter(name => !Object.hasOwn(cluster.attributes, name));
    let removedClusterAttributeTypes: Record<string, number> = {};
    const removed = await this.mutateNamespaceResource(
      namespaceId,
      async () => {
        let changed = false;
        if (clusterNames.length) {
          const removedClusterAttributes =
            await this.host.workflowVisibility.removeClusterCustomSearchAttributesWithTypes(clusterNames);
          if (removedClusterAttributes) {
            removedClusterAttributeTypes = removedClusterAttributes;
            changed = true;
          }
        }
        if (namespaceNames.length) {
          const localChanged = await this.host.workflowVisibility.removeCustomSearchAttributes(namespaceId, namespaceNames);
          if (localChanged) changed = true;
        }
        return changed;
      },
      changed => changed,
    );
    if (removed && Object.keys(removedClusterAttributeTypes).length > 0) {
      await this.enqueueClusterSearchAttributesReplication(namespaceId);
    }
    if (removed && namespaceNames.length) {
      await this.host.workflowVisibility.removeObsoleteVisibilitySortIndexEntries(
        namespaceId,
        Object.fromEntries(namespaceNames.map(name => [name, namespaceAttributes[name]!])),
      );
    }
    if (removed && Object.keys(removedClusterAttributeTypes).length > 0) {
      const namespaces = await this.host.namespaces.listNamespaces();
      await forEachConcurrent(namespaces, 2, namespace =>
        this.host.workflowVisibility.removeObsoleteVisibilitySortIndexEntries(
          namespace.id, removedClusterAttributeTypes,
        ));
    }
    return removed;
  }

  private async enqueueClusterSearchAttributesReplication(excludedNamespaceId: string): Promise<void> {
    await this.reconcileClusterSearchAttributeReplication(
      CLUSTER_SEARCH_ATTRIBUTE_REPLICATION_BATCH_SIZE, true, excludedNamespaceId,
    );
  }

  private async reconcileClusterSearchAttributeReplication(
    limit: number,
    drainToCompletion: boolean,
    excludedNamespaceId?: string,
  ): Promise<number> {
    if (!this.host.clusterSearchAttributesEnabled) return 0;
    if (!Number.isSafeInteger(limit) || limit < 1) {
      throw new TypeError('Cluster Search Attribute replication batch size must be a positive safe integer');
    }

    const currentCluster = await this.host.workflowVisibility.listClusterCustomSearchAttributes();
    const currentState = await this.readClusterSearchAttributeReplicationState();
    if (currentState.completedVersion >= BigInt(currentCluster.conflictVersion)) return 0;
    return this.withClusterSearchAttributeReplicationLease(async assertLeaseHeld => {
      let processed = 0;
      let failedAttempts = 0;
      while (failedAttempts < CLUSTER_SEARCH_ATTRIBUTE_REPLICATION_MAX_ATTEMPTS) {
        assertLeaseHeld();
        const cluster = await this.host.workflowVisibility.listClusterCustomSearchAttributes();
        const version = BigInt(cluster.conflictVersion);
        const state = await this.readClusterSearchAttributeReplicationState();
        if (state.completedVersion >= version) return processed;

        if (state.scanVersion !== version) {
          const reset = await this.host.connection.execute(`UPDATE ts_cluster_search_attribute_replication_state
              SET scan_version = ?, namespace_cursor = '' WHERE cluster_id = ?
                IF completed_version = ? AND scan_version = ? AND namespace_cursor = ?`,
          [version, this.host.localClusterName, state.completedVersion, state.scanVersion, state.namespaceCursor],
          this.host.connection.conditionalOptions());
          if (!reset.wasApplied()) {
            failedAttempts += 1;
            continue;
          }
          failedAttempts = 0;
          continue;
        }

        const page = await this.host.namespaces.listNamespaceReplicationTargetsPage(state.namespaceCursor, limit);
        for (const namespace of page.namespaces) {
          if (namespace.id === excludedNamespaceId || !namespace.isGlobalNamespace ||
            namespace.replicationConfig.activeClusterName !== this.host.localClusterName) continue;
          await this.host.withNamespaceWriteLock(namespace.id, async () => {
            assertLeaseHeld();
            const current = await this.host.namespaces.getNamespaceById(namespace.id);
            if (!current?.isGlobalNamespace ||
              current.replicationConfig.activeClusterName !== this.host.localClusterName) return;
            assertLeaseHeld();
            await this.host.enqueueNamespaceReplicationMarker(namespace.id);
            processed += 1;
          });
        }

        if (!page.hasMore) {
          assertLeaseHeld();
          const completed = await this.host.connection.execute(`UPDATE ts_cluster_search_attribute_replication_state
              SET completed_version = ?, namespace_cursor = '' WHERE cluster_id = ?
                IF completed_version = ? AND scan_version = ? AND namespace_cursor = ?`,
          [version, this.host.localClusterName, state.completedVersion, version, state.namespaceCursor],
          this.host.connection.conditionalOptions());
          if (completed.wasApplied()) {
            failedAttempts = 0;
            if (!drainToCompletion) return processed;
          } else {
            failedAttempts += 1;
          }
          continue;
        }

        if (page.cursor === state.namespaceCursor) {
          throw new Error('Cassandra namespace page did not advance the Search Attribute replication cursor');
        }
        assertLeaseHeld();
        const advanced = await this.host.connection.execute(`UPDATE ts_cluster_search_attribute_replication_state
            SET namespace_cursor = ? WHERE cluster_id = ?
              IF completed_version = ? AND scan_version = ? AND namespace_cursor = ?`,
        [page.cursor, this.host.localClusterName, state.completedVersion, version, state.namespaceCursor],
        this.host.connection.conditionalOptions());
        if (!advanced.wasApplied()) {
          failedAttempts += 1;
          continue;
        }
        failedAttempts = 0;
        if (!drainToCompletion) return processed;
      }

      throw new Error('Cassandra cluster Search Attribute replication cursor changed too often');
    });
  }

  private async withClusterSearchAttributeReplicationLease(
    operation: (assertLeaseHeld: () => void) => Promise<number>,
  ): Promise<number> {
    const connection = this.host.connection;
    const clusterId = this.host.localClusterName;
    const select = `SELECT lock_owner, lease_until
      FROM ts_cluster_search_attribute_replication_leases WHERE cluster_id = ?`;
    let currentResult = await connection.execute(select, [clusterId]);
    if (!currentResult.rows[0]) {
      await connection.execute(`INSERT INTO ts_cluster_search_attribute_replication_leases(
          cluster_id, lock_owner, lease_until
        ) VALUES (?, '', 0) IF NOT EXISTS`, [clusterId], connection.conditionalOptions());
      currentResult = await connection.execute(select, [clusterId]);
    }
    const current = currentResult.rows[0];
    if (!current) throw new Error('Cassandra cluster Search Attribute replication lease could not be loaded');
    const currentOwner = typeof current.lock_owner === 'string' ? current.lock_owner : '';
    const currentLeaseUntil = cassandraInt64(current.lease_until, 'cluster Search Attribute replication lease');
    if (currentLeaseUntil > BigInt(Date.now())) return 0;

    const owner = randomUUID();
    let leaseUntil = Date.now() + CLUSTER_SEARCH_ATTRIBUTE_REPLICATION_LEASE_MS;
    const acquired = await connection.execute(`UPDATE ts_cluster_search_attribute_replication_leases
        SET lock_owner = ?, lease_until = ? WHERE cluster_id = ?
          IF lock_owner = ? AND lease_until = ?`,
    [owner, BigInt(leaseUntil), clusterId, currentOwner, currentLeaseUntil], connection.conditionalOptions());
    if (!acquired.wasApplied()) return 0;

    let lostLease = false;
    let renewal = Promise.resolve();
    const renew = (): void => {
      renewal = renewal.then(async () => {
        if (lostLease) return;
        const nextLeaseUntil = Date.now() + CLUSTER_SEARCH_ATTRIBUTE_REPLICATION_LEASE_MS;
        const renewed = await connection.execute(`UPDATE ts_cluster_search_attribute_replication_leases
            SET lease_until = ? WHERE cluster_id = ? IF lock_owner = ? AND lease_until = ?`,
        [BigInt(nextLeaseUntil), clusterId, owner, BigInt(leaseUntil)], connection.conditionalOptions());
        if (!renewed.wasApplied()) lostLease = true;
        else leaseUntil = nextLeaseUntil;
      }).catch(() => { lostLease = true; });
    };
    const renewalTimer = setInterval(renew, leaseRefreshIntervalMs(CLUSTER_SEARCH_ATTRIBUTE_REPLICATION_LEASE_MS));
    renewalTimer.unref();
    const assertLeaseHeld = (): void => {
      if (lostLease || Date.now() >= leaseUntil) {
        throw new Error('Cassandra cluster Search Attribute replication lease was lost');
      }
    };
    try {
      const result = await operation(assertLeaseHeld);
      await renewal;
      assertLeaseHeld();
      return result;
    } finally {
      clearInterval(renewalTimer);
      await renewal;
      await connection.execute(`UPDATE ts_cluster_search_attribute_replication_leases
          SET lock_owner = '', lease_until = 0 WHERE cluster_id = ? IF lock_owner = ?`, [clusterId, owner],
      connection.conditionalOptions()).catch(() => undefined);
    }
  }

  private async readClusterSearchAttributeReplicationState(): Promise<ClusterSearchAttributeReplicationState> {
    const select = `SELECT completed_version, scan_version, namespace_cursor
      FROM ts_cluster_search_attribute_replication_state WHERE cluster_id = ?`;
    let result = await this.host.connection.execute(select, [this.host.localClusterName]);
    if (!result.rows[0]) {
      await this.host.connection.execute(`INSERT INTO ts_cluster_search_attribute_replication_state(
          cluster_id, completed_version, scan_version, namespace_cursor
        ) VALUES (?, 0, 0, '') IF NOT EXISTS`, [this.host.localClusterName],
      this.host.connection.conditionalOptions());
      result = await this.host.connection.execute(select, [this.host.localClusterName]);
    }
    const row = result.rows[0];
    if (!row) throw new Error('Cassandra cluster Search Attribute replication state could not be loaded');
    const completedVersion = cassandraInt64(row.completed_version, 'cluster Search Attribute completed version');
    const scanVersion = cassandraInt64(row.scan_version, 'cluster Search Attribute scan version');
    const namespaceCursor = row.namespace_cursor;
    if (completedVersion < 0n || scanVersion < 0n || typeof namespaceCursor !== 'string') {
      throw new Error('Cassandra cluster Search Attribute replication state is invalid');
    }
    return { completedVersion, scanVersion, namespaceCursor };
  }
}
