/**
 * Namespace mutations: create, update, soft delete and restore, delete, and the custom and
 * cluster-scoped search attribute definitions.
 *
 * Invariants: namespace record mutations run under withNamespaceWriteLock and enqueue a namespace
 * replication marker when they change something; cluster-scoped search attribute changes enqueue a
 * marker for every other namespace, each under its own namespace lock.
 */
import { NamespaceFailoverPendingError, type NewNamespace, type NamespaceRecord, type NamespaceRestoreRecord } from '../domain.js';
import { workflowHistoryShardId } from '../history/history-shards.js';
import type { CassandraNamespaceFailoverTransition } from './cassandra-namespaces.js';
import type { CassandraPrimaryHistoryRuntimeHost } from './cassandra-primary-history-runtime-host.js';

/** Members of the owning store that this component reads; see CassandraPrimaryHistoryRuntimeHost. */
export type CassandraPrimaryNamespacesHost = Pick<CassandraPrimaryHistoryRuntimeHost,
  'namespaces' | 'namespaceFailoverFences' | 'replicationOutbox' | 'historyShardCount' | 'workflowVisibility' | 'localClusterName'
  | 'clusterSearchAttributesEnabled' | 'enqueueNamespaceReplicationMarker' | 'withNamespaceWriteLock'
  | 'withNamespaceFailoverFence'
>;

export class CassandraPrimaryNamespaces {
  constructor(private readonly host: CassandraPrimaryNamespacesHost) {}

  async ensureNamespace(input: NewNamespace): Promise<NamespaceRecord> {
    return this.host.withNamespaceWriteLock(input.id, async () => {
      const namespace = await this.host.namespaces.ensureNamespace(input);
      await this.host.withNamespaceFailoverFence(namespace, false, () =>
        this.host.enqueueNamespaceReplicationMarker(namespace.id));
      return namespace;
    });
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
    return this.mutateNamespaceResource(
      namespaceId,
      () => this.host.workflowVisibility.removeCustomSearchAttributes(namespaceId, names),
      changed => changed,
    );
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
    const removed = await this.mutateNamespaceResource(
      namespaceId,
      async () => {
        let changed = false;
        if (clusterNames.length) {
          changed = await this.host.workflowVisibility.removeClusterCustomSearchAttributes(clusterNames);
          if (!changed) return false;
        }
        if (namespaceNames.length) {
          const localChanged = await this.host.workflowVisibility.removeCustomSearchAttributes(namespaceId, namespaceNames);
          if (!localChanged) return false;
          changed = true;
        }
        return changed;
      },
      changed => changed,
    );
    if (removed && clusterNames.length) await this.enqueueClusterSearchAttributesReplication(namespaceId);
    return removed;
  }

  private async enqueueClusterSearchAttributesReplication(excludedNamespaceId: string): Promise<void> {
    const namespaces = await this.host.namespaces.listNamespaces();
    for (const namespace of namespaces) {
      if (!namespace.isGlobalNamespace || namespace.id === excludedNamespaceId ||
        namespace.replicationConfig.activeClusterName !== this.host.localClusterName) continue;
      await this.host.withNamespaceWriteLock(namespace.id, () => this.host.enqueueNamespaceReplicationMarker(namespace.id));
    }
  }
}
