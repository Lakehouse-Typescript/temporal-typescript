/**
 * Workflow deletion and retention: deleting a workflow (normal and forced), finding and deleting
 * workflows past retention, and deleting namespaces whose deletion is due along with their
 * namespace-scoped resources.
 *
 * Invariants: workflow deletion is fenced by the shard range ID (requiredRangeId); namespace
 * deletion steps run under withNamespaceWriteLock.
 */
import { types } from 'cassandra-driver';
import { forEachConcurrent } from '../async-concurrency.js';
import type { CassandraStatement } from './cassandra.js';
import { commitCassandraHistoryShardBatch } from './cassandra-history-shards.js';
import {
  CASSANDRA_CURRENT_EXECUTION_RUN_ID,
  CASSANDRA_WORKFLOW_EXECUTION_ROW_TYPE,
  type CassandraWorkflowCurrentExecutionKey,
  type CassandraWorkflowExecutionKey,
} from './cassandra-workflows.js';
import type { WorkflowRetentionResult } from './store.js';
import { type WorkflowKey, HistoryShardOwnershipLostError, type WorkflowListCursor } from '../domain.js';
import { workflowHistoryShardId } from '../history/history-shards.js';
import { compareStringsOrdinal } from '../string-order.js';
import {
  archivedWorkflowRowType,
  workflowTimeSkippingIndexStatement,
  archivedWorkflowDeleteStatements,
} from './cassandra-primary-history-helpers.js';
import type { CassandraPrimaryHistoryRuntimeHost } from './cassandra-primary-history-runtime-host.js';

// Each candidate checks callbacks and tasks in parallel, so four checks cap active reads at eight.
const workflowRetentionPrerequisiteConcurrency = 4;

/** Members of the owning store that this component reads; see CassandraPrimaryHistoryRuntimeHost. */
export type CassandraPrimaryRetentionHost = Pick<CassandraPrimaryHistoryRuntimeHost,
  'executions' | 'namespaces' | 'chasm' | 'workflowRules' | 'workflowVisibility' | 'localClusterName' | 'historyTasks'
  | 'historyTaskLeases' | 'callbackDeliveries' | 'replicationOutbox' | 'workflowQueries'
  | 'workflowHistoryChanges' | 'workflowStateChanges' | 'shardCoordinator' | 'connection' | 'historyShardCount'
  | 'isHistoryClusterLeader' | 'ownsHistoryShard' | 'deleteWorkflowUpdateAdmissionsAfterCommit'
  | 'getWorkflowRecord' | 'deleteReportedProblemsStatement' | 'getWorkflow' | 'getArchivedWorkflowPayload'
  | 'removeArchivedWorkflowSortIndex' | 'removeArchivedWorkflowKeyIndex' | 'forEachArchivedWorkflowPayload'
  | 'archiveWorkflowForDeletion' | 'namespacePartitionKeys' | 'workflowReplicationOutboxStatements'
  | 'enqueueNamespaceReplicationMarker' | 'withNamespaceWriteLock' | 'withWorkflowWriteLock' | 'requiredRangeId'
  | 'requiredOwnedShardRangeId'
>;

export class CassandraPrimaryRetention {
  constructor(private readonly host: CassandraPrimaryRetentionHost) {}

  async deleteWorkflowExecution(
    key: CassandraWorkflowExecutionKey,
    additionalStatements: readonly CassandraStatement[] = [],
  ): Promise<void> {
    const workflowKey = { namespaceId: key.namespaceId, workflowId: key.workflowId, runId: key.runId };
    return this.host.withWorkflowWriteLock(workflowKey, () =>
      this.deleteWorkflowExecutionInsideLock(key, additionalStatements));
  }

  private async deleteWorkflowExecutionInsideLock(
    key: CassandraWorkflowExecutionKey,
    additionalStatements: readonly CassandraStatement[] = [],
  ): Promise<void> {
    const rangeId = await this.host.requiredRangeId(key);
    const deletesArchivedWorkflow = additionalStatements.some(statement =>
      statement.parameters?.[1] === archivedWorkflowRowType);
    const archived = deletesArchivedWorkflow
      ? await this.host.getArchivedWorkflowPayload(key)
      : undefined;
    const execution = await this.host.executions.getWorkflowExecution(key);
    const deleteTasks = await this.host.historyTasks.getTasksForWorkflow(key.shardId, key);
    const callbackRows = await this.host.callbackDeliveries.listForWorkflow(key.shardId, key);
    const replicationStatements = execution
      ? await this.host.workflowReplicationOutboxStatements(
        key,
        key.shardId,
        rangeId,
        execution.databaseRecordVersion + 1n,
      )
      : [];
    await this.host.executions.deleteWorkflowExecution(key, rangeId, deleteTasks, [
      ...deleteTasks.flatMap(task => {
        const statement = this.host.historyTaskLeases.deleteStatementForTask(task);
        return statement ? [statement] : [];
      }),
      ...callbackRows.flatMap(row => this.host.callbackDeliveries.deleteStatements(row)),
      ...additionalStatements,
      ...replicationStatements,
      this.host.deleteReportedProblemsStatement(key),
      workflowTimeSkippingIndexStatement(key, key.shardId, false),
      ...(execution ? [this.host.workflowVisibility.outboxStatement(
        key.shardId,
        key,
        execution.databaseRecordVersion + 1n,
      )] : []),
    ]);
    await this.host.deleteWorkflowUpdateAdmissionsAfterCommit(key);
    if (deletesArchivedWorkflow) await this.host.removeArchivedWorkflowKeyIndex(key);
    if (archived?.complete) await this.host.removeArchivedWorkflowSortIndex(key, archived);
    await this.host.executions.deleteHistoryTree(key.runId);
    this.host.workflowHistoryChanges.notify(key);
    this.host.workflowStateChanges.notify(key);
  }

  async forceDeleteWorkflow(key: WorkflowKey): Promise<boolean> {
    return this.host.withWorkflowWriteLock(key, async () => {
      const shardId = workflowHistoryShardId(key.namespaceId, key.workflowId, this.host.historyShardCount);
      const [record, archived] = await Promise.all([
        this.host.getWorkflowRecord({ ...key, shardId }),
        this.host.getArchivedWorkflowPayload(key),
      ]);
      if (!record && !archived) return false;
      if (record) {
        await this.deleteWorkflowExecutionInsideLock({ ...key, shardId }, archivedWorkflowDeleteStatements(shardId, key));
        return true;
      }

      const rangeId = await this.host.requiredRangeId({ ...key, shardId });
      const replicationStatements = await this.host.workflowReplicationOutboxStatements(key, shardId, rangeId, 1n);
      const deleted = await commitCassandraHistoryShardBatch(this.host.connection, shardId, rangeId, [
        ...archivedWorkflowDeleteStatements(shardId, key),
        ...replicationStatements,
        this.host.deleteReportedProblemsStatement({ ...key, shardId }),
        workflowTimeSkippingIndexStatement(key, shardId, false),
      ]);
      if (!deleted) throw new HistoryShardOwnershipLostError(shardId);
      await this.host.deleteWorkflowUpdateAdmissionsAfterCommit(key);
      await this.host.removeArchivedWorkflowKeyIndex(key);
      if (archived?.complete) await this.host.removeArchivedWorkflowSortIndex(key, archived);
      this.host.workflowHistoryChanges.notify(key);
      this.host.workflowStateChanges.notify(key);
      return true;
    });
  }

  async deleteWorkflow(key: WorkflowKey): Promise<boolean> {
    return this.host.withWorkflowWriteLock(key, async () => {
      const [workflow, namespace] = await Promise.all([
        this.host.getWorkflow(key),
        this.host.namespaces.getNamespaceById(key.namespaceId),
      ]);
      if (!workflow || !namespace || workflow.status === 'running' || workflow.status === 'paused' ||
        namespace.replicationConfig.activeClusterName !== this.host.localClusterName) return false;
      const shardId = workflowHistoryShardId(key.namespaceId, key.workflowId, this.host.historyShardCount);
      if (!await this.host.ownsHistoryShard(shardId)) return false;
      await this.host.archiveWorkflowForDeletion(key);
      await this.deleteWorkflowExecutionInsideLock({ ...key, shardId });
      return true;
    });
  }

  async listDueWorkflowRetention(now: number, limit: number, afterKey?: WorkflowKey): Promise<WorkflowKey[]> {
    if (!Number.isSafeInteger(now) || now < 0 || !Number.isSafeInteger(limit) || limit < 1) {
      throw new RangeError('Cassandra workflow retention request is invalid');
    }
    if (!await this.host.isHistoryClusterLeader()) return [];
    const batchSize = Math.min(1000, limit);
    const ownedShards = new Set(await this.host.shardCoordinator.ownedShardIds());
    if (ownedShards.size === 0) return [];
    const namespaces = (await this.host.namespaces.listNamespaces()).filter(namespace =>
      (namespace.state === 1 || namespace.state === 2) &&
      namespace.replicationConfig.activeClusterName === this.host.localClusterName);
    const compareKeys = (left: WorkflowKey, right: WorkflowKey): number =>
      compareStringsOrdinal(left.namespaceId, right.namespaceId) ||
      compareStringsOrdinal(left.workflowId, right.workflowId) || compareStringsOrdinal(left.runId, right.runId);
    const keyId = (key: WorkflowKey): string => JSON.stringify([key.namespaceId, key.workflowId, key.runId]);
    const candidates: WorkflowKey[] = [];
    const retainedCandidateKeys = new Set<string>();
    const canRetainCandidate = (key: WorkflowKey): boolean => {
      if (afterKey && compareKeys(key, afterKey) <= 0) return false;
      if (retainedCandidateKeys.has(keyId(key))) return false;
      return candidates.length < batchSize || compareKeys(key, candidates[0]!) < 0;
    };
    const siftCandidateUp = (start: number): void => {
      let index = start;
      while (index > 0) {
        const parent = Math.floor((index - 1) / 2);
        if (compareKeys(candidates[parent]!, candidates[index]!) >= 0) return;
        [candidates[parent], candidates[index]] = [candidates[index]!, candidates[parent]!];
        index = parent;
      }
    };
    const siftCandidateDown = (start: number): void => {
      let index = start;
      while (true) {
        const left = index * 2 + 1;
        const right = left + 1;
        let largest = index;
        if (left < candidates.length && compareKeys(candidates[left]!, candidates[largest]!) > 0) largest = left;
        if (right < candidates.length && compareKeys(candidates[right]!, candidates[largest]!) > 0) largest = right;
        if (largest === index) return;
        [candidates[index], candidates[largest]] = [candidates[largest]!, candidates[index]!];
        index = largest;
      }
    };
    const retainCandidate = (key: WorkflowKey): void => {
      const id = keyId(key);
      if (candidates.length < batchSize) {
        candidates.push(key);
        retainedCandidateKeys.add(id);
        siftCandidateUp(candidates.length - 1);
        return;
      }
      const largest = candidates[0]!;
      if (compareKeys(key, largest) >= 0) return;
      retainedCandidateKeys.delete(keyId(largest));
      candidates[0] = key;
      retainedCandidateKeys.add(id);
      siftCandidateDown(0);
    };
    const inFlightCandidateKeys = new Set<string>();
    const retainEligibleCandidate = async (key: WorkflowKey, shardId: number): Promise<void> => {
      const id = keyId(key);
      if (!canRetainCandidate(key) || inFlightCandidateKeys.has(id)) return;
      inFlightCandidateKeys.add(id);
      try {
        if (await this.workflowRetentionPrerequisites(key, shardId)) retainCandidate(key);
      } finally {
        inFlightCandidateKeys.delete(id);
      }
    };
    for (const namespace of namespaces) {
      const retentionMs = namespace.retentionSeconds * 1000;
      if (!Number.isSafeInteger(retentionMs)) continue;
      let visibilityCursor: WorkflowListCursor | undefined;
      for (;;) {
        const page = await this.host.workflowVisibility.listVisibilityDocumentsPage(
          [namespace.id], { includeInternal: true }, 1_000, visibilityCursor, false,
        );
        if (page.records.length !== page.cursors.length) {
          throw new TypeError('Workflow retention visibility records and cursors do not match');
        }
        if (page.records.length === 0) break;
        const pageCandidates: Array<{ key: WorkflowKey; shardId: number }> = [];
        for (const document of page.records) {
          const shardId = document.historyShardId;
          if (!Number.isSafeInteger(shardId) || !ownedShards.has(shardId!) ||
            document.status === 'running' || document.status === 'paused' ||
            document.closeTime === null || document.closeTime === undefined ||
            document.closeTime + retentionMs > now) continue;
          const key = { namespaceId: namespace.id, workflowId: document.workflowId, runId: document.runId };
          pageCandidates.push({ key, shardId: shardId! });
        }
        pageCandidates.sort((left, right) => compareKeys(left.key, right.key));
        await forEachConcurrent(pageCandidates, workflowRetentionPrerequisiteConcurrency,
          candidate => retainEligibleCandidate(candidate.key, candidate.shardId));
        if (page.records.length < 1_000) break;
        const nextCursor = page.cursors[page.cursors.length - 1];
        if (!nextCursor) throw new TypeError('Workflow retention visibility page cursor is missing');
        visibilityCursor = nextCursor;
      }
      let archivedCandidates: Array<{ key: WorkflowKey; shardId: number }> = [];
      const retainArchivedCandidates = async (): Promise<void> => {
        if (archivedCandidates.length === 0) return;
        const batch = archivedCandidates;
        archivedCandidates = [];
        batch.sort((left, right) => compareKeys(left.key, right.key));
        await forEachConcurrent(batch, workflowRetentionPrerequisiteConcurrency,
          candidate => retainEligibleCandidate(candidate.key, candidate.shardId));
      };
      await this.host.forEachArchivedWorkflowPayload(namespace.id, false, async item => {
        const shardId = workflowHistoryShardId(item.key.namespaceId, item.key.workflowId, this.host.historyShardCount);
        const closeTime = item.payload.workflow.closeTime;
        if (!ownedShards.has(shardId) || closeTime === null || closeTime === undefined ||
          !Number.isSafeInteger(closeTime) || closeTime + retentionMs > now) return;
        if (!canRetainCandidate(item.key)) return;
        archivedCandidates.push({ key: item.key, shardId });
        if (archivedCandidates.length >= workflowRetentionPrerequisiteConcurrency) {
          await retainArchivedCandidates();
        }
      });
      await retainArchivedCandidates();
    }
    const due = candidates.sort(compareKeys);
    for (const key of due) await this.host.archiveWorkflowForDeletion(key);
    return due;
  }

  async processDueWorkflowRetention(
    now: number,
    limit: number,
    eligibleKeys?: WorkflowKey[],
  ): Promise<WorkflowRetentionResult> {
    if (!Number.isSafeInteger(now) || now < 0 || !Number.isSafeInteger(limit) || limit < 1) {
      throw new RangeError('Cassandra workflow retention request is invalid');
    }
    if (!await this.host.isHistoryClusterLeader()) return { deletedExecutionCount: 0, expiredQueryIds: [] };
    const batchSize = Math.min(1000, limit);
    const eligible = eligibleKeys === undefined ? undefined : new Set(eligibleKeys.map(key =>
      `${key.namespaceId}\u0000${key.workflowId}\u0000${key.runId}`));
    const candidates = eligibleKeys === undefined
      ? await this.listDueWorkflowRetention(now, batchSize)
      : eligibleKeys.slice(0, batchSize);
    const expiredQueryIds: string[] = [];
    let deletedExecutionCount = 0;
    for (const key of candidates) {
      if (eligible && !eligible.has(`${key.namespaceId}\u0000${key.workflowId}\u0000${key.runId}`)) continue;
      const shardId = workflowHistoryShardId(key.namespaceId, key.workflowId, this.host.historyShardCount);
      try {
        const result = await this.host.withWorkflowWriteLock(key, async () => {
          const rangeId = await this.host.requiredRangeId({ ...key, shardId });
          const [record, archived, namespace] = await Promise.all([
            this.host.getWorkflow(key),
            this.host.getArchivedWorkflowPayload(key),
            this.host.namespaces.getNamespaceById(key.namespaceId),
          ]);
          const workflow = record ?? (archived?.complete ? archived.workflow : undefined);
          if (!workflow || !namespace || workflow.status === 'running' || workflow.status === 'paused' ||
            workflow.closeTime === null || workflow.closeTime + namespace.retentionSeconds * 1000 > now ||
            (namespace.state !== 1 && namespace.state !== 2) ||
            namespace.replicationConfig.activeClusterName !== this.host.localClusterName ||
            !await this.workflowRetentionPrerequisites(key, shardId)) return undefined;

          const queries = await this.host.workflowQueries.list(key, shardId);
          const pendingQueryIds: string[] = [];
          for (const query of queries) {
            if (query.state !== 'pending') continue;
            if (!await this.host.workflowQueries.ensurePendingState(query, rangeId)) continue;
            pendingQueryIds.push(query.queryId);
          }
          const currentQueries = await this.host.workflowQueries.getMany(pendingQueryIds);
          const expiredQueryIds: string[] = [];
          const queryStatements: CassandraStatement[] = [];
          for (const current of currentQueries) {
            if (current.state !== 'pending') continue;
            expiredQueryIds.push(current.queryId);
            queryStatements.push(...this.host.workflowQueries.terminalStatements(current, 'expired'));
          }
          if (record) {
            await this.host.archiveWorkflowForDeletion(key);
            await this.deleteWorkflowExecutionInsideLock({ ...key, shardId }, [
              ...queryStatements,
              ...archivedWorkflowDeleteStatements(shardId, key),
            ]);
          } else {
            const deleted = await commitCassandraHistoryShardBatch(this.host.connection, shardId, rangeId, [
              ...queryStatements,
              ...archivedWorkflowDeleteStatements(shardId, key),
              this.host.deleteReportedProblemsStatement({ ...key, shardId }),
              workflowTimeSkippingIndexStatement(key, shardId, false),
            ]);
            if (!deleted) throw new HistoryShardOwnershipLostError(shardId);
            await this.host.deleteWorkflowUpdateAdmissionsAfterCommit(key);
            await this.host.removeArchivedWorkflowKeyIndex(key);
            if (archived?.complete) await this.host.removeArchivedWorkflowSortIndex(key, archived);
            this.host.workflowHistoryChanges.notify(key);
            this.host.workflowStateChanges.notify(key);
          }
          return { expiredQueryIds };
        });
        if (!result) continue;
        deletedExecutionCount += 1;
        expiredQueryIds.push(...result.expiredQueryIds);
      } catch (error) {
        if (error instanceof HistoryShardOwnershipLostError ||
          error instanceof Error && error.message === 'Cassandra workflow deletion failed its conditional write') continue;
        throw error;
      }
    }
    return { deletedExecutionCount, expiredQueryIds };
  }

  private async workflowRetentionPrerequisites(key: WorkflowKey, shardId: number): Promise<boolean> {
    const [callbacks, tasks] = await Promise.all([
      this.host.callbackDeliveries.listForWorkflow(shardId, key),
      this.host.historyTasks.getTasksForWorkflow(shardId, key),
    ]);
    return !callbacks.some(callback => callback.record.state !== 'failed' && callback.record.state !== 'succeeded') &&
      !tasks.some(task => task.kind === 'replication');
  }

  async deleteCurrentExecution(
    key: CassandraWorkflowCurrentExecutionKey,
    expectedRunId: string,
  ): Promise<boolean> {
    const workflowKey = { namespaceId: key.namespaceId, workflowId: key.workflowId, runId: expectedRunId };
    return this.host.withWorkflowWriteLock(workflowKey, async () => {
      const rangeId = await this.host.requiredRangeId(key);
      return this.host.executions.deleteCurrentExecution(key, expectedRunId, rangeId);
    });
  }

  async forEachWorkflowKeyForNamespace(
    namespaceIdValue: string,
    operation: (key: WorkflowKey) => void | boolean | Promise<void | boolean>,
  ): Promise<void> {
    const namespaceId = types.Uuid.fromString(namespaceIdValue);
    for (let shardId = 1; shardId <= this.host.historyShardCount; shardId += 1) {
      let pageState: Buffer | undefined;
      let previousKeyId: string | undefined;
      do {
        const page = await this.host.connection.execute(`SELECT workflow_id, run_id FROM executions
          WHERE shard_id = ? AND type = ? AND namespace_id = ?`, [
          shardId,
          CASSANDRA_WORKFLOW_EXECUTION_ROW_TYPE,
          namespaceId,
        ], {
          fetchSize: 200,
          ...(pageState ? { pageState } : {}),
        });
        for (const row of page.rows as unknown as Array<Record<string, unknown>>) {
          const workflowId = row.workflow_id;
          if (typeof workflowId !== 'string' || workflowId.length === 0 || row.run_id === undefined) {
            throw new TypeError(`Cassandra History shard ${shardId} contains an invalid workflow execution key`);
          }
          const runId = types.Uuid.fromString(String(row.run_id)).toString();
          if (runId === CASSANDRA_CURRENT_EXECUTION_RUN_ID.toString()) continue;
          if (workflowHistoryShardId(namespaceIdValue, workflowId, this.host.historyShardCount) !== shardId) {
            throw new Error(`Cassandra workflow ${workflowId}/${runId} is stored in the wrong History shard`);
          }
          const key = { namespaceId: namespaceIdValue, workflowId, runId };
          const keyId = `${workflowId}\u0000${runId}`;
          if (keyId === previousKeyId) continue;
          previousKeyId = keyId;
          if (await operation(key) === false) return;
        }
        pageState = page.pageState?.length ? Buffer.from(page.pageState, 'hex') : undefined;
      } while (pageState);
    }
  }

  async processDueNamespaceDeletions(now: number, limit: number): Promise<number> {
    if (!Number.isSafeInteger(now) || now < 0 || !Number.isSafeInteger(limit) || limit < 1) {
      throw new RangeError('Cassandra namespace deletion request is invalid');
    }
    const ownedShards = new Set(await this.host.shardCoordinator.ownedShardIds());
    const candidates = await this.host.namespaces.listDeletedNamespaces();
    let processed = 0;
    for (const namespace of candidates) {
      if (processed >= limit) break;
      let lifecycle = await this.host.namespaces.getNamespaceDeletionLifecycle(namespace.id);
      if (!lifecycle) {
        await this.host.withNamespaceWriteLock(namespace.id, async () => {
          await this.host.namespaces.deleteNamespace(namespace.id, namespace.name, 0);
          await this.host.enqueueNamespaceReplicationMarker(namespace.id);
        });
        lifecycle = await this.host.namespaces.getNamespaceDeletionLifecycle(namespace.id);
      }
      if (!lifecycle) throw new Error(`Cassandra namespace deletion state for ${namespace.id} could not be loaded`);
      await this.host.withNamespaceWriteLock(namespace.id, async () => {
        await this.host.namespaces.deleteNamespace(namespace.id, lifecycle!.temporaryName, lifecycle!.deleteDelayMs);
      });

      if (!lifecycle.resourcesDeleted) {
        const deleteWorkflowKey = async (key: WorkflowKey): Promise<void> => {
          const shardId = workflowHistoryShardId(namespace.id, key.workflowId, this.host.historyShardCount);
          if (!ownedShards.has(shardId)) return;
          const record = await this.host.getWorkflow(key);
          if (!record) return;
          const rangeId = await this.host.shardCoordinator.ownedShardRangeId(shardId);
          if (rangeId === undefined) return;
          const queries = await this.host.workflowQueries.list(key, shardId);
          const pendingQueryIds: string[] = [];
          for (const query of queries) {
            if (query.state === 'pending' && await this.host.workflowQueries.ensurePendingState(query, rangeId)) {
              pendingQueryIds.push(query.queryId);
            }
          }
          const currentQueries = await this.host.workflowQueries.getMany(pendingQueryIds);
          const queryStatements: CassandraStatement[] = [];
          for (const current of currentQueries) {
            if (current.state === 'pending') queryStatements.push(...this.host.workflowQueries.terminalStatements(current, 'expired'));
          }
          try {
            await this.deleteWorkflowExecution({ ...key, shardId }, queryStatements);
            processed++;
          } catch (error) {
            if (error instanceof HistoryShardOwnershipLostError ||
              error instanceof Error && error.message === 'Cassandra workflow deletion failed its conditional write') return;
            throw error;
          }
        };

        let visibilityCursor: WorkflowListCursor | undefined;
        for (;;) {
          const page = await this.host.workflowVisibility.listVisibilityDocumentsPage(
            [namespace.id], { includeInternal: true }, 1_000, visibilityCursor, false,
          );
          if (page.records.length !== page.cursors.length) {
            throw new TypeError('Namespace deletion visibility records and cursors do not match');
          }
          if (page.records.length === 0) break;
          for (const document of page.records) {
            if (processed >= limit) break;
            await deleteWorkflowKey({ namespaceId: namespace.id, workflowId: document.workflowId, runId: document.runId });
          }
          if (processed >= limit || page.records.length < 1_000) break;
          const nextCursor = page.cursors[page.cursors.length - 1];
          if (!nextCursor) throw new TypeError('Namespace deletion visibility page cursor is missing');
          visibilityCursor = nextCursor;
        }

        const remainingVisibility = await this.host.workflowVisibility.listVisibilityDocumentsPage(
          [namespace.id], { includeInternal: true }, 1, undefined, false,
        );
        if (remainingVisibility.records.length > 0) continue;

        if (processed < limit) {
          await this.forEachWorkflowKeyForNamespace(namespace.id, async key => {
            if (processed >= limit) return false;
            await deleteWorkflowKey(key);
            return processed < limit;
          });
        }

        let hasWorkflowKeys = false;
        await this.forEachWorkflowKeyForNamespace(namespace.id, () => {
          hasWorkflowKeys = true;
          return false;
        });
        if (hasWorkflowKeys) continue;
        await this.host.forEachArchivedWorkflowPayload(namespace.id, true, async item => {
          if (processed >= limit) return false;
          const shardId = workflowHistoryShardId(item.key.namespaceId, item.key.workflowId, this.host.historyShardCount);
          if (!ownedShards.has(shardId)) return;
          try {
            await this.host.withWorkflowWriteLock(item.key, async () => {
              const rangeId = await this.host.requiredOwnedShardRangeId(shardId);
              const deleted = await commitCassandraHistoryShardBatch(
                this.host.connection,
                shardId,
                rangeId,
                archivedWorkflowDeleteStatements(shardId, item.key),
              );
              if (deleted) {
                await this.host.removeArchivedWorkflowKeyIndex(item.key);
                if (item.payload.complete) await this.host.removeArchivedWorkflowSortIndex(item.key, item.payload);
                processed++;
              }
            });
          } catch (error) {
            if (error instanceof HistoryShardOwnershipLostError) return;
            throw error;
          }
          return processed < limit;
        });
        let hasArchivedWorkflows = false;
        await this.host.forEachArchivedWorkflowPayload(namespace.id, true, () => {
          hasArchivedWorkflows = true;
          return false;
        });
        if (hasArchivedWorkflows) continue;
        if (await this.host.replicationOutbox.hasPendingForNamespace(namespace.id, this.host.historyShardCount)) continue;
        const clearedLifecycle = await this.host.withNamespaceWriteLock(namespace.id, async () => {
          if (await this.host.replicationOutbox.hasPendingForNamespace(namespace.id, this.host.historyShardCount)) return undefined;
          for (const shardId of ownedShards) {
            try {
              const rangeId = await this.host.requiredOwnedShardRangeId(shardId);
              await this.host.chasm.deleteNamespaceExecutionData(namespace.id, shardId, rangeId);
            } catch (error) {
              if (error instanceof HistoryShardOwnershipLostError) return undefined;
              throw error;
            }
          }
          if ((await this.host.chasm.listNamespaceBusinessKeys(namespace.id)).length > 0) return undefined;
          await this.deleteNamespaceScopedResources(namespace.id);
          await this.host.enqueueNamespaceReplicationMarker(namespace.id);
          const deleteAfter = Math.max(now, Date.now()) + lifecycle!.deleteDelayMs;
          if (!Number.isSafeInteger(deleteAfter)) throw new RangeError('Cassandra namespace deletion deadline is too large');
          await this.host.namespaces.markNamespaceResourcesDeleted(namespace.id, deleteAfter);
          return this.host.namespaces.getNamespaceDeletionLifecycle(namespace.id);
        });
        if (!clearedLifecycle) continue;
        lifecycle = clearedLifecycle;
        if (!lifecycle) throw new Error(`Cassandra namespace deletion state for ${namespace.id} could not be loaded`);
        processed++;
      }

    }
    return processed;
  }

  async listDueNamespaceMatchingCleanups(now: number, limit: number): Promise<string[]> {
    if (!Number.isSafeInteger(now) || now < 0 || !Number.isSafeInteger(limit) || limit < 1) {
      throw new RangeError('Cassandra namespace deletion request is invalid');
    }
    const result: string[] = [];
    for (const namespace of await this.host.namespaces.listDeletedNamespaces()) {
      const lifecycle = await this.host.namespaces.getNamespaceDeletionLifecycle(namespace.id);
      if (!lifecycle?.resourcesDeleted || lifecycle.deleteAfter === null || lifecycle.deleteAfter > now ||
        await this.host.replicationOutbox.hasPendingForNamespace(namespace.id, this.host.historyShardCount)) continue;
      result.push(namespace.id);
      if (result.length >= limit) break;
    }
    return result;
  }

  async finalizeNamespaceDeletion(namespaceId: string, now: number): Promise<boolean> {
    if (!Number.isSafeInteger(now) || now < 0) throw new RangeError('Cassandra namespace deletion time is invalid');
    return this.host.withNamespaceWriteLock(namespaceId, async () => {
      if (await this.host.replicationOutbox.hasPendingForNamespace(namespaceId, this.host.historyShardCount)) return false;
      return this.host.namespaces.finalizeNamespaceDeletion(namespaceId, now);
    });
  }

  async deleteNamespaceScopedResources(namespaceIdValue: string): Promise<void> {
    const namespaceId = types.Uuid.fromString(namespaceIdValue);
    const connection = this.host.connection;
    const readPages = async function* (
      query: string,
      parameters: readonly unknown[],
    ): AsyncGenerator<Array<Record<string, unknown>>> {
      let pageState: string | undefined;
      do {
        const page = await connection.execute(query, [...parameters], {
          fetchSize: 500,
          ...(pageState ? { pageState } : {}),
        });
        yield page.rows as unknown as Array<Record<string, unknown>>;
        pageState = page.pageState || undefined;
      } while (pageState);
    };
    const readRows = async function* (
      query: string,
      parameters: readonly unknown[],
    ): AsyncGenerator<Record<string, unknown>> {
      for await (const rows of readPages(query, parameters)) {
        for (const row of rows) yield row;
      }
    };

    for await (const deployment of readRows(`SELECT deployment_name FROM ts_worker_deployments_by_namespace
      WHERE namespace_id = ?`, [namespaceId])) {
      const deploymentName = String(deployment.deployment_name ?? '');
      if (!deploymentName) continue;
      for await (const version of readRows(`SELECT build_id FROM ts_worker_deployment_versions_by_deployment
        WHERE namespace_id = ? AND deployment_name = ?`, [namespaceId, deploymentName])) {
        const buildId = String(version.build_id ?? '');
        if (buildId) await this.host.connection.execute(`DELETE FROM ts_worker_deployment_pollers_by_version
          WHERE namespace_id = ? AND deployment_name = ? AND build_id = ?`, [namespaceId, deploymentName, buildId]);
      }
      await this.host.connection.execute(`DELETE FROM ts_worker_deployment_versions_by_deployment
        WHERE namespace_id = ? AND deployment_name = ?`, [namespaceId, deploymentName]);
    }

    for await (const rule of readRows('SELECT rule_id FROM ts_workflow_rules_by_namespace WHERE namespace_id = ?', [namespaceId])) {
      const ruleId = String(rule.rule_id ?? '');
      if (ruleId) await this.host.connection.execute(`DELETE FROM ts_workflow_rule_applications_by_rule
        WHERE namespace_id = ? AND rule_id = ?`, [namespaceId, ruleId]);
    }

    // Expiry hints are written before conditional source-row updates, so failed races can leave
    // hints with no rule row. Sweep the shared buckets once during namespace deletion.
    for (let bucket = 0; bucket < 64; bucket++) {
      for await (const rows of readPages(`SELECT expiration_time, namespace_id, rule_id
        FROM ts_workflow_rule_expirations_by_bucket WHERE bucket = ?`, [bucket])) {
        const namespaceRows = rows.filter(row => String(row.namespace_id) === namespaceId.toString());
        await forEachConcurrent(namespaceRows, 8, async row => {
          const ruleId = String(row.rule_id ?? '');
          if (!ruleId || row.expiration_time === null || row.expiration_time === undefined) {
            throw new TypeError('Cassandra workflow rule expiry index key is invalid');
          }
          await this.host.connection.execute(`DELETE FROM ts_workflow_rule_expirations_by_bucket
            WHERE bucket = ? AND expiration_time = ? AND namespace_id = ? AND rule_id = ?`, [
            bucket, row.expiration_time, namespaceId, ruleId,
          ]);
        });
      }
    }

    // These tables are partitioned by namespace_id plus another key, so a namespace cannot be
    // addressed directly. SELECT DISTINCT over the full partition key is valid CQL (unlike DISTINCT
    // on a subset of it, or ALLOW FILTERING) and only reads partition keys; this runs once per
    // namespace deletion.
    for await (const partition of this.host.namespacePartitionKeys('ts_task_queue_configs_by_namespace', ['task_queue'], namespaceId)) {
      await this.host.connection.execute(`DELETE FROM ts_task_queue_configs_by_namespace
        WHERE namespace_id = ? AND task_queue = ?`, [namespaceId, partition.task_queue]);
    }

    for await (const partition of this.host.namespacePartitionKeys('ts_worker_configs_by_resource', ['resource_id'], namespaceId)) {
      await this.host.connection.execute(`DELETE FROM ts_worker_configs_by_resource
        WHERE namespace_id = ? AND resource_id = ?`, [namespaceId, partition.resource_id]);
    }

    for await (const partition of this.host.namespacePartitionKeys(
      'ts_workflow_sticky_queues_by_namespace_bucket', ['queue_kind', 'queue_name', 'bucket'], namespaceId,
    )) {
      await this.host.connection.execute(`DELETE FROM ts_workflow_sticky_queues_by_namespace_bucket
        WHERE namespace_id = ? AND queue_kind = ? AND queue_name = ? AND bucket = ?`, [
        namespaceId, partition.queue_kind, partition.queue_name, partition.bucket,
      ]);
    }

    // Keyed lookup through ts_workflow_queries_by_namespace_bucket instead of filtering
    // ts_workflow_queries_by_id on its non-key namespace_id column.
    await this.host.workflowQueries.deleteNamespaceQueries(namespaceIdValue);

    for (const table of [
      'ts_batch_operations_by_namespace',
      'ts_worker_deployments_by_namespace',
      'ts_worker_versioning_by_queue',
      'ts_workflow_rules_by_namespace',
      'ts_workflow_rule_requests_by_namespace',
      'ts_workflow_rule_write_locks_by_namespace',
      'ts_custom_search_attributes_by_namespace',
      'ts_workflow_visibility_sort_index_state',
      'ts_workflow_archived_visibility_sort_index_state',
      'ts_schedules_by_namespace',
      'ts_schedules_paused_by_namespace',
      'ts_schedules_paused_index_state_by_namespace',
      'ts_schedules_due_by_namespace',
      'ts_workflow_sticky_queue_index_state',
    ]) {
      await this.host.connection.execute(`DELETE FROM ${table} WHERE namespace_id = ?`, [namespaceId]);
    }

    for (let bucket = 0; bucket < 64; bucket++) {
      for (const table of [
        'ts_worker_build_id_pollers_by_namespace_bucket',
        'ts_worker_heartbeats_by_namespace_bucket',
        'ts_task_queue_pollers_by_namespace_bucket',
        'ts_workflow_visibility_by_namespace_bucket',
      ]) {
        await this.host.connection.execute(`DELETE FROM ${table} WHERE namespace_id = ? AND bucket = ?`, [namespaceId, bucket]);
      }
      // The group expiry index is also written before its conditional source-row update. Remove
      // every namespace hint, including rows that no longer have a matching group record.
      for await (const rows of readPages(`SELECT lease_expires_at, namespace_id, worker_grouping_key, revision
        FROM ts_worker_heartbeat_groups_by_expiry WHERE bucket = ?`, [bucket])) {
        const namespaceRows = rows.filter(row => String(row.namespace_id) === namespaceId.toString());
        await forEachConcurrent(namespaceRows, 8, async row => {
          const workerGroupingKey = String(row.worker_grouping_key ?? '');
          if (!workerGroupingKey || row.lease_expires_at === null || row.lease_expires_at === undefined ||
            row.revision === null || row.revision === undefined) {
            throw new TypeError('Cassandra worker heartbeat group expiry index key is invalid');
          }
          await this.host.connection.execute(`DELETE FROM ts_worker_heartbeat_groups_by_expiry
            WHERE bucket = ? AND lease_expires_at = ? AND namespace_id = ? AND worker_grouping_key = ? AND revision = ?`, [
            bucket, row.lease_expires_at, namespaceId, workerGroupingKey, row.revision,
          ]);
        });
      }
      await this.host.connection.execute(`DELETE FROM ts_worker_heartbeat_groups_by_namespace_bucket
        WHERE namespace_id = ? AND bucket = ?`, [namespaceId, bucket]);
      // namespace_id follows available_at in the clustering key, so it cannot be restricted on its
      // own in a DELETE; read the (small) work-queue partition and delete this namespace's rows by key.
      for await (const work of readRows(`SELECT available_at, namespace_id, task_queue, revision
        FROM ts_worker_versioning_projection_work WHERE bucket = ?`, [bucket])) {
        if (String(work.namespace_id) !== namespaceId.toString()) continue;
        await this.host.connection.execute(`DELETE FROM ts_worker_versioning_projection_work
          WHERE bucket = ? AND available_at = ? AND namespace_id = ? AND task_queue = ? AND revision = ?`, [
          bucket, work.available_at, namespaceId, work.task_queue, work.revision,
        ]);
      }
    }
    for await (const partition of this.host.namespacePartitionKeys(
      'ts_worker_deployment_pollers_by_queue', ['task_queue', 'task_queue_type', 'bucket'], namespaceId,
    )) {
      await this.host.connection.execute(`DELETE FROM ts_worker_deployment_pollers_by_queue
        WHERE namespace_id = ? AND task_queue = ? AND task_queue_type = ? AND bucket = ?`, [
        namespaceId, partition.task_queue, partition.task_queue_type, partition.bucket,
      ]);
    }
    for await (const partition of this.host.namespacePartitionKeys(
      'ts_workflow_visibility_sort_by_attribute_bucket_v2',
      ['dataset', 'attribute_name', 'attribute_type', 'bucket'],
      namespaceId,
    )) {
      await this.host.connection.execute(`DELETE FROM ts_workflow_visibility_sort_by_attribute_bucket_v2
        WHERE namespace_id = ? AND dataset = ? AND attribute_name = ? AND attribute_type = ? AND bucket = ?`, [
        namespaceId, partition.dataset, partition.attribute_name, partition.attribute_type, partition.bucket,
      ]);
    }
    for (let bucket = 0; bucket < 16; bucket++) {
      await this.host.connection.execute(`DELETE FROM ts_workflow_archived_keys_by_namespace_bucket
        WHERE namespace_id = ? AND bucket = ?`, [namespaceId, bucket]);
    }
  }
}
