/**
 * Activity state stored beside the workflow: execution state, execution and scheduled-activity
 * options, execution request records, heartbeats, pause state, and refreshing activity timeout
 * tasks.
 *
 * Invariants: mutations run under withWorkflowWriteLock for the activity's workflow, check that the
 * namespace can make progress, and are fenced by the shard range ID.
 */
import type { CassandraStatement } from './cassandra.js';
import {
  cassandraHistoryTaskDeletionStatements,
  cassandraHistoryTaskStatements,
  type CassandraHistoryTask,
  type CassandraHistoryTaskInput,
} from './cassandra-history-tasks.js';
import { commitCassandraHistoryShardBatch } from './cassandra-history-shards.js';
import type { ActivityHeartbeatRecord } from './store.js';
import { deferredActivityTimeoutAt } from '../domain.js';
import type { WorkflowKey, ActivityExecutionStateRecord, ActivityPauseRecord, NewTask } from '../domain.js';
import { workflowHistoryShardId } from '../history/history-shards.js';
import { decodeCassandraHistoryTimerTask, encodeCassandraWorkflowStartTask } from './cassandra-history-task-codec.js';
import {
  getCassandraActivityExecutionState,
  readCassandraWorkflowVersionHistories,
  setCassandraActivityExecutionState,
  updateCassandraWorkflowRecordSnapshot,
} from './cassandra-workflow-record-codec.js';
import { workflowVersionAtEvent } from './cassandra-primary-history-helpers.js';
import type { CassandraPrimaryHistoryRuntimeHost } from './cassandra-primary-history-runtime-host.js';

/** Members of the owning store that this component reads; see CassandraPrimaryHistoryRuntimeHost. */
export type CassandraPrimaryActivityStateHost = Pick<CassandraPrimaryHistoryRuntimeHost,
  'executions' | 'namespaces' | 'activityMetadata' | 'taskIds' | 'historyTasks' | 'matchingTaskStartReader'
  | 'matchingOutbox' | 'connection' | 'historyShardCount' | 'getWorkflowRecord' | 'workflowReplicationMarkerStatements'
  | 'withWorkflowWriteLock' | 'requiredRangeId' | 'requiredOwnedShardRangeId' | 'workflowStateChanges'
>;

export class CassandraPrimaryActivityState {
  constructor(private readonly host: CassandraPrimaryActivityStateHost) {}

  async getActivityExecutionState(
    key: WorkflowKey,
    scheduledEventId: number,
  ): Promise<ActivityExecutionStateRecord | undefined> {
    const shardId = workflowHistoryShardId(key.namespaceId, key.workflowId, this.host.historyShardCount);
    const execution = await this.host.executions.getWorkflowExecution({ ...key, shardId });
    const state = execution ? getCassandraActivityExecutionState(execution.maps, key, scheduledEventId) : undefined;
    if (!state) return undefined;
    const workerTaskToken = await this.host.activityMetadata.getActivityTaskToken(key, scheduledEventId);
    return workerTaskToken ? { ...state, workerTaskToken } : state;
  }

  async setActivityExecutionState(state: ActivityExecutionStateRecord): Promise<void> {
    await this.writeActivityExecutionState(state, false);
    this.host.workflowStateChanges.notify(state);
  }

  async clearActivityExecutionState(key: WorkflowKey, scheduledEventId: number): Promise<void> {
    if (!Number.isSafeInteger(scheduledEventId) || scheduledEventId < 1) {
      throw new RangeError('Cassandra activity scheduled event ID must be a positive safe integer');
    }
    await this.writeActivityExecutionState({ ...key, scheduledEventId, attempt: 0, state: 'scheduled' }, true);
    this.host.workflowStateChanges.notify(key);
  }

  async setActivityExecutionOptions(key: WorkflowKey, optionsData: Uint8Array): Promise<void> {
    await this.host.withWorkflowWriteLock(key, async () => {
      await this.host.namespaces.assertNamespaceCanProgress(key.namespaceId);
      await this.commitActivityMetadataMutation(key,
        this.host.activityMetadata.activityExecutionOptionsStatement(key, optionsData));
    });
  }

  async clearActivityExecutionOptions(key: WorkflowKey): Promise<void> {
    await this.host.withWorkflowWriteLock(key, async () => {
      await this.host.namespaces.assertNamespaceCanProgress(key.namespaceId);
      await this.commitActivityMetadataMutation(key, this.host.activityMetadata.clearActivityExecutionOptionsStatement(key));
    });
  }

  async setScheduledActivityOptions(key: WorkflowKey, scheduledEventId: number, optionsData: Uint8Array): Promise<void> {
    await this.host.withWorkflowWriteLock(key, async () => {
      await this.host.namespaces.assertNamespaceCanProgress(key.namespaceId);
      await this.commitActivityMetadataMutation(key,
        this.host.activityMetadata.scheduledActivityOptionsStatement(key, scheduledEventId, optionsData));
    });
  }

  async clearScheduledActivityOptions(key: WorkflowKey, scheduledEventId: number): Promise<void> {
    await this.host.withWorkflowWriteLock(key, async () => {
      await this.host.namespaces.assertNamespaceCanProgress(key.namespaceId);
      await this.commitActivityMetadataMutation(key,
        this.host.activityMetadata.clearScheduledActivityOptionsStatement(key, scheduledEventId));
    });
  }

  async recordActivityExecutionRequest(key: WorkflowKey, requestType: string, requestId: string): Promise<void> {
    await this.host.withWorkflowWriteLock(key, async () => {
      await this.host.namespaces.assertNamespaceCanProgress(key.namespaceId);
      const shardId = workflowHistoryShardId(key.namespaceId, key.workflowId, this.host.historyShardCount);
      const rangeId = await this.host.requiredOwnedShardRangeId(shardId);
      const replicationStatements = await this.host.workflowReplicationMarkerStatements(key, shardId, rangeId);
      const applied = await commitCassandraHistoryShardBatch(this.host.connection, shardId, rangeId, [
        this.host.activityMetadata.activityExecutionRequestStatement(key, requestType, requestId),
        ...replicationStatements,
      ]);
      if (!applied && !await this.host.activityMetadata.hasActivityExecutionRequest(key, requestType, requestId)) {
        throw new Error('Cassandra activity request write conflicted with a concurrent shard update');
      }
    });
  }

  async recordActivityExecutionRequestData(
    key: WorkflowKey,
    requestType: string,
    requestId: string,
    requestData: Uint8Array,
  ): Promise<void> {
    await this.host.withWorkflowWriteLock(key, async () => {
      await this.host.namespaces.assertNamespaceCanProgress(key.namespaceId);
      await this.commitActivityMetadataMutation(key,
        this.host.activityMetadata.activityExecutionRequestDataStatement(key, requestType, requestId, requestData));
    });
  }

  async clearActivityExecutionRequestData(key: WorkflowKey, requestType: string, requestId: string): Promise<void> {
    await this.host.withWorkflowWriteLock(key, async () => {
      await this.host.namespaces.assertNamespaceCanProgress(key.namespaceId);
      await this.commitActivityMetadataMutation(key,
        this.host.activityMetadata.clearActivityExecutionRequestDataStatement(key, requestType, requestId));
    });
  }

  async recordActivityHeartbeat(
    taskToken: string,
    key: WorkflowKey,
    scheduledEventId: number,
    details: Uint8Array,
    leaseMs: number,
    countHeartbeat = true,
  ): Promise<boolean> {
    if (!taskToken || !Number.isSafeInteger(scheduledEventId) || scheduledEventId < 1 ||
      !(details instanceof Uint8Array) || !Number.isSafeInteger(leaseMs) || leaseMs < 0 ||
      typeof countHeartbeat !== 'boolean') {
      throw new TypeError('Cassandra Activity heartbeat request is invalid');
    }
    const renewActivityTaskLease = this.host.matchingTaskStartReader?.renewActivityTaskLease;
    const getLeasedTaskSnapshot = this.host.matchingTaskStartReader?.getLeasedTaskSnapshotForStartByToken;
    if (!renewActivityTaskLease || !getLeasedTaskSnapshot) {
      throw new Error('Cassandra Activity heartbeat requires Matching task lease validation and renewal');
    }
    return this.host.withWorkflowWriteLock(key, async () => {
      await this.host.namespaces.assertNamespaceCanProgress(key.namespaceId);
      const shardId = workflowHistoryShardId(key.namespaceId, key.workflowId, this.host.historyShardCount);
      const rangeId = await this.host.requiredOwnedShardRangeId(shardId);
      const lookupNow = Date.now();
      const leased = await getLeasedTaskSnapshot.call(
        this.host.matchingTaskStartReader, taskToken, lookupNow, false, true,
      );
      if (!leased || leased.task.taskToken !== taskToken || leased.task.kind !== 'activity' ||
        leased.task.namespaceId !== key.namespaceId || leased.task.workflowId !== key.workflowId ||
        leased.task.runId !== key.runId || leased.task.scheduledEventId !== scheduledEventId ||
        leased.snapshot.kind !== 'activity' || leased.snapshot.namespaceId !== key.namespaceId ||
        leased.snapshot.workflowId !== key.workflowId || leased.snapshot.runId !== key.runId ||
        leased.snapshot.scheduledEventId !== scheduledEventId) return false;
      const temporalTaskId = leased.snapshot.temporalTaskId ?? leased.task.temporalTaskId;
      if (!temporalTaskId || await this.host.matchingOutbox.hasCompletedSnapshot(shardId, temporalTaskId)) return false;
      let allowExpiredLeasedActivity = false;
      if (leased.task.leaseUntil <= Date.now()) {
        const executionState = await this.getActivityExecutionState(key, scheduledEventId);
        if (!executionState || executionState.state !== 'started' || executionState.attempt !== leased.task.attempt ||
          (executionState.workerTaskToken !== undefined && executionState.workerTaskToken !== taskToken)) return false;
        allowExpiredLeasedActivity = true;
      }
      const accepted = await renewActivityTaskLease.call(
        this.host.matchingTaskStartReader, taskToken, key, scheduledEventId, leaseMs, Date.now(),
        allowExpiredLeasedActivity,
      );
      if (!accepted) return false;
      const previous = await this.host.activityMetadata.getActivityHeartbeat(key, scheduledEventId);
      const count = (previous?.count ?? 0) + (countHeartbeat ? 1 : 0);
      if (!Number.isSafeInteger(count)) throw new RangeError('Cassandra Activity heartbeat count exceeded the safe integer range');
      const heartbeat: ActivityHeartbeatRecord = {
        details: Uint8Array.from(details),
        updatedAt: Date.now(),
        count,
      };
      const replicationStatements = await this.host.workflowReplicationMarkerStatements(key, shardId, rangeId);
      const applied = await commitCassandraHistoryShardBatch(this.host.connection, shardId, rangeId, [
        this.host.activityMetadata.activityHeartbeatStatement(key, scheduledEventId, heartbeat),
        ...replicationStatements,
      ]);
      if (!applied) throw new Error('Cassandra Activity heartbeat write conflicted with a concurrent shard update');
      this.host.workflowStateChanges.notify(key);
      return true;
    });
  }

  async clearActivityHeartbeat(key: WorkflowKey, scheduledEventId: number): Promise<void> {
    await this.host.withWorkflowWriteLock(key, async () => {
      await this.host.namespaces.assertNamespaceCanProgress(key.namespaceId);
      await this.commitActivityMetadataMutation(key,
        this.host.activityMetadata.clearActivityHeartbeatStatement(key, scheduledEventId));
    });
  }

  async copyActivityHeartbeat(
    key: WorkflowKey,
    fromScheduledEventId: number,
    toScheduledEventId: number,
    preserve: boolean,
  ): Promise<void> {
    await this.host.withWorkflowWriteLock(key, async () => {
      await this.host.namespaces.assertNamespaceCanProgress(key.namespaceId);
      if (!preserve) {
        await this.commitActivityMetadataMutation(key,
          this.host.activityMetadata.clearActivityHeartbeatStatement(key, toScheduledEventId));
        return;
      }
      const heartbeat = await this.host.activityMetadata.getActivityHeartbeat(key, fromScheduledEventId);
      if (!heartbeat) return;
      await this.commitActivityMetadataMutation(key,
        this.host.activityMetadata.activityHeartbeatStatement(key, toScheduledEventId, heartbeat));
    });
  }

  async setActivityPause(pause: ActivityPauseRecord): Promise<void> {
    const key = { namespaceId: pause.namespaceId, workflowId: pause.workflowId, runId: pause.runId };
    const shardId = workflowHistoryShardId(key.namespaceId, key.workflowId, this.host.historyShardCount);
    await this.host.withWorkflowWriteLock(key, async () => {
      await this.host.namespaces.assertNamespaceCanProgress(pause.namespaceId);
      const rangeId = await this.host.requiredOwnedShardRangeId(shardId);
      const statements: CassandraStatement[] = [];
      if (pause.paused) {
        const deferredAt = deferredActivityTimeoutAt(pause);
        if (!Number.isSafeInteger(deferredAt) || !Number.isFinite(new Date(deferredAt).getTime())) {
          throw new RangeError('Cassandra activity pause timeout deferral is outside the timestamp range');
        }
        const activityTimeouts = await this.host.historyTasks.getTasksForInvalidation(
          shardId, key, 'timeout', pause.scheduledEventId,
        );
        const movedTasks: CassandraHistoryTask[] = [];
        const replacements: CassandraHistoryTaskInput[] = [];
        for (const task of activityTimeouts) {
          const decoded = task.encoding === 'proto3' ? decodeCassandraHistoryTimerTask(task.payload) : undefined;
          if (!decoded || decoded.kind !== 'timeout' || !decoded.timeoutType?.startsWith('activity-')) continue;
          const lookup = task.lookup;
          if (!lookup || lookup.taskKind !== 'timeout' || lookup.scheduledEventId !== pause.scheduledEventId) {
            throw new TypeError('Cassandra activity timeout lookup does not match its pause record');
          }
          const deferredTask: NewTask = {
            ...key,
            kind: 'timeout',
            taskQueue: '',
            scheduledEventId: lookup.scheduledEventId,
            triggerEventId: decoded.eventId,
            triggerAttempt: decoded.scheduleAttempt,
            attempt: lookup.attempt ?? decoded.scheduleAttempt,
            timeoutType: decoded.timeoutType,
            availableAt: deferredAt,
          };
          movedTasks.push(task);
          replacements.push(encodeCassandraWorkflowStartTask(deferredTask, task.taskId, decoded.version, deferredAt));
        }
        statements.push(...cassandraHistoryTaskDeletionStatements(movedTasks));
        statements.push(...cassandraHistoryTaskStatements(shardId, replacements));
      }
      statements.push(await this.host.activityMetadata.activityPauseStatement(pause));
      statements.push(...await this.host.workflowReplicationMarkerStatements(key, shardId, rangeId));
      const applied = await commitCassandraHistoryShardBatch(this.host.connection, shardId, rangeId, statements);
      if (!applied) throw new Error('Cassandra activity pause write conflicted with a concurrent shard update');
      this.host.workflowStateChanges.notify(key);
    });
  }

  async refreshActivityTimeoutTasks(key: WorkflowKey, scheduledEventId: number, tasks: NewTask[]): Promise<void> {
    if (!Number.isSafeInteger(scheduledEventId) || scheduledEventId < 1 || tasks.some(task =>
      task.kind !== 'timeout' || !task.timeoutType?.startsWith('activity-') ||
      task.namespaceId !== key.namespaceId || task.workflowId !== key.workflowId || task.runId !== key.runId ||
      task.scheduledEventId !== scheduledEventId)) {
      throw new TypeError('Cassandra activity timeout refresh contains an invalid task');
    }
    const shardId = workflowHistoryShardId(key.namespaceId, key.workflowId, this.host.historyShardCount);
    await this.host.withWorkflowWriteLock(key, async () => {
      await this.host.namespaces.assertNamespaceCanProgress(key.namespaceId);
      const rangeId = await this.host.requiredOwnedShardRangeId(shardId);
      const existing = await this.host.historyTasks.getTasksForInvalidation(shardId, key, 'timeout', scheduledEventId);
      const deleteTasks: CassandraHistoryTask[] = [];
      for (const task of existing) {
        const decoded = task.encoding === 'proto3' ? decodeCassandraHistoryTimerTask(task.payload) : undefined;
        if (decoded?.kind === 'timeout' && decoded.timeoutType?.startsWith('activity-')) deleteTasks.push(task);
      }
      const executionKey = { ...key, shardId };
      const [workflow, current] = await Promise.all([
        this.host.getWorkflowRecord(executionKey),
        this.host.executions.getCurrentExecution(executionKey),
      ]);
      const latestVersion = current?.workflowLastWriteVersion ?? 0n;
      const replacements: CassandraHistoryTaskInput[] = [];
      for (const task of tasks) {
        const taskId = await this.host.taskIds.allocate(shardId, rangeId);
        const taskVersion = workflow
          ? workflowVersionAtEvent(workflow, task.scheduledEventId, new Map(), latestVersion)
          : latestVersion;
        replacements.push(encodeCassandraWorkflowStartTask(task, taskId, taskVersion, Date.now()));
      }
      const statements = [
        ...cassandraHistoryTaskDeletionStatements(deleteTasks),
        ...cassandraHistoryTaskStatements(shardId, replacements),
      ];
      if (statements.length === 0) return;
      statements.push(...await this.host.workflowReplicationMarkerStatements(key, shardId, rangeId));
      const applied = await commitCassandraHistoryShardBatch(this.host.connection, shardId, rangeId, statements);
      if (!applied) throw new Error('Cassandra activity timeout refresh conflicted with a concurrent shard update');
      this.host.workflowStateChanges.notify(key);
    });
  }

  async commitActivityMetadataMutation(key: WorkflowKey, statement: CassandraStatement): Promise<void> {
    const shardId = workflowHistoryShardId(key.namespaceId, key.workflowId, this.host.historyShardCount);
    const rangeId = await this.host.requiredOwnedShardRangeId(shardId);
    const replicationStatements = await this.host.workflowReplicationMarkerStatements(key, shardId, rangeId);
    const applied = await commitCassandraHistoryShardBatch(this.host.connection, shardId, rangeId, [
      statement,
      ...replicationStatements,
    ]);
    if (!applied) throw new Error('Cassandra activity metadata write conflicted with a concurrent shard update');
    this.host.workflowStateChanges.notify(key);
  }

  private async writeActivityExecutionState(
    state: ActivityExecutionStateRecord,
    clear: boolean,
  ): Promise<void> {
    const key = {
      namespaceId: state.namespaceId,
      workflowId: state.workflowId,
      runId: state.runId,
    };
    const shardId = workflowHistoryShardId(key.namespaceId, key.workflowId, this.host.historyShardCount);
    await this.host.withWorkflowWriteLock(key, async () => {
      for (let attempt = 0; attempt < 16; attempt += 1) {
        const rangeId = await this.host.requiredRangeId({ ...key, shardId });
        const execution = await this.host.executions.getWorkflowExecution({ ...key, shardId });
        if (!execution) {
          if (clear) {
            const applied = await commitCassandraHistoryShardBatch(this.host.connection, shardId, rangeId, [
              this.host.activityMetadata.clearActivityTaskTokenStatement(key, state.scheduledEventId),
            ]);
            if (applied) return;
            continue;
          }
          throw new Error(`Unknown workflow execution ${key.workflowId}/${key.runId}`);
        }
        const record = await this.host.executions.getWorkflowRecord({ ...key, shardId });
        if (!record) throw new Error(`Unknown workflow execution ${key.workflowId}/${key.runId}`);
        const currentExecution = await this.host.executions.getCurrentExecution({
          namespaceId: key.namespaceId,
          workflowId: key.workflowId,
          shardId,
        });
        const isCurrentExecution = currentExecution?.runId === key.runId;
        const workflowState = currentExecution?.workflowState ??
          (record.status === 'running' || record.status === 'paused' ? 2 : 3);
        const versionHistories = readCassandraWorkflowVersionHistories({
          ...execution,
          workflowLastWriteVersion: 0n,
          workflowState,
        });
        const activeHistory = versionHistories?.histories[versionHistories.currentVersionHistoryIndex];
        const workflowLastWriteVersion = activeHistory?.items.at(-1)?.version;
        if (workflowLastWriteVersion === undefined) {
          throw new Error(`Cassandra workflow ${key.workflowId} has no active History version branch`);
        }
        if (isCurrentExecution && currentExecution!.workflowLastWriteVersion !== workflowLastWriteVersion) {
          throw new Error(`Cassandra workflow ${key.workflowId} current execution version does not match its History`);
        }
        const snapshot = updateCassandraWorkflowRecordSnapshot({
          ...execution,
          workflowLastWriteVersion,
          workflowState,
        }, {
          status: record.status,
          nextEventId: execution.nextEventId,
          databaseRecordVersion: execution.databaseRecordVersion + 1n,
          workflowLastWriteVersion,
          historySizeBytes: BigInt(record.historySizeBytes ?? 0),
          stateTransitionCount: BigInt(record.stateTransitionCount ?? 0) + 1n,
        });
        const activityStateKey = BigInt(state.scheduledEventId);
        const hasActivityState = execution.maps.activities.values.has(activityStateKey);
        const previousActivityState = clear
          ? getCassandraActivityExecutionState(execution.maps, key, state.scheduledEventId)
          : undefined;
        const retainedActivityState = previousActivityState &&
          (previousActivityState.eagerExecutionAccepted || previousActivityState.startedByPrincipal ||
            previousActivityState.closedByPrincipal || previousActivityState.lastWorkerPrincipal) ? {
            ...key,
            scheduledEventId: state.scheduledEventId,
            attempt: previousActivityState.attempt,
            state: 'scheduled' as const,
            ...(previousActivityState.eagerExecutionAccepted ? { eagerExecutionAccepted: true } : {}),
            ...(previousActivityState.startedByPrincipal
              ? { startedByPrincipal: previousActivityState.startedByPrincipal } : {}),
            ...(previousActivityState.closedByPrincipal
              ? { closedByPrincipal: previousActivityState.closedByPrincipal } : {}),
            ...(previousActivityState.lastWorkerPrincipal
              ? { lastWorkerPrincipal: previousActivityState.lastWorkerPrincipal } : {}),
          } : undefined;
        if (clear && !hasActivityState) {
          const applied = await commitCassandraHistoryShardBatch(this.host.connection, shardId, rangeId, [
            this.host.activityMetadata.clearActivityTaskTokenStatement(key, state.scheduledEventId),
            ...await this.host.workflowReplicationMarkerStatements(key, shardId, rangeId),
          ]);
          if (applied) return;
          continue;
        }
        const activityValues = new Map(execution.maps.activities.values);
        if (clear && !retainedActivityState) activityValues.delete(activityStateKey);
        const maps = retainedActivityState
          ? setCassandraActivityExecutionState(execution.maps, retainedActivityState)
          : clear
            ? { ...execution.maps, activities: { ...execution.maps.activities, values: activityValues } }
            : setCassandraActivityExecutionState(execution.maps, state);
        const result = await this.host.executions.updateWorkflowExecution({
          mutableState: {
            snapshot: { ...snapshot, maps },
            expectedDatabaseRecordVersion: execution.databaseRecordVersion,
            expectedShardRangeId: rangeId,
            additionalStatements: [
              this.host.activityMetadata.activityTaskTokenStatement(
                key, state.scheduledEventId, clear ? undefined : state.workerTaskToken,
              ),
              ...await this.host.workflowReplicationMarkerStatements(
                key, shardId, rangeId, snapshot.databaseRecordVersion,
              ),
            ],
            ...(isCurrentExecution
              ? { currentExecutionMode: 'update' as const, expectedCurrentRunId: key.runId }
              : { currentExecutionMode: 'ignore' as const }),
          },
        });
        if (result.applied) return;
      }
      throw new Error(`Cassandra activity execution state changed 16 times for ${key.workflowId}/${key.runId}`);
    });
  }
}
