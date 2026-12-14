/**
 * Completion callbacks: callback delivery records, their leasing and completion, the handler tasks
 * that deliver them, the history effects of delivered callbacks, and carrying callbacks to a
 * successor run.
 *
 * Invariants: delivery changes require ownership of the callback workflow's shard
 * (requiredOwnedShardRangeId); leasing walks owned shards round-robin (callbackLeaseShardCursor).
 * callbackHistoryEffects and callbackCarryStatements only build statements for the caller's
 * workflow write.
 */
import { randomUUID } from 'node:crypto';
import { cassandraInt64, type CassandraStatement } from './cassandra.js';
import { cassandraHistoryTaskStatements } from './cassandra-history-tasks.js';
import type {
  CassandraHistoryCallbackRow,
  CassandraHistoryCallbackUpdate,
} from './cassandra-history-callbacks.js';
import { commitCassandraHistoryShardBatch } from './cassandra-history-shards.js';
import type { WorkflowKey, CallbackTriggerKind, CallbackDeliveryRecord, NewTask } from '../domain.js';
import { workflowHistoryShardId } from '../history/history-shards.js';
import { compareStringsOrdinal } from '../string-order.js';
import { eventAttributes, historyEventRetrySuccessorRunId } from '../history/events.js';
import { temporal } from '../temporal-proto.js';
import { encodeCassandraWorkflowStartTask } from './cassandra-history-task-codec.js';
import {
  terminalWorkflowStatus,
  safeHistoryTaskNumber,
  historyEventTimeMilliseconds,
  workflowVersionAtEvent,
} from './cassandra-primary-history-helpers.js';
import type { CassandraPrimaryHistoryRuntimeHost } from './cassandra-primary-history-runtime-host.js';

const callbackLeaseReadConcurrency = 8;

/** Members of the owning store that this component reads; see CassandraPrimaryHistoryRuntimeHost. */
export type CassandraPrimaryCallbacksHost = Pick<CassandraPrimaryHistoryRuntimeHost,
  'namespaces' | 'taskIds' | 'callbackDeliveries' | 'matchingTaskStartReader' | 'shardCoordinator'
  | 'connection' | 'historyShardCount' | 'getTaskByToken' | 'getWorkflowRecord' | 'listHistory'
  | 'withWorkflowWriteLock' | 'withNamespaceReadLock' | 'requiredOwnedShardRangeId'
>;

export class CassandraPrimaryCallbacks {
  private callbackLeaseShardCursor = 0;

  constructor(private readonly host: CassandraPrimaryCallbacksHost) {}

  async callbackHistoryEffects(
    shardId: number,
    rangeId: bigint,
    key: WorkflowKey,
    workflowType: string,
    eventDataList: readonly Uint8Array[],
    workflowUpdateCallbacksCloseEvent?: { eventId: number; eventTime: number },
  ): Promise<{ statements: CassandraStatement[]; carried: CassandraHistoryCallbackRow[] }> {
    const eventTypes = temporal.api.enums.v1.EventType;
    const events = eventDataList.map(eventData => ({
      eventData,
      event: temporal.api.history.v1.HistoryEvent.decode(eventData),
    }));
    const shouldReadCallbacks = workflowUpdateCallbacksCloseEvent !== undefined || events.some(({ event }) => {
      const type = event.eventType;
      return type === eventTypes.EVENT_TYPE_WORKFLOW_EXECUTION_STARTED ||
        type === eventTypes.EVENT_TYPE_WORKFLOW_EXECUTION_OPTIONS_UPDATED ||
        type === eventTypes.EVENT_TYPE_WORKFLOW_EXECUTION_UPDATE_ADMITTED ||
        type === eventTypes.EVENT_TYPE_WORKFLOW_EXECUTION_UPDATE_ACCEPTED ||
        type === eventTypes.EVENT_TYPE_WORKFLOW_EXECUTION_UPDATE_COMPLETED ||
        type === eventTypes.EVENT_TYPE_WORKFLOW_EXECUTION_UPDATE_REJECTED ||
        type === eventTypes.EVENT_TYPE_WORKFLOW_EXECUTION_CONTINUED_AS_NEW ||
        terminalWorkflowStatus(type ?? 0) !== undefined ||
        workflowType === '__temporal_standalone_activity__' && (
          type === eventTypes.EVENT_TYPE_ACTIVITY_TASK_COMPLETED ||
          type === eventTypes.EVENT_TYPE_ACTIVITY_TASK_FAILED ||
          type === eventTypes.EVENT_TYPE_ACTIVITY_TASK_CANCELED ||
          type === eventTypes.EVENT_TYPE_ACTIVITY_TASK_TIMED_OUT
        ) ||
        workflowType === '__temporal_standalone_nexus_operation__' && (
          type === eventTypes.EVENT_TYPE_NEXUS_OPERATION_COMPLETED ||
          type === eventTypes.EVENT_TYPE_NEXUS_OPERATION_FAILED ||
          type === eventTypes.EVENT_TYPE_NEXUS_OPERATION_CANCELED ||
          type === eventTypes.EVENT_TYPE_NEXUS_OPERATION_TIMED_OUT
        );
    });
    if (!shouldReadCallbacks) return { statements: [], carried: [] };
    const closesWorkflow = workflowUpdateCallbacksCloseEvent !== undefined || events.some(({ event }) =>
      event.eventType === eventTypes.EVENT_TYPE_WORKFLOW_EXECUTION_CONTINUED_AS_NEW ||
      terminalWorkflowStatus(event.eventType ?? 0) !== undefined);
    const acceptedUpdateIds = new Set<string>();
    if (closesWorkflow) {
      const priorHistory = await this.host.listHistory(key);
      for (const eventData of [...priorHistory, ...eventDataList]) {
        const event = temporal.api.history.v1.HistoryEvent.decode(eventData);
        if (event.eventType !== eventTypes.EVENT_TYPE_WORKFLOW_EXECUTION_UPDATE_ACCEPTED) continue;
        const updateId = String(eventAttributes(eventData,
          'workflowExecutionUpdateAcceptedEventAttributes')?.protocolInstanceId ?? '');
        if (updateId) acceptedUpdateIds.add(updateId);
      }
    }

    const originalRows = await this.host.callbackDeliveries.listForWorkflow(shardId, key);
    const originalById = new Map(originalRows.map(row => [row.record.id, row]));
    const currentById = new Map(originalRows.map(row => [row.record.id, row]));
    const changes = new Map<string, CassandraHistoryCallbackUpdate>();
    const insertRows = new Map<string, CassandraHistoryCallbackRow>();
    const deleteRows = new Map<string, CassandraHistoryCallbackRow>();
    let carried: CassandraHistoryCallbackRow[] = [];

    const apply = (row: CassandraHistoryCallbackRow, patch: CassandraHistoryCallbackUpdate): void => {
      const next = this.host.callbackDeliveries.updatedRow(row, patch);
      currentById.set(row.record.id, next);
      if (originalById.has(row.record.id)) {
        changes.set(row.record.id, { ...(changes.get(row.record.id) ?? {}), ...patch });
      } else {
        insertRows.set(row.record.id, next);
      }
    };
    const discard = (row: CassandraHistoryCallbackRow): void => {
      currentById.delete(row.record.id);
      changes.delete(row.record.id);
      if (insertRows.delete(row.record.id)) return;
      deleteRows.set(row.record.id, row);
    };
    const resolveUpdateCallbacksOnWorkflowClose = (eventId: number, eventTime: number): void => {
      for (const row of currentById.values()) {
        if (row.record.trigger !== 'workflow-update-completed' || row.record.state !== 'standby') continue;
        if (row.record.updateId && acceptedUpdateIds.has(row.record.updateId)) {
          apply(row, {
            state: 'scheduled',
            triggerEventId: eventId,
            nextAttemptScheduleTime: eventTime,
            leaseOwner: undefined,
            leaseUntil: undefined,
            pendingTaskAttempt: undefined,
          });
        } else {
          discard(row);
        }
      }
    };

    for (const { eventData, event } of events) {
      const started = eventAttributes(eventData, 'workflowExecutionStartedEventAttributes');
      const options = eventAttributes(eventData, 'workflowExecutionOptionsUpdatedEventAttributes');
      const admitted = eventAttributes(eventData, 'workflowExecutionUpdateAdmittedEventAttributes');
      const accepted = eventAttributes(eventData, 'workflowExecutionUpdateAcceptedEventAttributes');
      const updateRequest = (admitted?.request ?? accepted?.acceptedRequest) as Record<string, unknown> | undefined;
      const workflowTrigger: CallbackTriggerKind = workflowType === '__temporal_standalone_nexus_operation__'
        ? 'nexus-operation-completed'
        : workflowType === '__temporal_standalone_activity__' ? 'activity-closed' : 'workflow-closed';
      const registrationEventId = safeHistoryTaskNumber(
        cassandraInt64(event.eventId, 'callback registration event ID'),
        'callback registration event ID',
      );
      const registrationTime = historyEventTimeMilliseconds(event);
      let callbackIndex = 0;
      const register = async (
        values: unknown,
        trigger: CallbackTriggerKind,
        updateId?: string,
        callbackRegistrationEventId = registrationEventId,
      ): Promise<void> => {
        if (!Array.isArray(values) || trigger === 'workflow-update-completed' && !updateId) return;
        for (const callback of values) {
          if (!callback || typeof callback !== 'object' || Array.isArray(callback)) {
            throw new TypeError('Workflow completion callback must be an object');
          }
          const taskId = await this.host.taskIds.allocate(shardId, rangeId);
          const row = this.host.callbackDeliveries.create(shardId, key, taskId, {
            callback: callback as Record<string, unknown>,
            trigger,
            ...(updateId ? { updateId } : {}),
            registrationEventId: callbackRegistrationEventId,
            callbackIndex: callbackIndex++,
            registrationTime,
          });
          currentById.set(row.record.id, row);
          insertRows.set(row.record.id, row);
        }
      };
      if (started) await register(started.completionCallbacks, workflowTrigger);
      if (options) {
        await register(options.attachedCompletionCallbacks, workflowTrigger);
        const updateOptions = options.workflowUpdateOptions as Array<Record<string, unknown>> | undefined;
        for (const updateOption of updateOptions ?? []) {
          await register(updateOption.attachedCompletionCallbacks, 'workflow-update-completed',
            String(updateOption.updateId ?? ''));
        }
      }
      if (updateRequest) {
        const updateId = String(accepted?.protocolInstanceId ??
          (updateRequest.meta as Record<string, unknown> | undefined)?.updateId ?? '');
        const acceptedSequencingEventId = Number(accepted?.acceptedRequestSequencingEventId ?? 0);
        if (!accepted || acceptedSequencingEventId === 0) {
          await register(updateRequest.completionCallbacks, 'workflow-update-completed', updateId);
        } else {
          const registeredCallbackIndex = [...currentById.values()]
            .filter(row => row.record.trigger === 'workflow-update-completed' && row.record.updateId === updateId &&
              row.record.registrationEventId === acceptedSequencingEventId)
            .reduce((highest, row) => Math.max(highest, row.record.callbackIndex), -1);
          const firstUnregisteredCallback = registeredCallbackIndex + 1;
          const callbacks = Array.isArray(updateRequest.completionCallbacks)
            ? updateRequest.completionCallbacks.slice(firstUnregisteredCallback)
            : [];
          callbackIndex = firstUnregisteredCallback;
          await register(callbacks, 'workflow-update-completed', updateId, acceptedSequencingEventId);
        }
      }

      if (event.eventType === eventTypes.EVENT_TYPE_WORKFLOW_EXECUTION_CONTINUED_AS_NEW ||
        historyEventRetrySuccessorRunId(eventData)) {
        for (const row of currentById.values()) {
          if (row.record.trigger !== 'workflow-closed' ||
            !['standby', 'scheduled', 'backing-off'].includes(row.record.state)) continue;
          apply(row, {
            state: 'standby',
            triggerEventId: undefined,
            nextAttemptScheduleTime: undefined,
            leaseOwner: undefined,
            leaseUntil: undefined,
            pendingTaskAttempt: undefined,
          });
        }
        carried = [...currentById.values()].filter(row =>
          row.record.trigger === 'workflow-closed' && row.record.state === 'standby');
        resolveUpdateCallbacksOnWorkflowClose(
          safeHistoryTaskNumber(cassandraInt64(event.eventId, 'callback trigger event ID'), 'callback trigger event ID'),
          historyEventTimeMilliseconds(event),
        );
        continue;
      }

      let trigger: CallbackTriggerKind | undefined;
      let updateId: string | undefined;
      const workflowStatus = terminalWorkflowStatus(event.eventType ?? 0);
      if (workflowStatus && workflowStatus !== 'continued-as-new') {
        trigger = 'workflow-closed';
      } else if (workflowType === '__temporal_standalone_activity__' && (
        event.eventType === eventTypes.EVENT_TYPE_ACTIVITY_TASK_COMPLETED ||
        event.eventType === eventTypes.EVENT_TYPE_ACTIVITY_TASK_FAILED ||
        event.eventType === eventTypes.EVENT_TYPE_ACTIVITY_TASK_CANCELED ||
        event.eventType === eventTypes.EVENT_TYPE_ACTIVITY_TASK_TIMED_OUT
      )) {
        trigger = 'activity-closed';
      } else if (workflowType === '__temporal_standalone_nexus_operation__' && (
        event.eventType === eventTypes.EVENT_TYPE_NEXUS_OPERATION_COMPLETED ||
        event.eventType === eventTypes.EVENT_TYPE_NEXUS_OPERATION_FAILED ||
        event.eventType === eventTypes.EVENT_TYPE_NEXUS_OPERATION_CANCELED ||
        event.eventType === eventTypes.EVENT_TYPE_NEXUS_OPERATION_TIMED_OUT
      )) {
        trigger = 'nexus-operation-completed';
      } else if (event.eventType === eventTypes.EVENT_TYPE_WORKFLOW_EXECUTION_UPDATE_COMPLETED) {
        updateId = String(eventAttributes(eventData, 'workflowExecutionUpdateCompletedEventAttributes')?.meta?.updateId ?? '');
        if (updateId) trigger = 'workflow-update-completed';
      } else if (event.eventType === eventTypes.EVENT_TYPE_WORKFLOW_EXECUTION_UPDATE_REJECTED) {
        const rejectedUpdateId = String(eventAttributes(eventData, 'workflowExecutionUpdateRejectedEventAttributes')?.protocolInstanceId ?? '');
        for (const row of currentById.values()) {
          if (row.record.trigger !== 'workflow-update-completed' || row.record.updateId !== rejectedUpdateId ||
            row.record.state !== 'standby') continue;
          discard(row);
        }
        continue;
      }
      if (!trigger) continue;
      const triggerEventId = safeHistoryTaskNumber(
        cassandraInt64(event.eventId, 'callback trigger event ID'),
        'callback trigger event ID',
      );
      const nextAttemptScheduleTime = historyEventTimeMilliseconds(event);
      if (trigger === 'workflow-closed') {
        resolveUpdateCallbacksOnWorkflowClose(triggerEventId, nextAttemptScheduleTime);
      }
      for (const row of currentById.values()) {
        if (row.record.trigger !== trigger || row.record.state !== 'standby' ||
          trigger === 'workflow-update-completed' && row.record.updateId !== updateId) continue;
        apply(row, {
          state: 'scheduled',
          triggerEventId,
          nextAttemptScheduleTime,
          leaseOwner: undefined,
          leaseUntil: undefined,
          pendingTaskAttempt: undefined,
        });
      }
    }

    if (workflowUpdateCallbacksCloseEvent) {
      resolveUpdateCallbacksOnWorkflowClose(
        workflowUpdateCallbacksCloseEvent.eventId,
        workflowUpdateCallbacksCloseEvent.eventTime,
      );
    }

    const statements: CassandraStatement[] = [];
    for (const row of deleteRows.values()) statements.push(...this.host.callbackDeliveries.deleteStatements(row));
    for (const [id, row] of insertRows) {
      statements.push(this.host.callbackDeliveries.insertStatement(row));
      statements.push(...this.host.callbackDeliveries.dueIndexStatements(undefined, row));
      currentById.set(id, row);
    }
    for (const [id, patch] of changes) {
      const original = originalById.get(id);
      if (!original) continue;
      const updated = this.host.callbackDeliveries.updatedRow(original, patch);
      statements.push(this.host.callbackDeliveries.updateStatement(original, patch));
      statements.push(...this.host.callbackDeliveries.dueIndexStatements(original, updated));
    }
    return { statements, carried };
  }

  async callbackCarryStatements(
    shardId: number,
    rangeId: bigint,
    target: WorkflowKey,
    callbacks: readonly CassandraHistoryCallbackRow[],
  ): Promise<CassandraStatement[]> {
    const statements: CassandraStatement[] = [];
    for (const source of callbacks) {
      const taskId = await this.host.taskIds.allocate(shardId, rangeId);
      const carried = this.host.callbackDeliveries.create(shardId, target, taskId, {
        callback: source.record.callback,
        trigger: 'workflow-closed',
        registrationEventId: source.record.registrationEventId,
        callbackIndex: source.record.callbackIndex,
        registrationTime: source.record.registrationTime,
        requestId: source.record.requestId,
      });
      statements.push(this.host.callbackDeliveries.insertStatement(carried));
      statements.push(...this.host.callbackDeliveries.dueIndexStatements(undefined, carried));
    }
    return statements;
  }

  async listCallbackDeliveries(
    key: WorkflowKey,
    trigger?: CallbackDeliveryRecord['trigger'],
  ): Promise<CallbackDeliveryRecord[]> {
    const shardId = workflowHistoryShardId(key.namespaceId, key.workflowId, this.host.historyShardCount);
    return this.host.callbackDeliveries.list(shardId, key, trigger);
  }

  async discardWorkflowUpdateCallbackDeliveries(key: WorkflowKey, updateId: string): Promise<void> {
    const shardId = workflowHistoryShardId(key.namespaceId, key.workflowId, this.host.historyShardCount);
    await this.host.withWorkflowWriteLock(key, async () => {
      await this.host.namespaces.assertNamespaceCanProgress(key.namespaceId);
      for (let attempt = 0; attempt < 16; attempt++) {
        const rangeId = await this.host.requiredOwnedShardRangeId(shardId);
        const rows = await this.host.callbackDeliveries.listForWorkflow(
          shardId, key, 'workflow-update-completed',
        );
        const statements = rows
          .filter(row => row.record.updateId === updateId && row.record.state === 'standby')
          .flatMap(row => this.host.callbackDeliveries.deleteStatements(row));
        if (statements.length === 0) return;
        if (await commitCassandraHistoryShardBatch(this.host.connection, shardId, rangeId, statements)) return;
      }
      throw new Error(`Cassandra Update callback deliveries changed repeatedly for ${key.workflowId}/${key.runId}`);
    });
  }

  async getCallbackDelivery(id: string): Promise<CallbackDeliveryRecord | undefined> {
    return (await this.host.callbackDeliveries.getById(id))?.record;
  }

  async leaseCallbackDelivery(
    namespaceId: string,
    now: number,
    leaseMs: number,
  ): Promise<CallbackDeliveryRecord | undefined> {
    if (!Number.isSafeInteger(now) || now < 0 || !Number.isSafeInteger(leaseMs) || leaseMs < 1 ||
      !Number.isSafeInteger(now + leaseMs) || !Number.isFinite(new Date(now + leaseMs).getTime())) {
      throw new RangeError('Cassandra callback delivery lease time is invalid');
    }
    return this.host.withNamespaceReadLock(namespaceId, async () => {
      await this.host.namespaces.assertNamespaceCanProgress(namespaceId);
      const ownedShards = await this.host.shardCoordinator.ownedShardIds();
      if (ownedShards.length === 0) return undefined;
      const firstShard = this.callbackLeaseShardCursor % ownedShards.length;
      this.callbackLeaseShardCursor = (firstShard + 1) % ownedShards.length;
      const candidates: Array<{ row: CassandraHistoryCallbackRow; rangeId: bigint; dueAt: number }> = [];
      for (let offset = 0; offset < ownedShards.length; offset += callbackLeaseReadConcurrency) {
        const shardIds = Array.from({ length: Math.min(callbackLeaseReadConcurrency, ownedShards.length - offset) },
          (_, index) => ownedShards[(firstShard + offset + index) % ownedShards.length]!);
        const shardEntries = await Promise.all(shardIds.map(async shardId => {
          const rangeId = await this.host.requiredOwnedShardRangeId(shardId);
          const dueRows = await this.host.callbackDeliveries.listDue(shardId, namespaceId, now, 100);
          return dueRows.map(due => ({ locator: due.locator, rangeId, dueAt: due.dueAt }));
        }));
        const dueEntries = shardEntries.flat();
        for (let dueOffset = 0; dueOffset < dueEntries.length; dueOffset += callbackLeaseReadConcurrency) {
          const hydrated = await Promise.all(dueEntries.slice(dueOffset, dueOffset + callbackLeaseReadConcurrency).map(async entry => ({
            ...entry,
            row: await this.host.callbackDeliveries.get(entry.locator),
          })));
          for (const { row, rangeId, dueAt } of hydrated) {
            if (!row || row.record.namespaceId !== namespaceId ||
              !['scheduled', 'backing-off', 'blocked'].includes(row.record.state) ||
              row.pendingTaskAttempt !== undefined ||
              (row.record.nextAttemptScheduleTime ?? 0) > now || (row.record.leaseUntil ?? 0) > now) continue;
            candidates.push({ row, rangeId, dueAt });
          }
        }
      }
      candidates.sort((left, right) => left.dueAt - right.dueAt ||
        left.row.record.registrationTime - right.row.record.registrationTime ||
        compareStringsOrdinal(left.row.record.id, right.row.record.id));
      for (const candidate of candidates) {
        const updated = await this.host.callbackDeliveries.update(candidate.row, candidate.rangeId, {
          state: 'scheduled',
          leaseOwner: randomUUID(),
          leaseUntil: now + leaseMs,
          blockedReason: '',
        });
        if (updated) return updated.record;
      }
      return undefined;
    });
  }

  async scheduleCallbackHandlerTask(
    deliveryId: string,
    leaseOwner: string,
    task: NewTask,
  ): Promise<boolean> {
    const row = await this.host.callbackDeliveries.getById(deliveryId);
    if (!row || row.record.state !== 'scheduled' || row.record.leaseOwner !== leaseOwner ||
      row.pendingTaskAttempt !== undefined || task.kind !== 'nexus-handler-callback' ||
      task.callbackDeliveryId !== deliveryId || task.namespaceId !== row.record.namespaceId ||
      task.workflowId !== row.record.workflowId || task.runId !== row.record.runId) return false;
    return this.host.withNamespaceReadLock(task.namespaceId, async () => {
      await this.host.namespaces.assertNamespaceCanProgress(task.namespaceId);
      const callbackAttempt = row.record.attempt + 1;
      if (!Number.isSafeInteger(callbackAttempt) || callbackAttempt > 2_147_483_647 ||
        task.callbackDeliveryAttempt !== callbackAttempt) return false;
      const shardId = row.locator.historyShardId;
      const rangeId = await this.host.requiredOwnedShardRangeId(shardId);
      const workflow = await this.host.getWorkflowRecord({
        namespaceId: task.namespaceId,
        workflowId: task.workflowId,
        runId: task.runId,
        shardId,
      });
      if (!workflow) return false;
      const taskId = await this.host.taskIds.allocate(shardId, rangeId);
      const taskVersion = workflowVersionAtEvent(workflow, task.scheduledEventId, new Map(), 0n);
      const historyTask = encodeCassandraWorkflowStartTask(task, taskId, taskVersion, Date.now());
      const update: CassandraHistoryCallbackUpdate = {
        leaseOwner: undefined,
        leaseUntil: undefined,
        nextAttemptScheduleTime: undefined,
        pendingTaskAttempt: callbackAttempt,
      };
      const next = this.host.callbackDeliveries.updatedRow(row, update);
      return commitCassandraHistoryShardBatch(this.host.connection, shardId, rangeId, [
        ...cassandraHistoryTaskStatements(shardId, [historyTask]),
        this.host.callbackDeliveries.updateStatement(row, update),
        ...this.host.callbackDeliveries.dueIndexStatements(row, next),
      ]);
    });
  }

  async finishCallbackHandlerTask(
    taskToken: string,
    completedAt: number,
    outcome: {
      success: boolean;
      permanentFailure?: boolean;
      retryAt?: number;
      failure?: Record<string, unknown>;
    },
  ): Promise<boolean> {
    if (!Number.isSafeInteger(completedAt) || completedAt < 0 ||
      outcome.retryAt !== undefined && (!Number.isSafeInteger(outcome.retryAt) || outcome.retryAt < 0)) {
      throw new RangeError('Cassandra callback completion time is invalid');
    }
    const task = await this.host.getTaskByToken(taskToken);
    if (!task || task.kind !== 'nexus-handler-callback' || !task.callbackDeliveryId ||
      !task.callbackDeliveryAttempt || task.leaseUntil <= completedAt) return false;
    const callbackDeliveryId = task.callbackDeliveryId;
    const callbackDeliveryAttempt = task.callbackDeliveryAttempt;
    return this.host.withNamespaceReadLock(task.namespaceId, async () => {
      await this.host.namespaces.assertNamespaceCanProgress(task.namespaceId);
      const row = await this.host.callbackDeliveries.getById(callbackDeliveryId);
      if (!row || row.record.namespaceId !== task.namespaceId || row.record.workflowId !== task.workflowId ||
        row.record.runId !== task.runId) return false;
      const completeTask = async (): Promise<true> => {
        const completeTaskByToken = this.host.matchingTaskStartReader?.completeTaskByToken;
        if (!completeTaskByToken) throw new Error('Cassandra Matching task completion writer is not configured');
        await completeTaskByToken.call(this.host.matchingTaskStartReader, taskToken);
        return true;
      };
      // The callback row and Matching task are in separate Cassandra partitions. If saving the callback outcome
      // succeeded but completing its Matching task failed, accept the same response again and retry that cleanup.
      if (row.record.attempt >= callbackDeliveryAttempt) return completeTask();
      if (row.record.state !== 'scheduled' || row.pendingTaskAttempt !== callbackDeliveryAttempt ||
        row.record.attempt + 1 !== callbackDeliveryAttempt) return false;
      const shardId = row.locator.historyShardId;
      const rangeId = await this.host.requiredOwnedShardRangeId(shardId);
      const state: CallbackDeliveryRecord['state'] = outcome.success ? 'succeeded'
        : outcome.permanentFailure ? 'failed' : 'backing-off';
      const update: CassandraHistoryCallbackUpdate = {
        state,
        attempt: task.callbackDeliveryAttempt,
        lastAttemptCompleteTime: completedAt,
        lastAttemptFailure: outcome.failure,
        nextAttemptScheduleTime: state === 'backing-off' ? outcome.retryAt ?? completedAt : undefined,
        blockedReason: '',
        leaseOwner: undefined,
        leaseUntil: undefined,
        pendingTaskAttempt: undefined,
      };
      const updated = await this.host.callbackDeliveries.update(row, rangeId, update);
      if (!updated) {
        const latest = await this.host.callbackDeliveries.getById(callbackDeliveryId);
        if (latest && latest.record.attempt >= callbackDeliveryAttempt) {
          return completeTask();
        }
        return false;
      }
      return completeTask();
    });
  }

  async finishCallbackDelivery(
    id: string,
    leaseOwner: string,
    completedAt: number,
    outcome: {
      success: boolean;
      permanentFailure?: boolean;
      retryAt?: number;
      failure?: Record<string, unknown>;
      blockedReason?: string;
    },
  ): Promise<boolean> {
    if (!Number.isSafeInteger(completedAt) || completedAt < 0 ||
      outcome.retryAt !== undefined && (!Number.isSafeInteger(outcome.retryAt) || outcome.retryAt < 0)) {
      throw new RangeError('Cassandra callback completion time is invalid');
    }
    const row = await this.host.callbackDeliveries.getById(id);
    if (!row || row.record.leaseOwner !== leaseOwner || (row.record.leaseUntil ?? 0) <= completedAt) return false;
    return this.host.withNamespaceReadLock(row.record.namespaceId, async () => {
      await this.host.namespaces.assertNamespaceCanProgress(row.record.namespaceId);
      const rangeId = await this.host.requiredOwnedShardRangeId(row.locator.historyShardId);
      if (outcome.blockedReason) {
        return (await this.host.callbackDeliveries.update(row, rangeId, {
          state: 'blocked',
          nextAttemptScheduleTime: outcome.retryAt ?? completedAt,
          leaseOwner: undefined,
          leaseUntil: undefined,
          blockedReason: outcome.blockedReason,
        })) !== undefined;
      }
      const state: CallbackDeliveryRecord['state'] = outcome.success ? 'succeeded'
        : outcome.permanentFailure ? 'failed' : 'backing-off';
      return (await this.host.callbackDeliveries.update(row, rangeId, {
        state,
        attempt: row.record.attempt + 1,
        lastAttemptCompleteTime: completedAt,
        lastAttemptFailure: outcome.failure,
        nextAttemptScheduleTime: state === 'backing-off' ? outcome.retryAt ?? completedAt : undefined,
        leaseOwner: undefined,
        leaseUntil: undefined,
        blockedReason: '',
        pendingTaskAttempt: undefined,
      })) !== undefined;
    });
  }
}
