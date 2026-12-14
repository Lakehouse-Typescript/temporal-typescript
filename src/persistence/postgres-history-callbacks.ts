/**
 * Completion callbacks: callback delivery records, their leasing and completion, the handler tasks
 * that deliver them, and the history-driven registration, triggering and carry-over of callbacks.
 *
 * Invariants:
 * - Public mutations run in withOwnedWorkflowTransaction for the callback's workflow and lock the
 *   delivery row FOR UPDATE; leasing skips deliveries another transaction holds (FOR UPDATE SKIP
 *   LOCKED).
 * - Callback task scheduling locks the workflow row before delivery and task rows, matching
 *   retention's parent-to-child delete order.
 * - The *InsideTransaction methods are called from history appends, workflow close and reset or
 *   continue-as-new, on the caller's fenced client, so callback state changes commit atomically
 *   with the events that cause them.
 */
import { randomUUID } from 'node:crypto';
import type { PoolClient } from 'pg';
import {
  type CallbackDeliveryRecord,
  type MatchingTaskKind,
  type NewTask,
  type WorkflowKey,
  HistoryShardOwnershipLostError,
} from '../domain.js';
import {
  decodeHistoryEvent,
  eventAttributes,
  historyEventRetrySuccessorRunId,
  historyEventType,
} from '../history/events.js';
import { workflowHistoryShardId } from '../history/history-shards.js';
import { temporal } from '../temporal-proto.js';
import { jsonValue, type TaskRow, priorityValues, matchingKinds } from './postgres-history-rows.js';
import type { PostgresHistoryStoreHost } from './postgres-history-store-host.js';

export interface CallbackDeliveryRow {
  id: string;
  namespace_id: string;
  workflow_id: string;
  run_id: string;
  registration_event_id: string | number;
  callback_index: string | number;
  trigger_kind: CallbackDeliveryRecord['trigger'];
  update_id: string | null;
  callback_json: unknown;
  state: CallbackDeliveryRecord['state'];
  attempt: string | number;
  registration_time: string | number;
  last_attempt_complete_time: string | number | null;
  last_attempt_failure_json: unknown;
  next_attempt_schedule_time: string | number | null;
  blocked_reason: string;
  request_id: string;
  trigger_event_id: string | number | null;
  lease_owner: string | null;
  lease_until: string | number | null;
}

export function callbackDeliveryRecord(row: CallbackDeliveryRow): CallbackDeliveryRecord {
  const failure = row.last_attempt_failure_json;
  return {
    id: row.id,
    namespaceId: row.namespace_id,
    workflowId: row.workflow_id,
    runId: row.run_id,
    registrationEventId: Number(row.registration_event_id),
    callbackIndex: Number(row.callback_index),
    trigger: row.trigger_kind,
    ...(row.update_id === null ? {} : { updateId: row.update_id }),
    callback: jsonValue(row.callback_json as string | Record<string, unknown>),
    state: row.state,
    attempt: Number(row.attempt),
    registrationTime: Number(row.registration_time),
    ...(row.last_attempt_complete_time === null ? {} : { lastAttemptCompleteTime: Number(row.last_attempt_complete_time) }),
    ...(failure === null || failure === undefined ? {} : {
      lastAttemptFailure: jsonValue(failure as string | Record<string, unknown>),
    }),
    ...(row.next_attempt_schedule_time === null ? {} : { nextAttemptScheduleTime: Number(row.next_attempt_schedule_time) }),
    blockedReason: row.blocked_reason,
    requestId: row.request_id,
    ...(row.trigger_event_id === null ? {} : { triggerEventId: Number(row.trigger_event_id) }),
    ...(row.lease_owner === null ? {} : { leaseOwner: row.lease_owner }),
    ...(row.lease_until === null ? {} : { leaseUntil: Number(row.lease_until) }),
  };
}

/** Members of the owning store that this component reads; see PostgresHistoryStoreHost. */
export type PostgresCallbackDeliveryStoreHost = Pick<PostgresHistoryStoreHost,
  'historyShardCount' | 'localClusterName' | 'coordinator' | 'pool'
  | 'queueWorkflowReplicationInsideTransaction' | 'insertTasks' | 'writeMatchingTaskSnapshot'
  | 'assertNamespaceCanProgress' | 'withOwnedWorkflowTransaction' | 'assertStarted'
>;

export class PostgresCallbackDeliveryStore {
  constructor(private readonly host: PostgresCallbackDeliveryStoreHost) {}

  async listCallbackDeliveries(
    key: WorkflowKey,
    trigger?: CallbackDeliveryRecord['trigger'],
  ): Promise<CallbackDeliveryRecord[]> {
    this.host.assertStarted();
    const result = await this.host.pool.query<CallbackDeliveryRow>(`SELECT * FROM callback_deliveries
      WHERE namespace_id = $1 AND workflow_id = $2 AND run_id = $3
        AND ($4::text IS NULL OR trigger_kind = $4)
      ORDER BY registration_event_id, callback_index, created_at`,
    [key.namespaceId, key.workflowId, key.runId, trigger ?? null]);
    return result.rows.map(callbackDeliveryRecord);
  }

  async discardWorkflowUpdateCallbackDeliveries(key: WorkflowKey, updateId: string): Promise<void> {
    this.host.assertStarted();
    await this.host.withOwnedWorkflowTransaction(key, async client => {
      await this.discardWorkflowUpdateCallbackDeliveriesInsideTransaction(client, key, updateId);
    });
  }

  async getCallbackDelivery(id: string): Promise<CallbackDeliveryRecord | undefined> {
    this.host.assertStarted();
    const result = await this.host.pool.query<CallbackDeliveryRow>('SELECT * FROM callback_deliveries WHERE id = $1', [id]);
    return result.rows[0] ? callbackDeliveryRecord(result.rows[0]) : undefined;
  }

  async leaseCallbackDelivery(namespaceId: string, now: number, leaseMs: number): Promise<CallbackDeliveryRecord | undefined> {
    this.host.assertStarted();
    const candidates = await this.host.pool.query<CallbackDeliveryRow>(`SELECT delivery.* FROM callback_deliveries AS delivery
      JOIN workflow_executions AS executions USING (namespace_id, workflow_id, run_id)
      JOIN history_shards AS shard ON shard.shard_id = executions.history_shard_id
        AND shard.owner_id = $4 AND shard.lease_until > $2
      WHERE delivery.namespace_id = $1 AND delivery.state IN ('scheduled', 'backing-off', 'blocked')
        AND COALESCE(delivery.next_attempt_schedule_time, 0) <= $2
        AND (delivery.lease_until IS NULL OR delivery.lease_until <= $2)
        AND EXISTS (SELECT 1 FROM namespaces WHERE namespaces.id = delivery.namespace_id
          AND namespaces.state IN (1, 2) AND namespaces.active_cluster_name = $3)
        AND NOT EXISTS (SELECT 1 FROM tasks
          WHERE tasks.callback_delivery_id = delivery.id
            AND tasks.callback_delivery_attempt = delivery.attempt + 1
            AND tasks.state IN ('queued', 'leased'))
      ORDER BY COALESCE(delivery.next_attempt_schedule_time, 0), delivery.created_at, delivery.id
      LIMIT 64`, [namespaceId, now, this.host.localClusterName, this.host.coordinator.hostId]);
    for (const candidate of candidates.rows) {
      const key = {
        namespaceId: candidate.namespace_id,
        workflowId: candidate.workflow_id,
        runId: candidate.run_id,
      };
      try {
        const leased = await this.host.withOwnedWorkflowTransaction(key, async client => {
          await this.host.assertNamespaceCanProgress(client, namespaceId);
          const selected = await client.query<CallbackDeliveryRow>(`SELECT delivery.* FROM callback_deliveries AS delivery
            WHERE delivery.id = $1 AND delivery.namespace_id = $2
              AND delivery.state IN ('scheduled', 'backing-off', 'blocked')
              AND COALESCE(delivery.next_attempt_schedule_time, 0) <= $3
              AND (delivery.lease_until IS NULL OR delivery.lease_until <= $3)
              AND NOT EXISTS (SELECT 1 FROM tasks
                WHERE tasks.callback_delivery_id = delivery.id
                  AND tasks.callback_delivery_attempt = delivery.attempt + 1
                  AND tasks.state IN ('queued', 'leased'))
            FOR UPDATE OF delivery SKIP LOCKED`, [candidate.id, namespaceId, now]);
          const row = selected.rows[0];
          if (!row) return undefined;
          const owner = randomUUID();
          const updated = await client.query(`UPDATE callback_deliveries SET state = 'scheduled', lease_owner = $1,
              lease_until = $2, blocked_reason = ''
            WHERE id = $3 AND (lease_until IS NULL OR lease_until <= $4)
              AND state IN ('scheduled', 'backing-off', 'blocked')`, [owner, now + leaseMs, row.id, now]);
          if (updated.rowCount !== 1) return undefined;
          const claimed = await client.query<CallbackDeliveryRow>('SELECT * FROM callback_deliveries WHERE id = $1', [row.id]);
          return claimed.rows[0] ? callbackDeliveryRecord(claimed.rows[0]) : undefined;
        });
        if (leased) return leased;
      } catch (error) {
        if (error instanceof HistoryShardOwnershipLostError) continue;
        throw error;
      }
    }
    return undefined;
  }

  async scheduleCallbackHandlerTask(deliveryId: string, leaseOwner: string, task: NewTask): Promise<boolean> {
    this.host.assertStarted();
    return this.host.withOwnedWorkflowTransaction(task, async client => {
      await this.host.assertNamespaceCanProgress(client, task.namespaceId);
      const candidate = await client.query<{
        attempt: string | number; namespace_id: string; workflow_id: string; run_id: string;
      }>(`SELECT attempt, namespace_id, workflow_id, run_id FROM callback_deliveries
        WHERE id = $1 AND state = 'scheduled' AND lease_owner = $2`, [deliveryId, leaseOwner]);
      const candidateDelivery = candidate.rows[0];
      if (!candidateDelivery || candidateDelivery.namespace_id !== task.namespaceId ||
        candidateDelivery.workflow_id !== task.workflowId || candidateDelivery.run_id !== task.runId) {
        return false;
      }
      const workflow = await client.query<{
        priority_key: string | number; fairness_key: string; fairness_weight: string | number;
      }>(`SELECT priority_key, fairness_key, fairness_weight FROM workflow_executions
        WHERE namespace_id = $1 AND workflow_id = $2 AND run_id = $3 FOR UPDATE`,
      [task.namespaceId, task.workflowId, task.runId]);
      const workflowRow = workflow.rows[0];
      if (!workflowRow) return false;
      const selected = await client.query<{
        attempt: string | number; namespace_id: string; workflow_id: string; run_id: string;
      }>(`SELECT attempt, namespace_id, workflow_id, run_id FROM callback_deliveries
        WHERE id = $1 AND state = 'scheduled' AND lease_owner = $2 FOR UPDATE`, [deliveryId, leaseOwner]);
      const delivery = selected.rows[0];
      if (!delivery || delivery.namespace_id !== task.namespaceId ||
        delivery.workflow_id !== task.workflowId || delivery.run_id !== task.runId) return false;
      const callbackAttempt = Number(delivery.attempt) + 1;
      const existing = await client.query<{ state: TaskRow['state'] }>(`SELECT state FROM tasks
        WHERE callback_delivery_id = $1 AND callback_delivery_attempt = $2`, [deliveryId, callbackAttempt]);
      if (existing.rows[0]?.state === 'completed') {
        await client.query(`UPDATE callback_deliveries SET state = 'failed', attempt = $1,
            last_attempt_complete_time = $2, last_attempt_failure_json = $3::jsonb,
            lease_owner = NULL, lease_until = NULL, next_attempt_schedule_time = NULL, blocked_reason = ''
          WHERE id = $4 AND lease_owner = $5`, [callbackAttempt, Date.now(), JSON.stringify({
          message: 'Callback task attempt was already completed',
          source: 'typescript',
          applicationFailureInfo: { type: 'CallbackDeliveryFailure' },
        }), deliveryId, leaseOwner]);
        await this.host.queueWorkflowReplicationInsideTransaction(client, {
          namespaceId: task.namespaceId,
          workflowId: task.workflowId,
          runId: task.runId,
        });
        return false;
      }
      if (!existing.rows[0]) {
        await this.host.insertTasks(client, [{
          ...task,
          kind: 'nexus-handler-callback',
          callbackDeliveryId: deliveryId,
          callbackDeliveryAttempt: callbackAttempt,
        }], priorityValues(workflowRow));
      }
      const released = await client.query(`UPDATE callback_deliveries SET lease_owner = NULL, lease_until = NULL,
          next_attempt_schedule_time = NULL
        WHERE id = $1 AND state = 'scheduled' AND lease_owner = $2`, [deliveryId, leaseOwner]);
      if (released.rowCount) await this.host.queueWorkflowReplicationInsideTransaction(client, {
        namespaceId: task.namespaceId,
        workflowId: task.workflowId,
        runId: task.runId,
      });
      return released.rowCount === 1;
    });
  }

  async finishCallbackHandlerTask(
    taskToken: string,
    completedAt: number,
    outcome: { success: boolean; permanentFailure?: boolean; retryAt?: number; failure?: Record<string, unknown> },
  ): Promise<boolean> {
    this.host.assertStarted();
    const candidate = await this.host.pool.query<{
      namespace_id: string; workflow_id: string; run_id: string; history_shard_id: string | number;
    }>(`SELECT namespace_id, workflow_id, run_id, history_shard_id FROM tasks
      WHERE task_token = $1 AND task_kind = 'nexus-handler-callback' AND state = 'leased' AND lease_until > $2`,
    [taskToken, completedAt]);
    const row = candidate.rows[0];
    if (!row) return false;
    const key = { namespaceId: row.namespace_id, workflowId: row.workflow_id, runId: row.run_id };
    if (Number(row.history_shard_id) !== workflowHistoryShardId(key.namespaceId, key.workflowId, this.host.historyShardCount)) {
      throw new Error(`Callback task is stored on the wrong History shard`);
    }
    return this.host.withOwnedWorkflowTransaction(key, async client => {
      const initial = await client.query<TaskRow>(`SELECT * FROM tasks
        WHERE task_token = $1 AND task_kind = 'nexus-handler-callback' AND state = 'leased' AND lease_until > $2`,
      [taskToken, completedAt]);
      const initialTask = initial.rows[0];
      if (!initialTask?.callback_delivery_id || !initialTask.callback_delivery_attempt) return false;
      await this.host.assertNamespaceCanProgress(client, initialTask.namespace_id);
      const candidate = await client.query<TaskRow>(`SELECT * FROM tasks
        WHERE task_token = $1 AND task_kind = 'nexus-handler-callback' AND state = 'leased'
          AND lease_until > $2 FOR UPDATE`, [taskToken, completedAt]);
      const candidateTask = candidate.rows[0];
      if (!candidateTask?.callback_delivery_id || !candidateTask.callback_delivery_attempt) return false;
      if (candidateTask.namespace_id !== initialTask.namespace_id ||
        candidateTask.workflow_id !== initialTask.workflow_id || candidateTask.run_id !== initialTask.run_id) return false;
      const deliveryResult = await client.query<{
        attempt: string | number; namespace_id: string; workflow_id: string; run_id: string;
      }>(`SELECT attempt, namespace_id, workflow_id, run_id FROM callback_deliveries
        WHERE id = $1 AND state = 'scheduled' AND lease_owner IS NULL FOR UPDATE`, [candidateTask.callback_delivery_id]);
      const delivery = deliveryResult.rows[0];
      if (!delivery || delivery.namespace_id !== candidateTask.namespace_id ||
        delivery.workflow_id !== candidateTask.workflow_id || delivery.run_id !== candidateTask.run_id) return false;
      const selected = await client.query<TaskRow>(`SELECT * FROM tasks WHERE id = $1 AND task_token = $2
        AND task_kind = 'nexus-handler-callback' AND state = 'leased' AND lease_until > $3 FOR UPDATE`,
      [candidateTask.id, taskToken, completedAt]);
      const task = selected.rows[0];
      if (!task?.callback_delivery_id || !task.callback_delivery_attempt ||
        Number(task.callback_delivery_attempt) !== Number(delivery.attempt) + 1) return false;
      const state: CallbackDeliveryRecord['state'] = outcome.success ? 'succeeded'
        : outcome.permanentFailure ? 'failed' : 'backing-off';
      const completed = await client.query<TaskRow>(`UPDATE tasks SET state = 'completed', lease_owner = NULL, lease_until = NULL
        WHERE id = $1 AND task_token = $2 AND state = 'leased' AND lease_until > $3 RETURNING *`,
      [task.id, taskToken, completedAt]);
      if (!completed.rows[0]) return false;
      const updated = await client.query(`UPDATE callback_deliveries SET state = $1, attempt = $2,
          last_attempt_complete_time = $3, last_attempt_failure_json = $4::jsonb, next_attempt_schedule_time = $5,
          blocked_reason = '' WHERE id = $6 AND state = 'scheduled' AND lease_owner IS NULL`, [
        state,
        task.callback_delivery_attempt,
        completedAt,
        outcome.failure ? JSON.stringify(outcome.failure) : null,
        state === 'backing-off' ? outcome.retryAt ?? completedAt : null,
        task.callback_delivery_id,
      ]);
      if (updated.rowCount !== 1) throw new Error('Callback delivery changed while completing its task');
      if (matchingKinds.has(task.task_kind as MatchingTaskKind)) {
        await this.host.writeMatchingTaskSnapshot(client, completed.rows[0]!, 'completed');
      }
      await this.host.queueWorkflowReplicationInsideTransaction(client, {
        namespaceId: task.namespace_id,
        workflowId: task.workflow_id,
        runId: task.run_id,
      });
      return true;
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
    this.host.assertStarted();
    const candidate = await this.host.pool.query<CallbackDeliveryRow>(
      'SELECT * FROM callback_deliveries WHERE id = $1 AND lease_owner = $2 AND lease_until > $3',
      [id, leaseOwner, completedAt]);
    const deliveryCandidate = candidate.rows[0];
    if (!deliveryCandidate) return false;
    const key = {
      namespaceId: deliveryCandidate.namespace_id,
      workflowId: deliveryCandidate.workflow_id,
      runId: deliveryCandidate.run_id,
    };
    return this.host.withOwnedWorkflowTransaction(key, async client => {
      const initial = await client.query<CallbackDeliveryRow>(`SELECT * FROM callback_deliveries
        WHERE id = $1 AND lease_owner = $2 AND lease_until > $3`, [id, leaseOwner, completedAt]);
      const initialDelivery = initial.rows[0];
      if (!initialDelivery) return false;
      await this.host.assertNamespaceCanProgress(client, initialDelivery.namespace_id);
      const candidate = await client.query<CallbackDeliveryRow>(`SELECT * FROM callback_deliveries
        WHERE id = $1 AND lease_owner = $2 AND lease_until > $3 FOR UPDATE`, [id, leaseOwner, completedAt]);
      const delivery = candidate.rows[0];
      if (!delivery || delivery.namespace_id !== initialDelivery.namespace_id ||
        delivery.workflow_id !== initialDelivery.workflow_id || delivery.run_id !== initialDelivery.run_id) return false;
      if (outcome.blockedReason) {
        const blocked = await client.query(`UPDATE callback_deliveries SET state = 'blocked',
            next_attempt_schedule_time = $1, lease_owner = NULL, lease_until = NULL, blocked_reason = $2
          WHERE id = $3 AND lease_owner = $4 AND lease_until > $5`,
        [outcome.retryAt ?? completedAt, outcome.blockedReason, id, leaseOwner, completedAt]);
        if (blocked.rowCount) await this.host.queueWorkflowReplicationInsideTransaction(client, {
          namespaceId: delivery.namespace_id,
          workflowId: delivery.workflow_id,
          runId: delivery.run_id,
        });
        return blocked.rowCount === 1;
      }
      const state: CallbackDeliveryRecord['state'] = outcome.success ? 'succeeded'
        : outcome.permanentFailure ? 'failed' : 'backing-off';
      const updated = await client.query(`UPDATE callback_deliveries SET state = $1, attempt = attempt + 1,
          last_attempt_complete_time = $2, last_attempt_failure_json = $3::jsonb, next_attempt_schedule_time = $4,
          lease_owner = NULL, lease_until = NULL, blocked_reason = ''
        WHERE id = $5 AND lease_owner = $6 AND lease_until > $7`, [
        state, completedAt, outcome.failure ? JSON.stringify(outcome.failure) : null,
        state === 'backing-off' ? outcome.retryAt ?? completedAt : null, id, leaseOwner, completedAt,
      ]);
      if (updated.rowCount) await this.host.queueWorkflowReplicationInsideTransaction(client, {
        namespaceId: delivery.namespace_id,
        workflowId: delivery.workflow_id,
        runId: delivery.run_id,
      });
      return updated.rowCount === 1;
    });
  }

  async registerCallbackDeliveriesFromEventInsideTransaction(
    client: PoolClient,
    key: WorkflowKey,
    eventData: Uint8Array,
    workflowType: string,
  ): Promise<void> {
    const event = decodeHistoryEvent(eventData);
    const started = eventAttributes(eventData, 'workflowExecutionStartedEventAttributes');
    const options = eventAttributes(eventData, 'workflowExecutionOptionsUpdatedEventAttributes');
    const admitted = eventAttributes(eventData, 'workflowExecutionUpdateAdmittedEventAttributes');
    const accepted = eventAttributes(eventData, 'workflowExecutionUpdateAcceptedEventAttributes');
    const updateRequest = (admitted?.request ?? accepted?.acceptedRequest) as Record<string, unknown> | undefined;
    const workflowTrigger: CallbackDeliveryRecord['trigger'] = workflowType === '__temporal_standalone_nexus_operation__'
      ? 'nexus-operation-completed'
      : workflowType === '__temporal_standalone_activity__' ? 'activity-closed' : 'workflow-closed';
    const eventTime = Number(event.eventTime?.seconds ?? 0) * 1000 + Number(event.eventTime?.nanos ?? 0) / 1_000_000;
    const eventId = Number(event.eventId ?? 0);
    const acceptedSequencingEventId = Number(accepted?.acceptedRequestSequencingEventId ?? 0);
    const registrationEventId = acceptedSequencingEventId > 0 ? acceptedSequencingEventId : eventId;
    let callbackIndex = 0;
    const register = async (value: unknown, trigger: CallbackDeliveryRecord['trigger'], updateId?: string): Promise<void> => {
      if (!Array.isArray(value) || trigger === 'workflow-update-completed' && !updateId) return;
      for (const callback of value as Array<Record<string, unknown>>) {
        await client.query(`INSERT INTO callback_deliveries(
          id, namespace_id, workflow_id, run_id, registration_event_id, callback_index, trigger_kind, update_id,
          callback_json, state, attempt, registration_time, last_attempt_complete_time,
          last_attempt_failure_json, next_attempt_schedule_time, blocked_reason, request_id,
          trigger_event_id, lease_owner, lease_until, created_at
        ) VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9::jsonb, 'standby', 0, $10, NULL, NULL, NULL, '',
          $11, NULL, NULL, NULL, $12) ON CONFLICT(namespace_id, workflow_id, run_id, registration_event_id, callback_index)
          DO NOTHING`, [
          randomUUID(), key.namespaceId, key.workflowId, key.runId, registrationEventId, callbackIndex++, trigger, updateId ?? null,
          JSON.stringify(callback), eventTime, randomUUID(), Date.now(),
        ]);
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
      await register(updateRequest.completionCallbacks, 'workflow-update-completed',
        String((updateRequest.meta as Record<string, unknown> | undefined)?.updateId ?? ''));
    }
  }

  async triggerCallbackDeliveriesFromEventInsideTransaction(
    client: PoolClient,
    key: WorkflowKey,
    workflowType: string,
    eventData: Uint8Array,
  ): Promise<void> {
    const event = decodeHistoryEvent(eventData);
    const eventTypes = temporal.api.enums.v1.EventType;
    if (event.eventType === eventTypes.EVENT_TYPE_WORKFLOW_EXECUTION_CONTINUED_AS_NEW) {
      await this.setWorkflowCallbacksToStandbyInsideTransaction(client, key);
      const eventId = Number(event.eventId ?? 0);
      const eventTime = Number(event.eventTime?.seconds ?? 0) * 1000 + Number(event.eventTime?.nanos ?? 0) / 1_000_000;
      await this.resolveWorkflowUpdateCallbackDeliveriesOnCloseInsideTransaction(client, key, eventId, eventTime);
      return;
    }
    if (historyEventRetrySuccessorRunId(eventData)) {
      await this.setWorkflowCallbacksToStandbyInsideTransaction(client, key);
      const eventId = Number(event.eventId ?? 0);
      const eventTime = Number(event.eventTime?.seconds ?? 0) * 1000 + Number(event.eventTime?.nanos ?? 0) / 1_000_000;
      await this.resolveWorkflowUpdateCallbackDeliveriesOnCloseInsideTransaction(client, key, eventId, eventTime);
      return;
    }
    let trigger: CallbackDeliveryRecord['trigger'] | undefined;
    if (event.eventType === eventTypes.EVENT_TYPE_WORKFLOW_EXECUTION_COMPLETED ||
      event.eventType === eventTypes.EVENT_TYPE_WORKFLOW_EXECUTION_FAILED ||
      event.eventType === eventTypes.EVENT_TYPE_WORKFLOW_EXECUTION_CANCELED ||
      event.eventType === eventTypes.EVENT_TYPE_WORKFLOW_EXECUTION_TERMINATED ||
      event.eventType === eventTypes.EVENT_TYPE_WORKFLOW_EXECUTION_TIMED_OUT) {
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
      const updateId = String(eventAttributes(eventData, 'workflowExecutionUpdateCompletedEventAttributes')?.meta?.updateId ?? '');
      if (updateId) {
        const eventId = Number(event.eventId ?? 0);
        const eventTime = Number(event.eventTime?.seconds ?? 0) * 1000 + Number(event.eventTime?.nanos ?? 0) / 1_000_000;
        await this.triggerWorkflowUpdateCallbackDeliveriesInsideTransaction(client, key, updateId, eventId, eventTime);
      }
      return;
    } else if (event.eventType === eventTypes.EVENT_TYPE_WORKFLOW_EXECUTION_UPDATE_REJECTED) {
      const updateId = String(eventAttributes(eventData, 'workflowExecutionUpdateRejectedEventAttributes')?.protocolInstanceId ?? '');
      if (updateId) await this.discardWorkflowUpdateCallbackDeliveriesInsideTransaction(client, key, updateId);
      return;
    }
    if (!trigger) return;
    const eventId = Number(event.eventId ?? 0);
    const eventTime = Number(event.eventTime?.seconds ?? 0) * 1000 + Number(event.eventTime?.nanos ?? 0) / 1_000_000;
    await client.query(`UPDATE callback_deliveries SET state = 'scheduled', trigger_event_id = $1,
        next_attempt_schedule_time = $2, lease_owner = NULL, lease_until = NULL
      WHERE namespace_id = $3 AND workflow_id = $4 AND run_id = $5 AND trigger_kind = $6 AND state = 'standby'`,
    [eventId, eventTime, key.namespaceId, key.workflowId, key.runId, trigger]);
    if (trigger === 'workflow-closed') {
      await this.resolveWorkflowUpdateCallbackDeliveriesOnCloseInsideTransaction(client, key, eventId, eventTime);
    }
  }

  private async triggerWorkflowUpdateCallbackDeliveriesInsideTransaction(
    client: PoolClient,
    key: WorkflowKey,
    updateId: string,
    eventId: number,
    eventTime: number,
  ): Promise<void> {
    await client.query(`UPDATE callback_deliveries SET state = 'scheduled', trigger_event_id = $1,
        next_attempt_schedule_time = $2, lease_owner = NULL, lease_until = NULL
      WHERE namespace_id = $3 AND workflow_id = $4 AND run_id = $5
        AND trigger_kind = 'workflow-update-completed' AND update_id = $6 AND state = 'standby'`,
    [eventId, eventTime, key.namespaceId, key.workflowId, key.runId, updateId]);
  }

  private async discardWorkflowUpdateCallbackDeliveriesInsideTransaction(
    client: PoolClient,
    key: WorkflowKey,
    updateId: string,
  ): Promise<void> {
    await client.query(`DELETE FROM callback_deliveries WHERE namespace_id = $1 AND workflow_id = $2 AND run_id = $3
      AND trigger_kind = 'workflow-update-completed' AND update_id = $4 AND state = 'standby'`,
    [key.namespaceId, key.workflowId, key.runId, updateId]);
  }

  async resolveWorkflowUpdateCallbackDeliveriesOnCloseInsideTransaction(
    client: PoolClient,
    key: WorkflowKey,
    eventId: number,
    eventTime: number,
  ): Promise<void> {
    const pending = await client.query<{ update_id: string }>(`SELECT DISTINCT update_id FROM callback_deliveries
      WHERE namespace_id = $1 AND workflow_id = $2 AND run_id = $3
        AND trigger_kind = 'workflow-update-completed' AND state = 'standby' AND update_id IS NOT NULL`,
    [key.namespaceId, key.workflowId, key.runId]);
    if (pending.rows.length === 0) return;
    const history = await client.query<{ event_data: Buffer }>(`SELECT event_data FROM workflow_events
      WHERE namespace_id = $1 AND workflow_id = $2 AND run_id = $3 ORDER BY event_id`,
    [key.namespaceId, key.workflowId, key.runId]);
    const accepted = new Set<string>();
    for (const { event_data: eventData } of history.rows) {
      if (historyEventType(eventData) !==
        temporal.api.enums.v1.EventType.EVENT_TYPE_WORKFLOW_EXECUTION_UPDATE_ACCEPTED) continue;
      const updateId = String(eventAttributes(eventData, 'workflowExecutionUpdateAcceptedEventAttributes')?.protocolInstanceId ?? '');
      if (updateId) accepted.add(updateId);
    }
    for (const { update_id: updateId } of pending.rows) {
      if (accepted.has(updateId)) {
        await this.triggerWorkflowUpdateCallbackDeliveriesInsideTransaction(client, key, updateId, eventId, eventTime);
      } else {
        await this.discardWorkflowUpdateCallbackDeliveriesInsideTransaction(client, key, updateId);
      }
    }
  }

  async carryWorkflowCallbacksInsideTransaction(
    client: PoolClient,
    from: WorkflowKey,
    to: WorkflowKey,
  ): Promise<void> {
    const callbacks = await client.query<{
      callback_json: unknown; registration_event_id: string | number; callback_index: string | number;
      registration_time: string | number; request_id: string;
    }>(`SELECT callback_json, registration_event_id, callback_index, registration_time, request_id
      FROM callback_deliveries WHERE namespace_id = $1 AND workflow_id = $2 AND run_id = $3
        AND trigger_kind = 'workflow-closed' AND state = 'standby'
      ORDER BY registration_event_id, callback_index`, [from.namespaceId, from.workflowId, from.runId]);
    for (const callback of callbacks.rows) {
      await client.query(`INSERT INTO callback_deliveries(
          id, namespace_id, workflow_id, run_id, registration_event_id, callback_index, trigger_kind,
          callback_json, state, attempt, registration_time, last_attempt_complete_time,
          last_attempt_failure_json, next_attempt_schedule_time, blocked_reason, request_id,
          trigger_event_id, lease_owner, lease_until, created_at
        ) VALUES ($1, $2, $3, $4, $5, $6, 'workflow-closed', $7::jsonb, 'standby', 0, $8,
          NULL, NULL, NULL, '', $9, NULL, NULL, NULL, $10)
        ON CONFLICT(namespace_id, workflow_id, run_id, registration_event_id, callback_index) DO NOTHING`, [
        randomUUID(), to.namespaceId, to.workflowId, to.runId, callback.registration_event_id, callback.callback_index,
        JSON.stringify(jsonValue(callback.callback_json as string | Record<string, unknown>)),
        callback.registration_time, callback.request_id, Date.now(),
      ]);
    }
  }

  private async setWorkflowCallbacksToStandbyInsideTransaction(client: PoolClient, key: WorkflowKey): Promise<void> {
    await client.query(`UPDATE callback_deliveries SET state = 'standby', trigger_event_id = NULL,
        next_attempt_schedule_time = NULL, lease_owner = NULL, lease_until = NULL
      WHERE namespace_id = $1 AND workflow_id = $2 AND run_id = $3 AND trigger_kind = 'workflow-closed'
        AND state IN ('standby', 'scheduled', 'backing-off')`,
    [key.namespaceId, key.workflowId, key.runId]);
  }
}
