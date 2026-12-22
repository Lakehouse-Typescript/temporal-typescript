/**
 * Completion callbacks: callback delivery records, their leasing and completion, the handler tasks
 * that deliver them, and the history-driven registration, triggering and carry-over of callbacks.
 *
 * Invariants: leasing, scheduling and finishing run in a transaction; the latter two check
 * assertNamespaceCanProgress inside it. The *InsideTransaction methods are called from history
 * appends, workflow close and reset or continue-as-new, inside the caller's transaction, so
 * callback state commits with the events that cause it.
 */
import { randomUUID } from 'node:crypto';
import { decodeHistoryEvent, eventAttributes, historyEventType, type HistoryEventDecoder } from '../history/events.js';
import { temporal } from '../temporal-proto.js';
import type { CallbackDeliveryRecord, NewTask, WorkflowKey, TaskStatus } from '../domain.js';
import type { TaskRow } from './sqlite-store-rows.js';
import type { SQLiteEventStoreHost } from './sqlite-store-host.js';

export interface CallbackDeliveryRow {
  id: string;
  namespace_id: string;
  workflow_id: string;
  run_id: string;
  registration_event_id: number;
  callback_index: number;
  trigger_kind: CallbackDeliveryRecord['trigger'];
  update_id: string | null;
  callback_json: string;
  state: CallbackDeliveryRecord['state'];
  attempt: number;
  registration_time: number;
  last_attempt_complete_time: number | null;
  last_attempt_failure_json: string | null;
  next_attempt_schedule_time: number | null;
  blocked_reason: string;
  request_id: string;
  trigger_event_id: number | null;
  lease_owner: string | null;
  lease_until: number | null;
}

export const callbackDeliveryRecord = (row: CallbackDeliveryRow): CallbackDeliveryRecord => ({
  id: row.id,
  namespaceId: row.namespace_id,
  workflowId: row.workflow_id,
  runId: row.run_id,
  registrationEventId: row.registration_event_id,
  callbackIndex: row.callback_index,
  trigger: row.trigger_kind,
  ...(row.update_id === null ? {} : { updateId: row.update_id }),
  callback: JSON.parse(row.callback_json) as Record<string, unknown>,
  state: row.state,
  attempt: row.attempt,
  registrationTime: row.registration_time,
  ...(row.last_attempt_complete_time === null ? {} : { lastAttemptCompleteTime: row.last_attempt_complete_time }),
  ...(row.last_attempt_failure_json === null ? {} : {
    lastAttemptFailure: JSON.parse(row.last_attempt_failure_json) as Record<string, unknown>,
  }),
  ...(row.next_attempt_schedule_time === null ? {} : { nextAttemptScheduleTime: row.next_attempt_schedule_time }),
  blockedReason: row.blocked_reason,
  requestId: row.request_id,
  ...(row.trigger_event_id === null ? {} : { triggerEventId: row.trigger_event_id }),
  ...(row.lease_owner === null ? {} : { leaseOwner: row.lease_owner }),
  ...(row.lease_until === null ? {} : { leaseUntil: row.lease_until }),
});

/** Members of the owning store that this component reads; see SQLiteEventStoreHost. */
export type SQLiteCallbackDeliveryStoreHost = Pick<SQLiteEventStoreHost,
  'db' | 'localClusterName' | 'queueWorkflowReplicationInsideTransaction' | 'assertNamespaceCanProgress'
  | 'insertTask'
>;

export class SQLiteCallbackDeliveryStore {
  constructor(private readonly host: SQLiteCallbackDeliveryStoreHost) {}

  listCallbackDeliveries(key: WorkflowKey, trigger?: CallbackDeliveryRecord['trigger']): CallbackDeliveryRecord[] {
    const rows = this.host.db.prepare(`SELECT * FROM callback_deliveries
      WHERE namespace_id = ? AND workflow_id = ? AND run_id = ?
        AND (? IS NULL OR trigger_kind = ?)
      ORDER BY registration_event_id, callback_index, created_at`)
      .all(key.namespaceId, key.workflowId, key.runId, trigger ?? null, trigger ?? null) as CallbackDeliveryRow[];
    return rows.map(callbackDeliveryRecord);
  }

  discardWorkflowUpdateCallbackDeliveries(key: WorkflowKey, updateId: string): void {
    this.discardWorkflowUpdateCallbackDeliveriesInsideTransaction(key, updateId);
  }

  getCallbackDelivery(id: string): CallbackDeliveryRecord | undefined {
    const row = this.host.db.prepare('SELECT * FROM callback_deliveries WHERE id = ?').get(id) as CallbackDeliveryRow | undefined;
    return row ? callbackDeliveryRecord(row) : undefined;
  }

  leaseCallbackDelivery(namespaceId: string, now: number, leaseMs: number): CallbackDeliveryRecord | undefined {
    const transaction = this.host.db.transaction(() => {
      const candidate = this.host.db.prepare(`SELECT * FROM callback_deliveries
        WHERE namespace_id = ? AND state IN ('scheduled', 'backing-off', 'blocked')
          AND COALESCE(next_attempt_schedule_time, 0) <= ?
          AND (lease_until IS NULL OR lease_until <= ?)
          AND EXISTS (SELECT 1 FROM namespaces WHERE namespaces.id = callback_deliveries.namespace_id
            AND namespaces.state IN (1, 2) AND namespaces.active_cluster_name = ?)
          AND NOT EXISTS (SELECT 1 FROM tasks
            WHERE tasks.callback_delivery_id = callback_deliveries.id
              AND tasks.callback_delivery_attempt = callback_deliveries.attempt + 1
              AND tasks.state IN ('queued', 'leased'))
        ORDER BY COALESCE(next_attempt_schedule_time, 0), created_at, id LIMIT 1`)
        .get(namespaceId, now, now, this.host.localClusterName) as CallbackDeliveryRow | undefined;
      if (!candidate) return undefined;
      const owner = randomUUID();
      const claimed = this.host.db.prepare(`UPDATE callback_deliveries
        SET state = 'scheduled', lease_owner = ?, lease_until = ?, blocked_reason = ''
        WHERE id = ? AND (lease_until IS NULL OR lease_until <= ?)
          AND state IN ('scheduled', 'backing-off', 'blocked')`)
        .run(owner, now + leaseMs, candidate.id, now);
      if (claimed.changes === 0) return undefined;
      const row = this.host.db.prepare('SELECT * FROM callback_deliveries WHERE id = ?').get(candidate.id) as CallbackDeliveryRow;
      return callbackDeliveryRecord(row);
    });
    return transaction();
  }

  scheduleCallbackHandlerTask(deliveryId: string, leaseOwner: string, task: NewTask): boolean {
    return this.host.db.transaction(() => {
      this.host.assertNamespaceCanProgress(task.namespaceId);
      const delivery = this.host.db.prepare(`SELECT attempt FROM callback_deliveries
        WHERE id = ? AND state = 'scheduled' AND lease_owner = ?`)
        .get(deliveryId, leaseOwner) as { attempt: number } | undefined;
      if (!delivery) return false;
      const callbackAttempt = delivery.attempt + 1;
      const taskData: NewTask = {
        ...task,
        kind: 'nexus-handler-callback',
        callbackDeliveryId: deliveryId,
        callbackDeliveryAttempt: callbackAttempt,
      };
      const existingTask = this.host.db.prepare(`SELECT state FROM tasks
        WHERE callback_delivery_id = ? AND callback_delivery_attempt = ?`)
        .get(deliveryId, callbackAttempt) as { state: TaskStatus } | undefined;
      if (existingTask?.state === 'completed') {
        this.host.db.prepare(`UPDATE callback_deliveries SET state = 'failed', attempt = ?,
          last_attempt_complete_time = ?,
          last_attempt_failure_json = ?, lease_owner = NULL, lease_until = NULL,
          next_attempt_schedule_time = NULL, blocked_reason = ''
          WHERE id = ? AND lease_owner = ?`)
          .run(callbackAttempt, Date.now(), JSON.stringify({
            message: 'Callback task attempt was already completed',
            source: 'typescript',
            applicationFailureInfo: { type: 'CallbackDeliveryFailure' },
          }), deliveryId, leaseOwner);
        this.host.queueWorkflowReplicationInsideTransaction({
          namespaceId: task.namespaceId,
          workflowId: task.workflowId,
          runId: task.runId,
        });
        return false;
      }
      if (!existingTask) this.host.insertTask(taskData);
      const released = this.host.db.prepare(`UPDATE callback_deliveries SET lease_owner = NULL, lease_until = NULL,
        next_attempt_schedule_time = NULL WHERE id = ? AND state = 'scheduled' AND lease_owner = ?`)
        .run(deliveryId, leaseOwner);
      if (released.changes === 0) return false;
      this.host.queueWorkflowReplicationInsideTransaction({
        namespaceId: task.namespaceId,
        workflowId: task.workflowId,
        runId: task.runId,
      });
      return true;
    })();
  }

  finishCallbackHandlerTask(
    taskToken: string,
    completedAt: number,
    outcome: { success: boolean; permanentFailure?: boolean; retryAt?: number; failure?: Record<string, unknown> },
  ): boolean {
    return this.host.db.transaction(() => {
      const task = this.host.db.prepare(`SELECT * FROM tasks
        WHERE task_token = ? AND task_kind = 'nexus-handler-callback' AND state = 'leased' AND lease_until > ?`)
        .get(taskToken, completedAt) as TaskRow | undefined;
      if (!task?.callback_delivery_id || !task.callback_delivery_attempt) return false;
      this.host.assertNamespaceCanProgress(task.namespace_id);
      const delivery = this.host.db.prepare(`SELECT attempt FROM callback_deliveries
        WHERE id = ? AND state = 'scheduled' AND lease_owner IS NULL`)
        .get(task.callback_delivery_id) as { attempt: number } | undefined;
      if (!delivery || task.callback_delivery_attempt !== delivery.attempt + 1) return false;
      const state: CallbackDeliveryRecord['state'] = outcome.success ? 'succeeded'
        : outcome.permanentFailure ? 'failed' : 'backing-off';
      const completedTask = this.host.db.prepare(`UPDATE tasks SET state = 'completed',
        lease_owner = NULL, lease_until = NULL
        WHERE id = ? AND task_token = ? AND state = 'leased' AND lease_until > ?`)
        .run(task.id, taskToken, completedAt);
      if (completedTask.changes === 0) return false;
      const updatedDelivery = this.host.db.prepare(`UPDATE callback_deliveries SET state = ?, attempt = ?,
        last_attempt_complete_time = ?, last_attempt_failure_json = ?, next_attempt_schedule_time = ?,
        blocked_reason = '' WHERE id = ? AND state = 'scheduled' AND lease_owner IS NULL`)
        .run(state, task.callback_delivery_attempt, completedAt,
          outcome.failure ? JSON.stringify(outcome.failure) : null,
          state === 'backing-off' ? outcome.retryAt ?? completedAt : null,
          task.callback_delivery_id);
      if (updatedDelivery.changes === 0) throw new Error('NexusHandler callback delivery changed while completing its task');
      this.host.queueWorkflowReplicationInsideTransaction({
        namespaceId: task.namespace_id,
        workflowId: task.workflow_id,
        runId: task.run_id,
      });
      return true;
    })();
  }

  finishCallbackDelivery(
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
  ): boolean {
    return this.host.db.transaction(() => {
      const delivery = this.host.db.prepare(`SELECT namespace_id, workflow_id, run_id FROM callback_deliveries
        WHERE id = ? AND lease_owner = ? AND lease_until > ?`).get(id, leaseOwner, completedAt) as {
          namespace_id: string;
          workflow_id: string;
          run_id: string;
        } | undefined;
      if (!delivery) return false;
      this.host.assertNamespaceCanProgress(delivery.namespace_id);
      if (outcome.blockedReason) {
        const blocked = this.host.db.prepare(`UPDATE callback_deliveries SET state = 'blocked',
          next_attempt_schedule_time = ?, lease_owner = NULL, lease_until = NULL, blocked_reason = ?
          WHERE id = ? AND lease_owner = ? AND lease_until > ?`)
          .run(outcome.retryAt ?? completedAt, outcome.blockedReason, id, leaseOwner, completedAt);
        if (blocked.changes === 0) return false;
        this.host.queueWorkflowReplicationInsideTransaction({
          namespaceId: delivery.namespace_id,
          workflowId: delivery.workflow_id,
          runId: delivery.run_id,
        });
        return true;
      }
      const state: CallbackDeliveryRecord['state'] = outcome.success ? 'succeeded'
        : outcome.permanentFailure ? 'failed' : 'backing-off';
      const result = this.host.db.prepare(`UPDATE callback_deliveries SET state = ?, attempt = attempt + 1,
        last_attempt_complete_time = ?, last_attempt_failure_json = ?, next_attempt_schedule_time = ?,
        lease_owner = NULL, lease_until = NULL, blocked_reason = ''
        WHERE id = ? AND lease_owner = ? AND lease_until > ?`)
        .run(state, completedAt, outcome.failure ? JSON.stringify(outcome.failure) : null,
          state === 'backing-off' ? outcome.retryAt ?? completedAt : null, id, leaseOwner, completedAt);
      if (result.changes === 0) return false;
      this.host.queueWorkflowReplicationInsideTransaction({
        namespaceId: delivery.namespace_id,
        workflowId: delivery.workflow_id,
        runId: delivery.run_id,
      });
      return true;
    })();
  }

  registerCallbackDeliveriesFromEventInsideTransaction(
    key: WorkflowKey,
    eventData: Uint8Array,
    workflowType: string,
    decodeEvent: HistoryEventDecoder = decodeHistoryEvent,
  ): void {
    const event = decodeEvent(eventData);
    const started = event.workflowExecutionStartedEventAttributes;
    const options = event.workflowExecutionOptionsUpdatedEventAttributes;
    const admitted = event.workflowExecutionUpdateAdmittedEventAttributes;
    const accepted = event.workflowExecutionUpdateAcceptedEventAttributes;
    if (!started && !options && !admitted && !accepted) return;
    const updateRequest = (admitted?.request ?? accepted?.acceptedRequest) as Record<string, unknown> | undefined;
    const workflowTrigger: CallbackDeliveryRecord['trigger'] = workflowType === '__temporal_standalone_nexus_operation__'
      ? 'nexus-operation-completed'
      : workflowType === '__temporal_standalone_activity__' ? 'activity-closed' : 'workflow-closed';
    const eventTime = Number(event.eventTime?.seconds ?? 0) * 1000 + Number(event.eventTime?.nanos ?? 0) / 1_000_000;
    const eventId = Number(event.eventId ?? 0);
    const acceptedSequencingEventId = Number(accepted?.acceptedRequestSequencingEventId ?? 0);
    const registrationEventId = acceptedSequencingEventId > 0 ? acceptedSequencingEventId : eventId;
    let callbackIndex = 0;
    const register = (value: unknown, trigger: CallbackDeliveryRecord['trigger'], updateId?: string): void => {
      if (!Array.isArray(value) || value.length === 0 || trigger === 'workflow-update-completed' && !updateId) return;
      const insert = this.host.db.prepare(`INSERT OR IGNORE INTO callback_deliveries(
        id, namespace_id, workflow_id, run_id, registration_event_id, callback_index, trigger_kind, update_id,
        callback_json, state, attempt, registration_time, last_attempt_complete_time,
        last_attempt_failure_json, next_attempt_schedule_time, blocked_reason, request_id,
        trigger_event_id, lease_owner, lease_until, created_at
      ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, 'standby', 0, ?, NULL, NULL, NULL, '', ?, NULL, NULL, NULL, ?)`);
      for (const callback of value as Array<Record<string, unknown>>) {
        insert.run(
          randomUUID(), key.namespaceId, key.workflowId, key.runId, registrationEventId, callbackIndex++, trigger, updateId ?? null,
          JSON.stringify(callback), eventTime, randomUUID(), Date.now(),
        );
      }
    };
    if (started) register(started.completionCallbacks, workflowTrigger);
    if (options) {
      register(options.attachedCompletionCallbacks, workflowTrigger);
      const updateOptions = options.workflowUpdateOptions as Array<Record<string, unknown>> | undefined;
      for (const updateOption of updateOptions ?? []) {
        const updateId = String(updateOption.updateId ?? '');
        register(updateOption.attachedCompletionCallbacks, 'workflow-update-completed', updateId);
      }
    }
    if (updateRequest) {
      const updateId = String((updateRequest.meta as Record<string, unknown> | undefined)?.updateId ?? '');
      register(updateRequest.completionCallbacks, 'workflow-update-completed', updateId);
    }
  }

  triggerCallbackDeliveriesInsideTransaction(
    key: WorkflowKey,
    trigger: CallbackDeliveryRecord['trigger'],
    eventId: number,
    eventTime: number,
  ): void {
    this.host.db.prepare(`UPDATE callback_deliveries SET state = 'scheduled', trigger_event_id = ?,
      next_attempt_schedule_time = ?, lease_owner = NULL, lease_until = NULL
      WHERE namespace_id = ? AND workflow_id = ? AND run_id = ?
        AND trigger_kind = ? AND state = 'standby'`)
      .run(eventId, eventTime, key.namespaceId, key.workflowId, key.runId, trigger);
  }

  triggerWorkflowUpdateCallbackDeliveriesInsideTransaction(
    key: WorkflowKey,
    updateId: string,
    eventId: number,
    eventTime: number,
  ): void {
    this.host.db.prepare(`UPDATE callback_deliveries SET state = 'scheduled', trigger_event_id = ?,
      next_attempt_schedule_time = ?, lease_owner = NULL, lease_until = NULL
      WHERE namespace_id = ? AND workflow_id = ? AND run_id = ?
        AND trigger_kind = 'workflow-update-completed' AND update_id = ? AND state = 'standby'`)
      .run(eventId, eventTime, key.namespaceId, key.workflowId, key.runId, updateId);
  }

  discardWorkflowUpdateCallbackDeliveriesInsideTransaction(key: WorkflowKey, updateId: string): void {
    this.host.db.prepare(`DELETE FROM callback_deliveries WHERE namespace_id = ? AND workflow_id = ? AND run_id = ?
      AND trigger_kind = 'workflow-update-completed' AND update_id = ? AND state = 'standby'`)
      .run(key.namespaceId, key.workflowId, key.runId, updateId);
  }

  resolveWorkflowUpdateCallbackDeliveriesOnCloseInsideTransaction(
    key: WorkflowKey,
    eventId: number,
    eventTime: number,
  ): void {
    const pending = this.host.db.prepare(`SELECT DISTINCT update_id FROM callback_deliveries
      WHERE namespace_id = ? AND workflow_id = ? AND run_id = ?
        AND trigger_kind = 'workflow-update-completed' AND state = 'standby' AND update_id IS NOT NULL`)
      .all(key.namespaceId, key.workflowId, key.runId) as Array<{ update_id: string }>;
    if (pending.length === 0) return;
    const accepted = new Set<string>();
    const history = this.host.db.prepare(`SELECT event_data FROM workflow_events
      WHERE namespace_id = ? AND workflow_id = ? AND run_id = ? ORDER BY event_id`)
      .all(key.namespaceId, key.workflowId, key.runId) as Array<{ event_data: Buffer }>;
    for (const { event_data: eventData } of history) {
      if (historyEventType(eventData) !==
        temporal.api.enums.v1.EventType.EVENT_TYPE_WORKFLOW_EXECUTION_UPDATE_ACCEPTED) continue;
      const updateId = String(eventAttributes(eventData, 'workflowExecutionUpdateAcceptedEventAttributes')?.protocolInstanceId ?? '');
      if (updateId) accepted.add(updateId);
    }
    for (const { update_id: updateId } of pending) {
      if (accepted.has(updateId)) {
        this.triggerWorkflowUpdateCallbackDeliveriesInsideTransaction(key, updateId, eventId, eventTime);
      } else {
        this.discardWorkflowUpdateCallbackDeliveriesInsideTransaction(key, updateId);
      }
    }
  }

  setWorkflowCallbacksToStandbyInsideTransaction(key: WorkflowKey): void {
    this.host.db.prepare(`UPDATE callback_deliveries SET state = 'standby', trigger_event_id = NULL,
      next_attempt_schedule_time = NULL, lease_owner = NULL, lease_until = NULL
      WHERE namespace_id = ? AND workflow_id = ? AND run_id = ?
        AND trigger_kind = 'workflow-closed' AND state IN ('standby', 'scheduled', 'backing-off')`)
      .run(key.namespaceId, key.workflowId, key.runId);
  }

  carryWorkflowCallbacksInsideTransaction(from: WorkflowKey, to: WorkflowKey): void {
    const callbacks = this.host.db.prepare(`SELECT callback_json, registration_event_id, callback_index,
      registration_time, request_id FROM callback_deliveries
      WHERE namespace_id = ? AND workflow_id = ? AND run_id = ? AND trigger_kind = 'workflow-closed'
        AND state = 'standby'
      ORDER BY registration_event_id, callback_index`)
      .all(from.namespaceId, from.workflowId, from.runId) as Array<{
        callback_json: string;
        registration_event_id: number;
        callback_index: number;
        registration_time: number;
        request_id: string;
      }>;
    if (callbacks.length === 0) return;
    const insert = this.host.db.prepare(`INSERT OR IGNORE INTO callback_deliveries(
      id, namespace_id, workflow_id, run_id, registration_event_id, callback_index, trigger_kind,
      callback_json, state, attempt, registration_time, last_attempt_complete_time,
      last_attempt_failure_json, next_attempt_schedule_time, blocked_reason, request_id,
      trigger_event_id, lease_owner, lease_until, created_at
    ) VALUES (?, ?, ?, ?, ?, ?, 'workflow-closed', ?, 'standby', 0, ?, NULL, NULL, NULL, '', ?, NULL, NULL, NULL, ?)`);
    for (const callback of callbacks) insert.run(
      randomUUID(), to.namespaceId, to.workflowId, to.runId,
      callback.registration_event_id, callback.callback_index, callback.callback_json,
      callback.registration_time, callback.request_id, Date.now(),
    );
  }
}
