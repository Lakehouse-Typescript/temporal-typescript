/**
 * Activity state stored beside the workflow: heartbeats, pause state, execution state, execution
 * and scheduled-activity options, execution request records, and updates to an activity task that
 * is still queued.
 *
 * Invariants: every mutation runs in a transaction after assertNamespaceCanProgress for the
 * activity's workflow. Methods named *InsideTransaction never open a transaction of their own; they
 * run inside the caller's transaction.
 */
import { deferredActivityTimeoutAt } from '../domain.js';
import type { NewTask, WorkflowKey, ActivityPauseRecord, ActivityExecutionStateRecord } from '../domain.js';
import type { ActivityHeartbeatRecord } from './store.js';
import type { TaskRow } from './sqlite-store-rows.js';
import type { SQLiteEventStoreHost } from './sqlite-store-host.js';

/** Members of the owning store that this component reads; see SQLiteEventStoreHost. */
export type SQLiteActivityStateStoreHost = Pick<SQLiteEventStoreHost,
  'eventStore' | 'db' | 'queueWorkflowReplicationInsideTransaction' | 'assertNamespaceCanProgress' | 'insertTask'
  | 'taskSchedulingMetadata'
>;

export class SQLiteActivityStateStore {
  constructor(private readonly host: SQLiteActivityStateStoreHost) {}

  recordActivityHeartbeat(
    taskToken: string,
    key: WorkflowKey,
    scheduledEventId: number,
    details: Uint8Array,
    leaseMs: number,
    countHeartbeat = true,
  ): boolean {
    const now = Date.now();
    const transaction = this.host.db.transaction(() => {
      this.host.assertNamespaceCanProgress(key.namespaceId);
      const task = this.host.db.prepare(`
        SELECT id FROM tasks
        WHERE task_token = ? AND state = 'leased' AND task_kind = 'activity'
          AND namespace_id = ? AND workflow_id = ? AND run_id = ? AND scheduled_event_id = ?
          AND EXISTS (SELECT 1 FROM namespaces WHERE namespaces.id = tasks.namespace_id AND namespaces.state IN (1, 2))
      `).get(taskToken, key.namespaceId, key.workflowId, key.runId, scheduledEventId) as { id: string } | undefined;
      if (!task) return false;
      this.host.db.prepare(`
        INSERT INTO activity_heartbeats(namespace_id, workflow_id, run_id, scheduled_event_id, details, updated_at, heartbeat_count)
        VALUES (?, ?, ?, ?, ?, ?, ?)
        ON CONFLICT(namespace_id, workflow_id, run_id, scheduled_event_id)
        DO UPDATE SET details = excluded.details, updated_at = excluded.updated_at,
          heartbeat_count = activity_heartbeats.heartbeat_count + ?
      `).run(key.namespaceId, key.workflowId, key.runId, scheduledEventId, Buffer.from(details), now, countHeartbeat ? 1 : 0, countHeartbeat ? 1 : 0);
      if (leaseMs > 0) {
        this.host.db.prepare('UPDATE tasks SET lease_until = ? WHERE id = ? AND state = \'leased\'').run(now + leaseMs, task.id);
      }
      this.host.db.prepare(`UPDATE workflow_executions
        SET state_transition_count = state_transition_count + 1
        WHERE namespace_id = ? AND workflow_id = ? AND run_id = ? AND state_transition_count IS NOT NULL`)
        .run(key.namespaceId, key.workflowId, key.runId);
      this.host.queueWorkflowReplicationInsideTransaction(key);
      return true;
    });
    const accepted = transaction();
    if (accepted) this.notifyWorkflowStateChange(key);
    return accepted;
  }

  getActivityHeartbeat(key: WorkflowKey, scheduledEventId: number): ActivityHeartbeatRecord | undefined {
    const row = this.host.db.prepare(`
      SELECT details, updated_at, heartbeat_count FROM activity_heartbeats
      WHERE namespace_id = ? AND workflow_id = ? AND run_id = ? AND scheduled_event_id = ?
    `).get(key.namespaceId, key.workflowId, key.runId, scheduledEventId) as { details: Buffer; updated_at: number; heartbeat_count: number } | undefined;
    return row ? { details: new Uint8Array(row.details), updatedAt: row.updated_at, count: row.heartbeat_count } : undefined;
  }

  clearActivityHeartbeat(key: WorkflowKey, scheduledEventId: number): void {
    this.host.db.transaction(() => {
      this.host.assertNamespaceCanProgress(key.namespaceId);
      const deleted = this.host.db.prepare(`DELETE FROM activity_heartbeats
        WHERE namespace_id = ? AND workflow_id = ? AND run_id = ? AND scheduled_event_id = ?`)
        .run(key.namespaceId, key.workflowId, key.runId, scheduledEventId);
      if (deleted.changes) this.host.db.prepare(`UPDATE workflow_executions
        SET state_transition_count = state_transition_count + 1
        WHERE namespace_id = ? AND workflow_id = ? AND run_id = ? AND state_transition_count IS NOT NULL`)
        .run(key.namespaceId, key.workflowId, key.runId);
      this.host.queueWorkflowReplicationInsideTransaction(key);
    })();
    this.notifyWorkflowStateChange(key);
  }

  copyActivityHeartbeat(key: WorkflowKey, fromScheduledEventId: number, toScheduledEventId: number, preserve: boolean): void {
    this.host.db.transaction(() => {
      this.host.assertNamespaceCanProgress(key.namespaceId);
      if (!preserve) {
        const deleted = this.host.db.prepare(`DELETE FROM activity_heartbeats WHERE namespace_id = ? AND workflow_id = ? AND run_id = ? AND scheduled_event_id = ?`)
          .run(key.namespaceId, key.workflowId, key.runId, toScheduledEventId);
        if (deleted.changes) this.host.db.prepare(`UPDATE workflow_executions
          SET state_transition_count = state_transition_count + 1
          WHERE namespace_id = ? AND workflow_id = ? AND run_id = ? AND state_transition_count IS NOT NULL`)
          .run(key.namespaceId, key.workflowId, key.runId);
        this.host.queueWorkflowReplicationInsideTransaction(key);
        return;
      }
      const copied = this.host.db.prepare(`INSERT INTO activity_heartbeats(namespace_id, workflow_id, run_id, scheduled_event_id, details, updated_at, heartbeat_count)
        SELECT namespace_id, workflow_id, run_id, ?, details, updated_at, heartbeat_count FROM activity_heartbeats
        WHERE namespace_id = ? AND workflow_id = ? AND run_id = ? AND scheduled_event_id = ?
        ON CONFLICT(namespace_id, workflow_id, run_id, scheduled_event_id)
        DO UPDATE SET details = excluded.details, updated_at = excluded.updated_at, heartbeat_count = excluded.heartbeat_count`)
        .run(toScheduledEventId, key.namespaceId, key.workflowId, key.runId, fromScheduledEventId);
      if (copied.changes) this.host.db.prepare(`UPDATE workflow_executions
        SET state_transition_count = state_transition_count + 1
        WHERE namespace_id = ? AND workflow_id = ? AND run_id = ? AND state_transition_count IS NOT NULL`)
        .run(key.namespaceId, key.workflowId, key.runId);
      this.host.queueWorkflowReplicationInsideTransaction(key);
    })();
    this.notifyWorkflowStateChange(key);
  }

  getActivityExecutionOptions(key: WorkflowKey): Uint8Array | undefined {
    const row = this.host.db.prepare(`SELECT options_data FROM activity_execution_options
      WHERE namespace_id = ? AND workflow_id = ? AND run_id = ?`)
      .get(key.namespaceId, key.workflowId, key.runId) as { options_data: Buffer } | undefined;
    return row ? new Uint8Array(row.options_data) : undefined;
  }

  setActivityExecutionOptions(key: WorkflowKey, optionsData: Uint8Array): void {
    this.host.db.transaction(() => {
      this.host.assertNamespaceCanProgress(key.namespaceId);
      this.host.db.prepare(`INSERT INTO activity_execution_options(namespace_id, workflow_id, run_id, options_data, updated_at)
        VALUES (?, ?, ?, ?, ?) ON CONFLICT(namespace_id, workflow_id, run_id)
        DO UPDATE SET options_data = excluded.options_data, updated_at = excluded.updated_at`)
        .run(key.namespaceId, key.workflowId, key.runId, Buffer.from(optionsData), Date.now());
      this.host.db.prepare(`UPDATE workflow_executions SET state_transition_count = state_transition_count + 1
        WHERE namespace_id = ? AND workflow_id = ? AND run_id = ? AND state_transition_count IS NOT NULL`)
        .run(key.namespaceId, key.workflowId, key.runId);
      this.host.queueWorkflowReplicationInsideTransaction(key);
    })();
    this.notifyWorkflowStateChange(key);
  }

  clearActivityExecutionOptions(key: WorkflowKey): void {
    this.host.db.transaction(() => {
      this.host.assertNamespaceCanProgress(key.namespaceId);
      const deleted = this.host.db.prepare(`DELETE FROM activity_execution_options WHERE namespace_id = ? AND workflow_id = ? AND run_id = ?`)
        .run(key.namespaceId, key.workflowId, key.runId);
      if (deleted.changes) this.host.db.prepare(`UPDATE workflow_executions
        SET state_transition_count = state_transition_count + 1
        WHERE namespace_id = ? AND workflow_id = ? AND run_id = ? AND state_transition_count IS NOT NULL`)
        .run(key.namespaceId, key.workflowId, key.runId);
      this.host.queueWorkflowReplicationInsideTransaction(key);
    })();
    this.notifyWorkflowStateChange(key);
  }

  getScheduledActivityOptions(key: WorkflowKey, scheduledEventId: number): Uint8Array | undefined {
    const row = this.host.db.prepare(`SELECT options_data FROM scheduled_activity_options
      WHERE namespace_id = ? AND workflow_id = ? AND run_id = ? AND scheduled_event_id = ?`)
      .get(key.namespaceId, key.workflowId, key.runId, scheduledEventId) as { options_data: Buffer } | undefined;
    return row ? new Uint8Array(row.options_data) : undefined;
  }

  setScheduledActivityOptions(key: WorkflowKey, scheduledEventId: number, optionsData: Uint8Array): void {
    this.host.db.transaction(() => {
      this.host.assertNamespaceCanProgress(key.namespaceId);
      this.host.db.prepare(`INSERT INTO scheduled_activity_options(
        namespace_id, workflow_id, run_id, scheduled_event_id, options_data, updated_at
      ) VALUES (?, ?, ?, ?, ?, ?) ON CONFLICT(namespace_id, workflow_id, run_id, scheduled_event_id)
      DO UPDATE SET options_data = excluded.options_data, updated_at = excluded.updated_at`)
        .run(key.namespaceId, key.workflowId, key.runId, scheduledEventId, Buffer.from(optionsData), Date.now());
      this.host.db.prepare(`UPDATE workflow_executions SET state_transition_count = state_transition_count + 1
        WHERE namespace_id = ? AND workflow_id = ? AND run_id = ? AND state_transition_count IS NOT NULL`)
        .run(key.namespaceId, key.workflowId, key.runId);
      this.host.queueWorkflowReplicationInsideTransaction(key);
    })();
    this.notifyWorkflowStateChange(key);
  }

  clearScheduledActivityOptions(key: WorkflowKey, scheduledEventId: number): void {
    this.host.db.transaction(() => {
      this.host.assertNamespaceCanProgress(key.namespaceId);
      const deleted = this.host.db.prepare(`DELETE FROM scheduled_activity_options
        WHERE namespace_id = ? AND workflow_id = ? AND run_id = ? AND scheduled_event_id = ?`)
        .run(key.namespaceId, key.workflowId, key.runId, scheduledEventId);
      if (deleted.changes) this.host.db.prepare(`UPDATE workflow_executions
        SET state_transition_count = state_transition_count + 1
        WHERE namespace_id = ? AND workflow_id = ? AND run_id = ? AND state_transition_count IS NOT NULL`)
        .run(key.namespaceId, key.workflowId, key.runId);
      this.host.queueWorkflowReplicationInsideTransaction(key);
    })();
    this.notifyWorkflowStateChange(key);
  }

  getActivityPause(key: WorkflowKey, scheduledEventId: number): ActivityPauseRecord | undefined {
    const row = this.host.db.prepare(`SELECT * FROM activity_pause_states
      WHERE namespace_id = ? AND workflow_id = ? AND run_id = ? AND scheduled_event_id = ?`)
      .get(key.namespaceId, key.workflowId, key.runId, scheduledEventId) as {
        namespace_id: string;
        workflow_id: string;
        run_id: string;
        scheduled_event_id: number;
        paused: number;
        reset_attempts: number;
        paused_at: number;
        identity: string;
        reason: string;
        updated_at: number;
      } | undefined;
    return row ? {
      namespaceId: row.namespace_id,
      workflowId: row.workflow_id,
      runId: row.run_id,
      scheduledEventId: row.scheduled_event_id,
      paused: Boolean(row.paused),
      resetAttempts: Boolean(row.reset_attempts),
      pausedAt: row.paused_at,
      identity: row.identity,
      reason: row.reason,
      updatedAt: row.updated_at,
    } : undefined;
  }

  setActivityPause(pause: ActivityPauseRecord): void {
    this.host.db.transaction(() => {
      this.setActivityPauseInsideTransaction(pause);
    })();
    this.notifyWorkflowStateChange(pause);
  }

  setActivityPauseInsideTransaction(pause: ActivityPauseRecord, queueReplication = true): void {
    this.host.assertNamespaceCanProgress(pause.namespaceId);
    this.host.db.prepare(`INSERT INTO activity_pause_states(
          namespace_id, workflow_id, run_id, scheduled_event_id, paused, reset_attempts, paused_at, identity, reason, updated_at
        ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
        ON CONFLICT(namespace_id, workflow_id, run_id, scheduled_event_id) DO UPDATE SET
          paused = excluded.paused,
          reset_attempts = excluded.reset_attempts,
          paused_at = CASE WHEN excluded.paused = 1 THEN excluded.paused_at ELSE activity_pause_states.paused_at END,
          identity = excluded.identity,
          reason = excluded.reason,
          updated_at = excluded.updated_at`)
        .run(pause.namespaceId, pause.workflowId, pause.runId, pause.scheduledEventId, Number(pause.paused),
          Number(pause.resetAttempts), pause.pausedAt, pause.identity, pause.reason, pause.updatedAt);
    this.host.db.prepare(`UPDATE workflow_executions SET state_transition_count = state_transition_count + 1
        WHERE namespace_id = ? AND workflow_id = ? AND run_id = ? AND state_transition_count IS NOT NULL`)
      .run(pause.namespaceId, pause.workflowId, pause.runId);
    if (pause.paused) {
      this.host.db.prepare(`UPDATE tasks SET state = 'queued', task_token = NULL, lease_owner = NULL, lease_until = NULL,
            available_at = ?, started_event_id = NULL
          WHERE namespace_id = ? AND workflow_id = ? AND run_id = ? AND scheduled_event_id = ?
            AND task_kind = 'timeout' AND timeout_type LIKE 'activity-%' AND state IN ('queued', 'leased')`)
        .run(deferredActivityTimeoutAt(pause),
          pause.namespaceId, pause.workflowId, pause.runId, pause.scheduledEventId);
    }
    if (queueReplication) {
      this.host.queueWorkflowReplicationInsideTransaction({
        namespaceId: pause.namespaceId,
        workflowId: pause.workflowId,
        runId: pause.runId,
      });
    }
  }

  getActivityExecutionState(key: WorkflowKey, scheduledEventId: number): ActivityExecutionStateRecord | undefined {
    const row = this.host.db.prepare(`SELECT state_json FROM activity_execution_states
      WHERE namespace_id = ? AND workflow_id = ? AND run_id = ? AND scheduled_event_id = ?`)
      .get(key.namespaceId, key.workflowId, key.runId, scheduledEventId) as { state_json: string } | undefined;
    return row ? JSON.parse(row.state_json) as ActivityExecutionStateRecord : undefined;
  }

  setActivityExecutionState(state: ActivityExecutionStateRecord): void {
    this.host.db.transaction(() => {
      this.host.assertNamespaceCanProgress(state.namespaceId);
      this.setActivityExecutionStateInsideTransaction(state);
      this.host.db.prepare(`UPDATE workflow_executions SET state_transition_count = state_transition_count + 1
        WHERE namespace_id = ? AND workflow_id = ? AND run_id = ? AND state_transition_count IS NOT NULL`)
        .run(state.namespaceId, state.workflowId, state.runId);
      this.host.queueWorkflowReplicationInsideTransaction(state);
    })();
    this.notifyWorkflowStateChange(state);
  }

  clearActivityExecutionState(key: WorkflowKey, scheduledEventId: number): void {
    this.host.db.transaction(() => {
      this.host.assertNamespaceCanProgress(key.namespaceId);
      const changed = this.clearActivityExecutionStateInsideTransaction(key, scheduledEventId);
      if (changed) this.host.db.prepare(`UPDATE workflow_executions
        SET state_transition_count = state_transition_count + 1
        WHERE namespace_id = ? AND workflow_id = ? AND run_id = ? AND state_transition_count IS NOT NULL`)
        .run(key.namespaceId, key.workflowId, key.runId);
      this.host.queueWorkflowReplicationInsideTransaction(key);
    })();
    this.notifyWorkflowStateChange(key);
  }

  clearActivityExecutionStateInsideTransaction(key: WorkflowKey, scheduledEventId?: number): number {
    const where = scheduledEventId === undefined
      ? 'namespace_id = ? AND workflow_id = ? AND run_id = ?'
      : 'namespace_id = ? AND workflow_id = ? AND run_id = ? AND scheduled_event_id = ?';
    const parameters = scheduledEventId === undefined
      ? [key.namespaceId, key.workflowId, key.runId]
      : [key.namespaceId, key.workflowId, key.runId, scheduledEventId];
    const retained = this.host.db.prepare(`UPDATE activity_execution_states
      SET state_json = json_set(json_remove(state_json,
        '$.startedAt', '$.identity', '$.requestId', '$.workerVersion', '$.workerControlTaskQueue', '$.workerTaskToken'),
        '$.state', 'scheduled'), updated_at = ?
      WHERE ${where} AND (json_extract(state_json, '$.eagerExecutionAccepted') = 1 OR
        json_type(state_json, '$.startedByPrincipal') = 'object' OR
        json_type(state_json, '$.closedByPrincipal') = 'object' OR
        json_type(state_json, '$.lastWorkerPrincipal') = 'object')`)
      .run(Date.now(), ...parameters).changes;
    const deleted = this.host.db.prepare(`DELETE FROM activity_execution_states
      WHERE ${where} AND COALESCE(json_extract(state_json, '$.eagerExecutionAccepted'), 0) <> 1 AND
        COALESCE(json_type(state_json, '$.startedByPrincipal'), '') <> 'object' AND
        COALESCE(json_type(state_json, '$.closedByPrincipal'), '') <> 'object' AND
        COALESCE(json_type(state_json, '$.lastWorkerPrincipal'), '') <> 'object'`)
      .run(...parameters).changes;
    return retained + deleted;
  }

  setActivityExecutionStateInsideTransaction(state: ActivityExecutionStateRecord): void {
    const previous = this.getActivityExecutionState(state, state.scheduledEventId);
    const persistedState = {
      ...state,
      ...(previous?.eagerExecutionAccepted ? { eagerExecutionAccepted: true } : {}),
      ...(state.startedByPrincipal === undefined && previous?.startedByPrincipal
        ? { startedByPrincipal: previous.startedByPrincipal } : {}),
      ...(state.closedByPrincipal === undefined && previous?.closedByPrincipal
        ? { closedByPrincipal: previous.closedByPrincipal } : {}),
      ...(state.lastWorkerPrincipal === undefined && previous?.lastWorkerPrincipal
        ? { lastWorkerPrincipal: previous.lastWorkerPrincipal } : {}),
    };
    this.host.db.prepare(`INSERT INTO activity_execution_states(
        namespace_id, workflow_id, run_id, scheduled_event_id, state_json, updated_at
      ) VALUES (?, ?, ?, ?, ?, ?)
      ON CONFLICT(namespace_id, workflow_id, run_id, scheduled_event_id)
      DO UPDATE SET state_json = excluded.state_json, updated_at = excluded.updated_at`)
      .run(persistedState.namespaceId, persistedState.workflowId, persistedState.runId, persistedState.scheduledEventId,
        JSON.stringify(persistedState), Date.now());
  }

  refreshActivityTimeoutTasks(key: WorkflowKey, scheduledEventId: number, tasks: NewTask[]): void {
    this.host.db.transaction(() => {
      this.host.assertNamespaceCanProgress(key.namespaceId);
      this.host.db.prepare(`UPDATE tasks SET state = 'completed', task_token = NULL, lease_owner = NULL, lease_until = NULL
        WHERE namespace_id = ? AND workflow_id = ? AND run_id = ? AND scheduled_event_id = ?
          AND task_kind = 'timeout' AND timeout_type LIKE 'activity-%' AND state IN ('queued', 'leased')`)
        .run(key.namespaceId, key.workflowId, key.runId, scheduledEventId);
      for (const task of tasks) this.host.insertTask(task);
      this.host.queueWorkflowReplicationInsideTransaction(key);
    })();
    this.notifyWorkflowStateChange(key);
  }

  hasActivityExecutionRequest(key: WorkflowKey, requestType: string, requestId: string): boolean {
    return Boolean(this.host.db.prepare(`SELECT 1 FROM activity_execution_requests
      WHERE namespace_id = ? AND workflow_id = ? AND run_id = ? AND request_type = ? AND request_id = ?`)
      .get(key.namespaceId, key.workflowId, key.runId, requestType, requestId));
  }

  recordActivityExecutionRequest(key: WorkflowKey, requestType: string, requestId: string): void {
    this.host.db.transaction(() => {
      this.host.assertNamespaceCanProgress(key.namespaceId);
      this.host.db.prepare(`INSERT OR IGNORE INTO activity_execution_requests
        (namespace_id, workflow_id, run_id, request_type, request_id, created_at) VALUES (?, ?, ?, ?, ?, ?)`)
        .run(key.namespaceId, key.workflowId, key.runId, requestType, requestId, Date.now());
      this.host.queueWorkflowReplicationInsideTransaction(key);
    })();
  }

  getActivityExecutionRequestData(key: WorkflowKey, requestType: string, requestId: string): Uint8Array | undefined {
    const row = this.host.db.prepare(`SELECT request_data FROM activity_execution_requests
      WHERE namespace_id = ? AND workflow_id = ? AND run_id = ? AND request_type = ? AND request_id = ?`)
      .get(key.namespaceId, key.workflowId, key.runId, requestType, requestId) as { request_data: Buffer | null } | undefined;
    return row?.request_data ? new Uint8Array(row.request_data) : undefined;
  }

  recordActivityExecutionRequestData(key: WorkflowKey, requestType: string, requestId: string, requestData: Uint8Array): void {
    this.host.db.transaction(() => {
      this.host.assertNamespaceCanProgress(key.namespaceId);
      this.host.db.prepare(`INSERT INTO activity_execution_requests
        (namespace_id, workflow_id, run_id, request_type, request_id, request_data, created_at) VALUES (?, ?, ?, ?, ?, ?, ?)
        ON CONFLICT(namespace_id, workflow_id, run_id, request_type, request_id)
        DO UPDATE SET request_data = excluded.request_data, created_at = excluded.created_at`)
        .run(key.namespaceId, key.workflowId, key.runId, requestType, requestId, Buffer.from(requestData), Date.now());
      this.host.queueWorkflowReplicationInsideTransaction(key);
    })();
  }

  clearActivityExecutionRequestData(key: WorkflowKey, requestType: string, requestId: string): void {
    this.host.db.transaction(() => {
      this.host.assertNamespaceCanProgress(key.namespaceId);
      this.host.db.prepare(`DELETE FROM activity_execution_requests
        WHERE namespace_id = ? AND workflow_id = ? AND run_id = ? AND request_type = ? AND request_id = ?`)
        .run(key.namespaceId, key.workflowId, key.runId, requestType, requestId);
      this.host.queueWorkflowReplicationInsideTransaction(key);
    })();
  }

  updateQueuedActivityTask(key: WorkflowKey, scheduledEventId: number, taskQueue?: string, availableAt?: number, attempt?: number): void {
    this.host.db.transaction(() => {
      this.host.assertNamespaceCanProgress(key.namespaceId);
      this.host.db.prepare(`UPDATE tasks SET task_queue = COALESCE(?, task_queue), available_at = COALESCE(?, available_at),
          attempt = COALESCE(?, attempt)
        WHERE namespace_id = ? AND workflow_id = ? AND run_id = ? AND scheduled_event_id = ?
          AND task_kind = 'activity' AND state = 'queued'`)
        .run(taskQueue ?? null, availableAt ?? null, attempt ?? null, key.namespaceId, key.workflowId, key.runId, scheduledEventId);
      const queued = this.host.db.prepare(`SELECT * FROM tasks WHERE namespace_id = ? AND workflow_id = ? AND run_id = ?
        AND scheduled_event_id = ? AND task_kind = 'activity' AND state = 'queued'`)
        .all(key.namespaceId, key.workflowId, key.runId, scheduledEventId) as TaskRow[];
      const updatePriority = this.host.db.prepare(`UPDATE tasks SET priority_key = ?, fairness_key = ?, fairness_weight = ? WHERE id = ?`);
      for (const task of queued) {
        const scheduling = this.host.taskSchedulingMetadata({
          namespaceId: task.namespace_id,
          workflowId: task.workflow_id,
          runId: task.run_id,
          kind: 'activity',
          taskQueue: task.task_queue,
          scheduledEventId: task.scheduled_event_id,
        });
        updatePriority.run(scheduling.priorityKey, scheduling.fairnessKey, scheduling.fairnessWeight, task.id);
      }
      this.host.queueWorkflowReplicationInsideTransaction(key);
    })();
    this.notifyWorkflowStateChange(key);
  }

  private notifyWorkflowStateChange(key: WorkflowKey): void {
    this.host.eventStore.notifyWorkflowStateChange(key);
  }
}
