/**
 * Activity state stored beside the workflow: heartbeats, pause state, execution state, execution
 * and scheduled-activity options, execution request records, and updates to an activity task that
 * is still queued.
 *
 * Invariants: every mutation runs in withOwnedWorkflowTransaction for the activity's workflow and
 * checks assertNamespaceCanProgress first. Mutations lock the workflow row before dependent activity
 * and task rows to match retention's parent-to-child delete order. clearActivityExecutionStateInsideTransaction
 * edits the JSON document in TypeScript (read, change, write back) rather than with jsonb_set, so it
 * also runs on MySQL. Methods named *InsideTransaction never open, commit or roll back a transaction:
 * they run on the caller's client inside a transaction the caller already opened and fenced.
 */
import type { PoolClient } from 'pg';
import { deferredActivityTimeoutAt } from '../domain.js';
import type { ActivityPauseRecord, ActivityExecutionStateRecord, NewTask, WorkflowKey } from '../domain.js';
import type { ActivityHeartbeatRecord } from './store.js';
import { priorityValues, type TaskRow } from './postgres-history-rows.js';
import type { PostgresHistoryStoreHost } from './postgres-history-store-host.js';

/**
 * Activity execution state outlives the attempt when eager execution was accepted or when a
 * principal was recorded, because those fields are reported after the activity closes.
 */
export function activityExecutionStateIsRetained(state: Record<string, unknown>): boolean {
  const isObject = (value: unknown) => value !== null && typeof value === 'object' && !Array.isArray(value);
  return String(state.eagerExecutionAccepted) === 'true' || isObject(state.startedByPrincipal) ||
    isObject(state.closedByPrincipal) || isObject(state.lastWorkerPrincipal);
}

/** Members of the owning store that this component reads; see PostgresHistoryStoreHost. */
export type PostgresActivityStateStoreHost = Pick<PostgresHistoryStoreHost,
  'pool' | 'queueWorkflowReplicationInsideTransaction' | 'insertTasks' | 'taskPriority'
  | 'writeMatchingTaskSnapshot' | 'assertNamespaceCanProgress' | 'withOwnedWorkflowTransaction'
  | 'withOwnedWorkflowKeysTransaction' | 'assertStarted' | 'notifyWorkflowStateChange'
>;

export class PostgresActivityStateStore {
  constructor(private readonly host: PostgresActivityStateStoreHost) {}

  async recordActivityHeartbeat(
    taskToken: string,
    key: WorkflowKey,
    scheduledEventId: number,
    details: Uint8Array,
    leaseMs: number,
    countHeartbeat = true,
  ): Promise<boolean> {
    this.host.assertStarted();
    const now = Date.now();
    const accepted = await this.host.withOwnedWorkflowTransaction(key, async client => {
      await this.host.assertNamespaceCanProgress(client, key.namespaceId);
      await this.lockWorkflowRow(client, key);
      const task = await client.query<{ id: string }>(`SELECT id FROM tasks
        WHERE task_token = $1 AND state = 'leased' AND task_kind = 'activity'
          AND namespace_id = $2 AND workflow_id = $3 AND run_id = $4 AND scheduled_event_id = $5
        FOR UPDATE`, [taskToken, key.namespaceId, key.workflowId, key.runId, scheduledEventId]);
      if (!task.rows[0]) return false;
      await client.query(`INSERT INTO activity_heartbeats(
          namespace_id, workflow_id, run_id, scheduled_event_id, details, updated_at, heartbeat_count
        ) VALUES ($1, $2, $3, $4, $5, $6, $7)
        ON CONFLICT(namespace_id, workflow_id, run_id, scheduled_event_id) DO UPDATE SET
          details = EXCLUDED.details, updated_at = EXCLUDED.updated_at,
          heartbeat_count = activity_heartbeats.heartbeat_count + $8`, [
        key.namespaceId, key.workflowId, key.runId, scheduledEventId, Buffer.from(details), now,
        countHeartbeat ? 1 : 0, countHeartbeat ? 1 : 0,
      ]);
      await client.query(`UPDATE workflow_executions
        SET state_transition_count = state_transition_count + 1
        WHERE namespace_id = $1 AND workflow_id = $2 AND run_id = $3 AND state_transition_count IS NOT NULL`,
      [key.namespaceId, key.workflowId, key.runId]);
      if (leaseMs > 0) {
        await client.query(`UPDATE tasks SET lease_until = $1 WHERE id = $2 AND state = 'leased'`, [now + leaseMs, task.rows[0].id]);
      }
      await this.host.queueWorkflowReplicationInsideTransaction(client, key);
      return true;
    });
    if (accepted) await this.host.notifyWorkflowStateChange(key);
    return accepted;
  }

  async getActivityHeartbeat(key: WorkflowKey, scheduledEventId: number): Promise<ActivityHeartbeatRecord | undefined> {
    this.host.assertStarted();
    const result = await this.host.pool.query<{
      details: Buffer; updated_at: string | number; heartbeat_count: string | number;
    }>(`SELECT details, updated_at, heartbeat_count FROM activity_heartbeats
      WHERE namespace_id = $1 AND workflow_id = $2 AND run_id = $3 AND scheduled_event_id = $4`,
    [key.namespaceId, key.workflowId, key.runId, scheduledEventId]);
    const row = result.rows[0];
    return row ? { details: new Uint8Array(row.details), updatedAt: Number(row.updated_at), count: Number(row.heartbeat_count) } : undefined;
  }

  async clearActivityHeartbeat(key: WorkflowKey, scheduledEventId: number): Promise<void> {
    this.host.assertStarted();
    await this.host.withOwnedWorkflowTransaction(key, async client => {
      await this.host.assertNamespaceCanProgress(client, key.namespaceId);
      await this.lockWorkflowRow(client, key);
      const deleted = await client.query(`DELETE FROM activity_heartbeats
        WHERE namespace_id = $1 AND workflow_id = $2 AND run_id = $3 AND scheduled_event_id = $4`,
      [key.namespaceId, key.workflowId, key.runId, scheduledEventId]);
      if (deleted.rowCount) await client.query(`UPDATE workflow_executions
        SET state_transition_count = state_transition_count + 1
        WHERE namespace_id = $1 AND workflow_id = $2 AND run_id = $3 AND state_transition_count IS NOT NULL`,
      [key.namespaceId, key.workflowId, key.runId]);
      await this.host.queueWorkflowReplicationInsideTransaction(client, key);
    });
    await this.host.notifyWorkflowStateChange(key);
  }

  async copyActivityHeartbeat(key: WorkflowKey, fromScheduledEventId: number, toScheduledEventId: number, preserve: boolean): Promise<void> {
    this.host.assertStarted();
    await this.host.withOwnedWorkflowTransaction(key, async client => {
      await this.host.assertNamespaceCanProgress(client, key.namespaceId);
      await this.lockWorkflowRow(client, key);
      if (!preserve) {
        const deleted = await client.query(`DELETE FROM activity_heartbeats
          WHERE namespace_id = $1 AND workflow_id = $2 AND run_id = $3 AND scheduled_event_id = $4`,
        [key.namespaceId, key.workflowId, key.runId, toScheduledEventId]);
        if (deleted.rowCount) await client.query(`UPDATE workflow_executions
          SET state_transition_count = state_transition_count + 1
          WHERE namespace_id = $1 AND workflow_id = $2 AND run_id = $3 AND state_transition_count IS NOT NULL`,
        [key.namespaceId, key.workflowId, key.runId]);
        await this.host.queueWorkflowReplicationInsideTransaction(client, key);
        return;
      }
      const copied = await client.query(`INSERT INTO activity_heartbeats(
          namespace_id, workflow_id, run_id, scheduled_event_id, details, updated_at, heartbeat_count
        ) SELECT namespace_id, workflow_id, run_id, $1, details, updated_at, heartbeat_count
          FROM activity_heartbeats WHERE namespace_id = $2 AND workflow_id = $3 AND run_id = $4 AND scheduled_event_id = $5
        ON CONFLICT(namespace_id, workflow_id, run_id, scheduled_event_id) DO UPDATE SET
          details = EXCLUDED.details, updated_at = EXCLUDED.updated_at, heartbeat_count = EXCLUDED.heartbeat_count`,
      [toScheduledEventId, key.namespaceId, key.workflowId, key.runId, fromScheduledEventId]);
      if (copied.rowCount) await client.query(`UPDATE workflow_executions
        SET state_transition_count = state_transition_count + 1
        WHERE namespace_id = $1 AND workflow_id = $2 AND run_id = $3 AND state_transition_count IS NOT NULL`,
      [key.namespaceId, key.workflowId, key.runId]);
      await this.host.queueWorkflowReplicationInsideTransaction(client, key);
    });
    await this.host.notifyWorkflowStateChange(key);
  }

  async getActivityPause(key: WorkflowKey, scheduledEventId: number): Promise<ActivityPauseRecord | undefined> {
    this.host.assertStarted();
    const result = await this.host.pool.query<{
      namespace_id: string; workflow_id: string; run_id: string; scheduled_event_id: string | number;
      paused: boolean; reset_attempts: boolean; paused_at: string | number; identity: string; reason: string;
      updated_at: string | number;
    }>(`SELECT * FROM activity_pause_states
      WHERE namespace_id = $1 AND workflow_id = $2 AND run_id = $3 AND scheduled_event_id = $4`,
    [key.namespaceId, key.workflowId, key.runId, scheduledEventId]);
    const row = result.rows[0];
    return row ? {
      namespaceId: row.namespace_id,
      workflowId: row.workflow_id,
      runId: row.run_id,
      scheduledEventId: Number(row.scheduled_event_id),
      paused: row.paused,
      resetAttempts: row.reset_attempts,
      pausedAt: Number(row.paused_at),
      identity: row.identity,
      reason: row.reason,
      updatedAt: Number(row.updated_at),
    } : undefined;
  }

  async setActivityPause(pause: ActivityPauseRecord): Promise<void> {
    this.host.assertStarted();
    await this.host.withOwnedWorkflowTransaction(pause, async client => {
      await this.setActivityPauseInsideTransaction(client, pause);
    });
    await this.host.notifyWorkflowStateChange(pause);
  }

  async setActivityPauseInsideTransaction(
    client: PoolClient,
    pause: ActivityPauseRecord,
    queueReplication = true,
  ): Promise<void> {
    await this.host.assertNamespaceCanProgress(client, pause.namespaceId);
    await this.lockWorkflowRow(client, pause);
    await client.query(`INSERT INTO activity_pause_states(
          namespace_id, workflow_id, run_id, scheduled_event_id, paused, reset_attempts,
          paused_at, identity, reason, updated_at
        ) VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10)
        ON CONFLICT(namespace_id, workflow_id, run_id, scheduled_event_id) DO UPDATE SET
          paused = EXCLUDED.paused, reset_attempts = EXCLUDED.reset_attempts,
          paused_at = CASE WHEN EXCLUDED.paused THEN EXCLUDED.paused_at ELSE activity_pause_states.paused_at END,
          identity = EXCLUDED.identity, reason = EXCLUDED.reason, updated_at = EXCLUDED.updated_at`, [
        pause.namespaceId, pause.workflowId, pause.runId, pause.scheduledEventId, pause.paused,
        pause.resetAttempts, pause.pausedAt, pause.identity, pause.reason, pause.updatedAt,
      ]);
    await client.query(`UPDATE workflow_executions SET state_transition_count = state_transition_count + 1
        WHERE namespace_id = $1 AND workflow_id = $2 AND run_id = $3 AND state_transition_count IS NOT NULL`,
      [pause.namespaceId, pause.workflowId, pause.runId]);
    if (pause.paused) {
      await client.query(`UPDATE tasks SET state = 'queued', task_token = NULL, lease_owner = NULL, lease_until = NULL,
            available_at = $1, started_event_id = NULL
          WHERE namespace_id = $2 AND workflow_id = $3 AND run_id = $4 AND scheduled_event_id = $5
            AND task_kind = 'timeout' AND timeout_type LIKE 'activity-%' AND state IN ('queued', 'leased')`,
      [deferredActivityTimeoutAt(pause), pause.namespaceId, pause.workflowId, pause.runId, pause.scheduledEventId]);
    }
    if (queueReplication) {
      await this.host.queueWorkflowReplicationInsideTransaction(client, {
        namespaceId: pause.namespaceId,
        workflowId: pause.workflowId,
        runId: pause.runId,
      });
    }
  }

  async getActivityExecutionState(key: WorkflowKey, scheduledEventId: number): Promise<ActivityExecutionStateRecord | undefined> {
    this.host.assertStarted();
    const result = await this.host.pool.query<{ state_json: ActivityExecutionStateRecord | string }>(`SELECT state_json
      FROM activity_execution_states
      WHERE namespace_id = $1 AND workflow_id = $2 AND run_id = $3 AND scheduled_event_id = $4`,
    [key.namespaceId, key.workflowId, key.runId, scheduledEventId]);
    const value = result.rows[0]?.state_json;
    return typeof value === 'string' ? JSON.parse(value) as ActivityExecutionStateRecord : value;
  }

  async setActivityExecutionState(state: ActivityExecutionStateRecord): Promise<void> {
    this.host.assertStarted();
    await this.host.withOwnedWorkflowTransaction(state, async client => {
      await this.host.assertNamespaceCanProgress(client, state.namespaceId);
      await this.lockWorkflowRow(client, state);
      await this.setActivityExecutionStateInsideTransaction(client, state);
      await client.query(`UPDATE workflow_executions SET state_transition_count = state_transition_count + 1
        WHERE namespace_id = $1 AND workflow_id = $2 AND run_id = $3 AND state_transition_count IS NOT NULL`,
      [state.namespaceId, state.workflowId, state.runId]);
      await this.host.queueWorkflowReplicationInsideTransaction(client, state);
    });
    await this.host.notifyWorkflowStateChange(state);
  }

  async clearActivityExecutionState(key: WorkflowKey, scheduledEventId: number): Promise<void> {
    this.host.assertStarted();
    await this.host.withOwnedWorkflowTransaction(key, async client => {
      await this.host.assertNamespaceCanProgress(client, key.namespaceId);
      await this.lockWorkflowRow(client, key);
      const changed = await this.clearActivityExecutionStateInsideTransaction(client, key, scheduledEventId);
      if (changed) await client.query(`UPDATE workflow_executions
        SET state_transition_count = state_transition_count + 1
        WHERE namespace_id = $1 AND workflow_id = $2 AND run_id = $3 AND state_transition_count IS NOT NULL`,
      [key.namespaceId, key.workflowId, key.runId]);
      await this.host.queueWorkflowReplicationInsideTransaction(client, key);
    });
    await this.host.notifyWorkflowStateChange(key);
  }

  async clearActivityExecutionStateInsideTransaction(
    client: PoolClient,
    key: WorkflowKey,
    scheduledEventId?: number,
  ): Promise<number> {
    await this.lockWorkflowRow(client, key);
    // The JSON edits run in TypeScript rather than with jsonb operators so that the same
    // statements work on PostgreSQL and on MySQL through the compatibility pool.
    const where = scheduledEventId === undefined
      ? 'namespace_id = $1 AND workflow_id = $2 AND run_id = $3'
      : 'namespace_id = $1 AND workflow_id = $2 AND run_id = $3 AND scheduled_event_id = $4';
    const parameters = scheduledEventId === undefined
      ? [key.namespaceId, key.workflowId, key.runId]
      : [key.namespaceId, key.workflowId, key.runId, scheduledEventId];
    const rows = await client.query<{ scheduled_event_id: string | number; state_json: Record<string, unknown> | string }>(
      `SELECT scheduled_event_id, state_json FROM activity_execution_states WHERE ${where}
        ORDER BY scheduled_event_id FOR UPDATE`, parameters);
    const now = Date.now();
    let changed = 0;
    for (const row of rows.rows) {
      const state = (typeof row.state_json === 'string' ? JSON.parse(row.state_json) : row.state_json) as Record<string, unknown>;
      const rowKey = [key.namespaceId, key.workflowId, key.runId, Number(row.scheduled_event_id)];
      if (activityExecutionStateIsRetained(state)) {
        const {
          startedAt: _startedAt, identity: _identity, requestId: _requestId, workerVersion: _workerVersion,
          workerControlTaskQueue: _workerControlTaskQueue, workerTaskToken: _workerTaskToken, ...retained
        } = state;
        await client.query(`UPDATE activity_execution_states SET state_json = $5::jsonb, updated_at = $6
          WHERE namespace_id = $1 AND workflow_id = $2 AND run_id = $3 AND scheduled_event_id = $4`,
        [...rowKey, JSON.stringify({ ...retained, state: 'scheduled' }), now]);
      } else {
        await client.query(`DELETE FROM activity_execution_states
          WHERE namespace_id = $1 AND workflow_id = $2 AND run_id = $3 AND scheduled_event_id = $4`, rowKey);
      }
      changed += 1;
    }
    return changed;
  }

  async setActivityExecutionStateInsideTransaction(
    client: PoolClient,
    state: ActivityExecutionStateRecord,
  ): Promise<void> {
    await this.lockWorkflowRow(client, state);
    const previous = await this.getActivityExecutionStateInsideTransaction(client, state, state.scheduledEventId);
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
    await client.query(`INSERT INTO activity_execution_states(
        namespace_id, workflow_id, run_id, scheduled_event_id, state_json, updated_at
      ) VALUES ($1, $2, $3, $4, $5::jsonb, $6)
      ON CONFLICT(namespace_id, workflow_id, run_id, scheduled_event_id)
      DO UPDATE SET state_json = EXCLUDED.state_json, updated_at = EXCLUDED.updated_at`,
    [persistedState.namespaceId, persistedState.workflowId, persistedState.runId, persistedState.scheduledEventId,
      JSON.stringify(persistedState), Date.now()]);
  }

  async getActivityExecutionStateInsideTransaction(
    client: PoolClient,
    key: WorkflowKey,
    scheduledEventId: number,
  ): Promise<ActivityExecutionStateRecord | undefined> {
    const result = await client.query<{ state_json: ActivityExecutionStateRecord | string }>(`SELECT state_json
      FROM activity_execution_states
      WHERE namespace_id = $1 AND workflow_id = $2 AND run_id = $3 AND scheduled_event_id = $4`,
    [key.namespaceId, key.workflowId, key.runId, scheduledEventId]);
    const value = result.rows[0]?.state_json;
    return typeof value === 'string' ? JSON.parse(value) as ActivityExecutionStateRecord : value;
  }

  async refreshActivityTimeoutTasks(key: WorkflowKey, scheduledEventId: number, tasks: NewTask[]): Promise<void> {
    this.host.assertStarted();
    await this.host.withOwnedWorkflowKeysTransaction([key, ...tasks], async client => {
      await this.host.assertNamespaceCanProgress(client, key.namespaceId);
      await this.lockWorkflowRow(client, key);
      await client.query(`UPDATE tasks SET state = 'completed', task_token = NULL, lease_owner = NULL, lease_until = NULL
        WHERE namespace_id = $1 AND workflow_id = $2 AND run_id = $3 AND scheduled_event_id = $4
          AND task_kind = 'timeout' AND timeout_type LIKE 'activity-%' AND state IN ('queued', 'leased')`,
      [key.namespaceId, key.workflowId, key.runId, scheduledEventId]);
      const result = await client.query<{
        priority_key: number; fairness_key: string; fairness_weight: number;
      }>(`SELECT priority_key, fairness_key, fairness_weight FROM workflow_executions
        WHERE namespace_id = $1 AND workflow_id = $2 AND run_id = $3`,
      [key.namespaceId, key.workflowId, key.runId]);
      const workflow = result.rows[0];
      const priority = workflow ? priorityValues(workflow) : priorityValues(undefined);
      await this.host.insertTasks(client, tasks, priority);
      await this.host.queueWorkflowReplicationInsideTransaction(client, key);
    });
    await this.host.notifyWorkflowStateChange(key);
  }

  async getActivityExecutionOptions(key: WorkflowKey): Promise<Uint8Array | undefined> {
    this.host.assertStarted();
    const result = await this.host.pool.query<{ options_data: Buffer }>(`SELECT options_data FROM activity_execution_options
      WHERE namespace_id = $1 AND workflow_id = $2 AND run_id = $3`, [key.namespaceId, key.workflowId, key.runId]);
    return result.rows[0] ? new Uint8Array(result.rows[0].options_data) : undefined;
  }

  async setActivityExecutionOptions(key: WorkflowKey, optionsData: Uint8Array): Promise<void> {
    this.host.assertStarted();
    await this.host.withOwnedWorkflowTransaction(key, async client => {
      await this.host.assertNamespaceCanProgress(client, key.namespaceId);
      await this.lockWorkflowRow(client, key);
      await client.query(`INSERT INTO activity_execution_options(namespace_id, workflow_id, run_id, options_data, updated_at)
        VALUES ($1, $2, $3, $4, $5) ON CONFLICT(namespace_id, workflow_id, run_id)
        DO UPDATE SET options_data = EXCLUDED.options_data, updated_at = EXCLUDED.updated_at`,
      [key.namespaceId, key.workflowId, key.runId, Buffer.from(optionsData), Date.now()]);
      await client.query(`UPDATE workflow_executions SET state_transition_count = state_transition_count + 1
        WHERE namespace_id = $1 AND workflow_id = $2 AND run_id = $3 AND state_transition_count IS NOT NULL`,
      [key.namespaceId, key.workflowId, key.runId]);
      await this.host.queueWorkflowReplicationInsideTransaction(client, key);
    });
    await this.host.notifyWorkflowStateChange(key);
  }

  async clearActivityExecutionOptions(key: WorkflowKey): Promise<void> {
    this.host.assertStarted();
    await this.host.withOwnedWorkflowTransaction(key, async client => {
      await this.host.assertNamespaceCanProgress(client, key.namespaceId);
      await this.lockWorkflowRow(client, key);
      const deleted = await client.query('DELETE FROM activity_execution_options WHERE namespace_id = $1 AND workflow_id = $2 AND run_id = $3',
      [key.namespaceId, key.workflowId, key.runId]);
      if (deleted.rowCount) await client.query(`UPDATE workflow_executions
        SET state_transition_count = state_transition_count + 1
        WHERE namespace_id = $1 AND workflow_id = $2 AND run_id = $3 AND state_transition_count IS NOT NULL`,
      [key.namespaceId, key.workflowId, key.runId]);
      await this.host.queueWorkflowReplicationInsideTransaction(client, key);
    });
    await this.host.notifyWorkflowStateChange(key);
  }

  async getScheduledActivityOptions(key: WorkflowKey, scheduledEventId: number): Promise<Uint8Array | undefined> {
    this.host.assertStarted();
    const result = await this.host.pool.query<{ options_data: Buffer }>(`SELECT options_data FROM scheduled_activity_options
      WHERE namespace_id = $1 AND workflow_id = $2 AND run_id = $3 AND scheduled_event_id = $4`,
    [key.namespaceId, key.workflowId, key.runId, scheduledEventId]);
    return result.rows[0] ? new Uint8Array(result.rows[0].options_data) : undefined;
  }

  async setScheduledActivityOptions(key: WorkflowKey, scheduledEventId: number, optionsData: Uint8Array): Promise<void> {
    this.host.assertStarted();
    await this.host.withOwnedWorkflowTransaction(key, async client => {
      await this.host.assertNamespaceCanProgress(client, key.namespaceId);
      await this.lockWorkflowRow(client, key);
      await client.query(`INSERT INTO scheduled_activity_options(
          namespace_id, workflow_id, run_id, scheduled_event_id, options_data, updated_at
        ) VALUES ($1, $2, $3, $4, $5, $6)
        ON CONFLICT(namespace_id, workflow_id, run_id, scheduled_event_id)
        DO UPDATE SET options_data = EXCLUDED.options_data, updated_at = EXCLUDED.updated_at`,
      [key.namespaceId, key.workflowId, key.runId, scheduledEventId, Buffer.from(optionsData), Date.now()]);
      await client.query(`UPDATE workflow_executions SET state_transition_count = state_transition_count + 1
        WHERE namespace_id = $1 AND workflow_id = $2 AND run_id = $3 AND state_transition_count IS NOT NULL`,
      [key.namespaceId, key.workflowId, key.runId]);
      await this.host.queueWorkflowReplicationInsideTransaction(client, key);
    });
    await this.host.notifyWorkflowStateChange(key);
  }

  async clearScheduledActivityOptions(key: WorkflowKey, scheduledEventId: number): Promise<void> {
    this.host.assertStarted();
    await this.host.withOwnedWorkflowTransaction(key, async client => {
      await this.host.assertNamespaceCanProgress(client, key.namespaceId);
      await this.lockWorkflowRow(client, key);
      const deleted = await client.query(`DELETE FROM scheduled_activity_options
        WHERE namespace_id = $1 AND workflow_id = $2 AND run_id = $3 AND scheduled_event_id = $4`,
      [key.namespaceId, key.workflowId, key.runId, scheduledEventId]);
      if (deleted.rowCount) await client.query(`UPDATE workflow_executions
        SET state_transition_count = state_transition_count + 1
        WHERE namespace_id = $1 AND workflow_id = $2 AND run_id = $3 AND state_transition_count IS NOT NULL`,
      [key.namespaceId, key.workflowId, key.runId]);
      await this.host.queueWorkflowReplicationInsideTransaction(client, key);
    });
    await this.host.notifyWorkflowStateChange(key);
  }

  async hasActivityExecutionRequest(key: WorkflowKey, requestType: string, requestId: string): Promise<boolean> {
    this.host.assertStarted();
    const result = await this.host.pool.query(`SELECT 1 FROM activity_execution_requests
      WHERE namespace_id = $1 AND workflow_id = $2 AND run_id = $3 AND request_type = $4 AND request_id = $5`,
    [key.namespaceId, key.workflowId, key.runId, requestType, requestId]);
    return result.rowCount === 1;
  }

  async recordActivityExecutionRequest(key: WorkflowKey, requestType: string, requestId: string): Promise<void> {
    this.host.assertStarted();
    await this.host.withOwnedWorkflowTransaction(key, async client => {
      await this.host.assertNamespaceCanProgress(client, key.namespaceId);
      const result = await client.query(`INSERT INTO activity_execution_requests(
          namespace_id, workflow_id, run_id, request_type, request_id, created_at
        ) VALUES ($1, $2, $3, $4, $5, $6) ON CONFLICT DO NOTHING`,
      [key.namespaceId, key.workflowId, key.runId, requestType, requestId, Date.now()]);
      if (result.rowCount) await this.host.queueWorkflowReplicationInsideTransaction(client, key);
    });
  }

  async getActivityExecutionRequestData(key: WorkflowKey, requestType: string, requestId: string): Promise<Uint8Array | undefined> {
    this.host.assertStarted();
    const result = await this.host.pool.query<{ request_data: Buffer | null }>(`SELECT request_data FROM activity_execution_requests
      WHERE namespace_id = $1 AND workflow_id = $2 AND run_id = $3 AND request_type = $4 AND request_id = $5`,
    [key.namespaceId, key.workflowId, key.runId, requestType, requestId]);
    const data = result.rows[0]?.request_data;
    return data ? new Uint8Array(data) : undefined;
  }

  async recordActivityExecutionRequestData(
    key: WorkflowKey,
    requestType: string,
    requestId: string,
    requestData: Uint8Array,
  ): Promise<void> {
    this.host.assertStarted();
    await this.host.withOwnedWorkflowTransaction(key, async client => {
      await this.host.assertNamespaceCanProgress(client, key.namespaceId);
      await client.query(`INSERT INTO activity_execution_requests(
          namespace_id, workflow_id, run_id, request_type, request_id, request_data, created_at
        ) VALUES ($1, $2, $3, $4, $5, $6, $7) ON CONFLICT(namespace_id, workflow_id, run_id, request_type, request_id)
        DO UPDATE SET request_data = EXCLUDED.request_data, created_at = EXCLUDED.created_at`,
      [key.namespaceId, key.workflowId, key.runId, requestType, requestId, Buffer.from(requestData), Date.now()]);
      await this.host.queueWorkflowReplicationInsideTransaction(client, key);
    });
  }

  async clearActivityExecutionRequestData(key: WorkflowKey, requestType: string, requestId: string): Promise<void> {
    this.host.assertStarted();
    await this.host.withOwnedWorkflowTransaction(key, async client => {
      await this.host.assertNamespaceCanProgress(client, key.namespaceId);
      await client.query(`DELETE FROM activity_execution_requests
        WHERE namespace_id = $1 AND workflow_id = $2 AND run_id = $3 AND request_type = $4 AND request_id = $5`,
      [key.namespaceId, key.workflowId, key.runId, requestType, requestId]);
      await this.host.queueWorkflowReplicationInsideTransaction(client, key);
    });
  }

  async updateQueuedActivityTask(
    key: WorkflowKey,
    scheduledEventId: number,
    taskQueue?: string,
    availableAt?: number,
    attempt?: number,
  ): Promise<void> {
    this.host.assertStarted();
    await this.host.withOwnedWorkflowTransaction(key, async client => {
      await this.host.assertNamespaceCanProgress(client, key.namespaceId);
      const result = await client.query<TaskRow>(`UPDATE tasks SET task_queue = COALESCE($1::text, task_queue),
          available_at = COALESCE($2::bigint, available_at), attempt = COALESCE($3::integer, attempt)
        WHERE namespace_id = $4 AND workflow_id = $5 AND run_id = $6 AND scheduled_event_id = $7
          AND task_kind = 'activity' AND state = 'queued' RETURNING *`,
      [taskQueue ?? null, availableAt ?? null, attempt ?? null, key.namespaceId, key.workflowId, key.runId, scheduledEventId]);
      for (const row of result.rows) {
        const priority = await this.host.taskPriority(client, {
          namespaceId: row.namespace_id,
          workflowId: row.workflow_id,
          runId: row.run_id,
          kind: row.task_kind,
          taskQueue: row.task_queue,
          scheduledEventId: Number(row.scheduled_event_id),
        }, {
          priorityKey: Number(row.priority_key),
          fairnessKey: row.fairness_key,
          fairnessWeight: Number(row.fairness_weight),
        });
        const updated = await client.query<TaskRow>(`UPDATE tasks SET priority_key = $1, fairness_key = $2,
          fairness_weight = $3 WHERE id = $4 RETURNING *`, [priority.priorityKey, priority.fairnessKey,
          priority.fairnessWeight, row.id]);
        if (updated.rows[0]) await this.host.writeMatchingTaskSnapshot(client, updated.rows[0]);
      }
      await this.host.queueWorkflowReplicationInsideTransaction(client, key);
    });
    await this.host.notifyWorkflowStateChange(key);
  }

  private async lockWorkflowRow(client: PoolClient, key: WorkflowKey): Promise<void> {
    await client.query(`SELECT 1 FROM workflow_executions
      WHERE namespace_id = $1 AND workflow_id = $2 AND run_id = $3 FOR UPDATE`,
    [key.namespaceId, key.workflowId, key.runId]);
  }
}
