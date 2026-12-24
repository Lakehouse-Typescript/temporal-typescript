/**
 * Time skipping: the per-workflow time-skipping index used to advance timers in tests, and the test
 * service's virtual clock, its lock count and registered sleeps.
 *
 * Invariants: workflow-scoped writes run in owned-shard transactions. The test service clock is a
 * single row (singleton_id = 1) that lock, unlock, advance and sleep registration read FOR UPDATE
 * in their own transaction, so they are serialized across hosts.
 */
import type { MatchingTaskKind, WorkflowKey, WorkflowRecord } from '../domain.js';
import { workflowHistoryShardId } from '../history/history-shards.js';
import { withPostgresTransaction } from './postgres.js';
import type { TestServiceTimeSkippingState, TestServiceSleepRegistration } from './store.js';
import { type TaskRow, type WorkflowRow, matchingKinds, workflowRecord, numberValue } from './postgres-history-rows.js';
import type { PostgresHistoryStoreHost } from './postgres-history-store-host.js';

/** Members of the owning store that this component reads; see PostgresHistoryStoreHost. */
export type PostgresTimeSkippingStoreHost = Pick<PostgresHistoryStoreHost,
  'historyShardCount' | 'coordinator' | 'pool' | 'queueWorkflowReplicationInsideTransaction'
  | 'assertNamespaceCanProgress' | 'withOwnedWorkflowTransaction' | 'assertStarted' | 'writeMatchingTaskSnapshot'
>;

export class PostgresTimeSkippingStore {
  constructor(private readonly host: PostgresTimeSkippingStoreHost) {}

  async listTimeSkippingWorkflows(ownedOnly = true): Promise<WorkflowRecord[]> {
    this.host.assertStarted();
    const shardIds = ownedOnly ? await this.host.coordinator.ownedShardIds() : undefined;
    if (ownedOnly && shardIds!.length === 0) return [];
    const result = await this.host.pool.query<WorkflowRow>(`SELECT executions.* FROM workflow_time_skipping AS skipping
      JOIN workflow_executions AS executions USING (namespace_id, workflow_id, run_id)
      WHERE executions.status = 'running' ${ownedOnly ? 'AND executions.history_shard_id = ANY($1::integer[])' : ''}
      ORDER BY executions.namespace_id, executions.workflow_id, executions.run_id`, ownedOnly ? [shardIds] : []);
    return result.rows.map(workflowRecord);
  }

  async removeTimeSkippingWorkflow(key: WorkflowKey): Promise<void> {
    this.host.assertStarted();
    await this.host.withOwnedWorkflowTransaction(key, async client => {
      await this.host.assertNamespaceCanProgress(client, key.namespaceId);
      await client.query(`DELETE FROM workflow_time_skipping
        WHERE namespace_id = $1 AND workflow_id = $2 AND run_id = $3`,
      [key.namespaceId, key.workflowId, key.runId]);
    });
  }

  async hasWorkflowInFlightTasks(
    key: WorkflowKey,
    upToTime = Date.now(),
    allowWorkflowStartBackoff = false,
  ): Promise<boolean> {
    this.host.assertStarted();
    const result = await this.host.pool.query(`SELECT 1 FROM tasks
      WHERE namespace_id = $1 AND workflow_id = $2 AND run_id = $3
        AND ((task_kind NOT IN ('timer', 'timeout', 'activity', 'workflow') AND state IN ('queued', 'leased')) OR
          (task_kind = 'activity' AND state = 'leased') OR
          (task_kind = 'activity' AND state = 'queued' AND (
            available_at <= $4 OR
            NOT EXISTS (
              SELECT 1 FROM activity_execution_states AS activity_state
              WHERE activity_state.namespace_id = tasks.namespace_id
                AND activity_state.workflow_id = tasks.workflow_id
                AND activity_state.run_id = tasks.run_id
                AND activity_state.scheduled_event_id = tasks.scheduled_event_id
                AND activity_state.state_json ->> 'state' = 'scheduled'
                AND (activity_state.state_json ->> 'attempt') ~ '^[0-9]+$'
                AND (activity_state.state_json ->> 'attempt')::integer > 1
                AND COALESCE(
                  activity_state.state_json ->> 'currentAttemptScheduledTime',
                  activity_state.state_json ->> 'nextAttemptScheduleTime'
                ) ~ '^[0-9]+$'
                AND COALESCE(
                  activity_state.state_json ->> 'currentAttemptScheduledTime',
                  activity_state.state_json ->> 'nextAttemptScheduleTime'
                )::bigint = tasks.available_at
            ) OR EXISTS (
              SELECT 1 FROM activity_pause_states AS activity_pause
              WHERE activity_pause.namespace_id = tasks.namespace_id
                AND activity_pause.workflow_id = tasks.workflow_id
                AND activity_pause.run_id = tasks.run_id
                AND activity_pause.scheduled_event_id = tasks.scheduled_event_id
                AND activity_pause.paused = TRUE
            )
          )) OR
          (task_kind = 'workflow' AND state = 'leased') OR
          (task_kind = 'workflow' AND state = 'queued' AND
            (available_at <= $5 OR NOT $6)) OR
          (task_kind IN ('timer', 'timeout') AND state = 'leased') OR
          (task_kind IN ('timer', 'timeout') AND state = 'queued' AND available_at <= $4)) LIMIT 1`,
    [key.namespaceId, key.workflowId, key.runId, upToTime, upToTime, allowWorkflowStartBackoff]);
    return result.rowCount === 1;
  }

  async advanceWorkflowTimeSkippingTasks(
    key: WorkflowKey,
    targetTime: number,
    now: number,
    requireTestServiceTimeSkippingUnlocked = false,
    allowWorkflowStartBackoff = false,
    allowWorkflowTimeoutSkipping = !allowWorkflowStartBackoff,
  ): Promise<{ taskCount: number; targetTime?: number }> {
    this.host.assertStarted();
    const shardId = workflowHistoryShardId(key.namespaceId, key.workflowId, this.host.historyShardCount);
    return this.host.coordinator.withOwnedShardTransaction(shardId, async client => {
      await this.host.assertNamespaceCanProgress(client, key.namespaceId);
      if (requireTestServiceTimeSkippingUnlocked) {
        const lock = await client.query<{ is_enabled: boolean; lock_count: number }>(`SELECT is_enabled, lock_count FROM temporal_test_service_clock
          WHERE singleton_id = 1 FOR SHARE`);
        if (!lock.rows[0] || (lock.rows[0].is_enabled && Number(lock.rows[0].lock_count) > 0)) return { taskCount: 0 };
      }
      const next = await client.query<{ available_at: string | number | null }>(`SELECT MIN(available_at) AS available_at FROM tasks
        WHERE namespace_id = $1 AND workflow_id = $2 AND run_id = $3 AND state = 'queued'
          AND available_at > $4 AND available_at <= $5 AND (task_kind = 'timer' OR
            (task_kind = 'timeout' AND timeout_type IN ('workflow-run', 'workflow-execution') AND $6) OR
            (task_kind = 'workflow' AND $7) OR
            (task_kind = 'activity' AND EXISTS (
              SELECT 1 FROM activity_execution_states AS activity_state
              WHERE activity_state.namespace_id = tasks.namespace_id
                AND activity_state.workflow_id = tasks.workflow_id
                AND activity_state.run_id = tasks.run_id
                AND activity_state.scheduled_event_id = tasks.scheduled_event_id
                AND activity_state.state_json ->> 'state' = 'scheduled'
                AND (activity_state.state_json ->> 'attempt') ~ '^[0-9]+$'
                AND (activity_state.state_json ->> 'attempt')::integer > 1
                AND COALESCE(
                  activity_state.state_json ->> 'currentAttemptScheduledTime',
                  activity_state.state_json ->> 'nextAttemptScheduleTime'
                ) ~ '^[0-9]+$'
                AND COALESCE(
                  activity_state.state_json ->> 'currentAttemptScheduledTime',
                  activity_state.state_json ->> 'nextAttemptScheduleTime'
                )::bigint = tasks.available_at
            ) AND NOT EXISTS (
              SELECT 1 FROM activity_pause_states AS activity_pause
              WHERE activity_pause.namespace_id = tasks.namespace_id
                AND activity_pause.workflow_id = tasks.workflow_id
                AND activity_pause.run_id = tasks.run_id
                AND activity_pause.scheduled_event_id = tasks.scheduled_event_id
                AND activity_pause.paused = TRUE
            )))`,
      [key.namespaceId, key.workflowId, key.runId, now, targetTime,
        allowWorkflowTimeoutSkipping, allowWorkflowStartBackoff]);
      const nextTime = numberValue(next.rows[0]?.available_at);
      if (nextTime === null) return { taskCount: 0 };
      const updated = await client.query<TaskRow>(`UPDATE tasks SET available_at = $1
        WHERE namespace_id = $2 AND workflow_id = $3 AND run_id = $4 AND state = 'queued'
          AND available_at = $5 AND (task_kind = 'timer' OR
            (task_kind = 'timeout' AND timeout_type IN ('workflow-run', 'workflow-execution') AND $6) OR
            (task_kind = 'workflow' AND $7) OR
            (task_kind = 'activity' AND EXISTS (
              SELECT 1 FROM activity_execution_states AS activity_state
              WHERE activity_state.namespace_id = tasks.namespace_id
                AND activity_state.workflow_id = tasks.workflow_id
                AND activity_state.run_id = tasks.run_id
                AND activity_state.scheduled_event_id = tasks.scheduled_event_id
                AND activity_state.state_json ->> 'state' = 'scheduled'
                AND (activity_state.state_json ->> 'attempt') ~ '^[0-9]+$'
                AND (activity_state.state_json ->> 'attempt')::integer > 1
                AND COALESCE(
                  activity_state.state_json ->> 'currentAttemptScheduledTime',
                  activity_state.state_json ->> 'nextAttemptScheduleTime'
                ) ~ '^[0-9]+$'
                AND COALESCE(
                  activity_state.state_json ->> 'currentAttemptScheduledTime',
                  activity_state.state_json ->> 'nextAttemptScheduleTime'
                )::bigint = tasks.available_at
            ) AND NOT EXISTS (
              SELECT 1 FROM activity_pause_states AS activity_pause
              WHERE activity_pause.namespace_id = tasks.namespace_id
                AND activity_pause.workflow_id = tasks.workflow_id
                AND activity_pause.run_id = tasks.run_id
                AND activity_pause.scheduled_event_id = tasks.scheduled_event_id
                AND activity_pause.paused = TRUE
            ))) RETURNING *`,
      [now, key.namespaceId, key.workflowId, key.runId, nextTime,
        allowWorkflowTimeoutSkipping, allowWorkflowStartBackoff]);
      for (const row of updated.rows) {
        if (matchingKinds.has(row.task_kind as MatchingTaskKind)) await this.host.writeMatchingTaskSnapshot(client, row);
      }
      const taskCount = updated.rows.length;
      if (taskCount > 0) await this.host.queueWorkflowReplicationInsideTransaction(client, key);
      return taskCount > 0 ? { taskCount, targetTime: nextTime } : { taskCount: 0 };
    });
  }

  async initializeTestServiceTimeSkipping(initialTime: number, enabled: boolean, reset: boolean): Promise<void> {
    this.host.assertStarted();
    await withPostgresTransaction(this.host.pool, async client => {
      await client.query(`INSERT INTO temporal_test_service_clock(
          singleton_id, is_enabled, lock_count, logical_time_ms, wall_time_at_logical_time_ms
        ) VALUES (1, $1, $2, $3, $3) ON CONFLICT (singleton_id) DO NOTHING`,
      [enabled, Number(enabled), initialTime]);
      if (!reset) {
        const state = await client.query<{ is_enabled: boolean }>(`SELECT is_enabled
          FROM temporal_test_service_clock WHERE singleton_id = 1 FOR UPDATE`);
        if (enabled && !state.rows[0]?.is_enabled) {
          await client.query(`UPDATE temporal_test_service_clock SET is_enabled = TRUE, lock_count = 1,
              logical_time_ms = $1, wall_time_at_logical_time_ms = $1 WHERE singleton_id = 1`, [initialTime]);
          await client.query('DELETE FROM temporal_test_service_sleeps');
        }
        return;
      }
      await client.query(`UPDATE temporal_test_service_clock SET is_enabled = $1, lock_count = $2,
          logical_time_ms = $3, wall_time_at_logical_time_ms = $3 WHERE singleton_id = 1`,
      [enabled, Number(enabled), initialTime]);
      await client.query('DELETE FROM temporal_test_service_sleeps');
    });
  }

  async getTestServiceTimeSkippingState(now: number): Promise<TestServiceTimeSkippingState | undefined> {
    this.host.assertStarted();
    const result = await this.host.pool.query<{
      is_enabled: boolean;
      lock_count: number;
      logical_time_ms: string | number;
      wall_time_at_logical_time_ms: string | number;
    }>(`SELECT is_enabled, lock_count, logical_time_ms, wall_time_at_logical_time_ms
      FROM temporal_test_service_clock WHERE singleton_id = 1`);
    const row = result.rows[0];
    if (!row) return undefined;
    const currentTime = numberValue(row.logical_time_ms) ?? 0;
    const wallTime = numberValue(row.wall_time_at_logical_time_ms) ?? now;
    return {
      enabled: row.is_enabled,
      lockCount: Number(row.lock_count),
      currentTime: currentTime + (Number(row.lock_count) > 0 ? Math.max(0, now - wallTime) : 0),
    };
  }

  async lockTestServiceTimeSkipping(now: number): Promise<TestServiceTimeSkippingState | undefined> {
    this.host.assertStarted();
    return withPostgresTransaction(this.host.pool, async client => {
      const result = await client.query<{
        is_enabled: boolean;
        lock_count: number;
        logical_time_ms: string | number;
        wall_time_at_logical_time_ms: string | number;
      }>(`SELECT is_enabled, lock_count, logical_time_ms, wall_time_at_logical_time_ms
        FROM temporal_test_service_clock WHERE singleton_id = 1 FOR UPDATE`);
      const row = result.rows[0];
      if (!row || !row.is_enabled) return undefined;
      const currentTime = (numberValue(row.logical_time_ms) ?? 0) +
        (Number(row.lock_count) > 0
          ? Math.max(0, now - (numberValue(row.wall_time_at_logical_time_ms) ?? now)) : 0);
      const lockCount = Number(row.lock_count) + 1;
      await client.query(`UPDATE temporal_test_service_clock SET lock_count = $1,
          logical_time_ms = $2, wall_time_at_logical_time_ms = $3 WHERE singleton_id = 1`,
      [lockCount, currentTime, now]);
      return { enabled: true, lockCount, currentTime };
    });
  }

  async unlockTestServiceTimeSkipping(now: number): Promise<TestServiceTimeSkippingState | undefined> {
    this.host.assertStarted();
    return withPostgresTransaction(this.host.pool, async client => {
      const result = await client.query<{
        is_enabled: boolean;
        lock_count: number;
        logical_time_ms: string | number;
        wall_time_at_logical_time_ms: string | number;
      }>(`SELECT is_enabled, lock_count, logical_time_ms, wall_time_at_logical_time_ms
        FROM temporal_test_service_clock WHERE singleton_id = 1 FOR UPDATE`);
      const row = result.rows[0];
      if (!row || !row.is_enabled || Number(row.lock_count) < 1) return undefined;
      const currentTime = (numberValue(row.logical_time_ms) ?? 0) +
        Math.max(0, now - (numberValue(row.wall_time_at_logical_time_ms) ?? now));
      const lockCount = Number(row.lock_count) - 1;
      await client.query(`UPDATE temporal_test_service_clock SET lock_count = $1,
          logical_time_ms = $2, wall_time_at_logical_time_ms = $3 WHERE singleton_id = 1`,
      [lockCount, currentTime, now]);
      return { enabled: true, lockCount, currentTime };
    });
  }

  async advanceTestServiceTimeSkipping(targetTime: number, now: number): Promise<TestServiceTimeSkippingState | undefined> {
    this.host.assertStarted();
    return withPostgresTransaction(this.host.pool, async client => {
      const result = await client.query<{
        is_enabled: boolean;
        lock_count: number;
        logical_time_ms: string | number;
        wall_time_at_logical_time_ms: string | number;
      }>(`SELECT is_enabled, lock_count, logical_time_ms, wall_time_at_logical_time_ms
        FROM temporal_test_service_clock WHERE singleton_id = 1 FOR UPDATE`);
      const row = result.rows[0];
      if (!row || !row.is_enabled) return undefined;
      const lockCount = Number(row.lock_count);
      const currentTime = (numberValue(row.logical_time_ms) ?? 0) +
        (lockCount > 0 ? Math.max(0, now - (numberValue(row.wall_time_at_logical_time_ms) ?? now)) : 0);
      if (lockCount > 0) return { enabled: true, lockCount, currentTime };
      const nextTime = Math.max(currentTime, targetTime);
      await client.query(`UPDATE temporal_test_service_clock SET logical_time_ms = $1,
          wall_time_at_logical_time_ms = $2 WHERE singleton_id = 1`, [nextTime, now]);
      return { enabled: true, lockCount, currentTime: nextTime };
    });
  }

  async createTestServiceSleep(
    id: string,
    durationMs: number,
    now: number,
    unlockTimeSkipping: boolean,
  ): Promise<TestServiceSleepRegistration | undefined> {
    this.host.assertStarted();
    return withPostgresTransaction(this.host.pool, async client => {
      const result = await client.query<{
        is_enabled: boolean;
        lock_count: number;
        logical_time_ms: string | number;
        wall_time_at_logical_time_ms: string | number;
      }>(`SELECT is_enabled, lock_count, logical_time_ms, wall_time_at_logical_time_ms
        FROM temporal_test_service_clock WHERE singleton_id = 1 FOR UPDATE`);
      const row = result.rows[0];
      if (!row || !row.is_enabled || (unlockTimeSkipping && Number(row.lock_count) < 1)) return undefined;
      const currentTime = (numberValue(row.logical_time_ms) ?? 0) +
        (Number(row.lock_count) > 0
          ? Math.max(0, now - (numberValue(row.wall_time_at_logical_time_ms) ?? now)) : 0);
      const lockCount = Number(row.lock_count) - Number(unlockTimeSkipping);
      if (unlockTimeSkipping) {
        await client.query(`UPDATE temporal_test_service_clock SET lock_count = $1,
            logical_time_ms = $2, wall_time_at_logical_time_ms = $3 WHERE singleton_id = 1`,
        [lockCount, currentTime, now]);
      }
      const targetTime = currentTime + durationMs;
      await client.query(`INSERT INTO temporal_test_service_sleeps(sleep_id, target_time) VALUES ($1, $2)`,
        [id, targetTime]);
      return { targetTime, state: { enabled: true, lockCount, currentTime } };
    });
  }

  async registerTestServiceSleep(
    id: string,
    targetTime: number,
    now: number,
  ): Promise<TestServiceTimeSkippingState | undefined> {
    this.host.assertStarted();
    return withPostgresTransaction(this.host.pool, async client => {
      const result = await client.query<{
        is_enabled: boolean;
        lock_count: number;
        logical_time_ms: string | number;
        wall_time_at_logical_time_ms: string | number;
      }>(`SELECT is_enabled, lock_count, logical_time_ms, wall_time_at_logical_time_ms
        FROM temporal_test_service_clock WHERE singleton_id = 1 FOR UPDATE`);
      const row = result.rows[0];
      if (!row || !row.is_enabled) return undefined;
      const currentTime = (numberValue(row.logical_time_ms) ?? 0) +
        (Number(row.lock_count) > 0
          ? Math.max(0, now - (numberValue(row.wall_time_at_logical_time_ms) ?? now)) : 0);
      await client.query(`INSERT INTO temporal_test_service_sleeps(sleep_id, target_time) VALUES ($1, $2)`,
        [id, targetTime]);
      return { enabled: true, lockCount: Number(row.lock_count), currentTime };
    });
  }

  async removeTestServiceSleep(id: string): Promise<void> {
    this.host.assertStarted();
    await this.host.pool.query('DELETE FROM temporal_test_service_sleeps WHERE sleep_id = $1', [id]);
  }

  async nextTestServiceSleepTarget(): Promise<number | undefined> {
    this.host.assertStarted();
    const result = await this.host.pool.query<{ target_time: string | number | null }>(
      'SELECT MIN(target_time) AS target_time FROM temporal_test_service_sleeps');
    const targetTime = numberValue(result.rows[0]?.target_time);
    return targetTime ?? undefined;
  }
}
