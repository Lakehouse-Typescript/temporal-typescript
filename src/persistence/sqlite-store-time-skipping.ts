/**
 * Time skipping: the per-workflow time-skipping index used to advance timers in tests, and the test
 * service's virtual clock, its lock count and registered sleeps. Each read-modify-write of the
 * clock or the time-skipping index runs in its own transaction.
 */
import type { WorkflowKey, WorkflowRecord } from '../domain.js';
import type {
  WorkflowTimeSkippingAdvanceResult,
  TestServiceTimeSkippingState,
  TestServiceSleepRegistration,
} from './store.js';
import { type WorkflowRow, workflowRecord } from './sqlite-store-rows.js';
import type { SQLiteEventStoreHost } from './sqlite-store-host.js';

/** Members of the owning store that this component reads; see SQLiteEventStoreHost. */
export type SQLiteTimeSkippingStoreHost = Pick<SQLiteEventStoreHost,
  'db' | 'queueWorkflowReplicationInsideTransaction' | 'assertNamespaceCanProgress'
>;

export class SQLiteTimeSkippingStore {
  constructor(private readonly host: SQLiteTimeSkippingStoreHost) {}

  listTimeSkippingWorkflows(_ownedOnly = true): WorkflowRecord[] {
    const rows = this.host.db.prepare(`SELECT executions.* FROM workflow_time_skipping AS skipping
      JOIN workflow_executions AS executions
        ON executions.namespace_id = skipping.namespace_id
        AND executions.workflow_id = skipping.workflow_id
        AND executions.run_id = skipping.run_id
      WHERE executions.status = 'running'
      ORDER BY executions.namespace_id, executions.workflow_id, executions.run_id`).all() as WorkflowRow[];
    return rows.map(workflowRecord);
  }

  removeTimeSkippingWorkflow(key: WorkflowKey): void {
    this.host.db.prepare(`DELETE FROM workflow_time_skipping
      WHERE namespace_id = ? AND workflow_id = ? AND run_id = ?`)
      .run(key.namespaceId, key.workflowId, key.runId);
  }

  hasWorkflowInFlightTasks(
    key: WorkflowKey,
    upToTime = Date.now(),
    allowWorkflowStartBackoff = false,
  ): boolean {
    return Boolean(this.host.db.prepare(`SELECT 1 FROM tasks AS task
      WHERE task.namespace_id = ? AND task.workflow_id = ? AND task.run_id = ?
        AND ((task.task_kind NOT IN ('timer', 'timeout', 'activity', 'workflow') AND task.state IN ('queued', 'leased')) OR
          (task.task_kind = 'activity' AND task.state = 'leased') OR
          (task.task_kind = 'activity' AND task.state = 'queued' AND (
            task.available_at <= ? OR
            NOT EXISTS (
              SELECT 1 FROM activity_execution_states AS activity_state
              WHERE activity_state.namespace_id = task.namespace_id
                AND activity_state.workflow_id = task.workflow_id
                AND activity_state.run_id = task.run_id
                AND activity_state.scheduled_event_id = task.scheduled_event_id
                AND json_extract(activity_state.state_json, '$.state') = 'scheduled'
                AND CAST(json_extract(activity_state.state_json, '$.attempt') AS INTEGER) > 1
                AND CAST(COALESCE(
                  json_extract(activity_state.state_json, '$.currentAttemptScheduledTime'),
                  json_extract(activity_state.state_json, '$.nextAttemptScheduleTime')
                ) AS INTEGER) = task.available_at
            ) OR EXISTS (
              SELECT 1 FROM activity_pause_states AS activity_pause
              WHERE activity_pause.namespace_id = task.namespace_id
                AND activity_pause.workflow_id = task.workflow_id
                AND activity_pause.run_id = task.run_id
                AND activity_pause.scheduled_event_id = task.scheduled_event_id
                AND activity_pause.paused = 1
            )
          )) OR
          (task.task_kind = 'workflow' AND task.state = 'leased') OR
          (task.task_kind = 'workflow' AND task.state = 'queued' AND
            (task.available_at <= ? OR ? = 0)) OR
          (task.task_kind IN ('timer', 'timeout') AND task.state = 'leased') OR
          (task.task_kind IN ('timer', 'timeout') AND task.state = 'queued' AND task.available_at <= ?))
      LIMIT 1`).get(key.namespaceId, key.workflowId, key.runId,
      upToTime, upToTime, Number(allowWorkflowStartBackoff), upToTime));
  }

  advanceWorkflowTimeSkippingTasks(
    key: WorkflowKey,
    targetTime: number,
    now: number,
    requireTestServiceTimeSkippingUnlocked = false,
    allowWorkflowStartBackoff = false,
    allowWorkflowTimeoutSkipping = !allowWorkflowStartBackoff,
  ): WorkflowTimeSkippingAdvanceResult {
    const transaction = this.host.db.transaction(() => {
      this.host.assertNamespaceCanProgress(key.namespaceId);
      if (requireTestServiceTimeSkippingUnlocked) {
        const lock = this.host.db.prepare('SELECT is_enabled, lock_count FROM temporal_test_service_clock WHERE singleton_id = 1')
          .get() as { is_enabled: number; lock_count: number } | undefined;
        if (!lock || (lock.is_enabled !== 0 && lock.lock_count > 0)) return { taskCount: 0 };
      }
      const next = this.host.db.prepare(`SELECT MIN(available_at) AS available_at FROM tasks
        WHERE namespace_id = ? AND workflow_id = ? AND run_id = ? AND state = 'queued'
          AND available_at > ? AND available_at <= ? AND (task_kind = 'timer' OR
            (task_kind = 'timeout' AND timeout_type IN ('workflow-run', 'workflow-execution') AND ? = 1) OR
            (task_kind = 'workflow' AND ? = 1) OR
            (task_kind = 'activity' AND EXISTS (
              SELECT 1 FROM activity_execution_states AS activity_state
              WHERE activity_state.namespace_id = tasks.namespace_id
                AND activity_state.workflow_id = tasks.workflow_id
                AND activity_state.run_id = tasks.run_id
                AND activity_state.scheduled_event_id = tasks.scheduled_event_id
                AND json_extract(activity_state.state_json, '$.state') = 'scheduled'
                AND CAST(json_extract(activity_state.state_json, '$.attempt') AS INTEGER) > 1
                AND CAST(COALESCE(
                  json_extract(activity_state.state_json, '$.currentAttemptScheduledTime'),
                  json_extract(activity_state.state_json, '$.nextAttemptScheduleTime')
                ) AS INTEGER) = tasks.available_at
            ) AND NOT EXISTS (
              SELECT 1 FROM activity_pause_states AS activity_pause
              WHERE activity_pause.namespace_id = tasks.namespace_id
                AND activity_pause.workflow_id = tasks.workflow_id
                AND activity_pause.run_id = tasks.run_id
                AND activity_pause.scheduled_event_id = tasks.scheduled_event_id
                AND activity_pause.paused = 1
            )))`)
        .get(key.namespaceId, key.workflowId, key.runId, now, targetTime,
          Number(allowWorkflowTimeoutSkipping), Number(allowWorkflowStartBackoff)) as { available_at: number | null };
      if (next.available_at === null) return { taskCount: 0 };
      const result = this.host.db.prepare(`UPDATE tasks SET available_at = ?
        WHERE namespace_id = ? AND workflow_id = ? AND run_id = ? AND state = 'queued'
          AND available_at = ? AND (task_kind = 'timer' OR
            (task_kind = 'timeout' AND timeout_type IN ('workflow-run', 'workflow-execution') AND ? = 1) OR
            (task_kind = 'workflow' AND ? = 1) OR
            (task_kind = 'activity' AND EXISTS (
              SELECT 1 FROM activity_execution_states AS activity_state
              WHERE activity_state.namespace_id = tasks.namespace_id
                AND activity_state.workflow_id = tasks.workflow_id
                AND activity_state.run_id = tasks.run_id
                AND activity_state.scheduled_event_id = tasks.scheduled_event_id
                AND json_extract(activity_state.state_json, '$.state') = 'scheduled'
                AND CAST(json_extract(activity_state.state_json, '$.attempt') AS INTEGER) > 1
                AND CAST(COALESCE(
                  json_extract(activity_state.state_json, '$.currentAttemptScheduledTime'),
                  json_extract(activity_state.state_json, '$.nextAttemptScheduleTime')
                ) AS INTEGER) = tasks.available_at
            ) AND NOT EXISTS (
              SELECT 1 FROM activity_pause_states AS activity_pause
              WHERE activity_pause.namespace_id = tasks.namespace_id
                AND activity_pause.workflow_id = tasks.workflow_id
                AND activity_pause.run_id = tasks.run_id
                AND activity_pause.scheduled_event_id = tasks.scheduled_event_id
                AND activity_pause.paused = 1
            )))`)
        .run(now, key.namespaceId, key.workflowId, key.runId, next.available_at,
          Number(allowWorkflowTimeoutSkipping), Number(allowWorkflowStartBackoff));
      if (result.changes > 0) this.host.queueWorkflowReplicationInsideTransaction(key);
      return result.changes > 0 ? { taskCount: result.changes, targetTime: next.available_at } : { taskCount: 0 };
    });
    return transaction();
  }

  initializeTestServiceTimeSkipping(initialTime: number, enabled: boolean, reset: boolean): void {
    const transaction = this.host.db.transaction(() => {
      this.host.db.prepare(`INSERT INTO temporal_test_service_clock(
          singleton_id, is_enabled, lock_count, logical_time_ms, wall_time_at_logical_time_ms
        ) VALUES (1, ?, ?, ?, ?) ON CONFLICT(singleton_id) DO NOTHING`)
        .run(Number(enabled), Number(enabled), initialTime, initialTime);
      if (!reset) {
        const state = this.host.db.prepare(`SELECT is_enabled FROM temporal_test_service_clock WHERE singleton_id = 1`)
          .get() as { is_enabled: number } | undefined;
        if (enabled && state?.is_enabled === 0) {
          this.host.db.prepare(`UPDATE temporal_test_service_clock SET is_enabled = 1, lock_count = 1,
              logical_time_ms = ?, wall_time_at_logical_time_ms = ? WHERE singleton_id = 1`)
            .run(initialTime, initialTime);
          this.host.db.prepare('DELETE FROM temporal_test_service_sleeps').run();
        }
        return;
      }
      this.host.db.prepare(`UPDATE temporal_test_service_clock SET is_enabled = ?, lock_count = ?,
          logical_time_ms = ?, wall_time_at_logical_time_ms = ? WHERE singleton_id = 1`)
        .run(Number(enabled), Number(enabled), initialTime, initialTime);
      this.host.db.prepare('DELETE FROM temporal_test_service_sleeps').run();
    });
    transaction();
  }

  getTestServiceTimeSkippingState(now: number): TestServiceTimeSkippingState | undefined {
    const row = this.host.db.prepare(`SELECT is_enabled, lock_count, logical_time_ms, wall_time_at_logical_time_ms
      FROM temporal_test_service_clock WHERE singleton_id = 1`)
      .get() as { is_enabled: number; lock_count: number; logical_time_ms: number; wall_time_at_logical_time_ms: number } | undefined;
    if (!row) return undefined;
    return {
      enabled: row.is_enabled !== 0,
      lockCount: row.lock_count,
      currentTime: row.logical_time_ms + (row.lock_count > 0 ? Math.max(0, now - row.wall_time_at_logical_time_ms) : 0),
    };
  }

  lockTestServiceTimeSkipping(now: number): TestServiceTimeSkippingState | undefined {
    const transaction = this.host.db.transaction(() => {
      const row = this.host.db.prepare(`SELECT is_enabled, lock_count, logical_time_ms, wall_time_at_logical_time_ms
        FROM temporal_test_service_clock WHERE singleton_id = 1`)
        .get() as { is_enabled: number; lock_count: number; logical_time_ms: number; wall_time_at_logical_time_ms: number } | undefined;
      if (!row || row.is_enabled === 0) return undefined;
      const currentTime = row.logical_time_ms + (row.lock_count > 0 ? Math.max(0, now - row.wall_time_at_logical_time_ms) : 0);
      const lockCount = row.lock_count + 1;
      this.host.db.prepare(`UPDATE temporal_test_service_clock SET lock_count = ?, logical_time_ms = ?,
          wall_time_at_logical_time_ms = ? WHERE singleton_id = 1`)
        .run(lockCount, currentTime, now);
      return { enabled: true, lockCount, currentTime };
    });
    return transaction();
  }

  unlockTestServiceTimeSkipping(now: number): TestServiceTimeSkippingState | undefined {
    const transaction = this.host.db.transaction(() => {
      const row = this.host.db.prepare(`SELECT is_enabled, lock_count, logical_time_ms, wall_time_at_logical_time_ms
        FROM temporal_test_service_clock WHERE singleton_id = 1`)
        .get() as { is_enabled: number; lock_count: number; logical_time_ms: number; wall_time_at_logical_time_ms: number } | undefined;
      if (!row || row.is_enabled === 0 || row.lock_count < 1) return undefined;
      const currentTime = row.logical_time_ms + (row.lock_count > 0 ? Math.max(0, now - row.wall_time_at_logical_time_ms) : 0);
      const lockCount = row.lock_count - 1;
      this.host.db.prepare(`UPDATE temporal_test_service_clock SET lock_count = ?, logical_time_ms = ?,
          wall_time_at_logical_time_ms = ? WHERE singleton_id = 1`)
        .run(lockCount, currentTime, now);
      return { enabled: true, lockCount, currentTime };
    });
    return transaction();
  }

  advanceTestServiceTimeSkipping(targetTime: number, now: number): TestServiceTimeSkippingState | undefined {
    const transaction = this.host.db.transaction(() => {
      const row = this.host.db.prepare(`SELECT is_enabled, lock_count, logical_time_ms, wall_time_at_logical_time_ms
        FROM temporal_test_service_clock WHERE singleton_id = 1`)
        .get() as { is_enabled: number; lock_count: number; logical_time_ms: number; wall_time_at_logical_time_ms: number } | undefined;
      if (!row || row.is_enabled === 0) return undefined;
      const currentTime = row.logical_time_ms + (row.lock_count > 0 ? Math.max(0, now - row.wall_time_at_logical_time_ms) : 0);
      if (row.lock_count > 0) return { enabled: true, lockCount: row.lock_count, currentTime };
      const nextTime = Math.max(currentTime, targetTime);
      this.host.db.prepare(`UPDATE temporal_test_service_clock SET logical_time_ms = ?,
          wall_time_at_logical_time_ms = ? WHERE singleton_id = 1`)
        .run(nextTime, now);
      return { enabled: true, lockCount: row.lock_count, currentTime: nextTime };
    });
    return transaction();
  }

  createTestServiceSleep(
    id: string,
    durationMs: number,
    now: number,
    unlockTimeSkipping: boolean,
  ): TestServiceSleepRegistration | undefined {
    const transaction = this.host.db.transaction(() => {
      const row = this.host.db.prepare(`SELECT is_enabled, lock_count, logical_time_ms, wall_time_at_logical_time_ms
        FROM temporal_test_service_clock WHERE singleton_id = 1`)
        .get() as { is_enabled: number; lock_count: number; logical_time_ms: number; wall_time_at_logical_time_ms: number } | undefined;
      if (!row || row.is_enabled === 0 || (unlockTimeSkipping && row.lock_count < 1)) return undefined;
      const currentTime = row.logical_time_ms + (row.lock_count > 0 ? Math.max(0, now - row.wall_time_at_logical_time_ms) : 0);
      const lockCount = row.lock_count - Number(unlockTimeSkipping);
      if (unlockTimeSkipping) {
        this.host.db.prepare(`UPDATE temporal_test_service_clock SET lock_count = ?, logical_time_ms = ?,
            wall_time_at_logical_time_ms = ? WHERE singleton_id = 1`)
          .run(lockCount, currentTime, now);
      }
      const targetTime = currentTime + durationMs;
      this.host.db.prepare(`INSERT INTO temporal_test_service_sleeps(sleep_id, target_time) VALUES (?, ?)`)
        .run(id, targetTime);
      return { targetTime, state: { enabled: true, lockCount, currentTime } };
    });
    return transaction();
  }

  registerTestServiceSleep(id: string, targetTime: number, now: number): TestServiceTimeSkippingState | undefined {
    const transaction = this.host.db.transaction(() => {
      const row = this.host.db.prepare(`SELECT is_enabled, lock_count, logical_time_ms, wall_time_at_logical_time_ms
        FROM temporal_test_service_clock WHERE singleton_id = 1`)
        .get() as { is_enabled: number; lock_count: number; logical_time_ms: number; wall_time_at_logical_time_ms: number } | undefined;
      if (!row || row.is_enabled === 0) return undefined;
      const currentTime = row.logical_time_ms + (row.lock_count > 0 ? Math.max(0, now - row.wall_time_at_logical_time_ms) : 0);
      this.host.db.prepare(`INSERT INTO temporal_test_service_sleeps(sleep_id, target_time) VALUES (?, ?)`)
        .run(id, targetTime);
      return { enabled: true, lockCount: row.lock_count, currentTime };
    });
    return transaction();
  }

  removeTestServiceSleep(id: string): void {
    this.host.db.prepare('DELETE FROM temporal_test_service_sleeps WHERE sleep_id = ?').run(id);
  }

  nextTestServiceSleepTarget(): number | undefined {
    const row = this.host.db.prepare('SELECT MIN(target_time) AS target_time FROM temporal_test_service_sleeps')
      .get() as { target_time: number | null };
    return row.target_time ?? undefined;
  }
}
