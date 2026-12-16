/**
 * Persistence of Temporal Schedules: create, read, list, count, update, list due schedules, delete.
 *
 * Invariants: mutations run in a transaction after assertNamespaceCanProgress. claimDueSchedules
 * only reads due schedules of namespaces active in this cluster; it takes no lease.
 */
import { scheduleIsPaused } from './schedule-query.js';
import type { ScheduleRecord } from '../domain.js';
import type { SQLiteEventStoreHost } from './sqlite-store-host.js';

export interface ScheduleRow {
  namespace_id: string;
  schedule_id: string;
  schedule_data: Buffer;
  paused: number | null;
  info_data: Buffer;
  memo_data: Buffer;
  search_attributes_data: Buffer;
  conflict_token: Buffer;
  next_scheduled_time: number | null;
  next_scheduled_action_time: number | null;
  next_action_time: number | null;
  buffered_time: number | null;
  buffered_scheduled_time: number | null;
  manual_actions_data: string;
  action_count: number;
  created_at: number;
  updated_at: number;
}

/** Members of the owning store that this component reads; see SQLiteEventStoreHost. */
export type SQLiteScheduleStoreHost = Pick<SQLiteEventStoreHost,
  'db' | 'localClusterName' | 'queueNamespaceReplicationInsideTransaction' | 'assertNamespaceCanProgress'
>;

export class SQLiteScheduleStore {
  constructor(private readonly host: SQLiteScheduleStoreHost) {}

  createSchedule(schedule: ScheduleRecord): boolean {
    return this.host.db.transaction(() => {
      this.host.assertNamespaceCanProgress(schedule.namespaceId);
      const result = this.host.db.prepare(`
        INSERT INTO schedules(namespace_id, schedule_id, schedule_data, paused, info_data, memo_data, search_attributes_data,
          conflict_token, next_scheduled_time, next_scheduled_action_time, next_action_time, buffered_time,
          buffered_scheduled_time, manual_actions_data, action_count, created_at, updated_at)
        VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
        ON CONFLICT(namespace_id, schedule_id) DO NOTHING
      `).run(schedule.namespaceId, schedule.scheduleId, Buffer.from(schedule.scheduleData),
        Number(scheduleIsPaused(schedule.scheduleData)), Buffer.from(schedule.infoData), Buffer.from(schedule.memoData),
        Buffer.from(schedule.searchAttributesData), Buffer.from(schedule.conflictToken),
        schedule.nextScheduledTime, schedule.nextScheduledActionTime, schedule.nextActionTime, schedule.bufferedTime,
        schedule.bufferedScheduledTime, schedule.manualActionsData,
        schedule.actionCount, schedule.createdAt, schedule.updatedAt);
      if (result.changes) this.host.queueNamespaceReplicationInsideTransaction(schedule.namespaceId);
      return result.changes > 0;
    })();
  }

  getSchedule(namespaceId: string, scheduleId: string): ScheduleRecord | undefined {
    const row = this.host.db.prepare('SELECT * FROM schedules WHERE namespace_id = ? AND schedule_id = ?')
      .get(namespaceId, scheduleId) as ScheduleRow | undefined;
    return row ? this.scheduleRecord(row) : undefined;
  }

  listSchedules(namespaceId: string, pageSize: number, offset: number): ScheduleRecord[] {
    return (this.host.db.prepare(`SELECT * FROM schedules WHERE namespace_id = ? ORDER BY schedule_id LIMIT ? OFFSET ?`)
      .all(namespaceId, pageSize, offset) as ScheduleRow[]).map(row => this.scheduleRecord(row));
  }

  listSchedulesAfter(namespaceId: string, pageSize: number, afterScheduleId?: string): ScheduleRecord[] {
    const rows = afterScheduleId === undefined
      ? this.host.db.prepare(`SELECT * FROM schedules WHERE namespace_id = ? ORDER BY schedule_id LIMIT ?`)
        .all(namespaceId, pageSize)
      : this.host.db.prepare(`SELECT * FROM schedules WHERE namespace_id = ? AND schedule_id > ? ORDER BY schedule_id LIMIT ?`)
        .all(namespaceId, afterScheduleId, pageSize);
    return (rows as ScheduleRow[]).map(row => this.scheduleRecord(row));
  }

  listSchedulesByPaused(namespaceId: string, paused: boolean, pageSize: number, offset: number): ScheduleRecord[] {
    return (this.host.db.prepare(`SELECT * FROM schedules WHERE namespace_id = ? AND paused = ?
      ORDER BY schedule_id LIMIT ? OFFSET ?`).all(namespaceId, Number(paused), pageSize, offset) as ScheduleRow[])
      .map(row => this.scheduleRecord(row));
  }

  listSchedulesByPausedAfter(namespaceId: string, paused: boolean, pageSize: number, afterScheduleId?: string): ScheduleRecord[] {
    const rows = afterScheduleId === undefined
      ? this.host.db.prepare(`SELECT * FROM schedules WHERE namespace_id = ? AND paused = ? ORDER BY schedule_id LIMIT ?`)
        .all(namespaceId, Number(paused), pageSize)
      : this.host.db.prepare(`SELECT * FROM schedules WHERE namespace_id = ? AND paused = ? AND schedule_id > ? ORDER BY schedule_id LIMIT ?`)
        .all(namespaceId, Number(paused), afterScheduleId, pageSize);
    return (rows as ScheduleRow[]).map(row => this.scheduleRecord(row));
  }

  countSchedules(namespaceId: string): number {
    const row = this.host.db.prepare('SELECT COUNT(*) AS count FROM schedules WHERE namespace_id = ?').get(namespaceId) as { count: number };
    return row.count;
  }

  countSchedulesByPaused(namespaceId: string, paused: boolean): number {
    const row = this.host.db.prepare(`SELECT COUNT(*) AS count FROM schedules WHERE namespace_id = ? AND paused = ?`)
      .get(namespaceId, Number(paused)) as { count: number };
    return row.count;
  }

  updateSchedule(schedule: ScheduleRecord, expectedConflictToken: Uint8Array): boolean {
    return this.host.db.transaction(() => {
      this.host.assertNamespaceCanProgress(schedule.namespaceId);
      const result = this.host.db.prepare(`
        UPDATE schedules SET schedule_data = ?, paused = ?, info_data = ?, memo_data = ?, search_attributes_data = ?, conflict_token = ?,
          next_scheduled_time = ?, next_scheduled_action_time = ?, next_action_time = ?, buffered_time = ?,
          buffered_scheduled_time = ?, manual_actions_data = ?, action_count = ?, updated_at = ?
        WHERE namespace_id = ? AND schedule_id = ? AND conflict_token = ?
      `).run(Buffer.from(schedule.scheduleData), Number(scheduleIsPaused(schedule.scheduleData)),
        Buffer.from(schedule.infoData), Buffer.from(schedule.memoData),
        Buffer.from(schedule.searchAttributesData), Buffer.from(schedule.conflictToken), schedule.nextScheduledTime,
        schedule.nextScheduledActionTime, schedule.nextActionTime, schedule.bufferedTime, schedule.bufferedScheduledTime,
        schedule.manualActionsData,
        schedule.actionCount, schedule.updatedAt,
        schedule.namespaceId, schedule.scheduleId,
        Buffer.from(expectedConflictToken));
      if (result.changes) this.host.queueNamespaceReplicationInsideTransaction(schedule.namespaceId);
      return result.changes > 0;
    })();
  }

  claimDueSchedules(now: number, pageSize: number): ScheduleRecord[] {
    return (this.host.db.prepare(`SELECT schedules.* FROM schedules JOIN namespaces ON namespaces.id = schedules.namespace_id
      WHERE namespaces.state IN (1, 2) AND namespaces.active_cluster_name = ?
        AND next_action_time IS NOT NULL AND next_action_time <= ?
      ORDER BY next_action_time, namespace_id, schedule_id LIMIT ?`)
      .all(this.host.localClusterName, now, pageSize) as ScheduleRow[]).map(row => this.scheduleRecord(row));
  }

  deleteSchedule(namespaceId: string, scheduleId: string, expectedConflictToken?: Uint8Array): boolean {
    return this.host.db.transaction(() => {
      this.host.assertNamespaceCanProgress(namespaceId);
      const deleted = expectedConflictToken === undefined
        ? this.host.db.prepare('DELETE FROM schedules WHERE namespace_id = ? AND schedule_id = ?')
          .run(namespaceId, scheduleId).changes > 0
        : this.host.db.prepare('DELETE FROM schedules WHERE namespace_id = ? AND schedule_id = ? AND conflict_token = ?')
          .run(namespaceId, scheduleId, Buffer.from(expectedConflictToken)).changes > 0;
      if (deleted) this.host.queueNamespaceReplicationInsideTransaction(namespaceId);
      return deleted;
    })();
  }

  private scheduleRecord(row: ScheduleRow): ScheduleRecord {
    return {
      namespaceId: row.namespace_id,
      scheduleId: row.schedule_id,
      scheduleData: new Uint8Array(row.schedule_data),
      paused: row.paused === 1,
      infoData: new Uint8Array(row.info_data),
      memoData: new Uint8Array(row.memo_data),
      searchAttributesData: new Uint8Array(row.search_attributes_data),
      conflictToken: new Uint8Array(row.conflict_token),
      nextScheduledTime: row.next_scheduled_time,
      nextScheduledActionTime: row.next_scheduled_action_time,
      nextActionTime: row.next_action_time,
      bufferedTime: row.buffered_time,
      bufferedScheduledTime: row.buffered_scheduled_time,
      manualActionsData: row.manual_actions_data,
      actionCount: row.action_count,
      createdAt: row.created_at,
      updatedAt: row.updated_at,
    };
  }
}
