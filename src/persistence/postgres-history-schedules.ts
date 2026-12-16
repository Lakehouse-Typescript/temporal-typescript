/**
 * Persistence of Temporal Schedules: create, read, list, count, update, list due schedules, delete.
 *
 * Invariants: mutations run in their own transaction, first check that the namespace can make
 * progress (assertNamespaceCanProgress locks the namespace row), and queue the namespace's
 * replication record in the same transaction. claimDueSchedules only reads due schedules of
 * namespaces active in this cluster; it takes no lease. Not shard-fenced.
 */
import type { ScheduleRecord } from '../domain.js';
import { scheduleIsPaused } from './schedule-query.js';
import { withPostgresTransaction } from './postgres.js';
import { numberValue } from './postgres-history-rows.js';
import type { PostgresHistoryStoreHost } from './postgres-history-store-host.js';

export interface ScheduleRow {
  namespace_id: string;
  schedule_id: string;
  schedule_data: Buffer;
  paused: string | number | null;
  info_data: Buffer;
  memo_data: Buffer;
  search_attributes_data: Buffer;
  conflict_token: Buffer;
  next_scheduled_time: string | number | null;
  next_scheduled_action_time: string | number | null;
  next_action_time: string | number | null;
  buffered_time: string | number | null;
  buffered_scheduled_time: string | number | null;
  manual_actions_data: string;
  action_count: string | number;
  created_at: string | number;
  updated_at: string | number;
}

export function scheduleRecord(row: ScheduleRow): ScheduleRecord {
  return {
    namespaceId: row.namespace_id,
    scheduleId: row.schedule_id,
    scheduleData: new Uint8Array(row.schedule_data),
    paused: Number(row.paused) === 1,
    infoData: new Uint8Array(row.info_data),
    memoData: new Uint8Array(row.memo_data),
    searchAttributesData: new Uint8Array(row.search_attributes_data),
    conflictToken: new Uint8Array(row.conflict_token),
    nextScheduledTime: numberValue(row.next_scheduled_time),
    nextScheduledActionTime: numberValue(row.next_scheduled_action_time),
    nextActionTime: numberValue(row.next_action_time),
    bufferedTime: numberValue(row.buffered_time),
    bufferedScheduledTime: numberValue(row.buffered_scheduled_time),
    manualActionsData: row.manual_actions_data,
    actionCount: Number(row.action_count),
    createdAt: Number(row.created_at),
    updatedAt: Number(row.updated_at),
  };
}

/** Members of the owning store that this component reads; see PostgresHistoryStoreHost. */
export type PostgresScheduleStoreHost = Pick<PostgresHistoryStoreHost,
  'localClusterName' | 'pool' | 'queueNamespaceReplicationInsideTransaction' | 'assertNamespaceCanProgress'
  | 'assertStarted'
>;

export class PostgresScheduleStore {
  constructor(private readonly host: PostgresScheduleStoreHost) {}

  async createSchedule(schedule: ScheduleRecord): Promise<boolean> {
    this.host.assertStarted();
    return withPostgresTransaction(this.host.pool, async client => {
      await this.host.assertNamespaceCanProgress(client, schedule.namespaceId);
      const result = await client.query(`INSERT INTO schedules(
          namespace_id, schedule_id, schedule_data, paused, info_data, memo_data, search_attributes_data,
          conflict_token, next_scheduled_time, next_scheduled_action_time, next_action_time, buffered_time,
          buffered_scheduled_time, manual_actions_data, action_count, created_at, updated_at
        ) VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12, $13, $14, $15, $16, $17)
        ON CONFLICT(namespace_id, schedule_id) DO NOTHING`, [
        schedule.namespaceId,
        schedule.scheduleId,
        Buffer.from(schedule.scheduleData),
        Number(scheduleIsPaused(schedule.scheduleData)),
        Buffer.from(schedule.infoData),
        Buffer.from(schedule.memoData),
        Buffer.from(schedule.searchAttributesData),
        Buffer.from(schedule.conflictToken),
        schedule.nextScheduledTime,
        schedule.nextScheduledActionTime,
        schedule.nextActionTime,
        schedule.bufferedTime,
        schedule.bufferedScheduledTime,
        schedule.manualActionsData,
        schedule.actionCount,
        schedule.createdAt,
        schedule.updatedAt,
      ]);
      if (result.rowCount) await this.host.queueNamespaceReplicationInsideTransaction(client, schedule.namespaceId);
      return result.rowCount === 1;
    });
  }

  async getSchedule(namespaceId: string, scheduleId: string): Promise<ScheduleRecord | undefined> {
    this.host.assertStarted();
    const result = await this.host.pool.query<ScheduleRow>(
      'SELECT * FROM schedules WHERE namespace_id = $1 AND schedule_id = $2', [namespaceId, scheduleId]);
    return result.rows[0] ? scheduleRecord(result.rows[0]) : undefined;
  }

  async listSchedules(namespaceId: string, pageSize: number, offset: number): Promise<ScheduleRecord[]> {
    this.host.assertStarted();
    const result = await this.host.pool.query<ScheduleRow>(`SELECT * FROM schedules
      WHERE namespace_id = $1 ORDER BY schedule_id LIMIT $2 OFFSET $3`, [namespaceId, pageSize, offset]);
    return result.rows.map(scheduleRecord);
  }

  async listSchedulesAfter(namespaceId: string, pageSize: number, afterScheduleId?: string): Promise<ScheduleRecord[]> {
    this.host.assertStarted();
    const result = afterScheduleId === undefined
      ? await this.host.pool.query<ScheduleRow>(`SELECT * FROM schedules
          WHERE namespace_id = $1 ORDER BY schedule_id LIMIT $2`, [namespaceId, pageSize])
      : await this.host.pool.query<ScheduleRow>(`SELECT * FROM schedules
          WHERE namespace_id = $1 AND schedule_id > $2 ORDER BY schedule_id LIMIT $3`,
      [namespaceId, afterScheduleId, pageSize]);
    return result.rows.map(scheduleRecord);
  }

  async listSchedulesByPaused(namespaceId: string, paused: boolean, pageSize: number, offset: number): Promise<ScheduleRecord[]> {
    this.host.assertStarted();
    const result = await this.host.pool.query<ScheduleRow>(`SELECT * FROM schedules
      WHERE namespace_id = $1 AND paused = $2 ORDER BY schedule_id LIMIT $3 OFFSET $4`,
    [namespaceId, Number(paused), pageSize, offset]);
    return result.rows.map(scheduleRecord);
  }

  async listSchedulesByPausedAfter(
    namespaceId: string,
    paused: boolean,
    pageSize: number,
    afterScheduleId?: string,
  ): Promise<ScheduleRecord[]> {
    this.host.assertStarted();
    const result = afterScheduleId === undefined
      ? await this.host.pool.query<ScheduleRow>(`SELECT * FROM schedules
          WHERE namespace_id = $1 AND paused = $2 ORDER BY schedule_id LIMIT $3`,
      [namespaceId, Number(paused), pageSize])
      : await this.host.pool.query<ScheduleRow>(`SELECT * FROM schedules
          WHERE namespace_id = $1 AND paused = $2 AND schedule_id > $3 ORDER BY schedule_id LIMIT $4`,
      [namespaceId, Number(paused), afterScheduleId, pageSize]);
    return result.rows.map(scheduleRecord);
  }

  async countSchedules(namespaceId: string): Promise<number> {
    this.host.assertStarted();
    const result = await this.host.pool.query<{ count: string | number }>(
      'SELECT COUNT(*) AS count FROM schedules WHERE namespace_id = $1', [namespaceId]);
    return Number(result.rows[0]?.count ?? 0);
  }

  async countSchedulesByPaused(namespaceId: string, paused: boolean): Promise<number> {
    this.host.assertStarted();
    const result = await this.host.pool.query<{ count: string | number }>(
      'SELECT COUNT(*) AS count FROM schedules WHERE namespace_id = $1 AND paused = $2',
      [namespaceId, Number(paused)]);
    return Number(result.rows[0]?.count ?? 0);
  }

  async updateSchedule(schedule: ScheduleRecord, expectedConflictToken: Uint8Array): Promise<boolean> {
    this.host.assertStarted();
    return withPostgresTransaction(this.host.pool, async client => {
      await this.host.assertNamespaceCanProgress(client, schedule.namespaceId);
      const result = await client.query(`UPDATE schedules
        SET schedule_data = $1, paused = $2, info_data = $3, memo_data = $4, search_attributes_data = $5, conflict_token = $6,
          next_scheduled_time = $7, next_scheduled_action_time = $8, next_action_time = $9, buffered_time = $10,
          buffered_scheduled_time = $11, manual_actions_data = $12, action_count = $13, updated_at = $14
        WHERE namespace_id = $15 AND schedule_id = $16 AND conflict_token = $17`, [
        Buffer.from(schedule.scheduleData),
        Number(scheduleIsPaused(schedule.scheduleData)),
        Buffer.from(schedule.infoData),
        Buffer.from(schedule.memoData),
        Buffer.from(schedule.searchAttributesData),
        Buffer.from(schedule.conflictToken),
        schedule.nextScheduledTime,
        schedule.nextScheduledActionTime,
        schedule.nextActionTime,
        schedule.bufferedTime,
        schedule.bufferedScheduledTime,
        schedule.manualActionsData,
        schedule.actionCount,
        schedule.updatedAt,
        schedule.namespaceId,
        schedule.scheduleId,
        Buffer.from(expectedConflictToken),
      ]);
      if (result.rowCount) await this.host.queueNamespaceReplicationInsideTransaction(client, schedule.namespaceId);
      return result.rowCount === 1;
    });
  }

  async claimDueSchedules(now: number, pageSize: number): Promise<ScheduleRecord[]> {
    this.host.assertStarted();
    const result = await this.host.pool.query<ScheduleRow>(`SELECT schedules.* FROM schedules
      JOIN namespaces ON namespaces.id = schedules.namespace_id
      WHERE namespaces.state IN (1, 2) AND namespaces.active_cluster_name = $1
        AND schedules.next_action_time IS NOT NULL AND schedules.next_action_time <= $2
      ORDER BY schedules.next_action_time, schedules.namespace_id, schedules.schedule_id LIMIT $3`,
    [this.host.localClusterName, now, pageSize]);
    return result.rows.map(scheduleRecord);
  }

  async deleteSchedule(namespaceId: string, scheduleId: string, expectedConflictToken?: Uint8Array): Promise<boolean> {
    this.host.assertStarted();
    return withPostgresTransaction(this.host.pool, async client => {
      await this.host.assertNamespaceCanProgress(client, namespaceId);
      const result = expectedConflictToken === undefined
        ? await client.query('DELETE FROM schedules WHERE namespace_id = $1 AND schedule_id = $2', [namespaceId, scheduleId])
        : await client.query('DELETE FROM schedules WHERE namespace_id = $1 AND schedule_id = $2 AND conflict_token = $3',
          [namespaceId, scheduleId, Buffer.from(expectedConflictToken)]);
      if (result.rowCount) await this.host.queueNamespaceReplicationInsideTransaction(client, namespaceId);
      return result.rowCount === 1;
    });
  }
}
