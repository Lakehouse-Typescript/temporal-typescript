import { types } from 'cassandra-driver';
import { parseCassandraUuid, cassandraUuidText, copyCassandraBlob, requireSafeInteger } from './cassandra-shared.js';
import type { NamespaceRecord, ScheduleRecord } from '../domain.js';
import { cassandraInt64, type CassandraConnection, type CassandraStatement } from './cassandra.js';
import { scheduleIsPaused } from './schedule-query.js';

const SCHEDULE_RECORD_READ_CONCURRENCY = 16;
const PAUSED_INDEX_CACHE_LIMIT = 10_000;

interface CassandraScheduleRow {
  namespace_id: unknown;
  schedule_id: unknown;
  schedule_data: unknown;
  info_data: unknown;
  memo_data: unknown;
  search_attributes_data: unknown;
  conflict_token: unknown;
  next_scheduled_time: unknown;
  next_scheduled_action_time: unknown;
  next_action_time: unknown;
  buffered_time: unknown;
  buffered_scheduled_time: unknown;
  manual_actions_data: unknown;
  action_count: unknown;
  created_at: unknown;
  updated_at: unknown;
}

interface CassandraDueScheduleRow {
  schedule_id: unknown;
  next_action_time: unknown;
}

function uuid(value: string, field: string): types.Uuid {
  return parseCassandraUuid(value, `Cassandra Schedule ${field} must be a UUID`);
}

function uuidString(value: unknown, field: string): string {
  return cassandraUuidText(value, `Cassandra Schedule ${field} must be a UUID`);
}

function bytes(value: unknown, field: string): Uint8Array {
  return copyCassandraBlob(value, `Cassandra Schedule ${field} must be a blob`);
}

function safeNumber(value: unknown, field: string): number {
  return requireSafeInteger(value, `Cassandra Schedule ${field} exceeds the safe integer range`,
    `Cassandra Schedule ${field} is missing`);
}

function nullableSafeNumber(value: unknown, field: string): number | null {
  return value === undefined || value === null ? null : safeNumber(value, field);
}

function nullableInt64(value: number | null, field: string): bigint | null {
  if (value === null) return null;
  if (!Number.isSafeInteger(value) || value < 0) throw new RangeError(`Cassandra Schedule ${field} must be a non-negative safe integer`);
  return cassandraInt64(value, field);
}

function scheduleRecord(row: CassandraScheduleRow): ScheduleRecord {
  const scheduleId = row.schedule_id;
  const manualActionsData = row.manual_actions_data;
  if (typeof scheduleId !== 'string' || !scheduleId || typeof manualActionsData !== 'string') {
    throw new TypeError('Cassandra Schedule row has invalid identity or action data');
  }
  const actionCount = safeNumber(row.action_count, 'action count');
  const createdAt = safeNumber(row.created_at, 'creation time');
  const updatedAt = safeNumber(row.updated_at, 'update time');
  if (actionCount < 0 || createdAt < 0 || updatedAt < 0) {
    throw new RangeError('Cassandra Schedule row contains a negative counter or timestamp');
  }
  return {
    namespaceId: uuidString(row.namespace_id, 'namespace ID'),
    scheduleId,
    scheduleData: bytes(row.schedule_data, 'schedule data'),
    paused: scheduleIsPaused(bytes(row.schedule_data, 'schedule data')),
    infoData: bytes(row.info_data, 'info data'),
    memoData: bytes(row.memo_data, 'memo data'),
    searchAttributesData: bytes(row.search_attributes_data, 'search attributes data'),
    conflictToken: bytes(row.conflict_token, 'conflict token'),
    nextScheduledTime: nullableSafeNumber(row.next_scheduled_time, 'next scheduled time'),
    nextScheduledActionTime: nullableSafeNumber(row.next_scheduled_action_time, 'next scheduled action time'),
    nextActionTime: nullableSafeNumber(row.next_action_time, 'next action time'),
    bufferedTime: nullableSafeNumber(row.buffered_time, 'buffered time'),
    bufferedScheduledTime: nullableSafeNumber(row.buffered_scheduled_time, 'buffered scheduled time'),
    manualActionsData,
    actionCount,
    createdAt,
    updatedAt,
  };
}

function validateSchedule(schedule: ScheduleRecord): void {
  uuid(schedule.namespaceId, 'namespace ID');
  if (!schedule.scheduleId) throw new TypeError('Cassandra Schedule ID must not be empty');
  for (const [field, value] of [
    ['schedule data', schedule.scheduleData],
    ['info data', schedule.infoData],
    ['memo data', schedule.memoData],
    ['search attributes data', schedule.searchAttributesData],
    ['conflict token', schedule.conflictToken],
  ] as const) {
    if (!(value instanceof Uint8Array)) throw new TypeError(`Cassandra Schedule ${field} must be a byte array`);
  }
  if (schedule.conflictToken.byteLength === 0) throw new TypeError('Cassandra Schedule conflict token must not be empty');
  if (typeof schedule.manualActionsData !== 'string') throw new TypeError('Cassandra Schedule action data must be a string');
  if (!Number.isSafeInteger(schedule.actionCount) || schedule.actionCount < 0) {
    throw new RangeError('Cassandra Schedule action count must be a non-negative safe integer');
  }
  if (!Number.isSafeInteger(schedule.createdAt) || schedule.createdAt < 0 ||
    !Number.isSafeInteger(schedule.updatedAt) || schedule.updatedAt < 0) {
    throw new RangeError('Cassandra Schedule timestamps must be non-negative safe integers');
  }
  nullableInt64(schedule.nextScheduledTime, 'next scheduled time');
  nullableInt64(schedule.nextScheduledActionTime, 'next scheduled action time');
  nullableInt64(schedule.nextActionTime, 'next action time');
  nullableInt64(schedule.bufferedTime, 'buffered time');
  nullableInt64(schedule.bufferedScheduledTime, 'buffered scheduled time');
}

function scheduleInsertStatement(schedule: ScheduleRecord): CassandraStatement {
  validateSchedule(schedule);
  const namespaceId = uuid(schedule.namespaceId, 'namespace ID');
  return {
    query: `INSERT INTO ts_schedules_by_namespace(
      namespace_id, schedule_id, schedule_data, info_data, memo_data, search_attributes_data, conflict_token,
      next_scheduled_time, next_scheduled_action_time, next_action_time, buffered_time, buffered_scheduled_time,
      manual_actions_data, action_count, created_at, updated_at
    ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?) IF NOT EXISTS`,
    parameters: [
      namespaceId,
      schedule.scheduleId,
      Buffer.from(schedule.scheduleData),
      Buffer.from(schedule.infoData),
      Buffer.from(schedule.memoData),
      Buffer.from(schedule.searchAttributesData),
      Buffer.from(schedule.conflictToken),
      nullableInt64(schedule.nextScheduledTime, 'next scheduled time'),
      nullableInt64(schedule.nextScheduledActionTime, 'next scheduled action time'),
      nullableInt64(schedule.nextActionTime, 'next action time'),
      nullableInt64(schedule.bufferedTime, 'buffered time'),
      nullableInt64(schedule.bufferedScheduledTime, 'buffered scheduled time'),
      schedule.manualActionsData,
      cassandraInt64(schedule.actionCount, 'schedule action count'),
      cassandraInt64(schedule.createdAt, 'schedule creation time'),
      cassandraInt64(schedule.updatedAt, 'schedule update time'),
    ],
  };
}

/**
 * One row of a secondary Schedule index. Both index tables are keyed only by the indexed value, so
 * a row carries no version: it is a hint that readers always re-check against the primary row in
 * `ts_schedules_by_namespace`, which is the only table written with lightweight transactions.
 */
type ScheduleIndexRow =
  | { kind: 'paused'; paused: boolean }
  | { kind: 'due'; nextActionTime: number };

function scheduleIndexRows(schedule: Pick<ScheduleRecord, 'scheduleData' | 'nextActionTime'>): ScheduleIndexRow[] {
  const rows: ScheduleIndexRow[] = [{ kind: 'paused', paused: scheduleIsPaused(schedule.scheduleData) }];
  if (schedule.nextActionTime !== null) rows.push({ kind: 'due', nextActionTime: schedule.nextActionTime });
  return rows;
}

function compareDueSchedules(left: ScheduleRecord, right: ScheduleRecord): number {
  const timeOrder = left.nextActionTime! - right.nextActionTime!;
  if (timeOrder !== 0) return timeOrder;
  if (left.namespaceId !== right.namespaceId) return left.namespaceId < right.namespaceId ? -1 : 1;
  return Buffer.compare(Buffer.from(left.scheduleId, 'utf8'), Buffer.from(right.scheduleId, 'utf8'));
}

function retainEarliestDueSchedule(heap: ScheduleRecord[], schedule: ScheduleRecord, limit: number): void {
  if (heap.length < limit) {
    heap.push(schedule);
    let index = heap.length - 1;
    while (index > 0) {
      const parent = Math.floor((index - 1) / 2);
      if (compareDueSchedules(heap[index]!, heap[parent]!) <= 0) break;
      [heap[index], heap[parent]] = [heap[parent]!, heap[index]!];
      index = parent;
    }
    return;
  }
  if (compareDueSchedules(schedule, heap[0]!) >= 0) return;

  heap[0] = schedule;
  let index = 0;
  for (;;) {
    const left = index * 2 + 1;
    const right = left + 1;
    let largest = index;
    if (left < heap.length && compareDueSchedules(heap[left]!, heap[largest]!) > 0) largest = left;
    if (right < heap.length && compareDueSchedules(heap[right]!, heap[largest]!) > 0) largest = right;
    if (largest === index) break;
    [heap[index], heap[largest]] = [heap[largest]!, heap[index]!];
    index = largest;
  }
}

function sameIndexRow(left: ScheduleIndexRow, right: ScheduleIndexRow): boolean {
  return left.kind === 'paused'
    ? right.kind === 'paused' && left.paused === right.paused
    : right.kind === 'due' && left.nextActionTime === right.nextActionTime;
}

function indexRowsWithout(rows: readonly ScheduleIndexRow[], keep: readonly ScheduleIndexRow[]): ScheduleIndexRow[] {
  return rows.filter(row => !keep.some(candidate => sameIndexRow(row, candidate)));
}

function scheduleIndexStatement(
  namespaceId: types.Uuid,
  scheduleId: string,
  row: ScheduleIndexRow,
  operation: 'insert' | 'delete',
): CassandraStatement {
  if (row.kind === 'paused') {
    return operation === 'insert'
      ? {
        query: `INSERT INTO ts_schedules_paused_by_namespace(namespace_id, paused, schedule_id) VALUES (?, ?, ?)`,
        parameters: [namespaceId, row.paused, scheduleId],
      }
      : {
        query: `DELETE FROM ts_schedules_paused_by_namespace
          WHERE namespace_id = ? AND paused = ? AND schedule_id = ?`,
        parameters: [namespaceId, row.paused, scheduleId],
      };
  }
  const nextActionTime = cassandraInt64(row.nextActionTime, 'next action time');
  return operation === 'insert'
    ? {
      query: `INSERT INTO ts_schedules_due_by_namespace(namespace_id, next_action_time, schedule_id) VALUES (?, ?, ?)`,
      parameters: [namespaceId, nextActionTime, scheduleId],
    }
    : {
      query: `DELETE FROM ts_schedules_due_by_namespace
        WHERE namespace_id = ? AND next_action_time = ? AND schedule_id = ?`,
      parameters: [namespaceId, nextActionTime, scheduleId],
    };
}

/*
 * Write protocol for Schedules.
 *
 * Cassandra only accepts a conditional batch when every statement targets the same table and
 * partition, so the lightweight transaction (IF NOT EXISTS / IF conflict_token = ?) is issued on
 * `ts_schedules_by_namespace` alone and the paused / due index tables are maintained with separate,
 * idempotent, non-conditional writes:
 *
 *   1. insert the index rows describing the new state (before the LWT);
 *   2. run the single-row LWT on the primary table;
 *   3. on success, insert the new rows again, then retire the rows of the previous state;
 *      on failure, retire the rows inserted in step 1 that do not describe the stored state.
 *
 * "Retire" deletes a row and then re-reads the primary row, re-inserting the index row if the
 * stored Schedule turned out to need it (a concurrent writer may have moved the Schedule back to
 * that value). Step 3's second insert likewise repairs a row that a concurrent retire removed
 * between steps 1 and 2. A crash at any point therefore leaves at most extra (stale) index rows,
 * never a missing row for the committed state. Readers treat index rows as hints: listings and
 * counts re-read the primary row and skip mismatches, and due-time claims only accept rows whose
 * time equals the primary row's next_action_time, cleaning up the stale ones they find.
 */
export class CassandraScheduleStore {
  private readonly pausedIndexComplete = new Map<string, true>();
  private readonly pausedIndexBuilds = new Map<string, Promise<void>>();

  constructor(private readonly connection: CassandraConnection) {}

  async createSchedule(schedule: ScheduleRecord): Promise<boolean> {
    const insert = scheduleInsertStatement(schedule);
    const namespaceId = uuid(schedule.namespaceId, 'namespace ID');
    const indexRows = scheduleIndexRows(schedule);
    await this.writeIndexRows(namespaceId, schedule.scheduleId, indexRows);
    const result = await this.connection.execute(insert.query, insert.parameters ?? [], this.connection.conditionalOptions());
    if (result.wasApplied()) {
      await this.writeIndexRows(namespaceId, schedule.scheduleId, indexRows);
      return true;
    }
    await this.retireIndexRows(schedule.namespaceId, schedule.scheduleId, indexRows);
    return false;
  }

  private async writeIndexRows(namespaceId: types.Uuid, scheduleId: string, rows: readonly ScheduleIndexRow[]): Promise<void> {
    await Promise.all(rows.map(row => {
      const statement = scheduleIndexStatement(namespaceId, scheduleId, row, 'insert');
      return this.connection.execute(statement.query, statement.parameters ?? []);
    }));
  }

  /**
   * Removes index rows that may no longer describe the stored Schedule. Rows that the current
   * primary row still needs are kept, and after deleting, the primary row is read again so that a
   * row a concurrent writer moved the Schedule back to is re-inserted rather than lost.
   */
  private async retireIndexRows(
    namespaceIdValue: string,
    scheduleId: string,
    candidates: readonly ScheduleIndexRow[],
  ): Promise<void> {
    const namespaceId = uuid(namespaceIdValue, 'namespace ID');
    const before = await this.getSchedule(namespaceIdValue, scheduleId);
    const stale = indexRowsWithout(candidates, before ? scheduleIndexRows(before) : []);
    if (stale.length === 0) return;
    await Promise.all(stale.map(row => {
      const statement = scheduleIndexStatement(namespaceId, scheduleId, row, 'delete');
      return this.connection.execute(statement.query, statement.parameters ?? []);
    }));
    const after = await this.getSchedule(namespaceIdValue, scheduleId);
    if (!after) return;
    const needed = scheduleIndexRows(after).filter(row => stale.some(candidate => sameIndexRow(row, candidate)));
    await this.writeIndexRows(namespaceId, scheduleId, needed);
  }

  async getSchedule(namespaceIdValue: string, scheduleId: string): Promise<ScheduleRecord | undefined> {
    const namespaceId = uuid(namespaceIdValue, 'namespace ID');
    const result = await this.connection.execute(`SELECT * FROM ts_schedules_by_namespace
      WHERE namespace_id = ? AND schedule_id = ?`, [namespaceId, scheduleId]);
    const row = result.rows[0] as unknown as CassandraScheduleRow | undefined;
    return row ? scheduleRecord(row) : undefined;
  }

  async listSchedules(namespaceIdValue: string, pageSize: number, offset: number): Promise<ScheduleRecord[]> {
    if (!Number.isSafeInteger(pageSize) || pageSize < 0 || !Number.isSafeInteger(offset) || offset < 0) {
      throw new RangeError('Cassandra Schedule page size and offset must be non-negative safe integers');
    }
    if (pageSize === 0) return [];
    const namespaceId = uuid(namespaceIdValue, 'namespace ID');
    const records: ScheduleRecord[] = [];
    let skipped = 0;
    let pageState: string | undefined;
    do {
      const result = await this.connection.execute(`SELECT * FROM ts_schedules_by_namespace WHERE namespace_id = ?`,
        [namespaceId], { fetchSize: Math.max(1, Math.min(500, pageSize)), ...(pageState ? { pageState } : {}) });
      for (const unvalidatedRow of result.rows) {
        if (skipped < offset) {
          skipped++;
          continue;
        }
        records.push(scheduleRecord(unvalidatedRow as unknown as CassandraScheduleRow));
        if (records.length >= pageSize) break;
      }
      pageState = records.length >= pageSize ? undefined : result.pageState;
    } while (pageState);
    return records;
  }

  async listSchedulesAfter(namespaceIdValue: string, pageSize: number, afterScheduleId?: string): Promise<ScheduleRecord[]> {
    if (!Number.isSafeInteger(pageSize) || pageSize < 0) {
      throw new RangeError('Cassandra Schedule page size must be a non-negative safe integer');
    }
    if (pageSize === 0) return [];
    if (afterScheduleId === undefined) return this.listSchedules(namespaceIdValue, pageSize, 0);
    const namespaceId = uuid(namespaceIdValue, 'namespace ID');
    const records: ScheduleRecord[] = [];
    let pageState: string | undefined;
    while (records.length < pageSize) {
      const result = await this.connection.execute(`SELECT * FROM ts_schedules_by_namespace
        WHERE namespace_id = ? AND schedule_id > ?`, [namespaceId, afterScheduleId], {
        fetchSize: Math.min(500, pageSize - records.length), ...(pageState ? { pageState } : {}),
      });
      records.push(...result.rows.map(row => scheduleRecord(row as unknown as CassandraScheduleRow)));
      pageState = result.pageState;
      if (!pageState) break;
    }
    return records.slice(0, pageSize);
  }

  async listSchedulesByPaused(
    namespaceIdValue: string,
    paused: boolean,
    pageSize: number,
    offset: number,
  ): Promise<ScheduleRecord[]> {
    if (!Number.isSafeInteger(pageSize) || pageSize < 0 || !Number.isSafeInteger(offset) || offset < 0) {
      throw new RangeError('Cassandra Schedule paused page size and offset must be non-negative safe integers');
    }
    if (pageSize === 0) return [];
    const namespaceId = uuid(namespaceIdValue, 'namespace ID');
    await this.ensurePausedIndex(namespaceIdValue, namespaceId);
    const scheduleIds: string[] = [];
    const records: ScheduleRecord[] = [];
    let remainingOffset = offset;
    let pageState: string | undefined;
    do {
      const result = await this.connection.execute(`SELECT schedule_id FROM ts_schedules_paused_by_namespace
        WHERE namespace_id = ? AND paused = ?`, [namespaceId, paused], {
        fetchSize: Math.min(500, Math.max(pageSize, 1)), ...(pageState ? { pageState } : {}),
      });
      scheduleIds.length = 0;
      for (const row of result.rows as unknown as Array<{ schedule_id: unknown }>) {
        if (typeof row.schedule_id !== 'string') throw new TypeError('Cassandra Schedule paused index has an invalid schedule ID');
        scheduleIds.push(row.schedule_id);
      }
      for (const record of await this.readIndexedSchedules(namespaceIdValue, scheduleIds, paused)) {
        if (remainingOffset > 0) {
          remainingOffset--;
          continue;
        }
        records.push(record);
        if (records.length >= pageSize) break;
      }
      pageState = records.length >= pageSize ? undefined : result.pageState;
    } while (pageState);
    return records;
  }

  async listSchedulesByPausedAfter(
    namespaceIdValue: string,
    paused: boolean,
    pageSize: number,
    afterScheduleId?: string,
  ): Promise<ScheduleRecord[]> {
    if (!Number.isSafeInteger(pageSize) || pageSize < 0) {
      throw new RangeError('Cassandra Schedule paused page size must be a non-negative safe integer');
    }
    if (pageSize === 0) return [];
    const namespaceId = uuid(namespaceIdValue, 'namespace ID');
    await this.ensurePausedIndex(namespaceIdValue, namespaceId);
    const query = afterScheduleId === undefined
      ? `SELECT schedule_id FROM ts_schedules_paused_by_namespace WHERE namespace_id = ? AND paused = ?`
      : `SELECT schedule_id FROM ts_schedules_paused_by_namespace
          WHERE namespace_id = ? AND paused = ? AND schedule_id > ?`;
    const parameters = afterScheduleId === undefined
      ? [namespaceId, paused]
      : [namespaceId, paused, afterScheduleId];
    const records: ScheduleRecord[] = [];
    let pageState: string | undefined;
    while (records.length < pageSize) {
      const result = await this.connection.execute(query, parameters, {
        fetchSize: Math.min(500, pageSize - records.length), ...(pageState ? { pageState } : {}),
      });
      const scheduleIds: string[] = [];
      for (const row of result.rows as unknown as Array<{ schedule_id: unknown }>) {
        if (typeof row.schedule_id !== 'string') throw new TypeError('Cassandra Schedule paused index has an invalid schedule ID');
        scheduleIds.push(row.schedule_id);
      }
      records.push(...await this.readIndexedSchedules(namespaceIdValue, scheduleIds, paused));
      pageState = result.pageState;
      if (!pageState) break;
    }
    return records.slice(0, pageSize);
  }

  private async ensurePausedIndex(namespaceIdValue: string, namespaceId: types.Uuid): Promise<void> {
    const namespaceKey = namespaceId.toString();
    if (this.pausedIndexComplete.has(namespaceKey)) {
      this.pausedIndexComplete.delete(namespaceKey);
      this.pausedIndexComplete.set(namespaceKey, true);
      return;
    }
    const pending = this.pausedIndexBuilds.get(namespaceKey);
    if (pending) return pending;
    const build = this.rebuildPausedIndex(namespaceIdValue, namespaceId);
    this.pausedIndexBuilds.set(namespaceKey, build);
    try {
      await build;
      this.pausedIndexComplete.set(namespaceKey, true);
      if (this.pausedIndexComplete.size > PAUSED_INDEX_CACHE_LIMIT) {
        const oldestNamespace = this.pausedIndexComplete.keys().next().value;
        if (oldestNamespace !== undefined) this.pausedIndexComplete.delete(oldestNamespace);
      }
    } finally {
      this.pausedIndexBuilds.delete(namespaceKey);
    }
  }

  private async rebuildPausedIndex(namespaceIdValue: string, namespaceId: types.Uuid): Promise<void> {
    const marker = await this.connection.execute(`SELECT namespace_id
      FROM ts_schedules_paused_index_state_by_namespace WHERE namespace_id = ?`, [namespaceId]);
    if (marker.rows.length > 0) return;
    let pageState: string | undefined;
    do {
      const page = await this.connection.execute(`SELECT * FROM ts_schedules_by_namespace WHERE namespace_id = ?`,
        [namespaceId], { fetchSize: 500, ...(pageState ? { pageState } : {}) });
      for (const row of page.rows as unknown as CassandraScheduleRow[]) {
        await this.reconcilePausedIndex(scheduleRecord(row));
      }
      pageState = page.pageState;
    } while (pageState);
    await this.connection.execute(`INSERT INTO ts_schedules_paused_index_state_by_namespace(namespace_id, completed_at)
      VALUES (?, ?)`, [namespaceId, cassandraInt64(Date.now(), 'paused index completion time')]);
  }

  private async reconcilePausedIndex(schedule: ScheduleRecord): Promise<void> {
    // Insert the row for the stored paused state, then retire the opposite row. Both writes are
    // idempotent and plain (no LWT), so this is safe to repeat and to race with Schedule updates.
    const namespaceId = uuid(schedule.namespaceId, 'namespace ID');
    const paused = scheduleIsPaused(schedule.scheduleData);
    await this.writeIndexRows(namespaceId, schedule.scheduleId, [{ kind: 'paused', paused }]);
    await this.retireIndexRows(schedule.namespaceId, schedule.scheduleId, [{ kind: 'paused', paused: !paused }]);
  }

  private async readIndexedSchedules(
    namespaceId: string,
    scheduleIds: string[],
    paused: boolean,
  ): Promise<ScheduleRecord[]> {
    const records: Array<ScheduleRecord | undefined> = [];
    for (let offset = 0; offset < scheduleIds.length; offset += SCHEDULE_RECORD_READ_CONCURRENCY) {
      const batch = scheduleIds.slice(offset, offset + SCHEDULE_RECORD_READ_CONCURRENCY);
      const results = await Promise.allSettled(batch.map(scheduleId => this.getSchedule(namespaceId, scheduleId)));
      for (const result of results) {
        if (result.status === 'rejected') throw result.reason;
        records.push(result.value);
      }
    }
    const matching: ScheduleRecord[] = [];
    for (const [index, record] of records.entries()) {
      if (!record) {
        // Stale hint for a Schedule whose creation failed or whose deletion was interrupted.
        await this.retireIndexRows(namespaceId, scheduleIds[index]!, [{ kind: 'paused', paused }]);
        continue;
      }
      if (scheduleIsPaused(record.scheduleData) !== paused) {
        await this.reconcilePausedIndex(record);
        continue;
      }
      matching.push(record);
    }
    return matching;
  }

  async countSchedules(namespaceIdValue: string): Promise<number> {
    const namespaceId = uuid(namespaceIdValue, 'namespace ID');
    const result = await this.connection.execute(`SELECT COUNT(*) AS schedule_count FROM ts_schedules_by_namespace
      WHERE namespace_id = ?`, [namespaceId]);
    const count = safeNumber(result.rows[0]?.schedule_count, 'schedule count');
    if (count < 0) throw new RangeError('Cassandra Schedule count must not be negative');
    return count;
  }

  async countSchedulesByPaused(namespaceIdValue: string, paused: boolean): Promise<number> {
    const namespaceId = uuid(namespaceIdValue, 'namespace ID');
    await this.ensurePausedIndex(namespaceIdValue, namespaceId);
    // Index rows are hints that may be stale (see the write protocol above), so each one is
    // verified against the primary row instead of trusting COUNT(*) over the index partition.
    let count = 0;
    let pageState: string | undefined;
    do {
      const result = await this.connection.execute(`SELECT schedule_id FROM ts_schedules_paused_by_namespace
        WHERE namespace_id = ? AND paused = ?`, [namespaceId, paused], {
        fetchSize: 200, ...(pageState ? { pageState } : {}),
      });
      const scheduleIds: string[] = [];
      for (const row of result.rows as unknown as Array<{ schedule_id: unknown }>) {
        if (typeof row.schedule_id !== 'string') throw new TypeError('Cassandra Schedule paused index has an invalid schedule ID');
        scheduleIds.push(row.schedule_id);
      }
      count += (await this.readIndexedSchedules(namespaceIdValue, scheduleIds, paused)).length;
      pageState = result.pageState ?? undefined;
    } while (pageState);
    return count;
  }

  async updateSchedule(schedule: ScheduleRecord, expectedConflictToken: Uint8Array): Promise<boolean> {
    validateSchedule(schedule);
    if (!(expectedConflictToken instanceof Uint8Array) || expectedConflictToken.byteLength === 0) {
      throw new TypeError('Cassandra Schedule expected conflict token must be a non-empty byte array');
    }
    const current = await this.getSchedule(schedule.namespaceId, schedule.scheduleId);
    if (!current || !Buffer.from(current.conflictToken).equals(Buffer.from(expectedConflictToken))) return false;
    const namespaceId = uuid(schedule.namespaceId, 'namespace ID');
    const update: CassandraStatement = {
      query: `UPDATE ts_schedules_by_namespace SET
        schedule_data = ?, info_data = ?, memo_data = ?, search_attributes_data = ?, conflict_token = ?,
        next_scheduled_time = ?, next_scheduled_action_time = ?, next_action_time = ?, buffered_time = ?,
        buffered_scheduled_time = ?, manual_actions_data = ?, action_count = ?, updated_at = ?
        WHERE namespace_id = ? AND schedule_id = ? IF conflict_token = ?`,
      parameters: [
        Buffer.from(schedule.scheduleData),
        Buffer.from(schedule.infoData),
        Buffer.from(schedule.memoData),
        Buffer.from(schedule.searchAttributesData),
        Buffer.from(schedule.conflictToken),
        nullableInt64(schedule.nextScheduledTime, 'next scheduled time'),
        nullableInt64(schedule.nextScheduledActionTime, 'next scheduled action time'),
        nullableInt64(schedule.nextActionTime, 'next action time'),
        nullableInt64(schedule.bufferedTime, 'buffered time'),
        nullableInt64(schedule.bufferedScheduledTime, 'buffered scheduled time'),
        schedule.manualActionsData,
        cassandraInt64(schedule.actionCount, 'schedule action count'),
        cassandraInt64(schedule.updatedAt, 'schedule update time'),
        namespaceId,
        schedule.scheduleId,
        Buffer.from(expectedConflictToken),
      ],
    };
    const previousRows = scheduleIndexRows(current);
    const nextRows = scheduleIndexRows(schedule);
    await this.writeIndexRows(namespaceId, schedule.scheduleId, nextRows);
    const result = await this.connection.execute(update.query, update.parameters ?? [], this.connection.conditionalOptions());
    if (!result.wasApplied()) {
      await this.retireIndexRows(schedule.namespaceId, schedule.scheduleId, indexRowsWithout(nextRows, previousRows));
      return false;
    }
    await this.writeIndexRows(namespaceId, schedule.scheduleId, nextRows);
    await this.retireIndexRows(schedule.namespaceId, schedule.scheduleId, indexRowsWithout(previousRows, nextRows));
    return true;
  }

  async claimDueSchedules(
    namespaceIds: readonly string[],
    now: number,
    pageSize: number,
    withNamespaceWriteLock?: <T>(namespaceId: string, operation: () => Promise<T>) => Promise<T>,
  ): Promise<ScheduleRecord[]> {
    if (!Number.isSafeInteger(now) || now < 0 || !Number.isSafeInteger(pageSize) || pageSize < 1) {
      throw new RangeError('Cassandra Schedule claim time and page size must be positive safe integers');
    }
    const matches: ScheduleRecord[] = [];
    const readNamespace = async (namespaceIdValue: string): Promise<ScheduleRecord[]> => {
      const namespaceId = uuid(namespaceIdValue, 'namespace ID');
      const fetched: ScheduleRecord[] = [];
      let pageState: string | undefined;
      while (fetched.length < pageSize) {
        const result = await this.connection.execute(`SELECT schedule_id, next_action_time FROM ts_schedules_due_by_namespace
          WHERE namespace_id = ? AND next_action_time <= ?`,
        [namespaceId, cassandraInt64(now, 'schedule claim time')], {
          fetchSize: Math.min(100, pageSize - fetched.length), ...(pageState ? { pageState } : {}),
        });
        for (const unvalidatedDueRow of result.rows) {
          const dueRow = unvalidatedDueRow as unknown as CassandraDueScheduleRow;
          if (typeof dueRow.schedule_id !== 'string') throw new TypeError('Cassandra Schedule due row has an invalid schedule ID');
          const nextActionTime = safeNumber(dueRow.next_action_time, 'due time');
          const schedule = await this.getSchedule(namespaceIdValue, dueRow.schedule_id);
          if (schedule?.nextActionTime === nextActionTime) {
            fetched.push(schedule);
          } else {
            // A stale hint left by a failed or interrupted write. Make sure the row for the stored
            // state exists before retiring this one, so the Schedule can never drop out of the index.
            if (schedule) await this.writeIndexRows(namespaceId, schedule.scheduleId, scheduleIndexRows(schedule));
            await this.retireIndexRows(namespaceIdValue, dueRow.schedule_id, [{ kind: 'due', nextActionTime }]);
          }
          if (fetched.length >= pageSize) break;
        }
        pageState = fetched.length >= pageSize ? undefined : result.pageState;
        if (!pageState) break;
      }
      return fetched;
    };
    for (const namespaceIdValue of namespaceIds) {
      const fetched = withNamespaceWriteLock
        ? await withNamespaceWriteLock(namespaceIdValue, () => readNamespace(namespaceIdValue))
        : await readNamespace(namespaceIdValue);
      for (const schedule of fetched) retainEarliestDueSchedule(matches, schedule, pageSize);
    }
    return matches.sort(compareDueSchedules);
  }

  async deleteSchedule(namespaceIdValue: string, scheduleId: string, expectedConflictToken?: Uint8Array): Promise<boolean> {
    const namespaceId = uuid(namespaceIdValue, 'namespace ID');
    for (let attempt = 0; attempt < 5; attempt++) {
      const current = await this.getSchedule(namespaceIdValue, scheduleId);
      if (!current) return false;
      if (expectedConflictToken !== undefined &&
        !Buffer.from(current.conflictToken).equals(Buffer.from(expectedConflictToken))) return false;
      const result = await this.connection.execute(`DELETE FROM ts_schedules_by_namespace
        WHERE namespace_id = ? AND schedule_id = ? IF conflict_token = ?`,
      [namespaceId, scheduleId, Buffer.from(current.conflictToken)], this.connection.conditionalOptions());
      if (result.wasApplied()) {
        // Index rows are retired only after the primary row is gone; a crash before this leaves
        // stale hints that readers skip and clean up.
        await this.retireIndexRows(namespaceIdValue, scheduleId, scheduleIndexRows(current));
        return true;
      }
    }
    return false;
  }

  async claimDueSchedulesForNamespaces(
    namespaces: readonly NamespaceRecord[],
    localClusterName: string,
    now: number,
    pageSize: number,
    withNamespaceWriteLock?: <T>(namespaceId: string, operation: () => Promise<T>) => Promise<T>,
  ): Promise<ScheduleRecord[]> {
    const namespaceIds = namespaces.filter(namespace =>
      (namespace.state === 1 || namespace.state === 2) &&
      namespace.replicationConfig.activeClusterName === localClusterName,
    ).map(namespace => namespace.id);
    return this.claimDueSchedules(namespaceIds, now, pageSize, withNamespaceWriteLock);
  }
}
