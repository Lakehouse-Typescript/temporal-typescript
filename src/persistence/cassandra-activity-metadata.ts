import { types } from 'cassandra-driver';
import { parseCassandraUuid } from './cassandra-shared.js';
import type { ActivityPauseRecord, WorkflowKey } from '../domain.js';
import { cassandraInt64, type CassandraConnection, type CassandraStatement } from './cassandra.js';
import type { ActivityHeartbeatRecord } from './store.js';
import { workflowHistoryShardId } from '../history/history-shards.js';
import { CassandraRowType, cassandraForeignRowEncodings } from './cassandra-row-types.js';

const activityExecutionOptionsRowType = CassandraRowType.activityExecutionOptions;
const scheduledActivityOptionsRowType = CassandraRowType.scheduledActivityOptions;
const activityPauseRowType = CassandraRowType.activityPause;
const activityRequestRowType = CassandraRowType.activityRequest;
const activityHeartbeatRowType = CassandraRowType.activityHeartbeat;
const activityTaskTokenRowType = CassandraRowType.activityTaskToken;
// Rows of other kinds that share an Activity row type value and key space (Workflow Query outbox
// and state rows, see cassandra-row-types.ts). They are skipped by type-prefix scans below.
const foreignEncodingsByRowType = new Map<number, ReadonlySet<string>>([
  [activityPauseRowType, cassandraForeignRowEncodings('activityPause')],
  [activityRequestRowType, cassandraForeignRowEncodings('activityRequest')],
]);

function isForeignActivityRow(rowType: number, row: Record<string, unknown>): boolean {
  return foreignEncodingsByRowType.get(rowType)?.has(String(row.task_encoding)) === true;
}
const activityMetadataVisibilityTime = new Date(Date.UTC(2000, 0, 1));
const activityRequestRunId = types.Uuid.fromString('30000000-7000-f000-f000-000000000000');
const activityRequestWorkflowIdPrefix = '__ts_activity_request_v1__:';

function uuid(value: string, field: string): types.Uuid {
  return parseCassandraUuid(value, `Cassandra Activity ${field} must be a UUID`);
}

function workflowKeyValues(key: WorkflowKey, historyShardCount: number): [number, types.Uuid, string, types.Uuid] {
  if (typeof key.workflowId !== 'string' || !key.workflowId) {
    throw new TypeError('Cassandra Activity workflow ID must not be empty');
  }
  return [workflowHistoryShardId(key.namespaceId, key.workflowId, historyShardCount),
    uuid(key.namespaceId, 'namespace ID'), key.workflowId, uuid(key.runId, 'run ID')];
}

function scheduledEventId(value: number, allowZero = false): bigint {
  if (!Number.isSafeInteger(value) || value < (allowZero ? 0 : 1)) {
    throw new RangeError(`Cassandra Activity scheduled event ID must be a ${allowZero ? 'non-negative' : 'positive'} safe integer`);
  }
  return BigInt(value);
}

function activityRowValues(
  key: WorkflowKey,
  rowType: number,
  eventId: number,
  historyShardCount: number,
): unknown[] {
  const [shardId, namespaceId, workflowId, runId] = workflowKeyValues(key, historyShardCount);
  return [shardId, rowType, namespaceId, workflowId, runId, activityMetadataVisibilityTime,
    scheduledEventId(eventId, rowType === activityExecutionOptionsRowType)];
}

function activityRequestRowValues(
  key: WorkflowKey,
  requestType: string,
  requestId: string,
  historyShardCount: number,
): unknown[] {
  if (typeof requestType !== 'string' || typeof requestId !== 'string') {
    throw new TypeError('Cassandra Activity request type and ID must be strings');
  }
  const [shardId, namespaceId] = workflowKeyValues(key, historyShardCount);
  const identity = Buffer.from(JSON.stringify([key.workflowId, key.runId, requestType, requestId]), 'utf8')
    .toString('base64url');
  return [
    shardId,
    activityRequestRowType,
    namespaceId,
    `${activityRequestWorkflowIdPrefix}${identity}`,
    activityRequestRunId,
    activityMetadataVisibilityTime,
    0n,
  ];
}

function activityRequestWorkflowIdRange(key: WorkflowKey): [string, string] {
  const identityPrefix = Buffer.from(`[${JSON.stringify(key.workflowId)},${JSON.stringify(key.runId)},`, 'utf8');
  // The last base64url character overlaps the next byte, so only complete 6-bit groups are stable.
  const stablePrefix = identityPrefix.toString('base64url').slice(0, Math.floor(identityPrefix.length * 4 / 3));
  const lower = `${activityRequestWorkflowIdPrefix}${stablePrefix}`;
  return [lower, `${lower}\uffff`];
}

function copyBytes(value: unknown, field: string): Uint8Array | undefined {
  if (value === null || value === undefined) return undefined;
  if (!(value instanceof Uint8Array)) throw new TypeError(`Cassandra Activity ${field} must be a blob`);
  return Uint8Array.from(value);
}

function activityValue(row: Record<string, unknown> | undefined, encoding: string, field: string): Uint8Array | undefined {
  if (!row) return undefined;
  if (row.task_encoding !== encoding) {
    throw new TypeError(`Cassandra Activity ${field} row has an unexpected encoding`);
  }
  const data = copyBytes(row.task_data, field);
  if (!data) throw new TypeError(`Cassandra Activity ${field} row has no payload`);
  return data;
}

function decodeActivityTaskToken(row: Record<string, unknown> | undefined): string | undefined {
  const data = activityValue(row, 'activity-task-token-utf8', 'task token');
  if (!data) return undefined;
  let token: string;
  try {
    token = new TextDecoder('utf-8', { fatal: true }).decode(data);
  } catch (error) {
    throw new TypeError('Cassandra Activity task token is not valid UTF-8', { cause: error });
  }
  if (!token) throw new TypeError('Cassandra Activity task token must not be empty');
  return token;
}

function validatePause(pause: ActivityPauseRecord, key: WorkflowKey, eventId: number): void {
  if (pause.namespaceId !== key.namespaceId || pause.workflowId !== key.workflowId || pause.runId !== key.runId ||
    pause.scheduledEventId !== eventId || typeof pause.paused !== 'boolean' ||
    typeof pause.resetAttempts !== 'boolean' || !Number.isSafeInteger(pause.pausedAt) || pause.pausedAt < 0 ||
    typeof pause.identity !== 'string' || typeof pause.reason !== 'string' ||
    pause.appliedWorkflowRuleApplications !== undefined &&
      (!Array.isArray(pause.appliedWorkflowRuleApplications) || pause.appliedWorkflowRuleApplications.some(application =>
        !application || typeof application.ruleId !== 'string' || !application.ruleId.trim() ||
        application.generation !== undefined && typeof application.generation !== 'string')) ||
    !Number.isSafeInteger(pause.updatedAt) || pause.updatedAt < 0) {
    throw new TypeError('Cassandra Activity pause record is invalid or belongs to another activity');
  }
}

function decodePause(value: unknown, key: WorkflowKey, eventId: number): ActivityPauseRecord | undefined {
  const data = copyBytes(value, 'pause data');
  if (!data) return undefined;
  let decoded: unknown;
  try {
    decoded = JSON.parse(Buffer.from(data).toString('utf8')) as unknown;
  } catch {
    throw new TypeError('Cassandra Activity pause record contains invalid JSON');
  }
  if (!decoded || typeof decoded !== 'object' || Array.isArray(decoded)) {
    throw new TypeError('Cassandra Activity pause record must be an object');
  }
  const pause = decoded as ActivityPauseRecord;
  validatePause(pause, key, eventId);
  return pause;
}

function decodeHeartbeat(value: unknown): ActivityHeartbeatRecord | undefined {
  const data = copyBytes(value, 'heartbeat data');
  if (!data) return undefined;
  let decoded: unknown;
  try {
    decoded = JSON.parse(Buffer.from(data).toString('utf8')) as unknown;
  } catch {
    throw new TypeError('Cassandra Activity heartbeat record contains invalid JSON');
  }
  if (!decoded || typeof decoded !== 'object' || Array.isArray(decoded)) {
    throw new TypeError('Cassandra Activity heartbeat record must be an object');
  }
  const heartbeat = decoded as { formatVersion?: unknown; detailsBase64?: unknown; updatedAt?: unknown; count?: unknown };
  if (heartbeat.formatVersion !== 1 || typeof heartbeat.detailsBase64 !== 'string' ||
    !Number.isSafeInteger(heartbeat.updatedAt) || (heartbeat.updatedAt as number) < 0 ||
    !Number.isSafeInteger(heartbeat.count) || (heartbeat.count as number) < 0) {
    throw new TypeError('Cassandra Activity heartbeat record has invalid fields');
  }
  const details = Buffer.from(heartbeat.detailsBase64, 'base64');
  if (details.toString('base64') !== heartbeat.detailsBase64) {
    throw new TypeError('Cassandra Activity heartbeat details are not canonical base64');
  }
  return {
    details: Uint8Array.from(details),
    updatedAt: heartbeat.updatedAt as number,
    count: heartbeat.count as number,
  };
}

function activityRequestRow(row: Record<string, unknown> | undefined): { exists: boolean; data?: Uint8Array } {
  if (!row) return { exists: false };
  const data = copyBytes(row.task_data, 'request data');
  if (row.task_encoding === 'activity-request-marker') {
    if (!data || data.byteLength !== 0) {
      throw new TypeError('Cassandra Activity request marker has an invalid payload');
    }
    return { exists: true };
  }
  if (row.task_encoding === 'activity-request-data') {
    if (!data) throw new TypeError('Cassandra Activity request data row has no payload');
    return { exists: true, data };
  }
  throw new TypeError('Cassandra Activity request row has an unexpected encoding');
}

export class CassandraActivityMetadataStore {
  constructor(
    private readonly connection: CassandraConnection,
    private readonly historyShardCount: () => number,
  ) {}

  async listReplicationSidecarRows(key: WorkflowKey): Promise<{
    activityHeartbeats: Array<Record<string, unknown>>;
    activityPauseStates: Array<Record<string, unknown>>;
    activityExecutionRequests: Array<Record<string, unknown>>;
    activityExecutionOptions: Array<Record<string, unknown>>;
    scheduledActivityOptions: Array<Record<string, unknown>>;
  }> {
    const [shardId, namespaceId, workflowId, runId] = workflowKeyValues(key, this.historyShardCount());
    const forEachRow = async (
      rowType: number,
      visit: (row: Record<string, unknown>) => void,
    ): Promise<void> => {
      let pageState: Buffer | undefined;
      do {
        const page = await this.connection.execute(`SELECT task_id, task_data, task_encoding FROM executions
          WHERE shard_id = ? AND type = ? AND namespace_id = ? AND workflow_id = ? AND run_id = ?
            AND visibility_ts = ?`, [
          shardId, rowType, namespaceId, workflowId, runId, activityMetadataVisibilityTime,
        ], { fetchSize: 100, ...(pageState ? { pageState } : {}) });
        for (const row of page.rows as unknown as Array<Record<string, unknown>>) {
          if (!isForeignActivityRow(rowType, row)) visit(row);
        }
        pageState = page.pageState?.length ? Buffer.from(page.pageState, 'hex') : undefined;
      } while (pageState);
    };
    const heartbeats: Array<Record<string, unknown>> = [];
    await forEachRow(activityHeartbeatRowType, row => {
      const scheduledEventId = Number(cassandraInt64(row.task_id, 'heartbeat scheduled event ID'));
      if (!Number.isSafeInteger(scheduledEventId) || scheduledEventId < 1) {
        throw new RangeError('Cassandra Activity heartbeat scheduled event ID is invalid');
      }
      if (row.task_encoding !== 'activity-heartbeat-json') {
        throw new TypeError('Cassandra Activity heartbeat row has an unexpected encoding');
      }
      const heartbeat = decodeHeartbeat(row.task_data);
      if (!heartbeat) throw new TypeError('Cassandra Activity heartbeat row has no payload');
      heartbeats.push({
        namespace_id: key.namespaceId,
        workflow_id: key.workflowId,
        run_id: key.runId,
        scheduled_event_id: scheduledEventId,
        details: Buffer.from(heartbeat.details),
        updated_at: heartbeat.updatedAt,
        heartbeat_count: heartbeat.count,
      });
    });

    const pauses: Array<Record<string, unknown>> = [];
    await forEachRow(activityPauseRowType, row => {
      const scheduledEventId = Number(cassandraInt64(row.task_id, 'pause scheduled event ID'));
      if (!Number.isSafeInteger(scheduledEventId) || scheduledEventId < 1) {
        throw new RangeError('Cassandra Activity pause scheduled event ID is invalid');
      }
      if (row.task_encoding !== 'activity-pause-json') {
        throw new TypeError('Cassandra Activity pause row has an unexpected encoding');
      }
      const pause = decodePause(row.task_data, key, scheduledEventId);
      if (!pause) throw new TypeError('Cassandra Activity pause row has no payload');
      pauses.push({
        namespace_id: pause.namespaceId,
        workflow_id: pause.workflowId,
        run_id: pause.runId,
        scheduled_event_id: pause.scheduledEventId,
        paused: Number(pause.paused),
        reset_attempts: Number(pause.resetAttempts),
        paused_at: pause.pausedAt,
        identity: pause.identity,
        reason: pause.reason,
        updated_at: pause.updatedAt,
        ...(pause.appliedWorkflowRuleApplications === undefined ? {} : {
          applied_workflow_rule_applications: pause.appliedWorkflowRuleApplications,
        }),
      });
    });

    const options: Array<Record<string, unknown>> = [];
    await forEachRow(activityExecutionOptionsRowType, row => {
      const data = activityValue(row, 'activity-execution-options', 'execution options');
      if (!data) return;
      options.push({
        namespace_id: key.namespaceId,
        workflow_id: key.workflowId,
        run_id: key.runId,
        options_data: Buffer.from(data),
        updated_at: 0,
      });
    });

    const scheduledOptions: Array<Record<string, unknown>> = [];
    await forEachRow(scheduledActivityOptionsRowType, row => {
      const scheduledEventId = Number(cassandraInt64(row.task_id, 'scheduled options event ID'));
      if (!Number.isSafeInteger(scheduledEventId) || scheduledEventId < 1) {
        throw new RangeError('Cassandra scheduled Activity options event ID is invalid');
      }
      const data = activityValue(row, 'scheduled-activity-options', 'scheduled options');
      if (!data) return;
      scheduledOptions.push({
        namespace_id: key.namespaceId,
        workflow_id: key.workflowId,
        run_id: key.runId,
        scheduled_event_id: scheduledEventId,
        options_data: Buffer.from(data),
        updated_at: 0,
      });
    });

    const requests: Array<Record<string, unknown>> = [];
    const [requestWorkflowIdLower, requestWorkflowIdUpper] = activityRequestWorkflowIdRange(key);
    let pageState: Buffer | undefined;
    do {
      const page = await this.connection.execute(`SELECT workflow_id, task_data, task_encoding FROM executions
        WHERE shard_id = ? AND type = ? AND namespace_id = ? AND workflow_id >= ? AND workflow_id < ?`, [
        shardId, activityRequestRowType, namespaceId, requestWorkflowIdLower, requestWorkflowIdUpper,
      ], { fetchSize: 100, ...(pageState ? { pageState } : {}) });
      for (const rawRow of page.rows) {
        const row = rawRow as unknown as Record<string, unknown>;
        // A user Workflow ID may carry the synthetic prefix; skip its Workflow Query state rows.
        if (isForeignActivityRow(activityRequestRowType, row)) continue;
        const identityText = String(row.workflow_id).slice(activityRequestWorkflowIdPrefix.length);
        let identity: unknown;
        try {
          const identityBytes = Buffer.from(identityText, 'base64url');
          if (!identityText || identityBytes.toString('base64url') !== identityText) {
            throw new TypeError('Cassandra Activity request identity is not canonical base64url');
          }
          identity = JSON.parse(identityBytes.toString('utf8')) as unknown;
        } catch (error) {
          throw new TypeError('Cassandra Activity request identity is invalid', { cause: error });
        }
        if (!Array.isArray(identity) || identity.length !== 4 || typeof identity[0] !== 'string' ||
          typeof identity[1] !== 'string' || typeof identity[2] !== 'string' || typeof identity[3] !== 'string') {
          throw new TypeError('Cassandra Activity request identity has an invalid shape');
        }
        if (identity[0] !== key.workflowId || identity[1] !== key.runId) continue;
        const decoded = activityRequestRow(row);
        requests.push({
          namespace_id: key.namespaceId,
          workflow_id: key.workflowId,
          run_id: key.runId,
          request_type: identity[2],
          request_id: identity[3],
          request_data: decoded.data ? Buffer.from(decoded.data) : null,
          created_at: 0,
        });
      }
      pageState = page.pageState?.length ? Buffer.from(page.pageState, 'hex') : undefined;
    } while (pageState);

    return {
      activityHeartbeats: heartbeats,
      activityPauseStates: pauses,
      activityExecutionRequests: requests,
      activityExecutionOptions: options,
      scheduledActivityOptions: scheduledOptions,
    };
  }

  async replicationSidecarDeletionStatements(key: WorkflowKey): Promise<CassandraStatement[]> {
    const [shardId, namespaceId, workflowId, runId] = workflowKeyValues(key, this.historyShardCount());
    const statements: CassandraStatement[] = [];
    const rowTypes = [activityTaskTokenRowType, activityHeartbeatRowType, activityPauseRowType,
      activityExecutionOptionsRowType, scheduledActivityOptionsRowType];
    for (const rowType of rowTypes) {
      let pageState: Buffer | undefined;
      do {
        const page = await this.connection.execute(`SELECT task_id, task_encoding FROM executions
          WHERE shard_id = ? AND type = ? AND namespace_id = ? AND workflow_id = ? AND run_id = ?
            AND visibility_ts = ?`, [
          shardId, rowType, namespaceId, workflowId, runId, activityMetadataVisibilityTime,
        ], { fetchSize: 100, ...(pageState ? { pageState } : {}) });
        for (const row of page.rows as unknown as Array<Record<string, unknown>>) {
          // Never delete a Workflow Query outbox row that shares the Activity pause row type.
          if (isForeignActivityRow(rowType, row)) continue;
          statements.push({
            query: `DELETE FROM executions WHERE shard_id = ? AND type = ? AND namespace_id = ? AND workflow_id = ?
              AND run_id = ? AND visibility_ts = ? AND task_id = ?`,
            parameters: [shardId, rowType, namespaceId, workflowId, runId, activityMetadataVisibilityTime,
              cassandraInt64(row.task_id, 'activity sidecar task ID')],
          });
        }
        pageState = page.pageState?.length ? Buffer.from(page.pageState, 'hex') : undefined;
      } while (pageState);
    }

    const [requestWorkflowIdLower, requestWorkflowIdUpper] = activityRequestWorkflowIdRange(key);
    let pageState: Buffer | undefined;
    do {
      const page = await this.connection.execute(`SELECT workflow_id, task_encoding FROM executions
        WHERE shard_id = ? AND type = ? AND namespace_id = ? AND workflow_id >= ? AND workflow_id < ?`, [
        shardId, activityRequestRowType, namespaceId, requestWorkflowIdLower, requestWorkflowIdUpper,
      ], { fetchSize: 100, ...(pageState ? { pageState } : {}) });
      for (const rawRow of page.rows) {
        const row = rawRow as unknown as Record<string, unknown>;
        if (isForeignActivityRow(activityRequestRowType, row)) continue;
        const identityText = String(row.workflow_id).slice(activityRequestWorkflowIdPrefix.length);
        const identityBytes = Buffer.from(identityText, 'base64url');
        if (!identityText || identityBytes.toString('base64url') !== identityText) {
          throw new TypeError('Cassandra Activity request identity is not canonical base64url');
        }
        let identity: unknown;
        try {
          identity = JSON.parse(identityBytes.toString('utf8')) as unknown;
        } catch (error) {
          throw new TypeError('Cassandra Activity request identity is invalid', { cause: error });
        }
        if (!Array.isArray(identity) || identity.length !== 4 || typeof identity[0] !== 'string' ||
          typeof identity[1] !== 'string' || typeof identity[2] !== 'string' || typeof identity[3] !== 'string') {
          throw new TypeError('Cassandra Activity request identity has an invalid shape');
        }
        if (identity[0] !== key.workflowId || identity[1] !== key.runId) continue;
        statements.push({
          query: `DELETE FROM executions WHERE shard_id = ? AND type = ? AND namespace_id = ? AND workflow_id = ?
            AND run_id = ? AND visibility_ts = ? AND task_id = ?`,
          parameters: [shardId, activityRequestRowType, namespaceId, row.workflow_id, activityRequestRunId,
            activityMetadataVisibilityTime, 0n],
        });
      }
      pageState = page.pageState?.length ? Buffer.from(page.pageState, 'hex') : undefined;
    } while (pageState);
    return statements;
  }

  async getActivityExecutionOptions(key: WorkflowKey): Promise<Uint8Array | undefined> {
    const result = await this.connection.execute(`SELECT task_data, task_encoding FROM executions
      WHERE shard_id = ? AND type = ? AND namespace_id = ? AND workflow_id = ? AND run_id = ?
        AND visibility_ts = ? AND task_id = ?`,
    activityRowValues(key, activityExecutionOptionsRowType, 0, this.historyShardCount()));
    return activityValue(result.rows[0] as Record<string, unknown> | undefined,
      'activity-execution-options', 'execution options');
  }

  activityExecutionOptionsStatement(key: WorkflowKey, optionsData: Uint8Array): CassandraStatement {
    if (!(optionsData instanceof Uint8Array)) throw new TypeError('Cassandra Activity execution options must be a byte array');
    return {
      query: `UPDATE executions SET task_data = ?, task_encoding = ?
        WHERE shard_id = ? AND type = ? AND namespace_id = ? AND workflow_id = ? AND run_id = ?
          AND visibility_ts = ? AND task_id = ?`,
      parameters: [Buffer.from(optionsData), 'activity-execution-options',
        ...activityRowValues(key, activityExecutionOptionsRowType, 0, this.historyShardCount())],
    };
  }

  clearActivityExecutionOptionsStatement(key: WorkflowKey): CassandraStatement {
    return {
      query: `DELETE FROM executions WHERE shard_id = ? AND type = ? AND namespace_id = ? AND workflow_id = ?
        AND run_id = ? AND visibility_ts = ? AND task_id = ?`,
      parameters: activityRowValues(key, activityExecutionOptionsRowType, 0, this.historyShardCount()),
    };
  }

  async getScheduledActivityOptions(key: WorkflowKey, scheduledEventIdValue: number): Promise<Uint8Array | undefined> {
    const result = await this.connection.execute(`SELECT task_data, task_encoding FROM executions
      WHERE shard_id = ? AND type = ? AND namespace_id = ? AND workflow_id = ? AND run_id = ?
        AND visibility_ts = ? AND task_id = ?`,
    activityRowValues(key, scheduledActivityOptionsRowType, scheduledEventIdValue, this.historyShardCount()));
    return activityValue(result.rows[0] as Record<string, unknown> | undefined,
      'scheduled-activity-options', 'scheduled options');
  }

  scheduledActivityOptionsStatement(
    key: WorkflowKey,
    scheduledEventIdValue: number,
    optionsData: Uint8Array,
  ): CassandraStatement {
    if (!(optionsData instanceof Uint8Array)) throw new TypeError('Cassandra Activity scheduled options must be a byte array');
    return {
      query: `UPDATE executions SET task_data = ?, task_encoding = ?
        WHERE shard_id = ? AND type = ? AND namespace_id = ? AND workflow_id = ? AND run_id = ?
          AND visibility_ts = ? AND task_id = ?`,
      parameters: [Buffer.from(optionsData), 'scheduled-activity-options',
        ...activityRowValues(key, scheduledActivityOptionsRowType, scheduledEventIdValue, this.historyShardCount())],
    };
  }

  clearScheduledActivityOptionsStatement(key: WorkflowKey, scheduledEventIdValue: number): CassandraStatement {
    return {
      query: `DELETE FROM executions WHERE shard_id = ? AND type = ? AND namespace_id = ? AND workflow_id = ?
        AND run_id = ? AND visibility_ts = ? AND task_id = ?`,
      parameters: activityRowValues(key, scheduledActivityOptionsRowType, scheduledEventIdValue, this.historyShardCount()),
    };
  }

  async getActivityHeartbeat(key: WorkflowKey, scheduledEventIdValue: number): Promise<ActivityHeartbeatRecord | undefined> {
    const result = await this.connection.execute(`SELECT task_data, task_encoding FROM executions
      WHERE shard_id = ? AND type = ? AND namespace_id = ? AND workflow_id = ? AND run_id = ?
        AND visibility_ts = ? AND task_id = ?`,
    activityRowValues(key, activityHeartbeatRowType, scheduledEventIdValue, this.historyShardCount()));
    const row = result.rows[0] as Record<string, unknown> | undefined;
    if (!row) return undefined;
    if (row.task_encoding !== 'activity-heartbeat-json') {
      throw new TypeError('Cassandra Activity heartbeat row has an unexpected encoding');
    }
    const heartbeat = decodeHeartbeat(row.task_data);
    if (!heartbeat) throw new TypeError('Cassandra Activity heartbeat row has no payload');
    return heartbeat;
  }

  async getActivityTaskToken(key: WorkflowKey, scheduledEventIdValue: number): Promise<string | undefined> {
    const result = await this.connection.execute(`SELECT task_data, task_encoding FROM executions
      WHERE shard_id = ? AND type = ? AND namespace_id = ? AND workflow_id = ? AND run_id = ?
        AND visibility_ts = ? AND task_id = ?`,
    activityRowValues(key, activityTaskTokenRowType, scheduledEventIdValue, this.historyShardCount()));
    return decodeActivityTaskToken(result.rows[0] as Record<string, unknown> | undefined);
  }

  async listActivityTaskTokens(key: WorkflowKey): Promise<Map<number, string>> {
    const [shardId, namespaceId, workflowId, runId] = workflowKeyValues(key, this.historyShardCount());
    const values = [shardId, activityTaskTokenRowType, namespaceId, workflowId, runId, activityMetadataVisibilityTime];
    const tokens = new Map<number, string>();
    let pageState: Buffer | undefined;
    do {
      const page = await this.connection.execute(`SELECT task_id, task_data, task_encoding FROM executions
        WHERE shard_id = ? AND type = ? AND namespace_id = ? AND workflow_id = ? AND run_id = ?
          AND visibility_ts = ?`, values,
      { fetchSize: 100, ...(pageState ? { pageState } : {}) });
      for (const value of page.rows) {
        const row = value as unknown as Record<string, unknown>;
        const scheduledEventId = Number(row.task_id);
        if (!Number.isSafeInteger(scheduledEventId) || scheduledEventId < 1) {
          throw new RangeError('Cassandra Activity task token row has an invalid scheduled event ID');
        }
        const token = decodeActivityTaskToken(row);
        if (!token) throw new TypeError('Cassandra Activity task token row has no token');
        tokens.set(scheduledEventId, token);
      }
      pageState = page.pageState?.length ? Buffer.from(page.pageState, 'hex') : undefined;
    } while (pageState);
    return tokens;
  }

  activityTaskTokenStatement(
    key: WorkflowKey,
    scheduledEventIdValue: number,
    taskToken: string | undefined,
  ): CassandraStatement {
    if (taskToken === undefined) return this.clearActivityTaskTokenStatement(key, scheduledEventIdValue);
    if (typeof taskToken !== 'string' || !taskToken) {
      throw new TypeError('Cassandra Activity task token must be a non-empty string');
    }
    return {
      query: `UPDATE executions SET task_data = ?, task_encoding = ?
        WHERE shard_id = ? AND type = ? AND namespace_id = ? AND workflow_id = ? AND run_id = ?
          AND visibility_ts = ? AND task_id = ?`,
      parameters: [Buffer.from(taskToken, 'utf8'), 'activity-task-token-utf8',
        ...activityRowValues(key, activityTaskTokenRowType, scheduledEventIdValue, this.historyShardCount())],
    };
  }

  clearActivityTaskTokenStatement(key: WorkflowKey, scheduledEventIdValue: number): CassandraStatement {
    return {
      query: `DELETE FROM executions WHERE shard_id = ? AND type = ? AND namespace_id = ? AND workflow_id = ?
        AND run_id = ? AND visibility_ts = ? AND task_id = ?`,
      parameters: activityRowValues(key, activityTaskTokenRowType, scheduledEventIdValue, this.historyShardCount()),
    };
  }

  activityHeartbeatStatement(
    key: WorkflowKey,
    scheduledEventIdValue: number,
    heartbeat: ActivityHeartbeatRecord,
  ): CassandraStatement {
    if (!(heartbeat.details instanceof Uint8Array) || !Number.isSafeInteger(heartbeat.updatedAt) ||
      heartbeat.updatedAt < 0 || !Number.isSafeInteger(heartbeat.count) || heartbeat.count < 0) {
      throw new TypeError('Cassandra Activity heartbeat record is invalid');
    }
    const payload = Buffer.from(JSON.stringify({
      formatVersion: 1,
      detailsBase64: Buffer.from(heartbeat.details).toString('base64'),
      updatedAt: heartbeat.updatedAt,
      count: heartbeat.count,
    }), 'utf8');
    return {
      query: `UPDATE executions SET task_data = ?, task_encoding = ?
        WHERE shard_id = ? AND type = ? AND namespace_id = ? AND workflow_id = ? AND run_id = ?
          AND visibility_ts = ? AND task_id = ?`,
      parameters: [payload, 'activity-heartbeat-json',
        ...activityRowValues(key, activityHeartbeatRowType, scheduledEventIdValue, this.historyShardCount())],
    };
  }

  clearActivityHeartbeatStatement(key: WorkflowKey, scheduledEventIdValue: number): CassandraStatement {
    return {
      query: `DELETE FROM executions WHERE shard_id = ? AND type = ? AND namespace_id = ? AND workflow_id = ?
        AND run_id = ? AND visibility_ts = ? AND task_id = ?`,
      parameters: activityRowValues(key, activityHeartbeatRowType, scheduledEventIdValue, this.historyShardCount()),
    };
  }

  async getActivityPause(key: WorkflowKey, scheduledEventIdValue: number): Promise<ActivityPauseRecord | undefined> {
    return (await this.readActivityPause(key, scheduledEventIdValue)).pause;
  }

  /**
   * The pause row of an activity. `foreign` is set when the key holds a legacy Workflow Query outbox
   * row instead (written under the shared row type before the outbox moved, and not yet delivered).
   */
  private async readActivityPause(
    key: WorkflowKey,
    scheduledEventIdValue: number,
  ): Promise<{ pause: ActivityPauseRecord | undefined; foreign: boolean }> {
    const result = await this.connection.execute(`SELECT task_data, task_encoding FROM executions
      WHERE shard_id = ? AND type = ? AND namespace_id = ? AND workflow_id = ? AND run_id = ?
        AND visibility_ts = ? AND task_id = ?`,
    activityRowValues(key, activityPauseRowType, scheduledEventIdValue, this.historyShardCount()));
    const row = result.rows[0] as Record<string, unknown> | undefined;
    if (!row) return { pause: undefined, foreign: false };
    if (isForeignActivityRow(activityPauseRowType, row)) return { pause: undefined, foreign: true };
    if (row.task_encoding !== 'activity-pause-json') {
      throw new TypeError('Cassandra Activity pause row has an unexpected encoding');
    }
    const pause = decodePause(row.task_data, key, scheduledEventIdValue);
    if (!pause) throw new TypeError('Cassandra Activity pause row has no payload');
    return { pause, foreign: false };
  }

  async activityPauseStatement(pause: ActivityPauseRecord, mergeExisting = true): Promise<CassandraStatement> {
    const key: WorkflowKey = { namespaceId: pause.namespaceId, workflowId: pause.workflowId, runId: pause.runId };
    validatePause(pause, key, pause.scheduledEventId);
    const current = await this.readActivityPause(key, pause.scheduledEventId);
    if (current.foreign) {
      // Writing the pause would overwrite a query result that is still waiting for delivery.
      throw new Error('Cassandra Activity pause row is held by an undelivered legacy Workflow Query result; ' +
        'retry once the Workflow Query outbox has delivered it');
    }
    const previous = mergeExisting ? current.pause : undefined;
    const applications = new Map<string, { ruleId: string; generation?: string }>();
    for (const application of [
      ...(previous?.appliedWorkflowRuleApplications ?? []),
      ...(pause.appliedWorkflowRuleApplications ?? []),
    ]) applications.set(`${application.ruleId}\u0000${application.generation ?? ''}`, application);
    const persisted: ActivityPauseRecord = {
      ...pause,
      ...(mergeExisting && !pause.paused && previous ? { pausedAt: previous.pausedAt } : {}),
      appliedWorkflowRuleApplications: [...applications.values()],
    };
    return {
      query: `UPDATE executions SET task_data = ?, task_encoding = ?
        WHERE shard_id = ? AND type = ? AND namespace_id = ? AND workflow_id = ? AND run_id = ?
          AND visibility_ts = ? AND task_id = ?`,
      parameters: [Buffer.from(JSON.stringify(persisted), 'utf8'), 'activity-pause-json',
        ...activityRowValues(key, activityPauseRowType, pause.scheduledEventId, this.historyShardCount())],
    };
  }

  async hasActivityExecutionRequest(key: WorkflowKey, requestType: string, requestId: string): Promise<boolean> {
    const result = await this.connection.execute(`SELECT task_data, task_encoding FROM executions
      WHERE shard_id = ? AND type = ? AND namespace_id = ? AND workflow_id = ? AND run_id = ?
        AND visibility_ts = ? AND task_id = ?`,
    activityRequestRowValues(key, requestType, requestId, this.historyShardCount()));
    return activityRequestRow(result.rows[0] as Record<string, unknown> | undefined).exists;
  }

  async getActivityExecutionRequestData(
    key: WorkflowKey,
    requestType: string,
    requestId: string,
  ): Promise<Uint8Array | undefined> {
    const result = await this.connection.execute(`SELECT task_data, task_encoding FROM executions
      WHERE shard_id = ? AND type = ? AND namespace_id = ? AND workflow_id = ? AND run_id = ?
        AND visibility_ts = ? AND task_id = ?`,
    activityRequestRowValues(key, requestType, requestId, this.historyShardCount()));
    return activityRequestRow(result.rows[0] as Record<string, unknown> | undefined).data;
  }

  activityExecutionRequestStatement(key: WorkflowKey, requestType: string, requestId: string): CassandraStatement {
    return {
      query: `INSERT INTO executions(
          shard_id, type, namespace_id, workflow_id, run_id, visibility_ts, task_id, task_data, task_encoding
        ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?) IF NOT EXISTS`,
      parameters: [
        ...activityRequestRowValues(key, requestType, requestId, this.historyShardCount()),
        Buffer.alloc(0),
        'activity-request-marker',
      ],
    };
  }

  activityExecutionRequestUpsertStatement(key: WorkflowKey, requestType: string, requestId: string): CassandraStatement {
    return {
      query: `INSERT INTO executions(
          shard_id, type, namespace_id, workflow_id, run_id, visibility_ts, task_id, task_data, task_encoding
        ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)`,
      parameters: [
        ...activityRequestRowValues(key, requestType, requestId, this.historyShardCount()),
        Buffer.alloc(0),
        'activity-request-marker',
      ],
    };
  }

  activityExecutionRequestDataStatement(
    key: WorkflowKey,
    requestType: string,
    requestId: string,
    requestData: Uint8Array,
  ): CassandraStatement {
    if (!(requestData instanceof Uint8Array)) throw new TypeError('Cassandra Activity request data must be a byte array');
    return {
      query: `UPDATE executions SET task_data = ?, task_encoding = ?
        WHERE shard_id = ? AND type = ? AND namespace_id = ? AND workflow_id = ? AND run_id = ?
          AND visibility_ts = ? AND task_id = ?`,
      parameters: [Buffer.from(requestData), 'activity-request-data',
        ...activityRequestRowValues(key, requestType, requestId, this.historyShardCount())],
    };
  }

  clearActivityExecutionRequestDataStatement(
    key: WorkflowKey,
    requestType: string,
    requestId: string,
  ): CassandraStatement {
    return {
      query: `DELETE FROM executions WHERE shard_id = ? AND type = ? AND namespace_id = ? AND workflow_id = ?
        AND run_id = ? AND visibility_ts = ? AND task_id = ?`,
      parameters: activityRequestRowValues(key, requestType, requestId, this.historyShardCount()),
    };
  }
}

