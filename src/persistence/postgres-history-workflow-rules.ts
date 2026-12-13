/**
 * Persistence of workflow rules and the record of which workflows a rule has been applied to.
 *
 * Invariants: rule mutations run in their own transaction after assertNamespaceCanProgress;
 * recordWorkflowRuleApplication runs in withOwnedWorkflowTransaction for the target workflow, and
 * its *InsideTransaction form runs on the caller's client.
 */
import type { PoolClient } from 'pg';
import type {
  WorkflowKey,
  WorkflowRuleListCursor,
  WorkflowRuleRecord,
  WorkflowRuleExpirationUpdate,
} from '../domain.js';
import { withPostgresTransaction } from './postgres.js';
import type {
  WorkflowRuleCreationResult,
  WorkflowRuleListPage,
  WorkflowRuleListPosition,
} from './store.js';
import type { PostgresHistoryStoreHost } from './postgres-history-store-host.js';

/** Members of the owning store that this component reads; see PostgresHistoryStoreHost. */
export type PostgresWorkflowRuleStoreHost = Pick<PostgresHistoryStoreHost,
  'pool' | 'queueNamespaceReplicationInsideTransaction' | 'queueWorkflowReplicationInsideTransaction'
  | 'assertNamespaceCanProgress' | 'withOwnedWorkflowTransaction' | 'assertStarted'
>;

function isWorkflowRuleExpirationDue(expirationTime: number | string | null, now: number): boolean {
  if (expirationTime === null) return false;
  const milliseconds = Number(expirationTime);
  return Number.isSafeInteger(milliseconds) && milliseconds > 0 && milliseconds <= now;
}

export class PostgresWorkflowRuleStore {
  constructor(private readonly host: PostgresWorkflowRuleStoreHost) {}

  async createWorkflowRule(
    rule: WorkflowRuleRecord,
    maxWorkflowRules: number,
  ): Promise<WorkflowRuleCreationResult> {
    this.host.assertStarted();
    if (!Number.isSafeInteger(maxWorkflowRules) || maxWorkflowRules < 0) {
      throw new RangeError('Workflow Rule limit must be a non-negative safe integer');
    }
    return withPostgresTransaction(this.host.pool, async client => {
      await this.host.assertNamespaceCanProgress(client, rule.namespaceId, true);
      const expiredIdsToReuse = new Map<string, Uint8Array>();
      if (rule.createRequestId) {
        const request = await client.query<{
          rule_id: string; rule_data: Buffer; expiration_time: string | number | null;
        }>(`SELECT rule_id, rule_data, expiration_time FROM workflow_rules
          WHERE namespace_id = $1 AND create_request_id = $2`, [rule.namespaceId, rule.createRequestId]);
        const existingRequest = request.rows[0];
        if (existingRequest) {
          if (!isWorkflowRuleExpirationDue(existingRequest.expiration_time, rule.createdAt)) return 'already-exists';
          expiredIdsToReuse.set(existingRequest.rule_id, new Uint8Array(existingRequest.rule_data));
        }
      }
      const existing = await client.query<{
        rule_data: Buffer; expiration_time: string | number | null;
      }>('SELECT rule_data, expiration_time FROM workflow_rules WHERE namespace_id = $1 AND rule_id = $2',
      [rule.namespaceId, rule.ruleId]);
      const existingRule = existing.rows[0];
      if (existingRule) {
        if (!isWorkflowRuleExpirationDue(existingRule.expiration_time, rule.createdAt)) return 'already-exists';
        expiredIdsToReuse.set(rule.ruleId, new Uint8Array(existingRule.rule_data));
      }

      const countResult = await client.query<{ count: string | number }>(
        'SELECT COUNT(*) AS count FROM workflow_rules WHERE namespace_id = $1', [rule.namespaceId]);
      const count = Number(countResult.rows[0]?.count ?? 0);
      let evicted = 0;
      const evictedRuleIds = new Set<string>();
      if (count >= maxWorkflowRules) {
        const requiredEvictions = count - maxWorkflowRules + 1;
        const expired = maxWorkflowRules > 0 ? await client.query<{ rule_id: string; rule_data: Buffer }>(`SELECT rule_id, rule_data
          FROM workflow_rules WHERE namespace_id = $1 AND expiration_time IS NOT NULL
            AND expiration_time > 0 AND expiration_time <= $2
          ORDER BY expiration_time, rule_id LIMIT $3 FOR UPDATE`, [rule.namespaceId, rule.createdAt, requiredEvictions])
          : undefined;
        if (expired?.rows.length === requiredEvictions) {
          for (const candidate of expired.rows) {
            const deleted = await this.deleteWorkflowRuleInsideTransaction(
              client, rule.namespaceId, candidate.rule_id, new Uint8Array(candidate.rule_data), false,
            );
            if (!deleted) throw new Error(`Expired Workflow Rule ${candidate.rule_id} changed while reclaiming capacity`);
            evicted++;
            evictedRuleIds.add(candidate.rule_id);
          }
        }
        if (count - evicted >= maxWorkflowRules) return 'max-rules';
      }
      let reusedExpiredId = false;
      for (const [expiredRuleId, ruleData] of expiredIdsToReuse) {
        if (evictedRuleIds.has(expiredRuleId)) continue;
        const deleted = await this.deleteWorkflowRuleInsideTransaction(
          client, rule.namespaceId, expiredRuleId, ruleData, false,
        );
        if (!deleted) throw new Error(`Expired Workflow Rule ${expiredRuleId} changed while reclaiming its ID`);
        reusedExpiredId = true;
      }
      const result = await client.query(`INSERT INTO workflow_rules(
          namespace_id, rule_id, rule_data, create_request_id, scan_job_id, created_at, expiration_time
        ) VALUES ($1, $2, $3, $4, $5, $6, $7) ON CONFLICT DO NOTHING`, [
        rule.namespaceId, rule.ruleId, Buffer.from(rule.ruleData), rule.createRequestId, rule.scanJobId,
        rule.createdAt, rule.expirationTime,
      ]);
      if (result.rowCount || evicted > 0 || reusedExpiredId) {
        await this.host.queueNamespaceReplicationInsideTransaction(client, rule.namespaceId);
      }
      return result.rowCount === 1 ? 'created' : 'already-exists';
    });
  }

  async getWorkflowRule(namespaceId: string, ruleId: string): Promise<WorkflowRuleRecord | undefined> {
    this.host.assertStarted();
    const result = await this.host.pool.query<{
      namespace_id: string; rule_id: string; rule_data: Buffer;
      create_request_id: string; scan_job_id: string; created_at: string | number;
      expiration_time: string | number | null;
    }>('SELECT * FROM workflow_rules WHERE namespace_id = $1 AND rule_id = $2', [namespaceId, ruleId]);
    const row = result.rows[0];
    return row ? {
      namespaceId: row.namespace_id,
      ruleId: row.rule_id,
      ruleData: new Uint8Array(row.rule_data),
      createRequestId: row.create_request_id,
      scanJobId: row.scan_job_id,
      createdAt: Number(row.created_at),
      expirationTime: row.expiration_time === null ? null : Number(row.expiration_time),
    } : undefined;
  }

  async getWorkflowRuleByRequest(namespaceId: string, requestId: string): Promise<WorkflowRuleRecord | undefined> {
    this.host.assertStarted();
    if (!requestId) return undefined;
    const result = await this.host.pool.query<{
      namespace_id: string; rule_id: string; rule_data: Buffer;
      create_request_id: string; scan_job_id: string; created_at: string | number;
      expiration_time: string | number | null;
    }>('SELECT * FROM workflow_rules WHERE namespace_id = $1 AND create_request_id = $2', [namespaceId, requestId]);
    const row = result.rows[0];
    return row ? {
      namespaceId: row.namespace_id,
      ruleId: row.rule_id,
      ruleData: new Uint8Array(row.rule_data),
      createRequestId: row.create_request_id,
      scanJobId: row.scan_job_id,
      createdAt: Number(row.created_at),
      expirationTime: row.expiration_time === null ? null : Number(row.expiration_time),
    } : undefined;
  }

  async listWorkflowRules(namespaceId: string, pageSize: number, offset: number): Promise<WorkflowRuleRecord[]> {
    this.host.assertStarted();
    const result = await this.host.pool.query<{
      namespace_id: string; rule_id: string; rule_data: Buffer;
      create_request_id: string; scan_job_id: string; created_at: string | number;
      expiration_time: string | number | null;
    }>(`SELECT * FROM workflow_rules WHERE namespace_id = $1 ORDER BY created_at, rule_id LIMIT $2 OFFSET $3`,
    [namespaceId, pageSize, offset]);
    return result.rows.map(row => ({
      namespaceId: row.namespace_id,
      ruleId: row.rule_id,
      ruleData: new Uint8Array(row.rule_data),
      createRequestId: row.create_request_id,
      scanJobId: row.scan_job_id,
      createdAt: Number(row.created_at),
      expirationTime: row.expiration_time === null ? null : Number(row.expiration_time),
    }));
  }

  async listWorkflowRulesAfter(
    namespaceId: string,
    pageSize: number,
    cursor?: WorkflowRuleListCursor,
  ): Promise<WorkflowRuleRecord[]> {
    this.host.assertStarted();
    if (!Number.isSafeInteger(pageSize) || pageSize < 0) {
      throw new RangeError('Workflow Rule page size must be a non-negative safe integer');
    }
    if (cursor && (!Number.isSafeInteger(cursor.createdAt) || cursor.createdAt < 0 || !cursor.ruleId.trim())) {
      throw new RangeError('Workflow Rule cursor must contain a valid creation time and rule ID');
    }
    const result = cursor
      ? await this.host.pool.query<{
        namespace_id: string; rule_id: string; rule_data: Buffer;
        create_request_id: string; scan_job_id: string; created_at: string | number;
        expiration_time: string | number | null;
      }>(`SELECT * FROM workflow_rules WHERE namespace_id = $1
        AND (created_at > $2 OR (created_at = $2 AND rule_id > $3))
        ORDER BY created_at, rule_id LIMIT $4`, [namespaceId, cursor.createdAt, cursor.ruleId, pageSize])
      : await this.host.pool.query<{
        namespace_id: string; rule_id: string; rule_data: Buffer;
        create_request_id: string; scan_job_id: string; created_at: string | number;
        expiration_time: string | number | null;
      }>(`SELECT * FROM workflow_rules WHERE namespace_id = $1
        ORDER BY created_at, rule_id LIMIT $2`, [namespaceId, pageSize]);
    return result.rows.map(row => ({
      namespaceId: row.namespace_id,
      ruleId: row.rule_id,
      ruleData: new Uint8Array(row.rule_data),
      createRequestId: row.create_request_id,
      scanJobId: row.scan_job_id,
      createdAt: Number(row.created_at),
      expirationTime: row.expiration_time === null ? null : Number(row.expiration_time),
    }));
  }

  async listWorkflowRulesPage(
    namespaceId: string,
    pageSize: number,
    position: WorkflowRuleListPosition,
    isVisible: (record: WorkflowRuleRecord) => boolean,
  ): Promise<WorkflowRuleListPage> {
    this.host.assertStarted();
    if (!Number.isSafeInteger(pageSize) || pageSize < 1 || !Number.isSafeInteger(position.offset) || position.offset < 0 ||
      typeof isVisible !== 'function') {
      throw new RangeError('Workflow Rule page size, offset, or visibility filter is invalid');
    }
    let cursor = position.cursor;
    if (cursor && (!Number.isSafeInteger(cursor.createdAt) || cursor.createdAt < 0 || !cursor.ruleId.trim())) {
      throw new RangeError('Workflow Rule cursor must contain a valid creation time and rule ID');
    }
    let rowsToSkip = cursor ? 0 : position.offset;
    let nextOffset = position.offset;
    const pageSizePerQuery = 500;
    const records: WorkflowRuleRecord[] = [];
    let hasMore = false;
    for (;;) {
      const result = cursor
        ? await this.host.pool.query<{
          namespace_id: string; rule_id: string; rule_data: Buffer;
          create_request_id: string; scan_job_id: string; created_at: string | number;
          expiration_time: string | number | null;
        }>(`SELECT * FROM workflow_rules WHERE namespace_id = $1
            AND (created_at > $2 OR (created_at = $2 AND rule_id > $3))
            ORDER BY created_at, rule_id LIMIT $4`, [namespaceId, cursor.createdAt, cursor.ruleId, pageSizePerQuery])
        : await this.host.pool.query<{
          namespace_id: string; rule_id: string; rule_data: Buffer;
          create_request_id: string; scan_job_id: string; created_at: string | number;
          expiration_time: string | number | null;
        }>(`SELECT * FROM workflow_rules WHERE namespace_id = $1
            ORDER BY created_at, rule_id LIMIT $2`, [namespaceId, pageSizePerQuery]);
      if (!result.rows.length) break;
      for (const row of result.rows) {
        const nextCursor = { createdAt: Number(row.created_at), ruleId: row.rule_id };
        if (rowsToSkip > 0) {
          rowsToSkip--;
          cursor = nextCursor;
          continue;
        }
        const record: WorkflowRuleRecord = {
          namespaceId: row.namespace_id,
          ruleId: row.rule_id,
          ruleData: new Uint8Array(row.rule_data),
          createRequestId: row.create_request_id,
          scanJobId: row.scan_job_id,
          createdAt: Number(row.created_at),
          expirationTime: row.expiration_time === null ? null : Number(row.expiration_time),
        };
        if (isVisible(record)) {
          if (records.length === pageSize) {
            hasMore = true;
            break;
          }
          records.push(record);
        }
        cursor = nextCursor;
        nextOffset++;
      }
      if (hasMore || result.rows.length < pageSizePerQuery) break;
    }
    return {
      records,
      hasMore,
      nextOffset,
      ...(hasMore && cursor ? { nextCursor: cursor } : {}),
    };
  }

  async listDueWorkflowRules(now: number, limit: number, namespaceIds: readonly string[]): Promise<WorkflowRuleRecord[]> {
    this.host.assertStarted();
    if (namespaceIds.length === 0) return [];
    const result = await this.host.pool.query<{
      namespace_id: string; rule_id: string; rule_data: Buffer;
      create_request_id: string; scan_job_id: string; created_at: string | number;
      expiration_time: string | number;
    }>(`SELECT * FROM workflow_rules WHERE expiration_time > 0 AND expiration_time <= $1
      AND namespace_id = ANY($2::text[])
      ORDER BY expiration_time, namespace_id, rule_id LIMIT $3`, [now, [...namespaceIds], limit]);
    return result.rows.map(row => ({
      namespaceId: row.namespace_id,
      ruleId: row.rule_id,
      ruleData: new Uint8Array(row.rule_data),
      createRequestId: row.create_request_id,
      scanJobId: row.scan_job_id,
      createdAt: Number(row.created_at),
      expirationTime: Number(row.expiration_time),
    }));
  }

  async setWorkflowRuleExpirations(
    namespaceId: string,
    updates: readonly WorkflowRuleExpirationUpdate[],
  ): Promise<boolean> {
    this.host.assertStarted();
    for (const update of updates) if (!Number.isSafeInteger(update.expirationTime) || update.expirationTime < 0) {
      throw new RangeError('Workflow Rule expiration time must be a non-negative safe integer');
    }
    if (updates.length === 0) return false;
    return withPostgresTransaction(this.host.pool, async client => {
      await this.host.assertNamespaceCanProgress(client, namespaceId);
      let changed = false;
      for (const update of updates) {
        const result = await client.query(`UPDATE workflow_rules SET expiration_time = $1
          WHERE namespace_id = $2 AND rule_id = $3 AND rule_data = $4 AND expiration_time IS NULL`, [
          update.expirationTime, namespaceId, update.ruleId, Buffer.from(update.expectedRuleData),
        ]);
        if (result.rowCount) changed = true;
      }
      if (changed) await this.host.queueNamespaceReplicationInsideTransaction(client, namespaceId);
      return changed;
    });
  }

  async countWorkflowRules(namespaceId: string): Promise<number> {
    this.host.assertStarted();
    const result = await this.host.pool.query<{ count: string | number }>(
      'SELECT COUNT(*) AS count FROM workflow_rules WHERE namespace_id = $1', [namespaceId]);
    return Number(result.rows[0]?.count ?? 0);
  }

  async deleteWorkflowRule(namespaceId: string, ruleId: string, expectedRuleData?: Uint8Array): Promise<boolean> {
    this.host.assertStarted();
    return withPostgresTransaction(this.host.pool, async client => {
      await this.host.assertNamespaceCanProgress(client, namespaceId, true);
      return this.deleteWorkflowRuleInsideTransaction(client, namespaceId, ruleId, expectedRuleData);
    });
  }

  private async deleteWorkflowRuleInsideTransaction(
    client: PoolClient,
    namespaceId: string,
    ruleId: string,
    expectedRuleData?: Uint8Array,
    queueNamespaceReplication = true,
  ): Promise<boolean> {
    const affectedWorkflows = await client.query<{ workflow_id: string; run_id: string }>(`SELECT DISTINCT workflow_id, run_id
      FROM workflow_rule_applications WHERE namespace_id = $1 AND rule_id = $2`, [namespaceId, ruleId]);
    const result = expectedRuleData
      ? await client.query('DELETE FROM workflow_rules WHERE namespace_id = $1 AND rule_id = $2 AND rule_data = $3',
        [namespaceId, ruleId, Buffer.from(expectedRuleData)])
      : await client.query('DELETE FROM workflow_rules WHERE namespace_id = $1 AND rule_id = $2',
        [namespaceId, ruleId]);
    if (result.rowCount) {
      if (queueNamespaceReplication) await this.host.queueNamespaceReplicationInsideTransaction(client, namespaceId);
      for (const workflow of affectedWorkflows.rows) await this.host.queueWorkflowReplicationInsideTransaction(client, {
        namespaceId,
        workflowId: workflow.workflow_id,
        runId: workflow.run_id,
      });
    }
    return result.rowCount === 1;
  }

  async hasWorkflowRuleApplication(
    namespaceId: string,
    ruleId: string,
    key: WorkflowKey,
    scheduledEventId: number,
  ): Promise<boolean> {
    this.host.assertStarted();
    const result = await this.host.pool.query(`SELECT 1 FROM workflow_rule_applications
      WHERE namespace_id = $1 AND rule_id = $2 AND workflow_id = $3 AND run_id = $4 AND scheduled_event_id = $5`,
    [namespaceId, ruleId, key.workflowId, key.runId, scheduledEventId]);
    return result.rowCount === 1;
  }

  async recordWorkflowRuleApplication(
    namespaceId: string,
    ruleId: string,
    key: WorkflowKey,
    scheduledEventId: number,
  ): Promise<void> {
    this.host.assertStarted();
    await this.host.withOwnedWorkflowTransaction(key, async client => {
      await this.recordWorkflowRuleApplicationInsideTransaction(client, namespaceId, ruleId, key, scheduledEventId);
    });
  }

  async recordWorkflowRuleApplicationInsideTransaction(
    client: PoolClient,
    namespaceId: string,
    ruleId: string,
    key: WorkflowKey,
    scheduledEventId: number,
    queueReplication = true,
  ): Promise<void> {
    await this.host.assertNamespaceCanProgress(client, namespaceId);
    const result = await client.query(`INSERT INTO workflow_rule_applications(
        namespace_id, rule_id, workflow_id, run_id, scheduled_event_id, applied_at
      ) VALUES ($1, $2, $3, $4, $5, $6) ON CONFLICT DO NOTHING`, [
      namespaceId, ruleId, key.workflowId, key.runId, scheduledEventId, Date.now(),
    ]);
    if (result.rowCount && queueReplication) await this.host.queueWorkflowReplicationInsideTransaction(client, key);
  }
}
