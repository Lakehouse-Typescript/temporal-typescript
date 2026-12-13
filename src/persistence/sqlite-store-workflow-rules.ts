/**
 * Persistence of workflow rules and the record of which workflows a rule has been applied to.
 *
 * Invariants: mutations run in a transaction after assertNamespaceCanProgress; the
 * *InsideTransaction forms run in the caller's transaction.
 */
import type {
  WorkflowKey,
  WorkflowRuleListCursor,
  WorkflowRuleRecord,
  WorkflowRuleExpirationUpdate,
} from '../domain.js';
import type {
  WorkflowRuleCreationResult,
  WorkflowRuleListPage,
  WorkflowRuleListPosition,
} from './store.js';
import type { SQLiteEventStoreHost } from './sqlite-store-host.js';

/** Members of the owning store that this component reads; see SQLiteEventStoreHost. */
export type SQLiteWorkflowRuleStoreHost = Pick<SQLiteEventStoreHost,
  'db' | 'queueNamespaceReplicationInsideTransaction' | 'queueWorkflowReplicationInsideTransaction'
  | 'assertNamespaceCanProgress'
>;

function isWorkflowRuleExpirationDue(expirationTime: number | null, now: number): boolean {
  return expirationTime !== null && expirationTime > 0 && expirationTime <= now;
}

export class SQLiteWorkflowRuleStore {
  constructor(private readonly host: SQLiteWorkflowRuleStoreHost) {}

  createWorkflowRule(rule: WorkflowRuleRecord, maxWorkflowRules: number): WorkflowRuleCreationResult {
    if (!Number.isSafeInteger(maxWorkflowRules) || maxWorkflowRules < 0) {
      throw new RangeError('Workflow Rule limit must be a non-negative safe integer');
    }
    return this.host.db.transaction(() => {
      this.host.assertNamespaceCanProgress(rule.namespaceId);
      const expiredIdsToReuse = new Map<string, Uint8Array>();
      if (rule.createRequestId) {
        const request = this.host.db.prepare(`SELECT rule_id, rule_data, expiration_time FROM workflow_rules
          WHERE namespace_id = ? AND create_request_id = ?`).get(rule.namespaceId, rule.createRequestId) as {
            rule_id: string; rule_data: Buffer; expiration_time: number | null;
          } | undefined;
        if (request) {
          if (!isWorkflowRuleExpirationDue(request.expiration_time, rule.createdAt)) return 'already-exists';
          expiredIdsToReuse.set(request.rule_id, new Uint8Array(request.rule_data));
        }
      }
      const existing = this.host.db.prepare(`SELECT rule_data, expiration_time FROM workflow_rules
        WHERE namespace_id = ? AND rule_id = ?`).get(rule.namespaceId, rule.ruleId) as {
          rule_data: Buffer; expiration_time: number | null;
        } | undefined;
      if (existing) {
        if (!isWorkflowRuleExpirationDue(existing.expiration_time, rule.createdAt)) return 'already-exists';
        expiredIdsToReuse.set(rule.ruleId, new Uint8Array(existing.rule_data));
      }

      const count = this.countWorkflowRules(rule.namespaceId);
      let evicted = 0;
      const evictedRuleIds = new Set<string>();
      if (count >= maxWorkflowRules) {
        const requiredEvictions = count - maxWorkflowRules + 1;
        const expired = maxWorkflowRules > 0 ? this.host.db.prepare(`SELECT rule_id, rule_data FROM workflow_rules
          WHERE namespace_id = ? AND expiration_time > 0 AND expiration_time <= ?
          ORDER BY expiration_time, rule_id LIMIT ?`).all(rule.namespaceId, rule.createdAt, requiredEvictions) as Array<{
            rule_id: string; rule_data: Buffer;
          }> : undefined;
        if (expired?.length === requiredEvictions) {
          for (const candidate of expired) {
            if (!this.deleteWorkflowRuleInsideTransaction(
              rule.namespaceId, candidate.rule_id, new Uint8Array(candidate.rule_data), false,
            )) throw new Error(`Expired Workflow Rule ${candidate.rule_id} changed while reclaiming capacity`);
            evicted++;
            evictedRuleIds.add(candidate.rule_id);
          }
        }
        if (count - evicted >= maxWorkflowRules) return 'max-rules';
      }
      let reusedExpiredId = false;
      for (const [expiredRuleId, ruleData] of expiredIdsToReuse) {
        if (evictedRuleIds.has(expiredRuleId)) continue;
        if (!this.deleteWorkflowRuleInsideTransaction(rule.namespaceId, expiredRuleId, ruleData, false)) {
          throw new Error(`Expired Workflow Rule ${expiredRuleId} changed while reclaiming its ID`);
        }
        reusedExpiredId = true;
      }
      const result = this.host.db.prepare(`INSERT OR IGNORE INTO workflow_rules(
        namespace_id, rule_id, rule_data, create_request_id, scan_job_id, created_at, expiration_time
      ) VALUES (?, ?, ?, ?, ?, ?, ?)`)
        .run(rule.namespaceId, rule.ruleId, Buffer.from(rule.ruleData), rule.createRequestId, rule.scanJobId,
          rule.createdAt, rule.expirationTime);
      if (result.changes || evicted > 0 || reusedExpiredId) {
        this.host.queueNamespaceReplicationInsideTransaction(rule.namespaceId);
      }
      return result.changes ? 'created' : 'already-exists';
    })();
  }

  getWorkflowRule(namespaceId: string, ruleId: string): WorkflowRuleRecord | undefined {
    const row = this.host.db.prepare(`SELECT * FROM workflow_rules WHERE namespace_id = ? AND rule_id = ?`)
      .get(namespaceId, ruleId) as {
        namespace_id: string;
        rule_id: string;
        rule_data: Buffer;
        create_request_id: string;
        scan_job_id: string;
        created_at: number;
        expiration_time: number | null;
      } | undefined;
    return row ? {
      namespaceId: row.namespace_id,
      ruleId: row.rule_id,
      ruleData: new Uint8Array(row.rule_data),
      createRequestId: row.create_request_id,
      scanJobId: row.scan_job_id,
      createdAt: row.created_at,
      expirationTime: row.expiration_time,
    } : undefined;
  }

  getWorkflowRuleByRequest(namespaceId: string, requestId: string): WorkflowRuleRecord | undefined {
    if (!requestId) return undefined;
    const row = this.host.db.prepare(`SELECT * FROM workflow_rules WHERE namespace_id = ? AND create_request_id = ?`)
      .get(namespaceId, requestId) as {
        namespace_id: string;
        rule_id: string;
        rule_data: Buffer;
        create_request_id: string;
        scan_job_id: string;
        created_at: number;
        expiration_time: number | null;
      } | undefined;
    return row ? {
      namespaceId: row.namespace_id,
      ruleId: row.rule_id,
      ruleData: new Uint8Array(row.rule_data),
      createRequestId: row.create_request_id,
      scanJobId: row.scan_job_id,
      createdAt: row.created_at,
      expirationTime: row.expiration_time,
    } : undefined;
  }

  listWorkflowRules(namespaceId: string, pageSize: number, offset: number): WorkflowRuleRecord[] {
    const rows = this.host.db.prepare(`SELECT * FROM workflow_rules WHERE namespace_id = ?
      ORDER BY created_at, rule_id LIMIT ? OFFSET ?`).all(namespaceId, pageSize, offset) as Array<{
        namespace_id: string;
        rule_id: string;
        rule_data: Buffer;
        create_request_id: string;
        scan_job_id: string;
        created_at: number;
        expiration_time: number | null;
      }>;
    return rows.map(row => ({
      namespaceId: row.namespace_id,
      ruleId: row.rule_id,
      ruleData: new Uint8Array(row.rule_data),
      createRequestId: row.create_request_id,
      scanJobId: row.scan_job_id,
      createdAt: row.created_at,
      expirationTime: row.expiration_time,
    }));
  }

  listWorkflowRulesAfter(
    namespaceId: string,
    pageSize: number,
    cursor?: WorkflowRuleListCursor,
  ): WorkflowRuleRecord[] {
    if (!Number.isSafeInteger(pageSize) || pageSize < 0) {
      throw new RangeError('Workflow Rule page size must be a non-negative safe integer');
    }
    if (cursor && (!Number.isSafeInteger(cursor.createdAt) || cursor.createdAt < 0 || !cursor.ruleId.trim())) {
      throw new RangeError('Workflow Rule cursor must contain a valid creation time and rule ID');
    }
    const rows = cursor
      ? this.host.db.prepare(`SELECT * FROM workflow_rules WHERE namespace_id = ?
        AND (created_at > ? OR (created_at = ? AND rule_id > ?))
        ORDER BY created_at, rule_id LIMIT ?`).all(
        namespaceId, cursor.createdAt, cursor.createdAt, cursor.ruleId, pageSize,
      ) as Array<{
        namespace_id: string;
        rule_id: string;
        rule_data: Buffer;
        create_request_id: string;
        scan_job_id: string;
        created_at: number;
        expiration_time: number | null;
      }>
      : this.host.db.prepare(`SELECT * FROM workflow_rules WHERE namespace_id = ?
        ORDER BY created_at, rule_id LIMIT ?`).all(namespaceId, pageSize) as Array<{
          namespace_id: string;
          rule_id: string;
          rule_data: Buffer;
          create_request_id: string;
          scan_job_id: string;
          created_at: number;
          expiration_time: number | null;
        }>;
    return rows.map(row => ({
      namespaceId: row.namespace_id,
      ruleId: row.rule_id,
      ruleData: new Uint8Array(row.rule_data),
      createRequestId: row.create_request_id,
      scanJobId: row.scan_job_id,
      createdAt: row.created_at,
      expirationTime: row.expiration_time,
    }));
  }

  listWorkflowRulesPage(
    namespaceId: string,
    pageSize: number,
    position: WorkflowRuleListPosition,
    isVisible: (record: WorkflowRuleRecord) => boolean,
  ): WorkflowRuleListPage {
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
      const rows = cursor
        ? this.host.db.prepare(`SELECT * FROM workflow_rules WHERE namespace_id = ?
            AND (created_at > ? OR (created_at = ? AND rule_id > ?))
            ORDER BY created_at, rule_id LIMIT ?`)
          .all(namespaceId, cursor.createdAt, cursor.createdAt, cursor.ruleId, pageSizePerQuery) as Array<{
            namespace_id: string; rule_id: string; rule_data: Buffer; create_request_id: string;
            scan_job_id: string; created_at: number; expiration_time: number | null;
          }>
        : this.host.db.prepare(`SELECT * FROM workflow_rules WHERE namespace_id = ?
            ORDER BY created_at, rule_id LIMIT ?`)
          .all(namespaceId, pageSizePerQuery) as Array<{
            namespace_id: string; rule_id: string; rule_data: Buffer; create_request_id: string;
            scan_job_id: string; created_at: number; expiration_time: number | null;
          }>;
      if (!rows.length) break;
      for (const row of rows) {
        const nextCursor = { createdAt: row.created_at, ruleId: row.rule_id };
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
          createdAt: row.created_at,
          expirationTime: row.expiration_time,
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
      if (hasMore || rows.length < pageSizePerQuery) break;
    }
    return {
      records,
      hasMore,
      nextOffset,
      ...(hasMore && cursor ? { nextCursor: cursor } : {}),
    };
  }

  listDueWorkflowRules(now: number, limit: number, namespaceIds: readonly string[]): WorkflowRuleRecord[] {
    if (namespaceIds.length === 0) return [];
    const namespacePlaceholders = namespaceIds.map(() => '?').join(', ');
    const rows = this.host.db.prepare(`SELECT * FROM workflow_rules
      WHERE expiration_time > 0 AND expiration_time <= ? AND namespace_id IN (${namespacePlaceholders})
      ORDER BY expiration_time, namespace_id, rule_id LIMIT ?`).all(now, ...namespaceIds, limit) as Array<{
        namespace_id: string;
        rule_id: string;
        rule_data: Buffer;
        create_request_id: string;
        scan_job_id: string;
        created_at: number;
        expiration_time: number;
      }>;
    return rows.map(row => ({
      namespaceId: row.namespace_id,
      ruleId: row.rule_id,
      ruleData: new Uint8Array(row.rule_data),
      createRequestId: row.create_request_id,
      scanJobId: row.scan_job_id,
      createdAt: row.created_at,
      expirationTime: row.expiration_time,
    }));
  }

  setWorkflowRuleExpirations(
    namespaceId: string,
    updates: readonly WorkflowRuleExpirationUpdate[],
  ): boolean {
    for (const update of updates) if (!Number.isSafeInteger(update.expirationTime) || update.expirationTime < 0) {
      throw new RangeError('Workflow Rule expiration time must be a non-negative safe integer');
    }
    if (updates.length === 0) return false;
    return this.host.db.transaction(() => {
      this.host.assertNamespaceCanProgress(namespaceId);
      const updateRule = this.host.db.prepare(`UPDATE workflow_rules SET expiration_time = ?
        WHERE namespace_id = ? AND rule_id = ? AND rule_data = ? AND expiration_time IS NULL`)
      let changed = false;
      for (const update of updates) {
        if (updateRule.run(update.expirationTime, namespaceId, update.ruleId, Buffer.from(update.expectedRuleData)).changes) {
          changed = true;
        }
      }
      if (changed) this.host.queueNamespaceReplicationInsideTransaction(namespaceId);
      return changed;
    })();
  }

  countWorkflowRules(namespaceId: string): number {
    const row = this.host.db.prepare(`SELECT COUNT(*) AS count FROM workflow_rules WHERE namespace_id = ?`)
      .get(namespaceId) as { count: number };
    return row.count;
  }

  deleteWorkflowRule(namespaceId: string, ruleId: string, expectedRuleData?: Uint8Array): boolean {
    return this.host.db.transaction(() => {
      this.host.assertNamespaceCanProgress(namespaceId);
      return this.deleteWorkflowRuleInsideTransaction(namespaceId, ruleId, expectedRuleData);
    })();
  }

  private deleteWorkflowRuleInsideTransaction(
    namespaceId: string,
    ruleId: string,
    expectedRuleData?: Uint8Array,
    queueNamespaceReplication = true,
  ): boolean {
    const affectedWorkflows = this.host.db.prepare(`SELECT DISTINCT workflow_id, run_id
      FROM workflow_rule_applications WHERE namespace_id = ? AND rule_id = ?`)
      .all(namespaceId, ruleId) as Array<{ workflow_id: string; run_id: string }>;
    const deleted = expectedRuleData
      ? this.host.db.prepare(`DELETE FROM workflow_rules WHERE namespace_id = ? AND rule_id = ? AND rule_data = ?`)
        .run(namespaceId, ruleId, Buffer.from(expectedRuleData)).changes > 0
      : this.host.db.prepare(`DELETE FROM workflow_rules WHERE namespace_id = ? AND rule_id = ?`)
        .run(namespaceId, ruleId).changes > 0;
    if (deleted) {
      if (queueNamespaceReplication) this.host.queueNamespaceReplicationInsideTransaction(namespaceId);
      for (const workflow of affectedWorkflows) this.host.queueWorkflowReplicationInsideTransaction({
        namespaceId,
        workflowId: workflow.workflow_id,
        runId: workflow.run_id,
      });
    }
    return deleted;
  }

  hasWorkflowRuleApplication(namespaceId: string, ruleId: string, key: WorkflowKey, scheduledEventId: number): boolean {
    return Boolean(this.host.db.prepare(`SELECT 1 FROM workflow_rule_applications
      WHERE namespace_id = ? AND rule_id = ? AND workflow_id = ? AND run_id = ? AND scheduled_event_id = ?`)
      .get(namespaceId, ruleId, key.workflowId, key.runId, scheduledEventId));
  }

  recordWorkflowRuleApplication(namespaceId: string, ruleId: string, key: WorkflowKey, scheduledEventId: number): void {
    this.host.db.transaction(() => {
      this.recordWorkflowRuleApplicationInsideTransaction(namespaceId, ruleId, key, scheduledEventId);
    })();
  }

  recordWorkflowRuleApplicationInsideTransaction(
    namespaceId: string,
    ruleId: string,
    key: WorkflowKey,
    scheduledEventId: number,
    queueReplication = true,
  ): void {
    this.host.assertNamespaceCanProgress(namespaceId);
    const result = this.host.db.prepare(`INSERT OR IGNORE INTO workflow_rule_applications(
      namespace_id, rule_id, workflow_id, run_id, scheduled_event_id, applied_at
    ) VALUES (?, ?, ?, ?, ?, ?)`)
      .run(namespaceId, ruleId, key.workflowId, key.runId, scheduledEventId, Date.now());
    if (result.changes && queueReplication) this.host.queueWorkflowReplicationInsideTransaction(key);
  }
}
