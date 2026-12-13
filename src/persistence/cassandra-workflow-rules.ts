import { randomUUID } from 'node:crypto';
import { parseCassandraUuid, requireSafeInteger } from './cassandra-shared.js';
import { types } from 'cassandra-driver';
import type {
  ActivityPauseRecord,
  WorkflowKey,
  WorkflowRuleListCursor,
  WorkflowRuleExpirationUpdate,
  WorkflowRuleRecord,
} from '../domain.js';
import type {
  WorkflowRuleCreationResult,
  WorkflowRuleListPage,
  WorkflowRuleListPosition,
} from './store.js';
import { cassandraInt64, type CassandraConnection } from './cassandra.js';
import { leaseRefreshIntervalMs, monotonicNow } from '../timers.js';

const workflowRuleMutationLeaseMs = 30_000;
const workflowRuleMutationWaitMs = 15_000;
const workflowRuleApplicationReadConcurrency = 16;
const workflowRuleApplicationReadPageSize = 500;

interface WorkflowRuleRow {
  namespace_id: unknown;
  rule_id: unknown;
  rule_data: unknown;
  create_request_id: unknown;
  scan_job_id: unknown;
  created_at: unknown;
  expiration_time: unknown;
  generation: unknown;
  deleted: unknown;
}

interface WorkflowRuleExpirationRow {
  bucket: unknown;
  expiration_time: unknown;
  namespace_id: unknown;
  rule_id: unknown;
}

interface WorkflowRuleRequestRow {
  rule_id: unknown;
}

interface WorkflowRuleMutationLockRow {
  lock_owner: unknown;
  lease_until: unknown;
}

export interface WorkflowRuleApplicationSnapshot {
  ruleId: string;
  scheduledEventId: number;
  appliedAt: number;
}

function uuid(value: string, field: string): types.Uuid {
  return parseCassandraUuid(value, `Cassandra Workflow Rule ${field} must be a UUID`);
}

function uuidString(value: unknown): string {
  if (typeof value !== 'string' && (!value || typeof value !== 'object' || !('toString' in value))) {
    throw new TypeError('Cassandra Workflow Rule row has an invalid namespace ID');
  }
  return uuid(String(value), 'namespace ID').toString();
}

function text(value: unknown, field: string): string {
  if (typeof value !== 'string') throw new TypeError(`Cassandra Workflow Rule ${field} must be a string`);
  return value;
}

function requiredText(value: unknown, field: string): string {
  const result = text(value, field);
  if (!result.trim()) throw new TypeError(`Cassandra Workflow Rule ${field} must not be empty`);
  return result;
}

function safeNumber(value: unknown, field: string): number {
  return requireSafeInteger(value, `Cassandra Workflow Rule ${field} exceeds the safe integer range`,
    `Cassandra Workflow Rule ${field} is missing`);
}

export function workflowRuleExpirationBucket(namespaceId: string, ruleId: string): number {
  let hash = 2_166_136_261;
  for (const character of `${uuid(namespaceId, 'namespace ID').toString()}\u0000${ruleId}`) {
    hash = Math.imul(hash ^ character.charCodeAt(0), 16_777_619);
  }
  return (hash >>> 0) % 64;
}

function workflowRuleRecord(row: WorkflowRuleRow): WorkflowRuleRecord {
  const createdAt = safeNumber(row.created_at, 'creation time');
  if (createdAt < 0 || !(row.rule_data instanceof Uint8Array)) {
    throw new TypeError('Cassandra Workflow Rule row has invalid data or creation time');
  }
  return {
    namespaceId: uuidString(row.namespace_id),
    ruleId: requiredText(row.rule_id, 'rule ID'),
    ruleData: new Uint8Array(row.rule_data),
    createRequestId: text(row.create_request_id, 'create request ID'),
    scanJobId: text(row.scan_job_id, 'scan job ID'),
    createdAt,
    expirationTime: row.expiration_time === null || row.expiration_time === undefined
      ? null : safeNumber(row.expiration_time, 'expiration time'),
    generation: requiredText(row.generation, 'rule generation'),
  };
}

function compareWorkflowRuleRecords(left: WorkflowRuleRecord, right: WorkflowRuleRecord): number {
  return left.createdAt - right.createdAt || compareText(left.ruleId, right.ruleId);
}

function retainFirstWorkflowRule(heap: WorkflowRuleRecord[], candidate: WorkflowRuleRecord, limit: number): void {
  if (heap.length < limit) {
    heap.push(candidate);
    let child = heap.length - 1;
    while (child > 0) {
      const parent = Math.floor((child - 1) / 2);
      if (compareWorkflowRuleRecords(heap[parent]!, heap[child]!) >= 0) break;
      [heap[parent], heap[child]] = [heap[child]!, heap[parent]!];
      child = parent;
    }
    return;
  }

  if (compareWorkflowRuleRecords(candidate, heap[0]!) >= 0) return;
  heap[0] = candidate;
  let parent = 0;
  while (true) {
    const left = parent * 2 + 1;
    const right = left + 1;
    let largest = parent;
    if (left < heap.length && compareWorkflowRuleRecords(heap[left]!, heap[largest]!) > 0) largest = left;
    if (right < heap.length && compareWorkflowRuleRecords(heap[right]!, heap[largest]!) > 0) largest = right;
    if (largest === parent) break;
    [heap[parent], heap[largest]] = [heap[largest]!, heap[parent]!];
    parent = largest;
  }
}

function validateRule(rule: WorkflowRuleRecord): void {
  uuid(rule.namespaceId, 'namespace ID');
  requiredText(rule.ruleId, 'rule ID');
  if (!(rule.ruleData instanceof Uint8Array)) throw new TypeError('Cassandra Workflow Rule data must be bytes');
  text(rule.createRequestId, 'create request ID');
  text(rule.scanJobId, 'scan job ID');
  if (!Number.isSafeInteger(rule.createdAt) || rule.createdAt < 0) {
    throw new RangeError('Cassandra Workflow Rule creation time must be a non-negative safe integer');
  }
  if (rule.expirationTime !== null && (!Number.isSafeInteger(rule.expirationTime) || rule.expirationTime < 0)) {
    throw new RangeError('Cassandra Workflow Rule expiration time must be null or a non-negative safe integer');
  }
}

function compareText(left: string, right: string): number {
  return left < right ? -1 : left > right ? 1 : 0;
}

function isWorkflowRuleExpirationDue(expirationTime: unknown, now: number): boolean {
  if (expirationTime === null || expirationTime === undefined) return false;
  const milliseconds = safeNumber(expirationTime, 'expiration time');
  return milliseconds > 0 && milliseconds <= now;
}

export class CassandraWorkflowRuleStore {
  constructor(private readonly connection: CassandraConnection) {}

  async createWorkflowRule(
    rule: WorkflowRuleRecord,
    maxWorkflowRules: number,
  ): Promise<WorkflowRuleCreationResult> {
    validateRule(rule);
    if (!Number.isSafeInteger(maxWorkflowRules) || maxWorkflowRules < 0) {
      throw new RangeError('Cassandra Workflow Rule limit must be a non-negative safe integer');
    }
    const namespaceId = uuid(rule.namespaceId, 'namespace ID');
    return this.withNamespaceMutationLock(namespaceId, async assertLockHeld => {
      const expiredIdsToReuse = new Set<string>();
      if (rule.createRequestId) {
        const request = await this.readRequest(namespaceId, rule.createRequestId);
        if (request) {
          const requestRuleId = requiredText(request.rule_id, 'indexed rule ID');
          const existing = await this.readRuleRow(namespaceId, requestRuleId);
          if (existing && existing.deleted !== true) {
            if (!isWorkflowRuleExpirationDue(existing.expiration_time, rule.createdAt)) return 'already-exists';
            expiredIdsToReuse.add(requestRuleId);
          }
        }
      }
      const existing = await this.readRuleRow(namespaceId, rule.ruleId);
      if (existing && existing.deleted !== true && !isWorkflowRuleExpirationDue(existing.expiration_time, rule.createdAt)) {
        return 'already-exists';
      }
      if (existing && existing.deleted === true && !await this.deleteWorkflowRuleLocked(namespaceId, rule.ruleId, assertLockHeld)) {
        throw new Error(`Workflow Rule ${rule.ruleId} changed while finishing its interrupted delete`);
      }

      let count = await this.countWorkflowRules(namespaceId.toString());
      const evictedRuleIds = new Set<string>();
      if (count >= maxWorkflowRules) {
        const requiredEvictions = count - maxWorkflowRules + 1;
        if (maxWorkflowRules > 0) {
          const expiredRuleIds = await this.expiredWorkflowRuleIds(namespaceId, rule.createdAt, requiredEvictions);
          if (expiredRuleIds.length === requiredEvictions) {
            for (const expiredRuleId of expiredRuleIds) {
              if (!await this.deleteWorkflowRuleLocked(namespaceId, expiredRuleId, assertLockHeld)) {
                throw new Error(`Expired Workflow Rule ${expiredRuleId} changed while reclaiming capacity`);
              }
              count--;
              evictedRuleIds.add(expiredRuleId);
            }
          }
        }
        if (count >= maxWorkflowRules) return 'max-rules';
      }

      for (const expiredRuleId of expiredIdsToReuse) {
        if (evictedRuleIds.has(expiredRuleId)) continue;
        if (!await this.deleteWorkflowRuleLocked(namespaceId, expiredRuleId, assertLockHeld)) {
          throw new Error(`Expired Workflow Rule ${expiredRuleId} changed while reclaiming its ID`);
        }
      }

      return this.createWorkflowRuleLocked(rule, namespaceId, assertLockHeld);
    });
  }

  private async createWorkflowRuleLocked(
    rule: WorkflowRuleRecord,
    namespaceId: types.Uuid,
    assertLockHeld: () => void,
  ): Promise<WorkflowRuleCreationResult> {
    const generation = randomUUID();
    let claimedRequest = false;
    if (rule.createRequestId) {
      assertLockHeld();
      const claim = await this.connection.execute(`INSERT INTO ts_workflow_rule_requests_by_namespace(
        namespace_id, create_request_id, rule_id
      ) VALUES (?, ?, ?) IF NOT EXISTS`, [namespaceId, rule.createRequestId, rule.ruleId], this.connection.conditionalOptions());
      claimedRequest = claim.wasApplied();
      if (!claimedRequest) {
        const existingRequest = await this.readRequest(namespaceId, rule.createRequestId);
        if (!existingRequest) return 'already-exists';
        const existingRuleId = requiredText(existingRequest.rule_id, 'indexed rule ID');
        const existingRule = await this.readRuleRow(namespaceId, existingRuleId);
        if (existingRule && existingRule.deleted !== true) return 'already-exists';
        assertLockHeld();
        const repaired = await this.connection.execute(`UPDATE ts_workflow_rule_requests_by_namespace SET rule_id = ?
          WHERE namespace_id = ? AND create_request_id = ? IF rule_id = ?`, [
          rule.ruleId, namespaceId, rule.createRequestId, existingRuleId,
        ], this.connection.conditionalOptions());
        if (!repaired.wasApplied()) return 'already-exists';
        claimedRequest = true;
      }
    }

    if (rule.expirationTime !== null && rule.expirationTime > 0) {
      assertLockHeld();
      await this.connection.execute(`INSERT INTO ts_workflow_rule_expirations_by_bucket(
        bucket, expiration_time, namespace_id, rule_id
      ) VALUES (?, ?, ?, ?)`, [workflowRuleExpirationBucket(rule.namespaceId, rule.ruleId),
        cassandraInt64(rule.expirationTime, 'workflow rule expiration time'), namespaceId, rule.ruleId]);
    }

    assertLockHeld();
    const inserted = await this.connection.execute(`INSERT INTO ts_workflow_rules_by_namespace(
      namespace_id, rule_id, rule_data, create_request_id, scan_job_id, created_at, expiration_time, generation, deleted
    ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, false) IF NOT EXISTS`, [
      namespaceId, rule.ruleId, Buffer.from(rule.ruleData), rule.createRequestId, rule.scanJobId,
      cassandraInt64(rule.createdAt, 'workflow rule creation time'), rule.expirationTime === null ? null
        : cassandraInt64(rule.expirationTime, 'workflow rule expiration time'), generation,
    ], this.connection.conditionalOptions());
    if (inserted.wasApplied()) return 'created';
    if (rule.expirationTime !== null && rule.expirationTime > 0) {
      const current = await this.readRuleRow(namespaceId, rule.ruleId);
      const currentRule = current && current.deleted !== true ? workflowRuleRecord(current) : undefined;
      if (currentRule?.expirationTime !== rule.expirationTime) {
        await this.deleteWorkflowRuleExpirationIndex(namespaceId.toString(), rule.ruleId, rule.expirationTime);
      }
    }
    if (claimedRequest) {
      assertLockHeld();
      await this.connection.execute(`DELETE FROM ts_workflow_rule_requests_by_namespace
        WHERE namespace_id = ? AND create_request_id = ? IF rule_id = ?`,
      [namespaceId, rule.createRequestId, rule.ruleId], this.connection.conditionalOptions());
    }
    return 'already-exists';
  }

  async getWorkflowRule(namespaceIdValue: string, ruleId: string): Promise<WorkflowRuleRecord | undefined> {
    const row = await this.readRuleRow(uuid(namespaceIdValue, 'namespace ID'), ruleId);
    return !row || row.deleted === true ? undefined : workflowRuleRecord(row);
  }

  async getWorkflowRuleByRequest(namespaceIdValue: string, requestId: string): Promise<WorkflowRuleRecord | undefined> {
    if (!requestId) return undefined;
    const namespaceId = uuid(namespaceIdValue, 'namespace ID');
    const request = await this.readRequest(namespaceId, requestId);
    if (!request) return undefined;
    const row = await this.readRuleRow(namespaceId, requiredText(request.rule_id, 'indexed rule ID'));
    if (!row || row.deleted === true || row.create_request_id !== requestId) return undefined;
    return workflowRuleRecord(row);
  }

  async listWorkflowRules(namespaceIdValue: string, pageSize: number, offset: number): Promise<WorkflowRuleRecord[]> {
    this.validatePage(pageSize, offset);
    if (pageSize === 0) return [];
    const namespaceId = uuid(namespaceIdValue, 'namespace ID');
    const retainCount = Math.min(offset + pageSize, Number.MAX_SAFE_INTEGER);
    const records: WorkflowRuleRecord[] = [];
    for await (const row of this.scan<WorkflowRuleRow>(`SELECT * FROM ts_workflow_rules_by_namespace
      WHERE namespace_id = ?`, [namespaceId], 500)) {
      if (row.deleted === true) continue;
      retainFirstWorkflowRule(records, workflowRuleRecord(row), retainCount);
    }
    records.sort(compareWorkflowRuleRecords);
    return records.slice(offset, offset + pageSize);
  }

  async listWorkflowRulesAfter(
    namespaceIdValue: string,
    pageSize: number,
    cursor?: WorkflowRuleListCursor,
  ): Promise<WorkflowRuleRecord[]> {
    this.validatePage(pageSize, 0);
    if (pageSize === 0) return [];
    if (cursor && (!Number.isSafeInteger(cursor.createdAt) || cursor.createdAt < 0)) {
      throw new RangeError('Cassandra Workflow Rule cursor creation time must be a non-negative safe integer');
    }
    const cursorRuleId = cursor ? requiredText(cursor.ruleId, 'cursor rule ID') : undefined;
    const namespaceId = uuid(namespaceIdValue, 'namespace ID');
    const records: WorkflowRuleRecord[] = [];
    for await (const row of this.scan<WorkflowRuleRow>(`SELECT * FROM ts_workflow_rules_by_namespace
      WHERE namespace_id = ?`, [namespaceId], 500)) {
      if (row.deleted === true) continue;
      const record = workflowRuleRecord(row);
      if (cursor && cursorRuleId !== undefined &&
        (record.createdAt < cursor.createdAt ||
          (record.createdAt === cursor.createdAt && compareText(record.ruleId, cursorRuleId) <= 0))) continue;
      retainFirstWorkflowRule(records, record, pageSize);
    }
    return records.sort(compareWorkflowRuleRecords);
  }

  async listWorkflowRulesPage(
    namespaceIdValue: string,
    pageSize: number,
    position: WorkflowRuleListPosition,
    isVisible: (record: WorkflowRuleRecord) => boolean,
  ): Promise<WorkflowRuleListPage> {
    this.validatePage(pageSize, position.offset);
    if (pageSize < 1 || typeof isVisible !== 'function') {
      throw new RangeError('Cassandra Workflow Rule page size or visibility filter is invalid');
    }
    const cursor = position.cursor;
    if (cursor && (!Number.isSafeInteger(cursor.createdAt) || cursor.createdAt < 0)) {
      throw new RangeError('Cassandra Workflow Rule cursor creation time must be a non-negative safe integer');
    }
    const cursorRuleId = cursor ? requiredText(cursor.ruleId, 'cursor rule ID') : undefined;
    const namespaceId = uuid(namespaceIdValue, 'namespace ID');
    const records: WorkflowRuleRecord[] = [];
    for await (const row of this.scan<WorkflowRuleRow>(`SELECT * FROM ts_workflow_rules_by_namespace
      WHERE namespace_id = ?`, [namespaceId], 500)) {
      if (row.deleted === true) continue;
      records.push(workflowRuleRecord(row));
    }
    records.sort((left, right) => left.createdAt - right.createdAt || compareText(left.ruleId, right.ruleId));

    let rowsToSkip = cursor ? 0 : position.offset;
    let nextOffset = position.offset;
    let nextCursor = cursor;
    const visible: WorkflowRuleRecord[] = [];
    let hasMore = false;
    for (const record of records) {
      if (cursor && cursorRuleId !== undefined &&
        (record.createdAt < cursor.createdAt ||
          (record.createdAt === cursor.createdAt && compareText(record.ruleId, cursorRuleId) <= 0))) continue;
      if (rowsToSkip > 0) {
        rowsToSkip--;
        nextCursor = { createdAt: record.createdAt, ruleId: record.ruleId };
        continue;
      }
      if (isVisible(record)) {
        if (visible.length === pageSize) {
          hasMore = true;
          break;
        }
        visible.push(record);
      }
      nextCursor = { createdAt: record.createdAt, ruleId: record.ruleId };
      nextOffset++;
    }
    return {
      records: visible,
      hasMore,
      nextOffset,
      ...(hasMore && nextCursor ? { nextCursor } : {}),
    };
  }

  async listWorkflowRuleApplications(key: WorkflowKey): Promise<WorkflowRuleApplicationSnapshot[]> {
    const namespaceId = uuid(key.namespaceId, 'namespace ID');
    const workflowId = requiredText(key.workflowId, 'workflow ID');
    const runId = uuid(key.runId, 'run ID');
    const applications: WorkflowRuleApplicationSnapshot[] = [];
    const readApplications = async (rules: readonly WorkflowRuleRecord[]): Promise<void> => {
      await Promise.all(rules.map(async rule => {
        for await (const application of this.scan<{ scheduled_event_id: unknown; applied_at: unknown }>(`SELECT scheduled_event_id, applied_at
          FROM ts_workflow_rule_applications_by_rule
          WHERE namespace_id = ? AND rule_id = ? AND rule_create_request_id = ?
            AND workflow_id = ? AND run_id = ?`, [
          namespaceId, rule.ruleId, requiredText(rule.generation, 'rule generation'), workflowId, runId,
        ], workflowRuleApplicationReadPageSize)) {
          const scheduledEventId = safeNumber(application.scheduled_event_id, 'application event ID');
          const appliedAt = safeNumber(application.applied_at, 'application time');
          if (scheduledEventId < 0 || appliedAt < 0) {
            throw new RangeError('Cassandra Workflow Rule application contains a negative event ID or timestamp');
          }
          applications.push({ ruleId: rule.ruleId, scheduledEventId, appliedAt });
        }
      }));
    };
    let rules: WorkflowRuleRecord[] = [];
    for await (const row of this.scan<WorkflowRuleRow>(`SELECT * FROM ts_workflow_rules_by_namespace
      WHERE namespace_id = ?`, [namespaceId], 200)) {
      if (row.deleted === true) continue;
      rules.push(workflowRuleRecord(row));
      if (rules.length === workflowRuleApplicationReadConcurrency) {
        await readApplications(rules);
        rules = [];
      }
    }
    if (rules.length > 0) await readApplications(rules);
    applications.sort((left, right) => compareText(left.ruleId, right.ruleId) ||
      left.scheduledEventId - right.scheduledEventId);
    return applications;
  }

  async replaceWorkflowRuleApplications(
    key: WorkflowKey,
    applications: readonly WorkflowRuleApplicationSnapshot[],
  ): Promise<boolean> {
    const namespaceId = uuid(key.namespaceId, 'namespace ID');
    const workflowId = requiredText(key.workflowId, 'workflow ID');
    const runId = uuid(key.runId, 'run ID');
    return this.withNamespaceMutationLock(namespaceId, async assertLockHeld => {
      const rules = await this.listWorkflowRules(namespaceId.toString(), Number.MAX_SAFE_INTEGER, 0);
      const rulesById = new Map(rules.map(rule => [rule.ruleId, rule]));
      const seen = new Set<string>();
      const normalized: Array<{ rule: WorkflowRuleRecord; application: WorkflowRuleApplicationSnapshot }> = [];
      for (const application of applications) {
        requiredText(application.ruleId, 'application rule ID');
        if (!Number.isSafeInteger(application.scheduledEventId) || application.scheduledEventId < 1 ||
          !Number.isSafeInteger(application.appliedAt) || application.appliedAt < 0) {
          throw new RangeError('Cassandra Workflow Rule replication application is invalid');
        }
        const identity = `${application.ruleId}\u0000${application.scheduledEventId}`;
        if (seen.has(identity)) throw new TypeError('Cassandra Workflow Rule replication has a duplicate application');
        seen.add(identity);
        const rule = rulesById.get(application.ruleId);
        if (!rule) return false;
        normalized.push({ rule, application });
      }

      for (const rule of rules) {
        assertLockHeld();
        await this.connection.execute(`DELETE FROM ts_workflow_rule_applications_by_rule
          WHERE namespace_id = ? AND rule_id = ? AND rule_create_request_id = ?
            AND workflow_id = ? AND run_id = ?`, [
          namespaceId, rule.ruleId, requiredText(rule.generation, 'rule generation'), workflowId, runId,
        ]);
      }
      for (const { rule, application } of normalized) {
        assertLockHeld();
        await this.connection.execute(`INSERT INTO ts_workflow_rule_applications_by_rule(
          namespace_id, rule_id, rule_create_request_id, workflow_id, run_id, scheduled_event_id, applied_at
        ) VALUES (?, ?, ?, ?, ?, ?, ?)`, [
          namespaceId, rule.ruleId, requiredText(rule.generation, 'rule generation'), workflowId, runId,
          cassandraInt64(application.scheduledEventId, 'replicated scheduled event ID'),
          cassandraInt64(application.appliedAt, 'replicated application time'),
        ]);
      }
      return true;
    });
  }

  async listWorkflowRulesForExpirationBackfill(
    namespaceIdValue: string,
    pageSize: number,
    pageState?: Uint8Array,
  ): Promise<{ records: WorkflowRuleRecord[]; pageState?: Uint8Array }> {
    if (!Number.isSafeInteger(pageSize) || pageSize < 1) {
      throw new RangeError('Cassandra Workflow Rule expiration backfill page size must be positive');
    }
    const namespaceId = uuid(namespaceIdValue, 'namespace ID');
    const result = await this.connection.execute(`SELECT * FROM ts_workflow_rules_by_namespace WHERE namespace_id = ?`,
      [namespaceId], {
        fetchSize: pageSize,
        ...(pageState?.length ? { pageState: Buffer.from(pageState) } : {}),
      });
    const records = result.rows
      .filter(row => row.deleted !== true)
      .map(row => workflowRuleRecord(row as unknown as WorkflowRuleRow));
    return {
      records,
      ...(result.pageState?.length ? { pageState: Buffer.from(result.pageState, 'hex') } : {}),
    };
  }

  async listDueWorkflowRules(
    now: number,
    limit: number,
    namespaceIds: readonly string[],
    withNamespaceWriteLock?: <T>(namespaceId: string, operation: () => Promise<T>) => Promise<T>,
  ): Promise<WorkflowRuleRecord[]> {
    if (!Number.isSafeInteger(now) || now < 0 || !Number.isSafeInteger(limit) || limit < 0) {
      throw new RangeError('Cassandra Workflow Rule expiration query requires non-negative safe integer bounds');
    }
    if (limit === 0 || namespaceIds.length === 0) return [];
    const eligibleNamespaces = new Set(namespaceIds.map(namespaceId => uuid(namespaceId, 'namespace ID').toString()));
    const compareDue = (left: WorkflowRuleRecord, right: WorkflowRuleRecord): number =>
      left.expirationTime! - right.expirationTime! ||
      compareText(left.namespaceId, right.namespaceId) || compareText(left.ruleId, right.ruleId);
    // The earliest `limit` due rules across all buckets, kept sorted. Every bucket is visited because
    // buckets are hash-assigned: an early expiration can sit in any of them.
    const records: WorkflowRuleRecord[] = [];
    for (let bucket = 0; bucket < 64; bucket++) {
      for await (const value of this.scan<WorkflowRuleExpirationRow>(`SELECT bucket, expiration_time, namespace_id, rule_id
        FROM ts_workflow_rule_expirations_by_bucket WHERE bucket = ? AND expiration_time <= ?`, [
        bucket, cassandraInt64(now, 'workflow rule expiration query time'),
      ])) {
        const expirationTime = safeNumber(value.expiration_time, 'expiration time');
        // A bucket is read in expiration order, so once the result is full nothing later in it can displace
        // an entry.
        if (records.length >= limit && expirationTime > records[records.length - 1]!.expirationTime!) break;
        const namespaceId = uuidString(value.namespace_id);
        if (!eligibleNamespaces.has(namespaceId)) continue;
        const ruleId = requiredText(value.rule_id, 'rule ID');
        const readCurrentRule = async (): Promise<WorkflowRuleRecord | undefined> => {
          const rule = await this.getWorkflowRule(namespaceId, ruleId);
          if (!rule || rule.expirationTime !== expirationTime) {
            await this.deleteWorkflowRuleExpirationIndex(namespaceId, ruleId, expirationTime);
            return undefined;
          }
          return rule;
        };
        const rule = withNamespaceWriteLock
          ? await withNamespaceWriteLock(namespaceId, readCurrentRule)
          : await readCurrentRule();
        if (!rule) continue;
        const position = records.findIndex(record => compareDue(rule, record) < 0);
        records.splice(position < 0 ? records.length : position, 0, rule);
        if (records.length > limit) records.pop();
      }
    }
    return records;
  }

  async setWorkflowRuleExpirations(
    namespaceIdValue: string,
    updates: readonly WorkflowRuleExpirationUpdate[],
  ): Promise<boolean> {
    if (updates.length === 0) return false;
    let changed = false;
    for (const update of updates) {
      if (await this.setWorkflowRuleExpiration(namespaceIdValue, update)) changed = true;
    }
    return changed;
  }

  private async setWorkflowRuleExpiration(
    namespaceIdValue: string,
    update: WorkflowRuleExpirationUpdate,
  ): Promise<boolean> {
    const { ruleId, expectedRuleData, expirationTime } = update;
    if (!Number.isSafeInteger(expirationTime) || expirationTime < 0) {
      throw new RangeError('Cassandra Workflow Rule expiration time must be a non-negative safe integer');
    }
    const namespaceId = uuid(namespaceIdValue, 'namespace ID');
    const existing = await this.readRuleRow(namespaceId, ruleId);
    if (!existing || existing.deleted === true || !Buffer.from(existing.rule_data as Uint8Array)
      .equals(Buffer.from(expectedRuleData))) return false;
    const record = workflowRuleRecord(existing);
    if (record.expirationTime !== null) return false;
    if (expirationTime > 0) await this.connection.execute(`INSERT INTO ts_workflow_rule_expirations_by_bucket(
      bucket, expiration_time, namespace_id, rule_id
    ) VALUES (?, ?, ?, ?)`, [workflowRuleExpirationBucket(namespaceId.toString(), ruleId),
      cassandraInt64(expirationTime, 'workflow rule expiration time'), namespaceId, ruleId]);
    const updated = await this.connection.execute(`UPDATE ts_workflow_rules_by_namespace SET expiration_time = ?
      WHERE namespace_id = ? AND rule_id = ? IF generation = ? AND deleted = false`, [
      cassandraInt64(expirationTime, 'workflow rule expiration time'), namespaceId, ruleId,
      requiredText(existing.generation, 'rule generation'),
    ], this.connection.conditionalOptions());
    if (!updated.wasApplied()) {
      const current = await this.getWorkflowRule(namespaceId.toString(), ruleId);
      if (current?.expirationTime !== expirationTime) {
        await this.deleteWorkflowRuleExpirationIndex(namespaceId.toString(), ruleId, expirationTime);
      }
      return false;
    }
    return true;
  }

  async countWorkflowRules(namespaceIdValue: string): Promise<number> {
    const namespaceId = uuid(namespaceIdValue, 'namespace ID');
    let count = 0;
    for await (const row of this.scan<WorkflowRuleRow>(`SELECT deleted FROM ts_workflow_rules_by_namespace
      WHERE namespace_id = ?`, [namespaceId])) {
      if (row.deleted !== true) count++;
    }
    return count;
  }

  async deleteWorkflowRule(namespaceIdValue: string, ruleId: string, expectedRuleData?: Uint8Array): Promise<boolean> {
    const namespaceId = uuid(namespaceIdValue, 'namespace ID');
    requiredText(ruleId, 'rule ID');
    return this.withNamespaceMutationLock(namespaceId,
      assertLockHeld => this.deleteWorkflowRuleLocked(namespaceId, ruleId, assertLockHeld, expectedRuleData));
  }

  private async deleteWorkflowRuleLocked(
    namespaceId: types.Uuid,
    ruleId: string,
    assertLockHeld: () => void,
    expectedRuleData?: Uint8Array,
  ): Promise<boolean> {
    const existing = await this.readRuleRow(namespaceId, ruleId);
    if (!existing) return false;
    const record = workflowRuleRecord(existing);
    if (expectedRuleData && !Buffer.from(record.ruleData).equals(Buffer.from(expectedRuleData))) return false;
    const generation = requiredText(existing.generation, 'rule generation');
    if (existing.deleted !== true) {
      assertLockHeld();
      const marked = await this.connection.execute(`UPDATE ts_workflow_rules_by_namespace SET deleted = true
        WHERE namespace_id = ? AND rule_id = ? IF deleted = false AND generation = ?`,
      [namespaceId, ruleId, generation], this.connection.conditionalOptions());
      if (!marked.wasApplied()) {
        const latest = await this.readRuleRow(namespaceId, ruleId);
        if (latest?.deleted !== true || latest.generation !== generation) return false;
      }
    }
    assertLockHeld();
    await this.connection.execute(`DELETE FROM ts_workflow_rule_applications_by_rule
      WHERE namespace_id = ? AND rule_id = ? AND rule_create_request_id = ?`, [namespaceId, ruleId, generation]);
    const removed = await this.connection.execute(`DELETE FROM ts_workflow_rules_by_namespace
      WHERE namespace_id = ? AND rule_id = ? IF deleted = true AND generation = ?`,
    [namespaceId, ruleId, generation], this.connection.conditionalOptions());
    if (!removed.wasApplied()) return false;
    if (record.createRequestId) {
      assertLockHeld();
      await this.connection.execute(`DELETE FROM ts_workflow_rule_requests_by_namespace
        WHERE namespace_id = ? AND create_request_id = ? IF rule_id = ?`,
      [namespaceId, record.createRequestId, ruleId], this.connection.conditionalOptions());
    }
    if (record.expirationTime !== null && record.expirationTime > 0) {
      assertLockHeld();
      await this.deleteWorkflowRuleExpirationIndex(namespaceId.toString(), ruleId, record.expirationTime);
    }
    return true;
  }

  async deleteWorkflowRuleExpirationIndex(
    namespaceIdValue: string,
    ruleId: string,
    expirationTime: number,
  ): Promise<void> {
    const namespaceId = uuid(namespaceIdValue, 'namespace ID');
    await this.connection.execute(`DELETE FROM ts_workflow_rule_expirations_by_bucket
      WHERE bucket = ? AND expiration_time = ? AND namespace_id = ? AND rule_id = ?`, [
      workflowRuleExpirationBucket(namespaceId.toString(), ruleId),
      cassandraInt64(expirationTime, 'workflow rule expiration time'), namespaceId, ruleId,
    ]);
  }

  async hasWorkflowRuleApplication(
    namespaceIdValue: string,
    ruleId: string,
    key: WorkflowKey,
    scheduledEventId: number,
  ): Promise<boolean> {
    this.validateApplicationKey(namespaceIdValue, ruleId, key, scheduledEventId);
    const namespaceId = uuid(namespaceIdValue, 'namespace ID');
    const rule = await this.readRuleRow(namespaceId, ruleId);
    if (!rule || rule.deleted === true) return false;
    const result = await this.connection.execute(`SELECT scheduled_event_id FROM ts_workflow_rule_applications_by_rule
      WHERE namespace_id = ? AND rule_id = ? AND rule_create_request_id = ? AND workflow_id = ?
        AND run_id = ? AND scheduled_event_id = ?`, [
      namespaceId, ruleId, requiredText(rule.generation, 'rule generation'), key.workflowId,
      uuid(key.runId, 'run ID'), cassandraInt64(scheduledEventId, 'scheduled event ID'),
    ]);
    return result.rows.length > 0;
  }

  async hasWorkflowRuleApplicationInPause(
    namespaceIdValue: string,
    ruleId: string,
    pause: ActivityPauseRecord,
  ): Promise<boolean> {
    if (pause.namespaceId !== namespaceIdValue) return false;
    const rule = await this.readRuleRow(uuid(namespaceIdValue, 'namespace ID'), ruleId);
    if (!rule || rule.deleted === true) return false;
    const generation = requiredText(rule.generation, 'rule generation');
    return (pause.appliedWorkflowRuleApplications ?? []).some(application =>
      application.ruleId === ruleId && application.generation === generation);
  }

  async recordWorkflowRuleApplication(
    namespaceIdValue: string,
    ruleId: string,
    key: WorkflowKey,
    scheduledEventId: number,
  ): Promise<void> {
    this.validateApplicationKey(namespaceIdValue, ruleId, key, scheduledEventId);
    const namespaceId = uuid(namespaceIdValue, 'namespace ID');
    const rule = await this.readRuleRow(namespaceId, ruleId);
    if (!rule || rule.deleted === true) throw new Error(`Workflow Rule ${ruleId} was not found`);
    const generation = requiredText(rule.generation, 'rule generation');
    const appliedAt = Date.now();
    const inserted = await this.connection.execute(`INSERT INTO ts_workflow_rule_applications_by_rule(
      namespace_id, rule_id, rule_create_request_id, workflow_id, run_id, scheduled_event_id, applied_at
    ) VALUES (?, ?, ?, ?, ?, ?, ?) IF NOT EXISTS`, [
      namespaceId, ruleId, generation, key.workflowId, uuid(key.runId, 'run ID'),
      cassandraInt64(scheduledEventId, 'scheduled event ID'), cassandraInt64(appliedAt, 'rule application time'),
    ], this.connection.conditionalOptions());
    if (!inserted.wasApplied()) return;
    const current = await this.readRuleRow(namespaceId, ruleId);
    if (!current || current.deleted === true || current.generation !== generation) {
      await this.connection.execute(`DELETE FROM ts_workflow_rule_applications_by_rule
        WHERE namespace_id = ? AND rule_id = ? AND rule_create_request_id = ? AND workflow_id = ?
          AND run_id = ? AND scheduled_event_id = ? IF applied_at = ?`, [
        namespaceId, ruleId, generation, key.workflowId, uuid(key.runId, 'run ID'),
        cassandraInt64(scheduledEventId, 'scheduled event ID'), cassandraInt64(appliedAt, 'rule application time'),
      ], this.connection.conditionalOptions());
    }
  }

  private async expiredWorkflowRuleIds(
    namespaceId: types.Uuid,
    now: number,
    limit: number,
  ): Promise<string[]> {
    const expired: Array<{ ruleId: string; expirationTime: number }> = [];
    for await (const row of this.scan<Pick<WorkflowRuleRow, 'rule_id' | 'expiration_time' | 'deleted'>>(`SELECT rule_id, expiration_time, deleted FROM ts_workflow_rules_by_namespace
      WHERE namespace_id = ?`, [namespaceId])) {
      if (row.deleted === true) continue;
      const expirationTime = row.expiration_time == null ? undefined : safeNumber(row.expiration_time, 'expiration time');
      if (expirationTime === undefined || expirationTime <= 0 || expirationTime > now) continue;
      expired.push({ ruleId: requiredText(row.rule_id, 'rule ID'), expirationTime });
    }
    expired.sort((left, right) => left.expirationTime - right.expirationTime || compareText(left.ruleId, right.ruleId));
    return expired.slice(0, limit).map(rule => rule.ruleId);
  }

  private async withNamespaceMutationLock<T>(
    namespaceId: types.Uuid,
    operation: (assertLockHeld: () => void) => Promise<T>,
  ): Promise<T> {
    await this.connection.execute(`INSERT INTO ts_workflow_rule_write_locks_by_namespace(
      namespace_id, lock_owner, lease_until
    ) VALUES (?, '', 0) IF NOT EXISTS`, [namespaceId], this.connection.conditionalOptions());

    const owner = randomUUID();
    const waitUntil = monotonicNow() + workflowRuleMutationWaitMs;
    let leaseUntil = 0;
    while (monotonicNow() < waitUntil) {
      const currentResult = await this.connection.execute(`SELECT lock_owner, lease_until
        FROM ts_workflow_rule_write_locks_by_namespace WHERE namespace_id = ?`, [namespaceId]);
      const current = currentResult.rows[0] as unknown as WorkflowRuleMutationLockRow | undefined;
      if (!current) throw new Error(`Cassandra Workflow Rule mutation lock for ${namespaceId} disappeared`);
      const currentOwner = text(current.lock_owner, 'mutation lock owner');
      const currentLeaseUntil = safeNumber(current.lease_until, 'mutation lock lease');
      if (currentLeaseUntil <= Date.now()) {
        const requestedLeaseUntil = Date.now() + workflowRuleMutationLeaseMs;
        const acquired = await this.connection.execute(`UPDATE ts_workflow_rule_write_locks_by_namespace
          SET lock_owner = ?, lease_until = ? WHERE namespace_id = ?
          IF lock_owner = ? AND lease_until = ?`, [
          owner, cassandraInt64(requestedLeaseUntil, 'mutation lock lease'), namespaceId,
          currentOwner, cassandraInt64(currentLeaseUntil, 'mutation lock lease'),
        ], this.connection.conditionalOptions());
        if (acquired.wasApplied()) {
          leaseUntil = requestedLeaseUntil;
          break;
        }
      }
      await new Promise(resolve => setTimeout(resolve, 25));
    }
    if (!leaseUntil || leaseUntil <= Date.now()) {
      throw new Error(`Timed out acquiring the Cassandra Workflow Rule mutation lock for ${namespaceId}`);
    }

    let lostLock = false;
    let renewal = Promise.resolve();
    const renew = (): void => {
      renewal = renewal.then(async () => {
        if (lostLock) return;
        const nextLeaseUntil = Date.now() + workflowRuleMutationLeaseMs;
        const result = await this.connection.execute(`UPDATE ts_workflow_rule_write_locks_by_namespace
          SET lease_until = ? WHERE namespace_id = ? IF lock_owner = ? AND lease_until = ?`, [
          cassandraInt64(nextLeaseUntil, 'mutation lock lease'), namespaceId, owner,
          cassandraInt64(leaseUntil, 'mutation lock lease'),
        ], this.connection.conditionalOptions());
        if (!result.wasApplied()) lostLock = true;
        else leaseUntil = nextLeaseUntil;
      }).catch(() => { lostLock = true; });
    };
    const renewalTimer = setInterval(renew, leaseRefreshIntervalMs(workflowRuleMutationLeaseMs));
    renewalTimer.unref();
    const assertLockHeld = (): void => {
      if (lostLock || Date.now() >= leaseUntil) {
        throw new Error(`Cassandra Workflow Rule mutation lock for ${namespaceId} was lost`);
      }
    };
    try {
      const result = await operation(assertLockHeld);
      await renewal;
      if (lostLock) throw new Error(`Cassandra Workflow Rule mutation lock for ${namespaceId} was lost`);
      return result;
    } finally {
      clearInterval(renewalTimer);
      await renewal;
      await this.connection.execute(`UPDATE ts_workflow_rule_write_locks_by_namespace
        SET lock_owner = '', lease_until = 0 WHERE namespace_id = ? IF lock_owner = ?`, [namespaceId, owner],
      this.connection.conditionalOptions()).catch(() => undefined);
    }
  }

  private async readRuleRow(namespaceId: types.Uuid, ruleId: string): Promise<WorkflowRuleRow | undefined> {
    const result = await this.connection.execute(`SELECT * FROM ts_workflow_rules_by_namespace
      WHERE namespace_id = ? AND rule_id = ?`, [namespaceId, ruleId]);
    return result.rows[0] as unknown as WorkflowRuleRow | undefined;
  }

  private async readRequest(namespaceId: types.Uuid, requestId: string): Promise<WorkflowRuleRequestRow | undefined> {
    const result = await this.connection.execute(`SELECT rule_id FROM ts_workflow_rule_requests_by_namespace
      WHERE namespace_id = ? AND create_request_id = ?`, [namespaceId, requestId]);
    return result.rows[0] as unknown as WorkflowRuleRequestRow | undefined;
  }

  private validateApplicationKey(
    namespaceId: string,
    ruleId: string,
    key: WorkflowKey,
    scheduledEventId: number,
  ): void {
    uuid(namespaceId, 'namespace ID');
    requiredText(ruleId, 'rule ID');
    if (key.namespaceId !== namespaceId) throw new TypeError('Cassandra Workflow Rule application namespace does not match its workflow');
    requiredText(key.workflowId, 'workflow ID');
    uuid(key.runId, 'run ID');
    if (!Number.isSafeInteger(scheduledEventId) || scheduledEventId < 1) {
      throw new RangeError('Cassandra Workflow Rule scheduled event ID must be positive');
    }
  }

  private validatePage(pageSize: number, offset: number): void {
    if (!Number.isSafeInteger(pageSize) || pageSize < 0 || !Number.isSafeInteger(offset) || offset < 0) {
      throw new RangeError('Cassandra Workflow Rule page size and offset must be non-negative safe integers');
    }
  }

  private async *scan<Row>(query: string, parameters: readonly unknown[], fetchSize = 200): AsyncGenerator<Row> {
    let pageState: Buffer | undefined;
    do {
      const result = await this.connection.execute(query, parameters, {
        fetchSize,
        ...(pageState ? { pageState } : {}),
      });
      for (const row of result.rows) yield row as unknown as Row;
      pageState = result.pageState?.length ? Buffer.from(result.pageState, 'hex') : undefined;
    } while (pageState);
  }
}
