/**
 * The outbox that projects workflow history written to PostgreSQL into a Cassandra history store,
 * and the reads that serve history from Cassandra once it has been projected. Active only when the
 * store was created with a cassandraHistoryStore.
 *
 * Invariants:
 * - queueCassandraHistoryOutbox and queueCassandraHistoryDeletionOutbox run inside the caller's
 *   transaction, so an outbox row exists exactly when the history change it describes commits.
 * - processCassandraHistoryOutboxBatch claims rows with FOR UPDATE SKIP LOCKED and a lease token;
 *   finishing or retrying an item matches the token, so a host whose lease expired cannot overwrite
 *   the next holder's progress.
 * - Projection resumes from projected_event_id and rebuilds the Cassandra branch when the branch is
 *   missing or does not match.
 */
import { randomUUID } from 'node:crypto';
import type { PoolClient } from 'pg';
import { WorkflowHistoryConflictError, type WorkflowKey, type WorkflowStart } from '../domain.js';
import { decodeHistoryEvent, historyEventId } from '../history/events.js';
import { retryDelayMsWithJitter } from './retry-backoff.js';
import { withPostgresTransaction } from './postgres.js';
import type { CassandraHistoryOutboxBatchResult } from './store.js';
import type { PostgresHistoryStoreHost } from './postgres-history-store-host.js';
import { completedWorkflowTaskStartedEventId } from './workflow-task-history.js';

export const CASSANDRA_HISTORY_OUTBOX_LEASE_MS = 60_000;

export const CASSANDRA_HISTORY_OUTBOX_LEASE_GRACE_MS = 1_000;

export interface CassandraHistoryReadState {
  branchToken: Uint8Array;
  expectedLastEventId: number;
}

export interface CassandraHistoryOutboxRow {
  namespace_id: string;
  workflow_id: string;
  run_id: string;
  revision: string | number;
  target_event_id: string | number;
  projected_event_id: string | number;
  attempts: number;
  lease_token: string;
}

export interface CassandraHistoryOutboxItem {
  key: WorkflowKey;
  revision: number;
  targetEventId: number;
  projectedEventId: number;
  attempts: number;
  leaseToken: string;
}

export interface CassandraHistoryDeletionOutboxRow {
  namespace_id: string;
  workflow_id: string;
  run_id: string;
  revision: string | number;
  attempts: number;
}

export interface CassandraHistoryDeletionOutboxItem {
  key: WorkflowKey;
  revision: number;
  attempts: number;
  leaseToken: string;
}

/** Members of the owning store that this component reads; see PostgresHistoryStoreHost. */
export type PostgresCassandraHistoryOutboxHost = Pick<PostgresHistoryStoreHost,
  'cassandraHistoryStore' | 'pool' | 'assertStarted'
>;

export class PostgresCassandraHistoryOutbox {
  constructor(private readonly host: PostgresCassandraHistoryOutboxHost) {}

  async processCassandraHistoryOutboxBatch(
    now: number,
    leaseMs: number,
    limit: number,
  ): Promise<CassandraHistoryOutboxBatchResult> {
    this.host.assertStarted();
    const result: CassandraHistoryOutboxBatchResult = { processed: 0, failures: 0 };
    if (!this.host.cassandraHistoryStore) return result;
    if (!Number.isSafeInteger(now) || now < 0 || !Number.isSafeInteger(leaseMs) || leaseMs < 1 ||
      !Number.isSafeInteger(limit) || limit < 1) {
      throw new RangeError('Cassandra History outbox batch options are invalid');
    }
    for (let index = 0; index < Math.min(100, limit); index++) {
      const claimTime = Math.max(now, Date.now());
      const deletion = await this.claimCassandraHistoryDeletionOutboxItem(claimTime, leaseMs);
      if (deletion) {
        result.processed += 1;
        try {
          await this.deleteCassandraHistoryDeletionOutboxItem(deletion);
        } catch (error) {
          result.failures += 1;
          const retryDelayMs = retryDelayMsWithJitter(deletion.attempts + 1);
          await this.retryCassandraHistoryDeletionOutboxItem(deletion, Date.now() + retryDelayMs, String(error));
          console.error(`[cassandra-history-outbox] branch deletion failed for ${deletion.key.namespaceId}/${deletion.key.workflowId}/${deletion.key.runId}`, error);
        }
        continue;
      }
      const item = await withPostgresTransaction(this.host.pool, async client => {
        const rows = await client.query<CassandraHistoryOutboxRow>(`SELECT namespace_id, workflow_id, run_id,
            revision, target_event_id, projected_event_id, attempts
          FROM cassandra_history_outbox
          WHERE projected_event_id < target_event_id AND available_at <= $1
            AND (lease_until IS NULL OR lease_until <= $1)
            AND NOT EXISTS (SELECT 1 FROM cassandra_history_deletion_outbox AS deletion
              WHERE deletion.namespace_id = cassandra_history_outbox.namespace_id
                AND deletion.workflow_id = cassandra_history_outbox.workflow_id
                AND deletion.run_id = cassandra_history_outbox.run_id)
          ORDER BY available_at, namespace_id, workflow_id, run_id
          LIMIT 1 FOR UPDATE SKIP LOCKED`, [claimTime]);
        const row = rows.rows[0];
        if (!row) return undefined;
        const revision = Number(row.revision);
        const targetEventId = Number(row.target_event_id);
        const projectedEventId = Number(row.projected_event_id);
        if (!Number.isSafeInteger(revision) || revision < 1 || !Number.isSafeInteger(targetEventId) ||
          targetEventId < 1 || !Number.isSafeInteger(projectedEventId) || projectedEventId < 0) {
          throw new RangeError('Cassandra History outbox row contains an unsupported event ID or revision');
        }
        const leaseToken = randomUUID();
        const update = await client.query(`UPDATE cassandra_history_outbox SET lease_until = $1, lease_token = $2
          WHERE namespace_id = $3 AND workflow_id = $4 AND run_id = $5 AND revision = $6
            AND projected_event_id < target_event_id AND (lease_until IS NULL OR lease_until <= $7)`,
        [claimTime + leaseMs, leaseToken, row.namespace_id, row.workflow_id, row.run_id, revision, claimTime]);
        if (update.rowCount !== 1) return undefined;
        return {
          key: { namespaceId: row.namespace_id, workflowId: row.workflow_id, runId: row.run_id },
          revision,
          targetEventId,
          projectedEventId,
          attempts: Number(row.attempts),
          leaseToken,
        } satisfies CassandraHistoryOutboxItem;
      });
      if (!item) break;
      result.processed += 1;
      try {
        const progress = await this.projectCassandraHistoryOutboxItem(item);
        await this.finishCassandraHistoryOutboxItem(item, progress);
        if (progress === item.projectedEventId) break;
      } catch (error) {
        result.failures += 1;
        const retryDelayMs = retryDelayMsWithJitter(item.attempts + 1);
        await this.retryCassandraHistoryOutboxItem(item, Date.now() + retryDelayMs, String(error));
        console.error(`[cassandra-history-outbox] projection failed for ${item.key.namespaceId}/${item.key.workflowId}/${item.key.runId}`, error);
      }
    }
    return result;
  }

  private async projectCassandraHistoryOutboxItem(item: CassandraHistoryOutboxItem): Promise<number> {
    const store = this.host.cassandraHistoryStore;
    if (!store) throw new Error('Cassandra History projection is not configured');
    const execution = await this.host.pool.query<{ next_event_id: string | number }>(`SELECT next_event_id
      FROM workflow_executions WHERE namespace_id = $1 AND workflow_id = $2 AND run_id = $3`,
    [item.key.namespaceId, item.key.workflowId, item.key.runId]);
    const nextEventId = Number(execution.rows[0]?.next_event_id);
    if (!Number.isSafeInteger(nextEventId) || nextEventId < 1) return item.projectedEventId;
    const sqlLastEventId = nextEventId - 1;
    if (item.targetEventId > sqlLastEventId) {
      throw new Error(`Cassandra History outbox target ${item.targetEventId} exceeds SQL History ${sqlLastEventId}`);
    }

    const branchToken = store.runBranchToken(item.key.runId);
    const branchExists = Boolean(await store.getBranchForToken(branchToken));
    let latestEventId = 0;
    if (branchExists) {
      const latest = await store.readBranchNodes({
        branchToken,
        minimumNodeId: 1n,
        maximumNodeId: (1n << 63n) - 1n,
        pageSize: 1,
        reverseOrder: true,
      });
      const finalEvent = latest.nodes[0]?.events.at(-1);
      if (finalEvent) latestEventId = historyEventId(finalEvent);
      if (!Number.isSafeInteger(latestEventId) || latestEventId < 0) {
        throw new RangeError('Cassandra History branch has an unsupported final event ID');
      }
    }

    if (latestEventId > sqlLastEventId || latestEventId < item.projectedEventId ||
      (branchExists && latestEventId === 0)) {
      await this.rebuildCassandraHistoryBranch(item.key, branchExists);
      return 0;
    }

    if (latestEventId > item.projectedEventId) {
      const verifyThroughEventId = Math.min(latestEventId, item.targetEventId, item.projectedEventId + 100);
      const firstEventId = item.projectedEventId + 1;
      const expected = await this.readSqlCassandraHistoryEvents(item.key, firstEventId, verifyThroughEventId);
      const actual = await this.readCassandraHistoryEvents(branchToken, firstEventId, verifyThroughEventId);
      if (!actual || expected.length !== actual.length || expected.some((event, index) =>
        !Buffer.from(event).equals(Buffer.from(actual[index]!)))) {
        await this.rebuildCassandraHistoryBranch(item.key, branchExists);
        return 0;
      }
      return verifyThroughEventId;
    }

    if (item.projectedEventId >= item.targetEventId) return item.targetEventId;
    const firstEventId = latestEventId + 1;
    const events = await this.nextSqlCassandraHistoryBatch(item.key, firstEventId, item.targetEventId);
    // insertCassandraHistoryNode locks the execution row (SELECT … FOR UPDATE) so that its
    // state_transition_count cannot move while the node is written; the lock only holds inside a
    // transaction, which therefore spans the Cassandra write.
    await withPostgresTransaction(this.host.pool, client =>
      this.insertCassandraHistoryNode(client, item.key, events, firstEventId));
    return item.projectedEventId;
  }

  private async nextSqlCassandraHistoryBatch(
    key: WorkflowKey,
    firstEventId: number,
    targetEventId: number,
  ): Promise<Uint8Array[]> {
    const result = await this.host.pool.query<{ event_id: string | number; event_data: Buffer }>(`SELECT event_id, event_data
      FROM workflow_events
      WHERE namespace_id = $1 AND workflow_id = $2 AND run_id = $3 AND event_id >= $4 AND event_id <= $5
      ORDER BY event_id LIMIT $6`, [
      key.namespaceId,
      key.workflowId,
      key.runId,
      firstEventId,
      targetEventId,
      Math.min(100, targetEventId - firstEventId + 1),
    ]);
    const events: Uint8Array[] = [];
    let expectedEventId = firstEventId;
    let batchBytes = 0;
    for (const row of result.rows) {
      const actualEventId = Number(row.event_id);
      const eventData = new Uint8Array(row.event_data);
      if (actualEventId !== expectedEventId || historyEventId(eventData) !== actualEventId) {
        throw new WorkflowHistoryConflictError(expectedEventId, actualEventId);
      }
      if (events.length > 0 && batchBytes + eventData.byteLength > 256 * 1024) break;
      events.push(eventData);
      batchBytes += eventData.byteLength;
      expectedEventId++;
    }
    if (events.length === 0) {
      throw new Error(`SQL History is missing event ${firstEventId} during Cassandra projection`);
    }
    return events;
  }

  private async readSqlCassandraHistoryEvents(
    key: WorkflowKey,
    firstEventId: number,
    lastEventId: number,
  ): Promise<Uint8Array[]> {
    if (lastEventId < firstEventId) return [];
    const result = await this.host.pool.query<{ event_id: string | number; event_data: Buffer }>(`SELECT event_id, event_data
      FROM workflow_events
      WHERE namespace_id = $1 AND workflow_id = $2 AND run_id = $3 AND event_id >= $4 AND event_id <= $5
      ORDER BY event_id`, [key.namespaceId, key.workflowId, key.runId, firstEventId, lastEventId]);
    const events: Uint8Array[] = [];
    let expectedEventId = firstEventId;
    for (const row of result.rows) {
      const eventId = Number(row.event_id);
      const eventData = new Uint8Array(row.event_data);
      if (eventId !== expectedEventId || historyEventId(eventData) !== eventId) {
        throw new WorkflowHistoryConflictError(expectedEventId, eventId);
      }
      events.push(eventData);
      expectedEventId++;
    }
    if (expectedEventId !== lastEventId + 1) {
      throw new Error(`SQL History is missing event ${expectedEventId} during Cassandra verification`);
    }
    return events;
  }

  private async readCassandraHistoryEvents(
    branchToken: Uint8Array,
    firstEventId: number,
    lastEventId: number,
  ): Promise<Uint8Array[] | undefined> {
    const store = this.host.cassandraHistoryStore;
    if (!store) throw new Error('Cassandra History projection is not configured');
    const preceding = firstEventId > 1 ? await store.readBranchNodeMetadata({
      branchToken,
      minimumNodeId: 1n,
      maximumNodeId: BigInt(firstEventId) + 1n,
      pageSize: 1,
      reverseOrder: true,
    }) : undefined;
    const minimumNodeId = preceding?.nodes[0]?.nodeId ?? BigInt(firstEventId);
    const events: Uint8Array[] = [];
    let expectedEventId = firstEventId;
    let nextPageToken: string | undefined;
    do {
      const page = await store.readBranchNodes({
        branchToken,
        minimumNodeId,
        maximumNodeId: BigInt(lastEventId) + 1n,
        pageSize: 500,
        ...(nextPageToken ? { nextPageToken } : {}),
      });
      for (const node of page.nodes) {
        for (const eventData of node.events) {
          let eventId: number;
          try {
            eventId = historyEventId(eventData);
          } catch {
            return undefined;
          }
          if (eventId < firstEventId || eventId > lastEventId) continue;
          if (eventId !== expectedEventId) return undefined;
          events.push(eventData);
          expectedEventId++;
        }
      }
      nextPageToken = page.nextPageToken;
    } while (nextPageToken);
    if (expectedEventId !== lastEventId + 1) return undefined;
    return events;
  }

  private async rebuildCassandraHistoryBranch(key: WorkflowKey, branchExists: boolean): Promise<void> {
    if (!branchExists) return;
    const store = this.host.cassandraHistoryStore;
    if (!store) throw new Error('Cassandra History projection is not configured');
    await store.deleteBranch(key.runId, key.runId, [{ branchId: key.runId, beginNodeId: 1n }]);
    console.warn(`[cassandra-history-outbox] rebuilding branch ${key.namespaceId}/${key.workflowId}/${key.runId} from SQL History`);
  }

  private async claimCassandraHistoryDeletionOutboxItem(
    now: number,
    leaseMs: number,
  ): Promise<CassandraHistoryDeletionOutboxItem | undefined> {
    return withPostgresTransaction(this.host.pool, async client => {
      const selected = await client.query<CassandraHistoryDeletionOutboxRow>(`SELECT deletion.namespace_id,
          deletion.workflow_id, deletion.run_id, deletion.revision, deletion.attempts
        FROM cassandra_history_deletion_outbox AS deletion
        WHERE deletion.available_at <= $1
          AND (deletion.lease_until IS NULL OR deletion.lease_until <= $1)
          AND NOT EXISTS (SELECT 1 FROM cassandra_history_outbox AS projection
            WHERE projection.namespace_id = deletion.namespace_id
              AND projection.workflow_id = deletion.workflow_id
              AND projection.run_id = deletion.run_id
              AND projection.lease_until > $1)
        ORDER BY deletion.available_at, deletion.namespace_id, deletion.workflow_id, deletion.run_id
        LIMIT 1 FOR UPDATE OF deletion SKIP LOCKED`, [now]);
      const row = selected.rows[0];
      if (!row) return undefined;
      const revision = Number(row.revision);
      const attempts = Number(row.attempts);
      if (!Number.isSafeInteger(revision) || revision < 1 || !Number.isSafeInteger(attempts) || attempts < 0) {
        throw new RangeError('Cassandra History deletion outbox row contains an unsupported revision or attempt count');
      }
      const leaseToken = randomUUID();
      const updated = await client.query(`UPDATE cassandra_history_deletion_outbox
        SET lease_until = $1, lease_token = $2
        WHERE namespace_id = $3 AND workflow_id = $4 AND run_id = $5 AND revision = $6
          AND (lease_until IS NULL OR lease_until <= $7)`, [
        now + leaseMs, leaseToken, row.namespace_id, row.workflow_id, row.run_id, revision, now,
      ]);
      if (updated.rowCount !== 1) return undefined;
      return {
        key: { namespaceId: row.namespace_id, workflowId: row.workflow_id, runId: row.run_id },
        revision,
        attempts,
        leaseToken,
      } satisfies CassandraHistoryDeletionOutboxItem;
    });
  }

  private async deleteCassandraHistoryDeletionOutboxItem(
    item: CassandraHistoryDeletionOutboxItem,
  ): Promise<void> {
    const store = this.host.cassandraHistoryStore;
    if (!store) throw new Error('Cassandra History deletion is not configured');
    await store.deleteHistoryTree(item.key.runId);
    await this.host.pool.query(`DELETE FROM cassandra_history_deletion_outbox
      WHERE namespace_id = $1 AND workflow_id = $2 AND run_id = $3 AND lease_token = $4 AND revision >= $5`, [
      item.key.namespaceId, item.key.workflowId, item.key.runId, item.leaseToken, item.revision,
    ]);
  }

  private async retryCassandraHistoryDeletionOutboxItem(
    item: CassandraHistoryDeletionOutboxItem,
    availableAt: number,
    error: string,
  ): Promise<void> {
    await this.host.pool.query(`UPDATE cassandra_history_deletion_outbox SET attempts = attempts + 1,
        available_at = $1, lease_until = NULL, lease_token = NULL, last_error = $2
      WHERE namespace_id = $3 AND workflow_id = $4 AND run_id = $5 AND lease_token = $6 AND revision >= $7`, [
      availableAt,
      error.slice(0, 2000),
      item.key.namespaceId,
      item.key.workflowId,
      item.key.runId,
      item.leaseToken,
      item.revision,
    ]);
  }

  private async finishCassandraHistoryOutboxItem(
    item: CassandraHistoryOutboxItem,
    projectedEventId: number,
  ): Promise<void> {
    await this.host.pool.query(`UPDATE cassandra_history_outbox SET
        attempts = CASE WHEN $1 > projected_event_id THEN 0 ELSE attempts END,
        projected_event_id = $1, available_at = $2, lease_until = NULL, lease_token = NULL,
        last_error = NULL
      WHERE namespace_id = $3 AND workflow_id = $4 AND run_id = $5
        AND lease_token = $6 AND revision >= $7`, [
      projectedEventId,
      Date.now(),
      item.key.namespaceId,
      item.key.workflowId,
      item.key.runId,
      item.leaseToken,
      item.revision,
    ]);
  }

  private async retryCassandraHistoryOutboxItem(
    item: CassandraHistoryOutboxItem,
    availableAt: number,
    error: string,
  ): Promise<void> {
    await this.host.pool.query(`UPDATE cassandra_history_outbox SET attempts = attempts + 1,
        available_at = $1, lease_until = NULL, lease_token = NULL, last_error = $2
      WHERE namespace_id = $3 AND workflow_id = $4 AND run_id = $5
        AND lease_token = $6 AND revision >= $7`, [
      availableAt,
      error.slice(0, 2000),
      item.key.namespaceId,
      item.key.workflowId,
      item.key.runId,
      item.leaseToken,
      item.revision,
    ]);
  }

  async cassandraHistoryReadState(key: WorkflowKey): Promise<CassandraHistoryReadState | undefined> {
    if (!this.host.cassandraHistoryStore) return undefined;
    const execution = await this.host.pool.query<{ next_event_id: string | number }>(`SELECT next_event_id
      FROM workflow_executions WHERE namespace_id = $1 AND workflow_id = $2 AND run_id = $3`,
    [key.namespaceId, key.workflowId, key.runId]);
    const nextEventId = Number(execution.rows[0]?.next_event_id);
    if (!Number.isSafeInteger(nextEventId) || nextEventId < 1) return undefined;
    const expectedLastEventId = nextEventId - 1;
    const projection = await this.host.pool.query<{ projected_event_id: string | number }>(`SELECT projected_event_id
      FROM cassandra_history_outbox
      WHERE namespace_id = $1 AND workflow_id = $2 AND run_id = $3`,
    [key.namespaceId, key.workflowId, key.runId]);
    if (Number(projection.rows[0]?.projected_event_id ?? 0) < expectedLastEventId) return undefined;
    const branchToken = this.host.cassandraHistoryStore.runBranchToken(key.runId);
    if (!await this.host.cassandraHistoryStore.getBranchForToken(branchToken)) return undefined;
    if (expectedLastEventId === 0) return { branchToken, expectedLastEventId };
    const latestNodes = await this.host.cassandraHistoryStore.readBranchNodes({
      branchToken,
      minimumNodeId: 1n,
      maximumNodeId: BigInt(expectedLastEventId) + 1n,
      pageSize: 1,
      reverseOrder: true,
    });
    const latestEventData = latestNodes.nodes[0]?.events.at(-1);
    if (!latestEventData || historyEventId(latestEventData) !== expectedLastEventId) {
      return undefined;
    }
    return { branchToken, expectedLastEventId };
  }

  async readCassandraHistoryPage(
    key: WorkflowKey,
    state: CassandraHistoryReadState,
    afterEventId: number,
    pageSize: number,
  ): Promise<Uint8Array[] | undefined> {
    if (!Number.isSafeInteger(afterEventId) || afterEventId < 0 ||
      !Number.isSafeInteger(pageSize) || pageSize < 1) return undefined;
    if (afterEventId >= state.expectedLastEventId) return [];
    const store = this.host.cassandraHistoryStore;
    if (!store) return undefined;

    let minimumNodeId = 1n;
    if (afterEventId > 0) {
      const precedingNodes = await store.readBranchNodeMetadata({
        branchToken: state.branchToken,
        minimumNodeId: 1n,
        maximumNodeId: BigInt(afterEventId) + 1n,
        pageSize: 1,
        reverseOrder: true,
      });
      minimumNodeId = precedingNodes.nodes[0]?.nodeId ?? BigInt(afterEventId) + 1n;
    }

    const events: Uint8Array[] = [];
    let expectedEventId = afterEventId + 1;
    let nextPageToken: string | undefined;
    do {
      const page = await store.readBranchNodes({
        branchToken: state.branchToken,
        minimumNodeId,
        maximumNodeId: (1n << 63n) - 1n,
        pageSize: Math.max(32, Math.min(500, pageSize)),
        ...(nextPageToken ? { nextPageToken } : {}),
      });
      for (const node of page.nodes) {
        for (const eventData of node.events) {
          const eventId = historyEventId(eventData);
          if (eventId <= afterEventId) continue;
          if (eventId !== expectedEventId || eventId > state.expectedLastEventId) return undefined;
          events.push(eventData);
          expectedEventId++;
          if (events.length === pageSize) break;
        }
        if (events.length === pageSize) break;
      }
      nextPageToken = page.nextPageToken;
    } while (events.length < pageSize && nextPageToken);

    if (events.length < pageSize && expectedEventId - 1 !== state.expectedLastEventId) return undefined;
    return events;
  }

  async readCassandraHistoryReversePage(
    state: CassandraHistoryReadState,
    beforeEventId: number,
    pageSize: number,
  ): Promise<Uint8Array[] | undefined> {
    if (!Number.isSafeInteger(beforeEventId) || beforeEventId < 1 ||
      !Number.isSafeInteger(pageSize) || pageSize < 1) return undefined;
    const store = this.host.cassandraHistoryStore;
    if (!store || state.expectedLastEventId === 0 || beforeEventId <= 1) return [];

    const maximumNodeId = Math.min(beforeEventId, state.expectedLastEventId + 1);
    const events: Uint8Array[] = [];
    let expectedEventId = maximumNodeId - 1;
    let nextPageToken: string | undefined;
    do {
      const page = await store.readBranchNodes({
        branchToken: state.branchToken,
        minimumNodeId: 1n,
        maximumNodeId: BigInt(maximumNodeId),
        pageSize: Math.max(32, Math.min(500, pageSize)),
        reverseOrder: true,
        ...(nextPageToken ? { nextPageToken } : {}),
      });
      for (const node of page.nodes) {
        for (const eventData of [...node.events].reverse()) {
          const eventId = historyEventId(eventData);
          if (eventId >= maximumNodeId) continue;
          if (eventId !== expectedEventId) return undefined;
          events.push(eventData);
          expectedEventId--;
          if (events.length === pageSize) break;
        }
        if (events.length === pageSize) break;
      }
      nextPageToken = page.nextPageToken;
    } while (events.length < pageSize && nextPageToken);

    if (events.length < pageSize && expectedEventId !== 0) return undefined;
    return events;
  }

  async previousWorkflowTaskStartedEventIdFromCassandra(
    state: CassandraHistoryReadState,
    beforeEventId: number,
  ): Promise<number | undefined> {
    if (beforeEventId <= 1 || state.expectedLastEventId === 0) return 0;
    const store = this.host.cassandraHistoryStore;
    if (!store) return undefined;
    let expectedEventId = Math.min(beforeEventId - 1, state.expectedLastEventId);
    let nextPageToken: string | undefined;
    do {
      const page = await store.readBranchNodes({
        branchToken: state.branchToken,
        minimumNodeId: 1n,
        maximumNodeId: BigInt(Math.min(beforeEventId, state.expectedLastEventId + 1)),
        pageSize: 128,
        reverseOrder: true,
        ...(nextPageToken ? { nextPageToken } : {}),
      });
      for (const node of page.nodes) {
        for (const eventData of [...node.events].reverse()) {
          const eventId = historyEventId(eventData);
          if (eventId >= beforeEventId) continue;
          if (eventId !== expectedEventId) return undefined;
          const startedEventId = completedWorkflowTaskStartedEventId(eventData);
          if (startedEventId !== undefined) return startedEventId;
          expectedEventId--;
        }
      }
      nextPageToken = page.nextPageToken;
    } while (nextPageToken);
    return expectedEventId === 0 ? 0 : undefined;
  }

  async queueCassandraHistoryOutbox(
    client: PoolClient,
    key: WorkflowKey | WorkflowStart,
    firstEventId: number,
    eventCount: number,
  ): Promise<void> {
    if (!this.host.cassandraHistoryStore || eventCount === 0) return;
    const targetEventId = firstEventId + eventCount - 1;
    await client.query(`INSERT INTO cassandra_history_outbox(
        namespace_id, workflow_id, run_id, revision, target_event_id, projected_event_id,
        attempts, available_at
      ) VALUES ($1, $2, $3, 1, $4, 0, 0, $5)
      ON CONFLICT(namespace_id, workflow_id, run_id) DO UPDATE SET
        revision = cassandra_history_outbox.revision + 1,
        target_event_id = GREATEST(cassandra_history_outbox.target_event_id, EXCLUDED.target_event_id),
        available_at = EXCLUDED.available_at,
        last_error = NULL`, [key.namespaceId, key.workflowId, key.runId, targetEventId, Date.now()]);
  }

  async queueCassandraHistoryDeletionOutbox(client: PoolClient, key: WorkflowKey): Promise<void> {
    if (!this.host.cassandraHistoryStore) return;
    const projection = await client.query<{ lease_until: string | number | null }>(`SELECT lease_until
      FROM cassandra_history_outbox
      WHERE namespace_id = $1 AND workflow_id = $2 AND run_id = $3 FOR UPDATE`,
    [key.namespaceId, key.workflowId, key.runId]);
    const now = Date.now();
    const projectionLeaseUntil = Number(projection.rows[0]?.lease_until ?? 0);
    const availableAt = Math.max(
      now + CASSANDRA_HISTORY_OUTBOX_LEASE_MS + CASSANDRA_HISTORY_OUTBOX_LEASE_GRACE_MS,
      Number.isSafeInteger(projectionLeaseUntil) && projectionLeaseUntil > 0
        ? projectionLeaseUntil + CASSANDRA_HISTORY_OUTBOX_LEASE_GRACE_MS : 0,
    );
    await client.query(`INSERT INTO cassandra_history_deletion_outbox(
        namespace_id, workflow_id, run_id, revision, attempts, available_at
      ) VALUES ($1, $2, $3, 1, 0, $4)
      ON CONFLICT(namespace_id, workflow_id, run_id) DO UPDATE SET
        revision = cassandra_history_deletion_outbox.revision + 1,
        available_at = GREATEST(cassandra_history_deletion_outbox.available_at, EXCLUDED.available_at),
        last_error = NULL`, [key.namespaceId, key.workflowId, key.runId, availableAt]);
  }

  /** Must run inside a transaction on `client`: the execution row lock below has to outlive the read. */
  private async insertCassandraHistoryNode(
    client: PoolClient,
    key: WorkflowKey | WorkflowStart,
    events: Uint8Array[],
    firstEventId: number,
  ): Promise<void> {
    if (!this.host.cassandraHistoryStore || events.length === 0) return;
    const workflow = await client.query<{ state_transition_count: string | number | null }>(`SELECT state_transition_count
      FROM workflow_executions WHERE namespace_id = $1 AND workflow_id = $2 AND run_id = $3 FOR UPDATE`,
    [key.namespaceId, key.workflowId, key.runId]);
    const row = workflow.rows[0];
    if (!row) throw new Error('Workflow execution was not found while appending Cassandra History');
    const stateTransitionCount = BigInt(row.state_transition_count ?? 0);
    const nodeId = BigInt(firstEventId);
    if (firstEventId === 1) {
      await this.host.cassandraHistoryStore.createBranchWithFirstNode({
        treeId: key.runId,
        nodeId,
        previousTransactionId: 0n,
        transactionId: stateTransitionCount > 0n ? stateTransitionCount : 1n,
        events,
      }, { branchId: key.runId, info: `${key.namespaceId}/${key.workflowId}` });
      return;
    }

    const previousTransactionId = await this.backfillCassandraHistoryPrefix(client, key, firstEventId);
    const previous = await this.host.cassandraHistoryStore.readRawNodes({
      treeId: key.runId,
      branchId: key.runId,
      minimumNodeId: 1n,
      maximumNodeId: nodeId,
      pageSize: 1,
      reverseOrder: true,
    });
    const priorTransactionId = previous.nodes[0]?.transactionId ?? previousTransactionId;
    const nextTransactionId = stateTransitionCount + 1n;
    await this.host.cassandraHistoryStore.appendNode({
      treeId: key.runId,
      branchId: key.runId,
      nodeId,
      previousTransactionId: priorTransactionId,
      transactionId: nextTransactionId > priorTransactionId ? nextTransactionId : priorTransactionId + 1n,
      events,
    });
  }

  private async backfillCassandraHistoryPrefix(
    client: PoolClient,
    key: WorkflowKey | WorkflowStart,
    firstEventId: number,
  ): Promise<bigint> {
    if (!this.host.cassandraHistoryStore || firstEventId <= 1) return 0n;
    const treeId = key.runId;
    const branchId = key.runId;
    const branchToken = this.host.cassandraHistoryStore.runBranchToken(key.runId);
    let branchExists = Boolean(await this.host.cassandraHistoryStore.getBranchForToken(branchToken));
    let lastEventId = 0;
    let previousTransactionId = 0n;
    if (branchExists) {
      const priorNodePage = await this.host.cassandraHistoryStore.readBranchNodes({
        branchToken,
        minimumNodeId: 1n,
        maximumNodeId: BigInt(firstEventId),
        pageSize: 1,
        reverseOrder: true,
      });
      const priorNode = priorNodePage.nodes[0];
      if (priorNode) {
        previousTransactionId = priorNode.transactionId;
        const finalEvent = priorNode.events.at(-1);
        if (!finalEvent) throw new Error('Cassandra History node is missing events during prefix recovery');
        lastEventId = historyEventId(finalEvent);
        if (!Number.isSafeInteger(lastEventId) || lastEventId < 1) {
          throw new RangeError('Cassandra History prefix event ID exceeds the supported range');
        }
      }
    }

    const targetEventId = firstEventId - 1;
    if (lastEventId >= targetEventId) return previousTransactionId;

    let expectedEventId = lastEventId + 1;
    let batchFirstEventId = expectedEventId;
    let batch: Uint8Array[] = [];
    let batchBytes = 0;
    const flushBatch = async (): Promise<void> => {
      if (batch.length === 0) return;
      const transactionId = previousTransactionId + 1n;
      const node = {
        treeId,
        branchId,
        nodeId: BigInt(batchFirstEventId),
        previousTransactionId,
        transactionId,
        events: batch,
      };
      if (branchExists) await this.host.cassandraHistoryStore!.appendNode(node);
      else {
        await this.host.cassandraHistoryStore!.createBranchWithFirstNode(node, {
          branchId,
          info: `${key.namespaceId}/${key.workflowId}`,
        });
        branchExists = true;
      }
      previousTransactionId = transactionId;
      batch = [];
      batchBytes = 0;
    };

    while (expectedEventId <= targetEventId) {
      const page = await client.query<{ event_id: string | number; event_data: Buffer }>(`SELECT event_id, event_data
        FROM workflow_events
        WHERE namespace_id = $1 AND workflow_id = $2 AND run_id = $3 AND event_id >= $4 AND event_id <= $5
        ORDER BY event_id LIMIT $6`, [
        key.namespaceId,
        key.workflowId,
        key.runId,
        expectedEventId,
        targetEventId,
        500,
      ]);
      if (page.rows.length === 0) {
        throw new Error(`Cassandra History recovery is missing SQL event ${expectedEventId}`);
      }
      for (const row of page.rows) {
        const actualEventId = Number(row.event_id);
        const eventData = new Uint8Array(row.event_data);
        const event = decodeHistoryEvent(eventData);
        if (!Number.isSafeInteger(actualEventId) || actualEventId !== expectedEventId ||
          Number(event.eventId) !== actualEventId) {
          throw new WorkflowHistoryConflictError(expectedEventId, actualEventId);
        }
        if (batch.length > 0 && (batch.length >= 100 || batchBytes + eventData.byteLength > 256 * 1024)) {
          await flushBatch();
          batchFirstEventId = expectedEventId;
        }
        batch.push(eventData);
        batchBytes += eventData.byteLength;
        expectedEventId++;
      }
    }
    await flushBatch();
    return previousTransactionId;
  }
}
