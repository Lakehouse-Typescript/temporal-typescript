/**
 * Workflow history reads: branch reads, history pages forward and reverse, single events, and the
 * previous workflow-task-started event, for live and archived workflows. Read-only.
 */
import { cassandraInt64 } from './cassandra.js';
import type { CassandraHistoryBranchQuery, CassandraHistoryNodePage } from './cassandra-history.js';
import type { WorkflowKey } from '../domain.js';
import type { WorkflowHistoryBatch, WorkflowVersionHistories } from './store.js';
import { workflowHistoryShardId } from '../history/history-shards.js';
import { temporal } from '../temporal-proto.js';
import { archivedWorkflowRowKey, archivedWorkflowEventRowType } from './cassandra-primary-history-helpers.js';
import type { CassandraPrimaryHistoryRuntimeHost } from './cassandra-primary-history-runtime-host.js';
import { historyEventId } from '../history/events.js';
import { completedWorkflowTaskStartedEventId } from './workflow-task-history.js';

const maximumHistoryPageFetchSize = 10_001;

/** Members of the owning store that this component reads; see CassandraPrimaryHistoryRuntimeHost. */
export type CassandraPrimaryHistoryReadsHost = Pick<CassandraPrimaryHistoryRuntimeHost,
  'executions' | 'connection' | 'historyShardCount' | 'getWorkflowRecord' | 'getWorkflow'
  | 'getArchivedWorkflowPayload' | 'readArchivedWorkflowHistoryPageForKey'
>;

export class CassandraPrimaryHistoryReads {
  constructor(private readonly host: CassandraPrimaryHistoryReadsHost) {}

  readHistoryBranch(query: CassandraHistoryBranchQuery): Promise<CassandraHistoryNodePage> {
    return this.host.executions.readHistoryBranch(query);
  }

  async readWorkflowHistoryPage(
    key: WorkflowKey,
    afterEventId: number,
    pageSize: number,
  ): Promise<Uint8Array[]> {
    if (!Number.isSafeInteger(afterEventId) || afterEventId < 0) {
      throw new RangeError('History page cursor must be a non-negative safe integer event ID');
    }
    if (!Number.isSafeInteger(pageSize) || pageSize < 1 || pageSize > maximumHistoryPageFetchSize) {
      throw new RangeError(`History page size must be an integer between 1 and ${maximumHistoryPageFetchSize}`);
    }

    const record = await this.host.getWorkflowRecord({
      ...key,
      shardId: workflowHistoryShardId(key.namespaceId, key.workflowId, this.host.historyShardCount),
    });
    if (!record) return [];
    const currentVersionHistory = record.historyVersionHistories?.histories[
      record.historyVersionHistories.currentVersionHistoryIndex
    ];
    const persistedTailEventId = currentVersionHistory?.items.at(-1)?.eventId;
    if (persistedTailEventId === undefined || persistedTailEventId < 1n) {
      throw new RangeError('Cassandra workflow current version history has an invalid persisted History tail');
    }
    const after = BigInt(afterEventId);
    if (after >= persistedTailEventId) return [];
    const branchToken = record.currentHistoryBranchToken;
    if (!branchToken) throw new Error(`Cassandra workflow ${key.workflowId} has no active History branch`);

    const maximumNodeId = persistedTailEventId + 1n;
    let minimumNodeId = 1n;
    if (after > 0n) {
      const precedingNode = await this.readHistoryBranch({
        branchToken,
        minimumNodeId: 1n,
        maximumNodeId: after + 1n,
        pageSize: 1,
        reverseOrder: true,
      });
      const node = precedingNode.nodes[0];
      if (!node) {
        throw new Error(`Cassandra workflow ${key.workflowId} History ended before event ${after + 1n}`);
      }
      minimumNodeId = node.nodeId;
    }

    const events: Uint8Array[] = [];
    const nodePageSize = Math.min(100, pageSize);
    let pageToken: string | undefined;
    let previousEventId = 0n;
    let expectedEventId = after + 1n;
    for (;;) {
      const page = await this.readHistoryBranch({
        branchToken,
        minimumNodeId,
        maximumNodeId,
        pageSize: nodePageSize,
        ...(pageToken ? { nextPageToken: pageToken } : {}),
      });
      let reachedPageLimit = false;
      for (const node of page.nodes) {
        for (const eventBytes of node.events) {
          const eventId = cassandraInt64(
            temporal.api.history.v1.HistoryEvent.decode(eventBytes).eventId,
            'History event ID',
          );
          if (eventId <= previousEventId) throw new Error('Cassandra workflow History events are out of order');
          previousEventId = eventId;
          if (eventId <= after) continue;
          if (eventId >= maximumNodeId) {
            reachedPageLimit = true;
            break;
          }
          if (eventId !== expectedEventId) {
            throw new Error(`Cassandra workflow ${key.workflowId} History is missing event ${expectedEventId}`);
          }
          events.push(Uint8Array.from(eventBytes));
          expectedEventId += 1n;
          if (events.length >= pageSize) {
            reachedPageLimit = true;
            break;
          }
        }
        if (reachedPageLimit) break;
      }
      if (reachedPageLimit || !page.nextPageToken) break;
      pageToken = page.nextPageToken;
    }
    if (events.length < pageSize && after + BigInt(events.length) < persistedTailEventId) {
      throw new Error(`Cassandra workflow ${key.workflowId} History ended before event ${expectedEventId}`);
    }
    return events;
  }

  async listWorkflowHistoryBatchesPage(
    key: WorkflowKey,
    afterEventId: number,
    pageSize: number,
    archived = false,
    branchToken?: Uint8Array,
  ): Promise<WorkflowHistoryBatch[]> {
    if (!Number.isSafeInteger(afterEventId) || afterEventId < 0 ||
      !Number.isSafeInteger(pageSize) || pageSize < 1 || pageSize > 10_000) {
      throw new RangeError('History batch page request is invalid');
    }
    if (archived) {
      const events = await this.host.readArchivedWorkflowHistoryPageForKey(key, afterEventId, pageSize);
      return events.map(data => {
        const eventId = historyEventId(data);
        return { firstEventId: eventId, lastEventId: eventId, events: [Uint8Array.from(data)] };
      });
    }

    const record = await this.host.getWorkflowRecord({
      ...key,
      shardId: workflowHistoryShardId(key.namespaceId, key.workflowId, this.host.historyShardCount),
    });
    if (!record) return [];
    const histories = record.historyVersionHistories;
    const currentIndex = histories?.currentVersionHistoryIndex ?? -1;
    const history = branchToken
      ? histories?.histories.find(candidate => Buffer.from(candidate.branchToken).equals(Buffer.from(branchToken)))
      : histories?.histories[currentIndex];
    if (!history) return [];
    const persistedTailEventId = history.items.at(-1)?.eventId;
    if (persistedTailEventId === undefined || persistedTailEventId < 1n) {
      throw new RangeError('Cassandra workflow version history has an invalid persisted History tail');
    }
    const after = BigInt(afterEventId);
    if (after >= persistedTailEventId) return [];
    let minimumNodeId = 1n;
    if (after > 0n) {
      const preceding = await this.readHistoryBranch({
        branchToken: history.branchToken,
        minimumNodeId: 1n,
        maximumNodeId: after + 1n,
        pageSize: 1,
        reverseOrder: true,
      });
      const node = preceding.nodes[0];
      if (!node) throw new Error(`Cassandra workflow ${key.workflowId} History ended before event ${after + 1n}`);
      minimumNodeId = node.nodeId;
    }

    const batches: WorkflowHistoryBatch[] = [];
    const maximumNodeId = persistedTailEventId + 1n;
    let nextPageToken: string | undefined;
    let lastNodeId = 0n;
    do {
      const page = await this.readHistoryBranch({
        branchToken: history.branchToken,
        minimumNodeId,
        maximumNodeId,
        pageSize: Math.min(100, pageSize),
        ...(nextPageToken ? { nextPageToken } : {}),
      });
      for (const node of page.nodes) {
        if (node.nodeId <= lastNodeId) throw new Error('Cassandra workflow History batches are out of order');
        lastNodeId = node.nodeId;
        const events = node.events.filter(data => historyEventId(data) > after);
        if (!events.length) continue;
        for (let index = 1; index < events.length; index += 1) {
          if (historyEventId(events[index]!) !== historyEventId(events[index - 1]!) + 1) {
            throw new Error(`Cassandra workflow ${key.workflowId} has a malformed persisted History batch`);
          }
        }
        batches.push({
          firstEventId: historyEventId(events[0]!),
          lastEventId: historyEventId(events.at(-1)!),
          events: events.map(data => Uint8Array.from(data)),
          historyNodeId: node.nodeId.toString(),
        });
        if (batches.length >= pageSize) return batches;
      }
      nextPageToken = page.nextPageToken;
    } while (nextPageToken);
    return batches;
  }

  async getWorkflowVersionHistories(key: WorkflowKey): Promise<WorkflowVersionHistories | undefined> {
    const record = await this.host.getWorkflow(key);
    return record?.historyVersionHistories;
  }

  async listHistory(key: WorkflowKey): Promise<Uint8Array[]> {
    const record = await this.host.getWorkflow(key);
    if (!record) return [];
    const currentVersionHistory = record.historyVersionHistories?.histories[
      record.historyVersionHistories.currentVersionHistoryIndex
    ];
    const persistedTailEventId = currentVersionHistory?.items.at(-1)?.eventId;
    if (persistedTailEventId === undefined || persistedTailEventId < 1n ||
      persistedTailEventId > BigInt(Number.MAX_SAFE_INTEGER)) {
      throw new RangeError('Cassandra workflow current version history has an invalid persisted History tail');
    }
    const expectedEventCount = Number(persistedTailEventId);
    const events: Uint8Array[] = [];
    let afterEventId = 0;
    while (events.length < expectedEventCount) {
      const page = await this.readWorkflowHistoryPage(key, afterEventId, Math.min(1000, expectedEventCount - events.length));
      if (page.length === 0) throw new Error(`Cassandra workflow ${key.workflowId} History ended before its next event ID`);
      for (let index = 0; index < page.length; index += 1) {
        const eventId = cassandraInt64(
          temporal.api.history.v1.HistoryEvent.decode(page[index]!).eventId,
          'History event ID',
        );
        const expectedEventId = BigInt(afterEventId + index + 1);
        if (eventId !== expectedEventId) {
          throw new Error(`Cassandra workflow ${key.workflowId} History ended before event ${expectedEventId}`);
        }
      }
      events.push(...page);
      afterEventId += page.length;
    }
    return events;
  }

  listHistoryPage(
    key: WorkflowKey,
    afterEventId: number,
    pageSize: number,
    archived = false,
  ): Promise<Uint8Array[]> {
    if (archived) return this.host.readArchivedWorkflowHistoryPageForKey(key, afterEventId, pageSize);
    return this.readWorkflowHistoryPage(key, afterEventId, pageSize);
  }

  async getWorkflowHistoryReadVersion(key: WorkflowKey): Promise<string | undefined> {
    const record = await this.host.getWorkflow(key);
    const currentVersionHistory = record?.historyVersionHistories?.histories[
      record.historyVersionHistories.currentVersionHistoryIndex
    ];
    const lastEventId = currentVersionHistory?.items.at(-1)?.eventId;
    const branchToken = record?.currentHistoryBranchToken;
    if (lastEventId === undefined || lastEventId < 0n || lastEventId > BigInt(Number.MAX_SAFE_INTEGER) ||
      !branchToken?.byteLength) return undefined;
    return `${Buffer.from(branchToken).toString('hex')}:${lastEventId}`;
  }

  async listHistoryPageReverse(
    key: WorkflowKey,
    beforeEventId: number,
    pageSize: number,
    archived = false,
  ): Promise<Uint8Array[]> {
    if (!Number.isSafeInteger(beforeEventId) || beforeEventId < 1) {
      throw new RangeError('Reverse History page cursor must be a positive safe integer event ID');
    }
    if (!Number.isSafeInteger(pageSize) || pageSize < 1 || pageSize > maximumHistoryPageFetchSize) {
      throw new RangeError(`Reverse History page size must be an integer between 1 and ${maximumHistoryPageFetchSize}`);
    }
    if (archived) {
      const payload = await this.host.getArchivedWorkflowPayload(key);
      if (!payload?.complete || payload.eventCount === 0) return [];
      const maximumEventId = Math.min(beforeEventId - 1, payload.eventCount);
      if (maximumEventId < 1) return [];
      const shardId = workflowHistoryShardId(key.namespaceId, key.workflowId, this.host.historyShardCount);
      const result = await this.host.connection.execute(`SELECT task_id, task_data, task_encoding FROM executions
        WHERE shard_id = ? AND type = ? AND namespace_id = ? AND workflow_id = ? AND run_id = ?
          AND visibility_ts = ? AND task_id < ? ORDER BY task_id DESC LIMIT ?`, [
        ...archivedWorkflowRowKey(shardId, key, archivedWorkflowEventRowType, BigInt(beforeEventId)).slice(0, 6),
        BigInt(beforeEventId),
        pageSize,
      ]);
      const rows = result.rows as unknown as Array<Record<string, unknown>>;
      const events: Uint8Array[] = [];
      for (let index = 0; index < rows.length; index += 1) {
        const row = rows[index]!;
        const eventId = cassandraInt64(row.task_id, 'archived History event ID');
        const expected = BigInt(maximumEventId - index);
        if (eventId !== expected || !(row.task_data instanceof Uint8Array) || row.task_encoding !== 'binary/plain') {
          throw new Error(`Cassandra archived workflow ${key.workflowId} History is missing event ${expected}`);
        }
        const event = temporal.api.history.v1.HistoryEvent.decode(row.task_data);
        if (cassandraInt64(event.eventId, 'archived History event ID') !== eventId) {
          throw new TypeError('Cassandra archived History event ID does not match its row');
        }
        events.push(Uint8Array.from(row.task_data));
      }
      return events;
    }

    const shardId = workflowHistoryShardId(key.namespaceId, key.workflowId, this.host.historyShardCount);
    const record = await this.host.getWorkflowRecord({ ...key, shardId });
    const history = record?.historyVersionHistories?.histories[
      record.historyVersionHistories.currentVersionHistoryIndex
    ];
    const persistedTailEventId = history?.items.at(-1)?.eventId;
    if (!record || persistedTailEventId === undefined) return [];
    if (persistedTailEventId < 1n || persistedTailEventId > BigInt(Number.MAX_SAFE_INTEGER)) {
      throw new RangeError('Cassandra workflow current version history has an invalid persisted History tail');
    }
    const maximumNodeId = BigInt(beforeEventId) < persistedTailEventId + 1n
      ? BigInt(beforeEventId) : persistedTailEventId + 1n;
    if (maximumNodeId <= 1n) return [];
    const branchToken = record.currentHistoryBranchToken;
    if (!branchToken) throw new Error(`Cassandra workflow ${key.workflowId} has no active History branch`);

    const events: Uint8Array[] = [];
    let expectedEventId = maximumNodeId - 1n;
    let nextPageToken: string | undefined;
    do {
      const page = await this.readHistoryBranch({
        branchToken,
        minimumNodeId: 1n,
        maximumNodeId,
        pageSize: Math.min(100, pageSize),
        reverseOrder: true,
        ...(nextPageToken ? { nextPageToken } : {}),
      });
      for (const node of page.nodes) {
        for (const eventBytes of [...node.events].reverse()) {
          const eventId = cassandraInt64(
            temporal.api.history.v1.HistoryEvent.decode(eventBytes).eventId,
            'History event ID',
          );
          if (eventId >= maximumNodeId) continue;
          if (eventId !== expectedEventId) {
            throw new Error(`Cassandra workflow ${key.workflowId} History is missing event ${expectedEventId}`);
          }
          events.push(Uint8Array.from(eventBytes));
          expectedEventId -= 1n;
          if (events.length >= pageSize) return events;
        }
      }
      nextPageToken = page.nextPageToken;
    } while (nextPageToken);

    if (expectedEventId >= 1n) {
      throw new Error(`Cassandra workflow ${key.workflowId} History ended before event ${expectedEventId}`);
    }
    return events;
  }

  async getHistoryEvent(key: WorkflowKey, eventId: number): Promise<Uint8Array | undefined> {
    if (!Number.isSafeInteger(eventId) || eventId < 1) return undefined;
    return (await this.readWorkflowHistoryPage(key, eventId - 1, 1))[0];
  }

  /** The started event of the last completed workflow task before `beforeEventId`; see `completedWorkflowTaskStartedEventId`. */
  async getPreviousWorkflowTaskStartedEventId(key: WorkflowKey, beforeEventId: number): Promise<number> {
    if (!Number.isSafeInteger(beforeEventId) || beforeEventId <= 1) return 0;
    const shardId = workflowHistoryShardId(key.namespaceId, key.workflowId, this.host.historyShardCount);
    const record = await this.host.getWorkflowRecord({ ...key, shardId });
    const branchToken = record?.currentHistoryBranchToken;
    if (!branchToken) return 0;

    let nextPageToken: string | undefined;
    do {
      const page = await this.readHistoryBranch({
        branchToken,
        minimumNodeId: 1n,
        maximumNodeId: BigInt(beforeEventId),
        pageSize: 64,
        reverseOrder: true,
        ...(nextPageToken ? { nextPageToken } : {}),
      });
      for (const node of page.nodes) {
        for (const eventBytes of [...node.events].reverse()) {
          if (historyEventId(eventBytes) >= beforeEventId) continue;
          const startedEventId = completedWorkflowTaskStartedEventId(eventBytes);
          if (startedEventId !== undefined) return startedEventId;
        }
      }
      nextPageToken = page.nextPageToken;
    } while (nextPageToken);
    return 0;
  }
}
