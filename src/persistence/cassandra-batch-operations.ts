import type { BatchOperationRecord, NamespaceRecord } from '../domain.js';
import { CassandraNamespaceStore } from './cassandra-namespaces.js';
import type { CassandraConnection, CassandraStatement } from './cassandra.js';
import type {
  BatchOperationListPage,
  BatchOperationListPosition,
} from './store.js';

const recordRowKind = 0;
const dueRowKind = 1;
const metadataRowKind = 2;
const activeCountKey = 'active-count';
const conditionalAttempts = 32;
const scanPageSize = 200;

interface BatchOperationPayload {
  namespaceId: string;
  jobId: string;
  requestDataBase64: string;
  executionsDataBase64: string;
  progressDataBase64: string;
  operationType: number;
  state: number;
  startTime: number;
  closeTime: number | null;
  nextActionTime: number | null;
  reason: string;
}

interface CassandraBatchOperationRow {
  entry_key: unknown;
  entry_data: unknown;
}

interface CassandraBatchOperationCountRow {
  active_count: unknown;
}

interface CassandraBatchOperationDueCandidate {
  namespaceId: string;
  jobId: string;
  dueTime: number;
}

function namespaceUuid(value: string): string {
  if (typeof value !== 'string' || !/^[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}$/i.test(value)) {
    throw new TypeError('Cassandra Batch Operation namespace ID must be a UUID');
  }
  return value.toLowerCase();
}

function validateOperation(operation: BatchOperationRecord): BatchOperationPayload {
  if (!operation || typeof operation !== 'object' || !operation.jobId ||
    !(operation.requestData instanceof Uint8Array) || !(operation.executionsData instanceof Uint8Array) ||
    !(operation.progressData instanceof Uint8Array) || !Number.isSafeInteger(operation.operationType) ||
    operation.operationType < 0 || !Number.isSafeInteger(operation.state) || operation.state < 0 ||
    !Number.isSafeInteger(operation.startTime) || operation.startTime < 0 ||
    operation.closeTime !== null && (!Number.isSafeInteger(operation.closeTime) || operation.closeTime < 0) ||
    operation.nextActionTime !== null && (!Number.isSafeInteger(operation.nextActionTime) || operation.nextActionTime < 0) ||
    typeof operation.reason !== 'string') {
    throw new TypeError('Cassandra Batch Operation record is invalid');
  }
  return {
    namespaceId: namespaceUuid(operation.namespaceId),
    jobId: operation.jobId,
    requestDataBase64: Buffer.from(operation.requestData).toString('base64'),
    executionsDataBase64: Buffer.from(operation.executionsData).toString('base64'),
    progressDataBase64: Buffer.from(operation.progressData).toString('base64'),
    operationType: operation.operationType,
    state: operation.state,
    startTime: operation.startTime,
    closeTime: operation.closeTime,
    nextActionTime: operation.nextActionTime,
    reason: operation.reason,
  };
}

function decodeOperationPayload(row: CassandraBatchOperationRow, expectedNamespaceId: string): BatchOperationPayload {
  if (typeof row.entry_key !== 'string' || !row.entry_key || typeof row.entry_data !== 'string') {
    throw new TypeError('Cassandra Batch Operation row is invalid');
  }
  let decoded: unknown;
  try {
    decoded = JSON.parse(row.entry_data) as unknown;
  } catch (error) {
    throw new TypeError('Cassandra Batch Operation payload is invalid JSON', { cause: error });
  }
  if (!decoded || typeof decoded !== 'object' || Array.isArray(decoded)) {
    throw new TypeError('Cassandra Batch Operation payload must be an object');
  }
  const payload = decoded as Partial<BatchOperationPayload>;
  const validBase64 = (value: unknown): value is string => typeof value === 'string' &&
    /^(?:[A-Za-z0-9+/]{4})*(?:[A-Za-z0-9+/]{2}==|[A-Za-z0-9+/]{3}=)?$/.test(value);
  if (payload.namespaceId !== expectedNamespaceId || payload.jobId !== row.entry_key ||
    !validBase64(payload.requestDataBase64) || !validBase64(payload.executionsDataBase64) ||
    !validBase64(payload.progressDataBase64) || !Number.isSafeInteger(payload.operationType) || payload.operationType! < 0 ||
    !Number.isSafeInteger(payload.state) || payload.state! < 0 ||
    !Number.isSafeInteger(payload.startTime) || payload.startTime! < 0 ||
    payload.closeTime !== null && (!Number.isSafeInteger(payload.closeTime) || payload.closeTime! < 0) ||
    payload.nextActionTime !== null && (!Number.isSafeInteger(payload.nextActionTime) || payload.nextActionTime! < 0) ||
    typeof payload.reason !== 'string') {
    throw new TypeError('Cassandra Batch Operation payload contains invalid fields');
  }
  return payload as BatchOperationPayload;
}

function operationFromPayload(payload: BatchOperationPayload): BatchOperationRecord {
  return {
    namespaceId: payload.namespaceId,
    jobId: payload.jobId,
    requestData: Buffer.from(payload.requestDataBase64, 'base64'),
    executionsData: Buffer.from(payload.executionsDataBase64, 'base64'),
    progressData: Buffer.from(payload.progressDataBase64, 'base64'),
    operationType: payload.operationType,
    state: payload.state,
    startTime: payload.startTime,
    closeTime: payload.closeTime,
    nextActionTime: payload.nextActionTime,
    reason: payload.reason,
  };
}

function decodeOperation(row: CassandraBatchOperationRow, expectedNamespaceId: string): BatchOperationRecord {
  return operationFromPayload(decodeOperationPayload(row, expectedNamespaceId));
}

interface BatchOperationOrderKey {
  startTime: number;
  jobId: string;
}

function compareBatchOperationOrder(left: BatchOperationOrderKey, right: BatchOperationOrderKey): number {
  return right.startTime - left.startTime ||
    (left.jobId < right.jobId ? -1 : left.jobId > right.jobId ? 1 : 0);
}

/** Keep the first `limit` items under compareBatchOperationOrder in a max-heap. */
function retainBatchOperation<T extends BatchOperationOrderKey>(heap: T[], candidate: T, limit: number): void {
  const siftDown = (start: number): void => {
    let parent = start;
    for (;;) {
      const left = parent * 2 + 1;
      const right = left + 1;
      let worst = parent;
      if (left < heap.length && compareBatchOperationOrder(heap[left]!, heap[worst]!) > 0) worst = left;
      if (right < heap.length && compareBatchOperationOrder(heap[right]!, heap[worst]!) > 0) worst = right;
      if (worst === parent) return;
      [heap[parent], heap[worst]] = [heap[worst]!, heap[parent]!];
      parent = worst;
    }
  };

  if (heap.length < limit) {
    heap.push(candidate);
    let child = heap.length - 1;
    while (child > 0) {
      const parent = Math.floor((child - 1) / 2);
      if (compareBatchOperationOrder(heap[parent]!, heap[child]!) >= 0) break;
      [heap[parent], heap[child]] = [heap[child]!, heap[parent]!];
      child = parent;
    }
  } else if (compareBatchOperationOrder(candidate, heap[0]!) < 0) {
    heap[0] = candidate;
    siftDown(0);
  }
}

function operationBytes(operation: BatchOperationRecord): string {
  return JSON.stringify(validateOperation(operation));
}

function isActive(operation: BatchOperationRecord): boolean {
  return operation.state === 1 && operation.operationType !== 0;
}

function dueKey(nextActionTime: number, jobId: string): string {
  return `${String(nextActionTime).padStart(16, '0')}!${jobId}`;
}

function dueTimeFromKey(key: string): number {
  if (key.length < 17 || !/^\d{16}!/.test(key)) {
    throw new TypeError('Cassandra Batch Operation due index key is invalid');
  }
  const result = Number(key.slice(0, 16));
  if (!Number.isSafeInteger(result) || result < 0) throw new RangeError('Cassandra Batch Operation due time is invalid');
  return result;
}

function dueStatement(namespaceId: string, operation: BatchOperationRecord): CassandraStatement | undefined {
  if (operation.state !== 1 || operation.nextActionTime === null) return undefined;
  return {
    query: `INSERT INTO ts_batch_operations_by_namespace(
        namespace_id, row_kind, entry_key, entry_data
      ) VALUES (?, ?, ?, ?) IF NOT EXISTS`,
    parameters: [namespaceId, dueRowKind, dueKey(operation.nextActionTime, operation.jobId), operation.jobId],
  };
}

export class CassandraBatchOperationStore {
  constructor(
    private readonly connection: CassandraConnection,
    private readonly namespaces: CassandraNamespaceStore,
    private readonly localClusterName: string,
  ) {
    if (!localClusterName) throw new TypeError('Cassandra Batch Operation cluster name must not be empty');
  }

  async create(
    operation: BatchOperationRecord,
    maxConcurrent?: number,
  ): Promise<'created' | 'already-exists' | 'max-concurrent'> {
    const payload = operationBytes(operation);
    const namespaceId = namespaceUuid(operation.namespaceId);
    await this.namespaces.assertNamespaceCanProgress(namespaceId);
    if (maxConcurrent !== undefined && (!Number.isSafeInteger(maxConcurrent) || maxConcurrent < 0)) {
      throw new RangeError('Cassandra Batch Operation concurrency limit must be a non-negative safe integer');
    }
    const active = isActive(operation);
    const enforceConcurrencyLimit = maxConcurrent !== undefined && operation.state === 1;
    const encodedDue = dueStatement(namespaceId, operation);

    for (let attempt = 0; attempt < conditionalAttempts; attempt += 1) {
      const activeCount = await this.readActiveCount(namespaceId, true);
      if (enforceConcurrencyLimit && activeCount >= maxConcurrent!) return 'max-concurrent';
      const statements: CassandraStatement[] = [];
      if (active) statements.push({
        query: `UPDATE ts_batch_operations_by_namespace SET active_count = ?
          WHERE namespace_id = ? AND row_kind = ? AND entry_key = ? IF active_count = ?`,
        parameters: [activeCount + 1, namespaceId, metadataRowKind, activeCountKey, activeCount],
      });
      statements.push({
        query: `INSERT INTO ts_batch_operations_by_namespace(
            namespace_id, row_kind, entry_key, entry_data
          ) VALUES (?, ?, ?, ?) IF NOT EXISTS`,
        parameters: [namespaceId, recordRowKind, operation.jobId, payload],
      });
      if (encodedDue) statements.push(encodedDue);
      const result = await this.connection.batch(statements, this.connection.conditionalOptions());
      if (result.wasApplied()) return 'created';
      if (await this.get(namespaceId, operation.jobId)) return 'already-exists';
    }
    throw new Error(`Cassandra Batch Operation ${operation.jobId} changed too often during creation`);
  }

  async get(namespaceIdValue: string, jobId: string): Promise<BatchOperationRecord | undefined> {
    const namespaceId = namespaceUuid(namespaceIdValue);
    if (!jobId) throw new TypeError('Cassandra Batch Operation job ID must not be empty');
    const result = await this.connection.execute(`SELECT entry_key, entry_data FROM ts_batch_operations_by_namespace
      WHERE namespace_id = ? AND row_kind = ? AND entry_key = ?`, [namespaceId, recordRowKind, jobId]);
    const row = result.rows[0] as unknown as CassandraBatchOperationRow | undefined;
    return row ? decodeOperation(row, namespaceId) : undefined;
  }

  async list(namespaceIdValue: string, pageSize: number, offset: number): Promise<BatchOperationRecord[]> {
    const namespaceId = namespaceUuid(namespaceIdValue);
    if (!Number.isSafeInteger(pageSize) || pageSize < 0 || !Number.isSafeInteger(offset) || offset < 0 ||
      !Number.isSafeInteger(pageSize + offset)) {
      throw new RangeError('Cassandra Batch Operation page size or offset is invalid');
    }
    if (pageSize === 0) return [];
    const retained: BatchOperationPayload[] = [];
    const retainCount = offset + pageSize;
    let pageState: Buffer | undefined;
    do {
      const page = await this.connection.execute(`SELECT entry_key, entry_data FROM ts_batch_operations_by_namespace
        WHERE namespace_id = ? AND row_kind = ?`, [namespaceId, recordRowKind], {
        fetchSize: scanPageSize,
        ...(pageState ? { pageState } : {}),
      });
      for (const row of page.rows) {
        retainBatchOperation(retained,
          decodeOperationPayload(row as unknown as CassandraBatchOperationRow, namespaceId), retainCount);
      }
      pageState = page.pageState?.length ? Buffer.from(page.pageState, 'hex') : undefined;
    } while (pageState);
    retained.sort(compareBatchOperationOrder);
    return retained.slice(offset, offset + pageSize).map(operationFromPayload);
  }

  async listPage(
    namespaceIdValue: string,
    pageSize: number,
    position: BatchOperationListPosition,
    isVisible: (requestData: Uint8Array) => boolean,
  ): Promise<BatchOperationListPage> {
    const namespaceId = namespaceUuid(namespaceIdValue);
    if (!Number.isSafeInteger(pageSize) || pageSize < 1 || !Number.isSafeInteger(position.offset) || position.offset < 0 ||
      !Number.isSafeInteger(position.offset + pageSize + 1) || typeof isVisible !== 'function') {
      throw new RangeError('Cassandra Batch Operation page size or visibility filter is invalid');
    }
    const after = position.after;
    if (after) {
      if (!Number.isSafeInteger(after.startTime) || after.startTime < 0 || typeof after.jobId !== 'string' || !after.jobId) {
        throw new RangeError('Cassandra Batch Operation page cursor is invalid');
      }
    }

    const offset = position.offset;
    const legacyOffset = !after && offset > 0;
    const retainedVisible: BatchOperationPayload[] = [];
    const visibleLimit = legacyOffset ? offset + pageSize + 1 : pageSize + 1;
    const retainedRaw: BatchOperationOrderKey[] = [];
    let sawHidden = false;
    let pageState: Buffer | undefined;
    do {
      const page = await this.connection.execute(`SELECT entry_key, entry_data FROM ts_batch_operations_by_namespace
        WHERE namespace_id = ? AND row_kind = ?`, [namespaceId, recordRowKind], {
        fetchSize: scanPageSize,
        ...(pageState ? { pageState } : {}),
      });
      for (const row of page.rows) {
        const payload = decodeOperationPayload(row as unknown as CassandraBatchOperationRow, namespaceId);
        const orderKey = { startTime: payload.startTime, jobId: payload.jobId };
        if (legacyOffset) retainBatchOperation(retainedRaw, orderKey, offset);
        if (!isVisible(Buffer.from(payload.requestDataBase64, 'base64'))) {
          sawHidden = true;
          continue;
        }
        if (after && compareBatchOperationOrder(orderKey, after) <= 0) continue;
        retainBatchOperation(retainedVisible, payload, visibleLimit);
      }
      pageState = page.pageState?.length ? Buffer.from(page.pageState, 'hex') : undefined;
    } while (pageState);

    let candidates = retainedVisible;
    if (legacyOffset) {
      retainedRaw.sort(compareBatchOperationOrder);
      const boundary = retainedRaw[offset - 1];
      if (boundary) candidates = retainedVisible.filter(record => compareBatchOperationOrder(record, boundary) > 0);
    }
    candidates.sort(compareBatchOperationOrder);
    const hasMore = candidates.length > pageSize;
    const pagePayloads = candidates.slice(0, pageSize);
    const pageRecords = pagePayloads.map(operationFromPayload);
    const last = pagePayloads.at(-1);
    let nextOffset = offset;
    if (hasMore && last) {
      if (!sawHidden) {
        nextOffset += pagePayloads.length;
      } else {
        const boundary = after ?? (legacyOffset ? retainedRaw[offset - 1] : undefined);
        let rawCount = 0;
        pageState = undefined;
        do {
          const page = await this.connection.execute(`SELECT entry_key, entry_data FROM ts_batch_operations_by_namespace
            WHERE namespace_id = ? AND row_kind = ?`, [namespaceId, recordRowKind], {
            fetchSize: scanPageSize,
            ...(pageState ? { pageState } : {}),
          });
          for (const row of page.rows) {
            const payload = decodeOperationPayload(row as unknown as CassandraBatchOperationRow, namespaceId);
            const orderKey = { startTime: payload.startTime, jobId: payload.jobId };
            if (boundary && compareBatchOperationOrder(orderKey, boundary) <= 0) continue;
            if (compareBatchOperationOrder(orderKey, last) > 0) continue;
            rawCount++;
          }
          pageState = page.pageState?.length ? Buffer.from(page.pageState, 'hex') : undefined;
        } while (pageState);
        nextOffset += rawCount;
      }
      if (!Number.isSafeInteger(nextOffset)) throw new RangeError('Cassandra Batch Operation page offset is invalid');
    }
    return {
      records: pageRecords,
      hasMore,
      nextOffset,
      ...(hasMore && last ? { nextCursor: { startTime: last.startTime, jobId: last.jobId } } : {}),
    };
  }

  async count(namespaceIdValue: string): Promise<number> {
    const namespaceId = namespaceUuid(namespaceIdValue);
    const result = await this.connection.execute(`SELECT COUNT(*) AS count FROM ts_batch_operations_by_namespace
      WHERE namespace_id = ? AND row_kind = ?`, [namespaceId, recordRowKind]);
    const count = Number(result.rows[0]?.count ?? 0);
    if (!Number.isSafeInteger(count) || count < 0) throw new RangeError('Cassandra Batch Operation count is invalid');
    return count;
  }

  async claimDue(
    now: number,
    pageSize: number,
    leaseMs: number,
    claimInNamespace: (
      namespaceId: string,
      claim: () => Promise<BatchOperationRecord | undefined>,
    ) => Promise<BatchOperationRecord | undefined>,
    readInNamespace?: <T>(namespaceId: string, operation: () => Promise<T>) => Promise<T>,
  ): Promise<BatchOperationRecord[]> {
    if (!Number.isSafeInteger(now) || now < 0 || !Number.isSafeInteger(now + 1) ||
      !Number.isSafeInteger(pageSize) || pageSize < 0 || !Number.isSafeInteger(leaseMs) || leaseMs < 1 ||
      !Number.isSafeInteger(now + leaseMs)) {
      throw new RangeError('Cassandra Batch Operation claim options are invalid');
    }
    if (pageSize === 0) return [];
    const activeNamespaces = (await this.namespaces.listNamespaces()).filter(namespace =>
      (namespace.state === 1 || namespace.state === 2) &&
      namespace.replicationConfig.activeClusterName === this.localClusterName,
    );
    const candidates: CassandraBatchOperationDueCandidate[] = [];
    const readNamespace = async (namespace: NamespaceRecord): Promise<CassandraBatchOperationDueCandidate[]> => {
      const found: CassandraBatchOperationDueCandidate[] = [];
      let pageState: Buffer | undefined;
      do {
        const page = await this.connection.execute(`SELECT entry_key, entry_data FROM ts_batch_operations_by_namespace
          WHERE namespace_id = ? AND row_kind = ? AND entry_key < ? LIMIT ?`, [
          namespaceUuid(namespace.id), dueRowKind, String(now + 1).padStart(16, '0'), pageSize,
        ], {
          fetchSize: Math.min(scanPageSize, pageSize),
          ...(pageState ? { pageState } : {}),
        });
        for (const rowValue of page.rows) {
          const row = rowValue as unknown as CassandraBatchOperationRow;
          if (typeof row.entry_key !== 'string' || typeof row.entry_data !== 'string') {
            throw new TypeError('Cassandra Batch Operation due index row is invalid');
          }
          found.push({ namespaceId: namespace.id, jobId: row.entry_data, dueTime: dueTimeFromKey(row.entry_key) });
          if (found.length >= pageSize) return found;
        }
        pageState = page.pageState?.length ? Buffer.from(page.pageState, 'hex') : undefined;
      } while (pageState);
      return found;
    };
    for (let start = 0; start < activeNamespaces.length; start += 8) {
      const page = await Promise.all(activeNamespaces.slice(start, start + 8).map(namespace =>
        readInNamespace
          ? readInNamespace(namespace.id, () => readNamespace(namespace))
          : readNamespace(namespace)));
      for (const result of page) candidates.push(...result);
    }
    candidates.sort((left, right) => left.dueTime - right.dueTime ||
      (left.namespaceId < right.namespaceId ? -1 : left.namespaceId > right.namespaceId ? 1 : 0) ||
      (left.jobId < right.jobId ? -1 : left.jobId > right.jobId ? 1 : 0));

    const claimed: BatchOperationRecord[] = [];
    const claimUntil = now + leaseMs;
    for (const candidate of candidates) {
      if (claimed.length >= pageSize) break;
      const operation = await claimInNamespace(candidate.namespaceId, async () => {
        const current = await this.get(candidate.namespaceId, candidate.jobId);
        if (!current || current.state !== 1 || current.nextActionTime === null ||
          current.nextActionTime > now || current.nextActionTime !== candidate.dueTime) return undefined;
        const leased = { ...current, nextActionTime: claimUntil };
        return await this.update(leased, 1) ? leased : undefined;
      });
      if (operation) claimed.push(operation);
    }
    return claimed;
  }

  async update(operation: BatchOperationRecord, expectedState: number): Promise<boolean> {
    const payload = operationBytes(operation);
    const namespaceId = namespaceUuid(operation.namespaceId);
    if (!Number.isSafeInteger(expectedState) || expectedState < 0) {
      throw new RangeError('Cassandra Batch Operation expected state is invalid');
    }
    await this.namespaces.assertNamespaceCanProgress(namespaceId);

    for (let attempt = 0; attempt < conditionalAttempts; attempt += 1) {
      const current = await this.get(namespaceId, operation.jobId);
      if (!current || current.state !== expectedState) return false;
      const activeCount = await this.readActiveCount(namespaceId, true);
      const delta = Number(isActive(operation)) - Number(isActive(current));
      const nextActiveCount = activeCount + delta;
      if (nextActiveCount < 0) throw new Error('Cassandra Batch Operation active count cannot become negative');
      const oldDueKey = current.state === 1 && current.nextActionTime !== null
        ? dueKey(current.nextActionTime, current.jobId) : undefined;
      const newDueKey = operation.state === 1 && operation.nextActionTime !== null
        ? dueKey(operation.nextActionTime, operation.jobId) : undefined;
      const statements: CassandraStatement[] = [{
        query: `UPDATE ts_batch_operations_by_namespace SET entry_data = ?
          WHERE namespace_id = ? AND row_kind = ? AND entry_key = ? IF entry_data = ?`,
        parameters: [payload, namespaceId, recordRowKind, operation.jobId, operationBytes(current)],
      }];
      if (delta !== 0) statements.push({
        query: `UPDATE ts_batch_operations_by_namespace SET active_count = ?
          WHERE namespace_id = ? AND row_kind = ? AND entry_key = ? IF active_count = ?`,
        parameters: [nextActiveCount, namespaceId, metadataRowKind, activeCountKey, activeCount],
      });
      if (oldDueKey !== newDueKey && oldDueKey) {
        const existingDue = await this.connection.execute(`SELECT entry_data FROM ts_batch_operations_by_namespace
          WHERE namespace_id = ? AND row_kind = ? AND entry_key = ?`, [namespaceId, dueRowKind, oldDueKey]);
        const dueRow = existingDue.rows[0]?.entry_data;
        if (dueRow !== undefined && dueRow !== null) {
          if (dueRow !== operation.jobId) throw new Error('Cassandra Batch Operation due index points to another job');
          statements.push({
            query: `DELETE FROM ts_batch_operations_by_namespace WHERE namespace_id = ? AND row_kind = ?
              AND entry_key = ? IF entry_data = ?`,
            parameters: [namespaceId, dueRowKind, oldDueKey, operation.jobId],
          });
        }
      }
      if (oldDueKey !== newDueKey && newDueKey) {
        const existingDue = await this.connection.execute(`SELECT entry_data FROM ts_batch_operations_by_namespace
          WHERE namespace_id = ? AND row_kind = ? AND entry_key = ?`, [namespaceId, dueRowKind, newDueKey]);
        const dueRow = existingDue.rows[0]?.entry_data;
        if (dueRow !== undefined && dueRow !== null && dueRow !== operation.jobId) {
          throw new Error('Cassandra Batch Operation due index key is already assigned');
        }
        if (dueRow === undefined || dueRow === null) statements.push({
          query: `INSERT INTO ts_batch_operations_by_namespace(
              namespace_id, row_kind, entry_key, entry_data
            ) VALUES (?, ?, ?, ?) IF NOT EXISTS`,
          parameters: [namespaceId, dueRowKind, newDueKey, operation.jobId],
        });
      }
      const result = await this.connection.batch(statements, this.connection.conditionalOptions());
      if (result.wasApplied()) return true;
    }
    throw new Error(`Cassandra Batch Operation ${operation.jobId} changed too often during update`);
  }

  private async readActiveCount(namespaceId: string, initialize: boolean): Promise<number> {
    if (initialize) {
      await this.connection.execute(`INSERT INTO ts_batch_operations_by_namespace(
          namespace_id, row_kind, entry_key, active_count
        ) VALUES (?, ?, ?, 0) IF NOT EXISTS`, [namespaceId, metadataRowKind, activeCountKey], this.connection.conditionalOptions());
    }
    const result = await this.connection.execute(`SELECT active_count FROM ts_batch_operations_by_namespace
      WHERE namespace_id = ? AND row_kind = ? AND entry_key = ?`, [namespaceId, metadataRowKind, activeCountKey]);
    const row = result.rows[0] as unknown as CassandraBatchOperationCountRow | undefined;
    const count = Number(row?.active_count);
    if (!Number.isSafeInteger(count) || count < 0 || count > 2_147_483_647) {
      throw new RangeError('Cassandra Batch Operation active count is invalid');
    }
    return count;
  }
}
