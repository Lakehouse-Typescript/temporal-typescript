import type { CassandraConnection, CassandraStatement } from './cassandra.js';
import { cassandraInt64 } from './cassandra.js';
import type { NexusEndpointRecord } from '../domain.js';
import { compareStringsOrdinal } from '../string-order.js';

const endpointPartition = 0;
const endpointRecordKind = 0;
const endpointNameKind = 1;

interface CassandraNexusEndpointRow {
  row_kind: unknown;
  entry_key: unknown;
  entry_data: unknown;
  version: unknown;
}

interface StoredNexusEndpointRecord {
  id: string;
  name: string;
  endpointDataBase64: string;
  version: number;
  createdAt: number;
  updatedAt: number | null;
}

function validateRecord(record: NexusEndpointRecord): StoredNexusEndpointRecord {
  if (typeof record.id !== 'string' || !record.id || typeof record.name !== 'string' || !record.name ||
    !(record.endpointData instanceof Uint8Array) || !Number.isSafeInteger(record.version) || record.version < 0 ||
    !Number.isSafeInteger(record.createdAt) || record.createdAt < 0 ||
    record.updatedAt !== null && (!Number.isSafeInteger(record.updatedAt) || record.updatedAt < 0)) {
    throw new TypeError('Cassandra Nexus Endpoint record is invalid');
  }
  return {
    id: record.id,
    name: record.name,
    endpointDataBase64: Buffer.from(record.endpointData).toString('base64'),
    version: record.version,
    createdAt: record.createdAt,
    updatedAt: record.updatedAt,
  };
}

function decodeRecord(row: CassandraNexusEndpointRow): NexusEndpointRecord {
  if (Number(row.row_kind) !== endpointRecordKind || typeof row.entry_key !== 'string' ||
    typeof row.entry_data !== 'string') {
    throw new TypeError('Cassandra Nexus Endpoint record row has invalid data');
  }
  let decoded: unknown;
  try {
    decoded = JSON.parse(row.entry_data) as unknown;
  } catch (error) {
    throw new TypeError('Cassandra Nexus Endpoint record JSON is invalid', { cause: error });
  }
  if (!decoded || typeof decoded !== 'object' || Array.isArray(decoded)) {
    throw new TypeError('Cassandra Nexus Endpoint record must be a JSON object');
  }
  const stored = decoded as Partial<StoredNexusEndpointRecord>;
  if (typeof stored.id !== 'string' || stored.id !== row.entry_key || typeof stored.name !== 'string' ||
    typeof stored.endpointDataBase64 !== 'string' || !/^(?:[A-Za-z0-9+/]{4})*(?:[A-Za-z0-9+/]{2}==|[A-Za-z0-9+/]{3}=)?$/.test(stored.endpointDataBase64) ||
    !Number.isSafeInteger(stored.version) || stored.version! < 0 ||
    !Number.isSafeInteger(stored.createdAt) || stored.createdAt! < 0 ||
    stored.updatedAt !== null && (!Number.isSafeInteger(stored.updatedAt) || stored.updatedAt! < 0)) {
    throw new TypeError('Cassandra Nexus Endpoint record contains invalid fields');
  }
  return {
    id: stored.id,
    name: stored.name,
    endpointData: Buffer.from(stored.endpointDataBase64, 'base64'),
    version: stored.version!,
    createdAt: stored.createdAt!,
    updatedAt: stored.updatedAt!,
  };
}

function compareEndpoints(left: NexusEndpointRecord, right: NexusEndpointRecord): number {
  return compareStringsOrdinal(left.name, right.name) || compareStringsOrdinal(left.id, right.id);
}

/** Keep the first `limit` endpoints by name and ID in a max-heap. */
function retainFirstEndpoint(heap: NexusEndpointRecord[], candidate: NexusEndpointRecord, limit: number): void {
  if (heap.length < limit) {
    heap.push(candidate);
    let child = heap.length - 1;
    while (child > 0) {
      const parent = Math.floor((child - 1) / 2);
      if (compareEndpoints(heap[parent]!, heap[child]!) >= 0) break;
      [heap[parent], heap[child]] = [heap[child]!, heap[parent]!];
      child = parent;
    }
    return;
  }

  if (compareEndpoints(candidate, heap[0]!) >= 0) return;
  heap[0] = candidate;
  let parent = 0;
  while (true) {
    const left = parent * 2 + 1;
    const right = left + 1;
    let largest = parent;
    if (left < heap.length && compareEndpoints(heap[left]!, heap[largest]!) > 0) largest = left;
    if (right < heap.length && compareEndpoints(heap[right]!, heap[largest]!) > 0) largest = right;
    if (largest === parent) break;
    [heap[parent], heap[largest]] = [heap[largest]!, heap[parent]!];
    parent = largest;
  }
}

function rowKey(kind: number, key: string): unknown[] {
  return [endpointPartition, kind, key];
}

function recordStatement(record: NexusEndpointRecord): CassandraStatement {
  const stored = validateRecord(record);
  return {
    query: `INSERT INTO ts_nexus_endpoint_entries(partition_id, row_kind, entry_key, entry_data, version)
      VALUES (?, ?, ?, ?, ?) IF NOT EXISTS`,
    parameters: [...rowKey(endpointRecordKind, record.id), JSON.stringify(stored), cassandraInt64(record.version, 'version')],
  };
}

function nameStatement(name: string, endpointId: string): CassandraStatement {
  return {
    query: `INSERT INTO ts_nexus_endpoint_entries(partition_id, row_kind, entry_key, entry_data, version)
      VALUES (?, ?, ?, ?, 0) IF NOT EXISTS`,
    parameters: [...rowKey(endpointNameKind, name), endpointId],
  };
}

export class CassandraNexusEndpointStore {
  constructor(private readonly connection: CassandraConnection) {}

  async create(endpoint: NexusEndpointRecord): Promise<boolean> {
    const record = validateRecord(endpoint);
    const result = await this.connection.batch([
      recordStatement(endpoint),
      nameStatement(record.name, record.id),
    ], this.connection.conditionalOptions());
    return result.wasApplied();
  }

  async get(id: string): Promise<NexusEndpointRecord | undefined> {
    if (typeof id !== 'string' || !id) throw new TypeError('Cassandra Nexus Endpoint ID must not be empty');
    const result = await this.connection.execute(`SELECT row_kind, entry_key, entry_data, version
      FROM ts_nexus_endpoint_entries WHERE partition_id = ? AND row_kind = ? AND entry_key = ?`,
    rowKey(endpointRecordKind, id));
    const row = result.rows[0] as unknown as CassandraNexusEndpointRow | undefined;
    return row ? decodeRecord(row) : undefined;
  }

  async getByName(name: string): Promise<NexusEndpointRecord | undefined> {
    if (typeof name !== 'string' || !name) throw new TypeError('Cassandra Nexus Endpoint name must not be empty');
    const result = await this.connection.execute(`SELECT entry_data FROM ts_nexus_endpoint_entries
      WHERE partition_id = ? AND row_kind = ? AND entry_key = ?`, rowKey(endpointNameKind, name));
    const endpointId = result.rows[0]?.entry_data;
    if (typeof endpointId !== 'string') return undefined;
    const endpoint = await this.get(endpointId);
    return endpoint?.name === name ? endpoint : undefined;
  }

  async list(name: string, pageSize: number, offset: number): Promise<NexusEndpointRecord[]> {
    if (typeof name !== 'string' || !Number.isSafeInteger(pageSize) || pageSize < 1 ||
      !Number.isSafeInteger(offset) || offset < 0) {
      throw new RangeError('Cassandra Nexus Endpoint page size or offset is invalid');
    }
    if (name) {
      if (offset > 0) return [];
      const endpoint = await this.getByName(name);
      return endpoint ? [endpoint] : [];
    }
    const endpoints: NexusEndpointRecord[] = [];
    const retainCount = Math.min(offset + pageSize, Number.MAX_SAFE_INTEGER);
    let pageState: Buffer | undefined;
    do {
      const page = await this.connection.execute(`SELECT row_kind, entry_key, entry_data, version
        FROM ts_nexus_endpoint_entries WHERE partition_id = ? AND row_kind = ?`,
      [endpointPartition, endpointRecordKind], {
        fetchSize: 200,
        ...(pageState ? { pageState } : {}),
      });
      for (const row of page.rows as unknown as CassandraNexusEndpointRow[]) {
        retainFirstEndpoint(endpoints, decodeRecord(row), retainCount);
      }
      pageState = page.pageState?.length ? Buffer.from(page.pageState, 'hex') : undefined;
    } while (pageState);
    return endpoints.sort(compareEndpoints).slice(offset, offset + pageSize);
  }

  async update(endpoint: NexusEndpointRecord, expectedVersion: number): Promise<boolean> {
    const stored = validateRecord(endpoint);
    if (!Number.isSafeInteger(expectedVersion) || expectedVersion < 0) {
      throw new RangeError('Cassandra Nexus Endpoint expected version must be a non-negative safe integer');
    }
    const current = await this.get(endpoint.id);
    if (!current || current.version !== expectedVersion) return false;
    const payload = JSON.stringify(stored);
    const statements: CassandraStatement[] = [{
      query: `UPDATE ts_nexus_endpoint_entries SET entry_data = ?, version = ?
        WHERE partition_id = ? AND row_kind = ? AND entry_key = ? IF version = ?`,
      parameters: [payload, cassandraInt64(endpoint.version, 'version'), ...rowKey(endpointRecordKind, endpoint.id),
        cassandraInt64(expectedVersion, 'expected version')],
    }];
    if (endpoint.name !== current.name) {
      statements.push({
        query: `DELETE FROM ts_nexus_endpoint_entries WHERE partition_id = ? AND row_kind = ? AND entry_key = ?
          IF entry_data = ?`,
        parameters: [...rowKey(endpointNameKind, current.name), endpoint.id],
      }, nameStatement(endpoint.name, endpoint.id));
    }
    const result = await this.connection.batch(statements, this.connection.conditionalOptions());
    return result.wasApplied();
  }

  async delete(id: string, expectedVersion: number): Promise<boolean> {
    if (typeof id !== 'string' || !id || !Number.isSafeInteger(expectedVersion) || expectedVersion < 0) {
      throw new TypeError('Cassandra Nexus Endpoint delete key or version is invalid');
    }
    const current = await this.get(id);
    if (!current || current.version !== expectedVersion) return false;
    const result = await this.connection.batch([{
      query: `DELETE FROM ts_nexus_endpoint_entries WHERE partition_id = ? AND row_kind = ? AND entry_key = ?
        IF version = ?`,
      parameters: [...rowKey(endpointRecordKind, id), cassandraInt64(expectedVersion, 'expected version')],
    }, {
      query: `DELETE FROM ts_nexus_endpoint_entries WHERE partition_id = ? AND row_kind = ? AND entry_key = ?
        IF entry_data = ?`,
      parameters: [...rowKey(endpointNameKind, current.name), id],
    }], this.connection.conditionalOptions());
    return result.wasApplied();
  }
}
