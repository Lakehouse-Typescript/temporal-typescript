import type { RemoteClusterRecord } from '../domain.js';
import { compareStringsOrdinal } from '../string-order.js';
import { cassandraInt64, type CassandraConnection } from './cassandra.js';

interface CassandraRemoteClusterRow {
  cluster_name: unknown;
  cluster_id: unknown;
  initial_failover_version: unknown;
  failover_version_increment: unknown;
  history_shard_count: unknown;
  frontend_address: unknown;
  admin_address: unknown;
  frontend_http_address: unknown;
  connection_enabled: unknown;
  replication_enabled: unknown;
  created_at: unknown;
  updated_at: unknown;
}

function safeNumber(value: unknown, field: string): number {
  const result = Number(cassandraInt64(value, field));
  if (!Number.isSafeInteger(result)) throw new RangeError(`Cassandra ${field} exceeds the safe integer range`);
  return result;
}

function validate(record: RemoteClusterRecord): void {
  for (const [field, value] of [
    ['cluster name', record.clusterName],
    ['cluster ID', record.clusterId],
    ['frontend address', record.frontendAddress],
    ['AdminService address', record.adminAddress],
  ] as const) {
    if (typeof value !== 'string' || !value.trim()) throw new TypeError(`Cassandra Remote Cluster ${field} must not be empty`);
  }
  if (typeof record.frontendHttpAddress !== 'string') {
    throw new TypeError('Cassandra Remote Cluster frontend HTTP address must be a string');
  }
  for (const [field, value, minimum] of [
    ['initial failover version', record.initialFailoverVersion, 0],
    ['failover version increment', record.failoverVersionIncrement, 1],
    ['History shard count', record.historyShardCount, 1],
    ['creation time', record.createdAt, 0],
    ['update time', record.updatedAt, 0],
  ] as const) {
    if (!Number.isSafeInteger(value) || value < minimum) {
      throw new RangeError(`Cassandra Remote Cluster ${field} must be a safe integer of at least ${minimum}`);
    }
  }
  if (typeof record.connectionEnabled !== 'boolean' || typeof record.replicationEnabled !== 'boolean') {
    throw new TypeError('Cassandra Remote Cluster connection and replication settings must be boolean');
  }
}

function record(row: CassandraRemoteClusterRow): RemoteClusterRecord {
  const clusterName = row.cluster_name;
  const clusterId = row.cluster_id;
  const frontendAddress = row.frontend_address;
  const frontendHttpAddress = row.frontend_http_address;
  if (typeof clusterName !== 'string' || !clusterName || typeof clusterId !== 'string' || !clusterId ||
    typeof frontendAddress !== 'string' || typeof frontendHttpAddress !== 'string' ||
    typeof row.connection_enabled !== 'boolean' || typeof row.replication_enabled !== 'boolean') {
    throw new TypeError('Cassandra Remote Cluster row is invalid');
  }
  const adminAddress = typeof row.admin_address === 'string' && row.admin_address.trim()
    ? row.admin_address
    : frontendAddress;
  const value: RemoteClusterRecord = {
    clusterName,
    clusterId,
    initialFailoverVersion: safeNumber(row.initial_failover_version, 'remote cluster initial failover version'),
    failoverVersionIncrement: safeNumber(row.failover_version_increment, 'remote cluster failover version increment'),
    historyShardCount: safeNumber(row.history_shard_count, 'remote cluster History shard count'),
    frontendAddress,
    adminAddress,
    frontendHttpAddress,
    connectionEnabled: row.connection_enabled,
    replicationEnabled: row.replication_enabled,
    createdAt: safeNumber(row.created_at, 'remote cluster creation time'),
    updatedAt: safeNumber(row.updated_at, 'remote cluster update time'),
  };
  validate(value);
  return value;
}

/** Keep the first `limit` remote clusters by name in a max-heap. */
function retainFirstRemoteCluster(heap: RemoteClusterRecord[], candidate: RemoteClusterRecord, limit: number): void {
  if (heap.length < limit) {
    heap.push(candidate);
    let child = heap.length - 1;
    while (child > 0) {
      const parent = Math.floor((child - 1) / 2);
      if (compareStringsOrdinal(heap[parent]!.clusterName, heap[child]!.clusterName) >= 0) break;
      [heap[parent], heap[child]] = [heap[child]!, heap[parent]!];
      child = parent;
    }
    return;
  }

  if (compareStringsOrdinal(candidate.clusterName, heap[0]!.clusterName) >= 0) return;
  heap[0] = candidate;
  let parent = 0;
  while (true) {
    const left = parent * 2 + 1;
    const right = left + 1;
    let largest = parent;
    if (left < heap.length && compareStringsOrdinal(heap[left]!.clusterName, heap[largest]!.clusterName) > 0) {
      largest = left;
    }
    if (right < heap.length && compareStringsOrdinal(heap[right]!.clusterName, heap[largest]!.clusterName) > 0) {
      largest = right;
    }
    if (largest === parent) break;
    [heap[parent], heap[largest]] = [heap[largest]!, heap[parent]!];
    parent = largest;
  }
}

/** Persists the remote-cluster registry and enforces cluster-ID uniqueness with a Cassandra LWT. */
export class CassandraRemoteClusterStore {
  constructor(private readonly connection: CassandraConnection) {}

  async upsert(cluster: RemoteClusterRecord): Promise<void> {
    validate(cluster);
    for (let attempt = 0; attempt < 5; attempt++) {
      const current = await this.getByName(cluster.clusterName);
      const claimed = await this.connection.execute(`INSERT INTO ts_remote_clusters_by_id(cluster_id, cluster_name)
        VALUES (?, ?) IF NOT EXISTS`, [cluster.clusterId, cluster.clusterName], this.connection.conditionalOptions());
      if (!claimed.wasApplied()) {
        const owner = String(claimed.rows[0]?.cluster_name ?? '');
        if (owner !== cluster.clusterName) {
          const ownerRecord = owner ? await this.getByName(owner) : undefined;
          if (!ownerRecord || ownerRecord.clusterId !== cluster.clusterId) {
            await this.connection.execute(`DELETE FROM ts_remote_clusters_by_id
              WHERE cluster_id = ? IF cluster_name = ?`, [cluster.clusterId, owner], this.connection.conditionalOptions());
            continue;
          }
          throw new Error(`Cassandra cluster ID ${cluster.clusterId} is already assigned to ${owner}`);
        }
      }
      const createdAt = current?.createdAt ?? cluster.createdAt;
      const parameters = [
        cluster.clusterId,
        cassandraInt64(cluster.initialFailoverVersion, 'remote cluster initial failover version'),
        cassandraInt64(cluster.failoverVersionIncrement, 'remote cluster failover version increment'),
        cassandraInt64(cluster.historyShardCount, 'remote cluster History shard count'),
        cluster.frontendAddress,
        cluster.adminAddress || cluster.frontendAddress,
        cluster.frontendHttpAddress,
        cluster.connectionEnabled,
        cluster.replicationEnabled,
        cassandraInt64(createdAt, 'remote cluster creation time'),
        cassandraInt64(cluster.updatedAt, 'remote cluster update time'),
      ];
      const written = current
        ? await this.connection.execute(`UPDATE ts_remote_clusters_by_name SET
            cluster_id = ?, initial_failover_version = ?, failover_version_increment = ?, history_shard_count = ?,
            frontend_address = ?, admin_address = ?, frontend_http_address = ?, connection_enabled = ?, replication_enabled = ?,
            created_at = ?, updated_at = ? WHERE cluster_name = ? IF cluster_id = ? AND updated_at = ?`, [
          ...parameters, cluster.clusterName, current.clusterId,
          cassandraInt64(current.updatedAt, 'remote cluster current update time'),
        ], this.connection.conditionalOptions())
        : await this.connection.execute(`INSERT INTO ts_remote_clusters_by_name(
            cluster_name, cluster_id, initial_failover_version, failover_version_increment, history_shard_count,
            frontend_address, admin_address, frontend_http_address, connection_enabled, replication_enabled, created_at, updated_at
          ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?) IF NOT EXISTS`, [
          cluster.clusterName, ...parameters,
        ], this.connection.conditionalOptions());
      if (!written.wasApplied()) continue;
      if (current && current.clusterId !== cluster.clusterId) {
        await this.connection.execute(`DELETE FROM ts_remote_clusters_by_id
          WHERE cluster_id = ? IF cluster_name = ?`, [current.clusterId, cluster.clusterName],
        this.connection.conditionalOptions());
      }
      return;
    }
    throw new Error(`Cassandra Remote Cluster ${cluster.clusterName} changed too often during update`);
  }

  async delete(clusterName: string): Promise<boolean> {
    if (!clusterName.trim()) throw new TypeError('Cassandra Remote Cluster name must not be empty');
    const current = await this.getByName(clusterName);
    if (!current) return false;
    const deleted = await this.connection.execute(`DELETE FROM ts_remote_clusters_by_name
      WHERE cluster_name = ? IF cluster_id = ?`, [clusterName, current.clusterId], this.connection.conditionalOptions());
    if (!deleted.wasApplied()) return false;
    await this.connection.execute(`DELETE FROM ts_remote_clusters_by_id
      WHERE cluster_id = ? IF cluster_name = ?`, [current.clusterId, clusterName], this.connection.conditionalOptions());
    return true;
  }

  async list(pageSize: number, offset: number): Promise<RemoteClusterRecord[]> {
    if (!Number.isSafeInteger(pageSize) || pageSize < 0 || !Number.isSafeInteger(offset) || offset < 0 ||
      !Number.isSafeInteger(pageSize + offset)) {
      throw new RangeError('Cassandra Remote Cluster page size or offset is invalid');
    }
    if (pageSize === 0) return [];
    const retained: RemoteClusterRecord[] = [];
    const retainCount = offset + pageSize;
    let pageState: Buffer | undefined;
    do {
      const page = await this.connection.execute('SELECT * FROM ts_remote_clusters_by_name', [], {
        fetchSize: 500,
        ...(pageState ? { pageState } : {}),
      });
      for (const row of page.rows as unknown as CassandraRemoteClusterRow[]) {
        retainFirstRemoteCluster(retained, record(row), retainCount);
      }
      pageState = page.pageState?.length ? Buffer.from(page.pageState, 'hex') : undefined;
    } while (pageState);
    return retained.sort((left, right) => compareStringsOrdinal(left.clusterName, right.clusterName))
      .slice(offset, offset + pageSize);
  }

  async count(): Promise<number> {
    const result = await this.connection.execute('SELECT COUNT(*) AS cluster_count FROM ts_remote_clusters_by_name', []);
    const count = safeNumber(result.rows[0]?.cluster_count, 'remote cluster count');
    if (count < 0) throw new RangeError('Cassandra Remote Cluster count must not be negative');
    return count;
  }

  async getRemoteClusterByName(clusterName: string): Promise<RemoteClusterRecord | undefined> {
    return this.getByName(clusterName);
  }

  private async getByName(clusterName: string): Promise<RemoteClusterRecord | undefined> {
    const result = await this.connection.execute('SELECT * FROM ts_remote_clusters_by_name WHERE cluster_name = ?', [clusterName]);
    const row = result.rows[0] as unknown as CassandraRemoteClusterRow | undefined;
    return row ? record(row) : undefined;
  }
}
