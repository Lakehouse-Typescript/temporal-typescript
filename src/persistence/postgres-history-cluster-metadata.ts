/**
 * Cluster membership and metadata: frontend host and cluster service member heartbeats, the server
 * version record, and the remote cluster registry.
 *
 * Invariants: single-statement upserts and reads on the pool (autocommit), except
 * upsertRemoteCluster, which runs in its own transaction; not shard-fenced.
 */
import type { RemoteClusterRecord } from '../domain.js';
import { withPostgresTransaction } from './postgres.js';
import type { FrontendHostLease, ClusterServiceMember } from './store.js';
import { type NamespaceRow, namespaceRecord } from './postgres-history-rows.js';
import type { PostgresHistoryStoreHost } from './postgres-history-store-host.js';

/** Members of the owning store that this component reads; see PostgresHistoryStoreHost. */
export type PostgresClusterMetadataStoreHost = Pick<PostgresHistoryStoreHost,
  'localClusterName' | 'pool' | 'queueNamespaceReplicationInsideTransaction'
  | 'queueWorkflowReplicationInsideTransaction' | 'assertStarted'
>;

interface PostgresRemoteClusterRow {
  cluster_name: string;
  cluster_id: string;
  initial_failover_version: string | number;
  failover_version_increment: string | number;
  history_shard_count: string | number;
  frontend_address: string;
  admin_address: string;
  frontend_http_address: string;
  connection_enabled: boolean;
  replication_enabled: boolean;
  created_at: string | number;
  updated_at: string | number;
}

function remoteClusterRecord(row: PostgresRemoteClusterRow): RemoteClusterRecord {
  return {
    clusterName: row.cluster_name,
    clusterId: row.cluster_id,
    initialFailoverVersion: Number(row.initial_failover_version),
    failoverVersionIncrement: Number(row.failover_version_increment),
    historyShardCount: Number(row.history_shard_count),
    frontendAddress: row.frontend_address,
    adminAddress: row.admin_address || row.frontend_address,
    frontendHttpAddress: row.frontend_http_address,
    connectionEnabled: row.connection_enabled,
    replicationEnabled: row.replication_enabled,
    createdAt: Number(row.created_at),
    updatedAt: Number(row.updated_at),
  };
}

export class PostgresClusterMetadataStore {
  constructor(private readonly host: PostgresClusterMetadataStoreHost) {}

  async upsertFrontendHost(lease: FrontendHostLease): Promise<void> {
    this.host.assertStarted();
    if (!lease.hostId.trim() || !lease.serviceAddress.trim() ||
      !Number.isSafeInteger(lease.leaseUntil) || lease.leaseUntil < 0) {
      throw new TypeError('Frontend host lease is invalid');
    }
    await this.host.pool.query(`INSERT INTO frontend_service_hosts(host_id, service_address, lease_until)
      VALUES ($1, $2, $3)
      ON CONFLICT(host_id) DO UPDATE SET
        service_address = EXCLUDED.service_address,
        lease_until = EXCLUDED.lease_until`, [lease.hostId, lease.serviceAddress, lease.leaseUntil]);
  }

  async countActiveFrontendHosts(now: number): Promise<number> {
    this.host.assertStarted();
    if (!Number.isSafeInteger(now) || now < 0) throw new RangeError('Frontend host membership time is invalid');
    await this.host.pool.query('DELETE FROM frontend_service_hosts WHERE lease_until <= $1', [now]);
    const result = await this.host.pool.query<{ count: string | number }>(
      'SELECT COUNT(*) AS count FROM frontend_service_hosts WHERE lease_until > $1', [now],
    );
    const count = Number(result.rows[0]?.count ?? 0);
    if (!Number.isSafeInteger(count) || count < 0) throw new RangeError('Frontend host count is invalid');
    return count;
  }

  async removeFrontendHost(hostId: string): Promise<void> {
    this.host.assertStarted();
    if (!hostId.trim()) throw new TypeError('Frontend host ID must not be empty');
    await this.host.pool.query('DELETE FROM frontend_service_hosts WHERE host_id = $1', [hostId]);
  }

  async upsertClusterServiceMember(member: ClusterServiceMember): Promise<void> {
    this.host.assertStarted();
    if (!member.hostId.trim() || !['frontend', 'history', 'matching', 'worker'].includes(member.role) ||
      !member.rpcAddress.trim() || !Number.isSafeInteger(member.rpcPort) || member.rpcPort < 0 || member.rpcPort > 65_535 ||
      !Number.isSafeInteger(member.sessionStartedAt) || member.sessionStartedAt < 0 ||
      !Number.isSafeInteger(member.lastHeartbeatAt) || member.lastHeartbeatAt < 0 ||
      !Number.isSafeInteger(member.leaseUntil) || member.leaseUntil <= member.lastHeartbeatAt) {
      throw new TypeError('Cluster service member is invalid');
    }
    await this.host.pool.query(`INSERT INTO cluster_service_members(
        host_id, service_role, rpc_address, rpc_port, session_started_at, last_heartbeat_at, lease_until
      ) VALUES ($1, $2, $3, $4, $5, $6, $7)
      ON CONFLICT(host_id) DO UPDATE SET
        service_role = EXCLUDED.service_role,
        rpc_address = EXCLUDED.rpc_address,
        rpc_port = EXCLUDED.rpc_port,
        last_heartbeat_at = EXCLUDED.last_heartbeat_at,
        lease_until = EXCLUDED.lease_until`, [
      member.hostId, member.role, member.rpcAddress, member.rpcPort,
      member.sessionStartedAt, member.lastHeartbeatAt, member.leaseUntil,
    ]);
  }

  async listActiveClusterServiceMembers(now: number): Promise<ClusterServiceMember[]> {
    this.host.assertStarted();
    if (!Number.isSafeInteger(now) || now < 0) throw new RangeError('Cluster membership time is invalid');
    await this.host.pool.query('DELETE FROM cluster_service_members WHERE lease_until <= $1', [now]);
    const result = await this.host.pool.query<{
      host_id: string;
      service_role: ClusterServiceMember['role'];
      rpc_address: string;
      rpc_port: string | number;
      session_started_at: string | number;
      last_heartbeat_at: string | number;
      lease_until: string | number;
    }>(`SELECT host_id, service_role, rpc_address, rpc_port, session_started_at, last_heartbeat_at, lease_until
      FROM cluster_service_members WHERE lease_until > $1 ORDER BY service_role, host_id`, [now]);
    return result.rows.map(row => ({
      hostId: row.host_id,
      role: row.service_role,
      rpcAddress: row.rpc_address,
      rpcPort: Number(row.rpc_port),
      sessionStartedAt: Number(row.session_started_at),
      lastHeartbeatAt: Number(row.last_heartbeat_at),
      leaseUntil: Number(row.lease_until),
    }));
  }

  async removeClusterServiceMember(hostId: string): Promise<void> {
    this.host.assertStarted();
    if (!hostId.trim()) throw new TypeError('Cluster service member ID must not be empty');
    await this.host.pool.query('DELETE FROM cluster_service_members WHERE host_id = $1', [hostId]);
  }

  async getServerVersionInfo(): Promise<string | undefined> {
    this.host.assertStarted();
    const result = await this.host.pool.query<{ version_info_json: string }>(`SELECT version_info_json
      FROM temporal_server_version_info WHERE singleton_id = 1`);
    const value = result.rows[0]?.version_info_json;
    return typeof value === 'string' ? value : undefined;
  }

  async setServerVersionInfo(versionInfoJson: string): Promise<boolean> {
    this.host.assertStarted();
    if (typeof versionInfoJson !== 'string' || !versionInfoJson.trim()) return false;
    await this.host.pool.query(`INSERT INTO temporal_server_version_info(singleton_id, version_info_json)
      VALUES (1, $1) ON CONFLICT (singleton_id) DO UPDATE
      SET version_info_json = EXCLUDED.version_info_json`, [versionInfoJson]);
    return true;
  }

  async upsertRemoteCluster(cluster: RemoteClusterRecord): Promise<void> {
    this.host.assertStarted();
    await withPostgresTransaction(this.host.pool, async client => {
      await client.query(`INSERT INTO remote_clusters(
          cluster_name, cluster_id, initial_failover_version, failover_version_increment, history_shard_count,
          frontend_address, admin_address, frontend_http_address, connection_enabled, replication_enabled, created_at, updated_at
        ) VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12)
        ON CONFLICT(cluster_name) DO UPDATE SET
          cluster_id = EXCLUDED.cluster_id,
          initial_failover_version = EXCLUDED.initial_failover_version,
          failover_version_increment = EXCLUDED.failover_version_increment,
          history_shard_count = EXCLUDED.history_shard_count,
          frontend_address = EXCLUDED.frontend_address,
          admin_address = EXCLUDED.admin_address,
          frontend_http_address = EXCLUDED.frontend_http_address,
          connection_enabled = EXCLUDED.connection_enabled,
          replication_enabled = EXCLUDED.replication_enabled,
          updated_at = EXCLUDED.updated_at`, [
        cluster.clusterName, cluster.clusterId, cluster.initialFailoverVersion, cluster.failoverVersionIncrement,
        cluster.historyShardCount, cluster.frontendAddress, cluster.adminAddress || cluster.frontendAddress,
        cluster.frontendHttpAddress,
        cluster.connectionEnabled, cluster.replicationEnabled,
        cluster.createdAt, cluster.updatedAt,
      ]);
      if (!cluster.replicationEnabled) return;
      const namespaces = await client.query<NamespaceRow>(`SELECT * FROM namespaces
        WHERE is_global_namespace = true AND active_cluster_name = $1`, [this.host.localClusterName]);
      for (const row of namespaces.rows) {
        const namespace = namespaceRecord(row);
        if (!namespace.replicationConfig.clusters.some(item => item.clusterName === cluster.clusterName)) continue;
        await this.host.queueNamespaceReplicationInsideTransaction(client, namespace.id);
        const workflows = await client.query<{ namespace_id: string; workflow_id: string; run_id: string }>(`SELECT namespace_id, workflow_id, run_id
          FROM workflow_executions WHERE namespace_id = $1`, [namespace.id]);
        for (const workflow of workflows.rows) await this.host.queueWorkflowReplicationInsideTransaction(client, {
          namespaceId: workflow.namespace_id, workflowId: workflow.workflow_id, runId: workflow.run_id,
        });
      }
    });
  }

  async deleteRemoteCluster(clusterName: string): Promise<boolean> {
    this.host.assertStarted();
    const result = await this.host.pool.query('DELETE FROM remote_clusters WHERE cluster_name = $1', [clusterName]);
    return result.rowCount === 1;
  }

  async getRemoteClusterByName(clusterName: string): Promise<RemoteClusterRecord | undefined> {
    this.host.assertStarted();
    const result = await this.host.pool.query<PostgresRemoteClusterRow>(
      'SELECT * FROM remote_clusters WHERE cluster_name = $1', [clusterName]);
    return result.rows[0] ? remoteClusterRecord(result.rows[0]) : undefined;
  }

  async listRemoteClusters(pageSize: number, offset: number): Promise<RemoteClusterRecord[]> {
    this.host.assertStarted();
    const result = await this.host.pool.query<PostgresRemoteClusterRow>(
      `SELECT * FROM remote_clusters ORDER BY cluster_name LIMIT $1 OFFSET $2`, [pageSize, offset]);
    return result.rows.map(remoteClusterRecord);
  }

  async countRemoteClusters(): Promise<number> {
    this.host.assertStarted();
    const result = await this.host.pool.query<{ count: string | number }>('SELECT COUNT(*) AS count FROM remote_clusters');
    return Number(result.rows[0]?.count ?? 0);
  }
}
