/**
 * Cluster membership and metadata: frontend host and cluster service member heartbeats, the server
 * version record, and the remote cluster registry. Single statements or short transactions; not
 * shard-scoped.
 */
import type { RemoteClusterRecord } from '../domain.js';
import type { FrontendHostLease, ClusterServiceMember } from './store.js';
import { type NamespaceRow, namespaceRecord } from './sqlite-store-rows.js';
import type { SQLiteEventStoreHost } from './sqlite-store-host.js';

/** Members of the owning store that this component reads; see SQLiteEventStoreHost. */
export type SQLiteClusterMetadataStoreHost = Pick<SQLiteEventStoreHost,
  'db' | 'localClusterName' | 'queueNamespaceReplicationInsideTransaction'
  | 'queueWorkflowReplicationInsideTransaction'
>;

interface SQLiteRemoteClusterRow {
  cluster_name: string;
  cluster_id: string;
  initial_failover_version: number;
  failover_version_increment: number;
  history_shard_count: number;
  frontend_address: string;
  admin_address: string;
  frontend_http_address: string;
  connection_enabled: number;
  replication_enabled: number;
  created_at: number;
  updated_at: number;
}

function remoteClusterRecord(row: SQLiteRemoteClusterRow): RemoteClusterRecord {
  return {
    clusterName: row.cluster_name,
    clusterId: row.cluster_id,
    initialFailoverVersion: row.initial_failover_version,
    failoverVersionIncrement: row.failover_version_increment,
    historyShardCount: row.history_shard_count,
    frontendAddress: row.frontend_address,
    adminAddress: row.admin_address || row.frontend_address,
    frontendHttpAddress: row.frontend_http_address,
    connectionEnabled: row.connection_enabled !== 0,
    replicationEnabled: row.replication_enabled !== 0,
    createdAt: row.created_at,
    updatedAt: row.updated_at,
  };
}

export class SQLiteClusterMetadataStore {
  constructor(private readonly host: SQLiteClusterMetadataStoreHost) {}

  upsertFrontendHost(lease: FrontendHostLease): void {
    if (!lease.hostId.trim() || !lease.serviceAddress.trim() ||
      !Number.isSafeInteger(lease.leaseUntil) || lease.leaseUntil < 0) {
      throw new TypeError('Frontend host lease is invalid');
    }
    this.host.db.prepare(`INSERT INTO frontend_service_hosts(host_id, service_address, lease_until)
      VALUES (?, ?, ?)
      ON CONFLICT(host_id) DO UPDATE SET
        service_address = excluded.service_address,
        lease_until = excluded.lease_until`).run(lease.hostId, lease.serviceAddress, lease.leaseUntil);
  }

  countActiveFrontendHosts(now: number): number {
    if (!Number.isSafeInteger(now) || now < 0) throw new RangeError('Frontend host membership time is invalid');
    this.host.db.prepare('DELETE FROM frontend_service_hosts WHERE lease_until <= ?').run(now);
    const row = this.host.db.prepare('SELECT COUNT(*) AS count FROM frontend_service_hosts WHERE lease_until > ?')
      .get(now) as { count: number };
    return row.count;
  }

  removeFrontendHost(hostId: string): void {
    if (!hostId.trim()) throw new TypeError('Frontend host ID must not be empty');
    this.host.db.prepare('DELETE FROM frontend_service_hosts WHERE host_id = ?').run(hostId);
  }

  upsertClusterServiceMember(member: ClusterServiceMember): void {
    if (!member.hostId.trim() || !['frontend', 'history', 'matching', 'worker'].includes(member.role) ||
      !member.rpcAddress.trim() || !Number.isSafeInteger(member.rpcPort) || member.rpcPort < 0 || member.rpcPort > 65_535 ||
      !Number.isSafeInteger(member.sessionStartedAt) || member.sessionStartedAt < 0 ||
      !Number.isSafeInteger(member.lastHeartbeatAt) || member.lastHeartbeatAt < 0 ||
      !Number.isSafeInteger(member.leaseUntil) || member.leaseUntil <= member.lastHeartbeatAt) {
      throw new TypeError('Cluster service member is invalid');
    }
    this.host.db.prepare(`INSERT INTO cluster_service_members(
      host_id, service_role, rpc_address, rpc_port, session_started_at, last_heartbeat_at, lease_until
    ) VALUES (?, ?, ?, ?, ?, ?, ?)
    ON CONFLICT(host_id) DO UPDATE SET
      service_role = excluded.service_role,
      rpc_address = excluded.rpc_address,
      rpc_port = excluded.rpc_port,
      last_heartbeat_at = excluded.last_heartbeat_at,
      lease_until = excluded.lease_until`).run(
      member.hostId, member.role, member.rpcAddress, member.rpcPort,
      member.sessionStartedAt, member.lastHeartbeatAt, member.leaseUntil,
    );
  }

  listActiveClusterServiceMembers(now: number): ClusterServiceMember[] {
    if (!Number.isSafeInteger(now) || now < 0) throw new RangeError('Cluster membership time is invalid');
    this.host.db.prepare('DELETE FROM cluster_service_members WHERE lease_until <= ?').run(now);
    return (this.host.db.prepare(`SELECT host_id, service_role, rpc_address, rpc_port, session_started_at,
      last_heartbeat_at, lease_until FROM cluster_service_members
      WHERE lease_until > ? ORDER BY service_role, host_id`).all(now) as Array<{
        host_id: string;
        service_role: ClusterServiceMember['role'];
        rpc_address: string;
        rpc_port: number;
        session_started_at: number;
        last_heartbeat_at: number;
        lease_until: number;
      }>).map(row => ({
        hostId: row.host_id,
        role: row.service_role,
        rpcAddress: row.rpc_address,
        rpcPort: row.rpc_port,
        sessionStartedAt: row.session_started_at,
        lastHeartbeatAt: row.last_heartbeat_at,
        leaseUntil: row.lease_until,
      }));
  }

  removeClusterServiceMember(hostId: string): void {
    if (!hostId.trim()) throw new TypeError('Cluster service member ID must not be empty');
    this.host.db.prepare('DELETE FROM cluster_service_members WHERE host_id = ?').run(hostId);
  }

  getServerVersionInfo(): string | undefined {
    const row = this.host.db.prepare(`SELECT version_info_json FROM temporal_server_version_info
      WHERE singleton_id = 1`).get() as { version_info_json?: unknown } | undefined;
    return typeof row?.version_info_json === 'string' ? row.version_info_json : undefined;
  }

  setServerVersionInfo(versionInfoJson: string): boolean {
    if (typeof versionInfoJson !== 'string' || !versionInfoJson.trim()) return false;
    this.host.db.prepare(`INSERT INTO temporal_server_version_info(singleton_id, version_info_json) VALUES (1, ?)
      ON CONFLICT(singleton_id) DO UPDATE SET version_info_json = excluded.version_info_json`).run(versionInfoJson);
    return true;
  }

  upsertRemoteCluster(cluster: RemoteClusterRecord): void {
    this.host.db.transaction(() => {
      this.host.db.prepare(`INSERT INTO remote_clusters(
        cluster_name, cluster_id, initial_failover_version, failover_version_increment, history_shard_count,
        frontend_address, admin_address, frontend_http_address,
        connection_enabled, replication_enabled, created_at, updated_at
      ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
      ON CONFLICT(cluster_name) DO UPDATE SET
        cluster_id = excluded.cluster_id,
        initial_failover_version = excluded.initial_failover_version,
        failover_version_increment = excluded.failover_version_increment,
        history_shard_count = excluded.history_shard_count,
        frontend_address = excluded.frontend_address,
        admin_address = excluded.admin_address,
        frontend_http_address = excluded.frontend_http_address,
        connection_enabled = excluded.connection_enabled,
        replication_enabled = excluded.replication_enabled,
        updated_at = excluded.updated_at`)
        .run(cluster.clusterName, cluster.clusterId, cluster.initialFailoverVersion, cluster.failoverVersionIncrement,
          cluster.historyShardCount,
          cluster.frontendAddress, cluster.adminAddress || cluster.frontendAddress, cluster.frontendHttpAddress,
          cluster.connectionEnabled ? 1 : 0, cluster.replicationEnabled ? 1 : 0, cluster.createdAt, cluster.updatedAt);
      if (!cluster.replicationEnabled) return;
      const namespaces = this.host.db.prepare('SELECT * FROM namespaces WHERE is_global_namespace = 1')
        .all() as NamespaceRow[];
      for (const row of namespaces) {
        const namespace = namespaceRecord(row);
        if (namespace.replicationConfig.activeClusterName !== this.host.localClusterName ||
          !namespace.replicationConfig.clusters.some(item => item.clusterName === cluster.clusterName)) continue;
        this.host.queueNamespaceReplicationInsideTransaction(namespace.id);
        const workflows = this.host.db.prepare(`SELECT namespace_id, workflow_id, run_id FROM workflow_executions
          WHERE namespace_id = ?`).all(namespace.id) as Array<{
            namespace_id: string;
            workflow_id: string;
            run_id: string;
          }>;
        for (const workflow of workflows) this.host.queueWorkflowReplicationInsideTransaction({
          namespaceId: workflow.namespace_id,
          workflowId: workflow.workflow_id,
          runId: workflow.run_id,
        });
      }
    })();
  }

  deleteRemoteCluster(clusterName: string): boolean {
    return this.host.db.prepare('DELETE FROM remote_clusters WHERE cluster_name = ?').run(clusterName).changes > 0;
  }

  getRemoteClusterByName(clusterName: string): RemoteClusterRecord | undefined {
    const row = this.host.db.prepare('SELECT * FROM remote_clusters WHERE cluster_name = ?')
      .get(clusterName) as SQLiteRemoteClusterRow | undefined;
    return row ? remoteClusterRecord(row) : undefined;
  }

  listRemoteClusters(pageSize: number, offset: number): RemoteClusterRecord[] {
    const rows = this.host.db.prepare(`SELECT * FROM remote_clusters ORDER BY cluster_name LIMIT ? OFFSET ?`)
      .all(pageSize, offset) as SQLiteRemoteClusterRow[];
    return rows.map(remoteClusterRecord);
  }

  countRemoteClusters(): number {
    return (this.host.db.prepare('SELECT COUNT(*) AS count FROM remote_clusters').get() as { count: number }).count;
  }
}
