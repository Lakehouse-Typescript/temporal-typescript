import type { ClusterServiceMember, FrontendHostLease } from './store.js';
import type { CassandraConnection } from './cassandra.js';
import { compareStringsOrdinal } from '../string-order.js';

const membershipPartition = 0;
const membershipReadPageSize = 500;

function timestampMilliseconds(value: unknown): number {
  const milliseconds = value instanceof Date ? value.getTime() : Number(value);
  if (!Number.isSafeInteger(milliseconds) || milliseconds < 0) {
    throw new TypeError('Cassandra Frontend host lease timestamp is invalid');
  }
  return milliseconds;
}

function validateLease(lease: FrontendHostLease): number {
  if (!lease.hostId.trim() || !lease.serviceAddress.trim() ||
    !Number.isSafeInteger(lease.leaseUntil) || lease.leaseUntil < 0) {
    throw new TypeError('Frontend host lease is invalid');
  }
  const ttlSeconds = Math.ceil((lease.leaseUntil - Date.now()) / 1_000);
  if (ttlSeconds < 1) throw new RangeError('Frontend host lease must expire in the future');
  return Math.min(2_147_483_647, ttlSeconds);
}

export class CassandraFrontendHostStore {
  constructor(private readonly connection: CassandraConnection) {}

  async upsert(lease: FrontendHostLease): Promise<void> {
    const ttlSeconds = validateLease(lease);
    await this.connection.execute(`INSERT INTO ts_frontend_service_hosts(
        membership_partition, host_id, service_address, lease_until
      ) VALUES (?, ?, ?, ?) USING TTL ?`, [
      membershipPartition,
      lease.hostId,
      lease.serviceAddress,
      new Date(lease.leaseUntil),
      ttlSeconds,
    ]);
  }

  async countActive(now: number): Promise<number> {
    if (!Number.isSafeInteger(now) || now < 0) throw new RangeError('Frontend host membership time is invalid');
    let count = 0;
    let pageState: Buffer | undefined;
    do {
      const page = await this.connection.execute(`SELECT lease_until FROM ts_frontend_service_hosts
        WHERE membership_partition = ?`, [membershipPartition], {
        fetchSize: membershipReadPageSize,
        ...(pageState ? { pageState } : {}),
      });
      for (const row of page.rows) {
        if (timestampMilliseconds(row.lease_until) > now) count++;
      }
      pageState = page.pageState?.length ? Buffer.from(page.pageState, 'hex') : undefined;
    } while (pageState);
    return count;
  }

  async remove(hostId: string): Promise<void> {
    if (!hostId.trim()) throw new TypeError('Frontend host ID must not be empty');
    await this.connection.execute(`DELETE FROM ts_frontend_service_hosts
      WHERE membership_partition = ? AND host_id = ?`, [membershipPartition, hostId]);
  }
}

export class CassandraClusterServiceMemberStore {
  constructor(private readonly connection: CassandraConnection) {}

  async upsert(member: ClusterServiceMember): Promise<void> {
    if (!member.hostId.trim() || !['frontend', 'history', 'matching', 'worker'].includes(member.role) ||
      !member.rpcAddress.trim() || !Number.isSafeInteger(member.rpcPort) || member.rpcPort < 0 || member.rpcPort > 65_535 ||
      !Number.isSafeInteger(member.sessionStartedAt) || member.sessionStartedAt < 0 ||
      !Number.isSafeInteger(member.lastHeartbeatAt) || member.lastHeartbeatAt < 0 ||
      !Number.isSafeInteger(member.leaseUntil) || member.leaseUntil <= member.lastHeartbeatAt) {
      throw new TypeError('Cluster service member is invalid');
    }
    const ttlSeconds = Math.ceil((member.leaseUntil - Date.now()) / 1_000);
    if (ttlSeconds < 1) throw new RangeError('Cluster service member lease must expire in the future');
    await this.connection.execute(`INSERT INTO ts_cluster_service_members(
        membership_partition, host_id, service_role, rpc_address, rpc_port,
        session_started_at, last_heartbeat_at, lease_until
      ) VALUES (?, ?, ?, ?, ?, ?, ?, ?) USING TTL ?`, [
      membershipPartition,
      member.hostId,
      member.role,
      member.rpcAddress,
      member.rpcPort,
      new Date(member.sessionStartedAt),
      new Date(member.lastHeartbeatAt),
      new Date(member.leaseUntil),
      Math.min(2_147_483_647, ttlSeconds),
    ]);
  }

  async listActive(now: number): Promise<ClusterServiceMember[]> {
    if (!Number.isSafeInteger(now) || now < 0) throw new RangeError('Cluster membership time is invalid');
    const members: ClusterServiceMember[] = [];
    let pageState: Buffer | undefined;
    do {
      const page = await this.connection.execute(`SELECT host_id, service_role, rpc_address, rpc_port,
          session_started_at, last_heartbeat_at, lease_until FROM ts_cluster_service_members
        WHERE membership_partition = ?`, [membershipPartition], {
        fetchSize: membershipReadPageSize,
        ...(pageState ? { pageState } : {}),
      });
      for (const row of page.rows) {
        const leaseUntil = timestampMilliseconds(row.lease_until);
        if (leaseUntil <= now) continue;
        if (typeof row.host_id !== 'string' ||
          !['frontend', 'history', 'matching', 'worker'].includes(String(row.service_role)) ||
          typeof row.rpc_address !== 'string' || !Number.isInteger(Number(row.rpc_port))) {
          throw new TypeError('Cassandra cluster service member row is invalid');
        }
        members.push({
          hostId: row.host_id,
          role: String(row.service_role) as ClusterServiceMember['role'],
          rpcAddress: row.rpc_address,
          rpcPort: Number(row.rpc_port),
          sessionStartedAt: timestampMilliseconds(row.session_started_at),
          lastHeartbeatAt: timestampMilliseconds(row.last_heartbeat_at),
          leaseUntil,
        });
      }
      pageState = page.pageState?.length ? Buffer.from(page.pageState, 'hex') : undefined;
    } while (pageState);
    return members.sort((left, right) => compareStringsOrdinal(left.role, right.role) ||
      compareStringsOrdinal(left.hostId, right.hostId));
  }

  async remove(hostId: string): Promise<void> {
    if (!hostId.trim()) throw new TypeError('Cluster service member ID must not be empty');
    await this.connection.execute(`DELETE FROM ts_cluster_service_members
      WHERE membership_partition = ? AND host_id = ?`, [membershipPartition, hostId]);
  }
}
