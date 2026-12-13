import { randomUUID } from 'node:crypto';
import type { ClusterServiceMember, ClusterServiceRole } from '../persistence/store.js';
import { leaseRefreshIntervalMs } from '../timers.js';

export interface ClusterMembershipStore {
  upsertClusterServiceMember(member: ClusterServiceMember): Promise<void>;
  removeClusterServiceMember(hostId: string): Promise<void>;
}

export interface ClusterMembershipOptions {
  members: Array<{ role: ClusterServiceRole; serviceAddress: string }>;
  leaseMs?: number;
  debug?: boolean;
}

interface LocalMember {
  hostId: string;
  role: ClusterServiceRole;
  rpcAddress: string;
  rpcPort: number;
  sessionStartedAt: number;
}

export function parseServiceAddress(address: string): { rpcAddress: string; rpcPort: number } {
  let parsed: URL;
  try {
    parsed = new URL(`tcp://${address.trim()}`);
  } catch {
    throw new Error(`Cluster membership service address ${JSON.stringify(address)} must use host:port format`);
  }
  const rpcPort = Number(parsed.port);
  const rpcAddress = parsed.hostname.replace(/^\[|\]$/g, '');
  if (!rpcAddress || !Number.isSafeInteger(rpcPort) || rpcPort < 1 || rpcPort > 65_535 ||
    parsed.username || parsed.password || (parsed.pathname !== '' && parsed.pathname !== '/') ||
    parsed.search || parsed.hash) {
    throw new Error(`Cluster membership service address ${JSON.stringify(address)} must use host:port format`);
  }
  return { rpcAddress, rpcPort };
}

export function clusterServiceMemberIdentity(member: Pick<ClusterServiceMember, 'hostId' | 'rpcAddress' | 'rpcPort'>): string {
  const host = member.rpcAddress.includes(':') ? `[${member.rpcAddress}]` : member.rpcAddress;
  return `${member.hostId}@${host}:${member.rpcPort}`;
}

export class ClusterMembershipCoordinator {
  private readonly members: LocalMember[];
  private readonly leaseMs: number;
  private readonly debug: boolean;
  private readonly sessionStartedAt = Date.now();
  private refreshTimer: ReturnType<typeof setInterval> | undefined;
  private refreshInFlight: Promise<void> | undefined;
  private closed = false;

  constructor(private readonly membership: ClusterMembershipStore, options: ClusterMembershipOptions) {
    this.leaseMs = options.leaseMs ?? Number(process.env.TEMPORAL_CLUSTER_MEMBERSHIP_LEASE_MS ?? 15_000);
    this.debug = options.debug ?? process.env.TEMPORAL_CLUSTER_MEMBERSHIP_DEBUG === 'true';
    if (!Number.isSafeInteger(this.leaseMs) || this.leaseMs < 3_000 || this.leaseMs > 2_147_483_647_000) {
      throw new Error('TEMPORAL_CLUSTER_MEMBERSHIP_LEASE_MS must be an integer between 3000 and 2147483647000');
    }
    this.members = options.members.map(({ role, serviceAddress }) => ({
      hostId: randomUUID(),
      role,
      ...parseServiceAddress(serviceAddress),
      sessionStartedAt: this.sessionStartedAt,
    }));
  }

  hostIdForRole(role: ClusterServiceRole): string | undefined {
    return this.members.find(member => member.role === role)?.hostId;
  }

  identityForRole(role: ClusterServiceRole): string | undefined {
    const member = this.members.find(candidate => candidate.role === role);
    return member ? clusterServiceMemberIdentity(member) : undefined;
  }

  start(): void {
    if (this.closed || this.refreshTimer || this.members.length === 0) return;
    void this.refreshMembership();
    this.refreshTimer = setInterval(() => void this.refreshMembership(), leaseRefreshIntervalMs(this.leaseMs));
    this.refreshTimer.unref();
  }

  async close(): Promise<void> {
    if (this.closed) return;
    this.closed = true;
    if (this.refreshTimer) clearInterval(this.refreshTimer);
    await this.refreshInFlight?.catch(() => undefined);
    await Promise.all(this.members.map(async member => {
      try {
        await this.membership.removeClusterServiceMember(member.hostId);
      } catch (error) {
        if (this.debug) console.error(`[cluster-membership] unable to remove role=${member.role} host=${member.hostId}`, error);
      }
    }));
  }

  private refreshMembership(): Promise<void> {
    if (this.closed) return Promise.resolve();
    if (this.refreshInFlight) return this.refreshInFlight;
    const refresh = this.refreshMembershipOnce();
    this.refreshInFlight = refresh;
    void refresh.finally(() => {
      if (this.refreshInFlight === refresh) this.refreshInFlight = undefined;
    });
    return refresh;
  }

  private async refreshMembershipOnce(): Promise<void> {
    const now = Date.now();
    const leaseUntil = now + this.leaseMs;
    if (!Number.isSafeInteger(leaseUntil)) throw new RangeError('Cluster service member lease expiration is invalid');
    await Promise.all(this.members.map(async member => {
      try {
        await this.membership.upsertClusterServiceMember({
          ...member,
          lastHeartbeatAt: now,
          leaseUntil,
        });
      } catch (error) {
        if (this.debug) console.error(`[cluster-membership] refresh failed for role=${member.role} host=${member.hostId}`, error);
      }
    }));
  }
}
