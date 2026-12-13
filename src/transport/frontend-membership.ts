import { randomUUID } from 'node:crypto';
import { hostname } from 'node:os';
import type { FrontendHostLease } from '../persistence/store.js';
import { leaseRefreshIntervalMs, monotonicNow } from '../timers.js';

interface FrontendMembershipStore {
  upsertFrontendHost(lease: FrontendHostLease): Promise<void>;
  countActiveFrontendHosts(now: number): Promise<number>;
  removeFrontendHost(hostId: string): Promise<void>;
}

export interface FrontendMembershipOptions {
  hostId?: string;
  serviceAddress: string;
  leaseMs?: number;
  debug?: boolean;
}

export class FrontendMembershipCoordinator {
  private readonly hostId: string;
  private readonly serviceAddress: string;
  private readonly leaseMs: number;
  private readonly debug: boolean;
  private activeHostCount = 0;
  private activeHostCountExpiresAt = 0;
  private refreshTimer: ReturnType<typeof setInterval> | undefined;
  private refreshInFlight: Promise<void> | undefined;
  private closed = false;

  constructor(private readonly membership: FrontendMembershipStore, options: FrontendMembershipOptions) {
    this.hostId = (options.hostId ?? process.env.TEMPORAL_FRONTEND_HOST_ID ??
      `${hostname()}-${process.pid}-${randomUUID()}`).trim();
    this.serviceAddress = options.serviceAddress.trim();
    this.leaseMs = options.leaseMs ?? Number(process.env.TEMPORAL_FRONTEND_HOST_LEASE_MS ?? 15_000);
    this.debug = options.debug ?? process.env.TEMPORAL_FRONTEND_MEMBERSHIP_DEBUG === 'true';
    if (!this.hostId) throw new Error('TEMPORAL_FRONTEND_HOST_ID must not be empty');
    if (!this.serviceAddress) throw new Error('Frontend service address must not be empty');
    if (!Number.isSafeInteger(this.leaseMs) || this.leaseMs < 3_000 || this.leaseMs > 2_147_483_647_000) {
      throw new Error('TEMPORAL_FRONTEND_HOST_LEASE_MS must be an integer between 3000 and 2147483647000');
    }
  }

  get count(): number {
    return monotonicNow() < this.activeHostCountExpiresAt ? this.activeHostCount : 0;
  }

  start(): void {
    if (this.closed || this.refreshTimer) return;
    void this.refreshMembership();
    this.refreshTimer = setInterval(() => {
      void this.refreshMembership();
    }, leaseRefreshIntervalMs(this.leaseMs));
    this.refreshTimer.unref();
  }

  async close(): Promise<void> {
    if (this.closed) return;
    this.closed = true;
    if (this.refreshTimer) clearInterval(this.refreshTimer);
    await this.refreshInFlight?.catch(() => undefined);
    try {
      await this.membership.removeFrontendHost(this.hostId);
    } catch (error) {
      if (this.debug) console.error(`[frontend-membership] unable to remove host=${this.hostId}`, error);
    }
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
    try {
      const refreshStartedAt = monotonicNow();
      const now = Date.now();
      const leaseUntil = now + this.leaseMs;
      if (!Number.isSafeInteger(leaseUntil)) throw new RangeError('Frontend host lease expiration is invalid');
      await this.membership.upsertFrontendHost({
        hostId: this.hostId,
        serviceAddress: this.serviceAddress,
        leaseUntil,
      });
      const count = await this.membership.countActiveFrontendHosts(now);
      if (!Number.isSafeInteger(count) || count < 0) throw new RangeError('Frontend host count is invalid');
      this.activeHostCount = count;
      this.activeHostCountExpiresAt = refreshStartedAt + this.leaseMs;
    } catch (error) {
      if (this.debug) console.error(`[frontend-membership] refresh failed for host=${this.hostId}`, error);
    }
  }
}
