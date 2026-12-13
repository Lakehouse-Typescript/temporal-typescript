import type { WorkerPoolsClient } from '@google-cloud/run';
import { loadCloudRunSdk, loadGoogleAuth } from './cloud-sdks.js';
import type { WorkerComputeConfig, WorkerComputeProvider, WorkerControllerRequestContext } from './providers.js';
import { WorkerComputeClientCache, type WorkerComputeClientLease } from './worker-compute-client-cache.js';

interface CloudRunConfiguration {
  project: string;
  region: string;
  workerPool: string;
  serviceAccount?: string;
  delegates: string[];
}

const cloudPlatformScope = 'https://www.googleapis.com/auth/cloud-platform';
export const gcpAllowedProjectsEnv = 'TEMPORAL_WORKER_CONTROLLER_GCP_ALLOWED_PROJECTS';
export const gcpAllowedServiceAccountsEnv = 'TEMPORAL_WORKER_CONTROLLER_GCP_ALLOWED_SERVICE_ACCOUNTS';

export interface GcpCloudRunProviderOptions {
  /** Projects namespaces may target. `*` allows any project. Empty or unset disables the provider. */
  allowedProjects?: readonly string[];
  /** Service accounts namespaces may impersonate (as target or delegate). `*` allows any. */
  allowedServiceAccounts?: readonly string[];
}

function listFromEnv(name: string): string[] {
  return (process.env[name] ?? '').split(',').map(value => value.trim()).filter(Boolean);
}

function stringValue(value: unknown): string {
  return typeof value === 'string' ? value.trim() : '';
}

function cloudRunConfiguration(config: WorkerComputeConfig): CloudRunConfiguration {
  const project = stringValue(config.project);
  const region = stringValue(config.region);
  const workerPool = stringValue(config.worker_pool);
  const serviceAccount = stringValue(config.service_account);
  if (!project) throw new Error('Google Cloud Run compute provider requires "project"');
  if (!region) throw new Error('Google Cloud Run compute provider requires "region"');
  if (!workerPool) throw new Error('Google Cloud Run compute provider requires "worker_pool"');
  const rawDelegates = config.delegates;
  if (rawDelegates !== undefined && (!Array.isArray(rawDelegates) || rawDelegates.some(value => typeof value !== 'string' || !value.trim()))) {
    throw new Error('Google Cloud Run "delegates" must be an array of service account names');
  }
  if (Array.isArray(rawDelegates) && rawDelegates.length > 4) {
    throw new Error('Google Cloud Run supports at most four service account delegates');
  }
  return {
    project,
    region,
    workerPool,
    ...(serviceAccount ? { serviceAccount } : {}),
    delegates: (rawDelegates as string[] | undefined)?.map(value => value.trim()) ?? [],
  };
}

function workerPoolName(settings: CloudRunConfiguration): string {
  return `projects/${settings.project}/locations/${settings.region}/workerPools/${settings.workerPool}`;
}

function serviceAccountResource(value: string): string {
  if (value.startsWith('projects/')) return value;
  return `projects/-/serviceAccounts/${value}`;
}

function serviceAccountPrincipal(value: string): string {
  return value.replace(/^projects\/[^/]+\/serviceAccounts\//, '');
}

export class GcpCloudRunWorkerComputeProvider implements WorkerComputeProvider {
  readonly type = 'gcp-cloud-run';
  readonly launchStrategy = 'worker-set';
  private readonly clients = new WorkerComputeClientCache<WorkerPoolsClient>(client => client.close());
  private readonly allowedProjects: ReadonlySet<string>;
  private readonly allowedServiceAccounts: ReadonlySet<string>;

  // The server's own Google credentials (or the service accounts it can impersonate) act on behalf of
  // namespace-supplied configuration, so the operator must explicitly allow-list what may be targeted.
  constructor(options: GcpCloudRunProviderOptions = {}) {
    this.allowedProjects = new Set(options.allowedProjects ?? listFromEnv(gcpAllowedProjectsEnv));
    this.allowedServiceAccounts = new Set((options.allowedServiceAccounts ?? listFromEnv(gcpAllowedServiceAccountsEnv))
      .map(value => value === '*' ? value : serviceAccountPrincipal(value).toLowerCase()));
  }

  async close(): Promise<void> {
    await this.clients.close();
  }

  async validateConfig(config: WorkerComputeConfig): Promise<void> {
    const settings = this.configuration(config);
    const lease = await this.client(settings);
    try {
      await lease.client.getWorkerPool({ name: workerPoolName(settings) });
    } finally {
      lease.release();
    }
  }

  async getWorkerSetSize(config: WorkerComputeConfig): Promise<number> {
    const settings = this.configuration(config);
    const lease = await this.client(settings);
    let pool;
    try {
      [pool] = await lease.client.getWorkerPool({ name: workerPoolName(settings) });
    } finally {
      lease.release();
    }
    const count = pool.scaling?.manualInstanceCount ?? 0;
    if (!Number.isSafeInteger(count) || count < 0 || count > 2_147_483_647) {
      throw new Error(`Google Cloud Run worker pool ${workerPoolName(settings)} returned an invalid manual instance count`);
    }
    return count;
  }

  async updateWorkerSetSize(
    config: WorkerComputeConfig,
    _context: WorkerControllerRequestContext,
    size: number,
  ): Promise<void> {
    const settings = this.configuration(config);
    if (!Number.isSafeInteger(size) || size < 0 || size > 2_147_483_647) {
      throw new Error('Google Cloud Run worker set size must be a non-negative 32-bit integer');
    }
    const lease = await this.client(settings);
    try {
      await lease.client.updateWorkerPool({
        workerPool: {
          name: workerPoolName(settings),
          scaling: { manualInstanceCount: size },
        },
        updateMask: { paths: ['scaling.manual_instance_count'] },
      });
    } finally {
      lease.release();
    }
  }

  private configuration(config: WorkerComputeConfig): CloudRunConfiguration {
    const settings = cloudRunConfiguration(config);
    if (this.allowedProjects.size === 0) {
      throw new Error(`Google Cloud Run compute provider is disabled until ${gcpAllowedProjectsEnv} is configured`);
    }
    if (!this.allowedProjects.has('*') && !this.allowedProjects.has(settings.project)) {
      throw new Error(`Google Cloud Run project ${settings.project} is not allowed by ${gcpAllowedProjectsEnv}`);
    }
    const accounts = [...(settings.serviceAccount ? [settings.serviceAccount] : []), ...settings.delegates];
    for (const account of accounts) {
      if (this.allowedServiceAccounts.has('*') ||
        this.allowedServiceAccounts.has(serviceAccountPrincipal(account).toLowerCase())) continue;
      throw new Error(`Google Cloud Run service account ${serviceAccountPrincipal(account)} is not allowed by ${gcpAllowedServiceAccountsEnv}`);
    }
    return settings;
  }

  private client(settings: CloudRunConfiguration): Promise<WorkerComputeClientLease<WorkerPoolsClient>> {
    const key = JSON.stringify([settings.project, settings.serviceAccount ?? '', settings.delegates]);
    return this.clients.acquire(key, () => this.createClient(settings));
  }

  private async createClient(settings: CloudRunConfiguration): Promise<WorkerPoolsClient> {
    const { WorkerPoolsClient } = await loadCloudRunSdk();
    if (!settings.serviceAccount) return new WorkerPoolsClient({ projectId: settings.project });
    const { GoogleAuth, Impersonated } = await loadGoogleAuth();
    const sourceClient = await new GoogleAuth({ scopes: [cloudPlatformScope] }).getClient();
    const authClient = new Impersonated({
      sourceClient,
      targetPrincipal: serviceAccountPrincipal(settings.serviceAccount),
      targetScopes: [cloudPlatformScope],
      delegates: settings.delegates.map(serviceAccountResource),
    });
    return new WorkerPoolsClient({ projectId: settings.project, authClient });
  }
}
