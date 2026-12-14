import type { ECSClient } from '@aws-sdk/client-ecs';
import { awsClientOptions, loadEcsSdk, loadStsSdk } from './cloud-sdks.js';
import { roleExternalIdForNamespace } from './aws-role-trust.js';
import type { WorkerComputeConfig, WorkerComputeProvider, WorkerControllerRequestContext } from './providers.js';
import { WorkerComputeClientCache, type WorkerComputeClientLease } from './worker-compute-client-cache.js';

interface EcsConfiguration {
  cluster: string;
  service: string;
  region: string;
  role?: string;
  roleExternalId?: string;
}

function stringValue(value: unknown): string {
  return typeof value === 'string' ? value.trim() : '';
}

function ecsConfiguration(
  config: WorkerComputeConfig,
  requireRoleAndExternalId: boolean,
  namespaceId: string,
): EcsConfiguration {
  const cluster = stringValue(config.cluster);
  const service = stringValue(config.service);
  const regionConfig = stringValue(config.region);
  const role = stringValue(config.role);
  const configuredExternalId = stringValue(config.role_external_id);
  if (!cluster) throw new Error('AWS ECS compute provider requires "cluster"');
  if (!service) throw new Error('AWS ECS compute provider requires "service"');
  if (requireRoleAndExternalId && !role) throw new Error('AWS ECS compute provider requires "role"');
  if (role && !/^arn:[^:]+:iam::\d{12}:role\/.+$/.test(role)) {
    throw new Error('AWS ECS compute provider requires a valid IAM role ARN');
  }
  if (configuredExternalId && !role) throw new Error('AWS ECS "role_external_id" requires "role"');
  const roleExternalId = role ? roleExternalIdForNamespace(namespaceId, config.role_external_id) : undefined;

  const clusterArn = /^arn:[^:]+:ecs:([a-z0-9-]+):\d{12}:cluster\/.+$/.exec(cluster);
  if (cluster.startsWith('arn:') && !clusterArn) throw new Error('AWS ECS "cluster" must be a valid cluster ARN');
  const region = clusterArn?.[1] ?? regionConfig;
  if (!region) throw new Error('AWS ECS compute provider requires "region" when cluster is not an ARN');
  if (regionConfig && clusterArn && regionConfig !== clusterArn[1]) {
    throw new Error('AWS ECS "region" must match the region in the cluster ARN');
  }

  return {
    cluster,
    service,
    region,
    ...(role ? { role } : {}),
    ...(roleExternalId ? { roleExternalId } : {}),
  };
}

function isAccessDenied(error: unknown): boolean {
  if (!error || typeof error !== 'object') return false;
  const value = error as { name?: unknown; Code?: unknown; code?: unknown };
  return [value.name, value.Code, value.code].some(code => typeof code === 'string' &&
    /access.?denied|unauthorized/i.test(code));
}

export class AwsEcsWorkerComputeProvider implements WorkerComputeProvider {
  readonly type = 'aws-ecs';
  readonly launchStrategy = 'worker-set';
  private readonly clients = new WorkerComputeClientCache<ECSClient>(client => client.destroy());

  constructor(private readonly requireRoleAndExternalId: () => boolean = () => true) {}

  close(): Promise<void> {
    return this.clients.close();
  }

  async validateConfig(config: WorkerComputeConfig, context: WorkerControllerRequestContext): Promise<void> {
    const settings = ecsConfiguration(config, this.requireRoleAndExternalId(), context.namespaceId);
    await this.describeService(settings);
    if (settings.role && settings.roleExternalId) await this.validateExternalIdEnforcement(settings);
  }

  async getWorkerSetSize(config: WorkerComputeConfig, context: WorkerControllerRequestContext): Promise<number> {
    const settings = ecsConfiguration(config, this.requireRoleAndExternalId(), context.namespaceId);
    const service = await this.describeService(settings);
    if (service.desiredCount === undefined || !Number.isSafeInteger(service.desiredCount) || service.desiredCount < 0 ||
      service.desiredCount > 2_147_483_647) {
      throw new Error(`AWS ECS service ${settings.service} returned an invalid desired count`);
    }
    return service.desiredCount;
  }

  async updateWorkerSetSize(config: WorkerComputeConfig, context: WorkerControllerRequestContext, size: number): Promise<void> {
    const settings = ecsConfiguration(config, this.requireRoleAndExternalId(), context.namespaceId);
    if (!Number.isSafeInteger(size) || size < 0 || size > 2_147_483_647) {
      throw new Error('AWS ECS worker set size must be a non-negative 32-bit integer');
    }
    const { UpdateServiceCommand } = await loadEcsSdk();
    const lease = await this.client(settings);
    try {
      await lease.client.send(new UpdateServiceCommand({
        cluster: settings.cluster,
        service: settings.service,
        desiredCount: size,
      }));
    } finally {
      lease.release();
    }
  }

  private async describeService(settings: EcsConfiguration) {
    const { DescribeServicesCommand } = await loadEcsSdk();
    const lease = await this.client(settings);
    let result;
    try {
      result = await lease.client.send(new DescribeServicesCommand({
        cluster: settings.cluster,
        services: [settings.service],
      }));
    } finally {
      lease.release();
    }
    const service = result.services?.[0];
    if (!service) {
      const reason = result.failures?.[0]?.reason;
      throw new Error(`AWS ECS service ${settings.service} was not found in cluster ${settings.cluster}${reason ? `: ${reason}` : ''}`);
    }
    if (service.status !== 'ACTIVE') throw new Error(`AWS ECS service ${settings.service} is not ACTIVE`);
    return service;
  }

  private client(settings: EcsConfiguration): Promise<WorkerComputeClientLease<ECSClient>> {
    const key = JSON.stringify([settings.region, settings.role ?? '', settings.roleExternalId ?? '']);
    return this.clients.acquire(key, async () => {
      const [{ ECSClient }, options] = await Promise.all([loadEcsSdk(), awsClientOptions(settings)]);
      return new ECSClient(options);
    });
  }

  private async validateExternalIdEnforcement(settings: EcsConfiguration): Promise<void> {
    const { AssumeRoleCommand, STSClient } = await loadStsSdk();
    const client = new STSClient({ region: settings.region });
    try {
      await client.send(new AssumeRoleCommand({
        RoleArn: settings.role,
        RoleSessionName: 'temporal-worker-controller',
      }));
    } catch (error) {
      if (isAccessDenied(error)) return;
      throw new Error(`Unable to verify external ID enforcement for IAM role ${settings.role}`, { cause: error });
    } finally {
      client.destroy();
    }
    throw new Error(`IAM role ${settings.role} does not require an external ID; add an aws:ExternalId trust condition`);
  }
}
