import type { LambdaClient } from '@aws-sdk/client-lambda';
import { awsClientOptions, loadLambdaSdk } from './cloud-sdks.js';
import { roleExternalIdForNamespace, verifyRoleRequiresExternalId } from './aws-role-trust.js';
import type { WorkerComputeConfig, WorkerComputeProvider, WorkerControllerRequestContext } from './providers.js';
import { WorkerComputeClientCache, type WorkerComputeClientLease } from './worker-compute-client-cache.js';

interface LambdaConfiguration {
  arn: string;
  role?: string;
  roleExternalId?: string;
  region: string;
}

function lambdaConfiguration(
  config: WorkerComputeConfig,
  requireRoleAndExternalId: boolean,
  namespaceId: string,
): LambdaConfiguration {
  const arn = stringValue(config.arn);
  const role = stringValue(config.role);
  const configuredExternalId = stringValue(config.role_external_id);
  if (!arn) throw new Error('AWS Lambda compute provider requires "arn"');
  if (requireRoleAndExternalId && !role) throw new Error('AWS Lambda compute provider requires "role"');

  const arnParts = arn.split(':');
  if (arnParts.length < 7 || arnParts[0] !== 'arn' || arnParts[2] !== 'lambda' ||
    !/^[a-z0-9-]+$/.test(arnParts[3] ?? '') || !/^\d{12}$/.test(arnParts[4] ?? '') ||
    arnParts[5] !== 'function' || !arnParts.slice(6).join(':').trim()) {
    throw new Error('AWS Lambda compute provider requires a valid Lambda Function ARN');
  }
  if (role && !/^arn:[^:]+:iam::\d{12}:role\/.+$/.test(role)) {
    throw new Error('AWS Lambda compute provider requires a valid IAM role ARN');
  }
  if (configuredExternalId && !role) throw new Error('AWS Lambda "role_external_id" requires "role"');
  const roleExternalId = role ? roleExternalIdForNamespace(namespaceId, config.role_external_id) : undefined;
  return {
    arn,
    ...(role ? { role } : {}),
    ...(roleExternalId ? { roleExternalId } : {}),
    region: arnParts[3]!,
  };
}

function stringValue(value: unknown): string {
  return typeof value === 'string' ? value.trim() : '';
}

export class AwsLambdaWorkerComputeProvider implements WorkerComputeProvider {
  readonly type = 'aws-lambda';
  readonly launchStrategy = 'invocation';
  private readonly clients = new WorkerComputeClientCache<LambdaClient>(client => client.destroy());

  constructor(private readonly requireRoleAndExternalId: () => boolean = () => true) {}

  close(): Promise<void> {
    return this.clients.close();
  }

  async validateConfig(config: WorkerComputeConfig, context: WorkerControllerRequestContext): Promise<void> {
    const settings = lambdaConfiguration(config, this.requireRoleAndExternalId(), context.namespaceId);
    const { GetFunctionCommand } = await loadLambdaSdk();
    const lease = await this.client(settings);
    try {
      await lease.client.send(new GetFunctionCommand({ FunctionName: settings.arn }));
    } finally {
      lease.release();
    }
    // Like ECS and AgentCore: an external ID only prevents confused-deputy access if the role demands it.
    if (settings.role && settings.roleExternalId) await verifyRoleRequiresExternalId(settings.region, settings.role);
  }

  async invokeWorker(config: WorkerComputeConfig, context: WorkerControllerRequestContext): Promise<void> {
    const settings = lambdaConfiguration(config, this.requireRoleAndExternalId(), context.namespaceId);
    const { InvokeCommand } = await loadLambdaSdk();
    const lease = await this.client(settings);
    try {
      await lease.client.send(new InvokeCommand({
        FunctionName: settings.arn,
        InvocationType: 'Event',
      }));
    } finally {
      lease.release();
    }
  }

  private client(settings: LambdaConfiguration): Promise<WorkerComputeClientLease<LambdaClient>> {
    const key = JSON.stringify([settings.region, settings.role ?? '', settings.roleExternalId ?? '']);
    return this.clients.acquire(key, async () => {
      const [{ LambdaClient }, options] = await Promise.all([loadLambdaSdk(), awsClientOptions({
        region: settings.region,
        ...(settings.role ? { role: settings.role } : {}),
        ...(settings.roleExternalId ? { roleExternalId: settings.roleExternalId } : {}),
      })]);
      return new LambdaClient(options);
    });
  }
}

