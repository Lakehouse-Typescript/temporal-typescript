import { AsyncLocalStorage } from 'node:async_hooks';
import type { ClientRequest } from 'node:http';
import { Agent } from 'node:https';
import type { BedrockAgentCoreClient } from '@aws-sdk/client-bedrock-agentcore';
import type { BedrockAgentCoreControlClient } from '@aws-sdk/client-bedrock-agentcore-control';
import {
  awsClientOptions, loadAgentCoreControlSdk, loadAgentCoreSdk, loadSmithyHttpHandler, loadStsSdk,
} from './cloud-sdks.js';
import { roleExternalIdForNamespace } from './aws-role-trust.js';
import type { WorkerComputeConfig, WorkerComputeProvider, WorkerControllerRequestContext } from './providers.js';
import { WorkerComputeClientCache, type WorkerComputeClientLease } from './worker-compute-client-cache.js';

interface AgentCoreConfiguration {
  endpointArn: string;
  runtimeId: string;
  endpointName: string;
  accountId: string;
  region: string;
  role?: string;
  roleExternalId?: string;
}

interface RequestAttempt {
  requestSent: boolean;
  attempt: number;
}

type TrackingHttpsAgent = Agent & {
  addRequest(request: ClientRequest, options: unknown): void;
};

const activeRequestAttempt = new AsyncLocalStorage<RequestAttempt>();
const maxInvocationWaitMs = 5_000;

function stringValue(value: unknown): string {
  return typeof value === 'string' ? value.trim() : '';
}

function agentCoreConfiguration(
  config: WorkerComputeConfig,
  requireRoleAndExternalId: boolean,
  namespaceId: string,
): AgentCoreConfiguration {
  const endpointArn = stringValue(config.endpoint_arn);
  const role = stringValue(config.role);
  const configuredExternalId = stringValue(config.role_external_id);
  if (!endpointArn) throw new Error('AWS AgentCore compute provider requires "endpoint_arn"');
  if (requireRoleAndExternalId && !role) throw new Error('AWS AgentCore compute provider requires "role"');

  const arnParts = endpointArn.split(':');
  if (arnParts.length < 6 || arnParts[0] !== 'arn' || arnParts[2] !== 'bedrock-agentcore' ||
    !/^[a-z0-9-]+$/.test(arnParts[3] ?? '') || !/^\d{12}$/.test(arnParts[4] ?? '')) {
    throw new Error('AWS AgentCore compute provider requires a valid Runtime Endpoint ARN');
  }
  const resourceParts = arnParts.slice(5).join(':').split('/');
  if (resourceParts.length !== 4 || resourceParts[0] !== 'runtime' || resourceParts[2] !== 'runtime-endpoint' ||
    !resourceParts[1] || !resourceParts[3]) {
    throw new Error('AWS AgentCore Runtime Endpoint ARN must identify runtime/<id>/runtime-endpoint/<name>');
  }
  if (role && !/^arn:[^:]+:iam::\d{12}:role\/.+$/.test(role)) {
    throw new Error('AWS AgentCore compute provider requires a valid IAM role ARN');
  }
  if (configuredExternalId && !role) throw new Error('AWS AgentCore "role_external_id" requires "role"');
  const roleExternalId = role ? roleExternalIdForNamespace(namespaceId, config.role_external_id) : undefined;

  return {
    endpointArn,
    runtimeId: resourceParts[1],
    endpointName: resourceParts[3],
    accountId: arnParts[4]!,
    region: arnParts[3]!,
    ...(role ? { role } : {}),
    ...(roleExternalId ? { roleExternalId } : {}),
  };
}

function trackingAgent(): Agent {
  const agent = new Agent({ keepAlive: true }) as TrackingHttpsAgent;
  const addRequest = agent.addRequest.bind(agent);
  agent.addRequest = (request, options) => {
    const attempt = activeRequestAttempt.getStore();
    if (attempt) {
      attempt.requestSent = false;
      const currentAttempt = ++attempt.attempt;
      request.once('finish', () => {
        if (attempt.attempt === currentAttempt) attempt.requestSent = true;
      });
    }
    addRequest(request, options);
  };
  return agent;
}

function isAccessDenied(error: unknown): boolean {
  if (error === null || typeof error !== 'object') return false;
  const awsError = error as { name?: unknown; Code?: unknown; code?: unknown };
  return [awsError.name, awsError.Code, awsError.code].some(code => code === 'AccessDenied' || code === 'AccessDeniedException');
}

function isAbortError(error: unknown): boolean {
  return error instanceof Error && (error.name === 'AbortError' || error.name === 'TimeoutError');
}

async function closeResponseBody(response: unknown): Promise<void> {
  if (response === null || typeof response !== 'object') return;
  const body = response as { destroy?: () => void; cancel?: () => Promise<void> };
  if (typeof body.destroy === 'function') {
    body.destroy();
  } else if (typeof body.cancel === 'function') {
    try {
      await body.cancel();
    } catch {
      return;
    }
  }
}

export class AwsAgentCoreWorkerComputeProvider implements WorkerComputeProvider {
  readonly type = 'aws-agentcore';
  readonly launchStrategy = 'invocation';
  private readonly dataClients = new WorkerComputeClientCache<BedrockAgentCoreClient>(client => client.destroy());
  private readonly controlClients = new WorkerComputeClientCache<BedrockAgentCoreControlClient>(client => client.destroy());

  constructor(private readonly requireRoleAndExternalId: () => boolean = () => true) {}

  async close(): Promise<void> {
    await Promise.all([this.dataClients.close(), this.controlClients.close()]);
  }

  async validateConfig(config: WorkerComputeConfig, context: WorkerControllerRequestContext): Promise<void> {
    const settings = agentCoreConfiguration(config, this.requireRoleAndExternalId(), context.namespaceId);
    const { GetAgentRuntimeEndpointCommand } = await loadAgentCoreControlSdk();
    const lease = await this.controlClient(settings);
    try {
      await lease.client.send(new GetAgentRuntimeEndpointCommand({
        agentRuntimeId: settings.runtimeId,
        endpointName: settings.endpointName,
      }));
    } finally {
      lease.release();
    }
    if (settings.role && settings.roleExternalId) await this.validateExternalIdEnforcement(settings);
  }

  async invokeWorker(config: WorkerComputeConfig, context: WorkerControllerRequestContext): Promise<void> {
    const settings = agentCoreConfiguration(config, this.requireRoleAndExternalId(), context.namespaceId);
    const requestAttempt: RequestAttempt = { requestSent: false, attempt: 0 };
    const { InvokeAgentRuntimeCommand } = await loadAgentCoreSdk();
    const lease = await this.dataClient(settings);
    try {
      const timeout = AbortSignal.timeout(maxInvocationWaitMs);
      let response;
      try {
        response = await activeRequestAttempt.run(requestAttempt, () => lease.client.send(
          new InvokeAgentRuntimeCommand({
            agentRuntimeArn: settings.runtimeId,
            accountId: settings.accountId,
            qualifier: settings.endpointName,
            contentType: 'application/json',
            payload: Buffer.from(JSON.stringify({ deploymentName: context.deploymentName, buildId: context.buildId })),
          }),
          { abortSignal: timeout },
        ));
      } catch (error) {
        if (timeout.aborted && requestAttempt.requestSent && isAbortError(error)) return;
        throw new Error('Failed to invoke AWS AgentCore runtime', { cause: error });
      }

      await closeResponseBody(response.response);
      if (response.statusCode !== undefined && (response.statusCode < 200 || response.statusCode >= 300)) {
        throw new Error(`AWS AgentCore runtime invocation returned status ${response.statusCode}`);
      }
    } finally {
      lease.release();
    }
  }

  private controlClient(settings: AgentCoreConfiguration): Promise<WorkerComputeClientLease<BedrockAgentCoreControlClient>> {
    const key = clientKey(settings);
    return this.controlClients.acquire(key, async () => {
      const [{ BedrockAgentCoreControlClient }, options] = await Promise.all([
        loadAgentCoreControlSdk(), awsClientOptions(settings),
      ]);
      return new BedrockAgentCoreControlClient(options);
    });
  }

  private dataClient(settings: AgentCoreConfiguration): Promise<WorkerComputeClientLease<BedrockAgentCoreClient>> {
    const key = clientKey(settings);
    return this.dataClients.acquire(key, async () => {
      const [{ BedrockAgentCoreClient }, { NodeHttpHandler }, options] = await Promise.all([
        loadAgentCoreSdk(), loadSmithyHttpHandler(), awsClientOptions(settings),
      ]);
      return new BedrockAgentCoreClient({
        ...options,
        requestHandler: new NodeHttpHandler({ httpsAgent: trackingAgent() }),
      });
    });
  }

  private async validateExternalIdEnforcement(settings: AgentCoreConfiguration): Promise<void> {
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
    throw new Error(`IAM role ${settings.role} does not require the configured external ID; add an aws:ExternalId trust condition`);
  }
}

function clientKey(settings: AgentCoreConfiguration): string {
  return `${settings.region}\u0000${settings.role ?? ''}\u0000${settings.roleExternalId ?? ''}`;
}

