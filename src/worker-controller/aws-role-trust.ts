import { loadStsSdk } from './cloud-sdks.js';

/**
 * Uses the server-assigned namespace ID as the AWS ExternalId. The optional config value is retained
 * for upgrades from older deployments and must match the server-assigned value when present.
 */
export function roleExternalIdForNamespace(namespaceId: string, configuredExternalId: unknown): string {
  if (!namespaceId || namespaceId.trim() !== namespaceId) {
    throw new Error('AWS role assumption requires a valid server-assigned namespace ID');
  }
  if (configuredExternalId === undefined || configuredExternalId === null) {
    return namespaceId;
  }
  if (typeof configuredExternalId !== 'string') {
    throw new Error('AWS "role_external_id" must match the server-assigned namespace ID');
  }
  const configuredValue = configuredExternalId.trim();
  if (configuredValue && configuredValue !== namespaceId) {
    throw new Error('AWS "role_external_id" must match the server-assigned namespace ID');
  }
  return namespaceId;
}

function isAccessDenied(error: unknown): boolean {
  if (!error || typeof error !== 'object') return false;
  const value = error as { name?: unknown; Code?: unknown; code?: unknown };
  return [value.name, value.Code, value.code].some(code => typeof code === 'string' &&
    /access.?denied|unauthorized/i.test(code));
}

/**
 * Confirms that an IAM role's trust policy requires an external ID (confused-deputy protection) by
 * attempting to assume it without one: the attempt must be denied.
 */
export async function verifyRoleRequiresExternalId(region: string, role: string): Promise<void> {
  const { AssumeRoleCommand, STSClient } = await loadStsSdk();
  const client = new STSClient({ region });
  try {
    await client.send(new AssumeRoleCommand({
      RoleArn: role,
      RoleSessionName: 'temporal-worker-controller',
    }));
  } catch (error) {
    if (isAccessDenied(error)) return;
    throw new Error(`Unable to verify external ID enforcement for IAM role ${role}`, { cause: error });
  } finally {
    client.destroy();
  }
  throw new Error(`IAM role ${role} does not require an external ID; add an aws:ExternalId trust condition`);
}
