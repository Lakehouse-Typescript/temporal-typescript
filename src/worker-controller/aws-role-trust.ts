import { loadStsSdk } from './cloud-sdks.js';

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
