import { importOptionalPackage } from '../optional-package.js';

// Keep declarations portable by naming each SDK module instead of expanding its exports.
type Loader<T> = () => Promise<T>;

/** Load an optional SDK on first use, share concurrent requests and retry after a failed attempt. */
function cachedLoader<T>(load: Loader<T>): Loader<T> {
  let loaded: Promise<T> | undefined;
  return () => {
    if (!loaded) {
      const attempt = load();
      loaded = attempt;
      attempt.catch(() => {
        if (loaded === attempt) loaded = undefined;
      });
    }
    return loaded;
  };
}

export const loadLambdaSdk: Loader<typeof import('@aws-sdk/client-lambda')> = cachedLoader(() =>
  importOptionalPackage(() => import('@aws-sdk/client-lambda'), '@aws-sdk/client-lambda', 'The aws-lambda worker compute provider'));
export const loadEcsSdk: Loader<typeof import('@aws-sdk/client-ecs')> = cachedLoader(() =>
  importOptionalPackage(() => import('@aws-sdk/client-ecs'), '@aws-sdk/client-ecs', 'The aws-ecs worker compute provider'));
export const loadAgentCoreSdk: Loader<typeof import('@aws-sdk/client-bedrock-agentcore')> = cachedLoader(() =>
  importOptionalPackage(() => import('@aws-sdk/client-bedrock-agentcore'), '@aws-sdk/client-bedrock-agentcore',
    'The aws-agentcore worker compute provider'));
export const loadAgentCoreControlSdk: Loader<typeof import('@aws-sdk/client-bedrock-agentcore-control')> = cachedLoader(() =>
  importOptionalPackage(() => import('@aws-sdk/client-bedrock-agentcore-control'), '@aws-sdk/client-bedrock-agentcore-control',
    'The aws-agentcore worker compute provider'));
export const loadSmithyHttpHandler: Loader<typeof import('@smithy/node-http-handler')> = cachedLoader(() =>
  importOptionalPackage(() => import('@smithy/node-http-handler'), '@smithy/node-http-handler',
    'The aws-agentcore worker compute provider'));
export const loadStsSdk: Loader<typeof import('@aws-sdk/client-sts')> = cachedLoader(() =>
  importOptionalPackage(() => import('@aws-sdk/client-sts'), '@aws-sdk/client-sts', 'AWS IAM role verification'));
export const loadAwsCredentialProviders: Loader<typeof import('@aws-sdk/credential-providers')> = cachedLoader(() =>
  importOptionalPackage(() => import('@aws-sdk/credential-providers'), '@aws-sdk/credential-providers',
    'AWS role assumption for worker compute providers'));
export const loadCloudRunSdk: Loader<typeof import('@google-cloud/run')> = cachedLoader(() =>
  importOptionalPackage(() => import('@google-cloud/run'), '@google-cloud/run', 'The gcp-cloud-run worker compute provider'));
export const loadGoogleAuth: Loader<typeof import('google-auth-library')> = cachedLoader(() =>
  importOptionalPackage(() => import('google-auth-library'), 'google-auth-library', 'The gcp-cloud-run worker compute provider'));

/** Include temporary credentials when a worker role is configured. */
export async function awsClientOptions(settings: { region: string; role?: string; roleExternalId?: string }): Promise<{
  region: string;
  credentials?: ReturnType<typeof import('@aws-sdk/credential-providers').fromTemporaryCredentials>;
}> {
  if (!settings.role) return { region: settings.region };
  const { fromTemporaryCredentials } = await loadAwsCredentialProviders();
  return {
    region: settings.region,
    credentials: fromTemporaryCredentials({
      params: {
        RoleArn: settings.role,
        RoleSessionName: 'temporal-worker-controller',
        ...(settings.roleExternalId ? { ExternalId: settings.roleExternalId } : {}),
      },
      clientConfig: { region: settings.region },
    }),
  };
}
