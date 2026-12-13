import { importOptionalPackage } from '../optional-package.js';

/**
 * Cloud SDKs used by the worker compute providers. They are optional packages, loaded the first time a provider
 * needs one, so a server that never targets AWS or Google Cloud neither loads nor needs them. A successful load is
 * cached; a failed one is retried on the next call (for example after the package is installed).
 */
function cachedLoader<T>(load: () => Promise<T>): () => Promise<T> {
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

export const loadLambdaSdk = cachedLoader(() =>
  importOptionalPackage(() => import('@aws-sdk/client-lambda'), '@aws-sdk/client-lambda', 'The aws-lambda worker compute provider'));
export const loadEcsSdk = cachedLoader(() =>
  importOptionalPackage(() => import('@aws-sdk/client-ecs'), '@aws-sdk/client-ecs', 'The aws-ecs worker compute provider'));
export const loadAgentCoreSdk = cachedLoader(() =>
  importOptionalPackage(() => import('@aws-sdk/client-bedrock-agentcore'), '@aws-sdk/client-bedrock-agentcore',
    'The aws-agentcore worker compute provider'));
export const loadAgentCoreControlSdk = cachedLoader(() =>
  importOptionalPackage(() => import('@aws-sdk/client-bedrock-agentcore-control'), '@aws-sdk/client-bedrock-agentcore-control',
    'The aws-agentcore worker compute provider'));
export const loadSmithyHttpHandler = cachedLoader(() =>
  importOptionalPackage(() => import('@smithy/node-http-handler'), '@smithy/node-http-handler',
    'The aws-agentcore worker compute provider'));
export const loadStsSdk = cachedLoader(() =>
  importOptionalPackage(() => import('@aws-sdk/client-sts'), '@aws-sdk/client-sts', 'AWS IAM role verification'));
export const loadAwsCredentialProviders = cachedLoader(() =>
  importOptionalPackage(() => import('@aws-sdk/credential-providers'), '@aws-sdk/credential-providers',
    'AWS role assumption for worker compute providers'));
export const loadCloudRunSdk = cachedLoader(() =>
  importOptionalPackage(() => import('@google-cloud/run'), '@google-cloud/run', 'The gcp-cloud-run worker compute provider'));
export const loadGoogleAuth = cachedLoader(() =>
  importOptionalPackage(() => import('google-auth-library'), 'google-auth-library', 'The gcp-cloud-run worker compute provider'));

/** Options for an AWS SDK client: region, plus temporary credentials from `role` when one is configured. */
export async function awsClientOptions(settings: { region: string; role?: string; roleExternalId?: string }) {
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
