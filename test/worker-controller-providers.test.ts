import assert from 'node:assert/strict';
import { test } from 'node:test';
import { LambdaClient } from '@aws-sdk/client-lambda';
import { STSClient } from '@aws-sdk/client-sts';
import { AwsLambdaWorkerComputeProvider } from '../src/worker-controller/aws-lambda-provider.js';
import {
  GcpCloudRunWorkerComputeProvider,
  gcpAllowedProjectsEnv,
  gcpAllowedServiceAccountsEnv,
} from '../src/worker-controller/gcp-cloud-run-provider.js';
import type { WorkerControllerRequestContext } from '../src/worker-controller/providers.js';

const context: WorkerControllerRequestContext = {
  namespaceId: 'namespace', namespaceName: 'namespace', deploymentName: 'deployment', buildId: 'build', scalingGroup: 'main',
};
const lambdaConfig = {
  arn: 'arn:aws:lambda:us-east-1:123456789012:function:worker',
  role: 'arn:aws:iam::123456789012:role/worker-controller',
  role_external_id: context.namespaceId,
};

async function withPatchedSends<T>(
  sts: (command: { input: Record<string, unknown> }) => Promise<unknown>,
  operation: () => Promise<T>,
): Promise<{ result: T; assumeRoleInputs: Record<string, unknown>[] }> {
  const originalSts = STSClient.prototype.send;
  const originalLambda = LambdaClient.prototype.send;
  const assumeRoleInputs: Record<string, unknown>[] = [];
  STSClient.prototype.send = (async (command: { input: Record<string, unknown> }) => {
    assumeRoleInputs.push(command.input);
    return sts(command);
  }) as unknown as typeof STSClient.prototype.send;
  LambdaClient.prototype.send = (async () => ({})) as unknown as typeof LambdaClient.prototype.send;
  try {
    return { result: await operation(), assumeRoleInputs };
  } finally {
    STSClient.prototype.send = originalSts;
    LambdaClient.prototype.send = originalLambda;
  }
}

test('Lambda configuration is rejected when the role can be assumed without the external ID', async () => {
  const provider = new AwsLambdaWorkerComputeProvider();
  try {
    const { assumeRoleInputs } = await withPatchedSends(
      async () => ({ Credentials: {} }),
      () => assert.rejects(provider.validateConfig(lambdaConfig, context), /does not require an external ID/),
    );
    assert.equal(assumeRoleInputs.length, 1);
    assert.equal(assumeRoleInputs[0]!.ExternalId, undefined, 'the probe must not present the external ID');
  } finally {
    provider.close();
  }
});

test('Lambda configuration is accepted when the trust policy demands the external ID', async () => {
  const provider = new AwsLambdaWorkerComputeProvider();
  try {
    await withPatchedSends(
      async () => { throw Object.assign(new Error('not authorized'), { name: 'AccessDenied' }); },
      () => provider.validateConfig(lambdaConfig, context),
    );
  } finally {
    provider.close();
  }
});

test('Lambda configuration fails closed when external ID enforcement cannot be verified', async () => {
  const provider = new AwsLambdaWorkerComputeProvider();
  try {
    await withPatchedSends(
      async () => { throw Object.assign(new Error('throttled'), { name: 'Throttling' }); },
      () => assert.rejects(provider.validateConfig(lambdaConfig, context), /Unable to verify external ID enforcement/),
    );
  } finally {
    provider.close();
  }
});

test('Cloud Run is disabled until the operator configures a project allow-list', async () => {
  const saved = process.env[gcpAllowedProjectsEnv];
  delete process.env[gcpAllowedProjectsEnv];
  try {
    const provider = new GcpCloudRunWorkerComputeProvider();
    await assert.rejects(
      provider.validateConfig({ project: 'victim', region: 'us-central1', worker_pool: 'pool' }),
      new RegExp(`disabled until ${gcpAllowedProjectsEnv}`),
    );
    await assert.rejects(provider.getWorkerSetSize({ project: 'victim', region: 'us-central1', worker_pool: 'pool' }));
  } finally {
    if (saved === undefined) delete process.env[gcpAllowedProjectsEnv];
    else process.env[gcpAllowedProjectsEnv] = saved;
  }
});

test('Cloud Run rejects projects and service accounts outside the operator allow-lists', async () => {
  const savedProjects = process.env[gcpAllowedProjectsEnv];
  const savedAccounts = process.env[gcpAllowedServiceAccountsEnv];
  process.env[gcpAllowedProjectsEnv] = 'team-project, other-project';
  process.env[gcpAllowedServiceAccountsEnv] = 'scaler@team-project.iam.gserviceaccount.com';
  try {
    const provider = new GcpCloudRunWorkerComputeProvider();
    const base = { region: 'us-central1', worker_pool: 'pool' };
    await assert.rejects(provider.validateConfig({ ...base, project: 'victim' }), /project victim is not allowed/);
    await assert.rejects(provider.validateConfig({
      ...base, project: 'team-project', service_account: 'admin@victim.iam.gserviceaccount.com',
    }), /service account admin@victim\.iam\.gserviceaccount\.com is not allowed/);
    await assert.rejects(provider.validateConfig({
      ...base,
      project: 'team-project',
      service_account: 'scaler@team-project.iam.gserviceaccount.com',
      delegates: ['projects/-/serviceAccounts/admin@victim.iam.gserviceaccount.com'],
    }), /not allowed/);
    await assert.rejects(provider.updateWorkerSetSize({ ...base, project: 'victim' }, context, 1), /not allowed/);
  } finally {
    if (savedProjects === undefined) delete process.env[gcpAllowedProjectsEnv];
    else process.env[gcpAllowedProjectsEnv] = savedProjects;
    if (savedAccounts === undefined) delete process.env[gcpAllowedServiceAccountsEnv];
    else process.env[gcpAllowedServiceAccountsEnv] = savedAccounts;
  }
});

test('Cloud Run allow-lists can be supplied explicitly and accept allow-listed targets', async () => {
  const provider = new GcpCloudRunWorkerComputeProvider({
    allowedProjects: ['team-project'],
    allowedServiceAccounts: ['projects/team-project/serviceAccounts/Scaler@team-project.iam.gserviceaccount.com'],
  });
  const internals = provider as unknown as { configuration(config: Record<string, unknown>): { project: string } };
  assert.equal(internals.configuration({
    project: 'team-project', region: 'us-central1', worker_pool: 'pool',
    service_account: 'scaler@team-project.iam.gserviceaccount.com',
  }).project, 'team-project');
  const wildcard = new GcpCloudRunWorkerComputeProvider({ allowedProjects: ['*'], allowedServiceAccounts: [] });
  const wildcardInternals = wildcard as unknown as typeof internals;
  assert.equal(wildcardInternals.configuration({ project: 'any', region: 'r', worker_pool: 'p' }).project, 'any');
  assert.throws(() => wildcardInternals.configuration({
    project: 'any', region: 'r', worker_pool: 'p', service_account: 'sa@any.iam.gserviceaccount.com',
  }), /not allowed/);
});
