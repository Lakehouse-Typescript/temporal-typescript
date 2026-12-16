import assert from 'node:assert/strict';
import { execFile } from 'node:child_process';
import { fileURLToPath } from 'node:url';
import { promisify } from 'node:util';
import { test } from 'node:test';
import { launchServer, temporaryDataDirectory, workflowClient } from './support/server-process.js';

// These tests run the server as `npm install --omit=optional` leaves it: every cloud SDK (AWS, Google Cloud, Smithy,
// google-auth-library) and cassandra-driver fail to resolve. The server must start and serve; only a feature that
// needs a missing package fails.
const blocker = fileURLToPath(new URL('./support/block-cloud-sdks.mjs', import.meta.url));
const repositoryRoot = fileURLToPath(new URL('../', import.meta.url));

test('the server starts and serves workflows without any cloud SDK or cassandra-driver installed', { timeout: 120_000 }, async () => {
  const data = temporaryDataDirectory();
  const server = await launchServer({ environment: {}, dataDirectory: data.path, preloadModules: [blocker] });
  const client = workflowClient(server.frontendAddress);
  try {
    await client.call('registerNamespace', { namespace: 'no-cloud', workflowExecutionRetentionPeriod: { seconds: 86_400 } });
    const started = await client.call('startWorkflowExecution', {
      namespace: 'no-cloud', workflowId: 'no-cloud-workflow', workflowType: { name: 'w' },
      taskQueue: { name: 'no-cloud-queue' }, requestId: 'no-cloud-start',
    }) as { runId?: string };
    assert.ok(started.runId);
  } finally {
    client.close();
    const code = await server.stop();
    data.remove();
    assert.equal(code, 0, server.output());
  }
});

test('a worker compute provider without its SDK fails with an error naming the package to install', { timeout: 60_000 }, async () => {
  const probe = `
    const { AwsLambdaWorkerComputeProvider } = await import('./src/worker-controller/aws-lambda-provider.ts');
    const { GcpCloudRunWorkerComputeProvider } = await import('./src/worker-controller/gcp-cloud-run-provider.ts');
    const results = [];
    const lambda = new AwsLambdaWorkerComputeProvider(() => false);
    await lambda.validateConfig({ arn: 'arn:aws:lambda:us-east-1:123456789012:function:worker' }, { namespaceId: 'namespace' })
      .then(() => results.push('resolved'), error => results.push(error.name + ': ' + error.message));
    const cloudRun = new GcpCloudRunWorkerComputeProvider({ allowedProjects: ['p'], allowedServiceAccounts: [] });
    await cloudRun.validateConfig({ project: 'p', region: 'us-central1', worker_pool: 'pool' })
      .then(() => results.push('resolved'), error => results.push(error.name + ': ' + error.message));
    console.log(JSON.stringify(results));
  `;
  const { stdout } = await promisify(execFile)(process.execPath,
    ['--import', 'tsx', '--import', blocker, '--input-type=module', '-e', probe], { cwd: repositoryRoot });
  const results = JSON.parse(stdout.trim().split('\n').at(-1)!) as string[];
  assert.deepEqual(results, [
    'MissingOptionalPackageError: The aws-lambda worker compute provider needs the optional package @aws-sdk/client-lambda, ' +
      'which is not installed; run npm install @aws-sdk/client-lambda',
    'MissingOptionalPackageError: The gcp-cloud-run worker compute provider needs the optional package @google-cloud/run, ' +
      'which is not installed; run npm install @google-cloud/run',
  ]);
});

test('Cassandra persistence without cassandra-driver fails with an error naming the package to install', { timeout: 60_000 }, async () => {
  const probe = `
    const { loadCassandraPersistence } = await import('./src/server/persistence.ts');
    await loadCassandraPersistence().then(() => console.log('resolved'), error => console.log(error.name + ': ' + error.message));
  `;
  const { stdout } = await promisify(execFile)(process.execPath,
    ['--import', 'tsx', '--import', blocker, '--input-type=module', '-e', probe], { cwd: repositoryRoot });
  assert.equal(stdout.trim().split('\n').at(-1),
    'MissingOptionalPackageError: Cassandra persistence needs the optional package cassandra-driver, ' +
      'which is not installed; run npm install cassandra-driver');
});
