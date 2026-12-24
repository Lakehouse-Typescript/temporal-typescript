/**
 * A configuration error at startup (src/server/startup-errors.ts) stops the server with one line naming the setting,
 * not an uncaught exception's stack trace, whether it is thrown while parsing the configuration or while a module
 * reads its setting as it loads. So does a settings file or database the server cannot open. Other startup errors keep
 * their stack.
 */
import assert from 'node:assert/strict';
import { spawn, spawnSync } from 'node:child_process';
import { writeFileSync } from 'node:fs';
import { createServer, type AddressInfo, type Socket } from 'node:net';
import { join } from 'node:path';
import { fileURLToPath } from 'node:url';
import { test } from 'node:test';
import { EnvironmentConfigError } from '../src/config/env.js';
import { isConfigurationError, startupFailureReport } from '../src/server/startup-errors.js';
import { temporaryDataDirectory } from './support/server-process.js';

const projectRoot = fileURLToPath(new URL('..', import.meta.url));

function startServer(environment: Record<string, string>) {
  return spawnSync(process.execPath, ['--import', 'tsx', 'src/server.ts'], {
    cwd: projectRoot,
    env: { PATH: process.env.PATH ?? '', HOME: process.env.HOME ?? '', ...environment },
    encoding: 'utf8',
    timeout: 60_000,
  });
}

test('configuration errors are recognised by their class or by naming a TEMPORAL_ variable', () => {
  assert.equal(isConfigurationError(new EnvironmentConfigError('X', 'X is wrong')), true);
  assert.equal(isConfigurationError(new Error('TEMPORAL_CLUSTER_NAME must not be empty')), true);
  assert.equal(isConfigurationError(new Error('A non-loopback TEMPORAL_ADDRESS requires TEMPORAL_AUTH_JWKS_URL')), true);
  assert.equal(isConfigurationError(new TypeError('Cannot read properties of undefined')), false);
  assert.equal(isConfigurationError('TEMPORAL_X as a string'), false);
  assert.equal(startupFailureReport(new Error('TEMPORAL_X must be positive')), 'Invalid configuration: TEMPORAL_X must be positive');
  assert.match(startupFailureReport(new TypeError('boom')), /TypeError: boom\n\s+at /, 'other errors keep their stack');
});

test('an invalid setting stops the server with one line and exit code 1', () => {
  for (const [environment, message] of [
    // Read by parseServerConfig.
    [{ TEMPORAL_CLUSTER_NAME: ' ' }, 'TEMPORAL_CLUSTER_NAME must not be empty'],
    // Read by src/transport/grpc.ts while it loads, before any code in src/server.ts runs.
    [{ TEMPORAL_REPLICATION_MAX_REQUEST_BYTES: 'abc' }, 'TEMPORAL_REPLICATION_MAX_REQUEST_BYTES must be a byte count'],
  ] as const) {
    const result = startServer(environment);
    assert.equal(result.status, 1, result.stderr);
    const lines = `${result.stdout}${result.stderr}`.trim().split('\n');
    assert.equal(lines.length, 1, `one line, no stack trace:\n${lines.join('\n')}`);
    assert.ok(lines[0]!.startsWith(`Invalid configuration: ${message}`), lines[0]);
  }
});

/** Settings that keep a server's data in `directory` and that no other server on this machine shares. */
function isolatedEnvironment(directory: string): Record<string, string> {
  return {
    TEMPORAL_DATABASE: join(directory, 'temporal.sqlite'),
    TEMPORAL_MATCHING_DATABASE: join(directory, 'matching.sqlite'),
    TEMPORAL_VERSION_CHECK_DISABLED: 'true',
  };
}

test('a settings file the server cannot use stops it with one line naming the setting and the file', () => {
  const data = temporaryDataDirectory();
  const file = (name: string, contents: string): string => {
    const path = join(data.path, name);
    writeFileSync(path, contents);
    return path;
  };
  const missing = join(data.path, 'missing');
  try {
    for (const [environment, message] of [
      [{ TEMPORAL_GRPC_TLS_CERT_FILE: missing, TEMPORAL_GRPC_TLS_KEY_FILE: missing },
        `TEMPORAL_GRPC_TLS_CERT_FILE cannot be read: ENOENT: no such file or directory, open '${missing}'`],
      [{ TEMPORAL_GRPC_TLS_CERT_FILE: file('text.pem', 'not a certificate'), TEMPORAL_GRPC_TLS_KEY_FILE: missing },
        `TEMPORAL_GRPC_TLS_CERT_FILE is not a PEM file: ${join(data.path, 'text.pem')}`],
      [{ TEMPORAL_HTTP_TLS_CERT_FILE: missing, TEMPORAL_HTTP_TLS_KEY_FILE: missing },
        `TEMPORAL_HTTP_TLS_CERT_FILE cannot be read: ENOENT: no such file or directory, open '${missing}'`],
      [{ TEMPORAL_DYNAMIC_CONFIG_FILE_PATH: missing },
        `TEMPORAL_DYNAMIC_CONFIG_FILE_PATH cannot be loaded from ${missing}: ENOENT: no such file or directory, open '${missing}'`],
      [{ TEMPORAL_DYNAMIC_CONFIG_FILE_PATH: file('bad.yaml', 'frontend.rps: [1\n') },
        `TEMPORAL_DYNAMIC_CONFIG_FILE_PATH cannot be loaded from ${join(data.path, 'bad.yaml')}: ` +
          'Temporal dynamic configuration must contain valid YAML: '],
      [{ TEMPORAL_NEXUS_RETRY_POLICY_FILE: missing }, `TEMPORAL_NEXUS_RETRY_POLICY_FILE cannot be loaded from ${missing}: ENOENT`],
      [{ TEMPORAL_DATABASE_URL: 'mongodb://user:secret@127.0.0.1/temporal' },
        'TEMPORAL_DATABASE_URL must be a PostgreSQL or MySQL connection string, not mongodb://'],
    ] as const) {
      const result = startServer({ ...isolatedEnvironment(data.path), ...environment });
      const output = `${result.stdout}${result.stderr}`.trim();
      assert.equal(result.status, 1, output);
      assert.equal(output.split('\n').length, 1, `one line, no stack trace:\n${output}`);
      assert.ok(output.startsWith(`Invalid configuration: ${message}`), output);
      assert.ok(!output.includes('secret'), output);
    }
  } finally {
    data.remove();
  }
});

test('a database the server cannot open stops it with one line naming the database, without its password', () => {
  const data = temporaryDataDirectory();
  const directory = join(data.path, 'missing-directory');
  const cassandra = { TEMPORAL_CASSANDRA_PORT: '9', TEMPORAL_CASSANDRA_USERNAME: 'user', TEMPORAL_CASSANDRA_PASSWORD: 'secret' };
  try {
    for (const [environment, message] of [
      [{ TEMPORAL_DATABASE_URL: 'mysql://user:secret@127.0.0.1:9/temporal' },
        'Temporal TypeScript could not connect to the MySQL History database at 127.0.0.1:9: connect ECONNREFUSED 127.0.0.1:9'],
      [{ TEMPORAL_DATABASE: join(directory, 'temporal.sqlite') },
        `Temporal TypeScript could not open the SQLite History database ${join(directory, 'temporal.sqlite')}: ` +
          'Cannot open database because the directory does not exist'],
      [{ TEMPORAL_DATABASE_URL: 'postgres://user:secret@127.0.0.1:9/temporal' },
        'Temporal TypeScript could not connect to the PostgreSQL History database at 127.0.0.1:9: connect ECONNREFUSED 127.0.0.1:9'],
      [{ TEMPORAL_MATCHING_DATABASE_URL: 'postgres://user:secret@127.0.0.1:9/temporal' },
        'Temporal TypeScript could not connect to the PostgreSQL Matching database at 127.0.0.1:9: connect ECONNREFUSED 127.0.0.1:9'],
      [{ ...cassandra, TEMPORAL_PERSISTENCE_DRIVER: 'cassandra' },
        'Temporal TypeScript could not connect to the Cassandra History database at 127.0.0.1:9: connect ECONNREFUSED 127.0.0.1:9'],
      [{ ...cassandra, TEMPORAL_MATCHING_PERSISTENCE_DRIVER: 'cassandra' },
        'Temporal TypeScript could not connect to the Cassandra Matching database at 127.0.0.1:9: connect ECONNREFUSED 127.0.0.1:9'],
    ] as const) {
      const result = startServer({ ...isolatedEnvironment(data.path), ...environment });
      const output = `${result.stdout}${result.stderr}`.trim();
      assert.equal(result.status, 1, output);
      assert.equal(output, message);
    }
  } finally {
    data.remove();
  }
});

test('SIGTERM stops a server that is still waiting for its database', { timeout: 60_000 }, async () => {
  const sockets = new Set<Socket>();
  let connected = (): void => undefined;
  const firstConnection = new Promise<void>(resolve => { connected = resolve; });
  const silentDatabase = createServer(socket => {
    sockets.add(socket);
    socket.on('error', () => undefined);
    connected();
  });
  await new Promise<void>(resolve => silentDatabase.listen(0, '127.0.0.1', resolve));
  const { port } = silentDatabase.address() as AddressInfo;
  const child = spawn(process.execPath, ['--import', 'tsx', 'src/server.ts'], {
    cwd: projectRoot,
    env: {
      PATH: process.env.PATH ?? '', HOME: process.env.HOME ?? '',
      TEMPORAL_DATABASE_URL: `postgres://user:secret@127.0.0.1:${port}/temporal`,
    },
    stdio: ['ignore', 'pipe', 'pipe'],
  });
  let output = '';
  child.stdout.on('data', (chunk: Buffer) => { output += String(chunk); });
  child.stderr.on('data', (chunk: Buffer) => { output += String(chunk); });
  const exited = new Promise<number | NodeJS.Signals | null>(resolve => child.once('close', (code, signal) => resolve(code ?? signal)));
  const forced = setTimeout(() => child.kill('SIGKILL'), 45_000);
  try {
    await Promise.race([firstConnection, exited]);
    const signalledAt = performance.now();
    child.kill('SIGTERM');
    assert.equal(await exited, 1, output);
    assert.ok(performance.now() - signalledAt < 20_000);
    assert.equal(output.trim(), 'Temporal TypeScript was told to stop before it finished starting');
  } finally {
    clearTimeout(forced);
    child.kill('SIGKILL');
    for (const socket of sockets) socket.destroy();
    await new Promise<void>(resolve => silentDatabase.close(() => resolve()));
  }
});
