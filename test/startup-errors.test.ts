/**
 * A configuration error at startup (src/server/startup-errors.ts) stops the server with one line naming the setting,
 * not an uncaught exception's stack trace, whether it is thrown while parsing the configuration or while a module
 * reads its setting as it loads. Other startup errors keep their stack.
 */
import assert from 'node:assert/strict';
import { spawnSync } from 'node:child_process';
import { fileURLToPath } from 'node:url';
import { test } from 'node:test';
import { EnvironmentConfigError } from '../src/config/env.js';
import { isConfigurationError, startupFailureReport } from '../src/server/startup-errors.js';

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
