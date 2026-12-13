import assert from 'node:assert/strict';
import { test } from 'node:test';
import {
  envBoolean,
  envBytes,
  envDecimal,
  envDuration,
  envInteger,
  envList,
  envPort,
  envString,
  EnvironmentConfigError,
  parseByteSize,
  parseDurationMs,
} from '../src/config/env.js';
import { nexusRequestTimeoutMs, validateRuntimeSettings } from '../src/config/runtime-settings.js';

function throwsNaming(fn: () => unknown, variable: string): void {
  assert.throws(fn, (error: unknown) => {
    assert.ok(error instanceof EnvironmentConfigError);
    assert.equal(error.variable, variable);
    assert.match(error.message, new RegExp(variable));
    return true;
  });
}

test('envBoolean parses explicit values and rejects unknown ones', () => {
  assert.equal(envBoolean('FLAG', true, {}), true);
  assert.equal(envBoolean('FLAG', false, { FLAG: '   ' }), false);
  for (const value of ['true', 'TRUE', '1', 'yes', 'on']) assert.equal(envBoolean('FLAG', false, { FLAG: value }), true);
  for (const value of ['false', 'False', '0', 'no', 'off']) assert.equal(envBoolean('FLAG', true, { FLAG: value }), false);
  throwsNaming(() => envBoolean('TEMPORAL_VERSION_CHECK_DISABLED', false, { TEMPORAL_VERSION_CHECK_DISABLED: 'disable' }),
    'TEMPORAL_VERSION_CHECK_DISABLED');
});

test('a disabled flag set to false keeps the feature enabled', () => {
  // TEMPORAL_VERSION_CHECK_DISABLED=false used to disable the check because any non-empty string was truthy.
  assert.equal(!envBoolean('TEMPORAL_VERSION_CHECK_DISABLED', false, { TEMPORAL_VERSION_CHECK_DISABLED: 'false' }), true);
  assert.equal(!envBoolean('TEMPORAL_VERSION_CHECK_DISABLED', false, { TEMPORAL_VERSION_CHECK_DISABLED: '1' }), false);
});

test('envInteger enforces integer syntax and range', () => {
  assert.equal(envInteger('N', 7, {}, {}), 7);
  assert.equal(envInteger('N', 7, {}, { N: ' 42 ' }), 42);
  assert.equal(envInteger('N', 7, { min: -5 }, { N: '-5' }), -5);
  throwsNaming(() => envInteger('N', 7, {}, { N: '4.5' }), 'N');
  throwsNaming(() => envInteger('N', 7, {}, { N: '1e3' }), 'N');
  throwsNaming(() => envInteger('N', 7, {}, { N: 'abc' }), 'N');
  throwsNaming(() => envInteger('N', 7, {}, { N: '9007199254740993' }), 'N');
  throwsNaming(() => envInteger('N', 7, { min: 1 }, { N: '0' }), 'N');
  throwsNaming(() => envInteger('N', 7, { max: 10 }, { N: '11' }), 'N');
});

test('envPort rejects empty-looking, zero, and out-of-range ports instead of binding a random port', () => {
  assert.equal(envPort('TEMPORAL_HTTP_PORT', 7243, {}, {}), 7243);
  assert.equal(envPort('TEMPORAL_HTTP_PORT', 7243, {}, { TEMPORAL_HTTP_PORT: '' }), 7243);
  assert.equal(envPort('TEMPORAL_HTTP_PORT', 7243, {}, { TEMPORAL_HTTP_PORT: '8080' }), 8080);
  throwsNaming(() => envPort('TEMPORAL_HTTP_PORT', 7243, {}, { TEMPORAL_HTTP_PORT: '0' }), 'TEMPORAL_HTTP_PORT');
  throwsNaming(() => envPort('TEMPORAL_HTTP_PORT', 7243, {}, { TEMPORAL_HTTP_PORT: '65536' }), 'TEMPORAL_HTTP_PORT');
  throwsNaming(() => envPort('TEMPORAL_HTTP_PORT', 7243, {}, { TEMPORAL_HTTP_PORT: 'http' }), 'TEMPORAL_HTTP_PORT');
  assert.equal(envPort('P', 1, { allowZero: true }, { P: '0' }), 0);
});

test('envBytes accepts byte counts with binary units', () => {
  assert.equal(parseByteSize('1048576'), 1048576);
  assert.equal(parseByteSize('512KiB'), 512 * 1024);
  assert.equal(parseByteSize('64MiB'), 64 * 1024 * 1024);
  assert.equal(parseByteSize('1 GiB'), 1024 ** 3);
  assert.equal(parseByteSize('2m'), 2 * 1024 * 1024);
  assert.equal(parseByteSize('12XB'), undefined);
  assert.equal(parseByteSize('-1'), undefined);
  assert.equal(envBytes('B', 10, {}, { B: '1KiB' }), 1024);
  throwsNaming(() => envBytes('TEMPORAL_REPLICATION_MAX_REQUEST_BYTES', 10, {}, { TEMPORAL_REPLICATION_MAX_REQUEST_BYTES: 'lots' }),
    'TEMPORAL_REPLICATION_MAX_REQUEST_BYTES');
  throwsNaming(() => envBytes('B', 10, { max: 1024 ** 3 }, { B: '2GiB' }), 'B');
  throwsNaming(() => envBytes('B', 10, { min: 1 }, { B: '0' }), 'B');
});

test('envDuration accepts milliseconds or unit sequences', () => {
  assert.equal(parseDurationMs('1500'), 1500);
  assert.equal(parseDurationMs('500ms'), 500);
  assert.equal(parseDurationMs('30s'), 30_000);
  assert.equal(parseDurationMs('1m30s'), 90_000);
  assert.equal(parseDurationMs('2h'), 7_200_000);
  assert.equal(parseDurationMs('1.5s'), undefined);
  assert.equal(parseDurationMs('s'), undefined);
  assert.equal(envDuration('D', 5, {}, {}), 5);
  assert.equal(envDuration('D', 5, {}, { D: '45s' }), 45_000);
  throwsNaming(() => envDuration('TEMPORAL_SHUTDOWN_TIMEOUT', 5, {}, { TEMPORAL_SHUTDOWN_TIMEOUT: 'soon' }),
    'TEMPORAL_SHUTDOWN_TIMEOUT');
  throwsNaming(() => envDuration('D', 5, { min: 1000 }, { D: '10ms' }), 'D');
});

test('envString and envList trim values and treat blanks as unset', () => {
  assert.equal(envString('S', 'fallback', { S: '  ' }), 'fallback');
  assert.equal(envString('S', 'fallback', { S: ' value ' }), 'value');
  assert.equal(envString('S', undefined, {}), undefined);
  assert.deepEqual(envList('L', { L: ' a, ,b ,, c ' }), ['a', 'b', 'c']);
  assert.deepEqual(envList('L', {}), []);
});

test('envDecimal accepts decimal numbers in range and rejects other text', () => {
  assert.equal(envDecimal('BAND', 0, {}, {}), 0);
  assert.equal(envDecimal('BAND', 0, { min: 0 }, { BAND: '1.2' }), 1.2);
  assert.equal(envDecimal('BAND', 0, { min: 0 }, { BAND: ' 3 ' }), 3);
  assert.equal(envDecimal('BAND', 0, { min: 0 }, { BAND: '.5' }), 0.5);
  for (const value of ['1e3', '0x10', 'one', '1.2.3', 'Infinity']) {
    assert.throws(() => envDecimal('BAND', 0, {}, { BAND: value }), EnvironmentConfigError, value);
  }
  assert.throws(() => envDecimal('BAND', 0, { min: 0 }, { BAND: '-1' }), /BAND must be at least 0/);
});

test('settings read at request time reject malformed values at startup instead of falling back', () => {
  // Before, TEMPORAL_NEXUS_REQUEST_TIMEOUT_MS=30s read as NaN and every Nexus request silently used 10 seconds.
  assert.equal(nexusRequestTimeoutMs({}), 10_000);
  assert.equal(nexusRequestTimeoutMs({ TEMPORAL_NEXUS_REQUEST_TIMEOUT_MS: '30000' }), 30_000);
  for (const [name, value, message] of [
    ['TEMPORAL_NEXUS_REQUEST_TIMEOUT_MS', '30s', /TEMPORAL_NEXUS_REQUEST_TIMEOUT_MS must be an integer, got "30s"/],
    ['TEMPORAL_NEXUS_REQUEST_TIMEOUT_MS', '600000', /must be at most 300000/],
    ['TEMPORAL_NEXUS_MAX_RESPONSE_BYTES', '10MiB', /TEMPORAL_NEXUS_MAX_RESPONSE_BYTES must be an integer/],
    ['TEMPORAL_CALLBACK_REQUEST_TIMEOUT_MS', '0', /must be at least 1/],
    ['TEMPORAL_SESSION_WORKER_HEARTBEAT_TIMEOUT_MS', '2m', /must be an integer/],
    ['TEMPORAL_MATCHING_POLLER_SCALING_FAIRNESS_BAND', 'wide', /must be a decimal number/],
  ] as const) {
    assert.throws(() => validateRuntimeSettings({ [name]: value }), (error: unknown) => {
      assert.ok(error instanceof EnvironmentConfigError);
      assert.match(error.message, message);
      return true;
    }, `${name}=${value}`);
  }
  validateRuntimeSettings({ TEMPORAL_MATCHING_POLLER_SCALING_FAIRNESS_BAND: '1.2', TEMPORAL_CALLBACK_REQUEST_TIMEOUT_MS: '300000' });
});
