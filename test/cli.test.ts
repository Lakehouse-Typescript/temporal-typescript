import assert from 'node:assert/strict';
import { spawnSync } from 'node:child_process';
import { readFileSync } from 'node:fs';
import { fileURLToPath } from 'node:url';
import { test } from 'node:test';

const bin = fileURLToPath(new URL('../bin/temporal-typescript.js', import.meta.url));
const { version } = JSON.parse(readFileSync(new URL('../package.json', import.meta.url), 'utf8')) as {
  version: string;
};

function runCli(...args: string[]) {
  return spawnSync(process.execPath, [bin, ...args], {
    encoding: 'utf8',
    timeout: 5_000,
    env: { ...process.env, TEMPORAL_METRICS_PORT: 'invalid' },
  });
}

test('help and version exit without starting the service', () => {
  for (const flag of ['--help', '-h']) {
    const result = runCli(flag);
    assert.equal(result.status, 0, result.stderr);
    assert.match(result.stdout, /Usage/);
    assert.equal(result.stderr, '');
  }
  for (const flag of ['--version', '-v']) {
    const result = runCli(flag);
    assert.equal(result.status, 0, result.stderr);
    assert.equal(result.stdout, `${version}\n`);
  }
});

test('unknown arguments exit without starting the service', () => {
  const result = runCli('--unknown');
  assert.equal(result.status, 2);
  assert.match(result.stderr, /Unknown arguments/);
});
