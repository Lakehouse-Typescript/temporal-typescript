import assert from 'node:assert/strict';
import test from 'node:test';
import { assertSqliteRuntimeSupported } from '../src/persistence/sqlite-runtime.js';

test('SQLite accepts Node-API 10 and later', () => {
  assert.doesNotThrow(() => assertSqliteRuntimeSupported({ node: '22.14.0', napi: '10' }));
  assert.doesNotThrow(() => assertSqliteRuntimeSupported({ node: '26.0.0', napi: '11' }));
  assert.doesNotThrow(() => assertSqliteRuntimeSupported());
});

test('SQLite reports unsupported or unknown Node-API versions before opening the binding', () => {
  for (const napi of ['9', '', '10x', undefined]) {
    assert.throws(
      () => assertSqliteRuntimeSupported({ node: '22.0.0', napi }),
      /Node\.js 22\.0\.0 provides Node-API .*SQLite requires Node\.js 22\.14/,
    );
  }
});
