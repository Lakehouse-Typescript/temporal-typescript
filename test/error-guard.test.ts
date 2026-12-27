import assert from 'node:assert/strict';
import { test } from 'node:test';
import {
  RpcError, isRpcError,
} from '../src/error-catalog.js';

test('isRpcError matches the public class and code', () => {
  const error: unknown = new RpcError(14, 'Unavailable');
  assert.ok(isRpcError(error));
  assert.ok(isRpcError(error, 14));
  assert.ok(isRpcError(error, -1, 14));
  assert.equal(isRpcError(error, -1), false);
  assert.equal(isRpcError({ code: 14 }), false);
  assert.equal(isRpcError(null), false);
});
