import assert from 'node:assert/strict';
import { test } from 'node:test';
import {
  deletedNamespaceNameCandidates, isDeletedNamespaceName, isDeletedNamespaceRename,
} from '../src/persistence/deleted-namespace-name.js';

const id = '3f2a91c4-0b7e-4d2a-9c11-5e6f7a8b9c0d';

test('deleted names use five characters of the ID first, then one more per collision', () => {
  const candidates = [...deletedNamespaceNameCandidates(id, 'orders')];
  assert.deepEqual(candidates.slice(0, 3), ['orders-deleted-3f2a9', 'orders-deleted-3f2a91', 'orders-deleted-3f2a91c']);
  assert.equal(candidates.at(-1), `orders-deleted-${id.slice(0, -1)}`);
});

test('replication accepts the deleted-name rename in the current and the legacy form, and no other rename', () => {
  assert.equal(isDeletedNamespaceRename(id, 'orders', 'orders-deleted-3f2a9'), true);
  assert.equal(isDeletedNamespaceRename(id, 'orders', 'orders-deleted-3f2a91c4'), true);
  assert.equal(isDeletedNamespaceRename(id, 'orders', '__deleted__0e5c1b9a-7d1f-4a43-8f0e-1c2d3e4f5a6b'), true);
  // A different namespace's suffix, a shorter-than-five prefix, or a plain rename is a real name conflict.
  assert.equal(isDeletedNamespaceRename(id, 'orders', 'orders-deleted-aaaaa'), false);
  assert.equal(isDeletedNamespaceRename(id, 'orders', 'orders-deleted-3f2a'), false);
  assert.equal(isDeletedNamespaceRename(id, 'orders', 'billing-deleted-3f2a9'), false);
  assert.equal(isDeletedNamespaceRename(id, 'orders', 'orders-v2'), false);
});

test('a name that already carries this namespace\'s deleted suffix is recognised', () => {
  assert.equal(isDeletedNamespaceName(id, 'orders-deleted-3f2a9'), true);
  assert.equal(isDeletedNamespaceName(id, 'orders'), false);
});
