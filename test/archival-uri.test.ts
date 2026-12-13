import assert from 'node:assert/strict';
import { test } from 'node:test';
import { assertArchivalUriAllowed } from '../src/history/archival-uri.js';

test('namespaces may only archive to operator-allowed destinations', () => {
  const environment = {
    TEMPORAL_HISTORY_ARCHIVAL_DIRECTORY: '/var/lib/temporal/history',
    TEMPORAL_ARCHIVAL_ALLOWED_URIS: 'file:///srv/archive, s3://archive-bucket/temporal, gs://whole-bucket',
  };
  for (const allowed of [
    'file:///var/lib/temporal/history', '/var/lib/temporal/history/ns-a', 'file:///srv/archive/team',
    's3://archive-bucket/temporal', 's3://archive-bucket/temporal/ns', 'gs://whole-bucket/any/prefix',
    'custom-scheme://anything',
  ]) {
    assert.doesNotThrow(() => assertArchivalUriAllowed(allowed, environment), allowed);
  }
  for (const denied of [
    '/etc', 'file:///srv/archive-other', 'file:///srv/archive/../secrets', 'relative/dir',
    's3://archive-bucket/temporal-other', 's3://archive-bucket', 's3://other-bucket/temporal', 'gs://other-bucket',
  ]) {
    assert.throws(() => assertArchivalUriAllowed(denied, environment), /not an allowed archival destination/, denied);
  }
});

test('without configuration only the default archival directories are allowed, and * allows anything', () => {
  assert.throws(() => assertArchivalUriAllowed('file:///tmp/anywhere', {}), /not an allowed/);
  assert.doesNotThrow(() => assertArchivalUriAllowed('', {}));
  assert.doesNotThrow(() => assertArchivalUriAllowed('s3://any/where', { TEMPORAL_ARCHIVAL_ALLOWED_URIS: '*' }));
});
