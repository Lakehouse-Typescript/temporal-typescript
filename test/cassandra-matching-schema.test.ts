import assert from 'node:assert/strict';
import { test } from 'node:test';
import { initializeCassandraMatchingSchema } from '../src/persistence/cassandra-matching-schema.js';
import { FakeCassandraConnection } from './support/cassandra-fake.js';

test('Matching schema applies compaction to created tables, not column migrations', async () => {
  const connection = new FakeCassandraConnection();
  await initializeCassandraMatchingSchema(connection.connection);

  const creates = connection.statements.filter(statement => statement.query.startsWith('CREATE TABLE '));
  const alters = connection.statements.filter(statement => statement.query.startsWith('ALTER TABLE '));
  assert.ok(creates.length > 0);
  assert.ok(creates.every(statement => statement.query.includes('compaction =')));
  assert.ok(alters.length > 0);
  assert.ok(alters.every(statement => !statement.query.includes('WITH compaction =')));
});
