/**
 * TEMPORAL_POSTGRES_CONNECT_TIMEOUT_MS bounds opening one PostgreSQL connection. Without a bound, a database that
 * accepts TCP connections and never answers held server startup forever.
 */
import assert from 'node:assert/strict';
import { createServer, type AddressInfo, type Socket } from 'node:net';
import { test, type TestContext } from 'node:test';
import { PostgresMatchingTaskStore } from '../src/matching/postgres-matching-task-store.js';
import { PostgresHistoryExecutionStore } from '../src/persistence/postgres-history-execution-store.js';
import { createPostgresPool } from '../src/persistence/postgres.js';

const setting = 'TEMPORAL_POSTGRES_CONNECT_TIMEOUT_MS';

/** Authentication accepted, then ready for queries: all a client needs to count as connected. */
const accepted = Buffer.from([0x52, 0, 0, 0, 8, 0, 0, 0, 0, 0x5a, 0, 0, 0, 5, 0x49]);

/** Listens as a database for the rest of test `t` with the timeout set to `timeoutMs`; returns a connection string. */
async function startDatabase(t: TestContext, onConnection: (socket: Socket) => void, timeoutMs: string): Promise<string> {
  const sockets = new Set<Socket>();
  const server = createServer(socket => {
    sockets.add(socket);
    socket.on('error', () => undefined);
    onConnection(socket);
  });
  await new Promise<void>(resolve => server.listen(0, '127.0.0.1', resolve));
  const previous = process.env[setting];
  process.env[setting] = timeoutMs;
  t.after(async () => {
    if (previous === undefined) delete process.env[setting];
    else process.env[setting] = previous;
    for (const socket of sockets) socket.destroy();
    await new Promise<void>(resolve => server.close(() => resolve()));
  });
  return `postgres://user:secret@127.0.0.1:${(server.address() as AddressInfo).port}/temporal`;
}

test('connecting to a database that never answers fails after the timeout', { timeout: 20_000 }, async t => {
  const connectionString = await startDatabase(t, () => undefined, '300');
  const pool = createPostgresPool({ connectionString, maxConnections: 1, applicationName: 'test' });
  const startedAt = performance.now();
  await assert.rejects(pool.connect(), /timeout expired/);
  assert.ok(performance.now() - startedAt < 10_000);
  await pool.end();
});

test('the timeout does not limit a slow answer within it, or waiting for a busy pool', { timeout: 20_000 }, async t => {
  const connectionString = await startDatabase(t, socket => {
    socket.once('data', () => setTimeout(() => socket.write(accepted), 200));
  }, '1000');
  const pool = createPostgresPool({ connectionString, maxConnections: 1, applicationName: 'test' });
  const first = await pool.connect();
  const second = pool.connect();
  await new Promise(resolve => setTimeout(resolve, 1_500));
  first.release();
  (await second).release(true);
  await pool.end();
});

test('an invalid timeout names the setting', async t => {
  const connectionString = await startDatabase(t, () => undefined, 'soon');
  assert.throws(() => createPostgresPool({ connectionString, maxConnections: 1, applicationName: 'test' }),
    new RegExp(`^Error: ${setting} must be a non-negative integer$`));
});

for (const [name, connect] of [
  ['History', (url: string) => PostgresHistoryExecutionStore.connect(url, { historyServiceAddress: '127.0.0.1:7234' })],
  ['Matching', (url: string) => PostgresMatchingTaskStore.connect(url)],
] as const) {
  test(`a ${name} store gives up after one connection attempt, with only that error`, { timeout: 20_000 }, async t => {
    let connections = 0;
    const connectionString = await startDatabase(t, () => { connections += 1; }, '300');
    const logged = t.mock.method(console, 'error', () => undefined);
    await assert.rejects(connect(connectionString), /timeout expired/);
    assert.deepEqual({ connections, logged: logged.mock.callCount() }, { connections: 1, logged: 0 });
  });
}
