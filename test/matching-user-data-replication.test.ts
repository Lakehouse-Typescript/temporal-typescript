/**
 * Merging the task queue user data another cluster replicates into this cluster's copy. Compatible version sets of
 * both sides that share a set ID are one set.
 */
import assert from 'node:assert/strict';
import { test } from 'node:test';
import type { TemporalHistoryClient } from '../src/history/history-client.js';
import { TemporalMatchingRpcService } from '../src/matching/matching-rpc-service.js';
import { asyncifyMatchingTaskStore } from '../src/matching/matching-task-store.js';
import { SQLiteMatchingTaskStore } from '../src/matching/sqlite-matching-task-store.js';
import { parseProtoWireFields } from '../src/matching/worker-deployment-user-data.js';

function varint(value: number): Buffer {
  const bytes: number[] = [];
  let rest = value;
  for (; rest > 0x7f; rest = Math.floor(rest / 128)) bytes.push(rest % 128 | 0x80);
  return Buffer.from([...bytes, rest]);
}

function field(number: number, payload: Uint8Array | string): Buffer {
  const bytes = Buffer.from(payload);
  return Buffer.concat([varint(number * 8 + 2), varint(bytes.length), bytes]);
}

/** A hybrid logical clock with only its wall clock set. */
function clock(wallClock: number): Buffer {
  return Buffer.concat([varint(8), varint(wallClock)]);
}

interface VersionSet {
  setIds: string[];
  buildIds: string[];
  defaultAt: number;
}

/** TaskQueueUserData { clock = 1, versioning_data = 2 { version_sets = 1 } }. */
function userData(updatedAt: number, sets: VersionSet[]): Buffer {
  return Buffer.concat([field(1, clock(updatedAt)), field(2, Buffer.concat(sets.map(set => field(1, Buffer.concat([
    ...set.setIds.map(id => field(1, id)),
    ...set.buildIds.map(id => field(2, Buffer.concat([field(1, id), field(4, clock(set.defaultAt))]))),
    field(4, clock(set.defaultAt)),
  ])))))]);
}

function versionSets(data: Uint8Array): Array<{ setIds: string[]; buildIds: string[] }> {
  const payloads = (bytes: Uint8Array, number: number) => parseProtoWireFields(bytes)
    .filter(item => item.number === number).map(item => item.payload!);
  const text = (bytes: Uint8Array) => Buffer.from(bytes).toString();
  return payloads(payloads(data, 2)[0]!, 1).map(set => ({
    setIds: payloads(set, 1).map(text),
    buildIds: payloads(set, 2).map(buildId => text(payloads(buildId, 1)[0]!)),
  }));
}

test('a replicated build ID that belongs to two version sets joins them into one', async t => {
  const store = new SQLiteMatchingTaskStore(':memory:', 16, { hostName: 'user-data-replication-test' });
  t.after(() => store.close());
  const service = new TemporalMatchingRpcService(asyncifyMatchingTaskStore(store), {} as TemporalHistoryClient) as unknown as {
    applyTaskQueueUserDataReplicationEvent(request: object): Promise<unknown>;
  };
  const replicate = (data: Buffer) => service.applyTaskQueueUserDataReplicationEvent({
    namespaceId: 'namespace', taskQueue: 'queue', userData: data,
  });
  const stored = () => versionSets(Buffer.from(store.getTaskQueueUserData('namespace', 'queue')!.dataBase64, 'base64'));

  await replicate(userData(1, [
    { setIds: ['set-1'], buildIds: ['build-a'], defaultAt: 10 },
    { setIds: ['set-2'], buildIds: ['build-b'], defaultAt: 20 },
    { setIds: ['set-3'], buildIds: ['build-other'], defaultAt: 30 },
  ]));
  assert.deepEqual(stored().map(set => set.setIds), [['set-1'], ['set-2'], ['set-3']]);

  // The other cluster has merged set-1 and set-2, and named the result after both.
  const merged = userData(2, [{ setIds: ['set-1', 'set-2'], buildIds: ['build-c'], defaultAt: 25 }]);
  await replicate(merged);
  const expected = [
    { setIds: ['set-1', 'set-2'], buildIds: ['build-a', 'build-b', 'build-c'] },
    { setIds: ['set-3'], buildIds: ['build-other'] },
  ];
  assert.deepEqual(stored(), expected, 'each set ID belongs to one set');
  await replicate(merged);
  assert.deepEqual(stored(), expected, 'replaying the event changes nothing');
});
