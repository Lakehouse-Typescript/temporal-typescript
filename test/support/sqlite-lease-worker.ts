import { SQLiteEventStore } from '../../src/persistence/sqlite-store.js';

const [, , file, owner] = process.argv;
if (!file || !owner || !process.send) throw new Error('Database, owner and IPC are required');
const store = new SQLiteEventStore(file, 'cluster', 1, 1, 'enabled', 4, owner, 60_000);
const leases = (store as unknown as {
  shardLeases: { historyShardLeases: Map<number, number>; refreshHistoryShardLeases(): void };
}).shardLeases;
const report = () => process.send?.({ leases: [...leases.historyShardLeases] });
process.on('message', message => {
  if (message === 'refresh') {
    leases.refreshHistoryShardLeases();
    report();
  } else if (message === 'close') {
    store.close();
    process.disconnect?.();
  }
});
report();
