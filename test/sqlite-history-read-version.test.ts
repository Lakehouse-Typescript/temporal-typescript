import assert from 'node:assert/strict';
import { test } from 'node:test';
import { SQLiteEventStore } from '../src/persistence/sqlite-store.js';
import { markerEvent, newNamespace, workflowKey, workflowStart } from './support/history-contract-fixtures.js';

test('SQLite history versions follow local appends and missing runs', () => {
  const store = new SQLiteEventStore(':memory:');
  try {
    const namespace = store.ensureNamespace(newNamespace());
    const key = workflowKey(namespace.id, 'history-version');
    assert.equal(store.getWorkflowHistoryReadVersion(key), undefined);
    assert.equal(store.startWorkflow(workflowStart(key)), true);
    assert.equal(store.getWorkflowHistoryReadVersion(key), '0:1');
    assert.equal(store.getWorkflowHistoryReadVersion(key), '0:1');
    store.appendHistory(key, [markerEvent(2)]);
    assert.equal(store.getWorkflowHistoryReadVersion(key), '0:2');
    assert.equal(store.listHistory(key).length, 2);
  } finally {
    store.close();
  }
});
