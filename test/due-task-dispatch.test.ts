import assert from 'node:assert/strict';
import { test } from 'node:test';
import type { NamespaceRecord } from '../src/domain.js';
import { DueTaskProcessor, type DueTaskProcessorHost } from '../src/history/workflows/due-tasks.js';

test('concurrent due-task passes reserve Nexus dispatch capacity before waiting for leases', async () => {
  const namespace = { id: 'namespace-id', name: 'default' } as NamespaceRecord;
  let activeLeases = 0;
  let maximumActiveLeases = 0;
  const host = {
    nexusExternalDispatches: 0,
    asyncStore: {
      async listNamespaces() { return [namespace]; },
      async isHistoryClusterLeader() { return false; },
      async leaseTask(_namespaceId: string, _taskQueue: string, kind: string) {
        if (kind !== 'nexus-external') return undefined;
        activeLeases++;
        maximumActiveLeases = Math.max(maximumActiveLeases, activeLeases);
        try {
          await new Promise(resolve => setTimeout(resolve, 10));
          return undefined;
        } finally {
          activeLeases--;
        }
      },
    },
    timeSkipping: {
      async advanceDueWorkflows() {},
      async advanceTestServiceSleepTargetIfIdle() {},
    },
    callbacks: { async processDueCallbackDeliveries() { return 0; } },
  } as unknown as DueTaskProcessorHost;
  const processor = new DueTaskProcessor(host);

  await Promise.all(Array.from({ length: 12 }, () => processor.processDueTimers()));

  assert.equal(maximumActiveLeases, 8);
  assert.equal(host.nexusExternalDispatches, 0, 'every reserved slot is released when no task is available');
});
