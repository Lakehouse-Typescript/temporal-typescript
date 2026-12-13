import assert from 'node:assert/strict';
import { randomUUID } from 'node:crypto';
import { test } from 'node:test';
import { EventType, historyEvent } from '../src/history/events.js';
import type { WorkflowKey } from '../src/domain.js';
import { createFakeHistoryRuntime, type FakeCassandraConnection } from './support/cassandra-fake.js';

type Runtime = Awaited<ReturnType<typeof createFakeHistoryRuntime>>['runtime'];

async function startWorkflow(runtime: Runtime): Promise<WorkflowKey> {
  const namespace = await runtime.ensureNamespace({
    id: randomUUID(), name: `ns-${randomUUID()}`, description: '', ownerEmail: '', retentionSeconds: 86_400,
    createdAt: Date.now(),
  } as Parameters<Runtime['ensureNamespace']>[0]);
  const key = { namespaceId: namespace.id, workflowId: `wf-${randomUUID()}`, runId: randomUUID() };
  const now = Date.now();
  assert.equal(await runtime.startWorkflow({
    ...key, requestId: randomUUID(), workflowType: 'T', taskQueue: 'q', startedAt: now, taskScheduledEventId: 2,
    events: [
      historyEvent(1, EventType.EVENT_TYPE_WORKFLOW_EXECUTION_STARTED, 'workflowExecutionStartedEventAttributes', {
        workflowType: { name: 'T' }, taskQueue: { name: 'q' }, originalExecutionRunId: key.runId,
        firstExecutionRunId: key.runId, attempt: 1,
      }, now),
      historyEvent(2, EventType.EVENT_TYPE_WORKFLOW_TASK_SCHEDULED, 'workflowTaskScheduledEventAttributes', {
        taskQueue: { name: 'q' }, attempt: 1,
      }, now),
    ],
  }), true);
  return key;
}

function admitted(eventId: number, updateId: string): Uint8Array {
  return historyEvent(eventId, EventType.EVENT_TYPE_WORKFLOW_EXECUTION_UPDATE_ADMITTED,
    'workflowExecutionUpdateAdmittedEventAttributes', { request: { meta: { updateId }, input: { name: 'u' } } });
}

async function admittedIds(runtime: Runtime): Promise<string[]> {
  return (await runtime.listWorkflowUpdateAdmissions(1, 100)).records.map(record => record.updateId).sort();
}

function conditionalBatchTables(fake: FakeCassandraConnection, mark: number): Set<string>[] {
  const batches = new Map<number, Set<string>>();
  for (const record of fake.statementsSince(mark)) {
    if (record.batch === undefined) continue;
    const table = /(?:INTO|UPDATE|FROM)\s+(\w+)/i.exec(record.query)![1]!;
    const tables = batches.get(record.batch) ?? new Set<string>();
    tables.add(table);
    batches.set(record.batch, tables);
  }
  const conditional = new Set(fake.statementsSince(mark).filter(record => record.conditional && record.batch !== undefined)
    .map(record => record.batch!));
  return [...batches.entries()].filter(([batch]) => conditional.has(batch)).map(([, tables]) => tables);
}

test('Cassandra Workflow Update admissions are written outside the guarded shard batch', async () => {
  const { fake, runtime } = await createFakeHistoryRuntime();
  try {
    const key = await startWorkflow(runtime);
    const mark = fake.statements.length;
    assert.equal(await runtime.appendSignalHistory(key, 3, [admitted(3, 'u1')]), 'appended');
    for (const tables of conditionalBatchTables(fake, mark)) {
      assert.deepEqual([...tables], ['executions'], 'every conditional batch stays on the executions table');
    }
    assert.deepEqual(await admittedIds(runtime), ['u1']);

    const terminated = historyEvent(4, EventType.EVENT_TYPE_WORKFLOW_EXECUTION_TERMINATED,
      'workflowExecutionTerminatedEventAttributes', { reason: 'done' });
    assert.equal(await runtime.appendSignalHistory(key, 4, [terminated], [], 'terminated'), 'appended');
    assert.deepEqual(await admittedIds(runtime), [], 'closing the run removes its admissions after the commit');
  } finally {
    await runtime.close();
  }
});

test('Cassandra Workflow Update admission upserts precede the commit so a crash leaves only a stale row', async () => {
  const { fake, runtime } = await createFakeHistoryRuntime();
  try {
    const key = await startWorkflow(runtime);
    fake.beforeExecute = query => {
      if (query.startsWith('BATCH#')) throw new Error('simulated crash before the shard commit');
    };
    await assert.rejects(runtime.appendSignalHistory(key, 3, [admitted(3, 'u-crash')]), /simulated crash/);
    fake.beforeExecute = undefined;
    assert.equal((await runtime.getWorkflow(key))?.nextEventId, 3, 'History did not advance');
    assert.deepEqual(await admittedIds(runtime), ['u-crash'],
      'the pre-commit index row survives; readers re-check History, so it is a harmless stale hint');

    assert.equal(await runtime.appendSignalHistory(key, 3, [admitted(3, 'u-crash')]), 'appended');
    assert.deepEqual(await admittedIds(runtime), ['u-crash'], 'the retry converges on the same row');
  } finally {
    await runtime.close();
  }
});

test('Cassandra Workflow Update admission reconcile never removes rows admitted after its snapshot', async () => {
  const { fake, runtime } = await createFakeHistoryRuntime();
  try {
    const key = await startWorkflow(runtime);
    assert.equal(await runtime.appendSignalHistory(key, 3, [admitted(3, 'kept')]), 'appended');
    const insert = `INSERT INTO ts_workflow_update_admissions_by_shard(history_shard_id, namespace_id, workflow_id,
      run_id, update_id, admitted_event_id, admitted_at) VALUES (?, ?, ?, ?, ?, ?, ?)`;
    await fake.execute(insert, [1, key.namespaceId, key.workflowId, key.runId, 'stale', 2n, 1n]);
    await fake.execute(insert, [1, key.namespaceId, key.workflowId, key.runId, 'newer', 9n, 1n]);
    const snapshot = (await runtime.listWorkflowUpdateAdmissions(1, 100)).records.filter(record => record.updateId === 'kept');
    const mark = fake.statements.length;
    assert.equal(await runtime.reconcileWorkflowUpdateAdmissions(key, 4, snapshot), true);
    assert.equal(fake.statementsSince(mark).some(record =>
      /DELETE FROM ts_workflow_update_admissions_by_shard/.test(record.query) && !/update_id = \?/.test(record.query)), false,
    'reconcile deletes individual rows, never the whole run');
    assert.deepEqual(await admittedIds(runtime), ['kept', 'newer']);

    await runtime.setWorkflowUpdateAdmissionIndexVersion(1, 2);
    assert.equal(await runtime.getWorkflowUpdateAdmissionIndexVersion(1), 2);
  } finally {
    await runtime.close();
  }
});

test('Cassandra Workflow deletion removes admission rows after the guarded delete', async () => {
  const { runtime } = await createFakeHistoryRuntime();
  try {
    const key = await startWorkflow(runtime);
    assert.equal(await runtime.appendSignalHistory(key, 3, [admitted(3, 'gone')]), 'appended');
    assert.deepEqual(await admittedIds(runtime), ['gone']);
    assert.equal(await runtime.forceDeleteWorkflow(key), true);
    assert.deepEqual(await admittedIds(runtime), []);
  } finally {
    await runtime.close();
  }
});
