/** Starts whose workflow ID is taken: which policies may be combined, and what USE_EXISTING attaches to the running run. */
import assert from 'node:assert/strict';
import { test } from 'node:test';
import {
  command,
  enums,
  expectRpcError,
  status,
  withDriver,
  type RpcResponse,
  type WorkflowDriver,
} from './support/workflow-driver.js';

const { EventType, WorkflowIdConflictPolicy, WorkflowIdReusePolicy } = enums;
const NAMESPACE = 'start-conflicts';
const USE_EXISTING = WorkflowIdConflictPolicy.WORKFLOW_ID_CONFLICT_POLICY_USE_EXISTING;
const callback = { nexus: { url: 'https://callback.test/done' } };
const link = { workflowEvent: { namespace: NAMESPACE, workflowId: 'caller', runId: 'caller-run' } };

async function withCallbackAddress(body: (driver: WorkflowDriver) => Promise<void>): Promise<void> {
  const previous = process.env.TEMPORAL_CALLBACK_ALLOWED_ADDRESSES;
  process.env.TEMPORAL_CALLBACK_ALLOWED_ADDRESSES = 'callback.test';
  try {
    await withDriver(NAMESPACE, body);
  } finally {
    if (previous === undefined) delete process.env.TEMPORAL_CALLBACK_ALLOWED_ADDRESSES;
    else process.env.TEMPORAL_CALLBACK_ALLOWED_ADDRESSES = previous;
  }
}

function attach(driver: WorkflowDriver, workflowId: string, requestId: string, extra: Record<string, unknown> = {}): Promise<RpcResponse> {
  return driver.startRaw(workflowId, {
    requestId,
    workflowIdConflictPolicy: USE_EXISTING,
    onConflictOptions: { attachRequestId: true, attachCompletionCallbacks: true, attachLinks: true },
    completionCallbacks: [callback],
    links: [link],
    ...extra,
  });
}

test('incompatible reuse and conflict policies are rejected and leave the running workflow alone', async () => {
  await withDriver(NAMESPACE, async driver => {
    const runId = await driver.start('policies');
    const { WORKFLOW_ID_REUSE_POLICY_REJECT_DUPLICATE, WORKFLOW_ID_REUSE_POLICY_TERMINATE_IF_RUNNING } = WorkflowIdReusePolicy;
    const { WORKFLOW_ID_CONFLICT_POLICY_FAIL, WORKFLOW_ID_CONFLICT_POLICY_TERMINATE_EXISTING } = WorkflowIdConflictPolicy;
    for (const [workflowIdReusePolicy, workflowIdConflictPolicy] of [
      [WORKFLOW_ID_REUSE_POLICY_TERMINATE_IF_RUNNING, WORKFLOW_ID_CONFLICT_POLICY_FAIL],
      [WORKFLOW_ID_REUSE_POLICY_TERMINATE_IF_RUNNING, USE_EXISTING],
      [WORKFLOW_ID_REUSE_POLICY_TERMINATE_IF_RUNNING, WORKFLOW_ID_CONFLICT_POLICY_TERMINATE_EXISTING],
      [WORKFLOW_ID_REUSE_POLICY_REJECT_DUPLICATE, WORKFLOW_ID_CONFLICT_POLICY_TERMINATE_EXISTING],
    ]) {
      const policies = { workflowIdReusePolicy, workflowIdConflictPolicy };
      await expectRpcError(driver.startRaw('policies', policies), status.INVALID_ARGUMENT, /Invalid WorkflowIDReusePolicy/);
      await expectRpcError(driver.rpc('signalWithStartWorkflowExecution', {
        workflowId: 'policies', workflowType: { name: 'test-workflow' }, taskQueue: { name: 'policies-queue' },
        signalName: 'S', requestId: 'signal-with-start', ...policies,
      }), status.INVALID_ARGUMENT, /Invalid WorkflowIDReusePolicy/);
    }
    assert.deepEqual(await driver.historyNames('policies', runId), ['WORKFLOW_EXECUTION_STARTED', 'WORKFLOW_TASK_SCHEDULED']);
  });
});

test('USE_EXISTING attaches the request ID, callbacks and links to the running workflow, once per request', async () => {
  await withCallbackAddress(async driver => {
    const runId = await driver.start('attached', { requestId: 'original' });
    for (let attempt = 0; attempt < 2; attempt += 1) {
      const response = await attach(driver, 'attached', 'second');
      assert.equal(response.runId, runId);
      assert.equal(response.started, false);
      assert.equal(response.link.workflowEvent.runId, runId);
      assert.equal(response.link.workflowEvent.requestIdRef.requestId, 'second');
      assert.equal(response.link.workflowEvent.requestIdRef.eventType, EventType.EVENT_TYPE_WORKFLOW_EXECUTION_OPTIONS_UPDATED);
    }

    const events = await driver.history('attached', runId);
    assert.equal(events.length, 3, 'a repeated request attaches nothing more');
    const attributes = events[2]!.workflowExecutionOptionsUpdatedEventAttributes;
    assert.equal(attributes.attachedRequestId, 'second');
    assert.equal(attributes.attachedCompletionCallbacks[0].nexus.url, callback.nexus.url);
    assert.equal(events[2]!.links[0].workflowEvent.workflowId, 'caller');

    const description = await driver.describe('attached');
    assert.equal(description.callbacks.length, 1);
    const { requestIdInfos } = description.workflowExtendedInfo;
    assert.deepEqual(Object.keys(requestIdInfos).sort(), ['original', 'second']);
    assert.equal(Number(requestIdInfos.second.eventId), 3);
    assert.equal(requestIdInfos.second.buffered, false);

    await driver.completeWorkflowTask(await driver.pollWorkflowTask('attached-queue'), [command.completeWorkflow()]);
    assert.equal((await attach(driver, 'attached', 'second')).runId, runId, 'a retry finds the run after it closed');
  });
});

test('USE_EXISTING attaches to a workflow whose task a worker holds', async () => {
  await withCallbackAddress(async driver => {
    const runId = await driver.start('held');
    const task = await driver.pollWorkflowTask('held-queue');
    await attach(driver, 'held', 'second');
    assert.equal((await driver.describe('held')).workflowExtendedInfo.requestIdInfos.second.buffered, true);
    await driver.completeWorkflowTask(task, []);
    assert.ok((await driver.historyNames('held', runId)).includes('WORKFLOW_EXECUTION_OPTIONS_UPDATED'));
    const description = await driver.describe('held');
    assert.equal(description.workflowExtendedInfo.requestIdInfos.second.buffered, false);
    assert.equal(description.callbacks.length, 1);
  });
});

test('completion callbacks cannot be attached without the request ID', async () => {
  await withCallbackAddress(async driver => {
    const runId = await driver.start('no-request-id');
    await expectRpcError(attach(driver, 'no-request-id', 'second', { onConflictOptions: { attachCompletionCallbacks: true } }),
      status.INVALID_ARGUMENT, /attaching request ID is required/);
    assert.equal((await driver.history('no-request-id', runId)).length, 2);
  });
});

test('a start response links to the start of the run it created or found', async () => {
  await withDriver(NAMESPACE, async driver => {
    const created = await driver.startRaw('linked');
    const found = await driver.startRaw('linked', { workflowIdConflictPolicy: USE_EXISTING });
    for (const response of [created, found]) {
      const event = response.link.workflowEvent;
      assert.deepEqual([event.namespace, event.workflowId, event.runId], [NAMESPACE, 'linked', created.runId]);
      assert.equal(event.eventRef.eventType, EventType.EVENT_TYPE_WORKFLOW_EXECUTION_STARTED);
    }
  });
});
