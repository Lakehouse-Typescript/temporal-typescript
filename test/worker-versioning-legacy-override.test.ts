/**
 * A versioning override can name its pinned version three ways: `pinned.version`, the deprecated `pinnedVersion`
 * string, or (with behavior PINNED) the deprecated `deployment`, a series name and build ID. As in Temporal
 * (GetOverridePinnedVersion), task dispatch, DescribeWorkflowExecution and the versioning search attributes treat all
 * three alike. In a decoded History event an unset `pinnedVersion` is '' rather than undefined.
 */
import assert from 'node:assert/strict';
import { test } from 'node:test';
import type { WorkflowRecord } from '../src/domain.js';
import { EventType, historyEvent } from '../src/history/events.js';
import { WorkerVersioningDispatch, type WorkerVersioningDispatchHost } from '../src/history/workflows/worker-versioning.js';
import {
  workflowVersioningSearchAttributesFromHistory,
  workflowVersioningSearchAttributesFromStartedTask,
} from '../src/history/workflow-versioning-search-attributes.js';
import { temporal } from '../src/temporal-proto.js';

const { VersioningBehavior } = temporal.api.enums.v1;
const pinnedBehavior = temporal.api.workflow.v1.VersioningOverride.PinnedOverrideBehavior.PINNED_OVERRIDE_BEHAVIOR_PINNED;

const overrides = {
  'pinned.version': { pinned: { behavior: pinnedBehavior, version: { deploymentName: 'orders', buildId: 'b7' } } },
  'pinnedVersion': { behavior: VersioningBehavior.VERSIONING_BEHAVIOR_PINNED, pinnedVersion: 'orders.b7' },
  'deployment': { behavior: VersioningBehavior.VERSIONING_BEHAVIOR_PINNED, deployment: { seriesName: 'orders', buildId: 'b7' } },
};

function startedWith(versioningOverride: object): Uint8Array[] {
  return [historyEvent(1, EventType.EVENT_TYPE_WORKFLOW_EXECUTION_STARTED, 'workflowExecutionStartedEventAttributes', {
    workflowType: { name: 'Orders' }, taskQueue: { name: 'orders' }, versioningOverride,
  })];
}

const workflow = { namespaceId: 'ns', workflowId: 'w', runId: 'r', versioningTransitionActive: false } as WorkflowRecord;
// A pinned override is resolved from history alone: neither reader below reaches the host. Reaching it means the
// override was not recognised as pinned and the task queue's routing was consulted instead.
const dispatch = new WorkerVersioningDispatch(new Proxy({}, {
  get(_target, property) {
    throw new Error(`the override was not treated as pinned: the host's ${String(property)} was read`);
  },
}) as WorkerVersioningDispatchHost);

test('each form of a pinned override routes the workflow\'s tasks to the named version', async () => {
  for (const [form, override] of Object.entries(overrides)) {
    const target = await dispatch.workflowDeploymentTargetAsync('ns', workflow, startedWith(override), 'workflow',
      'orders', temporal.api.enums.v1.TaskQueueType.TASK_QUEUE_TYPE_WORKFLOW);
    assert.deepEqual(target, { deploymentName: 'orders', buildId: 'b7' }, form);
  }
});

test('each form of a pinned override is described as pinned to the named version', () => {
  for (const [form, override] of Object.entries(overrides)) {
    const info = dispatch.workflowExecutionVersioningInfo(startedWith(override), 0, workflow);
    assert.equal(Number(info.behavior), VersioningBehavior.VERSIONING_BEHAVIOR_PINNED, form);
    assert.deepEqual(dispatch.workerDeploymentTargetFromValue(info.deploymentVersion),
      { deploymentName: 'orders', buildId: 'b7' }, form);
  }
});

test('each form of a pinned override gives the same versioning search attributes', () => {
  for (const [form, override] of Object.entries(overrides)) {
    const attributes = workflowVersioningSearchAttributesFromHistory(startedWith(override));
    assert.equal(attributes.TemporalWorkerDeploymentVersion, 'orders:b7', form);
    assert.equal(attributes.TemporalWorkflowVersioningBehavior, 'Pinned', form);
  }
});

// A deployment name cannot contain '.' or ':', but a build ID can: in 'orders.1.2.3' the build ID is '1.2.3'.
test('a pinned version string with a dotted build ID names the whole build ID', async () => {
  const override = { behavior: VersioningBehavior.VERSIONING_BEHAVIOR_PINNED, pinnedVersion: 'orders.1.2.3' };
  const target = await dispatch.workflowDeploymentTargetAsync('ns', workflow, startedWith(override), 'workflow',
    'orders', temporal.api.enums.v1.TaskQueueType.TASK_QUEUE_TYPE_WORKFLOW);
  assert.deepEqual(target, { deploymentName: 'orders', buildId: '1.2.3' });
  const attributes = workflowVersioningSearchAttributesFromHistory(startedWith(override));
  assert.equal(attributes.TemporalWorkerDeployment, 'orders');
  assert.equal(attributes.TemporalWorkerDeploymentVersion, 'orders:1.2.3');
});

test('a stored version search attribute with a dotted build ID is read back unchanged', () => {
  const started = historyEvent(3, EventType.EVENT_TYPE_WORKFLOW_TASK_STARTED, 'workflowTaskStartedEventAttributes', {
    scheduledEventId: 2, workerVersion: { buildId: '1.2.3', useVersioning: true },
  });
  const attributes = workflowVersioningSearchAttributesFromStartedTask(started, [], {
    TemporalWorkerDeploymentVersion: 'orders:1.2.3', TemporalWorkflowVersioningBehavior: 'Pinned',
  });
  assert.ok(attributes.BuildIds?.includes('pinned:orders:1.2.3'), JSON.stringify(attributes));
});
