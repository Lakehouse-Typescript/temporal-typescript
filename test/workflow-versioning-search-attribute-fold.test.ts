/**
 * The versioning search attribute fold (WorkflowVersioningSearchAttributeFold), which stores continue from a saved
 * state instead of folding a run's whole History on every workflow task completion.
 *
 * The expected values below were produced by the whole-History implementation this fold replaced, so they pin its
 * behavior; the property test checks that stopping, cloning and continuing at any event gives what one pass gives.
 */
import assert from 'node:assert/strict';
import { test } from 'node:test';
import { temporal } from '../src/temporal-proto.js';
import { historyEvent } from '../src/history/events.js';
import {
  WorkflowVersioningSearchAttributeFold,
  workflowVersioningSearchAttributesFromHistory,
} from '../src/history/workflow-versioning-search-attributes.js';

const { EventType, VersioningBehavior } = temporal.api.enums.v1;
const BASE_TIME = 1_700_000_000_000;

/** Builds one run's History; event IDs and times follow the order of the calls. */
class HistoryBuilder {
  readonly events: Uint8Array[] = [];

  private add(eventType: number, attributeName: string, attributes: Record<string, unknown>): this {
    const eventId = this.events.length + 1;
    this.events.push(historyEvent(eventId, eventType, attributeName, attributes, BASE_TIME + eventId * 1_000));
    return this;
  }

  started(attributes: Record<string, unknown> = {}): this {
    return this.add(EventType.EVENT_TYPE_WORKFLOW_EXECUTION_STARTED, 'workflowExecutionStartedEventAttributes', attributes);
  }

  taskScheduled(): this {
    return this.add(EventType.EVENT_TYPE_WORKFLOW_TASK_SCHEDULED, 'workflowTaskScheduledEventAttributes', {});
  }

  taskStarted(attributes: Record<string, unknown> = {}): this {
    return this.add(EventType.EVENT_TYPE_WORKFLOW_TASK_STARTED, 'workflowTaskStartedEventAttributes', attributes);
  }

  taskCompleted(attributes: Record<string, unknown> = {}): this {
    return this.add(EventType.EVENT_TYPE_WORKFLOW_TASK_COMPLETED, 'workflowTaskCompletedEventAttributes', attributes);
  }

  /** A whole workflow task: scheduled, started and completed. */
  task(completed: Record<string, unknown> = {}, started: Record<string, unknown> = {}): this {
    return this.taskScheduled().taskStarted(started).taskCompleted(completed);
  }

  optionsUpdated(attributes: Record<string, unknown>): this {
    return this.add(EventType.EVENT_TYPE_WORKFLOW_EXECUTION_OPTIONS_UPDATED,
      'workflowExecutionOptionsUpdatedEventAttributes', attributes);
  }

  upsert(fields: Record<string, unknown>): this {
    return this.add(EventType.EVENT_TYPE_UPSERT_WORKFLOW_SEARCH_ATTRIBUTES, 'upsertWorkflowSearchAttributesEventAttributes', {
      searchAttributes: { indexedFields: Object.fromEntries(Object.entries(fields).map(([name, value]) => [name, jsonPayload(value)])) },
    });
  }

  other(): this {
    return this.add(EventType.EVENT_TYPE_ACTIVITY_TASK_SCHEDULED, 'activityTaskScheduledEventAttributes', { activityId: 'a' });
  }
}

function jsonPayload(value: unknown): Record<string, unknown> {
  return { metadata: { encoding: Buffer.from('json/plain') }, data: Buffer.from(JSON.stringify(value)) };
}

const orders = (buildId: string) => ({ deploymentName: 'orders', buildId });
const versioned = (buildId: string) => ({ buildId, useVersioning: true });

const pinnedExamples: Array<{ name: string; history: () => Uint8Array[]; limits?: [number, number]; expected: unknown }> = [
  {
    name: 'an unversioned worker',
    history: () => new HistoryBuilder().started().task({ binaryChecksum: 'c1' }).task({ binaryChecksum: 'c1' }).events,
    expected: { BinaryChecksums: ['c1'], BuildIds: ['unversioned'] },
  },
  {
    name: 'a worker deployment moving from a pinned to an auto-upgrade version',
    history: () => new HistoryBuilder().started()
      .task({ deploymentVersion: orders('b1'), versioningBehavior: VersioningBehavior.VERSIONING_BEHAVIOR_PINNED,
        workerVersion: versioned('b1') }, { workerVersion: versioned('b1') })
      .task({ deploymentVersion: orders('b2'), versioningBehavior: VersioningBehavior.VERSIONING_BEHAVIOR_AUTO_UPGRADE,
        workerVersion: versioned('b2') }, { workerVersion: versioned('b2') })
      .events,
    expected: {
      BuildIds: ['versioned:b1', 'versioned:b2'],
      TemporalWorkerDeploymentVersion: 'orders:b2',
      TemporalWorkerDeployment: 'orders',
      TemporalUsedWorkerDeploymentVersions: ['orders:b1', 'orders:b2'],
      TemporalWorkflowVersioningBehavior: 'AutoUpgrade',
    },
  },
  {
    name: 'a pinned override at start, then unset and replaced by auto-upgrade',
    history: () => new HistoryBuilder()
      .started({ versioningOverride: { pinned: { behavior: 1, version: orders('b9') } } })
      .task({ deploymentVersion: orders('b1'), versioningBehavior: VersioningBehavior.VERSIONING_BEHAVIOR_AUTO_UPGRADE })
      .optionsUpdated({ unsetVersioningOverride: true })
      .optionsUpdated({ versioningOverride: { autoUpgrade: true } })
      .events,
    expected: {
      TemporalWorkerDeploymentVersion: 'orders:b1',
      TemporalWorkerDeployment: 'orders',
      TemporalUsedWorkerDeploymentVersions: ['orders:b1'],
      TemporalWorkflowVersioningBehavior: 'AutoUpgrade',
    },
  },
  {
    name: 'auto-upgrade inherited at start',
    history: () => new HistoryBuilder().started({ inheritedAutoUpgradeInfo: { sourceDeploymentVersion: orders('b3') } }).events,
    expected: {
      TemporalWorkerDeploymentVersion: 'orders:b3',
      TemporalWorkerDeployment: 'orders',
      TemporalWorkflowVersioningBehavior: 'AutoUpgrade',
    },
  },
  {
    name: 'upserted BuildIds and BinaryChecksums',
    history: () => new HistoryBuilder().started().upsert({ BuildIds: ['assigned:b1', 'versioned:b0'], BinaryChecksums: ['legacy'] }).events,
    expected: { BinaryChecksums: ['legacy'], BuildIds: ['assigned:b1', 'versioned:b0'] },
  },
  ...[[20, ['kept', 'c1', 'c2', 'c3']], [2, ['c2', 'c3']]].map(([limit, checksums]) => ({
    name: `inherited and new auto-reset points, at most ${String(limit)}`,
    history: () => new HistoryBuilder()
      .started({ prevAutoResetPoints: { points: [
        { binaryChecksum: 'old-expired', createTime: { seconds: 1 }, expireTime: { seconds: 2 } },
        { binaryChecksum: 'kept', createTime: { seconds: 1 } },
        { binaryChecksum: 'no-create-time' },
      ] } })
      .task({ binaryChecksum: 'c1' }).task({ binaryChecksum: 'kept' }).task({ binaryChecksum: 'c2' }).task({ binaryChecksum: 'c3' })
      .events,
    limits: [2_048, limit as number] as [number, number],
    expected: { BinaryChecksums: checksums, BuildIds: ['unversioned'] },
  })),
];

for (const example of pinnedExamples) {
  test(`versioning search attributes: ${example.name}`, () => {
    const history = example.history();
    const [sizeLimit, resetPointLimit] = example.limits ?? [2_048, 20];
    assert.deepEqual(workflowVersioningSearchAttributesFromHistory(history, sizeLimit, resetPointLimit), example.expected);
  });
}

test('a History whose WorkflowExecutionStarted event is not first needs the whole History, and gets the same result', () => {
  const builder = new HistoryBuilder().taskCompleted({ binaryChecksum: 'c1' }).taskScheduled();
  builder.started({ prevAutoResetPoints: { points: [{ binaryChecksum: 'c2', createTime: { seconds: 1 } }] } });
  builder.taskCompleted({ binaryChecksum: 'c3' });
  const fold = new WorkflowVersioningSearchAttributeFold();
  for (const event of builder.events) fold.add(event);
  assert.equal(fold.needsWholeHistory, true);
  assert.throws(() => fold.attributes(), /need the whole History/);
  // The inherited point comes first even though its event came later.
  assert.deepEqual(fold.attributes(builder.events), { BinaryChecksums: ['c2', 'c1', 'c3'], BuildIds: ['unversioned'] });
  assert.deepEqual(workflowVersioningSearchAttributesFromHistory(builder.events), fold.attributes(builder.events));
});

test('the returned lists are copies: changing them does not change the fold', () => {
  const fold = new WorkflowVersioningSearchAttributeFold();
  for (const event of new HistoryBuilder().started().task({ binaryChecksum: 'c1', deploymentVersion: orders('b1') }).events) fold.add(event);
  const first = fold.attributes();
  first.BuildIds!.push('changed');
  first.BinaryChecksums!.push('changed');
  first.TemporalUsedWorkerDeploymentVersions!.push('changed');
  assert.deepEqual(fold.attributes(), {
    BinaryChecksums: ['c1'],
    BuildIds: ['unversioned'],
    TemporalWorkerDeploymentVersion: 'orders:b1',
    TemporalWorkerDeployment: 'orders',
    TemporalUsedWorkerDeploymentVersions: ['orders:b1'],
  });
});

/** mulberry32: a small seeded generator, so a failure reproduces. */
function seededRandom(seed: number): () => number {
  let state = seed;
  return () => {
    state = (state + 0x6d2b79f5) | 0;
    let value = Math.imul(state ^ (state >>> 15), 1 | state);
    value = (value + Math.imul(value ^ (value >>> 7), 61 | value)) ^ value;
    return ((value ^ (value >>> 14)) >>> 0) / 4294967296;
  };
}

function randomHistory(random: () => number): Uint8Array[] {
  const pick = <T,>(values: readonly T[]): T => values[Math.floor(random() * values.length)]!;
  const maybe = (probability: number) => random() < probability;
  const builds = ['b1', 'b2', 'b3', 'x'.repeat(300)];
  const version = () => ({ deploymentName: pick(['orders', 'billing']), buildId: pick(builds) });
  const override = () => pick([
    { pinned: { behavior: 1, version: version() } },
    { autoUpgrade: true },
    { behavior: VersioningBehavior.VERSIONING_BEHAVIOR_PINNED, pinnedVersion: `orders.${pick(builds)}` },
  ]);
  const builder = new HistoryBuilder();
  const start = () => builder.started({
    ...(maybe(0.3) ? { versioningOverride: override() } : {}),
    ...(maybe(0.2) ? { inheritedBuildId: pick(builds) } : {}),
    ...(maybe(0.2) ? { inheritedPinnedVersion: version() } : {}),
    ...(maybe(0.2) ? { inheritedAutoUpgradeInfo: { sourceDeploymentVersion: version() } } : {}),
    ...(maybe(0.5) ? { prevAutoResetPoints: { points: Array.from({ length: Math.floor(random() * 5) }, () => ({
      binaryChecksum: pick(['', 'c1', 'c2', 'c3']), buildId: pick(builds),
      ...(maybe(0.8) ? { createTime: { seconds: 1 } } : {}),
      ...(maybe(0.3) ? { expireTime: { seconds: maybe(0.5) ? 1 : 4_000_000_000 } } : {}),
    })) } } : {}),
  });
  if (maybe(0.85)) start();
  const count = Math.floor(random() * 40);
  for (let index = 0; index < count; index++) {
    const choice = random();
    if (choice < 0.2) builder.taskScheduled();
    else if (choice < 0.35) builder.taskStarted(maybe(0.5) ? { workerVersion: { buildId: pick(builds), useVersioning: maybe(0.6) } } : {});
    else if (choice < 0.6) {
      builder.taskCompleted({
        binaryChecksum: pick(['', 'c1', 'c2', 'c3', 'c4', 'c5']),
        ...(maybe(0.4) ? { workerVersion: { buildId: pick(builds), useVersioning: maybe(0.5) } } : {}),
        ...(maybe(0.3) ? { deploymentVersion: version() } : {}),
        ...(maybe(0.5) ? { versioningBehavior: pick([0, 1, 2]) } : {}),
      });
    } else if (choice < 0.7) builder.optionsUpdated(maybe(0.3) ? { unsetVersioningOverride: true } : { versioningOverride: override() });
    else if (choice < 0.8) builder.upsert(maybe(0.5) ? { BuildIds: [pick(['unversioned', 'assigned:b1', 'versioned:b2'])] } : { BinaryChecksums: [pick(['c1', 'c9'])] });
    else if (choice < 0.84) start();
    else builder.other();
  }
  return builder.events;
}

test('folding any History in pieces, through clones, gives what one pass over it gives', () => {
  const random = seededRandom(20_261_209);
  let prefixes = 0;
  for (let iteration = 0; iteration < 150; iteration++) {
    const history = randomHistory(random);
    const sizeLimit = [2_048, 400, 64][Math.floor(random() * 3)]!;
    const resetPointLimit = [20, 3, 0][Math.floor(random() * 3)]!;
    let fold = new WorkflowVersioningSearchAttributeFold(sizeLimit, resetPointLimit);
    const snapshots: Array<{ length: number; fold: WorkflowVersioningSearchAttributeFold }> = [];
    for (let index = 0; index < history.length; index++) {
      if (random() < 0.3) {
        snapshots.push({ length: index, fold });
        fold = fold.clone();
      }
      fold.add(history[index]!);
      const prefix = history.slice(0, index + 1);
      assert.deepEqual(fold.attributes(prefix), workflowVersioningSearchAttributesFromHistory(prefix, sizeLimit, resetPointLimit),
        `iteration ${iteration}, after event ${index + 1}`);
      prefixes++;
    }
    for (const snapshot of snapshots) {
      const prefix = history.slice(0, snapshot.length);
      assert.deepEqual(snapshot.fold.attributes(prefix),
        workflowVersioningSearchAttributesFromHistory(prefix, sizeLimit, resetPointLimit),
        `iteration ${iteration}: a clone taken after ${snapshot.length} events changed when the copy continued`);
    }
  }
  assert.ok(prefixes > 1_000);
});
