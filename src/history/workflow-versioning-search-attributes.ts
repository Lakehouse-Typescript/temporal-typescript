import { temporal } from '../temporal-proto.js';
import type { temporal as Temporal } from '@temporalio/proto';
import {
  EventType,
  decodeHistoryEvent,
  durationMilliseconds,
  eventAttributes,
  historyEventId,
  historyEventType,
  timestamp,
} from './events.js';

export const DEFAULT_SEARCH_ATTRIBUTE_VALUE_SIZE_LIMIT_BYTES = 2 * 1024;
export const DEFAULT_MAX_AUTO_RESET_POINTS = 20;
export type SearchAttributeValueSizeLimitProvider = (namespaceName: string) => number;
export type AutoResetPointsLimitProvider = (namespaceName: string) => number;

export const workflowVersioningSearchAttributeNames = [
  'BinaryChecksums',
  'BuildIds',
  'TemporalWorkerDeploymentVersion',
  'TemporalUsedWorkerDeploymentVersions',
  'TemporalWorkflowVersioningBehavior',
  'TemporalWorkerDeployment',
] as const;

export interface WorkflowVersioningSearchAttributes {
  BinaryChecksums?: string[];
  BuildIds?: string[];
  TemporalWorkerDeploymentVersion?: string;
  TemporalUsedWorkerDeploymentVersions?: string[];
  TemporalWorkflowVersioningBehavior?: 'Pinned' | 'AutoUpgrade';
  TemporalWorkerDeployment?: string;
}

interface WorkerDeploymentTarget {
  deploymentName: string;
  buildId: string;
}

function workerDeploymentTargetFromValue(value: unknown, deploymentNameHint = ''): WorkerDeploymentTarget | undefined {
  if (value && typeof value === 'object' && !Array.isArray(value)) {
    const record = value as Record<string, unknown>;
    const deploymentName = String(record.deploymentName ?? record.name ?? deploymentNameHint);
    const buildId = String(record.buildId ?? '');
    return deploymentName && buildId ? { deploymentName, buildId } : undefined;
  }
  const legacy = String(value ?? '');
  if (!legacy) return undefined;
  if (deploymentNameHint && (legacy.startsWith(`${deploymentNameHint}.`) || legacy.startsWith(`${deploymentNameHint}:`))) {
    const buildId = legacy.slice(deploymentNameHint.length + 1);
    return buildId ? { deploymentName: deploymentNameHint, buildId } : undefined;
  }
  const separator = Math.max(legacy.lastIndexOf('.'), legacy.lastIndexOf(':'));
  if (separator > 0 && separator < legacy.length - 1) {
    return { deploymentName: legacy.slice(0, separator), buildId: legacy.slice(separator + 1) };
  }
  return deploymentNameHint ? { deploymentName: deploymentNameHint, buildId: legacy } : undefined;
}

function workerDeploymentVersion(target: WorkerDeploymentTarget): string {
  return `${target.deploymentName}:${target.buildId}`;
}

function versioningBehavior(value: unknown): 'Pinned' | 'AutoUpgrade' | undefined {
  const behavior = temporal.api.enums.v1.VersioningBehavior;
  const numeric = Number(value ?? behavior.VERSIONING_BEHAVIOR_UNSPECIFIED);
  if (numeric === behavior.VERSIONING_BEHAVIOR_PINNED) return 'Pinned';
  if (numeric === behavior.VERSIONING_BEHAVIOR_AUTO_UPGRADE) return 'AutoUpgrade';
  return undefined;
}

function jsonEncodedStringByteLength(value: string): number {
  const encoded = JSON.stringify(value).replace(/[<>&\u2028\u2029]/g, character =>
    `\\u${character.charCodeAt(0).toString(16).padStart(4, '0')}`);
  return Buffer.byteLength(encoded, 'utf8');
}

function limitUsedVersionsValueSize(versions: readonly string[], maximumSizeBytes: number): string[] {
  if (versions.length === 0) return [];
  const encodedValueBytes = versions.map(jsonEncodedStringByteLength);
  let totalBytes = 2 + Math.max(0, versions.length - 1) + encodedValueBytes.reduce((sum, size) => sum + size, 0);
  let firstIndex = 0;
  while (firstIndex < versions.length && totalBytes > maximumSizeBytes) {
    const remainingCount = versions.length - firstIndex;
    totalBytes -= encodedValueBytes[firstIndex]! + (remainingCount > 1 ? 1 : 0);
    firstIndex += 1;
  }
  return versions.slice(firstIndex);
}

function stringListFromSearchAttributes(value: unknown, name: string): string[] | undefined {
  if (!value || typeof value !== 'object') return undefined;
  const fields = (value as Record<string, unknown>).indexedFields;
  if (!fields || typeof fields !== 'object' || Array.isArray(fields)) return undefined;
  const payload = (fields as Record<string, unknown>)[name];
  if (!payload || typeof payload !== 'object') return undefined;
  const record = payload as Record<string, unknown>;
  if (!(record.data instanceof Uint8Array) || record.data.byteLength === 0) return [];
  const metadata = record.metadata && typeof record.metadata === 'object'
    ? record.metadata as Record<string, unknown> : {};
  const rawEncoding = metadata.encoding;
  const encoding = rawEncoding instanceof Uint8Array
    ? Buffer.from(rawEncoding).toString('utf8') : String(rawEncoding ?? '');
  if (encoding !== 'json/plain') return undefined;
  try {
    const decoded = JSON.parse(Buffer.from(record.data).toString('utf8')) as unknown;
    return Array.isArray(decoded) && decoded.every(item => typeof item === 'string')
      ? decoded as string[] : undefined;
  } catch {
    return undefined;
  }
}

function buildIdsFromSearchAttributes(value: unknown): string[] | undefined {
  return stringListFromSearchAttributes(value, 'BuildIds');
}

function binaryChecksumsFromSearchAttributes(value: unknown): string[] | undefined {
  return stringListFromSearchAttributes(value, 'BinaryChecksums');
}

export interface WorkflowAutoResetPoint {
  buildId: string;
  binaryChecksum: string;
  runId: string;
  firstWorkflowTaskCompletedId: number;
  createTime: { seconds: unknown; nanos?: number };
  expireTime?: { seconds: unknown; nanos?: number };
  resettable: boolean;
}

const childWorkflowCompletionTypes = new Set<number>([
  EventType.EVENT_TYPE_START_CHILD_WORKFLOW_EXECUTION_FAILED,
  EventType.EVENT_TYPE_CHILD_WORKFLOW_EXECUTION_COMPLETED,
  EventType.EVENT_TYPE_CHILD_WORKFLOW_EXECUTION_FAILED,
  EventType.EVENT_TYPE_CHILD_WORKFLOW_EXECUTION_CANCELED,
  EventType.EVENT_TYPE_CHILD_WORKFLOW_EXECUTION_TIMED_OUT,
  EventType.EVENT_TYPE_CHILD_WORKFLOW_EXECUTION_TERMINATED,
]);

const externalCancelCompletionTypes = new Set<number>([
  EventType.EVENT_TYPE_REQUEST_CANCEL_EXTERNAL_WORKFLOW_EXECUTION_FAILED,
  EventType.EVENT_TYPE_EXTERNAL_WORKFLOW_EXECUTION_CANCEL_REQUESTED,
]);

const externalSignalCompletionTypes = new Set<number>([
  EventType.EVENT_TYPE_SIGNAL_EXTERNAL_WORKFLOW_EXECUTION_FAILED,
  EventType.EVENT_TYPE_EXTERNAL_WORKFLOW_EXECUTION_SIGNALED,
]);

export function workflowAutoResetPointsFromHistory(
  history: readonly Uint8Array[],
  maximumAutoResetPoints = DEFAULT_MAX_AUTO_RESET_POINTS,
  runId = '',
): WorkflowAutoResetPoint[] {
  const maximum = Math.max(0, Math.trunc(maximumAutoResetPoints));
  if (maximum === 0) return [];
  const startedEvent = history.find(data => historyEventType(data) === EventType.EVENT_TYPE_WORKFLOW_EXECUTION_STARTED);
  const startedAttributes = startedEvent
    ? eventAttributes(startedEvent, 'workflowExecutionStartedEventAttributes') : undefined;
  const startedAt = startedEvent ? durationMilliseconds(decodeHistoryEvent(startedEvent).eventTime) : 0;
  const inheritedPoints = startedAttributes?.prevAutoResetPoints?.points;
  const points: WorkflowAutoResetPoint[] = Array.isArray(inheritedPoints)
    ? inheritedPoints.flatMap((point: Record<string, any>) => {
      const expiresAt = point.expireTime ? durationMilliseconds(point.expireTime) : undefined;
      if (expiresAt !== undefined && expiresAt < startedAt) return [];
      if (!point.createTime) return [];
      return [{
        buildId: String(point.buildId ?? ''),
        binaryChecksum: String(point.binaryChecksum ?? ''),
        runId: String(point.runId ?? ''),
        firstWorkflowTaskCompletedId: Number(point.firstWorkflowTaskCompletedId ?? 0),
        createTime: point.createTime,
        ...(point.expireTime ? { expireTime: point.expireTime } : {}),
        resettable: Boolean(point.resettable),
      }];
    }).slice(-maximum)
    : [];
  const pendingChildren = new Set<number>();
  const pendingExternalCancels = new Set<number>();
  const pendingExternalSignals = new Set<number>();
  let unfinishedPoints: Array<Omit<WorkflowAutoResetPoint, 'resettable'>> = [];
  const flushUnfinishedPoints = (): void => {
    if (unfinishedPoints.length === 0) return;
    const resettable = pendingChildren.size === 0 &&
      pendingExternalCancels.size === 0 && pendingExternalSignals.size === 0;
    for (const point of unfinishedPoints) points.push({ ...point, resettable });
    points.splice(0, Math.max(0, points.length - maximum));
    unfinishedPoints = [];
  };

  for (const eventData of history) {
    const eventType = historyEventType(eventData);
    const eventId = historyEventId(eventData);
    if (eventType === EventType.EVENT_TYPE_WORKFLOW_TASK_SCHEDULED) flushUnfinishedPoints();
    if (eventType === EventType.EVENT_TYPE_START_CHILD_WORKFLOW_EXECUTION_INITIATED) {
      pendingChildren.add(eventId);
    } else if (childWorkflowCompletionTypes.has(eventType)) {
      const attributes = eventAttributes(eventData, eventType === EventType.EVENT_TYPE_START_CHILD_WORKFLOW_EXECUTION_FAILED
        ? 'startChildWorkflowExecutionFailedEventAttributes'
        : eventType === EventType.EVENT_TYPE_CHILD_WORKFLOW_EXECUTION_COMPLETED
          ? 'childWorkflowExecutionCompletedEventAttributes'
          : eventType === EventType.EVENT_TYPE_CHILD_WORKFLOW_EXECUTION_FAILED
            ? 'childWorkflowExecutionFailedEventAttributes'
            : eventType === EventType.EVENT_TYPE_CHILD_WORKFLOW_EXECUTION_CANCELED
              ? 'childWorkflowExecutionCanceledEventAttributes'
              : eventType === EventType.EVENT_TYPE_CHILD_WORKFLOW_EXECUTION_TIMED_OUT
                ? 'childWorkflowExecutionTimedOutEventAttributes'
                : 'childWorkflowExecutionTerminatedEventAttributes');
      pendingChildren.delete(Number(attributes?.initiatedEventId ?? 0));
    } else if (eventType === EventType.EVENT_TYPE_REQUEST_CANCEL_EXTERNAL_WORKFLOW_EXECUTION_INITIATED) {
      pendingExternalCancels.add(eventId);
    } else if (externalCancelCompletionTypes.has(eventType)) {
      const attributes = eventAttributes(eventData, eventType === EventType.EVENT_TYPE_REQUEST_CANCEL_EXTERNAL_WORKFLOW_EXECUTION_FAILED
        ? 'requestCancelExternalWorkflowExecutionFailedEventAttributes'
        : 'externalWorkflowExecutionCancelRequestedEventAttributes');
      pendingExternalCancels.delete(Number(attributes?.initiatedEventId ?? 0));
    } else if (eventType === EventType.EVENT_TYPE_SIGNAL_EXTERNAL_WORKFLOW_EXECUTION_INITIATED) {
      pendingExternalSignals.add(eventId);
    } else if (externalSignalCompletionTypes.has(eventType)) {
      const attributes = eventAttributes(eventData, eventType === EventType.EVENT_TYPE_SIGNAL_EXTERNAL_WORKFLOW_EXECUTION_FAILED
        ? 'signalExternalWorkflowExecutionFailedEventAttributes'
        : 'externalWorkflowExecutionSignaledEventAttributes');
      pendingExternalSignals.delete(Number(attributes?.initiatedEventId ?? 0));
    }
    if (eventType === EventType.EVENT_TYPE_WORKFLOW_TASK_COMPLETED) {
      const attributes = eventAttributes(eventData, 'workflowTaskCompletedEventAttributes');
      const binaryChecksum = String(attributes?.binaryChecksum ?? '');
      const buildId = completedTaskBuildId(eventData);
      const duplicate = [...points, ...unfinishedPoints].some(point =>
        point.binaryChecksum === binaryChecksum && point.buildId === buildId);
      if (!duplicate) {
        const eventTime = decodeHistoryEvent(eventData).eventTime;
        unfinishedPoints.push({
          binaryChecksum,
          buildId,
          runId,
          firstWorkflowTaskCompletedId: eventId,
          createTime: { seconds: eventTime?.seconds ?? 0, nanos: eventTime?.nanos ?? 0 },
        });
      }
    }
  }
  flushUnfinishedPoints();
  return points;
}

export function rolloverAutoResetPoints(
  points: readonly WorkflowAutoResetPoint[],
  previousRunId: string,
  nextRunStartTime: number,
  namespaceRetentionMilliseconds: number,
): WorkflowAutoResetPoint[] {
  const expireTime = timestamp(nextRunStartTime + namespaceRetentionMilliseconds);
  return points.flatMap(point => {
    const existingExpireTime = point.expireTime
      ? durationMilliseconds(point.expireTime) : undefined;
    if (existingExpireTime !== undefined && existingExpireTime < nextRunStartTime) return [];
    return [point.runId === previousRunId ? { ...point, expireTime } : point];
  });
}

function isUnversionedOrAssignedBuildId(value: string): boolean {
  return value === 'unversioned' || value.startsWith('assigned:');
}

function limitBuildIdsValueSize(buildIds: readonly string[], maximumSizeBytes: number): string[] {
  if (buildIds.length === 0) return [];
  const encodedValueBytes = buildIds.map(jsonEncodedStringByteLength);
  let totalBytes = 2 + Math.max(0, buildIds.length - 1) + encodedValueBytes.reduce((sum, size) => sum + size, 0);
  const hasUnversionedOrAssigned = isUnversionedOrAssignedBuildId(buildIds[0]!);
  let values = [...buildIds];
  while (values.length > 0 && totalBytes > maximumSizeBytes) {
    if (values.length === 1) {
      values = [];
    } else if (hasUnversionedOrAssigned) {
      totalBytes -= encodedValueBytes[1]! + 1;
      values = [values[0]!, ...values.slice(2)];
      encodedValueBytes.splice(1, 1);
    } else {
      totalBytes -= encodedValueBytes[0]! + 1;
      values = values.slice(1);
      encodedValueBytes.shift();
    }
  }
  return values;
}

function addBuildIdToSearchAttribute(
  existingValues: readonly string[],
  stamp: Record<string, unknown> | undefined,
  behavior: 'Pinned' | 'AutoUpgrade' | undefined,
  target: WorkerDeploymentTarget | undefined,
  maximumSizeBytes: number,
): string[] {
  const newValues: string[] = [];
  const buildId = String(stamp?.buildId ?? '');
  const useVersioning = Boolean(stamp?.useVersioning);
  if (behavior === undefined) {
    if (!useVersioning) newValues.push('unversioned');
    else if (buildId) newValues.push(`assigned:${buildId}`);
  }
  if (behavior === 'Pinned' && target) newValues.push(`pinned:${workerDeploymentVersion(target)}`);

  const stampedBuildId = stamp
    ? buildId ? `${useVersioning ? 'versioned' : 'unversioned'}:${buildId}` : 'unversioned'
    : '';
  let foundBuildId = false;
  for (const value of existingValues) {
    if (value === stampedBuildId) foundBuildId = true;
    if (!isUnversionedOrAssignedBuildId(value) && !value.startsWith('pinned:')) newValues.push(value);
  }
  if (!foundBuildId && stampedBuildId) newValues.push(stampedBuildId);
  return limitBuildIdsValueSize(newValues, maximumSizeBytes);
}

function pinnedOverrideTarget(override: Record<string, any> | undefined): WorkerDeploymentTarget | undefined {
  if (!override) return undefined;
  const deployment = override.deployment as Record<string, unknown> | undefined;
  const nameHint = String(deployment?.deploymentName ?? deployment?.name ?? deployment?.seriesName ?? '');
  // A decoded override has '' for an unset pinnedVersion, so it is tested for emptiness rather than with `??`.
  return workerDeploymentTargetFromValue(
    override.pinned?.version ?? (override.pinnedVersion ||
      (Number(override.behavior ?? 0) === temporal.api.enums.v1.VersioningBehavior.VERSIONING_BEHAVIOR_PINNED
        ? deployment : undefined)),
    nameHint,
  );
}

function autoUpgradeOverride(override: Record<string, any> | undefined): boolean {
  return Boolean(override && (
    override.override === 'autoUpgrade' || override.autoUpgrade === true ||
    Number(override.behavior ?? 0) === temporal.api.enums.v1.VersioningBehavior.VERSIONING_BEHAVIOR_AUTO_UPGRADE
  ));
}

function completedTaskTargetFromAttributes(
  attributes: Record<string, any> | null | undefined,
): WorkerDeploymentTarget | undefined {
  return workerDeploymentTargetFromValue(
    attributes?.deploymentVersion ?? attributes?.workerDeploymentVersion,
    String(attributes?.workerDeploymentName ?? ''),
  );
}

function completedTaskTarget(eventData: Uint8Array): WorkerDeploymentTarget | undefined {
  return completedTaskTargetFromAttributes(eventAttributes(eventData, 'workflowTaskCompletedEventAttributes'));
}

function completedTaskBuildIdFromAttributes(
  attributes: Record<string, any> | null | undefined,
  target: WorkerDeploymentTarget | undefined,
): string {
  if (target) return target.buildId;
  const deployment = attributes?.deployment as Record<string, unknown> | undefined;
  const stamp = attributes?.workerVersion as Record<string, unknown> | undefined;
  return String(deployment?.buildId ?? stamp?.buildId ?? '');
}

function completedTaskBuildId(eventData: Uint8Array): string {
  const attributes = eventAttributes(eventData, 'workflowTaskCompletedEventAttributes');
  return completedTaskBuildIdFromAttributes(attributes, completedTaskTargetFromAttributes(attributes));
}

function decodedEventAttributes(
  event: Temporal.api.history.v1.HistoryEvent,
  attributeName: string,
): Record<string, any> | undefined {
  return (event as unknown as Record<string, Record<string, any> | undefined>)[attributeName];
}

/** The parts of an auto-reset point the BinaryChecksums search attribute depends on. */
interface ResetPointIdentity {
  readonly binaryChecksum: string;
  readonly buildId: string;
}

/**
 * workflowVersioningSearchAttributesFromHistory as a pass that can stop after any event and continue later: `add`
 * folds in the next event, `attributes` returns what that function returns for the events added so far, and `clone`
 * copies the state. A store keeps a fold per run so a workflow task completion folds only the events it appends
 * instead of reading and folding the run's whole History again.
 *
 * Each event is decoded at most once. BinaryChecksums follows workflowAutoResetPointsFromHistory but keeps only each
 * point's binary checksum and Build ID, the parts the search attribute and its duplicate check use. That function
 * takes the inherited points from the run's first WorkflowExecutionStarted event before it folds any event; one pass
 * matches it only when that event comes first, as it does in every run. A fold that meets it later reports
 * `needsWholeHistory`, and `attributes` then needs the whole History to compute BinaryChecksums the original way.
 */
export class WorkflowVersioningSearchAttributeFold {
  private readonly maximumResetPoints: number;
  private eventCount = 0;
  private hasPrevAutoResetPoints = false;
  private overridePinnedTarget: WorkerDeploymentTarget | undefined;
  private overrideAutoUpgrade = false;
  private inheritedPinnedTarget: WorkerDeploymentTarget | undefined;
  private inheritedAutoUpgradeTarget: WorkerDeploymentTarget | undefined;
  private hasInheritedAutoUpgrade = false;
  private hasCompletedTask = false;
  private hasVersioningOverrideUpdate = false;
  private latestCompletedBehavior: 'Pinned' | 'AutoUpgrade' | undefined;
  private latestCompletedTarget: WorkerDeploymentTarget | undefined;
  private latestCompletedBuildTarget: WorkerDeploymentTarget | undefined;
  private usedVersions = new Set<string>();
  private usedVersionsBytes = 0;
  private buildIds: readonly string[] = [];
  private binaryChecksums: readonly string[] = [];
  private resetPointsStarted = false;
  private resetPointsOutOfOrder = false;
  private resetPoints: ResetPointIdentity[] = [];
  private unfinishedResetPoints: ResetPointIdentity[] = [];

  constructor(
    readonly maximumSearchAttributeValueSizeBytes = DEFAULT_SEARCH_ATTRIBUTE_VALUE_SIZE_LIMIT_BYTES,
    readonly maximumAutoResetPoints = DEFAULT_MAX_AUTO_RESET_POINTS,
  ) {
    this.maximumResetPoints = Math.max(0, Math.trunc(maximumAutoResetPoints));
  }

  /** Whether `attributes` needs the whole History (the run's WorkflowExecutionStarted event was not its first). */
  get needsWholeHistory(): boolean {
    return this.resetPointsOutOfOrder;
  }

  /** Approximate retained bytes for persistence cache budgeting. */
  estimatedMemoryBytes(): number {
    const stringBytes = (value: string): number => Buffer.byteLength(value, 'utf8') + 16;
    const targetBytes = (target: WorkerDeploymentTarget | undefined): number => target
      ? 64 + stringBytes(target.deploymentName) + stringBytes(target.buildId)
      : 0;
    const stringListBytes = (values: readonly string[]): number =>
      values.reduce((total, value) => total + 8 + stringBytes(value), 32);
    const resetPointBytes = (points: readonly ResetPointIdentity[]): number => points.reduce(
      (total, point) => total + 64 + stringBytes(point.binaryChecksum) + stringBytes(point.buildId), 0,
    );
    return 512 + this.usedVersionsBytes + stringListBytes(this.buildIds) + stringListBytes(this.binaryChecksums) +
      targetBytes(this.overridePinnedTarget) + targetBytes(this.inheritedPinnedTarget) +
      targetBytes(this.inheritedAutoUpgradeTarget) + targetBytes(this.latestCompletedTarget) +
      targetBytes(this.latestCompletedBuildTarget) + resetPointBytes(this.resetPoints) +
      resetPointBytes(this.unfinishedResetPoints);
  }

  /** An independent copy: adding events to either leaves the other unchanged. */
  clone(): WorkflowVersioningSearchAttributeFold {
    const copy = Object.assign(
      new WorkflowVersioningSearchAttributeFold(this.maximumSearchAttributeValueSizeBytes, this.maximumAutoResetPoints),
      this,
    );
    copy.usedVersions = new Set(this.usedVersions);
    copy.resetPoints = [...this.resetPoints];
    copy.unfinishedResetPoints = [...this.unfinishedResetPoints];
    return copy;
  }

  add(eventData: Uint8Array): void {
    const isFirstEvent = this.eventCount === 0;
    this.eventCount++;
    switch (historyEventType(eventData)) {
      case EventType.EVENT_TYPE_WORKFLOW_EXECUTION_STARTED:
        this.addExecutionStarted(decodeHistoryEvent(eventData), isFirstEvent);
        return;
      case EventType.EVENT_TYPE_WORKFLOW_EXECUTION_OPTIONS_UPDATED:
        this.addOptionsUpdated(eventAttributes(eventData, 'workflowExecutionOptionsUpdatedEventAttributes'));
        return;
      case EventType.EVENT_TYPE_UPSERT_WORKFLOW_SEARCH_ATTRIBUTES: {
        const attributes = eventAttributes(eventData, 'upsertWorkflowSearchAttributesEventAttributes');
        const updatedBuildIds = buildIdsFromSearchAttributes(attributes?.searchAttributes);
        const updatedBinaryChecksums = binaryChecksumsFromSearchAttributes(attributes?.searchAttributes);
        if (updatedBuildIds !== undefined) this.buildIds = updatedBuildIds;
        if (updatedBinaryChecksums !== undefined) this.binaryChecksums = updatedBinaryChecksums;
        return;
      }
      case EventType.EVENT_TYPE_WORKFLOW_TASK_SCHEDULED:
        this.flushResetPoints();
        return;
      case EventType.EVENT_TYPE_WORKFLOW_TASK_STARTED:
        this.addTaskStarted(eventAttributes(eventData, 'workflowTaskStartedEventAttributes'));
        return;
      case EventType.EVENT_TYPE_WORKFLOW_TASK_COMPLETED:
        this.addTaskCompleted(eventAttributes(eventData, 'workflowTaskCompletedEventAttributes'));
        return;
      default:
        return;
    }
  }

  /**
   * The search attributes workflowVersioningSearchAttributesFromHistory returns for the events added so far.
   * `history` (those same events) is needed only when `needsWholeHistory` is true.
   */
  attributes(history?: readonly Uint8Array[]): WorkflowVersioningSearchAttributes {
    const binaryChecksums = this.hasCompletedTask || this.hasPrevAutoResetPoints
      ? this.resetPointBinaryChecksums(history)
      : [...this.binaryChecksums];
    const buildIds = [...this.buildIds];
    if (!this.hasCompletedTask && !this.hasVersioningOverrideUpdate) {
      return {
        ...(binaryChecksums.length ? { BinaryChecksums: binaryChecksums } : {}),
        ...(buildIds.length ? { BuildIds: buildIds } : {}),
      };
    }

    const pinnedTarget = this.currentPinnedTarget();
    const target = pinnedTarget ?? (this.hasCompletedTask ? this.latestCompletedTarget : undefined);
    const behavior = pinnedTarget
      ? 'Pinned'
      : this.autoUpgrades()
        ? 'AutoUpgrade'
        : this.hasCompletedTask
          ? this.latestCompletedBehavior
          : undefined;
    const effectiveTarget = target ?? (!this.hasCompletedTask ? this.inheritedAutoUpgradeTarget : undefined);
    const limitedUsedVersions = limitUsedVersionsValueSize(
      [...this.usedVersions], this.maximumSearchAttributeValueSizeBytes,
    );
    const maximumBytes = this.maximumSearchAttributeValueSizeBytes;

    return {
      ...(binaryChecksums.length ? { BinaryChecksums: binaryChecksums } : {}),
      ...(buildIds.length ? { BuildIds: buildIds } : {}),
      ...(effectiveTarget && jsonEncodedStringByteLength(workerDeploymentVersion(effectiveTarget)) <= maximumBytes
        ? { TemporalWorkerDeploymentVersion: workerDeploymentVersion(effectiveTarget) } : {}),
      ...(effectiveTarget && jsonEncodedStringByteLength(effectiveTarget.deploymentName) <= maximumBytes
        ? { TemporalWorkerDeployment: effectiveTarget.deploymentName } : {}),
      ...(this.usedVersions.size ? { TemporalUsedWorkerDeploymentVersions: limitedUsedVersions } : {}),
      ...(behavior && jsonEncodedStringByteLength(behavior) <= maximumBytes
        ? { TemporalWorkflowVersioningBehavior: behavior } : {}),
    };
  }

  private setOverride(override: Record<string, any> | null | undefined): void {
    this.overridePinnedTarget = pinnedOverrideTarget(override ?? undefined);
    this.overrideAutoUpgrade = autoUpgradeOverride(override ?? undefined);
  }

  /** The pinned version from the override or, before the first completed task, the inherited one. */
  private currentPinnedTarget(): WorkerDeploymentTarget | undefined {
    return this.overridePinnedTarget ?? (!this.hasCompletedTask ? this.inheritedPinnedTarget : undefined);
  }

  private autoUpgrades(): boolean {
    return this.overrideAutoUpgrade || (!this.hasCompletedTask && this.hasInheritedAutoUpgrade);
  }

  private currentBehavior(pinnedTarget: WorkerDeploymentTarget | undefined): 'Pinned' | 'AutoUpgrade' | undefined {
    if (pinnedTarget) return 'Pinned';
    return this.autoUpgrades() ? 'AutoUpgrade' : this.latestCompletedBehavior;
  }

  private addExecutionStarted(event: Temporal.api.history.v1.HistoryEvent, isFirstEvent: boolean): void {
    const startedAttributes = decodedEventAttributes(event, 'workflowExecutionStartedEventAttributes');
    if (!this.resetPointsStarted) {
      this.resetPointsStarted = true;
      if (isFirstEvent) this.resetPoints = this.inheritedResetPoints(event, startedAttributes);
      else this.resetPointsOutOfOrder = true;
    }
    this.hasPrevAutoResetPoints = Boolean(startedAttributes?.prevAutoResetPoints);
    const override = startedAttributes?.versioningOverride as Record<string, any> | null | undefined;
    this.setOverride(override);
    this.buildIds = buildIdsFromSearchAttributes(startedAttributes?.searchAttributes) ?? [];
    this.binaryChecksums = binaryChecksumsFromSearchAttributes(startedAttributes?.searchAttributes) ?? [];
    const inheritedBuildId = String(startedAttributes?.inheritedBuildId ?? '');
    const sourceVersionStamp = startedAttributes?.sourceVersionStamp as Record<string, unknown> | undefined;
    this.inheritedPinnedTarget = workerDeploymentTargetFromValue(
      startedAttributes?.inheritedPinnedVersion,
      String(startedAttributes?.workerDeploymentName ?? ''),
    );
    const inheritedAutoUpgradeInfo = startedAttributes?.inheritedAutoUpgradeInfo as Record<string, unknown> | undefined;
    this.hasInheritedAutoUpgrade = Boolean(inheritedAutoUpgradeInfo);
    this.inheritedAutoUpgradeTarget = workerDeploymentTargetFromValue(inheritedAutoUpgradeInfo?.sourceDeploymentVersion);
    if (override || this.inheritedPinnedTarget || this.hasInheritedAutoUpgrade) this.hasVersioningOverrideUpdate = true;
    const startPinnedTarget = this.overridePinnedTarget ?? this.inheritedPinnedTarget;
    if (inheritedBuildId || sourceVersionStamp || startPinnedTarget) {
      this.buildIds = addBuildIdToSearchAttribute(
        this.buildIds,
        inheritedBuildId ? { buildId: inheritedBuildId, useVersioning: true } : sourceVersionStamp,
        startPinnedTarget ? 'Pinned' : undefined,
        startPinnedTarget,
        this.maximumSearchAttributeValueSizeBytes,
      );
    }
  }

  private addOptionsUpdated(
    attributes: Temporal.api.history.v1.IWorkflowExecutionOptionsUpdatedEventAttributes | null | undefined,
  ): void {
    if (attributes?.unsetVersioningOverride) {
      this.setOverride(undefined);
      this.hasVersioningOverrideUpdate = true;
    } else if (attributes?.versioningOverride) {
      this.setOverride(attributes.versioningOverride as Record<string, any>);
      this.hasVersioningOverrideUpdate = true;
    }
    if (attributes?.unsetVersioningOverride || attributes?.versioningOverride) {
      const pinnedTarget = this.currentPinnedTarget();
      const behavior = this.currentBehavior(pinnedTarget);
      this.buildIds = addBuildIdToSearchAttribute(
        this.buildIds,
        undefined,
        behavior,
        pinnedTarget ?? (behavior === 'Pinned' ? this.latestCompletedBuildTarget : undefined),
        this.maximumSearchAttributeValueSizeBytes,
      );
    }
  }

  private addTaskStarted(attributes: Temporal.api.history.v1.IWorkflowTaskStartedEventAttributes | null | undefined): void {
    const stamp = attributes?.workerVersion as Record<string, unknown> | undefined;
    if (!stamp?.useVersioning || !stamp.buildId) return;
    const pinnedTarget = this.currentPinnedTarget();
    const behavior = this.currentBehavior(pinnedTarget);
    this.buildIds = addBuildIdToSearchAttribute(
      this.buildIds,
      stamp,
      behavior,
      pinnedTarget ?? (behavior === 'Pinned' ? this.latestCompletedBuildTarget : undefined),
      this.maximumSearchAttributeValueSizeBytes,
    );
  }

  private addTaskCompleted(
    attributes: Temporal.api.history.v1.IWorkflowTaskCompletedEventAttributes | null | undefined,
  ): void {
    this.hasCompletedTask = true;
    this.latestCompletedBehavior = versioningBehavior(attributes?.versioningBehavior);
    const target = completedTaskTargetFromAttributes(attributes);
    this.latestCompletedTarget = target;
    if (target) {
      this.latestCompletedBuildTarget = target;
      const version = workerDeploymentVersion(target);
      if (!this.usedVersions.has(version)) {
        this.usedVersions.add(version);
        this.usedVersionsBytes += Buffer.byteLength(version, 'utf8') + 96;
      }
    }
    const pinnedTarget = this.currentPinnedTarget();
    const behavior = this.currentBehavior(pinnedTarget);
    this.buildIds = addBuildIdToSearchAttribute(
      this.buildIds,
      attributes?.workerVersion as Record<string, unknown> | undefined,
      behavior,
      pinnedTarget ?? (behavior === 'Pinned' ? target ?? this.latestCompletedBuildTarget : undefined),
      this.maximumSearchAttributeValueSizeBytes,
    );

    const binaryChecksum = String(attributes?.binaryChecksum ?? '');
    const buildId = completedTaskBuildIdFromAttributes(attributes, target);
    const isPoint = (point: ResetPointIdentity): boolean =>
      point.binaryChecksum === binaryChecksum && point.buildId === buildId;
    if (!this.resetPoints.some(isPoint) && !this.unfinishedResetPoints.some(isPoint)) {
      this.unfinishedResetPoints.push({ binaryChecksum, buildId });
    }
  }

  /** workflowAutoResetPointsFromHistory's initial points: the run's unexpired inherited points, newest last. */
  private inheritedResetPoints(
    startedEvent: Temporal.api.history.v1.HistoryEvent,
    startedAttributes: Record<string, any> | undefined,
  ): ResetPointIdentity[] {
    const inheritedPoints = startedAttributes?.prevAutoResetPoints?.points as unknown;
    if (!Array.isArray(inheritedPoints)) return [];
    const startedAt = durationMilliseconds(startedEvent.eventTime);
    return (inheritedPoints as Array<Record<string, any>>).flatMap(point => {
      const expiresAt = point.expireTime ? durationMilliseconds(point.expireTime) : undefined;
      if (expiresAt !== undefined && expiresAt < startedAt) return [];
      if (!point.createTime) return [];
      return [{ binaryChecksum: String(point.binaryChecksum ?? ''), buildId: String(point.buildId ?? '') }];
    }).slice(-this.maximumResetPoints);
  }

  private flushResetPoints(): void {
    if (this.unfinishedResetPoints.length === 0) return;
    this.resetPoints.push(...this.unfinishedResetPoints);
    this.resetPoints.splice(0, Math.max(0, this.resetPoints.length - this.maximumResetPoints));
    this.unfinishedResetPoints = [];
  }

  private resetPointBinaryChecksums(history: readonly Uint8Array[] | undefined): string[] {
    if (this.maximumResetPoints === 0) return [];
    let points: readonly ResetPointIdentity[];
    if (this.resetPointsOutOfOrder) {
      if (!history) throw new Error('Versioning search attributes need the whole History when it does not start with WorkflowExecutionStarted');
      points = workflowAutoResetPointsFromHistory(history, this.maximumAutoResetPoints);
    } else {
      const flushed = [...this.resetPoints, ...this.unfinishedResetPoints];
      flushed.splice(0, this.unfinishedResetPoints.length ? Math.max(0, flushed.length - this.maximumResetPoints) : 0);
      points = flushed;
    }
    return points.flatMap(point => point.binaryChecksum ? [point.binaryChecksum] : []);
  }
}

export function workflowVersioningSearchAttributesFromHistory(
  history: readonly Uint8Array[],
  maximumSearchAttributeValueSizeBytes = DEFAULT_SEARCH_ATTRIBUTE_VALUE_SIZE_LIMIT_BYTES,
  maximumAutoResetPoints = DEFAULT_MAX_AUTO_RESET_POINTS,
): WorkflowVersioningSearchAttributes {
  const fold = new WorkflowVersioningSearchAttributeFold(maximumSearchAttributeValueSizeBytes, maximumAutoResetPoints);
  for (const eventData of history) fold.add(eventData);
  return fold.attributes(history);
}

export function workflowVersioningSearchAttributesFromCompletedTask(
  eventData: Uint8Array,
  previouslyUsedVersions: readonly string[] = [],
  previousAttributes: Pick<WorkflowVersioningSearchAttributes,
    'TemporalWorkerDeploymentVersion' | 'TemporalWorkflowVersioningBehavior'> = {},
  maximumSearchAttributeValueSizeBytes = DEFAULT_SEARCH_ATTRIBUTE_VALUE_SIZE_LIMIT_BYTES,
  previouslyUsedBuildIds: readonly string[] = [],
): WorkflowVersioningSearchAttributes {
  const attributes = eventAttributes(eventData, 'workflowTaskCompletedEventAttributes');
  const behavior = versioningBehavior(attributes?.versioningBehavior) ??
    previousAttributes.TemporalWorkflowVersioningBehavior;
  const target = completedTaskTarget(eventData) ?? (
    behavior === 'Pinned'
      ? workerDeploymentTargetFromValue(previousAttributes.TemporalWorkerDeploymentVersion)
      : undefined
  );
  const usedVersions = new Set(previouslyUsedVersions);
  if (target) usedVersions.add(workerDeploymentVersion(target));
  const usedVersionValues = [...usedVersions];
  const limitedUsedVersionValues = limitUsedVersionsValueSize(
    usedVersionValues, maximumSearchAttributeValueSizeBytes,
  );
  const buildIdValues = addBuildIdToSearchAttribute(
    previouslyUsedBuildIds,
    attributes?.workerVersion as Record<string, unknown> | undefined,
    behavior,
    target,
    maximumSearchAttributeValueSizeBytes,
  );
  return {
    ...(buildIdValues.length ? { BuildIds: buildIdValues } : {}),
    ...(target && jsonEncodedStringByteLength(workerDeploymentVersion(target)) <= maximumSearchAttributeValueSizeBytes
      ? { TemporalWorkerDeploymentVersion: workerDeploymentVersion(target) } : {}),
    ...(target && jsonEncodedStringByteLength(target.deploymentName) <= maximumSearchAttributeValueSizeBytes
      ? { TemporalWorkerDeployment: target.deploymentName } : {}),
    ...(usedVersions.size ? { TemporalUsedWorkerDeploymentVersions: limitedUsedVersionValues } : {}),
    ...(behavior && jsonEncodedStringByteLength(behavior) <= maximumSearchAttributeValueSizeBytes
      ? { TemporalWorkflowVersioningBehavior: behavior } : {}),
  };
}

export function workflowVersioningSearchAttributesFromStartedTask(
  eventData: Uint8Array,
  previouslyUsedBuildIds: readonly string[] = [],
  previousAttributes: Pick<WorkflowVersioningSearchAttributes,
    'TemporalWorkerDeploymentVersion' | 'TemporalWorkflowVersioningBehavior'> = {},
  maximumSearchAttributeValueSizeBytes = DEFAULT_SEARCH_ATTRIBUTE_VALUE_SIZE_LIMIT_BYTES,
): Pick<WorkflowVersioningSearchAttributes, 'BuildIds'> {
  const attributes = eventAttributes(eventData, 'workflowTaskStartedEventAttributes');
  const stamp = attributes?.workerVersion as Record<string, unknown> | undefined;
  if (!stamp?.useVersioning || !stamp.buildId) return {};
  const behavior = previousAttributes.TemporalWorkflowVersioningBehavior;
  const target = behavior === 'Pinned'
    ? workerDeploymentTargetFromValue(previousAttributes.TemporalWorkerDeploymentVersion)
    : undefined;
  return {
    BuildIds: addBuildIdToSearchAttribute(
      previouslyUsedBuildIds,
      stamp,
      behavior,
      target,
      maximumSearchAttributeValueSizeBytes,
    ),
  };
}

export function isWorkflowVersioningSearchAttributeEvent(eventData: Uint8Array): boolean {
  return isWorkflowVersioningSearchAttributeEventType(historyEventType(eventData));
}

export function isWorkflowVersioningSearchAttributeEventType(eventType: number): boolean {
  return eventType === EventType.EVENT_TYPE_WORKFLOW_EXECUTION_STARTED ||
    eventType === EventType.EVENT_TYPE_UPSERT_WORKFLOW_SEARCH_ATTRIBUTES ||
    eventType === EventType.EVENT_TYPE_WORKFLOW_TASK_STARTED ||
    eventType === EventType.EVENT_TYPE_WORKFLOW_TASK_COMPLETED ||
    eventType === EventType.EVENT_TYPE_WORKFLOW_EXECUTION_OPTIONS_UPDATED;
}
