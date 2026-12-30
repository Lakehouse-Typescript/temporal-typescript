import { temporal } from '../temporal-proto.js';
import type { temporal as Temporal } from '@temporalio/proto';
import { WorkflowHistoryConflictError } from '../error-definitions.js';

export const EventType = temporal.api.enums.v1.EventType;
export const ExecutionStatus = temporal.api.enums.v1.WorkflowExecutionStatus;

export function timestamp(milliseconds = Date.now()): { seconds: number; nanos: number } {
  const seconds = Math.floor(milliseconds / 1000);
  return { seconds, nanos: (milliseconds - seconds * 1000) * 1_000_000 };
}

export function durationMilliseconds(value: { seconds?: unknown; nanos?: number | null } | null | undefined): number {
  if (!value) return 0;
  return Number(value.seconds ?? 0) * 1000 + Number(value.nanos ?? 0) / 1_000_000;
}

export function historyEvent(
  eventId: number,
  eventType: number,
  attributeName: string,
  attributes: Record<string, unknown>,
  time = Date.now(),
  options: { workerMayIgnore?: boolean; userMetadata?: unknown; links?: readonly unknown[] | null | undefined } = {},
): Uint8Array {
  const HistoryEvent = temporal.api.history.v1.HistoryEvent;
  const event = HistoryEvent.create({
    eventId,
    eventType,
    eventTime: timestamp(time),
    ...(options.workerMayIgnore ? { workerMayIgnore: true } : {}),
    ...(options.userMetadata == null ? {} : { userMetadata: options.userMetadata }),
    ...(options.links?.length ? { links: options.links } : {}),
    [attributeName]: attributes,
  } as unknown as Temporal.api.history.v1.HistoryEvent.$Properties);
  return HistoryEvent.encode(event).finish();
}

export function decodeHistoryEvent(data: Uint8Array): Temporal.api.history.v1.HistoryEvent {
  return temporal.api.history.v1.HistoryEvent.decode(data);
}

export type HistoryEventDecoder = (data: Uint8Array) => ReturnType<typeof decodeHistoryEvent>;

function historyEventVersionValue(value: unknown): bigint {
  let version: bigint;
  try {
    version = BigInt((value as { toString?: () => string } | null | undefined)?.toString?.() ?? '0');
  } catch {
    throw new TypeError('History event version is invalid');
  }
  if (version < 0n) throw new RangeError('History event version must be non-negative');
  return version;
}

export function historyEventVersion(
  data: Uint8Array,
  decodedEvent?: ReturnType<typeof decodeHistoryEvent>,
): bigint {
  return historyEventVersionValue((decodedEvent ?? decodeHistoryEvent(data)).version);
}

export function historyVersionHistoryItems(events: readonly Uint8Array[]): Array<{ eventId: bigint; version: bigint }> {
  const items: Array<{ eventId: bigint; version: bigint }> = [];
  let previousVersion: bigint | undefined;
  let previousEventId: bigint | undefined;
  for (const data of events) {
    const event = decodeHistoryEvent(data);
    const eventId = BigInt(event.eventId?.toString() ?? '0');
    const version = historyEventVersionValue(event.version);
    if (eventId < 1n || (previousEventId !== undefined && eventId !== previousEventId + 1n)) {
      throw new RangeError('History version history requires a contiguous event sequence');
    }
    if (previousVersion !== undefined && version !== previousVersion) {
      if (version < previousVersion) throw new RangeError('History event versions must be non-decreasing');
      items.push({ eventId: previousEventId!, version: previousVersion });
    }
    previousVersion = version;
    previousEventId = eventId;
  }
  if (previousVersion !== undefined && previousEventId !== undefined) {
    items.push({ eventId: previousEventId, version: previousVersion });
  }
  return items;
}

export function historyEventWithId(data: Uint8Array, eventId: number): Uint8Array {
  if (!Number.isSafeInteger(eventId) || eventId < 0) {
    throw new RangeError('History event ID must be a non-negative safe integer');
  }
  const event = decodeHistoryEvent(data);
  if (Number(event.eventId ?? 0) === eventId) return Uint8Array.from(data);
  return temporal.api.history.v1.HistoryEvent.encode({
    ...event,
    eventId,
  } as unknown as Parameters<typeof temporal.api.history.v1.HistoryEvent.encode>[0]).finish();
}

/** Assigns History IDs to a buffered batch and repairs activity outcomes that reference a start in that batch. */
export function historyEventsWithIds(events: readonly Uint8Array[], firstEventId: number): Uint8Array[] {
  const lastEventId = firstEventId + events.length - 1;
  if (!Number.isSafeInteger(firstEventId) || firstEventId < 0 ||
    events.length > 0 && !Number.isSafeInteger(lastEventId)) {
    throw new RangeError('History event IDs must be non-negative safe integers');
  }
  const startedEventIds = new Map<number, number>();
  return events.map((data, index) => {
    const event = decodeHistoryEvent(data);
    const eventId = firstEventId + index;
    const eventFields = event as unknown as Record<string, unknown>;
    if (Number(event.eventType) === EventType.EVENT_TYPE_ACTIVITY_TASK_STARTED) {
      const attributes = eventFields.activityTaskStartedEventAttributes as Record<string, unknown> | undefined;
      const scheduledEventId = Number(attributes?.scheduledEventId ?? 0);
      if (Number.isSafeInteger(scheduledEventId) && scheduledEventId > 0) {
        startedEventIds.set(scheduledEventId, eventId);
      }
    } else {
      const outcomeAttributeName = Number(event.eventType) === EventType.EVENT_TYPE_ACTIVITY_TASK_COMPLETED
        ? 'activityTaskCompletedEventAttributes'
        : Number(event.eventType) === EventType.EVENT_TYPE_ACTIVITY_TASK_FAILED
          ? 'activityTaskFailedEventAttributes'
          : Number(event.eventType) === EventType.EVENT_TYPE_ACTIVITY_TASK_TIMED_OUT
            ? 'activityTaskTimedOutEventAttributes'
            : Number(event.eventType) === EventType.EVENT_TYPE_ACTIVITY_TASK_CANCELED
              ? 'activityTaskCanceledEventAttributes' : undefined;
      const attributes = outcomeAttributeName
        ? eventFields[outcomeAttributeName] as Record<string, unknown> | undefined
        : undefined;
      const scheduledEventId = Number(attributes?.scheduledEventId ?? 0);
      const startedEventId = startedEventIds.get(scheduledEventId);
      if (attributes && startedEventId !== undefined) attributes.startedEventId = startedEventId;
    }
    eventFields.eventId = eventId;
    return temporal.api.history.v1.HistoryEvent.encode(
      event as unknown as Parameters<typeof temporal.api.history.v1.HistoryEvent.encode>[0],
    ).finish();
  });
}

export type WorkflowTaskHistoryState = 'none' | 'scheduled' | 'started';

export interface WorkflowTaskHistorySummary {
  workflowTaskState: WorkflowTaskHistoryState;
  startDelayDeadline?: number;
}

export interface WorkflowQueryTaskPolicySummary {
  throughEventId: number;
  workflowTaskState: WorkflowTaskHistoryState;
  pendingFirstWorkflowTaskBackoff: boolean;
  historyReadVersion?: string;
}

export function workflowTaskHistoryState(events: readonly Uint8Array[]): WorkflowTaskHistoryState {
  for (let index = events.length - 1; index >= 0; index -= 1) {
    const eventType = historyEventType(events[index]!);
    if (eventType === EventType.EVENT_TYPE_WORKFLOW_TASK_SCHEDULED) return 'scheduled';
    if (eventType === EventType.EVENT_TYPE_WORKFLOW_TASK_STARTED) return 'started';
    if (eventType === EventType.EVENT_TYPE_WORKFLOW_TASK_COMPLETED ||
      eventType === EventType.EVENT_TYPE_WORKFLOW_TASK_FAILED ||
      eventType === EventType.EVENT_TYPE_WORKFLOW_TASK_TIMED_OUT) return 'none';
  }
  return 'none';
}

export interface WorkflowTaskHistorySnapshot {
  workflowTaskState: WorkflowTaskHistoryState;
  latestScheduledEvent: Uint8Array | undefined;
  latestStartedEvent: Uint8Array | undefined;
  latestStartedAttempt: number | undefined;
}

export function workflowTaskHistorySnapshot(
  events: readonly Uint8Array[],
  options: { includeLatestStartedAttempt?: boolean } = {},
): WorkflowTaskHistorySnapshot {
  const includeLatestStartedAttempt = options.includeLatestStartedAttempt !== false;
  let workflowTaskState: WorkflowTaskHistoryState = 'none';
  let workflowTaskStateFound = false;
  let latestScheduledEvent: Uint8Array | undefined;
  let latestStartedEvent: Uint8Array | undefined;
  let latestStartedScheduledEventId: number | undefined;
  let latestStartedAttempt: number | undefined = includeLatestStartedAttempt ? 1 : undefined;
  let latestStartedAttemptFound = !includeLatestStartedAttempt;

  for (let index = events.length - 1; index >= 0; index -= 1) {
    const data = events[index]!;
    const eventType = historyEventType(data);
    if (!latestScheduledEvent && eventType === EventType.EVENT_TYPE_WORKFLOW_TASK_SCHEDULED) {
      latestScheduledEvent = data;
    }
    if (!latestStartedEvent && eventType === EventType.EVENT_TYPE_WORKFLOW_TASK_STARTED) {
      latestStartedEvent = data;
      if (includeLatestStartedAttempt) {
        latestStartedScheduledEventId = Number(
          eventAttributes(data, 'workflowTaskStartedEventAttributes')?.scheduledEventId ?? 0,
        );
        latestStartedAttemptFound = !Number.isFinite(latestStartedScheduledEventId) || latestStartedScheduledEventId === 0;
      }
    } else if (includeLatestStartedAttempt && latestStartedEvent && !latestStartedAttemptFound &&
      historyEventId(data) === latestStartedScheduledEventId) {
      const attributes = eventAttributes(data, 'workflowTaskScheduledEventAttributes');
      latestStartedAttempt = Math.max(1, Number(attributes?.attempt ?? 1));
      latestStartedAttemptFound = true;
    }

    if (!workflowTaskStateFound) {
      if (eventType === EventType.EVENT_TYPE_WORKFLOW_TASK_SCHEDULED) {
        workflowTaskState = 'scheduled';
        workflowTaskStateFound = true;
      } else if (eventType === EventType.EVENT_TYPE_WORKFLOW_TASK_STARTED) {
        workflowTaskState = 'started';
        workflowTaskStateFound = true;
      } else if (eventType === EventType.EVENT_TYPE_WORKFLOW_TASK_COMPLETED ||
        eventType === EventType.EVENT_TYPE_WORKFLOW_TASK_FAILED ||
        eventType === EventType.EVENT_TYPE_WORKFLOW_TASK_TIMED_OUT) {
        workflowTaskStateFound = true;
      }
    }

    if (workflowTaskStateFound && latestScheduledEvent && latestStartedEvent && latestStartedAttemptFound) break;
  }

  if (includeLatestStartedAttempt && latestStartedScheduledEventId === 0) {
    const scheduled = events.find(data => historyEventId(data) === 0);
    if (scheduled) {
      const attributes = eventAttributes(scheduled, 'workflowTaskScheduledEventAttributes');
      latestStartedAttempt = Math.max(1, Number(attributes?.attempt ?? 1));
    }
  }

  return { workflowTaskState, latestScheduledEvent, latestStartedEvent, latestStartedAttempt };
}

/** The first Workflow Task backoff while the run has not scheduled any Workflow Task yet. */
export function pendingFirstWorkflowTaskBackoff(
  history: readonly Uint8Array[],
): { startedEvent: Uint8Array; backoffMs: number } | undefined {
  if (history.some(data => historyEventType(data) === EventType.EVENT_TYPE_WORKFLOW_TASK_SCHEDULED)) {
    return undefined;
  }
  const startedEvent = history.find(data => historyEventId(data) === 1);
  if (!startedEvent) return undefined;
  const backoffMs = durationMilliseconds(
    eventAttributes(startedEvent, 'workflowExecutionStartedEventAttributes')?.firstWorkflowTaskBackoff,
  );
  return backoffMs > 0 ? { startedEvent, backoffMs } : undefined;
}

const workflowExecutionTerminalEventTypes = new Set([
  EventType.EVENT_TYPE_WORKFLOW_EXECUTION_COMPLETED,
  EventType.EVENT_TYPE_WORKFLOW_EXECUTION_FAILED,
  EventType.EVENT_TYPE_WORKFLOW_EXECUTION_CANCELED,
  EventType.EVENT_TYPE_WORKFLOW_EXECUTION_TERMINATED,
  EventType.EVENT_TYPE_WORKFLOW_EXECUTION_TIMED_OUT,
  EventType.EVENT_TYPE_WORKFLOW_EXECUTION_CONTINUED_AS_NEW,
]);

export function workflowHistoryClosesExecution(events: readonly Uint8Array[]): boolean {
  return events.some(event => workflowExecutionTerminalEventTypes.has(historyEventType(event)));
}

const workflowTaskInputHistoryEventTypes = new Set([
  EventType.EVENT_TYPE_WORKFLOW_EXECUTION_SIGNALED,
  EventType.EVENT_TYPE_EXTERNAL_WORKFLOW_EXECUTION_SIGNALED,
  EventType.EVENT_TYPE_SIGNAL_EXTERNAL_WORKFLOW_EXECUTION_FAILED,
  EventType.EVENT_TYPE_WORKFLOW_EXECUTION_CANCEL_REQUESTED,
  EventType.EVENT_TYPE_EXTERNAL_WORKFLOW_EXECUTION_CANCEL_REQUESTED,
  EventType.EVENT_TYPE_REQUEST_CANCEL_EXTERNAL_WORKFLOW_EXECUTION_FAILED,
  EventType.EVENT_TYPE_TIMER_FIRED,
  EventType.EVENT_TYPE_START_CHILD_WORKFLOW_EXECUTION_FAILED,
  EventType.EVENT_TYPE_CHILD_WORKFLOW_EXECUTION_STARTED,
  EventType.EVENT_TYPE_CHILD_WORKFLOW_EXECUTION_COMPLETED,
  EventType.EVENT_TYPE_CHILD_WORKFLOW_EXECUTION_FAILED,
  EventType.EVENT_TYPE_CHILD_WORKFLOW_EXECUTION_TIMED_OUT,
  EventType.EVENT_TYPE_CHILD_WORKFLOW_EXECUTION_CANCELED,
  EventType.EVENT_TYPE_CHILD_WORKFLOW_EXECUTION_TERMINATED,
  EventType.EVENT_TYPE_NEXUS_OPERATION_STARTED,
  EventType.EVENT_TYPE_NEXUS_OPERATION_COMPLETED,
  EventType.EVENT_TYPE_NEXUS_OPERATION_FAILED,
  EventType.EVENT_TYPE_NEXUS_OPERATION_TIMED_OUT,
  EventType.EVENT_TYPE_NEXUS_OPERATION_CANCELED,
  EventType.EVENT_TYPE_NEXUS_OPERATION_CANCEL_REQUEST_COMPLETED,
  EventType.EVENT_TYPE_NEXUS_OPERATION_CANCEL_REQUEST_FAILED,
  EventType.EVENT_TYPE_WORKFLOW_EXECUTION_UPDATE_ADMITTED,
  EventType.EVENT_TYPE_ACTIVITY_TASK_COMPLETED,
  EventType.EVENT_TYPE_ACTIVITY_TASK_FAILED,
  EventType.EVENT_TYPE_ACTIVITY_TASK_TIMED_OUT,
  EventType.EVENT_TYPE_ACTIVITY_TASK_CANCELED,
]);

// Some service events are not workflow inputs but still must follow an in-flight workflow task in history.
const workflowTaskBufferableHistoryEventTypes = new Set([
  ...workflowTaskInputHistoryEventTypes,
  EventType.EVENT_TYPE_WORKFLOW_EXECUTION_OPTIONS_UPDATED,
  EventType.EVENT_TYPE_WORKFLOW_EXECUTION_TIME_SKIPPING_TRANSITIONED,
  EventType.EVENT_TYPE_WORKFLOW_EXECUTION_PAUSED,
  EventType.EVENT_TYPE_WORKFLOW_EXECUTION_UNPAUSED,
]);

const completedWorkflowTaskEventTypes = new Set([
  EventType.EVENT_TYPE_WORKFLOW_TASK_COMPLETED,
  EventType.EVENT_TYPE_WORKFLOW_TASK_FAILED,
  EventType.EVENT_TYPE_WORKFLOW_TASK_TIMED_OUT,
]);

export function isWorkflowTaskInputHistoryEvent(eventData: Uint8Array): boolean {
  return isWorkflowTaskInputHistoryEventType(historyEventType(eventData));
}

export function isWorkflowTaskInputHistoryEventType(eventType: number): boolean {
  return workflowTaskInputHistoryEventTypes.has(eventType);
}

export function isWorkflowTaskBufferableHistoryBatch(events: readonly Uint8Array[]): boolean {
  if (events.length === 0) return false;
  let hasBufferableEvent = false;
  for (const eventData of events) {
    const eventType = historyEventType(eventData);
    if (completedWorkflowTaskEventTypes.has(eventType) || workflowExecutionTerminalEventTypes.has(eventType)) return false;
    if (workflowTaskBufferableHistoryEventTypes.has(eventType)) hasBufferableEvent = true;
  }
  return hasBufferableEvent;
}

/**
 * Buffering removes the original event IDs. Check the append position first so a handler that planned
 * a new workflow task before another worker started one must rebuild its events and tasks together.
 */
export function assertBufferedHistoryPosition(events: readonly Uint8Array[], nextEventId: number): void {
  const firstEventId = historyEventId(events[0]!);
  if (firstEventId !== nextEventId) throw new WorkflowHistoryConflictError(nextEventId, firstEventId);
}

export function byteArrayListsEqual(left: readonly Uint8Array[], right: readonly Uint8Array[]): boolean {
  return left.length === right.length && left.every((value, index) => {
    const other = right[index];
    return value.length === other?.length && value.every((byte, byteIndex) => byte === other[byteIndex]);
  });
}

export function historyEventWithVersion(
  data: Uint8Array,
  version: number | bigint,
  decodedEvent?: ReturnType<typeof decodeHistoryEvent>,
): Uint8Array {
  const targetVersion = typeof version === 'bigint'
    ? version
    : Number.isSafeInteger(version) && version >= 0 ? BigInt(version) : -1n;
  if (targetVersion < 0n) throw new RangeError('History event version must be a non-negative safe integer');
  const event = decodedEvent ?? decodeHistoryEvent(data);
  if (historyEventVersionValue(event.version) === targetVersion) return Uint8Array.from(data);
  return temporal.api.history.v1.HistoryEvent.encode({
    ...event,
    version: targetVersion.toString(),
  } as unknown as Parameters<typeof temporal.api.history.v1.HistoryEvent.encode>[0]).finish();
}

export function assertHistoryEventVersionsNonDecreasing(
  events: readonly Uint8Array[],
  previousVersion?: number | bigint,
  decodeEvent: HistoryEventDecoder = decodeHistoryEvent,
): void {
  let lastVersion: bigint | undefined;
  if (previousVersion !== undefined) {
    lastVersion = typeof previousVersion === 'bigint'
      ? previousVersion
      : Number.isSafeInteger(previousVersion) && previousVersion >= 0 ? BigInt(previousVersion) : -1n;
    if (lastVersion < 0n) throw new RangeError('Previous History event version is invalid');
  }
  for (const data of events) {
    const version = historyEventVersionValue(decodeEvent(data).version);
    if (lastVersion !== undefined && version < lastVersion) {
      throw new RangeError('Workflow History event versions cannot move backward');
    }
    lastVersion = version;
  }
}

export function historyEventsForWorkflowStart(
  events: Uint8Array[],
  currentVersion: number | bigint,
  newEventVersionStartId?: number,
  startVersion?: number | null,
): Uint8Array[] {
  const targetCurrentVersion = typeof currentVersion === 'bigint'
    ? currentVersion
    : Number.isSafeInteger(currentVersion) && currentVersion >= 0 ? BigInt(currentVersion) : -1n;
  if (targetCurrentVersion < 0n) throw new RangeError('Current workflow event version is invalid');
  if (newEventVersionStartId !== undefined &&
    (!Number.isSafeInteger(newEventVersionStartId) || newEventVersionStartId < 1 || newEventVersionStartId > events.length)) {
    throw new RangeError('New History event version start ID is invalid');
  }
  if (startVersion !== undefined && startVersion !== null &&
    (!Number.isSafeInteger(startVersion) || startVersion < 0)) {
    throw new RangeError('Workflow start failover version must be a non-negative safe integer');
  }
  let newHistoryVersion = targetCurrentVersion;
  if (newEventVersionStartId !== undefined && targetCurrentVersion === 0n) {
    for (const data of events) {
      const event = decodeHistoryEvent(data);
      if (BigInt(event.eventId?.toString() ?? '0') !== BigInt(newEventVersionStartId - 1)) continue;
      const previousVersion = historyEventVersion(data, event);
      newHistoryVersion = previousVersion === 0n && startVersion !== undefined && startVersion !== null
        ? BigInt(startVersion) : previousVersion;
      break;
    }
  }
  const versionedEvents = events.map(data => {
    let targetVersion = newHistoryVersion;
    let event: ReturnType<typeof decodeHistoryEvent> | undefined;
    if (newEventVersionStartId !== undefined) {
      event = decodeHistoryEvent(data);
      if (BigInt(event.eventId?.toString() ?? '0') < BigInt(newEventVersionStartId)) {
        const existingVersion = historyEventVersion(data, event);
        targetVersion = existingVersion === 0n && startVersion !== undefined && startVersion !== null
          ? BigInt(startVersion) : existingVersion;
      }
    }
    return historyEventWithVersion(data, targetVersion, event);
  });
  assertHistoryEventVersionsNonDecreasing(versionedEvents);
  return versionedEvents;
}

export function historyEventVersionNumber(
  data: Uint8Array,
  decodedEvent?: ReturnType<typeof decodeHistoryEvent>,
): number | undefined {
  const version = historyEventVersionValue((decodedEvent ?? decodeHistoryEvent(data)).version);
  if (version > BigInt(Number.MAX_SAFE_INTEGER)) return undefined;
  return Number(version);
}

/** Field numbers of `temporal.api.history.v1.HistoryEvent` read by `historyEventHeader`. */
const historyEventIdField = 1;
const historyEventTypeField = 3;

/** Reads a varint at `offset`; returns undefined if it is truncated or exceeds 2^53. */
function readVarint(data: Uint8Array, offset: number): [value: number, next: number] | undefined {
  let value = 0;
  let scale = 1;
  for (let index = offset; index < data.length && index < offset + 10; index++) {
    const byte = data[index]!;
    value += (byte & 0x7f) * scale;
    if (byte < 0x80) return value <= Number.MAX_SAFE_INTEGER ? [value, index + 1] : undefined;
    scale *= 128;
  }
  return undefined;
}

export interface HistoryEventHeader {
  readonly eventId: number;
  readonly eventType: number;
}

/**
 * Headers of event byte arrays that are shared and never written (the History read cache records the events it
 * holds, which every read of that run hands out again), so scanning a cached History does not parse each event anew.
 */
const rememberedHeaders = new WeakMap<Uint8Array, HistoryEventHeader>();

/**
 * Records `header` (as parsed from `data` by historyEventHeader) for later reads of the same array. Only for event
 * bytes nobody writes to; the History read cache calls this for the events it caches.
 */
export function rememberHistoryEventHeader(data: Uint8Array, header: HistoryEventHeader): void {
  rememberedHeaders.set(data, Object.isFrozen(header) ? header : Object.freeze({ ...header }));
}

/**
 * Reads a history event's ID and type from its wire encoding without decoding its attributes. Workflow task
 * processing scans whole histories for events of a given type, and a full protobuf decode of every event made those
 * scans the largest per-operation cost. Fields are scanned to the end, so a repeated field resolves as protobuf
 * does (the last occurrence wins); anything unexpected falls back to a full decode. Headers recorded with
 * rememberHistoryEventHeader are returned without parsing.
 */
export function historyEventHeader(data: Uint8Array): HistoryEventHeader {
  return rememberedHeaders.get(data) ?? parseHistoryEventHeader(data);
}

/**
 * The attributes of an activity attempt's closing event, whichever of completed, failed, timed out or canceled it is.
 * Each closing event carries only some of these fields: only failed and timed-out attempts have `retryState` and
 * `failure`.
 */
export type ActivityOutcomeAttributes = Partial<
  Temporal.api.history.v1.IActivityTaskCompletedEventAttributes &
  Temporal.api.history.v1.IActivityTaskFailedEventAttributes &
  Temporal.api.history.v1.IActivityTaskTimedOutEventAttributes &
  Temporal.api.history.v1.IActivityTaskCanceledEventAttributes
>;

/** The attributes of `data` if it is an activity attempt's closing event, otherwise undefined. */
export function activityOutcomeAttributes(
  data: Uint8Array | Temporal.api.history.v1.IHistoryEvent,
): ActivityOutcomeAttributes | undefined {
  const event = data instanceof Uint8Array ? decodeHistoryEvent(data) : data;
  return event.activityTaskCompletedEventAttributes ?? event.activityTaskFailedEventAttributes ??
    event.activityTaskTimedOutEventAttributes ?? event.activityTaskCanceledEventAttributes ?? undefined;
}

interface ActivityScheduleIdentity {
  readonly activityId: string;
  readonly workflowSession: boolean;
}

// Only the History cache's immutable bytes can be reused across reads. Never retain decoded inputs or results.
const rememberedActivitySchedules = new WeakMap<Uint8Array, ActivityScheduleIdentity>();
const rememberedActivityCloses = new WeakMap<Uint8Array, number | null>();

export function activityScheduleIdentity(data: Uint8Array): ActivityScheduleIdentity {
  const remembered = rememberedActivitySchedules.get(data);
  if (remembered) {
    return remembered;
  }
  const attrs = decodeHistoryEvent(data).activityTaskScheduledEventAttributes;
  const identity = {
    activityId: String(attrs?.activityId ?? ''),
    workflowSession: Boolean(attrs?.sessionOptions?.workflowSession),
  };
  if (rememberedHeaders.has(data)) {
    rememberedActivitySchedules.set(data, Object.freeze(identity));
  }
  return identity;
}

/** For an activity outcome, the schedule it closes, or null when another attempt is pending. */
export function closedActivityScheduledEventId(data: Uint8Array, eventType: number): number | null {
  const remembered = rememberedActivityCloses.get(data);
  if (remembered !== undefined) {
    return remembered;
  }
  const attrs = activityOutcomeAttributes(data);
  const retrying = (eventType === EventType.EVENT_TYPE_ACTIVITY_TASK_FAILED ||
    eventType === EventType.EVENT_TYPE_ACTIVITY_TASK_TIMED_OUT) &&
    attrs?.retryState === temporal.api.enums.v1.RetryState.RETRY_STATE_IN_PROGRESS;
  const id = retrying ? null : Number(attrs?.scheduledEventId ?? 0);
  if (rememberedHeaders.has(data)) {
    rememberedActivityCloses.set(data, id);
  }
  return id;
}

const rememberedSignalRequestIds = new WeakMap<Uint8Array, string>();

/**
 * The `requestId` of a WorkflowExecutionSignaled event, or '' for any other event or a signal without one. Signal
 * deduplication checks every event of a run for the request ID, and decoding each one made a signal's cost grow with
 * History length; the answer is remembered for event bytes the History read cache holds (those with a remembered
 * header), which nothing writes to, so a run's events are decoded for this at most once.
 */
export function signalRequestId(data: Uint8Array): string {
  const remembered = rememberedSignalRequestIds.get(data);
  if (remembered !== undefined) return remembered;
  const requestId = historyEventType(data) === EventType.EVENT_TYPE_WORKFLOW_EXECUTION_SIGNALED
    ? String(decodeHistoryEvent(data).workflowExecutionSignaledEventAttributes?.requestId ?? '')
    : '';
  if (rememberedHeaders.has(data)) rememberedSignalRequestIds.set(data, requestId);
  return requestId;
}

// Retain only the ID, never a decoded request or outcome. As with signalRequestId, only the History
// cache's immutable event bytes are safe to key by identity.
const rememberedUpdateIds = new WeakMap<Uint8Array, string>();

function decodedUpdateId(event: Temporal.api.history.v1.HistoryEvent): string {
  switch (event.eventType) {
    case EventType.EVENT_TYPE_WORKFLOW_EXECUTION_UPDATE_ADMITTED:
      return event.workflowExecutionUpdateAdmittedEventAttributes?.request?.meta?.updateId ?? '';
    case EventType.EVENT_TYPE_WORKFLOW_EXECUTION_UPDATE_ACCEPTED:
      return event.workflowExecutionUpdateAcceptedEventAttributes?.protocolInstanceId ?? '';
    case EventType.EVENT_TYPE_WORKFLOW_EXECUTION_UPDATE_REJECTED:
      return event.workflowExecutionUpdateRejectedEventAttributes?.protocolInstanceId ?? '';
    case EventType.EVENT_TYPE_WORKFLOW_EXECUTION_UPDATE_COMPLETED:
      return event.workflowExecutionUpdateCompletedEventAttributes?.meta?.updateId ?? '';
    default:
      return '';
  }
}

function isUpdateEventType(type: number): boolean {
  return type === EventType.EVENT_TYPE_WORKFLOW_EXECUTION_UPDATE_ADMITTED ||
    type === EventType.EVENT_TYPE_WORKFLOW_EXECUTION_UPDATE_ACCEPTED ||
    type === EventType.EVENT_TYPE_WORKFLOW_EXECUTION_UPDATE_REJECTED ||
    type === EventType.EVENT_TYPE_WORKFLOW_EXECUTION_UPDATE_COMPLETED;
}

function readUpdateId(data: Uint8Array, event: Temporal.api.history.v1.HistoryEvent): string {
  const id = decodedUpdateId(event);
  if (rememberedHeaders.has(data)) rememberedUpdateIds.set(data, id);
  return id;
}

/** Read an Update ID without decoding non-Update events or re-decoding cached Updates. */
export function workflowUpdateId(data: Uint8Array, eventType: number): string {
  if (!isUpdateEventType(eventType)) return '';
  return rememberedUpdateIds.get(data) ?? readUpdateId(data, decodeHistoryEvent(data));
}

/** A cold lookup decodes each Update once. Later lookups still get fresh attributes for matches. */
export function decodeUpdateForId(data: Uint8Array, updateId: string): Temporal.api.history.v1.HistoryEvent | undefined {
  if (!isUpdateEventType(historyEventType(data))) return undefined;
  const remembered = rememberedUpdateIds.get(data);
  if (remembered !== undefined) return remembered === updateId ? decodeHistoryEvent(data) : undefined;
  const event = decodeHistoryEvent(data);
  return readUpdateId(data, event) === updateId ? event : undefined;
}

function parseHistoryEventHeader(data: Uint8Array): { eventId: number; eventType: number } {
  let eventId = 0;
  let eventType = 0;
  let offset = 0;
  while (offset < data.length) {
    const tag = readVarint(data, offset);
    if (!tag) return fullyDecodedHeader(data);
    const field = Math.floor(tag[0] / 8);
    offset = tag[1];
    switch (tag[0] & 7) {
      case 0: { // varint
        const value = readVarint(data, offset);
        if (!value) return fullyDecodedHeader(data);
        if (field === historyEventIdField) eventId = value[0];
        else if (field === historyEventTypeField) eventType = value[0];
        offset = value[1];
        break;
      }
      case 1: offset += 8; break; // fixed64
      case 2: { // length-delimited
        const length = readVarint(data, offset);
        if (!length) return fullyDecodedHeader(data);
        offset = length[1] + length[0];
        break;
      }
      case 5: offset += 4; break; // fixed32
      default: return fullyDecodedHeader(data); // groups are not used by HistoryEvent
    }
  }
  return offset === data.length ? { eventId, eventType } : fullyDecodedHeader(data);
}

function fullyDecodedHeader(data: Uint8Array): { eventId: number; eventType: number } {
  const event = decodeHistoryEvent(data);
  return { eventId: Number(event.eventId), eventType: event.eventType };
}

export function historyEventType(data: Uint8Array): number {
  return historyEventHeader(data).eventType;
}

export function historyEventId(data: Uint8Array): number {
  return historyEventHeader(data).eventId;
}

type HistoryEventMessage = Temporal.api.history.v1.HistoryEvent;

/** The names of HistoryEvent's attribute fields, such as `timerStartedEventAttributes`. */
export type HistoryEventAttributeName = Extract<keyof HistoryEventMessage, `${string}EventAttributes`>;

/** The decoded attributes message stored under an attribute field name. */
export type HistoryEventAttributes<Name extends HistoryEventAttributeName> = NonNullable<HistoryEventMessage[Name]>;

/**
 * Decodes `data` and returns the attributes stored under `attributeName`: null or undefined when the event carries
 * other attributes. The result is typed as that attributes message, so a misspelt or nonexistent field is a compile
 * error rather than a silent `undefined`.
 */
export function eventAttributes<Name extends HistoryEventAttributeName>(
  data: Uint8Array,
  attributeName: Name,
): HistoryEventAttributes<Name> | null | undefined {
  return decodeHistoryEvent(data)[attributeName] as HistoryEventAttributes<Name> | null | undefined;
}

/** Returns the successor run ID when a failed or timed-out run will retry. */
export function historyEventRetrySuccessorRunId(data: Uint8Array): string | undefined {
  const event = decodeHistoryEvent(data);
  const attributes = event.eventType === temporal.api.enums.v1.EventType.EVENT_TYPE_WORKFLOW_EXECUTION_FAILED
    ? event.workflowExecutionFailedEventAttributes
    : event.eventType === temporal.api.enums.v1.EventType.EVENT_TYPE_WORKFLOW_EXECUTION_TIMED_OUT
      ? event.workflowExecutionTimedOutEventAttributes
      : undefined;
  if (Number(attributes?.retryState ?? 0) !== temporal.api.enums.v1.RetryState.RETRY_STATE_IN_PROGRESS) return undefined;
  const runId = String(attributes?.newExecutionRunId ?? '');
  return runId || undefined;
}

export function payloads(payloads: unknown): Record<string, unknown> {
  return (payloads ?? { payloads: [] }) as Record<string, unknown>;
}
