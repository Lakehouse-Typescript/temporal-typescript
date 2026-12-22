import type { WorkflowKey, WorkflowUpdateAdmissionRecord } from '../domain.js';
import { EventType, decodeHistoryEvent, type HistoryEventDecoder } from '../history/events.js';
import { compareStringsOrdinal } from '../string-order.js';

export type WorkflowUpdateAdmissionMutation =
  | { kind: 'upsert'; record: WorkflowUpdateAdmissionRecord }
  | { kind: 'delete'; updateId: string };

export interface WorkflowUpdateAdmissionChanges {
  clearWorkflow: boolean;
  mutations: WorkflowUpdateAdmissionMutation[];
}

export function encodeWorkflowShardWorkflowCursor(key: WorkflowKey): string {
  return `k.${Buffer.from(JSON.stringify([key.namespaceId, key.workflowId, key.runId])).toString('base64url')}`;
}

export function decodeWorkflowShardWorkflowCursor(cursor: string | undefined): WorkflowKey | undefined {
  if (cursor === undefined) return undefined;
  if (!cursor.startsWith('k.')) throw new TypeError('Workflow shard cursor has an invalid format');
  let value: unknown;
  try {
    value = JSON.parse(Buffer.from(cursor.slice(2), 'base64url').toString('utf8'));
  } catch {
    throw new TypeError('Workflow shard cursor is invalid');
  }
  if (!Array.isArray(value) || value.length !== 3 || value.some(item => typeof item !== 'string')) {
    throw new TypeError('Workflow shard cursor is invalid');
  }
  return { namespaceId: value[0], workflowId: value[1], runId: value[2] };
}

function updateId(value: unknown): string {
  return typeof value === 'string' ? value : '';
}

function updateTerminal(eventType: number): boolean {
  return eventType === EventType.EVENT_TYPE_WORKFLOW_EXECUTION_UPDATE_ACCEPTED ||
    eventType === EventType.EVENT_TYPE_WORKFLOW_EXECUTION_UPDATE_REJECTED ||
    eventType === EventType.EVENT_TYPE_WORKFLOW_EXECUTION_UPDATE_COMPLETED;
}

function workflowTerminal(eventType: number): boolean {
  return eventType === EventType.EVENT_TYPE_WORKFLOW_EXECUTION_COMPLETED ||
    eventType === EventType.EVENT_TYPE_WORKFLOW_EXECUTION_FAILED ||
    eventType === EventType.EVENT_TYPE_WORKFLOW_EXECUTION_CANCELED ||
    eventType === EventType.EVENT_TYPE_WORKFLOW_EXECUTION_TERMINATED ||
    eventType === EventType.EVENT_TYPE_WORKFLOW_EXECUTION_TIMED_OUT ||
    eventType === EventType.EVENT_TYPE_WORKFLOW_EXECUTION_CONTINUED_AS_NEW;
}

type DecodedHistoryEvent = ReturnType<typeof decodeHistoryEvent>;

function admissionRecord(key: WorkflowKey, event: DecodedHistoryEvent): WorkflowUpdateAdmissionRecord | undefined {
  const attributes = event.workflowExecutionUpdateAdmittedEventAttributes;
  const request = attributes?.request as { meta?: { updateId?: unknown } } | undefined;
  const id = updateId(request?.meta?.updateId);
  const eventId = Number(event.eventId ?? 0);
  const seconds = Number(event.eventTime?.seconds ?? 0);
  const nanos = Number(event.eventTime?.nanos ?? 0);
  // Event times carry nanosecond precision; admissions are stored in whole milliseconds, so a
  // sub-millisecond timestamp is floored rather than rejected (which would drop the admission).
  const admittedAtExact = seconds * 1000 + nanos / 1_000_000;
  const admittedAt = Number.isFinite(admittedAtExact) ? Math.floor(admittedAtExact) : Number.NaN;
  if (!id || !Number.isSafeInteger(eventId) || eventId < 1 || !Number.isSafeInteger(admittedAt) || admittedAt < 0) {
    return undefined;
  }
  return { ...key, updateId: id, admittedEventId: eventId, admittedAt };
}

function terminalUpdateId(event: DecodedHistoryEvent): string {
  if (event.eventType === EventType.EVENT_TYPE_WORKFLOW_EXECUTION_UPDATE_ACCEPTED) {
    return updateId(event.workflowExecutionUpdateAcceptedEventAttributes?.protocolInstanceId);
  }
  if (event.eventType === EventType.EVENT_TYPE_WORKFLOW_EXECUTION_UPDATE_REJECTED) {
    return updateId(event.workflowExecutionUpdateRejectedEventAttributes?.protocolInstanceId);
  }
  return updateId(event.workflowExecutionUpdateCompletedEventAttributes?.meta?.updateId);
}

export function workflowUpdateAdmissionChanges(
  key: WorkflowKey,
  events: readonly Uint8Array[],
  decodeEvent: HistoryEventDecoder = decodeHistoryEvent,
): WorkflowUpdateAdmissionChanges {
  let clearWorkflow = false;
  const updates = new Map<string, WorkflowUpdateAdmissionRecord | null>();
  for (const eventData of events) {
    const event = decodeEvent(eventData);
    if (workflowTerminal(event.eventType)) {
      clearWorkflow = true;
      updates.clear();
      continue;
    }
    if (event.eventType === EventType.EVENT_TYPE_WORKFLOW_EXECUTION_UPDATE_ADMITTED) {
      const record = admissionRecord(key, event);
      if (record) updates.set(record.updateId, record);
    } else if (updateTerminal(event.eventType)) {
      const id = terminalUpdateId(event);
      if (id) updates.set(id, null);
    }
  }
  const mutations: WorkflowUpdateAdmissionMutation[] = [];
  for (const [id, record] of updates) {
    if (record) mutations.push({ kind: 'upsert', record });
    else if (!clearWorkflow) mutations.push({ kind: 'delete', updateId: id });
  }
  return { clearWorkflow, mutations };
}

export function workflowUpdateAdmissionsFromHistory(
  key: WorkflowKey,
  events: readonly Uint8Array[],
): WorkflowUpdateAdmissionRecord[] {
  const admissions = new Map<string, WorkflowUpdateAdmissionRecord>();
  for (const eventData of events) {
    const event = decodeHistoryEvent(eventData);
    if (workflowTerminal(event.eventType)) {
      admissions.clear();
    } else if (event.eventType === EventType.EVENT_TYPE_WORKFLOW_EXECUTION_UPDATE_ADMITTED) {
      const record = admissionRecord(key, event);
      if (record) admissions.set(record.updateId, record);
    } else if (updateTerminal(event.eventType)) {
      const id = terminalUpdateId(event);
      if (id) admissions.delete(id);
    }
  }
  return [...admissions.values()].sort((left, right) =>
    left.admittedAt - right.admittedAt || left.admittedEventId - right.admittedEventId ||
    compareStringsOrdinal(left.updateId, right.updateId));
}
