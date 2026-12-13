import { temporal } from '../temporal-proto.js';
import type { WorkflowKey } from '../domain.js';
import type { NativeAsyncEventStore } from '../persistence/store.js';
import { EventType, decodeHistoryEvent, eventAttributes, historyEventId, historyEventType } from './events.js';
import {
  DEFAULT_MAX_AUTO_RESET_POINTS,
  DEFAULT_SEARCH_ATTRIBUTE_VALUE_SIZE_LIMIT_BYTES,
  workflowVersioningSearchAttributesFromHistory,
  workflowVersioningSearchAttributeNames,
} from './workflow-versioning-search-attributes.js';

const workflowExecutionInfoEventTypes = new Set<number>([
  EventType.EVENT_TYPE_WORKFLOW_EXECUTION_STARTED,
  EventType.EVENT_TYPE_WORKFLOW_PROPERTIES_MODIFIED,
  EventType.EVENT_TYPE_UPSERT_WORKFLOW_SEARCH_ATTRIBUTES,
  EventType.EVENT_TYPE_WORKFLOW_EXECUTION_OPTIONS_UPDATED,
  EventType.EVENT_TYPE_WORKFLOW_TASK_STARTED,
  EventType.EVENT_TYPE_WORKFLOW_TASK_COMPLETED,
]);

export interface WorkflowExecutionInfoHistory {
  events: Uint8Array[];
  historySizeBytes: number;
}

export async function readWorkflowExecutionInfoHistory(
  store: NativeAsyncEventStore,
  key: WorkflowKey,
  pageSize: number,
  options: { includeEvents?: boolean; countBytes?: boolean } = {},
): Promise<WorkflowExecutionInfoHistory> {
  if (!Number.isSafeInteger(pageSize) || pageSize < 1 || pageSize > 10_000) {
    throw new RangeError('Workflow execution info history page size must be between 1 and 10000');
  }
  const includeEvents = options.includeEvents ?? true;
  const countBytes = options.countBytes ?? true;
  const events: Uint8Array[] = [];
  let historySizeBytes = 0;
  let afterEventId = 0;

  for (;;) {
    const page = await store.listHistoryPage(key, afterEventId, pageSize);
    if (page.length === 0) break;
    let lastEventId = afterEventId;
    for (const event of page) {
      const decoded = decodeHistoryEvent(event);
      const eventId = Number(decoded.eventId ?? 0);
      if (eventId <= lastEventId) {
        throw new Error(`Workflow execution ${key.workflowId}/${key.runId} returned History out of order`);
      }
      lastEventId = eventId;
      if (countBytes) historySizeBytes += event.byteLength;
      if (includeEvents && workflowExecutionInfoEventTypes.has(Number(decoded.eventType ?? 0))) events.push(event);
    }
    afterEventId = lastEventId;
    if (page.length < pageSize) break;
  }

  return { events, historySizeBytes };
}

export function workflowMemoFromHistory(history: Uint8Array[]): Record<string, unknown> | undefined {
  const startedEvent = history.find(data => historyEventId(data) === 1);
  const started = startedEvent ? eventAttributes(startedEvent, 'workflowExecutionStartedEventAttributes') : undefined;
  const fields: Record<string, unknown> = { ...(started?.memo?.fields ?? {}) };
  for (const data of history) {
    if (historyEventType(data) !== EventType.EVENT_TYPE_WORKFLOW_PROPERTIES_MODIFIED) continue;
    const attrs = eventAttributes(data, 'workflowPropertiesModifiedEventAttributes');
    const upsertedFields = attrs?.upsertedMemo?.fields as Record<string, unknown> | undefined;
    for (const [name, value] of Object.entries(upsertedFields ?? {})) {
      const encoded = value
        ? temporal.api.common.v1.Payload.encode(value as Record<string, unknown>).finish()
        : new Uint8Array();
      if (encoded.length === 0) delete fields[name];
      else fields[name] = value;
    }
  }
  return Object.keys(fields).length ? { fields } : undefined;
}

export function workflowSearchAttributesFromHistory(
  history: Uint8Array[],
  reportedProblems?: string[],
  maximumSearchAttributeValueSizeBytes = DEFAULT_SEARCH_ATTRIBUTE_VALUE_SIZE_LIMIT_BYTES,
  maximumAutoResetPoints = DEFAULT_MAX_AUTO_RESET_POINTS,
): Record<string, unknown> | undefined {
  const startedEvent = history.find(data => historyEventId(data) === 1);
  const started = startedEvent ? eventAttributes(startedEvent, 'workflowExecutionStartedEventAttributes') : undefined;
  const indexedFields: Record<string, unknown> = {};
  const applyFields = (fields: Record<string, unknown> | undefined) => {
    for (const [name, value] of Object.entries(fields ?? {})) {
      if (isClearedSearchAttributePayload(value)) delete indexedFields[name];
      else indexedFields[name] = value;
    }
  };
  applyFields(started?.searchAttributes?.indexedFields as Record<string, unknown> | undefined);
  for (const data of history) {
    if (historyEventType(data) !== EventType.EVENT_TYPE_UPSERT_WORKFLOW_SEARCH_ATTRIBUTES) continue;
    const attrs = eventAttributes(data, 'upsertWorkflowSearchAttributesEventAttributes');
    applyFields(attrs?.searchAttributes?.indexedFields as Record<string, unknown> | undefined);
  }
  if (reportedProblems !== undefined) {
    if (reportedProblems.length) {
      indexedFields.TemporalReportedProblems = {
        data: Buffer.from(JSON.stringify(reportedProblems)),
        metadata: { encoding: Buffer.from('json/plain') },
      };
    } else {
      delete indexedFields.TemporalReportedProblems;
    }
  }
  for (const name of workflowVersioningSearchAttributeNames) delete indexedFields[name];
  const versioningAttributes = workflowVersioningSearchAttributesFromHistory(
    history, maximumSearchAttributeValueSizeBytes, maximumAutoResetPoints,
  );
  for (const [name, value] of Object.entries(versioningAttributes)) {
    indexedFields[name] = {
      data: Buffer.from(JSON.stringify(value)),
      metadata: { encoding: Buffer.from('json/plain') },
    };
  }
  return Object.keys(indexedFields).length ? { indexedFields } : undefined;
}

export function isClearedSearchAttributePayload(value: unknown): boolean {
  if (!value || typeof value !== 'object') return false;
  const payload = value as { metadata?: Record<string, unknown>; data?: unknown };
  if (!(payload.data instanceof Uint8Array) || payload.data.byteLength === 0) return true;
  const encodingValue = payload.metadata?.encoding;
  const encoding = encodingValue instanceof Uint8Array
    ? Buffer.from(encodingValue).toString('utf8')
    : String(encodingValue ?? '');
  if (encoding !== 'json/plain') return false;
  try {
    const decoded = JSON.parse(Buffer.from(payload.data).toString('utf8')) as unknown;
    return decoded === null || (Array.isArray(decoded) && decoded.length === 0);
  } catch {
    return false;
  }
}
