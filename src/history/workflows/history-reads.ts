/**
 * GetWorkflowExecutionHistory and GetWorkflowExecutionHistoryReverse: paging (forward and reverse page tokens),
 * long polls for new events, archived history, and the page size bounds.
 *
 * State: owns none. Everything it reads or mutates lives on TemporalWorkflowService and is reached through the host
 * (see WorkflowServiceHost); calls to other components also go through the host, i.e. through the service's
 * delegating methods.
 *
 * Ordering: none; read-only.
 */
import { status } from '@grpc/grpc-js';
import type { temporal as Temporal } from '@temporalio/proto';
import type { NamespaceRecord, WorkflowRecord } from '../../domain.js';
import { decodeHistoryEvent, EventType, historyEventId } from '../events.js';
import { type ApiRequest, RpcError } from '../../transport/grpc.js';
import { boundedPageSize } from '../../transport/page-size.js';
import { historyEventType, isOpenWorkflow, required, timestampMilliseconds } from '../workflow-service-helpers.js';
import { archivedHistoryPage, archivedHistoryPageReverse } from '../archival-service.js';
import type { HistoryArchiver } from '../history-archival.js';
import { remapHistoryEventSearchAttributes } from '../../search-attribute-aliases.js';
import { terminalEvents, workflowStartedSerializationContext } from './workflow-service-support.js';
import {
  assertRunIdFormat,
  decodeHistoryPageToken,
  decodeReverseHistoryPageToken,
  encodeHistoryPageToken,
  encodeReverseHistoryPageToken,
} from './history-page-tokens.js';
import type { WorkflowServiceHost } from './workflow-service-host.js';
import type { ExecutionLookupRequest } from './execution-lookup.js';
import { monotonicNow } from '../../timers.js';

/**
 * GetWorkflowExecutionHistoryRequest, or the reverse request, whose fields are a subset of it. The execution is
 * also read from `workflowExecution`, which neither message has, as ExecutionLookup does.
 */
type GetWorkflowExecutionHistoryRequest =
  ApiRequest<Temporal.api.workflowservice.v1.IGetWorkflowExecutionHistoryRequest> & ExecutionLookupRequest;

/** Members of TemporalWorkflowService that HistoryReads uses; see WorkflowServiceHost. */
export type HistoryReadsHost = Pick<WorkflowServiceHost,
  | 'archival' | 'asyncStore' | 'getNamespaceAsync' | 'historyPageMaxBytes' | 'historyPageMaxEvents' | 'key'
  | 'pollTimeoutMs' | 'resolveExecutionAsync' | 'speculativeWorkflowTaskFor' | 'speculativeWorkflowTasks'
  | 'workflowExecutionKey' | 'workflowTaskScheduledEvent'
>;

export class HistoryReads {
  constructor(private readonly host: HistoryReadsHost) {}

  /** The uncommitted workflow task suffix that Temporal exposes on the final history page. */
  private async transientTaskHistory(record: WorkflowRecord, lastEvent: Uint8Array | undefined): Promise<Uint8Array[]> {
    if (record.status !== 'running') return [];
    const key = this.host.key(record);
    const transient = record.transientWorkflowTask;
    if (transient) {
      return (await this.host.asyncStore.getLeasedWorkflowTask(key, transient.scheduledEventId))?.transientHistory ?? [];
    }
    const speculative = this.host.speculativeWorkflowTaskFor(key);
    if (speculative) return speculative.transientHistory ?? [];
    const queuedSpeculative = this.host.speculativeWorkflowTasks.get(this.host.workflowExecutionKey(key));
    if (queuedSpeculative && !queuedSpeculative.materializing) {
      return [await this.host.workflowTaskScheduledEvent(
        record.nextEventId, record, queuedSpeculative.attempt, undefined, queuedSpeculative.createdAt,
      )];
    }
    const last = lastEvent ?? await this.host.asyncStore.getHistoryEvent(key, record.nextEventId - 1);
    const lastType = last ? historyEventType(last) : undefined;
    if (lastType !== EventType.EVENT_TYPE_WORKFLOW_TASK_FAILED && lastType !== EventType.EVENT_TYPE_WORKFLOW_TASK_TIMED_OUT) {
      return [];
    }
    const task = await this.host.asyncStore.getTaskState(key, record.nextEventId, 'workflow');
    if (task?.state === 'queued' && task.attempt >= 1) {
      return [await this.host.workflowTaskScheduledEvent(record.nextEventId, record, task.attempt + 1, undefined, task.availableAt)];
    }
    // Cassandra publishes the matching task asynchronously. The execution already records its next attempt.
    if ((record.workflowTaskAttempt ?? 0) > 1 && last) {
      const scheduledAt = timestampMilliseconds(decodeHistoryEvent(last).eventTime);
      return [await this.host.workflowTaskScheduledEvent(record.nextEventId, record, record.workflowTaskAttempt, undefined, scheduledAt)];
    }
    return [];
  }

  boundedHistoryPage(events: Uint8Array[], offset: number, maximumEvents: number): Uint8Array[] {
    const page: Uint8Array[] = [];
    let pageBytes = 0;
    const end = Math.min(events.length, offset + Math.min(maximumEvents, this.host.historyPageMaxEvents));
    for (let index = offset; index < end; index++) {
      const event = events[index]!;
      let lengthPrefixBytes = 1;
      for (let remaining = event.byteLength; remaining >= 128; remaining = Math.floor(remaining / 128)) lengthPrefixBytes++;
      const encodedFieldBytes = event.byteLength + lengthPrefixBytes + 1;
      if (page.length > 0 && pageBytes + encodedFieldBytes + 8 > this.host.historyPageMaxBytes) break;
      page.push(event);
      pageBytes += encodedFieldBytes;
    }
    return page;
  }

  async getWorkflowExecutionHistory(
    originalRequest: GetWorkflowExecutionHistoryRequest,
    reverse = false,
    signal?: AbortSignal,
    includeTransient = true,
  ): Promise<unknown> {
    assertRunIdFormat(originalRequest.execution?.runId ?? originalRequest.workflowExecution?.runId);
    // As in Temporal, a forward page token names its run: a request for another run is rejected, and a
    // request for the current run keeps paging the token's run.
    const forwardToken = reverse ? undefined : decodeHistoryPageToken(originalRequest.nextPageToken);
    const reverseToken = reverse ? decodeReverseHistoryPageToken(originalRequest.nextPageToken) : undefined;
    if (!reverse && originalRequest.nextPageToken?.byteLength && !forwardToken) {
      throw new RpcError(status.INVALID_ARGUMENT, 'nextPageToken is invalid');
    }
    if (reverse && originalRequest.nextPageToken?.byteLength && !reverseToken) {
      throw new RpcError(status.INVALID_ARGUMENT, 'nextPageToken is invalid');
    }
    const token = forwardToken ?? reverseToken;
    const filterType = Number(originalRequest.historyEventFilterType ?? 0);
    if (reverseToken && reverseToken.filterType !== filterType) {
      throw new RpcError(status.INVALID_ARGUMENT, 'nextPageToken is invalid');
    }
    const requestedRunId = String(originalRequest.execution?.runId ?? originalRequest.workflowExecution?.runId ?? '');
    if (token && requestedRunId && requestedRunId !== token.runId) {
      throw new RpcError(status.INVALID_ARGUMENT, 'RunId in the request does not match the NextPageToken.');
    }
    const request = token && !requestedRunId
      ? { ...originalRequest, execution: { ...(originalRequest.execution ?? originalRequest.workflowExecution), runId: token.runId } }
      : originalRequest;
    let namespace: NamespaceRecord;
    let initialRecord: WorkflowRecord;
    let archivedHistoryArchiver: HistoryArchiver | undefined;
    try {
      ({ namespace, record: initialRecord } = await this.host.resolveExecutionAsync(request));
    } catch (error) {
      if (!(error instanceof RpcError) || error.code !== status.NOT_FOUND) throw error;
      if (request.skipArchival === true) throw error;
      namespace = await this.host.getNamespaceAsync(request.namespace);
      if (!this.host.archival.archivalEnabled(namespace.historyArchivalState, namespace.historyArchivalUri,
        'TEMPORAL_HISTORY_ARCHIVAL_DIRECTORY')) throw error;
      const workflowId = required(request.execution?.workflowId ?? request.workflowExecution?.workflowId,
        'execution.workflowId');
      const runId = required(request.execution?.runId ?? request.workflowExecution?.runId, 'execution.runId');
      const archiver = this.host.archival.historyArchiverForNamespace(namespace);
      const archivedKey = { namespaceId: namespace.id, workflowId, runId };
      const archived = archiver.getWorkflow
        ? await archiver.getWorkflow(archivedKey)
        : (await archiver.get(archivedKey))?.workflow;
      if (!archived) throw error;
      initialRecord = archived;
      archivedHistoryArchiver = archiver;
    }
    const key = this.host.key(initialRecord);
    let record = initialRecord;
    if (token && (token.namespaceId !== key.namespaceId || token.workflowId !== key.workflowId)) {
      throw new RpcError(status.INVALID_ARGUMENT, 'nextPageToken is invalid');
    }
    const reverseCursorBeforeEventId = reverseToken?.beforeEventId;
    const offset = forwardToken?.offset ?? 0;
    const pageSize = boundedPageSize(request.maximumPageSize, 1_000, 10_000, 'maximumPageSize');
    const storagePaged = !reverse && filterType !== 2;
    const storageReversePaged = reverse && filterType !== 2;
    const reverseBeforeEventId = reverseCursorBeforeEventId ?? (storageReversePaged
      ? Math.max(1, initialRecord.nextEventId - offset)
      : undefined);
    const storageCloseEvent = filterType === 2;
    const filteredHistory = async (): Promise<Uint8Array[]> => {
      const events = archivedHistoryArchiver
        ? (await archivedHistoryArchiver.get(key))?.events ?? []
        : await this.host.asyncStore.listHistory(key);
      const filtered = filterType === 2
        ? events.filter(event => terminalEvents.has(historyEventType(event)))
        : events;
      const ordered = reverse ? [...filtered].reverse() : filtered;
      return reverseBeforeEventId === undefined
        ? ordered
        : ordered.filter(event => historyEventId(event) < reverseBeforeEventId);
    };
    let historyChangeVersion = await this.host.asyncStore.getWorkflowHistoryChangeVersion(key);
    let ordered: Uint8Array[] = [];
    let pageData: Uint8Array[] = [];
    let totalEvents = 0;
    let hasEventsAfterOffset = false;
    let hasMore = false;
    const readHistoryPage = async (): Promise<void> => {
      if (storagePaged) {
        const fetchCount = Math.min(pageSize, this.host.historyPageMaxEvents) + 1;
        ordered = archivedHistoryArchiver
          ? await archivedHistoryPage(archivedHistoryArchiver, key, offset, fetchCount)
          : await this.host.asyncStore.listHistoryPage(key, offset, fetchCount);
        pageData = this.boundedHistoryPage(ordered, 0, pageSize);
        hasEventsAfterOffset = ordered.length > 0;
        hasMore = ordered.length > pageData.length;
        return;
      }
      if (storageReversePaged && reverseBeforeEventId !== undefined) {
        const fetchCount = Math.min(pageSize, this.host.historyPageMaxEvents) + 1;
        ordered = archivedHistoryArchiver
          ? await archivedHistoryPageReverse(archivedHistoryArchiver, key, reverseBeforeEventId, fetchCount)
          : await this.host.asyncStore.listHistoryPageReverse(key, reverseBeforeEventId, fetchCount);
        pageData = this.boundedHistoryPage(ordered, 0, pageSize);
        hasEventsAfterOffset = ordered.length > 0;
        hasMore = ordered.length > pageData.length;
        return;
      }
      if (storageCloseEvent) {
        ordered = [];
        if (!isOpenWorkflow(record.status)) {
          const lastEventId = Math.max(0, record.nextEventId - 1);
          const lastEvent = lastEventId > 0
            ? archivedHistoryArchiver
              ? (await archivedHistoryPageReverse(archivedHistoryArchiver, key, lastEventId + 1, 1))[0]
              : await this.host.asyncStore.getHistoryEvent(key, lastEventId)
            : undefined;
          if (lastEvent && terminalEvents.has(historyEventType(lastEvent)) &&
            (reverseBeforeEventId === undefined || historyEventId(lastEvent) < reverseBeforeEventId)) {
            ordered = [lastEvent];
          }
        }
      } else {
        ordered = await filteredHistory();
      }
      totalEvents = ordered.length;
      pageData = this.boundedHistoryPage(ordered, offset, pageSize);
      hasEventsAfterOffset = offset < totalEvents;
      hasMore = offset + pageData.length < ordered.length;
    };
    await readHistoryPage();
    if (request.waitNewEvent && !reverse && !hasEventsAfterOffset && isOpenWorkflow(record.status)) {
      const deadline = monotonicNow() + this.host.pollTimeoutMs;
      while (!signal?.aborted && monotonicNow() < deadline && !hasEventsAfterOffset && isOpenWorkflow(record.status)) {
        await this.host.asyncStore.waitForWorkflowHistoryChange(key, historyChangeVersion,
          Math.min(1_000, deadline - monotonicNow()), signal);
        if (signal?.aborted) break;
        historyChangeVersion = await this.host.asyncStore.getWorkflowHistoryChangeVersion(key);
        const refreshed = await this.host.asyncStore.getWorkflow(key);
        if (!refreshed) throw new RpcError(status.NOT_FOUND, 'Workflow execution was deleted while waiting for history');
        record = refreshed;
        await readHistoryPage();
      }
    }
    if (storagePaged && !archivedHistoryArchiver && !hasMore) {
      // History can advance while the final page is being read. Refresh before adding transient tasks so a
      // committed event cannot be replaced by an older transient event with the same ID.
      const refreshRecord = async (): Promise<void> => {
        const refreshed = await this.host.asyncStore.getWorkflow(key);
        if (!refreshed) throw new RpcError(status.NOT_FOUND, 'Workflow execution was deleted while reading history');
        record = refreshed;
      };
      await refreshRecord();
      if (record.nextEventId > offset + pageData.length + 1) {
        await readHistoryPage();
        if (!hasMore) {
          await refreshRecord();
          // A transient task can advance the execution's event ID without persisting those events.
          // Only issue a continuation token when the next event is present in storage.
          const nextEventId = offset + pageData.length + 1;
          if (record.nextEventId > nextEventId) {
            const nextEvent = await this.host.asyncStore.getHistoryEvent(key, nextEventId);
            if (nextEvent && pageData.length > 0) hasMore = true;
            else if (nextEvent) await readHistoryPage();
          }
        }
      }
    }
    // Transient events are included only on the last page and do not advance the persisted-history cursor.
    const suffix = includeTransient && !reverse && filterType !== 2 && !hasMore && !archivedHistoryArchiver
      ? await this.transientTaskHistory(record, pageData.at(-1)) : [];
    const expectedSuffixId = offset + pageData.length + 1;
    const validSuffix = suffix.length > 0 && historyEventId(suffix[0]!) === expectedSuffixId &&
      suffix.every((event, index) => historyEventId(event) === expectedSuffixId + index);
    const page = [...pageData, ...(validSuffix ? suffix : [])].map(data => remapHistoryEventSearchAttributes(
      decodeHistoryEvent(data) as unknown as Record<string, unknown>,
      namespace.customSearchAttributeAliases,
      'to-alias',
    ));
    const next = offset + pageData.length;
    let nextPageToken: Uint8Array<ArrayBufferLike> = new Uint8Array();
    if (hasMore && reverse && pageData.length > 0) {
      nextPageToken = encodeReverseHistoryPageToken(key, filterType, historyEventId(pageData.at(-1)!));
    } else if (hasMore) {
      nextPageToken = encodeHistoryPageToken(key, next);
    } else if (request.waitNewEvent && !reverse && isOpenWorkflow(record.status)) {
      // As in Temporal, a long poll of a running run always returns a token to wait for the next events
      // (or, with the CLOSE_EVENT filter, for the close event).
      nextPageToken = encodeHistoryPageToken(key, next);
    }
    let propagatedNexusSerializationContext: Temporal.api.nexus.v1.IPropagatedSerializationContext | null | undefined;
    if (!reverse && !request.nextPageToken?.length) {
      let startedEvent = pageData.find(data => historyEventId(data) === 1);
      if (!startedEvent) {
        startedEvent = archivedHistoryArchiver
          ? (await archivedHistoryArchiver.get(key))?.events.find(data => historyEventId(data) === 1)
          : await this.host.asyncStore.getHistoryEvent(key, 1);
      }
      if (startedEvent) propagatedNexusSerializationContext = workflowStartedSerializationContext([startedEvent]);
    }
    return {
      history: { events: page },
      rawHistory: [],
      nextPageToken,
      archived: archivedHistoryArchiver !== undefined,
      namespace: namespace.name,
      ...(propagatedNexusSerializationContext ? { propagatedNexusSerializationContext } : {}),
    };
  }
}
