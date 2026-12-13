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
import { decodeHistoryEvent, historyEventId } from '../events.js';
import { type ApiRequest, RpcError } from '../../transport/grpc.js';
import { boundedPageSize } from '../../transport/page-size.js';
import { historyEventType, isOpenWorkflow, required } from '../workflow-service-helpers.js';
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
  | 'pollTimeoutMs' | 'resolveExecutionAsync'
>;

export class HistoryReads {
  constructor(private readonly host: HistoryReadsHost) {}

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
  ): Promise<unknown> {
    assertRunIdFormat(originalRequest.execution?.runId ?? originalRequest.workflowExecution?.runId);
    // As in Temporal, a forward page token names its run: a request for another run is rejected, and a
    // request for the current run keeps paging the token's run.
    const forwardToken = decodeHistoryPageToken(originalRequest.nextPageToken);
    if (!reverse && originalRequest.nextPageToken?.byteLength && !forwardToken) {
      throw new RpcError(status.INVALID_ARGUMENT, 'nextPageToken is invalid');
    }
    const requestedRunId = String(originalRequest.execution?.runId ?? originalRequest.workflowExecution?.runId ?? '');
    if (forwardToken && requestedRunId && requestedRunId !== forwardToken.runId) {
      throw new RpcError(status.INVALID_ARGUMENT, 'RunId in the request does not match the NextPageToken.');
    }
    const request = forwardToken && !requestedRunId
      ? { ...originalRequest, execution: { ...(originalRequest.execution ?? originalRequest.workflowExecution), runId: forwardToken.runId } }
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
    const filterType = Number(request.historyEventFilterType ?? 0);
    if (forwardToken && (forwardToken.namespaceId !== key.namespaceId || forwardToken.workflowId !== key.workflowId)) {
      throw new RpcError(status.INVALID_ARGUMENT, 'nextPageToken is invalid');
    }
    const reverseCursorBeforeEventId = reverse && !forwardToken
      ? decodeReverseHistoryPageToken(request.nextPageToken, key, filterType)
      : undefined;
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
    const page = pageData.map(data => remapHistoryEventSearchAttributes(
      decodeHistoryEvent(data) as unknown as Record<string, unknown>,
      namespace.customSearchAttributeAliases,
      'to-alias',
    ));
    const next = offset + page.length;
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
