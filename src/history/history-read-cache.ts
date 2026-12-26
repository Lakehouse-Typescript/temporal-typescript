/**
 * A per-run cache of workflow History reads, in front of the store the History service holds.
 *
 * Workflow task processing reads a run's whole History several times per operation, so reading it from the store
 * every time made per-operation cost grow with History length. The cache keeps the events of recently read runs;
 * durable read versions let it return unchanged History without another event read.
 *
 * Stores that expose a durable History read version can serve unchanged cached runs without reading an event page.
 * When the version advances, the cache verifies the tail from its last event and checks that new event IDs continue
 * without a gap. Stores without a durable version use that tail verification on every read. A missing or different
 * anchor event, an unexpected event ID, or a cached History that does not number events 1..n drops the entry and
 * reads the whole History again.
 *
 * Callers receive a fresh array on every read, so pushing to, sorting or splicing a returned History cannot change
 * the cache. The event byte arrays themselves are shared between reads; nothing in the History service writes into
 * event bytes (they are only decoded or forwarded), which is what makes sharing them safe. For the same reason the
 * cache records each cached event's parsed ID and type (rememberHistoryEventHeader in events.ts), so the header
 * scans workflow task processing runs over a cached History do not parse every event again.
 *
 * Whole History, verified task-response pages and workflow control summaries use the cache. Workflow update summaries
 * are built on demand and advance from verified tails. Task-start transactions reuse a History snapshot only after
 * validating its transaction-local version; cache misses and single-event or archived History reads use the store.
 */
import type { WorkflowKey } from '../domain.js';
import {
  decodeHistoryEvent,
  durationMilliseconds,
  EventType,
  eventAttributes,
  historyEventHeader,
  isWorkflowTaskInputHistoryEventType,
  rememberHistoryEventHeader,
  signalRequestId,
  type HistoryEventHeader,
  type WorkflowQueryTaskPolicySummary,
  type WorkflowTaskHistoryState,
} from './events.js';
import { durationSeconds, timestampMilliseconds } from './workflow-service-helpers.js';
import { temporal } from '../temporal-proto.js';
import { completedWorkflowTaskStartedEventId } from '../persistence/workflow-task-history.js';
import { workflowUpdateSerializationContextSize } from './workflow-update-state.js';

/** The store methods the cache reads through. */
export interface HistoryReadCacheStore {
  listHistory(key: WorkflowKey): Promise<Uint8Array[]>;
  listHistoryPage(key: WorkflowKey, afterEventId: number, pageSize: number, archived?: boolean): Promise<Uint8Array[]>;
  getWorkflowHistoryReadVersion?(key: WorkflowKey): Promise<string | undefined> | string | undefined;
}

/** Transaction-bound History readers used while a task lease is committed. */
export interface TaskStartHistoryTransaction {
  listHistoryPage?: (
    key: WorkflowKey,
    afterEventId: number,
    pageSize: number,
    archived?: boolean,
  ) => Promise<Uint8Array[]>;
  getWorkflowHistoryReadVersion?: (key: WorkflowKey) => Promise<string | undefined>;
}

export interface TaskStartHistoryLookup {
  readonly history?: readonly Uint8Array[];
  /** Read before a full transaction read, then checked again before the resulting snapshot is cached. */
  readonly version?: string;
}

export const HISTORY_READ_CACHE_MAX_BYTES_VARIABLE = 'TEMPORAL_HISTORY_READ_CACHE_MAX_BYTES';
export const DEFAULT_HISTORY_READ_CACHE_MAX_BYTES = 64 * 1024 * 1024;

/**
 * Approximate memory a cached event costs beyond its encoded bytes (the Buffer and ArrayBuffer objects the store
 * returns, the array slot and the remembered header; measured at about 290 bytes on Node.js 24 with SQLite rows), so
 * the byte limit tracks memory use rather than only payload size.
 */
export const HISTORY_READ_CACHE_EVENT_OVERHEAD_BYTES = 288;

/** Page size of the incremental tail read; within every store's page-size limit (Cassandra allows 10,000). */
const TAIL_PAGE_SIZE = 1_000;
const MIN_CACHED_PAGE_EVENT_COUNT = 256;

export function historyReadCacheMaxBytesFromEnvironment(environment: NodeJS.ProcessEnv = process.env): number {
  const raw = environment[HISTORY_READ_CACHE_MAX_BYTES_VARIABLE];
  if (raw === undefined || raw.trim() === '') return DEFAULT_HISTORY_READ_CACHE_MAX_BYTES;
  const configured = Number(raw);
  if (!Number.isSafeInteger(configured) || configured < 0) {
    throw new Error(`${HISTORY_READ_CACHE_MAX_BYTES_VARIABLE} must be a non-negative integer; 0 disables the cache`);
  }
  return configured;
}

interface HistoryReadCacheEntry {
  /** Events 1..n in order; exposed only through a frozen view or a caller-owned shallow copy. */
  readonly events: readonly Uint8Array[];
  /** The event bytes and array slots held by `events`. */
  readonly eventBytes: number;
  bytes: number;
  /** Metadata advances from the verified History tail without copying the full event array. */
  readonly summary: CachedWorkflowHistorySummary;
  /** Durable version observed before reading these events. */
  eventsHistoryReadVersion?: string | undefined;
  /** Durable version observed before reading the History used to build `summary`. */
  summaryHistoryReadVersion?: string | undefined;
  /** Full History captured by a task-start transaction, with its transaction-local read version. */
  taskStartHistory?: CachedTaskStartHistory;
}

interface CachedTaskStartHistory {
  readonly version: string;
  readonly events: readonly Uint8Array[];
  readonly additionalArrayBytes: number;
  readonly additionalEventBytes: number;
}

interface CachedWorkflowHistorySummary {
  throughEventId: number;
  lastEvent?: Uint8Array;
  workflowTaskState: WorkflowTaskHistoryState;
  workflowCloseAttempted: boolean;
  signalCount: number;
  workflowTaskTimeoutMs?: number;
  lastWorkflowTaskStartedEventId?: number;
  lastCompletedWorkflowTaskEventId?: number;
  lastCompletedWorkflowTaskStartedEventId?: number;
  lastWorkflowTaskClosedEventId?: number;
  workflowTaskScheduledEventId?: number;
  workflowTaskWorkerControlTaskQueue?: string;
  workflowTaskFirstInputEventId?: number;
  workflowTaskFirstInputEventType?: number;
  startDelayDeadline?: number;
  firstExecutionRunId?: string | null;
  hasCancelRequested: boolean;
  pauseRequestIds: Set<string>;
  pauseRequestIdsBytes: number;
  signalRequestIds: Set<string>;
  signalRequestIdsBytes: number;
  unpauseRequestIds: Set<string>;
  unpauseRequestIdsBytes: number;
  workflowUpdates?: CachedWorkflowUpdateSummary;
}

interface CachedWorkflowUpdateSummary {
  states: Map<string, CachedWorkflowUpdateUsageState>;
  bytes: number;
  historyRequestPayloadBytes: number;
  usage: WorkflowUpdateUsage;
}

interface CachedWorkflowUpdateUsageState extends WorkflowUpdateHistoryUsageState {
  hasRequest: boolean;
}

export interface WorkflowControlHistoryState {
  hasSignalRequestId: boolean;
  hasPauseRequestId: boolean;
  hasUnpauseRequestId: boolean;
  hasCancelRequested: boolean;
  firstExecutionRunId?: string | null;
  workflowTaskState: WorkflowTaskHistoryState;
  workflowCloseAttempted: boolean;
  signalCount: number;
  workflowTaskTimeout?: { seconds: number; nanos: number };
  startDelayDeadline?: number;
  lastWorkflowTaskStartedEventId?: number;
  lastWorkflowTaskClosedEventId?: number;
  workflowTaskScheduledEventId?: number;
  workflowTaskWorkerControlTaskQueue?: string;
  workflowTaskFirstInputEventId?: number;
  workflowTaskFirstInputEventType?: number;
}

export interface WorkflowUpdateHistoryUsageState {
  stage: 'admitted' | 'accepted' | 'completed';
  admissionOrigin?: number;
  rejected: boolean;
  requestPayloadBytes: number;
  serializationContextBytes?: number;
}

export interface WorkflowUpdateUsage {
  total: number;
  inFlight: number;
  payloadBytes: number;
}

export interface WorkflowUpdateHistoryState {
  hasUpdateId: boolean;
  firstExecutionRunId?: string | null;
  workflowTaskState: WorkflowTaskHistoryState;
  workflowCloseAttempted: boolean;
  lastWorkflowTaskStartedEventId?: number;
  usage: WorkflowUpdateUsage;
  historyRequestPayloadBytes: number;
  trackedUpdateStates: ReadonlyMap<string, WorkflowUpdateHistoryUsageState>;
}

export interface HistoryReadCacheStats {
  entries: number;
  bytes: number;
  /** Reads answered by an unchanged cached History or its verified tail. */
  hits: number;
  /** Reads that required a full History read. */
  misses: number;
  /** Cached History data dropped because its version or anchor no longer matched. */
  invalidations: number;
  evictions: number;
}

export class HistoryReadCache {
  private readonly entries = new Map<string, HistoryReadCacheEntry>();
  private totalBytes = 0;
  private hits = 0;
  private misses = 0;
  private invalidations = 0;
  private evictions = 0;

  constructor(
    private readonly store: HistoryReadCacheStore,
    readonly maxBytes: number = DEFAULT_HISTORY_READ_CACHE_MAX_BYTES,
  ) {
    if (!Number.isSafeInteger(maxBytes) || maxBytes < 0) {
      throw new RangeError('History read cache size must be a non-negative integer');
    }
  }

  get enabled(): boolean {
    return this.maxBytes > 0;
  }

  stats(): HistoryReadCacheStats {
    return {
      entries: this.entries.size,
      bytes: this.totalBytes,
      hits: this.hits,
      misses: this.misses,
      invalidations: this.invalidations,
      evictions: this.evictions,
    };
  }

  /** Returns the cached previous completed Workflow Task when the current History version covers the boundary. */
  async previousWorkflowTaskStartedEventIdFromCache(
    key: WorkflowKey,
    beforeEventId: number,
  ): Promise<number | undefined> {
    if (!Number.isSafeInteger(beforeEventId) || beforeEventId <= 1) return 0;
    const cacheKey = JSON.stringify([key.namespaceId, key.workflowId, key.runId]);
    if (!this.entries.has(cacheKey)) return undefined;
    const result = await this.workflowHistorySummary(key);
    const { summary, entry } = result;
    if (!entry || result.cacheKey !== cacheKey || this.entries.get(cacheKey) !== entry ||
      summary.throughEventId < beforeEventId - 1) return undefined;
    const completionEventId = summary.lastCompletedWorkflowTaskEventId;
    if (completionEventId !== undefined && completionEventId >= beforeEventId) return undefined;
    return summary.lastCompletedWorkflowTaskStartedEventId ?? 0;
  }

  /** The run's whole History, as `store.listHistory` returns it, in a new array the caller may modify. */
  async listHistory(key: WorkflowKey): Promise<Uint8Array[]> {
    return this.readHistory(key, false);
  }

  /** The run's whole History as a frozen shallow view for callers that only inspect it. */
  async listHistoryView(key: WorkflowKey): Promise<readonly Uint8Array[]> {
    return this.readHistory(key, true);
  }

  /** Reads large task-response pages from a durable-version-checked History snapshot when one is already cached. */
  async listHistoryPage(key: WorkflowKey, afterEventId: number, pageSize: number): Promise<Uint8Array[]> {
    const readPage = (): Promise<Uint8Array[]> => this.store.listHistoryPage(key, afterEventId, pageSize);
    if (!this.enabled || !Number.isSafeInteger(afterEventId) || afterEventId < 0 ||
      !Number.isSafeInteger(pageSize) || pageSize < 1 || pageSize > 10_000) return readPage();

    const cacheKey = JSON.stringify([key.namespaceId, key.workflowId, key.runId]);
    for (;;) {
      const cached = this.entries.get(cacheKey);
      const cachedPageEventCount = cached
        ? Math.min(pageSize, cached.events.length - afterEventId)
        : 0;
      if (!cached || cachedPageEventCount < MIN_CACHED_PAGE_EVENT_COUNT ||
        cached.eventsHistoryReadVersion === undefined) return readPage();

      const version = await this.historyReadVersion(key);
      if (version === undefined) return readPage();
      if (this.entries.get(cacheKey) !== cached) continue;
      const expectedEventCount = historyReadVersionEventCount(version);
      if (!canTailHistoryReadVersion(cached.eventsHistoryReadVersion, version) ||
        (version === cached.eventsHistoryReadVersion && expectedEventCount !== undefined &&
          expectedEventCount !== cached.events.length)) {
        this.invalidations++;
        this.remove(cacheKey, cached);
        return readPage();
      }
      if (version === cached.eventsHistoryReadVersion) {
        this.hits++;
        this.touch(cacheKey, cached);
        return copyHistoryPage(cached.events, afterEventId, pageSize);
      }

      const tail = await this.readAfter(key, cached.events);
      const versionAfterRead = await this.historyReadVersion(key);
      if (versionAfterRead !== version) return readPage();
      if (this.entries.get(cacheKey) !== cached) continue;
      const events = tail
        ? tail.appended.length > 0 ? cached.events.concat(tail.appended) : cached.events
        : undefined;
      if (!tail || !events ||
        (expectedEventCount !== undefined && expectedEventCount !== events.length)) {
        this.invalidations++;
        this.remove(cacheKey, cached);
        return readPage();
      }

      if (tail.appended.length > 0) {
        const entry = this.entry(events, tail.headers, cached);
        entry.eventsHistoryReadVersion = version;
        entry.summaryHistoryReadVersion = version;
        this.adjustEntryBytes(cacheKey, entry);
        this.adjustEntryBytes(cacheKey, cached);
        if (!this.remember(cacheKey, cached, entry) && this.entries.get(cacheKey) !== cached) continue;
      } else {
        cached.eventsHistoryReadVersion = version;
        if (cached.summary.throughEventId === cached.events.length) {
          cached.summaryHistoryReadVersion = version;
        }
        this.adjustEntryBytes(cacheKey, cached);
        this.touch(cacheKey, cached);
      }
      this.hits++;
      return copyHistoryPage(events, afterEventId, pageSize);
    }
  }

  private async readHistory(key: WorkflowKey, readOnly: false): Promise<Uint8Array[]>;
  private async readHistory(key: WorkflowKey, readOnly: true): Promise<readonly Uint8Array[]>;
  private async readHistory(
    key: WorkflowKey,
    readOnly: boolean,
  ): Promise<Uint8Array[] | readonly Uint8Array[]> {
    const deliver = (events: readonly Uint8Array[], copyMutable = true): Uint8Array[] | readonly Uint8Array[] => {
      if (readOnly) return Object.freeze(events);
      // V8 takes a slow path for slice() on frozen History views. Spread keeps a fresh mutable array.
      return copyMutable ? [...events] : events as Uint8Array[];
    };
    // A store without paged reads (some test doubles) cannot be read incrementally.
    if (!this.enabled || typeof this.store.listHistoryPage !== 'function') {
      return deliver(await this.store.listHistory(key), false);
    }
    const cacheKey = JSON.stringify([key.namespaceId, key.workflowId, key.runId]);
    const cached = this.entries.get(cacheKey);
    if (cached) {
      const version = await this.historyReadVersion(key);
      if (!canTailHistoryReadVersion(cached.eventsHistoryReadVersion ?? '', version ?? '')) {
        this.invalidations++;
        if (this.entries.get(cacheKey) === cached) this.remove(cacheKey, cached);
      } else {
        if (version !== undefined && version === cached.eventsHistoryReadVersion &&
          this.entries.get(cacheKey) === cached) {
          this.hits++;
          this.remember(cacheKey, cached, cached);
          return deliver(cached.events);
        }
        const tail = await this.readAfter(key, cached.events);
        if (tail) {
          this.hits++;
          if (this.entries.get(cacheKey) !== cached) {
            return deliver(cached.events.concat(tail.appended));
          }
          if (tail.appended.length === 0) {
            cached.eventsHistoryReadVersion = version;
            if (cached.summary.throughEventId === cached.events.length) {
              cached.summaryHistoryReadVersion = version;
            }
            this.adjustEntryBytes(cacheKey, cached);
            this.remember(cacheKey, cached, cached);
            return deliver(cached.events);
          }
          const events = cached.events.concat(tail.appended);
          const entry = this.entry(events, tail.headers, cached);
          entry.eventsHistoryReadVersion = version;
          entry.summaryHistoryReadVersion = version;
          this.adjustEntryBytes(cacheKey, entry);
          this.adjustEntryBytes(cacheKey, cached);
          this.remember(cacheKey, cached, entry);
          return deliver(events);
        }
        this.invalidations++;
        if (this.entries.get(cacheKey) === cached) this.remove(cacheKey, cached);
      }
    } else {
      this.misses++;
    }
    const version = await this.historyReadVersion(key);
    const events = await this.store.listHistory(key);
    const headers = this.entries.get(cacheKey) === undefined ? headersNumberedFromOne(events) : undefined;
    const entry = headers ? this.entry(events, headers) : undefined;
    if (entry && version !== undefined) {
      entry.eventsHistoryReadVersion = version;
      entry.summaryHistoryReadVersion = version;
      this.adjustEntryBytes(cacheKey, entry);
    }
    if (entry && this.remember(cacheKey, undefined, entry)) {
      return deliver(events);
    }
    return deliver(events, false);
  }

  /**
   * Reuses a task-start snapshot only while its transaction-local History version still matches. When it advances,
   * the transaction's own page reader verifies the cached anchor and reads the new tail in that same context.
   */
  async taskStartHistory(
    key: WorkflowKey,
    transaction: TaskStartHistoryTransaction,
  ): Promise<TaskStartHistoryLookup> {
    if (!this.enabled || !transaction.getWorkflowHistoryReadVersion) return {};
    const cacheKey = JSON.stringify([key.namespaceId, key.workflowId, key.runId]);
    for (;;) {
      const version = await this.transactionHistoryReadVersion(transaction, key);
      if (version === undefined) return {};
      const cached = this.entries.get(cacheKey);
      if (!cached) {
        this.misses++;
        return { version };
      }

      const taskSnapshot = cached.taskStartHistory;
      if (taskSnapshot?.version === version) {
        this.hits++;
        this.touch(cacheKey, cached);
        return { history: taskSnapshot.events };
      }
      if (cached.eventsHistoryReadVersion === version) {
        const events = Object.freeze(cached.events);
        cached.taskStartHistory = {
          version,
          events,
          additionalArrayBytes: 0,
          additionalEventBytes: 0,
        };
        this.adjustEntryBytes(cacheKey, cached);
        this.hits++;
        this.touch(cacheKey, cached);
        return { history: events };
      }

      const base = taskSnapshot ?? (cached.eventsHistoryReadVersion === undefined
        ? undefined
        : { version: cached.eventsHistoryReadVersion, events: cached.events });
      if (!base || !transaction.listHistoryPage || !canTailHistoryReadVersion(base.version, version)) {
        if (taskSnapshot) {
          delete cached.taskStartHistory;
          this.adjustEntryBytes(cacheKey, cached);
        }
        this.misses++;
        return { version };
      }

      const tail = await this.readAfter(key, base.events, transaction);
      const versionAfterRead = await this.transactionHistoryReadVersion(transaction, key);
      if (versionAfterRead !== version) {
        if (this.entries.get(cacheKey) === cached && cached.taskStartHistory === taskSnapshot) {
          delete cached.taskStartHistory;
          this.adjustEntryBytes(cacheKey, cached);
        }
        this.invalidations++;
        this.misses++;
        return {};
      }
      if (this.entries.get(cacheKey) !== cached || cached.taskStartHistory !== taskSnapshot) continue;
      if (!tail) {
        if (taskSnapshot) {
          delete cached.taskStartHistory;
          this.adjustEntryBytes(cacheKey, cached);
        }
        this.invalidations++;
        this.misses++;
        return { version };
      }

      const events = tail.appended.length > 0
        ? Object.freeze(base.events.concat(tail.appended))
        : base.events;
      const sharesCachedEvents = events === cached.events;
      const appendedEventBytes = tail.appended.reduce(
        (bytes, event) => bytes + event.byteLength + HISTORY_READ_CACHE_EVENT_OVERHEAD_BYTES,
        0,
      );
      cached.taskStartHistory = {
        version,
        events,
        additionalArrayBytes: sharesCachedEvents ? 0 : events.length * 8 + 64,
        additionalEventBytes: sharesCachedEvents
          ? 0
          : (taskSnapshot?.additionalEventBytes ?? 0) + appendedEventBytes,
      };
      this.adjustEntryBytes(cacheKey, cached);
      this.hits++;
      this.touch(cacheKey, cached);
      rememberHeaders(tail.appended, tail.headers);
      return { history: events };
    }
  }

  /** Stores a stable full History read made inside a task-start transaction. */
  async rememberTaskStartHistory(
    key: WorkflowKey,
    transaction: TaskStartHistoryTransaction,
    events: readonly Uint8Array[],
    versionBeforeRead: string,
  ): Promise<void> {
    if (!this.enabled || !transaction.getWorkflowHistoryReadVersion) return;
    const versionAfterRead = await this.transactionHistoryReadVersion(transaction, key);
    if (versionAfterRead !== versionBeforeRead) return;
    const headers = headersNumberedFromOne(events);
    if (!headers) return;

    const cacheKey = JSON.stringify([key.namespaceId, key.workflowId, key.runId]);
    for (;;) {
      const cached = this.entries.get(cacheKey);
      if (cached) {
        const snapshotEvents = cached.eventsHistoryReadVersion === versionBeforeRead &&
          cached.events.length === events.length ? cached.events : events;
        cached.taskStartHistory = {
          version: versionBeforeRead,
          events: Object.freeze(snapshotEvents),
          additionalArrayBytes: snapshotEvents === cached.events ? 0 : snapshotEvents.length * 8 + 64,
          additionalEventBytes: snapshotEvents === cached.events
            ? 0
            : taskStartHistoryExtraEventBytes(snapshotEvents, cached.events),
        };
        this.adjustEntryBytes(cacheKey, cached);
        this.touch(cacheKey, cached);
        return;
      }

      const entry = this.entry(events, headers);
      entry.eventsHistoryReadVersion = versionBeforeRead;
      entry.summaryHistoryReadVersion = versionBeforeRead;
      entry.taskStartHistory = {
        version: versionBeforeRead,
        events,
        additionalArrayBytes: 0,
        additionalEventBytes: 0,
      };
      entry.bytes = this.entryBytes(entry);
      if (this.remember(cacheKey, undefined, entry)) {
        return;
      }
      if (!this.entries.has(cacheKey)) return;
    }
  }

  /** Workflow control paths need only deduplication and state metadata, not a copied full History array. */
  async workflowControlHistoryState(key: WorkflowKey, requestId: string): Promise<WorkflowControlHistoryState> {
    return this.controlState((await this.workflowHistorySummary(key)).summary, requestId);
  }

  async workflowQueryTaskPolicySummary(key: WorkflowKey): Promise<WorkflowQueryTaskPolicySummary | undefined> {
    if (!this.enabled || typeof this.store.listHistoryPage !== 'function') return undefined;
    const cacheKey = JSON.stringify([key.namespaceId, key.workflowId, key.runId]);
    if (!this.entries.has(cacheKey)) return undefined;
    const { summary, historyReadVersion } = await this.workflowHistorySummary(key);
    return {
      throughEventId: summary.throughEventId,
      workflowTaskState: summary.workflowTaskState,
      pendingFirstWorkflowTaskBackoff: summary.startDelayDeadline !== undefined,
      ...(historyReadVersion === undefined ? {} : { historyReadVersion }),
    };
  }

  /** Workflow update admission builds a per-run index once, then reads only verified History tails. */
  async workflowUpdateHistoryState(
    key: WorkflowKey,
    updateId: string,
    trackedUpdateIds: readonly string[] = [],
  ): Promise<WorkflowUpdateHistoryState> {
    for (;;) {
      const { summary, cacheKey, entry, events } = await this.workflowHistorySummary(key);
      let workflowUpdates = summary.workflowUpdates;
      if (!workflowUpdates) {
        const throughEventId = summary.throughEventId;
        const history = entry && throughEventId <= entry.events.length
          ? entry.events
          : events ?? await this.store.listHistory(key);
        if (summary.workflowUpdates || summary.throughEventId !== throughEventId ||
          (cacheKey && entry && this.entries.get(cacheKey) &&
            this.entries.get(cacheKey)!.summary !== summary)) continue;
        if (entry && throughEventId > entry.events.length) {
          const headers = headersNumberedFromOne(history);
          if (!headers || history.length < throughEventId ||
            !summary.lastEvent || !sameBytes(history[throughEventId - 1]!, summary.lastEvent)) {
            const current = cacheKey ? this.entries.get(cacheKey) : undefined;
            if (current?.summary === summary) {
              this.invalidations++;
              this.remove(cacheKey!, current);
            }
            continue;
          }
          if (history.length > throughEventId) {
            this.advanceSummary(summary, history, throughEventId, headers.slice(throughEventId));
          }
        }
        workflowUpdates = this.workflowUpdatesFromHistory(history);
        summary.workflowUpdates = workflowUpdates;
        const current = cacheKey ? this.entries.get(cacheKey) : undefined;
        if (current?.summary === summary) this.adjustEntryBytes(cacheKey!, current);
      }
      const trackedUpdateStates = new Map<string, WorkflowUpdateHistoryUsageState>();
      for (const trackedUpdateId of trackedUpdateIds) {
        const state = workflowUpdates.states.get(trackedUpdateId);
        if (state) trackedUpdateStates.set(trackedUpdateId, state);
      }
      return {
        hasUpdateId: Boolean(updateId) && workflowUpdates.states.has(updateId),
        ...(summary.firstExecutionRunId === undefined ? {} : { firstExecutionRunId: summary.firstExecutionRunId }),
        workflowTaskState: summary.workflowTaskState,
        workflowCloseAttempted: summary.workflowCloseAttempted,
        ...(summary.lastWorkflowTaskStartedEventId === undefined
          ? {} : { lastWorkflowTaskStartedEventId: summary.lastWorkflowTaskStartedEventId }),
        usage: { ...workflowUpdates.usage },
        historyRequestPayloadBytes: workflowUpdates.historyRequestPayloadBytes,
        trackedUpdateStates,
      };
    }
  }

  private async workflowHistorySummary(key: WorkflowKey): Promise<{
    summary: CachedWorkflowHistorySummary;
    historyReadVersion?: string;
    cacheKey?: string;
    entry?: HistoryReadCacheEntry;
    events?: readonly Uint8Array[];
  }> {
    if (!this.enabled || typeof this.store.listHistoryPage !== 'function') {
      const events = await this.store.listHistory(key);
      return { summary: this.entry(events).summary, events };
    }
    const cacheKey = JSON.stringify([key.namespaceId, key.workflowId, key.runId]);
    for (;;) {
      const cached = this.entries.get(cacheKey);
      if (cached) {
        const throughEventId = cached.summary.throughEventId;
        const anchorEvent = cached.summary.lastEvent;
        if (throughEventId < 1 || !anchorEvent) {
          this.invalidations++;
          this.remove(cacheKey, cached);
          continue;
        }
        const version = await this.historyReadVersion(key);
        if (this.entries.get(cacheKey) !== cached || cached.summary.throughEventId !== throughEventId) continue;
        if (!canTailHistoryReadVersion(cached.summaryHistoryReadVersion ?? '', version ?? '')) {
          this.invalidations++;
          this.remove(cacheKey, cached);
          continue;
        }
        if (version !== undefined && version === cached.summaryHistoryReadVersion &&
          this.entries.get(cacheKey) === cached) {
          this.hits++;
          this.touch(cacheKey, cached);
          return {
            summary: cached.summary,
            ...(version === undefined ? {} : { historyReadVersion: version }),
            cacheKey,
            entry: cached,
          };
        }
        const tail = await this.readAfterSummary(key, throughEventId, anchorEvent);
        if (this.entries.get(cacheKey) !== cached || cached.summary.throughEventId !== throughEventId) continue;
        if (!tail) {
          this.invalidations++;
          this.remove(cacheKey, cached);
          continue;
        }
        this.hits++;
        if (tail.appended.length > 0) {
          this.advanceSummary(cached.summary, tail.appended, 0, tail.headers);
          cached.summaryHistoryReadVersion = version;
          this.adjustEntryBytes(cacheKey, cached);
        } else {
          cached.summaryHistoryReadVersion = version;
          if (cached.events.length === throughEventId) cached.eventsHistoryReadVersion = version;
          this.adjustEntryBytes(cacheKey, cached);
        }
        this.touch(cacheKey, cached);
        return {
          summary: cached.summary,
          ...(version === undefined ? {} : { historyReadVersion: version }),
          cacheKey,
          entry: cached,
        };
      }

      this.misses++;
      const version = await this.historyReadVersion(key);
      const events = await this.store.listHistory(key);
      const headers = headersNumberedFromOne(events);
      const entry = this.entry(events, headers);
      if (version !== undefined) {
        entry.eventsHistoryReadVersion = version;
        entry.summaryHistoryReadVersion = version;
        this.adjustEntryBytes(cacheKey, entry);
      }
      if (this.entries.has(cacheKey)) continue;
      if (headers && this.remember(cacheKey, undefined, entry)) {
        return {
          summary: entry.summary,
          ...(version === undefined ? {} : { historyReadVersion: version }),
          cacheKey,
          entry,
          events,
        };
      }
      return {
        summary: entry.summary,
        ...(version === undefined ? {} : { historyReadVersion: version }),
        events,
      };
    }
  }

  /** Drops every cached History. */
  clear(): void {
    this.entries.clear();
    this.totalBytes = 0;
  }

  /**
   * The store's events after the cached ones (with their parsed headers), or undefined when the store no longer
   * holds the cached events (anchor missing or different) or numbers the new ones other than consecutively.
   */
  private async readAfter(
    key: WorkflowKey,
    cached: readonly Uint8Array[],
    transaction?: TaskStartHistoryTransaction,
  ): Promise<{ appended: Uint8Array[]; headers: HistoryEventHeader[] } | undefined> {
    const anchorEventId = cached.length;
    const appended: Uint8Array[] = [];
    const headers: HistoryEventHeader[] = [];
    const listHistoryPage = transaction?.listHistoryPage
      ? transaction.listHistoryPage.bind(transaction)
      : this.store.listHistoryPage.bind(this.store);
    let page = await listHistoryPage(key, anchorEventId - 1, TAIL_PAGE_SIZE);
    if (page.length === 0 || !sameBytes(page[0]!, cached[anchorEventId - 1]!)) return undefined;
    let pageStart = 1;
    let nextEventId = anchorEventId + 1;
    for (;;) {
      for (let index = pageStart; index < page.length; index++) {
        const event = page[index]!;
        const header = historyEventHeader(event);
        if (header.eventId !== nextEventId) return undefined;
        appended.push(event);
        headers.push(header);
        nextEventId++;
      }
      if (page.length < TAIL_PAGE_SIZE) break;
      page = await listHistoryPage(key, nextEventId - 1, TAIL_PAGE_SIZE);
      pageStart = 0;
      if (page.length === 0) break;
    }
    return { appended, headers };
  }

  private async historyReadVersion(key: WorkflowKey): Promise<string | undefined> {
    const readVersion = this.store.getWorkflowHistoryReadVersion;
    if (!readVersion) return undefined;
    try {
      return await readVersion.call(this.store, key);
    } catch {
      return undefined;
    }
  }

  private async transactionHistoryReadVersion(
    transaction: TaskStartHistoryTransaction,
    key: WorkflowKey,
  ): Promise<string | undefined> {
    const readVersion = transaction.getWorkflowHistoryReadVersion;
    if (!readVersion) return undefined;
    try {
      return await readVersion.call(transaction, key);
    } catch {
      return undefined;
    }
  }

  private entry(
    events: readonly Uint8Array[],
    headers?: readonly HistoryEventHeader[],
    extending?: HistoryReadCacheEntry,
  ): HistoryReadCacheEntry {
    let eventBytes = extending?.eventBytes ?? 0;
    const startIndex = extending?.events.length ?? 0;
    for (let index = startIndex; index < events.length; index++) {
      eventBytes += events[index]!.byteLength + HISTORY_READ_CACHE_EVENT_OVERHEAD_BYTES;
    }
    const summary = extending?.summary ?? emptyWorkflowHistorySummary();
    this.advanceSummary(summary, events, startIndex, headers);
    const entry: HistoryReadCacheEntry = {
      events,
      eventBytes,
      bytes: 0,
      summary,
      ...(extending?.taskStartHistory ? {
        taskStartHistory: {
          ...extending.taskStartHistory,
          additionalArrayBytes: extending.taskStartHistory.events === events
            ? 0 : extending.taskStartHistory.events.length * 8 + 64,
        },
      } : {}),
    };
    entry.bytes = this.entryBytes(entry);
    return entry;
  }

  private advanceSummary(
    summary: CachedWorkflowHistorySummary,
    events: readonly Uint8Array[],
    startIndex: number,
    headers?: readonly HistoryEventHeader[],
  ): void {
    for (let index = startIndex; index < events.length; index++) {
      const event = events[index]!;
      const header = headers?.[index - startIndex] ?? historyEventHeader(event);
      // A control read can advance the summary ahead of the cached array. The new array still needs headers.
      rememberHistoryEventHeader(event, header);
      if (header.eventId <= summary.throughEventId) continue;
      if (header.eventId === 1 && header.eventType === EventType.EVENT_TYPE_WORKFLOW_EXECUTION_STARTED) {
        const started = decodeHistoryEvent(event);
        const timeout = started.workflowExecutionStartedEventAttributes?.workflowTaskTimeout;
        if (timeout) summary.workflowTaskTimeoutMs = durationMilliseconds(timeout);
        const firstExecutionRunId = started.workflowExecutionStartedEventAttributes?.firstExecutionRunId;
        if (firstExecutionRunId !== undefined) summary.firstExecutionRunId = firstExecutionRunId;
        const backoffMs = durationMilliseconds(
          started.workflowExecutionStartedEventAttributes?.firstWorkflowTaskBackoff,
        );
        if (backoffMs > 0) {
          summary.startDelayDeadline = timestampMilliseconds(started.eventTime) + backoffMs;
        }
      }
      if (header.eventType === EventType.EVENT_TYPE_WORKFLOW_TASK_SCHEDULED) {
        summary.workflowTaskState = 'scheduled';
        delete summary.startDelayDeadline;
      } else if (header.eventType === EventType.EVENT_TYPE_WORKFLOW_TASK_STARTED) {
        summary.workflowTaskState = 'started';
        summary.lastWorkflowTaskStartedEventId = header.eventId;
        const started = eventAttributes(event, 'workflowTaskStartedEventAttributes');
        const scheduledEventId = Number(started?.scheduledEventId ?? 0);
        if (Number.isSafeInteger(scheduledEventId) && scheduledEventId > 0) {
          summary.workflowTaskScheduledEventId = scheduledEventId;
        } else {
          delete summary.workflowTaskScheduledEventId;
        }
        const startedWithControlQueue = started as typeof started & { workerControlTaskQueue?: string | null };
        const workerControlTaskQueue = String(startedWithControlQueue?.workerControlTaskQueue ?? '');
        if (workerControlTaskQueue) summary.workflowTaskWorkerControlTaskQueue = workerControlTaskQueue;
        else delete summary.workflowTaskWorkerControlTaskQueue;
        delete summary.workflowTaskFirstInputEventId;
        delete summary.workflowTaskFirstInputEventType;
      } else if (header.eventType === EventType.EVENT_TYPE_WORKFLOW_TASK_COMPLETED ||
        header.eventType === EventType.EVENT_TYPE_WORKFLOW_TASK_FAILED ||
        header.eventType === EventType.EVENT_TYPE_WORKFLOW_TASK_TIMED_OUT) {
        summary.workflowTaskState = 'none';
        summary.lastWorkflowTaskClosedEventId = header.eventId;
        summary.workflowCloseAttempted = header.eventType === EventType.EVENT_TYPE_WORKFLOW_TASK_FAILED &&
          Number(eventAttributes(event, 'workflowTaskFailedEventAttributes')?.cause) ===
            temporal.api.enums.v1.WorkflowTaskFailedCause.WORKFLOW_TASK_FAILED_CAUSE_UNHANDLED_COMMAND;
        if (header.eventType === EventType.EVENT_TYPE_WORKFLOW_TASK_COMPLETED) {
          summary.lastCompletedWorkflowTaskEventId = header.eventId;
          summary.lastCompletedWorkflowTaskStartedEventId = completedWorkflowTaskStartedEventId(event) ?? 0;
        }
      }
      if (summary.workflowTaskState === 'started' && isWorkflowTaskInputHistoryEventType(header.eventType) &&
        summary.workflowTaskFirstInputEventId === undefined) {
        summary.workflowTaskFirstInputEventId = header.eventId;
        summary.workflowTaskFirstInputEventType = header.eventType;
      }
      if (header.eventType === EventType.EVENT_TYPE_WORKFLOW_EXECUTION_CANCEL_REQUESTED) {
        summary.hasCancelRequested = true;
      } else if (header.eventType === EventType.EVENT_TYPE_WORKFLOW_EXECUTION_PAUSED) {
        const paused = decodeHistoryEvent(event);
        const requestId = String(paused.workflowExecutionPausedEventAttributes?.requestId ?? '');
        if (requestId && !summary.pauseRequestIds.has(requestId)) {
          summary.pauseRequestIds.add(requestId);
          summary.pauseRequestIdsBytes += Buffer.byteLength(requestId) + 64;
        }
      }
      if (header.eventType === EventType.EVENT_TYPE_WORKFLOW_EXECUTION_SIGNALED) {
        summary.signalCount++;
        const requestId = signalRequestId(event);
        if (requestId && !summary.signalRequestIds.has(requestId)) {
          summary.signalRequestIds.add(requestId);
          summary.signalRequestIdsBytes += Buffer.byteLength(requestId) + 64;
        }
      }
      if (header.eventType === EventType.EVENT_TYPE_WORKFLOW_EXECUTION_UNPAUSED) {
        const unpaused = decodeHistoryEvent(event);
        const requestId = String(unpaused.workflowExecutionUnpausedEventAttributes?.requestId ?? '');
        if (requestId && !summary.unpauseRequestIds.has(requestId)) {
          summary.unpauseRequestIds.add(requestId);
          summary.unpauseRequestIdsBytes += Buffer.byteLength(requestId) + 64;
        }
      }
      if (summary.workflowUpdates) this.advanceWorkflowUpdateSummary(summary.workflowUpdates, event, header.eventType);
      summary.throughEventId = header.eventId;
      summary.lastEvent = event;
    }
  }

  private workflowUpdatesFromHistory(events: readonly Uint8Array[]): CachedWorkflowUpdateSummary {
    const summary = emptyWorkflowUpdateSummary();
    for (const event of events) {
      const eventType = historyEventHeader(event).eventType;
      this.advanceWorkflowUpdateSummary(summary, event, eventType);
    }
    return summary;
  }

  private advanceWorkflowUpdateSummary(
    summary: CachedWorkflowUpdateSummary,
    event: Uint8Array,
    eventType: number,
  ): void {
    let updateId = '';
    let next: CachedWorkflowUpdateUsageState | undefined;
    if (eventType === EventType.EVENT_TYPE_WORKFLOW_EXECUTION_UPDATE_ADMITTED) {
      const attrs = eventAttributes(event, 'workflowExecutionUpdateAdmittedEventAttributes');
      const request = attrs?.request;
      updateId = String(request?.meta?.updateId ?? '');
      if (!updateId) return;
      const previous = summary.states.get(updateId);
      const admissionOrigin = Number(attrs?.origin ??
        temporal.api.enums.v1.UpdateAdmittedEventOrigin.UPDATE_ADMITTED_EVENT_ORIGIN_UNSPECIFIED);
      if (!previous) {
        next = {
          stage: 'admitted',
          admissionOrigin,
          rejected: false,
          hasRequest: Boolean(request),
          requestPayloadBytes: request ? temporal.api.update.v1.Request.encode(request).finish().byteLength : 0,
          serializationContextBytes: workflowUpdateSerializationContextSize(request),
        };
      } else if (previous.stage === 'admitted' && !previous.hasRequest && request) {
        next = {
          ...previous,
          admissionOrigin,
          hasRequest: true,
          requestPayloadBytes: temporal.api.update.v1.Request.encode(request).finish().byteLength,
          serializationContextBytes: workflowUpdateSerializationContextSize(request),
        };
      }
    } else if (eventType === EventType.EVENT_TYPE_WORKFLOW_EXECUTION_UPDATE_ACCEPTED) {
      const attrs = eventAttributes(event, 'workflowExecutionUpdateAcceptedEventAttributes');
      updateId = String(attrs?.protocolInstanceId ?? '');
      if (!updateId) return;
      const previous = summary.states.get(updateId);
      next = {
        ...(previous ?? {}),
        stage: previous?.stage === 'completed' ? 'completed' : 'accepted',
        rejected: previous?.rejected ?? false,
        hasRequest: false,
        requestPayloadBytes: 0,
        serializationContextBytes: previous?.serializationContextBytes ??
          workflowUpdateSerializationContextSize(attrs?.acceptedRequest),
      };
    } else if (eventType === EventType.EVENT_TYPE_WORKFLOW_EXECUTION_UPDATE_REJECTED) {
      const attrs = eventAttributes(event, 'workflowExecutionUpdateRejectedEventAttributes');
      updateId = String(attrs?.protocolInstanceId ?? '');
      if (!updateId) return;
      const previous = summary.states.get(updateId);
      next = {
        stage: 'completed',
        ...(previous?.admissionOrigin === undefined ? {} : { admissionOrigin: previous.admissionOrigin }),
        rejected: true,
        hasRequest: false,
        requestPayloadBytes: 0,
      };
    } else if (eventType === EventType.EVENT_TYPE_WORKFLOW_EXECUTION_UPDATE_COMPLETED) {
      const attrs = eventAttributes(event, 'workflowExecutionUpdateCompletedEventAttributes');
      updateId = String(attrs?.meta?.updateId ?? '');
      if (!updateId) return;
      const previous = summary.states.get(updateId);
      next = {
        stage: 'completed',
        ...(previous?.admissionOrigin === undefined ? {} : { admissionOrigin: previous.admissionOrigin }),
        rejected: previous?.rejected ?? false,
        hasRequest: false,
        requestPayloadBytes: 0,
      };
    }
    if (!updateId || !next) return;
    this.setWorkflowUpdateUsageState(summary, updateId, next);
  }

  private setWorkflowUpdateUsageState(
    summary: CachedWorkflowUpdateSummary,
    updateId: string,
    state: CachedWorkflowUpdateUsageState,
  ): void {
    const previous = summary.states.get(updateId);
    if (previous) {
      applyWorkflowUpdateUsage(summary.usage, updateId, previous, -1);
      if (!previous.rejected && previous.stage === 'admitted') summary.historyRequestPayloadBytes -= previous.requestPayloadBytes;
    }
    else summary.bytes += Buffer.byteLength(updateId) + 96;
    summary.states.set(updateId, state);
    applyWorkflowUpdateUsage(summary.usage, updateId, state, 1);
    if (!state.rejected && state.stage === 'admitted') summary.historyRequestPayloadBytes += state.requestPayloadBytes;
  }

  private controlState(summary: CachedWorkflowHistorySummary, requestId: string): WorkflowControlHistoryState {
    return {
      hasSignalRequestId: Boolean(requestId) && summary.signalRequestIds.has(requestId),
      hasPauseRequestId: Boolean(requestId) && summary.pauseRequestIds.has(requestId),
      hasUnpauseRequestId: Boolean(requestId) && summary.unpauseRequestIds.has(requestId),
      hasCancelRequested: summary.hasCancelRequested,
      ...(summary.firstExecutionRunId === undefined ? {} : { firstExecutionRunId: summary.firstExecutionRunId }),
      workflowTaskState: summary.workflowTaskState,
      workflowCloseAttempted: summary.workflowCloseAttempted,
      signalCount: summary.signalCount,
      ...(summary.workflowTaskTimeoutMs === undefined
        ? {} : { workflowTaskTimeout: durationSeconds(summary.workflowTaskTimeoutMs) }),
      ...(summary.startDelayDeadline === undefined ? {} : { startDelayDeadline: summary.startDelayDeadline }),
      ...(summary.lastWorkflowTaskStartedEventId === undefined
        ? {} : { lastWorkflowTaskStartedEventId: summary.lastWorkflowTaskStartedEventId }),
      ...(summary.lastWorkflowTaskClosedEventId === undefined
        ? {} : { lastWorkflowTaskClosedEventId: summary.lastWorkflowTaskClosedEventId }),
      ...(summary.workflowTaskScheduledEventId === undefined
        ? {} : { workflowTaskScheduledEventId: summary.workflowTaskScheduledEventId }),
      ...(summary.workflowTaskWorkerControlTaskQueue === undefined
        ? {} : { workflowTaskWorkerControlTaskQueue: summary.workflowTaskWorkerControlTaskQueue }),
      ...(summary.workflowTaskFirstInputEventId === undefined
        ? {} : { workflowTaskFirstInputEventId: summary.workflowTaskFirstInputEventId }),
      ...(summary.workflowTaskFirstInputEventType === undefined
        ? {} : { workflowTaskFirstInputEventType: summary.workflowTaskFirstInputEventType }),
    };
  }

  private async readAfterSummary(
    key: WorkflowKey,
    throughEventId: number,
    anchorEvent: Uint8Array,
  ): Promise<{ appended: Uint8Array[]; headers: HistoryEventHeader[] } | undefined> {
    let page = await this.store.listHistoryPage(key, throughEventId - 1, TAIL_PAGE_SIZE);
    if (page.length === 0 || !sameBytes(page[0]!, anchorEvent)) return undefined;
    const appended: Uint8Array[] = [];
    const headers: HistoryEventHeader[] = [];
    let pageStart = 1;
    let nextEventId = throughEventId + 1;
    for (;;) {
      for (let index = pageStart; index < page.length; index++) {
        const event = page[index]!;
        const header = historyEventHeader(event);
        if (header.eventId !== nextEventId) return undefined;
        appended.push(event);
        headers.push(header);
        nextEventId++;
      }
      if (page.length < TAIL_PAGE_SIZE) break;
      page = await this.store.listHistoryPage(key, nextEventId - 1, TAIL_PAGE_SIZE);
      pageStart = 0;
      if (page.length === 0) break;
    }
    return { appended, headers };
  }

  private touch(cacheKey: string, entry: HistoryReadCacheEntry): void {
    if (this.entries.get(cacheKey) !== entry) return;
    this.entries.delete(cacheKey);
    this.entries.set(cacheKey, entry);
  }

  private adjustEntryBytes(cacheKey: string, entry: HistoryReadCacheEntry): void {
    const nextBytes = this.entryBytes(entry);
    const difference = nextBytes - entry.bytes;
    entry.bytes = nextBytes;
    if (difference === 0 || this.entries.get(cacheKey) !== entry) return;
    this.totalBytes += difference;
    if (this.totalBytes > this.maxBytes) {
      this.remove(cacheKey, entry);
      this.evictions++;
    }
  }

  private entryBytes(entry: HistoryReadCacheEntry): number {
    return entry.eventBytes + summaryBytes(entry.summary, entry.events.length) +
      taskStartHistoryArrayBytes(entry.taskStartHistory) +
      historyReadVersionBytes(
        entry.eventsHistoryReadVersion,
        entry.summaryHistoryReadVersion,
        entry.taskStartHistory?.version,
      );
  }

  /**
   * Records `entry` as the most recently used, unless another read replaced or dropped `expected` meanwhile (its
   * result then wins) or the entry alone exceeds the limit, and evicts least recently used entries over the byte
   * limit. Returns whether `entry` was stored.
   */
  private remember(cacheKey: string, expected: HistoryReadCacheEntry | undefined, entry: HistoryReadCacheEntry): boolean {
    const current = this.entries.get(cacheKey);
    if (current !== expected) return false;
    if (current) this.remove(cacheKey, current);
    if (entry.bytes > this.maxBytes) return false;
    this.entries.set(cacheKey, entry);
    this.totalBytes += entry.bytes;
    for (const [oldestKey, oldest] of this.entries) {
      if (this.totalBytes <= this.maxBytes) break;
      this.remove(oldestKey, oldest);
      this.evictions++;
    }
    return true;
  }

  private remove(cacheKey: string, entry: HistoryReadCacheEntry): void {
    this.entries.delete(cacheKey);
    this.totalBytes -= entry.bytes;
  }
}

/** Use the same fast copy as listHistory for complete pages. Keep partial reads bounded by the page size. */
function copyHistoryPage(events: readonly Uint8Array[], afterEventId: number, pageSize: number): Uint8Array[] {
  return afterEventId === 0 && pageSize >= events.length
    ? [...events]
    : events.slice(afterEventId, afterEventId + pageSize);
}

/**
 * The events' headers when the History is non-empty and numbers its events 1..n in order, which tail reads rely on;
 * otherwise undefined.
 */
function headersNumberedFromOne(events: readonly Uint8Array[]): HistoryEventHeader[] | undefined {
  if (events.length === 0) return undefined;
  const headers: HistoryEventHeader[] = [];
  for (let index = 0; index < events.length; index++) {
    const header = historyEventHeader(events[index]!);
    if (header.eventId !== index + 1) return undefined;
    headers.push(header);
  }
  return headers;
}

function emptyWorkflowHistorySummary(): CachedWorkflowHistorySummary {
  return {
    throughEventId: 0,
    workflowTaskState: 'none',
    workflowCloseAttempted: false,
    signalCount: 0,
    hasCancelRequested: false,
    pauseRequestIds: new Set(),
    pauseRequestIdsBytes: 0,
    signalRequestIds: new Set(),
    signalRequestIdsBytes: 0,
    unpauseRequestIds: new Set(),
    unpauseRequestIdsBytes: 0,
  };
}

function emptyWorkflowUpdateSummary(): CachedWorkflowUpdateSummary {
  return {
    states: new Map(),
    bytes: 0,
    historyRequestPayloadBytes: 0,
    usage: { total: 0, inFlight: 0, payloadBytes: 0 },
  };
}

function summaryBytes(summary: CachedWorkflowHistorySummary, cachedEventCount: number): number {
  const anchorBytes = summary.throughEventId > cachedEventCount ? (summary.lastEvent?.byteLength ?? 0) + 32 : 0;
  const firstExecutionRunIdBytes = typeof summary.firstExecutionRunId === 'string'
    ? Buffer.byteLength(summary.firstExecutionRunId) + 64 : 0;
  const workflowTaskWorkerControlQueueBytes = summary.workflowTaskWorkerControlTaskQueue === undefined
    ? 0 : Buffer.byteLength(summary.workflowTaskWorkerControlTaskQueue) + 64;
  const completedWorkflowTaskBytes = summary.lastCompletedWorkflowTaskEventId === undefined ? 0 : 16;
  return summary.pauseRequestIdsBytes + summary.signalRequestIdsBytes + summary.unpauseRequestIdsBytes +
    firstExecutionRunIdBytes + workflowTaskWorkerControlQueueBytes + completedWorkflowTaskBytes +
    (summary.workflowUpdates?.bytes ?? 0) + anchorBytes;
}

function historyReadVersionBytes(
  eventsVersion?: string,
  summaryVersion?: string,
  taskStartVersion?: string,
): number {
  const versions = new Set([eventsVersion, summaryVersion, taskStartVersion].filter(
    (version): version is string => version !== undefined,
  ));
  return 32 + [...versions].reduce((bytes, version) => bytes + Buffer.byteLength(version) + 16, 0);
}

function taskStartHistoryArrayBytes(
  taskStartHistory: CachedTaskStartHistory | undefined,
): number {
  if (!taskStartHistory) return 0;
  return taskStartHistory.additionalArrayBytes + taskStartHistory.additionalEventBytes;
}

function taskStartHistoryExtraEventBytes(
  taskEvents: readonly Uint8Array[],
  cachedEvents: readonly Uint8Array[],
): number {
  // Both histories were verified to have IDs 1..n, so a shared event can only occur at the same index.
  let bytes = 0;
  for (let index = 0; index < taskEvents.length; index++) {
    const event = taskEvents[index]!;
    if (event !== cachedEvents[index]) bytes += event.byteLength + HISTORY_READ_CACHE_EVENT_OVERHEAD_BYTES;
  }
  return bytes;
}

function canTailHistoryReadVersion(cachedVersion: string, currentVersion: string): boolean {
  const cachedBranch = historyReadVersionBranch(cachedVersion);
  const currentBranch = historyReadVersionBranch(currentVersion);
  if (cachedBranch !== undefined || currentBranch !== undefined) {
    return cachedBranch !== undefined && currentBranch !== undefined && cachedBranch === currentBranch;
  }
  return true;
}

function historyReadVersionBranch(version: string): string | undefined {
  return /^([\da-f]+):\d+$/i.exec(version)?.[1]?.toLowerCase();
}

function historyReadVersionEventCount(version: string): number | undefined {
  const match = /^(?:[\da-f]+:)?(\d+)$/i.exec(version);
  if (!match) return undefined;
  const versionValue = Number(match[1]);
  if (!Number.isSafeInteger(versionValue) || versionValue < 0) return undefined;
  return version.includes(':') ? versionValue : Math.max(0, versionValue - 1);
}

function applyWorkflowUpdateUsage(
  usage: WorkflowUpdateUsage,
  updateId: string,
  state: WorkflowUpdateHistoryUsageState,
  direction: -1 | 1,
): void {
  if (state.rejected) return;
  usage.total += direction;
  if (state.stage !== 'completed') {
    if (state.admissionOrigin !== temporal.api.enums.v1.UpdateAdmittedEventOrigin.UPDATE_ADMITTED_EVENT_ORIGIN_REAPPLY) {
      usage.inFlight += direction;
    }
    usage.payloadBytes += direction * Buffer.byteLength(updateId, 'utf8') * 2;
    usage.payloadBytes += direction * (state.serializationContextBytes ?? 0);
  }
  if (state.stage === 'admitted') {
    usage.payloadBytes += direction * state.requestPayloadBytes;
  }
}

/** Cached events are shared between reads and never written, so their parsed headers can be shared too. */
function rememberHeaders(events: readonly Uint8Array[], headers: readonly HistoryEventHeader[]): void {
  for (let index = 0; index < events.length; index++) rememberHistoryEventHeader(events[index]!, headers[index]!);
}

function sameBytes(left: Uint8Array, right: Uint8Array): boolean {
  if (left === right) return true;
  if (left.byteLength !== right.byteLength) return false;
  return Buffer.compare(
    Buffer.from(left.buffer, left.byteOffset, left.byteLength),
    Buffer.from(right.buffer, right.byteOffset, right.byteLength),
  ) === 0;
}
