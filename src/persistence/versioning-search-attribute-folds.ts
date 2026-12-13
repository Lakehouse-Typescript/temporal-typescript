/**
 * Versioning search attributes of a run (BuildIds, BinaryChecksums, TemporalWorkerDeployment* and
 * TemporalWorkflowVersioningBehavior) are workflowVersioningSearchAttributesFromHistory over every event the store
 * holds for the run. Stores recompute them whenever they append a WorkflowExecutionStarted, WorkflowTaskCompleted,
 * WorkflowExecutionOptionsUpdated or UpsertWorkflowSearchAttributes event, which used to mean reading and folding
 * the run's whole History on every workflow task completion, so completion cost grew with History length.
 *
 * This cache keeps, per run, the fold over the History up to the end of the last batch it indexed, together with
 * that batch's event bytes. For the next batch the store reads only the rows from the start of the cached batch
 * onward and continues the fold when those rows are the cached batch, then any events appended since without these
 * attributes being recomputed (a workflow task's Scheduled and Started events, activity and signal events), then the
 * new batch, numbered without a gap and with nothing after it. Anything else (no entry, other limits, a batch that
 * overlaps the cached one, a rewritten, shortened or rolled-back History, a History whose WorkflowExecutionStarted
 * event is not its first) folds the whole History as before. A rolled-back append is safe: its events are either gone, so the
 * comparison fails, or were appended again byte for byte, and then the cached fold is the fold of what is stored.
 *
 * Known limit, shared with the History read cache: only the last batch is compared. A rewrite that changes events
 * before it but leaves every event of that batch byte-identical is not detected; every event carries its ID, version,
 * task ID and time, and the store's rewrite paths (replication, branch switches, deletes) change or remove the
 * events at the end of the History.
 */
import type { WorkflowKey } from '../domain.js';
import {
  WorkflowVersioningSearchAttributeFold,
  type WorkflowVersioningSearchAttributes,
} from '../history/workflow-versioning-search-attributes.js';

/** Runs whose fold is kept; an entry is a small fold state plus the bytes of the run's last appended batch. */
export const DEFAULT_VERSIONING_SEARCH_ATTRIBUTE_FOLD_ENTRIES = 4096;
export const DEFAULT_VERSIONING_SEARCH_ATTRIBUTE_FOLD_BYTES = 64 * 1024 * 1024;
const retainedHistoryEventOverheadBytes = 288;

export interface VersioningSearchAttributeLimits {
  readonly maximumSearchAttributeValueSizeBytes: number;
  readonly maximumAutoResetPoints: number;
}

/** Events a store has just written for a run, starting at `firstEventId`, whose search attributes it now indexes. */
export interface AppendedHistoryBatch {
  readonly firstEventId: number;
  readonly events: readonly Uint8Array[];
  /**
   * Versioning attributes over every stored event, computed by the first index call of the batch that needs them.
   * Every such call reads the same stored History, so they all share one result.
   */
  versioning?: { readonly limits: VersioningSearchAttributeLimits; readonly attributes: WorkflowVersioningSearchAttributes };
}

export interface StoredHistoryEvent {
  readonly eventId: number;
  readonly eventData: Uint8Array;
}

interface FoldEntry {
  readonly limits: VersioningSearchAttributeLimits;
  readonly estimatedBytes: number;
  /** Fold over every stored event up to `lastEventId`; never changed once cached (continuing clones it). */
  readonly fold: WorkflowVersioningSearchAttributeFold;
  readonly lastBatchFirstEventId: number;
  /** Copies of the stored bytes of events lastBatchFirstEventId..lastEventId. */
  readonly lastBatch: readonly Uint8Array[];
  readonly lastEventId: number;
}

export class VersioningSearchAttributeFoldCache {
  private readonly entries = new Map<string, FoldEntry>();
  private totalBytes = 0;
  private continued = 0;
  private folded = 0;

  constructor(
    readonly maxEntries = DEFAULT_VERSIONING_SEARCH_ATTRIBUTE_FOLD_ENTRIES,
    readonly maxBytes = DEFAULT_VERSIONING_SEARCH_ATTRIBUTE_FOLD_BYTES,
  ) {
    if (!Number.isSafeInteger(maxEntries) || maxEntries < 0) {
      throw new RangeError('Versioning search attribute fold cache size must be a non-negative integer');
    }
    if (!Number.isSafeInteger(maxBytes) || maxBytes < 0) {
      throw new RangeError('Versioning search attribute fold cache byte limit must be a non-negative integer');
    }
  }

  stats(): { entries: number; continued: number; folded: number } {
    return { entries: this.entries.size, continued: this.continued, folded: this.folded };
  }

  /**
   * The first event ID from which to read the stored rows to continue the cached fold through `batch`, or undefined
   * when there is nothing to continue and the whole History must be read.
   */
  continuationStart(key: WorkflowKey, limits: VersioningSearchAttributeLimits, batch: AppendedHistoryBatch): number | undefined {
    const entry = this.entries.get(cacheKey(key));
    if (!entry || !sameVersioningSearchAttributeLimits(entry.limits, limits) || entry.lastEventId >= batch.firstEventId) return undefined;
    return entry.lastBatchFirstEventId;
  }

  /**
   * The attributes over every stored event from the cached fold and `rows`, the stored events from
   * continuationStart onward in event ID order; undefined (and the entry dropped) when the rows are not the cached
   * batch, then the events appended since, ending with exactly `batch`, in which case the caller folds the whole
   * History.
   */
  continueFold(
    key: WorkflowKey,
    limits: VersioningSearchAttributeLimits,
    batch: AppendedHistoryBatch,
    rows: readonly StoredHistoryEvent[],
  ): WorkflowVersioningSearchAttributes | undefined {
    const name = cacheKey(key);
    const entry = this.entries.get(name);
    if (!entry || !sameVersioningSearchAttributeLimits(entry.limits, limits) || entry.lastEventId >= batch.firstEventId) return undefined;
    const cachedCount = entry.lastBatch.length;
    const batchEnd = batch.firstEventId + batch.events.length - 1;
    const valid = batch.events.length > 0 && rows.length >= cachedCount + batch.events.length &&
      rows[rows.length - 1]!.eventId === batchEnd &&
      rows.every((row, index) => row.eventId === entry.lastBatchFirstEventId + index &&
        (index >= cachedCount || sameBytes(row.eventData, entry.lastBatch[index]!)));
    if (!valid) {
      this.deleteEntry(name);
      return undefined;
    }
    const fold = entry.fold.clone();
    for (const row of rows.slice(cachedCount)) fold.add(row.eventData);
    if (fold.needsWholeHistory) {
      this.deleteEntry(name);
      return undefined;
    }
    this.continued++;
    this.remember(name, limits, fold, rows.slice(rows.length - batch.events.length));
    return fold.attributes();
  }

  /**
   * The attributes over `rows`, every stored event of the run in event ID order. When the rows end with `batch`,
   * numbered without a gap, the fold is kept for the run's next batch.
   */
  foldWholeHistory(
    key: WorkflowKey,
    limits: VersioningSearchAttributeLimits,
    batch: AppendedHistoryBatch | undefined,
    rows: readonly StoredHistoryEvent[],
  ): WorkflowVersioningSearchAttributes {
    const name = cacheKey(key);
    const history = rows.map(row => row.eventData);
    const fold = new WorkflowVersioningSearchAttributeFold(
      limits.maximumSearchAttributeValueSizeBytes, limits.maximumAutoResetPoints,
    );
    for (const eventData of history) fold.add(eventData);
    this.folded++;
    const appended = batch && batch.events.length > 0 ? rows.slice(rows.length - batch.events.length) : [];
    const endsWithBatch = batch !== undefined && appended.length === batch.events.length && appended.length > 0 &&
      appended.every((row, index) => row.eventId === batch.firstEventId + index);
    if (endsWithBatch && !fold.needsWholeHistory) this.remember(name, limits, fold, appended);
    else this.deleteEntry(name);
    return fold.attributes(history);
  }

  /** Drops the run's fold, for callers that rewrite or delete its History. */
  delete(key: WorkflowKey): void {
    this.deleteEntry(cacheKey(key));
  }

  clear(): void {
    this.entries.clear();
    this.totalBytes = 0;
  }

  private remember(
    name: string,
    limits: VersioningSearchAttributeLimits,
    fold: WorkflowVersioningSearchAttributeFold,
    lastBatch: readonly StoredHistoryEvent[],
  ): void {
    this.deleteEntry(name);
    if (this.maxEntries === 0 || this.maxBytes === 0) return;
    const eventBytes = lastBatch.reduce(
      (total, row) => total + row.eventData.byteLength + retainedHistoryEventOverheadBytes, 0,
    );
    const estimatedBytes = 256 + Buffer.byteLength(name, 'utf8') + eventBytes + fold.estimatedMemoryBytes();
    if (estimatedBytes > this.maxBytes) return;
    const copiedBatch = lastBatch.map(row => Uint8Array.from(row.eventData));
    this.entries.set(name, {
      limits: {
        maximumSearchAttributeValueSizeBytes: limits.maximumSearchAttributeValueSizeBytes,
        maximumAutoResetPoints: limits.maximumAutoResetPoints,
      },
      fold,
      estimatedBytes,
      lastBatchFirstEventId: lastBatch[0]!.eventId,
      lastBatch: copiedBatch,
      lastEventId: lastBatch[lastBatch.length - 1]!.eventId,
    });
    this.totalBytes += estimatedBytes;
    while (this.entries.size > this.maxEntries || this.totalBytes > this.maxBytes) {
      const oldest = this.entries.keys().next().value;
      if (oldest === undefined) break;
      this.deleteEntry(oldest);
    }
  }

  private deleteEntry(name: string): void {
    const entry = this.entries.get(name);
    if (!entry) return;
    this.entries.delete(name);
    this.totalBytes = Math.max(0, this.totalBytes - entry.estimatedBytes);
  }
}

export function sameVersioningSearchAttributeLimits(
  left: VersioningSearchAttributeLimits,
  right: VersioningSearchAttributeLimits,
): boolean {
  return left.maximumSearchAttributeValueSizeBytes === right.maximumSearchAttributeValueSizeBytes &&
    left.maximumAutoResetPoints === right.maximumAutoResetPoints;
}

function cacheKey(key: WorkflowKey): string {
  return JSON.stringify([key.namespaceId, key.workflowId, key.runId]);
}

function sameBytes(left: Uint8Array, right: Uint8Array): boolean {
  if (left.byteLength !== right.byteLength) return false;
  return Buffer.compare(
    Buffer.from(left.buffer, left.byteOffset, left.byteLength),
    Buffer.from(right.buffer, right.byteOffset, right.byteLength),
  ) === 0;
}
