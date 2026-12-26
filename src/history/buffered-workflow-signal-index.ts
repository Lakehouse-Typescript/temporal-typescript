import type { WorkflowKey } from '../domain.js';
import type { NativeAsyncEventStore } from '../persistence/store.js';
import { EventType, historyEventType, signalRequestId } from './events.js';

type BufferedSignalStore = Pick<NativeAsyncEventStore,
  'listBufferedWorkflowEvents' | 'listBufferedWorkflowEventsPage' | 'getBufferedWorkflowEventsReadVersion'>;

// A duplicate can stop at the first match. Only a miss has a complete signal count.
type SignalLookup = { found: true } | { found: false; count: number };

interface BufferedSignalEntry {
  version: string;
  sequenceId: number;
  requestIds: Set<string>;
  signalCount: number;
  bytes: number;
}

const pageSize = 256;
const maxBytes = 16 * 1024 * 1024;
const maxEntries = 1024;

/** Indexes append-only buffered signals until History advances or its branch changes. */
export class BufferedWorkflowSignalIndex {
  private readonly entries = new Map<string, BufferedSignalEntry>();
  private bytes = 0;

  constructor(private readonly store: BufferedSignalStore) {}

  async lookup(key: WorkflowKey, requestId: string): Promise<SignalLookup> {
    const readFullBuffer = async (): Promise<SignalLookup> => {
      let count = 0;
      for (const event of await this.store.listBufferedWorkflowEvents(key)) {
        if (historyEventType(event) !== EventType.EVENT_TYPE_WORKFLOW_EXECUTION_SIGNALED) continue;
        count++;
        if (requestId && signalRequestId(event) === requestId) return { found: true };
      }
      return { found: false, count };
    };
    const readPage = this.store.listBufferedWorkflowEventsPage;
    let version: string | undefined;
    try {
      version = await this.store.getBufferedWorkflowEventsReadVersion?.(key);
    } catch {
      // The full buffer remains usable if its cache version cannot be read.
    }
    if (!version || !readPage) {
      return readFullBuffer();
    }
    const cacheKey = JSON.stringify([key.namespaceId, key.workflowId, key.runId]);
    const cached = this.entries.get(cacheKey);
    if (cached) {
      this.entries.delete(cacheKey);
      this.bytes -= cached.bytes;
    }
    const entry = cached?.version === version ? cached : {
      version, sequenceId: 0, requestIds: new Set<string>(), signalCount: 0, bytes: 0,
    };
    let cacheable = true;
    let found = entry.requestIds.has(requestId);
    while (!found) {
      let page: Awaited<ReturnType<NonNullable<typeof readPage>>>;
      try {
        page = await readPage.call(this.store, key, entry.sequenceId, pageSize);
      } catch {
        return readFullBuffer();
      }
      for (const row of page) {
        if (!Number.isSafeInteger(row.sequenceId) || row.sequenceId <= entry.sequenceId) {
          throw new Error('Buffered workflow event sequence is invalid');
        }
        entry.sequenceId = row.sequenceId;
        if (historyEventType(row.eventData) !== EventType.EVENT_TYPE_WORKFLOW_EXECUTION_SIGNALED) continue;
        entry.signalCount++;
        const id = signalRequestId(row.eventData);
        if (requestId && id === requestId) found = true;
        if (id && cacheable && !entry.requestIds.has(id)) {
          const size = Buffer.byteLength(id) + 96;
          if (entry.bytes + size > maxBytes) {
            cacheable = false;
            entry.requestIds.clear();
          } else {
            entry.requestIds.add(id);
            entry.bytes += size;
          }
        }
      }
      if (page.length < pageSize) break;
    }
    if (cacheable) {
      // Another read may have finished while this one was waiting for a page.
      const previous = this.entries.get(cacheKey);
      if (previous) {
        this.entries.delete(cacheKey);
        this.bytes -= previous.bytes;
      }
      this.entries.set(cacheKey, entry);
      this.bytes += entry.bytes;
      while (this.bytes > maxBytes || this.entries.size > maxEntries) {
        const oldest = this.entries.entries().next().value as [string, BufferedSignalEntry];
        this.entries.delete(oldest[0]);
        this.bytes -= oldest[1].bytes;
      }
    }
    return found ? { found: true } : { found: false, count: entry.signalCount };
  }
}
