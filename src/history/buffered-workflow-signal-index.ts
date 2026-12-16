import type { WorkflowKey } from '../domain.js';
import type { NativeAsyncEventStore } from '../persistence/store.js';
import { EventType, historyEventType, signalRequestId } from './events.js';

type BufferedSignalStore = Pick<NativeAsyncEventStore,
  'listBufferedWorkflowEvents' | 'listBufferedWorkflowEventsPage' | 'getBufferedWorkflowEventsReadVersion'>;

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

  async has(key: WorkflowKey, requestId: string): Promise<boolean> {
    if (!requestId) return false;
    return (await this.read(key, requestId, false)).found;
  }

  async count(key: WorkflowKey): Promise<number> {
    return (await this.read(key, undefined, true)).count;
  }

  private async read(
    key: WorkflowKey,
    requestId: string | undefined,
    readAll: boolean,
  ): Promise<{ found: boolean; count: number }> {
    const readFullBuffer = async (): Promise<{ found: boolean; count: number }> => {
      let found = false;
      let count = 0;
      for (const event of await this.store.listBufferedWorkflowEvents(key)) {
        if (historyEventType(event) !== EventType.EVENT_TYPE_WORKFLOW_EXECUTION_SIGNALED) continue;
        count++;
        if (requestId && signalRequestId(event) === requestId) {
          found = true;
          if (!readAll) break;
        }
      }
      return { found, count };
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
    let found = requestId !== undefined && entry.requestIds.has(requestId);
    while (readAll || !found) {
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
    return { found, count: entry.signalCount };
  }
}
