import { createHash } from 'node:crypto';
import type { WorkflowKey, WorkflowRecord } from '../domain.js';
import {
  createArchiveObjectStore,
  defaultArchiveObjectStoreProviders,
  FileSystemArchiveObjectStore,
  type ArchiveObjectStore,
  type ArchiveObjectStoreProviderRegistry,
} from './archive-storage.js';

interface HistoryArchivePayloadV1 {
  version: 1;
  key: WorkflowKey;
  workflow: WorkflowRecord;
  events: string[];
}

interface HistoryArchivePayloadV2 {
  version: 2;
  key: WorkflowKey;
  workflow: WorkflowRecord;
  archiveId: string;
  eventCount: number;
  pageSize: number;
  pageCount: number;
}

type HistoryArchivePayload = HistoryArchivePayloadV1 | HistoryArchivePayloadV2;

interface HistoryArchiveEnvelope {
  payload: HistoryArchivePayload;
  sha256: string;
}

interface HistoryArchivePagePayload {
  version: 1;
  key: WorkflowKey;
  archiveId: string;
  pageIndex: number;
  firstEventId: number;
  events: string[];
}

interface HistoryArchivePageEnvelope {
  payload: HistoryArchivePagePayload;
  sha256: string;
}

export interface ArchivedHistory {
  workflow: WorkflowRecord;
  events: Uint8Array[];
}

export type HistoryArchivePageReader = (afterEventId: number, pageSize: number) => Promise<Uint8Array[]>;

export interface HistoryArchiver {
  archive(key: WorkflowKey, workflow: WorkflowRecord, events: Uint8Array[]): Promise<void>;
  archiveFrom?(
    key: WorkflowKey,
    workflow: WorkflowRecord,
    eventCount: number,
    readPage: HistoryArchivePageReader,
  ): Promise<void>;
  get(key: WorkflowKey): Promise<ArchivedHistory | undefined>;
  getWorkflow?(key: WorkflowKey): Promise<WorkflowRecord | undefined>;
  listHistoryPage?(key: WorkflowKey, afterEventId: number, pageSize: number): Promise<Uint8Array[]>;
  listHistoryPageReverse?(key: WorkflowKey, beforeEventId: number, pageSize: number): Promise<Uint8Array[]>;
  list(namespaceId: string): Promise<ArchivedHistory[]>;
}

const archivePageSize = 256;
const archiveReadConcurrency = 8;

export class StoredHistoryArchiver implements HistoryArchiver {
  constructor(private readonly storage: ArchiveObjectStore) {}

  async archive(key: WorkflowKey, workflow: WorkflowRecord, events: Uint8Array[]): Promise<void> {
    return this.archiveFrom(key, workflow, events.length, async (afterEventId, pageSize) =>
      events.slice(afterEventId, afterEventId + pageSize));
  }

  async archiveFrom(
    key: WorkflowKey,
    workflow: WorkflowRecord,
    eventCount: number,
    readPage: HistoryArchivePageReader,
  ): Promise<void> {
    validateRecordKey(key, workflow);
    if (!Number.isSafeInteger(eventCount) || eventCount < 0) {
      throw new RangeError('History archive event count must be a non-negative safe integer');
    }
    if (typeof readPage !== 'function') throw new TypeError('History archive page reader is required');
    if (workflow.nextEventId - 1 !== eventCount) {
      throw new RangeError('History archive event count must match the workflow next event ID');
    }
    const archiveId = createHash('sha256')
      .update(JSON.stringify({ version: 2, key, eventCount, pageSize: archivePageSize }))
      .digest('hex');
    const pageCount = Math.ceil(eventCount / archivePageSize);
    for (let pageIndex = 0; pageIndex < pageCount; pageIndex += 1) {
      const firstIndex = pageIndex * archivePageSize;
      const events = await readPage(firstIndex, archivePageSize);
      const expectedEventCount = Math.min(archivePageSize, eventCount - firstIndex);
      if (events.length !== expectedEventCount) {
        throw new Error(`History archive page ${pageIndex} contains ${events.length} events; expected ${expectedEventCount}`);
      }
      const payload: HistoryArchivePagePayload = {
        version: 1,
        key,
        archiveId,
        pageIndex,
        firstEventId: firstIndex + 1,
        events: events.map(event => Buffer.from(event).toString('base64')),
      };
      await this.storage.put(this.pagePathFor(key, archiveId, pageIndex), this.serialized(payload));
    }
    const payload: HistoryArchivePayloadV2 = {
      version: 2,
      key,
      workflow,
      archiveId,
      eventCount,
      pageSize: archivePageSize,
      pageCount,
    };
    await this.storage.put(this.pathFor(key), this.serialized(payload));
  }

  async get(key: WorkflowKey): Promise<ArchivedHistory | undefined> {
    const payload = await this.readPayload(key);
    if (!payload) return undefined;
    const events = payload.version === 1
      ? decodeEvents(payload.events)
      : await this.readVersionTwoRange(key, payload, 0, payload.eventCount, false);
    if (payload.version === 2 && events.length !== payload.eventCount) {
      throw new Error('History archive page count does not match its manifest');
    }
    return { workflow: payload.workflow, events };
  }

  async getWorkflow(key: WorkflowKey): Promise<WorkflowRecord | undefined> {
    return (await this.readPayload(key))?.workflow;
  }

  async listHistoryPage(key: WorkflowKey, afterEventId: number, pageSize: number): Promise<Uint8Array[]> {
    validatePageSize(pageSize);
    if (!Number.isSafeInteger(afterEventId) || afterEventId < 0) {
      throw new RangeError('History archive forward cursor must be a non-negative safe integer event ID');
    }
    const payload = await this.readPayload(key);
    if (!payload) return [];
    if (payload.version === 1) return decodeEvents(payload.events).slice(afterEventId, afterEventId + pageSize);
    const startIndex = Math.min(afterEventId, payload.eventCount);
    const endIndex = Math.min(payload.eventCount, startIndex + pageSize);
    return this.readVersionTwoRange(key, payload, startIndex, endIndex, false);
  }

  async listHistoryPageReverse(key: WorkflowKey, beforeEventId: number, pageSize: number): Promise<Uint8Array[]> {
    validatePageSize(pageSize);
    if (!Number.isSafeInteger(beforeEventId) || beforeEventId < 1) {
      throw new RangeError('History archive reverse cursor must be a positive safe integer event ID');
    }
    const payload = await this.readPayload(key);
    if (!payload) return [];
    if (payload.version === 1) {
      const events = decodeEvents(payload.events);
      const endIndex = Math.min(events.length, beforeEventId - 1);
      return events.slice(Math.max(0, endIndex - pageSize), endIndex).reverse();
    }
    const endIndex = Math.min(payload.eventCount, beforeEventId - 1);
    const startIndex = Math.max(0, endIndex - pageSize);
    return this.readVersionTwoRange(key, payload, startIndex, endIndex, true);
  }

  async list(namespaceId: string): Promise<ArchivedHistory[]> {
    const namespacePrefix = `${encodeSegment(namespaceId)}/`;
    const results: ArchivedHistory[] = [];
    for (const objectKey of await this.storage.list(namespacePrefix)) {
      const segments = objectKey.split('/');
      if (segments.length !== 3 || segments[0] !== namespacePrefix.slice(0, -1) || !segments[2]?.endsWith('.json')) continue;
      const workflowId = decodeSegment(segments[1] ?? '');
      const runId = decodeSegment((segments[2] ?? '').slice(0, -5));
      if (workflowId === undefined || runId === undefined) continue;
      const key = { namespaceId, workflowId, runId };
      const archived = await this.get(key);
      if (archived) results.push(archived);
    }
    return results;
  }

  private async readVersionTwoRange(
    key: WorkflowKey,
    manifest: HistoryArchivePayloadV2,
    startIndex: number,
    endIndex: number,
    reverse: boolean,
  ): Promise<Uint8Array[]> {
    const events: Uint8Array[] = [];
    if (startIndex >= endIndex) return events;
    const firstPage = Math.floor(startIndex / manifest.pageSize);
    const lastPage = Math.floor((endIndex - 1) / manifest.pageSize);
    let nextPage = reverse ? lastPage : firstPage;
    const pageStep = reverse ? -1 : 1;
    while (reverse ? nextPage >= firstPage : nextPage <= lastPage) {
      const remainingPages = reverse ? nextPage - firstPage + 1 : lastPage - nextPage + 1;
      const pageCount = Math.min(archiveReadConcurrency, remainingPages);
      const pageIndexes = Array.from({ length: pageCount }, (_value, index) => nextPage + index * pageStep);
      const pages = await Promise.all(pageIndexes.map(pageIndex => this.readPage(key, manifest, pageIndex)));
      for (let index = 0; index < pageIndexes.length; index += 1) {
        const pageIndex = pageIndexes[index]!;
        const page = pages[index]!;
        const pageStart = pageIndex * manifest.pageSize;
        const localStart = Math.max(startIndex, pageStart) - pageStart;
        const localEnd = Math.min(endIndex, pageStart + page.events.length) - pageStart;
        const selected = page.events.slice(localStart, localEnd);
        events.push(...(reverse ? selected.reverse() : selected));
      }
      nextPage += pageCount * pageStep;
    }
    return events;
  }

  private async readPage(
    key: WorkflowKey,
    manifest: HistoryArchivePayloadV2,
    pageIndex: number,
  ): Promise<{ events: Uint8Array[] }> {
    if (!Number.isSafeInteger(pageIndex) || pageIndex < 0 || pageIndex >= manifest.pageCount) {
      throw new RangeError('History archive page index is outside its manifest');
    }
    const serialized = await this.storage.get(this.pagePathFor(key, manifest.archiveId, pageIndex));
    if (serialized === undefined) throw new Error(`History archive page ${pageIndex} is missing`);
    let envelope: HistoryArchivePageEnvelope;
    try {
      envelope = JSON.parse(serialized) as HistoryArchivePageEnvelope;
    } catch {
      throw new Error(`History archive page ${pageIndex} is not valid JSON`);
    }
    const payload = envelope?.payload;
    if (!payload || payload.version !== 1 || payload.key?.namespaceId !== key.namespaceId ||
      payload.key?.workflowId !== key.workflowId || payload.key?.runId !== key.runId ||
      payload.archiveId !== manifest.archiveId || payload.pageIndex !== pageIndex ||
      payload.firstEventId !== pageIndex * manifest.pageSize + 1 || !Array.isArray(payload.events)) {
      throw new Error(`History archive page ${pageIndex} does not match its manifest`);
    }
    if (createHash('sha256').update(JSON.stringify(payload)).digest('hex') !== envelope.sha256) {
      throw new Error(`History archive page ${pageIndex} checksum does not match`);
    }
    const expectedEventCount = Math.min(manifest.pageSize, manifest.eventCount - pageIndex * manifest.pageSize);
    const events = decodeEvents(payload.events);
    if (events.length !== expectedEventCount) throw new Error(`History archive page ${pageIndex} has an invalid event count`);
    return { events };
  }

  private async readPayload(key: WorkflowKey): Promise<HistoryArchivePayload | undefined> {
    const serialized = await this.storage.get(this.pathFor(key));
    if (serialized === undefined) return undefined;
    let envelope: HistoryArchiveEnvelope;
    try {
      envelope = JSON.parse(serialized) as HistoryArchiveEnvelope;
    } catch {
      throw new Error('History archive document is not valid JSON');
    }
    const payload = envelope?.payload;
    if (!payload || (payload.version !== 1 && payload.version !== 2) || !payload.workflow ||
      payload.key?.namespaceId !== key.namespaceId || payload.key?.workflowId !== key.workflowId ||
      payload.key?.runId !== key.runId || payload.workflow.namespaceId !== key.namespaceId ||
      payload.workflow.workflowId !== key.workflowId || payload.workflow.runId !== key.runId) {
      throw new Error('History archive document does not match the requested workflow');
    }
    if (createHash('sha256').update(JSON.stringify(payload)).digest('hex') !== envelope.sha256) {
      throw new Error('History archive checksum does not match');
    }
    if (payload.version === 1) {
      if (!Array.isArray(payload.events) || payload.events.some(event => typeof event !== 'string')) {
        throw new Error('History archive contains invalid events');
      }
      return payload;
    }
    if (typeof payload.archiveId !== 'string' || !payload.archiveId ||
      !Number.isSafeInteger(payload.eventCount) || payload.eventCount < 0 ||
      !Number.isSafeInteger(payload.pageSize) || payload.pageSize < 1 ||
      !Number.isSafeInteger(payload.pageCount) || payload.pageCount !== Math.ceil(payload.eventCount / payload.pageSize) ||
      payload.workflow.nextEventId - 1 !== payload.eventCount) {
      throw new Error('History archive manifest has invalid page metadata');
    }
    return payload;
  }

  private serialized(payload: HistoryArchivePayload | HistoryArchivePagePayload): string {
    return JSON.stringify({
      payload,
      sha256: createHash('sha256').update(JSON.stringify(payload)).digest('hex'),
    });
  }

  private pathFor(key: WorkflowKey): string {
    validateKey(key);
    return `${encodeSegment(key.namespaceId)}/${encodeSegment(key.workflowId)}/${encodeSegment(key.runId)}.json`;
  }

  private pagePathFor(key: WorkflowKey, archiveId: string, pageIndex: number): string {
    return `${this.pathFor(key)}.pages/${archiveId}/${String(pageIndex).padStart(8, '0')}.json`;
  }
}

export class FileSystemHistoryArchiver extends StoredHistoryArchiver {
  constructor(directory: string) {
    super(new FileSystemArchiveObjectStore(directory));
  }
}

export function historyArchiverForUri(
  uri: string,
  providers: ArchiveObjectStoreProviderRegistry = defaultArchiveObjectStoreProviders,
): HistoryArchiver {
  return new StoredHistoryArchiver(createArchiveObjectStore(uri, providers));
}

function validateRecordKey(key: WorkflowKey, workflow: WorkflowRecord): void {
  validateKey(key);
  if (workflow.namespaceId !== key.namespaceId || workflow.workflowId !== key.workflowId || workflow.runId !== key.runId) {
    throw new Error('History archive key does not match the workflow record');
  }
}

function validateKey(key: WorkflowKey): void {
  for (const [name, value] of Object.entries(key)) {
    if (typeof value !== 'string' || !value) throw new Error(`History archive ${name} must not be empty`);
  }
}

function validatePageSize(pageSize: number): void {
  if (!Number.isSafeInteger(pageSize) || pageSize < 1) {
    throw new RangeError('History archive page size must be a positive safe integer');
  }
}

function decodeEvents(events: string[]): Uint8Array[] {
  return events.map(encoded => {
    if (typeof encoded !== 'string') throw new Error('History archive contains an invalid event');
    const decoded = Buffer.from(encoded, 'base64');
    if (decoded.toString('base64') !== encoded) throw new Error('History archive contains an invalid event encoding');
    return decoded;
  });
}

function encodeSegment(value: string): string {
  return Buffer.from(value).toString('base64url');
}

function decodeSegment(value: string): string | undefined {
  const decoded = Buffer.from(value, 'base64url');
  if (!decoded.length || decoded.toString('base64url') !== value) return undefined;
  return decoded.toString();
}
