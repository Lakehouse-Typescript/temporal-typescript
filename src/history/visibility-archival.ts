import { createHash } from 'node:crypto';
import type { WorkflowKey, WorkflowRecord } from '../domain.js';
import {
  createArchiveObjectStore,
  defaultArchiveObjectStoreProviders,
  FileSystemArchiveObjectStore,
  type ArchiveObjectStore,
  type ArchiveObjectStoreProviderRegistry,
} from './archive-storage.js';

export interface ArchivedSearchAttribute {
  attributeType: number;
  values: Array<string | number | boolean>;
}

export interface ArchivedVisibilityExecution {
  key: WorkflowKey;
  workflow: WorkflowRecord;
  executionInfo: Record<string, unknown>;
  searchAttributes: Record<string, ArchivedSearchAttribute>;
  archivedAt: number;
}

interface VisibilityArchivePayload extends ArchivedVisibilityExecution {
  version: 1;
}

interface VisibilityArchiveEnvelope {
  payload: VisibilityArchivePayload;
  sha256: string;
}

export interface VisibilityArchiver {
  archive(
    key: WorkflowKey,
    workflow: WorkflowRecord,
    executionInfo: Record<string, unknown>,
    searchAttributes: Record<string, ArchivedSearchAttribute>,
    archivedAt?: number,
  ): Promise<void>;
  list(namespaceId: string): Promise<ArchivedVisibilityExecution[]>;
}

export class StoredVisibilityArchiver implements VisibilityArchiver {
  constructor(private readonly storage: ArchiveObjectStore) {}

  async archive(
    key: WorkflowKey,
    workflow: WorkflowRecord,
    executionInfo: Record<string, unknown>,
    searchAttributes: Record<string, ArchivedSearchAttribute>,
    archivedAt = Date.now(),
  ): Promise<void> {
    validateRecordKey(key, workflow);
    const payload: VisibilityArchivePayload = {
      version: 1,
      key,
      workflow,
      executionInfo,
      searchAttributes,
      archivedAt,
    };
    const envelope: VisibilityArchiveEnvelope = {
      payload,
      sha256: createHash('sha256').update(serialize(payload)).digest('hex'),
    };
    await this.storage.put(this.pathFor(key), serialize(envelope));
  }

  async list(namespaceId: string): Promise<ArchivedVisibilityExecution[]> {
    const namespacePrefix = `${encodeSegment(namespaceId)}/`;
    const results: ArchivedVisibilityExecution[] = [];
    for (const objectKey of await this.storage.list(namespacePrefix)) {
      const segments = objectKey.split('/');
      if (segments.length !== 3 || segments[0] !== namespacePrefix.slice(0, -1) || !segments[2]?.endsWith('.json')) continue;
      const workflowId = decodeSegment(segments[1] ?? '');
      const runId = decodeSegment((segments[2] ?? '').slice(0, -5));
      if (workflowId === undefined || runId === undefined) continue;
      const key = { namespaceId, workflowId, runId };
      const serialized = await this.storage.get(objectKey);
      if (serialized) results.push(this.decodeDocument(serialized, key));
    }
    return results;
  }

  private pathFor(key: WorkflowKey): string {
    validateKey(key);
    return `${encodeSegment(key.namespaceId)}/${encodeSegment(key.workflowId)}/${encodeSegment(key.runId)}.json`;
  }

  private decodeDocument(serialized: string, key: WorkflowKey): ArchivedVisibilityExecution {
    let envelope: VisibilityArchiveEnvelope;
    try {
      envelope = deserialize(serialized) as VisibilityArchiveEnvelope;
    } catch {
      throw new Error('Visibility archive document is not valid JSON');
    }
    const payload = envelope?.payload;
    if (!payload || payload.version !== 1 || !payload.workflow || !payload.executionInfo ||
      !payload.searchAttributes || payload.key?.namespaceId !== key.namespaceId ||
      payload.key?.workflowId !== key.workflowId || payload.key?.runId !== key.runId ||
      payload.workflow.namespaceId !== key.namespaceId || payload.workflow.workflowId !== key.workflowId ||
      payload.workflow.runId !== key.runId) {
      throw new Error('Visibility archive document does not match the requested workflow');
    }
    const checksum = createHash('sha256').update(serialize(payload)).digest('hex');
    if (checksum !== envelope.sha256) throw new Error('Visibility archive checksum does not match');
    return payload;
  }
}

export class FileSystemVisibilityArchiver extends StoredVisibilityArchiver {
  constructor(directory: string) {
    super(new FileSystemArchiveObjectStore(directory));
  }
}

export function visibilityArchiverForUri(
  uri: string,
  providers: ArchiveObjectStoreProviderRegistry = defaultArchiveObjectStoreProviders,
): VisibilityArchiver {
  return new StoredVisibilityArchiver(createArchiveObjectStore(uri, providers));
}

function validateRecordKey(key: WorkflowKey, workflow: WorkflowRecord): void {
  validateKey(key);
  if (workflow.namespaceId !== key.namespaceId || workflow.workflowId !== key.workflowId || workflow.runId !== key.runId) {
    throw new Error('Visibility archive key does not match the workflow record');
  }
}

function validateKey(key: WorkflowKey): void {
  for (const [name, value] of Object.entries(key)) {
    if (typeof value !== 'string' || !value) throw new Error(`Visibility archive ${name} must not be empty`);
  }
}

function encodeSegment(value: string): string {
  return Buffer.from(value).toString('base64url');
}

function decodeSegment(value: string): string | undefined {
  const decoded = Buffer.from(value, 'base64url');
  if (!decoded.length || decoded.toString('base64url') !== value) return undefined;
  return decoded.toString();
}

function serialize(value: unknown): string {
  return JSON.stringify(encode(value));
}

function encode(value: unknown): unknown {
  if (value instanceof Uint8Array) return { __temporalArchiveBytes: Buffer.from(value).toString('base64') };
  if (Array.isArray(value)) return value.map(encode);
  if (value && typeof value === 'object') {
    return Object.fromEntries(Object.entries(value).map(([key, item]) => [key, encode(item)]));
  }
  return value;
}

function deserialize(value: string): unknown {
  return decode(JSON.parse(value) as unknown);
}

function decode(value: unknown): unknown {
  if (Array.isArray(value)) return value.map(decode);
  if (value && typeof value === 'object') {
    if (Object.keys(value).length === 1 &&
      typeof (value as { __temporalArchiveBytes?: unknown }).__temporalArchiveBytes === 'string') {
      const encoded = (value as { __temporalArchiveBytes: string }).__temporalArchiveBytes;
      const bytes = Buffer.from(encoded, 'base64');
      if (bytes.toString('base64') !== encoded) throw new Error('Visibility archive contains invalid bytes');
      return bytes;
    }
    return Object.fromEntries(Object.entries(value).map(([key, item]) => [key, decode(item)]));
  }
  return value;
}
