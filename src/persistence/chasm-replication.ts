import type {
  ChasmExecutionReplicationSnapshot,
  ChasmNamespaceReplicationSnapshot,
  ChasmNodeRecord,
  ChasmTaskRecord,
  ChasmUpdateRequestRecord,
  ChasmVisibilitySnapshot,
  ChasmExecutionRecord,
} from '../domain.js';

type JsonRecord = Record<string, unknown>;

function object(value: unknown, field: string): JsonRecord {
  if (!value || typeof value !== 'object' || Array.isArray(value)) {
    throw new TypeError(`CHASM replication ${field} must be an object`);
  }
  return value as JsonRecord;
}

function text(value: unknown, field: string): string {
  if (typeof value !== 'string') throw new TypeError(`CHASM replication ${field} must be text`);
  return value;
}

function integer(value: unknown, field: string, minimum = 0): number {
  if (!Number.isSafeInteger(value) || (value as number) < minimum) {
    throw new TypeError(`CHASM replication ${field} must be a safe integer`);
  }
  return value as number;
}

function bytes(value: unknown, field: string): Uint8Array {
  const encoded = text(value, field);
  const decoded = Buffer.from(encoded, 'base64');
  if (decoded.toString('base64') !== encoded) throw new TypeError(`CHASM replication ${field} is not canonical base64`);
  return Uint8Array.from(decoded);
}

function encodeRecord(record: ChasmExecutionRecord): JsonRecord {
  const { data, ...rest } = record;
  return { ...rest, ...(data === undefined ? {} : { dataBase64: Buffer.from(data).toString('base64') }) };
}

function decodeRecord(value: unknown): ChasmExecutionRecord {
  const input = object(value, 'execution');
  const state = text(input.state, 'execution state');
  if (!['running', 'paused', 'completed', 'failed'].includes(state)) {
    throw new TypeError('CHASM replication execution state is invalid');
  }
  const closeTime = input.closeTime === undefined ? undefined : integer(input.closeTime, 'execution close time');
  return {
    namespaceId: text(input.namespaceId, 'execution namespace ID'),
    businessId: text(input.businessId, 'execution business ID'),
    archetypeId: integer(input.archetypeId, 'execution archetype ID', 1),
    runId: text(input.runId, 'execution run ID'),
    historyShardId: integer(input.historyShardId, 'execution History shard ID', 1),
    createRequestId: text(input.createRequestId, 'execution create request ID'),
    state: state as ChasmExecutionRecord['state'],
    transitionCount: integer(input.transitionCount, 'execution transition count', 1),
    startTime: integer(input.startTime, 'execution start time'),
    lastUpdateTime: integer(input.lastUpdateTime, 'execution update time'),
    ...(closeTime === undefined ? {} : { closeTime }),
    ...(input.dataBase64 === undefined ? {} : { data: bytes(input.dataBase64, 'execution data') }),
    dataEncoding: text(input.dataEncoding, 'execution data encoding'),
  };
}

function encodeNode(node: ChasmNodeRecord): JsonRecord {
  return {
    namespaceId: node.namespaceId,
    businessId: node.businessId,
    archetypeId: node.archetypeId,
    runId: node.runId,
    path: node.path,
    typeId: node.typeId,
    kind: node.kind,
    initialTransitionCount: node.initialTransitionCount,
    lastUpdateTransitionCount: node.lastUpdateTransitionCount,
    metadataBase64: Buffer.from(node.metadata).toString('base64'),
    metadataEncoding: node.metadataEncoding,
    ...(node.data === undefined ? {} : { dataBase64: Buffer.from(node.data).toString('base64') }),
    dataEncoding: node.dataEncoding,
  };
}

function decodeNode(value: unknown): ChasmNodeRecord {
  const input = object(value, 'component node');
  if (!Array.isArray(input.path) || input.path.some(segment => typeof segment !== 'string')) {
    throw new TypeError('CHASM replication component node path is invalid');
  }
  const kind = text(input.kind, 'component node kind');
  if (!['component', 'data', 'collection', 'pointer'].includes(kind)) {
    throw new TypeError('CHASM replication component node kind is invalid');
  }
  return {
    namespaceId: text(input.namespaceId, 'component node namespace ID'),
    businessId: text(input.businessId, 'component node business ID'),
    archetypeId: integer(input.archetypeId, 'component node archetype ID', 1),
    runId: text(input.runId, 'component node run ID'),
    path: input.path as string[],
    typeId: integer(input.typeId, 'component node type ID', 1),
    kind: kind as ChasmNodeRecord['kind'],
    initialTransitionCount: integer(input.initialTransitionCount, 'component node initial transition count', 1),
    lastUpdateTransitionCount: integer(input.lastUpdateTransitionCount, 'component node last transition count', 1),
    metadata: bytes(input.metadataBase64, 'component node metadata'),
    metadataEncoding: text(input.metadataEncoding, 'component node metadata encoding'),
    ...(input.dataBase64 === undefined ? {} : { data: bytes(input.dataBase64, 'component node data') }),
    dataEncoding: text(input.dataEncoding, 'component node data encoding'),
  };
}

function encodeTask(task: ChasmTaskRecord): JsonRecord {
  return {
    namespaceId: task.namespaceId,
    businessId: task.businessId,
    archetypeId: task.archetypeId,
    runId: task.runId,
    id: task.id,
    path: task.path,
    taskTypeId: task.taskTypeId,
    kind: task.kind,
    destination: task.destination,
    ...(task.scheduledTime === undefined ? {} : { scheduledTime: task.scheduledTime }),
    availableAt: task.availableAt,
    transitionCount: task.transitionCount,
    transitionOffset: task.transitionOffset,
    state: 'queued',
    attempt: task.attempt,
    ...(task.data === undefined ? {} : { dataBase64: Buffer.from(task.data).toString('base64') }),
    dataEncoding: task.dataEncoding,
  };
}

function decodeTask(value: unknown): ChasmTaskRecord {
  const input = object(value, 'task');
  if (!Array.isArray(input.path) || input.path.some(segment => typeof segment !== 'string')) {
    throw new TypeError('CHASM replication task path is invalid');
  }
  if (input.state !== 'queued') throw new TypeError('CHASM replication tasks must be queued');
  const kind = text(input.kind, 'task kind');
  if (!['pure', 'side-effect', 'system'].includes(kind)) throw new TypeError('CHASM replication task kind is invalid');
  const scheduledTime = input.scheduledTime === undefined ? undefined : integer(input.scheduledTime, 'task scheduled time');
  return {
    namespaceId: text(input.namespaceId, 'task namespace ID'),
    businessId: text(input.businessId, 'task business ID'),
    archetypeId: integer(input.archetypeId, 'task archetype ID', 1),
    runId: text(input.runId, 'task run ID'),
    id: text(input.id, 'task ID'),
    path: input.path as string[],
    taskTypeId: integer(input.taskTypeId, 'task type ID', 1),
    kind: kind as ChasmTaskRecord['kind'],
    destination: text(input.destination, 'task destination'),
    ...(scheduledTime === undefined ? {} : { scheduledTime }),
    availableAt: integer(input.availableAt, 'task availability time'),
    transitionCount: integer(input.transitionCount, 'task transition count', 1),
    transitionOffset: integer(input.transitionOffset, 'task transition offset'),
    state: 'queued',
    attempt: integer(input.attempt, 'task attempt'),
    ...(input.dataBase64 === undefined ? {} : { data: bytes(input.dataBase64, 'task data') }),
    dataEncoding: text(input.dataEncoding, 'task data encoding'),
  };
}

function encodeVisibility(visibility: ChasmVisibilitySnapshot | undefined): JsonRecord | undefined {
  if (!visibility) return undefined;
  return {
    ...(visibility.memo === undefined ? {} : { memoBase64: Buffer.from(visibility.memo).toString('base64') }),
    searchAttributes: visibility.searchAttributes,
    searchAttributeTypes: visibility.searchAttributeTypes,
  };
}

function decodeVisibility(value: unknown): ChasmVisibilitySnapshot | undefined {
  if (value === undefined) return undefined;
  const input = object(value, 'visibility');
  const searchAttributes = object(input.searchAttributes, 'visibility search attributes');
  const rawTypes = object(input.searchAttributeTypes, 'visibility search attribute types');
  const searchAttributeTypes: Record<string, number> = {};
  for (const [name, type] of Object.entries(rawTypes)) searchAttributeTypes[name] = integer(type, `visibility type ${name}`);
  return {
    ...(input.memoBase64 === undefined ? {} : { memo: bytes(input.memoBase64, 'visibility memo') }),
    searchAttributes,
    searchAttributeTypes,
  };
}

function decodeUpdateRequest(value: unknown): ChasmUpdateRequestRecord {
  const input = object(value, 'update request');
  if (typeof input.created !== 'boolean') throw new TypeError('CHASM replication update request created flag is invalid');
  return {
    namespaceId: text(input.namespaceId, 'update request namespace ID'),
    businessId: text(input.businessId, 'update request business ID'),
    archetypeId: integer(input.archetypeId, 'update request archetype ID', 1),
    requestId: text(input.requestId, 'update request ID'),
    runId: text(input.runId, 'update request run ID'),
    created: input.created,
  };
}

export function encodeChasmNamespaceReplicationSnapshot(
  snapshot: ChasmNamespaceReplicationSnapshot,
): Record<string, unknown> {
  return {
    executions: snapshot.executions.map(execution => ({
      record: encodeRecord(execution.record),
      nodes: execution.nodes.map(encodeNode),
      tasks: execution.tasks.filter(task => task.state !== 'completed').map(encodeTask),
      ...(execution.current === undefined ? {} : { current: execution.current }),
      ...(encodeVisibility(execution.visibility) === undefined ? {} : { visibility: encodeVisibility(execution.visibility) }),
      updateRequests: execution.updateRequests,
    })),
  };
}

export function decodeChasmNamespaceReplicationSnapshot(
  value: unknown,
  namespaceId: string,
): ChasmNamespaceReplicationSnapshot {
  const input = object(value, 'namespace snapshot');
  if (!Array.isArray(input.executions)) throw new TypeError('CHASM replication executions must be an array');
  const executions: ChasmExecutionReplicationSnapshot[] = input.executions.map((entry, index) => {
    const row = object(entry, `execution snapshot ${index}`);
    if (!Array.isArray(row.nodes) || !Array.isArray(row.tasks) || !Array.isArray(row.updateRequests)) {
      throw new TypeError(`CHASM replication execution snapshot ${index} is incomplete`);
    }
    const record = decodeRecord(row.record);
    if (record.namespaceId !== namespaceId) throw new TypeError('CHASM replication execution belongs to another namespace');
    if (row.current !== undefined && typeof row.current !== 'boolean') {
      throw new TypeError(`CHASM replication execution snapshot ${index} current flag is invalid`);
    }
    const nodes = row.nodes.map(decodeNode);
    const tasks = row.tasks.map(decodeTask);
    const updateRequests = row.updateRequests.map(decodeUpdateRequest);
    const visibility = decodeVisibility(row.visibility);
    return {
      record,
      nodes,
      tasks,
      ...(row.current === undefined ? {} : { current: row.current }),
      ...(visibility === undefined ? {} : { visibility }),
      updateRequests,
    };
  });
  return { executions };
}
